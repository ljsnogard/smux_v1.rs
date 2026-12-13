
//! 连接级的 **dock / 子流身份索引（注册表）**。
//!
//! 从 `sync_` 拆出：注册表管理的是「连接上哪些 dock 被绑定、哪些身份在册」，
//! 与连接的其余控制面同属 `mux_connection`；`sync_` 只保留通用的共享单元、
//! 取消令牌、失败投影与唤醒槽。
//!
//! # 三张 BTreeMap：统一身份表 + 两本索引
//!
//! 索引一律用 `BTreeMap` / `BTreeSet`（`allocator_api` 指定分配器，不再手写单链表
//! ——链表上每一次 `find` / `prune` 都是 O(n) 线性扫描）：
//!
//! | 结构 | 键 | 值 | 服务的查询 |
//! | --- | --- | --- | --- |
//! | `docks_` | `Dock`（local） | [`DockCtx_`]：绑定独占 + 在册子流计数 | `bind_dock_` / `unbind_dock_` / 配额 |
//! | `bindings_` | `(Dock, Dock)` | [`BindingSlot_`]：**四类身份** | 按 dock 对 O(log n) 定位；唯一事实源 |
//! | `remote_index_` | `(remote, local)` | —（`BTreeSet`） | 按 `remote_dock` 反查活跃子流的 `local_dock` |
//!
//! 另有一本**到期索引** `wait_close_expiry_`（`(Instant, local, remote)` 有序集合），
//! 只服务于宽限态回收，见下节。
//!
//! # 统一身份表：channel / telegraph / listener / wait-close
//!
//! 三类子流的身份**元数并不相同**（见 `abs_smux::conn`）：channel 有
//! `(local, remote)` 两个具体值；telegraph 与 listener 只占一个 `local_dock`
//! ——telegraph 的 `remote_dock` 是逐次操作的实参，listener 天然等待任意
//! `remote_dock`。要让三者共用一张表、一套查找路径，就得给后两者的键补一个
//! **哨兵 remote**。协议恰好提供了现成的哨兵：
//!
//! [`Dock::unspecified`]（`0`）与 [`Dock::wildcard`]（`u32::MAX`）是**双方保留值，
//! 永远不会作为真实子流的 `remote_dock` 出现**（见 `frame_` 模块文档的保留值
//! 校验），因此它们在表内是安全的内部标记：
//!
//! | 身份 | 键 | `BindingSlot_` 变体 |
//! | --- | --- | --- |
//! | channel | `(local, 具体值)` | [`BindingSlot_::Channel`] |
//! | telegraph | `(local, unspecified)` | [`BindingSlot_::Telegraph`] |
//! | listener | `(local, wildcard)` | [`BindingSlot_::Listener`] |
//! | 已关闭、宽限期内 | `(local, 具体值)` | [`BindingSlot_::WaitClose`] |
//!
//! 键序因此天然是「telegraph(0) < channel < listener(MAX)」，带来三个好处：
//!
//! 1. 「按 `local_dock` 枚举**具体子流**」是一次开区间 `range`，两个哨兵行自然被
//!    排除（见 [`channel_range_`]）；
//! 2. 「channel 与 telegraph 不得共用 local_dock」（[`abs_smux::telegraph::TrTelegraph`]
//!    的约束）退化成对 `(local, unspecified)` 的一次查找，不再需要单独的用途枚举；
//! 3. listener 与 channel 是不同键，天然可以共存于同一个 `local_dock`。
//!
//! ## 为什么主键一定得是 dock 对
//!
//! `remote_dock` 单独**不能**作主键：发起方会把发往同一个对端监听 dock 的多条
//! 并发子流用不同的 `local_dock` 区分（见 `dock_binding` 模块文档），
//! 于是同一个 `remote_dock` 会对应多条在册子流。反过来 `local_dock` 单独也不能
//! 作主键：响应方的监听 dock 同样被多条子流共用。**只有 `(local, remote)` 这个
//! 有序对恒唯一**。
//!
//! # `WaitClose`：拆流宽限期
//!
//! TCP 关闭后短时间内不复用端口，是为了让网络上的陈旧报文过期。本协议跑在
//! **可靠、有序**的字节流上，同一连接内不存在重排 / 重传，同连接内的身份复用不会
//! 把旧报文投给新化身——**经典 TIME_WAIT 的动机在这里不成立**。
//!
//! 但拆流本身有一个真实竞态：本端判定「两个方向都收尾」后立即摘掉读侧表项，而
//! 对端在**收到我们 CLOSE 之前**已经发出的数据帧仍在途，它们到达时会变成「未知
//! 子流」。若直接按协议违例处理（[`MuxError::MalformedFrame`]），**整条连接会被
//! 杀死**。因此一条子流释放后，其键不会立即消失，而是转成
//! [`BindingSlot_::WaitClose`] 并在 `max_channel_wait_close` 内保留：
//!
//! - 读循环据此**静默丢弃**在途帧，而真正的未知子流仍然判协议违例
//!   （见 [`ChannelRegistry_::is_wait_close_`]）；
//! - 同一 dock 对在宽限期内**不得复用**，[`ChannelRegistry_::reserve_channel_`]
//!   报 [`ReserveErr_::WaitClose`]——这是顺带得到的、与 TCP 同形的复用保护。
//!
//! 宽限态由 [`ChannelRegistry_::reap_wait_close_`] 按到期时刻回收；到期索引让回收
//! 是 O(k log n)（k 为本轮到期数）而不是全表 O(n)。
//!
//! # 按 local_dock 枚举
//!
//! 不需要第 4 张业务表：[`channel_range_`] 给出的开区间恰好覆盖某个
//! `local_dock` 下的全部具体子流。
//!
//! # 自动分配 dock
//!
//! `bind_async` 的 `local_dock` 取 `unspecified` 表示「由连接自行安排一个空闲
//! dock」（见 [`abs_smux::conn::TrConnection::bind_async`]）。这条路径要求
//! 「找一个空闲的」与「占住它」对并发调用者是**一次原子操作**：分成两步会让两个
//! 并发调用选中同一个 dock，而 dock 一旦被选中就是身份的一半，没有事后反悔的
//! 余地。因此它落在本模块的写锁临界区里（[`ChannelRegistry_::bind_any_dock_`]），
//! 而不是 API 面上的两步调用。
//!
//! 候选范围仿照 UNIX 特权端口的约定：**只给 `[1024, wildcard)`**，`0..1024` 留给
//! 调用方显式指定（`0` 与 `wildcard` 本身是协议保留值，本来就不能作身份）。分配
//! 不扫表，只用两个来源——它们按定义互不重叠，因此不需要「哪些 dock 分配过」的
//! 额外集合：
//!
//! | 来源 | 含义 | 单次代价 |
//! | --- | --- | --- |
//! | `reusable_docks_` | 自动分配**曾发出、现已归还**的 dock（先进先出） | 出队一项，O(1)；不可用项回队尾 |
//! | `next_fresh_dock_` | 从未被自动分配过的单调游标 | 取游标并前进，O(1)（跳过不可用候选时才多几步） |
//!
//! 不重叠由「游标只增不减 + 只有**自动分配发出过**的 dock 才进复用池」保证：同一个
//! dock 因此不会被自动分配发出去两次，也不必为了找空洞去线性扫描 `docks_`。游标
//! 走到 `wildcard` 且复用池为空就是候选耗尽，按「绑定失败」报
//! [`ReserveErr_::DockInUse`]——与「这个具体 dock 被占」共用一个错误：调用方在这
//! 两种情形下能做的事没有区别。
//!
//! ## 「空闲」的判据：占位之外还要查注册表
//!
//! 候选可用**不只是**「没有被 `DockBinding` 独占」（`DockCtx_::bound_`），还要求
//! **注册表里没有任何以它为 local 的身份**（[`RegistryInner_::is_free_dock_`]）。理由
//! 是这个 dock 即将作为**本地端口**发给调用方，而本地端口空不空闲跟 remote 无关：一个
//! 刚归还的 dock 上可能仍有活跃子流（binding 被丢弃、子流还在跑），也可能还留着**拆流
//! 宽限期的墓碑**。只看 `bound_` 会把这些 dock 当空闲发出去——调用方随后在同一个 dock
//! 对上开子流就吃 [`ReserveErr_::WaitClose`]（或 `Duplicate`），而「一问一答后立刻重建
//! binding 再来一轮」正是最容易撞上的用法。
//!
//! 池项**只收此刻真空的归还**：解绑时若注册表里还有以它为 local 的身份（最常见的是
//! 刚拆流留下的宽限期墓碑——binding 的寿命与子流无关），就不进池，只记
//! `DockCtx_::pending_return_`，等最后一个身份消失时由
//! [`RegistryInner_::settle_pending_return_`] 补进池。**不能**反过来「先入池、出队时再
//! 复核跳过」：池是先进先出队列、只能从队首取，那些此刻发不出去的项会让每次分配都空扫
//! 一遍——「一问一答、每轮重建 binding」下池里恰好会积压一整个宽限期的量，回收池就变成
//! 只进不出的垃圾池。
//!
//! 于是复用池是**先进先出**的队列，且**池里每一项都是入池那一刻就空的**。它仍不做中间
//! 摘除，所以「入池之后才变脏」的极少数情形（对端向已关闭监听的 dock 发 `OPEN`，或调用
//! 方恰好显式绑定了这个值）只能在出队时消费掉。新号段上的不可用候选只能**跳过**（游标
//! 永不回头）。池的不变量因此是三条：值都在候选范围内、**同一个 dock 至多一份**（由
//! 「出队即离开池」与「只有自动归还才入池」保证），以及**入池时它一定空闲**。
//!
//! 复用池只收自动分配的归还，**不收**调用方显式绑定的 dock 释放：那是调用方自己
//! 管理的值。这条区分由一个随每次绑定重置的标记承担（`DockCtx_::auto_`），它同时让
//! 「只用手动绑定的连接」在解绑路径上零额外分配。

use alloc::collections::VecDeque;
use core::{
    ops::Bound,
    sync::atomic::{AtomicU64, AtomicUsize, Ordering},
    task::{Context, Poll, Waker},
};

use abs_cancel::{NonCancellableToken, TrCancellationToken, TrMayCancel};
use atomic_sync::{
    mutex::preemptive::SpinningMutexOwned,
    rwlock::cooperative_arena::CooperativeRwLockOwned,
};
#[cfg(feature = "bump-stats")]
use bumplist_alloc::{BumpListStats, TrBumpListAlloc};
use mm_ptr::Shared;
use mpmc_chan::{MpmcBuf, MpmcChan, RecvAsync, SendError, TryRecvError, TrySendError};

use crate::{
    connection::{
        ConnArena_, Dock, MpmcChanCfg_, MuxError, TrConnAllocCfg, TrSlotAlloc,
        owner_::{
            AbortCode_, ChannelNotice, ChannelOwner_, LsnOwner_, TelegraphOwner_,
            new_listener_owner_, new_owner_, new_telegraph_owner_,
        },
        pending_msg_::{PendingMsgApp_, PendingMsgMain_, new_pending_msg_},
        signal_::{ReadAttach_, WriteAttach_},
        slot_::PushErr_,
        sync_::{CancelToken_, LockCancelled_, acquire_read_, acquire_write_},
        timer_::TimerAction_,
    },
    flow_ctrl::WindowReport,
    handshake::opts::BasicOpts,
    protocol_::ConnCloseReason,
    time::millis_of_,
    x_deps::{abs_cancel, abs_sync::may_break::TrMayBreak},
};

/// 对端主动关闭。
const K_FAIL_PEER_CLOSED: u8 = 1u8;

/// 传输层读 / 写错误。
const K_FAIL_TRANSPORT: u8 = 2u8;

/// 协议错误（非法帧、状态机错误、流控违例等）。
const K_FAIL_PROTOCOL: u8 = 3u8;

/// [`ChannelRegistry_::state_`] 的取值：连接正常服务中。
const K_STATE_NORMAL: u8 = 0u8;

/// [`ChannelRegistry_::state_`] 的取值：连接已进入**优雅关闭**（等待关闭）。
///
/// 进入之后：不再接受任何新身份（各 `reserve_*` 返回 [`ReserveErr_::Closing`]），
/// 计时循环不再做空闲拆流、改为逐条认领「排空 + 发 `FIN`」，最后一个子流与对端
/// 双向收尾后由循环执行收尾（取消令牌）。
const K_STATE_WAITING_CLOSE: u8 = 1u8;

/// [`ChannelRegistry_::state_`] 的取值：等待关闭**已经超过整体超时**，计时循环执行了
/// 强制收尾。
///
/// 它与 [`K_STATE_WAITING_CLOSE`] 的差别只有一个，但对调用方是语义性的：
/// [`TrConnection::close_async`](abs_smux::conn::TrConnection::close_async) 的返回值
/// 要区分「收尾发生在与对端收敛之后」与「超时兜底收尾」——**两者都会取消循环令牌**
/// （那是「连接确实收口了」的唯一信号），只凭令牌无法分辨。旧版只在「调用方自己的
/// 期限先到」时给出 `false`，于是两个同为 `max_channel_timeout` 的期限谁先到成了
/// 时序竞争：计时循环的期限早于调用方（它从 `enter_waiting_close_` 起算，而调用方
/// 在那之后才算自己的期限），只是旧版的任务调度恰好让调用方先醒。本状态把这个判据
/// 变成**显式事实**，`close_async` 因此不再依赖谁先被调度。
///
/// 它同时仍是「关闭中」：各 `reserve_*` 与 [`ChannelRegistry_::is_closing_`] 对两个
/// 关闭态一视同仁。
const K_STATE_FORCED_CLOSE: u8 = 2u8;

/// 自动分配 dock 的第一个候选值。
///
/// 仿照 UNIX 的**特权端口**约定：`0..1024` 是「约定用途」区间，只由调用方通过
/// `bind_async(具体值)` 显式占用；自动分配一律从本值起步，不去动调用方惯用的低号
/// dock。上界是 `wildcard`（协议保留值，不可作身份）。
const K_FIRST_AUTO_DOCK: u32 = 1024u32;

/// 把连接级错误投影成**锁外的关闭原因类别**。
///
/// 之所以要这个投影：[`RegistryInner_::fail_`] 在锁内，而 `MuxCore::drop` 的硬纪律是
/// **不取锁、不阻塞**，因此「连接为什么结束」必须在锁外也读得到（见
/// [`ChannelRegistry_::fail_kind_`]）。
fn fail_kind_of_(err: &MuxError) -> u8 {
    match err {
        MuxError::PeerClosed => K_FAIL_PEER_CLOSED,
        MuxError::Transport { .. } => K_FAIL_TRANSPORT,
        _ => K_FAIL_PROTOCOL,
    }
}

/// [`fail_kind_of_`] 的逆：把锁外快照解码成连接级失败类别；`0`（从未失败）与未知值
/// 都给出 `None`。
fn decode_fail_kind_(raw: u8) -> Option<ConnCloseReason> {
    match raw {
        K_FAIL_PEER_CLOSED => Option::Some(ConnCloseReason::PeerClosed),
        K_FAIL_TRANSPORT => Option::Some(ConnCloseReason::Transport),
        K_FAIL_PROTOCOL => Option::Some(ConnCloseReason::ProtocolError),
        _ => Option::None,
    }
}

/// 注册表在「预留 / 绑定一个身份」时能给出的失败。
///
/// 它只在本模块内部使用；不同 API 面会把它映射进各自公开错误枚举。
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum ReserveErr_ {
    /// 该 local_dock 已被占用（binding / channel / telegraph / listener）。
    DockInUse,

    /// 同一 dock 对上已有活跃子流。
    Duplicate,

    /// 该 dock 对刚关闭，仍在拆流宽限期内。
    WaitClose,

    /// 该 dock 上的活动子流数已达上限。
    DockChanLimit,

    /// 连接上的活动子流数已达上限。
    ChanLimit,

    /// **连接已经进入优雅关闭**：不再接受任何新身份。
    ///
    /// 只由 [`ChannelRegistry_::begin_close_`] 置位；各 API 面把它映射成「连接已关闭」
    /// 那一类错误（`MuxError::Closed` / `BindingError::Closed`）。它**不是**业务规则
    /// 的拒绝，而是连接生命周期已经走到收尾：调用方此刻能做的只有等 `close_async`
    /// 返回、或直接丢弃句柄。
    Closing,

    /// **等锁期间被取消**（cancel token 触发）。
    ///
    /// 它不是业务规则的拒绝，而是调用方主动放弃；各 API 面把它映射成各自的
    /// `Cancelled` 变体。
    Cancelled,
}

impl From<LockCancelled_> for ReserveErr_ {
    fn from(_: LockCancelled_) -> Self {
        ReserveErr_::Cancelled
    }
}

//-- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ----
// 键的构造与区间
//-- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ----

/// telegraph 身份在统一表里的键：`(local, unspecified)`。
///
/// `unspecified` 是协议保留值，永远不会作为真实子流的 `remote_dock`。
fn telegraph_key_(local_dock: Dock) -> (Dock, Dock) {
    (local_dock, Dock::unspecified())
}

/// listener 身份在统一表里的键：`(local, wildcard)`。
///
/// `wildcard` 是协议保留值，永远不会作为真实子流的 `remote_dock`；且它是 dock
/// 序的**最大值**，因此排在所有具体子流之后，便于用开区间切出具体子流。
fn listener_key_(local_dock: Dock) -> (Dock, Dock) {
    (local_dock, Dock::wildcard())
}

/// `bindings_` 上「某个 `local_dock` 的**具体子流**」键区间：两端都开。
///
/// 两个哨兵行（`unspecified` / `wildcard`）被自然排除，只剩真正带具体
/// `remote_dock` 的身份（channel 与 wait-close）。
type KeyRange_ = (Bound<(Dock, Dock)>, Bound<(Dock, Dock)>);

fn channel_range_(local_dock: Dock) -> KeyRange_ {
    (
        Bound::Excluded(telegraph_key_(local_dock)),
        Bound::Excluded(listener_key_(local_dock)),
    )
}

/// `remote_index_` 上「某个 `remote_dock` 关联的全部 `local_dock`」键区间。
///
/// 反向索引只登记 `local_dock` 为具体值的活跃子流，因此两端闭区间即可覆盖。
fn remote_range_(remote_dock: Dock) -> KeyRange_ {
    (
        Bound::Included((remote_dock, Dock::unspecified())),
        Bound::Included((remote_dock, Dock::wildcard())),
    )
}

//-- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ----
// 身份表
//-- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ----

/// 入向建流请求在索引节点上的状态。
///
/// 被动方收到 `OPEN` 后**先回一条自己的 `OPEN`**（通告接收窗口），此时环还没有
/// 建立——真正建环发生在应用 `accept_async` 那一刻（那时才拿得到调用方注入的
/// 配置）。因此这里要先把对端 `OPEN` 携带的窗口通告存住，直到 `accept` 使用。
///
/// `WindowReport` 是 `Copy`，本枚举因此也是 `Copy`：取出 / 改写状态不必
/// `mem::replace` 兜底。
#[derive(Debug, Clone, Copy)]
pub(crate) enum Inbound_ {
    /// 该节点不是入向请求（主动方发起的子流，或入向请求已处理完）。
    None,

    /// 已收到 `OPEN`、等待 `income_async` 取走。
    Pending(WindowReport),

    /// 已被 `income_async` 取走（`ChannelHandle` 在应用手里），等待 accept / reject。
    HandedOut(WindowReport),
}

/// 一条 channel 身份记录的表槽部分：**冷**状态内联在表里 + 一个热状态节点句柄。
///
/// # 状态与身份同寿命（2026-10 改造；2026-10-05 形状三）
///
/// `rec_` 是这条子流的**身份节点句柄**（[`ChannelOwner_`]，类型化地只指向
/// `DockBinding_::Channel` 变体的共享节点）：热状态（状态字 + 两个窗口 + 内联建流通知槽）
/// 内联在那个节点里，随身份登记一起建立、一起消亡。它**不是**建流后期再 `attach`
/// 上来的独立对象，也**不是**另一个可独立死亡的共享实体——「一个身份一个状态对象」。
///
/// `inbound_` 留在**表槽**里（而不是节点里）：只有建流冷路径会改它，而 `Shared` 只交出
/// `&T`，放进节点就得为它再加内部可变性（锁或原子打包）；放表槽里正好由注册表的写锁
/// 保护，零额外代价。
struct ChanSlot_<C>
where
    C: TrConnAllocCfg + 'static,
{
    /// 该 channel 身份节点的类型化句柄（登记身份时建立；窗口参数在最终裁决时安装）。
    rec_: ChannelOwner_<C::IdentityNodeAlloc>,

    /// 入向建流请求的状态。
    inbound_: Inbound_,

    /// 响应方在 `TakeInbound` 之前暂存的 app 侧 message ring；取走后为 `None`。
    msg_app_: Option<PendingMsgApp_>,

    /// main 侧 message ring（main 独占；裁决 / retired 时关闭）。
    ///
    /// P3.1b 起由 `main_loop` 在 `Accept` / `Reject` 请求里读走；此时先保活。
    #[allow(dead_code, reason = "P3.1b 起由 main_loop 读取")]
    msg_main_: Option<PendingMsgMain_>,
}

impl<C> ChanSlot_<C>
where
    C: TrConnAllocCfg + 'static,
{
    /// 新登记的子流：状态已建（窗口参数待安装）、不是入向请求。
    ///
    /// `msg_app_` 只在入向请求上非空（等 `TakeInbound` 取走）；`msg_main_` 在两种
    /// 角色上都有（发起方的 outgoing 由 main 读）。
    fn new_(
        rec_: ChannelOwner_<C::IdentityNodeAlloc>,
        msg_app_: Option<PendingMsgApp_>,
        msg_main_: Option<PendingMsgMain_>,
    ) -> Self {
        ChanSlot_ {
            rec_,
            inbound_: Inbound_::None,
            msg_app_,
            msg_main_,
        }
    }
}

/// 一条已关闭子流的宽限状态（墓碑）。
///
/// 只作**身份标记**：到期时刻存在 [`RegistryInner_::wait_close_expiry_`] 里
/// （那是按时间有序、供回收使用的索引），这里不再重复一份，避免两处状态需要同步。
struct WaitCloseCtx_;

/// 统一身份表里一个 `(local, remote)` 键的形态（**表槽**；身份节点本身在
/// [`DockBinding_`](crate::connection::owner_::DockBinding_) 里）。
///
/// 四个变体与键的对应关系见模块文档「统一身份表」。三类活身份的载荷都只是一个
/// **类型化节点句柄**（`Channel` 额外带一份留在表槽里的冷状态 [`ChanSlot_`]），
/// 因此表槽本身不含堆分配，节点的热状态也在锁外可达。
enum BindingSlot_<C>
where
    C: TrConnAllocCfg + 'static,
{
    /// 一条子流（键的 `remote` 是具体值）；冷状态与节点句柄见 [`ChanSlot_`]。
    Channel(ChanSlot_<C>),

    /// 数据报端点（键的 `remote` 固定为 `unspecified`）。
    ///
    /// 句柄当前**没有读取者**：telegraph 的收发未实现，端点自己持一份句柄来保活；
    /// 保留在表槽里是为了形状统一，以及后续「按 `remote_dock` 路由 DATAGRAM」能直接
    /// 从身份表拿到该端点的节点。
    #[allow(dead_code)]
    Telegraph(TelegraphOwner_<C::IdentityNodeAlloc>),

    /// 监听器（键的 `remote` 固定为 `wildcard`）。
    Listener(LsnOwner_<C::IdentityNodeAlloc>),

    /// 已关闭、宽限期内的子流身份（键的 `remote` 是具体值）。
    WaitClose(WaitCloseCtx_),
}

/// 一个 `local_dock` 的 dock 级簿记。
///
/// 这里**只**放与「身份种类」无关的量：绑定独占与在册子流计数。身份本身在
/// `bindings_` 里按键区分（`use_` 之类用途标记已由 `BindingSlot_` 变体承担）。
struct DockCtx_<C>
where
    C: TrConnAllocCfg + 'static,
{
    /// 绑定方已丢弃：main 据此解绑（P4 的 Drop 位化）。
    #[allow(dead_code, reason = "P4 DockBinding 位化时读取")]
    unbind_requested_: Shared<core::sync::atomic::AtomicBool, C::IdentityNodeAlloc>,

    /// 该 dock 是否已被某个 [`DockBinding`] **独占绑定**。
    ///
    /// 绑定是**持久**占用：直到 [`ChannelRegistry_::unbind_dock_`] 被调用（即对应
    /// `DockBinding` 被 drop）为止一直有效，即使其上暂时没有任何子流。
    ///
    /// [`DockBinding`]: crate::connection::DockBinding
    bound_: bool,

    /// 本 dock 上当前在册的**活跃 channel** 数（受 `max_dock_chan_count` 约束）。
    ///
    /// `WaitClose` 不计入（它已经不是活跃子流），由 `bindings_` 里具体键的变体
    /// 决定归属；两者的一致性由单测钉住。
    chan_count_: usize,

    /// 当前这次绑定是否由**自动分配**给出（而非调用方显式指定）。
    ///
    /// 解绑时据此决定要不要把这个 dock 还给复用池（见
    /// [`ChannelRegistry_::unbind_dock_`]）：自动分配发出的值由它自己回收，调用方
    /// 显式指定的值由调用方自己管理。
    ///
    /// 它随**每次绑定**重置（[`ChannelRegistry_::bind_dock_`] 置 `false`、
    /// [`RegistryInner_::take_free_dock_`] 置 `true`），因此同一个 dock 先被自动分配
    /// 给出、释放后又被调用方显式绑定，随后的那次解绑不会误把它当成自动分配的归还。
    auto_: bool,

    /// 该 dock 是否**欠着一次归还**。
    ///
    /// 由自动分配发出、已被解绑，但解绑那一刻注册表里还有以它为 local 的身份
    /// （最常见的是刚拆流留下的宽限期墓碑——binding 的寿命与子流无关），因此没有立刻
    /// 进 [`RegistryInner_::reusable_docks_`]，而是等最后一个身份消失时由
    /// [`RegistryInner_::settle_pending_return_`] 补进池。
    ///
    /// 有这个标记的条目**不能**被 [`RegistryInner_::prune_dock_`] 剪掉：剪掉就等于
    /// 永久丢掉这次归还（游标已越过它），复用池会退化成纯游标。
    pending_return_: bool,
}

impl<C> DockCtx_<C>
where
    C: TrConnAllocCfg + 'static,
{
    /// 空条目（未绑定、无子流、不欠归还）。
    fn new_(alloc: C::IdentityNodeAlloc) -> Self {
        DockCtx_ {
            unbind_requested_: Shared::new(
                core::sync::atomic::AtomicBool::new(false),
                alloc,
            ),
            bound_: false,
            chan_count_: 0usize,
            auto_: false,
            pending_return_: false,
        }
    }

    /// 是否「空」：未绑定、无活跃子流，也不欠归还。
    ///
    /// `bound_` 必须计入：绑定是**持久**占用，不能因为该 dock 上暂时没有子流就
    /// 把条目剪掉、把绑定状态一起丢掉。`pending_return_` 同理——它是「这次归还没
    /// 兑现」，剪掉条目就再也兑不了。
    ///
    /// 注册表里的**身份**不参与判空：`WaitClose` 墓碑与 listener / telegraph 哨兵行
    /// 都不需要 dock 级簿记，它们由 `bindings_` 自己管（见
    /// [`RegistryInner_::has_any_identity_`]）。
    fn is_empty_(&self) -> bool {
        self.chan_count_ == 0usize && !self.bound_ && !self.pending_return_
    }
}

/// 共享注册表的内部状态。
///
/// 这里**不单独保存供取用的分配器句柄**：三个用途的分配器都是 `ChannelRegistry_`
/// 的锁外字段（索引结构自身持有的分配器克隆属于结构内部状态，不在此列）。
/// 分配器实现 `AllocatorClone`（克隆等价、`allocate(&self)`），句柄本身没有需要
/// 互斥的共享可变状态；把它们留在锁内只会让「取分配器」也变成一次等锁。
struct RegistryInner_<C>
where
    C: TrConnAllocCfg + 'static,
{
    /// 协商结果：本层用到配额与拆流宽限期。
    opts_: BasicOpts,

    /// `local_dock` → dock 级簿记。
    docks_: crate::connection::dock_index_::DockBPlusTree_<C::PageAlloc, Dock, DockCtx_<C>>,

    /// **自动分配曾发出、现已归还、且归还时确实空着**的 dock，**先进先出**，供它优先
    /// 复用。
    ///
    /// 插入（`push_back`）只发生在 `unbind_dock_` 且该次绑定确实是自动分配给出的
    /// （`DockCtx_::auto_`）、并且注册表里已经没有以它为 local 的身份；解绑时不空的那些
    /// 先记 [`DockCtx_::pending_return_`]，由 [`RegistryInner_::settle_pending_return_`]
    /// 在它变空时补进来。取出（`pop_front`）发生在
    /// [`RegistryInner_::take_free_dock_`]，**出队即消费**。
    ///
    /// 池里有三条不变量（见 `assert_index_consistent_`）：值都落在候选范围内（自动分配
    /// 不从低号段发号）、**同一个 dock 至多出现一次**（由「出队即离开池」与「只有自动
    /// 归还才入池」保证）、以及**入池时它一定空闲**。「入池之后才变脏」的极少数情形由
    /// 出队时的 [`RegistryInner_::is_free_dock_`] 复核挡下，那个候选被消费掉。
    reusable_docks_: VecDeque<Dock, C::PageAlloc>,

    /// 自动分配的**单调游标**：下一个「从未被自动分配过」的候选 dock。
    ///
    /// 初值 [`K_FIRST_AUTO_DOCK`]，每次给出一个候选就前进一格，**永不回头**。
    /// 与 [`RegistryInner_::reusable_docks_`] 因此天然不重叠，二者合起来不需要
    /// 「分配过哪些 dock」的额外记录。取到 `wildcard` 表示「新号段用完了」，
    /// 此后只能靠复用池。
    next_fresh_dock_: Dock,

    /// `(local, remote)` → 身份；**唯一事实源**。
    bindings_: crate::connection::dock_index_::DockBPlusTree_<
        C::PageAlloc,
        (Dock, Dock),
        BindingSlot_<C>,
    >,

    /// `(remote, local)` → 活跃子流的反向索引。
    ///
    /// 当前协议路径**不依赖**它（每帧都同时带两个 dock），保留是为了让「只知
    /// `remote_dock`」的查询能以 O(log n + k) 枚举；只登记活跃 channel，
    /// `WaitClose` 不入索引（它是墓碑，不是活跃子流）。
    remote_index_:
        crate::connection::dock_index_::DockBPlusTree_<C::PageAlloc, (Dock, Dock), ()>,

    /// `(到期时刻, local, remote)` → 宽限态回收索引。
    ///
    /// 有了它，回收是「从最早到期的开始拿，直到没到期」的 O(k log n)，而不是全表
    /// O(n) 扫描；宽限态在高 churn 下数量可以很大。
    ///
    /// 时刻是**连接内毫秒**（自连接 epoch 起算，见 [`crate::time`]），因此这套索引
    /// 与「子流最后活动」用的是同一把尺子，也不需要任何 `Instant` 类型。
    wait_close_expiry_:
        crate::connection::dock_index_::DockBPlusTree_<C::PageAlloc, (u64, Dock, Dock), ()>,

    /// 整条连接上当前在册的**活跃子流**数（受 `max_channel_count` 约束）。
    total_: usize,

    /// 连接级失败（**首个**原因保留，之后的失败不再覆盖）。
    fail_: Option<MuxError>,
}

impl<C> RegistryInner_<C>
where
    C: TrConnAllocCfg + 'static,
{
    /// 回收已到期的 `WaitClose` 身份。
    ///
    /// 借助 [`RegistryInner_::wait_close_expiry_`] 的到期序，只动真正过期的条目：
    /// 每步 O(log n)，总计 O(k log n)（k 为本轮到期数）。
    ///
    /// 释放键时再确认它此刻**仍是** `WaitClose`：极端情况下该键可能已在同一
    /// 宽限期窗口内被别的路径改写（例如测试直接构造的配置），确认一次即可避免
    /// 误删活跃身份。
    fn reap_wait_close_(&mut self, now_millis: u64) {
        while let Option::Some((until, local_dock, remote_dock)) =
            self.wait_close_expiry_.iter().next().map(|(key, _)| *key)
        {
            if until > now_millis {
                break;
            }
            self.wait_close_expiry_
                .remove((until, local_dock, remote_dock));
            if matches!(
                self.bindings_.get((local_dock, remote_dock)).map(|(_, slot)| slot),
                Option::Some(BindingSlot_::WaitClose(_))
            ) {
                self.bindings_.remove((local_dock, remote_dock));
            }
            // 墓碑消失可能正好让这个 dock「空」下来——那正是兑现欠着的归还的时机
            // （见 [`RegistryInner_::settle_pending_return_`]）。同一 dock 上还有别的
            // 墓碑时这次复核不会兑现，要等最后一个走完。
            self.settle_pending_return_(local_dock);
        }
    }

    /// 释放「空」的 dock 条目：未绑定、无活跃子流、不欠归还。
    ///
    /// 注册表里的身份不参与判断：`WaitClose` 墓碑、listener 与 telegraph 哨兵行都
    /// 不需要 dock 级簿记，条目可以照剪（查询一律走 `bindings_`）。真正需要条目存活
    /// 的是 `bound_` 与 `pending_return_` 两项。
    fn prune_dock_(&mut self, dock: Dock) {
        let empty = match self.docks_.get(dock) {
            Option::Some((_, ctx)) => ctx.is_empty_(),
            Option::None => false,
        };
        if empty {
            self.docks_.remove(dock);
        }
    }

    /// `local_dock` 上是否已有**具体子流**（channel 或 wait-close）。
    fn has_concrete_identity_(&self, local_dock: Dock) -> bool {
        let (start, end) = channel_range_(local_dock);
        self.bindings_.range((start, end)).next().is_some()
    }

    /// `local_dock` 上是否还有**任何**身份（channel / wait-close / telegraph /
    /// listener，即含两个哨兵行）。
    ///
    /// 与只覆盖具体子流的 [`RegistryInner_::has_concrete_identity_`] 相对：自动分配
    /// 要的是「这个本地端口彻底空着」，因此 listener 与 telegraph 身份同样算占用。
    fn has_any_identity_(&self, local_dock: Dock) -> bool {
        self.bindings_
            .range((
                Bound::Included(telegraph_key_(local_dock)),
                Bound::Included(listener_key_(local_dock)),
            ))
            .next()
            .is_some()
    }

    /// 兑现一次**欠着的归还**：该 dock 没有待归还标记时是空操作。
    ///
    /// [`ChannelRegistry_::unbind_dock_`] 在解绑那一刻若发现注册表里还有以该
    /// `local_dock` 为 local 的身份，就**不**把它放进复用池，而是记下这个标记；此后
    /// 每当该 dock 上的身份被移除（宽限期到期回收、撤销未露面的登记、监听或 telegraph
    /// 结束），都由这里复核一次——真的空了才补进池。
    ///
    /// 这就是「池里永远只放此刻真能用的项」的实现：解绑时放不进去的先寄存，等它变空
    /// 再入池，而不是留在池里被一次次空扫。标记本身由 [`DockCtx_::is_empty_`] 兜住，
    /// 不会被 [`RegistryInner_::prune_dock_`] 剪掉。
    fn settle_pending_return_(&mut self, local_dock: Dock) {
        let pending = match self.docks_.get(local_dock) {
            Option::Some((_, ctx)) => ctx.pending_return_,
            Option::None => false,
        };
        if !pending || self.has_any_identity_(local_dock) {
            return;
        }
        if let Option::Some((_, ctx)) = self.docks_.get_mut(local_dock) {
            ctx.pending_return_ = false;
        }
        self.reusable_docks_.push_back(local_dock);
        self.prune_dock_(local_dock);
    }

    /// 候选是否**此刻可用**：未被独占绑定，且注册表里没有任何身份。
    ///
    /// 第二个条件就是「这个本地端口是不是空的」：一个归还过的 dock 上可能仍有活跃
    /// 子流（binding 被丢弃、子流还在跑），或者仍留着拆流宽限期的墓碑——那些 dock
    /// 对调用方都不是可用的临时端口（见模块文档「自动分配 dock」）。
    fn is_free_dock_(&self, local_dock: Dock) -> bool {
        let bound = self.docks_.get(local_dock).is_some_and(|(_, ctx)| ctx.bound_);
        !bound && !self.has_any_identity_(local_dock)
    }

    /// 就地取一个空闲 dock 并**占住它**（调用方须已持写锁）。
    ///
    /// `owner_alloc` 由调用方从 `ChannelRegistry_.owner_alloc_` 的锁外字段传入：
    /// 新建 dock 条目需要身份节点分配器，但取这个句柄本身不需要任何锁。
    ///
    /// 「找」与「占」是同一次调用：这正是自动分配对并发调用者原子化的全部秘密
    /// （见模块文档「自动分配 dock」）。两个来源依次尝试，任一成功即返回：
    ///
    /// 1. **复用池**：取**最早**归还的那一个（先进先出），出队 O(1)；
    /// 2. **新号段**：从 [`RegistryInner_::next_fresh_dock_`] 起找一个空闲候选。
    ///
    /// 池里的项都是**入池那一刻就空**的（见 [`ChannelRegistry_::unbind_dock_`] 的入池
    /// 条件），所以出队后通常直接可用。`is_free_dock_` 是一次复核，挡的是「入池之后才
    /// 变脏」的极少数情形：对端向我们已关闭监听的 dock 发来 `OPEN`
    /// （`reserve_inbound_` 只登记不回帧、不检查本地有没有 listener），或者调用方恰好
    /// 显式绑定了这个值。池不做就地摘除，这两种情形只能在这里**丢弃**该候选——代价是
    /// 放弃一个编号，但路径罕见，换来的是池不堆积、分配保持 O(1)。
    ///
    /// 新号段上的不可用候选只能**跳过**（游标永不回头），与「被调用方显式绑定占住」
    /// 同类代价。
    ///
    /// # Errors
    ///
    /// 两个来源都空 → [`ReserveErr_::DockInUse`]（候选耗尽）。
    fn take_free_dock_(&mut self, owner_alloc: &C::IdentityNodeAlloc) -> Result<Dock, ReserveErr_> {
        while let Option::Some(dock) = self.reusable_docks_.pop_front() {
            if !self.is_free_dock_(dock) {
                // 入池之后才变脏（见上）：池不做就地摘除，只能消费掉它。
                continue;
            }
            if !self.docks_.contains_key(dock) {
                self.docks_
                    .insert(dock, DockCtx_::new_(owner_alloc.clone()));
            }
            let ctx = self
                .docks_
                .get_mut(dock)
                .map(|(_, ctx)| ctx)
                .expect("刚刚补齐 dock 条目");
            ctx.bound_ = true;
            ctx.auto_ = true;
            return Result::Ok(dock);
        }
        while self.next_fresh_dock_ < Dock::wildcard() {
            let dock = self.next_fresh_dock_;
            // 上界是 `wildcard`，因此这里的 `+1` 最多把游标推到 `wildcard` 本身，
            // 不会溢出 `u32`。
            self.next_fresh_dock_ = Dock::new(dock.value() + 1u32);
            if !self.is_free_dock_(dock) {
                continue;
            }
            if !self.docks_.contains_key(dock) {
                self.docks_
                    .insert(dock, DockCtx_::new_(owner_alloc.clone()));
            }
            let ctx = self
                .docks_
                .get_mut(dock)
                .map(|(_, ctx)| ctx)
                .expect("刚刚补齐 dock 条目");
            ctx.bound_ = true;
            ctx.auto_ = true;
            return Result::Ok(dock);
        }
        Result::Err(ReserveErr_::DockInUse)
    }
}

/// [`TimerScan_::close_action_`] 的取值：连接不在关闭流程里，本轮没有连接级动作。
pub(crate) const K_CLOSE_NONE: u8 = 0u8;

/// [`TimerScan_::close_action_`] 的取值：连接处于等待关闭且**已经没有活跃子流**，
/// 调用方可以立刻收尾（取消三个循环）。
pub(crate) const K_CLOSE_IDLE: u8 = 1u8;

/// [`TimerScan_::close_action_`] 的取值：等待关闭已超过 `max_channel_timeout` 仍未
/// 收敛 —— 调用方应当**强制收尾**（超时路径，已提交字节是否送达不再可知）。
pub(crate) const K_CLOSE_TIMEOUT: u8 = 2u8;

/// 计时循环一次扫描的结果。
///
/// 字段私有、只经关联函数读出——与本模块其余类型同一条纪律。
pub(crate) struct TimerScan_ {
    /// 本轮认领到的动作条数（`actions` 切片的前缀）。
    actions_: usize,

    /// 是否因为动作批次已满而提前停下：调用方应当**立刻**再扫一轮，不要睡。
    full_: bool,

    /// 下一次必须醒来的连接内毫秒（`u64::MAX` = 当前没有需要等待的期限）。
    next_millis_: u64,

    /// **连接级关闭动作**（`K_CLOSE_*`）：`K_CLOSE_NONE` 之外的值都表示「调用方可以
    /// 收尾了」。它与逐子流的动作可以同轮并存。
    close_action_: u8,
}

impl TimerScan_ {
    /// 本轮认领到的动作条数。
    pub(crate) fn actions_(&self) -> usize {
        self.actions_
    }

    /// 是否因为批次满而提前停下。
    pub(crate) fn is_full_(&self) -> bool {
        self.full_
    }

    /// 下一次必须醒来的连接内毫秒。
    pub(crate) fn next_millis_(&self) -> u64 {
        self.next_millis_
    }

    /// 连接级关闭动作（`K_CLOSE_NONE` = 无）。
    ///
    /// 非 `K_CLOSE_NONE` 时调用方应当执行收尾：取消三个循环。收尾幂等，因此
    /// 「计时循环」与「复用循环」同时发现可以收尾也没有问题。
    pub(crate) fn close_action_(&self) -> u8 {
        self.close_action_
    }
}

/// 读写循环与 API 面共享的 dock / 子流身份索引。
///
/// 所有方法都取 `&self`：内部可变性由 `atomic_sync` 的**协作式读写锁**
/// （`rwlock::cooperative_arena::CooperativeRwLock`）提供。临界区都很短（映射增删与
/// 计数），且**不跨 `await`**；取锁一律 `acquire_session` + 异步获取
/// （`read_async` / `write_async().may_cancel_with(cancel).await`），因此争用时
/// 让出执行权、可被外部 cancel token 取消，也没有 CPU 忙等。
///
/// # 会话释放邮箱
///
/// 会话句柄的 `Drop` **不碰注册表**，只置身份节点上的原子位 + raise
/// `HINT_MAIN_RETIRED`；真正的身份表改动由 `main_loop` 的 retired 扫描落实
/// （[`ChannelRegistry_::reap_retired_`]）。因此 `Drop` 既不取锁也不阻塞。
///
/// # 分配
///
/// 四本索引在构造时各拿一份分配器克隆（`allocator_api` 的 `new_in`），此后每个
/// 条目的分配 / 归还都由该分配器承担，注册表本身不隐式分配。**锁外共享状态与锁内的
/// 表**放在同一个 `Shared` 根对象里：注册表在克隆时只做一次引用计数（见
/// [`RegistryShared_`]）。
///
/// 已知例外：外层锁 `CooperativeRwLockOwned` 内部用全局 `Arc` 持有同步核心
/// （`atomic_sync` 尚未支持 `allocator_api`），即**每次连接一次**的全局分配；
/// 释放邮箱走定容通道（`mpmc_chan`，满时进入自旋锁暂存），同样是全局分配
/// （已有例外）。后续引入 `TrMaxAllocConfig` 时会连同这两处一起记账。
//-- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ----
// 锁外共享状态
//-- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ----
/// 注册表里**跨克隆共享、且必须在锁外访问**的状态。
///
/// # 为什么是一个原子字
///
/// 这些状态原本是六个独立的 `Shared<Atomic…>` / `Shared<NotifySlot_>`：每连接六次
/// 堆分配，每次读还要挑一个原子。它们都是「小整数 / 位集」，因此压进同一个
/// `AtomicU64`：
///
/// ```text
/// bit  0- 1  state_（Normal / WaitingClose / ForcedClose）
/// bit  2- 3  fail_kind_（无 / PeerClosed / Transport / Protocol）
/// bit  4     timer_wake_ 的持久通知位
/// bit  8-31  write_hint_ 掩码（24 位）
/// bit 32-55  read_hint_ 掩码（24 位）
/// ```
///
/// 三路 waker 仍是各自独立的槽（`Option<Waker>` 无法压进位域），但它们内联在同一个
/// 结构里，随注册表根部**一次分配**。
///
/// # 顺序
///
/// 所有置位用 `Release` / `AcqRel`，读取用 `Acquire`：状态位与通知位必须对
/// 「先置位、后登记 waker」的等待方可见（协议见 [`NotifySlot_`]）。
pub(crate) struct RegistryShared_ {
    /// 位域（布局见类型文档）。
    flags_: AtomicU64,

    /// 进入「等待关闭」的连接内毫秒（未进入时为 `0`）。
    close_since_millis_: AtomicU64,

    /// 计时循环的 waker 槽。
    timer_waker_: SpinningMutexOwned<Option<Waker>>,

    /// 写循环的 waker 槽。
    write_waker_: SpinningMutexOwned<Option<Waker>>,

    /// 读循环的 waker 槽。
    read_waker_: SpinningMutexOwned<Option<Waker>>,
}

// 位布局（与 `RegistryShared_` 的类型文档同步维护）。
const STATE_SHIFT: u32 = 0u32;
const STATE_MASK: u64 = 0b11u64;
const FAIL_SHIFT: u32 = 2u32;
const FAIL_MASK: u64 = 0b11u64;
const TIMER_WAKE_BIT: u64 = 1u64 << 4usize;
const WRITE_HINT_SHIFT: u32 = 8u32;
const READ_HINT_SHIFT: u32 = 32u32;
/// 每个方向的提示掩码宽度。24 位足够覆盖当前全部 `HINT_*` 位，并留出扩展余量。
const HINT_MASK: u64 = 0x00ff_ffffu64;
const WRITE_HINT_MASK: u64 = HINT_MASK << WRITE_HINT_SHIFT;
const READ_HINT_MASK: u64 = HINT_MASK << READ_HINT_SHIFT;

/// 在 waker 槽锁下访问内容（不可取消的自旋等待）。
fn with_waker_<R>(
    slot: &SpinningMutexOwned<Option<Waker>>,
    f: impl FnOnce(&mut Option<Waker>) -> R,
) -> R {
    let mut session = slot.lock_session();
    let mut guard = session
        .lock()
        .wait_or(|| unreachable!("不可取消的自旋锁不会以取消告终"));
    f(&mut guard)
}

/// 取走并唤醒 waker（锁外 `wake`）。
fn wake_slot_(slot: &SpinningMutexOwned<Option<Waker>>) {
    let waker = with_waker_(slot, |content| content.take());
    if let Option::Some(waker) = waker {
        waker.wake();
    }
}

/// 登记 waker（同一个 waker 不重复 clone）。
fn register_waker_(slot: &SpinningMutexOwned<Option<Waker>>, cx: &mut Context<'_>) {
    with_waker_(slot, |content| {
        let replace = match content.as_ref() {
            Option::Some(old) => !old.will_wake(cx.waker()),
            Option::None => true,
        };
        if replace {
            *content = Option::Some(cx.waker().clone());
        }
    });
}

impl RegistryShared_ {
    /// 全零（`Normal` / 无失败 / 无通知）。
    fn new_() -> Self {
        RegistryShared_ {
            flags_: AtomicU64::new(0u64),
            close_since_millis_: AtomicU64::new(0u64),
            timer_waker_: SpinningMutexOwned::new_owned(Option::None),
            write_waker_: SpinningMutexOwned::new_owned(Option::None),
            read_waker_: SpinningMutexOwned::new_owned(Option::None),
        }
    }

    /// 当前生命周期状态。
    fn state_(&self) -> u8 {
        ((self.flags_.load(Ordering::Acquire) >> STATE_SHIFT) & STATE_MASK) as u8
    }

    /// 是否已经进入优雅关闭（`WaitingClose` 或 `ForcedClose`）。
    fn is_closing_(&self) -> bool {
        matches!(
            self.state_(),
            K_STATE_WAITING_CLOSE | K_STATE_FORCED_CLOSE
        )
    }


    /// 尝试从 `Normal` 迁移到 `WaitingClose`；首次成功时记下关闭起点。
    fn enter_waiting_close_(&self, now_millis: u64) -> bool {
        let mut current = self.flags_.load(Ordering::Acquire);
        loop {
            if ((current >> STATE_SHIFT) & STATE_MASK) != u64::from(K_STATE_NORMAL) {
                return false;
            }
            let next = (current & !(STATE_MASK << STATE_SHIFT))
                | (u64::from(K_STATE_WAITING_CLOSE) << STATE_SHIFT);
            match self.flags_.compare_exchange_weak(
                current,
                next,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Result::Ok(_) => break,
                Result::Err(observed) => current = observed,
            }
        }
        self.close_since_millis_.store(now_millis, Ordering::Release);
        true
    }

    /// 把 `WaitingClose` 改写成 `ForcedClose`（幂等）。
    fn mark_forced_close_(&self) {
        let mut current = self.flags_.load(Ordering::Acquire);
        loop {
            if ((current >> STATE_SHIFT) & STATE_MASK) != u64::from(K_STATE_WAITING_CLOSE) {
                return;
            }
            let next = (current & !(STATE_MASK << STATE_SHIFT))
                | (u64::from(K_STATE_FORCED_CLOSE) << STATE_SHIFT);
            match self.flags_.compare_exchange_weak(
                current,
                next,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Result::Ok(_) => return,
                Result::Err(observed) => current = observed,
            }
        }
    }

    /// 进入等待关闭的连接内毫秒。
    fn close_since_millis_(&self) -> u64 {
        self.close_since_millis_.load(Ordering::Acquire)
    }

    /// 首个连接级失败的种类（`0` = 无失败）。
    fn fail_kind_(&self) -> u8 {
        ((self.flags_.load(Ordering::Acquire) >> FAIL_SHIFT) & FAIL_MASK) as u8
    }

    /// 记下首个连接级失败的种类（调用方保证只在 `fail_` 为空时调用）。
    fn mark_fail_kind_(&self, kind: u8) {
        let bits = (u64::from(kind) & FAIL_MASK) << FAIL_SHIFT;
        self.flags_.fetch_or(bits, Ordering::Release);
    }

    /// 置计时循环的持久通知位并唤醒。
    fn raise_timer_(&self) {
        self.flags_.fetch_or(TIMER_WAKE_BIT, Ordering::Release);
        wake_slot_(&self.timer_waker_);
    }


    /// 置写循环提示位并唤醒。
    fn raise_write_hint_(&self, bits: u64) {
        let masked = (bits & HINT_MASK) << WRITE_HINT_SHIFT;
        if masked == 0u64 {
            return;
        }
        self.flags_.fetch_or(masked, Ordering::Release);
        wake_slot_(&self.write_waker_);
    }

    /// 取走并清除写循环提示位。
    fn take_write_hint_(&self) -> u64 {
        let removed = self.flags_.fetch_and(!WRITE_HINT_MASK, Ordering::AcqRel);
        (removed & WRITE_HINT_MASK) >> WRITE_HINT_SHIFT
    }

    /// 等写循环的下一次提示。
    fn poll_write_hint_(&self, cx: &mut Context<'_>) -> Poll<u64> {
        let bits = self.take_write_hint_();
        if bits != 0u64 {
            return Poll::Ready(bits);
        }
        register_waker_(&self.write_waker_, cx);
        let bits = self.take_write_hint_();
        if bits != 0u64 {
            Poll::Ready(bits)
        } else {
            Poll::Pending
        }
    }

    /// 置读循环提示位并唤醒。
    fn raise_read_hint_(&self, bits: u64) {
        let masked = (bits & HINT_MASK) << READ_HINT_SHIFT;
        if masked == 0u64 {
            return;
        }
        self.flags_.fetch_or(masked, Ordering::Release);
        wake_slot_(&self.read_waker_);
    }

    /// 取走并清除读循环提示位。
    fn take_read_hint_(&self) -> u64 {
        let removed = self.flags_.fetch_and(!READ_HINT_MASK, Ordering::AcqRel);
        (removed & READ_HINT_MASK) >> READ_HINT_SHIFT
    }

    /// 等读循环的下一次提示。
    fn poll_read_hint_(&self, cx: &mut Context<'_>) -> Poll<u64> {
        let bits = self.take_read_hint_();
        if bits != 0u64 {
            return Poll::Ready(bits);
        }
        register_waker_(&self.read_waker_, cx);
        let bits = self.take_read_hint_();
        if bits != 0u64 {
            Poll::Ready(bits)
        } else {
            Poll::Pending
        }
    }
}

/// 注册表根：锁外小状态 + 锁内的表，**同一次分配**。
///
/// 原来每个锁外分量各自一个 `Shared`（每连接六次分配）；合并之后注册表在克隆时
/// 只做一次引用计数，`MuxCore::drop` 仍可经 `root_.shared_` 不取锁地推进关闭。
struct RegistryRoot_<C>
where
    C: TrConnAllocCfg + 'static,
{
    /// 锁外共享状态（原子域 + 三路 waker）。
    shared_: RegistryShared_,

    /// 锁内的身份表与配额。
    ///
    /// 锁的共享内核（`CooperativeRwCoreArena`）与等待队列节点都由
    /// [`C::ConnStaticAlloc`] 分配：上游 `abs_sync@6356f5b` 起 `new_owned_in`
    /// 把同一个 `A` 同时用于内核指针与等待队列，因此这里不再有小块落到 `PageAlloc`。
    inner_: CooperativeRwLockOwned<
        RegistryInner_<C>,
        AtomicUsize,
        crate::x_deps::atomex::StrictOrderings,
        C::ConnStaticAlloc,
    >,

    /// 写循环的 `Attach` 通道发送端：一次性环半部从这里交给写循环。
    mux_inbox_tx_: WriteAttachTx_<C>,

    /// 写循环的 `Attach` 通道接收端（`mux_loop` 独占）。
    mux_inbox_rx_: WriteAttachRx_<C>,

    /// 读循环的 `Attach` 通道发送端（同上）。
    demux_inbox_tx_: ReadAttachTx_<C>,

    /// 读循环的 `Attach` 通道接收端（`demux_loop` 独占）。
    demux_inbox_rx_: ReadAttachRx_<C>,
}

/// `Attach` inbox 的容量（每连接一条；满时建流方按背压等待）。
pub(crate) const ATTACH_INBOX_CAP: usize = 64usize;

/// 写侧 `Attach` 通道的缓冲区。
type WriteAttachBuf_<C> = MpmcBuf<WriteAttach_<C>, ATTACH_INBOX_CAP>;

/// 写侧 `Attach` 通道的发送端（通道分配器取 `C::MpmcAlloc`）。
type WriteAttachTx_<C> = mpmc_chan::Sender<
    'static,
    WriteAttach_<C>,
    ATTACH_INBOX_CAP,
    WriteAttachBuf_<C>,
    MpmcChanCfg_<<C as TrConnAllocCfg>::MpmcAlloc>,
>;

/// 写侧 `Attach` 通道的接收端。
type WriteAttachRx_<C> = mpmc_chan::Receiver<
    'static,
    WriteAttach_<C>,
    ATTACH_INBOX_CAP,
    WriteAttachBuf_<C>,
    MpmcChanCfg_<<C as TrConnAllocCfg>::MpmcAlloc>,
>;

/// 写循环等一条 `Attach` 的 future。
pub(crate) type WriteAttachRecvAsync_<'f, C> = RecvAsync<
    'static,
    'f,
    'f,
    WriteAttach_<C>,
    WriteAttachBuf_<C>,
    MpmcChanCfg_<<C as TrConnAllocCfg>::MpmcAlloc>,
    ATTACH_INBOX_CAP,
>;

/// 读侧 `Attach` 通道的缓冲区。
type ReadAttachBuf_<C> = MpmcBuf<ReadAttach_<C>, ATTACH_INBOX_CAP>;

/// 读侧 `Attach` 通道的发送端（通道分配器取 `C::MpmcAlloc`）。
type ReadAttachTx_<C> = mpmc_chan::Sender<
    'static,
    ReadAttach_<C>,
    ATTACH_INBOX_CAP,
    ReadAttachBuf_<C>,
    MpmcChanCfg_<<C as TrConnAllocCfg>::MpmcAlloc>,
>;

/// 读侧 `Attach` 通道的接收端。
type ReadAttachRx_<C> = mpmc_chan::Receiver<
    'static,
    ReadAttach_<C>,
    ATTACH_INBOX_CAP,
    ReadAttachBuf_<C>,
    MpmcChanCfg_<<C as TrConnAllocCfg>::MpmcAlloc>,
>;

/// 读循环等一条 `Attach` 的 future。
pub(crate) type ReadAttachRecvAsync_<'f, C> = RecvAsync<
    'static,
    'f,
    'f,
    ReadAttach_<C>,
    ReadAttachBuf_<C>,
    MpmcChanCfg_<<C as TrConnAllocCfg>::MpmcAlloc>,
    ATTACH_INBOX_CAP,
>;

/// 四个循环取消令牌在 `ChannelRegistry_.loops_` 里的下标。
///
/// 顺序与 [`ChannelRegistry_::new_`] 的数组初始化一致。所有 `loop_token_` 调用点都
/// 用这组常量而不是裸数字——「0 是解复用、3 是 main」这类约定不应散落在调用点。
pub(crate) const K_LOOP_DEMUX: usize = 0usize;

/// 复用（写）循环。
pub(crate) const K_LOOP_MUX: usize = 1usize;

/// 计时（保活 / 空闲超时）循环。
pub(crate) const K_LOOP_TIMER: usize = 2usize;

/// 控制面（`main_loop`）循环。
pub(crate) const K_LOOP_MAIN: usize = 3usize;

/// `loop_local_allocs_` 的下标：解复用循环。
pub(crate) const K_LOCAL_DEMUX: usize = 0usize;

/// `loop_local_allocs_` 的下标：复用循环。
pub(crate) const K_LOCAL_MUX: usize = 1usize;

/// `loop_local_allocs_` 的下标：控制面循环。
pub(crate) const K_LOCAL_MAIN: usize = 2usize;

/// 连接四个 `BumpListAlloc` 槽位的统计快照。
///
/// 只在 `bump-stats` 特性下存在，由 [`MuxConnection::slot_stats`](super::MuxConnection::slot_stats)
/// 返回。字段口径与 `bumplist_alloc::BumpListStats` 一致：
///
/// - `pages` 包含永远保留的第一页，因此空槽位基线是 1；
/// - `live_bytes` 是通过该槽位分配、尚未释放的 `Layout::size()` 之和；
/// - `peak_bytes` 是历史峰值；`allocations` / `deallocations` 是成功分配 / 释放次数。
///
/// 连接存活期间，槽位里本来就有连接级对象（注册表根、取消令牌、`MuxCore` 等），
/// 因此 `live_bytes` 不会为 0；判断是否泄漏要对比**每轮 teardown 前的基线**。
#[cfg(feature = "bump-stats")]
#[derive(Debug, Clone, Copy, Default)]
pub struct SlotStats {
    /// 连接级静态槽位（`ConnStaticAlloc`）。
    pub conn_static: BumpListStats,

    /// 身份节点槽位（`IdentityNodeAlloc`）。
    pub identity_node: BumpListStats,

    /// 请求 / 事务槽位（`RequestAlloc`）。
    pub request: BumpListStats,

    /// 三个循环本地槽位（解复用 / 复用 / 控制面）。
    pub loop_local: [BumpListStats; 3],
}

/// 身份表 / dock 索引 / 会话通道的注册表句柄。
///
/// 参数是**分配器配置**而不是分配器实例：各槽位实例（`ConnStaticAlloc` /
/// `IdentityNodeAlloc` / `RequestAlloc` 与三个 `LoopLocalAlloc`）都在
/// [`ChannelRegistry_::new_`] 里各建一次，随后按寿命分发给连接内部对象。
pub(crate) struct ChannelRegistry_<C>
where
    C: TrConnAllocCfg + 'static,
{
    /// 注册表根：**锁外共享状态 + 锁内的表**，每连接一次分配。
    ///
    /// 克隆注册表只做一次引用计数；`root_.shared_` 的部分可以在**不取锁**的前提下
    /// 推进关闭与发通知（`MuxCore::drop` 依赖这一点）。
    root_: Shared<RegistryRoot_<C>, C::ConnStaticAlloc>,

    /// 四个循环的取消令牌：`0` = 解复用、`1` = 复用、`2` = 计时（保活 / 空闲超时）。
    ///
    /// **放在锁外**：构造后不再变化，因此取用与触发都无需取锁（`Drop` 路径要的
    /// 正是这一点）。
    loops_: [CancelToken_<C::ConnStaticAlloc>; 4],

    /// 数据面本地表分配器的**锁外克隆**：读 / 写循环启动时取一次，用来建各自的
    /// 本地表。分配器是并发安全的纯句柄，克隆不需要任何互斥（见
    /// [`ChannelRegistry_::local_table_alloc_`] 的文档）。
    ///
    /// issue #4 起本地表与注册表索引树一样走 `PageAlloc`：树自身的 2 KiB chunk 由
    /// 容器内部管理，不外套 `BumpListAlloc`。
    table_alloc_: C::PageAlloc,

    /// 页来源的**锁外克隆**：循环的大块暂存（`payload` / `scratch` / `rx_scratch`）
    /// 直接向它要，不外套 `BumpListAlloc`（issue #4 §3）。
    page_alloc_: C::PageAlloc,

    /// 连接级静态对象槽位（issue #4）：注册表根、取消令牌、`MuxCore`、
    /// `Shared<ControlStateInner_>` / `Shared<PublicChannelInner_>`、公共 ring 控制块
    /// 与协作式锁都从它分配。
    conn_static_alloc_: C::ConnStaticAlloc,

    /// 身份节点槽位：身份节点、`unbind_requested_` 与子流环控制块。
    identity_node_alloc_: C::IdentityNodeAlloc,

    /// 请求 / 事务槽位：`Tcs_`、pending ring、建流暂存与冷路径 `Vec`。
    request_alloc_: C::RequestAlloc,

    /// 三个循环各自的本地槽位（解复用 / 复用 / 控制面各一个）。
    loop_local_allocs_: [C::LoopLocalAlloc; 3],
}

impl<C> Clone for ChannelRegistry_<C>
where
    C: TrConnAllocCfg + 'static,
{
    fn clone(&self) -> Self {
        #[cfg(feature = "test-loop-probe")]
        crate::connection::loop_probe_::registry_clone_();
        ChannelRegistry_ {
            // 根对象只做一次引用计数：锁外状态与锁内的表都指向同一份。
            root_: self.root_.clone(),
            loops_: self.loops_.clone(),
            // 分配器句柄按值克隆：只加共享计数，不复制分配器状态。
            table_alloc_: self.table_alloc_.clone(),
            page_alloc_: self.page_alloc_.clone(),
            conn_static_alloc_: self.conn_static_alloc_.clone(),
            identity_node_alloc_: self.identity_node_alloc_.clone(),
            request_alloc_: self.request_alloc_.clone(),
            loop_local_allocs_: self.loop_local_allocs_.clone(),
            // 邮箱按值克隆：生产端共享同一条队列，消费端因此有**多个** drain 者。
        }
    }
}

/// 诊断：`ChannelRegistry_` 的 clone / drop 平衡。
///
/// 只在 `test-loop-probe` 下存在。注册表持有全部槽位分配器句柄，只要还有一份
/// clone 存活，槽位首页就不会归还；`registry_drops_` 与 `core_drops_` 的差值可以
/// 直接回答「连接收尾后注册表是否还被人拿着」。
#[cfg(feature = "test-loop-probe")]
impl<C> Drop for ChannelRegistry_<C>
where
    C: TrConnAllocCfg + 'static,
{
    fn drop(&mut self) {
        crate::connection::loop_probe_::registry_drop_();
    }
}

/// 从建流期 message ring 读 outgoing 载荷时的失败原因。
///
/// - `Cancelled`：等锁被取消，或 ring 在读完前缀后提前关闭；
/// - `TooLarge`：声明长度超过调用方给的缓冲（等价于旧路径的 `FrameTooLarge`）。
#[derive(Debug)]
pub(crate) enum ReadOutgoingErr_ {
    /// 等锁被取消 / ring 关闭。
    Cancelled,

    /// 消息长度超过调用方缓冲。
    TooLarge,
}

impl<C> ChannelRegistry_<C>
where
    C: TrConnAllocCfg + 'static,
{
    /// 四个槽位的统计快照；仅 `bump-stats` 特性下存在。
    ///
    /// 读取是 O(1) 的 `Relaxed` 原子读，不加锁、不分配。各槽位来自不同时刻，不是
    /// 一致快照（见 [`SlotStats`]）。
    #[cfg(feature = "bump-stats")]
    pub(crate) fn slot_stats_(&self) -> SlotStats {
        SlotStats {
            conn_static: self.conn_static_alloc_.stats(),
            identity_node: self.identity_node_alloc_.stats(),
            request: self.request_alloc_.stats(),
            loop_local: [
                self.loop_local_allocs_[K_LOCAL_DEMUX].stats(),
                self.loop_local_allocs_[K_LOCAL_MUX].stats(),
                self.loop_local_allocs_[K_LOCAL_MAIN].stats(),
            ],
        }
    }

    /// 取**数据面本地表**的分配器（读 / 写循环按需为本地表分配）。
    ///
    /// # 为什么是同步的
    ///
    /// `C::PageAlloc` 的约束是 `AllocatorClone + Send + Sync`：
    /// `Allocator::allocate` 取 `&self`，且 `AllocatorClone` 保证每个克隆都与原件
    /// 等价（谁分配的块谁都能释放）。因此「取一个分配器句柄」只是一次引用计数
    /// `+1`，没有任何需要互斥的共享可变状态。旧实现把它放在注册表的协作式读写锁
    /// 里、克隆前先取读锁，是把并发安全的分配器当成了普通字段——本方法因此不再
    /// `await`、不再返回 `Result`，调用方也不会在循环启动时等锁。
    pub(crate) fn local_table_alloc_(&self) -> C::PageAlloc {
        self.table_alloc_.clone()
    }

    /// 扫描「发送环已排空、等待 main 组 `CLOSE(FIN)`」的子流。
    ///
    /// 返回 `(pair, owner)` 列表；owner 用来在帧写进公共 TX ring 之后置
    /// `FIN_ENQUEUED`。列表用连接结构分配器，冷路径且通常很短。
    pub(crate) async fn scan_tx_drained_<K: TrCancellationToken>(
        &self,
        cancel: K,
    ) -> Result<
        alloc::vec::Vec<
            ((Dock, Dock), ChannelOwner_<C::IdentityNodeAlloc>),
            C::RequestAlloc,
        >,
        ReserveErr_,
    > {
        let mut session = self.root_.inner_.acquire_session();
        let guard = acquire_read_(&mut session, cancel).await?;
        let mut out = alloc::vec::Vec::new_in(self.request_alloc_.clone());
        for (pair, binding) in guard.bindings_.iter() {
            let BindingSlot_::Channel(ctx) = binding else {
                continue;
            };
            if ctx.rec_.is_tx_drained_()
                && !ctx.rec_.is_fin_enqueued_()
                && !ctx.rec_.is_local_fin_sent_()
            {
                out.push((*pair, ctx.rec_.clone()));
            }
        }
        Result::Ok(out)
    }

    /// 扫描「应用已关闭接收方向、等待 main 组 `CLOSE(RESET)`」的子流。
    ///
    /// 若本端发送方向也已封口，RESET 必须排在 FIN 之后：只有 `LOCAL_FIN_SENT` 之后
    /// 才把该子流返回，避免 RESET 越过 FIN 导致对端少一次释放触发点。
    pub(crate) async fn scan_reset_pending_<K: TrCancellationToken>(
        &self,
        cancel: K,
    ) -> Result<
        alloc::vec::Vec<
            ((Dock, Dock), ChannelOwner_<C::IdentityNodeAlloc>),
            C::RequestAlloc,
        >,
        ReserveErr_,
    > {
        let mut session = self.root_.inner_.acquire_session();
        let guard = acquire_read_(&mut session, cancel).await?;
        let mut out = alloc::vec::Vec::new_in(self.request_alloc_.clone());
        for (pair, binding) in guard.bindings_.iter() {
            let BindingSlot_::Channel(ctx) = binding else {
                continue;
            };
            if !ctx.rec_.is_app_rx_closed_()
                || ctx.rec_.is_reset_enqueued_()
                || ctx.rec_.is_local_reset_flushed_()
            {
                continue;
            }
            if ctx.rec_.is_app_tx_closed_() && !ctx.rec_.is_local_fin_sent_() {
                continue;
            }
            out.push((*pair, ctx.rec_.clone()));
        }
        Result::Ok(out)
    }

    /// 取**连接级 bump arena** 的句柄（请求完成源 `Tcs_` 从这里分配）。
    pub(crate) fn arena_(&self) -> &ConnArena_<C> {
        &self.request_alloc_
    }

    /// 取**连接内部结构分配器**的锁外克隆（临时缓冲 `Owned<[u8], _>` 用）。
    ///
    /// 分配器是并发安全的纯句柄（`AllocatorClone`），且本字段构造后只读；克隆它
    /// 不需要任何互斥，因此这是同步访问器，调用方不必为了取分配器去等注册表锁。
    pub(crate) fn request_alloc_(&self) -> C::RequestAlloc {
        self.request_alloc_.clone()
    }

    /// 释放所有「两个方向都已在协议层收尾」的子流身份（`main_loop` 专用）。
    ///
    /// # 判据与「恰好一次」
    ///
    /// 判据是 [`ChannelState_::claim_release_`] 的**一次性 CAS**：它把「发送方向已收尾」
    /// （`LOCAL_FIN_SENT` / 对端 `RESET`）与「接收方向已收尾」（应用关读 / 对端 `FIN`）
    /// 放在同一次比较交换里，因此同一把闸门只可能成功一次——写循环重复 raise
    /// [`HINT_MAIN_RELEASE`] 不会重复释放，也不会重复上报 `on_channel_closed`。
    ///
    /// 认领与「转宽限态」在**同一把写锁**内完成：若分两次取锁，认领成功之后锁失败
    /// 会让该子流带着 `RELEASED` 位永远留在活跃表里（`claim_release_` 不再成功，
    /// 也没有别的路径替它转宽限态）。
    ///
    /// # 为什么还要求 `LOCAL_RESET_FLUSHED`
    ///
    /// 应用关掉接收方向时，本端仍欠对端一条 `CLOSE(RESET)`；那条帧由 `main_loop`
    /// 写进公共 TX ring，写循环在刷空后置 `LOCAL_RESET_FLUSHED`。若在这里提前释放，
    /// 身份变成 `WaitClose` 之后 [`scan_reset_pending_`](Self::scan_reset_pending_)
    /// 就再也看不到它，`RESET` 会永久丢失。因此「欠 `RESET`」的子流等帧上线后再释放
    /// ——写循环那时会再 raise 一次提示。
    ///
    /// # 返回值
    ///
    /// `(本次释放的 (pair, owner) 列表, 释放后活跃子流是否归零)`。列表按 `RequestAlloc`
    /// 分配，只在**确实有释放**时发生（空 `Vec::new_in` 不分配）。
    ///
    /// [`ChannelState_::claim_release_`]: crate::connection::owner_::ChannelState_::claim_release_
    /// [`HINT_MAIN_RELEASE`]: crate::connection::control_state_::HINT_MAIN_RELEASE
    pub(crate) async fn release_done_channels_<K: TrCancellationToken>(
        &self,
        now_millis: u64,
        cancel: K,
    ) -> Result<
        (
            alloc::vec::Vec<
                ((Dock, Dock), ChannelOwner_<C::IdentityNodeAlloc>),
                C::RequestAlloc,
            >,
            bool,
        ),
        ReserveErr_,
    > {
        let mut session = self.root_.inner_.acquire_session();
        let mut guard = acquire_write_(&mut session, cancel).await?;
        let alloc = self.request_alloc_.clone();
        let inner = &mut *guard;
        inner.reap_wait_close_(now_millis);
        let mut out = alloc::vec::Vec::new_in(alloc);
        // 第一步：只动 owner 的状态字（CAS），不改表，因此可以边遍历边收集。
        for (pair, binding) in inner.bindings_.iter() {
            let BindingSlot_::Channel(ctx) = binding else {
                continue;
            };
            // 欠一条 `RESET` 的子流先不释放（原因见类型文档）。
            if ctx.rec_.is_app_rx_closed_() && !ctx.rec_.is_local_reset_flushed_() {
                continue;
            }
            if ctx.rec_.claim_release_() {
                out.push((*pair, ctx.rec_.clone()));
            }
        }
        // 第二步：把已认领的身份改成宽限态（墓碑）。认领与这里之间不会有人改动表
        // ——同一把写锁内，而 `main_loop` 是唯一写者。
        let until = now_millis.saturating_add(millis_of_(inner.opts_.max_channel_wait_close));
        for (pair, _) in out.iter() {
            let (local_dock, remote_dock) = *pair;
            inner.bindings_.insert(
                (local_dock, remote_dock),
                BindingSlot_::WaitClose(WaitCloseCtx_),
            );
            inner
                .wait_close_expiry_
                .insert((until, local_dock, remote_dock), ());
            inner.remote_index_.remove((remote_dock, local_dock));
            inner.total_ = inner.total_.saturating_sub(1usize);
            if let Option::Some((_, dock)) = inner.docks_.get_mut(local_dock) {
                dock.chan_count_ = dock.chan_count_.saturating_sub(1usize);
            }
            inner.prune_dock_(local_dock);
        }
        let became_idle = inner.total_ == 0usize;
        Result::Ok((out, became_idle))
    }

    /// 取走最多 `budget` 条「待通告」的接收窗口快照（`main_loop` 专用）。
    ///
    /// `demux_loop` 只负责记账与 raise `HINT_MAIN_WINDOW_DIRTY`；判定
    /// （`should_report`）是**消费式**的（取了就记为已通告），因此由 `main_loop`
    /// 在**确认公共 TX 有空间之后**调用本方法。空间不足时一个都不取——快照留在窗口
    /// 里，下一轮提示再来。
    ///
    /// 结果写进调用方给的**定长缓冲**（`main_loop` 的栈上数组）：本方法不分配，
    /// 也不在锁内唤醒任何人——`notify_tx_ready_` 由调用方在锁外做。
    pub(crate) async fn take_window_reports_<K: TrCancellationToken, const N: usize>(
        &self,
        budget: usize,
        out: &mut [Option<((Dock, Dock), WindowReport)>; N],
        cancel: K,
    ) -> Result<usize, ReserveErr_> {
        let mut session = self.root_.inner_.acquire_session();
        let guard = acquire_read_(&mut session, cancel).await?;
        if budget == 0usize || N == 0usize {
            return Result::Ok(0usize);
        }
        let limit = budget.min(N);
        let mut count = 0usize;
        for (pair, binding) in guard.bindings_.iter() {
            if count >= limit {
                break;
            }
            let BindingSlot_::Channel(ctx) = binding else {
                continue;
            };
            if let Option::Some(report) = ctx.rec_.recv_take_report_() {
                out[count] = Option::Some((*pair, report));
                count += 1usize;
            }
        }
        Result::Ok(count)
    }

    /// 建立注册表：分配根对象与四本索引，并为四个循环建好取消令牌。
    ///
    /// 各槽位实例在这里**各建一次**（`LoopLocalAlloc` 三次）：每个槽位是独立的
    /// `BumpListAlloc`，页来源统一取 `cfg.page_alloc()`，页大小按槽位可覆盖
    /// （默认 `P2K`）。根对象 / 取消令牌 / 协作式锁走 `ConnStaticAlloc`。
    ///
    /// # Panics
    ///
    /// 分配根对象或任一槽位首页失败时 panic（与标准库容器在 OOM 时的行为一致）。
    /// 调用方应按 `max_channel_count` 量级准备分配器。
    pub(crate) fn new_(opts: BasicOpts, cfg: C) -> Self {
        let page_alloc = cfg.page_alloc();
        let conn_static_alloc = <C::ConnStaticAlloc as TrSlotAlloc>::create_(
            page_alloc.clone(),
            cfg.conn_static_page_size(),
        )
        .expect("连接级静态槽位第一页应当可分配");
        let identity_node_alloc = <C::IdentityNodeAlloc as TrSlotAlloc>::create_(
            page_alloc.clone(),
            cfg.identity_node_page_size(),
        )
        .expect("身份节点槽位第一页应当可分配");
        let request_alloc = <C::RequestAlloc as TrSlotAlloc>::create_(
            page_alloc.clone(),
            cfg.request_page_size(),
        )
        .expect("请求槽位第一页应当可分配");
        let loop_local_allocs = [
            <C::LoopLocalAlloc as TrSlotAlloc>::create_(
                page_alloc.clone(),
                cfg.loop_local_page_size(),
            )
            .expect("循环本地槽位第一页应当可分配"),
            <C::LoopLocalAlloc as TrSlotAlloc>::create_(
                page_alloc.clone(),
                cfg.loop_local_page_size(),
            )
            .expect("循环本地槽位第一页应当可分配"),
            <C::LoopLocalAlloc as TrSlotAlloc>::create_(
                page_alloc.clone(),
                cfg.loop_local_page_size(),
            )
            .expect("循环本地槽位第一页应当可分配"),
        ];
        let table_alloc = page_alloc.clone();
        let attach_alloc = cfg.mpmc_alloc();
        let loops = [
            // 0：解复用（transport Rx → 各子流接收环）
            // 1：复用（各子流发送环 → transport Tx）
            // 2：计时（保活 PULSE 与空闲超时拆流）
            // 3：控制面（Listener 入向、建流 / 拆流事务、Attach 分发）
            CancelToken_::new_(conn_static_alloc.clone()),
            CancelToken_::new_(conn_static_alloc.clone()),
            CancelToken_::new_(conn_static_alloc.clone()),
            CancelToken_::new_(conn_static_alloc.clone()),
        ];
        let docks_ = crate::connection::dock_index_::DockBPlusTree_::new_in(page_alloc.clone())
            .expect("2 KiB B+ 树足以容纳 dock 条目");
        let bindings_ = crate::connection::dock_index_::DockBPlusTree_::new_in(page_alloc.clone())
            .expect("2 KiB B+ 树足以容纳身份表项");
        let remote_index_ = crate::connection::dock_index_::DockBPlusTree_::new_in(page_alloc.clone())
            .expect("2 KiB B+ 树足以容纳反向索引表项");
        let wait_close_expiry_ =
            crate::connection::dock_index_::DockBPlusTree_::new_in(page_alloc.clone())
                .expect("2 KiB B+ 树足以容纳到期索引表项");
        let (mux_inbox_tx_, mux_inbox_rx_) =
            MpmcChan::<WriteAttach_<C>, ATTACH_INBOX_CAP, _, MpmcChanCfg_<C::MpmcAlloc>>::new_in(
                WriteAttachBuf_::<C>::new(),
                attach_alloc.clone(),
            );
        let (demux_inbox_tx_, demux_inbox_rx_) =
            MpmcChan::<ReadAttach_<C>, ATTACH_INBOX_CAP, _, MpmcChanCfg_<C::MpmcAlloc>>::new_in(
                ReadAttachBuf_::<C>::new(),
                attach_alloc,
            );
        // 锁外共享状态与锁内的表放在**同一个根对象**里：每连接一次分配。
        ChannelRegistry_ {
            root_: Shared::new(
                RegistryRoot_ {
                    shared_: RegistryShared_::new_(),
                    mux_inbox_tx_,
                    mux_inbox_rx_,
                    demux_inbox_tx_,
                    demux_inbox_rx_,
                    inner_: CooperativeRwLockOwned::new_owned_in(
                        RegistryInner_ {
                            opts_: opts,
                            docks_,
                            reusable_docks_: VecDeque::new_in(page_alloc.clone()),
                            next_fresh_dock_: Dock::new(K_FIRST_AUTO_DOCK),
                            bindings_,
                            remote_index_,
                            wait_close_expiry_,
                            total_: 0usize,
                            fail_: Option::None,
                        },
                        conn_static_alloc.clone(),
                    ),
                },
                conn_static_alloc.clone(),
            ),
            loops_: loops,
            table_alloc_: table_alloc,
            page_alloc_: page_alloc,
            conn_static_alloc_: conn_static_alloc,
            identity_node_alloc_: identity_node_alloc,
            request_alloc_: request_alloc,
            loop_local_allocs_: loop_local_allocs,
        }
    }

    /// 取连接级静态槽位的一个句柄（`CoreBundle_::build_` 用它建 `MuxCore` /
    /// `ControlState_` / `PublicChannel_`）。
    pub(crate) fn conn_static_alloc_(&self) -> C::ConnStaticAlloc {
        self.conn_static_alloc_.clone()
    }

    /// 取身份节点槽位的一个句柄（子流 / telegraph 环控制块也用它）。
    pub(crate) fn identity_node_alloc_(&self) -> C::IdentityNodeAlloc {
        self.identity_node_alloc_.clone()
    }

    /// 取页来源的一个句柄（循环的大块暂存直接用它，不外套 `BumpListAlloc`）。
    pub(crate) fn page_alloc_(&self) -> C::PageAlloc {
        self.page_alloc_.clone()
    }

    /// 取某个循环的本地槽位（`0` = 解复用、`1` = 复用、`2` = 控制面）。
    pub(crate) fn loop_local_alloc_(&self, idx: usize) -> C::LoopLocalAlloc {
        self.loop_local_allocs_[idx].clone()
    }

    /// 提示**计时循环**「期限表可能变了」，请醒来重算。
    ///
    /// # 调用纪律（与 [`NotifySlot_`] 的唤醒纪律同源）
    ///
    /// **不得在持有注册表守卫时调用**：`notify_` 会 `wake` 计时循环的 waker，而在
    /// 单线程执行器上 `wake` 可能同步重入 `poll`，后者又要取注册表锁
    /// （见 `keepalive…` §6.3）。因此登记路径一律「先出作用域、再 call」。
    pub(crate) fn notify_timer_(&self) {
        self.root_.shared_.raise_timer_();
    }

    /// 提醒写循环「某些子流的收尾事实变了」；位定义见 `signal_::HINT_W_*`。
    ///
    /// 幂等、不阻塞、零分配；可从任意线程（包括 `Drop`）调用。
    pub(crate) fn raise_write_hint_(&self, bits: u64) {
        self.root_.shared_.raise_write_hint_(bits);
    }

    /// 取走并清除写循环的合并提示。
    pub(crate) fn take_write_hint_(&self) -> u64 {
        self.root_.shared_.take_write_hint_()
    }

    /// 等下一个写循环提示：已有提示时立刻返回，否则登记唤醒。
    pub(crate) fn poll_write_hint_(&self, cx: &mut Context<'_>) -> Poll<u64> {
        self.root_.shared_.poll_write_hint_(cx)
    }

    /// 提醒读循环「身份释放了」；位定义见 `signal_::HINT_R_*`。
    pub(crate) fn raise_read_hint_(&self, bits: u64) {
        self.root_.shared_.raise_read_hint_(bits);
    }

    /// 取走并清除读循环的合并提示。
    pub(crate) fn take_read_hint_(&self) -> u64 {
        self.root_.shared_.take_read_hint_()
    }

    /// 等下一个读循环提示：已有提示时立刻返回，否则登记唤醒。
    pub(crate) fn poll_read_hint_(&self, cx: &mut Context<'_>) -> Poll<u64> {
        self.root_.shared_.poll_read_hint_(cx)
    }

    /// 尝试把写侧 `Attach` 放进通道；满 / 关闭时原样带回。
    pub(crate) fn try_push_write_attach_(&self, attach: WriteAttach_<C>) -> Result<(), WriteAttach_<C>> {
        match self.root_.mux_inbox_tx_.try_send(attach) {
            Result::Ok(()) => Result::Ok(()),
            Result::Err(TrySendError::Full(item)) | Result::Err(TrySendError::Closed(item)) => {
                Result::Err(item)
            }
        }
    }

    /// 异步放写侧 `Attach`：通道满时进入 Arena 等待队列（可取消）。
    pub(crate) async fn push_write_attach_async_<K: TrCancellationToken>(
        &self,
        attach: WriteAttach_<C>,
        cancel: K,
    ) -> Result<(), PushErr_<WriteAttach_<C>>> {
        match self
            .root_
            .mux_inbox_tx_
            .send_async(attach)
            .may_cancel_with(cancel)
            .await
        {
            Result::Ok(()) => Result::Ok(()),
            Result::Err(SendError::Closed(item)) => Result::Err(PushErr_::Closed(item)),
            Result::Err(SendError::Cancelled(item)) => Result::Err(PushErr_::Cancelled(item)),
        }
    }

    /// 写循环取一条 `Attach`（非阻塞）。
    pub(crate) fn take_write_attach_(&self) -> Option<WriteAttach_<C>> {
        match self.root_.mux_inbox_rx_.try_recv() {
            Result::Ok(attach) => Option::Some(attach),
            Result::Err(TryRecvError::Empty) | Result::Err(TryRecvError::Closed) => Option::None,
        }
    }

    /// 写循环等一条 `Attach`（`IntoFuture` 载体，调用方须跨 poll 持有）。
    pub(crate) fn recv_write_attach_async_<'f>(&'f self) -> WriteAttachRecvAsync_<'f, C> {
        self.root_.mux_inbox_rx_.recv_async()
    }

    /// 写侧通道是否已关闭（循环退出）。
    pub(crate) fn is_write_inbox_closed_(&self) -> bool {
        self.root_.mux_inbox_tx_.is_closed()
    }

    /// 尝试把读侧 `Attach` 放进通道；满 / 关闭时原样带回。
    pub(crate) fn try_push_read_attach_(&self, attach: ReadAttach_<C>) -> Result<(), ReadAttach_<C>> {
        match self.root_.demux_inbox_tx_.try_send(attach) {
            Result::Ok(()) => Result::Ok(()),
            Result::Err(TrySendError::Full(item)) | Result::Err(TrySendError::Closed(item)) => {
                Result::Err(item)
            }
        }
    }

    /// 异步放读侧 `Attach`：通道满时进入 Arena 等待队列（可取消）。
    pub(crate) async fn push_read_attach_async_<K: TrCancellationToken>(
        &self,
        attach: ReadAttach_<C>,
        cancel: K,
    ) -> Result<(), PushErr_<ReadAttach_<C>>> {
        match self
            .root_
            .demux_inbox_tx_
            .send_async(attach)
            .may_cancel_with(cancel)
            .await
        {
            Result::Ok(()) => Result::Ok(()),
            Result::Err(SendError::Closed(item)) => Result::Err(PushErr_::Closed(item)),
            Result::Err(SendError::Cancelled(item)) => Result::Err(PushErr_::Cancelled(item)),
        }
    }

    /// 读循环取一条 `Attach`（非阻塞）。
    pub(crate) fn take_read_attach_(&self) -> Option<ReadAttach_<C>> {
        match self.root_.demux_inbox_rx_.try_recv() {
            Result::Ok(attach) => Option::Some(attach),
            Result::Err(TryRecvError::Empty) | Result::Err(TryRecvError::Closed) => Option::None,
        }
    }

    /// 读循环等一条 `Attach`（`IntoFuture` 载体，调用方须跨 poll 持有）。
    pub(crate) fn recv_read_attach_async_<'f>(&'f self) -> ReadAttachRecvAsync_<'f, C> {
        self.root_.demux_inbox_rx_.recv_async()
    }

    /// 读侧通道是否已关闭（循环退出）。
    pub(crate) fn is_read_inbox_closed_(&self) -> bool {
        self.root_.demux_inbox_tx_.is_closed()
    }

    /// 关闭写侧 inbox（写循环退出时调用；唤醒仍在背压等待的建流方）。
    pub(crate) fn close_write_inbox_(&self) {
        self.root_.mux_inbox_rx_.close();
    }

    /// 关闭读侧 inbox（读循环退出时调用）。
    pub(crate) fn close_read_inbox_(&self) {
        self.root_.demux_inbox_rx_.close();
    }

    /// 连接是否已经进入**优雅关闭**（锁外原子读；数据面与 API 面都可廉价调用）。
    ///
    /// 「关闭中」的语义有两条：**不再接受任何新身份**；已登记的子流由连接自己推进
    /// 「排空 + 发 `FIN`」，并在最后一条与对端双向收尾时执行收尾。
    pub(crate) fn is_closing_(&self) -> bool {
        self.root_.shared_.is_closing_()
    }

    /// 记下「本次关闭是**超时强制收尾**」这一事实（幂等、锁外原子写）。
    ///
    /// 由计时循环在认领 [`K_CLOSE_TIMEOUT`] 时调用；只写不读回，因此不会与
    /// `enter_waiting_close_` 的 CAS 相争（后者只从 `K_STATE_NORMAL` 迁移）。
    pub(crate) fn mark_forced_close_(&self) {
        self.root_.shared_.mark_forced_close_();
    }

    /// **进入「等待关闭」**（幂等、不取锁、不阻塞），返回本次是否**首次**进入。
    ///
    /// # 为什么不需要收集活跃子流
    ///
    /// 上一版的 `close_async` 在写锁里把活跃子流的 dock 对收进一个 `Vec`（一次堆
    /// 分配），再逐条投递收尾请求。本版把「谁来排空」交给**计时循环**：它每轮扫描
    /// 本来就要零分配地遍历整张 `bindings_`，在等待关闭状态下顺手为每条已裁决子流
    /// 认领一次收尾动作即可（见 [`ChannelRegistry_::timer_scan_`]）。于是进入关闭这
    /// 一步退化成一次 CAS，**既不取锁、也不分配**。
    ///
    /// 各 `reserve_*` 仍在**锁内复查** [`ChannelRegistry_::is_closing_`]，因此置位与
    /// 登记并发时不会漏掉谁：置位之后进入临界区的登记一律被 [`ReserveErr_::Closing`]
    /// 拒绝。
    ///
    /// # 谁调用它
    ///
    /// - [`MuxConnection::close_async`](super::MuxConnection::close_async)：调用方显式
    ///   优雅关闭；
    /// - `MuxCore::drop`：最后一个应用面引用消失——**同样走优雅关闭**，只是没有调用方
    ///   在等（见该方法的文档）。
    ///
    /// 两者进入之后都要 `notify_timer_` 唤醒推进引擎；本函数只负责状态转换。
    pub(crate) fn enter_waiting_close_(&self, now_millis: u64) -> bool {
        // 位域里同时保存状态与其他锁外位，因此迁移用「保留其余位的 CAS 循环」。
        self.root_.shared_.enter_waiting_close_(now_millis)
    }

    /// 进入「等待关闭」的连接内毫秒（未进入时是 `0`）。
    ///
    /// 计时循环用它算关闭的整体超时（见 [`ChannelRegistry_::state_`]）。
    pub(crate) fn close_since_millis_(&self) -> u64 {
        self.root_.shared_.close_since_millis_()
    }

    /// 协商出的「整条连接最多同时在册子流数」。
    // 仅供单元测试与尚未实现的 telegraph 路径使用；telegraph 落地后即可移除本行。
    #[allow(dead_code)]
    pub(crate) async fn max_channel_count_<K: TrCancellationToken>(
        &self,
        cancel: K,
    ) -> Result<usize, ReserveErr_> {
        let mut session = self.root_.inner_.acquire_session();
        let guard = acquire_read_(&mut session, cancel).await?;
        Result::Ok(guard.opts_.max_channel_count)
    }

    /// 协商出的「单个 dock 最多同时在册子流数」。
    // 仅供单元测试与尚未实现的 telegraph 路径使用；telegraph 落地后即可移除本行。
    #[allow(dead_code)]
    pub(crate) async fn max_dock_chan_count_<K: TrCancellationToken>(
        &self,
        cancel: K,
    ) -> Result<usize, ReserveErr_> {
        let mut session = self.root_.inner_.acquire_session();
        let guard = acquire_read_(&mut session, cancel).await?;
        Result::Ok(guard.opts_.max_dock_chan_count)
    }

    /// 当前在册的**活跃子流**总数（不含宽限态）。
    // 仅供单元测试与尚未实现的 telegraph 路径使用；telegraph 落地后即可移除本行。
    #[allow(dead_code)]
    pub(crate) async fn total_channels_<K: TrCancellationToken>(
        &self,
        cancel: K,
    ) -> Result<usize, ReserveErr_> {
        let mut session = self.root_.inner_.acquire_session();
        let guard = acquire_read_(&mut session, cancel).await?;
        Result::Ok(guard.total_)
    }

    /// 为 `(local_dock, remote_dock)` 登记一条 channel，并返回它的共享状态句柄。
    ///
    /// **状态随身份一起建立**：调用方拿到句柄后，在最终裁决（`accept_async`）时
    /// 把窗口参数安装进去（`ChannelState_::install_`）。
    ///
    /// # Errors
    ///
    /// - `local_dock` 已作 telegraph → [`ReserveErr_::DockInUse`]；
    /// - 同一 dock 对上有活跃子流 → [`ReserveErr_::Duplicate`]；
    /// - 同一 dock 对处于拆流宽限期 → [`ReserveErr_::WaitClose`]；
    /// - 该 dock 上的在册子流数已达 `max_dock_chan_count` → [`ReserveErr_::DockChanLimit`]；
    /// - 连接上的在册子流数已达 `max_channel_count` → [`ReserveErr_::ChanLimit`]。
    ///
    /// `now_millis` 是连接内毫秒（见 [`crate::time`]），用于顺带回收已到期的宽限态。
    pub(crate) async fn reserve_channel_<K: TrCancellationToken>(
        &self,
        local_dock: Dock,
        remote_dock: Dock,
        now_millis: u64,
        msg_cap: usize,
        cancel: K,
    ) -> Result<(ChannelOwner_<C::IdentityNodeAlloc>, PendingMsgApp_), ReserveErr_> {
        let state = {
            let mut session = self.root_.inner_.acquire_session();
            let mut guard = acquire_write_(&mut session, cancel).await?;
            let inner = &mut *guard;
            // 锁内复查关闭标志：置位与登记并发时，以锁内这一次为准（见 `begin_close_`）。
            if self.is_closing_() {
                return Result::Err(ReserveErr_::Closing);
            }
            inner.reap_wait_close_(now_millis);
            if inner.total_ >= inner.opts_.max_channel_count {
                return Result::Err(ReserveErr_::ChanLimit);
            }
            // 先把限额取出来：下面要可变借用 `docks_`。
            let max_dock = inner.opts_.max_dock_chan_count;

            // 检查顺序与旧链表实现一致：用途 → 重复 → dock 限额。
            if matches!(
                inner.bindings_.get(telegraph_key_(local_dock)).map(|(_, slot)| slot),
                Option::Some(BindingSlot_::Telegraph(_))
            ) {
                return Result::Err(ReserveErr_::DockInUse);
            }
            match inner.bindings_.get((local_dock, remote_dock)).map(|(_, slot)| slot) {
                Option::Some(BindingSlot_::WaitClose(_)) => {
                    return Result::Err(ReserveErr_::WaitClose);
                }
                Option::Some(_) => return Result::Err(ReserveErr_::Duplicate),
                Option::None => {}
            }
            if let Option::Some((_, dock)) = inner.docks_.get(local_dock)
                && dock.chan_count_ >= max_dock
            {
                return Result::Err(ReserveErr_::DockChanLimit);
            }

            let state = new_owner_(self.identity_node_alloc_.clone());
            // 建流期 message ring：每个 pending channel 一对（设计稿 §5.10）。
            // 冷路径；容量 / 分配失败与连接建立同级（Q15 的口径）。
            let (msg_app, msg_main) = new_pending_msg_(msg_cap, self.request_alloc_.clone())
                .expect("pending message ring: 容量 / 分配失败与连接建立同级");
            // 两个时钟立刻用「现在」打点：连接的 epoch 可能远早于本条子流的诞生，
            // 从 0 起算会让它第一条扫描就被判空闲超时。
            state.mark_data_(now_millis);
            // 创建时刻只写这一次：子流关闭时用它结算寿命（`metrics` 的
            // `on_channel_closed`），而 `data_millis_` 会被后续活动不断刷新。
            state.set_created_millis_(now_millis);
            if !inner.docks_.contains_key(local_dock) {
                inner
                    .docks_
                    .insert(local_dock, DockCtx_::new_(self.identity_node_alloc_.clone()));
            }
            let dock = inner
                .docks_
                .get_mut(local_dock)
                .map(|(_, ctx)| ctx)
                .expect("刚刚补齐 dock 条目");
            dock.chan_count_ += 1usize;
            inner.bindings_.insert(
                (local_dock, remote_dock),
                BindingSlot_::Channel(ChanSlot_::new_(state.clone(), Option::None, Option::Some(msg_main))),
            );
            inner.remote_index_.insert((remote_dock, local_dock), ());
            inner.total_ += 1usize;
            (state, msg_app)
        };
        // 守卫已在上面那个块结束时释放：新身份要参与保活计时，因此现在才唤醒计时循环
        // （**不得在持锁时唤醒**，理由见 `ChannelRegistry_::notify_timer_`）。
        self.notify_timer_();
        Result::Ok(state)
    }

    /// 拆掉一条 channel：**不删键**，改成宽限态 [`BindingSlot_::WaitClose`]；不存在
    /// 或已不是活跃 channel 时是空操作。
    ///
    /// 宽限期内到达的在途帧被读循环静默丢弃，同一 dock 对也不得复用
    /// （见模块文档「`WaitClose`：拆流宽限期」）。
    /// **撤销**一条尚未在线上露面的子流登记（不留拆流宽限期）。
    ///
    /// 与 [`release_channel_`](Self::release_channel_) 的区别只在宽限期：
    ///
    /// - `release_channel_`：用于「已经和对端交换过帧」的拆流。同一 dock 对在
    ///   `max_channel_wait_close` 内不可复用，好让在途帧被静默丢弃（§16.3 F8）；
    /// - `unreserve_channel_`：用于**发起方还没发出 `OPEN`** 就放弃的情形。对端根本
    ///   不知道这条子流存在、没有任何在途帧，因此身份与配额**立即**归还，同一 dock
    ///   对可以马上再用（否则「打开后反悔」会白白占住 dock 对一整个宽限期）。
    pub(crate) async fn unreserve_channel_<K: TrCancellationToken>(&self, local_dock: Dock, remote_dock: Dock, cancel: K) -> Result<bool, ReserveErr_> {
        let mut session = self.root_.inner_.acquire_session();
        let mut guard = acquire_write_(&mut session, cancel).await?;
        let inner = &mut *guard;
        let removed = inner
            .bindings_
            .remove((local_dock, remote_dock));
        let mut became_idle = false;
        if matches!(removed, Option::Some(BindingSlot_::Channel(_))) {
            inner.remote_index_.remove((remote_dock, local_dock));
            inner.total_ = inner.total_.saturating_sub(1usize);
            became_idle = inner.total_ == 0usize;
            if let Option::Some((_, dock)) = inner.docks_.get_mut(local_dock) {
                dock.chan_count_ = dock.chan_count_.saturating_sub(1usize);
            }
            // 这条身份消失后该 dock 可能才空下来（它欠着一次归还）：兑现之。
            inner.settle_pending_return_(local_dock);
            inner.prune_dock_(local_dock);
        }
        // 返回值直接把「活跃子流归零」这件事告诉调用方（复用循环据此执行收尾），
        // 因此这里不需要额外的通知槽，也不需要在临界区里提前 `return`。
        Result::Ok(became_idle)
    }

    /// 拆掉一条 channel：**不删键**，改成宽限态；返回**本次释放后活跃子流是否归零**。
    pub(crate) async fn release_channel_<K: TrCancellationToken>(&self, local_dock: Dock, remote_dock: Dock, now_millis: u64, cancel: K) -> Result<bool, ReserveErr_> {
        let mut session = self.root_.inner_.acquire_session();
        let mut guard = acquire_write_(&mut session, cancel).await?;
        let inner = &mut *guard;
        inner.reap_wait_close_(now_millis);
        if !matches!(
            inner.bindings_.get((local_dock, remote_dock)).map(|(_, slot)| slot),
            Option::Some(BindingSlot_::Channel(_))
        ) {
            return Result::Ok(false);
        }
        let until = now_millis.saturating_add(millis_of_(inner.opts_.max_channel_wait_close));
        inner.bindings_.insert(
            (local_dock, remote_dock),
            BindingSlot_::WaitClose(WaitCloseCtx_),
        );
        inner
            .wait_close_expiry_
            .insert((until, local_dock, remote_dock), ());
        // 反向索引只跟活跃子流；宽限态不再登记。
        inner.remote_index_.remove((remote_dock, local_dock));
        inner.total_ = inner.total_.saturating_sub(1usize);
        let became_idle = inner.total_ == 0usize;
        if let Option::Some((_, dock)) = inner.docks_.get_mut(local_dock) {
            dock.chan_count_ = dock.chan_count_.saturating_sub(1usize);
        }
        inner.prune_dock_(local_dock);
        Result::Ok(became_idle)
    }

    /// 该 dock 对是否处于「已关闭、宽限期内」。
    ///
    /// 读循环用它区分两类「本地表里查不到」的帧：命中 → 刚关闭，静默丢弃；
    /// 未命中 → 真正的未知子流，按协议违例处理。查询顺带回收已到期的宽限态。
    pub(crate) async fn is_wait_close_<K: TrCancellationToken>(&self, local_dock: Dock, remote_dock: Dock, now_millis: u64, cancel: K) -> Result<bool, ReserveErr_> {
        let mut session = self.root_.inner_.acquire_session();
        let mut guard = acquire_write_(&mut session, cancel).await?;
        let inner = &mut *guard;
        inner.reap_wait_close_(now_millis);
        Result::Ok(matches!(
            inner.bindings_.get((local_dock, remote_dock)).map(|(_, slot)| slot),
            Option::Some(BindingSlot_::WaitClose(_))
        ))
    }

    /// 取一条子流的共享状态句柄（克隆）；不存在时返回 `None`。
    ///
    /// 身份记录里始终有一份状态句柄——它随身份在 `reserve_channel_` 建立、随身份记录
    /// 消亡，因此不存在「登记了身份但状态还没挂上」的中间态。
    pub(crate) async fn channel_owner_<K: TrCancellationToken>(
        &self,
        local_dock: Dock,
        remote_dock: Dock,
        cancel: K,
    ) -> Result<Option<ChannelOwner_<C::IdentityNodeAlloc>>, ReserveErr_> {
        let mut session = self.root_.inner_.acquire_session();
        let guard = acquire_read_(&mut session, cancel).await?;
        let inner = &*guard;
        Result::Ok(match inner.bindings_.get((local_dock, remote_dock)).map(|(_, slot)| slot) {
            Option::Some(BindingSlot_::Channel(ctx)) => Option::Some(ctx.rec_.clone()),
            _ => Option::None,
        })
    }

    /// 被动方收到 `OPEN`：登记 channel 并把它标为「待决入向请求」，随后唤醒该 dock
    /// 上的监听者。返回这条子流的共享状态句柄。
    ///
    /// # Errors
    ///
    /// 与 [`ChannelRegistry_::reserve_channel_`] 相同（含 dock 对已存在时的
    /// [`ReserveErr_::Duplicate`] / [`ReserveErr_::WaitClose`]）。
    pub(crate) async fn reserve_inbound_<K: TrCancellationToken>(
        &self,
        local_dock: Dock,
        remote_dock: Dock,
        peer_report: WindowReport,
        now_millis: u64,
        msg_cap: usize,
        cancel: K,
    ) -> Result<ChannelOwner_<C::IdentityNodeAlloc>, ReserveErr_> {
        // 先登记身份（自带配额与重复检查），再标成「待决入向请求」。
        let (state, msg_app) = self
            .reserve_channel_(
                local_dock,
                remote_dock,
                now_millis,
                msg_cap,
                cancel.child_token(),
            )
            .await?;
        let marked = {
            let mut session = self.root_.inner_.acquire_session();
            let mut guard = acquire_write_(&mut session, cancel.child_token()).await?;
            match guard.bindings_.get_mut((local_dock, remote_dock)).map(|(_, slot)| slot) {
                Option::Some(BindingSlot_::Channel(ctx)) => {
                    ctx.inbound_ = Inbound_::Pending(peer_report);
                    // app 侧两半暂存在槽里，等 `TakeInbound` 一起交给句柄。
                    ctx.msg_app_ = Option::Some(msg_app);
                    true
                }
                _ => false,
            }
        };
        if marked {
            self.notify_inbound_(local_dock, cancel.child_token()).await?;
        }
        Result::Ok(state)
    }

    /// 读走 app 写在 outgoing message ring 里的**分块编码**（**不取走** ring），
    /// 原样写进调用方给的缓冲。
    ///
    /// `msg_main_` 的读端读 outgoing、写端留给 incoming（`read_message_async` 用），
    /// 因此这里只借 `as_mut()`，不把整对 ring 取走。与旧的 `read_msg_outgoing_` 相比
    /// 不再返回 `Vec<u8>`：`dst` 由 `main_loop` 用注入分配器同步分配（`Owned<[u8], _>`），
    /// `dst.len()` 就是
    /// 该方向允许的最大**分块编码**长度（`framed_message_len_(pending_msg_capacity)`）。
    /// 返回 `Some(len)` 表示读到了 `len` 字节分块编码（`0` 表示没有消息）；这些字节由
    /// `main_loop` 直接作为 `OPEN` / `ACCEPT` / `REJECT` 的载荷发出。
    ///
    /// # Errors
    ///
    /// 见 [`ReadOutgoingErr_`]。
    pub(crate) async fn read_msg_outgoing_into_<K: TrCancellationToken>(
        &self,
        local_dock: Dock,
        remote_dock: Dock,
        dst: &mut [u8],
        cancel: K,
    ) -> Result<Option<usize>, ReadOutgoingErr_> {
        let mut session = self.root_.inner_.acquire_session();
        let mut guard = acquire_write_(&mut session, cancel)
            .await
            .map_err(|_| ReadOutgoingErr_::Cancelled)?;
        let Option::Some(BindingSlot_::Channel(ctx)) =
            guard.bindings_.get_mut((local_dock, remote_dock)).map(|(_, slot)| slot)
        else {
            return Result::Ok(Option::None);
        };
        let Option::Some(msg) = ctx.msg_main_.as_mut() else {
            return Result::Ok(Option::None);
        };
        let framed_len = msg.outgoing_framed_len_();
        if framed_len == 0usize {
            // 没有消息：调用方按空载荷处理（`ACCEPT` 侧会补 `0x0000`）。
            return Result::Ok(Option::Some(0usize));
        }
        if framed_len > dst.len() {
            return Result::Err(ReadOutgoingErr_::TooLarge);
        }
        let mut filled = 0usize;
        while filled < framed_len {
            match msg.read_raw_outgoing_into_(&mut dst[filled..framed_len]) {
                Result::Ok(n) if n > 0usize => filled += n,
                _ => return Result::Err(ReadOutgoingErr_::Cancelled),
            }
        }
        Result::Ok(Option::Some(framed_len))
    }

    /// 释放所有已被 `Drop` 置 retired 位的身份（P4 的 retired 扫描）。
    ///
    /// 一次扫描处理三类：
    ///
    /// - `ChannelListener` / `Telegraph`：锁内删除身份；
    /// - **未裁决**的 `ChannelHandle`：发起方（`inbound_ == None`）在锁外
    ///   [`unreserve_channel_`](Self::unreserve_channel_)；响应方**不在本函数内落实**
    ///   ——它要先回 `REJECT`，而那需要公共 TX 写端，因此以 `(local, remote)` 列表
    ///   返回给 `main_loop`，由它发帧后再 [`release_channel_`](Self::release_channel_)；
    /// - `DockBinding`：锁外 [`unbind_dock_`](Self::unbind_dock_)。
    ///
    /// 冷路径，O(n)；同一轮合并多个释放。返回的列表通常是空的（`Vec::new_in` 不
    /// 分配）；非空时用连接的结构分配器，不落全局堆。
    pub(crate) async fn reap_retired_<K: TrCancellationToken>(
        &self,
        cancel: K,
    ) -> Result<alloc::vec::Vec<(Dock, Dock), C::RequestAlloc>, ReserveErr_> {
        let mut session = self.root_.inner_.acquire_session();
        let mut guard = acquire_write_(&mut session, cancel.child_token()).await?;
        let alloc = self.request_alloc_.clone();
        let inner = &mut *guard;
        let mut retired_listeners: alloc::vec::Vec<Dock, C::RequestAlloc> =
            alloc::vec::Vec::new_in(alloc.clone());
        let mut retired_telegraphs: alloc::vec::Vec<Dock, C::RequestAlloc> =
            alloc::vec::Vec::new_in(alloc.clone());
        let mut retired_unreserve: alloc::vec::Vec<(Dock, Dock), C::RequestAlloc> =
            alloc::vec::Vec::new_in(alloc.clone());
        let mut retired_reject: alloc::vec::Vec<(Dock, Dock), C::RequestAlloc> =
            alloc::vec::Vec::new_in(alloc.clone());
        for (key, binding) in inner.bindings_.iter() {
            match binding {
                BindingSlot_::Listener(rec) if rec.is_retired_() => {
                    retired_listeners.push(key.0);
                }
                BindingSlot_::Telegraph(rec) if rec.is_retired_() => {
                    retired_telegraphs.push(key.0);
                }
                BindingSlot_::Channel(ctx) if ctx.rec_.is_handle_retired_() => {
                    // 判据是**对端是否知道这条子流**：
                    // - 响应方（`inbound_ != None`）已经收到对端 `OPEN`，必须回 `REJECT`；
                    // - 发起方只有在本端**发出过 `OPEN`** 之后才需要回帧，否则撤销即可
                    //   （`LOCAL_OPEN_SENT`，R9 起取代 `abort_pending_` / `reject_after_open_`
                    //   在 Drop 路径上直接投控制帧的做法）。
                    let peer_knows = !matches!(ctx.inbound_, Inbound_::None)
                        || ctx.rec_.is_local_open_sent_();
                    if peer_knows {
                        retired_reject.push(*key);
                    } else {
                        retired_unreserve.push(*key);
                    }
                }
                _ => {}
            }
        }
        for local_dock in retired_listeners {
            inner.bindings_.remove(listener_key_(local_dock));
            inner.settle_pending_return_(local_dock);
        }
        for local_dock in retired_telegraphs {
            inner.bindings_.remove(telegraph_key_(local_dock));
            inner.settle_pending_return_(local_dock);
        }
        let mut unbind_docks: alloc::vec::Vec<Dock, C::RequestAlloc> =
            alloc::vec::Vec::new_in(alloc);
        for (dock, ctx) in inner.docks_.iter() {
            if ctx
                .unbind_requested_
                .load(core::sync::atomic::Ordering::Acquire)
            {
                unbind_docks.push(*dock);
            }
        }
        drop(guard);
        for local_dock in unbind_docks {
            let _ = self
                .unbind_dock_(local_dock, NonCancellableToken::new())
                .await;
        }
        // 撤销预留会再取一次写锁，因此必须在上面 `drop(guard)` 之后。
        for (local_dock, remote_dock) in retired_unreserve {
            let _ = self
                .unreserve_channel_(local_dock, remote_dock, cancel.child_token())
                .await;
        }
        Result::Ok(retired_reject)
    }

    /// 把对端 message 的**分块编码**原样写进该 channel 的 incoming ring
    /// （`main_loop` 用；它不解析内容，由 `read_message_async` 重组）。
    ///
    /// 每个方向至多一条；ring 满 / 超长时静默丢弃（P3.3b 的过渡，Q11 的完整策略
    /// 在 P3.3c 补）。`cap` 是 message **内容**上限，用于校验分块编码的总长。
    pub(crate) async fn write_msg_incoming_<K: TrCancellationToken>(
        &self,
        local_dock: Dock,
        remote_dock: Dock,
        framed: &[u8],
        cap: usize,
        cancel: K,
    ) -> Result<(), ReserveErr_> {
        let mut session = self.root_.inner_.acquire_session();
        let mut guard = acquire_write_(&mut session, cancel).await?;
        let Option::Some(BindingSlot_::Channel(ctx)) =
            guard.bindings_.get_mut((local_dock, remote_dock)).map(|(_, slot)| slot)
        else {
            return Result::Ok(());
        };
        if let Option::Some(msg) = ctx.msg_main_.as_mut() {
            let _ = msg.write_incoming_(framed, cap);
        }
        Result::Ok(())
    }

    /// 取走 `local_dock` 上最早的一个待决入向请求（改成 `HandedOut`），返回对端 dock
    /// 与这条子流的共享状态句柄。
    ///
    /// 返回 `None` 表示当前没有待决请求（调用方应当先登记 waker 再重试）。
    ///
    /// 「最早」按 `remote_dock` 升序——这是 `bindings_` 的键序，与旧链表「链头最新」
    /// 的取出顺序不同；协议不要求入向请求按到达顺序配对（每条请求各自独立），
    /// 但**同一 dock 上的请求本就串行化**（`income_async` 取一个、处理完再取下一个），
    /// 因此顺序变化不影响语义。
    pub(crate) async fn take_pending_inbound_<K: TrCancellationToken>(
        &self,
        local_dock: Dock,
        cancel: K,
    ) -> Result<Option<(Dock, ChannelOwner_<C::IdentityNodeAlloc>, PendingMsgApp_)>, ReserveErr_> {
        let mut session = self.root_.inner_.acquire_session();
        let mut guard = acquire_write_(&mut session, cancel).await?;
        let inner = &mut *guard;
        let (start, end) = channel_range_(local_dock);
        let mut found = Option::None;
        for (key, binding) in inner.bindings_.range_mut((start, end)) {
            if let BindingSlot_::Channel(ctx) = binding
                && let Inbound_::Pending(report) = ctx.inbound_
            {
                let Some(msg_app) = ctx.msg_app_.take() else {
                    // 不应发生：Pending 的槽一定带着 app 侧 ring。保持状态、看下一条。
                    continue;
                };
                ctx.inbound_ = Inbound_::HandedOut(report);
                found = Option::Some((key.1, ctx.rec_.clone(), msg_app));
                break;
            }
        }
        Result::Ok(found)
    }

    /// 把 `TakeInbound` 的答复**放回**表槽（调用方已放弃该请求时用）。
    ///
    /// `take_pending_inbound_` 已经把状态从 `Pending` 推进到 `HandedOut` 并取走了 app
    /// 侧 message ring 两半；若 main 在 `set_` 之前发现 `reply.is_abandoned_()`，必须
    /// 原样放回——否则这条入向请求既不在槽里、也没人拿到，对端会一直等 `ACCEPT`。
    pub(crate) async fn restore_pending_inbound_<K: TrCancellationToken>(
        &self,
        local_dock: Dock,
        remote_dock: Dock,
        msg_app: PendingMsgApp_,
        cancel: K,
    ) -> Result<(), ReserveErr_> {
        let mut session = self.root_.inner_.acquire_session();
        let mut guard = acquire_write_(&mut session, cancel).await?;
        let Some(BindingSlot_::Channel(ctx)) = guard
            .bindings_
            .get_mut((local_dock, remote_dock))
            .map(|(_, slot)| slot)
        else {
            return Result::Ok(());
        };
        if let Inbound_::HandedOut(report) = ctx.inbound_ {
            ctx.inbound_ = Inbound_::Pending(report);
            ctx.msg_app_ = Option::Some(msg_app);
        }
        Result::Ok(())
    }

    /// `accept_async` 取走该入向请求保存的对端窗口通告（状态归为 `None`）。
    pub(crate) async fn take_inbound_report_<K: TrCancellationToken>(
        &self,
        local_dock: Dock,
        remote_dock: Dock,
        cancel: K,
    ) -> Result<Option<WindowReport>, ReserveErr_> {
        let mut session = self.root_.inner_.acquire_session();
        let mut guard = acquire_write_(&mut session, cancel).await?;
        let inner = &mut *guard;
        let Option::Some(BindingSlot_::Channel(ctx)) =
            inner.bindings_.get_mut((local_dock, remote_dock)).map(|(_, slot)| slot)
        else {
            return Result::Ok(Option::None);
        };
        Result::Ok(match core::mem::replace(&mut ctx.inbound_, Inbound_::None) {
            Inbound_::HandedOut(report) | Inbound_::Pending(report) => Option::Some(report),
            Inbound_::None => Option::None,
        })
    }

    /// **独占绑定** `local_dock`（[`TrConnection::bind_async`] 的登记点）。
    ///
    /// 一个 `local_dock` 在任意时刻至多被一个 [`DockBinding`] 占用：绑定即认领
    /// 该 dock 的「会话身份」，之后第二次 `bind_async` 必须失败，而不是静默地
    /// 再发一个 binding 出去。这是「dock 对即身份」在**绑定层**的前置检查
    /// ——子流层的 `reserve_channel_` 只拦得住「同一个 dock 对上的第二条并发
    /// 子流」，拦不住「同一个 dock 上两个各自独立的 binding」。
    ///
    /// 绑定是**持久**占用：直到 [`ChannelRegistry_::unbind_dock_`] 被调用（即对应
    /// `DockBinding` 被 drop）为止，该 dock 一直处于已绑定状态，即使其上暂时没有
    /// 任何子流。
    ///
    /// # Errors
    ///
    /// 该 dock 已被另一个绑定占用 → [`ReserveErr_::DockInUse`]。
    ///
    /// [`TrConnection::bind_async`]: abs_smux::conn::TrConnection::bind_async
    /// [`DockBinding`]: crate::connection::DockBinding
    pub(crate) async fn bind_dock_<K: TrCancellationToken>(
        &self,
        local_dock: Dock,
        cancel: K,
    ) -> Result<(Dock, Shared<core::sync::atomic::AtomicBool, C::IdentityNodeAlloc>), ReserveErr_> {
        let mut session = self.root_.inner_.acquire_session();
        let mut guard = acquire_write_(&mut session, cancel).await?;
        let inner = &mut *guard;
        // 锁内复查关闭标志：不再接受新的独占绑定（见 `begin_close_`）。
        if self.is_closing_() {
            return Result::Err(ReserveErr_::Closing);
        }
        if !inner.docks_.contains_key(local_dock) {
            inner
                .docks_
                .insert(local_dock, DockCtx_::new_(self.identity_node_alloc_.clone()));
        }
        let dock = inner
            .docks_
            .get_mut(local_dock)
            .map(|(_, ctx)| ctx)
            .expect("刚刚补齐 dock 条目");
        if dock.bound_ {
            return Result::Err(ReserveErr_::DockInUse);
        }
        dock.bound_ = true;
        // 调用方显式指定的 dock：解绑时不归还复用池。
        dock.auto_ = false;
        let unbind_ = dock.unbind_requested_.clone();
        // 池里可能正躺着同一个值（自动分配曾归还的那一份）。这里**不**就地摘除：
        // 池是先进先出的队列、没有 O(1) 的中间删除，而滞留至多让一次
        // `take_free_dock_` 多走一步——那一步复核到 `bound_` 就会消费掉它，不会把这个
        // 已被占用的 dock 发出去。
        Result::Ok((local_dock, unbind_))
    }

    /// 解除 [`ChannelRegistry_::bind_dock_`] 的独占绑定；不存在时是空操作。
    ///
    /// 由 `DockBinding` 的 `Drop` 调用。解绑只清 `bound_`；条目回收交给
    /// `prune_dock_` 判空，因此「解绑后该 dock 上还有活动子流」不会影响这些子流。
    ///
    /// 若这个绑定是**自动分配**给出的（`DockCtx_::auto_`），值由自动分配回收；调用方
    /// **显式**绑定的 dock 不入池——那是调用方自己管理的值，而且这样纯手动绑定的连接在
    /// 解绑路径上一次分配都不会多付。
    ///
    /// 回收分两条路，判据是「解绑这一刻它空不空」：
    ///
    /// - **空**（注册表里没有以它为 local 的任何身份）→ 立刻进
    ///   [`RegistryInner_::reusable_docks_`]；
    /// - **还不空**（最常见的是刚拆流留下的宽限期墓碑——binding 的寿命与子流无关）
    ///   → 只记 [`DockCtx_::pending_return_`]，等它真空了再由
    ///   [`RegistryInner_::settle_pending_return_`] 补进池。
    ///
    /// 为什么「还不空」时不先放进池、留着以后复核：那会让池里堆满此刻根本发不出去的
    /// 项，而池是先进先出队列、只能从队首取，于是每次自动分配都要把它们空扫一遍——
    /// 「一问一答、每轮重建 binding」这种用法下，池里会积压一整个宽限期的量。
    pub(crate) async fn unbind_dock_<K: TrCancellationToken>(
        &self,
        local_dock: Dock,
        cancel: K,
    ) -> Result<(), ReserveErr_> {
        let mut session = self.root_.inner_.acquire_session();
        let mut guard = acquire_write_(&mut session, cancel).await?;
        let inner = &mut *guard;
        let mut was_bound = false;
        let mut was_auto = false;
        if let Option::Some((_, dock)) = inner.docks_.get_mut(local_dock) {
            was_bound = dock.bound_;
            was_auto = dock.auto_;
            dock.bound_ = false;
        }
        // 两个条件都要：重复解绑是空操作，不该凭空把一个从未绑定过的值变成候选；
        // 而「曾经绑定过」还不足够——只有自动分配发出的那些才由它负责回收。
        if was_bound && was_auto {
            if inner.has_any_identity_(local_dock) {
                if !inner.docks_.contains_key(local_dock) {
                    inner
                        .docks_
                        .insert(local_dock, DockCtx_::new_(self.identity_node_alloc_.clone()));
                }
                if let Option::Some((_, dock)) = inner.docks_.get_mut(local_dock) {
                    dock.pending_return_ = true;
                }
            } else {
                inner.reusable_docks_.push_back(local_dock);
            }
        }
        inner.prune_dock_(local_dock);
        Result::Ok(())
    }

    /// **自行安排**一个空闲 `local_dock` 并独占绑定它（`bind_async(unspecified)` 的
    /// 登记点）。
    ///
    /// 与 [`ChannelRegistry_::bind_dock_`] 的唯一差别是 dock 由本方法选出：调用方
    /// 不知道、也不指定它是哪个，拿到的值经 `DockBinding::local_dock` 读回。
    ///
    /// 「找一个空闲的」与「占住它」在**同一个写锁临界区**内完成（见
    /// [`RegistryInner_::take_free_dock_`]）：dock 一旦被选中就是身份的一半，拆成
    /// 两步会让两个并发调用选中同一个 dock。
    ///
    /// 候选范围是 `[K_FIRST_AUTO_DOCK, wildcard)`，即 **1024 及以上**——`0..1024`
    /// 留给调用方显式指定（见模块文档「自动分配 dock」）。
    ///
    /// # Errors
    ///
    /// - 候选范围已被占满 → [`ReserveErr_::DockInUse`]；
    /// - 等锁期间被取消 → [`ReserveErr_::Cancelled`]。
    pub(crate) async fn bind_any_dock_<K: TrCancellationToken>(
        &self,
        cancel: K,
    ) -> Result<(Dock, Shared<core::sync::atomic::AtomicBool, C::IdentityNodeAlloc>), ReserveErr_> {
        let mut session = self.root_.inner_.acquire_session();
        let mut guard = acquire_write_(&mut session, cancel).await?;
        // 锁内复查关闭标志：不再自行安排新的 dock（见 `begin_close_`）。
        if self.is_closing_() {
            return Result::Err(ReserveErr_::Closing);
        }
        let dock = guard.take_free_dock_(&self.identity_node_alloc_)?;
        let unbind_ = guard
            .docks_
            .get(dock)
            .map(|(_, ctx)| &ctx.unbind_requested_)
            .expect("take_free_dock_ 刚插入条目")
            .clone();
        Result::Ok((dock, unbind_))
    }

    /// 在 `local_dock` 上登记**监听器身份**（`TrDockBinding::listen_async` 的登记点）。
    ///
    /// 同一 dock 上重复登记是**幂等**的（同一个 `DockBinding` 的 `&mut self` 借用
    /// 保证同时至多一个监听器）。
    ///
    /// # Errors
    ///
    /// 该 dock 已作 telegraph（datagram 与 channel 不得共用 dock）→
    /// [`ReserveErr_::DockInUse`]。
    pub(crate) async fn reserve_listener_<K: TrCancellationToken>(
        &self,
        local_dock: Dock,
        cancel: K,
    ) -> Result<LsnOwner_<C::IdentityNodeAlloc>, ReserveErr_> {
        let mut session = self.root_.inner_.acquire_session();
        let mut guard = acquire_write_(&mut session, cancel).await?;
        let inner = &mut *guard;
        // 锁内复查关闭标志：不再接受新的监听器（见 `begin_close_`）。
        if self.is_closing_() {
            return Result::Err(ReserveErr_::Closing);
        }
        if matches!(
            inner.bindings_.get(telegraph_key_(local_dock)).map(|(_, slot)| slot),
            Option::Some(BindingSlot_::Telegraph(_))
        ) {
            return Result::Err(ReserveErr_::DockInUse);
        }
        match inner.bindings_.get(listener_key_(local_dock)).map(|(_, slot)| slot) {
            // 已经在监听：交出同一份句柄（幂等，与旧实现的 `Ok(())` 等价）。
            Option::Some(BindingSlot_::Listener(rec)) => Result::Ok(rec.clone()),
            Option::Some(_) => Result::Err(ReserveErr_::DockInUse),
            Option::None => {
                // 身份节点由调用方注入的分配器建立；它内部零堆分配（入向通知是内联槽）。
                let rec = new_listener_owner_(self.identity_node_alloc_.clone());
                inner
                    .bindings_
                    .insert(listener_key_(local_dock), BindingSlot_::Listener(rec.clone()));
                Result::Ok(rec)
            }
        }
    }

    /// 解除 [`ChannelRegistry_::reserve_listener_`] 的登记；不存在时是空操作。
    ///
    /// 由 `ChannelListener` 的 `Drop` 调用。
    pub(crate) async fn release_listener_<K: TrCancellationToken>(
        &self,
        local_dock: Dock,
        cancel: K,
    ) -> Result<(), ReserveErr_> {
        let mut session = self.root_.inner_.acquire_session();
        let mut guard = acquire_write_(&mut session, cancel).await?;
        let inner = &mut *guard;
        inner.bindings_.remove(listener_key_(local_dock));
        // 监听身份消失后该 dock 可能才空下来（它欠着一次归还）：兑现之。
        inner.settle_pending_return_(local_dock);
        Result::Ok(())
    }

    /// 在 `local_dock` 上登记**telegraph 端点身份**（`open_telegraph_async` 的登记点）。
    ///
    /// telegraph **独占**该 `local_dock`：不允许已有 telegraph、listener 或任何
    /// 具体子流（见 [`abs_smux::telegraph::TrTelegraph`] 的文档约束）。
    ///
    /// # Errors
    ///
    /// 该 dock 上已有其它身份 → [`ReserveErr_::DockInUse`]。
    pub(crate) async fn reserve_telegraph_<K: TrCancellationToken>(
        &self,
        local_dock: Dock,
        cancel: K,
    ) -> Result<TelegraphOwner_<C::IdentityNodeAlloc>, ReserveErr_> {
        let mut session = self.root_.inner_.acquire_session();
        let mut guard = acquire_write_(&mut session, cancel).await?;
        let inner = &mut *guard;
        // 锁内复查关闭标志：不再接受新的数据报端点（见 `begin_close_`）。
        if self.is_closing_() {
            return Result::Err(ReserveErr_::Closing);
        }
        if inner.bindings_.contains_key(telegraph_key_(local_dock))
            || inner.bindings_.contains_key(listener_key_(local_dock))
            || inner.has_concrete_identity_(local_dock)
        {
            return Result::Err(ReserveErr_::DockInUse);
        }
        let rec = new_telegraph_owner_(self.identity_node_alloc_.clone());
        inner
            .bindings_
            .insert(telegraph_key_(local_dock), BindingSlot_::Telegraph(rec.clone()));
        Result::Ok(rec)
    }

    /// 解除 [`ChannelRegistry_::reserve_telegraph_`] 的登记；不存在时是空操作。
    ///
    /// 由 `Telegraph` 的 `Drop` 调用。
    #[cfg_attr(not(test), allow(dead_code, reason = "测试辅助仍直接调用"))]
    pub(crate) async fn release_telegraph_<K: TrCancellationToken>(
        &self,
        local_dock: Dock,
        cancel: K,
    ) -> Result<(), ReserveErr_> {
        let mut session = self.root_.inner_.acquire_session();
        let mut guard = acquire_write_(&mut session, cancel).await?;
        let inner = &mut *guard;
        inner.bindings_.remove(telegraph_key_(local_dock));
        // telegraph 身份消失后该 dock 可能才空下来（它欠着一次归还）：兑现之。
        inner.settle_pending_return_(local_dock);
        Result::Ok(())
    }

    /// 枚举当前**仍在册**的 telegraph 端点 `local_dock`，逐个回调（**非阻塞**）。
    ///
    /// 解复用循环用它做一次自查：本地表里那些 telegraph 端点，哪些已经不在身份表里了
    /// （tx / rx 两个半边都被丢弃 ⇒ 身份已释放）——那些端点的接收环写端必须关掉，否则
    /// 应用侧正 park 的 `recv_async` 永远醒不过来。
    ///
    /// # 为什么是「非阻塞 + 回调」
    ///
    /// - **非阻塞**：用 `try_read` 快路径，拿不到锁就返回 `false` 让调用方下一轮再来。
    ///   这条路径在**每一次**会话释放消息之后都会试一次，绝不能为它阻塞中心循环；
    /// - **回调**：既不引入堆分配（不建临时集合）、也不让读守卫逃出锁外——因此它不需要
    ///   调用方提供分配器，也就绕开了「集合必须带自定义分配器」那类类型麻烦。
    ///
    /// 返回 `false` 表示**这次没拿到锁**（结果不可用）；`true` 表示回调已按当前快照跑完。
    pub(crate) fn for_each_live_telegraph_(&self, mut f: impl FnMut(Dock)) -> bool {
        let mut session = self.root_.inner_.acquire_session();
        let Result::Ok(guard) = session.try_read() else {
            return false;
        };
        let inner = &*guard;
        for (local_dock, remote_dock) in inner.bindings_.keys() {
            if *remote_dock == Dock::unspecified() {
                f(*local_dock);
            }
        }
        true
    }

    /// 与 `remote_dock` 建立过**活跃子流**的全部 `local_dock`（按 `local` 升序逐个回调）。
    ///
    /// 这是反向索引 `remote_index_` 的读取入口：把「只知对端 dock」的查询做成一次
    /// O(log n + k) 的区间枚举。用回调而不是返回集合，是为了既不引入堆分配、也不让
    /// 索引守卫逃出锁外。宽限态不入索引，因此这里只反映活跃子流。
    // 仅供单元测试与后续「只知 remote_dock」的查询（telegraph 路由 / 排查）使用。
    #[allow(dead_code)]
    pub(crate) async fn for_each_local_of_remote_<K: TrCancellationToken>(
        &self,
        remote_dock: Dock,
        mut f: impl FnMut(Dock),
        cancel: K,
    ) -> Result<(), ReserveErr_> {
        let mut session = self.root_.inner_.acquire_session();
        let guard = acquire_read_(&mut session, cancel).await?;
        let inner = &*guard;
        let (start, end) = remote_range_(remote_dock);
        for (pair, _) in inner.remote_index_.range((start, end)) {
            f(pair.1);
        }
        Result::Ok(())
    }

    /// 唤醒 `local_dock` 上的入向等待者（若有）；唤醒在释放锁之后进行。
    pub(crate) async fn notify_inbound_<K: TrCancellationToken>(
        &self,
        local_dock: Dock,
        cancel: K,
    ) -> Result<(), ReserveErr_> {
        let mut session = self.root_.inner_.acquire_session();
        let mut guard = acquire_write_(&mut session, cancel).await?;
        if let Option::Some(BindingSlot_::Listener(rec)) =
            guard.bindings_.get_mut(listener_key_(local_dock)).map(|(_, slot)| slot)
        {
            rec.notify_();
        }
        Result::Ok(())
    }

    /// 记下连接级失败（**首个**原因生效），唤醒两个循环的取消令牌，并唤醒所有
    /// 等待中的 API 面 future（监听者的 `income_async` 与建流的
    /// `open_channel_async`），避免它们空等一个已经死掉的循环。
    pub(crate) async fn mark_failed_<K: TrCancellationToken>(
        &self,
        err: &MuxError,
        cancel: K,
    ) -> Result<(), ReserveErr_> {
        // 子流状态是**无锁**的原子字，因此通知建流等待者不需要离开注册表锁：直接在
        // 同一次遍历里投持久通知即可（旧实现要先把 owner 收集出来、再逐个取子流锁）。
        {
            let mut session = self.root_.inner_.acquire_session();
            let mut guard = acquire_write_(&mut session, cancel.child_token()).await?;
            if guard.fail_.is_none() {
                guard.fail_ = Option::Some(*err);
                // 锁外的关闭原因快照：与 `fail_` 同一判据，只记**首个**失败。
                self.root_.shared_.mark_fail_kind_(fail_kind_of_(err));
            }
            // 逐条发布通知时用的**类别**：读锁外快照而不是当前这次调用的 `err`——
            // 第二次调用 `mark_failed_` 时，保留的仍然是**第一个**失败（与 `fail_` 一致）。
            let fail_kind = decode_fail_kind_(self.root_.shared_.fail_kind_());
            for binding in guard.bindings_.values() {
                match binding {
                    BindingSlot_::Listener(rec) => {
                        // 连接失败也要唤醒监听者（否则它会一直等入向）。
                        rec.notify_();
                    }
                    BindingSlot_::Channel(ctx) => {
                        // 1. **先**发布「连接级失败牵连」这条不可忽略通知，再唤醒等待者。
                        //    顺序不可反：应用被唤醒后的第一件事就是读原因（`abort_reason()`
                        //    与 `wait_establish_` 都直接读它），先唤醒会让它读到「还没有
                        //    通知」而把连接级失败误判成普通半关闭。
                        //    这里是**逐条遍历写 N 个槽位**，代价与上面那次逐条叫醒同阶：
                        //    连接级失败是终结事件，一次 O(N) 完全可以接受；子流级原因
                        //    （空闲超时）本来就只写一条，没有遍历。
                        if let Option::Some(kind) = fail_kind {
                            ctx.rec_.publish_notice_(ChannelNotice::ConnFailed(kind));
                        }
                        ctx.rec_.notify_establish_();
                        // 2. 再叫醒**收尾等待者**（`TrBuffFlush` / `close_async`）：
                        //    连接已经不可用，它们等的那件事（排空 / `FIN`/`RESET` 上线）
                        //    永远不会发生，必须醒来按连接级失败返回。顺序同上——先让
                        //    原因可见，再唤醒。
                        ctx.rec_.notify_both_progress_();
                    }
                    _ => {}
                }
            }
        }
        self.cancel_loops_();
        Result::Ok(())
    }

    /// 连接级失败的种类（**锁外**同步读）。
    ///
    /// `None` 表示从未发生连接级失败，即「正常收尾」。两个调用方都要求它在锁外可读：
    /// [`MuxCore::drop`](super::core_::MuxCore)（那条路径按设计不取锁）与
    /// [`ChannelRegistry_::mark_failed_`] 的通知发布（它虽然持写锁，但读的是**首个**
    /// 失败的快照，而不是本次调用的参数）。见 [`fail_kind_of_`] 与
    /// [`ChannelRegistry_::fail_kind_`]。
    pub(crate) fn fail_kind_(&self) -> Option<ConnCloseReason> {
        decode_fail_kind_(self.root_.shared_.fail_kind_())
    }

    /// 连接级失败的原因（若有）。
    pub(crate) async fn failure_<K: TrCancellationToken>(
        &self,
        cancel: K,
    ) -> Result<Option<MuxError>, ReserveErr_> {
        let mut session = self.root_.inner_.acquire_session();
        let guard = acquire_read_(&mut session, cancel).await?;
        Result::Ok(guard.fail_)
    }

    /// 连接是否已经失败。
    #[allow(dead_code)]
    pub(crate) async fn is_failed_<K: TrCancellationToken>(
        &self,
        cancel: K,
    ) -> Result<bool, ReserveErr_> {
        let mut session = self.root_.inner_.acquire_session();
        let guard = acquire_read_(&mut session, cancel).await?;
        Result::Ok(guard.fail_.is_some())
    }

    /// **计时循环的扫描入口**：按 `bindings_` 的键序走一遍活跃子流，为每条认领一个
    /// 保活动作，并算出下一次必须醒来的时刻。
    ///
    /// # 为什么整轮只取一次读锁、动作走调用方给的切片
    ///
    /// - 判定与认领（`claim_pulse_` / `claim_abort_`）全是**原子读改写**，因此整轮
    ///   可以只取一次读锁；锁内**不做任何 `await`、不投递事件、不唤醒等待者**；
    /// - 事件投递必须留到锁外（唤醒纪律，见 [`ChannelRegistry_::notify_timer_`]），
    ///   所以动作先写进调用方的切片、由调用方在锁释放后投递；
    /// - 切片的长度即「每轮最多投多少条事件」的**限频**：写满即提前返回并把
    ///   [`TimerScan_::is_full_`] 置真，调用方立刻再扫一轮即可，动作不会丢。
    ///
    /// # 参数
    ///
    /// - `now_millis`：连接内毫秒（自连接 epoch 起算）；
    /// - `pulse_millis`：发 `PULSE` 的空闲阈值；
    /// - `timeout_millis`：判空闲超时的空闲上限（**不早于此值**）；
    /// - `actions`：本轮动作的输出缓冲（长度即限频）。
    ///
    /// # Errors
    ///
    /// 等锁期间被取消 → [`ReserveErr_::Cancelled`]（连接正在收尾）。
    pub(crate) async fn timer_scan_<K: TrCancellationToken>(
        &self,
        now_millis: u64,
        pulse_millis: u64,
        timeout_millis: u64,
        actions: &mut [TimerAction_],
        cancel: K,
    ) -> Result<TimerScan_, ReserveErr_> {
        let mut session = self.root_.inner_.acquire_session();
        let guard = acquire_read_(&mut session, cancel).await?;
        let inner = &*guard;

        let mut count = 0usize;
        let mut full = false;
        let mut next = u64::MAX;

        // 连接级关闭状态：锁外原子读，不参与下面的锁内判定之外的任何同步。
        let closing = self.is_closing_();
        if closing {
            #[cfg(feature = "test-loop-probe")]
            crate::connection::loop_probe_::close_seen_();
        }
        let mut close_action = K_CLOSE_NONE;
        if closing {
            // 关闭的**整体超时**：从进入等待关闭起算。到点即交出「强制收尾」信号
            // ——`drop` 路径没有调用方在等，这是唯一的兜底。
            let since = self.close_since_millis_();
            if now_millis.saturating_sub(since) >= timeout_millis {
                #[cfg(feature = "test-loop-probe")]
                crate::connection::loop_probe_::close_timeout_hit_();
                close_action = K_CLOSE_TIMEOUT;
            } else {
                // 到点必须回来执行强制收尾，因此它进「下一次醒来」的候选。
                next = next.min(since.saturating_add(timeout_millis));
            }
        }

        for (key, slot) in inner.bindings_.iter() {
            // 只有活跃 channel 参与保活 / 收尾：listener / telegraph / 宽限态都不参加。
            let BindingSlot_::Channel(ctx) = slot else {
                continue;
            };
            let owner = &ctx.rec_;
            // 已中止（正在拆）的子流不再排任何期限。
            if owner.is_aborted_() {
                continue;
            }

            // 0. **等待关闭**：不再做空闲拆流、也不再发保活，改为推进「排空 + FIN」。
            //
            //    这里就是「所有正在活动的子流排空并向对端发关闭信号」那一步：扫描本身
            //    已经是零分配遍历，认领用一次 CAS 去重，动作经调用方在锁外投递。
            //    超时那一档不再产生动作（马上要强制收尾，排空已无意义）。
            if closing && close_action == K_CLOSE_NONE {
                if count == actions.len() {
                    full = true;
                    break;
                }
                if !owner.establish_settled_() {
                    // 建流尚未裁决：对端正等着裁决，连接要关了就没有「再等一会儿」
                    // 的理由——立刻回 `REJECT` 把它放走、释放本端身份。
                    if owner.claim_abort_(AbortCode_::Closing) {
                        actions[count] = TimerAction_::RejectEstablish {
                            local_dock: key.0,
                            remote_dock: key.1,
                        };
                        count += 1;
                    }
                    continue;
                }
                // 已裁决：认领一次收尾（幂等——认领过的下一轮不会再投递）。
                if owner.claim_graceful_fin_() {
                    #[cfg(feature = "test-loop-probe")]
                    crate::connection::loop_probe_::close_fin_claimed_();
                    actions[count] = TimerAction_::Finalize {
                        local_dock: key.0,
                        remote_dock: key.1,
                    };
                    count += 1;
                }
                continue;
            }

            // 两个时钟都由活动点**就地**写下（`touch_` / `mark_data_`），这里只读：
            // 存活时钟是 `max_channel_timeout` 的判据，保活职责时钟是 `PULSE` 的判据。
            let last = owner.active_millis_();
            let last_data = owner.data_millis_();

            // 1. 存活时钟到顶：认领中止（只可能成功一次）。
            //
            //    **不早于** `timeout_millis`：判据是 `now - last >= timeout`，
            //    因此只可能在该期限之后的第一轮扫描里触发。
            if now_millis.saturating_sub(last) >= timeout_millis {
                if count == actions.len() {
                    full = true;
                    break;
                }
                // 建流**尚未裁决**：这是「建流超时」。它与活跃子流的空闲超时共用
                // 同一根存活时钟与同一个 `max_channel_timeout`，但处置完全不同——
                // 对端此刻正等裁决，必须回 `REJECT` 把它放走，而不是给一条还没有
                // 数据的子流发 `FIN` / `RESET`。
                if !owner.establish_settled_() {
                    if owner.claim_abort_(AbortCode_::IdleTimeout) {
                        actions[count] = TimerAction_::RejectEstablish {
                            local_dock: key.0,
                            remote_dock: key.1,
                        };
                        count += 1;
                    }
                    continue;
                }
                if owner.claim_abort_(AbortCode_::IdleTimeout) {
                    actions[count] = TimerAction_::Abort {
                        local_dock: key.0,
                        remote_dock: key.1,
                    };
                    count += 1;
                }
                continue;
            }

            // 2. 保活职责：距上一次**非保活活动**（或上一次 `PULSE`）满一个保活周期
            //    就发一条 `PULSE`，并把它记成「刚发过」。它与存活判定**无关**：
            //    收到对端的 `PULSE` 不会让本端少发一条（见 `ChannelState_`）。
            let mut duty = last_data.saturating_add(pulse_millis);
            if now_millis >= duty {
                if count == actions.len() {
                    full = true;
                    break;
                }
                actions[count] = TimerAction_::Pulse {
                    local_dock: key.0,
                    remote_dock: key.1,
                    report: owner.flow_().recv_window().report(),
                };
                count += 1;
                owner.set_data_millis_(now_millis);
                duty = now_millis.saturating_add(pulse_millis);
            }

            // 3. 下一个期限 = min(存活到顶, 下一次保活职责)。
            next = next.min(last.saturating_add(timeout_millis));
            next = next.min(duty);
        }

        // 「等待关闭」且**已经没有任何活跃子流** ⇒ 没有东西要排空了，可以立刻收尾。
        // 这一条覆盖两种情形：关闭点上本来就空；以及最后一条子流刚刚收口
        // （那一瞬间复用循环也会发现归零，两边谁先看到谁收尾，收尾本身幂等）。
        if closing && close_action == K_CLOSE_NONE && inner.total_ == 0usize {
            #[cfg(feature = "test-loop-probe")]
            crate::connection::loop_probe_::close_idle_hit_();
            close_action = K_CLOSE_IDLE;
        }

        Result::Ok(TimerScan_ {
            actions_: count,
            full_: full,
            next_millis_: next,
            close_action_: close_action,
        })
    }

    /// 取第 `idx` 个循环的取消令牌（`0` = 解复用，`1` = 复用，`2` = 计时）。
    ///
    /// 令牌在锁外，因此本方法**不取锁**（构造路径与 `Drop` 路径都依赖这一点）。
    pub(crate) fn loop_token_(&self, idx: usize) -> CancelToken_<C::ConnStaticAlloc> {
        self.loops_[idx].clone()
    }

    /// 触发三个循环的取消令牌（连接关闭或失败时调用）。
    ///
    /// # 优雅关闭的收敛路径为什么不再需要「留下写泵」
    ///
    /// 旧版把「排空」拆成两段：内侧复用循环把字节**成帧写进连接写环**，再由外侧写泵
    /// 搬上传输。于是「活跃子流归零」不等于「字节已经上网」，收敛路径必须留写泵一条
    /// 活路（`cancel_loops_keep_pump_`），让它把写环排空后自行退出。
    ///
    /// 本版没有连接级写环，也没有写泵：复用循环成帧时**直接写进传输半边**，因此
    /// 「成帧写出」与「交给传输」是同一个动作，收尾时没有连接内部的排空阶段可言。
    /// 传输里那些已经写出的字节由**调用方自己**的排空者（`buffex_*_adapt` 的自驱动
    /// 泵 / 调用方的出向泵）负责，已不属于本连接的生命周期。
    ///
    /// 令牌在锁外，因此本方法**不取锁**。
    pub(crate) fn cancel_loops_(&self) {
        for token in &self.loops_ {
            token.cancel_();
        }
    }

}

#[cfg(test)]
mod tests_ {
    use alloc::{vec, vec::Vec};
    use std::{collections::BTreeMap, time::Duration};

    use crate::{
        connection::{
            Dock, ReserveErr_, SingleConnAllocCfg, TrConnAllocCfg,
            owner_::ChannelOwner_,
        },
        handshake::opts::BasicOpts,
    };

    /// 测试里身份节点槽位的具体类型（内建配置）。
    type OwnerAlloc_ = <SingleConnAllocCfg as TrConnAllocCfg>::IdentityNodeAlloc;

    use super::*;

    //-- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ----
    // 测试用的异步扩展：把注册表的异步 API 收成短名
    //-- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ----

    // 生产代码一律走**异步可取消**的取锁；用例本身也是 `async fn`（在两个真实运行时
    // 下各跑一遍），因此这里**不再用 `block_on` 把异步压成同步**，只把正式 API 的
    // 三参数形状（local/remote/cancel）收成便于断言的短名。

    use buffex::x_deps::abs_cancel::NonCancellableToken;

    /// 注册表的测试用异步快捷方法。
    trait RegistryTestExt_ {
        fn reserve_channel_t_(
            &self,
            local_dock: Dock,
            remote_dock: Dock,
        ) -> impl core::future::Future<Output = Result<ChannelOwner_<OwnerAlloc_>, ReserveErr_>>;
        fn release_channel_t_(
            &self,
            local_dock: Dock,
            remote_dock: Dock,
        ) -> impl core::future::Future<Output = ()>;
        fn reserve_listener_t_(
            &self,
            local_dock: Dock,
        ) -> impl core::future::Future<Output = Result<LsnOwner_<OwnerAlloc_>, ReserveErr_>>;
        fn reserve_listener_with_t_(
            &self,
            local_dock: Dock,
        ) -> impl core::future::Future<Output = Result<LsnOwner_<OwnerAlloc_>, ReserveErr_>>;
        fn reserve_telegraph_t_(
            &self,
            local_dock: Dock,
        ) -> impl core::future::Future<Output = Result<TelegraphOwner_<OwnerAlloc_>, ReserveErr_>>;
        fn release_telegraph_t_(
            &self,
            local_dock: Dock,
        ) -> impl core::future::Future<Output = ()>;
        fn bind_dock_t_(
            &self,
            local_dock: Dock,
        ) -> impl core::future::Future<Output = Result<(), ReserveErr_>>;
        fn bind_any_dock_t_(
            &self,
        ) -> impl core::future::Future<Output = Result<Dock, ReserveErr_>>;
        fn unbind_dock_t_(&self, local_dock: Dock) -> impl core::future::Future<Output = ()>;
        fn is_wait_close_t_(
            &self,
            local_dock: Dock,
            remote_dock: Dock,
        ) -> impl core::future::Future<Output = bool>;
        fn channel_owner_t_(
            &self,
            local_dock: Dock,
            remote_dock: Dock,
        ) -> impl core::future::Future<Output = Option<ChannelOwner_<OwnerAlloc_>>>;
        fn reserve_inbound_t_(
            &self,
            local_dock: Dock,
            remote_dock: Dock,
            report: WindowReport,
        ) -> impl core::future::Future<Output = Result<ChannelOwner_<OwnerAlloc_>, ReserveErr_>>;
        fn take_pending_inbound_t_(
            &self,
            local_dock: Dock,
        ) -> impl core::future::Future<Output = Option<(Dock, ChannelOwner_<OwnerAlloc_>)>>;
        fn take_inbound_report_t_(
            &self,
            local_dock: Dock,
            remote_dock: Dock,
        ) -> impl core::future::Future<Output = Option<WindowReport>>;
        fn max_channel_count_t_(&self) -> impl core::future::Future<Output = usize>;
        fn max_dock_chan_count_t_(&self) -> impl core::future::Future<Output = usize>;
        fn total_channels_t_(&self) -> impl core::future::Future<Output = usize>;
        fn mark_failed_t_(&self, err: &MuxError) -> impl core::future::Future<Output = ()>;
        fn failure_t_(&self) -> impl core::future::Future<Output = Option<MuxError>>;
        fn is_failed_t_(&self) -> impl core::future::Future<Output = bool>;
        fn for_each_local_of_remote_t_(
            &self,
            remote_dock: Dock,
            f: impl FnMut(Dock),
        ) -> impl core::future::Future<Output = ()>;
        fn notify_inbound_t_(&self, local_dock: Dock) -> impl core::future::Future<Output = ()>;
        fn timer_scan_t_(
            &self,
            now_millis: u64,
            pulse_millis: u64,
            timeout_millis: u64,
            actions: &mut [TimerAction_],
        ) -> impl core::future::Future<Output = TimerScan_>;
    }

    impl RegistryTestExt_ for ChannelRegistry_<SingleConnAllocCfg> {
    async fn reserve_channel_t_(
            &self,
            local_dock: Dock,
            remote_dock: Dock,
        ) -> Result<ChannelOwner_<OwnerAlloc_>, ReserveErr_> {
            self.reserve_channel_(
                local_dock,
                remote_dock,
                TEST_NOW_MILLIS_,
                64usize,
                NonCancellableToken::new(),
            )
            .await
            .map(|(owner, _msg)| owner)
        }

    async fn release_channel_t_(&self, local_dock: Dock, remote_dock: Dock) {
            let _ = self
                .release_channel_(local_dock, remote_dock, TEST_NOW_MILLIS_, NonCancellableToken::new())
                .await;
        }

    async fn reserve_listener_t_(&self, local_dock: Dock) -> Result<LsnOwner_<OwnerAlloc_>, ReserveErr_> {
            self.reserve_listener_(local_dock, NonCancellableToken::new())
                .await
        }

    async fn reserve_listener_with_t_(
            &self,
            local_dock: Dock,
        ) -> Result<LsnOwner_<OwnerAlloc_>, ReserveErr_> {
            self.reserve_listener_(local_dock, NonCancellableToken::new())
                .await
        }

    async fn reserve_telegraph_t_(&self, local_dock: Dock) -> Result<TelegraphOwner_<OwnerAlloc_>, ReserveErr_> {
            self.reserve_telegraph_(local_dock, NonCancellableToken::new())
                .await
        }

    async fn release_telegraph_t_(&self, local_dock: Dock) {
            let _ = self
                .release_telegraph_(local_dock, NonCancellableToken::new())
                .await;
        }

    async fn bind_dock_t_(&self, local_dock: Dock) -> Result<(), ReserveErr_> {
        self.bind_dock_(local_dock, NonCancellableToken::new())
            .await
            .map(|_| ())
        }

    async fn bind_any_dock_t_(&self) -> Result<Dock, ReserveErr_> {
        self.bind_any_dock_(NonCancellableToken::new())
            .await
            .map(|(dock, _)| dock)
        }

    async fn unbind_dock_t_(&self, local_dock: Dock) {
            let _ = self
                .unbind_dock_(local_dock, NonCancellableToken::new())
                .await;
        }

    async fn is_wait_close_t_(&self, local_dock: Dock, remote_dock: Dock) -> bool {
            self.is_wait_close_(local_dock, remote_dock, TEST_NOW_MILLIS_, NonCancellableToken::new())
                .await
                .expect("测试里不该被取消")
        }

    async fn channel_owner_t_(
            &self,
            local_dock: Dock,
            remote_dock: Dock,
        ) -> Option<ChannelOwner_<OwnerAlloc_>> {
            self.channel_owner_(local_dock, remote_dock, NonCancellableToken::new())
                .await
                .expect("测试里不该被取消")
        }

    async fn reserve_inbound_t_(
            &self,
            local_dock: Dock,
            remote_dock: Dock,
            report: WindowReport,
        ) -> Result<ChannelOwner_<OwnerAlloc_>, ReserveErr_> {
            self.reserve_inbound_(
                local_dock,
                remote_dock,
                report,
                TEST_NOW_MILLIS_,
                64usize,
                NonCancellableToken::new(),
            )
            .await
        }

    async fn take_pending_inbound_t_(
            &self,
            local_dock: Dock,
        ) -> Option<(Dock, ChannelOwner_<OwnerAlloc_>)> {
            self.take_pending_inbound_(local_dock, NonCancellableToken::new())
                .await
                .expect("测试里不该被取消")
                .map(|(remote, owner, _msg)| (remote, owner))
        }

    async fn take_inbound_report_t_(
            &self,
            local_dock: Dock,
            remote_dock: Dock,
        ) -> Option<WindowReport> {
            self.take_inbound_report_(local_dock, remote_dock, NonCancellableToken::new())
                .await
                .expect("测试里不该被取消")
        }

    async fn max_channel_count_t_(&self) -> usize {
            self.max_channel_count_(NonCancellableToken::new())
                .await
                .expect("测试里不该被取消")
        }

    async fn max_dock_chan_count_t_(&self) -> usize {
            self.max_dock_chan_count_(NonCancellableToken::new())
                .await
                .expect("测试里不该被取消")
        }

    async fn total_channels_t_(&self) -> usize {
            self.total_channels_(NonCancellableToken::new())
                .await
                .expect("测试里不该被取消")
        }

    async fn mark_failed_t_(&self, err: &MuxError) {
            let _ = self.mark_failed_(err, NonCancellableToken::new()).await;
        }

    async fn failure_t_(&self) -> Option<MuxError> {
            self.failure_(NonCancellableToken::new())
                .await
                .expect("测试里不该被取消")
        }

    async fn is_failed_t_(&self) -> bool {
            self.is_failed_(NonCancellableToken::new())
                .await
                .expect("测试里不该被取消")
        }

    async fn for_each_local_of_remote_t_(&self, remote_dock: Dock, f: impl FnMut(Dock)) {
            let _ = self
                .for_each_local_of_remote_(remote_dock, f, NonCancellableToken::new())
                .await;
        }

    async fn timer_scan_t_(
            &self,
            now_millis: u64,
            pulse_millis: u64,
            timeout_millis: u64,
            actions: &mut [TimerAction_],
        ) -> TimerScan_ {
            self.timer_scan_(
                now_millis,
                pulse_millis,
                timeout_millis,
                actions,
                NonCancellableToken::new(),
            )
            .await
            .expect("测试里不该被取消")
        }

    async fn notify_inbound_t_(&self, local_dock: Dock) {
            let _ = self
                .notify_inbound_(local_dock, NonCancellableToken::new())
                .await;
        }
    }

    impl ChannelRegistry_<SingleConnAllocCfg> {
        /// 只读地检查是否待决（等价于旧 `has_pending_inbound_`；测试单线程，直接取快路径）。
        fn has_pending_inbound_t_(&self, local_dock: Dock) -> bool {
            let mut session = self.root_.inner_.acquire_session();
            let guard = session.try_read().expect("测试里不该争用");
            let (start, end) = channel_range_(local_dock);
            guard.bindings_.range((start, end)).any(|(_, binding)| {
                matches!(
                    binding,
                    BindingSlot_::Channel(ctx) if matches!(ctx.inbound_, Inbound_::Pending(_))
                )
            })
        }

        /// 持读锁执行断言（等价于旧 `with_`；测试单线程，直接取快路径）。
        fn with_t_<R>(&self, f: impl FnOnce(&RegistryInner_<SingleConnAllocCfg>) -> R) -> R {
            let mut session = self.root_.inner_.acquire_session();
            let guard = session.try_read().expect("测试里不该争用");
            f(&guard)
        }

        /// 持写锁执行（测试单线程，直接取快路径）。
        ///
        /// 用于直接摆布注册表内部状态，构造那些**经公开路径到不了**的边界——典型是
        /// 「新号段已被用尽」（真去绑 2^32 次当然不可能）。
        fn with_write_t_<R>(&self, f: impl FnOnce(&mut RegistryInner_<SingleConnAllocCfg>) -> R) -> R {
            let mut session = self.root_.inner_.acquire_session();
            let mut guard = session.try_write().expect("测试里不该争用");
            f(&mut guard)
        }
    }

    /// 注册表单测里的「现在」（连接内毫秒）：固定为 0。
    ///
    /// 这些用例只在**同一时刻**内验证身份表语义（宽限期取 0 ⇒ 立刻到期；取 60 秒
    /// ⇒ 不过期），因此不需要推进时间——真正需要推进时间的验收在计时循环那侧用
    /// 假时钟完成。
    const TEST_NOW_MILLIS_: u64 = 0u64;

    /// 造一份「宽限期为 0」的协商结果，便于在不睡眠的前提下测到期回收。
    ///
    /// 协议规定 `max_channel_wait_close >= 1` 秒，这里刻意取 0 是为了让
    /// `until_ == now`，下一次访问即可回收（`until_ > now` 为假）；注册表本身不
    /// 校验该范围。
    fn opts_zero_grace_() -> BasicOpts {
        BasicOpts {
            max_channel_wait_close: Duration::ZERO,
            ..BasicOpts::default()
        }
    }

    /// 断言四本索引互相一致。
    ///
    /// - 手段：持读锁统计 `bindings_` 里的活跃 channel、宽限态、每个 local 的
    ///   channel 数，以及 `remote_index_` / `wait_close_expiry_` 的规模。
    /// - 判断：`total_` = 活跃 channel 数 = `remote_index_` 规模；每个 `DockCtx_`
    ///   的 `chan_count_` 等于该 local 的活跃 channel 数；每条 `WaitClose` 都能在
    ///   到期索引里找到，且二者规模相等；每条活跃 channel 都能在反向索引里找到。
    fn assert_index_consistent_(registry: &ChannelRegistry_<SingleConnAllocCfg>) {
        registry.with_t_(|inner| {
            let mut active = 0usize;
            let mut wait_close = 0usize;
            let mut per_local: BTreeMap<Dock, usize> = BTreeMap::new();
            for (key, binding) in inner.bindings_.iter() {
                match binding {
                    BindingSlot_::Channel(_) => {
                        active += 1usize;
                        *per_local.entry(key.0).or_insert(0usize) += 1usize;
                    }
                    BindingSlot_::WaitClose(_) => {
                        wait_close += 1usize;
                        assert!(
                            inner
                                .wait_close_expiry_
                                .iter()
                                .any(|((_, local, remote), _)| *local == key.0 && *remote == key.1),
                            "宽限态 {:?} 必须出现在到期索引里",
                            key
                        );
                    }
                    _ => {}
                }
            }
            assert_eq!(inner.total_, active, "total_ 必须等于活跃 channel 数");
            assert_eq!(
                inner.remote_index_.len(),
                active,
                "反向索引只登记活跃 channel，规模必须相等"
            );
            assert_eq!(
                inner.wait_close_expiry_.len(),
                wait_close,
                "到期索引与宽限态必须一一对应"
            );
            for (dock, ctx) in inner.docks_.iter() {
                let actual = per_local.get(dock).copied().unwrap_or(0usize);
                assert_eq!(
                    ctx.chan_count_, actual,
                    "dock {dock:?} 的 chan_count_ 必须等于活跃 channel 数"
                );
                // 「欠着一次归还」只在 `unbind_dock_` 里置位，置位条件是「当时还有
                // 身份」；此后每条身份移除路径都会兑现它。因此它蕴含「未绑定 + 仍有
                // 身份」——不满足就说明有条身份移除路径漏了 `settle_pending_return_`。
                if ctx.pending_return_ {
                    assert!(!ctx.bound_, "欠归还的 dock {dock:?} 不该仍处于绑定态");
                    assert!(
                        inner.has_any_identity_(*dock),
                        "欠归还的 dock {dock:?} 应当仍有身份，否则早该入池"
                    );
                }
            }
            for (key, binding) in inner.bindings_.iter() {
                if let BindingSlot_::Channel(_) = binding {
                    assert!(
                        inner.remote_index_.contains_key((key.1, key.0)),
                        "反向索引缺少 ({:?}, {:?})",
                        key.1,
                        key.0
                    );
                }
            }
            // 自动分配的复用池（先进先出的队列）：只装「自动分配曾发出、现已归还」且
            // **归还时确实空着**的候选范围内的 dock，这是它的第一条不变量。
            //
            // 第二条是**同一个 dock 至多出现一次**：队列不做去重，若同一值排了两遍，
            // 取出第一遍之后第二遍仍会被发出去。它由「出队即离开池」与「只有自动分配的
            // 归还才入池」共同保证。
            //
            // 这里刻意**不**断言「池里的值此刻空闲」：池不做就地摘除（见
            // `ChannelRegistry_::bind_dock_`），一个入池之后才被调用方显式绑定、或被对端
            // `OPEN` 命中的值会留在池里，直到出队时被 `is_free_dock_` 复核消费掉。那种
            // 情形罕见，而且入池路径已经保证了「入池那一刻它是空的」；要把它也变成强不
            // 变量，就得在这些路径上各付一次线性摘除，那正是当前形状刻意避免的。
            let mut pooled_seen: Vec<Dock> = Vec::new();
            for dock in inner.reusable_docks_.iter() {
                assert!(
                    !pooled_seen.contains(dock),
                    "复用池里不得有重复的 dock：{dock:?}"
                );
                pooled_seen.push(*dock);
                assert!(
                    dock.value() >= K_FIRST_AUTO_DOCK,
                    "复用池不该收低于自动分配起点的 dock：{dock:?}"
                );
            }
        });
    }

    /// 测试 dock 级与连接级配额各自生效、释放后可重新登记。
    /// - 手段：协商值收紧为「整条连接 2 条、单 dock 1 条」；依次登记
    ///   `(1,9)`、`(1,10)`、`(2,9)`、`(3,9)`，再释放 `(1,9)` 后重新登记。
    /// - 判断：同一 dock 上的第二条报 `DockChanLimit`；连接上的第三条报
    ///   `ChanLimit`；释放后总数回落。
        async fn reserve_enforces_dock_and_connection_limits() {
        let opts = BasicOpts {
            max_channel_count: 2usize,
            max_dock_chan_count: 1usize,
            ..opts_zero_grace_()
        };
        let registry = ChannelRegistry_::new_(opts, SingleConnAllocCfg::default());
        assert_eq!(registry.max_channel_count_t_()
            .await, 2usize);
        assert_eq!(registry.max_dock_chan_count_t_()
            .await, 1usize);

        assert!(registry.reserve_channel_t_(Dock::new(1u32), Dock::new(9u32))
            .await.is_ok());
        assert_eq!(registry.total_channels_t_()
            .await, 1usize);

        let err = registry
            .reserve_channel_t_(Dock::new(1u32), Dock::new(10u32))
            .await
            .unwrap_err();
        assert!(matches!(err, ReserveErr_::DockChanLimit));
        assert!(registry.reserve_channel_t_(Dock::new(2u32), Dock::new(9u32))
            .await.is_ok());
        let err = registry
            .reserve_channel_t_(Dock::new(3u32), Dock::new(9u32))
            .await
            .unwrap_err();
        assert!(matches!(err, ReserveErr_::ChanLimit));

        registry.release_channel_t_(Dock::new(1u32), Dock::new(9u32))
            .await;
        assert_eq!(registry.total_channels_t_()
            .await, 1usize, "释放后活跃数应当回落");
        // 宽限期为 0，下一次访问即回收，因此同一 dock 可以重新登记。
        assert!(
            registry.reserve_channel_t_(Dock::new(1u32), Dock::new(11u32))
            .await.is_ok(),
            "释放配额后同一 dock 应当可以重新登记"
        );
        assert_eq!(registry.total_channels_t_()
            .await, 2usize);
        assert_index_consistent_(&registry);
    }
    multi_art_test_!(reserve_enforces_dock_and_connection_limits);
    /// 测试 telegraph 与 channel / listener 在同一个 local_dock 上互斥。
    /// - 手段：先在 dock 5 上登记 telegraph，再尝试登记 channel 与 listener；
    ///   换 dock 6 先登记 channel 再尝试 telegraph；换 dock 7 先登记 listener
    ///   再尝试 telegraph。
    /// - 判断：三次相斥的尝试都报 `ReserveErr_::DockInUse`；释放 telegraph 后
    ///   dock 5 可以登记 channel。
        async fn telegraph_is_exclusive_on_a_dock() {
        let registry = ChannelRegistry_::new_(BasicOpts::default(), SingleConnAllocCfg::default());

        assert!(registry.reserve_telegraph_t_(Dock::new(5u32))
            .await.is_ok());
        assert!(
            matches!(
                registry
                    .reserve_channel_t_(Dock::new(5u32), Dock::new(9u32))
            .await
                    .unwrap_err(),
                ReserveErr_::DockInUse
            ),
            "telegraph 占用的 dock 不能建 channel"
        );
        assert!(
            matches!(
                registry.reserve_listener_t_(Dock::new(5u32))
            .await.unwrap_err(),
                ReserveErr_::DockInUse
            ),
            "telegraph 占用的 dock 不能监听"
        );

        assert!(registry.reserve_channel_t_(Dock::new(6u32), Dock::new(9u32))
            .await.is_ok());
        assert!(
            matches!(
                registry.reserve_telegraph_t_(Dock::new(6u32))
            .await.unwrap_err(),
                ReserveErr_::DockInUse
            ),
            "已有 channel 的 dock 不能开 telegraph"
        );

        assert!(registry.reserve_listener_t_(Dock::new(7u32))
            .await.is_ok());
        assert!(
            matches!(
                registry.reserve_telegraph_t_(Dock::new(7u32))
            .await.unwrap_err(),
                ReserveErr_::DockInUse
            ),
            "已监听的 dock 不能开 telegraph"
        );

        registry.release_telegraph_t_(Dock::new(5u32))
            .await;
        assert!(
            registry.reserve_channel_t_(Dock::new(5u32), Dock::new(9u32))
            .await.is_ok(),
            "释放 telegraph 后该 dock 应当可用"
        );
        assert_index_consistent_(&registry);
    }
    multi_art_test_!(telegraph_is_exclusive_on_a_dock);
    /// 测试三种身份可以共用一张表且各自占据正确的键。
    /// - 手段：在同一 dock 与不同 dock 上分别登记 listener、telegraph、channel，
    ///   然后直接检查 `bindings_` 的键与变体。
    /// - 判断：listener 落在 `(local, wildcard)`、telegraph 落在
    ///   `(local, unspecified)`、channel 落在 `(local, 具体值)`；listener 与
    ///   channel 可以共存于同一个 local_dock。
        async fn bindings_express_three_kinds_on_one_table() {
        let registry = ChannelRegistry_::new_(BasicOpts::default(), SingleConnAllocCfg::default());
        assert!(registry.reserve_listener_t_(Dock::new(1u32))
            .await.is_ok());
        assert!(registry.reserve_channel_t_(Dock::new(1u32), Dock::new(9u32))
            .await.is_ok());
        assert!(registry.reserve_telegraph_t_(Dock::new(2u32))
            .await.is_ok());

        registry.with_t_(|inner| {
            assert!(matches!(
                inner.bindings_.get((Dock::new(1u32), Dock::wildcard())).map(|(_, slot)| slot),
                Option::Some(BindingSlot_::Listener(_))
            ));
            assert!(matches!(
                inner.bindings_.get((Dock::new(1u32), Dock::new(9u32))).map(|(_, slot)| slot),
                Option::Some(BindingSlot_::Channel(_))
            ));
            assert!(matches!(
                inner.bindings_.get((Dock::new(2u32), Dock::unspecified())).map(|(_, slot)| slot),
                Option::Some(BindingSlot_::Telegraph(_))
            ));
            // listener 与 channel 共存，说明二者是不同键。
            assert_eq!(inner.bindings_.len(), 3usize);
        });
        assert_index_consistent_(&registry);
    }
    multi_art_test_!(bindings_express_three_kinds_on_one_table);
    /// 测试 dock 绑定是**独占**且**持久**的：同一 `local_dock` 第二次绑定必须报错，
    /// 解绑后可以重绑，且绑定状态不因该 dock 上子流清零而丢失。
    ///
    /// - 手段：对同一 dock 连续 `bind_dock_`；在另一个 dock 上正常绑定；再在一个
    ///   已绑定的 dock 上登记并释放一条子流；最后 `unbind_dock_` 后重绑。
    /// - 判断：第二次绑定报 `ReserveErr_::DockInUse`；不同 dock 互不影响；子流清零
    ///   后再次绑定**仍**报 `DockInUse`（绑定是持久占用）；解绑后重绑成功。
        async fn dock_binding_is_exclusive_and_persistent() {
        let registry = ChannelRegistry_::new_(BasicOpts::default(), SingleConnAllocCfg::default());

        // 首次绑定成功；同一 dock 第二次绑定必须失败。
        assert!(registry.bind_dock_t_(Dock::new(7u32))
            .await.is_ok());
        let err = registry.bind_dock_t_(Dock::new(7u32))
            .await.unwrap_err();
        assert!(
            matches!(err, ReserveErr_::DockInUse),
            "同一 dock 重复绑定应当报 DockInUse"
        );

        // 不同 dock 互不影响。
        assert!(registry.bind_dock_t_(Dock::new(8u32))
            .await.is_ok());

        // 绑定状态不因该 dock 上子流清零而丢失。
        assert!(
            registry
                .reserve_channel_t_(Dock::new(7u32), Dock::new(3u32))
            .await
                .is_ok()
        );
        registry.release_channel_t_(Dock::new(7u32), Dock::new(3u32))
            .await;
        let err = registry.bind_dock_t_(Dock::new(7u32))
            .await.unwrap_err();
        assert!(
            matches!(err, ReserveErr_::DockInUse),
            "子流清零不应解除绑定"
        );

        // 解绑后可重新绑定。
        registry.unbind_dock_t_(Dock::new(7u32))
            .await;
        assert!(
            registry.bind_dock_t_(Dock::new(7u32))
            .await.is_ok(),
            "解绑后应当可以重新绑定"
        );
    }
    multi_art_test_!(dock_binding_is_exclusive_and_persistent);

    /// 测试 `unspecified` 的自动分配：从候选起点起给出互不相同的空闲 dock，且分配
    /// 结果与显式绑定一样是**独占**的。
    ///
    /// - 手段：新建注册表，连续三次 `bind_any_dock_`；随后对每个返回的 dock 再显式
    ///   `bind_dock_` 一次。
    /// - 判断：三次都成功、取值互不相同、都 `>= K_FIRST_AUTO_DOCK`，且第一个恰为
    ///   `K_FIRST_AUTO_DOCK`；对已分配的 dock 显式绑定必须报 `DockInUse`——这说明
    ///   自动分配是**真的占住了**它们，而不只是报了一个数回来。
    async fn auto_dock_hands_out_distinct_free_docks_() {
        let registry = ChannelRegistry_::new_(BasicOpts::default(), SingleConnAllocCfg::default());

        let first = registry
            .bind_any_dock_t_()
            .await
            .expect("首次自动分配应当成功");
        assert_eq!(
            first,
            Dock::new(K_FIRST_AUTO_DOCK),
            "首个自动分配的 dock 应当恰好是候选起点"
        );
        let second = registry
            .bind_any_dock_t_()
            .await
            .expect("第二次自动分配应当成功");
        let third = registry
            .bind_any_dock_t_()
            .await
            .expect("第三次自动分配应当成功");

        assert_ne!(first, second, "自动分配不得发出同一个 dock");
        assert_ne!(second, third, "自动分配不得发出同一个 dock");
        assert_ne!(first, third, "自动分配不得发出同一个 dock");
        for dock in [first, second, third] {
            assert!(
                dock.value() >= K_FIRST_AUTO_DOCK,
                "自动分配的 dock 必须落在候选范围内：{dock:?}"
            );
            assert!(
                matches!(
                    registry.bind_dock_t_(dock).await,
                    Result::Err(ReserveErr_::DockInUse)
                ),
                "自动分配出去的 dock {dock:?} 必须已被占住"
            );
        }
        assert_index_consistent_(&registry);
    }
    multi_art_test_!(auto_dock_hands_out_distinct_free_docks_);

    /// 测试自动分配**优先复用**已释放的 dock，而不是一路把游标推向新号。
    ///
    /// - 手段：连续分配 `d0`、`d1`；解绑 `d0` 后再分配一次；然后把两个曾用 dock 都
    ///   还回池子，再连续分配两次。
    /// - 判断：解绑 `d0` 后的那次分配必须拿回 `d0`（复用池优先于新号段，否则会拿到
    ///   `d0 + 2`）；两位都释放后，接下来的两次分配拿回的正是 `{d0, d1}` 这个集合。
    async fn auto_dock_reuses_released_docks_before_new_ones_() {
        let registry = ChannelRegistry_::new_(BasicOpts::default(), SingleConnAllocCfg::default());

        let d0 = registry.bind_any_dock_t_().await.expect("首次分配应当成功");
        let d1 = registry.bind_any_dock_t_().await.expect("第二次分配应当成功");

        registry.unbind_dock_t_(d0).await;
        let reused = registry.bind_any_dock_t_().await.expect("复用应当成功");
        assert_eq!(reused, d0, "刚释放的 dock 应当被优先复用，而不是发新号");

        registry.unbind_dock_t_(reused).await;
        registry.unbind_dock_t_(d1).await;
        let again_0 = registry.bind_any_dock_t_().await.expect("再次复用应当成功");
        let again_1 = registry.bind_any_dock_t_().await.expect("再次复用应当成功");
        assert_eq!(
            (again_0.min(again_1), again_0.max(again_1)),
            (d0.min(d1), d0.max(d1)),
            "两个曾用 dock 都释放后，接下来的两次分配都应当来自复用池"
        );
        assert_index_consistent_(&registry);
    }
    multi_art_test_!(auto_dock_reuses_released_docks_before_new_ones_);

    /// 测试复用池是**先进先出**的：最早归还的那个 dock 最先被复用。
    ///
    /// - 手段：自动分配 `d0`、`d1`，然后**按 `d0`、`d1` 的顺序**解绑，再连续自动
    ///   分配两次。
    /// - 判断：第一次拿回 `d0`、第二次拿回 `d1`。若改成后进先出（或「取最小号」的
    ///   有序集），第一次就会拿到 `d1`，本用例即失败。
    async fn auto_dock_reuses_the_earliest_released_first_() {
        let registry = ChannelRegistry_::new_(BasicOpts::default(), SingleConnAllocCfg::default());

        let d0 = registry.bind_any_dock_t_().await.expect("首次分配应当成功");
        let d1 = registry.bind_any_dock_t_().await.expect("第二次分配应当成功");
        registry.unbind_dock_t_(d0).await;
        registry.unbind_dock_t_(d1).await;

        let first_back = registry.bind_any_dock_t_().await.expect("首次复用应当成功");
        let second_back = registry.bind_any_dock_t_().await.expect("第二次复用应当成功");
        assert_eq!(first_back, d0, "最早归还的 dock 应当最先被复用（先进先出）");
        assert_eq!(second_back, d1, "其次是更晚归还的那一个");
        assert_index_consistent_(&registry);
    }
    multi_art_test_!(auto_dock_reuses_the_earliest_released_first_);

    /// 测试**入池之后才变脏的池项在出队时被消费掉**，不会把已被占用的 dock 发出去。
    ///
    /// - 手段：自动分配 `d0` 并解绑（它当时是空的，于是进池）；随后调用方显式
    ///   `bind_dock_` 同一个值——池不做就地摘除，于是这一份滞留、且已不空闲；再自动分配
    ///   一次。
    /// - 判断：显式绑定必须成功（该 dock 此刻确实空闲）；自动分配必须消费掉这个滞留项、
    ///   改用新号段的下一个值，且池里不再有它。这是「入池之后才变脏」的罕见路径，代价是
    ///   放弃一个编号；入池路径已保证「入池那一刻它是空的」，所以它不会退化成常态。
    async fn auto_dock_discards_a_pooled_dock_that_became_unusable_() {
        let registry = ChannelRegistry_::new_(BasicOpts::default(), SingleConnAllocCfg::default());

        let d0 = registry.bind_any_dock_t_().await.expect("自动分配应当成功");
        registry.unbind_dock_t_(d0).await;
        registry
            .bind_dock_t_(d0)
            .await
            .expect("归还后的 dock 应当可以被调用方显式绑定");

        let allocated = registry.bind_any_dock_t_().await.expect("自动分配应当成功");
        assert_eq!(
            allocated,
            Dock::new(K_FIRST_AUTO_DOCK + 1u32),
            "应当消费掉已被显式占用的滞留项，改用新号段的下一个值"
        );
        registry.with_t_(|inner| {
            assert!(
                inner.reusable_docks_.iter().all(|pooled| *pooled != d0),
                "变脏的池项应当在出队那一刻被消费掉：{d0:?}"
            );
        });
        assert_index_consistent_(&registry);
    }
    multi_art_test_!(auto_dock_discards_a_pooled_dock_that_became_unusable_);

    /// 测试**欠着的归还**：解绑时不空的 dock 不进池，等它真空了才补进池。
    ///
    /// - 手段：宽限期取 0（墓碑在下一次访问即到期）；自动分配 `d`，在 `(d, r)` 上登记后
    ///   释放（留下墓碑），再解绑 `d`——解绑那一刻它不空，于是只记「欠一次归还」；随后
    ///   查询一次宽限态触发到期回收，再自动分配一次。
    /// - 判断：解绑后池里**没有** `d`（它此刻发不出去，不该占着池被反复空扫），但带
    ///   「欠归还」标记；墓碑回收后 `d` 被补进池，并被下一次自动分配复用——既不垃圾化
    ///   也不泄漏编号。
    async fn auto_dock_defers_return_until_the_dock_is_free_() {
        let registry = ChannelRegistry_::new_(opts_zero_grace_(), SingleConnAllocCfg::default());
        let remote = Dock::new(9u32);

        let d = registry.bind_any_dock_t_().await.expect("自动分配应当成功");
        registry
            .reserve_channel_t_(d, remote)
            .await
            .expect("登记应当成功");
        registry.release_channel_t_(d, remote).await;
        registry.unbind_dock_t_(d).await;

        registry.with_t_(|inner| {
            assert!(
                inner.reusable_docks_.iter().all(|pooled| *pooled != d),
                "解绑时不空的 dock 不该进池（否则池会堆积此刻发不出去的项）：{d:?}"
            );
            assert!(
                inner.docks_.get(d).is_some_and(|(_, ctx)| ctx.pending_return_),
                "它应当被记为「欠一次归还」"
            );
        });
        assert_index_consistent_(&registry);

        // 墓碑到期回收。同一时刻兑现欠着的归还，把它补进池。
        assert!(!registry.is_wait_close_t_(d, remote).await);
        registry.with_t_(|inner| {
            assert!(
                inner.reusable_docks_.iter().any(|pooled| *pooled == d),
                "变空之后它应当被补进池：{d:?}"
            );
            assert!(
                !inner.docks_.get(d).is_some_and(|(_, ctx)| ctx.pending_return_),
                "兑现之后不该再有欠归还标记"
            );
        });

        let again = registry.bind_any_dock_t_().await.expect("自动分配应当成功");
        assert_eq!(again, d, "欠着的归还应当在它变空之后兑现，编号不该泄漏");
        assert_index_consistent_(&registry);
    }
    multi_art_test_!(auto_dock_defers_return_until_the_dock_is_free_);

    /// 测试自动分配**避开拆流宽限期**：刚拆流的 dock 归还后不得被立刻当成空闲端口复用。
    ///
    /// - 手段：协商宽限期 60 秒；自动分配 `d`，在 `(d, r)` 上登记后释放（该 dock 对进入
    ///   宽限态），解绑 `d`（回到复用池），再自动分配一次，并在拿到的 dock 上重新登记
    ///   同一个 `(?, r)`。
    /// - 判断：第二次分配**不得**给出 `d`（它在宽限期内不是空闲端口），且新 dock 上登记
    ///   `(?, r)` 必须成功——若复用池只看 `bound_`，这里会拿回 `d` 并吃
    ///   `ReserveErr_::WaitClose`。
    async fn auto_dock_avoids_a_dock_still_in_wait_close_() {
        let opts = BasicOpts {
            max_channel_wait_close: Duration::from_secs(60u64),
            ..BasicOpts::default()
        };
        let registry = ChannelRegistry_::new_(opts, SingleConnAllocCfg::default());
        let remote = Dock::new(9u32);

        let d = registry.bind_any_dock_t_().await.expect("自动分配应当成功");
        registry
            .reserve_channel_t_(d, remote)
            .await
            .expect("登记应当成功");
        registry.release_channel_t_(d, remote).await;
        assert!(
            registry.is_wait_close_t_(d, remote).await,
            "拆流后该 dock 对应当处于宽限态"
        );
        registry.unbind_dock_t_(d).await;

        let next = registry.bind_any_dock_t_().await.expect("再次分配应当成功");
        assert_ne!(next, d, "仍在拆流宽限期内的 dock 不是空闲端口，不得被复用");
        assert!(
            registry.reserve_channel_t_(next, remote).await.is_ok(),
            "新分配出来的 dock 应当可以立刻在同一个 remote 上建流"
        );
        assert_index_consistent_(&registry);
    }
    multi_art_test_!(auto_dock_avoids_a_dock_still_in_wait_close_);

    /// 测试自动分配**跳过**被显式绑定的候选，且显式绑定的 dock 解绑后**不进**复用池。
    ///
    /// - 手段：先显式绑定候选起点 `K_FIRST_AUTO_DOCK`，再自动分配一次；随后解绑它，
    ///   再自动分配一次。
    /// - 判断：第一次自动分配得到起点 `+1`（跳过被占的起点）；解绑后第二次自动分配
    ///   得到起点 `+2`——复用池只收自动分配自己发出的 dock，调用方显式绑定的值由
    ///   调用方管理，不由自动分配回收。
    async fn auto_dock_skips_explicitly_bound_docks_() {
        let registry = ChannelRegistry_::new_(BasicOpts::default(), SingleConnAllocCfg::default());
        let occupied = Dock::new(K_FIRST_AUTO_DOCK);
        registry
            .bind_dock_t_(occupied)
            .await
            .expect("显式绑定应当成功");

        let allocated = registry
            .bind_any_dock_t_()
            .await
            .expect("自动分配应当成功");
        assert_eq!(
            allocated,
            Dock::new(K_FIRST_AUTO_DOCK + 1u32),
            "自动分配必须跳过被显式占住的候选"
        );

        registry.unbind_dock_t_(occupied).await;
        let next = registry
            .bind_any_dock_t_()
            .await
            .expect("再分配应当成功");
        assert_eq!(
            next,
            Dock::new(K_FIRST_AUTO_DOCK + 2u32),
            "调用方显式绑定的 dock 解绑后不应进入复用池"
        );
        assert_index_consistent_(&registry);
    }
    multi_art_test_!(auto_dock_skips_explicitly_bound_docks_);

    /// 测试低号段不参与自动分配，即便它曾被绑定并释放。
    ///
    /// - 手段：显式绑定并解绑 `7`（低于候选起点），随后自动分配。
    /// - 判断：自动分配给出候选起点，而不是 `7`——`0..1024` 是留给调用方显式指定的
    ///   区间（仿 UNIX 特权端口约定）。
    async fn auto_dock_never_takes_low_docks_() {
        let registry = ChannelRegistry_::new_(BasicOpts::default(), SingleConnAllocCfg::default());
        let low = Dock::new(7u32);
        registry.bind_dock_t_(low).await.expect("显式绑定应当成功");
        registry.unbind_dock_t_(low).await;

        let allocated = registry
            .bind_any_dock_t_()
            .await
            .expect("自动分配应当成功");
        assert_eq!(
            allocated,
            Dock::new(K_FIRST_AUTO_DOCK),
            "自动分配不得使用低号段"
        );
        assert_index_consistent_(&registry);
    }
    multi_art_test_!(auto_dock_never_takes_low_docks_);

    /// 测试候选范围用尽时自动分配按「绑定失败」拒绝，但复用池仍能继续服务。
    ///
    /// - 手段：先正常自动分配一个 `d0`（它带着「由自动分配发出」的标记，归还时会进
    ///   复用池）；再把 `next_fresh_dock_`（新号段游标）直接推到 `wildcard` 来构造
    ///   「新号段已用尽」——真去绑 2^32 次当然不可能；此时断言分配失败，随后归还 `d0`
    ///   并再分配一次。
    /// - 判断：新号段用尽且复用池为空时报 `ReserveErr_::DockInUse`；一旦 `d0` 回到
    ///   复用池，自动分配又能成功，且拿到的正是它。
    async fn auto_dock_reports_in_use_when_exhausted_() {
        let registry = ChannelRegistry_::new_(BasicOpts::default(), SingleConnAllocCfg::default());
        let d0 = registry
            .bind_any_dock_t_()
            .await
            .expect("首次自动分配应当成功");
        registry.with_write_t_(|inner| {
            inner.next_fresh_dock_ = Dock::wildcard();
        });

        let err = registry
            .bind_any_dock_t_()
            .await
            .expect_err("新号段用尽且复用池为空时，自动分配必须失败");
        assert!(
            matches!(err, ReserveErr_::DockInUse),
            "候选耗尽应当报 DockInUse，实际为 {err:?}"
        );

        registry.unbind_dock_t_(d0).await;
        let allocated = registry
            .bind_any_dock_t_()
            .await
            .expect("有复用池时自动分配应当成功");
        assert_eq!(allocated, d0, "耗尽后应当靠复用池继续服务");
        assert_index_consistent_(&registry);
    }
    multi_art_test_!(auto_dock_reports_in_use_when_exhausted_);
    /// 用一次「空 waker」poll 监听者的通知槽：返回它是否已就绪（顺带消费掉持久位）。
    ///
    /// 内联槽只有「登记 → 复检」两态，没有 `flume` 那样的 `try_recv`，因此测试里用
    /// 一次 `poll_wait_` 表达「现在有没有待处理的通知」。
    fn lsn_pending_(rec: &LsnOwner_<OwnerAlloc_>) -> bool {
        let mut cx = core::task::Context::from_waker(core::task::Waker::noop());
        rec.poll_wait_(&mut cx).is_ready()
    }

    /// 测试入向等待者只被唤醒一次，且唤醒发生在取出之后。
    /// - 手段：先在 dock 4 上登记 listener 身份，随后连续三次调用 `notify_inbound_`，
    ///   每次都用一次空 waker poll 通知槽。
    /// - 判断：第一次 poll 就绪（通知到达）；重复通知合并成一次，第二次 poll 不就绪
    ///   （持久位已被消费，不堆积）。
        async fn notify_inbound_wakes_registered_listener_once() {
        let registry = ChannelRegistry_::new_(BasicOpts::default(), SingleConnAllocCfg::default());
        let rx = registry
            .reserve_listener_with_t_(Dock::new(4u32))
            .await
            .expect("登记 listener 应当成功");

        registry.notify_inbound_t_(Dock::new(4u32))
            .await;
        assert!(lsn_pending_(&rx), "入向事件应当通知 listener");

        // 持久位：未被取走时重复通知合并成一次，至多留一条待处理通知。
        registry.notify_inbound_t_(Dock::new(4u32))
            .await;
        registry.notify_inbound_t_(Dock::new(4u32))
            .await;
        assert!(lsn_pending_(&rx), "仍能取到一条通知");
        assert!(!lsn_pending_(&rx), "持久位：不应堆积多条通知");
    }
    multi_art_test_!(notify_inbound_wakes_registered_listener_once);
    /// 测试同一 dock 对上的第二条并发子流被拒（dock 对即身份）。
    /// - 手段：在 `(1,9)` 上登记一次后重复登记；释放后再登记。
    /// - 判断：重复登记报 `ReserveErr_::Duplicate`；宽限期为 0 时释放后可重新登记。
        async fn duplicate_dock_pair_is_rejected() {
        let registry = ChannelRegistry_::new_(opts_zero_grace_(), SingleConnAllocCfg::default());
        assert!(registry.reserve_channel_t_(Dock::new(1u32), Dock::new(9u32))
            .await.is_ok());
        assert_eq!(
            registry.total_channels_t_()
            .await,
            1usize,
            "重复登记不应计入第二条"
        );

        let err = registry
            .reserve_channel_t_(Dock::new(1u32), Dock::new(9u32))
            .await
            .unwrap_err();
        assert!(matches!(err, ReserveErr_::Duplicate));
        assert_eq!(registry.total_channels_t_()
            .await, 1usize);

        registry.release_channel_t_(Dock::new(1u32), Dock::new(9u32))
            .await;
        assert!(
            registry.reserve_channel_t_(Dock::new(1u32), Dock::new(9u32))
            .await.is_ok(),
            "宽限期到期后同一 dock 对应当可以重新登记"
        );
        assert_index_consistent_(&registry);
    }
    multi_art_test_!(duplicate_dock_pair_is_rejected);
    /// 测试拆流后键进入宽限态：既保护复用，又为在途帧提供识别依据。
    /// - 手段：登记 `(1,9)` 后释放；查 `is_wait_close_`、尝试重新登记同一 dock 对、
    ///   并登记一个不同 remote 的兄弟子流。
    /// - 判断：释放后 `is_wait_close_` 为真且重新登记报 `ReserveErr_::WaitClose`；
    ///   不同 remote 不受影响（宽限是 dock 对级而非 dock 级）。
        async fn released_pair_enters_wait_close_and_blocks_reuse() {
        let opts = BasicOpts {
            max_channel_wait_close: Duration::from_secs(60u64),
            ..BasicOpts::default()
        };
        let registry = ChannelRegistry_::new_(opts, SingleConnAllocCfg::default());

        assert!(registry.reserve_channel_t_(Dock::new(1u32), Dock::new(9u32))
            .await.is_ok());
        registry.release_channel_t_(Dock::new(1u32), Dock::new(9u32))
            .await;

        assert!(
            registry.is_wait_close_t_(Dock::new(1u32), Dock::new(9u32))
            .await,
            "刚释放的 dock 对应当处于宽限态"
        );
        assert!(
            matches!(
                registry
                    .reserve_channel_t_(Dock::new(1u32), Dock::new(9u32))
            .await
                    .unwrap_err(),
                ReserveErr_::WaitClose
            ),
            "宽限期内不得复用同一 dock 对"
        );
        assert!(
            registry.reserve_channel_t_(Dock::new(1u32), Dock::new(10u32))
            .await.is_ok(),
            "宽限是 dock 对级：同一 local 上的其它 remote 不受影响"
        );
        assert!(
            !registry.is_wait_close_t_(Dock::new(1u32), Dock::new(10u32))
            .await,
            "活跃子流不是宽限态"
        );
        assert_index_consistent_(&registry);
    }
    multi_art_test_!(released_pair_enters_wait_close_and_blocks_reuse);
    /// 造一个用缺省协商结果的注册表（计时扫描的阈值由调用方显式给出，与它无关）。
    fn make_scan_registry_() -> ChannelRegistry_<SingleConnAllocCfg> {
        ChannelRegistry_::new_(BasicOpts::default(), SingleConnAllocCfg::default())
    }

    /// 扫描一次计时循环，返回结果（封装 `timer_scan_t_` 的样板）。
    async fn scan_(
        registry: &ChannelRegistry_<SingleConnAllocCfg>,
        now_millis: u64,
        pulse_millis: u64,
        timeout_millis: u64,
    ) -> (usize, u64, bool, [TimerAction_; 4usize]) {
        let mut actions = [TimerAction_::Idle; 4usize];
        let scan = registry
            .timer_scan_t_(now_millis, pulse_millis, timeout_millis, &mut actions)
            .await;
        (scan.actions_(), scan.next_millis_(), scan.is_full_(), actions)
    }

    /// 测试计时扫描按「保活阈值 → 存活到顶」两级推进，且每级只产出一次动作。
    ///
    /// 本条验的是**已经裁决完毕**的子流：到点走「拆流」（`Abort`）。未裁决的建流到点
    /// 走的是另一条路（`RejectEstablish`），由下一个用例单独钉住。
    ///
    /// - 手段：登记一条子流（登记即打点 0 ms）并把它标成「建流已裁决」，以
    ///   `pulse = 500`、`timeout = 1000` 依次在 `now = 0 / 499 / 500 / 999 / 1000 /
    ///   5000` 扫描，每次记录动作条数与下一次期限。
    /// - 判断：`0` 与 `499` 无动作、期限指向 500；`500` 恰好一条 `Pulse`、期限落到
    ///   1000；`999` 无动作；`1000` 恰好一条 `Abort`；已中止之后不再参与扫描
    ///   （无动作、期限为 `u64::MAX`）。
    async fn timer_scan_walks_pulse_then_abort() {
        let registry = make_scan_registry_();
        let dock_a = Dock::new(1u32);
        let dock_b = Dock::new(9u32);
        assert!(
            registry.reserve_channel_t_(dock_a, dock_b).await.is_ok(),
            "登记子流应当成功"
        );
        // 标记「建流已裁决」：否则到点会走建流超时那条路（对端还在等裁决 ⇒ 回 REJECT）。
        let owner = registry
            .channel_owner_(dock_a, dock_b, NonCancellableToken::new())
            .await
            .expect("取状态句柄应当成功")
            .expect("刚登记的活跃子流应当有状态句柄");
        owner.set_establish_settled_();

        let (count, next, full, _) = scan_(&registry, 0u64, 500u64, 1000u64).await;
        assert_eq!(count, 0usize, "刚登记不该有动作");
        assert_eq!(next, 500u64, "下一个期限是保活阈值");
        assert!(!full);

        let (count, next, _, _) = scan_(&registry, 499u64, 500u64, 1000u64).await;
        assert_eq!(count, 0usize, "阈值前一毫秒不该发 PULSE");
        assert_eq!(next, 500u64);

        let (count, next, _, actions) = scan_(&registry, 500u64, 500u64, 1000u64).await;
        assert_eq!(count, 1usize, "到阈值应当发一条 PULSE");
        assert!(matches!(
            actions[0],
            TimerAction_::Pulse { local_dock, remote_dock, .. }
                if local_dock == dock_a && remote_dock == dock_b
        ));
        assert_eq!(next, 1000u64, "发过 PULSE 之后下一个期限是存活到顶");

        let (count, next, _, _) = scan_(&registry, 999u64, 500u64, 1000u64).await;
        assert_eq!(count, 0usize, "超时前一毫秒不该拆流");
        assert_eq!(next, 1000u64);
        assert!(
            !registry.is_wait_close_t_(dock_a, dock_b).await,
            "还没到超时，身份应当仍是活跃子流"
        );

        let (count, _, _, actions) = scan_(&registry, 1000u64, 500u64, 1000u64).await;
        assert_eq!(count, 1usize, "到达超时应当拆流");
        assert!(matches!(
            actions[0],
            TimerAction_::Abort { local_dock, remote_dock }
                if local_dock == dock_a && remote_dock == dock_b
        ));

        let (count, next, _, _) = scan_(&registry, 5000u64, 500u64, 1000u64).await;
        assert_eq!(count, 0usize, "已中止的子流不再参与扫描");
        assert_eq!(next, u64::MAX, "没有其它子流时没有需要等待的期限");
    }
    multi_art_test_!(timer_scan_walks_pulse_then_abort);

    /// 测试**建流尚未裁决**的子流到点走「拒绝建流」而不是「拆流」。
    ///
    /// 对端此刻正等裁决（发起方等 `ACCEPT` / `REJECT`，响应方的 `OPEN` 已到本端），
    /// 因此处置必须是「回 `REJECT` + 释放身份 + 留下原因」，而不是给一条还没有数据的
    /// 子流发 `FIN` / `RESET`。
    ///
    /// - 手段：登记一条子流后**不**置「建流已裁决」，在 `now = 1000`（`timeout = 1000`）
    ///   扫一次，再在 `now = 5000` 扫一次。
    /// - 判断：第一次恰好一条 `RejectEstablish`（指向该 dock 对）；第二次无动作——
    ///   `claim_abort_` 已经认领过，不重复投递。
    async fn timer_scan_rejects_unsettled_establish_on_timeout() {
        let registry = make_scan_registry_();
        let dock_a = Dock::new(1u32);
        let dock_b = Dock::new(9u32);
        assert!(
            registry.reserve_channel_t_(dock_a, dock_b).await.is_ok(),
            "登记子流应当成功"
        );

        let (count, _, _, actions) = scan_(&registry, 1000u64, 500u64, 1000u64).await;
        assert_eq!(count, 1usize, "未裁决的建流到点应当产出一条动作");
        assert!(matches!(
            actions[0],
            TimerAction_::RejectEstablish { local_dock, remote_dock }
                if local_dock == dock_a && remote_dock == dock_b
        ));

        let (count, next, _, _) = scan_(&registry, 5000u64, 500u64, 1000u64).await;
        assert_eq!(count, 0usize, "已经认领过的建流超时不应重复投递");
        assert_eq!(next, u64::MAX, "它已经退出扫描");
    }
    multi_art_test_!(timer_scan_rejects_unsettled_establish_on_timeout);

    /// 测试**收到对端 `PULSE` 不会让本端少发一条**——保活能收敛的关键。
    ///
    /// 若把「收到 `PULSE`」也算成本端的保活职责活动，两端会在同一时刻互相把对方的
    /// 职责时钟清零，于是**都不发** `PULSE`；而各自的存活时钟又从最后一次真实活动
    /// 起算，先停手的一侧必定先到 `max_channel_timeout` 被拆掉。
    ///
    /// - 手段：登记后先在 `now = 500` 扫出本端的第一条 `PULSE`；随后模拟对端也发了
    ///   一条（`touch_(500)`，只刷存活时钟），再在 `now = 750` 扫描。
    /// - 判断：`750` 处无动作，且下一个期限是 1000（本端的保活职责）而不是
    ///   1500（存活到顶）——说明 `touch_` 没有把职责时钟推后。
    async fn receiving_a_pulse_does_not_cancel_the_local_pulse_duty() {
        let registry = make_scan_registry_();
        let dock_a = Dock::new(2u32);
        let dock_b = Dock::new(7u32);
        let owner = registry
            .reserve_channel_t_(dock_a, dock_b)
            .await
            .expect("登记子流应当成功");

        let (count, next, _, _) = scan_(&registry, 500u64, 500u64, 1000u64).await;
        assert_eq!(count, 1usize, "到阈值应当发 PULSE");
        assert_eq!(next, 1000u64);

        // 对端也在保活：只刷新本端的存活时钟。
        owner.touch_(500u64);

        let (count, next, _, _) = scan_(&registry, 750u64, 500u64, 1000u64).await;
        assert_eq!(count, 0usize, "保活职责时钟在 500 刚推进过，此刻不该再发");
        assert_eq!(next, 1000u64, "下一个期限是本端的保活职责，而不是存活到顶");
        assert_eq!(owner.active_millis_(), 500u64, "收到的 PULSE 刷了存活时钟");
        assert_eq!(owner.data_millis_(), 500u64, "职责时钟由本端发 PULSE 推进");
    }
    multi_art_test_!(receiving_a_pulse_does_not_cancel_the_local_pulse_duty);

    /// 测试真实活动会同时推后两个时钟，且 `PULSE` 不会立刻重发。
    /// - 手段：`mark_data_(300)` 之后在 `now = 300 / 799 / 800` 扫描。
    /// - 判断：`300` 无动作且期限为 800（职责时钟 300 + 500）；`799` 无动作；
    ///   `800` 一条 `Pulse`。
    async fn data_activity_postpones_the_pulse_duty() {
        let registry = make_scan_registry_();
        let dock_a = Dock::new(3u32);
        let dock_b = Dock::new(8u32);
        let owner = registry
            .reserve_channel_t_(dock_a, dock_b)
            .await
            .expect("登记子流应当成功");

        owner.mark_data_(300u64);

        let (count, next, _, _) = scan_(&registry, 300u64, 500u64, 1000u64).await;
        assert_eq!(count, 0usize);
        assert_eq!(next, 800u64, "职责时钟被真实活动推到了 300");

        let (count, next, _, _) = scan_(&registry, 799u64, 500u64, 1000u64).await;
        assert_eq!(count, 0usize);
        assert_eq!(next, 800u64);

        let (count, _, _, actions) = scan_(&registry, 800u64, 500u64, 1000u64).await;
        assert_eq!(count, 1usize);
        assert!(matches!(actions[0], TimerAction_::Pulse { .. }));
    }
    multi_art_test_!(data_activity_postpones_the_pulse_duty);

    /// 测试动作批次写满时提前返回（`is_full_`），调用方据此立刻再扫一轮。
    /// - 手段：登记三条子流，`actions` 切片只给 1 格，在三条都到保活点时扫描。
    /// - 判断：本轮恰好 1 条动作且 `is_full_` 为真；随后再扫，仍能拿到动作（不丢）。
    async fn timer_scan_reports_a_full_action_batch() {
        let registry = make_scan_registry_();
        for remote in 10u32..13u32 {
            assert!(
                registry
                    .reserve_channel_t_(Dock::new(4u32), Dock::new(remote))
                    .await
                    .is_ok()
            );
        }

        // `now = 5` 已经越过保活阈值（职责时钟 0 + 1），三条子流同时到点。
        let mut actions = [TimerAction_::Idle; 1usize];
        let scan = registry
            .timer_scan_t_(5u64, 1u64, 10_000u64, &mut actions)
            .await;
        assert_eq!(scan.actions_(), 1usize, "切片只有一格，本轮至多一条动作");
        assert!(scan.is_full_(), "批次写满必须报告给调用方");

        let mut actions = [TimerAction_::Idle; 8usize];
        let scan = registry
            .timer_scan_t_(5u64, 1u64, 10_000u64, &mut actions)
            .await;
        assert!(
            scan.actions_() >= 1usize,
            "再扫一轮必须还能拿到剩下的动作（本轮 {} 条）",
            scan.actions_()
        );
    }
    multi_art_test_!(timer_scan_reports_a_full_action_batch);

    /// 测试监听器 / 电传端点 / 宽限态都**不**参与保活扫描。
    /// - 手段：登记一个 listener、一个 telegraph 与一条 channel，再把它释放成宽限态，
    ///   然后扫描。
    /// - 判断：扫描只对活跃 channel 产出动作（这里 timeout 极小 ⇒ 一条 `Abort`），
    ///   且不 panic、不把 listener / telegraph 当成子流。
    async fn timer_scan_ignores_non_channel_identities() {
        let registry = make_scan_registry_();
        assert!(registry.reserve_listener_t_(Dock::new(5u32)).await.is_ok());
        assert!(registry.reserve_telegraph_t_(Dock::new(6u32)).await.is_ok());
        assert!(
            registry
                .reserve_channel_t_(Dock::new(7u32), Dock::new(11u32))
                .await
                .is_ok()
        );
        registry
            .release_channel_t_(Dock::new(7u32), Dock::new(11u32))
            .await;

        let (count, _, _, _) = scan_(&registry, 10_000u64, 1u64, 10u64).await;
        assert_eq!(count, 0usize, "宽限态 / listener / telegraph 都不参与保活");
    }
    multi_art_test_!(timer_scan_ignores_non_channel_identities);

    /// 测试宽限期到期后宽限态被回收、键可复用。
    /// - 手段：用宽限期为 0 的配置登记并释放 `(1,9)`，随后查询一次触发回收，
    ///   再重新登记同一 dock 对。
    /// - 判断：回收后 `is_wait_close_` 为假，且重新登记成功。
        async fn wait_close_is_reaped_after_expiry() {
        let registry = ChannelRegistry_::new_(opts_zero_grace_(), SingleConnAllocCfg::default());
        assert!(registry.reserve_channel_t_(Dock::new(1u32), Dock::new(9u32))
            .await.is_ok());
        registry.release_channel_t_(Dock::new(1u32), Dock::new(9u32))
            .await;

        // 宽限期为 0 ⇒ `until_ <= now`，任何一次访问都会顺带回收它。
        assert!(
            !registry.is_wait_close_t_(Dock::new(1u32), Dock::new(9u32))
            .await,
            "已到期的宽限态应当被回收"
        );
        assert!(
            registry.reserve_channel_t_(Dock::new(1u32), Dock::new(9u32))
            .await.is_ok(),
            "回收后同一 dock 对应当可以复用"
        );
        assert_index_consistent_(&registry);
    }
    multi_art_test_!(wait_close_is_reaped_after_expiry);
    /// 测试入向请求的完整流转：登记 → 唤醒监听者 → 取走（HandedOut）→ 取回窗口通告。
    /// - 手段：先登记 dock 2 的 listener 身份；用 `reserve_inbound_` 登记 `(2,7)`
    ///   并带上对端窗口通告 `(0, 64)`；再依次调用 `has_pending_inbound_` /
    ///   `take_pending_inbound_` / `take_inbound_report_`。
    /// - 判断：登记时唤醒计数为 1；取走前 `has_pending_inbound_` 为真、取走后为假；
    ///   取回的通告与登记时给出的完全相同。
        async fn inbound_request_is_handed_out_with_report() {
        let registry = ChannelRegistry_::new_(BasicOpts::default(), SingleConnAllocCfg::default());
        let rx = registry
            .reserve_listener_with_t_(Dock::new(2u32))
            .await
            .expect("登记 listener 应当成功");

        let report = WindowReport::new(0u64, 64u32);
        assert!(
            registry
                .reserve_inbound_t_(Dock::new(2u32), Dock::new(7u32), report)
            .await
                .is_ok()
        );
        assert!(lsn_pending_(&rx), "登记入向请求应通知监听者");
        assert!(registry.has_pending_inbound_t_(Dock::new(2u32)));

        assert_eq!(
            registry
                .take_pending_inbound_t_(Dock::new(2u32))
                .await
                .map(|(dock, _state)| dock),
            Option::Some(Dock::new(7u32))
        );
        assert!(
            !registry.has_pending_inbound_t_(Dock::new(2u32)),
            "取走之后不应再报告有待决请求"
        );
        assert!(
            registry
                .take_pending_inbound_t_(Dock::new(2u32))
                .await
                .is_none()
        );

        assert_eq!(
            registry.take_inbound_report_t_(Dock::new(2u32), Dock::new(7u32))
            .await,
            Option::Some(report)
        );
    }
    multi_art_test_!(inbound_request_is_handed_out_with_report);
    /// 测试按 `local_dock` 的区间枚举只覆盖本 dock 的具体子流，且跳过哨兵行。
    ///
    /// - 手段：dock 2 上登记 listener 身份与 `(2,7)`、`(2,9)`、`(2,11)` 三条入向
    ///   请求，dock 3 上登记 `(3,7)`；随后在 dock 2 上 `take_pending_inbound_`，
    ///   并检查 `has_pending_inbound_` 对三个 dock 的回答。
    /// - 判断：dock 2 只取到本 dock 的具体子流（`remote_dock` 升序 → 先 7 后 9），
    ///   listener 身份不会被当成入向请求；dock 3 的请求不受影响。
        async fn per_local_range_covers_only_concrete_channels() {
        let registry = ChannelRegistry_::new_(BasicOpts::default(), SingleConnAllocCfg::default());
        let report = WindowReport::new(0u64, 64u32);
        assert!(registry.reserve_listener_t_(Dock::new(2u32))
            .await.is_ok());
        assert!(registry.reserve_listener_t_(Dock::new(3u32))
            .await.is_ok());

        assert!(registry.reserve_inbound_t_(Dock::new(2u32), Dock::new(9u32), report)
            .await.is_ok());
        assert!(registry.reserve_inbound_t_(Dock::new(2u32), Dock::new(7u32), report)
            .await.is_ok());
        assert!(registry.reserve_inbound_t_(Dock::new(2u32), Dock::new(11u32), report)
            .await.is_ok());
        assert!(registry.reserve_inbound_t_(Dock::new(3u32), Dock::new(7u32), report)
            .await.is_ok());

        assert!(registry.has_pending_inbound_t_(Dock::new(2u32)));
        assert!(registry.has_pending_inbound_t_(Dock::new(3u32)));
        // dock 1 只有 listener 身份，没有具体子流。
        assert!(registry.reserve_listener_t_(Dock::new(1u32))
            .await.is_ok());
        assert!(!registry.has_pending_inbound_t_(Dock::new(1u32)));

        assert_eq!(
            registry
                .take_pending_inbound_t_(Dock::new(2u32))
                .await
                .map(|(dock, _state)| dock),
            Option::Some(Dock::new(7u32)),
            "dock 2 上应当按 remote_dock 升序先取到 7"
        );
        assert_eq!(
            registry
                .take_pending_inbound_t_(Dock::new(2u32))
                .await
                .map(|(dock, _state)| dock),
            Option::Some(Dock::new(9u32))
        );
        assert_eq!(
            registry
                .take_pending_inbound_t_(Dock::new(3u32))
                .await
                .map(|(dock, _state)| dock),
            Option::Some(Dock::new(7u32)),
            "dock 3 自己的待决请求不应被 dock 2 的取走影响"
        );
        assert!(!registry.has_pending_inbound_t_(Dock::new(3u32)));
        assert_index_consistent_(&registry);
    }
    multi_art_test_!(per_local_range_covers_only_concrete_channels);
    /// 测试反向索引随活跃 channel 同步增删，且宽限态不入索引。
    ///
    /// - 手段：登记 `(1,9)`、`(2,9)`、`(1,10)`，逐次用
    ///   `for_each_local_of_remote_` 收集；随后释放 `(1,9)` 再收集一次。
    /// - 判断：`remote=9` 依次得到 `[1,2]`（升序）；`remote=10` 得到 `[1]`；
    ///   释放 `(1,9)` 后 `remote=9` 只剩 `[2]`（墓碑不入索引）；`remote=99` 为空。
        async fn remote_index_tracks_active_channels_only() {
        let registry = ChannelRegistry_::new_(BasicOpts::default(), SingleConnAllocCfg::default());

        assert!(registry.reserve_channel_t_(Dock::new(1u32), Dock::new(9u32))
            .await.is_ok());
        assert!(registry.reserve_channel_t_(Dock::new(2u32), Dock::new(9u32))
            .await.is_ok());
        assert!(registry.reserve_channel_t_(Dock::new(1u32), Dock::new(10u32))
            .await.is_ok());
        assert_index_consistent_(&registry);

        assert_eq!(
            collect_locals_(&registry, Dock::new(9u32)).await,
            vec![Dock::new(1u32), Dock::new(2u32)],
            "remote=9 应当按 local 升序给出两条关联"
        );
        assert_eq!(
            collect_locals_(&registry, Dock::new(10u32)).await,
            vec![Dock::new(1u32)]
        );
        assert!(collect_locals_(&registry, Dock::new(99u32)).await.is_empty());

        registry.release_channel_t_(Dock::new(1u32), Dock::new(9u32))
            .await;
        assert_eq!(
            collect_locals_(&registry, Dock::new(9u32)).await,
            vec![Dock::new(2u32)],
            "释放后反向索引必须同步摘除（墓碑不入索引）"
        );
        assert_index_consistent_(&registry);
    }
    multi_art_test_!(remote_index_tracks_active_channels_only);

    /// 测试连接级失败只保留首个原因，并取消两个循环的令牌。
        async fn failure_keeps_first_cause_and_cancels_loops() {
        use buffex::x_deps::abs_cancel::TrCancellationToken;

        let registry = ChannelRegistry_::new_(BasicOpts::default(), SingleConnAllocCfg::default());
        assert!(!registry.is_failed_t_()
            .await);
        let read_loop = registry.loop_token_(K_LOOP_DEMUX);
        let write_loop = registry.loop_token_(K_LOOP_MUX);
        assert!(
            !TrCancellationToken::is_cancelled(&read_loop)
                && !TrCancellationToken::is_cancelled(&write_loop)
        );

        registry.mark_failed_t_(&MuxError::PeerClosed)
            .await;
        assert!(registry.is_failed_t_()
            .await);
        assert_eq!(registry.failure_t_()
            .await, Option::Some(MuxError::PeerClosed));
        assert!(
            TrCancellationToken::is_cancelled(&read_loop)
                && TrCancellationToken::is_cancelled(&write_loop)
        );

        registry.mark_failed_t_(&MuxError::MalformedFrame)
            .await;
        assert_eq!(
            registry.failure_t_()
            .await,
            Option::Some(MuxError::PeerClosed),
            "首个失败原因应当保留"
        );
    }
    multi_art_test_!(failure_keeps_first_cause_and_cancels_loops);

    /// 用 [`ChannelRegistry_::for_each_local_of_remote_`] 收集某个 remote 的 local 集合。
    /// - 手段：传入一个把元素推进 `Vec` 的回调。
    /// - 判断：返回的 `Vec` 就是该 remote 关联的全部 local（按回调顺序）。
    async fn collect_locals_(registry: &ChannelRegistry_<SingleConnAllocCfg>, remote: Dock) -> Vec<Dock> {
        let mut out: Vec<Dock> = Vec::new();
        registry.for_each_local_of_remote_t_(remote, |local| out.push(local))
            .await;
        out
    }

    /// 测试 dock 条目在「无活跃子流、未绑定」时被回收，绑定期间保留。
    ///
    /// - 手段：在 dock 20 上登记并释放一条子流；在 dock 21 上绑定后登记并释放
    ///   一条子流。
    /// - 判断：dock 20 的条目消失（宽限墓碑不需要 dock 级簿记）；dock 21 因仍处
    ///   绑定态而保留，且再次绑定仍报 `DockInUse`。
        async fn empty_dock_entry_is_pruned_unless_bound() {
        let registry = ChannelRegistry_::new_(BasicOpts::default(), SingleConnAllocCfg::default());

        assert!(registry.reserve_channel_t_(Dock::new(20u32), Dock::new(1u32))
            .await.is_ok());
        registry.release_channel_t_(Dock::new(20u32), Dock::new(1u32))
            .await;
        registry.with_t_(|inner| {
            assert!(
                !inner.docks_.contains_key(Dock::new(20u32)),
                "无活跃子流、未绑定的 dock 条目应当被回收"
            );
        });

        assert!(registry.bind_dock_t_(Dock::new(21u32))
            .await.is_ok());
        assert!(registry.reserve_channel_t_(Dock::new(21u32), Dock::new(1u32))
            .await.is_ok());
        registry.release_channel_t_(Dock::new(21u32), Dock::new(1u32))
            .await;
        registry.with_t_(|inner| {
            assert!(
                inner.docks_.contains_key(Dock::new(21u32)),
                "绑定态是持久占用，条目不可被回收"
            );
        });
        assert!(matches!(
            registry.bind_dock_t_(Dock::new(21u32))
            .await.unwrap_err(),
            ReserveErr_::DockInUse
        ));
    }
    multi_art_test_!(empty_dock_entry_is_pruned_unless_bound);
    /// 测试状态句柄随身份登记一起建立，且按 dock 对查回的与 `reserve` 返回的是
    /// **同一个**共享节点。
    /// - 手段：`reserve_channel_` 拿到句柄，直接查 `channel_owner_`；再在一个句柄上
    ///   置去重位、看另一个句柄是否可见。
    /// - 判断：查回的句柄存在；两者共享同一份锁外去重位（改一处、另一处可见）。
        async fn owner_is_created_with_the_identity() {
        let registry = ChannelRegistry_::new_(BasicOpts::default(), SingleConnAllocCfg::default());
        let reserved = registry.reserve_channel_t_(Dock::new(3u32), Dock::new(8u32))
            .await
            .expect("登记身份应当成功");

        let found = registry
            .channel_owner_t_(Dock::new(3u32), Dock::new(8u32))
            .await
            .expect("状态随身份建立，应当能查到");
        assert!(reserved.mark_tx_queued_(), "首次置位应当是 fresh");
        assert!(
            !found.mark_tx_queued_(),
            "查回的应是同一个共享句柄（去重位在共享的原子字上）"
        );
        found.clear_tx_queued_();
        assert!(reserved.mark_tx_queued_(), "清位对同一份共享节点可见");
        assert_index_consistent_(&registry);
    }
    multi_art_test_!(owner_is_created_with_the_identity);

    /// 测试 outgoing message 分块编码原样读入调用方缓冲，且超长在**读内容之前**就被拒绝。
    /// - 手段：登记一条 channel，写入 `b"hello"`，用 64 字节缓冲读回分块编码；再写一次，
    ///   改用 2 字节缓冲读取。
    /// - 判断：第一次返回 `Some(9)` 且字节为 `00 05 hello 00 00`；第二次返回
    ///   `Err(ReadOutgoingErr_::TooLarge)`，不读取任何字节。
    ///
    /// Test goal: the framed outgoing message is copied verbatim into the caller's
    /// buffer, and an over-long frame is refused before reading any content.
    /// Method: reserve a channel, write `b"hello"`, read the framed bytes into a
    /// 64-byte buffer; write again and read into a 2-byte buffer.
    /// Assertion: the first read returns `Some(9)` with bytes `00 05 hello 00 00`; the
    /// second returns `Err(ReadOutgoingErr_::TooLarge)`.
    async fn read_outgoing_into_buffer_rejects_overlong() {
        let registry: ChannelRegistry_<SingleConnAllocCfg> =
            ChannelRegistry_::new_(BasicOpts::default(), SingleConnAllocCfg::default());
        let local = Dock::new(0x31u32);
        let remote = Dock::new(0x32u32);
        let (_owner, mut msg) = registry
            .reserve_channel_(
                local,
                remote,
                TEST_NOW_MILLIS_,
                64usize,
                NonCancellableToken::new(),
            )
            .await
            .expect("登记 channel 应当成功");

        msg.write_outgoing_(b"hello", 64usize)
            .expect("写 outgoing message 应当成功");
        let mut big = [0u8; 64usize];
        let read = registry
            .read_msg_outgoing_into_(local, remote, &mut big, NonCancellableToken::new())
            .await
            .expect("读 outgoing message 应当成功")
            .expect("应当有一条 message");
        assert_eq!(read, 9usize, "2 字节前缀 + 5 字节内容 + 2 字节终止块");
        assert_eq!(&big[..read], &[0u8, 5u8, b'h', b'e', b'l', b'l', b'o', 0u8, 0u8]);

        msg.write_outgoing_(b"hello", 64usize)
            .expect("再次写 outgoing message 应当成功");
        let mut small = [0u8; 2usize];
        assert!(matches!(
            registry
                .read_msg_outgoing_into_(local, remote, &mut small, NonCancellableToken::new())
                .await,
            Result::Err(ReadOutgoingErr_::TooLarge)
        ));
    }

    //-- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ----
    // Attach inbox 的等价语义（R17 删掉 13 个事件通道单测之后的补测）
    //
    // 两条 inbox 是 `mpmc_chan` 上的一层薄封装，但**循环依赖的是这里的语义**：
    // FIFO 交付、满时把元素原样带回、可取消的异步等待、关闭后仍能排空已入队项。
    // 这些用例直接钉住封装层的行为，不重复 `mpmc_chan` 自己的并发压力测试。
    //-- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ----

    /// 建一个测试用注册表；两条 attach inbox 都用默认容量 [`ATTACH_INBOX_CAP`]。
    fn test_registry_() -> ChannelRegistry_<SingleConnAllocCfg> {
        ChannelRegistry_::new_(BasicOpts::default(), SingleConnAllocCfg::default())
    }

    /// 从一条写侧 attach 里取出 `TgReady` 的 dock（其它变体视为用例失败）。
    fn tg_ready_dock_(attach: WriteAttach_<SingleConnAllocCfg>) -> Dock {
        match attach {
            WriteAttach_::TgReady { local_dock_ } => local_dock_,
            _ => panic!("本用例只投 TgReady 信号"),
        }
    }

    /// 测试目标：写侧 attach inbox 按**入队顺序**交付；满时 `try_push` 把元素**原样
    /// 带回**（不丢、不覆盖、不排队），腾出一格后立刻可以再入队。
    /// Test goal: the write-side attach inbox delivers in FIFO order and, when full,
    /// hands the pushed item back unchanged; one free slot makes the next push succeed.
    ///
    /// - 手段：投 3 条 `TgReady(dock)` 后逐条取出；再填满 `ATTACH_INBOX_CAP`，投第
    ///   `CAP+1` 条并检查返回的元素；取走一条后重投。
    ///   / How: push three `TgReady(dock)` markers and take them; fill the inbox, push
    ///   one more and inspect the returned item; take one and push again.
    /// - 判断：取出顺序与投入顺序一致；满时返回的正是本次投入的 dock；腾空后重投成功。
    ///   / What: take order equals push order; the full-inbox error carries the very
    ///   item that was pushed; the retry after one take succeeds.
    async fn write_inbox_is_fifo_and_hands_back_when_full_() {
        let registry = test_registry_();
        for value in [0x11u32, 0x12u32, 0x13u32] {
            assert!(
                registry
                    .try_push_write_attach_(WriteAttach_::new_tg_ready_(Dock::new(value)))
                    .is_ok(),
                "未满时应当入队成功"
            );
        }
        for value in [0x11u32, 0x12u32, 0x13u32] {
            let item = registry.take_write_attach_().expect("应当按序取到元素");
            assert_eq!(
                tg_ready_dock_(item),
                Dock::new(value),
                "inbox 必须按入队顺序交付"
            );
        }
        assert!(registry.take_write_attach_().is_none(), "取空之后应当为空");

        for _ in 0usize..ATTACH_INBOX_CAP {
            assert!(
                registry
                    .try_push_write_attach_(WriteAttach_::new_tg_ready_(Dock::new(0x21u32)))
                    .is_ok(),
                "填满 inbox 的过程中不应提前失败"
            );
        }
        let rejected = registry
            .try_push_write_attach_(WriteAttach_::new_tg_ready_(Dock::new(0x22u32)))
            .expect_err("满时 try_push 必须把元素带回");
        assert_eq!(
            tg_ready_dock_(rejected),
            Dock::new(0x22u32),
            "带回的必须是本次投入的元素"
        );
        assert!(
            registry.take_write_attach_().is_some(),
            "满时仍应能取走已入队项"
        );
        assert!(
            registry
                .try_push_write_attach_(WriteAttach_::new_tg_ready_(Dock::new(0x23u32)))
                .is_ok(),
            "腾出一格后应当可以再入队"
        );
    }
    multi_art_test_!(write_inbox_is_fifo_and_hands_back_when_full_);

    /// 测试目标：写侧 inbox 满时，异步投放会**等空位**（返回 `Pending`），空位出现后
    /// 完成；关闭 inbox 后拒绝新元素，但**已入队的元素仍可排空**。
    /// Test goal: when full, the async push parks (Pending) and completes once a slot
    /// frees; after close, new pushes are rejected while already-queued items drain.
    ///
    /// - 手段：填满 inbox；用一个 noop waker 手动 poll 异步投放（应 `Pending`）；
    ///   取走一条后再次 poll（应 `Ready(Ok)`）；关闭写侧 inbox 后检查拒绝与排空。
    ///   / How: fill the inbox; poll the async push manually with a noop waker (expect
    ///   Pending); take one and poll again (expect Ready(Ok)); close and check both
    ///   rejection and draining.
    /// - 判断：第一次 poll 为 `Pending`；第二次为 `Ready(Ok(()))`；关闭后 `try_push`
    ///   失败、`is_write_inbox_closed_` 为真，且排空计数等于关闭前的元素数。
    ///   / What: first poll Pending, second Ready(Ok(())); after close `try_push` fails,
    ///   `is_write_inbox_closed_` is true, and the drained count equals what was queued.
    async fn write_inbox_async_push_waits_and_close_drains_() {
        let registry = test_registry_();
        for _ in 0usize..ATTACH_INBOX_CAP {
            assert!(
                registry
                    .try_push_write_attach_(WriteAttach_::new_tg_ready_(Dock::new(0x31u32)))
                    .is_ok()
            );
        }
        let pending = WriteAttach_::new_tg_ready_(Dock::new(0x32u32));
        let pending_fut = registry.push_write_attach_async_(pending, NonCancellableToken::new());
        let mut push = core::pin::pin!(pending_fut);
        let waker = Waker::noop();
        let mut cx = Context::from_waker(waker);
        assert!(
            matches!(
                core::future::Future::poll(push.as_mut(), &mut cx),
                Poll::Pending
            ),
            "满时异步投放必须等待空位"
        );
        assert!(registry.take_write_attach_().is_some());
        assert!(
            matches!(
                core::future::Future::poll(push.as_mut(), &mut cx),
                Poll::Ready(Result::Ok(()))
            ),
            "腾出一格后异步投放应当完成"
        );

        // 此刻 inbox 又满了（取 1 补 1），关闭后仍应能排空这 `ATTACH_INBOX_CAP` 条。
        registry.close_write_inbox_();
        assert!(registry.is_write_inbox_closed_(), "关闭后应当报告已关闭");
        assert!(
            registry
                .try_push_write_attach_(WriteAttach_::new_tg_ready_(Dock::new(0x33u32)))
                .is_err(),
            "关闭后不得再入队"
        );
        let mut drained = 0usize;
        while registry.take_write_attach_().is_some() {
            drained += 1usize;
        }
        assert_eq!(drained, ATTACH_INBOX_CAP, "关闭前已入队的元素必须仍可排空");
        assert!(
            registry.take_write_attach_().is_none(),
            "排空之后应当一直为空"
        );
    }
    multi_art_test_!(write_inbox_async_push_waits_and_close_drains_);

    /// 测试目标：满时等待空位的异步投放必须**可取消**——取消后元素原样交回调用方
    /// （`PushErr_::Cancelled`），不会既没入队又丢失。
    /// Test goal: an async push parked on a full inbox is cancellable and hands the
    /// item back untouched (`PushErr_::Cancelled`).
    ///
    /// - 手段：填满 inbox；用 `CancelToken_` 起一次异步投放并 poll 到 `Pending`；
    ///   触发取消令牌后再次 poll。
    ///   / How: fill the inbox, start a push with a `CancelToken_` and poll to Pending,
    ///   cancel the token, then poll again.
    /// - 判断：结果为 `Err(PushErr_::Cancelled(item))`，且 `item` 正是本次投入的
    ///   `TgReady` dock。
    ///   / What: the result is `Err(PushErr_::Cancelled(item))` and `item` is exactly
    ///   the dock that was pushed.
    async fn write_inbox_async_push_is_cancellable_() {
        let registry = test_registry_();
        for _ in 0usize..ATTACH_INBOX_CAP {
            assert!(
                registry
                    .try_push_write_attach_(WriteAttach_::new_tg_ready_(Dock::new(0x41u32)))
                    .is_ok()
            );
        }
        let token = CancelToken_::new_(
            crate::connection::new_test_conn_static_::<SingleConnAllocCfg>(),
        );
        let pending = WriteAttach_::new_tg_ready_(Dock::new(0x42u32));
        let pending_fut = registry.push_write_attach_async_(pending, token.clone());
        let mut push = core::pin::pin!(pending_fut);
        let waker = Waker::noop();
        let mut cx = Context::from_waker(waker);
        assert!(
            matches!(
                core::future::Future::poll(push.as_mut(), &mut cx),
                Poll::Pending
            ),
            "满时异步投放必须等待空位"
        );
        token.cancel_();
        match core::future::Future::poll(push.as_mut(), &mut cx) {
            Poll::Ready(Result::Err(PushErr_::Cancelled(item))) => {
                assert_eq!(
                    tg_ready_dock_(item),
                    Dock::new(0x42u32),
                    "取消时必须把本次元素原样交回"
                );
            }
            _ => panic!("取消后异步投放应当返回 PushErr_::Cancelled"),
        }
    }
    multi_art_test_!(write_inbox_async_push_is_cancellable_);

    /// 测试目标：读侧 attach inbox 同样按 FIFO 交付；关闭后拒绝新元素、已入队项仍可
    /// 排空。
    /// Test goal: the read-side attach inbox is FIFO as well; after close it rejects
    /// new items while already-queued ones still drain.
    ///
    /// - 手段：先 `reserve_telegraph_` 拿两个端点身份、各配一条测试环的写端，作为两条
    ///   `ReadAttach_::Telegraph` 投进 inbox；按序取出后关闭读侧 inbox，再投一条。
    ///   / How: reserve two telegraph identities, pair each with a test-ring writer,
    ///   push two `ReadAttach_::Telegraph` items, take them in order, close the read
    ///   inbox, then push once more.
    /// - 判断：取出顺序与 `local_dock` 一致；关闭后 `try_push` 返回 `Err`，且
    ///   `is_read_inbox_closed_` 为真。
    ///   / What: take order matches `local_dock`; after close `try_push` returns `Err`
    ///   and `is_read_inbox_closed_` is true.
    async fn read_inbox_is_fifo_and_close_rejects_() {
        let registry = test_registry_();
        let first = Dock::new(0x51u32);
        let second = Dock::new(0x52u32);
        let (writer_a, _reader_a) =
            crate::connection::ring_::test_support_::make_test_channel_(1024usize);
        let (writer_b, _reader_b) =
            crate::connection::ring_::test_support_::make_test_channel_(1024usize);
        let owner_a = registry
            .reserve_telegraph_t_(first)
            .await
            .expect("登记 telegraph A 应当成功");
        let owner_b = registry
            .reserve_telegraph_t_(second)
            .await
            .expect("登记 telegraph B 应当成功");
        assert!(
            registry
                .try_push_read_attach_(ReadAttach_::new_tg_(first, owner_a, writer_a))
                .is_ok()
        );
        assert!(
            registry
                .try_push_read_attach_(ReadAttach_::new_tg_(second, owner_b, writer_b))
                .is_ok()
        );
        for expected in [first, second] {
            match registry.take_read_attach_() {
                Option::Some(ReadAttach_::Telegraph { local_dock_, .. }) => {
                    assert_eq!(local_dock_, expected, "读侧 inbox 必须按入队顺序交付")
                }
                Option::Some(_) => panic!("本用例只投 Telegraph 变体"),
                Option::None => panic!("应当按序取到元素"),
            }
        }
        assert!(registry.take_read_attach_().is_none(), "取空之后应当为空");

        registry.close_read_inbox_();
        assert!(registry.is_read_inbox_closed_(), "关闭后应当报告已关闭");
        let third = Dock::new(0x53u32);
        let (writer_c, _reader_c) =
            crate::connection::ring_::test_support_::make_test_channel_(1024usize);
        let owner_c = registry
            .reserve_telegraph_t_(third)
            .await
            .expect("登记 telegraph C 应当成功");
        assert!(
            registry
                .try_push_read_attach_(ReadAttach_::new_tg_(third, owner_c, writer_c))
                .is_err(),
            "关闭后不得再入队"
        );
    }
    multi_art_test_!(read_inbox_is_fifo_and_close_rejects_);

    multi_art_test_!(read_outgoing_into_buffer_rejects_overlong);

    /// 测试取本地表分配器不需要注册表锁。
    ///
    /// - 手段：建一个注册表，先用 `try_write` 占住注册表写锁，再在**持锁状态下**
    ///   同步调用 `local_table_alloc_` 并用返回的句柄分配一次。
    /// - 判断：调用立即返回（若它退回「取读锁」的异步访问器，这里会等待本测试自己
    ///   持有的写锁而挂起），且返回的句柄能在持锁状态下真的分配一次。
    ///
    /// Test that obtaining the local-table allocator takes no registry lock.
    /// - Means: build a registry, hold its write lock with `try_write`, then call
    ///   `local_table_alloc_` synchronously while the lock is held and allocate once.
    /// - Criteria: the call returns immediately (a lock-taking async accessor would
    ///   wait on the write lock this test holds), and the returned allocator works.
    #[test]
    fn local_table_alloc_takes_no_registry_lock_() {
        let registry: ChannelRegistry_<SingleConnAllocCfg> =
            ChannelRegistry_::new_(BasicOpts::default(), SingleConnAllocCfg::default());
        let mut session = registry.root_.inner_.acquire_session();
        let _guard = session.try_write().expect("测试独占注册表写锁");
        let mut probe = alloc::vec::Vec::new_in(registry.local_table_alloc_());
        probe.push(1u8);
        assert_eq!(probe.len(), 1usize);
    }
}
