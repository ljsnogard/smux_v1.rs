//! 每条身份的**共享节点**与它的类型化句柄：[`DockBinding_`]（节点）/
//! [`ChannelOwner_`]（channel 句柄）/ [`ChannelState_`]（节点内联的热状态）。
//!
//! 环半部**不在这里**：会话侧的两个半部在注册时**移交给对应的循环本地持有**，
//! 因此它们不会藏在共享实体的锁后面，循环可以自由在这些半部上 park / await。
//!
//! # 一个身份、一个节点、零内部堆分配
//!
//! 节点由**注册表在登记身份时**建立（`reserve_channel_` / `reserve_inbound_`），
//! 注册表的**表槽**持有它的句柄，两个循环的本地表与应用侧半部各持一份克隆。
//! 因此「身份在 ⇒ 状态在」，不再有一个可以被提前丢弃的、另行 `attach` 上来的 owner，
//! 也**没有**「状态节点」与「身份记录」两个可独立死亡的对象
//! （形状三，见 `dev-notes/identity-record-20261005-0648.md`）。
//!
//! 节点内部**零堆分配**：状态字是 `AtomicFlags`、两个窗口是「自旋锁 + 普通字段」、
//! 建流通知是内联的 [`NotifySlot_`]。分配器参数只出现在**句柄**上（`Shared<_, A>`
//! 要把分配器写进节点以便最后一个强引用归还内存）。
//!
//! # 取用路径零分支：构造时校验一次
//!
//! [`ChannelOwner_`] 是**类型化**句柄：字段私有、只能由 [`new_channel_owner_`] 从
//! `DockBinding_::Channel` 变体的节点建出（构造期校验一次），此后
//! [`Deref`](core::ops::Deref) 直接交出载荷引用——热路径（每次 `try_write`、每帧
//! 流控记账）**零分支、零 panic**。安全论证见该类型的文档与构造函数的 `SAFETY` 注释。
//!
//! # 状态字：一个 `AtomicFlags<usize>`
//!
//! 建流三步的进展、两个方向的收尾、关注意味、两个锁外去重位、安装位，全部打进
//! **一个** 原子字（bit 表见下）。好处有三：
//!
//! 1. 任何「多条件判定 + 置位」都能写成**一次 CAS**，天然原子。最典型的是
//!    [`ChannelState_::claim_release_`]：它把过去「先查 `is_done_` 再置 `released_`」
//!    两步合成一个比较交换，不需要锁就排除双放；
//! 2. `is_done_` 这类多条件读只需**一次载入**，不会读到半新半旧的位组合；
//! 3. 去重位仍是**锁外**：同步路径（`try_write` / `try_read`）没有 `await` 可用，
//!    CAS 是唯一不需要等待的表达。
//!
//! # 保活记账（活跃脏位 + 中止代码）
//!
//! 除状态字外，每条子流还有三个与保活有关的独立原子量，它们**不进**状态字，因为
//! 写入者不同、且都不参与「两个方向是否收尾」的 CAS 判据：
//!
//! | 字段 | 谁写 | 语义 |
//! | --- | --- | --- |
//! | `active_millis_` | 任何 `touch_` / `mark_data_` 调用点（热路径，每帧一次） | 最近一次活动（存活时钟） |
//! | `data_millis_` | 任何 `mark_data_` 调用点 + 计时循环发 `PULSE` 时 | 最近一次非保活活动（保活职责时钟） |
//! | `flags_` 的 bit 16-17 | **只有计时循环**（一次 CAS 认领） | 中止代码，见 [`AbortCode_`] |
//!
//! 两个时钟分开是**保活能否收敛**的前提：收到对端 `PULSE` 只刷新存活时钟，
//! 因此两端都会按自己的职责时钟继续发 `PULSE`（若合一，两端会互相把对方的保活
//! 「劝退」，先停手的那一侧必定被判空闲超时）。
//!
//! 这样切分的收益是热路径**不读时钟**：活动点只做一次原子置位，而「现在几点」由
//! 唯一持有时间语义的计时循环在扫描时打点（见 [`ChannelState_::touch_`]）。
//!
//! # 流控也是原子的
//!
//! [`FlowCtrl`]（收发双向窗口）的方法全部取 `&self`、字段全部是原子，因此对窗口的
//! 每一次记账都只是一次原子读改写；唯一需要打包的跨任务字段见
//! [`SendWindow`](crate::flow_ctrl::SendWindow) 的文档。

use core::{
    alloc::AllocatorClone,
    future::poll_fn,
    sync::atomic::{AtomicBool, AtomicU32, AtomicU64, AtomicUsize, Ordering},
    task::{Context, Poll},
};

use abs_cancel::TrCancellationToken;
use atomic_sync::x_deps::atomex;
use atomex::AtomicFlags;
use mm_ptr::Shared;

use crate::{
    connection::{
        Dock, MuxError, TrConnAllocCfg,
        mux_connection::ChannelRegistry_,
        sync_::NotifySlot_,
    },
    flow_ctrl::{Credit, FlowCtrl, FlowCtrlError, WindowReport},
    protocol_::ConnCloseReason,
    x_deps::abs_cancel,
};

//-- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ----
// 状态字的位定义
//-- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ----

/// 应用已丢弃发送半边（[`ChannelTx`](super::ChannelTx)）。
const APP_TX_CLOSED: usize = 1usize << 0usize;

/// 应用已丢弃接收半边（[`ChannelRx`](super::ChannelRx)）。
const APP_RX_CLOSED: usize = 1usize << 1usize;

/// 本端已发出 `CLOSE(FIN)`：不再发送数据（**且发送环已排空**，`FIN` 只在排空后发）。
const LOCAL_FIN_SENT: usize = 1usize << 2usize;

/// 复用循环判定「发送环已排空、可以发 `CLOSE(FIN)`」，等待 `main_loop` 组帧。
const TX_DRAINED: usize = 1usize << 19usize;

/// `main_loop` 已把 `CLOSE(FIN)` 写进公共 TX ring，等待复用循环在刷出后确认上线。
const FIN_ENQUEUED: usize = 1usize << 20usize;

/// `main_loop` 已把 `CLOSE(RESET)` 写进公共 TX ring，等待复用循环确认上线。
const RESET_ENQUEUED: usize = 1usize << 21usize;

/// 本端已发出 `CLOSE(RESET)`：不再接收数据。
const LOCAL_RESET_SENT: usize = 1usize << 3usize;

/// 对端已声明不再发送（收到 `CLOSE(FIN)`）。
const PEER_FIN: usize = 1usize << 4usize;

/// 对端已声明不再接收（收到 `CLOSE(RESET)`）。
const PEER_RESET: usize = 1usize << 5usize;

/// 注册表身份已认领释放（保证只释放一次）。
const RELEASED: usize = 1usize << 6usize;

/// 是否已收到对端的 `OPEN`（其中携带对端接收窗口）。
const PEER_OPENED: usize = 1usize << 7usize;

/// 窗口参数是否已安装（调用方在最终裁决给出环容量之后）。
const STATE_READY: usize = 1usize << 8usize;

/// 「发送环有数据」去重位（锁外，同步路径用）。
const TX_QUEUED: usize = 1usize << 9usize;

/// 「应用消费了接收数据」去重位（锁外，同步路径用）。
const RX_CONSUMED: usize = 1usize << 10usize;

/// 建流结果的位移与掩码（2 位）。
const ESTABLISH_OUTCOME_SHIFT: usize = 11usize;
const ESTABLISH_OUTCOME_MASK: usize = 0b11usize << ESTABLISH_OUTCOME_SHIFT;

/// 连接（优雅关闭）已经为这条子流认领过一次「排空 + 发 `FIN`」。
///
/// 它只用于**去重**：计时循环每轮扫描都会走到每条活跃子流，没有这一位就会重复
/// 投递收尾事件。认领成功后真正的动作仍由复用循环执行（见
/// [`ChannelState_::claim_graceful_fin_`]）。
const GRACEFUL_FIN_REQUESTED: usize = 1usize << 14usize;

/// 建流是否已**裁决完毕**（本端 `accept` / `reject` 收尾）。
///
/// 计时循环据此区分同一根存活时钟上的两类到点（见 `TimerAction_`）：
/// - **未裁决** ⇒ 建流超时：向对端发 `REJECT`、释放身份、把中止代码写进状态字；
/// - **已裁决** ⇒ 活跃子流空闲超时：`CLOSE(FIN)` + `CLOSE(RESET)` 拆流。
const ESTABLISH_SETTLED: usize = 1usize << 13usize;

/// 本端发出的 `CLOSE(RESET)` **已经写进传输**。
///
/// 与 [`LOCAL_RESET_SENT`] 的区别是「认领」与「完成」：后者只表示**由谁**去发那一条
/// 帧（去重用），置位时刻在帧写出**之前**；本位由写循环在 `control_close_via_`
/// 成功返回之后置位，因此它是
/// [`TrChannelRx::close_async`](abs_smux::chan::TrChannelRx::close_async) 的完成判据。
const LOCAL_RESET_FLUSHED: usize = 1usize << 15usize;

/// 本端已经发出过 `OPEN`（发起方在 `accept` 时发；响应方由 `inbound_` 区分）。
///
/// 它决定「未裁决就放弃」时该走哪条收尾：**没发过 `OPEN`** 只需撤销本地预留
/// （对端不知道这条子流）；**已发出 `OPEN`** 必须回 `REJECT`，否则对端会永远悬在
/// `wait_establish_` 上。
const LOCAL_OPEN_SENT: usize = 1usize << 22usize;

/// 应用已丢弃**尚未裁决**的 [`ChannelHandle`](super::ChannelHandle)（P4 的 Drop 位化）。
///
/// 只由 `ChannelHandle::Drop` 置位，不取锁；`main_loop` 在 `HINT_MAIN_RETIRED`
/// 时扫描 `bindings_`，按角色落实「撤销预留」或「回 `REJECT` + 拆流宽限」
/// （设计稿 §6.7）。
///
/// 与 [`RELEASED`] 分开：后者是**身份**已释放，本位只是「应用不要这次建流了」，
/// 身份还要由 `main_loop` 释放。
const HANDLE_RETIRED: usize = 1usize << 18usize;

/// 中止代码在位域里的位移与掩码（2 位，够 `AbortCode_` 的 3 个取值）。
///
/// 它原本是一个独立的 `AtomicU8`；中止代码只由计时循环认领、只被 `is_aborted_`
/// 读，因此并进同一个状态字，省掉每子流一个原子。
const ABORT_SHIFT: usize = 16usize;
const ABORT_MASK: usize = 0b11usize << ABORT_SHIFT;

/// 从状态字里取出中止代码。
fn abort_of_(value: usize) -> u8 {
    ((value & ABORT_MASK) >> ABORT_SHIFT) as u8
}

/// 测试某个位。
fn has_flag_(value: usize, flag: usize) -> bool {
    value & flag != 0usize
}

/// 发送方向是否已收尾：`FIN` 已发出（意味着发送环已排空），或对端宣告不再接收。
fn tx_done_of_(value: usize) -> bool {
    has_flag_(value, LOCAL_FIN_SENT) || has_flag_(value, PEER_RESET)
}

/// 接收方向是否已收尾：应用丢弃了接收半边，或对端宣告不再发送。
fn rx_done_of_(value: usize) -> bool {
    has_flag_(value, APP_RX_CLOSED) || has_flag_(value, PEER_FIN)
}

//-- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ----
// 建流
//-- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ----

/// 建流三步的进展（标志位在状态字里；[`ChannelState_`] 另持一个**零分配**的通知槽）。
///
/// 两侧状态机同形（见 `channel_handle` 模块文档）：主动方要等对端的
/// `OPEN`（拿到对端接收窗口）与 `ACCEPT` / `REJECT`；对应的两位在 [`ChannelState_`]
/// 的状态字里，收到相应帧时置位并 [`ChannelState_::notify_establish_`]。
///
/// # 通知用**内联槽**而不是通道
///
/// 等待方是 async 上下文（[`wait_establish_`]），因此需要一个能被唤醒的落点。
/// 早先用 `flume` 容量 1 通道（持久、无需 `cx`），但它**每条子流一次全局分配**
/// （`dev-notes/audit-heap-alloc-20261004-1122.md` §3.1 #7）。现在改用
/// [`NotifySlot_`]：一个原子位 + 一个 waker 槽，零堆分配；代价是等待方要手写
/// `poll`，因此「登记 → 复检」的协议写在 [`NotifySlot_`] 的类型文档里，并有用例钉住
/// （`sync_::tests_` 的三条 + 本文的 `establish_notification_is_persistent`）。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum EstablishOutcome_ {
    /// 对端回复 `ACCEPT`。
    Accepted,

    /// 对端回复 `REJECT`（理由载荷当前没有消费者，见 dev-notes §2.11）。
    Refused,
}

//-- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ----
// 共享状态节点
//-- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ----

/// 一条子流的**中止动作认领码**（保活判定用）。
///
/// 它只回答「谁负责执行中止这条子流的动作」（[`ChannelState_::claim_abort_`] 的 CAS
/// 首个生效），**不是**应用读到的原因——原因是 [`ChannelNotice`]，由认领成功的一方
/// 顺带发布。两者分开的理由（尤其是「连接级失败必须压过子流级原因」这条）见
/// [`ChannelNotice`]。
///
/// 目前有两种：**空闲超时**与**连接进入优雅关闭**。两者都由**计时循环**认领
/// （[`ChannelState_::claim_abort_`]）并通过 [`ChannelState_::abort_reason_`] 回传给
/// 应用侧的两个半部（[`ChannelTx::abort_reason`](super::ChannelTx::abort_reason)）。
///
/// 存成状态字里的两位而不是把 `MuxError` 塞进原子：`MuxError` 是普通的 `Copy` 枚举，
/// 没有稳定的整数表示，直接把它的位模式存下来会随编译选项变化。这里只存一个
/// **代码**，读出来时再映射成 [`MuxError`]。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum AbortCode_ {
    /// 空闲超时：`max_channel_timeout` 内既无数据、也无保活往来。
    IdleTimeout,

    /// **连接进入了优雅关闭**，而这条子流的建流还没裁决。
    ///
    /// 对端正等着裁决，连接却已经不打算再等了：立刻回一条 `REJECT` 把它放走、
    /// 释放本端身份（见 `ChannelRegistry_::timer_scan_` 的等待关闭分支）。它**不**用于
    /// 已经建好的子流——那些走的是「排空 + 发 `FIN`」那条正常收尾路径。
    Closing,
}

impl AbortCode_ {
    /// 「没有中止」的哨兵值。
    const NONE: u8 = 0u8;

    /// 空闲超时的代码值。
    const IDLE_TIMEOUT: u8 = 1u8;

    /// 连接关闭的代码值。
    const CLOSING: u8 = 2u8;

    /// 编码成原子字。
    fn as_u8_(self) -> u8 {
        match self {
            AbortCode_::IdleTimeout => AbortCode_::IDLE_TIMEOUT,
            AbortCode_::Closing => AbortCode_::CLOSING,
        }
    }
}

/// 一条子流的**不可忽略通知**：应用被唤醒之后第一件要查的东西。
///
/// # 它与 [`AbortCode_`] 为什么是两个原子字
///
/// `AbortCode_` 是**动作认领**：CAS 成功的那一方负责执行中止动作（回 `CLOSE`、置
/// `RELEASED` 位），因此必须「首个生效、永不改写」。
/// 而通知是**应用要读的结论**，它的规则不同——见 [`ChannelNotice::priority_`]：
/// 连接级失败必须**压过**此前记下的子流级原因（连接正式判死之前，往往已经发生过
/// 大面积子流级错误；应用需要的结论是「连接没了」，而不是某一条子流为什么先停）。
/// 把两件事挤进一个字，就会让「已认领的动作」被后到的通知改写；拆开之后各守一条规则。
///
/// # 只有「不可忽略」的事实才进这里
///
/// 对端 `FIN` / `RESET` 这类**协议上正常**的半关闭不进这个槽：它们由环的关闭态与帧面
/// 状态表达（`TrChannelHalf::is_tx_closed` / `is_rx_closed`）。进槽位的只有「应用从
/// 环的 `Closing` 里读不出区别、但必须知道」的原因。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ChannelNotice {
    /// **连接级失败牵连**：连接已经不可用，在册子流一同终结。
    ///
    /// 只带**类别**；具体原因（首个 `MuxError`）留在连接级，由子流经它持有的
    /// `MuxConnection` 读取（见 [`MuxConnection::failure`]）。
    ConnFailed(ConnCloseReason),

    /// 空闲超时：`max_channel_timeout` 内既无数据往来、也无保活应答。
    ///
    /// 与 [`MuxError::IdleTimeout`] 同义，**建流未裁决**那一档也走它（两者共用同一根
    /// 存活时钟与同一个错误值，处置不同而已）。
    IdleTimeout,

    /// **连接进入了优雅关闭**，而这条子流的建流还没裁决。
    ///
    /// 投影成 [`MuxError::Closed`]：应用此刻能做的与「连接已经关了」没有区别——这条
    /// 子流不会建成了。与 [`ChannelNotice::IdleTimeout`] **同档**（都是子流级原因，
    /// 谁先发生就记谁）。
    Closing,
}

impl ChannelNotice {
    /// 优先级：数值大的压过数值小的，槽位只允许**升级**。
    ///
    /// 顺序即裁决：连接级失败 > 空闲超时 / 连接关闭。加新变体时在这里给出它的档位。
    const fn priority_(self) -> u8 {
        match self {
            ChannelNotice::ConnFailed(_) => 2u8,
            ChannelNotice::IdleTimeout | ChannelNotice::Closing => 1u8,
        }
    }

    /// 投影成应用侧看到的那一个 [`MuxError`]。
    fn as_error_(self) -> MuxError {
        match self {
            ChannelNotice::ConnFailed(kind) => MuxError::ConnFailed(kind),
            ChannelNotice::IdleTimeout => MuxError::IdleTimeout,
            ChannelNotice::Closing => MuxError::Closed,
        }
    }
}

/// 「没有通知」的哨兵值（整个槽位字为 `0`）。
const K_NOTICE_NONE: u32 = 0u32;

/// 通知槽里优先级字段的位移（低位留给「种类 + 载荷」）。
const K_NOTICE_PRIO_SHIFT: u32 = 8u32;

/// 空闲超时的种类码。
const K_NOTICE_IDLE_TIMEOUT: u32 = 1u32;

/// 「连接进入优雅关闭」的种类码。
const K_NOTICE_CLOSING: u32 = 2u32;

/// 连接级失败的种类码（低 4 位放 [`ConnCloseReason`] 的编码）。
const K_NOTICE_CONN_FAILED: u32 = 0x10u32;

/// 通知槽低位里 [`ConnCloseReason`] 编码的掩码（低 4 位）。
const K_NOTICE_REASON_MASK: u32 = 0x0Fu32;

/// [`ConnCloseReason::Local`] 在通知槽里的编码。
const K_REASON_LOCAL: u32 = 1u32;

/// [`ConnCloseReason::PeerClosed`] 在通知槽里的编码。
const K_REASON_PEER_CLOSED: u32 = 2u32;

/// [`ConnCloseReason::Transport`] 在通知槽里的编码。
const K_REASON_TRANSPORT: u32 = 3u32;

/// [`ConnCloseReason::ProtocolError`] 在通知槽里的编码。
const K_REASON_PROTOCOL_ERROR: u32 = 4u32;

/// 把一条通知编码进槽位字：高 8 位优先级、低位种类与载荷。
///
/// `ConnCloseReason` 只有 4 个无字段变体，因此低 4 位就装得下——这也是 [`AtomicU32`]
/// 足够的原因（没有分配、没有锁、任何线程都能读）。
const fn encode_notice_(notice: ChannelNotice) -> u32 {
    let prio = (notice.priority_() as u32) << K_NOTICE_PRIO_SHIFT;
    match notice {
        ChannelNotice::IdleTimeout => prio | K_NOTICE_IDLE_TIMEOUT,
        ChannelNotice::Closing => prio | K_NOTICE_CLOSING,
        ChannelNotice::ConnFailed(kind) => prio | K_NOTICE_CONN_FAILED | encode_conn_reason_(kind),
    }
}

/// 槽位字的优先级。
const fn notice_prio_of_(raw: u32) -> u8 {
    (raw >> K_NOTICE_PRIO_SHIFT) as u8
}

/// 从槽位字解码；`0` 与未知组合都解码成 `None`。
const fn decode_notice_(raw: u32) -> Option<ChannelNotice> {
    if raw == K_NOTICE_NONE {
        return Option::None;
    }
    if raw & K_NOTICE_CONN_FAILED != 0u32 {
        return Option::Some(ChannelNotice::ConnFailed(decode_conn_reason_(
            raw & K_NOTICE_REASON_MASK,
        )));
    }
    if raw & K_NOTICE_IDLE_TIMEOUT != 0u32 {
        return Option::Some(ChannelNotice::IdleTimeout);
    }
    if raw & K_NOTICE_CLOSING != 0u32 {
        return Option::Some(ChannelNotice::Closing);
    }
    Option::None
}

/// [`ConnCloseReason`] 的锁外编码（只用于通知槽的低 4 位）。
const fn encode_conn_reason_(kind: ConnCloseReason) -> u32 {
    match kind {
        ConnCloseReason::Local => K_REASON_LOCAL,
        ConnCloseReason::PeerClosed => K_REASON_PEER_CLOSED,
        ConnCloseReason::Transport => K_REASON_TRANSPORT,
        ConnCloseReason::ProtocolError => K_REASON_PROTOCOL_ERROR,
    }
}

/// [`encode_conn_reason_`] 的逆；未知值按「协议错误」处理（防御，正常不会出现）。
const fn decode_conn_reason_(code: u32) -> ConnCloseReason {
    match code {
        K_REASON_LOCAL => ConnCloseReason::Local,
        K_REASON_PEER_CLOSED => ConnCloseReason::PeerClosed,
        K_REASON_TRANSPORT => ConnCloseReason::Transport,
        _ => ConnCloseReason::ProtocolError,
    }
}

/// 一条子流的共享状态。
///
/// 成员一律私有：读写循环在 `session_` 模块，只能经本模块的关联函数访问。
pub(crate) struct ChannelState_ {
    /// 全部布尔 / 枚举 / 去重位合成的一个原子字（bit 定义见模块文档）。
    flags_: AtomicFlags<usize>,

    /// 收发双向流控状态（内部字段也是原子）。
    flow_: FlowCtrl,

    /// 建流等待者的**零分配**内联通知槽（协议见 [`NotifySlot_`]）。
    establish_: NotifySlot_,

    /// **创建时刻**：该子流登记身份时的连接内毫秒。
    ///
    /// 与下面两个「活动时钟」不同：它们会被每次活动刷新，本字段**只写一次**，唯一的
    /// 读者是子流关闭时的寿命结算（[`crate::metrics::TrMetricsSink::on_channel_closed`]）。
    created_millis_: AtomicU64,

    /// **存活时钟**：最近一次收到任何一帧（**含**对端 `PULSE`）或本端写出一段
    /// 数据的连接内毫秒。`max_channel_timeout` 的判据是它。
    active_millis_: AtomicU64,

    /// **保活职责时钟**：最近一次**非保活**活动（数据 / 建流帧 / 窗口通告）的连接内
    /// 毫秒，也包含本端自己上一次发出 `PULSE` 的时刻。`PULSE` 的职责以它为准。
    ///
    /// 与 [`ChannelState_::active_millis_`] 分开是**保活能否收敛**的前提：
    /// **收到对端的 `PULSE` 只刷新存活时钟、不刷新本端的保活职责时钟**。若两者合一，
    /// 两端会在同一时刻互相把对方的空闲清零、于是**都不发** `PULSE`，而各自的存活
    /// 时钟又从「最后一次真实活动」起算——先停手的那一侧必定先到
    /// `max_channel_timeout` 并被拆掉（`tests/keepalive.rs` 的第一版正是这么失败的：
    /// 被判 `IdleTimeout` 的恰好是先发出 `PULSE` 的那一侧）。
    data_millis_: AtomicU64,

    /// **不可忽略通知**槽：`0` = 无，否则是 [`ChannelNotice`] 的编码。
    ///
    /// 与状态字里的中止代码（bit 16-17）分开的理由见 [`ChannelNotice`]；这里只补
    /// 两条实现上的理由：
    ///
    /// - **无锁、零分配**：应用可能在任意线程、甚至在非异步上下文里读它（`Closing`
    ///   也能从非阻塞接口拿到），而连接级失败路径可能在 `Drop` 的调用栈里写它；
    /// - **任何线程都写得进**：连接级失败由循环侧发布，不经过注册表锁（`mark_failed_`
    ///   虽然持锁，但发布本身只是原子 CAS）。
    notice_: AtomicU32,

    /// **发送方向的进展通知**：应用侧 `TrBuffFlush` 的等待者（`flush_async` /
    /// `close_async`）park 在它上面。
    ///
    /// 每一次改变「发送方向是否已收尾」的事实都经它唤醒等待者：发送环被写循环取空、
    /// `FIN` 上线、对端 `RESET`、空闲超时 / 连接级失败、身份释放。它只存**一个**
    /// waker——发送半边是**独占**的（`ChannelTx` 既非 `Clone`，等待又取 `&mut self`），
    /// 因此至多一个等待者，与 [`NotifySlot_`] 的前提一致。
    tx_progress_: NotifySlot_,

    /// **接收方向的进展通知**：`TrChannelRx::close_async` 的等待者 park 在它上面。
    ///
    /// 语义与 [`ChannelState_::tx_progress_`] 对称：本端 `RESET` 上线、对端 `FIN`、
    /// 连接级终局都会经它唤醒。接收半边同样独占。
    rx_progress_: NotifySlot_,
}

impl ChannelState_ {
    /// 建一个**尚未安装窗口**的共享状态（登记身份时调用）。
    ///
    /// 两个时钟都从 `0` 起，**必须**由登记路径立刻用「现在」打点一次
    /// （[`ChannelState_::mark_data_`]）：否则连接建立了很久之后才出现的子流会被算成
    /// 「自连接建立起就没动过」，第一条扫描就判它空闲超时。
    pub(crate) fn new_empty_() -> Self {
        ChannelState_ {
            flags_: AtomicFlags::new(core::sync::atomic::AtomicUsize::new(0usize)),
            flow_: FlowCtrl::new_empty_(),
            establish_: NotifySlot_::new_(),
            created_millis_: AtomicU64::new(0u64),
            active_millis_: AtomicU64::new(0u64),
            data_millis_: AtomicU64::new(0u64),
            notice_: AtomicU32::new(K_NOTICE_NONE),
            tx_progress_: NotifySlot_::new_(),
            rx_progress_: NotifySlot_::new_(),
        }
    }

    /// 安装窗口参数（调用方在最终裁决给出环容量之后调用一次）。
    ///
    /// 安装之前不会有任何帧或窗口访问：环半部的移交（`Attach`）本身就发生在安装
    /// 之后，而对端也不可能早于本端 `OPEN` 发数据。
    pub(crate) fn install_<P>(&self, policy: &P, ring_capacity: usize)
    where
        P: crate::flow_ctrl::TrFlowCtrlPolicy,
    {
        self.flow_.install_(policy, ring_capacity);
        let _ = self.flags_.try_spin_compare_exchange_weak(
            |value| !has_flag_(value, STATE_READY),
            |value| value | STATE_READY,
        );
    }

    /// 窗口参数是否已安装（诊断 / 断言用）。
    #[cfg(test)]
    pub(crate) fn is_state_ready_(&self) -> bool {
        has_flag_(self.flags_.value(), STATE_READY)
    }

    /// 收发双向流控状态（只读；其方法自带原子性）。
    pub(crate) fn flow_(&self) -> &FlowCtrl {
        &self.flow_
    }

    /// 记下「本子流**还活着**」：刷新**存活时钟**（`max_channel_timeout` 的判据）。
    ///
    /// 调用点是**收到的任何一帧**——包括对端的 `PULSE`：收到保活应答正是「对端还
    /// 活着」的直接证据。
    ///
    /// **本端发出的 `PULSE` 不算**：它是探测本身，若能刷新自己的存活时钟，对端已死
    /// 时本端也会一直给自己续命，空闲超时永远不会触发。
    ///
    /// # 为什么时刻由调用方传进来
    ///
    /// 活动发生在没有时钟的地方不合适——**但时刻必须就地记下**，不能像早先那样只
    /// 置一个脏位、等计时循环扫描时才打点：扫描是有周期的，一条在扫描间隙里到达的
    /// 建流帧会被记成「扫描那一刻才活动」，于是本端的 `PULSE` 职责被无谓地推迟一整个
    /// 保活周期，对端可能先一步判超时（`tests/keepalive.rs` 撞到的正是这个）。
    ///
    /// 调用方（解复用 / 复用循环）手上都有连接级时钟，每次活动读一次 `Instant::now()`
    /// 就够——它是一次 vDSO 读，与本循环每帧的解析 / 环操作相比可以忽略。
    pub(crate) fn touch_(&self, now_millis: u64) {
        self.active_millis_.store(now_millis, Ordering::Release);
    }

    /// 记下「本子流有过**非保活**活动」：同时刷新存活时钟与**保活职责时钟**。
    ///
    /// 调用点覆盖收发两个方向的真实流量：收到的数据 / `OPEN` / `ACCEPT` / `CLOSE` /
    /// 窗口通告，以及**本端成功写出的一段数据**。
    ///
    /// 为什么本端发送也算：纯下载方向的接收方可能长时间一个字节都不发（应用消费得
    /// 慢、窗口通告迟迟不触发），若只认「收到」，发送方会把一条**完全健康**的连接
    /// 判成空闲超时。两个方向对称之后，只要还有数据在动，两端都看得见活动。
    ///
    /// 与 [`ChannelState_::touch_`] 的差别只有一处，但那一处决定保活能否收敛：
    /// 收到对端的 `PULSE` 只走 `touch_`，**不**重置本端的保活职责时钟——否则两端会
    /// 互相把对方的保活「劝退」，谁都等不到对方的 `PULSE`。
    pub(crate) fn mark_data_(&self, now_millis: u64) {
        self.active_millis_.store(now_millis, Ordering::Release);
        self.data_millis_.store(now_millis, Ordering::Release);
    }

    /// 最近一次活动的连接内毫秒（存活时钟）。
    pub(crate) fn active_millis_(&self) -> u64 {
        self.active_millis_.load(Ordering::Acquire)
    }

    /// 记下**创建时刻**：登记身份时调用一次（与 [`ChannelState_::mark_data_`] 同处）。
    ///
    /// 单独一个字段、而不复用 `data_millis_`：后者会被后续每一次活动刷新，而寿命结算
    /// 要的是「最初那一笔」。
    pub(crate) fn set_created_millis_(&self, now_millis: u64) {
        self.created_millis_.store(now_millis, Ordering::Release);
    }

    /// 创建时刻（连接内毫秒）。
    pub(crate) fn created_millis_(&self) -> u64 {
        self.created_millis_.load(Ordering::Acquire)
    }

    /// 最近一次非保活活动的连接内毫秒（保活职责时钟）。
    pub(crate) fn data_millis_(&self) -> u64 {
        self.data_millis_.load(Ordering::Acquire)
    }

    /// 写入「上一次发出 `PULSE`」的时刻（**只有计时循环调用**）。
    ///
    /// 发出保活探测**不**刷新存活时钟（否则对端已死也永远不超时），但它必须推进
    /// **保活职责时钟**，否则下一轮扫描会立刻再发一条。
    pub(crate) fn set_data_millis_(&self, millis: u64) {
        self.data_millis_.store(millis, Ordering::Release);
    }

    /// 认领「中止这条子流」：第一次调用返回 `true`（此后 `is_aborted_` 恒为真）。
    ///
    /// 认领成功时**顺带发布**对应的不可忽略通知（[`ChannelNotice::IdleTimeout`]）：
    /// 「谁负责执行中止动作」与「应用读到什么原因」是两件事（见 [`ChannelNotice`]），
    /// 但**原因必须在动作之前就位**——应用可能在任何一次唤醒之后立刻读它。
    pub(crate) fn claim_abort_(&self, code: AbortCode_) -> bool {
        let claimed = self
            .flags_
            .try_spin_compare_exchange_weak(
                |value| abort_of_(value) == AbortCode_::NONE,
                |value| (value & !ABORT_MASK) | ((code.as_u8_() as usize) << ABORT_SHIFT),
            )
            .is_succ();
        if claimed {
            let notice = match code {
                AbortCode_::IdleTimeout => ChannelNotice::IdleTimeout,
                AbortCode_::Closing => ChannelNotice::Closing,
            };
            self.publish_notice_(notice);
        }
        claimed
    }

    /// 本子流是否已被中止（计时循环判定空闲超时后为真）。
    pub(crate) fn is_aborted_(&self) -> bool {
        abort_of_(self.flags_.value()) != AbortCode_::NONE
    }

    /// 发布一条**不可忽略通知**；规则是「只升级、不降级」，同优先级首个生效。
    ///
    /// 返回 `true` 表示本次调用改写了槽位。用优先级 CAS 表达两条判据（见
    /// [`ChannelNotice`]）：
    ///
    /// - **连接级失败压过子流级原因**：连接正式判死之前往往已经发生过大面积子流级
    ///   错误，应用需要知道的结论是「连接没了」，因此后到的 `ConnFailed` 会覆盖
    ///   先到的 `IdleTimeout`；
    /// - **反向永远不成立**：已经写进去的连接级结论不会被后来的子流级原因改写，
    ///   于是任何时刻读一次都拿到「至今为止最重的那个结论」。
    ///
    /// 本方法是**同步、无锁、零分配**的，任何线程、任何上下文（包括 `Drop`）都能调。
    pub(crate) fn publish_notice_(&self, notice: ChannelNotice) -> bool {
        let desire = encode_notice_(notice);
        let prio = notice_prio_of_(desire);
        let mut current = self.notice_.load(Ordering::Acquire);
        loop {
            // 槽位里已经是同级或更重的结论：不改写（同优先级首个生效）。
            if notice_prio_of_(current) >= prio {
                return false;
            }
            match self.notice_.compare_exchange_weak(
                current,
                desire,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Result::Ok(_) => return true,
                Result::Err(observed) => current = observed,
            }
        }
    }

    /// 当前的不可忽略通知（诊断 / 用例用）。
    #[cfg(test)]
    pub(crate) fn notice_(&self) -> Option<ChannelNotice> {
        decode_notice_(self.notice_.load(Ordering::Acquire))
    }

    /// 中止 / 终结原因（若有）：应用侧的两个半部经它区分「空闲超时」「连接级失败牵连」
    /// 与「对端正常关闭」。
    ///
    /// 投影自**通知槽**（而不是认领位）：连接级失败不认领中止动作（连接已经死了，
    /// 逐条回 `CLOSE` 没有意义），但它必须能被应用读到。
    pub(crate) fn abort_reason_(&self) -> Option<MuxError> {
        decode_notice_(self.notice_.load(Ordering::Acquire)).map(ChannelNotice::as_error_)
    }

    //-- ---- 建流位 ----

    /// 提示建流等待方「状态可能变了」；读循环在收到 `OPEN` / `ACCEPT` / `REJECT`
    /// 后调用（幂等、不阻塞、零分配）。
    pub(crate) fn notify_establish_(&self) {
        self.establish_.notify_();
    }

    /// 等建流状态变化：消费已到达的通知，或在槽里登记 waker 后返回
    /// [`Poll::Pending`]（等待方持有 `cx` 直接 poll）。
    ///
    /// 「登记 → 复检」由 [`NotifySlot_::poll_wait_`] 保证，因此调用方只要
    /// 「先查状态、再 poll」即可，不会丢唤醒。
    pub(crate) fn establish_poll_wait_(&self, cx: &mut Context<'_>) -> Poll<()> {
        self.establish_.poll_wait_(cx)
    }

    /// 记下「本端已完成建流裁决」（`accept` / `reject` 收尾时置位）。幂等。
    pub(crate) fn set_establish_settled_(&self) {
        let _ = self
            .flags_
            .try_spin_compare_exchange_weak(|_| true, |value| value | ESTABLISH_SETTLED);
    }

    /// 建流是否已裁决完毕（见 [`ESTABLISH_SETTLED`]）。
    pub(crate) fn establish_settled_(&self) -> bool {
        has_flag_(self.flags_.value(), ESTABLISH_SETTLED)
    }

    /// 记录「已收到对端 `OPEN`」。
    pub(crate) fn set_peer_opened_(&self) {
        let _ = self
            .flags_
            .try_spin_compare_exchange_weak(|_| true, |value| value | PEER_OPENED);
    }

    /// 是否已收到对端 `OPEN`。
    #[cfg(test)]
    pub(crate) fn peer_opened_(&self) -> bool {
        has_flag_(self.flags_.value(), PEER_OPENED)
    }

    /// 记录建流结果（`ACCEPT` / `REJECT`）。
    pub(crate) fn set_establish_outcome_(&self, outcome: EstablishOutcome_) {
        let bits = match outcome {
            EstablishOutcome_::Accepted => 1usize << ESTABLISH_OUTCOME_SHIFT,
            EstablishOutcome_::Refused => 2usize << ESTABLISH_OUTCOME_SHIFT,
        };
        let _ = self.flags_.try_spin_compare_exchange_weak(
            |_| true,
            |value| (value & !ESTABLISH_OUTCOME_MASK) | bits,
        );
    }

    /// 建流结果；`None` 表示仍在等待。
    pub(crate) fn establish_outcome_(&self) -> Option<EstablishOutcome_> {
        match (self.flags_.value() & ESTABLISH_OUTCOME_MASK) >> ESTABLISH_OUTCOME_SHIFT {
            1usize => Option::Some(EstablishOutcome_::Accepted),
            2usize => Option::Some(EstablishOutcome_::Refused),
            _ => Option::None,
        }
    }

    //-- ---- 收尾位 ----

    /// 记录「应用已丢弃发送半边」；返回**本次是否首次置位**。
    ///
    /// 返回值给应用侧半部做**幂等去重**：`drop` 与显式
    /// [`close`](abs_buff::TrBuffTryFlush::close) 都会走到这里，而「排空 + 发 `FIN`」
    /// 的收尾提示只需发一次——重复置位虽幂等，但会让写循环多做一轮扫描。
    pub(crate) fn set_app_tx_closed_(&self) -> bool {
        self.flags_
            .try_spin_compare_exchange_weak(
                |value| !has_flag_(value, APP_TX_CLOSED),
                |value| value | APP_TX_CLOSED,
            )
            .is_succ()
    }

    /// 应用是否已丢弃发送半边（写循环扫描收尾事实时用）。
    pub(crate) fn is_app_tx_closed_(&self) -> bool {
        has_flag_(self.flags_.value(), APP_TX_CLOSED)
    }

    /// 认领「连接（优雅关闭）请求这条子流**排空并收尾**」：首次调用返回 `true`。
    ///
    /// # 为什么需要它
    ///
    /// 计时循环每轮扫描都会遍历**全部**活跃子流，因此它会反复看到同一条子流——没有
    /// 这一位去重，每一轮都会为同一条子流重复投递一条收尾事件。CAS 认领保证「每条
    /// 子流至多投递一次」，于是投递量与子流数成正比、与扫描轮数无关。
    ///
    /// # 认领之后发生什么
    ///
    /// 调用方（计时循环）置上应用侧的 `APP_TX_CLOSED` 位并唤醒复用循环；那条路径与
    /// 应用自己 `drop(tx)` 完全同形——**排空发送环之后**才发 `CLOSE(FIN)`（`FIN` 绝不
    /// 越过未上网的数据，见 `channel_half` 模块文档的 `FIN` / `RESET` 一节）。
    /// 本方法只置位，**不**改 `APP_TX_CLOSED`：应用手里那份 `ChannelTx` 的行为由既有
    /// 路径决定（排空完成后消费端被关闭，写入随即报「发送方向已关闭」）。
    pub(crate) fn claim_graceful_fin_(&self) -> bool {
        self.flags_
            .try_spin_compare_exchange_weak(
                |value| !has_flag_(value, GRACEFUL_FIN_REQUESTED),
                |value| value | GRACEFUL_FIN_REQUESTED,
            )
            .is_succ()
    }

    /// 记录「应用已丢弃接收半边」；返回**本次是否首次置位**（去重理由同
    /// [`ChannelState_::set_app_tx_closed_`]）。
    pub(crate) fn set_app_rx_closed_(&self) -> bool {
        self.flags_
            .try_spin_compare_exchange_weak(
                |value| !has_flag_(value, APP_RX_CLOSED),
                |value| value | APP_RX_CLOSED,
            )
            .is_succ()
    }

    /// 应用是否已丢弃接收半边。
    ///
    /// 解复用循环在把数据写进接收环**之前**查它：应用已经不要这些字节了，写进一条
    /// 消费端已关闭的环只会把整条连接判成传输错误（`ProducerError::Closing`），因此
    /// 在途数据必须**静默丢弃**。
    pub(crate) fn is_app_rx_closed_(&self) -> bool {
        has_flag_(self.flags_.value(), APP_RX_CLOSED)
    }

    /// 标记「应用已丢弃尚未裁决的建流句柄」。
    ///
    /// 幂等：重复置位不产生额外语义；由 `ChannelHandle::Drop` 调用，**不取锁**。
    pub(crate) fn set_handle_retired_(&self) {
        let _ = self.flags_.try_spin_compare_exchange_weak(
            |value| !has_flag_(value, HANDLE_RETIRED),
            |value| value | HANDLE_RETIRED,
        );
    }

    /// 尚未裁决的建流句柄是否已被应用丢弃。
    ///
    /// `main_loop` 的 retired 扫描据此区分「这条身份还在、但应用已放弃」。
    pub(crate) fn is_handle_retired_(&self) -> bool {
        has_flag_(self.flags_.value(), HANDLE_RETIRED)
    }

    /// 记录「本端已经发出过 `OPEN`」（决定未裁决放弃时是否必须回 `REJECT`）。
    pub(crate) fn set_local_open_sent_(&self) {
        let _ = self
            .flags_
            .try_spin_compare_exchange_weak(|_| true, |value| value | LOCAL_OPEN_SENT);
    }

    /// 本端是否已经发出过 `OPEN`。
    pub(crate) fn is_local_open_sent_(&self) -> bool {
        has_flag_(self.flags_.value(), LOCAL_OPEN_SENT)
    }

    /// 记录「复用循环已判定发送环排空」；返回是否首次置位。
    pub(crate) fn set_tx_drained_(&self) -> bool {
        self.flags_
            .try_spin_compare_exchange_weak(
                |value| !has_flag_(value, TX_DRAINED),
                |value| value | TX_DRAINED,
            )
            .is_succ()
    }

    /// 发送环是否已排空、等待 `main_loop` 发 `CLOSE(FIN)`。
    pub(crate) fn is_tx_drained_(&self) -> bool {
        has_flag_(self.flags_.value(), TX_DRAINED)
    }

    /// 记录「`main_loop` 已把 `CLOSE(FIN)` 写进公共 TX ring」；返回是否首次置位。
    pub(crate) fn set_fin_enqueued_(&self) -> bool {
        self.flags_
            .try_spin_compare_exchange_weak(
                |value| !has_flag_(value, FIN_ENQUEUED),
                |value| value | FIN_ENQUEUED,
            )
            .is_succ()
    }

    /// `main_loop` 是否已把 `CLOSE(FIN)` 写进公共 TX ring。
    pub(crate) fn is_fin_enqueued_(&self) -> bool {
        has_flag_(self.flags_.value(), FIN_ENQUEUED)
    }

    /// 记录「本端已发出 `CLOSE(FIN)`」（调用方保证发送环已排空）。
    pub(crate) fn set_local_fin_sent_(&self) {
        let _ = self
            .flags_
            .try_spin_compare_exchange_weak(|_| true, |value| value | LOCAL_FIN_SENT);
    }

    /// 认领「发一条 `CLOSE(RESET)`」这件事：**第一次**调用返回 `true`。
    pub(crate) fn claim_local_reset_(&self) -> bool {
        self.flags_
            .try_spin_compare_exchange_weak(
                |value| !has_flag_(value, LOCAL_RESET_SENT),
                |value| value | LOCAL_RESET_SENT,
            )
            .is_succ()
    }

    /// 记录「对端已声明不再发送」（收到 `CLOSE(FIN)`）。
    pub(crate) fn set_peer_fin_(&self) {
        let _ = self
            .flags_
            .try_spin_compare_exchange_weak(|_| true, |value| value | PEER_FIN);
    }

    /// 记录「对端已声明不再接收」（收到 `CLOSE(RESET)`）。
    pub(crate) fn set_peer_reset_(&self) {
        let _ = self
            .flags_
            .try_spin_compare_exchange_weak(|_| true, |value| value | PEER_RESET);
    }

    /// 记录「main 已把 `CLOSE(RESET)` 写进公共 TX ring」；返回是否首次置位。
    pub(crate) fn set_reset_enqueued_(&self) -> bool {
        self.flags_
            .try_spin_compare_exchange_weak(
                |value| !has_flag_(value, RESET_ENQUEUED),
                |value| value | RESET_ENQUEUED,
            )
            .is_succ()
    }

    /// main 是否已把 `CLOSE(RESET)` 写进公共 TX ring。
    pub(crate) fn is_reset_enqueued_(&self) -> bool {
        has_flag_(self.flags_.value(), RESET_ENQUEUED)
    }

    /// 记录「本端发出的 `CLOSE(RESET)` 已上线」（写循环在写出成功后调用）。
    pub(crate) fn set_local_reset_flushed_(&self) {
        let _ = self
            .flags_
            .try_spin_compare_exchange_weak(|_| true, |value| value | LOCAL_RESET_FLUSHED);
    }

    //-- ---- 收尾位查询（应用侧等待判据） ----

    /// 本端 `CLOSE(FIN)` 是否已发出（意味着发送环当时已排空）。
    pub(crate) fn is_local_fin_sent_(&self) -> bool {
        has_flag_(self.flags_.value(), LOCAL_FIN_SENT)
    }

    /// 本端 `CLOSE(RESET)` 是否已**上线**（不只是认领了这次发送）。
    pub(crate) fn is_local_reset_flushed_(&self) -> bool {
        has_flag_(self.flags_.value(), LOCAL_RESET_FLUSHED)
    }

    /// 对端是否已声明不再发送（收到 `CLOSE(FIN)`）。
    pub(crate) fn is_peer_fin_(&self) -> bool {
        has_flag_(self.flags_.value(), PEER_FIN)
    }

    /// 对端是否已声明不再接收（收到 `CLOSE(RESET)`）。
    pub(crate) fn is_peer_reset_(&self) -> bool {
        has_flag_(self.flags_.value(), PEER_RESET)
    }

    //-- ---- 应用侧等待（`TrBuffFlush` / `TrChannelRx::close_async`） ----

    /// 报告「发送方向可能有进展」（排空 / `FIN` 上线 / 终局）。
    ///
    /// 幂等、不阻塞、零分配、任何线程可调：写循环在每一次改变发送方向收尾状态的事实
    /// 之后调用它，等待者醒来后**自行复检**（判据见应用侧半部的 `tx_*_ready_`）。
    pub(crate) fn notify_tx_progress_(&self) {
        self.tx_progress_.notify_();
    }

    /// 等发送方向的下一次进展；被通知后仍需复检条件（见 [`NotifySlot_::poll_wait_`]）。
    pub(crate) fn tx_progress_poll_wait_(&self, cx: &mut Context<'_>) -> Poll<()> {
        self.tx_progress_.poll_wait_(cx)
    }

    /// 报告「接收方向可能有进展」（本端 `RESET` 上线 / 对端 `FIN` / 终局）。
    pub(crate) fn notify_rx_progress_(&self) {
        self.rx_progress_.notify_();
    }

    /// 等接收方向的下一次进展；语义同 [`ChannelState_::tx_progress_poll_wait_`]。
    pub(crate) fn rx_progress_poll_wait_(&self, cx: &mut Context<'_>) -> Poll<()> {
        self.rx_progress_.poll_wait_(cx)
    }

    /// 报告「两个方向都可能有进展」：终局路径（连接级失败、身份释放、主动拆流）用它
    /// 一次叫醒两边的等待者，避免等待者因为「等错了方向」而永久挂起。
    pub(crate) fn notify_both_progress_(&self) {
        self.notify_tx_progress_();
        self.notify_rx_progress_();
    }

    /// 两个方向是否都已经在**协议层**收尾，可以释放注册表身份。
    ///
    /// - 发送方向 = `FIN` 已发出（`FIN` 只在发送环排空后发，因此这里已经蕴含
    ///   「承诺要送达的字节全部上线」）或对端宣告不再接收；
    /// - 接收方向 = 应用丢弃了接收半边，或对端宣告不再发送。
    ///
    /// **注意「应用丢弃发送半边」（`app_tx_closed_`）不在此列**：那只是「不再写」
    /// 的意图，环里可能还有没送出去的字节。把意图当完成正是旧实现的缺陷——注册表
    /// 身份会先于排空被释放（`dev-notes/outlook-concurrency…` §12 T1）。
    #[cfg(test)]
    pub(crate) fn is_done_(&self) -> bool {
        let value = self.flags_.value();
        tx_done_of_(value) && rx_done_of_(value)
    }

    /// 尝试认领「释放注册表身份」：**两个方向都收尾**且尚未认领过时返回 `true`。
    ///
    /// 判定与置位在**一次 CAS** 里完成，因此两个循环并发调用也只会有一个成功。
    pub(crate) fn claim_release_(&self) -> bool {
        self.flags_
            .try_spin_compare_exchange_weak(
                |value| tx_done_of_(value) && rx_done_of_(value) && !has_flag_(value, RELEASED),
                |value| value | RELEASED,
            )
            .is_succ()
    }

    /// 身份是否已经认领释放。
    ///
    /// 读循环按它摘掉本地读表并关闭接收环写端（释放提示只负责唤醒，事实是这个位）。
    pub(crate) fn is_released_(&self) -> bool {
        has_flag_(self.flags_.value(), RELEASED)
    }

    /// **强制**标记身份已释放（计时循环的空闲拆流路径专用）。
    ///
    /// 该路径直接调 `release_channel_` 把身份转成宽限态，不走 [`ChannelState_::claim_release_`]
    /// 的「两个方向都收尾」判据（空闲超时恰恰是应用没有收尾）。读循环仍需要
    /// `RELEASED` 这个事实来摘本地读表，因此这里补一次置位；之后任何
    /// `claim_release_` 都会因位已置而失败，不会重复释放。
    pub(crate) fn mark_released_(&self) {
        let _ = self.flags_.try_spin_compare_exchange_weak(
            |value| !has_flag_(value, RELEASED),
            |value| value | RELEASED,
        );
    }

    //-- ---- 锁外去重位 ----

    /// 「发送环可能有数据」去重位：**第一个**置位者返回 `true`。
    ///
    /// 同步路径（`try_write` / `write_async` 的入口）专用：不取锁、不等待。
    pub(crate) fn mark_tx_queued_(&self) -> bool {
        self.flags_
            .try_spin_compare_exchange_weak(
                |value| !has_flag_(value, TX_QUEUED),
                |value| value | TX_QUEUED,
            )
            .is_succ()
    }

    /// 写循环排空后清去重位（同步路径，不取锁）。
    pub(crate) fn clear_tx_queued_(&self) {
        let _ = self.flags_.try_spin_compare_exchange_weak(
            |value| has_flag_(value, TX_QUEUED),
            |value| value & !TX_QUEUED,
        );
    }

    /// 「应用可能消费了接收数据」去重位：**第一个**置位者返回 `true`。
    ///
    /// 同步路径（`try_read` / `read_async` 的入口）专用：不取锁、不等待。
    pub(crate) fn mark_rx_consumed_(&self) -> bool {
        self.flags_
            .try_spin_compare_exchange_weak(
                |value| !has_flag_(value, RX_CONSUMED),
                |value| value | RX_CONSUMED,
            )
            .is_succ()
    }

    /// 读循环核对接收水位**之前**清去重位（同步路径，不取锁）。
    ///
    /// 返回**本次是否真的清掉了位**：全扫兜底据此判断「`RxConsumed` 是否可能丢了」
    /// ——置位即意味着应用消费过、水位需要重算。
    ///
    /// # 顺序不可反
    ///
    /// 必须**先清位、再读环内积压**：这样「清位之后发生的消费」会重新置位并投递一条
    /// 新通知，而「清位之前的消费」已经体现在随后读到的积压量里。反过来（先读积压、
    /// 后清位）会丢掉清位与读之间那一次消费的唤醒。
    pub(crate) fn clear_rx_consumed_(&self) -> bool {
        self.flags_
            .try_spin_compare_exchange_weak(
                |value| has_flag_(value, RX_CONSUMED),
                |value| value & !RX_CONSUMED,
            )
            .is_succ()
    }

    //-- ---- 流控便捷入口（窗口内部各自一把自旋锁，见 `flow_ctrl`） ----

    /// 对端又发来 `amount` 字节：记入接收窗口并做越权判定。
    pub(crate) fn recv_on_data_(&self, amount: Credit) -> Result<(), FlowCtrlError> {
        self.flow_.recv_window().on_data(amount)
    }

    /// 收到数据之后当场判定「是否该通告」；是则产出一份快照。
    ///
    /// 判定与产出快照在**窗口内部的同一个临界区**里完成（见
    /// [`RecvWindow::take_report_`](crate::flow_ctrl::RecvWindow)），因此这里不做
    /// 「先 `should_report` 再 `report`」的两步调用。
    pub(crate) fn recv_take_report_(&self) -> Option<WindowReport> {
        self.flow_.recv_window().take_report_()
    }

    /// 应用消费之后的核对：**只记账 + 判定**，不产出快照、不推进「已通告」。
    ///
    /// 返回「是否该通告」；产出与组帧由 `main_loop` 在确认公共 TX 有空间后做
    /// （`should_report` 是消费式的，所以这里绝不能顺手 `take`，否则背压时会丢通告）。
    pub(crate) fn recv_recheck_due_(&self, buffered: Credit, now_millis: u64) -> bool {
        let (advanced, due) = self.flow_.recv_window().recheck_due_(buffered);
        if advanced {
            self.touch_(now_millis);
        }
        due
    }

    /// 当前是否该通告（只读判定，不推进快照）。
    pub(crate) fn window_report_due_(&self) -> bool {
        self.flow_.recv_window().should_report_now_()
    }

    /// 收到对端的窗口通告。
    pub(crate) fn send_on_report_(&self, report: WindowReport) -> Result<(), FlowCtrlError> {
        self.flow_.send_window().on_report(report)
    }

    /// 发送窗口剩余额度。
    pub(crate) fn send_available_(&self) -> Credit {
        self.flow_.send_window().available()
    }

    /// 预扣发送额度。
    pub(crate) fn send_reserve_(&self, want: Credit) -> Credit {
        self.flow_.send_window().reserve(want)
    }

    /// 归还预扣但未写出的发送额度。
    pub(crate) fn send_refund_(&self, amount: Credit) {
        self.flow_.send_window().refund(amount);
    }
}

/// 一条身份的**共享节点**：非泛型、内部零堆分配（见 `dev-notes/identity-record-20261005-0648.md`）。
///
/// 每种身份内联自己那份内容，因此节点里**不允许**再出现任何堆分配（`Vec` / `flume`
/// 通道 / 嵌套 `Shared` / `Arc` 都不行）。分配器参数 `A` 只出现在**句柄**上
/// （[`Shared<DockBinding_, A>`](Shared)）：`mm_ptr::Shared` 把分配器写进节点以便最后一个
/// 强引用归还内存，那是「谁负责归还」，与「节点内部要不要分配」无关。
///
/// 节点一旦建出，**变体终生不变**（身份释放换的是注册表**表槽**，不动节点），
/// 这是 [`DockHandle_`] 那处无检查取用的安全前提。
// 变体大小差异是**刻意**的：channel 的节点是热状态（几百字节），而 telegraph 的
// 节点内联了**两个方向**的定容条目队列（各 `K_TG_LEN_QUEUE` 个槽）。身份节点按变体
// 各建一次、数量与 dock 数同阶，因此这里用 max 而非装箱：装箱会把「节点内部零堆分配」
// 这条不变量打破（见本模块文档），而每条身份多出的那点字节远小于一次分配。
#[allow(clippy::large_enum_variant)]
pub(crate) enum DockBinding_ {
    /// 一条 channel 的身份节点：内联它的全部热状态。
    Channel(ChannelState_),

    /// 一个 telegraph 端点的身份节点：内联**两个方向**的定容条目队列。
    Telegraph(TelegraphRecord_),

    /// 一个 listener 的身份节点：内联它的入向通知槽。
    Listener(ListenerRecord_),
}

impl DockBinding_ {
    /// 取出 `Channel` 变体的载荷；不是该变体时返回 `None`（**只用于构造期校验**）。
    fn channel_(&self) -> Option<&ChannelState_> {
        match self {
            Self::Channel(payload) => Option::Some(payload),
            _ => Option::None,
        }
    }

    /// 取出 `Telegraph` 变体的载荷；不是该变体时返回 `None`（**只用于构造期校验**）。
    fn telegraph_(&self) -> Option<&TelegraphRecord_> {
        match self {
            Self::Telegraph(payload) => Option::Some(payload),
            _ => Option::None,
        }
    }

    /// 取出 `Listener` 变体的载荷；不是该变体时返回 `None`（**只用于构造期校验**）。
    fn listener_(&self) -> Option<&ListenerRecord_> {
        match self {
            Self::Listener(payload) => Option::Some(payload),
            _ => Option::None,
        }
    }
}

/// telegraph 每个方向的**条目队列**容量（以报文条数为单位）。
///
/// 数据报是**尽力交付**：应用每 `send_async(..)` 一次就产生一条待发报文的长度，写进
/// 发送方向的队列；复用循环按 FIFO 逐条取走并成帧。接收方向对称——解复用循环每收下
/// 一条完整报文就把长度入队，应用侧按顺序取出并读走。
///
/// 取 64 的理由：一条报文只占一个 `usize` 槽，而 64 条的余量足以吸收「应用突发提交 +
/// 循环正在搬一条大报文」的错配，同时把每个端点身份节点的固定开销压在千字节以内
/// （节点随身份一起分配，见本模块文档「零内部堆分配」）。
///
/// 注意接收方向记的是**帧总长**（见 [`TgRec_`] 的文档），槽位数量与载荷长度无关。
///
/// 两个方向各用一份等长的槽位数组，合并存放（见 [`TgRec_`]）。
pub(crate) const K_TG_LEN_QUEUE: usize = 64usize;

/// **长度队列**：一个定容、无堆分配的环形槽位队列，外加一个「占用字节数」计数。
///
/// # 它解决什么问题
///
/// telegraph 的两侧都是**字节环**（`buffex::ring`），而数据报的语义是**离散报文**：
/// 「这一条报文到哪里结束」这件事环本身不知道。本队列就是那个缺失的边界信息——
/// 每提交 / 收下一条报文，就把它的长度入队；消费侧按 FIFO 取得长度，再从环里精确
/// 取走那么多字节。
///
/// **两条方向记的「长度」含义不同**：
///
/// - **发送方向**记**载荷长度**，环里只存载荷字节（不含任何长度前缀）；
/// - **接收方向**记**帧总长**（帧头 + 载荷），环里存的是**整帧原始字节**——远端
///   地址与载荷由接收侧从帧头里自拆（见 `telegraph::recv_ctx_` / `recver_`）。
///
/// 因此**一条队列项 = 一条报文**，无论哪个方向。
///
/// # 并发形态
///
/// 单生产者 / 单消费者：一个方向只有一个入队方与一个出队方，且两者通常不在同一个
/// 任务里（应用侧 vs 中心循环）。因此用 `Relaxed` 写槽位 + `Release`/`Acquire` 建立
/// 「槽位先于位置」的可见性即可，不需要锁、也不需要 CAS 循环。
///
/// # 零堆分配
///
/// 槽位是内联定长数组，容量 [`K_TG_LEN_QUEUE`]；计数器是原子量。整个结构因此可以内联
/// 在身份节点 [`TgRec_`] 里，不违反本模块「节点内部零堆分配」的不变量。
#[derive(Debug)]
pub(crate) struct TgLenQueue_ {
    /// 待发条目的环形槽位（按序号取模复用）。
    ///
    /// 每个槽位把一个 `(remote_dock, len)` **打包进一个 `usize`**：高 32 位是目的
    /// dock 的裸值、低 32 位是本条报文的载荷长度。打包而不是并存两个数组，是为了让
    /// 「槽位写入 + 位置推进」仍然只是一条 release/acquire 链（两个数组会有两条，
    /// 读者可能看到一半新一半旧）。
    ///
    /// `Dock<u32>` 的取值域恰好 32 位，长度受 `max_packet_size`（`usize` 但实际远小于
    /// `u32::MAX`）约束，因此打包无损。
    arr_: [AtomicUsize; K_TG_LEN_QUEUE],

    /// 入队位置（生产者推进）。
    head_: AtomicUsize,

    /// 出队位置（消费者推进）。
    tail_: AtomicUsize,

    /// 队列里所有待处理报文的**长度之和**（字节）。
    ///
    /// 记它而不是让调用方每次遍历槽位求和：发送方向要按它反推「环里还有多少字节尚未
    /// 提交」（`环内可读字节数 − 本值`），那是 `send_async` 每次调用都要问的问题。
    bytes_: AtomicUsize,

    /// 「队列里可能有报文」的持久通知（协议见 [`NotifySlot_`]）。
    ///
    /// 生产者每入队一次就置位；消费者按需 `poll_wait_`。持久位的语义保证「先入队、
    /// 后 park」不会丢唤醒。
    notify_: NotifySlot_,
}

impl Default for TgLenQueue_ {
    fn default() -> Self {
        Self::new_()
    }
}

impl TgLenQueue_ {
    /// 空队列。
    pub(crate) fn new_() -> Self {
        TgLenQueue_ {
            // `AtomicUsize` 不是 `Copy`，用 `from_fn` 逐格构造定长数组。
            arr_: core::array::from_fn(|_| AtomicUsize::new(0usize)),
            head_: AtomicUsize::new(0usize),
            tail_: AtomicUsize::new(0usize),
            bytes_: AtomicUsize::new(0usize),
            notify_: NotifySlot_::new_(),
        }
    }

    /// 队列当前占用的槽数（调诊断 / 测试断言）。
    pub(crate) fn len_(&self) -> usize {
        let head = self.head_.load(Ordering::Acquire);
        let tail = self.tail_.load(Ordering::Acquire);
        head.wrapping_sub(tail)
    }

    /// 队列里待处理报文的长度之和（字节）。
    pub(crate) fn bytes_(&self) -> usize {
        self.bytes_.load(Ordering::Acquire)
    }

    /// 队列是否已满。
    pub(crate) fn is_full_(&self) -> bool {
        self.len_() >= K_TG_LEN_QUEUE
    }

    /// 尝试入队一条待发条目 `(remote_dock, len)`；满时原样带回。
    ///
    /// `remote_dock` 是**逐次发送**的目的地址（`send_async` 的实参），不是端点的固有
    /// 属性——因此它必须与长度一起按 FIFO 记下来，循环才可能为每条报文取到正确地址。
    ///
    /// 调用方（应用侧 `send_async`）在满时应把「队列挤满」如实报成错误而不是无限等待：
    /// 数据报本身是尽力交付，而队列满意味着调用方提交得比网络送得快——那是**应用**该
    /// 看到的背压，不是连接该悄悄吞掉的状态（见 `TelegraphError::OutboxFull`）。
    pub(crate) fn try_push_(&self, remote_dock: Dock, len: usize) -> Result<(), usize> {
        let head = self.head_.load(Ordering::Relaxed);
        let tail = self.tail_.load(Ordering::Acquire);
        if head.wrapping_sub(tail) >= K_TG_LEN_QUEUE {
            return Result::Err(len);
        }
        // 槽位按序号取模复用；`head` 与仍在读该槽位的上一圈已错开整整一圈，覆盖安全。
        self.arr_[head % K_TG_LEN_QUEUE].store(pack_entry_(remote_dock, len), Ordering::Relaxed);
        self.bytes_.fetch_add(len, Ordering::Relaxed);
        // Release：槽位与字节数必须先于位置推进对消费侧可见。
        self.head_.store(head.wrapping_add(1usize), Ordering::Release);
        Result::Ok(())
    }

    /// 只读查看队头报文长度（**不出队**）；空时返回 `None`。
    ///
    /// 消费侧（复用循环）用它来回答「下一条要发多长」，并在**真正写出之后**才
    /// [`TgLenQueue_::try_pop_`]——这样「读环 / 写环中途受阻」不会把长度记录吞掉。
    pub(crate) fn peek_len_(&self) -> Option<(Dock, usize)> {
        let tail = self.tail_.load(Ordering::Relaxed);
        let head = self.head_.load(Ordering::Acquire);
        if head == tail {
            return Option::None;
        }
        // Acquire：必须在读到位置推进之后才读槽位。
        Option::Some(unpack_entry_(self.arr_[tail % K_TG_LEN_QUEUE].load(Ordering::Relaxed)))
    }

    /// 尝试取出一条报文长度；空时返回 `None`。
    ///
    /// **必须**配套置通知（[`TgLenQueue_::notify_`]）：等待腾位的生产者只看通知位，
    /// 不轮询队列长度。
    pub(crate) fn try_pop_(&self) -> Option<(Dock, usize)> {
        let tail = self.tail_.load(Ordering::Relaxed);
        let head = self.head_.load(Ordering::Acquire);
        if head == tail {
            return Option::None;
        }
        // Acquire：必须在读到位置推进之后才读槽位。
        let entry = unpack_entry_(self.arr_[tail % K_TG_LEN_QUEUE].load(Ordering::Relaxed));
        self.bytes_.fetch_sub(entry.1, Ordering::Relaxed);
        self.tail_.store(tail.wrapping_add(1usize), Ordering::Release);
        Option::Some(entry)
    }

    /// 丢弃队列里所有待处理项（发送半边被丢弃时用，避免循环永远等一个不会再被读的项）。
    pub(crate) fn clear_(&self) {
        // 单消费者语义：只有本方向的消费者会调用它。
        let mut n = self.len_();
        while n > 0usize {
            let _ = self.try_pop_();
            n -= 1usize;
        }
        self.notify_.notify_();
    }

    /// 置位持久通知并唤醒等待者。幂等、不阻塞。
    pub(crate) fn notify_(&self) {
        self.notify_.notify_();
    }

    /// 消费一次通知（持久位），或登记 waker 后返回 [`Poll::Pending`]。
    pub(crate) fn poll_wait_(&self, cx: &mut Context<'_>) -> Poll<()> {
        self.notify_.poll_wait_(cx)
    }
}

/// 长度队列条目里「载荷长度」占的位数（dock 占高 32 位）。
const K_ENTRY_LEN_BITS: usize = 32usize;

/// 长度队列条目里「载荷长度」的位掩码（低 32 位）。
const K_ENTRY_LEN_MASK: u64 = 0xffff_ffffu64;

/// 把 `(目的 dock, 载荷长度)` 打包进一个 `usize`（高 32 位 dock、低 32 位长度）。
fn pack_entry_(remote_dock: Dock, len: usize) -> usize {
    let dock = u64::from(remote_dock.value());
    let len = len as u64 & K_ENTRY_LEN_MASK;
    ((dock << K_ENTRY_LEN_BITS) | len) as usize
}

/// [`pack_entry_`] 的逆操作。
fn unpack_entry_(packed: usize) -> (Dock, usize) {
    let packed = packed as u64;
    let dock = (packed >> K_ENTRY_LEN_BITS) as u32;
    let len = (packed & K_ENTRY_LEN_MASK) as usize;
    (Dock::new(dock), len)
}

/// 一个 telegraph 端点的身份载荷。
///
/// # 为什么需要两个方向的「长度队列」
///
/// 发送方向的实现形态是「应用写本地环 → 复用循环从环里取字节成帧」。环本身是**字节**
/// 缓冲，它不知道「哪几个字节构成一条报文」；而数据报的语义要求**一条提交 = 一条
/// 帧**。因此每提交一条报文，就把它的长度记进 [`TgRec_::out_`]（外加一条通知），
/// 循环按队列顺序从环里精确取走那么多字节。
///
/// 接收方向对称：解复用循环收到一条完整的 `DATAGRAM` 后，把**整帧原始字节**
/// （帧头 + 载荷）写进接收环，并把**帧总长**记进 [`TgRec_::in_`]；接收侧从队列取到
/// 帧总长后借出整帧，再**自拆**出远端地址与载荷（见 `telegraph::recver_` 的模块文档）。
/// **装不下就整帧丢弃**——不写半帧，也不入队。
///
/// # 零堆分配
///
/// 两个队列都是内联的定容环形槽位数组（各 [`K_TG_LEN_QUEUE`] 个 `usize`），节点里因此
/// 仍然没有任何堆分配——这是身份节点体系的不变量（见本模块文档与
/// `dev-notes/identity-record-20261005-0648.md`）。
///
/// # 唤醒落点
///
/// 两个方向的唤醒都由各自的队列承担（持久通知位 + waker 槽）：发送方向是
/// 「应用 → 复用循环」，接收方向是「解复用循环 → 应用」。环本身不承担这条通知——
/// 应用侧读走的字节数由队列项决定，而不是由环的可读量决定。
#[derive(Debug, Default)]
pub(crate) struct TelegraphRecord_ {
    /// `Telegraph` 已被丢弃：main 据此释放 telegraph 身份（P4 的 Drop 位化）。
    retired_: AtomicBool,

    /// 应用丢弃了**发送半边**：写循环据此摘掉本地 tg 表项（位化替代 `TgTxClosed` 事件）。
    tx_closed_: AtomicBool,

    /// **发送**方向：已提交、待成帧发出的条目 `(目的 dock, 长度)`
    /// （应用入队、复用循环出队）。
    ///
    /// 为什么连目的地址一起记：它是**逐次发送**的实参（同一个端点可以对不同 dock 发
    /// 报文），因此必须与长度按同一个 FIFO 顺序配好，循环才知道「这一条该发往哪里」。
    out_: TgLenQueue_,

    /// **接收**方向：已收下、待应用读走的**整帧总长**（解复用循环入队、接收侧出队）。
    ///
    /// 记帧总长而不是载荷长度：环里存的是整帧原始字节，接收侧要先借出整帧、再从
    /// 帧头里拆出远端地址与载荷。
    ///
    /// 这里的「目的 dock」槽位无意义（报文已按本端 dock 路由过、远端地址就在帧头
    /// 字节里），入队时填 `unspecified`。
    in_: TgLenQueue_,
}

impl TelegraphRecord_ {
    /// 标记 telegraph 端点已被丢弃。
    pub(crate) fn set_retired_(&self) {
        self.retired_
            .store(true, core::sync::atomic::Ordering::Release);
    }

    /// telegraph 端点是否已被丢弃。
    pub(crate) fn is_retired_(&self) -> bool {
        self.retired_
            .load(core::sync::atomic::Ordering::Acquire)
    }

    /// 标记「应用丢弃了发送半边」。
    pub(crate) fn set_tx_closed_(&self) {
        self.tx_closed_
            .store(true, core::sync::atomic::Ordering::Release);
    }

    /// 应用是否已丢弃发送半边。
    pub(crate) fn is_tx_closed_(&self) -> bool {
        self.tx_closed_
            .load(core::sync::atomic::Ordering::Acquire)
    }

    /// 空载荷（登记 telegraph 身份时建立）。
    pub(crate) fn new_() -> Self {
        TelegraphRecord_ {
            retired_: core::sync::atomic::AtomicBool::new(false),
            tx_closed_: core::sync::atomic::AtomicBool::new(false),
            out_: TgLenQueue_::new_(),
            in_: TgLenQueue_::new_(),
        }
    }

    /// 发送方向的条目队列（应用侧提交、复用循环取走）。
    pub(crate) fn out_(&self) -> &TgLenQueue_ {
        &self.out_
    }

    /// 接收方向的条目队列（解复用循环入队、应用侧取走）。
    pub(crate) fn in_(&self) -> &TgLenQueue_ {
        &self.in_
    }
}

/// 一个 listener 的身份载荷：`local_dock` 上的**零分配**入向通知槽。
///
/// 取代原先的 `flume::bounded(1)`（audit-heap-alloc §3.1 #6：每个被监听 dock 一次
/// **全局**分配）：通知语义完全一样是「可能有入向事件」的持久提示，而等待者只有一个
/// （`ChannelListener` 是 `!Clone`、`income_async` 取 `&mut self`）。
#[derive(Debug)]
pub(crate) struct ListenerRecord_ {
    /// 「本 dock 上可能有入向事件」的持久通知（协议见 [`NotifySlot_`]）。
    notify_: NotifySlot_,

    /// `ChannelListener` 已被丢弃：main 据此释放 listener 身份（P4 的 Drop 位化）。
    retired_: AtomicBool,
}

impl ListenerRecord_ {
    /// 空载荷（注册 listener 身份时建立）。
    pub(crate) fn new_() -> Self {
        ListenerRecord_ {
            notify_: NotifySlot_::new_(),
            retired_: AtomicBool::new(false),
        }
    }

    /// 提示「本 dock 上可能有入向事件」；幂等、不阻塞、零分配。
    pub(crate) fn notify_(&self) {
        self.notify_.notify_();
    }

    /// 等一次入向通知：消费已到达的提示，或登记 waker 后返回 [`Poll::Pending`]。
    pub(crate) fn poll_wait_(&self, cx: &mut Context<'_>) -> Poll<()> {
        self.notify_.poll_wait_(cx)
    }

    /// 标记 listener 已被丢弃（`Drop` 只做这一次原子写）。
    pub(crate) fn set_retired_(&self) {
        self.retired_
            .store(true, core::sync::atomic::Ordering::Release);
    }

    /// listener 是否已被丢弃。
    pub(crate) fn is_retired_(&self) -> bool {
        self.retired_
            .load(core::sync::atomic::Ordering::Acquire)
    }
}

/// **类型化**的身份句柄：`T` 是它的身份节点里那份载荷的类型。
///
/// # 生命周期
///
/// 节点的建立与销毁都跟着**注册表的身份记录**：记录在 `reserve_channel_` /
/// `reserve_inbound_` / `reserve_listener_` / `reserve_telegraph_` 时创建它，在身份
/// 释放（转宽限态 / 撤销）时丢掉自己那一份。应用侧对象与两个循环的本地表各持一份克隆，
/// 因此「身份记录已被改写」不会让正在收尾的一方失去状态——但也**不会**让状态永久泄漏：
/// 最后一份句柄消失即回收。
///
/// # 变体在构造时校验一次，取用不再检查
///
/// 字段一律私有，只能经 [`DockBinding_`] 的三个 `*_` 取值函数 + [`handle_from_node_`]
/// 建出：构造时校验一次变体，此后 [`Deref`](core::ops::Deref) 直接交出那份载荷引用。
/// 热路径（每次 `try_write` / 每帧流控记账）因此**零分支、零 panic**。
pub(crate) struct DockHandle_<T, A>
where
    T: ?Sized + 'static,
    A: AllocatorClone,
{
    /// 保活句柄：本句柄存活期间节点不会被释放，也**不会移动**（`Shared` 只交出 `&T`，
    /// 拿不到 `&mut`，`try_into_inner` 在强引用多于一个时不会成功）。
    node_: Shared<DockBinding_, A>,

    /// 指向 `node_` 内对应变体载荷的引用（构造时已校验）。
    ///
    /// 生命周期被延长到 `'static` 是**本类型的私有实现细节**：真正的约束是
    /// 「`node_` 活着」，而它与本字段同生共死；[`Deref`](core::ops::Deref) 只在
    /// `&self` 的生命周期内把引用交出去，`'static` 不会泄漏到外部。
    payload_: &'static T,
}

/// 一条 **channel** 身份的句柄。
pub(crate) type ChannelOwner_<A> = DockHandle_<ChannelState_, A>;

/// 一个 **telegraph 端点**身份的句柄。
pub(crate) type TelegraphOwner_<A> = DockHandle_<TelegraphRecord_, A>;

/// 一个 **listener** 身份的句柄。
pub(crate) type LsnOwner_<A> = DockHandle_<ListenerRecord_, A>;

impl<T, A> Clone for DockHandle_<T, A>
where
    T: ?Sized + 'static,
    A: AllocatorClone,
{
    fn clone(&self) -> Self {
        DockHandle_ {
            node_: self.node_.clone(),
            payload_: self.payload_,
        }
    }
}

impl<T, A> core::ops::Deref for DockHandle_<T, A>
where
    T: ?Sized + 'static,
    A: AllocatorClone,
{
    type Target = T;

    fn deref(&self) -> &T {
        self.payload_
    }
}

impl<T, A> DockHandle_<T, A>
where
    T: ?Sized + 'static,
    A: AllocatorClone,
{
    /// 本句柄是否是这条身份节点的**最后一份强引用**。
    ///
    /// 供 telegraph 的两个半边共同判定「身份该释放了」：telegraph 的 tx / rx 各持一份
    /// 克隆，谁先 drop 都不该释放身份（另一半还在用同一个 `local_dock`），因此两边的
    /// `Drop` 都先丢自己那份、再看这个判据——为真的一方负责投递释放消息。
    ///
    /// 读法与 [`Shared::strong_count`] 同源：它只在**本线程持有的一份额外克隆已经丢下**
    /// 之后调用才有意义，因此调用点在 `Drop` 里先把 `node_` 的那份交给
    /// `ManuallyDrop` / 显式 drop，再问这个问题。
    pub(crate) fn is_last_strong_ref_(&self) -> bool {
        Shared::strong_count(&self.node_) <= 1usize
    }
}

impl<T, A> core::fmt::Debug for DockHandle_<T, A>
where
    T: ?Sized + 'static,
    A: AllocatorClone,
{
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.debug_struct("DockHandle_").finish_non_exhaustive()
    }
}

/// 由一条身份节点与「取哪个变体」的判据建出**类型化句柄**（构造期校验一次）。
///
/// 三个 `new_*_owner_` 都走这里，因此 `unsafe` 在整棵身份体系里只有**这一处**。
///
/// # Panics
///
/// 节点的变体不是 `pick` 认得的那一个时 panic：这是**构造路径**的编程错误，只有注册表
/// 建身份时才会走到，因此冷路径上一次 `expect` 是可接受的代价（换来取用路径零分支）。
fn handle_from_node_<T, A>(
    node: Shared<DockBinding_, A>,
    pick: impl FnOnce(&DockBinding_) -> Option<&T>,
) -> DockHandle_<T, A>
where
    T: ?Sized + 'static,
    A: AllocatorClone,
{
    let checked = pick(&node).expect("身份句柄只能由对应变体的身份节点构造");
    let ptr = checked as *const T;
    // SAFETY: 节点由 `Shared` 独占拥有、且只交出 `&T`（不会移动、不会给出 `&mut`），
    // 因此 `ptr` 在句柄存活期间一直有效；句柄持有 `node_` 的强引用，保证节点活到句柄
    // 之后才可能被释放。把引用的生命周期延长到 `'static` 只是为了让结构体自持，
    // `'static` 不会经 `Deref` 泄漏（返回的生命周期绑定 `&self`）。
    let payload: &'static T = unsafe { &*ptr };
    DockHandle_ {
        node_: node,
        payload_: payload,
    }
}

/// 由一条**已经是 `Channel` 变体**的身份节点建出 channel 句柄。
fn new_channel_owner_<A>(node: Shared<DockBinding_, A>) -> ChannelOwner_<A>
where
    A: AllocatorClone,
{
    handle_from_node_(node, DockBinding_::channel_)
}

/// 建立一条 channel 身份的共享节点（登记身份时调用）。
pub(crate) fn new_owner_<A>(alloc: A) -> ChannelOwner_<A>
where
    A: AllocatorClone,
{
    new_channel_owner_(Shared::new(
        DockBinding_::Channel(ChannelState_::new_empty_()),
        alloc,
    ))
}

/// 建立一条 listener 身份的共享节点（登记身份时调用）。
pub(crate) fn new_listener_owner_<A>(alloc: A) -> LsnOwner_<A>
where
    A: AllocatorClone,
{
    handle_from_node_(
        Shared::new(DockBinding_::Listener(ListenerRecord_::new_()), alloc),
        DockBinding_::listener_,
    )
}

/// 建立一条 telegraph 端点身份的共享节点（登记身份时调用）。
pub(crate) fn new_telegraph_owner_<A>(alloc: A) -> TelegraphOwner_<A>
where
    A: AllocatorClone,
{
    handle_from_node_(
        Shared::new(DockBinding_::Telegraph(TelegraphRecord_::new_()), alloc),
        DockBinding_::telegraph_,
    )
}

/// 等待建流完成：等对端的 `OPEN` + `ACCEPT` / `REJECT`，或被取消 / 连接失败打断。
pub(crate) async fn wait_establish_<C, K>(
    reg: &ChannelRegistry_<C>,
    owner: &ChannelOwner_<C::IdentityNodeAlloc>,
    cancel: K,
) -> Result<EstablishOutcome_, MuxError>
where
    C: TrConnAllocCfg + 'static,
    K: TrCancellationToken,
{
    loop {
        if cancel.is_cancelled() {
            return Result::Err(MuxError::Cancelled);
        }
        // 0. 建流阶段超时：计时循环已经认领（`claim_abort_`）并把原因记在共享状态上，
        //    等待方据此**立刻**退出，而不是无限等到对端回帧。
        if owner.is_aborted_() {
            return Result::Err(MuxError::IdleTimeout);
        }
        // 1. 连接级失败优先（取注册表锁，可取消）。
        if let Result::Ok(Option::Some(err)) = reg.failure_(cancel.child_token()).await {
            return Result::Err(err);
        }
        // 2. 拿到结果了吗？没有就登记等待。
        //    通知槽是**持久**的：第 2 步与第 3 步之间的通知不会丢（协议见
        //    [`NotifySlot_::poll_wait_`]）。
        if let Option::Some(outcome) = owner.establish_outcome_() {
            return Result::Ok(outcome);
        }
        let mut notified = core::pin::pin!(poll_fn(|cx| owner.establish_poll_wait_(cx)));
        let mut cancelled = core::pin::pin!(cancel.child_token().cancellation());
        let notified = poll_fn(|cx| {
            if core::future::Future::poll(cancelled.as_mut(), cx).is_ready() {
                return Poll::Ready(false);
            }
            core::future::Future::poll(notified.as_mut(), cx).map(|()| true)
        })
        .await;
        if !notified {
            return Result::Err(MuxError::Cancelled);
        }
    }
}

#[cfg(test)]
mod tests_ {
    use mm_ptr::x_deps::abs_mm::CoreAlloc;

    use crate::flow_ctrl::DefaultPolicy;

    use super::*;

    /// 造一条测试用的共享状态（缺省策略、容量 64），并安装窗口参数。
    fn make_owner_() -> ChannelOwner_<CoreAlloc> {
        let owner = new_owner_(CoreAlloc);
        owner.install_(&DefaultPolicy, 64usize);
        owner
    }

    /// 计数唤醒器：统计 `wake` 被调用次数，用来断言唤醒确实发生。
    struct CountingWake_ {
        count_: core::sync::atomic::AtomicUsize,
    }

    impl std::task::Wake for CountingWake_ {
        fn wake(self: std::sync::Arc<Self>) {
            self.count_
                .fetch_add(1usize, core::sync::atomic::Ordering::SeqCst);
        }

        fn wake_by_ref(self: &std::sync::Arc<Self>) {
            self.count_
                .fetch_add(1usize, core::sync::atomic::Ordering::SeqCst);
        }
    }

    /// 造一个带计数的 `Waker`（断言「唤醒登记在槽里的等待者」用）。
    /// - 手段：把 [`CountingWake_`] 包进 `Arc` 再转成 `Waker`。
    /// - 判断：返回的 `Waker` 每次被 `wake` 都会让计数加一。
    fn counting_waker_() -> (core::task::Waker, std::sync::Arc<CountingWake_>) {
        let probe = std::sync::Arc::new(CountingWake_ {
            count_: core::sync::atomic::AtomicUsize::new(0usize),
        });
        let waker = core::task::Waker::from(probe.clone());
        (waker, probe)
    }

    /// 测试状态节点在建立时尚未安装窗口参数，安装后可见。
    /// - 手段：先 `new_owner_` 直接断言安装位，再 `install_`。
    /// - 判断：安装前 `is_state_ready_` 为假，安装后为真，且接收容量等于策略初窗。
    #[test]
    fn owner_state_installs_window_params() {
        let owner = new_owner_(CoreAlloc);
        assert!(!owner.is_state_ready_(), "建节点时窗口参数尚未安装");
        owner.install_(&DefaultPolicy, 64usize);
        assert!(owner.is_state_ready_(), "安装后应当可见");
        assert_eq!(owner.flow_().recv_window().capacity(), 64u32);
    }

    /// 测试共享句柄互相可见：一个 clone 上的写入能被另一个 clone 读到。
    /// - 手段：clone 出第二个句柄，在第一个上把 `tx_queued_` 置真。
    /// - 判断：第二个句柄读到去重位已被占用——说明两份句柄指向同一状态。
    #[test]
    fn owner_handles_share_state() {
        let a = make_owner_();
        let b = a.clone();
        assert!(a.mark_tx_queued_(), "首次置位应当是 fresh");
        assert!(
            !b.mark_tx_queued_(),
            "clone 出的句柄应看到同一份锁外去重位"
        );
        a.clear_tx_queued_();
        assert!(b.mark_tx_queued_(), "清位在共享句柄上也可见");
    }

    /// 测试「应用消费了」去重位与「发送环有数据」去重位**互相独立**，且同样跨 clone
    /// 共享、可清位后重新置位。
    ///
    /// 两条方向的通知共用一个状态字，若两个位串在一起，接收方向的一次消费就会把发送
    /// 方向的通知吞掉（或反之）——那是「唤醒被静默丢掉」的翻版。
    ///
    /// - 手段：在同一个句柄上先置 `tx_queued_`，再置 `rx_consumed_`；随后清 `rx` 位。
    /// - 判断：两个位互不影响（各自能独立置 true），clone 句柄看到同一状态，清位可
    ///   重新置 true。
    #[test]
    fn owner_tx_and_rx_dedup_bits_are_independent() {
        let a = make_owner_();
        let b = a.clone();
        assert!(a.mark_tx_queued_(), "发送方向首次置位应当是 fresh");
        assert!(
            b.mark_rx_consumed_(),
            "接收方向首次置位应当是 fresh，且不受发送方向的位影响"
        );
        assert!(
            !a.mark_tx_queued_(),
            "接收方向置位不应清掉发送方向的位"
        );
        assert!(
            !a.mark_rx_consumed_(),
            "clone 句柄应看到同一份接收方向去重位"
        );
        b.clear_rx_consumed_();
        assert!(a.mark_rx_consumed_(), "清位后可重新置位");
    }

    /// 测试建流状态初始为空、可被置位并唤醒等待者。
    /// - 手段：初始断言 `peer_opened_` 为假且结果为 `None`；随后模拟读循环置位。
    /// - 判断：置位后可读到对应的值——这是 `open_channel_async` 能被唤醒的前提。
    async fn establish_state_starts_empty_and_accepts_updates() {
        let owner = make_owner_();
        assert!(!owner.peer_opened_());
        assert!(owner.establish_outcome_().is_none());

        owner.set_peer_opened_();
        owner.set_establish_outcome_(EstablishOutcome_::Accepted);
        assert!(owner.peer_opened_());
        assert_eq!(
            owner.establish_outcome_(),
            Option::Some(EstablishOutcome_::Accepted)
        );
    }
    multi_art_test_!(establish_state_starts_empty_and_accepts_updates);

    /// 测试建流通知槽是**持久**的：先通知后等待也不丢、重复通知不堆积、登记后被唤醒。
    /// - 手段：先 `notify_establish_`，用计数 waker 手工 poll 一次通知槽；连续
    ///   `notify_establish_` 两次后再 poll；随后 poll 一次（登记）→ 通知 → 断言唤醒。
    /// - 判断：第一次 poll 立刻就绪（先通知后等待不丢）；重复通知合并成一次且随后
    ///   一次 poll 挂起（不堆积、此前的就绪与唤醒无关）；登记后被通知恰好唤醒一次。
    async fn establish_notification_is_persistent() {
        let owner = make_owner_();
        owner.notify_establish_();

        let (waker, probe) = counting_waker_();
        let mut context = Context::from_waker(&waker);
        assert!(
            owner.establish_poll_wait_(&mut context).is_ready(),
            "先通知后等待不应当丢唤醒"
        );
        owner.notify_establish_();
        owner.notify_establish_();
        assert!(
            owner.establish_poll_wait_(&mut context).is_ready(),
            "重复通知合并成一次，仍然就绪"
        );
        assert!(
            owner.establish_poll_wait_(&mut context).is_pending(),
            "通知已被消费：不应再就绪"
        );
        assert_eq!(
            probe.count_.load(Ordering::SeqCst),
            0usize,
            "没有等待者登记时不应当发生唤醒"
        );

        owner.notify_establish_();
        assert_eq!(
            probe.count_.load(Ordering::SeqCst),
            1usize,
            "登记中的等待者应当被唤醒"
        );
        assert!(owner.establish_poll_wait_(&mut context).is_ready());
    }
    multi_art_test_!(establish_notification_is_persistent);

    /// 测试两个时钟各自独立地记账。
    /// - 手段：新节点上读两个时钟（都应为 0）→ `touch_(1234)` → 再读；随后
    ///   `mark_data_(4321)` → 再读；最后 `set_data_millis_(99)` 模拟「刚发过 PULSE」。
    /// - 判断：`touch_` 只推进存活时钟、保活职责时钟不动；`mark_data_` 两个都推进；
    ///   `set_data_millis_` 只动保活职责时钟（发 PULSE 不给自己续命）。
    #[test]
    fn touch_and_mark_data_stamp_independent_clocks() {
        let owner = make_owner_();
        assert_eq!(owner.active_millis_(), 0u64);
        assert_eq!(owner.data_millis_(), 0u64);

        owner.touch_(1234u64);
        assert_eq!(owner.active_millis_(), 1234u64, "存活时钟应当被推进");
        assert_eq!(owner.data_millis_(), 0u64, "保活职责时钟不该被 touch_ 推进");

        owner.mark_data_(4321u64);
        assert_eq!(owner.active_millis_(), 4321u64);
        assert_eq!(owner.data_millis_(), 4321u64, "mark_data_ 两个时钟都推进");

        owner.set_data_millis_(99u64);
        assert_eq!(owner.active_millis_(), 4321u64, "发 PULSE 不该刷新存活时钟");
        assert_eq!(owner.data_millis_(), 99u64);
    }



    /// 测试中止认领只成功一次，且原因可回传给应用侧。
    /// - 手段：未中止时读一次 `abort_reason_`；`claim_abort_(IdleTimeout)` 两次。
    /// - 判断：未中止时为 `None`；第一次认领为真、第二次为假；`is_aborted_` 为真且
    ///   `abort_reason_` 投影为 `MuxError::IdleTimeout`。
    #[test]
    fn abort_is_claimed_once_and_reports_idle_timeout() {
        let owner = make_owner_();
        assert_eq!(owner.abort_reason_(), Option::None);
        assert!(!owner.is_aborted_(), "新身份不应处于中止态");

        assert!(owner.claim_abort_(AbortCode_::IdleTimeout), "首次认领应当成功");
        assert!(!owner.claim_abort_(AbortCode_::IdleTimeout), "只允许认领一次");
        assert!(owner.is_aborted_());
        assert_eq!(owner.abort_reason_(), Option::Some(MuxError::IdleTimeout));
    }

    /// 测试连接级失败牵连的通知**压过**此前记下的子流级原因，且反向永远不成立。
    ///
    /// - 背景：连接正式判死之前往往已经发生过大面积子流级错误（空闲超时、建流超时），
    ///   应用需要知道的结论是「连接没了」；反过来，后到的子流级原因不能把已经写下的
    ///   连接级结论改回去——否则应用读到的原因取决于「谁最后写」，不可推理。
    /// - 手段：在同一个 owner 上按两种顺序各发布一次（`IdleTimeout` 与
    ///   `ConnFailed(Transport)`），每一步读一次 `notice_()` 与 `abort_reason_()`。
    /// - 判断：先 `IdleTimeout` 后 `ConnFailed` ⇒ 槽位变成 `ConnFailed`；先
    ///   `ConnFailed` 后 `IdleTimeout` ⇒ 槽位**不变**。
    #[test]
    fn conn_failed_notice_overrides_channel_level_reason() {
        // 顺序一：子流级 → 连接级（升级）。
        let owner = make_owner_();
        assert!(owner.publish_notice_(ChannelNotice::IdleTimeout));
        assert_eq!(owner.notice_(), Option::Some(ChannelNotice::IdleTimeout));
        assert!(
            owner.publish_notice_(ChannelNotice::ConnFailed(ConnCloseReason::Transport)),
            "连接级失败必须压过已经记下的子流级原因"
        );
        assert_eq!(
            owner.notice_(),
            Option::Some(ChannelNotice::ConnFailed(ConnCloseReason::Transport))
        );
        assert_eq!(
            owner.abort_reason_(),
            Option::Some(MuxError::ConnFailed(ConnCloseReason::Transport))
        );

        // 顺序二：连接级 → 子流级（不得降级，也不得改写载荷）。
        let owner = make_owner_();
        assert!(owner.publish_notice_(ChannelNotice::ConnFailed(ConnCloseReason::ProtocolError)));
        assert!(
            !owner.publish_notice_(ChannelNotice::IdleTimeout),
            "子流级原因不得覆盖连接级结论"
        );
        assert_eq!(
            owner.notice_(),
            Option::Some(ChannelNotice::ConnFailed(ConnCloseReason::ProtocolError))
        );

        // 同优先级：首个生效（类别不同也不改写）。
        let owner = make_owner_();
        assert!(owner.publish_notice_(ChannelNotice::ConnFailed(ConnCloseReason::Transport)));
        assert!(!owner.publish_notice_(ChannelNotice::ConnFailed(ConnCloseReason::PeerClosed)));
        assert_eq!(
            owner.notice_(),
            Option::Some(ChannelNotice::ConnFailed(ConnCloseReason::Transport))
        );
    }

    /// 测试「中止动作认领」与「应用读到的通知」是两件事：认领会发布通知，但连接级
    /// 通知**不需要**先认领中止动作（连接已死，逐条回 `CLOSE` 没有意义）。
    ///
    /// - 手段：只发布 `ConnFailed`（不认领），检查 `is_aborted_` 与 `abort_reason_`；
    ///   再认领 `IdleTimeout`，检查认领位与槽位的关系。
    /// - 判断：只发布连接级通知时 `is_aborted_` 仍为假、但 `abort_reason_` 已经给出
    ///   连接级失败；认领空闲超时不会把连接级结论改回去（上一个用例已覆盖，这里只钉
    ///   「认领会顺带发布通知」这一条）。
    #[test]
    fn notice_and_abort_claim_are_independent() {
        let owner = make_owner_();
        assert!(owner.publish_notice_(ChannelNotice::ConnFailed(ConnCloseReason::PeerClosed)));
        assert!(!owner.is_aborted_(), "连接级牵连不认领中止动作");
        assert_eq!(
            owner.abort_reason_(),
            Option::Some(MuxError::ConnFailed(ConnCloseReason::PeerClosed))
        );

        assert!(owner.claim_abort_(AbortCode_::IdleTimeout));
        assert!(owner.is_aborted_());
        assert_eq!(
            owner.abort_reason_(),
            Option::Some(MuxError::ConnFailed(ConnCloseReason::PeerClosed)),
            "认领空闲超时不得覆盖已经写下的连接级结论"
        );
    }

    /// 测试「两个方向都在协议层收尾」才认领释放，且只认领一次。
    ///
    /// 这是 T1 修掉的判据：**应用丢弃发送半边不算发送方向完成**——`drop(tx)` 只是
    /// 「不再写」，环里的字节还没上线，`FIN` 也没发；此时接收方向若已收尾，旧实现会
    /// 直接释放身份，把在途数据连同身份一起丢掉。
    ///
    /// - 手段：依次制造「应用丢两半」→「只发过 FIN」→「只收到对端 FIN / RESET」等
    ///   组合，观察 `is_done_` 与 `claim_release_`。
    /// - 判断：只有「本端 FIN 已发（或对端 RESET）」+「应用丢 rx（或对端 FIN）」
    ///   同时成立时才认为完成；`claim_release_` 第一次为真、第二次为假。
    #[test]
    fn release_requires_protocol_level_completion() {
        let owner = make_owner_();

        // 仅仅「应用丢了两半」不算完成：发送方向还欠 FIN / 排空。
        owner.set_app_tx_closed_();
        owner.set_app_rx_closed_();
        assert!(!owner.is_done_(), "只丢半边不算协议收尾");
        assert!(!owner.claim_release_(), "未完成时不得认领释放");

        // 发送方向真正完成，接收方向也已收尾 ⇒ 完成。
        owner.set_local_fin_sent_();
        assert!(owner.is_done_(), "FIN 已发 + 接收已收尾 = 完成");
        assert!(owner.claim_release_(), "第一次认领应当成功");
        assert!(owner.is_released_());
        assert!(!owner.claim_release_(), "只允许认领一次");
    }

    /// 测试对端的 `RESET` 让发送方向收尾、对端 `FIN` 让接收方向收尾。
    /// - 手段：分两个独立句柄，分别只置 `peer_reset_` 与只置 `peer_fin_`，
    ///   再补上各自的另一半。
    /// - 判断：`peer_reset_` 单独不能让接收方向收尾；`peer_fin_` 单独不能让发送方向
    ///   收尾；两者都到位时完成。
    #[test]
    fn peer_close_flags_cover_opposite_directions() {
        let by_reset = make_owner_();
        by_reset.set_peer_reset_();
        by_reset.set_app_rx_closed_();
        assert!(by_reset.is_done_(), "对端 RESET + 应用丢 rx = 完成");

        let by_fin = make_owner_();
        by_fin.set_peer_fin_();
        by_fin.set_local_fin_sent_();
        assert!(by_fin.is_done_(), "对端 FIN + 本端 FIN = 完成");
    }

    /// 测试 telegraph 发送队列的 FIFO 语义与「占用字节数」记账。
    /// - 手段：向空队列依次入队 `(11,3)`、`(12,5)`、`(13,0)`、`(14,7)`（每项是
    ///   「目的 dock + 载荷长度」）；每次入队后读 `len_` / `bytes_` / `peek_len_`，
    ///   再逐条出队并核对顺序与 `bytes_` 的回收。
    /// - 判断：`peek_len_` 始终给出**队头**（含目的地址）且不出队；`try_pop_` 按入队
    ///   顺序吐出这四项（含长度为 0 的空报文）；`bytes_` 恒等于「尚未出队各项长度之和」；
    ///   全部出队后 `len_` 与 `bytes_` 都归零、`peek_len_` 为 `None`。
    #[test]
    fn tg_len_queue_is_fifo_and_tracks_bytes() {
        let q = TgLenQueue_::new_();
        let entries = [
            (Dock::new(11u32), 3usize),
            (Dock::new(12u32), 5usize),
            (Dock::new(13u32), 0usize),
            (Dock::new(14u32), 7usize),
        ];
        let mut expected = 0usize;
        for (idx, entry) in entries.iter().enumerate() {
            assert!(
                q.try_push_(entry.0, entry.1).is_ok(),
                "空队列必须接受入队"
            );
            expected += entry.1;
            assert_eq!(q.len_(), idx + 1usize, "入队后条数应为 idx + 1");
            assert_eq!(q.bytes_(), expected, "bytes_ 必须等于尚未出队各项长度之和");
            assert_eq!(
                q.peek_len_(),
                Option::Some(entries[0]),
                "peek 必须始终给出队头（含目的地址）且不出队"
            );
            assert_eq!(q.len_(), idx + 1usize, "peek 不得改变条数");
        }
        for entry in entries {
            assert_eq!(
                q.try_pop_(),
                Option::Some(entry),
                "出队顺序必须是入队顺序，且目的地址随条目一起回来"
            );
            expected -= entry.1;
            assert_eq!(q.bytes_(), expected, "出队后 bytes_ 必须扣掉该项");
        }
        assert_eq!(q.len_(), 0usize);
        assert_eq!(q.bytes_(), 0usize);
        assert_eq!(q.peek_len_(), Option::None, "空队列的 peek 必须是 None");
        assert_eq!(q.try_pop_(), Option::None, "空队列的出队必须是 None");
    }

    /// 测试长度队列**满了之后如实拒绝**、`clear_` 能一次清空。
    /// - 手段：连续入队 `K_TG_LEN_QUEUE` 个长度（恰好填满），再入队一个；
    ///   随后 `clear_` 并核对状态。
    /// - 判断：填满后 `is_full_` 为真；再来一个返回 `Err(原值)`（长度未被消费）；
    ///   `clear_` 之后 `len_` / `bytes_` 都归零、`is_full_` 为假。
    #[test]
    fn tg_len_queue_rejects_when_full_and_clears() {
        let q = TgLenQueue_::new_();
        for _ in 0..K_TG_LEN_QUEUE {
            assert!(
                q.try_push_(Dock::new(1u32), 1usize).is_ok(),
                "填满之前都应当接受"
            );
        }
        assert!(q.is_full_(), "填满后必须报告已满");
        assert_eq!(
            q.try_push_(Dock::new(1u32), 9usize),
            Result::Err(9usize),
            "满时拒绝并原样带回长度"
        );
        assert_eq!(q.len_(), K_TG_LEN_QUEUE);
        q.clear_();
        assert_eq!(q.len_(), 0usize);
        assert_eq!(q.bytes_(), 0usize);
        assert!(!q.is_full_());
    }
}
