use core::{
    alloc::AllocatorClone,
    mem::MaybeUninit,
};

use abs_buff::{TrBuffWrite, convert::IntoBuffRead};
use abs_mm::res_man::{TrAllocBy, TrUnique};
use abs_smux::chan::{
    RingBuffAlloc, TrChannelHalf, TrChannelHandle, TrPrepareRing,
};

use crate::{
    connection::{
        Dock, MuxConnection, MuxError, TrConnCfg,
        channel_half::{ChannelRx, ChannelTx},
        owner_::ChannelOwner_,
        signal_::{ReadAttach_, WriteAttach_},
        pending_msg_::PendingMsgApp_,
    },
    flow_ctrl::{
        Credit, FlowCtrlError,
    },
    x_deps::{abs_buff, abs_mm, abs_smux},
};

/// [`TrChannelHandle`](abs_smux::chan::TrChannelHandle) 的错误类型
/// （`accept_async` / `reject_async` 共用）。
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum HandleError {
    /// **拒绝接受**调用方给出的环内存：大小不合用。
    #[error("调用方给出的环内存大小不合用，已拒绝接受")]
    RingRejected,

    /// 对端拒绝建立这条子流（`accept_async` 的发起方一侧）。
    #[error("对端拒绝建立这条子流")]
    Refused,

    /// 由连接管理内存时，底层分配器分配失败。
    #[error("由连接管理内存时，底层分配器分配失败")]
    AllocationFailed,

    /// 流控失败（窗口违例或计数溢出）。
    #[error("流控失败")]
    FlowCtrl(FlowCtrlError),

    /// 本次操作被取消。
    ///
    /// 在建流裁决（`accept` / `reject`）上，取消**不是「什么都不做」**：只要本端已经
    /// 参与过这条子流的建流（发出过 `OPEN`，或收到过对端的 `OPEN`），连接就已经向对端
    /// 宣告了 `REJECT` 并释放身份——否则对端会永久悬在等裁决上。
    #[error("本次操作被取消")]
    Cancelled,

    /// 连接级失败：`Display` 用内层文案，`source` 指回内层（`?` 亦直通）。
    #[error("{0}")]
    Mux(#[from] MuxError),
}

/// 一个入向建流请求的待决句柄。
///
/// **不借用连接**：自己持有一份 [`MuxConnection`] 克隆，因此生命周期参数从公开
/// 类型上消失，可以存进结构体、可以从函数返回。
/// 建流时因 inbox 满而待补投的两侧 `Attach`。
type PendingAttach_<C> = (
    Option<WriteAttach_<crate::connection::ConnAllocCfg_<C>>>,
    Option<ReadAttach_<crate::connection::ConnAllocCfg_<C>>>,
);

/// 「接受」这一步的产物：该 channel 的收发半边，或一个连接错误。
type AcceptOutcomeProj_<C> = Result<(ChannelTx<C>, ChannelRx<C>), HandleError>;

pub struct ChannelHandle<C>
where
    C: TrConnCfg,
{
    /// 连接智能指针：`accept_async` 用它建子流环并登记会话侧半部。
    conn_: MuxConnection<C>,

    /// 本端 dock。
    local_dock_: Dock,

    /// 对端 dock。
    remote_dock_: Dock,

    /// 本端是否为**发起方**（[`open_channel_async`] 产出）。
    is_initiator_: bool,

    /// app 侧建流期 message ring（写 outgoing / 读 incoming）。
    ///
    /// P3.1b 起 `main_loop` 从这里读 `OPEN` message / welcome，应用从 incoming 读
    /// 对端 message；本轮先随句柄保活。
    #[allow(dead_code, reason = "P3.1b 起由 main / read_message_async 读取")]
    msg_: PendingMsgApp_,

    /// 这条子流的**共享原子状态句柄**。
    ///
    /// 它在**登记身份**（`reserve_channel_` / `reserve_inbound_`）时建立，句柄随
    /// `ChannelHandle` 一路持有到 `accept_async`，因此「状态与身份同寿命」在这一侧
    /// 就是「句柄与句柄同寿命」。窗口参数直到 `accept_async` 拿到环容量才安装。
    accepted_owner_: ChannelOwner_<crate::connection::ConnChanOwnerAlloc_<C>>,

    /// 接受后本端要通告的**接收窗口**（由接收环实际容量算出）。
    accepted_initial_window_: Credit,

    /// 是否已经裁决完毕（接受 / 拒绝 / 已拆）。
    settled_: bool,

    /// 建环时因 inbox 满而**未能投递**的 `Attach`；由 `accept_async` 在异步上下文里
    /// 补投（背压）。两边都为 `None` 是正常路径。
    pending_attach_: Option<PendingAttach_<C>>,
}

impl<C> ChannelHandle<C>
where
    C: TrConnCfg,
{
    /// 由连接、dock 对与**登记身份时建立的共享状态句柄**构造**响应方**句柄
    /// （只允许 `income_async` 调用）。
    pub(crate) fn new_(
        conn: MuxConnection<C>,
        local_dock: Dock,
        remote_dock: Dock,
        owner: ChannelOwner_<crate::connection::ConnChanOwnerAlloc_<C>>,
        msg_: PendingMsgApp_,
    ) -> Self {
        ChannelHandle {
            conn_: conn,
            local_dock_: local_dock,
            remote_dock_: remote_dock,
            is_initiator_: false,
            msg_,
            accepted_owner_: owner,
            accepted_initial_window_: 0u32 as Credit,
            settled_: false,
            pending_attach_: Option::None,
        }
    }

    /// 由连接、dock 对、共享状态句柄与开场消息构造**发起方**句柄。
    pub(crate) fn new_initiator_(
        conn: MuxConnection<C>,
        local_dock: Dock,
        remote_dock: Dock,
        owner: ChannelOwner_<crate::connection::ConnChanOwnerAlloc_<C>>,
        msg_: PendingMsgApp_,
    ) -> Self {
        ChannelHandle {
            conn_: conn,
            local_dock_: local_dock,
            remote_dock_: remote_dock,
            is_initiator_: true,
            msg_,
            accepted_owner_: owner,
            accepted_initial_window_: 0u32 as Credit,
            settled_: false,
            pending_attach_: Option::None,
        }
    }
}

/// 未裁决就丢弃句柄 = **放弃建立**。
///
/// P4 起只置位 + 唤醒 `main_loop`（不再在 `Drop` 里投 `SessionEvent_`）：发起方 /
/// 响应方的收尾动作由 `main_loop` 的 retired 扫描按角色落实（设计稿 §6.7）。
/// 应用侧建流期 message ring 随本句柄字段一并释放。
impl<C> Drop for ChannelHandle<C>
where
    C: TrConnCfg,
{
    fn drop(&mut self) {
        if self.settled_ {
            return;
        }
        self.accepted_owner_.set_handle_retired_();
        self.conn_
            .core_()
            .control_()
            .raise_main_hint_(crate::connection::HINT_MAIN_RETIRED);
    }
}

/// 裁决**显式失败**时的收尾：按**角色**把这条待决子流收拾干净。
///
/// 只由 `accept_async` 的失败分支调用（建环失败 / attach 失败 / 提交被拒 / 取消）；
/// 应用直接丢弃句柄走的是 [`ChannelHandle::Drop`] 的 retired 位，不经过这里。
///
/// **不取注册表锁**：身份表改动一律投成 [`SessionEvent_`]，由核心执行者 drain 后
/// 落实。协议帧（响应方的 `REJECT`）本来就是投事件，保持原样。
fn abort_pending_<C>(
    ctl: &crate::connection::ControlState_<crate::connection::ConnAllocCfg_<C>>,
    owner: &ChannelOwner_<crate::connection::ConnChanOwnerAlloc_<C>>,
) where
    C: TrConnCfg,
{
    // R9：**不投队列、不投控制帧**。只置「未裁决放弃」位 + raise 合并提示，由
    // `main_loop` 的 retired 扫描按「对端是否知道这条子流」决定撤销预留还是回
    // `REJECT` + 拆流宽限（设计稿 §6.7）。
    owner.set_handle_retired_();
    ctl.raise_main_hint_(crate::connection::HINT_MAIN_RETIRED);
}

impl<C> ChannelHandle<C>
where
    C: TrConnCfg,
{
    /// 「接受」这一步：把调用方交出的两块缓冲建两条环，并把会话侧半部交给两个循环。
    ///
    /// `B` 是**调用方当场给出的** ring 存储智能指针类型；它不来自配置，因此同一条
    /// 连接上不同子流可以用不同的 `B`（见 `ring_` 模块）。
    fn accept_prepare_<B, P>(&mut self, prepare: P) -> AcceptOutcomeProj_<C>
    where
        B: 'static
            + TrUnique<Item = [MaybeUninit<u8>]>
            + TrAllocBy<Alloc: AllocatorClone>
            + Send + Sync,
        P: TrPrepareRing<B, u8>,
    {
        self.accept_buffs_::<B>(prepare.prepare())
    }

    /// 已经拿到两块 `B` 之后的公共安装逻辑。
    ///
    /// **不取任何锁**：建环与注册表登记都在这里完成不了——注册表登记挪到 step 函数
    /// （那里才有可取消的异步上下文）。因此本函数只做纯本地构造。
    fn accept_buffs_<B>(
        &mut self,
        buffs: RingBuffAlloc<B, u8>,
    ) -> AcceptOutcomeProj_<C>
    where
        B: 'static
            + TrUnique<Item = [MaybeUninit<u8>]>
            + TrAllocBy<Alloc: AllocatorClone>
            + Send + Sync,
    {
        let conn = self.conn_.clone();
        let local = self.local_dock_;
        let remote = self.remote_dock_;

        let RingBuffAlloc { tx_buff, rx_buff, .. } = buffs;

        // 建环 + 安装窗口参数（纯本地；注册表登记在身份登记时已经完成）。
        let outcome = install_channel_::<C, B>(
            &conn,
            local,
            remote,
            self.accepted_owner_.clone(),
            tx_buff,
            rx_buff,
        )?;
        self.accepted_initial_window_ = outcome.initial_;
        self.pending_attach_ = match (outcome.pending_w_, outcome.pending_r_) {
            (Option::None, Option::None) => Option::None,
            (w, r) => Option::Some((w, r)),
        };
        Result::Ok((outcome.tx_, outcome.rx_))
    }

    /// 本条子流**为什么停下来**（若它不是被对端正常关闭的）。
    ///
    /// # 什么时候会有值
    ///
    /// 两档，与 [`ChannelTx::abort_reason`](super::ChannelTx::abort_reason) 同源
    /// （读的是同一份共享状态）：[`MuxError::ConnFailed`]（**连接级失败牵连**，压过
    /// 子流级原因）与 [`MuxError::IdleTimeout`]（`max_channel_timeout` 到点）。
    /// 后者覆盖两个阶段：
    ///
    /// - **建流尚未裁决**（本句柄还没走过 `accept_async` / `reject_async`）：计时循环
    ///   已经向对端回过 `REJECT` 并释放了身份，同时把原因留在这里；之后调用方无论是
    ///   走 `accept_async` 还是
    ///   `reject_async`，都会**直接拿到这个超时错误**，而不是一个语义含糊的
    ///   `Closed`（或一次注定失败的成功）。
    /// - **已裁决之后**：与 [`ChannelTx::abort_reason`](super::ChannelTx::abort_reason)
    ///   同源——两者读的是同一份共享状态，因此两条路得到的结论一致。
    pub fn abort_reason(&self) -> Option<MuxError> {
        self.accepted_owner_.abort_reason_()
    }
}

impl<C> TrChannelHandle<C, u8> for ChannelHandle<C>
where
    C: TrConnCfg,
{
    type Err = HandleError;

    type Tx = ChannelTx<C>;
    type Rx = ChannelRx<C>;

    type AcceptAsync<'f, R, B, P> = MuxAcceptAsync<'f, 'f, C, R>
    where
        Self: 'f,
        R: 'f + IntoBuffRead<u8>,
        B: 'static
            + TrUnique<Item = [MaybeUninit<u8>]>
            + TrAllocBy<Alloc: AllocatorClone>
            + Send + Sync,
        P: TrPrepareRing<B, u8>;

    type RejectAsync<'f, R> = MuxRejectAsync<'f, 'f, C, R>
    where
        Self: 'f,
        R: 'f + IntoBuffRead<u8>;

    type MessageAsync<'f, W> = MuxReadMessageAsync<'f, 'f, C, W>
    where
        Self: 'f,
        W: 'f + TrBuffWrite<u8>;

    fn accept_async<'f, R, B, P>(
        &'f mut self,
        welcome: R,
        prepare: P,
    ) -> Self::AcceptAsync<'f, R, B, P>
    where
        R: 'f + IntoBuffRead<u8>,
        B: 'static
            + TrUnique<Item = [MaybeUninit<u8>]>
            + TrAllocBy<Alloc: AllocatorClone>
            + Send + Sync,
        P: TrPrepareRing<B, u8>,
    {
        let accept_result = self.accept_prepare_::<B, P>(prepare);
        if accept_result.is_err() {
            self.settled_ = true;
            abort_pending_::<C>(
                self.conn_.core_().control_(),
                &self.accepted_owner_,
            );
        }
        MuxAcceptAsync::new(self, welcome, accept_result)
    }

    fn reject_async<'f, R>(
        &'f mut self,
        reason: R,
    ) -> Self::RejectAsync<'f, R>
    where
        R: 'f + IntoBuffRead<u8>,
    {
        MuxRejectAsync::new(self, reason)
    }

    fn read_message_async<'f, W>(&'f mut self, sink: &'f mut W) -> Self::MessageAsync<'f, W>
    where
        W: 'f + TrBuffWrite<u8>,
    {
        MuxReadMessageAsync::new(self, sink)
    }
}

impl<C> TrChannelHalf<C, u8> for ChannelHandle<C>
where
    C: TrConnCfg,
{
    fn local_dock(&self) -> C::Dock {
        self.local_dock_
    }

    fn remote_dock(&self) -> C::Dock {
        self.remote_dock_
    }

    fn is_tx_closed(&self) -> bool {
        false
    }

    fn is_rx_closed(&self) -> bool {
        false
    }
}

mod install_;
mod step_;

use install_::install_channel_;
use step_::{MuxAcceptAsync, MuxReadMessageAsync, MuxRejectAsync};
