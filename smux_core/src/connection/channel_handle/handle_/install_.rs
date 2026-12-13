use core::{
    alloc::AllocatorClone,
    future::poll_fn,
    mem::MaybeUninit,
};

use abs_cancel::TrCancellationToken;
use abs_mm::res_man::{TrAllocBy, TrUnique};

use super::HandleError;

use crate::{
    connection::{
        Dock, EstablishRole_, MainLoopErr_, MainLoopReply_, MainLoopRequest_, MuxConnection, MuxError,
        TcsAbandonGuard_, Tcs_, TrConnAllocCfg, TrConnCfg,
        channel_half::{ChannelRx, ChannelTx, ChannelTxInit_},
        owner_::ChannelOwner_,
        ring_::{RingBuildErr, new_buffered_channel_with},
        signal_::{ReadAttach_, WriteAttach_},
        slot_::PushErr_,
    },
    flow_ctrl::{
        Credit, TrFlowCtrlPolicy,
    },
    metrics::TrMetricsSink,
    x_deps::{abs_cancel, abs_mm},
};

/// 建流最终裁决的产物。
pub(super) struct InstallOutcome_<C>
where
    C: TrConnCfg,
{
    /// 应用侧发送半边。
    pub(super) tx_: ChannelTx<C>,

    /// 应用侧接收半边。
    pub(super) rx_: ChannelRx<C>,

    /// 本端要通告的初始接收窗口。
    pub(super) initial_: Credit,

    /// 因写侧 inbox 满而待补投的 `Attach`。
    pub(super) pending_w_: Option<WriteAttach_<crate::connection::ConnAllocCfg_<C>>>,

    /// 因读侧 inbox 满而待补投的 `Attach`。
    pub(super) pending_r_: Option<ReadAttach_<crate::connection::ConnAllocCfg_<C>>>,
}

/// 建流最终裁决的公共部分：按调用方给的缓冲建两条环、把会话侧半部交给两个循环，
/// 并把**登记身份时建立的共享状态**安装上窗口参数。
pub(super) fn install_channel_<C, B>(
    conn: &MuxConnection<C>,
    local: Dock,
    remote: Dock,
    owner: ChannelOwner_<crate::connection::ConnChanOwnerAlloc_<C>>,
    tx_buff: B,
    mut rx_buff: B,
) -> Result<InstallOutcome_<C>, HandleError>
where
    C: TrConnCfg,
    B: 'static
        + TrUnique<Item = [MaybeUninit<u8>]>
        + TrAllocBy<Alloc: AllocatorClone>
        + Send + Sync,
{
    let core = conn.core_();
    let policy = core.config_().policy();
    let rx_cap = rx_buff.deref_mut().len();

    // 本端接收窗口由**接收环容量**决定；发送窗口先按同一初值起算，随后被对端 `OPEN`
    // 的通告覆盖。窗口参数安装进**随身份一起建立**的共享状态里。
    let initial = policy.initial_window(rx_cap);
    // 发送环的临界水位：与接收侧同源（`容量 × 1/N`）。发送环容量与接收环同批给出，
    // 用同一个 `initial` 即可。
    let backlog = initial / policy.critical_denominator().max(1u32);
    owner.install_(policy, rx_cap);
    // 建流那次通告就是初始窗口：先记为「已通告」，此后 `should_report_` 只在窗口真的
    // 变化时才产出新快照。
    owner.flow_().recv_window().report();

    // 两条环：应用写 / 循环读的是发送环，循环写 / 应用读的是接收环。
    // 环被拒（容量非法）或块分配失败时**投一条释放消息**（不取锁）：身份由核心在
    // 下一轮 drain 里归还。
    // 环存储由调用方交出（`prepare`），环控制块按**子流寿命**进身份节点槽位。
    let ring_block_alloc = core.reg_().identity_node_alloc_();
    let (tx_w, tx_r) = match new_buffered_channel_with(tx_buff, ring_block_alloc.clone()) {
        Result::Ok(pair) => pair,
        Result::Err(err) => {
            // 收尾交给 `abort_pending_` 的 retired 位路径（R9）：它会按「对端是否
            // 已经知道这条子流」决定回 `REJECT` 还是撤销预留。这里**不能**先投
            // `ReleaseChannel`——身份一旦转成 `WaitClose`，retired 扫描就再也看不到它，
            // 对端会永远收不到 `REJECT`。
            return Result::Err(match err {
                RingBuildErr::Capacity(_) => HandleError::RingRejected,
                RingBuildErr::Alloc => HandleError::AllocationFailed,
            });
        }
    };
    let (rx_w, rx_r) = match new_buffered_channel_with(rx_buff, ring_block_alloc) {
        Result::Ok(pair) => pair,
        Result::Err(err) => {
            // 收尾交给 `abort_pending_` 的 retired 位路径（R9）：它会按「对端是否
            // 已经知道这条子流」决定回 `REJECT` 还是撤销预留。这里**不能**先投
            // `ReleaseChannel`——身份一旦转成 `WaitClose`，retired 扫描就再也看不到它，
            // 对端会永远收不到 `REJECT`。
            return Result::Err(match err {
                RingBuildErr::Capacity(_) => HandleError::RingRejected,
                RingBuildErr::Alloc => HandleError::AllocationFailed,
            });
        }
    };

    // **半部交给循环**：写 / 读各一条内联 inbox。inbox 满时把 `Attach` 带回去，
    // 由 `accept_async` 的异步阶段补投（背压）；inbox 已关闭（循环退出）才报错。
    let reg = core.reg_();
    let pair = (local, remote);
    let pending_w_ = match reg.try_push_write_attach_(WriteAttach_::new_(
        pair,
        owner.clone(),
        tx_r,
    )) {
        Result::Ok(()) => Option::None,
        Result::Err(attach) => {
            if reg.is_write_inbox_closed_() {
                let Some((_, _, mut reader_)) = attach.into_parts_() else {
                    return Result::Err(HandleError::Mux(MuxError::Closed));
                };
                reader_.close();
                return Result::Err(HandleError::Mux(attach_closed_reason_(&owner, conn)));
            }
            // 单元测试专用的无循环连接：没有消费者，直接放弃投递（旧行为）。
            if cfg!(test) {
                Option::None
            } else {
                Option::Some(attach)
            }
        }
    };
    let pending_r_ = match reg.try_push_read_attach_(ReadAttach_::new_(
        pair,
        owner.clone(),
        rx_w,
    )) {
        Result::Ok(()) => Option::None,
        Result::Err(attach) => {
            if reg.is_read_inbox_closed_() {
                let Some((_, _, mut writer_)) = attach.into_parts_() else {
                    return Result::Err(HandleError::Mux(MuxError::Closed));
                };
                writer_.close();
                return Result::Err(HandleError::Mux(attach_closed_reason_(&owner, conn)));
            }
            if cfg!(test) {
                Option::None
            } else {
                Option::Some(attach)
            }
        }
    };

    // 子流到这里才算**建成**：两条环已建好、两侧半部已交给（或待补投给）循环。上报点
    // 必须在这里，而不是登记身份时——登记时既没有环，也还没有任何线上痕迹（见
    // `channel_handle` 模块文档「`accept_async` 是唯一提交点」）。
    conn.core_()
        .config_()
        .metrics()
        .on_channel_opened(local, remote);

    Result::Ok(InstallOutcome_ {
        tx_: ChannelTx::new_(ChannelTxInit_ {
            ring_: tx_w,
            owner_: owner.clone(),
            conn_: conn.clone(),
            local_dock_: local,
            remote_dock_: remote,
            backlog_: backlog,
        }),
        rx_: ChannelRx::new_(rx_r, owner, conn.clone(), local, remote),
        initial_: initial,
        pending_w_,
        pending_r_,
    })
}

/// `Attach` 投递失败（inbox 已关闭）时的连接级原因。
fn attach_closed_reason_<C>(
    owner: &ChannelOwner_<crate::connection::ConnChanOwnerAlloc_<C>>,
    conn: &MuxConnection<C>,
) -> MuxError
where
    C: TrConnCfg,
{
    match owner.abort_reason_() {
        Option::Some(reason) => reason,
        Option::None => match conn.core_().reg_().fail_kind_() {
            Option::Some(kind) => MuxError::ConnFailed(kind),
            Option::None => MuxError::Closed,
        },
    }
}

/// 把建流时因 inbox 满而带回来的 `Attach` 补投出去（背压、可取消）。
pub(super) async fn attach_channel_async_<C, K>(
    conn: &MuxConnection<C>,
    pending_w: Option<WriteAttach_<crate::connection::ConnAllocCfg_<C>>>,
    pending_r: Option<ReadAttach_<crate::connection::ConnAllocCfg_<C>>>,
    cancel: K,
) -> Result<(), HandleError>
where
    C: TrConnCfg,
    K: TrCancellationToken,
{
    let reg = conn.core_().reg_();
    if let Option::Some(attach) = pending_w {
        match reg
            .push_write_attach_async_(attach, cancel.child_token())
            .await
        {
            Result::Ok(()) => {}
            Result::Err(PushErr_::Closed(attach)) => {
                let Some((_, _, mut reader_)) = attach.into_parts_() else {
                    return Result::Err(HandleError::Mux(MuxError::Closed));
                };
                reader_.close();
                return Result::Err(HandleError::Mux(MuxError::Closed));
            }
            Result::Err(PushErr_::Cancelled(attach)) => {
                let Some((_, _, mut reader_)) = attach.into_parts_() else {
                    return Result::Err(HandleError::Mux(MuxError::Closed));
                };
                reader_.close();
                return Result::Err(HandleError::Cancelled);
            }
        }
    }
    if let Option::Some(attach) = pending_r {
        match reg
            .push_read_attach_async_(attach, cancel.child_token())
            .await
        {
            Result::Ok(()) => {}
            Result::Err(PushErr_::Closed(attach)) => {
                let Some((_, _, mut writer_)) = attach.into_parts_() else {
                    return Result::Err(HandleError::Mux(MuxError::Closed));
                };
                writer_.close();
                return Result::Err(HandleError::Mux(MuxError::Closed));
            }
            Result::Err(PushErr_::Cancelled(attach)) => {
                let Some((_, _, mut writer_)) = attach.into_parts_() else {
                    return Result::Err(HandleError::Mux(MuxError::Closed));
                };
                writer_.close();
                return Result::Err(HandleError::Cancelled);
            }
        }
    }
    Result::Ok(())
}

/// 等一个「只表示受理」的请求完成（`MainReply_::Unit`）。
async fn wait_unit_<C>(waiter: &crate::connection::TcsReply_<C>) -> Result<(), HandleError>
where
    C: TrConnAllocCfg + 'static,
{
    match poll_fn(|cx| waiter.poll_wait_(cx)).await {
        Option::Some(Result::Ok(MainLoopReply_::Unit)) => Result::Ok(()),
        Option::Some(Result::Err(MainLoopErr_::Mux(err))) => Result::Err(HandleError::Mux(err)),
        Option::Some(Result::Err(MainLoopErr_::Reserve(_))) | Option::None => {
            Result::Err(HandleError::Cancelled)
        }
        Option::Some(Result::Ok(_)) => Result::Err(HandleError::Mux(MuxError::Closed)),
    }
}

/// 提交一次 `Accept` 裁决并等 main 把 `OPEN` / `ACCEPT` 写进公共 TX。
pub(super) async fn submit_accept_<C, K>(
    conn: &MuxConnection<C>,
    local: Dock,
    remote: Dock,
    owner: ChannelOwner_<crate::connection::ConnChanOwnerAlloc_<C>>,
    role_: EstablishRole_,
    initial_window: Credit,
    cancel: K,
) -> Result<(), HandleError>
where
    C: TrConnCfg,
    K: TrCancellationToken,
{
    let Result::Ok(tcs) = Tcs_::new_(conn.core_().reg_().arena_()) else {
        return Result::Err(HandleError::Mux(MuxError::Closed));
    };
    let waiter = tcs.clone();
    let _abandon = TcsAbandonGuard_::new_(&waiter);
    conn.core_()
        .control_()
        .submit_async_(
            MainLoopRequest_::Accept {
                local_dock: local,
                remote_dock: remote,
                owner,
                role_,
                initial_window,
                reply: tcs,
            },
            cancel.child_token(),
        )
        .await
        .map_err(|err| match err {
            PushErr_::Closed(_) => HandleError::Mux(MuxError::Closed),
            PushErr_::Cancelled(_) => HandleError::Cancelled,
        })?;
    wait_unit_(&waiter).await
}

/// 提交一次 `Reject` 裁决并等 main 写 `REJECT` / 释放身份。
pub(super) async fn submit_reject_<C, K>(
    conn: &MuxConnection<C>,
    local: Dock,
    remote: Dock,
    owner: ChannelOwner_<crate::connection::ConnChanOwnerAlloc_<C>>,
    role_: EstablishRole_,
    cancel: K,
) -> Result<(), HandleError>
where
    C: TrConnCfg,
    K: TrCancellationToken,
{
    let Result::Ok(tcs) = Tcs_::new_(conn.core_().reg_().arena_()) else {
        return Result::Err(HandleError::Mux(MuxError::Closed));
    };
    let waiter = tcs.clone();
    let _abandon = TcsAbandonGuard_::new_(&waiter);
    conn.core_()
        .control_()
        .submit_async_(
            MainLoopRequest_::Reject {
                local_dock: local,
                remote_dock: remote,
                owner,
                role_,
                reply: tcs,
            },
            cancel.child_token(),
        )
        .await
        .map_err(|err| match err {
            PushErr_::Closed(_) => HandleError::Mux(MuxError::Closed),
            PushErr_::Cancelled(_) => HandleError::Cancelled,
        })?;
    wait_unit_(&waiter).await
}

