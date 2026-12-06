//! 发送半边的三个 step 函数与进度等待。

use core::{
    future::poll_fn,
    task::{Context, Poll},
};

use abs_buff::{
    Demand,
    TrBuffTryWrite,
};
use abs_cancel::TrCancellationToken;
use anylr::SomeOf;
use buffex::ring::ProducerError;
use gen_mcf2::gen_may_cancel_future;

use crate::{
    connection::{
        TrConnCfg,
        session_,
    },
    x_deps::{abs_buff, abs_cancel, anylr, buffex, gen_mcf2},
};

use super::ChannelTx;

/// [`TrBuffWrite::write_async`] 的 step 函数：等发送环空出空间，同时观察子流终局。
///
/// # 为什么不能只等环
///
/// `buffex` 的生产端 park 只在「消费端推进读指针」或「消费端被显式关闭」时醒来。
/// 对端 `RESET` 走的是「摘本地写表」路径，而摘表只是 drop 环读端——按 `buffex` 的
/// 契约，drop **不置关闭位、也不唤醒对端**。空闲超时虽然会显式关闭发送环消费端，
/// 但那一步要由**复用循环**执行；复用循环若正卡在传输写上，就永远执行不到。
/// 两种情形下应用写者都会永久挂起。
///
/// 本函数因此把「等环空间」与「子流终局」放在同一次 park 里：
///
/// - 子流已中止（空闲超时 / 连接级失败）或对端 `RESET` ⇒ `Closing`，**即使环里
///   还有空间**也不接受新数据：发送方向已经终止，写进去的字节永远送不到对端；
/// - 否则环给出段 / 错误 ⇒ 原样返回；
/// - 两者都没有 ⇒ 同时登记环的等待槽与 `tx_progress_` 通知槽。
///
/// [`ChannelState_::notify_both_progress_`]: crate::connection::owner_::ChannelState_::notify_both_progress_
#[gen_may_cancel_future(ChannelTxWrite, pub, new(pub(super)))]
async fn channel_tx_write_async_<'f, C, K>(
    tx: &'f mut ChannelTx<C>,
    demand: &'f Demand<usize>,
    cancel: K,
) -> SomeOf<<ChannelTx<C> as TrBuffTryWrite<u8>>::SegmMut<'f>, ProducerError<usize>>
where
    C: TrConnCfg + 'f,
    K: TrCancellationToken,
{
    let ChannelTx { ring_, owner_, .. } = tx;
    let mut write_fut = core::pin::pin!(core::future::IntoFuture::into_future(
        ring_.write_async(demand)
    ));
    let mut cancel_fut = core::pin::pin!(cancel.child_token().cancellation());
    poll_fn(|cx| {
        if core::future::Future::poll(cancel_fut.as_mut(), cx).is_ready() {
            return Poll::Ready(SomeOf::new_right(ProducerError::Cancelled));
        }
        loop {
            // 本端拆流 / 连接级失败 / 对端 `RESET`：发送方向已经终止，环里即使还有
            // 空间也不再接受新数据——这些字节永远送不到对端。
            if owner_.abort_reason_().is_some() || owner_.is_peer_reset_() {
                return Poll::Ready(SomeOf::new_right(ProducerError::Closing));
            }
            if let Poll::Ready(outcome) = core::future::Future::poll(write_fut.as_mut(), cx) {
                return Poll::Ready(outcome);
            }
            match owner_.tx_progress_poll_wait_(cx) {
                Poll::Ready(()) => continue,
                Poll::Pending => return Poll::Pending,
            }
        }
    })
    .await
}

/// [`TrBuffFlush::flush_async`] 的 step 函数：等「发送环已排空」。
///
/// # 完成判据
///
/// 环内积压归零（[`ChannelTx::tx_drained_`]），或发送方向进入终局
/// （[`ChannelTx::tx_terminated_`]）——后者按 `Err(Closing)` 返回，因为那时剩余的
/// 字节已经不可能再被送出去。
///
/// # 取消
///
/// 等待期间可在任意 `await` 点被取消令牌打断，返回
/// [`ProducerError::Cancelled`]。取消**不**回滚已经封口 / 已经排空的部分：本函数
/// 只观察进度，不改协议状态。
#[gen_may_cancel_future(ChannelTxFlush, pub, new(pub(super)))]
async fn channel_tx_flush_async_<'f, C, K>(
    tx: &'f mut ChannelTx<C>,
    cancel: K,
) -> Result<(), ProducerError<usize>>
where
    C: TrConnCfg + 'f,
    K: TrCancellationToken,
{
    // 先补一次「发送环可能有数据」的提醒：本函数**不写入任何字节**，而写循环完全
    // 可能正 park 在事件通道上（应用上一次提交之后它已经排空并睡下）。
    tx.notify_tx_ready_();
    wait_tx_progress_(tx, &cancel, ChannelTx::<C>::tx_flush_ready_).await
}

/// [`TrBuffFlush::close_async`] 的 step 函数：封口并等 `CLOSE(FIN)` 上线。
///
/// 封口动作本身是同步且幂等的（[`ChannelTx::seal_tx_`]），因此它与 `drop` 走的是
/// 完全相同的一步；本函数额外的价值只有一个——**等到那条 `FIN` 真的写进传输**
/// （或等到它不可能再上线）。
///
/// # 取消
///
/// 等待期间被取消时返回 [`ProducerError::Cancelled`]；**封口本身已经完成**，不会
/// 因为调用方取消而撤销（这与「丢弃 future 即取消一次读 / 写」不同：封口是状态迁移，
/// 不是一次可回滚的提交）。
#[gen_may_cancel_future(ChannelTxClose, pub, new(pub(super)))]
async fn channel_tx_close_async_<'f, C, K>(
    tx: &'f mut ChannelTx<C>,
    cancel: K,
) -> Result<(), ProducerError<usize>>
where
    C: TrConnCfg + 'f,
    K: TrCancellationToken,
{
    tx.seal_tx_();
    wait_tx_progress_(tx, &cancel, ChannelTx::<C>::tx_close_ready_).await
}

/// 等发送方向的下一次进展，直到 `ready` 给出结论。
///
/// # 为什么用 `poll_fn` 而不是「先查状态、再 await」
///
/// 「查状态」与「登记等待」之间必须没有缝：通知可能恰好**落在这两者之间**。等待槽
/// 的 `pending_` 位是**持久**的（`ChannelState_::tx_progress_poll_wait_` 先消费
/// 它、再登记、登记后复检），因此循环写成「复检 → 登记 → 复检」就不会丢唤醒。
///
/// # 取消
///
/// 每一次挂起都与调用方的取消令牌竞争（[`race_cancel_`]）：调用方取消时返回
/// [`ProducerError::Cancelled`]，而不是把等待留在槽里。
async fn wait_tx_progress_<C, K, F>(
    tx: &ChannelTx<C>,
    cancel: &K,
    ready: F,
) -> Result<(), ProducerError<usize>>
where
    C: TrConnCfg,
    K: TrCancellationToken,
    F: Fn(&ChannelTx<C>) -> Option<Result<(), ProducerError<usize>>>,
{
    let wait = poll_fn(|cx: &mut Context<'_>| loop {
        if let Option::Some(result) = ready(tx) {
            return Poll::Ready(result);
        }
        match tx.owner_.tx_progress_poll_wait_(cx) {
            // 有进展：回到循环顶部按最新状态复检。
            Poll::Ready(()) => continue,
            Poll::Pending => return Poll::Pending,
        }
    });
    match session_::race_cancel_(cancel, wait).await {
        Option::Some(result) => result,
        Option::None => Result::Err(ProducerError::Cancelled),
    }
}

