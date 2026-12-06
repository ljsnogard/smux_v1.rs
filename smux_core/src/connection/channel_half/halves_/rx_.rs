use core::{
    future::poll_fn,
    task::{Context, Poll},
};

use abs_buff::{
    Demand,
    TrBuffRead, TrBuffTryRead,
    buffer::TrConsumerState,
};
use abs_cancel::TrCancellationToken;
use abs_smux::chan::{TrChannelHalf, TrChannelRx};
use anylr::SomeOf;
use buffex::ring::ConsumerError;
use gen_mcf2::gen_may_cancel_future;

use crate::{
    connection::{
        self as conn,
        BufferedRx, Dock, MuxConnection, MuxError, TrConnCfg,
        owner_::ChannelOwner_,
        session_,
    },
    x_deps::{abs_buff, abs_cancel, abs_smux, anylr, buffex, gen_mcf2},
};

/// 子流接收半边（应用侧**消费端**）。
///
/// 实现 `TrBuffTryRead<u8>`；环空即返回 `ReadErrTag::Drained`。数据由
/// 内部读循环从网络解复用后写入。
///
/// 每次应用发起读之前，先**通知解复用循环**「水位可能变了」——注意是**裸通知**，
/// 不带消费增量：增量由持有接收环**写端**的解复用循环按「自己记账的累计已收 − 环内
/// 实际积压」重算，原因见 `notify_consumed_` 的文档。
///
/// # 关闭语义（半关闭）
///
/// 丢弃本类型即关闭接收方向；写端关闭后先把残留数据读走，再 `try_read` 才会
/// 报 `Closing`（EOF 语义，见模块文档「关闭态」一节）。
///
/// 也可以**显式**关闭：[`TrChannelRx::close_async`] 关闭接收方向并等到
/// `CLOSE(RESET)` **上线**；它与 `drop` 复用同一套收尾（[`ChannelRx::seal_rx_`]），
/// 因此返回之后本端不再接收，而对端在收到那条 `RESET` 之前发出的帧被静默丢弃。
pub struct ChannelRx<C>
where
    C: TrConnCfg,
{
    /// `buffex` 消费端半部（[`BufferedRx`] 的实例）。
    ///
    /// `pub(super)` 只为 `halves_` 内的单元测试能直接操作环关闭态；模块外仍只能
    /// 经 trait 方法访问。
    pub(super) ring_: BufferedRx,

    /// 该子流的共享状态（「已消费」去重位在锁外，见
    /// [`ChannelOwner_::mark_rx_consumed_`]）。
    pub(super) owner_: ChannelOwner_<conn::ConnChanOwnerAlloc_<C>>,

    /// 连接智能指针：通知写循环 + 保活。
    conn_: MuxConnection<C>,

    /// 本端 dock。
    local_dock_: Dock,

    /// 对端 dock。
    remote_dock_: Dock,
}

impl<C> ChannelRx<C>
where
    C: TrConnCfg,
{
    /// 由环消费端、共享状态、连接与 dock 对构造；可见性同 [`ChannelTx::new_`]。
    pub(crate) fn new_(
        ring: BufferedRx,
        owner: ChannelOwner_<conn::ConnChanOwnerAlloc_<C>>,
        conn: MuxConnection<C>,
        local_dock: Dock,
        remote_dock: Dock,
    ) -> Self {
        ChannelRx {
            ring_: ring,
            owner_: owner,
            conn_: conn,
            local_dock_: local_dock,
            remote_dock_: remote_dock}
    }

    /// 通知**解复用循环**「应用刚取走了数据，接收窗口的账面水位可能变了」。
    ///
    /// # 为什么是裸通知，而不是「本次消费了多少字节」
    ///
    /// 应用侧只能**采样**环的 `data_size` 再求差，而 `data_size` 是**净**水位：只要
    /// 两次采样之间既有读出又有写入，差值就退化成 0，那一次消费被永久漏记。稳态恰好
    /// 是这个形状——对端每拿到一份额度就写回等量字节，正好把应用刚读掉的顶回去。
    /// 漏记累积到一个整窗口之后，接收环已经读空、通告窗口却仍是 0，两端互等
    /// （实测终局与因果链见 `dev-notes/flow-ctrl-20261005-0115.md` §3）。
    ///
    /// 解复用循环持有接收环**写端**，它在自己的任务里读到的「环内积压」与它自己记账的
    /// 「累计已收」是同一时刻的一致快照，二者之差即**精确**的累计已消费量，因此判定
    /// 权归它。
    ///
    /// # 去重
    ///
    /// 与发送侧的「已入队」位同构：每条子流至多一条待处理通知。消费方必须**先清位、
    /// 再读环内积压**（见 [`ChannelOwner_::clear_rx_consumed_`]），这样清位之后发生的
    /// 消费会重新置位并投递，不会丢。
    fn notify_consumed_(&mut self) {
        #[cfg(feature = "test-loop-probe")]
        conn::loop_probe_::event_rx_consumed_attempt_();
        if !self.owner_.mark_rx_consumed_() {
            #[cfg(feature = "test-loop-probe")]
            conn::loop_probe_::event_rx_consumed_dedup_();
            return;
        }
        // 位化：只 raise 合并提示，读循环按全表重算水位（清位顺序保证不丢）。
        self.conn_
            .core_()
            .reg_()
            .raise_read_hint_(conn::signal_::HINT_R_RX_CONSUMED);
        #[cfg(feature = "test-loop-probe")]
        conn::loop_probe_::event_rx_consumed_result_(true);
    }

    /// 从接收环读满 `out`。
    ///
    /// 与 [`ChannelTx::write_all`] 对称：段级循环的省事封装，每次只按「至少 1 字节」
    /// 索要，因此**与子流环容量无关**——要读多大都行，环小就多借几次。
    ///
    /// # 取消
    ///
    /// 同 [`ChannelTx::write_all`]：丢弃 future 即取消。
    ///
    /// # Errors
    ///
    /// 对端已半关闭（[_Closing_](ConsumerError::Closing)，即读到 EOF）或底层读失败时
    /// 返回错误；**已经读到的部分不会回滚**，因此调用方可以按已填充的前缀处理。
    pub async fn read_exact(&mut self, out: &mut [u8]) -> Result<(), ConsumerError<usize>> {
        let mut offset = 0usize;
        while offset < out.len() {
            let rest = out.len() - offset;
            let demand = Demand::at_least(1usize);
            let mut outcome = TrBuffRead::read_async(self, &demand).await;
            let got = match outcome.as_mut().pick_left() {
                Option::Some(segm) => {
                    // 空段：没有可搬运的数据，按读方向已关闭处理。
                    let Option::Some(mut child) = segm.first_segm_ref() else {
                        return Result::Err(ConsumerError::Closing);
                    };
                    let limit = core::cmp::min(rest, child.least_count());
                    let dst = &mut out[offset..offset + limit];
                    // SAFETY: `MaybeUninit<u8>` 与 `u8` 布局相同（同尺寸、同对齐、
                    // 无 niche），且 `dst` 是本函数独占的可写切片；
                    // `move_items_to_buff` 只写入其中已初始化的前缀并返回写入长度，
                    // 因此不会读到未初始化内存，也不会越界。
                    let uninit = unsafe {
                        core::slice::from_raw_parts_mut(
                            dst.as_mut_ptr() as *mut core::mem::MaybeUninit<u8>,
                            dst.len(),
                        )
                    };
                    unsafe { child.move_items_to_buff(uninit) }
                }
                Option::None => {
                    return Result::Err(match outcome.pick_right() {
                        Option::Some(err) => err,
                        // 既没有段也没有错误：环已不可用。
                        Option::None => ConsumerError::Closing,
                    });
                }
            };
            // 借出的段至少有 1 个字节可读，因此 `got >= 1`。
            debug_assert!(got > 0usize, "有数据的段不可能搬出 0 字节");
            if got == 0usize {
                return Result::Err(ConsumerError::Closing);
            }
            offset += got;
        }
        Result::Ok(())
    }

    /// 本条子流被**连接内部主动中止**的原因（若发生过）。
    ///
    /// 与 [`ChannelTx::abort_reason`] 同源、同语义：一条子流的两个半部读到**同一个**
    /// 原因（它在共享状态里，不在任一半部里）。见该方法的说明。
    pub fn abort_reason(&self) -> Option<MuxError> {
        self.owner_.abort_reason_()
    }

    //-- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ----
    // 收尾：封口与等待判据
    //-- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ----

    /// **关闭接收方向**：关掉接收环的消费端，并（仅首次）通知写循环发
    /// `CLOSE(RESET)`。
    ///
    /// 与 [`ChannelTx::seal_tx_`] 对称：`drop` 与显式
    /// [`close_async`](TrChannelRx::close_async) 走**同一套**收尾，幂等由环的关闭位与
    /// `ChannelState_::set_app_rx_closed_` 的首次置位共同保证。
    fn seal_rx_(&mut self) {
        self.ring_.close();
        if self.owner_.set_app_rx_closed_() {
            // 位是事实；main 扫描到 `APP_RX_CLOSED` 后组 `CLOSE(RESET)`。
            self.conn_
                .core_()
                .control_()
                .raise_main_hint_(conn::HINT_MAIN_RESET);
        }
    }

    /// [`close_async`](TrChannelRx::close_async) 的就绪判据；`None` = 还要等。
    ///
    /// - 本端 `RESET` 已**上线** ⇒ `Ok`：对端已被明确告知本端不再接收；
    /// - 对端宣告不再发送（`FIN`），或接收环的写端已经关闭 ⇒ `Ok`：接收方向本来就
    ///   到头了，不存在「还要通知对端停止发送」这件事；
    /// - 连接级失败 / 拆流 / 空闲超时 ⇒ `Err(Closing)`：这条 `RESET` 不可能再送达。
    pub(super) fn rx_close_ready_(&self) -> Option<Result<(), ConsumerError<usize>>> {
        if self.owner_.is_local_reset_flushed_() || self.owner_.is_peer_fin_() {
            return Option::Some(Result::Ok(()));
        }
        if self.owner_.abort_reason_().is_some() {
            return Option::Some(Result::Err(ConsumerError::Closing));
        }
        if self.ring_.ring_state().is_producer_closed() {
            return Option::Some(Result::Ok(()));
        }
        Option::None
    }
}

impl<C> Drop for ChannelRx<C>
where
    C: TrConnCfg,
{
    /// 丢弃接收半边：与显式 [`close_async`](TrChannelRx::close_async) **同一套**收尾
    /// （[`ChannelRx::seal_rx_`]）——既关接收环的消费端，也通知写循环发 `RESET`。
    ///
    /// 应用侧的收尾只在**原子状态字**上记一次（无锁、同步）：解复用循环据此把在途
    /// 数据静默丢弃，而不是写进一条消费端已关闭的环、把连接判成传输错误。
    fn drop(&mut self) {
        self.seal_rx_();
    }
}

impl<C> TrBuffTryRead<u8> for ChannelRx<C>
where
    C: TrConnCfg,
{
    type SegmRef<'f> = <BufferedRx as TrBuffTryRead<u8>>::SegmRef<'f>
    where
        Self: 'f;

    type Err = <BufferedRx as TrBuffTryRead<u8>>::Err;

    fn try_read<'f>(
        &'f mut self,
        demand: &Demand<usize>,
    ) -> SomeOf<Self::SegmRef<'f>, Self::Err> {
        self.notify_consumed_();
        self.ring_.try_read(demand)
    }
}

impl<C> TrBuffRead<u8> for ChannelRx<C>
where
    C: TrConnCfg,
{
    type ReadAsync<'f> = <BufferedRx as TrBuffRead<u8>>::ReadAsync<'f>
    where
        Self: 'f;

    fn read_async<'f>(
        &'f mut self,
        demand: &'f Demand<usize>,
    ) -> Self::ReadAsync<'f> {
        self.notify_consumed_();
        self.ring_.read_async(demand)
    }
}

impl<C> TrChannelHalf<C, u8> for ChannelRx<C>
where
    C: TrConnCfg,
{
    fn local_dock(&self) -> C::Dock {
        self.local_dock_
    }

    fn remote_dock(&self) -> C::Dock {
        self.remote_dock_
    }

    /// 发送方向是否已关闭：环的生产端（由读循环持有）已关闭，即对端不再发送
    /// （EOF）或整条子流已被连接拆掉。
    fn is_tx_closed(&self) -> bool {
        self.ring_.ring_state().is_producer_closed()
    }

    /// 接收方向是否已关闭：本端（应用）已不再接收。
    fn is_rx_closed(&self) -> bool {
        self.ring_.ring_state().is_consumer_closed()
    }
}

impl<C> TrConsumerState for ChannelRx<C>
where
    C: TrConnCfg,
{
    fn consumer_state(&self) -> Option<(usize, bool)> {
        self.ring_.consumer_state()
    }
}

impl<C> TrChannelRx<C, u8> for ChannelRx<C>
where
    C: TrConnCfg,
{
    type CloseAsync<'f> = ChannelRxCloseAsync<'f, 'f, C> where Self: 'f;

    /// 关闭接收方向并等 `CLOSE(RESET)` 上线：[`channel_rx_close_async_`]。
    #[inline]
    fn close_async(&mut self) -> Self::CloseAsync<'_> {
        ChannelRxCloseAsync::new(self)
    }
}

//-- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ----
// 收尾等待的 step 函数
//-- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ----

/// [`TrChannelRx::close_async`] 的 step 函数：关闭接收方向并等 `CLOSE(RESET)` 上线。
///
/// # 完成判据
///
/// 本端 `RESET` 已写进传输（`ChannelState_::is_local_reset_flushed_`）、对端已
/// 宣告不再发送、或接收环写端已经关闭；连接级终局按 `Err(Closing)` 返回。
///
/// # 取消
///
/// 与 `channel_tx_close_async_`（`tx_` 模块）同款：关闭动作已经完成，取消只影响这次**等待**。
#[gen_may_cancel_future(ChannelRxClose, pub, new(pub(crate)))]
async fn channel_rx_close_async_<'f, C, K>(
    rx: &'f mut ChannelRx<C>,
    cancel: K,
) -> Result<(), ConsumerError<usize>>
where
    C: TrConnCfg + 'f,
    K: TrCancellationToken,
{
    rx.seal_rx_();
    wait_rx_progress_(rx, &cancel, ChannelRx::<C>::rx_close_ready_).await
}

/// 等接收方向的下一次进展；语义与 `tx_` 模块的 `wait_tx_progress_` 完全对称。
async fn wait_rx_progress_<C, K, F>(
    rx: &ChannelRx<C>,
    cancel: &K,
    ready: F,
) -> Result<(), ConsumerError<usize>>
where
    C: TrConnCfg,
    K: TrCancellationToken,
    F: Fn(&ChannelRx<C>) -> Option<Result<(), ConsumerError<usize>>>,
{
    let wait = poll_fn(|cx: &mut Context<'_>| loop {
        if let Option::Some(result) = ready(rx) {
            return Poll::Ready(result);
        }
        match rx.owner_.rx_progress_poll_wait_(cx) {
            Poll::Ready(()) => continue,
            Poll::Pending => return Poll::Pending,
        }
    });
    match session_::race_cancel_(cancel, wait).await {
        Option::Some(result) => result,
        Option::None => Result::Err(ConsumerError::Cancelled),
    }
}

