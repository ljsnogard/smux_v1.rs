use core::{
    future::poll_fn,
    task::{Context, Poll},
};

use abs_buff::{
    Demand,
    TrBuffFlush, TrBuffTryFlush,
    TrBuffWrite, TrBuffTryWrite,
    buffer::TrProducerState,
};
use abs_cancel::{NonCancellableToken, TrCancellationToken};
use abs_smux::chan::{TrChannelHalf, TrChannelTx};
use anylr::SomeOf;
use buffex::ring::ProducerError;
use gen_mcf2::gen_may_cancel_future;

use crate::{
    connection::{
        self as conn, BufferedTx, Dock, MuxConnection, MuxError, TrConnCfg,
        owner_::ChannelOwner_,
        session_, signal_,
    },
    flow_ctrl,
    wire_io_::{CursorError, write_all_async_},
    x_deps::{abs_buff, abs_cancel, abs_smux, anylr, buffex, gen_mcf2},
};

/// 子流发送半边（应用侧**生产端**）。
///
/// 实现 `TrBuffTryWrite<u8>`，因此应用侧写数据是**非阻塞**的：环满即返回
/// `WriteErrTag::Stuffed`，由应用决定等待还是丢弃。真正把数据推上网络的是
/// 内部写循环。
///
/// 除环的生产端外，它还持有：
///
/// - 该子流的共享状态（用于「已入队」位去重与关闭记账）；
/// - **一份连接智能指针克隆**——既用于通知写循环（`WriteEvent_`），也保证
///   「应用还拿着半部」期间连接不会被回收（最后一个强引用消失才会关闭连接）。
///
/// # 关闭语义（半关闭）
///
/// 本类型**按值独占**生产端半部，因此**丢弃它即关闭发送方向**（`buffex` 在
/// 半部 drop 时置位本端关闭标志）；其 `Drop` 同时通知写循环「排空后发
/// `CLOSE(FIN)`」。两个方向互不影响，关闭态直接取自环本身（见模块文档
/// 「关闭态」一节）。
///
/// 也可以**显式**收尾（`abs_smux` 的契约）：
///
/// - [`TrBuffTryFlush::try_flush`]：提醒写循环去取数据（同步，不等结果）；
/// - [`TrBuffTryFlush::close`]：立刻封口（就是 `drop` 做的那件事，幂等）；
/// - [`TrBuffFlush::flush_async`]：等到发送环**排空**（已提交字节全部交给传输）；
/// - [`TrBuffFlush::close_async`]：封口并等到 `CLOSE(FIN)` **上线**。
///
/// `drop` 与显式 `close` 复用**同一套**收尾（[`ChannelTx::seal_tx_`]），因此两者
/// 语义一致，重复调用也不会重复投递拆流事件。
pub struct ChannelTx<C>
where
    C: TrConnCfg,
{
    /// `buffex` 生产端半部（[`BufferedTx`] 的实例）。
    ///
    /// `pub(super)` 只为 `halves_` 内的单元测试能直接操作环关闭态；模块外仍只能
    /// 经 trait 方法访问。
    pub(super) ring_: BufferedTx,

    /// 该子流的共享状态（「已入队」去重与关闭记账）。
    pub(super) owner_: ChannelOwner_<conn::ConnChanOwnerAlloc_<C>>,

    /// 连接智能指针：通知写循环 + 保活。
    conn_: MuxConnection<C>,

    /// 本端 dock。
    local_dock_: Dock,

    /// 对端 dock。
    remote_dock_: Dock,

    /// **发送环的临界水位**：环内积压超过它（即剩余空间不足
    /// `容量 × 1/N`）就算进入「临界区」。
    ///
    /// 与接收侧的临界区同源——都取自
    /// [`TrFlowCtrlPolicy::critical_denominator`]，只是这里量的是「待发积压」而
    /// 不是「剩余接收容量」。两侧对称的含义是一致的：**剩余不足 1/N 就每变必报**。
    backlog_: flow_ctrl::Credit,

    /// 最近一次通知写循环时，发送环是否已经处于临界区。
    ///
    /// 通知（`TxReady`）只在**临界区里**频繁发：越接近「发不出去」，越要保证写循环
    /// 拿得到取数机会；积压不严重时不必每次写入都喊一遍（那会把事件通道灌满，反过来
    /// 挤占写循环的排空段——本仓库真实 socket 用例撞到过）。
    backlogged_: bool,
}

impl<C> ChannelTx<C>
where
    C: TrConnCfg,
{
    /// 由环生产端、共享状态、连接与 dock 对构造。
    ///
    /// `backlog` 是**发送环的临界水位**（见 [`ChannelTx`] 的同名字段文档）。
    ///
    /// 只供连接内部（建流路径）与单元测试使用：对外部使用者而言，这两个半边只应由
    /// `abs_smux` 的 trait 产出。
    pub(crate) fn new_(
        ring: BufferedTx,
        owner: ChannelOwner_<conn::ConnChanOwnerAlloc_<C>>,
        conn: MuxConnection<C>,
        local_dock: Dock,
        remote_dock: Dock,
        backlog: flow_ctrl::Credit,
    ) -> Self {
        ChannelTx {
            ring_: ring,
            owner_: owner,
            conn_: conn,
            local_dock_: local_dock,
            remote_dock_: remote_dock,
            backlog_: backlog,
            backlogged_: false}
    }

    /// 通知写循环「这条子流的发送环可能有数据」。
    ///
    /// # 什么时候必须通知
    ///
    /// 通知是**提醒**而不是数据：写循环每轮本来就全表扫描，一次提示只让它「回顶部重
    /// 扫」。积压不严重时每次写入都喊一遍没有信息量，只会让合并提示位反复置位；因此
    /// 规则与接收侧对称：**待发积压超过 `容量 × 3/4`（即剩余不足 `容量 × 1/4`）时任何
    /// 变化都通知**；积压不严重时只在「刚从积压状态回落」的边沿补一次。
    ///
    /// 另有一条**不可省**的补充：**进入本函数时环是空的**（本次写入要让环由空变非空）
    /// 也必须通知。少了它有一个确定性的丢唤醒：一条安静的连接上，某条子流第一次写入
    /// 若**低于临界水位**、也不构成边沿，则合并提示不会被置位；写循环此时可能正停在
    /// park 上，环里的数据就此无人搬运（`tests/alloc_count.rs` 的基线用例把这条路径
    /// 稳定复现出来：单条安静子流写 512 B < 临界水位 1024 B 直接挂死）。
    ///
    /// R13 起「通知」就是一次合并提示位 [`HINT_W_TX_READY`]（不再是事件通道）：「已入队」
    /// 去重位（`mark_tx_queued_`）保证同一条子流至多一次待处理提示，写循环取走掩码后按
    /// 全表扫描、排空时清去重位。因此「空环也通知」不会把任何队列灌满。
    ///
    /// [`HINT_W_TX_READY`]: crate::connection::signal_::HINT_W_TX_READY
    fn notify_tx_ready_(&mut self) {
        let queued = self.ring_.ring_state().data_size() as u64;
        let congested = queued > self.backlog_ as u64;
        // 边沿也要通知一次（进临界区 / 出临界区），避免写循环漏掉状态切换。
        let edge = congested != self.backlogged_;
        // 空环也通知：见上方文档（丢唤醒）。
        if congested || edge || queued == 0u64 {
            #[cfg(feature = "test-loop-probe")]
            conn::loop_probe_::event_tx_ready_attempt_(
                queued == 0u64,
                congested,
                edge,
            );
            self.backlogged_ = congested;
            // 去重位的第一置位者 raise 合并提示：写循环据此回顶部做**全表**排空。
            if self.owner_.mark_tx_queued_() {
                self.conn_
                    .core_()
                    .reg_()
                    .raise_write_hint_(conn::signal_::HINT_W_TX_READY);
                #[cfg(feature = "test-loop-probe")]
                conn::loop_probe_::event_tx_ready_result_(true);
            } else {
                #[cfg(feature = "test-loop-probe")]
                conn::loop_probe_::event_tx_ready_dedup_();
            }
        }
    }

    /// 把 `bytes` 全部写进发送环。
    ///
    /// 段级循环的省事封装：借一段、能写多少写多少、段 drop 时按写入量提交，直到写完。
    /// 每次只按「至少 1 字节」索要，因此**与子流环容量无关**——写多大的字节串都行，
    /// 环小就多借几次。
    ///
    /// # 取消
    ///
    /// 这是一个普通 `async fn`：**丢弃它就等于取消**。环的 park future 在 drop 时撤回
    /// 登记，因此不会留下悬挂的等待者。
    ///
    /// # Errors
    ///
    /// 发送方向已关闭（[_Closing_](ProducerError::Closing)）或底层写失败时返回错误；
    /// 已经写出去的部分**不会回滚**。
    ///
    /// # Examples
    ///
    /// ```ignore
    /// tx.write_all(b"hello").await?;
    /// drop(tx);   // 半关闭：对端读到 EOF
    /// ```
    pub async fn write_all(
        &mut self,
        bytes: &[u8],
    ) -> Result<(), ProducerError<usize>> {
        // 与 `telegraph::Sender::write_all` 共用 `wire_io_` 的「借段 → 写前缀 →
        // 推进 offset」循环，不再各抄一份。这里没有外部取消令牌：取消语义仍是
        // future 的 drop，`NonCancellableToken` 只表示「不额外取消」。
        match write_all_async_(self, bytes, NonCancellableToken::new()).await {
            Result::Ok(()) => Result::Ok(()),
            Result::Err(CursorError::Write(err)) => Result::Err(err),
            Result::Err(CursorError::PeerClosed) => Result::Err(ProducerError::Closing),
            // 写路径不会产生读错误；防御性按「环不可用」收尾。
            Result::Err(CursorError::Read(())) => Result::Err(ProducerError::Closing),
        }
    }

    /// 本条子流**为什么停下来**（若它不是被对端正常关闭的）。
    ///
    /// # 什么时候会有值
    ///
    /// 两档，且**返回的就是最终结论**（只增不减、优先级单调）：
    ///
    /// - [`MuxError::ConnFailed`]：**连接级失败**牵连。连接判定不可恢复之后，所有在册
    ///   子流一并终结；这一档**压过**此前可能已经记下的子流级原因（连接正式判死之前
    ///   往往已经发生过大面积子流级错误，应用需要的结论是「连接没了」）。载荷只带
    ///   类别，具体原因（首个 [`MuxError`]）留在连接级。
    /// - [`MuxError::IdleTimeout`]：`max_channel_timeout` 内既无数据、也无任何方向的
    ///   保活往来（**含建流未裁决**那一档），由计时循环判定。
    ///
    /// 两种情形下，本半部与对侧半部的环都进入关闭态（`is_tx_closed` / `is_rx_closed`
    /// 为真，读写返回 `Closing`）——**环那一层与「对端正常半关闭」不可区分**，因此
    /// 应用被唤醒后的固定读取顺序是：
    ///
    /// ```text
    /// 环错误 Closing（现象）  →  abort_reason()（本子流为什么停）  →  连接级查询（细节）
    /// ```
    ///
    /// # 唤醒从哪来
    ///
    /// 连接级失败时，取消令牌会让两个内侧循环退出；它们退出前**显式 `close()`** 手里
    /// 的环半部（`buffex` 的环半部 drop 不置关闭位、也不唤醒对端，所以这一步不可省），
    /// 应用的读写等待者因此被唤醒并读到本方法的原因。
    ///
    /// # Examples
    ///
    /// ```ignore
    /// // 应用侧被唤醒之后，区分「对端关的」「空闲超时拆的」「连接整体挂了」。
    /// match tx.abort_reason() {
    ///     Some(MuxError::IdleTimeout) => { /* 保活判定拆流：可以按自己的策略重连 */ }
    ///     Some(MuxError::ConnFailed(kind)) => { /* 连接级失败：整条连接不可用 */ }
    ///     Some(_) | None => { /* 对端正常半关闭，或其它 */ }
    /// }
    /// ```
    pub fn abort_reason(&self) -> Option<MuxError> {
        self.owner_.abort_reason_()
    }

    //-- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ----
    // 收尾：封口与等待判据
    //-- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ----

    /// **封口发送方向**：关掉发送环的生产端，并（仅首次）通知写循环「排空后发
    /// `CLOSE(FIN)`」。
    ///
    /// # 为什么 `close` 与 `drop` 共用它
    ///
    /// 两者在协议上是**同一件事**：应用不再写。差别只在调用方是否还在等结果——
    /// [`close_async`](TrBuffFlush::close_async) 等到 `FIN` 上线，`drop` 不等。把收尾
    /// 收敛到一个函数，是为了让「丢弃发送半边」与「显式关闭」不可能漂移出两套语义。
    ///
    /// # 幂等
    ///
    /// [`BufferedTx`] 的 `close` 本身幂等；协议侧那一次「排空 + 发 `FIN`」的**投递**
    /// 用 `ChannelState_::set_app_tx_closed_` 的首次置位去重。少了这层去重，第二条
    /// 收尾提示会让写循环对已经收尾 / 摘表的条目再做一轮 `FIN` 探测。
    fn seal_tx_(&mut self) {
        self.ring_.close();
        if self.owner_.set_app_tx_closed_() {
            // 收尾事实已经在状态字上；这里只唤醒写循环，不再逐条投事件。
            self.conn_
                .core_()
                .reg_()
                .raise_write_hint_(signal_::HINT_W_TX_CLOSED);
        }
    }

    /// 发送环是否已经**排空**（应用提交的字节全部被写循环取走）。
    ///
    /// 判据取环内积压为 0，而**不是**「`FIN` 已发」：`flush_async` 的语义是「已提交
    /// 的字节都交给了下游」，它比封口更早成立。
    pub(super) fn tx_drained_(&self) -> bool {
        self.ring_.ring_state().data_size() == 0usize
    }

    /// 发送方向是否已经**不可能再前进**：对端宣告不再接收、本端被拆流 / 空闲超时 /
    /// 连接级失败，或发送环的消费端（写循环）已经关闭。
    ///
    /// 它是两个等待判据的**共同终局**：走到这里，`flush_async` 与 `close_async` 都
    /// 必须返回，而不是继续 park 在一条不会有进展的环上。
    pub(super) fn tx_terminated_(&self) -> bool {
        self.owner_.is_peer_reset_()
            || self.owner_.abort_reason_().is_some()
            || self.ring_.ring_state().is_consumer_closed()
    }

    /// `flush_async` 的就绪判据；`None` = 还要等。
    ///
    /// - 环已排空 ⇒ `Ok`：已提交的字节都交给了下游；
    /// - 环不空、但发送方向已终止 ⇒ `Err(Closing)`：这些字节再也不会被送出去
    ///   （对端 `RESET` 授权放弃已提交字节，拆流 / 连接级失败同理）。
    pub(super) fn tx_flush_ready_(&self) -> Option<Result<(), ProducerError<usize>>> {
        if self.tx_drained_() {
            return Option::Some(Result::Ok(()));
        }
        if self.tx_terminated_() {
            return Option::Some(Result::Err(ProducerError::Closing));
        }
        Option::None
    }

    /// `close_async` 的就绪判据；`None` = 还要等。
    ///
    /// - `FIN` 已上线 ⇒ `Ok`：封口已送达对端（它蕴含发送环当时已排空）；
    /// - 对端宣告不再接收 ⇒ `Ok`：无论这条 `FIN` 发不发，对端都已不再收数据，封口的
    ///   目的已经达成；
    /// - 发送方向已终止而 `FIN` 没能发出 ⇒ `Err(Closing)`。
    pub(super) fn tx_close_ready_(&self) -> Option<Result<(), ProducerError<usize>>> {
        if self.owner_.is_local_fin_sent_() || self.owner_.is_peer_reset_() {
            return Option::Some(Result::Ok(()));
        }
        if self.owner_.abort_reason_().is_some() || self.ring_.ring_state().is_consumer_closed() {
            return Option::Some(Result::Err(ProducerError::Closing));
        }
        Option::None
    }
}

impl<C> Drop for ChannelTx<C>
where
    C: TrConnCfg,
{
    /// 丢弃发送半边 = 半关闭：与显式 `close` / `close_async` **同一套**收尾
    /// （[`ChannelTx::seal_tx_`]）——既关发送环的生产端，也通知写循环排空后发 `FIN`。
    ///
    /// 应用侧的收尾只在**原子状态字**上记一次（无锁、同步）：循环侧的收尾判据据此
    /// 起算，不依赖事件何时被处理，也不依赖 `drop` 与显式关闭谁先到。
    fn drop(&mut self) {
        self.seal_tx_();
    }
}

impl<C> TrBuffTryWrite<u8> for ChannelTx<C>
where
    C: TrConnCfg,
{
    type SegmMut<'f> = <BufferedTx as TrBuffTryWrite<u8>>::SegmMut<'f>
    where
        Self: 'f;

    type Err = <BufferedTx as TrBuffTryWrite<u8>>::Err;

    fn try_write<'f>(
        &'f mut self,
        demand: &Demand<usize>,
    ) -> SomeOf<Self::SegmMut<'f>, Self::Err> {
        self.notify_tx_ready_();
        // 与 `write_async` 共用同一条终局判据：环是否还有空间不改变结论。
        if self.owner_.abort_reason_().is_some() || self.owner_.is_peer_reset_() {
            return SomeOf::new_right(ProducerError::Closing);
        }
        self.ring_.try_write(demand)
    }
}

impl<C> TrBuffWrite<u8> for ChannelTx<C>
where
    C: TrConnCfg,
{
    type WriteAsync<'f> = ChannelTxWriteAsync<'f, 'f, C>
    where
        Self: 'f;

    fn write_async<'f>(
        &'f mut self,
        demand: &'f Demand<usize>,
    ) -> Self::WriteAsync<'f> {
        self.notify_tx_ready_();
        ChannelTxWriteAsync::new(self, demand)
    }
}

impl<C> TrChannelHalf<C, u8> for ChannelTx<C>
where
    C: TrConnCfg,
{
    fn local_dock(&self) -> C::Dock {
        self.local_dock_
    }

    fn remote_dock(&self) -> C::Dock {
        self.remote_dock_
    }

    /// 发送方向是否已关闭：本端（应用）已不再发送，或会话已停止排空本环。
    fn is_tx_closed(&self) -> bool {
        self.ring_.ring_state().is_producer_closed()
    }

    /// 接收方向是否已关闭：环的消费端（由写循环持有）已关闭，即整条子流已被
    /// 连接拆掉。
    fn is_rx_closed(&self) -> bool {
        self.ring_.ring_state().is_consumer_closed()
    }
}

impl<C> TrProducerState for ChannelTx<C>
where
    C: TrConnCfg,
{
    #[inline]
    fn producer_state(&self) -> Option<(usize, bool)> {
        self.ring_.producer_state()
    }
}

impl<C> TrBuffTryFlush<u8> for ChannelTx<C>
where
    C: TrConnCfg,
{
    /// **尽力推一轮**：`ChannelTx` 的下游是连接的写循环，而这是一个同步入口——
    /// 能做的只有把「发送环里可能有数据」提醒给写循环（`TxReady`）。真正的排空用
    /// [`flush_async`](TrBuffFlush::flush_async) 等。
    ///
    /// 返回恒为 `Ok`：这里没有任何会发生 IO 失败的动作，环本身也不会失败（与
    /// `buffex::ring::RingWriter` 对纯内存环的实现同款）。
    #[inline]
    fn try_flush(&mut self) -> Result<(), Self::Err> {
        self.notify_tx_ready_();
        Result::Ok(())
    }

    /// **同步封口**：等价于 [`ChannelTx::seal_tx_`]（关生产端 + 首次置位并提示写循环）。
    /// 幂等，因此调用者不必区分「已经 `drop` 过」还是「第一次 `close`」。
    #[inline]
    fn close(&mut self) -> Result<(), Self::Err> {
        self.seal_tx_();
        Result::Ok(())
    }
}

impl<C> TrBuffFlush<u8> for ChannelTx<C>
where
    C: TrConnCfg,
{
    type FlushAsync<'f> = ChannelTxFlushAsync<'f, 'f, C> where Self: 'f;

    /// 等**发送环排空**（应用提交的字节全部被写循环取走）：
    /// [`channel_tx_flush_async_`]。
    #[inline]
    fn flush_async(&mut self) -> Self::FlushAsync<'_> {
        ChannelTxFlushAsync::new(self)
    }

    type CloseAsync<'f>
        = ChannelTxCloseAsync<'f, 'f, C>
    where
        Self: 'f;

    /// 封口并等 **`CLOSE(FIN)` 上线**：[`channel_tx_close_async_`]。
    #[inline]
    fn close_async(&mut self) -> Self::CloseAsync<'_> {
        ChannelTxCloseAsync::new(self)
    }
}

impl<C> TrChannelTx<C, u8> for ChannelTx<C>
where
    C: TrConnCfg,
{}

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

