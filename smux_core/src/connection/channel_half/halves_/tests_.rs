
    use core::{
        mem::MaybeUninit,
        task::{Context, Poll, Waker},
    };

    use abs_buff::{
        Demand,
        buffer::{TrSegmMut, TrSegmRef}};
    use abs_cancel::{CancelledToken, TrMayCancel};
    use buffex::ring::ConsumerError;
    use mm_ptr::x_deps::abs_mm::CoreAlloc;

    use crate::{
        connection::{
            owner_::{AbortCode_, new_owner_},
            ring_::test_support_::make_test_channel_,
            test_support_::{TestMuxConfig_, make_test_conn_},
        },
        flow_ctrl::DefaultPolicy,
    };

    use super::{rx_::ChannelRx, tx_::ChannelTx, tx_::ChannelTxInit_};

    use abs_buff::{
        TrBuffFlush, TrBuffTryFlush, TrBuffTryRead, TrBuffWrite, TrBuffTryWrite,
    };
    use abs_smux::chan::{TrChannelHalf, TrChannelRx};
    
    use buffex::ring::ProducerError;
    use crate::{
        connection::{Dock, MuxError},
        x_deps::{abs_buff, abs_cancel},
    };

    /// 测试用的子流半边类型（连接未经握手、不含任何循环，只用于检查本地行为）。
    type TestTx = ChannelTx<TestMuxConfig_>;
    type TestRx = ChannelRx<TestMuxConfig_>;

    /// 构造一对包在**内存环**上的子流半边（容量 64，dock 对 `(3, 7)`）。
    /// - 手段：先建一个「无循环连接」（[`make_test_conn_`]，只提供事件发送端与
    ///   保活），再用 `buffex::ring` 建一条容量 64 的环并切成读写两端，为它建一份
    ///   共享状态，最后把两个半部各自包成 [`ChannelTx`] / [`ChannelRx`]。
    /// - 判断：返回的 `(Tx, Rx)` 即被测对象；构建失败即测试失败。
    fn make_halves_() -> (TestTx, TestRx) {
        let (half_tx, half_rx) = make_test_channel_(64usize);
        let owner = new_owner_(CoreAlloc);
        owner.install_(&DefaultPolicy, 64usize);
        let conn = make_test_conn_();
        let local = Dock::new(3u32);
        let remote = Dock::new(7u32);
        (
            ChannelTx::new_(ChannelTxInit_ {
                ring_: half_tx,
                owner_: owner.clone(),
                conn_: conn.clone(),
                local_dock_: local,
                remote_dock_: remote,
                // 测试环容量 64 ⇒ 临界水位 64/4 = 16。
                backlog_: 16u32,
            }),
            ChannelRx::new_(half_rx, owner, conn, local, remote),
        )
    }

    /// 通过非阻塞接口写入全部字节。
    /// - 手段：按剩余长度要段、把实际写入量计入偏移、drop 段提交。
    /// - 判断：返回 `Ok` 表示写完；环满或关闭即返回错误。
    async fn try_write_all_<W>(tx: &mut W, bytes: &[u8]) -> Result<(), W::Err>
    where
        W: TrBuffTryWrite<u8>,
    {
        let mut offset = 0usize;
        while offset < bytes.len() {
            let rest = bytes.len() - offset;
            let demand = Demand::exactly(rest);
            let mut outcome = tx.try_write(&demand);
            let put = match outcome.as_mut().pick_left() {
                Option::Some(segm) => match segm.first_segm_mut() {
                    Option::Some(mut child) => child.clone_items_from_buff(&bytes[offset..]),
                    // 空段：按写入 0 处理，下面 break。
                    Option::None => 0usize,
                },
                Option::None => {
                    return Result::Err(
                        outcome.pick_right().expect("IO 结果必须要么是段、要么是错误"),
                    );
                }
            };
            if put == 0usize {
                break;
            }
            offset += put;
        }
        Result::Ok(())
    }

    /// 通过非阻塞接口读出恰好 `out.len()` 字节。
    /// - 手段：与 `try_write_all_` 对称，只搬走请求长度的前缀。
    /// - 判断：返回 `Ok` 表示读满；环空或关闭即返回错误。
    async fn try_read_exact_<R>(rx: &mut R, out: &mut [u8]) -> Result<(), R::Err>
    where
        R: TrBuffTryRead<u8>,
    {
        let mut offset = 0usize;
        while offset < out.len() {
            let rest = out.len() - offset;
            let demand = Demand::exactly(rest);
            let mut outcome = rx.try_read(&demand);
            let got = match outcome.as_mut().pick_left() {
                Option::Some(segm) => {
                    // 空段：没有可搬运的数据，与 `got == 0` 一样结束循环。
                    let Option::Some(mut child) = segm.first_segm_ref() else {
                        break;
                    };
                    let limit = core::cmp::min(rest, child.least_count());
                    let dst = &mut out[offset..offset + limit];
                    // SAFETY: `MaybeUninit<u8>` 与 `u8` 布局相同，且 `dst` 是本地
                    // 独占的可写切片；`move_items_to_buff` 只写入已初始化前缀。
                    let uninit = unsafe {
                        core::slice::from_raw_parts_mut(
                            dst.as_mut_ptr() as *mut MaybeUninit<u8>,
                            dst.len(),
                        )
                    };
                    unsafe { child.move_items_to_buff(uninit) }
                }
                Option::None => {
                    return Result::Err(
                        outcome.pick_right().expect("IO 结果必须要么是段、要么是错误"),
                    );
                }
            };
            if got == 0usize {
                break;
            }
            offset += got;
        }
        Result::Ok(())
    }

    /// 测试两个半边如实报告 dock 对，并把非阻塞读写转发给底下的环。
    /// - 手段：在内存环上构造 `(Tx, Rx)`（dock 对 `(3, 7)`），先断言四个 dock
    ///   取值，再用 `try_write` 写入 5 字节、用 `try_read` 读出并比对。
    /// - 判断：dock 与写入值完全一致；读回的字节与写入逐字节相等——说明包装层
    ///   没有吞掉或改写数据。
    async fn halves_report_docks_and_delegate_try_io() {
        let (mut tx, mut rx) = make_halves_();

        assert_eq!(tx.local_dock(), Dock::new(3u32));
        assert_eq!(tx.remote_dock(), Dock::new(7u32));
        assert_eq!(rx.local_dock(), Dock::new(3u32));
        assert_eq!(rx.remote_dock(), Dock::new(7u32));

        let payload = [1u8, 2, 3, 4, 5];
        try_write_all_(&mut tx, &payload)
            .await
            .expect("写入内存环应当成功");
        let mut got = [0u8; 5];
        try_read_exact_(&mut rx, &mut got)
            .await
            .expect("从内存环读出应当成功");
        assert_eq!(got, payload);
    }
    multi_art_test_!(halves_report_docks_and_delegate_try_io);

    /// 测试四个关闭标志分别对应环的两端，且两端互相可见。
    /// - 手段：新建的环上先断言四个标志全为假；然后关闭发送端（`ChannelTx`
    ///   底下的生产端），再关闭接收端（`ChannelRx` 底下的消费端），每次都读四个
    ///   标志。
    /// - 判断：关闭生产端后两个半边的 `is_tx_closed` 都变为真，而 `is_rx_closed`
    ///   仍为假；关闭消费端后两个半边的 `is_rx_closed` 也变为真——证明两个方向
    ///   互不影响、且状态由环共享。
    async fn close_flags_track_both_ends_independently() {
        let (mut tx, mut rx) = make_halves_();

        assert!(!tx.is_tx_closed());
        assert!(!tx.is_rx_closed());
        assert!(!rx.is_tx_closed());
        assert!(!rx.is_rx_closed());

        tx.ring_.close();
        assert!(tx.is_tx_closed(), "关闭生产端后发送方向应视为已关闭");
        assert!(rx.is_tx_closed(), "发送方向的关闭应对接收半边可见");
        assert!(!tx.is_rx_closed(), "接收方向不应受影响");
        assert!(!rx.is_rx_closed(), "接收方向不应受影响");

        rx.ring_.close();
        assert!(rx.is_rx_closed(), "关闭消费端后接收方向应视为已关闭");
        assert!(tx.is_rx_closed(), "接收方向的关闭应对发送半边可见");
    }
    multi_art_test_!(close_flags_track_both_ends_independently);

    /// 测试半关闭后的 EOF 语义：写端关闭不丢数据，排空后才报关闭。
    /// - 手段：写入 3 字节后关闭发送端；先把 3 字节读走，再尝试读 1 字节。
    /// - 判断：关闭后仍能读回全部残留数据；排空后再读返回
    ///   [`ConsumerError::Closing`]——即「先读完再 EOF」。
    async fn send_close_keeps_buffered_data_then_eof() {
        let (mut tx, mut rx) = make_halves_();

        let payload = [9u8, 8, 7];
        try_write_all_(&mut tx, &payload)
            .await
            .expect("写入内存环应当成功");
        tx.ring_.close();
        assert!(rx.is_tx_closed(), "写端关闭应立即可见");

        let mut got = [0u8; 3];
        try_read_exact_(&mut rx, &mut got)
            .await
            .expect("关闭写端不应丢弃已缓存的数据");
        assert_eq!(got, payload);

        let mut one = [0u8; 1];
        let err = try_read_exact_(&mut rx, &mut one)
            .await
            .expect_err("排空后继续读应当报错而不是空转");
        assert!(
            matches!(err, ConsumerError::Closing),
            "排空且写端已关闭后应报告 Closing"
        );
    }
    multi_art_test_!(send_close_keeps_buffered_data_then_eof);

    /// 测试目标：对端 `RESET` 之后，即使发送环还有空间，写端也立刻返回 `Closing`。
    /// - 手段：在内存环上建一对半部（环为空、空间充足），置 `PEER_RESET`，分别调用
    ///   `try_write` 与 `write_async`（后者轮询一次）。
    /// - 判断：两者都直接给出 `ProducerError::Closing`；`write_async` 不得返回
    ///   `Pending`——`RESET` 意味着发送方向已经终止，装得下也不该再收数据。
    ///
    /// Test goal: after peer `RESET`, writes fail with `Closing` even if the ring has
    /// space.
    /// Method: build an empty in-memory ring pair, set `PEER_RESET`, then call
    /// `try_write` and poll `write_async` once.
    /// Assertion: both return `ProducerError::Closing`; `write_async` must not be
    /// `Pending`, because `RESET` terminates the send direction regardless of space.
    async fn peer_reset_rejects_writes_even_with_ring_space() {
        let (mut tx, _rx) = make_halves_();
        tx.owner_.set_peer_reset_();

        let demand = Demand::exactly(1usize);
        let outcome = tx.try_write(&demand);
        assert!(
            matches!(outcome.pick_right(), Option::Some(ProducerError::Closing)),
            "RESET 之后 try_write 必须返回 Closing"
        );

        let mut write = core::pin::pin!(core::future::IntoFuture::into_future(
            tx.write_async(&demand)
        ));
        let outcome = poll_once_(write.as_mut()).expect("RESET 之后 write_async 不得挂起");
        assert!(
            matches!(outcome.pick_right(), Option::Some(ProducerError::Closing)),
            "RESET 之后 write_async 必须返回 Closing"
        );
    }
    multi_art_test_!(peer_reset_rejects_writes_even_with_ring_space);

    /// 测试目标：空闲超时中止子流时，park 在「等环空间」上的写端被唤醒并返回错误。
    /// - 手段：先把 64 字节环写满，启动 `write_async` 并轮询一次确认 `Pending`；
    ///   随后 `claim_abort_(IdleTimeout)` + `notify_both_progress_`，再轮询一次。
    /// - 判断：第二次轮询为 `Ready` 且错误是 `Closing`；`abort_reason` 为
    ///   `IdleTimeout`——证明唤醒来自中止通知，而不是环被关闭或空间突然出现。
    ///
    /// Test goal: an idle-timeout abort wakes a writer parked on a full send ring.
    /// Method: fill the 64-byte ring, poll `write_async` once to observe `Pending`,
    /// then call `claim_abort_(IdleTimeout)` + `notify_both_progress_` and poll again.
    /// Assertion: the second poll is `Ready` with `Closing`, and `abort_reason` is
    /// `IdleTimeout`, proving the wake came from the abort notification.
    async fn idle_abort_wakes_parked_writer() {
        let (mut tx, _rx) = make_halves_();
        try_write_all_(&mut tx, &[0u8; 64])
            .await
            .expect("写满发送环应当成功");

        let demand = Demand::exactly(1usize);
        let owner = tx.owner_.clone();
        let mut write = core::pin::pin!(core::future::IntoFuture::into_future(
            tx.write_async(&demand)
        ));
        assert!(
            poll_once_(write.as_mut()).is_none(),
            "环满时 write_async 应当挂起"
        );

        assert!(
            owner.claim_abort_(AbortCode_::IdleTimeout),
            "空闲超时的中止动作应当首次认领成功"
        );
        owner.notify_both_progress_();

        let outcome = poll_once_(write.as_mut()).expect("中止通知之后写端必须被唤醒");
        assert!(
            matches!(outcome.pick_right(), Option::Some(ProducerError::Closing)),
            "空闲超时之后 write_async 必须返回 Closing"
        );
        assert_eq!(owner.abort_reason_(), Option::Some(MuxError::IdleTimeout));
    }
    multi_art_test_!(idle_abort_wakes_parked_writer);

    //-- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ----
    // 收尾等待语义（`TrBuffFlush` / `TrChannelRx::close_async`）
    //-- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ----

    /// 用**空 waker** 轮询一次给定 future；`None` 表示仍然挂起。
    ///
    /// 手工 `poll` 是**故意**的：这些用例验的是等待槽的「登记 → 复检 → 唤醒」协议
    /// 本身，而不是某个运行时的调度行为。
    fn poll_once_<F>(fut: core::pin::Pin<&mut F>) -> Option<F::Output>
    where
        F: core::future::Future,
    {
        let mut cx = Context::from_waker(Waker::noop());
        match fut.poll(&mut cx) {
            Poll::Ready(out) => Option::Some(out),
            Poll::Pending => Option::None,
        }
    }

    /// 测试目标：`flush_async` 的完成点是**发送环排空**，而不是「已经封口」。
    /// - 手段：在内存环上建一对半部，写入 3 字节后开始 `flush_async` 并轮询一次；
    ///   随后用接收半边把这 3 字节读走，再模拟写循环报告一次「发送方向有进展」，
    ///   最后再轮询一次。
    /// - 判断：第一次轮询为挂起（环里还有数据、且没有任何执行者会取走它）；读空并
    ///   通知之后得到 `Ok(())`——若实现把完成点写成「`FIN` 已发」，第一次轮询就会
    ///   错误地就绪，或第二次轮询仍挂起，两种情况都会让本用例失败。
    async fn tx_flush_async_waits_for_ring_to_drain() {
        let (mut tx, mut rx) = make_halves_();
        let payload = [1u8, 2, 3];
        try_write_all_(&mut tx, &payload)
            .await
            .expect("写入内存环应当成功");

        let mut flush = core::pin::pin!(core::future::IntoFuture::into_future(TrBuffFlush::flush_async(&mut tx)));
        assert!(
            poll_once_(flush.as_mut()).is_none(),
            "发送环未排空时 flush_async 不应就绪"
        );

        let mut got = [0u8; 3];
        try_read_exact_(&mut rx, &mut got)
            .await
            .expect("把发送环读空应当成功");
        assert_eq!(got, payload);
        // 模拟写循环：取走数据之后报告一次进展（生产代码里由 `drain_one_` 调用）。
        rx.owner_.notify_tx_progress_();

        match poll_once_(flush.as_mut()) {
            Option::Some(Result::Ok(())) => {}
            other => panic!("排空之后 flush_async 应当就绪，实际 {other:?}"),
        }
    }
    multi_art_test_!(tx_flush_async_waits_for_ring_to_drain);

    /// 测试目标：对端宣告不再接收（`RESET`）之后，未排空的发送方向必须让
    /// `flush_async` **报错返回**，而不是永久挂起。
    /// - 手段：写入 1 字节（无人取走），开始 `flush_async` 并轮询一次；随后在共享
    ///   状态上置 `PEER_RESET` 并唤醒发送方向的等待者，再轮询一次。
    /// - 判断：第一次挂起；置位并唤醒之后得到 `Err(Closing)`——这些字节已经被对端
    ///   授权放弃，报「关闭」是与协议一致的终局。
    async fn tx_flush_async_fails_after_peer_reset() {
        let (mut tx, rx) = make_halves_();
        try_write_all_(&mut tx, &[7u8])
            .await
            .expect("写入内存环应当成功");

        let mut flush = core::pin::pin!(core::future::IntoFuture::into_future(TrBuffFlush::flush_async(&mut tx)));
        assert!(poll_once_(flush.as_mut()).is_none(), "初始应当挂起");

        rx.owner_.set_peer_reset_();
        rx.owner_.notify_tx_progress_();

        match poll_once_(flush.as_mut()) {
            Option::Some(Result::Err(ProducerError::Closing)) => {}
            other => panic!("对端 RESET 之后 flush_async 应当报 Closing，实际 {other:?}"),
        }
    }
    multi_art_test_!(tx_flush_async_fails_after_peer_reset);

    /// 测试目标：`close_async` 先**同步封口**，再等 `FIN` 上线。
    /// - 手段：开始 `close_async` 并轮询一次；断言此时发送环的生产端已经关闭；
    ///   随后置「本端 `FIN` 已发」位并唤醒等待者，再轮询一次。
    /// - 判断：第一次挂起但**封口动作已经生效**（`is_tx_closed` 为真）；置位并唤醒
    ///   之后得到 `Ok(())`。
    async fn tx_close_async_seals_then_waits_for_fin() {
        let (mut tx, rx) = make_halves_();

        let mut close = core::pin::pin!(core::future::IntoFuture::into_future(TrBuffFlush::close_async(&mut tx)));
        assert!(
            poll_once_(close.as_mut()).is_none(),
            "FIN 未上线时 close_async 不应就绪"
        );
        assert!(
            rx.is_tx_closed(),
            "close_async 的首次推进就应当关掉发送环的生产端"
        );

        rx.owner_.set_local_fin_sent_();
        rx.owner_.notify_tx_progress_();

        match poll_once_(close.as_mut()) {
            Option::Some(Result::Ok(())) => {}
            other => panic!("FIN 上线之后 close_async 应当就绪，实际 {other:?}"),
        }
    }
    multi_art_test_!(tx_close_async_seals_then_waits_for_fin);

    /// 测试目标：封口**幂等**——`close` 与 `drop` 复用同一套收尾时不会重复生效。
    /// - 手段：先调同步 `close`，读出状态字里的首置位（应当已经置上）；再调一次
    ///   `close`，最后丢弃发送半边。
    /// - 判断：第二次读首置位为 `false`（说明第一次已经置位、且不会重复投递
    ///   收尾提示）；重复 `close` 与随后的 `drop` 都不失败。
    async fn tx_close_is_idempotent_across_drop() {
        let (mut tx, _rx) = make_halves_();

        TrBuffTryFlush::close(&mut tx).expect("首次封口不应失败");
        assert!(
            !tx.owner_.set_app_tx_closed_(),
            "封口位应当已经由首次 close 置上"
        );
        TrBuffTryFlush::close(&mut tx).expect("重复封口应当幂等成功");
        // `drop` 走同一套收尾：这里只需不 panic，且不再产生第二条收尾提示。
        drop(tx);
    }
    multi_art_test_!(tx_close_is_idempotent_across_drop);

    /// 测试目标：`TrChannelRx::close_async` 等的是**本端 `RESET` 上线**。
    /// - 手段：开始 `close_async` 并轮询一次；断言接收环的消费端已经关闭；随后置
    ///   「`RESET` 已上线」位并唤醒接收方向的等待者，再轮询一次。
    /// - 判断：第一次挂起且接收方向已关闭（`is_rx_closed` 为真）；置位并唤醒之后
    ///   得到 `Ok(())`。
    async fn rx_close_async_waits_for_reset_to_flush() {
        let (tx, mut rx) = make_halves_();

        let mut close = core::pin::pin!(core::future::IntoFuture::into_future(TrChannelRx::close_async(&mut rx)));
        assert!(
            poll_once_(close.as_mut()).is_none(),
            "RESET 未上线时 close_async 不应就绪"
        );
        assert!(
            tx.is_rx_closed(),
            "close_async 的首次推进就应当关掉接收环的消费端"
        );

        tx.owner_.set_local_reset_flushed_();
        tx.owner_.notify_rx_progress_();

        match poll_once_(close.as_mut()) {
            Option::Some(Result::Ok(())) => {}
            other => panic!("RESET 上线之后 close_async 应当就绪，实际 {other:?}"),
        }
    }
    multi_art_test_!(rx_close_async_waits_for_reset_to_flush);

    /// 测试目标：对端已经宣告不再发送（`FIN`）时，关闭接收方向无需再等 `RESET`。
    /// - 手段：先在共享状态上置 `PEER_FIN`，再开始 `close_async` 并轮询。
    /// - 判断：首次轮询即得到 `Ok(())`——接收方向本来就到头了，不存在「还要通知
    ///   对端停止发送」这件事。
    async fn rx_close_async_completes_when_peer_fin() {
        let (tx, mut rx) = make_halves_();
        tx.owner_.set_peer_fin_();
        tx.owner_.notify_rx_progress_();

        let mut close = core::pin::pin!(core::future::IntoFuture::into_future(TrChannelRx::close_async(&mut rx)));
        match poll_once_(close.as_mut()) {
            Option::Some(Result::Ok(())) => {}
            other => panic!("对端 FIN 之后 close_async 应当立即就绪，实际 {other:?}"),
        }
    }
    multi_art_test_!(rx_close_async_completes_when_peer_fin);

    /// 测试目标：连接级终局（空闲超时）之下，`close_async` 必须**报错返回**。
    /// - 手段：开始 `close_async` 并轮询一次确认挂起；随后认领一次 `IdleTimeout`
    ///   中止（它会发布不可忽略通知）并唤醒两侧等待者，再轮询一次。
    /// - 判断：第一次挂起；中止之后得到 `Err(Closing)`——那条 `RESET` 不可能再送达。
    async fn rx_close_async_fails_on_abort() {
        let (_tx, mut rx) = make_halves_();
        // future 借走 `rx`，因此先克隆共享状态句柄：中止与唤醒都作用在它上面。
        let owner = rx.owner_.clone();

        let mut close = core::pin::pin!(core::future::IntoFuture::into_future(TrChannelRx::close_async(&mut rx)));
        assert!(poll_once_(close.as_mut()).is_none(), "初始应当挂起");

        assert!(
            owner.claim_abort_(AbortCode_::IdleTimeout),
            "首次认领中止应当成功"
        );
        owner.notify_both_progress_();

        match poll_once_(close.as_mut()) {
            Option::Some(Result::Err(ConsumerError::Closing)) => {}
            other => panic!("空闲超时之后 close_async 应当报 Closing，实际 {other:?}"),
        }
    }
    multi_art_test_!(rx_close_async_fails_on_abort);

    /// 测试目标：等待可以被调用方的取消令牌打断，且**已经完成的封口不回滚**。
    /// - 手段：用一个**已取消**的令牌包住发送半边的 `close_async` 并 await。
    /// - 判断：得到 `Err(Cancelled)`；同时发送环的生产端已经关闭（封口是状态迁移，
    ///   不是一次可回滚的提交）。
    async fn close_async_cancels_but_keeps_seal() {
        let (mut tx, _rx) = make_halves_();

        let out = TrMayCancel::may_cancel_with(
            TrBuffFlush::close_async(&mut tx),
            CancelledToken::new(),
        )
        .await;
        match out {
            Result::Err(ProducerError::Cancelled) => {}
            other => panic!("取消之后应当报 Cancelled，实际 {other:?}"),
        }
        assert!(
            tx.is_tx_closed(),
            "取消只结束这次等待，封口本身已经完成"
        );
    }
    multi_art_test_!(close_async_cancels_but_keeps_seal);

    /// 测试发送方向的 flush 判据：空环就绪、有积压等待、对端 RESET 后放弃。
    /// - 手段：`make_halves_` 后先看空环，再写 3 字节制造积压，最后置 peer RESET。
    /// - 判断：`Some(Ok)` → `None` → `Some(Err(Closing))`，且 `tx_drained_` /
    ///   `tx_terminated_` 在同一时刻给出对应结论。
    ///
    /// Test the send-side flush readiness across empty / backlogged / terminated.
    /// - Means: fresh halves → empty ring; write 3 bytes; then set peer RESET.
    /// - Criteria: `Some(Ok)` → `None` → `Some(Err(Closing))`, with
    ///   `tx_drained_` / `tx_terminated_` agreeing at each step.
    async fn tx_flush_ready_tracks_drain_and_termination_() {
        let (mut tx, _rx) = make_halves_();
        assert!(tx.tx_drained_(), "新环应当已排空");
        assert!(matches!(tx.tx_flush_ready_(), Option::Some(Result::Ok(()))));

        try_write_all_(&mut tx, &[1u8, 2, 3])
            .await
            .expect("写入内存环应当成功");
        assert!(!tx.tx_drained_(), "写入后环不应为空");
        assert!(!tx.tx_terminated_(), "对端未 RESET、环也未关闭");
        assert!(tx.tx_flush_ready_().is_none(), "有积压且未终止时应继续等待");

        tx.owner_.set_peer_reset_();
        assert!(tx.tx_terminated_(), "对端 RESET 后发送方向应视为终止");
        assert!(matches!(
            tx.tx_flush_ready_(),
            Option::Some(Result::Err(ProducerError::Closing))
        ));
    }
    multi_art_test_!(tx_flush_ready_tracks_drain_and_termination_);

    /// 测试发送方向的 close 判据：等 FIN / 对端 RESET / 本端被中止三种终局。
    /// - 手段：分别构造三对半边，依次置 `LOCAL_FIN_SENT`、peer RESET、abort。
    /// - 判断：未终局时 `None`；FIN 或对端 RESET 为 `Some(Ok)`；abort 为
    ///   `Some(Err(Closing))`。
    ///
    /// Test the send-side close readiness in its three terminal states.
    /// - Means: three fresh pairs; set `LOCAL_FIN_SENT`, peer RESET, and abort.
    /// - Criteria: `None` before any terminal fact; `Some(Ok)` for FIN / peer
    ///   RESET; `Some(Err(Closing))` after abort.
    async fn tx_close_ready_tracks_fin_reset_and_abort_() {
        let (tx, _rx) = make_halves_();
        assert!(tx.tx_close_ready_().is_none(), "FIN 未发且未终止时应等待");
        tx.owner_.set_local_fin_sent_();
        assert!(matches!(tx.tx_close_ready_(), Option::Some(Result::Ok(()))));

        let (tx_reset, _rx_reset) = make_halves_();
        tx_reset.owner_.set_peer_reset_();
        assert!(matches!(
            tx_reset.tx_close_ready_(),
            Option::Some(Result::Ok(()))
        ));

        let (tx_abort, _rx_abort) = make_halves_();
        assert!(tx_abort.owner_.claim_abort_(AbortCode_::IdleTimeout));
        assert!(matches!(
            tx_abort.tx_close_ready_(),
            Option::Some(Result::Err(ProducerError::Closing))
        ));
    }
    multi_art_test_!(tx_close_ready_tracks_fin_reset_and_abort_);

    /// 测试接收方向的 close 判据：RESET 上线 / 对端 FIN / 写端关闭 / abort。
    /// - 手段：四对半边分别置 `LOCAL_RESET_FLUSHED`、peer FIN、关闭发送环写端，
    ///   以及认领一次 idle-timeout abort。
    /// - 判断：未终局时 `None`；前三种为 `Some(Ok)`；abort 为
    ///   `Some(Err(Closing))`。
    ///
    /// Test the receive-side close readiness in its four terminal states.
    /// - Means: four fresh pairs with `LOCAL_RESET_FLUSHED`, peer FIN, closed
    ///   producer, and an idle-timeout abort respectively.
    /// - Criteria: `None` before any terminal fact; `Some(Ok)` for the first
    ///   three; `Some(Err(Closing))` after abort.
    async fn rx_close_ready_tracks_reset_fin_close_and_abort_() {
        let (_tx, rx) = make_halves_();
        assert!(rx.rx_close_ready_().is_none(), "RESET 未上线时应等待");
        rx.owner_.set_local_reset_flushed_();
        assert!(matches!(rx.rx_close_ready_(), Option::Some(Result::Ok(()))));

        let (_tx_fin, rx_fin) = make_halves_();
        rx_fin.owner_.set_peer_fin_();
        assert!(matches!(
            rx_fin.rx_close_ready_(),
            Option::Some(Result::Ok(()))
        ));

        let (mut tx_closed, rx_closed) = make_halves_();
        tx_closed.ring_.close();
        assert!(rx_closed.is_tx_closed(), "写端关闭应对接收半边可见");
        assert!(matches!(
            rx_closed.rx_close_ready_(),
            Option::Some(Result::Ok(()))
        ));

        let (_tx_abort, rx_abort) = make_halves_();
        assert!(rx_abort.owner_.claim_abort_(AbortCode_::IdleTimeout));
        assert!(matches!(
            rx_abort.rx_close_ready_(),
            Option::Some(Result::Err(ConsumerError::Closing))
        ));
    }
    multi_art_test_!(rx_close_ready_tracks_reset_fin_close_and_abort_);

