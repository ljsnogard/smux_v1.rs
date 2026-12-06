use super::*;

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

