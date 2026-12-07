use super::*;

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

