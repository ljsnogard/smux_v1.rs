use super::*;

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

