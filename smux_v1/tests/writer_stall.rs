//! 临时探针：子流被取消 / 对端消失后，**已阻塞在发送环上的写端**是否被唤醒。
//!
//! 本文件是调查 `dev-notes/session-writer-stall-20261114-1610.md` 的失败复现，
//! 尚未定稿；T-A / T-C / T-B 分别对应提示词 §4 的三个用例。
//!
//! Temporary probe: whether a writer already parked on a full channel send ring is
//! woken after the peer cancels the channel / disappears. T-A / T-C / T-B match §4
//! of `dev-notes/session-writer-stall-20261114-1610.md`.

#![feature(allocator_ext)]

mod common;

use buffex::x_deps::abs_buff::{SliceBuffRead};
use core::{
    cell::Cell,
    future::Future,
    marker::PhantomData,
    pin::Pin,
    task::{Context, Poll},
    time::Duration,
};
use std::rc::Rc;

use abs_art::TrLocalScope;
use buffex::{
    ring::ProducerError,
    x_deps::{
        abs_buff::{
            Demand, TrBuffFlush, TrBuffTryFlush, TrBuffTryWrite, TrBuffWrite,
            buffer::TrProducerState,
        },
        abs_cancel,
        anylr::SomeOf,
    },
};
use abs_smux::conn::{TrChannelListener, TrConnection, TrDockBinding};
use abs_art_facade::Runtime;
use futures::future::{Either, select};
use smux_v1::{
    connection::Dock,
    handshake::opts::BasicOpts,
    single_runtime_test_,
};

use crate::common::{AcceptAsyncClosureExt, TrSmokeRt, make_passive_ring_};

/// 取当前后端门面给出的运行时值。
fn current_rt_() -> Runtime {
    abs_art_facade::default_rt_()
}

/// 让出一次执行权，驱动本地队列推进一轮。
async fn yield_once_() {
    let mut yielded = false;
    core::future::poll_fn(|cx| {
        if yielded {
            core::task::Poll::Ready(())
        } else {
            yielded = true;
            cx.waker().wake_by_ref();
            core::task::Poll::Pending
        }
    })
    .await;
}

/// 连续让出 `rounds` 轮，给建流 / 收尾留下调度窗口。
async fn settle_(rounds: usize) {
    for _ in 0..rounds {
        yield_once_().await;
    }
}

/// 看门狗：`secs` 秒后仍未完成就 panic，并带上场景名与已过去的秒数。
async fn watchdog_<RT>(rt: &RT, secs: u64, what: &str)
where
    RT: TrSmokeRt,
{
    rt.delay(Duration::from_secs(secs)).await;
    panic!("{what}：{secs} 秒内写端仍未被唤醒（等发送环空间的生产者永久挂起）");
}

/// 跑一个必须完成的场景；超时由 [`watchdog_`] 判定。
async fn with_watchdog_<F, RT>(rt: &RT, secs: u64, what: &str, fut: F)
where
    F: core::future::Future<Output = ()>,
    RT: TrSmokeRt,
{
    let fut = core::pin::pin!(fut);
    let guard = core::pin::pin!(watchdog_(rt, secs, what));
    match select(fut, guard).await {
        Either::Left(((), _)) => {}
        Either::Right(((), _)) => unreachable!("watchdog_ 只会 panic 或一直 pending"),
    }
}

//-- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ----
// 故障注入：可置位的传输写半边（T-B 用来「让对端静默消失」）
//-- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ----

/// 可置位故障的传输写半边：置位后所有写都返回 `Closing`，对连接而言是传输失败。
///
/// Failable transport write half: once armed, every write reports `Closing`, which
/// the connection treats as a transport failure.
struct FailableTx_<H> {
    half_: H,
    broken_: Rc<Cell<bool>>,
}

impl<H> FailableTx_<H> {
    fn new_(half: H) -> (Self, Rc<Cell<bool>>) {
        let broken = Rc::new(Cell::new(false));
        (
            FailableTx_ {
                half_: half,
                broken_: broken.clone(),
            },
            broken,
        )
    }
}

impl<H> TrBuffTryWrite<u8> for FailableTx_<H>
where
    H: TrBuffTryWrite<u8, Err = ProducerError<usize>>,
{
    type SegmMut<'f>
        = H::SegmMut<'f>
    where
        Self: 'f;

    type Err = ProducerError<usize>;

    fn try_write<'f>(
        &'f mut self,
        demand: &'f Demand<usize>,
    ) -> SomeOf<Self::SegmMut<'f>, Self::Err> {
        if self.broken_.get() {
            return SomeOf::new_right(ProducerError::Closing);
        }
        self.half_.try_write(demand)
    }
}

impl<H> TrBuffWrite<u8> for FailableTx_<H>
where
    H: TrBuffWrite<u8, Err = ProducerError<usize>>,
{
    type WriteAsync<'f>
        =
        FailableWrite_<<H::WriteAsync<'f> as core::future::IntoFuture>::IntoFuture, H::SegmMut<'f>>
    where
        Self: 'f;

    fn write_async<'f>(&'f mut self, demand: &'f Demand<usize>) -> Self::WriteAsync<'f> {
        FailableWrite_ {
            fut_: core::future::IntoFuture::into_future(self.half_.write_async(demand)),
            broken_: self.broken_.clone(),
            _segm_: PhantomData,
        }
    }
}

impl<H> TrBuffTryFlush<u8> for FailableTx_<H>
where
    H: TrBuffTryFlush<u8, Err = ProducerError<usize>>,
{
    fn try_flush(&mut self) -> Result<(), ProducerError<usize>> {
        if self.broken_.get() {
            return Result::Err(ProducerError::Closing);
        }
        self.half_.try_flush()
    }

    fn close(&mut self) -> Result<(), ProducerError<usize>> {
        if self.broken_.get() {
            return Result::Err(ProducerError::Closing);
        }
        self.half_.close()
    }
}

impl<H> TrBuffFlush<u8> for FailableTx_<H>
where
    H: TrBuffFlush<u8, Err = ProducerError<usize>>,
{
    type FlushAsync<'f>
        = H::FlushAsync<'f>
    where
        Self: 'f;

    fn flush_async(&mut self) -> Self::FlushAsync<'_> {
        self.half_.flush_async()
    }

    type CloseAsync<'f>
        = H::CloseAsync<'f>
    where
        Self: 'f;

    fn close_async(&mut self) -> Self::CloseAsync<'_> {
        self.half_.close_async()
    }
}

impl<H> TrProducerState for FailableTx_<H>
where
    H: TrProducerState,
{
    fn producer_state(&self) -> Option<(usize, bool)> {
        if self.broken_.get() {
            return Option::Some((0usize, true));
        }
        self.half_.producer_state()
    }
}

/// [`FailableTx_`] 的等待体：置位后立刻给出写失败，否则转发内层 future。
struct FailableWrite_<F, S> {
    fut_: F,
    broken_: Rc<Cell<bool>>,
    _segm_: PhantomData<fn() -> S>,
}

impl<F, S> Future for FailableWrite_<F, S>
where
    F: Future<Output = SomeOf<S, ProducerError<usize>>>,
{
    type Output = SomeOf<S, ProducerError<usize>>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        // SAFETY: 本类型是普通结构体、无自引用，且不实现自定义投影逻辑。
        let this = unsafe { self.get_unchecked_mut() };
        if this.broken_.get() {
            return Poll::Ready(SomeOf::new_right(ProducerError::Closing));
        }
        let fut = unsafe { Pin::new_unchecked(&mut this.fut_) };
        fut.poll(cx)
    }
}

impl<'a, F, S> abs_cancel::TrMayCancel<'a> for FailableWrite_<F, S>
where
    F: Future<Output = SomeOf<S, ProducerError<usize>>> + 'a,
    S: 'a,
{
    type MayCancelFuture<'f, C>
        = FailableWrite_<F, S>
    where
        'f: 'a,
        Self: 'f,
        C: 'f + abs_cancel::TrCancellationToken;

    type MayCancelOutput = F::Output;

    fn may_cancel_with<C>(self, _cancel: C) -> Self::MayCancelFuture<'a, C>
    where
        C: 'a + abs_cancel::TrCancellationToken,
    {
        self
    }
}

/// T-A：A 的写端已经阻塞在发送环上，B 丢弃同一子流的**收发两半**。
///
/// - 构造：B 监听、A 打开；B 侧的接收环故意不读，A 写 8 KiB（发送环 4 KiB），
///   因此 A 在环满后 park；随后 B drop `ChannelTx` + `ChannelRx`。
/// - 判断：A 的 `write_all` 必须在 3 秒内返回错误，而不是永久 `Pending`。
///
/// T-A: the writer is parked on a full send ring when B drops both halves.
///
/// - Setup: B listens, A opens; B never reads, A writes 8 KiB into a 4 KiB ring
///   so its writer parks; then B drops both `ChannelTx` and `ChannelRx`.
/// - Verdict: A's `write_all` must return an error within 3 s, never stay pending.
async fn writer_wakes_on_peer_close_() {
    let (a_tx, b_rx) = make_passive_ring_(common::K_NET_BUFFER_SIZE);
    let (b_tx, a_rx) = make_passive_ring_(common::K_NET_BUFFER_SIZE);
    let rt = current_rt_();
    let scope = rt.local_scope();

    let scenario = async {
        let (conn_a, conn_b) = common::connect_pair_::<
            common::SmokeMuxConfig<_, _, _>,
            common::SmokeMuxConfig<_, _, _>,
            _,
            _,
            _,
            _,
            _,
        >(&rt, &scope, a_tx, a_rx, b_tx, b_rx)
        .await;

        let dock_b = Dock::new(1u32);
        let mut binding_b = conn_b
            .bind_async(dock_b)
            .await
            .expect("B 侧绑定监听 dock 应当成功");
        let mut listener = binding_b
            .listen_async_default()
            .await
            .expect("B 侧建立 listener 应当成功");

        let dock_a = Dock::new(0x2001u32);
        let mut binding_a = conn_a
            .bind_async(dock_a)
            .await
            .expect("A 侧绑定发起 dock 应当成功");
        let mut empty = SliceBuffRead::new(&[]);
        let mut handle = binding_a
            .open_channel_async(dock_b, &mut empty)
            .await
            .expect("A 侧发起子流应当成功");

        let (opened, incoming) = futures::join!(
            async {
                let mut welcome = SliceBuffRead::new(&[]);
                handle
                    .accept_async_closure(&mut welcome, || {
                        (
                            common::make_channel_buff_with_(4096usize),
                            common::make_channel_buff_with_(4096usize),
                        )
                    })
                    .await
            },
            async {
                let mut incoming = listener
                    .income_async()
                    .await
                    .expect("B 侧应当取到入向建流请求");
                let mut welcome = SliceBuffRead::new(&[]);
                incoming
                    .accept_async_closure(&mut welcome, || {
                        (
                            common::make_channel_buff_with_(4096usize),
                            common::make_channel_buff_with_(4096usize),
                        )
                    })
                    .await
            },
        );
        let (mut tx_a, _rx_a) = opened.expect("A 侧最终裁决应当成功");
        let (tx_b, rx_b) = incoming.expect("B 侧最终裁决应当成功");

        let payload = vec![0xA5u8; 256usize * 1024usize];
        let writer = async { tx_a.write_all(&payload).await };
        let saboteur = async {
            settle_(3000).await;
            drop(tx_b);
            drop(rx_b);
        };
        let body = async {
            let (write_result, ()) = futures::join!(writer, saboteur);
            assert!(
                write_result.is_err(),
                "对端关闭子流后，已阻塞的写端必须拿到错误"
            );
        };
        with_watchdog_(&rt, 3u64, "T-A", body).await;
    };
    scope.run_until(scenario).await;
}
single_runtime_test_!(writer_wakes_on_peer_close_);

/// T-C：连接仍然活着，对端只丢弃**接收半边**（回 `RESET`），写端持续写。
///
/// - 构造：同 T-A，但 B 只 drop `ChannelRx`，`ChannelTx` 保持打开。
/// - 判断：A 的持续写必须在 3 秒内拿到错误；这同时回答「排空 vs RESET」的语义
///   问题——`RESET` 之后本端发送方向必须终止。
///
/// T-C: the connection stays alive while the peer drops only its receive half
/// (sends `RESET`) and the writer keeps writing.
///
/// - Setup: like T-A, but B drops only `ChannelRx` and keeps `ChannelTx`.
/// - Verdict: A's sustained write must error within 3 s; this also settles the
///   "drain vs RESET" question — the send direction must end after `RESET`.
async fn writer_wakes_on_peer_reset_() {
    let (a_tx, b_rx) = make_passive_ring_(common::K_NET_BUFFER_SIZE);
    let (b_tx, a_rx) = make_passive_ring_(common::K_NET_BUFFER_SIZE);
    let rt = current_rt_();
    let scope = rt.local_scope();

    let scenario = async {
        let (conn_a, conn_b) = common::connect_pair_::<
            common::SmokeMuxConfig<_, _, _>,
            common::SmokeMuxConfig<_, _, _>,
            _,
            _,
            _,
            _,
            _,
        >(&rt, &scope, a_tx, a_rx, b_tx, b_rx)
        .await;

        let dock_b = Dock::new(1u32);
        let mut binding_b = conn_b
            .bind_async(dock_b)
            .await
            .expect("B 侧绑定监听 dock 应当成功");
        let mut listener = binding_b
            .listen_async_default()
            .await
            .expect("B 侧建立 listener 应当成功");

        let dock_a = Dock::new(0x2002u32);
        let mut binding_a = conn_a
            .bind_async(dock_a)
            .await
            .expect("A 侧绑定发起 dock 应当成功");
        let mut empty = SliceBuffRead::new(&[]);
        let mut handle = binding_a
            .open_channel_async(dock_b, &mut empty)
            .await
            .expect("A 侧发起子流应当成功");

        let (opened, incoming) = futures::join!(
            async {
                let mut welcome = SliceBuffRead::new(&[]);
                handle
                    .accept_async_closure(&mut welcome, || {
                        (
                            common::make_channel_buff_with_(4096usize),
                            common::make_channel_buff_with_(4096usize),
                        )
                    })
                    .await
            },
            async {
                let mut incoming = listener
                    .income_async()
                    .await
                    .expect("B 侧应当取到入向建流请求");
                let mut welcome = SliceBuffRead::new(&[]);
                incoming
                    .accept_async_closure(&mut welcome, || {
                        (
                            common::make_channel_buff_with_(4096usize),
                            common::make_channel_buff_with_(4096usize),
                        )
                    })
                    .await
            },
        );
        let (mut tx_a, _rx_a) = opened.expect("A 侧最终裁决应当成功");
        let (_tx_b, rx_b) = incoming.expect("B 侧最终裁决应当成功");

        let payload = vec![0x5Au8; 256usize * 1024usize];
        let writer = async {
            tx_a.write_all(&payload).await
        };
        let saboteur = async {
            settle_(3000).await;
            drop(rx_b);
            // 保持 `_tx_b` 存活：本用例只让接收方向收尾（RESET）。
        };
        let body = async {
            let (write_result, ()) = futures::join!(writer, saboteur);
            assert!(
                write_result.is_err(),
                "对端 RESET 之后，已阻塞的写端必须拿到错误"
            );
        };
        with_watchdog_(&rt, 3u64, "T-C", body).await;
    };
    scope.run_until(scenario).await;
}
single_runtime_test_!(writer_wakes_on_peer_reset_);

/// T-B：对端存活但停止一切收发，`max_channel_timeout` 到期必须唤醒写端。
///
/// - 构造：A→B 的**传输环只有 256 字节**、B 的接收环 64 KiB；A 写 8 KiB 后
///   mux 卡在传输写、应用卡在发送环；随后把 B 侧所有句柄（含连接）丢掉，使
///   B 的循环停止且不再发 `PULSE`。协商 `max_channel_timeout = 1 s`。
/// - 判断：A 的写端必须在 5 秒内拿到错误（`IdleTimeout` 或 `Closing`）。修复前
///   mux 卡在传输写、处理不了 `HINT_W_RELEASED`，写端会永久挂起。
///
/// T-B: the peer is alive but silent; `max_channel_timeout` expiry must wake the
/// writer.
///
/// - Setup: A→B transport ring is only 256 bytes and B's receive ring is 64 KiB;
///   A writes 8 KiB so the mux blocks on transport and the app blocks on its send
///   ring. Then every B-side handle (including the connection) is dropped so B's
///   loops stop and no `PULSE` is sent. `max_channel_timeout = 1 s`.
/// - Verdict: A's writer must error within 5 s (`IdleTimeout` or `Closing`).
///   Before the fix the mux is stuck in the transport write and cannot process
///   `HINT_W_RELEASED`, so the writer hangs forever.
async fn writer_wakes_on_idle_timeout_() {
    let (a_tx, b_rx) = make_passive_ring_(256usize);
    let (b_tx, a_rx) = make_passive_ring_(common::K_NET_BUFFER_SIZE);
    let (b_tx, broken) = FailableTx_::new_(b_tx);
    let rt = current_rt_();
    let scope = rt.local_scope();

    let scenario = async {
        let opts = BasicOpts {
            max_channel_timeout: Duration::from_secs(1u64),
            max_channel_wait_close: Duration::from_secs(1u64),
            ..BasicOpts::default()
        };
        let (conn_a, conn_b) = common::connect_pair_with_opts_::<
            common::SmokeMuxConfig<_, _, _>,
            common::SmokeMuxConfig<FailableTx_<_>, _, _>,
            _,
            _,
            _,
            _,
            _,
        >(&rt, &scope, a_tx, a_rx, b_tx, b_rx, opts.clone(), opts)
        .await;

        let dock_b = Dock::new(1u32);
        let mut binding_b = conn_b
            .bind_async(dock_b)
            .await
            .expect("B 侧绑定监听 dock 应当成功");
        let mut listener = binding_b
            .listen_async_default()
            .await
            .expect("B 侧建立 listener 应当成功");

        let dock_a = Dock::new(0x2003u32);
        let mut binding_a = conn_a
            .bind_async(dock_a)
            .await
            .expect("A 侧绑定发起 dock 应当成功");
        let mut empty = SliceBuffRead::new(&[]);
        let mut handle = binding_a
            .open_channel_async(dock_b, &mut empty)
            .await
            .expect("A 侧发起子流应当成功");

        let (opened, incoming) = futures::join!(
            async {
                let mut welcome = SliceBuffRead::new(&[]);
                handle
                    .accept_async_closure(&mut welcome, || {
                        (
                            common::make_channel_buff_with_(4096usize),
                            common::make_channel_buff_with_(4096usize),
                        )
                    })
                    .await
            },
            async {
                let mut incoming = listener
                    .income_async()
                    .await
                    .expect("B 侧应当取到入向建流请求");
                let mut welcome = SliceBuffRead::new(&[]);
                incoming
                    .accept_async_closure(&mut welcome, || {
                        (
                            common::make_channel_buff_with_(4096usize),
                            common::make_channel_buff_with_(64usize * 1024usize),
                        )
                    })
                    .await
            },
        );
        let (mut tx_a, _rx_a) = opened.expect("A 侧最终裁决应当成功");
        let (tx_b, rx_b) = incoming.expect("B 侧最终裁决应当成功");

        let payload = vec![0x3Cu8; 256usize * 1024usize];
        let writer = async { tx_a.write_all(&payload).await };
        let saboteur = async {
            // 先让 A 进入「应用环有积压」的状态；B 的 demux 此刻仍在排空 A 的传输。
            // 5 轮让出足够让写端开始跑，又不足以把 64 KiB 窗口用光——窗口若已用光，
            // A 的 mux 会在 park 里等额度而不是卡在传输写，就测不到目标路径。
            settle_(5).await;
            // 注入 B 的传输写失败，再丢掉 B 的发送半边：B 的 mux 去写 FIN 时撞上
            // 失败，整条 B 连接判死、循环退出——A 侧既收不到 FIN/RESET，也再没有
            // 人排空 A→B 的传输环。于是 A 的 mux 卡在传输写、应用卡在发送环。
            broken.set(true);
            drop(tx_b);
            settle_(2000).await;
            drop(rx_b);
            drop(listener);
            drop(binding_b);
            drop(conn_b);
        };
        let body = async {
            let (write_result, ()) = futures::join!(writer, saboteur);
            assert!(
                write_result.is_err(),
                "空闲超时到期后，已阻塞的写端必须拿到错误"
            );
        };
        with_watchdog_(&rt, 5u64, "T-B", body).await;
    };
    scope.run_until(scenario).await;
}
single_runtime_test_!(writer_wakes_on_idle_timeout_);
