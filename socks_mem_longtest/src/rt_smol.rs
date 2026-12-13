//! smol 装配：真实 TCP + demo 的 `run_phase` 业务逻辑 + 轮次内存快照。

use std::{
    net::SocketAddr,
    process::ExitCode,
    time::{Duration, Instant},
};

use buffex_smol_adapt::DefaultAllocConfig;
use smol::net::{TcpListener, TcpStream};
use smux_core::x_deps::abs_art::TrLocalScope;
use smux_v1_sock_demo::{
    K_DRAIN_TICKS, PhaseParams, PhaseReport, Rt, Rx, Scope, Tx, assert_runtime, drain_scope,
    print_ready_event, run_phase,
};

use crate::{
    cli::{Parsed, SoakOpts, parse_env_args},
    mem::{MemSnap, trim_heap_},
    soak::{
        dials_this_round_, params_of_, print_final_, print_mem_line_, print_probe_final_,
        print_probe_line_, print_settle_, print_slot_line_,
    },
};

/// 二进制入口（由 `smol::block_on` 驱动）。
pub async fn run_main() -> ExitCode {
    let opts = match parse_env_args() {
        Parsed::Options(opts) => opts,
        Parsed::Exit(code) => return code,
    };
    let rt: Rt = smux_core::x_deps::abs_art_facade::default_rt_();
    if let Err(err) = assert_runtime(&rt, opts.peer.runtime) {
        eprintln!("运行失败：{err}");
        return ExitCode::FAILURE;
    }
    let scope: Scope = rt.local_scope();
    match run_soak_(&rt, &scope, &opts).await {
        Ok(()) => ExitCode::SUCCESS,
        Err(err) => {
            eprintln!("长测失败：{err}");
            ExitCode::FAILURE
        }
    }
}

/// 跑 `opts.rounds` 轮：奇数轮 active 拨号，偶数轮 passive 拨号。
async fn run_soak_(
    rt: &Rt,
    scope: &Scope,
    opts: &SoakOpts,
) -> Result<(), Box<dyn std::error::Error>> {
    let listener = TcpListener::bind(opts.peer.listen).await?;
    let actual = listener.local_addr()?;
    print_ready_event(
        opts.peer.runtime,
        opts.peer.role,
        opts.peer.listen,
        actual,
        &opts.peer.tag,
    );
    let params = params_of_(&opts.peer);
    let started = Instant::now();
    let mut sent_bytes = 0u64;
    let mut recv_bytes = 0u64;
    let mut failures = 0u64;
    for round in 1usize..=opts.rounds {
        let dial = dials_this_round_(opts.peer.role, round);
        let stream = if dial {
            connect_retry_(opts.peer.peer).await?
        } else {
            listener.accept().await?.0
        };
        let report = run_conn_(rt, scope, stream, dial, &params, round).await?;
        let mem = MemSnap::read_self();
        sent_bytes = sent_bytes.saturating_add(report.sent_bytes);
        recv_bytes = recv_bytes.saturating_add(report.recv_bytes);
        failures = failures.saturating_add(report.failed_channels);
        print_mem_line_(
            round,
            started.elapsed().as_millis() as u64,
            mem,
            report.sent_bytes,
            report.recv_bytes,
            report.failed_channels,
        );
        print_probe_line_(round);
    }
    print_final_(opts.rounds, failures, sent_bytes, recv_bytes);
    if opts.settle_secs > 0u64 {
        // 再驱动运行时若干秒：让关闭宽限期 / 计时器把上一轮的尾巴收干净。
        scope
            .run_until(smol::Timer::after(Duration::from_secs(opts.settle_secs)))
            .await;
        trim_heap_();
        print_settle_(MemSnap::read_self());
    }
    print_probe_final_();
    if failures > 0u64 {
        return Err(format!("{failures} 条子流失败").into());
    }
    Ok(())
}

/// 在一条已建立的 TCP 连接上跑完一轮，并在 drop 连接后把本地队列驱动到静止。
async fn run_conn_(
    rt: &Rt,
    scope: &Scope,
    stream: TcpStream,
    initiate: bool,
    params: &PhaseParams,
    round: usize,
) -> Result<PhaseReport, Box<dyn std::error::Error>> {
    stream.set_nodelay(true)?;
    // `async-net` 的 `TcpStream` 没有 `into_split`，用 `smol::io::split` 拆读写半边。
    let (rd, wr) = smol::io::split(stream);
    scope
        .run_until(async {
            let rx = Rx::try_new(rd, params.ring_cap, DefaultAllocConfig)?;
            let tx = Tx::try_new_local(wr, params.ring_cap, DefaultAllocConfig)?;
            let (report, conn) = run_phase(rt, tx, rx, initiate, params).await?;
            drain_scope(scope, K_DRAIN_TICKS).await;
            // 不在这里 `close_async`：它依赖对端同步关闭，快速 churn 下会互相等待，
            // 把长测拖成每轮秒级。连接 `drop` 后进入「等待关闭」，由计时循环在
            // `max_channel_timeout`（默认 30 s）内收尾；测试用末尾的 settle 等待
            // 这段尾巴排空（见 `print_settle_`）。
            // 记录 teardown 前的槽位快照：连接在这里还没 drop，槽位里只剩连接级
            // 对象；跨轮比较 live_bytes 即可判断是否有子流 / Tcs 残留。
            let slots = conn.slot_stats();
            drop(conn);
            drain_scope(scope, K_DRAIN_TICKS).await;
            print_slot_line_(round, slots);
            Ok(report)
        })
        .await
}

/// 带重试地连接对端。
async fn connect_retry_(addr: SocketAddr) -> Result<TcpStream, Box<dyn std::error::Error>> {
    let mut last: Option<std::io::Error> = None;
    for _ in 0..100usize {
        match TcpStream::connect(addr).await {
            Ok(stream) => return Ok(stream),
            Err(err) => {
                last = Some(err);
                smol::Timer::after(Duration::from_millis(100)).await;
            }
        }
    }
    Err(Box::new(last.expect("至少尝试过一次连接")))
}
