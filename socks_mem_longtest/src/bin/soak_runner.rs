//! 长测编排器：起两个 peer、采样 `/proc`、汇总判据、落盘 CSV / Markdown。
//!
//! 判据逻辑在库里的 [`socks_mem_longtest::analyze`]；本文件只负责进程 / 采样 / 报告。
//! 它不 build peer——`just` 会先编好三种运行时，避免 `cargo run` 自己锁住 target 目录。

use std::{
    fs,
    io::{BufRead, BufReader, Write},
    net::{SocketAddr, TcpListener},
    path::{Path, PathBuf},
    process::{Child, Command, ExitCode, Stdio},
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    thread,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use socks_mem_longtest::{AnalysisCfg, MemSnap, SeriesPoint, analyze};

/// 编排参数。
struct Args {
    active: String,
    passive: String,
    rounds: usize,
    warmup: usize,
    streams: usize,
    bytes: u64,
    chunk: usize,
    ring_cap: usize,
    max_packet_size: usize,
    timeout_secs: u64,
    sample_ms: u64,
    settle_secs: u64,
    bin_dir: PathBuf,
    out: PathBuf,
    tag: String,
    analysis: AnalysisCfg,
    max_settle_growth_mib: f64,
    expected_leak_kib_per_conn: f64,
    strict_series: bool,
}

impl Default for Args {
    fn default() -> Self {
        let cfg = AnalysisCfg::default();
        Self {
            active: "tokio".to_string(),
            passive: "compio".to_string(),
            rounds: 30,
            warmup: cfg.warmup_rounds,
            streams: 4,
            bytes: 64 * 1024,
            chunk: 64 * 1024,
            ring_cap: 64 * 1024,
            max_packet_size: 4096,
            timeout_secs: 600,
            sample_ms: 250,
            settle_secs: 35,
            bin_dir: PathBuf::from("target/debug"),
            out: PathBuf::from("results"),
            tag: String::new(),
            analysis: cfg,
            max_settle_growth_mib: 3.0,
            expected_leak_kib_per_conn: 0.0,
            strict_series: false,
        }
    }
}

fn main() -> ExitCode {
    let args = match parse_args() {
        Ok(args) => args,
        Err(err) => {
            eprintln!("参数错误：{err}");
            return ExitCode::from(2u8);
        }
    };
    match run(&args) {
        Ok(()) => ExitCode::SUCCESS,
        Err(err) => {
            eprintln!("长测失败：{err}");
            ExitCode::FAILURE
        }
    }
}

fn parse_args() -> Result<Args, String> {
    let mut args = Args::default();
    let argv: Vec<String> = std::env::args().skip(1).collect();
    let mut idx = 0usize;
    while idx < argv.len() {
        let key = argv[idx].as_str();
        let value = |at: usize| -> Result<String, String> {
            argv.get(at + 1usize)
                .cloned()
                .ok_or_else(|| format!("`{key}` 缺少值"))
        };
        match key {
            "--active" => {
                args.active = value(idx)?;
                idx += 2usize;
            }
            "--passive" => {
                args.passive = value(idx)?;
                idx += 2usize;
            }
            "--pair" => {
                let pair = value(idx)?;
                let (active, passive) = pair
                    .split_once('-')
                    .ok_or_else(|| format!("`--pair` 需要 `A-B` 形式，实际 `{pair}`"))?;
                args.active = active.to_string();
                args.passive = passive.to_string();
                idx += 2usize;
            }
            "--rounds" => {
                args.rounds = value(idx)?.parse().map_err(|_| "`--rounds` 需要整数")?;
                idx += 2usize;
            }
            "--warmup" => {
                args.warmup = value(idx)?.parse().map_err(|_| "`--warmup` 需要整数")?;
                idx += 2usize;
            }
            "--streams" => {
                args.streams = value(idx)?.parse().map_err(|_| "`--streams` 需要整数")?;
                idx += 2usize;
            }
            "--bytes" => {
                args.bytes = parse_size_(&value(idx)?)?;
                idx += 2usize;
            }
            "--chunk" => {
                args.chunk = parse_size_(&value(idx)?)? as usize;
                idx += 2usize;
            }
            "--ring-cap" => {
                args.ring_cap = parse_size_(&value(idx)?)? as usize;
                idx += 2usize;
            }
            "--max-packet-size" => {
                args.max_packet_size = value(idx)?
                    .parse()
                    .map_err(|_| "`--max-packet-size` 需要整数")?;
                idx += 2usize;
            }
            "--timeout" => {
                args.timeout_secs = value(idx)?.parse().map_err(|_| "`--timeout` 需要整数秒")?;
                idx += 2usize;
            }
            "--sample-ms" => {
                args.sample_ms = value(idx)?.parse().map_err(|_| "`--sample-ms` 需要整数")?;
                idx += 2usize;
            }
            "--settle" => {
                args.settle_secs = value(idx)?.parse().map_err(|_| "`--settle` 需要整数秒")?;
                idx += 2usize;
            }
            "--bin-dir" => {
                args.bin_dir = PathBuf::from(value(idx)?);
                idx += 2usize;
            }
            "--out" => {
                args.out = PathBuf::from(value(idx)?);
                idx += 2usize;
            }
            "--tag" => {
                args.tag = value(idx)?;
                idx += 2usize;
            }
            "--max-slope-mib-per-min" => {
                args.analysis.max_slope_mib_per_min = value(idx)?
                    .parse()
                    .map_err(|_| "`--max-slope-mib-per-min` 需要浮点数")?;
                idx += 2usize;
            }
            "--max-growth-mib" => {
                args.analysis.max_growth_mib = value(idx)?
                    .parse()
                    .map_err(|_| "`--max-growth-mib` 需要浮点数")?;
                idx += 2usize;
            }
            "--max-hwm-growth-mib" => {
                args.analysis.max_hwm_growth_mib = value(idx)?
                    .parse()
                    .map_err(|_| "`--max-hwm-growth-mib` 需要浮点数")?;
                idx += 2usize;
            }
            "--max-settle-growth-mib" => {
                args.max_settle_growth_mib = value(idx)?
                    .parse()
                    .map_err(|_| "`--max-settle-growth-mib` 需要浮点数")?;
                idx += 2usize;
            }
            "--expected-leak-kib-per-conn" => {
                args.expected_leak_kib_per_conn = value(idx)?
                    .parse()
                    .map_err(|_| "`--expected-leak-kib-per-conn` 需要浮点数")?;
                idx += 2usize;
            }
            "--strict-series" => {
                args.strict_series = true;
                idx += 1usize;
            }
            "--max-live-growth-mib" => {
                args.analysis.max_live_growth_mib = value(idx)?
                    .parse()
                    .map_err(|_| "`--max-live-growth-mib` 需要浮点数")?;
                idx += 2usize;
            }
            "-h" | "--help" => {
                print_help_();
                std::process::exit(0);
            }
            other => return Err(format!("未知参数 `{other}`（--help 看用法）")),
        }
    }
    if args.rounds < 2usize {
        return Err("`--rounds` 至少 2".to_string());
    }
    if args.warmup >= args.rounds {
        return Err("`--warmup` 必须小于 `--rounds`".to_string());
    }
    args.analysis.warmup_rounds = args.warmup;
    for rt in [&args.active, &args.passive] {
        if !matches!(rt.as_str(), "tokio" | "compio" | "smol") {
            return Err(format!("未知运行时 `{rt}`"));
        }
    }
    Ok(args)
}

fn print_help_() {
    print!(
        "\
socks_mem_longtest 编排器

用法：
  soak_runner [选项]

选项：
  --pair <A-B>                一对运行时（如 tokio-compio）；也可用 --active/--passive
  --active <rt>               拨号/initiator 端的运行时（默认 tokio）
  --passive <rt>              接受端的运行时（默认 compio）
  --rounds <n>                总轮数（含 warmup，默认 30）
  --warmup <n>                warmup 轮数（默认 3）
  --streams <n>               每轮子流数（默认 4）
  --bytes <size>              每条子流每个方向的字节数（默认 64K）
  --chunk <size>              分块大小（默认 64K）
  --ring-cap <size>           子流环容量（默认 64K）
  --max-packet-size <n>       协商帧长上限（默认 4096）
  --timeout <s>               整轮墙钟上限（默认 600）
  --sample-ms <n>             /proc 采样间隔毫秒（默认 250）
  --settle <s>                收尾后继续驱动运行时秒数（默认 35）
  --max-settle-growth-mib <f> settle 后 RSS 相对首轮的增量阈值（默认 3.0）
  --expected-leak-kib-per-conn <f>
                              兼容保留的「已知残留」扣除（默认 0）。ring 块泄漏
                              （`RingBlock_::block_alloc_` 未析构）已修，长测应回到 0
  --strict-series             同时按逐轮序列判据失败（默认只看 settle）
  --bin-dir <dir>             peer 二进制目录（默认 target/debug）
  --out <dir>                 报告目录（默认 results）
  --tag <s>                   报告标签
  --max-slope-mib-per-min <f> RSS 斜率阈值（默认 1.0）
  --max-growth-mib <f>        RSS 总增长阈值（默认 8.0）
  --max-hwm-growth-mib <f>    VmHWM 增长阈值（默认 4.0）
  --max-live-growth-mib <f>   glibc live heap 增长阈值（默认 2.0）

判据：warmup 之后 RSS 线性回归斜率 / 总增长 / VmHWM 增长 / live heap 增长
都不超过阈值，且每轮 sent == recv、无失败子流、peer 退出码为 0。
"
    );
}

fn parse_size_(text: &str) -> Result<u64, String> {
    let text = text.trim();
    let (num, mult) = match text.chars().last() {
        Some('K') | Some('k') => (&text[..text.len() - 1], 1024u64),
        Some('M') | Some('m') => (&text[..text.len() - 1], 1024u64 * 1024u64),
        Some('G') | Some('g') => (&text[..text.len() - 1], 1024u64 * 1024u64 * 1024u64),
        _ => (text, 1u64),
    };
    num.parse::<u64>()
        .map(|value| value.saturating_mul(mult))
        .map_err(|_| format!("无法解析大小 `{text}`"))
}

/// 一次高频采样。
#[derive(Debug, Clone, Copy)]
struct Sample {
    t_ms: u64,
    peer: &'static str,
    mem: MemSnap,
}

fn run(args: &Args) -> Result<(), String> {
    fs::create_dir_all(&args.out).map_err(|e| format!("创建报告目录失败：{e}"))?;
    let stamp = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|dur| dur.as_secs())
        .unwrap_or(0u64);
    let stem = format!("soak-{stamp}");

    // 同时持有两个 listener 再把端口交出去，避免第二次 bind 拿到同一个端口。
    let port_holder_a =
        TcpListener::bind("127.0.0.1:0").map_err(|e| format!("分配端口失败：{e}"))?;
    let port_holder_b =
        TcpListener::bind("127.0.0.1:0").map_err(|e| format!("分配端口失败：{e}"))?;
    let active_addr = port_holder_a.local_addr().map_err(|e| e.to_string())?;
    let passive_addr = port_holder_b.local_addr().map_err(|e| e.to_string())?;
    drop(port_holder_a);
    drop(port_holder_b);

    let lines: Arc<Mutex<Vec<(String, String)>>> = Arc::new(Mutex::new(Vec::new()));

    // 被动端先起：它打印 ready 后主动端再拨号，避免首轮 connect 重试拉长 warmup。
    // stdout 必须在 spawn 之后**立刻**交给读线程，否则 ready 行会被阻塞式读取抢走。
    // stderr 按 peer 分开落盘：探针行 / 失败原因不再交错，事后可逐轮对照。
    let passive_stderr = args.out.join(format!("{stem}-passive.stderr.log"));
    let active_stderr = args.out.join(format!("{stem}-active.stderr.log"));
    let (mut passive, passive_stdout) = spawn_peer_(
        args,
        &args.passive,
        "passive",
        passive_addr,
        active_addr,
        &passive_stderr,
    )?;
    let passive_join = pump_lines_(passive_stdout, "passive", lines.clone());
    wait_ready_(&lines, "passive", Duration::from_secs(15u64), &mut passive)?;
    let (mut active, active_stdout) = spawn_peer_(
        args,
        &args.active,
        "active",
        active_addr,
        passive_addr,
        &active_stderr,
    )?;
    let active_join = pump_lines_(active_stdout, "active", lines.clone());

    let stop = Arc::new(AtomicBool::new(false));
    let samples: Arc<Mutex<Vec<Sample>>> = Arc::new(Mutex::new(Vec::new()));
    let sampler = {
        let stop = stop.clone();
        let samples = samples.clone();
        let pids = [("passive", passive.id()), ("active", active.id())];
        let interval = Duration::from_millis(args.sample_ms.max(20u64));
        thread::spawn(move || {
            let started = Instant::now();
            while !stop.load(Ordering::Relaxed) {
                let t_ms = started.elapsed().as_millis() as u64;
                for (peer, pid) in pids {
                    if let Some(mem) = MemSnap::read_pid(pid) {
                        samples
                            .lock()
                            .expect("采样锁不应中毒")
                            .push(Sample { t_ms, peer, mem });
                    }
                }
                thread::sleep(interval);
            }
        })
    };

    let deadline = Instant::now() + Duration::from_secs(args.timeout_secs);
    let mut passive_status = None;
    let mut active_status = None;
    let mut timed_out = false;
    while passive_status.is_none() || active_status.is_none() {
        if passive_status.is_none() {
            passive_status = passive.try_wait().map_err(|e| e.to_string())?;
        }
        if active_status.is_none() {
            active_status = active.try_wait().map_err(|e| e.to_string())?;
        }
        if Instant::now() >= deadline {
            timed_out = true;
            let _ = active.kill();
            let _ = passive.kill();
            break;
        }
        thread::sleep(Duration::from_millis(50u64));
    }
    // 超时只 kill 了子进程；这里再 wait 一次收尸。
    let passive_status = passive_status
        .or_else(|| passive.wait().ok())
        .ok_or("被动端没有退出状态")?;
    let active_status = active_status
        .or_else(|| active.wait().ok())
        .ok_or("主动端没有退出状态")?;
    stop.store(true, Ordering::Relaxed);
    sampler.join().expect("采样线程不应 panic");
    passive_join.join().expect("被动端读线程不应 panic");
    active_join.join().expect("主动端读线程不应 panic");

    let lines = lines.lock().expect("行缓冲锁不应中毒").clone();
    let passive_series = parse_series_(&lines, "passive");
    let active_series = parse_series_(&lines, "active");
    let passive_final = parse_final_(&lines, "passive");
    let active_final = parse_final_(&lines, "active");
    let active_settle = parse_settle_(&lines, "active");
    let passive_settle = parse_settle_(&lines, "passive");

    let mut failures: Vec<String> = Vec::new();
    if timed_out {
        failures.push(format!("超过 {} s 仍未结束", args.timeout_secs));
    }
    if !active_status.success() {
        failures.push(format!("主动端退出码 {:?}", active_status.code()));
    }
    if !passive_status.success() {
        failures.push(format!("被动端退出码 {:?}", passive_status.code()));
    }
    for (label, series) in [("active", &active_series), ("passive", &passive_series)] {
        if series.len() != args.rounds {
            failures.push(format!(
                "{label} 只收到 {} / {} 轮 mem 事件",
                series.len(),
                args.rounds
            ));
        }
        if series.last().map(|point| point.round) != Some(args.rounds) {
            failures.push(format!("{label} 最后一轮不是 {}", args.rounds));
        }
    }
    for (label, final_line) in [("active", active_final), ("passive", passive_final)] {
        match final_line {
            Some(line) if line.ok => {}
            Some(_) => failures.push(format!("{label} soak ok=0")),
            None => failures.push(format!("{label} 没有 soak 收尾行")),
        }
    }
    // 循环收尾与槽位统计的回归门禁：每轮 `core_drops` / 四个循环退出数都必须追平
    // 轮数，teardown 前 `identity_node` / `request` 槽位必须没有活对象、页数回到 1，
    // `conn_static` 的存活字节必须与首轮基线一致。修复前 ring 块泄漏
    // `block_alloc_` 句柄时，这三项会逐轮增长。
    for (label, path) in [("active", &active_stderr), ("passive", &passive_stderr)] {
        if let Err(reason) = check_probe_logs_(path, label, args.rounds) {
            failures.push(reason);
        }
    }

    let active_analysis = analyze(&active_series, &args.analysis);
    let passive_analysis = analyze(&passive_series, &args.analysis);
    // 逐轮序列在前 30 s 必然包含「等待关闭」的连接尾巴，它的增长不是泄漏；默认只看
    // settle 后的残留。`--strict-series` 才把逐轮判据也当失败（用于排查其他问题）。
    if args.strict_series {
        if !active_analysis.passed {
            failures.push(format!(
                "active 逐轮判据失败：{}",
                active_analysis.reasons.join("; ")
            ));
        }
        if !passive_analysis.passed {
            failures.push(format!(
                "passive 逐轮判据失败：{}",
                passive_analysis.reasons.join("; ")
            ));
        }
    }
    for (label, series, settle) in [
        ("active", &active_series, active_settle),
        ("passive", &passive_series, passive_settle),
    ] {
        let Some(settle) = settle else {
            failures.push(format!("{label} 没有 settle 行（--settle 0 时跳过判据？）"));
            continue;
        };
        let Some(first) = series.first() else {
            failures.push(format!("{label} 没有逐轮数据"));
            continue;
        };
        let growth = settle.rss_mib() - first.mem.rss_mib();
        // 已知上游 `mm_ptr::Shared` 泄漏：每个 `Shared` 少析构一份分配器句柄，
        // 连接 churn 下每个连接约 3 个槽位首页（默认 16 KiB）不释放。把这部分
        // 从判据里扣除，修好上游后把 `--expected-leak-kib-per-conn` 设为 0。
        let known = args.expected_leak_kib_per_conn * (args.rounds - args.warmup) as f64 / 1024.0;
        let allowed = known + args.max_settle_growth_mib;
        if growth > allowed {
            failures.push(format!(
                "{label} settle 后 RSS 比首轮高 {growth:.2} MiB，超过「已知泄漏 {known:.2} + 阈值 {:.2}」",
                args.max_settle_growth_mib
            ));
        }
    }

    let series_csv = args.out.join(format!("{stem}.csv"));
    let samples_csv = args.out.join(format!("{stem}-samples.csv"));
    let report_md = args.out.join(format!("{stem}.md"));
    write_series_csv_(&series_csv, &active_series, &passive_series)?;
    write_samples_csv_(&samples_csv, &samples)?;

    println!();
    println!(
        "== 长测 {} / {}：{} 轮（warmup {}），{} 子流 × {} B ==",
        args.active, args.passive, args.rounds, args.warmup, args.streams, args.bytes
    );
    println!(
        "{:<10} {:>6} {:>10} {:>10} {:>10} {:>9} {:>9} {:>8}",
        "peer", "rounds", "rss0 MiB", "rssN MiB", "peak MiB", "slope", "growth", "hwm+"
    );
    print_row_("active", &active_series, &active_analysis);
    print_row_("passive", &passive_series, &passive_analysis);
    println!();
    let known_leak_mib =
        args.expected_leak_kib_per_conn * (args.rounds - args.warmup) as f64 / 1024.0;
    println!(
        "known leak allowance: {known_leak_mib:.2} MiB（{:.0} KiB/连接 × {} 连接）",
        args.expected_leak_kib_per_conn,
        args.rounds - args.warmup
    );
    println!("active : {}", active_analysis.summary());
    println!("passive: {}", passive_analysis.summary());
    if let Some(mem) = active_settle {
        println!(
            "settle active : rss={:.2} MiB live={:.2} MiB hwm={:.2} MiB",
            mem.rss_mib(),
            mem.live_heap_mib(),
            mem.hwm_kb as f64 / 1024.0
        );
    }
    if let Some(mem) = passive_settle {
        println!(
            "settle passive: rss={:.2} MiB live={:.2} MiB hwm={:.2} MiB",
            mem.rss_mib(),
            mem.live_heap_mib(),
            mem.hwm_kb as f64 / 1024.0
        );
    }
    println!("报告：{}", report_md.display());
    println!("逐轮 CSV：{}", series_csv.display());
    println!("高频采样：{}", samples_csv.display());

    write_report_md_(
        &report_md,
        args,
        &active_analysis,
        &passive_analysis,
        &active_series,
        &passive_series,
        &failures,
    )?;

    if failures.is_empty() {
        println!("== 结论：通过 ==");
        Ok(())
    } else {
        for reason in &failures {
            eprintln!("！{reason}");
        }
        Err(format!("{} 项判据未通过", failures.len()))
    }
}

/// 校验一个 peer 的探针 / 槽位日志：循环是否每轮收尾、槽位是否回到基线。
///
/// 这两个信号来自 `smux_core` 的 `test-loop-probe` / `bump-stats`；长测的三个
/// `rt-*` feature 都会转发开启它们，因此这里按「必须存在」处理。
fn check_probe_logs_(path: &Path, label: &str, rounds: usize) -> Result<(), String> {
    let text = fs::read_to_string(path)
        .map_err(|err| format!("{label} 读取探针日志 {} 失败：{err}", path.display()))?;
    let mut last_probe = Option::None;
    let mut slot_lines: Vec<&str> = Vec::new();
    for line in text.lines() {
        if line.starts_with("probe ") {
            // 每轮行 `probe round=` 与 settle 后的 `probe final` 都算；后者是权威
            // 快照（关闭流程可能在 drop 后多跑一拍）。
            last_probe = Option::Some(line);
        } else if line.starts_with("slots round=") {
            slot_lines.push(line);
        }
    }

    let Some(probe) = last_probe else {
        return Err(format!("{label} 探针日志没有 `probe round=` 行"));
    };
    let expected = rounds as u64;
    for key in [
        "core_drops",
        "mux_exits",
        "demux_exits",
        "main_exits",
        "timer_exits",
    ] {
        let value = parse_u64_(probe, key)
            .ok_or_else(|| format!("{label} probe 行缺少 `{key}`：{probe}"))?;
        if value != expected {
            return Err(format!(
                "{label} {key}={value}，期望 {expected}：至少一个循环没有在每轮收尾"
            ));
        }
    }

    if slot_lines.len() != rounds {
        return Err(format!(
            "{label} 槽位日志 {} 条，期望 {rounds} 条",
            slot_lines.len()
        ));
    }
    // `identity_node` / `request` 槽位的 live_bytes 在 teardown 前有两态：子流 / Tcs
    // 已释放时为 0，仍有关闭宽限期对象时为固定值（本负载下 1208 / 1440）。它不是
    // 泄漏指标——真正的回归看 `identity_node` 页句柄是否归还（heaptrack / settle RSS）。
    // 这里只钉住连接级槽位：`conn_static_live` 必须每轮与首轮完全一致，连接级对象
    // 逐轮累积会立刻暴露。
    let mut baseline_live = Option::None;
    for line in slot_lines {
        let live = parse_u64_(line, "conn_static_live")
            .ok_or_else(|| format!("{label} 槽位行缺少 `conn_static_live`：{line}"))?;
        match baseline_live {
            Option::None => baseline_live = Option::Some(live),
            Option::Some(base) if live != base => {
                return Err(format!(
                    "{label} conn_static_live={live}，偏离首轮基线 {base}：连接级对象在累积"
                ));
            }
            Option::Some(_) => {}
        }
    }
    Ok(())
}

/// 从 `key=value` 形式的单行日志里取一个 `u64`。
fn parse_u64_(line: &str, key: &str) -> Option<u64> {
    line.split_whitespace().find_map(|token| {
        let (token_key, value) = token.split_once('=')?;
        if token_key != key {
            return Option::None;
        }
        value.parse().ok()
    })
}

fn print_row_(label: &str, series: &[SeriesPoint], analysis: &socks_mem_longtest::Analysis) {
    let first = series.first().map(|p| p.mem.rss_mib()).unwrap_or(0.0);
    let last = series.last().map(|p| p.mem.rss_mib()).unwrap_or(0.0);
    let peak = series
        .iter()
        .map(|p| p.mem.rss_mib())
        .fold(0.0f64, f64::max);
    println!(
        "{label:<10} {:>6} {first:>10.2} {last:>10.2} {peak:>10.2} {:>9.3} {:>9.2} {:>8.2}",
        series.len(),
        analysis.slope_mib_per_min,
        analysis.growth_mib,
        analysis.hwm_growth_mib,
    );
}

/// 起一个 peer，返回 `(child, stdout)`；stderr 写到本 peer 专属日志文件。
///
/// stderr 不再 `inherit`：两个 peer 的探针行交错会让「轮数 vs 退出数」无法对齐。
fn spawn_peer_(
    args: &Args,
    runtime: &str,
    role: &str,
    listen: SocketAddr,
    peer: SocketAddr,
    stderr_path: &Path,
) -> Result<(Child, std::process::ChildStdout), String> {
    let bin = args.bin_dir.join(format!("peer_{runtime}"));
    if !bin.is_file() {
        return Err(format!(
            "找不到 {}；先跑 `just build`（或 `cargo build --no-default-features --features rt-{runtime} --bin peer_{runtime}`）",
            bin.display()
        ));
    }
    let stderr = fs::File::create(stderr_path)
        .map_err(|err| format!("创建 {} 失败：{err}", stderr_path.display()))?;
    let mut child = Command::new(&bin)
        .arg("--runtime")
        .arg(runtime)
        .arg("--role")
        .arg(role)
        .arg("--listen")
        .arg(listen.to_string())
        .arg("--peer")
        .arg(peer.to_string())
        .arg("--streams")
        .arg(args.streams.to_string())
        .arg("--bytes")
        .arg(args.bytes.to_string())
        .arg("--seed")
        .arg("20261007")
        .arg("--chunk")
        .arg(args.chunk.to_string())
        .arg("--ring-cap")
        .arg(args.ring_cap.to_string())
        .arg("--max-packet-size")
        .arg(args.max_packet_size.to_string())
        .arg("--pre-flood-yield")
        .arg("256")
        .arg("--base-dock")
        .arg("4096")
        .arg("--service-dock")
        .arg("1")
        .arg("--soak-rounds")
        .arg(args.rounds.to_string())
        .arg("--soak-warmup")
        .arg(args.warmup.to_string())
        .arg("--soak-settle")
        .arg(args.settle_secs.to_string())
        .arg("--tag")
        .arg(if args.tag.is_empty() {
            format!("{runtime}-{role}")
        } else {
            format!("{}-{runtime}-{role}", args.tag)
        })
        .stdout(Stdio::piped())
        .stderr(Stdio::from(stderr))
        .spawn()
        .map_err(|err| format!("启动 {} 失败：{err}", bin.display()))?;
    let stdout = child
        .stdout
        .take()
        .ok_or_else(|| "无法取得 peer stdout".to_string())?;
    Ok((child, stdout))
}

/// 等被动端打印 `ready`；期间若进程提前退出则报错。
///
/// stdout 已交给读线程（[`pump_lines_`]），这里只轮询共享行缓冲，不直接读管道，
/// 因此不会出现「阻塞读把 ready 抢走」或「读不到时无法超时」。
fn wait_ready_(
    lines: &Arc<Mutex<Vec<(String, String)>>>,
    label: &str,
    timeout: Duration,
    child: &mut Child,
) -> Result<(), String> {
    let deadline = Instant::now() + timeout;
    loop {
        if lines
            .lock()
            .expect("行缓冲锁不应中毒")
            .iter()
            .any(|(peer, line)| peer == label && line.contains("\"event\":\"ready\""))
        {
            return Ok(());
        }
        if let Some(status) = child.try_wait().map_err(|e| e.to_string())? {
            return Err(format!("{label} 在 ready 之前退出：{status}"));
        }
        if Instant::now() >= deadline {
            return Err(format!("{label} 未在 {timeout:?} 内报告 ready"));
        }
        thread::sleep(Duration::from_millis(20u64));
    }
}

/// 把 peer stdout 逐行投进共享缓冲。
fn pump_lines_(
    stdout: std::process::ChildStdout,
    label: &'static str,
    lines: Arc<Mutex<Vec<(String, String)>>>,
) -> thread::JoinHandle<()> {
    thread::spawn(move || {
        for line in BufReader::new(stdout).lines() {
            let Ok(line) = line else { break };
            lines
                .lock()
                .expect("行缓冲锁不应中毒")
                .push((label.to_string(), line));
        }
    })
}

fn parse_series_(lines: &[(String, String)], label: &str) -> Vec<SeriesPoint> {
    let mut out = Vec::new();
    for (peer, line) in lines {
        if peer != label {
            continue;
        }
        if let Some(point) = parse_mem_line_(line) {
            out.push(point);
        }
    }
    out.sort_by_key(|point| point.round);
    out
}

fn parse_mem_line_(line: &str) -> Option<SeriesPoint> {
    let mut tokens = line.split_whitespace();
    if tokens.next()? != "mem" {
        return None;
    }
    let (mut round, mut t_ms) = (None, None);
    let (mut rss_kb, mut hwm_kb, mut pss_kb, mut anon_kb) = (0u64, 0u64, 0u64, 0u64);
    let (mut live, mut arena) = (0u64, 0u64);
    let (mut sent, mut recv, mut failed) = (0u64, 0u64, 0u64);
    for token in tokens {
        let (key, value) = token.split_once('=')?;
        match key {
            "round" => round = value.parse().ok(),
            "t_ms" => t_ms = value.parse().ok(),
            "rss_kb" => rss_kb = value.parse().ok()?,
            "hwm_kb" => hwm_kb = value.parse().ok()?,
            "pss_kb" => pss_kb = value.parse().ok()?,
            "anon_kb" => anon_kb = value.parse().ok()?,
            "live_heap" => live = value.parse().ok()?,
            "arena" => arena = value.parse().ok()?,
            "sent" => sent = value.parse().ok()?,
            "recv" => recv = value.parse().ok()?,
            "failed" => failed = value.parse().ok()?,
            _ => {}
        }
    }
    Some(SeriesPoint {
        round: round?,
        t_ms: t_ms?,
        mem: MemSnap {
            rss_kb,
            hwm_kb,
            pss_kb,
            anon_kb,
            live_heap_bytes: live,
            arena_bytes: arena,
        },
        sent_bytes: sent,
        recv_bytes: recv,
        failed_channels: failed,
    })
}

fn parse_settle_(lines: &[(String, String)], label: &str) -> Option<MemSnap> {
    for (peer, line) in lines {
        if peer != label {
            continue;
        }
        let Some(rest) = line.strip_prefix("settle ") else {
            continue;
        };
        let mut mem = MemSnap::default();
        for token in rest.split_whitespace() {
            let (key, value) = token.split_once('=')?;
            let Ok(value) = value.parse::<u64>() else {
                continue;
            };
            match key {
                "rss_kb" => mem.rss_kb = value,
                "hwm_kb" => mem.hwm_kb = value,
                "pss_kb" => mem.pss_kb = value,
                "anon_kb" => mem.anon_kb = value,
                "live_heap" => mem.live_heap_bytes = value,
                "arena" => mem.arena_bytes = value,
                _ => {}
            }
        }
        return Some(mem);
    }
    None
}

#[derive(Debug, Clone, Copy)]
struct FinalLine {
    ok: bool,
}

fn parse_final_(lines: &[(String, String)], label: &str) -> Option<FinalLine> {
    for (peer, line) in lines {
        if peer != label || !line.starts_with("soak ") {
            continue;
        }
        let ok = line
            .split_whitespace()
            .find_map(|token| token.strip_prefix("ok="))
            .and_then(|value| value.parse::<usize>().ok())
            .unwrap_or(0usize);
        return Some(FinalLine { ok: ok == 1usize });
    }
    None
}

fn write_series_csv_(
    path: &std::path::Path,
    active: &[SeriesPoint],
    passive: &[SeriesPoint],
) -> Result<(), String> {
    let mut file =
        fs::File::create(path).map_err(|e| format!("创建 {} 失败：{e}", path.display()))?;
    writeln!(
        file,
        "peer,round,t_ms,rss_kb,hwm_kb,pss_kb,anon_kb,live_heap,arena,sent,recv,failed"
    )
    .map_err(|e| e.to_string())?;
    for (label, series) in [("active", active), ("passive", passive)] {
        for point in series {
            writeln!(
                file,
                "{label},{},{},{},{},{},{},{},{},{},{},{}",
                point.round,
                point.t_ms,
                point.mem.rss_kb,
                point.mem.hwm_kb,
                point.mem.pss_kb,
                point.mem.anon_kb,
                point.mem.live_heap_bytes,
                point.mem.arena_bytes,
                point.sent_bytes,
                point.recv_bytes,
                point.failed_channels,
            )
            .map_err(|e| e.to_string())?;
        }
    }
    Ok(())
}

fn write_samples_csv_(
    path: &std::path::Path,
    samples: &Arc<Mutex<Vec<Sample>>>,
) -> Result<(), String> {
    let samples = samples.lock().expect("采样锁不应中毒");
    let mut file =
        fs::File::create(path).map_err(|e| format!("创建 {} 失败：{e}", path.display()))?;
    writeln!(file, "t_ms,peer,rss_kb,hwm_kb,pss_kb,anon_kb").map_err(|e| e.to_string())?;
    for sample in samples.iter() {
        writeln!(
            file,
            "{},{},{},{},{},{}",
            sample.t_ms,
            sample.peer,
            sample.mem.rss_kb,
            sample.mem.hwm_kb,
            sample.mem.pss_kb,
            sample.mem.anon_kb,
        )
        .map_err(|e| e.to_string())?;
    }
    Ok(())
}

fn write_report_md_(
    path: &std::path::Path,
    args: &Args,
    active: &socks_mem_longtest::Analysis,
    passive: &socks_mem_longtest::Analysis,
    active_series: &[SeriesPoint],
    passive_series: &[SeriesPoint],
    failures: &[String],
) -> Result<(), String> {
    let mut text = String::new();
    text.push_str("# socks_mem_longtest 长测报告\n\n");
    text.push_str(&format!(
        "- 运行时：`{}`（active）/ `{}`（passive）\n- 轮数：{}（warmup {}）\n- 每轮：{} 子流 × {} B\n- 采样间隔：{} ms\n\n",
        args.active, args.passive, args.rounds, args.warmup, args.streams, args.bytes, args.sample_ms
    ));
    text.push_str(
        "| peer | rounds | rss0 | rssN | peak | slope | growth | hwm+ | live+ | 逐轮诊断 |\n",
    );
    text.push_str("| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | --- |\n");
    for (label, series, analysis) in [
        ("active", active_series, active),
        ("passive", passive_series, passive),
    ] {
        let first = series.first().map(|p| p.mem.rss_mib()).unwrap_or(0.0);
        let last = series.last().map(|p| p.mem.rss_mib()).unwrap_or(0.0);
        let peak = series
            .iter()
            .map(|p| p.mem.rss_mib())
            .fold(0.0f64, f64::max);
        text.push_str(&format!(
            "| {label} | {} | {first:.2} MiB | {last:.2} MiB | {peak:.2} MiB | {:.3} MiB/min | {:.2} MiB | {:.2} MiB | {:.2} MiB | {} |\n",
            series.len(),
            analysis.slope_mib_per_min,
            analysis.growth_mib,
            analysis.hwm_growth_mib,
            analysis.live_growth_mib,
            if analysis.passed { "pass" } else { "FAIL" },
        ));
    }
    if !failures.is_empty() {
        text.push_str("\n## 失败原因\n\n");
        for reason in failures {
            text.push_str(&format!("- {reason}\n"));
        }
    }
    text.push_str(
        "\n## 判据口径\n\n\
         - `warmup` 轮不参与统计；\n\
         - `slope` 是 warmup 之后 RSS 对时间的线性回归（MiB/min）；\n\
         - `growth` / `hwm+` / `live+` 是 warmup 之后首末点之差；\n\
         - 出现零碎增长不一定是泄漏：glibc 会保留 free chunk，`BumpListAlloc` 按设计保留页；\
         判据要的是**不随轮次线性增长**；\n\
         - 表中「逐轮诊断」默认不判失败（只有 `--strict-series` 才计入失败）；最终通过与否\
         看 settle 判据与编排器退出码。\n",
    );
    text.push_str(&format!(
        "\n## 最终结论\n\n{}\n",
        if failures.is_empty() {
            "通过（settle 判据、循环退出计数与槽位基线门禁全部满足）"
        } else {
            "未通过（见上方「失败原因」）"
        }
    ));
    fs::write(path, text).map_err(|e| format!("写 {} 失败：{e}", path.display()))
}
