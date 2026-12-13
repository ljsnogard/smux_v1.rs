//! 长测参数解析：复用 demo 的全部 peer 参数，额外解析 `--soak-*`。
//!
//! 做法是先把本 crate 自己的开关从 argv 里摘掉，再把剩余参数交给
//! [`smux_v1_sock_demo::parse_peer_args`]——负载、地址、dock、种子等口径因此与 demo
//! **逐字一致**，不会因为长测另写一份解析而漂移。

use std::process::ExitCode;

use smux_v1_sock_demo::{PEER_HELP, PeerOptions, parse_peer_args};

/// 长测参数 = demo 的 peer 参数 + 轮次。
#[derive(Debug, Clone)]
pub struct SoakOpts {
    /// 复用 demo 的 peer 参数（运行时、角色、地址、负载四件套等）。
    pub peer: PeerOptions,

    /// 总轮数（含 warmup）。
    pub rounds: usize,

    /// 前多少轮算 warmup（不参与斜率 / 增长判据）。
    pub warmup: usize,

    /// 所有轮次结束后再驱动运行时的秒数，用于等关闭宽限期 / 计时器把尾巴收干净。
    pub settle_secs: u64,
}

/// 解析结果。
#[derive(Debug)]
pub enum Parsed {
    /// 参数齐备。
    Options(Box<SoakOpts>),

    /// 已经打印帮助 / 报错，按该退出码退出。
    Exit(ExitCode),
}

/// 长测自己的帮助尾巴。
const SOAK_HELP: &str = "\
长测专用参数（其余参数与 demo 相同）：
  --soak-rounds <n>   总轮数（含 warmup，默认 30）
  --soak-warmup <n>   前 n 轮算 warmup（默认 3）
  --soak-settle <s>   收尾后继续驱动运行时的秒数（默认 35）
  --soak-help         打印本帮助
";

/// 从进程参数解析。
pub fn parse_env_args() -> Parsed {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let mut rest: Vec<String> = Vec::with_capacity(args.len());
    let mut rounds = 30usize;
    let mut warmup = 3usize;
    let mut settle_secs = 35u64;
    let mut idx = 0usize;
    while idx < args.len() {
        match args[idx].as_str() {
            "--soak-rounds" => {
                let Some(value) = args.get(idx + 1usize) else {
                    eprintln!("缺少 `--soak-rounds` 的值");
                    return Parsed::Exit(ExitCode::from(2u8));
                };
                match value.parse::<usize>() {
                    Ok(parsed) if parsed >= 2usize => rounds = parsed,
                    _ => {
                        eprintln!("`--soak-rounds` 需要 >= 2 的整数，实际 `{value}`");
                        return Parsed::Exit(ExitCode::from(2u8));
                    }
                }
                idx += 2usize;
            }
            "--soak-warmup" => {
                let Some(value) = args.get(idx + 1usize) else {
                    eprintln!("缺少 `--soak-warmup` 的值");
                    return Parsed::Exit(ExitCode::from(2u8));
                };
                match value.parse::<usize>() {
                    Ok(parsed) => warmup = parsed,
                    Err(_) => {
                        eprintln!("`--soak-warmup` 需要整数，实际 `{value}`");
                        return Parsed::Exit(ExitCode::from(2u8));
                    }
                }
                idx += 2usize;
            }
            "--soak-settle" => {
                let Some(value) = args.get(idx + 1usize) else {
                    eprintln!("缺少 `--soak-settle` 的值");
                    return Parsed::Exit(ExitCode::from(2u8));
                };
                match value.parse::<u64>() {
                    Ok(parsed) => settle_secs = parsed,
                    Err(_) => {
                        eprintln!("`--soak-settle` 需要整数秒，实际 `{value}`");
                        return Parsed::Exit(ExitCode::from(2u8));
                    }
                }
                idx += 2usize;
            }
            "--soak-help" => {
                print!("{PEER_HELP}");
                println!();
                print!("{SOAK_HELP}");
                return Parsed::Exit(ExitCode::SUCCESS);
            }
            _ => {
                rest.push(args[idx].clone());
                idx += 1usize;
            }
        }
    }
    if warmup >= rounds {
        eprintln!("`--soak-warmup`（{warmup}）必须小于 `--soak-rounds`（{rounds}）");
        return Parsed::Exit(ExitCode::from(2u8));
    }
    match parse_peer_args(&rest) {
        Ok(peer) => Parsed::Options(Box::new(SoakOpts {
            peer,
            rounds,
            warmup,
            settle_secs,
        })),
        Err(err) => {
            eprintln!("{err}");
            Parsed::Exit(ExitCode::from(2u8))
        }
    }
}
