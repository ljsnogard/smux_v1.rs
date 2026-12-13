//! 长测的公共片段：`PhaseParams` 映射、轮次交替规则、事件行格式。
//!
//! 真正的 socket / 适配器构造与 `run_phase` 调用在 `rt_*` 三个壳里；它们共用这里的
//! 规则，因此三个后端的轮次语义一致。

use smux_v1_sock_demo::{PeerOptions, PhaseParams, Role};

use crate::mem::MemSnap;

/// 由 demo 的 peer 参数生成一份 `PhaseParams`（与 demo 的 rt 壳逐字一致）。
pub fn params_of_(opts: &PeerOptions) -> PhaseParams {
    PhaseParams {
        streams: opts.streams,
        bytes: opts.bytes,
        seed: opts.seed,
        chunk: opts.chunk,
        ring_cap: opts.ring_cap,
        max_packet_size: opts.max_packet_size,
        pre_flood_yield: opts.pre_flood_yield,
        base_dock: opts.base_dock,
        service_dock: opts.service_dock,
        mix_telegraph: opts.mix_telegraph,
        tg_frames: opts.tg_frames,
        tg_bytes: opts.tg_bytes,
    }
}

/// 本轮是否由**本端**拨号（对端因此接受）。
///
/// 奇偶交替：奇数轮 `active` 端拨号并当 initiator，偶数轮反过来。两端只用
/// `(role, round)` 就能得到同一个答案，不需要额外同步。
pub fn dials_this_round_(role: Role, round: usize) -> bool {
    let active_starts = round % 2usize == 1usize;
    (role == Role::Active) == active_starts
}

/// 打印一轮的内存事件（单行 key=value，编排器按空白与 `=` 解析）。
#[allow(
    clippy::too_many_arguments,
    reason = "协议行字段固定，拆结构体反而多一次构造"
)]
pub fn print_mem_line_(
    round: usize,
    t_ms: u64,
    mem: MemSnap,
    sent_bytes: u64,
    recv_bytes: u64,
    failed_channels: u64,
) {
    println!(
        "mem round={round} t_ms={t_ms} rss_kb={} hwm_kb={} pss_kb={} anon_kb={} \
         live_heap={} arena={} sent={sent_bytes} recv={recv_bytes} failed={failed_channels}",
        mem.rss_kb, mem.hwm_kb, mem.pss_kb, mem.anon_kb, mem.live_heap_bytes, mem.arena_bytes
    );
}

/// 打印收尾静置（settle）后的内存事件。
pub fn print_settle_(mem: MemSnap) {
    println!(
        "settle rss_kb={} hwm_kb={} pss_kb={} anon_kb={} live_heap={} arena={}",
        mem.rss_kb, mem.hwm_kb, mem.pss_kb, mem.anon_kb, mem.live_heap_bytes, mem.arena_bytes
    );
}

/// 打印进程收尾事件。
pub fn print_final_(rounds: usize, failures: u64, sent_bytes: u64, recv_bytes: u64) {
    let ok = if failures == 0u64 { 1usize } else { 0usize };
    println!(
        "soak ok={ok} rounds={rounds} failures={failures} sent={sent_bytes} recv={recv_bytes}"
    );
}
