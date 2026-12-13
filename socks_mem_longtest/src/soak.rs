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

/// 打印 teardown 前四个槽位的统计快照。
///
/// 走 stderr，与 `probe` 行落在同一个 peer 专属日志里。连接在打印时尚未 drop，
/// 槽位里本来就持有连接级对象，所以 `live_bytes` 不为 0；把每轮的值与**首轮基线**
/// 比较，才能判断是否逐轮累积。
pub fn print_slot_line_(round: usize, stats: smux_core::connection::SlotStats) {
    eprintln!(
        "slots round={round} conn_static_pages={} conn_static_live={} \
         identity_pages={} identity_live={} request_pages={} request_live={} \
         loop_pages={},{},{} loop_live={},{},{}",
        stats.conn_static.pages,
        stats.conn_static.live_bytes,
        stats.identity_node.pages,
        stats.identity_node.live_bytes,
        stats.request.pages,
        stats.request.live_bytes,
        stats.loop_local[0].pages,
        stats.loop_local[1].pages,
        stats.loop_local[2].pages,
        stats.loop_local[0].live_bytes,
        stats.loop_local[1].live_bytes,
        stats.loop_local[2].live_bytes,
    );
}

/// 在 settle 之后打印最终循环退出计数（每轮探针的收尾版）。
///
/// 每轮的 `probe round=` 行在连接 drop 后立刻打印，可能早于关闭流程的最后一拍；
/// 这一行在 settle 之后打印，是「所有循环真的退出」的权威快照。编排器按最后一条
/// `probe` 行做门禁，因此它必须包含与每轮行相同的字段。
pub fn print_probe_final_() {
    let (timer_cancel, timer_scan_err, timer_send_fail) =
        smux_core::connection::loop_probe_::timer_exits_();
    eprintln!(
        "probe final core_drops={} mux_exits={} demux_exits={} main_exits={} \
         timer_exits={timer_cancel} timer_scan_err={timer_scan_err} \
         timer_send_fail={timer_send_fail} mux_ticks={} demux_ticks={} timer_ticks={} \
         close_timeout_hits={} registry_clones={} registry_drops={}",
        smux_core::connection::loop_probe_::core_drops_(),
        smux_core::connection::loop_probe_::mux_exits_(),
        smux_core::connection::loop_probe_::demux_exits_(),
        smux_core::connection::loop_probe_::main_exits_(),
        smux_core::connection::loop_probe_::mux_ticks_(),
        smux_core::connection::loop_probe_::demux_ticks_(),
        smux_core::connection::loop_probe_::timer_ticks_(),
        smux_core::connection::loop_probe_::close_timeout_hits_(),
        smux_core::connection::loop_probe_::registry_clones_(),
        smux_core::connection::loop_probe_::registry_drops_(),
    );
}

/// 打印一轮结束时的循环退出 / 活动计数。
///
/// 走 **stderr**：编排器把两个 peer 的 stderr 分开落盘（`*-active.stderr.log` /
/// `*-passive.stderr.log`），避免 `Stdio::inherit()` 时两路交错；stdout 仍只留
/// 可解析的 `mem` / `settle` / `soak` 事件行。
///
/// 每轮打印的是**进程累计值**（thread-local 只增不减），判断「本轮连接是否收干净」
/// 看 `exit` 与 `core_drops` 的差，而不是绝对值。
pub fn print_probe_line_(round: usize) {
    let (timer_cancel, timer_scan_err, timer_send_fail) =
        smux_core::connection::loop_probe_::timer_exits_();
    eprintln!(
        "probe round={round} core_drops={} mux_exits={} demux_exits={} main_exits={} \
         timer_exits={timer_cancel} timer_scan_err={timer_scan_err} \
         timer_send_fail={timer_send_fail} mux_ticks={} demux_ticks={} timer_ticks={} \
         close_timeout_hits={} registry_clones={} registry_drops={}",
        smux_core::connection::loop_probe_::core_drops_(),
        smux_core::connection::loop_probe_::mux_exits_(),
        smux_core::connection::loop_probe_::demux_exits_(),
        smux_core::connection::loop_probe_::main_exits_(),
        smux_core::connection::loop_probe_::mux_ticks_(),
        smux_core::connection::loop_probe_::demux_ticks_(),
        smux_core::connection::loop_probe_::timer_ticks_(),
        smux_core::connection::loop_probe_::close_timeout_hits_(),
        smux_core::connection::loop_probe_::registry_clones_(),
        smux_core::connection::loop_probe_::registry_drops_(),
    );
}

/// 打印进程收尾事件。
pub fn print_final_(rounds: usize, failures: u64, sent_bytes: u64, recv_bytes: u64) {
    let ok = if failures == 0u64 { 1usize } else { 0usize };
    println!(
        "soak ok={ok} rounds={rounds} failures={failures} sent={sent_bytes} recv={recv_bytes}"
    );
}
