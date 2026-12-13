//! Linux 进程实际内存快照：`/proc` + glibc `mallinfo2`。
//!
//! 这一层只回答「现在占了多少」，不判断泄漏；判据在 [`crate::analyze`]。
//!
//! # 字段口径
//!
//! - `rss_kb` / `hwm_kb`：`/proc/<pid>/status` 的 `VmRSS` / `VmHWM`（峰值常驻）；
//! - `pss_kb` / `anon_kb`：`/proc/<pid>/smaps_rollup` 的 `Pss` / `Anonymous`，
//!   用来排除共享页与 page cache；
//! - `live_heap_bytes` / `arena_bytes`：glibc `mallinfo2()` 的 `uordblks` / `arena`。
//!   它是「glibc 认为仍在使用的堆字节」，能把 RSS 的 allocator 保留与真实 live
//!   区分开；非 glibc 平台恒为 0。
//!
//! # 采样开销
//!
//! 读 `/proc` 会分配几个 `String`（全局分配器）。本 crate 只在**轮次之间**与
//! 独立采样线程里调用，不参与 smux 的注入分配计数，因此不会污染被测对象的数字。

/// 一次进程内存快照（单位：KiB，除注明外）。
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct MemSnap {
    /// `VmRSS`：当前常驻集。
    pub rss_kb: u64,

    /// `VmHWM`：历史峰值常驻集。
    pub hwm_kb: u64,

    /// `Pss`：按共享页比例分摊后的常驻集。
    pub pss_kb: u64,

    /// `Anonymous`：匿名页（堆、栈等）。
    pub anon_kb: u64,

    /// glibc `mallinfo2().uordblks`：已分配且在用的堆字节。
    pub live_heap_bytes: u64,

    /// glibc `mallinfo2().arena`：已从内核取得的 arena 字节。
    pub arena_bytes: u64,
}

impl MemSnap {
    /// 读取**本进程**的快照；读不到时返回全 0（例如非 Linux）。
    pub fn read_self() -> Self {
        Self::read_pid(std::process::id()).unwrap_or_default()
    }

    /// 读取指定 PID 的快照；进程已退出或 `/proc` 不可读时返回 [`None`]。
    pub fn read_pid(pid: u32) -> Option<Self> {
        let status = std::fs::read_to_string(format!("/proc/{pid}/status")).ok()?;
        let (rss_kb, hwm_kb) = parse_status_(&status);
        let rollup = std::fs::read_to_string(format!("/proc/{pid}/smaps_rollup")).ok();
        let (pss_kb, anon_kb) = rollup
            .as_deref()
            .map(parse_smaps_rollup_)
            .unwrap_or_default();
        let (live_heap_bytes, arena_bytes) = glibc_heap_();
        Some(Self {
            rss_kb,
            hwm_kb,
            pss_kb,
            anon_kb,
            live_heap_bytes,
            arena_bytes,
        })
    }

    /// 当前 RSS（MiB）。
    pub fn rss_mib(&self) -> f64 {
        self.rss_kb as f64 / 1024.0
    }

    /// 当前 live heap（MiB）。
    pub fn live_heap_mib(&self) -> f64 {
        self.live_heap_bytes as f64 / (1024.0 * 1024.0)
    }
}

/// 从 `/proc/<pid>/status` 文本取 `(VmRSS, VmHWM)`（KiB）。
fn parse_status_(text: &str) -> (u64, u64) {
    let mut rss = 0u64;
    let mut hwm = 0u64;
    for line in text.lines() {
        if let Some(rest) = line.strip_prefix("VmRSS:") {
            rss = first_num_(rest);
        } else if let Some(rest) = line.strip_prefix("VmHWM:") {
            hwm = first_num_(rest);
        }
    }
    (rss, hwm)
}

/// 从 `/proc/<pid>/smaps_rollup` 文本取 `(Pss, Anonymous)`（KiB）。
fn parse_smaps_rollup_(text: &str) -> (u64, u64) {
    let mut pss = 0u64;
    let mut anon = 0u64;
    for line in text.lines() {
        if let Some(rest) = line.strip_prefix("Pss:") {
            pss = first_num_(rest);
        } else if let Some(rest) = line.strip_prefix("Anonymous:") {
            anon = first_num_(rest);
        }
    }
    (pss, anon)
}

/// 取一行里第一个十进制数字（`/proc` 的字段形如 `  1234 kB`）。
fn first_num_(text: &str) -> u64 {
    text.split_whitespace()
        .find_map(|token| token.parse::<u64>().ok())
        .unwrap_or(0)
}

/// glibc 堆统计；非 glibc 平台返回 `(0, 0)`。
fn glibc_heap_() -> (u64, u64) {
    #[cfg(all(target_os = "linux", target_env = "gnu"))]
    {
        // SAFETY: `mallinfo2` 是 glibc 的只读统计入口，不接受指针、不引入别名；
        // 它返回按值结构体。调用可在任意线程进行。
        let info = unsafe { libc::mallinfo2() };
        (info.uordblks as u64, info.arena as u64)
    }
    #[cfg(not(all(target_os = "linux", target_env = "gnu")))]
    {
        (0, 0)
    }
}

/// 把 glibc 的空闲页归还给内核（仅 Linux/glibc；其它平台为空操作）。
///
/// 长测的 settle 判据看 RSS：glibc 在大量 alloc/free 后可能把空闲页留在 arena 里，
/// 使 RSS 高于仍存活对象。`malloc_trim(0)` 只整理 malloc arena 的空闲页，不改变任何
/// 活对象；settle 后调用它，RSS 才反映**真实仍需占用**的字节。
pub fn trim_heap_() {
    #[cfg(all(target_os = "linux", target_env = "gnu"))]
    // SAFETY: `malloc_trim` 是 glibc 的堆整理入口，不需要指针参数；它只释放
    // malloc 的空闲页，不触碰任何活对象。
    unsafe {
        libc::malloc_trim(0);
    }
}

#[cfg(test)]
mod tests_ {
    use super::*;

    /// 测试解析 `/proc/<pid>/status` 的 VmRSS / VmHWM。
    /// - 手段：喂入与真实 `/proc` 同形的文本（含单位与空格）。
    /// - 判断：两个字段分别取到 1234 / 5678；缺失字段为 0。
    ///
    /// Test goal: parse VmRSS / VmHWM from a `/proc/<pid>/status`-shaped text.
    /// - Method: feed text with the same shape as the real `/proc` file (units and spaces).
    /// - Assertion: the two fields yield 1234 / 5678; a missing field yields 0.
    #[test]
    fn parse_status_reads_rss_and_hwm_() {
        let text = "Name:\tpeer_tokio\nVmRSS:\t    1234 kB\nVmHWM:\t    5678 kB\n";
        assert_eq!(parse_status_(text), (1234, 5678));
        assert_eq!(parse_status_("Name:\tx\n"), (0, 0));
    }

    /// 测试解析 `smaps_rollup` 的 Pss / Anonymous。
    /// - 手段：喂入最小行集合，只保留 `Pss:` 与 `Anonymous:`。
    /// - 判断：分别取到 900 / 700；缺字段为 0。
    ///
    /// Test goal: parse Pss / Anonymous from a `smaps_rollup`-shaped text.
    /// - Method: feed a minimal set of lines containing only `Pss:` and `Anonymous:`.
    /// - Assertion: they yield 900 / 700; a missing field yields 0.
    #[test]
    fn parse_smaps_reads_pss_and_anon_() {
        let text = "Rss:  1000 kB\nPss:   900 kB\nAnonymous:   700 kB\n";
        assert_eq!(parse_smaps_rollup_(text), (900, 700));
        assert_eq!(parse_smaps_rollup_("Rss: 1 kB\n"), (0, 0));
    }

    /// 测试 `first_num_` 忽略单位与空白。
    /// - 手段：输入 `"\t 42 kB"`、`"0 kB"`、空串。
    /// - 判断：分别得到 42 / 0 / 0。
    ///
    /// Test goal: `first_num_` ignores units and whitespace.
    /// - Method: feed `"\t 42 kB"`, `"0 kB"`, and the empty string.
    /// - Assertion: results are 42 / 0 / 0 respectively.
    #[test]
    fn first_num_skips_units_() {
        assert_eq!(first_num_("\t 42 kB"), 42);
        assert_eq!(first_num_("0 kB"), 0);
        assert_eq!(first_num_(""), 0);
    }

    /// 测试本进程快照至少能读到非零 RSS。
    /// - 手段：调用 `MemSnap::read_self()`。
    /// - 判断：Linux 上 RSS 与 HWM 均大于 0；其他平台允许全 0（不失败）。
    ///
    /// Test goal: a self snapshot yields a non-zero RSS on Linux.
    /// - Method: call `MemSnap::read_self()`.
    /// - Assertion: RSS and HWM are positive on Linux; other platforms may be all-zero.
    #[test]
    fn self_snapshot_is_readable_() {
        let snap = MemSnap::read_self();
        if cfg!(target_os = "linux") {
            assert!(snap.rss_kb > 0, "Linux 上 /proc/self/status 应当有 VmRSS");
            assert!(snap.hwm_kb > 0, "Linux 上 /proc/self/status 应当有 VmHWM");
        }
    }
}
