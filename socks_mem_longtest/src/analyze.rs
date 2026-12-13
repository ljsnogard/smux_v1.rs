//! 长跑序列的判据：warmup 之后 **RSS 斜率 / 总增长 / HWM 增长 / live heap 增长**。
//!
//! 判据不是「回到基线」——[`smux_core`] 的 `BumpListAlloc` 按设计保留页，glibc 也会
//! 保留 free chunk。真正要排除的是**随轮次线性增长**：它才是泄漏或未释放连接的特征。
//!
//! 所有阈值都可由编排器覆盖；默认值见 [`AnalysisCfg::default`]。

use crate::mem::MemSnap;

/// 一轮的观测点：轮次、相对时间、内存快照与业务计数。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SeriesPoint {
    /// 轮次（从 1 开始）。
    pub round: usize,

    /// 相对进程启动的毫秒数。
    pub t_ms: u64,

    /// 本轮结束（drop 连接并驱动作用域到静止之后）的内存快照。
    pub mem: MemSnap,

    /// 本端写出的本体字节数。
    pub sent_bytes: u64,

    /// 本端收到的本体字节数。
    pub recv_bytes: u64,

    /// 本轮出问题的子流条数。
    pub failed_channels: u64,
}

/// 判据阈值。
#[derive(Debug, Clone, Copy)]
pub struct AnalysisCfg {
    /// 前多少轮算 warmup（不参与斜率 / 增长统计）。
    pub warmup_rounds: usize,

    /// 允许的 RSS 斜率（MiB/min，warmup 之后）。
    pub max_slope_mib_per_min: f64,

    /// 允许的 RSS 总增长（MiB，warmup 之后首末点之差）。
    pub max_growth_mib: f64,

    /// 允许的 VmHWM 增长（MiB，warmup 之后首末点之差）。
    pub max_hwm_growth_mib: f64,

    /// 允许的 glibc live heap 增长（MiB）；非 glibc 平台自动跳过。
    pub max_live_growth_mib: f64,
}

impl Default for AnalysisCfg {
    fn default() -> Self {
        Self {
            warmup_rounds: 3,
            max_slope_mib_per_min: 1.0,
            max_growth_mib: 8.0,
            max_hwm_growth_mib: 4.0,
            max_live_growth_mib: 2.0,
        }
    }
}

/// 一个 peer 的判据结果。
#[derive(Debug, Clone, PartialEq)]
pub struct Analysis {
    /// warmup 之后参与统计的点数。
    pub measured_points: usize,

    /// RSS 线性回归斜率（MiB/min）。
    pub slope_mib_per_min: f64,

    /// warmup 之后首末 RSS 差（MiB）。
    pub growth_mib: f64,

    /// warmup 之后首末 VmHWM 差（MiB）。
    pub hwm_growth_mib: f64,

    /// warmup 之后首末 glibc live heap 差（MiB）；不可用时为 0。
    pub live_growth_mib: f64,

    /// 是否全部判据通过。
    pub passed: bool,

    /// 失败原因（空表示通过）。
    pub reasons: Vec<String>,
}

impl Analysis {
    /// 给报告用的一行摘要。
    pub fn summary(&self) -> String {
        if self.passed {
            format!(
                "pass slope={:.3} MiB/min growth={:.2} MiB hwm+={:.2} MiB live+={:.2} MiB",
                self.slope_mib_per_min, self.growth_mib, self.hwm_growth_mib, self.live_growth_mib
            )
        } else {
            format!("FAIL: {}", self.reasons.join("; "))
        }
    }
}

/// 对一条序列做判据。
///
/// `points` 必须按轮次升序；`warmup_rounds` 之前的点被丢弃。少于两个有效点时直接失败
/// （无法估计斜率）。
pub fn analyze(points: &[SeriesPoint], cfg: &AnalysisCfg) -> Analysis {
    let measured: Vec<&SeriesPoint> = points
        .iter()
        .filter(|point| point.round > cfg.warmup_rounds)
        .collect();
    if measured.len() < 2usize {
        return Analysis {
            measured_points: measured.len(),
            slope_mib_per_min: 0.0,
            growth_mib: 0.0,
            hwm_growth_mib: 0.0,
            live_growth_mib: 0.0,
            passed: false,
            reasons: vec![format!(
                "有效点不足：warmup {} 轮之后只有 {} 点（至少需要 2 点）",
                cfg.warmup_rounds,
                measured.len()
            )],
        };
    }

    let first = measured.first().expect("长度已在上面检查");
    let last = measured.last().expect("长度已在上面检查");
    let t0_ms = first.t_ms as f64;
    let (mut sum_x, mut sum_y, mut sum_xx, mut sum_xy, n) =
        (0.0f64, 0.0f64, 0.0f64, 0.0f64, measured.len() as f64);
    for point in &measured {
        let x = (point.t_ms as f64 - t0_ms) / 60_000.0;
        let y = point.mem.rss_mib();
        sum_x += x;
        sum_y += y;
        sum_xx += x * x;
        sum_xy += x * y;
    }
    let denom = n * sum_xx - sum_x * sum_x;
    let slope = if denom.abs() < f64::EPSILON {
        0.0
    } else {
        (n * sum_xy - sum_x * sum_y) / denom
    };

    let growth = last.mem.rss_mib() - first.mem.rss_mib();
    let hwm_growth = last.mem.hwm_kb.saturating_sub(first.mem.hwm_kb) as f64 / 1024.0;
    let live_available = measured
        .iter()
        .all(|point| point.mem.live_heap_bytes > 0u64);
    let live_growth = if live_available {
        (last.mem.live_heap_bytes as f64 - first.mem.live_heap_bytes as f64) / (1024.0 * 1024.0)
    } else {
        0.0
    };

    let mut reasons = Vec::new();
    if slope > cfg.max_slope_mib_per_min {
        reasons.push(format!(
            "RSS 斜率 {:.3} MiB/min 超过阈值 {:.3}",
            slope, cfg.max_slope_mib_per_min
        ));
    }
    if growth > cfg.max_growth_mib {
        reasons.push(format!(
            "RSS 增长 {:.2} MiB 超过阈值 {:.2}",
            growth, cfg.max_growth_mib
        ));
    }
    if hwm_growth > cfg.max_hwm_growth_mib {
        reasons.push(format!(
            "VmHWM 增长 {:.2} MiB 超过阈值 {:.2}",
            hwm_growth, cfg.max_hwm_growth_mib
        ));
    }
    if live_available && live_growth > cfg.max_live_growth_mib {
        reasons.push(format!(
            "glibc live heap 增长 {:.2} MiB 超过阈值 {:.2}",
            live_growth, cfg.max_live_growth_mib
        ));
    }
    for point in &measured {
        if point.failed_channels > 0u64 {
            reasons.push(format!(
                "第 {} 轮有 {} 条子流失败",
                point.round, point.failed_channels
            ));
            break;
        }
        if point.sent_bytes != point.recv_bytes {
            reasons.push(format!(
                "第 {} 轮 sent={} != recv={}（两侧载荷不对称）",
                point.round, point.sent_bytes, point.recv_bytes
            ));
            break;
        }
    }

    Analysis {
        measured_points: measured.len(),
        slope_mib_per_min: slope,
        growth_mib: growth,
        hwm_growth_mib: hwm_growth,
        live_growth_mib: live_growth,
        passed: reasons.is_empty(),
        reasons,
    }
}

#[cfg(test)]
mod tests_ {
    use super::*;

    fn point_(round: usize, t_ms: u64, rss_kb: u64, hwm_kb: u64, live: u64) -> SeriesPoint {
        SeriesPoint {
            round,
            t_ms,
            mem: MemSnap {
                rss_kb,
                hwm_kb,
                pss_kb: rss_kb,
                anon_kb: rss_kb,
                live_heap_bytes: live,
                arena_bytes: live,
            },
            sent_bytes: 1024,
            recv_bytes: 1024,
            failed_channels: 0,
        }
    }

    /// 测试平台序列通过判据。
    /// - 手段：构造 RSS/HWM/live 都不变的 10 轮序列，warmup 3。
    /// - 判断：`passed` 为真、斜率为 0、有效点数为 7。
    ///
    /// Test goal: a flat series passes.
    /// - Method: build 10 rounds with constant RSS/HWM/live and warmup 3.
    /// - Assertion: `passed`, zero slope, and 7 measured points.
    #[test]
    fn flat_series_passes_() {
        let points: Vec<_> = (1usize..=10usize)
            .map(|round| point_(round, round as u64 * 1000, 10_000, 10_000, 1_000_000))
            .collect();
        let analysis = analyze(&points, &AnalysisCfg::default());
        assert!(analysis.passed, "{:?}", analysis.reasons);
        assert_eq!(analysis.measured_points, 7);
        assert!(analysis.slope_mib_per_min.abs() < 1e-9);
    }

    /// 测试线性增长序列失败并给出原因。
    /// - 手段：每轮 RSS 增加 1 MiB、live 增加 0.5 MiB，warmup 3。
    /// - 判断：`passed` 为假，原因同时包含斜率与增长。
    ///
    /// Test goal: a linearly growing series fails with reasons.
    /// - Method: add 1 MiB of RSS and 0.5 MiB of live per round, warmup 3.
    /// - Assertion: `passed` is false and reasons mention slope and growth.
    #[test]
    fn growing_series_fails_() {
        let points: Vec<_> = (1usize..=10usize)
            .map(|round| {
                let rss = 10_000 + (round as u64 - 1) * 1024;
                let live = 1_000_000 + (round as u64 - 1) * 512 * 1024;
                point_(round, round as u64 * 1000, rss, rss, live)
            })
            .collect();
        let analysis = analyze(&points, &AnalysisCfg::default());
        assert!(!analysis.passed);
        let joined = analysis.reasons.join(" ");
        assert!(joined.contains("斜率"), "{joined}");
        assert!(joined.contains("增长"), "{joined}");
    }

    /// 测试 warmup 段被排除。
    /// - 手段：前 3 轮 RSS 很高，之后完全平坦。
    /// - 判断：判据通过（warmup 的高点不参与统计）。
    ///
    /// Test goal: warmup rounds are excluded.
    /// - Method: the first 3 rounds have a high RSS, then the series is flat.
    /// - Assertion: the verdict passes (the warmup peak is not counted).
    #[test]
    fn warmup_is_excluded_() {
        let mut points: Vec<_> = (1usize..=3usize)
            .map(|round| point_(round, round as u64 * 1000, 20_000, 20_000, 2_000_000))
            .collect();
        points.extend(
            (4usize..=10usize)
                .map(|round| point_(round, round as u64 * 1000, 10_000, 20_000, 1_000_000)),
        );
        let analysis = analyze(&points, &AnalysisCfg::default());
        assert!(analysis.passed, "{:?}", analysis.reasons);
        assert_eq!(analysis.measured_points, 7);
    }

    /// 测试有效点不足时失败。
    /// - 手段：只给 2 轮且 warmup 3。
    /// - 判断：`passed` 为假，原因包含「有效点不足」。
    ///
    /// Test goal: too few measured points fails.
    /// - Method: provide only 2 rounds with warmup 3.
    /// - Assertion: `passed` is false and the reason mentions insufficient points.
    #[test]
    fn too_few_points_fails_() {
        let points = vec![
            point_(1, 1_000, 10_000, 10_000, 0),
            point_(2, 2_000, 10_000, 10_000, 0),
        ];
        let analysis = analyze(&points, &AnalysisCfg::default());
        assert!(!analysis.passed);
        assert!(analysis.reasons[0].contains("有效点不足"));
    }

    /// 测试收发不对称或子流失败会被判为失败。
    /// - 手段：一条序列全部平坦，但第 5 轮 `sent != recv` 且 `failed_channels=1`。
    /// - 判断：`passed` 为假，原因包含收发不对称。
    ///
    /// Test goal: asymmetric bytes or failed channels fail the verdict.
    /// - Method: a flat series where round 5 has `sent != recv` and one failed channel.
    /// - Assertion: `passed` is false and a reason mentions the asymmetry.
    #[test]
    fn business_mismatch_fails_() {
        let mut points: Vec<_> = (1usize..=10usize)
            .map(|round| point_(round, round as u64 * 1000, 10_000, 10_000, 1_000_000))
            .collect();
        points[4].recv_bytes = 1;
        points[4].failed_channels = 1;
        let analysis = analyze(&points, &AnalysisCfg::default());
        assert!(!analysis.passed);
        assert!(analysis.reasons.iter().any(|r| r.contains("失败")));
    }
}
