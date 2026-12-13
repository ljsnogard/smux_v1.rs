# socks_mem_longtest

基于 **`smux_v1_socks_demo` 的业务逻辑**（`run_phase`、握手、子流载荷、digest、
`drain_scope`）的**长时间网络 churn 内存测试**。它回答一个 `alloc_count` 回答不了的
问题：连接 / 子流反复建立与拆除之后，进程的 **RSS / PSS / VmHWM / glibc live heap**
是否随轮次增长。

**不发布**（`publish = false`）且是独立 workspace：三个运行时 feature 互斥，不能并入
主 workspace。

## 结构

| 文件 | 作用 |
| --- | --- |
| `src/rt_{tokio,compio,smol}.rs` | 各运行时壳：真实 TCP + 适配器 + 复用 demo 的 `run_phase` |
| `src/cli.rs` | 复用 demo 的全部 peer 参数，额外解析 `--soak-*` |
| `src/mem.rs` | `/proc/<pid>/{status,smaps_rollup}` + glibc `mallinfo2` 快照 |
| `src/analyze.rs` | warmup 之后的 RSS 斜率 / 增长 / HWM / live heap 判据 |
| `src/soak.rs` | 轮次规则与 `mem` / `settle` / `slots` / `probe` 事件行 |
| `src/bin/soak_runner.rs` | 起两个 peer、高频采样、汇总 CSV/Markdown、退出码 |
| `src/probe_mm.rs` | **已知上游 bug 的最小复现**（默认 `#[ignore]`） |

## 跑法

```bash
cd socks_mem_longtest
just build          # 三个 peer + 编排器
just test           # 单测（60 s）
just soak-short     # 120 轮 × 4 子流 × 64 KiB + 40 s settle，约 60 s
just soak-long      # 1200 轮 × 8 子流 × 256 KiB + 40 s settle，夜间
just pair tokio smol
```

输出：

- `results/soak-<epoch>.csv`：每轮 `rss/hwm/pss/anon/live_heap/arena/sent/recv`；
- `results/soak-<epoch>-samples.csv`：250 ms 高频曲线；
- `results/soak-<epoch>.md`：汇总与判据。

## 判据

- **warmup** 轮不参与统计；
- 逐轮序列给出 RSS 线性回归斜率（MiB/min）与首末增长，作为**诊断**；
- 由于连接 `drop` 会进入「等待关闭」，前 `max_channel_timeout`（默认 30 s）内每轮
  都会留下一条**正在关闭**的连接，逐轮序列必然上升；这不是泄漏。因此最终判据看
  **settle**：所有轮次结束后继续驱动运行时 `--settle` 秒（默认 35），再比较
  `settle RSS − 首轮 RSS`；默认阈值是「已知泄漏 20 KiB/连接 + 3 MiB 噪声」。
- 出现真实泄漏时，settle 后仍高；`--strict-series` 可把逐轮判据也当失败（排障用）。
- settle 结束后先调用 glibc `malloc_trim(0)`（`mem::trim_heap_`）再读 settle RSS：
  把 malloc 的空闲页归还内核，避免把「glibc 保留」误判成泄漏。1200 轮长跑下这一步
  能把 passive 端 settle RSS 从 12+ MiB 拉回 5–6 MiB，而 live heap 本来就已回落
  到 0；非 glibc 平台该步骤为空操作。
- 每轮 teardown 前在 stderr 打印 `slots`（各槽位 pages / live_bytes）与 `probe`
  （循环退出计数），两个 peer 分开落盘；runner 解析这两份日志并做门禁：
  `core_drops` / `mux_exits` / `demux_exits` / `main_exits` / `timer_exits` 必须都
  等于轮数，`conn_static_live` 必须每轮等于首轮基线。
- `identity_node` / `request` 的 `live_bytes` 在 teardown 前有两态（0，或关闭宽限期
  内的固定值），**不作为逐轮必须为 0 的判据**——它反映关闭阶段，不是泄漏信号；
  真正的槽位页泄漏由 settle RSS 与 heaptrack 覆盖。

## 已修复：ring 块泄漏（2026-12-13）

长测曾显示每连接约 16–30 KiB 的残留。根因在 `RingBlock_` 的归零释放路径：
`release_` 手动析构了 `owner_` 与 `ring_`，却漏了普通字段 `block_alloc_`，随后
`deallocate` 归还整块内存——`block_alloc_` 的 `Drop` 从未运行。于是每建一条环就
泄漏一份槽位分配器句柄：

- 公共报文的 2 条 ring → `ConnStaticAlloc`；
- 每条子流 / telegraph 的 2 条 ring → `IdentityNodeAlloc`；
- 建流期 message 的 2 条 ring → `RequestAlloc`。

三个槽位的首页因此在整个连接生命周期结束后仍被泄漏的句柄持有。修复见
`smux_core/src/connection/ring_.rs`（`release_` 显式 `drop_in_place(block_alloc_)`），
回归单测 `ring_block_releases_block_alloc_on_last_handle_`。

验证（本机 debug，heaptrack 包裹 active peer）：

| 轮数 | 修复前未释放 | 修复后未释放 |
| ---: | ---: | ---: |
| 1 | — | 548 B（进程固定残留） |
| 60 | 948 KiB（3 × 5.25 KiB × 60） | 548 B |
| 120 | 随轮数线性增长 | 548 B |

修复后 120 轮 × 4 子流 × 64 KiB、settle 20 s：两个 peer 的 settle RSS 与首轮持平、
glibc live heap 增长 0.00 MiB；每轮 `probe` / `slots` 行显示 `core_drops == rounds`、
四个循环退出数 == rounds，`conn_static_live` 恒为 1688 B。

## 已知残留

无。`--expected-leak-kib-per-conn` 默认 0，`just soak-short` / `just soak-long` 不再
扣除任何「已知残留」；保留该参数只为兼容旧命令。

`mm_ptr::Shared` 的分配器句柄泄漏已在 `06af41f` 修复，`probe_mm` 守住回归。

## 局限

- 只测 Linux（`/proc` + glibc）；非 glibc 平台 live heap 恒为 0。
- debug 构建的数字只用于**趋势**，不要与 release 绝对值横比。
- RSS 含 page cache / 共享页；判读时优先看 `Pss` / `Anonymous` / live heap。
- `BumpListAlloc` 按设计保留页，判据是「不随轮次增长」，不是「回到 0」。
