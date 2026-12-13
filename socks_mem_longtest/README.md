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
| `src/bin/soak_runner.rs` | 起两个 peer、高频采样、汇总 CSV/Markdown、退出码 |
| `src/probe_mm.rs` | **已知上游 bug 的最小复现**（默认 `#[ignore]`） |

## 跑法

```bash
cd socks_mem_longtest
just build          # 三个 peer + 编排器
just test           # 单测（60 s）
just soak-short     # 120 轮 × 4 子流 × 64 KiB + 20 s settle，约 40 s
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

## 已知上游问题（重要）

`mm_ptr::Shared`（当前 checkout `9709b9e`）在最后一个强引用释放时，`SharedInner`
里保存的**分配器句柄没有被析构**（`try_release_` 只 clone 一份用于 deallocate，随后
丢掉 clone，但没有 drop 原字段）。后果：凡是用 `BumpListAlloc` 作 `Shared` 分配器
的槽位，其首页会一直活着；连接 churn 下**每个连接约 3 个槽位首页（≈16 KiB）**不释放。

- 最小复现：`just probe-mm`（预期失败；断言「释放后句柄计数回 0」）。
- 因此编排器有 `--expected-leak-kib-per-conn`（默认 20）把这部分从 settle 阈值里
  扣除；**上游修好后应设为 0**，并删除 `probe_mm` 的 `#[ignore]`。
- 这也是为什么 `settle` 不能把 RSS 拉回首轮：不是 smux 的连接泄漏，而是 allocator
  句柄泄漏。

## 局限

- 只测 Linux（`/proc` + glibc）；非 glibc 平台 live heap 恒为 0。
- debug 构建的数字只用于**趋势**，不要与 release 绝对值横比。
- RSS 含 page cache / 共享页；判读时优先看 `Pss` / `Anonymous` / live heap。
- `BumpListAlloc` 按设计保留页，判据是「不随轮次增长」，不是「回到 0」。
