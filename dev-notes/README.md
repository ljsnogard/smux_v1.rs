# dev-notes

## 问题跟踪与设计讨论（issue-first，2026-12-06 起）

本项目管理约定与工作区 `old-cantare/AGENTS.md` §0/§11 一致：

- **所有新问题、缺口、待决设计细节**：先在 [GitHub Issues](https://github.com/ljsnogard/smux_v1.rs/issues)
  开 issue，并在 issue 内讨论、定稿；issue 是问题与设计决策的唯一事实来源。
- **dev-notes 只做三件事**：① 本文件维护的 issue 索引；② 本地想法/草稿讨论；
  ③ issue 定稿后的稳定结论摘要（标注 `定稿于 #N`）。
- **不得在本目录内定稿设计决策**；与 issue 或最新代码冲突时，以两者为准。
- 交接提示词只列「必读 dev-note + 必须跟进/关闭的 issue」，不内联易过时的方案细节。

### issue 索引

（新增 issue 时在此登记；关闭的保留编号并标注状态）

- [#1 用 `bumplist_alloc` 取代 `sw-scope`：把连接内临时分配改为同步 arena，删除异步
  put/emplace 接口](https://github.com/ljsnogard/smux_v1.rs/issues/1) ——
  **已实施（定稿 2026-12-06，方案 A″）**；分支 `feat/bumplist_alloc`。
  - 结论：每连接一个 `BumpListAlloc<SegregatedFit, RegistryAlloc>`（P8K；首页 backing
    11 400 B，含 3 208 B 页索引区）；`Tcs_` 改**单层 std** `Arc<TcsInner_, ConnArena_<C>>`
    并同步创建；7 处 `[u8]` 暂存改 `Owned<[u8], RegistryAlloc>`；删除
    `connection/scope_.rs`、`x_deps::sw_scope` 公共再导出（已获批准）与 `sw-scope`
    依赖；`TrMuxAllocConfig` / `TrConnAllocCfg` 的关联类型集合**不变**。
  - 提交：C1 `947cb18` / C2 `4ec728d` / C3 `cdee8c5` / C4 `9fc56db` / C5 `bd19b1b` /
    C6（dev-notes）。实施记录、分配实测与验证矩阵见
    [`arena-20261206-0540.md`](arena-20261206-0540.md)。
  - 遗留：`bumplist_alloc` 开发期仍走 workspace `[patch]` → `../bumplist_alloc.rs`；
    推送到 gitee 镜像后改 git + `rev` 并删除 patch（另开小提交）。
- [#2 no_std 支持评估：库核心已可通过 `#![no_std]` 编译，需 std feature 与运行时后端
  feature 分层](https://github.com/ljsnogard/smux_v1.rs/issues/2) —— **提案（待拍板）**。
  - 已完成的最小项：`63ac2ee` 把 `arena_` / `tcs_` 的 `std::sync::Arc` 改为
    `alloc::sync::Arc`；生产代码已无直接 `std::` 引用（仅 `test-loop-probe` 的
    `loop_probe_` 用 `std::thread_local!`，属测试专用 feature）。
  - 探测：临时 `#![no_std]` 后 `cargo check -p smux_v1 --no-default-features` 通过；
    完整 no_std 目标仍受 `abs_art-facade` 默认 `rt-compio`（compio 为 std）与
    bridge「至少一个 backend」限制。方案（B：`std` feature + facade 可选；C：上游
    `rt-none`/no_std 后端）与 Q1–Q5 见 issue。
- [#3 把对象级 Global 分配收敛到槽位化 BumpListAlloc（讨论记录）](https://github.com/ljsnogard/smux_v1.rs/issues/3)
  —— **方案 A（单 arena）已否决；定稿已迁移到 #4**。
  - 本 issue 保留现状审计、方案演进与讨论；实施与验收在
    [#4](https://github.com/ljsnogard/smux_v1.rs/issues/4) 跟踪。
- [#4 槽位化连接内存分配：BumpListAlloc 槽位与默认策略（定稿）](https://github.com/ljsnogard/smux_v1.rs/issues/4)
  —— **已实施（2026-12-13，分支 `refactor/conn-alloc`）**；实施记录与实测见
  [`conn-alloc-20261213-0659.md`](conn-alloc-20261213-0659.md)。
  - 结论：保留 `TrMuxAllocConfig` / `TrConnAllocCfg` 的槽位关联类型，约束统一为
    `bumplist_alloc::TrBumpListAlloc + AllocatorClone + Send + Sync`；槽位为
    `PageAlloc` / `ConnStaticAlloc` / `IdentityNodeAlloc` / `LoopLocalAlloc` /
    `RequestAlloc` / `MpmcAlloc`；默认 `BigPage<SegregatedFit>`、各槽位 P2K
    （可按槽位覆盖）。`MpmcAlloc` 独立、不要求 `TrBumpListAlloc`；树 / MPMC / 锁
    自身的大块走 `PageAlloc`，依附小对象才进槽位。
  - 上游 `CooperativeRwLock` 已支持可注入分配器（abs_sync `6356f5b`）；锁核心
    `CooperativeRwCoreArena` 与等待队列节点都走 `ConnStaticAlloc`
    （`BumpListAlloc<BigPage<SegregatedFit>, PageAlloc>`），用 `new_owned_in`；
    `PageAlloc` 仅作页来源。
  - `SizeProbe` 分配尺寸直方图作为长期门禁：连接路径注入尺寸只剩
    `{2048, 4096, 4104, 4776, 5256, 5800, 8196, 16392}`，基线 16/24/48/96/112/136/
    152/184 B 零碎值全部消失；注入累计 288→125 次，在途峰值 440 524→448 144 B
    （1.017×），稳态搬运注入仍 0。
- [#5 RingBlock_ 归零释放漏析构 block_alloc_，连接 churn 每轮泄漏三个槽位首页](https://github.com/ljsnogard/smux_v1.rs/issues/5)
  —— **已修复并关闭（2026-12-13，分支 `refactor/conn-alloc`）**：
  `ring_.rs` 的 `release_` 在 `deallocate` 前显式析构 `block_alloc_`；公共 ring /
  子流 ring / 建流 message ring 分别泄漏 `ConnStaticAlloc` / `IdentityNodeAlloc` /
  `RequestAlloc` 句柄。heaptrack 1/60/120 轮对比、stats 与循环退出计数见
  [`ring-leak-20261213-1150.md`](ring-leak-20261213-1150.md)。
- 关联：`ljsnogard/bumplist_alloc.rs#1`（`BumpListAllocRef` 的 `AllocatorClone` 实现不健全；
  本方案只依赖 `BumpListAlloc` 自身的 `AllocatorClone`，该 issue 已定 A2 + D 保留）。

---

这个文件夹用来存放开发过程中遇到的技术困难，以及记录技术决策的前因后果。

## 文件规范

- 文件名：`[模块名]-[日期]`，日期格式 `YYYYMMDD-hhmm`；
- 每篇开头写清：分支 / 基线提交 / 状态 / 相关模块；
- 状态分四档：
  - **设计稿**：正在评审、尚未实施的方案；只能作为讨论依据，不得被当作现行实现引用；
  - **现行**：描述当前实现，可直接参考；
  - **历史**：已完成的决策，仍解释当前架构的由来；
  - **已归档**：与当前实现冲突，移到 `archive/`，开头必须加醒目说明与现行文档链接。

## 索引

| 文档 | 状态 | 一句话 |
| --- | --- | --- |
| `ring-leak-20261213-1150.md` | **现行（已修复；smux#5 / bumplist#5 已关闭）** | 连接 churn 每连接 16–30 KiB 残留的根因：`RingBlock_::release_` 漏析构 `block_alloc_`，每条 ring 泄漏一份槽位句柄；含 heaptrack 1/60/120 对比、循环退出计数与 stats 数据 |
| `handoff-20261213-1140.md` | **历史（交接内容已完成）** | 长测 residual 的交接提示词；后续会话已定位 ring 块泄漏并接入 `bump-stats`，工作项见 `ring-leak-20261213-1150.md` |
| `mem-longtest-20261213-0906.md` | **现行（新增 `socks_mem_longtest`）** | 基于 socks_demo `run_phase` 的长跑内存测试：RSS/PSS/HWM/live heap + settle 判据；记录 `mm_ptr::Shared` 句柄泄漏（已修）与 ring 块泄漏（已修） |
| `conn-alloc-20261213-0659.md` | **现行（issue #4 已实施）** | 分支 `refactor/conn-alloc` @ `73ce320`：七个用途分配器收敛为「一个 PageAlloc 页来源 + 五个按寿命划分的 BumpListAlloc 槽位」；含 R1–R5 + S6 的逐轮 alloc_count 实测（注入 288→125、零碎 size 清零、峰值 1.017×）与验证矩阵 |
| `code-qual-20261207-1900.md` | **现行（rustqual 重构批次；持续进行）** | 分支 `refactor/code-qual` @ `634bc22`：质量分 62.0%→67.6%、findings 374→323、Coupling 100%、SRP module 11→3、DRY duplicate 6→0；含 33 个提交的维度分组、11 次 `just all` 结果与剩余 backlog |
| `arena-20261206-0540.md` | **现行（issue #1 方案 A″ 实施记录）** | 删 `sw-scope`：每连接一个 `BumpListAlloc<SegregatedFit>`（P8K 首页 11 400 B）+ `Tcs_` 单层 std `Arc` 同步创建 + 7 处暂存改 `Owned`；含提交拆分、alloc_count 改前/改后实测（绑定+监听注入 40→44、建流 168→184、稳态 0）、`just all` 六批与静态门槛 |
| `buff-boundary-20261129-0400.md` | **现行（A-2a 已实施：`TrMuxConfig<T>`；open/accept 按值收 `IntoBuffRead`）** | A-2：切片不直接实现 `TrBuff*`，改为 `IntoBuff*` + `SliceBuffRead/Write`；记录 coherence 取舍、`C::Data` 的 GAT 阻塞点与 `TrMuxConfig<T>` / 边界 trait 参数化方案 |
| `session-writer-stall-20261114-1610.md` | **现行（已实施：`write_async` / `try_write` 观察终局，RESET 关闭发送环）** | 子流被取消 / 对端消失后写端永久阻塞的复现、根因（阻塞写者只等环生产端槽，RESET 只 drop 读端、Abort 的关环落在 mux）、修复与验收；含 T-A/T-B/T-C 与剩余 demo 回填 |
| `perf-spin-sweep-20261101-1807.md` | **现行（默认 `FAST_SPIN=2`；0 为稳健备选）** | 0/2/4/8/16/64/512 扫描：tokio 在 0–16 基本平坦、N≥8 小自旋 +1–4%，compio 近似单调下降（512 低并发 −43%）；综合均值 2 最优（+0.5%），最差用例 0 最优；64 起明显变差，512 是悬崖 |
| `perf-20261031-0630.md` | 历史（R23 采用 0；后续扫描见 `perf-spin-sweep-20261101-1807.md`，默认已调为 2） | 对比 `07b0e58`/`aa3e402` 与当前 HEAD：raw 不变、tokio N=2 −17%、compio N=2/4/8/16 −36%/−26%/−23%/−14%；根因是控制通道 `mpmc_chan` 的 `FAST_SPIN=512`，`perf record` 中其轮询占 30–44% 用户周期；把控制通道自旋预算降为 0 后全面反超旧版 12–30%，并给出内存/平稳性数据与持续检测方案 |
| `handoff-20261030-0315.md` | **现行（交接文档；R18 修好两个失败测试，R19 补 inbox 单测 + `justfile` 超时批次，R20 删 `last_ready` 死判据、R21 建流期 message 改 chunked + 非空 welcome、R22 拆分 `session_`）** | P5 收口后的进度、两个失败测试的实测与根因（`metrics_e2e` 是控制帧写侧漏报、`thread_safety` 是测试壳没有宿主）、§19 任务表的实际差额、死代码与待拍板项；末尾带下一会话提示词 |
| `event-loop-redesign-20261026-1930.md` | **设计稿（已评审；P0–P5 完成，R18 校准 §19、R19 补 inbox 单测与超时批次、R20 删 `last_ready` 死判据、R21 建流期 message 改 chunked + 非空 welcome、R22 拆分 `session_`：T1–T20 / T22–T26 / T28 / T29 完成，剩 T3 的「main 完全同步」、T21、T24 尾的 probe 命名、T27、T30）** | 三业务循环 + 计时服务 + 公共报文子流（ring + chunked）+ 建流期 message ring + arena 索引（bplus_tree_cmp）+ 请求通道 + TCS |
| `sw-scope-20261028-2130.md` | **历史（已被 #1 取代：`sw-scope` 与 `scope_.rs` 已删除）** | sw-scope 原理、`TrConnAllocCfg` 逐项可行性判定；`TcsAlloc` / `ScratchAlloc` 迁入连接级 Scope，删除 `EventAlloc`；crate 级 `RootScope` 显式发布 |
| `alloc-ownership-20261029-0230.md` | **历史（已被 #1 取代：Scope 一档改为连接级 arena + 注入分配器同步 `Owned`）：R1：Scope 基座；R2：建流期 message；R3：open/reject + tg_live；R4：retired 列表；R5：删除 PendingFin；R6：main 发 FIN；R7：main 发 RESET）** | 按对象真实生命周期重分 Global / 专用池 / Scope；每循环 `LoopScope_` 基座落地（一次性 scratch 暂留连接级）；R2 清 main message 与 `ControlFrame_.payload_`；R3 清 open/reject 与 demux；R4 清 retired 扫描列表；R5 删除 `PendingFin_`；R6 增加 `TX_DRAINED` / `FIN_ENQUEUED`，main 发 FIN；R7 把 RESET 也迁到 main（`RESET_ENQUEUED`）；后续 T1 尾 / P5 的清理表 |
| `connection-delivery-20261026-1845.md` | **现行** | 从 socket 收到什么帧、交给哪些对象、当前用什么队列/槽交付；含重复路径与待决问题 |
| `event-backpressure-20261026-0514.md` | **现行** | 拆流/释放通知位化、`Attach` 迁入内联 inbox、容量 256、锁与锁外状态收敛的实施记录 |
| `no-stage-20261015-1955.md` | 历史 | 去掉连接级 stage 环与两个贴传输的泵 |
| `flush-contract-20261015-2340.md` | 历史 | 写侧收尾从「必须自驱动」到 `TrBuffFlush` |
| `channel-close-20261017-0108.md` | 历史 | 子流级可等待收尾（`TrBuffFlush` / `TrChannelRx::close_async`） |
| `listener-queue-20261015-0330.md` | 历史 | `smux_v1_listener` 交付队列：ring + 写权仲裁 |
| `listener-close-20261015-0353.md` | 历史 | listener 关闭模型：去掉令牌参数 + `close_async` |
| `dock-macro-20261017-2254.md` | 历史 | dock 宏化与无损 `From` 转换 |
| `uds-bench-20261015-2240.md` | 历史 | 三后端 × 两环境的 UDS 基准项目 |
| `no-vec-audit-20261024-0008.md` | 历史（基线段已过时） | `Vec` 清单、必要性与替代方向 |
| `archive/mpmc-chan-20261026-0046.md` | 已归档 | `flume` → `mpmc_chan` 的历史决策与实测；事件分类/容量/取消令牌结论已被取代 |

## 当前架构速查

先读 `connection-delivery-20261026-1845.md` 的交付矩阵，再读
`event-backpressure-20261026-0514.md` 的实施记录。**在交付矩阵定稿前，不再新增队列、
通道、槽或 `Vec`。**

临时对象（请求完成源 `Tcs_`）现在走 `connection/arena_` 的连接级
`BumpListAlloc`（issue #1，方案 A″）；循环暂存与建流期载荷缓冲走注入分配器上的同步
`mm_ptr::Owned`。

下一轮重构的方向已整理在 `event-loop-redesign-20261026-1930.md`：三业务循环 + 计时
服务 + 公共报文子流（ring + chunked）+ 建流期 message ring + arena 索引 + 请求通道 + TCS。该文档评审通过前，现有代码仍按上面的“不再新增”纪律执行；
评审通过后，新代码只允许按该文档的队列/槽/ring 形状落地。
