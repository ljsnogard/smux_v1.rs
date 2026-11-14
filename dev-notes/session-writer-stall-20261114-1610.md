# 子流被取消 / 对端消失后写端永久阻塞：根因、修复与实施回填

- 分支：`bugfix/chan-timeout`
- 基线提交：`c31bebe9f0d46e76c9cd45910a459bb6192b05aa`
- 状态：**现行**（2026-11-14 已实施；失败测试、修复与全量验收见 §10）
- 相关模块：`smux_v1/src/connection/session_/mux_.rs`、`session_/frame_io_.rs`、
  `connection/timer_.rs`、`connection/owner_.rs`、`connection/session_/demux_.rs`、
  `connection/session_/local_table_.rs`、`connection/channel_half/halves_.rs`、
  `handshake/opts.rs`；暴露方 `mptp_im_demo`（外部验收仓库）
- 关联：
  - `mptp_im_demo/dev-notes/idle-timeout-and-session-abort-20261114.md`（调查记录，
    含 40 秒实测与代码走查）
  - `mptp_im_demo/dev-notes/pull-push-flux-20261114.md` §8.2（G-B）
  - `mptp_im_demo/ACCEPTANCE.md` 的 A-05 残留 GAP
  - 本仓库 `dev-notes/event-loop-redesign-20261026-1930.md`（三循环 + 计时服务的设计前提）

> **本文已从「下一会话提示词」转为实施记录。** §5 中两条最初的调查假设在实施时被
> 实测证伪，已按下文更正；§10 是实施回填。原始提示词内容保留在 git 历史中。

---

## 0. 任务性质与硬约束

1. **先复现、后提案、再改代码**。顺序是：
   1. 在 `smux_v1/tests/` 写一个会失败的测试（见 §4），确认它在当前 HEAD 上稳定失败；
   2. 用代码 / 插桩说明根因，写一份修复提案（改哪些循环 / 哪些状态、为什么不会死锁）；
   3. 等用户确认提案后，再改实现；
   4. 全量测试 + demo 的 `#[ignore]` 用例转正。
2. **不得改动 `smux_v1` 的公开接口**：trait、公开类型、公开方法签名、公开枚举变体、
   `BasicOpts` 字段、feature 语义都不变。只允许改内部循环 / 内部状态 / 内部模块。
   如果结论是「必须改公开 API 才能修」，**停下来写提案等确认**，不要先改。
3. 遵守本仓库 `dev-notes/README.md` 的纪律：不新增队列 / 通道 / 槽 / `Vec`；先读
   `connection-delivery-20261026-1845.md` 的交付矩阵与 `event-backpressure-20261026-0514.md`。
4. 所有测试必须有超时（`justfile` 已按批次带 `timeout`，新用例内部也要有 `10–20 s`
   的场景上限，禁止无限等待）。

---

## 1. 出错的情形（已实测，不是推测）

### 情形 A：handler 提前结束、连接还活着 → 对端写端一直成功

- 环境：`mptp_im_demo`，一条 TCP 连接上跑一个 `Push im/v1/room/backfill/{room_id}`
  子流；打到一个**不存在的房间**，服务端 handler 在读到请求后缀之前就回 `404` 并返回。
- 现象：客户端随后连续 `Slot::set_async` 写 **512 × 2 KiB**，**全部返回 `Ok`**，15 秒内
  **没有任何错误**。servlet 收尾时会主动**排空**未读的请求后缀
  （`ServeOutcome.dropped_req_bytes`），客户端写进去的字节被逐个读掉，从未看到背压。
- 期望（**仍待单独裁决**）：这可能是 servlet 有意的优雅收尾（排空后缀以复用连接），也可能是
  缺失的终止信号。对端已经返回响应后，继续写请求后缀应该被排空、还是应该回 `RESET`
  让写端立刻知道？本修复不负责让 A 变绿，见 §10.4。
- **注意**：这是「servlet 排空后缀」路径，不是「session 被取消」；两者不要混为一谈。

### 情形 A'：只取消 session、连接仍活着

- 本轮的实测只覆盖了「单次写仍成功（先落进发送环）」；**没有**单独测量连续写到环满
  的行为。情形 B 的 40 秒阻塞是「连接也关闭」的版本。
- 期望：session 结束时 drop 通道两半应发出 `FIN` / `RESET`；对端写端必须在有限时间内
  看到错误。T-C 已覆盖并给出结论：`RESET` 之后发送方向终止，阻塞写端返回
  `Closing`（见 §10.2）。

### 情形 B：整个服务端关闭（TCP 也断）→ 写端阻塞 40 秒不返回

- 环境同上；`ServerHandle::shutdown` 后客户端继续写 2 KiB 的 Push item。
- 现象：写到第 **63** 条后阻塞；用 40 秒超时包住 `set_async`，实测
  `still blocked after 63 writes / 40.001s`。当时协商的 `max_channel_timeout` = **2 s**。
  把 demo 改成 **10 s** 后行为不变（demo 的 `#[ignore]` 用例内部 5 s 上限仍超时）。
- 期望：`max_channel_timeout` 到期后该子流被判 `IdleTimeout`、两个环进入关闭态，
  阻塞中的生产者被唤醒并拿到错误。
- 影响：任何「大 body / 长流写到已经消失的对端」的应用都会永久挂起；`mptp_im_demo`
  的 A-05「服务端提前关闭子流 → 客户端明确错误」因此无法闭环。

### 已排除的解释

- **不是超时值太小 / 太大**：2 s 与 10 s 都一样。
- **不是 `max_channel_wait_close`**：它是已关闭子流的墓碑宽限期（默认 5 s，demo 设 1 s），
  与「活跃子流空闲超时」不是同一个量（`handshake/opts.rs:83` / `:103`）。
- **不是 demo 的 `Vec` 暂存**：那一类 bug 已在本仓库外修复（见
  `mptp_rpc/dev-notes/rpc-body-size-limit-20261114-1545.md`）；本例卡在写端等待环空间。

---

## 2. 现在如何复现（可直接跑）

### 2.1 demo 侧（最快看到现象）

```bash
cd /home/lino/projects/me.noli/old-cantare/mptp_im_demo
# 基线：b7c8532（或其后）；离线可跑
timeout 60s cargo test -p im_testkit --test scenarios --offline \
    e13_push_server_closed_early_ -- --ignored
```

- 当前结果：**失败**（测试内部 5 s 超时后断言「必须得到明确错误」不成立）。
- 用例位置：`crates/im_testkit/tests/scenarios.rs:789`
  `e13_push_server_closed_early_`。
- 想看 40 秒版本：把该用例内部的 5 s 改成 40 s，或照抄
  `mptp_im_demo/dev-notes/idle-timeout-and-session-abort-20261114.md` §1.2 的探针
  （写到环满后 `set_async` 永久 pending）。

### 2.2 本仓库内（最终要固化成 smux 自己的测试）

优先用 `tests/inmem_mux.rs` 的「进程内两条全被动环 + 两个 `MuxConnection`」夹具：
它没有 socket 泵，能隔离「连接层 / 环 / 循环」与传输层（该文件头也记录了 socket 读
不被唤醒的历史问题）。必要时再在 `tests/common/` 加一个「可停止的对端」传输壳。

---

## 3. 暴露问题的 demo 代码（供定位，不是要改 demo）

| 模块 | 角色 |
| --- | --- |
| `im_testkit/tests/scenarios.rs:789` | `e13_push_server_closed_early_`：启动服务端 → 打开 Push → `shutdown` → 循环 `set_async`，断言写错误 |
| `im_server/src/server.rs:78` | `ServerHandle::shutdown`：触发 `ServerCanceller`，取消连接 / session |
| `im_server/src/server.rs:169` / `:218` | 连接任务与 `serve_session_async(...).may_cancel_with(token)`（取消点） |
| `im_server/src/cancel.rs:77` | `ServerCanceller::cancel`：置位 + `oneshot` 唤醒 |
| `im_server/src/push.rs:58` | `PUSH` handler：`ctx.req_suffix_async()` + `TypedJustFlux` 读请求 suffix |
| `im_client/src/push.rs:67` / `:180` | `BackfillSession::next_slot_async` / `Slot::set_async`（阻塞发生处） |
| `im_client/src/conn.rs:34` / `im_server/src/conn.rs:42` | `BasicOpts { max_channel_timeout: 10s, max_channel_wait_close: 1s }` |

> 这些 demo 模块只负责「把 smux 的问题暴露出来」；修复点必须在 `smux_v1`，
> 不要去改 `mptp_im_demo` 来绕过。

---

## 4. 必须先写的复现测试（在 `smux_v1` 内，不依赖 demo）

建议新增 `smux_v1/tests/writer_stall.rs`（或并入 `inmem_mux`，但保持独立用例名），
全部带显式超时。至少要覆盖：

### T-A：对端关闭子流时，阻塞中的写端必须被唤醒

- 构造：环容量取小值（如 4096）；A 打开子流后持续写，B **不读**，直到 A 的生产者
  阻塞在「等环空间」；然后 B drop 它的通道两半（或关闭 B 的连接）。
- 断言：A 的 `write_async` 在 **≤ 3 s** 内返回错误（`WriteErrTag::Closing` 或等价），
  且不会永远 `Pending`。
- 目的：隔离「中止 / 关闭不唤醒等空间的生产者」这一条。

### T-B：空闲超时到期时，阻塞中的写端必须被唤醒

- 构造：`max_channel_timeout` 取合法最小值 1 s；A 写满环后阻塞；B 存活但**停止一切
  收发**（在 inmem 夹具里不驱动 B 的循环，或用能「静默」的传输壳），使 A 收不到任何
  帧 / PULSE。
- 断言：A 的写端在 **≤ 3 × timeout（如 5 s）** 内拿到 `IdleTimeout` / 关闭错误。
- 目的：验证「计时循环 + main 循环判定」在写端阻塞时仍能生效。

### T-C：连接仍活着、但对端 session 已关闭时，写端不能无限成功

- 构造：A/B 连接保持；B drop 一条子流的 `ChannelTx/Rx`；A 持续写。
- 断言：A 在有限时间内拿到错误（或至少 B 发出的 `FIN/RESET` 被 A 观察到）。
- 目的：覆盖情形 A'（session 取消、连接仍活；当前未单独测量），并回答情形 A 的
  「排空 vs RESET」语义问题。

测试要求：

- 用本仓库现有风格（`#[compio::test]` / `single_runtime_test_!` 等，见
  `tests/inmem_mux.rs` 头部说明）；
- 每个用例内部有超时，失败信息写清「等了多少秒、期望什么错误」；
- 先在未修复的 HEAD 上跑：T-A/T-B/T-C 至少各有一个稳定失败，失败点要能指到
  「写端没被唤醒」或「超时没执行」。

---

## 5. 已验证的代码事实（2026-11-14 实施时逐条钉住）

这一节是实施后的结论，不再是待确认假设。

1. **计时与判定分离**：`connection/timer_.rs` 到期只
   `raise_main_hint_(HINT_MAIN_TIMER)`；真正的 `PULSE` / `Abort` 判定在 `main_loop` 的
   `tick_` 里（`timer_scan_` 认领，`deliver_timer_action_` 落实）。
2. **传输写半边的唯一写者是 `mux_loop_async_`，不是 main**：`main_loop` 只把控制帧
   写进**公共 TX ring**，计时动作路径用非阻塞 `try_write`；因此 main 本身不会因为
   传输写而阻塞，timer hint 能被处理。若 **mux** 卡在 `enqueue_frame_`，它就处理不了
   `HINT_W_RELEASED`，这才是「拆流动作执行不到」的原因。
3. **存活时钟会被本端写出的数据刷新**，但 mux 一旦卡住就停止写，空闲计时仍会到期。
   T-B 实测：`mux_ticks` 冻结、`rx_closed=false`，`abort_reason` 仍为 `IdleTimeout`。
   因此 `active_millis_` 的记账**不是**本 bug 的主因，本次不改。
4. **阻塞写者的唤醒面只有环生产端等待槽**：`ChannelTx::write_async` 过去直接转发
   `buffex` 的 future，不观察 owner 状态。而 `buffex` 的环半部 **drop 不置关闭位、
   也不唤醒对端**：
   - 对端 `RESET` 路径（`local_table_::scan_peer_closed_`）过去只 `remove` 写表项，
     也就是 drop 环读端，没有 `close()`；
   - 空闲超时路径（`deliver_timer_action_::Abort`）只置 `RELEASED` + raise
     `HINT_W_RELEASED`，真正关闭发送环消费端的是 mux 的 `scan_write_released_`。
   两条路径都可能漏掉阻塞写者 → 永久挂起。这是本 bug 的直接根因。
5. **连接级墓碑会吞帧**：`session_/demux_.rs` 对已关闭子流的帧按
   `max_channel_wait_close` 静默丢弃。它解释情形 A' 的「写可能一直成功」，不解释
   「阻塞 40 s」。
6. **`Core` / `TxSealGuard_` 的封口时机**：复用循环退出时守卫 `try_flush + close`
   传输写半边；它只负责连接级收尾，不负责“某条子流被拆”的唤醒。
7. **连接级失败路径本身是好的**：`mark_failed_` 逐子流
   `notify_both_progress_`，两个循环退出守卫也会显式 `close()` 环半部
   （`tests/inmem_mux.rs` 的 `mux_conn_failed_wakes_dual_` 覆盖）。本 bug 只在
   「没有连接级失败、只有子流级终局」时暴露。

原始关键问题的答案：

- **阻塞写端登记在哪？** `buffex` 环的生产端等待槽；owner 的 `tx_progress_` 槽**没有**
  登记它。中止 / RESET 的通知只到 `tx_progress_`，所以叫不醒它。
- **`Abort` 在哪认领？** `timer_scan_` 在计时循环里认领，`deliver_timer_action_` 在
  main 执行；main 不阻塞，问题出在“关环读端”那一步落在 mux。
- **超时时状态写了吗？** 写了。`claim_abort_(IdleTimeout)` 已发布 notice，
  `abort_reason()` 可读；只是没人唤醒阻塞写者。
- **drop 通道两半对应什么帧？** `tx` drop → 排空后 `FIN`，`rx` drop → `RESET`；
  mux 活着时对端能看到；mux 卡住或连接先断时看不到。

---

## 6. 修复方向（实施时的选择）

> **实施结论：采用候选 2**——把「等环空间」与「子流终局」放进同一次 park，并让
> `try_write` 共用同一条终局判据；对端 `RESET` 时显式关闭发送环消费端。候选 1、3、4
> 未采用，理由见本节末尾。

原始候选：

1. **拆开「计时判定 / 拆流」与「传输写」**：让 `TimerAction_::Abort` 不再依赖可能阻塞
   的 main 写路径（例如由 timer 循环或一个专属的轻量循环直接完成状态置位 + 唤醒，
   成帧仍交给 main）。要求：不新增公共类型，不破坏三个业务循环的既有纪律。
2. **中止 / 关闭时显式唤醒等空间的生产者**：所有终态（对端 FIN/RESET、本端 Abort、
   空闲超时、连接关闭）都要把该子流环的 consumer 关闭，并唤醒 `RingWriter` 的等待者，
   让其拿到 `WriteErrTag::Closing`（或明确的 `IdleTimeout`）。
3. **让 session drop 可靠地通知对端**：确认 `drop(ChannelTx)` / `drop(ChannelRx)` 会
   走 `TX_DRAINED` / `FIN_ENQUEUED` / `RESET_ENQUEUED` 的既有路径；若只在 main 循环退出
   时才封口，需要在 drop 时立即排队 / 唤醒，而不是等下一次调度。
4. **不要让 `active_millis_` 被「本端还在往传输里塞字节」无限续命**：至少要让
   「生产者已阻塞」这种状态下计时仍能到期；或者在判定时把「本端写活动」限定为
   「确实写出去了」而不是「成帧入传输环」。
5. **不要**用「把 `max_channel_timeout` 调大 / 调小」当修复；那只是参数。

**为什么没选另外三条**：

- 候选 1（拆开计时判定与传输写）：实测 main 并不会被传输写阻塞，计时判定在 mux
  冻结时仍能产生 `IdleTimeout`；真正缺的是“通知阻塞写者”，拆循环解决不了。
- 候选 3（让 session drop 可靠通知对端）：现有 `TX_DRAINED` / `FIN_ENQUEUED` /
  `RESET_ENQUEUED` 路径已经能发出 FIN/RESET；本 bug 是**本端**写者收不到终局通知，
  不是对端收不到帧。
- 候选 4（改 `active_millis_`）：mux 卡住后不再写，计时本来就会到期；不是主因。


---

## 7. 验收标准

1. ✅ T-A / T-B / T-C 在修复后全部通过（带超时，稳定不 flaky）；
2. ✅ `just all` 等价批次全绿（数字见 §10）；
3. ⏳ `mptp_im_demo` 的 `e13_push_server_closed_early_` 去掉 `#[ignore]` 后通过，并
   更新 demo 的 `ACCEPTANCE.md` 与 `dev-notes/idle-timeout-and-session-abort-20261114.md`
   ——属于 demo 仓库，本分支不修改；
4. ✅ 公开接口零变更：`lib.rs` 的 `pub use`、`BasicOpts` 字段、`MuxError` 变体、
   `ChannelTx/Rx` 方法、`MuxConnection` 公开方法均未改。唯一变化是
   `TrBuffWrite::WriteAsync` 的具体关联类型（投影写法不变），已获确认；
5. ✅ 未新增队列 / 通道 / 槽 / `Vec`；新增 `unsafe` 仅测试替身 `FailableWrite_` 的
   投影，带 SAFETY 注释；
6. ✅ 新增测试均有中英双语文档，写明构造 / 判定 / 暴露路径。

---

## 8. 参考

- `mptp_im_demo/dev-notes/idle-timeout-and-session-abort-20261114.md`（40 s 实测、
  两种情形的代码路径）
- `mptp_im_demo/dev-notes/pull-push-flux-20261114.md` §8.2（G-B 原始记录）
- `mptp_im_demo/ACCEPTANCE.md` A-05 / §2.2 / G-J
- 本仓库：`src/connection/mod.rs` §7.1（PULSE / IdleTimeout）、§7.2（关闭）、
  `src/connection/timer_.rs`（只 raise hint）、`src/connection/session_/mux_.rs`
  （**mux 是传输写半边唯一写者**）、`src/connection/owner_.rs`（`active_millis_`）、
  `src/connection/session_/demux_.rs`（墓碑）、
  `src/connection/channel_half/halves_.rs`（`write_async` / `try_write`）、
  `src/connection/session_/local_table_.rs`（`scan_peer_closed_`）
- 本仓库测试夹具：`tests/inmem_mux.rs`、`tests/keepalive*.rs`、`tests/smoke_*.rs`、
  `tests/common/`
- `abs_buff` / `buffex` 的 `TrBuffWrite::write_async`、`RingWriter::close_consumer` /
  `abort_reason` 语义

---

## 9. 原始硬检查表（历史，已执行）

> 以下是实施前的约束，保留用于追溯；最终语义以 §10 为准（尤其第 2 条“对端 RESET
> 之前提交的字节”已收紧为 RESET 后立即拒绝新写）。

1. **不要**把「调大 / 调小 `max_channel_timeout`」当成修复；它只是参数，实测 2 s / 10 s
   都拦不住。
2. **不要**去改 `mptp_im_demo` 让用例变绿（例如把测试改成只写一条、放宽断言、加
   `#[ignore]`）；demo 只用来暴露问题，修复必须在 `smux_v1`。
3. **不要**改 `smux_v1` 的公开接口（trait / 公开类型 / 公开方法 / `BasicOpts` 字段 /
   `MuxError` 变体）；确需变更时先停笔写提案。
4. **不要**新增队列 / 通道 / 槽 / `Vec`（`dev-notes/README.md` 的纪律）；确需新增时先
   在提案里说明为什么现有形状（ring / 通知槽 / 原子位）不够。
5. **不要**用 `unsafe` 来换取进度；确需时按仓库既有惯例写完整安全论证。
6. **不要**在没看到失败测试之前改实现；也不要只跑 `--lib` 就宣称修复。
7. **不要**忽略 `tests/inmem_mux.rs` 头部记录的「socket 读不被唤醒」历史问题；如果复现
   只出现在 socket 壳、inmem 壳不出现，先说明差异，不要把传输层问题混进本次修复。


---

## 10. 实施回填（2026-11-14）

- 测试提交：`8551dd3`（T-A / T-B / T-C 与场景配合）
- 实现提交：`d28ce14`（`write_async` / `try_write` / `scan_peer_closed_`）

### 10.1 改动

| 文件 | 改动 |
| --- | --- |
| `src/connection/channel_half/halves_.rs` | `TrBuffWrite::write_async` 改为生成类型 `ChannelTxWriteAsync`：同时 poll 环写 future、取消令牌与 owner 终局（`abort_reason` / `PEER_RESET` / `tx_progress_`）。`try_write` 共用同一终局判据，只在“容量满”时立即返回 `Stuffed` |
| `src/connection/session_/local_table_.rs` | `scan_peer_closed_` 在 `PEER_RESET` 分支显式 `close()` 发送环读端并 `notify_tx_progress_`；注释同步更新 |
| `tests/writer_stall.rs` | 新增 T-A / T-B / T-C；T-B 用可置位的传输写半边让 B “静默消失”，并在 mux 冻结时验证 `IdleTimeout` 唤醒 |
| `tests/common/scenarios_/flow_ctrl_.rs` | `run_recv_dropped_scenario_` 增加就绪标志，保证 A 写满窗口**之后** B 再丢 rx；否则新语义下这次写入会被正确地判 `Closing`，用例不再是在验流控 |
| `tests/inmem_mux.rs` | 同步更新 `mux_recv_dropped_dual_` 的场景说明 |

### 10.2 语义决定：对端 `RESET` 后写端立即失败

`CLOSE(RESET)` 的协议含义是「我不再接收」。收到它之后，本端发送方向已经终止，
环里即使还有空间，写进去的字节也永远送不到对端。因此：

- `write_async` / `write_all` 在 RESET 之后立即返回 `Closing`；
- `try_write` 同样返回 `Closing`，不再借出段；
- 已在 RESET 之前提交的字节允许被放弃（§7.0 的既有授权）；
- 对端只发 `FIN` 时发送方向仍有效，不受影响。

这条语义比旧实现更严格：旧实现允许 RESET 之后继续写满环（`mux_recv_dropped_dual_`
原先依赖这一点）。该用例已改为“先写完窗口、再丢 rx”，以保留它真正要验的流控 /
连接存活语义。

### 10.3 验收记录

- 失败测试（修复前）：T-A / T-C 3 秒看门狗超时，T-B 5 秒看门狗超时。
- 修复后：T-A / T-C / T-B 全部通过（compio / tokio / smol 各一遍；T-B 约 1.0 s）；
  `mux_ticks` 冻结时 `abort_reason=IdleTimeout` 仍能唤醒写者。
- 全量：`lib` 372、`inmem` 21×3 后端、`keepalive` 5、`smoke` 5、`cross_thread` 1、
  `thread_safety` 3、`metrics` 1、`alloc` 1、`doc` 12；clippy 无新增告警；
  `format_use_imports.py --check` 全绿。
- 公开接口：无签名 / 字段 / 变体变更；`WriteAsync` 的具体类型变化已确认接受。
- 顺带修复 `mux_graceful_close_timeout_dual_` 的时序 flake（基线 `333c2b9` 上同样
  约 1/10 复现）：B 不再在收到 A 的 `FIN` 后提前停写，避免 B 自己的空闲 `RESET`
  与 A 的 close 超时竞态（`847d902`）。

### 10.4 未完成 / 不在本分支

1. `mptp_im_demo` 的 `e13_push_server_closed_early_` 转正、`ACCEPTANCE.md` 与 demo
   dev-notes 回填（demo 仓库）。
2. 情形 A（handler 提前返回、servlet 排空请求后缀）的「排空 vs `RESET`」语义仍待
   单独裁决；本修复不负责让它变绿。
3. `active_millis_` 是否要区分「成帧入传输」与「真正写出」：非本 bug 主因，暂不改。
