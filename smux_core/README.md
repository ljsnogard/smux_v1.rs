# smux_core

`smux_core` 是 **smux v1** 协议的 Rust 实现：在一条已经建立、**可靠且有序**的
字节流（TCP、UNIX domain socket、QUIC stream 等）上复用出多条互不干扰的子流。
一次连接分两段——先握手协商参数，再进入复用阶段搬子流字节。

本文件的重心是**线上格式**：读完应该能照着写一个可互操作的对端。实现结构、调用
方式与踩坑记录放在各自的模块文档与 [`dev-notes/`](../dev-notes/README.md)。

> 本文以当前代码为准。线上格式的规范正文在
> [`src/handshake/mod.rs`](src/handshake/mod.rs)（握手）与
> [`src/connection/frame_.rs`](src/connection/frame_.rs)（复用帧）；两者与本文
> 不一致时，以代码与模块文档为准。

## 1. 是什么，不是什么

### 1.1 smux_core 是什么：TCP 与 HTTP 之间的一层

smux_core 实现 **smux v1**：一个**可协商的、双向的流复用协议**。它依赖下层
连接提供可靠与有序（TCP、UNIX domain socket、QUIC stream、KCP 等），在这条
字节流之上复用出多条**独立的双向字节流**；流里传什么由上层决定，它不规定
消息边界、请求/响应或内容编码。

```text
  应用协议：HTTP/2 · gRPC · 自定义 RPC · 代理 / 隧道
  ─────────────────────────────────────────────────
  smux v1：多路流 · 双向开流 · 每流窗口 · 半关闭
  ─────────────────────────────────────────────────
  可靠字节流：TCP · UNIX domain socket · QUIC stream
```

**为什么需要这一层。** 一条 TCP 连接只有一个字节流：要并发 N 条逻辑流，通常
只能开 N 条连接——每条都要握手、各自维护拥塞窗口，短连接密集时还会撞上临时端口
耗尽；把多条逻辑流塞进同一条连接，又无法表达「这是哪条流」，一旦丢包，所有
逻辑流一起等重传（TCP 层队头阻塞）。HTTP/2 解决了「一条连接上多路复用」，但
它的流绑定在 HTTP 的请求/响应语义上，还带头部压缩与流状态机；用在
端口转发、长连接双向 RPC、代理隧道上，协议负担大于收益，而且它仍跑在 TCP
上，躲不开 TCP 层队头阻塞（[RFC 9113](https://www.rfc-editor.org/rfc/rfc9113.html)
也明确说它不解决这一点）。smux 填的正是中间这层空白：只做「流」，不规定流里
的语义，上下两层都可以替换。

**可协商**：建连时用 4 帧握手协商 5 项运行参数（单帧上限、连接与单 dock 的
并发流数、空闲超时、关闭宽限期），两端不必写死同一份配置；版本本身固定为
v1，不参与协商。

**双向**：两端对称，没有 client / server 角色，任意一端都能开流；每条流的
两个方向独立流控、可独立半关闭。

**内存可控，长期运行不碎片化**：连接内部结构不直接落到全局分配器——树 / MPMC /
锁等原生容器共享一个 `PageAlloc` 页来源，依附在它们上面的小对象按**生命周期**
分进四个 BumpListAlloc 槽位（连接静态 / 身份节点 / 循环本地 / 请求事务）。bump
分配不产生通用分配器那种外部碎片，块按尺寸复用，高频建流 / 拆流时内存不会随
请求数线性增长，适合长时间运行与低内存占用。把内建配置的页来源换成池化分配器，
所有槽位页就落在同一个池里。少数上游同步结构仍有全局分配，见 `config_` 模块
文档。

它适合承载：端口转发 / 代理隧道、长连接上的多路 RPC、SSH 式的多通道会话，
以及任何「需要多条逻辑流但不想开多条连接」的字节流协议。需要 HTTP 语义、
加密认证或消息队列语义时，应当在其上或之下叠加对应的层，而不是指望它替你
做。

### 1.2 smux_core 不是什么

- **不是传输层**：不提供可靠性、有序性、重传、拥塞控制、加密与认证。这些由
  下层负责；把不可靠的通道直接当传输用，协议不成立。
- **不是 HTTP / HTTP/2 / HTTP/3，也不是 gRPC 或 WebSocket**：它没有请求 /
  响应、头部、内容编码与消息边界。HTTP/2 的流是 HTTP 消息的载体，smux 的流
  是任意字节流的载体。
- **不是 RPC 框架或消息队列**：不定义调用、序列化、路由、重试、消息确认。
- **不是 client / server 模型**：两端对称；dock 只是本端身份的命名，不代表
  角色。
- **不是 [xtaci/smux](https://github.com/xtaci/smux) 的移植或方言**：线格式
  不互通，具体差异见 1.3。

### 1.3 与 xtaci/smux 的对照

| 维度 | xtaci/smux（Go） | smux_core（Rust） |
| --- | --- | --- |
| 角色 | client / server 不对称 | **两端对称**，无角色 |
| 协议版本 | 帧内 `VERSION` 字节（1 / 2） | 无版本字节；握手 `magic` 固定为 v1 |
| 流身份 | `STREAMID`（4 B，奇偶分角色） | **`(LocalDock, RemoteDock)` 有序对**（可变宽 1/2/4 B） |
| 帧头 | 固定 8 B：`VERSION/CMD/LENGTH/STREAMID` | **1 B 首字节 + 自描述 TLV 字段序列** |
| 建流 | `SYN` | `OPEN`（双方都发，带窗口）＋ `ACCEPT` / `REJECT` |
| 流控 | v2 起每流滑动窗口，`UPD` 携带 `CONSUMED/WINDOW` | 每流双向窗口，通告 `(RecvTotal R, RecvWindow W)` 绝对快照 |
| 保活 | `NOP` | `PULSE`（子流作用域，顺带重同步窗口） |
| 关闭 | `FIN` | `CLOSE` + `FIN` / `RESET` 两个正交方向 |
| 握手 | 无（首个 `SYN` 即建流） | 独立的 4 帧协商 + CRC |
| 复用帧 CRC | 无 | 无（CRC 只出现在握手帧） |
| 接收缓冲 | session 级共享缓冲 + 令牌桶 | 每子流独立环，窗口按子流容量 |

## 2. 架构

三层概念：

- **Connection（连接）**：一条底层字节流。持有握手协商结果，负责把字节流切成帧。
- **Substream（子流）**：由 `(local_dock, remote_dock)` 标识的一条双向字节流。
  两个方向各自有窗口、可独立半关闭。
- **Frame（帧）**：复用阶段的唯一线上单位。所有子流事件（建流、数据、窗口、
  保活、关闭）都是帧。

```text
应用 ── 子流 Tx/Rx ──▶ 复用循环（成帧）──▶ 底层字节流（已建立、可靠、有序）
应用 ◀── 子流 Rx/Tx ── 解复用循环（拆帧）◀── 底层字节流
                         │
                         ├── 握手阶段：4 种握手帧，协商 5 项参数
                         └── 复用阶段：8 种子流作用域的复用帧
```

**两阶段共用同一条字节流**：握手最后一帧的 `crc` 之后，字节流立即转为复用帧，
没有额外的切换字节。复用阶段**没有**连接级版本字段、没有连接级关闭帧；连接关闭
表现为各子流分别收尾，随后底层字节流被关闭（对端读到 EOF）。

**dock 不是 stream id**。dock 是端口语义：`local_dock` 是本端身份，`remote_dock`
是对端身份，二者一起构成子流的身份。发起方为每条并发子流分配互不相同的
`local_dock`（类似 TCP 临时端口），响应方在自己的 `local_dock` 上监听任意
`remote_dock`。

### 2.1 内存与分配

连接把内存按**生命周期**拆成槽位而不是按「用途」各配一个分配器（issue #4）。
对外只要求一个页来源，内部按槽位各建一个独立的 `BumpListAlloc` 实例：

| 槽位（`TrConnAllocCfg`） | 承载对象 |
| --- | --- |
| `PageAlloc`（`TrMuxAllocConfig`） | 树 / MPMC / 锁的大块页来源；环存储、`payload` / `scratch` 等大块 |
| `ConnStaticAlloc` | 注册表根、`MuxCore`、4 个取消令牌、`Shared` 共享量、协作式锁、公共 ring 控制块 |
| `IdentityNodeAlloc` | 身份节点、`unbind_requested_`、子流 / telegraph 环控制块 |
| `LoopLocalAlloc` | 每个循环的本地小对象（解复用 / 复用 / 控制面各一个实例） |
| `RequestAlloc` | `Tcs_`、pending ring、建流 message 暂存、冷路径 `Vec` |
| `MpmcAlloc` | 请求队列与两条 `Attach` inbox（`mpmc_chan` 内部自带 4 KiB Slab） |

除 `PageAlloc` / `MpmcAlloc` 外，每个槽位都是
`BumpListAlloc<BigPage<SegregatedFit>, PageAlloc>`：默认 `P2K` 页，四个
`*_page_size()` 可按槽位覆盖；`SingleConnAllocCfg<A>` 以 `A` 为页来源。树 / MPMC /
锁自身的大块由容器内部管理，**不**外套 `BumpListAlloc`。

bump 分配不产生通用分配器式的外部碎片，块按尺寸复用，连接结束时整页归还。因此：

- 高频建流 / 拆流不会让内存随请求数线性增长；
- 长时间运行不会积累通用分配器式的外部碎片；
- 固定开销是各槽位首页（P2K + 页索引区，合计数十 KiB），之后按需增长，可提前估算。

把内建的 `SingleConnAllocCfg<A>` 的 `A` 换成池化分配器，所有槽位页就落在同一个
池里——这是「低内存占用 + 长时间运行」的主要来源。`alloc_count` 用例对注入分配
尺寸做白名单门禁（连接路径只允许页 / chunk / 环容量 / `Owned` 大块）；少数上游
同步结构仍有全局分配，实现细节见 `config_` 模块文档。

## 3. 线上格式总览

```text
字节流 = 握手帧* ── 协商完成 ──▶ 复用帧*
```

| 阶段 | 帧有无长度字段 | 有无 CRC | 定界方式 |
| --- | --- | --- | --- |
| 握手 | **无** | **有**（2/3/4 B，逐帧自声明） | 帧尾 1 B 校验头是定界符 |
| 复用 | 有（`PayloadLen` 字段） | 无 | `PayloadLen` 是最后一个头字段 |

所有多字节整数均为**大端无符号数**。两个阶段的「自描述字段」共用同一种编码：
`header = (val_type << 4) | id`，`val_type` 决定值宽度（1/2/3/4/8 字节），发送方
取能容纳数值的**最小合法宽度**，接收方必须接受任意足够宽的编码。

## 4. 握手阶段

规范正文与逐条约束见 [`src/handshake/mod.rs`](src/handshake/mod.rs)。

### 4.1 帧结构

```text
+--------------------------------------------------------------+
|                         magic (4 B)                          |
+--------------+-----------------------------------------------+
| alg (1 B)    |             entry #0 ...                      |
+--------------+                                               :
:                                                              :
+--------------+-----------------------------------------------+
| chksum hdr   |            crc (2/3/4 B, BE)                  |
+--------------+-----------------------------------------------+
```

| 字段 | 长度 | 说明 |
| --- | --- | --- |
| `magic` | 4 | 消息类型，见 §4.2 |
| `alg` | 1 | 校验算法**预告**，让接收方能边读边算 CRC |
| `entry` | 变长 | 0 个或多个 TLV 协商条目，见 §4.4 |
| `chksum hdr` | 1 | **定界符**：取值与 `alg` 相同，宣告条目区结束 |
| `crc` | 2/3/4 | CRC 值，长度由 `alg` 决定 |

**CRC 覆盖范围**：从 `magic` 首字节起，到 `crc` 之前的全部字节（含 `alg` 与
`chksum hdr`）；`crc` 自身不计入。握手帧**没有长度字段**，因此条目区没有长度
上限，帧尾校验头是唯一的结束标记。

### 4.2 消息类型（magic）

| 消息 | magic（十六进制） | 方向 | 条目区 |
| --- | --- | --- | --- |
| `INVITE` | `5F 1B 01 69` | 发起方 → 等待方 | 发起方的协商条目，可为空 |
| `ACCEPT` | `5F 1B 01 41` | 等待方 → 发起方 | 补全后的完整结果，**必须**含全部 5 项 |
| `CONFRM` | `5F 1B 01 63` | 双向 | 发起方：完整结果；等待方：**空** |
| `REJECT` | `5F 1B 01 4A` | 双向 | v1 **必须**为空 |

`5F 1B 01` 是 smux v1 的识别前缀，末字节区分类型。

### 4.3 校验算法

`alg` 与 `chksum hdr` 是同一个字节的两种角色，编码都是
`(val_type << 4) | 0x0C`（低半字节是校验键 `0x0C`）：

| 字节 | `val_type` | 算法 | `crc` 长度 |
| --- | --- | --- | --- |
| `0x1C` | `BeU16` | CRC-16/XMODEM | 2 |
| `0x2C` | `BeU24` | CRC-24/BLE | 3 |
| `0x3C` | `BeU32` | CRC-32/ISO-HDLC | 4 |

两处取值**必须一致**；不一致按结构非法拒绝。当前实现默认用 `0x1C`
（CRC-16/XMODEM）。每帧自行声明算法，同一连接内不同帧可以用不同算法。

### 4.4 条目（TLV）

```text
entry  = header(1 B) value(W B)
header = (val_type << 4) | key
```

- `key`：低 4 位，取值见 §4.5；`0x0C` 是校验键，其余未定义。
- `val_type`：bit 4..=6，`0x0` / `0x1` / `0x2` / `0x3` / `0x4` 分别表示
  1 / 2 / 3 / 4 / 8 字节大端值；bit 7 保留，发送方置 0。
- 同一帧内同一个已知 `key` 出现两次 → 结构非法。

### 4.5 五项基础协商项

| `key` | 名称 | 含义 | 缺省值 |
| --- | --- | --- | --- |
| `0x00` | `MaxPacketSize` | 单个复用帧的总字节数上限（含帧头与载荷） | 4096 |
| `0x01` | `MaxChannelCount` | 单连接最大同时活动子流数 | `2^28` |
| `0x02` | `MaxDockChanCount` | 单个 dock 最大同时活动子流数 | `2^28` |
| `0x03` | `MaxChannelTimeout` | 活跃子流静默多少**秒**判空闲超时 | 30 |
| `0x04` | `MaxChannelWaitClose` | 子流关闭后 dock 对身份的宽限**秒**数 | 5 |

所有取值 `>= 1`；`0` 在 v1 里表示「本项未提供」，必须直接省略该键。

### 4.6 协商流程

```text
Initiator                                          Responder
    |------------------ INVITE ------------------------>|
    |<----------------- ACCEPT（或 REJECT）-------------|
    |------------------ CONFRM ------------------------>|
    |<----------------- CONFRM（或 REJECT）-------------|
```

- `INVITE` 可以只列部分基础项；等待方对未列出的项用本端值补全。
- `ACCEPT` 必须给出全部 5 项，作为最终结果。
- 发起方的 `CONFRM` 回写同样 5 项（数值必须相同，编码宽度可以不同）；等待方用
  空条目区的 `CONFRM` 提交确认。
- 任一方发送或接收 `REJECT`、或任一校验失败，握手立即失败，底层传输关闭。
- 协商条目按 `key` 升序编码是推荐做法，接收方不得依赖顺序。

## 5. 复用阶段

规范正文与字段组合校验见
[`src/connection/frame_.rs`](src/connection/frame_.rs)；解析状态机见
[`src/connection/frame_parser_.rs`](src/connection/frame_parser_.rs)。

### 5.1 帧结构

```text
+----------+--------------------------------+----------------------+
| 首字节    | 自描述字段序列                  | 载荷                  |
| kind+flag| （以 PayloadLen 字段收尾）      | （PayloadLen 字节）   |
+----------+--------------------------------+----------------------+
```

- **首字节**：`head = (flags << 4) | kind`。
- **自描述字段**：`header = (val_type << 4) | field_id`，`val_type` 在 bit 4..=6，
  bit 7 保留。与握手条目同一种编码，但**取值空间独立**。
- **`PayloadLen` 必需，且必须是最后一个头字段**：读到它即知头结束，其后就是
  载荷；它同时充当字段序列的定界符。
- 其余字段顺序不承载语义；发送方按 §5.3 的顺序编码，接收方必须接受任意合法顺序。
- 帧总长（头 + 载荷）不得超过握手协商的 `max_packet_size`。

### 5.2 首字节：kind 与 flags

`kind` 占低 4 位：

| 值 | 名称 | 作用 |
| --- | --- | --- |
| `0x01` | `OPEN` | 请求建流；携带开场消息与发送方接收窗口。**双方都发** |
| `0x02` | `ACCEPT` | 被动方接受建流；携带欢迎消息 |
| `0x03` | `REJECT` | 拒绝建流；载荷为理由，可带 `ReasonCode` 字段 |
| `0x04` | `CLOSE` | 关闭一个方向，配合 `FIN` / `RESET` 标志 |
| `0x05` | `DATA` | 子流数据 |
| `0x06` | `DATAGRAM` | 数据报载荷，无需建流 |
| `0x07` | `WINDOW_UPDATE` | 接收窗口更新 |
| `0x08` | `PULSE` | 保活，同时携带当前接收窗口 |

`0x00` 与 `0x09..=0x0F` 保留，接收方遇到即协议错误。

`flags` 占高 4 位：

| 位 | 常量 | 含义 |
| --- | --- | --- |
| `0x1` | `FIN` | 发送方**不再发送**数据（半关闭） |
| `0x2` | `RESET` | 发送方**不再接收**数据 |
| `0x4` | `ACK` | 保留，当前实现不产生带此位的帧 |
| `0x8` | `TOTAL_RESET` | 窗口通告变体：`RecvTotal` 是**重置前**的累计量 |

`TOTAL_RESET` 只允许出现在 `PULSE` / `WINDOW_UPDATE` 上（`OPEN` 时还没有 epoch，
带上即非法）。当前实现只产生 `FIN`、`RESET`、`TOTAL_RESET` 三种标志。

### 5.3 字段

| `field_id` | 名称 | 允许宽度 | 说明 |
| --- | --- | --- | --- |
| `0x00` | `LocalDock` | 1 / 2 / 4 B | 本端子流端点；所有帧必需 |
| `0x01` | `RemoteDock` | 1 / 2 / 4 B | 对端子流端点；所有帧必需 |
| `0x02` | `PayloadLen` | 1 / 2 / 3 / 4 / 8 B | 载荷字节数；必需且必须是最后一个头字段 |
| `0x03` | `RecvWindow` | 1 / 2 / 3 / 4 / 8 B | 发送方当前接收窗口 `W`（绝对值；值须装进 `u32`） |
| `0x04` | `RecvTotal` | 2 / 4 / 8 B | 发送方累计已收字节数 `R` |
| `0x05` | `ReasonCode` | 1 / 2 / 3 / 4 / 8 B | 拒绝原因码，只在 `REJECT` 上出现 |

约束：

- `LocalDock` / `RemoteDock` / `PayloadLen` 是**每一种帧**都必需的。
- `RecvWindow` 与 `RecvTotal` 必须**成对**出现，且只允许出现在 `OPEN` /
  `PULSE` / `WINDOW_UPDATE` 三种帧上；其余帧出现即非法。
- `ReasonCode` 只允许出现在 `REJECT` 帧上；当前实现只校验它装得进 `u8`，
  **不保存**——拒绝理由走载荷。
- `dock` 取值 `0`（`unspecified`）与 `u32::MAX`（`wildcard`）是协议保留值，
  不能作为子流身份。唯一例外是 `DATAGRAM` 的 `RemoteDock`：那里是**地址**而
  不是身份，允许取保留值。
- `PayloadLen` 的宽度可以超过 `u16`（字段本身用 `val_type` 表达宽度）。

发送方的字段顺序固定为：

```text
LocalDock, RemoteDock, [RecvTotal, RecvWindow], PayloadLen
```

（窗口两项在 `OPEN` / `PULSE` / `WINDOW_UPDATE` 上出现，先 `RecvTotal` 后
`RecvWindow`。）

### 5.4 帧的必需字段与载荷

| 帧 | 窗口字段 | `ReasonCode` | 载荷语义 |
| --- | --- | --- | --- |
| `OPEN` | 必需 | 禁止 | 发起方的**开场消息**（被动方回 `OPEN` 时为空） |
| `ACCEPT` | 禁止 | 禁止 | 被动方的**欢迎消息** |
| `REJECT` | 禁止 | 允许（接收方校验；发送侧不产出） | 拒绝理由 |
| `CLOSE` | 禁止 | 禁止 | 空 |
| `DATA` | 禁止 | 禁止 | 子流数据字节 |
| `DATAGRAM` | 禁止 | 禁止 | 数据报载荷 |
| `WINDOW_UPDATE` | 必需 | 禁止 | 空 |
| `PULSE` | 必需 | 禁止 | 空 |

### 5.5 字节示例

下面三个帧的字节由实现的编码规则给出（前两个各有往返用例钉住；字段宽度取最小合法值）：

**`DATA` + `FIN`，`local=3`、`remote=0x0102`、载荷 1024 字节**

| 字节 | 含义 |
| --- | --- |
| `15` | 帧首：`0x15`（`FIN` 与 `DATA` 合并） |
| `00 03` | `LocalDock` = 3（`BeU8`） |
| `11 01 02` | `RemoteDock` = 0x0102（`BeU16`） |
| `12 04 00` | `PayloadLen` = 1024（`BeU16`） |

其后紧跟 1024 字节载荷。

**`PULSE`，`local=1`、`remote=2`、`R=0`、`W=4096`**

| 字节 | 含义 |
| --- | --- |
| `08` | 帧首：`PULSE` |
| `00 01` | `LocalDock` = 1 |
| `01 02` | `RemoteDock` = 2 |
| `14 00 00` | `RecvTotal` = 0（`BeU16`；该字段最小合法宽度是 2 字节） |
| `13 10 00` | `RecvWindow` = 4096（`BeU16`） |
| `02 00` | `PayloadLen` = 0 |

**`CLOSE(FIN)`，`local=1`、`remote=2`**

| 字节 | 含义 |
| --- | --- |
| `14` | 帧首：`0x14`（`FIN` 与 `CLOSE` 合并） |
| `00 01` | `LocalDock` = 1 |
| `01 02` | `RemoteDock` = 2 |
| `02 00` | `PayloadLen` = 0 |

## 6. 线上可观察的语义

### 6.1 建流：三步，`OPEN` 双方都发

```text
主动方 A（open_channel_async + accept_async）   被动方 B（income_async + accept_async）
  | ① 本地登记身份 + 暂存开场消息（不发帧）        |  （等 A 的 OPEN；收到后只登记）
  | ② 发 OPEN(开场消息, A 的接收窗口) -----------> |
  |<-- 发 OPEN(空载荷, B 的接收窗口) ------------- |  ② 发 OPEN
  |<-- 发 ACCEPT(欢迎消息) ----------------------- |     再发 ACCEPT
  |    拿到 (Tx, Rx)                              |     拿到 (Tx, Rx)
```

- `OPEN` 一律等到最终裁决（`accept_async`）才发：它要通告的接收窗口取决于调用方
  给出的接收缓冲容量。
- `OPEN` 双方都发，都**必须**携带 `RecvTotal` + `RecvWindow`；被动方那条载荷为空，
  作用是通告自己的窗口。
- `ACCEPT` 只有被动方发，不带窗口字段。
- 在 `accept_async` 之前丢弃句柄：主动方没有任何线上痕迹；被动方补一条 `REJECT`。

### 6.2 窗口流控：`(R, W)` 绝对量快照

每个子流的每个方向各有独立窗口。通告携带两个字段：

- `R`（`RecvTotal`）：通告发出时的**累计已收字节数**；
- `W`（`RecvWindow`）：通告发出时的**剩余接收窗口**。

发送方据此计算可用额度：

```text
可用 = W − (已发 − R)
```

`R` 用来精确扣掉在途数据；只发 `W` 会把在途量重复计入而越权。通告是快照，
因此延迟发送通告不会导致越权。对端在已通告额度之外继续发数据属于协议违例。

`TOTAL_RESET` 变体用于 `R` 增长到接近当前字段宽度上限时重置计数：该帧里的
`R` 是**重置前**的累计量，接收方据此 rebase，之后从 0 重新计数。

### 6.3 保活：只有 `PULSE`

- 某条子流在一段时间内没有**非保活**往来时，本端发一条 `PULSE`：它用
  `RecvTotal` + `RecvWindow` 两个字段携带当前接收窗口，**载荷为空**。
- 收到 `PULSE` 的一方只刷新该子流的存活时钟并更新对端发送窗口，**不立即回复**。
  两个方向各自按自己的保活职责发 `PULSE`，否则两条 `PULSE` 会互相触发成死循环。
- 在 `MaxChannelTimeout` 内一个字节都没收到（数据与 `PULSE` 都没有）→ 只拆该
  子流，不拆连接；拆流时尽力补发 `CLOSE(FIN)` 与 `CLOSE(RESET)`。

### 6.4 关闭：`FIN` 与 `RESET` 是两个正交方向

| 帧 | 发送方声明 | 接收方动作 |
| --- | --- | --- |
| `CLOSE(FIN)` | 我不再发送 | 关掉接收环写端；应用读完已缓存数据即 EOF |
| `CLOSE(RESET)` | 我不再接收 | 停止并放弃本端发送方向；不关接收环写端 |

- `FIN` 只在发送环**排空之后**发出：已经提交的字节是承诺要送达的。
- 收到对端 `RESET` 时允许直接放弃本端尚未上网的字节——对方已声明不看，这是唯一
  允许放弃「已提交字节」的情形。
- 两个方向都协议收尾后，子流身份释放；随后该 dock 对进入
  `MaxChannelWaitClose` 秒的**宽限期**：在途帧静默丢弃，dock 对不得立即复用。

### 6.5 非法帧

接收方在以下情形终止连接（`MuxError` 的协议错误）：

- 未知 / 保留的 `kind`、`field_id`，或字段不接受的宽度；
- 缺少 `LocalDock` / `RemoteDock` / `PayloadLen`；
- 字段重复；
- 窗口字段出现在错误帧上，或只出现一半；`ReasonCode` 出现在非 `REJECT` 帧上；
- `TOTAL_RESET` 出现在 `PULSE` / `WINDOW_UPDATE` 之外；
- dock 取协议保留值（`DATAGRAM` 的 `RemoteDock` 除外）；
- 帧总长超过 `max_packet_size`。

## 7. 用起来

一次连接是「先握手、再建连」两步。传输只需要两条实现了 `abs_buff` 读 / 写半边
的端（自带缓冲），连接不关心它们背后是 socket 还是内存环。

```rust,ignore
// ① 握手：INVITE → ACCEPT → CONFRM，产出协商结果与归还的收发通道。
let delivery = HandshakeAgent::new(tx, rx)
    .invite_async(&BasicOpts::default(), AcceptAllEntries)
    .await?;

// ② 建连接：资源策略 + 握手交付物；运行时值与本地作用域由连接自己取。
let conn = MuxConnection::from_delivery(delivery)?;

// ③ 绑定 dock，向对端监听的 dock 发起子流。
let mut binding = conn.bind_async(Dock::new(0x2001)).await?;
let invitation: &[u8] = b"Hi, SMUX!";
let mut ch = binding.open_channel_async(Dock::new(1), invitation).await?;
let (mut tx, _rx) = ch.accept_async_default().await?;
tx.write_all(b"hello").await?;
```

可运行的完整两端版本见
[`examples/active_passive.rs`](examples/active_passive.rs)：

```bash
cargo run --example active_passive      # 主动端 / 被动端通过真实 UNIX socket 对话
cargo test --test inmem_mux             # 内存环直连：握手 → 建流 → 收发 → 半关闭
cargo test --test smoke_compio small_socket   # 真实 UNIX socket 冒烟
```

后端由 `abs_art-facade` 的 feature 选定（缺省 compio）；测试用
`--no-default-features --features test-tokio-runtime` 换 tokio。完整验收：

```bash
just test        # 全部装配（缺省 / tokio / smol）的测试（在 smux_v1/ 下）
```

## 8. FAQ

### Q：QUIC 已经有流了，为什么还要这一层？

QUIC 在传输层提供多条流，但应用拿到的通常只是「在连接上开一条流」，没有
应用级的端口寻址；有些基于 QUIC 的连接封装不把「对端监听」暴露给应用。
smux 的 dock 是应用层的服务地址，两端都能 bind / listen，而且 smux 可以跑
在 QUIC stream 之上。只需要 QUIC 原生流时，直接用 QUIC 更简单。

### Q：这和 HTTP/2 的多路复用有什么不同？

HTTP/2 的流是 HTTP 消息（请求 / 响应）的载体，带头部压缩、优先级与流状态机，
客户端不能在自己的连接上监听。smux 的流是裸字节流：不规定消息语义，两端
对称，也不需要 HTTP 的帧与头部编码。

### Q：流级背压是怎么实现的？

每条子流有独立的接收窗口。接收方用 `RecvTotal` + `RecvWindow` 通告「累计已收
`R`」与「剩余窗口 `W`」，发送方按 `可用 = W − (已发 − R)` 在额度内切帧；额度
用尽只阻塞这条子流。控制帧（窗口更新、关闭等）在复用循环里优先于数据帧搬运，
因此窗口通告不会被数据积压堵住。

### Q：跑在 TCP 上不会队头阻塞吗？

应用层能避免「慢流占满接收缓冲」：每流窗口 + 独立接收环，慢流只阻塞自己。
但同一条 TCP 上的字节仍按序，丢包重传会阻塞所有子流——这是 **TCP 层**队头
阻塞，smux 不解决。要消除它，需要 QUIC / SCTP 这类支持「流间独立有序」的
传输；smux 可以跑在 QUIC stream 上，但多层复用的收益要自行权衡。

### Q：Dock 和 stream id 有什么区别？直接静态映射不行吗？

stream id 标识一条**已经建立**的流；dock 是「约定见面的端口」，是**服务地址**：
一端 bind 后可以监听任意对端的建流请求，同一个 dock 可以服务多条子流（受
`max_dock_chan_count` 限制）。因此不需要预先分配全局流 ID，也不需要知道对端
会开多少条流。子流身份是 `(local_dock, remote_dock)` 对，见 §2。

### Q：两端对称，是不是就不需要 server 了？

复用层没有 client / server 角色：两端都能 bind、listen、open。底层连接仍要
有一方 `connect`、一方 `accept`（TCP / UDS 层面），但那只是「谁先建立这条
字节流」，不影响复用层的对称性。

### Q：子流和 dock 频繁建立 / 拆除，会不会有顺序问题？

子流关闭后，它的 dock 对不会立即消失，而是在 `MaxChannelWaitClose` 秒内保持
宽限期：期间到达的在途帧被静默丢弃，同一 dock 对不可复用；空闲子流则由
`MaxChannelTimeout` 判定并拆流。宽限期只吸收「对端尚未收到 `CLOSE`」的竞态，
不是 TCP 的 TIME_WAIT（同一条连接内没有重排 / 重传）。

### Q：它和 chmux / yamux 这些库是什么关系？

见 §9。最接近的是 remoc 的 `chmux`：同样对称、有端口、每流流控；但 chmux
的抽象是 `Sink + Stream`，位于 remoc RPC 栈的底层，而 smux_core
直接吃字节流半边，只做流，把 RPC 留给上层。

## 9. 相关项目

同样是「一条连接上多路复用」的层。按与 smux_core 的关系排列：

| 项目 | 语言 / 传输 | 定位 | 与 smux_core 的关系 |
| --- | --- | --- | --- |
| [xtaci/smux](https://github.com/xtaci/smux) | Go，TCP / KCP | 8 字节头，client / server，`SYN`/`FIN`/`PSH`/`NOP` | 同名但线格式不同，不能互通（见 §1.3） |
| [yamux](https://github.com/hashicorp/yamux) | Go，TCP / UDS | SPDY 风格，client / server，每流窗口 | 同为字节流复用层；无 dock / 两端监听语义 |
| [muxado](https://github.com/inconshreveable/muxado) | Go，任意 `net.Conn` | 流复用 + `net.Listener` 适配 | 同为字节流复用层；协议未文档化 |
| [async-smux](https://github.com/black-binary/async-smux) | Rust / Tokio | xtaci/smux v1 的 Rust 实现 | 线格式跟随 xtaci，不是本 crate |
| [remoc::chmux](https://docs.rs/remoc/latest/remoc/chmux/) | Rust / Tokio，`Sink + Stream` | 低层通道复用；双方可开 / accept 端口，credit 流控；上层是 [remoc](https://remoc.rs/) 的 RPC 与远程通道 | 最接近：对称 + 端口 + 每流流控；抽象是 `Sink + Stream` 而非字节流半边 |
| [iroh](https://iroh.computer) | Rust，QUIC | P2P 连接、打洞与 QUIC 流 | 提供连接与流；应用级监听 / 端口寻址不在其职责内 |

### 与 `remoc::chmux` 的对照

`chmux` 是 [remoc](https://remoc.rs/) 的低层通道复用器，和 smux_core 的目标最接近：

| 维度 | `remoc::chmux` | smux_core |
| --- | --- | --- |
| 传输抽象 | `Sink + Stream`（二进制通道） | 字节流两条半边（`abs_buff`） |
| 端点身份 | port 号 + client / listener | `(local_dock, remote_dock)` 对 |
| 流控 | credit-based，逐 port | `(R, W)` 绝对量窗口通告 |
| 关闭 | `Sender` / `Receiver` 的关闭语义 | `CLOSE(FIN)` / `CLOSE(RESET)` 两个方向 |
| 建连协商 | `PROTOCOL_VERSION` + `Cfg` | 4 帧握手 + 5 项参数 |
| 上层 | remoc 的 `rch`（远程通道）与 `rtc`（RPC） | 只做流，RPC 留给上层 |
| 运行时 | Tokio | 后端可换（tokio / compio / smol），核心 `no_std` |

两者都允许「子流上再开子流」：chmux 的 port 可以承载新的端口请求，smux 的子流
本身也是字节流，可以在上面再建一条 smux 连接。若你已经在 Tokio 生态、需要现成的
RPC 与远程通道，remoc 是更完整的方案；若只需要一条薄的多路复用层、要自定义 IO 与
运行时，smux_core 更合适。

## 10. 文档

- [`src/handshake/mod.rs`](src/handshake/mod.rs)：握手协议规范正文（逐条约束、
  状态机、错误分类）；
- [`src/connection/frame_.rs`](src/connection/frame_.rs)：复用帧字段与编码规则；
- [`src/connection/frame_parser_.rs`](src/connection/frame_parser_.rs)：逐字节
  帧头解析状态机与字段组合校验；
- [`src/connection/mod.rs`](src/connection/mod.rs)：连接层的模块地图；
- [`dev-notes/`](../dev-notes/README.md)：决策与踩坑记录（不是规范）。
