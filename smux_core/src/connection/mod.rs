//! # smux 连接的模块地图
//!
//! 本模块是复用阶段的根：在 [`crate::handshake`] 的交付物（协商结果 + 一对自带
//! 缓冲的 `Tx` / `Rx`）之上，把一条可靠、有序的字节流切成多条子流，并实现
//! `abs_smux` 的 trait。握手规范见 [`crate::handshake`]，帧的线格式见 `frame_`。
//!
//! ## 四个本地循环
//!
//! 连接经本地作用域 `spawn_local` 投递四个任务，每个任务只负责一类工作：
//!
//! | 循环 | 驱动什么 | 代码 |
//! | --- | --- | --- |
//! | 解复用 | `C::ConnRx` → 各子流接收环：解析帧头、派发载荷、更新对端窗口 | `session_::demux_` |
//! | 复用 | 各子流发送环 → `C::ConnTx`：按窗口成帧、搬运控制帧与数据报 | `session_::mux_` |
//! | 控制面 | 身份表的唯一写者：处理 bind / listen / reserve / accept / reject，组控制帧，执行计时决策 | `main_loop` |
//! | 计时 | 只算下一次期限并注入 `HINT_MAIN_TIMER`，不搬字节 | `timer_` |
//!
//! 四个循环都**不持有**连接核心，只持有一份循环共享量（注册表句柄 + 时钟 +
//! 单帧上限 + 指标 sink）。于是最后一个应用面对象被丢弃 ⇒ 核心析构 ⇒ 取消令牌
//! 触发 ⇒ 四个循环在下一个 await 点退出（详见 `mux_connection::core_`）。
//!
//! ## 模块分组
//!
//! ### 对外对象与建连
//!
//! 每个公开对象实现一族 `abs_smux` trait，并各自持有一份 [`MuxConnection`] 的
//! 智能指针克隆，而不是借用上层对象。
//!
//! | 模块 | 内容 | 对应 trait |
//! | --- | --- | --- |
//! | `mux_connection` | [`MuxConnection`]：连接根对象、`bind_async`、建连 | `TrConnection` |
//! | `mux_connection::conn_` | 公开连接对象的薄封装与两个构造入口 | — |
//! | `mux_connection::core_` | `MuxCore`：连接共享状态、取消令牌、析构收尾 | —（内部） |
//! | `mux_connection::registry_` | 统一身份表、配额、宽限期、关闭状态、计时扫描 | —（内部） |
//! | `connect_` | `MuxConnection::from_delivery`：默认配置的省事入口 | — |
//! | `dock_binding` | [`DockBinding`]：一个 dock 上的会话，listen / open_channel / open_telegraph | `TrDockBinding` |
//! | `channel_listener` | [`ChannelListener`]：某 dock 上的 `income_async` | `TrChannelListener` |
//! | `channel_handle` | [`ChannelHandle`]：入向待决句柄，`accept_async` / `reject_async` | `TrChannelHandle` |
//! | `channel_half` | [`ChannelTx`] / [`ChannelRx`]：子流的两个应用侧半部 | `TrChannelTx` / `TrChannelRx` / `TrChannelHalf` |
//! | `telegraph` | [`Telegraph`] / [`Sender`] / [`Receiver`] / [`RecvDatagram`] | `TrTelegraph` 等 |
//! | `config_` | [`TrConnCfg`]、内建配置、分配器配置 | —（本 crate 自有） |
//!
//! ### 数据面
//!
//! | 模块 | 内容 |
//! | --- | --- |
//! | `session_` | 解复用 / 复用两个循环，以及它们共用的本地表与成帧原语 |
//! | `session_::demux_` / `demux_read_` | 解复用循环与读路径（窗口复核、重扫、环写入） |
//! | `session_::mux_` / `mux_data_` / `mux_tg_` | 复用循环、数据帧成帧、数据报发送 |
//! | `session_::frame_io_` | 环状态探测、分块写传输、`Attach` 的搬入 |
//! | `session_::local_table_` | 两个循环各自的本地表（`BTreeMap` + 分配器） |
//! | `session_::shared_` / `util_` | 循环共享量 / 失败投影 |
//! | `ring_` | 子流收发环的类型别名与建环入口 |
//!
//! ### 控制面
//!
//! | 模块 | 内容 |
//! | --- | --- |
//! | `main_loop` | 控制面单写者：请求处理、控制帧组帧、计时决策 |
//! | `control_state_` | 定容请求队列与 `HINT_MAIN_*` 合并提示位 |
//! | `signal_` | 环半部的 `Attach` inbox、`HINT_W_*` / `HINT_R_*` 提示位、`ControlFrame_` |
//! | `pending_msg_` | 建流期 message ring（`OPEN` 消息 / welcome / reason） |
//! | `public_channel_` | 公共报文子流的 chunked 读写（`[u16 长度][完整帧]`） |
//! | `tcs_` | 请求完成源：一次控制面请求的异步答复 |
//!
//! ### 计时
//!
//! | 模块 | 内容 |
//! | --- | --- |
//! | `timer_` | 计时循环：只投递「到期」这一个事实；保活与超时决策在 `main_loop` |
//!
//! ### 基础设施
//!
//! | 模块 | 内容 |
//! | --- | --- |
//! | `frame_` | 复用帧的字段、标志与编码（sans-IO） |
//! | `frame_parser_` | 帧头的逐字节解析状态机与字段组合校验 |
//! | `protocol_` | `Dock` / `FrameKind` / `MuxError` / `ConnCloseReason` 等公共类型 |
//! | `owner_` | 每条身份的共享节点、状态字与窗口记账 |
//! | `sync_` | 取消令牌、零分配通知槽、协作式锁的异步获取 |
//! | `slot_` | 合并提示位与请求入队错误 |
//! | `arena_` | 连接级 bump arena（`Tcs_` 的载体） |
//! | `chan_cfg_` | 会话内 `mpmc_chan` 的分配调教 |
//! | `dock_index_` / `tree_config_` | 索引树类型别名 / 单 chunk 配置 |
//! | `util_` | 控制面小工具（读满切片等） |
//!
//! ### 测试
//!
//! | 模块 | 内容 |
//! | --- | --- |
//! | `test_support_` | 无循环连接、空作用域、测试策略（`#[cfg(test)]`） |
//! | `loop_probe_` | 循环活动探针（`test-loop-probe` feature） |
//!
//! ## 跨模块的三条纪律
//!
//! - **需求怎么送到循环**：高频路径用「状态位 + 合并提示」（`owner_` 的状态字、
//!   `signal_` / `control_state_` 的提示位）；低频控制面请求走请求队列 + `Tcs_`。
//!   共享状态的**修改**一律串行化，但「怎么送达」逐条选择，不存在统一的抢锁规矩。
//! - **收尾**：核心 `Drop` 触发取消令牌，循环在每个 park 点都挂着它；spawn 后
//!   立即 `detach`，不依赖各后端对「drop 句柄」的语义。
//! - **错误**：控制面统一 [`MuxError`]；「对端主动关闭」「传输中断」「空闲超时」
//!   是三个不同变体，不得混用。数据面错误直接用 `buffex` 的
//!   `ConsumerError` / `ProducerError`，它们自带标签。
//!
//! 公开导出路径见本文件末尾的 `pub use`。

mod arena_;
mod chan_cfg_;
mod channel_handle;
mod channel_half;
mod channel_listener;
mod config_;
mod connect_;
mod control_state_;
mod dock_binding;
mod dock_index_;
mod frame_;
mod frame_parser_;
mod main_loop;
mod mux_connection;
mod owner_;
mod pending_msg_;
mod public_channel_;
pub(crate) mod ring_;
mod session_;
mod signal_;
mod slot_;
mod sync_;
mod tcs_;
mod telegraph;
mod timer_;
mod tree_config_;
#[cfg(test)]
mod test_support_;

/// 循环活动探针（`test-loop-probe` feature）：诊断挂起类问题用，见模块文档。
#[cfg(feature = "test-loop-probe")]
pub mod loop_probe_;

mod util_;

pub use channel_handle::{ChannelHandle, HandleError};
pub use channel_half::{ChannelRx, ChannelTx};
pub use channel_listener::{ChannelListener, ListenerError};
pub use config_::{
    SingleConnAllocCfg, CurrentConnCfg, DefaultConnCfg, K_TRANSPORT_RING_CAPACITY, TrConnAllocCfg,
    TrSlotAlloc,
    TrConnCfg, TrMuxAllocConfig,
};
pub use dock_binding::{BindingError, DockBinding};
pub use crate::protocol_::{Dock, FrameKind, MuxError};
pub use frame_::{FieldId, FrameHeader, flags};
pub use mux_connection::{BindError, MuxConnection};
pub use ring_::{
    BufferedChannel, BufferedRx, BufferedTx, MuxChanBuff_, MuxChanBuffOwnedBy, RingBuildErr,
    new_buffered_channel, new_buffered_channel_with,
};
pub use telegraph::{DemandErr, Receiver, RecvDatagram, Sender, Telegraph, TelegraphError};


pub(crate) use chan_cfg_::MpmcChanCfg_;

/// 连接配置对应的分配器配置类型。
pub(crate) type ConnAllocCfg_<C> = <C as TrConnCfg>::AllocCfg<'static>;

/// 连接内部结构（注册表 / 索引 / 事件通道）的分配器投影。
pub(crate) type ConnAlloc_<C> =
    <<C as TrConnCfg>::AllocCfg<'static> as TrMuxAllocConfig>::RegistryAlloc;

/// 身份节点（`ChannelOwner_` / `TgOwner_` / `LsnOwner_` 里的 `Shared` 节点，以及
/// `DockCtx_` 的 `unbind_requested_` 标志）的分配器投影。
pub(crate) type ConnChanOwnerAlloc_<C> =
    <ConnAllocCfg_<C> as TrMuxAllocConfig>::ChanOwnerAlloc;

/// 连接核心 / 共享量 / 取消令牌的分配器投影（issue #4 的连接级静态槽位）。
pub(crate) type ConnStaticAlloc_<C> = <ConnAllocCfg_<C> as TrConnAllocCfg>::ConnStaticAlloc;

/// **待删除**：连接核心 / 共享量 / 取消令牌的旧分配器投影。
pub(crate) type ConnCoreAlloc_<C> = <ConnAllocCfg_<C> as TrConnAllocCfg>::ConnCoreAlloc;

/// **待删除**：公共报文子流的旧分配器投影。
pub(crate) type ConnPublicAlloc_<C> = <ConnAllocCfg_<C> as TrConnAllocCfg>::PublicAlloc;
pub(crate) use control_state_::{
    ControlState_, HINT_MAIN_RELEASE, HINT_MAIN_RESET, HINT_MAIN_RETIRED, HINT_MAIN_TIMER,
    HINT_MAIN_TX_DRAINED, HINT_MAIN_WINDOW_DIRTY,
};
pub(crate) use arena_::{ConnArena_, TcsOf_, new_arena_};
#[cfg(test)]
pub(crate) use arena_::{new_test_arena_, new_test_conn_static_};
pub(crate) use main_loop::{EstablishRole_, MainLoopErr_, MainLoopReply_, MainLoopRequest_, TcsReply_, main_loop_async_};
pub(crate) use tcs_::{TcsAbandonGuard_, Tcs_};
pub(crate) use mux_connection::{ReadOutgoingErr_, ReserveErr_};
pub(crate) use slot_::PushErr_;
