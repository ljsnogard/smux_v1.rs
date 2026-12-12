//! [`DockBinding`]：实现 `abs_smux::conn::TrDockBinding` 的会话对象。
//!
//! 一个 binding 固定一个 `local_dock`，并把它派生成 listener（监听入向）或
//! 主动建流（`open_channel_async`）。
//!
//! # dock 对即身份
//!
//! 子流的身份是 `(local_dock, remote_dock)` 有序对，**协议里没有 channel id**：
//!
//! - 发起方为每条并发子流分配互不相同的 `local_dock`（类似 TCP 临时端口），
//!   `remote_dock` 填对端监听的 dock；
//! - 响应方在自己的 `local_dock` 上监听，用请求帧里的 `remote_dock` 区分「这是
//!   哪一条子流」。
//!
//! 由此得到两条硬性约束：同一 dock 对同一时刻至多一条活动子流（重复建流报
//! [`BindingError::Duplicate`]）；`max_dock_chan_count` 限制单个 `local_dock` 上
//! 的并发子流数，`max_channel_count` 限制整条连接。
//!
//! # 绑定层的独占
//!
//! 一个 `local_dock` 在任意时刻至多被**一个** `DockBinding` 占用：对已绑定的
//! dock 再次绑定报 [`BindingError::DockInUse`]，丢弃 binding 即解绑。这是子流层
//! 唯一性检查（`Duplicate`）发现不了的那一档——同一个 dock 上两个独立 binding
//! 各自向不同 `remote_dock` 建流时，子流层看到的键并不冲突。
//!
//! `bind_async(Dock::unspecified())` 不是参数错误，而是「由连接挑一个空闲 dock」：
//! 候选范围从 1024 起，选中与占住在注册表的写锁内一次完成，调用方用
//! `local_dock()` 读回实际绑定的值。`wildcard` 不作为本端身份，报
//! [`BindingError::ReservedDock`]。
//!
//! # 与 telegraph / listener 的关系
//!
//! 三类身份在统一身份表里的键不同（见 `mux_connection::registry_`）：channel 是
//! `(local, 具体值)`，telegraph 是 `(local, unspecified)`，listener 是
//! `(local, wildcard)`。因此 channel 与 listener 可以共存于同一 `local_dock`；
//! channel 与 telegraph **不得**共用同一个 `local_dock`（报
//! [`BindingError::DockInUse`]）。
//!
//! # 建流的两步
//!
//! `open_channel_async` **只做本地登记与开场消息暂存，不发帧**；`OPEN` 要等到
//! [`ChannelHandle`](crate::connection::ChannelHandle) 的 `accept_async` 才发，
//! 因为它要通告的接收窗口取决于调用方在裁决时给出的接收缓冲容量。完整序列见
//! [`crate::connection::channel_handle`]。数据报端点不建流，见
//! [`crate::connection::telegraph`]。

mod binding_;

pub use binding_::{
    BindingError, DockBinding,
};
