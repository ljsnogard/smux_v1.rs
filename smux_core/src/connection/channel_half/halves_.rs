//! 子流的两个应用侧半部：[`ChannelTx`] / [`ChannelRx`]。
//!
//! 对应 `abs_smux` 的 `TrChannelTx` / `TrChannelRx` / `TrChannelHalf`；数据面则
//! 直接实现 `abs_buff` 的 `TrBuffTryWrite` / `TrBuffWrite` / `TrBuffRead`，发送半边
//! 另外实现 `TrBuffFlush`（冲 / 封口的可等待形态）。收尾的完成点与唤醒来源见
//! `crate::connection` 模块文档 §7 与 `owner_::ChannelState_`。
//!
//! # 关闭态：直接读环的两个端
//!
//! `TrChannelHalf::is_tx_closed` / `is_rx_closed` 不额外维护标志位，而是读
//! `buffex::ring` 环本身的**两端关闭态**（半部经 `ring_state()` 取
//! `is_producer_closed` / `is_consumer_closed`）：
//!
//! - 发送环的应用端是 [`ChannelTx`]（生产端），另一端由中心循环的写路径持有；
//!   接收环的会话端是生产端，应用端是 [`ChannelRx`]（消费端）；
//! - `ChannelTx::is_tx_closed()` 因此是「应用端已关闭发送环的生产端」——丢弃
//!   [`ChannelTx`] 即置位；`ChannelTx::is_rx_closed()` 是「中心循环已关闭发送环的
//!   消费端」，即连接已经拆掉这条子流；
//! - 接收方向对称：`ChannelRx::is_tx_closed()` 表示会话（生产端）已关闭接收环，
//!   即对端不再发送（EOF）；`ChannelRx::is_rx_closed()` 表示应用端（消费端）已关闭。
//!
//! 好处是**关闭态不需要再引入一份共享状态**：环本身就是两个端共享的那点状态。
//!
//! # 为什么没有内层包装类型
//!
//! 早先的实现在 [`ChannelTx`] 之内还套了一层 `TxRing_` / `RxRing_`，并把
//! `Drop` 与 `TrChannelHalf` 落在内层上。那一层存在的唯一理由是 E0366：Rust
//! 不允许为泛型结构体的**某个具体实例化**单独实现 `Drop`，而当时 `ChannelTx<H>`
//! 对「环半部类型」泛型，`Drop` 只能落到 `ChannelTx<TxRing_<..>>` 上。
//!
//! 现在两个半部直接以 `<C>` 参数化（环半部类型由 `C` 决定，是**唯一**
//! 的），E0366 不再适用，因此内层包装被删除：两个半部**各自就是那个具名、可写进
//! 结构体字段的具体类型**（旧模型下内层包装未导出，下游根本写不出已建立 channel
//! 的类型，见 `dev-notes` §16.2 F5）。

mod rx_;
mod tx_;

#[cfg(test)]
mod tests_;

pub use rx_::ChannelRx;
pub(crate) use tx_::ChannelTxInit_;
pub use tx_::ChannelTx;
