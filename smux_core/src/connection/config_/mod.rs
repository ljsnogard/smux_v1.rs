//! 复用连接的资源策略 [`TrConnCfg`]。
//!
//! 上游 [`abs_smux::conf::TrMuxConfig`] 的数据元素类型是自由参数 `T`（本 crate 固定为
//! `u8`），另只有 `Dock` 关联类型；本 trait 补上
//! 连接内部还需要、但上游不关心的几样东西：内部结构使用的分配器、流控策略、两条传输
//! 半边，以及运行时值。公开类型因此只需要 `MuxConnection<C>` 一个参数。
//!
//! **没有连接级帧暂存缓冲**：握手的交付物（`Tx` / `Rx`）本身就自带缓冲，连接的内侧
//! 两个循环直接驱动它们，因此不再需要调用方另交两块缓冲、也不再有一次搬运
//! （见 `session_` 模块文档）。传输半边因此必须**自己带缓冲**
//! ——这也正是 [`TrConnCfg::ConnTx`] / [`TrConnCfg::ConnRx`] 要求
//! `TrProducerState` / `TrConsumerState` 的原因：内侧循环要能非阻塞地问出
//! 「有多少可读 / 可写、对端是否已经封口」。
//!
//! # 缓冲从哪来
//!
//! 子流环的缓冲仍由**调用方当场交出**（经 `accept_async` 的 `prepare`），类型是任意
//! `TrUnique` 的智能指针。连接把它吸收成 `ring_` 模块里的类型无关句柄，内部签名里
//! 看不到具体指针类型；分配次数与容量都由调用方决定，连接只校验容量是否可用。

//!
//! # 文件划分
//!
//! - `alloc_`：`TrMuxAllocConfig` / `TrConnAllocCfg` 与内建 `SingleConnAllocCfg`；
//! - `conn_`：`TrConnCfg`、`DefaultConnCfg` / `CurrentConnCfg` 与传输环容量常量。

mod alloc_;
mod conn_;

pub use alloc_::{SingleConnAllocCfg, TrConnAllocCfg, TrMuxAllocConfig, TrSlotAlloc};
pub use conn_::{
    CurrentConnCfg, DefaultConnCfg, K_TRANSPORT_RING_CAPACITY,
    TrConnCfg,
};
