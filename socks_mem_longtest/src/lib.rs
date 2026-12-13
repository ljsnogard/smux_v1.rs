//! `socks_demo` 业务逻辑的**长跑内存测试** crate。
//!
//! # 它做什么
//!
//! 两个 peer 进程在真实 TCP 上反复「建连 → 建流 → 双向搬运 → 拆流 → drop 连接 →
//! 驱动本地队列到静止」，每轮结束记录一次 `/proc` + glibc 内存快照；编排器
//! [`soak_runner`](crate) 按 warmup 之后的斜率 / 增长 / HWM 做判据。
//!
//! - 业务逻辑（握手、载荷、digest、telegraph、`run_phase`）**直接复用**
//!   `smux_v1_sock_demo`，本 crate 不重写协议；
//! - 判据在 [`analyze`]；内存读取在 [`mem`]；轮次规则与事件行在 [`soak`]。
//!
//! # 为什么不是 `alloc_count`
//!
//! `alloc_count` 数的是注入分配次数 / 尺寸，回答「分配形状对不对」；本 crate 回答
//! 「长时间跑之后进程实际占多少、有没有随轮次增长」。两者互补，不能互相替代。
//!
//! # 运行时
//!
//! 三个运行时 feature 互斥（`rt-tokio` / `rt-compio` / `rt-smol`），与 demo 一致；
//! 缺省 compio。peer 二进制各按 feature 编译，编排器不绑定运行时。

#![deny(unsafe_op_in_unsafe_fn)]
#![cfg_attr(test, feature(allocator_ext))]

mod analyze;
mod cli;
mod mem;
mod soak;

#[cfg(test)]
mod probe_bump;
#[cfg(test)]
mod probe_mm;

#[cfg(feature = "rt-compio")]
pub mod rt_compio;
#[cfg(feature = "rt-smol")]
pub mod rt_smol;
#[cfg(feature = "rt-tokio")]
pub mod rt_tokio;

pub use analyze::{Analysis, AnalysisCfg, SeriesPoint, analyze};
pub use cli::{Parsed, SoakOpts, parse_env_args};
pub use mem::MemSnap;
pub use soak::{dials_this_round_, params_of_, print_final_, print_mem_line_};
