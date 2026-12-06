//! 协议公共类型：**不依赖任何上层模块**。
//!
//! 这里放 `connection` 与 `metrics` 都要用的基础类型：[`Dock`]（身份）与
//! [`FrameKind`]（帧种类）。它们原先定义在 `connection` 里，导致 `metrics`
//! （指标 sink 的签名要用这些类型）反向依赖 `connection`，而 `connection` 又依赖
//! `metrics`（sink trait / 连接关闭原因），形成模块环（rustqual 的
//! `Coupling: CYCLE connection -> metrics`）。
//!
//! 类型下沉后依赖方向是 `connection -> protocol_`、`metrics -> protocol_`，
//! `metrics` 不再反向依赖 `connection`——**模块环消失**。本模块是 crate 私有实现
//! 细节；对外公开路径不变：`connection` 仍 `pub use` [`Dock`] / [`FrameKind`] /
//! [`MuxError`]，`metrics` 仍 `pub use` [`ConnCloseReason`]。
//!
//! 本模块只允许依赖更底层的 `abs_smux` / `flow_ctrl`，不得反向依赖 `connection`
//! 或 `metrics`——那正是这个模块存在的理由。
//!
//! # 错误类型的写法约定
//!
//! 全 crate 的错误类型一律 `#[derive(thiserror::Error)]`，不再手写 `Display` /
//! `Error` / `From` 模板代码。三点约定：
//!
//! - **一律写全 `thiserror::Error`**，不额外 `use thiserror::Error`：本 crate 多处
//!   直接用 `core::error::Error` 作约束，短名 `Error` 会与它混淆；
//! - 包裹内层错误用 `#[error("{0}")] + #[from]`，**不用** `#[error(transparent)]`：
//!   后者的 `source()` 会穿透到内层自己的 `source`，而这里要的是「外层错误的
//!   source 就是内层」（`?` 直通、`downcast_ref::<MuxError>()` 可用）；
//! - 一个变体要按字段取值给不同文案时，把「取值 → 词」写成小函数放进 `#[error]`
//!   的参数（见 [`MuxError::Transport`] 与 `transport_direction_`）。

use crate::flow_ctrl::FlowCtrlError;

/// `kind` 在帧首字节中的掩码（低 4 位）。
pub const K_KIND_MASK: u8 = 0x0F;

/// 复用帧的种类，即帧首字节低 4 位的取值。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum FrameKind {
    /// 发起方请求建立子流，载荷为随帧附带的「开场消息」。
    ///
    /// **双方都会发送 `OPEN`**：主动方发出的 `OPEN` 带自己的开场消息；被动方收到后
    /// 也回一条 `OPEN`（载荷为空）以通告自己的接收窗口。两条 `OPEN` 都必需携带发送
    /// 方的接收窗口，这样两侧才能用**同一个状态机**处理建流（见
    /// [`crate::connection`] 模块文档 §4.2）。
    Open = 0x01,

    /// 被动方在回完 `OPEN` 之后发送，载荷为欢迎信息。
    ///
    /// 只有被动方发送 `ACCEPT`；接收窗口已经由它自己的那条 `OPEN` 通告过，因此本帧
    /// 不再需要窗口字段。
    Accept = 0x02,

    /// 任一方拒绝建立子流，载荷可携带理由。
    Reject = 0x03,

    /// 关闭某个方向（配合 `flags` 的 `FIN` / `RESET`）。
    Close = 0x04,

    /// 子流数据。
    Data = 0x05,

    /// 数据报（telegraph）载荷，无需建流。
    Datagram = 0x06,

    /// 接收窗口更新。
    WindowUpdate = 0x07,

    /// 保活 / 接收窗口通告（子流作用域）。
    ///
    /// 该子流闲置接近 `max_channel_timeout` 时由本方发出，载荷为发送方**当前接收
    /// 窗口**。收到的一方**只**借它刷新对端窗口与该子流的活跃时间，**不立即回**
    /// ——两个方向各自按自己的空闲计时发 `PULSE`，否则两条 `PULSE` 会互相触发成
    /// 死循环。这也正是只用一种帧（而不是 `PING` / `PONG` 两种）的原因：没有
    /// 「请求 / 应答」之分，双方的处理栈完全同一份。
    Pulse = 0x08,
}

impl TryFrom<u8> for FrameKind {
    type Error = u8;

    fn try_from(value: u8) -> Result<Self, Self::Error> {
        // 只取低 4 位：高 4 位是 `flags`，由调用方按 [`K_FLAGS_MASK`] 单独取出。
        match value & K_KIND_MASK {
            0x01 => Result::Ok(FrameKind::Open),
            0x02 => Result::Ok(FrameKind::Accept),
            0x03 => Result::Ok(FrameKind::Reject),
            0x04 => Result::Ok(FrameKind::Close),
            0x05 => Result::Ok(FrameKind::Data),
            0x06 => Result::Ok(FrameKind::Datagram),
            0x07 => Result::Ok(FrameKind::WindowUpdate),
            0x08 => Result::Ok(FrameKind::Pulse),
            other => Result::Err(other),
        }
    }
}

impl From<FrameKind> for u8 {
    fn from(value: FrameKind) -> Self {
        value as u8
    }
}

/// smux v1 使用的 dock 类型。
///
/// 见 [`crate::connection`] 模块文档 §4。`unspecified()` 为 0，`wildcard()` 为
/// `u32::MAX`；线格式按 1 / 2 / 4 字节自适应宽度编码。
pub type Dock = abs_smux::dock::Dock<u32>;

/// **连接**关闭的原因。
///
/// 与 [`MuxError`] 的三种「断开」对应，但分类口径不同：这里问的是「连接为什么结束」，
/// 而不是「某次操作返回了什么错误」。`mod.rs` 模块文档 §8 强调过这三种断开不可混用。
///
/// # Examples
///
/// ```
/// use smux_core::metrics::ConnCloseReason;
///
/// let reason = ConnCloseReason::Transport;
/// assert_eq!(reason, ConnCloseReason::Transport);
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ConnCloseReason {
    /// 正常收尾：最后一个应用面句柄被丢弃，核心析构并触发三个循环退出。
    ///
    /// 「被取消令牌终止的收尾」也归入这一类：那条路径**不**在注册表上留下失败标志，
    /// 语义上就是正常关闭（见 `session_::fail_mux_loop_` 的文档）。
    Local,

    /// **对端**主动关闭（收到对端 `CLOSE`，或对端读端正常收尾）。
    PeerClosed,

    /// 传输层读 / 写错误导致的中断。
    Transport,

    /// **协议错误**（非法帧、状态机错误、流控违例等）导致连接终止。
    ProtocolError,
}

/// 复用连接与子流操作失败的统一类型。
///
/// 它只承载**跨模块可共享**的失败语义：传输读 / 写错误在帧层与循环里已经按方向
/// 投影为 [`MuxError::Transport`]，因此本类型不需要携带传输错误载荷，可以安全地
/// 存进共享注册表、在 API 面与循环之间复制。
///
/// 各 API 面的错误类型把它包在 `Mux(..)` 里，例如
/// [`HandleError::Mux`](crate::connection::HandleError::Mux)。
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum MuxError {
    /// 连接因底层传输错误而中断，无法继续收发。
    ///
    /// `write` 指出是哪一半先出的错：`true` = 写方向，`false` = 读方向。
    #[error("复用连接{}因传输错误中断", transport_direction_(*write))]
    Transport {
        /// `true` = 写方向，`false` = 读方向。
        write: bool,
    },

    /// 操作被取消令牌终止。
    #[error("复用操作被取消")]
    Cancelled,

    /// **对端主动**关闭了连接或该子流（收到 `CLOSE` / `FIN`，或对端读端正常收尾）。
    #[error("对端已主动关闭连接或子流")]
    PeerClosed,

    /// 目标子流已被关闭（本端关闭或已拆流）。
    #[error("子流已关闭")]
    Closed,

    /// 子流超时：`max_channel_timeout` 内既无数据往来、也无保活应答。
    ///
    /// 它覆盖**两个阶段**，判据都是同一根存活时钟（连接内毫秒）：
    ///
    /// - **建流尚未裁决**：对端还没回 `ACCEPT` / `REJECT`（本端是发起方），或本端还没
    ///   裁决对端已经发出的 `OPEN`（本端是响应方）。此时连接会代替调用方**向对端回
    ///   `REJECT`** 并把原因留下：正在等待的 `accept_async` 直接得到本错误，而已经拿到
    ///   句柄、还没裁决的一侧之后调 `accept_async` / `reject_async` 也同样得到它；
    /// - **已建立子流**：空闲超时拆流（`CLOSE(FIN)` + `CLOSE(RESET)`），应用侧两个半部
    ///   经 `abort_reason()` 读到本错误。
    #[error("子流超时：保活无应答或建流未裁决")]
    IdleTimeout,

    /// 该 dock 是保留取值，不能作为子流 dock。
    #[error("wildcard / unspecified dock 不能作为子流 dock")]
    ReservedDock,

    /// 帧结构非法：缺少必需字段、字段重复、字段顺序与种类不符等。
    #[error("复用帧结构非法")]
    MalformedFrame,

    /// 未知 / 保留的字段标识，或字段宽度对该字段非法。
    #[error("复用帧包含未知或非法的字段")]
    UnsupportedField,

    /// 帧总长超过协商出的 `max_packet_size`。
    #[error("复用帧超过协商的最大报文长度")]
    FrameTooLarge,

    /// 流控失败（窗口违例或计数溢出）。
    #[error("流控失败")]
    FlowCtrl(FlowCtrlError),

    /// **连接级失败牵连**：连接已经不可用，在册子流随之终结。
    ///
    /// 载荷只带**类别**（[`ConnCloseReason`]）；具体原因（首个失败的那个 `MuxError`，
    /// 例如 [`MuxError::Transport`] 的方向、[`MuxError::FlowCtrl`] 的细节）留在连接级，
    /// 由子流经它持有的 `MuxConnection` 读取——理由与用法见
    /// [`crate::connection::ChannelTx::abort_reason`]。
    ///
    /// 它同时是「子流为什么结束」在连接级失败这一档上的答案：应用先看到环的
    /// `Closing`（现象），再读 `abort_reason()`（结论），最后按需去连接级取细节。
    #[error("连接级失败牵连（{0:?}）")]
    ConnFailed(ConnCloseReason),
}

/// `Transport { write }` 的方向描述词（只用于 [`MuxError`] 的 `Display`）。
///
/// 同一个变体要按字段取值给两句不同的文案，而 `thiserror` 的 `#[error(..)]` 只吃
/// 一个格式串——把「取值 → 词」这一步交给函数，文案与字段仍然只写一处。
fn transport_direction_(write: bool) -> &'static str {
    if write { "写方向" } else { "读方向" }
}

#[cfg(test)]
mod tests_ {
    use alloc::string::ToString;

    use super::*;

    use crate::connection::{BindError, HandleError};

    /// 测试 `Display` 文案在改用 `thiserror` 之后**逐字未变**。
    ///
    /// - 手段：对若干代表性变体直接 `to_string()`：`Transport` 的两个方向
    ///   （同一变体按字段取不同文案）、载荷不参与文案的 `FlowCtrl`、以及各面的
    ///   固定文案变体。
    /// - 判断：字符串与改造前由 `face_error_impls!` / 手写 `Display` 生成的完全一致。
    #[test]
    fn display_texts_are_unchanged() {
        assert_eq!(
            MuxError::Transport { write: true }.to_string(),
            "复用连接写方向因传输错误中断"
        );
        assert_eq!(
            MuxError::Transport { write: false }.to_string(),
            "复用连接读方向因传输错误中断"
        );
        assert_eq!(
            MuxError::FlowCtrl(FlowCtrlError::Overflow).to_string(),
            "流控失败"
        );
        assert_eq!(MuxError::Closed.to_string(), "子流已关闭");
        assert_eq!(
            HandleError::RingRejected.to_string(),
            "调用方给出的环内存大小不合用，已拒绝接受"
        );
        assert_eq!(BindError::DockInUse.to_string(), "该 local_dock 已被占用");
    }

    /// 测试面错误对 `Mux(..)` 的**透传**语义与旧宏一致：`Display` 与 `source` 都指内层。
    ///
    /// - 手段：构造 `HandleError::Mux(MuxError::PeerClosed)`，取 `to_string()` 与
    ///   `core::error::Error::source`。
    /// - 判断：文案等于内层文案；`source` 为 `Some`，向下转型回 `MuxError` 后与内层相等。
    #[test]
    fn face_error_is_transparent_to_mux_error() {
        let err = HandleError::Mux(MuxError::PeerClosed);
        assert_eq!(err.to_string(), MuxError::PeerClosed.to_string());
        let source = core::error::Error::source(&err).expect("应当暴露内层 source");
        assert_eq!(
            source.downcast_ref::<MuxError>(),
            Option::Some(&MuxError::PeerClosed)
        );
    }

    /// 测试 `From<MuxError>` 仍然可用（旧宏生成的转换，现由 `#[from]` 提供）。
    ///
    /// - 手段：`BindError::from(MuxError::Cancelled)`。
    /// - 判断：得到 `BindError::Mux(MuxError::Cancelled)`——`?` 直通的前提。
    #[test]
    fn from_mux_error_still_works() {
        assert_eq!(
            BindError::from(MuxError::Cancelled),
            BindError::Mux(MuxError::Cancelled)
        );
    }
}
