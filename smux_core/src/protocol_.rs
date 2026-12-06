//! 协议公共类型：**不依赖任何上层模块**。
//!
//! 这里放 `connection` 与 `metrics` 都要用的基础类型：[`Dock`]（身份）与
//! [`FrameKind`]（帧种类）。它们原先定义在 `connection` 里，导致 `metrics`
//! （指标 sink 的签名要用这些类型）反向依赖 `connection`，而 `connection` 又依赖
//! `metrics`（sink trait / 连接关闭原因），形成模块环（rustqual 的
//! `Coupling: CYCLE connection -> metrics`）。
//!
//! 类型下沉后依赖方向朝 `connection -> protocol_`、`metrics -> protocol_` 收敛；
//! `metrics` 对 `connection` 的最后一条反向依赖（指标 sink 签名里的类型）也随这
//! 一步逐步消除。本模块是 crate 私有实现细节；**对外公开路径不变**：`connection`
//! 仍 `pub use` [`Dock`] / [`FrameKind`]。
//!
//! 本模块只允许依赖更底层的 `abs_smux` / `flow_ctrl`，不得反向依赖 `connection`
//! 或 `metrics`——那正是这个模块存在的理由。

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
