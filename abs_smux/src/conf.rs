use crate::dock::TrDock;

/// The shared types used across the smux connection.
///
/// 数据元素类型是**自由泛型参数** `T`，不是关联类型：早先的 `type Data` 会让所有
/// 边界签名出现 `C::Data` 投影，在与「把 `C::Data` 固定为 `u8` 的等式」组合时触发
/// rustc 的 GAT/投影归一化缺陷（见 dev-notes 的 A-2a 记录）。改成自由参数后，签名里
/// 只有普通类型参数 `T`，不再有该问题。
///
/// **不含缓冲类型**：一条子流用哪种智能指针持有它的 ring 内存，是 `accept` 时
/// **当场**由调用方交出的（见 [`TrChannelHandle::accept_async`](crate::chan::TrChannelHandle::accept_async)
/// 的 `B` 参数），不是连接的静态配置。
pub trait TrMuxConfig<T>
where
    T: 'static + Sized,
{
    /// The dock type used to identify channel source and target;
    type Dock: 'static + TrDock;
}
