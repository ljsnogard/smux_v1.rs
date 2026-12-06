//! 分配器配置：`TrMuxAllocConfig` / `TrConnAllocCfg` 与内建实现。
//!
//! 从 `config_` 拆出：这里只回答「连接内部各类结构用哪个分配器」，与传输半边、
//! 流控策略、运行时值无关。

use core::{
    alloc::AllocatorClone,
    marker::PhantomData,
};

use crate::x_deps::abs_mm;

use abs_mm::CoreAlloc;


pub trait TrMuxAllocConfig {
    /// 连接内部结构的分配器。
    type RegistryAlloc: AllocatorClone + Send + Sync + 'static;

    /// 身份节点的分配器。
    type ChanOwnerAlloc: AllocatorClone + Send + Sync + 'static;
}

/// `smux_core::connection` 内部**所有分配器用途**的聚合。
///
/// 每一项对应一类结构，而不是「一个全局分配器」：
///
/// - [`Self::RegistryAlloc`]：注册表、索引树、`ControlStateInner_` 等连接内部结构；
/// - [`Self::ChanOwnerAlloc`]：身份节点（`ChannelOwner_` / `DockBinding_` 等）；
/// - [`Self::MpmcAlloc`]：会话内 `mpmc_chan` 通道（外层 `Arc` + 等待 chunk）。
///
/// **临时对象不走本 trait 的关联类型**：请求完成源（`Tcs_`）放在**每连接一个**的
/// 连接级 bump arena（`connection::arena_`，页来源是本 trait 的
/// [`Self::RegistryAlloc`]）里；循环暂存与建流期载荷缓冲同样同步借用
/// [`Self::RegistryAlloc`]。剩下的项大多服务于要求 `Allocator` / `AllocatorClone`
/// 的第三方结构，或连接级 `Shared`；已知例外是建流期 message ring，它仍借用
/// `RegistryAlloc`（第三方 ring 要求 `Allocator`），是否补 `MsgAlloc` 见
/// `dev-notes/alloc-ownership-20261029-0230.md` 的待拍板项。
///
/// 本 trait **不要求 `'static`**；只有 [`Self::MpmcAlloc`] 的 GAT 在 `'a` 上带
/// 生命周期约束——通道把分配器类型嵌进 `MpmcChan<'static, …>`，需要
/// `MpmcAlloc<'static>: 'static`，但这条需求停在通道这一层。以后新增分配器用途时
/// 在这里加 GAT 即可。
pub trait TrConnAllocCfg
where
    Self: TrMuxAllocConfig,
{
    /// 会话内 `mpmc_chan` 通道的分配器（外层 `Arc` 与等待 chunk 都用它）。
    type MpmcAlloc<'a>: AllocatorClone + Send + Sync + 'a
    where
        Self: 'a;

    /// `Attach` 交接（`WriteAttach_` / `ReadAttach_`）的分配器。
    type AttachAlloc: AllocatorClone + Send + Sync + 'static;

    /// 数据面本地表（`WriteTable_` / `ReadTable_` / telegraph 表）的分配器。
    type LocalTableAlloc: AllocatorClone + Send + Sync + 'static;

    /// 连接核心 / 共享量 / 取消令牌的分配器。
    type ConnCoreAlloc: AllocatorClone + Send + Sync + 'static;

    /// 公共报文子流（`PublicChannel_` 与两条 ring）的分配器。
    type PublicAlloc: AllocatorClone + Send + Sync + 'static;

    /// 取结构分配器的一个实例。
    fn registry_alloc(&self) -> Self::RegistryAlloc;

    /// 取身份节点分配器的一个实例。
    fn chan_owner_alloc(&self) -> Self::ChanOwnerAlloc;

    /// 取通道分配器的一个实例（交给 `MpmcChan::new_in`）。
    fn mpmc_alloc(&self) -> Self::MpmcAlloc<'static>;

    /// 取 `Attach` 分配器的实例。
    fn attach_alloc(&self) -> Self::AttachAlloc;

    /// 取本地表分配器的实例。
    fn local_table_alloc(&self) -> Self::LocalTableAlloc;

    /// 取连接核心分配器的实例。
    fn core_alloc(&self) -> Self::ConnCoreAlloc;

    /// 取公共子流分配器的实例。
    fn public_alloc(&self) -> Self::PublicAlloc;
}

/// 内建分配器配置：所有用途都用 [`CoreAlloc`]。
#[derive(Debug, Clone, Copy, Default)]
pub struct SingleConnAllocCfg<A = CoreAlloc>(PhantomData<A>)
where
    A: 'static + AllocatorClone + Default + Send + Sync;

impl<A> TrMuxAllocConfig for SingleConnAllocCfg<A>
where
    A: 'static + AllocatorClone + Default + Send + Sync,
{
    type RegistryAlloc = A;
    type ChanOwnerAlloc = A;
}

impl<A> TrConnAllocCfg for SingleConnAllocCfg<A>
where
    A: 'static + AllocatorClone + Default + Send + Sync,
{
    type MpmcAlloc<'a> = A;
    type AttachAlloc = A;
    type LocalTableAlloc = A;
    type ConnCoreAlloc = A;
    type PublicAlloc = A;

    fn registry_alloc(&self) -> Self::RegistryAlloc {
        A::default()
    }

    fn chan_owner_alloc(&self) -> Self::ChanOwnerAlloc {
        A::default()
    }

    fn mpmc_alloc(&self) -> Self::MpmcAlloc<'static> {
        A::default()
    }

    fn attach_alloc(&self) -> Self::AttachAlloc {
        A::default()
    }

    fn local_table_alloc(&self) -> Self::LocalTableAlloc {
        A::default()
    }

    fn core_alloc(&self) -> Self::ConnCoreAlloc {
        A::default()
    }

    fn public_alloc(&self) -> Self::PublicAlloc {
        A::default()
    }
}

