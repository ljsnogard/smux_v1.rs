//! 分配器配置：`TrMuxAllocConfig` / `TrConnAllocCfg` 与内建实现。
//!
//! 从 `config_` 拆出：这里只回答「连接内部各类结构用哪个分配器」，与传输半边、
//! 流控策略、运行时值无关。
//!
//! # 槽位化（issue `ljsnogard/smux_v1.rs#4`）
//!
//! 连接内部按**生命周期**划分槽位，每个槽位是一个独立的 `BumpListAlloc` 实例：
//!
//! | 关联类型 | 生命周期 | 承载对象 |
//! | --- | --- | --- |
//! | [`TrMuxAllocConfig::PageAlloc`] | 连接 | 树 / MPMC / 锁等原生容器的大块页来源 |
//! | [`TrConnAllocCfg::ConnStaticAlloc`] | 连接 | 注册表根、`MuxCore`、取消令牌、`Shared` 共享量 |
//! | [`TrConnAllocCfg::IdentityNodeAlloc`] | 身份节点寿命 | 身份节点、`unbind_requested_`、子流环控制块 |
//! | [`TrConnAllocCfg::LoopLocalAlloc`] | 循环 | 每个循环的本地小对象（三个实例） |
//! | [`TrConnAllocCfg::RequestAlloc`] | 一次请求 / 事务 | `Tcs_`、pending ring、message 暂存、冷路径 `Vec` |
//! | [`TrConnAllocCfg::MpmcAlloc`] | 连接 | 请求队列 + 两条 `Attach` inbox |
//!
//! `PageAlloc` / `MpmcAlloc` **不要求** `TrBumpListAlloc`：树 / MPMC / 锁自身已有
//! 大块方案；只有依附在它们上面的小对象才进 `BumpListAlloc` 槽位。
//!
//! # 槽位实例由谁创建
//!
//! trait 不提供 `fn conn_static_alloc()` 之类的生成方法——关联类型就是槽位类型。
//! 连接内部用 [`TrSlotAlloc::create_`] 按「页来源 + 页大小」构造实例（见
//! `CoreBundle_::build_`）。
//! `TrSlotAlloc` 是为「泛型代码无法直接调用 `BumpListAlloc::with_policy`」而设的
//! 构造面，对任意 `BumpListAlloc<S, A>` 自动实现。

use core::{
    alloc::AllocatorClone,
    marker::PhantomData,
};

use bumplist_alloc::{
    BigPage, BumpListAlloc, BumpListAllocError, PageSize, SegregatedFit, TrBumpListAlloc,
};

use crate::x_deps::abs_mm;

use abs_mm::CoreAlloc;


pub trait TrMuxAllocConfig {
    /// **待删除**：旧的「连接内部结构分配器」关联类型，迁移期保留。
    type RegistryAlloc: AllocatorClone + Send + Sync + 'static;

    /// **待删除**：旧的「身份节点分配器」关联类型，迁移期保留。
    type ChanOwnerAlloc: AllocatorClone + Send + Sync + 'static;

    /// 原生容器（树 / MPMC / 锁）的大块页来源；**不要求** `BumpListAlloc`。
    type PageAlloc: AllocatorClone + Send + Sync + 'static;
}

/// 槽位的构造面：泛型连接代码用「页来源 + 页大小」建槽位实例。
///
/// 之所以单列一个 trait：`CoreBundle_::build_` 对连接配置 `C` 泛型，只能看到
/// `C::AllocCfg` 的**关联类型**；`BumpListAlloc::with_policy::<S>` 需要一个具体策略
/// 类型参数，无法从「关联类型 = 某个 `BumpListAlloc<S, A>`」反推。本 trait 把这个
/// 构造动作收进类型自身，对任意 `BumpListAlloc<S, A>` 自动实现，因此自定义槽位只要
/// 仍是 `BumpListAlloc` 就无需额外实现。
///
/// # 约束含义
///
/// - `PageAlloc` 必须与连接级的 [`TrMuxAllocConfig::PageAlloc`] 相同：槽位只决定
///   策略与页大小，页从哪来由配置统一给出；
/// - `Self` 同时是 `TrBumpListAlloc`，即上层拿到的槽位仍然可以用
///   `page_size()` / `free_list_enabled()` / `big_page_enabled()` 观测。
pub trait TrSlotAlloc: TrBumpListAlloc + AllocatorClone + Sized {
    /// 本槽位的页来源类型（必须等于连接级 `PageAlloc`）。
    type PageAlloc: AllocatorClone + Send + Sync + 'static;

    /// 建一个槽位实例：策略由 `Self` 的类型参数决定，页大小由调用方给出。
    ///
    /// # Errors
    ///
    /// 页大小不受支持、第一页放不下元数据、或底层分配器无法提供第一页时返回
    /// [`BumpListAllocError`]。
    fn create_(
        page_alloc: Self::PageAlloc,
        page_size: PageSize,
    ) -> Result<Self, BumpListAllocError>;
}

impl<S, A> TrSlotAlloc for BumpListAlloc<S, A>
where
    S: bumplist_alloc::AllocStrategy,
    A: AllocatorClone + Send + Sync + 'static,
{
    type PageAlloc = A;

    fn create_(
        page_alloc: Self::PageAlloc,
        page_size: PageSize,
    ) -> Result<Self, BumpListAllocError> {
        BumpListAlloc::with_policy::<S>(page_alloc, page_size)
    }
}

/// `smux_core::connection` 内部**所有分配器用途**的聚合。
///
/// 每一项对应一类**生命周期**，而不是「一个全局分配器」。
///
/// 迁移期说明：旧的 `RegistryAlloc` / `ChanOwnerAlloc` / `AttachAlloc` /
/// `LocalTableAlloc` / `ConnCoreAlloc` / `PublicAlloc` 仍在 trait 上，供尚未迁移的
/// 分配点使用；迁移完成后删除（issue #4 的 S5）。
pub trait TrConnAllocCfg
where
    Self: TrMuxAllocConfig,
{
    /// 连接级静态对象槽位：注册表根、`MuxCore`、4 个取消令牌、
    /// `Shared<ControlStateInner_>`、`Shared<PublicChannelInner_>`、公共 ring 控制块、
    /// 协作式锁的核心与等待队列。
    type ConnStaticAlloc: TrBumpListAlloc
        + AllocatorClone
        + Send
        + Sync
        + TrSlotAlloc<PageAlloc = <Self as TrMuxAllocConfig>::PageAlloc>;

    /// 身份节点槽位：`ChannelOwner_` / `TelegraphOwner_` / `ListenerRecord_`、
    /// `DockCtx_.unbind_requested_`、子流环控制块。
    type IdentityNodeAlloc: TrBumpListAlloc
        + AllocatorClone
        + Send
        + Sync
        + TrSlotAlloc<PageAlloc = <Self as TrMuxAllocConfig>::PageAlloc>;

    /// 循环本地槽位：每个循环一个实例（解复用 / 复用 / 控制面）。
    type LoopLocalAlloc: TrBumpListAlloc
        + AllocatorClone
        + Send
        + Sync
        + TrSlotAlloc<PageAlloc = <Self as TrMuxAllocConfig>::PageAlloc>;

    /// 请求 / 事务槽位：`Tcs_`、pending ring 的存储与控制块、建流 message 暂存、
    /// 冷路径 `Vec`。
    type RequestAlloc: TrBumpListAlloc
        + AllocatorClone
        + Send
        + Sync
        + TrSlotAlloc<PageAlloc = <Self as TrMuxAllocConfig>::PageAlloc>;

    /// 会话内 `mpmc_chan` 通道的分配器（外层 `Arc` 与等待 chunk 都用它）。
    ///
    /// **不要求** `TrBumpListAlloc`：`MpmcChan` 内部已有 4 KiB 等待 Slab。
    type MpmcAlloc: AllocatorClone + Send + Sync + 'static;

    /// **待删除**：`Attach` 交接的分配器，迁移期保留。
    type AttachAlloc: AllocatorClone + Send + Sync + 'static;

    /// **待删除**：数据面本地表分配器，迁移期保留。
    type LocalTableAlloc: AllocatorClone + Send + Sync + 'static;

    /// **待删除**：连接核心 / 共享量 / 取消令牌分配器，迁移期保留。
    type ConnCoreAlloc: AllocatorClone + Send + Sync + 'static;

    /// **待删除**：公共报文子流分配器，迁移期保留。
    type PublicAlloc: AllocatorClone + Send + Sync + 'static;

    /// 取槽位实例的页来源。
    fn page_alloc(&self) -> <Self as TrMuxAllocConfig>::PageAlloc;

    /// 取通道分配器的一个实例（交给 `MpmcChan::new_in`）。
    fn mpmc_alloc(&self) -> Self::MpmcAlloc;

    /// 建 `ConnStaticAlloc` 实例时使用的页大小；默认 `P2K`。
    fn conn_static_page_size(&self) -> PageSize {
        PageSize::P2K
    }

    /// 建 `IdentityNodeAlloc` 实例时使用的页大小；默认 `P2K`。
    fn identity_node_page_size(&self) -> PageSize {
        PageSize::P2K
    }

    /// 建 `LoopLocalAlloc` 实例时使用的页大小；默认 `P2K`。
    fn loop_local_page_size(&self) -> PageSize {
        PageSize::P2K
    }

    /// 建 `RequestAlloc` 实例时使用的页大小；默认 `P2K`。
    fn request_page_size(&self) -> PageSize {
        PageSize::P2K
    }

    /// **待删除**：取结构分配器的一个实例。
    fn registry_alloc(&self) -> Self::RegistryAlloc;

    /// **待删除**：取身份节点分配器的一个实例。
    fn chan_owner_alloc(&self) -> Self::ChanOwnerAlloc;

    /// **待删除**：取 `Attach` 分配器的实例。
    fn attach_alloc(&self) -> Self::AttachAlloc;

    /// **待删除**：取本地表分配器的实例。
    fn local_table_alloc(&self) -> Self::LocalTableAlloc;

    /// **待删除**：取连接核心分配器的实例。
    fn core_alloc(&self) -> Self::ConnCoreAlloc;

    /// **待删除**：取公共子流分配器的实例。
    fn public_alloc(&self) -> Self::PublicAlloc;
}

/// 内建分配器配置：所有槽位以 [`CoreAlloc`] 为页来源（默认即 `Global`）。
///
/// 槽位类型统一为 `BumpListAlloc<BigPage<SegregatedFit>, A>`：大页让超过页容量的
/// 一次性请求（例如协商出更大的 `max_packet_size`）仍能分配，`SegregatedFit` 让
/// 分页内的空块按尺寸类复用，长期运行不累积碎片。
///
/// 需要逐槽位不同策略（`NoFreeList` / `MostFullFirst` / 自定义）或不同页大小时，
/// 自定义一个 `TrConnAllocCfg`，给各关联类型写不同别名，并覆盖对应的
/// `*_page_size()`。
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
    type PageAlloc = A;
}

/// 内建槽位类型：`BigPage<SegregatedFit>` 策略 + 配置给定的页来源。
type BuiltinSlot_<A> = BumpListAlloc<BigPage<SegregatedFit>, A>;

impl<A> TrConnAllocCfg for SingleConnAllocCfg<A>
where
    A: 'static + AllocatorClone + Default + Send + Sync,
{
    type ConnStaticAlloc = BuiltinSlot_<A>;
    type IdentityNodeAlloc = BuiltinSlot_<A>;
    type LoopLocalAlloc = BuiltinSlot_<A>;
    type RequestAlloc = BuiltinSlot_<A>;
    type MpmcAlloc = A;
    type AttachAlloc = A;
    type LocalTableAlloc = A;
    type ConnCoreAlloc = A;
    type PublicAlloc = A;

    fn page_alloc(&self) -> Self::PageAlloc {
        A::default()
    }

    fn mpmc_alloc(&self) -> Self::MpmcAlloc {
        A::default()
    }

    fn registry_alloc(&self) -> Self::RegistryAlloc {
        A::default()
    }

    fn chan_owner_alloc(&self) -> Self::ChanOwnerAlloc {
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
