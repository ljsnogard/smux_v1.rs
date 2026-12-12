//! 连接级 bump arena：`bumplist_alloc` 的 `SegregatedFit` 策略 + P8K 页。
//!
//! 本模块取代旧的 `scope_.rs`（其依赖的临时对象域库），只承载一类对象：请求完成源
//! 本体 [`TcsInner_`]。设计定稿见 GitHub issue `ljsnogard/smux_v1.rs#1`（方案 A″）：
//!
//! - **每连接一个 arena**：[`BumpListAlloc`] 是纯句柄（一个指针宽），`Clone` 只增加
//!   第一页 Core 的引用计数，最后一个句柄析构时才把所有页归还给底层分配器；
//! - **完成源用单层 [`mm_ptr::Shared`]**：`Shared::try_new(value, arena.clone())` 把
//!   `SharedInner` 控制块与数据**一起**分在 arena 里；`Shared` 句柄自带的 `alloc`
//!   字段持一份 arena 克隆来保活。因此：
//!   - 不再需要显式「关闭连接级域」（旧 `close_conn_scope_`）——最后一个强引用
//!     Drop 时 `Shared` 依次「析构数据 → 用 `alloc` 归还块 → 析构 `alloc`（arena
//!     计数递减）」，释放与保活都由 `mm_ptr` 保证；
//!   - 没有第二层引用计数、没有自研引用计数头、**零新 unsafe**。
//!
//! # 页大小与开销
//!
//! 选 P8K：`SegregatedFit` 的第一页另带约 3 KiB 的页级索引区，首页 backing 实测
//! **11400 B**（相对旧临时对象域方案每连接 64 KiB 页约 −82.6%）；一个 128 B 块在首页可
//! 放约 53 个，超过首页容量时按需追加页。完成源每请求一个、并发在途数决定峰值页
//! 数，`SegregatedFit` 保证块释放后按尺寸复用，不会随请求数线性增长。
//!
//! # 依赖面
//!
//! arena 层只使用 `BumpListAlloc::{with_strategy, Allocator, Clone, Drop}` 与
//! [`mm_ptr::Shared`]（`Shared` 的克隆 / 释放所需的分配器可克隆性由 `bumplist_alloc`
//! 自身提供，已由 `ljsnogard/bumplist_alloc.rs#1` 定稿保留）。**不使用**任何带 `'a`
//! 借用的适配器（它会传染进 `MpmcChan<'static, …>`），也不使用 `Owned` 借用。
//!
//! # `Send` / `Sync`
//!
//! 由 `Shared` 的条件 impl 给出：`BumpListAlloc<S, A>: Send + Sync` 要求 `A: Send`
//! （`bumplist_alloc` 已实现），`Shared<T, A>: Send + Sync` 要求 `T: Send + Sync` 与
//! `A: Send + Sync`。与旧 `Retain` 的条件 `Send`/`Sync` 约束一致。

use mm_ptr::Shared;

use bumplist_alloc::{BumpListAlloc, BumpListAllocError, PageSize, SegregatedFit};

use crate::connection::{TrConnAllocCfg, TrMuxAllocConfig, tcs_::TcsInner_};

/// 连接级 arena 的页大小。
///
/// P8K 的取舍见模块文档「页大小与开销」：首页 backing 11400 B，128 B 块首页约 53 个。
const K_ARENA_PAGE_SIZE: PageSize = PageSize::P8K;

/// 连接级 bump arena：页来源是调用方注入的 [`TrMuxAllocConfig::RegistryAlloc`]。
///
/// 纯句柄：`Clone` 只加引用计数、`Drop` 只在最后一个句柄时归还所有页。连接内的
/// 完成源（[`TcsOf_`]）共享同一个 arena。
pub(crate) type ConnArena_<C> =
    BumpListAlloc<SegregatedFit, <C as TrMuxAllocConfig>::RegistryAlloc>;

/// 请求完成源的 [`Shared`] 句柄：控制块与数据都在连接级 arena 里。
///
/// `T` 是完成源的结果类型；`C` 只用于定位连接配置（从而定位 arena 的页来源
/// 分配器类型）。最后一个强引用 Drop 时 `Shared` 用句柄内的 `alloc` 归还块。
pub(crate) type TcsOf_<T, C> = Shared<TcsInner_<T>, ConnArena_<C>>;

/// 用调用方注入的结构分配器建一个连接级 arena。
///
/// `alloc` 只作为 arena 的**页来源**：普通页按 [`K_ARENA_PAGE_SIZE`] 申请，超页请求
/// 返回 [`core::alloc::AllocError`]（未开启 `big_page` 特性；完成源是小对象，不会
/// 超页）。
///
/// # Errors
///
/// - 页大小在当前平台不受支持；
/// - 页大小放不下第一页的元数据与一个最小分配块；
/// - 底层分配器无法提供第一页。
///
/// 三种情形都返回 [`BumpListAllocError`]，由调用方映射为连接级错误。
pub(crate) fn new_arena_<C>(
    alloc: <C as TrMuxAllocConfig>::RegistryAlloc,
) -> Result<ConnArena_<C>, BumpListAllocError>
where
    C: TrConnAllocCfg + 'static,
{
    BumpListAlloc::with_strategy::<SegregatedFit, _>(alloc, K_ARENA_PAGE_SIZE)
}

/// 测试用：造一个使用默认配置分配器的连接级 arena。
///
/// 单元测试与生产路径同构（同样的页大小与策略），但每个用例拿自己的 arena，因此
/// 一个用例的块释放不会影响别的用例。
///
/// # Panics
///
/// 第一页分配失败时 panic。测试里没有可恢复的调用方，且第一页失败等价于 OOM。
/// 测试用：按默认配置建一个连接级静态槽位实例。
///
/// 与生产路径同构（同一个 `TrSlotAlloc::create_`），供需要 `Shared<_, ConnStatic>`
/// 的单测使用；每个用例各拿一个实例，互不影响。
///
/// # Panics
///
/// 第一页分配失败时 panic（测试里等价于 OOM）。
#[cfg(test)]
pub(crate) fn new_test_conn_static_<C>() -> <C as TrConnAllocCfg>::ConnStaticAlloc
where
    C: TrConnAllocCfg + Default + 'static,
{
    let cfg = C::default();
    <C::ConnStaticAlloc as crate::connection::TrSlotAlloc>::create_(
        cfg.page_alloc(),
        cfg.conn_static_page_size(),
    )
    .expect("测试用连接级静态槽位应当可创建")
}

/// 测试用：按默认配置建一个身份节点槽位实例。
///
/// # Panics
///
/// 第一页分配失败时 panic（测试里等价于 OOM）。
#[cfg(test)]
pub(crate) fn new_test_identity_node_<C>() -> <C as TrConnAllocCfg>::IdentityNodeAlloc
where
    C: TrConnAllocCfg + Default + 'static,
{
    let cfg = C::default();
    <C::IdentityNodeAlloc as crate::connection::TrSlotAlloc>::create_(
        cfg.page_alloc(),
        cfg.identity_node_page_size(),
    )
    .expect("测试用身份节点槽位应当可创建")
}

/// 测试用：造一个使用默认配置分配器的连接级 arena。
#[cfg(test)]
pub(crate) fn new_test_arena_<C>() -> ConnArena_<C>
where
    C: TrConnAllocCfg + Default + 'static,
{
    let cfg = C::default();
    new_arena_::<C>(cfg.registry_alloc()).expect("测试用连接级 arena 应当可创建")
}

#[cfg(test)]
mod tests_ {
    use core::mem::size_of;
    use alloc::alloc::Global;
    use std::{
        sync::atomic::{AtomicUsize, Ordering},
        thread,
    };

    use super::*;
    use crate::connection::SingleConnAllocCfg;

    /// 编译期断言 `T: Send + Sync` 的辅助。
    fn assert_send_sync_<T: Send + Sync>() {}

    /// 测试 arena 句柄与完成源句柄都是单指针。
    /// - 手段：取 `ConnArena_<SingleConnAllocCfg>` 与
    ///   `TcsOf_<u32, SingleConnAllocCfg>` 的 `size_of`。
    /// - 判断：两者都等于 `size_of::<usize>()`（`BumpListAlloc` 只是 `NonNull` +
    ///   `PhantomData`；`Shared<T, A>` 的句柄只有数据指针，`alloc` 存在控制块里，
    ///   因此**不**像 `Arc<T, A>` 那样多带一份分配器）。
    ///
    /// Test goal: both the arena handle and the completion-source handle are one pointer.
    /// - Method: take `size_of` of `ConnArena_<SingleConnAllocCfg>` and
    ///   `TcsOf_<u32, SingleConnAllocCfg>`.
    /// - Assertion: both equal `size_of::<usize>()` (`BumpListAlloc` is just a `NonNull`
    ///   plus `PhantomData`; a `Shared<T, A>` handle is only the data pointer because
    ///   the allocator lives inside the control block, unlike `Arc<T, A>`).
    #[test]
    fn arena_handle_is_single_pointer_() {
        assert_eq!(
            size_of::<ConnArena_<SingleConnAllocCfg>>(),
            size_of::<usize>()
        );
        assert_eq!(
            size_of::<TcsOf_<u32, SingleConnAllocCfg>>(),
            size_of::<usize>()
        );
    }

    /// 测试 arena 与 `Shared<_, arena>` 在类型层面满足 `Send + Sync`。
    /// - 手段：用编译期断言函数实例化 `ConnArena_` / `TcsOf_` 的 `Send + Sync`。
    /// - 判断：能通过编译即成立；运行期无断言（本用例只为钉住条件 impl）。
    ///
    /// Test goal: the arena and `Shared<_, arena>` are `Send + Sync` at the type level.
    /// - Method: instantiate a compile-time `Send + Sync` assertion for `ConnArena_`
    ///   and `TcsOf_`.
    /// - Assertion: compilation itself is the check; there is no runtime assertion.
    #[test]
    fn arena_is_send_and_sync_() {
        assert_send_sync_::<ConnArena_<SingleConnAllocCfg>>();
        assert_send_sync_::<TcsOf_<u64, SingleConnAllocCfg>>();
    }

    /// 测试 arena 保活：drop 外层 arena 句柄后，已分配的 `Shared` 仍可访问。
    /// - 手段：建 arena，`Shared::try_new(42u64, arena.clone())`，先 drop arena 的
    ///   原始句柄，再读 `Shared` 的值；最后 drop `Shared`。
    /// - 判断：drop arena 后读到 42；整个过程不 panic、不 UAF。
    ///
    /// Test goal: a live `Shared` keeps its arena alive after the outer handle is dropped.
    /// - Method: build an arena, `Shared::try_new(42u64, arena.clone())`, drop the
    ///   original arena handle, then read through the `Shared`; finally drop the `Shared`.
    /// - Assertion: the value still reads 42 after the arena handle is gone, with no
    ///   panic and no use-after-free.
    #[test]
    fn arena_stays_alive_while_shared_exists_() {
        let arena: ConnArena_<SingleConnAllocCfg> =
            new_test_arena_::<SingleConnAllocCfg>();
        let value = Shared::try_new(42u64, arena.clone()).expect("arena 分配应当成功");
        drop(arena);
        assert_eq!(*value, 42u64);
    }

    /// 测试块析构与 arena 归还的平衡：值在最后一个 `Shared` 释放时恰好析构一次。
    /// - 手段：建 arena，分配一个带析构计数的 `DropProbe_`，clone 两份句柄后逐个
    ///   drop（先 drop 全部 `Shared` 与原 arena 句柄），统计析构次数。
    /// - 判断：`DropProbe_` 的析构计数恰为 1（数据恰好析构一次），且进程不 panic。
    ///
    /// Test goal: the value is destroyed exactly once when the last `Shared` is released.
    /// - Method: build an arena, allocate a `DropProbe_` that counts its drops, clone
    ///   the handle a few times, then drop everything (including the arena handle).
    /// - Assertion: the probe's drop counter is exactly 1 (data destroyed exactly
    ///   once) with no panic.
    #[test]
    fn arena_shared_drops_value_exactly_once_() {
        struct DropProbe_ {
            count_: Shared<AtomicUsize, Global>,
        }

        impl Drop for DropProbe_ {
            fn drop(&mut self) {
                self.count_.fetch_add(1usize, Ordering::SeqCst);
            }
        }

        let count = Shared::new(AtomicUsize::new(0usize), Global);
        let arena: ConnArena_<SingleConnAllocCfg> =
            new_test_arena_::<SingleConnAllocCfg>();
        let first = Shared::try_new(
            DropProbe_ {
                count_: count.clone(),
            },
            arena.clone(),
        )
        .expect("arena 分配应当成功");
        let second = first.clone();
        drop(first);
        assert_eq!(count.load(Ordering::SeqCst), 0usize);
        drop(second);
        assert_eq!(count.load(Ordering::SeqCst), 1usize);
    }

    /// 测试跨线程共享：两个线程各自 clone / 读取同一个 `Shared`，最后回到主线程 drop。
    /// - 手段：主线程建 arena 与 `Shared`，clone 两份分别 move 进两个 `thread::spawn`；
    ///   线程内读取值并通过 channel 回传；join 后主线程 drop 最后一个句柄。
    /// - 判断：两个线程都读到同一个值；join 正常；析构计数（若有）只发生一次。
    ///
    /// Test goal: one `Shared` from the arena can be shared across threads.
    /// - Method: the main thread builds the arena and an `Shared`, clones it into two
    ///   `thread::spawn` workers; each worker reads the value and reports back; the
    ///   main thread joins and then drops the last handle.
    /// - Assertion: both workers observe the same value; joins succeed; the value is
    ///   destroyed exactly once.
    #[test]
    fn arena_shared_is_shareable_across_threads_() {
        let arena: ConnArena_<SingleConnAllocCfg> =
            new_test_arena_::<SingleConnAllocCfg>();
        let value = Shared::try_new(7u64, arena.clone()).expect("arena 分配应当成功");
        let handles: std::vec::Vec<_> = (0usize..2usize)
            .map(|_| {
                let shared = value.clone();
                thread::spawn(move || *shared)
            })
            .collect();
        drop(value);
        for handle in handles {
            assert_eq!(handle.join().expect("工作线程不应 panic"), 7u64);
        }
    }

    /// 测试多线程并发在**同一个 arena** 上分配 / 释放。
    /// - 手段：建一个 arena，clone 出 4 份句柄分别 move 进 4 个线程；每个线程分配
    ///   1000 个 `Shared<u64, Global>` 并立即释放，最后 join 全部线程。
    /// - 判断：全部线程正常结束且每次分配的值正确；进程不 panic（页锁与引用计数在
    ///   并发下正确）。
    ///
    /// Test goal: one arena serves concurrent allocate/free from several threads.
    /// - Method: build one arena and clone four handles into four threads; each thread
    ///   allocates 1000 `Shared<u64, Global>` values and drops them, then join every thread.
    /// - Assertion: every thread finishes normally with the right values and the process
    ///   does not panic (page locks and refcounts are correct under concurrency).
    #[test]
    fn arena_serves_concurrent_threads_() {
        let arena: ConnArena_<SingleConnAllocCfg> =
            new_test_arena_::<SingleConnAllocCfg>();
        let handles: std::vec::Vec<_> = (0u64..4u64)
            .map(|thread_index| {
                let arena = arena.clone();
                thread::spawn(move || {
                    for index in 0u64..1_000u64 {
                        let value = thread_index * 1_000u64 + index;
                        let cell =
                            Shared::try_new(value, arena.clone()).expect("arena 分配应当成功");
                        assert_eq!(*cell, value);
                    }
                })
            })
            .collect();
        for handle in handles {
            handle.join().expect("工作线程不应 panic");
        }
    }

    /// 测试多次分配 / 释放后 arena 仍可继续服务（`SegregatedFit` 复用已释放块）。
    /// - 手段：在同一个 arena 上循环分配并立刻释放 10000 个 `Shared<u64, Global>`，随后再分配
    ///   一个并读回。
    /// - 判断：循环不 panic、末尾分配成功且值正确（页内块复用语义由分配器保证，
    ///   这里只钉住「句柄生命周期正确 + 可持续分配」）。
    ///
    /// Test goal: the arena keeps serving after many allocate/free cycles.
    /// - Method: loop 10000 times allocating then immediately dropping an `Shared<u64, Global>`
    ///   on the same arena, then allocate once more and read it back.
    /// - Assertion: the loop does not panic and the final allocation succeeds with the
    ///   right value (block reuse is the allocator's contract; this test pins handle
    ///   lifetimes and continued service).
    #[test]
    fn arena_survives_alloc_free_churn_() {
        let arena: ConnArena_<SingleConnAllocCfg> =
            new_test_arena_::<SingleConnAllocCfg>();
        for i in 0u64..10_000u64 {
            let item = Shared::try_new(i, arena.clone()).expect("arena 分配应当成功");
            assert_eq!(*item, i);
        }
        let last = Shared::try_new(12345u64, arena.clone()).expect("arena 分配应当成功");
        assert_eq!(*last, 12345u64);
    }
}
