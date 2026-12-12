//! 请求 / 事务槽位上的完成源：`RequestAlloc` + 单层 [`mm_ptr::Shared`]。
//!
//! issue `ljsnogard/smux_v1.rs#4` 起，`Tcs_` 不再有**独立的**连接级 arena：它直接
//! 落在连接建立时创建的 `RequestAlloc` 槽位（`BumpListAlloc<BigPage<SegregatedFit>, …>`，
//! 默认 P2K）里，与 pending ring、建流暂存、冷路径 `Vec` 共享同一个生命周期域。
//!
//! - [`ConnArena_`] 就是 [`TrConnAllocCfg::RequestAlloc`] 的别名：纯句柄（一个指针宽），
//!   `Clone` 只增加第一页 Core 的引用计数，最后一个句柄析构时才把所有页归还给页来源；
//! - **完成源用单层 [`mm_ptr::Shared`]**：`Shared::try_new(value, arena.clone())` 把
//!   `SharedInner` 控制块与数据**一起**分在槽位里；`Shared` 句柄自带的 `alloc`
//!   字段持一份槽位克隆来保活。因此：
//!   - 不再需要显式「关闭连接级域」——最后一个强引用 Drop 时 `Shared` 依次
//!     「析构数据 → 用 `alloc` 归还块 → 析构 `alloc`（槽位计数递减）」；
//!   - 没有第二层引用计数、没有自研引用计数头、**零新 unsafe**。
//!
//! # 页大小与开销
//!
//! 页大小由 `TrConnAllocCfg::request_page_size()` 决定，默认 `P2K`（可按配置覆盖）。
//! `SegregatedFit` 保证块释放后按尺寸复用，不会随请求数线性增长；完成源每请求一个、
//! 并发在途数决定峰值页数。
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

use crate::connection::{TrConnAllocCfg, tcs_::TcsInner_};

/// 连接级请求槽位：完成源（[`TcsOf_`]）与其它请求期小对象共享它。
///
/// 它就是 [`TrConnAllocCfg::RequestAlloc`]——实例由 `ChannelRegistry_::new_` 建立，
/// 页来源是连接的 [`TrMuxAllocConfig::PageAlloc`]。
pub(crate) type ConnArena_<C> = <C as TrConnAllocCfg>::RequestAlloc;

/// 请求完成源的 [`Shared`] 句柄：控制块与数据都在连接级 arena 里。
///
/// `T` 是完成源的结果类型；`C` 只用于定位连接配置（从而定位 arena 的页来源
/// 分配器类型）。最后一个强引用 Drop 时 `Shared` 用句柄内的 `alloc` 归还块。
pub(crate) type TcsOf_<T, C> = Shared<TcsInner_<T>, ConnArena_<C>>;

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
    <C::RequestAlloc as crate::connection::TrSlotAlloc>::create_(cfg.page_alloc(), cfg.request_page_size())
        .expect("测试用请求槽位应当可创建")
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
