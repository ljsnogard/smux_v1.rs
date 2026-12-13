//! 临时探针：`BumpListAlloc` 在最后一个句柄 drop 时是否归还首页 / 追加页。
//!
//! 用「记录分配与释放字节」的后端分配器，直接看 live 是否归零；若首页不归还，
//! `drop(bump)` 后 live 仍大于 0。

#[cfg(test)]
mod tests_ {
    use core::{
        alloc::{AllocError, Allocator, AllocatorClone, Layout},
        ptr::NonNull,
    };
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };

    use bumplist_alloc::{BigPage, BumpListAlloc, PageSize, SegregatedFit};

    struct CountAlloc_ {
        live_: Arc<AtomicUsize>,
        peak_: Arc<AtomicUsize>,
    }

    impl CountAlloc_ {
        fn new_() -> (Self, Arc<AtomicUsize>, Arc<AtomicUsize>) {
            let live = Arc::new(AtomicUsize::new(1usize));
            let peak = Arc::new(AtomicUsize::new(1usize));
            (
                CountAlloc_ {
                    live_: live.clone(),
                    peak_: peak.clone(),
                },
                live,
                peak,
            )
        }
    }

    impl Drop for CountAlloc_ {
        fn drop(&mut self) {
            self.live_.fetch_sub(1usize, Ordering::SeqCst);
        }
    }

    impl Clone for CountAlloc_ {
        fn clone(&self) -> Self {
            self.live_.fetch_add(1usize, Ordering::SeqCst);
            CountAlloc_ {
                live_: self.live_.clone(),
                peak_: self.peak_.clone(),
            }
        }
    }

    unsafe impl Allocator for CountAlloc_ {
        fn allocate(&self, layout: Layout) -> Result<NonNull<[u8]>, AllocError> {
            let out = std::alloc::System.allocate(layout)?;
            let live = self.live_.fetch_add(1usize, Ordering::SeqCst) + 1usize;
            self.peak_.fetch_max(live, Ordering::SeqCst);
            Result::Ok(out)
        }

        unsafe fn deallocate(&self, ptr: NonNull<u8>, layout: Layout) {
            self.live_.fetch_sub(1usize, Ordering::SeqCst);
            // SAFETY: 调用方保证 `ptr`/`layout` 来自本分配器。
            unsafe { std::alloc::System.deallocate(ptr, layout) }
        }
    }

    unsafe impl AllocatorClone for CountAlloc_ {}

    /// 测试 `BumpListAlloc` 在 drop 时归还首页。
    /// - 手段：用计数分配器建一个 P2K `BigPage<SegregatedFit>`，分配并释放一个
    ///   小对象，然后 drop allocator；比较 drop 前后的 live 句柄数。
    /// - 判断：drop 后 live 回到 1（只剩测试持有的原始计数句柄）；若 >1，说明首页
    ///   （或某个页）没有归还。
    ///
    /// Test goal: `BumpListAlloc` returns its first page when the last handle drops.
    /// - Method: build a P2K `BigPage<SegregatedFit>` over a counting allocator,
    ///   allocate/free one small object, then drop the allocator and compare the live
    ///   handle count.
    /// - Assertion: after drop the count is 1 (only the test's own counter handle);
    ///   >1 means the first (or another) page was not returned.
    #[test]
    fn bump_returns_pages_on_drop_() {
        let (backend, live, _peak) = CountAlloc_::new_();
        let bump =
            BumpListAlloc::with_policy::<BigPage<SegregatedFit>>(backend.clone(), PageSize::P2K)
                .expect("P2K 首页应当可分配");
        let layout = Layout::new::<[u8; 64usize]>();
        let block = bump.allocate(layout).expect("页内小块应当可分配");
        // SAFETY: 块来自本 allocator 且布局相同。
        unsafe { bump.deallocate(block.cast(), layout) };
        assert!(live.load(Ordering::SeqCst) > 1usize, "分配器应当已申请首页");
        drop(bump);
        assert_eq!(
            live.load(Ordering::SeqCst),
            1usize,
            "drop 后仍有页未归还（首页/追加页未释放）"
        );
    }
}
