//! 临时探针：验证 `mm_ptr::Shared` 是否在释放时漏掉「存进控制块的那份分配器句柄」。
//!
//! 只在本 crate 的测试里编译；确认上游行为后决定删除或转为 issue 复现。

#[cfg(test)]
mod tests_ {
    use core::{
        alloc::{AllocError, Allocator, AllocatorClone, Layout},
        ptr::NonNull,
    };
    use std::alloc::Global;
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };

    use smux_core::x_deps::mm_ptr::Shared;

    /// 带存活的句柄计数分配器：每次 `Clone` +1、`Drop` −1。
    struct HandleAlloc_ {
        live_: Arc<AtomicUsize>,
    }

    impl core::fmt::Debug for HandleAlloc_ {
        fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
            f.debug_struct("HandleAlloc_").finish_non_exhaustive()
        }
    }

    impl HandleAlloc_ {
        fn new_() -> (Self, Arc<AtomicUsize>) {
            let live = Arc::new(AtomicUsize::new(1usize));
            (
                HandleAlloc_ {
                    live_: live.clone(),
                },
                live,
            )
        }
    }

    impl Drop for HandleAlloc_ {
        fn drop(&mut self) {
            self.live_.fetch_sub(1usize, Ordering::SeqCst);
        }
    }

    impl Clone for HandleAlloc_ {
        fn clone(&self) -> Self {
            self.live_.fetch_add(1usize, Ordering::SeqCst);
            HandleAlloc_ {
                live_: self.live_.clone(),
            }
        }
    }

    unsafe impl Allocator for HandleAlloc_ {
        fn allocate(&self, layout: Layout) -> Result<NonNull<[u8]>, AllocError> {
            Global.allocate(layout)
        }

        unsafe fn deallocate(&self, ptr: NonNull<u8>, layout: Layout) {
            // SAFETY: 调用方保证 `ptr` 由本分配器按 `layout` 分配；本分配器只是转发 Global。
            unsafe { Global.deallocate(ptr, layout) }
        }
    }

    unsafe impl AllocatorClone for HandleAlloc_ {}

    /// 测试 `Shared` 释放后是否归还控制块里保存的分配器句柄。
    /// - 手段：用带存活计数的分配器造一个 `Shared<u64, _>`，drop 后检查计数。
    /// - 判断：计数应回到 0；若为 1，说明 `SharedInner.alloc_` 没有被析构。
    ///
    /// Test goal: dropping a `Shared` must release the allocator handle stored in its
    /// control block.
    /// - Method: create `Shared<u64, _>` with a handle-counting allocator and check the
    ///   count after drop.
    /// - Assertion: the count returns to 0; 1 means `SharedInner.alloc_` was never
    ///   destructed.
    #[test]
    #[ignore = "已知上游 mm_ptr::Shared 释放时不析构控制块里的分配器句柄；用 `cargo test -- --ignored` 复现"]
    fn shared_releases_stored_allocator_handle_() {
        let (alloc, live) = HandleAlloc_::new_();
        // `Shared::new` 把 `alloc` 移进控制块；此时只应有一份句柄。
        let shared = Shared::new(7u64, alloc);
        assert_eq!(live.load(Ordering::SeqCst), 1usize);
        assert_eq!(*shared, 7u64);
        drop(shared);
        assert_eq!(
            live.load(Ordering::SeqCst),
            0usize,
            "Shared 释放后控制块里的分配器句柄仍未析构（疑似 mm_ptr 泄漏）"
        );
    }
}
