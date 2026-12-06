//! 请求完成源（TaskCompletionSource）：一次控制面请求的异步答复。
//!
//! `main_loop` 处理请求时**不能**直接在调用方的 future 上完成动作（它不在调用方的
//! 栈上），因此请求只携带一个 [`Tcs_`]：调用方 `.await` 它，`main_loop` 处理完后
//! `set_` 结果。这与 C# 的 `TaskCompletionSource` / 一次性 oneshot 同形。
//!
//! # 状态机
//!
//! ```text
//! Pending ──set(v)──► Done(v) ──poll_wait_──► Taken
//!    │
//!    └──abandon_()──► Abandoned ──set(v)──► 丢弃 v（返回 false）
//! ```
//!
//! - `Done` 只在**第一次** `set_` 时成立；重复 `set_` 丢弃新值并返回 `false`。
//! - `Taken` 是「值已经被等待方取走」：之后 `set_` / `poll_wait_` 都不再交出值。
//! - `Abandoned` 由等待 future 的 `Drop` 置上（取消 / 放弃）：`main_loop` 仍会完成
//!   协议动作，只是 `set_` 发现没人要就丢弃结果——**不能**因为没人等就跳过回帧。
//!
//! # 分配：连接级 arena 里的单层 `mm_ptr::Shared`
//!
//! 完成源本体 `TcsInner_<T>` 放在**每连接一个**的连接级 bump arena
//! （[`ConnArena_`]）里，句柄是**单层** [`Shared<TcsInner_<T>, ConnArena_<C>>`]
//! （别名 [`TcsOf_`]）：
//!
//! - `Shared::try_new(value, arena.clone())` 把 `SharedInner` 控制块与数据一起分在
//!   arena 里（`Tcs_::new_` 因此是**同步**的，返回 `Result<_, AllocError>`）；
//! - `Shared` 句柄自带的 `alloc` 字段持一份 arena 克隆，**最后一个句柄 Drop 时**由
//!   `Shared` 依次「析构数据 → 归还块 → 析构 alloc（arena 计数递减）」；连接关闭
//!   因此不需要显式「关闭临时对象域」，也不会出现「域已清盘」这个运行期判空分支；
//! - 每次访问直接解引用 `Shared`（不再有旧临时对象域方案的「视图借用」状态 CAS）。
//!
//! 设计定稿见 GitHub issue `ljsnogard/smux_v1.rs#1`（方案 A″）。
//!
//! # 为什么 `state_` 与 `waker_` 用两把锁
//!
//! 两者各自是独立的短临界区：`set_` 先在状态锁内提交 `Done`，再到 waker 锁里取走
//! 等待者；`poll_wait_` 先看状态、再登记 waker、最后**复检**状态。复检保证
//! 「检查到 `Pending` 之后、登记之前」发生的 `set_` 不会丢唤醒：那一侧取走的是
//! `None`（或旧 waker），而复检会看到 `Done` 并立刻返回 `Ready`。

use core::{
    alloc::AllocError,
    fmt,
    task::{Context, Poll, Waker},
};

use abs_sync::may_break::TrMayBreak;
use mm_ptr::Shared;
use atomic_sync::mutex::preemptive::SpinningMutexOwned;

use crate::{
    connection::{ConnArena_, TcsOf_, TrConnAllocCfg},
    x_deps::{abs_sync, atomic_sync},
};

/// 一次请求的完成源。
///
/// 句柄可克隆：调用方持一份等待，`main_loop` 持一份 `set_`。克隆只增加 `Shared` 的
/// 强引用计数，不复制结果。
///
/// 类型参数 `C` 是连接分配器配置：它只用于定位连接级 arena 的类型（页来源分配器），
/// 因此同一连接内所有完成源共享一个 arena。
pub(crate) struct Tcs_<T, C: TrConnAllocCfg + 'static> {
    /// 完成源本体（连接级 arena 里的 `Shared`，控制块与数据同块）。
    inner_: TcsOf_<T, C>,
}

impl<T, C: TrConnAllocCfg + 'static> Clone for Tcs_<T, C> {
    fn clone(&self) -> Self {
        Tcs_ {
            // 即 `Shared::clone`：强引用计数 +1，并克隆一份 arena 句柄进新句柄的
            // `alloc` 字段（两次原子操作）。
            inner_: Shared::clone(&self.inner_),
        }
    }
}

impl<T, C: TrConnAllocCfg + 'static> fmt::Debug for Tcs_<T, C> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Tcs_")
            .field("state", &self.state_name_())
            .finish()
    }
}

/// 共享的完成源内容。
///
/// 由 [`TcsOf_`] 以 `Shared` 承载；本类型只被 `connection::arena_` 的类型别名与
/// `tcs_` 自己引用，定义成 `pub(crate)` 是为了让别名能写出来。
pub(crate) struct TcsInner_<T> {
    /// 结果状态。
    state_: SpinningMutexOwned<TcsState_<T>>,

    /// 唯一等待者的 waker（每个请求只有一个 API future 在等）。
    waker_: SpinningMutexOwned<Option<Waker>>,
}

/// 完成源的状态。
enum TcsState_<T> {
    /// 还没有结果。
    Pending,

    /// 结果已就绪、尚未被取走。
    Done(T),

    /// 结果已经被等待方取走。
    Taken,

    /// 等待方已经放弃；此后的 `set_` 丢弃结果。
    Abandoned,
}

impl<T, C: TrConnAllocCfg + 'static> Tcs_<T, C> {
    /// 在连接级 arena 里建一个尚未完成的完成源（**同步**分配）。
    ///
    /// [`Shared::try_new`] 把 `TcsInner_` 与 `SharedInner` 控制块一起分在 `arena`
    /// 里，因此句柄自身就保活 arena。
    ///
    /// # Errors
    ///
    /// arena 无法满足「控制块 + 数据」的布局时返回 [`AllocError`]（等价于 OOM /
    /// 页耗尽）。调用方沿用自己的业务错误映射。
    pub(crate) fn new_(arena: &ConnArena_<C>) -> Result<Self, AllocError> {
        let inner_ = Shared::try_new(
            TcsInner_ {
                state_: SpinningMutexOwned::new_owned(TcsState_::Pending),
                waker_: SpinningMutexOwned::new_owned(Option::None),
            },
            // `A = BumpListAlloc<…>`：`SharedInner` 控制块也分在同一个 arena 里。
            arena.clone(),
        )?;
        Result::Ok(Tcs_ { inner_ })
    }

    /// 提交结果；返回 `false` 表示等待方已放弃 / 值已被取走，结果被丢弃。
    ///
    /// 本方法不唤醒、不 `await`；唤醒在锁外做。重复调用是安全的（第二次起返回
    /// `false`），因此 `main_loop` 不必额外记录“是否已答复”。
    pub(crate) fn set_(&self, value: T) -> bool {
        let inner: &TcsInner_<T> = &self.inner_;
        let accepted = {
            let mut session = inner.state_.lock_session();
            let mut guard = session
                .lock()
                .wait_or(|| unreachable!("不可取消的自旋锁不会以取消告终"));
            if matches!(&*guard, TcsState_::Pending) {
                *guard = TcsState_::Done(value);
                true
            } else {
                // `value` 随函数结束被丢弃（已放弃 / 已取走 / 重复完成）。
                false
            }
        };
        if accepted {
            Self::wake_waiter_(inner);
        }
        accepted
    }

    /// 等结果：`Ready(Some(v))` 取到值，`Ready(None)` 表示已被放弃。
    ///
    /// 登记 waker 之后**复检**状态，因此不会丢唤醒（见模块文档）。
    pub(crate) fn poll_wait_(&self, cx: &mut Context<'_>) -> Poll<Option<T>> {
        let inner: &TcsInner_<T> = &self.inner_;
        if let Option::Some(value) = Self::take_done_(inner) {
            return Poll::Ready(Option::Some(value));
        }
        if Self::is_finished_(inner) {
            return Poll::Ready(Option::None);
        }
        Self::register_waker_(inner, cx);
        if let Option::Some(value) = Self::take_done_(inner) {
            return Poll::Ready(Option::Some(value));
        }
        if Self::is_finished_(inner) {
            return Poll::Ready(Option::None);
        }
        Poll::Pending
    }

    /// 等待方放弃：把 `Pending` 置为 `Abandoned`，并清掉已登记的 waker。
    ///
    /// 已 `Done` 的结果保持原样（随最后一个句柄一起释放）；这样“先取到值、再丢弃
    /// future”不会把值提前丢掉。
    pub(crate) fn abandon_(&self) {
        let inner: &TcsInner_<T> = &self.inner_;
        let changed = {
            let mut session = inner.state_.lock_session();
            let mut guard = session
                .lock()
                .wait_or(|| unreachable!("不可取消的自旋锁不会以取消告终"));
            if matches!(&*guard, TcsState_::Pending) {
                *guard = TcsState_::Abandoned;
                true
            } else {
                false
            }
        };
        if changed {
            Self::clear_waker_(inner);
        }
    }

    /// 是否已经没有可交付的结果（已被取走或已被放弃）。
    fn is_finished_(inner: &TcsInner_<T>) -> bool {
        let mut session = inner.state_.lock_session();
        let guard = session
            .lock()
            .wait_or(|| unreachable!("不可取消的自旋锁不会以取消告终"));
        matches!(&*guard, TcsState_::Taken | TcsState_::Abandoned)
    }

    /// 等待方是否已经放弃。
    pub(crate) fn is_abandoned_(&self) -> bool {
        let inner: &TcsInner_<T> = &self.inner_;
        let mut session = inner.state_.lock_session();
        let guard = session
            .lock()
            .wait_or(|| unreachable!("不可取消的自旋锁不会以取消告终"));
        matches!(&*guard, TcsState_::Abandoned)
    }

    /// 取走已就绪的结果（`Done -> Taken`）。
    fn take_done_(inner: &TcsInner_<T>) -> Option<T> {
        let mut session = inner.state_.lock_session();
        let mut guard = session
            .lock()
            .wait_or(|| unreachable!("不可取消的自旋锁不会以取消告终"));
        if matches!(&*guard, TcsState_::Done(_)) {
            match core::mem::replace(&mut *guard, TcsState_::Taken) {
                TcsState_::Done(value) => Option::Some(value),
                _ => unreachable!("刚确认过状态是 Done"),
            }
        } else {
            Option::None
        }
    }

    /// 登记等待者（同一个 waker 不重复 clone）。
    fn register_waker_(inner: &TcsInner_<T>, cx: &mut Context<'_>) {
        let mut session = inner.waker_.lock_session();
        let mut guard = session
            .lock()
            .wait_or(|| unreachable!("不可取消的自旋锁不会以取消告终"));
        let stale = match guard.as_ref() {
            Option::Some(old) => !old.will_wake(cx.waker()),
            Option::None => true,
        };
        if stale {
            *guard = Option::Some(cx.waker().clone());
        }
    }

    /// 取走并唤醒等待者（锁外 `wake`）。
    fn wake_waiter_(inner: &TcsInner_<T>) {
        let waker = {
            let mut session = inner.waker_.lock_session();
            let mut guard = session
                .lock()
                .wait_or(|| unreachable!("不可取消的自旋锁不会以取消告终"));
            guard.take()
        };
        if let Option::Some(waker) = waker {
            waker.wake();
        }
    }

    /// 丢弃已登记的等待者（放弃路径不需要再唤醒它）。
    fn clear_waker_(inner: &TcsInner_<T>) {
        let mut session = inner.waker_.lock_session();
        let mut guard = session
            .lock()
            .wait_or(|| unreachable!("不可取消的自旋锁不会以取消告终"));
        *guard = Option::None;
    }

    /// 状态名（仅用于 `Debug`；不要求 `T: Debug`）。
    fn state_name_(&self) -> &'static str {
        let inner: &TcsInner_<T> = &self.inner_;
        let mut session = inner.state_.lock_session();
        let guard = session
            .lock()
            .wait_or(|| unreachable!("不可取消的自旋锁不会以取消告终"));
        match &*guard {
            TcsState_::Pending => "pending",
            TcsState_::Done(_) => "done",
            TcsState_::Taken => "taken",
            TcsState_::Abandoned => "abandoned",
        }
    }
}

/// 等待守卫：等待 future 被丢弃时自动 [`Tcs_::abandon_`]。
///
/// API future 在提交请求后把等待句柄包进本守卫：调用方取消 / 丢弃 future 时，
/// `main_loop` 仍会完成协议动作，但 `set_` 会发现没人要而丢弃结果——不会把结果
/// 泄漏到已放弃的等待方，也不会让 `main_loop` 卡在答复上。
pub(crate) struct TcsAbandonGuard_<'a, T, C: TrConnAllocCfg + 'static> {
    /// 被守卫的等待句柄。
    tcs_: &'a Tcs_<T, C>,
}

impl<'a, T, C: TrConnAllocCfg + 'static> TcsAbandonGuard_<'a, T, C> {
    /// 守卫一个等待句柄。
    pub(crate) fn new_(tcs_: &'a Tcs_<T, C>) -> Self {
        TcsAbandonGuard_ { tcs_ }
    }
}

impl<T, C: TrConnAllocCfg + 'static> Drop for TcsAbandonGuard_<'_, T, C> {
    fn drop(&mut self) {
        self.tcs_.abandon_();
    }
}

#[cfg(test)]
mod tests_ {
    use alloc::alloc::Global;
    use std::{
        sync::{
            Arc,
            atomic::{AtomicUsize, Ordering},
        },
        task::{Context, Wake},
    };

    use super::*;
    use crate::connection::{SingleConnAllocCfg, new_test_arena_};

    /// 测试用的具体连接配置：所有用途回落到同一个内建分配器。
    type TestCfg_ = SingleConnAllocCfg;

    /// 计数唤醒器：统计 `wake` 次数，用于断言确实被唤醒。
    struct CountingWake_ {
        count_: AtomicUsize,
    }

    impl Wake for CountingWake_ {
        fn wake(self: Arc<Self>) {
            self.count_.fetch_add(1usize, Ordering::SeqCst);
        }

        fn wake_by_ref(self: &Arc<Self>) {
            self.count_.fetch_add(1usize, Ordering::SeqCst);
        }
    }

    /// 造一个计数 waker 与它的计数句柄。
    fn counting_waker_() -> (Waker, Arc<CountingWake_>) {
        let probe = Arc::new(CountingWake_ {
            count_: AtomicUsize::new(0usize),
        });
        (Waker::from(probe.clone()), probe)
    }

    /// 在测试 arena 里建一个完成源。
    fn new_tcs_<T>(arena: &ConnArena_<TestCfg_>) -> Tcs_<T, TestCfg_> {
        Tcs_::new_(arena).expect("测试 arena 应当可用")
    }

    /// 测试 `set_` 之后 `poll_wait_` 取到值，且第二次 poll 不再交出。
    /// - 手段：建 `Tcs_<u32>`，`set_(7)` 后用固定 waker 的 `Context` poll 两次。
    /// - 判断：第一次返回 `Ready(Some(7))`；第二次返回 `Ready(None)`（已 `Taken`）。
    ///
    /// Test goal: a set value is observed once, then the source reports "taken".
    /// Method: build a `Tcs_<u32>`, `set_(7)`, then poll twice with a fixed waker.
    /// Assertion: first poll is `Ready(Some(7))`; second is `Ready(None)`.
    #[test]
    fn tcs_set_then_poll_takes_value_once_() {
        let arena = new_test_arena_::<TestCfg_>();
        let tcs = new_tcs_::<u32>(&arena);
        let (waker, _probe) = counting_waker_();
        let mut cx = Context::from_waker(&waker);

        assert!(tcs.set_(7u32));
        assert!(matches!(
            tcs.poll_wait_(&mut cx),
            Poll::Ready(Option::Some(7u32))
        ));
        assert!(matches!(tcs.poll_wait_(&mut cx), Poll::Ready(Option::None)));
    }

    /// 测试等待者在 `Pending` 时登记，`set_` 之后被唤醒并能取到值。
    /// - 手段：新建 `Tcs_`，先 poll 一次（应为 `Pending` 且登记 waker），再 `set_(9)`，
    ///   最后重新 poll。
    /// - 判断：首次 `Pending`；`set_` 使唤醒计数增加；末次 `Ready(Some(9))`。
    ///
    /// Test goal: a pending waiter is woken by `set_` and then receives the value.
    /// Method: poll once (expect `Pending`, registering the waker), `set_(9)`, poll again.
    /// Assertion: `Pending` first; wake count increases; `Ready(Some(9))` last.
    #[test]
    fn tcs_set_wakes_pending_waiter_() {
        let arena = new_test_arena_::<TestCfg_>();
        let tcs = new_tcs_::<u32>(&arena);
        let (waker, probe) = counting_waker_();
        let mut cx = Context::from_waker(&waker);

        assert!(tcs.poll_wait_(&mut cx).is_pending());
        assert!(tcs.set_(9u32));
        assert_eq!(probe.count_.load(Ordering::SeqCst), 1usize);
        assert!(matches!(
            tcs.poll_wait_(&mut cx),
            Poll::Ready(Option::Some(9u32))
        ));
    }

    /// 测试放弃之后 `set_` 丢弃结果、返回 `false`，且值被 drop。
    /// - 手段：`Tcs_<DropProbe_>`，先 `abandon_()` 再 `set_(probe)`。
    /// - 判断：`set_` 返回 `false`；`is_abandoned_()` 为真；probe 的 drop 计数为 1。
    ///
    /// Test goal: after abandonment a set value is dropped and reported as rejected.
    /// Method: `Tcs_<DropProbe_>`, call `abandon_()` then `set_(probe)`.
    /// Assertion: `set_` returns false; `is_abandoned_` is true; drop count is 1.
    #[test]
    fn tcs_abandon_drops_late_value_() {
        struct DropProbe_ {
            count_: Shared<AtomicUsize, Global>,
        }
        impl Drop for DropProbe_ {
            fn drop(&mut self) {
                self.count_.fetch_add(1usize, Ordering::SeqCst);
            }
        }

        let count = Shared::new(AtomicUsize::new(0usize), Global);
        let arena = new_test_arena_::<TestCfg_>();
        let tcs = new_tcs_::<DropProbe_>(&arena);
        tcs.abandon_();
        assert!(!tcs.set_(DropProbe_ {
            count_: count.clone(),
        }));
        assert!(tcs.is_abandoned_());
        assert_eq!(count.load(Ordering::SeqCst), 1usize);
    }

    /// 测试克隆句柄共享同一个完成源：一份 `set_`，另一份取到值。
    /// - 手段：`clone()` 出两份，在副本上 `set_(11)`，在原句柄上 poll。
    /// - 判断：poll 返回 `Ready(Some(11))`；重复 `set_` 返回 `false`。
    ///
    /// Test goal: cloned handles share one source.
    /// Method: clone the handle, `set_(11)` through the clone, poll the original.
    /// Assertion: `Ready(Some(11))`; a second `set_` returns false.
    #[test]
    fn tcs_clone_shares_state_() {
        let arena = new_test_arena_::<TestCfg_>();
        let tcs = new_tcs_::<u32>(&arena);
        let other = tcs.clone();
        let (waker, _probe) = counting_waker_();
        let mut cx = Context::from_waker(&waker);

        assert!(other.set_(11u32));
        assert!(!other.set_(12u32));
        assert!(matches!(
            tcs.poll_wait_(&mut cx),
            Poll::Ready(Option::Some(11u32))
        ));
    }

    /// 测试等待守卫在 `Drop` 时放弃完成源。
    /// - 手段：`TcsAbandonGuard_::new_(&tcs)` 放进一个块，块结束时守卫析构。
    /// - 判断：`is_abandoned_()` 为真；随后 `set_(1)` 返回 `false`。
    ///
    /// Test goal: the wait guard abandons the source when dropped.
    /// Method: create `TcsAbandonGuard_::new_(&tcs)` inside a block so it drops at
    /// the end of the block.
    /// Assertion: `is_abandoned_()` is true; a later `set_(1)` returns false.
    #[test]
    fn tcs_abandon_guard_abandons_on_drop_() {
        let arena = new_test_arena_::<TestCfg_>();
        let tcs = new_tcs_::<u32>(&arena);
        {
            let _guard = TcsAbandonGuard_::new_(&tcs);
        }
        assert!(tcs.is_abandoned_());
        assert!(!tcs.set_(1u32));
    }

    /// 测试 `set_` 之后再 `abandon_` 不会丢掉已就绪的值。
    /// - 手段：`set_(13)` 后 `abandon_()`，再 poll。
    /// - 判断：`is_abandoned_()` 为假；poll 返回 `Ready(Some(13))`。
    ///
    /// Test goal: abandoning after completion keeps the ready value.
    /// Method: `set_(13)`, then `abandon_()`, then poll.
    /// Assertion: not abandoned; `Ready(Some(13))`.
    #[test]
    fn tcs_abandon_after_set_keeps_value_() {
        let arena = new_test_arena_::<TestCfg_>();
        let tcs = new_tcs_::<u32>(&arena);
        let (waker, _probe) = counting_waker_();
        let mut cx = Context::from_waker(&waker);

        assert!(tcs.set_(13u32));
        tcs.abandon_();
        assert!(!tcs.is_abandoned_());
        assert!(matches!(
            tcs.poll_wait_(&mut cx),
            Poll::Ready(Option::Some(13u32))
        ));
    }

    /// 测试 `Tcs_` 在外部 arena 句柄析构后仍然可用：`Shared` 的 `alloc` 字段保活 arena。
    /// - 手段：建 arena 与完成源后 `drop(arena)`，再 `set_(21)` 并 poll。
    /// - 判断：`set_` 为真；poll 返回 `Ready(Some(21))`；过程不 panic、不 UAF。
    ///
    /// Test goal: a `Tcs_` keeps working after the outer arena handle is dropped: the
    /// `Shared`'s `alloc` field keeps the arena alive.
    /// Method: build an arena and a source, `drop(arena)`, then `set_(21)` and poll.
    /// Assertion: `set_` is true; poll is `Ready(Some(21))`; no panic and no UAF.
    #[test]
    fn tcs_survives_arena_handle_drop_() {
        let arena = new_test_arena_::<TestCfg_>();
        let tcs = new_tcs_::<u32>(&arena);
        let (waker, _probe) = counting_waker_();
        let mut cx = Context::from_waker(&waker);

        drop(arena);
        assert!(tcs.set_(21u32));
        assert!(matches!(
            tcs.poll_wait_(&mut cx),
            Poll::Ready(Option::Some(21u32))
        ));
    }

    /// 测试跨线程完成：一个线程 `set_`，另一个线程的等待 future 被唤醒并取到值。
    /// - 手段：主线程在 `futures::executor::block_on` 里 poll 完成源（先是
    ///   `Pending`），工作线程让出一次后 `set_(99)` 并通过 channel 回报结果。
    /// - 判断：主线程最终取到 `Some(99)`；`set_` 返回 `true`；无死锁、无超时。
    ///
    /// Test goal: a `set_` on another thread wakes the waiter and delivers the value.
    /// - Method: the main thread polls the source inside `futures::executor::block_on`
    ///   (initially `Pending`) while a worker thread yields once, then calls `set_(99)`
    ///   and reports the `set_` result through a std channel.
    /// - Assertion: the main thread receives `Some(99)`; `set_` returns true; no
    ///   deadlock and no timeout.
    #[test]
    fn tcs_cross_thread_set_wakes_waiter_() {
        let arena = new_test_arena_::<TestCfg_>();
        let tcs = new_tcs_::<u64>(&arena);
        let setter = tcs.clone();
        let (done_tx, done_rx) = std::sync::mpsc::channel::<bool>();
        let handle = std::thread::spawn(move || {
            std::thread::yield_now();
            let accepted = setter.set_(99u64);
            let _ = done_tx.send(accepted);
        });

        let value = futures::executor::block_on(core::future::poll_fn(|cx| tcs.poll_wait_(cx)));
        assert_eq!(value, Option::Some(99u64));
        assert!(done_rx.recv().expect("setter 线程应当回报结果"));
        handle.join().expect("setter 线程不应 panic");
    }
}
