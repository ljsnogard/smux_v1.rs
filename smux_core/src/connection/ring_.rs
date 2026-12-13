//! 子流收发环的型号与构建。
//!
//! 上游把 `buffex::circular_buff` 换成了 [`buffex::ring`]：环本体 [`Ring`] 持有缓冲
//! 与 park 原语，`split` 出来的读端 [`RingReader`] / 写端 [`RingWriter`] 各自通过一个
//! **智能指针**访问同一条环（[`Ring::split_unchecked`]）。
//!
//! 本模块把「环内存」「环的共享句柄」与「环的构建入口」都收敛成**类型无关**的固定
//! 类型：`accept` 与握手产物交出的任何智能指针 `P`，进来之后都只剩三种角色。
//!
//! # 三个角色
//!
//! ```text
//! MuxChanBuff_        ring 的存储视图 + 「释放 P」的擦除 vtable（类型无关）
//! ErasedRing_         RingWriter / RingReader 的 S：指向那块分配的共享句柄（类型无关）
//! MuxChanBuffOwnedBy<P>  建环入口的包装：视图 + P（零分配，只在入口出现一次）
//! ```
//!
//! # 一次分配：控制块 + 环 + P 同处一块
//!
//! [`Ring`] 的存储 `B` 就是 [`MuxChanBuff_`]（类型无关），而 `P` 与 `Ring`、引用计数
//! 控制块一起放在**同一块分配**里（[`RingBlock_`]）。因此：
//!
//! - 造环本身只有**一次**堆分配——就是这一块，`P` 是它的一部分；
//! - `RingWriter` / `RingReader` 的第一个泛型参数 `S` 也不再另起一次分配：它就是指向
//!   那块内存的 [`ErasedRing_`]；
//! - 「`P` 是什么」只活在两处：`P` 在这个块里的位置，以及 `drop_owner_` 这一个函数
//!   ――[`MuxChanBuff_`] 里存一份、建环时给 [`ErasedRing_`] 记一份，两者是同一个单态化
//!   实例。
//!
//! # 释放顺序
//!
//! [`ErasedRing_`] 的引用计数归零时：先从 `P` 取出它自己的分配器（块就是用那个分配器
//! 分配的，释放它还得靠它），再释放 `P`，然后放下 [`Ring`]，最后归还块内存。
//! [`MuxChanBuff_`] **不实现 `Drop`**：它是视图，同一个块里可能有多份（环内一份、句柄
//! 一份），由谁持有块谁负责释放，否则会重复释放 `P`。
//!
//! # 容量约束
//!
//! [`Ring::check_buffer_size`] 要求容量落在 `[1, MAX]` 区间内；容量来自调用方交出的
//! 那块内存，因此构建失败只会是**配置错误**，由调用方决定如何处理。

use core::{
    alloc::{AllocatorClone, Layout},
    borrow::{Borrow, BorrowMut},
    mem::{ManuallyDrop, MaybeUninit, offset_of},
    ops::{Deref, DerefMut},
    ptr::NonNull,
    sync::atomic::{AtomicUsize, Ordering},
};

use abs_mm::res_man::{TrAllocBy, TrBoxed, TrUnique};
use buffex::ring::{Ring, RingReader, RingWriter};

use crate::x_deps::abs_mm;

//-- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ----
// 类型无关的半部：S 与 B 都是 MuxChanBuff_ / ErasedRing_，没有类型参数
// -- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ----

/// 子流**发送**半边的环端类型（写端）。
///
/// `S = `[`ErasedRing_`]、`B = `[`MuxChanBuff_`] 都是固定类型：谁拥有那块内存、用的是
/// 哪种智能指针，一律不进类型。
pub type BufferedTx = RingWriter<ErasedRing_, MuxChanBuff_, u8>;

/// 子流**接收**半边的环端类型（读端）。
pub type BufferedRx = RingReader<ErasedRing_, MuxChanBuff_, u8>;

/// 一条子流收发环的两个半部：`(写端, 读端)`，共享同一条 [`Ring`]。
pub type BufferedChannel = (BufferedTx, BufferedRx);

// 说明：全被动环（[`BufferedTx`]）的 `TrBuffTryFlush` / `TrBuffFlush` 由**上游**
// `buffex` 为 `RingWriter` 实现（对纯内存环：`try_flush` 恒等成功、`close` 转发
// `RingWriter::close`，从而唤醒 park 在环读端上的排空方）。trait 定义在 `abs_buff`，
// 本 crate 无法为外部类型实现外部 trait（孤儿规则），因此这里不再重复实现。

//-- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ----
// 环的存储：一块缓冲区视图 + 释放其拥有者 P 的擦除 vtable
// -- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ----

/// 环存储的**类型无关**形态：缓冲区视图 + 「释放拥有者 `P`」的擦除 vtable。
///
/// 它就是 [`Ring`] 的存储 `B`；凡是交给连接的智能指针，进来之后一律以它出现。
///
/// # 它不拥有任何东西
///
/// - 缓冲区由某个智能指针 `P` 拥有，`P` 与 [`Ring`] 同在 [`RingBlock_`] 那一块分配里；
/// - 本类型**不实现 `Drop`**：同一个块里它可能有多份（环内一份、句柄一份），释放 `P`
///   的唯一触发点是持有块的 [`ErasedRing_`]。
///
/// `drop_owner_` 是唯一被 `P` 单态化的地方，参数是 **`P` 自身的地址**。
pub struct MuxChanBuff_ {
    /// 指向 `capacity` 个未初始化字节的切片指针。
    ///
    /// 用胖指针而不是「裸指针 + 长度」两个字段：长度不可能与指针失去同步，也省掉一处
    /// 手工维护。元素是 `u8`（对齐为 1），因此布局只由长度决定。
    buffer_: NonNull<[MaybeUninit<u8>]>,
    /// 释放拥有这块缓冲区的那个 `P`（参数是 `P` 的地址）。
    ///
    /// 参数为什么不直接是块首地址：本类型内联在 [`Ring`] 里，从它自己算不回块首；而
    /// 调用方（[`ErasedRing_`]）拿得到 `P` 在块里的地址。
    drop_owner_: unsafe fn(NonNull<()>),
}

impl MuxChanBuff_ {
    /// 由「某个 `P` 的缓冲区视图」造出擦除句柄。
    fn new_<P>(buffer: NonNull<[MaybeUninit<u8>]>) -> Self
    where
        P: TrUnique<Item = [MaybeUninit<u8>]>,
    {
        MuxChanBuff_ {
            buffer_: buffer,
            drop_owner_: drop_owner_::<P>,
        }
    }

    /// 由一块缓冲区切片直接造出视图（不绑定任何 `P` 的释放语义）。
    ///
    /// 仅供 [`MuxChanBuffOwnedBy`] 这类「自己持有 `P`」的包装使用。
    const fn from_slice_(slice: &mut [MaybeUninit<u8>]) -> Self {
        MuxChanBuff_ {
            buffer_: NonNull::from_mut(slice),
            drop_owner_: no_drop_owner_,
        }
    }

    /// 容量（`MaybeUninit<u8>` 的个数）。
    fn capacity_(&self) -> usize {
        self.buffer_.len()
    }

    /// 借出为共享切片。
    fn as_slice_(&self) -> &[MaybeUninit<u8>] {
        // SAFETY: `buffer_` 由构造方保证指向 `capacity_()` 个 `MaybeUninit<u8>`，且整块
        // 缓冲区由那个 `P` 独占；`&self` 借用期间不存在 `&mut self`（`as_mut_slice_`
        // 要求 `&mut self`），故按切片读安全。
        unsafe { self.buffer_.as_ref() }
    }

    /// 借出为独占切片。
    fn as_mut_slice_(&mut self) -> &mut [MaybeUninit<u8>] {
        // SAFETY: 同 `as_slice_`；`&mut self` 额外保证此刻没有别的借用存在。
        unsafe { self.buffer_.as_mut() }
    }
}

/// 「没有拥有者」的 `drop_owner_`：仅用于纯视图实例（释放由持有 `P` 的那一方负责）。
///
/// # Safety
///
/// 调用它说明有人把纯视图当成了拥有者，属于逻辑错误；这里 `unreachable!` 而不是静默
/// 忽略，是为了让错误立刻可见。
unsafe fn no_drop_owner_(_owner: NonNull<()>) {
    unreachable!("纯视图不负责释放任何东西：拥有者由持有它的那一方释放")
}

impl Deref for MuxChanBuff_ {
    type Target = [MaybeUninit<u8>];

    fn deref(&self) -> &Self::Target {
        self.as_slice_()
    }
}

impl DerefMut for MuxChanBuff_ {
    fn deref_mut(&mut self) -> &mut Self::Target {
        self.as_mut_slice_()
    }
}

impl Borrow<[MaybeUninit<u8>]> for MuxChanBuff_ {
    fn borrow(&self) -> &[MaybeUninit<u8>] {
        self.as_slice_()
    }
}

impl BorrowMut<[MaybeUninit<u8>]> for MuxChanBuff_ {
    fn borrow_mut(&mut self) -> &mut [MaybeUninit<u8>] {
        self.as_mut_slice_()
    }
}

impl TrBoxed for MuxChanBuff_ {
    type Item = [MaybeUninit<u8>];
}

// /// [`MuxChanBuff_`] 的占位分配器：它自己**不分配**（缓冲区与块都由 `P` 的分配器负责），
// /// 但上游 `TrBoxed` 要求有个 `Alloc` 关联类型。
// ///
// /// 任何真正调用它的人都会 panic——这不是缺陷，而是「谁拥有谁释放」这条约定的哨兵：
// /// 需要分配器时应当去问块里那个 `P`。
// #[derive(Clone, Copy, Debug, Default)]
// pub struct NoAlloc_;
//
// // SAFETY: 零大小、无状态；两个方法都是「走错门」的哨兵。
// unsafe impl Allocator for NoAlloc_ {
//     fn allocate(&self, _layout: Layout) -> Result<NonNull<[u8]>, AllocError> {
//         unreachable!("MuxChanBuff_ 自己不做分配：缓冲区与块都由 P 的分配器负责")
//     }
//
//     unsafe fn deallocate(&self, _ptr: NonNull<u8>, _layout: Layout) {
//         unreachable!("MuxChanBuff_ 自己不做释放：释放 P 走它的 drop vtable")
//     }
// }
//
// // SAFETY: 零大小、可平凡克隆。
// unsafe impl AllocatorClone for NoAlloc_ {}

// SAFETY: `Send`——本类型只有「指向某块缓冲区的裸指针 + 一个纯函数指针」，没有内部
// 可变性，也不拥有任何东西；块的所有权在 `ErasedRing_` 里，那里另行约束了 `P: Send`。
// 没有这条 impl，连接级帧暂存环的存储就无法跨线程搬进循环。
unsafe impl Send for MuxChanBuff_ {}

// SAFETY: `Sync`——`&MuxChanBuff_` 只暴露 `&[MaybeUninit<u8>]`（经 `Deref` / `Borrow`），
// 写入路径全部要求 `&mut self`；`drop_owner_` 是纯函数指针，不含数据。
unsafe impl Sync for MuxChanBuff_ {}

/// 释放 `owner` 指向的那个 `P`。
///
/// # Safety
///
/// `owner` 必须指向一块**有效、已初始化、且尚未被释放**的 `P`；调用方还要保证此后
/// 不再以任何方式使用它。
unsafe fn drop_owner_<P>(owner: NonNull<()>)
where
    P: TrUnique<Item = [MaybeUninit<u8>]>,
{
    // SAFETY: 由调用方保证（见 `# Safety`）。
    unsafe { owner.cast::<P>().as_ptr().drop_in_place() };
}

//-- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ----
// 建环入口的包装：视图 + P（零分配）
// -- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ----

/// 一个**由智能指针 `P` 拥有**的 ring 缓冲区。
///
/// 这是「调用方交给连接」的标准形态（`MuxConnection::new` 的帧暂存缓冲就是它）。
/// 构造它**零堆分配**——`P` 就内联在结构里；连接随后把它整个搬进 [`RingBlock_`]
/// （那一步才发生唯一一次分配，且 `P` 是那块的一部分）。
///
/// 它只在**入口**出现：进了连接之后一律以 [`MuxChanBuff_`] / [`ErasedRing_`] 的形式
/// 流动，因此内部签名里看不到 `P`。
pub struct MuxChanBuffOwnedBy<P>
where
    P: TrAllocBy + TrUnique<Item = [MaybeUninit<u8>]>,
{
    /// 缓冲区视图。
    chan_buff_: MuxChanBuff_,
    /// 真正拥有这块缓冲区的智能指针。
    owner_ptr_: P,
}

impl<P> MuxChanBuffOwnedBy<P>
where
    P: TrAllocBy + TrUnique<Item = [MaybeUninit<u8>]>,
{
    /// 由智能指针 `P` 造出「视图 + 拥有者」（零堆分配）。
    pub fn new(mut owner_ptr: P) -> Self {
        MuxChanBuffOwnedBy {
            chan_buff_: MuxChanBuff_::from_slice_(owner_ptr.deref_mut()),
            owner_ptr_: owner_ptr,
        }
    }

    /// 取出类型无关的缓冲区视图。
    pub const fn as_buff(&self) -> &MuxChanBuff_ {
        &self.chan_buff_
    }

    /// 取出类型无关的缓冲区视图（可变）。
    pub const fn as_buff_mut(&mut self) -> &mut MuxChanBuff_ {
        &mut self.chan_buff_
    }

    /// 容量（`MaybeUninit<u8>` 的个数）。
    pub fn capacity(&self) -> usize {
        self.chan_buff_.capacity_()
    }

    /// 拆成「缓冲区视图」与「拥有者」，供建环路径使用。
    pub fn into_owner_(self) -> P {
        self.owner_ptr_
    }
}

impl<P> Deref for MuxChanBuffOwnedBy<P>
where
    P: TrAllocBy + TrUnique<Item = [MaybeUninit<u8>]>,
{
    type Target = [MaybeUninit<u8>];

    fn deref(&self) -> &Self::Target {
        self.chan_buff_.as_slice_()
    }
}

impl<P> DerefMut for MuxChanBuffOwnedBy<P>
where
    P: TrAllocBy + TrUnique<Item = [MaybeUninit<u8>]>,
{
    fn deref_mut(&mut self) -> &mut Self::Target {
        self.chan_buff_.as_mut_slice_()
    }
}

impl<P> Borrow<[MaybeUninit<u8>]> for MuxChanBuffOwnedBy<P>
where
    P: TrAllocBy + TrUnique<Item = [MaybeUninit<u8>]>,
{
    fn borrow(&self) -> &[MaybeUninit<u8>] {
        self.chan_buff_.as_slice_()
    }
}

impl<P> BorrowMut<[MaybeUninit<u8>]> for MuxChanBuffOwnedBy<P>
where
    P: TrAllocBy + TrUnique<Item = [MaybeUninit<u8>]>,
{
    fn borrow_mut(&mut self) -> &mut [MaybeUninit<u8>] {
        self.chan_buff_.as_mut_slice_()
    }
}

impl<P> TrAllocBy for MuxChanBuffOwnedBy<P>
where
    P: TrAllocBy + TrUnique<Item = [MaybeUninit<u8>]>,
{
    type Alloc = <P as TrAllocBy>::Alloc;

    fn mem_alloc(&self) -> &Self::Alloc {
        self.owner_ptr_.mem_alloc()
    }
}

impl<P> TrBoxed for MuxChanBuffOwnedBy<P>
where
    P: TrAllocBy + TrUnique<Item = [MaybeUninit<u8>]>,
{
    type Item = [MaybeUninit<u8>];
}

impl<P> TrUnique for MuxChanBuffOwnedBy<P>
where
    P: TrAllocBy + TrUnique<Item = [MaybeUninit<u8>]>,
{}

//-- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ----
// 块：控制块 + 环 + P，同处一次分配
// -- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ----

/// 建环的**那一次分配**：引用计数控制块 + 环（内含 [`MuxChanBuff_`]）+ `P`。
///
/// 它只出现在建环函数内部——`accept` 与握手产物交出的 `P` 都在这里被吸收，此后连接
/// 内部只认 [`MuxChanBuff_`] 与 [`ErasedRing_`]。
///
/// 布局由本模块定义，因此 [`ErasedRing_`] 的 vtable 与 `release_` 都能用
/// `offset_of!` 正确定位 `P`。
#[repr(C)]
struct RingBlock_<P, BA>
where
    P: TrUnique<Item = [MaybeUninit<u8>]>,
    BA: AllocatorClone,
{
    /// 擦除句柄（与 `ring_` 内那份同内容）。
    ///
    /// 块里之所以还要一份：`release_` 拿得到块指针，但**拿不到** [`Ring`] 内联的那份
    /// 存储（`Ring` 的字段是私有的、偏移不可见）。释放 `P` 走的正是它记下的 vtable。
    chan_buff_: MuxChanBuff_,
    /// 强引用计数。
    ref_cnt_: AtomicUsize,
    /// 环本体；其存储 `B` 就是 [`MuxChanBuff_`]。
    ring_: Ring<MuxChanBuff_>,
    /// `P`——由 `drop_owner_` 释放，故不再自动 drop。
    owner_: ManuallyDrop<P>,

    /// **本块自身**的分配器。
    ///
    /// 环存储（`P`）与环控制块（本块）可以来自不同槽位：issue #4 下环存储走
    /// `PageAlloc` / 调用方分配器，而控制块走 `IdentityNodeAlloc`（子流环）或
    /// `ConnStaticAlloc`（公共 ring）。因此释放时不能用 `P` 的分配器，必须记下
    /// 建块时真正使用的那个。
    block_alloc_: BA,
}

/// 环的**共享句柄**（`RingWriter` / `RingReader` 的 `S`），类型无关。
///
/// 它指向 [`RingBlock_`]，并携带三个函数指针：取环、增加引用、减少引用（归零时释放
/// 整个块）。这就是「不再额外分配第二次」的那一环——句柄本身就是块内存的代表。
pub struct ErasedRing_ {
    /// `*mut RingBlock_<P>`（`P` 已擦除）。
    block_: NonNull<()>,
    /// 从块取出环本体。
    ring_of_: unsafe fn(NonNull<()>) -> *const Ring<MuxChanBuff_>,
    /// 增加强引用计数。
    retain_: unsafe fn(NonNull<()>),
    /// 减少强引用计数；归零时释放整个块（含 `P`）。
    release_: unsafe fn(NonNull<()>),
}

impl ErasedRing_ {
    /// 由块指针造出共享句柄（**不**增加引用计数：调用方把初始的那份交给它）。
    fn new_<P, BA>(block: NonNull<RingBlock_<P, BA>>) -> Self
    where
        P: TrUnique<Item = [MaybeUninit<u8>]>
            + TrAllocBy<Alloc: AllocatorClone>,
        BA: AllocatorClone,
    {
        ErasedRing_ {
            block_: block.cast::<()>(),
            ring_of_: ring_of_::<P, BA>,
            retain_: retain_::<P, BA>,
            release_: release_::<P, BA>,
        }
    }
}

impl Borrow<Ring<MuxChanBuff_>> for ErasedRing_ {
    fn borrow(&self) -> &Ring<MuxChanBuff_> {
        // SAFETY: `block_` 指向一个活着的 `RingBlock_`（本句柄持有一份强引用），
        // `ring_of_` 是本模块为它填的合法取环函数；返回的引用借用 `&self`。
        unsafe { &*(self.ring_of_)(self.block_) }
    }
}

impl Clone for ErasedRing_ {
    fn clone(&self) -> Self {
        // SAFETY: 同 `Borrow`；`retain_` 为本模块填入的合法计数函数。
        unsafe { (self.retain_)(self.block_) };
        ErasedRing_ {
            block_: self.block_,
            ring_of_: self.ring_of_,
            retain_: self.retain_,
            release_: self.release_,
        }
    }
}

impl Drop for ErasedRing_ {
    fn drop(&mut self) {
        // SAFETY: 同 `Borrow`；本句柄持有的这一份强引用在这里交回。
        unsafe { (self.release_)(self.block_) };
    }
}

// SAFETY: `Send`——句柄是那块块内存的**共享代表**（引用计数是原子的），块里只有环与
// `P`：环的读写走它自己的原子状态（`buffex::Ring` 已声明 `Send + Sync`），而 `P` 只在
// 计数归零时被 drop。建环入口强约束了 `P: Send + Sync`，因此把句柄搬到别的线程后
// 释放 `P` 是合法的。
unsafe impl Send for ErasedRing_ {}

// SAFETY: `Sync`——`&ErasedRing_` 只暴露 `&Ring<MuxChanBuff_>`（经 `Borrow`），没有内部
// 可变性，也不给出对 `P` 的任何访问；计数是原子的。同理要求建环时 `P: Send + Sync`。
unsafe impl Sync for ErasedRing_ {}

/// 从块取环本体。
///
/// # Safety
///
/// `block` 必须指向活着的 `RingBlock_<P>`。
unsafe fn ring_of_<P, BA>(block: NonNull<()>) -> *const Ring<MuxChanBuff_>
where
    P: TrUnique<Item = [MaybeUninit<u8>]>,
    BA: AllocatorClone,
{
    // SAFETY: 由调用方保证；`ring_` 字段按本模块定义的布局存在。
    unsafe { &block.cast::<RingBlock_<P, BA>>().as_ref().ring_ as *const _ }
}

/// 递增强引用计数。
///
/// # Safety
///
/// 同 [`ring_of_`]。
unsafe fn retain_<P, BA>(block: NonNull<()>)
where
    P: TrUnique<Item = [MaybeUninit<u8>]>,
    BA: AllocatorClone,
{
    // SAFETY: 由调用方保证；计数本身是原子的。
    unsafe {
        block
            .cast::<RingBlock_<P, BA>>()
            .as_ref()
            .ref_cnt_
            .fetch_add(1, Ordering::Relaxed)
    };
}

/// 递减强引用计数；归零时释放整个块。
///
/// # Safety
///
/// 同 [`ring_of_`]；且调用方必须真的持有过一份强引用。
unsafe fn release_<P, BA>(block: NonNull<()>)
where
    P: TrUnique<Item = [MaybeUninit<u8>]>
        + TrAllocBy<Alloc: AllocatorClone>,
    BA: AllocatorClone,
{
    let block_ptr = block.cast::<RingBlock_<P, BA>>();
    // SAFETY: 由调用方保证 `block_ptr` 有效。
    let block_ref = unsafe { block_ptr.as_ref() };
    if block_ref.ref_cnt_.fetch_sub(1, Ordering::AcqRel) != 1 {
        return;
    }
    // 归零：这一段由最后一个持有者独占执行。
    let owner_ptr = unsafe {
        block
            .cast::<u8>()
            .as_ptr()
            .add(offset_of!(RingBlock_<P, BA>, owner_))
            .cast::<P>()
    };
    // 释放控制块用**本块自己的**分配器（可能不同于 `P` 的分配器），先 clone 一份，
    // 因为随后释放 `P` 会让 `owner_` 失效。
    let alloc = block_ref.block_alloc_.clone();
    // SAFETY: 由 `RingBlock_` 的契约保证只释放一次；此后不再触碰 `owner_`。
    // 释放走 `MuxChanBuff_` 记下的擦除 vtable —— 「容纳 P 的 drop」这件事的唯一落点。
    unsafe {
        (block_ref.chan_buff_.drop_owner_)(NonNull::new_unchecked(owner_ptr.cast::<()>()));
    }
    // SAFETY: 环与本块同寿，此处是它唯一一次被放下；`MuxChanBuff_` 无 `Drop`，因此
    // 不会与上面那次释放重复。
    unsafe { core::ptr::drop_in_place(core::ptr::addr_of_mut!((*block_ptr.as_ptr()).ring_)) };
    // `block_alloc_` 是 `RingBlock_` 的普通字段，但整块内存马上由下面的 `deallocate`
    // 归还，不会走 `Drop`；必须在这里显式析构。否则**每建一条环就泄漏一份分配器
    // 句柄**：公共环泄漏 `ConnStaticAlloc`，子流环泄漏 `IdentityNodeAlloc`，建流期
    // message 环泄漏 `RequestAlloc`，三个槽位的首页因此在连接 drop 后仍不归还
    // （`BumpListAlloc` 的句柄计数永远差一）。
    unsafe {
        core::ptr::drop_in_place(core::ptr::addr_of_mut!(
            (*block_ptr.as_ptr()).block_alloc_
        ));
    }
    // SAFETY: 块正是由 `alloc` 按这个布局分配的，且此处不再使用它。
    unsafe {
        alloc.deallocate(block.cast::<u8>(), Layout::new::<RingBlock_<P, BA>>())
    };
}

//-- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ----
// 构建入口
// -- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ----

/// 建环失败的原因。
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum RingBuildErr {
    /// 调用方交出的那块内存容量不在 [`buffex::ring`] 允许区间内（回带该容量）。
    #[error("环容量 {0} 不在 buffex::ring 允许的区间内")]
    Capacity(usize),

    /// 块内存分配失败。
    #[error("环节点分配失败")]
    Alloc,
}

/// 由「一个智能指针 `P` 拥有的 ring 缓冲」建立一条环，切成 `(写端, 读端)`。
///
/// # 分配次数
///
/// **只有一次**：`RingBlock_`（控制块 + 环 + `P`）本身。`P` 交出时已经持有它自己那块
/// 缓冲区，本函数不再为「保存 `P`」或「共享句柄」做任何额外分配。
///
/// # Errors
///
/// 容量非法时返回 [`RingBuildErr::Capacity`]（调用方应视为配置错误）；块分配失败时
/// 返回 [`RingBuildErr::Alloc`]（此时 `P` 尚未被搬进块，随栈上作用域正常释放）。
pub fn new_buffered_channel<P>(owner: P) -> Result<BufferedChannel, RingBuildErr>
where
    P: Send + Sync
        + TrUnique<Item = [MaybeUninit<u8>]>
        + TrAllocBy<Alloc: AllocatorClone>,
{
    // 兼容入口：控制块与环存储共用 `P` 自己的分配器。
    let block_alloc = owner.mem_alloc().clone();
    new_buffered_channel_with(owner, block_alloc)
}

/// 与 [`new_buffered_channel`] 相同，但**环控制块**（`RingBlock_`）改用
/// `block_alloc` 分配。
///
/// # 为什么需要第二个分配器
///
/// 环存储（`P`）是「一次性大块」，按 issue #4 走 `PageAlloc` 或调用方交出的分配器；
/// 而控制块是小对象，应按**环的寿命**进槽位：子流 / telegraph 环走
/// `IdentityNodeAlloc`，公共报文侧两条 ring 走 `ConnStaticAlloc`。两者类型不同，
/// 因此必须在建块时分别指定；`RingBlock_` 把 `block_alloc` 记在自己身上，释放时
/// 才不会误用 `P` 的分配器。
///
/// # Errors
///
/// 同 [`new_buffered_channel`]。
pub fn new_buffered_channel_with<P, BA>(
    owner: P,
    block_alloc: BA,
) -> Result<BufferedChannel, RingBuildErr>
where
    P: Send + Sync
        + TrUnique<Item = [MaybeUninit<u8>]>
        + TrAllocBy<Alloc: AllocatorClone>,
    BA: AllocatorClone,
{
    let mut owner = owner;
    let buffer_ = NonNull::from_mut(owner.deref_mut());
    // 先做**不分配**的容量校验，避免为一次注定失败的建环去分配块。
    let view = MuxChanBuff_::new_::<P>(buffer_);
    Ring::check_buffer_size(&view).map_err(RingBuildErr::Capacity)?;

    let raw = block_alloc
        .allocate(Layout::new::<RingBlock_<P, BA>>())
        .map_err(|_| RingBuildErr::Alloc)?;
    let block_ptr = raw.cast::<RingBlock_<P, BA>>();

    let ring = Ring::new_unchecked(MuxChanBuff_::new_::<P>(buffer_));
    // SAFETY: 刚分配的一块 `RingBlock_<P, BA>` 大小的内存，此处首次且唯一一次写入；
    // `owner` 的所有权随之转进块，此后只经块的 `owner_` 访问。
    unsafe {
        block_ptr.as_ptr().write(RingBlock_ {
            chan_buff_: MuxChanBuff_::new_::<P>(buffer_),
            ref_cnt_: AtomicUsize::new(1),
            ring_: ring,
            owner_: ManuallyDrop::new(owner),
            block_alloc_: block_alloc,
        });
    }
    let erased = ErasedRing_::new_::<P, BA>(block_ptr);
    // SAFETY: 这条环刚建出、只被 `erased` 独占，且本模块不提供 `Weak`（不存在升级
    // 路径），因此两个半部各持一个强引用是安全的；与 `Ring::split_unchecked` 的
    // 两条调用方保证一致。
    Result::Ok(unsafe { Ring::split_unchecked(erased) })
}

/// 测试专用：建一条容量为 `capacity` 的内存环，供本 crate 的单测复用。
///
/// 放在这里而不是各个测试模块里，是为了让「环怎么建」只有一处实现——上游改动
/// 构建入口时只需要改这里。
#[cfg(test)]
pub(crate) mod test_support_ {
    use mm_ptr::{Owned, x_deps::abs_mm::CoreAlloc};

    use super::{BufferedChannel, new_buffered_channel};

    /// 建一条容量为 `capacity` 的内存环，返回 `(写端, 读端)`。
    pub(crate) fn make_test_channel_(capacity: usize) -> BufferedChannel {
        let owner = Owned::new_uninit_slice(capacity, CoreAlloc);
        new_buffered_channel(owner).expect("测试容量应当落在 ring 允许区间内")
    }
}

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

    use mm_ptr::{Owned, x_deps::abs_mm::CoreAlloc};

    use super::new_buffered_channel_with;

    /// 计数分配器：用 `live_` 统计自身的存活句柄数（初始为 1）。
    ///
    /// 这里只关心「句柄是否析构」，不关心分配字节；`allocate` / `deallocate` 直接
    /// 转发给 `System`，保证环存储真实可用。
    struct CountAlloc_ {
        live_: Arc<AtomicUsize>,
    }

    impl Clone for CountAlloc_ {
        fn clone(&self) -> Self {
            self.live_.fetch_add(1usize, Ordering::SeqCst);
            CountAlloc_ {
                live_: self.live_.clone(),
            }
        }
    }

    impl Drop for CountAlloc_ {
        fn drop(&mut self) {
            self.live_.fetch_sub(1usize, Ordering::SeqCst);
        }
    }

    unsafe impl Allocator for CountAlloc_ {
        fn allocate(&self, layout: Layout) -> Result<NonNull<[u8]>, AllocError> {
            std::alloc::System.allocate(layout)
        }

        unsafe fn deallocate(&self, ptr: NonNull<u8>, layout: Layout) {
            // SAFETY: 调用方保证 `ptr` / `layout` 来自本分配器。
            unsafe { std::alloc::System.deallocate(ptr, layout) }
        }
    }

    unsafe impl AllocatorClone for CountAlloc_ {}

    /// 测试目标：环块释放时显式析构 `block_alloc_`，不漏分配器句柄。
    /// Test goal: releasing a ring block destroys its `block_alloc_` field, leaking no
    /// allocator handle.
    ///
    /// - 手段 / Method: 用计数分配器作为环控制块的 `block_alloc` 建一条 64 B 环，
    ///   drop 外层句柄后依次 drop 两个半部。
    /// - 判定 / Assertion: 建环后存活句柄为 2（外层 + 块内）；drop 外层后为 1；
    ///   两个半部都释放后回 0。修复前块内 `block_alloc_` 不会析构，最后一步停在 1。
    #[test]
    fn ring_block_releases_block_alloc_on_last_handle_() {
        let live = Arc::new(AtomicUsize::new(1usize));
        let backend = CountAlloc_ {
            live_: Arc::clone(&live),
        };
        let owner = Owned::new_uninit_slice(64usize, CoreAlloc);
        let (tx, rx) =
            new_buffered_channel_with(owner, backend.clone()).expect("64 B 环容量应当合法");

        assert_eq!(live.load(Ordering::SeqCst), 2usize);
        drop(backend);
        assert_eq!(live.load(Ordering::SeqCst), 1usize);

        drop(tx);
        assert_eq!(
            live.load(Ordering::SeqCst),
            1usize,
            "还有一个半部持有环块，块内分配器句柄应当存活"
        );
        drop(rx);
        assert_eq!(
            live.load(Ordering::SeqCst),
            0usize,
            "环块释放后 `block_alloc_` 必须被析构，否则每条环泄漏一份槽位句柄"
        );
    }
}
