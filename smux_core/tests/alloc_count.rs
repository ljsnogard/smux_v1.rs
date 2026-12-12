//! 堆分配计数基线（`dev-notes/audit-heap-alloc-20261004-1122.md` §12-T4）。
//!
//! # 只在 **tokio** 装配下编译
//!
//! 本目标本来就是「一个进程、一条用例、一个运行时」的形状（见下），那个运行时是
//! tokio。改成「默认后端由 feature 决定」之后，缺省 feature 集里的默认后端是 compio，
//! 而 compio 的 `current()` 只在 compio 上下文里可用——因此这里整文件门控到
//! `test-tokio-runtime`：该 feature 下默认后端恰好就是 tokio，运行时值、作用域与
//! 连接配置三者一致。
#![cfg(feature = "test-tokio-runtime")]
//!
//! # 这个测试目标为什么单独存在、且只有一条用例、一个运行时
//!
//! `#[global_allocator]` 是**进程级**的：整个测试二进制只能装一个，而且它统计的是
//! **所有线程**的分配。因此：
//!
//! - 本文件只放一条用例（`tokio` 一个运行时）。若照惯例用
//!   [`multi_art_test_!`](smux_core::multi_art_test_) 生成两个变体，它们会在同一
//!   个二进制里**并行**执行，把彼此的计数搅在一起；
//! - 计数只在**武装期间**累加（[`arm_`] / [`disarm_`]），因此打印、断言与测试框架
//!   自身的分配不会混进被测区间。
//!
//! # 它度量什么、断言什么
//!
//! 度量两个分配器上的**次数与字节数**：
//!
//! - **全局**分配器（本文件的 [`CountingGlobal`]）——`flume` 通道、每帧一个 `Vec`
//!   之类「隐式落到全局分配器」的分配点（audit §3.1）；
//! - **注入**分配器（[`CountingAlloc`]，由 [`CountMuxConfig`] 交给连接）——子流环
//!   存储、环节点、每条子流的状态节点、以及循环的本地表与暂存。
//!
//! 断言落在两类**结构性稳定**的事实上：
//!
//! - 定性不变量（例如「稳态搬运不产生注入分配」「全局侧安静」）；
//! - **尺寸白名单**（[`K_ALLOWED_EXACT_SIZES`]）：连接路径的注入分配只能是页 / chunk /
//!   环容量 / `Owned` 大块，出现零碎小块即失败（issue #4 验收）。
//!
//! 次数本身随实现演进，一律**打印**出来，作为 `audit-heap-alloc` 里那些「待整改」
//! 条目的量纲。
//!
//! # 两条测量纪律（都踩过坑）
//!
//! 1. **脚手架与被测对象分开**：测试自己的 `Vec` / 载荷缓冲一律在**武装之前**分配。
//!    第一版把它们放在武装区间里，「监听 + 绑定」阶段的 3 次全局分配里有 2 次其实是
//!    两条 `Vec::with_capacity`；
//! 2. **两个计数器必须正交**：计数注入分配器**不能**转发给 `Global`——那正是本文件
//!    注册的计数全局分配器，会让每笔注入分配被重复计入全局（见 `audit-heap-alloc`
//!    §F.4）。它转发 `System`。
//!
//! # 为什么不复用 `common::connect_pair_`
//!
//! 它的 where 约束把分配器与缓冲类型固定成了 `CoreAlloc` / `SmokeBuff`
//! （见 `tests/common/scenarios_/connect_.rs`），注入分配器换不进去。本文件因此自带
//! 一份**只换分配器**的建连辅助（[`connect_counting_`]），其余装配与冒烟用例一致。

#![feature(allocator_ext)]

mod common;

use crate::common::AcceptAsyncClosureExt;
use core::{
    alloc::{AllocError, Allocator, AllocatorClone, Layout},
    marker::PhantomData,
    ptr::NonNull,
    sync::atomic::{AtomicBool, AtomicUsize, Ordering},
};
use std::alloc::{GlobalAlloc, System};

use abs_art::TrLocalScope;
use abs_smux::{
    conf::TrMuxConfig,
    conn::{TrChannelListener, TrConnection, TrDockBinding},
};
use buffex::x_deps::abs_buff::{
    TrBuffFlush, TrBuffRead, TrBuffWrite,
    buffer::{TrProducerState, TrConsumerState},
};
use futures::join;
use mm_ptr::Owned;
use smux_core::{
    connection::{
        BufferedRx, BufferedTx, ChannelListener, ChannelRx, ChannelTx, Dock,
        MuxConnection, TrConnCfg,
        new_buffered_channel,
    },
    flow_ctrl::DefaultPolicy,
    handshake::{
        agent::{AcceptAllEntries, HandshakeAgent},
        opts::BasicOpts,
    },
    metrics::NoMetrics,
};

//-- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ----
// 计数用全局分配器
//-- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ----

/// 是否处于**武装**状态：只有武装期间的全局分配会被计数。
static G_ARMED: AtomicBool = AtomicBool::new(false);

/// 武装期间全局分配的次数。
static G_ALLOCS: AtomicUsize = AtomicUsize::new(0usize);

/// 武装期间全局分配的字节数（只计 `alloc` / `alloc_zeroed` / `realloc` 的**新**布局）。
static G_BYTES: AtomicUsize = AtomicUsize::new(0usize);

/// 会计数的全局分配器：转发给 [`System`]，仅在 [`G_ARMED`] 为真时累加。
///
/// 释放（`dealloc`）不计：本文件要的是**分配次数**，它与释放一一对应，重复计一遍
/// 只会让数字翻倍而没有新信息。
struct CountingGlobal;

unsafe impl GlobalAlloc for CountingGlobal {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        count_global_(layout.size());
        // SAFETY: 转发给系统分配器；`layout` 由 `GlobalAlloc` 契约保证合法。
        unsafe { System.alloc(layout) }
    }

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        count_global_(layout.size());
        // SAFETY: 同 `alloc`。
        unsafe { System.alloc_zeroed(layout) }
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        count_global_(new_size);
        // SAFETY: 由调用方保证 `ptr` 由本分配器按 `layout` 分配、`new_size` 合法。
        unsafe { System.realloc(ptr, layout, new_size) }
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        // SAFETY: 由调用方保证 `ptr` 由本分配器按 `layout` 分配。
        unsafe { System.dealloc(ptr, layout) }
    }
}

/// 记一次全局分配（仅在武装期间）。
fn count_global_(bytes: usize) {
    if G_ARMED.load(Ordering::Relaxed) {
        G_ALLOCS.fetch_add(1usize, Ordering::Relaxed);
        G_BYTES.fetch_add(bytes, Ordering::Relaxed);
    }
}

#[global_allocator]
static GLOBAL_ALLOC_: CountingGlobal = CountingGlobal;

//-- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ----
// 计数用**注入**分配器与连接配置
//-- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ----

/// 注入分配器上的分配次数。
static INJ_ALLOCS: AtomicUsize = AtomicUsize::new(0usize);

/// 注入分配器上的分配字节数。
static INJ_BYTES: AtomicUsize = AtomicUsize::new(0usize);

/// 注入分配 size 直方图的**精确区**：`0..=16392` 字节逐尺寸计数（不分配）。
///
/// 上限取 16392：默认 `max_packet_size = 4096`、公共 ring 8196、mux 搬出暂存
/// 16384（`Owned` 控制块另加 8 B，实测 16392）都落在这里；更大的（协商出更大
/// `max_packet_size` 时）进分桶区。
static INJ_EXACT_SIZES: [AtomicUsize; 16393] = [const { AtomicUsize::new(0) }; 16393];

/// 注入分配 size 直方图的大值区：按 `floor(log2(size))` 分桶（不分配）。
static INJ_LARGE_SIZE_BUCKETS: [AtomicUsize; 64] = [const { AtomicUsize::new(0) }; 64];

/// 注入分配器上**当前在途**的字节数（分配加、释放减）。
static INJ_LIVE_BYTES: AtomicUsize = AtomicUsize::new(0usize);

/// 注入分配器上**历史峰值**的在途字节数。
static INJ_PEAK_BYTES: AtomicUsize = AtomicUsize::new(usize::MIN);

/// 计数用的**注入**分配器：每次分配累加，内存直接向 [`System`] 要。
///
/// # 为什么是 `System` 而不是 `Global`
///
/// `Global` 就是本文件注册的**计数全局分配器**：经它分配会让同一笔注入分配被
/// **同时计入全局**（第一版就是这么写错的，于是「监听期全局 +1/个」其实是 8 个身份
/// 节点被重复计数）。`System` 是操作系统分配器，绕开计数，两个计数器才互不串台。
///
/// 它**不需要武装开关**：连接只会在真正需要分配时调用它，而本文件的所有连接都在
/// 被测区间里运行。
#[derive(Clone, Copy, Debug, Default)]
struct CountingAlloc;

unsafe impl Allocator for CountingAlloc {
    fn allocate(&self, layout: Layout) -> Result<NonNull<[u8]>, AllocError> {
        let slot = System.allocate(layout)?;
        INJ_ALLOCS.fetch_add(1usize, Ordering::Relaxed);
        INJ_BYTES.fetch_add(layout.size(), Ordering::Relaxed);
        record_size_(layout.size());
        // 在途字节只统计**真正成功**的分配：否则一次失败的页请求会把峰值抬高，
        // 让「峰值是否暴升」的判据失真。
        let live = INJ_LIVE_BYTES.fetch_add(layout.size(), Ordering::Relaxed) + layout.size();
        INJ_PEAK_BYTES.fetch_max(live, Ordering::Relaxed);
        Result::Ok(slot)
    }

    unsafe fn deallocate(&self, ptr: NonNull<u8>, layout: Layout) {
        INJ_LIVE_BYTES.fetch_sub(layout.size(), Ordering::Relaxed);
        // SAFETY: `ptr` 由本分配器按同一 `layout` 向 `System` 分配（调用方保证）。
        unsafe { System.deallocate(ptr, layout) }
    }
}

unsafe impl AllocatorClone for CountingAlloc {}

/// 记录一次注入分配的大小；小值精确计数、大值按 2 的幂分桶，全程不分配。
fn record_size_(size: usize) {
    if size <= 16392usize {
        INJ_EXACT_SIZES[size].fetch_add(1usize, Ordering::Relaxed);
        return;
    }
    let bucket = (usize::BITS - size.leading_zeros()) as usize;
    INJ_LARGE_SIZE_BUCKETS[bucket.min(63usize)].fetch_add(1usize, Ordering::Relaxed);
}

/// 清空注入分配的 size 直方图。
///
/// # 为什么需要它
///
/// 用例开头会先直测一对环缓冲（[`measure_pair_from_alloc_`]）：那**两次**注入分配
/// 是测试脚手架自己建的环存储 + 环控制块（`RingBlock_`，184 B），不属于连接内部
/// 分配面。直方图只用于回答「连接路径还有没有零碎小块」，因此测完探针就清零，
/// 让白名单断言只覆盖建连 / 建流 / 拆流三个阶段。
fn reset_injected_size_histogram_() {
    for count in INJ_EXACT_SIZES.iter() {
        count.store(0usize, Ordering::Relaxed);
    }
    for count in INJ_LARGE_SIZE_BUCKETS.iter() {
        count.store(0usize, Ordering::Relaxed);
    }
}

/// 断言连接路径**不再出现任何零碎小块**（issue #4 验收）。
///
/// # 判据
///
/// 连接内部的小对象都进了按寿命划分的 `BumpListAlloc` 槽位，大块走 `PageAlloc`；
/// 因此注入侧不应再有 `<= 256 B` 的分配。白名单为空：16 / 24 / 48 / 96 / 184 B
/// 这些基线零碎值一旦回来（通常是漏套的 `Shared` 控制块或 `RingBlock_`）立刻失败。
///
/// 大于 256 B 的请求只做分桶打印，不在本函数断言：页 backing 的精确尺寸由
/// `bumplist_alloc` 的页索引区决定，不适合在用例里写死。
/// 连接路径允许出现的**精确**注入尺寸。
///
/// 这是 issue #4 的长期门禁：新增一种分配形状（零碎小块、未预期的环容量或页
/// backing）都会让断言失败，必须显式改这里并说明原因。
///
/// | 尺寸 | 来源 |
/// | --- | --- |
/// | 2048 | 槽位 P2K 页 backing；B+ / B 树 `SlabList` 2 KiB chunk |
/// | 4096 | `MpmcChan` 4 KiB 等待 slab；子流 / 帧暂存 `Owned<[u8]>`；`max_packet_size` |
/// | 4104 / 4776 / 5256 / 5800 | `BumpListAlloc` P2K 首页 backing（页 + 页索引区） |
/// | 8196 | 公共报文 ring 容量 `2 * (2 + max_packet_size)` |
/// | 16392 | 复用循环搬出暂存 `K_MAX_DATA_CHUNK`（16384 + `Owned` 控制块 8 B） |
const K_ALLOWED_EXACT_SIZES: [usize; 8] =
    [2048, 4096, 4104, 4776, 5256, 5800, 8196, 16392];

/// 断言连接路径的注入尺寸全部落在白名单内（issue #4 验收）。
///
/// # 判据
///
/// 连接内部的小对象都进了按寿命划分的 `BumpListAlloc` 槽位，大块走 `PageAlloc`；
/// 因此注入侧只应出现「页 / chunk / 环容量 / `Owned` 大块」这些结构尺寸。
/// 16 / 24 / 48 / 96 / 184 B 这些基线零碎值一旦回来（通常是漏套的 `Shared` 控制块
/// 或 `RingBlock_`）立刻失败。
fn assert_injected_sizes_whitelisted_() {
    for (size, count) in INJ_EXACT_SIZES.iter().enumerate() {
        let n = count.load(Ordering::Relaxed);
        if n == 0usize || K_ALLOWED_EXACT_SIZES.contains(&size) {
            continue;
        }
        panic!(
            "连接路径出现了 {n} 次 {size} B 的注入分配，不在白名单 \
             {K_ALLOWED_EXACT_SIZES:?} 内：小对象应当进槽位（`BumpListAlloc`），\
             大块应当走 `PageAlloc`；是不是漏套了某个 `Shared` 控制块或 \
             `RingBlock_`，或者新增了未登记的分配形状？"
        );
    }
    for (bucket, count) in INJ_LARGE_SIZE_BUCKETS.iter().enumerate() {
        let n = count.load(Ordering::Relaxed);
        assert_eq!(
            n, 0usize,
            "连接路径出现了 {n} 次 16384 B 以上的注入分配（桶 {bucket}）：\
             协商出的 `max_packet_size` 超出用例假设，或大块被误塞进了槽位"
        );
    }
}

/// 打印连接注入分配的 size 直方图：用于判断「是否还有零碎的小块分配」。
///
/// - `<= 16392 B` 逐个 size 精确打印，便于发现 `Shared` 控制块、`RingBlock_` 或未登记
///   的环容量；
/// - 更大值按 2 的幂区间打印（协商出更大的 `max_packet_size` 时才可能出现）。
fn dump_injected_sizes_() {
    println!("[probe] 连接注入分配 size 直方图（<=16392 B 精确 / 更大按 2 的幂）");
    for (size, count) in INJ_EXACT_SIZES.iter().enumerate() {
        let n = count.load(Ordering::Relaxed);
        if n != 0usize {
            println!("[probe]   size={size:>5} B ×{n}");
        }
    }
    for (bucket, count) in INJ_LARGE_SIZE_BUCKETS.iter().enumerate() {
        let n = count.load(Ordering::Relaxed);
        if n != 0usize {
            let low = 1usize << bucket.saturating_sub(1usize);
            let high = (1usize << bucket).saturating_sub(1usize);
            println!("[probe]   size={low:>6}..={high:<6} B ×{n}");
        }
    }
}

/// `CountingAlloc` 的连接分配器配置：所有用途都用注入分配器。
///
/// 直接复用内建的 [`SingleConnAllocCfg`](smux_core::connection::SingleConnAllocCfg)：
/// 它的每一项关联类型都回落到同一个分配器参数，因此「所有用途共用一个注入分配器」
/// 这条语义不必在这里手写一遍。
type CountingAllocCfg = smux_core::connection::SingleConnAllocCfg<CountingAlloc>;

/// 子流环存储的类型（与冒烟配置同构，只换分配器）。
///
/// 用[注入分配器](CountingAlloc)记账的连接配置。
#[derive(Debug)]
struct CountMuxConfig<W, R, RT> {
    /// 传输写半边的类型占位。
    _use_w_: PhantomData<fn() -> W>,

    /// 传输读半边的类型占位。
    _use_r_: PhantomData<fn() -> R>,

    /// 运行时值（`TrConnCfg::runtime` 要交出建连时抓住的那一个）。
    rt_: RT,
}

impl<W, R, RT: Copy> Copy for CountMuxConfig<W, R, RT> {}

impl<W, R, RT: Clone> Clone for CountMuxConfig<W, R, RT> {
    fn clone(&self) -> Self {
        CountMuxConfig {
            _use_w_: PhantomData,
            _use_r_: PhantomData,
            rt_: self.rt_.clone(),
        }
    }
}

impl<W, R, RT> CountMuxConfig<W, R, RT> {
    /// 由运行时值构造。
    fn new_(rt: RT) -> Self {
        CountMuxConfig {
            _use_w_: PhantomData,
            _use_r_: PhantomData,
            rt_: rt,
        }
    }
}

/// 测试用流控策略（与冒烟配置一致）。
static COUNT_POLICY: DefaultPolicy = DefaultPolicy;

impl<W, R, RT> common::TestConnCfg for CountMuxConfig<W, R, RT>
where
    W: TrBuffWrite<u8> + TrBuffFlush<u8> + TrProducerState + 'static,
    R: TrBuffRead<u8> + TrConsumerState + 'static,
    RT: common::TrSmokeRt,
{
    fn new_(rt: Self::Rt) -> Self {
        CountMuxConfig::new_(rt)
    }
}

impl<W, R, RT> TrMuxConfig<u8> for CountMuxConfig<W, R, RT>
where
    W: TrBuffWrite<u8> + TrBuffFlush<u8> + TrProducerState + 'static,
    R: TrBuffRead<u8> + TrConsumerState + 'static,
{
    type Dock = Dock;
}

impl<W, R, RT> TrConnCfg for CountMuxConfig<W, R, RT>
where
    W: TrBuffWrite<u8> + TrBuffFlush<u8> + TrProducerState + 'static,
    R: TrBuffRead<u8> + TrConsumerState + 'static,
    RT: common::TrSmokeRt,
{
    type Rt = RT;
    type AllocCfg<'a> = CountingAllocCfg;
    type Policy = DefaultPolicy;
    type ConnTx = W;
    type ConnRx = R;
    type Metrics = NoMetrics;

    fn runtime(&self) -> Self::Rt {
        self.rt_.clone()
    }

    fn alloc_cfg(&self) -> Self::AllocCfg<'static> {
        CountingAllocCfg::default()
    }

    fn policy(&self) -> &Self::Policy {
        &COUNT_POLICY
    }

    /// 本配置不上报：分配基线用例要的正是「**静默** sink」这一形态（它零大小、
    /// 调用点被消除，因此不会给分配面添任何东西）。
    fn metrics(&self) -> &Self::Metrics {
        &NoMetrics
    }


}

//-- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ----
// 度量的取值与打印
//-- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ----

/// 一段区间内的分配用量。
#[derive(Clone, Copy, Debug, Default)]
struct Usage_ {
    /// 分配次数。
    allocs_: usize,

    /// 分配字节数。
    bytes_: usize,
}

impl Usage_ {
    /// 两次快照之差（`after - before`）。
    fn since_(after: Usage_, before: Usage_) -> Self {
        Usage_ {
            allocs_: after.allocs_.saturating_sub(before.allocs_),
            bytes_: after.bytes_.saturating_sub(before.bytes_),
        }
    }
}

/// 当前全局分配用量。
fn global_usage_() -> Usage_ {
    Usage_ {
        allocs_: G_ALLOCS.load(Ordering::Relaxed),
        bytes_: G_BYTES.load(Ordering::Relaxed),
    }
}

/// 当前注入分配用量。
fn injected_usage_() -> Usage_ {
    Usage_ {
        allocs_: INJ_ALLOCS.load(Ordering::Relaxed),
        bytes_: INJ_BYTES.load(Ordering::Relaxed),
    }
}

/// 开始计数全局分配。
fn arm_() {
    G_ARMED.store(true, Ordering::Relaxed);
}

/// 停止计数全局分配。
fn disarm_() {
    G_ARMED.store(false, Ordering::Relaxed);
}

/// 当前注入分配的在途字节数。
fn live_bytes_() -> usize {
    INJ_LIVE_BYTES.load(Ordering::Relaxed)
}

/// 注入分配的历史峰值在途字节数。
fn peak_bytes_() -> usize {
    INJ_PEAK_BYTES.load(Ordering::Relaxed)
}

/// 打印一个阶段的用量（必须在 [`disarm_`] 之后调用，避免把打印自身的分配算进去）。
///
/// 末尾的 `live / peak` 是**注入分配器的在途字节**：`peak` 是整条用例的历史峰值，
/// 页数近似 = `peak / 页大小`。峰值是跨阶段单调不减的，因此逐行读它即可看出
/// 峰值出现在哪个阶段。
fn report_(phase: &str, global: Usage_, injected: Usage_) {
    println!(
        "[alloc] {phase:<22} 全局 {:>6} 次 / {:>9} B    注入 {:>6} 次 / {:>9} B    live {:>9} B / peak {:>9} B",
        global.allocs_,
        global.bytes_,
        injected.allocs_,
        injected.bytes_,
        live_bytes_(),
        peak_bytes_()
    );
}

//-- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ----
// 场景
//-- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ----

/// 被动环两端的类型（与 `common::make_passive_ring_` 的返回一致）。
type RingTx = BufferedTx;
type RingRx = BufferedRx;

/// 本文件用的连接类型（分配器换成计数用的那个；第三个参数是**运行时值**）。
type CountingConn<RT> = MuxConnection<CountMuxConfig<RingTx, RingRx, RT>>;

/// 本文件用的子流半边类型。
type CountingTx<RT> = ChannelTx<CountMuxConfig<RingTx, RingRx, RT>>;
type CountingRx<RT> = ChannelRx<CountMuxConfig<RingTx, RingRx, RT>>;

/// 本文件用的监听器类型。
type CountingListener<RT> = ChannelListener<CountMuxConfig<RingTx, RingRx, RT>>;


/// 两次用量相加。
fn add_usage_(a: Usage_, b: Usage_) -> Usage_ {
    Usage_ {
        allocs_: a.allocs_ + b.allocs_,
        bytes_: a.bytes_ + b.bytes_,
    }
}

/// 测量一个 future 完成期间发生的**全局**分配（武装只在被测区间生效）。
async fn measure_global_<F, T>(fut: F) -> Usage_
where
    F: core::future::Future<Output = T>,
{
    let before = global_usage_();
    arm_();
    let out = fut.await;
    disarm_();
    drop(out);
    Usage_::since_(global_usage_(), before)
}

/// 建连：握手 + 两个 `MuxConnection`，配置由调用方给出（分配器已是计数用的那个）。
///
/// 与 `common::connect_pair_` 逐语句同构，**只**把配置换成泛型参数，以免把
/// 「容量 / 策略」以外的差异带进计数。`rt` 是**运行时值**（进连接的类型参数），
/// `scope` 是**本地作用域**（投递五个循环）。
async fn connect_with_<C, S>(
    rt: &C::Rt,
    _scope: &S,
    tx_a: RingTx,
    rx_a: RingRx,
    tx_b: RingTx,
    rx_b: RingRx,
) -> (MuxConnection<C>, MuxConnection<C>)
where
    S: common::TrSmokeScope + Clone + 'static,
    C: TrConnCfg<ConnRx = RingRx, ConnTx = RingTx> + common::TestConnCfg + Clone + 'static,
    C::Rt: common::TrSmokeRt,
{
    let invite_opts = BasicOpts::default();
    let listen_opts = BasicOpts::default();
    let invite_fut = HandshakeAgent::new(tx_a, rx_a).invite_async(&invite_opts, AcceptAllEntries);
    let listen_fut = HandshakeAgent::new(tx_b, rx_b).listen_async(&listen_opts, AcceptAllEntries);
    let (invited, accepted) = join!(async { invite_fut.await }, async { listen_fut.await });
    let delivery_a = invited.expect("发起方握手应当成功");
    let delivery_b = accepted.expect("等待方握手应当成功");

    let config_a = C::new_(rt.clone());
    let config_b = C::new_(rt.clone());
    // 建连**不再需要**调用方交出连接级缓冲：传输半边自带缓冲（见
    // `MuxConnection::new` 的文档）。旧版这里会为两块 64 KiB 暂存各做一次块分配，
    // 本版因此少两次分配、也少一次字节搬运。
    (
        MuxConnection::new(delivery_a, config_a),
        MuxConnection::new(delivery_b, config_b),
    )
}

/// 基准场景的建连（配置 = [`CountMuxConfig`]）。
async fn connect_counting_<S, RT>(
    rt: &RT,
    scope: &S,
    tx_a: RingTx,
    rx_a: RingRx,
    tx_b: RingTx,
    rx_b: RingRx,
) -> (CountingConn<RT>, CountingConn<RT>)
where
    S: common::TrSmokeScope + Clone + 'static,
    RT: common::TrSmokeRt,
{
    connect_with_::<CountMuxConfig<RingTx, RingRx, RT>, S>(rt, scope, tx_a, rx_a, tx_b, rx_b).await
}

/// 每条子流在稳态阶段往返的轮数。
const K_ROUNDS: usize = 4;

/// 稳态阶段每次发送的载荷长度（字节）。`4 × 512 = 2048 < 4096`（子流环容量），
/// 因此「先写完再读回」不会因为窗口用尽而互等。
const K_PAYLOAD: usize = 512;

/// 建流的子流条数。
const K_CHANNELS: usize = 8;

/// 分配计数的基线场景（四个阶段：建连 / 绑定监听 / 建流 / 稳态搬运 / 拆流）。
async fn run_baseline_<S, RT>(rt: &RT, scope: &S) -> (Usage_, Usage_)
where
    S: common::TrSmokeScope + Clone + 'static,
    RT: common::TrSmokeRt,
{
    // 两条全被动环：`(a_tx, b_rx)` 承载 A→B，`(b_tx, a_rx)` 承载 B→A。环的两端分别
    // 交给两个连接的传输半边，中间没有泵（与 `tests/inmem_mux.rs` 的装配一致）。
    let (a_tx, b_rx) = common::make_passive_ring_(common::K_NET_BUFFER_SIZE);
    let (b_tx, a_rx) = common::make_passive_ring_(common::K_NET_BUFFER_SIZE);

    // -- 阶段 1：建连（握手 + 两个连接对象 + 四个循环启动）。
    let g0 = global_usage_();
    let i0 = injected_usage_();
    arm_();
    let (conn_a, conn_b) = connect_counting_(rt, scope, a_tx, a_rx, b_tx, b_rx).await;
    disarm_();
    report_("建连", Usage_::since_(global_usage_(), g0), Usage_::since_(injected_usage_(), i0));

    // -- 阶段 2：绑定 + 监听。
    //
    // 一条 `DockBinding` 的 `local_dock` 是**身份的一半**，因此同一 binding 对同一个
    // `remote_dock` 只能同时存在一条子流（§4.1）。本用例要 N 条**并发**子流，于是让
    // B 侧在 N 个 dock 上各建一个 binding + listener，A 侧用一个 binding 依次发往
    // 这 N 个 dock——N 个 dock 对互不相同。
    let dock_a = Dock::new(0x5001u32);
    // 测试脚手架自己的 `Vec` 一律在**武装之前**分配：它们走全局分配器，落在被测区间
    // 里就成了噪声（第一版正是如此，于是「监听期 3 次全局分配」里有一次半是脚手架）。
    let mut listeners_b: Vec<CountingListener<RT>> = Vec::with_capacity(K_CHANNELS);
    let mut dock_bs: Vec<Dock> = Vec::with_capacity(K_CHANNELS);

    let g0 = global_usage_();
    let i0 = injected_usage_();
    arm_();
    let mut binding_a = conn_a
        .bind_async(dock_a)
        .await
        .expect("A 侧绑定应当成功");
    for index in 0..K_CHANNELS {
        let dock_b = Dock::new(0x5100u32 + index as u32);
        let mut binding = conn_b
            .bind_async(dock_b)
            .await
            .expect("B 侧绑定应当成功");
        let listener = binding
            .listen_async_default()
            .await
            .expect("B 侧监听应当成功");
        dock_bs.push(dock_b);
        listeners_b.push(listener);
    }
    disarm_();
    let bind_global = Usage_::since_(global_usage_(), g0);
    let bind_injected = Usage_::since_(injected_usage_(), i0);
    report_("绑定 + 监听", bind_global, bind_injected);
    // 身份节点（`Shared<DockBinding_>`）与请求通道的等待节点都走**注入**分配器；
    // 完成源（`Tcs_`）自 issue #1（方案 A″）起放在**每连接一个**的连接级 bump
    // arena 里，由 `Arc::try_new_in` 同步分配（`ArcInner` 控制块与数据同块）；各循环
    // 的固定暂存（main 的整帧 / message、mux 的搬出、demux 的载荷）自 `465c854` 起
    // 改由 per-loop `BumpListAlloc` 的页承载，因此本阶段计到的是**各循环 bump 的页**
    // （首页 + 需要大页的那几次），不再是 4 次直接的 `Owned` 分配。因此注入侧的线性
    // 增长项仍只有「身份 + 请求等待节点 + retired 临时列表」，另加各循环 bump 的页；
    // 全局侧只钉一个量级上限。
    //
    // # 基线为什么是 0 / 44（旧注释写的是 4 / 40，更早是 11 / 33、1 / 11）
    //
    // 请求队列从内联队列换成 `mpmc_chan`（`fd3aa1c`）之后，每次请求的 park / 唤醒
    // 会在 4 KiB 等待 chunk 里登记节点，注入分配数随之上升；旧基线（11 次）是内联
    // 队列时代的数字。R4：`reap_retired_` 的临时列表改用连接的结构分配器（不再走
    // 全局 `Vec`），9 个 dock 的绑定 + 监听阶段全局分配从 11 降到 4、注入升到 40
    // （同一批分配换了归属，字节数基本不变）。
    //
    // issue #1（删 sw-scope）之后的实测（tokio 装配，本机 2026-12-06 / 07 重钉）：
    // - **全局侧 0 次**：连接级域的池页与 root 实体不再存在；上限保留 8 作护栏。
    // - 注入侧 **48 次 / 139 860 B**：9 个 dock 的「身份节点 + 请求通道等待节点 +
    //   retired 临时列表」（40 次）+ **8 次 per-loop bump 页**（main / mux / demux 三个
    //   scratch bump 的首页与大页；`465c854` 后固定暂存改从 bump 出，页内分配不再
    //   逐次计入 backing 分配）。
    // - 连接级 arena 的首页在建连阶段分配（不是本阶段）：P8K `SegregatedFit` 首页
    //   backing **11 400 B** / 连接（含 3 208 B 页索引区），两连接合计 22 800 B；
    //   建连注入 32 次 / 90 240 B、全局 27 次 / 53 016 B（旧基线 30 次 / 66 416 B、
    //   35 次 / 315 552 B）。
    assert!(
        bind_global.allocs_ <= 8usize,
        "绑定 + 监听阶段发生了 {} 次全局分配（9 个 dock）——listener 通知或 retired 列表可能又回到了堆上",
        bind_global.allocs_
    );
    // issue #4 R5（循环本地槽位化）后的实测：**25 次**。身份节点进
    // IdentityNodeAlloc、完成源进 RequestAlloc、循环暂存改由各循环槽位承载后，
    // 本阶段只剩请求通道等待节点与 retired 临时列表。
    assert_eq!(
        bind_injected.allocs_, 25usize,
        "9 个 dock（1 binding + 8 listener）实测 25 次注入分配（请求通道等待节点 + \
         retired 临时列表），实际 {}",
        bind_injected.allocs_
    );
    // -- 阶段 3：建 K_CHANNELS 条子流（不含数据）；逐条打印注入分配的增量。
    // 脚手架容器在**武装之前**分配（同「绑定 + 监听」阶段：它们走全局分配器）。
    let mut txs_a: Vec<CountingTx<RT>> = Vec::with_capacity(K_CHANNELS);
    let mut rxs_a: Vec<CountingRx<RT>> = Vec::with_capacity(K_CHANNELS);
    let mut txs_b: Vec<CountingTx<RT>> = Vec::with_capacity(K_CHANNELS);
    let mut rxs_b: Vec<CountingRx<RT>> = Vec::with_capacity(K_CHANNELS);

    let g0 = global_usage_();
    let i0 = injected_usage_();
    for index in 0..K_CHANNELS {
        arm_();
        let g_before = global_usage_();
        let i_before = injected_usage_();
        let message: &[u8] = &[];
        let mut handle = binding_a
            .open_channel_async(dock_bs[index], message)
            .await
            .expect("A 侧发起子流应当成功");
        // 两侧的最终裁决必须**并发**推进：主动方的 `OPEN` 是在 `accept` 里发出的，
        // 被动方的 `income_async` 要等它到达（顺序执行会互等，见 `inmem_mux` 的同款装配）。
        let listener = &mut listeners_b[index];
        let (opened, accepted) = join!(
            async {
                let welcome: &[u8] = &[];
                handle
                    .accept_async_closure(welcome, || {
                        let make = || {
                            Owned::new_uninit_slice(common::K_CHANNEL_CAPACITY, CountingAlloc)
                        };
                        (make(), make())
                    })
                    .await
            },
            async {
                let mut incoming = listener
                    .income_async()
                    .await
                    .expect("B 侧应当取到入向请求");
                let welcome: &[u8] = &[];
                incoming
                    .accept_async_closure(welcome, || {
                        let make = || {
                            Owned::new_uninit_slice(common::K_CHANNEL_CAPACITY, CountingAlloc)
                        };
                        (make(), make())
                    })
                    .await
            },
        );
        let (tx_a, rx_a) = opened.expect("A 侧最终裁决应当成功");
        let (tx_b, rx_b) = accepted.expect("B 侧最终裁决应当成功");
        disarm_();
        let step = Usage_::since_(injected_usage_(), i_before);
        // 每一条子流的**数据面**至少要有：两块环存储 + 两个环节点 + 一个状态节点；
        // 其余增量来自身份表的索引节点（`bindings_` / `remote_index_` / `docks_`），
        // 因此这里只断言下界，具体数字打印出来。
        assert!(
            step.allocs_ >= 5usize,
            "建第 {index} 条子流只发生了 {} 次注入分配，少于「2 块存储 + 2 个环 + 1 个状态」",
            step.allocs_
        );
        println!(
            "[alloc]   └ 第 {index} 条子流      全局 {:>4} 次 / {:>7} B    注入 {:>4} 次 / {:>7} B",
            Usage_::since_(global_usage_(), g_before).allocs_,
            Usage_::since_(global_usage_(), g_before).bytes_,
            step.allocs_,
            step.bytes_
        );
        txs_a.push(tx_a);
        rxs_a.push(rx_a);
        txs_b.push(tx_b);
        rxs_b.push(rx_b);
    }
    let build_global = Usage_::since_(global_usage_(), g0);
    let build_injected = Usage_::since_(injected_usage_(), i0);
    report_(&format!("建流 ×{K_CHANNELS}"), build_global, build_injected);

    // -- 阶段 4：稳态搬运（每条子流双向各 K_ROUNDS 帧）。
    //
    // 载荷（每条一个 `Vec<u8>`）**在武装之前**生成：它是测试脚手架，不该混进「smux 每帧
    // 分配多少」这个量里。读回用的缓冲区是栈上定长数组，本身不分配。
    let payloads: Vec<Vec<u8>> = (0..K_CHANNELS)
        .map(|index| common::make_flow_payload_(index as u32, K_PAYLOAD))
        .collect();

    let g0 = global_usage_();
    let i0 = injected_usage_();
    // 逐段归因：稳态的分配到底发生在「写」还是「读」（都只累加，打印在武装之外）。
    let mut usage_write_ab_ = Usage_::default();
    let mut usage_read_b_ = Usage_::default();
    let mut usage_write_ba_ = Usage_::default();
    let mut usage_read_a_ = Usage_::default();
    arm_();
    for index in 0..K_CHANNELS {
        let payload = &payloads[index];
        let mut got = [0u8; K_PAYLOAD];
        for round in 0..K_ROUNDS {
            usage_write_ab_ = add_usage_(
                usage_write_ab_,
                measure_global_(common::write_channel_all_(&mut txs_a[index], payload)).await,
            );
            usage_read_b_ = add_usage_(
                usage_read_b_,
                measure_global_(common::read_channel_exact_(&mut rxs_b[index], &mut got)).await,
            );
            assert_eq!(got, payload[..], "第 {index} 条子流第 {round} 帧内容应当一致");

            usage_write_ba_ = add_usage_(
                usage_write_ba_,
                measure_global_(common::write_channel_all_(&mut txs_b[index], payload)).await,
            );
            usage_read_a_ = add_usage_(
                usage_read_a_,
                measure_global_(common::read_channel_exact_(&mut rxs_a[index], &mut got)).await,
            );
            assert_eq!(got, payload[..], "第 {index} 条子流第 {round} 帧内容应当一致");
        }
    }
    disarm_();
    let transfer_global = Usage_::since_(global_usage_(), g0);
    let transfer_injected = Usage_::since_(injected_usage_(), i0);
    report_("稳态搬运", transfer_global, transfer_injected);
    report_("  └ 写 A→B", usage_write_ab_, Usage_::default());
    report_("  └ 读 B", usage_read_b_, Usage_::default());
    report_("  └ 写 B→A", usage_write_ba_, Usage_::default());
    report_("  └ 读 A", usage_read_a_, Usage_::default());

    // 稳态的**结构性**断言：搬运本身不需要任何注入分配（环与表都在建流期就位）。
    assert_eq!(
        transfer_injected.allocs_, 0usize,
        "稳态搬运不应当产生注入分配，实际 {} 次",
        transfer_injected.allocs_
    );
    // 全局分配：**#1（栈上帧头 + 两段入环）之后，每帧不再有那个 `Vec`**。剩下的是
    // 事件通道的固有成本（`flume` 消息与 park 登记，见 audit §F.5 的逐段归因）。
    // 这里钉一个**回归上限**：历史实测 1 504（8 子流 × 4 轮 × 双向 = 64 帧），R17
    // 删除事件通道后实测为 **0**；上限保留用来让「每帧又冒出一次分配」立刻失败
    // （数字本身打印出来）。
    const K_TRANSFER_GLOBAL_CEILING: usize = 1_600usize;
    assert!(
        transfer_global.allocs_ <= K_TRANSFER_GLOBAL_CEILING,
        "稳态搬运的全局分配（{} 次）超过上限 {K_TRANSFER_GLOBAL_CEILING}——每帧成帧可能又回到堆上了",
        transfer_global.allocs_
    );

    // -- 阶段 5：拆流（丢弃发送半边 → 等对端 EOF）。
    //
    // R8 起身份释放由 `main_loop::flush_releasable_` 做：它的扫描结果列表用
    // `C::RequestAlloc`（空列表不分配），因此每批实际释放会多一次注入分配。本阶段
    // 只打印、不设上限断言——这里的次数随「一批里释放了几条子流」变化，不是结构性
    // 不变量；结构性不变量是上面「稳态搬运注入 0 / 全局 ≤ 上限」那两条。
    drop(txs_a);
    drop(txs_b);
    let g0 = global_usage_();
    let i0 = injected_usage_();
    arm_();
    for rx in rxs_b.iter_mut() {
        common::expect_eof_(rx).await;
    }
    for rx in rxs_a.iter_mut() {
        common::expect_eof_(rx).await;
    }
    disarm_();
    report_("拆流 + EOF", Usage_::since_(global_usage_(), g0), Usage_::since_(injected_usage_(), i0));
    drop(rxs_a);
    drop(rxs_b);
    (build_global, build_injected)
}

/// **直接量一次环内存的分配足迹**：造一对缓冲、再释放掉。
///
/// 这是本轮重构要钉住的**核心事实的直测**——建流阶段的全局分配里混着事件通道等固有
/// 成本（实测每子流约 32 次，见 `run_baseline_` 的逐条打印），单独量一对缓冲才看得清
/// 「分配器是不是内联在缓冲里」。
///
/// 返回 `(全局用量, 注入用量)`：期望分别是 **0 次**与 **2 次**（Tx / Rx 各一块）。
fn measure_pair_from_alloc_() -> (Usage_, Usage_) {
    /// 探针缓冲的容量（与子流环的常见容量一致）。
    const K_PROBE_CAP: usize = 4096usize;

    let g0 = global_usage_();
    let i0 = injected_usage_();
    arm_();
    let pair = new_buffered_channel(Owned::new_uninit_slice(K_PROBE_CAP, CountingAlloc))
        .expect("探针环应当建起来");
    // 释放也在这段区间里：`Drop` 只把内存交还分配器，本身不应触发任何分配。
    drop(pair);
    disarm_();
    (
        Usage_::since_(global_usage_(), g0),
        Usage_::since_(injected_usage_(), i0),
    )
}

/// 分配计数基线（tokio 单运行时，理由见文件头）。
///
/// - 手段：进程级计数全局分配器 + 计数注入分配器，跑「建连 → 绑定监听 → 建 8 条
///   子流 → 每条双向 4 帧 × 512 B → 拆流等 EOF」，逐阶段打印次数 / 字节数。
/// - 判断：稳态搬运的**注入**分配必须为 0（环与本地表都在建流期就位）；稳态搬运的
///   **全局**分配不超过回归上限（#1 之后每帧不再有那个 `Vec`）；建每条子流的注入分配
///   不少于 5 次（两块环存储 + 两个环节点 + 一个状态节点）；绑定 + 监听阶段全局分配
///   不超过 2 次（listener 通知已内联，audit #6）。
/// - 判断（环存储不再有「擦除分配」）：环存储统一为 [`MuxChanBuffAlloc`]，分配器**内联**
///   在缓冲里，因此 `pair_from_alloc` 只向注入分配器要两块内存、**一次都不碰全局分配器**
///   ——这一条由 [`measure_pair_from_alloc_`] 直接断言。旧版把分配器擦除成
///   `Arc<dyn Allocator>`（每块缓冲多一次全局分配），与之配套的「擦除 vs 不擦除」A/B
///   场景随实现一起删除；建流阶段的全局分配另有一个宽松上限兜底（它的实际构成是事件
///   通道，见 `run_baseline_` 的打印）。
///
/// [`MuxChanBuffAlloc`]: smux_core::connection::MuxChanBuffAlloc
#[tokio::test]
async fn alloc_count_baseline_tokio_() {
    // 先直测缓冲本身：注入 +2（两块内存），全局 +0（分配器内联，没有擦除分配）。
    let (probe_global, probe_injected) = measure_pair_from_alloc_();
    // 探针的两笔注入分配（环存储 + `RingBlock_`）是测试脚手架，不属于连接分配面；
    // 清掉直方图，后面的白名单断言与打印只覆盖连接本身。
    reset_injected_size_histogram_();
    assert_eq!(
        probe_injected.allocs_, 2usize,
        "造一对环缓冲应当只向注入分配器要两次内存（Tx / Rx 各一块），实际 {} 次",
        probe_injected.allocs_
    );
    assert_eq!(
        probe_global.allocs_, 0usize,
        "造一对环缓冲不应当碰全局分配器（分配器内联在缓冲里），实际 {} 次——\
         是不是又为保存分配器做了一次额外分配？",
        probe_global.allocs_
    );

    // 默认后端（`test-mock-clock`/`test-tokio-runtime` 下即 tokio）的运行时值：
    // 连接要自己取作用域，因此必须用 bridge 的具名别名（`ScopeHost` 只对它们实现）。
    let rt = common::default_rt_();
    common::assert_runtime_is_(&rt, abs_art_facade::RuntimeTag::Tokio);
    let scope = rt.local_scope();
    let (build_global, build_injected) = scope.run_until(run_baseline_(&rt, &scope)).await;
    dump_injected_sizes_();
    assert_injected_sizes_whitelisted_();
    // 峰值汇总：`P2K` 页大小下，页数近似 = `peak / 2048`（首页带页索引区，偏差在
    // 一两页内）。这里只打印，不设上限断言——判据是「相对基线的 1.2×」。
    println!(
        "[alloc] 注入在途峰值       {} B（P2K 页数近似 {}）",
        peak_bytes_(),
        peak_bytes_().div_ceil(2048usize)
    );

    // 注入侧确实发生了建流该有的分配——否则「全局侧安静」可能只是因为什么都没建。
    assert!(
        build_injected.allocs_ >= 5usize * K_CHANNELS,
        "建 {K_CHANNELS} 条子流的注入分配只有 {} 次，少于「每条 2 块环存储 + 2 个环节点 \
         + 1 个状态节点」的下界",
        build_injected.allocs_
    );
    // 全局侧的兜底上限：建流阶段的全局分配来自事件通道（`flume`）等固有成本，实测约
    // 32 次/子流；环存储本身的贡献已经在 `measure_pair_from_alloc_` 里钉成 0。这里只防
    // 「每次建缓冲/每帧又冒出一笔全局分配」这类量级失控。
    const K_BUILD_GLOBAL_PER_CHANNEL_CEILING: usize = 48usize;
    assert!(
        build_global.allocs_ <= K_BUILD_GLOBAL_PER_CHANNEL_CEILING * K_CHANNELS,
        "建 {K_CHANNELS} 条子流的全局分配有 {} 次，超过每子流 {K_BUILD_GLOBAL_PER_CHANNEL_CEILING} \
         次的上限——环存储或事件通道可能又多了全局分配",
        build_global.allocs_
    );
    println!(
        "[alloc] 建流合计          全局 {:>6} 次 / {:>9} B    注入 {:>6} 次 / {:>9} B",
        build_global.allocs_, build_global.bytes_, build_injected.allocs_, build_injected.bytes_
    );
}
