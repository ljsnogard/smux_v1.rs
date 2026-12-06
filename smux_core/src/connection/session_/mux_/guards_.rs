//! 复用循环的收尾守卫：本地表 + 传输写半边。

//! 复用循环：公共 chunk 优先搬运、本地表扫描、`park` 与收尾守卫。

use core::ptr::NonNull;

use abs_buff::TrBuffTryFlush;

use crate::{
    connection::{
        self as conn, TrConnCfg,
        signal_::WriteAttach_,
    },
    x_deps::abs_buff,
};

use super::super::{
    local_table_::WriteTable_,
    shared_::MuxShared_,
    util_::report_conn_failed_,
};


/// 复用循环**本地状态**的收尾守卫（表 + 事件队列各一个）。
///
/// # 为什么必须显式 `close()`
///
/// 应用侧的写者可能正 park 在「发送环满」上、读者正 park 在「接收环为空」上；而
/// `buffex` 的环半部 **drop 不置关闭位、也不唤醒对端**，事件通道的消费者又正是这个
/// 正在退出的循环。于是「循环退出 ⇒ 表被丢掉」**不产生任何唤醒**：应用那半部永远
/// 睡下去——这就是「连接级失败之后应用无期限挂起」的机制。`close()` 是唯一既置关闭位
/// 又唤醒对端的方式，而这一半的持有者只有本循环。
///
/// # 为什么分成「表」与「事件队列」两个守卫
///
/// 半部有两拨：一拨已经进了本地表，另一拨（`Attach`）还**躺在事件队列里**——连接完全
/// 可能在子流刚建好、循环还没取走那条事件时就结束，此时应用已经拿着另一半。两拨都要
/// 收尾，漏掉后者同样是永久挂起。
///
/// # 为什么用 `Deref` 转发而不是把守卫穿进主体
///
/// 主体逐字不动（`table.get_mut(..)` / `events.try_take_event_()` 经自动解引用照常
/// 工作），收尾因此与「表 / 队列的生命周期」绑定：**任何**退出路径（正常返回、取消、
/// 连接级失败，乃至 panic 展开）都会跑到，不必在每个 `return` 前手写一遍。
pub(super) struct MuxLocalGuard_<'a, C>
where
    C: TrConnCfg,
{
    /// 本地写表：dock 对 → 该子流发送环的**读端**（本循环持有）。
    pub(super) table: WriteTable_<conn::ConnAllocCfg_<C>>,

    /// 连接共享面（上报关闭与读时钟用）。
    pub(super) shared: &'a MuxShared_<C>,
}

impl<C> core::ops::Deref for MuxLocalGuard_<'_, C>
where
    C: TrConnCfg,
{
    type Target = WriteTable_<conn::ConnAllocCfg_<C>>;

    fn deref(&self) -> &Self::Target {
        &self.table
    }
}

impl<C> core::ops::DerefMut for MuxLocalGuard_<'_, C>
where
    C: TrConnCfg,
{
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.table
    }
}

impl<C> Drop for MuxLocalGuard_<'_, C>
where
    C: TrConnCfg,
{
    fn drop(&mut self) {
        let failed = self.shared.reg_.fail_kind_();
        let now_millis = self.shared.conn_clock_().now_millis_();
        for (pair, entry) in self.table.iter_mut() {
            // 显式关掉消费端：把「发送环已满而 park 的写者」唤醒（拿到 `Closing`）。
            entry.reader_.close();
            if failed.is_some() {
                report_conn_failed_::<C>(self.shared, &entry.owner_, pair.0, pair.1, now_millis);
            }
        }
        // `Attach` inbox 里还没取走的环半部：显式关闭，别让应用侧永久 park。
        while let Option::Some(attach) = self.shared.reg_.take_write_attach_() {
            match attach {
                WriteAttach_::Channel { mut reader_, .. }
                | WriteAttach_::Telegraph { mut reader_, .. } => reader_.close(),
                // 零 payload 的信号：没有环半部要关。
                WriteAttach_::TgReady { .. } => {}
            }
        }
        self.shared.reg_.close_write_inbox_();
    }
}

/// 传输写半边的**收尾守卫**：本循环退出时封口（[`TrBuffTryFlush::close`]）。
///
/// # 为什么用守卫、而不是在循环末尾手写一次
///
/// 复用循环有多条退出路径（取消、事件轮询被取消、处理事件/发数据/finalize 出错……），
/// 它们分散在几十行里，靠"记得每处都补一次 close"极不可靠。守卫把这件事绑到**作用域
/// 退出**这一个事件上：无论走哪条路径，都会封口一次。
///
/// # 为什么用同步的 `close` 而不是 await `flush_async` + `close_async`
///
/// [`TrBuffTryFlush::close`] 的契约是"**不再有新数据**并唤醒下游排空方"；而"把已提交
/// 的字节真正交给设备"由**下游**自己完成（全被动环由调用方的排空泵、自驱动适配器由
/// 后台泵、按需适配器由下一次 `flush_async`）。因此退出时**不需要**在本循环里 await：
///
/// * 本循环已经把所有帧提交进传输；
/// * 封口之后，"排空 + 设备 `shutdown` + 等泵退出"是下游的事，由调用方或适配器承担。
///
/// 这也让守卫能安全地只依赖同步入口——`Drop` 里不能 await。
///
/// # 为什么不直接持有 `&'a mut W`
///
/// 循环体在几十处把 `&mut tx_stage` 交给辅助函数；守卫若长期借用它，那些调用点全部
/// 变成"二次可变借用"。守卫因此只存一个指向该栈上局部量的指针——它**只为 `Drop` 而
/// 存在**：构造后不再被读、写或移动，声明点在 `tx_stage` 之后，因此 `tx_stage` 一定活
/// 得比守卫久。
pub(crate) struct TxSealGuard_<W>
where
    W: TrBuffTryFlush<u8>,
{
    /// 指向被守卫的传输写半边（借用关系见类型文档末节的说明）。
    pub(super) tx_: NonNull<W>,
}

impl<W> Drop for TxSealGuard_<W>
where
    W: TrBuffTryFlush<u8>,
{
    fn drop(&mut self) {
        // SAFETY: 构造点只由 `NonNull::from(&mut tx_stage)` 得到，其声明点在该局部量
        // 之后，且本守卫是栈上值：它一定在 `tx_stage` 之前析构。守卫只存指针、不派生
        // 任何别名；`Drop` 期间循环体对 `tx_stage` 的借用都已结束，因此这里 `as_mut`
        // 不会与任何活跃借用重叠。
        let tx = unsafe { self.tx_.as_mut() };
        // 先尽量把已提交的数据推出去（对全被动环与按需适配器都可能立刻有进展），
        // 再封口。两者的失败都不改变"必须封口"这件事，因此忽略返回值——
        // 真正的设备错误会经由传输自己的错误槽（`take_error`）交给调用方。
        let _ = tx.try_flush();
        let _ = tx.close();
    }
}
