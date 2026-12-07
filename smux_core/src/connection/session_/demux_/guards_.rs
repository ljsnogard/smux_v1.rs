//! 解复用循环的收尾守卫与公共帧写入辅助。

//! 解复用循环：读帧、初审、写公共 RX、`Attach` 分发与唤醒；`TgReadGuard_` 也在这里。

use core::future::poll_fn;

use abs_cancel::TrCancellationToken;

use crate::{
    connection::{
        self as conn, MuxError, TrConnCfg,
        public_channel_::{ChunkWriteErr_, PublicChunkIo_},
        ring_::BufferedTx,
        signal_::ReadAttach_,
    },
    x_deps::abs_cancel,
};

use super::super::{
    local_table_::{ReadTable_, TgReadTable_},
    shared_::MuxShared_,
    util_::{race_cancel_, report_conn_failed_},
};

/// 把一条控制帧的「原始头 + 载荷」写进公共 RX ring（背压时 park 等空间）。
///
/// 写之前 `demux_loop` 已经做完帧级 / 路由级合法性初审；这里只负责搬运。返回
/// `WouldBlock` 时停在 RX 空间上，**不丢帧**（设计稿 §5.8）。
pub(super) async fn write_public_frame_async_<C, K>(
    public_rx_w: &mut BufferedTx,
    shared: &MuxShared_<C>,
    head: &[u8],
    payload: &[u8],
    cancel: &K,
) -> Result<(), MuxError>
where
    C: TrConnCfg,
    K: TrCancellationToken,
{
    loop {
        match PublicChunkIo_::try_write_chunk_(
            public_rx_w,
            head,
            payload,
            shared.max_packet_size_(),
        ) {
            Result::Ok(()) => {
                shared.public_().notify_rx_ready_();
                return Result::Ok(());
            }
            Result::Err(ChunkWriteErr_::WouldBlock) => {}
            Result::Err(_) => return Result::Err(MuxError::FrameTooLarge),
        }
        let wait_space = poll_fn(|cx| shared.public_().poll_rx_space_(cx));
        if race_cancel_(cancel, wait_space).await.is_none() {
            return Result::Err(MuxError::Cancelled);
        }
    }
}

//-- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ----
// 解复用循环
//-- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ----

/// 解复用循环**本地状态**的收尾守卫（规则与理由见 [`MuxLocalGuard_`]）。
///
/// 与复用侧对称、但**关的是另一半**：本循环持有每条子流**接收环的写端**，因此退出时
/// 要 `close()` 它——把「接收环为空而 park 的读者」唤醒（拿到 EOF 语义的 `Closing`）。
pub(super) struct DemuxLocalGuard_<'a, C>
where
    C: TrConnCfg,
{
    /// 本地读表：dock 对 → 该子流接收环的**写端**（本循环持有）。
    pub(super) table: ReadTable_<conn::ConnAllocCfg_<C>>,

    /// 连接共享面（上报关闭与读时钟用）。
    pub(super) mux_shared: &'a MuxShared_<C>,
}

impl<C> core::ops::Deref for DemuxLocalGuard_<'_, C>
where
    C: TrConnCfg,
{
    type Target = ReadTable_<conn::ConnAllocCfg_<C>>;

    fn deref(&self) -> &Self::Target {
        &self.table
    }
}

impl<C> core::ops::DerefMut for DemuxLocalGuard_<'_, C>
where
    C: TrConnCfg,
{
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.table
    }
}

impl<C> Drop for DemuxLocalGuard_<'_, C>
where
    C: TrConnCfg,
{
    fn drop(&mut self) {
        let failed = self.mux_shared.reg_.fail_kind_();
        let now_millis = self.mux_shared.conn_clock_().now_millis_();
        for (pair, entry) in self.table.iter_mut() {
            // 显式关掉生产端：把「接收环为空而 park 的读者」唤醒（拿到 `Closing`）。
            entry.writer_.close();
            if failed.is_some() {
                report_conn_failed_::<C>(self.mux_shared, &entry.owner_, pair.0, pair.1, now_millis);
            }
        }
        // `Attach` inbox 里还没取走的环半部：显式关闭，别让应用侧永久 park。
        while let Option::Some(attach) = self.mux_shared.reg_.take_read_attach_() {
            match attach {
                ReadAttach_::Channel { mut writer_, .. }
                | ReadAttach_::Telegraph { mut writer_, .. } => writer_.close(),
            }
        }
        self.mux_shared.reg_.close_read_inbox_();
    }
}

/// 解复用循环所持 telegraph 读表的**收尾守卫**。
///
/// 退出时**必须显式 `close()`** 每个接收环写端：`buffex` 的环半部被 drop 不会置位
/// 关闭标记，少了这一步，应用侧正 park 的 `recv_async` 永远醒不过来（与
/// [`DemuxLocalGuard_`] 对 channel 接收环的处理同一条理由）。
pub(super) struct TgReadGuard_<'a, C>
where
    C: TrConnCfg,
{
    /// telegraph 读表：`local_dock` → 接收环写端（本循环持有）。
    pub(super) table: TgReadTable_<conn::ConnAllocCfg_<C>>,

    /// 生命周期占位：守卫借在解复用循环的 `shared` 上（与 `table` 同寿命）。
    pub(super) _use_shared_: core::marker::PhantomData<&'a MuxShared_<C>>,
}

impl<C> core::ops::Deref for TgReadGuard_<'_, C>
where
    C: TrConnCfg,
{
    type Target = TgReadTable_<conn::ConnAllocCfg_<C>>;

    fn deref(&self) -> &Self::Target {
        &self.table
    }
}

impl<C> core::ops::DerefMut for TgReadGuard_<'_, C>
where
    C: TrConnCfg,
{
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.table
    }
}

impl<C> Drop for TgReadGuard_<'_, C>
where
    C: TrConnCfg,
{
    fn drop(&mut self) {
        for entry in self.table.values_mut() {
            entry.close_();
        }
    }
}
