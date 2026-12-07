//! 面向 [`TrBuffRead`] / [`TrBuffWrite`] 的「读满 / 写全」字节游标。
//!
//! 握手帧与复用帧都按「自描述字段序列」成形，两者都要把底层按需借出的段拼成
//! 定长的字节序列（读侧），或把一段字节分多次写出去（写侧）。「读满 / 写全」的
//! 通用循环已经收口到 `abs_buff` 的 `read_all_async` / `write_all_async`，本模块
//! 只保留协议侧的错误映射与按字节读取的便利入口。
//!
//! 错误类型保持中立（[`CursorError`]），由各协议模块自行映射：握手侧映射为
//! `WireError`，复用侧映射为 [`MuxError`](crate::connection::MuxError)。
//!
//! 本模块是 crate 内部实现细节，不对外导出。

use abs_buff::{IncompleteError, TrBuffRead, TrBuffWrite};
use abs_cancel::{TrCancellationToken, TrMayCancel};

use crate::x_deps::{abs_buff, abs_cancel};

/// 字节游标操作失败。
///
/// 只表达「底层怎么失败的」，不含任何协议语义；两个协议模块各自把它映射成
/// 面向使用者的错误类型。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum CursorError<RE, WE> {
    /// 底层读半边失败。
    Read(RE),

    /// 底层写半边失败。
    Write(WE),

    /// 未读满 / 未写完时对端已关闭。
    PeerClosed,
}

/// 读侧游标：按目标长度读满。
///
/// 底层缓冲可能一次只交付部分字节；「继续借段直到读满」由
/// [`TrBuffRead::read_all_async`] 负责，本游标只把结果翻译成协议无关的错误。
/// 这里**不累计帧长**、也**不设帧长上限**：帧长本身是无界的（见各协议模块文档）。
pub(crate) struct ReadCursor<'f, R> {
    buff_: &'f mut R,
}

impl<'f, R> ReadCursor<'f, R>
where
    R: TrBuffRead<u8>,
{
    /// 用读半边包出一个游标。
    pub(crate) fn new_(buff: &'f mut R) -> Self {
        ReadCursor { buff_: buff }
    }

    /// 读满一个字节。
    ///
    /// # Errors
    ///
    /// 底层读失败 → [`CursorError::Read`]；读满之前对端关闭 →
    /// [`CursorError::PeerClosed`]。
    pub(crate) async fn read_byte_async_<K>(
        &mut self,
        cancel: K,
    ) -> Result<u8, CursorError<R::Err, ()>>
    where
        K: TrCancellationToken,
    {
        let mut one = [0u8; 1];
        self.read_async_(&mut one, cancel).await?;
        Result::Ok(one[0])
    }

    /// 读满 `out`。
    ///
    /// # 为什么不会碰到 `Unsatisfiable`
    ///
    /// `read_all_async` 每次按「剩余容量」发出 `Demand::no_more_than(n)`：上界含端点、
    /// 下限无约束，因此环容量再小也不会构造出「下限大于容量」的请求
    /// （`buffex::ring` 的 `Unsatisfiable` 只会由下限大于容量触发）。耗尽 `out` 之前
    /// 若设备报终止性错误或无法推进，则按错误返回。
    ///
    /// # Errors
    ///
    /// 同 [`ReadCursor::read_byte_async_`]。
    pub(crate) async fn read_async_<K>(
        &mut self,
        out: &mut [u8],
        cancel: K,
    ) -> Result<(), CursorError<R::Err, ()>>
    where
        K: TrCancellationToken,
    {
        if out.is_empty() {
            return Result::Ok(());
        }
        // 全量读由 `abs_buff` 的 `read_all_async` 负责：它保证「要么读满、要么
        // 返回带完成量的错误」，这里只把结果翻译成游标的错误类型。
        let res = self
            .buff_
            .read_all_async(out)
            .may_cancel_with(cancel.child_token())
            .await;
        match res {
            Result::Ok(_) => Result::Ok(()),
            Result::Err(IncompleteError::Io { err, .. }) => Result::Err(CursorError::Read(err)),
            // 设备没有终止性错误却无法推进：与旧实现的「空段/零进展」一样按
            // 对端关闭处理，避免上层把它误判成可以重试的状态。
            Result::Err(IncompleteError::Unsatisfied { .. }) => {
                Result::Err(CursorError::PeerClosed)
            }
        }
    }
}

/// 写出 `bytes` 的全部内容。
///
/// 与读侧对称：「继续借段直到写完」由 [`TrBuffWrite::write_all_async`] 负责；
/// `&[u8]` 直接作为 `IntoSegmRef` 来源，不需要手写 `unsafe` 重解释成
/// `MaybeUninit` 切片。`write_all_async` 同样使用 `Demand::no_more_than`，
/// 因此环容量再小也写得完一整帧。
///
/// # Errors
///
/// 底层写失败 → [`CursorError::Write`]；写完之前对端关闭 →
/// [`CursorError::PeerClosed`]。
pub(crate) async fn write_all_async_<W, K>(
    buff: &mut W,
    bytes: &[u8],
    cancel: K,
) -> Result<(), CursorError<(), W::Err>>
where
    W: TrBuffWrite<u8>,
    K: TrCancellationToken,
{
    // 全量写由 `abs_buff` 的 `write_all_async` 负责：`&[u8]` 直接作为
    // `IntoSegmRef` 来源，无需再手写借段循环。这里只翻译错误类型。
    let res = buff
        .write_all_async(bytes)
        .may_cancel_with(cancel.child_token())
        .await;
    match res {
        Result::Ok(_) => Result::Ok(()),
        Result::Err(IncompleteError::Io { err, .. }) => Result::Err(CursorError::Write(err)),
        Result::Err(IncompleteError::Unsatisfied { .. }) => Result::Err(CursorError::PeerClosed),
    }
}
