//! 帧头的**逐字节**解析器（sans-IO 状态机）。
//!
//! 本模块是 [`super::frame_`] 里 [`read_header_async_`](super::frame_::read_header_async_)
//! 的替代实现，动机只有一条：**旧入口按字段索要字节，索要量一旦超过环容量就不可满足**
//! （见本模块末尾「为什么不能按字段索要」）。
//!
//! # 形状：定长内置缓冲 + 逐字节推进
//!
//! [`FrameHeaderParser`] 自带一个 `[u8; 9]` 的定长数组，随调用方逐字节喂入产生状态变化，
//! 直到帧头解析完成。它**不接触任何 IO**：喂字节是同步的，因此可以在没有异步上下文、
//! 没有分配器的场合使用（单元测试、`no_std` 环境、任何运行时）。
//!
//! ## 9 字节为什么够
//!
//! 字段是**逐个串行**解析的：任意时刻只有一个字段「在途」，而一个字段在线上最多是
//! `1` 字节自描述头 + `8` 字节大端值（[`FieldValType::BeU64`]）。因此内置缓冲只需
//! 覆盖「一个头字节 + 一个值」就够，**与帧长、字段数量无关**——这正是逐字节状态机
//! 相对「先收完整帧」的核心优势，与握手侧 `codec_` 的结论同源。
//!
//! # 状态划分
//!
//! ```text
//! Start  --帧首字节-->  FieldHeader  --自描述头字节-->  FieldValue(width)
//! FieldValue --收满 width 字节-->  FieldHeader（或 Done）
//! ```
//!
//! - `Start`：等帧首字节，一次拆出 `kind`（低 4 位）与 `flags`（高 4 位）；
//! - `FieldHeader`：等自描述头字节，一次拆出 `field_id`（低 4 位）与 `val_type`
//!   （bit 4..=6；bit 7 是保留位，按 [`K_VAL_TYPE_MASK`] 忽略）。**标识与宽度的
//!   相容性校验在这里完成**，这样「宽度非法」不必等值字节到齐才报；
//! - `FieldValue`：把值字节**就地缓存进内置定长缓冲**，收满即按大端解码、按标识归位，
//!   然后回到 `FieldHeader`。读到 `PayloadLen` 时头结束。
//!
//! # 消费不变量（调用方最需要知道的一条）
//!
//! [`FrameHeaderParser::consume_byte_`] **只要还需要更多输入，就必定消费这 1 个字节**
//! ——包括「这 1 个字节正好让帧头完成」（[`Consume_::Done`]）或「正好判定帧头非法」
//! （[`Consume_::Failed`]）两种情况。反过来，一旦出了结论，重复喂入一律返回既成结论、
//! **不消费**。
//!
//! 这条不变量让喂字节的循环不必回退、也不必自己缓存字节，因此在字节流上**不会丢字节**；
//! 调用方只有在「已经知道帧头完成、但最后一个字节已经喂进去」时才需要
//! [`FrameHeaderParser::finish_`]。
//!
//! # 与旧实现的关系
//!
//! 校验规则（必需字段、字段重复、字段与 `kind` 的组合、保留值）与旧入口**逐条对应**；
//! 输出仍是同一个 [`FrameHeader`]，出错仍是同一组 [`MuxError`] 变体。其中
//! [`decode_dock_field_`](super::frame_::decode_dock_field_) 与
//! [`requires_window_report_`](super::frame_::requires_window_report_) 直接复用旧模块的
//! 实现，避免两处各写一份「哪些帧需要窗口通告」。
//!
//! # 为什么不能按字段索要字节
//!
//! 旧入口用 `ReadCursor` 按字段索要 `Demand::exactly(width)`。`buffex::ring` 在
//! `min_len > cap` 时直接返回 `ConsumerError::Unsatisfiable`（终态，不会被 pump 循环
//! 重试），因此**环容量小于字段宽度时整条连接失败**：容量 `1` 的环连一个 2 字节的
//! `RemoteDock` 都读不出来。按字节索要（`Demand::exactly(1)`）后 `min_len == 1`，
//! 恒不超过任何合法容量，这条失败路径**从构造上不再存在**。

use abs_buff::{
    TrBuffRead,
    error::{ReadErrTag, TrTaggedError},
};
use abs_cancel::TrCancellationToken;

use crate::{
    connection::{
        MuxError,
        frame_::FrameHeader,
    },
    wire_io_::{CursorError, ReadCursor},
    x_deps::{abs_buff, abs_cancel},
};

use super::{Consume_, FrameHeaderParser};

/// 从读半边解析出一个帧头（逐字节喂入状态机）。
///
/// 与旧入口 [`read_header_async_`](super::frame_::read_header_async_) 的区别只在
/// **索取粒度**：本函数内部**每次只索要 1 个字节**（`Demand::exactly(1)`），
/// 因此 `min_len == 1` 恒不超过任何合法环容量——旧入口「按字段索要 `width` 字节」
/// 在环容量小于 `width` 时会拿到终态的 `Unsatisfiable` 而使整条连接失败
/// （见模块文档 §「为什么不能按字段索要字节」）。
///
/// 语义与旧入口一致：读到 `PayloadLen` 字段为止，随后由调用方按
/// [`FrameHeader::payload_len`] 读取载荷；任一步失败即整帧失败（不保留部分状态，
/// 因为连接随后即终止）。
///
/// # Errors
///
/// - 未知 / 保留的 `kind` 或字段标识、非法宽度 → [`MuxError::UnsupportedField`]；
/// - 缺少必需字段、字段重复、字段与 `Kind` 的组合不符 → [`MuxError::MalformedFrame`]；
/// - dock 取保留值 → [`MuxError::ReservedDock`]；
/// - 底层读失败 → [`MuxError::Transport`]`{ write: false }`；
/// - 读满一帧头之前对端关闭 → [`MuxError::PeerClosed`]；
/// - 令牌被触发 → [`MuxError::Cancelled`]。
pub(crate) async fn read_header_async_<R, K>(
    rx: &mut R,
    cancel: K,
) -> Result<(FrameHeader, usize), MuxError>
where
    R: TrBuffRead<u8>,
    K: TrCancellationToken,
{
    let mut parser = FrameHeaderParser::new();
    let mut cursor = ReadCursor::new_(rx);

    loop {
        // 每次只要 1 个字节：任何合法容量（`buffex` 的下限是 1）都满足这个下限，
        // 因此不会出现上限低于下限的 `Unsatisfiable`。
        let byte = match cursor.read_byte_async_(cancel.child_token()).await {
            Result::Ok(byte) => byte,
            Result::Err(err) => return Result::Err(map_read_cursor_err_(err)),
        };

        match parser.consume_byte_(byte) {
            Consume_::Pending => continue,
            // 第二个分量是**帧头长度**（逐字节状态机自己数的已消费字节数）：
            // 调用方把它与 `payload_len` 相加，就得到该帧的**线上总字节数**。
            Consume_::Done(header) => return Result::Ok((header, parser.consumed_len_())),
            Consume_::Failed(err) => return Result::Err(err),
        }
    }
}

/// 把读游标错误映射为连接错误。
///
/// 与 [`super::frame_::read_header_async_`] 的映射基本同一套，两处按标签细化：
///
/// - [`ReadErrTag::Cancelled`] → [`MuxError::Cancelled`]（而不是笼统的读方向传输错误）；
/// - [`ReadErrTag::Closing`] → [`MuxError::PeerClosed`]：底层用这个标签表示「不会再有
///   数据了」。切片读源在耗尽时报的就是它，环读端在写端已关闭且环已排空时报的也是它。
///
/// 于是「对端关闭」无论经 [`CursorError::PeerClosed`] 还是经 `Closing` 标签抵达，
/// 都收敛成同一个 [`MuxError::PeerClosed`]。
fn map_read_cursor_err_<E>(err: CursorError<E, ()>) -> MuxError
where
    E: TrTaggedError<ReadErrTag>,
{
    match err {
        CursorError::Read(err) => match err.err_tag() {
            ReadErrTag::Cancelled => MuxError::Cancelled,
            ReadErrTag::Closing => MuxError::PeerClosed,
            _ => MuxError::Transport { write: false },
        },
        CursorError::Write(()) => MuxError::Transport { write: true },
        CursorError::PeerClosed => MuxError::PeerClosed,
    }
}

/// 同步解析一段完整的帧头字节。
///
/// 返回 `(FrameHeader, 帧头字节数)`；载荷从返回的偏移开始。供 `main_loop` 从公共
/// 报文子流读到整帧字节后使用：不分配、不 `async`，只跑一次已成熟的逐字节状态机。
///
/// # Errors
///
/// 与 [`FrameHeaderParser::consume_byte_`] 相同；字节不足以构成完整帧头时返回
/// [`MuxError::MalformedFrame`]。
pub(crate) fn decode_header_sync_(bytes: &[u8]) -> Result<(FrameHeader, usize), MuxError> {
    let mut parser = FrameHeaderParser::new();
    for (idx, &byte) in bytes.iter().enumerate() {
        match parser.consume_byte_(byte) {
            Consume_::Pending => {}
            Consume_::Done(header) => return Result::Ok((header, idx + 1usize)),
            Consume_::Failed(err) => return Result::Err(err),
        }
    }
    Result::Err(MuxError::MalformedFrame)
}

