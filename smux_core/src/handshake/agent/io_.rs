//! 握手帧的读写 / 刷出与协商器调用辅助。

//! 握手 IO 层：成帧读写、发起方 / 等待方对象与状态机。
//!
//! 帧的线格式与协商规则见 [`crate::handshake`] 模块文档；纯编解码见私有模块
//! `codec_`。本模块对外只暴露两个对象：
//!
//! - [`HandshakeAgent`]：拥有收发通道。
//! - [`HandshakeAgent::listen_async`]：同一个对象执行完整的等待方流程。
//!
//! 两者成功后都向调用者交付 [`HandshakeDelivery`]：协商好的规格
//! （[`HandshakeOpts`]）以及一对 `Tx` / `Rx`，供后续连接层继续使用。
//!
//! # 边接收边协商
//!
//! 收到的那一帧（发起方收 `ACCEPT`、等待方收 `INVITE`）**不是**先整帧读完再
//! 交给上层：读侧状态机每解析出一个条目就立刻把它交给 [`TrNegotiator`]。一旦
//! 协商器拒绝，本端**不再读剩余条目**，立即回 `REJECT` 并终止握手
//! （模块文档 §7.5、§9；`dev-notes.md` D4）。
//!
//! CRC 与协商**彻底分离**：协商器只看得到条目，不看校验值；协商走完之后若已
//! 读完整帧，则 `crc` 比对一票否决——校验失败时整次协商作废（`dev-notes.md`
//! D1）。协商器提前接受、没有把条目区读到底时，本端会继续读完并照常做校验。
//!
//! # 调用约定
//!
//! 两个握手方法都会**消耗**对象自身，返回 `gen_may_cancel_future` 生成的
//! future；future 完成后把收发通道归还。返回的 future 可以直接 `.await`
//! （不可取消），也可以先 `.may_cancel_with(cancel)` 再 `.await`。
//!
//! # 取消
//!
//! 取消发生在帧中途时，本次握手判定失败并返回
//! [`HandshakeError::Cancelled`]；调用方必须关闭底层传输，v1 不支持断点续读。


use abs_async_iter::TrAsyncIterator;
use abs_buff::{TrBuffFlush, TrBuffWrite};
use abs_cancel::{TrCancellationToken, TrMayCancel};

use super::TrNegotiator;

use crate::{
    handshake::{
        K_REJECT_MAGIC,
        codec_::{
            K_DEFAULT_CHECKSUM, write_frame_,
        },
        error::{HandshakeError, from_write_frame_err_, map_write_err_},
        opts::K_BASIC_KEY_COUNT,
    },
    x_deps::{abs_buff, abs_cancel},
};

/// 协商策略：逐条判断对端提出的协商条目是否可接受。
///
/// 实现者拿到的是一个**异步条目流**；每条条目在被解析出来的**那一刻**就交给
/// `should_accept_async`，因此不必等整帧收完。实现应当：
///
/// 1. 循环调用 `entries.next_async().await`，每拿到一条就立刻判断；
/// 2. 全部条目都接受时返回 `true`；
/// 3. 遇到不可接受的条目时**立即**返回 `false`——调用方随即发送 `REJECT`，
///    并且**不会**再读剩余条目（模块文档 §7.5）。
///
/// 返回的 future 支持通过 [`TrMayCancel`] 主动取消。
///
/// # 条目类型
///
/// [`TrNegotiator::Entry`] 的生命周期与 `self` 的借用生命周期相互独立，因此
/// 实现可以返回借用读缓冲的条目类型；本 crate 内部把它实例化为
/// [`NegotiationEntry`]。
/// 把条目流交给协商器并等待结论。
///
/// 条目流由 [`FrameReader`] 的 [`TrAsyncIterator`] 实现提供：每产出一条就交给
/// 协商器判断，因此条目是**边收边判**的。
///
/// 取消由 `cancel` 统一施加（符合 AGENTS.md 纪律 4）；读侧的取消另由读状态机
/// 内部持有的令牌克隆在每次 `read_async` 上生效。
pub(super) async fn negotiate_async<'m, D, I, K>(
    negotiator: &'m mut D,
    entries: I,
    cancel: K,
) -> bool
where
    D: TrNegotiator,
    I: TrAsyncIterator<Item = D::Entry<'m>> + 'm,
    K: TrCancellationToken + 'm,
{
    negotiator
        .should_accept_async(entries)
        .may_cancel_with(cancel)
        .await
}

/// 把**刚才写出的握手帧**真的推出去（推完才继续下一步）。
///
/// # 为什么握手必须自己 flush
///
/// 写半边只需要 "能借段"，但"提交进环"不等于"字节已经上网"：
///
/// * 自驱动适配器（`try_new_local` / compio）背后有后台泵，本调用只是等它追上；
/// * **按需适配器（`try_new`）背后没有人**——`write_async` 只在等空间的过程中顺带推
///   上一轮的数据，因此**最后一段永远留在环里**。握手是"写完就等对端回执"的形态，
///   一旦不 flush，`INVITE` 会永久停在环里，双方各自 park 在自己的读上（静默挂起）。
///
/// 本函数把这件事收进协议层：调用方因此可以自由选择 `try_new` 或 `try_new_local`，
/// 不必为了"让握手帧出去"而被迫装配自驱动泵。
///
/// Flush out the handshake frame just written before awaiting the peer's reply;
/// without this the last segment stays in the ring for caller-driven adapters.
pub(super) async fn flush_frame_async_<W, RE, K>(
    tx: &mut W,
    cancel: K,
) -> Result<(), HandshakeError<RE, W::Err>>
where
    W: TrBuffFlush<u8>,
    K: TrCancellationToken,
{
    tx.flush_async()
        .may_cancel_with(cancel.child_token())
        .await
        .map_err(map_write_err_)
}

/// 编码并写出一个握手帧（默认 CRC-16/XMODEM）。
///
/// 写侧逐字段推进、边写边算校验，**不预成形整帧**。
/// 写一帧并立即刷出（握手中请求 / 应答帧的公共前后缀）。
pub(super) async fn write_flush_frame_async_<W, RE, K>(
    tx: &mut W,
    magic: [u8; 4],
    values: &[Option<usize>; K_BASIC_KEY_COUNT],
    cancel: K,
) -> Result<(), HandshakeError<RE, W::Err>>
where
    W: TrBuffWrite<u8> + TrBuffFlush<u8>,
    K: TrCancellationToken,
{
    write_frame_async_(tx, magic, values, cancel.child_token()).await?;
    flush_frame_async_(tx, cancel.child_token()).await
}

/// 静默回一条 `REJECT`：写失败也不改变调用方已经确定的本地错误结论。
pub(super) async fn send_reject_quietly_<W, RE, K>(
    tx: &mut W,
    empty: &[Option<usize>; K_BASIC_KEY_COUNT],
    cancel: K,
) where
    W: TrBuffWrite<u8>,
    K: TrCancellationToken,
{
    let _ = write_frame_async_::<W, K, RE>(tx, K_REJECT_MAGIC, empty, cancel).await;
}

pub(super) async fn write_frame_async_<W, K, RE>(
    tx: &mut W,
    magic: [u8; 4],
    values: &[Option<usize>; K_BASIC_KEY_COUNT],
    cancel: K,
) -> Result<(), HandshakeError<RE, W::Err>>
where
    W: TrBuffWrite<u8>,
    K: TrCancellationToken,
{
    write_frame_(tx, magic, values, &K_DEFAULT_CHECKSUM, cancel.child_token())
        .await
        .map_err(from_write_frame_err_)
}

