//! 建流期 message 读取（read_message）的 step 函数。

use core::future::poll_fn;

use abs_buff::TrBuffWrite;
use abs_cancel::TrCancellationToken;
use gen_mcf2::gen_may_cancel_future;

use super::super::{ChannelHandle, HandleError};

use crate::{
    connection::{
        MuxError, TrConnCfg,
        public_channel_::ChunkReadState_,
        session_::enqueue_frame_,
    },
    x_deps::{abs_buff, abs_cancel, gen_mcf2},
};

/// [`TrChannelHandle::accept_async`] 的 step 函数：**建流最终裁决**。
/// [`TrChannelHandle::read_message_async`] 的 step 函数。
#[gen_may_cancel_future(MuxReadMessage, pub, new(pub(crate)))]
async fn mux_read_message_async_<'f, C, W, K>(
    handle: &'f mut ChannelHandle<C>,
    sink: &'f mut W,
    cancel: K,
) -> Result<usize, HandleError>
where
    C: TrConnCfg + 'f,

    W: TrBuffWrite<u8> + 'f,
    K: TrCancellationToken,
{
    let cap = handle.conn_.core_().config_().pending_msg_capacity();
    let mut state = ChunkReadState_::new_message_();
    // 线上是 `*chunk + 0x0000`：逐块取内容、立刻写进 sink，直到终止块。调用方拿到的
    // 是一条**连贯的流**（总字节数 = 各块内容之和），内容格式由调用方解释。
    const K_READ_MSG_CHUNK: usize = 1024usize;
    let mut buf = [0u8; K_READ_MSG_CHUNK];
    let mut total = 0usize;
    loop {
        if cancel.is_cancelled() {
            return Result::Err(HandleError::Cancelled);
        }
        let len = loop {
            match handle.msg_.read_prefix_incoming_(&mut state, cap) {
                Result::Ok(Option::Some(len)) => break len,
                Result::Ok(Option::None) => {
                    let _ = poll_fn(|cx| handle.msg_.poll_incoming_readable_(cx)).await;
                }
                Result::Err(_) => return Result::Err(HandleError::Mux(MuxError::MalformedFrame)),
            }
            if cancel.is_cancelled() {
                return Result::Err(HandleError::Cancelled);
            }
        };
        // `0x0000` 是终止块（空 message 直接走到这里）。
        if len == 0usize {
            break;
        }
        if total.saturating_add(len) > cap {
            return Result::Err(HandleError::Mux(MuxError::FrameTooLarge));
        }
        let mut left = len;
        while left > 0usize {
            let want = core::cmp::min(buf.len(), left);
            match handle
                .msg_
                .read_body_incoming_(&mut state, &mut buf[..want])
            {
                Result::Ok(n) if n > 0usize => {
                    enqueue_frame_(sink, &buf[..n], cancel.child_token()).await?;
                    left -= n;
                    total += n;
                }
                Result::Ok(_) => {
                    let _ = poll_fn(|cx| handle.msg_.poll_incoming_readable_(cx)).await;
                    if cancel.is_cancelled() {
                        return Result::Err(HandleError::Cancelled);
                    }
                }
                Result::Err(_) => return Result::Err(HandleError::Mux(MuxError::MalformedFrame)),
            }
        }
    }
    Result::Ok(total)
}

