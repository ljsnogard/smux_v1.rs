//! 建流拒绝（reject）的 step 函数。


use abs_buff::convert::IntoBuffRead;
use abs_cancel::TrCancellationToken;
use gen_mcf2::gen_may_cancel_future;
use mm_ptr::Owned;

use super::super::{ChannelHandle, HandleError};
use super::super::install_::submit_reject_;

use crate::{
    connection::{
        EstablishRole_, MuxError, TrConnCfg,
        util_::read_available_into_slice_,
    },
    x_deps::{abs_buff, abs_cancel, gen_mcf2},
};

/// [`TrChannelHandle::accept_async`] 的 step 函数：**建流最终裁决**。
#[gen_may_cancel_future(MuxReject, pub, new(pub(crate)))]
async fn mux_reject_async_<'f, C, R, K>(
    handle: &'f mut ChannelHandle<C>,
    reason: R,
    cancel: K,
) -> Result<usize, HandleError>
where
    C: 'f + TrConnCfg,
    R: 'f + IntoBuffRead<u8>,
    K: TrCancellationToken,
{
    let conn = handle.conn_.clone();
    let local = handle.local_dock_;
    let remote = handle.remote_dock_;

    if let Option::Some(reason) = handle.accepted_owner_.abort_reason_() {
        handle.settled_ = true;
        return Result::Err(HandleError::Mux(reason));
    }
    if handle.accepted_owner_.is_aborted_() {
        handle.settled_ = true;
        return Result::Err(HandleError::Mux(MuxError::IdleTimeout));
    }

    // 取消只能截断「理由载荷」，不能不让拒绝发生：先记下取消，照常裁决。
    let cancelled = cancel.is_cancelled();
    let cap = conn.core_().config_().pending_msg_capacity();
    let Result::Ok(mut payload) =
        Owned::<[u8], crate::connection::ConnAlloc_<C>>::try_new_slice(
            cap.saturating_add(1usize),
            |_i, slot| {
                slot.write(0u8);
            },
            conn.core_().reg_().registry_alloc_(),
        )
    else {
        return Result::Err(HandleError::Mux(MuxError::Closed));
    };
    let written = read_available_into_slice_(reason, &mut payload[..], cancel.child_token()).await;
    if written > cap {
        handle.settled_ = true;
        return Result::Err(HandleError::Mux(MuxError::FrameTooLarge));
    }
    if handle
        .msg_
        .write_outgoing_(&payload[..written], cap)
        .is_err()
    {
        handle.settled_ = true;
        return Result::Err(HandleError::Mux(MuxError::FrameTooLarge));
    }
    let role_ = if handle.is_initiator_ {
        EstablishRole_::Initiator
    } else {
        EstablishRole_::Responder
    };
    if let Result::Err(err) = submit_reject_(
        &conn,
        local,
        remote,
        handle.accepted_owner_.clone(),
        role_,
        cancel.child_token(),
    )
    .await
    {
        handle.settled_ = true;
        return Result::Err(err);
    }
    handle.settled_ = true;
    handle.accepted_owner_.set_establish_settled_();
    if cancelled {
        return Result::Err(HandleError::Cancelled);
    }
    Result::Ok(written)
}

