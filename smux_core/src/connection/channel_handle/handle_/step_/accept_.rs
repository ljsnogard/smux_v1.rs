//! 建流接受（accept）的 step 函数。


use abs_buff::convert::IntoBuffRead;
use abs_cancel::TrCancellationToken;
use gen_mcf2::gen_may_cancel_future;
use mm_ptr::Owned;

use super::super::{AcceptOutcomeProj_, ChannelHandle, HandleError, abort_pending_};
use super::super::install_::{attach_channel_async_, submit_accept_};

use crate::{
    connection::{
        EstablishRole_, MuxError, TrConnCfg,
        owner_::{ChannelOwner_, EstablishOutcome_, wait_establish_},
        util_::read_available_into_slice_,
    },
    x_deps::{abs_buff, abs_cancel, gen_mcf2},
};

/// [`TrChannelHandle::accept_async`] 的 step 函数：**建流最终裁决**。
#[gen_may_cancel_future(MuxAccept, pub, new(pub(crate)))]
async fn mux_accept_async_<'f, C, R, K>(
    handle: &'f mut ChannelHandle<C>,
    welcome: R,
    accepted: AcceptOutcomeProj_<C>,
    cancel: K,
) -> AcceptOutcomeProj_<C>
where
    C: 'f + TrConnCfg,
    R: 'f + IntoBuffRead<u8>,
    K: TrCancellationToken,
{
    let conn = handle.conn_.clone();
    let local = handle.local_dock_;
    let remote = handle.remote_dock_;

    // 环已经建好（同步、不取锁）；下面**取注册表锁的两步都在可取消的异步上下文里**。
    let (tx, rx) = accepted?;
    // 建环时若 inbox 满，`Attach` 被带回到 `pending_attach_`；这里在异步上下文里补投。
    if let Option::Some((pending_w, pending_r)) = handle.pending_attach_.take()
        && let Result::Err(err) =
            attach_channel_async_(&conn, pending_w, pending_r, cancel.child_token()).await
    {
        handle.settled_ = true;
        abort_pending_::<C>(conn.core_().control_(), &handle.accepted_owner_);
        return Result::Err(err);
    }
    let owner = handle.accepted_owner_.clone();

    if let Option::Some(reason) = owner.abort_reason_() {
        handle.settled_ = true;
        return Result::Err(HandleError::Mux(reason));
    }
    if owner.is_aborted_() {
        handle.settled_ = true;
        return Result::Err(HandleError::Mux(MuxError::IdleTimeout));
    }
    if cancel.is_cancelled() {
        abort_pending_::<C>(conn.core_().control_(), &handle.accepted_owner_);
        handle.settled_ = true;
        return Result::Err(HandleError::Cancelled);
    }

    // 响应方要从 `welcome`（源）读出欢迎信息，写进 message ring；main 会在 `ACCEPT`
    // 里把它按分块编码发出。发起方的 outgoing 已经是 `open_channel_async` 写好的
    // 开场消息，**不能覆盖**——它的 welcome 参数没有意义，按要求忽略。
    if !handle.is_initiator_ {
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
        let filled =
            read_available_into_slice_(welcome, &mut payload[..], cancel.child_token()).await;
        // 读到 `cap + 1` 字节即超长：在写 ring 之前拒绝，避免发半条 / 超长帧。
        if filled > cap {
            handle.settled_ = true;
            abort_pending_::<C>(conn.core_().control_(), &handle.accepted_owner_);
            return Result::Err(HandleError::Mux(MuxError::FrameTooLarge));
        }
        if handle.msg_.write_outgoing_(&payload[..filled], cap).is_err() {
            handle.settled_ = true;
            abort_pending_::<C>(conn.core_().control_(), &handle.accepted_owner_);
            return Result::Err(HandleError::Mux(MuxError::FrameTooLarge));
        }
    } else {
        let _ = welcome;
    }
    let initial = handle.accepted_initial_window_;
    let role_ = if handle.is_initiator_ {
        EstablishRole_::Initiator
    } else {
        EstablishRole_::Responder
    };
    // 把裁决交给 main：它从 message ring 读 `OPEN` message / welcome，组帧并写公共 TX。
    if let Result::Err(err) = submit_accept_(
        &conn,
        local,
        remote,
        owner.clone(),
        role_,
        initial,
        cancel.child_token(),
    )
    .await
    {
        handle.settled_ = true;
        abort_pending_::<C>(conn.core_().control_(), &handle.accepted_owner_);
        return Result::Err(err);
    }

    if handle.is_initiator_ {
        let outcome = match wait_establish_(conn.core_().reg_(), &owner, cancel.child_token()).await
        {
            Result::Ok(outcome) => outcome,
            Result::Err(MuxError::Cancelled) => {
                reject_after_open_::<C>(conn.core_().control_(), &owner);
                handle.settled_ = true;
                return Result::Err(HandleError::Cancelled);
            }
            Result::Err(err) => {
                handle.settled_ = true;
                return Result::Err(HandleError::Mux(err));
            }
        };
        match outcome {
            EstablishOutcome_::Accepted => {
                handle.settled_ = true;
                owner.set_establish_settled_();
                Result::Ok((tx, rx))
            }
            EstablishOutcome_::Refused => {
                let _ = conn
                    .core_()
                    .release_channel_(local, remote, cancel.child_token())
                    .await;
                handle.settled_ = true;
                owner.set_establish_settled_();
                Result::Err(HandleError::Refused)
            }
        }
    } else {
        owner.set_establish_settled_();
        handle.settled_ = true;
        Result::Ok((tx, rx))
    }
}



/// [`TrChannelHandle::reject_async`] 的 step 函数。
/// 建流**已经发出 `OPEN` 之后**本端放弃裁决（取消）：向对端宣告 `REJECT` 并释放身份。
///
/// 与 [`abort_pending_`] 只差一处前提：那个函数假设发起方**还没发过** `OPEN`（因此只需
/// 撤销本地预留、不必回帧）；走到这里的发起方已经发过 `OPEN`，对端可能已经回过 `OPEN`
/// 甚至已经 `accept` 完成——不回帧就会让对端永久悬在 `wait_establish_` 上。
fn reject_after_open_<C>(
    ctl: &crate::connection::ControlState_<crate::connection::ConnAllocCfg_<C>>,
    owner: &ChannelOwner_<crate::connection::ConnChanOwnerAlloc_<C>>,
) where
    C: TrConnCfg,
{
    // 发起方已经发出 `OPEN`（`LOCAL_OPEN_SENT` 由 main 在 `Accept` 成功时置位），
    // 因此 retired 扫描会走「回 `REJECT` + 拆流宽限」那条路径。
    owner.set_handle_retired_();
    ctl.raise_main_hint_(crate::connection::HINT_MAIN_RETIRED);
}
