//! `ChannelHandle` 的建流 step 函数。
//!
//! 按协议动作拆成三个子模块；宏生成的 future 类型在此再导出，`handle_.rs` 的
//! trait 实现仍按 `step_::MuxAcceptAsync` 等路径引用。

mod accept_;
mod read_;
mod reject_;

pub(super) use accept_::MuxAcceptAsync;
pub(super) use read_::MuxReadMessageAsync;
pub(super) use reject_::MuxRejectAsync;
