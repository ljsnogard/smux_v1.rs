use abs_buff::{
    TrBuffRead,
    convert::{IntoBuffRead, IntoBuffTryRead},
};
use abs_cancel::TrMayCancel;

use crate::{
    chan::TrChannelHandle,
    conf::TrMuxConfig,
    x_deps::abs_cancel,
};

pub trait TrChannelListener<C, T>
where
    C: TrMuxConfig<T>,
    T: 'static + Sized,
{
    type Err: core::error::Error;

    fn local_dock(&self) -> &C::Dock;

    // -- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ----
    // Listener income
    // -- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ----

    type ChannelHandle: TrChannelHandle<C, T>;

    type IncomeAsync<'f>: TrMayCancel<'f, MayCancelOutput =
        Result<Self::ChannelHandle, Self::Err>>
    where
        Self: 'f;

    fn income_async(&mut self) -> Self::IncomeAsync<'_>;
}

/// An smux connection.
pub trait TrConnection<T>
where
    T: 'static + Sized,
{
    type Config: TrMuxConfig<T>;
    type DockBinding: TrDockBinding<Self::Config, T>;
    type Err: core::error::Error;

    type BindAsync<'f>: TrMayCancel<'f, MayCancelOutput =
        Result<Self::DockBinding, Self::Err>>
    where
        Self: 'f;

    /// 在某个 `local_dock` 上派生一个会话（binding）。
    ///
    /// # `unspecified`：由实现自行安排一个可用垛口
    ///
    /// # Errors
    ///
    /// `local_dock` 是 `wildcard`、或该 dock 已被占用（含自动分配时候选耗尽）时
    /// 返回错误。
    fn bind_async<'f>(
        &'f self,
        local_dock: <Self::Config as TrMuxConfig<T>>::Dock,
    ) -> Self::BindAsync<'f>;

    type CloseAsync<'f>: TrMayCancel<'f, MayCancelOutput = bool> where Self: 'f;

    /// Gracefully disconnect.
    fn close_async(&mut self) -> Self::CloseAsync<'_>;
}

pub trait TrDockBinding<C, T>
where
    C: TrMuxConfig<T>,
    T: 'static + Sized,
{
    type Err: core::error::Error;

    fn local_dock(&self) -> &C::Dock;

    // -- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ----
    // Listener section
    // -- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ----

    type ChannelHandle: TrChannelHandle<C, T>;

    type Listener: TrChannelListener<C, T>;

    type ListenAsync<'f>: TrMayCancel<'f, MayCancelOutput =
        Result<Self::Listener, Self::Err>>
    where
        Self: 'f;

    /// Listen at the dock owned by this operator, specifying the max reserve
    /// count of the incoming invitations.
    fn listen_async(
        &mut self,
        reserve: usize,
    ) -> Self::ListenAsync<'_>;

    // -- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ----
    // Channel definition and open_channel_async
    // -- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ----

    type OpenChannelAsync<'f, B>: TrMayCancel<'f, MayCancelOutput =
        Result<Self::ChannelHandle, Self::Err>>
    where
        Self: 'f,
        B: 'f + TrBuffRead<T>;

    /// Initiate a channel to the remote dock
    ///
    /// # 消息按值传入
    ///
    /// `message` 是随 `OPEN` 帧附带的**一次性开场消息**，按值接受
    /// [`IntoBuffRead`]，因此 `&[u8]` / `&mut [u8]` 可以直接传入（实现会在创建
    /// future 之前把它包成 [`SliceBuffRead`](abs_buff::SliceBuffRead)，future 只
    /// 持有这个自带 cursor 的缓冲）。连接数据面的 `ChannelRx` / `ChannelTx` 仍然
    /// 是 `TrBuff*` 设备，不在此处改为 `IntoBuff*`。
    ///
    /// 关联类型 `OpenChannelAsync<'f, B>` 的参数是**转换后的缓冲类型**；方法返回
    /// `Self::OpenChannelAsync<'f, <R as IntoBuffTryRead<T>>::IntoBuff>`。
    fn open_channel_async<'f, R>(
        &'f mut self,
        remote_dock: C::Dock,
        message: R,
    ) -> Self::OpenChannelAsync<'f, <R as IntoBuffTryRead<T>>::IntoBuff>
    where
        R: 'f + IntoBuffRead<T> + IntoBuffTryRead<T>,
        <R as IntoBuffTryRead<T>>::IntoBuff: TrBuffRead<T> + 'f;
}
