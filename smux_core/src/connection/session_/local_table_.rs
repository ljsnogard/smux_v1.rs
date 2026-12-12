//! 循环的本地表：表项类型、`Attach` 入口与各类扫描。


use abs_cancel::TrCancellationToken;

use crate::{
    connection::{
        Dock, TrConnAllocCfg, TrConnCfg, TrMuxAllocConfig,
        owner_::{ChannelOwner_, TelegraphOwner_},
        ring_::{BufferedRx, BufferedTx},
        signal_::{HINT_W_PEER_CLOSED, ReadAttach_, WriteAttach_},
        telegraph::TgRecvCtx_,
    },
    time::TrTime,
    x_deps::abs_cancel,
};

use super::{mux_tg_::flush_tg_endpoint_, shared_::MuxShared_, util_::race_cancel_};

/// 解复用循环本地持有的一条子流：共享状态 + 会话侧**接收环写端**。
///
/// `local_dock` / `remote_dock` 不再是字段：dock 对已经是所在表的键。
pub(super) struct ReadEntry_<C>
where
    C: TrConnAllocCfg + 'static,
{
    pub(super) owner_: ChannelOwner_<C::IdentityNodeAlloc>,
    pub(super) writer_: BufferedTx,
}

/// 复用循环本地持有的一条子流：共享状态 + 会话侧**发送环读端**。
pub(super) struct WriteEntry_<C>
where
    C: TrConnAllocCfg + 'static,
{
    pub(super) owner_: ChannelOwner_<C::IdentityNodeAlloc>,
    pub(super) reader_: BufferedRx,

    /// 「对端 `FIN` 已经推进过拆流记账」：状态位是持久的，没有这一格，写循环每轮
    /// 扫描都会对同一条子流重复 raise 一次 `HINT_MAIN_RELEASE`（多一次无谓的注册表
    /// 扫描）。
    pub(super) peer_fin_handled_: bool,

    /// 本端 `CLOSE(FIN)` 已经发出：此后这条子流不再发送数据，但表项要**留到身份
    /// 释放**——对端随后的 `FIN` / `RESET` 仍需要经本表扫描推进释放。
    pub(super) fin_sent_: bool,
}

/// 解复用循环的本地表：dock 对 → 该子流的接收环写端与共享状态。
///
/// 用 `BTreeMap` 而不是手写单链表：链表的 `find` / `remove` 是 O(n)，且每次
/// 增删都要自己用分配器构造 / 释放节点；`BTreeMap` 直接以调用方注入的分配器
/// （`allocator_api` 的 `new_in`）承担这些分配，查找降到 O(log n)。
pub(super) type ReadTable_<C> = crate::connection::dock_index_::DockBPlusTree_<
    <C as TrMuxAllocConfig>::PageAlloc,
    (Dock, Dock),
    ReadEntry_<C>,
>;

/// 复用循环的本地表：dock 对 → 该子流的发送环读端与共享状态。
pub(super) type WriteTable_<C> = crate::connection::dock_index_::DockBPlusTree_<
    <C as TrMuxAllocConfig>::PageAlloc,
    (Dock, Dock),
    WriteEntry_<C>,
>;

//-- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ----
// telegraph 的两个本地表
//-- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ----

/// telegraph 的读表项：解复用循环持有的**接收上下文**（接收环写端 + 身份句柄）。
///
/// 它把「帧头 + 载荷」整帧投进接收环，并由**接收侧**自行拆出远端地址与载荷——中心
/// 循环因此完全不理解 `DATAGRAM` 的字段语义（见 [`TgRecvCtx_`] 的模块文档）。
///
/// 复用循环本地持有的一条 telegraph：发送环的**读端** + 身份句柄。
///
/// 身份句柄是必需的：**已提交报文长度**记在身份节点内联的队列里（`TgLenQueue_`），
/// 循环按 FIFO 取长度才知道环里哪一段是一条报文（环本身只是字节流）。
pub(super) struct TgWriteEntry_<C>
where
    C: TrConnAllocCfg + 'static,
{
    /// 该端点的身份节点句柄（含发送长度队列）。
    pub(super) owner_: TelegraphOwner_<C::IdentityNodeAlloc>,

    /// 会话侧发送环读端（应用写、本循环读）。
    pub(super) reader_: BufferedRx,
}

/// 解复用循环的 telegraph 表：`local_dock` → 接收上下文。
///
/// 键只有 `local_dock`：telegraph **独占**该 dock（协议不允许它与 channel / listener
/// 共用），对端地址在数据报里是**地址**而不是**身份**，因此没有第二个键维度。
///
/// 表里**有**条目就是「有接收方」：没有条目时到达的 `DATAGRAM` 整帧丢弃，连丢弃计数
/// 都不记（无人可归因）。
pub(super) type TgReadTable_<C> = crate::connection::dock_index_::DockBPlusTree_<
    <C as TrMuxAllocConfig>::PageAlloc,
    Dock,
    TgRecvCtx_<C>,
>;

/// 复用循环的 telegraph 表：`local_dock` → 发送环读端与身份句柄。
pub(super) type TgWriteTable_<C> = crate::connection::dock_index_::DockBPlusTree_<
    <C as TrMuxAllocConfig>::PageAlloc,
    Dock,
    TgWriteEntry_<C>,
>;

// 半关闭的 `FIN` 不再维护独立的 `PendingFin_` 集合：
// `drain_once_` 每轮扫描本地写表时，对 `APP_TX_CLOSED && !TX_DRAINED` 的条目在
// 发送环排空后置 `TX_DRAINED` 并叫醒 main；main 把 `CLOSE(FIN)` 写进公共 TX ring，
// 由 `scan_fin_enqueued_` 在刷空后确认上线。既不会饿死后面的条目，也省掉一整棵
// 本地索引树。

/// 处理写循环收到的一条 `Attach`：插入本地写表，并补查那些可能早于 `Attach` 到达的
/// 一次性事实（应用封口 / 关接收、对端 `CLOSE`）。
pub(super) async fn handle_write_attach_<C, K>(
    attach: WriteAttach_<crate::connection::ConnAllocCfg_<C>>,
    table: &mut WriteTable_<crate::connection::ConnAllocCfg_<C>>,
    tg_table: &mut TgWriteTable_<crate::connection::ConnAllocCfg_<C>>,
    tx_stage: &mut C::ConnTx,
    shared: &MuxShared_<C>,
    cancel: &K,
) where
    C: TrConnCfg,
    C::Rt: TrTime + Clone,
    K: TrCancellationToken,
{
    match attach {
        WriteAttach_::Channel {
            pair_,
            owner_,
            reader_,
        } => {
            let rx_closed = owner_.is_app_rx_closed_();
            let peer_closed = owner_.is_peer_fin_() || owner_.is_peer_reset_();
            table.insert(
                pair_,
                WriteEntry_ {
                    owner_,
                    reader_,
                    peer_fin_handled_: false,
                    fin_sent_: false,
                },
            );
            if rx_closed {
                shared
                    .control_()
                    .raise_main_hint_(crate::connection::HINT_MAIN_RESET);
            }
            if peer_closed {
                shared.reg_().raise_write_hint_(HINT_W_PEER_CLOSED);
            }
        }
        // telegraph 的 `Attach`：键只有 `local_dock`，进另一张本地表。
        WriteAttach_::Telegraph {
            local_dock_,
            owner_,
            reader_,
        } => {
            tg_table.insert(local_dock_, TgWriteEntry_ { owner_, reader_ });
        }
        // 「某条 telegraph 有已提交报文」：当场排空该端点（与事件通道时的语义一致）。
        WriteAttach_::TgReady { local_dock_ } => {
            if let Option::Some(entry) = tg_table.get_mut(local_dock_).map(|(_, v)| v) {
                let _ = race_cancel_(
                    cancel,
                    flush_tg_endpoint_::<C, _>(tx_stage, entry, local_dock_, shared, cancel),
                )
                .await;
            }
        }
    }
}

/// 处理读循环收到的一条 `Attach`：插入本地读表；身份已经释放时直接关掉写端。
pub(super) fn handle_read_attach_<C>(
    attach: ReadAttach_<crate::connection::ConnAllocCfg_<C>>,
    table: &mut ReadTable_<crate::connection::ConnAllocCfg_<C>>,
    tg_table: &mut TgReadTable_<crate::connection::ConnAllocCfg_<C>>,
) where
    C: TrConnCfg,
{
    match attach {
        ReadAttach_::Channel {
            pair_,
            owner_,
            writer_,
        } => {
            if owner_.is_released_() {
                let mut writer_ = writer_;
                writer_.close();
                return;
            }
            table.insert(pair_, ReadEntry_ { owner_, writer_ });
        }
        // telegraph 的 `Attach`：键只有 `local_dock`，进另一张本地表。
        ReadAttach_::Telegraph {
            local_dock_,
            owner_,
            writer_,
        } => {
            tg_table.insert(local_dock_, TgRecvCtx_::new_(local_dock_, owner_, writer_));
        }
    }
}

mod scan_;

pub(super) use scan_::{
    has_writable_, scan_fin_enqueued_, scan_peer_closed_, scan_released_,
    scan_reset_enqueued_, scan_write_released_,
};
