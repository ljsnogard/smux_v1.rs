//! 本地表的周期扫描：对端关闭、发送环已排空 / 已释放、可写探测。

use core::ops::Bound;

use abs_buff::Demand;
use buffex::ring::ConsumerError;

use crate::{
    connection::{
        Dock, TrConnCfg,
    },
    x_deps::abs_buff,
};

use crate::connection::session_::shared_::MuxShared_;

use super::{ReadTable_, WriteTable_};

/// 推进「对端已发来 `CLOSE`」的拆流记账。
///
/// `PEER_FIN` / `PEER_RESET` 位由 `main_loop` 在处理帧面时置上；这里只负责本地表动作：
///
/// - `RESET`：对端不再接收，本端发送方向作废 —— **显式关闭发送环消费端**
///   （唤醒可能 park 在「等环空间」上的写者），摘写表项、放弃「欠一条 `FIN`」的
///   登记，再通知 main 有可释放的完成子流；
/// - `FIN`：对端不再发送，发送方向仍可继续；只通知一次（由表项的 `peer_fin_handled_`
///   去重，状态位本身是持久的）。
///
/// **注册表身份不在这里释放**：释放判据（两个方向都收尾的一次性 CAS）由 `main_loop`
/// 在 [`HINT_MAIN_RELEASE`] 上落实（T1）。本函数只置位 / 摘本地表 / raise 提示。
pub(in crate::connection::session_) fn scan_peer_closed_<C>(
    shared: &MuxShared_<C>,
    table: &mut WriteTable_<crate::connection::ConnAllocCfg_<C>>,
) where
    C: TrConnCfg,
{
    let mut cursor: Option<(Dock, Dock)> = Option::None;
    loop {
        let next = match cursor {
            Option::None => table.keys().next().copied(),
            Option::Some(last) => table
                .range((Bound::Excluded(last), Bound::Unbounded))
                .next()
                .map(|(key, _)| *key),
        };
        let Option::Some(pair) = next else {
            return;
        };
        cursor = Option::Some(pair);
        let Option::Some((_, entry)) = table.get(pair) else {
            continue;
        };
        let owner = entry.owner_.clone();
        if owner.is_peer_reset_() {
            if let Option::Some(mut entry) = table.remove(pair) {
                // `buffex` 的环半部 drop 不置关闭位、也不唤醒对端；必须显式 close。
                entry.reader_.close();
                entry.owner_.notify_tx_progress_();
            }
            raise_release_hint_::<C>(shared);
            continue;
        }
        if !owner.is_peer_fin_() {
            continue;
        }
        let Option::Some((_, entry)) = table.get_mut(pair) else {
            continue;
        };
        if entry.peer_fin_handled_ {
            continue;
        }
        entry.peer_fin_handled_ = true;
        raise_release_hint_::<C>(shared);
        if table
            .get(pair)
            .map(|(_, entry)| entry.owner_.is_released_())
            .unwrap_or(false)
        {
            table.remove(pair);
        }
    }
}

/// 通知 main「可能有子流的两个方向都已在协议层收尾，可以释放身份」。
///
/// 提示是**合并位**：重复 raise 只多一次扫描，是否真的释放由
/// [`ChannelState_::claim_release_`] 的一次性 CAS 判定。
///
/// [`ChannelState_::claim_release_`]: crate::connection::owner_::ChannelState_::claim_release_
pub(in crate::connection::session_) fn raise_release_hint_<C>(shared: &MuxShared_<C>)
where
    C: TrConnCfg,
{
    shared
        .control_()
        .raise_main_hint_(crate::connection::HINT_MAIN_RELEASE);
}

/// 收尾写表里**身份已释放 / 已中止**的条目（`HINT_W_RELEASED`）。
///
/// 替换原先的「一次性 abort 事件」：计时循环拆流时只置 owner 的 `RELEASED` 位
/// 与合并提示，写循环在这里按表扫描做本地动作——**显式关闭发送环消费端**（应用
/// 立刻看到发送方向已关闭）、摘写表项。
///
/// 与对端 `RESET` 那条路径的区别（`scan_peer_closed_`）：后者**不**关消费端，因为
/// 协议只要求允许放弃已提交字节，而既有验收（`mux_recv_dropped_dual_`）钉住了
/// 「对端丢弃接收半边之前写入的字节仍然写得完」。本扫描只处理本端主动拆流
/// （或身份已被 `main_loop` 释放）。
///
/// 这里不 raise [`HINT_MAIN_RELEASE`]：`RELEASED` 位为真意味着释放**已经发生**
/// （`claim_release_` 成功或计时循环的强制拆流），没有待认领的身份。
pub(in crate::connection::session_) fn scan_write_released_<C>(table: &mut WriteTable_<crate::connection::ConnAllocCfg_<C>>)
where
    C: TrConnCfg,
{
    let mut cursor: Option<(Dock, Dock)> = Option::None;
    loop {
        let next = match cursor {
            Option::None => table.keys().next().copied(),
            Option::Some(last) => table
                .range((Bound::Excluded(last), Bound::Unbounded))
                .next()
                .map(|(key, _)| *key),
        };
        let Option::Some(pair) = next else {
            return;
        };
        cursor = Option::Some(pair);
        let Option::Some((_, entry)) = table.get(pair) else {
            continue;
        };
        if !entry.owner_.is_released_() {
            continue;
        }
        if let Option::Some((_, entry)) = table.get_mut(pair) {
            entry.reader_.close();
            entry.owner_.notify_both_progress_();
        }
        table.remove(pair);
    }
}

/// 确认 `main_loop` 已写进公共 TX ring 的 `CLOSE(FIN)` 真正上线。
///
/// 调用点保证公共 TX ring 已经刷空；此时 `FIN_ENQUEUED` 的条目可以置
/// `LOCAL_FIN_SENT`、关发送环消费端并唤醒 `close_async` 等待者。身份是否可释放交给
/// `main_loop`（[`HINT_MAIN_RELEASE`]）：`LOCAL_FIN_SENT` 只是发送方向的收尾事实，
/// 接收方向是否也已收尾记在 owner 的状态字里，由 `claim_release_` 的一次性 CAS 判定。
pub(in crate::connection::session_) fn scan_fin_enqueued_<C>(
    shared: &MuxShared_<C>,
    table: &mut WriteTable_<crate::connection::ConnAllocCfg_<C>>,
) where
    C: TrConnCfg,
{
    let mut cursor: Option<(Dock, Dock)> = Option::None;
    loop {
        let next = match cursor {
            Option::None => table.keys().next().copied(),
            Option::Some(last) => table
                .range((Bound::Excluded(last), Bound::Unbounded))
                .next()
                .map(|(key, _)| *key),
        };
        let Option::Some(pair) = next else {
            return;
        };
        cursor = Option::Some(pair);
        let Option::Some((_, entry)) = table.get(pair) else {
            continue;
        };
        if !entry.owner_.is_fin_enqueued_() || entry.owner_.is_local_fin_sent_() {
            continue;
        }
        let owner = entry.owner_.clone();
        owner.set_local_fin_sent_();
        #[cfg(feature = "test-loop-probe")]
        crate::connection::loop_probe_::local_fin_sent_();
        // FIN 已上线；此前因「等 FIN」被跳过的 RESET 现在可以发了。
        shared
            .control_()
            .raise_main_hint_(crate::connection::HINT_MAIN_RESET);
        if let Option::Some((_, entry)) = table.get_mut(pair) {
            entry.reader_.close();
            entry.fin_sent_ = true;
            entry.owner_.notify_tx_progress_();
        }
        raise_release_hint_::<C>(shared);
        if table
            .get(pair)
            .map(|(_, entry)| entry.owner_.is_released_())
            .unwrap_or(false)
        {
            table.remove(pair);
        }
    }
}

/// 确认 main 写进公共 TX ring 的 `CLOSE(RESET)` 已经上线。
///
/// 调用点保证公共 TX ring 已刷空；此时 `RESET_ENQUEUED` 的条目可以置
/// `LOCAL_RESET_FLUSHED`、唤醒 `ChannelRx::close_async` 等待者，并把「可能可释放」
/// 交给 `main_loop`。`RESET` 必须先于释放：注册表的释放扫描会跳过「应用已关读但
/// `RESET` 尚未上线」的子流（见 `ChannelRegistry_::release_done_channels_`）。
pub(in crate::connection::session_) fn scan_reset_enqueued_<C>(
    shared: &MuxShared_<C>,
    table: &mut WriteTable_<crate::connection::ConnAllocCfg_<C>>,
) where
    C: TrConnCfg,
{
    let mut cursor: Option<(Dock, Dock)> = Option::None;
    loop {
        let next = match cursor {
            Option::None => table.keys().next().copied(),
            Option::Some(last) => table
                .range((Bound::Excluded(last), Bound::Unbounded))
                .next()
                .map(|(key, _)| *key),
        };
        let Option::Some(pair) = next else {
            return;
        };
        cursor = Option::Some(pair);
        let Option::Some((_, entry)) = table.get(pair) else {
            continue;
        };
        if !entry.owner_.is_reset_enqueued_() || entry.owner_.is_local_reset_flushed_() {
            continue;
        }
        let owner = entry.owner_.clone();
        owner.set_local_reset_flushed_();
        owner.notify_rx_progress_();
        raise_release_hint_::<C>(shared);
        if table
            .get(pair)
            .map(|(_, entry)| entry.owner_.is_released_())
            .unwrap_or(false)
        {
            table.remove(pair);
        }
    }
}

/// 摘掉「身份已释放」的读表项并关闭接收环写端。
///
/// `buffex` 的环半部被 drop **不会**置位关闭标记：少了显式 `close()`，应用侧正 park
/// 的读永远拿不到 EOF。释放事实是 `RELEASED` 位（`claim_release_` 的一次性 CAS），
/// 提示位只负责把读循环叫醒。
pub(in crate::connection::session_) fn scan_released_<C>(table: &mut ReadTable_<crate::connection::ConnAllocCfg_<C>>)
where
    C: TrConnCfg,
{
    let mut cursor: Option<(Dock, Dock)> = Option::None;
    loop {
        let next = match cursor {
            Option::None => table.keys().next().copied(),
            Option::Some(last) => table
                .range((Bound::Excluded(last), Bound::Unbounded))
                .next()
                .map(|(key, _)| *key),
        };
        let Option::Some(pair) = next else {
            return;
        };
        cursor = Option::Some(pair);
        let released = table
            .get(pair)
            .map(|(_, entry)| entry.owner_.is_released_())
            .unwrap_or(false);
        if released && let Option::Some(mut entry) = table.remove(pair) {
            entry.writer_.close();
        }
    }
}

/// 非阻塞地问一句：这条子流的发送环里**还有数据没发出去**吗？
///
/// - `Some(true)`：还有（`drain_one_` 此刻取不出来，多半是额度不够或环被写者占住）；
/// - `Some(false)`：已排空，可以发 `FIN`；
/// - `None`：**不可判定**（环给不出段也给不出「空」的错误，例如写者正持有段）。
///
/// 与 [`drain_one_`] 同一条纪律：这里**只能用 `try_read`**——`read_async` 会在空环上
/// park，而一 park 就再也看不到事件通道里的事件（多子流下直接死锁）。
pub(in crate::connection::session_) fn has_writable_<C>(
    table: &mut WriteTable_<crate::connection::ConnAllocCfg_<C>>,
    pair: (Dock, Dock),
) -> Option<bool>
where
    C: TrConnCfg,
{
    let entry = table.get_mut(pair).map(|(_, entry)| entry)?;
    let demand = Demand::at_least(1usize);
    let mut outcome = entry.reader_.try_read(&demand);
    match outcome.as_mut().pick_left() {
        // 借到了段：里面确实还有数据。段在这里被丢弃（**不消费**）——`drain_one_`
        // 才是唯一有权搬出字节的地方。
        Option::Some(_segm) => Option::Some(true),
        Option::None => match outcome.pick_right() {
            // 环空（`Drained`）或已被写者关闭（`Closing`）：都不会再有新数据。
            Option::Some(err) => {
                if matches!(err, ConsumerError::Drained(_) | ConsumerError::Closing) {
                    Option::Some(false)
                } else {
                    // `Stuffed` / `Unsatisfiable` / `Cancelled` 都不足以断言「已排空」。
                    Option::None
                }
            }
            Option::None => Option::None,
        },
    }
}

//-- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ----
// 小工具
//-- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ---- ----
