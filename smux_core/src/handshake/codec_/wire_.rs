//! 握手帧的写侧：逐字段编码、校验和与基础项转换。

use core::time::Duration;

use abs_buff::TrBuffWrite;
use abs_cancel::TrCancellationToken;

use super::{CrcDigest, HandshakeChecksum, WireError};

use crate::{
    handshake::{
        MagicField,
        opts::{
            BasicOpts, K_BASIC_KEY_COUNT,
            NegotiationBasicEntry, NegotiationKey, NegotiationValType,
        },
    },
    wire_io_::write_all_async_,
    x_deps::{abs_buff, abs_cancel},
};

/// 逐字段写出一个握手帧。
///
/// **不预先成形整帧**：`magic`、算法预告、各条目、校验头、`crc` 依次写出，
/// 每写一段就把它计入 [`CrcDigest`]，因此写侧内存同样是 O(1)。`values[k]` 为
/// `None` 时跳过键 `k`；每个条目使用能容纳该值的最小 `val_type` 宽度
/// （模块文档 §6）。
///
/// `checksum` 指定本帧使用的校验算法，帧会在自己的算法预告与校验头两个字节中
/// 声明同一个取值。
///
/// # Errors
///
/// 底层写入失败或对端提前关闭时返回 [`WireError::Write`]。
pub(in crate::handshake) async fn write_frame_<W, K>(
    buff: &mut W,
    magic: MagicField,
    values: &[Option<usize>; K_BASIC_KEY_COUNT],
    checksum: &HandshakeChecksum,
    cancel: K,
) -> Result<(), WireError<(), W::Err>>
where
    W: TrBuffWrite<u8>,
    K: TrCancellationToken,
{
    let mut crc = CrcDigest::new_(checksum);

    // 1. magic。
    write_all_async_(buff, &magic, cancel.child_token()).await?;
    crc.update_(&magic);

    // 2. 算法预告：与帧尾校验头逐位相同。
    let alg_hdr = checksum.header_byte_();
    let alg = [alg_hdr];
    write_all_async_(buff, &alg, cancel.child_token()).await?;
    crc.update_(&alg);

    // 3. 条目区：逐条成形（最大 9 字节栈缓冲）后立即写出。
    for (key, value) in values.iter().enumerate() {
        let Option::Some(value) = value else {
            continue;
        };
        let Ok(key) = NegotiationKey::try_from(key as u8) else {
            return Result::Err(WireError::UnsupportedOption);
        };
        // 基础项取值为 0 在 v1 里非法（`0` 表示「未提供」，应当省略该键）。这是
        // **编码咽喉**上的最后一道：调用点各自的早判（发起方入参 / 等待方本端项）
        // 负责「在写出任何字节之前失败」，这一道负责「任何调用者都写不出 0」。
        if *value == 0 {
            return Result::Err(WireError::MalformedBody);
        }
        let (vl_type, entry) = encode_entry_(key, *value);
        let width = 1usize + vl_type.value_len();
        write_all_async_(buff, &entry[..width], cancel.child_token()).await?;
        crc.update_(&entry[..width]);
    }

    // 4. 校验头（定界符）。
    write_all_async_(buff, &alg, cancel.child_token()).await?;
    crc.update_(&alg);

    // 5. crc 值。
    let (bytes, len) = checksum_bytes_(checksum, crc.finalize_());
    write_all_async_(buff, &bytes[..len], cancel.child_token()).await?;
    Result::Ok(())
}

/// 组装条目头字节：`header = (val_type << 4) | key`。
pub(in crate::handshake) const fn compose_header_(key: NegotiationKey, vl_type: NegotiationValType) -> u8 {
    (key as u8) | (vl_type as u8)
}

/// 把基础键映射为下标；`Checksum` 与保留键不在这里处理。
///
/// 由本模块的写侧与 [`crate::handshake::parser_`] 的 sans-IO 状态机共用。
pub(in crate::handshake) fn basic_key_(key: NegotiationKey) -> Result<u8, NegotiationKey> {
    match key {
        NegotiationKey::MaxPacketSize => Result::Ok(0u8),
        NegotiationKey::MaxChannelCount => Result::Ok(1u8),
        NegotiationKey::MaxDockChanCount => Result::Ok(2u8),
        NegotiationKey::MaxChannelTimeout => Result::Ok(3u8),
        NegotiationKey::MaxChannelWaitClose => Result::Ok(4u8),
        other => Result::Err(other),
    }
}

/// 把校验码的数值写成 `checksum_len()` 字节大端序。
fn checksum_bytes_(checksum: &HandshakeChecksum, value: u32) -> ([u8; 4], usize) {
    let all = value.to_be_bytes();
    let len = checksum.checksum_len();
    let mut out = [0u8; 4];
    out[..len].copy_from_slice(&all[4 - len..]);
    (out, len)
}

/// 把大端 `width` 字节的校验码解码为数值。
///
/// CRC-24 只有 3 字节，这里统一按 `u32` 承载。由 [`crate::handshake::parser_`] 的
/// sans-IO 状态机调用。
pub(in crate::handshake) fn decode_checksum_(width: usize, bytes: &[u8]) -> u32 {
    debug_assert_eq!(width, bytes.len());
    let mut value = 0u32;
    for &b in bytes {
        value = (value << 8) | b as u32;
    }
    value
}

/// 把 `width` 字节大端无符号数解码为 `usize`；超出 `usize` 表示范围返回错误。
///
/// 由 [`crate::handshake::parser_`] 的 sans-IO 状态机调用。
pub(in crate::handshake) fn decode_value_(width: usize, bytes: &[u8]) -> Result<usize, WireError<(), ()>> {
    debug_assert_eq!(width, bytes.len());
    let mut value = 0u64;
    for &b in bytes {
        value = (value << 8) | b as u64;
    }
    usize::try_from(value).map_err(|_| WireError::MalformedBody)
}

/// 编码一个条目：`header` 字节 + 大端 `value`，使用能容纳该值的最小宽度。
///
/// 返回 `(val_type, 整个条目的字节)`；有效长度为
/// `1 + val_type.value_len()`。
pub(super) fn encode_entry_(key: NegotiationKey, value: usize) -> (NegotiationValType, [u8; 9]) {
    let vl_type = crate::handshake::opts::min_val_type_(value);
    let width = vl_type.value_len();
    let mut out = [0u8; 9];
    out[0] = key | vl_type;
    let all = (value as u64).to_be_bytes();
    out[1..1 + width].copy_from_slice(&all[8 - width..]);
    (vl_type, out)
}

/// 把基础键的可选取值集合补全为 [`BasicOpts`]；缺位项使用协议缺省值。
pub(in crate::handshake) fn values_to_basic_(values: &[Option<usize>; K_BASIC_KEY_COUNT]) -> BasicOpts {
    let default_wait_close = BasicOpts::DEFAULT.max_channel_wait_close.as_secs() as usize;
    BasicOpts {
        max_packet_size: values[0].unwrap_or(BasicOpts::DEFAULT.max_packet_size),
        max_channel_count: values[1].unwrap_or(BasicOpts::DEFAULT.max_channel_count),
        max_dock_chan_count: values[2].unwrap_or(BasicOpts::DEFAULT.max_dock_chan_count),
        max_channel_timeout: Duration::from_secs(values[3].unwrap_or(30usize) as u64),
        max_channel_wait_close: Duration::from_secs(values[4].unwrap_or(default_wait_close) as u64),
    }
}

/// 把 [`BasicOpts`] 展开为 5 个全部存在的基础键取值。
pub(in crate::handshake) fn basic_to_values_(opts: &BasicOpts) -> [Option<usize>; K_BASIC_KEY_COUNT] {
    [
        Option::Some(opts.max_packet_size),
        Option::Some(opts.max_channel_count),
        Option::Some(opts.max_dock_chan_count),
        Option::Some(opts.max_channel_timeout.as_secs() as usize),
        Option::Some(opts.max_channel_wait_close.as_secs() as usize),
    ]
}

/// 本端基础项取值是否合法：v1 里每一项都必须 **`>= 1`**。
///
/// # 为什么 `>= 1` 而不是「任意 `usize`」
///
/// `0` 在 v1 里表示**「本项未提供」**——那就应当直接**省略该键**，而不是写一个 0。
/// 秒为单位的两项（`MaxChannelTimeout` / `MaxChannelWaitClose`）因此最小是 1 秒：
/// `Duration::from_millis(500u64).as_secs() == 0`，这样的本地配置若被写上线，对端的
/// 解析器会把它判成条目区结构非法——调用方从一个「结构非法」里看不出是自己的配置
/// 问题。
///
/// 这条规则在**三处**落地，缺一不可：
///
/// 1. 发起方 [`HandshakeAgent::invite_async`](crate::handshake::agent::HandshakeAgent::invite_async)
///    对入参逐条判（在写出任何字节之前）；
/// 2. 等待方 `listen` 对本端 `local` 展开后的 5 项判（同样在读写任何字节之前）；
/// 3. 编码咽喉 [`write_frame_`] 对**每一帧的每一个条目**再判一次——它是唯一的
///    出口，因此「v1 不会写出取值为 0 的基础项」是本地可保证的，而不依赖调用点。
pub(in crate::handshake) fn basic_values_are_valid_(values: &[Option<usize>; K_BASIC_KEY_COUNT]) -> bool {
    values
        .iter()
        .all(|value| matches!(value, Option::None | Option::Some(1usize..)))
}

/// 判断 5 个基础键是否全部出现。
pub(in crate::handshake) fn is_complete_(values: &[Option<usize>; K_BASIC_KEY_COUNT]) -> bool {
    values.iter().all(Option::is_some)
}

/// 等待方补全规则（模块文档 §7.2）：以 `local` 为基础，用 `INVITE` 中已提及的
/// 项覆盖对应位置。
pub(in crate::handshake) fn complete_invite_(
    local: &BasicOpts,
    entries: &[Option<NegotiationBasicEntry>; K_BASIC_KEY_COUNT],
) -> [Option<usize>; K_BASIC_KEY_COUNT] {
    let mut values = basic_to_values_(local);
    for (k, entry) in entries.iter().enumerate() {
        if let Option::Some(entry) = entry {
            values[k] = Option::Some(entry.val_data);
        }
    }
    values
}

/// 把流式读出的条目转换为按键下标排列的取值；`ACCEPT` / `CONFIRM` 必须补齐
/// 全部 5 项，否则返回 `None`。
pub(in crate::handshake) fn complete_values_(
    entries: &[Option<NegotiationBasicEntry>; K_BASIC_KEY_COUNT],
) -> Option<[Option<usize>; K_BASIC_KEY_COUNT]> {
    let mut values: [Option<usize>; K_BASIC_KEY_COUNT] = [Option::None; K_BASIC_KEY_COUNT];
    for (k, entry) in entries.iter().enumerate() {
        values[k] = entry.as_ref().map(|e| e.val_data);
    }
    if is_complete_(&values) {
        Option::Some(values)
    } else {
        Option::None
    }
}

/// 校验 `CONFIRM` 的条目是否恰好等于 `expected`（模块文档 §7.4）。
pub(in crate::handshake) fn confirm_matches_(
    entries: &[Option<NegotiationBasicEntry>; K_BASIC_KEY_COUNT],
    expected: &[Option<usize>; K_BASIC_KEY_COUNT],
) -> bool {
    let Option::Some(values) = complete_values_(entries) else {
        return false;
    };
    values.iter().zip(expected.iter()).all(|(a, b)| a == b)
}

