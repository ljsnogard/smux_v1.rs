//! 握手帧的写侧：逐字段编码、校验和与基础项转换。

//! 握手帧的编解码：`FrameReader` 驱动 sans-IO 状态机，写侧直接作用于 [`TrBuffWrite`]。
//!
//! 本模块把 [`crate::handshake`] 模块文档 §4、§6 的线格式实现为两组操作：
//!
//! - [`FrameReader`]：**逐字节**驱动 [`parser_`](crate::handshake::parser_) 的
//!   sans-IO 状态机——先读到 `magic` 与**算法预告**，随后**逐条**产出协商条目，
//!   读到校验头即完成 `crc` 一票否决的校验。解码规则一行都不在本模块里，
//!   本模块只负责「按 1 字节去读、把结论交给调用方」；
//! - [`write_frame_`]：逐字段把一帧写进字节流，边写边增量计算 `crc`。
//!
//! # 为什么可以「不保存整帧」
//!
//! 帧没有长度字段（见模块文档 §4）：`magic` 之后是 1 字节**算法预告**，随后是
//! 任意多个条目，帧尾是 1 字节**校验头**（定界符，宣告条目区结束）与
//! 2/3/4 字节 `crc`。由此得到两条关键性质：
//!
//! 1. **单趟增量校验**：算法在帧首就已确定，读到哪个字节就喂进同一个校验状态，
//!    到帧尾 `finalize` 比较即可——既不需要同时维护多个候选算法，也不需要保存
//!    整帧；
//! 2. **逐条目流式解析**：每个条目的宽度只由它自己的 `header` 决定，因此读到
//!    一条就能立刻解析、立刻交给协商方，内存占用与帧长、条目数量**无关**。
//!
//! 内存因此与**帧长、条目数量都无关**：
//!
//! - 基础项是定长整数，最多 8 字节，直接在定长栈缓冲上解码，**不留存原始字节**；
//!   5 个基础键各有一个定长槽位；
//! - 扩展条目在 v1 中是保留键，读到键就拒绝，因此目前**没有任何**按声明长度
//!   申请缓冲的路径。将来启用时会先校验「声明长度 ≤ 内部上限」再准备等长
//!   缓冲，这一步必须在读负载**之前**发生（`dev-notes.md` D2）；
//! - 校验只维护一个 [`CrcDigest`]（增量状态由 `crc` crate 提供，本模块不实现
//!   CRC 数学）。
//!
//! 结论：本模块不存在任何「按帧长申请缓冲」或「先收完整帧」的代码路径。
//!
//! # 索取粒度：恒为 1 字节
//!
//! [`FrameReader`] 只调 [`ReadCursor::read_byte_async_`]，因此对底层环的 `Demand`
//! 下限恒为 1；写侧用 [`write_all_async_`]，下限同样恒为 1。**容量小到
//! `buffex::ring` 下限（1 字节）的传输环也能跑完整个握手**——环容量是调用方注入的，
//! 不该由握手编解码的粒度决定成败。
//!
//! 单个条目的 `header` 与 `value` 宽度全部取自 [`NegotiationKey`] 与
//! [`NegotiationValType`]，本模块不重复描述任何「键 ↔ 字节数」的对应关系；
//! 算法预告与 [`NegotiationKey::Checksum`] 共用同一套头字节编码（见
//! [`HandshakeChecksum`]）。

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
    x_deps::{abs_buff, abs_cancel, gen_mcf2},
};

/// CRC-16/XMODEM 的规范实例。
///
/// `crc::Crc` 内含 256 项查表数据（`Crc<u16>` 520 字节、`Crc<u32>` 1032 字节）。
/// 把它做成 `static` 有两个好处：
///
/// 1. [`HandshakeChecksum`] 只持有引用，枚举从约 1 KB 缩到 16 字节，也不会在
///    每次 `try_new` / 克隆时复制整张表；
/// 2. 增量校验拿到的 [`crc::Digest`] 生命周期是 `'static`，于是它能安全地跨
///    `await` 存放在读状态机里（`dev-notes.md` D3 方案 1）。
static HANDSHAKE_CRC16: crc::Crc<u16> = crc::Crc::<u16>::new(&crc::CRC_16_XMODEM);

/// CRC-24/BLE 的规范实例；见 [`HANDSHAKE_CRC16`]。
static HANDSHAKE_CRC24: crc::Crc<u32> = crc::Crc::<u32>::new(&crc::CRC_24_BLE);

/// CRC-32/ISO-HDLC 的规范实例；见 [`HANDSHAKE_CRC16`]。
static HANDSHAKE_CRC32: crc::Crc<u32> = crc::Crc::<u32>::new(&crc::CRC_32_ISO_HDLC);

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
pub(in crate::handshake) fn encode_entry_(key: NegotiationKey, value: usize) -> (NegotiationValType, [u8; 9]) {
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

