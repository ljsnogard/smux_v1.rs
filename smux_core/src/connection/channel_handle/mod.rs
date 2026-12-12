//! [`ChannelHandle`]：实现 `abs_smux::chan::TrChannelHandle` 的待决句柄。
//!
//! 同一个类型服务两个方向：主动方 `open_channel_async` 返回的「尚未上线」句柄，
//! 以及被动方 `income_async` 取到的入向请求。
//!
//! # 建流三步：`accept_async` 是唯一提交点
//!
//! ```text
//! 主动方 A（OPEN 由 accept 发出）            被动方 B
//! ① 本地登记身份 + 暂存开场消息（不发帧）     等 A 的 OPEN；收到后只登记，不回帧
//! ② accept_async(welcome, prepare)          ② accept_async(welcome, prepare)
//!    -- OPEN(开场消息, A 的接收窗口) ------>  |
//!    <-- OPEN(空载荷, B 的接收窗口) --------- |
//!    <-- ACCEPT(欢迎消息) ------------------- |
//!    拿到 (Tx, Rx)                            拿到 (Tx, Rx)
//! ```
//!
//! - **`OPEN` 双方都发**：主动方那条带自己的开场消息；被动方那条载荷为空，作用是
//!   **通告自己的接收窗口**。两条都必须携带 `RecvTotal` + `RecvWindow` 字段。
//! - `ACCEPT` **只有被动方发**，载荷为欢迎信息；它的接收窗口已经在自己的 `OPEN`
//!   里通告过，因此 `ACCEPT` 不带窗口字段。
//! - 两侧的状态机同形：（本地准备）→ 发 `OPEN` → 收到对端 `OPEN` →（被动方多一步
//!   发 `ACCEPT`）→ 建立完成。
//! - **在 `accept_async` 之前丢弃句柄 = 放弃建立**：主动方还没有任何线上痕迹，
//!   本地登记立刻撤销，同一 dock 对马上可复用；被动方补一条 `REJECT`，免得对端
//!   悬着。取消也不是「什么都不做」：只要本端参与过这条子流的建流，连接就会向
//!   对端补 `REJECT` 并释放身份。
//!
//! # 缓冲归属
//!
//! `accept_async` 的 `prepare` 给出的两块环内存**就是**本条子流的环存储；容量与
//! 来源由调用方当场决定，连接只校验可用性，不合用报
//! [`HandleError::RingRejected`]。接收窗口与发送窗口按该子流自己的环容量算出，
//! 逐条不同，因此两侧不需要约定「同一条规则算出相同初窗」——以通告值为准。

mod handle_;

pub use handle_::{
    ChannelHandle, HandleError,
};
