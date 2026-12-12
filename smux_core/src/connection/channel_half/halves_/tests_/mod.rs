
    use core::{
        mem::MaybeUninit,
        task::{Context, Poll, Waker},
    };

    use abs_buff::{
        Demand,
        buffer::{TrSegmMut, TrSegmRef}};
    use abs_cancel::{CancelledToken, TrMayCancel};
    use buffex::ring::ConsumerError;

    use crate::{
        connection::{
            new_test_identity_node_,
            owner_::{AbortCode_, new_owner_},
            ring_::test_support_::make_test_channel_,
            test_support_::{TestMuxConfig_, make_test_conn_},
        },
        flow_ctrl::DefaultPolicy,
    };

    use super::{rx_::ChannelRx, tx_::ChannelTx, tx_::ChannelTxInit_};

    use abs_buff::{
        TrBuffFlush, TrBuffTryFlush, TrBuffTryRead, TrBuffWrite, TrBuffTryWrite,
    };
    use abs_smux::chan::{TrChannelHalf, TrChannelRx};
    
    use buffex::ring::ProducerError;
    use crate::{
        connection::{Dock, MuxError},
        x_deps::{abs_buff, abs_cancel},
    };

    /// 测试用的子流半边类型（连接未经握手、不含任何循环，只用于检查本地行为）。
    pub(super) type TestTx = ChannelTx<TestMuxConfig_>;
    pub(super) type TestRx = ChannelRx<TestMuxConfig_>;

    /// 构造一对包在**内存环**上的子流半边（容量 64，dock 对 `(3, 7)`）。
    /// - 手段：先建一个「无循环连接」（[`make_test_conn_`]，只提供事件发送端与
    ///   保活），再用 `buffex::ring` 建一条容量 64 的环并切成读写两端，为它建一份
    ///   共享状态，最后把两个半部各自包成 [`ChannelTx`] / [`ChannelRx`]。
    /// - 判断：返回的 `(Tx, Rx)` 即被测对象；构建失败即测试失败。
    pub(super) fn make_halves_() -> (TestTx, TestRx) {
        let (half_tx, half_rx) = make_test_channel_(64usize);
        let owner = new_owner_(new_test_identity_node_::<crate::connection::SingleConnAllocCfg>());
        owner.install_(&DefaultPolicy, 64usize);
        let conn = make_test_conn_();
        let local = Dock::new(3u32);
        let remote = Dock::new(7u32);
        (
            ChannelTx::new_(ChannelTxInit_ {
                ring_: half_tx,
                owner_: owner.clone(),
                conn_: conn.clone(),
                local_dock_: local,
                remote_dock_: remote,
                // 测试环容量 64 ⇒ 临界水位 64/4 = 16。
                backlog_: 16u32,
            }),
            ChannelRx::new_(half_rx, owner, conn, local, remote),
        )
    }

    /// 通过非阻塞接口写入全部字节。
    /// - 手段：按剩余长度要段、把实际写入量计入偏移、drop 段提交。
    /// - 判断：返回 `Ok` 表示写完；环满或关闭即返回错误。
    pub(super) async fn try_write_all_<W>(tx: &mut W, bytes: &[u8]) -> Result<(), W::Err>
    where
        W: TrBuffTryWrite<u8>,
    {
        let mut offset = 0usize;
        while offset < bytes.len() {
            let rest = bytes.len() - offset;
            let demand = Demand::exactly(rest);
            let mut outcome = tx.try_write(&demand);
            let put = match outcome.as_mut().pick_left() {
                Option::Some(segm) => match segm.first_segm_mut() {
                    Option::Some(mut child) => child.clone_items_from_buff(&bytes[offset..]),
                    // 空段：按写入 0 处理，下面 break。
                    Option::None => 0usize,
                },
                Option::None => {
                    return Result::Err(
                        outcome.pick_right().expect("IO 结果必须要么是段、要么是错误"),
                    );
                }
            };
            if put == 0usize {
                break;
            }
            offset += put;
        }
        Result::Ok(())
    }

    /// 通过非阻塞接口读出恰好 `out.len()` 字节。
    /// - 手段：与 `try_write_all_` 对称，只搬走请求长度的前缀。
    /// - 判断：返回 `Ok` 表示读满；环空或关闭即返回错误。
    pub(super) async fn try_read_exact_<R>(rx: &mut R, out: &mut [u8]) -> Result<(), R::Err>
    where
        R: TrBuffTryRead<u8>,
    {
        let mut offset = 0usize;
        while offset < out.len() {
            let rest = out.len() - offset;
            let demand = Demand::exactly(rest);
            let mut outcome = rx.try_read(&demand);
            let got = match outcome.as_mut().pick_left() {
                Option::Some(segm) => {
                    // 空段：没有可搬运的数据，与 `got == 0` 一样结束循环。
                    let Option::Some(mut child) = segm.first_segm_ref() else {
                        break;
                    };
                    let limit = core::cmp::min(rest, child.least_count());
                    let dst = &mut out[offset..offset + limit];
                    // SAFETY: `MaybeUninit<u8>` 与 `u8` 布局相同，且 `dst` 是本地
                    // 独占的可写切片；`move_items_to_buff` 只写入已初始化前缀。
                    let uninit = unsafe {
                        core::slice::from_raw_parts_mut(
                            dst.as_mut_ptr() as *mut MaybeUninit<u8>,
                            dst.len(),
                        )
                    };
                    unsafe { child.move_items_to_buff(uninit) }
                }
                Option::None => {
                    return Result::Err(
                        outcome.pick_right().expect("IO 结果必须要么是段、要么是错误"),
                    );
                }
            };
            if got == 0usize {
                break;
            }
            offset += got;
        }
        Result::Ok(())
    }

    /// 用**空 waker** 轮询一次给定 future；`None` 表示仍然挂起。
    ///
    /// 手工 `poll` 是**故意**的：这些用例验的是等待槽的「登记 → 复检 → 唤醒」协议
    /// 本身，而不是某个运行时的调度行为。
    pub(super) fn poll_once_<F>(fut: core::pin::Pin<&mut F>) -> Option<F::Output>
    where
        F: core::future::Future,
    {
        let mut cx = Context::from_waker(Waker::noop());
        match fut.poll(&mut cx) {
            Poll::Ready(out) => Option::Some(out),
            Poll::Pending => Option::None,
        }
    }

mod rx_;
mod shared_;
mod tx_;
