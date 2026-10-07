//! Peer：可 Clone 的 Region 执行句柄。
//!
//! `RaftGroup`/`GlobalCtx` 共享同一底层，clone 即取用；
//! admission Semaphore 由构造时按共享 Config 的容量自建，同组 clone 共享。
//! 写路径的 raft 回执由不可取消的完成任务持有 admission permit 至其终结：
//! openraft 内部通道无界且消费不检查 receiver 存活，请求任务取消只停止等待，
//! 不得提前释放 permit。读屏障由独立完成任务持有 permit 至其终结，
//! 随结果转交请求任务后继续覆盖同步扫描全程。

use std::sync::Arc;

use bytes::Bytes;
use tokio::sync::{Semaphore, oneshot};
use tokio::time::{Instant, sleep_until};

use crate::command::{
    CommandMeta, KeyRange, RaftCommand, RaftOutcome, RangeCommand, RangeOutcome, TxnCommand,
    TxnOutcome,
};
use crate::node::GlobalCtx;
use crate::raft::{RaftGroup, RaftStartError, start_single_voter};

#[derive(Debug, thiserror::Error, Clone, Copy, PartialEq, Eq)]
pub enum PeerError {
    #[error("peer is unavailable")]
    Unavailable,
    #[error("raft proposal result is unknown")]
    OutcomeUnknown,
    #[error("etcdserver: mvcc: required revision is a future revision")]
    FutureRevision,
    #[error("peer region does not match route")]
    RegionMismatch,
    #[error("key is out of the region key range")]
    KeyOutOfRegion,
}

/// Region 执行句柄；admission permit per-Region，clone 共享。
#[derive(Clone)]
pub(crate) struct Peer {
    region_id: u64,
    /// 共享节点上下文：Region 描述与节点身份的唯一来源。
    ctx: Arc<GlobalCtx>,
    raft_group: RaftGroup,
    permits: Arc<Semaphore>,
}

impl Peer {
    /// 构造 Region 执行句柄；permit 容量取自共享 Config，自建本组
    /// Semaphore。
    pub(crate) fn new(region_id: u64, ctx: Arc<GlobalCtx>, raft_group: RaftGroup) -> Self {
        let permits = Arc::new(Semaphore::new(ctx.config.node.admission_permits));
        let peer = Self {
            region_id,
            ctx,
            raft_group,
            permits,
        };
        // 实例 Region 必须已在共享 StoreMeta 中描述；缺失属于装配
        // 不变量破坏，直接 fail-fast。
        assert!(
            peer.ctx.store_meta.regions().contains_key(&peer.region_id),
            "peer region {region_id} missing from shared store meta"
        );
        peer
    }

    /// 初始化内部 Raft 的单 voter，并等待 Leader 与线性读就绪。
    pub(crate) async fn start(&self) -> Result<(), RaftStartError> {
        start_single_voter(&self.raft_group, self.ctx.store_meta.store_id).await
    }

    /// 本组 Region ID；Router 登记与派发身份。
    pub(crate) fn region_id(&self) -> u64 {
        self.region_id
    }

    /// 本组描述的有限边界 [start, end)；描述存在性在构造时校验，
    /// 共享后元数据不可变。
    fn region_bounds(&self) -> (&Bytes, &Bytes) {
        let region = self
            .ctx
            .store_meta
            .regions()
            .get(&self.region_id)
            .expect("peer region must be described; enforced at construction");
        let KeyRange::Interval {
            start,
            end: Some(end),
        } = &region.key_range
        else {
            unreachable!("region descriptor must be a bounded interval")
        };
        (start, end)
    }

    /// 范围门禁（点）：start <= key < end；检查先于 admission。
    fn ensure_point_in_region(&self, key: &Bytes) -> Result<(), PeerError> {
        let (start, end) = self.region_bounds();
        if key < start || key >= end {
            return Err(PeerError::KeyOutOfRegion);
        }
        Ok(())
    }

    /// 范围门禁（区间）：完整包含于 start..end；无上界区间不可能
    /// 落在有限 Region 内。
    fn ensure_range_in_region(&self, full: &KeyRange) -> Result<(), PeerError> {
        match full {
            KeyRange::Point(key) => self.ensure_point_in_region(key),
            KeyRange::Interval {
                start: range_start,
                end: Some(range_end),
            } => {
                let (start, end) = self.region_bounds();
                if range_start < start || range_end > end {
                    return Err(PeerError::KeyOutOfRegion);
                }
                Ok(())
            }
            KeyRange::Interval { end: None, .. } => Err(PeerError::KeyOutOfRegion),
        }
    }

    /// 写路径：permit 与 admission 各占同一 deadline 的一段；
    /// admission 成功后立即转交完成任务，请求任务只等待转交结果。
    pub(crate) async fn txn(
        &self,
        route: CommandMeta,
        deadline: Instant,
        command: TxnCommand,
    ) -> Result<TxnOutcome, PeerError> {
        if route.region_id != self.region_id {
            return Err(PeerError::RegionMismatch);
        }
        self.ensure_point_in_region(&command.key)?;

        let permit = tokio::select! {
            biased;
            result = Arc::clone(&self.permits).acquire_owned() => {
                result.map_err(|_| PeerError::Unavailable)?
            }
            _ = sleep_until(deadline) => return Err(PeerError::Unavailable),
        };

        let receiver = tokio::select! {
            biased;
            result = self.raft_group.raft().client_write_ff(RaftCommand::Txn(command)) => {
                result.map_err(|_| PeerError::Unavailable)?
            }
            _ = sleep_until(deadline) => return Err(PeerError::Unavailable),
        };

        // admission 成功后不得再插入任何 await：取消窗口内 receiver
        // 已存在而 permit 仍归请求任务，任何 await 点的取消都会破坏有界性。
        let (handoff, handoff_rx) = oneshot::channel();
        tokio::spawn(async move {
            // 三分支：回执通道丢失不可区分已提交与否；内层拒绝可安全重试
            // 只对当前单 voter 普通 Txn 成立——此时拒绝发生在追加前，未入队。
            let response = match receiver.await {
                Err(_) => Err(PeerError::OutcomeUnknown),
                Ok(Err(_rejected)) => Err(PeerError::Unavailable),
                Ok(Ok(response)) => match response.data {
                    RaftOutcome::Txn(outcome) => Ok(outcome),
                    RaftOutcome::None => panic!("txn entry must produce a txn outcome"),
                },
            };
            let _ = handoff.send(response);
            drop(permit);
        });

        tokio::select! {
            biased;
            result = handoff_rx => result.map_err(|_| PeerError::OutcomeUnknown)?,
            _ = sleep_until(deadline) => Err(PeerError::OutcomeUnknown),
        }
    }

    /// 读路径：屏障在独立完成任务内执行，不受请求 deadline 约束；
    /// permit 随屏障结果转交请求任务并覆盖同步扫描全程，屏障真实终结
    /// 后才归还容量（取消/超时同样不提前释放）。
    pub(crate) async fn range(
        &self,
        route: CommandMeta,
        deadline: Instant,
        command: RangeCommand,
    ) -> Result<RangeOutcome, PeerError> {
        if route.region_id != self.region_id {
            return Err(PeerError::RegionMismatch);
        }
        self.ensure_range_in_region(command.range().full())?;

        let permit = tokio::select! {
            biased;
            result = Arc::clone(&self.permits).acquire_owned() => {
                result.map_err(|_| PeerError::Unavailable)?
            }
            _ = sleep_until(deadline) => return Err(PeerError::Unavailable),
        };

        let raft = self.raft_group.raft().clone();
        let (handoff, handoff_rx) = oneshot::channel();
        tokio::spawn(async move {
            let barrier = raft.ensure_linearizable().await;
            // 请求方已消失则整体 drop：屏障已终结，permit 到此归还。
            let _ = handoff.send((barrier, permit));
        });

        let (barrier, permit) = tokio::select! {
            biased;
            result = handoff_rx => result.map_err(|_| PeerError::Unavailable)?,
            _ = sleep_until(deadline) => return Err(PeerError::Unavailable),
        };

        let read_log_id = barrier.map_err(|_| PeerError::Unavailable)?;
        let view = self.raft_group.reader().load();
        let applied = view.last_applied();
        // 屏障成功后同组发布视图必须已覆盖其水位；比较用完整 LogId
        // （leader 身份与 index），同 index 不同 leader 身份不算覆盖。
        assert!(
            read_log_id.is_none_or(|barrier| applied.is_some_and(|log| log >= barrier)),
            "published view must not lag behind the linearizable read barrier"
        );
        if command.option().at_revision > view.revision() {
            return Err(PeerError::FutureRevision);
        }

        let outcome = view.range(&command);
        // permit 覆盖同步扫描：扫描完成在此归还。
        drop(permit);
        Ok(outcome)
    }
}

#[cfg(test)]
#[path = "../tests/unit/peer.rs"]
mod tests;
