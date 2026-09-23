//! Peer：可 Clone 的 Region 执行句柄。
//!
//! `Raft`/`ViewReader`/`GlobalCtx` 均经 Arc 共享同一底层，clone 即取用；
//! admission Semaphore 由构造时按共享 Config 的容量自建，同组 clone 共享。
//! 写路径的 raft 回执由不可取消的完成任务持有 admission permit 至其终结：
//! openraft 内部通道无界且消费不检查 receiver 存活，请求任务取消只停止等待，
//! 不得提前释放 permit。读路径在请求任务内等待屏障后同步扫描，permit 覆盖
//! 屏障与扫描全程，请求取消随任务 drop 归还。

use std::sync::Arc;

use bytes::Bytes;
use tokio::sync::{Semaphore, oneshot};
use tokio::time::{Instant, timeout_at};

use crate::command::{
    CommandMeta, KeyRange, RaftCommand, RaftOutcome, RangeCommand, RangeOutcome, TxnCommand,
    TxnOutcome,
};
use crate::node::GlobalCtx;
use crate::raft::{Raft, ViewReader};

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
    raft: Raft,
    view_reader: ViewReader,
    permits: Arc<Semaphore>,
}

impl Peer {
    /// 构造 Region 执行句柄；permit 容量取自共享 Config，自建本组
    /// Semaphore。
    pub(crate) fn new(
        region_id: u64,
        ctx: Arc<GlobalCtx>,
        raft: Raft,
        view_reader: ViewReader,
    ) -> Self {
        let permits = Arc::new(Semaphore::new(ctx.config.node.admission_permits));
        let peer = Self {
            region_id,
            ctx,
            raft,
            view_reader,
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
        // 范围门禁先于 admission：越界请求不占 permit、不推进业务 revision。
        self.ensure_point_in_region(&command.key)?;
        let permit = timeout_at(deadline, Arc::clone(&self.permits).acquire_owned())
            .await
            .map_err(|_| PeerError::Unavailable)?
            .map_err(|_| PeerError::Unavailable)?;
        let receiver = timeout_at(
            deadline,
            self.raft.client_write_ff(RaftCommand::Txn(command)),
        )
        .await
        .map_err(|_| PeerError::Unavailable)?
        .map_err(|_| PeerError::Unavailable)?;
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
            // permit 释放点：回执终结且结果已交付。
            drop(permit);
        });
        timeout_at(deadline, handoff_rx)
            .await
            .map_err(|_| PeerError::OutcomeUnknown)?
            .map_err(|_| PeerError::OutcomeUnknown)?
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
        // 范围门禁先于 admission：有限区间要求完整包含，不裁剪。
        self.ensure_range_in_region(command.range().full())?;
        let permit = timeout_at(deadline, Arc::clone(&self.permits).acquire_owned())
            .await
            .map_err(|_| PeerError::Unavailable)?
            .map_err(|_| PeerError::Unavailable)?;
        let raft = self.raft.clone();
        let (handoff, handoff_rx) = oneshot::channel();
        tokio::spawn(async move {
            let barrier = raft.ensure_linearizable().await;
            // 请求方已消失则整体 drop：屏障已终结，permit 到此归还。
            let _ = handoff.send((barrier, permit));
        });
        let (barrier, permit) = timeout_at(deadline, handoff_rx)
            .await
            .map_err(|_| PeerError::Unavailable)?
            .map_err(|_| PeerError::Unavailable)?;
        let read_log_id = barrier.map_err(|_| PeerError::Unavailable)?;
        let view = self.view_reader.load();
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
mod tests {
    use std::time::Duration;

    use bytes::Bytes;
    use openraft::storage::RaftStateMachine;
    use openraft::{CommittedLeaderId, Entry, EntryPayload, LogId};

    use super::*;
    use crate::command::{
        PutCommand, RangeCommand, RangeOption, TxnFailure, TxnOption, TxnResult, TxnSuccess,
    };
    use crate::node::test_support::{configs, raft_and_reader};
    use crate::node::{GlobalCtx, RegionMeta, StoreMeta};
    use crate::raft::StateMachine;

    fn create_txn(key: &[u8], value: &[u8]) -> TxnCommand {
        TxnCommand {
            key: Bytes::copy_from_slice(key),
            option: TxnOption::IfModRevision(0),
            success: TxnSuccess::Put(PutCommand {
                value: Bytes::copy_from_slice(value),
                lease_id: 0,
            }),
            failure: TxnFailure::ReadCurrent,
        }
    }

    fn meta(region_id: u64) -> CommandMeta {
        CommandMeta {
            cluster_id: 1,
            member_id: 1,
            region_id,
        }
    }

    fn far_deadline() -> Instant {
        Instant::now() + Duration::from_secs(60)
    }

    fn point_range(key: &[u8]) -> RangeCommand {
        RangeCommand::new(
            Bytes::copy_from_slice(key),
            Bytes::new(),
            RangeOption::default(),
        )
        .unwrap()
    }

    fn bounded_range(start: &[u8], end: &[u8]) -> RangeCommand {
        RangeCommand::new(
            Bytes::copy_from_slice(start),
            Bytes::copy_from_slice(end),
            RangeOption::default(),
        )
        .unwrap()
    }

    /// 经公开添加 API 建立的单 Region 共享上下文；Region 范围由调用方给定。
    fn ctx_with_region(start: &[u8], end: &[u8]) -> Arc<GlobalCtx> {
        let config = configs();
        let mut store_meta = StoreMeta::new(config.node.cluster_id, config.node.member_id);
        store_meta.add_region(
            1,
            RegionMeta::interval(Bytes::copy_from_slice(start), Bytes::copy_from_slice(end)),
        );
        Arc::new(GlobalCtx { config, store_meta })
    }

    async fn peer_over(ctx: Arc<GlobalCtx>) -> Peer {
        let (raft, view_reader) = raft_and_reader().await;
        Peer::new(1, ctx, raft, view_reader)
    }

    async fn peer() -> Peer {
        peer_over(ctx_with_region(b"/registry/", b"/registry0")).await
    }

    #[tokio::test]
    async fn test_peer_mismatched_region() {
        let peer = peer().await;
        let error = peer
            .txn(
                meta(2),
                far_deadline(),
                create_txn(b"/registry/pods/default/p", b"v"),
            )
            .await
            .unwrap_err();
        assert_eq!(error, PeerError::RegionMismatch);
    }

    /// 范围门禁：[a, m) 的边界与越界形状；拒绝写不推进 revision。
    #[tokio::test]
    async fn test_region_bounds() {
        let peer = peer_over(ctx_with_region(
            b"/registry/pods/default/a",
            b"/registry/pods/default/m",
        ))
        .await;

        // 左边界接受：key == start。
        let boundary = peer
            .txn(
                meta(1),
                far_deadline(),
                create_txn(b"/registry/pods/default/a", b"v"),
            )
            .await
            .unwrap();
        assert!(matches!(boundary.result, TxnResult::AppliedPut(_)));
        let base = boundary.revision;

        // 越界写：右边界点与起点之前的 key 均拒绝。
        let right = peer
            .txn(
                meta(1),
                far_deadline(),
                create_txn(b"/registry/pods/default/m", b"x"),
            )
            .await
            .unwrap_err();
        assert_eq!(right, PeerError::KeyOutOfRegion);
        let before = peer
            .txn(
                meta(1),
                far_deadline(),
                create_txn(b"/registry/pods/default/0", b"x"),
            )
            .await
            .unwrap_err();
        assert_eq!(before, PeerError::KeyOutOfRegion);

        // 区间终点等于右界接受。
        let full = peer
            .range(
                meta(1),
                far_deadline(),
                bounded_range(b"/registry/pods/default/a", b"/registry/pods/default/m"),
            )
            .await
            .unwrap();
        assert_eq!(full.result.kvs.len(), 1);
        assert_eq!(full.revision, base);

        // 越界区间拒绝：上界超出右界、下界先于左界、右边界点读。
        let crossing = peer
            .range(
                meta(1),
                far_deadline(),
                bounded_range(b"/registry/pods/default/a", b"/registry/pods/default/z"),
            )
            .await
            .unwrap_err();
        assert_eq!(crossing, PeerError::KeyOutOfRegion);
        let undercut = peer
            .range(
                meta(1),
                far_deadline(),
                bounded_range(b"/registry/pods/default/0", b"/registry/pods/default/m"),
            )
            .await
            .unwrap_err();
        assert_eq!(undercut, PeerError::KeyOutOfRegion);
        let at_end = peer
            .range(
                meta(1),
                far_deadline(),
                point_range(b"/registry/pods/default/m"),
            )
            .await
            .unwrap_err();
        assert_eq!(at_end, PeerError::KeyOutOfRegion);

        // 拒绝写后数据与 revision 未变。
        let after = peer
            .range(
                meta(1),
                far_deadline(),
                point_range(b"/registry/pods/default/a"),
            )
            .await
            .unwrap();
        assert_eq!(after.result.kvs.len(), 1);
        assert_eq!(after.result.kvs[0].value.as_deref(), Some(b"v".as_slice()));
        assert_eq!(after.revision, base);
    }

    /// 屏障水位按完整 LogId 比较：视图水位 index 更高、leader 身份更旧
    /// （旧 term）时仍落后于屏障，仅比 index 会误放行；落后须 fail-fast。
    #[tokio::test]
    #[should_panic(expected = "published view must not lag behind the linearizable read barrier")]
    async fn test_read_barrier_rejects_stale_leader_view() {
        let ctx = ctx_with_region(b"/registry/", b"/registry0");
        let (raft, view_reader) = raft_and_reader().await;
        // 先经真实路径提交一条日志，屏障水位必然为 Some。
        let live = Peer::new(1, Arc::clone(&ctx), raft.clone(), view_reader);
        live.txn(
            meta(1),
            far_deadline(),
            create_txn(b"/registry/pods/default/p", b"v"),
        )
        .await
        .unwrap();

        // 另一状态机伪造旧 leader 发布的高 index 视图。
        let (mut stale, stale_reader) = StateMachine::new();
        stale
            .apply(vec![Entry {
                log_id: LogId::new(CommittedLeaderId::new(0, 1), 1_000),
                payload: EntryPayload::Blank,
            }])
            .await
            .unwrap();

        let peer = Peer::new(1, ctx, raft, stale_reader);
        peer.range(
            meta(1),
            far_deadline(),
            point_range(b"/registry/pods/default/p"),
        )
        .await
        .unwrap();
    }
}
