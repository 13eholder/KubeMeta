use std::collections::BTreeMap;
use std::sync::Arc;

use bytes::Bytes;
use tokio::sync::mpsc;
use tokio::time::Instant;

use crate::command::{
    ExecutionError, KeyInterval, KeyRange, Peer as CommandPeer, PeerProgress, RangeCommand,
    RangeOutcome, Region, RegionContext, RegionHeartbeat, RevisionRequest, TxnCommand, TxnOutcome,
};
use crate::context::{NodeContext, StoreMeta};
use crate::raft::{RaftGroup, RaftStartError, start_bootstrap, start_join};
use crate::tasks::TaskSet;

mod execution;
use execution::PeerExecution;

#[derive(Clone)]
pub(crate) struct Peer {
    region_id: u64,
    peer_id: u64,
    /// 共享节点上下文。
    ctx: Arc<NodeContext>,
    raft_group: RaftGroup,
    execution: Arc<PeerExecution>,
}

impl Peer {
    /// 构造 Region 执行句柄；permit 容量取自共享 Config，自建本组
    pub(crate) fn new(
        peer_id: u64,
        region_id: u64,
        ctx: Arc<NodeContext>,
        raft_group: RaftGroup,
        revision_tx: mpsc::Sender<RevisionRequest>,
        tasks: Arc<TaskSet>,
    ) -> Self {
        let execution = Arc::new(PeerExecution::new(
            ctx.config.node.admission_permits.get(),
            revision_tx,
            tasks,
        ));
        let peer = Self {
            region_id,
            peer_id,
            ctx,
            raft_group,
            execution,
        };
        // 实例 Region 必须已在共享 StoreMeta 中描述；缺失属于装配
        // 不变量破坏，直接 fail-fast。
        assert!(
            peer.ctx.store_meta.regions().contains_key(&peer.region_id),
            "peer region {region_id} missing from shared store meta"
        );
        peer.assert_identity(&peer.ctx.store_meta);
        peer
    }

    pub(crate) async fn start(&self, deadline: Instant) -> Result<(), RaftStartError> {
        let peers = self
            .region_meta()
            .peers
            .iter()
            .map(|peer| (peer.peer_id, *peer))
            .collect::<BTreeMap<_, _>>();
        let initialized = tokio::time::timeout_at(deadline, self.raft_group.is_initialized())
            .await
            .map_err(|_| RaftStartError::Deadline {
                peer_id: self.peer_id,
            })??;
        if self.ctx.config.cluster.bootstrap && !initialized {
            start_bootstrap(&self.raft_group, self.peer_id, &peers, deadline).await?;
        } else {
            start_join(&self.raft_group, self.peer_id, &peers, deadline).await?;
        }
        self.assert_identity(&self.ctx.store_meta);
        Ok(())
    }

    pub(crate) fn close(&self) {
        self.execution.close();
    }

    pub(crate) async fn stop(&self) -> Result<(), openraft::error::Fatal<u64>> {
        self.raft_group.shutdown().await;
        match self.core_stop_reason().await {
            None | Some(openraft::error::Fatal::Stopped) => Ok(()),
            Some(source) => Err(source),
        }
    }

    pub(crate) async fn core_stop_reason(&self) -> Option<openraft::error::Fatal<u64>> {
        self.raft_group.core_stop_reason().await
    }

    pub(crate) fn assert_membership(&self) {
        let expected = &self.region_meta().peers;
        let view = self.raft_group.view();
        let membership = view.membership().membership();
        assert!(
            membership.get_joint_config().len() == 1
                && membership.get_joint_config()[0]
                    .iter()
                    .copied()
                    .eq(expected.iter().map(|peer| peer.peer_id))
                && membership
                    .nodes()
                    .map(|(&id, node)| (id, *node))
                    .eq(expected.iter().map(|peer| (peer.peer_id, *peer))),
            "region {} formed membership {:?} does not match the described peers {:?}",
            self.region_id,
            membership,
            expected
        );
    }

    #[cfg(test)]
    pub(crate) fn raft_group_for_test(&self) -> &RaftGroup {
        &self.raft_group
    }

    pub(crate) async fn vote(
        &self,
        rpc: openraft::raft::VoteRequest<u64>,
    ) -> Result<openraft::raft::VoteResponse<u64>, openraft::error::RaftError<u64>> {
        self.raft_group.vote(rpc).await
    }

    pub(crate) async fn append_entries(
        &self,
        rpc: openraft::raft::AppendEntriesRequest<crate::raft::TypeConfig>,
    ) -> Result<openraft::raft::AppendEntriesResponse<u64>, openraft::error::RaftError<u64>> {
        self.raft_group.append_entries(rpc).await
    }

    pub(crate) async fn install_snapshot(
        &self,
        rpc: openraft::raft::InstallSnapshotRequest<crate::raft::TypeConfig>,
    ) -> Result<
        openraft::raft::InstallSnapshotResponse<u64>,
        openraft::error::RaftError<u64, openraft::error::InstallSnapshotError>,
    > {
        self.raft_group.install_snapshot(rpc).await
    }

    /// 本组 Region ID。
    pub(crate) fn region_id(&self) -> u64 {
        self.region_id
    }

    pub(crate) fn assert_identity(&self, store_meta: &StoreMeta) {
        let described_peer_id = store_meta.local_peer(self.region_id).peer_id;
        let metrics = self.raft_group.metrics();
        let raft_node_id = metrics.id;
        assert!(
            described_peer_id == self.peer_id && self.peer_id == raft_node_id,
            "peer identity mismatch for region {}: described peer {described_peer_id}, peer {}, raft {raft_node_id}",
            self.region_id,
            self.peer_id,
        );
        let membership = metrics.membership_config.membership();
        let peers = &store_meta.regions()[&self.region_id].peers;
        for (&peer_id, node) in membership.nodes() {
            let index = peers
                .binary_search_by_key(&peer_id, |peer| peer.peer_id)
                .expect("raft member must have a persisted peer description");
            assert_eq!(
                *node, peers[index],
                "raft member must preserve its peer/store identity"
            );
        }
        assert!(
            membership
                .voter_ids()
                .all(|id| membership.get_node(&id).is_some()),
            "raft voters require peer/store identities"
        );
    }

    pub(crate) fn heartbeat_snapshot(&self) -> RegionHeartbeat {
        let metrics = self.raft_group.metrics();
        let view = self.raft_group.view();
        let peers: Vec<CommandPeer> = view
            .membership()
            .nodes()
            .map(|(&peer_id, node)| {
                assert_eq!(
                    peer_id, node.peer_id,
                    "raft membership key must match its peer identity"
                );
                *node
            })
            .collect();
        let leader_store_id = metrics.current_leader.and_then(|leader| {
            view.membership()
                .nodes()
                .find(|(peer_id, _)| **peer_id == leader)
                .map(|(_, node)| node.store_id)
        });
        assert!(
            metrics.current_leader != Some(self.peer_id) || leader_store_id.is_some(),
            "leader peer {} must map to a store in the formed membership",
            self.peer_id
        );
        let progress = metrics.replication.as_ref().map_or(Vec::new(), |targets| {
            targets
                .iter()
                .map(|(&peer_id, matched)| PeerProgress {
                    peer_id,
                    matched_index: matched.map(|log| log.index),
                })
                .filter(|progress| progress.peer_id != self.peer_id)
                .collect()
        });
        let (start_key, end_key) = self.region_bounds();
        RegionHeartbeat {
            region_id: self.region_id,
            store_id: self.ctx.store_meta.store_id,
            start_key: start_key.clone(),
            end_key: end_key.clone(),
            peer_id: self.peer_id,
            epoch: self.region_meta().epoch,
            peers,
            watermark: view.watermark(),
            leader_id: metrics.current_leader,
            leader_store_id,
            leader_term: metrics.current_term,
            leader_last_log_index: metrics.last_log_index,
            progress,
        }
    }

    fn region_meta(&self) -> &Region {
        self.ctx
            .store_meta
            .regions()
            .get(&self.region_id)
            .expect("peer region must be described; enforced at construction")
    }

    /// 本组描述的有限边界 [start, end)；描述存在性在构造时校验，
    /// 共享后元数据不可变。
    fn region_bounds(&self) -> (&Bytes, &Bytes) {
        let region = self.region_meta();
        (&region.range.start_key, &region.range.end_key)
    }

    /// 范围门禁（点）：start <= key < end；检查先于 admission。
    fn ensure_point_in_region(&self, key: &Bytes) -> Result<(), ExecutionError> {
        let (start, end) = self.region_bounds();
        if key < start || key >= end {
            return Err(ExecutionError::KeyOutOfRegion);
        }
        Ok(())
    }

    /// 范围门禁（区间）：完整包含于 start..end；无上界区间不可能
    /// 落在有限 Region 内。
    fn ensure_range_in_region(&self, full: &KeyRange) -> Result<(), ExecutionError> {
        match full {
            KeyRange::PointKey(key) => self.ensure_point_in_region(key),
            KeyRange::Interval(KeyInterval {
                start_key: range_start,
                end_key: Some(range_end),
            }) => {
                let (start, end) = self.region_bounds();
                if range_start < start || range_end > end {
                    return Err(ExecutionError::KeyOutOfRegion);
                }
                Ok(())
            }
            KeyRange::Interval(KeyInterval { end_key: None, .. }) => {
                Err(ExecutionError::KeyOutOfRegion)
            }
        }
    }

    /// 写路径：permit 与 admission 各占同一 deadline 的一段；
    /// admission 成功后立即转交完成任务，请求任务只等待转交结果。
    pub(crate) async fn txn(
        &self,
        route: RegionContext,
        deadline: Instant,
        command: TxnCommand,
    ) -> Result<TxnOutcome, ExecutionError> {
        if route.region_id != self.region_id {
            return Err(ExecutionError::RegionMismatch {
                requested_region_id: route.region_id,
                actual_region_id: self.region_id,
            });
        }
        self.ensure_point_in_region(&command.key)?;

        self.execution
            .txn(self.raft_group.clone(), deadline, command)
            .await
    }

    /// 读路径：屏障在独立完成任务内执行，不受请求 deadline 约束；
    /// permit 随屏障结果转交请求任务并覆盖同步扫描全程，屏障真实终结
    /// 后才归还容量（取消/超时同样不提前释放）。
    pub(crate) async fn range(
        &self,
        route: RegionContext,
        deadline: Instant,
        command: RangeCommand,
    ) -> Result<RangeOutcome, ExecutionError> {
        if route.region_id != self.region_id {
            return Err(ExecutionError::RegionMismatch {
                requested_region_id: route.region_id,
                actual_region_id: self.region_id,
            });
        }
        self.ensure_range_in_region(command.range().full())?;

        self.execution
            .range(self.raft_group.clone(), deadline, command)
            .await
    }
}

#[cfg(test)]
#[path = "../tests/unit/peer.rs"]
mod tests;
