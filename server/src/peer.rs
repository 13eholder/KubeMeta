use std::sync::Arc;

use bytes::Bytes;
use tokio::time::Instant;

use crate::command::{
    CommandMeta, KeyRange, RangeCommand, RangeOutcome, RegionEpoch, TxnCommand, TxnOutcome,
};
use crate::context::{NodeContext, RegionMeta, StoreMeta};
use crate::raft::{RaftGroup, RaftStartError, start_bootstrap, start_join};
use crate::scheduler::TsoClient;
use crate::tasks::TaskSet;

mod execution;
use execution::PeerExecution;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct HeartbeatPeer {
    pub(crate) peer_id: u64,
    pub(crate) store_id: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct HeartbeatProgress {
    pub(crate) peer_id: u64,
    pub(crate) matched_index: Option<u64>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct HeartbeatSnapshot {
    pub(crate) region_id: u64,
    pub(crate) peer_id: u64,
    pub(crate) store_id: u64,
    pub(crate) epoch: RegionEpoch,
    pub(crate) peers: Vec<HeartbeatPeer>,
    pub(crate) leader_id: Option<u64>,
    pub(crate) leader_store_id: Option<u64>,
    pub(crate) leader_term: u64,
    pub(crate) watermark: i64,
    pub(crate) leader_last_log_index: Option<u64>,
    pub(crate) progress: Vec<HeartbeatProgress>,
}

/// 写提议结果未知的真实分类；在发生处捕获。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OutcomeUnknownCause {
    /// 等待回执/转交超过 deadline，未获得任何结果。
    Timeout,
    /// 回执通道在送达结果前丢失。
    ReplyLost,
}

impl std::fmt::Display for OutcomeUnknownCause {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Timeout => "timeout",
            Self::ReplyLost => "reply lost",
        })
    }
}

#[derive(Debug, thiserror::Error, Clone, PartialEq, Eq)]
pub enum PeerError {
    /// 本组当前不可用：等待 admission permit、raft admission 或读屏障失败；
    /// 已知的底层诊断在发生处最小保留，无法获知时为 `None`。
    #[error("peer is unavailable{}", .diagnostic.as_deref().map(|diagnostic| format!(": {diagnostic}")).unwrap_or_default())]
    Unavailable { diagnostic: Option<Arc<str>> },
    /// 写提议结果未知；cause 来自真实发生点。
    #[error("raft proposal result is unknown (cause: {cause})")]
    OutcomeUnknown { cause: OutcomeUnknownCause },
    /// 请求的 revision 高于当前发布视图；保留真实请求/当前值。
    #[error("etcdserver: mvcc: required revision is a future revision")]
    FutureRevision {
        requested_revision: i64,
        current_revision: i64,
    },
    /// 请求路由的 Region 与本组不符；仅比较 region_id，发生在范围/permit 之前。
    #[error("requested region {requested_region_id} does not match peer region {actual_region_id}")]
    RegionMismatch {
        requested_region_id: u64,
        actual_region_id: u64,
    },
    /// Region ID 在注册表中的精确 miss。
    #[error("region {region_id} is not described")]
    RegionNotFound { region_id: u64 },
    /// 请求 epoch 与不可变 Region 描述不符；保留真实 requested/current 领域值。
    #[error(
        "region {region_id} epoch mismatch: requested version {} conf_ver {}, current version {} conf_ver {}",
        .requested_epoch.version,
        .requested_epoch.conf_ver,
        .current_epoch.version,
        .current_epoch.conf_ver
    )]
    EpochMismatch {
        region_id: u64,
        requested_epoch: RegionEpoch,
        current_epoch: RegionEpoch,
    },
    #[error("key is out of the region key range")]
    KeyOutOfRegion,
    #[error("peer is not the leader")]
    NotLeader {
        leader_peer_id: Option<u64>,
        leader_store_id: Option<u64>,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum PeerStartMode {
    Initialize,
    Join,
}

#[derive(Debug, thiserror::Error)]
pub(crate) enum RaftStopError {
    #[error("raft core task did not stop cleanly")]
    Join {
        #[source]
        source: tokio::task::JoinError,
    },
    #[error("raft core stopped with a fatal error")]
    Fatal {
        #[from]
        source: openraft::error::Fatal<u64>,
    },
}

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
    /// Semaphore。
    pub(crate) fn new(
        peer_id: u64,
        region_id: u64,
        ctx: Arc<NodeContext>,
        raft_group: RaftGroup,
        tso: TsoClient,
        tasks: Arc<TaskSet>,
    ) -> Self {
        let execution = Arc::new(PeerExecution::new(
            ctx.config.node.admission_permits,
            tso,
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

    pub(crate) async fn start(
        &self,
        mode: PeerStartMode,
        deadline: Instant,
    ) -> Result<(), RaftStartError> {
        let peers = &self.region_meta().peers;
        match mode {
            PeerStartMode::Initialize => {
                start_bootstrap(&self.raft_group, self.peer_id, peers, deadline).await?
            }
            PeerStartMode::Join => {
                start_join(&self.raft_group, self.peer_id, peers, deadline).await?
            }
        }
        self.assert_identity(&self.ctx.store_meta);
        Ok(())
    }

    pub(crate) fn close(&self) {
        self.execution.close();
    }

    pub(crate) async fn stop(&self) -> Result<(), RaftStopError> {
        self.raft_group
            .shutdown()
            .await
            .map_err(|source| RaftStopError::Join { source })?;
        match self.core_stop_reason().await {
            None | Some(openraft::error::Fatal::Stopped) => Ok(()),
            Some(source) => Err(RaftStopError::Fatal { source }),
        }
    }

    pub(crate) async fn core_stop_reason(&self) -> Option<openraft::error::Fatal<u64>> {
        self.raft_group.core_stop_reason().await
    }

    pub(crate) fn assert_membership(&self) {
        let expected = &self.region_meta().peers;
        let metrics = self.raft_group.metrics();
        let membership = metrics.membership_config.membership();
        assert!(
            membership.get_joint_config().len() == 1 && membership.nodes().eq(expected.iter()),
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
        let described_peer_id = store_meta
            .regions()
            .get(&self.region_id)
            .expect("asserted store meta must describe the peer region")
            .peer_id;
        let raft_node_id = self.raft_node_id();
        assert!(
            described_peer_id == self.peer_id && self.peer_id == raft_node_id,
            "peer identity mismatch for region {}: described peer {described_peer_id}, peer {}, raft {raft_node_id}",
            self.region_id,
            self.peer_id,
        );
    }

    pub(crate) fn heartbeat_snapshot(&self) -> HeartbeatSnapshot {
        let metrics = self.raft_group.metrics();
        let peers: Vec<HeartbeatPeer> = metrics
            .membership_config
            .nodes()
            .map(|(&peer_id, node)| HeartbeatPeer {
                peer_id,
                store_id: node.store_id,
            })
            .collect();
        let leader_store_id = metrics.current_leader.and_then(|leader| {
            metrics
                .membership_config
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
                .map(|(&peer_id, matched)| HeartbeatProgress {
                    peer_id,
                    matched_index: matched.map(|log| log.index),
                })
                .filter(|progress| progress.peer_id != self.peer_id)
                .collect()
        });
        HeartbeatSnapshot {
            region_id: self.region_id,
            peer_id: self.peer_id,
            store_id: self.ctx.store_meta.store_id,
            epoch: self.region_meta().epoch,
            peers,
            leader_id: metrics.current_leader,
            leader_store_id,
            leader_term: metrics.current_term,
            watermark: self.raft_group.view().watermark(),
            leader_last_log_index: metrics.last_log_index,
            progress,
        }
    }

    fn raft_node_id(&self) -> u64 {
        self.raft_group.metrics().id
    }

    fn region_meta(&self) -> &RegionMeta {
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
            return Err(PeerError::RegionMismatch {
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
        route: CommandMeta,
        deadline: Instant,
        command: RangeCommand,
    ) -> Result<RangeOutcome, PeerError> {
        if route.region_id != self.region_id {
            return Err(PeerError::RegionMismatch {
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
