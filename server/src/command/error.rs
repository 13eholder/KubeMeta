use std::sync::Arc;

use super::RegionEpoch;
/// 写提议结果未知的真实分类；在发生处捕获。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum OutcomeUnknownCause {
    /// 等待回执/转交超过 deadline，未获得任何结果。
    Timeout,
    /// 回执通道在送达结果前丢失。
    ReplyLost,
    ForwardToLeader,
}

impl std::fmt::Display for OutcomeUnknownCause {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Timeout => "timeout",
            Self::ReplyLost => "reply lost",
            Self::ForwardToLeader => "forward to leader",
        })
    }
}

#[derive(Debug, thiserror::Error, Clone, PartialEq, Eq)]
pub(crate) enum ExecutionError {
    #[error("invalid {field}: {reason}")]
    InvalidArgument {
        field: &'static str,
        reason: &'static str,
    },
    #[error("cluster id mismatch: expected {expected_cluster_id}, actual {actual_cluster_id}")]
    ClusterIdMismatch {
        expected_cluster_id: u64,
        actual_cluster_id: u64,
    },
    #[error("range cannot be normalized to a single resource view")]
    UnrepresentableRange,
    #[error("peer is unavailable{}", .diagnostic.as_deref().map(|diagnostic| format!(": {diagnostic}")).unwrap_or_default())]
    NotAdmitted { diagnostic: Option<Arc<str>> },
    #[error("peer is unavailable{}", .diagnostic.as_deref().map(|diagnostic| format!(": {diagnostic}")).unwrap_or_default())]
    ReadUnavailable { diagnostic: Option<Arc<str>> },
    /// 写提议结果未知；cause 来自真实发生点。
    #[error("raft proposal result is unknown (cause: {cause})")]
    OutcomeUnknown {
        cause: OutcomeUnknownCause,
        leader_peer_id: Option<u64>,
        leader_store_id: Option<u64>,
    },
    /// 请求的 revision 高于当前发布视图；保留真实请求/当前值。
    #[error(
        "requested revision {requested_revision} is ahead of current revision {current_revision}"
    )]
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
