use std::sync::Arc;

use super::RegionEpoch;
/// 写提议结果未知的真实分类；在发生处捕获。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum OutcomeUnknownCause {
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
pub(crate) enum ExecutionError {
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

/// 等待/admission 类不可用的发生路径：同一 `PeerError::Unavailable` 在读路径
/// 是等待/读屏障失败（ReadUnavailable），在写路径是 admission 前拒绝
/// （确定未生效，NotAdmitted）。
#[derive(Clone, Copy)]
pub(crate) enum UnavailablePath {
    Read,
    Write,
}
#[cfg(test)]
#[path = "../../tests/unit/command/error.rs"]
mod tests;
