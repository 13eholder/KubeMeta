pub(crate) use kv::KvStore;
pub(crate) use lease::LeaseStore;
pub(crate) use maintenance::MaintenanceStore;
use proto::etcdserverpb::{RequestHeader, ResponseHeader};
use tonic::Status;
pub(crate) use watch::WatchStore;

use crate::command::CommandMeta;
use crate::node::StoreMeta;
use crate::peer::PeerError;

mod kv;
mod lease;
mod maintenance;
mod watch;

/// 根请求头 → 路由元数据：take 后纯转换，零校验——region 缺失或 0 随 Router
/// 精确匹配自然 miss（Unavailable）；未读字段随信封透传，身份校验语义
pub(crate) fn command_meta(header: Option<RequestHeader>) -> CommandMeta {
    let header = header.unwrap_or_default();
    CommandMeta {
        cluster_id: header.cluster_id,
        member_id: header.member_id,
        region_id: header.region_id,
    }
}

/// 请求错误面：只穷举客户端可处置的 PeerError；内部不变量直接 fail-fast。
pub(crate) fn peer_status(error: PeerError) -> Status {
    match error {
        PeerError::Unavailable => Status::unavailable(error.to_string()),
        // gRPC 明确允许状态变更操作已成功后返回 DeadlineExceeded；
        // 用它表达 admission 后超时/回执丢失的结果未知语义。
        PeerError::OutcomeUnknown => Status::deadline_exceeded(error.to_string()),
        PeerError::FutureRevision => Status::out_of_range(error.to_string()),
        PeerError::RegionMismatch => Status::internal(error.to_string()),
        PeerError::KeyOutOfRegion => Status::failed_precondition(error.to_string()),
    }
}

/// 响应头：节点身份来自共享 StoreMeta（wire member_id 即 store_id），
/// region_id 为成功派发且被 Peer 核对的请求 Region，
/// revision 与 raft_term 来自本次 outcome。
pub(crate) fn response_header(
    store_meta: &StoreMeta,
    region_id: u64,
    revision: i64,
    raft_term: u64,
) -> ResponseHeader {
    ResponseHeader {
        cluster_id: store_meta.cluster_id,
        member_id: store_meta.store_id,
        region_id,
        revision,
        raft_term,
    }
}

#[cfg(test)]
mod tests {
    use tonic::Code;

    use super::*;

    #[test]
    fn test_peer_errors_map_to_grpc_status() {
        let unavailable = peer_status(PeerError::Unavailable);
        assert_eq!(unavailable.code(), Code::Unavailable);

        let unknown = peer_status(PeerError::OutcomeUnknown);
        assert_eq!(unknown.code(), Code::DeadlineExceeded);

        let future = peer_status(PeerError::FutureRevision);
        assert_eq!(future.code(), Code::OutOfRange);

        let mismatch = peer_status(PeerError::RegionMismatch);
        assert_eq!(mismatch.code(), Code::Internal);

        let out_of_region = peer_status(PeerError::KeyOutOfRegion);
        assert_eq!(out_of_region.code(), Code::FailedPrecondition);
    }
}
