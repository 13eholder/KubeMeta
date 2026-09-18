pub(crate) use kv::KvStore;
pub(crate) use lease::LeaseStore;
pub(crate) use maintenance::MaintenanceStore;
use proto::etcdserverpb::{RequestHeader, ResponseHeader};
use tonic::Status;
pub(crate) use watch::WatchStore;

use crate::command::CommandMeta;
use crate::node::StoreIdentity;
use crate::peer::PeerError;

mod kv;
mod lease;
mod maintenance;
mod watch;

pub(crate) const EXPLICIT_ROUTING_METADATA: &str = "explicit routing metadata is not supported";

pub(crate) fn command_meta(header: Option<&RequestHeader>) -> Result<CommandMeta, Status> {
    let Some(header) = header else {
        return Ok(CommandMeta::default());
    };
    if header.cluster_id != 0 || header.member_id != 0 || header.region_id != 0 {
        return Err(Status::unimplemented(EXPLICIT_ROUTING_METADATA));
    }
    Ok(CommandMeta {
        cluster_id: header.cluster_id,
        member_id: header.member_id,
        region_id: header.region_id,
    })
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
    }
}

/// 响应头：身份来自 StoreIdentity（静态，Service 构造时缓存），
/// revision 与 raft_term 来自本次 outcome。
pub(crate) fn response_header(
    identity: &StoreIdentity,
    revision: i64,
    raft_term: u64,
) -> ResponseHeader {
    ResponseHeader {
        cluster_id: identity.cluster_id,
        member_id: identity.member_id,
        region_id: identity.region_id,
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
        assert_eq!(unknown.message(), "raft proposal result is unknown");

        let future = peer_status(PeerError::FutureRevision);
        assert_eq!(future.code(), Code::OutOfRange);
        assert_eq!(
            future.message(),
            "etcdserver: mvcc: required revision is a future revision"
        );

        let mismatch = peer_status(PeerError::RegionMismatch);
        assert_eq!(mismatch.code(), Code::Internal);
    }
}
