pub(crate) use kv::KvStore;
pub(crate) use lease::LeaseStore;
pub(crate) use maintenance::MaintenanceStore;
use proto::etcdserverpb::{RequestHeader, ResponseHeader};
use tonic::Status;

pub(crate) use watch::WatchStore;

use crate::command::CommandMeta;
use crate::peer::PeerError;
use crate::peer::ResponseContext;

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

/// 请求错误面：PeerError 穷举映射 gRPC 状态（ADR-027 §2/§4）。
/// 生命周期 ServerError 不在请求路径出现。
pub(crate) fn peer_status(error: PeerError) -> Status {
    match error {
        PeerError::Unavailable => Status::unavailable(error.to_string()),
        // gRPC 明确允许状态变更操作已成功后返回 DeadlineExceeded；
        // 用它表达 admission 后超时/回执丢失的结果未知语义。
        PeerError::OutcomeUnknown => Status::deadline_exceeded(error.to_string()),
        PeerError::FutureRevision => Status::out_of_range(error.to_string()),
        PeerError::RegionMismatch | PeerError::InvariantViolation(_) => {
            Status::internal(error.to_string())
        }
    }
}

/// 响应头：身份四字段与 revision 同源（ADR-026 §4），context 只在 Peer 构造。
pub(crate) fn response_header(context: &ResponseContext, revision: i64) -> ResponseHeader {
    ResponseHeader {
        cluster_id: context.cluster_id,
        member_id: context.member_id,
        region_id: context.region_id,
        revision,
        raft_term: context.raft_term,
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

        // 内部不变量失败映射 Internal，不映射可重试的 Unavailable。
        let invariant = peer_status(PeerError::InvariantViolation("broken pairing"));
        assert_eq!(invariant.code(), Code::Internal);
        assert_eq!(
            invariant.message(),
            "peer invariant violation: broken pairing"
        );
    }
}
