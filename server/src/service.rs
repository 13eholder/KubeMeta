pub(crate) use kv::KvStore;
pub(crate) use lease::LeaseStore;
pub(crate) use maintenance::MaintenanceStore;
use proto::etcdserverpb::{RequestHeader, ResponseHeader};
use tonic::Status;

pub(crate) use watch::WatchStore;

use crate::command::CommandMeta;
use crate::peer::PeerError;
use crate::peer::ResponseContext;
use crate::server::ServerError;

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

pub(crate) fn server_status(error: ServerError) -> Status {
    match error {
        ServerError::InvalidArgument(message) => Status::invalid_argument(message),
        ServerError::Peer(peer) => match peer {
            PeerError::Unavailable => Status::unavailable(peer.to_string()),
            // gRPC 明确允许状态变更操作已成功后返回 DeadlineExceeded；
            // 用它表达 admission 后超时/回执丢失的结果未知语义。
            PeerError::OutcomeUnknown => Status::deadline_exceeded(peer.to_string()),
            PeerError::FutureRevision => Status::out_of_range(peer.to_string()),
            PeerError::RegionMismatch => Status::internal(peer.to_string()),
        },
        error @ ServerError::Io { .. } | error @ ServerError::Internal { .. } => {
            Status::internal(error.to_string())
        }
        error @ ServerError::Network { .. } => Status::unavailable(error.to_string()),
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
    fn test_server_error_categories_map_to_grpc_status() {
        let invalid = server_status(ServerError::invalid_argument("invalid configuration"));
        assert_eq!(invalid.code(), Code::InvalidArgument);

        let rejected = server_status(ServerError::Peer(PeerError::Unavailable));
        assert_eq!(rejected.code(), Code::Unavailable);

        let unknown = server_status(ServerError::Peer(PeerError::OutcomeUnknown));
        assert_eq!(unknown.code(), Code::DeadlineExceeded);
        assert_eq!(unknown.message(), "raft proposal result is unknown");

        let internal = server_status(ServerError::internal(
            "initialize raft",
            std::io::Error::other("stopped"),
        ));
        assert_eq!(internal.code(), Code::Internal);
    }
}
