use proto::etcdserverpb::{RequestHeader, ResponseHeader};
use tonic::Status;

use crate::command::CommandMeta;
use crate::peer::PeerError;
use crate::server::ServerError;

pub(crate) use kv::KvStore;
pub(crate) use lease::LeaseStore;
pub(crate) use maintenance::MaintenanceStore;
pub(crate) use watch::WatchStore;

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
        ServerError::PeerUnavailable(peer) => match peer {
            PeerError::Unavailable => Status::unavailable(peer.to_string()),
            PeerError::FutureRevision => Status::out_of_range(peer.to_string()),
            PeerError::RegionMismatch => Status::internal(peer.to_string()),
        },
        error => Status::internal(error.to_string()),
    }
}

pub(crate) fn response_header(revision: i64) -> ResponseHeader {
    ResponseHeader {
        cluster_id: 0,
        member_id: 0,
        revision,
        raft_term: 0,
        region_id: 0,
    }
}
