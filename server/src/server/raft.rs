use std::sync::{Arc, Mutex};

use kubemeta_proto::kubemeta as native;
use kubemeta_proto::kubemeta::raft_server::{Raft, RaftServer};
use tokio::net::TcpListener;
use tokio::sync::oneshot;
use tokio::task::JoinHandle;
use tonic::codegen::tokio_stream::StreamExt;
use tonic::transport::Server as TonicServer;
use tonic::transport::server::TcpIncoming;
use tonic::{Request, Response, Status};

use super::io::{CloseConnections, ConnectionIo, ConnectionSet};
use crate::node::NodeStorage;
use crate::raft::wire;

pub(crate) struct RaftService {
    node: Arc<NodeStorage>,
}

impl RaftService {
    pub(crate) fn new(node: Arc<NodeStorage>) -> Self {
        Self { node }
    }

    fn route(&self, envelope: &Option<native::RaftEnvelope>) -> Result<(u64, u64, u64), Status> {
        let Some(envelope) = envelope else {
            return Err(Status::invalid_argument("raft request carries no envelope"));
        };
        if envelope.cluster_id != self.node.store_meta().cluster_id {
            return Err(Status::invalid_argument(format!(
                "raft envelope cluster {} does not match the local cluster {}",
                envelope.cluster_id,
                self.node.store_meta().cluster_id
            )));
        }
        if self.node.replication_peer(envelope.region_id).is_none() {
            return Err(Status::unavailable(format!(
                "region {} is not served by this node",
                envelope.region_id
            )));
        }
        let region = self
            .node
            .store_meta()
            .regions()
            .get(&envelope.region_id)
            .expect("registered raft instances must have a described region");
        if envelope.to_peer_id != region.peer_id {
            return Err(Status::invalid_argument(format!(
                "raft envelope addresses peer {}, but region {} is served by peer {}",
                envelope.to_peer_id, envelope.region_id, region.peer_id
            )));
        }
        Ok((envelope.region_id, region.peer_id, envelope.from_peer_id))
    }
}

fn wire_status(error: wire::WireError) -> Status {
    Status::invalid_argument(error.to_string())
}

#[tonic::async_trait]
impl Raft for RaftService {
    async fn vote(
        &self,
        request: Request<native::RaftVoteRequest>,
    ) -> Result<Response<native::RaftVoteResponse>, Status> {
        let request = request.into_inner();
        let (region_id, local_peer_id, from_peer_id) = self.route(&request.envelope)?;
        let rpc = wire::decode_vote_request(&request.payload).map_err(wire_status)?;
        let result = self
            .node
            .vote(region_id, rpc)
            .await
            .map_err(|error| error.into_fatal().unwrap());
        let payload = wire::encode_vote_response(&result).map_err(wire_status)?;
        Ok(Response::new(native::RaftVoteResponse {
            envelope: Some(native::RaftEnvelope {
                cluster_id: self.node.store_meta().cluster_id,
                region_id,
                from_peer_id: local_peer_id,
                to_peer_id: from_peer_id,
            }),
            payload,
        }))
    }

    async fn append_entries(
        &self,
        request: Request<native::RaftAppendEntriesRequest>,
    ) -> Result<Response<native::RaftAppendEntriesResponse>, Status> {
        let request = request.into_inner();
        let (region_id, local_peer_id, from_peer_id) = self.route(&request.envelope)?;
        let rpc = wire::decode_append_entries_request(&request.payload).map_err(wire_status)?;
        let result = self
            .node
            .append_entries(region_id, rpc)
            .await
            .map_err(|error| error.into_fatal().unwrap());
        let payload = wire::encode_append_entries_response(&result).map_err(wire_status)?;
        Ok(Response::new(native::RaftAppendEntriesResponse {
            envelope: Some(native::RaftEnvelope {
                cluster_id: self.node.store_meta().cluster_id,
                region_id,
                from_peer_id: local_peer_id,
                to_peer_id: from_peer_id,
            }),
            payload,
        }))
    }

    async fn install_snapshot(
        &self,
        request: Request<native::RaftInstallSnapshotRequest>,
    ) -> Result<Response<native::RaftInstallSnapshotResponse>, Status> {
        let request = request.into_inner();
        let (region_id, local_peer_id, from_peer_id) = self.route(&request.envelope)?;
        let rpc = wire::decode_install_snapshot_request(&request.payload).map_err(wire_status)?;
        let result = self.node.install_snapshot(region_id, rpc).await;
        let payload = wire::encode_install_snapshot_response(&result).map_err(wire_status)?;
        Ok(Response::new(native::RaftInstallSnapshotResponse {
            envelope: Some(native::RaftEnvelope {
                cluster_id: self.node.store_meta().cluster_id,
                region_id,
                from_peer_id: local_peer_id,
                to_peer_id: from_peer_id,
            }),
            payload,
        }))
    }
}

pub(crate) struct PeerServer {
    shutdown: Option<oneshot::Sender<()>>,
    task: JoinHandle<Result<(), tonic::transport::Error>>,
    connections: Arc<Mutex<ConnectionSet>>,
}

impl PeerServer {
    pub(crate) fn serve(listener: TcpListener, node: Arc<NodeStorage>) -> Self {
        let (shutdown, signal) = oneshot::channel::<()>();
        let service = RaftServer::new(RaftService::new(node));
        let connections = Arc::new(Mutex::new(ConnectionSet::default()));
        let incoming_connections = connections.clone();
        let incoming = TcpIncoming::from(listener).map(move |result| {
            result.map(|stream| ConnectionIo::new(stream, incoming_connections.clone()))
        });
        let close = CloseConnections::new(connections.clone());
        let close_on_shutdown = CloseConnections::new(connections.clone());
        let task = tokio::spawn(async move {
            let result = TonicServer::builder()
                .add_service(service)
                .serve_with_incoming_shutdown(incoming, async move {
                    let _ = signal.await;
                    drop(close_on_shutdown);
                })
                .await;
            drop(close);
            result
        });
        Self {
            shutdown: Some(shutdown),
            task,
            connections,
        }
    }

    pub(crate) fn into_parts(
        self,
    ) -> (
        Option<oneshot::Sender<()>>,
        JoinHandle<Result<(), tonic::transport::Error>>,
    ) {
        drop(self.connections);
        (self.shutdown, self.task)
    }
}

#[cfg(test)]
#[path = "../../tests/unit/server/raft.rs"]
mod tests;
