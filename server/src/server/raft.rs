use std::collections::BTreeMap;
use std::future::Future;
use std::io;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};

use bytes::Bytes;
use kubemeta_proto::kubemeta as native;
use kubemeta_proto::kubemeta::raft_server::{Raft, RaftServer};
use openraft::error::{InstallSnapshotError, RaftError};
use openraft::raft::{
    AppendEntriesRequest, InstallSnapshotRequest, InstallSnapshotResponse, VoteRequest,
};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::oneshot;
use tokio::task::JoinHandle;
use tonic::codegen::tokio_stream::StreamExt;
use tonic::transport::Server as TonicServer;
use tonic::transport::server::{Connected, TcpConnectInfo, TcpIncoming};
use tonic::{Request, Response, Status};

use crate::node::NodeStorage;
use crate::raft::{MAX_MESSAGE_BYTES, RaftGroup, TypeConfig};

pub(crate) struct RaftService {
    node: Arc<NodeStorage>,
}

impl RaftService {
    pub(crate) fn new(node: Arc<NodeStorage>) -> Self {
        Self { node }
    }

    fn route(
        &self,
        envelope: &Option<native::RaftEnvelope>,
    ) -> Result<(u64, u64, u64, RaftGroup), Status> {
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
        let Some(group) = self.node.raft_group(envelope.region_id) else {
            return Err(Status::unavailable(format!(
                "region {} is not served by this node",
                envelope.region_id
            )));
        };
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
        Ok((
            envelope.region_id,
            region.peer_id,
            envelope.from_peer_id,
            group,
        ))
    }
}

fn encode<T: serde::Serialize>(value: &T) -> Result<Bytes, Status> {
    bincode::serde::encode_to_vec(value, bincode::config::standard())
        .map(Bytes::from)
        .map_err(|error| Status::invalid_argument(format!("bincode encode failed: {error}")))
}

fn decode<T: serde::de::DeserializeOwned>(payload: &[u8]) -> Result<T, Status> {
    bincode::serde::decode_from_slice(payload, bincode::config::standard())
        .map(|(value, _)| value)
        .map_err(|error| Status::invalid_argument(format!("bincode decode failed: {error}")))
}

#[tonic::async_trait]
impl Raft for RaftService {
    async fn vote(
        &self,
        request: Request<native::RaftVoteRequest>,
    ) -> Result<Response<native::RaftVoteResponse>, Status> {
        let request = request.into_inner();
        let (region_id, local_peer_id, from_peer_id, group) = self.route(&request.envelope)?;
        let rpc: VoteRequest<u64> = decode(&request.payload)?;
        let result = group
            .raft()
            .vote(rpc)
            .await
            .map_err(|error| error.into_fatal().unwrap());
        let payload = encode(&result)?;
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
        let (region_id, local_peer_id, from_peer_id, group) = self.route(&request.envelope)?;
        let rpc: AppendEntriesRequest<TypeConfig> = decode(&request.payload)?;
        let result = group
            .raft()
            .append_entries(rpc)
            .await
            .map_err(|error| error.into_fatal().unwrap());
        let payload = encode(&result)?;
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
        let (region_id, local_peer_id, from_peer_id, group) = self.route(&request.envelope)?;
        let rpc: InstallSnapshotRequest<TypeConfig> = decode(&request.payload)?;
        let result: Result<InstallSnapshotResponse<u64>, RaftError<u64, InstallSnapshotError>> =
            group.raft().install_snapshot(rpc).await;
        let payload = encode(&result)?;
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

#[derive(Default)]
struct PeerConnections {
    next_id: u64,
    closing: bool,
    senders: BTreeMap<u64, oneshot::Sender<()>>,
}

struct CloseConnections(Arc<Mutex<PeerConnections>>);

impl Drop for CloseConnections {
    fn drop(&mut self) {
        let mut connections = self.0.lock().unwrap();
        connections.closing = true;
        connections.senders.clear();
    }
}

struct PeerIo {
    stream: Option<TcpStream>,
    info: TcpConnectInfo,
    cancelled: oneshot::Receiver<()>,
    connections: Arc<Mutex<PeerConnections>>,
    id: u64,
}

impl PeerIo {
    fn new(stream: TcpStream, connections: Arc<Mutex<PeerConnections>>) -> Self {
        let info = stream.connect_info();
        let (cancel, cancelled) = oneshot::channel();
        let id = {
            let mut state = connections.lock().unwrap();
            let id = state.next_id;
            state.next_id = id
                .checked_add(1)
                .expect("peer connection identity exhausted");
            if !state.closing {
                state.senders.insert(id, cancel);
            }
            id
        };
        Self {
            stream: Some(stream),
            info,
            cancelled,
            connections,
            id,
        }
    }

    fn poll_closed(&mut self, cx: &mut Context<'_>) -> bool {
        if self.stream.is_some() && Pin::new(&mut self.cancelled).poll(cx).is_ready() {
            self.stream.take();
        }
        self.stream.is_none()
    }
}

impl Drop for PeerIo {
    fn drop(&mut self) {
        self.connections.lock().unwrap().senders.remove(&self.id);
    }
}

impl Connected for PeerIo {
    type ConnectInfo = TcpConnectInfo;

    fn connect_info(&self) -> Self::ConnectInfo {
        self.info.clone()
    }
}

impl AsyncRead for PeerIo {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        if self.poll_closed(cx) {
            return Poll::Ready(Ok(()));
        }
        Pin::new(self.stream.as_mut().unwrap()).poll_read(cx, buf)
    }
}

impl AsyncWrite for PeerIo {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        if self.poll_closed(cx) {
            return Poll::Ready(Err(io::ErrorKind::BrokenPipe.into()));
        }
        Pin::new(self.stream.as_mut().unwrap()).poll_write(cx, buf)
    }

    fn poll_write_vectored(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[io::IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        if self.poll_closed(cx) {
            return Poll::Ready(Err(io::ErrorKind::BrokenPipe.into()));
        }
        Pin::new(self.stream.as_mut().unwrap()).poll_write_vectored(cx, bufs)
    }

    fn is_write_vectored(&self) -> bool {
        self.stream
            .as_ref()
            .is_some_and(AsyncWrite::is_write_vectored)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        if self.poll_closed(cx) {
            return Poll::Ready(Err(io::ErrorKind::BrokenPipe.into()));
        }
        Pin::new(self.stream.as_mut().unwrap()).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        if self.poll_closed(cx) {
            return Poll::Ready(Ok(()));
        }
        Pin::new(self.stream.as_mut().unwrap()).poll_shutdown(cx)
    }
}

pub(crate) struct PeerServer {
    shutdown: Option<oneshot::Sender<()>>,
    task: JoinHandle<Result<(), tonic::transport::Error>>,
    connections: Arc<Mutex<PeerConnections>>,
}

impl PeerServer {
    pub(crate) fn serve(listener: TcpListener, node: Arc<NodeStorage>) -> Self {
        let (shutdown, signal) = oneshot::channel::<()>();
        let service = RaftServer::new(RaftService::new(node))
            .max_decoding_message_size(MAX_MESSAGE_BYTES)
            .max_encoding_message_size(MAX_MESSAGE_BYTES);
        let connections = Arc::new(Mutex::new(PeerConnections::default()));
        let incoming_connections = connections.clone();
        let incoming = TcpIncoming::from(listener).map(move |result| {
            result.map(|stream| PeerIo::new(stream, incoming_connections.clone()))
        });
        let close = CloseConnections(connections.clone());
        let task = tokio::spawn(async move {
            let close_on_shutdown = CloseConnections(close.0.clone());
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
