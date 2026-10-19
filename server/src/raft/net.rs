use std::future::Future;
use std::time::Duration;

use kubemeta_proto::kubemeta as native;
use kubemeta_proto::kubemeta::raft_client::RaftClient;
use openraft::error::{
    Fatal, InstallSnapshotError, NetworkError, PayloadTooLarge, RPCError, RaftError, RemoteError,
    Timeout, Unreachable,
};
use openraft::network::{RPCOption, RPCTypes, RaftNetwork, RaftNetworkFactory};
use openraft::raft::{
    AppendEntriesRequest, AppendEntriesResponse, InstallSnapshotRequest, InstallSnapshotResponse,
    VoteRequest, VoteResponse,
};
use prost::Message as _;
use tonic::transport::{Channel, Endpoint};

use super::{PeerNode, TypeConfig};

pub(crate) const MAX_MESSAGE_BYTES: usize = 16 * 1024 * 1024;

pub(crate) struct NetworkFactory {
    cluster_id: u64,
    region_id: u64,
    self_peer_id: u64,
}

impl NetworkFactory {
    pub(crate) fn new(cluster_id: u64, region_id: u64, self_peer_id: u64) -> Self {
        Self {
            cluster_id,
            region_id,
            self_peer_id,
        }
    }
}

impl RaftNetworkFactory<TypeConfig> for NetworkFactory {
    type Network = Network;

    async fn new_client(&mut self, target: u64, node: &PeerNode) -> Self::Network {
        Network::new(
            self.cluster_id,
            self.region_id,
            self.self_peer_id,
            target,
            node,
        )
    }
}

pub(crate) struct Network {
    cluster_id: u64,
    region_id: u64,
    self_peer_id: u64,
    target: u64,
    target_node: PeerNode,
    client: Result<RaftClient<Channel>, tonic::transport::Error>,
}

impl Network {
    fn new(
        cluster_id: u64,
        region_id: u64,
        self_peer_id: u64,
        target: u64,
        node: &PeerNode,
    ) -> Self {
        let client =
            Endpoint::from_shared(format!("http://{}", node.peer_address)).map(|endpoint| {
                RaftClient::new(endpoint.connect_lazy())
                    .max_decoding_message_size(MAX_MESSAGE_BYTES)
                    .max_encoding_message_size(MAX_MESSAGE_BYTES)
            });
        Self {
            cluster_id,
            region_id,
            self_peer_id,
            target,
            target_node: node.clone(),
            client,
        }
    }

    fn envelope(&self) -> native::RaftEnvelope {
        native::RaftEnvelope {
            cluster_id: self.cluster_id,
            region_id: self.region_id,
            from_peer_id: self.self_peer_id,
            to_peer_id: self.target,
        }
    }

    async fn dispatch<F, Fut, Response>(
        &self,
        action: RPCTypes,
        hard_ttl: Duration,
        invoke: F,
    ) -> Result<Response, TransportFailure>
    where
        F: FnOnce(RaftClient<Channel>) -> Fut,
        Fut: Future<Output = Result<tonic::Response<Response>, tonic::Status>>,
    {
        let client = match &self.client {
            Ok(client) => client.clone(),
            Err(source) => {
                return Err(TransportFailure::Network {
                    message: format!("invalid peer address for node {}: {source}", self.target),
                });
            }
        };
        match tokio::time::timeout(hard_ttl, invoke(client)).await {
            Ok(Ok(response)) => Ok(response.into_inner()),
            Ok(Err(status)) => Err(classify_status(action, hard_ttl, status)),
            Err(_) => Err(TransportFailure::Timeout { action, hard_ttl }),
        }
    }

    fn check_response_envelope(
        &self,
        envelope: &Option<native::RaftEnvelope>,
    ) -> Result<(), TransportFailure> {
        let mismatch = |field: &str| TransportFailure::Network {
            message: format!(
                "raft response envelope {field} does not match the local peer {}->{}",
                self.cluster_id, self.region_id
            ),
        };
        let Some(envelope) = envelope else {
            return Err(mismatch("is missing"));
        };
        if envelope.cluster_id != self.cluster_id {
            return Err(mismatch("cluster_id"));
        }
        if envelope.region_id != self.region_id {
            return Err(mismatch("region_id"));
        }
        if envelope.to_peer_id != self.self_peer_id {
            return Err(mismatch("to_peer_id"));
        }
        if envelope.from_peer_id != self.target {
            return Err(mismatch("from_peer_id"));
        }
        Ok(())
    }

    fn transport_rpc_error(
        &self,
        failure: TransportFailure,
    ) -> RPCError<u64, PeerNode, RaftError<u64>> {
        failure.into_rpc_error(self.self_peer_id, self.target)
    }
}
#[derive(Debug)]
enum TransportFailure {
    Timeout {
        action: RPCTypes,
        hard_ttl: Duration,
    },
    Unreachable {
        message: String,
    },
    Network {
        message: String,
    },
}

impl TransportFailure {
    fn into_rpc_error<E>(self, self_peer_id: u64, target: u64) -> RPCError<u64, PeerNode, E>
    where
        E: std::error::Error + 'static,
    {
        match self {
            TransportFailure::Timeout { action, hard_ttl } => RPCError::Timeout(Timeout {
                action,
                id: self_peer_id,
                target,
                timeout: hard_ttl,
            }),
            TransportFailure::Unreachable { message } => {
                RPCError::Unreachable(Unreachable::new(&std::io::Error::other(message)))
            }
            TransportFailure::Network { message } => {
                RPCError::Network(NetworkError::new(&std::io::Error::other(message)))
            }
        }
    }
}

fn classify_status(
    action: RPCTypes,
    hard_ttl: Duration,
    status: tonic::Status,
) -> TransportFailure {
    match status.code() {
        tonic::Code::Unavailable => TransportFailure::Unreachable {
            message: status.message().to_owned(),
        },
        tonic::Code::DeadlineExceeded => TransportFailure::Timeout { action, hard_ttl },
        _ => TransportFailure::Network {
            message: status.to_string(),
        },
    }
}

fn append_payload_hint(request: &native::RaftAppendEntriesRequest, entries: usize) -> Option<u64> {
    if request.encoded_len() <= MAX_MESSAGE_BYTES {
        return None;
    }
    Some((entries / 2).max(1) as u64)
}

fn encode_payload<T: serde::Serialize>(value: &T) -> Result<bytes::Bytes, TransportFailure> {
    bincode::serde::encode_to_vec(value, bincode::config::standard())
        .map(bytes::Bytes::from)
        .map_err(|error| TransportFailure::Network {
            message: format!("bincode encode failed: {error}"),
        })
}

fn decode_payload<T: serde::de::DeserializeOwned>(payload: &[u8]) -> Result<T, TransportFailure> {
    bincode::serde::decode_from_slice(payload, bincode::config::standard())
        .map(|(value, _)| value)
        .map_err(|error| TransportFailure::Network {
            message: format!("bincode decode failed: {error}"),
        })
}

impl RaftNetwork<TypeConfig> for Network {
    async fn append_entries(
        &mut self,
        rpc: AppendEntriesRequest<TypeConfig>,
        option: RPCOption,
    ) -> Result<AppendEntriesResponse<u64>, RPCError<u64, PeerNode, RaftError<u64>>> {
        let hard_ttl = option.hard_ttl();
        let payload = encode_payload(&rpc).map_err(|failure| self.transport_rpc_error(failure))?;
        let request = native::RaftAppendEntriesRequest {
            envelope: Some(self.envelope()),
            payload,
        };
        if let Some(hint) = append_payload_hint(&request, rpc.entries.len()) {
            return Err(RPCError::PayloadTooLarge(
                PayloadTooLarge::new_entries_hint(hint),
            ));
        }
        let response = self
            .dispatch(RPCTypes::AppendEntries, hard_ttl, |mut client| async move {
                client.append_entries(request).await
            })
            .await
            .map_err(|failure| self.transport_rpc_error(failure))?;
        self.check_response_envelope(&response.envelope)
            .map_err(|failure| self.transport_rpc_error(failure))?;
        let decoded: Result<AppendEntriesResponse<u64>, Fatal<u64>> =
            decode_payload(&response.payload)
                .map_err(|failure| self.transport_rpc_error(failure))?;
        decoded.map_err(|fatal| {
            RPCError::RemoteError(RemoteError::new_with_node(
                self.target,
                self.target_node.clone(),
                RaftError::Fatal(fatal),
            ))
        })
    }

    async fn vote(
        &mut self,
        rpc: VoteRequest<u64>,
        option: RPCOption,
    ) -> Result<VoteResponse<u64>, RPCError<u64, PeerNode, RaftError<u64>>> {
        let hard_ttl = option.hard_ttl();
        let payload = encode_payload(&rpc).map_err(|failure| self.transport_rpc_error(failure))?;
        let request = native::RaftVoteRequest {
            envelope: Some(self.envelope()),
            payload,
        };
        let response = self
            .dispatch(RPCTypes::Vote, hard_ttl, |mut client| async move {
                client.vote(request).await
            })
            .await
            .map_err(|failure| self.transport_rpc_error(failure))?;
        self.check_response_envelope(&response.envelope)
            .map_err(|failure| self.transport_rpc_error(failure))?;
        let decoded: Result<VoteResponse<u64>, Fatal<u64>> = decode_payload(&response.payload)
            .map_err(|failure| self.transport_rpc_error(failure))?;
        decoded.map_err(|fatal| {
            RPCError::RemoteError(RemoteError::new_with_node(
                self.target,
                self.target_node.clone(),
                RaftError::Fatal(fatal),
            ))
        })
    }

    async fn install_snapshot(
        &mut self,
        rpc: InstallSnapshotRequest<TypeConfig>,
        option: RPCOption,
    ) -> Result<
        InstallSnapshotResponse<u64>,
        RPCError<u64, PeerNode, RaftError<u64, InstallSnapshotError>>,
    > {
        let hard_ttl = option.hard_ttl();
        let payload = encode_payload(&rpc)
            .map_err(|failure| failure.into_rpc_error(self.self_peer_id, self.target))?;
        let request = native::RaftInstallSnapshotRequest {
            envelope: Some(self.envelope()),
            payload,
        };
        let response = self
            .dispatch(
                RPCTypes::InstallSnapshot,
                hard_ttl,
                |mut client| async move { client.install_snapshot(request).await },
            )
            .await
            .map_err(|failure| failure.into_rpc_error(self.self_peer_id, self.target))?;
        self.check_response_envelope(&response.envelope)
            .map_err(|failure| failure.into_rpc_error(self.self_peer_id, self.target))?;
        let decoded: Result<InstallSnapshotResponse<u64>, RaftError<u64, InstallSnapshotError>> =
            decode_payload(&response.payload)
                .map_err(|failure| failure.into_rpc_error(self.self_peer_id, self.target))?;
        decoded.map_err(|source| {
            RPCError::RemoteError(RemoteError::new_with_node(
                self.target,
                self.target_node.clone(),
                source,
            ))
        })
    }
}

#[cfg(test)]
#[path = "../../tests/unit/raft/net.rs"]
mod tests;
