use std::collections::BTreeMap;
use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use kubemeta_proto::kubemeta as native;
use kubemeta_proto::kubemeta::raft_client::RaftClient;
use openraft::RPCTypes;
use openraft::error::{
    InstallSnapshotError, NetworkError, RPCError, RaftError, RemoteError, Timeout, Unreachable,
};
use openraft::network::{RPCOption, RaftNetwork, RaftNetworkFactory};
use openraft::raft::{
    AppendEntriesRequest, AppendEntriesResponse, InstallSnapshotRequest, InstallSnapshotResponse,
    VoteRequest, VoteResponse,
};
use tokio::sync::RwLock;
use tokio::time::{Instant, timeout_at};
use tonic::transport::{Channel, Endpoint};

use super::{TypeConfig, wire};
use crate::command::Peer;
use crate::scheduler::Client as SchedulerClient;

#[derive(Clone)]
pub(crate) struct AddressBook {
    scheduler: SchedulerClient,
    cache: Arc<RwLock<BTreeMap<u64, (String, Channel)>>>,
}

impl AddressBook {
    pub(crate) fn new(scheduler: SchedulerClient) -> Self {
        Self {
            scheduler,
            cache: Arc::new(RwLock::new(BTreeMap::new())),
        }
    }

    async fn resolve(
        &self,
        store_id: u64,
        deadline: Instant,
    ) -> Result<(String, Channel), TransportFailure> {
        if let Some(entry) = self.cache.read().await.get(&store_id) {
            return Ok(entry.clone());
        }
        let mut client = self.scheduler.clone();
        let store = match timeout_at(deadline, client.get_store(store_id)).await {
            Ok(Ok(store)) => store,
            Ok(Err(source)) => {
                if source.is_store_not_found() {
                    return Err(TransportFailure::Unreachable {
                        message: source.to_string(),
                    });
                }
                return Err(TransportFailure::Network {
                    message: source.to_string(),
                });
            }
            Err(_) => {
                return Err(TransportFailure::Unreachable {
                    message: format!("store {store_id} address lookup timed out"),
                });
            }
        };
        let address = store.peer_address;
        let endpoint = Endpoint::from_shared(format!("http://{address}")).map_err(|source| {
            TransportFailure::Network {
                message: source.to_string(),
            }
        })?;
        let channel = endpoint.connect_lazy();
        let mut cache = self.cache.write().await;
        if let Some(existing) = cache.get(&store_id)
            && existing.0 == address
        {
            return Ok(existing.clone());
        }
        cache.insert(store_id, (address.clone(), channel.clone()));
        Ok((address, channel))
    }

    async fn invalidate(&self, store_id: u64, failed_address: &str) {
        let mut cache = self.cache.write().await;
        if let Some((cached_address, _)) = cache.get(&store_id)
            && cached_address == failed_address
        {
            cache.remove(&store_id);
        }
    }
}

pub(crate) struct NetworkFactory {
    cluster_id: u64,
    region_id: u64,
    self_peer_id: u64,
    addresses: AddressBook,
}

impl NetworkFactory {
    pub(crate) fn new(
        cluster_id: u64,
        region_id: u64,
        self_peer_id: u64,
        addresses: AddressBook,
    ) -> Self {
        Self {
            cluster_id,
            region_id,
            self_peer_id,
            addresses,
        }
    }
}

impl RaftNetworkFactory<TypeConfig> for NetworkFactory {
    type Network = Network;

    async fn new_client(&mut self, target: u64, node: &Peer) -> Self::Network {
        assert_eq!(
            target, node.peer_id,
            "raft target must match its peer identity"
        );
        assert!(
            node.store_id != 0 && node.store_id != u64::MAX,
            "raft target requires a store identity"
        );
        Network {
            cluster_id: self.cluster_id,
            region_id: self.region_id,
            self_peer_id: self.self_peer_id,
            target,
            target_node: *node,
            addresses: self.addresses.clone(),
        }
    }
}

pub(crate) struct Network {
    cluster_id: u64,
    region_id: u64,
    self_peer_id: u64,
    target: u64,
    target_node: Peer,
    addresses: AddressBook,
}

impl Network {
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
        deadline: Instant,
        hard_ttl: Duration,
        invoke: F,
    ) -> Result<Response, TransportFailure>
    where
        F: FnOnce(RaftClient<Channel>) -> Fut,
        Fut: Future<Output = Result<tonic::Response<Response>, tonic::Status>>,
    {
        if Instant::now() >= deadline {
            return Err(TransportFailure::Timeout { action, hard_ttl });
        }
        let (address, channel) = self
            .addresses
            .resolve(self.target_node.store_id, deadline)
            .await?;
        let client = RaftClient::new(channel);
        match timeout_at(deadline, invoke(client)).await {
            Ok(Ok(response)) => Ok(response.into_inner()),
            Ok(Err(status)) => {
                let failure = classify_status(action, hard_ttl, status);
                if matches!(
                    failure,
                    TransportFailure::Unreachable { .. } | TransportFailure::Timeout { .. }
                ) {
                    self.addresses
                        .invalidate(self.target_node.store_id, &address)
                        .await;
                }
                Err(failure)
            }
            Err(_) => {
                self.addresses
                    .invalidate(self.target_node.store_id, &address)
                    .await;
                Err(TransportFailure::Timeout { action, hard_ttl })
            }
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

    fn transport_rpc_error<E>(&self, failure: TransportFailure) -> RPCError<u64, Peer, E>
    where
        E: std::error::Error + 'static,
    {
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
    fn into_rpc_error<E>(self, self_peer_id: u64, target: u64) -> RPCError<u64, Peer, E>
    where
        E: std::error::Error + 'static,
    {
        match self {
            Self::Timeout { action, hard_ttl } => RPCError::Timeout(Timeout {
                action,
                id: self_peer_id,
                target,
                timeout: hard_ttl,
            }),
            Self::Unreachable { message } => {
                RPCError::Unreachable(Unreachable::new(&std::io::Error::other(message)))
            }
            Self::Network { message } => {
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

fn wire_transport_error(error: wire::WireError) -> TransportFailure {
    TransportFailure::Network {
        message: error.to_string(),
    }
}

impl RaftNetwork<TypeConfig> for Network {
    async fn append_entries(
        &mut self,
        rpc: AppendEntriesRequest<TypeConfig>,
        option: RPCOption,
    ) -> Result<AppendEntriesResponse<u64>, RPCError<u64, Peer, RaftError<u64>>> {
        let hard_ttl = option.hard_ttl();
        let deadline = Instant::now() + hard_ttl;
        let payload = wire::encode_append_entries_request(&rpc)
            .map_err(wire_transport_error)
            .map_err(|failure| self.transport_rpc_error(failure))?;
        let request = native::RaftAppendEntriesRequest {
            envelope: Some(self.envelope()),
            payload,
        };
        let response = self
            .dispatch(
                RPCTypes::AppendEntries,
                deadline,
                hard_ttl,
                |mut client| async move { client.append_entries(request).await },
            )
            .await
            .map_err(|failure| self.transport_rpc_error(failure))?;
        self.check_response_envelope(&response.envelope)
            .map_err(|failure| self.transport_rpc_error(failure))?;
        let decoded = wire::decode_append_entries_response(&response.payload)
            .map_err(wire_transport_error)
            .map_err(|failure| self.transport_rpc_error(failure))?;
        decoded.map_err(|fatal| {
            RPCError::RemoteError(RemoteError::new_with_node(
                self.target,
                self.target_node,
                RaftError::Fatal(fatal),
            ))
        })
    }

    async fn vote(
        &mut self,
        rpc: VoteRequest<u64>,
        option: RPCOption,
    ) -> Result<VoteResponse<u64>, RPCError<u64, Peer, RaftError<u64>>> {
        let hard_ttl = option.hard_ttl();
        let deadline = Instant::now() + hard_ttl;
        let payload = wire::encode_vote_request(&rpc)
            .map_err(wire_transport_error)
            .map_err(|failure| self.transport_rpc_error(failure))?;
        let request = native::RaftVoteRequest {
            envelope: Some(self.envelope()),
            payload,
        };
        let response = self
            .dispatch(
                RPCTypes::Vote,
                deadline,
                hard_ttl,
                |mut client| async move { client.vote(request).await },
            )
            .await
            .map_err(|failure| self.transport_rpc_error(failure))?;
        self.check_response_envelope(&response.envelope)
            .map_err(|failure| self.transport_rpc_error(failure))?;
        let decoded = wire::decode_vote_response(&response.payload)
            .map_err(wire_transport_error)
            .map_err(|failure| self.transport_rpc_error(failure))?;
        decoded.map_err(|fatal| {
            RPCError::RemoteError(RemoteError::new_with_node(
                self.target,
                self.target_node,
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
        RPCError<u64, Peer, RaftError<u64, InstallSnapshotError>>,
    > {
        let hard_ttl = option.hard_ttl();
        let deadline = Instant::now() + hard_ttl;
        let payload = wire::encode_install_snapshot_request(&rpc)
            .map_err(wire_transport_error)
            .map_err(|failure| self.transport_rpc_error(failure))?;
        let request = native::RaftInstallSnapshotRequest {
            envelope: Some(self.envelope()),
            payload,
        };
        let response = self
            .dispatch(
                RPCTypes::InstallSnapshot,
                deadline,
                hard_ttl,
                |mut client| async move { client.install_snapshot(request).await },
            )
            .await
            .map_err(|failure| self.transport_rpc_error(failure))?;
        self.check_response_envelope(&response.envelope)
            .map_err(|failure| self.transport_rpc_error(failure))?;
        let decoded = wire::decode_install_snapshot_response(&response.payload)
            .map_err(wire_transport_error)
            .map_err(|failure| self.transport_rpc_error(failure))?;
        decoded.map_err(|source| {
            RPCError::RemoteError(RemoteError::new_with_node(
                self.target,
                self.target_node,
                source,
            ))
        })
    }
}

#[cfg(test)]
#[path = "../../tests/unit/raft/net.rs"]
mod tests;
