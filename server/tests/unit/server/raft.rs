use std::collections::{BTreeMap, BTreeSet};
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::time::Duration;

use bytes::Bytes;
use openraft::error::RPCError;
use openraft::network::{RPCOption, RaftNetwork, RaftNetworkFactory};
use openraft::raft::{AppendEntriesRequest, AppendEntriesResponse, InstallSnapshotRequest};
use openraft::{CommittedLeaderId, LogId, Membership, SnapshotMeta, StoredMembership, Vote};
use tokio::io::AsyncReadExt;
use tokio::net::{TcpSocket, TcpStream};
use tokio::time::Instant;

use super::*;
use crate::config::ClusterConfig;
use crate::node::test_support::{configs, unique_dir};
use crate::node::{GlobalCtx, NodeStorage, RegionMeta, StoreMeta};
use crate::raft::{NetworkFactory, PeerNode, SharedStorage};

const CLUSTER: u64 = 5;
const RPC_TTL: Duration = Duration::from_secs(5);

#[path = "snapshot_replication.rs"]
mod snapshot_replication;

struct Inbound {
    peer_server: PeerServer,
    address: SocketAddr,
    node: Arc<NodeStorage>,
    tso: crate::node::test_support::TsoFixture,
}

impl Inbound {
    async fn close(self) {
        self.node
            .raft_group(1)
            .unwrap()
            .raft()
            .shutdown()
            .await
            .unwrap();
        let (shutdown, task) = self.peer_server.into_parts();
        drop(shutdown);
        task.await.unwrap().unwrap();
        self.tso.close().await;
    }
}

async fn inbound() -> Inbound {
    inbound_node(true).await
}

async fn inbound_node(initialize: bool) -> Inbound {
    let socket = TcpSocket::new_v4().unwrap();
    socket
        .bind(SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0))
        .unwrap();
    let address = socket.local_addr().unwrap();
    let peer_url = format!("http://{address}");

    let config = configs();
    let mut store_meta = StoreMeta::new(CLUSTER, 1);
    store_meta.add_region(
        1,
        RegionMeta::with_peers(
            Bytes::from_static(b"/registry/"),
            Bytes::from_static(b"/registry0"),
            1,
            BTreeMap::from([
                (
                    1,
                    PeerNode {
                        store_id: 1,
                        peer_url: peer_url.clone(),
                    },
                ),
                (
                    2,
                    PeerNode {
                        store_id: 2,
                        peer_url: String::from("http://127.0.0.1:1"),
                    },
                ),
            ]),
        ),
    );
    let ctx = Arc::new(GlobalCtx { config, store_meta });
    let storage = SharedStorage::open(&unique_dir("inbound-raft")).unwrap();
    let tso = crate::node::test_support::tso_fixture(CLUSTER).await;
    let node = Arc::new(NodeStorage::new(Arc::clone(&ctx), storage, tso.client()));
    let listener = socket.listen(crate::server::LISTEN_BACKLOG).unwrap();
    let peer_server = PeerServer::serve(listener, Arc::clone(&node));
    let _peer = node.create_peer(1).await.unwrap();
    if initialize {
        crate::raft::start_bootstrap(
            &node.raft_group(1).unwrap(),
            1,
            &BTreeMap::from([(1, node.store_meta().regions()[&1].peers[&1].clone())]),
            Instant::now() + RPC_TTL,
        )
        .await
        .unwrap();
    }
    Inbound {
        peer_server,
        address,
        node,
        tso,
    }
}

type Outbound = <NetworkFactory as RaftNetworkFactory<TypeConfig>>::Network;

async fn outbound(cluster_id: u64, self_peer_id: u64, target: u64, peer_url: &str) -> Outbound {
    let mut factory = NetworkFactory::new(cluster_id, 1, self_peer_id);
    factory
        .new_client(
            target,
            &PeerNode {
                store_id: target,
                peer_url: peer_url.to_owned(),
            },
        )
        .await
}

#[tokio::test]
async fn test_inbound_append_entries_dispatch() {
    let inbound = inbound().await;
    let mut network = outbound(CLUSTER, 2, 1, &format!("http://{}", inbound.address)).await;
    let response = network
        .append_entries(
            AppendEntriesRequest {
                vote: Vote::new_committed(9, 2),
                prev_log_id: None,
                entries: vec![],
                leader_commit: None,
            },
            RPCOption::new(RPC_TTL),
        )
        .await
        .unwrap();
    assert!(matches!(response, AppendEntriesResponse::Success));
    inbound
        .node
        .raft_group(1)
        .unwrap()
        .raft()
        .wait(Some(RPC_TTL))
        .metrics(
            |metrics| metrics.vote == Vote::new_committed(9, 2),
            "accepted append vote",
        )
        .await
        .unwrap();
    inbound.close().await;
}

#[tokio::test]
async fn test_inbound_vote_dispatch() {
    let inbound = inbound_node(false).await;
    let mut network = outbound(CLUSTER, 2, 1, &format!("http://{}", inbound.address)).await;
    let group = inbound.node.raft_group(1).unwrap();
    assert!(group.raft().metrics().borrow().last_log_index.is_none());
    let candidate_vote = Vote::new(9, 2);
    let candidate_last_log = group.reader().load().last_applied();
    let response = network
        .vote(
            openraft::raft::VoteRequest::new(candidate_vote, candidate_last_log),
            RPCOption::new(RPC_TTL),
        )
        .await
        .unwrap();
    assert!(response.vote_granted);
    assert_eq!(response.vote, candidate_vote);
    assert_eq!(response.last_log_id, candidate_last_log);
    inbound.close().await;
}

#[tokio::test]
async fn test_inbound_install_snapshot_dispatch() {
    let inbound = inbound().await;
    let mut network = outbound(CLUSTER, 2, 1, &format!("http://{}", inbound.address)).await;
    let expected_vote = inbound
        .node
        .raft_group(1)
        .unwrap()
        .raft()
        .metrics()
        .borrow()
        .vote;
    let response = network
        .install_snapshot(
            InstallSnapshotRequest {
                vote: Vote::new(0, 0),
                meta: SnapshotMeta {
                    last_log_id: Some(LogId::new(CommittedLeaderId::new(9, 2), 100)),
                    last_membership: StoredMembership::new(
                        Some(LogId::new(CommittedLeaderId::new(9, 2), 100)),
                        Membership::new(
                            vec![BTreeSet::from([1])],
                            BTreeMap::from([(
                                1,
                                PeerNode {
                                    store_id: 1,
                                    peer_url: String::new(),
                                },
                            )]),
                        ),
                    ),
                    snapshot_id: String::from("9-100-1"),
                },
                offset: 0,
                data: vec![0u8; 8],
                done: false,
            },
            RPCOption::new(RPC_TTL),
        )
        .await
        .unwrap();
    assert_eq!(response.vote, expected_vote);
    inbound.close().await;
}

#[tokio::test]
async fn test_inbound_unknown_region_unavailable() {
    let inbound = inbound().await;
    let mut factory = NetworkFactory::new(CLUSTER, 42, 2);
    let mut network = factory
        .new_client(
            1,
            &PeerNode {
                store_id: 1,
                peer_url: format!("http://{}", inbound.address),
            },
        )
        .await;
    let error = network
        .vote(
            openraft::raft::VoteRequest::new(Vote::new(9, 2), None),
            RPCOption::new(RPC_TTL),
        )
        .await
        .unwrap_err();
    assert!(matches!(error, RPCError::Unreachable(_)));
    assert!(inbound.node.raft_group(42).is_none());
    inbound.close().await;
}

#[tokio::test]
async fn test_inbound_wrong_cluster_rejected() {
    let inbound = inbound().await;
    let mut network = outbound(CLUSTER + 1, 2, 1, &format!("http://{}", inbound.address)).await;
    let error = network
        .vote(
            openraft::raft::VoteRequest::new(Vote::new(9, 2), None),
            RPCOption::new(RPC_TTL),
        )
        .await
        .unwrap_err();
    assert!(matches!(error, RPCError::Network(_)));
    inbound.close().await;
}

#[tokio::test]
async fn test_inbound_misdirected_peer_rejected() {
    let inbound = inbound().await;
    let mut network = outbound(CLUSTER, 99, 99, &format!("http://{}", inbound.address)).await;
    let error = network
        .vote(
            openraft::raft::VoteRequest::new(Vote::new(9, 2), None),
            RPCOption::new(RPC_TTL),
        )
        .await
        .unwrap_err();
    assert!(matches!(error, RPCError::Network(_)));
    inbound.close().await;
}

#[tokio::test]
async fn test_inbound_malformed_payload_rejected() {
    let inbound = inbound().await;
    let mut client = native::raft_client::RaftClient::new(
        tonic::transport::Endpoint::from_shared(format!("http://{}", inbound.address))
            .unwrap()
            .connect_lazy(),
    );
    let error = client
        .vote(native::RaftVoteRequest {
            envelope: Some(native::RaftEnvelope {
                cluster_id: CLUSTER,
                region_id: 1,
                from_peer_id: 2,
                to_peer_id: 1,
            }),
            payload: Bytes::from_static(b"garbage"),
        })
        .await
        .unwrap_err();
    assert_eq!(error.code(), tonic::Code::InvalidArgument);

    let error = client
        .vote(native::RaftVoteRequest {
            envelope: None,
            payload: Bytes::new(),
        })
        .await
        .unwrap_err();
    assert_eq!(error.code(), tonic::Code::InvalidArgument);
    inbound.close().await;
}

#[tokio::test]
async fn test_peer_server_shutdown() {
    let inbound = inbound().await;
    let address = inbound.address;
    let half_open = TcpStream::connect(address).await.unwrap();
    wait_for_peer_connection(&inbound.peer_server).await;
    let connections = inbound.peer_server.connections.clone();
    inbound
        .node
        .raft_group(1)
        .unwrap()
        .raft()
        .shutdown()
        .await
        .unwrap();
    let (shutdown, task) = inbound.peer_server.into_parts();
    shutdown.unwrap().send(()).unwrap();
    tokio::time::timeout(RPC_TTL, task)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_peer_closed(half_open).await;
    assert!(connections.lock().unwrap().senders.is_empty());
    assert!(TcpStream::connect(address).await.is_err());
    inbound.tso.close().await;
}

async fn formation_node(
    peer_id: u64,
    peers: &BTreeMap<u64, PeerNode>,
    socket: TcpSocket,
) -> (
    Arc<NodeStorage>,
    TcpSocket,
    crate::node::test_support::TsoFixture,
) {
    let mut config = configs();
    config.raft.max_payload_entries = 2;
    config.cluster = ClusterConfig {
        replicas: peers.len().try_into().unwrap(),
        bootstrap: peer_id == 1,
    };
    let mut store_meta = StoreMeta::new(CLUSTER, peer_id);
    store_meta.add_region(
        1,
        RegionMeta::with_peers(
            Bytes::from_static(b"/registry/"),
            Bytes::from_static(b"/registry0"),
            peer_id,
            peers.clone(),
        ),
    );
    let ctx = Arc::new(GlobalCtx { config, store_meta });
    let storage = SharedStorage::open(&unique_dir("formation")).unwrap();
    let tso = crate::node::test_support::tso_fixture(CLUSTER).await;
    let node = Arc::new(NodeStorage::new(Arc::clone(&ctx), storage, tso.client()));
    (node, socket, tso)
}

#[tokio::test]
async fn test_formation_bootstrap_and_join() {
    let mut sockets = Vec::new();
    for _ in 0..3 {
        let socket = TcpSocket::new_v4().unwrap();
        socket
            .bind(SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0))
            .unwrap();
        sockets.push(socket);
    }
    let peers: BTreeMap<u64, PeerNode> = sockets
        .iter()
        .enumerate()
        .map(|(index, socket)| {
            (
                index as u64 + 1,
                PeerNode {
                    store_id: index as u64 + 1,
                    peer_url: format!("http://{}", socket.local_addr().unwrap()),
                },
            )
        })
        .collect();

    let mut formed = Vec::new();
    for (index, socket) in sockets.into_iter().enumerate() {
        let (node, socket, tso) = formation_node(index as u64 + 1, &peers, socket).await;
        let listener = socket.listen(crate::server::LISTEN_BACKLOG).unwrap();
        let server = PeerServer::serve(listener, Arc::clone(&node));
        let peer = node.create_peer(1).await.unwrap();
        formed.push((peer, node, server, tso));
    }

    let deadline = Instant::now() + Duration::from_secs(30);
    let join_second = {
        let peer = formed[1].0.clone();
        tokio::spawn(async move { peer.start(deadline).await })
    };
    let join_third = {
        let peer = formed[2].0.clone();
        tokio::spawn(async move { peer.start(deadline).await })
    };
    formed[0].0.start(deadline).await.unwrap();
    join_second.await.unwrap().unwrap();
    join_third.await.unwrap().unwrap();

    let expected_voters = BTreeSet::from([1u64, 2, 3]);
    for (_, node, _, _) in &formed {
        let metrics = node.raft_group(1).unwrap().raft().metrics();
        let metrics = metrics.borrow();
        assert_eq!(metrics.current_leader, Some(1));
        let membership = metrics.membership_config.membership();
        assert_eq!(membership.get_joint_config().len(), 1);
        assert_eq!(
            membership.voter_ids().collect::<BTreeSet<_>>(),
            expected_voters
        );
        assert_eq!(
            membership.nodes().collect::<BTreeMap<_, _>>(),
            peers.iter().collect::<BTreeMap<_, _>>()
        );
        let target = *metrics.membership_config.log_id();
        assert!(target.is_some());
        assert!(metrics.last_applied >= target);
        let group = node.raft_group(1).unwrap();
        let view = group.reader().load();
        assert!(view.last_applied() >= target);
        assert_eq!(view.membership().log_id(), &target);
        assert!(view.membership().nodes().eq(peers.iter()));
    }
    for (_, node, server, tso) in formed {
        node.raft_group(1).unwrap().raft().shutdown().await.unwrap();
        let (shutdown, task) = server.into_parts();
        drop(shutdown);
        task.await.unwrap().unwrap();
        tso.close().await;
    }
}

#[tokio::test]
async fn test_inbound_stopped_raft_remote_errors() {
    let inbound = inbound().await;
    inbound
        .node
        .raft_group(1)
        .unwrap()
        .raft()
        .shutdown()
        .await
        .unwrap();
    let mut network = outbound(CLUSTER, 2, 1, &format!("http://{}", inbound.address)).await;
    let vote_error = network
        .vote(
            openraft::raft::VoteRequest::new(Vote::new(9, 2), None),
            RPCOption::new(RPC_TTL),
        )
        .await
        .unwrap_err();
    let append_error = network
        .append_entries(
            AppendEntriesRequest {
                vote: Vote::new_committed(9, 2),
                prev_log_id: None,
                entries: vec![],
                leader_commit: None,
            },
            RPCOption::new(RPC_TTL),
        )
        .await
        .unwrap_err();
    for error in [vote_error, append_error] {
        let RPCError::RemoteError(remote) = error else {
            panic!("stopped raft must remain a remote fatal");
        };
        assert_eq!(remote.target, 1);
        assert_eq!(remote.target_node.unwrap().store_id, 1);
        assert!(matches!(
            remote.source,
            RaftError::Fatal(openraft::error::Fatal::Stopped)
        ));
    }
    let snapshot_error = network
        .install_snapshot(snapshot_request(64), RPCOption::new(RPC_TTL))
        .await
        .unwrap_err();
    let RPCError::RemoteError(remote) = snapshot_error else {
        panic!("stopped raft snapshot call must remain a remote fatal");
    };
    assert_eq!(remote.target, 1);
    assert!(matches!(
        remote.source,
        RaftError::Fatal(openraft::error::Fatal::Stopped)
    ));
    let (shutdown, task) = inbound.peer_server.into_parts();
    drop(shutdown);
    task.await.unwrap().unwrap();
    inbound.tso.close().await;
}

fn snapshot_request(offset: u64) -> InstallSnapshotRequest<TypeConfig> {
    InstallSnapshotRequest {
        vote: Vote::new_committed(9, 2),
        meta: SnapshotMeta {
            last_log_id: Some(LogId::new(CommittedLeaderId::new(9, 2), 100)),
            last_membership: StoredMembership::default(),
            snapshot_id: "snapshot-offset".to_owned(),
        },
        offset,
        data: vec![7; 8],
        done: false,
    }
}

#[tokio::test]
async fn test_inbound_snapshot_offset_remote_error() {
    let inbound = inbound().await;
    let mut network = outbound(CLUSTER, 2, 1, &format!("http://{}", inbound.address)).await;
    let request = snapshot_request(64);
    let expected_id = request.meta.snapshot_id.clone();
    let error = network
        .install_snapshot(request, RPCOption::new(RPC_TTL))
        .await
        .unwrap_err();
    let RPCError::RemoteError(remote) = error else {
        panic!("invalid first offset must remain a remote API error");
    };
    assert_eq!(remote.target, 1);
    let RaftError::APIError(openraft::error::InstallSnapshotError::SnapshotMismatch(mismatch)) =
        remote.source
    else {
        panic!("expected snapshot mismatch");
    };
    assert_eq!(mismatch.expect.id, expected_id);
    assert_eq!(mismatch.expect.offset, 0);
    assert_eq!(mismatch.got.id, expected_id);
    assert_eq!(mismatch.got.offset, 64);
    inbound.close().await;
}

#[tokio::test]
async fn test_append_oversized_batch_split() {
    let inbound = inbound_node(false).await;
    let mut network = outbound(CLUSTER, 2, 1, &format!("http://{}", inbound.address)).await;
    let group = inbound.node.raft_group(1).unwrap();
    let base = LogId::new(CommittedLeaderId::new(9, 2), 0);
    let peers = inbound.node.store_meta().regions()[&1].peers.clone();
    let prefix_response = network
        .append_entries(
            AppendEntriesRequest {
                vote: Vote::new_committed(9, 2),
                prev_log_id: None,
                entries: vec![openraft::Entry {
                    log_id: base,
                    payload: openraft::EntryPayload::Membership(Membership::new(
                        vec![BTreeSet::from([2])],
                        peers,
                    )),
                }],
                leader_commit: Some(base),
            },
            RPCOption::new(RPC_TTL),
        )
        .await
        .unwrap();
    assert!(
        matches!(prefix_response, AppendEntriesResponse::Success),
        "{prefix_response:?}"
    );
    group
        .raft()
        .wait(Some(RPC_TTL))
        .metrics(
            |metrics| metrics.last_applied == Some(base),
            "learner membership prefix",
        )
        .await
        .unwrap();
    {
        let metrics = group.raft().metrics();
        let metrics = metrics.borrow();
        assert_eq!(metrics.state, openraft::ServerState::Learner);
        assert!(metrics.membership_config.membership().voter_ids().eq([2]));
    }
    let value = Bytes::from(vec![42; 9 * 1024 * 1024]);
    let entries = || -> Vec<_> {
        (0..2)
            .map(|index| openraft::Entry {
                log_id: LogId::new(CommittedLeaderId::new(9, 2), base.index + index + 1),
                payload: openraft::EntryPayload::Normal(crate::command::RaftCommand::Txn {
                    revision: index as i64 + 2,
                    command: crate::command::TxnCommand {
                        key: Bytes::from_static(b"/registry/pods/default/large"),
                        option: crate::command::TxnOption::IfModRevision(0),
                        success: crate::command::TxnSuccess::Put(crate::command::PutCommand {
                            value: value.clone(),
                            lease_id: 0,
                        }),
                        failure: crate::command::TxnFailure::ReadCurrent,
                    },
                }),
            })
            .collect()
    };
    let error = network
        .append_entries(
            AppendEntriesRequest {
                vote: Vote::new_committed(9, 2),
                prev_log_id: Some(base),
                entries: entries(),
                leader_commit: None,
            },
            RPCOption::new(RPC_TTL),
        )
        .await
        .unwrap_err();
    let RPCError::PayloadTooLarge(too_large) = error else {
        panic!("encoded multi-entry request must require splitting");
    };
    assert_eq!(too_large.entries_hint(), 1);
    let mut previous = Some(base);
    for entry in entries() {
        let log_id = entry.log_id;
        let response = network
            .append_entries(
                AppendEntriesRequest {
                    vote: Vote::new_committed(9, 2),
                    prev_log_id: previous,
                    entries: vec![entry],
                    leader_commit: None,
                },
                RPCOption::new(RPC_TTL),
            )
            .await
            .unwrap();
        assert!(
            matches!(response, AppendEntriesResponse::Success),
            "{response:?}"
        );
        previous = Some(log_id);
    }
    group
        .raft()
        .wait(Some(RPC_TTL))
        .metrics(
            |metrics| metrics.last_log_index == Some(base.index + 2),
            "split append logs",
        )
        .await
        .unwrap();
    assert_eq!(
        group.raft().metrics().borrow().vote,
        Vote::new_committed(9, 2)
    );
    inbound.close().await;
}

#[tokio::test]
async fn test_join_waits_for_final_membership_apply() {
    let inbound = inbound().await;
    let group = inbound.node.raft_group(1).unwrap();
    let peers = inbound
        .node
        .store_meta()
        .regions()
        .get(&1)
        .unwrap()
        .peers
        .clone();
    let previous = group.reader().load().last_applied().unwrap();
    let final_log = LogId::new(CommittedLeaderId::new(9, 2), previous.index + 1);
    let mut network = outbound(CLUSTER, 2, 1, &format!("http://{}", inbound.address)).await;
    let response = network
        .append_entries(
            AppendEntriesRequest {
                vote: Vote::new_committed(9, 2),
                prev_log_id: Some(previous),
                entries: vec![openraft::Entry {
                    log_id: final_log,
                    payload: openraft::EntryPayload::Membership(Membership::new(
                        vec![peers.keys().copied().collect()],
                        peers.clone(),
                    )),
                }],
                leader_commit: Some(previous),
            },
            RPCOption::new(RPC_TTL),
        )
        .await
        .unwrap();
    assert!(matches!(response, AppendEntriesResponse::Success));
    group
        .raft()
        .wait(Some(RPC_TTL))
        .metrics(
            |metrics| *metrics.membership_config.log_id() == Some(final_log),
            "effective final membership",
        )
        .await
        .unwrap();
    assert_eq!(group.reader().load().last_applied(), Some(previous));
    let joining_group = group.clone();
    let mut joining = tokio::spawn(async move {
        crate::raft::start_join(&joining_group, 1, &peers, Instant::now() + RPC_TTL).await
    });
    assert!(
        tokio::time::timeout(Duration::from_millis(40), &mut joining)
            .await
            .is_err()
    );
    network
        .append_entries(
            AppendEntriesRequest {
                vote: Vote::new_committed(9, 2),
                prev_log_id: Some(final_log),
                entries: vec![],
                leader_commit: Some(final_log),
            },
            RPCOption::new(RPC_TTL),
        )
        .await
        .unwrap();
    joining.await.unwrap().unwrap();
    let view = group.reader().load();
    assert_eq!(view.last_applied(), Some(final_log));
    assert_eq!(*view.membership().log_id(), Some(final_log));
    inbound.close().await;
}

#[tokio::test]
async fn test_join_membership_mismatch_deadline() {
    let inbound = inbound().await;
    let group = inbound.node.raft_group(1).unwrap();
    let mut peers =
        BTreeMap::from([(1, inbound.node.store_meta().regions()[&1].peers[&1].clone())]);
    peers.get_mut(&1).unwrap().store_id += 10;
    let deadline = Instant::now() + Duration::from_millis(40);
    let result = crate::raft::start_join(&group, 1, &peers, deadline).await;
    assert!(matches!(
        result,
        Err(crate::raft::RaftStartError::MembershipWait { peer_id: 1, .. })
            | Err(crate::raft::RaftStartError::Deadline { peer_id: 1 })
    ));
    inbound.close().await;
}

struct ObservedRaft {
    service: RaftService,
    batches: Arc<std::sync::Mutex<Vec<usize>>>,
}

#[tonic::async_trait]
impl Raft for ObservedRaft {
    async fn vote(
        &self,
        request: Request<native::RaftVoteRequest>,
    ) -> Result<Response<native::RaftVoteResponse>, Status> {
        self.service.vote(request).await
    }

    async fn append_entries(
        &self,
        request: Request<native::RaftAppendEntriesRequest>,
    ) -> Result<Response<native::RaftAppendEntriesResponse>, Status> {
        let rpc: AppendEntriesRequest<TypeConfig> = decode(&request.get_ref().payload)?;
        self.batches.lock().unwrap().push(rpc.entries.len());
        self.service.append_entries(request).await
    }

    async fn install_snapshot(
        &self,
        request: Request<native::RaftInstallSnapshotRequest>,
    ) -> Result<Response<native::RaftInstallSnapshotResponse>, Status> {
        self.service.install_snapshot(request).await
    }
}

#[tokio::test]
async fn test_nondefault_payload_entries_real_replication() {
    let mut sockets = Vec::new();
    for _ in 0..2 {
        let socket = TcpSocket::new_v4().unwrap();
        socket.bind("127.0.0.1:0".parse().unwrap()).unwrap();
        sockets.push(socket);
    }
    let peers: BTreeMap<_, _> = sockets
        .iter()
        .enumerate()
        .map(|(index, socket)| {
            (
                index as u64 + 1,
                PeerNode {
                    store_id: index as u64 + 1,
                    peer_url: format!("http://{}", socket.local_addr().unwrap()),
                },
            )
        })
        .collect();
    let second_socket = sockets.pop().unwrap();
    let first_socket = sockets.pop().unwrap();
    let (leader, first_socket, leader_tso) = formation_node(1, &peers, first_socket).await;
    let (follower, second_socket, follower_tso) = formation_node(2, &peers, second_socket).await;
    let leader_server = PeerServer::serve(
        first_socket.listen(crate::server::LISTEN_BACKLOG).unwrap(),
        leader.clone(),
    );
    let batches = Arc::new(std::sync::Mutex::new(Vec::new()));
    let service = RaftServer::new(ObservedRaft {
        service: RaftService::new(follower.clone()),
        batches: batches.clone(),
    })
    .max_decoding_message_size(MAX_MESSAGE_BYTES)
    .max_encoding_message_size(MAX_MESSAGE_BYTES);
    let (shutdown, signal) = oneshot::channel::<()>();
    let follower_task = tokio::spawn(
        TonicServer::builder()
            .add_service(service)
            .serve_with_incoming_shutdown(
                TcpIncoming::from(second_socket.listen(crate::server::LISTEN_BACKLOG).unwrap()),
                async move {
                    let _ = signal.await;
                },
            ),
    );
    let _leader_peer = leader.create_peer(1).await.unwrap();
    let _follower_peer = follower.create_peer(1).await.unwrap();
    let group = leader.raft_group(1).unwrap();
    crate::raft::start_bootstrap(
        &group,
        1,
        &BTreeMap::from([(1, peers[&1].clone())]),
        Instant::now() + RPC_TTL,
    )
    .await
    .unwrap();
    for revision in 2..10 {
        group
            .raft()
            .client_write(crate::command::RaftCommand::Advance { revision })
            .await
            .unwrap();
    }
    let target = group.reader().load().last_applied().unwrap();
    tokio::time::timeout(
        RPC_TTL,
        group.raft().add_learner(2, peers[&2].clone(), true),
    )
    .await
    .unwrap()
    .unwrap();
    let follower_group = follower.raft_group(1).unwrap();
    follower_group
        .raft()
        .wait(Some(RPC_TTL))
        .metrics(
            |metrics| metrics.last_applied >= Some(target),
            "replicated configured batches",
        )
        .await
        .unwrap();
    assert_eq!(follower_group.reader().load().watermark(), 9);
    {
        let batches = batches.lock().unwrap();
        assert!(batches.contains(&2));
        assert!(batches.iter().all(|&count| count <= 2));
    }
    group.raft().shutdown().await.unwrap();
    follower_group.raft().shutdown().await.unwrap();
    drop(shutdown);
    follower_task.await.unwrap().unwrap();
    let (shutdown, task) = leader_server.into_parts();
    drop(shutdown);
    task.await.unwrap().unwrap();
    leader_tso.close().await;
    follower_tso.close().await;
}

#[tokio::test]
async fn test_inbound_message_limit() {
    let inbound = inbound().await;
    let group = inbound.node.raft_group(1).unwrap();
    let before = group.reader().load().last_applied();
    let mut client = native::raft_client::RaftClient::new(
        tonic::transport::Endpoint::from_shared(format!("http://{}", inbound.address))
            .unwrap()
            .connect_lazy(),
    )
    .max_encoding_message_size(MAX_MESSAGE_BYTES + 1024);
    let error = client
        .append_entries(native::RaftAppendEntriesRequest {
            envelope: Some(native::RaftEnvelope {
                cluster_id: CLUSTER,
                region_id: 1,
                from_peer_id: 2,
                to_peer_id: 1,
            }),
            payload: Bytes::from(vec![0; MAX_MESSAGE_BYTES + 1]),
        })
        .await
        .unwrap_err();
    assert_eq!(error.code(), tonic::Code::OutOfRange);
    assert_eq!(group.reader().load().last_applied(), before);
    inbound.close().await;
}

async fn empty_server() -> (
    crate::server::Server,
    SocketAddr,
    crate::node::test_support::TsoFixture,
) {
    let config = configs();
    let storage = SharedStorage::open(&unique_dir("peer-supervision")).unwrap();
    let scheduler = crate::scheduler::Client::connect("http://127.0.0.1:1").unwrap();
    let tso = crate::node::test_support::tso_fixture(CLUSTER).await;
    let node = Arc::new(NodeStorage::new(
        Arc::new(GlobalCtx {
            config,
            store_meta: StoreMeta::new(CLUSTER, 1),
        }),
        storage,
        tso.client(),
    ));
    let peer_socket = TcpSocket::new_v4().unwrap();
    peer_socket.bind("127.0.0.1:0".parse().unwrap()).unwrap();
    let peer_address = peer_socket.local_addr().unwrap();
    let peer_server = PeerServer::serve(
        peer_socket.listen(crate::server::LISTEN_BACKLOG).unwrap(),
        node.clone(),
    );
    let socket = TcpSocket::new_v4().unwrap();
    socket.bind("127.0.0.1:0".parse().unwrap()).unwrap();
    let address = socket.local_addr().unwrap();
    let server = crate::server::Server::new(
        socket,
        address,
        node,
        scheduler,
        crate::server::HeartbeatConfig::new(Duration::from_secs(60), Duration::from_secs(60)),
        peer_server,
    );
    (server, peer_address, tso)
}

async fn wait_for_peer_connection(server: &PeerServer) {
    tokio::time::timeout(RPC_TTL, async {
        while server.connections.lock().unwrap().senders.is_empty() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
}

async fn assert_peer_closed(mut stream: TcpStream) {
    tokio::time::timeout(RPC_TTL, async {
        let mut buffer = [0; 1024];
        loop {
            match stream.read(&mut buffer).await {
                Ok(0) => return,
                Ok(_) => {}
                Err(error)
                    if matches!(
                        error.kind(),
                        std::io::ErrorKind::ConnectionReset | std::io::ErrorKind::ConnectionAborted
                    ) =>
                {
                    return;
                }
                Err(error) => panic!("unexpected peer read error: {error}"),
            }
        }
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn test_peer_exit_terminates_server_before_client_listen() {
    let (mut server, _, tso) = empty_server().await;
    server
        .peer_server
        .shutdown
        .take()
        .unwrap()
        .send(())
        .unwrap();
    tokio::time::timeout(RPC_TTL, async {
        while !server.peer_server.task.is_finished() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    let address = server.client_addr();
    let task = tokio::spawn(server.serve(std::future::pending()));
    let error = tokio::time::timeout(RPC_TTL, task)
        .await
        .unwrap()
        .unwrap_err();
    assert!(error.is_panic());
    assert!(TcpStream::connect(address).await.is_err());
    tso.close().await;
}

#[tokio::test]
async fn test_server_shutdown_closes_half_open_peer() {
    let (server, address, tso) = empty_server().await;
    let half_open = TcpStream::connect(address).await.unwrap();
    wait_for_peer_connection(&server.peer_server).await;
    let connections = server.peer_server.connections.clone();
    tokio::time::timeout(RPC_TTL, server.serve(async {}))
        .await
        .unwrap()
        .unwrap();
    assert_peer_closed(half_open).await;
    assert!(connections.lock().unwrap().senders.is_empty());
    tso.close().await;
}

#[tokio::test]
async fn test_peer_task_cancellation_closes_half_open_io() {
    let inbound = inbound().await;
    let half_open = TcpStream::connect(inbound.address).await.unwrap();
    wait_for_peer_connection(&inbound.peer_server).await;
    let connections = inbound.peer_server.connections.clone();
    let (shutdown, task) = inbound.peer_server.into_parts();
    task.abort();
    assert!(task.await.unwrap_err().is_cancelled());
    drop(shutdown);
    assert_peer_closed(half_open).await;
    tokio::time::timeout(RPC_TTL, async {
        while !connections.lock().unwrap().senders.is_empty() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    inbound
        .node
        .raft_group(1)
        .unwrap()
        .raft()
        .shutdown()
        .await
        .unwrap();
    inbound.tso.close().await;
}

#[tokio::test]
async fn test_bootstrap_deadline_closes_half_open_peer() {
    let mut config = configs();
    config.cluster.bootstrap = false;
    config.raft.region_start_timeout_ms = 1_500;
    let socket = TcpSocket::new_v4().unwrap();
    socket.bind("127.0.0.1:0".parse().unwrap()).unwrap();
    let address = socket.local_addr().unwrap();
    let mut store_meta = StoreMeta::new(CLUSTER, 1);
    store_meta.add_region(
        1,
        RegionMeta::with_peers(
            Bytes::from_static(b"/registry/"),
            Bytes::from_static(b"/registry0"),
            1,
            BTreeMap::from([(
                1,
                PeerNode {
                    store_id: 1,
                    peer_url: format!("http://{address}"),
                },
            )]),
        ),
    );
    let tso = crate::node::test_support::tso_fixture(CLUSTER).await;
    let client = tso.client();
    let task = tokio::spawn(crate::bootstrap::node::bootstrap_node(
        config, store_meta, client, socket,
    ));
    let half_open = tokio::time::timeout(RPC_TTL, async {
        loop {
            if let Ok(stream) = TcpStream::connect(address).await {
                return stream;
            }
            assert!(!task.is_finished());
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    let result = tokio::time::timeout(RPC_TTL, task).await.unwrap().unwrap();
    let error = match result {
        Err(error) => error,
        Ok(_) => panic!("join without a leader must reach its startup deadline"),
    };
    assert!(matches!(
        error,
        crate::BootstrapError::RegionTimeout { region_id: 1 }
            | crate::BootstrapError::Region {
                region_id: 1,
                source: crate::RaftStartError::Deadline { peer_id: 1 }
                    | crate::RaftStartError::LeaderWait(_),
            }
    ));
    assert_peer_closed(half_open).await;
    tso.close().await;
}
