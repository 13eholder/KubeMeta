use std::collections::{BTreeMap, BTreeSet};
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::time::Duration;

use bytes::Bytes;
use openraft::error::{InstallSnapshotError, RPCError, RaftError};
use openraft::network::{RPCOption, RaftNetwork, RaftNetworkFactory};
use openraft::raft::{
    AppendEntriesRequest, AppendEntriesResponse, InstallSnapshotRequest, InstallSnapshotResponse,
};
use openraft::{CommittedLeaderId, LogId, Membership, SnapshotMeta, StoredMembership, Vote};
use tokio::io::AsyncReadExt;
use tokio::net::{TcpSocket, TcpStream};
use tokio::time::Instant;

use super::*;
use crate::command::{Peer as Member, Store};
use crate::context::{NodeContext, StoreMeta};
use crate::node::NodeStorage;
use crate::node::test_support::{configs, unique_dir};
use crate::raft::{NetworkFactory, TypeConfig};
use crate::storage::SharedStorage;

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
        self.node.begin_stop();
        self.tso.close().await;
        let (shutdown, task) = self.peer_server.into_parts();
        self.node.stop().await.unwrap();
        drop(shutdown);
        task.await.unwrap().unwrap();
        self.node.finish_stop();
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
    let peer_address = format!("{address}");

    let mut config = configs();
    config.raft.region_start_timeout_ms = 50;
    let start_timeout = Duration::from_millis(config.raft.region_start_timeout_ms);
    let members: BTreeMap<u64, Member> = BTreeMap::from([
        (
            1,
            Member {
                peer_id: 1,
                store_id: 1,
            },
        ),
        (
            2,
            Member {
                peer_id: 2,
                store_id: 2,
            },
        ),
    ]);
    let mut store_meta = StoreMeta::new(CLUSTER, 1);
    store_meta.add_region(crate::command::Region {
        region_id: 1,
        range: crate::command::Interval {
            start_key: Bytes::from_static(b"/registry/"),
            end_key: Bytes::from_static(b"/registry0"),
        },
        epoch: crate::command::RegionEpoch::default(),
        peers: members.values().copied().collect(),
    });
    let (scheduler, revision_rx, address_rx) = crate::context::test_scheduler_ports();
    let ctx = Arc::new(NodeContext {
        config,
        store_meta,
        scheduler,
    });
    let storage = SharedStorage::open(&unique_dir("inbound-raft")).unwrap();
    let tso = crate::node::test_support::tso_fixture(CLUSTER).await;
    tso.register(&crate::node::test_support::store(1, peer_address))
        .await;
    let node = Arc::new(NodeStorage::new(
        Arc::clone(&ctx),
        storage,
        crate::raft::SnapshotManager::new(ctx.config.storage.snap_dir.clone()),
        tso.heartbeats(),
        tso.scheduler(),
        crate::command::Store {
            store_id: ctx.store_meta.store_id,
            client_address: String::from("127.0.0.1:0"),
            peer_address: String::from("127.0.0.1:0"),
        },
        crate::node::SchedulerPorts {
            revisions: revision_rx,
            addresses: address_rx,
        },
    ));
    let listener = socket.listen(crate::server::LISTEN_BACKLOG).unwrap();
    let peer_server = PeerServer::serve(listener, Arc::clone(&node));
    let _ = node.start().await;
    if initialize {
        let group = node.registered_raft_group_for_test(1).unwrap();
        let local = BTreeMap::from([(
            1,
            Member {
                peer_id: 1,
                store_id: 1,
            },
        )]);
        crate::raft::start_bootstrap(&group, 1, &local, Instant::now() + start_timeout)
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

async fn outbound(
    cluster_id: u64,
    self_peer_id: u64,
    target: u64,
    peer_address: &str,
) -> (Outbound, crate::node::test_support::TsoFixture) {
    let addresses = crate::node::test_support::tso_fixture(cluster_id).await;
    addresses
        .register(&crate::node::test_support::store(
            target,
            peer_address.to_owned(),
        ))
        .await;
    let mut factory = NetworkFactory::new(cluster_id, 1, self_peer_id, addresses.addresses());
    let network = factory
        .new_client(
            target,
            &Member {
                peer_id: target,
                store_id: target,
            },
        )
        .await;
    (network, addresses)
}

#[tokio::test]
async fn test_inbound_append_entries_dispatch() {
    let inbound = inbound().await;
    let (mut network, _addresses) = outbound(CLUSTER, 2, 1, &inbound.address.to_string()).await;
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
        .registered_raft_group_for_test(1)
        .unwrap()
        .raft_for_test()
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
    let (mut network, _addresses) = outbound(CLUSTER, 2, 1, &inbound.address.to_string()).await;
    let group = inbound.node.registered_raft_group_for_test(1).unwrap();
    assert!(
        group
            .raft_for_test()
            .metrics()
            .borrow()
            .last_log_index
            .is_none()
    );
    let candidate_vote = Vote::new(9, 2);
    let candidate_last_log = group.view().last_applied();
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
    let (mut network, _addresses) = outbound(CLUSTER, 2, 1, &inbound.address.to_string()).await;
    let expected_vote = inbound
        .node
        .registered_raft_group_for_test(1)
        .unwrap()
        .raft_for_test()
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
                                Member {
                                    peer_id: 1,
                                    store_id: 1,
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
    inbound
        .tso
        .register(&crate::node::test_support::store(
            1,
            inbound.address.to_string(),
        ))
        .await;
    let mut factory = NetworkFactory::new(CLUSTER, 42, 2, inbound.tso.addresses());
    let mut network = factory
        .new_client(
            1,
            &Member {
                peer_id: 1,
                store_id: 1,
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
    assert!(inbound.node.registered_raft_group_for_test(42).is_none());
    inbound.close().await;
}

#[tokio::test]
async fn test_inbound_wrong_cluster_rejected() {
    let inbound = inbound().await;
    let (mut network, _addresses) = outbound(CLUSTER + 1, 2, 1, &inbound.address.to_string()).await;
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
    let (mut network, _addresses) = outbound(CLUSTER, 99, 99, &inbound.address.to_string()).await;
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
    inbound.node.begin_stop();
    inbound.tso.close().await;
    let (shutdown, task) = inbound.peer_server.into_parts();
    inbound.node.stop().await.unwrap();
    shutdown.unwrap().send(()).unwrap();
    tokio::time::timeout(RPC_TTL, task)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_peer_closed(half_open).await;
    assert!(TcpStream::connect(address).await.is_err());
    inbound.node.finish_stop();
}

async fn formation_node(
    peer_id: u64,
    peers: &BTreeMap<u64, Store>,
    socket: TcpSocket,
    region_start_timeout_ms: u64,
) -> (
    Arc<NodeStorage>,
    TcpSocket,
    crate::node::test_support::TsoFixture,
) {
    let mut config = configs();
    config.raft.max_payload_entries = 2;
    config.raft.region_start_timeout_ms = region_start_timeout_ms;
    let mut store_meta = StoreMeta::new(CLUSTER, peer_id);
    store_meta.add_region(crate::command::Region {
        region_id: 1,
        range: crate::command::Interval {
            start_key: Bytes::from_static(b"/registry/"),
            end_key: Bytes::from_static(b"/registry0"),
        },
        epoch: crate::command::RegionEpoch::default(),
        peers: peers
            .iter()
            .map(|(&peer_id, store)| crate::command::Peer {
                peer_id,
                store_id: store.store_id,
            })
            .collect(),
    });
    let (scheduler, revision_rx, address_rx) = crate::context::test_scheduler_ports();
    let ctx = Arc::new(NodeContext {
        config,
        store_meta,
        scheduler,
    });
    let storage = SharedStorage::open(&unique_dir("formation")).unwrap();
    let tso = crate::node::test_support::tso_fixture(CLUSTER).await;
    for store in peers.values() {
        tso.register(store).await;
    }
    let node = Arc::new(NodeStorage::new(
        Arc::clone(&ctx),
        storage,
        crate::raft::SnapshotManager::new(ctx.config.storage.snap_dir.clone()),
        tso.heartbeats(),
        tso.scheduler(),
        crate::command::Store {
            store_id: ctx.store_meta.store_id,
            client_address: String::from("127.0.0.1:0"),
            peer_address: String::from("127.0.0.1:0"),
        },
        crate::node::SchedulerPorts {
            revisions: revision_rx,
            addresses: address_rx,
        },
    ));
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
    let peers: BTreeMap<u64, Store> = sockets
        .iter()
        .enumerate()
        .map(|(index, socket)| {
            (
                index as u64 + 1,
                crate::node::test_support::store(
                    index as u64 + 1,
                    socket.local_addr().unwrap().to_string(),
                ),
            )
        })
        .collect();

    let mut formed = Vec::new();
    for (index, socket) in sockets.into_iter().enumerate() {
        let (node, socket, tso) = formation_node(index as u64 + 1, &peers, socket, 60_000).await;
        let listener = socket.listen(crate::server::LISTEN_BACKLOG).unwrap();
        let server = PeerServer::serve(listener, Arc::clone(&node));
        formed.push((node, server, tso));
    }

    let mut starts = tokio::task::JoinSet::new();
    for (node, _, _) in &formed {
        let node = Arc::clone(node);
        starts.spawn(async move { node.start().await });
    }
    let bootstrap = Arc::clone(&formed[0].0);
    let group = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if let Some(group) = bootstrap.registered_raft_group_for_test(1) {
                break group;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("the bootstrap node must stage its group");
    let members: BTreeMap<u64, Member> = peers
        .iter()
        .map(|(&peer_id, store)| {
            (
                peer_id,
                Member {
                    peer_id,
                    store_id: store.store_id,
                },
            )
        })
        .collect();
    crate::raft::start_bootstrap(
        &group,
        1,
        &members,
        Instant::now() + Duration::from_secs(30),
    )
    .await
    .unwrap();
    while let Some(started) = starts.join_next().await {
        started.unwrap().unwrap();
    }

    let expected_voters = BTreeSet::from([1u64, 2, 3]);
    for (node, _, _) in &formed {
        let group = node.registered_raft_group_for_test(1).unwrap();
        let metrics = group.raft_for_test().metrics();
        let metrics = metrics.borrow();
        assert_eq!(metrics.current_leader, Some(1));
        let membership = metrics.membership_config.membership();
        assert_eq!(membership.get_joint_config().len(), 1);
        assert_eq!(
            membership.voter_ids().collect::<BTreeSet<_>>(),
            expected_voters
        );
        assert_eq!(
            membership
                .nodes()
                .map(|(&id, peer)| (id, *peer))
                .collect::<BTreeMap<_, _>>(),
            peers
                .iter()
                .map(|(&id, store)| (
                    id,
                    Member {
                        peer_id: id,
                        store_id: store.store_id
                    }
                ))
                .collect()
        );
        let target = *metrics.membership_config.log_id();
        assert!(target.is_some());
        assert!(metrics.last_applied >= target);
        let view = group.view();
        assert!(view.last_applied() >= target);
        assert_eq!(metrics.membership_config.log_id(), &target);
        assert!(metrics.membership_config.nodes().all(|(&id, peer)| *peer
            == Member {
                peer_id: id,
                store_id: peers[&id].store_id
            }));
    }
    for (node, _, _) in &formed {
        node.begin_stop();
    }
    let mut stopping = Vec::with_capacity(formed.len());
    for (node, server, tso) in formed {
        tso.close().await;
        stopping.push((node, server));
    }
    for (node, server) in stopping {
        let (shutdown, task) = server.into_parts();
        node.stop().await.unwrap();
        drop(shutdown);
        task.await.unwrap().unwrap();
        node.finish_stop();
    }
}

#[tokio::test]
async fn test_inbound_stopped_raft_remote_errors() {
    let inbound = inbound().await;
    inbound
        .node
        .registered_raft_group_for_test(1)
        .unwrap()
        .raft_for_test()
        .shutdown()
        .await
        .unwrap();
    let (mut network, _addresses) = outbound(CLUSTER, 2, 1, &inbound.address.to_string()).await;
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
    inbound.close().await;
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
    let (mut network, _addresses) = outbound(CLUSTER, 2, 1, &inbound.address.to_string()).await;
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
async fn test_join_waits_for_final_membership_apply() {
    let inbound = inbound().await;
    let group = inbound.node.registered_raft_group_for_test(1).unwrap();
    let peers = inbound
        .node
        .store_meta()
        .regions()
        .get(&1)
        .unwrap()
        .peers
        .iter()
        .map(|peer| (peer.peer_id, *peer))
        .collect::<BTreeMap<_, _>>();
    let previous = group.view().last_applied().unwrap();
    let final_log = LogId::new(CommittedLeaderId::new(9, 2), previous.index + 1);
    let (mut network, _addresses) = outbound(CLUSTER, 2, 1, &inbound.address.to_string()).await;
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
        .raft_for_test()
        .wait(Some(RPC_TTL))
        .metrics(
            |metrics| *metrics.membership_config.log_id() == Some(final_log),
            "effective final membership",
        )
        .await
        .unwrap();
    assert_eq!(group.view().last_applied(), Some(previous));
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
    let view = group.view();
    assert_eq!(view.last_applied(), Some(final_log));
    assert_eq!(
        *group
            .raft_for_test()
            .metrics()
            .borrow()
            .membership_config
            .log_id(),
        Some(final_log)
    );
    inbound.close().await;
}

#[tokio::test]
async fn test_join_membership_mismatch_deadline() {
    let inbound = inbound().await;
    let group = inbound.node.registered_raft_group_for_test(1).unwrap();
    let mut peers = BTreeMap::from([(1, *inbound.node.store_meta().local_peer(1))]);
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
        let rpc =
            wire::decode_append_entries_request(&request.get_ref().payload).map_err(wire_status)?;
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
                crate::node::test_support::store(
                    index as u64 + 1,
                    socket.local_addr().unwrap().to_string(),
                ),
            )
        })
        .collect();
    let second_socket = sockets.pop().unwrap();
    let first_socket = sockets.pop().unwrap();
    let (leader, first_socket, leader_tso) = formation_node(1, &peers, first_socket, 200).await;
    let (follower, second_socket, follower_tso) =
        formation_node(2, &peers, second_socket, 200).await;
    let leader_server = PeerServer::serve(
        first_socket.listen(crate::server::LISTEN_BACKLOG).unwrap(),
        leader.clone(),
    );
    let batches = Arc::new(std::sync::Mutex::new(Vec::new()));
    let service = RaftServer::new(ObservedRaft {
        service: RaftService::new(follower.clone()),
        batches: batches.clone(),
    });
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
    let _ = leader.start().await;
    let _ = follower.start().await;
    let group = leader.registered_raft_group_for_test(1).unwrap();
    crate::raft::start_bootstrap(
        &group,
        1,
        &BTreeMap::from([(
            1,
            Member {
                peer_id: 1,
                store_id: peers[&1].store_id,
            },
        )]),
        Instant::now() + RPC_TTL,
    )
    .await
    .unwrap();
    for revision in 2..10 {
        group
            .raft_for_test()
            .client_write(crate::command::RaftCommand::Advance { revision })
            .await
            .unwrap();
    }
    let target = group.view().last_applied().unwrap();
    tokio::time::timeout(
        RPC_TTL,
        group.raft_for_test().add_learner(
            2,
            Member {
                peer_id: 2,
                store_id: peers[&2].store_id,
            },
            true,
        ),
    )
    .await
    .unwrap()
    .unwrap();
    let follower_group = follower.registered_raft_group_for_test(1).unwrap();
    follower_group
        .raft_for_test()
        .wait(Some(RPC_TTL))
        .metrics(
            |metrics| metrics.last_applied >= Some(target),
            "replicated configured batches",
        )
        .await
        .unwrap();
    assert_eq!(follower_group.view().watermark(), 9);
    {
        let batches = batches.lock().unwrap();
        assert!(batches.contains(&2));
        assert!(batches.iter().all(|&count| count <= 2));
    }
    leader.begin_stop();
    follower.begin_stop();
    leader_tso.close().await;
    follower_tso.close().await;
    leader.stop().await.unwrap();
    follower.stop().await.unwrap();
    drop(shutdown);
    follower_task.await.unwrap().unwrap();
    let (leader_shutdown, leader_task) = leader_server.into_parts();
    drop(leader_shutdown);
    leader_task.await.unwrap().unwrap();
    leader.finish_stop();
    follower.finish_stop();
}

async fn supervision_fixture() -> (Inbound, TcpStream) {
    let inbound = inbound().await;
    let half_open = TcpStream::connect(inbound.address).await.unwrap();
    (inbound, half_open)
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

async fn close_fixture(node: Arc<NodeStorage>, tso: crate::node::test_support::TsoFixture) {
    node.begin_stop();
    tso.close().await;
    node.stop().await.unwrap();
    node.finish_stop();
}

#[tokio::test]
async fn test_peer_clean_exit_before_shutdown_is_supervised_as_failure() {
    let (inbound, half_open) = supervision_fixture().await;
    let Inbound {
        peer_server,
        node,
        tso,
        ..
    } = inbound;
    let (shutdown, task) = peer_server.into_parts();
    drop(shutdown);
    let finished = tokio::time::timeout(RPC_TTL, task).await.unwrap();
    assert!(matches!(finished, Ok(Ok(()))));
    assert!(matches!(
        crate::server::peer_exit(finished),
        crate::server::ExitEvent::Failure(boxed) if matches!(*boxed, crate::server::RunFailure::PeerEnded)
    ));
    assert_peer_closed(half_open).await;
    close_fixture(node, tso).await;
}

#[tokio::test]
async fn test_peer_cancelled_exit_is_supervised_as_run_failure() {
    let task = tokio::spawn(std::future::pending::<Result<(), tonic::transport::Error>>());
    task.abort();
    let cancelled = task.await.unwrap_err();
    assert!(cancelled.is_cancelled());
    assert!(matches!(
        crate::server::peer_exit(Err(cancelled)),
        crate::server::ExitEvent::Failure(boxed) if matches!(*boxed, crate::server::RunFailure::PeerCancelled(_))
    ));
}

#[tokio::test]
async fn test_server_shutdown_closes_half_open_peer() {
    let (inbound, half_open) = supervision_fixture().await;
    let Inbound {
        peer_server,
        node,
        tso,
        ..
    } = inbound;
    node.begin_stop();
    tso.close().await;
    let (shutdown, task) = peer_server.into_parts();
    node.stop().await.unwrap();
    let _ = shutdown.unwrap().send(());
    tokio::time::timeout(RPC_TTL, task)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_peer_closed(half_open).await;
    node.finish_stop();
}

#[tokio::test]
async fn test_peer_task_cancellation_closes_half_open_io() {
    let inbound = inbound().await;
    let half_open = TcpStream::connect(inbound.address).await.unwrap();
    let (shutdown, task) = inbound.peer_server.into_parts();
    task.abort();
    assert!(task.await.unwrap_err().is_cancelled());
    drop(shutdown);
    assert_peer_closed(half_open).await;
    close_fixture(inbound.node, inbound.tso).await;
}

#[tokio::test]
async fn test_bootstrap_deadline_closes_half_open_peer() {
    let mut config = configs();
    config.raft.region_start_timeout_ms = 1_500;
    let socket = TcpSocket::new_v4().unwrap();
    socket.bind("127.0.0.1:0".parse().unwrap()).unwrap();
    let address = socket.local_addr().unwrap();
    let mut store_meta = StoreMeta::new(CLUSTER, 1);
    store_meta.add_region(crate::command::Region {
        region_id: 1,
        range: crate::command::Interval {
            start_key: Bytes::from_static(b"/registry/"),
            end_key: Bytes::from_static(b"/registry0"),
        },
        epoch: crate::command::RegionEpoch::default(),
        peers: (BTreeMap::from([
            (1, crate::node::test_support::store(1, format!("{address}"))),
            (
                2,
                crate::node::test_support::store(2, String::from("127.0.0.1:1")),
            ),
        ]))
        .iter()
        .map(|(&peer_id, store)| crate::command::Peer {
            peer_id,
            store_id: store.store_id,
        })
        .collect(),
    });
    let tso = crate::node::test_support::tso_fixture(CLUSTER).await;
    let storage = SharedStorage::open(&unique_dir("peer-supervision")).unwrap();
    let snapshots = crate::raft::SnapshotManager::new(config.storage.snap_dir.clone());
    let (scheduler, revision_rx, address_rx) = crate::context::test_scheduler_ports();
    let ctx = Arc::new(NodeContext {
        config,
        store_meta,
        scheduler,
    });
    let node = Arc::new(NodeStorage::new(
        ctx,
        storage,
        snapshots,
        tso.heartbeats(),
        tso.scheduler(),
        crate::command::Store {
            store_id: 1,
            client_address: String::from("127.0.0.1:0"),
            peer_address: String::from("127.0.0.1:0"),
        },
        crate::node::SchedulerPorts {
            revisions: revision_rx,
            addresses: address_rx,
        },
    ));
    let peer_server = PeerServer::serve(
        socket.listen(crate::server::LISTEN_BACKLOG).unwrap(),
        Arc::clone(&node),
    );
    let half_open = tokio::time::timeout(RPC_TTL, async {
        loop {
            if let Ok(stream) = TcpStream::connect(address).await {
                return stream;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    let error = node.start().await.unwrap_err();
    assert!(matches!(
        error,
        crate::raft::RaftStartError::Deadline { peer_id: 1 }
            | crate::raft::RaftStartError::LeaderWait(_)
    ));
    node.begin_stop();
    tso.close().await;
    let (shutdown, task) = peer_server.into_parts();
    node.stop().await.unwrap();
    drop(shutdown);
    task.await.unwrap().unwrap();
    node.finish_stop();
    assert_peer_closed(half_open).await;
}
