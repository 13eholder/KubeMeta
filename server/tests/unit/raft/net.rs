use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use kubemeta_proto::kubemeta::raft_server::RaftServer;
use openraft::error::{RPCError, RaftError};
use openraft::network::RPCTypes;
use openraft::{LeaderId, Vote};
use tokio::net::TcpListener;
use tokio::sync::oneshot;
use tokio::task::JoinHandle;
use tokio::time::sleep;
use tonic::transport::Server as TonicServer;
use tonic::transport::server::TcpIncoming;

use super::*;
use crate::command::{
    Interval, Peer, RaftCommand, RangeCommand, RangeOption, Region, RegionEpoch, TxnCommand,
    TxnFailure, TxnOption, TxnSuccess,
};
use crate::context::StoreMeta;
use crate::node::NodeStorage;
use crate::raft::{SnapshotManager, create_raft, start_bootstrap, start_wait_ready};
use crate::service::RaftService;
use crate::storage::SharedStorage;
use crate::test_support::{SchedulerFixture, configs, far_deadline, store, unique_dir};

fn vote(term: u64, node_id: u64) -> Vote<u64> {
    Vote {
        leader_id: LeaderId::new(term, node_id),
        committed: false,
    }
}

fn member(store_id: u64) -> Peer {
    Peer {
        peer_id: 12,
        store_id,
    }
}

struct PeerListener {
    shutdown: oneshot::Sender<()>,
    task: JoinHandle<Result<(), tonic::transport::Error>>,
}

impl PeerListener {
    fn serve(listener: TcpListener, node: Arc<NodeStorage>) -> (Self, String) {
        let address = listener.local_addr().unwrap().to_string();
        let (shutdown, rx) = oneshot::channel::<()>();
        let service = RaftServer::new(RaftService::new(node));
        let task = tokio::spawn(async move {
            TonicServer::builder()
                .add_service(service)
                .serve_with_incoming_shutdown(TcpIncoming::from(listener), async move {
                    let _ = rx.await;
                })
                .await
        });
        (Self { shutdown, task }, address)
    }

    async fn stop(self) {
        let _ = self.shutdown.send(());
        self.task.await.unwrap().unwrap();
    }
}

async fn target(fixture: &SchedulerFixture) -> (u64, Arc<NodeStorage>, PeerListener, String) {
    let store_id = fixture.alloc_id(1).await;
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let config = configs();
    let storage = SharedStorage::open(&config.storage.data_dir).unwrap();
    let snapshots = SnapshotManager::new(config.storage.snap_dir.clone());
    let mut store_meta = StoreMeta::new(7, store_id);
    store_meta.add_region(Region {
        region_id: 3,
        range: Interval {
            start_key: Bytes::from_static(b"/registry/"),
            end_key: Bytes::from_static(b"/registry0"),
        },
        epoch: RegionEpoch::default(),
        peers: vec![member(store_id)],
    });
    let node = Arc::new(NodeStorage::new_for_test(
        fixture.context(config, store_meta),
        storage,
        snapshots,
    ));
    let (server, address) = PeerListener::serve(listener, Arc::clone(&node));
    node.start_single_for_test().await.unwrap();
    (store_id, node, server, address)
}

async fn close_target(node: Arc<NodeStorage>, server: PeerListener, fixture: SchedulerFixture) {
    node.begin_stop_for_test();
    fixture.close().await;
    node.stop().await.unwrap();
    server.stop().await;
}

#[test]
fn test_status_classification() {
    let hard_ttl = Duration::from_millis(1500);
    assert!(matches!(
        classify_status(
            RPCTypes::Vote,
            hard_ttl,
            tonic::Status::unavailable("connection refused")
        ),
        TransportFailure::Unreachable { .. }
    ));
    match classify_status(
        RPCTypes::Vote,
        hard_ttl,
        tonic::Status::deadline_exceeded("request deadline"),
    ) {
        TransportFailure::Timeout {
            action,
            hard_ttl: ttl,
        } => {
            assert_eq!(action, RPCTypes::Vote);
            assert_eq!(ttl, hard_ttl);
        }
        other => panic!("DeadlineExceeded must map to Timeout, got {other:?}"),
    }
    assert!(matches!(
        classify_status(
            RPCTypes::AppendEntries,
            hard_ttl,
            tonic::Status::internal("malformed payload")
        ),
        TransportFailure::Network { .. }
    ));
}

#[test]
fn test_transport_failure_rpc_error_mapping() {
    let hard_ttl = Duration::from_millis(1500);
    let timeout = TransportFailure::Timeout {
        action: RPCTypes::AppendEntries,
        hard_ttl,
    };
    match timeout.into_rpc_error::<RaftError<u64>>(5, 9) {
        RPCError::Timeout(timeout) => {
            assert_eq!(timeout.id, 5);
            assert_eq!(timeout.target, 9);
            assert_eq!(timeout.timeout, hard_ttl);
        }
        other => panic!("Timeout failure must map to RPCError::Timeout, got {other:?}"),
    }
    assert!(matches!(
        TransportFailure::Unreachable {
            message: String::from("reset")
        }
        .into_rpc_error::<RaftError<u64>>(5, 9),
        RPCError::Unreachable(_)
    ));
    assert!(matches!(
        TransportFailure::Network {
            message: String::from("decode failed")
        }
        .into_rpc_error::<RaftError<u64>>(5, 9),
        RPCError::Network(_)
    ));
}

#[tokio::test]
async fn test_vote_connection_refused() {
    let fixture = SchedulerFixture::start(7).await;
    let store_id = fixture.alloc_id(1).await;
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap().to_string();
    drop(listener);
    fixture.register(&store(store_id, address)).await;
    let mut factory = NetworkFactory::new(7, 3, 12, fixture.addresses());
    let mut network = factory.new_client(12, &member(store_id)).await;
    let error = network
        .vote(
            VoteRequest::new(vote(2, 12), None),
            RPCOption::new(Duration::from_secs(1)),
        )
        .await
        .unwrap_err();
    assert!(matches!(error, RPCError::Unreachable(_)));
    fixture.close().await;
}

#[tokio::test]
async fn test_stopped_node_rejects_inflight_raft_rpc() {
    let fixture = SchedulerFixture::start(7).await;
    let (store_id, node, server, address) = target(&fixture).await;
    fixture.register(&store(store_id, address)).await;
    let mut factory = NetworkFactory::new(7, 3, 12, fixture.addresses());
    let mut network = factory.new_client(12, &member(store_id)).await;

    node.begin_stop_for_test();
    node.stop().await.unwrap();

    let error = network
        .vote(
            VoteRequest::new(vote(9, 12), None),
            RPCOption::new(Duration::from_secs(2)),
        )
        .await
        .unwrap_err();
    assert!(matches!(error, RPCError::Unreachable(_)));

    server.stop().await;
    fixture.close().await;
}

#[tokio::test]
async fn test_vote_hard_ttl_stalled_connection() {
    let fixture = SchedulerFixture::start(7).await;
    let store_id = fixture.alloc_id(1).await;
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    fixture
        .register(&store(store_id, listener.local_addr().unwrap().to_string()))
        .await;
    let mut factory = NetworkFactory::new(7, 3, 12, fixture.addresses());
    let mut network = factory.new_client(12, &member(store_id)).await;
    let ttl = Duration::from_millis(100);
    let error = network
        .vote(VoteRequest::new(vote(2, 12), None), RPCOption::new(ttl))
        .await
        .unwrap_err();
    let RPCError::Timeout(timeout) = error else {
        panic!("unresponsive TCP endpoint must consume the caller's hard TTL");
    };
    assert_eq!(timeout.action, RPCTypes::Vote);
    assert_eq!(timeout.id, 12);
    assert_eq!(timeout.target, 12);
    assert_eq!(timeout.timeout, ttl);
    fixture.close().await;
}

#[tokio::test]
async fn test_outer_timeout_discovers_new_address() {
    let fixture = SchedulerFixture::start(7).await;
    let (store_id, node, server, address) = target(&fixture).await;
    let expected_vote = node
        .registered_raft_group_for_test(3)
        .unwrap()
        .metrics()
        .vote;
    let stalled = TcpListener::bind("127.0.0.1:0").await.unwrap();
    fixture
        .register(&store(store_id, stalled.local_addr().unwrap().to_string()))
        .await;
    let mut factory = NetworkFactory::new(7, 3, 12, fixture.addresses());
    let mut network = factory.new_client(12, &member(store_id)).await;
    {
        let call = network.vote(
            VoteRequest::new(vote(2, 12), None),
            RPCOption::new(Duration::from_millis(120)),
        );
        tokio::pin!(call);
        let _connection = tokio::select! {
            result = &mut call => panic!("vote ended before the TCP connection: {result:?}"),
            connection = stalled.accept() => connection.unwrap(),
        };
        assert!(matches!(call.await, Err(RPCError::Timeout(_))));
    }
    fixture.register(&store(store_id, address)).await;
    let mut replacement = factory.new_client(12, &member(store_id)).await;
    let response = replacement
        .vote(
            VoteRequest::new(vote(3, 12), None),
            RPCOption::new(Duration::from_secs(5)),
        )
        .await
        .unwrap();
    assert!(!response.vote_granted);
    assert_eq!(response.vote, expected_vote);
    close_target(node, server, fixture).await;
}

#[tokio::test]
async fn test_late_failure_keeps_new_connection() {
    let fixture = SchedulerFixture::start(7).await;
    let (store_id, node, server, address) = target(&fixture).await;
    let expected_vote = node
        .registered_raft_group_for_test(3)
        .unwrap()
        .metrics()
        .vote;
    let stalled = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let old_address = stalled.local_addr().unwrap().to_string();
    let addresses = fixture.addresses();
    fixture
        .register(&store(store_id, old_address.clone()))
        .await;
    let mut factory = NetworkFactory::new(7, 3, 12, addresses.clone());
    let mut old = factory.new_client(12, &member(store_id)).await;
    let old_call = old.vote(
        VoteRequest::new(vote(2, 12), None),
        RPCOption::new(Duration::from_secs(2)),
    );
    tokio::pin!(old_call);
    let _connection = tokio::select! {
        result = &mut old_call => panic!("vote ended before its TCP connection: {result:?}"),
        connection = stalled.accept() => connection.unwrap(),
    };

    addresses.invalidate(store_id, &old_address).await;
    fixture.register(&store(store_id, address.clone())).await;
    let mut current = factory.new_client(12, &member(store_id)).await;
    current
        .vote(
            VoteRequest::new(vote(3, 12), None),
            RPCOption::new(Duration::from_secs(5)),
        )
        .await
        .unwrap();

    fixture.register(&store(store_id, old_address)).await;
    assert!(matches!(old_call.await, Err(RPCError::Timeout(_))));
    let response = current
        .vote(
            VoteRequest::new(vote(4, 12), None),
            RPCOption::new(Duration::from_secs(5)),
        )
        .await
        .unwrap();
    assert!(!response.vote_granted);
    assert_eq!(response.vote, expected_vote);
    close_target(node, server, fixture).await;
}

#[tokio::test]
async fn test_snapshot_rpc_discovers_moved_peer_endpoint() {
    let fixture = SchedulerFixture::start(7).await;
    let (store_id, node, server, address) = target(&fixture).await;
    fixture.register(&store(store_id, address.clone())).await;
    let mut factory = NetworkFactory::new(7, 3, 12, fixture.addresses());
    let mut network = factory.new_client(12, &member(store_id)).await;
    let warm = network
        .vote(
            VoteRequest::new(vote(2, 12), None),
            RPCOption::new(Duration::from_secs(5)),
        )
        .await
        .unwrap();
    let group = node.registered_raft_group_for_test(3).unwrap();
    let view = group.view();
    let last_log_id = view.last_applied().unwrap();
    let expected_membership = view.membership().clone();
    let request = InstallSnapshotRequest {
        vote: Vote::new(0, 0),
        meta: openraft::SnapshotMeta {
            last_log_id: Some(last_log_id),
            last_membership: expected_membership.clone(),
            snapshot_id: format!("{}-{}-1", last_log_id.leader_id.term, last_log_id.index),
        },
        offset: 0,
        data: vec![],
        done: false,
    };
    server.stop().await;
    let _blocker = TcpListener::bind(&address).await.unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let moved = listener.local_addr().unwrap().to_string();
    assert_ne!(moved, address);
    let (server, _) = PeerListener::serve(listener, Arc::clone(&node));
    fixture.register(&store(store_id, moved)).await;
    let failure = network
        .install_snapshot(request.clone(), RPCOption::new(Duration::from_millis(100)))
        .await;
    assert!(matches!(
        failure,
        Err(RPCError::Unreachable(_) | RPCError::Timeout(_) | RPCError::Network(_))
    ));
    let response = network
        .install_snapshot(request, RPCOption::new(Duration::from_secs(5)))
        .await
        .unwrap();
    assert!(response.vote.leader_id.term >= warm.vote.leader_id.term);
    assert_eq!(group.view().membership(), &expected_membership);
    close_target(node, server, fixture).await;
}

struct ClusterMember {
    peer_id: u64,
    data_dir: PathBuf,
    snap_dir: PathBuf,
    node: Option<Arc<NodeStorage>>,
    listener: Option<PeerListener>,
}

impl ClusterMember {
    async fn spawn(
        peer_id: u64,
        store_id: u64,
        peers: &[Peer],
        fixture: &SchedulerFixture,
        data_dir: PathBuf,
        snap_dir: PathBuf,
    ) -> Self {
        let mut config = configs();
        config.storage.data_dir = data_dir.clone();
        config.storage.snap_dir = snap_dir.clone();
        config.raft.snapshot_logs = 40;
        config.raft.max_payload_entries = 16;

        let mut store_meta = StoreMeta::new(7, store_id);
        store_meta.add_region(Region {
            region_id: 1,
            range: Interval {
                start_key: Bytes::from_static(b"/registry/"),
                end_key: Bytes::from_static(b"/registry0"),
            },
            epoch: RegionEpoch::default(),
            peers: peers.to_vec(),
        });

        let storage = SharedStorage::open(&data_dir).unwrap();
        let snapshots = SnapshotManager::new(snap_dir.clone());
        let ctx = fixture.context(config, store_meta);
        let group = create_raft(
            peer_id,
            1,
            7,
            &snapshots,
            &ctx.config.raft,
            &storage,
            &ctx.addresses,
        )
        .await
        .unwrap();
        let peer = crate::peer::Peer::new(peer_id, 1, Arc::clone(&ctx), group);
        let node = Arc::new(NodeStorage::new_for_test(ctx, storage, snapshots));
        node.stage_for_test(peer);
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let (peer_listener, addr) = PeerListener::serve(listener, Arc::clone(&node));
        fixture.register(&store(store_id, addr)).await;

        Self {
            peer_id,
            data_dir,
            snap_dir,
            node: Some(node),
            listener: Some(peer_listener),
        }
    }

    fn group(&self) -> crate::raft::RaftGroup {
        self.node
            .as_ref()
            .unwrap()
            .registered_raft_group_for_test(1)
            .unwrap()
    }

    async fn stop(&mut self) {
        if let Some(node) = self.node.take() {
            node.begin_stop_for_test();
            node.stop().await.unwrap();
        }
        if let Some(listener) = self.listener.take() {
            listener.stop().await;
        }
    }
}

#[tokio::test]
async fn test_three_node_raft_cluster_election_replication_failover_and_snapshot_catchup() {
    let fixture = SchedulerFixture::start(7).await;
    let first_store = fixture.alloc_id(3).await;
    let peers = vec![
        Peer {
            peer_id: 1,
            store_id: first_store,
        },
        Peer {
            peer_id: 2,
            store_id: first_store + 1,
        },
        Peer {
            peer_id: 3,
            store_id: first_store + 2,
        },
    ];
    let peer_map: BTreeMap<u64, Peer> = peers.iter().map(|p| (p.peer_id, *p)).collect();

    let mut members = Vec::new();
    for member in &peers {
        members.push(
            ClusterMember::spawn(
                member.peer_id,
                member.store_id,
                &peers,
                &fixture,
                unique_dir(&format!("c3-data-{}", member.peer_id)),
                unique_dir(&format!("c3-snap-{}", member.peer_id)),
            )
            .await,
        );
    }

    let deadline = far_deadline();
    let g0 = members[0].group();
    let g1 = members[1].group();
    let g2 = members[2].group();
    let (r0, r1, r2) = tokio::join!(
        start_bootstrap(&g0, 1, &peer_map, deadline),
        start_wait_ready(&g1, 2, &peer_map, deadline),
        start_wait_ready(&g2, 3, &peer_map, deadline),
    );
    r0.unwrap();
    r1.unwrap();
    r2.unwrap();
    for member in &members {
        member.node.as_ref().unwrap().register_region_for_test(1);
    }

    let initial_leader = g0.metrics().current_leader.unwrap();
    assert_eq!(initial_leader, 1);

    g0.raft_for_test()
        .client_write(RaftCommand::Txn {
            revision: 2,
            command: TxnCommand {
                key: Bytes::from_static(b"/registry/pods/default/p0"),
                option: TxnOption::IfModRevision(0),
                success: TxnSuccess::Put(Bytes::from_static(b"v0")),
                failure: TxnFailure::ReadCurrent,
            },
        })
        .await
        .unwrap();

    for member in &members {
        let group = member.group();
        group
            .raft_for_test()
            .wait(Some(Duration::from_secs(10)))
            .metrics(
                |_m| group.view().watermark() >= 2,
                "initial write replicated",
            )
            .await
            .unwrap();
    }

    members[0].stop().await;

    let new_leader_idx = tokio::time::timeout(Duration::from_secs(15), async {
        loop {
            for idx in [1, 2] {
                let metrics = members[idx].group().metrics();
                if metrics.current_leader == Some(members[idx].peer_id) {
                    return idx;
                }
            }
            sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .expect("surviving quorum must elect a new leader");

    let leader_group = members[new_leader_idx].group();
    let mut rev = 3i64;
    for i in 0..20 {
        leader_group
            .raft_for_test()
            .client_write(RaftCommand::Txn {
                revision: rev,
                command: TxnCommand {
                    key: Bytes::from(format!("/registry/pods/default/k-{i}")),
                    option: TxnOption::IfModRevision(0),
                    success: TxnSuccess::Put(Bytes::from(format!("val-{i}"))),
                    failure: TxnFailure::ReadCurrent,
                },
            })
            .await
            .unwrap();
        rev += 1;
    }
    let end_rev = rev + 1060;
    while rev < end_rev {
        let chunk_end = (rev + 64).min(end_rev);
        let mut receipts = Vec::with_capacity((chunk_end - rev) as usize);
        while rev < chunk_end {
            receipts.push(
                leader_group
                    .client_write_ff(RaftCommand::Advance { revision: rev })
                    .await
                    .unwrap(),
            );
            rev += 1;
        }
        for rx in receipts {
            rx.await.unwrap().unwrap();
        }
    }

    leader_group
        .raft_for_test()
        .wait(Some(Duration::from_secs(20)))
        .metrics(
            |m| m.snapshot.is_some() && m.purged.is_some_and(|p| p.index >= 20),
            "new leader built snapshot and purged logs",
        )
        .await
        .unwrap();

    let expected_watermark = leader_group.view().watermark();
    assert_eq!(expected_watermark, end_rev - 1);

    members[0] = ClusterMember::spawn(
        1,
        first_store,
        &peers,
        &fixture,
        members[0].data_dir.clone(),
        members[0].snap_dir.clone(),
    )
    .await;
    let recovered_group = members[0].group();
    start_wait_ready(&recovered_group, 1, &peer_map, far_deadline())
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(20), async {
        while recovered_group.view().watermark() < expected_watermark {
            sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .expect("lagging peer must catch up via InstallSnapshot");

    let view = recovered_group.view();
    assert_eq!(view.watermark(), expected_watermark);
    let check_cmd = RangeCommand::new(
        Bytes::from_static(b"/registry/pods/default/k-19"),
        Bytes::new(),
        RangeOption::default(),
    )
    .unwrap();
    let result = view.range(&check_cmd, expected_watermark, expected_watermark);
    assert_eq!(result.result.kvs.len(), 1);
    assert_eq!(
        result.result.kvs[0].value.as_deref(),
        Some(b"val-19".as_slice())
    );
    for member in &mut members {
        member.stop().await;
    }
    fixture.close().await;
}
