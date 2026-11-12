use std::sync::Arc;
use std::task::Poll;
use std::time::Duration;

use bytes::Bytes;
use openraft::error::{RPCError, RaftError};
use openraft::network::RPCTypes;
use openraft::{LeaderId, Vote};
use tokio::net::TcpListener;
use tokio::sync::{mpsc, oneshot};

use super::*;
use crate::command::{Interval, Region, RegionEpoch};
use crate::context::{NodeContext, StoreMeta};
use crate::node::{NodeStorage, test_support};
use crate::raft::SnapshotManager;
use crate::scheduler::PeerAddressRequest;
use crate::storage::SharedStorage;

fn vote(term: u64, node_id: u64) -> Vote<u64> {
    Vote {
        leader_id: LeaderId::new(term, node_id),
        committed: false,
    }
}

fn member() -> Peer {
    Peer {
        peer_id: 12,
        store_id: 77,
    }
}

async fn target(
    fixture: &test_support::TsoFixture,
) -> (Arc<NodeStorage>, crate::server::PeerServer, String) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap().to_string();
    let config = test_support::configs();
    let storage = SharedStorage::open(&config.storage.data_dir).unwrap();
    let snapshots = SnapshotManager::new(config.storage.snap_dir.clone());
    let mut store_meta = StoreMeta::new(7, 77);
    store_meta.add_region(Region {
        region_id: 3,
        range: Interval {
            start_key: Bytes::from_static(b"/registry/"),
            end_key: Bytes::from_static(b"/registry0"),
        },
        epoch: RegionEpoch::default(),
        peers: vec![member()],
    });
    let (scheduler, revision_rx, address_rx) = crate::context::test_scheduler_ports();
    let node = Arc::new(NodeStorage::new(
        Arc::new(NodeContext {
            config,
            store_meta,
            scheduler,
        }),
        storage,
        snapshots,
        fixture.heartbeats(),
        fixture.scheduler(),
        crate::command::Store {
            store_id: 77,
            client_address: String::from("127.0.0.1:0"),
            peer_address: String::from("127.0.0.1:0"),
        },
        crate::node::SchedulerPorts {
            revisions: revision_rx,
            addresses: address_rx,
        },
    ));
    let server = crate::server::PeerServer::serve(listener, Arc::clone(&node));
    node.start().await.unwrap();
    (node, server, address)
}

async fn close_target(
    node: Arc<NodeStorage>,
    server: crate::server::PeerServer,
    fixture: test_support::TsoFixture,
) {
    node.begin_stop();
    fixture.close().await;
    node.stop().await.unwrap();
    let (shutdown, task) = server.into_parts();
    drop(shutdown);
    task.await.unwrap().unwrap();
    node.finish_stop();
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
    let fixture = test_support::tso_fixture(7).await;
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap().to_string();
    drop(listener);
    fixture.register(&test_support::store(77, address)).await;
    let mut factory = NetworkFactory::new(7, 3, 12, fixture.addresses());
    let mut network = factory.new_client(12, &member()).await;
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
async fn test_vote_hard_ttl_stalled_connection() {
    let fixture = test_support::tso_fixture(7).await;
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    fixture
        .register(&test_support::store(
            77,
            listener.local_addr().unwrap().to_string(),
        ))
        .await;
    let mut factory = NetworkFactory::new(7, 3, 12, fixture.addresses());
    let mut network = factory.new_client(12, &member()).await;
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
async fn test_vote_discovery_wait_respects_hard_ttl() {
    let (addresses, _unserved) = mpsc::channel(4);
    let mut factory = NetworkFactory::new(7, 3, 12, addresses);
    let mut network = factory.new_client(12, &member()).await;
    let ttl = Duration::from_millis(100);
    let error = network
        .vote(VoteRequest::new(vote(2, 12), None), RPCOption::new(ttl))
        .await
        .unwrap_err();
    let RPCError::Timeout(timeout) = error else {
        panic!("unanswered address discovery must consume the caller's hard TTL");
    };
    assert_eq!(timeout.action, RPCTypes::Vote);
    assert_eq!(timeout.id, 12);
    assert_eq!(timeout.target, 12);
    assert_eq!(timeout.timeout, ttl);
}

#[tokio::test]
async fn test_outer_timeout_discovers_new_address() {
    let fixture = test_support::tso_fixture(7).await;
    let (node, server, address) = target(&fixture).await;
    let expected_vote = node
        .registered_raft_group_for_test(3)
        .unwrap()
        .metrics()
        .vote;
    let stalled = TcpListener::bind("127.0.0.1:0").await.unwrap();
    fixture
        .register(&test_support::store(
            77,
            stalled.local_addr().unwrap().to_string(),
        ))
        .await;
    let mut factory = NetworkFactory::new(7, 3, 12, fixture.addresses());
    let mut network = factory.new_client(12, &member()).await;
    {
        let call = network.vote(
            VoteRequest::new(vote(2, 12), None),
            RPCOption::new(Duration::from_secs(5)),
        );
        tokio::pin!(call);
        let _connection = tokio::select! {
            result = &mut call => panic!("vote ended before the TCP connection: {result:?}"),
            connection = stalled.accept() => connection.unwrap(),
        };
        assert!(
            tokio::time::timeout(Duration::from_millis(10), &mut call)
                .await
                .is_err()
        );
    }
    fixture.register(&test_support::store(77, address)).await;
    let mut replacement = factory.new_client(12, &member()).await;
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
async fn test_late_discovery_keeps_new_connection() {
    let fixture = test_support::tso_fixture(7).await;
    let (node, server, address) = target(&fixture).await;
    let expected_vote = node
        .registered_raft_group_for_test(3)
        .unwrap()
        .metrics()
        .vote;
    let stalled = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let old_address = stalled.local_addr().unwrap().to_string();
    fixture
        .register(&test_support::store(77, old_address.clone()))
        .await;
    let mut factory = NetworkFactory::new(7, 3, 12, fixture.addresses());
    let mut old = factory.new_client(12, &member()).await;
    let mut current = factory.new_client(12, &member()).await;
    let old_call = old.vote(
        VoteRequest::new(vote(2, 12), None),
        RPCOption::new(Duration::from_secs(2)),
    );
    tokio::pin!(old_call);
    std::future::poll_fn(|cx| match old_call.as_mut().poll(cx) {
        Poll::Pending => Poll::Ready(()),
        Poll::Ready(result) => panic!("discovery completed before its worker ran: {result:?}"),
    })
    .await;
    let (reply, resolved) = oneshot::channel();
    fixture
        .addresses()
        .send(PeerAddressRequest {
            store_id: 77,
            reply,
        })
        .await
        .unwrap();
    resolved.await.unwrap().unwrap();
    fixture.register(&test_support::store(77, address)).await;
    current
        .vote(
            VoteRequest::new(vote(3, 12), None),
            RPCOption::new(Duration::from_secs(5)),
        )
        .await
        .unwrap();
    fixture
        .register(&test_support::store(77, old_address))
        .await;
    let _ = old_call.await;
    let mut reused = factory.new_client(12, &member()).await;
    let response = reused
        .vote(
            VoteRequest::new(vote(4, 12), None),
            RPCOption::new(Duration::from_secs(5)),
        )
        .await
        .unwrap();
    assert!(!response.vote_granted);
    assert_eq!(response.vote, expected_vote);
    node.replication_peer(3)
        .unwrap()
        .raft_group_for_test()
        .shutdown()
        .await;
    for term in [5, 6] {
        let error = reused
            .vote(
                VoteRequest::new(vote(term, 12), None),
                RPCOption::new(Duration::from_secs(5)),
            )
            .await
            .unwrap_err();
        assert!(matches!(error, RPCError::RemoteError(_)));
    }
    close_target(node, server, fixture).await;
}

#[tokio::test]
async fn test_late_failure_keeps_new_connection() {
    let fixture = test_support::tso_fixture(7).await;
    let (node, server, address) = target(&fixture).await;
    let expected_vote = node
        .registered_raft_group_for_test(3)
        .unwrap()
        .metrics()
        .vote;
    let stalled = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let old_address = stalled.local_addr().unwrap().to_string();
    fixture
        .register(&test_support::store(77, old_address.clone()))
        .await;
    let mut factory = NetworkFactory::new(7, 3, 12, fixture.addresses());
    let mut old = factory.new_client(12, &member()).await;
    let old_call = old.vote(
        VoteRequest::new(vote(2, 12), None),
        RPCOption::new(Duration::from_secs(2)),
    );
    tokio::pin!(old_call);
    let _connection = tokio::select! {
        result = &mut old_call => panic!("vote ended before its TCP connection: {result:?}"),
        connection = stalled.accept() => connection.unwrap(),
    };
    let mut canceled = factory.new_client(12, &member()).await;
    {
        let call = canceled.vote(
            VoteRequest::new(vote(2, 12), None),
            RPCOption::new(Duration::from_secs(5)),
        );
        tokio::pin!(call);
        assert!(
            tokio::time::timeout(Duration::from_millis(10), &mut call)
                .await
                .is_err()
        );
    }
    fixture.register(&test_support::store(77, address)).await;
    let mut current = factory.new_client(12, &member()).await;
    current
        .vote(
            VoteRequest::new(vote(3, 12), None),
            RPCOption::new(Duration::from_secs(5)),
        )
        .await
        .unwrap();
    fixture
        .register(&test_support::store(77, old_address))
        .await;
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
    let fixture = test_support::tso_fixture(7).await;
    let (node, server, address) = target(&fixture).await;
    fixture
        .register(&test_support::store(77, address.clone()))
        .await;
    let mut factory = NetworkFactory::new(7, 3, 12, fixture.addresses());
    let mut network = factory.new_client(12, &member()).await;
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
    let (shutdown, task) = server.into_parts();
    drop(shutdown);
    task.await.unwrap().unwrap();
    let _blocker = TcpListener::bind(&address).await.unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let moved = listener.local_addr().unwrap().to_string();
    assert_ne!(moved, address);
    let server = crate::server::PeerServer::serve(listener, Arc::clone(&node));
    fixture.register(&test_support::store(77, moved)).await;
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
