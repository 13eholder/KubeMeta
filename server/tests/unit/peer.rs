use std::collections::BTreeSet;
use std::future::Future;
use std::num::NonZeroU32;
use std::task::Poll;
use std::time::Duration;

use bytes::Bytes;
use kubemeta_proto::kubemeta::raft_server::RaftServer;
use tokio::net::TcpListener;
use tokio::sync::oneshot;
use tonic::transport::Server as TonicServer;
use tonic::transport::server::TcpIncoming;

use super::*;
use crate::command::{
    Interval, Peer as CommandPeer, RangeCommand, RangeOption, Region, RegionEpoch, TxnFailure,
    TxnOption, TxnResult, TxnSuccess,
};
use crate::context::{NodeContext, StoreMeta};
use crate::node::NodeStorage;
use crate::raft::{SnapshotManager, create_raft};
use crate::service::RaftService;
use crate::storage::SharedStorage;
use crate::test_support::{SchedulerFixture, configs, far_deadline, raft_group_with, store};

fn create_txn(key: &[u8], value: &[u8]) -> TxnCommand {
    TxnCommand {
        key: Bytes::copy_from_slice(key),
        option: TxnOption::IfModRevision(0),
        success: TxnSuccess::Put(Bytes::copy_from_slice(value)),
        failure: TxnFailure::ReadCurrent,
    }
}

fn meta(region_id: u64) -> RegionContext {
    RegionContext {
        region_id,
        epoch: RegionEpoch::default(),
    }
}

fn point_range(key: &[u8]) -> RangeCommand {
    RangeCommand::new(
        Bytes::copy_from_slice(key),
        Bytes::new(),
        RangeOption::default(),
    )
    .unwrap()
}

fn bounded_range(start: &[u8], end: &[u8]) -> RangeCommand {
    RangeCommand::new(
        Bytes::copy_from_slice(start),
        Bytes::copy_from_slice(end),
        RangeOption::default(),
    )
    .unwrap()
}

fn ctx_with_region(
    peer_id: u64,
    start: &[u8],
    end: &[u8],
    single_peer: bool,
    fixture: &SchedulerFixture,
) -> Arc<NodeContext> {
    let config = configs();
    let mut store_meta = StoreMeta::new(1, 1);
    let mut peers = vec![crate::command::Peer {
        peer_id,
        store_id: store_meta.store_id,
    }];
    if !single_peer && peer_id != 1 {
        peers.insert(
            0,
            crate::command::Peer {
                peer_id: 1,
                store_id: 99,
            },
        );
    }
    store_meta.add_region(Region {
        region_id: 1,
        range: Interval {
            start_key: Bytes::copy_from_slice(start),
            end_key: Bytes::copy_from_slice(end),
        },
        epoch: RegionEpoch::default(),
        peers,
    });
    fixture.context(config, store_meta)
}

async fn peer_over(ctx: Arc<NodeContext>) -> Peer {
    let group = raft_group_with(&ctx.addresses).await;
    let peer = Peer::new(1, 1, ctx, group);
    peer.start(far_deadline()).await.unwrap();
    peer
}

async fn peer() -> (Peer, SchedulerFixture) {
    let fixture = SchedulerFixture::start(1).await;
    let ctx = ctx_with_region(1, b"/registry/", b"/registry0", true, &fixture);
    let peer = peer_over(ctx).await;
    (peer, fixture)
}

async fn peer_with_identity(peer_id: u64, single_peer: bool) -> (Peer, SchedulerFixture) {
    let fixture = SchedulerFixture::start(1).await;
    let ctx = ctx_with_region(peer_id, b"/registry/", b"/registry0", single_peer, &fixture);
    let config = configs();
    let storage = SharedStorage::open(&config.storage.data_dir).unwrap();
    let snapshot_manager = SnapshotManager::new(config.storage.snap_dir.clone());
    let raft_group = create_raft(
        peer_id,
        1,
        1,
        &snapshot_manager,
        &config.raft,
        &storage,
        &ctx.addresses,
    )
    .await
    .unwrap();
    (Peer::new(peer_id, 1, ctx, raft_group), fixture)
}

async fn stop_peer(peer: &Peer, fixture: SchedulerFixture) {
    peer.close();
    fixture.close().await;
    peer.stop().await.unwrap();
}

#[tokio::test]
async fn test_peer_mismatched_region() {
    let (peer, fixture) = peer().await;
    let error = peer
        .txn(
            meta(2),
            far_deadline(),
            create_txn(b"/registry/pods/default/p", b"v"),
        )
        .await
        .unwrap_err();
    assert_eq!(
        error,
        ExecutionError::RegionMismatch {
            requested_region_id: 2,
            actual_region_id: 1,
        }
    );
    stop_peer(&peer, fixture).await;
}

#[tokio::test]
async fn test_region_bounds() {
    let fixture = SchedulerFixture::start(1).await;
    let peer = peer_over(ctx_with_region(
        1,
        b"/registry/pods/default/a",
        b"/registry/pods/default/m",
        true,
        &fixture,
    ))
    .await;

    let boundary = peer
        .txn(
            meta(1),
            far_deadline(),
            create_txn(b"/registry/pods/default/a", b"v"),
        )
        .await
        .unwrap();
    assert_eq!(boundary.result, TxnResult::AppliedPut);
    let base = boundary.revision;

    let right = peer
        .txn(
            meta(1),
            far_deadline(),
            create_txn(b"/registry/pods/default/m", b"x"),
        )
        .await
        .unwrap_err();
    assert_eq!(right, ExecutionError::KeyOutOfRegion);
    let before = peer
        .txn(
            meta(1),
            far_deadline(),
            create_txn(b"/registry/pods/default/0", b"x"),
        )
        .await
        .unwrap_err();
    assert_eq!(before, ExecutionError::KeyOutOfRegion);

    let full = peer
        .range(
            meta(1),
            far_deadline(),
            bounded_range(b"/registry/pods/default/a", b"/registry/pods/default/m"),
        )
        .await
        .unwrap();
    assert_eq!(full.result.kvs.len(), 1);
    assert_eq!(full.revision, base);

    let crossing = peer
        .range(
            meta(1),
            far_deadline(),
            bounded_range(b"/registry/pods/default/a", b"/registry/pods/default/z"),
        )
        .await
        .unwrap_err();
    assert_eq!(crossing, ExecutionError::KeyOutOfRegion);
    let undercut = peer
        .range(
            meta(1),
            far_deadline(),
            bounded_range(b"/registry/pods/default/0", b"/registry/pods/default/m"),
        )
        .await
        .unwrap_err();
    assert_eq!(undercut, ExecutionError::KeyOutOfRegion);
    let at_end = peer
        .range(
            meta(1),
            far_deadline(),
            point_range(b"/registry/pods/default/m"),
        )
        .await
        .unwrap_err();
    assert_eq!(at_end, ExecutionError::KeyOutOfRegion);

    let after = peer
        .range(
            meta(1),
            far_deadline(),
            point_range(b"/registry/pods/default/a"),
        )
        .await
        .unwrap();
    assert_eq!(after.result.kvs.len(), 1);
    assert_eq!(after.result.kvs[0].value.as_deref(), Some(b"v".as_slice()));
    assert_eq!(after.revision, base);
    stop_peer(&peer, fixture).await;
}

#[tokio::test]
async fn test_peer_future_revision_reports_real_values() {
    let (peer, fixture) = peer().await;
    let created = peer
        .txn(
            meta(1),
            far_deadline(),
            create_txn(b"/registry/pods/default/p", b"v"),
        )
        .await
        .unwrap();
    assert_eq!(created.revision, 2);

    let future = peer
        .range(
            meta(1),
            far_deadline(),
            RangeCommand::new(
                Bytes::copy_from_slice(b"/registry/pods/default/p"),
                Bytes::new(),
                RangeOption {
                    at_revision: 3,
                    ..RangeOption::default()
                },
            )
            .unwrap(),
        )
        .await
        .unwrap_err();
    assert_eq!(
        future,
        ExecutionError::FutureRevision {
            requested_revision: 3,
            current_revision: 2,
        }
    );

    let current = peer
        .range(
            meta(1),
            far_deadline(),
            point_range(b"/registry/pods/default/p"),
        )
        .await
        .unwrap();
    assert_eq!(current.revision, 2);
    assert_eq!(current.result.kvs.len(), 1);
    assert_eq!(
        current.result.kvs[0].value.as_deref(),
        Some(b"v".as_slice())
    );
    stop_peer(&peer, fixture).await;
}

#[tokio::test]
async fn test_peer_dropped_read_does_not_block_concurrent_read() {
    let (peer, fixture) = peer().await;
    let abandoned_peer = peer.clone();
    let surviving_peer = peer.clone();
    let mut abandoned = Box::pin(abandoned_peer.range(
        meta(1),
        far_deadline(),
        point_range(b"/registry/pods/default/p"),
    ));
    let mut surviving = Box::pin(surviving_peer.range(
        meta(1),
        far_deadline(),
        point_range(b"/registry/pods/default/p"),
    ));
    std::future::poll_fn(|context| {
        assert!(abandoned.as_mut().poll(context).is_pending());
        assert!(surviving.as_mut().poll(context).is_pending());
        Poll::Ready(())
    })
    .await;
    tokio::task::yield_now().await;
    drop(abandoned);
    let result = surviving.await.unwrap();
    assert_eq!(result.revision, 1);
    assert!(result.result.kvs.is_empty());
    stop_peer(&peer, fixture).await;
}

#[tokio::test]
async fn test_peer_concurrent_writes_and_noop_use_ordered_revisions() {
    let (peer, fixture) = peer().await;
    let left = peer.clone();
    let middle = peer.clone();
    let right = peer.clone();
    let (left, middle, right) = tokio::join!(
        left.txn(
            meta(1),
            far_deadline(),
            create_txn(b"/registry/pods/default/a", b"a"),
        ),
        middle.txn(
            meta(1),
            far_deadline(),
            create_txn(b"/registry/pods/default/b", b"b"),
        ),
        right.txn(
            meta(1),
            far_deadline(),
            create_txn(b"/registry/pods/default/c", b"c"),
        ),
    );
    let left = left.unwrap();
    let middle = middle.unwrap();
    let right = right.unwrap();
    let mut revisions = vec![left.revision, middle.revision, right.revision];
    revisions.sort_unstable();
    assert_eq!(revisions, vec![2, 3, 4]);

    let no_op = peer
        .txn(
            meta(1),
            far_deadline(),
            TxnCommand {
                key: Bytes::copy_from_slice(b"/registry/pods/default/a"),
                option: TxnOption::IfModRevision(999),
                success: TxnSuccess::Put(Bytes::from_static(b"new")),
                failure: TxnFailure::ReadCurrent,
            },
        )
        .await
        .unwrap();
    assert_eq!(no_op.revision, 5);
    assert_ne!(no_op.result, TxnResult::AppliedPut);
    let read = peer
        .range(
            meta(1),
            far_deadline(),
            point_range(b"/registry/pods/default/a"),
        )
        .await
        .unwrap();
    assert_eq!(read.revision, 5);
    assert_eq!(read.result.kvs[0].value.as_deref(), Some(b"a".as_slice()));
    stop_peer(&peer, fixture).await;
}

#[tokio::test]
async fn test_peer_concurrent_burst_handles_reordering_cleanly() {
    let (peer, fixture) = peer().await;
    let mut tasks = Vec::new();
    for index in 0..16 {
        let p = peer.clone();
        tasks.push(tokio::spawn(async move {
            p.txn(
                meta(1),
                far_deadline(),
                create_txn(
                    format!("/registry/pods/default/burst-{index}").as_bytes(),
                    b"v",
                ),
            )
            .await
            .unwrap()
            .revision
        }));
    }
    let mut revisions = Vec::with_capacity(16);
    for task in tasks {
        revisions.push(task.await.unwrap());
    }
    revisions.sort_unstable();
    revisions.dedup();
    assert_eq!(revisions.len(), 16);
    assert_eq!(
        peer.raft_group.view().watermark(),
        *revisions.last().unwrap()
    );
    stop_peer(&peer, fixture).await;
}

#[tokio::test]
async fn test_peer_empty_latest_range_advances_watermark_and_negative_is_empty() {
    let fixture = SchedulerFixture::start(1).await;
    let tso = fixture.client();
    tso.allocate_revision(NonZeroU32::new(3).unwrap(), 0, far_deadline())
        .await
        .unwrap();
    let peer = peer_over(ctx_with_region(
        1,
        b"/registry/",
        b"/registry0",
        true,
        &fixture,
    ))
    .await;
    let latest = peer
        .range(
            meta(1),
            far_deadline(),
            point_range(b"/registry/pods/default/p"),
        )
        .await
        .unwrap();
    assert_eq!(latest.revision, 4);
    assert!(latest.result.kvs.is_empty());
    assert_eq!(peer.raft_group.view().watermark(), 4);

    let negative = peer
        .range(
            meta(1),
            far_deadline(),
            RangeCommand::new(
                Bytes::copy_from_slice(b"/registry/pods/default/p"),
                Bytes::new(),
                RangeOption {
                    at_revision: -1,
                    ..RangeOption::default()
                },
            )
            .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(negative.revision, 4);
    assert!(negative.result.kvs.is_empty());
    stop_peer(&peer, fixture).await;
}

#[tokio::test]
async fn test_peer_historical_range_filters_newer_versions_from_loaded_view() {
    let (peer, fixture) = peer().await;
    let created = peer
        .txn(
            meta(1),
            far_deadline(),
            create_txn(b"/registry/pods/default/p", b"v"),
        )
        .await
        .unwrap();
    let tso = fixture.client();
    tso.allocate_revision(NonZeroU32::new(3).unwrap(), 0, far_deadline())
        .await
        .unwrap();
    let updated = peer
        .txn(
            meta(1),
            far_deadline(),
            TxnCommand {
                key: Bytes::copy_from_slice(b"/registry/pods/default/p"),
                option: TxnOption::IfModRevision(created.revision),
                success: TxnSuccess::Put(Bytes::from_static(b"new")),
                failure: TxnFailure::ReadCurrent,
            },
        )
        .await
        .unwrap();
    assert_eq!(updated.result, TxnResult::AppliedPut);
    let historical = peer
        .range(
            meta(1),
            far_deadline(),
            RangeCommand::new(
                Bytes::copy_from_slice(b"/registry/pods/default/p"),
                Bytes::new(),
                RangeOption {
                    at_revision: created.revision + 2,
                    ..RangeOption::default()
                },
            )
            .unwrap(),
        )
        .await
        .unwrap();
    assert!(created.revision + 2 < updated.revision);
    assert_eq!(historical.revision, updated.revision);
    assert_eq!(historical.result.kvs.len(), 1);
    assert_eq!(
        historical.result.kvs[0].value.as_deref(),
        Some(b"v".as_slice())
    );
    let negative = peer
        .range(
            meta(1),
            far_deadline(),
            RangeCommand::new(
                Bytes::copy_from_slice(b"/registry/pods/default/p"),
                Bytes::new(),
                RangeOption {
                    at_revision: -1,
                    ..RangeOption::default()
                },
            )
            .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(negative.revision, historical.revision);
    assert!(negative.result.kvs.is_empty());
    stop_peer(&peer, fixture).await;
}

#[tokio::test]
async fn test_peer_expired_write_does_not_consume_revision() {
    let (peer, fixture) = peer().await;
    let expired = peer
        .txn(
            meta(1),
            Instant::now(),
            create_txn(b"/registry/pods/default/expired", b"x"),
        )
        .await
        .unwrap_err();
    assert!(matches!(expired, ExecutionError::NotAdmitted { .. }));
    let write = peer
        .txn(
            meta(1),
            far_deadline(),
            create_txn(b"/registry/pods/default/p", b"v"),
        )
        .await
        .unwrap();
    assert_eq!(write.revision, 2);
    stop_peer(&peer, fixture).await;
}

#[tokio::test]
async fn test_peer_new_rejects_identity_mismatch() {
    let fixture = SchedulerFixture::start(1).await;
    let ctx = ctx_with_region(1, b"/registry/", b"/registry0", true, &fixture);
    let group = raft_group_with(&ctx.addresses).await;
    let cleanup_group = group.clone();
    let attempt =
        std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| Peer::new(7, 1, ctx, group)));
    assert!(attempt.is_err());
    cleanup_group.shutdown().await;
    fixture.close().await;
}

#[tokio::test]
async fn test_peer_start_initializes_voter_with_peer_id() {
    let (peer, fixture) = peer_with_identity(42, true).await;
    peer.start(far_deadline()).await.unwrap();
    {
        let metrics = peer.raft_group.raft_for_test().metrics();
        let metrics = metrics.borrow();
        assert_eq!(metrics.id, 42);
        assert_eq!(metrics.current_leader, Some(42));
        assert_eq!(
            metrics
                .membership_config
                .voter_ids()
                .collect::<BTreeSet<_>>(),
            BTreeSet::from([42])
        );
    }
    stop_peer(&peer, fixture).await;
}

#[tokio::test]
async fn test_peer_heartbeat_snapshot_matches_raft_state() {
    let (peer, fixture) = peer_with_identity(42, true).await;
    peer.start(far_deadline()).await.unwrap();
    let write = peer
        .txn(
            meta(1),
            far_deadline(),
            create_txn(b"/registry/pods/default/p", b"v"),
        )
        .await
        .unwrap();
    let snapshot = peer.heartbeat_snapshot();
    assert_eq!(snapshot.region_id, 1);
    assert_eq!(snapshot.store_id, 1);
    assert_eq!(snapshot.peer_id, 42);
    assert_eq!(snapshot.leader_id, Some(42));
    assert_eq!(snapshot.leader_store_id, Some(1));
    assert_eq!(snapshot.watermark, write.revision);
    assert_eq!(snapshot.watermark, peer.raft_group.view().watermark());
    stop_peer(&peer, fixture).await;
}

#[tokio::test]
async fn test_peer_without_leader_rejects_write_and_read_barrier() {
    let (peer, fixture) = peer_with_identity(42, true).await;
    let expected = ExecutionError::NotLeader {
        leader_peer_id: None,
        leader_store_id: None,
    };
    let key = b"/registry/pods/default/rejected";

    assert_eq!(
        peer.txn(meta(1), far_deadline(), create_txn(key, b"v"))
            .await
            .unwrap_err(),
        expected
    );
    assert_eq!(
        peer.range(meta(1), far_deadline(), point_range(key))
            .await
            .unwrap_err(),
        expected
    );
    assert_eq!(peer.raft_group.view().watermark(), 0);

    stop_peer(&peer, fixture).await;
}

#[tokio::test]
async fn test_follower_not_leader_preserves_rejection_and_leader_execution() {
    let fixture = SchedulerFixture::start(1).await;
    let first_store = fixture.alloc_id(3).await;
    let peers = vec![
        CommandPeer {
            peer_id: 1,
            store_id: first_store,
        },
        CommandPeer {
            peer_id: 2,
            store_id: first_store + 1,
        },
        CommandPeer {
            peer_id: 3,
            store_id: first_store + 2,
        },
    ];
    let mut nodes = Vec::new();
    let mut servers = Vec::new();
    for member in &peers {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        fixture.register(&store(member.store_id, addr)).await;
        let config = configs();
        let mut store_meta = StoreMeta::new(1, member.store_id);
        store_meta.add_region(Region {
            region_id: 1,
            range: Interval {
                start_key: Bytes::from_static(b"/registry/"),
                end_key: Bytes::from_static(b"/registry0"),
            },
            epoch: RegionEpoch::default(),
            peers: peers.clone(),
        });
        let storage = SharedStorage::open(&config.storage.data_dir).unwrap();
        let snapshots = SnapshotManager::new(config.storage.snap_dir.clone());
        let node = Arc::new(NodeStorage::new_for_test(
            fixture.context(config, store_meta),
            storage,
            snapshots,
        ));
        let (tx, rx) = oneshot::channel::<()>();
        let service = RaftServer::new(RaftService::new(Arc::clone(&node)));
        let task = tokio::spawn(async move {
            TonicServer::builder()
                .add_service(service)
                .serve_with_incoming_shutdown(TcpIncoming::from(listener), async move {
                    let _ = rx.await;
                })
                .await
        });
        nodes.push(node);
        servers.push((tx, task));
    }

    let starts = nodes.iter().map(|node| node.start_single_for_test());
    for result in futures_join_3(starts).await {
        result.unwrap();
    }

    let leader = nodes
        .iter()
        .find(|n| {
            n.replication_peer(1)
                .unwrap()
                .heartbeat_snapshot()
                .leader_id
                == Some(1)
        })
        .unwrap();
    let follower = nodes
        .iter()
        .find(|n| n.replication_peer(1).unwrap().peer_id == 2)
        .unwrap();
    let route = meta(1);
    let key = b"/registry/pods/default/rerouted";
    let expected = ExecutionError::NotLeader {
        leader_peer_id: Some(1),
        leader_store_id: Some(first_store),
    };

    let initial = leader.range(route, point_range(key)).await.unwrap();
    assert!(initial.result.kvs.is_empty());
    assert_eq!(
        follower
            .txn(route, create_txn(key, b"v"))
            .await
            .unwrap_err(),
        expected
    );
    assert_eq!(
        follower.range(route, point_range(key)).await.unwrap_err(),
        expected
    );
    let future = RangeCommand::new(
        Bytes::copy_from_slice(key),
        Bytes::new(),
        RangeOption {
            at_revision: i64::MAX,
            ..RangeOption::default()
        },
    )
    .unwrap();
    let error = follower.range(route, future).await.unwrap_err();
    assert!(matches!(
        error,
        ExecutionError::FutureRevision { requested_revision: i64::MAX, current_revision }
            if current_revision > initial.revision
    ));

    let after_rejection = leader.range(route, point_range(key)).await.unwrap();
    assert!(after_rejection.result.kvs.is_empty());
    assert!(after_rejection.revision > initial.revision);
    let written = leader.txn(route, create_txn(key, b"v")).await.unwrap();
    assert_eq!(written.result, TxnResult::AppliedPut);
    assert!(written.revision > after_rejection.revision);
    let read = leader.range(route, point_range(key)).await.unwrap();
    assert_eq!(read.result.kvs.len(), 1);
    assert_eq!(read.result.kvs[0].value.as_deref(), Some(b"v".as_slice()));
    assert_eq!(read.revision, written.revision);

    for node in &nodes {
        node.begin_stop_for_test();
    }
    fixture.close().await;
    for node in &nodes {
        node.stop().await.unwrap();
    }
    for (tx, task) in servers {
        let _ = tx.send(());
        task.await.unwrap().unwrap();
    }
}

async fn futures_join_3<F: Future>(mut iter: impl Iterator<Item = F>) -> [F::Output; 3] {
    let f0 = iter.next().unwrap();
    let f1 = iter.next().unwrap();
    let f2 = iter.next().unwrap();
    let (r0, r1, r2) = tokio::join!(f0, f1, f2);
    [r0, r1, r2]
}

#[tokio::test]
async fn test_peer_start_uses_initialization_state() {
    let (peer, fixture) = peer_with_identity(42, true).await;
    peer.start(far_deadline()).await.unwrap();
    let membership = peer.raft_group.view().membership().clone();
    peer.start(far_deadline()).await.unwrap();
    assert_eq!(peer.raft_group.view().membership(), &membership);
    stop_peer(&peer, fixture).await;

    let (joining, join_fixture) = peer_with_identity(7, false).await;
    let error = joining
        .start(Instant::now() + Duration::from_millis(80))
        .await
        .unwrap_err();
    assert!(matches!(
        error,
        RaftStartError::MembershipWait { peer_id: 7, .. } | RaftStartError::Deadline { peer_id: 7 }
    ));
    assert!(
        joining
            .raft_group
            .raft_for_test()
            .metrics()
            .borrow()
            .membership_config
            .log_id()
            .is_none()
    );
    stop_peer(&joining, join_fixture).await;
}

#[tokio::test]
async fn test_peer_stop_reports_expected_stop() {
    let (peer, fixture) = peer_with_identity(42, true).await;
    peer.start(far_deadline()).await.unwrap();
    peer.stop().await.unwrap();
    assert_eq!(
        peer.core_stop_reason().await,
        Some(openraft::error::Fatal::Stopped)
    );
    peer.close();
    fixture.close().await;
}

#[tokio::test]
async fn test_close_rejects_new_admissions() {
    let (peer, fixture) = peer().await;
    peer.close();
    peer.close();
    let key = b"/registry/pods/default/closed";
    let closed = ExecutionError::NotAdmitted {
        diagnostic: Some(Arc::from("peer execution is closed to new admissions")),
    };
    let write = peer
        .txn(meta(1), far_deadline(), create_txn(key, b"v"))
        .await
        .unwrap_err();
    assert_eq!(write, closed);
    let read = peer
        .range(meta(1), far_deadline(), point_range(key))
        .await
        .unwrap_err();
    assert_eq!(
        read,
        ExecutionError::ReadUnavailable {
            diagnostic: Some(Arc::from("peer execution is closed to new admissions")),
        }
    );
    stop_peer(&peer, fixture).await;
}

#[tokio::test]
async fn test_close_rejects_queued_work_before_admission() {
    let (peer, fixture) = peer_with_identity(42, true).await;
    let key = b"/registry/pods/default/queued";
    let mut pending = Vec::new();
    for _ in 0..4 {
        pending.push(tokio::spawn({
            let peer = peer.clone();
            async move {
                peer.txn(meta(1), far_deadline(), create_txn(key, b"v"))
                    .await
                    .map(|_| ())
            }
        }));
    }
    for _ in 0..2 {
        pending.push(tokio::spawn({
            let peer = peer.clone();
            async move {
                peer.range(meta(1), far_deadline(), point_range(key))
                    .await
                    .map(|_| ())
            }
        }));
    }
    tokio::task::yield_now().await;
    peer.close();
    for handle in pending {
        let result = tokio::time::timeout(Duration::from_secs(10), handle)
            .await
            .unwrap()
            .unwrap();
        let error = result.unwrap_err();
        assert!(matches!(
            error,
            ExecutionError::NotLeader { .. }
                | ExecutionError::NotAdmitted { .. }
                | ExecutionError::ReadUnavailable { .. }
                | ExecutionError::OutcomeUnknown { .. }
        ));
    }
    assert_eq!(peer.raft_group.view().watermark(), 0);
    let write = peer
        .txn(meta(1), far_deadline(), create_txn(key, b"v"))
        .await
        .unwrap_err();
    assert_eq!(
        write,
        ExecutionError::NotAdmitted {
            diagnostic: Some(Arc::from("peer execution is closed to new admissions")),
        }
    );
    stop_peer(&peer, fixture).await;
}

#[tokio::test]
async fn test_close_lets_admitted_work_settle_with_real_results() {
    let (peer, fixture) = peer().await;
    let mut pending = Vec::new();
    for index in 0..8 {
        pending.push(tokio::spawn({
            let peer = peer.clone();
            async move {
                peer.txn(
                    meta(1),
                    far_deadline(),
                    create_txn(
                        format!("/registry/pods/default/settle-{index}").as_bytes(),
                        b"v",
                    ),
                )
                .await
            }
        }));
    }
    tokio::time::timeout(Duration::from_secs(2), async {
        while peer.raft_group.view().watermark() == 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .ok();
    peer.close();
    let mut revisions = Vec::new();
    for handle in pending {
        let result = tokio::time::timeout(Duration::from_secs(10), handle)
            .await
            .unwrap()
            .unwrap();
        match result {
            Ok(outcome) => revisions.push(outcome.revision),
            Err(ExecutionError::NotAdmitted { .. }) => {}
            Err(error) => panic!("close must not corrupt admitted work: {error}"),
        }
    }
    revisions.sort_unstable();
    revisions.dedup();
    let watermark = peer.raft_group.view().watermark();
    assert!(watermark >= 2, "at least one write must have been admitted");
    assert_eq!(revisions.last().copied().unwrap_or(0), watermark);
    stop_peer(&peer, fixture).await;
}

#[tokio::test]
async fn test_persisted_member_store_mismatch() {
    let fixture = SchedulerFixture::start(1).await;
    let ctx = ctx_with_region(1, b"/registry/", b"/registry0", true, &fixture);
    let group = raft_group_with(&ctx.addresses).await;
    group
        .raft_for_test()
        .initialize(std::collections::BTreeMap::from([(
            1,
            CommandPeer {
                peer_id: 1,
                store_id: 2,
            },
        )]))
        .await
        .unwrap();
    group
        .raft_for_test()
        .wait(Some(Duration::from_secs(5)))
        .metrics(
            |metrics| {
                metrics
                    .membership_config
                    .membership()
                    .get_node(&1)
                    .is_some_and(|peer| peer.store_id == 2)
            },
            "membership published",
        )
        .await
        .unwrap();
    let rejected = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        Peer::new(1, 1, ctx, group.clone())
    }));
    assert!(rejected.is_err());
    group.shutdown().await;
    fixture.close().await;
}
