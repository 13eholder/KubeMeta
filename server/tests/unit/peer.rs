use std::collections::BTreeSet;
use std::future::Future;
use std::task::Poll;
use std::time::Duration;

use bytes::Bytes;
use tokio::sync::watch;

use super::execution::{AdmissionGate, WriteStage};
use super::*;
use crate::command::{
    Peer as CommandPeer, PutCommand, RangeCommand, RangeOption, RegionEpoch, TxnFailure, TxnOption,
    TxnResult, TxnSuccess, allocate_revision,
};
use crate::context::{NodeContext, StoreMeta};
use crate::node::test_support::{TsoFixture, configs, raft_group, tso_fixture, unique_dir};
use crate::raft::{SnapshotManager, create_raft};
use crate::storage::SharedStorage;

fn create_txn(key: &[u8], value: &[u8]) -> TxnCommand {
    TxnCommand {
        key: Bytes::copy_from_slice(key),
        option: TxnOption::IfModRevision(0),
        success: TxnSuccess::Put(PutCommand {
            value: Bytes::copy_from_slice(value),
            lease_id: 0,
        }),
        failure: TxnFailure::ReadCurrent,
    }
}

fn meta(region_id: u64) -> RegionContext {
    RegionContext {
        region_id,
        epoch: RegionEpoch::default(),
    }
}

fn far_deadline() -> Instant {
    Instant::now() + Duration::from_secs(60)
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

/// 经公开添加 API 建立的单 Region 共享上下文；Region 范围由调用方给定。
fn ctx_with_region(
    peer_id: u64,
    start: &[u8],
    end: &[u8],
    single_peer: bool,
    scheduler: crate::context::SchedulerHandle,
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
    store_meta.add_region(crate::command::Region {
        region_id: 1,
        range: crate::command::Interval {
            start_key: Bytes::copy_from_slice(start),
            end_key: Bytes::copy_from_slice(end),
        },
        epoch: crate::command::RegionEpoch::default(),
        peers,
    });
    Arc::new(NodeContext {
        config,
        store_meta,
        scheduler,
    })
}

async fn peer_over(ctx: Arc<NodeContext>) -> (Peer, Arc<TaskSet>) {
    let tasks = Arc::new(TaskSet::new());
    let peer = Peer::new(1, 1, ctx, raft_group().await, Arc::clone(&tasks));
    peer.start(far_deadline()).await.unwrap();
    (peer, tasks)
}

async fn peer() -> (Peer, Arc<TaskSet>, TsoFixture) {
    let fixture = tso_fixture(1).await;
    let (peer, tasks) = peer_over(ctx_with_region(
        1,
        b"/registry/",
        b"/registry0",
        true,
        fixture.scheduler_handle(),
    ))
    .await;
    (peer, tasks, fixture)
}

async fn peer_with_identity(peer_id: u64, single_peer: bool) -> (Peer, Arc<TaskSet>, TsoFixture) {
    let fixture = tso_fixture(1).await;
    let ctx = ctx_with_region(
        peer_id,
        b"/registry/",
        b"/registry0",
        single_peer,
        fixture.scheduler_handle(),
    );
    let config = configs();
    let storage = SharedStorage::open(&unique_dir("raft")).unwrap();
    let snapshot_manager = SnapshotManager::new(config.storage.snap_dir.clone());
    let raft_group = create_raft(
        peer_id,
        1,
        1,
        &snapshot_manager,
        &config.raft,
        &storage,
        &ctx.scheduler,
    )
    .await
    .unwrap();
    let tasks = Arc::new(TaskSet::new());
    (
        Peer::new(peer_id, 1, ctx, raft_group, Arc::clone(&tasks)),
        tasks,
        fixture,
    )
}

async fn stop_peer(peer: &Peer, tasks: &TaskSet, fixture: TsoFixture) {
    peer.close();
    fixture.close().await;
    tasks.close_external_producers();
    peer.stop().await.unwrap();
    tasks.wait().await.unwrap();
}

#[tokio::test]
async fn test_peer_mismatched_region() {
    let (peer, tasks, fixture) = peer().await;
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
    stop_peer(&peer, &tasks, fixture).await;
}

/// 范围门禁：[a, m) 的边界与越界形状；拒绝写不推进 revision。
#[tokio::test]
async fn test_region_bounds() {
    let fixture = tso_fixture(1).await;
    let (peer, tasks) = peer_over(ctx_with_region(
        1,
        b"/registry/pods/default/a",
        b"/registry/pods/default/m",
        true,
        fixture.scheduler_handle(),
    ))
    .await;

    // 左边界接受：key == start。
    let boundary = peer
        .txn(
            meta(1),
            far_deadline(),
            create_txn(b"/registry/pods/default/a", b"v"),
        )
        .await
        .unwrap();
    assert!(matches!(boundary.result, TxnResult::AppliedPut(_)));
    let base = boundary.revision;

    // 越界写：右边界点与起点之前的 key 均拒绝。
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

    // 区间终点等于右界接受。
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

    // 越界区间拒绝：上界超出右界、下界先于左界、右边界点读。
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

    // 拒绝写后数据与 revision 未变。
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
    stop_peer(&peer, &tasks, fixture).await;
}

/// 未来 revision 在读取前拒绝；错误携带真实 requested/current 值，视图不变。
#[tokio::test]
async fn test_peer_future_revision_reports_real_values() {
    let (peer, tasks, fixture) = peer().await;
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

    // 拒绝未来读不改变视图与数据。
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
    stop_peer(&peer, &tasks, fixture).await;
}

#[tokio::test]
async fn test_peer_dropped_read_member_does_not_cancel_batch_member() {
    let (peer, tasks, fixture) = peer().await;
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
    stop_peer(&peer, &tasks, fixture).await;
}

#[tokio::test]
async fn test_peer_concurrent_writes_and_noop_use_ordered_revisions() {
    let (peer, tasks, fixture) = peer().await;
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
                success: TxnSuccess::Put(PutCommand {
                    value: Bytes::from_static(b"new"),
                    lease_id: 0,
                }),
                failure: TxnFailure::ReadCurrent,
            },
        )
        .await
        .unwrap();
    assert_eq!(no_op.revision, 5);
    assert!(!matches!(no_op.result, TxnResult::AppliedPut(_)));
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
    stop_peer(&peer, &tasks, fixture).await;
}

#[tokio::test]
async fn test_peer_empty_latest_range_advances_watermark_and_negative_is_empty() {
    let fixture = tso_fixture(1).await;
    let revision_tx = fixture.client();
    allocate_revision(
        &revision_tx,
        std::num::NonZeroU32::new(3).unwrap(),
        0,
        far_deadline(),
    )
    .await
    .unwrap();
    let (peer, tasks) = peer_over(ctx_with_region(
        1,
        b"/registry/",
        b"/registry0",
        true,
        fixture.scheduler_handle(),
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
    stop_peer(&peer, &tasks, fixture).await;
}

#[tokio::test]
async fn test_peer_historical_range_filters_newer_versions_from_loaded_view() {
    let (peer, tasks, fixture) = peer().await;
    let created = peer
        .txn(
            meta(1),
            far_deadline(),
            create_txn(b"/registry/pods/default/p", b"v"),
        )
        .await
        .unwrap();
    let revision_tx = fixture.client();
    allocate_revision(
        &revision_tx,
        std::num::NonZeroU32::new(3).unwrap(),
        0,
        far_deadline(),
    )
    .await
    .unwrap();
    let updated = peer
        .txn(
            meta(1),
            far_deadline(),
            TxnCommand {
                key: Bytes::copy_from_slice(b"/registry/pods/default/p"),
                option: TxnOption::IfModRevision(created.revision),
                success: TxnSuccess::Put(PutCommand {
                    value: Bytes::from_static(b"new"),
                    lease_id: 0,
                }),
                failure: TxnFailure::ReadCurrent,
            },
        )
        .await
        .unwrap();
    assert!(matches!(updated.result, TxnResult::AppliedPut(_)));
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
    stop_peer(&peer, &tasks, fixture).await;
}

#[tokio::test]
async fn test_peer_expired_write_does_not_consume_revision() {
    let (peer, tasks, fixture) = peer().await;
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
    stop_peer(&peer, &tasks, fixture).await;
}

#[tokio::test]
async fn test_peer_new_rejects_identity_mismatch() {
    let ctx = ctx_with_region(
        1,
        b"/registry/",
        b"/registry0",
        true,
        crate::context::test_scheduler_handle(),
    );
    let group = raft_group().await;
    let cleanup_group = group.clone();
    let attempt = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        Peer::new(7, 1, ctx, group, Arc::new(TaskSet::new()))
    }));
    assert!(attempt.is_err());
    cleanup_group.shutdown().await;
}

#[tokio::test]
async fn test_peer_start_initializes_voter_with_peer_id() {
    let (peer, tasks, fixture) = peer_with_identity(42, true).await;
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
    stop_peer(&peer, &tasks, fixture).await;
}

#[tokio::test]
async fn test_peer_heartbeat_snapshot_matches_raft_state() {
    let (peer, tasks, fixture) = peer_with_identity(42, true).await;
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
    {
        let metrics = peer.raft_group.raft_for_test().metrics();
        let metrics = metrics.borrow();
        assert_eq!(snapshot.region_id, 1);
        assert_eq!(snapshot.start_key, Bytes::from_static(b"/registry/"));
        assert_eq!(snapshot.end_key, Bytes::from_static(b"/registry0"));
        assert_eq!(snapshot.peer_id, 42);
        assert_eq!(snapshot.epoch, RegionEpoch::default());
        assert_eq!(snapshot.leader_id, Some(42));
        assert_eq!(snapshot.leader_id, metrics.current_leader);
        assert_eq!(snapshot.leader_term, metrics.current_term);
        assert_eq!(snapshot.leader_term, write.raft_term);
        assert_eq!(
            snapshot.peers,
            vec![CommandPeer {
                peer_id: 42,
                store_id: snapshot.peers[0].store_id,
            }]
        );
        assert_eq!(snapshot.leader_store_id, Some(snapshot.peers[0].store_id));
    }
    assert_eq!(snapshot.watermark, write.revision);
    assert_eq!(snapshot.watermark, peer.raft_group.view().watermark());
    stop_peer(&peer, &tasks, fixture).await;
}

#[tokio::test]
async fn test_peer_without_leader_rejects_write_and_read_barrier() {
    let (peer, tasks, fixture) = peer_with_identity(42, true).await;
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

    stop_peer(&peer, &tasks, fixture).await;
}

#[tokio::test]
async fn test_follower_not_leader_preserves_rejection_and_leader_execution() {
    use crate::server::test_support::formed_nodes;

    let cluster = formed_nodes(2).await;
    let leader = &cluster.nodes[0].node;
    let follower = &cluster.nodes[1].node;
    let route = meta(1);
    let key = b"/registry/pods/default/rerouted";
    let expected = ExecutionError::NotLeader {
        leader_peer_id: Some(1),
        leader_store_id: Some(10),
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
    assert!(matches!(written.result, TxnResult::AppliedPut(_)));
    assert!(written.revision > after_rejection.revision);
    let read = leader.range(route, point_range(key)).await.unwrap();
    assert_eq!(read.result.kvs.len(), 1);
    assert_eq!(read.result.kvs[0].value.as_deref(), Some(b"v".as_slice()));
    assert_eq!(read.revision, written.revision);

    cluster.stop().await;
}

#[tokio::test]
async fn test_peer_start_uses_initialization_state() {
    let (peer, tasks, fixture) = peer_with_identity(42, true).await;
    peer.start(far_deadline()).await.unwrap();
    let membership = peer.raft_group.view().membership().clone();
    peer.start(far_deadline()).await.unwrap();
    assert_eq!(peer.raft_group.view().membership(), &membership);
    stop_peer(&peer, &tasks, fixture).await;

    let (joining, join_tasks, join_fixture) = peer_with_identity(7, false).await;
    let error = joining
        .start(Instant::now() + Duration::from_millis(80))
        .await
        .unwrap_err();
    assert!(matches!(
        error,
        RaftStartError::LeaderWait(_) | RaftStartError::Deadline { peer_id: 7 }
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
    stop_peer(&joining, &join_tasks, join_fixture).await;
}

/// stop 停止本组并核对可观察停止原因：预期 Fatal::Stopped 豁免为 Ok。
#[tokio::test]
async fn test_peer_stop_reports_expected_stop() {
    let (peer, tasks, fixture) = peer_with_identity(42, true).await;
    peer.start(far_deadline()).await.unwrap();
    peer.stop().await.unwrap();
    assert_eq!(
        peer.core_stop_reason().await,
        Some(openraft::error::Fatal::Stopped)
    );
    peer.close();
    fixture.close().await;
    tasks.close_external_producers();
    tasks.wait().await.unwrap();
}

/// close 后新的写读确定拒绝，重复 close 幂等。
#[tokio::test]
async fn test_close_rejects_new_admissions() {
    let (peer, tasks, fixture) = peer().await;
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
    stop_peer(&peer, &tasks, fixture).await;
}

/// close 与入队/接纳竞争：leaderless 组上已离队未接纳的工作确定不提交，
/// 已接纳工作按真实结果结清（NotLeader），close 后新请求确定拒绝。
#[tokio::test]
async fn test_close_rejects_queued_work_before_admission() {
    let (peer, tasks, fixture) = peer_with_identity(42, true).await;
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
    stop_peer(&peer, &tasks, fixture).await;
}

/// 已 admission 的写按真实结果结清：close 与真实提交并发时，成功结果
/// revision 唯一且发布视图一致，permit 不提前释放（无悬挂请求）。
#[tokio::test]
async fn test_close_lets_admitted_work_settle_with_real_results() {
    let (peer, tasks, fixture) = peer().await;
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
    stop_peer(&peer, &tasks, fixture).await;
}

#[test]
fn test_admission_gate_rejects_waiting_to_admitting_after_close() {
    let gate = AdmissionGate::new();
    let (admitted_stage, admitted_rx) = watch::channel(WriteStage::Waiting);
    assert!(gate.begin_admission(&admitted_stage).unwrap());
    assert_eq!(*admitted_rx.borrow(), WriteStage::Admitting);
    gate.close();
    assert_eq!(*admitted_rx.borrow(), WriteStage::Admitting);
    let (waiting_stage, waiting_rx) = watch::channel(WriteStage::Waiting);
    assert!(matches!(
        gate.begin_admission(&waiting_stage).unwrap_err(),
        ExecutionError::NotAdmitted { .. }
    ));
    assert_eq!(*waiting_rx.borrow(), WriteStage::Waiting);
}

#[test]
fn test_admission_gate_blocks_revision_reject_reentry_after_close() {
    let gate = AdmissionGate::new();
    let (reentered_stage, reentered_rx) = watch::channel(WriteStage::InFlight);
    assert!(gate.reenter_waiting(&reentered_stage));
    assert_eq!(*reentered_rx.borrow(), WriteStage::Waiting);
    gate.close();
    let (blocked_stage, blocked_rx) = watch::channel(WriteStage::InFlight);
    assert!(!gate.reenter_waiting(&blocked_stage));
    assert_eq!(*blocked_rx.borrow(), WriteStage::InFlight);
}

#[tokio::test]
async fn test_persisted_member_store_mismatch() {
    let ctx = ctx_with_region(
        1,
        b"/registry/",
        b"/registry0",
        true,
        crate::context::test_scheduler_handle(),
    );
    let group = raft_group().await;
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
    let tasks = Arc::new(TaskSet::new());
    let rejected = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        Peer::new(1, 1, ctx, group.clone(), Arc::clone(&tasks))
    }));
    assert!(rejected.is_err());
    tasks.close_external_producers();
    group.shutdown().await;
    tasks.wait().await.unwrap();
}
