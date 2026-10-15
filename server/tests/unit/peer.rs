use std::collections::BTreeSet;
use std::future::Future;
use std::task::Poll;
use std::time::Duration;

use bytes::Bytes;

use super::*;
use crate::command::{
    PutCommand, RangeCommand, RangeOption, RegionEpoch, TxnFailure, TxnOption, TxnResult,
    TxnSuccess,
};
use crate::node::test_support::{configs, raft_group, tso_fixture, unique_dir, TsoFixture};
use crate::node::{GlobalCtx, RegionMeta, StoreMeta};
use crate::raft::{SharedStorage, create_raft};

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

fn meta(region_id: u64) -> CommandMeta {
    CommandMeta {
        region_id,
        epoch: RegionEpoch::initial(),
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
fn ctx_with_region(peer_id: u64, start: &[u8], end: &[u8]) -> Arc<GlobalCtx> {
    let config = configs();
    let mut store_meta = StoreMeta::new(1, 1);
    store_meta.add_region(
        1,
        RegionMeta::interval(
            Bytes::copy_from_slice(start),
            Bytes::copy_from_slice(end),
            peer_id,
        ),
    );
    Arc::new(GlobalCtx { config, store_meta })
}

async fn peer_over(ctx: Arc<GlobalCtx>, tso: TsoClient) -> Peer {
    let peer = Peer::new(1, 1, ctx, raft_group().await, tso);
    peer.start().await.unwrap();
    peer
}

async fn peer() -> (Peer, TsoFixture) {
    let fixture = tso_fixture(1).await;
    let peer = peer_over(
        ctx_with_region(1, b"/registry/", b"/registry0"),
        fixture.client(),
    )
    .await;
    (peer, fixture)
}

async fn peer_with_identity(peer_id: u64) -> (Peer, TsoFixture) {
    let fixture = tso_fixture(1).await;
    let ctx = ctx_with_region(peer_id, b"/registry/", b"/registry0");
    let storage = SharedStorage::open(&unique_dir("raft")).unwrap();
    let raft_group = create_raft(peer_id, 1, &storage).await.unwrap();
    (
        Peer::new(peer_id, 1, ctx, raft_group, fixture.client()),
        fixture,
    )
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
        PeerError::RegionMismatch {
            requested_region_id: 2,
            actual_region_id: 1,
        }
    );
    fixture.close().await;
}

/// 范围门禁：[a, m) 的边界与越界形状；拒绝写不推进 revision。
#[tokio::test]
async fn test_region_bounds() {
    let fixture = tso_fixture(1).await;
    let peer = peer_over(
        ctx_with_region(
            1,
            b"/registry/pods/default/a",
            b"/registry/pods/default/m",
        ),
        fixture.client(),
    )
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
    assert_eq!(right, PeerError::KeyOutOfRegion);
    let before = peer
        .txn(
            meta(1),
            far_deadline(),
            create_txn(b"/registry/pods/default/0", b"x"),
        )
        .await
        .unwrap_err();
    assert_eq!(before, PeerError::KeyOutOfRegion);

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
    assert_eq!(crossing, PeerError::KeyOutOfRegion);
    let undercut = peer
        .range(
            meta(1),
            far_deadline(),
            bounded_range(b"/registry/pods/default/0", b"/registry/pods/default/m"),
        )
        .await
        .unwrap_err();
    assert_eq!(undercut, PeerError::KeyOutOfRegion);
    let at_end = peer
        .range(
            meta(1),
            far_deadline(),
            point_range(b"/registry/pods/default/m"),
        )
        .await
        .unwrap_err();
    assert_eq!(at_end, PeerError::KeyOutOfRegion);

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
    fixture.close().await;
}

/// 未来 revision 在读取前拒绝；错误携带真实 requested/current 值，视图不变。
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
        PeerError::FutureRevision {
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
    fixture.close().await;
}

#[tokio::test]
async fn test_peer_dropped_read_member_does_not_cancel_batch_member() {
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
    fixture.close().await;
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
    fixture.close().await;
}

#[tokio::test]
async fn test_peer_empty_latest_range_advances_watermark_and_negative_is_empty() {
    let fixture = tso_fixture(1).await;
    fixture
        .client()
        .allocate(
            std::num::NonZeroU32::new(3).unwrap(),
            0,
            far_deadline(),
        )
        .await
        .unwrap();
    let peer = peer_over(
        ctx_with_region(1, b"/registry/", b"/registry0"),
        fixture.client(),
    )
    .await;
    let latest = peer
        .range(meta(1), far_deadline(), point_range(b"/registry/pods/default/p"))
        .await
        .unwrap();
    assert_eq!(latest.revision, 4);
    assert!(latest.result.kvs.is_empty());
    assert_eq!(peer.raft_group.reader().load().watermark(), 4);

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
    fixture.close().await;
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
    fixture
        .client()
        .allocate(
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
    fixture.close().await;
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
    assert!(matches!(expired, PeerError::Unavailable { .. }));
    let write = peer
        .txn(
            meta(1),
            far_deadline(),
            create_txn(b"/registry/pods/default/p", b"v"),
        )
        .await
        .unwrap();
    assert_eq!(write.revision, 2);
    fixture.close().await;
}

#[tokio::test]
#[should_panic(expected = "peer identity mismatch")]
async fn test_peer_new_rejects_identity_mismatch() {
    let ctx = ctx_with_region(1, b"/registry/", b"/registry0");
    let fixture = tso_fixture(1).await;
    let _ = Peer::new(7, 1, ctx, raft_group().await, fixture.client());
}

#[tokio::test]
#[should_panic(expected = "peer identity mismatch")]
async fn test_peer_start_rejects_identity_mismatch() {
    let ctx = ctx_with_region(9, b"/registry/", b"/registry0");
    let fixture = tso_fixture(1).await;
    let execution = Arc::new(PeerExecution::new(
        ctx.config.node.admission_permits,
        fixture.client(),
    ));
    let peer = Peer {
        region_id: 1,
        peer_id: 1,
        ctx,
        raft_group: raft_group().await,
        execution,
    };
    peer.start().await.unwrap();
}

#[tokio::test]
async fn test_peer_start_initializes_voter_with_peer_id() {
    let (peer, fixture) = peer_with_identity(42).await;
    peer.start().await.unwrap();
    {
        let metrics = peer.raft_group.raft().metrics();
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
    fixture.close().await;
}

#[tokio::test]
async fn test_peer_heartbeat_snapshot_matches_raft_state() {
    let (peer, fixture) = peer_with_identity(42).await;
    peer.start().await.unwrap();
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
        let metrics = peer.raft_group.raft().metrics();
        let metrics = metrics.borrow();
        assert_eq!(snapshot.region_id, 1);
        assert_eq!(snapshot.peer_id, 42);
        assert_eq!(snapshot.epoch, RegionEpoch::initial());
        assert_eq!(snapshot.leader_id, Some(42));
        assert_eq!(snapshot.leader_id, metrics.current_leader);
        assert_eq!(snapshot.leader_term, metrics.current_term);
        assert_eq!(snapshot.leader_term, write.raft_term);
        assert_eq!(snapshot.leader_last_log_index, metrics.last_log_index);
    }
    let applied = peer.raft_group.reader().load().last_applied().unwrap();
    assert_eq!(snapshot.watermark, applied.index as i64);
    fixture.close().await;
}
