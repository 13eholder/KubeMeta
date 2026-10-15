use std::collections::BTreeSet;
use std::time::Duration;

use bytes::Bytes;

use super::*;
use crate::command::{
    PutCommand, RangeCommand, RangeOption, RegionEpoch, TxnFailure, TxnOption, TxnResult,
    TxnSuccess,
};
use crate::node::test_support::{configs, raft_group, unique_dir};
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

async fn peer_over(ctx: Arc<GlobalCtx>) -> Peer {
    let peer = Peer::new(1, 1, ctx, raft_group().await);
    peer.start().await.unwrap();
    peer
}

async fn peer() -> Peer {
    peer_over(ctx_with_region(1, b"/registry/", b"/registry0")).await
}

async fn peer_with_identity(peer_id: u64) -> Peer {
    let ctx = ctx_with_region(peer_id, b"/registry/", b"/registry0");
    let storage = SharedStorage::open(&unique_dir("raft")).unwrap();
    let raft_group = create_raft(peer_id, 1, &storage).await.unwrap();
    Peer::new(peer_id, 1, ctx, raft_group)
}

#[tokio::test]
async fn test_peer_mismatched_region() {
    let peer = peer().await;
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
}

/// 范围门禁：[a, m) 的边界与越界形状；拒绝写不推进 revision。
#[tokio::test]
async fn test_region_bounds() {
    let peer = peer_over(ctx_with_region(
        1,
        b"/registry/pods/default/a",
        b"/registry/pods/default/m",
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
}

/// 未来 revision 在读取前拒绝；错误携带真实 requested/current 值，视图不变。
#[tokio::test]
async fn test_peer_future_revision_reports_real_values() {
    let peer = peer().await;
    let created = peer
        .txn(
            meta(1),
            far_deadline(),
            create_txn(b"/registry/pods/default/p", b"v"),
        )
        .await
        .unwrap();
    assert_eq!(created.revision, 1);

    let future = peer
        .range(
            meta(1),
            far_deadline(),
            RangeCommand::new(
                Bytes::copy_from_slice(b"/registry/pods/default/p"),
                Bytes::new(),
                RangeOption {
                    at_revision: 2,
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
            requested_revision: 2,
            current_revision: 1,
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
    assert_eq!(current.revision, 1);
    assert_eq!(current.result.kvs.len(), 1);
    assert_eq!(
        current.result.kvs[0].value.as_deref(),
        Some(b"v".as_slice())
    );
}

#[tokio::test]
#[should_panic(expected = "peer identity mismatch")]
async fn test_peer_new_rejects_identity_mismatch() {
    let ctx = ctx_with_region(1, b"/registry/", b"/registry0");
    let _ = Peer::new(7, 1, ctx, raft_group().await);
}

#[tokio::test]
#[should_panic(expected = "peer identity mismatch")]
async fn test_peer_start_rejects_identity_mismatch() {
    let ctx = ctx_with_region(9, b"/registry/", b"/registry0");
    let permits = Arc::new(Semaphore::new(ctx.config.node.admission_permits));
    let peer = Peer {
        region_id: 1,
        peer_id: 1,
        ctx,
        raft_group: raft_group().await,
        permits,
    };
    peer.start().await.unwrap();
}

#[tokio::test]
async fn test_peer_start_initializes_voter_with_peer_id() {
    let peer = peer_with_identity(42).await;
    peer.start().await.unwrap();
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

#[tokio::test]
async fn test_peer_heartbeat_snapshot_matches_raft_state() {
    let peer = peer_with_identity(42).await;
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
    let applied = peer.raft_group.reader().load().last_applied().unwrap();
    assert_eq!(snapshot.watermark, applied.index as i64);
}
