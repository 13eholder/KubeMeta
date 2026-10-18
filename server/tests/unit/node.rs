use std::time::Duration;

use bytes::Bytes;
use tokio::time::Instant;

use super::*;
use crate::command::{
    PutCommand, RangeOption, RegionEpoch, TxnFailure, TxnOption, TxnResult, TxnSuccess,
};
use crate::peer::PeerError;

fn far_deadline() -> Instant {
    Instant::now() + Duration::from_secs(60)
}

fn route(region_id: u64) -> CommandMeta {
    CommandMeta {
        region_id,
        epoch: RegionEpoch::initial(),
    }
}

fn context_with_regions(regions: &[(u64, &[u8], &[u8])]) -> Arc<GlobalCtx> {
    let config = test_support::configs();
    let mut store_meta = StoreMeta::new(1, 1);
    for &(region_id, start, end) in regions {
        store_meta.add_region(
            region_id,
            RegionMeta::interval(
                Bytes::copy_from_slice(start),
                Bytes::copy_from_slice(end),
                region_id,
            ),
        );
    }
    Arc::new(GlobalCtx { config, store_meta })
}

fn node_with_context(ctx: Arc<GlobalCtx>, tso: crate::scheduler::TsoClient) -> Arc<NodeStorage> {
    let storage = SharedStorage::open(&ctx.config.storage.data_dir).unwrap();
    Arc::new(NodeStorage::new(ctx, storage, tso))
}

fn put_txn(key: Bytes, value: &[u8]) -> TxnCommand {
    TxnCommand {
        key,
        option: TxnOption::IfModRevision(0),
        success: TxnSuccess::Put(PutCommand {
            value: Bytes::copy_from_slice(value),
            lease_id: 0,
        }),
        failure: TxnFailure::ReadCurrent,
    }
}

#[tokio::test]
async fn test_reinitialized_region_returns_native_start_error() {
    let ctx = context_with_regions(&[(1, b"a", b"m")]);
    let fixture = crate::node::test_support::tso_fixture(1).await;
    let node = node_with_context(ctx, fixture.client());
    let first = node.create_peer(1).await.unwrap();
    first.start(far_deadline()).await.unwrap();
    let error = first.start(far_deadline()).await.unwrap_err();
    let RaftStartError::Initialize(initialize) = error else {
        panic!("expected native initialize error, got {error:?}");
    };
    assert!(matches!(
        initialize.api_error(),
        Some(openraft::error::InitializeError::NotAllowed(_))
    ));
    fixture.close().await;
}

#[tokio::test]
#[should_panic(expected = "already registered an inbound raft instance")]
async fn test_duplicate_raft_registration() {
    let ctx = context_with_regions(&[(1, b"a", b"m")]);
    let fixture = crate::node::test_support::tso_fixture(1).await;
    let node = node_with_context(ctx, fixture.client());
    let _ = node.create_peer(1).await.unwrap();
    let _ = node.create_peer(1).await.unwrap();
}
/// 创建/启动/登记分离：空节点与已创建未登记均不可路由，
/// 显式启动后登记，真实写读成功。
#[tokio::test]
async fn test_peer_registration_visibility() {
    let config = test_support::configs();
    let mut store_meta = StoreMeta::new(1, 1);
    store_meta.add_region(
        1,
        RegionMeta::interval(
            Bytes::from_static(b"/registry/"),
            Bytes::from_static(b"/registry0"),
            1,
        ),
    );
    let ctx = Arc::new(GlobalCtx { config, store_meta });
    let fixture = crate::node::test_support::tso_fixture(1).await;
    let storage = SharedStorage::open(&ctx.config.storage.data_dir).unwrap();
    let node = NodeStorage::new(Arc::clone(&ctx), storage, fixture.client());

    // 未描述的 Region 不能创建：fail-fast 发生在创建 Raft/触碰 DB 之前，
    // 捕获 panic 后同一节点仍可继续装配。
    let mut attempt = std::pin::pin!(node.create_peer(2));
    let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let mut context = std::task::Context::from_waker(std::task::Waker::noop());
        std::future::Future::poll(attempt.as_mut(), &mut context)
    }));
    assert!(outcome.is_err(), "undescribed region must fail fast");

    let command = put_txn(Bytes::copy_from_slice(b"/registry/pods/default/p"), b"v");
    // 元数据已描述但节点为空：请求不可达，是精确的注册 miss。
    assert_eq!(
        node.txn(route(1), command.clone()).await.unwrap_err(),
        PeerError::RegionNotFound { region_id: 1 }
    );
    // 已创建未登记：仍不可达。
    let peer = node.create_peer(1).await.unwrap();
    assert_eq!(
        node.txn(route(1), command.clone()).await.unwrap_err(),
        PeerError::RegionNotFound { region_id: 1 }
    );
    // 创建不隐式启动；显式 start 成功后才登记。
    peer.start(far_deadline()).await.unwrap();
    node.add_peer(&peer);
    let write = node.txn(route(1), command).await.unwrap();
    assert!(matches!(write.result, TxnResult::AppliedPut(_)));
    let read = node
        .range(
            route(1),
            RangeCommand::new(
                Bytes::copy_from_slice(b"/registry/pods/default/p"),
                Bytes::new(),
                RangeOption::default(),
            )
            .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(read.result.kvs.len(), 1);
    assert_eq!(read.result.kvs[0].value.as_deref(), Some(b"v".as_slice()));
    fixture.close().await;
}

#[tokio::test]
async fn test_multiple_regions_isolated() {
    let config = test_support::configs();
    let mut store_meta = StoreMeta::new(1, 1);
    store_meta.add_region(
        1,
        RegionMeta::interval(
            Bytes::from_static(b"/registry/pods/"),
            Bytes::from_static(b"/registry/pods0"),
            1,
        ),
    );
    store_meta.add_region(
        2,
        RegionMeta::interval(
            Bytes::from_static(b"/registry/services/"),
            Bytes::from_static(b"/registry/services0"),
            2,
        ),
    );
    let ctx = Arc::new(GlobalCtx { config, store_meta });
    let fixture = crate::node::test_support::tso_fixture(1).await;
    let storage = SharedStorage::open(&test_support::unique_dir("data")).unwrap();
    let node = NodeStorage::new(Arc::clone(&ctx), storage, fixture.client());

    // 逐项创建/启动/登记：组内状态独立，日志存储共享同一 DB。
    let peer1 = node.create_peer(1).await.unwrap();
    peer1.start(far_deadline()).await.unwrap();
    node.add_peer(&peer1);
    let peer2 = node.create_peer(2).await.unwrap();
    peer2.start(far_deadline()).await.unwrap();
    node.add_peer(&peer2);

    let a1 = node
        .txn(
            route(1),
            put_txn(Bytes::copy_from_slice(b"/registry/pods/default/a"), b"va"),
        )
        .await
        .unwrap();
    assert!(matches!(a1.result, TxnResult::AppliedPut(_)));
    let b1 = node
        .txn(
            route(2),
            put_txn(
                Bytes::copy_from_slice(b"/registry/services/default/s1"),
                b"vs1",
            ),
        )
        .await
        .unwrap();
    assert!(a1.revision < b1.revision);
    let b2 = node
        .txn(
            route(2),
            put_txn(
                Bytes::copy_from_slice(b"/registry/services/default/s2"),
                b"vs2",
            ),
        )
        .await
        .unwrap();
    assert!(b1.revision < b2.revision);
    let a2 = node
        .txn(
            route(1),
            put_txn(Bytes::copy_from_slice(b"/registry/pods/default/b"), b"vb"),
        )
        .await
        .unwrap();
    assert!(b2.revision < a2.revision);
    assert!(a2.revision > a1.revision + 1);

    // 错投：路由与 key 属于不同 Region，在 admission 前拒绝。
    assert_eq!(
        node.txn(
            route(1),
            put_txn(
                Bytes::copy_from_slice(b"/registry/services/default/x"),
                b"x",
            ),
        )
        .await
        .unwrap_err(),
        PeerError::KeyOutOfRegion
    );
    assert_eq!(
        node.txn(
            route(2),
            put_txn(Bytes::copy_from_slice(b"/registry/pods/default/a"), b"x"),
        )
        .await
        .unwrap_err(),
        PeerError::KeyOutOfRegion
    );
    // 未描述 Region：精确匹配 miss。
    assert_eq!(
        node.txn(
            route(9),
            put_txn(Bytes::copy_from_slice(b"/registry/pods/default/c"), b"x"),
        )
        .await
        .unwrap_err(),
        PeerError::RegionNotFound { region_id: 9 }
    );

    let pods = node
        .range(
            route(1),
            RangeCommand::new(
                Bytes::copy_from_slice(b"/registry/pods/"),
                Bytes::copy_from_slice(b"/registry/pods0"),
                RangeOption::default(),
            )
            .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(pods.revision, a2.revision);
    assert_eq!(pods.result.kvs.len(), 2);
    assert_eq!(
        pods.result.kvs[0].key.as_ref(),
        b"/registry/pods/default/a".as_slice()
    );
    assert_eq!(pods.result.kvs[0].value.as_deref(), Some(b"va".as_slice()));
    assert_eq!(
        pods.result.kvs[1].key.as_ref(),
        b"/registry/pods/default/b".as_slice()
    );
    assert_eq!(pods.result.kvs[1].value.as_deref(), Some(b"vb".as_slice()));
    let services = node
        .range(
            route(2),
            RangeCommand::new(
                Bytes::copy_from_slice(b"/registry/services/"),
                Bytes::copy_from_slice(b"/registry/services0"),
                RangeOption::default(),
            )
            .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(services.revision, a2.revision);
    assert_eq!(services.result.kvs.len(), 2);
    assert_eq!(
        services.result.kvs[0].key.as_ref(),
        b"/registry/services/default/s1".as_slice()
    );
    assert_eq!(
        services.result.kvs[0].value.as_deref(),
        Some(b"vs1".as_slice())
    );
    assert_eq!(
        services.result.kvs[1].key.as_ref(),
        b"/registry/services/default/s2".as_slice()
    );
    assert_eq!(
        services.result.kvs[1].value.as_deref(),
        Some(b"vs2".as_slice())
    );
    fixture.close().await;
}

#[tokio::test]
async fn test_heartbeat_snapshot_reflects_registered_peer() {
    let ctx = context_with_regions(&[(1, b"a", b"m")]);
    let fixture = crate::node::test_support::tso_fixture(1).await;
    let node = node_with_context(ctx, fixture.client());
    let peer = node.create_peer(1).await.unwrap();

    node.add_peer(&peer);

    let before = node.heartbeat_snapshot(1);
    assert_eq!(before.region_id, 1);
    assert_eq!(before.peer_id, 1);
    assert_eq!(before.epoch, RegionEpoch::initial());
    assert_eq!(before.leader_id, None);
    assert_eq!(before.leader_store_id, None);
    assert_eq!(before.leader_term, 0);
    assert_eq!(before.watermark, 0);
    assert_eq!(before.leader_last_log_index, None);
    assert!(before.peers.is_empty());
    assert!(before.progress.is_empty());

    peer.start(far_deadline()).await.unwrap();
    let first = node
        .txn(route(1), put_txn(Bytes::copy_from_slice(b"b"), b"v"))
        .await
        .unwrap();
    let after = node.heartbeat_snapshot(1);
    assert_eq!(after.leader_id, Some(1));
    assert_eq!(after.leader_term, first.raft_term);
    assert_eq!(after.watermark, first.revision);
    assert_eq!(
        after.watermark,
        node.raft_group(1).unwrap().reader().load().watermark()
    );
    assert_eq!(
        after.peers,
        vec![HeartbeatPeer {
            peer_id: 1,
            store_id: after.peers[0].store_id,
        }]
    );
    assert_eq!(after.leader_store_id, Some(after.peers[0].store_id));
    assert!(after.progress.is_empty());

    let second = node
        .txn(route(1), put_txn(Bytes::copy_from_slice(b"c"), b"v"))
        .await
        .unwrap();
    let progressed = node.heartbeat_snapshot(1);
    assert_eq!(progressed.leader_term, second.raft_term);
    assert_eq!(progressed.watermark, second.revision);
    assert!(progressed.watermark > after.watermark);
    assert!(progressed.leader_last_log_index > after.leader_last_log_index);
    fixture.close().await;
}

#[tokio::test]
#[should_panic(expected = "region 1 is not registered")]
async fn test_heartbeat_snapshot_unregistered_region() {
    let ctx = context_with_regions(&[(1, b"a", b"m")]);
    let fixture = crate::node::test_support::tso_fixture(1).await;
    let node = node_with_context(ctx, fixture.client());
    let _ = node.heartbeat_snapshot(1);
}

#[tokio::test]
#[should_panic(expected = "peer identity mismatch")]
async fn test_add_peer_rejects_identity_mismatch() {
    let fixture = crate::node::test_support::tso_fixture(1).await;
    let mut described = StoreMeta::new(1, 1);
    described.add_region(
        1,
        RegionMeta::interval(
            Bytes::from_static(b"/registry/"),
            Bytes::from_static(b"/registry0"),
            1,
        ),
    );
    let peer_ctx = Arc::new(GlobalCtx {
        config: test_support::configs(),
        store_meta: described,
    });
    let peer = Peer::new(
        1,
        1,
        peer_ctx,
        test_support::raft_group().await,
        fixture.client(),
    );

    let mut mismatched = StoreMeta::new(1, 1);
    mismatched.add_region(
        1,
        RegionMeta::interval(
            Bytes::from_static(b"/registry/"),
            Bytes::from_static(b"/registry0"),
            9,
        ),
    );
    let ctx = Arc::new(GlobalCtx {
        config: test_support::configs(),
        store_meta: mismatched,
    });
    let storage = SharedStorage::open(&ctx.config.storage.data_dir).unwrap();
    let node = NodeStorage::new(ctx, storage, fixture.client());
    node.add_peer(&peer);
}
