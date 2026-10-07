use std::time::Duration;

use bytes::Bytes;
use tokio::time::Instant;

use super::*;
use crate::command::{PutCommand, RangeOption, TxnFailure, TxnOption, TxnResult, TxnSuccess};
use crate::peer::PeerError;

fn interval(start: &[u8], end: Option<&[u8]>) -> RegionMeta {
    RegionMeta {
        key_range: KeyRange::Interval {
            start: Bytes::copy_from_slice(start),
            end: end.map(Bytes::copy_from_slice),
        },
    }
}

fn route(region_id: u64) -> CommandMeta {
    CommandMeta {
        cluster_id: 1,
        member_id: 1,
        region_id,
    }
}

fn far_deadline() -> Instant {
    Instant::now() + Duration::from_secs(60)
}

fn context_with_regions(regions: &[(u64, &[u8], &[u8])]) -> Arc<GlobalCtx> {
    let config = test_support::configs();
    let mut store_meta = StoreMeta::new(config.node.cluster_id, config.node.member_id);
    for &(region_id, start, end) in regions {
        store_meta.add_region(
            region_id,
            RegionMeta::interval(Bytes::copy_from_slice(start), Bytes::copy_from_slice(end)),
        );
    }
    Arc::new(GlobalCtx { config, store_meta })
}

fn node_with_context(ctx: Arc<GlobalCtx>) -> Arc<NodeStorage> {
    let storage = SharedStorage::open(&ctx.config.storage.data_dir).unwrap();
    Arc::new(NodeStorage::new(ctx, storage))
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

/// 非法描述必须 fail-fast；捕获 panic 后调用方可继续，描述未被改动。
fn assert_add_region_panics(meta: &mut StoreMeta, region_id: u64, region: RegionMeta) {
    let attempt = std::panic::AssertUnwindSafe(|| meta.add_region(region_id, region));
    let outcome = std::panic::catch_unwind(attempt);
    assert!(outcome.is_err(), "region {region_id} must fail fast");
}

#[tokio::test]
async fn test_reinitialized_region_returns_native_start_error() {
    let ctx = context_with_regions(&[(1, b"a", b"m")]);
    let node = node_with_context(ctx);
    // 创建与启动独立：首次启动后，仍可创建同 Region 的句柄；
    // 再次初始化的原生拒绝由 Peer::start 返回，而非 create_peer。
    let first = node.create_peer(1).await.unwrap();
    first.start().await.unwrap();
    let second = node.create_peer(1).await.unwrap();
    let error = second.start().await.unwrap_err();
    let RaftStartError::Initialize(initialize) = error else {
        panic!("expected native initialize error, got {error:?}");
    };
    assert!(matches!(
        initialize.api_error(),
        Some(openraft::error::InitializeError::NotAllowed(_))
    ));
}

#[tokio::test]
async fn test_region_descriptors_invalid() {
    let mut meta = StoreMeta::new(1, 1);
    meta.add_region(7, interval(b"a", Some(b"m")));

    // 重复 ID：fail-fast 且不覆盖已有描述。
    assert_add_region_panics(&mut meta, 7, interval(b"n", Some(b"z")));
    // 非法 ID：0 与 u64::MAX。
    assert_add_region_panics(&mut meta, 0, interval(b"n", Some(b"z")));
    assert_add_region_panics(&mut meta, u64::MAX, interval(b"n", Some(b"z")));
    // 非法范围：Point、无界上限、空区间。
    assert_add_region_panics(
        &mut meta,
        8,
        RegionMeta {
            key_range: KeyRange::Point(Bytes::copy_from_slice(b"n")),
        },
    );
    assert_add_region_panics(&mut meta, 8, interval(b"n", None));
    assert_add_region_panics(&mut meta, 8, interval(b"m", Some(b"m")));
    // 重叠：包含、被包含、左跨界、右跨界。
    assert_add_region_panics(&mut meta, 8, interval(b"a", Some(b"z")));
    assert_add_region_panics(&mut meta, 8, interval(b"b", Some(b"c")));
    assert_add_region_panics(&mut meta, 8, interval(b"0", Some(b"b")));
    assert_add_region_panics(&mut meta, 8, interval(b"k", Some(b"n")));

    // 全部 fail-fast 未改动已有描述；相接不重叠的区间仍可添加。
    assert_eq!(meta.regions().len(), 1);
    assert_eq!(
        meta.regions().get(&7).map(|region| &region.key_range),
        Some(&KeyRange::Interval {
            start: Bytes::copy_from_slice(b"a"),
            end: Some(Bytes::copy_from_slice(b"m")),
        })
    );
    meta.add_region(9, interval(b"m", Some(b"z")));
    assert_eq!(meta.regions().len(), 2);

    // 经历失败的同一 StoreMeta 直接共享并装配真实组：
    // log_store 与 Peer 使用同一 Region ID，key 落在该 Region 描述范围内。
    let ctx = Arc::new(GlobalCtx {
        config: test_support::configs(),
        store_meta: meta,
    });
    let storage = SharedStorage::open(&test_support::unique_dir("data")).unwrap();
    let raft_group = create_raft(ctx.store_meta.store_id, 7, &storage)
        .await
        .unwrap();
    let peer = Peer::new(7, Arc::clone(&ctx), raft_group);
    peer.start().await.unwrap();

    let write = peer
        .txn(
            route(7),
            far_deadline(),
            put_txn(Bytes::copy_from_slice(b"b"), b"v"),
        )
        .await
        .unwrap();
    assert!(matches!(write.result, TxnResult::AppliedPut(_)));

    let read = peer
        .range(
            route(7),
            far_deadline(),
            RangeCommand::new(
                Bytes::copy_from_slice(b"b"),
                Bytes::new(),
                RangeOption::default(),
            )
            .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(read.result.kvs.len(), 1);
    assert_eq!(read.result.kvs[0].value.as_deref(), Some(b"v".as_slice()));

    // 同一 map 内其他已描述 Region 不属于本实例。
    let mismatch = peer
        .txn(
            route(9),
            far_deadline(),
            put_txn(Bytes::copy_from_slice(b"n"), b"w"),
        )
        .await
        .unwrap_err();
    assert_eq!(mismatch, PeerError::RegionMismatch);
}

/// 创建/启动/登记分离：空节点与已创建未登记均不可路由，
/// 显式启动后登记，真实写读成功。
#[tokio::test]
async fn test_peer_registration_visibility() {
    let config = test_support::configs();
    let mut store_meta = StoreMeta::new(config.node.cluster_id, config.node.member_id);
    store_meta.add_region(
        1,
        RegionMeta::interval(
            Bytes::from_static(b"/registry/"),
            Bytes::from_static(b"/registry0"),
        ),
    );
    let ctx = Arc::new(GlobalCtx { config, store_meta });
    let storage = SharedStorage::open(&ctx.config.storage.data_dir).unwrap();
    let node = NodeStorage::new(Arc::clone(&ctx), storage);

    // 未描述的 Region 不能创建：fail-fast 发生在创建 Raft/触碰 DB 之前，
    // 捕获 panic 后同一节点仍可继续装配。
    let mut attempt = std::pin::pin!(node.create_peer(2));
    let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let mut context = std::task::Context::from_waker(std::task::Waker::noop());
        std::future::Future::poll(attempt.as_mut(), &mut context)
    }));
    assert!(outcome.is_err(), "undescribed region must fail fast");

    let command = put_txn(Bytes::copy_from_slice(b"/registry/pods/default/p"), b"v");
    // 元数据已描述但节点为空：请求不可达。
    assert_eq!(
        node.txn(route(1), command.clone()).await.unwrap_err(),
        PeerError::Unavailable
    );
    // 已创建未登记：仍不可达。
    let peer = node.create_peer(1).await.unwrap();
    assert_eq!(
        node.txn(route(1), command.clone()).await.unwrap_err(),
        PeerError::Unavailable
    );
    // 创建不隐式启动；显式 start 成功后才登记。
    peer.start().await.unwrap();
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
}

/// 两组隔离：同一 StoreMeta 两个不重叠 Region 共享一个上下文与
/// DB，空节点逐项创建/启动/登记；两组 revision 各自独立，
/// 错投在 admission 前拒绝且无副作用。
#[tokio::test]
async fn test_multiple_regions_isolated() {
    let config = test_support::configs();
    let mut store_meta = StoreMeta::new(config.node.cluster_id, config.node.member_id);
    store_meta.add_region(
        1,
        RegionMeta::interval(
            Bytes::from_static(b"/registry/pods/"),
            Bytes::from_static(b"/registry/pods0"),
        ),
    );
    store_meta.add_region(
        2,
        RegionMeta::interval(
            Bytes::from_static(b"/registry/services/"),
            Bytes::from_static(b"/registry/services0"),
        ),
    );
    let ctx = Arc::new(GlobalCtx { config, store_meta });
    let storage = SharedStorage::open(&test_support::unique_dir("data")).unwrap();
    let node = NodeStorage::new(Arc::clone(&ctx), storage);

    // 逐项创建/启动/登记：组内状态独立，日志存储共享同一 DB。
    let peer1 = node.create_peer(1).await.unwrap();
    peer1.start().await.unwrap();
    node.add_peer(&peer1);
    let peer2 = node.create_peer(2).await.unwrap();
    peer2.start().await.unwrap();
    node.add_peer(&peer2);

    // 两组首笔 revision 均为 1，交叉写各自 +1：共享 revision 会得到 2 与 4。
    let a1 = node
        .txn(
            route(1),
            put_txn(Bytes::copy_from_slice(b"/registry/pods/default/a"), b"va"),
        )
        .await
        .unwrap();
    assert!(matches!(a1.result, TxnResult::AppliedPut(_)));
    assert_eq!(a1.revision, 1);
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
    assert_eq!(b1.revision, 1);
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
    assert_eq!(b2.revision, 2);
    let a2 = node
        .txn(
            route(1),
            put_txn(Bytes::copy_from_slice(b"/registry/pods/default/b"), b"vb"),
        )
        .await
        .unwrap();
    assert_eq!(a2.revision, 2);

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
        PeerError::Unavailable
    );

    // 各组只看到自己的 key、自己的 revision：错投与 miss 无副作用。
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
    assert_eq!(pods.revision, 2);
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
    assert_eq!(services.revision, 2);
    assert_eq!(services.result.kvs.len(), 2);
    assert_eq!(
        services.result.kvs[0].key.as_ref(),
        b"/registry/services/default/s1".as_slice()
    );
    assert_eq!(
        services.result.kvs[0].value.as_deref(),
        Some(b"vs1".as_slice())
    );
}
