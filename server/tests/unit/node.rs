use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use tokio::time::Instant;

use super::*;
use crate::command::{
    PutCommand, RangeOption, RegionEpoch, TxnFailure, TxnOption, TxnResult, TxnSuccess,
};
use crate::context::{NodeContext, RegionMeta, StoreMeta};
use crate::peer::{HeartbeatPeer, PeerError};

fn far_deadline() -> Instant {
    Instant::now() + Duration::from_secs(60)
}

fn route(region_id: u64) -> CommandMeta {
    CommandMeta {
        region_id,
        epoch: RegionEpoch::default(),
    }
}

fn context_with_regions(regions: &[(u64, &[u8], &[u8])]) -> Arc<NodeContext> {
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
    Arc::new(NodeContext { config, store_meta })
}

fn node_with_context(ctx: Arc<NodeContext>, tso: crate::scheduler::TsoClient) -> Arc<NodeStorage> {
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

fn initialize_all(ctx: &Arc<NodeContext>) -> BTreeMap<u64, PeerStartMode> {
    ctx.store_meta
        .regions()
        .keys()
        .map(|&region_id| (region_id, PeerStartMode::Initialize))
        .collect()
}

/// 启动计划必须恰好覆盖全部已描述 Region：缺失与多余都返回类型化错误。
#[tokio::test]
async fn test_start_plan_mismatch() {
    let ctx = context_with_regions(&[(1, b"a", b"m")]);
    let fixture = crate::node::test_support::tso_fixture(1).await;
    let node = node_with_context(Arc::clone(&ctx), fixture.client());

    let error = node.start(BTreeMap::new()).await.unwrap_err();
    assert!(matches!(
        error,
        NodeStartError::PlanMismatch {
            ref missing,
            ref extra,
        } if missing == &vec![1] && extra.is_empty()
    ));
    let error = node
        .start(BTreeMap::from([
            (1, PeerStartMode::Initialize),
            (2, PeerStartMode::Join),
        ]))
        .await
        .unwrap_err();
    assert!(matches!(
        error,
        NodeStartError::PlanMismatch {
            ref missing,
            ref extra,
        } if missing.is_empty() && extra == &vec![2]
    ));
    assert!(node.registered_raft_group_for_test(1).is_none());
    fixture.close().await;
}

/// 部分启动失败（真实不可达成员）返回 Region 错误且组留驻 stage；stop
/// 收尾后业务查找不可用、finish_stop 后按未登记处理，外部生产者保持关闭。
#[tokio::test]
async fn test_start_failure_keeps_staged_until_stop_cleanup() {
    let mut config = test_support::configs();
    config.raft.region_start_timeout_ms = 300;
    let mut store_meta = StoreMeta::new(1, 1);
    store_meta.add_region(
        1,
        RegionMeta::with_peers(
            Bytes::from_static(b"/registry/"),
            Bytes::from_static(b"/registry0"),
            1,
            BTreeMap::from([
                (
                    1,
                    crate::context::PeerNode {
                        store_id: 1,
                        peer_address: String::from("127.0.0.1:1"),
                    },
                ),
                (
                    2,
                    crate::context::PeerNode {
                        store_id: 2,
                        peer_address: String::from("127.0.0.1:1"),
                    },
                ),
            ]),
        ),
    );
    let ctx = Arc::new(NodeContext { config, store_meta });
    let fixture = crate::node::test_support::tso_fixture(1).await;
    let node = node_with_context(Arc::clone(&ctx), fixture.client());

    let error = node
        .start(BTreeMap::from([(1, PeerStartMode::Initialize)]))
        .await
        .unwrap_err();
    let NodeStartError::Region { region_id, source } = error else {
        panic!("expected a region start error, got {error:?}");
    };
    assert_eq!(region_id, 1);
    assert!(matches!(
        source,
        RaftStartError::CatchUp { peer_id: 2 } | RaftStartError::Deadline { peer_id: 1 }
    ));

    assert!(node.registered_raft_group_for_test(1).is_some());
    let write = node
        .txn(
            route(1),
            put_txn(Bytes::copy_from_slice(b"/registry/p"), b"v"),
        )
        .await
        .unwrap_err();
    assert_eq!(write, PeerError::Unavailable { diagnostic: None });

    assert!(node.check_raft_groups().await.is_ok());
    node.stop().await.unwrap();
    assert!(node.check_raft_groups().await.is_ok());
    assert!(matches!(
        node.tasks().spawn(None, |_| async {}),
        Err(TaskSetError::Closed)
    ));
    let write = node
        .txn(
            route(1),
            put_txn(Bytes::copy_from_slice(b"/registry/p"), b"v"),
        )
        .await
        .unwrap_err();
    assert_eq!(write, PeerError::Unavailable { diagnostic: None });

    node.finish_stop();
    let write = node
        .txn(
            route(1),
            put_txn(Bytes::copy_from_slice(b"/registry/p"), b"v"),
        )
        .await
        .unwrap_err();
    assert_eq!(write, PeerError::RegionNotFound { region_id: 1 });
    assert!(node.registered_raft_group_for_test(1).is_none());
    fixture.close().await;
}

/// stage 后复制视图可用而业务查找不可用；完整 start 后业务真实写读。
#[tokio::test]
async fn test_peer_registration_visibility() {
    let ctx = context_with_regions(&[(1, b"/registry/", b"/registry0")]);
    let fixture = crate::node::test_support::tso_fixture(1).await;
    let mut config = test_support::configs();
    config.raft.region_start_timeout_ms = 1;
    let staged_ctx = Arc::new(NodeContext {
        config,
        store_meta: {
            let mut store_meta = StoreMeta::new(1, 1);
            store_meta.add_region(
                1,
                RegionMeta::interval(
                    Bytes::from_static(b"/registry/"),
                    Bytes::from_static(b"/registry0"),
                    1,
                ),
            );
            store_meta
        },
    });
    let storage = SharedStorage::open(&staged_ctx.config.storage.data_dir).unwrap();
    let staged_node = NodeStorage::new(Arc::clone(&staged_ctx), storage, fixture.client());

    // Join 无 leader 达到启动期限：失败不收尾，组留驻 stage。
    assert!(matches!(
        staged_node
            .start(BTreeMap::from([(1, PeerStartMode::Join)]))
            .await,
        Err(NodeStartError::Region { region_id: 1, .. })
    ));
    assert!(staged_node.registered_raft_group_for_test(1).is_some());
    let command = put_txn(Bytes::copy_from_slice(b"/registry/pods/default/p"), b"v");
    assert_eq!(
        staged_node
            .txn(route(1), command.clone())
            .await
            .unwrap_err(),
        PeerError::Unavailable { diagnostic: None }
    );

    // 完整 start：逐组启动并发布 ready，业务路径真实写读。
    let node = node_with_context(Arc::clone(&ctx), fixture.client());
    node.start(initialize_all(&ctx)).await.unwrap();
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
    let ctx = context_with_regions(&[
        (1, b"/registry/pods/", b"/registry/pods0"),
        (2, b"/registry/services/", b"/registry/services0"),
    ]);
    let fixture = crate::node::test_support::tso_fixture(1).await;
    let node = node_with_context(Arc::clone(&ctx), fixture.client());
    node.start(initialize_all(&ctx)).await.unwrap();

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

/// stage 后未成形的组心跳为空视图；start 并 register 后心跳反映真实
/// leader、水位与描述成员。
#[tokio::test]
async fn test_heartbeat_snapshot_reflects_registered_peer() {
    let ctx = context_with_regions(&[(1, b"a", b"m")]);
    let fixture = crate::node::test_support::tso_fixture(1).await;
    let node = node_with_context(Arc::clone(&ctx), fixture.client());
    let peer = Peer::new(
        1,
        1,
        Arc::clone(&ctx),
        test_support::raft_group().await,
        fixture.client(),
        Arc::new(TaskSet::new()),
    );
    node.router.stage(peer.clone());

    let before = node.heartbeat_snapshot(1);
    assert_eq!(before.region_id, 1);
    assert_eq!(before.peer_id, 1);
    assert_eq!(before.epoch, RegionEpoch::default());
    assert_eq!(before.leader_id, None);
    assert_eq!(before.leader_store_id, None);
    assert_eq!(before.leader_term, 0);
    assert_eq!(before.watermark, 0);
    assert_eq!(before.leader_last_log_index, None);
    assert!(before.peers.is_empty());
    assert!(before.progress.is_empty());

    peer.start(PeerStartMode::Initialize, far_deadline())
        .await
        .unwrap();
    node.router.register(peer.clone());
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
        node.registered_raft_group_for_test(1)
            .unwrap()
            .view()
            .watermark()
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
async fn test_stage_rejects_identity_mismatch() {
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
    let peer_ctx = Arc::new(NodeContext {
        config: test_support::configs(),
        store_meta: described,
    });
    let peer = Peer::new(
        1,
        1,
        peer_ctx,
        test_support::raft_group().await,
        fixture.client(),
        Arc::new(TaskSet::new()),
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
    let ctx = Arc::new(NodeContext {
        config: test_support::configs(),
        store_meta: mismatched,
    });
    let storage = SharedStorage::open(&ctx.config.storage.data_dir).unwrap();
    let node = NodeStorage::new(ctx, storage, fixture.client());
    node.router.stage(peer);
}
