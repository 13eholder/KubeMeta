use std::sync::Arc;
use std::time::Duration;

use tokio::time::Instant;

fn far_deadline() -> Instant {
    Instant::now() + Duration::from_secs(60)
}
use bytes::Bytes;

use super::Router;
use crate::command::{
    ExecutionError, PutCommand, RangeCommand, RangeOption, RegionContext, RegionEpoch, TxnCommand,
    TxnFailure, TxnOption, TxnResult, TxnSuccess,
};
use crate::context::{NodeContext, StoreMeta};
use crate::node::test_support::{configs, raft_group};
use crate::peer::Peer;
use crate::tasks::TaskSet;

fn ctx(scheduler: crate::context::SchedulerHandle) -> Arc<NodeContext> {
    let config = configs();
    let mut store_meta = StoreMeta::new(1, 1);
    store_meta.add_region(crate::command::Region {
        region_id: 1,
        range: crate::command::Interval {
            start_key: Bytes::from_static(b"/registry/"),
            end_key: Bytes::from_static(b"/registry0"),
        },
        epoch: crate::command::RegionEpoch::default(),
        peers: vec![crate::command::Peer {
            peer_id: 1,
            store_id: store_meta.store_id,
        }],
    });
    Arc::new(NodeContext {
        config,
        store_meta,
        scheduler,
    })
}

fn route(region_id: u64) -> RegionContext {
    RegionContext {
        region_id,
        epoch: RegionEpoch::default(),
    }
}

fn put_txn(key: &[u8], value: &[u8]) -> TxnCommand {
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

fn point_range(key: &[u8]) -> RangeCommand {
    RangeCommand::new(
        Bytes::copy_from_slice(key),
        Bytes::new(),
        RangeOption::default(),
    )
    .unwrap()
}

async fn staged_peer(
    ctx: &Arc<NodeContext>,
    fixture: crate::node::test_support::TsoFixture,
) -> (Peer, Arc<TaskSet>, crate::node::test_support::TsoFixture) {
    let tasks = Arc::new(TaskSet::new());
    let peer = Peer::new(
        1,
        1,
        Arc::clone(ctx),
        raft_group().await,
        Arc::clone(&tasks),
    );
    (peer, tasks, fixture)
}

async fn stop_peer(peer: &Peer, tasks: &TaskSet, fixture: crate::node::test_support::TsoFixture) {
    peer.close();
    fixture.close().await;
    tasks.close_external_producers();
    peer.stop().await.unwrap();
    tasks.wait().await.unwrap();
}

/// stage 只发布复制视图：复制查找命中，业务查找在 register 前确定拒绝。
#[tokio::test]
async fn test_stage_publishes_replication_view_only() {
    let fixture = crate::node::test_support::tso_fixture(1).await;
    let ctx = ctx(fixture.scheduler_handle());
    let (peer, tasks, fixture) = staged_peer(&ctx, fixture).await;
    let router = Router::new(Arc::clone(&ctx));
    router.stage(peer.clone());

    assert!(router.peer(1).is_some());
    let write = router
        .txn(route(1), put_txn(b"/registry/pods/default/p", b"v"))
        .await
        .unwrap_err();
    assert_eq!(write, ExecutionError::NotAdmitted { diagnostic: None });
    let read = router
        .range(route(1), point_range(b"/registry/pods/default/p"))
        .await
        .unwrap_err();
    assert_eq!(read, ExecutionError::ReadUnavailable { diagnostic: None });
    // 未登记 Region 不因 fail-fast 变成不可捕获的失败，且是精确 miss。
    let missing = router
        .txn(route(9), put_txn(b"/registry/pods/default/p", b"v"))
        .await
        .unwrap_err();
    assert_eq!(missing, ExecutionError::RegionNotFound { region_id: 9 });
    stop_peer(&peer, &tasks, fixture).await;
}

/// register 后业务可用；同 Region 重复 stage、重复 register 与未 stage 的
/// register 均 fail-fast 且不覆盖已登记实例，原实例保持真实读写。
#[tokio::test]
async fn test_register_releases_business_view_and_rejections_fail_fast() {
    let fixture = crate::node::test_support::tso_fixture(1).await;
    let ctx = ctx(fixture.scheduler_handle());
    let (peer, tasks, fixture) = staged_peer(&ctx, fixture).await;
    let router = Router::new(Arc::clone(&ctx));

    let unstaged = std::panic::AssertUnwindSafe(|| router.register(peer.clone()));
    assert!(std::panic::catch_unwind(unstaged).is_err());

    router.stage(peer.clone());
    let duplicated = std::panic::AssertUnwindSafe(|| router.stage(peer.clone()));
    assert!(std::panic::catch_unwind(duplicated).is_err());

    peer.start(far_deadline()).await.unwrap();
    router.register(peer.clone());
    let ready_twice = std::panic::AssertUnwindSafe(|| router.register(peer.clone()));
    assert!(std::panic::catch_unwind(ready_twice).is_err());

    let write = router
        .txn(route(1), put_txn(b"/registry/pods/default/p", b"v"))
        .await
        .unwrap();
    assert!(matches!(write.result, TxnResult::AppliedPut(_)));
    let read = router
        .range(route(1), point_range(b"/registry/pods/default/p"))
        .await
        .unwrap();
    assert_eq!(read.result.kvs.len(), 1);
    assert_eq!(read.result.kvs[0].value.as_deref(), Some(b"v".as_slice()));
    stop_peer(&peer, &tasks, fixture).await;
}

/// epoch 与不可变描述严格相等：更低/更高的请求值都不接受，拒绝不改变
/// 描述也不占 permit；命中后照常真实读写。
#[tokio::test]
async fn test_router_epoch_mismatch_rejected() {
    let fixture = crate::node::test_support::tso_fixture(1).await;
    let ctx = ctx(fixture.scheduler_handle());
    let (peer, tasks, fixture) = staged_peer(&ctx, fixture).await;
    let router = Router::new(Arc::clone(&ctx));
    router.stage(peer.clone());
    peer.start(far_deadline()).await.unwrap();
    router.register(peer.clone());

    for (version, conf_ver) in [(2, 1), (1, 2), (0, 0)] {
        let epoch = RegionEpoch { version, conf_ver };
        let wrong_epoch = RegionContext {
            region_id: 1,
            epoch,
        };
        let write = router
            .txn(wrong_epoch, put_txn(b"/registry/pods/default/p", b"v"))
            .await
            .unwrap_err();
        assert_eq!(
            write,
            ExecutionError::EpochMismatch {
                region_id: 1,
                requested_epoch: epoch,
                current_epoch: RegionEpoch::default(),
            }
        );
        let read = router
            .range(wrong_epoch, point_range(b"/registry/pods/default/p"))
            .await
            .unwrap_err();
        assert_eq!(
            read,
            ExecutionError::EpochMismatch {
                region_id: 1,
                requested_epoch: epoch,
                current_epoch: RegionEpoch::default(),
            }
        );
    }

    assert_eq!(
        ctx.store_meta.regions().get(&1).map(|region| region.epoch),
        Some(RegionEpoch::default())
    );
    let write = router
        .txn(route(1), put_txn(b"/registry/pods/default/p", b"v"))
        .await
        .unwrap();
    assert!(matches!(write.result, TxnResult::AppliedPut(_)));
    assert!(write.revision > 1);
    stop_peer(&peer, &tasks, fixture).await;
}
