use std::sync::Arc;
use std::time::Duration;

use tokio::time::Instant;

fn far_deadline() -> Instant {
    Instant::now() + Duration::from_secs(60)
}
use bytes::Bytes;

use super::Router;
use crate::command::{
    CommandMeta, PutCommand, RangeCommand, RangeOption, RegionEpoch, TxnCommand, TxnFailure,
    TxnOption, TxnResult, TxnSuccess,
};
use crate::node::test_support::{configs, raft_group};
use crate::node::{GlobalCtx, RegionMeta, StoreMeta};
use crate::peer::{Peer, PeerError};

fn ctx() -> Arc<GlobalCtx> {
    let config = configs();
    let mut store_meta = StoreMeta::new(1, 1);
    store_meta.add_region(
        1,
        RegionMeta::interval(
            Bytes::from_static(b"/registry/"),
            Bytes::from_static(b"/registry0"),
            1,
        ),
    );
    Arc::new(GlobalCtx { config, store_meta })
}

fn route(region_id: u64) -> CommandMeta {
    CommandMeta {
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

/// 登记唯一性：同 Region 以同一实例克隆重复登记 fail-fast 且不覆盖
/// 原组，原组保持真实读写；未登记 Region 仍是可捕获的请求错误。
#[tokio::test]
async fn test_duplicate_region_preserves_peer() {
    let ctx = ctx();
    let fixture = crate::node::test_support::tso_fixture(1).await;
    let raft_group = raft_group().await;
    let peer = Peer::new(1, 1, Arc::clone(&ctx), raft_group, fixture.client());
    peer.start(far_deadline()).await.unwrap();
    let router = Router::new(Arc::clone(&ctx));
    router.register(peer.clone());

    // 同一实例的克隆重复登记：fail-fast 且不覆盖。
    let attempt = std::panic::AssertUnwindSafe(|| router.register(peer.clone()));
    let outcome = std::panic::catch_unwind(attempt);
    assert!(outcome.is_err());

    // 原实例仍可真实写读。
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

    // 未登记 Region 不因 fail-fast 变成不可捕获的失败，且是精确 miss。
    let missing = router
        .txn(route(9), put_txn(b"/registry/pods/default/p", b"v"))
        .await
        .unwrap_err();
    assert_eq!(missing, PeerError::RegionNotFound { region_id: 9 });
    fixture.close().await;
}

/// epoch 与不可变描述严格相等：更低/更高的请求值都不接受，拒绝不改变
/// 描述也不占 permit；命中后照常真实读写。
#[tokio::test]
async fn test_router_epoch_mismatch_rejected() {
    let ctx = ctx();
    let fixture = crate::node::test_support::tso_fixture(1).await;
    let raft_group = raft_group().await;
    let peer = Peer::new(1, 1, Arc::clone(&ctx), raft_group, fixture.client());
    peer.start(far_deadline()).await.unwrap();
    let router = Router::new(Arc::clone(&ctx));
    router.register(peer.clone());

    for (version, conf_ver) in [(2, 1), (1, 2), (0, 0)] {
        let epoch = RegionEpoch { version, conf_ver };
        let wrong_epoch = CommandMeta {
            region_id: 1,
            epoch,
        };
        let write = router
            .txn(wrong_epoch, put_txn(b"/registry/pods/default/p", b"v"))
            .await
            .unwrap_err();
        assert_eq!(
            write,
            PeerError::EpochMismatch {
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
            PeerError::EpochMismatch {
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
    fixture.close().await;
}
