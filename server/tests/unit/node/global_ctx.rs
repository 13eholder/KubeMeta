use std::sync::Arc;
use std::time::Duration;

use tokio::time::Instant;

use super::*;
use crate::command::{
    CommandMeta, PutCommand, RangeCommand, RangeOption, RegionEpoch, TxnCommand, TxnFailure,
    TxnOption, TxnResult, TxnSuccess,
};
use crate::node::test_support;
use crate::peer::{Peer, PeerError};
use crate::raft::{SharedStorage, create_raft};

fn interval(peer_id: u64, start: &[u8], end: Option<&[u8]>) -> RegionMeta {
    RegionMeta {
        key_range: KeyRange::Interval {
            start: Bytes::copy_from_slice(start),
            end: end.map(Bytes::copy_from_slice),
        },
        epoch: RegionEpoch::initial(),
        peer_id,
    }
}

fn far_deadline() -> Instant {
    Instant::now() + Duration::from_secs(60)
}

fn route(region_id: u64) -> CommandMeta {
    CommandMeta {
        region_id,
        epoch: RegionEpoch::initial(),
    }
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
async fn test_region_descriptors_invalid() {
    let mut meta = StoreMeta::new(1, 1);
    meta.add_region(7, interval(7, b"a", Some(b"m")));

    // 重复 ID：fail-fast 且不覆盖已有描述。
    assert_add_region_panics(&mut meta, 7, interval(7, b"n", Some(b"z")));
    // 非法 ID：0 与 u64::MAX。
    assert_add_region_panics(&mut meta, 0, interval(8, b"n", Some(b"z")));
    assert_add_region_panics(&mut meta, u64::MAX, interval(8, b"n", Some(b"z")));
    // 非法范围：Point、无界上限、空区间。
    assert_add_region_panics(
        &mut meta,
        8,
        RegionMeta {
            key_range: KeyRange::Point(Bytes::copy_from_slice(b"n")),
            epoch: RegionEpoch::initial(),
            peer_id: 8,
        },
    );
    assert_add_region_panics(&mut meta, 8, interval(8, b"n", None));
    assert_add_region_panics(&mut meta, 8, interval(8, b"m", Some(b"m")));
    // 重叠：包含、被包含、左跨界、右跨界。
    assert_add_region_panics(&mut meta, 8, interval(8, b"a", Some(b"z")));
    assert_add_region_panics(&mut meta, 8, interval(8, b"b", Some(b"c")));
    assert_add_region_panics(&mut meta, 8, interval(8, b"0", Some(b"b")));
    assert_add_region_panics(&mut meta, 8, interval(8, b"k", Some(b"n")));

    // 全部 fail-fast 未改动已有描述；描述保存真实初始 epoch。
    assert_eq!(meta.regions().len(), 1);
    assert_eq!(
        meta.regions().get(&7).map(|region| &region.key_range),
        Some(&KeyRange::Interval {
            start: Bytes::copy_from_slice(b"a"),
            end: Some(Bytes::copy_from_slice(b"m")),
        })
    );
    assert_eq!(
        meta.regions().get(&7).map(|region| region.epoch),
        Some(RegionEpoch::initial())
    );
    assert_eq!(meta.regions().get(&7).map(|region| region.peer_id), Some(7));
    meta.add_region(9, interval(9, b"m", Some(b"z")));
    assert_eq!(meta.regions().len(), 2);

    // 经历失败的同一 StoreMeta 直接共享并装配真实组：
    // log_store 与 Peer 使用同一 Region ID，key 落在该 Region 描述范围内。
    let ctx = Arc::new(GlobalCtx {
        config: test_support::configs(),
        store_meta: meta,
    });
    let storage = SharedStorage::open(&test_support::unique_dir("data")).unwrap();
    let fixture = crate::node::test_support::tso_fixture(1).await;
    let raft_group = create_raft(7, 7, &storage).await.unwrap();
    let peer = Peer::new(7, 7, Arc::clone(&ctx), raft_group, fixture.client());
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
    assert_eq!(
        mismatch,
        PeerError::RegionMismatch {
            requested_region_id: 9,
            actual_region_id: 7,
        }
    );
    fixture.close().await;
}
