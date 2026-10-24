use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use tokio::time::Instant;

use super::*;
use crate::command::{
    ExecutionError, PutCommand, RangeCommand, RangeOption, RegionContext, RegionEpoch, TxnCommand,
    TxnFailure, TxnOption, TxnResult, TxnSuccess,
};
use crate::node::test_support;
use crate::peer::{Peer, PeerStartMode};
use crate::raft::{SharedStorage, SnapshotManager, create_raft};
use crate::tasks::TaskSet;

fn interval(peer_id: u64, start: &[u8], end: Option<&[u8]>) -> RegionMeta {
    RegionMeta {
        key_range: KeyRange::Interval(KeyInterval {
            start_key: Bytes::copy_from_slice(start),
            end_key: end.map(Bytes::copy_from_slice),
        }),
        epoch: RegionEpoch::default(),
        peer_id,
        peers: BTreeMap::from([(peer_id, crate::context::PeerNode::default())]),
    }
}

fn far_deadline() -> Instant {
    Instant::now() + Duration::from_secs(60)
}

fn route(region_id: u64) -> RegionContext {
    RegionContext {
        region_id,
        epoch: RegionEpoch::default(),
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
            key_range: KeyRange::PointKey(Bytes::copy_from_slice(b"n")),
            epoch: RegionEpoch::default(),
            peer_id: 8,
            peers: BTreeMap::from([(8, crate::context::PeerNode::default())]),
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
        Some(&KeyRange::Interval(KeyInterval {
            start_key: Bytes::copy_from_slice(b"a"),
            end_key: Some(Bytes::copy_from_slice(b"m")),
        }))
    );
    assert_eq!(
        meta.regions().get(&7).map(|region| region.epoch),
        Some(RegionEpoch::default())
    );
    assert_eq!(meta.regions().get(&7).map(|region| region.peer_id), Some(7));
    meta.add_region(9, interval(9, b"m", Some(b"z")));
    assert_eq!(meta.regions().len(), 2);

    // 经历失败的同一 StoreMeta 直接共享并装配真实组：
    // log_store 与 Peer 使用同一 Region ID，key 落在该 Region 描述范围内。
    let ctx = Arc::new(NodeContext {
        config: test_support::configs(),
        store_meta: meta,
    });
    let storage = SharedStorage::open(&test_support::unique_dir("data")).unwrap();
    let fixture = crate::node::test_support::tso_fixture(1).await;
    let config = test_support::configs();
    let snapshot_manager = SnapshotManager::new(config.storage.snap_dir.clone());
    let raft_group = create_raft(7, 7, 1, &snapshot_manager, &config.raft, &storage)
        .await
        .unwrap();
    let tasks = Arc::new(TaskSet::new());
    let peer = Peer::new(
        7,
        7,
        Arc::clone(&ctx),
        raft_group,
        fixture.client(),
        Arc::clone(&tasks),
    );
    peer.start(PeerStartMode::Initialize, far_deadline())
        .await
        .unwrap();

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
        ExecutionError::RegionMismatch {
            requested_region_id: 9,
            actual_region_id: 7,
        }
    );
    peer.close();
    fixture.close().await;
    tasks.close_external_producers();
    peer.stop().await.unwrap();
    tasks.wait().await.unwrap();
}

#[test]
fn test_peer_node_serde() {
    let node = crate::context::PeerNode {
        store_id: 9,
        peer_address: String::from("127.0.0.1:2381"),
    };
    let encoded = bincode::serde::encode_to_vec(&node, bincode::config::standard()).unwrap();
    let (decoded, consumed) = bincode::serde::decode_from_slice::<crate::context::PeerNode, _>(
        &encoded,
        bincode::config::standard(),
    )
    .unwrap();
    assert_eq!(consumed, encoded.len());
    assert_eq!(decoded, node);
}

fn peer_node(store_id: u64, peer_address: &str) -> crate::context::PeerNode {
    crate::context::PeerNode {
        store_id,
        peer_address: String::from(peer_address),
    }
}

#[test]
fn test_add_region_with_peers() {
    let mut meta = StoreMeta::new(1, 5);
    let peers = BTreeMap::from([
        (11, peer_node(5, "127.0.0.1:1")),
        (12, peer_node(6, "127.0.0.1:2")),
        (13, peer_node(7, "127.0.0.1:3")),
    ]);
    let region = RegionMeta::with_peers(
        Bytes::copy_from_slice(b"a"),
        Bytes::copy_from_slice(b"z"),
        11,
        peers,
    );
    meta.add_region(7, region);
    let stored = meta.regions().get(&7).expect("region is described");
    assert_eq!(stored.peer_id, 11);
    assert_eq!(stored.peers.keys().collect::<Vec<_>>(), vec![&11, &12, &13]);
    assert_eq!(stored.epoch, RegionEpoch::default());
}

#[test]
fn test_add_region_rejects_invalid_peers() {
    let mut meta = StoreMeta::new(1, 5);
    let start = Bytes::copy_from_slice(b"a");
    let end = Bytes::copy_from_slice(b"z");
    assert_add_region_panics(
        &mut meta,
        7,
        RegionMeta::with_peers(start.clone(), end.clone(), 12, BTreeMap::new()),
    );
    assert_add_region_panics(
        &mut meta,
        7,
        RegionMeta::with_peers(
            start.clone(),
            end.clone(),
            99,
            BTreeMap::from([
                (11, peer_node(5, "127.0.0.1:1")),
                (12, peer_node(6, "127.0.0.1:2")),
            ]),
        ),
    );
    assert_add_region_panics(
        &mut meta,
        7,
        RegionMeta::with_peers(
            start.clone(),
            end.clone(),
            11,
            BTreeMap::from([
                (11, peer_node(6, "127.0.0.1:1")),
                (12, peer_node(7, "127.0.0.1:2")),
            ]),
        ),
    );
    assert_add_region_panics(
        &mut meta,
        7,
        RegionMeta::with_peers(
            start.clone(),
            end.clone(),
            11,
            BTreeMap::from([
                (11, peer_node(5, "127.0.0.1:1")),
                (12, peer_node(5, "127.0.0.1:2")),
            ]),
        ),
    );
    assert_add_region_panics(
        &mut meta,
        7,
        RegionMeta::with_peers(
            start,
            end,
            11,
            BTreeMap::from([(11, peer_node(5, "127.0.0.1:1")), (12, peer_node(6, ""))]),
        ),
    );
    assert!(meta.regions().is_empty());
}
