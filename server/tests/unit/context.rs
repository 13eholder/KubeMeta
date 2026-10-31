use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use tokio::time::Instant;

use super::*;
use crate::command::{
    ExecutionError, Interval, Peer as Member, PutCommand, RangeCommand, RangeOption, Region,
    RegionContext, RegionEpoch, TxnCommand, TxnFailure, TxnOption, TxnResult, TxnSuccess,
};
use crate::node::test_support;
use crate::peer::Peer;
use crate::raft::{SharedStorage, SnapshotManager, create_raft};
use crate::tasks::TaskSet;

fn interval(region_id: u64, start: &[u8], end: &[u8]) -> Region {
    Region {
        region_id,
        range: Interval {
            start_key: Bytes::copy_from_slice(start),
            end_key: Bytes::copy_from_slice(end),
        },
        epoch: RegionEpoch::default(),
        peers: vec![Member {
            peer_id: 7,
            store_id: 1,
        }],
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
fn assert_add_region_panics(meta: &mut StoreMeta, region: Region) {
    let region_id = region.region_id;
    let attempt = std::panic::AssertUnwindSafe(|| meta.add_region(region));
    let outcome = std::panic::catch_unwind(attempt);
    assert!(outcome.is_err(), "region {region_id} must fail fast");
}

#[tokio::test]
async fn test_region_descriptors_invalid() {
    let mut meta = StoreMeta::new(1, 1);
    meta.add_region(interval(7, b"a", b"m"));

    // 重复 ID：fail-fast 且不覆盖已有描述。
    assert_add_region_panics(&mut meta, interval(7, b"n", b"z"));
    // 非法 ID：0 与 u64::MAX。
    assert_add_region_panics(&mut meta, interval(0, b"n", b"z"));
    assert_add_region_panics(&mut meta, interval(u64::MAX, b"n", b"z"));
    assert_add_region_panics(&mut meta, interval(8, b"m", b"m"));
    assert_add_region_panics(&mut meta, interval(8, b"z", b"m"));
    // 重叠：包含、被包含、左跨界、右跨界。
    assert_add_region_panics(&mut meta, interval(8, b"a", b"z"));
    assert_add_region_panics(&mut meta, interval(8, b"b", b"c"));
    assert_add_region_panics(&mut meta, interval(8, b"0", b"b"));
    assert_add_region_panics(&mut meta, interval(8, b"k", b"n"));

    // 全部 fail-fast 未改动已有描述；描述保存真实初始 epoch。
    assert_eq!(meta.regions().len(), 1);
    assert_eq!(meta.regions()[&7].range.start_key.as_ref(), b"a");
    assert_eq!(meta.regions()[&7].range.end_key.as_ref(), b"m");
    assert_eq!(meta.regions()[&7].epoch, RegionEpoch::default());
    assert_eq!(meta.local_peer(7).peer_id, 7);
    meta.add_region(interval(9, b"m", b"z"));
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
    let raft_group = create_raft(
        7,
        7,
        1,
        &snapshot_manager,
        &config.raft,
        &storage,
        fixture.addresses(),
    )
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
    peer.start(far_deadline()).await.unwrap();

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
fn test_add_region_with_peers() {
    let mut meta = StoreMeta::new(1, 5);
    let region = Region {
        region_id: 7,
        range: Interval {
            start_key: Bytes::from_static(b"a"),
            end_key: Bytes::from_static(b"z"),
        },
        epoch: RegionEpoch::default(),
        peers: vec![
            Member {
                peer_id: 13,
                store_id: 7,
            },
            Member {
                peer_id: 11,
                store_id: 5,
            },
            Member {
                peer_id: 12,
                store_id: 6,
            },
        ],
    };
    meta.add_region(region);
    assert_eq!(
        meta.local_peer(7),
        &Member {
            peer_id: 11,
            store_id: 5
        }
    );
    assert_eq!(
        meta.regions()[&7]
            .peers
            .iter()
            .map(|peer| peer.peer_id)
            .collect::<Vec<_>>(),
        vec![11, 12, 13]
    );
}

#[test]
fn test_add_region_rejects_invalid_peers() {
    let mut meta = StoreMeta::new(1, 5);
    for peers in [
        vec![],
        vec![Member {
            peer_id: 0,
            store_id: 5,
        }],
        vec![Member {
            peer_id: u64::MAX,
            store_id: 5,
        }],
        vec![Member {
            peer_id: 11,
            store_id: 0,
        }],
        vec![Member {
            peer_id: 11,
            store_id: u64::MAX,
        }],
        vec![Member {
            peer_id: 11,
            store_id: 6,
        }],
        vec![
            Member {
                peer_id: 11,
                store_id: 5,
            },
            Member {
                peer_id: 11,
                store_id: 6,
            },
        ],
        vec![
            Member {
                peer_id: 11,
                store_id: 5,
            },
            Member {
                peer_id: 12,
                store_id: 5,
            },
        ],
    ] {
        assert_add_region_panics(
            &mut meta,
            Region {
                region_id: 7,
                range: Interval {
                    start_key: Bytes::from_static(b"a"),
                    end_key: Bytes::from_static(b"z"),
                },
                epoch: RegionEpoch::default(),
                peers,
            },
        );
    }
    assert!(meta.regions().is_empty());
}
