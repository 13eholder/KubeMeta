use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use tokio::sync::watch;

use super::*;
use crate::command::{
    ExecutionError, Interval, Peer as CommandPeer, RangeCommand, RangeOption, Region, RegionEpoch,
    TxnFailure, TxnOption, TxnResult, TxnSuccess,
};
use crate::context::StoreMeta;
use crate::scheduler::test_support::{SchedulerHarness, TempDir, scheduler_view};
use crate::storage::raft_log_key;
use crate::test_support::{SchedulerFixture, configs, far_deadline, raft_group_with};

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
        success: TxnSuccess::Put(Bytes::copy_from_slice(value)),
        failure: TxnFailure::ReadCurrent,
    }
}

fn context_with_regions(
    regions: &[(u64, &[u8], &[u8])],
    fixture: &SchedulerFixture,
) -> Arc<NodeContext> {
    let config = configs();
    let mut store_meta = StoreMeta::new(1, 1);
    for &(region_id, start, end) in regions {
        store_meta.add_region(Region {
            region_id,
            range: Interval {
                start_key: Bytes::copy_from_slice(start),
                end_key: Bytes::copy_from_slice(end),
            },
            epoch: RegionEpoch::default(),
            peers: vec![CommandPeer {
                peer_id: region_id,
                store_id: store_meta.store_id,
            }],
        });
    }
    fixture.context(config, store_meta)
}

fn node_with_context(ctx: Arc<NodeContext>) -> Arc<NodeStorage> {
    let storage = SharedStorage::open(&ctx.config.storage.data_dir).unwrap();
    let snapshots = SnapshotManager::new(ctx.config.storage.snap_dir.clone());
    Arc::new(NodeStorage::new_for_test(ctx, storage, snapshots))
}

#[tokio::test]
async fn test_peer_registration_visibility() {
    let fixture = SchedulerFixture::start(1).await;
    let ctx = context_with_regions(&[(1, b"/registry/", b"/registry0")], &fixture);
    let node = node_with_context(Arc::clone(&ctx));
    let group = raft_group_with(&ctx.addresses).await;
    let peer = Peer::new(1, 1, Arc::clone(&ctx), group);
    node.stage_for_test(peer);

    assert!(node.replication_peer(1).is_some());
    let command = put_txn(Bytes::copy_from_slice(b"/registry/pods/default/p"), b"v");
    assert_eq!(
        node.txn(route(1), command.clone()).await.unwrap_err(),
        ExecutionError::NotAdmitted { diagnostic: None }
    );
    assert_eq!(
        node.range(
            route(1),
            RangeCommand::new(
                Bytes::copy_from_slice(b"/registry/pods/default/p"),
                Bytes::new(),
                RangeOption::default(),
            )
            .unwrap(),
        )
        .await
        .unwrap_err(),
        ExecutionError::ReadUnavailable { diagnostic: None }
    );

    node.replication_peer(1)
        .unwrap()
        .start(far_deadline())
        .await
        .unwrap();
    node.register_region_for_test(1);

    let write = node.txn(route(1), command).await.unwrap();
    assert_eq!(write.result, TxnResult::AppliedPut);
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

    node.begin_stop_for_test();
    fixture.close().await;
    node.stop().await.unwrap();
}

#[tokio::test]
async fn test_multiple_regions_isolated() {
    let fixture = SchedulerFixture::start(1).await;
    let ctx = context_with_regions(
        &[
            (1, b"/registry/pods/", b"/registry/pods0"),
            (2, b"/registry/services/", b"/registry/services0"),
        ],
        &fixture,
    );
    let node = node_with_context(Arc::clone(&ctx));
    node.start_single_for_test().await.unwrap();

    let a1 = node
        .txn(
            route(1),
            put_txn(Bytes::copy_from_slice(b"/registry/pods/default/a"), b"va"),
        )
        .await
        .unwrap();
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
    let a2 = node
        .txn(
            route(1),
            put_txn(Bytes::copy_from_slice(b"/registry/pods/default/b"), b"vb"),
        )
        .await
        .unwrap();
    assert!(b2.revision < a2.revision);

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
        ExecutionError::KeyOutOfRegion
    );
    assert_eq!(
        node.txn(
            route(9),
            put_txn(Bytes::copy_from_slice(b"/registry/pods/default/c"), b"x"),
        )
        .await
        .unwrap_err(),
        ExecutionError::RegionNotFound { region_id: 9 }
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
    assert_eq!(pods.result.kvs.len(), 2);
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
    assert_eq!(services.result.kvs.len(), 2);

    node.begin_stop_for_test();
    fixture.close().await;
    node.stop().await.unwrap();
}

#[tokio::test]
async fn test_opened_node_cold_start_heartbeat_and_restart_recovery() {
    let mut scheduler = SchedulerHarness::reserve_with_peers(41, 1).await;
    scheduler.serve().await;
    let dir = TempDir::new("node-lifecycle");
    let mut config = Config::new(
        "127.0.0.1:0".parse().unwrap(),
        "127.0.0.1:0".parse().unwrap(),
        scheduler.endpoint(),
        dir.path().join("data"),
        dir.path().join("snap"),
    );
    config.raft.region_start_timeout_ms = 5_000;
    let client_addr: SocketAddrV4 = "127.0.0.1:24100".parse().unwrap();
    let peer_addr: SocketAddrV4 = "127.0.0.1:24101".parse().unwrap();

    let (stop_tx, stop_rx) = watch::channel(false);
    let opened = OpenedNode::open(config.clone(), client_addr, peer_addr)
        .await
        .unwrap();
    let running = opened.start(stop_rx).await.unwrap();
    let handle = running.handle();
    let store_id = handle.store_meta().store_id;
    let region_id = *handle.store_meta().regions().keys().next().unwrap();

    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let view = scheduler_view(scheduler.address(), 41).await;
            if view.routes.len() == 1 && view.routes[0].leader.is_some() {
                break;
            }
            sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("RunningNode must report leader via event-driven RegionHeartbeat");

    let write = handle
        .txn(
            route(region_id),
            put_txn(Bytes::from_static(b"/registry/pods/default/p"), b"hello"),
        )
        .await
        .unwrap();
    assert_eq!(write.result, TxnResult::AppliedPut);

    stop_tx.send_replace(true);
    running.shutdown().await.unwrap();
    drop(handle);

    let (stop_tx, stop_rx) = watch::channel(false);
    let reopened = OpenedNode::open(config, client_addr, peer_addr)
        .await
        .unwrap();
    assert_eq!(reopened.handle().store_meta().store_id, store_id);
    assert!(
        reopened
            .handle()
            .store_meta()
            .regions()
            .contains_key(&region_id)
    );
    let running = reopened.start(stop_rx).await.unwrap();
    let read = running
        .handle()
        .range(
            route(region_id),
            RangeCommand::new(
                Bytes::from_static(b"/registry/pods/default/p"),
                Bytes::new(),
                RangeOption::default(),
            )
            .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(read.result.kvs.len(), 1);
    assert_eq!(
        read.result.kvs[0].value.as_deref(),
        Some(b"hello".as_slice())
    );

    stop_tx.send_replace(true);
    running.shutdown().await.unwrap();
    scheduler.stop().await;
}

#[tokio::test]
async fn test_opened_node_rejects_cluster_mismatch() {
    let mut scheduler_a = SchedulerHarness::reserve_with_peers(10, 1).await;
    scheduler_a.serve().await;
    let dir = TempDir::new("node-cluster-mismatch");
    let config = Config::new(
        "127.0.0.1:0".parse().unwrap(),
        "127.0.0.1:0".parse().unwrap(),
        scheduler_a.endpoint(),
        dir.path().join("data"),
        dir.path().join("snap"),
    );
    let client_addr: SocketAddrV4 = "127.0.0.1:24102".parse().unwrap();
    let peer_addr: SocketAddrV4 = "127.0.0.1:24103".parse().unwrap();
    let opened = OpenedNode::open(config.clone(), client_addr, peer_addr)
        .await
        .unwrap();
    opened.abort().await.unwrap();
    scheduler_a.stop().await;

    let mut scheduler_b = SchedulerHarness::reserve_with_peers(20, 1).await;
    scheduler_b.serve().await;
    let mut mismatched = config;
    mismatched.scheduler.endpoint = scheduler_b.endpoint();
    let err = match OpenedNode::open(mismatched, client_addr, peer_addr).await {
        Ok(_) => panic!("cluster mismatch must be rejected"),
        Err(err) => err,
    };
    assert!(
        matches!(
            err,
            NodeOpenError::ClusterIdMismatch {
                persisted: 10,
                scheduler: 20,
            }
        ),
        "unexpected error: {err:?}"
    );
    let view = scheduler_view(scheduler_b.address(), 20).await;
    assert!(view.stores.is_empty());
    scheduler_b.stop().await;
}

#[tokio::test]
async fn test_check_raft_groups_detects_unexpected_group_stop() {
    let fixture = SchedulerFixture::start(1).await;
    let ctx = context_with_regions(&[(1, b"/registry/", b"/registry0")], &fixture);
    let node = node_with_context(Arc::clone(&ctx));
    node.start_single_for_test().await.unwrap();
    assert!(node.check_raft_groups().await.is_ok());

    node.replication_peer(1)
        .unwrap()
        .raft_group_for_test()
        .shutdown()
        .await;
    let err = node.check_raft_groups().await.unwrap_err();
    assert!(matches!(err, NodeRuntimeError::GroupFatal(_)));

    node.begin_stop_for_test();
    assert!(node.check_raft_groups().await.is_ok());
    fixture.close().await;
    node.stop().await.unwrap();
}

#[test]
#[should_panic(expected = "persisted region metadata requires persisted store identity")]
fn test_load_meta_orphan_region() {
    let dir = TempDir::new("orphan-region");
    let storage = SharedStorage::open(&dir.path().join("data")).unwrap();
    let region = Region {
        region_id: 1,
        range: Interval {
            start_key: Bytes::from_static(b"/registry/"),
            end_key: Bytes::from_static(b"/registry0"),
        },
        epoch: RegionEpoch::default(),
        peers: vec![CommandPeer {
            peer_id: 1,
            store_id: 1,
        }],
    };
    persist_regions(&storage, &BTreeMap::from([(1, region)])).unwrap();
    let _ = load_meta(&storage);
}

#[test]
#[should_panic(expected = "persisted raft data for region 7 requires persisted region metadata")]
fn test_load_meta_orphan_raft_data() {
    let dir = TempDir::new("orphan-raft");
    let storage = SharedStorage::open(&dir.path().join("data")).unwrap();
    persist_identity(&storage, 1, 1).unwrap();
    let db = storage.db();
    let mut batch = WriteBatch::default();
    batch.put_cf(db.column_family(LOG_CF), raft_log_key(7, 1), [0u8; 4]);
    db.write_sync(batch).unwrap();
    let _ = load_meta(&storage);
}

#[tokio::test]
#[should_panic(expected = "blocking task panicked")]
async fn test_blocking_panic() {
    let _ = blocking(|| -> Result<(), NodeOpenError> {
        panic!("blocking task panicked");
    })
    .await;
}

fn valid_region(region_id: u64, store_id: u64) -> Region {
    Region {
        region_id,
        range: Interval {
            start_key: Bytes::from_static(b"/registry/"),
            end_key: Bytes::from_static(b"/registry0"),
        },
        epoch: RegionEpoch::default(),
        peers: vec![CommandPeer {
            peer_id: region_id,
            store_id,
        }],
    }
}

#[test]
fn test_load_meta_trailing_bytes() {
    let dir = TempDir::new("trailing-identity");
    let storage = SharedStorage::open(&dir.path().join("data")).unwrap();
    let mut raw_identity = encode_value(&(1u64, 1u64)).unwrap();
    raw_identity.push(0xff);
    let mut batch = WriteBatch::default();
    batch.put_cf(
        storage.db().column_family(META_CF),
        META_STORE_KEY,
        raw_identity,
    );
    storage.db().write_sync(batch).unwrap();
    let err = match load_meta(&storage) {
        Ok(_) => panic!("trailing bytes on store identity must be rejected"),
        Err(err) => err,
    };
    assert!(
        matches!(err, NodeOpenError::Codec(CodecError::TrailingBytes { .. })),
        "unexpected error: {err:?}"
    );

    let dir = TempDir::new("trailing-region");
    let storage = SharedStorage::open(&dir.path().join("data")).unwrap();
    persist_identity(&storage, 1, 1).unwrap();
    let mut raw_region = encode_value(&valid_region(1, 1)).unwrap();
    raw_region.push(0xaa);
    let mut batch = WriteBatch::default();
    batch.put_cf(
        storage.db().column_family(META_CF),
        meta_region_key(1),
        raw_region,
    );
    storage.db().write_sync(batch).unwrap();
    let err = match load_meta(&storage) {
        Ok(_) => panic!("trailing bytes on region metadata must be rejected"),
        Err(err) => err,
    };
    assert!(
        matches!(err, NodeOpenError::Codec(CodecError::TrailingBytes { .. })),
        "unexpected error: {err:?}"
    );
}

#[test]
fn test_load_meta_corrupt_records() {
    let dir = TempDir::new("corrupt-zero-cluster");
    let storage = SharedStorage::open(&dir.path().join("data")).unwrap();
    persist_identity(&storage, 0, 1).unwrap();
    assert!(matches!(
        load_meta(&storage),
        Err(NodeOpenError::CorruptMetadata(_))
    ));

    let dir = TempDir::new("corrupt-short-region-key");
    let storage = SharedStorage::open(&dir.path().join("data")).unwrap();
    persist_identity(&storage, 1, 1).unwrap();
    let mut batch = WriteBatch::default();
    batch.put_cf(
        storage.db().column_family(META_CF),
        [0x02, 0x02, 0, 0, 0, 0, 0, 0, 1],
        encode_value(&valid_region(1, 1)).unwrap(),
    );
    storage.db().write_sync(batch).unwrap();
    assert!(matches!(
        load_meta(&storage),
        Err(NodeOpenError::CorruptMetadata(_))
    ));

    let dir = TempDir::new("corrupt-key-id-mismatch");
    let storage = SharedStorage::open(&dir.path().join("data")).unwrap();
    persist_identity(&storage, 1, 1).unwrap();
    let mut batch = WriteBatch::default();
    batch.put_cf(
        storage.db().column_family(META_CF),
        meta_region_key(2),
        encode_value(&valid_region(1, 1)).unwrap(),
    );
    storage.db().write_sync(batch).unwrap();
    assert!(matches!(
        load_meta(&storage),
        Err(NodeOpenError::CorruptMetadata(_))
    ));

    let dir = TempDir::new("corrupt-excluded-local-store");
    let storage = SharedStorage::open(&dir.path().join("data")).unwrap();
    persist_identity(&storage, 1, 1).unwrap();
    let mut batch = WriteBatch::default();
    batch.put_cf(
        storage.db().column_family(META_CF),
        meta_region_key(1),
        encode_value(&valid_region(1, 2)).unwrap(),
    );
    storage.db().write_sync(batch).unwrap();
    assert!(matches!(
        load_meta(&storage),
        Err(NodeOpenError::CorruptMetadata(_))
    ));

    let dir = TempDir::new("corrupt-invalid-range");
    let storage = SharedStorage::open(&dir.path().join("data")).unwrap();
    persist_identity(&storage, 1, 1).unwrap();
    let mut bad_range = valid_region(1, 1);
    bad_range.range.start_key = Bytes::from_static(b"/registry0");
    bad_range.range.end_key = Bytes::from_static(b"/registry/");
    let mut batch = WriteBatch::default();
    batch.put_cf(
        storage.db().column_family(META_CF),
        meta_region_key(1),
        encode_value(&bad_range).unwrap(),
    );
    storage.db().write_sync(batch).unwrap();
    assert!(matches!(
        load_meta(&storage),
        Err(NodeOpenError::CorruptMetadata(_))
    ));
}

#[tokio::test]
async fn test_follower_background_idle() {
    struct PollCount<F> {
        inner: std::pin::Pin<Box<F>>,
        polls: Arc<std::sync::atomic::AtomicUsize>,
    }

    impl<F: std::future::Future> std::future::Future for PollCount<F> {
        type Output = F::Output;

        fn poll(
            mut self: std::pin::Pin<&mut Self>,
            cx: &mut std::task::Context<'_>,
        ) -> std::task::Poll<Self::Output> {
            self.polls.fetch_add(1, Ordering::Relaxed);
            self.inner.as_mut().poll(cx)
        }
    }

    let fixture = SchedulerFixture::start(1).await;
    let store_id = fixture.alloc_id(1).await;
    assert_eq!(store_id, 1);
    let ctx = context_with_regions(&[(1, b"/registry/", b"/registry0")], &fixture);
    let node = node_with_context(Arc::clone(&ctx));
    let group = raft_group_with(&ctx.addresses).await;
    let peer = Peer::new(1, 1, Arc::clone(&ctx), group);
    node.stage_for_test(peer.clone());

    let start_at = Instant::now();
    let health_due = start_at + HEALTH_CHECK_INTERVAL;
    let mut state = HeartbeatState::new(start_at);
    state.store_due = start_at + STORE_HEARTBEAT_INTERVAL;
    state.region_due.insert(1, start_at);
    let mut leaders = Vec::new();
    let due = state.collect_due_heartbeats(
        std::slice::from_ref(&peer),
        start_at + Duration::from_millis(10),
        &mut leaders,
    );
    assert!(due.is_empty());
    assert!(leaders.is_empty());
    assert!(state.region_due.is_empty());
    assert_eq!(state.next_wake(health_due), health_due);

    state.store_due = Instant::now() + STORE_HEARTBEAT_INTERVAL;
    state
        .on_region_stream_error(1, 1, &[1], SchedulerError::transport("broken-1"))
        .unwrap();
    state.store_due = Instant::now() + STORE_HEARTBEAT_INTERVAL;
    state
        .on_region_stream_error(1, 1, &[1], SchedulerError::transport("broken-2"))
        .unwrap();
    assert_eq!(state.region_failures, 2);
    assert!(state.store_due <= Instant::now() + REGION_HEARTBEAT_RETRY);

    let store = Store {
        store_id: 1,
        client_address: String::from("127.0.0.1:24900"),
        peer_address: String::from("127.0.0.1:24901"),
    };
    fixture.register(&store).await;

    let (stop_tx, stop_rx) = watch::channel(false);
    let polls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let bg = tokio::spawn(PollCount {
        inner: Box::pin(run_background(
            Arc::clone(&node),
            store,
            vec![peer],
            stop_rx,
        )),
        polls: Arc::clone(&polls),
    });

    sleep(Duration::from_millis(80)).await;
    let observed_polls = polls.load(Ordering::Relaxed);
    assert!(
        observed_polls < 32,
        "follower background loop busy-spun with {observed_polls} polls in 80ms"
    );

    stop_tx.send_replace(true);
    bg.await.unwrap().unwrap();
    node.begin_stop_for_test();
    fixture.close().await;
    node.stop().await.unwrap();
}
