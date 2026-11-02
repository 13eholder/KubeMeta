use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use tokio::sync::{mpsc, watch};

use super::*;
use crate::command::{
    ExecutionError, Peer as CommandPeer, PeerAddressRequest, PutCommand, RangeOption, RegionEpoch,
    RevisionRequest, TxnFailure, TxnOption, TxnResult, TxnSuccess,
};
use crate::context::{NodeContext, StoreMeta};
use crate::scheduler::HeartbeatState;

fn far_deadline() -> Instant {
    Instant::now() + Duration::from_secs(60)
}

fn route(region_id: u64) -> RegionContext {
    RegionContext {
        region_id,
        epoch: RegionEpoch::default(),
    }
}

fn context_with_regions(
    regions: &[(u64, &[u8], &[u8])],
) -> (
    Arc<NodeContext>,
    mpsc::Receiver<RevisionRequest>,
    mpsc::Receiver<PeerAddressRequest>,
) {
    let config = test_support::configs();
    let mut store_meta = StoreMeta::new(1, 1);
    for &(region_id, start, end) in regions {
        store_meta.add_region(crate::command::Region {
            region_id: region_id,
            range: crate::command::Interval {
                start_key: Bytes::copy_from_slice(start),
                end_key: Bytes::copy_from_slice(end),
            },
            epoch: crate::command::RegionEpoch::default(),
            peers: vec![crate::command::Peer {
                peer_id: region_id,
                store_id: store_meta.store_id,
            }],
        });
    }
    let (scheduler, revision_rx, address_rx) = crate::context::test_scheduler_ports();
    (
        Arc::new(NodeContext {
            config,
            store_meta,
            scheduler,
        }),
        revision_rx,
        address_rx,
    )
}

fn node_with_context(
    ctx: Arc<NodeContext>,
    client: Client,
    revision_rx: mpsc::Receiver<RevisionRequest>,
    address_rx: mpsc::Receiver<PeerAddressRequest>,
    heartbeats: tokio::sync::watch::Sender<Arc<HeartbeatState>>,
) -> Arc<NodeStorage> {
    let storage = SharedStorage::open(&ctx.config.storage.data_dir).unwrap();
    let snapshots = SnapshotManager::new(ctx.config.storage.snap_dir.clone());
    let store = crate::command::Store {
        store_id: ctx.store_meta.store_id,
        client_address: String::from("127.0.0.1:0"),
        peer_address: String::from("127.0.0.1:0"),
    };
    Arc::new(NodeStorage::new(
        ctx,
        storage,
        snapshots,
        heartbeats,
        client,
        store,
        crate::node::SchedulerPorts {
            revisions: revision_rx,
            addresses: address_rx,
        },
    ))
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

/// 部分启动失败（真实不可达成员）返回 Region 错误且组留驻 stage；stop
/// 收尾后业务查找不可用、finish_stop 后按未登记处理，外部生产者保持关闭。
#[tokio::test]
async fn test_begin_stop_then_stop_after_start_failure() {
    let mut config = test_support::configs();
    config.raft.region_start_timeout_ms = 300;
    let mut store_meta = StoreMeta::new(1, 1);
    store_meta.add_region(crate::command::Region {
        region_id: 1,
        range: crate::command::Interval {
            start_key: Bytes::from_static(b"/registry/"),
            end_key: Bytes::from_static(b"/registry0"),
        },
        epoch: crate::command::RegionEpoch::default(),
        peers: (BTreeMap::from([
            (
                1,
                crate::node::test_support::store(1, String::from("127.0.0.1:1")),
            ),
            (
                2,
                crate::node::test_support::store(2, String::from("127.0.0.1:1")),
            ),
        ]))
        .iter()
        .map(|(&peer_id, store)| crate::command::Peer {
            peer_id,
            store_id: store.store_id,
        })
        .collect(),
    });
    let (scheduler, revision_rx, address_rx) = crate::context::test_scheduler_ports();
    let ctx = Arc::new(NodeContext {
        config,
        store_meta,
        scheduler,
    });
    let fixture = crate::node::test_support::tso_fixture(1).await;
    fixture
        .register(&test_support::store(2, String::from("127.0.0.1:1")))
        .await;
    let node = node_with_context(
        Arc::clone(&ctx),
        fixture.scheduler(),
        revision_rx,
        address_rx,
        fixture.heartbeats(),
    );

    let error = node.start(fixture.stop_receiver()).await.unwrap_err();
    let NodeStartError::Region { region_id, source } = error else {
        panic!("expected a region start error, got {error:?}");
    };
    assert_eq!(region_id, 1);
    assert!(matches!(
        source,
        RaftStartError::CatchUp { peer_id: 2, .. } | RaftStartError::Deadline { peer_id: 1 }
    ));

    assert!(node.registered_raft_group_for_test(1).is_some());
    let write = node
        .txn(
            route(1),
            put_txn(Bytes::copy_from_slice(b"/registry/p"), b"v"),
        )
        .await
        .unwrap_err();
    assert_eq!(write, ExecutionError::NotAdmitted { diagnostic: None });

    assert!(node.check_raft_groups().await.is_ok());
    node.begin_stop();
    fixture.close().await;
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
    assert_eq!(write, ExecutionError::NotAdmitted { diagnostic: None });

    node.finish_stop();
    let write = node
        .txn(
            route(1),
            put_txn(Bytes::copy_from_slice(b"/registry/p"), b"v"),
        )
        .await
        .unwrap_err();
    assert_eq!(write, ExecutionError::RegionNotFound { region_id: 1 });
    assert!(node.registered_raft_group_for_test(1).is_none());
}

#[tokio::test(flavor = "current_thread")]
async fn test_start_cancel_keeps_created_groups_for_stop() {
    let (ctx, revision_rx, address_rx) =
        context_with_regions(&[(1, b"a", b"m"), (2, b"m", b"z"), (3, b"z", b"{")]);
    let fixture = crate::node::test_support::tso_fixture(1).await;
    let node = node_with_context(
        Arc::clone(&ctx),
        fixture.scheduler(),
        revision_rx,
        address_rx,
        fixture.heartbeats(),
    );
    let (stop, stop_rx) = watch::channel(false);
    let start = node.start(stop_rx);
    tokio::pin!(start);
    tokio::select! {
        biased;
        result = &mut start => panic!("startup completed before cancellation: {result:?}"),
        _ = async {
            loop {
                if node
                    .router
                    .peers()
                    .iter()
                    .any(|peer| peer.region_id() == 1)
                {
                    break;
                }
                tokio::task::yield_now().await;
            }
        } => {}
    }

    stop.send_replace(true);
    assert!(matches!(start.await, Err(NodeStartError::Canceled)));
    assert!(!node.router.peers().is_empty());
    node.begin_stop();
    fixture.close().await;
    node.stop().await.unwrap();
    node.finish_stop();
}

/// stage 后复制视图可用而业务查找不可用；完整 start 后业务真实写读。
#[tokio::test]
async fn test_peer_registration_visibility() {
    let (ctx, revision_rx, address_rx) = context_with_regions(&[(1, b"/registry/", b"/registry0")]);
    let fixture = crate::node::test_support::tso_fixture(1).await;
    let mut config = test_support::configs();
    config.raft.region_start_timeout_ms = 1;
    config.cluster.bootstrap = false;
    let (staged_scheduler, staged_revision_rx, staged_address_rx) =
        crate::context::test_scheduler_ports();
    let staged_ctx = Arc::new(NodeContext {
        config,
        store_meta: {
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
            store_meta
        },
        scheduler: staged_scheduler,
    });
    let storage = SharedStorage::open(&staged_ctx.config.storage.data_dir).unwrap();
    let staged_node = NodeStorage::new(
        Arc::clone(&staged_ctx),
        storage,
        crate::raft::SnapshotManager::new(staged_ctx.config.storage.snap_dir.clone()),
        fixture.heartbeats(),
        fixture.scheduler(),
        crate::command::Store {
            store_id: 1,
            client_address: String::from("127.0.0.1:0"),
            peer_address: String::from("127.0.0.1:0"),
        },
        crate::node::SchedulerPorts {
            revisions: staged_revision_rx,
            addresses: staged_address_rx,
        },
    );

    // Join 无 leader 达到启动期限：失败不收尾，组留驻 stage。
    assert!(matches!(
        staged_node.start(fixture.stop_receiver()).await,
        Err(NodeStartError::Region { region_id: 1, .. })
    ));
    assert!(staged_node.registered_raft_group_for_test(1).is_some());
    let command = put_txn(Bytes::copy_from_slice(b"/registry/pods/default/p"), b"v");
    assert_eq!(
        staged_node
            .txn(route(1), command.clone())
            .await
            .unwrap_err(),
        ExecutionError::NotAdmitted { diagnostic: None }
    );
    staged_node.stop().await.unwrap();
    staged_node.finish_stop();

    // 完整 start：逐组启动并发布 ready，业务路径真实写读。
    let node = node_with_context(
        Arc::clone(&ctx),
        fixture.scheduler(),
        revision_rx,
        address_rx,
        fixture.heartbeats(),
    );
    node.start(fixture.stop_receiver()).await.unwrap();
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
    node.begin_stop();
    fixture.close().await;
    node.stop().await.unwrap();
    node.finish_stop();
}

#[tokio::test]
async fn test_multiple_regions_isolated() {
    let (ctx, revision_rx, address_rx) = context_with_regions(&[
        (1, b"/registry/pods/", b"/registry/pods0"),
        (2, b"/registry/services/", b"/registry/services0"),
    ]);
    let fixture = crate::node::test_support::tso_fixture(1).await;
    let node = node_with_context(
        Arc::clone(&ctx),
        fixture.scheduler(),
        revision_rx,
        address_rx,
        fixture.heartbeats(),
    );
    node.start(fixture.stop_receiver()).await.unwrap();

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
        ExecutionError::KeyOutOfRegion
    );
    assert_eq!(
        node.txn(
            route(2),
            put_txn(Bytes::copy_from_slice(b"/registry/pods/default/a"), b"x"),
        )
        .await
        .unwrap_err(),
        ExecutionError::KeyOutOfRegion
    );
    // 未描述 Region：精确匹配 miss。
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
    node.begin_stop();
    fixture.close().await;
    node.stop().await.unwrap();
    node.finish_stop();
}

/// stage 后未成形的组心跳为空视图；start 并 register 后心跳反映真实
/// leader、水位与描述成员。
#[tokio::test]
async fn test_heartbeat_snapshot_reflects_registered_peer() {
    let (ctx, revision_rx, address_rx) = context_with_regions(&[(1, b"a", b"m")]);
    let fixture = crate::node::test_support::tso_fixture(1).await;
    let node = node_with_context(
        Arc::clone(&ctx),
        fixture.scheduler(),
        revision_rx,
        address_rx,
        fixture.heartbeats(),
    );
    node.spawn_scheduler_workers().await;
    let peer = Peer::new(
        1,
        1,
        Arc::clone(&ctx),
        test_support::raft_group().await,
        Arc::new(TaskSet::new()),
    );
    node.router.stage(peer.clone());

    let before = node.heartbeat_snapshot(1);
    assert_eq!(before.region_id, 1);
    assert_eq!(before.start_key.as_ref(), b"a");
    assert_eq!(before.end_key.as_ref(), b"m");
    assert_eq!(before.peer_id, 1);
    assert_eq!(before.epoch, RegionEpoch::default());
    assert_eq!(before.leader_id, None);
    assert_eq!(before.leader_store_id, None);
    assert_eq!(before.leader_term, 0);
    assert_eq!(before.watermark, 0);
    assert!(before.peers.is_empty());

    peer.start(far_deadline()).await.unwrap();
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
        vec![CommandPeer {
            peer_id: 1,
            store_id: after.peers[0].store_id,
        }]
    );
    assert_eq!(after.leader_store_id, Some(after.peers[0].store_id));

    let second = node
        .txn(route(1), put_txn(Bytes::copy_from_slice(b"c"), b"v"))
        .await
        .unwrap();
    let progressed = node.heartbeat_snapshot(1);
    assert_eq!(progressed.leader_term, second.raft_term);
    assert_eq!(progressed.watermark, second.revision);
    assert!(progressed.watermark > after.watermark);
    node.begin_stop();
    fixture.close().await;
    node.stop_scheduler_workers().await;
    node.stop().await.unwrap();
    node.finish_stop();
}

#[tokio::test]
async fn test_next_scheduler_exit_reports_worker_failure() {
    let (ctx, revision_rx, address_rx) = context_with_regions(&[(1, b"a", b"m")]);
    let fixture = crate::node::test_support::tso_fixture(1).await;
    let node = node_with_context(
        ctx,
        fixture.scheduler(),
        revision_rx,
        address_rx,
        fixture.heartbeats(),
    );
    node.spawn_scheduler_workers().await;
    node.scheduler_workers.lock().await.spawn(async {
        (
            "test worker",
            Err(ClientRunError::WorkerExited {
                worker: "test worker",
            }),
        )
    });
    let exit = node.next_scheduler_exit().await;
    assert!(matches!(
        exit,
        SchedulerExit::Failed(ClientRunError::WorkerExited {
            worker: "test worker"
        })
    ));
    let stop = node.stop_scheduler_workers().await;
    assert!(stop.failure.is_none());
    assert!(stop.panic.is_none());
    fixture.close().await;
}

#[tokio::test]
async fn test_next_scheduler_exit_reports_panic_without_unwinding() {
    let (ctx, revision_rx, address_rx) = context_with_regions(&[(1, b"a", b"m")]);
    let fixture = crate::node::test_support::tso_fixture(1).await;
    let node = node_with_context(
        ctx,
        fixture.scheduler(),
        revision_rx,
        address_rx,
        fixture.heartbeats(),
    );
    node.spawn_scheduler_workers().await;
    node.scheduler_workers.lock().await.spawn(async {
        panic!("scheduler worker panic");
    });
    assert!(matches!(
        node.next_scheduler_exit().await,
        SchedulerExit::Panicked(_)
    ));
    let stop = node.stop_scheduler_workers().await;
    assert!(stop.failure.is_none());
    assert!(stop.panic.is_none());
    fixture.close().await;
}

#[tokio::test]
async fn test_stop_scheduler_workers_drains_failure_and_panic() {
    let (ctx, revision_rx, address_rx) = context_with_regions(&[(1, b"a", b"m")]);
    let fixture = crate::node::test_support::tso_fixture(1).await;
    let node = node_with_context(
        ctx,
        fixture.scheduler(),
        revision_rx,
        address_rx,
        fixture.heartbeats(),
    );
    node.spawn_scheduler_workers().await;
    {
        let mut guard = node.scheduler_workers.lock().await;
        let workers: &mut tokio::task::JoinSet<(&'static str, Result<(), ClientRunError>)> =
            &mut guard;
        workers.spawn(async {
            (
                "failing worker",
                Err(ClientRunError::WorkerExited {
                    worker: "failing worker",
                }),
            )
        });
        workers.spawn(async {
            panic!("scheduler worker panic");
        });
    }
    let stop = node.stop_scheduler_workers().await;
    assert!(matches!(
        stop.failure,
        Some(ClientRunError::WorkerExited {
            worker: "failing worker"
        })
    ));
    assert!(stop.panic.is_some());
    fixture.close().await;
}

#[tokio::test]
#[should_panic(expected = "region 1 is not registered")]
async fn test_heartbeat_snapshot_unregistered_region() {
    let (ctx, revision_rx, address_rx) = context_with_regions(&[(1, b"a", b"m")]);
    let (heartbeats, _receiver) = watch::channel(Arc::new(HeartbeatState::Pending));
    let fixture = crate::node::test_support::tso_fixture(1).await;
    let node = node_with_context(
        ctx,
        fixture.scheduler(),
        revision_rx,
        address_rx,
        heartbeats,
    );
    let _ = node.heartbeat_snapshot(1);
}

#[tokio::test]
async fn test_peer_construction_rejects_identity_mismatch() {
    let mut described = StoreMeta::new(1, 1);
    described.add_region(crate::command::Region {
        region_id: 1,
        range: crate::command::Interval {
            start_key: Bytes::from_static(b"/registry/"),
            end_key: Bytes::from_static(b"/registry0"),
        },
        epoch: crate::command::RegionEpoch::default(),
        peers: vec![crate::command::Peer {
            peer_id: 1,
            store_id: described.store_id,
        }],
    });
    let ctx = Arc::new(NodeContext {
        config: test_support::configs(),
        store_meta: described,
        scheduler: crate::context::test_scheduler_handle(),
    });
    let group = test_support::raft_group().await;
    let cleanup_group = group.clone();
    let attempt = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        Peer::new(7, 1, ctx, group, Arc::new(TaskSet::new()))
    }));
    assert!(attempt.is_err());
    cleanup_group.shutdown().await;
}
#[tokio::test]
async fn test_observe_publishes_pending_and_full_active_state() {
    let (ctx, revision_rx, address_rx) = context_with_regions(&[(1, b"a", b"m"), (2, b"m", b"z")]);
    let fixture = crate::node::test_support::tso_fixture(1).await;
    let storage = SharedStorage::open(&ctx.config.storage.data_dir).unwrap();
    let (heartbeat_tx, mut heartbeat_rx) = watch::channel(Arc::new(HeartbeatState::Pending));
    let node = Arc::new(NodeStorage::new(
        Arc::clone(&ctx),
        storage,
        crate::raft::SnapshotManager::new(ctx.config.storage.snap_dir.clone()),
        heartbeat_tx,
        fixture.scheduler(),
        crate::command::Store {
            store_id: 1,
            client_address: String::from("127.0.0.1:0"),
            peer_address: String::from("127.0.0.1:0"),
        },
        crate::node::SchedulerPorts {
            revisions: revision_rx,
            addresses: address_rx,
        },
    ));
    assert!(matches!(
        heartbeat_rx.borrow_and_update().as_ref(),
        HeartbeatState::Pending
    ));

    let (observe_stop, observe_stop_rx) = watch::channel(false);
    let observer =
        tokio::spawn(Arc::clone(&node).observe(Duration::from_millis(10), observe_stop_rx));
    node.start(fixture.stop_receiver()).await.unwrap();
    let initial = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let state = heartbeat_rx.borrow_and_update().clone();
            if matches!(state.as_ref(), HeartbeatState::Active { .. }) {
                break state;
            }
            heartbeat_rx
                .changed()
                .await
                .expect("Node observer must keep the state channel open");
        }
    })
    .await
    .expect("registered regions must publish Active");
    let HeartbeatState::Active { store, regions } = initial.as_ref() else {
        panic!("Node observer must publish Active after registration");
    };
    assert_eq!(store.store_id, 1);
    assert_eq!(store.replica_count, 2);
    assert_eq!(regions.keys().copied().collect::<Vec<_>>(), vec![1, 2]);

    let write = node
        .txn(route(1), put_txn(Bytes::from_static(b"b"), b"value"))
        .await
        .unwrap();
    let progressed = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let state = heartbeat_rx.borrow_and_update().clone();
            if let HeartbeatState::Active { regions, .. } = state.as_ref()
                && regions[&1].watermark >= write.revision
            {
                break state;
            }
            heartbeat_rx
                .changed()
                .await
                .expect("Node observer must keep the state channel open");
        }
    })
    .await
    .expect("the applied watermark must be observed");
    let HeartbeatState::Active { regions, .. } = progressed.as_ref() else {
        panic!("Node observer must retain Active");
    };
    assert_eq!(regions[&1].watermark, write.revision);

    node.begin_stop();
    observe_stop.send_replace(true);
    observer.await.unwrap().unwrap();
    fixture.close().await;
    node.stop().await.unwrap();
    node.finish_stop();
}
