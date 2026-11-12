use std::time::Duration;

use bytes::Bytes;
use openraft::storage::{RaftLogReader, RaftLogStorage, RaftStateMachine};
use openraft::{CommittedLeaderId, Entry, EntryPayload, LogId};
use tokio::time::Instant;

use super::*;
use crate::bootstrap::{persist_identity, persist_regions};
use crate::command::{
    PutCommand, RaftCommand, RangeCommand, RangeOption, RegionContext, RegionEpoch, TxnCommand,
    TxnFailure, TxnOption, TxnSuccess,
};
use crate::context::{NodeContext, StoreMeta};
use crate::node::test_support::{configs, raft_group, snapshot_store, unique_dir};
use crate::peer::Peer;
use crate::tasks::TaskSet;

/// 屏障按完整 LogId 比较：旧 leader 的高 index 视图仍须 fail-fast。
#[tokio::test]
async fn test_read_barrier_rejects_stale_leader_view() {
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
    let fixture = crate::node::test_support::tso_fixture(1).await;
    let ctx = Arc::new(NodeContext {
        config,
        store_meta,
        scheduler: fixture.scheduler_handle(),
    });
    let mut group = raft_group().await;
    let live_tasks = Arc::new(TaskSet::new());
    let live = Peer::new(
        1,
        1,
        Arc::clone(&ctx),
        group.clone(),
        Arc::clone(&live_tasks),
    );
    live.start(Instant::now() + Duration::from_secs(60))
        .await
        .unwrap();
    let route = RegionContext {
        region_id: 1,
        epoch: RegionEpoch::default(),
    };
    let key = Bytes::from_static(b"/registry/pods/default/p");
    // 先经真实路径提交一条日志，屏障水位必然为 Some。
    live.txn(
        route,
        Instant::now() + Duration::from_secs(60),
        TxnCommand {
            key: key.clone(),
            option: TxnOption::IfModRevision(0),
            success: TxnSuccess::Put(PutCommand {
                value: Bytes::from_static(b"v"),
                lease_id: 0,
            }),
            failure: TxnFailure::ReadCurrent,
        },
    )
    .await
    .unwrap();

    // 仅在本模块测试中替换私有 reader，构造旧 leader 的高 index 视图。
    let mut stale = StateMachine::new(snapshot_store(1).await);
    group.view_reader = stale.reader();
    stale
        .apply(vec![Entry {
            log_id: LogId::new(CommittedLeaderId::new(0, 1), 1_000),
            payload: EntryPayload::Blank,
        }])
        .await
        .unwrap();

    let stale_tasks = Arc::new(TaskSet::new());
    let peer = Peer::new(1, 1, ctx, group, Arc::clone(&stale_tasks));
    let cleanup_peer = peer.clone();
    let result = tokio::spawn(async move {
        peer.range(
            route,
            Instant::now() + Duration::from_secs(60),
            RangeCommand::new(key, Bytes::new(), RangeOption::default()).unwrap(),
        )
        .await
    })
    .await;
    assert!(result.expect_err("stale read must fail fast").is_panic());

    live.close();
    cleanup_peer.close();
    fixture.close().await;
    live_tasks.close_external_producers();
    stale_tasks.close_external_producers();
    cleanup_peer.stop().await.unwrap();
    live_tasks.wait().await.unwrap();
    let stale_task_result = tokio::spawn({
        let stale_tasks = Arc::clone(&stale_tasks);
        async move { stale_tasks.wait().await }
    })
    .await;
    assert!(
        stale_task_result
            .expect_err("the TaskSet owner must observe the stale read panic")
            .is_panic()
    );
}

#[tokio::test]
async fn test_bootstrap_unreachable_learner_deadline() {
    let fixture = crate::node::test_support::tso_fixture(1).await;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    fixture
        .register(&crate::node::test_support::store(
            2,
            listener.local_addr().unwrap().to_string(),
        ))
        .await;
    let config = configs();
    let storage = SharedStorage::open(&config.storage.data_dir).unwrap();
    let snapshots = SnapshotManager::new(config.storage.snap_dir.clone());
    let group = create_raft(
        1,
        1,
        1,
        &snapshots,
        &config.raft,
        &storage,
        &fixture.scheduler_handle(),
    )
    .await
    .unwrap();
    let peers = BTreeMap::from([
        (
            1,
            crate::command::Peer {
                peer_id: 1,
                store_id: 1,
            },
        ),
        (
            2,
            crate::command::Peer {
                peer_id: 2,
                store_id: 2,
            },
        ),
    ]);
    let deadline = Instant::now() + Duration::from_millis(250);
    let result = start_bootstrap(&group, 1, &peers, deadline).await;
    assert!(matches!(
        result,
        Err(RaftStartError::CatchUp { peer_id: 2, .. })
            | Err(RaftStartError::Deadline { peer_id: 1 })
    ));
    let metrics = group.raft_for_test().metrics();
    let metrics = metrics.borrow();
    assert_eq!(
        metrics
            .membership_config
            .membership()
            .get_joint_config()
            .len(),
        1
    );
    assert_eq!(
        metrics
            .membership_config
            .membership()
            .voter_ids()
            .collect::<Vec<_>>(),
        vec![1]
    );
    drop(metrics);
    group.raft_for_test().shutdown().await.unwrap();
    fixture.close().await;
}

#[tokio::test]
async fn test_expired_bootstrap() {
    let group = raft_group().await;
    let result = start_bootstrap(
        &group,
        1,
        &BTreeMap::from([(
            1,
            crate::command::Peer {
                peer_id: 1,
                store_id: 1,
            },
        )]),
        Instant::now(),
    )
    .await;
    assert!(matches!(
        result,
        Err(RaftStartError::Deadline { peer_id: 1 })
    ));
    assert!(
        group
            .raft_for_test()
            .metrics()
            .borrow()
            .membership_config
            .log_id()
            .is_none()
    );
    assert!(group.view().last_applied().is_none());
    group.raft_for_test().shutdown().await.unwrap();
}

#[tokio::test]
async fn test_join_without_leader() {
    let group = raft_group().await;
    let peers = BTreeMap::from([(
        1,
        crate::command::Peer {
            peer_id: 1,
            store_id: 1,
        },
    )]);
    let result = start_join(
        &group,
        1,
        &peers,
        Instant::now() + Duration::from_millis(40),
    )
    .await;
    assert!(matches!(
        result,
        Err(RaftStartError::LeaderWait(_)) | Err(RaftStartError::Deadline { peer_id: 1 })
    ));
    assert!(
        group
            .raft_for_test()
            .metrics()
            .borrow()
            .membership_config
            .log_id()
            .is_none()
    );
    assert!(group.view().last_applied().is_none());
    group.raft_for_test().shutdown().await.unwrap();
}

#[tokio::test]
async fn test_core_stop_reason_observes_lifecycle() {
    let group = raft_group().await;
    assert_eq!(group.core_stop_reason().await, None);
    group.shutdown().await;
    assert_eq!(
        group.core_stop_reason().await,
        Some(openraft::error::Fatal::Stopped)
    );
}

#[tokio::test]
async fn test_snapshot_policy() {
    let snap_root = unique_dir("snap");
    let raft_config = crate::config::RaftConfig {
        snapshot_logs: 500,
        ..crate::config::RaftConfig::default()
    };
    let storage = SharedStorage::open(&unique_dir("raft")).unwrap();
    let snapshot_manager = SnapshotManager::new(snap_root.clone());
    let group = create_raft(
        1,
        1,
        1,
        &snapshot_manager,
        &raft_config,
        &storage,
        &crate::context::test_scheduler_handle(),
    )
    .await
    .unwrap();
    start_bootstrap(
        &group,
        1,
        &BTreeMap::from([(
            1,
            crate::command::Peer {
                peer_id: 1,
                store_id: 1,
            },
        )]),
        Instant::now() + Duration::from_secs(30),
    )
    .await
    .unwrap();
    let mut last_acknowledged = None;
    for revision in 1..=1505 {
        last_acknowledged = Some(
            group
                .raft_for_test()
                .client_write(RaftCommand::Advance { revision })
                .await
                .unwrap()
                .log_id,
        );
    }
    group
        .raft_for_test()
        .wait(Some(Duration::from_secs(60)))
        .metrics(
            |metrics| {
                metrics.snapshot.is_some() && metrics.purged.is_some_and(|purged| purged.index >= 1)
            },
            "policy snapshot built and logs purged",
        )
        .await
        .unwrap();
    let (snapshot, purged) = {
        let metrics = group.raft_for_test().metrics();
        let metrics = metrics.borrow();
        (metrics.snapshot.unwrap(), metrics.purged.unwrap())
    };
    assert!(purged.index < snapshot.index);
    let mut log_reader = RaftLogStore::new(1, storage.db());
    assert!(
        log_reader
            .try_get_log_entries(0..purged.index)
            .await
            .unwrap()
            .is_empty()
    );
    let view = group.view();
    assert_eq!(view.watermark(), 1505);
    assert_eq!(view.last_applied(), last_acknowledged);
    let region_dir = snap_root.join("1");
    let mut names: Vec<String> = std::fs::read_dir(&region_dir)
        .unwrap()
        .map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned())
        .collect();
    names.sort();
    assert_eq!(names.len(), 1);
    assert!(names[0].ends_with(".snap"));
    assert!(!names[0].starts_with("incoming-"));
    group.raft_for_test().shutdown().await.unwrap();
    drop(group);
    drop(snapshot_manager);
    let recovered_manager = SnapshotManager::new(snap_root.clone());
    let recovered = create_raft(
        1,
        1,
        1,
        &recovered_manager,
        &raft_config,
        &storage,
        &crate::context::test_scheduler_handle(),
    )
    .await
    .unwrap();
    assert_eq!(recovered.view().watermark(), 1505);
    assert_eq!(recovered.view().last_applied(), last_acknowledged);
    recovered.raft_for_test().shutdown().await.unwrap();
}

#[tokio::test]
async fn test_vote_only_waits_without_initializing() {
    let config = configs();
    let mut store_meta = StoreMeta::new(1, 1);
    store_meta.add_region(crate::command::Region {
        region_id: 1,
        range: crate::command::Interval {
            start_key: Bytes::from_static(b"/registry/"),
            end_key: Bytes::from_static(b"/registry0"),
        },
        epoch: RegionEpoch::default(),
        peers: vec![crate::command::Peer {
            peer_id: 7,
            store_id: 1,
        }],
    });
    let storage = SharedStorage::open(&config.storage.data_dir).unwrap();
    persist_identity(&storage, 1, 1).unwrap();
    persist_regions(&storage, store_meta.regions()).unwrap();
    let mut logs = RaftLogStore::new(1, storage.db());
    let vote = openraft::Vote::new(3, 7);
    logs.save_vote(&vote).await.unwrap();
    let snapshots = SnapshotManager::new(config.storage.snap_dir.clone());
    let fixture = crate::node::test_support::tso_fixture(1).await;
    let group = create_raft(
        7,
        1,
        1,
        &snapshots,
        &config.raft,
        &storage,
        &fixture.scheduler_handle(),
    )
    .await
    .unwrap();
    assert!(group.is_initialized().await.unwrap());
    let tasks = Arc::new(TaskSet::new());
    let peer = Peer::new(
        7,
        1,
        Arc::new(NodeContext {
            config,
            store_meta,
            scheduler: fixture.scheduler_handle(),
        }),
        group,
        Arc::clone(&tasks),
    );
    let result = peer.start(Instant::now() + Duration::from_millis(80)).await;
    assert!(matches!(
        result,
        Err(RaftStartError::LeaderWait(_)
            | RaftStartError::MembershipWait { .. }
            | RaftStartError::Deadline { .. })
    ));
    peer.close();
    tasks.close_external_producers();
    fixture.close().await;
    peer.stop().await.unwrap();
    tasks.wait().await.unwrap();
    assert_eq!(logs.read_vote().await.unwrap(), Some(vote));
    assert!(logs.try_get_log_entries(0..).await.unwrap().is_empty());
}
