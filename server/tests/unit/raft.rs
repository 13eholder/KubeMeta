use std::time::Duration;

use bytes::Bytes;
use openraft::storage::{RaftLogReader, RaftStateMachine};
use openraft::{CommittedLeaderId, Entry, EntryPayload, LogId};
use tokio::time::Instant;

use super::*;
use crate::command::{
    CommandMeta, PutCommand, RaftCommand, RangeCommand, RangeOption, RegionEpoch, TxnCommand,
    TxnFailure, TxnOption, TxnSuccess,
};
use crate::node::test_support::{configs, raft_group, snapshot_store, unique_dir};
use crate::node::{GlobalCtx, RegionMeta, StoreMeta};
use crate::peer::Peer;

/// 屏障按完整 LogId 比较：旧 leader 的高 index 视图仍须 fail-fast。
#[tokio::test]
#[should_panic(expected = "read execution ended without a result")]
async fn test_read_barrier_rejects_stale_leader_view() {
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
    let ctx = Arc::new(GlobalCtx { config, store_meta });
    let fixture = crate::node::test_support::tso_fixture(1).await;
    let mut group = raft_group().await;
    let live = Peer::new(1, 1, Arc::clone(&ctx), group.clone(), fixture.client());
    live.start(Instant::now() + Duration::from_secs(60))
        .await
        .unwrap();
    let route = CommandMeta {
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
    let mut stale = StateMachine::new(snapshot_store(1));
    group.view_reader = stale.reader();
    stale
        .apply(vec![Entry {
            log_id: LogId::new(CommittedLeaderId::new(0, 1), 1_000),
            payload: EntryPayload::Blank,
        }])
        .await
        .unwrap();

    let peer = Peer::new(1, 1, ctx, group, fixture.client());
    peer.range(
        route,
        Instant::now() + Duration::from_secs(60),
        RangeCommand::new(key, Bytes::new(), RangeOption::default()).unwrap(),
    )
    .await
    .unwrap();
}

#[tokio::test]
async fn test_bootstrap_unreachable_learner_deadline() {
    let group = raft_group().await;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let peers = BTreeMap::from([
        (
            1,
            PeerNode {
                store_id: 1,
                peer_address: "127.0.0.1:1".to_owned(),
            },
        ),
        (
            2,
            PeerNode {
                store_id: 2,
                peer_address: listener.local_addr().unwrap().to_string(),
            },
        ),
    ]);
    let deadline = Instant::now() + Duration::from_millis(250);
    let result = start_bootstrap(&group, 1, &peers, deadline).await;
    assert!(matches!(
        result,
        Err(RaftStartError::CatchUp { peer_id: 2 }) | Err(RaftStartError::Deadline { peer_id: 1 })
    ));
    let metrics = group.raft().metrics();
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
    group.raft().shutdown().await.unwrap();
}

#[tokio::test]
async fn test_expired_bootstrap_does_not_initialize() {
    let group = raft_group().await;
    let result = start_bootstrap(
        &group,
        1,
        &BTreeMap::from([(1, PeerNode::default())]),
        Instant::now(),
    )
    .await;
    assert!(matches!(
        result,
        Err(RaftStartError::Deadline { peer_id: 1 })
    ));
    assert!(
        group
            .raft()
            .metrics()
            .borrow()
            .membership_config
            .log_id()
            .is_none()
    );
    assert!(group.view().last_applied().is_none());
    group.raft().shutdown().await.unwrap();
}

// #[tokio::test]
// async fn test_single_voter_published_membership() {
//     let group = raft_group().await;
//     let node = PeerNode {
//         store_id: 17,
//         peer_address: "127.0.0.1:2381".to_owned(),
//     };
//     let peers = BTreeMap::from([(1, node)]);
//     start_bootstrap(&group, 1, &peers, Instant::now() + Duration::from_secs(5))
//         .await
//         .unwrap();
//     group.raft().ensure_linearizable().await.unwrap();
//     let view = group.view();
//     let metrics = group.raft().metrics();
//     let metrics = metrics.borrow();
//     assert!(metrics.membership_config.nodes().eq(peers.iter()));
//     assert!(metrics.membership_config.log_id().is_some());
//     assert!(view.last_applied() >= *metrics.membership_config.log_id());
//     group.raft().shutdown().await.unwrap();
// }

#[tokio::test]
async fn test_join_without_leader_does_not_initialize() {
    let group = raft_group().await;
    let peers = BTreeMap::from([(1, PeerNode::default())]);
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
            .raft()
            .metrics()
            .borrow()
            .membership_config
            .log_id()
            .is_none()
    );
    assert!(group.view().last_applied().is_none());
    group.raft().shutdown().await.unwrap();
}

#[tokio::test]
async fn test_create_raft_rejects_non_empty_snapshot_dir() {
    let snap_root = unique_dir("snap");
    let region_dir = snap_root.join("1");
    std::fs::create_dir_all(&region_dir).unwrap();
    std::fs::write(region_dir.join("stale.snap"), b"stale").unwrap();
    let config = configs();
    let storage = SharedStorage::open(&unique_dir("raft")).unwrap();
    assert!(matches!(
        create_raft(1, 1, 1, &snap_root, &config.raft, &storage).await,
        Err(RaftStartError::SnapshotStore {
            source: crate::raft::SnapshotStoreError::NonEmptyDir { .. },
        })
    ));
}

#[tokio::test]
async fn test_snapshot_policy_builds_purges_and_cleans_files() {
    let snap_root = unique_dir("snap");
    let raft_config = crate::config::RaftConfig {
        snapshot_logs: 500,
        ..crate::config::RaftConfig::default()
    };
    let storage = SharedStorage::open(&unique_dir("raft")).unwrap();
    let group = create_raft(1, 1, 1, &snap_root, &raft_config, &storage)
        .await
        .unwrap();
    start_bootstrap(
        &group,
        1,
        &BTreeMap::from([(1, PeerNode::default())]),
        Instant::now() + Duration::from_secs(30),
    )
    .await
    .unwrap();
    let mut last_acknowledged = None;
    for revision in 1..=1505 {
        last_acknowledged = Some(
            group
                .raft()
                .client_write(RaftCommand::Advance { revision })
                .await
                .unwrap()
                .log_id,
        );
    }
    group
        .raft()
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
        let metrics = group.raft().metrics();
        let metrics = metrics.borrow();
        (metrics.snapshot.unwrap(), metrics.purged.unwrap())
    };
    assert!(purged.index < snapshot.index);
    let mut log_reader = storage.log_store(1);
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
    group.raft().shutdown().await.unwrap();
}
