use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use tokio::sync::{mpsc, watch};
use tokio::time::Instant;

use super::{RegionHeartbeatScheduler, RegionHeartbeatWorker, RegionRetry, StoreHeartbeatWorker};
use crate::command::{Peer, RegionEpoch, Store};
use crate::scheduler::test_support::SchedulerHarness;
use crate::scheduler::{
    Client, ClientRunError, HeartbeatState, RegionHeartbeat, RegionHeartbeatEvent, StoreHeartbeat,
};

const CLUSTER: u64 = 61;
const STORE: u64 = 10;
const REGION: u64 = 7;
const PEER: u64 = 8;

fn store(store_id: u64) -> Store {
    Store {
        store_id,
        client_address: format!("127.0.0.1:{}", 10_000 + store_id),
        peer_address: format!("127.0.0.1:{}", 20_000 + store_id),
    }
}

fn heartbeat(region_id: u64, leader_id: u64, store_id: u64) -> RegionHeartbeat {
    RegionHeartbeat {
        region_id,
        store_id,
        start_key: Bytes::from_static(b"/registry/"),
        end_key: Bytes::from_static(b"/registry0"),
        peer_id: leader_id,
        epoch: RegionEpoch::default(),
        peers: vec![Peer {
            peer_id: leader_id,
            store_id,
        }],
        leader_id: Some(leader_id),
        leader_store_id: Some(store_id),
        leader_term: 4,
        watermark: 0,
    }
}

fn active(regions: BTreeMap<u64, RegionHeartbeat>) -> HeartbeatState {
    HeartbeatState::Active {
        store: StoreHeartbeat {
            store_id: STORE,
            replica_count: regions.len() as u32,
        },
        regions,
    }
}

async fn bootstrapped_region(client: &mut Client) -> (Store, u64, u64, RegionHeartbeat) {
    let store = store(client.alloc_id(1).await.unwrap().first_id);
    let region_id = client.alloc_id(1).await.unwrap().first_id;
    let peer_id = client.alloc_id(1).await.unwrap().first_id;
    client.put_store(&store).await.unwrap();
    let region = crate::command::Region {
        region_id,
        range: crate::command::Interval {
            start_key: Bytes::from_static(b"/registry/"),
            end_key: Bytes::from_static(b"/registry0"),
        },
        epoch: RegionEpoch::default(),
        peers: vec![Peer {
            peer_id,
            store_id: store.store_id,
        }],
    };
    client
        .bootstrap(&crate::scheduler::BootstrapInput {
            store_id: store.store_id,
            region,
        })
        .await
        .unwrap();
    let heartbeat = heartbeat(region_id, peer_id, store.store_id);
    (store, region_id, peer_id, heartbeat)
}

#[tokio::test]
async fn test_region_session_correlates_fifo_and_clears_failures() {
    let mut harness = SchedulerHarness::reserve(CLUSTER).await;
    harness.serve().await;
    let mut client = Client::connect(harness.endpoint()).await.unwrap();
    let (_, _, _, valid) = bootstrapped_region(&mut client).await;
    let mut session = client.open_region_heartbeat().await;

    let mut unknown_a = heartbeat(101, 1, 1);
    unknown_a.region_id = 101;
    let mut unknown_b = heartbeat(102, 1, 1);
    unknown_b.region_id = 102;
    assert!(session.try_send(unknown_a));
    assert!(session.try_send(unknown_b));
    assert!(matches!(
        session.next_event().await,
        RegionHeartbeatEvent::Retry { region_id: 101 }
    ));
    assert!(matches!(
        session.next_event().await,
        RegionHeartbeatEvent::Retry { region_id: 102 }
    ));

    let stale = RegionHeartbeat {
        epoch: RegionEpoch {
            version: 2,
            conf_ver: 2,
        },
        ..valid.clone()
    };
    let accepted = valid.clone();
    for _ in 0..2 {
        assert!(session.try_send(stale.clone()));
        assert!(matches!(
            session.next_event().await,
            RegionHeartbeatEvent::Retry { .. }
        ));
    }
    assert!(session.try_send(accepted.clone()));
    assert!(matches!(
        session.next_event().await,
        RegionHeartbeatEvent::Accepted { .. }
    ));
    for _ in 0..4 {
        assert!(session.try_send(stale.clone()));
        assert!(matches!(
            session.next_event().await,
            RegionHeartbeatEvent::Retry { .. }
        ));
    }
    assert!(session.try_send(accepted));
    assert!(matches!(
        session.next_event().await,
        RegionHeartbeatEvent::Accepted { .. }
    ));
    harness.stop().await;
}

#[tokio::test]
async fn test_region_session_idle_does_not_apply_request_deadline() {
    let mut harness = SchedulerHarness::reserve(CLUSTER).await;
    harness.serve().await;
    let client = Client::connect(harness.endpoint()).await.unwrap();
    let mut session = client.open_region_heartbeat().await;
    let mut idle = Box::pin(session.next_event());
    assert!(
        tokio::time::timeout(Duration::from_millis(50), &mut idle)
            .await
            .is_err()
    );
    drop(idle);
    harness.stop().await;
}

#[tokio::test]
#[should_panic(expected = "scheduler request deadline exceeded")]
async fn test_region_session_inflight_deadline_is_absolute() {
    let mut harness = SchedulerHarness::reserve(CLUSTER).await;
    harness.serve().await;
    let client = Client::connect(harness.endpoint()).await.unwrap();
    let mut session = client.open_region_heartbeat().await;
    assert!(session.try_send(heartbeat(701, 1, 1)));
    session
        .pending
        .front_mut()
        .expect("try_send records a pending request")
        .deadline = Instant::now() - Duration::from_secs(1);
    let _ = session.next_event().await;
}

#[tokio::test]
async fn test_region_session_reaches_fatal_after_five_rejections() {
    let mut harness = SchedulerHarness::reserve(CLUSTER).await;
    harness.serve().await;
    let client = Client::connect(harness.endpoint()).await.unwrap();
    let mut session = client.open_region_heartbeat().await;
    let unknown = heartbeat(301, 1, 1);
    for attempt in 1..=5 {
        assert!(session.try_send(unknown.clone()));
        match session.next_event().await {
            RegionHeartbeatEvent::Retry { .. } => assert!(attempt < 5),
            RegionHeartbeatEvent::Failed { region_id, source } => {
                assert_eq!(region_id, 301);
                assert!(source.to_string().contains("region"));
                assert_eq!(attempt, 5);
            }
            RegionHeartbeatEvent::Accepted { .. } => panic!("unknown region must be rejected"),
        }
    }
    harness.stop().await;
}

#[tokio::test]
async fn test_store_heartbeat_reregisters_after_not_found() {
    let mut harness = SchedulerHarness::reserve(CLUSTER).await;
    harness.serve().await;
    let mut client = Client::connect(harness.endpoint()).await.unwrap();
    let store = store(client.alloc_id(1).await.unwrap().first_id);
    let input = StoreHeartbeat {
        store_id: store.store_id,
        replica_count: 0,
    };
    client.store_heartbeat(&store, &input).await.unwrap();
    assert_eq!(client.get_store(store.store_id).await.unwrap(), store);
    harness.stop().await;
}

#[tokio::test]
async fn test_store_worker_registers_pending_state_and_stops() {
    let mut harness = SchedulerHarness::reserve(CLUSTER).await;
    harness.serve().await;
    let mut client = Client::connect(harness.endpoint()).await.unwrap();
    let store = store(client.alloc_id(1).await.unwrap().first_id);
    let (observations, observation_rx) = watch::channel(Arc::new(HeartbeatState::Pending));
    let (stop, stop_rx) = watch::channel(false);
    let worker = tokio::spawn(
        StoreHeartbeatWorker::new(client.clone(), store.clone(), observation_rx, stop_rx).run(),
    );
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let mut query = client.clone();
            if query.get_store(store.store_id).await.is_ok() {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("pending store must register");
    observations.send_replace(Arc::new(active(BTreeMap::new())));
    stop.send_replace(true);
    worker.await.unwrap().unwrap();
    harness.stop().await;
}

#[tokio::test]
async fn test_store_worker_reports_closed_observation() {
    let mut harness = SchedulerHarness::reserve(CLUSTER).await;
    harness.serve().await;
    let mut client = Client::connect(harness.endpoint()).await.unwrap();
    let store = store(client.alloc_id(1).await.unwrap().first_id);
    let (observations, observation_rx) = watch::channel(Arc::new(HeartbeatState::Pending));
    drop(observations);
    let (_stop, stop_rx) = watch::channel(false);
    let result = StoreHeartbeatWorker::new(client, store, observation_rx, stop_rx)
        .run()
        .await;
    assert!(matches!(result, Err(ClientRunError::HeartbeatStateClosed)));
    harness.stop().await;
}

#[tokio::test]
async fn test_region_producer_retries_with_latest_state() {
    let (observations, observation_rx) = watch::channel(Arc::new(active(BTreeMap::from([(
        REGION,
        heartbeat(REGION, PEER, STORE),
    )]))));
    let (tasks, mut task_rx) = mpsc::channel(8);
    let (retry_tx, retry_rx) = mpsc::channel(8);
    let (stop, stop_rx) = watch::channel(false);
    let producer =
        tokio::spawn(RegionHeartbeatScheduler::new(observation_rx, tasks, retry_rx, stop_rx).run());

    let first = tokio::time::timeout(Duration::from_secs(1), task_rx.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(first.region_id, REGION);
    retry_tx
        .send(RegionRetry {
            region_id: REGION,
            due: Instant::now(),
        })
        .await
        .unwrap();
    let second = tokio::time::timeout(Duration::from_secs(1), task_rx.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(second.region_id, REGION);

    observations.send_replace(Arc::new(active(BTreeMap::new())));
    retry_tx
        .send(RegionRetry {
            region_id: REGION,
            due: Instant::now(),
        })
        .await
        .unwrap();
    assert!(
        tokio::time::timeout(Duration::from_millis(100), task_rx.recv())
            .await
            .is_err()
    );

    stop.send_replace(true);
    producer.await.unwrap().unwrap();
}

#[tokio::test]
async fn test_region_worker_fails_after_five_rejections() {
    let mut harness = SchedulerHarness::reserve(CLUSTER).await;
    harness.serve().await;
    let client = Client::connect(harness.endpoint()).await.unwrap();
    let (tasks, task_rx) = mpsc::channel(8);
    let (retry_tx, _retry_rx) = mpsc::channel(8);
    let (stop, stop_rx) = watch::channel(false);
    let worker = tokio::spawn(RegionHeartbeatWorker::new(client, task_rx, retry_tx, stop_rx).run());
    let unknown = heartbeat(401, 1, 1);
    for _ in 0..5 {
        tasks.send(unknown.clone()).await.unwrap();
    }
    let error = tokio::time::timeout(Duration::from_secs(5), worker)
        .await
        .expect("region worker must terminate")
        .unwrap()
        .unwrap_err();
    let ClientRunError::RegionHeartbeat {
        region_id,
        consecutive_failures,
        ..
    } = error
    else {
        panic!("expected region heartbeat failure, got {error:?}");
    };
    assert_eq!(region_id, 401);
    assert_eq!(consecutive_failures, 5);
    stop.send_replace(true);
    harness.stop().await;
}
