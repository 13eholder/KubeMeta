use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use tokio::sync::watch;
use tokio::time::Instant;

use super::{
    IdentityOutcome, RetryOutcome, observation_identity, readiness_for, wait_for_identity,
    wait_for_retry,
};
use crate::command::{
    HeartbeatState, ObservationIdentity, Peer, PeerProgress, RegionEpoch, RegionHeartbeat,
    RegionObservation, StoreHeartbeat,
};
use crate::scheduler::test_support::SchedulerHarness;
use crate::scheduler::{Client, ClientRunError, ControlPlaneReadiness, Error, HeartbeatConfig};

fn observation(
    region_id: u64,
    peer_id: u64,
    leader_id: Option<u64>,
    generation: u64,
    watermark: i64,
) -> RegionObservation {
    RegionObservation {
        generation,
        heartbeat: RegionHeartbeat {
            region_id,
            store_id: 10,
            start_key: Bytes::from_static(b"/registry/"),
            end_key: Bytes::from_static(b"/registry0"),
            peer_id,
            epoch: RegionEpoch::default(),
            peers: vec![Peer {
                peer_id,
                store_id: 10,
            }],
            leader_id,
            leader_store_id: leader_id.map(|_| 10),
            leader_term: 4,
            watermark,
            leader_last_log_index: Some(watermark as u64),
            progress: Vec::<PeerProgress>::new(),
        },
    }
}

fn active(regions: BTreeMap<u64, RegionObservation>) -> HeartbeatState {
    HeartbeatState::Active {
        store: StoreHeartbeat {
            store_id: 10,
            capacity_bytes: 100,
            available_bytes: 40,
            replica_count: regions.len() as u32,
        },
        regions,
    }
}

#[test]
fn test_heartbeat_pending_active() {
    assert_eq!(
        readiness_for(&HeartbeatState::Pending, &BTreeMap::new()),
        ControlPlaneReadiness::Pending
    );

    let state = active(BTreeMap::from([(7, observation(7, 1, None, 1, 0))]));
    assert_eq!(
        readiness_for(&state, &BTreeMap::new()),
        ControlPlaneReadiness::Ready {
            observations: vec![ObservationIdentity {
                region_id: 7,
                local_peer_id: 1,
                generation: 1,
            }],
        }
    );
}

#[test]
fn test_heartbeat_full_snapshot() {
    let state = active(BTreeMap::from([
        (7, observation(7, 1, None, 1, 3)),
        (9, observation(9, 2, None, 1, 5)),
    ]));
    assert_eq!(
        readiness_for(&state, &BTreeMap::new()),
        ControlPlaneReadiness::Ready {
            observations: vec![
                ObservationIdentity {
                    region_id: 7,
                    local_peer_id: 1,
                    generation: 1,
                },
                ObservationIdentity {
                    region_id: 9,
                    local_peer_id: 2,
                    generation: 1,
                },
            ],
        }
    );
}

#[test]
fn test_heartbeat_old_ack() {
    let current = observation(7, 1, Some(1), 2, 9);
    let old = ObservationIdentity {
        region_id: 7,
        local_peer_id: 1,
        generation: 1,
    };
    let current_state = active(BTreeMap::from([(7, current)]));
    assert_eq!(
        readiness_for(&current_state, &BTreeMap::from([(7, old)])),
        ControlPlaneReadiness::Pending
    );
}

#[test]
fn test_heartbeat_readiness_identity() {
    let current = observation(7, 3, Some(3), 8, 0);
    let identity = observation_identity(7, &current);
    let state = active(BTreeMap::from([(7, current)]));
    assert_eq!(
        readiness_for(&state, &BTreeMap::from([(7, identity)])),
        ControlPlaneReadiness::Ready {
            observations: vec![identity],
        }
    );
}

#[tokio::test]
async fn test_heartbeat_progress_keeps_deadline() {
    let original = observation(7, 1, Some(1), 2, 1);
    let identity = observation_identity(7, &original);
    let (sender, mut receiver) = watch::channel(Arc::new(active(BTreeMap::from([(7, original)]))));
    let (_stop_sender, mut stop_receiver) = watch::channel(false);
    let deadline = Instant::now() + Duration::from_millis(100);
    let update_sender = sender.clone();
    let update = tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(50)).await;
        update_sender.send_replace(Arc::new(active(BTreeMap::from([(
            7,
            observation(7, 1, Some(1), 2, 2),
        )]))));
    });
    let result = tokio::time::timeout_at(
        deadline + Duration::from_millis(30),
        wait_for_identity(
            std::future::pending::<Result<(), Error>>(),
            &mut receiver,
            &mut stop_receiver,
            identity,
            deadline,
        ),
    )
    .await
    .expect("progress updates must not extend the original deadline")
    .expect("observation and stop channels remain open");
    assert!(matches!(
        result,
        IdentityOutcome::Complete(Err(Error::DeadlineExceeded))
    ));
    update.await.unwrap();
}

#[tokio::test(flavor = "current_thread")]
async fn test_heartbeat_progress_does_not_end_retry_backoff() {
    let original = observation(7, 1, Some(1), 2, 0);
    let identity = observation_identity(7, &original);
    let (sender, mut observations) =
        watch::channel(Arc::new(active(BTreeMap::from([(7, original)]))));
    let (_stop_sender, mut stop) = watch::channel(false);
    let deadline = Instant::now() + Duration::from_millis(250);
    let mut retry = Box::pin(wait_for_retry(
        &mut observations,
        &mut stop,
        identity,
        deadline,
    ));

    for watermark in 1..=4 {
        tokio::time::sleep(Duration::from_millis(40)).await;
        sender.send_replace(Arc::new(active(BTreeMap::from([(
            7,
            observation(7, 1, Some(1), 2, watermark),
        )]))));
        tokio::select! {
            biased;
            result = &mut retry => panic!("ordinary progress ended retry backoff early: {result:?}"),
            _ = tokio::task::yield_now() => {}
        }
    }

    let result = tokio::time::timeout_at(deadline + Duration::from_millis(80), &mut retry)
        .await
        .expect("ordinary progress must not extend the original retry deadline")
        .expect("observation and stop channels remain open");
    assert_eq!(result, RetryOutcome::Due);
}

#[tokio::test]
async fn test_heartbeat_retry_detects_identity_change_before_wait() {
    let original = observation(7, 1, Some(1), 2, 0);
    let identity = observation_identity(7, &original);
    let (sender, mut observations) =
        watch::channel(Arc::new(active(BTreeMap::from([(7, original)]))));
    sender.send_replace(Arc::new(active(BTreeMap::from([(
        7,
        observation(7, 1, Some(1), 3, 0),
    )]))));
    observations.borrow_and_update();
    let (_stop_sender, mut stop) = watch::channel(false);

    let result = tokio::time::timeout(
        Duration::from_millis(20),
        wait_for_retry(
            &mut observations,
            &mut stop,
            identity,
            Instant::now() + Duration::from_secs(60),
        ),
    )
    .await
    .expect("an already observed identity change must not await retry deadline")
    .expect("observation and stop channels remain open");
    assert_eq!(result, RetryOutcome::IdentityChanged);
}

#[tokio::test]
async fn test_heartbeat_input_close_is_typed() {
    let mut scheduler = SchedulerHarness::reserve(41).await;
    scheduler.serve().await;
    let client = Client::connect(
        &scheduler.endpoint(),
        Instant::now() + Duration::from_secs(5),
    )
    .await
    .unwrap();
    let (state_tx, state_rx) = watch::channel(Arc::new(HeartbeatState::Pending));
    drop(state_tx);
    let (_stop, stop_rx) = watch::channel(false);

    let result = super::run_store(
        client,
        crate::node::test_support::store(1, String::from("127.0.0.1:2381")),
        state_rx,
        HeartbeatConfig::new(Duration::from_secs(1), Duration::from_secs(1)),
        stop_rx,
    )
    .await;
    assert!(matches!(result, Err(ClientRunError::HeartbeatStateClosed)));
    scheduler.stop().await;
}

#[tokio::test]
async fn test_pending_registers_current_store_before_active() {
    let mut scheduler = SchedulerHarness::reserve(41).await;
    scheduler.serve().await;
    let deadline = Instant::now() + Duration::from_secs(5);
    let mut client = Client::connect(&scheduler.endpoint(), deadline)
        .await
        .unwrap();
    let store_id = client.alloc_id(1, deadline).await.unwrap().first_id;
    assert!(
        client
            .get_store(store_id, deadline)
            .await
            .unwrap_err()
            .is_store_not_found()
    );
    let client_socket = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let peer_socket = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let store = crate::command::Store {
        store_id,
        client_address: client_socket.local_addr().unwrap().to_string(),
        peer_address: peer_socket.local_addr().unwrap().to_string(),
    };
    let (observations, state_rx) = watch::channel(Arc::new(HeartbeatState::Pending));
    let (stop, stop_rx) = watch::channel(false);
    let mut query = client.clone();
    let task = tokio::spawn(super::run_store(
        client,
        store.clone(),
        state_rx,
        HeartbeatConfig::new(Duration::from_millis(20), Duration::from_millis(20)),
        stop_rx,
    ));
    loop {
        match query.get_store(store_id, deadline).await {
            Ok(current) => {
                assert_eq!(current, store);
                break;
            }
            Err(error) if error.is_store_not_found() && Instant::now() < deadline => {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            Err(error) => panic!("Pending registration did not become discoverable: {error:?}"),
        }
    }
    assert!(matches!(
        observations.borrow().as_ref(),
        HeartbeatState::Pending
    ));
    stop.send_replace(true);
    task.await.unwrap().unwrap();
    scheduler.stop().await;
}
