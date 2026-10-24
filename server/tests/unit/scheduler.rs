use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::time::Duration;

use bytes::Bytes;
use kubemeta_proto::kubemeta as native;
use tokio::net::TcpListener;
use tonic::Status;

use super::test_support::SchedulerHarness;
use super::{Client, ClientPolicy, Error};
use crate::command::{
    BootstrapInput, ControlDecodeError, Peer, PeerProgress, RegionEpoch, RegionHeartbeat, Store,
};

const CLUSTER: u64 = 41;
const STORE: u64 = 6;
const REGION: u64 = 7;
const PEER: u64 = 8;
fn rpc_deadline() -> tokio::time::Instant {
    tokio::time::Instant::now() + Duration::from_secs(10)
}

fn invalid_request() -> native::Error {
    native::Error {
        message: String::from("invalid request"),
        kind: Some(native::error::Kind::InvalidRequest(
            native::InvalidRequest { cause: None },
        )),
    }
}

fn already_bootstrapped() -> native::Error {
    native::Error {
        message: String::from("bootstrap already recorded"),
        kind: Some(native::error::Kind::AlreadyBootstrapped(
            native::AlreadyBootstrapped {
                store_id: STORE,
                region_id: REGION,
                peer_id: PEER,
            },
        )),
    }
}
fn remote_rejection(error: native::Error) -> Error {
    Error::Decode(
        crate::command::decode_bootstrap(
            native::BootstrapResponse {
                header: Some(native::ResponseHeader {
                    cluster_id: CLUSTER,
                    error: Some(error),
                }),
            },
            CLUSTER,
        )
        .unwrap_err(),
    )
}

fn region_input(leader_id: Option<u64>) -> RegionHeartbeat {
    RegionHeartbeat {
        region_id: REGION,
        store_id: STORE,
        start_key: Bytes::from_static(b"/registry/"),
        end_key: Bytes::from_static(b"/registry0"),
        peer_id: PEER,
        epoch: RegionEpoch {
            version: 1,
            conf_ver: 1,
        },
        peers: vec![Peer {
            peer_id: PEER,
            store_id: STORE,
        }],
        leader_id,
        leader_store_id: leader_id.map(|_| STORE),
        leader_term: 3,
        watermark: 17,
        leader_last_log_index: Some(42),
        progress: Vec::new(),
    }
}

#[tokio::test]
async fn test_client_connect_retries_until_scheduler_listens() {
    let mut scheduler = SchedulerHarness::reserve(CLUSTER).await;
    scheduler.serve_after(Duration::from_millis(150));
    let deadline = rpc_deadline();
    let started = tokio::time::Instant::now();
    let client = Client::connect(&scheduler.endpoint(), deadline)
        .await
        .unwrap();
    let elapsed = started.elapsed();
    assert_eq!(client.cluster_id(), CLUSTER);
    assert!(elapsed >= Duration::from_millis(150));
    assert!(elapsed < Duration::from_secs(5));
    scheduler.stop().await;
}

#[tokio::test]
async fn test_connect_discovery_gives_up_when_the_deadline_is_exhausted() {
    let scheduler = SchedulerHarness::reserve(CLUSTER).await;
    let policy = ClientPolicy {
        total_budget: Duration::from_millis(300),
        rpc_deadline: Duration::from_millis(100),
        retry_backoff: Duration::from_millis(20),
    };
    let started = tokio::time::Instant::now();
    let error = match Client::connect_with(&scheduler.endpoint(), policy).await {
        Ok(_) => panic!("discovery must fail while the scheduler is not serving"),
        Err(error) => error,
    };
    let elapsed = started.elapsed();
    assert!(error.is_retryable());
    assert!(elapsed >= policy.total_budget - policy.retry_backoff);
    assert!(elapsed < Duration::from_secs(2));
}

#[tokio::test]
async fn test_response_timeout_is_reported_as_deadline_exceeded() {
    let silent = TcpListener::bind(SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0))
        .await
        .expect("silent listener must bind");
    let address = silent.local_addr().expect("silent listener address");
    let policy = ClientPolicy {
        total_budget: Duration::from_millis(60),
        rpc_deadline: Duration::from_millis(50),
        retry_backoff: Duration::from_millis(20),
    };
    let error = match Client::connect_with(&format!("{address}"), policy).await {
        Ok(_) => panic!("a silent endpoint must not answer discovery"),
        Err(error) => error,
    };
    assert!(matches!(error, Error::DeadlineExceeded));
}

#[tokio::test]
async fn test_retry_classification() {
    assert!(Error::DeadlineExceeded.is_retryable());
    assert!(Error::Transport(Status::unavailable("scheduler down")).is_retryable());
    assert!(Error::Transport(Status::unknown("connection refused")).is_retryable());
    assert!(!Error::Transport(Status::invalid_argument("bad request")).is_retryable());
    assert!(!remote_rejection(invalid_request()).is_retryable());
    assert!(!Error::Decode(ControlDecodeError::Protocol("invalid response")).is_retryable());

    let endpoint = match Client::connect("127.0.0.1:2379 x", rpc_deadline()).await {
        Ok(_) => panic!("an invalid endpoint must not build a client"),
        Err(error) => error,
    };
    assert!(matches!(endpoint, Error::Endpoint(_)));
    assert!(!endpoint.is_retryable());
}

#[test]
fn test_already_bootstrapped_is_recognized() {
    assert!(remote_rejection(already_bootstrapped()).is_already_bootstrapped());
    assert!(!remote_rejection(invalid_request()).is_already_bootstrapped());
    assert!(!Error::DeadlineExceeded.is_already_bootstrapped());
}

#[tokio::test]
async fn test_region_heartbeat_stream_rejects_a_foreign_region_input() {
    let mut scheduler = SchedulerHarness::reserve(CLUSTER).await;
    scheduler.serve().await;
    let mut client = Client::connect(&scheduler.endpoint(), rpc_deadline())
        .await
        .unwrap();
    let mut stream = client.region_heartbeat(REGION).await.unwrap();
    let foreign = RegionHeartbeat {
        region_id: REGION + 1,
        ..region_input(Some(PEER))
    };
    assert!(matches!(
        stream.exchange(&foreign).await,
        Err(Error::Decode(ControlDecodeError::Protocol(_)))
    ));
    scheduler.stop().await;
}

#[tokio::test]
async fn test_region_heartbeat_full_state_is_accepted_and_recorded() {
    let mut scheduler = SchedulerHarness::reserve(CLUSTER).await;
    scheduler.serve().await;
    let deadline = rpc_deadline();
    let mut client = Client::connect(&scheduler.endpoint(), deadline)
        .await
        .unwrap();

    let mut stores = Vec::new();
    for index in 0..3u64 {
        let store_id = client.alloc_id(1, deadline).await.unwrap().first_id;
        let store = Store {
            store_id,
            client_address: format!("127.0.0.1:254{index}0"),
            peer_address: format!("127.0.0.1:255{index}0"),
        };
        client.put_store(&store, deadline).await.unwrap();
        stores.push(store_id);
    }
    let region_id = client.alloc_id(4, deadline).await.unwrap().first_id;
    let peers: Vec<Peer> = stores
        .iter()
        .enumerate()
        .map(|(offset, store_id)| Peer {
            peer_id: region_id + 1 + offset as u64,
            store_id: *store_id,
        })
        .collect();
    client
        .bootstrap(
            &BootstrapInput {
                store_id: stores[0],
                region_id,
                peers: peers.clone(),
                start_key: Bytes::from_static(b"/registry/"),
                end_key: Bytes::from_static(b"/registry0"),
                epoch: RegionEpoch {
                    version: 1,
                    conf_ver: 1,
                },
            },
            deadline,
        )
        .await
        .unwrap();

    let mut stream = client.region_heartbeat(region_id).await.unwrap();
    let leader = peers[1];
    stream
        .exchange(&RegionHeartbeat {
            region_id,
            store_id: leader.store_id,
            start_key: Bytes::from_static(b"/registry/"),
            end_key: Bytes::from_static(b"/registry0"),
            peer_id: leader.peer_id,
            epoch: RegionEpoch {
                version: 1,
                conf_ver: 1,
            },
            peers: peers.clone(),
            leader_id: Some(leader.peer_id),
            leader_store_id: Some(leader.store_id),
            leader_term: 4,
            watermark: 29,
            leader_last_log_index: Some(35),
            progress: vec![
                PeerProgress {
                    peer_id: peers[0].peer_id,
                    matched_index: Some(33),
                },
                PeerProgress {
                    peer_id: peers[2].peer_id,
                    matched_index: None,
                },
            ],
        })
        .await
        .unwrap();
    let route = client
        .get_region(Bytes::from_static(b"/registry/pods"), deadline)
        .await
        .unwrap();
    assert_eq!(route.leader, Some(leader));
    assert_eq!(route.leader_term, Some(4));
    scheduler.stop().await;
}

#[tokio::test]
async fn test_bootstrap_multi_peer_roundtrip() {
    let mut scheduler = SchedulerHarness::reserve(CLUSTER).await;
    scheduler.serve().await;
    let deadline = rpc_deadline();
    let mut client = Client::connect(&scheduler.endpoint(), deadline)
        .await
        .unwrap();

    let mut stores = Vec::new();
    for index in 0..3u64 {
        let store_id = client.alloc_id(1, deadline).await.unwrap().first_id;
        let store = Store {
            store_id,
            client_address: format!("127.0.0.1:250{index}0"),
            peer_address: format!("127.0.0.1:251{index}0"),
        };
        client.put_store(&store, deadline).await.unwrap();
        stores.push(store_id);
    }
    let mut registered = client.get_all_stores(deadline).await.unwrap();
    registered.sort_by_key(|store| store.store_id);
    let mut expected_store_ids = stores.clone();
    expected_store_ids.sort_unstable();
    assert_eq!(
        registered
            .iter()
            .map(|store| store.store_id)
            .collect::<Vec<_>>(),
        expected_store_ids
    );

    let ids = client.alloc_id(4, deadline).await.unwrap();
    let region_id = ids.first_id;
    let peers: Vec<Peer> = stores
        .iter()
        .enumerate()
        .map(|(offset, store_id)| Peer {
            peer_id: region_id + 1 + offset as u64,
            store_id: *store_id,
        })
        .collect();
    let mut shuffled = peers.clone();
    shuffled.reverse();
    client
        .bootstrap(
            &BootstrapInput {
                store_id: stores[0],
                region_id,
                peers: shuffled,
                start_key: Bytes::from_static(b"/registry/"),
                end_key: Bytes::from_static(b"/registry0"),
                epoch: RegionEpoch {
                    version: 1,
                    conf_ver: 1,
                },
            },
            deadline,
        )
        .await
        .unwrap();

    let route = client
        .get_region(Bytes::from_static(b"/registry/pods"), deadline)
        .await
        .unwrap();
    assert_eq!(route.region.region_id, region_id);
    assert_eq!(
        route.region.range.start_key,
        Bytes::from_static(b"/registry/")
    );
    assert_eq!(
        route.region.range.end_key,
        Bytes::from_static(b"/registry0")
    );
    assert_eq!(
        route.region.epoch,
        RegionEpoch {
            version: 1,
            conf_ver: 1,
        }
    );
    assert_eq!(route.region.peers, peers);
    assert_eq!(route.leader, None);
    assert_eq!(route.leader_term, None);
    assert_eq!(
        client.get_region_by_id(region_id, deadline).await.unwrap(),
        route
    );
    scheduler.stop().await;
}

#[tokio::test]
async fn test_get_stores_return_registered_addresses() {
    let mut scheduler = SchedulerHarness::reserve(CLUSTER).await;
    scheduler.serve().await;
    let deadline = rpc_deadline();
    let mut client = Client::connect(&scheduler.endpoint(), deadline)
        .await
        .unwrap();
    let mut expected = Vec::new();
    for index in 0..2u64 {
        let store_id = client.alloc_id(1, deadline).await.unwrap().first_id;
        let store = Store {
            store_id,
            client_address: format!("127.0.0.1:252{index}0"),
            peer_address: format!("127.0.0.1:253{index}0"),
        };
        client.put_store(&store, deadline).await.unwrap();
        expected.push(store);
    }
    let mut records = client.get_all_stores(deadline).await.unwrap();
    records.sort_by_key(|record| record.store_id);
    assert_eq!(records, expected);
    scheduler.stop().await;
}

#[tokio::test]
async fn test_get_region_without_bootstrap_record_is_region_not_found() {
    let mut scheduler = SchedulerHarness::reserve(CLUSTER).await;
    scheduler.serve().await;
    let deadline = rpc_deadline();
    let mut client = Client::connect(&scheduler.endpoint(), deadline)
        .await
        .unwrap();
    let error = client
        .get_region(Bytes::from_static(b"/registry/"), deadline)
        .await
        .unwrap_err();
    assert!(error.is_region_not_found());
    scheduler.stop().await;
}
