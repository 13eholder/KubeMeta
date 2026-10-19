use std::future::Future;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::num::NonZeroU32;
use std::pin::Pin;
use std::task::{Context, Poll, Waker};
use std::time::Duration;

use bytes::Bytes;
use kubemeta_proto::kubemeta as native;
use scheduler::CanonicalAddress;
use tokio::net::TcpListener;
use tonic::Status;

use super::test_support::SchedulerHarness;
use super::tso::{validate_tso_allocation, validate_tso_peek};
use super::{
    BootstrapInput, Client, ClientPolicy, Epoch, Error, PeerInput, PeerProgressInput,
    RegionHeartbeatInput, StoreRecord, TsoRange, discovery_cluster, envelope,
    validate_region_heartbeat, validate_store_heartbeat,
};

const CLUSTER: u64 = 41;
const STORE: u64 = 6;
const REGION: u64 = 7;
const PEER: u64 = 8;

fn header(cluster_id: u64, error: Option<native::Error>) -> Option<native::ResponseHeader> {
    Some(native::ResponseHeader { cluster_id, error })
}

fn poll_once<F: Future>(future: Pin<&mut F>) -> Poll<F::Output> {
    let mut context = Context::from_waker(Waker::noop());
    future.poll(&mut context)
}

fn tso_response(first_revision: i64, count: u32, current_revision: i64) -> native::TsoResponse {
    native::TsoResponse {
        header: header(CLUSTER, None),
        first_revision,
        count,
        current_revision,
    }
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

fn region_input(leader_id: Option<u64>) -> RegionHeartbeatInput {
    RegionHeartbeatInput {
        region_id: REGION,
        store_id: STORE,
        start_key: Bytes::from_static(b"/registry/"),
        end_key: Bytes::from_static(b"/registry0"),
        peer_id: PEER,
        epoch: Epoch {
            version: 1,
            conf_ver: 1,
        },
        peers: vec![PeerInput {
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

#[test]
fn test_client_policy_matches_spec_budget() {
    let policy = ClientPolicy::default();
    assert_eq!(policy.total_budget, Duration::from_secs(10));
    assert_eq!(policy.rpc_deadline, Duration::from_secs(2));
    assert_eq!(policy.retry_backoff, Duration::from_millis(50));
}

#[tokio::test]
async fn test_get_members_retries_until_scheduler_listens() {
    let mut scheduler = SchedulerHarness::reserve(CLUSTER).await;
    scheduler.serve_after(Duration::from_millis(150));
    let mut client = Client::connect(&scheduler.endpoint()).unwrap();
    let started = tokio::time::Instant::now();
    client.get_members().await.unwrap();
    let elapsed = started.elapsed();
    assert_eq!(client.cluster_id(), CLUSTER);
    assert!(elapsed >= Duration::from_millis(150));
    assert!(elapsed < Duration::from_secs(5));
    scheduler.stop().await;
}

#[tokio::test]
async fn test_get_members_gives_up_when_the_budget_is_exhausted() {
    let scheduler = SchedulerHarness::reserve(CLUSTER).await;
    let policy = ClientPolicy {
        total_budget: Duration::from_millis(300),
        rpc_deadline: Duration::from_millis(100),
        retry_backoff: Duration::from_millis(20),
    };
    let mut client = Client::connect_with(&scheduler.endpoint(), policy).unwrap();
    let started = tokio::time::Instant::now();
    let error = match client.get_members().await {
        Ok(()) => panic!("discovery must fail while the scheduler is not serving"),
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
    let mut client = Client::connect_with(&format!("{address}"), policy).unwrap();
    let error = match client.get_members().await {
        Ok(()) => panic!("a silent endpoint must not answer discovery"),
        Err(error) => error,
    };
    assert!(matches!(error, Error::DeadlineExceeded));
}

#[test]
fn test_retry_classification() {
    assert!(Error::DeadlineExceeded.is_retryable());
    assert!(Error::Transport(Status::unavailable("scheduler down")).is_retryable());
    assert!(Error::Transport(Status::unknown("connection refused")).is_retryable());
    assert!(!Error::Transport(Status::invalid_argument("bad request")).is_retryable());
    assert!(!Error::Business(Box::new(invalid_request())).is_retryable());
    assert!(!Error::Protocol("response header is missing").is_retryable());

    let endpoint = match Client::connect("127.0.0.1:2379 x") {
        Ok(_) => panic!("an invalid endpoint must not build a client"),
        Err(error) => error,
    };
    assert!(matches!(endpoint, Error::Endpoint(_)));
    assert!(!endpoint.is_retryable());
}

#[test]
fn test_already_bootstrapped_is_recognized() {
    assert!(Error::Business(Box::new(already_bootstrapped())).is_already_bootstrapped());
    assert!(!Error::Business(Box::new(invalid_request())).is_already_bootstrapped());
    assert!(!Error::DeadlineExceeded.is_already_bootstrapped());
}

#[test]
fn test_envelope_requires_header_cluster_and_no_business_error() {
    assert!(envelope(header(CLUSTER, None).as_ref(), CLUSTER).is_ok());
    assert!(matches!(
        envelope(None, CLUSTER),
        Err(Error::Protocol("response header is missing"))
    ));
    assert!(matches!(
        envelope(header(CLUSTER + 1, None).as_ref(), CLUSTER),
        Err(Error::Protocol("response cluster id does not match"))
    ));
    assert!(matches!(
        envelope(header(CLUSTER, Some(invalid_request())).as_ref(), CLUSTER),
        Err(Error::Business(_))
    ));
}

#[test]
fn test_discovery_requires_a_non_zero_cluster() {
    assert_eq!(
        discovery_cluster(header(CLUSTER, None).as_ref()).unwrap(),
        CLUSTER
    );
    assert!(matches!(
        discovery_cluster(header(0, None).as_ref()),
        Err(Error::Protocol("discovery reported a zero cluster id"))
    ));
    assert!(matches!(
        discovery_cluster(header(CLUSTER, Some(invalid_request())).as_ref()),
        Err(Error::Business(_))
    ));
}

#[test]
fn test_tso_allocation_response_requires_a_valid_range() {
    let count = NonZeroU32::new(3).expect("test count must be positive");
    let response = tso_response(2, count.get(), 4);
    assert_eq!(
        validate_tso_allocation(&response, CLUSTER, count, 0).unwrap(),
        TsoRange {
            first_revision: 2,
            count,
            current_revision: 4,
        }
    );

    let first_one = tso_response(1, count.get(), 3);
    assert!(matches!(
        validate_tso_allocation(&first_one, CLUSTER, count, 0),
        Err(Error::Protocol(
            "TSO allocation first revision does not exceed the minimum"
        ))
    ));

    let mismatched_count = tso_response(2, 2, 3);
    assert!(matches!(
        validate_tso_allocation(&mismatched_count, CLUSTER, count, 0),
        Err(Error::Protocol(
            "TSO allocation count does not match the request"
        ))
    ));

    let mismatched_current = tso_response(2, count.get(), 5);
    assert!(matches!(
        validate_tso_allocation(&mismatched_current, CLUSTER, count, 0),
        Err(Error::Protocol(
            "TSO allocation current revision does not match the range end"
        ))
    ));

    let overflow = tso_response(i64::MAX, 2, i64::MAX);
    assert!(matches!(
        validate_tso_allocation(&overflow, CLUSTER, NonZeroU32::new(2).unwrap(), 0),
        Err(Error::Protocol("TSO allocation range overflows"))
    ));

    let at_minimum = tso_response(10, 1, 10);
    assert!(matches!(
        validate_tso_allocation(&at_minimum, CLUSTER, NonZeroU32::new(1).unwrap(), 10),
        Err(Error::Protocol(
            "TSO allocation first revision does not exceed the minimum"
        ))
    ));

    let foreign_cluster = native::TsoResponse {
        header: header(CLUSTER + 1, None),
        ..response
    };
    assert!(matches!(
        validate_tso_allocation(&foreign_cluster, CLUSTER, count, 0),
        Err(Error::Protocol("response cluster id does not match"))
    ));
}

#[test]
fn test_tso_peek_response_requires_zero_range_and_current_minimum() {
    let valid = tso_response(0, 0, 3);
    assert_eq!(validate_tso_peek(&valid, CLUSTER, 3).unwrap(), 3);

    let nonzero_first = tso_response(1, 0, 3);
    assert!(matches!(
        validate_tso_peek(&nonzero_first, CLUSTER, 0),
        Err(Error::Protocol(
            "TSO peek response first revision must be zero"
        ))
    ));

    let nonzero_count = tso_response(0, 1, 3);
    assert!(matches!(
        validate_tso_peek(&nonzero_count, CLUSTER, 0),
        Err(Error::Protocol("TSO peek response count must be zero"))
    ));

    let below_minimum = tso_response(0, 0, 2);
    assert!(matches!(
        validate_tso_peek(&below_minimum, CLUSTER, 3),
        Err(Error::Protocol(
            "TSO peek current revision is below the minimum"
        ))
    ));

    let below_initial_revision = tso_response(0, 0, 0);
    assert!(matches!(
        validate_tso_peek(&below_initial_revision, CLUSTER, 0),
        Err(Error::Protocol(
            "TSO peek current revision is below the minimum"
        ))
    ));
}

#[tokio::test(flavor = "current_thread")]
async fn test_tso_cancelled_exchange_discards_stream_before_next_allocate_and_peek() {
    let mut scheduler = SchedulerHarness::reserve(CLUSTER).await;
    scheduler.serve().await;
    let mut client = Client::connect(&scheduler.endpoint()).unwrap();
    client.get_members().await.unwrap();
    let tso = client.tso_client();
    let clone = tso.clone();

    let warmup_count = NonZeroU32::new(2).expect("warmup count must be positive");
    let warmup_deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    let warmup = tso
        .allocate(warmup_count, 0, warmup_deadline)
        .await
        .unwrap();

    let cancelled_count = NonZeroU32::new(5).expect("cancelled count must be positive");
    let cancelled_deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    let mut cancelled_allocate =
        Box::pin(tso.allocate(cancelled_count, warmup.current_revision, cancelled_deadline));
    assert!(matches!(
        poll_once(cancelled_allocate.as_mut()),
        Poll::Pending
    ));
    drop(cancelled_allocate);

    let next_count = NonZeroU32::new(3).expect("next count must be positive");
    let next_deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    let next = clone
        .allocate(next_count, warmup.current_revision, next_deadline)
        .await
        .unwrap();
    assert!(next.first_revision > warmup.current_revision);
    assert_eq!(next.count, next_count);
    assert_eq!(
        next.current_revision,
        next.first_revision + i64::from(next_count.get() - 1)
    );
    assert!(tokio::time::Instant::now() <= next_deadline);

    let peek_deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    assert_eq!(
        clone
            .peek(next.current_revision, peek_deadline)
            .await
            .unwrap(),
        next.current_revision
    );
    assert!(tokio::time::Instant::now() <= peek_deadline);

    let cancelled_peek_deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    let mut cancelled_peek = Box::pin(clone.peek(next.current_revision, cancelled_peek_deadline));
    assert!(matches!(poll_once(cancelled_peek.as_mut()), Poll::Pending));
    drop(cancelled_peek);

    let after_cancel_count = NonZeroU32::new(4).expect("allocation count must be positive");
    let after_cancel_deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    let after_cancel = tso
        .allocate(
            after_cancel_count,
            next.current_revision,
            after_cancel_deadline,
        )
        .await
        .unwrap();
    assert!(after_cancel.first_revision > next.current_revision);
    assert_eq!(after_cancel.count, after_cancel_count);
    assert_eq!(
        after_cancel.current_revision,
        after_cancel.first_revision + i64::from(after_cancel_count.get() - 1)
    );
    assert!(tokio::time::Instant::now() <= after_cancel_deadline);

    let final_peek_deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    assert_eq!(
        tso.peek(after_cancel.current_revision, final_peek_deadline)
            .await
            .unwrap(),
        after_cancel.current_revision
    );
    assert!(tokio::time::Instant::now() <= final_peek_deadline);
    scheduler.stop().await;
}

#[tokio::test]
async fn test_tso_network_retries_obey_the_original_deadline() {
    let mut scheduler = SchedulerHarness::reserve(CLUSTER).await;
    scheduler.serve().await;
    let mut client = Client::connect(&scheduler.endpoint()).unwrap();
    client.get_members().await.unwrap();
    let tso = client.tso_client();
    scheduler.stop().await;

    let started = tokio::time::Instant::now();
    let deadline = started + Duration::from_millis(250);
    let outer_deadline = deadline + Duration::from_millis(100);
    let result = tokio::time::timeout_at(outer_deadline, tso.peek(0, deadline)).await;
    let error = match result {
        Ok(Ok(_)) => panic!("a stopped Scheduler must not answer TSO"),
        Ok(Err(error)) => error,
        Err(_) => panic!("TSO retries must remain within the original deadline"),
    };
    assert!(error.is_retryable());
    assert!(tokio::time::Instant::now() <= outer_deadline);
}

#[test]
fn test_store_heartbeat_ack_requires_up_state_and_representable_time() {
    let acknowledged = native::StoreHeartbeatResponse {
        header: header(CLUSTER, None),
        scheduler_time_unix_ms: 1_700_000_000_000,
        store_state: native::StoreState::Up as i32,
    };
    assert!(validate_store_heartbeat(&acknowledged, CLUSTER).is_ok());

    let unspecified = native::StoreHeartbeatResponse {
        store_state: native::StoreState::Unspecified as i32,
        ..acknowledged.clone()
    };
    assert!(matches!(
        validate_store_heartbeat(&unspecified, CLUSTER),
        Err(Error::Protocol(
            "store heartbeat did not report an up store"
        ))
    ));

    let negative_time = native::StoreHeartbeatResponse {
        scheduler_time_unix_ms: -1,
        ..acknowledged.clone()
    };
    assert!(matches!(
        validate_store_heartbeat(&negative_time, CLUSTER),
        Err(Error::Protocol("store heartbeat time is not representable"))
    ));

    let missing_header = native::StoreHeartbeatResponse {
        header: None,
        ..acknowledged
    };
    assert!(matches!(
        validate_store_heartbeat(&missing_header, CLUSTER),
        Err(Error::Protocol("response header is missing"))
    ));
}

#[test]
fn test_region_heartbeat_ack_requires_matching_region_and_cluster() {
    let acknowledged = native::RegionHeartbeatResponse {
        header: header(CLUSTER, None),
        region_id: REGION,
    };
    assert!(validate_region_heartbeat(&acknowledged, CLUSTER, REGION).is_ok());
    assert!(matches!(
        validate_region_heartbeat(&acknowledged, CLUSTER, REGION + 1),
        Err(Error::Protocol(
            "region heartbeat response region id does not match"
        ))
    ));
    assert!(matches!(
        validate_region_heartbeat(&acknowledged, CLUSTER + 1, REGION),
        Err(Error::Protocol("response cluster id does not match"))
    ));

    let rejected = native::RegionHeartbeatResponse {
        header: header(CLUSTER, Some(invalid_request())),
        region_id: REGION,
    };
    assert!(matches!(
        validate_region_heartbeat(&rejected, CLUSTER, REGION),
        Err(Error::Business(_))
    ));
}

#[tokio::test]
async fn test_region_heartbeat_stream_rejects_a_foreign_region_input() {
    let mut scheduler = SchedulerHarness::reserve(CLUSTER).await;
    scheduler.serve().await;
    let mut client = Client::connect(&scheduler.endpoint()).unwrap();
    client.get_members().await.unwrap();
    let mut stream = client.region_heartbeat(REGION).await.unwrap();
    let foreign = RegionHeartbeatInput {
        region_id: REGION + 1,
        ..region_input(Some(PEER))
    };
    assert!(matches!(
        stream.exchange(&foreign).await,
        Err(Error::Protocol(
            "region heartbeat input does not match the stream region"
        ))
    ));
    scheduler.stop().await;
}

#[tokio::test]
async fn test_region_heartbeat_full_state_is_accepted_and_recorded() {
    let mut scheduler = SchedulerHarness::reserve(CLUSTER).await;
    scheduler.serve().await;
    let mut client = Client::connect(&scheduler.endpoint()).unwrap();
    client.get_members().await.unwrap();

    let mut stores = Vec::new();
    for index in 0..3u64 {
        let store_id = client.alloc_id(1).await.unwrap().first_id;
        let client_address = CanonicalAddress::parse(&format!("127.0.0.1:254{index}0")).unwrap();
        let peer_address = CanonicalAddress::parse(&format!("127.0.0.1:255{index}0")).unwrap();
        client
            .put_store(store_id, &client_address, &peer_address)
            .await
            .unwrap();
        stores.push(store_id);
    }
    let region_id = client.alloc_id(4).await.unwrap().first_id;
    let peers: Vec<PeerInput> = stores
        .iter()
        .enumerate()
        .map(|(offset, store_id)| PeerInput {
            peer_id: region_id + 1 + offset as u64,
            store_id: *store_id,
        })
        .collect();
    client
        .bootstrap(&BootstrapInput {
            store_id: stores[0],
            region_id,
            peers: peers.clone(),
            start_key: Bytes::from_static(b"/registry/"),
            end_key: Bytes::from_static(b"/registry0"),
            epoch: Epoch {
                version: 1,
                conf_ver: 1,
            },
        })
        .await
        .unwrap();

    let mut stream = client.region_heartbeat(region_id).await.unwrap();
    let leader = peers[1];
    stream
        .exchange(&RegionHeartbeatInput {
            region_id,
            store_id: leader.store_id,
            start_key: Bytes::from_static(b"/registry/"),
            end_key: Bytes::from_static(b"/registry0"),
            peer_id: leader.peer_id,
            epoch: Epoch {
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
                PeerProgressInput {
                    peer_id: peers[0].peer_id,
                    matched_index: Some(33),
                },
                PeerProgressInput {
                    peer_id: peers[2].peer_id,
                    matched_index: None,
                },
            ],
        })
        .await
        .unwrap();
    let route = client
        .get_region(Bytes::from_static(b"/registry/pods"))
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
    let mut client = Client::connect(&scheduler.endpoint()).unwrap();
    client.get_members().await.unwrap();
    assert!(!client.is_bootstrapped().await.unwrap());

    let mut stores = Vec::new();
    for index in 0..3u64 {
        let store_id = client.alloc_id(1).await.unwrap().first_id;
        let client_address = CanonicalAddress::parse(&format!("127.0.0.1:250{index}0")).unwrap();
        let peer_address = CanonicalAddress::parse(&format!("127.0.0.1:251{index}0")).unwrap();
        client
            .put_store(store_id, &client_address, &peer_address)
            .await
            .unwrap();
        stores.push(store_id);
    }
    let ids = client.alloc_id(4).await.unwrap();
    let region_id = ids.first_id;
    let peers: Vec<PeerInput> = stores
        .iter()
        .enumerate()
        .map(|(offset, store_id)| PeerInput {
            peer_id: region_id + 1 + offset as u64,
            store_id: *store_id,
        })
        .collect();
    let mut shuffled = peers.clone();
    shuffled.reverse();
    client
        .bootstrap(&BootstrapInput {
            store_id: stores[0],
            region_id,
            peers: shuffled,
            start_key: Bytes::from_static(b"/registry/"),
            end_key: Bytes::from_static(b"/registry0"),
            epoch: Epoch {
                version: 1,
                conf_ver: 1,
            },
        })
        .await
        .unwrap();
    assert!(client.is_bootstrapped().await.unwrap());

    let route = client
        .get_region(Bytes::from_static(b"/registry/pods"))
        .await
        .unwrap();
    assert_eq!(route.region_id, region_id);
    assert_eq!(route.start_key, Bytes::from_static(b"/registry/"));
    assert_eq!(route.end_key, Bytes::from_static(b"/registry0"));
    assert_eq!(
        route.epoch,
        Epoch {
            version: 1,
            conf_ver: 1,
        }
    );
    assert_eq!(route.peers, peers);
    assert_eq!(route.leader, None);
    assert_eq!(route.leader_term, None);
    assert_eq!(client.get_region_by_id(region_id).await.unwrap(), route);
    scheduler.stop().await;
}

#[tokio::test]
async fn test_get_stores_return_registered_addresses() {
    let mut scheduler = SchedulerHarness::reserve(CLUSTER).await;
    scheduler.serve().await;
    let mut client = Client::connect(&scheduler.endpoint()).unwrap();
    client.get_members().await.unwrap();
    let mut expected = Vec::new();
    for index in 0..2u64 {
        let store_id = client.alloc_id(1).await.unwrap().first_id;
        let client_address = CanonicalAddress::parse(&format!("127.0.0.1:252{index}0")).unwrap();
        let peer_address = CanonicalAddress::parse(&format!("127.0.0.1:253{index}0")).unwrap();
        client
            .put_store(store_id, &client_address, &peer_address)
            .await
            .unwrap();
        expected.push(StoreRecord {
            store_id,
            client_address: client_address.to_string(),
            peer_address: peer_address.to_string(),
        });
    }
    let mut records = client.get_all_stores().await.unwrap();
    records.sort_by_key(|record| record.store_id);
    assert_eq!(records, expected);
    assert_eq!(
        client.get_store(expected[1].store_id).await.unwrap(),
        expected[1]
    );
    let unknown = client.alloc_id(1).await.unwrap().first_id;
    assert!(matches!(
        client.get_store(unknown).await,
        Err(Error::Business(_))
    ));
    scheduler.stop().await;
}

#[tokio::test]
async fn test_get_region_without_bootstrap_record_is_region_not_found() {
    let mut scheduler = SchedulerHarness::reserve(CLUSTER).await;
    scheduler.serve().await;
    let mut client = Client::connect(&scheduler.endpoint()).unwrap();
    client.get_members().await.unwrap();
    let error = client
        .get_region(Bytes::from_static(b"/registry/"))
        .await
        .unwrap_err();
    assert!(error.is_region_not_found());
    scheduler.stop().await;
}
