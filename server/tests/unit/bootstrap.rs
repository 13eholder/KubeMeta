use bytes::Bytes;
use kubemeta_proto::kubemeta as native;

use super::test_support::server_config;
use super::{BootstrapError, start};
use crate::scheduler::test_support::{Proxy, SchedulerHarness, TempDir, scheduler_view};
use crate::scheduler::{ControlPlaneOperation, Error as SchedulerError};

const CLUSTER: u64 = 71;
const REGISTRY_START: &[u8] = b"/registry/";
const REGISTRY_END: &[u8] = b"/registry0";

#[tokio::test]
async fn test_start_assembles_scheduler_identity() {
    let mut scheduler = SchedulerHarness::reserve(CLUSTER).await;
    scheduler.serve().await;
    let dir = TempDir::new("bootstrap-identity");
    let config = server_config(
        scheduler.endpoint(),
        "http://127.0.0.1:0",
        "http://127.0.0.1:2381",
        dir.path().join("data"),
        dir.path().join("snap"),
    );
    let server = start(config).await.unwrap();
    let bound_port = server.client_addr().port();
    assert_ne!(bound_port, 0);

    let view = scheduler_view(scheduler.address(), CLUSTER).await;
    assert!(view.bootstrapped);
    assert_eq!(view.stores.len(), 1);
    let store = &view.stores[0];
    assert_eq!(store.client_url, format!("http://127.0.0.1:{bound_port}"));
    assert_eq!(store.peer_url, "http://127.0.0.1:2381");
    assert_eq!(view.routes.len(), 1);
    let route = &view.routes[0];
    let region = route.region.as_ref().expect("route carries the region");
    assert_ne!(region.region_id, 1);
    assert_ne!(region.region_id, store.store_id);
    assert_eq!(
        region.epoch,
        Some(native::RegionEpoch {
            version: 1,
            conf_ver: 1
        })
    );
    let range = region.range.as_ref().expect("region carries its range");
    assert_eq!(range.start_key, Bytes::from_static(REGISTRY_START));
    assert_eq!(range.end_key, Bytes::from_static(REGISTRY_END));
    assert_eq!(region.peers.len(), 1);
    let peer = &region.peers[0];
    assert_eq!(peer.store_id, store.store_id);
    assert_ne!(peer.peer_id, region.region_id);
    assert!(route.leader.is_none());
    scheduler.stop().await;
}

#[tokio::test]
async fn test_start_keeps_independent_advertised_port() {
    let mut scheduler = SchedulerHarness::reserve(CLUSTER).await;
    scheduler.serve().await;
    let dir = TempDir::new("bootstrap-advertise");
    let config = server_config(
        scheduler.endpoint(),
        "http://127.0.0.1:23790",
        "http://127.0.0.1:2381",
        dir.path().join("data"),
        dir.path().join("snap"),
    );
    let server = start(config).await.unwrap();
    assert_ne!(server.client_addr().port(), 23790);

    let view = scheduler_view(scheduler.address(), CLUSTER).await;
    assert_eq!(view.stores.len(), 1);
    assert_eq!(view.stores[0].client_url, "http://127.0.0.1:23790");
    scheduler.stop().await;
}

#[tokio::test]
async fn test_bootstrap_retries_with_the_identical_request() {
    let mut scheduler = SchedulerHarness::reserve(CLUSTER).await;
    scheduler.serve().await;
    let proxy = Proxy::new(&scheduler.endpoint());
    proxy.drop_bootstrap_responses(2);
    let (address, _proxying) = proxy.served().await;
    let dir = TempDir::new("bootstrap-retry");
    let config = server_config(
        format!("http://{address}"),
        "http://127.0.0.1:0",
        "http://127.0.0.1:2381",
        dir.path().join("data"),
        dir.path().join("snap"),
    );
    let server = start(config).await.unwrap();
    assert_ne!(server.client_addr().port(), 0);

    let requests = proxy.bootstrap_requests();
    assert_eq!(requests.len(), 3);
    assert_eq!(requests[0], requests[1]);
    assert_eq!(requests[1], requests[2]);
    assert_eq!(
        proxy.calls(),
        vec![
            "members",
            "alloc",
            "put_store",
            "alloc",
            "bootstrap",
            "bootstrap",
            "bootstrap",
        ]
    );

    let view = scheduler_view(scheduler.address(), CLUSTER).await;
    assert!(view.bootstrapped);
    assert_eq!(view.stores.len(), 1);
    assert_eq!(view.routes.len(), 1);
    let store = &view.stores[0];
    let region = view.routes[0]
        .region
        .as_ref()
        .expect("route carries the region");
    let sent = requests[0]
        .region
        .as_ref()
        .expect("bootstrap carries a region");
    assert_eq!(requests[0].store_id, store.store_id);
    assert_eq!(sent.region_id, region.region_id);
    assert_eq!(sent.peers, region.peers);
    scheduler.stop().await;
}

#[tokio::test]
async fn test_peer_url_port_zero_is_rejected() {
    let dir = TempDir::new("bootstrap-peer-port");
    let config = server_config(
        String::from("http://127.0.0.1:2380"),
        "http://127.0.0.1:0",
        "http://127.0.0.1:0",
        dir.path().join("data"),
        dir.path().join("snap"),
    );
    match start(config).await {
        Ok(_) => panic!("peer url port 0 must be rejected"),
        Err(BootstrapError::Network { field, .. }) => assert_eq!(field, "peer_url"),
        Err(other) => panic!("expected a network config error, got {other}"),
    }
}

#[tokio::test]
async fn test_https_schemes_are_rejected() {
    let cases = [
        (
            "scheduler_endpoint",
            "http://127.0.0.1:0",
            "http://127.0.0.1:2381",
            "https://127.0.0.1:2380",
        ),
        (
            "client_url",
            "https://127.0.0.1:0",
            "http://127.0.0.1:2381",
            "http://127.0.0.1:2380",
        ),
        (
            "peer_url",
            "http://127.0.0.1:0",
            "https://127.0.0.1:2381",
            "http://127.0.0.1:2380",
        ),
    ];
    for (expected, client_url, peer_url, scheduler_endpoint) in cases {
        let dir = TempDir::new("bootstrap-https");
        let config = server_config(
            String::from(scheduler_endpoint),
            client_url,
            peer_url,
            dir.path().join("data"),
            dir.path().join("snap"),
        );
        match start(config).await {
            Ok(_) => panic!("https {expected} must be rejected"),
            Err(BootstrapError::Network { field, .. }) => assert_eq!(field, expected),
            Err(other) => panic!("expected a network config error for {expected}, got {other}"),
        }
    }
}

#[tokio::test]
async fn test_invalid_scheduler_endpoint_fails_discovery() {
    let dir = TempDir::new("bootstrap-endpoint");
    let config = server_config(
        String::from("http://127.0.0.1:2380 x"),
        "http://127.0.0.1:0",
        "http://127.0.0.1:2381",
        dir.path().join("data"),
        dir.path().join("snap"),
    );
    match start(config).await {
        Ok(_) => panic!("an invalid scheduler endpoint must fail"),
        Err(BootstrapError::Scheduler { operation, source }) => {
            assert_eq!(operation, ControlPlaneOperation::Discover);
            assert!(matches!(source, SchedulerError::Endpoint(_)));
        }
        Err(other) => panic!("expected a scheduler error, got {other}"),
    }
}

#[tokio::test]
async fn test_scheduler_error_keeps_operation_and_source() {
    let mut scheduler = SchedulerHarness::reserve(CLUSTER).await;
    scheduler.serve().await;
    let dir = TempDir::new("bootstrap-put-store");
    let config = server_config(
        scheduler.endpoint(),
        "http://127.0.0.1:2381",
        "http://127.0.0.1:2381",
        dir.path().join("data"),
        dir.path().join("snap"),
    );
    match start(config).await {
        Ok(_) => panic!("equal store urls must be rejected by the scheduler"),
        Err(BootstrapError::Scheduler { operation, source }) => {
            assert_eq!(operation, ControlPlaneOperation::PutStore);
            assert!(matches!(source, SchedulerError::Business(_)));
        }
        Err(other) => panic!("expected a scheduler error, got {other}"),
    }
    scheduler.stop().await;
}

#[tokio::test]
#[should_panic(expected = "scheduler already holds a bootstrap record")]
async fn test_existing_bootstrap_record_panics() {
    let mut scheduler = SchedulerHarness::reserve(CLUSTER).await;
    scheduler.serve().await;
    let first_dir = TempDir::new("bootstrap-first");
    let first = server_config(
        scheduler.endpoint(),
        "http://127.0.0.1:23790",
        "http://127.0.0.1:2381",
        first_dir.path().join("data"),
        first_dir.path().join("snap"),
    );
    start(first).await.unwrap();
    let second_dir = TempDir::new("bootstrap-second");
    let second = server_config(
        scheduler.endpoint(),
        "http://127.0.0.1:23791",
        "http://127.0.0.1:2382",
        second_dir.path().join("data"),
        second_dir.path().join("snap"),
    );
    let _ = start(second).await;
}
