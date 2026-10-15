use std::net::SocketAddr;
use std::time::Duration;

use kubemeta_proto::kubemeta as native;
use tokio::net::TcpStream;
use tokio::sync::oneshot;

use super::HeartbeatConfig;
use crate::bootstrap::test_support::server_config;
use crate::scheduler::test_support::{Proxy, SchedulerHarness, TempDir, scheduler_view};

const CLUSTER: u64 = 73;

fn heartbeat_config() -> HeartbeatConfig {
    HeartbeatConfig {
        store_interval: Duration::from_millis(20),
        region_interval: Duration::from_millis(20),
        ack_deadline: Duration::from_millis(200),
        retry_backoff: Duration::from_millis(30),
        max_consecutive_failures: 8,
    }
}

async fn wait_until_listening(address: SocketAddr) {
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if TcpStream::connect(address).await.is_ok() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("client endpoint must start listening");
}

async fn wait_until_store_heartbeat(proxy: &Proxy) -> u32 {
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let beats = proxy.store_heartbeats();
            if beats >= 1 {
                break beats;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("store heartbeat must be observed")
}

#[test]
fn test_heartbeat_config_uses_the_spec_limits() {
    let heartbeats = HeartbeatConfig::new(Duration::from_secs(10), Duration::from_secs(60));
    assert_eq!(heartbeats.store_interval, Duration::from_secs(10));
    assert_eq!(heartbeats.region_interval, Duration::from_secs(60));
    assert_eq!(heartbeats.ack_deadline, Duration::from_secs(5));
    assert_eq!(heartbeats.retry_backoff, Duration::from_secs(1));
    assert_eq!(heartbeats.max_consecutive_failures, 5);
}

#[tokio::test]
async fn test_serve_serves_dynamic_identity_and_exits() {
    let mut scheduler = SchedulerHarness::reserve(CLUSTER).await;
    scheduler.serve().await;
    let dir = TempDir::new("server-serve");
    let config = server_config(
        scheduler.endpoint(),
        "http://127.0.0.1:0",
        "http://127.0.0.1:2381",
        dir.path().join("data"),
        dir.path().join("snap"),
    );
    let server = crate::start(config).await.unwrap();
    let (cluster_id, store_id, region_id, peer_id) = {
        let meta = server.node.store_meta();
        let region_id = *meta
            .regions()
            .keys()
            .next()
            .expect("one region is described");
        let peer_id = meta.regions()[&region_id].peer_id;
        (meta.cluster_id, meta.store_id, region_id, peer_id)
    };
    assert_eq!(cluster_id, CLUSTER);
    let view = scheduler_view(scheduler.address(), CLUSTER).await;
    assert_eq!(view.stores.len(), 1);
    assert_eq!(view.stores[0].store_id, store_id);
    let region = view.routes[0]
        .region
        .as_ref()
        .expect("route carries the region");
    assert_eq!(region.region_id, region_id);
    assert_eq!(region.peers, vec![native::Peer { peer_id, store_id }]);

    let address = server.client_addr();
    let (shutdown, receiver) = oneshot::channel();
    let serving = tokio::spawn(server.serve(async move {
        let _ = receiver.await;
    }));
    wait_until_listening(address).await;
    let _ = shutdown.send(());
    serving.await.unwrap().unwrap();
    assert!(TcpStream::connect(address).await.is_err());
    scheduler.stop().await;
}

#[tokio::test]
async fn test_client_endpoint_waits_for_the_first_region_heartbeat_ack() {
    let mut scheduler = SchedulerHarness::reserve(CLUSTER).await;
    scheduler.serve().await;
    let proxy = Proxy::new(&scheduler.endpoint());
    proxy.drop_first_region_heartbeat_response();
    let (address, _proxying) = proxy.served().await;
    let dir = TempDir::new("server-ack");
    let config = server_config(
        format!("http://{address}"),
        "http://127.0.0.1:0",
        "http://127.0.0.1:2381",
        dir.path().join("data"),
        dir.path().join("snap"),
    );
    let mut server = crate::start(config).await.unwrap();
    server.heartbeats = heartbeat_config();
    let client_addr = server.client_addr();
    let (shutdown, receiver) = oneshot::channel();
    let serving = tokio::spawn(server.serve(async move {
        let _ = receiver.await;
    }));

    assert!(
        TcpStream::connect(client_addr).await.is_err(),
        "client endpoint must not listen before the first region heartbeat ack"
    );
    wait_until_listening(client_addr).await;
    assert!(
        proxy.region_heartbeat_streams() >= 2,
        "the unacknowledged stream must be rebuilt"
    );

    let _ = shutdown.send(());
    serving.await.unwrap().unwrap();
    scheduler.stop().await;
}

#[tokio::test]
async fn test_consecutive_heartbeat_failures_panic_through_serve() {
    let mut scheduler = SchedulerHarness::reserve(CLUSTER).await;
    scheduler.serve().await;
    let proxy = Proxy::new(&scheduler.endpoint());
    proxy.drop_first_region_heartbeat_response();
    let (address, _proxying) = proxy.served().await;
    let dir = TempDir::new("server-panic");
    let config = server_config(
        format!("http://{address}"),
        "http://127.0.0.1:0",
        "http://127.0.0.1:2381",
        dir.path().join("data"),
        dir.path().join("snap"),
    );
    let mut server = crate::start(config).await.unwrap();
    let heartbeats = heartbeat_config();
    server.heartbeats = heartbeats;
    let client_addr = server.client_addr();
    let (shutdown, receiver) = oneshot::channel::<()>();
    let serving = tokio::spawn(server.serve(async move {
        let _ = receiver.await;
    }));
    wait_until_listening(client_addr).await;
    assert!(
        proxy.region_heartbeat_streams() >= 2,
        "the unacknowledged stream must be rebuilt"
    );

    scheduler.stop().await;
    let failures = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let failed = proxy.failed_store_heartbeats();
            if failed >= 2 {
                break failed;
            }
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .expect("store heartbeat must fail repeatedly once the scheduler stops");
    assert!(failures >= 2);
    let joined = tokio::time::timeout(Duration::from_secs(10), serving)
        .await
        .expect("serve must observe the heartbeat panic");
    let error = joined.expect_err("a heartbeat panic must end serve");
    assert!(error.is_panic());
    let payload = error.into_panic();
    let message = payload
        .downcast_ref::<String>()
        .map(String::as_str)
        .or_else(|| payload.downcast_ref::<&str>().copied())
        .expect("heartbeat panic carries a message");
    assert!(
        message.contains("consecutive times"),
        "unexpected panic message: {message}"
    );

    let gaps = proxy.failed_store_heartbeat_gaps();
    assert!(!gaps.is_empty());
    for gap in gaps {
        assert!(
            gap >= heartbeats.retry_backoff,
            "heartbeat retries must wait for the fixed backoff: {gap:?}"
        );
    }
    assert!(proxy.region_heartbeat_streams() >= 2);
    drop(shutdown);
}

#[tokio::test]
async fn test_shutdown_stops_heartbeat_tasks() {
    let mut scheduler = SchedulerHarness::reserve(CLUSTER).await;
    scheduler.serve().await;
    let proxy = Proxy::new(&scheduler.endpoint());
    let (address, _proxying) = proxy.served().await;
    let dir = TempDir::new("server-shutdown");
    let config = server_config(
        format!("http://{address}"),
        "http://127.0.0.1:0",
        "http://127.0.0.1:2381",
        dir.path().join("data"),
        dir.path().join("snap"),
    );
    let mut server = crate::start(config).await.unwrap();
    let heartbeats = heartbeat_config();
    server.heartbeats = heartbeats;
    let client_addr = server.client_addr();
    let (shutdown, receiver) = oneshot::channel();
    let serving = tokio::spawn(server.serve(async move {
        let _ = receiver.await;
    }));
    wait_until_listening(client_addr).await;
    let before = wait_until_store_heartbeat(&proxy).await;

    let _ = shutdown.send(());
    serving.await.unwrap().unwrap();
    let after = proxy.store_heartbeats();
    let streams_after = proxy.region_heartbeat_streams();
    assert!(after >= before);
    assert!(streams_after >= 1);

    tokio::time::sleep(heartbeats.store_interval * 4).await;
    assert_eq!(proxy.store_heartbeats(), after);
    assert_eq!(proxy.region_heartbeat_streams(), streams_after);
    scheduler.stop().await;
}
