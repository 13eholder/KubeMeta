use std::error::Error as _;
use std::net::{SocketAddr, SocketAddrV4};
use std::time::Duration;

use bytes::Bytes;
use kubemeta_proto::kubemeta as native;
use kubemeta_proto::kubemeta::kv_client::KvClient;
use kubemeta_proto::kubemeta::{RegionContext, RegionEpoch as WireRegionEpoch, RequestHeader};
use tokio::net::TcpStream;
use tokio::sync::oneshot;
use tonic::transport::{Channel, Endpoint};

use super::{BindErrorSource, RunFailure, client_exit, peer_exit};
use crate::config::Config;
use crate::node::load_meta;
use crate::scheduler::test_support::{SchedulerHarness, SchedulerView, TempDir, scheduler_view};
use crate::storage::SharedStorage;

const CLUSTER: u64 = 73;

fn server_config(
    scheduler: SocketAddrV4,
    client_addr: &str,
    peer_addr: &str,
    data_dir: std::path::PathBuf,
    snap_dir: std::path::PathBuf,
) -> Config {
    let mut config = Config::new(
        client_addr.parse().unwrap(),
        peer_addr.parse().unwrap(),
        scheduler,
        data_dir,
        snap_dir,
    );
    config.raft.region_start_timeout_ms = 5_000;
    config
}

async fn wait_until_listening(address: SocketAddr, budget: Duration) {
    tokio::time::timeout(budget, async {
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

async fn wait_for_single_route(address: SocketAddr) -> SchedulerView {
    tokio::time::timeout(Duration::from_secs(15), async {
        loop {
            let view = scheduler_view(address, CLUSTER).await;
            if view.stores.len() == 1 && view.routes.len() == 1 && view.routes[0].leader.is_some() {
                return view;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("single-store route must become ready")
}

async fn kv_client(address: SocketAddr) -> KvClient<Channel> {
    let endpoint =
        Endpoint::from_shared(format!("http://{address}")).expect("client endpoint must be valid");
    let channel = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if let Ok(channel) = endpoint.connect().await {
                break channel;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("client endpoint must become connectable");
    KvClient::new(channel)
}

#[tokio::test]
async fn test_serve_and_graceful_shutdown() {
    let mut scheduler = SchedulerHarness::reserve_with_peers(CLUSTER, 1).await;
    scheduler.serve().await;
    let dir = TempDir::new("server-serve");
    let data_dir = dir.path().join("data");
    let config = server_config(
        scheduler.endpoint(),
        "127.0.0.1:0",
        "127.0.0.1:0",
        data_dir.clone(),
        dir.path().join("snap"),
    );
    let server = crate::Server::bind(config).unwrap();
    let address = server.client_addr();
    let (shutdown, receiver) = oneshot::channel();
    let serving = tokio::spawn(server.run(async move {
        let _ = receiver.await;
    }));
    wait_until_listening(address, Duration::from_secs(5)).await;
    let route = wait_for_single_route(scheduler.address()).await;
    let store = &route.stores[0];
    let region = route.routes[0]
        .region
        .as_ref()
        .expect("route carries the region");
    assert_eq!(region.peers.len(), 1);
    assert_eq!(region.peers[0].store_id, store.store_id);
    assert_eq!(route.routes[0].leader, Some(region.peers[0]));

    let mut kv = kv_client(address).await;
    let cas_resp = kv
        .compare_and_mutate(native::CasRequest {
            header: Some(RequestHeader {
                cluster_id: CLUSTER,
            }),
            context: Some(RegionContext {
                region_id: region.region_id,
                epoch: Some(WireRegionEpoch {
                    version: 1,
                    conf_ver: 1,
                }),
            }),
            key: Bytes::from_static(b"/registry/pods/default/p1"),
            condition: Some(native::CasCondition {
                kind: Some(native::cas_condition::Kind::ModRevision(0)),
            }),
            mutation: Some(native::CasMutation {
                kind: Some(native::cas_mutation::Kind::PutValue(Bytes::from_static(
                    b"v1",
                ))),
            }),
            failure: native::CasFailure::ReadCurrent as i32,
        })
        .await
        .unwrap()
        .into_inner();
    assert!(cas_resp.header.unwrap().error.is_none());

    let range_resp = kv
        .range(native::RangeRequest {
            header: Some(RequestHeader {
                cluster_id: CLUSTER,
            }),
            context: Some(RegionContext {
                region_id: region.region_id,
                epoch: Some(WireRegionEpoch {
                    version: 1,
                    conf_ver: 1,
                }),
            }),
            range: Some(native::KeyRange {
                kind: Some(native::key_range::Kind::PointKey(Bytes::from_static(
                    b"/registry/pods/default/p1",
                ))),
            }),
            revision: 0,
            limit: 0,
            keys_only: false,
            count_only: false,
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(range_resp.result.unwrap().kvs[0].value, b"v1".as_slice());

    let _ = shutdown.send(());
    serving.await.unwrap().unwrap();
    assert!(TcpStream::connect(address).await.is_err());

    let storage = SharedStorage::open(&data_dir).unwrap();
    let meta = load_meta(&storage).unwrap().unwrap();
    assert_eq!(meta.store_id, store.store_id);
    assert!(meta.regions().contains_key(&region.region_id));
    scheduler.stop().await;
}

#[tokio::test]
async fn test_immediate_shutdown_waits_for_client_listener() {
    let mut scheduler = SchedulerHarness::reserve_with_peers(CLUSTER, 1).await;
    scheduler.serve().await;
    let dir = TempDir::new("server-precompleted-shutdown");
    let config = server_config(
        scheduler.endpoint(),
        "127.0.0.1:0",
        "127.0.0.1:0",
        dir.path().join("data"),
        dir.path().join("snap"),
    );

    let server = crate::Server::bind(config).unwrap();
    let address = server.client_addr();
    let shutdown = std::future::poll_fn(move |_| {
        std::net::TcpStream::connect_timeout(&address, Duration::from_secs(1))
            .expect("shutdown must not be polled before the client listener starts");
        std::task::Poll::Ready(())
    });
    server.run(shutdown).await.unwrap();
    assert!(TcpStream::connect(address).await.is_err());

    let view = scheduler_view(scheduler.address(), CLUSTER).await;
    assert!(view.bootstrapped);
    assert_eq!(view.stores.len(), 1);
    assert_eq!(view.routes.len(), 1);
    scheduler.stop().await;
}

#[tokio::test]
async fn test_scheduler_transport_failure_exits_with_structured_error() {
    let mut scheduler = SchedulerHarness::reserve_with_peers(CLUSTER, 1).await;
    scheduler.serve().await;
    let dir = TempDir::new("server-scheduler-failure");
    let config = server_config(
        scheduler.endpoint(),
        "127.0.0.1:0",
        "127.0.0.1:0",
        dir.path().join("data"),
        dir.path().join("snap"),
    );
    let rebound_config = config.clone();
    let server = crate::Server::bind(config).unwrap();
    let client_address = server.client_addr();
    let serving = tokio::spawn(server.run(std::future::pending::<()>()));
    wait_until_listening(client_address, Duration::from_secs(10)).await;
    let _ = wait_for_single_route(scheduler.address()).await;

    scheduler.stop().await;
    let joined = tokio::time::timeout(Duration::from_secs(20), serving)
        .await
        .expect("Server must stop on Scheduler transport failure")
        .expect("Server::run must return a structured error rather than panicking");
    let err = joined.unwrap_err();
    assert!(err.source().is_some());
    let rebound = crate::Server::bind(rebound_config).unwrap();
    drop(rebound);
}

#[tokio::test]
async fn test_peer_bind_failure_precedes_scheduler_effects() {
    let mut scheduler = SchedulerHarness::reserve_with_peers(CLUSTER, 1).await;
    scheduler.serve().await;
    let address = scheduler.endpoint();
    let blocker = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let blocked = blocker.local_addr().unwrap();
    let dir = TempDir::new("server-peer-bind");
    let config = server_config(
        address.to_string().parse().unwrap(),
        "127.0.0.1:0",
        &blocked.to_string(),
        dir.path().join("data"),
        dir.path().join("snap"),
    );
    match crate::Server::bind(config) {
        Ok(_) => panic!("occupied peer address must be rejected"),
        Err(error) => match error.source {
            BindErrorSource::Peer { address, source } => {
                assert_eq!(address, blocked);
                assert_eq!(source.kind(), std::io::ErrorKind::AddrInUse);
            }
            other => panic!("expected a peer bind error, got {other:?}"),
        },
    }
    let view = scheduler_view(scheduler.address(), CLUSTER).await;
    assert!(!view.bootstrapped);
    assert!(view.stores.is_empty());
    assert!(view.routes.is_empty());
    scheduler.stop().await;
}

#[test]
fn test_exit_helpers_map_unexpected_exit_without_panic() {
    assert!(matches!(
        client_exit(Ok(Ok(()))),
        RunFailure::UnexpectedExit("client")
    ));
    assert!(matches!(
        peer_exit(Ok(Ok(()))),
        RunFailure::UnexpectedExit("peer")
    ));
}
