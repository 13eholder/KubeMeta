use std::error::Error as _;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use kubemeta_proto::kubemeta as native;
use kubemeta_proto::kubemeta::kv_client::KvClient;
use kubemeta_proto::kubemeta::{RegionContext, RegionEpoch as WireRegionEpoch, RequestHeader};
use tokio::net::TcpStream;
use tokio::sync::oneshot;
use tonic::transport::{Channel, Endpoint};

use super::{BindErrorSource, RunError, RunFailure, finalize_stop};
use crate::bootstrap::test_support::server_config;
use crate::bootstrap::{load_meta, persist_identity};
use crate::config::Config;
use crate::scheduler::test_support::{
    SchedulerHarness, SchedulerView, TempDir, scheduler_client, scheduler_view,
};
use crate::server::test_support::wait_for_route_leader;

const CLUSTER: u64 = 73;

struct RunningServer {
    shutdown: oneshot::Sender<()>,
    task: tokio::task::JoinHandle<Result<(), crate::RunError>>,
}

async fn start_running_server(config: Config) -> RunningServer {
    let server = crate::Server::bind(config).unwrap();
    let (shutdown, receiver) = oneshot::channel();
    let task = tokio::spawn(server.run(async move {
        let _ = receiver.await;
    }));
    RunningServer { shutdown, task }
}

async fn stop_running_server(server: RunningServer) -> Result<(), crate::RunError> {
    let _ = server.shutdown.send(());
    server.task.await.unwrap()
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

#[tokio::test]
async fn test_serve_serves_dynamic_identity_and_exits() {
    let mut scheduler = SchedulerHarness::reserve(CLUSTER).await;
    scheduler.serve().await;
    let dir = TempDir::new("server-serve");
    let config = server_config(
        scheduler.endpoint(),
        "127.0.0.1:0",
        "127.0.0.1:0",
        dir.path().join("data"),
        dir.path().join("snap"),
    );
    let server = crate::Server::bind(config).unwrap();
    let address = server.client_addr();
    let (shutdown, receiver) = oneshot::channel();
    let serving = tokio::spawn(server.run(async move {
        let _ = receiver.await;
    }));
    wait_until_listening(address, Duration::from_secs(5)).await;
    let served = scheduler_view(scheduler.address(), CLUSTER).await;
    assert_eq!(served.stores.len(), 1);
    assert_eq!(served.routes.len(), 1);
    let store = &served.stores[0];
    let region = served.routes[0]
        .region
        .as_ref()
        .expect("route carries the region");
    assert_ne!(region.region_id, 1);
    assert_ne!(region.region_id, store.store_id);
    assert_eq!(region.peers.len(), 1);
    assert_eq!(region.peers[0].store_id, store.store_id);

    let (leader, _) = wait_for_route_leader(scheduler.address(), None).await;
    let served = scheduler_view(scheduler.address(), CLUSTER).await;
    let route = &served.routes[0];
    let store = &served.stores[0];
    let peer = served.routes[0]
        .region
        .as_ref()
        .expect("route carries the region")
        .peers[0];
    assert_eq!(
        route.leader,
        Some(native::Peer {
            peer_id: peer.peer_id,
            store_id: store.store_id,
        }),
        "the leader-only region heartbeat must record the leader in the scheduler"
    );
    assert_eq!(leader.peer_id, peer.peer_id);
    assert!(route.leader_term.unwrap() >= 1);
    let _ = shutdown.send(());
    serving.await.unwrap().unwrap();
    assert!(TcpStream::connect(address).await.is_err());
    scheduler.stop().await;
}

#[tokio::test]
async fn test_immediate_shutdown_waits_for_client_listener() {
    let mut scheduler = SchedulerHarness::reserve(CLUSTER).await;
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
async fn test_scheduler_transport_failure_is_fatal() {
    let mut scheduler = SchedulerHarness::reserve(CLUSTER).await;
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
    let route = wait_for_single_route(scheduler.address()).await;
    let region_id = route.routes[0]
        .region
        .as_ref()
        .expect("route carries a region")
        .region_id;
    let mut retained_client = kv_client(client_address).await;
    let response = retained_client
        .range(rpc_range(region_id, b"/registry/pods/held", 0))
        .await
        .unwrap()
        .into_inner();
    assert!(response.header.is_some());

    scheduler.stop().await;
    let joined = tokio::time::timeout(Duration::from_secs(20), serving)
        .await
        .expect("Server must fail fast on a Scheduler transport failure");
    let joined = joined.expect_err("a stopped Scheduler must abort Server::run");
    assert!(joined.is_panic());
    let rebound = crate::Server::bind(rebound_config).unwrap();
    drop(rebound);
}

#[tokio::test]
async fn test_peer_bind_failure_precedes_scheduler_effects() {
    let mut scheduler = SchedulerHarness::reserve(CLUSTER).await;
    scheduler.serve().await;
    let address = scheduler.endpoint();
    let blocker = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let blocked = blocker.local_addr().unwrap();
    let dir = TempDir::new("bootstrap-peer-bind");
    let config = crate::bootstrap::test_support::server_config(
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

fn header(cluster_id: u64) -> RequestHeader {
    RequestHeader { cluster_id }
}

fn context(region_id: u64) -> RegionContext {
    RegionContext {
        region_id,
        epoch: Some(WireRegionEpoch {
            version: 1,
            conf_ver: 1,
        }),
    }
}

fn rpc_range(region_id: u64, key: &[u8], revision: i64) -> native::RangeRequest {
    native::RangeRequest {
        header: Some(header(CLUSTER)),
        context: Some(context(region_id)),
        range: Some(native::KeyRange {
            kind: Some(native::key_range::Kind::PointKey(Bytes::copy_from_slice(
                key,
            ))),
        }),
        revision,
        limit: 0,
        keys_only: false,
        count_only: false,
    }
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
async fn test_finalize_stop_skips_consumed_peer_task() {
    let fixture = crate::node::test_support::tso_fixture(CLUSTER).await;
    let config = crate::node::test_support::configs();
    let (scheduler, revision_rx, address_rx) = crate::context::test_scheduler_ports();
    let ctx = Arc::new(crate::context::NodeContext {
        config,
        store_meta: crate::context::StoreMeta::new(CLUSTER, 1),
        scheduler,
    });
    let storage = crate::storage::SharedStorage::open(&ctx.config.storage.data_dir)
        .expect("storage must open");
    let snapshots = crate::raft::SnapshotManager::new(ctx.config.storage.snap_dir.clone());
    let node = Arc::new(crate::node::NodeStorage::new(
        ctx,
        storage,
        snapshots,
        fixture.heartbeats(),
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

    let (stop, _stop_receiver) = tokio::sync::watch::channel(false);
    let mut workers = tokio::task::JoinSet::new();
    super::finish_run(
        None,
        finalize_stop(&node, &stop, &mut workers, None, None, None, "requested").await,
    )
    .expect("cleanup must succeed when the peer handle was already consumed");
    let mut workers = tokio::task::JoinSet::new();
    super::finish_run(
        None,
        finalize_stop(&node, &stop, &mut workers, None, None, None, "requested").await,
    )
    .expect("cleanup must stay idempotent after finish_stop");
    fixture.close().await;
}

#[test]
fn test_finish_run_preserves_primary_failure() {
    let error = super::finish_run(
        Some(RunFailure::ListenClient(std::io::Error::from(
            std::io::ErrorKind::BrokenPipe,
        ))),
        super::StopOutcome { panic: None },
    )
    .unwrap_err();
    assert!(
        matches!(error.source.as_ref(), RunFailure::ListenClient(source) if source.kind() == std::io::ErrorKind::BrokenPipe)
    );
    assert!(super::finish_run(None, super::StopOutcome { panic: None }).is_ok());
}

fn bootstrap_failure(error: &RunError) -> String {
    format!(
        "{:#}",
        error
            .source()
            .expect("run failure preserves the bootstrap source")
    )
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

#[tokio::test]
async fn test_restart_address_cluster_conflict() {
    let mut scheduler = SchedulerHarness::reserve(CLUSTER).await;
    scheduler.serve().await;
    let dir = TempDir::new("server-identity-cluster-conflict");
    let config = server_config(
        scheduler.endpoint(),
        "127.0.0.1:0",
        "127.0.0.1:0",
        dir.path().join("data"),
        dir.path().join("snap"),
    );
    let server = start_running_server(config.clone()).await;
    let before = wait_for_single_route(scheduler.address()).await;
    stop_running_server(server).await.unwrap();

    let mut other_scheduler = SchedulerHarness::reserve(CLUSTER + 1).await;
    other_scheduler.serve().await;
    let mut changed_config = config;
    changed_config.scheduler.endpoint = other_scheduler.endpoint();
    let error = crate::Server::bind(changed_config)
        .unwrap()
        .run(std::future::pending::<()>())
        .await
        .unwrap_err();
    assert!(
        bootstrap_failure(&error).contains("persisted cluster identity differs from the scheduler"),
        "unexpected bootstrap failure: {}",
        bootstrap_failure(&error)
    );
    let remote = scheduler_view(other_scheduler.address(), CLUSTER + 1).await;
    assert!(remote.stores.is_empty());
    assert!(remote.routes.is_empty());
    let original = scheduler_view(scheduler.address(), CLUSTER).await;
    assert_eq!(original.stores, before.stores);
    assert_eq!(
        original.routes[0]
            .region
            .as_ref()
            .expect("original route remains present")
            .peers,
        before.routes[0]
            .region
            .as_ref()
            .expect("initial route is present")
            .peers
    );
    other_scheduler.stop().await;
    scheduler.stop().await;
}

#[tokio::test]
async fn test_restart_address_allocated_identity() {
    let mut scheduler = SchedulerHarness::reserve(CLUSTER).await;
    scheduler.serve().await;
    let dir = TempDir::new("server-allocated-identity");
    let data_dir = dir.path().join("data");
    let snap_dir = dir.path().join("snap");
    let client_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let peer_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let SocketAddr::V4(client_address) = client_listener.local_addr().unwrap() else {
        unreachable!("IPv4 listener returned an IPv6 address");
    };
    let SocketAddr::V4(peer_address) = peer_listener.local_addr().unwrap() else {
        unreachable!("IPv4 listener returned an IPv6 address");
    };
    drop((client_listener, peer_listener));
    let config = server_config(
        scheduler.endpoint(),
        &client_address.to_string(),
        &peer_address.to_string(),
        data_dir.clone(),
        snap_dir,
    );
    let mut client = scheduler_client(scheduler.address());
    let store_id = client
        .alloc_id(native::AllocIdRequest {
            header: Some(header(CLUSTER)),
            count: 1,
        })
        .await
        .unwrap()
        .into_inner()
        .first_id;
    std::fs::create_dir_all(&data_dir).unwrap();
    let storage = crate::storage::SharedStorage::open(&data_dir).unwrap();
    persist_identity(&storage, CLUSTER, store_id).unwrap();
    drop(storage);

    let server = start_running_server(config.clone()).await;
    let view = wait_for_single_route(scheduler.address()).await;
    assert_eq!(view.stores.len(), 1);
    assert_eq!(view.stores[0].store_id, store_id);
    assert_eq!(view.stores[0].client_address, client_address.to_string());
    assert_eq!(view.stores[0].peer_address, peer_address.to_string());
    stop_running_server(server).await.unwrap();
    let storage = crate::storage::SharedStorage::open(&data_dir).unwrap();
    let meta = load_meta(&storage).unwrap().unwrap();
    assert_eq!(meta.store_id, store_id);
    let region_id = view.routes[0].region.as_ref().unwrap().region_id;
    assert!(meta.regions().contains_key(&region_id));
    scheduler.stop().await;
}

#[tokio::test]
async fn test_restart_address_allocated_adopts_existing_region() {
    let mut scheduler = SchedulerHarness::reserve(CLUSTER).await;
    scheduler.serve().await;
    let dir = TempDir::new("server-allocated-existing-region");
    let data_dir = dir.path().join("data");
    let client_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let peer_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let SocketAddr::V4(client_address) = client_listener.local_addr().unwrap() else {
        unreachable!("IPv4 listener returned an IPv6 address");
    };
    let SocketAddr::V4(peer_address) = peer_listener.local_addr().unwrap() else {
        unreachable!("IPv4 listener returned an IPv6 address");
    };
    drop((client_listener, peer_listener));

    let mut client = scheduler_client(scheduler.address());
    let store_id = client
        .alloc_id(native::AllocIdRequest {
            header: Some(header(CLUSTER)),
            count: 1,
        })
        .await
        .unwrap()
        .into_inner()
        .first_id;
    let store = native::Store {
        store_id,
        client_address: client_address.to_string(),
        peer_address: peer_address.to_string(),
    };
    client
        .put_store(native::PutStoreRequest {
            header: Some(header(CLUSTER)),
            store: Some(store.clone()),
        })
        .await
        .unwrap();
    let ids = client
        .alloc_id(native::AllocIdRequest {
            header: Some(header(CLUSTER)),
            count: 2,
        })
        .await
        .unwrap()
        .into_inner();
    let region_id = ids.first_id;
    let peer_id = region_id + 1;
    client
        .bootstrap(native::BootstrapRequest {
            header: Some(header(CLUSTER)),
            region: Some(native::Region {
                region_id,
                range: Some(native::Interval {
                    start_key: Bytes::from_static(b"/registry/"),
                    end_key: Bytes::from_static(b"/registry0"),
                }),
                epoch: Some(native::RegionEpoch {
                    version: 1,
                    conf_ver: 1,
                }),
                peers: vec![native::Peer { peer_id, store_id }],
            }),
            store_id,
        })
        .await
        .unwrap();
    std::fs::create_dir_all(&data_dir).unwrap();
    let storage = crate::storage::SharedStorage::open(&data_dir).unwrap();
    persist_identity(&storage, CLUSTER, store_id).unwrap();
    drop(storage);
    drop(client);

    let config = server_config(
        scheduler.endpoint(),
        &client_address.to_string(),
        &peer_address.to_string(),
        data_dir.clone(),
        dir.path().join("snap"),
    );
    let server = start_running_server(config).await;
    let view = wait_for_single_route(scheduler.address()).await;
    assert_eq!(view.stores.len(), 1);
    assert_eq!(view.stores[0], store);
    let region = view.routes[0]
        .region
        .as_ref()
        .expect("existing route is adopted");
    assert_eq!(region.region_id, region_id);
    assert_eq!(region.peers, [native::Peer { peer_id, store_id }]);
    stop_running_server(server).await.unwrap();
    let storage = crate::storage::SharedStorage::open(&data_dir).unwrap();
    let meta = load_meta(&storage).unwrap().unwrap();
    assert_eq!(meta.local_peer(region_id).peer_id, peer_id);
    scheduler.stop().await;
}
