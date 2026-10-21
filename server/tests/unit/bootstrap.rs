use std::collections::BTreeMap;
use std::error::Error;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::path::PathBuf;
use std::sync::Arc;

use bytes::Bytes;
use kubemeta_proto::kubemeta as native;
use tokio::sync::oneshot;

use super::node::bootstrap_node;
use super::test_support::server_config;
use super::{BootstrapError, bootstrap_topology, join_topology};
use crate::command::{
    CommandMeta, PutCommand, RangeCommand, RangeOption, RegionEpoch, TxnCommand, TxnFailure,
    TxnOption, TxnResult, TxnSuccess,
};
use crate::config::{ClusterConfig, Config};
use crate::context::{PeerNode, RegionMeta, StoreMeta};
use crate::peer::PeerStartMode;
use crate::scheduler::Client;
use crate::scheduler::test_support::{
    Proxy, SchedulerHarness, TempDir, scheduler_client, scheduler_view,
};

const CLUSTER: u64 = 71;
const REGISTRY_START: &[u8] = b"/registry/";
const REGISTRY_END: &[u8] = b"/registry0";

struct RunningStore {
    shutdown: oneshot::Sender<()>,
    task: tokio::task::JoinHandle<Result<(), crate::RunError>>,
}

async fn start_store(config: Config) -> RunningStore {
    let server = crate::Server::bind(config).unwrap();
    let (shutdown, receiver) = oneshot::channel();
    let task = tokio::spawn(server.run(async move {
        let _ = receiver.await;
    }));
    RunningStore { shutdown, task }
}

async fn stop_store(store: RunningStore) {
    let _ = store.shutdown.send(());
    tokio::time::timeout(std::time::Duration::from_secs(5), store.task)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
}

async fn wait_until_bootstrapped(scheduler_address: SocketAddr) {
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        loop {
            let view = scheduler_view(scheduler_address, CLUSTER).await;
            if view.bootstrapped {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("bootstrap must complete before the deadline");
}

#[tokio::test]
async fn test_start_assembles_scheduler_identity() {
    let mut scheduler = SchedulerHarness::reserve(CLUSTER).await;
    scheduler.serve().await;
    let dir = TempDir::new("bootstrap-identity");
    let config = server_config(
        scheduler.endpoint(),
        "127.0.0.1:0",
        "127.0.0.1:0",
        dir.path().join("data"),
        dir.path().join("snap"),
    );
    let server = crate::Server::bind(config).unwrap();
    let bound_port = server.client_addr().port();
    assert_ne!(bound_port, 0);
    let (shutdown, receiver) = oneshot::channel();
    let serving = tokio::spawn(server.run(async move {
        let _ = receiver.await;
    }));
    wait_until_bootstrapped(scheduler.address()).await;

    let view = scheduler_view(scheduler.address(), CLUSTER).await;
    assert!(view.bootstrapped);
    assert_eq!(view.stores.len(), 1);
    let store = &view.stores[0];
    assert_eq!(store.client_address, format!("127.0.0.1:{bound_port}"));
    let peer_port: u16 = store
        .peer_address
        .rsplit_once(':')
        .expect("peer address carries a port")
        .1
        .parse()
        .expect("peer address carries a numeric port");
    assert_ne!(peer_port, 0);
    assert_ne!(peer_port, bound_port);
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
    assert!(route.leader.is_none() || route.leader.as_ref().unwrap().store_id == store.store_id);
    let _ = shutdown.send(());
    serving.await.unwrap().unwrap();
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
        format!("{address}"),
        "127.0.0.1:0",
        "127.0.0.1:0",
        dir.path().join("data"),
        dir.path().join("snap"),
    );
    let server = crate::Server::bind(config).unwrap();
    assert_ne!(server.client_addr().port(), 0);
    let (shutdown, receiver) = oneshot::channel();
    let serving = tokio::spawn(server.run(async move {
        let _ = receiver.await;
    }));
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        while proxy.store_heartbeats() == 0 {
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("assembly must complete before the deadline");

    let requests = proxy.bootstrap_requests();
    assert_eq!(requests.len(), 3);
    assert_eq!(requests[0], requests[1]);
    assert_eq!(requests[1], requests[2]);
    let expected = [
        "members",
        "alloc",
        "put_store",
        "get_all_stores",
        "alloc",
        "bootstrap",
        "bootstrap",
        "bootstrap",
    ];
    assert_eq!(&proxy.calls()[..expected.len()], &expected[..]);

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
    let _ = shutdown.send(());
    serving.await.unwrap().unwrap();
    scheduler.stop().await;
}

#[tokio::test]
async fn test_bootstrap_rejects_extra_stores() {
    let mut scheduler = SchedulerHarness::reserve(CLUSTER).await;
    scheduler.serve().await;
    register_store(&scheduler, CLUSTER, 1).await;
    let dir = TempDir::new("bootstrap-extra");
    let config = server_config(
        scheduler.endpoint(),
        "127.0.0.1:0",
        "127.0.0.1:0",
        dir.path().join("data"),
        dir.path().join("snap"),
    );
    let store = start_store(config).await;
    let error = tokio::time::timeout(std::time::Duration::from_secs(10), store.task)
        .await
        .unwrap()
        .unwrap()
        .unwrap_err();
    let source = error
        .source()
        .expect("run failure carries its source")
        .downcast_ref::<BootstrapError>()
        .expect("assembly failure keeps its typed source");
    assert!(matches!(source, BootstrapError::Topology { .. }));
    let view = scheduler_view(scheduler.address(), CLUSTER).await;
    assert!(!view.bootstrapped);
    assert_eq!(view.stores.len(), 2);
    scheduler.stop().await;
}

async fn start_three_stores(scheduler: &SchedulerHarness) -> (Vec<RunningStore>, Vec<TempDir>) {
    let directories: Vec<_> = (0..3).map(|_| TempDir::new("bootstrap-live-n3")).collect();
    let mut configs = Vec::new();
    for (index, directory) in directories.iter().enumerate() {
        let mut config = Config::new_cluster(
            crate::config::NetworkConfig {
                client_address: "127.0.0.1:0".to_owned(),
                peer_address: "127.0.0.1:0".to_owned(),
            },
            scheduler.endpoint(),
            ClusterConfig {
                replicas: 3,
                bootstrap: index == 0,
            },
            directory.path().join("data"),
            directory.path().join("snap"),
        );
        config.raft.region_start_timeout_ms = 10_000;
        configs.push(config);
    }
    let mut configs = configs.into_iter();
    let bootstrap = start_store(configs.next().unwrap()).await;
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        loop {
            let view = scheduler_view(scheduler.address(), CLUSTER).await;
            if view.stores.len() == 1 {
                assert!(!view.bootstrapped);
                assert!(!bootstrap.task.is_finished());
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    let mut joins = tokio::task::JoinSet::new();
    for config in configs {
        joins.spawn(start_store(config));
    }
    let mut stores = vec![bootstrap];
    while let Some(store) = joins.join_next().await {
        stores.push(store.unwrap());
    }
    wait_until_bootstrapped(scheduler.address()).await;
    (stores, directories)
}

async fn stop_three_stores(stores: Vec<RunningStore>) {
    for store in stores {
        stop_store(store).await;
    }
}

#[tokio::test]
async fn test_bootstrap_waits_for_all_stores_and_pairs_peers() {
    let mut scheduler = SchedulerHarness::reserve(CLUSTER).await;
    scheduler.serve().await;
    let (stores, _directories) = start_three_stores(&scheduler).await;

    let view = scheduler_view(scheduler.address(), CLUSTER).await;
    assert!(view.bootstrapped);
    assert_eq!(view.stores.len(), 3);
    assert_eq!(view.routes.len(), 1);
    let region = view.routes[0]
        .region
        .as_ref()
        .expect("route carries the region");
    assert_eq!(region.peers.len(), 3);
    let peer_ids: Vec<u64> = region.peers.iter().map(|peer| peer.peer_id).collect();
    assert_eq!(
        peer_ids,
        [
            region.region_id + 1,
            region.region_id + 2,
            region.region_id + 3
        ]
    );
    let mut store_ids: Vec<u64> = view.stores.iter().map(|store| store.store_id).collect();
    store_ids.sort_unstable();
    let paired: Vec<u64> = region.peers.iter().map(|peer| peer.store_id).collect();
    assert_eq!(paired, store_ids);
    let range = region.range.as_ref().expect("region carries its range");
    assert_eq!(range.start_key, Bytes::from_static(REGISTRY_START));
    assert_eq!(range.end_key, Bytes::from_static(REGISTRY_END));
    assert_eq!(
        region.epoch,
        Some(native::RegionEpoch {
            version: 1,
            conf_ver: 1,
        })
    );
    stop_three_stores(stores).await;
    scheduler.stop().await;
}

#[tokio::test]
async fn test_bootstrap_times_out_when_stores_are_missing() {
    let mut scheduler = SchedulerHarness::reserve(CLUSTER).await;
    scheduler.serve().await;
    let dir = TempDir::new("bootstrap-missing");
    let config = Config::new_cluster(
        crate::config::NetworkConfig {
            client_address: String::from("127.0.0.1:0"),
            peer_address: String::from("127.0.0.1:0"),
        },
        scheduler.endpoint(),
        ClusterConfig {
            replicas: 3,
            bootstrap: true,
        },
        dir.path().join("data"),
        dir.path().join("snap"),
    );
    let store = start_store(config).await;
    let error = tokio::time::timeout(std::time::Duration::from_secs(10), store.task)
        .await
        .unwrap()
        .unwrap()
        .unwrap_err();
    let source = error
        .source()
        .expect("run failure carries its source")
        .downcast_ref::<BootstrapError>()
        .expect("assembly failure keeps its typed source");
    assert!(matches!(source, BootstrapError::Topology { .. }));
    let view = scheduler_view(scheduler.address(), CLUSTER).await;
    assert!(!view.bootstrapped);
    assert_eq!(view.stores.len(), 1);
    scheduler.stop().await;
}

#[tokio::test]
async fn test_join_discovers_the_bootstrap_record() {
    let mut scheduler = SchedulerHarness::reserve(CLUSTER).await;
    scheduler.serve().await;
    let (stores, _directories) = start_three_stores(&scheduler).await;

    let view = scheduler_view(scheduler.address(), CLUSTER).await;
    let region = view.routes[0]
        .region
        .as_ref()
        .expect("route carries the region");
    let addresses: BTreeMap<u64, String> = view
        .stores
        .iter()
        .map(|store| (store.store_id, store.peer_address.clone()))
        .collect();
    let expected: BTreeMap<u64, PeerNode> = region
        .peers
        .iter()
        .map(|peer| {
            (
                peer.peer_id,
                PeerNode {
                    store_id: peer.store_id,
                    peer_address: addresses[&peer.store_id].clone(),
                },
            )
        })
        .collect();
    let joiner = view
        .stores
        .iter()
        .map(|store| store.store_id)
        .max()
        .expect("the bootstrap node registered a store");
    let local = region
        .peers
        .iter()
        .find(|peer| peer.store_id == joiner)
        .expect("the joiner store carries a peer");

    let mut client = discovery_client(&scheduler).await;
    let discovered = join_topology(&mut client, joiner).await.unwrap();
    assert_eq!(discovered.region_id, region.region_id);
    assert_eq!(discovered.peers, expected);
    assert_eq!(discovered.local_peer_id, local.peer_id);

    let outsider = register_store(&scheduler, CLUSTER, 3).await;
    match join_topology(&mut client, outsider).await {
        Ok(_) => panic!("a store outside the record must not join"),
        Err(BootstrapError::Topology { .. }) => {}
        Err(other) => panic!("expected a topology error, got {other}"),
    }
    match join_topology(&mut client, joiner).await {
        Ok(_) => panic!("a cluster store set larger than the record must not join"),
        Err(BootstrapError::Topology { .. }) => {}
        Err(other) => panic!("expected a topology error, got {other}"),
    }
    stop_three_stores(stores).await;
    scheduler.stop().await;
}

#[tokio::test]
async fn test_join_single_replica() {
    let mut scheduler = SchedulerHarness::reserve(CLUSTER).await;
    scheduler.serve().await;
    let dir = TempDir::new("join-n1");
    let config = server_config(
        scheduler.endpoint(),
        "127.0.0.1:0",
        "127.0.0.1:0",
        dir.path().join("data"),
        dir.path().join("snap"),
    );
    let store = start_store(config).await;
    wait_until_bootstrapped(scheduler.address()).await;

    let view = scheduler_view(scheduler.address(), CLUSTER).await;
    let region = view.routes[0]
        .region
        .as_ref()
        .expect("route carries the region");
    assert_eq!(region.peers.len(), 1);
    let mut client = discovery_client(&scheduler).await;
    let discovered = join_topology(&mut client, view.stores[0].store_id)
        .await
        .unwrap();
    assert_eq!(discovered.region_id, region.region_id);
    assert_eq!(discovered.local_peer_id, region.peers[0].peer_id);
    assert_eq!(
        discovered.peers,
        BTreeMap::from([(
            region.peers[0].peer_id,
            PeerNode {
                store_id: view.stores[0].store_id,
                peer_address: view.stores[0].peer_address.clone(),
            }
        )])
    );
    stop_store(store).await;
    scheduler.stop().await;
}

#[tokio::test]
async fn test_already_bootstrapped_matching_record_is_adopted() {
    let mut scheduler = SchedulerHarness::reserve(CLUSTER).await;
    scheduler.serve().await;
    let first = register_store(&scheduler, CLUSTER, 1).await;
    let second = register_store(&scheduler, CLUSTER, 2).await;
    let prewritten = prewrite_bootstrap(&scheduler, CLUSTER, &[first, second]).await;

    let mut client = discovery_client(&scheduler).await;
    let discovered = bootstrap_topology(&mut client, second, 2).await.unwrap();
    assert_eq!(discovered.region_id, prewritten);

    let view = scheduler_view(scheduler.address(), CLUSTER).await;
    let region = view.routes[0]
        .region
        .as_ref()
        .expect("route carries the region");
    assert_eq!(region.region_id, prewritten);
    assert_eq!(region.peers.len(), 2);
    let addresses: BTreeMap<u64, String> = view
        .stores
        .iter()
        .map(|store| (store.store_id, store.peer_address.clone()))
        .collect();
    let expected: BTreeMap<u64, PeerNode> = region
        .peers
        .iter()
        .map(|peer| {
            (
                peer.peer_id,
                PeerNode {
                    store_id: peer.store_id,
                    peer_address: addresses[&peer.store_id].clone(),
                },
            )
        })
        .collect();
    assert_eq!(discovered.peers, expected);
    let local = region
        .peers
        .iter()
        .find(|peer| peer.store_id == second)
        .expect("the caller store carries a peer");
    assert_eq!(discovered.local_peer_id, local.peer_id);
    scheduler.stop().await;
}

#[tokio::test]
async fn test_already_bootstrapped_mismatching_record_is_rejected() {
    let mut scheduler = SchedulerHarness::reserve(CLUSTER).await;
    scheduler.serve().await;
    let first = register_store(&scheduler, CLUSTER, 1).await;
    let second = register_store(&scheduler, CLUSTER, 2).await;
    register_store(&scheduler, CLUSTER, 3).await;
    let prewritten = prewrite_bootstrap(&scheduler, CLUSTER, &[first, second]).await;

    let mut client = discovery_client(&scheduler).await;
    match bootstrap_topology(&mut client, first, 3).await {
        Ok(_) => panic!("a mismatching record must not be adopted"),
        Err(BootstrapError::Topology { .. }) => {}
        Err(other) => panic!("expected a topology error, got {other}"),
    }

    let view = scheduler_view(scheduler.address(), CLUSTER).await;
    let region = view.routes[0]
        .region
        .as_ref()
        .expect("route carries the region");
    assert_eq!(region.region_id, prewritten);
    assert_eq!(region.peers.len(), 2);
    scheduler.stop().await;
}

#[tokio::test]
async fn test_start_dynamic_peer_port() {
    let mut scheduler = SchedulerHarness::reserve(CLUSTER).await;
    scheduler.serve().await;
    let dir = TempDir::new("bootstrap-peer-dynamic");
    let config = Config::new_cluster(
        crate::config::NetworkConfig {
            client_address: String::from("127.0.0.1:0"),
            peer_address: String::from("127.0.0.1:0"),
        },
        scheduler.endpoint(),
        ClusterConfig {
            replicas: 1,
            bootstrap: true,
        },
        dir.path().join("data"),
        dir.path().join("snap"),
    );
    let server = crate::Server::bind(config).unwrap();
    let client_port = server.client_addr().port();
    let (shutdown, receiver) = oneshot::channel();
    let serving = tokio::spawn(server.run(async move {
        let _ = receiver.await;
    }));
    wait_until_bootstrapped(scheduler.address()).await;

    let view = scheduler_view(scheduler.address(), CLUSTER).await;
    assert_eq!(view.stores.len(), 1);
    let store = &view.stores[0];
    assert_eq!(store.client_address, format!("127.0.0.1:{client_port}"));
    let peer_port: u16 = store
        .peer_address
        .rsplit_once(':')
        .expect("peer address carries a port")
        .1
        .parse()
        .expect("peer address carries a numeric port");
    assert_ne!(peer_port, 0);
    assert_ne!(peer_port, client_port);
    assert!(
        tokio::net::TcpStream::connect(("127.0.0.1", peer_port))
            .await
            .is_ok(),
        "the peer listener must serve once the node is assembled"
    );
    let _ = shutdown.send(());
    serving.await.unwrap().unwrap();
    scheduler.stop().await;
}

const RESTART_REGION: u64 = 4101;
const RESTART_PEER: u64 = 4102;
const RESTART_STORE: u64 = 4103;
const RESTART_KEY: &[u8] = b"/registry/pods/default/pod-a";

fn restart_config(data_dir: PathBuf, snap_dir: PathBuf, peer_address: String) -> Config {
    Config::new_cluster(
        crate::config::NetworkConfig {
            client_address: String::from("127.0.0.1:0"),
            peer_address,
        },
        String::from("127.0.0.1:1"),
        ClusterConfig {
            replicas: 1,
            bootstrap: true,
        },
        data_dir,
        snap_dir,
    )
}

fn restart_store_meta(peer_address: String) -> StoreMeta {
    let mut store_meta = StoreMeta::new(CLUSTER, RESTART_STORE);
    store_meta.add_region(
        RESTART_REGION,
        RegionMeta::with_peers(
            Bytes::from_static(REGISTRY_START),
            Bytes::from_static(REGISTRY_END),
            RESTART_PEER,
            BTreeMap::from([(
                RESTART_PEER,
                PeerNode {
                    store_id: RESTART_STORE,
                    peer_address,
                },
            )]),
        ),
    );
    store_meta
}

fn route(region_id: u64) -> CommandMeta {
    CommandMeta {
        region_id,
        epoch: RegionEpoch::default(),
    }
}

fn put_txn(key: Bytes, value: &[u8]) -> TxnCommand {
    TxnCommand {
        key,
        option: TxnOption::IfModRevision(0),
        success: TxnSuccess::Put(PutCommand {
            value: Bytes::copy_from_slice(value),
            lease_id: 0,
        }),
        failure: TxnFailure::ReadCurrent,
    }
}

fn range_command(key: &[u8]) -> RangeCommand {
    RangeCommand::new(
        Bytes::copy_from_slice(key),
        Bytes::new(),
        RangeOption::default(),
    )
    .unwrap()
}

#[tokio::test]
async fn test_restart_with_persistent_state_joins_and_restores_the_watermark() {
    let dir = TempDir::new("bootstrap-restart-join");
    let data_dir = dir.path().join("data");
    let snap_dir = dir.path().join("snap");
    let tso = crate::node::test_support::tso_fixture(CLUSTER).await;

    let socket = tokio::net::TcpSocket::new_v4().unwrap();
    socket
        .bind(SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0))
        .unwrap();
    let peer_local = socket.local_addr().unwrap();
    let peer_address = peer_local.to_string();

    let (node, plan) = bootstrap_node(
        restart_config(data_dir.clone(), snap_dir.clone(), peer_address.clone()),
        restart_store_meta(peer_address.clone()),
        tso.client(),
    )
    .await
    .unwrap();
    assert_eq!(
        plan,
        BTreeMap::from([(RESTART_REGION, PeerStartMode::Initialize)])
    );
    let listener = socket.listen(crate::server::LISTEN_BACKLOG).unwrap();
    let peer_server = crate::server::PeerServer::serve(listener, Arc::clone(&node));
    node.start(plan).await.unwrap();

    let write = node
        .txn(
            route(RESTART_REGION),
            put_txn(Bytes::copy_from_slice(RESTART_KEY), b"pod-a-v1"),
        )
        .await
        .unwrap();
    assert!(matches!(write.result, TxnResult::AppliedPut(Some(_))));
    let view = node
        .range(route(RESTART_REGION), range_command(RESTART_KEY))
        .await
        .unwrap();
    assert_eq!(view.revision, write.revision);
    assert_eq!(view.result.kvs.len(), 1);
    assert_eq!(
        view.result.kvs[0].value.as_deref(),
        Some(b"pod-a-v1".as_slice())
    );

    let watermark_before_restart = node.heartbeat_snapshot(RESTART_REGION).watermark;

    let (shutdown, task) = peer_server.into_parts();
    node.stop().await.unwrap();
    drop(shutdown);
    task.await.unwrap().unwrap();
    node.finish_stop();
    drop(node);

    let rebound = tokio::net::TcpSocket::new_v4().unwrap();
    rebound.set_reuseaddr(true).unwrap();
    rebound.bind(peer_local).unwrap();

    let (node, plan) = bootstrap_node(
        restart_config(data_dir, snap_dir, peer_address),
        restart_store_meta(peer_local.to_string()),
        tso.client(),
    )
    .await
    .unwrap();
    assert_eq!(
        plan,
        BTreeMap::from([(RESTART_REGION, PeerStartMode::Join)])
    );
    let listener = rebound.listen(crate::server::LISTEN_BACKLOG).unwrap();
    let peer_server = crate::server::PeerServer::serve(listener, Arc::clone(&node));
    node.start(plan).await.unwrap();

    assert_eq!(
        node.heartbeat_snapshot(RESTART_REGION).watermark,
        watermark_before_restart
    );

    let restored = node
        .range(route(RESTART_REGION), range_command(RESTART_KEY))
        .await
        .unwrap();
    assert_eq!(restored.revision, write.revision);
    assert_eq!(restored.result.kvs.len(), 1);
    assert_eq!(restored.result.kvs[0].mod_revision, write.revision);
    assert_eq!(
        restored.result.kvs[0].value.as_deref(),
        Some(b"pod-a-v1".as_slice())
    );
    let resumed = node
        .txn(
            route(RESTART_REGION),
            put_txn(Bytes::copy_from_slice(RESTART_KEY), b"pod-a-v2"),
        )
        .await
        .unwrap();
    assert!(resumed.revision > write.revision);

    let (shutdown, task) = peer_server.into_parts();
    node.stop().await.unwrap();
    drop(shutdown);
    task.await.unwrap().unwrap();
    node.finish_stop();
    tso.close().await;
}

async fn register_store(scheduler: &SchedulerHarness, cluster_id: u64, tag: u8) -> u64 {
    let mut client = scheduler_client(scheduler.address());
    let ids = client
        .alloc_id(native::AllocIdRequest {
            header: Some(native::RequestHeader { cluster_id }),
            count: 1,
        })
        .await
        .expect("alloc id must succeed")
        .into_inner();
    let store_id = ids.first_id;
    client
        .put_store(native::PutStoreRequest {
            header: Some(native::RequestHeader { cluster_id }),
            store: Some(native::Store {
                store_id,
                client_address: format!("127.0.0.1:241{tag}0"),
                peer_address: format!("127.0.0.1:242{tag}0"),
            }),
        })
        .await
        .expect("put store must succeed");
    store_id
}

async fn prewrite_bootstrap(
    scheduler: &SchedulerHarness,
    cluster_id: u64,
    store_ids: &[u64],
) -> u64 {
    let mut client = scheduler_client(scheduler.address());
    let count = u32::try_from(store_ids.len() + 1).expect("store count fits a u32");
    let ids = client
        .alloc_id(native::AllocIdRequest {
            header: Some(native::RequestHeader { cluster_id }),
            count,
        })
        .await
        .expect("alloc id must succeed")
        .into_inner();
    let region_id = ids.first_id;
    let mut stores = store_ids.to_vec();
    stores.sort_unstable();
    let peers: Vec<native::Peer> = stores
        .iter()
        .enumerate()
        .map(|(offset, store_id)| native::Peer {
            peer_id: region_id + 1 + offset as u64,
            store_id: *store_id,
        })
        .collect();
    client
        .bootstrap(native::BootstrapRequest {
            header: Some(native::RequestHeader { cluster_id }),
            region: Some(native::Region {
                region_id,
                range: Some(native::Interval {
                    start_key: Bytes::from_static(REGISTRY_START),
                    end_key: Bytes::from_static(REGISTRY_END),
                }),
                epoch: Some(native::RegionEpoch {
                    version: 1,
                    conf_ver: 1,
                }),
                peers,
            }),
            store_id: stores[0],
        })
        .await
        .expect("prewritten bootstrap must succeed");
    region_id
}

async fn discovery_client(scheduler: &SchedulerHarness) -> Client {
    let mut client = Client::connect(&scheduler.endpoint()).expect("endpoint must be valid");
    client
        .get_members()
        .await
        .expect("scheduler discovery must succeed");
    client
}
