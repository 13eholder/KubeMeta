use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::path::PathBuf;
use std::sync::Arc;

use bytes::Bytes;
use kubemeta_proto::kubemeta as native;
use tokio::sync::oneshot;

use super::test_support::server_config;
use super::{load_meta, persist_identity, persist_regions};
use crate::command::{
    PutCommand, RangeCommand, RangeOption, RegionContext, RegionEpoch, TxnCommand, TxnFailure,
    TxnOption, TxnResult, TxnSuccess,
};
use crate::config::Config;
use crate::context::{NodeContext, StoreMeta};
use crate::node::NodeStorage;
use crate::scheduler::test_support::{SchedulerHarness, TempDir, scheduler_client, scheduler_view};

const CLUSTER: u64 = 71;
const REGISTRY_START: &[u8] = b"/registry/";
const REGISTRY_END: &[u8] = b"/registry0";

fn open_node_storage(
    config: &Config,
) -> (
    crate::storage::SharedStorage,
    crate::raft::SnapshotManager,
    Option<StoreMeta>,
) {
    let storage = crate::storage::SharedStorage::open(&config.storage.data_dir).unwrap();
    let meta = load_meta(&storage).unwrap();
    let snapshots = crate::raft::SnapshotManager::open(
        config.storage.snap_dir.clone(),
        meta.as_ref().map(StoreMeta::regions),
    )
    .unwrap();
    (storage, snapshots, meta)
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
async fn test_start_adopts_scheduler_bootstrap_record() {
    let mut scheduler = SchedulerHarness::reserve(CLUSTER).await;
    scheduler.serve().await;
    let store_id = register_store(&scheduler, CLUSTER, 1).await;
    let prewritten = prewrite_bootstrap(&scheduler, CLUSTER, &[store_id]).await;

    let dir = TempDir::new("bootstrap-adopt");
    let config = server_config(
        scheduler.endpoint(),
        "127.0.0.1:0",
        "127.0.0.1:0",
        dir.path().join("data"),
        dir.path().join("snap"),
    );
    let (storage, _, empty) = open_node_storage(&config);
    assert!(empty.is_none());
    persist_identity(&storage, CLUSTER, store_id).unwrap();
    drop(storage);

    let server = crate::Server::bind(config).unwrap();
    let (shutdown, receiver) = oneshot::channel();
    let serving = tokio::spawn(server.run(async move {
        let _ = receiver.await;
    }));
    let view = tokio::time::timeout(std::time::Duration::from_secs(5), async {
        loop {
            let view = scheduler_view(scheduler.address(), CLUSTER).await;
            if view.routes.len() == 1
                && view.routes[0].leader.is_some()
                && view.stores.len() == 1
                && tokio::net::TcpStream::connect(view.stores[0].client_address.as_str())
                    .await
                    .is_ok()
            {
                return view;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("the store must adopt the existing bootstrap record");
    let region = view.routes[0]
        .region
        .as_ref()
        .expect("route carries the region");
    assert_eq!(region.region_id, prewritten);
    assert_eq!(region.peers.len(), 1);
    assert_eq!(region.peers[0].store_id, store_id);

    let _ = shutdown.send(());
    serving.await.unwrap().unwrap();
    scheduler.stop().await;
}

#[tokio::test]
async fn test_start_empty_store_in_bootstrapped_cluster() {
    let mut scheduler = SchedulerHarness::reserve(CLUSTER).await;
    scheduler.serve().await;
    let owner = register_store(&scheduler, CLUSTER, 1).await;
    let region_id = prewrite_bootstrap(&scheduler, CLUSTER, &[owner]).await;
    let dir = TempDir::new("bootstrap-empty-store");
    let config = server_config(
        scheduler.endpoint(),
        "127.0.0.1:0",
        "127.0.0.1:0",
        dir.path().join("data"),
        dir.path().join("snap"),
    );
    let mut identity = None;
    for _ in 0..2 {
        let server = crate::Server::bind(config.clone()).unwrap();
        let address = server.client_addr();
        let client_address = address.to_string();
        let (shutdown, receiver) = oneshot::channel();
        let mut serving = tokio::spawn(server.run(async move {
            let _ = receiver.await;
        }));
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            loop {
                if serving.is_finished() {
                    panic!(
                        "empty store exited during startup: {:?}",
                        (&mut serving).await
                    );
                }
                if tokio::net::TcpStream::connect(address).await.is_ok() {
                    break;
                }
                tokio::time::sleep(std::time::Duration::from_millis(1)).await;
            }
        })
        .await
        .expect("empty store must open its client endpoint");
        let view = scheduler_view(scheduler.address(), CLUSTER).await;
        let store = view
            .stores
            .iter()
            .find(|store| store.client_address == client_address)
            .expect("empty store must register its current address");
        assert_ne!(store.store_id, owner);
        if let Some(previous) = identity {
            assert_eq!(store.store_id, previous);
        }
        identity = Some(store.store_id);
        let region = view.routes[0].region.as_ref().unwrap();
        assert_eq!(region.region_id, region_id);
        assert_eq!(region.peers.len(), 1);
        assert_eq!(region.peers[0].store_id, owner);
        let _ = shutdown.send(());
        serving.await.unwrap().unwrap();
        let (_, _, persisted) = open_node_storage(&config);
        let meta = persisted.unwrap();
        assert_eq!(meta.store_id, store.store_id);
        assert!(meta.regions().is_empty());
    }
    scheduler.stop().await;
}

#[tokio::test]
async fn test_bootstrap_reuses_unfinished_store_identity() {
    let mut scheduler = SchedulerHarness::reserve(CLUSTER).await;
    scheduler.serve().await;
    let store_id = register_store(&scheduler, CLUSTER, 1).await;
    let dir = TempDir::new("bootstrap-unfinished");
    let config = server_config(
        scheduler.endpoint(),
        "127.0.0.1:0",
        "127.0.0.1:0",
        dir.path().join("data"),
        dir.path().join("snap"),
    );
    let (storage, _, _) = open_node_storage(&config);
    persist_identity(&storage, CLUSTER, store_id).unwrap();
    drop(storage);
    let node = super::bootstrap(
        config,
        "127.0.0.1:25101".parse().unwrap(),
        "127.0.0.1:25102".parse().unwrap(),
    )
    .await
    .unwrap();
    let view = scheduler_view(scheduler.address(), CLUSTER).await;
    assert!(view.bootstrapped);
    assert_eq!(node.store_meta().store_id, store_id);
    let region = node.store_meta().regions().values().next().unwrap();
    assert_eq!(region.peers[0].store_id, store_id);
    assert_eq!(
        view.routes[0].region.as_ref().unwrap().region_id,
        region.region_id
    );
    drop(node);
    scheduler.stop().await;
}

#[tokio::test]
async fn test_bootstrap_rejects_regions_without_scheduler_bootstrap() {
    let mut scheduler = SchedulerHarness::reserve(CLUSTER).await;
    scheduler.serve().await;
    let store_id = register_store(&scheduler, CLUSTER, 1).await;
    let before = scheduler_view(scheduler.address(), CLUSTER).await;
    let dir = TempDir::new("bootstrap-conflicting-regions");
    let config = server_config(
        scheduler.endpoint(),
        "127.0.0.1:0",
        "127.0.0.1:0",
        dir.path().join("data"),
        dir.path().join("snap"),
    );
    let mut meta = StoreMeta::new(CLUSTER, store_id);
    let mut region = restart_store_meta()
        .regions()
        .values()
        .next()
        .unwrap()
        .clone();
    region.peers[0].store_id = store_id;
    meta.add_region(region);
    let (storage, _, _) = open_node_storage(&config);
    persist_identity(&storage, CLUSTER, store_id).unwrap();
    persist_regions(&storage, meta.regions()).unwrap();
    drop(storage);
    let result = super::bootstrap(
        config,
        "127.0.0.1:25101".parse().unwrap(),
        "127.0.0.1:25102".parse().unwrap(),
    )
    .await;
    assert!(result.is_err());
    let after = scheduler_view(scheduler.address(), CLUSTER).await;
    assert!(!after.bootstrapped);
    assert_eq!(after.stores, before.stores);
    scheduler.stop().await;
}

#[tokio::test]
async fn test_start_dynamic_peer_port() {
    let mut scheduler = SchedulerHarness::reserve(CLUSTER).await;
    scheduler.serve().await;
    let dir = TempDir::new("bootstrap-peer-dynamic");
    let config = server_config(
        scheduler.endpoint(),
        "127.0.0.1:0",
        "127.0.0.1:0",
        dir.path().join("data"),
        dir.path().join("snap"),
    );
    let server = crate::Server::bind(config).unwrap();
    let client_port = server.client_addr().port();
    let (shutdown, receiver) = oneshot::channel();
    let mut serving = tokio::spawn(server.run(async move {
        let _ = receiver.await;
    }));
    wait_until_bootstrapped(scheduler.address()).await;

    let view = scheduler_view(scheduler.address(), CLUSTER).await;
    assert_eq!(view.stores.len(), 1);
    let store = &view.stores[0];
    let peer_port: u16 = store
        .peer_address
        .rsplit_once(':')
        .expect("peer address carries a port")
        .1
        .parse()
        .expect("peer address carries a numeric port");
    assert_ne!(peer_port, 0);
    assert_ne!(peer_port, client_port);
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        loop {
            if serving.is_finished() {
                panic!(
                    "server exited before peer connection: {:?}",
                    (&mut serving).await
                );
            }
            match tokio::net::TcpStream::connect(("127.0.0.1", peer_port)).await {
                Ok(_) => break,
                Err(_) => tokio::task::yield_now().await,
            }
        }
    })
    .await
    .expect("the peer listener must serve once the node is assembled");
    let _ = shutdown.send(());
    serving.await.unwrap().unwrap();
    scheduler.stop().await;
}

const RESTART_REGION: u64 = 4101;
const RESTART_PEER: u64 = 4102;
const RESTART_STORE: u64 = 4103;
const RESTART_KEY: &[u8] = b"/registry/pods/default/pod-a";

fn restart_config(data_dir: PathBuf, snap_dir: PathBuf, peer_address: String) -> Config {
    server_config(
        "127.0.0.1:1".parse().unwrap(),
        "127.0.0.1:0",
        &peer_address,
        data_dir,
        snap_dir,
    )
}

fn restart_store_meta() -> StoreMeta {
    let mut store_meta = StoreMeta::new(CLUSTER, RESTART_STORE);
    store_meta.add_region(crate::command::Region {
        region_id: RESTART_REGION,
        range: crate::command::Interval {
            start_key: Bytes::from_static(REGISTRY_START),
            end_key: Bytes::from_static(REGISTRY_END),
        },
        epoch: RegionEpoch::default(),
        peers: vec![crate::command::Peer {
            peer_id: RESTART_PEER,
            store_id: RESTART_STORE,
        }],
    });
    store_meta
}

fn route(region_id: u64) -> RegionContext {
    RegionContext {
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

    let config = restart_config(data_dir.clone(), snap_dir.clone(), peer_address.clone());
    let (storage, snapshots, empty) = open_node_storage(&config);
    assert!(empty.is_none());
    let store_meta = restart_store_meta();
    persist_identity(&storage, CLUSTER, RESTART_STORE).unwrap();
    persist_regions(&storage, store_meta.regions()).unwrap();
    let (scheduler, revision_rx, address_rx) = crate::context::test_scheduler_ports();
    let node = Arc::new(NodeStorage::new(
        Arc::new(NodeContext {
            config,
            store_meta,
            scheduler,
        }),
        storage,
        snapshots,
        tso.heartbeats(),
        tso.scheduler(),
        crate::command::Store {
            store_id: RESTART_STORE,
            client_address: String::from("127.0.0.1:0"),
            peer_address: String::from("127.0.0.1:0"),
        },
        crate::node::SchedulerPorts {
            revisions: revision_rx,
            addresses: address_rx,
        },
    ));
    let listener = socket.listen(crate::server::LISTEN_BACKLOG).unwrap();
    let peer_server = crate::server::PeerServer::serve(listener, Arc::clone(&node));
    node.start().await.unwrap();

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

    node.begin_stop();
    let (shutdown, task) = peer_server.into_parts();
    node.stop().await.unwrap();
    drop(shutdown);
    task.await.unwrap().unwrap();
    node.finish_stop();
    drop(node);

    let rebound = tokio::net::TcpSocket::new_v4().unwrap();
    rebound.set_reuseaddr(true).unwrap();
    rebound.bind(peer_local).unwrap();

    let config = restart_config(data_dir, snap_dir, peer_address);
    let (storage, snapshots, restored) = open_node_storage(&config);
    let store_meta = restored.expect("current store metadata must recover");
    assert_eq!(store_meta.local_peer(RESTART_REGION).peer_id, RESTART_PEER);
    let (scheduler, revision_rx, address_rx) = crate::context::test_scheduler_ports();
    let node = Arc::new(NodeStorage::new(
        Arc::new(NodeContext {
            config,
            store_meta,
            scheduler,
        }),
        storage,
        snapshots,
        tso.heartbeats(),
        tso.scheduler(),
        crate::command::Store {
            store_id: RESTART_STORE,
            client_address: String::from("127.0.0.1:0"),
            peer_address: String::from("127.0.0.1:0"),
        },
        crate::node::SchedulerPorts {
            revisions: revision_rx,
            addresses: address_rx,
        },
    ));
    let listener = rebound.listen(crate::server::LISTEN_BACKLOG).unwrap();
    let peer_server = crate::server::PeerServer::serve(listener, Arc::clone(&node));
    node.start().await.unwrap();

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

    node.begin_stop();
    tso.close().await;
    let (shutdown, task) = peer_server.into_parts();
    node.stop().await.unwrap();
    drop(shutdown);
    task.await.unwrap().unwrap();
    node.finish_stop();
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
