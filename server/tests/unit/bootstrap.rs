use std::collections::BTreeMap;

use bytes::Bytes;
use kubemeta_proto::kubemeta as native;

use super::test_support::server_config;
use super::{BootstrapError, bootstrap_topology, join_topology, start};
use crate::PeerNode;
use crate::config::{ClusterConfig, Config};
use crate::scheduler::test_support::{
    Proxy, SchedulerHarness, TempDir, scheduler_client, scheduler_view,
};
use crate::scheduler::{Client, ControlPlaneOperation, Error as SchedulerError};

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
            "get_all_stores",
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
async fn test_peer_url_port_zero_with_fixed_peer_listener_rejected() {
    let dir = TempDir::new("bootstrap-peer-port");
    let config = Config::new_cluster(
        crate::config::NetworkConfig {
            client_listen_address: "127.0.0.1:0".parse().unwrap(),
            client_url: String::from("http://127.0.0.1:0"),
            peer_listen_address: "127.0.0.1:2381".parse().unwrap(),
            peer_url: String::from("http://127.0.0.1:0"),
        },
        String::from("http://127.0.0.1:2380"),
        ClusterConfig {
            replicas: 1,
            bootstrap: true,
        },
        dir.path().join("data"),
        dir.path().join("snap"),
    );
    match start(config).await {
        Ok(_) => panic!("peer url port 0 with a fixed peer listener must be rejected"),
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
async fn test_bootstrap_rejects_extra_stores() {
    let mut scheduler = SchedulerHarness::reserve(CLUSTER).await;
    scheduler.serve().await;
    register_store(&scheduler, CLUSTER, 1).await;
    let dir = TempDir::new("bootstrap-extra");
    let config = server_config(
        scheduler.endpoint(),
        "http://127.0.0.1:0",
        "http://127.0.0.1:2381",
        dir.path().join("data"),
        dir.path().join("snap"),
    );
    match start(config).await {
        Ok(_) => panic!("more stores than replicas must fail topology assembly"),
        Err(BootstrapError::Topology { .. }) => {}
        Err(other) => panic!("expected a topology error, got {other}"),
    }
    let view = scheduler_view(scheduler.address(), CLUSTER).await;
    assert!(!view.bootstrapped);
    assert_eq!(view.stores.len(), 2);
    scheduler.stop().await;
}

async fn start_three_stores(scheduler: &SchedulerHarness) -> (Vec<crate::Server>, Vec<TempDir>) {
    let directories: Vec<_> = (0..3).map(|_| TempDir::new("bootstrap-live-n3")).collect();
    let mut configs = Vec::new();
    for (index, directory) in directories.iter().enumerate() {
        let mut config = Config::new_cluster(
            crate::config::NetworkConfig {
                client_listen_address: "127.0.0.1:0".parse().unwrap(),
                client_url: "http://127.0.0.1:0".to_owned(),
                peer_listen_address: "127.0.0.1:0".parse().unwrap(),
                peer_url: "http://127.0.0.1:0".to_owned(),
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
    let bootstrap_config = configs.next().unwrap();
    let bootstrap = tokio::spawn(start(bootstrap_config));
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        loop {
            let view = scheduler_view(scheduler.address(), CLUSTER).await;
            if view.stores.len() == 1 {
                assert!(!view.bootstrapped);
                assert!(!bootstrap.is_finished());
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    let mut joins = tokio::task::JoinSet::new();
    for config in configs {
        joins.spawn(start(config));
    }
    let mut servers = vec![bootstrap.await.unwrap().unwrap()];
    while let Some(server) = joins.join_next().await {
        servers.push(server.unwrap().unwrap());
    }
    (servers, directories)
}

async fn stop_three_stores(servers: Vec<crate::Server>) {
    for server in servers {
        tokio::time::timeout(std::time::Duration::from_secs(5), server.serve(async {}))
            .await
            .unwrap()
            .unwrap();
    }
}

#[tokio::test]
async fn test_bootstrap_waits_for_all_stores_and_pairs_peers() {
    let mut scheduler = SchedulerHarness::reserve(CLUSTER).await;
    scheduler.serve().await;
    let (servers, _directories) = start_three_stores(&scheduler).await;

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
    stop_three_stores(servers).await;
    scheduler.stop().await;
}

#[tokio::test]
async fn test_bootstrap_times_out_when_stores_are_missing() {
    let mut scheduler = SchedulerHarness::reserve(CLUSTER).await;
    scheduler.serve().await;
    let dir = TempDir::new("bootstrap-missing");
    let config = Config::new_cluster(
        crate::config::NetworkConfig {
            client_listen_address: "127.0.0.1:0".parse().unwrap(),
            client_url: String::from("http://127.0.0.1:0"),
            peer_listen_address: "127.0.0.1:0".parse().unwrap(),
            peer_url: String::from("http://127.0.0.1:0"),
        },
        scheduler.endpoint(),
        ClusterConfig {
            replicas: 3,
            bootstrap: true,
        },
        dir.path().join("data"),
        dir.path().join("snap"),
    );
    match start(config).await {
        Ok(_) => panic!("fewer stores than replicas must fail the bounded wait"),
        Err(BootstrapError::Topology { .. }) => {}
        Err(other) => panic!("expected a topology error, got {other}"),
    }
    let view = scheduler_view(scheduler.address(), CLUSTER).await;
    assert!(!view.bootstrapped);
    assert_eq!(view.stores.len(), 1);
    scheduler.stop().await;
}

#[tokio::test]
async fn test_join_discovers_the_bootstrap_record() {
    let mut scheduler = SchedulerHarness::reserve(CLUSTER).await;
    scheduler.serve().await;
    let (servers, _directories) = start_three_stores(&scheduler).await;

    let view = scheduler_view(scheduler.address(), CLUSTER).await;
    let region = view.routes[0]
        .region
        .as_ref()
        .expect("route carries the region");
    let urls: BTreeMap<u64, String> = view
        .stores
        .iter()
        .map(|store| (store.store_id, store.peer_url.clone()))
        .collect();
    let expected: BTreeMap<u64, PeerNode> = region
        .peers
        .iter()
        .map(|peer| {
            (
                peer.peer_id,
                PeerNode {
                    store_id: peer.store_id,
                    peer_url: urls[&peer.store_id].clone(),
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
    stop_three_stores(servers).await;
    scheduler.stop().await;
}

#[tokio::test]
async fn test_join_single_replica() {
    let mut scheduler = SchedulerHarness::reserve(CLUSTER).await;
    scheduler.serve().await;
    let dir = TempDir::new("join-n1");
    let config = server_config(
        scheduler.endpoint(),
        "http://127.0.0.1:0",
        "http://127.0.0.1:2381",
        dir.path().join("data"),
        dir.path().join("snap"),
    );
    start(config).await.unwrap();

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
                peer_url: view.stores[0].peer_url.clone(),
            }
        )])
    );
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
    let urls: BTreeMap<u64, String> = view
        .stores
        .iter()
        .map(|store| (store.store_id, store.peer_url.clone()))
        .collect();
    let expected: BTreeMap<u64, PeerNode> = region
        .peers
        .iter()
        .map(|peer| {
            (
                peer.peer_id,
                PeerNode {
                    store_id: peer.store_id,
                    peer_url: urls[&peer.store_id].clone(),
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
            client_listen_address: "127.0.0.1:0".parse().unwrap(),
            client_url: String::from("http://127.0.0.1:0"),
            peer_listen_address: "127.0.0.1:0".parse().unwrap(),
            peer_url: String::from("http://127.0.0.1:0"),
        },
        scheduler.endpoint(),
        ClusterConfig {
            replicas: 1,
            bootstrap: true,
        },
        dir.path().join("data"),
        dir.path().join("snap"),
    );
    let server = start(config).await.unwrap();
    let client_port = server.client_addr().port();

    let view = scheduler_view(scheduler.address(), CLUSTER).await;
    assert_eq!(view.stores.len(), 1);
    let store = &view.stores[0];
    assert_eq!(store.client_url, format!("http://127.0.0.1:{client_port}"));
    let peer_port: u16 = store
        .peer_url
        .rsplit_once(':')
        .expect("peer url carries a port")
        .1
        .parse()
        .expect("peer url carries a numeric port");
    assert_ne!(peer_port, 0);
    assert_ne!(peer_port, client_port);
    assert!(
        tokio::net::TcpStream::connect(("127.0.0.1", peer_port))
            .await
            .is_ok(),
        "the peer listener must serve once the node is assembled"
    );
    scheduler.stop().await;
}

#[tokio::test]
async fn test_peer_bind_failure_precedes_scheduler_effects() {
    let mut scheduler = SchedulerHarness::reserve(CLUSTER).await;
    scheduler.serve().await;
    let proxy = Proxy::new(&scheduler.endpoint());
    let (address, _proxying) = proxy.served().await;
    let blocker = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let blocked = blocker.local_addr().unwrap();
    let dir = TempDir::new("bootstrap-peer-bind");
    let config = Config::new_cluster(
        crate::config::NetworkConfig {
            client_listen_address: "127.0.0.1:0".parse().unwrap(),
            client_url: String::from("http://127.0.0.1:0"),
            peer_listen_address: blocked,
            peer_url: String::from("http://127.0.0.1:2381"),
        },
        format!("http://{address}"),
        ClusterConfig {
            replicas: 1,
            bootstrap: true,
        },
        dir.path().join("data"),
        dir.path().join("snap"),
    );
    match start(config).await {
        Ok(_) => panic!("occupied peer address must be rejected"),
        Err(BootstrapError::BindPeer { address, source }) => {
            assert_eq!(address, blocked);
            assert_eq!(source.kind(), std::io::ErrorKind::AddrInUse);
        }
        Err(other) => panic!("expected a peer bind error, got {other}"),
    }
    assert!(proxy.calls().is_empty());
    scheduler.stop().await;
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
                client_url: format!("http://127.0.0.1:241{tag}0"),
                peer_url: format!("http://127.0.0.1:242{tag}0"),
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
