use std::collections::BTreeMap;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use kubemeta_proto::kubemeta as native;
use tokio::net::{TcpSocket, TcpStream};
use tokio::sync::oneshot;

use super::{HeartbeatConfig, is_heartbeat_leader, listener_gate_open};
use crate::bootstrap::test_support::server_config;
use crate::command::{
    CommandMeta, PutCommand, RegionEpoch, TxnCommand, TxnFailure, TxnOption, TxnSuccess,
};
use crate::config::ClusterConfig;
use crate::node::test_support::{configs, tso_fixture, unique_dir};
use crate::node::{HeartbeatPeer, NodeStorage, RegionMeta, StoreMeta};
use crate::raft::{PeerNode, SharedStorage};
use crate::scheduler::test_support::{Proxy, SchedulerHarness, TempDir, scheduler_view};
use crate::server::PeerServer;
use crate::server::test_support::{serve_three_stores, stop_three_stores, wait_for_route_leader};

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
    let served = scheduler_view(scheduler.address(), CLUSTER).await;
    let route = &served.routes[0];
    assert_eq!(
        route.leader,
        Some(native::Peer { peer_id, store_id }),
        "the leader-only region heartbeat must record the leader in the scheduler"
    );
    assert!(route.leader_term.unwrap() >= 1);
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

async fn formation_store(
    peer_id: u64,
    peers: &BTreeMap<u64, PeerNode>,
    socket: tokio::net::TcpSocket,
) -> (
    Arc<NodeStorage>,
    crate::node::test_support::TsoFixture,
    crate::server::PeerServer,
) {
    let mut config = configs();
    config.cluster = ClusterConfig {
        replicas: peers.len().try_into().unwrap(),
        bootstrap: peer_id == 1,
    };
    let mut store_meta = StoreMeta::new(CLUSTER, peer_id * 10);
    store_meta.add_region(
        1,
        RegionMeta::with_peers(
            Bytes::from_static(b"/registry/"),
            Bytes::from_static(b"/registry0"),
            peer_id,
            peers.clone(),
        ),
    );
    let ctx = Arc::new(crate::node::GlobalCtx { config, store_meta });
    let storage = SharedStorage::open(&unique_dir("gate-formation")).unwrap();
    let tso = tso_fixture(CLUSTER).await;
    let node = Arc::new(NodeStorage::new(Arc::clone(&ctx), storage, tso.client()));
    let listener = socket.listen(crate::server::LISTEN_BACKLOG).unwrap();
    let peer_server = PeerServer::serve(listener, Arc::clone(&node));
    (node, tso, peer_server)
}

async fn two_voter_formation() -> (
    (
        Arc<NodeStorage>,
        crate::node::test_support::TsoFixture,
        crate::server::PeerServer,
    ),
    (
        Arc<NodeStorage>,
        crate::node::test_support::TsoFixture,
        crate::server::PeerServer,
    ),
) {
    let mut sockets = Vec::new();
    for _ in 0..2 {
        let socket = TcpSocket::new_v4().unwrap();
        socket
            .bind(SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0))
            .unwrap();
        sockets.push(socket);
    }
    let peers: BTreeMap<u64, PeerNode> = sockets
        .iter()
        .enumerate()
        .map(|(index, socket)| {
            (
                index as u64 + 1,
                PeerNode {
                    store_id: (index as u64 + 1) * 10,
                    peer_url: format!("http://{}", socket.local_addr().unwrap()),
                },
            )
        })
        .collect();
    let first = formation_store(1, &peers, sockets.remove(0)).await;
    let second = formation_store(2, &peers, sockets.remove(0)).await;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    let join = {
        let peer = second.0.create_peer(1).await.unwrap();
        let node = Arc::clone(&second.0);
        tokio::spawn(async move {
            peer.start(deadline).await.unwrap();
            node.add_peer(&peer);
        })
    };
    let leader = first.0.create_peer(1).await.unwrap();
    leader.start(deadline).await.unwrap();
    first.0.add_peer(&leader);
    join.await.unwrap();
    (first, second)
}

async fn stop_formation(
    stores: Vec<(
        Arc<NodeStorage>,
        crate::node::test_support::TsoFixture,
        crate::server::PeerServer,
    )>,
) {
    for (node, tso, peer_server) in stores {
        node.raft_group(1).unwrap().raft().shutdown().await.unwrap();
        let (shutdown, task) = peer_server.into_parts();
        drop(shutdown);
        task.await.unwrap().unwrap();
        tso.close().await;
    }
}

#[tokio::test]
async fn test_listener_gate_transitions_on_real_raft_states() {
    let (first, second) = two_voter_formation().await;
    let leader_snapshot = first.0.heartbeat_snapshot(1);
    let follower_snapshot = second.0.heartbeat_snapshot(1);

    assert_eq!(leader_snapshot.leader_id, Some(1));
    assert_eq!(follower_snapshot.leader_id, Some(1));
    assert_eq!(leader_snapshot.leader_store_id, Some(10));
    assert_eq!(follower_snapshot.leader_store_id, Some(10));
    assert_eq!(
        leader_snapshot.peers,
        vec![
            HeartbeatPeer {
                peer_id: 1,
                store_id: 10,
            },
            HeartbeatPeer {
                peer_id: 2,
                store_id: 20,
            },
        ]
    );
    assert_eq!(
        leader_snapshot
            .progress
            .iter()
            .map(|progress| progress.peer_id)
            .collect::<Vec<_>>(),
        vec![2]
    );
    assert!(leader_snapshot.progress[0].matched_index.is_some());
    assert!(follower_snapshot.progress.is_empty());

    assert!(is_heartbeat_leader(&leader_snapshot));
    assert!(!listener_gate_open(&leader_snapshot, false));
    assert!(listener_gate_open(&leader_snapshot, true));
    assert!(!is_heartbeat_leader(&follower_snapshot));
    assert!(listener_gate_open(&follower_snapshot, false));

    stop_formation(vec![first, second]).await;
}

fn put_txn(key: &[u8], value: &[u8]) -> TxnCommand {
    TxnCommand {
        key: Bytes::copy_from_slice(key),
        option: TxnOption::IfModRevision(0),
        success: TxnSuccess::Put(PutCommand {
            value: Bytes::copy_from_slice(value),
            lease_id: 0,
        }),
        failure: TxnFailure::ReadCurrent,
    }
}

#[tokio::test]
async fn test_region_heartbeats_are_leader_only_with_full_state() {
    let mut scheduler = SchedulerHarness::reserve(CLUSTER).await;
    scheduler.serve().await;
    let proxy = Proxy::new(&scheduler.endpoint());
    let (address, _proxying) = proxy.served().await;
    let (stores, _directories, servings) =
        serve_three_stores(address, Duration::from_millis(20)).await;
    for store in &stores {
        wait_until_listening(store.client_addr).await;
    }

    let (leader_peer, leader_term) = wait_for_route_leader(scheduler.address(), None).await;
    let leader_index = stores
        .iter()
        .position(|store| store.peer_id == leader_peer.peer_id)
        .unwrap();
    assert!(leader_term >= 1);
    assert_eq!(
        leader_index, 0,
        "the bootstrap store carries the first leader"
    );

    let requests = proxy.region_heartbeat_requests();
    assert!(
        !requests.is_empty(),
        "the leader must send region heartbeats"
    );
    for request in &requests {
        assert_eq!(
            request.leader,
            Some(native::Peer {
                peer_id: leader_peer.peer_id,
                store_id: leader_peer.store_id,
            }),
            "only the current leader may send region heartbeats"
        );
    }

    let leader = &stores[leader_index];
    let follower = stores
        .iter()
        .find(|store| store.peer_id != leader_peer.peer_id)
        .unwrap();
    let route = CommandMeta {
        region_id: leader.region_id,
        epoch: RegionEpoch::initial(),
    };
    let log_index = leader
        .node
        .heartbeat_snapshot(leader.region_id)
        .leader_last_log_index
        .unwrap();
    for _ in 0..=log_index {
        assert!(matches!(
            follower
                .node
                .txn(route, put_txn(b"/registry/pods/default/rejected", b"x"))
                .await,
            Err(crate::peer::PeerError::NotLeader { .. })
        ));
    }
    let write = leader
        .node
        .txn(
            CommandMeta {
                region_id: leader.region_id,
                epoch: RegionEpoch::initial(),
            },
            put_txn(b"/registry/pods/default/p", b"v"),
        )
        .await
        .unwrap();
    let carried = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let matching = proxy
                .region_heartbeat_requests()
                .into_iter()
                .filter(|request| request.watermark == write.revision)
                .collect::<Vec<_>>();
            if let Some(request) = matching.into_iter().next_back() {
                return request;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the leader heartbeat must carry the applied watermark");
    assert_eq!(carried.watermark, write.revision);
    assert_ne!(
        u64::try_from(carried.watermark).unwrap(),
        carried.leader_last_log_index.unwrap()
    );

    let region = carried.region.expect("heartbeat carries the region");
    let view = scheduler_view(scheduler.address(), CLUSTER).await;
    let recorded = view.routes[0]
        .region
        .as_ref()
        .expect("route carries the region");
    assert_eq!(region.peers, recorded.peers);
    let peer_ids: Vec<u64> = region.peers.iter().map(|peer| peer.peer_id).collect();
    let mut sorted = peer_ids.clone();
    sorted.sort_unstable();
    assert_eq!(
        peer_ids, sorted,
        "heartbeat peers are normalized by peer id"
    );
    assert_eq!(region.peers.len(), 3);
    assert_eq!(
        carried.leader,
        Some(native::Peer {
            peer_id: leader_peer.peer_id,
            store_id: leader_peer.store_id,
        })
    );
    let progress_ids: Vec<u64> = carried
        .progress
        .iter()
        .map(|progress| progress.peer_id)
        .collect();
    assert_eq!(
        progress_ids.len(),
        2,
        "progress covers the replication targets"
    );
    assert!(!progress_ids.contains(&leader_peer.peer_id));
    for progress in &carried.progress {
        let matched = progress.matched_index.expect("targets have matched logs");
        assert!(matched >= 1);
    }

    stop_three_stores(servings).await;
    scheduler.stop().await;
}

#[tokio::test]
async fn test_leadership_switch_reports_from_the_new_leader() {
    let mut scheduler = SchedulerHarness::reserve(CLUSTER).await;
    scheduler.serve().await;
    let proxy = Proxy::new(&scheduler.endpoint());
    let (address, _proxying) = proxy.served().await;
    let (stores, _directories, servings) =
        serve_three_stores(address, Duration::from_secs(60)).await;
    for store in &stores {
        wait_until_listening(store.client_addr).await;
    }
    let (old_leader, old_term) = wait_for_route_leader(scheduler.address(), None).await;
    let old_index = stores
        .iter()
        .position(|store| store.peer_id == old_leader.peer_id)
        .unwrap();
    let old_node = Arc::clone(&stores[old_index].node);
    let old_region = stores[old_index].region_id;
    let (started, waiting) = oneshot::channel();
    let guard = tokio::spawn(async move {
        super::guarded_by_leadership(&old_node, old_region, async {
            let _ = started.send(());
            std::future::pending::<()>().await
        })
        .await
    });
    waiting.await.unwrap();

    let challenger_index = (old_index + 1) % stores.len();
    let challenger = &stores[challenger_index];
    challenger
        .node
        .raft_group(challenger.region_id)
        .unwrap()
        .raft()
        .trigger()
        .elect()
        .await
        .unwrap();
    stores[old_index]
        .node
        .raft_group(old_region)
        .unwrap()
        .raft()
        .wait(Some(Duration::from_secs(15)))
        .metrics(
            |metrics| metrics.current_leader != Some(old_leader.peer_id),
            "the old leader observes its loss of leadership",
        )
        .await
        .unwrap();
    let released = tokio::time::timeout(Duration::from_millis(1500), guard)
        .await
        .expect("the one-second role guard must release a pending operation")
        .unwrap();
    assert!(matches!(released, super::LeaderGuarded::LostLeadership));
    let lost = stores[old_index].node.heartbeat_snapshot(old_region);
    assert!(!is_heartbeat_leader(&lost));
    assert!(listener_gate_open(&lost, false));

    let (new_leader, new_term) =
        wait_for_route_leader(scheduler.address(), Some(old_leader.peer_id)).await;
    assert!(new_term > old_term);
    assert_ne!(new_leader.peer_id, old_leader.peer_id);
    let reported = proxy
        .region_heartbeat_requests()
        .into_iter()
        .filter(|request| {
            request
                .leader
                .as_ref()
                .is_some_and(|leader| leader.peer_id == new_leader.peer_id)
        })
        .last()
        .expect("the new leader must report after the switch");
    assert!(reported.leader_term > old_term);
    let new_store = stores
        .iter()
        .find(|store| store.peer_id == new_leader.peer_id)
        .unwrap();
    assert_eq!(new_store.node.store_meta().store_id, new_leader.store_id);
    let snapshot = new_store.node.heartbeat_snapshot(new_store.region_id);
    assert_eq!(snapshot.leader_id, Some(new_leader.peer_id));
    assert!(
        !snapshot
            .progress
            .iter()
            .any(|progress| progress.peer_id == new_leader.peer_id)
    );
    for (store, serving) in stores.iter().zip(&servings) {
        assert!(!serving.task.is_finished());
        assert!(TcpStream::connect(store.client_addr).await.is_ok());
        store
            .node
            .raft_group(store.region_id)
            .unwrap()
            .raft()
            .wait(Some(Duration::from_secs(5)))
            .current_leader(
                new_leader.peer_id,
                "all live members observe the actual elected leader",
            )
            .await
            .unwrap();
    }

    stop_three_stores(servings).await;
    scheduler.stop().await;
}
