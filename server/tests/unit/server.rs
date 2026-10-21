use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use kubemeta_proto::kubemeta as native;
use kubemeta_proto::kubemeta::cas_condition::Kind as ConditionKind;
use kubemeta_proto::kubemeta::cas_mutation::Kind as MutationKind;
use kubemeta_proto::kubemeta::error::Kind as ErrorKind;
use kubemeta_proto::kubemeta::kv_client::KvClient;
use kubemeta_proto::kubemeta::{
    CasCondition, CasMutation, CasRequest, RegionContext, RegionEpoch as WireRegionEpoch,
    RequestHeader,
};
use tokio::net::TcpStream;
use tokio::sync::oneshot;
use tonic::transport::{Channel, Endpoint};

use super::{
    BindErrorSource, HeartbeatConfig, RunError, RunFailure, finalize_stop, is_heartbeat_leader,
    listener_gate_open, run_failure_with_cleanup,
};
use crate::bootstrap::test_support::server_config;
use crate::config::{ClusterConfig, Config};
use crate::peer::HeartbeatPeer;
use crate::scheduler::test_support::{Proxy, SchedulerHarness, TempDir, scheduler_view};
use crate::server::test_support::{
    formed_nodes, serve_three_stores, stop_three_stores, wait_for_route_leader,
};

const CLUSTER: u64 = 73;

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
    let mut config = server_config(
        format!("{address}"),
        "127.0.0.1:0",
        "127.0.0.1:0",
        dir.path().join("data"),
        dir.path().join("snap"),
    );
    config.scheduler.store_heartbeat_interval_ms = 20;
    config.scheduler.region_heartbeat_interval_ms = 20;
    let server = crate::Server::bind(config).unwrap();
    let client_addr = server.client_addr();
    let (shutdown, receiver) = oneshot::channel();
    let serving = tokio::spawn(server.run(async move {
        let _ = receiver.await;
    }));

    assert!(
        TcpStream::connect(client_addr).await.is_err(),
        "client endpoint must not listen before the first region heartbeat ack"
    );
    wait_until_listening(client_addr, Duration::from_secs(30)).await;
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
    let mut config = server_config(
        format!("{address}"),
        "127.0.0.1:0",
        "127.0.0.1:0",
        dir.path().join("data"),
        dir.path().join("snap"),
    );
    config.scheduler.store_heartbeat_interval_ms = 20;
    config.scheduler.region_heartbeat_interval_ms = 20;
    let server = crate::Server::bind(config).unwrap();
    let heartbeats = HeartbeatConfig::new(Duration::from_secs(10), Duration::from_secs(60));
    let client_addr = server.client_addr();
    let (shutdown, receiver) = oneshot::channel::<()>();
    let serving = tokio::spawn(server.run(async move {
        let _ = receiver.await;
    }));
    wait_until_listening(client_addr, Duration::from_secs(30)).await;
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
    let mut config = server_config(
        format!("{address}"),
        "127.0.0.1:0",
        "127.0.0.1:0",
        dir.path().join("data"),
        dir.path().join("snap"),
    );
    config.scheduler.store_heartbeat_interval_ms = 20;
    config.scheduler.region_heartbeat_interval_ms = 20;
    let store_interval = Duration::from_millis(config.scheduler.store_heartbeat_interval_ms);
    let server = crate::Server::bind(config).unwrap();
    let client_addr = server.client_addr();
    let (shutdown, receiver) = oneshot::channel();
    let serving = tokio::spawn(server.run(async move {
        let _ = receiver.await;
    }));
    wait_until_listening(client_addr, Duration::from_secs(5)).await;
    let before = wait_until_store_heartbeat(&proxy).await;

    let _ = shutdown.send(());
    serving.await.unwrap().unwrap();
    let after = proxy.store_heartbeats();
    let streams_after = proxy.region_heartbeat_streams();
    assert!(after >= before);
    assert!(streams_after >= 1);

    tokio::time::sleep(store_interval * 4).await;
    assert_eq!(proxy.store_heartbeats(), after);
    assert_eq!(proxy.region_heartbeat_streams(), streams_after);
    scheduler.stop().await;
}

#[tokio::test]
async fn test_https_schemes_are_rejected() {
    let cases = [
        (
            "scheduler_endpoint",
            "127.0.0.1:0",
            "127.0.0.1:0",
            "https://127.0.0.1:2380",
        ),
        (
            "client_address",
            "https://127.0.0.1:0",
            "127.0.0.1:0",
            "127.0.0.1:2380",
        ),
        (
            "peer_address",
            "127.0.0.1:0",
            "https://127.0.0.1:0",
            "127.0.0.1:2380",
        ),
    ];
    for (expected, client_address, peer_address, scheduler_endpoint) in cases {
        let dir = TempDir::new("bootstrap-https");
        let config = server_config(
            String::from(scheduler_endpoint),
            client_address,
            peer_address,
            dir.path().join("data"),
            dir.path().join("snap"),
        );
        match crate::Server::bind(config) {
            Ok(_) => panic!("https {expected} must be rejected"),
            Err(error) => match error.source {
                BindErrorSource::Network { field, .. } => assert_eq!(field, expected),
                other => panic!("expected a network config error for {expected}, got {other:?}"),
            },
        }
    }
}

#[tokio::test]
async fn test_invalid_scheduler_address_is_rejected() {
    let dir = TempDir::new("bootstrap-endpoint");
    let config = server_config(
        String::from("127.0.0.1:2380 x"),
        "127.0.0.1:0",
        "127.0.0.1:0",
        dir.path().join("data"),
        dir.path().join("snap"),
    );
    match crate::Server::bind(config) {
        Ok(_) => panic!("an invalid scheduler address must fail"),
        Err(error) => match error.source {
            BindErrorSource::Network { field, .. } => assert_eq!(field, "scheduler_endpoint"),
            other => panic!("expected a network config error, got {other:?}"),
        },
    }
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
            client_address: String::from("127.0.0.1:0"),
            peer_address: blocked.to_string(),
        },
        address.to_string(),
        ClusterConfig {
            replicas: 1,
            bootstrap: true,
        },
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
    assert!(proxy.calls().is_empty());
    scheduler.stop().await;
}

#[tokio::test]
async fn test_listener_gate_transitions_on_real_raft_states() {
    let cluster = formed_nodes(2).await;
    let leader_snapshot = cluster.nodes[0].node.heartbeat_snapshot(1);
    let follower_snapshot = cluster.nodes[1].node.heartbeat_snapshot(1);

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

    cluster.stop().await;
}

#[tokio::test]
async fn test_role_guard_releases_when_leadership_moves() {
    let cluster = formed_nodes(2).await;
    let old_node = Arc::clone(&cluster.nodes[0].node);
    let (started, waiting) = oneshot::channel();
    let mut guard = tokio::spawn(async move {
        super::guarded_by_leadership(&old_node, 1, async {
            let _ = started.send(());
            std::future::pending::<()>().await
        })
        .await
    });
    waiting.await.unwrap();

    let released = tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            cluster.nodes[1]
                .node
                .registered_raft_group_for_test(1)
                .unwrap()
                .raft_for_test()
                .trigger()
                .elect()
                .await
                .unwrap();
            let observed = cluster.nodes[0]
                .node
                .registered_raft_group_for_test(1)
                .unwrap()
                .raft_for_test()
                .wait(Some(Duration::from_secs(5)))
                .metrics(
                    |metrics| metrics.current_leader == Some(2),
                    "the old leader observes peer 2 as the new leader",
                )
                .await
                .is_ok();
            if !observed {
                continue;
            }
            if let Ok(released) = tokio::time::timeout(Duration::from_secs(3), &mut guard).await {
                break released.unwrap();
            }
        }
    })
    .await
    .expect("the role guard must release on a leadership-change tick");
    assert!(matches!(released, super::LeaderGuarded::LostLeadership));
    let lost = cluster.nodes[0].node.heartbeat_snapshot(1);
    assert!(!is_heartbeat_leader(&lost));
    assert!(listener_gate_open(&lost, false));

    cluster.stop().await;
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

fn rpc_create(region_id: u64, key: &[u8]) -> CasRequest {
    CasRequest {
        header: Some(header(CLUSTER)),
        context: Some(context(region_id)),
        key: Bytes::copy_from_slice(key),
        condition: Some(CasCondition {
            kind: Some(ConditionKind::ModRevision(0)),
        }),
        mutation: Some(CasMutation {
            kind: Some(MutationKind::PutValue(Bytes::from_static(b"v"))),
        }),
        failure: kubemeta_proto::kubemeta::CasFailure::Nothing as i32,
    }
}

fn rpc_error(header: Option<kubemeta_proto::kubemeta::ResponseHeader>) -> ErrorKind {
    header
        .expect("response carries a header")
        .error
        .expect("rejection carries an error")
        .kind
        .expect("typed error kind must be present")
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
async fn test_region_heartbeats_are_leader_only_with_full_state() {
    let mut scheduler = SchedulerHarness::reserve(CLUSTER).await;
    scheduler.serve().await;
    let proxy = Proxy::new(&scheduler.endpoint());
    let (address, _proxying) = proxy.served().await;
    let (stores, _directories, servings) =
        serve_three_stores(address, scheduler.address(), Duration::from_millis(20)).await;
    for store in &stores {
        wait_until_listening(store.client_addr, Duration::from_secs(5)).await;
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
    let mut leader_rpc = kv_client(leader.client_addr).await;
    let mut follower_rpc = kv_client(follower.client_addr).await;
    for _ in 0..3 {
        let rejected = follower_rpc
            .compare_and_mutate(rpc_create(
                follower.region_id,
                b"/registry/pods/default/rejected",
            ))
            .await
            .unwrap()
            .into_inner();
        assert!(rejected.execution.is_none());
        assert!(rejected.result.is_none());
        let ErrorKind::NotLeader(hint) = rpc_error(rejected.header) else {
            panic!("a follower write must return NotLeader over gRPC OK");
        };
        assert_eq!(hint.leader_peer_id, Some(leader_peer.peer_id));
        assert_eq!(hint.leader_store_id, Some(leader_peer.store_id));
    }
    let written = leader_rpc
        .compare_and_mutate(rpc_create(leader.region_id, b"/registry/pods/default/p"))
        .await
        .unwrap()
        .into_inner();
    assert!(written.header.as_ref().unwrap().error.is_none());
    let revision = written
        .execution
        .as_ref()
        .expect("an applied write carries execution metadata")
        .revision;
    let carried = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let matching = proxy
                .region_heartbeat_requests()
                .into_iter()
                .filter(|request| request.watermark == revision)
                .collect::<Vec<_>>();
            if let Some(request) = matching.into_iter().next_back() {
                return request;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the leader heartbeat must carry the applied watermark");
    assert_eq!(carried.watermark, revision);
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
    let (stores, _directories, mut servings) =
        serve_three_stores(address, scheduler.address(), Duration::from_secs(60)).await;
    for store in &stores {
        wait_until_listening(store.client_addr, Duration::from_secs(5)).await;
    }
    let (old_leader, old_term) = wait_for_route_leader(scheduler.address(), None).await;
    let old_index = stores
        .iter()
        .position(|store| store.peer_id == old_leader.peer_id)
        .unwrap();

    let mut live = stores
        .iter()
        .map(|store| store.client_addr)
        .collect::<Vec<_>>();
    let _ = live.remove(old_index);
    let old_serving = servings.remove(old_index);
    old_serving.stop().await;

    let (new_leader, new_term) =
        wait_for_route_leader(scheduler.address(), Some(old_leader.peer_id)).await;
    assert!(new_term > old_term);
    assert_ne!(new_leader.peer_id, old_leader.peer_id);
    let live_follower_peer = stores
        .iter()
        .find(|store| store.peer_id != old_leader.peer_id && store.peer_id != new_leader.peer_id)
        .map(|store| store.peer_id)
        .expect("the region keeps a live follower besides the new leader");
    let reported = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let matching = proxy
                .region_heartbeat_requests()
                .into_iter()
                .filter(|request| {
                    request
                        .leader
                        .as_ref()
                        .is_some_and(|leader| leader.peer_id == new_leader.peer_id)
                })
                .collect::<Vec<_>>();
            if let Some(reported) = matching.into_iter().next_back()
                && reported.progress.iter().any(|progress| {
                    progress.peer_id == live_follower_peer
                        && progress.matched_index.is_some_and(|matched| matched >= 1)
                })
            {
                break reported;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the new leader must report its live follower as caught up");
    assert!(reported.leader_term > old_term);
    let progress_ids: Vec<u64> = reported
        .progress
        .iter()
        .map(|progress| progress.peer_id)
        .collect();
    assert!(!progress_ids.contains(&new_leader.peer_id));
    assert_eq!(
        progress_ids.len(),
        2,
        "progress covers both remaining members, including the stopped one"
    );

    for (client_addr, serving) in live.iter().zip(&servings) {
        assert!(!serving.task.is_finished());
        assert!(TcpStream::connect(*client_addr).await.is_ok());
    }

    stop_three_stores(servings).await;
    scheduler.stop().await;
}

#[tokio::test]
async fn test_finalize_stop_skips_consumed_peer_task() {
    let fixture = crate::node::test_support::tso_fixture(CLUSTER).await;
    let config = crate::node::test_support::configs();
    let ctx = Arc::new(crate::context::NodeContext {
        config,
        store_meta: crate::context::StoreMeta::new(CLUSTER, 1),
    });
    let storage =
        crate::raft::SharedStorage::open(&ctx.config.storage.data_dir).expect("storage must open");
    let node = Arc::new(crate::node::NodeStorage::new(
        ctx,
        storage,
        fixture.client(),
    ));

    finalize_stop(&node, None, None)
        .await
        .expect("cleanup must succeed when the peer handle was already consumed");
    finalize_stop(&node, None, None)
        .await
        .expect("cleanup must stay idempotent after finish_stop");
    fixture.close().await;
}

#[test]
fn test_cleanup_failure_preserves_primary_and_cleanup_sources() {
    use std::error::Error as _;

    let combined = run_failure_with_cleanup(
        RunFailure::RegionReady,
        Err(RunFailure::ListenClient(std::io::Error::new(
            std::io::ErrorKind::BrokenPipe,
            "listener gone",
        ))),
    );
    assert!(matches!(
        run_failure_with_cleanup(RunFailure::RegionReady, Ok(())),
        RunFailure::RegionReady
    ));
    let RunFailure::Cleanup { primary, cleanup } = &combined else {
        panic!("cleanup failure must combine primary and cleanup sources");
    };
    assert!(matches!(**primary, RunFailure::RegionReady));
    assert!(matches!(**cleanup, RunFailure::ListenClient(_)));

    let error = RunError { source: combined };
    let displayed = error.to_string();
    assert!(
        displayed.contains("region heartbeat task ended"),
        "display must contain the primary failure: {displayed}"
    );
    assert!(
        displayed.contains("stop cleanup failed: listen client endpoint"),
        "display must contain the cleanup failure: {displayed}"
    );
    assert!(
        displayed.ends_with(": listener gone"),
        "display must chain the cleanup's underlying io error: {displayed}"
    );
    let source = error.source().expect("primary chain must be preserved");
    let boxed = source
        .downcast_ref::<Box<RunFailure>>()
        .expect("primary failure must stay typed");
    assert!(matches!(**boxed, RunFailure::RegionReady));
}
