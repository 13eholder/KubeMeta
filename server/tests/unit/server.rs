use std::error::Error as _;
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

use super::{BindErrorSource, RunError, RunFailure, finalize_stop, readiness_matches};
use crate::bootstrap::BootstrapError;
use crate::bootstrap::test_support::server_config;
use crate::command::{
    HeartbeatState, ObservationIdentity, Peer, RegionEpoch, RegionHeartbeat, RegionObservation,
    StoreHeartbeat,
};
use crate::config::{ClusterConfig, Config};
use crate::scheduler::test_support::{
    SchedulerHarness, SchedulerView, TempDir, scheduler_client, scheduler_view,
};
use crate::scheduler::{ClientRunError, ControlPlaneReadiness};
use crate::server::test_support::{serve_three_stores, stop_three_stores, wait_for_route_leader};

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

#[test]
fn test_listener_readiness_requires_the_latest_observation() {
    let state = HeartbeatState::Active {
        store: StoreHeartbeat {
            store_id: 10,
            capacity_bytes: 0,
            available_bytes: 0,
            replica_count: 1,
        },
        regions: std::collections::BTreeMap::from([(
            7,
            RegionObservation {
                generation: 4,
                heartbeat: RegionHeartbeat {
                    region_id: 7,
                    store_id: 10,
                    start_key: Bytes::from_static(b"/registry/"),
                    end_key: Bytes::from_static(b"/registry0"),
                    peer_id: 3,
                    epoch: RegionEpoch {
                        version: 1,
                        conf_ver: 1,
                    },
                    peers: vec![Peer {
                        peer_id: 3,
                        store_id: 10,
                    }],
                    leader_id: Some(3),
                    leader_store_id: Some(10),
                    leader_term: 4,
                    watermark: 0,
                    leader_last_log_index: None,
                    progress: Vec::new(),
                },
            },
        )]),
    };
    let current = ObservationIdentity {
        region_id: 7,
        local_peer_id: 3,
        generation: 4,
    };
    let stale = ControlPlaneReadiness::Ready {
        observations: vec![ObservationIdentity {
            generation: 3,
            ..current
        }],
    };
    assert!(!readiness_matches(&stale, &state));
    assert!(readiness_matches(
        &ControlPlaneReadiness::Ready {
            observations: vec![current],
        },
        &state,
    ));
    assert!(!readiness_matches(
        &ControlPlaneReadiness::Pending,
        &HeartbeatState::Pending,
    ));
}

#[tokio::test]
async fn test_precompleted_shutdown_has_no_scheduler_side_effects() {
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

    crate::Server::bind(config)
        .unwrap()
        .run(async {})
        .await
        .unwrap();
    let view = scheduler_view(scheduler.address(), CLUSTER).await;
    assert!(!view.bootstrapped);
    assert!(view.stores.is_empty());
    assert!(view.routes.is_empty());
    scheduler.stop().await;
}

#[tokio::test]
async fn test_scheduler_failure_returns_typed_run_error() {
    let mut scheduler = SchedulerHarness::reserve(CLUSTER).await;
    scheduler.serve().await;
    let dir = TempDir::new("server-scheduler-failure");
    let mut config = server_config(
        scheduler.endpoint(),
        "127.0.0.1:0",
        "127.0.0.1:0",
        dir.path().join("data"),
        dir.path().join("snap"),
    );
    config.scheduler.store_heartbeat_interval_ms = 20;
    config.scheduler.region_heartbeat_interval_ms = 20;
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
    let error = tokio::time::timeout(Duration::from_secs(20), serving)
        .await
        .expect("Server must supervise a real Scheduler transport failure")
        .unwrap()
        .expect_err("a stopped Scheduler must end Server::run with RunError");
    let mut source = std::error::Error::source(&error);
    let client_error = loop {
        let current = source.expect("typed client failure must remain in the source chain");
        if let Some(client_error) = current.downcast_ref::<ClientRunError>() {
            break client_error;
        }
        source = std::error::Error::source(current);
    };
    assert!(matches!(
        client_error,
        ClientRunError::StoreHeartbeat {
            consecutive_failures: 5,
            ..
        } | ClientRunError::RegionHeartbeat {
            consecutive_failures: 5,
            ..
        }
    ));
    assert!(
        std::error::Error::source(client_error)
            .and_then(|source| source.downcast_ref::<crate::scheduler::Error>())
            .is_some(),
        "the original Scheduler RPC error must remain available"
    );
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
    let config = Config::new_cluster(
        crate::config::NetworkConfig {
            client_address: "127.0.0.1:0".parse().unwrap(),
            peer_address: blocked.to_string().parse().unwrap(),
        },
        address.to_string().parse().unwrap(),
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

fn rpc_update(region_id: u64, key: &[u8], revision: i64, value: &[u8]) -> CasRequest {
    CasRequest {
        header: Some(header(CLUSTER)),
        context: Some(context(region_id)),
        key: Bytes::copy_from_slice(key),
        condition: Some(CasCondition {
            kind: Some(ConditionKind::ModRevision(revision)),
        }),
        mutation: Some(CasMutation {
            kind: Some(MutationKind::PutValue(Bytes::copy_from_slice(value))),
        }),
        failure: native::CasFailure::ReadCurrent as i32,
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
    let (stores, _directories, servings) = serve_three_stores(
        scheduler.address(),
        scheduler.address(),
        Duration::from_millis(20),
    )
    .await;
    for store in &stores {
        wait_until_listening(store.client_addr, Duration::from_secs(5)).await;
    }

    let (leader, leader_term) = wait_for_route_leader(scheduler.address(), None).await;
    let leader_index = stores
        .iter()
        .position(|store| store.peer_id == leader.peer_id)
        .unwrap();
    assert!(leader_term >= 1);
    assert_eq!(leader_index, 0);
    let view = scheduler_view(scheduler.address(), CLUSTER).await;
    let route = &view.routes[0];
    assert_eq!(route.leader, Some(leader));
    assert_eq!(route.leader_term, Some(leader_term));
    let region = route.region.as_ref().expect("route carries the region");
    assert_eq!(region.peers.len(), 3);
    let peer_ids: Vec<_> = region.peers.iter().map(|peer| peer.peer_id).collect();
    let mut sorted_peer_ids = peer_ids.clone();
    sorted_peer_ids.sort_unstable();
    assert_eq!(peer_ids, sorted_peer_ids);

    let leader_store = &stores[leader_index];
    let follower = stores
        .iter()
        .find(|store| store.peer_id != leader.peer_id)
        .unwrap();
    let mut leader_rpc = kv_client(leader_store.client_addr).await;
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
        assert_eq!(hint.leader_peer_id, Some(leader.peer_id));
        assert_eq!(hint.leader_store_id, Some(leader.store_id));
    }
    let written = leader_rpc
        .compare_and_mutate(rpc_create(
            leader_store.region_id,
            b"/registry/pods/default/p",
        ))
        .await
        .unwrap()
        .into_inner();
    assert!(written.header.as_ref().unwrap().error.is_none());
    assert!(
        written
            .execution
            .as_ref()
            .expect("an applied write carries execution metadata")
            .revision
            > 1
    );

    stop_three_stores(servings).await;
    scheduler.stop().await;
}

#[tokio::test]
async fn test_leadership_switch_reports_from_the_new_leader() {
    let mut scheduler = SchedulerHarness::reserve(CLUSTER).await;
    scheduler.serve().await;
    let (stores, _directories, mut servings) = serve_three_stores(
        scheduler.address(),
        scheduler.address(),
        Duration::from_secs(60),
    )
    .await;
    for store in &stores {
        wait_until_listening(store.client_addr, Duration::from_secs(5)).await;
    }
    let (old_leader, old_term) = wait_for_route_leader(scheduler.address(), None).await;
    let old_index = stores
        .iter()
        .position(|store| store.peer_id == old_leader.peer_id)
        .unwrap();
    let live: Vec<_> = stores
        .iter()
        .enumerate()
        .filter(|(index, _)| *index != old_index)
        .map(|(_, store)| store.client_addr)
        .collect();
    let old_serving = servings.remove(old_index);
    old_serving.stop().await;

    let (new_leader, new_term) =
        wait_for_route_leader(scheduler.address(), Some(old_leader.peer_id)).await;
    assert!(new_term > old_term);
    assert_ne!(new_leader.peer_id, old_leader.peer_id);
    let view = scheduler_view(scheduler.address(), CLUSTER).await;
    assert_eq!(view.routes[0].leader, Some(new_leader));
    assert_eq!(view.routes[0].leader_term, Some(new_term));
    assert_eq!(
        view.routes[0]
            .region
            .as_ref()
            .expect("route carries the region")
            .peers
            .len(),
        3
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
    let snapshots = crate::raft::SnapshotManager::new(ctx.config.storage.snap_dir.clone());
    let node = Arc::new(crate::node::NodeStorage::new(
        ctx,
        storage,
        snapshots,
        fixture.heartbeats(),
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
        super::StopOutcome {
            runtime_failure: Some(RunFailure::WorkerEnded { worker: "observer" }),
            panic: None,
        },
    )
    .unwrap_err();
    assert!(
        matches!(error.source.as_ref(), RunFailure::ListenClient(source) if source.kind() == std::io::ErrorKind::BrokenPipe)
    );

    let error = super::finish_run(
        None,
        super::StopOutcome {
            runtime_failure: Some(RunFailure::WorkerEnded { worker: "observer" }),
            panic: None,
        },
    )
    .unwrap_err();
    assert!(matches!(
        error.source.as_ref(),
        RunFailure::WorkerEnded { worker: "observer" }
    ));
}

fn bootstrap_error(error: &RunError) -> &BootstrapError {
    error
        .source()
        .and_then(|source| source.downcast_ref::<BootstrapError>())
        .expect("run failure preserves the typed bootstrap error")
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

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_server_restart_identity_n3() {
    let mut scheduler = SchedulerHarness::reserve(CLUSTER).await;
    scheduler.serve().await;
    let (stores, directories, mut servings) = serve_three_stores(
        scheduler.address(),
        scheduler.address(),
        Duration::from_millis(20),
    )
    .await;
    let (leader, _) = wait_for_route_leader(scheduler.address(), None).await;
    let before = scheduler_view(scheduler.address(), CLUSTER).await;
    let route = &before.routes[0];
    let region = route.region.as_ref().expect("route carries a region");
    let region_id = region.region_id;
    let original_peers = region.peers.clone();
    let leader_store = before
        .stores
        .iter()
        .find(|store| store.store_id == leader.store_id)
        .expect("leader store is registered");
    let mut leader_client = kv_client(leader_store.client_address.parse().unwrap()).await;
    let written = leader_client
        .compare_and_mutate(rpc_create(region_id, b"/registry/identity"))
        .await
        .unwrap()
        .into_inner();
    let original_revision = written.execution.expect("create succeeds").revision;

    let target_store = stores
        .iter()
        .find(|store| store.store_id != leader.store_id)
        .expect("cluster has a follower");
    let target_index = stores
        .iter()
        .position(|store| store.store_id == target_store.store_id)
        .unwrap();
    let target_address = target_store.client_addr;
    servings.remove(target_index).stop().await;
    let SocketAddr::V4(old_client_address) = target_address else {
        unreachable!()
    };
    let old_peer_address = before
        .stores
        .iter()
        .find(|store| store.store_id == target_store.store_id)
        .unwrap()
        .peer_address
        .parse()
        .unwrap();
    let _client_blocker = super::bind_socket(old_client_address)
        .unwrap()
        .listen(16)
        .unwrap();
    let _peer_blocker = super::bind_socket(old_peer_address)
        .unwrap()
        .listen(16)
        .unwrap();

    let directory = &directories[target_index];
    let mut target_config = Config::new_cluster(
        crate::config::NetworkConfig {
            client_address: "127.0.0.1:0".parse().unwrap(),
            peer_address: "127.0.0.1:0".parse().unwrap(),
        },
        scheduler.endpoint().parse().unwrap(),
        ClusterConfig {
            replicas: 3,
            bootstrap: target_index == 0,
        },
        directory.path().join("data"),
        directory.path().join("snap"),
    );
    target_config.raft.region_start_timeout_ms = 10_000;
    target_config.scheduler.store_heartbeat_interval_ms = 20;
    target_config.scheduler.region_heartbeat_interval_ms = 20;
    let resumed = crate::Server::bind(target_config).unwrap();
    let resumed_address = resumed.client_addr();
    assert_ne!(resumed_address, target_address);
    let (shutdown, receiver) = oneshot::channel();
    let task = tokio::spawn(resumed.run(async move {
        let _ = receiver.await;
    }));
    let resumed = RunningServer { shutdown, task };
    wait_until_listening(resumed_address, Duration::from_secs(20)).await;
    let (current_leader, _) = wait_for_route_leader(scheduler.address(), None).await;
    let after = scheduler_view(scheduler.address(), CLUSTER).await;
    assert_eq!(after.stores.len(), before.stores.len());
    for expected in &before.stores {
        let actual = after
            .stores
            .iter()
            .find(|store| store.store_id == expected.store_id)
            .expect("store identity is retained");
        if actual.store_id == target_store.store_id {
            assert_eq!(actual.client_address, resumed_address.to_string());
            assert_ne!(actual.peer_address, expected.peer_address);
        } else {
            assert_eq!(actual, expected);
        }
    }
    let restored = after.routes[0]
        .region
        .as_ref()
        .expect("route carries a region");
    assert_eq!(restored.region_id, region_id);
    assert_eq!(restored.peers, original_peers);
    assert_eq!(restored.range, region.range);
    assert_eq!(restored.epoch, region.epoch);

    let other_index = stores
        .iter()
        .position(|store| {
            store.store_id != target_store.store_id && store.store_id != current_leader.store_id
        })
        .unwrap();
    servings
        .remove(if other_index > target_index {
            other_index - 1
        } else {
            other_index
        })
        .stop()
        .await;
    let current_store = after
        .stores
        .iter()
        .find(|store| store.store_id == current_leader.store_id)
        .expect("leader store is registered");
    let mut current_client = kv_client(current_store.client_address.parse().unwrap()).await;
    let restored_value = current_client
        .range(rpc_range(region_id, b"/registry/identity", 0))
        .await
        .unwrap()
        .into_inner();
    let restored_result = restored_value.result.expect("range succeeds");
    assert_eq!(restored_result.kvs[0].value.as_ref(), b"v");
    assert_eq!(restored_result.kvs[0].mod_revision, original_revision);
    let updated = current_client
        .compare_and_mutate(rpc_update(
            region_id,
            b"/registry/identity",
            original_revision,
            b"v2",
        ))
        .await
        .unwrap()
        .into_inner();
    let updated_revision = updated.execution.expect("update succeeds").revision;
    assert!(updated_revision > original_revision);
    let historical = current_client
        .range(rpc_range(
            region_id,
            b"/registry/identity",
            original_revision,
        ))
        .await
        .unwrap()
        .into_inner()
        .result
        .expect("historical range succeeds");
    assert_eq!(historical.kvs[0].value.as_ref(), b"v");
    let latest = current_client
        .range(rpc_range(region_id, b"/registry/identity", 0))
        .await
        .unwrap()
        .into_inner()
        .result
        .expect("latest range succeeds");
    assert_eq!(latest.kvs[0].value.as_ref(), b"v2");
    assert_eq!(latest.kvs[0].mod_revision, updated_revision);

    stop_running_server(resumed).await.unwrap();
    stop_three_stores(servings).await;
    scheduler.stop().await;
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
    )
    .with_heartbeat_intervals(Duration::from_millis(20), Duration::from_millis(20))
    .unwrap();
    let server = start_running_server(config.clone()).await;
    let before = wait_for_single_route(scheduler.address()).await;
    stop_running_server(server).await.unwrap();

    let mut other_scheduler = SchedulerHarness::reserve(CLUSTER + 1).await;
    other_scheduler.serve().await;
    let mut changed_config = config;
    changed_config.scheduler.endpoint = other_scheduler.endpoint().parse().unwrap();
    let error = crate::Server::bind(changed_config)
        .unwrap()
        .run(std::future::pending::<()>())
        .await
        .unwrap_err();
    assert!(matches!(
        bootstrap_error(&error),
        BootstrapError::Topology { .. }
    ));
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
    )
    .with_heartbeat_intervals(Duration::from_millis(20), Duration::from_millis(20))
    .unwrap();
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
    let storage = crate::raft::SharedStorage::open(&data_dir).unwrap();
    storage.persist_identity(CLUSTER, store_id).unwrap();
    drop(storage);

    let server = start_running_server(config.clone()).await;
    let view = wait_for_single_route(scheduler.address()).await;
    assert_eq!(view.stores.len(), 1);
    assert_eq!(view.stores[0].store_id, store_id);
    assert_eq!(view.stores[0].client_address, client_address.to_string());
    assert_eq!(view.stores[0].peer_address, peer_address.to_string());
    stop_running_server(server).await.unwrap();
    let storage = crate::raft::SharedStorage::open(&data_dir).unwrap();
    let meta = storage.load_meta().unwrap().unwrap();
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
    let storage = crate::raft::SharedStorage::open(&data_dir).unwrap();
    storage.persist_identity(CLUSTER, store_id).unwrap();
    drop(storage);
    drop(client);

    let config = server_config(
        scheduler.endpoint(),
        &client_address.to_string(),
        &peer_address.to_string(),
        data_dir.clone(),
        dir.path().join("snap"),
    )
    .with_heartbeat_intervals(Duration::from_millis(20), Duration::from_millis(20))
    .unwrap();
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
    let storage = crate::raft::SharedStorage::open(&data_dir).unwrap();
    let meta = storage.load_meta().unwrap().unwrap();
    assert_eq!(meta.local_peer(region_id).peer_id, peer_id);
    scheduler.stop().await;
}
