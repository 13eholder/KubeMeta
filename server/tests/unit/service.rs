use bytes::Bytes;
use kubemeta_proto::kubemeta::{self as native};

fn header(cluster_id: u64) -> native::RequestHeader {
    native::RequestHeader { cluster_id }
}

fn context(region_id: u64, epoch: Option<(u64, u64)>) -> native::RegionContext {
    native::RegionContext {
        region_id,
        epoch: epoch.map(|(version, conf_ver)| native::RegionEpoch { version, conf_ver }),
    }
}

fn error_kind(error: native::Error) -> native::error::Kind {
    error.kind.expect("business errors must carry a typed kind")
}

fn rpc_create(region_id: u64) -> native::CasRequest {
    native::CasRequest {
        header: Some(header(73)),
        context: Some(context(region_id, Some((1, 1)))),
        key: Bytes::from_static(b"/registry/pods/default/rerouted"),
        condition: Some(native::CasCondition {
            kind: Some(native::cas_condition::Kind::ModRevision(0)),
        }),
        mutation: Some(native::CasMutation {
            kind: Some(native::cas_mutation::Kind::PutValue(Bytes::from_static(
                b"v",
            ))),
        }),
        failure: native::CasFailure::Nothing as i32,
    }
}

fn rpc_range(region_id: u64, revision: i64) -> native::RangeRequest {
    native::RangeRequest {
        header: Some(header(73)),
        context: Some(context(region_id, Some((1, 1)))),
        range: Some(native::KeyRange {
            kind: Some(native::key_range::Kind::PointKey(Bytes::from_static(
                b"/registry/pods/default/rerouted",
            ))),
        }),
        revision,
        limit: 0,
        keys_only: false,
        count_only: false,
    }
}

fn rpc_error(header: Option<native::ResponseHeader>) -> native::error::Kind {
    let header = header.expect("RPC response carries a header");
    assert_eq!(header.cluster_id, 73);
    error_kind(header.error.expect("rejection carries an error"))
}

async fn rpc_client(
    address: std::net::SocketAddr,
) -> native::kv_client::KvClient<tonic::transport::Channel> {
    let channel = tonic::transport::Endpoint::from_shared(format!("http://{address}"))
        .unwrap()
        .connect()
        .await
        .unwrap();
    native::kv_client::KvClient::new(channel)
}

#[tokio::test]
async fn test_follower_rpc_not_leader_and_leader_retry() {
    use std::time::Duration;

    use crate::scheduler::test_support::SchedulerHarness;
    use crate::server::test_support::{
        serve_three_stores, stop_three_stores, wait_for_route_leader,
    };

    let mut scheduler = SchedulerHarness::reserve(73).await;
    scheduler.serve().await;
    let (stores, _directories, servings) = serve_three_stores(
        scheduler.address(),
        scheduler.address(),
        Duration::from_millis(20),
    )
    .await;
    let (leader_peer, _) = wait_for_route_leader(scheduler.address(), None).await;
    let leader = stores
        .iter()
        .find(|store| store.peer_id == leader_peer.peer_id)
        .unwrap();
    let follower = stores
        .iter()
        .find(|store| store.peer_id != leader_peer.peer_id)
        .unwrap();
    let mut leader_rpc = rpc_client(leader.client_addr).await;
    let mut follower_rpc = rpc_client(follower.client_addr).await;

    let initial = leader_rpc
        .range(rpc_range(leader.region_id, 0))
        .await
        .unwrap()
        .into_inner();
    assert!(initial.header.unwrap().error.is_none());
    assert!(initial.result.unwrap().kvs.is_empty());
    let initial_revision = initial.execution.unwrap().revision;

    let rejected = follower_rpc
        .compare_and_mutate(rpc_create(follower.region_id))
        .await
        .unwrap()
        .into_inner();
    assert!(rejected.execution.is_none());
    assert!(rejected.result.is_none());
    let native::error::Kind::NotLeader(hint) = rpc_error(rejected.header) else {
        panic!("follower writes must return NotLeader over gRPC OK");
    };
    assert_eq!(hint.leader_peer_id, Some(leader_peer.peer_id));
    assert_eq!(hint.leader_store_id, Some(leader_peer.store_id));
    assert_ne!(hint.leader_peer_id, hint.leader_store_id);

    let future = follower_rpc
        .range(rpc_range(follower.region_id, i64::MAX))
        .await
        .unwrap()
        .into_inner();
    assert!(future.execution.is_none());
    assert!(future.result.is_none());
    let native::error::Kind::FutureRevision(future) = rpc_error(future.header) else {
        panic!("future revision rejection must precede a follower read barrier");
    };
    assert_eq!(future.requested_revision, i64::MAX);
    assert!(future.current_revision >= initial_revision);
    let hole = future.current_revision;

    let rejected_read = follower_rpc
        .range(rpc_range(follower.region_id, 0))
        .await
        .unwrap()
        .into_inner();
    assert!(rejected_read.execution.is_none());
    assert!(rejected_read.result.is_none());
    let native::error::Kind::NotLeader(read_hint) = rpc_error(rejected_read.header) else {
        panic!("a follower read requiring Advance must return NotLeader");
    };
    assert_eq!(read_hint, hint);

    let advanced = leader_rpc
        .range(rpc_range(leader.region_id, 0))
        .await
        .unwrap()
        .into_inner();
    assert!(advanced.header.unwrap().error.is_none());
    assert_eq!(advanced.execution.unwrap().revision, hole);
    assert!(advanced.result.unwrap().kvs.is_empty());

    let written = leader_rpc
        .compare_and_mutate(rpc_create(leader.region_id))
        .await
        .unwrap()
        .into_inner();
    assert!(written.header.unwrap().error.is_none());
    let execution = written.execution.unwrap();
    assert_eq!(execution.store_id, leader_peer.store_id);
    assert!(execution.revision > hole);
    assert!(matches!(
        written.result.unwrap().kind,
        Some(native::cas_result::Kind::AppliedPut(_))
    ));
    let read = leader_rpc
        .range(rpc_range(leader.region_id, 0))
        .await
        .unwrap()
        .into_inner();
    assert!(read.header.unwrap().error.is_none());
    assert_eq!(read.execution.unwrap().revision, execution.revision);
    let values = read.result.unwrap().kvs;
    assert_eq!(values.len(), 1);
    assert_eq!(values[0].value.as_ref(), b"v");
    assert_eq!(values[0].version, 1);
    assert_eq!(values[0].create_revision, execution.revision);
    assert_eq!(values[0].mod_revision, execution.revision);

    stop_three_stores(servings).await;
    scheduler.stop().await;
}

#[tokio::test]
async fn test_follower_rpc_validation_precedes_not_leader() {
    use std::time::Duration;

    use crate::scheduler::test_support::SchedulerHarness;
    use crate::server::test_support::{
        serve_three_stores, stop_three_stores, wait_for_route_leader,
    };

    let mut scheduler = SchedulerHarness::reserve(73).await;
    scheduler.serve().await;
    let (stores, _directories, servings) = serve_three_stores(
        scheduler.address(),
        scheduler.address(),
        Duration::from_millis(20),
    )
    .await;
    let (leader, _) = wait_for_route_leader(scheduler.address(), None).await;
    let follower = stores
        .iter()
        .find(|store| store.peer_id != leader.peer_id)
        .unwrap();
    let mut rpc = rpc_client(follower.client_addr).await;

    let mut invalid = rpc_create(follower.region_id);
    invalid.header = Some(header(74));
    invalid.context = None;
    invalid.mutation = None;
    let rejected = rpc.compare_and_mutate(invalid).await.unwrap().into_inner();
    assert!(rejected.execution.is_none());
    assert!(rejected.result.is_none());
    let native::error::Kind::InvalidRequest(invalid) = rpc_error(rejected.header) else {
        panic!("cluster validation must precede wire and leader checks");
    };
    assert!(matches!(
        invalid.cause,
        Some(native::invalid_request::Cause::ClusterIdMismatch(
            native::ClusterIdMismatch {
                expected_cluster_id: 73,
                actual_cluster_id: 74
            }
        ))
    ));

    let mut invalid = rpc_create(follower.region_id);
    invalid.mutation = None;
    let rejected = rpc.compare_and_mutate(invalid).await.unwrap().into_inner();
    assert!(rejected.execution.is_none());
    assert!(rejected.result.is_none());
    assert!(matches!(
        rpc_error(rejected.header),
        native::error::Kind::InvalidRequest(_)
    ));

    let mut stale = rpc_create(follower.region_id);
    stale.context = Some(context(follower.region_id, Some((2, 1))));
    stale.key = Bytes::from_static(b"/outside");
    let rejected = rpc.compare_and_mutate(stale).await.unwrap().into_inner();
    assert!(rejected.execution.is_none());
    assert!(rejected.result.is_none());
    assert!(matches!(
        rpc_error(rejected.header),
        native::error::Kind::EpochMismatch(_)
    ));

    let mut outside = rpc_create(follower.region_id);
    outside.key = Bytes::from_static(b"/outside");
    let rejected = rpc.compare_and_mutate(outside).await.unwrap().into_inner();
    assert!(rejected.execution.is_none());
    assert!(rejected.result.is_none());
    assert!(matches!(
        rpc_error(rejected.header),
        native::error::Kind::KeyOutOfRegion(_)
    ));

    let rejected = rpc
        .compare_and_mutate(rpc_create(follower.region_id))
        .await
        .unwrap()
        .into_inner();
    assert!(matches!(
        rpc_error(rejected.header),
        native::error::Kind::NotLeader(_)
    ));

    stop_three_stores(servings).await;
    scheduler.stop().await;
}
