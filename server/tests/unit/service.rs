use bytes::Bytes;

use super::*;
use crate::context::RegionMeta;

fn store_meta() -> StoreMeta {
    let mut store_meta = StoreMeta::new(1, 1);
    store_meta.add_region(
        1,
        RegionMeta::interval(
            Bytes::from_static(b"/registry/"),
            Bytes::from_static(b"/registry0"),
            1,
        ),
    );
    store_meta
}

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

fn argument(error: native::Error) -> (String, String) {
    let native::error::Kind::InvalidRequest(invalid) = error_kind(error) else {
        panic!("expected InvalidRequest");
    };
    let Some(native::invalid_request::Cause::Argument(argument)) = invalid.cause else {
        panic!("expected InvalidRequest.argument");
    };
    (argument.field, argument.reason)
}

#[test]
fn test_command_meta_requires_header_context_epoch() {
    let store_meta = store_meta();

    let (field, _) =
        argument(command_meta(None, Some(context(1, Some((1, 1)))), &store_meta).unwrap_err());
    assert_eq!(field, "header");
    let (field, _) = argument(command_meta(Some(header(1)), None, &store_meta).unwrap_err());
    assert_eq!(field, "context");
    let (field, _) =
        argument(command_meta(Some(header(1)), Some(context(1, None)), &store_meta).unwrap_err());
    assert_eq!(field, "context.epoch");
}

#[test]
fn test_command_meta_rejects_cluster_mismatch() {
    let store_meta = store_meta();
    let error =
        command_meta(Some(header(2)), Some(context(1, Some((1, 1)))), &store_meta).unwrap_err();

    let native::error::Kind::InvalidRequest(invalid) = error_kind(error) else {
        panic!("cluster mismatch must be InvalidRequest");
    };
    let Some(native::invalid_request::Cause::ClusterIdMismatch(mismatch)) = invalid.cause else {
        panic!("cluster mismatch must keep structured expected/actual");
    };
    assert_eq!(mismatch.expected_cluster_id, 1);
    assert_eq!(mismatch.actual_cluster_id, 2);
}

#[test]
fn test_command_meta_keeps_unregistered_region_for_router() {
    let store_meta = store_meta();
    // region 0/9 与任意 epoch 都是形状合法的路由输入，miss 由 Router 决定。
    for region_id in [0, 9] {
        let meta = command_meta(
            Some(header(1)),
            Some(context(region_id, Some((2, 3)))),
            &store_meta,
        )
        .unwrap();
        assert_eq!(
            meta,
            CommandMeta {
                region_id,
                epoch: RegionEpoch {
                    version: 2,
                    conf_ver: 3,
                },
            }
        );
    }
}

#[test]
fn test_peer_error_encodes_typed_kinds() {
    let store_meta = store_meta();

    let kind = error_kind(peer_error(
        PeerError::RegionNotFound { region_id: 9 },
        &store_meta,
        9,
        None,
        UnavailablePath::Read,
    ));
    assert!(matches!(
        kind,
        native::error::Kind::RegionNotFound(native::RegionNotFound { region_id: 9 })
    ));

    let kind = error_kind(peer_error(
        PeerError::RegionMismatch {
            requested_region_id: 2,
            actual_region_id: 1,
        },
        &store_meta,
        2,
        None,
        UnavailablePath::Read,
    ));
    let native::error::Kind::RegionMismatch(mismatch) = kind else {
        panic!("expected RegionMismatch");
    };
    assert_eq!(mismatch.requested_region_id, 2);
    assert_eq!(mismatch.actual_region_id, 1);

    let kind = error_kind(peer_error(
        PeerError::EpochMismatch {
            region_id: 1,
            requested_epoch: RegionEpoch {
                version: 2,
                conf_ver: 1,
            },
            current_epoch: RegionEpoch {
                version: 1,
                conf_ver: 1,
            },
        },
        &store_meta,
        1,
        None,
        UnavailablePath::Read,
    ));
    let native::error::Kind::EpochMismatch(mismatch) = kind else {
        panic!("expected EpochMismatch");
    };
    assert_eq!(mismatch.region_id, 1);
    assert_eq!(
        mismatch.requested_epoch,
        Some(native::RegionEpoch {
            version: 2,
            conf_ver: 1
        })
    );
    assert_eq!(
        mismatch.current_epoch,
        Some(native::RegionEpoch {
            version: 1,
            conf_ver: 1
        })
    );

    let kind = error_kind(peer_error(
        PeerError::FutureRevision {
            requested_revision: 5,
            current_revision: 4,
        },
        &store_meta,
        1,
        None,
        UnavailablePath::Read,
    ));
    let native::error::Kind::FutureRevision(future) = kind else {
        panic!("expected FutureRevision");
    };
    assert_eq!(future.requested_revision, 5);
    assert_eq!(future.current_revision, 4);
}

#[test]
fn test_peer_error_encodes_key_out_with_real_region_range() {
    let store_meta = store_meta();
    let requested = native::KeyRange {
        kind: Some(native::key_range::Kind::PointKey(Bytes::from_static(
            b"/secrets/s",
        ))),
    };

    let kind = error_kind(peer_error(
        PeerError::KeyOutOfRegion,
        &store_meta,
        1,
        Some(requested.clone()),
        UnavailablePath::Read,
    ));
    let native::error::Kind::KeyOutOfRegion(out) = kind else {
        panic!("expected KeyOutOfRegion");
    };
    assert_eq!(out.region_id, 1);
    assert_eq!(out.requested_range, Some(requested));
    assert_eq!(
        out.current_range,
        Some(native::Interval {
            start_key: Bytes::from_static(b"/registry/"),
            end_key: Bytes::from_static(b"/registry0"),
        })
    );

    // 未描述 Region 不伪造 actual 范围。
    let kind = error_kind(peer_error(
        PeerError::KeyOutOfRegion,
        &store_meta,
        9,
        None,
        UnavailablePath::Read,
    ));
    let native::error::Kind::KeyOutOfRegion(out) = kind else {
        panic!("expected KeyOutOfRegion");
    };
    assert_eq!(out.current_range, None);
}

#[test]
fn test_peer_error_encodes_unavailable_by_path() {
    let store_meta = store_meta();
    let unavailable = || PeerError::Unavailable {
        diagnostic: Some("deadline expired awaiting linearizable read barrier".into()),
    };

    let kind = error_kind(peer_error(
        unavailable(),
        &store_meta,
        1,
        None,
        UnavailablePath::Read,
    ));
    let native::error::Kind::ReadUnavailable(read) = kind else {
        panic!("read path must be ReadUnavailable");
    };
    assert_eq!(
        read.reason,
        "deadline expired awaiting linearizable read barrier"
    );

    let kind = error_kind(peer_error(
        unavailable(),
        &store_meta,
        1,
        None,
        UnavailablePath::Write,
    ));
    let native::error::Kind::NotAdmitted(not_admitted) = kind else {
        panic!("write path must be NotAdmitted");
    };
    assert_eq!(
        not_admitted.reason,
        "deadline expired awaiting linearizable read barrier"
    );
}

#[test]
fn test_peer_error_keeps_outcome_unknown_cause() {
    let store_meta = store_meta();
    let kind = error_kind(peer_error(
        PeerError::OutcomeUnknown {
            cause: OutcomeUnknownCause::Timeout,
        },
        &store_meta,
        1,
        None,
        UnavailablePath::Write,
    ));
    let native::error::Kind::OutcomeUnknown(unknown) = kind else {
        panic!("expected OutcomeUnknown");
    };
    assert_eq!(
        unknown.cause,
        native::outcome_unknown::Cause::Timeout as i32
    );
    assert_eq!(unknown.reason, "timeout");

    let kind = error_kind(peer_error(
        PeerError::OutcomeUnknown {
            cause: OutcomeUnknownCause::ReplyLost,
        },
        &store_meta,
        1,
        None,
        UnavailablePath::Write,
    ));
    let native::error::Kind::OutcomeUnknown(unknown) = kind else {
        panic!("expected OutcomeUnknown");
    };
    assert_eq!(
        unknown.cause,
        native::outcome_unknown::Cause::ReplyLost as i32
    );
    assert_eq!(unknown.reason, "reply lost");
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
    assert!(future.current_revision > initial_revision);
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
