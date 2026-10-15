use bytes::Bytes;

use super::*;
use crate::node::RegionMeta;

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
