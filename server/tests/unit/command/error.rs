use std::sync::Arc;

use bytes::Bytes;
use kubemeta_proto::kubemeta::{self as native};

use super::{ExecutionError, OutcomeUnknownCause};
use crate::command::{KeyInterval, KeyRange, RegionEpoch, execution_error};

fn error_kind(error: native::Error) -> native::error::Kind {
    error.kind.expect("business errors must carry a typed kind")
}

#[test]
fn test_execution_error_kinds() {
    let native::error::Kind::ReadUnavailable(read) = error_kind(execution_error(
        ExecutionError::ReadUnavailable {
            diagnostic: Some(Arc::from("read barrier failed")),
        },
        1,
        None,
        None,
    )) else {
        panic!("read path must encode ReadUnavailable");
    };
    assert_eq!(read.reason, "read barrier failed");

    let native::error::Kind::NotAdmitted(write) = error_kind(execution_error(
        ExecutionError::NotAdmitted {
            diagnostic: Some(Arc::from("admission failed")),
        },
        1,
        None,
        None,
    )) else {
        panic!("write path must encode NotAdmitted");
    };
    assert_eq!(write.reason, "admission failed");

    for (cause, expected, reason) in [
        (
            OutcomeUnknownCause::Timeout,
            native::outcome_unknown::Cause::Timeout,
            "timeout",
        ),
        (
            OutcomeUnknownCause::ReplyLost,
            native::outcome_unknown::Cause::ReplyLost,
            "reply lost",
        ),
        (
            OutcomeUnknownCause::ForwardToLeader,
            native::outcome_unknown::Cause::ForwardToLeader,
            "forward to leader",
        ),
    ] {
        let native::error::Kind::OutcomeUnknown(unknown) = error_kind(execution_error(
            ExecutionError::OutcomeUnknown {
                cause,
                leader_peer_id: Some(3),
                leader_store_id: Some(7),
            },
            1,
            None,
            None,
        )) else {
            panic!("outcome-unknown error must keep its kind");
        };
        assert_eq!(unknown.cause, expected as i32);
        assert_eq!(unknown.reason, reason);
        assert_eq!(unknown.leader_peer_id, Some(3));
        assert_eq!(unknown.leader_store_id, Some(7));
    }

    let native::error::Kind::FutureRevision(future) = error_kind(execution_error(
        ExecutionError::FutureRevision {
            requested_revision: 5,
            current_revision: 4,
        },
        1,
        None,
        None,
    )) else {
        panic!("future revision must keep its kind");
    };
    assert_eq!(future.requested_revision, 5);
    assert_eq!(future.current_revision, 4);

    let native::error::Kind::RegionMismatch(mismatch) = error_kind(execution_error(
        ExecutionError::RegionMismatch {
            requested_region_id: 2,
            actual_region_id: 1,
        },
        1,
        None,
        None,
    )) else {
        panic!("region mismatch must keep its kind");
    };
    assert_eq!(mismatch.requested_region_id, 2);
    assert_eq!(mismatch.actual_region_id, 1);

    let native::error::Kind::RegionNotFound(not_found) = error_kind(execution_error(
        ExecutionError::RegionNotFound { region_id: 9 },
        9,
        None,
        None,
    )) else {
        panic!("missing region must keep its kind");
    };
    assert_eq!(not_found.region_id, 9);

    let native::error::Kind::EpochMismatch(epoch) = error_kind(execution_error(
        ExecutionError::EpochMismatch {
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
        1,
        None,
        None,
    )) else {
        panic!("epoch mismatch must keep its kind");
    };
    assert_eq!(epoch.region_id, 1);
    assert_eq!(
        epoch.requested_epoch,
        Some(native::RegionEpoch {
            version: 2,
            conf_ver: 1
        })
    );
    assert_eq!(
        epoch.current_epoch,
        Some(native::RegionEpoch {
            version: 1,
            conf_ver: 1
        })
    );

    let requested = native::KeyRange {
        kind: Some(native::key_range::Kind::PointKey(Bytes::from_static(
            b"/secrets/s",
        ))),
    };
    let current = KeyRange::Interval(KeyInterval {
        start_key: Bytes::from_static(b"/registry/"),
        end_key: Some(Bytes::from_static(b"/registry0")),
    });
    let native::error::Kind::KeyOutOfRegion(out) = error_kind(execution_error(
        ExecutionError::KeyOutOfRegion,
        1,
        Some(requested.clone()),
        Some(&current),
    )) else {
        panic!("out-of-region error must keep its kind");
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

    let native::error::Kind::KeyOutOfRegion(out) = error_kind(execution_error(
        ExecutionError::KeyOutOfRegion,
        9,
        None,
        None,
    )) else {
        panic!("out-of-region error must keep its kind");
    };
    assert_eq!(out.current_range, None);

    let native::error::Kind::NotLeader(leader) = error_kind(execution_error(
        ExecutionError::NotLeader {
            leader_peer_id: Some(3),
            leader_store_id: Some(7),
        },
        1,
        None,
        None,
    )) else {
        panic!("not-leader error must keep its kind");
    };
    assert_eq!(leader.leader_peer_id, Some(3));
    assert_eq!(leader.leader_store_id, Some(7));
}
