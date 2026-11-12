use std::sync::Arc;

use kubemeta_proto::kubemeta::{self as native};

use super::*;
use crate::command::{ExecutionError, OutcomeUnknownCause, RegionEpoch};

fn error_kind(error: native::Error) -> native::error::Kind {
    error.kind.expect("business errors must carry a typed kind")
}

#[test]
fn test_execution_error_kinds() {
    let read = execution_error(ExecutionError::ReadUnavailable {
        diagnostic: Some(Arc::from("read barrier failed")),
    });
    assert!(read.message.contains("read barrier failed"));
    assert!(matches!(
        error_kind(read),
        native::error::Kind::ReadUnavailable(_)
    ));

    let write = execution_error(ExecutionError::NotAdmitted {
        diagnostic: Some(Arc::from("admission failed")),
    });
    assert!(write.message.contains("admission failed"));
    assert!(matches!(
        error_kind(write),
        native::error::Kind::NotAdmitted(_)
    ));

    for (cause, expected) in [
        (
            OutcomeUnknownCause::Timeout,
            native::outcome_unknown::Cause::Timeout,
        ),
        (
            OutcomeUnknownCause::ReplyLost,
            native::outcome_unknown::Cause::ReplyLost,
        ),
        (
            OutcomeUnknownCause::ForwardToLeader,
            native::outcome_unknown::Cause::ForwardToLeader,
        ),
    ] {
        let native::error::Kind::OutcomeUnknown(unknown) =
            error_kind(execution_error(ExecutionError::OutcomeUnknown {
                cause,
                leader_peer_id: Some(3),
                leader_store_id: Some(7),
            }))
        else {
            panic!("outcome-unknown error must keep its kind");
        };
        assert_eq!(unknown.cause, expected as i32);
        assert_eq!(unknown.leader_peer_id, Some(3));
        assert_eq!(unknown.leader_store_id, Some(7));
    }

    let native::error::Kind::FutureRevision(future) =
        error_kind(execution_error(ExecutionError::FutureRevision {
            requested_revision: 5,
            current_revision: 4,
        }))
    else {
        panic!("future revision must keep its kind");
    };
    assert_eq!(future.requested_revision, 5);
    assert_eq!(future.current_revision, 4);

    let native::error::Kind::RegionNotFound(not_found) =
        error_kind(execution_error(ExecutionError::RegionNotFound {
            region_id: 9,
        }))
    else {
        panic!("missing region must keep its kind");
    };
    assert_eq!(not_found.region_id, 9);

    for error in [
        ExecutionError::RegionMismatch {
            requested_region_id: 2,
            actual_region_id: 1,
        },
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
        ExecutionError::KeyOutOfRegion,
    ] {
        assert!(matches!(
            error_kind(execution_error(error)),
            native::error::Kind::RouteMismatch(_)
        ));
    }

    let native::error::Kind::NotLeader(leader) =
        error_kind(execution_error(ExecutionError::NotLeader {
            leader_peer_id: Some(3),
            leader_store_id: Some(7),
        }))
    else {
        panic!("not-leader error must keep its kind");
    };
    assert_eq!(leader.leader_peer_id, Some(3));
    assert_eq!(leader.leader_store_id, Some(7));
}
