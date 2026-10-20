use openraft::error::{Fatal, InstallSnapshotError, RaftError, SnapshotMismatch};
use openraft::raft::{AppendEntriesResponse, InstallSnapshotResponse, VoteResponse};
use openraft::{CommittedLeaderId, LeaderId, LogId, SnapshotSegmentId, Vote};

use super::*;

fn vote(term: u64, node_id: u64) -> Vote<u64> {
    Vote {
        leader_id: LeaderId::new(term, node_id),
        committed: false,
    }
}

#[test]
fn test_vote_wire_projection_roundtrip() {
    let granted = VoteResponse {
        vote: vote(2, 4),
        vote_granted: true,
        last_log_id: Some(LogId::new(CommittedLeaderId::new(2, 4), 9)),
    };
    let ok: VoteResponsePayload = Ok(granted);
    let payload = encode_vote_response(&ok).unwrap();
    assert_eq!(decode_vote_response(&payload).unwrap(), ok);

    let fatal: VoteResponsePayload = Err(Fatal::Stopped);
    let payload = encode_vote_response(&fatal).unwrap();
    assert_eq!(decode_vote_response(&payload).unwrap(), fatal);
}

#[test]
fn test_append_wire_projection_roundtrip() {
    let ok: AppendEntriesResponsePayload = Ok(AppendEntriesResponse::PartialSuccess(Some(
        LogId::new(CommittedLeaderId::new(3, 5), 12),
    )));
    let payload = encode_append_entries_response(&ok).unwrap();
    assert_eq!(decode_append_entries_response(&payload).unwrap(), ok);

    let fatal: AppendEntriesResponsePayload = Err(Fatal::Panicked);
    let payload = encode_append_entries_response(&fatal).unwrap();
    assert_eq!(decode_append_entries_response(&payload).unwrap(), fatal);
}

#[test]
fn test_install_snapshot_error_roundtrip() {
    let error: InstallSnapshotResponsePayload = Err(RaftError::APIError(
        InstallSnapshotError::SnapshotMismatch(SnapshotMismatch {
            expect: SnapshotSegmentId {
                id: String::from("3-12-1"),
                offset: 0,
            },
            got: SnapshotSegmentId {
                id: String::from("9-9-9"),
                offset: 64,
            },
        }),
    ));
    let payload = encode_install_snapshot_response(&error).unwrap();
    match decode_install_snapshot_response(&payload).unwrap() {
        Err(RaftError::APIError(InstallSnapshotError::SnapshotMismatch(mismatch))) => {
            assert_eq!(mismatch.expect.id, "3-12-1");
            assert_eq!(mismatch.got.id, "9-9-9");
            assert_eq!(mismatch.got.offset, 64);
        }
        other => panic!("snapshot mismatch must survive the wire, got {other:?}"),
    }

    let ok: InstallSnapshotResponsePayload = Ok(InstallSnapshotResponse { vote: vote(4, 5) });
    let payload = encode_install_snapshot_response(&ok).unwrap();
    assert_eq!(decode_install_snapshot_response(&payload).unwrap(), ok);
}
