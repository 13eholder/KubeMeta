use tonic::Code;

use super::*;

#[test]
fn test_peer_errors_map_to_grpc_status() {
    let unavailable = peer_status(PeerError::Unavailable);
    assert_eq!(unavailable.code(), Code::Unavailable);

    let unknown = peer_status(PeerError::OutcomeUnknown);
    assert_eq!(unknown.code(), Code::DeadlineExceeded);

    let future = peer_status(PeerError::FutureRevision);
    assert_eq!(future.code(), Code::OutOfRange);

    let mismatch = peer_status(PeerError::RegionMismatch);
    assert_eq!(mismatch.code(), Code::Internal);

    let out_of_region = peer_status(PeerError::KeyOutOfRegion);
    assert_eq!(out_of_region.code(), Code::FailedPrecondition);
}
