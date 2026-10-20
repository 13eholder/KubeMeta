use std::time::Duration;

use openraft::error::{RPCError, RaftError};
use openraft::network::RPCTypes;
use openraft::{LeaderId, Vote};

use super::*;

fn vote(term: u64, node_id: u64) -> Vote<u64> {
    Vote {
        leader_id: LeaderId::new(term, node_id),
        committed: false,
    }
}

#[test]
fn test_invalid_peer_address() {
    let network = Network::new(
        7,
        3,
        11,
        12,
        &PeerNode {
            store_id: 77,
            peer_address: String::from("not an address"),
        },
    );
    assert!(network.client.is_err());
}

#[test]
fn test_status_classification() {
    let hard_ttl = Duration::from_millis(1500);
    match classify_status(
        RPCTypes::Vote,
        hard_ttl,
        tonic::Status::unavailable("connection refused"),
    ) {
        TransportFailure::Unreachable { .. } => {}
        other => panic!("Unavailable must map to Unreachable, got {other:?}"),
    }
    match classify_status(
        RPCTypes::Vote,
        hard_ttl,
        tonic::Status::deadline_exceeded("request deadline"),
    ) {
        TransportFailure::Timeout {
            action,
            hard_ttl: ttl,
        } => {
            assert_eq!(action, RPCTypes::Vote);
            assert_eq!(ttl, hard_ttl);
        }
        other => panic!("DeadlineExceeded must map to Timeout, got {other:?}"),
    }
    match classify_status(
        RPCTypes::AppendEntries,
        hard_ttl,
        tonic::Status::internal("malformed payload"),
    ) {
        TransportFailure::Network { .. } => {}
        other => panic!("other codes must map to Network, got {other:?}"),
    }
}

#[test]
fn test_transport_failure_rpc_error_mapping() {
    let hard_ttl = Duration::from_millis(1500);
    let timeout = TransportFailure::Timeout {
        action: RPCTypes::AppendEntries,
        hard_ttl,
    };
    match timeout.into_rpc_error::<RaftError<u64>>(5, 9) {
        RPCError::Timeout(timeout) => {
            assert_eq!(timeout.id, 5);
            assert_eq!(timeout.target, 9);
            assert_eq!(timeout.timeout, hard_ttl);
        }
        other => panic!("Timeout failure must map to RPCError::Timeout, got {other:?}"),
    }
    assert!(matches!(
        TransportFailure::Unreachable {
            message: String::from("reset")
        }
        .into_rpc_error::<RaftError<u64>>(5, 9),
        RPCError::Unreachable(_)
    ));
    assert!(matches!(
        TransportFailure::Network {
            message: String::from("decode failed")
        }
        .into_rpc_error::<RaftError<u64>>(5, 9),
        RPCError::Network(_)
    ));
}

#[tokio::test]
async fn test_vote_connection_refused() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    drop(listener);
    let mut network = Network::new(
        7,
        3,
        11,
        12,
        &PeerNode {
            store_id: 77,
            peer_address: format!("{address}"),
        },
    );
    let error = network
        .vote(
            openraft::raft::VoteRequest::new(vote(2, 11), None),
            RPCOption::new(Duration::from_secs(1)),
        )
        .await
        .unwrap_err();
    assert!(matches!(error, RPCError::Unreachable(_)));
}

#[tokio::test]
async fn test_vote_hard_ttl_stalled_connection() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut network = Network::new(
        7,
        3,
        11,
        12,
        &PeerNode {
            store_id: 77,
            peer_address: listener.local_addr().unwrap().to_string(),
        },
    );
    let ttl = Duration::from_millis(35);
    let error = network
        .vote(
            openraft::raft::VoteRequest::new(vote(2, 11), None),
            RPCOption::new(ttl),
        )
        .await
        .unwrap_err();
    let RPCError::Timeout(timeout) = error else {
        panic!("unresponsive TCP endpoint must consume the caller's hard TTL");
    };
    assert_eq!(timeout.action, RPCTypes::Vote);
    assert_eq!(timeout.id, 11);
    assert_eq!(timeout.target, 12);
    assert_eq!(timeout.timeout, ttl);
    drop(listener);
}
