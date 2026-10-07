use super::*;
use crate::command::{LeaseCommand, LeaseGrantCommand};

#[test]
fn test_lease_grant_supported() {
    assert_eq!(
        LeaseCommand::try_from(LeaseGrantRequest {
            ttl: 60,
            id: 7,
            ..Default::default()
        })
        .unwrap(),
        LeaseCommand::Grant(LeaseGrantCommand { ttl: 60, id: 7 })
    );
}

#[test]
fn test_lease_grant_unsupported() {
    for ttl in [0, -1] {
        let error = LeaseCommand::try_from(LeaseGrantRequest {
            ttl,
            id: 0,
            ..Default::default()
        })
        .unwrap_err();
        assert_eq!(error.code(), tonic::Code::InvalidArgument);
    }
}
