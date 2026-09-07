use std::pin::Pin;

use proto::etcdserverpb::lease_server::Lease;
use proto::etcdserverpb::{
    LeaseGrantRequest, LeaseGrantResponse, LeaseKeepAliveRequest, LeaseKeepAliveResponse,
    LeaseLeasesRequest, LeaseLeasesResponse, LeaseRevokeRequest, LeaseRevokeResponse,
    LeaseTimeToLiveRequest, LeaseTimeToLiveResponse,
};
use tonic::codegen::tokio_stream::Stream;
use tonic::{Request, Response, Status, Streaming};

use crate::command::{LeaseCommand, LeaseGrantCommand};

pub struct LeaseStore {}

#[tonic::async_trait]
impl Lease for LeaseStore {
    type LeaseKeepAliveStream =
        Pin<Box<dyn Stream<Item = Result<LeaseKeepAliveResponse, Status>> + Send + 'static>>;

    async fn lease_grant(
        &self,
        _request: Request<LeaseGrantRequest>,
    ) -> Result<Response<LeaseGrantResponse>, Status> {
        Err(Status::unimplemented("LeaseGrant is not implemented"))
    }

    async fn lease_revoke(
        &self,
        _request: Request<LeaseRevokeRequest>,
    ) -> Result<Response<LeaseRevokeResponse>, Status> {
        Err(Status::unimplemented("LeaseRevoke is not implemented"))
    }

    async fn lease_keep_alive(
        &self,
        _request: Request<Streaming<LeaseKeepAliveRequest>>,
    ) -> Result<Response<Self::LeaseKeepAliveStream>, Status> {
        Err(Status::unimplemented("LeaseKeepAlive is not implemented"))
    }

    async fn lease_time_to_live(
        &self,
        _request: Request<LeaseTimeToLiveRequest>,
    ) -> Result<Response<LeaseTimeToLiveResponse>, Status> {
        Err(Status::unimplemented("LeaseTimeToLive is not implemented"))
    }

    async fn lease_leases(
        &self,
        _request: Request<LeaseLeasesRequest>,
    ) -> Result<Response<LeaseLeasesResponse>, Status> {
        Err(Status::unimplemented("LeaseLeases is not implemented"))
    }
}

impl TryFrom<LeaseGrantRequest> for LeaseCommand {
    type Error = Status;

    fn try_from(request: LeaseGrantRequest) -> Result<Self, Self::Error> {
        if request.ttl <= 0 {
            return Err(Status::invalid_argument("lease grant TTL must be positive"));
        }

        Ok(Self::Grant(LeaseGrantCommand {
            ttl: request.ttl,
            id: request.id,
        }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    mod command {
        mod lease {
            use super::super::*;
            use crate::command::{LeaseCommand, LeaseGrantCommand};

            #[test]
            fn test_lease_grant_supported() {
                assert_eq!(
                    LeaseCommand::try_from(LeaseGrantRequest { ttl: 60, id: 7 }).unwrap(),
                    LeaseCommand::Grant(LeaseGrantCommand { ttl: 60, id: 7 })
                );
            }

            #[test]
            fn test_lease_grant_unsupported() {
                for ttl in [0, -1] {
                    let error =
                        LeaseCommand::try_from(LeaseGrantRequest { ttl, id: 0 }).unwrap_err();
                    assert_eq!(error.code(), tonic::Code::InvalidArgument);
                }
            }
        }
    }
}
