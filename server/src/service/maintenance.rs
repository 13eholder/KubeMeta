#![allow(dead_code)]
#![allow(unused_variables)]

use std::pin::Pin;

use proto::etcdserverpb::maintenance_server::Maintenance;
use proto::etcdserverpb::{
    AlarmRequest, AlarmResponse, DefragmentRequest, DefragmentResponse, DowngradeRequest,
    DowngradeResponse, HashKvRequest, HashKvResponse, HashRequest, HashResponse, MoveLeaderRequest,
    MoveLeaderResponse, SnapshotRequest, SnapshotResponse, StatusRequest, StatusResponse,
};
use tonic::codegen::tokio_stream::Stream;
use tonic::{Request, Response, Status};

use crate::command::MaintenanceCommand;

pub struct MaintenanceStore {}

#[tonic::async_trait]
impl Maintenance for MaintenanceStore {
    type SnapshotStream =
        Pin<Box<dyn Stream<Item = Result<SnapshotResponse, Status>> + Send + 'static>>;

    async fn alarm(
        &self,
        _request: Request<AlarmRequest>,
    ) -> Result<Response<AlarmResponse>, Status> {
        unimplemented!()
    }

    async fn status(
        &self,
        _request: Request<StatusRequest>,
    ) -> Result<Response<StatusResponse>, Status> {
        unimplemented!()
    }

    async fn defragment(
        &self,
        _request: Request<DefragmentRequest>,
    ) -> Result<Response<DefragmentResponse>, Status> {
        unimplemented!()
    }

    async fn hash(&self, _request: Request<HashRequest>) -> Result<Response<HashResponse>, Status> {
        unimplemented!()
    }

    async fn hash_kv(
        &self,
        _request: Request<HashKvRequest>,
    ) -> Result<Response<HashKvResponse>, Status> {
        unimplemented!()
    }

    async fn snapshot(
        &self,
        _request: Request<SnapshotRequest>,
    ) -> Result<Response<Self::SnapshotStream>, Status> {
        unimplemented!()
    }

    async fn move_leader(
        &self,
        _request: Request<MoveLeaderRequest>,
    ) -> Result<Response<MoveLeaderResponse>, Status> {
        unimplemented!()
    }

    async fn downgrade(
        &self,
        _request: Request<DowngradeRequest>,
    ) -> Result<Response<DowngradeResponse>, Status> {
        unimplemented!()
    }
}

impl From<StatusRequest> for MaintenanceCommand {
    fn from(_request: StatusRequest) -> Self {
        Self::Status
    }
}

#[cfg(test)]
mod tests {
    mod command {
        mod maintenance {
            use super::super::super::*;
            use crate::command::MaintenanceCommand;

            #[test]
            fn test_maintenance_status() {
                assert_eq!(
                    MaintenanceCommand::from(StatusRequest {}),
                    MaintenanceCommand::Status
                );
            }
        }
    }
}
