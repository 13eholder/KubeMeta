#![allow(dead_code)]
use std::collections::HashSet;
use std::num::NonZeroU32;
use std::pin::Pin;
use std::sync::Arc;
use std::time::{Instant, SystemTime, UNIX_EPOCH};

use kubemeta_proto::kubemeta::scheduler_server::Scheduler as SchedulerService;
use kubemeta_proto::kubemeta::{self as native};
use tokio::sync::{mpsc, watch};
use tonic::codegen::tokio_stream::wrappers::ReceiverStream;
use tonic::codegen::tokio_stream::{Stream, StreamExt};
use tonic::{Request, Response, Status, Streaming};

use crate::allocator::Allocator;
use crate::config::CanonicalAddress;
use crate::error::{FatalError, OperationError, RequestError};
use crate::metadata::Metadata;
use crate::model::{
    BootstrapInput, BootstrapRecord, ClusterId, IdRange, MetaId, PeerId, PeerProgressRecord,
    PeerRecord, RegionEpoch, RegionHeartbeat, RegionId, RegionRecord, RegionRoute, ScanQuery,
    ScanResult, StoreId, StoreRecord, StoreStats,
};
use crate::tso::TsoAllocator;

pub(crate) const MAX_ALLOC_COUNT: u32 = 10_000;

#[derive(Clone)]
pub struct Scheduler {
    metadata: Arc<Metadata>,
    allocator: Arc<Allocator>,
    tso: Arc<TsoAllocator>,
}

impl Scheduler {
    pub(crate) fn new(
        metadata: Arc<Metadata>,
        allocator: Arc<Allocator>,
        tso: Arc<TsoAllocator>,
    ) -> Self {
        Self {
            metadata,
            allocator,
            tso,
        }
    }
}

#[tonic::async_trait]
impl SchedulerService for Scheduler {
    type RegionHeartbeatStream = Pin<
        Box<dyn Stream<Item = Result<native::RegionHeartbeatResponse, Status>> + Send + 'static>,
    >;
    type TsoStream =
        Pin<Box<dyn Stream<Item = Result<native::TsoResponse, Status>> + Send + 'static>>;

    async fn get_members(
        &self,
        _request: Request<native::GetMembersRequest>,
    ) -> Result<Response<native::GetMembersResponse>, Status> {
        ensure_serving(&self.metadata)?;
        let cluster_id = self.metadata.cluster_id();
        let member = self.metadata.member();
        Ok(Response::new(native::GetMembersResponse {
            header: Some(response_header(cluster_id, None)),
            members: vec![native::SchedulerMember {
                id: member.id,
                address: member.address.to_string(),
            }],
            leader_member_id: Some(member.id),
        }))
    }

    async fn is_bootstrapped(
        &self,
        request: Request<native::IsBootstrappedRequest>,
    ) -> Result<Response<native::IsBootstrappedResponse>, Status> {
        ensure_serving(&self.metadata)?;
        let cluster_id = self.metadata.cluster_id();
        let mut request = request.into_inner();
        let header = request.header.take();
        if let Err(error) = request_cluster(header, cluster_id) {
            return Ok(Response::new(is_bootstrapped_error(cluster_id, error)));
        }
        Ok(Response::new(native::IsBootstrappedResponse {
            header: Some(response_header(cluster_id, None)),
            bootstrapped: self.metadata.is_bootstrapped(),
        }))
    }

    async fn bootstrap(
        &self,
        request: Request<native::BootstrapRequest>,
    ) -> Result<Response<native::BootstrapResponse>, Status> {
        ensure_serving(&self.metadata)?;
        let cluster_id = self.metadata.cluster_id();
        let mut request = request.into_inner();
        let header = request.header.take();
        if let Err(error) = request_cluster(header, cluster_id) {
            return Ok(Response::new(bootstrap_error(cluster_id, error)));
        }
        let input = match decode_bootstrap(request, &self.allocator) {
            Ok(input) => input,
            Err(error) => return Ok(Response::new(bootstrap_error(cluster_id, error))),
        };
        match self.metadata.bootstrap(input).await {
            Ok(_record) => Ok(Response::new(native::BootstrapResponse {
                header: Some(response_header(cluster_id, None)),
            })),
            Err(OperationError::Request(error)) => {
                Ok(Response::new(bootstrap_error(cluster_id, error)))
            }
            Err(OperationError::Fatal(error)) => Err(unavailable(error)),
        }
    }

    async fn alloc_id(
        &self,
        request: Request<native::AllocIdRequest>,
    ) -> Result<Response<native::AllocIdResponse>, Status> {
        ensure_serving(&self.metadata)?;
        let cluster_id = self.metadata.cluster_id();
        let mut request = request.into_inner();
        let header = request.header.take();
        if let Err(error) = request_cluster(header, cluster_id) {
            return Ok(Response::new(alloc_id_error(cluster_id, error)));
        }
        let count = match decode_alloc_count(request.count) {
            Ok(count) => count,
            Err(error) => return Ok(Response::new(alloc_id_error(cluster_id, error))),
        };
        match self.allocator.allocate(count).await {
            Ok(range) => {
                let mut response = encode_id_range(range);
                response.header = Some(response_header(cluster_id, None));
                Ok(Response::new(response))
            }
            Err(OperationError::Request(error)) => {
                Ok(Response::new(alloc_id_error(cluster_id, error)))
            }
            Err(OperationError::Fatal(error)) => Err(unavailable(error)),
        }
    }

    async fn put_store(
        &self,
        request: Request<native::PutStoreRequest>,
    ) -> Result<Response<native::PutStoreResponse>, Status> {
        ensure_serving(&self.metadata)?;
        let cluster_id = self.metadata.cluster_id();
        let mut request = request.into_inner();
        let header = request.header.take();
        if let Err(error) = request_cluster(header, cluster_id) {
            return Ok(Response::new(put_store_error(cluster_id, error)));
        }
        let (store_id, client_address, peer_address) = match decode_store(request.store) {
            Ok(store) => store,
            Err(error) => return Ok(Response::new(put_store_error(cluster_id, error))),
        };
        let issued = match self.allocator.require_issued(store_id) {
            Ok(issued) => issued,
            Err(error) => return Ok(Response::new(put_store_error(cluster_id, error))),
        };
        match self
            .metadata
            .put_store(issued, client_address, peer_address)
            .await
        {
            Ok(record) => Ok(Response::new(native::PutStoreResponse {
                header: Some(response_header(cluster_id, None)),
                store: Some(encode_store(record)),
            })),
            Err(OperationError::Request(error)) => {
                Ok(Response::new(put_store_error(cluster_id, error)))
            }
            Err(OperationError::Fatal(error)) => Err(unavailable(error)),
        }
    }

    async fn get_store(
        &self,
        request: Request<native::GetStoreRequest>,
    ) -> Result<Response<native::GetStoreResponse>, Status> {
        ensure_serving(&self.metadata)?;
        let cluster_id = self.metadata.cluster_id();
        let mut request = request.into_inner();
        let header = request.header.take();
        if let Err(error) = request_cluster(header, cluster_id) {
            return Ok(Response::new(get_store_error(cluster_id, error)));
        }
        let store_id = match decode_store_id(request.store_id, "store_id") {
            Ok(store_id) => store_id,
            Err(error) => return Ok(Response::new(get_store_error(cluster_id, error))),
        };
        match self.metadata.get_store(store_id) {
            Ok(record) => Ok(Response::new(native::GetStoreResponse {
                header: Some(response_header(cluster_id, None)),
                store: Some(encode_store(record)),
            })),
            Err(error) => Ok(Response::new(get_store_error(cluster_id, error))),
        }
    }

    async fn get_all_stores(
        &self,
        request: Request<native::GetAllStoresRequest>,
    ) -> Result<Response<native::GetAllStoresResponse>, Status> {
        ensure_serving(&self.metadata)?;
        let cluster_id = self.metadata.cluster_id();
        let mut request = request.into_inner();
        let header = request.header.take();
        if let Err(error) = request_cluster(header, cluster_id) {
            return Ok(Response::new(get_all_stores_error(cluster_id, error)));
        }
        Ok(Response::new(native::GetAllStoresResponse {
            header: Some(response_header(cluster_id, None)),
            stores: self
                .metadata
                .all_stores()
                .into_iter()
                .map(encode_store)
                .collect(),
        }))
    }

    async fn store_heartbeat(
        &self,
        request: Request<native::StoreHeartbeatRequest>,
    ) -> Result<Response<native::StoreHeartbeatResponse>, Status> {
        ensure_serving(&self.metadata)?;
        let cluster_id = self.metadata.cluster_id();
        let mut request = request.into_inner();
        let header = request.header.take();
        if let Err(error) = request_cluster(header, cluster_id) {
            return Ok(Response::new(store_heartbeat_error(cluster_id, error)));
        }
        let (store_id, stats) = match decode_store_heartbeat(request) {
            Ok(heartbeat) => heartbeat,
            Err(error) => return Ok(Response::new(store_heartbeat_error(cluster_id, error))),
        };
        match self.metadata.store_heartbeat(store_id, stats) {
            Ok(()) => Ok(Response::new(native::StoreHeartbeatResponse {
                header: Some(response_header(cluster_id, None)),
                scheduler_time_unix_ms: scheduler_time_unix_ms()?,
                store_state: native::StoreState::Up as i32,
            })),
            Err(error) => Ok(Response::new(store_heartbeat_error(cluster_id, error))),
        }
    }

    async fn region_heartbeat(
        &self,
        request: Request<Streaming<native::RegionHeartbeatRequest>>,
    ) -> Result<Response<Self::RegionHeartbeatStream>, Status> {
        let metadata = Arc::clone(&self.metadata);
        ensure_serving(&metadata)?;
        let fatal = metadata.subscribe_fatal();
        let (tx, rx) = mpsc::channel(1);
        tokio::spawn(run_region_heartbeat(
            metadata,
            fatal,
            request.into_inner(),
            tx,
        ));
        Ok(Response::new(Box::pin(ReceiverStream::new(rx))))
    }

    async fn tso(
        &self,
        request: Request<Streaming<native::TsoRequest>>,
    ) -> Result<Response<Self::TsoStream>, Status> {
        let metadata = Arc::clone(&self.metadata);
        ensure_serving(&metadata)?;
        let fatal = metadata.subscribe_fatal();
        let tso = Arc::clone(&self.tso);
        let (tx, rx) = mpsc::channel(1);
        let task = tokio::spawn(run_tso_stream(
            Arc::clone(&metadata),
            fatal,
            tso,
            request.into_inner(),
            tx,
        ));
        supervise_tso_task(metadata, task);
        Ok(Response::new(Box::pin(ReceiverStream::new(rx))))
    }

    async fn get_region(
        &self,
        request: Request<native::GetRegionRequest>,
    ) -> Result<Response<native::GetRegionResponse>, Status> {
        ensure_serving(&self.metadata)?;
        let cluster_id = self.metadata.cluster_id();
        let mut request = request.into_inner();
        let header = request.header.take();
        if let Err(error) = request_cluster(header, cluster_id) {
            return Ok(Response::new(get_region_error(cluster_id, error)));
        }
        match self.metadata.get_region(&request.key) {
            Ok(route) => Ok(Response::new(native::GetRegionResponse {
                header: Some(response_header(cluster_id, None)),
                route: Some(encode_route(route)),
            })),
            Err(error) => Ok(Response::new(get_region_error(cluster_id, error))),
        }
    }

    async fn get_region_by_id(
        &self,
        request: Request<native::GetRegionByIdRequest>,
    ) -> Result<Response<native::GetRegionByIdResponse>, Status> {
        ensure_serving(&self.metadata)?;
        let cluster_id = self.metadata.cluster_id();
        let mut request = request.into_inner();
        let header = request.header.take();
        if let Err(error) = request_cluster(header, cluster_id) {
            return Ok(Response::new(get_region_by_id_error(cluster_id, error)));
        }
        let region_id = match decode_region_id(request.region_id, "region_id") {
            Ok(region_id) => region_id,
            Err(error) => return Ok(Response::new(get_region_by_id_error(cluster_id, error))),
        };
        match self.metadata.get_region_by_id(region_id) {
            Ok(route) => Ok(Response::new(native::GetRegionByIdResponse {
                header: Some(response_header(cluster_id, None)),
                route: Some(encode_route(route)),
            })),
            Err(error) => Ok(Response::new(get_region_by_id_error(cluster_id, error))),
        }
    }

    async fn scan_regions(
        &self,
        request: Request<native::ScanRegionsRequest>,
    ) -> Result<Response<native::ScanRegionsResponse>, Status> {
        ensure_serving(&self.metadata)?;
        let cluster_id = self.metadata.cluster_id();
        let mut request = request.into_inner();
        let header = request.header.take();
        if let Err(error) = request_cluster(header, cluster_id) {
            return Ok(Response::new(scan_regions_error(cluster_id, error)));
        }
        let query = match decode_scan_bounds(request) {
            Ok(query) => query,
            Err(error) => return Ok(Response::new(scan_regions_error(cluster_id, error))),
        };
        match self.metadata.scan_regions(query) {
            Ok(result) => {
                let mut response = encode_scan(result);
                response.header = Some(response_header(cluster_id, None));
                Ok(Response::new(response))
            }
            Err(error) => Ok(Response::new(scan_regions_error(cluster_id, error))),
        }
    }
}

async fn run_region_heartbeat<I>(
    metadata: Arc<Metadata>,
    mut fatal: watch::Receiver<bool>,
    mut input: I,
    tx: mpsc::Sender<Result<native::RegionHeartbeatResponse, Status>>,
) where
    I: Stream<Item = Result<native::RegionHeartbeatRequest, Status>> + Unpin,
{
    loop {
        let request = tokio::select! {
            _ = fatal.wait_for(|poisoned| *poisoned) => break,
            message = input.next() => match message {
                Some(Ok(request)) => request,
                Some(Err(_)) | None => break,
            },
        };
        if metadata.ensure_serving().is_err() {
            break;
        }
        let response = region_heartbeat_response(&metadata, request);
        if tx.send(Ok(response)).await.is_err() {
            break;
        }
    }
}

async fn run_tso_stream<I>(
    metadata: Arc<Metadata>,
    mut fatal: watch::Receiver<bool>,
    tso: Arc<TsoAllocator>,
    mut input: I,
    tx: mpsc::Sender<Result<native::TsoResponse, Status>>,
) where
    I: Stream<Item = Result<native::TsoRequest, Status>> + Unpin,
{
    loop {
        let message = tokio::select! {
            _ = fatal.wait_for(|poisoned| *poisoned) => break,
            message = input.next() => message,
        };
        let request = match message {
            Some(Ok(request)) => request,
            Some(Err(status)) => {
                send_tso_status(&mut fatal, &tx, status).await;
                break;
            }
            None => break,
        };
        let response = tso_response(&metadata, &tso, request).await;
        match response {
            Err(status) => {
                send_tso_status(&mut fatal, &tx, status).await;
                break;
            }
            Ok(response) => {
                let sent = tokio::select! {
                    _ = fatal.wait_for(|poisoned| *poisoned) => false,
                    result = tx.send(Ok(response)) => result.is_ok(),
                };
                if !sent {
                    break;
                }
            }
        }
    }
}

async fn send_tso_status(
    fatal: &mut watch::Receiver<bool>,
    tx: &mpsc::Sender<Result<native::TsoResponse, Status>>,
    status: Status,
) {
    tokio::select! {
        biased;
        _ = tx.send(Err(status)) => {}
        _ = fatal.wait_for(|poisoned| *poisoned) => {}
    }
}

fn supervise_tso_task(metadata: Arc<Metadata>, task: tokio::task::JoinHandle<()>) {
    tokio::spawn(async move {
        if let Err(source) = task.await {
            let _ = metadata.report_tso_task_failure(source);
        }
    });
}

enum TsoRequestMode {
    Peek {
        min_revision: i64,
    },
    Allocate {
        count: NonZeroU32,
        min_revision: i64,
    },
}

fn decode_tso_request(
    request: native::TsoRequest,
    cluster_id: ClusterId,
) -> Result<TsoRequestMode, RequestError> {
    request_cluster(request.header, cluster_id)?;
    if request.min_revision < 0 {
        return Err(RequestError::InvalidArgument {
            field: "min_revision",
            reason: "minimum revision must be non-negative".to_owned(),
        });
    }
    if request.peek {
        if request.count != 0 {
            return Err(RequestError::InvalidArgument {
                field: "count",
                reason: "peek count must be zero".to_owned(),
            });
        }
        return Ok(TsoRequestMode::Peek {
            min_revision: request.min_revision,
        });
    }
    let Some(count) = NonZeroU32::new(request.count) else {
        return Err(RequestError::InvalidArgument {
            field: "count",
            reason: "allocation count must be non-zero".to_owned(),
        });
    };
    Ok(TsoRequestMode::Allocate {
        count,
        min_revision: request.min_revision,
    })
}

async fn tso_response(
    metadata: &Metadata,
    tso: &Arc<TsoAllocator>,
    request: native::TsoRequest,
) -> Result<native::TsoResponse, Status> {
    let cluster_id = metadata.cluster_id();
    if let Err(error) = metadata.ensure_serving() {
        return Err(unavailable(error));
    }
    let mode = match decode_tso_request(request, cluster_id) {
        Ok(mode) => mode,
        Err(error) => return Ok(tso_error(cluster_id, error)),
    };
    match mode {
        TsoRequestMode::Peek { min_revision } => match tso.peek(min_revision).await {
            Ok(current_revision) => Ok(native::TsoResponse {
                header: Some(response_header(cluster_id, None)),
                first_revision: 0,
                count: 0,
                current_revision,
            }),
            Err(OperationError::Request(error)) => Ok(tso_error(cluster_id, error)),
            Err(OperationError::Fatal(error)) => Err(unavailable(error)),
        },
        TsoRequestMode::Allocate {
            count,
            min_revision,
        } => match tso.allocate(count, min_revision).await {
            Ok(allocation) => Ok(native::TsoResponse {
                header: Some(response_header(cluster_id, None)),
                first_revision: allocation.first_revision,
                count: allocation.count.get(),
                current_revision: allocation.current_revision,
            }),
            Err(OperationError::Request(error)) => Ok(tso_error(cluster_id, error)),
            Err(OperationError::Fatal(error)) => Err(unavailable(error)),
        },
    }
}

fn tso_error(cluster_id: ClusterId, error: RequestError) -> native::TsoResponse {
    native::TsoResponse {
        header: Some(error_header(cluster_id, error)),
        first_revision: 0,
        count: 0,
        current_revision: 0,
    }
}

fn region_heartbeat_response(
    metadata: &Metadata,
    mut request: native::RegionHeartbeatRequest,
) -> native::RegionHeartbeatResponse {
    let cluster_id = metadata.cluster_id();
    let header = request.header.take();
    if let Err(error) = request_cluster(header, cluster_id) {
        return region_heartbeat_error(cluster_id, error);
    }
    let heartbeat = match decode_region_heartbeat(request) {
        Ok(heartbeat) => heartbeat,
        Err(error) => return region_heartbeat_error(cluster_id, error),
    };
    let region_id = heartbeat.region.id.get();
    match metadata.region_heartbeat(heartbeat) {
        Ok(_outcome) => native::RegionHeartbeatResponse {
            header: Some(response_header(cluster_id, None)),
            region_id,
        },
        Err(error) => region_heartbeat_error(cluster_id, error),
    }
}

fn ensure_serving(metadata: &Metadata) -> Result<(), Status> {
    metadata.ensure_serving().map_err(unavailable)
}

fn unavailable(error: Arc<FatalError>) -> Status {
    Status::unavailable(error.to_string())
}

fn request_cluster(
    header: Option<native::RequestHeader>,
    expected: ClusterId,
) -> Result<(), RequestError> {
    let Some(header) = header else {
        return Err(RequestError::InvalidArgument {
            field: "header",
            reason: "request header is required".to_owned(),
        });
    };
    if header.cluster_id != expected.get() {
        return Err(RequestError::ClusterIdMismatch {
            expected,
            actual: header.cluster_id,
        });
    }
    Ok(())
}

fn response_header(cluster_id: ClusterId, error: Option<native::Error>) -> native::ResponseHeader {
    native::ResponseHeader {
        cluster_id: cluster_id.get(),
        error,
    }
}

fn request_error(error: RequestError) -> native::Error {
    match error {
        RequestError::InvalidArgument { field, reason } => invalid_argument(field, &reason),
        RequestError::ClusterIdMismatch { expected, actual } => {
            cluster_id_mismatch(expected.get(), actual)
        }
        RequestError::StoreNotFound(id) => native::Error {
            message: format!("store {} is not registered", id.get()),
            kind: Some(native::error::Kind::StoreNotFound(native::StoreNotFound {
                store_id: id.get(),
            })),
        },
        RequestError::AddressOccupied { address, owner } => native::Error {
            message: format!("address {address} is occupied by store {}", owner.get()),
            kind: Some(native::error::Kind::AddressOccupied(
                native::AddressOccupied {
                    address: address.to_string(),
                    owner_store_id: owner.get(),
                },
            )),
        },
        RequestError::AlreadyBootstrapped(record) => {
            let winner = encode_bootstrap_error(record);
            native::Error {
                message: format!(
                    "cluster is already bootstrapped by store {} region {} peer {}",
                    winner.store_id, winner.region_id, winner.peer_id
                ),
                kind: Some(native::error::Kind::AlreadyBootstrapped(winner)),
            }
        }
        RequestError::RegionNotFound(id) => {
            let region_id = id.map_or(0, |id| id.get());
            let message = match id {
                Some(id) => format!("region {} is not registered", id.get()),
                None => "no region covers the requested key".to_owned(),
            };
            native::Error {
                message,
                kind: Some(native::error::Kind::RegionNotFound(
                    native::RegionNotFound { region_id },
                )),
            }
        }
        RequestError::EpochMismatch { requested, current } => native::Error {
            message: format!(
                "region epoch mismatch: requested version {} conf_ver {}, current version {} conf_ver {}",
                requested.version, requested.conf_ver, current.version, current.conf_ver
            ),
            kind: Some(native::error::Kind::EpochMismatch(native::EpochMismatch {
                region_id: 0,
                requested_epoch: Some(encode_epoch(requested)),
                current_epoch: Some(encode_epoch(current)),
            })),
        },
        RequestError::IdExhausted => native::Error {
            message: "metadata id space is exhausted".to_owned(),
            kind: Some(native::error::Kind::IdExhausted(native::IdExhausted {})),
        },
    }
}

fn invalid_argument(field: &'static str, reason: &str) -> native::Error {
    native::Error {
        message: format!("invalid {field}: {reason}"),
        kind: Some(native::error::Kind::InvalidRequest(
            native::InvalidRequest {
                cause: Some(native::invalid_request::Cause::Argument(
                    native::InvalidArgument {
                        field: field.to_owned(),
                        reason: reason.to_owned(),
                    },
                )),
            },
        )),
    }
}

fn cluster_id_mismatch(expected: u64, actual: u64) -> native::Error {
    native::Error {
        message: format!("cluster id mismatch: expected {expected}, actual {actual}"),
        kind: Some(native::error::Kind::InvalidRequest(
            native::InvalidRequest {
                cause: Some(native::invalid_request::Cause::ClusterIdMismatch(
                    native::ClusterIdMismatch {
                        expected_cluster_id: expected,
                        actual_cluster_id: actual,
                    },
                )),
            },
        )),
    }
}

fn error_header(cluster_id: ClusterId, error: RequestError) -> native::ResponseHeader {
    response_header(cluster_id, Some(request_error(error)))
}

fn is_bootstrapped_error(
    cluster_id: ClusterId,
    error: RequestError,
) -> native::IsBootstrappedResponse {
    native::IsBootstrappedResponse {
        header: Some(error_header(cluster_id, error)),
        bootstrapped: false,
    }
}

fn bootstrap_error(cluster_id: ClusterId, error: RequestError) -> native::BootstrapResponse {
    native::BootstrapResponse {
        header: Some(error_header(cluster_id, error)),
    }
}

fn alloc_id_error(cluster_id: ClusterId, error: RequestError) -> native::AllocIdResponse {
    native::AllocIdResponse {
        header: Some(error_header(cluster_id, error)),
        first_id: 0,
        count: 0,
    }
}

fn put_store_error(cluster_id: ClusterId, error: RequestError) -> native::PutStoreResponse {
    native::PutStoreResponse {
        header: Some(error_header(cluster_id, error)),
        store: None,
    }
}

fn get_store_error(cluster_id: ClusterId, error: RequestError) -> native::GetStoreResponse {
    native::GetStoreResponse {
        header: Some(error_header(cluster_id, error)),
        store: None,
    }
}

fn get_all_stores_error(
    cluster_id: ClusterId,
    error: RequestError,
) -> native::GetAllStoresResponse {
    native::GetAllStoresResponse {
        header: Some(error_header(cluster_id, error)),
        stores: Vec::new(),
    }
}

fn store_heartbeat_error(
    cluster_id: ClusterId,
    error: RequestError,
) -> native::StoreHeartbeatResponse {
    native::StoreHeartbeatResponse {
        header: Some(error_header(cluster_id, error)),
        scheduler_time_unix_ms: 0,
        store_state: native::StoreState::Unspecified as i32,
    }
}

fn region_heartbeat_error(
    cluster_id: ClusterId,
    error: RequestError,
) -> native::RegionHeartbeatResponse {
    native::RegionHeartbeatResponse {
        header: Some(error_header(cluster_id, error)),
        region_id: 0,
    }
}

fn get_region_error(cluster_id: ClusterId, error: RequestError) -> native::GetRegionResponse {
    native::GetRegionResponse {
        header: Some(error_header(cluster_id, error)),
        route: None,
    }
}

fn get_region_by_id_error(
    cluster_id: ClusterId,
    error: RequestError,
) -> native::GetRegionByIdResponse {
    native::GetRegionByIdResponse {
        header: Some(error_header(cluster_id, error)),
        route: None,
    }
}

fn scan_regions_error(cluster_id: ClusterId, error: RequestError) -> native::ScanRegionsResponse {
    native::ScanRegionsResponse {
        header: Some(error_header(cluster_id, error)),
        routes: Vec::new(),
        more: false,
    }
}

fn decode_alloc_count(count: u32) -> Result<NonZeroU32, RequestError> {
    match NonZeroU32::new(count) {
        Some(count) if count.get() <= MAX_ALLOC_COUNT => Ok(count),
        _ => Err(RequestError::InvalidArgument {
            field: "count",
            reason: format!("alloc count must be in 1..={MAX_ALLOC_COUNT}"),
        }),
    }
}

fn decode_meta_id(value: u64, field: &'static str) -> Result<MetaId, RequestError> {
    MetaId::try_from(value).map_err(|_| RequestError::InvalidArgument {
        field,
        reason: format!("{value} is not a valid metadata id"),
    })
}

fn decode_store_id(value: u64, field: &'static str) -> Result<StoreId, RequestError> {
    decode_meta_id(value, field).map(StoreId::from)
}

fn decode_region_id(value: u64, field: &'static str) -> Result<RegionId, RequestError> {
    decode_meta_id(value, field).map(RegionId::from)
}

fn decode_peer_id(value: u64, field: &'static str) -> Result<PeerId, RequestError> {
    decode_meta_id(value, field).map(PeerId::from)
}

fn decode_store(
    store: Option<native::Store>,
) -> Result<(MetaId, CanonicalAddress, CanonicalAddress), RequestError> {
    let Some(store) = store else {
        return Err(RequestError::InvalidArgument {
            field: "store",
            reason: "store is required".to_owned(),
        });
    };
    let id = decode_meta_id(store.store_id, "store.store_id")?;
    let client_address = decode_address(&store.client_address, "store.client_address")?;
    let peer_address = decode_address(&store.peer_address, "store.peer_address")?;
    Ok((id, client_address, peer_address))
}

fn decode_address(input: &str, field: &'static str) -> Result<CanonicalAddress, RequestError> {
    CanonicalAddress::parse(input).map_err(|error| RequestError::InvalidArgument {
        field,
        reason: error.to_string(),
    })
}

fn decode_bootstrap(
    request: native::BootstrapRequest,
    allocator: &Allocator,
) -> Result<BootstrapInput, RequestError> {
    let store_id = decode_store_id(request.store_id, "store_id")?;
    let Some(region) = request.region else {
        return Err(RequestError::InvalidArgument {
            field: "region",
            reason: "bootstrap region is required".to_owned(),
        });
    };
    let region_id = decode_region_id(region.region_id, "region.region_id")?;
    if region.peers.is_empty() {
        return Err(RequestError::InvalidArgument {
            field: "region.peers",
            reason: "bootstrap region requires at least one peer".to_owned(),
        });
    }
    let mut peers = Vec::with_capacity(region.peers.len());
    let mut peer_ids = HashSet::with_capacity(region.peers.len());
    let mut peer_stores = HashSet::with_capacity(region.peers.len());
    for peer in region.peers {
        let peer_id = decode_peer_id(peer.peer_id, "region.peers")?;
        let peer_store_id = decode_store_id(peer.store_id, "region.peers")?;
        if !peer_ids.insert(peer_id.get()) || !peer_stores.insert(peer_store_id.get()) {
            return Err(RequestError::InvalidArgument {
                field: "region.peers",
                reason: "bootstrap peers must have unique peer and store ids".to_owned(),
            });
        }
        peers.push(PeerRecord {
            id: peer_id,
            store_id: peer_store_id,
        });
    }
    if !peer_stores.contains(&store_id.get()) {
        return Err(RequestError::InvalidArgument {
            field: "region.peers",
            reason: "peer stores must include the bootstrapped store".to_owned(),
        });
    }
    let Some(range) = region.range else {
        return Err(RequestError::InvalidArgument {
            field: "region.range",
            reason: "bootstrap region interval is required".to_owned(),
        });
    };
    let Some(epoch) = region.epoch else {
        return Err(RequestError::InvalidArgument {
            field: "region.epoch",
            reason: "bootstrap region epoch is required".to_owned(),
        });
    };
    peers.sort_by_key(|peer| peer.id);
    allocator.require_issued(store_id.meta_id())?;
    let region_proof = allocator.require_issued(region_id.meta_id())?;
    let peer_proofs = peers
        .iter()
        .map(|peer| allocator.require_issued(peer.id.meta_id()))
        .collect::<Result<Vec<_>, _>>()?;
    Ok(BootstrapInput {
        store_id,
        region: RegionRecord {
            id: region_id,
            start_key: range.start_key,
            end_key: range.end_key,
            epoch: RegionEpoch {
                version: epoch.version,
                conf_ver: epoch.conf_ver,
            },
            peers,
        },
        region_id: region_proof,
        peer_ids: peer_proofs,
    })
}

fn decode_store_heartbeat(
    request: native::StoreHeartbeatRequest,
) -> Result<(StoreId, StoreStats), RequestError> {
    let store_id = decode_store_id(request.store_id, "store_id")?;
    let stats = StoreStats {
        capacity_bytes: request.capacity_bytes,
        available_bytes: request.available_bytes,
        replica_count: request.replica_count,
        observed_at: Instant::now(),
    };
    Ok((store_id, stats))
}

fn decode_region_heartbeat(
    request: native::RegionHeartbeatRequest,
) -> Result<RegionHeartbeat, RequestError> {
    let Some(region) = request.region else {
        return Err(RequestError::InvalidArgument {
            field: "region",
            reason: "heartbeat region is required".to_owned(),
        });
    };
    let region_id = decode_region_id(region.region_id, "region.region_id")?;
    let mut peers = Vec::with_capacity(region.peers.len());
    for peer in region.peers {
        peers.push(PeerRecord {
            id: decode_peer_id(peer.peer_id, "region.peers")?,
            store_id: decode_store_id(peer.store_id, "region.peers")?,
        });
    }
    let Some(range) = region.range else {
        return Err(RequestError::InvalidArgument {
            field: "region.range",
            reason: "heartbeat region interval is required".to_owned(),
        });
    };
    let Some(epoch) = region.epoch else {
        return Err(RequestError::InvalidArgument {
            field: "region.epoch",
            reason: "heartbeat region epoch is required".to_owned(),
        });
    };
    let Some(leader) = request.leader else {
        return Err(RequestError::InvalidArgument {
            field: "region.leader",
            reason: "heartbeat leader is required".to_owned(),
        });
    };
    let leader = PeerRecord {
        id: decode_peer_id(leader.peer_id, "region.leader")?,
        store_id: decode_store_id(leader.store_id, "region.leader")?,
    };
    let mut progress = Vec::with_capacity(request.progress.len());
    for entry in request.progress {
        progress.push(PeerProgressRecord {
            peer_id: decode_peer_id(entry.peer_id, "progress")?,
            matched_index: entry.matched_index,
        });
    }
    peers.sort_by_key(|peer| peer.id);
    progress.sort_by_key(|entry| entry.peer_id);
    Ok(RegionHeartbeat {
        region: RegionRecord {
            id: region_id,
            start_key: range.start_key,
            end_key: range.end_key,
            epoch: RegionEpoch {
                version: epoch.version,
                conf_ver: epoch.conf_ver,
            },
            peers,
        },
        leader,
        leader_term: request.leader_term,
        watermark: request.watermark,
        compact_revision: request.compact_revision,
        leader_last_log_index: request.leader_last_log_index,
        progress,
    })
}

fn decode_scan_bounds(request: native::ScanRegionsRequest) -> Result<ScanQuery, RequestError> {
    let Some(limit) = NonZeroU32::new(request.limit) else {
        return Err(RequestError::InvalidArgument {
            field: "limit",
            reason: "scan limit must be non-zero".to_owned(),
        });
    };
    Ok(ScanQuery {
        start: request.start_key,
        end: request.end_key,
        limit,
    })
}

fn scheduler_time_unix_ms() -> Result<i64, Status> {
    let elapsed = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(|error| {
            Status::internal(format!("system clock is before the unix epoch: {error}"))
        })?;
    i64::try_from(elapsed.as_millis())
        .map_err(|error| Status::internal(format!("unix milli timestamp is out of range: {error}")))
}

fn encode_store(record: StoreRecord) -> native::Store {
    native::Store {
        store_id: record.id.get(),
        client_address: record.client_address.to_string(),
        peer_address: record.peer_address.to_string(),
    }
}

fn encode_epoch(epoch: RegionEpoch) -> native::RegionEpoch {
    native::RegionEpoch {
        version: epoch.version,
        conf_ver: epoch.conf_ver,
    }
}

fn encode_peer(record: PeerRecord) -> native::Peer {
    native::Peer {
        peer_id: record.id.get(),
        store_id: record.store_id.get(),
    }
}

fn encode_region(record: RegionRecord) -> native::Region {
    native::Region {
        region_id: record.id.get(),
        range: Some(native::Interval {
            start_key: record.start_key,
            end_key: record.end_key,
        }),
        epoch: Some(encode_epoch(record.epoch)),
        peers: record.peers.into_iter().map(encode_peer).collect(),
    }
}

fn encode_route(route: RegionRoute) -> native::RegionRoute {
    native::RegionRoute {
        region: Some(encode_region(route.region)),
        leader: route.leader.map(encode_peer),
        leader_term: route.leader_term,
    }
}

fn encode_id_range(range: IdRange) -> native::AllocIdResponse {
    native::AllocIdResponse {
        header: None,
        first_id: range.first().get(),
        count: range.count().get(),
    }
}

fn encode_bootstrap_error(record: BootstrapRecord) -> native::AlreadyBootstrapped {
    native::AlreadyBootstrapped {
        store_id: record.store_id.get(),
        region_id: record.region.id.get(),
        peer_id: record
            .region
            .peers
            .iter()
            .map(|peer| peer.id.get())
            .min()
            .unwrap_or(0),
    }
}

fn encode_scan(result: ScanResult) -> native::ScanRegionsResponse {
    native::ScanRegionsResponse {
        header: None,
        routes: result.routes.into_iter().map(encode_route).collect(),
        more: result.more,
    }
}

#[cfg(test)]
#[path = "../tests/unit/service.rs"]
mod tests;
