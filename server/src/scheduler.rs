use std::collections::{BTreeMap, VecDeque};
use std::future::Future;
use std::net::SocketAddrV4;
use std::num::NonZeroU32;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use kubemeta_proto::kubemeta as native;
use kubemeta_proto::kubemeta::scheduler_client::SchedulerClient;
use tokio::sync::{Mutex, mpsc};
use tokio::time::{Instant, sleep, timeout_at};
use tonic::codegen::tokio_stream::wrappers::ReceiverStream;
use tonic::transport::{Channel, Endpoint};
use tonic::{Status, Streaming};

use crate::command::{RegionRoute, Store};

mod convert;
mod discovery;
mod heartbeat;
mod tso;

pub(crate) use self::convert::{
    BootstrapInput, IdRange, RegionHeartbeat, SchedulerError, StoreHeartbeat,
};
pub(crate) use self::discovery::AddressWorker;
pub(crate) use self::heartbeat::{
    RegionHeartbeatScheduler, RegionHeartbeatWorker, RegionRetry, StoreHeartbeatWorker,
};
pub(crate) use self::tso::TsoWorker;

pub(crate) const REQUEST_DEADLINE: Duration = Duration::from_secs(10);
pub(crate) const STORE_HEARTBEAT_INTERVAL: Duration = Duration::from_secs(10);
pub(crate) const STORE_HEARTBEAT_RETRY: Duration = Duration::from_secs(1);
pub(crate) const STORE_HEARTBEAT_MAX_ATTEMPTS: u32 = 5;
pub(crate) const REGION_HEARTBEAT_INTERVAL: Duration = Duration::from_secs(60);
pub(crate) const REGION_HEARTBEAT_RETRY: Duration = Duration::from_secs(1);
pub(crate) const REGION_HEARTBEAT_MAX_FAILURES: u32 = 5;
pub(crate) const REGION_HEARTBEAT_BUFFER: usize = 64;
const TSO_STREAM_BUFFER: usize = 1;

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) enum HeartbeatState {
    #[default]
    Pending,
    Active {
        store: StoreHeartbeat,
        regions: BTreeMap<u64, RegionHeartbeat>,
    },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ControlPlaneOperation {
    Discover,
    AllocId,
    PutStore,
    Bootstrap,
    GetRegion,
    GetAllStores,
}

impl std::fmt::Display for ControlPlaneOperation {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let name = match self {
            Self::Discover => "discover",
            Self::AllocId => "alloc id",
            Self::PutStore => "put store",
            Self::Bootstrap => "bootstrap",
            Self::GetRegion => "get region",
            Self::GetAllStores => "get all stores",
        };
        f.write_str(name)
    }
}

#[derive(Debug, thiserror::Error)]
pub(crate) enum ClientRunError {
    #[error("revision request receiver closed before stop")]
    RevisionRequestsClosed,
    #[error("peer address request receiver closed before stop")]
    AddressRequestsClosed,
    #[error("heartbeat state receiver closed")]
    HeartbeatStateClosed,
    #[error("store heartbeat for store {store_id} failed {consecutive_failures} times")]
    StoreHeartbeat {
        store_id: u64,
        consecutive_failures: u32,
        #[source]
        source: SchedulerError,
    },
    #[error("region heartbeat for region {region_id} failed {consecutive_failures} times")]
    RegionHeartbeat {
        region_id: u64,
        consecutive_failures: u32,
        #[source]
        source: SchedulerError,
    },
    #[error("client {worker} worker ended before stop")]
    WorkerExited { worker: &'static str },
    #[error("client worker join failed")]
    WorkerJoin(#[source] tokio::task::JoinError),
}

macro_rules! unary {
    ($client:ident, $request:expr, $method:ident, $decode:expr) => {{
        let deadline = Instant::now() + REQUEST_DEADLINE;
        let request = $request;
        let response = timed($client.inner.$method(request), deadline).await;
        convert::validate($client.cluster_id, response.header.as_ref())?;
        Ok(($decode)(response))
    }};
}

#[derive(Clone)]
pub(crate) struct Client {
    inner: SchedulerClient<Channel>,
    cluster_id: u64,
    tso: Arc<Mutex<Option<TsoStream>>>,
}

impl Client {
    pub(crate) async fn connect(endpoint: SocketAddrV4) -> Result<Self, SchedulerError> {
        let channel = Endpoint::from_shared(format!("http://{endpoint}"))
            .expect("scheduler endpoint must be a valid URI")
            .connect_lazy();
        let mut client = Self {
            inner: SchedulerClient::new(channel),
            cluster_id: 0,
            tso: Arc::new(Mutex::new(None)),
        };
        client.cluster_id = client.discover_cluster().await?;
        Ok(client)
    }

    pub(crate) fn cluster_id(&self) -> u64 {
        self.cluster_id
    }

    fn header(&self) -> Option<native::RequestHeader> {
        Some(native::RequestHeader {
            cluster_id: self.cluster_id,
        })
    }

    async fn discover_cluster(&mut self) -> Result<u64, SchedulerError> {
        let deadline = Instant::now() + REQUEST_DEADLINE;
        let response = timed(
            self.inner.get_members(native::GetMembersRequest {}),
            deadline,
        )
        .await;
        convert::validate_discovery(response.header.as_ref())
    }

    pub(crate) async fn alloc_id(&mut self, count: u32) -> Result<IdRange, SchedulerError> {
        assert_ne!(count, 0, "allocated id count must be positive");
        unary!(
            self,
            native::AllocIdRequest {
                header: self.header(),
                count,
            },
            alloc_id,
            |response: native::AllocIdResponse| {
                assert_eq!(
                    response.count, count,
                    "allocated id count must match the request"
                );
                IdRange::from(response)
            }
        )
    }

    pub(crate) async fn put_store(&mut self, store: &Store) -> Result<(), SchedulerError> {
        unary!(
            self,
            native::PutStoreRequest {
                header: self.header(),
                store: Some(store.into()),
            },
            put_store,
            |_: native::PutStoreResponse| ()
        )
    }

    pub(crate) async fn bootstrap(&mut self, input: &BootstrapInput) -> Result<(), SchedulerError> {
        unary!(
            self,
            native::BootstrapRequest {
                header: self.header(),
                region: Some((&input.region).into()),
                store_id: input.store_id,
            },
            bootstrap,
            |_: native::BootstrapResponse| ()
        )
    }

    pub(crate) async fn get_region(&mut self, key: Bytes) -> Result<RegionRoute, SchedulerError> {
        unary!(
            self,
            native::GetRegionRequest {
                header: self.header(),
                key,
            },
            get_region,
            |response: native::GetRegionResponse| {
                let route = response
                    .route
                    .expect("get region response must carry a route");
                RegionRoute::from(route)
            }
        )
    }

    pub(crate) async fn get_region_by_id(
        &mut self,
        region_id: u64,
    ) -> Result<RegionRoute, SchedulerError> {
        unary!(
            self,
            native::GetRegionByIdRequest {
                header: self.header(),
                region_id,
            },
            get_region_by_id,
            |response: native::GetRegionByIdResponse| {
                let route = response
                    .route
                    .expect("get region by id response must carry a route");
                RegionRoute::from(route)
            }
        )
    }

    async fn get_store(&mut self, store_id: u64) -> Result<Store, SchedulerError> {
        unary!(
            self,
            native::GetStoreRequest {
                header: self.header(),
                store_id,
            },
            get_store,
            |response: native::GetStoreResponse| {
                let store = response
                    .store
                    .expect("get store response must carry the store");
                Store::from(store)
            }
        )
    }

    pub(crate) async fn get_all_stores(&mut self) -> Result<Vec<Store>, SchedulerError> {
        unary!(
            self,
            native::GetAllStoresRequest {
                header: self.header(),
            },
            get_all_stores,
            |response: native::GetAllStoresResponse| {
                response.stores.into_iter().map(Store::from).collect()
            }
        )
    }

    pub(crate) async fn register_store(&mut self, store: &Store) -> Result<(), SchedulerError> {
        let mut last = None;
        for attempt in 1..=STORE_HEARTBEAT_MAX_ATTEMPTS {
            match self.put_store(store).await {
                Ok(()) => return Ok(()),
                Err(error) => last = Some(error),
            }
            if attempt < STORE_HEARTBEAT_MAX_ATTEMPTS {
                sleep(STORE_HEARTBEAT_RETRY).await;
            }
        }
        Err(last.expect("store registration retries produce a failure"))
    }

    pub(crate) async fn store_heartbeat(
        &mut self,
        store: &Store,
        input: &StoreHeartbeat,
    ) -> Result<(), SchedulerError> {
        let mut last = None;
        for attempt in 1..=STORE_HEARTBEAT_MAX_ATTEMPTS {
            match self.store_heartbeat_once(input).await {
                Ok(()) => return Ok(()),
                Err(error) if error.is_store_not_found() => match self.put_store(store).await {
                    Ok(()) => return Ok(()),
                    Err(error) => last = Some(error),
                },
                Err(error) => last = Some(error),
            }
            if attempt < STORE_HEARTBEAT_MAX_ATTEMPTS {
                sleep(STORE_HEARTBEAT_RETRY).await;
            }
        }
        Err(last.expect("store heartbeat retries produce a failure"))
    }

    async fn store_heartbeat_once(&mut self, input: &StoreHeartbeat) -> Result<(), SchedulerError> {
        unary!(
            self,
            native::StoreHeartbeatRequest {
                header: self.header(),
                store_id: input.store_id,
                replica_count: input.replica_count,
            },
            store_heartbeat,
            |response: native::StoreHeartbeatResponse| convert::store_heartbeat_ack(&response)
        )
    }

    pub(crate) async fn tso_allocate(
        &self,
        count: NonZeroU32,
        min_revision: i64,
    ) -> Result<crate::command::TsoRange, SchedulerError> {
        let request = convert::tso_allocate_request(self.cluster_id, count, min_revision);
        let response = self.tso_exchange(request).await?;
        Ok(convert::checked_tso_allocation(
            response,
            count,
            min_revision,
        ))
    }

    pub(crate) async fn tso_peek(&self, min_revision: i64) -> Result<i64, SchedulerError> {
        let request = convert::tso_peek_request(self.cluster_id, min_revision);
        let response = self.tso_exchange(request).await?;
        Ok(convert::checked_tso_peek(response, min_revision))
    }

    async fn tso_exchange(
        &self,
        request: native::TsoRequest,
    ) -> Result<native::TsoResponse, SchedulerError> {
        let mut slot = self.tso.lock().await;
        let mut stream = match slot.take() {
            Some(stream) => stream,
            None => self.open_tso_stream().await,
        };
        let response = stream.exchange(request).await;
        let result = convert::validate(self.cluster_id, response.header.as_ref());
        *slot = Some(stream);
        result?;
        Ok(response)
    }

    async fn open_tso_stream(&self) -> TsoStream {
        let (requests, receiver) = mpsc::channel(TSO_STREAM_BUFFER);
        let response = timed(
            self.inner.clone().tso(ReceiverStream::new(receiver)),
            Instant::now() + REQUEST_DEADLINE,
        )
        .await;
        TsoStream {
            requests,
            responses: response,
        }
    }

    pub(crate) async fn open_region_heartbeat(&self) -> RegionHeartbeatSession {
        let (requests, receiver) = mpsc::channel(REGION_HEARTBEAT_BUFFER);
        let responses = timed(
            self.inner
                .clone()
                .region_heartbeat(ReceiverStream::new(receiver)),
            Instant::now() + REQUEST_DEADLINE,
        )
        .await;
        RegionHeartbeatSession {
            cluster_id: self.cluster_id,
            requests,
            responses,
            pending: VecDeque::new(),
            failures: BTreeMap::new(),
        }
    }
}

struct TsoStream {
    requests: mpsc::Sender<native::TsoRequest>,
    responses: Streaming<native::TsoResponse>,
}

impl TsoStream {
    async fn exchange(&mut self, request: native::TsoRequest) -> native::TsoResponse {
        self.requests
            .send(request)
            .await
            .unwrap_or_else(|_| panic!("TSO request stream closed"));
        self.responses
            .message()
            .await
            .unwrap_or_else(|status| panic!("scheduler TSO failed: {status}"))
            .unwrap_or_else(|| panic!("TSO response stream ended before a response"))
    }
}

struct PendingRegionHeartbeat {
    region_id: u64,
    deadline: Instant,
}

pub(crate) struct RegionHeartbeatSession {
    cluster_id: u64,
    requests: mpsc::Sender<native::RegionHeartbeatRequest>,
    responses: Streaming<native::RegionHeartbeatResponse>,
    pending: VecDeque<PendingRegionHeartbeat>,
    failures: BTreeMap<u64, u32>,
}

#[derive(Debug)]
pub(crate) enum RegionHeartbeatEvent {
    Accepted {
        region_id: u64,
    },
    Retry {
        region_id: u64,
    },
    Failed {
        region_id: u64,
        source: SchedulerError,
    },
}

impl RegionHeartbeatSession {
    pub(crate) fn try_send(&mut self, input: RegionHeartbeat) -> bool {
        let region_id = input.region_id;
        let request = convert::region_heartbeat_request(self.cluster_id, input);
        match self.requests.try_send(request) {
            Ok(()) => {
                self.pending.push_back(PendingRegionHeartbeat {
                    region_id,
                    deadline: Instant::now() + REQUEST_DEADLINE,
                });
                true
            }
            Err(mpsc::error::TrySendError::Full(_)) => false,
            Err(mpsc::error::TrySendError::Closed(_)) => {
                panic!("region heartbeat request stream is closed")
            }
        }
    }

    pub(crate) fn has_pending(&self) -> bool {
        !self.pending.is_empty()
    }

    pub(crate) async fn next_event(&mut self) -> RegionHeartbeatEvent {
        let deadline = match self.pending.front() {
            Some(front) => front.deadline,
            None => match self.responses.message().await {
                Ok(Some(_)) => {
                    panic!("region heartbeat response has no pending request")
                }
                Ok(None) => panic!("region heartbeat stream ended before a response"),
                Err(status) => panic!("scheduler region heartbeat failed: {status}"),
            },
        };
        let response = match timeout_at(deadline, self.responses.message()).await {
            Ok(Ok(Some(response))) => response,
            Ok(Ok(None)) => panic!("region heartbeat stream ended before a response"),
            Ok(Err(status)) => panic!("scheduler region heartbeat failed: {status}"),
            Err(_) => panic!("scheduler request deadline exceeded"),
        };
        let pending = self
            .pending
            .pop_front()
            .expect("region heartbeat pending request was checked");
        match convert::validate(self.cluster_id, response.header.as_ref()) {
            Ok(()) => {
                assert_eq!(
                    response.region_id, pending.region_id,
                    "region heartbeat response region mismatch"
                );
                self.failures.remove(&pending.region_id);
                RegionHeartbeatEvent::Accepted {
                    region_id: pending.region_id,
                }
            }
            Err(source) => {
                let failures = self.failures.entry(pending.region_id).or_insert(0);
                *failures += 1;
                if *failures >= REGION_HEARTBEAT_MAX_FAILURES {
                    RegionHeartbeatEvent::Failed {
                        region_id: pending.region_id,
                        source,
                    }
                } else {
                    RegionHeartbeatEvent::Retry {
                        region_id: pending.region_id,
                    }
                }
            }
        }
    }
}

async fn timed<T>(
    call: impl Future<Output = Result<tonic::Response<T>, Status>>,
    deadline: Instant,
) -> T {
    match timeout_at(deadline, call).await {
        Ok(Ok(response)) => response.into_inner(),
        Ok(Err(status)) => panic!("scheduler rpc failed: {status}"),
        Err(_elapsed) => panic!("scheduler request deadline exceeded"),
    }
}

#[cfg(test)]
#[path = "../tests/unit/scheduler/test_support.rs"]
pub(crate) mod test_support;

#[cfg(test)]
#[path = "../tests/unit/scheduler.rs"]
mod tests;
