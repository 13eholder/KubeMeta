use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use kubemeta_proto::kubemeta as native;
use kubemeta_proto::kubemeta::scheduler_client::SchedulerClient;
use kubemeta_proto::kubemeta::scheduler_server::{Scheduler as SchedulerService, SchedulerServer};
use tokio::net::TcpListener;
use tokio::sync::{mpsc, oneshot};
use tokio::task::JoinHandle;
use tokio::time::Instant;
use tonic::codegen::tokio_stream::wrappers::ReceiverStream;
use tonic::codegen::tokio_stream::{Stream, StreamExt};
use tonic::transport::server::TcpIncoming;
use tonic::transport::{Channel, Endpoint, Server as TonicServer};
use tonic::{Request, Response, Status, Streaming};

static DIR_COUNTER: AtomicU32 = AtomicU32::new(0);

pub(crate) struct TempDir {
    path: PathBuf,
}

impl TempDir {
    pub(crate) fn new(tag: &str) -> Self {
        let id = DIR_COUNTER.fetch_add(1, Ordering::SeqCst);
        let pid = std::process::id();
        let path = std::env::temp_dir().join(format!("kubemeta-server-unit-{pid}-{id}-{tag}"));
        Self { path }
    }

    pub(crate) fn path(&self) -> &Path {
        &self.path
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.path);
    }
}

pub(crate) struct SchedulerHarness {
    _dir: TempDir,
    server: Option<scheduler::Server>,
    shutdown: Option<oneshot::Sender<()>>,
    serving: Option<JoinHandle<Result<(), scheduler::ServeError>>>,
    address: SocketAddr,
}

impl SchedulerHarness {
    pub(crate) async fn reserve(cluster_id: u64) -> Self {
        let dir = TempDir::new("scheduler");
        let config = scheduler::Config::new(
            cluster_id,
            SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0),
            "http://127.0.0.1:2380",
            dir.path().to_path_buf(),
            1_000,
        )
        .expect("scheduler config must be valid");
        let server = scheduler::start(config)
            .await
            .expect("scheduler must reserve its endpoint");
        let address = server.local_addr();
        Self {
            _dir: dir,
            server: Some(server),
            shutdown: None,
            serving: None,
            address,
        }
    }

    pub(crate) fn address(&self) -> SocketAddr {
        self.address
    }

    pub(crate) fn endpoint(&self) -> String {
        let address = self.address;
        format!("http://{address}")
    }

    pub(crate) async fn serve(&mut self) {
        self.serve_after(Duration::ZERO);
        wait_until_connectable(self.address).await;
    }

    pub(crate) fn serve_after(&mut self, delay: Duration) {
        let server = self
            .server
            .take()
            .expect("scheduler reserved but not serving");
        let (shutdown, receiver) = oneshot::channel();
        self.shutdown = Some(shutdown);
        self.serving = Some(tokio::spawn(async move {
            tokio::time::sleep(delay).await;
            server
                .serve(async move {
                    let _ = receiver.await;
                })
                .await
        }));
    }

    pub(crate) async fn stop(&mut self) {
        if let Some(shutdown) = self.shutdown.take() {
            let _ = shutdown.send(());
        }
        if let Some(serving) = self.serving.take() {
            serving.abort();
            let _ = tokio::time::timeout(Duration::from_secs(10), serving).await;
        }
    }
}

async fn wait_until_connectable(address: SocketAddr) {
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if tokio::net::TcpStream::connect(address).await.is_ok() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .expect("scheduler endpoint must become connectable");
}

#[derive(Default)]
struct ProxyState {
    bootstrap_drops: AtomicU32,
    bootstrap_requests: Mutex<Vec<native::BootstrapRequest>>,
    region_heartbeat_drops: AtomicU32,
    region_heartbeat_requests: Mutex<Vec<native::RegionHeartbeatRequest>>,
    store_heartbeats: AtomicU32,
    region_heartbeat_streams: AtomicU32,
    failed_store_heartbeats: Mutex<Vec<Instant>>,
    calls: Mutex<Vec<&'static str>>,
}

#[derive(Clone)]
pub(crate) struct Proxy {
    endpoint: String,
    inner: SchedulerClient<Channel>,
    state: Arc<ProxyState>,
}

impl Proxy {
    pub(crate) fn new(endpoint: &str) -> Self {
        let channel = Endpoint::from_shared(endpoint.to_owned())
            .expect("proxy target endpoint must be valid")
            .connect_lazy();
        Self {
            endpoint: endpoint.to_owned(),
            inner: SchedulerClient::new(channel),
            state: Arc::new(ProxyState::default()),
        }
    }

    async fn client(&self) -> Result<SchedulerClient<Channel>, Status> {
        let endpoint = Endpoint::from_shared(self.endpoint.clone())
            .expect("proxy target endpoint must be valid");
        endpoint
            .connect()
            .await
            .map(SchedulerClient::new)
            .map_err(|_error| Status::unavailable("scheduler is unreachable"))
    }

    pub(crate) async fn served(
        &self,
    ) -> (SocketAddr, JoinHandle<Result<(), tonic::transport::Error>>) {
        let listener = TcpListener::bind(SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0))
            .await
            .expect("proxy endpoint must bind");
        let address = listener.local_addr().expect("proxy endpoint address");
        let serving = tokio::spawn(
            TonicServer::builder()
                .add_service(SchedulerServer::new(self.clone()))
                .serve_with_incoming(TcpIncoming::from(listener)),
        );
        (address, serving)
    }

    pub(crate) fn drop_bootstrap_responses(&self, count: u32) {
        self.state.bootstrap_drops.store(count, Ordering::SeqCst);
    }

    pub(crate) fn drop_first_region_heartbeat_response(&self) {
        self.state.region_heartbeat_drops.store(1, Ordering::SeqCst);
    }

    pub(crate) fn bootstrap_requests(&self) -> Vec<native::BootstrapRequest> {
        self.state.bootstrap_requests.lock().unwrap().clone()
    }

    pub(crate) fn store_heartbeats(&self) -> u32 {
        self.state.store_heartbeats.load(Ordering::SeqCst)
    }

    pub(crate) fn region_heartbeat_streams(&self) -> u32 {
        self.state.region_heartbeat_streams.load(Ordering::SeqCst)
    }

    pub(crate) fn region_heartbeat_requests(&self) -> Vec<native::RegionHeartbeatRequest> {
        self.state.region_heartbeat_requests.lock().unwrap().clone()
    }

    pub(crate) fn failed_store_heartbeats(&self) -> usize {
        self.state.failed_store_heartbeats.lock().unwrap().len()
    }

    pub(crate) fn failed_store_heartbeat_gaps(&self) -> Vec<Duration> {
        let attempts = self.state.failed_store_heartbeats.lock().unwrap();
        attempts.windows(2).map(|pair| pair[1] - pair[0]).collect()
    }

    pub(crate) fn calls(&self) -> Vec<&'static str> {
        self.state.calls.lock().unwrap().clone()
    }

    fn record(&self, call: &'static str) {
        self.state.calls.lock().unwrap().push(call);
    }

    fn take_region_heartbeat_drop(&self) -> bool {
        if self.state.region_heartbeat_drops.load(Ordering::SeqCst) == 0 {
            return false;
        }
        self.state
            .region_heartbeat_drops
            .fetch_sub(1, Ordering::SeqCst);
        true
    }
}

#[tonic::async_trait]
impl SchedulerService for Proxy {
    type RegionHeartbeatStream = Pin<
        Box<dyn Stream<Item = Result<native::RegionHeartbeatResponse, Status>> + Send + 'static>,
    >;
    type TsoStream =
        Pin<Box<dyn Stream<Item = Result<native::TsoResponse, Status>> + Send + 'static>>;

    async fn get_members(
        &self,
        _request: Request<native::GetMembersRequest>,
    ) -> Result<Response<native::GetMembersResponse>, Status> {
        self.record("members");
        let mut client = self.client().await?;
        client.get_members(native::GetMembersRequest {}).await
    }

    async fn is_bootstrapped(
        &self,
        _request: Request<native::IsBootstrappedRequest>,
    ) -> Result<Response<native::IsBootstrappedResponse>, Status> {
        Err(Status::unimplemented("is_bootstrapped is not proxied"))
    }

    async fn bootstrap(
        &self,
        request: Request<native::BootstrapRequest>,
    ) -> Result<Response<native::BootstrapResponse>, Status> {
        let request = request.into_inner();
        self.record("bootstrap");
        self.state
            .bootstrap_requests
            .lock()
            .unwrap()
            .push(request.clone());
        let mut client = self.client().await?;
        let response = client.bootstrap(request).await?;
        if self.state.bootstrap_drops.load(Ordering::SeqCst) > 0 {
            self.state.bootstrap_drops.fetch_sub(1, Ordering::SeqCst);
            return std::future::pending().await;
        }
        Ok(response)
    }

    async fn alloc_id(
        &self,
        request: Request<native::AllocIdRequest>,
    ) -> Result<Response<native::AllocIdResponse>, Status> {
        self.record("alloc");
        let mut client = self.client().await?;
        client.alloc_id(request.into_inner()).await
    }

    async fn put_store(
        &self,
        request: Request<native::PutStoreRequest>,
    ) -> Result<Response<native::PutStoreResponse>, Status> {
        self.record("put_store");
        let mut client = self.client().await?;
        client.put_store(request.into_inner()).await
    }

    async fn get_store(
        &self,
        _request: Request<native::GetStoreRequest>,
    ) -> Result<Response<native::GetStoreResponse>, Status> {
        Err(Status::unimplemented("get_store is not proxied"))
    }

    async fn get_all_stores(
        &self,
        request: Request<native::GetAllStoresRequest>,
    ) -> Result<Response<native::GetAllStoresResponse>, Status> {
        self.record("get_all_stores");
        let mut client = self.client().await?;
        client.get_all_stores(request.into_inner()).await
    }

    async fn store_heartbeat(
        &self,
        request: Request<native::StoreHeartbeatRequest>,
    ) -> Result<Response<native::StoreHeartbeatResponse>, Status> {
        self.record("store_heartbeat");
        self.state.store_heartbeats.fetch_add(1, Ordering::SeqCst);
        let result = match self.client().await {
            Ok(mut client) => client.store_heartbeat(request.into_inner()).await,
            Err(status) => Err(status),
        };
        if result.is_err() {
            self.state
                .failed_store_heartbeats
                .lock()
                .unwrap()
                .push(Instant::now());
        }
        result
    }

    async fn region_heartbeat(
        &self,
        request: Request<Streaming<native::RegionHeartbeatRequest>>,
    ) -> Result<Response<Self::RegionHeartbeatStream>, Status> {
        self.record("region_heartbeat");
        self.state
            .region_heartbeat_streams
            .fetch_add(1, Ordering::SeqCst);
        let state = Arc::clone(&self.state);
        let upstream = request.into_inner().map(move |item| {
            let request = item.expect("region heartbeat request stream failed");
            state
                .region_heartbeat_requests
                .lock()
                .unwrap()
                .push(request.clone());
            request
        });
        let response = self.inner.clone().region_heartbeat(upstream).await?;
        let stream = response.into_inner();
        let stream: Self::RegionHeartbeatStream = if self.take_region_heartbeat_drop() {
            Box::pin(stream.skip(1))
        } else {
            Box::pin(stream)
        };
        Ok(Response::new(stream))
    }

    async fn tso(
        &self,
        request: Request<Streaming<native::TsoRequest>>,
    ) -> Result<Response<Self::TsoStream>, Status> {
        self.record("tso");
        let mut upstream_client = self.client().await?;
        let (requests, request_receiver) = mpsc::channel::<native::TsoRequest>(1);
        let (responses, response_receiver) =
            mpsc::channel::<Result<native::TsoResponse, Status>>(1);
        let mut inbound = request.into_inner();
        let input_responses = responses.clone();
        tokio::spawn(async move {
            loop {
                match inbound.message().await {
                    Ok(Some(request)) => {
                        if requests.send(request).await.is_err() {
                            break;
                        }
                    }
                    Ok(None) => break,
                    Err(error) => {
                        let _ = input_responses.send(Err(error)).await;
                        break;
                    }
                }
            }
        });
        tokio::spawn(async move {
            let forwarded = async {
                let response = upstream_client
                    .tso(ReceiverStream::new(request_receiver))
                    .await?;
                let mut stream = response.into_inner();
                while let Some(message) = stream.message().await? {
                    if responses.send(Ok(message)).await.is_err() {
                        break;
                    }
                }
                Ok::<(), Status>(())
            };
            if let Err(error) = forwarded.await {
                let _ = responses.send(Err(error)).await;
            }
        });
        Ok(Response::new(Box::pin(ReceiverStream::new(
            response_receiver,
        ))))
    }

    async fn get_region(
        &self,
        request: Request<native::GetRegionRequest>,
    ) -> Result<Response<native::GetRegionResponse>, Status> {
        self.record("get_region");
        let mut client = self.client().await?;
        client.get_region(request.into_inner()).await
    }

    async fn get_region_by_id(
        &self,
        _request: Request<native::GetRegionByIdRequest>,
    ) -> Result<Response<native::GetRegionByIdResponse>, Status> {
        Err(Status::unimplemented("get_region_by_id is not proxied"))
    }

    async fn scan_regions(
        &self,
        _request: Request<native::ScanRegionsRequest>,
    ) -> Result<Response<native::ScanRegionsResponse>, Status> {
        Err(Status::unimplemented("scan_regions is not proxied"))
    }
}

pub(crate) struct SchedulerView {
    pub(crate) bootstrapped: bool,
    pub(crate) stores: Vec<native::Store>,
    pub(crate) routes: Vec<native::RegionRoute>,
}

pub(crate) fn scheduler_client(address: SocketAddr) -> SchedulerClient<Channel> {
    let endpoint = Endpoint::from_shared(format!("http://{address}"))
        .expect("scheduler endpoint must be valid");
    SchedulerClient::new(endpoint.connect_lazy())
}

pub(crate) async fn scheduler_view(address: SocketAddr, cluster_id: u64) -> SchedulerView {
    let mut client = scheduler_client(address);
    let bootstrapped = client
        .is_bootstrapped(native::IsBootstrappedRequest {
            header: Some(native::RequestHeader { cluster_id }),
        })
        .await
        .expect("is bootstrapped must succeed")
        .into_inner()
        .bootstrapped;
    let stores = client
        .get_all_stores(native::GetAllStoresRequest {
            header: Some(native::RequestHeader { cluster_id }),
        })
        .await
        .expect("get all stores must succeed")
        .into_inner()
        .stores;
    let routes = client
        .scan_regions(native::ScanRegionsRequest {
            header: Some(native::RequestHeader { cluster_id }),
            start_key: None,
            end_key: None,
            limit: 10,
        })
        .await
        .expect("scan regions must succeed")
        .into_inner()
        .routes;
    SchedulerView {
        bootstrapped,
        stores,
        routes,
    }
}
