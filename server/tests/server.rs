use std::error::Error as _;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::path::PathBuf;
use std::sync::atomic::{AtomicU32, AtomicU64, Ordering};
use std::time::Duration;

use bytes::Bytes;
use kubemeta_proto::kubemeta::cas_condition::Kind as ConditionKind;
use kubemeta_proto::kubemeta::cas_mutation::Kind as MutationKind;
use kubemeta_proto::kubemeta::cas_result::Kind as CasResultKind;
use kubemeta_proto::kubemeta::error::Kind as ErrorKind;
use kubemeta_proto::kubemeta::key_range::Kind as KeyKind;
use kubemeta_proto::kubemeta::kv_client::KvClient;
use kubemeta_proto::kubemeta::scheduler_client::SchedulerClient;
use kubemeta_proto::kubemeta::{
    AppliedPut, CasCondition, CasFailure, CasMutation, CasRequest, CasResponse, DeleteMutation,
    Error, GetAllStoresRequest, GetMembersRequest, GetRegionRequest, InvalidArgument, KeyInterval,
    KeyRange, RangeRequest, RangeResponse, RangeResult, RegionContext, RegionEpoch, RequestHeader,
    ResultMeta, ScanRegionsRequest, Store,
};
use server::{Config, RunError, Server};
use tokio::sync::oneshot;
use tonic::transport::{Channel, Endpoint};

const KEY: &[u8] = b"/registry/pods/default/pod-a";
const PEER_ADDRESS: &str = "127.0.0.1:0";
const READY_DEADLINE: Duration = Duration::from_secs(20);
const READY_POLL: Duration = Duration::from_millis(10);
const RPC_PROBE_TIMEOUT: Duration = Duration::from_secs(1);

/// 测试使用唯一目录，满足当前可信配置与 pristine data_dir 前置条件。
static DIR_COUNTER: AtomicU32 = AtomicU32::new(0);
static CLUSTER_ID_COUNTER: AtomicU64 = AtomicU64::new(0x1000);

fn unique_dir(tag: &str) -> PathBuf {
    let id = DIR_COUNTER.fetch_add(1, Ordering::SeqCst);
    std::env::temp_dir().join(format!("kubemeta-it-{}-{id}-{tag}", std::process::id()))
}

fn next_cluster_id() -> u64 {
    CLUSTER_ID_COUNTER.fetch_add(1, Ordering::SeqCst)
}

#[derive(Clone, Copy)]
struct Identity {
    cluster_id: u64,
    region_id: u64,
    store_id: u64,
    epoch_version: u64,
    epoch_conf_ver: u64,
}

impl Identity {
    fn header(&self) -> RequestHeader {
        RequestHeader {
            cluster_id: self.cluster_id,
        }
    }

    fn context(&self) -> RegionContext {
        RegionContext {
            region_id: self.region_id,
            epoch: Some(RegionEpoch {
                version: self.epoch_version,
                conf_ver: self.epoch_conf_ver,
            }),
        }
    }

    fn epoch(&self) -> RegionEpoch {
        RegionEpoch {
            version: self.epoch_version,
            conf_ver: self.epoch_conf_ver,
        }
    }
}

fn point(key: &[u8]) -> KeyRange {
    KeyRange {
        kind: Some(KeyKind::PointKey(Bytes::copy_from_slice(key))),
    }
}

fn interval(start: &[u8], end: &[u8]) -> KeyRange {
    KeyRange {
        kind: Some(KeyKind::Interval(KeyInterval {
            start_key: Bytes::copy_from_slice(start),
            end_key: Some(Bytes::copy_from_slice(end)),
        })),
    }
}

fn cas(
    id: Identity,
    key: &[u8],
    condition: ConditionKind,
    mutation: MutationKind,
    failure: CasFailure,
) -> CasRequest {
    CasRequest {
        header: Some(id.header()),
        context: Some(id.context()),
        key: Bytes::copy_from_slice(key),
        condition: Some(CasCondition {
            kind: Some(condition),
        }),
        mutation: Some(CasMutation {
            kind: Some(mutation),
        }),
        failure: failure as i32,
    }
}

fn create(id: Identity, key: &[u8], value: &[u8]) -> CasRequest {
    cas(
        id,
        key,
        ConditionKind::ModRevision(0),
        MutationKind::PutValue(Bytes::copy_from_slice(value)),
        CasFailure::Nothing,
    )
}

fn update(id: Identity, key: &[u8], mod_revision: i64, value: &[u8]) -> CasRequest {
    cas(
        id,
        key,
        ConditionKind::ModRevision(mod_revision),
        MutationKind::PutValue(Bytes::copy_from_slice(value)),
        CasFailure::ReadCurrent,
    )
}

fn version_update(id: Identity, key: &[u8], version: i64, value: &[u8]) -> CasRequest {
    cas(
        id,
        key,
        ConditionKind::Version(version),
        MutationKind::PutValue(Bytes::copy_from_slice(value)),
        CasFailure::ReadCurrent,
    )
}

fn delete_at(id: Identity, key: &[u8], mod_revision: i64) -> CasRequest {
    cas(
        id,
        key,
        ConditionKind::ModRevision(mod_revision),
        MutationKind::Delete(DeleteMutation {}),
        CasFailure::ReadCurrent,
    )
}

fn range(id: Identity, key_range: KeyRange, revision: i64) -> RangeRequest {
    RangeRequest {
        header: Some(id.header()),
        context: Some(id.context()),
        range: Some(key_range),
        revision,
        limit: 0,
        keys_only: false,
        count_only: false,
    }
}

fn cas_error(response: &CasResponse) -> &Error {
    response
        .header
        .as_ref()
        .expect("response header must be present")
        .error
        .as_ref()
        .expect("error response must carry the typed error")
}

fn range_error(response: &RangeResponse) -> &Error {
    response
        .header
        .as_ref()
        .expect("response header must be present")
        .error
        .as_ref()
        .expect("error response must carry the typed error")
}

fn error_kind(error: &Error) -> &ErrorKind {
    error
        .kind
        .as_ref()
        .expect("typed error kind must be present")
}

fn argument_error(error: &Error) -> &InvalidArgument {
    let ErrorKind::InvalidRequest(invalid) = error_kind(error) else {
        panic!("expected an invalid request error, got {error:?}");
    };
    let Some(kubemeta_proto::kubemeta::invalid_request::Cause::Argument(argument)) = &invalid.cause
    else {
        panic!("expected an argument cause, got {invalid:?}");
    };
    argument
}

fn execution(response: &CasResponse) -> &ResultMeta {
    response
        .execution
        .as_ref()
        .expect("success response must carry result metadata")
}

fn cas_kind(response: &CasResponse) -> &CasResultKind {
    response
        .result
        .as_ref()
        .expect("success response must carry a result")
        .kind
        .as_ref()
        .expect("cas result kind must be present")
}

fn range_result(response: &RangeResponse) -> &RangeResult {
    response
        .result
        .as_ref()
        .expect("success response must carry a result")
}

fn range_execution(response: &RangeResponse) -> &ResultMeta {
    response
        .execution
        .as_ref()
        .expect("success response must carry result metadata")
}

async fn cas_call(kv: &mut KvClient<Channel>, request: CasRequest) -> CasResponse {
    kv.compare_and_mutate(request).await.unwrap().into_inner()
}

async fn range_call(kv: &mut KvClient<Channel>, request: RangeRequest) -> RangeResponse {
    kv.range(request).await.unwrap().into_inner()
}

struct ServerDirs {
    data: PathBuf,
    snap: PathBuf,
}

impl ServerDirs {
    fn new() -> Self {
        Self {
            data: unique_dir("data"),
            snap: unique_dir("snap"),
        }
    }

    fn remove(&self) {
        let _ = std::fs::remove_dir_all(&self.data);
        let _ = std::fs::remove_dir_all(&self.snap);
    }
}

struct TestScheduler {
    directory: PathBuf,
    address: SocketAddr,
    shutdown: oneshot::Sender<()>,
    task: tokio::task::JoinHandle<Result<(), scheduler::ServeError>>,
}

impl TestScheduler {
    async fn start(cluster_id: u64) -> Self {
        Self::start_with_peers(cluster_id, 1).await
    }

    async fn start_with_peers(cluster_id: u64, bootstrap_peers: u32) -> Self {
        let directory = unique_dir("scheduler");
        Self::launch_in(cluster_id, directory, bootstrap_peers).await
    }

    async fn restart_with_peers(cluster_id: u64, directory: PathBuf, bootstrap_peers: u32) -> Self {
        Self::launch_in(cluster_id, directory, bootstrap_peers).await
    }

    async fn restart_at_with_peers(
        cluster_id: u64,
        listen_address: SocketAddr,
        directory: PathBuf,
        bootstrap_peers: u32,
    ) -> Self {
        Self::launch_at(cluster_id, listen_address, directory, bootstrap_peers).await
    }

    async fn launch_in(cluster_id: u64, directory: PathBuf, bootstrap_peers: u32) -> Self {
        Self::launch_at(
            cluster_id,
            SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0),
            directory,
            bootstrap_peers,
        )
        .await
    }

    async fn launch_at(
        cluster_id: u64,
        listen_address: SocketAddr,
        directory: PathBuf,
        bootstrap_peers: u32,
    ) -> Self {
        let config = scheduler::Config::new(
            cluster_id,
            listen_address,
            "127.0.0.1:2380",
            directory.clone(),
        )
        .expect("scheduler config must be valid")
        .with_bootstrap_peers(bootstrap_peers)
        .expect("bootstrap peers must be valid");
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        let server = loop {
            match scheduler::start(config.clone()).await {
                Ok(server) => break server,
                Err(error) if tokio::time::Instant::now() < deadline => {
                    let _ = error;
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
                Err(error) => panic!("scheduler must reserve its endpoint: {error}"),
            }
        };
        let address = server.local_addr();
        let (shutdown, receiver) = oneshot::channel();
        let task = tokio::spawn(server.serve(async move {
            let _ = receiver.await;
        }));
        Self {
            directory,
            address,
            shutdown,
            task,
        }
    }

    fn endpoint(&self) -> String {
        self.address.to_string()
    }

    async fn stop_keeping_dir(mut self) -> PathBuf {
        let _ = self.shutdown.send(());
        if tokio::time::timeout(Duration::from_secs(10), &mut self.task)
            .await
            .is_err()
        {
            self.task.abort();
            let _ = self.task.await;
        }
        self.directory
    }

    async fn stop(self) {
        let dir = self.stop_keeping_dir().await;
        let _ = std::fs::remove_dir_all(&dir);
    }
}

fn scheduler_client(address: SocketAddr) -> SchedulerClient<Channel> {
    let endpoint = Endpoint::from_shared(format!("http://{address}"))
        .expect("scheduler endpoint must be valid");
    SchedulerClient::new(endpoint.connect_lazy())
}

async fn probe_members(
    client: &mut SchedulerClient<Channel>,
    expected_cluster_id: u64,
) -> Option<u64> {
    let response =
        match tokio::time::timeout(RPC_PROBE_TIMEOUT, client.get_members(GetMembersRequest {}))
            .await
        {
            Ok(Ok(response)) => response.into_inner(),
            _ => return None,
        };
    let header = response.header.expect("get members must carry a header");
    assert!(header.error.is_none(), "get members must succeed");
    assert_eq!(
        header.cluster_id, expected_cluster_id,
        "get members must report the generated cluster id"
    );
    Some(header.cluster_id)
}

async fn probe_route(client: &mut SchedulerClient<Channel>, cluster_id: u64) -> Option<Identity> {
    let request = ScanRegionsRequest {
        header: Some(RequestHeader { cluster_id }),
        start_key: None,
        end_key: None,
        limit: 10,
    };
    let response = match tokio::time::timeout(RPC_PROBE_TIMEOUT, client.scan_regions(request)).await
    {
        Ok(Ok(response)) => response.into_inner(),
        _ => return None,
    };
    let header = response.header.expect("scan regions must carry a header");
    assert!(header.error.is_none(), "scan regions must succeed");
    let route = response.routes.into_iter().next()?;
    let region = route.region?;
    let leader = route.leader?;
    let epoch = region.epoch.expect("region must carry an epoch");
    let peer = region
        .peers
        .iter()
        .find(|p| p.peer_id == leader.peer_id)
        .expect("route leader must belong to region peers");
    assert_eq!(
        peer.peer_id, leader.peer_id,
        "route leader must match the region peer"
    );
    assert_eq!(
        peer.store_id, leader.store_id,
        "route leader must belong to the registered store"
    );
    assert_ne!(leader.peer_id, 0, "allocated peer id must be present");
    Some(Identity {
        cluster_id,
        region_id: region.region_id,
        store_id: leader.store_id,
        epoch_version: epoch.version,
        epoch_conf_ver: epoch.conf_ver,
    })
}

async fn wait_until_route(scheduler: &TestScheduler, expected_cluster_id: u64) -> Identity {
    let mut client = scheduler_client(scheduler.address);
    let deadline = tokio::time::Instant::now() + READY_DEADLINE;
    loop {
        if let Some(cluster_id) = probe_members(&mut client, expected_cluster_id).await
            && let Some(identity) = probe_route(&mut client, cluster_id).await
        {
            return identity;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "scheduler route must become visible before the deadline"
        );
        tokio::time::sleep(READY_POLL).await;
    }
}

async fn all_stores(scheduler: &TestScheduler, cluster_id: u64) -> Vec<Store> {
    let mut client = scheduler_client(scheduler.address);
    let response = tokio::time::timeout(
        READY_DEADLINE,
        client.get_all_stores(GetAllStoresRequest {
            header: Some(RequestHeader { cluster_id }),
        }),
    )
    .await
    .expect("get all stores must complete before the deadline")
    .expect("get all stores must succeed")
    .into_inner();
    let header = response.header.expect("get all stores must carry a header");
    assert!(header.error.is_none(), "get all stores must succeed");
    response.stores
}

fn deployment_config(scheduler: &TestScheduler, client_address: String) -> (Config, ServerDirs) {
    let dirs = ServerDirs::new();
    let config = Config::new(
        client_address.parse().unwrap(),
        PEER_ADDRESS.parse().unwrap(),
        scheduler.endpoint().parse().unwrap(),
        dirs.data.clone(),
        dirs.snap.clone(),
    );
    (config, dirs)
}

async fn connect_address(address: &str) -> Channel {
    let endpoint = Endpoint::from_shared(format!("http://{address}")).unwrap();
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if let Ok(channel) = endpoint.connect().await {
                break channel;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("server should become connectable before the startup deadline")
}

async fn connect_channel(address: SocketAddr) -> Channel {
    connect_address(&address.to_string()).await
}

struct Deployment {
    identity: Identity,
    address: SocketAddr,
    channel: Channel,
    dirs: ServerDirs,
    scheduler: TestScheduler,
    shutdown: oneshot::Sender<()>,
    task: tokio::task::JoinHandle<Result<(), RunError>>,
}

impl Deployment {
    async fn start() -> Self {
        let cluster_id = next_cluster_id();
        let scheduler = TestScheduler::start(cluster_id).await;
        let (config, dirs) = deployment_config(&scheduler, "127.0.0.1:0".to_owned());
        Self::launch(cluster_id, scheduler, config, dirs).await
    }

    async fn launch(
        cluster_id: u64,
        scheduler: TestScheduler,
        config: Config,
        dirs: ServerDirs,
    ) -> Self {
        let server = Server::bind(config).unwrap();
        let address = server.client_addr();
        let (shutdown, receiver) = oneshot::channel();
        let task = tokio::spawn(server.run(async move {
            let _ = receiver.await;
        }));
        let identity = wait_until_route(&scheduler, cluster_id).await;
        let channel = connect_channel(address).await;
        Self {
            identity,
            address,
            channel,
            dirs,
            scheduler,
            shutdown,
            task,
        }
    }

    fn identity(&self) -> Identity {
        self.identity
    }

    fn client_addr(&self) -> SocketAddr {
        self.address
    }

    async fn stores(&self) -> Vec<Store> {
        all_stores(&self.scheduler, self.identity.cluster_id).await
    }

    async fn shutdown(self) {
        let _ = self.shutdown.send(());
        self.task.await.unwrap().unwrap();
        self.scheduler.stop().await;
        self.dirs.remove();
    }
}

struct RunningServer {
    address: SocketAddr,
    shutdown: oneshot::Sender<()>,
    task: tokio::task::JoinHandle<Result<(), RunError>>,
}

async fn start_public_server(config: Config) -> RunningServer {
    let server = Server::bind(config).unwrap();
    let address = server.client_addr();
    let (shutdown, receiver) = oneshot::channel();
    let task = tokio::spawn(server.run(async move {
        let _ = receiver.await;
    }));
    RunningServer {
        address,
        shutdown,
        task,
    }
}

async fn stop_public_server(server: RunningServer) {
    let _ = server.shutdown.send(());
    server.task.await.unwrap().unwrap();
}

async fn reserve_fixed_addresses() -> (SocketAddr, SocketAddr) {
    let client = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let peer = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addresses = (client.local_addr().unwrap(), peer.local_addr().unwrap());
    drop((client, peer));
    addresses
}

async fn scan_route(
    scheduler: &TestScheduler,
    cluster_id: u64,
) -> kubemeta_proto::kubemeta::RegionRoute {
    let mut client = scheduler_client(scheduler.address);
    let response = client
        .scan_regions(ScanRegionsRequest {
            header: Some(RequestHeader { cluster_id }),
            start_key: None,
            end_key: None,
            limit: 10,
        })
        .await
        .unwrap()
        .into_inner();
    let header = response.header.expect("scan regions carries a header");
    assert!(header.error.is_none());
    response
        .routes
        .into_iter()
        .next()
        .expect("scheduler route is present")
}

async fn verify_identity_restart(
    cluster_id: u64,
    scheduler: TestScheduler,
    config: Config,
    dirs: ServerDirs,
    fixed_addresses: bool,
) {
    let first = start_public_server(config.clone()).await;
    let address = first.address;
    let identity = wait_until_route(&scheduler, cluster_id).await;
    let mut kv = KvClient::new(connect_channel(address).await);
    let written = cas_call(&mut kv, create(identity, KEY, b"v1")).await;
    let original_revision = execution(&written).revision;
    let original_stores = all_stores(&scheduler, cluster_id).await;
    assert_eq!(original_stores.len(), 1);
    let original_store = original_stores[0].clone();
    let before_route = scan_route(&scheduler, cluster_id).await;
    let original_region = before_route
        .region
        .as_ref()
        .expect("route carries a region")
        .clone();
    stop_public_server(first).await;
    let _blockers = if fixed_addresses {
        Vec::new()
    } else {
        vec![
            tokio::net::TcpListener::bind(address).await.unwrap(),
            tokio::net::TcpListener::bind(&original_store.peer_address)
                .await
                .unwrap(),
        ]
    };

    let resumed = start_public_server(config).await;
    if fixed_addresses {
        assert_eq!(resumed.address, address);
    } else {
        assert_ne!(resumed.address, address);
    }
    let mut kv = KvClient::new(connect_channel(resumed.address).await);
    let restored_identity = wait_until_route(&scheduler, cluster_id).await;
    assert_eq!(restored_identity.cluster_id, identity.cluster_id);
    assert_eq!(restored_identity.region_id, identity.region_id);
    assert_eq!(restored_identity.store_id, identity.store_id);
    assert_eq!(restored_identity.epoch_version, identity.epoch_version);
    assert_eq!(restored_identity.epoch_conf_ver, identity.epoch_conf_ver);
    let restored_stores = all_stores(&scheduler, cluster_id).await;
    assert_eq!(restored_stores.len(), 1);
    assert_eq!(restored_stores[0].store_id, original_store.store_id);
    assert_eq!(
        restored_stores[0].client_address,
        resumed.address.to_string()
    );
    if fixed_addresses {
        assert_eq!(restored_stores[0].peer_address, original_store.peer_address);
    } else {
        assert_ne!(restored_stores[0].peer_address, original_store.peer_address);
    }
    let after_route = scan_route(&scheduler, cluster_id).await;
    let restored_region = after_route.region.as_ref().expect("route remains present");
    assert_eq!(restored_region.region_id, original_region.region_id);
    assert_eq!(restored_region.range, original_region.range);
    assert_eq!(restored_region.epoch, original_region.epoch);
    assert_eq!(restored_region.peers, original_region.peers);

    let historical = range_call(&mut kv, range(identity, point(KEY), original_revision)).await;
    assert_eq!(range_result(&historical).kvs[0].value.as_ref(), b"v1");
    assert_eq!(
        range_result(&historical).kvs[0].mod_revision,
        original_revision
    );
    let updated = cas_call(&mut kv, update(identity, KEY, original_revision, b"v2")).await;
    let updated_revision = execution(&updated).revision;
    assert!(updated_revision > original_revision);
    let latest = range_call(&mut kv, range(identity, point(KEY), 0)).await;
    assert_eq!(range_result(&latest).kvs[0].value.as_ref(), b"v2");
    assert_eq!(range_result(&latest).kvs[0].mod_revision, updated_revision);

    stop_public_server(resumed).await;
    scheduler.stop().await;
    dirs.remove();
}

#[tokio::test]
async fn test_server_restart_identity_fixed() {
    let cluster_id = next_cluster_id();
    let scheduler = TestScheduler::start(cluster_id).await;
    let (client_address, peer_address) = reserve_fixed_addresses().await;
    let dirs = ServerDirs::new();
    let config = Config::new(
        client_address.to_string().parse().unwrap(),
        peer_address.to_string().parse().unwrap(),
        scheduler.endpoint().parse().unwrap(),
        dirs.data.clone(),
        dirs.snap.clone(),
    );
    verify_identity_restart(cluster_id, scheduler, config, dirs, true).await;
}

#[tokio::test]
async fn test_server_restart_identity_port_zero() {
    let cluster_id = next_cluster_id();
    let scheduler = TestScheduler::start(cluster_id).await;
    let dirs = ServerDirs::new();
    let config = Config::new(
        "127.0.0.1:0".parse().unwrap(),
        "127.0.0.1:0".parse().unwrap(),
        scheduler.endpoint().parse().unwrap(),
        dirs.data.clone(),
        dirs.snap.clone(),
    );
    verify_identity_restart(cluster_id, scheduler, config, dirs, false).await;
}

#[tokio::test]
async fn test_bind_conflict() {
    let cluster_id = next_cluster_id();
    let scheduler = TestScheduler::start(cluster_id).await;
    let blocker =
        tokio::net::TcpListener::bind(SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0))
            .await
            .unwrap();
    let address = blocker.local_addr().unwrap();
    let dirs = ServerDirs::new();
    let config = Config::new(
        address.to_string().parse().unwrap(),
        PEER_ADDRESS.parse().unwrap(),
        scheduler.endpoint().parse().unwrap(),
        dirs.data.clone(),
        dirs.snap.clone(),
    );

    let error = Server::bind(config.clone()).unwrap_err();
    let mut source = error.source();
    let io_source = loop {
        match source {
            Some(cause) if cause.is::<std::io::Error>() => {
                break cause.downcast_ref::<std::io::Error>().unwrap();
            }
            Some(cause) => source = cause.source(),
            None => panic!("bind failure must carry an io source"),
        }
    };
    assert_eq!(io_source.kind(), std::io::ErrorKind::AddrInUse);
    assert!(!dirs.data.exists());
    assert!(!dirs.snap.exists());
    assert!(
        all_stores(&scheduler, cluster_id).await.is_empty(),
        "bind must not touch the scheduler"
    );

    drop(blocker);
    let server = Server::bind(config).unwrap();
    assert_eq!(server.client_addr(), address);
    drop(server);
    scheduler.stop().await;
    dirs.remove();
}

/// 端口 0 的实际监听地址只经 client_addr 现取。
#[tokio::test]
async fn test_client_addr_ephemeral_port() {
    let cluster_id = next_cluster_id();
    let scheduler = TestScheduler::start(cluster_id).await;
    let (config, dirs) = deployment_config(&scheduler, "127.0.0.1:0".to_owned());
    let server = Server::bind(config).unwrap();

    let address = server.client_addr();
    assert!(address.ip().is_loopback());
    assert_ne!(address.port(), 0);

    drop(server);
    scheduler.stop().await;
    dirs.remove();
}

#[tokio::test]
async fn test_client_address_ephemeral_port_route() {
    let deployment = Deployment::start().await;
    let id = deployment.identity();

    let stores = deployment.stores().await;
    assert_eq!(stores.len(), 1);
    assert_eq!(
        stores[0].client_address,
        deployment.client_addr().to_string()
    );

    let mut kv = KvClient::new(connect_address(&stores[0].client_address).await);
    let created = cas_call(&mut kv, create(id, KEY, b"v1")).await;
    assert!(execution(&created).revision > 1);
    let read = range_call(&mut kv, range(id, point(KEY), 0)).await;
    assert_eq!(range_result(&read).kvs[0].value.as_ref(), b"v1");

    deployment.shutdown().await;
}

#[tokio::test]
async fn test_server_cas_matrix() {
    let deployment = Deployment::start().await;
    let id = deployment.identity();
    let mut kv = KvClient::new(deployment.channel.clone());

    let created = cas_call(&mut kv, create(id, KEY, b"v1")).await;
    assert!(created.header.as_ref().unwrap().error.is_none());
    let created_execution = *execution(&created);
    let created_revision = created_execution.revision;
    assert_eq!(created_execution.store_id, id.store_id);
    assert_eq!(created_execution.region_id, id.region_id);
    assert!(created_revision > 1);
    let term = created_execution.raft_term;
    assert!(term >= 1, "single voter must publish a real term");
    assert!(matches!(
        cas_kind(&created),
        CasResultKind::AppliedPut(AppliedPut {})
    ));
    let created_read = range_call(&mut kv, range(id, point(KEY), 0)).await;
    let current = &range_result(&created_read).kvs[0];
    assert_eq!(current.value.as_ref(), b"v1");
    assert_eq!(current.create_revision, created_revision);
    assert_eq!(current.mod_revision, created_revision);
    assert_eq!(current.version, 1);

    let duplicate = cas_call(&mut kv, create(id, KEY, b"bad")).await;
    let duplicate_revision = execution(&duplicate).revision;
    assert!(duplicate_revision > created_revision);
    assert!(matches!(
        cas_kind(&duplicate),
        CasResultKind::FailedNothing(_)
    ));

    let updated = cas_call(&mut kv, update(id, KEY, created_revision, b"v2")).await;
    let updated_revision = execution(&updated).revision;
    assert!(updated_revision > duplicate_revision);
    assert!(matches!(cas_kind(&updated), CasResultKind::AppliedPut(_)));

    let stale = cas_call(&mut kv, update(id, KEY, created_revision, b"bad")).await;
    let stale_revision = execution(&stale).revision;
    assert!(stale_revision > updated_revision);
    let CasResultKind::FailedReadCurrent(failed) = cas_kind(&stale) else {
        panic!("stale compare must report the failed read");
    };
    let current = failed
        .current
        .as_ref()
        .expect("failed read must carry the current record");
    assert_eq!(current.value.as_ref(), b"v2");
    assert_eq!(current.mod_revision, updated_revision);

    let versioned = cas_call(&mut kv, version_update(id, KEY, 2, b"v3")).await;
    let versioned_revision = execution(&versioned).revision;
    assert!(versioned_revision > stale_revision);

    let deleted = cas_call(&mut kv, delete_at(id, KEY, versioned_revision)).await;
    let deleted_revision = execution(&deleted).revision;
    assert!(deleted_revision > versioned_revision);
    let CasResultKind::AppliedDelete(applied) = cas_kind(&deleted) else {
        panic!("matching delete must report an applied delete");
    };
    assert!(applied.deleted);

    let missing = cas_call(&mut kv, delete_at(id, KEY, versioned_revision)).await;
    assert!(missing.header.as_ref().unwrap().error.is_none());
    let missing_revision = execution(&missing).revision;
    assert!(missing_revision > deleted_revision);
    let CasResultKind::FailedReadCurrent(failed) = cas_kind(&missing) else {
        panic!("missing delete target must report the failed read");
    };
    assert!(failed.current.is_none());

    let read = range_call(&mut kv, range(id, point(KEY), 0)).await;
    assert_eq!(range_execution(&read).revision, missing_revision);
    assert_eq!(range_execution(&read).raft_term, term);
    let result = range_result(&read);
    assert!(result.kvs.is_empty());
    assert_eq!(result.count, 0);

    deployment.shutdown().await;
}

#[tokio::test]
async fn test_server_history_and_pagination() {
    const A: &[u8] = b"/registry/pods/default/a";
    const B: &[u8] = b"/registry/pods/default/b";
    const C: &[u8] = b"/registry/pods/default/c";

    let deployment = Deployment::start().await;
    let id = deployment.identity();
    let mut kv = KvClient::new(deployment.channel.clone());

    let a_created = cas_call(&mut kv, create(id, A, b"v1")).await;
    let a_created_revision = execution(&a_created).revision;
    assert!(a_created_revision > 1);
    let a_updated = cas_call(&mut kv, update(id, A, a_created_revision, b"v2")).await;
    let a_updated_revision = execution(&a_updated).revision;
    assert!(a_updated_revision > a_created_revision);
    let b_created = cas_call(&mut kv, create(id, B, b"vB")).await;
    let b_created_revision = execution(&b_created).revision;
    assert!(b_created_revision > a_updated_revision);
    let c_created = cas_call(&mut kv, create(id, C, b"vC")).await;
    let current_revision = execution(&c_created).revision;
    assert!(current_revision > b_created_revision);

    let historical = range_call(&mut kv, range(id, point(A), a_created_revision)).await;
    assert!(historical.header.as_ref().unwrap().error.is_none());
    assert_eq!(range_execution(&historical).revision, current_revision);
    let result = range_result(&historical);
    assert_eq!(result.kvs.len(), 1);
    assert_eq!(result.kvs[0].value.as_ref(), b"v1");
    assert_eq!(result.kvs[0].mod_revision, a_created_revision);

    let mut page = range(
        id,
        interval(b"/registry/pods/default/", b"/registry/pods/default0"),
        current_revision,
    );

    page.limit = 1;
    let first = range_call(&mut kv, page).await;
    let result = range_result(&first);
    assert_eq!(result.kvs.len(), 1);
    assert_eq!(result.kvs[0].key.as_ref(), A);
    assert_eq!(result.count, 3);

    let mut continue_a = A.to_vec();
    continue_a.push(0);
    let mut page = range(
        id,
        interval(&continue_a, b"/registry/pods/default0"),
        current_revision,
    );
    page.limit = 1;
    let second = range_call(&mut kv, page).await;
    let result = range_result(&second);
    assert_eq!(result.kvs.len(), 1);
    assert_eq!(result.kvs[0].key.as_ref(), B);
    assert_eq!(result.count, 2);

    let mut continue_b = B.to_vec();
    continue_b.push(0);
    let mut page = range(
        id,
        interval(&continue_b, b"/registry/pods/default0"),
        current_revision,
    );
    page.limit = 1;
    let third = range_call(&mut kv, page).await;
    let result = range_result(&third);
    assert_eq!(result.kvs.len(), 1);
    assert_eq!(result.kvs[0].key.as_ref(), C);
    assert_eq!(result.count, 1);

    let mut count = range(
        id,
        interval(b"/registry/pods/default/", b"/registry/pods/default0"),
        current_revision,
    );

    count.count_only = true;
    count.keys_only = true;
    count.limit = 1;
    let count = range_call(&mut kv, count).await;
    let result = range_result(&count);
    assert!(result.kvs.is_empty());
    assert_eq!(result.count, 3);

    // keys_only 只清空 value，保留 key 与版本元数据。
    let mut keys = range(
        id,
        interval(b"/registry/pods/default/", b"/registry/pods/default0"),
        current_revision,
    );
    keys.keys_only = true;

    let keys = range_call(&mut kv, keys).await;
    let result = range_result(&keys);
    assert_eq!(result.kvs.len(), 3);
    assert!(result.kvs.iter().all(|kv| kv.value.is_empty()));
    assert_eq!(result.kvs[0].key.as_ref(), A);
    assert_eq!(result.kvs[0].create_revision, a_created_revision);
    assert_eq!(result.kvs[0].mod_revision, a_updated_revision);
    assert_eq!(result.kvs[0].version, 2);
    assert_eq!(result.kvs[1].key.as_ref(), B);
    assert_eq!(result.kvs[1].mod_revision, b_created_revision);
    assert_eq!(result.kvs[2].key.as_ref(), C);
    assert_eq!(result.kvs[2].mod_revision, current_revision);

    let missing = range_call(
        &mut kv,
        range(id, point(b"/registry/pods/default/missing"), 0),
    )
    .await;
    assert!(missing.header.as_ref().unwrap().error.is_none());
    let result = range_result(&missing);
    assert!(result.kvs.is_empty());
    assert_eq!(result.count, 0);

    // future R：typed requested/current，不等待也不伪装追上，无 execution/result。
    let future = range_call(&mut kv, range(id, point(A), current_revision + 1)).await;
    let ErrorKind::FutureRevision(future_error) = error_kind(range_error(&future)) else {
        panic!("future revision must be typed");
    };
    assert_eq!(future_error.requested_revision, current_revision + 1);
    assert_eq!(future_error.current_revision, current_revision);
    assert!(future.execution.is_none());
    assert!(future.result.is_none());

    deployment.shutdown().await;
}

/// 手册 6.3：header/context/epoch/cluster/Region 身份拒绝都经响应头错误，
/// gRPC 保持 OK，拒绝无副作用。
#[tokio::test]
async fn test_server_envelope_rejections() {
    let deployment = Deployment::start().await;
    let id = deployment.identity();
    let mut kv = KvClient::new(deployment.channel.clone());

    // cluster 不匹配：结构化 expected/actual，响应头保持服务端 cluster。
    let mut wrong_cluster = range(id, point(KEY), 0);
    wrong_cluster.header = Some(RequestHeader {
        cluster_id: id.cluster_id + 1,
    });
    let rejected = range_call(&mut kv, wrong_cluster).await;
    let rejected_header = rejected.header.as_ref().unwrap();
    assert_eq!(rejected_header.cluster_id, id.cluster_id);
    let ErrorKind::InvalidRequest(invalid) = error_kind(range_error(&rejected)) else {
        panic!("cluster mismatch must be InvalidRequest");
    };
    let Some(kubemeta_proto::kubemeta::invalid_request::Cause::ClusterIdMismatch(mismatch)) =
        &invalid.cause
    else {
        panic!("cluster mismatch must keep structured expected/actual");
    };
    assert_eq!(mismatch.expected_cluster_id, id.cluster_id);
    assert_eq!(mismatch.actual_cluster_id, id.cluster_id + 1);

    // 拒绝写同样不产生副作用。
    let mut rejected_write = create(id, KEY, b"x");
    rejected_write.header = Some(RequestHeader {
        cluster_id: id.cluster_id + 1,
    });
    assert!(
        cas_error(&cas_call(&mut kv, rejected_write).await)
            .kind
            .is_some()
    );

    // 缺 header/context/epoch 都是 InvalidRequest。
    for (name, request) in [
        ("missing header", {
            let mut request = range(id, point(KEY), 0);
            request.header = None;
            request
        }),
        ("missing context", {
            let mut request = range(id, point(KEY), 0);
            request.context = None;
            request
        }),
        ("missing epoch", {
            let mut request = range(id, point(KEY), 0);
            request.context = Some(RegionContext {
                region_id: id.region_id,
                epoch: None,
            });
            request
        }),
    ] {
        let rejected = range_call(&mut kv, request).await;
        assert!(
            matches!(
                error_kind(range_error(&rejected)),
                ErrorKind::InvalidRequest(_)
            ),
            "{name}"
        );
        assert!(rejected.execution.is_none(), "{name}");
        assert!(rejected.result.is_none(), "{name}");
    }

    // region 0 与未注册 region：RegionNotFound，没有默认 Region。
    for region_id in [0, id.region_id + 1] {
        let mut unknown = range(id, point(KEY), 0);
        unknown.context = Some(RegionContext {
            region_id,
            epoch: Some(id.epoch()),
        });
        let rejected = range_call(&mut kv, unknown).await;
        let ErrorKind::RegionNotFound(not_found) = error_kind(range_error(&rejected)) else {
            panic!("unregistered region must be RegionNotFound");
        };
        assert_eq!(not_found.region_id, region_id);
    }

    let mut wrong_epoch = range(id, point(KEY), 0);
    wrong_epoch.context = Some(RegionContext {
        region_id: id.region_id,
        epoch: Some(RegionEpoch {
            version: id.epoch_version + 1,
            conf_ver: id.epoch_conf_ver,
        }),
    });
    let rejected = range_call(&mut kv, wrong_epoch).await;
    assert!(matches!(
        error_kind(range_error(&rejected)),
        ErrorKind::RouteMismatch(_)
    ));

    let created = cas_call(&mut kv, create(id, KEY, b"v1")).await;
    assert!(execution(&created).revision > 1);
    assert_eq!(
        range_result(&range_call(&mut kv, range(id, point(KEY), 0)).await).kvs[0]
            .value
            .as_ref(),
        b"v1"
    );

    deployment.shutdown().await;
}

/// 手册 6.3（新职责）：wire 结构拒绝（缺必需 union、数值不可表示、区间无序、无界形状）
/// 与无法正规化为单资源视图的跨资源区间拒绝；业务形状矩阵归 Client。
#[tokio::test]
async fn test_server_shape_rejections() {
    let deployment = Deployment::start().await;
    let id = deployment.identity();
    let mut kv = KvClient::new(deployment.channel.clone());

    let missing_condition = CasRequest {
        header: Some(id.header()),
        context: Some(id.context()),
        key: Bytes::from_static(KEY),
        condition: None,
        mutation: Some(CasMutation {
            kind: Some(MutationKind::Delete(DeleteMutation {})),
        }),
        failure: CasFailure::ReadCurrent as i32,
    };
    let rejected = cas_call(&mut kv, missing_condition).await;
    assert_eq!(argument_error(cas_error(&rejected)).field, "condition");
    assert!(rejected.execution.is_none());
    assert!(rejected.result.is_none());

    let missing_mutation = CasRequest {
        header: Some(id.header()),
        context: Some(id.context()),
        key: Bytes::from_static(KEY),
        condition: Some(CasCondition {
            kind: Some(ConditionKind::ModRevision(0)),
        }),
        mutation: None,
        failure: CasFailure::Nothing as i32,
    };
    let rejected = cas_call(&mut kv, missing_mutation).await;
    assert_eq!(argument_error(cas_error(&rejected)).field, "mutation");
    assert!(rejected.execution.is_none());
    assert!(rejected.result.is_none());

    let unknown_failure = CasRequest {
        header: Some(id.header()),
        context: Some(id.context()),
        key: Bytes::from_static(KEY),
        condition: Some(CasCondition {
            kind: Some(ConditionKind::ModRevision(0)),
        }),
        mutation: Some(CasMutation {
            kind: Some(MutationKind::PutValue(Bytes::from_static(b"x"))),
        }),
        failure: 99,
    };
    let rejected = cas_call(&mut kv, unknown_failure).await;
    assert_eq!(argument_error(cas_error(&rejected)).field, "failure");
    assert!(rejected.execution.is_none());
    assert!(rejected.result.is_none());

    let mut negative_limit = range(id, point(KEY), 0);
    negative_limit.limit = -1;
    let rejected = range_call(&mut kv, negative_limit).await;
    assert_eq!(argument_error(range_error(&rejected)).field, "limit");
    assert!(rejected.execution.is_none());
    assert!(rejected.result.is_none());

    let unordered = range(id, interval(b"/registry/pods/", b"/registry/pods/"), 0);
    let rejected = range_call(&mut kv, unordered).await;
    assert_eq!(
        argument_error(range_error(&rejected)).field,
        "range.interval"
    );

    // 无界区间（absent end）不是受支持的有限形状。
    let unbounded = RangeRequest {
        header: Some(id.header()),
        context: Some(id.context()),
        range: Some(KeyRange {
            kind: Some(KeyKind::Interval(KeyInterval {
                start_key: Bytes::from_static(b"/registry/pods/"),
                end_key: None,
            })),
        }),
        revision: 0,
        limit: 0,
        keys_only: false,
        count_only: false,
    };
    let rejected = range_call(&mut kv, unbounded).await;
    assert_eq!(
        argument_error(range_error(&rejected)).field,
        "range.interval.end_key"
    );

    let missing_range = RangeRequest {
        header: Some(id.header()),
        context: Some(id.context()),
        range: None,
        revision: 0,
        limit: 0,
        keys_only: false,
        count_only: false,
    };
    let rejected = range_call(&mut kv, missing_range).await;
    assert_eq!(argument_error(range_error(&rejected)).field, "range");

    // 跨资源区间：wire 完整但无法正规化为单资源视图，以类型化领域拒绝返回。
    let cross_resource = range(id, interval(b"/registry/pods/", b"/registry/secrets0"), 0);
    let rejected = range_call(&mut kv, cross_resource).await;
    assert!(matches!(
        error_kind(range_error(&rejected)),
        ErrorKind::UnrepresentableRange(_)
    ));
    assert!(rejected.execution.is_none());
    assert!(rejected.result.is_none());

    let created = cas_call(&mut kv, create(id, KEY, b"v1")).await;
    assert!(execution(&created).revision > 1);

    deployment.shutdown().await;
}

#[tokio::test]
async fn test_server_region_bounds() {
    let deployment = Deployment::start().await;
    let id = deployment.identity();
    let mut kv = KvClient::new(deployment.channel.clone());

    // 越界写：右界点、右界之后、左界之前均拒绝且无副作用。
    for key in [b"/registry0".as_slice(), b"/secrets/s", b"/regist"] {
        let rejected = cas_call(&mut kv, create(id, key, b"x")).await;
        assert!(matches!(
            error_kind(cas_error(&rejected)),
            ErrorKind::RouteMismatch(_)
        ));
    }
    // 越界点读同样拒绝。
    for key in [b"/registry0".as_slice(), b"/regist"] {
        let rejected = range_call(&mut kv, range(id, point(key), 0)).await;
        assert!(matches!(
            error_kind(range_error(&rejected)),
            ErrorKind::RouteMismatch(_)
        ));
    }

    let created = cas_call(&mut kv, create(id, KEY, b"v1")).await;
    let created_revision = execution(&created).revision;
    assert!(created_revision > 1);

    // 合法 CAS 更新推进 revision；期间越界写仍无副作用。
    let updated = cas_call(&mut kv, update(id, KEY, created_revision, b"v2")).await;
    let updated_revision = execution(&updated).revision;
    assert!(updated_revision > created_revision);
    let rejected = cas_call(&mut kv, create(id, b"/secrets/s", b"x")).await;
    assert!(matches!(
        error_kind(cas_error(&rejected)),
        ErrorKind::RouteMismatch(_)
    ));

    let read = range_call(&mut kv, range(id, point(KEY), 0)).await;
    assert_eq!(range_execution(&read).revision, updated_revision);
    let result = range_result(&read);
    assert_eq!(result.count, 1);
    assert_eq!(result.kvs[0].value.as_ref(), b"v2");

    deployment.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_concurrent_txn_pipelined() {
    let deployment = Deployment::start().await;
    let id = deployment.identity();
    let mut kv = KvClient::new(deployment.channel.clone());

    let keys = (0..16)
        .map(|i| format!("/registry/pods/default/pod-{i}").into_bytes())
        .collect::<Vec<_>>();

    // 预热：建立连接并完成首次 fsync，使观测比例反映稳态而非冷启动。
    let warmed = cas_call(
        &mut kv,
        create(id, b"/registry/pods/default/pod-warm", b"warm"),
    )
    .await;
    assert!(matches!(cas_kind(&warmed), CasResultKind::AppliedPut(_)));

    let concurrent_started = std::time::Instant::now();
    let mut tasks = Vec::new();
    for (index, key) in keys.iter().enumerate() {
        let mut kv = kv.clone();
        let key = key.clone();
        tasks.push(tokio::spawn(async move {
            let created = cas_call(&mut kv, create(id, &key, b"v1")).await;
            let revision = execution(&created).revision;
            (index, revision)
        }));
    }
    let mut revisions = Vec::new();
    for task in tasks {
        revisions.push(task.await.unwrap().1);
    }
    let concurrent_elapsed = concurrent_started.elapsed();
    assert_eq!(revisions.len(), 16);
    let mut unique = revisions.clone();
    unique.sort_unstable();
    unique.dedup();
    assert_eq!(
        unique.len(),
        16,
        "concurrent writes must own unique revisions"
    );

    let serial_started = std::time::Instant::now();
    for (index, key) in keys.iter().enumerate() {
        // 并发创建使各 key 的 mod_revision 唯一但不恒为 1：先读回实际值再条件更新。
        let current = range_call(&mut kv, range(id, point(key), 0)).await;
        let mod_revision = range_result(&current).kvs[0].mod_revision;
        let updated = cas_call(
            &mut kv,
            update(id, key, mod_revision, format!("v2-{index}").as_bytes()),
        )
        .await;
        assert!(matches!(cas_kind(&updated), CasResultKind::AppliedPut(_)));
    }
    let serial_elapsed = serial_started.elapsed();

    // 观测数据：并发总时相对串行总时的比例（非门禁）。
    eprintln!(
        "concurrent={} serial={} ratio={:.2}",
        concurrent_elapsed.as_micros(),
        serial_elapsed.as_micros(),
        concurrent_elapsed.as_secs_f64() / serial_elapsed.as_secs_f64()
    );

    deployment.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_concurrent_mixed_rw_consistent() {
    let deployment = Deployment::start().await;
    let id = deployment.identity();
    let mut kv = KvClient::new(deployment.channel.clone());

    let keys = (0..8)
        .map(|i| format!("/registry/pods/default/mixed-{i}").into_bytes())
        .collect::<Vec<_>>();

    let mut tasks = Vec::new();
    for key in &keys {
        let mut kv = kv.clone();
        let key = key.clone();
        tasks.push(tokio::spawn(async move {
            let created = cas_call(&mut kv, create(id, &key, b"mixed")).await;
            assert!(matches!(cas_kind(&created), CasResultKind::AppliedPut(_)));
        }));
    }
    for key in &keys {
        let mut kv = kv.clone();
        let key = key.clone();
        tasks.push(tokio::spawn(async move {
            // 重叠读只断言成功，不断言值。
            let read = range_call(&mut kv, range(id, point(&key), 0)).await;
            assert!(read.header.as_ref().unwrap().error.is_none());
        }));
    }
    for task in tasks {
        task.await.unwrap();
    }

    // 写全部完成后读回，必须一致。
    for key in &keys {
        let read = range_call(&mut kv, range(id, point(key), 0)).await;
        let result = range_result(&read);
        assert_eq!(result.kvs.len(), 1);
        assert_eq!(result.kvs[0].value.as_ref(), b"mixed");
    }

    deployment.shutdown().await;
}

struct ClusterNode {
    config: Config,
    dirs: ServerDirs,
    running: Option<RunningServer>,
}

impl ClusterNode {
    fn bind_and_run(config: Config, dirs: ServerDirs) -> Self {
        let running = Self::spawn(&config);
        Self {
            config,
            dirs,
            running: Some(running),
        }
    }

    fn spawn(config: &Config) -> RunningServer {
        let server = Server::bind(config.clone()).unwrap();
        let address = server.client_addr();
        let (shutdown, receiver) = oneshot::channel();
        let task = tokio::spawn(server.run(async move {
            let _ = receiver.await;
        }));
        RunningServer {
            address,
            shutdown,
            task,
        }
    }

    fn restart(&mut self, scheduler_endpoint: Option<&str>) {
        assert!(self.running.is_none());
        if let Some(endpoint) = scheduler_endpoint {
            self.config = Config::new(
                "127.0.0.1:0".parse().unwrap(),
                "127.0.0.1:0".parse().unwrap(),
                endpoint.parse().unwrap(),
                self.dirs.data.clone(),
                self.dirs.snap.clone(),
            );
        }
        self.running = Some(Self::spawn(&self.config));
    }

    async fn stop(&mut self) {
        if let Some(running) = self.running.take() {
            stop_public_server(running).await;
        }
    }

    fn client_addr(&self) -> SocketAddr {
        self.running.as_ref().unwrap().address
    }
}

struct ThreeNodeCluster {
    cluster_id: u64,
    scheduler: Option<TestScheduler>,
    nodes: Vec<ClusterNode>,
}

impl ThreeNodeCluster {
    async fn start() -> Self {
        let cluster_id = next_cluster_id();
        let scheduler = TestScheduler::start_with_peers(cluster_id, 3).await;
        let mut nodes = Vec::with_capacity(3);
        for _ in 0..3 {
            let (config, dirs) = deployment_config(&scheduler, "127.0.0.1:0".to_owned());
            nodes.push(ClusterNode::bind_and_run(config, dirs));
        }
        let mut cluster = Self {
            cluster_id,
            scheduler: Some(scheduler),
            nodes,
        };
        cluster.wait_leader(None).await;
        cluster
    }

    fn scheduler(&self) -> &TestScheduler {
        self.scheduler.as_ref().unwrap()
    }

    async fn wait_leader(&mut self, except_store: Option<u64>) -> Identity {
        let mut client = scheduler_client(self.scheduler().address);
        let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
        loop {
            if let Some(id) = probe_route(&mut client, self.cluster_id).await
                && except_store != Some(id.store_id)
            {
                let stores = all_stores(self.scheduler(), self.cluster_id).await;
                if stores.iter().any(|s| s.store_id == id.store_id) {
                    return id;
                }
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "3-node cluster must elect a leader before deadline"
            );
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    }

    async fn node_index_for_store(&self, store_id: u64) -> usize {
        let stores = all_stores(self.scheduler(), self.cluster_id).await;
        let addr = stores
            .into_iter()
            .find(|s| s.store_id == store_id)
            .unwrap()
            .client_address;
        self.nodes
            .iter()
            .position(|n| {
                n.running
                    .as_ref()
                    .is_some_and(|r| r.address.to_string() == addr)
            })
            .unwrap()
    }

    async fn kv_for(&self, idx: usize) -> KvClient<Channel> {
        KvClient::new(connect_channel(self.nodes[idx].client_addr()).await)
    }

    async fn shutdown(mut self) {
        for node in &mut self.nodes {
            node.stop().await;
            node.dirs.remove();
        }
        if let Some(scheduler) = self.scheduler.take() {
            scheduler.stop().await;
        }
    }
}

#[tokio::test]
async fn test_three_node_cluster_bootstrap_cas_range_and_not_leader_hint() {
    let mut cluster = ThreeNodeCluster::start().await;
    let id = cluster.wait_leader(None).await;
    let stores = all_stores(cluster.scheduler(), cluster.cluster_id).await;
    assert_eq!(stores.len(), 3);
    let route = scan_route(cluster.scheduler(), cluster.cluster_id).await;
    assert_eq!(route.region.as_ref().unwrap().peers.len(), 3);

    let leader_idx = cluster.node_index_for_store(id.store_id).await;
    let follower_idx = (leader_idx + 1) % 3;

    let mut leader_kv = cluster.kv_for(leader_idx).await;
    let mut follower_kv = cluster.kv_for(follower_idx).await;

    let created = cas_call(&mut leader_kv, create(id, KEY, b"three-node-v1")).await;
    assert!(created.header.as_ref().unwrap().error.is_none());
    let rev = execution(&created).revision;
    assert!(rev > 1);

    let read = range_call(&mut leader_kv, range(id, point(KEY), 0)).await;
    assert_eq!(range_result(&read).kvs[0].value.as_ref(), b"three-node-v1");

    let follower_write = cas_call(
        &mut follower_kv,
        create(id, b"/registry/pods/default/f", b"x"),
    )
    .await;
    let ErrorKind::NotLeader(hint) = error_kind(cas_error(&follower_write)) else {
        panic!("follower write must return NotLeader");
    };
    assert_eq!(hint.leader_store_id, Some(id.store_id));

    let follower_read = range_call(&mut follower_kv, range(id, point(KEY), 0)).await;
    let ErrorKind::NotLeader(read_hint) = error_kind(range_error(&follower_read)) else {
        panic!("follower read must return NotLeader");
    };
    assert_eq!(read_hint.leader_store_id, Some(id.store_id));

    cluster.shutdown().await;
}

#[tokio::test]
async fn test_three_node_leader_failover_reroutes_and_serves() {
    let mut cluster = ThreeNodeCluster::start().await;
    let initial = cluster.wait_leader(None).await;
    let old_leader_idx = cluster.node_index_for_store(initial.store_id).await;

    let mut leader_kv = cluster.kv_for(old_leader_idx).await;
    let first = cas_call(&mut leader_kv, create(initial, KEY, b"before-failover")).await;
    let first_rev = execution(&first).revision;

    cluster.nodes[old_leader_idx].stop().await;

    let new_id = cluster.wait_leader(Some(initial.store_id)).await;
    assert_ne!(new_id.store_id, initial.store_id);
    let new_leader_idx = cluster.node_index_for_store(new_id.store_id).await;
    let mut new_kv = cluster.kv_for(new_leader_idx).await;

    let updated = cas_call(
        &mut new_kv,
        update(new_id, KEY, first_rev, b"after-failover"),
    )
    .await;
    let updated_rev = execution(&updated).revision;
    assert!(updated_rev > first_rev);

    let read = range_call(&mut new_kv, range(new_id, point(KEY), 0)).await;
    assert_eq!(range_result(&read).kvs[0].value.as_ref(), b"after-failover");
    let hist = range_call(&mut new_kv, range(new_id, point(KEY), first_rev)).await;
    assert_eq!(
        range_result(&hist).kvs[0].value.as_ref(),
        b"before-failover"
    );

    cluster.shutdown().await;
}

#[tokio::test]
async fn test_three_node_follower_restart_catches_up_and_forms_quorum() {
    let mut cluster = ThreeNodeCluster::start().await;
    let id = cluster.wait_leader(None).await;
    let leader_idx = cluster.node_index_for_store(id.store_id).await;
    let stopped_follower_idx = (leader_idx + 1) % 3;
    let other_follower_idx = (leader_idx + 2) % 3;

    cluster.nodes[stopped_follower_idx].stop().await;

    let mut leader_kv = cluster.kv_for(leader_idx).await;
    let w1 = cas_call(&mut leader_kv, create(id, KEY, b"while-down-1")).await;
    let rev1 = execution(&w1).revision;
    let w2 = cas_call(&mut leader_kv, update(id, KEY, rev1, b"while-down-2")).await;
    let rev2 = execution(&w2).revision;
    assert!(rev2 > rev1);

    cluster.nodes[stopped_follower_idx].restart(None);
    let restarted_addr = cluster.nodes[stopped_follower_idx]
        .client_addr()
        .to_string();
    tokio::time::timeout(READY_DEADLINE, async {
        loop {
            let stores = all_stores(cluster.scheduler(), cluster.cluster_id).await;
            if stores.iter().any(|s| s.client_address == restarted_addr) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .expect("restarted follower must update its store address");
    let _ = connect_channel(cluster.nodes[stopped_follower_idx].client_addr()).await;

    cluster.nodes[other_follower_idx].stop().await;

    let w3 = cas_call(
        &mut leader_kv,
        update(id, KEY, rev2, b"quorum-with-restarted"),
    )
    .await;
    assert!(execution(&w3).revision > rev2);
    let read = range_call(&mut leader_kv, range(id, point(KEY), 0)).await;
    assert_eq!(
        range_result(&read).kvs[0].value.as_ref(),
        b"quorum-with-restarted"
    );

    cluster.shutdown().await;
}

#[tokio::test]
async fn test_three_node_full_cluster_restart_recovery() {
    let mut cluster = ThreeNodeCluster::start().await;
    let initial = cluster.wait_leader(None).await;
    let leader_idx = cluster.node_index_for_store(initial.store_id).await;
    let mut leader_kv = cluster.kv_for(leader_idx).await;

    let w1 = cas_call(&mut leader_kv, create(initial, KEY, b"persisted-1")).await;
    let rev1 = execution(&w1).revision;
    let w2 = cas_call(&mut leader_kv, update(initial, KEY, rev1, b"persisted-2")).await;
    let rev2 = execution(&w2).revision;
    let before_route = scan_route(cluster.scheduler(), cluster.cluster_id).await;

    for node in &mut cluster.nodes {
        node.stop().await;
    }
    let sched_dir = cluster.scheduler.take().unwrap().stop_keeping_dir().await;

    let resumed_scheduler =
        TestScheduler::restart_with_peers(cluster.cluster_id, sched_dir, 3).await;
    let endpoint = resumed_scheduler.endpoint();
    cluster.scheduler = Some(resumed_scheduler);
    for node in &mut cluster.nodes {
        node.restart(Some(&endpoint));
    }

    let resumed = cluster.wait_leader(None).await;
    assert_eq!(resumed.region_id, initial.region_id);
    assert_eq!(resumed.cluster_id, initial.cluster_id);
    let after_route = scan_route(cluster.scheduler(), cluster.cluster_id).await;
    assert_eq!(
        after_route.region.as_ref().unwrap().peers.len(),
        before_route.region.as_ref().unwrap().peers.len()
    );
    let stores = all_stores(cluster.scheduler(), cluster.cluster_id).await;
    assert_eq!(stores.len(), 3);

    let resumed_leader_idx = cluster.node_index_for_store(resumed.store_id).await;
    let mut resumed_kv = cluster.kv_for(resumed_leader_idx).await;
    let latest = range_call(&mut resumed_kv, range(resumed, point(KEY), 0)).await;
    assert_eq!(range_result(&latest).kvs[0].value.as_ref(), b"persisted-2");
    assert_eq!(range_result(&latest).kvs[0].mod_revision, rev2);

    let hist = range_call(&mut resumed_kv, range(resumed, point(KEY), rev1)).await;
    assert_eq!(range_result(&hist).kvs[0].value.as_ref(), b"persisted-1");

    let w3 = cas_call(&mut resumed_kv, update(resumed, KEY, rev2, b"persisted-3")).await;
    assert!(execution(&w3).revision > rev2);

    cluster.shutdown().await;
}

#[tokio::test]
async fn test_three_node_scheduler_restart_recovers_routing() {
    let mut cluster = ThreeNodeCluster::start().await;
    let initial = cluster.wait_leader(None).await;
    let leader_idx = cluster.node_index_for_store(initial.store_id).await;
    let mut leader_kv = cluster.kv_for(leader_idx).await;

    let written = cas_call(
        &mut leader_kv,
        create(initial, KEY, b"before-sched-restart"),
    )
    .await;
    assert!(written.header.as_ref().unwrap().error.is_none());
    let rev1 = execution(&written).revision;
    assert!(rev1 > 1);

    let read_before = range_call(&mut leader_kv, range(initial, point(KEY), 0)).await;
    assert_eq!(
        range_result(&read_before).kvs[0].value.as_ref(),
        b"before-sched-restart"
    );

    let old_scheduler = cluster.scheduler.take().unwrap();
    let sched_addr = old_scheduler.address;
    let sched_dir = old_scheduler.stop_keeping_dir().await;

    let restarted_scheduler =
        TestScheduler::restart_at_with_peers(cluster.cluster_id, sched_addr, sched_dir, 3).await;
    assert_eq!(restarted_scheduler.address, sched_addr);
    cluster.scheduler = Some(restarted_scheduler);

    let mut client = scheduler_client(sched_addr);
    let recovered = tokio::time::timeout(Duration::from_secs(25), async {
        loop {
            for node in &cluster.nodes {
                assert!(
                    !node.running.as_ref().unwrap().task.is_finished(),
                    "all 3 server tasks must stay alive across scheduler restart"
                );
            }
            let stores = all_stores(cluster.scheduler(), cluster.cluster_id).await;
            if stores.len() == 3
                && let Ok(Ok(resp)) = tokio::time::timeout(
                    RPC_PROBE_TIMEOUT,
                    client.get_region(GetRegionRequest {
                        header: Some(RequestHeader {
                            cluster_id: cluster.cluster_id,
                        }),
                        key: Bytes::from_static(KEY),
                    }),
                )
                .await
            {
                let resp = resp.into_inner();
                if resp.header.as_ref().is_some_and(|h| h.error.is_none())
                    && let Some(route) = resp.route
                    && let Some(region) = route.region
                    && let Some(leader) = route.leader
                    && stores.iter().any(|s| s.store_id == leader.store_id)
                {
                    let epoch = region.epoch.unwrap();
                    break Identity {
                        cluster_id: cluster.cluster_id,
                        region_id: region.region_id,
                        store_id: leader.store_id,
                        epoch_version: epoch.version,
                        epoch_conf_ver: epoch.conf_ver,
                    };
                }
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("stores must re-register and restore GetRegion leader after scheduler restart");

    assert_eq!(recovered.region_id, initial.region_id);
    for node in &cluster.nodes {
        assert!(!node.running.as_ref().unwrap().task.is_finished());
    }

    let recovered_leader_idx = cluster.node_index_for_store(recovered.store_id).await;
    let mut recovered_kv = cluster.kv_for(recovered_leader_idx).await;

    let hist = range_call(&mut recovered_kv, range(recovered, point(KEY), rev1)).await;
    assert!(hist.header.as_ref().unwrap().error.is_none());
    assert_eq!(
        range_result(&hist).kvs[0].value.as_ref(),
        b"before-sched-restart"
    );

    let updated = cas_call(
        &mut recovered_kv,
        update(recovered, KEY, rev1, b"after-sched-restart"),
    )
    .await;
    assert!(updated.header.as_ref().unwrap().error.is_none());
    let rev2 = execution(&updated).revision;
    assert!(rev2 > rev1);

    let latest = range_call(&mut recovered_kv, range(recovered, point(KEY), 0)).await;
    assert!(latest.header.as_ref().unwrap().error.is_none());
    assert_eq!(
        range_result(&latest).kvs[0].value.as_ref(),
        b"after-sched-restart"
    );
    assert_eq!(range_result(&latest).kvs[0].mod_revision, rev2);

    cluster.shutdown().await;
}
