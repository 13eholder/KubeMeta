use std::net::{IpAddr, Ipv4Addr, SocketAddr, SocketAddrV4};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::Duration;

use kubemeta_proto::kubemeta as native;
use kubemeta_proto::kubemeta::scheduler_client::SchedulerClient;
use tokio::sync::oneshot;
use tokio::task::JoinHandle;
use tonic::transport::{Channel, Endpoint};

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
            "127.0.0.1:2380",
            dir.path().to_path_buf(),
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

    pub(crate) fn endpoint(&self) -> SocketAddrV4 {
        match self.address {
            SocketAddr::V4(address) => address,
            SocketAddr::V6(_) => panic!("scheduler harness binds an IPv4 endpoint"),
        }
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

pub(crate) async fn run_ports(
    client: super::Client,
    revisions: tokio::sync::mpsc::Receiver<crate::command::RevisionRequest>,
    addresses: tokio::sync::mpsc::Receiver<crate::scheduler::PeerAddressRequest>,
    mut stop: tokio::sync::watch::Receiver<bool>,
) -> Result<(), super::ClientRunError> {
    let mut workers = tokio::task::JoinSet::new();
    let tso = super::TsoWorker::new(client.clone(), revisions, stop.clone());
    workers.spawn(async move { ("tso", tso.run().await) });
    let address = super::AddressWorker::new(client, addresses, stop.clone());
    workers.spawn(async move { ("peer address", address.run().await) });
    loop {
        if *stop.borrow_and_update() {
            break;
        }
        tokio::select! {
            biased;
            changed = stop.changed() => {
                changed.expect("fixture stop sender must outlive the ports");
            }
            joined = workers.join_next() => {
                return match joined {
                    Some(Ok((worker, Ok(())))) => {
                        Err(super::ClientRunError::WorkerExited { worker })
                    }
                    Some(Ok((_, Err(error)))) => Err(error),
                    Some(Err(error)) if error.is_panic() => std::panic::resume_unwind(error.into_panic()),
                    Some(Err(_)) => Err(super::ClientRunError::WorkerExited { worker: "join" }),
                    None => Err(super::ClientRunError::WorkerExited { worker: "all" }),
                };
            }
        }
    }
    let mut panic = None;
    let mut failure = None;
    while let Some(joined) = workers.join_next().await {
        match joined {
            Ok((_, Ok(()))) => {}
            Ok((worker, Err(error))) => {
                if failure.is_some() {
                    tracing::error!(event = "worker.failed", phase = "drain", worker, error = ?error);
                } else {
                    failure = Some(error);
                }
            }
            Err(error) if error.is_panic() => {
                if panic.is_none() {
                    panic = Some(error.into_panic());
                }
            }
            Err(_) => {
                if failure.is_none() {
                    failure = Some(super::ClientRunError::WorkerExited { worker: "join" });
                }
            }
        }
    }
    if let Some(payload) = panic {
        std::panic::resume_unwind(payload);
    }
    failure.map_or(Ok(()), Err)
}
