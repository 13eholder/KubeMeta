use std::fs;
use std::io::ErrorKind;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU32, Ordering};

use super::*;

use crate::error::{HardStateOperation, MetaStoreError};
use tokio::sync::oneshot;

const CLUSTER: u64 = 7;
const ADVERTISE: &str = "http://scheduler:2380";

static DIR_COUNTER: AtomicU32 = AtomicU32::new(0);

struct TempDir {
    path: PathBuf,
}

impl TempDir {
    fn new(tag: &str) -> Self {
        let id = DIR_COUNTER.fetch_add(1, Ordering::SeqCst);
        let path = std::env::temp_dir().join(format!(
            "kubemeta-scheduler-server-{}-{id}-{tag}",
            std::process::id()
        ));
        Self { path }
    }

    fn path(&self) -> &Path {
        &self.path
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.path);
    }
}

fn ephemeral_v4() -> SocketAddr {
    SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0)
}

fn ephemeral_v6() -> SocketAddr {
    SocketAddr::new(IpAddr::V6(Ipv6Addr::LOCALHOST), 0)
}

fn config(address: SocketAddr, dir: &Path) -> Config {
    Config::new(CLUSTER, address, ADVERTISE, dir.to_path_buf(), 1_000).unwrap()
}

async fn connect(address: SocketAddr) -> tokio::net::TcpStream {
    for _ in 0..100_000 {
        if let Ok(stream) = tokio::net::TcpStream::connect(address).await {
            return stream;
        }
        tokio::task::yield_now().await;
    }
    panic!("scheduler endpoint did not start listening");
}

#[tokio::test]
async fn test_bind_conflict() {
    let blocker = tokio::net::TcpListener::bind(ephemeral_v4()).await.unwrap();
    let address = blocker.local_addr().unwrap();
    let dir = TempDir::new("bind-conflict");

    let error = match start(config(address, dir.path())).await {
        Ok(_) => panic!("occupied listen address must be rejected"),
        Err(error) => error,
    };
    match error {
        StartupError::Io(source) => assert_eq!(source.kind(), ErrorKind::AddrInUse),
        other => panic!("occupied listen address must fail with a bind I/O error, got {other:?}"),
    }
    assert!(!dir.path().exists());

    drop(blocker);
    let server = start(config(address, dir.path())).await.unwrap();
    assert_eq!(server.local_addr(), address);
}

#[tokio::test]
async fn test_local_addr_ipv4() {
    let dir = TempDir::new("local-addr-v4");
    let server = start(config(ephemeral_v4(), dir.path())).await.unwrap();
    let address = server.local_addr();
    assert_eq!(address.ip(), IpAddr::V4(Ipv4Addr::LOCALHOST));
    assert_ne!(address.port(), 0);
}

#[tokio::test]
async fn test_local_addr_ipv6() {
    let dir = TempDir::new("local-addr-v6");
    let server = start(config(ephemeral_v6(), dir.path())).await.unwrap();
    let address = server.local_addr();
    assert_eq!(address.ip(), IpAddr::V6(Ipv6Addr::LOCALHOST));
    assert_ne!(address.port(), 0);
}

#[tokio::test]
async fn test_start_reserves_before_serve() {
    let dir = TempDir::new("reserve");
    let server = start(config(ephemeral_v4(), dir.path())).await.unwrap();
    let address = server.local_addr();
    assert!(tokio::net::TcpStream::connect(address).await.is_err());
    assert!(tokio::net::TcpListener::bind(address).await.is_err());
    server.serve(async {}).await.unwrap();
}

#[tokio::test]
async fn test_serve_listen() {
    let dir = TempDir::new("serve-listen");
    let server = start(config(ephemeral_v4(), dir.path())).await.unwrap();
    let address = server.local_addr();
    assert!(tokio::net::TcpStream::connect(address).await.is_err());

    let (shutdown, shutdown_receiver) = oneshot::channel();
    let handle = tokio::spawn(server.serve(async move {
        let _ = shutdown_receiver.await;
    }));

    let connected = connect(address).await;
    drop(connected);
    let _ = shutdown.send(());
    handle.await.unwrap().unwrap();
}

#[tokio::test]
async fn test_serve_exit() {
    let dir = TempDir::new("serve-exit");
    let server = start(config(ephemeral_v4(), dir.path())).await.unwrap();
    let address = server.local_addr();
    server.serve(async {}).await.unwrap();
    let rebound = tokio::net::TcpListener::bind(address).await.unwrap();
    assert_eq!(rebound.local_addr().unwrap(), address);
}

#[tokio::test]
async fn test_serve_fatal() {
    let dir = TempDir::new("serve-fatal");
    let server = start(config(ephemeral_v4(), dir.path())).await.unwrap();
    let first = server
        .fatal
        .poison(HardStateOperation::Allocate, MetaStoreError::TrailingBytes);
    let error = server
        .serve(std::future::pending::<()>())
        .await
        .expect_err("a poisoned instance must stop serving");
    match error {
        ServeError::Fatal(error) => {
            assert!(std::sync::Arc::ptr_eq(&error, &first));
            assert!(error.to_string().contains("Allocate"));
        }
        other => panic!("poisoned instance must serve-fail with the fatal error, got {other:?}"),
    }
}

#[tokio::test]
async fn test_serve_fatal_priority() {
    let dir = TempDir::new("serve-fatal-priority");
    let server = start(config(ephemeral_v4(), dir.path())).await.unwrap();
    let first = server
        .fatal
        .poison(HardStateOperation::Allocate, MetaStoreError::TrailingBytes);
    server
        .fatal
        .poison(HardStateOperation::PutStore, MetaStoreError::TrailingBytes);
    let error = server
        .serve(async {})
        .await
        .expect_err("the first fatal error must outrank external shutdown");
    match error {
        ServeError::Fatal(error) => assert!(std::sync::Arc::ptr_eq(&error, &first)),
        other => panic!("fatal must outrank external shutdown, got {other:?}"),
    }
}
