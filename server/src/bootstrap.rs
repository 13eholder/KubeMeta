//! 顶层启动编排：client 端点绑定先于任何目录、DB 或 Raft 副作用，
//! 全部启动失败收敛到唯一 [`BootstrapError`]。

mod region;

pub(crate) mod node;

use std::net::SocketAddr;
use std::path::PathBuf;
use std::time::Duration;

use bytes::Bytes;
use tokio::net::TcpSocket;

use crate::config::{Config, NetworkConfig};
use crate::node::{RegionMeta, StoreMeta};
use crate::raft::RaftStartError;
use crate::scheduler::{
    BootstrapInput, Client, ControlPlaneOperation, Epoch, Error as SchedulerError,
};
use crate::server::{HeartbeatConfig, Server};

const REGION_START: &[u8] = b"/registry/";
const REGION_END: &[u8] = b"/registry0";
const STORE_ID_COUNT: u32 = 1;
const REGION_ID_COUNT: u32 = 2;

/// 启动生产节点：先绑定 client 端点，再经 Scheduler 发现/分配/注册/Bootstrap
/// 动态装配身份与 Region，最后组装持有未 listen socket 的 [`Server`]。
pub async fn start(config: Config) -> Result<Server, BootstrapError> {
    if let Some((field, reason)) = network_violation(&config.network, &config.scheduler.endpoint) {
        return Err(BootstrapError::Network { field, reason });
    }
    let address = config.network.client_listen_address;
    let socket = bind_client_socket(&config.network)
        .map_err(|source| BootstrapError::BindClient { address, source })?;
    let local_addr = socket
        .local_addr()
        .map_err(|source| BootstrapError::BindClient { address, source })?;
    let client_url = advertised_client_url(&config.network, local_addr);

    let mut scheduler = Client::connect(&config.scheduler.endpoint).map_err(|source| {
        BootstrapError::Scheduler {
            operation: ControlPlaneOperation::Discover,
            source,
        }
    })?;
    scheduler
        .get_members()
        .await
        .map_err(|source| BootstrapError::Scheduler {
            operation: ControlPlaneOperation::Discover,
            source,
        })?;
    let tso = scheduler.tso_client();
    let store_ids =
        scheduler
            .alloc_id(STORE_ID_COUNT)
            .await
            .map_err(|source| BootstrapError::Scheduler {
                operation: ControlPlaneOperation::AllocId,
                source,
            })?;
    let store_id = store_ids.first_id;
    scheduler
        .put_store(store_id, &client_url, &config.network.peer_url)
        .await
        .map_err(|source| BootstrapError::Scheduler {
            operation: ControlPlaneOperation::PutStore,
            source,
        })?;
    let region_ids = scheduler
        .alloc_id(REGION_ID_COUNT)
        .await
        .map_err(|source| BootstrapError::Scheduler {
            operation: ControlPlaneOperation::AllocId,
            source,
        })?;
    let region_id = region_ids.first_id;
    let peer_id = region_ids.first_id + u64::from(region_ids.count) - 1;
    let descriptor = RegionMeta::interval(
        Bytes::from_static(REGION_START),
        Bytes::from_static(REGION_END),
        peer_id,
    );
    let bootstrap = BootstrapInput {
        store_id,
        region_id,
        peer_id,
        start_key: Bytes::from_static(REGION_START),
        end_key: Bytes::from_static(REGION_END),
        epoch: Epoch {
            version: descriptor.epoch.version,
            conf_ver: descriptor.epoch.conf_ver,
        },
    };
    if let Err(error) = scheduler.bootstrap(&bootstrap).await {
        if error.is_already_bootstrapped() {
            panic!(
                "scheduler already holds a bootstrap record; refusing to reuse or rewrite existing metadata: {error}"
            );
        }
        return Err(BootstrapError::Scheduler {
            operation: ControlPlaneOperation::Bootstrap,
            source: error,
        });
    }

    let mut store_meta = StoreMeta::new(scheduler.cluster_id(), store_id);
    store_meta.add_region(region_id, descriptor);
    let heartbeats = HeartbeatConfig::new(
        Duration::from_millis(config.scheduler.store_heartbeat_interval_ms),
        Duration::from_millis(config.scheduler.region_heartbeat_interval_ms),
    );
    let node = node::bootstrap_node(config, store_meta, tso).await?;
    Ok(Server::new(socket, local_addr, node, scheduler, heartbeats))
}

/// 只执行 `TcpSocket::bind`，不调用 listen，先于任何 Scheduler 副作用。
fn bind_client_socket(network: &NetworkConfig) -> std::io::Result<TcpSocket> {
    let socket = match network.client_listen_address {
        SocketAddr::V4(_) => TcpSocket::new_v4()?,
        SocketAddr::V6(_) => TcpSocket::new_v6()?,
    };
    socket.bind(network.client_listen_address)?;
    Ok(socket)
}

fn network_violation(
    network: &NetworkConfig,
    scheduler_endpoint: &str,
) -> Option<(&'static str, &'static str)> {
    if matches!(url_port(&network.peer_url), Some("0")) {
        return Some(("peer_url", "port 0 cannot be advertised as a peer url"));
    }
    let schemes = [
        ("scheduler_endpoint", scheduler_endpoint),
        ("client_url", network.client_url.as_str()),
        ("peer_url", network.peer_url.as_str()),
    ];
    for (field, url) in schemes {
        if !matches!(url.split_once("://"), Some(("http", _rest))) {
            return Some((field, "url scheme must be http"));
        }
    }
    None
}

fn advertised_client_url(network: &NetworkConfig, local_addr: SocketAddr) -> String {
    if network.client_listen_address.port() != 0
        || !matches!(url_port(&network.client_url), Some("0"))
    {
        return network.client_url.clone();
    }
    replace_zero_port(&network.client_url, local_addr.port())
}

fn replace_zero_port(url: &str, port: u16) -> String {
    let (scheme, rest) = url
        .split_once("://")
        .expect("client url carries an http scheme");
    let authority_end = rest.find(['/', '?', '#']).unwrap_or(rest.len());
    let (authority, suffix) = rest.split_at(authority_end);
    let host = authority
        .strip_suffix(":0")
        .expect("client url advertises port 0");
    format!("{scheme}://{host}:{port}{suffix}")
}

fn url_port(url: &str) -> Option<&str> {
    let (_, rest) = url.split_once("://")?;
    let authority_end = rest.find(['/', '?', '#']).unwrap_or(rest.len());
    let authority = &rest[..authority_end];
    if let Some(rest) = authority.strip_prefix('[') {
        let (_, tail) = rest.split_once(']')?;
        return tail.strip_prefix(':');
    }
    let (_, port) = authority.rsplit_once(':')?;
    Some(port)
}

/// 启动失败：保留 client bind、目录、数据库或具体 Region 的实际来源。
#[derive(Debug, thiserror::Error)]
#[allow(clippy::large_enum_variant)]
pub enum BootstrapError {
    #[error("bind client endpoint {address}")]
    BindClient {
        address: SocketAddr,
        #[source]
        source: std::io::Error,
    },

    #[error("prepare directory {path}")]
    PrepareDirectory {
        path: PathBuf,
        #[source]
        source: std::io::Error,
    },

    #[error("open rocksdb storage")]
    RocksDb(#[source] kubemeta_rocksdb::Error),

    #[error("start region {region_id}")]
    Region {
        region_id: u64,
        #[source]
        source: RaftStartError,
    },

    #[error("region {region_id} startup timed out")]
    RegionTimeout { region_id: u64 },

    #[error("invalid network config {field}: {reason}")]
    Network {
        field: &'static str,
        reason: &'static str,
    },

    #[error("scheduler {operation} failed")]
    Scheduler {
        operation: ControlPlaneOperation,
        #[source]
        source: SchedulerError,
    },
}

#[cfg(test)]
#[path = "../tests/unit/bootstrap/test_support.rs"]
pub(crate) mod test_support;

#[cfg(test)]
#[path = "../tests/unit/bootstrap.rs"]
mod tests;
