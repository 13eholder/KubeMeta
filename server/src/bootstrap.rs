//! 顶层启动编排：client 端点绑定先于任何目录、DB 或 Raft 副作用，
//! 全部启动失败收敛到唯一 [`BootstrapError`]。

mod region;

pub(crate) mod node;

use std::collections::{BTreeMap, BTreeSet};
use std::net::SocketAddr;
use std::path::PathBuf;
use std::time::Duration;

use bytes::Bytes;
use tokio::net::TcpSocket;
use tokio::time::{Instant, sleep};

use crate::config::{Config, NetworkConfig};
use crate::node::{RegionMeta, StoreMeta};
use crate::raft::{PeerNode, RaftStartError};
use crate::scheduler::{
    BootstrapInput, Client, ControlPlaneOperation, Epoch, Error as SchedulerError, PeerInput,
    RegionRoute, StoreRecord,
};
use crate::server::{HeartbeatConfig, Server};

const REGION_START: &[u8] = b"/registry/";
const REGION_END: &[u8] = b"/registry0";
const STORE_ID_COUNT: u32 = 1;
const TOPOLOGY_WAIT_TIMEOUT: Duration = Duration::from_secs(5);
const TOPOLOGY_POLL_INTERVAL: Duration = Duration::from_millis(50);
const INITIAL_EPOCH: Epoch = Epoch {
    version: 1,
    conf_ver: 1,
};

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
    let peer_address = config.network.peer_listen_address;
    let peer_socket =
        bind_peer_socket(&config.network).map_err(|source| BootstrapError::BindPeer {
            address: peer_address,
            source,
        })?;
    let peer_local_addr = peer_socket
        .local_addr()
        .map_err(|source| BootstrapError::BindPeer {
            address: peer_address,
            source,
        })?;
    let peer_url = advertised_peer_url(&config.network, peer_local_addr);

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
        .put_store(store_id, &client_url, &peer_url)
        .await
        .map_err(|source| BootstrapError::Scheduler {
            operation: ControlPlaneOperation::PutStore,
            source,
        })?;
    let discovered = if config.cluster.bootstrap {
        bootstrap_topology(&mut scheduler, store_id, config.cluster.replicas).await?
    } else {
        join_topology(&mut scheduler, store_id).await?
    };

    let mut store_meta = StoreMeta::new(scheduler.cluster_id(), store_id);
    store_meta.add_region(
        discovered.region_id,
        RegionMeta::with_peers(
            Bytes::from_static(REGION_START),
            Bytes::from_static(REGION_END),
            discovered.local_peer_id,
            discovered.peers,
        ),
    );
    let heartbeats = HeartbeatConfig::new(
        Duration::from_millis(config.scheduler.store_heartbeat_interval_ms),
        Duration::from_millis(config.scheduler.region_heartbeat_interval_ms),
    );
    let (node, peer_server) = node::bootstrap_node(config, store_meta, tso, peer_socket).await?;
    Ok(Server::new(
        socket,
        local_addr,
        node,
        scheduler,
        heartbeats,
        peer_server,
    ))
}

struct DiscoveredRegion {
    region_id: u64,
    local_peer_id: u64,
    peers: BTreeMap<u64, PeerNode>,
}

async fn bootstrap_topology(
    scheduler: &mut Client,
    store_id: u64,
    replicas: u32,
) -> Result<DiscoveredRegion, BootstrapError> {
    let mut stores = wait_for_stores(scheduler, replicas).await?;
    let Some(id_count) = replicas.checked_add(1) else {
        return Err(BootstrapError::Topology {
            reason: format!("replica count {replicas} leaves no id for the region"),
        });
    };
    let ids = scheduler
        .alloc_id(id_count)
        .await
        .map_err(|source| BootstrapError::Scheduler {
            operation: ControlPlaneOperation::AllocId,
            source,
        })?;
    stores.sort_by_key(|store| store.store_id);
    let mut peers = BTreeMap::new();
    let mut local_peer_id = None;
    for (offset, store) in stores.iter().enumerate() {
        let peer_id = ids.first_id + 1 + offset as u64;
        if store.store_id == store_id {
            local_peer_id = Some(peer_id);
        }
        peers.insert(
            peer_id,
            PeerNode {
                store_id: store.store_id,
                peer_url: store.peer_url.clone(),
            },
        );
    }
    let Some(local_peer_id) = local_peer_id else {
        return Err(BootstrapError::Topology {
            reason: format!("cluster store list does not include store {store_id}"),
        });
    };
    let input = BootstrapInput {
        store_id,
        region_id: ids.first_id,
        peers: peers
            .iter()
            .map(|(peer_id, node)| PeerInput {
                peer_id: *peer_id,
                store_id: node.store_id,
            })
            .collect(),
        start_key: Bytes::from_static(REGION_START),
        end_key: Bytes::from_static(REGION_END),
        epoch: INITIAL_EPOCH,
    };
    match scheduler.bootstrap(&input).await {
        Ok(()) => Ok(DiscoveredRegion {
            region_id: ids.first_id,
            local_peer_id,
            peers,
        }),
        Err(error) if error.is_already_bootstrapped() => {
            let Some(existing_region_id) = error.already_bootstrapped_region_id() else {
                return Err(BootstrapError::Topology {
                    reason: String::from(
                        "already bootstrapped rejection does not carry the region id",
                    ),
                });
            };
            adopt_existing(scheduler, store_id, existing_region_id, &stores).await
        }
        Err(source) => Err(BootstrapError::Scheduler {
            operation: ControlPlaneOperation::Bootstrap,
            source,
        }),
    }
}

async fn adopt_existing(
    scheduler: &mut Client,
    store_id: u64,
    region_id: u64,
    stores: &[StoreRecord],
) -> Result<DiscoveredRegion, BootstrapError> {
    let route = scheduler
        .get_region_by_id(region_id)
        .await
        .map_err(|source| BootstrapError::Scheduler {
            operation: ControlPlaneOperation::GetRegion,
            source,
        })?;
    let existing_stores: BTreeSet<u64> = route.peers.iter().map(|peer| peer.store_id).collect();
    let observed_stores: BTreeSet<u64> = stores.iter().map(|store| store.store_id).collect();
    if existing_stores != observed_stores
        || route.start_key != Bytes::from_static(REGION_START)
        || route.end_key != Bytes::from_static(REGION_END)
        || route.epoch != INITIAL_EPOCH
    {
        return Err(BootstrapError::Topology {
            reason: format!(
                "existing bootstrap record for region {region_id} does not match the cluster topology"
            ),
        });
    }
    let urls: BTreeMap<u64, &StoreRecord> =
        stores.iter().map(|store| (store.store_id, store)).collect();
    let mut peers = BTreeMap::new();
    let mut local_peer_id = None;
    for peer in &route.peers {
        if peer.store_id == store_id {
            local_peer_id = Some(peer.peer_id);
        }
        peers.insert(
            peer.peer_id,
            PeerNode {
                store_id: peer.store_id,
                peer_url: urls[&peer.store_id].peer_url.clone(),
            },
        );
    }
    let Some(local_peer_id) = local_peer_id else {
        return Err(BootstrapError::Topology {
            reason: format!("existing bootstrap record carries no peer for store {store_id}"),
        });
    };
    Ok(DiscoveredRegion {
        region_id: route.region_id,
        local_peer_id,
        peers,
    })
}

async fn join_topology(
    scheduler: &mut Client,
    store_id: u64,
) -> Result<DiscoveredRegion, BootstrapError> {
    let route = wait_for_region(scheduler).await?;
    if route.start_key != Bytes::from_static(REGION_START)
        || route.end_key != Bytes::from_static(REGION_END)
        || route.epoch != INITIAL_EPOCH
    {
        return Err(BootstrapError::Topology {
            reason: format!(
                "bootstrap record for region {} does not match the fixed range and epoch",
                route.region_id
            ),
        });
    }
    let Some(local) = route.peers.iter().find(|peer| peer.store_id == store_id) else {
        return Err(BootstrapError::Topology {
            reason: format!(
                "bootstrap record for region {} carries no peer on store {store_id}",
                route.region_id
            ),
        });
    };
    let stores = scheduler
        .get_all_stores()
        .await
        .map_err(|source| BootstrapError::Scheduler {
            operation: ControlPlaneOperation::GetAllStores,
            source,
        })?;
    let urls: BTreeMap<u64, &StoreRecord> =
        stores.iter().map(|store| (store.store_id, store)).collect();
    let observed_stores: BTreeSet<u64> = urls.keys().copied().collect();
    let member_stores: BTreeSet<u64> = route.peers.iter().map(|peer| peer.store_id).collect();
    if member_stores != observed_stores {
        return Err(BootstrapError::Topology {
            reason: format!(
                "bootstrap record stores {member_stores:?} do not match the cluster stores {observed_stores:?}"
            ),
        });
    }
    let mut peers = BTreeMap::new();
    for peer in &route.peers {
        peers.insert(
            peer.peer_id,
            PeerNode {
                store_id: peer.store_id,
                peer_url: urls[&peer.store_id].peer_url.clone(),
            },
        );
    }
    Ok(DiscoveredRegion {
        region_id: route.region_id,
        local_peer_id: local.peer_id,
        peers,
    })
}

async fn wait_for_stores(
    scheduler: &mut Client,
    replicas: u32,
) -> Result<Vec<StoreRecord>, BootstrapError> {
    let deadline = Instant::now() + TOPOLOGY_WAIT_TIMEOUT;
    loop {
        let stores =
            scheduler
                .get_all_stores()
                .await
                .map_err(|source| BootstrapError::Scheduler {
                    operation: ControlPlaneOperation::GetAllStores,
                    source,
                })?;
        if stores.len() > replicas as usize {
            return Err(BootstrapError::Topology {
                reason: format!(
                    "cluster registers {} stores but replicas is {replicas}",
                    stores.len()
                ),
            });
        }
        if stores.len() == replicas as usize {
            return Ok(stores);
        }
        if Instant::now() + TOPOLOGY_POLL_INTERVAL >= deadline {
            return Err(BootstrapError::Topology {
                reason: format!(
                    "timed out waiting for {replicas} stores; {} registered",
                    stores.len()
                ),
            });
        }
        sleep(TOPOLOGY_POLL_INTERVAL).await;
    }
}

async fn wait_for_region(scheduler: &mut Client) -> Result<RegionRoute, BootstrapError> {
    let deadline = Instant::now() + TOPOLOGY_WAIT_TIMEOUT;
    loop {
        let result = scheduler.get_region(Bytes::from_static(REGION_START)).await;
        match result {
            Ok(route) => return Ok(route),
            Err(error) if error.is_region_not_found() => {
                if Instant::now() + TOPOLOGY_POLL_INTERVAL >= deadline {
                    return Err(BootstrapError::Topology {
                        reason: String::from("timed out waiting for the bootstrap record"),
                    });
                }
                sleep(TOPOLOGY_POLL_INTERVAL).await;
            }
            Err(source) => {
                return Err(BootstrapError::Scheduler {
                    operation: ControlPlaneOperation::GetRegion,
                    source,
                });
            }
        }
    }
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

fn bind_peer_socket(network: &NetworkConfig) -> std::io::Result<TcpSocket> {
    let socket = match network.peer_listen_address {
        SocketAddr::V4(_) => TcpSocket::new_v4()?,
        SocketAddr::V6(_) => TcpSocket::new_v6()?,
    };
    socket.bind(network.peer_listen_address)?;
    Ok(socket)
}

fn network_violation(
    network: &NetworkConfig,
    scheduler_endpoint: &str,
) -> Option<(&'static str, &'static str)> {
    if matches!(url_port(&network.peer_url), Some("0")) && network.peer_listen_address.port() != 0 {
        return Some((
            "peer_url",
            "peer url port 0 requires peer listen address port 0",
        ));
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

fn advertised_peer_url(network: &NetworkConfig, local_addr: SocketAddr) -> String {
    if network.peer_listen_address.port() != 0 || !matches!(url_port(&network.peer_url), Some("0"))
    {
        return network.peer_url.clone();
    }
    replace_zero_port(&network.peer_url, local_addr.port())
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

    #[error("bind peer endpoint {address}")]
    BindPeer {
        address: SocketAddr,
        #[source]
        source: std::io::Error,
    },

    #[error("listen peer endpoint {address}")]
    ListenPeer {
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

    #[error("cluster topology: {reason}")]
    Topology { reason: String },
}

#[cfg(test)]
#[path = "../tests/unit/bootstrap/test_support.rs"]
pub(crate) mod test_support;

#[cfg(test)]
#[path = "../tests/unit/bootstrap.rs"]
mod tests;
