//! 顶层启动编排：client 端点绑定先于任何目录、DB 或 Raft 副作用，
//! 全部启动失败收敛到唯一 [`BootstrapError`]。

mod region;

pub(crate) mod node;

use std::net::SocketAddr;
use std::path::PathBuf;

use bytes::Bytes;
use tokio::net::TcpListener;

use crate::config::{Config, NetworkConfig};
use crate::node::{RegionMeta, StoreMeta};
use crate::raft::RaftStartError;
use crate::server::Server;

/// 生产固定 Region 1 的范围 [/registry/, /registry0)，覆盖 Kubernetes 存储前缀。
const REGION_ID: u64 = 1;
const REGION_START: &[u8] = b"/registry/";
const REGION_END: &[u8] = b"/registry0";

/// 启动固定生产节点：先绑定 client 端点，再装配持久资源与 Region。
pub async fn start(config: Config) -> Result<Server, BootstrapError> {
    let mut store_meta = StoreMeta::new(config.node.cluster_id, config.node.member_id);
    store_meta.add_region(
        REGION_ID,
        RegionMeta::interval(
            Bytes::from_static(REGION_START),
            Bytes::from_static(REGION_END),
        ),
    );

    let client_listener = bind_client_listener(&config.network).await?;
    let node = node::bootstrap_node(config, store_meta).await?;
    Ok(Server::new(client_listener, node))
}

/// 一次 `TcpListener::bind` 同时完成 bind/listen；成功前不触碰
/// data/snap 目录，实际地址随时经 `TcpListener::local_addr()` 查询。
async fn bind_client_listener(network: &NetworkConfig) -> Result<TcpListener, BootstrapError> {
    TcpListener::bind(network.client_listen_address)
        .await
        .map_err(|source| BootstrapError::BindClient {
            address: network.client_listen_address,
            source,
        })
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
}
