mod command;
mod config;
mod mvcc;
mod node;
mod peer;
mod raft;
mod router;
mod server;
mod service;

use std::sync::Arc;

use bytes::Bytes;
pub use config::{CONFIG_FILE, Config, ConfigLoadError};
pub use node::BootstrapError;
use node::{GlobalCtx, RegionMeta, StoreMeta};
pub use raft::RaftStartError;
pub use server::Server;

/// 生产固定 Region 1 的范围 [/registry/, /registry0)，覆盖当前支持的
/// Kubernetes 存储前缀。
const REGION_ID: u64 = 1;
const REGION_START: &[u8] = b"/registry/";
const REGION_END: &[u8] = b"/registry0";

/// 预留客户端地址并启动固定生产节点；返回的 Server 尚未开始监听。
pub async fn start(config: Config) -> Result<Server, StartupError> {
    let listen_address = config.network.listen_address;
    let mut store_meta = StoreMeta::new(config.node.cluster_id, config.node.member_id);
    store_meta.add_region(
        REGION_ID,
        RegionMeta::interval(
            Bytes::from_static(REGION_START),
            Bytes::from_static(REGION_END),
        ),
    );
    let ctx = Arc::new(GlobalCtx { config, store_meta });

    let (socket, local_addr) = server::reserve(listen_address)?;
    let node = node::bootstrap(ctx).await?;
    Ok(Server::new(socket, local_addr, node))
}

/// 普通启动编排失败：保留网络预留或节点存储启动的实际来源。
#[derive(Debug, thiserror::Error)]
#[allow(clippy::large_enum_variant)]
pub enum StartupError {
    #[error(transparent)]
    Io(#[from] std::io::Error),
    #[error(transparent)]
    Storage(#[from] BootstrapError),
}
