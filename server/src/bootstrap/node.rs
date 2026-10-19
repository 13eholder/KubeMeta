//! 节点装配：目录与共享存储准备、Node 构造及并发 Region 启动协调。

use std::panic;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use tokio::net::TcpSocket;
use tokio::task::JoinSet;
use tokio::time::Instant;

use super::BootstrapError;
use super::region::bootstrap_region;
use crate::config::Config;
use crate::node::{GlobalCtx, NodeStorage, StoreMeta};
use crate::raft::SharedStorage;
use crate::server::{LISTEN_BACKLOG, PeerServer};

/// 准备一次节点级共享存储，再并发启动全部已描述 Region；全部成功后
/// 返回已登记的同一节点。失败时请求取消其余启动 task 后立即返回。
pub(crate) async fn bootstrap_node(
    config: Config,
    store_meta: StoreMeta,
    tso: crate::scheduler::TsoClient,
    peer_socket: TcpSocket,
) -> Result<(Arc<NodeStorage>, PeerServer), BootstrapError> {
    prepare_directory(&config.storage.data_dir)?;
    prepare_directory(&config.storage.snap_dir)?;
    let storage = SharedStorage::open(&config.storage.data_dir).map_err(BootstrapError::RocksDb)?;
    let region_timeout = Duration::from_millis(config.raft.region_start_timeout_ms);
    let ctx = Arc::new(GlobalCtx { config, store_meta });
    let node = Arc::new(NodeStorage::new(Arc::clone(&ctx), storage, tso));
    let peer_address = peer_socket
        .local_addr()
        .expect("bound peer socket exposes its local address");
    let listener =
        peer_socket
            .listen(LISTEN_BACKLOG)
            .map_err(|source| BootstrapError::ListenPeer {
                address: peer_address,
                source,
            })?;
    let peer_server = PeerServer::serve(listener, Arc::clone(&node));
    if let Err(error) = bootstrap_regions(Arc::clone(&node), region_timeout).await {
        let (shutdown, task) = peer_server.into_parts();
        drop(shutdown);
        let _ = task.await;
        return Err(error);
    }
    Ok((node, peer_server))
}

/// 每组独立 Tokio task 并发启动，按完成顺序观察结果；首个普通失败
/// 或超时请求取消其余 task 后立即返回，已观察到的 panic 恢复 unwind。
async fn bootstrap_regions(
    node: Arc<NodeStorage>,
    region_timeout: Duration,
) -> Result<(), BootstrapError> {
    let mut tasks = JoinSet::new();
    for &region_id in node.store_meta().regions().keys() {
        let deadline = Instant::now() + region_timeout;
        let region_node = Arc::clone(&node);
        tasks.spawn(async move { bootstrap_region(region_node, region_id, deadline).await });
    }

    while let Some(result) = tasks.join_next().await {
        match result {
            Ok(Ok(())) => {}
            Ok(Err(error)) => {
                tasks.abort_all();
                return Err(error);
            }
            Err(error) if error.is_panic() => {
                tasks.abort_all();
                panic::resume_unwind(error.into_panic());
            }
            Err(error) => {
                tasks.abort_all();
                panic!("region bootstrap task was cancelled unexpectedly: {error}");
            }
        }
    }

    Ok(())
}

/// 创建单个目录；失败保留精确路径与原始 I/O 来源。
#[allow(clippy::result_large_err)]
fn prepare_directory(path: &Path) -> Result<(), BootstrapError> {
    std::fs::create_dir_all(path).map_err(|source| BootstrapError::PrepareDirectory {
        path: path.to_path_buf(),
        source,
    })
}
