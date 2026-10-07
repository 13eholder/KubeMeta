//! 节点存储启动：共享资源准备、并发 Region 装配与失败取消。

use std::panic;
use std::sync::Arc;
use std::time::Duration;

use tokio::task::JoinSet;
use tokio::time::{self, Instant};

use super::{GlobalCtx, NodeStorage};
use crate::peer::Peer;
use crate::raft::{RaftStartError, SharedStorage};

const REGION_START_TIMEOUT: Duration = Duration::from_secs(10);

/// 节点存储启动失败；来源保留目录、数据库或具体 Region 的原始错误。
#[derive(Debug, thiserror::Error)]
#[allow(clippy::large_enum_variant)]
pub enum BootstrapError {
    #[error("startup I/O failed")]
    Io(#[from] std::io::Error),
    #[error("open rocksdb storage failed")]
    RocksDb(#[from] rust_rocksdb::Error),
    #[error("start region {region_id} failed: {source}")]
    Region {
        region_id: u64,
        #[source]
        source: RaftStartError,
    },
    #[error("region {region_id} startup timed out")]
    RegionTimeout { region_id: u64 },
}

/// 准备一次节点级共享存储，再并发启动全部已描述 Region；全部成功后
/// 返回已登记的同一节点。失败时请求取消其余启动 task 后立即返回。
pub(crate) async fn bootstrap(ctx: Arc<GlobalCtx>) -> Result<Arc<NodeStorage>, BootstrapError> {
    let data_dir = &ctx.config.storage.data_dir;
    let snap_dir = &ctx.config.storage.snap_dir;
    std::fs::create_dir_all(data_dir)?;
    std::fs::create_dir_all(snap_dir)?;
    let storage = SharedStorage::open(data_dir)?;
    let node = Arc::new(NodeStorage::new(Arc::clone(&ctx), storage));
    let mut tasks = JoinSet::new();
    for &region_id in node.store_meta().regions().keys() {
        let deadline = Instant::now() + REGION_START_TIMEOUT;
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

    Ok(node)
}

async fn bootstrap_region(
    node: Arc<NodeStorage>,
    region_id: u64,
    deadline: Instant,
) -> Result<(), BootstrapError> {
    if Instant::now() >= deadline {
        return Err(BootstrapError::RegionTimeout { region_id });
    }

    let peer = tokio::select! {
        biased;
        result = async {
            let peer = node.create_peer(region_id).await?;
            peer.start().await?;
            Ok::<Peer, RaftStartError>(peer)
        } => {
            result.map_err(|source| BootstrapError::Region { region_id, source })?
        }
        _ = time::sleep_until(deadline) => {
            return Err(BootstrapError::RegionTimeout { region_id });
        }
    };

    if Instant::now() >= deadline {
        return Err(BootstrapError::RegionTimeout { region_id });
    }

    node.add_peer(&peer);
    if Instant::now() >= deadline {
        return Err(BootstrapError::RegionTimeout { region_id });
    }

    Ok(())
}
