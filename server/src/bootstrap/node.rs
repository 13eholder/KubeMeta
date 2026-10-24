//! 节点装配：目录与共享存储准备、Node 构造与启动计划。

use std::collections::BTreeMap;
use std::path::Path;
use std::sync::Arc;

use super::BootstrapError;
use crate::config::Config;
use crate::context::{NodeContext, StoreMeta};
use crate::node::NodeStorage;
use crate::peer::PeerStartMode;
use crate::raft::SharedStorage;

use tokio::sync::watch;

use crate::command::HeartbeatState;

pub(crate) async fn bootstrap_node(
    config: Config,
    store_meta: StoreMeta,
    heartbeats: watch::Sender<Arc<HeartbeatState>>,
) -> Result<(Arc<NodeStorage>, BTreeMap<u64, PeerStartMode>), BootstrapError> {
    let (config, store_meta, storage, plan) = super::blocking(move || {
        prepare_directory(&config.storage.data_dir)?;
        prepare_directory(&config.storage.snap_dir)?;
        let bootstrap = config.cluster.bootstrap;
        let storage =
            SharedStorage::open(&config.storage.data_dir).map_err(BootstrapError::RocksDb)?;
        let mut plan = BTreeMap::new();
        for region_id in store_meta.regions().keys().copied() {
            let has_state = storage
                .region_has_state(region_id)
                .map_err(|source| BootstrapError::RaftState { source })?;
            let mode = if bootstrap && !has_state {
                PeerStartMode::Initialize
            } else {
                PeerStartMode::Join
            };
            plan.insert(region_id, mode);
        }
        Ok((config, store_meta, storage, plan))
    })
    .await?;
    let ctx = Arc::new(NodeContext { config, store_meta });
    let node = Arc::new(NodeStorage::new(ctx, storage, heartbeats));
    Ok((node, plan))
}

/// 创建单个目录；失败保留精确路径与原始 I/O 来源。
#[allow(clippy::result_large_err)]
fn prepare_directory(path: &Path) -> Result<(), BootstrapError> {
    fs_err::create_dir_all(path).map_err(|source| BootstrapError::PrepareDirectory {
        path: path.to_path_buf(),
        source,
    })
}
