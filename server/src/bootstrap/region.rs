//! 单 Region 启动：显式 create → start → add 顺序与组内期限判定。

use std::sync::Arc;

use tokio::time::{self, Instant};

use super::BootstrapError;
use crate::node::NodeStorage;
use crate::peer::Peer;
use crate::raft::RaftStartError;

/// 创建、启动并登记单个 Region；创建与启动共用调用方给定的 deadline，
/// 迟到的成功同样判为超时。
pub(super) async fn bootstrap_region(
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
            peer.start(deadline).await?;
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
