//! NodeStorage：节点级存储入口。
//!
//! 持节点共享上下文与 Router；节点身份与 Region 描述集中在唯一
//! [`StoreMeta`]，与唯一 [`Config`](crate::config::Config) 一起经 [`GlobalCtx`] 共享，发布后
//! 不再修改。

mod global_ctx;
mod router;

use std::sync::Arc;

pub(crate) use global_ctx::{GlobalCtx, RegionMeta, StoreMeta};
use router::Router;

use crate::command::{
    CommandMeta, RangeCommand, RangeOutcome, RegionEpoch, TxnCommand, TxnOutcome,
};
use crate::peer::Peer;
use crate::raft::{RaftStartError, SharedStorage, create_raft};

pub(crate) struct HeartbeatSnapshot {
    pub(crate) region_id: u64,
    pub(crate) peer_id: u64,
    pub(crate) epoch: RegionEpoch,
    pub(crate) leader_id: Option<u64>,
    pub(crate) leader_term: u64,
    pub(crate) watermark: i64,
    pub(crate) leader_last_log_index: Option<u64>,
}

pub(crate) struct NodeStorage {
    storage: SharedStorage,
    ctx: Arc<GlobalCtx>,
    router: Arc<Router>,
}

impl NodeStorage {
    pub(crate) fn new(ctx: Arc<GlobalCtx>, storage: SharedStorage) -> Self {
        let router = Arc::new(Router::new(Arc::clone(&ctx)));
        Self {
            storage,
            ctx,
            router,
        }
    }

    pub(crate) async fn create_peer(&self, region_id: u64) -> Result<Peer, RaftStartError> {
        let Some(region) = self.ctx.store_meta.regions().get(&region_id) else {
            panic!("region {region_id} is not described in shared store meta");
        };
        let peer_id = region.peer_id;
        let raft_group = create_raft(peer_id, region_id, &self.storage).await?;
        Ok(Peer::new(
            peer_id,
            region_id,
            Arc::clone(&self.ctx),
            raft_group,
        ))
    }

    pub(crate) fn add_peer(&self, peer: &Peer) {
        peer.assert_identity(&self.ctx.store_meta);
        self.router.register(peer.clone())
    }

    pub(crate) fn heartbeat_snapshot(&self, region_id: u64) -> HeartbeatSnapshot {
        let Some(peer) = self.router.peer(region_id) else {
            panic!("region {region_id} is not registered");
        };
        peer.heartbeat_snapshot()
    }

    pub(crate) fn store_meta(&self) -> &StoreMeta {
        &self.ctx.store_meta
    }

    pub(crate) async fn txn(
        &self,
        meta: CommandMeta,
        command: TxnCommand,
    ) -> Result<TxnOutcome, crate::peer::PeerError> {
        self.router.txn(meta, command).await
    }

    pub(crate) async fn range(
        &self,
        meta: CommandMeta,
        command: RangeCommand,
    ) -> Result<RangeOutcome, crate::peer::PeerError> {
        self.router.range(meta, command).await
    }
}

#[cfg(test)]
pub(crate) mod test_support {
    use std::net::{IpAddr, Ipv4Addr, SocketAddr};
    use std::path::PathBuf;
    use std::sync::atomic::{AtomicU32, Ordering};

    use crate::config::Config;

    static DIR_COUNTER: AtomicU32 = AtomicU32::new(0);

    /// 每次调用返回唯一的临时目录路径；目录由打开该路径的存储创建。
    pub(crate) fn unique_dir(tag: &str) -> PathBuf {
        let id = DIR_COUNTER.fetch_add(1, Ordering::SeqCst);
        std::env::temp_dir().join(format!("kubemeta-unit-{}-{id}-{tag}", std::process::id()))
    }

    /// 同 crate 测试共享的完整配置：唯一临时目录与默认等待期限/容量。
    pub(crate) fn configs() -> Config {
        Config::new(
            SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0),
            String::from("http://127.0.0.1:2379"),
            String::from("http://127.0.0.1:2381"),
            String::from("http://127.0.0.1:2380"),
            unique_dir("data"),
            unique_dir("snap"),
        )
    }

    /// 独立真实 RaftGroup。
    pub(crate) async fn raft_group() -> crate::raft::RaftGroup {
        let storage = crate::raft::SharedStorage::open(&unique_dir("raft")).unwrap();
        super::create_raft(1, 1, &storage).await.unwrap()
    }
}

#[cfg(test)]
#[path = "../tests/unit/node.rs"]
mod tests;
