//! NodeStorage：节点级存储入口。
//!
//! 持节点共享上下文与 Router；节点身份与 Region 描述集中在唯一
//! [`StoreMeta`]，与唯一 [`Config`](crate::config::Config) 一起经 [`GlobalCtx`] 共享，发布后
//! 不再修改。空节点经 [`NodeStorage::create_peer`] 创建执行句柄，调用方
//! 经 [`Peer::start`] 独立启动后由 [`NodeStorage::add_peer`] 登记；
//! [`bootstrap`] 准备共享资源后并发装配已描述 Region，失败时保留错误来源。

mod bootstrap;
mod global_ctx;
mod router;

use std::sync::Arc;

pub use bootstrap::BootstrapError;
pub(crate) use bootstrap::bootstrap;
pub(crate) use global_ctx::{GlobalCtx, RegionMeta, StoreMeta};
use router::Router;

use crate::command::{CommandMeta, RangeCommand, RangeOutcome, TxnCommand, TxnOutcome};
use crate::peer::Peer;
use crate::raft::{RaftStartError, SharedStorage, create_raft};

pub(crate) struct NodeStorage {
    /// 节点级共享存储；Region 日志存储均从该句柄创建。
    storage: SharedStorage,
    ctx: Arc<GlobalCtx>,
    router: Arc<Router>,
}

impl NodeStorage {
    /// 空节点：不创建 Raft/Peer、不登记 Region；调用方依次创建 Peer、
    /// 独立启动、登记，构造节点不执行这些步骤。
    pub(crate) fn new(ctx: Arc<GlobalCtx>, storage: SharedStorage) -> Self {
        let router = Arc::new(Router::new(Arc::clone(&ctx)));
        Self {
            storage,
            ctx,
            router,
        }
    }

    /// 只构造已描述 Region 的 RaftGroup 与 Peer，不初始化单 voter、
    /// 不等待就绪、不登记进 Router；调用方须独立调用 Peer::start。
    /// 未描述的 Region ID 违反装配前提，直接 fail-fast；Raft 创建失败
    /// 返回带来源的错误，已创建资源随句柄释放。
    pub(crate) async fn create_peer(&self, region_id: u64) -> Result<Peer, RaftStartError> {
        assert!(
            self.ctx.store_meta.regions().contains_key(&region_id),
            "region {region_id} is not described in shared store meta"
        );

        let store_id = self.ctx.store_meta.store_id;
        let raft_group = create_raft(store_id, region_id, &self.storage).await?;
        Ok(Peer::new(region_id, Arc::clone(&self.ctx), raft_group))
    }

    /// 只登记已创建的句柄；同 Region 重复登记直接 fail-fast，不覆盖旧实例。
    /// 借用不转移所有权，调用方仍持原句柄。
    pub(crate) fn add_peer(&self, peer: &Peer) {
        self.router.register(peer.clone())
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

    /// 同 crate 测试共享的完整配置：唯一临时目录、非零身份与默认
    /// 等待期限/容量。
    pub(crate) fn configs() -> Config {
        Config::new(
            SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0),
            unique_dir("data"),
            unique_dir("snap"),
            1,
            1,
        )
    }

    /// 独立真实 RaftGroup；由调用方通过 Peer::start 初始化并等待就绪。
    pub(crate) async fn raft_group() -> crate::raft::RaftGroup {
        let storage = crate::raft::SharedStorage::open(&unique_dir("raft")).unwrap();
        super::create_raft(1, 1, &storage).await.unwrap()
    }
}

#[cfg(test)]
#[path = "../tests/unit/node.rs"]
mod tests;
