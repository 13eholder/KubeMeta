//! NodeStorage：节点级存储入口。
//!
//! 持节点共享上下文与 Router；Region 身份由节点计数器在装配期分配。

use std::collections::BTreeSet;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use anyhow::Context;
use tokio::sync::Semaphore;

use crate::command::{CommandMeta, RangeCommand, RangeOutcome, TxnCommand, TxnOutcome};
use crate::config::{NodeConfig, StorageConfig};
use crate::peer::Peer;

use crate::raft::{NetworkFactory, Raft, RaftLogStore, SharedStorage, StateMachine, ViewReader};
use crate::router::{Router, RouterConfig};

/// 节点级共享上下文；身份消费经 [`StoreIdentity`]，后续共享设施仍经此注入。
pub(crate) struct GlobalCtx {
    pub(crate) cluster_id: u64,
    pub(crate) member_id: u64,
}

/// 节点身份三元的分配记录：region 为本节点唯一业务 Region。
pub(crate) struct StoreIdentity {
    pub(crate) cluster_id: u64,
    pub(crate) member_id: u64,
    pub(crate) region_id: u64,
}

pub(crate) struct NodeStorage {
    /// 节点级共享存储；近期多 Region 从同一句柄创建日志存储。
    #[allow(dead_code)]
    storage: SharedStorage,
    ctx: Arc<GlobalCtx>,
    region_id: u64,
    /// Region 计数器：装配期局部使用后移入；后续分配入口（多 Region 轮）。
    #[allow(dead_code)]
    next_region_id: AtomicU64,
    router: Arc<Router>,
}

impl NodeStorage {
    /// 消费由唯一维护者保证正确的配置，直接创建目录并装配真实 Raft。
    pub(crate) async fn new(
        node_config: NodeConfig,
        storage_config: StorageConfig,
    ) -> anyhow::Result<Self> {
        std::fs::create_dir_all(&storage_config.data_dir).with_context(|| {
            format!(
                "create storage.data_dir {}",
                storage_config.data_dir.display()
            )
        })?;
        std::fs::create_dir_all(&storage_config.snap_dir).with_context(|| {
            format!(
                "create storage.snap_dir {}",
                storage_config.snap_dir.display()
            )
        })?;
        let storage = SharedStorage::open(&storage_config.data_dir)
            .with_context(|| format!("open storage {}", storage_config.data_dir.display()))?;
        // region_id 在任何依赖它的构造之前分配，同一号贯穿
        // log_store/Raft/Peer/identity。
        let next_region_id = AtomicU64::new(1);
        let region_id = next_region_id.fetch_add(1, Ordering::Relaxed);
        let log_store = storage.log_store(region_id);
        let (raft, view_reader) = build_raft(node_config.member_id, log_store).await?;
        let ctx = Arc::new(GlobalCtx {
            cluster_id: node_config.cluster_id,
            member_id: node_config.member_id,
        });
        let peer = Peer::new(
            region_id,
            Arc::clone(&ctx),
            raft,
            view_reader,
            Arc::new(Semaphore::new(node_config.admission_permits)),
        );
        let router = Arc::new(Router::new(RouterConfig {
            command_timeout: Duration::from_millis(node_config.command_timeout_ms),
        }));
        router.register(region_id, peer);
        Ok(Self {
            storage,
            ctx,
            region_id,
            next_region_id,
            router,
        })
    }

    pub(crate) fn identity(&self) -> StoreIdentity {
        StoreIdentity {
            cluster_id: self.ctx.cluster_id,
            member_id: self.ctx.member_id,
            region_id: self.region_id,
        }
    }

    /// 后续 Region 分配入口；本阶段单 Region，无调用方。
    #[allow(dead_code)]
    fn alloc_region_id(&self) -> u64 {
        self.next_region_id.fetch_add(1, Ordering::Relaxed)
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

/// 构造真实 Raft 实例：`Raft::new` 消耗 log_store 与状态机所有权；
/// fresh-start 下无条件 initialize 单成员，pristine 目录由外部启动保证。
async fn build_raft(member_id: u64, log_store: RaftLogStore) -> anyhow::Result<(Raft, ViewReader)> {
    let (state_machine, view_reader) = StateMachine::new();
    // 快照构建未实现（Snapshot 轮）：关闭阈值触发，防止写满默认 5000 条后
    // 调用未实现的 get_snapshot_builder 带崩 Raft；Snapshot 轮恢复 LogsSinceLast。
    let config = openraft::Config {
        snapshot_policy: openraft::SnapshotPolicy::Never,
        ..openraft::Config::default()
    }
    .validate()
    .context("validate raft configuration")?;
    let raft = Raft::new(
        member_id,
        Arc::new(config),
        NetworkFactory,
        log_store,
        state_machine,
    )
    .await
    .context("create raft node")?;
    raft.initialize(BTreeSet::from([member_id]))
        .await
        .context("initialize raft")?;
    Ok((raft, view_reader))
}

#[cfg(test)]
pub(crate) mod test_support {
    use std::path::PathBuf;
    use std::sync::atomic::{AtomicU32, Ordering};

    use crate::config::{NodeConfig, StorageConfig};

    static DIR_COUNTER: AtomicU32 = AtomicU32::new(0);

    /// 每次调用返回唯一的临时目录路径；目录由 NodeStorage::new 创建。
    pub(crate) fn unique_dir(tag: &str) -> PathBuf {
        let id = DIR_COUNTER.fetch_add(1, Ordering::SeqCst);
        std::env::temp_dir().join(format!("kubemeta-unit-{}-{id}-{tag}", std::process::id()))
    }

    pub(crate) fn configs() -> (NodeConfig, StorageConfig) {
        (
            NodeConfig {
                cluster_id: 1,
                member_id: 1,
                command_timeout_ms: 3000,
                admission_permits: 128,
            },
            StorageConfig {
                data_dir: unique_dir("data"),
                snap_dir: unique_dir("snap"),
            },
        )
    }

    /// 构造独立于 NodeStorage 的真实 Raft（临时目录）：
    /// Peer 级单测在 Router 解析无法触达 RegionMismatch 时使用。
    pub(crate) async fn raft_and_reader() -> (crate::raft::Raft, crate::raft::ViewReader) {
        let storage = crate::raft::SharedStorage::open(&unique_dir("raft")).unwrap();
        let log_store = storage.log_store(1);
        super::build_raft(1, log_store).await.unwrap()
    }
}
