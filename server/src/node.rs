use std::collections::BTreeSet;
use std::sync::Arc;

use anyhow::Context;
use tokio::sync::mpsc;

use crate::command::{CommandMeta, RangeCommand, RangeOutcome, TxnCommand, TxnOutcome};
use crate::config::{NodeConfig, StorageConfig};
use crate::peer::Served;
use crate::raft::NetworkFactory;
use crate::raft::Raft;
use crate::raft::RaftLogStore;
use crate::raft::SharedStorage;
use crate::raft::StateMachine;
use crate::raft::ViewReader;
use crate::router::{PROPOSAL_MAILBOX_CAPACITY, PeerMessage, Router};

/// 节点级共享上下文；NodeStorage 持有权威节点身份，Peer 只共享不可变身份与窄句柄。
pub(crate) struct GlobalCtx {
    pub(crate) cluster_id: u64,
    pub(crate) member_id: u64,
    /// 近期节点网络轮次将通过该发送端进入 Router dispatch。
    #[allow(dead_code)]
    pub(crate) router_sender: mpsc::Sender<PeerMessage>,
}

/// NodeStorage 是节点级存储入口，持有节点共享上下文；
/// Router 承载 Peer actor 的生命周期（ADR-014）。
pub(crate) struct NodeStorage {
    /// 节点级共享存储；近期多 Region 从同一句柄创建日志存储（ADR-028 §7）。
    #[allow(dead_code)]
    storage: SharedStorage,
    /// 节点级共享数据的权威所有者；近期网络与 dispatch 继续复用。
    #[allow(dead_code)]
    ctx: Arc<GlobalCtx>,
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
        let log_store = storage.log_store(node_config.region_id);
        let (raft, view_reader) = build_raft(node_config.member_id, log_store).await?;

        let (router_sender, outbound_rx) = mpsc::channel(PROPOSAL_MAILBOX_CAPACITY);
        let ctx = Arc::new(GlobalCtx {
            cluster_id: node_config.cluster_id,
            member_id: node_config.member_id,
            router_sender,
        });
        let router = Arc::new(Router::new(
            outbound_rx,
            crate::peer::PeerParams {
                region_id: node_config.region_id,
                ctx: Arc::clone(&ctx),
                raft,
                view_reader,
            },
        ));
        Ok(Self {
            storage,
            ctx,
            router,
        })
    }

    pub(crate) async fn txn(
        &self,
        meta: CommandMeta,
        command: TxnCommand,
    ) -> Result<Served<TxnOutcome>, crate::peer::PeerError> {
        self.router.txn(meta, command).await
    }

    pub(crate) async fn range(
        &self,
        meta: CommandMeta,
        command: RangeCommand,
    ) -> Result<Served<RangeOutcome>, crate::peer::PeerError> {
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
                region_id: 1,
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
