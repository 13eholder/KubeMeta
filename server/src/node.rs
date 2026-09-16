use std::collections::BTreeSet;
use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;

use crate::command::{CommandMeta, RangeCommand, RangeOutcome, TxnCommand, TxnOutcome};
use crate::peer::Served;
use crate::raft::NetworkFactory;
use crate::raft::Raft;
use crate::raft::RaftLogStore;
use crate::raft::RocksDb;
use crate::raft::StateMachine;
use crate::raft::ViewReader;
use crate::router::{PROPOSAL_MAILBOX_CAPACITY, PeerMessage, Router};
use crate::server::ServerError;
use tokio::sync::mpsc;

/// 节点级存储配置；身份字段必填非零，目录为 fresh-start 语义（ADR-025）。
pub(crate) struct StorageConfig {
    pub(crate) data_dir: PathBuf,
    pub(crate) snap_dir: PathBuf,
    pub(crate) cluster_id: u64,
    pub(crate) member_id: u64,
    pub(crate) region_id: u64,
}

impl From<&crate::server::ServerConfig> for StorageConfig {
    fn from(config: &crate::server::ServerConfig) -> Self {
        Self {
            data_dir: config.data_dir.clone(),
            snap_dir: config.snap_dir.clone(),
            cluster_id: config.cluster_id,
            member_id: config.member_id,
            region_id: config.region_id,
        }
    }
}

/// 节点级共享上下文；NodeStorage 持有权威节点身份，Peer 只共享不可变身份与窄句柄。
pub(crate) struct GlobalCtx {
    pub(crate) cluster_id: u64,
    pub(crate) member_id: u64,
    /// 首个消费者随多节点 raft 网络轮次落地。
    #[allow(dead_code)]
    pub(crate) router_sender: mpsc::Sender<PeerMessage>,
}

/// NodeStorage 是节点级存储入口，持有节点共享上下文；
/// Router 承载 Peer actor 的生命周期（ADR-014）。
pub(crate) struct NodeStorage {
    /// 节点级共享数据的权威所有者；Peer 仅持共享引用。
    #[allow(dead_code)]
    ctx: Arc<GlobalCtx>,
    router: Arc<Router>,
}

impl StorageConfig {
    /// 只读校验；Server 在预留监听地址前调用，不能创建目录或写入存储。
    pub(crate) fn validate(&self) -> Result<(), ServerError> {
        for (field, value) in [
            ("cluster_id", self.cluster_id),
            ("member_id", self.member_id),
            ("region_id", self.region_id),
        ] {
            if value == 0 {
                return Err(ServerError::invalid_argument(format!(
                    "identity must be non-zero: {field}"
                )));
            }
        }
        if self.region_id == u64::MAX {
            return Err(ServerError::invalid_argument(
                "region_id must be less than u64::MAX",
            ));
        }
        validate_fresh_dir(&self.data_dir)?;
        validate_fresh_dir(&self.snap_dir)
    }
}

impl NodeStorage {
    /// 打开存储并装配真实 Raft（ADR-026 §5）；须在 tokio runtime 内调用。
    ///
    /// 身份非零校验、目录 fresh 检查、RocksDB 打开、`Raft::new` 与单成员
    /// `initialize` 都在这里完成，库调用者与 bin 启动走同一校验路径。
    pub(crate) async fn new(config: StorageConfig) -> Result<Self, ServerError> {
        config.validate()?;
        prepare_fresh_dir(&config.data_dir)?;
        prepare_fresh_dir(&config.snap_dir)?;
        let db = RocksDb::open(&config.data_dir).map_err(|error| {
            ServerError::io(
                format!("open storage {}", config.data_dir.display()),
                std::io::Error::other(error),
            )
        })?;
        let log_store = RaftLogStore::new(config.region_id, Arc::new(db));

        let (raft, view_reader) = build_raft(config.member_id, log_store).await?;

        let (router_sender, outbound_rx) = mpsc::channel(PROPOSAL_MAILBOX_CAPACITY);
        let ctx = Arc::new(GlobalCtx {
            cluster_id: config.cluster_id,
            member_id: config.member_id,
            router_sender,
        });
        let router = Arc::new(Router::new(
            outbound_rx,
            crate::peer::PeerParams {
                region_id: config.region_id,
                ctx: Arc::clone(&ctx),
                raft,
                view_reader,
            },
        ));
        Ok(Self { ctx, router })
    }

    pub(crate) async fn txn(
        &self,
        meta: CommandMeta,
        command: TxnCommand,
    ) -> Result<Served<TxnOutcome>, ServerError> {
        self.router
            .txn(meta, command)
            .await
            .map_err(ServerError::Peer)
    }

    pub(crate) async fn range(
        &self,
        meta: CommandMeta,
        command: RangeCommand,
    ) -> Result<Served<RangeOutcome>, ServerError> {
        self.router
            .range(meta, command)
            .await
            .map_err(ServerError::Peer)
    }
}

/// 构造真实 Raft 实例：`Raft::new` 消耗 log_store 与状态机所有权，
/// fresh-start 下无条件 initialize 单成员（目录必为 pristine，ADR-026 §5）。
async fn build_raft(
    member_id: u64,
    log_store: RaftLogStore,
) -> Result<(Raft, ViewReader), ServerError> {
    let (state_machine, view_reader) = StateMachine::new();
    // 快照构建未实现（Snapshot 轮）：关闭阈值触发，防止写满默认 5000 条后
    // 调用未实现的 get_snapshot_builder 带崩 Raft；Snapshot 轮恢复 LogsSinceLast。
    let config = openraft::Config {
        snapshot_policy: openraft::SnapshotPolicy::Never,
        ..openraft::Config::default()
    }
    .validate()
    .map_err(|error| ServerError::internal("validate raft configuration", error))?;
    let raft = Raft::new(
        member_id,
        Arc::new(config),
        NetworkFactory,
        log_store,
        state_machine,
    )
    .await
    .map_err(|fatal| ServerError::internal("create raft node", fatal))?;
    raft.initialize(BTreeSet::from([member_id]))
        .await
        .map_err(|error| ServerError::internal("initialize raft", error))?;
    Ok((raft, view_reader))
}

/// 目录 fresh 只读校验：不存在或为空即通过，不创建目录。
fn validate_fresh_dir(path: &Path) -> Result<(), ServerError> {
    match std::fs::read_dir(path) {
        Ok(mut entries) => {
            if entries.next().is_some() {
                return Err(ServerError::invalid_argument(format!(
                    "directory is not empty, fresh start requires an empty one: {}",
                    path.display()
                )));
            }
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(error) => {
            return Err(ServerError::io(
                format!("inspect fresh directory {}", path.display()),
                error,
            ));
        }
    }
    Ok(())
}

/// 在监听地址已预留后创建 fresh 目录，并再次校验以关闭校验与创建之间的竞态窗口。
fn prepare_fresh_dir(path: &Path) -> Result<(), ServerError> {
    validate_fresh_dir(path)?;
    std::fs::create_dir_all(path).map_err(|error| {
        ServerError::io(format!("create fresh directory {}", path.display()), error)
    })
}

#[cfg(test)]
pub(crate) mod test_support {
    use std::path::PathBuf;
    use std::sync::atomic::AtomicU32;
    use std::sync::atomic::Ordering;

    static DIR_COUNTER: AtomicU32 = AtomicU32::new(0);

    /// 每次调用返回唯一的临时目录路径；目录由 NodeStorage::new 检查并创建。
    pub(crate) fn unique_dir(tag: &str) -> PathBuf {
        let id = DIR_COUNTER.fetch_add(1, Ordering::SeqCst);
        std::env::temp_dir().join(format!("kubemeta-unit-{}-{id}-{tag}", std::process::id()))
    }

    /// 单测用存储配置：唯一目录 + 非零身份。
    pub(crate) fn storage_config() -> super::StorageConfig {
        super::StorageConfig {
            data_dir: unique_dir("data"),
            snap_dir: unique_dir("snap"),
            cluster_id: 1,
            member_id: 1,
            region_id: 1,
        }
    }

    /// 构造独立于 NodeStorage 的真实 Raft（临时目录）：
    /// Peer 级单测在 Router 解析无法触达 RegionMismatch 时使用。
    pub(crate) async fn raft_and_reader() -> (crate::raft::Raft, crate::raft::ViewReader) {
        let db = crate::raft::RocksDb::open(&unique_dir("raft")).unwrap();
        let log_store = crate::raft::RaftLogStore::new(1, std::sync::Arc::new(db));
        super::build_raft(1, log_store).await.unwrap()
    }
}
