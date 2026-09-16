use std::collections::BTreeSet;
use std::io;
use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;

use crate::command::{CommandMeta, RangeCommand, RangeOutcome, TxnCommand, TxnOutcome};
use crate::peer::Served;
use crate::raft::NetworkFactory;
use crate::raft::Raft;
use crate::raft::RaftLogStore;
use crate::raft::SharedStorage;
use crate::raft::StateMachine;
use crate::raft::ViewReader;
use crate::router::{PROPOSAL_MAILBOX_CAPACITY, PeerMessage, Router};
use crate::server::ConfigError;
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
    /// 节点级共享存储；未来 Region 从同一句柄创建日志存储（ADR-027 §1）。
    #[allow(dead_code)]
    storage: SharedStorage,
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
                return Err(ServerError::invalid_argument(ConfigError::ZeroIdentity {
                    field,
                }));
            }
        }
        if self.region_id == u64::MAX {
            return Err(ServerError::invalid_argument(ConfigError::MaxRegion));
        }
        let data = self.normalized(&self.data_dir)?;
        let snap = self.normalized(&self.snap_dir)?;
        // 拒绝相等与双向祖先关系；`..`、相对路径与已有符号链接已在
        // canonical 形态下归一（ADR-027 §5）。
        if data == snap || data.starts_with(&snap) || snap.starts_with(&data) {
            return Err(ServerError::invalid_argument(
                ConfigError::OverlappingPaths {
                    data: self.data_dir.clone(),
                    snap: self.snap_dir.clone(),
                },
            ));
        }
        validate_fresh_dir(&self.data_dir)?;
        validate_fresh_dir(&self.snap_dir)
    }

    /// 路径正规化失败属本机 IO（不可读、悬空符号链接等），不伪装为配置类别。
    fn normalized(&self, path: &Path) -> Result<PathBuf, ServerError> {
        normalize_absolute(path).map_err(|error| {
            ServerError::Io(
                anyhow::Error::new(error)
                    .context(format!("normalize storage path {}", path.display())),
            )
        })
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
        let storage = SharedStorage::open(&config.data_dir).map_err(|error| {
            ServerError::Internal(
                anyhow::Error::new(error)
                    .context(format!("open storage {}", config.data_dir.display())),
            )
        })?;
        let log_store = storage.log_store(config.region_id);

        let (raft, view_reader) = build_raft(config.member_id, log_store)
            .await
            .map_err(|error| consumed_fresh_directory(&config.data_dir, error))?;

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
        Ok(Self {
            storage,
            ctx,
            router,
        })
    }

    /// 请求面只返回 PeerError（ADR-027 §2/§4）；生命周期错误归 ServerError。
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
    .map_err(|error| {
        ServerError::Internal(anyhow::Error::new(error).context("validate raft configuration"))
    })?;
    let raft = Raft::new(
        member_id,
        Arc::new(config),
        NetworkFactory,
        log_store,
        state_machine,
    )
    .await
    .map_err(|error| {
        ServerError::Internal(anyhow::Error::new(error).context("create raft node"))
    })?;
    raft.initialize(BTreeSet::from([member_id]))
        .await
        .map_err(|error| {
            ServerError::Internal(anyhow::Error::new(error).context("initialize raft"))
        })?;
    Ok((raft, view_reader))
}
/// 目录 fresh 只读校验：不存在或为空即通过，不创建目录。
fn validate_fresh_dir(path: &Path) -> Result<(), ServerError> {
    match std::fs::read_dir(path) {
        Ok(mut entries) => {
            if entries.next().is_some() {
                return Err(ServerError::invalid_argument(
                    ConfigError::NotFreshDirectory {
                        path: path.to_path_buf(),
                    },
                ));
            }
        }
        Err(error) if error.kind() == io::ErrorKind::NotFound => {}
        Err(error) => {
            return Err(ServerError::Io(
                anyhow::Error::new(error)
                    .context(format!("inspect fresh directory {}", path.display())),
            ));
        }
    }
    Ok(())
}

/// 在监听地址已预留后创建 fresh 目录，并再次校验以关闭校验与创建之间的竞态窗口。
fn prepare_fresh_dir(path: &Path) -> Result<(), ServerError> {
    validate_fresh_dir(path)?;
    std::fs::create_dir_all(path).map_err(|error| {
        ServerError::Io(
            anyhow::Error::new(error).context(format!("create fresh directory {}", path.display())),
        )
    })
}

/// 相对路径基于进程 cwd 解析；词法消化 `.`/`..` 后，对最长存在前缀
/// canonicalize（解析符号链接），再追加尚不存在部分（ADR-027 §5）。
/// 本函数只读，不创建目录。
fn normalize_absolute(path: &Path) -> io::Result<PathBuf> {
    let base = if path.is_absolute() {
        path.to_path_buf()
    } else {
        std::env::current_dir()?.join(path)
    };
    let mut stack: Vec<std::ffi::OsString> = Vec::new();
    for component in base.components() {
        match component {
            std::path::Component::Normal(part) => stack.push(part.to_owned()),
            std::path::Component::ParentDir => {
                // 绝对路径已含根，`..` 只能消化已有 Normal 组件。
                stack.pop();
            }
            _ => {}
        }
    }
    let mut existing = PathBuf::from(std::path::Component::RootDir.as_os_str());
    let mut index = 0;
    while index < stack.len() {
        let candidate = existing.join(&stack[index]);
        match candidate.symlink_metadata() {
            Ok(_) => {
                existing = candidate;
                index += 1;
            }
            Err(error) if error.kind() == io::ErrorKind::NotFound => break,
            Err(error) => return Err(error),
        }
    }
    let mut normalized = existing.canonicalize()?;
    for component in &stack[index..] {
        normalized.push(component);
    }
    Ok(normalized)
}

/// StorageOpened 之后失败（Raft 初始化等）：fresh 目录已被 bootstrap 消耗，
/// 保留现场且不自动删除；在原始错误链上追加 consumed 诊断（ADR-027 §5）。
fn consumed_fresh_directory(path: &Path, error: ServerError) -> ServerError {
    let note = format!("fresh directory consumed: {}", path.display());
    match error {
        ServerError::Internal(chain) => ServerError::Internal(chain.context(note)),
        other => other,
    }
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
        let storage = crate::raft::SharedStorage::open(&unique_dir("raft")).unwrap();
        let log_store = storage.log_store(1);
        super::build_raft(1, log_store).await.unwrap()
    }
}

/// 配置路径与 bootstrap 诊断的行为回归（ADR-027 §5）。
#[cfg(test)]
mod tests {
    use super::test_support::unique_dir;
    use super::*;

    fn storage_with(data_dir: PathBuf, snap_dir: PathBuf) -> StorageConfig {
        StorageConfig {
            data_dir,
            snap_dir,
            cluster_id: 1,
            member_id: 1,
            region_id: 1,
        }
    }

    fn assert_overlap(config: StorageConfig) {
        match config.validate() {
            Err(ServerError::InvalidArgument(ConfigError::OverlappingPaths { .. })) => {}
            other => panic!("expect OverlappingPaths, got {other:?}"),
        }
    }

    #[test]
    fn test_validate_rejects_all_overlap_shapes() {
        let base = unique_dir("overlap");
        // 相同目录；`..` 等价形式与字面形式必须同样拒绝。
        assert_overlap(storage_with(base.join("d"), base.join("d")));
        assert_overlap(storage_with(base.join("d"), base.join("d/sub/..")));
        // 双向嵌套。
        assert_overlap(storage_with(base.join("d"), base.join("d/s")));
        assert_overlap(storage_with(base.join("d/s"), base.join("d")));
        // 校验阶段不创建任何目录。
        assert!(!base.join("d").exists());
    }

    #[test]
    fn test_validate_accepts_independent_directories() {
        let base = unique_dir("independent");
        storage_with(base.join("data"), base.join("snap"))
            .validate()
            .unwrap();
        assert!(!base.join("data").exists());
    }

    #[cfg(unix)]
    #[test]
    fn test_validate_rejects_symlink_overlap() {
        let base = unique_dir("symlink");
        std::fs::create_dir_all(base.join("real")).unwrap();
        std::os::unix::fs::symlink(base.join("real"), base.join("link")).unwrap();
        // 已有符号链接按解析后的目标判断：link 与 real 指向同一目录。
        assert_overlap(storage_with(base.join("real"), base.join("link")));
    }

    #[test]
    fn test_normalize_lexical_dots_and_missing_tail() {
        let base = unique_dir("normalize");
        std::fs::create_dir_all(&base).unwrap();
        let normalized = normalize_absolute(&base.join("d/x/../y")).unwrap();
        assert_eq!(normalized, base.canonicalize().unwrap().join("d/y"));
        // 只读：不存在的尾部分量不被创建。
        assert!(!base.join("d").exists());
    }

    #[cfg(unix)]
    #[test]
    fn test_normalize_resolves_existing_symlink() {
        let base = unique_dir("normalize-link");
        std::fs::create_dir_all(base.join("real")).unwrap();
        std::os::unix::fs::symlink(base.join("real"), base.join("link")).unwrap();
        assert_eq!(
            normalize_absolute(&base.join("link/sub")).unwrap(),
            base.join("real").canonicalize().unwrap().join("sub")
        );
    }

    /// StorageOpened 后失败必须携带 consumed 诊断并保留类别与原始链。
    #[test]
    fn test_consumed_diagnosis_annotates_and_preserves_chain() {
        let dir = unique_dir("consumed");
        let source = std::io::Error::other("raft stopped");
        let error = consumed_fresh_directory(
            &dir,
            ServerError::Internal(anyhow::Error::new(source).context("initialize raft")),
        );
        let ServerError::Internal(chain) = error else {
            panic!("error category must be preserved");
        };
        let message = format!("{chain:#}");
        assert!(message.contains("fresh directory consumed"));
        assert!(message.contains(&dir.display().to_string()));
        assert!(message.contains("initialize raft"));
        assert!(chain.downcast_ref::<std::io::Error>().is_some());
    }
}
