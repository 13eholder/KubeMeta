use std::net::SocketAddrV4;
use std::num::NonZeroUsize;
use std::path::PathBuf;
use std::time::Duration;

use serde::Deserialize;

/// 配置固定取自进程工作目录；不提供命令行或环境变量覆盖。
pub const CONFIG_FILE: &str = "server/config/config.toml";

/// 配置加载失败：文件读取 I/O 与 TOML 解析按底层类型透明区分，
/// `source()` 返回所持有的原始错误。
#[derive(Debug, thiserror::Error)]
pub enum ConfigLoadError {
    #[error("read config file failed")]
    Io(#[from] std::io::Error),
    #[error("parse config file failed")]
    Toml(#[from] toml::de::Error),
    #[error("invalid config {field}: {reason}")]
    Invalid {
        field: &'static str,
        reason: &'static str,
    },
}

/// 配置由部署方保证正确；本类型只定义分层 TOML schema。
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    pub(crate) network: NetworkConfig,
    pub(crate) scheduler: SchedulerConfig,
    pub(crate) node: NodeConfig,
    #[serde(default)]
    pub(crate) cluster: ClusterConfig,
    #[serde(default)]
    pub(crate) raft: RaftConfig,
    pub(crate) storage: StorageConfig,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct NetworkConfig {
    pub(crate) client_address: SocketAddrV4,
    pub(crate) peer_address: SocketAddrV4,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct SchedulerConfig {
    pub(crate) endpoint: SocketAddrV4,
    #[serde(default = "default_store_heartbeat_interval_ms")]
    pub(crate) store_heartbeat_interval_ms: u64,
    #[serde(default = "default_region_heartbeat_interval_ms")]
    pub(crate) region_heartbeat_interval_ms: u64,
}

fn default_store_heartbeat_interval_ms() -> u64 {
    10_000
}

fn default_region_heartbeat_interval_ms() -> u64 {
    60_000
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct NodeConfig {
    /// 命令等待期限（毫秒）：permit 等待、admission、回执等待三段共享。
    #[serde(default = "default_command_timeout_ms")]
    pub(crate) command_timeout_ms: u64,
    /// per-Region admission permit 容量。
    #[serde(default = "default_admission_permits")]
    pub(crate) admission_permits: NonZeroUsize,
}

fn default_command_timeout_ms() -> u64 {
    3000
}

fn default_admission_permits() -> NonZeroUsize {
    NonZeroUsize::new(128).expect("default admission permits must be nonzero")
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct StorageConfig {
    pub(crate) data_dir: PathBuf,
    pub(crate) snap_dir: PathBuf,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct ClusterConfig {
    #[serde(
        default = "default_replicas",
        deserialize_with = "deserialize_replicas"
    )]
    pub(crate) replicas: u32,
    #[serde(default = "default_bootstrap")]
    pub(crate) bootstrap: bool,
}

impl Default for ClusterConfig {
    fn default() -> Self {
        Self {
            replicas: default_replicas(),
            bootstrap: default_bootstrap(),
        }
    }
}

fn default_replicas() -> u32 {
    1
}

fn default_bootstrap() -> bool {
    true
}

fn deserialize_replicas<'de, D>(deserializer: D) -> Result<u32, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let replicas = u32::deserialize(deserializer)?;
    if replicas == 0 {
        return Err(serde::de::Error::custom(
            "cluster replicas must be at least 1",
        ));
    }
    Ok(replicas)
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct RaftConfig {
    #[serde(default = "default_snapshot_logs")]
    pub(crate) snapshot_logs: u64,
    #[serde(default = "default_snapshot_chunk_bytes")]
    pub(crate) snapshot_chunk_bytes: usize,
    #[serde(default = "default_max_payload_entries")]
    pub(crate) max_payload_entries: usize,
    #[serde(default = "default_install_snapshot_timeout_ms")]
    pub(crate) install_snapshot_timeout_ms: u64,
    #[serde(default = "default_region_start_timeout_ms")]
    pub(crate) region_start_timeout_ms: u64,
}

impl Default for RaftConfig {
    fn default() -> Self {
        Self {
            snapshot_logs: default_snapshot_logs(),
            snapshot_chunk_bytes: default_snapshot_chunk_bytes(),
            max_payload_entries: default_max_payload_entries(),
            install_snapshot_timeout_ms: default_install_snapshot_timeout_ms(),
            region_start_timeout_ms: default_region_start_timeout_ms(),
        }
    }
}

fn default_snapshot_logs() -> u64 {
    1000
}

fn default_snapshot_chunk_bytes() -> usize {
    1024 * 1024
}

fn default_max_payload_entries() -> usize {
    64
}

fn default_install_snapshot_timeout_ms() -> u64 {
    30_000
}

fn default_region_start_timeout_ms() -> u64 {
    60_000
}

impl Config {
    /// 读取固定 TOML 文件。字段值及启动前 data_dir 状态由部署方保证。
    pub fn load() -> Result<Self, ConfigLoadError> {
        let contents = fs_err::read_to_string(CONFIG_FILE)?;
        let config = Self::from_toml(&contents)?;
        config.validate()?;
        Ok(config)
    }

    /// 构造与配置文件同形的可信配置；等待期限与容量按默认值。
    /// 监听地址与通告 URL 由调用方独立提供并原样保存，不互相推导。
    pub fn new(
        client_address: SocketAddrV4,
        peer_address: SocketAddrV4,
        scheduler_endpoint: SocketAddrV4,
        data_dir: PathBuf,
        snap_dir: PathBuf,
    ) -> Self {
        Self::from_parts(
            NetworkConfig {
                client_address,
                peer_address,
            },
            ClusterConfig::default(),
            scheduler_endpoint,
            data_dir,
            snap_dir,
        )
    }

    #[cfg(test)]
    pub(crate) fn new_cluster(
        network: NetworkConfig,
        scheduler_endpoint: SocketAddrV4,
        cluster: ClusterConfig,
        data_dir: PathBuf,
        snap_dir: PathBuf,
    ) -> Self {
        assert!(cluster.replicas >= 1, "cluster replicas must be at least 1");
        Self::from_parts(network, cluster, scheduler_endpoint, data_dir, snap_dir)
    }

    fn from_parts(
        network: NetworkConfig,
        cluster: ClusterConfig,
        scheduler_endpoint: SocketAddrV4,
        data_dir: PathBuf,
        snap_dir: PathBuf,
    ) -> Self {
        Self {
            network,
            scheduler: SchedulerConfig {
                endpoint: scheduler_endpoint,
                store_heartbeat_interval_ms: default_store_heartbeat_interval_ms(),
                region_heartbeat_interval_ms: default_region_heartbeat_interval_ms(),
            },
            node: NodeConfig {
                command_timeout_ms: default_command_timeout_ms(),
                admission_permits: default_admission_permits(),
            },
            cluster,
            raft: RaftConfig::default(),
            storage: StorageConfig { data_dir, snap_dir },
        }
    }

    pub fn with_heartbeat_intervals(
        mut self,
        store: Duration,
        region: Duration,
    ) -> Result<Self, ConfigLoadError> {
        self.scheduler.store_heartbeat_interval_ms =
            heartbeat_millis(store, "scheduler.store_heartbeat_interval_ms")?;
        self.scheduler.region_heartbeat_interval_ms =
            heartbeat_millis(region, "scheduler.region_heartbeat_interval_ms")?;
        Ok(self)
    }

    /// 解析 TOML 内容；语法与 schema 错误按原生解析错误返回。
    fn from_toml(contents: &str) -> Result<Self, toml::de::Error> {
        toml::from_str(contents)
    }

    fn validate(&self) -> Result<(), ConfigLoadError> {
        for (field, value) in [
            (
                "scheduler.store_heartbeat_interval_ms",
                self.scheduler.store_heartbeat_interval_ms,
            ),
            (
                "scheduler.region_heartbeat_interval_ms",
                self.scheduler.region_heartbeat_interval_ms,
            ),
            ("node.command_timeout_ms", self.node.command_timeout_ms),
            (
                "raft.snapshot_chunk_bytes",
                self.raft.snapshot_chunk_bytes as u64,
            ),
            (
                "raft.max_payload_entries",
                self.raft.max_payload_entries as u64,
            ),
            (
                "raft.install_snapshot_timeout_ms",
                self.raft.install_snapshot_timeout_ms,
            ),
            (
                "raft.region_start_timeout_ms",
                self.raft.region_start_timeout_ms,
            ),
        ] {
            if value == 0 {
                return Err(ConfigLoadError::Invalid {
                    field,
                    reason: "value must be positive",
                });
            }
        }
        Ok(())
    }
}

fn heartbeat_millis(value: Duration, field: &'static str) -> Result<u64, ConfigLoadError> {
    let millis = value.as_millis();
    if millis == 0 || millis > u128::from(u64::MAX) {
        return Err(ConfigLoadError::Invalid {
            field,
            reason: "duration must be between 1ms and u64::MAX ms",
        });
    }
    Ok(millis as u64)
}

#[cfg(test)]
#[path = "../tests/unit/config.rs"]
mod tests;
