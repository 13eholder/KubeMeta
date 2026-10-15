use std::fs;
use std::net::SocketAddr;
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
}

/// 配置由部署方保证正确；本类型只定义分层 TOML schema。
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    pub(crate) network: NetworkConfig,
    pub(crate) scheduler: SchedulerConfig,
    pub(crate) node: NodeConfig,
    pub(crate) storage: StorageConfig,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct NetworkConfig {
    pub(crate) client_listen_address: SocketAddr,
    pub(crate) client_url: String,
    pub(crate) peer_url: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct SchedulerConfig {
    pub(crate) endpoint: String,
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
    pub(crate) admission_permits: usize,
}

fn default_command_timeout_ms() -> u64 {
    3000
}

fn default_admission_permits() -> usize {
    128
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct StorageConfig {
    pub(crate) data_dir: PathBuf,
    pub(crate) snap_dir: PathBuf,
}

impl Config {
    /// 读取固定 TOML 文件。字段值及启动前 data_dir 状态由部署方保证。
    pub fn load() -> Result<Self, ConfigLoadError> {
        let contents = fs::read_to_string(CONFIG_FILE)?;
        Ok(Self::from_toml(&contents)?)
    }

    /// 构造与配置文件同形的可信配置；等待期限与容量按默认值。
    /// 监听地址与通告 URL 由调用方独立提供并原样保存，不互相推导。
    pub fn new(
        client_listen_address: SocketAddr,
        client_url: String,
        peer_url: String,
        scheduler_endpoint: String,
        data_dir: PathBuf,
        snap_dir: PathBuf,
    ) -> Self {
        Self {
            network: NetworkConfig {
                client_listen_address,
                client_url,
                peer_url,
            },
            scheduler: SchedulerConfig {
                endpoint: scheduler_endpoint,
                store_heartbeat_interval_ms: default_store_heartbeat_interval_ms(),
                region_heartbeat_interval_ms: default_region_heartbeat_interval_ms(),
            },
            node: NodeConfig {
                command_timeout_ms: default_command_timeout_ms(),
                admission_permits: default_admission_permits(),
            },
            storage: StorageConfig { data_dir, snap_dir },
        }
    }

    pub fn with_heartbeat_intervals(mut self, store: Duration, region: Duration) -> Self {
        self.scheduler.store_heartbeat_interval_ms = store.as_millis() as u64;
        self.scheduler.region_heartbeat_interval_ms = region.as_millis() as u64;
        self
    }

    /// 解析 TOML 内容；语法与 schema 错误按原生解析错误返回。
    fn from_toml(contents: &str) -> Result<Self, toml::de::Error> {
        toml::from_str(contents)
    }
}

#[cfg(test)]
#[path = "../tests/unit/config.rs"]
mod tests;
