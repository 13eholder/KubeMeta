use std::fs;
use std::net::SocketAddr;
use std::path::PathBuf;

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
    pub(crate) node: NodeConfig,
    pub(crate) storage: StorageConfig,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct NetworkConfig {
    pub(crate) listen_address: SocketAddr,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct NodeConfig {
    pub(crate) cluster_id: u64,
    pub(crate) member_id: u64,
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

    /// 供库调用方和集成测试构造与配置文件同形的可信配置；等待期限与容量按默认值。
    pub fn new(
        listen_address: SocketAddr,
        data_dir: PathBuf,
        snap_dir: PathBuf,
        cluster_id: u64,
        member_id: u64,
    ) -> Self {
        Self {
            network: NetworkConfig { listen_address },
            node: NodeConfig {
                cluster_id,
                member_id,
                command_timeout_ms: default_command_timeout_ms(),
                admission_permits: default_admission_permits(),
            },
            storage: StorageConfig { data_dir, snap_dir },
        }
    }

    /// 解析 TOML 内容；语法与 schema 错误按原生解析错误返回。
    fn from_toml(contents: &str) -> Result<Self, toml::de::Error> {
        toml::from_str(contents)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_config_unknown_fields() {
        let valid = r#"
            [network]
            listen_address = "127.0.0.1:2379"
            [node]
            cluster_id = 1
            member_id = 1
            [storage]
            data_dir = "/tmp/kube-meta/data"
            snap_dir = "/tmp/kube-meta/snapshots"
        "#;
        Config::from_toml(valid).unwrap();

        let unknown_table = format!("{valid}\n[extra]\nvalue = 1\n");
        assert!(Config::from_toml(&unknown_table).is_err());

        for table in ["network", "node", "storage"] {
            let unknown = valid.replacen(
                &format!("[{table}]"),
                &format!("[{table}]\nunknown = true"),
                1,
            );
            assert!(Config::from_toml(&unknown).is_err());
        }
    }

    #[test]
    fn test_node_absent_fields_default() {
        let contents = r#"
            [network]
            listen_address = "127.0.0.1:2379"
            [node]
            cluster_id = 1
            member_id = 1
            [storage]
            data_dir = "/tmp/kube-meta/data"
            snap_dir = "/tmp/kube-meta/snapshots"
        "#;
        let config = Config::from_toml(contents).unwrap();
        assert_eq!(config.node.command_timeout_ms, 3000);
        assert_eq!(config.node.admission_permits, 128);
    }
}
