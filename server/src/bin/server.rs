use std::net::SocketAddr;
use std::{env, fs};

use anyhow::Context;
use serde::Deserialize;
use server::{Server, ServerConfig};
use tokio::signal;

/// ADR-015：配置固定取自进程工作目录下的 server/config/config.toml，不提供路径参数或环境变量覆盖。
const CONFIG_FILE: &str = "server/config/config.toml";

/// ADR-025：新增存储目录与身份字段；身份必填非零由 Server::bind 校验。
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct Config {
    listen_address: SocketAddr,
    data_dir: std::path::PathBuf,
    snap_dir: std::path::PathBuf,
    cluster_id: u64,
    member_id: u64,
    region_id: u64,
}

/// ADR-027 §5：anyhow Context 保留 io/toml 原始错误链，不再先格式化成 String。
fn load_config() -> anyhow::Result<Config> {
    let contents =
        fs::read_to_string(CONFIG_FILE).with_context(|| format!("read config {CONFIG_FILE}"))?;
    let config: Config =
        toml::from_str(&contents).with_context(|| format!("parse config {CONFIG_FILE}"))?;
    Ok(config)
}

#[tokio::main]
async fn main() {
    // 命令行配置已被固定路径配置文件替换，任意额外参数都必须显式失败而不是被忽略。
    if let Some(argument) = env::args_os().nth(1) {
        let message = format!("unexpected argument {argument:?}: use {}", CONFIG_FILE);
        panic!("{}", message);
    }

    let config = load_config().unwrap_or_else(|error| panic!("{error:#}"));
    let server = Server::bind(ServerConfig {
        listen_address: config.listen_address,
        data_dir: config.data_dir,
        snap_dir: config.snap_dir,
        cluster_id: config.cluster_id,
        member_id: config.member_id,
        region_id: config.region_id,
    })
    .await
    .unwrap_or_else(|error| panic!("{error}"));
    eprintln!("listening on {}", server.local_addr());
    server
        .serve(async {
            if let Err(error) = signal::ctrl_c().await {
                eprintln!("listen for Ctrl-C: {error}");
            }
        })
        .await
        .unwrap_or_else(|error| panic!("{error}"));
}
