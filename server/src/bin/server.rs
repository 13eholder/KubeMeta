use std::error::Error;
use std::net::SocketAddr;
use std::{env, fs};

use serde::Deserialize;
use server::{Server, ServerConfig};
use tokio::signal;

/// ADR-015：配置固定取自进程工作目录下的 server/config/config.toml，不提供路径参数或环境变量覆盖。
const CONFIG_FILE: &str = "server/config/config.toml";

/// 当前只有本机监听地址；未知字段直接拒绝，避免拼写错误被静默忽略。
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct Config {
    listen_address: SocketAddr,
}

fn load_config() -> Result<Config, Box<dyn Error>> {
    let contents = fs::read_to_string(CONFIG_FILE)
        .map_err(|error| format!("read config {}: {error}", CONFIG_FILE))?;
    let config: Config = toml::from_str(&contents)
        .map_err(|error| format!("parse config {}: {error}", CONFIG_FILE))?;
    Ok(config)
}

#[tokio::main]
async fn main() {
    // 命令行配置已被固定路径配置文件替换，任意额外参数都必须显式失败而不是被忽略。
    if let Some(argument) = env::args_os().nth(1) {
        let message = format!("unexpected argument {argument:?}: use {}", CONFIG_FILE);
        panic!("{}", message);
    }

    let config = load_config().unwrap_or_else(|error| panic!("{error}"));
    let server = Server::bind(ServerConfig {
        listen_address: config.listen_address,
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
