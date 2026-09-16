use std::env;

use server::{CONFIG_FILE, Config, Server};
use tokio::signal;

#[tokio::main]
async fn main() {
    // 命令行配置已被固定路径配置文件替换，任意额外参数都必须显式失败而不是被忽略。
    if let Some(argument) = env::args_os().nth(1) {
        let message = format!("unexpected argument {argument:?}: use {}", CONFIG_FILE);
        panic!("{}", message);
    }

    let config = Config::load().unwrap_or_else(|error| panic!("{error:#}"));
    let server = Server::bind(config)
        .await
        .unwrap_or_else(|error| panic!("{error:#}"));
    eprintln!("listening on {}", server.local_addr());
    server
        .serve(async {
            if let Err(error) = signal::ctrl_c().await {
                eprintln!("listen for Ctrl-C: {error}");
            }
        })
        .await
        .unwrap_or_else(|error| panic!("{error:#}"));
}
