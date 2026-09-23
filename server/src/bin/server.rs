use std::env;
use std::error::Error;

use server::{CONFIG_FILE, Config, Server};
use tokio::signal;

#[tokio::main]
async fn main() {
    // 命令行配置已被固定路径配置文件替换，任意额外参数都必须显式失败而不是被忽略。
    if let Some(argument) = env::args_os().nth(1) {
        let message = format!("unexpected argument {argument:?}: use {}", CONFIG_FILE);
        panic!("{}", message);
    }

    let config = match Config::load() {
        Ok(config) => config,
        Err(error) => exit_on_startup_error(&format!("load config {CONFIG_FILE}"), &error),
    };
    let server = match Server::bind(config).await {
        Ok(server) => server,
        Err(error) => exit_on_startup_error("bind server", &error),
    };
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

/// 启动失败立即终止：输出错误自身并逐层遍历可得 `source`，不依赖格式化捷径。
fn exit_on_startup_error(step: &str, error: &dyn Error) -> ! {
    eprintln!("{step} failed: {error}");
    let mut source = error.source();
    while let Some(cause) = source {
        eprintln!("caused by: {cause}");
        source = cause.source();
    }
    std::process::exit(1);
}
