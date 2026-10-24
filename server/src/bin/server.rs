use std::env;

use anyhow::{Context, Result};
use server::{CONFIG_FILE, Config, Server};
use tokio::signal;

#[tokio::main]
async fn main() -> Result<()> {
    if let Some(argument) = env::args_os().nth(1) {
        anyhow::bail!("unexpected argument {argument:?}: use {CONFIG_FILE}");
    }

    let config = Config::load().with_context(|| format!("load config {CONFIG_FILE}"))?;
    let server = Server::bind(config).context("bind server endpoints")?;
    server.run(handle_signal()).await.context("run server")?;
    Ok(())
}

async fn handle_signal() {
    if let Err(error) = signal::ctrl_c().await {
        eprintln!("listen for Ctrl-C: {error}");
    }
}
