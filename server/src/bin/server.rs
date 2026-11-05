use std::process::ExitCode;
use std::{env, io};

use anyhow::{Context, Result};
use server::{CONFIG_FILE, Config, Server};
use tokio::signal;
use tracing_subscriber::filter::Targets;
use tracing_subscriber::prelude::*;

#[tokio::main]
async fn main() -> ExitCode {
    tracing_subscriber::registry()
        .with(
            tracing_subscriber::fmt::layer()
                .json()
                .with_writer(io::stderr),
        )
        .with(
            Targets::new()
                .with_default(tracing::Level::WARN)
                .with_target("server", tracing::Level::INFO)
                .with_target("scheduler", tracing::Level::INFO),
        )
        .init();

    match run().await {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            tracing::error!(event = "process.failed", phase = "server", error = ?error);
            ExitCode::FAILURE
        }
    }
}

async fn run() -> Result<()> {
    if let Some(argument) = env::args_os().nth(1) {
        anyhow::bail!("unexpected argument {argument:?}: use {CONFIG_FILE}");
    }

    let config = Config::load().with_context(|| format!("load config {CONFIG_FILE}"))?;
    let server = Server::bind(config).context("bind server endpoints")?;
    let mut signal_result = Ok(());
    let result = server
        .run(async {
            signal_result = handle_signal().await;
        })
        .await
        .context("run server");
    if let Err(error) = result {
        if let Err(signal_error) = signal_result {
            tracing::error!(event = "worker.failed", phase = "shutdown", worker = "signal", error = ?signal_error);
        }
        return Err(error);
    }
    signal_result.context("wait for shutdown signal")?;
    Ok(())
}

async fn handle_signal() -> io::Result<()> {
    let mut terminate = signal::unix::signal(signal::unix::SignalKind::terminate())?;
    tokio::select! {
        biased;
        result = signal::ctrl_c() => result,
        received = terminate.recv() => received.ok_or_else(|| io::Error::other("SIGTERM stream closed")),
    }
}
