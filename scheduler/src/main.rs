use std::error::Error;
use std::io;

use scheduler::{CONFIG_FILE, Config, start};
use tokio::signal;
use tracing_subscriber::filter::Targets;
use tracing_subscriber::prelude::*;

#[tokio::main]
async fn main() {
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
    let config = match Config::load() {
        Ok(config) => config,
        Err(error) => exit_on_error(&format!("load config {CONFIG_FILE}"), &error),
    };
    let server = match start(config).await {
        Ok(server) => server,
        Err(error) => exit_on_error("start scheduler", &error),
    };
    let mut signal_result = Ok(());
    let served = server
        .serve(async {
            signal_result = handle_signal().await;
        })
        .await;
    if let Err(error) = served {
        if let Err(signal_error) = signal_result {
            tracing::error!(event = "worker.failed", phase = "shutdown", worker = "signal", error = ?signal_error);
        }
        exit_on_error("serve scheduler", &error);
    }
    if let Err(error) = signal_result {
        exit_on_error("wait for shutdown signal", &error);
    }
}

async fn handle_signal() -> io::Result<()> {
    let mut terminate = signal::unix::signal(signal::unix::SignalKind::terminate())?;
    tokio::select! {
        biased;
        result = signal::ctrl_c() => result,
        received = terminate.recv() => received.ok_or_else(|| io::Error::other("SIGTERM stream closed")),
    }
}

fn exit_on_error(step: &str, error: &dyn Error) -> ! {
    tracing::error!(event = "process.failed", phase = step, error = ?error);
    std::process::exit(1);
}
