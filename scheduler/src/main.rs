use std::error::Error;

use scheduler::{CONFIG_FILE, Config, start};
use tokio::signal;

#[tokio::main]
async fn main() {
    let config = match Config::load() {
        Ok(config) => config,
        Err(error) => exit_on_error(&format!("load config {CONFIG_FILE}"), &error),
    };
    let server = match start(config).await {
        Ok(server) => server,
        Err(error) => exit_on_error("start scheduler", &error),
    };
    let served = server
        .serve(async {
            if let Err(error) = signal::ctrl_c().await {
                eprintln!("listen for Ctrl-C: {error}");
            }
        })
        .await;
    if let Err(error) = served {
        exit_on_error("serve scheduler", &error);
    }
}

fn exit_on_error(step: &str, error: &dyn Error) -> ! {
    eprintln!("{step} failed: {error}");
    let mut source = error.source();
    while let Some(cause) = source {
        eprintln!("caused by: {cause}");
        source = cause.source();
    }
    std::process::exit(1);
}
