use std::error::Error;
use std::net::SocketAddr;

use clap::Parser;
use server::{Server, ServerConfig};
use tokio::signal;

#[derive(Debug, Parser)]
#[command(name = "server")]
struct Options {
    #[arg(long, default_value = "127.0.0.1:2379")]
    listen_address: SocketAddr,
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    let options = Options::parse();
    let server = Server::bind(ServerConfig {
        listen_address: options.listen_address,
    })
    .await?;
    eprintln!("listening on {}", server.local_addr());
    server
        .serve(async {
            if let Err(error) = signal::ctrl_c().await {
                eprintln!("listen for Ctrl-C: {error}");
            }
        })
        .await?;
    Ok(())
}
