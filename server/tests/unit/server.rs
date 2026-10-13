use std::net::{IpAddr, Ipv4Addr, SocketAddr};

use crate::config::Config;
use crate::node::test_support::unique_dir;

fn config(client_listen_address: SocketAddr) -> Config {
    Config::new(
        client_listen_address,
        String::from("http://127.0.0.1:2379"),
        unique_dir("data"),
        unique_dir("snap"),
        1,
        1,
    )
}

#[tokio::test]
async fn test_serve_exit() {
    let config = config(SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0));
    let server = crate::start(config).await.unwrap();
    server.serve(async {}).await.unwrap();
}
