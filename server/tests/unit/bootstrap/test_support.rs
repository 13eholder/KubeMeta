use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::path::PathBuf;

use crate::config::Config;

pub(crate) fn server_config(
    scheduler_endpoint: String,
    client_url: &str,
    peer_url: &str,
    data_dir: PathBuf,
    snap_dir: PathBuf,
) -> Config {
    Config::new(
        SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0),
        client_url.to_owned(),
        peer_url.to_owned(),
        scheduler_endpoint,
        data_dir,
        snap_dir,
    )
}
