use std::path::PathBuf;

use crate::config::Config;

pub(crate) fn server_config(
    scheduler_endpoint: String,
    client_address: &str,
    peer_address: &str,
    data_dir: PathBuf,
    snap_dir: PathBuf,
) -> Config {
    Config::new(
        client_address.parse().unwrap(),
        peer_address.parse().unwrap(),
        scheduler_endpoint.parse().unwrap(),
        data_dir,
        snap_dir,
    )
}
