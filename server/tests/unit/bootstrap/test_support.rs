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
        client_address.to_owned(),
        peer_address.to_owned(),
        scheduler_endpoint,
        data_dir,
        snap_dir,
    )
}
