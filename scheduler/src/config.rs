use std::fs;
use std::net::{SocketAddr, SocketAddrV4};
use std::path::{Path, PathBuf};

use serde::Deserialize;

use crate::error::{AddressError, ConfigError, ConfigLoadError};
use crate::model::ClusterId;

pub const CONFIG_FILE: &str = "scheduler/config/config.toml";

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct RawConfig {
    cluster_id: u64,
    listen_address: SocketAddr,
    advertise_address: String,
    data_dir: PathBuf,
    #[serde(default = "default_bootstrap_peers")]
    bootstrap_peers: u32,
}

fn default_bootstrap_peers() -> u32 {
    3
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Config {
    cluster_id: ClusterId,
    listen_address: SocketAddr,
    advertise_address: CanonicalAddress,
    data_dir: PathBuf,
    bootstrap_peers: u32,
}

impl Config {
    pub fn load() -> Result<Self, ConfigLoadError> {
        let contents = fs::read_to_string(CONFIG_FILE)?;
        Self::from_toml(&contents)
    }

    pub fn new(
        cluster_id: u64,
        listen_address: SocketAddr,
        advertise_address: &str,
        data_dir: PathBuf,
    ) -> Result<Self, ConfigError> {
        Ok(Self {
            cluster_id: checked_cluster_id(cluster_id)?,
            listen_address,
            advertise_address: CanonicalAddress::parse(advertise_address)
                .map_err(ConfigError::InvalidAdvertiseAddress)?,
            data_dir,
            bootstrap_peers: default_bootstrap_peers(),
        })
    }

    pub fn with_bootstrap_peers(mut self, bootstrap_peers: u32) -> Result<Self, ConfigError> {
        if bootstrap_peers == 0 {
            return Err(ConfigError::InvalidBootstrapPeers);
        }
        self.bootstrap_peers = bootstrap_peers;
        Ok(self)
    }

    pub(crate) fn cluster_id(&self) -> ClusterId {
        self.cluster_id
    }

    pub(crate) fn listen_address(&self) -> SocketAddr {
        self.listen_address
    }

    pub(crate) fn advertise_address(&self) -> &CanonicalAddress {
        &self.advertise_address
    }

    pub(crate) fn data_dir(&self) -> &Path {
        &self.data_dir
    }

    pub(crate) fn bootstrap_peers(&self) -> u32 {
        self.bootstrap_peers
    }

    fn from_toml(contents: &str) -> Result<Self, ConfigLoadError> {
        let raw: RawConfig = toml::from_str(contents)?;
        let config = Self::new(
            raw.cluster_id,
            raw.listen_address,
            &raw.advertise_address,
            raw.data_dir,
        )?
        .with_bootstrap_peers(raw.bootstrap_peers)?;
        Ok(config)
    }
}

fn checked_cluster_id(value: u64) -> Result<ClusterId, ConfigError> {
    ClusterId::try_from(value).map_err(|_| ConfigError::InvalidClusterId)
}

#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct CanonicalAddress(SocketAddrV4);

impl CanonicalAddress {
    pub fn parse(input: &str) -> Result<Self, AddressError> {
        Ok(Self(input.parse().map_err(AddressError::Parse)?))
    }

    pub fn port(&self) -> u16 {
        self.0.port()
    }

    pub fn socket_addr(&self) -> SocketAddrV4 {
        self.0
    }

    pub fn with_port(self, port: u16) -> Self {
        Self(SocketAddrV4::new(*self.0.ip(), port))
    }
}

impl std::fmt::Display for CanonicalAddress {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.0.fmt(formatter)
    }
}

#[cfg(test)]
#[path = "../tests/unit/config.rs"]
mod tests;
