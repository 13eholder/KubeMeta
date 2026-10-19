#![allow(dead_code)]

use std::fs;
use std::net::{SocketAddr, SocketAddrV4};
use std::num::NonZeroU64;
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
    #[serde(default = "default_id_window")]
    id_window: u64,
}

fn default_id_window() -> u64 {
    1_000
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Config {
    cluster_id: ClusterId,
    listen_address: SocketAddr,
    advertise_address: CanonicalAddress,
    data_dir: PathBuf,
    id_window: NonZeroU64,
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
        id_window: u64,
    ) -> Result<Self, ConfigError> {
        Ok(Self {
            cluster_id: checked_cluster_id(cluster_id)?,
            listen_address,
            advertise_address: CanonicalAddress::parse(advertise_address)
                .map_err(ConfigError::InvalidAdvertiseAddress)?,
            data_dir,
            id_window: NonZeroU64::new(id_window).ok_or(ConfigError::InvalidIdWindow)?,
        })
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

    pub(crate) fn id_window(&self) -> NonZeroU64 {
        self.id_window
    }

    fn from_toml(contents: &str) -> Result<Self, ConfigLoadError> {
        let raw: RawConfig = toml::from_str(contents)?;
        Ok(Self::new(
            raw.cluster_id,
            raw.listen_address,
            &raw.advertise_address,
            raw.data_dir,
            raw.id_window,
        )?)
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
