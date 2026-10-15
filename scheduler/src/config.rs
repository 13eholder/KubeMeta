#![allow(dead_code)]

use std::fs;
use std::net::SocketAddr;
use std::num::NonZeroU64;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use serde::Deserialize;
use url::{Host, Url};

use crate::error::{ConfigError, ConfigLoadError, UrlError};
use crate::model::ClusterId;

pub const CONFIG_FILE: &str = "scheduler/config/config.toml";

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct RawConfig {
    cluster_id: u64,
    listen_address: SocketAddr,
    advertise_url: String,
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
    advertise_url: CanonicalUrl,
    data_dir: PathBuf,
    id_window: NonZeroU64,
}

impl Config {
    pub fn load() -> Result<Self, ConfigLoadError> {
        let contents = fs::read_to_string(CONFIG_FILE)?;
        Ok(Self::from_toml(&contents)?)
    }

    pub fn new(
        cluster_id: u64,
        listen_address: SocketAddr,
        advertise_url: &str,
        data_dir: PathBuf,
        id_window: u64,
    ) -> Result<Self, ConfigError> {
        Ok(Self {
            cluster_id: checked_cluster_id(cluster_id)?,
            listen_address,
            advertise_url: CanonicalUrl::parse(advertise_url)
                .map_err(ConfigError::InvalidAdvertiseUrl)?,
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

    pub(crate) fn advertise_url(&self) -> &CanonicalUrl {
        &self.advertise_url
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
            &raw.advertise_url,
            raw.data_dir,
            raw.id_window,
        )?)
    }
}

fn checked_cluster_id(value: u64) -> Result<ClusterId, ConfigError> {
    ClusterId::try_from(value).map_err(|_| ConfigError::InvalidClusterId)
}

#[derive(Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub(crate) struct CanonicalUrl(Arc<str>);

impl CanonicalUrl {
    pub(crate) fn parse(input: &str) -> Result<Self, UrlError> {
        let url = Url::parse(input)?;
        if !matches!(url.scheme(), "http" | "https") {
            return Err(UrlError::UnsupportedScheme);
        }
        if !url.username().is_empty() || url.password().is_some() {
            return Err(UrlError::UserInfoNotAllowed);
        }
        let path = url.path();
        if !path.is_empty() && path != "/" {
            return Err(UrlError::PathNotAllowed);
        }
        if url.query().is_some() {
            return Err(UrlError::QueryNotAllowed);
        }
        if url.fragment().is_some() {
            return Err(UrlError::FragmentNotAllowed);
        }
        let host = match url.host() {
            Some(Host::Ipv6(address)) => format!("[{address}]"),
            Some(Host::Ipv4(address)) => address.to_string(),
            Some(Host::Domain(domain)) => domain.to_string(),
            None => return Err(UrlError::MissingHost),
        };
        validate_explicit_port(input)?;
        let port = url
            .port_or_known_default()
            .ok_or(UrlError::MissingExplicitPort)?;
        let scheme = url.scheme();
        Ok(Self(Arc::from(format!("{scheme}://{host}:{port}"))))
    }

    pub(crate) fn as_str(&self) -> &str {
        &self.0
    }
}

fn validate_explicit_port(input: &str) -> Result<(), UrlError> {
    let authority = raw_authority(input).ok_or(UrlError::MissingExplicitPort)?;
    let host_port = authority
        .rsplit_once('@')
        .map_or(authority, |(_, host)| host);
    let port = if let Some(rest) = host_port.strip_prefix('[') {
        let (address, after) = rest.split_once(']').ok_or(UrlError::MissingExplicitPort)?;
        if address.contains('%') {
            return Err(UrlError::ZoneIdNotAllowed);
        }
        after
            .strip_prefix(':')
            .ok_or(UrlError::MissingExplicitPort)?
    } else {
        host_port
            .rsplit_once(':')
            .map(|(_, port)| port)
            .ok_or(UrlError::MissingExplicitPort)?
    };
    if port.is_empty() {
        return Err(UrlError::MissingExplicitPort);
    }
    if port.parse::<u16>().is_err() {
        return Err(UrlError::InvalidExplicitPort);
    }
    Ok(())
}

fn raw_authority(input: &str) -> Option<&str> {
    let (_, after_scheme) = input.split_once("://")?;
    let end = after_scheme
        .find(['/', '?', '#'])
        .unwrap_or(after_scheme.len());
    Some(&after_scheme[..end])
}

#[cfg(test)]
#[path = "../tests/unit/config.rs"]
mod tests;
