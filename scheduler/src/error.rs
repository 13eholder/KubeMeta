#![allow(dead_code)]

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, OnceLock};

use tokio::sync::watch;

use crate::config::CanonicalUrl;
use crate::model::{BootstrapRecord, ClusterId, RegionEpoch, RegionId, StoreId};

#[derive(Debug, thiserror::Error)]
pub enum UrlError {
    #[error(transparent)]
    Parse(#[from] url::ParseError),
    #[error("URL scheme must be http or https")]
    UnsupportedScheme,
    #[error("URL host is required")]
    MissingHost,
    #[error("URL must contain an explicit port")]
    MissingExplicitPort,
    #[error("URL port is invalid")]
    InvalidExplicitPort,
    #[error("URL user information is not allowed")]
    UserInfoNotAllowed,
    #[error("URL path must be empty or /")]
    PathNotAllowed,
    #[error("URL query is not allowed")]
    QueryNotAllowed,
    #[error("URL fragment is not allowed")]
    FragmentNotAllowed,
    #[error("IPv6 zone id is not allowed")]
    ZoneIdNotAllowed,
}

#[derive(Debug, thiserror::Error)]
pub enum ConfigError {
    #[error("cluster_id must be non-zero")]
    InvalidClusterId,
    #[error("invalid advertise_url")]
    InvalidAdvertiseUrl(#[source] UrlError),
    #[error("id_window must be non-zero")]
    InvalidIdWindow,
}

#[derive(Debug, thiserror::Error)]
pub enum ConfigLoadError {
    #[error("read scheduler config")]
    Io(#[from] std::io::Error),
    #[error("parse scheduler config")]
    Toml(#[from] toml::de::Error),
    #[error(transparent)]
    Invalid(#[from] ConfigError),
}

#[derive(Debug, thiserror::Error)]
pub enum MetaStoreError {
    #[error(transparent)]
    Db(#[from] kubemeta_rocksdb::Error),
    #[error("encode scheduler metadata")]
    Encode(#[source] bincode::error::EncodeError),
    #[error("decode scheduler metadata")]
    Decode(#[source] bincode::error::DecodeError),
    #[error("decoded scheduler metadata has trailing bytes")]
    TrailingBytes,
    #[error("scheduler blocking storage task failed")]
    Join(#[source] tokio::task::JoinError),
}

#[derive(Debug, thiserror::Error)]
#[error("corrupt scheduler hard state: {detail}")]
pub struct CorruptState {
    detail: String,
}

impl CorruptState {
    pub(crate) fn new(detail: impl Into<String>) -> Self {
        Self {
            detail: detail.into(),
        }
    }
}

#[derive(Debug, thiserror::Error)]
pub enum StartupError {
    #[error(transparent)]
    Io(#[from] std::io::Error),
    #[error(transparent)]
    Storage(#[from] MetaStoreError),
    #[error(transparent)]
    CorruptState(#[from] CorruptState),
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum HardStateOperation {
    Allocate,
    PutStore,
    Bootstrap,
    Tso,
}

#[derive(Debug, thiserror::Error)]
#[error("scheduler hard-state operation {operation:?} failed")]
pub struct FatalError {
    operation: HardStateOperation,
    #[source]
    source: MetaStoreError,
}

#[derive(Debug, thiserror::Error)]
pub enum ServeError {
    #[error("listen scheduler gRPC endpoint")]
    Listen(#[source] std::io::Error),
    #[error("serve scheduler gRPC endpoint")]
    Serve(#[source] tonic::transport::Error),
    #[error(transparent)]
    Fatal(Arc<FatalError>),
}

#[derive(Debug)]
pub(crate) enum RequestError {
    InvalidArgument {
        field: &'static str,
        reason: String,
    },
    ClusterIdMismatch {
        expected: ClusterId,
        actual: u64,
    },
    StoreNotFound(StoreId),
    AddressOccupied {
        url: CanonicalUrl,
        owner: StoreId,
    },
    AlreadyBootstrapped(BootstrapRecord),
    RegionNotFound(Option<RegionId>),
    EpochMismatch {
        requested: RegionEpoch,
        current: RegionEpoch,
    },
    IdExhausted,
}

#[derive(Debug)]
pub(crate) enum OperationError {
    Request(RequestError),
    Fatal(Arc<FatalError>),
}

pub(crate) struct FatalState {
    poisoned: AtomicBool,
    error: OnceLock<Arc<FatalError>>,
    signal: watch::Sender<bool>,
}

impl FatalState {
    pub(crate) fn new() -> Arc<Self> {
        Arc::new(Self {
            poisoned: AtomicBool::new(false),
            error: OnceLock::new(),
            signal: watch::channel(false).0,
        })
    }

    pub(crate) fn ensure_serving(&self) -> Result<(), Arc<FatalError>> {
        if !self.poisoned.load(Ordering::Acquire) {
            return Ok(());
        }
        let error = self.error();
        Err(error.expect("fatal error is recorded before the poisoned flag"))
    }

    pub(crate) fn subscribe(&self) -> watch::Receiver<bool> {
        self.signal.subscribe()
    }

    pub(crate) fn error(&self) -> Option<Arc<FatalError>> {
        self.error.get().cloned()
    }

    pub(crate) fn poison(
        &self,
        operation: HardStateOperation,
        source: MetaStoreError,
    ) -> Arc<FatalError> {
        let error = Arc::new(FatalError { operation, source });
        let retained = Arc::clone(self.error.get_or_init(|| error));
        self.poisoned.store(true, Ordering::Release);
        self.signal.send_replace(true);
        retained
    }
}

#[cfg(test)]
#[path = "../tests/unit/error.rs"]
mod tests;
