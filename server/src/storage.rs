//! # Raft日志存储模块
//!
//! 存储系统元数据和RaftEntry
//! 固定 CF：`default` 保留不承载业务数据，`meta` 存 Raft 元数据，`log` 存日志条目。
//!
//! 元数据存储格式: namespace | region_id | meta_type | meta_value
//! Entry存储格式: namespace | region_id | log_index(big endian bytes) | log_entry

use std::path::Path;
use std::sync::Arc;

use kubemeta_rocksdb::Db;

pub(crate) const META_CF: &str = "meta";
pub(crate) const LOG_CF: &str = "log";

const RAFT_NS: u8 = 0x01;
const META_NS: u8 = 0x02; // 存储系统元数据,例如store身份,region信息

pub(crate) const RAFT_VOTE: u8 = 0x02;
pub(crate) const RAFT_COMMITTED: u8 = 0x03;
pub(crate) const RAFT_LAST_PURGED: u8 = 0x04;

const META_STORE: u8 = 0x01;
const META_REGION: u8 = 0x02;

pub(crate) const META_STORE_KEY: [u8; 2] = [META_NS, META_STORE];
pub(crate) const META_REGION_KEY: [u8; 2] = [META_NS, META_REGION];

pub(crate) fn meta_region_key(region_id: u64) -> [u8; 10] {
    let mut key = [0u8; 10];
    key[..2].copy_from_slice(&META_REGION_KEY);
    key[2..].copy_from_slice(&region_id.to_be_bytes());
    key
}

/// meta CF key：`RAFT_NS | region_id | meta_type`。
pub(crate) fn raft_meta_key(region_id: u64, meta_type: u8) -> [u8; 10] {
    let mut key = [0u8; 10];
    key[0] = RAFT_NS;
    key[1..9].copy_from_slice(&region_id.to_be_bytes());
    key[9] = meta_type;
    key
}

/// log CF key：`RAFT_NS | region_id | log_index`，固定宽度大端。
pub(crate) fn raft_log_key(region_id: u64, index: u64) -> [u8; 17] {
    let mut key = [0u8; 17];
    key[0] = RAFT_NS;
    key[1..9].copy_from_slice(&region_id.to_be_bytes());
    key[9..].copy_from_slice(&index.to_be_bytes());
    key
}

pub(crate) fn raft_region_prefix(region_id: u64) -> [u8; 9] {
    let mut prefix = [0u8; 9];
    prefix[0] = RAFT_NS;
    prefix[1..].copy_from_slice(&region_id.to_be_bytes());
    prefix
}

/// 节点级不透明共享存储句柄：全部 Region 复用同一 DB 实例。
#[derive(Clone)]
pub(crate) struct SharedStorage {
    db: Arc<Db>,
}

impl SharedStorage {
    pub fn open(path: &Path) -> Result<Self, kubemeta_rocksdb::Error> {
        Ok(Self {
            db: Arc::new(Db::open(path, &[META_CF, LOG_CF])?),
        })
    }

    pub(crate) fn db(&self) -> Arc<Db> {
        Arc::clone(&self.db)
    }
}

#[derive(Debug, thiserror::Error)]
pub(crate) enum LogStoreError {
    #[error(transparent)]
    Db(#[from] kubemeta_rocksdb::Error),
    #[error("failed to encode raft record: {0}")]
    Encode(#[from] bincode::error::EncodeError),
    #[error("failed to decode raft record: {0}")]
    Decode(#[from] bincode::error::DecodeError),
    #[error("blocking raft storage task failed")]
    Join(#[source] tokio::task::JoinError),
}
