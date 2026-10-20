mod builder;
mod file;
mod format;
mod store;

use std::io;
use std::path::PathBuf;

use openraft::storage::SnapshotSignature;
use openraft::{AnyError, StorageError, StorageIOError};

use super::TypeConfig;

pub(crate) use builder::SnapshotBuilder;
pub(crate) use file::SnapshotFile;
#[cfg(test)]
pub(super) use format::encode_payload;
pub(super) use format::{SnapshotData, SnapshotDataMeta, decode_payload, validate_meta};
pub(super) use store::PublishOutcome;
pub(crate) use store::{SnapshotManager, SnapshotStore};

type NodeId = <TypeConfig as openraft::RaftTypeConfig>::NodeId;
type Node = <TypeConfig as openraft::RaftTypeConfig>::Node;

#[derive(Debug, thiserror::Error)]
pub enum SnapshotStoreError {
    #[error(transparent)]
    Io(#[from] io::Error),
    #[error("invalid snapshot file {path}: {message}")]
    InvalidSnapshot { path: PathBuf, message: String },
}

pub(super) fn read_snapshot_error(
    signature: Option<SnapshotSignature<NodeId>>,
    error: &io::Error,
) -> StorageError<NodeId> {
    StorageIOError::read_snapshot(signature, error).into()
}

pub(super) fn write_snapshot_error(
    signature: Option<SnapshotSignature<NodeId>>,
    error: &io::Error,
) -> StorageError<NodeId> {
    StorageIOError::write_snapshot(signature, error).into()
}

pub(super) fn invalid_snapshot_error(
    signature: Option<SnapshotSignature<NodeId>>,
    message: String,
) -> StorageError<NodeId> {
    StorageIOError::read_snapshot(signature, AnyError::error(message)).into()
}

#[cfg(test)]
#[path = "../../tests/unit/raft/snapshot.rs"]
mod tests;
