mod file;
mod format;
mod store;

use std::io;
use std::path::PathBuf;

pub(crate) use file::SnapshotFile;
#[cfg(test)]
pub(super) use format::encode_payload;
pub(super) use format::{SnapshotData, SnapshotDataMeta, decode_payload, validate_meta};
use openraft::storage::{RaftSnapshotBuilder, SnapshotSignature};
use openraft::{AnyError, Snapshot, StorageError, StorageIOError};
pub(super) use store::PublishOutcome;
pub(crate) use store::{SnapshotManager, SnapshotStore};
use tokio::io::{AsyncSeekExt, SeekFrom};

use super::TypeConfig;
use crate::mvcc::MvccView;

type NodeId = <TypeConfig as openraft::RaftTypeConfig>::NodeId;
type Node = <TypeConfig as openraft::RaftTypeConfig>::Node;

#[derive(Debug, thiserror::Error)]
pub enum SnapshotStoreError {
    #[error(transparent)]
    Io(#[from] io::Error),
    #[error("invalid snapshot file {path}: {message}")]
    InvalidSnapshot { path: PathBuf, message: String },
}

pub(crate) struct SnapshotBuilder {
    store: SnapshotStore,
    payload: Option<(SnapshotDataMeta, MvccView)>,
}

impl SnapshotBuilder {
    pub(in crate::raft) fn new(
        store: SnapshotStore,
        payload: (SnapshotDataMeta, MvccView),
    ) -> Self {
        Self {
            store,
            payload: Some(payload),
        }
    }
}

impl RaftSnapshotBuilder<TypeConfig> for SnapshotBuilder {
    async fn build_snapshot(&mut self) -> Result<Snapshot<TypeConfig>, StorageError<NodeId>> {
        let (mut data_meta, view) = self
            .payload
            .take()
            .expect("snapshot builder payload already consumed");
        data_meta.snapshot_meta.snapshot_id =
            self.store.snapshot_id(data_meta.snapshot_meta.last_log_id);
        let meta = data_meta.snapshot_meta.clone();
        let signature = Some(meta.signature());
        let (mut file, _) = self
            .store
            .build(data_meta, view)
            .await
            .map_err(|error| write_snapshot_error(signature.clone(), &error))?;

        file.seek(SeekFrom::Start(0))
            .await
            .map_err(|error| read_snapshot_error(signature, &error))?;

        Ok(Snapshot {
            meta,
            snapshot: Box::new(file),
        })
    }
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
