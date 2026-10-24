use openraft::storage::RaftSnapshotBuilder;
use openraft::{Snapshot, StorageError};
use tokio::io::{AsyncSeekExt, SeekFrom};

use super::{
    NodeId, SnapshotDataMeta, SnapshotStore, TypeConfig, read_snapshot_error, write_snapshot_error,
};
use crate::mvcc::MvccView;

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
