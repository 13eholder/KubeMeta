use openraft::storage::RaftSnapshotBuilder;
use openraft::{Snapshot, StorageError};
use tokio::io::{AsyncSeekExt, SeekFrom};

use super::{
    NodeId, PublishOutcome, SnapshotData, SnapshotStore, TypeConfig, read_snapshot_error,
    write_snapshot_error,
};

pub(crate) struct SnapshotBuilder {
    store: SnapshotStore,
    payload: Option<SnapshotData>,
}

impl SnapshotBuilder {
    pub(in crate::raft) fn new(store: SnapshotStore, payload: SnapshotData) -> Self {
        Self {
            store,
            payload: Some(payload),
        }
    }
}

impl RaftSnapshotBuilder<TypeConfig> for SnapshotBuilder {
    async fn build_snapshot(&mut self) -> Result<Snapshot<TypeConfig>, StorageError<NodeId>> {
        let mut payload = self
            .payload
            .take()
            .expect("snapshot builder payload already consumed");
        payload.meta.snapshot_meta.snapshot_id = self
            .store
            .snapshot_id(payload.meta.snapshot_meta.last_log_id);
        let meta = payload.meta.snapshot_meta.clone();
        let signature = Some(meta.signature());
        let mut file = self
            .store
            .build(payload)
            .await
            .map_err(|error| write_snapshot_error(signature.clone(), &error))?;

        file.seek(SeekFrom::Start(0))
            .await
            .map_err(|error| read_snapshot_error(signature, &error))?;

        if let PublishOutcome::Published = self.store.publish(meta.clone()) {
            file.set_keep();
        }

        Ok(Snapshot {
            meta,
            snapshot: Box::new(file),
        })
    }
}
