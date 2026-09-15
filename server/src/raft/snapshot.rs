use openraft::{RaftSnapshotBuilder, Snapshot, StorageError};

use super::TypeConfig;

pub(crate) struct SnapshotBuilder;

impl RaftSnapshotBuilder<TypeConfig> for SnapshotBuilder {
    async fn build_snapshot(
        &mut self,
    ) -> Result<Snapshot<TypeConfig>, StorageError<<TypeConfig as openraft::RaftTypeConfig>::NodeId>>
    {
        unimplemented!("快照：构建快照未实现")
    }
}
