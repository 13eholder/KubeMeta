use openraft::storage::RaftStateMachine;
use openraft::{LogId, OptionalSend, Snapshot, SnapshotMeta, StorageError, StoredMembership};

use super::TypeConfig;
use super::snapshot::SnapshotBuilder;

pub(crate) struct StateMachine;

impl RaftStateMachine<TypeConfig> for StateMachine {
    type SnapshotBuilder = SnapshotBuilder;

    async fn applied_state(
        &mut self,
    ) -> Result<
        (
            Option<LogId<<TypeConfig as openraft::RaftTypeConfig>::NodeId>>,
            StoredMembership<
                <TypeConfig as openraft::RaftTypeConfig>::NodeId,
                <TypeConfig as openraft::RaftTypeConfig>::Node,
            >,
        ),
        StorageError<<TypeConfig as openraft::RaftTypeConfig>::NodeId>,
    > {
        unimplemented!("状态机：读取已应用状态未实现")
    }

    async fn apply<I>(
        &mut self,
        _entries: I,
    ) -> Result<
        Vec<<TypeConfig as openraft::RaftTypeConfig>::R>,
        StorageError<<TypeConfig as openraft::RaftTypeConfig>::NodeId>,
    >
    where
        I: IntoIterator<Item = <TypeConfig as openraft::RaftTypeConfig>::Entry> + OptionalSend,
        I::IntoIter: OptionalSend,
    {
        unimplemented!("状态机：应用日志条目未实现")
    }

    async fn get_snapshot_builder(&mut self) -> Self::SnapshotBuilder {
        unimplemented!("状态机：获取快照构建器未实现")
    }

    async fn begin_receiving_snapshot(
        &mut self,
    ) -> Result<
        Box<<TypeConfig as openraft::RaftTypeConfig>::SnapshotData>,
        StorageError<<TypeConfig as openraft::RaftTypeConfig>::NodeId>,
    > {
        unimplemented!("状态机：开始接收快照未实现")
    }

    async fn install_snapshot(
        &mut self,
        _meta: &SnapshotMeta<
            <TypeConfig as openraft::RaftTypeConfig>::NodeId,
            <TypeConfig as openraft::RaftTypeConfig>::Node,
        >,
        _snapshot: Box<<TypeConfig as openraft::RaftTypeConfig>::SnapshotData>,
    ) -> Result<(), StorageError<<TypeConfig as openraft::RaftTypeConfig>::NodeId>> {
        unimplemented!("状态机：安装快照未实现")
    }

    async fn get_current_snapshot(
        &mut self,
    ) -> Result<
        Option<Snapshot<TypeConfig>>,
        StorageError<<TypeConfig as openraft::RaftTypeConfig>::NodeId>,
    > {
        unimplemented!("状态机：读取当前快照未实现")
    }
}
