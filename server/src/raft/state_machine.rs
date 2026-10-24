use std::io;
use std::sync::Arc;

use arc_swap::ArcSwap;
use openraft::storage::RaftStateMachine;
use openraft::{
    EntryPayload, LogId, OptionalSend, Snapshot, SnapshotMeta, StorageError, StoredMembership,
};

use super::TypeConfig;
use super::snapshot::{
    PublishOutcome, SnapshotBuilder, SnapshotData, SnapshotDataMeta, SnapshotFile, SnapshotStore,
    decode_payload, invalid_snapshot_error, read_snapshot_error, validate_meta,
    write_snapshot_error,
};
use crate::command::{RaftCommand, RaftOutcome, RangeCommand, RangeOutcome, TxnOutcome};

use crate::mvcc::{MvccSnapshot, MvccStateMachine, MvccView};
use crate::tasks::join_error;

type Entry = <TypeConfig as openraft::RaftTypeConfig>::Entry;
type NodeId = <TypeConfig as openraft::RaftTypeConfig>::NodeId;
type Node = <TypeConfig as openraft::RaftTypeConfig>::Node;

/// Raft状态机的发布视图,同时固定住全局Revision和Raft日志的最后应用点,以及Membership信息。
pub(crate) struct AppliedView {
    mvcc: MvccView,
    watermark: i64,
    last_applied: Option<LogId<NodeId>>,
    membership: StoredMembership<NodeId, Node>,
}

/// 持有发布点的并发Reader,加载最近一次完整发布的不可变视图
#[derive(Clone)]
pub(crate) struct ViewReader {
    published: Arc<ArcSwap<AppliedView>>,
}

impl ViewReader {
    pub(crate) fn load(&self) -> Arc<AppliedView> {
        self.published.load_full()
    }
}

/// OpenRaft状态机,是单个Raft组中唯一的写者
pub(crate) struct StateMachine {
    store: SnapshotStore,
    mvcc: MvccStateMachine,
    watermark: i64,
    applied: Option<LogId<NodeId>>,
    membership: StoredMembership<NodeId, Node>,
    published: Arc<ArcSwap<AppliedView>>,
    recovered: bool,
}

impl AppliedView {
    pub(crate) fn watermark(&self) -> i64 {
        self.watermark
    }

    pub(crate) fn last_applied(&self) -> Option<LogId<NodeId>> {
        self.last_applied
    }

    pub(crate) fn membership(&self) -> &StoredMembership<NodeId, Node> {
        &self.membership
    }

    pub(crate) fn range(
        &self,
        command: &RangeCommand,
        read_revision: i64,
        response_revision: i64,
    ) -> RangeOutcome {
        RangeOutcome {
            revision: response_revision,
            raft_term: self.last_applied.map_or(0, |log| log.leader_id.term),
            result: self.mvcc.range(command, read_revision),
        }
    }
}

impl StateMachine {
    /// 创建空状态机；发布点从空视图开始。
    pub(crate) fn new(store: SnapshotStore) -> Self {
        let mvcc = MvccStateMachine::new();
        let published = Arc::new(ArcSwap::from_pointee(AppliedView {
            mvcc: mvcc.view(),
            watermark: 0,
            last_applied: None,
            membership: StoredMembership::default(),
        }));
        Self {
            store,
            mvcc,
            watermark: 0,
            applied: None,
            membership: StoredMembership::default(),
            published,
            recovered: false,
        }
    }

    /// 创建共享本状态机发布点的 reader。
    pub(crate) fn reader(&self) -> ViewReader {
        ViewReader {
            published: Arc::clone(&self.published),
        }
    }

    /// 批次末一次发布完整视图。
    fn publish(&mut self) {
        self.published.store(Arc::new(AppliedView {
            mvcc: self.mvcc.view(),
            watermark: self.watermark,
            last_applied: self.applied,
            membership: self.membership.clone(),
        }));
    }

    async fn recover_snapshot(&mut self) -> Result<(), StorageError<NodeId>> {
        if self.recovered {
            return Ok(());
        }
        if let Some((meta, mut file)) = self
            .store
            .open_current()
            .await
            .map_err(|error| read_snapshot_error(None, &error))?
        {
            let signature = Some(meta.signature());
            let file = file
                .lend_std()
                .await
                .map_err(|error| read_snapshot_error(signature.clone(), &error))?;
            let (payload, _) = tokio::task::spawn_blocking(move || decode_payload(file))
                .await
                .map_err(|error| io::Error::other(join_error(error)))
                .and_then(|result| result)
                .map_err(|error| read_snapshot_error(signature.clone(), &error))?;
            validate_meta(&payload.meta, &meta, self.store.region_id())
                .map_err(|message| invalid_snapshot_error(signature, message))?;
            self.restore_snapshot(&meta, payload);
        }
        self.recovered = true;
        Ok(())
    }

    fn restore_snapshot(&mut self, meta: &SnapshotMeta<NodeId, Node>, payload: SnapshotData) {
        let SnapshotData {
            meta: data_meta,
            records,
        } = payload;

        self.mvcc = MvccStateMachine::restore(MvccSnapshot { records });
        self.watermark = data_meta.watermark;
        self.applied = meta.last_log_id;
        self.membership = meta.last_membership.clone();
        self.recovered = true;
        self.publish();
    }
}

impl RaftStateMachine<TypeConfig> for StateMachine {
    type SnapshotBuilder = SnapshotBuilder;

    async fn applied_state(
        &mut self,
    ) -> Result<(Option<LogId<NodeId>>, StoredMembership<NodeId, Node>), StorageError<NodeId>> {
        self.recover_snapshot().await?;
        Ok((self.applied, self.membership.clone()))
    }

    async fn apply<I>(&mut self, entries: I) -> Result<Vec<RaftOutcome>, StorageError<NodeId>>
    where
        I: IntoIterator<Item = Entry> + OptionalSend,
        I::IntoIter: OptionalSend,
    {
        let mut results = Vec::new();
        for entry in entries {
            let result = match entry.payload {
                EntryPayload::Blank => RaftOutcome::None,
                EntryPayload::Membership(membership) => {
                    self.membership = StoredMembership::new(Some(entry.log_id), membership);
                    RaftOutcome::None
                }
                // term 与业务结果同源：apply 该 entry 时即确定，由本层组装 outcome。
                EntryPayload::Normal(RaftCommand::Txn { revision, command }) => {
                    if revision <= self.watermark {
                        RaftOutcome::RevisionReject {
                            watermark: self.watermark,
                        }
                    } else {
                        let result = self.mvcc.apply_txn(command, revision);
                        self.watermark = revision;
                        RaftOutcome::Txn(TxnOutcome {
                            revision,
                            raft_term: entry.log_id.leader_id.term,
                            result,
                        })
                    }
                }
                EntryPayload::Normal(RaftCommand::Advance { revision }) => {
                    self.watermark = self.watermark.max(revision);
                    RaftOutcome::Advance {
                        watermark: self.watermark,
                    }
                }
            };
            self.applied = Some(entry.log_id);
            results.push(result);
        }
        self.publish();
        Ok(results)
    }

    async fn get_snapshot_builder(&mut self) -> Self::SnapshotBuilder {
        let meta = SnapshotMeta {
            last_log_id: self.applied,
            last_membership: self.membership.clone(),
            snapshot_id: String::new(),
        };
        let data_meta = SnapshotDataMeta {
            snapshot_meta: meta,
            region_id: self.store.region_id(),
            watermark: self.watermark,
        };
        SnapshotBuilder::new(self.store.clone(), (data_meta, self.mvcc.view()))
    }

    async fn begin_receiving_snapshot(
        &mut self,
    ) -> Result<Box<SnapshotFile>, StorageError<NodeId>> {
        let file = self
            .store
            .begin_receive()
            .await
            .map_err(|error| write_snapshot_error(None, &error))?;
        Ok(Box::new(file))
    }

    async fn install_snapshot(
        &mut self,
        meta: &SnapshotMeta<NodeId, Node>,
        snapshot: Box<SnapshotFile>,
    ) -> Result<(), StorageError<NodeId>> {
        let signature = Some(meta.signature());
        let mut file = *snapshot;
        let std_file = file
            .lend_std()
            .await
            .map_err(|error| read_snapshot_error(signature.clone(), &error))?;

        let (payload, std_file) = tokio::task::spawn_blocking(move || decode_payload(std_file))
            .await
            .map_err(|error| io::Error::other(join_error(error)))
            .and_then(|result| result)
            .map_err(|error| read_snapshot_error(signature.clone(), &error))?;

        file.reclaim_std(std_file);

        validate_meta(&payload.meta, meta, self.store.region_id())
            .map_err(|message| invalid_snapshot_error(signature.clone(), message))?;

        match self
            .store
            .commit(file, meta)
            .await
            .map_err(|error| write_snapshot_error(signature.clone(), &error))?
        {
            PublishOutcome::Published => {}
            PublishOutcome::Obsolete => {
                return Err(invalid_snapshot_error(
                    signature,
                    "snapshot is not newer than current".to_string(),
                ));
            }
        }
        self.restore_snapshot(meta, payload);
        Ok(())
    }

    async fn get_current_snapshot(
        &mut self,
    ) -> Result<Option<Snapshot<TypeConfig>>, StorageError<NodeId>> {
        let current = self
            .store
            .open_current()
            .await
            .map_err(|error| read_snapshot_error(None, &error))?;
        Ok(current.map(|(meta, file)| Snapshot {
            meta,
            snapshot: Box::new(file),
        }))
    }
}

#[cfg(test)]
#[path = "../../tests/unit/raft/state_machine.rs"]
mod tests;
