use super::RestoreError;
use super::backend::PrefixBackend;
use crate::command::{
    KeyValue, RangeCommand, RangeResult, TxnCommand, TxnFailure, TxnResult, TxnSuccess,
};

pub(crate) struct MvccStateMachine {
    be: PrefixBackend,
}

#[derive(Clone)]
pub(crate) struct MvccView {
    be: PrefixBackend,
}

pub(crate) struct MvccSnapshot {
    pub(crate) records: Vec<KeyValue>,
}

impl MvccStateMachine {
    pub(crate) fn new() -> Self {
        Self {
            be: PrefixBackend::default(),
        }
    }

    /// 应用一条 Kubernetes 单点写事务。
    ///
    /// 成功的 Put 或实际删除推进一次 revision
    /// compare 失败或删除不存在的 key 不推进 revision。
    pub(crate) fn apply_txn(&mut self, txn: TxnCommand, revision: i64) -> TxnResult {
        let TxnCommand {
            key,
            option,
            success,
            failure,
        } = txn;
        let result = match success {
            // lease_id 不写入 MVCC 记录。
            TxnSuccess::Put(put) => self.be.put(key, Some(put.value), revision, option),
            TxnSuccess::Delete(_) => self.be.put(key, None, revision, option),
        };
        match result {
            super::backend::PutResult::Put(record) => TxnResult::AppliedPut(Some(record)),
            super::backend::PutResult::Delete { prev } => TxnResult::AppliedDelete(Some(prev)),
            super::backend::PutResult::Noop => TxnResult::AppliedDelete(None),
            super::backend::PutResult::CompareFailed(current) => match failure {
                TxnFailure::Nothing => TxnResult::FailedNothing,
                TxnFailure::ReadCurrent => TxnResult::FailedReadCurrent(current),
            },
        }
    }

    pub(crate) fn view(&self) -> MvccView {
        MvccView::new(self.be.clone())
    }

    pub(crate) fn restore(snapshot: MvccSnapshot) -> Result<Self, RestoreError> {
        Ok(Self {
            be: PrefixBackend::restore(snapshot.records)?,
        })
    }
}

impl MvccView {
    pub(super) fn new(be: PrefixBackend) -> Self {
        Self { be }
    }

    pub(crate) fn range(&self, command: &RangeCommand, read_revision: i64) -> RangeResult {
        let option = command.option();
        self.be.range(command.range(), read_revision, option)
    }

    pub(crate) fn record_count(&self) -> usize {
        self.be.record_count()
    }

    pub(crate) fn records(&self) -> impl Iterator<Item = &KeyValue> {
        self.be.records()
    }
}

#[cfg(test)]
#[path = "../../tests/unit/mvcc/state_machine.rs"]
mod tests;
