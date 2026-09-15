use std::fmt::Debug;
use std::ops::RangeBounds;

use openraft::storage::{LogFlushed, RaftLogStorage};
use openraft::{LogId, LogState, OptionalSend, RaftLogReader, StorageError, Vote};

use super::TypeConfig;

pub(crate) struct Wal;

impl RaftLogReader<TypeConfig> for Wal {
    async fn try_get_log_entries<RB: RangeBounds<u64> + Clone + Debug + OptionalSend>(
        &mut self,
        _range: RB,
    ) -> Result<
        Vec<<TypeConfig as openraft::RaftTypeConfig>::Entry>,
        StorageError<<TypeConfig as openraft::RaftTypeConfig>::NodeId>,
    > {
        unimplemented!("WAL：读取日志条目未实现")
    }
}

impl RaftLogStorage<TypeConfig> for Wal {
    type LogReader = Self;

    async fn get_log_state(
        &mut self,
    ) -> Result<LogState<TypeConfig>, StorageError<<TypeConfig as openraft::RaftTypeConfig>::NodeId>>
    {
        unimplemented!("WAL：读取日志状态未实现")
    }

    async fn get_log_reader(&mut self) -> Self::LogReader {
        unimplemented!("WAL：获取日志读取器未实现")
    }

    async fn save_vote(
        &mut self,
        _vote: &Vote<<TypeConfig as openraft::RaftTypeConfig>::NodeId>,
    ) -> Result<(), StorageError<<TypeConfig as openraft::RaftTypeConfig>::NodeId>> {
        unimplemented!("WAL：保存投票未实现")
    }

    async fn read_vote(
        &mut self,
    ) -> Result<
        Option<Vote<<TypeConfig as openraft::RaftTypeConfig>::NodeId>>,
        StorageError<<TypeConfig as openraft::RaftTypeConfig>::NodeId>,
    > {
        unimplemented!("WAL：读取投票未实现")
    }

    async fn save_committed(
        &mut self,
        _committed: Option<LogId<<TypeConfig as openraft::RaftTypeConfig>::NodeId>>,
    ) -> Result<(), StorageError<<TypeConfig as openraft::RaftTypeConfig>::NodeId>> {
        unimplemented!("WAL：保存提交位置未实现")
    }

    async fn read_committed(
        &mut self,
    ) -> Result<
        Option<LogId<<TypeConfig as openraft::RaftTypeConfig>::NodeId>>,
        StorageError<<TypeConfig as openraft::RaftTypeConfig>::NodeId>,
    > {
        unimplemented!("WAL：读取提交位置未实现")
    }

    async fn append<I>(
        &mut self,
        _entries: I,
        _callback: LogFlushed<TypeConfig>,
    ) -> Result<(), StorageError<<TypeConfig as openraft::RaftTypeConfig>::NodeId>>
    where
        I: IntoIterator<Item = <TypeConfig as openraft::RaftTypeConfig>::Entry> + OptionalSend,
        I::IntoIter: OptionalSend,
    {
        unimplemented!("WAL：追加日志未实现")
    }

    async fn truncate(
        &mut self,
        _log_id: LogId<<TypeConfig as openraft::RaftTypeConfig>::NodeId>,
    ) -> Result<(), StorageError<<TypeConfig as openraft::RaftTypeConfig>::NodeId>> {
        unimplemented!("WAL：截断日志未实现")
    }

    async fn purge(
        &mut self,
        _log_id: LogId<<TypeConfig as openraft::RaftTypeConfig>::NodeId>,
    ) -> Result<(), StorageError<<TypeConfig as openraft::RaftTypeConfig>::NodeId>> {
        unimplemented!("WAL：清理日志未实现")
    }
}
