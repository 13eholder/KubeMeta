//! OpenRaft 单 voter 运行集成。
//!
//! RaftLogStore（经节点级 SharedStorage 构造）、StateMachine、读写路径与诚实失败的
//! 网络适配已接入运行路径；文件快照的构建、接收与安装仍未实现，当前由
//! fresh-start + SnapshotPolicy::Never 保证不可达。

mod log_store;
mod net;
mod rocksdb;
mod snapshot;
mod state_machine;

use std::collections::BTreeSet;
use std::sync::Arc;

use log_store::RaftLogStore;
pub(crate) use log_store::SharedStorage;
use net::NetworkFactory;
use state_machine::StateMachine;
pub(crate) use state_machine::ViewReader;

/// 单组 Raft 与同源发布视图的读取句柄；clone 共享同一底层实例。
#[derive(Clone)]
pub(crate) struct RaftGroup {
    raft: openraft::Raft<TypeConfig>,
    view_reader: ViewReader,
}

impl RaftGroup {
    pub(crate) fn raft(&self) -> &openraft::Raft<TypeConfig> {
        &self.raft
    }

    pub(crate) fn reader(&self) -> &ViewReader {
        &self.view_reader
    }
}

use crate::command::{RaftCommand, RaftOutcome};

openraft::declare_raft_types!(
    pub(crate) TypeConfig:
        D = RaftCommand,
        R = RaftOutcome,
        NodeId = u64,
        Node = openraft::BasicNode,
        Entry = openraft::Entry<TypeConfig>,
        SnapshotData = tokio::fs::File,
        AsyncRuntime = openraft::TokioRuntime,
);

#[derive(Debug, thiserror::Error)]
pub enum RaftStartError {
    #[error(transparent)]
    Config(#[from] openraft::ConfigError),
    #[error(transparent)]
    New(#[from] openraft::error::Fatal<u64>),
    #[error(transparent)]
    Initialize(
        #[from]
        openraft::error::RaftError<
            u64,
            openraft::error::InitializeError<u64, openraft::BasicNode>,
        >,
    ),
    #[error(transparent)]
    LeaderWait(#[from] openraft::metrics::WaitError),
    #[error(transparent)]
    Linearizable(
        #[from]
        openraft::error::RaftError<
            u64,
            openraft::error::CheckIsLeaderError<u64, openraft::BasicNode>,
        >,
    ),
}

/// 构造单组 RaftGroup；尚未初始化单 voter 或等待就绪。
pub(crate) async fn create_raft(
    store_id: u64,
    region_id: u64,
    storage: &SharedStorage,
) -> Result<RaftGroup, RaftStartError> {
    let log_store: RaftLogStore = storage.log_store(region_id);
    let state_machine = StateMachine::new();
    let view_reader = state_machine.reader();
    // 关闭阈值触发，防止写满默认 5000 条后调用未实现的快照构造器。
    let config = openraft::Config {
        snapshot_policy: openraft::SnapshotPolicy::Never,
        ..openraft::Config::default()
    }
    .validate()?;
    let raft = openraft::Raft::new(
        store_id,
        Arc::new(config),
        NetworkFactory,
        log_store,
        state_machine,
    )
    .await?;
    Ok(RaftGroup { raft, view_reader })
}

/// 初始化单 voter，并等待 Leader 与线性读就绪。
pub(crate) async fn start_single_voter(
    group: &RaftGroup,
    member: u64,
) -> Result<(), RaftStartError> {
    let raft = group.raft();
    raft.initialize(BTreeSet::from([member])).await?;
    raft.wait(None)
        .current_leader(member, "single-voter leader")
        .await?;
    raft.ensure_linearizable().await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use bytes::Bytes;
    use openraft::storage::RaftStateMachine;
    use openraft::{CommittedLeaderId, Entry, EntryPayload, LogId};
    use tokio::time::Instant;

    use super::*;
    use crate::command::{
        CommandMeta, PutCommand, RangeCommand, RangeOption, TxnCommand, TxnFailure, TxnOption,
        TxnSuccess,
    };
    use crate::node::test_support::{configs, raft_group};
    use crate::node::{GlobalCtx, RegionMeta, StoreMeta};
    use crate::peer::Peer;

    /// 屏障按完整 LogId 比较：旧 leader 的高 index 视图仍须 fail-fast。
    #[tokio::test]
    #[should_panic(expected = "published view must not lag behind the linearizable read barrier")]
    async fn test_read_barrier_rejects_stale_leader_view() {
        let config = configs();
        let mut store_meta = StoreMeta::new(config.node.cluster_id, config.node.member_id);
        store_meta.add_region(
            1,
            RegionMeta::interval(
                Bytes::from_static(b"/registry/"),
                Bytes::from_static(b"/registry0"),
            ),
        );
        let ctx = Arc::new(GlobalCtx { config, store_meta });
        let mut group = raft_group().await;
        let live = Peer::new(1, Arc::clone(&ctx), group.clone());
        live.start().await.unwrap();
        let route = CommandMeta {
            cluster_id: 1,
            member_id: 1,
            region_id: 1,
        };
        let key = Bytes::from_static(b"/registry/pods/default/p");
        // 先经真实路径提交一条日志，屏障水位必然为 Some。
        live.txn(
            route,
            Instant::now() + Duration::from_secs(60),
            TxnCommand {
                key: key.clone(),
                option: TxnOption::IfModRevision(0),
                success: TxnSuccess::Put(PutCommand {
                    value: Bytes::from_static(b"v"),
                    lease_id: 0,
                }),
                failure: TxnFailure::ReadCurrent,
            },
        )
        .await
        .unwrap();

        // 仅在本模块测试中替换私有 reader，构造旧 leader 的高 index 视图。
        let mut stale = StateMachine::new();
        group.view_reader = stale.reader();
        stale
            .apply(vec![Entry {
                log_id: LogId::new(CommittedLeaderId::new(0, 1), 1_000),
                payload: EntryPayload::Blank,
            }])
            .await
            .unwrap();

        let peer = Peer::new(1, ctx, group);
        peer.range(
            route,
            Instant::now() + Duration::from_secs(60),
            RangeCommand::new(key, Bytes::new(), RangeOption::default()).unwrap(),
        )
        .await
        .unwrap();
    }
}
