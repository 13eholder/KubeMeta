//! OpenRaft 单 voter 运行集成：RaftGroup 创建、单 voter 启动、日志存储、
//! 状态机与网络适配。

mod log_store;
mod net;
mod snapshot;
mod state_machine;
pub(crate) mod wire;

use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use log_store::RaftLogStore;
pub(crate) use log_store::{LogStoreError, SharedStorage};
pub(crate) use net::NetworkFactory;
use openraft::ChangeMembers;
use openraft::metrics::RaftMetrics;
pub(crate) use snapshot::SnapshotManager;
#[cfg(test)]
pub(crate) use snapshot::SnapshotStore;
pub use snapshot::SnapshotStoreError;
use state_machine::StateMachine;
pub(crate) use state_machine::ViewReader;
use tokio::time::Instant;

use crate::command::{Peer, RaftCommand, RaftOutcome};
use crate::context::StoreMeta;
use crate::raft::state_machine::AppliedView;

openraft::declare_raft_types!(
pub(crate) TypeConfig:
    D = RaftCommand,
    R = RaftOutcome,
    NodeId = u64,
    Node = Peer,
    Entry = openraft::Entry<TypeConfig>,
    SnapshotData = snapshot::SnapshotFile,
    AsyncRuntime = openraft::TokioRuntime,
);

type RaftNode = openraft::Raft<TypeConfig>;

/// 单组 Raft 与同源发布视图的读取句柄；clone 共享同一底层实例。
#[derive(Clone)]
pub(crate) struct RaftGroup {
    raft: RaftNode,
    view_reader: ViewReader,
}

type ClientWriteReceipt =
    tokio::sync::oneshot::Receiver<openraft::raft::ClientWriteResult<TypeConfig>>;

impl RaftGroup {
    #[cfg(test)]
    pub(crate) fn raft_for_test(&self) -> &RaftNode {
        &self.raft
    }

    pub(crate) fn view(&self) -> Arc<AppliedView> {
        self.view_reader.load()
    }

    pub(crate) fn metrics(&self) -> RaftMetrics<u64, Peer> {
        self.raft.metrics().borrow().clone()
    }

    pub(crate) async fn is_initialized(&self) -> Result<bool, openraft::error::Fatal<u64>> {
        self.raft.is_initialized().await
    }

    pub(crate) async fn client_write_ff(
        &self,
        command: RaftCommand,
    ) -> Result<ClientWriteReceipt, openraft::error::Fatal<u64>> {
        self.raft.client_write_ff(command).await
    }

    pub(crate) async fn vote(
        &self,
        rpc: openraft::raft::VoteRequest<u64>,
    ) -> Result<openraft::raft::VoteResponse<u64>, openraft::error::RaftError<u64>> {
        self.raft.vote(rpc).await
    }

    pub(crate) async fn append_entries(
        &self,
        rpc: openraft::raft::AppendEntriesRequest<TypeConfig>,
    ) -> Result<openraft::raft::AppendEntriesResponse<u64>, openraft::error::RaftError<u64>> {
        self.raft.append_entries(rpc).await
    }

    pub(crate) async fn install_snapshot(
        &self,
        rpc: openraft::raft::InstallSnapshotRequest<TypeConfig>,
    ) -> Result<
        openraft::raft::InstallSnapshotResponse<u64>,
        openraft::error::RaftError<u64, openraft::error::InstallSnapshotError>,
    > {
        self.raft.install_snapshot(rpc).await
    }

    pub(crate) async fn shutdown(&self) {
        self.raft
            .shutdown()
            .await
            .expect("OpenRaft 0.9.25 shutdown always returns Ok");
    }

    pub(crate) async fn core_stop_reason(&self) -> Option<openraft::error::Fatal<u64>> {
        if let Err(fatal) = &self.metrics().running_state {
            return Some(fatal.clone());
        }
        self.raft.is_initialized().await.err()
    }
}

#[derive(Debug, thiserror::Error)]
pub enum RaftStartError {
    #[error(transparent)]
    Config(#[from] openraft::ConfigError),
    #[error(transparent)]
    New(#[from] openraft::error::Fatal<u64>),
    #[error(transparent)]
    Initialize(
        #[from] openraft::error::RaftError<u64, openraft::error::InitializeError<u64, Peer>>,
    ),
    #[error(transparent)]
    LeaderWait(#[from] openraft::metrics::WaitError),
    #[error(transparent)]
    Linearizable(
        #[from] openraft::error::RaftError<u64, openraft::error::CheckIsLeaderError<u64, Peer>>,
    ),
    #[error("add learner {peer_id}")]
    AddLearner {
        peer_id: u64,
        #[source]
        source: openraft::error::RaftError<u64, openraft::error::ClientWriteError<u64, Peer>>,
    },
    #[error("change membership")]
    ChangeMembership {
        #[source]
        source: openraft::error::RaftError<u64, openraft::error::ClientWriteError<u64, Peer>>,
    },
    #[error("wait for learner {peer_id} to catch up")]
    CatchUp {
        peer_id: u64,
        #[source]
        source: openraft::metrics::WaitError,
    },
    #[error("membership for {peer_id} did not converge before the deadline")]
    MembershipWait {
        peer_id: u64,
        #[source]
        source: openraft::metrics::WaitError,
    },
    #[error("raft startup for {peer_id} exceeded its deadline")]
    Deadline { peer_id: u64 },
    #[error("snapshot store")]
    SnapshotStore {
        #[source]
        source: SnapshotStoreError,
    },
}

const MAX_IN_SNAPSHOT_LOG_TO_KEEP: u64 = 1000;

#[derive(Debug, thiserror::Error)]
pub(crate) enum StorageOpenError {
    #[error("open rocksdb storage")]
    RocksDb(#[from] kubemeta_rocksdb::Error),
    #[error("persisted store metadata")]
    Metadata(#[from] LogStoreError),
    #[error("open snapshot inventory")]
    Snapshots(#[from] SnapshotStoreError),
}

pub(crate) fn open_storage(
    data_dir: &Path,
    snap_dir: &Path,
) -> Result<(SharedStorage, SnapshotManager, Option<StoreMeta>), StorageOpenError> {
    let storage = SharedStorage::open(data_dir)?;
    let meta = storage.load_meta()?;
    let snapshots = SnapshotManager::open(
        snap_dir.to_path_buf(),
        meta.as_ref().map(StoreMeta::regions),
    )?;
    Ok((storage, snapshots, meta))
}

/// 构造单组 RaftGroup。
pub(crate) async fn create_raft(
    peer_id: u64,
    region_id: u64,
    cluster_id: u64,
    snapshot_manager: &SnapshotManager,
    raft_config: &crate::config::RaftConfig,
    storage: &SharedStorage,
    scheduler: &crate::context::SchedulerHandle,
) -> Result<RaftGroup, RaftStartError> {
    let log_store: RaftLogStore = storage.log_store(region_id);
    let snapshot_store = snapshot_manager
        .create_store(region_id)
        .await
        .map_err(|source| RaftStartError::SnapshotStore { source })?;
    let state_machine = StateMachine::new(snapshot_store);
    let view_reader = state_machine.reader();
    let config = openraft::Config {
        snapshot_policy: openraft::SnapshotPolicy::LogsSinceLast(raft_config.snapshot_logs),
        snapshot_max_chunk_size: raft_config.snapshot_chunk_bytes as u64,
        max_in_snapshot_log_to_keep: MAX_IN_SNAPSHOT_LOG_TO_KEEP,
        max_payload_entries: raft_config.max_payload_entries as u64,
        install_snapshot_timeout: raft_config.install_snapshot_timeout_ms,
        ..openraft::Config::default()
    }
    .validate()?;
    let network = NetworkFactory::new(cluster_id, region_id, peer_id, scheduler.addresses.clone());
    let raft =
        openraft::Raft::new(peer_id, Arc::new(config), network, log_store, state_machine).await?;
    Ok(RaftGroup { raft, view_reader })
}

fn remaining(deadline: Instant) -> Duration {
    deadline.saturating_duration_since(Instant::now())
}

fn membership_complete(metrics: &RaftMetrics<u64, Peer>, expected: &BTreeMap<u64, Peer>) -> bool {
    let membership = metrics.membership_config.membership();
    membership.get_joint_config().len() == 1
        && membership.get_joint_config()[0].iter().eq(expected.keys())
        && membership.nodes().eq(expected.iter())
}

fn membership_applied(
    group: &RaftGroup,
    metrics: &RaftMetrics<u64, Peer>,
    expected: &BTreeMap<u64, Peer>,
) -> bool {
    let target = *metrics.membership_config.log_id();
    membership_complete(metrics, expected)
        && target.is_some()
        && metrics.last_applied >= target
        && group.view().last_applied() >= target
}

fn startup_timeout(peer_id: u64) -> RaftStartError {
    RaftStartError::Deadline { peer_id }
}

pub(crate) async fn start_bootstrap(
    group: &RaftGroup,
    self_id: u64,
    peers: &BTreeMap<u64, Peer>,
    deadline: Instant,
) -> Result<(), RaftStartError> {
    if Instant::now() >= deadline {
        return Err(startup_timeout(self_id));
    }
    let result = tokio::time::timeout_at(deadline, async {
        let raft = &group.raft;
        let self_node = peers.get(&self_id).expect(
            "bootstrap peers must carry the local peer; enforced when describing the region",
        );
        raft.initialize(BTreeMap::from([(self_id, self_node.clone())]))
            .await?;
        raft.wait(Some(remaining(deadline)))
            .current_leader(self_id, "bootstrap leader")
            .await?;

        if peers.len() > 1 {
            for (&peer_id, node) in peers {
                if peer_id != self_id {
                    raft.add_learner(peer_id, node.clone(), false)
                        .await
                        .map_err(|source| RaftStartError::AddLearner { peer_id, source })?;
                }
            }
            let target = raft.metrics().borrow().last_log_index;
            for &peer_id in peers.keys().filter(|&&peer_id| peer_id != self_id) {
                raft.wait(Some(remaining(deadline)))
                    .metrics(
                        |m| {
                            m.replication
                                .as_ref()
                                .and_then(|progress| progress.get(&peer_id))
                                .and_then(|matched| matched.as_ref())
                                .is_some_and(|log| target.is_none_or(|index| log.index >= index))
                        },
                        "bootstrap learner catch-up",
                    )
                    .await
                    .map_err(|source| RaftStartError::CatchUp { peer_id, source })?;
            }

            let voters = peers.keys().copied().collect::<BTreeSet<_>>();
            raft.change_membership(ChangeMembers::ReplaceAllVoters(voters), false)
                .await
                .map_err(|source| RaftStartError::ChangeMembership { source })?;
        }

        raft.wait(Some(remaining(deadline)))
            .metrics(
                |m| membership_applied(group, m, peers),
                "bootstrap final membership",
            )
            .await
            .map_err(|source| RaftStartError::MembershipWait {
                peer_id: self_id,
                source,
            })?;
        raft.ensure_linearizable().await?;
        Ok(())
    })
    .await;
    match result {
        Ok(result) => result,
        Err(_) => Err(startup_timeout(self_id)),
    }
}

pub(crate) async fn start_join(
    group: &RaftGroup,
    self_id: u64,
    expected_peers: &BTreeMap<u64, Peer>,
    deadline: Instant,
) -> Result<(), RaftStartError> {
    if Instant::now() >= deadline {
        return Err(startup_timeout(self_id));
    }
    let result = tokio::time::timeout_at(deadline, async {
        let raft = &group.raft;
        raft.wait(Some(remaining(deadline)))
            .metrics(|m| m.current_leader.is_some(), "join leader")
            .await?;
        raft.wait(Some(remaining(deadline)))
            .metrics(
                |m| m.current_leader.is_some() && membership_applied(group, m, expected_peers),
                "join final membership",
            )
            .await
            .map_err(|source| RaftStartError::MembershipWait {
                peer_id: self_id,
                source,
            })?;
        Ok(())
    })
    .await;
    match result {
        Ok(result) => result,
        Err(_) => Err(startup_timeout(self_id)),
    }
}

#[cfg(test)]
#[path = "../tests/unit/raft.rs"]
mod tests;
