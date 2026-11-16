use std::collections::BTreeMap;
use std::num::NonZeroU32;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use bytes::Bytes;
use openraft::error::ClientWriteError;
use openraft::metrics::RaftMetrics;
use tokio::sync::{Semaphore, watch};
use tokio::time::{Instant, sleep_until, timeout_at};

use crate::command::{
    ExecutionError, KeyInterval, KeyRange, OutcomeUnknownCause, Peer as CommandPeer, RaftCommand,
    RaftOutcome, RangeCommand, RangeOutcome, Region, RegionContext, RegionHeartbeat, TxnCommand,
    TxnOutcome,
};
use crate::context::{NodeContext, StoreMeta};
use crate::raft::{RaftGroup, RaftStartError, start_bootstrap, start_wait_ready};

const MAX_REVISION_REPLACEMENTS: u8 = 3;

#[derive(Clone)]
pub(crate) struct Peer {
    region_id: u64,
    peer_id: u64,
    ctx: Arc<NodeContext>,
    raft_group: RaftGroup,
    permits: Arc<Semaphore>,
    closed: Arc<AtomicBool>,
}

impl Peer {
    pub(crate) fn new(
        peer_id: u64,
        region_id: u64,
        ctx: Arc<NodeContext>,
        raft_group: RaftGroup,
    ) -> Self {
        let permits = Arc::new(Semaphore::new(ctx.config.node.admission_permits.get()));
        let peer = Self {
            region_id,
            peer_id,
            ctx,
            raft_group,
            permits,
            closed: Arc::new(AtomicBool::new(false)),
        };
        assert!(
            peer.ctx.store_meta.regions().contains_key(&peer.region_id),
            "peer region {region_id} missing from shared store meta"
        );
        peer.assert_identity(&peer.ctx.store_meta);
        peer
    }

    pub(crate) async fn start(&self, deadline: Instant) -> Result<(), RaftStartError> {
        let peers = self
            .region_meta()
            .peers
            .iter()
            .map(|peer| (peer.peer_id, *peer))
            .collect::<BTreeMap<_, _>>();
        let initialized = tokio::time::timeout_at(deadline, self.raft_group.is_initialized())
            .await
            .map_err(|_| RaftStartError::Deadline {
                peer_id: self.peer_id,
            })??;
        if !initialized && self.is_bootstrap_leader() {
            start_bootstrap(&self.raft_group, self.peer_id, &peers, deadline).await?;
        } else {
            start_wait_ready(&self.raft_group, self.peer_id, &peers, deadline).await?;
        }
        self.assert_identity(&self.ctx.store_meta);
        Ok(())
    }

    fn is_bootstrap_leader(&self) -> bool {
        self.region_meta()
            .peers
            .first()
            .is_some_and(|peer| peer.peer_id == self.peer_id)
    }

    pub(crate) fn close(&self) {
        self.closed.store(true, Ordering::Release);
    }

    pub(crate) async fn stop(&self) -> Result<(), openraft::error::Fatal<u64>> {
        self.close();
        self.raft_group.shutdown().await;
        match self.core_stop_reason().await {
            None | Some(openraft::error::Fatal::Stopped) => Ok(()),
            Some(source) => Err(source),
        }
    }

    pub(crate) async fn core_stop_reason(&self) -> Option<openraft::error::Fatal<u64>> {
        self.raft_group.core_stop_reason().await
    }

    pub(crate) fn metrics_watch(&self) -> watch::Receiver<RaftMetrics<u64, CommandPeer>> {
        self.raft_group.metrics_watch()
    }

    pub(crate) fn assert_membership(&self) {
        let expected = &self.region_meta().peers;
        let view = self.raft_group.view();
        let membership = view.membership().membership();
        assert!(
            membership.get_joint_config().len() == 1
                && membership.get_joint_config()[0]
                    .iter()
                    .copied()
                    .eq(expected.iter().map(|peer| peer.peer_id))
                && membership
                    .nodes()
                    .map(|(&id, node)| (id, *node))
                    .eq(expected.iter().map(|peer| (peer.peer_id, *peer))),
            "region {} formed membership {:?} does not match the described peers {:?}",
            self.region_id,
            membership,
            expected
        );
    }

    #[cfg(test)]
    pub(crate) fn raft_group_for_test(&self) -> &RaftGroup {
        &self.raft_group
    }

    pub(crate) async fn vote(
        &self,
        rpc: openraft::raft::VoteRequest<u64>,
    ) -> Result<openraft::raft::VoteResponse<u64>, openraft::error::RaftError<u64>> {
        self.raft_group.vote(rpc).await
    }

    pub(crate) async fn append_entries(
        &self,
        rpc: openraft::raft::AppendEntriesRequest<crate::raft::TypeConfig>,
    ) -> Result<openraft::raft::AppendEntriesResponse<u64>, openraft::error::RaftError<u64>> {
        self.raft_group.append_entries(rpc).await
    }

    pub(crate) async fn install_snapshot(
        &self,
        rpc: openraft::raft::InstallSnapshotRequest<crate::raft::TypeConfig>,
    ) -> Result<
        openraft::raft::InstallSnapshotResponse<u64>,
        openraft::error::RaftError<u64, openraft::error::InstallSnapshotError>,
    > {
        self.raft_group.install_snapshot(rpc).await
    }

    pub(crate) fn region_id(&self) -> u64 {
        self.region_id
    }

    pub(crate) fn assert_identity(&self, store_meta: &StoreMeta) {
        let described_peer_id = store_meta.local_peer(self.region_id).peer_id;
        let metrics = self.raft_group.metrics();
        let raft_node_id = metrics.id;
        assert!(
            described_peer_id == self.peer_id && self.peer_id == raft_node_id,
            "peer identity mismatch for region {}: described peer {described_peer_id}, peer {}, raft {raft_node_id}",
            self.region_id,
            self.peer_id,
        );
        let membership = metrics.membership_config.membership();
        let peers = &store_meta.regions()[&self.region_id].peers;
        for (&peer_id, node) in membership.nodes() {
            let index = peers
                .binary_search_by_key(&peer_id, |peer| peer.peer_id)
                .expect("raft member must have a persisted peer description");
            assert_eq!(
                *node, peers[index],
                "raft member must preserve its peer/store identity"
            );
        }
        assert!(
            membership
                .voter_ids()
                .all(|id| membership.get_node(&id).is_some()),
            "raft voters require peer/store identities"
        );
    }

    pub(crate) fn heartbeat_snapshot(&self) -> RegionHeartbeat {
        let metrics = self.raft_group.metrics();
        let view = self.raft_group.view();
        let peers: Vec<CommandPeer> = view
            .membership()
            .nodes()
            .map(|(&peer_id, node)| {
                assert_eq!(
                    peer_id, node.peer_id,
                    "raft membership key must match its peer identity"
                );
                *node
            })
            .collect();
        let leader_store_id = metrics.current_leader.and_then(|leader| {
            view.membership()
                .nodes()
                .find(|(peer_id, _)| **peer_id == leader)
                .map(|(_, node)| node.store_id)
        });
        assert!(
            metrics.current_leader != Some(self.peer_id) || leader_store_id.is_some(),
            "leader peer {} must map to a store in the formed membership",
            self.peer_id
        );
        let (start_key, end_key) = self.region_bounds();
        RegionHeartbeat {
            region_id: self.region_id,
            store_id: self.ctx.store_meta.store_id,
            start_key: start_key.clone(),
            end_key: end_key.clone(),
            peer_id: self.peer_id,
            epoch: self.region_meta().epoch,
            peers,
            watermark: view.watermark(),
            leader_id: metrics.current_leader,
            leader_store_id,
            leader_term: metrics.current_term,
        }
    }

    fn region_meta(&self) -> &Region {
        self.ctx
            .store_meta
            .regions()
            .get(&self.region_id)
            .expect("peer region must be described; enforced at construction")
    }

    fn region_bounds(&self) -> (&Bytes, &Bytes) {
        let region = self.region_meta();
        (&region.range.start_key, &region.range.end_key)
    }

    fn ensure_point_in_region(&self, key: &Bytes) -> Result<(), ExecutionError> {
        let (start, end) = self.region_bounds();
        if key < start || key >= end {
            return Err(ExecutionError::KeyOutOfRegion);
        }
        Ok(())
    }

    fn ensure_range_in_region(&self, full: &KeyRange) -> Result<(), ExecutionError> {
        match full {
            KeyRange::PointKey(key) => self.ensure_point_in_region(key),
            KeyRange::Interval(KeyInterval {
                start_key: range_start,
                end_key: Some(range_end),
            }) => {
                let (start, end) = self.region_bounds();
                if range_start < start || range_end > end {
                    return Err(ExecutionError::KeyOutOfRegion);
                }
                Ok(())
            }
            KeyRange::Interval(KeyInterval { end_key: None, .. }) => {
                Err(ExecutionError::KeyOutOfRegion)
            }
        }
    }

    async fn acquire_permit(
        &self,
        deadline: Instant,
    ) -> Result<tokio::sync::OwnedSemaphorePermit, Arc<str>> {
        tokio::select! {
            biased;
            result = Arc::clone(&self.permits).acquire_owned() => {
                result.map_err(|_| Arc::from("admission permit semaphore is closed"))
            }
            _ = sleep_until(deadline) => Err(Arc::from("deadline expired awaiting admission permit")),
        }
    }

    pub(crate) async fn txn(
        &self,
        route: RegionContext,
        deadline: Instant,
        command: TxnCommand,
    ) -> Result<TxnOutcome, ExecutionError> {
        if route.region_id != self.region_id {
            return Err(ExecutionError::RegionMismatch {
                requested_region_id: route.region_id,
                actual_region_id: self.region_id,
            });
        }
        self.ensure_point_in_region(&command.key)?;
        if self.closed.load(Ordering::Acquire) {
            return Err(not_admitted("peer execution is closed to new admissions"));
        }
        let _permit = self.acquire_permit(deadline).await.map_err(not_admitted)?;

        for attempt in 0..=MAX_REVISION_REPLACEMENTS {
            if self.closed.load(Ordering::Acquire) {
                return Err(not_admitted("peer closed before Raft admission"));
            }
            if Instant::now() >= deadline {
                return Err(not_admitted("deadline expired before Raft admission"));
            }
            let min_revision = self.raft_group.view().watermark();
            let allocation = self
                .ctx
                .scheduler
                .allocate_revision(NonZeroU32::MIN, min_revision, deadline)
                .await
                .map_err(|error| not_admitted(error.to_string()))?;
            self.ensure_local_leader()?;
            if self.closed.load(Ordering::Acquire) {
                return Err(not_admitted("peer closed before Raft admission"));
            }
            let receiver = match timeout_at(
                deadline,
                self.raft_group.client_write_ff(RaftCommand::Txn {
                    revision: allocation.first_revision,
                    command: command.clone(),
                }),
            )
            .await
            {
                Ok(Ok(receiver)) => receiver,
                Ok(Err(error)) => return Err(not_admitted(error.to_string())),
                Err(_) => return Err(not_admitted("deadline expired awaiting raft admission")),
            };

            let response = tokio::select! {
                biased;
                result = receiver => match result {
                    Ok(Ok(response)) => response,
                    Ok(Err(error)) => return Err(write_client_error(error)),
                    Err(_) => {
                        return Err(ExecutionError::OutcomeUnknown {
                            cause: OutcomeUnknownCause::ReplyLost,
                            leader_peer_id: None,
                            leader_store_id: None,
                        });
                    }
                },
                _ = sleep_until(deadline) => {
                    return Err(ExecutionError::OutcomeUnknown {
                        cause: OutcomeUnknownCause::Timeout,
                        leader_peer_id: None,
                        leader_store_id: None,
                    });
                }
            };
            match response.data {
                RaftOutcome::Txn(outcome) => return Ok(outcome),
                RaftOutcome::RevisionReject { watermark } => {
                    if attempt >= MAX_REVISION_REPLACEMENTS {
                        return Err(not_admitted(format!(
                            "revision rejected at watermark {watermark} after {MAX_REVISION_REPLACEMENTS} replacements"
                        )));
                    }
                }
                RaftOutcome::Advance { .. } | RaftOutcome::None => {
                    panic!("txn entry must produce a txn outcome")
                }
            }
        }
        unreachable!("txn replacement loop exits via return")
    }

    pub(crate) async fn range(
        &self,
        route: RegionContext,
        deadline: Instant,
        command: RangeCommand,
    ) -> Result<RangeOutcome, ExecutionError> {
        if route.region_id != self.region_id {
            return Err(ExecutionError::RegionMismatch {
                requested_region_id: route.region_id,
                actual_region_id: self.region_id,
            });
        }
        self.ensure_range_in_region(command.range().full())?;
        if self.closed.load(Ordering::Acquire) {
            return Err(read_unavailable(
                "peer execution is closed to new admissions",
            ));
        }
        let _permit = self
            .acquire_permit(deadline)
            .await
            .map_err(read_unavailable)?;

        let min_revision = self.raft_group.view().watermark();
        let current_revision = self
            .ctx
            .scheduler
            .peek_revision(min_revision, deadline)
            .await
            .map_err(|error| read_unavailable(error.to_string()))?;
        let requested_revision = command.option().at_revision;
        if requested_revision > current_revision {
            return Err(ExecutionError::FutureRevision {
                requested_revision,
                current_revision,
            });
        }
        let target = if requested_revision == 0 {
            current_revision
        } else {
            requested_revision
        };
        let mut view = self.raft_group.view();
        if target > 0 && view.watermark() < target {
            let metrics = self.raft_group.metrics();
            if metrics.current_leader != Some(self.peer_id) {
                return Err(self.not_leader_from_metrics(&metrics));
            }
            if self.closed.load(Ordering::Acquire) {
                return Err(read_unavailable("peer closed before read barrier"));
            }
            let receiver = match timeout_at(
                deadline,
                self.raft_group
                    .client_write_ff(RaftCommand::Advance { revision: target }),
            )
            .await
            {
                Ok(Ok(receiver)) => receiver,
                Ok(Err(error)) => return Err(read_unavailable(error.to_string())),
                Err(_) => return Err(read_unavailable("deadline expired awaiting read barrier")),
            };
            let response = tokio::select! {
                biased;
                result = receiver => match result {
                    Ok(Ok(response)) => response,
                    Ok(Err(error)) => return Err(read_client_error(error)),
                    Err(_) => return Err(read_unavailable("advance reply lost")),
                },
                _ = sleep_until(deadline) => {
                    return Err(read_unavailable("deadline expired awaiting read barrier"));
                }
            };
            let log_id = response.log_id;
            let watermark = match response.data {
                RaftOutcome::Advance { watermark } => watermark,
                RaftOutcome::Txn(_) | RaftOutcome::RevisionReject { .. } | RaftOutcome::None => {
                    panic!("advance entry must produce an advance outcome")
                }
            };
            assert!(
                watermark >= target,
                "successful advance outcome must cover its requested revision"
            );
            view = self.raft_group.view();
            assert!(
                view.last_applied().is_some_and(|log| log >= log_id),
                "published view must include the complete advance LogId"
            );
            assert!(
                view.watermark() >= target,
                "published view must cover the successful advance target"
            );
        }
        Ok(view.range(&command, target, current_revision))
    }

    fn not_leader_from_metrics(&self, metrics: &RaftMetrics<u64, CommandPeer>) -> ExecutionError {
        let leader_store_id = metrics.current_leader.and_then(|leader| {
            metrics
                .membership_config
                .nodes()
                .find(|(peer_id, _)| **peer_id == leader)
                .map(|(_, node)| node.store_id)
        });
        ExecutionError::NotLeader {
            leader_peer_id: metrics.current_leader,
            leader_store_id,
        }
    }

    fn ensure_local_leader(&self) -> Result<(), ExecutionError> {
        let metrics = self.raft_group.metrics();
        if metrics.current_leader != Some(self.peer_id) {
            return Err(self.not_leader_from_metrics(&metrics));
        }
        Ok(())
    }
}

fn write_client_error(error: ClientWriteError<u64, CommandPeer>) -> ExecutionError {
    match error {
        ClientWriteError::ForwardToLeader(forward) => ExecutionError::OutcomeUnknown {
            cause: OutcomeUnknownCause::ForwardToLeader,
            leader_peer_id: forward.leader_id,
            leader_store_id: forward.leader_node.map(|node| node.store_id),
        },
        error => not_admitted(error.to_string()),
    }
}

fn read_client_error(error: ClientWriteError<u64, CommandPeer>) -> ExecutionError {
    match error {
        ClientWriteError::ForwardToLeader(forward) => ExecutionError::NotLeader {
            leader_peer_id: forward.leader_id,
            leader_store_id: forward.leader_node.map(|node| node.store_id),
        },
        error => read_unavailable(error.to_string()),
    }
}

fn not_admitted(diagnostic: impl Into<Arc<str>>) -> ExecutionError {
    ExecutionError::NotAdmitted {
        diagnostic: Some(diagnostic.into()),
    }
}

fn read_unavailable(diagnostic: impl Into<Arc<str>>) -> ExecutionError {
    ExecutionError::ReadUnavailable {
        diagnostic: Some(diagnostic.into()),
    }
}

#[cfg(test)]
#[path = "../tests/unit/peer.rs"]
mod tests;
