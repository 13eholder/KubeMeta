//! Peer：可 Clone 的 Region 执行句柄。
//!
//! `RaftGroup`/`GlobalCtx` 共享同一底层，clone 即取用；
//! admission Semaphore 由构造时按共享 Config 的容量自建，同组 clone 共享。
//! 写路径的 raft 回执由不可取消的完成任务持有 admission permit 至其终结：
//! openraft 内部通道无界且消费不检查 receiver 存活，请求任务取消只停止等待，
//! 不得提前释放 permit。读屏障由独立完成任务持有 permit 至其终结，
//! 随结果转交请求任务后继续覆盖同步扫描全程。

use std::sync::Arc;

use bytes::Bytes;
use tokio::sync::{Semaphore, oneshot};
use tokio::time::{Instant, sleep_until};

use crate::command::{
    CommandMeta, KeyRange, RaftCommand, RaftOutcome, RangeCommand, RangeOutcome, RegionEpoch,
    TxnCommand, TxnOutcome,
};
use crate::node::{GlobalCtx, HeartbeatSnapshot, RegionMeta, StoreMeta};
use crate::raft::{RaftGroup, RaftStartError, start_single_voter};

/// 写提议结果未知的真实分类；在发生处捕获。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OutcomeUnknownCause {
    /// 等待回执/转交超过 deadline，未获得任何结果。
    Timeout,
    /// 回执通道在送达结果前丢失。
    ReplyLost,
}

impl std::fmt::Display for OutcomeUnknownCause {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Timeout => "timeout",
            Self::ReplyLost => "reply lost",
        })
    }
}

#[derive(Debug, thiserror::Error, Clone, PartialEq, Eq)]
pub enum PeerError {
    /// 本组当前不可用：等待 admission permit、raft admission 或读屏障失败；
    /// 已知的底层诊断在发生处最小保留，无法获知时为 `None`。
    #[error("peer is unavailable{}", .diagnostic.as_deref().map(|diagnostic| format!(": {diagnostic}")).unwrap_or_default())]
    Unavailable { diagnostic: Option<Arc<str>> },
    /// 写提议结果未知；cause 来自真实发生点。
    #[error("raft proposal result is unknown (cause: {cause})")]
    OutcomeUnknown { cause: OutcomeUnknownCause },
    /// 请求的 revision 高于当前发布视图；保留真实请求/当前值。
    #[error("etcdserver: mvcc: required revision is a future revision")]
    FutureRevision {
        requested_revision: i64,
        current_revision: i64,
    },
    /// 请求路由的 Region 与本组不符；仅比较 region_id，发生在范围/permit 之前。
    #[error("requested region {requested_region_id} does not match peer region {actual_region_id}")]
    RegionMismatch {
        requested_region_id: u64,
        actual_region_id: u64,
    },
    /// Region ID 在注册表中的精确 miss。
    #[error("region {region_id} is not described")]
    RegionNotFound { region_id: u64 },
    /// 请求 epoch 与不可变 Region 描述不符；保留真实 requested/current 领域值。
    #[error(
        "region {region_id} epoch mismatch: requested version {} conf_ver {}, current version {} conf_ver {}",
        .requested_epoch.version,
        .requested_epoch.conf_ver,
        .current_epoch.version,
        .current_epoch.conf_ver
    )]
    EpochMismatch {
        region_id: u64,
        requested_epoch: RegionEpoch,
        current_epoch: RegionEpoch,
    },
    #[error("key is out of the region key range")]
    KeyOutOfRegion,
}

/// Region 执行句柄；admission permit per-Region，clone 共享。
#[derive(Clone)]
pub(crate) struct Peer {
    region_id: u64,
    peer_id: u64,
    /// 共享节点上下文。
    ctx: Arc<GlobalCtx>,
    raft_group: RaftGroup,
    permits: Arc<Semaphore>,
}

impl Peer {
    /// 构造 Region 执行句柄；permit 容量取自共享 Config，自建本组
    /// Semaphore。
    pub(crate) fn new(
        peer_id: u64,
        region_id: u64,
        ctx: Arc<GlobalCtx>,
        raft_group: RaftGroup,
    ) -> Self {
        let permits = Arc::new(Semaphore::new(ctx.config.node.admission_permits));
        let peer = Self {
            region_id,
            peer_id,
            ctx,
            raft_group,
            permits,
        };
        // 实例 Region 必须已在共享 StoreMeta 中描述；缺失属于装配
        // 不变量破坏，直接 fail-fast。
        assert!(
            peer.ctx.store_meta.regions().contains_key(&peer.region_id),
            "peer region {region_id} missing from shared store meta"
        );
        peer.assert_identity(&peer.ctx.store_meta);
        peer
    }

    /// 初始化内部 Raft 的单 voter，并等待 Leader 与线性读就绪。
    pub(crate) async fn start(&self) -> Result<(), RaftStartError> {
        start_single_voter(&self.raft_group, self.peer_id).await?;
        self.assert_identity(&self.ctx.store_meta);
        Ok(())
    }

    /// 本组 Region ID。
    pub(crate) fn region_id(&self) -> u64 {
        self.region_id
    }

    pub(crate) fn assert_identity(&self, store_meta: &StoreMeta) {
        let described_peer_id = store_meta
            .regions()
            .get(&self.region_id)
            .expect("asserted store meta must describe the peer region")
            .peer_id;
        let raft_node_id = self.raft_node_id();
        assert!(
            described_peer_id == self.peer_id && self.peer_id == raft_node_id,
            "peer identity mismatch for region {}: described peer {described_peer_id}, peer {}, raft {raft_node_id}",
            self.region_id,
            self.peer_id
        );
    }

    pub(crate) fn heartbeat_snapshot(&self) -> HeartbeatSnapshot {
        let metrics = self.raft_group.raft().metrics();
        let metrics = metrics.borrow();
        let watermark = self
            .raft_group
            .reader()
            .load()
            .last_applied()
            .map_or(0, |log| log.index as i64);
        HeartbeatSnapshot {
            region_id: self.region_id,
            peer_id: self.peer_id,
            epoch: self.region_meta().epoch,
            leader_id: metrics.current_leader,
            leader_term: metrics.current_term,
            watermark,
            leader_last_log_index: metrics.last_log_index,
        }
    }

    fn raft_node_id(&self) -> u64 {
        self.raft_group.raft().metrics().borrow().id
    }

    fn region_meta(&self) -> &RegionMeta {
        self.ctx
            .store_meta
            .regions()
            .get(&self.region_id)
            .expect("peer region must be described; enforced at construction")
    }

    /// 本组描述的有限边界 [start, end)；描述存在性在构造时校验，
    /// 共享后元数据不可变。
    fn region_bounds(&self) -> (&Bytes, &Bytes) {
        let region = self.region_meta();
        let KeyRange::Interval {
            start,
            end: Some(end),
        } = &region.key_range
        else {
            unreachable!("region descriptor must be a bounded interval")
        };
        (start, end)
    }

    /// 范围门禁（点）：start <= key < end；检查先于 admission。
    fn ensure_point_in_region(&self, key: &Bytes) -> Result<(), PeerError> {
        let (start, end) = self.region_bounds();
        if key < start || key >= end {
            return Err(PeerError::KeyOutOfRegion);
        }
        Ok(())
    }

    /// 范围门禁（区间）：完整包含于 start..end；无上界区间不可能
    /// 落在有限 Region 内。
    fn ensure_range_in_region(&self, full: &KeyRange) -> Result<(), PeerError> {
        match full {
            KeyRange::Point(key) => self.ensure_point_in_region(key),
            KeyRange::Interval {
                start: range_start,
                end: Some(range_end),
            } => {
                let (start, end) = self.region_bounds();
                if range_start < start || range_end > end {
                    return Err(PeerError::KeyOutOfRegion);
                }
                Ok(())
            }
            KeyRange::Interval { end: None, .. } => Err(PeerError::KeyOutOfRegion),
        }
    }

    /// 写路径：permit 与 admission 各占同一 deadline 的一段；
    /// admission 成功后立即转交完成任务，请求任务只等待转交结果。
    pub(crate) async fn txn(
        &self,
        route: CommandMeta,
        deadline: Instant,
        command: TxnCommand,
    ) -> Result<TxnOutcome, PeerError> {
        if route.region_id != self.region_id {
            return Err(PeerError::RegionMismatch {
                requested_region_id: route.region_id,
                actual_region_id: self.region_id,
            });
        }
        self.ensure_point_in_region(&command.key)?;

        let permit = tokio::select! {
            biased;
            result = Arc::clone(&self.permits).acquire_owned() => {
                result.map_err(|_| PeerError::Unavailable {
                    diagnostic: Some("admission permit semaphore is closed".into()),
                })?
            }
            _ = sleep_until(deadline) => {
                return Err(PeerError::Unavailable {
                    diagnostic: Some("deadline expired awaiting admission permit".into()),
                });
            }
        };

        let receiver = tokio::select! {
            biased;
            result = self.raft_group.raft().client_write_ff(RaftCommand::Txn(command)) => {
                result.map_err(|error| PeerError::Unavailable {
                    diagnostic: Some(error.to_string().into()),
                })?
            }
            _ = sleep_until(deadline) => {
                return Err(PeerError::Unavailable {
                    diagnostic: Some("deadline expired awaiting raft admission".into()),
                });
            }
        };

        // client_write_ff 成功后到 spawn 之间不能出现任何 await。这时提案
        // 已进入 Raft 队列、回执通道已建立，但 permit 还没转给完成任务；
        // 若在这个窗口请求任务被取消，permit 会被直接归还，而队列里的
        // 提案仍在占用 admission 容量——上限失真。转交由纯同步代码完成。
        let (handoff, handoff_rx) = oneshot::channel();
        tokio::spawn(async move {
            // 三分支：回执通道丢失不可区分已提交与否；内层拒绝可安全重试——
            // 单 voter 普通 Txn 下拒绝发生在追加前，未入队。
            let response = match receiver.await {
                Err(_) => Err(PeerError::OutcomeUnknown {
                    cause: OutcomeUnknownCause::ReplyLost,
                }),
                Ok(Err(rejected)) => Err(PeerError::Unavailable {
                    diagnostic: Some(rejected.to_string().into()),
                }),
                Ok(Ok(response)) => match response.data {
                    RaftOutcome::Txn(outcome) => Ok(outcome),
                    RaftOutcome::None => panic!("txn entry must produce a txn outcome"),
                },
            };
            let _ = handoff.send(response);
            drop(permit);
        });

        tokio::select! {
            biased;
            result = handoff_rx => result.map_err(|_| PeerError::OutcomeUnknown {
                cause: OutcomeUnknownCause::ReplyLost,
            })?,
            _ = sleep_until(deadline) => Err(PeerError::OutcomeUnknown {
                cause: OutcomeUnknownCause::Timeout,
            }),
        }
    }

    /// 读路径：屏障在独立完成任务内执行，不受请求 deadline 约束；
    /// permit 随屏障结果转交请求任务并覆盖同步扫描全程，屏障真实终结
    /// 后才归还容量（取消/超时同样不提前释放）。
    pub(crate) async fn range(
        &self,
        route: CommandMeta,
        deadline: Instant,
        command: RangeCommand,
    ) -> Result<RangeOutcome, PeerError> {
        if route.region_id != self.region_id {
            return Err(PeerError::RegionMismatch {
                requested_region_id: route.region_id,
                actual_region_id: self.region_id,
            });
        }
        self.ensure_range_in_region(command.range().full())?;

        let permit = tokio::select! {
            biased;
            result = Arc::clone(&self.permits).acquire_owned() => {
                result.map_err(|_| PeerError::Unavailable {
                    diagnostic: Some("admission permit semaphore is closed".into()),
                })?
            }
            _ = sleep_until(deadline) => {
                return Err(PeerError::Unavailable {
                    diagnostic: Some("deadline expired awaiting admission permit".into()),
                });
            }
        };

        let raft = self.raft_group.raft().clone();
        let (handoff, handoff_rx) = oneshot::channel();
        tokio::spawn(async move {
            let barrier = raft.ensure_linearizable().await;
            // 请求方已消失则整体 drop：屏障已终结，permit 到此归还。
            let _ = handoff.send((barrier, permit));
        });

        let (barrier, permit) = tokio::select! {
            biased;
            result = handoff_rx => result.map_err(|_| PeerError::Unavailable {
                diagnostic: Some("linearizable read task ended before handoff".into()),
            })?,
            _ = sleep_until(deadline) => {
                return Err(PeerError::Unavailable {
                    diagnostic: Some("deadline expired awaiting linearizable read barrier".into()),
                });
            }
        };

        let read_log_id = barrier.map_err(|error| PeerError::Unavailable {
            diagnostic: Some(error.to_string().into()),
        })?;
        let view = self.raft_group.reader().load();
        let applied = view.last_applied();
        // ensure_linearizable 只保证读请求已排到该日志位置；本地状态机是否
        // 已应用需另行校验，所以先加载已发布视图再校验。必须比较
        // 完整 LogId（leader 身份 + index）：同 index 不同 leader 是另一任期的
        // 日志，不算覆盖。落后即一致性破坏，fail-fast。
        assert!(
            read_log_id.is_none_or(|barrier| applied.is_some_and(|log| log >= barrier)),
            "published view must not lag behind the linearizable read barrier"
        );
        if command.option().at_revision > view.revision() {
            return Err(PeerError::FutureRevision {
                requested_revision: command.option().at_revision,
                current_revision: view.revision(),
            });
        }

        let outcome = view.range(&command);
        // permit 覆盖同步扫描：扫描完成在此归还。
        drop(permit);
        Ok(outcome)
    }
}

#[cfg(test)]
#[path = "../tests/unit/peer.rs"]
mod tests;
