use std::sync::Arc;
use std::time::Duration;

use tokio::sync::{mpsc, oneshot};
use tokio::time::{Instant, timeout, timeout_at};

use crate::command::{CommandMeta, PeerCommand, PeerOutcome};
use crate::node::GlobalCtx;
use crate::raft::Raft;
use crate::raft::ViewReader;

/// 命令等待上限（ADR-016 活性规则）：写 admission+回执与读屏障的等待有界。
/// admission 后超时不代表未执行，必须映射为 OutcomeUnknown。
const COMMAND_TIMEOUT: Duration = Duration::from_secs(3);

#[derive(Debug, thiserror::Error, Clone, Copy, PartialEq, Eq)]
pub enum PeerError {
    #[error("peer is unavailable")]
    Unavailable,
    #[error("raft proposal result is unknown")]
    OutcomeUnknown,
    #[error("etcdserver: mvcc: required revision is a future revision")]
    FutureRevision,
    #[error("peer region does not match route")]
    RegionMismatch,
    /// 内部不变量破坏（command/outcome 配对、读屏障后视图落后等）：
    /// 服务端缺陷，映射 Internal，不得以可重试的 Unavailable 掩盖（ADR-027 §4）。
    #[error("peer invariant violation: {0}")]
    InvariantViolation(&'static str),
}

pub(crate) struct Proposal {
    pub(crate) route: CommandMeta,
    pub(crate) command: PeerCommand,
    pub(crate) reply: oneshot::Sender<Result<Served<PeerOutcome>, PeerError>>,
}

/// 响应执行上下文：只在 Peer 构造，Service 原样消费（ADR-026 §4）。
/// raft_term 与业务结果同源，不事后重读。
#[derive(Debug)]
pub(crate) struct ResponseContext {
    pub(crate) cluster_id: u64,
    pub(crate) member_id: u64,
    pub(crate) region_id: u64,
    pub(crate) raft_term: u64,
}

/// Peer 命令结果与其执行上下文的整体返回。
#[derive(Debug)]
pub(crate) struct Served<T> {
    pub(crate) outcome: T,
    pub(crate) context: ResponseContext,
}

/// Peer 构造参数：Region 身份、节点共享上下文与本组 Raft 句柄/读视图。
pub(crate) struct PeerParams {
    pub(crate) region_id: u64,
    pub(crate) ctx: Arc<GlobalCtx>,
    pub(crate) raft: Raft,
    pub(crate) view_reader: ViewReader,
}

/// Peer 是单线程 actor：命令在 `run` 循环中串行执行（ADR-026 §3）。
/// Txn 经 Raft 共识后 apply；Range 走读屏障读取已发布视图，不进日志。
pub(crate) struct Peer {
    region_id: u64,
    ctx: Arc<GlobalCtx>,
    raft: Raft,
    view_reader: ViewReader,
}

impl Peer {
    pub(crate) fn new(params: PeerParams) -> Self {
        Self {
            region_id: params.region_id,
            ctx: params.ctx,
            raft: params.raft,
            view_reader: params.view_reader,
        }
    }

    pub(crate) async fn run(self, mut cmd_rx: mpsc::Receiver<Proposal>) {
        let mut peer = self;
        while let Some(proposal) = cmd_rx.recv().await {
            let Proposal {
                route,
                command,
                reply,
            } = proposal;
            let result = peer.execute(route, command).await;
            let _ = reply.send(result);
        }

        drop(peer.ctx);
    }

    fn context(&self, raft_term: u64) -> ResponseContext {
        ResponseContext {
            cluster_id: self.ctx.cluster_id,
            member_id: self.ctx.member_id,
            region_id: self.region_id,
            raft_term,
        }
    }

    async fn execute(
        &mut self,
        route: CommandMeta,
        command: PeerCommand,
    ) -> Result<Served<PeerOutcome>, PeerError> {
        if route.region_id != self.region_id {
            return Err(PeerError::RegionMismatch);
        }

        match command {
            // 写路径分两段，共享同一个 3 秒期限：
            // 1. client_write_ff 返回前只完成 admission；失败/超时可确定未进入 Raft。
            // 2. admission 后等待回执；超时或回执通道关闭时结果未知，操作可能已提交。
            PeerCommand::Txn(txn) => {
                let deadline = Instant::now() + COMMAND_TIMEOUT;
                let receiver =
                    timeout_at(deadline, self.raft.client_write_ff(PeerCommand::Txn(txn)))
                        .await
                        .map_err(|_| PeerError::Unavailable)?
                        .map_err(|_| PeerError::Unavailable)?;
                let response = timeout_at(deadline, receiver)
                    .await
                    .map_err(|_| PeerError::OutcomeUnknown)?
                    .map_err(|_| PeerError::OutcomeUnknown)?
                    .map_err(|_| PeerError::Unavailable)?;
                let PeerOutcome::Txn(outcome) = response.data else {
                    return Err(PeerError::InvariantViolation(
                        "txn entry must produce a txn outcome",
                    ));
                };
                Ok(Served {
                    outcome: PeerOutcome::Txn(outcome),
                    context: self.context(response.log_id.leader_id.term),
                })
            }
            // 读路径（ADR-019 §3）：读屏障一步完成 leader 确认与 apply 等待，
            // 随后加载同一发布视图读取；Range 不进日志。
            PeerCommand::Range(command) => {
                let read_log_id = timeout(COMMAND_TIMEOUT, self.raft.ensure_linearizable())
                    .await
                    .map_err(|_| PeerError::Unavailable)?
                    .map_err(|_| PeerError::Unavailable)?;
                let view = self.view_reader.load();
                let applied_index = view.last_applied().map_or(0, |log| log.index);
                if read_log_id.is_some_and(|log| log.index > applied_index) {
                    // 屏障之后视图仍未追上属于内部一致性问题，fail-closed。
                    return Err(PeerError::InvariantViolation(
                        "published view lags behind the linearizable read barrier",
                    ));
                }
                if command.option().at_revision > view.revision() {
                    return Err(PeerError::FutureRevision);
                }
                let outcome = view.range(&command);
                let raft_term = view.last_applied().map_or(0, |log| log.leader_id.term);
                Ok(Served {
                    outcome: PeerOutcome::Range(outcome),
                    context: self.context(raft_term),
                })
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;
    use tokio::sync::{mpsc, oneshot};

    use super::*;
    use crate::command::{PutCommand, TxnCommand, TxnFailure, TxnOption, TxnSuccess};
    use crate::node::GlobalCtx;

    fn proposal(
        route: CommandMeta,
        reply: oneshot::Sender<Result<Served<PeerOutcome>, PeerError>>,
    ) -> Proposal {
        Proposal {
            route,
            command: PeerCommand::Txn(TxnCommand {
                key: Bytes::from_static(b"/registry/pods/default/pod-a"),
                option: TxnOption::IfModRevision(0),
                success: TxnSuccess::Put(PutCommand {
                    value: Bytes::from_static(b"value"),
                    lease_id: 0,
                }),
                failure: TxnFailure::Nothing,
            }),
            reply,
        }
    }

    // Region 校验发生在任何 Raft 调用之前；经真实 Raft 装配断言（txn/range 往返与
    // CAS 语义由 router/service/集成测试经同一装配覆盖，属迁移重组）。
    #[tokio::test]
    async fn test_region_mismatch_rejected() {
        let (router_sender, _router_rx) = mpsc::channel(1);
        let (raft, view_reader) = crate::node::test_support::raft_and_reader().await;
        let peer = Peer::new(PeerParams {
            region_id: 1,
            ctx: Arc::new(GlobalCtx {
                cluster_id: 1,
                member_id: 1,
                router_sender,
            }),
            raft,
            view_reader,
        });
        let (cmd_sender, cmd_rx) = mpsc::channel(1);
        let task = tokio::spawn(peer.run(cmd_rx));
        let (reply, response) = oneshot::channel();
        cmd_sender
            .send(proposal(
                CommandMeta {
                    region_id: 2,
                    ..Default::default()
                },
                reply,
            ))
            .await
            .unwrap();
        assert_eq!(
            response.await.unwrap().unwrap_err(),
            PeerError::RegionMismatch
        );
        drop(cmd_sender);
        task.await.unwrap();
    }

    /// 读屏障通过但发布视图落后：真实 Raft + 与其无关联的陈旧读视图构造该
    /// 不变量破坏路径（不伪造共识结果，共识与屏障均为真实执行）。
    #[tokio::test]
    async fn test_barrier_view_lag_invariant_violation() {
        let (router_sender, _router_rx) = mpsc::channel(1);
        let (raft, _reader) = crate::node::test_support::raft_and_reader().await;
        let (_stale, stale_reader) = crate::raft::StateMachine::new();
        let mut peer = Peer::new(PeerParams {
            region_id: 1,
            ctx: Arc::new(GlobalCtx {
                cluster_id: 1,
                member_id: 1,
                router_sender,
            }),
            raft,
            view_reader: stale_reader,
        });
        let command = crate::command::RangeCommand::new(
            Bytes::from_static(b"/registry/pods/default/pod-a"),
            Bytes::new(),
            crate::command::RangeOption::default(),
        )
        .unwrap();
        let error = peer
            .execute(
                CommandMeta {
                    region_id: 1,
                    ..Default::default()
                },
                PeerCommand::Range(command),
            )
            .await
            .unwrap_err();
        assert!(matches!(error, PeerError::InvariantViolation(_)));
    }
}
