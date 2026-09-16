use std::collections::HashMap;
use std::sync::RwLock;

use tokio::sync::{mpsc, oneshot};

use crate::command::{
    CommandMeta, PeerCommand, PeerOutcome, RangeCommand, RangeOutcome, TxnCommand, TxnOutcome,
};
use crate::peer::PeerParams;
use crate::peer::{Peer, PeerError, Proposal, Served};

pub(crate) const PROPOSAL_MAILBOX_CAPACITY: usize = 128;

pub(crate) enum PeerMessage {}

pub(crate) struct PeerState {
    cmd_sender: mpsc::Sender<Proposal>,
}

/// Router 负责通过邮箱投递命令；Peer actor 随命令发送端释放退出。
pub(crate) struct Router {
    peers: RwLock<HashMap<u64, PeerState>>,
    /// dispatch 循环随 raft 轮次接入。
    #[allow(dead_code)]
    outbound_rx: mpsc::Receiver<PeerMessage>,
}

impl Router {
    pub(crate) fn new(outbound_rx: mpsc::Receiver<PeerMessage>, params: PeerParams) -> Self {
        let region_id = params.region_id;
        let (cmd_sender, cmd_rx) = mpsc::channel(PROPOSAL_MAILBOX_CAPACITY);
        tokio::spawn(Peer::new(params).run(cmd_rx));
        let mut peers = HashMap::new();
        peers.insert(region_id, PeerState { cmd_sender });
        Self {
            peers: RwLock::new(peers),
            outbound_rx,
        }
    }

    pub(crate) async fn txn(
        &self,
        meta: CommandMeta,
        command: TxnCommand,
    ) -> Result<Served<TxnOutcome>, PeerError> {
        let served = self.submit(meta, PeerCommand::Txn(command)).await?;
        let PeerOutcome::Txn(outcome) = served.outcome else {
            // Txn 请求只能得到 Txn 结果；其他配对属于协议不变量破坏。
            return Err(PeerError::InvariantViolation(
                "txn request must produce a txn outcome",
            ));
        };
        Ok(Served {
            outcome,
            context: served.context,
        })
    }

    pub(crate) async fn range(
        &self,
        meta: CommandMeta,
        command: RangeCommand,
    ) -> Result<Served<RangeOutcome>, PeerError> {
        let served = self.submit(meta, PeerCommand::Range(command)).await?;
        let PeerOutcome::Range(outcome) = served.outcome else {
            return Err(PeerError::InvariantViolation(
                "range request must produce a range outcome",
            ));
        };
        Ok(Served {
            outcome,
            context: served.context,
        })
    }

    pub(crate) async fn submit(
        &self,
        route: CommandMeta,
        command: PeerCommand,
    ) -> Result<Served<PeerOutcome>, PeerError> {
        // 回执通道关闭的语义按命令类型区分（ADR-027 §4）：
        // Txn 可能已进入 admission，结果未知；Range 无状态变更，可重试。
        let receipt_lost = match &command {
            PeerCommand::Txn(_) => PeerError::OutcomeUnknown,
            PeerCommand::Range(_) => PeerError::Unavailable,
        };
        let (reply, response) = oneshot::channel();
        let (region_id, cmd_sender) = {
            let peers = self.peers.read().map_err(|_| PeerError::Unavailable)?;
            // region_id=0 表示未指定（ADR-013），解析为唯一已注册 Region 并填充实际值，
            // Peer 侧校验因此保持单一语义：精确匹配（ADR-025 §5）。
            let (resolved, state) = if route.region_id == 0 {
                let mut entries = peers.iter();
                let (region_id, state) = entries.next().ok_or(PeerError::Unavailable)?;
                if entries.next().is_some() {
                    return Err(PeerError::Unavailable);
                }
                (*region_id, state)
            } else {
                let (region_id, state) = peers
                    .get_key_value(&route.region_id)
                    .ok_or(PeerError::Unavailable)?;
                (*region_id, state)
            };
            (resolved, state.cmd_sender.clone())
        };

        cmd_sender
            .send(Proposal {
                route: CommandMeta { region_id, ..route },
                command,
                reply,
            })
            .await
            .map_err(|_| PeerError::Unavailable)?;
        drop(cmd_sender);

        response.await.map_err(|_| receipt_lost)?
    }
}

#[cfg(test)]
impl Router {
    /// 测试专用：以可控 actor 替代真实 Peer，注入回执丢失与配对破坏形态；
    /// 不伪造共识成功（ADR-027 peer-error-semantics Allowed）。
    fn new_with_actor(region_id: u64, mut actor: impl FnMut(Proposal) + Send + 'static) -> Self {
        let (cmd_sender, mut cmd_rx) = mpsc::channel(PROPOSAL_MAILBOX_CAPACITY);
        tokio::spawn(async move {
            while let Some(proposal) = cmd_rx.recv().await {
                actor(proposal);
            }
        });
        let mut peers = HashMap::new();
        peers.insert(region_id, PeerState { cmd_sender });
        let (_outbound_tx, outbound_rx) = mpsc::channel(PROPOSAL_MAILBOX_CAPACITY);
        Self {
            peers: RwLock::new(peers),
            outbound_rx,
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashSet;
    use std::sync::Arc;

    use bytes::Bytes;

    use super::*;
    use crate::command::{
        PutCommand, RangeOption, RangeResult, TxnFailure, TxnOption, TxnResult, TxnSuccess,
    };
    use crate::peer::{ResponseContext, Served};

    use crate::node::NodeStorage;
    use crate::node::test_support;

    // 经 NodeStorage 完整装配（真实 Raft）覆盖 proposal 往返与并发语义。
    async fn node() -> Arc<NodeStorage> {
        Arc::new(
            NodeStorage::new(test_support::storage_config())
                .await
                .unwrap(),
        )
    }

    fn create_txn(key: Bytes, value: Bytes) -> TxnCommand {
        TxnCommand {
            key,
            option: TxnOption::IfModRevision(0),
            success: TxnSuccess::Put(PutCommand { value, lease_id: 0 }),
            failure: TxnFailure::Nothing,
        }
    }

    fn point(key: Bytes) -> RangeCommand {
        RangeCommand::new(key, Bytes::new(), RangeOption::default()).unwrap()
    }

    #[tokio::test]
    async fn test_proposal_roundtrip() {
        let node = node().await;
        let key = Bytes::from_static(b"/registry/pods/default/pod-a");
        let created = node
            .txn(
                CommandMeta::default(),
                create_txn(key.clone(), Bytes::from_static(b"value")),
            )
            .await
            .unwrap();

        let served = node
            .range(CommandMeta::default(), point(key))
            .await
            .unwrap();

        assert!(created.outcome.revision > 0);
        assert_eq!(served.outcome.revision, created.outcome.revision);
        assert_eq!(served.outcome.result.kvs.len(), 1);
        assert_eq!(
            served.outcome.result.kvs[0].value.as_deref(),
            Some(b"value".as_slice())
        );
        // 响应上下文携带真实身份与共识 term（ADR-026 §4）。
        assert_eq!(served.context.region_id, 1);
        assert!(served.context.raft_term >= 1);
    }

    #[tokio::test]
    async fn test_concurrent_proposals_apply() {
        let node = node().await;
        let tasks = (0..16)
            .map(|index| {
                let node = Arc::clone(&node);
                tokio::spawn(async move {
                    let key = Bytes::from(format!("/registry/pods/default/pod-{index}"));
                    node.txn(
                        CommandMeta::default(),
                        create_txn(key, Bytes::from_static(b"value")),
                    )
                    .await
                })
            })
            .collect::<Vec<_>>();

        let mut revisions = HashSet::new();
        for task in tasks {
            let served = task.await.unwrap().unwrap();
            assert!(revisions.insert(served.outcome.revision));
        }
        assert_eq!(revisions.len(), 16);
    }

    /// 回执确定性与配对不变量（ADR-027 §4）：以可控 actor 注入故障形态，
    /// 不伪造共识成功。
    fn served_outcome(outcome: PeerOutcome) -> Served<PeerOutcome> {
        Served {
            outcome,
            context: ResponseContext {
                cluster_id: 1,
                member_id: 1,
                region_id: 1,
                raft_term: 1,
            },
        }
    }

    #[tokio::test]
    async fn test_txn_receipt_closed_reports_outcome_unknown() {
        let router = Router::new_with_actor(1, |proposal| drop(proposal.reply));
        let error = router
            .txn(
                CommandMeta::default(),
                create_txn(
                    Bytes::from_static(b"/registry/pods/default/pod-a"),
                    Bytes::from_static(b"value"),
                ),
            )
            .await
            .unwrap_err();
        // 无法证明未完成 admission：保守结果未知，不能声称未执行。
        assert_eq!(error, PeerError::OutcomeUnknown);
    }

    #[tokio::test]
    async fn test_range_receipt_closed_reports_unavailable() {
        let router = Router::new_with_actor(1, |proposal| drop(proposal.reply));
        let command = point(Bytes::from_static(b"/registry/pods/default/pod-a"));
        let error = router
            .range(CommandMeta::default(), command)
            .await
            .unwrap_err();
        // Range 无状态变更，回执丢失可直接重试。
        assert_eq!(error, PeerError::Unavailable);
    }

    #[tokio::test]
    async fn test_txn_wrong_outcome_invariant_violation() {
        let router = Router::new_with_actor(1, |proposal| {
            let wrong = RangeOutcome {
                revision: 0,
                result: RangeResult::default(),
            };
            let _ = proposal
                .reply
                .send(Ok(served_outcome(PeerOutcome::Range(wrong))));
        });
        let error = router
            .txn(
                CommandMeta::default(),
                create_txn(
                    Bytes::from_static(b"/registry/pods/default/pod-a"),
                    Bytes::from_static(b"value"),
                ),
            )
            .await
            .unwrap_err();
        assert!(matches!(
            error,
            PeerError::InvariantViolation("txn request must produce a txn outcome")
        ));
    }

    #[tokio::test]
    async fn test_range_wrong_outcome_invariant_violation() {
        let router = Router::new_with_actor(1, |proposal| {
            let wrong = TxnOutcome {
                revision: 0,
                result: TxnResult::FailedNothing,
            };
            let _ = proposal
                .reply
                .send(Ok(served_outcome(PeerOutcome::Txn(wrong))));
        });
        let command = point(Bytes::from_static(b"/registry/pods/default/pod-a"));
        let error = router
            .range(CommandMeta::default(), command)
            .await
            .unwrap_err();
        assert!(matches!(
            error,
            PeerError::InvariantViolation("range request must produce a range outcome")
        ));
    }
}
