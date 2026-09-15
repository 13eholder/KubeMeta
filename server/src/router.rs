use std::collections::HashMap;
use std::sync::{Arc, RwLock};

use tokio::sync::{mpsc, oneshot};

use crate::command::{
    CommandMeta, PeerCommand, PeerOutcome, RangeCommand, RangeOutcome, TxnCommand, TxnOutcome,
};
use crate::node::GlobalCtx;
use crate::peer::{Peer, PeerError, Proposal};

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
    pub(crate) fn new(outbound_rx: mpsc::Receiver<PeerMessage>, ctx: Arc<GlobalCtx>) -> Self {
        let (cmd_sender, cmd_rx) = mpsc::channel(PROPOSAL_MAILBOX_CAPACITY);
        tokio::spawn(Peer::new(0, ctx).run(cmd_rx));
        let mut peers = HashMap::new();
        peers.insert(0, PeerState { cmd_sender });
        Self {
            peers: RwLock::new(peers),
            outbound_rx,
        }
    }

    pub(crate) async fn txn(
        &self,
        meta: CommandMeta,
        command: TxnCommand,
    ) -> Result<TxnOutcome, PeerError> {
        let outcome = self.submit(meta, PeerCommand::Txn(command)).await?;
        let PeerOutcome::Txn(outcome) = outcome else {
            return Err(PeerError::Unavailable);
        };
        Ok(outcome)
    }

    pub(crate) async fn range(
        &self,
        meta: CommandMeta,
        command: RangeCommand,
    ) -> Result<RangeOutcome, PeerError> {
        let outcome = self.submit(meta, PeerCommand::Range(command)).await?;
        let PeerOutcome::Range(outcome) = outcome else {
            return Err(PeerError::Unavailable);
        };
        Ok(outcome)
    }

    pub(crate) async fn submit(
        &self,
        route: CommandMeta,
        command: PeerCommand,
    ) -> Result<PeerOutcome, PeerError> {
        let (reply, response) = oneshot::channel();
        let cmd_sender = {
            let peers = self.peers.read().map_err(|_| PeerError::Unavailable)?;
            peers
                .get(&route.region_id)
                .map(|state| state.cmd_sender.clone())
                .ok_or(PeerError::Unavailable)?
        };

        cmd_sender
            .send(Proposal {
                route,
                command,
                reply,
            })
            .await
            .map_err(|_| PeerError::Unavailable)?;
        drop(cmd_sender);

        response.await.map_err(|_| PeerError::Unavailable)?
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashSet;
    use std::sync::Arc;

    use bytes::Bytes;
    use tokio::sync::mpsc;

    use super::*;
    use crate::command::{PutCommand, RangeOption, TxnFailure, TxnOption, TxnSuccess};

    fn router() -> Router {
        let (router_sender, outbound_rx) = mpsc::channel(PROPOSAL_MAILBOX_CAPACITY);
        Router::new(outbound_rx, Arc::new(GlobalCtx { router_sender }))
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
        let router = router();
        let key = Bytes::from_static(b"/registry/pods/default/pod-a");
        let created = router
            .txn(
                CommandMeta::default(),
                create_txn(key.clone(), Bytes::from_static(b"value")),
            )
            .await
            .unwrap();
        let range = router
            .range(CommandMeta::default(), point(key))
            .await
            .unwrap();

        assert!(created.revision > 0);
        assert_eq!(range.revision, created.revision);
        assert_eq!(range.result.kvs.len(), 1);
        assert_eq!(
            range.result.kvs[0].value.as_deref(),
            Some(b"value".as_slice())
        );
    }

    #[tokio::test]
    async fn test_concurrent_proposals_apply() {
        let router = Arc::new(router());
        let tasks = (0..16)
            .map(|index| {
                let router = Arc::clone(&router);
                tokio::spawn(async move {
                    let key = Bytes::from(format!("/registry/pods/default/pod-{index}"));
                    router
                        .txn(
                            CommandMeta::default(),
                            create_txn(key, Bytes::from_static(b"value")),
                        )
                        .await
                })
            })
            .collect::<Vec<_>>();

        let mut revisions = HashSet::new();
        for task in tasks {
            let outcome = task.await.unwrap().unwrap();
            assert!(revisions.insert(outcome.revision));
        }
        assert_eq!(revisions.len(), 16);
    }
}
