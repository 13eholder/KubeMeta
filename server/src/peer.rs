use std::sync::Arc;

use tokio::sync::{mpsc, oneshot};

use crate::command::{CommandMeta, PeerCommand, PeerOutcome};
use crate::mvcc::{MvccReader, MvccStateMachine};
use crate::node::GlobalCtx;

#[derive(Debug, thiserror::Error, Clone, Copy, PartialEq, Eq)]
pub enum PeerError {
    #[error("peer is unavailable")]
    Unavailable,
    #[error("etcdserver: mvcc: required revision is a future revision")]
    FutureRevision,
    #[error("peer region does not match route")]
    RegionMismatch,
}

pub(crate) struct Proposal {
    pub(crate) route: CommandMeta,
    pub(crate) command: PeerCommand,
    pub(crate) reply: oneshot::Sender<Result<PeerOutcome, PeerError>>,
}

/// Peer 是单线程 actor：状态机只在 `run` 循环中被串行执行。
pub(crate) struct Peer {
    region_id: u64,
    state: MvccStateMachine,
    reader: MvccReader,
    ctx: Arc<GlobalCtx>,
}

impl Peer {
    pub(crate) fn new(region_id: u64, ctx: Arc<GlobalCtx>) -> Self {
        let (state, reader) = MvccStateMachine::new();
        Self {
            region_id,
            state,
            reader,
            ctx,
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
            let result = peer.execute(route, command);
            let _ = reply.send(result);
        }

        drop(peer.ctx);
    }

    fn execute(
        &mut self,
        route: CommandMeta,
        command: PeerCommand,
    ) -> Result<PeerOutcome, PeerError> {
        if route.region_id != self.region_id {
            return Err(PeerError::RegionMismatch);
        }

        match command {
            PeerCommand::Txn(command) => Ok(PeerOutcome::Txn(self.state.apply_txn(command))),
            PeerCommand::Range(command) => {
                let snapshot = self.reader.load();
                if command.option().at_revision > snapshot.revision() {
                    return Err(PeerError::FutureRevision);
                }
                Ok(PeerOutcome::Range(snapshot.range(&command)))
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use bytes::Bytes;
    use tokio::sync::{mpsc, oneshot};

    use super::*;
    use crate::command::{
        PutCommand, RangeCommand, RangeOption, TxnCommand, TxnFailure, TxnOption, TxnOutcome,
        TxnResult, TxnSuccess,
    };
    fn peer(region_id: u64) -> Peer {
        let (router_sender, _router_rx) = mpsc::channel(1);
        Peer::new(region_id, Arc::new(GlobalCtx { router_sender }))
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

    fn txn(peer: &mut Peer, command: TxnCommand) -> TxnOutcome {
        let PeerOutcome::Txn(outcome) = peer
            .execute(CommandMeta::default(), PeerCommand::Txn(command))
            .unwrap()
        else {
            panic!("transaction command must produce a transaction outcome");
        };
        outcome
    }

    #[test]
    fn test_txn_range_roundtrip() {
        let mut peer = peer(0);
        let key = Bytes::from_static(b"/registry/pods/default/pod-a");
        let created = txn(
            &mut peer,
            create_txn(key.clone(), Bytes::from_static(b"value")),
        );
        assert!(created.revision > 0);

        let PeerOutcome::Range(range) = peer
            .execute(CommandMeta::default(), PeerCommand::Range(point(key)))
            .unwrap()
        else {
            panic!("range command must produce a range outcome");
        };
        assert_eq!(range.revision, created.revision);
        assert_eq!(range.result.kvs.len(), 1);
        assert_eq!(
            range.result.kvs[0].value.as_deref(),
            Some(b"value".as_slice())
        );
    }

    #[test]
    fn test_txn_cas_conflict() {
        let mut peer = peer(0);
        let key = Bytes::from_static(b"/registry/pods/default/pod-a");
        let created = txn(
            &mut peer,
            create_txn(key.clone(), Bytes::from_static(b"initial")),
        );
        let command = TxnCommand {
            key: key.clone(),
            option: TxnOption::IfModRevision(created.revision),
            success: TxnSuccess::Put(PutCommand {
                value: Bytes::from_static(b"updated"),
                lease_id: 0,
            }),
            failure: TxnFailure::ReadCurrent,
        };

        let winner = txn(&mut peer, command.clone());
        let loser = txn(&mut peer, command);
        assert!(matches!(winner.result, TxnResult::AppliedPut(Some(_))));
        assert!(matches!(
            loser.result,
            TxnResult::FailedReadCurrent(Some(_))
        ));
        assert_eq!(loser.revision, winner.revision);
    }

    #[tokio::test]
    async fn test_region_mismatch_rejected() {
        let peer = peer(0);
        let (cmd_sender, cmd_rx) = mpsc::channel(1);
        let task = tokio::spawn(peer.run(cmd_rx));
        let (reply, response) = oneshot::channel();
        cmd_sender
            .send(Proposal {
                route: CommandMeta {
                    region_id: 1,
                    ..Default::default()
                },
                command: PeerCommand::Txn(create_txn(
                    Bytes::from_static(b"/registry/pods/default/pod-a"),
                    Bytes::from_static(b"value"),
                )),
                reply,
            })
            .await
            .unwrap();
        assert_eq!(
            response.await.unwrap().unwrap_err(),
            PeerError::RegionMismatch
        );
        drop(cmd_sender);
        task.await.unwrap();
    }
}
