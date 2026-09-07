use crate::command::{RangeCommand, RangeOutcome, TxnCommand, TxnOutcome};
use crate::peer::{Peer, PeerError};

pub(crate) struct Router {
    peer: Peer,
}

impl Router {
    pub(crate) fn new(peer: Peer) -> Self {
        Self { peer }
    }

    pub(crate) async fn txn(&self, command: TxnCommand) -> Result<TxnOutcome, PeerError> {
        self.peer.txn(command).await
    }

    pub(crate) fn range(&self, command: RangeCommand) -> Result<RangeOutcome, PeerError> {
        self.peer.range(command)
    }

    pub(crate) fn begin_shutdown(&self) {
        self.peer.begin_shutdown();
    }

    pub(crate) async fn shutdown(&self) -> Result<(), PeerError> {
        self.peer.shutdown().await
    }
}
