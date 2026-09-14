use std::sync::Arc;

use crate::command::{RangeCommand, RangeOutcome, TxnCommand, TxnOutcome};
use crate::peer::{Peer, PeerError};

/// Router承载所有内部RegionStore,即Peer的生命周期
/// Node->Peer,Peer <-> Peer的通信一律由Router转发
pub(crate) struct Router {
    peer: Arc<Peer>,
}

impl Router {
    pub(crate) fn new(peer: Arc<Peer>) -> Self {
        Self { peer }
    }

    pub(crate) fn begin_shutdown(&self) {
        self.peer.begin_shutdown();
    }

    pub(crate) fn shutdown(&self) -> Result<(), PeerError> {
        self.peer.shutdown()
    }

    pub(crate) fn txn(&self, command: TxnCommand) -> Result<TxnOutcome, PeerError> {
        self.peer.txn(command)
    }

    pub(crate) fn range(&self, command: RangeCommand) -> Result<RangeOutcome, PeerError> {
        self.peer.range(command)
    }
}
