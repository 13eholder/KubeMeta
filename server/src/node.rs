use std::sync::Arc;

use crate::command::{RangeCommand, RangeOutcome, TxnCommand, TxnOutcome};
use crate::peer::{Peer, PeerError};
use crate::router::Router;

/// NodeStorage 是节点级存储入口,持有全局共享的数据
pub(crate) struct NodeStorage {
    router: Arc<Router>,
}

impl NodeStorage {
    pub(crate) fn new() -> Self {
        let router = Arc::new(Router::new(Arc::new(Peer::new())));
        Self { router }
    }

    pub(crate) fn txn(&self, command: TxnCommand) -> Result<TxnOutcome, PeerError> {
        self.router.txn(command)
    }

    pub(crate) fn range(&self, command: RangeCommand) -> Result<RangeOutcome, PeerError> {
        self.router.range(command)
    }

    pub(crate) fn begin_shutdown(&self) {
        self.router.begin_shutdown();
    }

    pub(crate) fn shutdown(&self) -> Result<(), PeerError> {
        self.router.shutdown()
    }
}
