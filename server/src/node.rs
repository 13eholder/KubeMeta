use std::sync::Arc;

use tokio::sync::mpsc;

use crate::command::{CommandMeta, RangeCommand, RangeOutcome, TxnCommand, TxnOutcome};
use crate::router::{PROPOSAL_MAILBOX_CAPACITY, PeerMessage, Router};
use crate::server::ServerError;

/// 节点级共享上下文；Peer 只获得 Router 的窄出站句柄。
pub(crate) struct GlobalCtx {
    /// 首个消费者随 raft 轮次落地。
    #[allow(dead_code)]
    pub(crate) router_sender: mpsc::Sender<PeerMessage>,
}

/// NodeStorage 是节点级存储入口，Router 承载 Peer actor 的生命周期。
pub(crate) struct NodeStorage {
    /// 首个消费者随 raft 轮次落地。
    #[allow(dead_code)]
    ctx: Arc<GlobalCtx>,
    router: Arc<Router>,
}

impl NodeStorage {
    pub(crate) fn new() -> Self {
        let (router_sender, outbound_rx) = mpsc::channel(PROPOSAL_MAILBOX_CAPACITY);
        let ctx = Arc::new(GlobalCtx { router_sender });
        let router = Arc::new(Router::new(outbound_rx, Arc::clone(&ctx)));
        Self { ctx, router }
    }

    pub(crate) async fn txn(
        &self,
        meta: CommandMeta,
        command: TxnCommand,
    ) -> Result<TxnOutcome, ServerError> {
        self.router
            .txn(meta, command)
            .await
            .map_err(ServerError::PeerUnavailable)
    }

    pub(crate) async fn range(
        &self,
        meta: CommandMeta,
        command: RangeCommand,
    ) -> Result<RangeOutcome, ServerError> {
        self.router
            .range(meta, command)
            .await
            .map_err(ServerError::PeerUnavailable)
    }
}
