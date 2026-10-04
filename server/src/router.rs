//! Router：Region 注册表 + 直接派发。
//!
//! dispatch 在读锁内精确匹配 region_id 后 clone Peer、锁外调用；Peer 由节点
//! 装配层构造后经 register 登记，同 Region 重复登记是装配不变量破坏，
//! 直接 fail-fast 且不覆盖旧实例。
//! 命令等待期限按共享 [`GlobalCtx`] 即时换算，不缓存。raft 侧定序归
//! openraft，Router 不转发任何 raft 消息；无移除接口，已登记组存活至所有
//! 句柄释放。

use std::collections::HashMap;
use std::sync::{Arc, RwLock};
use std::time::Duration;

use tokio::time::Instant;

use crate::command::{CommandMeta, RangeCommand, RangeOutcome, TxnCommand, TxnOutcome};
use crate::node::GlobalCtx;
use crate::peer::{Peer, PeerError};

struct PeerState {
    peer: Peer,
}

pub(crate) struct Router {
    peers: RwLock<HashMap<u64, PeerState>>,
    ctx: Arc<GlobalCtx>,
}

impl Router {
    pub(crate) fn new(ctx: Arc<GlobalCtx>) -> Self {
        Self {
            peers: RwLock::new(HashMap::new()),
            ctx,
        }
    }

    /// 登记一个 Region 执行句柄；Region ID 取 Peer 自身，同 Region
    /// 重复登记是装配不变量破坏，直接 fail-fast 且不覆盖旧实例。
    pub(crate) fn register(&self, peer: Peer) {
        let region_id = peer.region_id();
        let mut peers = self.peers.write().expect("peer registry lock poisoned");
        if peers.contains_key(&region_id) {
            // 先释放写锁再 panic：登记表未被修改，不留下中毒状态。
            drop(peers);
            panic!("region {region_id} already registered");
        }
        peers.insert(region_id, PeerState { peer });
    }

    pub(crate) async fn txn(
        &self,
        meta: CommandMeta,
        command: TxnCommand,
    ) -> Result<TxnOutcome, PeerError> {
        let peer = self.resolve(&meta)?;
        let deadline = Instant::now() + self.command_timeout();
        peer.txn(meta, deadline, command).await
    }

    pub(crate) async fn range(
        &self,
        meta: CommandMeta,
        command: RangeCommand,
    ) -> Result<RangeOutcome, PeerError> {
        let peer = self.resolve(&meta)?;
        let deadline = Instant::now() + self.command_timeout();
        peer.range(meta, deadline, command).await
    }

    /// 命令等待期限：每次由共享配置换算 Duration，不缓存。
    fn command_timeout(&self) -> Duration {
        Duration::from_millis(self.ctx.config.node.command_timeout_ms)
    }

    fn resolve(&self, meta: &CommandMeta) -> Result<Peer, PeerError> {
        let peers = self.peers.read().expect("peer registry lock poisoned");
        peers
            .get(&meta.region_id)
            .map(|state| state.peer.clone())
            .ok_or(PeerError::Unavailable)
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use bytes::Bytes;

    use super::Router;
    use crate::command::{
        CommandMeta, PutCommand, RangeCommand, RangeOption, TxnCommand, TxnFailure, TxnOption,
        TxnResult, TxnSuccess,
    };
    use crate::node::test_support::{configs, raft_group};
    use crate::node::{GlobalCtx, RegionMeta, StoreMeta};
    use crate::peer::{Peer, PeerError};

    fn ctx() -> Arc<GlobalCtx> {
        let config = configs();
        let mut store_meta = StoreMeta::new(config.node.cluster_id, config.node.member_id);
        store_meta.add_region(
            1,
            RegionMeta::interval(
                Bytes::from_static(b"/registry/"),
                Bytes::from_static(b"/registry0"),
            ),
        );
        Arc::new(GlobalCtx { config, store_meta })
    }

    fn route(region_id: u64) -> CommandMeta {
        CommandMeta {
            cluster_id: 1,
            member_id: 1,
            region_id,
        }
    }

    fn put_txn(key: &[u8], value: &[u8]) -> TxnCommand {
        TxnCommand {
            key: Bytes::copy_from_slice(key),
            option: TxnOption::IfModRevision(0),
            success: TxnSuccess::Put(PutCommand {
                value: Bytes::copy_from_slice(value),
                lease_id: 0,
            }),
            failure: TxnFailure::ReadCurrent,
        }
    }

    fn point_range(key: &[u8]) -> RangeCommand {
        RangeCommand::new(
            Bytes::copy_from_slice(key),
            Bytes::new(),
            RangeOption::default(),
        )
        .unwrap()
    }

    /// 登记唯一性：同 Region 以同一实例克隆重复登记 fail-fast 且不覆盖
    /// 原组，原组保持真实读写；未登记 Region 仍是可捕获的请求错误。
    #[tokio::test]
    async fn test_duplicate_region_preserves_peer() {
        let ctx = ctx();
        let raft_group = raft_group().await;
        let peer = Peer::new(1, Arc::clone(&ctx), raft_group);
        peer.start().await.unwrap();
        let router = Router::new(Arc::clone(&ctx));
        router.register(peer.clone());

        // 同一实例的克隆重复登记：fail-fast 且不覆盖。
        let attempt = std::panic::AssertUnwindSafe(|| router.register(peer.clone()));
        let outcome = std::panic::catch_unwind(attempt);
        assert!(outcome.is_err());

        // 原实例仍可真实写读。
        let write = router
            .txn(route(1), put_txn(b"/registry/pods/default/p", b"v"))
            .await
            .unwrap();
        assert!(matches!(write.result, TxnResult::AppliedPut(_)));
        let read = router
            .range(route(1), point_range(b"/registry/pods/default/p"))
            .await
            .unwrap();
        assert_eq!(read.result.kvs.len(), 1);
        assert_eq!(read.result.kvs[0].value.as_deref(), Some(b"v".as_slice()));

        // 未登记 Region 不因 fail-fast 变成不可捕获的失败。
        let missing = router
            .txn(route(9), put_txn(b"/registry/pods/default/p", b"v"))
            .await
            .unwrap_err();
        assert_eq!(missing, PeerError::Unavailable);
    }
}
