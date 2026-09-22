//! Router：Region 注册表 + 直接派发。
//!
//! dispatch 在读锁内精确匹配 region_id 后 clone Peer、锁外调用；Peer 由节点
//! 装配层构造后经 register 登记，同 Region 重复登记被拒绝且旧实例保持服务。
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

/// 登记拒绝：同 Region 已有登记实例；旧实例保持登记并继续可服务。
#[derive(Debug, thiserror::Error, PartialEq, Eq)]
#[error("region {0} already registered")]
pub(crate) enum RegisterError {
    DuplicateRegion(u64),
}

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
    /// 重复登记失败且不覆盖旧实例。
    pub(crate) fn register(&self, peer: Peer) -> Result<(), RegisterError> {
        let region_id = peer.region_id();
        let mut peers = self.peers.write().expect("peer registry lock poisoned");
        if peers.contains_key(&region_id) {
            return Err(RegisterError::DuplicateRegion(region_id));
        }
        peers.insert(region_id, PeerState { peer });
        Ok(())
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

    use super::{RegisterError, Router};
    use crate::command::{
        CommandMeta, PutCommand, RangeCommand, RangeOption, TxnCommand, TxnFailure, TxnOption,
        TxnResult, TxnSuccess,
    };
    use crate::node::test_support::{configs, raft_and_reader};
    use crate::node::{GlobalCtx, RegionMeta, StoreMeta};
    use crate::peer::Peer;

    fn ctx() -> Arc<GlobalCtx> {
        let config = configs();
        let mut store_meta = StoreMeta::new(config.node.cluster_id, config.node.member_id);
        store_meta
            .add_region(
                1,
                RegionMeta::interval(
                    Bytes::from_static(b"/registry/"),
                    Bytes::from_static(b"/registry0"),
                ),
            )
            .unwrap();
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

    /// 登记唯一性：同 Region 以同一实例克隆重复登记被拒绝，
    /// 原组保持真实读写。
    #[tokio::test]
    async fn test_duplicate_region_preserves_peer() {
        let ctx = ctx();
        let (raft, view_reader) = raft_and_reader().await;
        let peer = Peer::new(1, Arc::clone(&ctx), raft, view_reader);
        let router = Router::new(Arc::clone(&ctx));
        router.register(peer.clone()).unwrap();

        // 同一实例的克隆重复登记：拒绝且不覆盖。
        let duplicate = router.register(peer.clone()).unwrap_err();
        assert_eq!(duplicate, RegisterError::DuplicateRegion(1));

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
    }
}
