//! Router：Region 注册表 + 直接派发。
//!
//! dispatch 在读锁内精确匹配 region_id 后 clone Peer、锁外调用；Peer 由节点
//! 装配层构造后经 register 登记，同 Region 重复登记是装配不变量破坏，
//! 直接 fail-fast 且不覆盖旧实例。
//! 命令等待期限按共享 [`GlobalCtx`] 即时换算，不缓存。raft 侧定序归
//! openraft，Router 不转发任何 raft 消息；无移除接口，已登记组存活至所有
//! 句柄释放。
//!
//! 派发前精确匹配 region_id 后比较请求 epoch 与不可变描述：miss 为
//! `RegionNotFound`，不等为 `EpochMismatch`，两者都在 permit/范围门禁之前，
//! 不缓存也不回写描述。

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

pub(super) struct Router {
    peers: RwLock<HashMap<u64, PeerState>>,
    ctx: Arc<GlobalCtx>,
}

impl Router {
    pub(super) fn new(ctx: Arc<GlobalCtx>) -> Self {
        Self {
            peers: RwLock::new(HashMap::new()),
            ctx,
        }
    }

    /// 登记一个 Region 执行句柄；Region ID 取 Peer 自身，同 Region
    /// 重复登记是装配不变量破坏，直接 fail-fast 且不覆盖旧实例。
    pub(super) fn register(&self, peer: Peer) {
        let region_id = peer.region_id();
        let mut peers = self.peers.write().expect("peer registry lock poisoned");
        if peers.contains_key(&region_id) {
            // 先释放写锁再 panic：登记表未被修改，不留下中毒状态。
            drop(peers);
            panic!("region {region_id} already registered");
        }
        peers.insert(region_id, PeerState { peer });
    }

    pub(super) async fn txn(
        &self,
        meta: CommandMeta,
        command: TxnCommand,
    ) -> Result<TxnOutcome, PeerError> {
        let peer = self.resolve(&meta)?;
        let deadline = Instant::now() + self.command_timeout();
        peer.txn(meta, deadline, command).await
    }

    pub(super) async fn range(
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

    /// 精确匹配 region_id 后 clone Peer、锁外调用；命中后请求 epoch 必须与
    /// 不可变描述严格相等，更高或更低的请求值都不接受，也不回写描述。
    fn resolve(&self, meta: &CommandMeta) -> Result<Peer, PeerError> {
        let peers = self.peers.read().expect("peer registry lock poisoned");
        let state = peers
            .get(&meta.region_id)
            .ok_or(PeerError::RegionNotFound {
                region_id: meta.region_id,
            })?;
        let current_epoch = self
            .ctx
            .store_meta
            .regions()
            .get(&meta.region_id)
            .expect("registered peer region must be described")
            .epoch;
        if meta.epoch != current_epoch {
            return Err(PeerError::EpochMismatch {
                region_id: meta.region_id,
                requested_epoch: meta.epoch,
                current_epoch,
            });
        }
        Ok(state.peer.clone())
    }
}

#[cfg(test)]
#[path = "../../tests/unit/node/router.rs"]
mod tests;
