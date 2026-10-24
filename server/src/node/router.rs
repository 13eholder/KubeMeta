//! Router：Region 注册表与直接派发。
//!
//! dispatch 读锁内精确匹配 region_id、clone Peer 后锁外调用；已登记组存活至
//! 所有句柄释放。命令等待期限按共享 [`NodeContext`] 即时换算。

use std::collections::HashMap;
use std::sync::{Arc, RwLock};
use std::time::Duration;

use tokio::time::Instant;

use crate::command::{
    ExecutionError, RangeCommand, RangeOutcome, RegionContext, TxnCommand, TxnOutcome,
};
use crate::context::NodeContext;
use crate::peer::Peer;

struct PeerState {
    peer: Peer,
    ready: bool,
}

pub(super) struct Router {
    peers: RwLock<HashMap<u64, PeerState>>,
    ctx: Arc<NodeContext>,
}

impl Router {
    pub(super) fn new(ctx: Arc<NodeContext>) -> Self {
        Self {
            peers: RwLock::new(HashMap::new()),
            ctx,
        }
    }

    /// 核对静态描述与本地身份后以 ready=false 登记复制视图；同 Region
    /// 重复登记是装配不变量破坏，直接 fail-fast 且不覆盖旧实例。
    pub(super) fn stage(&self, peer: Peer) {
        peer.assert_identity(&self.ctx.store_meta);
        let region_id = peer.region_id();
        let mut peers = self.peers.write().expect("peer registry lock poisoned");
        if peers.contains_key(&region_id) {
            // 先释放写锁再 panic：登记表未被修改，不留下中毒状态。
            drop(peers);
            panic!("region {region_id} already registered");
        }
        peers.insert(region_id, PeerState { peer, ready: false });
    }

    pub(super) fn register(&self, peer: Peer) {
        let region_id = peer.region_id();
        let mut peers = self.peers.write().expect("peer registry lock poisoned");
        let Some(state) = peers.get_mut(&region_id) else {
            drop(peers);
            panic!("region {region_id} is not staged");
        };
        if state.ready {
            drop(peers);
            panic!("region {region_id} is already ready");
        }
        peer.assert_membership();
        state.ready = true;
    }

    pub(super) fn peer(&self, region_id: u64) -> Option<Peer> {
        let peers = self.peers.read().expect("peer registry lock poisoned");
        peers.get(&region_id).map(|state| state.peer.clone())
    }

    pub(super) fn peers(&self) -> Vec<Peer> {
        let peers = self.peers.read().expect("peer registry lock poisoned");
        let mut all: Vec<Peer> = peers.values().map(|state| state.peer.clone()).collect();
        all.sort_by_key(|peer| peer.region_id());
        all
    }

    pub(super) fn clear(&self) {
        self.peers
            .write()
            .expect("peer registry lock poisoned")
            .clear();
    }

    pub(super) async fn txn(
        &self,
        meta: RegionContext,
        command: TxnCommand,
    ) -> Result<TxnOutcome, ExecutionError> {
        let peer = self.resolve(&meta, ExecutionError::NotAdmitted { diagnostic: None })?;
        let deadline = Instant::now() + self.command_timeout();
        peer.txn(meta, deadline, command).await
    }

    pub(super) async fn range(
        &self,
        meta: RegionContext,
        command: RangeCommand,
    ) -> Result<RangeOutcome, ExecutionError> {
        let peer = self.resolve(&meta, ExecutionError::ReadUnavailable { diagnostic: None })?;
        let deadline = Instant::now() + self.command_timeout();
        peer.range(meta, deadline, command).await
    }

    /// 命令等待期限：每次由共享配置换算 Duration，不缓存。
    fn command_timeout(&self) -> Duration {
        Duration::from_millis(self.ctx.config.node.command_timeout_ms)
    }

    /// 精确匹配 region_id 后 clone Peer、锁外调用；业务查找要求已 ready，
    /// 请求 epoch 必须与不可变描述严格相等，更高或更低的请求值都不接受，
    /// 也不回写描述。
    fn resolve(
        &self,
        meta: &RegionContext,
        not_ready: ExecutionError,
    ) -> Result<Peer, ExecutionError> {
        let peers = self.peers.read().expect("peer registry lock poisoned");
        let state = peers
            .get(&meta.region_id)
            .ok_or(ExecutionError::RegionNotFound {
                region_id: meta.region_id,
            })?;
        if !state.ready {
            return Err(not_ready);
        }
        let current_epoch = self
            .ctx
            .store_meta
            .regions()
            .get(&meta.region_id)
            .expect("registered peer region must be described")
            .epoch;
        if meta.epoch != current_epoch {
            return Err(ExecutionError::EpochMismatch {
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
