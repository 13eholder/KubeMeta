//! Router：Region 注册表 + 直接派发。
//!
//! dispatch 在读锁内校验 closed 后 clone Peer、锁外调用；Peer 由节点装配层
//! 构造后经 register 登记，生命周期归 Router（登记与移除）。raft 侧定序归
//! openraft，Router 不转发任何 raft 消息。本阶段无关闭调用方，单 Region
//! 存活至进程退出。

use std::collections::HashMap;
use std::sync::RwLock;
use std::time::Duration;

use tokio::time::Instant;

use crate::command::{CommandMeta, RangeCommand, RangeOutcome, TxnCommand, TxnOutcome};
use crate::peer::{Peer, PeerError};

/// Router 派发参数：命令等待期限；permit 容量随 Peer 构造归节点装配层。
pub(crate) struct RouterConfig {
    pub(crate) command_timeout: Duration,
}

struct PeerState {
    peer: Peer,
    /// 逻辑关闭：不再接受新派发，在途命令允许完成；本阶段无置位调用方。
    closed: bool,
}

pub(crate) struct Router {
    peers: RwLock<HashMap<u64, PeerState>>,
    command_timeout: Duration,
}

impl Router {
    pub(crate) fn new(config: RouterConfig) -> Self {
        Self {
            peers: RwLock::new(HashMap::new()),
            command_timeout: config.command_timeout,
        }
    }

    /// 登记一个 Region 执行句柄；重复登记同一 Region 以后登记者为准。
    pub(crate) fn register(&self, region_id: u64, peer: Peer) {
        self.peers
            .write()
            .expect("peer registry lock poisoned")
            .insert(
                region_id,
                PeerState {
                    peer,
                    closed: false,
                },
            );
    }

    pub(crate) async fn txn(
        &self,
        meta: CommandMeta,
        command: TxnCommand,
    ) -> Result<TxnOutcome, PeerError> {
        let peer = self.resolve(&meta)?;
        let deadline = Instant::now() + self.command_timeout;
        peer.txn(meta, deadline, command).await
    }

    pub(crate) async fn range(
        &self,
        meta: CommandMeta,
        command: RangeCommand,
    ) -> Result<RangeOutcome, PeerError> {
        let peer = self.resolve(&meta)?;
        let deadline = Instant::now() + self.command_timeout;
        peer.range(meta, deadline, command).await
    }

    fn resolve(&self, meta: &CommandMeta) -> Result<Peer, PeerError> {
        let peers = self.peers.read().expect("peer registry lock poisoned");
        peers
            .get(&meta.region_id)
            .filter(|ps| !ps.closed)
            .map(|ps| ps.peer.clone())
            .ok_or(PeerError::Unavailable)
    }
}
