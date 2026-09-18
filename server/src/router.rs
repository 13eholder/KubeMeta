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

/// 纯函数：入参为读锁内预过滤后的 open（未 closed）Region 列表；
/// `0` 对唯一 open Region 解析，非 `0` 精确匹配。
fn resolve_region(open_registered: &[u64], requested: u64) -> Option<u64> {
    match requested {
        0 => match open_registered {
            [only] => Some(*only),
            _ => None,
        },
        id => open_registered.contains(&id).then_some(id),
    }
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
        let (region_id, peer) = self.resolve(&meta)?;
        let deadline = Instant::now() + self.command_timeout;
        peer.txn(CommandMeta { region_id, ..meta }, deadline, command)
            .await
    }

    pub(crate) async fn range(
        &self,
        meta: CommandMeta,
        command: RangeCommand,
    ) -> Result<RangeOutcome, PeerError> {
        let (region_id, peer) = self.resolve(&meta)?;
        let deadline = Instant::now() + self.command_timeout;
        peer.range(CommandMeta { region_id, ..meta }, deadline, command)
            .await
    }

    /// 锁内解析：过滤 closed → 纯函数解析 → clone 句柄锁外调用。
    fn resolve(&self, meta: &CommandMeta) -> Result<(u64, Peer), PeerError> {
        let peers = self.peers.read().expect("peer registry lock poisoned");
        let open = peers
            .iter()
            .filter(|(_, state)| !state.closed)
            .map(|(region_id, _)| *region_id)
            .collect::<Vec<_>>();
        let Some(region_id) = resolve_region(&open, meta.region_id) else {
            return Err(PeerError::Unavailable);
        };
        let peer = peers
            .get(&region_id)
            .expect("resolved region must be registered")
            .peer
            .clone();
        Ok((region_id, peer))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ids(values: &[u64]) -> Vec<u64> {
        values.to_vec()
    }

    #[test]
    fn test_resolve_region_exact_match() {
        assert_eq!(resolve_region(&ids(&[1, 2, 3]), 2), Some(2));
        assert_eq!(resolve_region(&ids(&[1, 2, 3]), 4), None);
        assert_eq!(resolve_region(&[], 1), None);
    }

    #[test]
    fn test_resolve_region_zero_unique_open() {
        assert_eq!(resolve_region(&ids(&[7]), 0), Some(7));
        assert_eq!(resolve_region(&ids(&[1, 2]), 0), None);
        assert_eq!(resolve_region(&[], 0), None);
    }

    #[test]
    fn test_resolve_region_prefiltered_open() {
        // closed 过滤在调用侧锁内完成：注册 A(open)+B(closed) 时入参只含 A，
        // 0 解析到 A 而非拒绝。
        assert_eq!(resolve_region(&ids(&[1]), 0), Some(1));
        assert_eq!(resolve_region(&ids(&[1]), 2), None);
    }
}
