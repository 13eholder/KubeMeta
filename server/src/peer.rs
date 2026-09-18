//! Peer：可 Clone 的 Region 执行句柄。
//!
//! `Raft`/`ViewReader`/`GlobalCtx`/permits 均经 Arc 共享同一底层，clone 即取用。
//! raft 侧工作（写回执、读屏障）统一由不可取消的完成任务持有 admission permit
//! 至其终结：openraft 内部通道无界且消费不检查 receiver 存活，请求任务取消
//! 只停止等待，不得提前释放 permit。

use std::sync::Arc;

use tokio::sync::{Semaphore, oneshot};
use tokio::time::{Instant, timeout_at};

use crate::command::{
    CommandMeta, RaftCommand, RaftOutcome, RangeCommand, RangeOutcome, TxnCommand, TxnOutcome,
};
use crate::node::GlobalCtx;
use crate::raft::{Raft, ViewReader};

#[derive(Debug, thiserror::Error, Clone, Copy, PartialEq, Eq)]
pub enum PeerError {
    #[error("peer is unavailable")]
    Unavailable,
    #[error("raft proposal result is unknown")]
    OutcomeUnknown,
    #[error("etcdserver: mvcc: required revision is a future revision")]
    FutureRevision,
    #[error("peer region does not match route")]
    RegionMismatch,
}

/// Region 执行句柄；admission permit 是 per-Region 计数器，clone 共享。
#[derive(Clone)]
pub(crate) struct Peer {
    region_id: u64,
    /// GlobalCtx 注入模式保留；身份消费已上移 `StoreIdentity`，
    /// 后续共享设施仍经此注入。
    #[allow(dead_code)]
    ctx: Arc<GlobalCtx>,
    raft: Raft,
    view_reader: ViewReader,
    permits: Arc<Semaphore>,
    /// 实例级受控完成 gate：clone 共享同一 gate，其他 Peer 不受影响。
    #[cfg(test)]
    gate: Option<Arc<test_gate::TestGate>>,
}

impl Peer {
    pub(crate) fn new(
        region_id: u64,
        ctx: Arc<GlobalCtx>,
        raft: Raft,
        view_reader: ViewReader,
        permits: Arc<Semaphore>,
    ) -> Self {
        Self {
            region_id,
            ctx,
            raft,
            view_reader,
            permits,
            #[cfg(test)]
            gate: None,
        }
    }

    /// 为该 Peer 实例武装受控完成 gate；仅测试使用。
    #[cfg(test)]
    pub(crate) fn with_test_gate(mut self, gate: Arc<test_gate::TestGate>) -> Self {
        self.gate = Some(gate);
        self
    }

    /// 写路径：permit 与 admission 各占同一 deadline 的一段；
    /// admission 成功后立即转交完成任务，请求任务只等待转交结果。
    pub(crate) async fn txn(
        &self,
        route: CommandMeta,
        deadline: Instant,
        command: TxnCommand,
    ) -> Result<TxnOutcome, PeerError> {
        if route.region_id != self.region_id {
            return Err(PeerError::RegionMismatch);
        }
        let permit = timeout_at(deadline, Arc::clone(&self.permits).acquire_owned())
            .await
            .map_err(|_| PeerError::Unavailable)?
            .map_err(|_| PeerError::Unavailable)?;
        let receiver = timeout_at(
            deadline,
            self.raft.client_write_ff(RaftCommand::Txn(command)),
        )
        .await
        .map_err(|_| PeerError::Unavailable)?
        .map_err(|_| PeerError::Unavailable)?;
        #[cfg(test)]
        if let Some(gate) = self.gate.as_ref() {
            gate.notify(test_gate::Event::Admitted);
        }
        #[cfg(test)]
        let gate = self.gate.clone();
        // admission 成功后不得再插入任何 await：取消窗口内 receiver
        // 已存在而 permit 仍归请求任务，任何 await 点的取消都会破坏有界性。
        let (handoff, handoff_rx) = oneshot::channel();
        tokio::spawn(async move {
            // 三分支：丢失与超时不可区分已提交与否；openraft 原生
            // 确定拒绝则可安全重试。
            let response = match receiver.await {
                Err(_) => Err(PeerError::OutcomeUnknown),
                Ok(Err(_rejected)) => Err(PeerError::Unavailable),
                Ok(Ok(response)) => match response.data {
                    RaftOutcome::Txn(outcome) => Ok(outcome),
                    RaftOutcome::None => panic!("txn entry must produce a txn outcome"),
                },
            };
            #[cfg(test)]
            if let Some(gate) = gate.as_ref() {
                gate.notify(test_gate::Event::AtDelivery);
                gate.wait_at_delivery().await;
            }
            let _ = handoff.send(response);
            // permit 释放点：回执终结且结果已交付。
            drop(permit);
        });
        timeout_at(deadline, handoff_rx)
            .await
            .map_err(|_| PeerError::OutcomeUnknown)?
            .map_err(|_| PeerError::OutcomeUnknown)?
    }

    /// 读路径：屏障在请求任务首次 poll 之前移入完成任务并持有
    /// permit 至屏障终结；扫描由请求任务同步完成。
    pub(crate) async fn range(
        &self,
        route: CommandMeta,
        deadline: Instant,
        command: RangeCommand,
    ) -> Result<RangeOutcome, PeerError> {
        if route.region_id != self.region_id {
            return Err(PeerError::RegionMismatch);
        }
        let permit = timeout_at(deadline, Arc::clone(&self.permits).acquire_owned())
            .await
            .map_err(|_| PeerError::Unavailable)?
            .map_err(|_| PeerError::Unavailable)?;
        let raft = self.raft.clone();
        let (handoff, handoff_rx) = oneshot::channel();
        tokio::spawn(async move {
            let barrier = raft.ensure_linearizable().await;
            // permit 随屏障结果转交请求扫描；请求方已消失则此处 drop 即释放。
            let _ = handoff.send((barrier, permit));
        });
        let (barrier, _scan_permit) = timeout_at(deadline, handoff_rx)
            .await
            .map_err(|_| PeerError::Unavailable)?
            .map_err(|_| PeerError::Unavailable)?;
        let read_log_id = barrier.map_err(|_| PeerError::Unavailable)?;
        let view = self.view_reader.load();
        let applied_index = view.last_applied().map_or(0, |log| log.index);
        assert!(
            read_log_id.is_none_or(|log| log.index <= applied_index),
            "published view must not lag behind the linearizable read barrier"
        );
        if command.option().at_revision > view.revision() {
            return Err(PeerError::FutureRevision);
        }
        Ok(view.range(&command))
    }
}

/// 受控完成 gate：只阻塞结果向请求任务的交付，不触碰共识本身。
/// 实例附着于被测 Peer（clone 共享同一 gate），与同进程其他 Peer/测试互不干扰；
/// 仅测试构建存在，生产路径零开销。
#[cfg(test)]
pub(crate) mod test_gate {
    use std::sync::{Arc, Mutex};

    use tokio::sync::{mpsc, oneshot};

    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    pub(crate) enum Event {
        /// client_write_ff admission 成功。
        Admitted,
        /// 完成任务已取得回执、即将交付（gate 生效点）。
        AtDelivery,
    }

    pub(crate) struct TestGate {
        events: Mutex<Option<mpsc::UnboundedSender<Event>>>,
        gate: Mutex<Option<oneshot::Receiver<()>>>,
    }

    impl TestGate {
        /// 以事件流与一次性交付闸门构造。
        pub(crate) fn new(
            events: mpsc::UnboundedSender<Event>,
            gate: oneshot::Receiver<()>,
        ) -> Arc<Self> {
            Arc::new(Self {
                events: Mutex::new(Some(events)),
                gate: Mutex::new(Some(gate)),
            })
        }

        pub(crate) fn notify(&self, event: Event) {
            if let Some(sink) = self
                .events
                .lock()
                .expect("test events lock poisoned")
                .as_ref()
            {
                let _ = sink.send(event);
            }
        }

        /// 一次性交付闸门：武装后的下一次结果交付在此挂起直至释放；
        /// 锁守卫在 await 前释放。
        pub(crate) async fn wait_at_delivery(&self) {
            let gate = self.gate.lock().expect("test gate lock poisoned").take();
            if let Some(gate) = gate {
                let _ = gate.await;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use bytes::Bytes;
    use tokio::sync::{Semaphore, mpsc, oneshot};
    use tokio::time::timeout;

    use super::{test_gate, *};
    use crate::command::{PutCommand, TxnFailure, TxnOption, TxnResult, TxnSuccess};
    use crate::node::GlobalCtx;
    use crate::node::test_support::raft_and_reader;

    fn create_txn(key: &[u8], value: &[u8]) -> TxnCommand {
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

    fn meta(region_id: u64) -> CommandMeta {
        CommandMeta {
            cluster_id: 1,
            member_id: 1,
            region_id,
        }
    }

    fn far_deadline() -> Instant {
        Instant::now() + Duration::from_secs(60)
    }

    async fn peer() -> Peer {
        let (raft, view_reader) = raft_and_reader().await;
        Peer::new(
            1,
            Arc::new(GlobalCtx {
                cluster_id: 1,
                member_id: 1,
            }),
            raft,
            view_reader,
            Arc::new(Semaphore::new(8)),
        )
    }

    #[tokio::test]
    async fn test_peer_mismatched_region_rejected() {
        let peer = peer().await;
        let error = peer
            .txn(
                meta(2),
                far_deadline(),
                create_txn(b"/registry/pods/default/p", b"v"),
            )
            .await
            .unwrap_err();
        assert_eq!(error, PeerError::RegionMismatch);
    }

    /// 形状门禁：gate 挡住 A 的结果交付时，B 仍完成 admission——
    /// 串行 actor 下不可能。watchdog 只作死锁保险，不作延迟门槛。
    #[tokio::test]
    async fn test_gate_txn_admission_overlap() {
        let (events_tx, mut events_rx) = mpsc::unbounded_channel();
        let (release_tx, release_rx) = oneshot::channel();
        let gate = test_gate::TestGate::new(events_tx, release_rx);
        let peer = peer().await.with_test_gate(gate);

        let task_a = {
            let peer = peer.clone();
            tokio::spawn(async move {
                peer.txn(
                    meta(1),
                    far_deadline(),
                    create_txn(b"/registry/pods/default/a", b"va"),
                )
                .await
            })
        };
        assert_eq!(events_rx.recv().await, Some(test_gate::Event::Admitted));
        assert_eq!(events_rx.recv().await, Some(test_gate::Event::AtDelivery));

        let task_b = {
            let peer = peer.clone();
            tokio::spawn(async move {
                peer.txn(
                    meta(1),
                    far_deadline(),
                    create_txn(b"/registry/pods/default/b", b"vb"),
                )
                .await
            })
        };
        let admitted = timeout(Duration::from_secs(5), events_rx.recv())
            .await
            .expect("watchdog: B must reach admission while A is gated");
        assert_eq!(admitted, Some(test_gate::Event::Admitted));

        release_tx.send(()).expect("gate receiver must be alive");
        let outcome_a = task_a.await.unwrap().unwrap();
        let outcome_b = task_b.await.unwrap().unwrap();
        assert!(matches!(outcome_a.result, TxnResult::AppliedPut(_)));
        assert!(matches!(outcome_b.result, TxnResult::AppliedPut(_)));
        assert!(outcome_a.raft_term >= 1);
        assert!(outcome_b.raft_term >= 1);
        assert_ne!(outcome_a.revision, outcome_b.revision);
    }
}
