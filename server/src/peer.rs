use std::sync::{Mutex, MutexGuard};

use crate::command::{RangeCommand, RangeOutcome, TxnCommand, TxnOutcome};
use crate::mvcc::{MvccReader, MvccStateMachine};

#[derive(Debug, thiserror::Error, Clone, Copy, PartialEq, Eq)]
pub enum PeerError {
    #[error("peer is unavailable")]
    Unavailable,
    #[error("etcdserver: mvcc: required revision is a future revision")]
    FutureRevision,
}

/// Peer 是状态机的唯一 owner：txn 在锁内直接 apply，关闭即 take，
/// owner panic 由锁中毒 fail-closed。锁内不得出现 await 点。
pub(crate) struct Peer {
    state: Mutex<Option<MvccStateMachine>>,
    reader: MvccReader,
}

impl Peer {
    pub(crate) fn new() -> Self {
        let (state_machine, reader) = MvccStateMachine::new();
        Self {
            state: Mutex::new(Some(state_machine)),
            reader,
        }
    }

    pub(crate) fn txn(&self, command: TxnCommand) -> Result<TxnOutcome, PeerError> {
        let mut state = self.lock()?;
        let machine = state.as_mut().ok_or(PeerError::Unavailable)?;
        Ok(machine.apply_txn(command))
    }

    pub(crate) fn range(&self, command: RangeCommand) -> Result<RangeOutcome, PeerError> {
        if !self.accepting_requests()? {
            return Err(PeerError::Unavailable);
        }
        let snapshot = self.reader.load();
        if command.option().at_revision > snapshot.revision() {
            return Err(PeerError::FutureRevision);
        }
        Ok(snapshot.range(&command))
    }

    pub(crate) fn begin_shutdown(&self) {
        match self.state.lock() {
            Ok(mut state) => state.take(),
            Err(poisoned) => poisoned.into_inner().take(),
        };
    }

    /// 关闭即 drain：lock 等待在途 txn 释放，take 后新请求被拒绝。
    pub(crate) fn shutdown(&self) -> Result<(), PeerError> {
        self.lock()?.take();
        Ok(())
    }

    fn lock(&self) -> Result<MutexGuard<'_, Option<MvccStateMachine>>, PeerError> {
        self.state.lock().map_err(|_| PeerError::Unavailable)
    }

    fn accepting_requests(&self) -> Result<bool, PeerError> {
        Ok(self.lock()?.is_some())
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashSet;
    use std::sync::{Arc, Barrier, mpsc};
    use std::time::Duration;

    use bytes::Bytes;

    use super::*;
    use crate::command::{
        Compare, PutCommand, RangeCommand, RangeOption, TxnCommand, TxnFailure, TxnResult,
        TxnSuccess,
    };

    fn create_txn(key: Bytes, value: Bytes) -> TxnCommand {
        TxnCommand {
            key,
            compare: Compare::ModRevision(0),
            success: TxnSuccess::Put(PutCommand { value, lease_id: 0 }),
            failure: TxnFailure::Nothing,
        }
    }

    fn point(key: Bytes) -> RangeCommand {
        RangeCommand::new(key, Bytes::new(), RangeOption::default()).unwrap()
    }

    #[test]
    fn test_peer_concurrent_writes() {
        let peer = Arc::new(Peer::new());
        let results = std::thread::scope(|scope| {
            let tasks: Vec<_> = (0..16)
                .map(|index| {
                    let peer = Arc::clone(&peer);
                    scope.spawn(move || {
                        let key = Bytes::from(format!("/registry/pods/default/pod-{index}"));
                        let revision = peer
                            .txn(create_txn(key.clone(), Bytes::from_static(b"value")))
                            .unwrap()
                            .revision;
                        (key, revision)
                    })
                })
                .collect();
            tasks
                .into_iter()
                .map(|task| task.join().unwrap())
                .collect::<Vec<_>>()
        });

        let mut revisions = HashSet::new();
        let mut keys = Vec::new();
        for (key, revision) in results {
            assert!(revision > 0);
            assert!(revisions.insert(revision));
            keys.push(key);
        }
        assert_eq!(revisions.len(), 16);
        for key in keys {
            let range = peer.range(point(key)).unwrap();
            assert_eq!(range.result.kvs.len(), 1);
        }
        peer.shutdown().unwrap();
    }

    #[test]
    fn test_peer_cas_conflict() {
        let peer = Peer::new();
        let key = Bytes::from_static(b"/registry/pods/default/pod-a");
        let created = peer
            .txn(create_txn(key.clone(), Bytes::from_static(b"initial")))
            .unwrap();
        let barrier = Barrier::new(2);
        let outcomes = std::thread::scope(|scope| {
            let tasks = [b"first".as_slice(), b"second".as_slice()].map(|value| {
                let peer = &peer;
                let barrier = &barrier;
                let command = TxnCommand {
                    key: key.clone(),
                    compare: Compare::ModRevision(created.revision),
                    success: TxnSuccess::Put(PutCommand {
                        value: Bytes::from_static(value),
                        lease_id: 0,
                    }),
                    failure: TxnFailure::ReadCurrent,
                };
                scope.spawn(move || {
                    barrier.wait();
                    (value, peer.txn(command).unwrap())
                })
            });
            tasks.map(|task| task.join().unwrap())
        });
        let [(first_value, first), (second_value, second)] = outcomes;
        let (winning_value, winner, loser) = match (&first.result, &second.result) {
            (TxnResult::Applied(_), TxnResult::CompareFailed(_)) => (first_value, &first, &second),
            (TxnResult::CompareFailed(_), TxnResult::Applied(_)) => (second_value, &second, &first),
            results => panic!("same-revision CAS must have exactly one winner: {results:?}"),
        };
        let TxnResult::Applied(Some(written)) = &winner.result else {
            panic!("winning put must return its record");
        };
        assert!(winner.revision > created.revision);
        assert_eq!(written.value.as_deref(), Some(winning_value));
        assert_eq!(written.create_revision, created.revision);
        assert_eq!(written.mod_revision, winner.revision);
        assert_eq!(written.version, 2);
        assert_eq!(loser.revision, winner.revision);
        assert_eq!(
            loser.result,
            TxnResult::CompareFailed(Some(written.clone()))
        );
        let range = peer.range(point(key)).unwrap();
        assert_eq!(range.revision, winner.revision);
        assert_eq!(range.result.kvs, vec![written.clone()]);
        peer.shutdown().unwrap();
    }

    #[test]
    fn test_peer_shutdown_unavailable() {
        let peer = Peer::new();
        let created = peer
            .txn(create_txn(
                Bytes::from_static(b"/registry/pods/default/pod-a"),
                Bytes::from_static(b"value"),
            ))
            .unwrap();
        assert!(created.revision > 0);

        peer.shutdown().unwrap();

        let txn_error = peer
            .txn(create_txn(
                Bytes::from_static(b"/registry/pods/default/rejected"),
                Bytes::from_static(b"value"),
            ))
            .unwrap_err();
        assert_eq!(txn_error, PeerError::Unavailable);
        let range_error = peer
            .range(point(Bytes::from_static(b"/registry/pods/default/pod-a")))
            .unwrap_err();
        assert_eq!(range_error, PeerError::Unavailable);
    }

    #[test]
    fn test_peer_shutdown_drains() {
        let peer = Peer::new();
        let key = Bytes::from_static(b"/registry/pods/default/in-flight");
        let (started, starting) = mpsc::sync_channel(0);
        let (completed, completion) = mpsc::channel();

        let applied = std::thread::scope(|scope| {
            // 持有真实 apply 临界区，不向生产路径添加测试钩子。
            let mut in_flight = peer.state.lock().unwrap();
            let peer = &peer;
            let task = scope.spawn(move || {
                started.send(()).unwrap();
                completed.send(peer.shutdown()).unwrap();
            });
            starting.recv_timeout(Duration::from_secs(5)).unwrap();
            // 握手后给 shutdown 一个受限观察窗口；不得提前返回成功或失败。
            let early = completion.recv_timeout(Duration::from_millis(100));
            let applied = in_flight
                .as_mut()
                .unwrap()
                .apply_txn(create_txn(key.clone(), Bytes::from_static(b"value")));
            drop(in_flight);
            task.join().unwrap();
            assert_eq!(early, Err(mpsc::RecvTimeoutError::Timeout));
            completion
                .recv_timeout(Duration::from_secs(5))
                .unwrap()
                .unwrap();
            applied
        });
        assert!(matches!(applied.result, TxnResult::Applied(Some(_))));
        let published = peer.reader.load().range(&point(key));
        assert_eq!(published.revision, applied.revision);
        assert_eq!(published.result.kvs.len(), 1);
        assert_eq!(
            published.result.kvs[0].value.as_deref(),
            Some(b"value".as_slice())
        );

        let txn_error = peer
            .txn(create_txn(
                Bytes::from_static(b"/registry/pods/default/rejected"),
                Bytes::from_static(b"value"),
            ))
            .unwrap_err();
        assert_eq!(txn_error, PeerError::Unavailable);
    }

    #[test]
    fn test_peer_owner_failure() {
        let peer = Arc::new(Peer::new());
        let poisoner = {
            let peer = Arc::clone(&peer);
            std::thread::spawn(move || {
                let _guard = peer.state.lock().unwrap();
                panic!("owner failed");
            })
        };
        assert!(poisoner.join().is_err());

        let range_error = peer
            .range(point(Bytes::from_static(b"/registry/pods/default/pod-a")))
            .unwrap_err();
        assert_eq!(range_error, PeerError::Unavailable);
        let txn_error = peer
            .txn(create_txn(
                Bytes::from_static(b"/registry/pods/default/pod-a"),
                Bytes::from_static(b"value"),
            ))
            .unwrap_err();
        assert_eq!(txn_error, PeerError::Unavailable);
        assert_eq!(peer.shutdown(), Err(PeerError::Unavailable));
    }
}
