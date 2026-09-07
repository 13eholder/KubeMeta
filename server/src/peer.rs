use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use tokio::sync::{mpsc, oneshot, watch};
#[cfg(test)]
use tokio::task::AbortHandle;

use crate::command::{RangeCommand, RangeError, RangeOutcome, TxnCommand, TxnOutcome};
use crate::mvcc::{MvccReader, MvccStateMachine, RangeOption};

const REQUEST_QUEUE_CAPACITY: usize = 256;

#[derive(Debug, thiserror::Error, Clone, Copy, PartialEq, Eq)]
pub(crate) enum PeerError {
    #[error("peer is unavailable")]
    Unavailable,
    #[error("etcdserver: mvcc: required revision is a future revision")]
    FutureRevision,
    #[error(transparent)]
    InvalidRange(#[from] RangeError),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum OwnerExit {
    Running,
    Clean,
    Failed,
}

struct OwnerAvailabilityGuard {
    available: Arc<AtomicBool>,
    #[cfg(test)]
    stopped: watch::Sender<bool>,
}

impl Drop for OwnerAvailabilityGuard {
    fn drop(&mut self) {
        self.available.store(false, Ordering::Release);
        #[cfg(test)]
        self.stopped.send_replace(true);
    }
}

pub(crate) struct Peer {
    requests: Mutex<Option<mpsc::Sender<PeerRequest>>>,
    reader: MvccReader,
    owner_available: Arc<AtomicBool>,
    owner_exit: watch::Receiver<OwnerExit>,
    #[cfg(test)]
    owner_stopped: watch::Receiver<bool>,
    #[cfg(test)]
    owner_abort: AbortHandle,
}

enum PeerRequest {
    Txn {
        command: TxnCommand,
        response: oneshot::Sender<TxnOutcome>,
    },
    #[cfg(test)]
    Pause {
        entered: oneshot::Sender<()>,
        release: oneshot::Receiver<()>,
    },
}

impl Peer {
    pub(crate) fn new() -> Self {
        let (state_machine, reader) = MvccStateMachine::new();
        let (requests, receiver) = mpsc::channel(REQUEST_QUEUE_CAPACITY);
        let owner_available = Arc::new(AtomicBool::new(true));
        #[cfg(test)]
        let (owner_stopped_sender, owner_stopped) = watch::channel(false);
        let (owner_exit_sender, owner_exit) = watch::channel(OwnerExit::Running);
        let owner_guard = OwnerAvailabilityGuard {
            available: Arc::clone(&owner_available),
            #[cfg(test)]
            stopped: owner_stopped_sender,
        };
        let owner = tokio::spawn(run_owner(state_machine, receiver, owner_guard));
        #[cfg(test)]
        let owner_abort = owner.abort_handle();
        tokio::spawn(async move {
            let exit = if owner.await.is_ok() {
                OwnerExit::Clean
            } else {
                OwnerExit::Failed
            };
            owner_exit_sender.send_replace(exit);
        });
        Self {
            requests: Mutex::new(Some(requests)),
            reader,
            owner_available,
            owner_exit,
            #[cfg(test)]
            owner_stopped,
            #[cfg(test)]
            owner_abort,
        }
    }

    pub(crate) async fn txn(&self, command: TxnCommand) -> Result<TxnOutcome, PeerError> {
        let sender = self
            .requests
            .lock()
            .map_err(|_| PeerError::Unavailable)?
            .as_ref()
            .cloned()
            .ok_or(PeerError::Unavailable)?;
        let (response, receiver) = oneshot::channel();
        sender
            .send(PeerRequest::Txn { command, response })
            .await
            .map_err(|_| PeerError::Unavailable)?;
        receiver.await.map_err(|_| PeerError::Unavailable)
    }

    pub(crate) fn range(&self, command: RangeCommand) -> Result<RangeOutcome, PeerError> {
        if !self.accepting_requests()? {
            return Err(PeerError::Unavailable);
        }
        let snapshot = self.reader.load();
        if command.revision > snapshot.revision() {
            return Err(PeerError::FutureRevision);
        }
        let outcome = snapshot
            .range(
                &command.key,
                &command.range_end,
                RangeOption {
                    at_revision: command.revision,
                    limit: command.limit,
                    count_only: command.count_only,
                    keys_only: command.keys_only,
                },
            )
            .map_err(PeerError::InvalidRange)?;
        if !self.owner_available.load(Ordering::Acquire) {
            return Err(PeerError::Unavailable);
        }
        Ok(outcome)
    }

    pub(crate) fn begin_shutdown(&self) {
        let sender = match self.requests.lock() {
            Ok(mut requests) => requests.take(),
            Err(poisoned) => poisoned.into_inner().take(),
        };
        drop(sender);
    }

    pub(crate) async fn shutdown(&self) -> Result<(), PeerError> {
        self.begin_shutdown();
        self.wait_for_owner().await
    }

    fn accepting_requests(&self) -> Result<bool, PeerError> {
        let accepting = self
            .requests
            .lock()
            .map_err(|_| PeerError::Unavailable)?
            .is_some();
        Ok(accepting && self.owner_available.load(Ordering::Acquire))
    }

    async fn wait_for_owner(&self) -> Result<(), PeerError> {
        let mut owner_exit = self.owner_exit.clone();
        while *owner_exit.borrow_and_update() == OwnerExit::Running {
            owner_exit
                .changed()
                .await
                .map_err(|_| PeerError::Unavailable)?;
        }
        match *owner_exit.borrow() {
            OwnerExit::Clean => Ok(()),
            OwnerExit::Running | OwnerExit::Failed => Err(PeerError::Unavailable),
        }
    }

    #[cfg(test)]
    async fn pause_owner(&self) -> (oneshot::Receiver<()>, oneshot::Sender<()>) {
        let sender = self.requests.lock().unwrap().as_ref().unwrap().clone();
        let (entered_sender, entered) = oneshot::channel();
        let (release, release_receiver) = oneshot::channel();
        sender
            .send(PeerRequest::Pause {
                entered: entered_sender,
                release: release_receiver,
            })
            .await
            .unwrap();
        (entered, release)
    }

    #[cfg(test)]
    fn abort_owner(&self) {
        self.owner_abort.abort();
    }

    #[cfg(test)]
    async fn wait_for_owner_stopped(&self) {
        let mut stopped = self.owner_stopped.clone();
        while !*stopped.borrow_and_update() {
            stopped.changed().await.unwrap();
        }
    }
}

async fn run_owner(
    mut state_machine: MvccStateMachine,
    mut receiver: mpsc::Receiver<PeerRequest>,
    _availability_guard: OwnerAvailabilityGuard,
) {
    while let Some(request) = receiver.recv().await {
        match request {
            PeerRequest::Txn { command, response } => {
                let _ = response.send(state_machine.apply_txn(command));
            }
            #[cfg(test)]
            PeerRequest::Pause { entered, release } => {
                let _ = entered.send(());
                let _ = release.await;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    mod peer {
        use std::collections::HashSet;
        use std::sync::Arc;

        use bytes::Bytes;

        use super::super::*;
        use crate::command::{
            Compare, PutCommand, RangeCommand, TxnCommand, TxnFailure, TxnSuccess,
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
            RangeCommand {
                key,
                range_end: Bytes::new(),
                limit: 0,
                revision: 0,
                count_only: false,
                keys_only: false,
            }
        }

        #[tokio::test]
        async fn test_peer_concurrent_writes() {
            let peer = Arc::new(Peer::new());
            let mut tasks = Vec::new();
            for index in 0..16 {
                let peer = Arc::clone(&peer);
                tasks.push(tokio::spawn(async move {
                    let key = Bytes::from(format!("/registry/pods/default/pod-{index}"));
                    let revision = peer
                        .txn(create_txn(key.clone(), Bytes::from_static(b"value")))
                        .await
                        .unwrap()
                        .revision;
                    (key, revision)
                }));
            }

            let mut revisions = HashSet::new();
            let mut keys = Vec::new();
            for task in tasks {
                let (key, revision) = task.await.unwrap();
                assert!(revision > 0);
                assert!(revisions.insert(revision));
                keys.push(key);
            }
            assert_eq!(revisions.len(), 16);
            for key in keys {
                let range = peer.range(point(key)).unwrap();
                assert_eq!(range.result.kvs.len(), 1);
            }
            peer.shutdown().await.unwrap();
        }

        #[tokio::test]
        async fn test_peer_shutdown_drains_accepted_txn() {
            let peer = Arc::new(Peer::new());
            let (entered, release) = peer.pause_owner().await;
            entered.await.unwrap();

            let sender = peer.requests.lock().unwrap().as_ref().unwrap().clone();
            let (response, outcome) = oneshot::channel();
            sender
                .send(PeerRequest::Txn {
                    command: create_txn(
                        Bytes::from_static(b"/registry/pods/default/pod-a"),
                        Bytes::from_static(b"value"),
                    ),
                    response,
                })
                .await
                .unwrap();
            drop(sender);

            let shutdown_peer = Arc::clone(&peer);
            let shutdown = tokio::spawn(async move { shutdown_peer.shutdown().await });
            release.send(()).unwrap();

            assert!(outcome.await.unwrap().revision > 0);
            shutdown.await.unwrap().unwrap();

            let txn_error = peer
                .txn(create_txn(
                    Bytes::from_static(b"/registry/pods/default/rejected"),
                    Bytes::from_static(b"value"),
                ))
                .await
                .unwrap_err();
            assert_eq!(txn_error, PeerError::Unavailable);
            let range_error = peer
                .range(point(Bytes::from_static(b"/registry/pods/default/pod-a")))
                .unwrap_err();
            assert_eq!(range_error, PeerError::Unavailable);
        }

        #[tokio::test]
        async fn test_peer_shutdown_cancellation() {
            let peer = Arc::new(Peer::new());
            let (entered, release) = peer.pause_owner().await;
            entered.await.unwrap();

            let mut first = Box::pin(peer.shutdown());
            let mut second = Box::pin(peer.shutdown());
            std::future::poll_fn(|context| {
                assert!(first.as_mut().poll(context).is_pending());
                assert!(second.as_mut().poll(context).is_pending());
                std::task::Poll::Ready(())
            })
            .await;
            assert!(peer.requests.lock().unwrap().is_none());

            drop(first);
            release.send(()).unwrap();
            second.await.unwrap();
        }

        #[tokio::test]
        async fn test_peer_owner_failure() {
            let peer = Peer::new();
            peer.abort_owner();
            peer.wait_for_owner_stopped().await;

            assert_eq!(
                peer.range(point(Bytes::from_static(b"/registry/pods/default/pod-a")))
                    .unwrap_err(),
                PeerError::Unavailable
            );
            let txn_error = peer
                .txn(create_txn(
                    Bytes::from_static(b"/registry/pods/default/pod-a"),
                    Bytes::from_static(b"value"),
                ))
                .await
                .unwrap_err();
            assert_eq!(txn_error, PeerError::Unavailable);
            assert_eq!(peer.wait_for_owner().await, Err(PeerError::Unavailable));
            assert_eq!(peer.shutdown().await, Err(PeerError::Unavailable));
        }
    }
}
