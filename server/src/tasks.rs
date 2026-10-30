use std::any::Any;
use std::collections::VecDeque;
use std::panic::resume_unwind;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex as StdMutex};

use tokio::sync::Notify;
use tokio::task::{JoinError, JoinSet};

pub(crate) fn join_error(error: JoinError) -> JoinError {
    match error.try_into_panic() {
        Ok(payload) => resume_unwind(payload),
        Err(error) => error,
    }
}

pub(crate) async fn drain_workers<W, E, J>(
    workers: &mut JoinSet<(W, Result<(), E>)>,
    join_error: J,
    panic: &mut Option<Box<dyn Any + Send>>,
) -> Option<E>
where
    W: std::fmt::Display + 'static,
    E: std::fmt::Debug + 'static,
    J: Fn(JoinError) -> E + 'static,
{
    let mut failure = None;
    while let Some(joined) = workers.join_next().await {
        match joined {
            Ok((_, Ok(()))) => {}
            Ok((worker, Err(error))) => {
                if failure.is_some() {
                    tracing::error!(event = "worker.failed", phase = "drain", worker = %worker, error = ?error);
                } else {
                    failure = Some(error);
                }
            }
            Err(error) if error.is_panic() => {
                if panic.is_none() {
                    *panic = Some(error.into_panic());
                }
            }
            Err(error) => {
                let error = join_error(error);
                if failure.is_some() {
                    tracing::error!(event = "worker.failed", phase = "drain", worker = "join", error = ?error);
                } else {
                    failure = Some(error);
                }
            }
        }
    }
    failure
}
#[derive(Debug, thiserror::Error)]
pub(crate) enum TaskSetError {
    #[error("task set is closed to new root tasks")]
    Closed,
    #[error("managed data task was cancelled unexpectedly")]
    Cancelled {
        #[source]
        source: tokio::task::JoinError,
    },
}

enum TaskEnd {
    Completed,
    Panicked(tokio::task::JoinError),
    Cancelled(tokio::task::JoinError),
}

impl TaskEnd {
    fn from_join(result: Result<(), tokio::task::JoinError>) -> Self {
        match result {
            Ok(()) => Self::Completed,
            Err(error) if error.is_panic() => Self::Panicked(error),
            Err(error) => Self::Cancelled(error),
        }
    }

    fn settle(self) -> Result<(), TaskSetError> {
        match self {
            Self::Completed => Ok(()),
            Self::Cancelled(error) => Err(TaskSetError::Cancelled { source: error }),
            Self::Panicked(error) => resume_unwind(error.into_panic()),
        }
    }
}

#[derive(Clone)]
pub(crate) struct TaskParent {
    alive: Arc<AtomicBool>,
}

struct ParentLifetime {
    shared: Arc<Shared>,
    alive: Arc<AtomicBool>,
}

impl Drop for ParentLifetime {
    fn drop(&mut self) {
        let _state = self.shared.state.lock().expect("task set lock poisoned");
        self.alive.store(false, Ordering::Release);
    }
}

struct TaskSetState {
    closed: bool,
    live: usize,
    results: VecDeque<TaskEnd>,
}

struct Shared {
    state: StdMutex<TaskSetState>,
    notify: Notify,
}

pub(crate) struct TaskSet {
    shared: Arc<Shared>,
    consumer: AtomicBool,
}

struct ConsumerSlot<'a>(&'a AtomicBool);

impl<'a> ConsumerSlot<'a> {
    fn acquire(flag: &'a AtomicBool) -> Self {
        match flag.compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire) {
            Ok(_) => Self(flag),
            Err(_) => panic!("task set result consumer is already active"),
        }
    }
}

impl Drop for ConsumerSlot<'_> {
    fn drop(&mut self) {
        self.0.store(false, Ordering::Release);
    }
}

impl TaskSet {
    pub(crate) fn new() -> Self {
        Self {
            shared: Arc::new(Shared {
                state: StdMutex::new(TaskSetState {
                    closed: false,
                    live: 0,
                    results: VecDeque::new(),
                }),
                notify: Notify::new(),
            }),
            consumer: AtomicBool::new(false),
        }
    }

    pub(crate) fn spawn<F, Fut>(
        &self,
        parent: Option<&TaskParent>,
        f: F,
    ) -> Result<(), TaskSetError>
    where
        F: FnOnce(TaskParent) -> Fut,
        Fut: std::future::Future<Output = ()> + Send + 'static,
    {
        let mut state = self.shared.state.lock().expect("task set lock poisoned");
        if let Some(parent) = parent {
            assert!(
                parent.alive.load(Ordering::Acquire),
                "child task registered after its parent task terminated"
            );
        }
        if parent.is_none() && state.closed {
            return Err(TaskSetError::Closed);
        }
        state.live += 1;
        drop(state);
        let token = TaskParent {
            alive: Arc::new(AtomicBool::new(true)),
        };
        let lifetime = ParentLifetime {
            shared: Arc::clone(&self.shared),
            alive: Arc::clone(&token.alive),
        };
        let future = f(token);
        let handle = tokio::spawn(async move {
            let _lifetime = lifetime;
            future.await;
        });
        let shared = Arc::clone(&self.shared);
        tokio::spawn(async move {
            let end = TaskEnd::from_join(handle.await);
            let mut state = shared.state.lock().expect("task set lock poisoned");
            state.live -= 1;
            state.results.push_back(end);
            drop(state);
            shared.notify.notify_one();
        });
        self.shared.notify.notify_one();
        Ok(())
    }

    pub(crate) fn close_external_producers(&self) {
        let mut state = self.shared.state.lock().expect("task set lock poisoned");
        state.closed = true;
        drop(state);
        self.shared.notify.notify_one();
    }

    pub(crate) async fn next_completed(&self) -> Option<Result<(), TaskSetError>> {
        let _slot = ConsumerSlot::acquire(&self.consumer);
        loop {
            let notified = self.shared.notify.notified();
            tokio::pin!(notified);
            let ready = {
                let mut state = self.shared.state.lock().expect("task set lock poisoned");
                if let Some(end) = state.results.pop_front() {
                    drop(state);
                    Some(end)
                } else if state.live == 0 && state.closed {
                    return None;
                } else {
                    notified.as_mut().enable();
                    None
                }
            };
            match ready {
                Some(end) => return Some(end.settle()),
                None => notified.await,
            }
        }
    }

    pub(crate) async fn wait(&self) -> Result<(), TaskSetError> {
        {
            let state = self.shared.state.lock().expect("task set lock poisoned");
            assert!(
                state.closed,
                "task set wait requires closed external producers"
            );
        }
        let _slot = ConsumerSlot::acquire(&self.consumer);
        let mut failure = None;
        loop {
            let notified = self.shared.notify.notified();
            tokio::pin!(notified);
            let ready = {
                let mut state = self.shared.state.lock().expect("task set lock poisoned");
                if let Some(end) = state.results.pop_front() {
                    drop(state);
                    Some(end)
                } else if state.live == 0 {
                    return failure.map_or(Ok(()), Err);
                } else {
                    notified.as_mut().enable();
                    None
                }
            };
            match ready {
                Some(end) => {
                    if let Err(error) = end.settle()
                        && failure.is_none()
                    {
                        failure = Some(error);
                    }
                }
                None => notified.await,
            }
        }
    }
}

#[cfg(test)]
#[path = "../tests/unit/tasks.rs"]
mod tests;
