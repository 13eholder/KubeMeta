use std::sync::Arc;

use tokio::sync::{mpsc, watch};
use tokio::time::timeout_at;

use super::{Client, ClientRunError, SchedulerError};
use crate::command::{RevisionFailure, RevisionRequest};

pub(crate) struct TsoWorker {
    client: Client,
    requests: mpsc::Receiver<RevisionRequest>,
    stop: watch::Receiver<bool>,
}

impl TsoWorker {
    pub(crate) fn new(
        client: Client,
        requests: mpsc::Receiver<RevisionRequest>,
        stop: watch::Receiver<bool>,
    ) -> Self {
        Self {
            client,
            requests,
            stop,
        }
    }

    pub(crate) async fn run(mut self) -> Result<(), ClientRunError> {
        loop {
            if *self.stop.borrow_and_update() {
                self.stop().await;
                return Ok(());
            }
            let request = tokio::select! {
                biased;
                changed = self.stop.changed() => {
                    changed.expect("client stop sender must outlive the TSO worker");
                    if *self.stop.borrow_and_update() {
                        self.stop().await;
                        return Ok(());
                    }
                    continue;
                }
                request = self.requests.recv() => match request {
                    Some(request) => request,
                    None => return Err(ClientRunError::RevisionRequestsClosed),
                }
            };
            self.handle(request).await;
        }
    }

    async fn handle(&mut self, request: RevisionRequest) {
        let mut stop = self.stop.clone();
        match request {
            RevisionRequest::Allocate {
                count,
                min_revision,
                deadline,
                mut reply,
            } => {
                if reply.is_closed() {
                    return;
                }
                let operation = self.client.tso_allocate(count, min_revision);
                tokio::pin!(operation);
                let result = loop {
                    tokio::select! {
                        biased;
                        _ = reply.closed() => return,
                        changed = stop.changed() => {
                            changed.expect("client stop sender must outlive the TSO exchange");
                            if *stop.borrow_and_update() {
                                let _ = reply.send(Err(RevisionFailure::Closed));
                                return;
                            }
                        }
                        result = timeout_at(deadline, &mut operation) => {
                            break match result {
                                Ok(Ok(range)) => Ok(range),
                                Ok(Err(source)) => Err(revision_failure(source)),
                                Err(_) => Err(RevisionFailure::DeadlineExceeded),
                            };
                        }
                    }
                };
                let _ = reply.send(result);
            }
            RevisionRequest::Peek {
                min_revision,
                deadline,
                mut reply,
            } => {
                if reply.is_closed() {
                    return;
                }
                let operation = self.client.tso_peek(min_revision);
                tokio::pin!(operation);
                let result = loop {
                    tokio::select! {
                        biased;
                        _ = reply.closed() => return,
                        changed = stop.changed() => {
                            changed.expect("client stop sender must outlive the TSO exchange");
                            if *stop.borrow_and_update() {
                                let _ = reply.send(Err(RevisionFailure::Closed));
                                return;
                            }
                        }
                        result = timeout_at(deadline, &mut operation) => {
                            break match result {
                                Ok(Ok(revision)) => Ok(revision),
                                Ok(Err(source)) => Err(revision_failure(source)),
                                Err(_) => Err(RevisionFailure::DeadlineExceeded),
                            };
                        }
                    }
                };
                let _ = reply.send(result);
            }
        }
    }

    async fn stop(&mut self) {
        self.requests.close();
        while let Ok(request) = self.requests.try_recv() {
            reject_request(request);
        }
    }
}

fn revision_failure(source: SchedulerError) -> RevisionFailure {
    RevisionFailure::Diagnostic(Arc::from(source.to_string()))
}

fn reject_request(request: RevisionRequest) {
    match request {
        RevisionRequest::Allocate { reply, .. } => {
            let _ = reply.send(Err(RevisionFailure::Closed));
        }
        RevisionRequest::Peek { reply, .. } => {
            let _ = reply.send(Err(RevisionFailure::Closed));
        }
    }
}

#[cfg(test)]
#[path = "../../tests/unit/scheduler/tso.rs"]
mod tests;
