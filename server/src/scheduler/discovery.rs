use tokio::sync::{mpsc, watch};
use tokio::time::timeout_at;

use super::{Client, ClientRunError, SchedulerError};
use crate::command::{PeerAddressFailure, PeerAddressRequest};

pub(crate) struct AddressWorker {
    client: Client,
    requests: mpsc::Receiver<PeerAddressRequest>,
    stop: watch::Receiver<bool>,
}

impl AddressWorker {
    pub(crate) fn new(
        client: Client,
        requests: mpsc::Receiver<PeerAddressRequest>,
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
                    changed.expect("client stop sender must outlive address discovery");
                    if *self.stop.borrow_and_update() {
                        self.stop().await;
                        return Ok(());
                    }
                    continue;
                }
                request = self.requests.recv() => match request {
                    Some(request) => request,
                    None => return Err(ClientRunError::AddressRequestsClosed),
                }
            };
            self.handle(request).await;
        }
    }

    async fn handle(&mut self, mut request: PeerAddressRequest) {
        if request.reply.is_closed() {
            return;
        }
        let mut stop = self.stop.clone();
        let operation = self.client.get_store(request.store_id);
        tokio::pin!(operation);
        let result = loop {
            tokio::select! {
                biased;
                _ = request.reply.closed() => return,
                changed = stop.changed() => {
                    changed.expect("client stop sender must outlive address discovery");
                    if *stop.borrow_and_update() {
                        let _ = request.reply.send(Err(PeerAddressFailure::Closed));
                        return;
                    }
                }
                result = timeout_at(request.deadline, &mut operation) => {
                    break match result {
                        Ok(Ok(store)) => Ok(store.peer_address),
                        Ok(Err(source)) => Err(failure(source)),
                        Err(_) => Err(PeerAddressFailure::DeadlineExceeded),
                    };
                }
            }
        };
        let _ = request.reply.send(result);
    }

    async fn stop(&mut self) {
        self.requests.close();
        while let Ok(request) = self.requests.try_recv() {
            let _ = request.reply.send(Err(PeerAddressFailure::Closed));
        }
    }
}

fn failure(source: SchedulerError) -> PeerAddressFailure {
    if source.is_store_not_found() {
        PeerAddressFailure::StoreNotFound
    } else {
        PeerAddressFailure::InvalidResponse(source.to_string().into())
    }
}

#[cfg(test)]
#[path = "../../tests/unit/scheduler/discovery.rs"]
mod tests;
