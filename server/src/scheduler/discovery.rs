use tokio::sync::{mpsc, oneshot, watch};

use super::{Client, ClientRunError, SchedulerError};

pub(crate) struct PeerAddressRequest {
    pub(crate) store_id: u64,
    pub(crate) reply: oneshot::Sender<Result<String, SchedulerError>>,
}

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
                return Ok(());
            }
            let request = tokio::select! {
                biased;
                changed = self.stop.changed() => {
                    changed.expect("client stop sender must outlive address discovery");
                    if *self.stop.borrow_and_update() {
                        return Ok(());
                    }
                    continue;
                }
                request = self.requests.recv() => match request {
                    Some(request) => request,
                    None => return Err(ClientRunError::InputClosed),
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
                        return;
                    }
                }
                result = &mut operation => {
                    break result.map(|store| store.peer_address);
                }
            }
        };
        let _ = request.reply.send(result);
    }
}

#[cfg(test)]
#[path = "../../tests/unit/scheduler/discovery.rs"]
mod tests;
