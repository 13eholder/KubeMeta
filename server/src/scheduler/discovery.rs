use tokio::sync::{mpsc, watch};
use tokio::time::timeout_at;

use super::{Client, ClientRunError, Error};
use crate::command::{ControlDecodeError, PeerAddressFailure, PeerAddressRequest};

pub(super) async fn run(
    mut client: Client,
    mut receiver: mpsc::Receiver<PeerAddressRequest>,
    mut stop: watch::Receiver<bool>,
) -> Result<(), ClientRunError> {
    loop {
        if *stop.borrow_and_update() {
            close(&mut receiver);
            return Ok(());
        }
        let mut request = tokio::select! {
            biased;
            changed = stop.changed() => {
                changed.expect("client stop sender must outlive address discovery");
                continue;
            }
            request = receiver.recv() => match request {
                Some(request) => request,
                None => return Err(ClientRunError::AddressRequestsClosed),
            }
        };
        if request.reply.is_closed() {
            continue;
        }
        let operation = client.get_store(request.store_id, request.deadline);
        tokio::pin!(operation);
        let result = loop {
            tokio::select! {
                biased;
                _ = request.reply.closed() => break None,
                changed = stop.changed() => {
                    changed.expect("client stop sender must outlive address discovery");
                    if *stop.borrow_and_update() {
                        let _ = request.reply.send(Err(PeerAddressFailure::Closed));
                        close(&mut receiver);
                        return Ok(());
                    }
                }
                result = timeout_at(request.deadline, &mut operation) => {
                    break Some(match result {
                        Ok(Ok(store)) => Ok(store.peer_address),
                        Ok(Err(error)) => Err(failure(error)),
                        Err(_) => Err(PeerAddressFailure::DeadlineExceeded),
                    });
                }
            }
        };
        if let Some(result) = result {
            let _ = request.reply.send(result);
        }
    }
}

fn failure(error: Error) -> PeerAddressFailure {
    match error {
        Error::DeadlineExceeded => PeerAddressFailure::DeadlineExceeded,
        Error::Decode(ControlDecodeError::Remote(remote)) if remote.is_store_not_found() => {
            PeerAddressFailure::StoreNotFound
        }
        error @ Error::Decode(_) | error @ Error::Endpoint(_) => {
            PeerAddressFailure::InvalidResponse(error.to_string().into())
        }
        error => PeerAddressFailure::Unavailable(error.to_string().into()),
    }
}

fn close(receiver: &mut mpsc::Receiver<PeerAddressRequest>) {
    receiver.close();
    while let Ok(request) = receiver.try_recv() {
        let _ = request.reply.send(Err(PeerAddressFailure::Closed));
    }
}
