use std::sync::Arc;

use tokio::sync::{mpsc, oneshot};
use tokio::time::{Instant, timeout_at};

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub(crate) enum PeerAddressFailure {
    #[error("peer address discovery deadline exceeded")]
    DeadlineExceeded,
    #[error("peer address discovery closed")]
    Closed,
    #[error("store has not registered its current address")]
    StoreNotFound,
    #[error("peer address discovery unavailable: {0}")]
    Unavailable(Arc<str>),
    #[error("invalid peer address discovery response: {0}")]
    InvalidResponse(Arc<str>),
}

pub(crate) struct PeerAddressRequest {
    pub(crate) store_id: u64,
    pub(crate) deadline: Instant,
    pub(crate) reply: oneshot::Sender<Result<String, PeerAddressFailure>>,
}

pub(crate) async fn peer_address(
    sender: &mpsc::Sender<PeerAddressRequest>,
    store_id: u64,
    deadline: Instant,
) -> Result<String, PeerAddressFailure> {
    let (reply, receiver) = oneshot::channel();
    match timeout_at(
        deadline,
        sender.send(PeerAddressRequest {
            store_id,
            deadline,
            reply,
        }),
    )
    .await
    {
        Err(_) => return Err(PeerAddressFailure::DeadlineExceeded),
        Ok(Err(_)) => return Err(PeerAddressFailure::Closed),
        Ok(Ok(())) => {}
    }
    match timeout_at(deadline, receiver).await {
        Err(_) => Err(PeerAddressFailure::DeadlineExceeded),
        Ok(Err(_)) => Err(PeerAddressFailure::Closed),
        Ok(Ok(result)) => result,
    }
}
