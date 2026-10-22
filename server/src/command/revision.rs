use std::num::NonZeroU32;
use std::sync::Arc;

use tokio::sync::{mpsc, oneshot};
use tokio::time::{Instant, timeout_at};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct TsoRange {
    pub(crate) first_revision: i64,
    pub(crate) count: NonZeroU32,
    pub(crate) current_revision: i64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum RevisionFailure {
    DeadlineExceeded,
    Closed,
    Transport(Arc<str>),
    Remote(Arc<str>),
    Protocol(Arc<str>),
}

pub(crate) enum RevisionRequest {
    Allocate {
        count: NonZeroU32,
        min_revision: i64,
        deadline: Instant,
        reply: oneshot::Sender<Result<TsoRange, RevisionFailure>>,
    },
    Peek {
        min_revision: i64,
        deadline: Instant,
        reply: oneshot::Sender<Result<i64, RevisionFailure>>,
    },
}

pub(crate) async fn allocate_revision(
    sender: &mpsc::Sender<RevisionRequest>,
    count: NonZeroU32,
    min_revision: i64,
    deadline: Instant,
) -> Result<TsoRange, RevisionFailure> {
    let (reply, receiver) = oneshot::channel();
    request(
        sender,
        RevisionRequest::Allocate {
            count,
            min_revision,
            deadline,
            reply,
        },
        receiver,
        deadline,
    )
    .await
}

pub(crate) async fn peek_revision(
    sender: &mpsc::Sender<RevisionRequest>,
    min_revision: i64,
    deadline: Instant,
) -> Result<i64, RevisionFailure> {
    let (reply, receiver) = oneshot::channel();
    request(
        sender,
        RevisionRequest::Peek {
            min_revision,
            deadline,
            reply,
        },
        receiver,
        deadline,
    )
    .await
}

async fn request<T>(
    sender: &mpsc::Sender<RevisionRequest>,
    request: RevisionRequest,
    receiver: oneshot::Receiver<Result<T, RevisionFailure>>,
    deadline: Instant,
) -> Result<T, RevisionFailure> {
    match timeout_at(deadline, sender.send(request)).await {
        Err(_) => return Err(RevisionFailure::DeadlineExceeded),
        Ok(Err(_)) => return Err(RevisionFailure::Closed),
        Ok(Ok(())) => {}
    }
    match timeout_at(deadline, receiver).await {
        Err(_) => Err(RevisionFailure::DeadlineExceeded),
        Ok(Err(_)) => Err(RevisionFailure::Closed),
        Ok(Ok(result)) => result,
    }
}

#[cfg(test)]
#[path = "../../tests/unit/command/revision.rs"]
mod tests;
