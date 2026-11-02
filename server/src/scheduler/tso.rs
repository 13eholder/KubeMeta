use std::sync::Arc;

use kubemeta_proto::kubemeta as native;
use kubemeta_proto::kubemeta::scheduler_client::SchedulerClient;
use tokio::sync::{mpsc, oneshot, watch};
use tokio::time::{Instant, sleep_until, timeout_at};
use tonic::codegen::tokio_stream::wrappers::ReceiverStream;
use tonic::transport::Channel;
use tonic::{Status, Streaming};

use super::convert::{tso_allocate_request, tso_peek_request, validate};
use super::{Client, ClientRunError, Error};
use crate::command::{RevisionFailure, RevisionRequest};

const TSO_STREAM_BUFFER: usize = 1;

struct TsoStream {
    requests: mpsc::Sender<native::TsoRequest>,
    responses: Streaming<native::TsoResponse>,
}

struct StreamExchange<'a> {
    stream: &'a mut Option<TsoStream>,
    completed: bool,
}

impl Drop for StreamExchange<'_> {
    fn drop(&mut self) {
        if !self.completed {
            self.stream.take();
        }
    }
}

pub(super) async fn run(
    client: Client,
    mut receiver: mpsc::Receiver<RevisionRequest>,
    mut stop: watch::Receiver<bool>,
) -> Result<(), ClientRunError> {
    let mut stream = None;
    loop {
        if *stop.borrow_and_update() {
            receiver.close();
            settle_requests(&mut receiver);
            return Ok(());
        }
        let request = tokio::select! {
            biased;
            changed = stop.changed() => {
                changed.expect("client stop sender must outlive the TSO worker");
                if *stop.borrow_and_update() {
                    receiver.close();
                    settle_requests(&mut receiver);
                    return Ok(());
                }
                continue;
            }
            request = receiver.recv() => match request {
                Some(request) => request,
                None => return Err(ClientRunError::RevisionRequestsClosed),
            }
        };
        match process_request(&client, &mut stream, request, &mut stop).await {
            RequestOutcome::Complete => {}
            RequestOutcome::Stopped => {
                receiver.close();
                settle_requests(&mut receiver);
                return Ok(());
            }
        }
    }
}

enum RequestOutcome {
    Complete,
    Stopped,
}

enum ExchangeOutcome {
    Response(native::TsoResponse),
    Error(Error),
    Canceled,
    Stopped,
}

async fn process_request(
    client: &Client,
    stream: &mut Option<TsoStream>,
    request: RevisionRequest,
    stop: &mut watch::Receiver<bool>,
) -> RequestOutcome {
    match request {
        RevisionRequest::Allocate {
            count,
            min_revision,
            deadline,
            reply,
        } => {
            process_operation(
                client,
                stream,
                tso_allocate_request(client.cluster_id, count, min_revision),
                deadline,
                reply,
                stop,
                |response| {
                    validate(client.cluster_id, response.header.as_ref())?;
                    Ok(super::convert::checked_tso_allocation(
                        &response,
                        count,
                        min_revision,
                    ))
                },
            )
            .await
        }
        RevisionRequest::Peek {
            min_revision,
            deadline,
            reply,
        } => {
            process_operation(
                client,
                stream,
                tso_peek_request(client.cluster_id, min_revision),
                deadline,
                reply,
                stop,
                |response| {
                    validate(client.cluster_id, response.header.as_ref())?;
                    Ok(super::convert::checked_tso_peek(&response, min_revision))
                },
            )
            .await
        }
    }
}

async fn process_operation<T, D>(
    client: &Client,
    stream: &mut Option<TsoStream>,
    request: native::TsoRequest,
    deadline: Instant,
    mut reply: oneshot::Sender<Result<T, RevisionFailure>>,
    stop: &mut watch::Receiver<bool>,
    decode: D,
) -> RequestOutcome
where
    D: FnOnce(native::TsoResponse) -> Result<T, Error>,
{
    let result =
        match exchange_until_reply(client, stream, request, deadline, &mut reply, stop).await {
            ExchangeOutcome::Response(response) => decode(response).map_err(revision_failure),
            ExchangeOutcome::Error(error) => Err(revision_failure(error)),
            ExchangeOutcome::Canceled => return RequestOutcome::Complete,
            ExchangeOutcome::Stopped => {
                let _ = reply.send(Err(RevisionFailure::Closed));
                return RequestOutcome::Stopped;
            }
        };
    let _ = reply.send(result);
    RequestOutcome::Complete
}

async fn exchange_until_reply<T>(
    client: &Client,
    stream: &mut Option<TsoStream>,
    request: native::TsoRequest,
    deadline: Instant,
    reply: &mut oneshot::Sender<Result<T, RevisionFailure>>,
    stop: &mut watch::Receiver<bool>,
) -> ExchangeOutcome {
    loop {
        if reply.is_closed() {
            stream.take();
            return ExchangeOutcome::Canceled;
        }
        if *stop.borrow_and_update() {
            stream.take();
            return ExchangeOutcome::Stopped;
        }
        let now = Instant::now();
        if now >= deadline {
            return ExchangeOutcome::Error(Error::DeadlineExceeded);
        }
        let rpc_deadline = deadline.min(now + client.rpc_deadline);
        let result = {
            let exchange = exchange_once(&client.inner, stream, request);
            tokio::pin!(exchange);
            loop {
                tokio::select! {
                    biased;
                    _ = reply.closed() => return ExchangeOutcome::Canceled,
                    changed = stop.changed() => {
                        changed.expect("client stop sender must outlive the TSO exchange");
                        if *stop.borrow_and_update() {
                            return ExchangeOutcome::Stopped;
                        }
                    }
                    result = timeout_at(rpc_deadline, &mut exchange) => {
                        break match result {
                            Ok(result) => result,
                            Err(_) => Err(Error::DeadlineExceeded),
                        };
                    }
                }
            }
        };
        match result {
            Ok(response) => return ExchangeOutcome::Response(response),
            Err(error) if !error.is_retryable() => return ExchangeOutcome::Error(error),
            Err(error) => {
                let resume = Instant::now() + client.retry_backoff;
                if resume >= deadline {
                    return ExchangeOutcome::Error(error);
                }
                loop {
                    tokio::select! {
                        biased;
                        _ = reply.closed() => {
                            stream.take();
                            return ExchangeOutcome::Canceled;
                        }
                        changed = stop.changed() => {
                            changed.expect("client stop sender must outlive the TSO retry");
                            if *stop.borrow_and_update() {
                                stream.take();
                                return ExchangeOutcome::Stopped;
                            }
                        }
                        _ = sleep_until(resume) => break,
                    }
                }
            }
        }
    }
}

fn revision_failure(error: Error) -> RevisionFailure {
    match error {
        Error::DeadlineExceeded => RevisionFailure::DeadlineExceeded,
        error => RevisionFailure::Diagnostic(Arc::from(error.to_string())),
    }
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

fn settle_requests(receiver: &mut mpsc::Receiver<RevisionRequest>) {
    while let Ok(request) = receiver.try_recv() {
        reject_request(request);
    }
}

async fn exchange_once(
    client: &SchedulerClient<Channel>,
    slot: &mut Option<TsoStream>,
    request: native::TsoRequest,
) -> Result<native::TsoResponse, Error> {
    let mut exchange = StreamExchange {
        stream: slot,
        completed: false,
    };
    if exchange.stream.is_none() {
        *exchange.stream = Some(open_stream(client).await?);
    }
    let stream = exchange
        .stream
        .as_mut()
        .expect("TSO stream was opened before the exchange");
    stream
        .requests
        .send(request)
        .await
        .map_err(|_| Error::Transport(Status::unavailable("TSO request stream closed")))?;
    let response = stream.responses.message().await.map_err(Error::Transport)?;
    let Some(response) = response else {
        return Err(Error::Transport(Status::unavailable(
            "TSO response stream ended before a response",
        )));
    };
    exchange.completed = true;
    Ok(response)
}

async fn open_stream(client: &SchedulerClient<Channel>) -> Result<TsoStream, Error> {
    let (requests, receiver) = mpsc::channel(TSO_STREAM_BUFFER);
    let response = (*client)
        .clone()
        .tso(ReceiverStream::new(receiver))
        .await
        .map_err(Error::Transport)?;
    Ok(TsoStream {
        requests,
        responses: response.into_inner(),
    })
}

#[cfg(test)]
#[path = "../../tests/unit/scheduler/tso.rs"]
mod tests;
