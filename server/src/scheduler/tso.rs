use std::sync::Arc;

use kubemeta_proto::kubemeta as native;
use kubemeta_proto::kubemeta::scheduler_client::SchedulerClient;
use tokio::sync::{mpsc, oneshot, watch};
use tokio::time::{Instant, sleep_until, timeout_at};
use tonic::codegen::tokio_stream::wrappers::ReceiverStream;
use tonic::transport::Channel;
use tonic::{Status, Streaming};

use super::{Client, ClientRunError, Error};
use crate::command::{
    ControlDecodeError, RevisionFailure, RevisionRequest, decode_tso_allocation, decode_tso_peek,
    encode_tso_allocate, encode_tso_peek,
};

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
                if changed.is_err() {
                    receiver.close();
                    settle_requests(&mut receiver);
                    return Err(ClientRunError::StopClosed);
                }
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
            RequestOutcome::StopClosed => {
                receiver.close();
                settle_requests(&mut receiver);
                return Err(ClientRunError::StopClosed);
            }
        }
    }
}

enum RequestOutcome {
    Complete,
    Stopped,
    StopClosed,
}

enum ExchangeOutcome {
    Response(native::TsoResponse),
    Error(Error),
    Canceled,
    Stopped,
    StopClosed,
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
            mut reply,
        } => {
            let encoded = encode_tso_allocate(client.cluster_id, count, min_revision);
            let result = match encoded {
                Ok(request) => {
                    match exchange_until_reply(client, stream, request, deadline, &mut reply, stop)
                        .await
                    {
                        ExchangeOutcome::Response(response) => {
                            decode_tso_allocation(response, client.cluster_id, count, min_revision)
                                .map_err(|source| revision_failure(Error::Decode(source)))
                        }
                        ExchangeOutcome::Error(error) => Err(revision_failure(error)),
                        ExchangeOutcome::Canceled => return RequestOutcome::Complete,
                        ExchangeOutcome::Stopped => {
                            let _ = reply.send(Err(RevisionFailure::Closed));
                            return RequestOutcome::Stopped;
                        }
                        ExchangeOutcome::StopClosed => {
                            let _ = reply.send(Err(RevisionFailure::Closed));
                            return RequestOutcome::StopClosed;
                        }
                    }
                }
                Err(error) => Err(revision_failure(Error::Decode(error))),
            };
            let _ = reply.send(result);
        }
        RevisionRequest::Peek {
            min_revision,
            deadline,
            mut reply,
        } => {
            let encoded = encode_tso_peek(client.cluster_id, min_revision);
            let result = match encoded {
                Ok(request) => {
                    match exchange_until_reply(client, stream, request, deadline, &mut reply, stop)
                        .await
                    {
                        ExchangeOutcome::Response(response) => {
                            decode_tso_peek(response, client.cluster_id, min_revision)
                                .map_err(|source| revision_failure(Error::Decode(source)))
                        }
                        ExchangeOutcome::Error(error) => Err(revision_failure(error)),
                        ExchangeOutcome::Canceled => return RequestOutcome::Complete,
                        ExchangeOutcome::Stopped => {
                            let _ = reply.send(Err(RevisionFailure::Closed));
                            return RequestOutcome::Stopped;
                        }
                        ExchangeOutcome::StopClosed => {
                            let _ = reply.send(Err(RevisionFailure::Closed));
                            return RequestOutcome::StopClosed;
                        }
                    }
                }
                Err(error) => Err(revision_failure(Error::Decode(error))),
            };
            let _ = reply.send(result);
        }
    }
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
            let exchange = exchange_once(&client.inner, stream, request.clone());
            tokio::pin!(exchange);
            loop {
                tokio::select! {
                    biased;
                    _ = reply.closed() => return ExchangeOutcome::Canceled,
                    changed = stop.changed() => {
                        if changed.is_err() {
                            return ExchangeOutcome::StopClosed;
                        }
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
                            if changed.is_err() {
                                stream.take();
                                return ExchangeOutcome::StopClosed;
                            }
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
        Error::Transport(source) => RevisionFailure::Transport(Arc::from(source.to_string())),
        Error::Endpoint(source) => RevisionFailure::Transport(Arc::from(source.to_string())),
        Error::Decode(ControlDecodeError::Remote(source)) => {
            RevisionFailure::Remote(Arc::from(source.to_string()))
        }
        Error::Decode(ControlDecodeError::Protocol(source)) => {
            RevisionFailure::Protocol(Arc::from(source))
        }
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
