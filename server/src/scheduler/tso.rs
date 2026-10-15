use std::num::NonZeroU32;
use std::sync::Arc;
use std::time::Duration;

use kubemeta_proto::kubemeta as native;
use kubemeta_proto::kubemeta::scheduler_client::SchedulerClient;
use tokio::sync::{Mutex, mpsc};
use tokio::time::{Instant, sleep_until, timeout_at};
use tonic::codegen::tokio_stream::wrappers::ReceiverStream;
use tonic::transport::Channel;
use tonic::{Status, Streaming};

use super::{Client, Error, envelope};

const TSO_STREAM_BUFFER: usize = 1;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct TsoRange {
    pub(crate) first_revision: i64,
    pub(crate) count: NonZeroU32,
    pub(crate) current_revision: i64,
}

#[derive(Clone)]
pub(crate) struct TsoClient {
    shared: Arc<TsoShared>,
}

struct TsoShared {
    inner: SchedulerClient<Channel>,
    cluster_id: u64,
    rpc_deadline: Duration,
    retry_backoff: Duration,
    stream: Mutex<Option<TsoStream>>,
}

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

impl TsoClient {
    pub(super) fn new(client: &Client) -> Self {
        assert_ne!(client.cluster_id, 0);
        Self {
            shared: Arc::new(TsoShared {
                inner: client.inner.clone(),
                cluster_id: client.cluster_id,
                rpc_deadline: client.policy.rpc_deadline,
                retry_backoff: client.policy.retry_backoff,
                stream: Mutex::new(None),
            }),
        }
    }

    pub(crate) async fn allocate(
        &self,
        count: NonZeroU32,
        min_revision: i64,
        deadline: Instant,
    ) -> Result<TsoRange, Error> {
        validate_min_revision(min_revision)?;
        let response = self
            .exchange(
                native::TsoRequest {
                    header: Some(native::RequestHeader {
                        cluster_id: self.shared.cluster_id,
                    }),
                    count: count.get(),
                    peek: false,
                    min_revision,
                },
                deadline,
            )
            .await?;
        validate_tso_allocation(&response, self.shared.cluster_id, count, min_revision)
    }

    pub(crate) async fn peek(
        &self,
        min_revision: i64,
        deadline: Instant,
    ) -> Result<i64, Error> {
        validate_min_revision(min_revision)?;
        let response = self
            .exchange(
                native::TsoRequest {
                    header: Some(native::RequestHeader {
                        cluster_id: self.shared.cluster_id,
                    }),
                    count: 0,
                    peek: true,
                    min_revision,
                },
                deadline,
            )
            .await?;
        validate_tso_peek(&response, self.shared.cluster_id, min_revision)
    }

    async fn exchange(
        &self,
        request: native::TsoRequest,
        deadline: Instant,
    ) -> Result<native::TsoResponse, Error> {
        loop {
            if Instant::now() >= deadline {
                return Err(Error::DeadlineExceeded);
            }
            let mut stream = match timeout_at(deadline, self.shared.stream.lock()).await {
                Ok(stream) => stream,
                Err(_) => return Err(Error::DeadlineExceeded),
            };
            let now = Instant::now();
            if now >= deadline {
                return Err(Error::DeadlineExceeded);
            }
            let rpc_deadline = std::cmp::min(deadline, now + self.shared.rpc_deadline);
            let result = match timeout_at(
                rpc_deadline,
                exchange_once(&self.shared.inner, &mut stream, request.clone()),
            )
            .await
            {
                Ok(result) => result,
                Err(_) => Err(Error::DeadlineExceeded),
            };
            drop(stream);
            match result {
                Ok(response) => return Ok(response),
                Err(error) if !error.is_retryable() => return Err(error),
                Err(error) => {
                    let now = Instant::now();
                    if now >= deadline {
                        return Err(error);
                    }
                    let resume = now + self.shared.retry_backoff;
                    if resume >= deadline {
                        return Err(error);
                    }
                    sleep_until(resume).await;
                }
            }
        }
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
    let response = stream
        .responses
        .message()
        .await
        .map_err(Error::Transport)?;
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

fn validate_min_revision(min_revision: i64) -> Result<(), Error> {
    if min_revision < 0 {
        return Err(Error::Protocol(
            "minimum TSO revision must be non-negative",
        ));
    }
    Ok(())
}

pub(super) fn validate_tso_allocation(
    response: &native::TsoResponse,
    cluster_id: u64,
    count: NonZeroU32,
    min_revision: i64,
) -> Result<TsoRange, Error> {
    envelope(response.header.as_ref(), cluster_id)?;
    if response.count != count.get() {
        return Err(Error::Protocol(
            "TSO allocation count does not match the request",
        ));
    }
    let minimum = min_revision.max(1);
    if response.first_revision <= minimum {
        return Err(Error::Protocol(
            "TSO allocation first revision does not exceed the minimum",
        ));
    }
    let Some(current_revision) = response
        .first_revision
        .checked_add(i64::from(count.get() - 1))
    else {
        return Err(Error::Protocol("TSO allocation range overflows"));
    };
    if current_revision <= 0 {
        return Err(Error::Protocol("TSO allocation range is not positive"));
    }
    if response.current_revision != current_revision {
        return Err(Error::Protocol(
            "TSO allocation current revision does not match the range end",
        ));
    }
    Ok(TsoRange {
        first_revision: response.first_revision,
        count,
        current_revision,
    })
}

pub(super) fn validate_tso_peek(
    response: &native::TsoResponse,
    cluster_id: u64,
    min_revision: i64,
) -> Result<i64, Error> {
    envelope(response.header.as_ref(), cluster_id)?;
    if response.first_revision != 0 {
        return Err(Error::Protocol(
            "TSO peek response first revision must be zero",
        ));
    }
    if response.count != 0 {
        return Err(Error::Protocol("TSO peek response count must be zero"));
    }
    if response.current_revision < min_revision.max(1) {
        return Err(Error::Protocol(
            "TSO peek current revision is below the minimum",
        ));
    }
    Ok(response.current_revision)
}
