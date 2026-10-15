use std::future::Future;
use std::time::Duration;

use bytes::Bytes;
use kubemeta_proto::kubemeta as native;
use kubemeta_proto::kubemeta::scheduler_client::SchedulerClient;
use tokio::sync::mpsc;
use tokio::time::{Instant, sleep_until, timeout_at};
use tonic::codegen::tokio_stream::wrappers::ReceiverStream;
use tonic::transport::{Channel, Endpoint};
use tonic::{Code, Status, Streaming};

mod tso;
pub(crate) use tso::{TsoClient, TsoRange};

const TOTAL_BUDGET: Duration = Duration::from_secs(10);
const RPC_DEADLINE: Duration = Duration::from_secs(2);
const RETRY_BACKOFF: Duration = Duration::from_millis(50);
const BOOTSTRAP_ATTEMPTS: u32 = 3;
const HEARTBEAT_BUFFER: usize = 1;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Epoch {
    pub(crate) version: u64,
    pub(crate) conf_ver: u64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct StoreHeartbeatInput {
    pub(crate) store_id: u64,
    pub(crate) capacity_bytes: u64,
    pub(crate) available_bytes: u64,
    pub(crate) replica_count: u32,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct RegionHeartbeatInput {
    pub(crate) region_id: u64,
    pub(crate) store_id: u64,
    pub(crate) start_key: Bytes,
    pub(crate) end_key: Bytes,
    pub(crate) peer_id: u64,
    pub(crate) epoch: Epoch,
    pub(crate) leader_id: Option<u64>,
    pub(crate) leader_term: u64,
    pub(crate) watermark: i64,
    pub(crate) leader_last_log_index: Option<u64>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct BootstrapInput {
    pub(crate) store_id: u64,
    pub(crate) region_id: u64,
    pub(crate) peer_id: u64,
    pub(crate) start_key: Bytes,
    pub(crate) end_key: Bytes,
    pub(crate) epoch: Epoch,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct IdRange {
    pub(crate) first_id: u64,
    pub(crate) count: u32,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ControlPlaneOperation {
    Discover,
    AllocId,
    PutStore,
    Bootstrap,
}

impl std::fmt::Display for ControlPlaneOperation {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let name = match self {
            Self::Discover => "discover",
            Self::AllocId => "alloc id",
            Self::PutStore => "put store",
            Self::Bootstrap => "bootstrap",
        };
        f.write_str(name)
    }
}

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("scheduler endpoint is not a valid URI")]
    Endpoint(#[source] tonic::transport::Error),
    #[error("scheduler rpc failed: {0}")]
    Transport(#[source] tonic::Status),
    #[error("scheduler response timed out")]
    DeadlineExceeded,
    #[error("scheduler rejected the request: {}", .0.message)]
    Business(Box<native::Error>),
    #[error("scheduler protocol violation: {0}")]
    Protocol(&'static str),
}

impl Error {
    pub(crate) fn is_retryable(&self) -> bool {
        match self {
            Self::Transport(status) => matches!(
                status.code(),
                Code::Unavailable
                    | Code::DeadlineExceeded
                    | Code::Cancelled
                    | Code::Internal
                    | Code::Unknown
            ),
            Self::DeadlineExceeded => true,
            Self::Endpoint(_) | Self::Business(_) | Self::Protocol(_) => false,
        }
    }

    pub(crate) fn is_already_bootstrapped(&self) -> bool {
        match self {
            Self::Business(error) => matches!(
                &error.kind,
                Some(native::error::Kind::AlreadyBootstrapped(_))
            ),
            _ => false,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct ClientPolicy {
    pub(crate) total_budget: Duration,
    pub(crate) rpc_deadline: Duration,
    pub(crate) retry_backoff: Duration,
}

impl Default for ClientPolicy {
    fn default() -> Self {
        Self {
            total_budget: TOTAL_BUDGET,
            rpc_deadline: RPC_DEADLINE,
            retry_backoff: RETRY_BACKOFF,
        }
    }
}

#[derive(Clone)]
pub(crate) struct Client {
    inner: SchedulerClient<Channel>,
    cluster_id: u64,
    budget: Instant,
    policy: ClientPolicy,
}

impl Client {
    pub(crate) fn connect(endpoint: &str) -> Result<Self, Error> {
        Self::connect_with(endpoint, ClientPolicy::default())
    }

    pub(crate) fn connect_with(endpoint: &str, policy: ClientPolicy) -> Result<Self, Error> {
        let channel = Endpoint::from_shared(endpoint.to_owned())
            .map_err(Error::Endpoint)?
            .connect_lazy();
        Ok(Self {
            inner: SchedulerClient::new(channel),
            cluster_id: 0,
            budget: Instant::now() + policy.total_budget,
            policy,
        })
    }

    pub(crate) fn cluster_id(&self) -> u64 {
        self.cluster_id
    }

    pub(crate) fn tso_client(&self) -> TsoClient {
        TsoClient::new(self)
    }

    pub(crate) async fn get_members(&mut self) -> Result<(), Error> {
        let mut attempt = 0;
        loop {
            attempt += 1;
            let deadline = self.attempt_deadline();
            let call = self.inner.get_members(native::GetMembersRequest {});
            let result = timed(call, deadline).await;
            match result {
                Ok(response) => {
                    self.cluster_id = discovery_cluster(response.header.as_ref())?;
                    return Ok(());
                }
                Err(error) => self.backoff(error, attempt, u32::MAX).await?,
            }
        }
    }

    pub(crate) async fn alloc_id(&mut self, count: u32) -> Result<IdRange, Error> {
        let Some(span) = count.checked_sub(1) else {
            return Err(Error::Protocol("allocated id count must be positive"));
        };
        let mut attempt = 0;
        loop {
            attempt += 1;
            let deadline = self.attempt_deadline();
            let header = self.request_header();
            let call = self.inner.alloc_id(native::AllocIdRequest {
                header: Some(header),
                count,
            });
            let result = timed(call, deadline).await;
            match result {
                Ok(response) => {
                    envelope(response.header.as_ref(), self.cluster_id)?;
                    if response.count != count {
                        return Err(Error::Protocol(
                            "allocated id count does not match the request",
                        ));
                    }
                    let Some(last) = response.first_id.checked_add(u64::from(span)) else {
                        return Err(Error::Protocol("allocated id range overflows"));
                    };
                    if response.first_id == 0 || last == u64::MAX {
                        return Err(Error::Protocol("allocated id range is not usable"));
                    }
                    return Ok(IdRange {
                        first_id: response.first_id,
                        count,
                    });
                }
                Err(error) => self.backoff(error, attempt, u32::MAX).await?,
            }
        }
    }

    pub(crate) async fn put_store(
        &mut self,
        store_id: u64,
        client_url: &str,
        peer_url: &str,
    ) -> Result<(), Error> {
        let header = self.request_header();
        let request = native::PutStoreRequest {
            header: Some(header),
            store: Some(native::Store {
                store_id,
                client_url: client_url.to_owned(),
                peer_url: peer_url.to_owned(),
            }),
        };
        let mut attempt = 0;
        loop {
            attempt += 1;
            let deadline = self.attempt_deadline();
            let call = self.inner.put_store(request.clone());
            let result = timed(call, deadline).await;
            match result {
                Ok(response) => {
                    envelope(response.header.as_ref(), self.cluster_id)?;
                    let Some(store) = &response.store else {
                        return Err(Error::Protocol("put store response is missing the store"));
                    };
                    if store.store_id != store_id {
                        return Err(Error::Protocol("put store response echoes another store"));
                    }
                    return Ok(());
                }
                Err(error) => self.backoff(error, attempt, u32::MAX).await?,
            }
        }
    }

    pub(crate) async fn bootstrap(&mut self, input: &BootstrapInput) -> Result<(), Error> {
        let header = self.request_header();
        let request = native::BootstrapRequest {
            header: Some(header),
            region: Some(native::Region {
                region_id: input.region_id,
                range: Some(native::Interval {
                    start_key: input.start_key.clone(),
                    end_key: input.end_key.clone(),
                }),
                epoch: Some(native::RegionEpoch {
                    version: input.epoch.version,
                    conf_ver: input.epoch.conf_ver,
                }),
                peers: vec![native::Peer {
                    peer_id: input.peer_id,
                    store_id: input.store_id,
                }],
            }),
            store_id: input.store_id,
        };
        let mut attempt = 0;
        loop {
            attempt += 1;
            let deadline = self.attempt_deadline();
            let call = self.inner.bootstrap(request.clone());
            let result = timed(call, deadline).await;
            match result {
                Ok(response) => {
                    envelope(response.header.as_ref(), self.cluster_id)?;
                    return Ok(());
                }
                Err(error) => self.backoff(error, attempt, BOOTSTRAP_ATTEMPTS).await?,
            }
        }
    }

    pub(crate) async fn store_heartbeat(
        &mut self,
        input: &StoreHeartbeatInput,
    ) -> Result<(), Error> {
        let header = self.request_header();
        let request = native::StoreHeartbeatRequest {
            header: Some(header),
            store_id: input.store_id,
            capacity_bytes: input.capacity_bytes,
            available_bytes: input.available_bytes,
            replica_count: input.replica_count,
        };
        let response = self
            .inner
            .store_heartbeat(request)
            .await
            .map_err(Error::Transport)?
            .into_inner();
        validate_store_heartbeat(&response, self.cluster_id)
    }

    pub(crate) async fn region_heartbeat(
        &mut self,
        region_id: u64,
    ) -> Result<RegionHeartbeatStream, Error> {
        let (requests, receiver) =
            mpsc::channel::<native::RegionHeartbeatRequest>(HEARTBEAT_BUFFER);
        let response = self
            .inner
            .region_heartbeat(ReceiverStream::new(receiver))
            .await
            .map_err(Error::Transport)?;
        Ok(RegionHeartbeatStream {
            requests,
            responses: response.into_inner(),
            cluster_id: self.cluster_id,
            region_id,
        })
    }

    fn attempt_deadline(&self) -> Instant {
        std::cmp::min(Instant::now() + self.policy.rpc_deadline, self.budget)
    }

    fn request_header(&self) -> native::RequestHeader {
        native::RequestHeader {
            cluster_id: self.cluster_id,
        }
    }

    async fn backoff(&self, error: Error, attempt: u32, max_attempts: u32) -> Result<(), Error> {
        if !error.is_retryable() || attempt >= max_attempts {
            return Err(error);
        }
        let resume = Instant::now() + self.policy.retry_backoff;
        if resume > self.budget {
            return Err(error);
        }
        sleep_until(resume).await;
        Ok(())
    }
}

pub(crate) struct RegionHeartbeatStream {
    requests: mpsc::Sender<native::RegionHeartbeatRequest>,
    responses: Streaming<native::RegionHeartbeatResponse>,
    cluster_id: u64,
    region_id: u64,
}

impl RegionHeartbeatStream {
    pub(crate) async fn exchange(&mut self, input: &RegionHeartbeatInput) -> Result<(), Error> {
        if input.region_id != self.region_id {
            return Err(Error::Protocol(
                "region heartbeat input does not match the stream region",
            ));
        }
        let request = encode_region_heartbeat(input, self.cluster_id)?;
        self.requests
            .send(request)
            .await
            .map_err(|_| Error::Protocol("region heartbeat request stream is closed"))?;
        let response = self.responses.message().await.map_err(Error::Transport)?;
        let Some(response) = response else {
            return Err(Error::Protocol(
                "region heartbeat stream ended before a response",
            ));
        };
        validate_region_heartbeat(&response, self.cluster_id, self.region_id)
    }
}

async fn timed<T>(
    call: impl Future<Output = Result<tonic::Response<T>, Status>>,
    deadline: Instant,
) -> Result<T, Error> {
    match timeout_at(deadline, call).await {
        Ok(Ok(response)) => Ok(response.into_inner()),
        Ok(Err(status)) => Err(Error::Transport(status)),
        Err(_elapsed) => Err(Error::DeadlineExceeded),
    }
}

fn envelope(header: Option<&native::ResponseHeader>, cluster_id: u64) -> Result<(), Error> {
    let Some(header) = header else {
        return Err(Error::Protocol("response header is missing"));
    };
    if header.cluster_id != cluster_id {
        return Err(Error::Protocol("response cluster id does not match"));
    }
    if let Some(error) = &header.error {
        return Err(Error::Business(Box::new(error.clone())));
    }
    Ok(())
}

fn discovery_cluster(header: Option<&native::ResponseHeader>) -> Result<u64, Error> {
    let Some(header) = header else {
        return Err(Error::Protocol("response header is missing"));
    };
    if let Some(error) = &header.error {
        return Err(Error::Business(Box::new(error.clone())));
    }
    if header.cluster_id == 0 {
        return Err(Error::Protocol("discovery reported a zero cluster id"));
    }
    Ok(header.cluster_id)
}

fn validate_store_heartbeat(
    response: &native::StoreHeartbeatResponse,
    cluster_id: u64,
) -> Result<(), Error> {
    envelope(response.header.as_ref(), cluster_id)?;
    if response.store_state != native::StoreState::Up as i32 {
        return Err(Error::Protocol(
            "store heartbeat did not report an up store",
        ));
    }
    u64::try_from(response.scheduler_time_unix_ms)
        .map_err(|_| Error::Protocol("store heartbeat time is not representable"))?;
    Ok(())
}

fn validate_region_heartbeat(
    response: &native::RegionHeartbeatResponse,
    cluster_id: u64,
    region_id: u64,
) -> Result<(), Error> {
    envelope(response.header.as_ref(), cluster_id)?;
    if response.region_id != region_id {
        return Err(Error::Protocol(
            "region heartbeat response region id does not match",
        ));
    }
    Ok(())
}

fn encode_region_heartbeat(
    input: &RegionHeartbeatInput,
    cluster_id: u64,
) -> Result<native::RegionHeartbeatRequest, Error> {
    let Some(leader_id) = input.leader_id else {
        return Err(Error::Protocol(
            "region heartbeat requires an elected leader",
        ));
    };
    Ok(native::RegionHeartbeatRequest {
        header: Some(native::RequestHeader { cluster_id }),
        region: Some(native::Region {
            region_id: input.region_id,
            range: Some(native::Interval {
                start_key: input.start_key.clone(),
                end_key: input.end_key.clone(),
            }),
            epoch: Some(native::RegionEpoch {
                version: input.epoch.version,
                conf_ver: input.epoch.conf_ver,
            }),
            peers: vec![native::Peer {
                peer_id: input.peer_id,
                store_id: input.store_id,
            }],
        }),
        leader: Some(native::Peer {
            peer_id: leader_id,
            store_id: input.store_id,
        }),
        leader_term: input.leader_term,
        watermark: input.watermark,
        compact_revision: 0,
        leader_last_log_index: input.leader_last_log_index,
        progress: vec![native::PeerProgress {
            peer_id: input.peer_id,
            matched_index: input.leader_last_log_index,
        }],
    })
}

#[cfg(test)]
#[path = "../tests/unit/scheduler/test_support.rs"]
pub(crate) mod test_support;

#[cfg(test)]
#[path = "../tests/unit/scheduler.rs"]
mod tests;
