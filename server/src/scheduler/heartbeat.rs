use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;
use std::sync::Arc;

use tokio::sync::{mpsc, watch};
use tokio::task::JoinSet;
use tokio::time::{Instant, sleep_until, timeout_at};

use super::{
    Client, ClientRunError, ControlPlaneReadiness, Error, HeartbeatConfig, HeartbeatState,
    ObservationIdentity, RegionObservation,
};
use crate::command::Store;
use crate::tasks::drain_workers;

pub(super) async fn run_store(
    mut client: Client,
    store: Store,
    mut observations: watch::Receiver<Arc<HeartbeatState>>,
    config: HeartbeatConfig,
    mut stop: watch::Receiver<bool>,
) -> Result<(), ClientRunError> {
    let cluster_id = client.cluster_id;
    let mut state = observations.borrow_and_update().clone();
    let mut failures = 0;
    let mut due = Instant::now();

    loop {
        if *stop.borrow_and_update() {
            return Ok(());
        }
        let input = match state.as_ref() {
            HeartbeatState::Pending => None,
            HeartbeatState::Active { store, .. } => Some(store.clone()),
        };
        if Instant::now() < due {
            match wait_event(&mut observations, &mut stop, Some(due)).await? {
                WaitEvent::StateChanged | WaitEvent::Due => {
                    state = observations.borrow_and_update().clone();
                }
                WaitEvent::Stopped => return Ok(()),
            }
            continue;
        }

        let deadline = Instant::now() + config.ack_deadline;
        let operation = async {
            if let Some(input) = &input {
                match client.store_heartbeat(input, deadline).await {
                    Err(error) if error.is_store_not_found() => {
                        client.put_store(&store, deadline).await
                    }
                    result => result,
                }
            } else {
                client.put_store(&store, deadline).await
            }
        };
        tokio::pin!(operation);
        let result = loop {
            tokio::select! {
                biased;
                changed = stop.changed() => {
                    changed.expect("client stop sender must outlive the store heartbeat");
                    if *stop.borrow_and_update() {
                        return Ok(());
                    }
                }
                result = timeout_at(deadline, &mut operation) => {
                    break match result {
                        Ok(result) => result,
                        Err(_) => Err(Error::DeadlineExceeded),
                    };
                }
                changed = observations.changed() => {
                    if changed.is_err() {
                        return Err(ClientRunError::HeartbeatStateClosed);
                    }
                    state = observations.borrow_and_update().clone();
                }
            }
        };
        match result {
            Ok(()) => {
                if failures != 0 {
                    tracing::info!(
                        event = "control_plane.recovered",
                        phase = "store_heartbeat",
                        cluster_id,
                        store_id = store.store_id
                    );
                }
                failures = 0;
                due = Instant::now() + config.store_interval;
            }
            Err(source) => {
                if failures == 0 {
                    tracing::warn!(event = "control_plane.degraded", phase = "store_heartbeat", cluster_id, store_id = store.store_id, error = ?source);
                }
                failures += 1;
                if failures >= config.max_consecutive_failures {
                    return Err(ClientRunError::StoreHeartbeat {
                        store_id: store.store_id,
                        consecutive_failures: failures,
                        source,
                    });
                }
                due = Instant::now() + config.retry_backoff;
            }
        }
    }
}

pub(super) async fn run_regions(
    client: Client,
    mut observations: watch::Receiver<Arc<HeartbeatState>>,
    ready: watch::Sender<ControlPlaneReadiness>,
    config: HeartbeatConfig,
    mut stop: watch::Receiver<bool>,
) -> Result<(), ClientRunError> {
    let (worker_stop, worker_stop_rx) = watch::channel(false);
    let (ack_tx, mut ack_rx) = mpsc::unbounded_channel();
    let mut workers = JoinSet::new();
    let mut started = BTreeSet::new();
    let mut acknowledged = BTreeMap::new();
    let mut published = None;
    let mut panic = None;
    let context = RegionWorkerContext {
        client,
        observations: observations.clone(),
        ack: ack_tx.clone(),
        config,
        stop: worker_stop_rx,
    };

    let primary = loop {
        let state = observations.borrow_and_update().clone();
        spawn_region_workers(&context, &state, &mut workers, &mut started);
        acknowledged.retain(|region_id, identity| {
            observation_identity_in(&state, *region_id) == Some(*identity)
        });
        if let Err(error) =
            publish_readiness(&ready, &mut published, readiness_for(&state, &acknowledged))
        {
            break Err(error);
        }

        tokio::select! {
            biased;
            changed = stop.changed() => {
                changed.expect("client stop sender must outlive region workers");
                if !*stop.borrow_and_update() {
                    continue;
                }
                break Ok(());
            }
            changed = observations.changed() => {
                if changed.is_err() {
                    break Err(ClientRunError::HeartbeatStateClosed);
                }
            }
            Some(identity) = ack_rx.recv() => {
                acknowledged.insert(identity.region_id, identity);
            }
            joined = workers.join_next(), if !workers.is_empty() => {
                break match joined {
                    Some(Ok((region_id, Ok(())))) => Err(ClientRunError::RegionHeartbeat {
                        region_id,
                        consecutive_failures: 0,
                        source: Error::Transport(tonic::Status::unavailable("region heartbeat worker ended")),
                    }),
                    Some(Ok((_, Err(error)))) => Err(error),
                    Some(Err(error)) if error.is_panic() => {
                        panic = Some(error.into_panic());
                        break Ok(());
                    }
                    Some(Err(error)) => Err(ClientRunError::WorkerJoin(error)),
                    None => Err(ClientRunError::WorkerExited { worker: "all region heartbeats" }),
                };
            }
        }
    };
    worker_stop.send_replace(true);
    drop(ack_tx);
    let secondary = drain_workers(&mut workers, ClientRunError::WorkerJoin, &mut panic).await;
    if let Some(panic) = panic {
        std::panic::resume_unwind(panic);
    }
    match (primary, secondary) {
        (Ok(()), None) => Ok(()),
        (Err(primary), None) | (Ok(()), Some(primary)) => Err(primary),
        (Err(primary), Some(secondary)) => {
            tracing::error!(event = "worker.failed", phase = "region_drain", error = ?secondary);
            Err(primary)
        }
    }
}

struct RegionWorkerContext {
    client: Client,
    observations: watch::Receiver<Arc<HeartbeatState>>,
    ack: mpsc::UnboundedSender<ObservationIdentity>,
    config: HeartbeatConfig,
    stop: watch::Receiver<bool>,
}

fn spawn_region_workers(
    context: &RegionWorkerContext,
    state: &HeartbeatState,
    workers: &mut JoinSet<(u64, Result<(), ClientRunError>)>,
    started: &mut BTreeSet<u64>,
) {
    let HeartbeatState::Active { regions, .. } = state else {
        return;
    };
    for &region_id in regions.keys() {
        if !started.insert(region_id) {
            continue;
        }
        let client = context.client.clone();
        let observations = context.observations.clone();
        let ack = context.ack.clone();
        let config = context.config;
        let stop = context.stop.clone();
        workers.spawn(async move {
            (
                region_id,
                run_region(client, region_id, observations, ack, config, stop).await,
            )
        });
    }
}

async fn run_region(
    mut client: Client,
    region_id: u64,
    mut observations: watch::Receiver<Arc<HeartbeatState>>,
    ack: mpsc::UnboundedSender<ObservationIdentity>,
    config: HeartbeatConfig,
    mut stop: watch::Receiver<bool>,
) -> Result<(), ClientRunError> {
    let mut state = observations.borrow_and_update().clone();
    let mut stream = None;
    let mut stream_identity = None;
    let mut reported_at = None;
    let mut failures = 0;

    loop {
        if *stop.borrow_and_update() {
            return Ok(());
        }
        let observation = region_observation(&state, region_id).cloned();
        let Some(observation) = observation.filter(is_local_leader) else {
            stream = None;
            stream_identity = None;
            reported_at = None;
            match wait_event(&mut observations, &mut stop, None).await? {
                WaitEvent::StateChanged => {
                    state = observations.borrow_and_update().clone();
                }
                WaitEvent::Due => unreachable!(),
                WaitEvent::Stopped => return Ok(()),
            }
            continue;
        };
        let identity = observation_identity(region_id, &observation);
        if stream_identity != Some(identity) {
            stream = None;
            stream_identity = Some(identity);
            reported_at = None;
        }

        let due = reported_at.map_or_else(Instant::now, |reported: Instant| {
            reported + config.region_interval
        });
        if Instant::now() < due {
            match wait_event(&mut observations, &mut stop, Some(due)).await? {
                WaitEvent::StateChanged | WaitEvent::Due => {
                    state = observations.borrow_and_update().clone();
                }
                WaitEvent::Stopped => return Ok(()),
            }
            continue;
        }

        if stream.is_none() {
            let deadline = Instant::now() + config.ack_deadline;
            match wait_for_identity(
                client.region_heartbeat(region_id),
                &mut observations,
                &mut stop,
                identity,
                deadline,
            )
            .await?
            {
                IdentityOutcome::Complete(Ok(new_stream)) => stream = Some(new_stream),
                IdentityOutcome::Complete(Err(source)) => {
                    if failures == 0 {
                        tracing::warn!(event = "control_plane.degraded", phase = "region_heartbeat", cluster_id = client.cluster_id, region_id, error = ?source);
                    }
                    failures += 1;
                    if failures >= config.max_consecutive_failures {
                        return Err(ClientRunError::RegionHeartbeat {
                            region_id,
                            consecutive_failures: failures,
                            source,
                        });
                    }
                    wait_region_retry(
                        &mut observations,
                        &mut state,
                        &mut stop,
                        identity,
                        Instant::now() + config.retry_backoff,
                    )
                    .await?;
                    continue;
                }
                IdentityOutcome::Changed => {
                    state = observations.borrow_and_update().clone();
                    continue;
                }
                IdentityOutcome::Stopped => return Ok(()),
            }
        }

        let input = observation.heartbeat.clone();
        let deadline = Instant::now() + config.ack_deadline;
        let exchanged = wait_for_identity(
            stream
                .as_mut()
                .expect("heartbeat stream was opened before exchange")
                .exchange(&input),
            &mut observations,
            &mut stop,
            identity,
            deadline,
        )
        .await?;
        match exchanged {
            IdentityOutcome::Complete(Ok(())) => {
                let current = observations.borrow_and_update().clone();
                if observation_identity_in(&current, region_id) != Some(identity) {
                    state = current;
                    continue;
                }
                ack.send(identity)
                    .map_err(|_| ClientRunError::ReadinessClosed)?;
                reported_at = Some(Instant::now());
                if failures != 0 {
                    tracing::info!(
                        event = "control_plane.recovered",
                        phase = "region_heartbeat",
                        cluster_id = client.cluster_id,
                        region_id
                    );
                }
                failures = 0;
                state = current;
            }
            IdentityOutcome::Complete(Err(source)) => {
                stream = None;
                reported_at = None;
                if failures == 0 {
                    tracing::warn!(event = "control_plane.degraded", phase = "region_heartbeat", cluster_id = client.cluster_id, region_id, error = ?source);
                }
                failures += 1;
                if failures >= config.max_consecutive_failures {
                    return Err(ClientRunError::RegionHeartbeat {
                        region_id,
                        consecutive_failures: failures,
                        source,
                    });
                }
                wait_region_retry(
                    &mut observations,
                    &mut state,
                    &mut stop,
                    identity,
                    Instant::now() + config.retry_backoff,
                )
                .await?;
            }
            IdentityOutcome::Changed => {
                stream = None;
                reported_at = None;
                state = observations.borrow_and_update().clone();
            }
            IdentityOutcome::Stopped => return Ok(()),
        }
    }
}

async fn wait_region_retry(
    observations: &mut watch::Receiver<Arc<HeartbeatState>>,
    state: &mut Arc<HeartbeatState>,
    stop: &mut watch::Receiver<bool>,
    identity: ObservationIdentity,
    deadline: Instant,
) -> Result<(), ClientRunError> {
    match wait_for_retry(observations, stop, identity, deadline).await? {
        RetryOutcome::Due | RetryOutcome::IdentityChanged => {
            *state = observations.borrow_and_update().clone();
        }
        RetryOutcome::Stopped => {}
    }
    Ok(())
}

fn region_observation(state: &HeartbeatState, region_id: u64) -> Option<&RegionObservation> {
    match state {
        HeartbeatState::Pending => None,
        HeartbeatState::Active { regions, .. } => regions.get(&region_id),
    }
}

#[derive(Debug, PartialEq, Eq)]
enum WaitEvent {
    StateChanged,
    Due,
    Stopped,
}

async fn wait_event(
    observations: &mut watch::Receiver<Arc<HeartbeatState>>,
    stop: &mut watch::Receiver<bool>,
    deadline: Option<Instant>,
) -> Result<WaitEvent, ClientRunError> {
    loop {
        if *stop.borrow_and_update() {
            return Ok(WaitEvent::Stopped);
        }
        if let Some(deadline) = deadline {
            tokio::select! {
                biased;
                changed = stop.changed() => {
                    changed.expect("client stop sender must outlive heartbeat waits");
                    if *stop.borrow_and_update() {
                        return Ok(WaitEvent::Stopped);
                    }
                }
                _ = sleep_until(deadline) => return Ok(WaitEvent::Due),
                changed = observations.changed() => {
                    if changed.is_err() {
                        return Err(ClientRunError::HeartbeatStateClosed);
                    }
                    observations.borrow_and_update();
                    return Ok(WaitEvent::StateChanged);
                }
            }
        } else {
            tokio::select! {
                biased;
                changed = stop.changed() => {
                    changed.expect("client stop sender must outlive heartbeat waits");
                    if *stop.borrow_and_update() {
                        return Ok(WaitEvent::Stopped);
                    }
                }
                changed = observations.changed() => {
                    if changed.is_err() {
                        return Err(ClientRunError::HeartbeatStateClosed);
                    }
                    observations.borrow_and_update();
                    return Ok(WaitEvent::StateChanged);
                }
            }
        }
    }
}

#[derive(Debug, PartialEq, Eq)]
enum RetryOutcome {
    Due,
    IdentityChanged,
    Stopped,
}

async fn wait_for_retry(
    observations: &mut watch::Receiver<Arc<HeartbeatState>>,
    stop: &mut watch::Receiver<bool>,
    identity: ObservationIdentity,
    deadline: Instant,
) -> Result<RetryOutcome, ClientRunError> {
    loop {
        if *stop.borrow_and_update() {
            return Ok(RetryOutcome::Stopped);
        }
        let current = observations.borrow_and_update().clone();
        if observation_identity_in(&current, identity.region_id) != Some(identity) {
            return Ok(RetryOutcome::IdentityChanged);
        }
        match wait_event(observations, stop, Some(deadline)).await? {
            WaitEvent::StateChanged => {
                let current = observations.borrow_and_update().clone();
                if observation_identity_in(&current, identity.region_id) != Some(identity) {
                    return Ok(RetryOutcome::IdentityChanged);
                }
            }
            WaitEvent::Due => return Ok(RetryOutcome::Due),
            WaitEvent::Stopped => return Ok(RetryOutcome::Stopped),
        }
    }
}

#[derive(Debug)]
enum IdentityOutcome<T> {
    Complete(Result<T, Error>),
    Changed,
    Stopped,
}

async fn wait_for_identity<T>(
    operation: impl Future<Output = Result<T, Error>>,
    observations: &mut watch::Receiver<Arc<HeartbeatState>>,
    stop: &mut watch::Receiver<bool>,
    identity: ObservationIdentity,
    deadline: Instant,
) -> Result<IdentityOutcome<T>, ClientRunError> {
    tokio::pin!(operation);
    loop {
        if *stop.borrow_and_update() {
            return Ok(IdentityOutcome::Stopped);
        }
        let current = observations.borrow_and_update().clone();
        if observation_identity_in(&current, identity.region_id) != Some(identity) {
            return Ok(IdentityOutcome::Changed);
        }
        tokio::select! {
            biased;
            changed = stop.changed() => {
                changed.expect("client stop sender must outlive heartbeat exchanges");
                if *stop.borrow_and_update() {
                    return Ok(IdentityOutcome::Stopped);
                }
            }
            result = timeout_at(deadline, &mut operation) => {
                return Ok(IdentityOutcome::Complete(match result {
                    Ok(result) => result,
                    Err(_) => Err(Error::DeadlineExceeded),
                }));
            }
            changed = observations.changed() => {
                if changed.is_err() {
                    return Err(ClientRunError::HeartbeatStateClosed);
                }
                let current = observations.borrow_and_update().clone();
                if observation_identity_in(&current, identity.region_id) != Some(identity) {
                    return Ok(IdentityOutcome::Changed);
                }
            }
        }
    }
}

fn observation_identity(region_id: u64, observation: &RegionObservation) -> ObservationIdentity {
    ObservationIdentity {
        region_id,
        local_peer_id: observation.heartbeat.peer_id,
        generation: observation.generation,
    }
}

fn observation_identity_in(state: &HeartbeatState, region_id: u64) -> Option<ObservationIdentity> {
    match state {
        HeartbeatState::Pending => None,
        HeartbeatState::Active { regions, .. } => regions
            .get(&region_id)
            .map(|observation| observation_identity(region_id, observation)),
    }
}

fn is_local_leader(observation: &RegionObservation) -> bool {
    observation.heartbeat.leader_id == Some(observation.heartbeat.peer_id)
}

fn readiness_for(
    state: &HeartbeatState,
    acknowledged: &BTreeMap<u64, ObservationIdentity>,
) -> ControlPlaneReadiness {
    let HeartbeatState::Active { regions, .. } = state else {
        return ControlPlaneReadiness::Pending;
    };
    let observations: Vec<_> = regions
        .iter()
        .map(|(&region_id, observation)| observation_identity(region_id, observation))
        .collect();
    let ready = regions.iter().all(|(&region_id, observation)| {
        !is_local_leader(observation)
            || acknowledged.get(&region_id) == Some(&observation_identity(region_id, observation))
    });
    if ready {
        ControlPlaneReadiness::Ready { observations }
    } else {
        ControlPlaneReadiness::Pending
    }
}

fn publish_readiness(
    sender: &watch::Sender<ControlPlaneReadiness>,
    previous: &mut Option<ControlPlaneReadiness>,
    readiness: ControlPlaneReadiness,
) -> Result<(), ClientRunError> {
    if sender.is_closed() {
        return Err(ClientRunError::ReadinessClosed);
    }
    if previous.as_ref() != Some(&readiness) {
        sender.send_replace(readiness.clone());
        *previous = Some(readiness);
    }
    Ok(())
}

#[cfg(test)]
#[path = "../../tests/unit/scheduler/heartbeat.rs"]
mod tests;
