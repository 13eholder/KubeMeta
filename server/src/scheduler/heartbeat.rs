use std::collections::BTreeMap;
use std::future::Future;
use std::sync::Arc;

use tokio::sync::watch;
use tokio::time::{Instant, sleep_until, timeout_at};

use super::{Client, ClientRunError, ControlPlaneReadiness, Error, HeartbeatConfig};
use crate::command::{HeartbeatState, ObservationIdentity, RegionObservation};

pub(super) async fn run_store(
    mut client: Client,
    mut observations: watch::Receiver<Arc<HeartbeatState>>,
    config: HeartbeatConfig,
    mut stop: watch::Receiver<bool>,
) -> Result<(), ClientRunError> {
    let mut state = observations.borrow_and_update().clone();
    let mut failures = 0;
    let mut due = Instant::now();

    loop {
        if *stop.borrow_and_update() {
            return Ok(());
        }
        let input = match state.as_ref() {
            HeartbeatState::Pending => {
                match wait_event(&mut observations, &mut stop, None).await? {
                    WaitEvent::StateChanged => state = observations.borrow_and_update().clone(),
                    WaitEvent::Due => unreachable!(),
                    WaitEvent::Stopped => return Ok(()),
                }
                continue;
            }
            HeartbeatState::Active { store, .. } => store.clone(),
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
        let operation = client.store_heartbeat(&input, deadline);
        tokio::pin!(operation);
        let result = loop {
            tokio::select! {
                biased;
                changed = stop.changed() => {
                    if changed.is_err() {
                        return Err(ClientRunError::StopClosed);
                    }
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
                failures = 0;
                due = Instant::now() + config.store_interval;
            }
            Err(source) => {
                failures += 1;
                if failures >= config.max_consecutive_failures {
                    return Err(ClientRunError::StoreHeartbeat {
                        store_id: input.store_id,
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
    mut client: Client,
    mut observations: watch::Receiver<Arc<HeartbeatState>>,
    ready: watch::Sender<ControlPlaneReadiness>,
    config: HeartbeatConfig,
    mut stop: watch::Receiver<bool>,
) -> Result<(), ClientRunError> {
    let mut state = observations.borrow_and_update().clone();
    let mut streams = BTreeMap::new();
    let mut stream_observations = BTreeMap::new();
    let mut acknowledged = BTreeMap::new();
    let mut reported_at = BTreeMap::new();
    let mut next_stream_generation = 0u64;
    let mut failures = 0;
    let mut published = None;

    loop {
        if *stop.borrow_and_update() {
            return Ok(());
        }
        let HeartbeatState::Active { regions, .. } = state.as_ref() else {
            streams.clear();
            stream_observations.clear();
            acknowledged.clear();
            reported_at.clear();
            publish_readiness(&ready, &mut published, ControlPlaneReadiness::Pending)?;
            match wait_event(&mut observations, &mut stop, None).await? {
                WaitEvent::StateChanged => state = observations.borrow_and_update().clone(),
                WaitEvent::Due => unreachable!(),
                WaitEvent::Stopped => return Ok(()),
            }
            continue;
        };

        let stale: Vec<_> = stream_observations
            .iter()
            .filter_map(|(&region_id, (identity, _))| {
                (observation_identity_in(&state, region_id) != Some(*identity)).then_some(region_id)
            })
            .collect();
        for region_id in stale {
            streams.remove(&region_id);
            stream_observations.remove(&region_id);
            acknowledged.remove(&region_id);
            reported_at.remove(&region_id);
        }
        publish_readiness(&ready, &mut published, readiness_for(&state, &acknowledged))?;

        let mut failure = None;
        let mut identity_changed = false;
        for (&region_id, observation) in regions {
            if !is_local_leader(observation) {
                continue;
            }
            let identity = observation_identity(region_id, observation);
            let due = reported_at
                .get(&region_id)
                .map_or_else(Instant::now, |reported| *reported + config.region_interval);
            if acknowledged.get(&region_id) == Some(&identity) && Instant::now() < due {
                continue;
            }

            let mut stream = streams.remove(&region_id);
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
                    IdentityOutcome::Complete(Ok(new_stream)) => {
                        stream = Some(new_stream);
                        next_stream_generation = next_stream_generation
                            .checked_add(1)
                            .expect("heartbeat stream generation exhausted");
                        stream_observations.insert(region_id, (identity, next_stream_generation));
                    }
                    IdentityOutcome::Complete(Err(source)) => {
                        failure = Some((region_id, identity, source));
                        break;
                    }
                    IdentityOutcome::Changed => {
                        identity_changed = true;
                        break;
                    }
                    IdentityOutcome::Stopped => return Ok(()),
                }
            }

            let stream_generation = stream_observations
                .get(&region_id)
                .expect("opened heartbeat stream carries its identity")
                .1;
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
                    if observation_identity_in(&current, region_id) == Some(identity)
                        && stream_observations.get(&region_id).is_some_and(
                            |(current, generation)| {
                                *current == identity && *generation == stream_generation
                            },
                        )
                    {
                        acknowledged.insert(region_id, identity);
                        reported_at.insert(region_id, Instant::now());
                        streams.insert(
                            region_id,
                            stream
                                .take()
                                .expect("acknowledged stream remains available"),
                        );
                        failures = 0;
                    } else {
                        stream_observations.remove(&region_id);
                        acknowledged.remove(&region_id);
                        reported_at.remove(&region_id);
                        identity_changed = true;
                        break;
                    }
                }
                IdentityOutcome::Complete(Err(source)) => {
                    stream_observations.remove(&region_id);
                    failure = Some((region_id, identity, source));
                    break;
                }
                IdentityOutcome::Changed => {
                    stream_observations.remove(&region_id);
                    acknowledged.remove(&region_id);
                    reported_at.remove(&region_id);
                    identity_changed = true;
                    break;
                }
                IdentityOutcome::Stopped => return Ok(()),
            }
        }

        state = observations.borrow_and_update().clone();
        publish_readiness(&ready, &mut published, readiness_for(&state, &acknowledged))?;
        if identity_changed {
            continue;
        }
        if let Some((region_id, identity, source)) = failure {
            failures += 1;
            if failures >= config.max_consecutive_failures {
                return Err(ClientRunError::RegionHeartbeat {
                    region_id,
                    consecutive_failures: failures,
                    source,
                });
            }
            match wait_for_retry(
                &mut observations,
                &mut stop,
                identity,
                Instant::now() + config.retry_backoff,
            )
            .await?
            {
                RetryOutcome::Due => {
                    state = observations.borrow_and_update().clone();
                }
                RetryOutcome::IdentityChanged => {
                    state = observations.borrow_and_update().clone();
                    continue;
                }
                RetryOutcome::Stopped => return Ok(()),
            }
        } else {
            failures = 0;
            let due = next_region_deadline(&state, &acknowledged, &reported_at, config);
            match wait_event(&mut observations, &mut stop, Some(due)).await? {
                WaitEvent::StateChanged | WaitEvent::Due => {
                    state = observations.borrow_and_update().clone();
                }
                WaitEvent::Stopped => return Ok(()),
            }
        }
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
                    if changed.is_err() {
                        return Err(ClientRunError::StopClosed);
                    }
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
                    if changed.is_err() {
                        return Err(ClientRunError::StopClosed);
                    }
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
                if changed.is_err() {
                    return Err(ClientRunError::StopClosed);
                }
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

fn next_region_deadline(
    state: &HeartbeatState,
    acknowledged: &BTreeMap<u64, ObservationIdentity>,
    reported_at: &BTreeMap<u64, Instant>,
    config: HeartbeatConfig,
) -> Instant {
    let HeartbeatState::Active { regions, .. } = state else {
        return Instant::now() + config.region_interval;
    };
    regions
        .iter()
        .filter(|(_, observation)| is_local_leader(observation))
        .map(|(&region_id, observation)| {
            let identity = observation_identity(region_id, observation);
            if acknowledged.get(&region_id) != Some(&identity) {
                Instant::now()
            } else {
                reported_at
                    .get(&region_id)
                    .map_or_else(Instant::now, |reported| *reported + config.region_interval)
            }
        })
        .min()
        .unwrap_or_else(|| Instant::now() + config.region_interval)
}

#[cfg(test)]
#[path = "../../tests/unit/scheduler/heartbeat.rs"]
mod tests;
