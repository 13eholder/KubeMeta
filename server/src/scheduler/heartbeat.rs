use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use tokio::sync::{mpsc, watch};
use tokio::time::{Instant, sleep_until};

use super::{
    Client, ClientRunError, HeartbeatState, REGION_HEARTBEAT_INTERVAL,
    REGION_HEARTBEAT_MAX_FAILURES, REGION_HEARTBEAT_RETRY, RegionHeartbeat, RegionHeartbeatEvent,
    RegionHeartbeatSession, STORE_HEARTBEAT_INTERVAL, STORE_HEARTBEAT_MAX_ATTEMPTS, SchedulerError,
    StoreHeartbeat,
};
use crate::command::Store;

pub(crate) struct StoreHeartbeatWorker {
    client: Client,
    store: Store,
    observations: watch::Receiver<Arc<HeartbeatState>>,
    stop: watch::Receiver<bool>,
}

impl StoreHeartbeatWorker {
    pub(crate) fn new(
        client: Client,
        store: Store,
        observations: watch::Receiver<Arc<HeartbeatState>>,
        stop: watch::Receiver<bool>,
    ) -> Self {
        Self {
            client,
            store,
            observations,
            stop,
        }
    }

    pub(crate) async fn run(mut self) -> Result<(), ClientRunError> {
        let mut state = self.observations.borrow_and_update().clone();
        let mut due = Instant::now();
        loop {
            if *self.stop.borrow_and_update() {
                self.stop().await;
                return Ok(());
            }
            if Instant::now() < due {
                match wait_event(&mut self.observations, &mut self.stop, Some(due)).await? {
                    WaitEvent::StateChanged | WaitEvent::Due => {
                        state = self.observations.borrow_and_update().clone();
                    }
                    WaitEvent::Stopped => {
                        self.stop().await;
                        return Ok(());
                    }
                }
                continue;
            }
            let input = match state.as_ref() {
                HeartbeatState::Pending => None,
                HeartbeatState::Active { store, .. } => Some(store.clone()),
            };
            match self.handle(input.as_ref()).await {
                StoreOutcome::Sent => {
                    due = Instant::now() + STORE_HEARTBEAT_INTERVAL;
                }
                StoreOutcome::Failed(source) => {
                    tracing::warn!(
                        event = "control_plane.degraded",
                        phase = "store_heartbeat",
                        cluster_id = self.client.cluster_id(),
                        store_id = self.store.store_id,
                        error = ?source
                    );
                    return Err(ClientRunError::StoreHeartbeat {
                        store_id: self.store.store_id,
                        consecutive_failures: STORE_HEARTBEAT_MAX_ATTEMPTS,
                        source,
                    });
                }
                StoreOutcome::Stopped => {
                    self.stop().await;
                    return Ok(());
                }
            }
        }
    }

    async fn handle(&mut self, input: Option<&StoreHeartbeat>) -> StoreOutcome {
        let mut stop = self.stop.clone();
        let operation = async {
            match input {
                Some(input) => self.client.store_heartbeat(&self.store, input).await,
                None => self.client.register_store(&self.store).await,
            }
        };
        tokio::pin!(operation);
        loop {
            tokio::select! {
                biased;
                changed = stop.changed() => {
                    changed.expect("client stop sender must outlive the store heartbeat");
                    if *stop.borrow_and_update() {
                        return StoreOutcome::Stopped;
                    }
                }
                result = &mut operation => {
                    return match result {
                        Ok(()) => StoreOutcome::Sent,
                        Err(source) => StoreOutcome::Failed(source),
                    };
                }
            }
        }
    }

    async fn stop(&mut self) {}
}

enum StoreOutcome {
    Sent,
    Failed(SchedulerError),
    Stopped,
}

pub(crate) struct RegionHeartbeatWorker {
    client: Client,
    session: Option<RegionHeartbeatSession>,
    tasks: mpsc::Receiver<RegionHeartbeat>,
    retry_tx: mpsc::Sender<RegionRetry>,
    stop: watch::Receiver<bool>,
}

impl RegionHeartbeatWorker {
    pub(crate) fn new(
        client: Client,
        tasks: mpsc::Receiver<RegionHeartbeat>,
        retry_tx: mpsc::Sender<RegionRetry>,
        stop: watch::Receiver<bool>,
    ) -> Self {
        Self {
            client,
            session: None,
            tasks,
            retry_tx,
            stop,
        }
    }

    pub(crate) async fn run(mut self) -> Result<(), ClientRunError> {
        loop {
            if *self.stop.borrow_and_update() {
                self.stop().await;
                return Ok(());
            }
            if self
                .session
                .as_ref()
                .is_some_and(|session| session.has_pending())
            {
                let event = {
                    let session = self
                        .session
                        .as_mut()
                        .expect("region heartbeat session was checked");
                    tokio::select! {
                        biased;
                        changed = self.stop.changed() => {
                            changed.expect("client stop sender must outlive region heartbeat");
                            if *self.stop.borrow_and_update() {
                                self.stop().await;
                                return Ok(());
                            }
                            continue;
                        }
                        event = session.next_event() => event,
                    }
                };
                match event {
                    RegionHeartbeatEvent::Accepted { region_id } => {
                        let _ = region_id;
                    }
                    RegionHeartbeatEvent::Retry { region_id } => {
                        let retry = RegionRetry {
                            region_id,
                            due: Instant::now() + REGION_HEARTBEAT_RETRY,
                        };
                        if self.retry_tx.send(retry).await.is_err() {
                            return Err(ClientRunError::WorkerExited {
                                worker: "region heartbeat producer",
                            });
                        }
                    }
                    RegionHeartbeatEvent::Failed { region_id, source } => {
                        return Err(ClientRunError::RegionHeartbeat {
                            region_id,
                            consecutive_failures: REGION_HEARTBEAT_MAX_FAILURES,
                            source,
                        });
                    }
                }
                continue;
            }
            let task = tokio::select! {
                biased;
                changed = self.stop.changed() => {
                    changed.expect("client stop sender must outlive region heartbeat");
                    if *self.stop.borrow_and_update() {
                        self.stop().await;
                        return Ok(());
                    }
                    continue;
                }
                task = self.tasks.recv() => match task {
                    Some(task) => task,
                    None => return Err(ClientRunError::WorkerExited {
                        worker: "region heartbeat task producer",
                    }),
                }
            };
            if self.session.is_none() {
                let mut stop = self.stop.clone();
                let client = self.client.clone();
                let operation = client.open_region_heartbeat();
                tokio::pin!(operation);
                loop {
                    tokio::select! {
                        biased;
                        changed = stop.changed() => {
                            changed.expect("client stop sender must outlive region heartbeat");
                            if *stop.borrow_and_update() {
                                self.stop().await;
                                return Ok(());
                            }
                        }
                        session = &mut operation => {
                            self.session = Some(session);
                            break;
                        }
                    }
                }
            }
            self.handle(task).await;
        }
    }

    async fn handle(&mut self, task: RegionHeartbeat) {
        if let Some(session) = self.session.as_mut() {
            let _ = session.try_send(task);
        }
    }

    async fn stop(&mut self) {
        self.session = None;
        self.tasks.close();
        while self.tasks.try_recv().is_ok() {}
    }
}

pub(crate) struct RegionRetry {
    pub(crate) region_id: u64,
    pub(crate) due: Instant,
}

pub(crate) struct RegionHeartbeatScheduler {
    observations: watch::Receiver<Arc<HeartbeatState>>,
    tasks: mpsc::Sender<RegionHeartbeat>,
    retries: mpsc::Receiver<RegionRetry>,
    stop: watch::Receiver<bool>,
    due: BTreeMap<u64, Instant>,
}

impl RegionHeartbeatScheduler {
    pub(crate) fn new(
        observations: watch::Receiver<Arc<HeartbeatState>>,
        tasks: mpsc::Sender<RegionHeartbeat>,
        retries: mpsc::Receiver<RegionRetry>,
        stop: watch::Receiver<bool>,
    ) -> Self {
        Self {
            observations,
            tasks,
            retries,
            stop,
            due: BTreeMap::new(),
        }
    }

    pub(crate) async fn run(mut self) -> Result<(), ClientRunError> {
        self.sync_state();
        loop {
            if *self.stop.borrow_and_update() {
                self.stop().await;
                return Ok(());
            }
            self.handle().await?;
            let next = self.due.values().copied().min();
            let wake = next.unwrap_or_else(Instant::now);
            tokio::select! {
                biased;
                changed = self.stop.changed() => {
                    changed.expect("client stop sender must outlive region heartbeat scheduler");
                    if *self.stop.borrow_and_update() {
                        self.stop().await;
                        return Ok(());
                    }
                }
                changed = self.observations.changed() => {
                    if changed.is_err() {
                        return Err(ClientRunError::HeartbeatStateClosed);
                    }
                    self.sync_state();
                }
                retry = self.retries.recv() => match retry {
                    Some(retry) => self.enqueue_retry(retry),
                    None => return Err(ClientRunError::WorkerExited {
                        worker: "region heartbeat worker",
                    }),
                },
                _ = sleep_until(wake), if next.is_some() => {}
            }
        }
    }

    async fn handle(&mut self) -> Result<(), ClientRunError> {
        let now = Instant::now();
        let due: Vec<u64> = self
            .due
            .iter()
            .filter(|(_, deadline)| **deadline <= now)
            .map(|(&region_id, _)| region_id)
            .collect();
        for region_id in due {
            let state = self.observations.borrow_and_update();
            let heartbeat = match state.as_ref() {
                HeartbeatState::Active { regions, .. } => regions
                    .get(&region_id)
                    .filter(|heartbeat| heartbeat.leader_id == Some(heartbeat.peer_id))
                    .cloned(),
                HeartbeatState::Pending => None,
            };
            drop(state);
            let Some(heartbeat) = heartbeat else {
                self.due.remove(&region_id);
                continue;
            };
            match self.tasks.try_send(heartbeat) {
                Ok(()) => {
                    self.due.insert(region_id, now + REGION_HEARTBEAT_INTERVAL);
                }
                Err(mpsc::error::TrySendError::Full(_)) => {
                    self.due.insert(region_id, now + REGION_HEARTBEAT_RETRY);
                }
                Err(mpsc::error::TrySendError::Closed(_)) => {
                    return Err(ClientRunError::WorkerExited {
                        worker: "region heartbeat worker",
                    });
                }
            }
        }
        Ok(())
    }

    fn sync_state(&mut self) {
        let state = self.observations.borrow_and_update().clone();
        let now = Instant::now();
        let mut active = BTreeSet::new();
        if let HeartbeatState::Active { regions, .. } = state.as_ref() {
            active.extend(
                regions
                    .iter()
                    .filter(|(_, heartbeat)| heartbeat.leader_id == Some(heartbeat.peer_id))
                    .map(|(&region_id, _)| region_id),
            );
        }
        self.due.retain(|region_id, _| active.contains(region_id));
        for region_id in active {
            self.due.entry(region_id).or_insert(now);
        }
    }

    fn enqueue_retry(&mut self, retry: RegionRetry) {
        if !self.due.contains_key(&retry.region_id) {
            return;
        }
        self.due
            .entry(retry.region_id)
            .and_modify(|due| *due = (*due).min(retry.due));
    }

    async fn stop(&mut self) {
        self.due.clear();
        self.retries.close();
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

#[cfg(test)]
#[path = "../../tests/unit/scheduler/heartbeat.rs"]
mod tests;
