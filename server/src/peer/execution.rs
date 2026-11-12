use std::collections::VecDeque;
use std::future::Future;
use std::num::NonZeroU32;
use std::panic::resume_unwind;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex as StdMutex};

use openraft::error::ClientWriteError;
use tokio::sync::{OwnedSemaphorePermit, Semaphore, mpsc, oneshot, watch};
use tokio::task::JoinSet;
use tokio::time::{Instant, sleep_until};

use crate::command::{
    ExecutionError, OutcomeUnknownCause, RaftCommand, RaftOutcome, RangeCommand, RangeOutcome,
    RevisionFailure, RevisionRequest, TsoRange, TxnCommand, TxnOutcome, allocate_revision,
    peek_revision,
};
use crate::raft::RaftGroup;

const MAX_REVISION_REPLACEMENTS: u8 = 3;

struct DataTasks {
    closed: AtomicBool,
    tasks: StdMutex<JoinSet<()>>,
}

impl DataTasks {
    fn new() -> Self {
        Self {
            closed: AtomicBool::new(false),
            tasks: StdMutex::new(JoinSet::new()),
        }
    }

    fn spawn(&self, future: impl Future<Output = ()> + Send + 'static) -> bool {
        let mut tasks = self.tasks.lock().expect("peer task set lock poisoned");
        if self.closed.load(Ordering::Acquire) {
            return false;
        }
        tasks.spawn(future);
        true
    }

    fn close(&self) {
        let _tasks = self.tasks.lock().expect("peer task set lock poisoned");
        self.closed.store(true, Ordering::Release);
    }

    async fn wait(&self) {
        let mut tasks =
            std::mem::take(&mut *self.tasks.lock().expect("peer task set lock poisoned"));
        while let Some(result) = tasks.join_next().await {
            if let Err(error) = result
                && error.is_panic()
            {
                resume_unwind(error.into_panic());
            }
        }
    }
}

fn reap_children(children: &mut JoinSet<()>) {
    while let Some(result) = children.try_join_next() {
        if let Err(error) = result
            && error.is_panic()
        {
            resume_unwind(error.into_panic());
        }
    }
}

async fn join_child(children: &mut JoinSet<()>) {
    if let Some(Err(error)) = children.join_next().await
        && error.is_panic()
    {
        resume_unwind(error.into_panic());
    }
}

pub(super) struct AdmissionGate {
    closed: StdMutex<bool>,
}

impl AdmissionGate {
    pub(super) fn new() -> Self {
        Self {
            closed: StdMutex::new(false),
        }
    }

    pub(super) fn close(&self) {
        *self.closed.lock().expect("admission gate lock poisoned") = true;
    }

    fn check_write(&self) -> Result<(), ExecutionError> {
        if self.is_closed() {
            Err(not_admitted("peer execution is closed to new admissions"))
        } else {
            Ok(())
        }
    }

    fn check_read(&self) -> Result<(), ExecutionError> {
        if self.is_closed() {
            Err(read_unavailable(
                "peer execution is closed to new admissions",
            ))
        } else {
            Ok(())
        }
    }

    fn is_closed(&self) -> bool {
        *self.closed.lock().expect("admission gate lock poisoned")
    }

    pub(super) fn begin_admission(
        &self,
        stage: &watch::Sender<WriteStage>,
    ) -> Result<bool, ExecutionError> {
        let closed = self.closed.lock().expect("admission gate lock poisoned");
        if *closed {
            return Err(not_admitted("peer closed before Raft admission"));
        }
        Ok(stage.send_if_modified(|stage| {
            if *stage == WriteStage::Waiting {
                *stage = WriteStage::Admitting;
                true
            } else {
                false
            }
        }))
    }

    pub(super) fn reenter_waiting(&self, stage: &watch::Sender<WriteStage>) -> bool {
        let closed = self.closed.lock().expect("admission gate lock poisoned");
        if *closed {
            return false;
        }
        stage.send_replace(WriteStage::Waiting);
        true
    }
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(super) enum WriteStage {
    Waiting,
    Admitting,
    InFlight,
    Done,
    Canceled,
}

struct CallerLifetime {
    alive: Arc<AtomicBool>,
    cancellation: Arc<StdMutex<Option<watch::Sender<u64>>>>,
    completed: bool,
}

impl CallerLifetime {
    fn complete(&mut self) {
        self.completed = true;
    }
}

impl Drop for CallerLifetime {
    fn drop(&mut self) {
        self.alive.store(false, Ordering::Release);
        if !self.completed
            && let Some(cancellations) = self
                .cancellation
                .lock()
                .expect("write cancellation lock poisoned")
                .as_ref()
        {
            cancellations.send_modify(|generation| *generation = generation.wrapping_add(1));
        }
    }
}

pub(super) struct PeerExecution {
    permits: Arc<Semaphore>,
    tso: mpsc::Sender<RevisionRequest>,
    tasks: Arc<DataTasks>,
    writes: Arc<WriteCoordinator>,
    reads: Arc<ReadCoordinator>,
    admission: Arc<AdmissionGate>,
}

impl PeerExecution {
    pub(super) fn new(permit_capacity: usize, ctx: &crate::context::NodeContext) -> Self {
        Self {
            permits: Arc::new(Semaphore::new(permit_capacity)),
            tso: ctx.scheduler.revisions.clone(),
            tasks: Arc::new(DataTasks::new()),
            writes: Arc::new(WriteCoordinator::new()),
            reads: Arc::new(ReadCoordinator::new()),
            admission: Arc::new(AdmissionGate::new()),
        }
    }

    pub(super) fn close(&self) {
        self.admission.close();
        self.tasks.close();
    }

    pub(super) async fn stop(&self) {
        self.close();
        self.tasks.wait().await;
    }

    pub(super) async fn txn(
        &self,
        raft: RaftGroup,
        deadline: Instant,
        command: TxnCommand,
    ) -> Result<TxnOutcome, ExecutionError> {
        self.admission.check_write()?;
        let permit = self.acquire_permit(deadline).await.map_err(not_admitted)?;
        let (reply, mut reply_rx) = oneshot::channel();
        let (stage_tx, mut stage_rx) = watch::channel(WriteStage::Waiting);
        let alive = Arc::new(AtomicBool::new(true));
        let cancellation = Arc::new(StdMutex::new(None));
        let mut lifetime = CallerLifetime {
            alive: Arc::clone(&alive),
            cancellation: Arc::clone(&cancellation),
            completed: false,
        };
        let job = WriteJob {
            command,
            deadline,
            replacements: 0,
            observed_watermark: raft.view().watermark(),
            _permit: permit,
            reply,
            alive,
            cancellation,
            stage: stage_tx.clone(),
            stage_rx: stage_rx.clone(),
        };
        self.writes.enqueue(
            job,
            raft.clone(),
            self.tso.clone(),
            Arc::clone(&self.tasks),
            Arc::clone(&self.admission),
        );

        tokio::select! {
            biased;
            result = &mut reply_rx => {
                if result.is_ok() {
                    lifetime.complete();
                }
                reply_result(result, *stage_rx.borrow())
            }
            _ = sleep_until(deadline) => {
                let result =
                    wait_after_write_deadline(&mut reply_rx, &mut stage_rx, &stage_tx).await;
                lifetime.complete();
                result
            }
        }
    }

    pub(super) async fn range(
        &self,
        raft: RaftGroup,
        deadline: Instant,
        command: RangeCommand,
    ) -> Result<RangeOutcome, ExecutionError> {
        self.admission.check_read()?;
        let permit = self
            .acquire_permit(deadline)
            .await
            .map_err(read_unavailable)?;
        let (reply, mut reply_rx) = oneshot::channel();
        let alive = Arc::new(AtomicBool::new(true));
        let cancellation = Arc::new(StdMutex::new(None));
        let mut lifetime = CallerLifetime {
            alive: Arc::clone(&alive),
            cancellation: Arc::clone(&cancellation),
            completed: false,
        };
        let job = ReadJob {
            observed_watermark: raft.view().watermark(),
            command,
            deadline,
            _permit: permit,
            reply,
            alive,
            cancellation,
        };
        let enqueued = self.reads.enqueue(
            job,
            raft.clone(),
            self.tso.clone(),
            Arc::clone(&self.tasks),
            Arc::clone(&self.admission),
        );
        tokio::select! {
            biased;
            _ = enqueued => {}
            _ = sleep_until(deadline) => {
                return Err(read_unavailable("deadline expired awaiting read queue"));
            }
        }

        tokio::select! {
            biased;
            result = &mut reply_rx => {
                let result = result.unwrap_or_else(|_| panic!("read execution ended without a result"));
                lifetime.complete();
                result
            }
            _ = sleep_until(deadline) => Err(read_unavailable("deadline expired awaiting read barrier")),
        }
    }

    async fn acquire_permit(&self, deadline: Instant) -> Result<OwnedSemaphorePermit, Arc<str>> {
        tokio::select! {
            biased;
            result = Arc::clone(&self.permits).acquire_owned() => {
                result.map_err(|_| Arc::from("admission permit semaphore is closed"))
            }
            _ = sleep_until(deadline) => Err(Arc::from("deadline expired awaiting admission permit")),
        }
    }
}

struct WriteJob {
    command: TxnCommand,
    deadline: Instant,
    replacements: u8,
    observed_watermark: i64,
    _permit: OwnedSemaphorePermit,
    reply: oneshot::Sender<Result<TxnOutcome, ExecutionError>>,
    alive: Arc<AtomicBool>,
    cancellation: Arc<StdMutex<Option<watch::Sender<u64>>>>,
    stage: watch::Sender<WriteStage>,
    stage_rx: watch::Receiver<WriteStage>,
}

struct WriteQueueState {
    pending: VecDeque<WriteJob>,
    running: bool,
}

struct WriteCoordinator {
    state: StdMutex<WriteQueueState>,
}

impl WriteCoordinator {
    fn new() -> Self {
        Self {
            state: StdMutex::new(WriteQueueState {
                pending: VecDeque::new(),
                running: false,
            }),
        }
    }

    fn enqueue(
        self: &Arc<Self>,
        job: WriteJob,
        raft: RaftGroup,
        tso: mpsc::Sender<RevisionRequest>,
        tasks: Arc<DataTasks>,
        admission: Arc<AdmissionGate>,
    ) {
        let mut state = self.state.lock().expect("write queue lock poisoned");
        if Instant::now() >= job.deadline {
            drop(state);
            finish_write(
                job,
                Err(not_admitted("deadline expired awaiting write queue")),
            );
            return;
        }
        if state.running {
            state.pending.push_back(job);
            return;
        }
        let coordinator = Arc::clone(self);
        let runner_tasks = Arc::clone(&tasks);
        if !tasks.spawn(run_write_queue(
            coordinator,
            raft,
            tso,
            runner_tasks,
            admission,
        )) {
            drop(state);
            finish_write(
                job,
                Err(not_admitted(
                    "peer tasks are closed to new write queue tasks",
                )),
            );
            return;
        }
        state.pending.push_back(job);
        state.running = true;
    }
}

fn bind_write_batch_cancellations(jobs: &[WriteJob]) -> (watch::Sender<u64>, watch::Receiver<u64>) {
    let (cancellations, cancellation_rx) = watch::channel(0);
    for job in jobs {
        *job.cancellation
            .lock()
            .expect("write cancellation lock poisoned") = Some(cancellations.clone());
    }
    (cancellations, cancellation_rx)
}

fn clear_write_batch_cancellations(jobs: &[WriteJob]) {
    for job in jobs {
        *job.cancellation
            .lock()
            .expect("write cancellation lock poisoned") = None;
    }
}

async fn run_write_queue(
    coordinator: Arc<WriteCoordinator>,
    raft: RaftGroup,
    tso: mpsc::Sender<RevisionRequest>,
    tasks: Arc<DataTasks>,
    admission: Arc<AdmissionGate>,
) {
    let mut children = JoinSet::new();
    loop {
        reap_children(&mut children);
        let pending = {
            let mut state = coordinator.state.lock().expect("write queue lock poisoned");
            if state.pending.is_empty() {
                if children.is_empty() {
                    state.running = false;
                    return;
                }
                None
            } else {
                Some(std::mem::take(&mut state.pending))
            }
        };
        let Some(mut pending) = pending else {
            join_child(&mut children).await;
            continue;
        };
        while !pending.is_empty() {
            let batch_len = pending.len().min(u32::MAX as usize);
            let batch: Vec<_> = pending.drain(..batch_len).collect();
            let (batch_cancellations, mut cancellation_rx) = bind_write_batch_cancellations(&batch);
            run_write_batch(
                batch,
                Arc::clone(&coordinator),
                raft.clone(),
                tso.clone(),
                &mut cancellation_rx,
                &mut children,
                Arc::clone(&tasks),
                Arc::clone(&admission),
            )
            .await;
            drop(batch_cancellations);
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn run_write_batch(
    jobs: Vec<WriteJob>,
    coordinator: Arc<WriteCoordinator>,
    raft: RaftGroup,
    tso: mpsc::Sender<RevisionRequest>,
    cancellation_rx: &mut watch::Receiver<u64>,
    children: &mut JoinSet<()>,
    tasks: Arc<DataTasks>,
    admission: Arc<AdmissionGate>,
) {
    let Some((jobs, allocation)) = allocate_write_batch(jobs, &raft, &tso, cancellation_rx).await
    else {
        return;
    };
    assert_eq!(
        allocation.count.get() as usize,
        jobs.len(),
        "TSO allocation count must match the fixed write batch"
    );

    for (slot, job) in jobs.into_iter().enumerate() {
        if !write_job_live(&job) {
            finish_or_drop_write(job, not_admitted("deadline expired before Raft admission"));
            continue;
        }
        let admitted = match admission.begin_admission(&job.stage) {
            Ok(admitted) => admitted,
            Err(error) => {
                finish_or_drop_write(job, error);
                continue;
            }
        };
        if !admitted {
            drop(job);
            continue;
        }
        if let Err(error) = ensure_write_leader(&raft) {
            finish_write(job, Err(error));
            continue;
        }
        let offset = i64::try_from(slot).expect("write slot must fit in i64");
        let revision = allocation
            .first_revision
            .checked_add(offset)
            .expect("validated TSO allocation must fit in i64");
        let command = job.command.clone();
        let received = tokio::select! {
            biased;
            result = raft.client_write_ff(RaftCommand::Txn { revision, command }) => Some(result),
            _ = sleep_until(job.deadline) => None,
        };
        let Some(received) = received else {
            finish_write(
                job,
                Err(not_admitted("deadline expired awaiting raft admission")),
            );
            continue;
        };
        match received {
            Err(error) => finish_write(job, Err(not_admitted(error.to_string()))),
            Ok(receiver) => {
                job.stage.send_replace(WriteStage::InFlight);
                let completion_coordinator = Arc::clone(&coordinator);
                let completion_raft = raft.clone();
                let completion_tso = tso.clone();
                let completion_tasks = Arc::clone(&tasks);
                let completion_admission = Arc::clone(&admission);
                children.spawn(async move {
                        match receiver.await {
                            Err(_) => finish_write(
                                job,
                                Err(ExecutionError::OutcomeUnknown {
                                    cause: OutcomeUnknownCause::ReplyLost,
                                    leader_peer_id: None,
                                    leader_store_id: None,
                                }),
                            ),
                            Ok(Err(error)) => finish_write(job, Err(write_client_error(error))),
                            Ok(Ok(response)) => match response.data {
                                RaftOutcome::Txn(outcome) => finish_write(job, Ok(outcome)),
                                RaftOutcome::RevisionReject { watermark } => {
                                    if completion_admission.reenter_waiting(&job.stage) {
                                        if job.replacements >= MAX_REVISION_REPLACEMENTS {
                                            finish_write(
                                                job,
                                                Err(not_admitted(format!(
                                                    "revision rejected at watermark {watermark} after {MAX_REVISION_REPLACEMENTS} replacements"
                                                ))),
                                            );
                                        } else if !job.alive.load(Ordering::Acquire)
                                            || job.reply.is_closed()
                                        {
                                            drop(job);
                                        } else if Instant::now() >= job.deadline {
                                            finish_write(
                                                job,
                                                Err(not_admitted(
                                                    "deadline expired after revision rejection",
                                                )),
                                            );
                                        } else {
                                            let mut job = job;
                                            job.replacements += 1;
                                            job.observed_watermark =
                                                completion_raft.view().watermark();
                                            completion_coordinator.enqueue(
                                                job,
                                                completion_raft,
                                                completion_tso,
                                                completion_tasks,
                                                completion_admission,
                                            );
                                        }
                                    } else {
                                        finish_write(
                                            job,
                                            Err(not_admitted(format!(
                                                "revision rejected at watermark {watermark} after peer close"
                                            ))),
                                        );
                                    }
                                }
                                RaftOutcome::Advance { .. } | RaftOutcome::None => {
                                    panic!("txn entry must produce a txn outcome")
                                }
                            },
                        }
                    });
            }
        }
    }
}

async fn allocate_write_batch(
    mut jobs: Vec<WriteJob>,
    raft: &RaftGroup,
    tso: &mpsc::Sender<RevisionRequest>,
    cancellation_rx: &mut watch::Receiver<u64>,
) -> Option<(Vec<WriteJob>, TsoRange)> {
    loop {
        prune_write_jobs(&mut jobs);
        if jobs.is_empty() {
            clear_write_batch_cancellations(&jobs);
            return None;
        }
        let observed_watermark = jobs
            .iter()
            .map(|job| job.observed_watermark)
            .max()
            .unwrap_or(0);
        let min_revision = raft.view().watermark().max(observed_watermark);
        let count = u32::try_from(jobs.len())
            .ok()
            .and_then(NonZeroU32::new)
            .expect("write batch must fit a nonzero u32 count");
        let min_deadline = jobs
            .iter()
            .map(|job| job.deadline)
            .min()
            .expect("nonempty write batch has a deadline");
        let max_deadline = jobs
            .iter()
            .map(|job| job.deadline)
            .max()
            .expect("nonempty write batch has a deadline");
        let allocation = allocate_revision(tso, count, min_revision, max_deadline);
        tokio::pin!(allocation);
        let result = tokio::select! {
            biased;
            result = &mut allocation => Some(result),
            _ = cancellation_rx.changed() => None,
            _ = sleep_until(min_deadline) => None,
        };
        if let Some(result) = result {
            clear_write_batch_cancellations(&jobs);
            match result {
                Ok(range) => return Some((jobs, range)),
                Err(error) => {
                    finish_tso_failed_writes(jobs, revision_diagnostic(error));
                    return None;
                }
            }
        }
    }
}

fn prune_write_jobs(jobs: &mut Vec<WriteJob>) {
    let now = Instant::now();
    let mut active = Vec::with_capacity(jobs.len());
    for job in jobs.drain(..) {
        if now >= job.deadline {
            finish_or_drop_write(
                job,
                not_admitted("deadline expired awaiting TSO allocation"),
            );
        } else if write_job_live(&job) {
            active.push(job);
        } else {
            drop(job);
        }
    }
    *jobs = active;
}

fn write_job_live(job: &WriteJob) -> bool {
    job.alive.load(Ordering::Acquire)
        && !job.reply.is_closed()
        && *job.stage_rx.borrow() == WriteStage::Waiting
        && Instant::now() < job.deadline
}

fn finish_or_drop_write(job: WriteJob, error: ExecutionError) {
    if job.alive.load(Ordering::Acquire) && !job.reply.is_closed() {
        finish_write(job, Err(error));
    }
}

fn finish_tso_failed_writes(jobs: Vec<WriteJob>, diagnostic: Arc<str>) {
    for job in jobs {
        if job.alive.load(Ordering::Acquire) && !job.reply.is_closed() {
            finish_write(job, Err(not_admitted(Arc::clone(&diagnostic))));
        } else {
            drop(job);
        }
    }
}

fn finish_write(job: WriteJob, result: Result<TxnOutcome, ExecutionError>) {
    let _ = job.reply.send(result);
    job.stage.send_replace(WriteStage::Done);
}

fn reply_result(
    result: Result<Result<TxnOutcome, ExecutionError>, oneshot::error::RecvError>,
    stage: WriteStage,
) -> Result<TxnOutcome, ExecutionError> {
    match result {
        Ok(result) => result,
        Err(_) => Err(write_reply_lost(stage)),
    }
}

fn write_reply_lost(stage: WriteStage) -> ExecutionError {
    if stage == WriteStage::InFlight {
        ExecutionError::OutcomeUnknown {
            cause: OutcomeUnknownCause::ReplyLost,
            leader_peer_id: None,
            leader_store_id: None,
        }
    } else {
        not_admitted("write execution ended before Raft admission")
    }
}

async fn wait_after_write_deadline(
    reply_rx: &mut oneshot::Receiver<Result<TxnOutcome, ExecutionError>>,
    stage_rx: &mut watch::Receiver<WriteStage>,
    stage_tx: &watch::Sender<WriteStage>,
) -> Result<TxnOutcome, ExecutionError> {
    loop {
        match reply_rx.try_recv() {
            Ok(result) => return result,
            Err(oneshot::error::TryRecvError::Closed) => {
                return Err(write_reply_lost(*stage_rx.borrow()));
            }
            Err(oneshot::error::TryRecvError::Empty) => {}
        }
        let stage = *stage_rx.borrow();
        match stage {
            WriteStage::Waiting => {
                let canceled = stage_tx.send_if_modified(|stage| {
                    if *stage == WriteStage::Waiting {
                        *stage = WriteStage::Canceled;
                        true
                    } else {
                        false
                    }
                });
                if canceled {
                    return Err(not_admitted("deadline expired before Raft admission"));
                }
            }
            WriteStage::Admitting => {
                let result = tokio::select! {
                    biased;
                    result = &mut *reply_rx => Some(result),
                    changed = stage_rx.changed() => {
                        if changed.is_err() {
                            return Err(write_reply_lost(stage));
                        }
                        None
                    }
                };
                if let Some(result) = result {
                    return reply_result(result, *stage_rx.borrow());
                }
            }
            WriteStage::InFlight => match reply_rx.try_recv() {
                Ok(result) => return result,
                Err(oneshot::error::TryRecvError::Closed) => {
                    return Err(write_reply_lost(WriteStage::InFlight));
                }
                Err(oneshot::error::TryRecvError::Empty) => {
                    return Err(ExecutionError::OutcomeUnknown {
                        cause: OutcomeUnknownCause::Timeout,
                        leader_peer_id: None,
                        leader_store_id: None,
                    });
                }
            },
            WriteStage::Done => {
                return match reply_rx.await {
                    Ok(result) => result,
                    Err(_) => Err(write_reply_lost(WriteStage::Done)),
                };
            }
            WriteStage::Canceled => {
                return Err(not_admitted("deadline expired before Raft admission"));
            }
        }
    }
}
struct ReadJob {
    command: RangeCommand,
    deadline: Instant,
    observed_watermark: i64,
    _permit: OwnedSemaphorePermit,
    reply: oneshot::Sender<Result<RangeOutcome, ExecutionError>>,
    alive: Arc<AtomicBool>,
    cancellation: Arc<StdMutex<Option<watch::Sender<u64>>>>,
}

struct ReadQueueState {
    pending: VecDeque<ReadJob>,
    running: bool,
}

struct ReadCoordinator {
    state: StdMutex<ReadQueueState>,
}

impl ReadCoordinator {
    fn new() -> Self {
        Self {
            state: StdMutex::new(ReadQueueState {
                pending: VecDeque::new(),
                running: false,
            }),
        }
    }

    async fn enqueue(
        self: &Arc<Self>,
        job: ReadJob,
        raft: RaftGroup,
        tso: mpsc::Sender<RevisionRequest>,
        tasks: Arc<DataTasks>,
        admission: Arc<AdmissionGate>,
    ) {
        let mut state = self.state.lock().expect("read queue lock poisoned");
        if state.running {
            state.pending.push_back(job);
            return;
        }
        let coordinator = Arc::clone(self);
        if !tasks.spawn(run_read_queue(coordinator, raft, tso, admission)) {
            drop(state);
            finish_or_drop_read(job, "peer tasks are closed to new read queue tasks");
            return;
        }
        state.pending.push_back(job);
        state.running = true;
    }
}

async fn run_read_queue(
    coordinator: Arc<ReadCoordinator>,
    raft: RaftGroup,
    tso: mpsc::Sender<RevisionRequest>,
    admission: Arc<AdmissionGate>,
) {
    let mut children = JoinSet::new();
    loop {
        reap_children(&mut children);
        let batch = {
            let mut state = coordinator.state.lock().expect("read queue lock poisoned");
            if state.pending.is_empty() {
                if children.is_empty() {
                    state.running = false;
                    return;
                }
                None
            } else {
                Some(
                    std::mem::take(&mut state.pending)
                        .into_iter()
                        .collect::<Vec<_>>(),
                )
            }
        };
        let Some(batch) = batch else {
            join_child(&mut children).await;
            continue;
        };
        let (batch_cancellations, cancellation_rx) = watch::channel(0);
        for job in &batch {
            *job.cancellation
                .lock()
                .expect("read cancellation lock poisoned") = Some(batch_cancellations.clone());
        }
        let batch_raft = raft.clone();
        let batch_tso = tso.clone();
        let batch_admission = Arc::clone(&admission);
        children.spawn(process_read_batch(
            batch,
            batch_raft,
            batch_tso,
            cancellation_rx,
            batch_admission,
        ));
    }
}

async fn process_read_batch(
    mut jobs: Vec<ReadJob>,
    raft: RaftGroup,
    tso: mpsc::Sender<RevisionRequest>,
    mut cancellation_rx: watch::Receiver<u64>,
    admission: Arc<AdmissionGate>,
) {
    prune_read_jobs(&mut jobs);
    if jobs.is_empty() {
        return;
    }
    if let Err(error) = admission.check_read() {
        finish_barrier_failed_reads(jobs, error);
        return;
    }
    let observed_watermark = jobs
        .iter()
        .map(|job| job.observed_watermark)
        .max()
        .unwrap_or(0);
    let min_revision = raft.view().watermark().max(observed_watermark);
    let current_revision = loop {
        prune_read_jobs(&mut jobs);
        if jobs.is_empty() {
            return;
        }
        let min_deadline = jobs
            .iter()
            .map(|job| job.deadline)
            .min()
            .expect("nonempty read batch has a deadline");
        let max_deadline = jobs
            .iter()
            .map(|job| job.deadline)
            .max()
            .expect("nonempty read batch has a deadline");
        let peek = peek_revision(&tso, min_revision, max_deadline);
        tokio::pin!(peek);
        let result = tokio::select! {
            biased;
            result = &mut peek => Some(result),
            _ = cancellation_rx.changed() => None,
            _ = sleep_until(min_deadline) => None,
        };
        if let Some(result) = result {
            match result {
                Ok(current_revision) => break current_revision,
                Err(error) => {
                    finish_tso_failed_reads(jobs, revision_diagnostic(error));
                    return;
                }
            }
        }
    };

    let mut eligible = Vec::with_capacity(jobs.len());
    for job in jobs {
        if !read_job_live(&job) {
            finish_or_drop_read(job, "deadline expired before read barrier");
            continue;
        }
        let requested_revision = job.command.option().at_revision;
        if requested_revision > current_revision {
            finish_read(
                job,
                Err(ExecutionError::FutureRevision {
                    requested_revision,
                    current_revision,
                }),
            );
        } else {
            eligible.push(job);
        }
    }
    if eligible.is_empty() {
        return;
    }

    let mut view = raft.view();
    prune_read_jobs(&mut eligible);
    if eligible.is_empty() {
        return;
    }

    let mut required_revision = eligible
        .iter()
        .map(|job| read_target(&job.command, current_revision))
        .filter(|revision| *revision > 0)
        .max();
    if required_revision.is_some_and(|revision| view.watermark() < revision) {
        prune_read_jobs(&mut eligible);
        if eligible.is_empty() {
            return;
        }
        required_revision = eligible
            .iter()
            .map(|job| read_target(&job.command, current_revision))
            .filter(|revision| *revision > 0)
            .max();
    }
    if let Some(required_revision) = required_revision
        && view.watermark() < required_revision
    {
        if let Err(error) = admission.check_read() {
            finish_barrier_failed_reads(eligible, error);
            return;
        }
        let receiver = match raft
            .client_write_ff(RaftCommand::Advance {
                revision: required_revision,
            })
            .await
        {
            Ok(receiver) => receiver,
            Err(error) => {
                finish_barrier_failed_reads(eligible, read_unavailable(error.to_string()));
                return;
            }
        };
        let response = match receiver.await {
            Ok(Ok(response)) => response,
            Ok(Err(error)) => {
                finish_barrier_failed_reads(eligible, read_client_error(error));
                return;
            }
            Err(_) => {
                finish_barrier_failed_reads(eligible, read_unavailable("advance reply lost"));
                return;
            }
        };
        let log_id = response.log_id;
        let watermark = match response.data {
            RaftOutcome::Advance { watermark } => watermark,
            RaftOutcome::Txn(_) | RaftOutcome::RevisionReject { .. } | RaftOutcome::None => {
                panic!("advance entry must produce an advance outcome")
            }
        };
        assert!(
            watermark >= required_revision,
            "successful advance outcome must cover its requested revision"
        );
        view = raft.view();
        assert!(
            view.last_applied().is_some_and(|log| log >= log_id),
            "published view must include the complete advance LogId"
        );
        assert!(
            view.watermark() >= required_revision,
            "published view must cover the successful advance target"
        );
    }
    for job in eligible {
        if !read_job_live(&job) {
            finish_or_drop_read(job, "deadline expired before range scan");
            continue;
        }
        let read_revision = read_target(&job.command, current_revision);
        let outcome = view.range(&job.command, read_revision, current_revision);
        finish_read(job, Ok(outcome));
    }
}

fn prune_read_jobs(jobs: &mut Vec<ReadJob>) {
    let now = Instant::now();
    let mut active = Vec::with_capacity(jobs.len());
    for job in jobs.drain(..) {
        if now >= job.deadline {
            finish_or_drop_read(job, "deadline expired awaiting read barrier");
        } else if read_job_live(&job) {
            active.push(job);
        } else {
            drop(job);
        }
    }
    *jobs = active;
}

fn read_job_live(job: &ReadJob) -> bool {
    job.alive.load(Ordering::Acquire) && !job.reply.is_closed() && Instant::now() < job.deadline
}

fn finish_or_drop_read(job: ReadJob, diagnostic: &'static str) {
    if job.alive.load(Ordering::Acquire) && !job.reply.is_closed() {
        finish_read(job, Err(read_unavailable(diagnostic)));
    }
}

fn finish_tso_failed_reads(jobs: Vec<ReadJob>, diagnostic: Arc<str>) {
    for job in jobs {
        if job.alive.load(Ordering::Acquire) && !job.reply.is_closed() {
            finish_read(job, Err(read_unavailable(Arc::clone(&diagnostic))));
        } else {
            drop(job);
        }
    }
}

fn finish_barrier_failed_reads(jobs: Vec<ReadJob>, error: ExecutionError) {
    for job in jobs {
        if Instant::now() >= job.deadline {
            finish_or_drop_read(job, "deadline expired awaiting read barrier");
        } else if read_job_live(&job) {
            finish_read(job, Err(error.clone()));
        } else {
            drop(job);
        }
    }
}

fn read_target(command: &RangeCommand, current_revision: i64) -> i64 {
    let requested_revision = command.option().at_revision;
    if requested_revision == 0 {
        current_revision
    } else {
        requested_revision
    }
}

fn finish_read(job: ReadJob, result: Result<RangeOutcome, ExecutionError>) {
    let _ = job.reply.send(result);
}

fn ensure_write_leader(raft: &RaftGroup) -> Result<(), ExecutionError> {
    let metrics = raft.metrics();
    if metrics.current_leader == Some(metrics.id) {
        return Ok(());
    }
    let leader_store_id = metrics.current_leader.and_then(|leader| {
        metrics
            .membership_config
            .nodes()
            .find(|(peer_id, _)| **peer_id == leader)
            .map(|(_, node)| node.store_id)
    });
    Err(ExecutionError::NotLeader {
        leader_peer_id: metrics.current_leader,
        leader_store_id,
    })
}

fn write_client_error(error: ClientWriteError<u64, crate::command::Peer>) -> ExecutionError {
    match error {
        ClientWriteError::ForwardToLeader(forward) => ExecutionError::OutcomeUnknown {
            cause: OutcomeUnknownCause::ForwardToLeader,
            leader_peer_id: forward.leader_id,
            leader_store_id: forward.leader_node.map(|node| node.store_id),
        },
        error => not_admitted(error.to_string()),
    }
}

fn read_client_error(error: ClientWriteError<u64, crate::command::Peer>) -> ExecutionError {
    match error {
        ClientWriteError::ForwardToLeader(forward) => ExecutionError::NotLeader {
            leader_peer_id: forward.leader_id,
            leader_store_id: forward.leader_node.map(|node| node.store_id),
        },
        error => read_unavailable(error.to_string()),
    }
}

fn revision_diagnostic(error: RevisionFailure) -> Arc<str> {
    match error {
        RevisionFailure::DeadlineExceeded => Arc::from("TSO request deadline exceeded"),
        RevisionFailure::Closed => Arc::from("TSO request channel closed"),
        RevisionFailure::Diagnostic(message) => message,
    }
}

fn not_admitted(diagnostic: impl Into<Arc<str>>) -> ExecutionError {
    ExecutionError::NotAdmitted {
        diagnostic: Some(diagnostic.into()),
    }
}

fn read_unavailable(diagnostic: impl Into<Arc<str>>) -> ExecutionError {
    ExecutionError::ReadUnavailable {
        diagnostic: Some(diagnostic.into()),
    }
}
#[cfg(test)]
#[path = "../../tests/unit/peer/execution.rs"]
mod tests;
