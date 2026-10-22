use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::time::Duration;

use bytes::Bytes;
use tokio::sync::{Semaphore, oneshot, watch};
use tokio::time::Instant;

use super::*;
use crate::command::{ExecutionError, PutCommand, TxnFailure, TxnOption, TxnOutcome, TxnSuccess};

fn write_job() -> (
    WriteJob,
    CallerLifetime,
    oneshot::Receiver<Result<TxnOutcome, ExecutionError>>,
) {
    let (reply, reply_rx) = oneshot::channel();
    let (stage, stage_rx) = watch::channel(WriteStage::Waiting);
    let alive = Arc::new(AtomicBool::new(true));
    let cancellation = Arc::new(StdMutex::new(None));
    let lifetime = CallerLifetime {
        alive: Arc::clone(&alive),
        cancellation: Arc::clone(&cancellation),
        completed: false,
    };
    let job = WriteJob {
        command: TxnCommand {
            key: Bytes::from_static(b"/registry/key"),
            option: TxnOption::IfModRevision(0),
            success: TxnSuccess::Put(PutCommand {
                value: Bytes::from_static(b"value"),
                lease_id: 0,
            }),
            failure: TxnFailure::ReadCurrent,
        },
        deadline: Instant::now() + Duration::from_secs(60),
        replacements: 0,
        observed_watermark: 0,
        _permit: Arc::new(Semaphore::new(1)).try_acquire_owned().unwrap(),
        reply,
        alive,
        cancellation,
        stage,
        stage_rx,
    };
    (job, lifetime, reply_rx)
}

#[test]
fn test_write_batch_unrelated_completion() {
    let (current_job, mut current_lifetime, _current_reply) = write_job();
    let current_jobs = vec![current_job];
    let (_current_batch, current_rx) = bind_write_batch_cancellations(&current_jobs);

    let (old_job, mut old_lifetime, _old_reply) = write_job();
    let old_jobs = vec![old_job];
    let (_old_batch, old_rx) = bind_write_batch_cancellations(&old_jobs);
    old_lifetime.complete();
    drop(old_lifetime);
    assert!(!old_rx.has_changed().unwrap());

    let (queued_job, queued_lifetime, queued_reply) = write_job();
    drop(queued_lifetime);
    drop(queued_reply);
    assert!(!current_rx.has_changed().unwrap());
    assert!(write_job_live(&current_jobs[0]));
    assert!(!write_job_live(&queued_job));
    current_lifetime.complete();
}

#[tokio::test]
async fn test_write_batch_member_cancel() {
    let (cancelled_job, cancelled_lifetime, cancelled_reply) = write_job();
    let (remaining_job, mut remaining_lifetime, _remaining_reply) = write_job();
    let mut jobs = vec![cancelled_job, remaining_job];
    let (_batch, mut cancellation_rx) = bind_write_batch_cancellations(&jobs);

    drop(cancelled_lifetime);
    drop(cancelled_reply);
    assert!(cancellation_rx.has_changed().unwrap());
    cancellation_rx.changed().await.unwrap();
    prune_write_jobs(&mut jobs);

    assert_eq!(jobs.len(), 1);
    assert!(write_job_live(&jobs[0]));
    assert!(!cancellation_rx.has_changed().unwrap());
    remaining_lifetime.complete();
}

#[tokio::test]
async fn test_write_batch_last_member() {
    let (job, lifetime, reply) = write_job();
    let mut jobs = vec![job];
    let (_batch, mut cancellation_rx) = bind_write_batch_cancellations(&jobs);
    drop(lifetime);
    drop(reply);

    assert!(cancellation_rx.has_changed().unwrap());
    cancellation_rx.changed().await.unwrap();
    prune_write_jobs(&mut jobs);
    assert!(jobs.is_empty());
}
