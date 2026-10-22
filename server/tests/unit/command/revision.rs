use std::num::NonZeroU32;
use std::time::Duration;

use tokio::sync::{mpsc, oneshot};
use tokio::time::Instant;

use crate::command::{RevisionFailure, RevisionRequest, TsoRange, allocate_revision};

#[tokio::test]
async fn test_revision_queue_expiry() {
    let (sender, mut receiver) = mpsc::channel(1);
    let (reply, _reply_receiver) = oneshot::channel();
    sender
        .send(RevisionRequest::Peek {
            min_revision: 0,
            deadline: Instant::now() + Duration::from_secs(1),
            reply,
        })
        .await
        .expect("queue fixture must be accepted");

    let result = allocate_revision(
        &sender,
        NonZeroU32::new(1).expect("allocation count must be positive"),
        0,
        Instant::now() + Duration::from_millis(10),
    )
    .await;
    assert_eq!(result, Err(RevisionFailure::DeadlineExceeded));
    assert!(matches!(
        receiver.try_recv(),
        Ok(RevisionRequest::Peek { .. })
    ));
    assert!(receiver.try_recv().is_err());
}

#[tokio::test]
async fn test_revision_original_deadline() {
    let (sender, mut receiver) = mpsc::channel(1);
    let deadline = Instant::now() + Duration::from_millis(40);
    let count = NonZeroU32::new(1).expect("allocation count must be positive");
    let task = tokio::spawn(async move { allocate_revision(&sender, count, 0, deadline).await });

    let request = receiver.recv().await.expect("revision request must arrive");
    tokio::time::sleep(Duration::from_millis(80)).await;
    let RevisionRequest::Allocate { reply, .. } = request else {
        panic!("expected an allocation request");
    };
    assert!(
        reply
            .send(Ok(TsoRange {
                first_revision: 1,
                count,
                current_revision: 1,
            }))
            .is_err()
    );
    assert_eq!(task.await.unwrap(), Err(RevisionFailure::DeadlineExceeded));
}
