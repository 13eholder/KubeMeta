use std::future::Future;
use std::num::NonZeroU32;
use std::pin::Pin;
use std::task::{Context, Poll, Waker};
use std::time::Duration;

use tokio::time::Instant;

use crate::command::{RevisionFailure, allocate_revision, peek_revision};
use crate::node::test_support::tso_fixture;

const CLUSTER: u64 = 41;

fn poll_once<F: Future>(future: Pin<&mut F>) -> Poll<F::Output> {
    let mut context = Context::from_waker(Waker::noop());
    future.poll(&mut context)
}

#[tokio::test(flavor = "current_thread")]
async fn test_revision_cancel_discards_stream() {
    let fixture = tso_fixture(CLUSTER).await;
    let sender = fixture.client();
    let warmup_count = NonZeroU32::new(2).expect("allocation count must be positive");
    let warmup = allocate_revision(
        &sender,
        warmup_count,
        0,
        Instant::now() + Duration::from_secs(5),
    )
    .await
    .unwrap();

    let canceled_count = NonZeroU32::new(5).expect("allocation count must be positive");
    let mut canceled = Box::pin(allocate_revision(
        &sender,
        canceled_count,
        warmup.current_revision,
        Instant::now() + Duration::from_secs(5),
    ));
    assert!(matches!(poll_once(canceled.as_mut()), Poll::Pending));
    tokio::task::yield_now().await;
    drop(canceled);

    let mut canceled_peek = Box::pin(peek_revision(
        &sender,
        warmup.current_revision,
        Instant::now() + Duration::from_secs(5),
    ));
    assert!(matches!(poll_once(canceled_peek.as_mut()), Poll::Pending));
    tokio::task::yield_now().await;
    drop(canceled_peek);

    let next_count = NonZeroU32::new(3).expect("allocation count must be positive");
    let next = allocate_revision(
        &sender,
        next_count,
        warmup.current_revision,
        Instant::now() + Duration::from_secs(5),
    )
    .await
    .unwrap();
    assert!(next.first_revision > warmup.current_revision);
    assert_eq!(next.count, next_count);
    assert_eq!(next.current_revision, next.first_revision + 2);
    assert_eq!(
        peek_revision(
            &sender,
            next.current_revision,
            Instant::now() + Duration::from_secs(5)
        )
        .await
        .unwrap(),
        next.current_revision
    );
    fixture.close().await;
}

#[tokio::test]
async fn test_revision_original_deadline() {
    let mut fixture = tso_fixture(CLUSTER).await;
    let sender = fixture.client();
    fixture.stop_scheduler().await;

    let deadline = Instant::now() + Duration::from_millis(250);
    let outer_deadline = deadline + Duration::from_millis(100);
    let result = tokio::time::timeout_at(
        outer_deadline,
        allocate_revision(
            &sender,
            NonZeroU32::new(1).expect("allocation count must be positive"),
            0,
            deadline,
        ),
    )
    .await
    .expect("TSO retries must remain within the original deadline");
    assert!(matches!(
        result,
        Err(RevisionFailure::DeadlineExceeded | RevisionFailure::Diagnostic(_))
    ));
    assert!(Instant::now() <= outer_deadline);
    fixture.close().await;
}

#[tokio::test(flavor = "current_thread")]
async fn test_revision_close_settles_replies() {
    let fixture = tso_fixture(CLUSTER).await;
    let sender = fixture.client();
    let mut request = Box::pin(allocate_revision(
        &sender,
        NonZeroU32::new(1).expect("allocation count must be positive"),
        0,
        Instant::now() + Duration::from_secs(30),
    ));
    assert!(matches!(poll_once(request.as_mut()), Poll::Pending));

    fixture.close().await;
    assert_eq!(request.await, Err(RevisionFailure::Closed));
}

#[tokio::test(flavor = "current_thread")]
async fn test_stop_settles_revision() {
    let fixture = tso_fixture(CLUSTER).await;
    let sender = fixture.client();
    let mut request = Box::pin(peek_revision(
        &sender,
        0,
        Instant::now() + Duration::from_secs(30),
    ));
    assert!(matches!(poll_once(request.as_mut()), Poll::Pending));

    fixture.close().await;
    assert_eq!(request.await, Err(RevisionFailure::Closed));
}
