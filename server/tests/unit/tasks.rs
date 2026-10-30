use std::panic::AssertUnwindSafe;
use std::sync::Arc;
use std::sync::atomic::Ordering;

use tokio::sync::oneshot;

use super::*;

async fn wait_consumer_parked(set: &TaskSet) {
    while !set.consumer.load(Ordering::Acquire) {
        tokio::task::yield_now().await;
    }
    for _ in 0..16 {
        tokio::task::yield_now().await;
    }
}

#[tokio::test]
async fn test_next_completed_parks_until_spawn_wakes() {
    let set = Arc::new(TaskSet::new());
    let consumer = tokio::spawn({
        let set = Arc::clone(&set);
        async move { set.next_completed().await }
    });
    wait_consumer_parked(&set).await;
    set.spawn(None, |_| async {}).unwrap();
    let result = consumer.await.unwrap();
    assert!(matches!(result, Some(Ok(()))));
}

#[tokio::test]
async fn test_close_clears_empty_waiter_and_wait_takes_over() {
    let set = Arc::new(TaskSet::new());
    let consumer = tokio::spawn({
        let set = Arc::clone(&set);
        async move { set.next_completed().await }
    });
    wait_consumer_parked(&set).await;
    set.close_external_producers();
    assert!(consumer.await.unwrap().is_none());
    assert!(set.wait().await.is_ok());
}

#[tokio::test]
async fn test_wait_drains_live_tasks_to_stable_empty() {
    let set = Arc::new(TaskSet::new());
    let (release, release_rx) = oneshot::channel::<()>();
    set.spawn(None, |_| async {
        let _ = release_rx.await;
    })
    .unwrap();
    set.close_external_producers();
    let waiter = tokio::spawn({
        let set = Arc::clone(&set);
        async move { set.wait().await }
    });
    for _ in 0..16 {
        tokio::task::yield_now().await;
    }
    drop(release);
    assert!(waiter.await.unwrap().is_ok());
}

#[tokio::test]
async fn test_second_consumer_fails_fast_without_corrupting_state() {
    let set = Arc::new(TaskSet::new());
    let first = tokio::spawn({
        let set = Arc::clone(&set);
        async move { set.next_completed().await }
    });
    wait_consumer_parked(&set).await;
    let second = tokio::spawn({
        let set = Arc::clone(&set);
        async move { set.next_completed().await }
    });
    let second_error = second.await.unwrap_err();
    assert!(second_error.is_panic());
    set.spawn(None, |_| async {}).unwrap();
    assert!(matches!(first.await.unwrap(), Some(Ok(()))));
    set.close_external_producers();
    assert!(set.wait().await.is_ok());
}

#[tokio::test]
async fn test_consumer_slot_released_after_exit() {
    let set = TaskSet::new();
    set.spawn(None, |_| async {}).unwrap();
    assert!(matches!(set.next_completed().await, Some(Ok(()))));
    set.close_external_producers();
    assert!(set.wait().await.is_ok());
}

#[tokio::test]
async fn test_closed_top_level_spawn_is_rejected() {
    let set = TaskSet::new();
    set.close_external_producers();
    assert!(matches!(
        set.spawn(None, |_| async {}),
        Err(TaskSetError::Closed)
    ));
}

#[tokio::test]
async fn test_closed_set_accepts_child_registration_from_live_parent() {
    let set = Arc::new(TaskSet::new());
    let (close_now, close_rx) = oneshot::channel::<()>();
    let inner = Arc::clone(&set);
    set.spawn(None, move |parent| async move {
        let _ = close_rx.await;
        inner
            .spawn(Some(&parent), |_| async {})
            .expect("child task registers after close");
    })
    .unwrap();
    set.close_external_producers();
    close_now.send(()).unwrap();
    assert!(set.wait().await.is_ok());
}

#[tokio::test]
async fn test_child_registration_after_parent_termination_fails_fast() {
    let set = Arc::new(TaskSet::new());
    let (token_tx, mut token_rx) = oneshot::channel();
    set.spawn(None, move |parent| async move {
        let _ = token_tx.send(parent);
    })
    .unwrap();
    let parent = loop {
        tokio::task::yield_now().await;
        if let Ok(parent) = token_rx.try_recv() {
            break parent;
        }
    };
    let attempt = std::panic::catch_unwind(AssertUnwindSafe(|| {
        set.spawn(Some(&parent), |_| async {}).unwrap();
    }));
    let payload = attempt.expect_err("late child registration must fail fast");
    let message = payload
        .downcast_ref::<&'static str>()
        .expect("panic payload is a str literal");
    assert!(message.contains("parent task terminated"));
}

#[tokio::test]
async fn test_wait_covers_all_descendants() {
    let set = Arc::new(TaskSet::new());
    let (child_release, child_release_rx) = oneshot::channel::<()>();
    let inner = Arc::clone(&set);
    set.spawn(None, move |parent| async move {
        inner
            .spawn(Some(&parent), move |_| async {
                let _ = child_release_rx.await;
            })
            .expect("child task registers under live parent");
    })
    .unwrap();
    set.close_external_producers();
    let waiter = tokio::spawn({
        let set = Arc::clone(&set);
        async move { set.wait().await }
    });
    for _ in 0..16 {
        tokio::task::yield_now().await;
    }
    drop(child_release);
    assert!(waiter.await.unwrap().is_ok());
}

#[tokio::test]
async fn test_task_panic_resumes_unwind_at_observer() {
    let set = Arc::new(TaskSet::new());
    set.spawn(None, |_| async {
        panic!("managed task panic");
    })
    .unwrap();
    let observer = tokio::spawn({
        let set = Arc::clone(&set);
        async move { set.next_completed().await }
    });
    let error = observer.await.unwrap_err();
    assert!(error.is_panic());
    let payload = error.into_panic();
    let message = payload
        .downcast_ref::<&'static str>()
        .expect("panic payload is a str literal");
    assert_eq!(*message, "managed task panic");
    set.close_external_producers();
    assert!(set.wait().await.is_ok());
}

#[tokio::test]
async fn test_drain_keeps_first_failure_and_joins_all_workers() {
    let mut workers = JoinSet::new();
    let (first_done, first_result) = oneshot::channel();
    workers.spawn(async move {
        first_done.send(()).unwrap();
        ("first", Err("first failure"))
    });
    first_result.await.unwrap();
    let (release, released) = oneshot::channel();
    workers.spawn(async move {
        released.await.unwrap();
        ("second", Err("second failure"))
    });
    let mut panic = None;
    let mut draining = Box::pin(drain_workers(&mut workers, |_| "join failure", &mut panic));
    tokio::select! {
        biased;
        result = &mut draining => panic!("drain returned before the second worker completed: {result:?}"),
        _ = tokio::task::yield_now() => {}
    }
    release.send(()).unwrap();
    assert_eq!(draining.await, Some("first failure"));
    assert!(workers.is_empty());
    assert!(panic.is_none());
}
