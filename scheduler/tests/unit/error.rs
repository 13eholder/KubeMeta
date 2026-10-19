use std::sync::Barrier;

use super::*;

#[test]
fn test_corrupt_state_message() {
    let state = CorruptState::new("store address is not canonical");
    let expected = "corrupt scheduler hard state: store address is not canonical";
    assert_eq!(state.to_string(), expected);
}

#[test]
fn test_fatal_state_serving_before_poison() {
    let fatal = FatalState::new();
    assert!(fatal.ensure_serving().is_ok());
    assert!(fatal.error().is_none());
}

#[test]
fn test_fatal_state_first_error_retained() {
    let fatal = FatalState::new();
    let first = fatal.poison(HardStateOperation::Allocate, meta_store_error());
    let second = fatal.poison(HardStateOperation::Bootstrap, meta_store_error());

    assert!(Arc::ptr_eq(&first, &second));
    assert!(Arc::ptr_eq(&first, &fatal.error().unwrap()));
    assert!(first.to_string().contains("Allocate"));
    assert!(Arc::ptr_eq(&first, &fatal.ensure_serving().unwrap_err()));
}

#[test]
fn test_fatal_state_concurrent_poison() {
    let fatal = FatalState::new();
    let barrier = Arc::new(Barrier::new(8));
    let mut handles = Vec::new();
    for _ in 0..8 {
        let fatal = Arc::clone(&fatal);
        let barrier = Arc::clone(&barrier);
        handles.push(std::thread::spawn(move || {
            barrier.wait();
            fatal.poison(HardStateOperation::PutStore, meta_store_error())
        }));
    }

    let mut errors = Vec::new();
    for handle in handles {
        errors.push(handle.join().unwrap());
    }
    for error in &errors {
        assert!(Arc::ptr_eq(&errors[0], error));
    }
    assert!(Arc::ptr_eq(&errors[0], &fatal.error().unwrap()));
}

#[tokio::test]
async fn test_fatal_state_notifies_subscriber() {
    let fatal = FatalState::new();
    let mut subscriber = fatal.subscribe();
    assert!(!*subscriber.borrow());

    fatal.poison(HardStateOperation::PutStore, meta_store_error());

    subscriber.changed().await.unwrap();
    assert!(*subscriber.borrow());
}

#[tokio::test]
async fn test_fatal_state_late_subscriber_observes_poison() {
    let fatal = FatalState::new();
    fatal.poison(HardStateOperation::Bootstrap, meta_store_error());
    let subscriber = fatal.subscribe();
    assert!(*subscriber.borrow());
}

fn meta_store_error() -> MetaStoreError {
    MetaStoreError::TrailingBytes
}
