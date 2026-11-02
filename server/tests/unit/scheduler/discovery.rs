use std::time::Duration;

use tokio::sync::{mpsc, oneshot, watch};
use tokio::time::Instant;

use super::AddressWorker;
use crate::command::{PeerAddressFailure, PeerAddressRequest, Store};
use crate::scheduler::Client;
use crate::scheduler::test_support::SchedulerHarness;

const CLUSTER: u64 = 51;

fn request(
    store_id: u64,
    deadline: Instant,
) -> (
    PeerAddressRequest,
    oneshot::Receiver<Result<String, PeerAddressFailure>>,
) {
    let (reply, receiver) = oneshot::channel();
    (
        PeerAddressRequest {
            store_id,
            deadline,
            reply,
        },
        receiver,
    )
}

#[tokio::test]
async fn test_address_worker_resolves_store_and_maps_not_found() {
    let mut harness = SchedulerHarness::reserve(CLUSTER).await;
    harness.serve().await;
    let mut client = Client::connect(harness.endpoint()).await.unwrap();
    let (requests, receiver) = mpsc::channel(4);
    let (stop, stop_rx) = watch::channel(false);
    let worker = tokio::spawn(AddressWorker::new(client.clone(), receiver, stop_rx).run());

    let store_id = client.alloc_id(1).await.unwrap().first_id;
    let (pending, reply) = request(store_id, Instant::now() + Duration::from_secs(5));
    requests.send(pending).await.unwrap();
    assert_eq!(reply.await.unwrap(), Err(PeerAddressFailure::StoreNotFound));

    let store = Store {
        store_id,
        client_address: "127.0.0.1:1099".to_owned(),
        peer_address: "127.0.0.1:2099".to_owned(),
    };
    client.put_store(&store).await.unwrap();
    let (pending, reply) = request(store_id, Instant::now() + Duration::from_secs(5));
    requests.send(pending).await.unwrap();
    assert_eq!(reply.await.unwrap(), Ok(store.peer_address));

    stop.send_replace(true);
    worker.await.unwrap().unwrap();
    harness.stop().await;
}

#[tokio::test]
async fn test_address_worker_deadline_is_typed() {
    let mut harness = SchedulerHarness::reserve(CLUSTER).await;
    harness.serve().await;
    let mut client = Client::connect(harness.endpoint()).await.unwrap();
    let store_id = client.alloc_id(1).await.unwrap().first_id;
    let (requests, receiver) = mpsc::channel(4);
    let (stop, stop_rx) = watch::channel(false);
    let worker = tokio::spawn(AddressWorker::new(client, receiver, stop_rx).run());

    let (pending, reply) = request(store_id, Instant::now() - Duration::from_secs(1));
    requests.send(pending).await.unwrap();
    assert_eq!(
        reply.await.unwrap(),
        Err(PeerAddressFailure::DeadlineExceeded)
    );

    stop.send_replace(true);
    worker.await.unwrap().unwrap();
    harness.stop().await;
}

#[tokio::test]
async fn test_address_worker_stop_settles_queued_replies() {
    let mut harness = SchedulerHarness::reserve(CLUSTER).await;
    harness.serve().await;
    let client = Client::connect(harness.endpoint()).await.unwrap();
    let (requests, receiver) = mpsc::channel(4);
    let (stop, stop_rx) = watch::channel(false);
    let (pending, reply) = request(1, Instant::now() + Duration::from_secs(5));
    requests.send(pending).await.unwrap();
    stop.send_replace(true);

    AddressWorker::new(client, receiver, stop_rx)
        .run()
        .await
        .unwrap();
    assert_eq!(reply.await.unwrap(), Err(PeerAddressFailure::Closed));
    harness.stop().await;
}
