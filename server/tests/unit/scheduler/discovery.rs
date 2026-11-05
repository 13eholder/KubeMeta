use tokio::sync::{mpsc, oneshot, watch};

use super::AddressWorker;
use crate::command::Store;
use crate::scheduler::test_support::SchedulerHarness;
use crate::scheduler::{Client, PeerAddressRequest, SchedulerError};

const CLUSTER: u64 = 51;

fn request(
    store_id: u64,
) -> (
    PeerAddressRequest,
    oneshot::Receiver<Result<String, SchedulerError>>,
) {
    let (reply, receiver) = oneshot::channel();
    (PeerAddressRequest { store_id, reply }, receiver)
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
    let (pending, reply) = request(store_id);
    requests.send(pending).await.unwrap();
    assert!(reply.await.unwrap().unwrap_err().is_store_not_found());

    let store = Store {
        store_id,
        client_address: "127.0.0.1:1099".to_owned(),
        peer_address: "127.0.0.1:2099".to_owned(),
    };
    client.put_store(&store).await.unwrap();
    let (pending, reply) = request(store_id);
    requests.send(pending).await.unwrap();
    assert_eq!(reply.await.unwrap(), Ok(store.peer_address));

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
    let (pending, reply) = request(1);
    requests.send(pending).await.unwrap();
    stop.send_replace(true);

    AddressWorker::new(client, receiver, stop_rx)
        .run()
        .await
        .unwrap();
    assert!(reply.await.is_err());
    harness.stop().await;
}
