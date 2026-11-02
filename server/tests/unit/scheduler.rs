use bytes::Bytes;
use kubemeta_proto::kubemeta as native;

use super::test_support::SchedulerHarness;
use super::{Client, RemoteRejection};
use crate::command::{Peer, RegionEpoch, Store};
use crate::scheduler::{BootstrapInput, RegionHeartbeat};

const CLUSTER: u64 = 41;
const STORE: u64 = 6;
const REGION: u64 = 7;
const PEER: u64 = 8;

fn invalid_request() -> native::Error {
    native::Error {
        message: String::from("invalid request"),
        kind: Some(native::error::Kind::InvalidRequest(
            native::InvalidRequest { cause: None },
        )),
    }
}

fn already_bootstrapped() -> native::Error {
    native::Error {
        message: String::from("bootstrap already recorded"),
        kind: Some(native::error::Kind::AlreadyBootstrapped(
            native::AlreadyBootstrapped {
                store_id: STORE,
                region_id: REGION,
                peer_id: PEER,
            },
        )),
    }
}
fn remote_rejection(error: native::Error) -> RemoteRejection {
    RemoteRejection::from(error)
}
#[test]
fn test_already_bootstrapped_is_recognized() {
    assert!(remote_rejection(already_bootstrapped()).is_already_bootstrapped());
    assert!(!remote_rejection(invalid_request()).is_already_bootstrapped());
}

#[tokio::test]
async fn test_region_heartbeat_full_state_is_accepted_and_recorded() {
    let mut scheduler = SchedulerHarness::reserve(CLUSTER).await;
    scheduler.serve().await;
    let mut client = Client::connect(scheduler.endpoint())
        .await
        .unwrap();

    let mut stores = Vec::new();
    for index in 0..3u64 {
        let store_id = client.alloc_id(1).await.unwrap().first_id;
        let store = Store {
            store_id,
            client_address: format!("127.0.0.1:254{index}0"),
            peer_address: format!("127.0.0.1:255{index}0"),
        };
        client.put_store(&store).await.unwrap();
        stores.push(store_id);
    }
    let region_id = client.alloc_id(4).await.unwrap().first_id;
    let peers: Vec<Peer> = stores
        .iter()
        .enumerate()
        .map(|(offset, store_id)| Peer {
            peer_id: region_id + 1 + offset as u64,
            store_id: *store_id,
        })
        .collect();
    client
        .bootstrap(
            &BootstrapInput {
                store_id: stores[0],
                region: crate::command::Region {
                    region_id,
                    peers: peers.clone(),
                    range: crate::command::Interval {
                        start_key: Bytes::from_static(b"/registry/"),
                        end_key: Bytes::from_static(b"/registry0"),
                    },
                    epoch: RegionEpoch {
                        version: 1,
                        conf_ver: 1,
                    },
                },
            },
        )
        .await
        .unwrap();

    let mut stream = client.region_heartbeat(region_id).await;
    let leader = peers[1];
    stream
        .exchange(RegionHeartbeat {
            region_id,
            store_id: leader.store_id,
            start_key: Bytes::from_static(b"/registry/"),
            end_key: Bytes::from_static(b"/registry0"),
            peer_id: leader.peer_id,
            epoch: RegionEpoch {
                version: 1,
                conf_ver: 1,
            },
            peers: peers.clone(),
            leader_id: Some(leader.peer_id),
            leader_store_id: Some(leader.store_id),
            leader_term: 4,
            watermark: 29,
        })
        .await
        .unwrap();
    let route = client
        .get_region(Bytes::from_static(b"/registry/pods"))
        .await
        .unwrap();
    assert_eq!(route.leader, Some(leader));
    assert_eq!(route.leader_term, Some(4));
    scheduler.stop().await;
}

#[tokio::test]
async fn test_bootstrap_multi_peer_roundtrip() {
    let mut scheduler = SchedulerHarness::reserve(CLUSTER).await;
    scheduler.serve().await;
    let mut client = Client::connect(scheduler.endpoint())
        .await
        .unwrap();

    let mut stores = Vec::new();
    for index in 0..3u64 {
        let store_id = client.alloc_id(1).await.unwrap().first_id;
        let store = Store {
            store_id,
            client_address: format!("127.0.0.1:250{index}0"),
            peer_address: format!("127.0.0.1:251{index}0"),
        };
        client.put_store(&store).await.unwrap();
        stores.push(store_id);
    }
    let mut registered = client.get_all_stores().await.unwrap();
    registered.sort_by_key(|store| store.store_id);
    let mut expected_store_ids = stores.clone();
    expected_store_ids.sort_unstable();
    assert_eq!(
        registered
            .iter()
            .map(|store| store.store_id)
            .collect::<Vec<_>>(),
        expected_store_ids
    );

    let ids = client.alloc_id(4).await.unwrap();
    let region_id = ids.first_id;
    let peers: Vec<Peer> = stores
        .iter()
        .enumerate()
        .map(|(offset, store_id)| Peer {
            peer_id: region_id + 1 + offset as u64,
            store_id: *store_id,
        })
        .collect();
    let mut shuffled = peers.clone();
    shuffled.reverse();
    client
        .bootstrap(
            &BootstrapInput {
                store_id: stores[0],
                region: crate::command::Region {
                    region_id,
                    peers: shuffled,
                    range: crate::command::Interval {
                        start_key: Bytes::from_static(b"/registry/"),
                        end_key: Bytes::from_static(b"/registry0"),
                    },
                    epoch: RegionEpoch {
                        version: 1,
                        conf_ver: 1,
                    },
                },
            },
        )
        .await
        .unwrap();

    let route = client
        .get_region(Bytes::from_static(b"/registry/pods"))
        .await
        .unwrap();
    assert_eq!(route.region.region_id, region_id);
    assert_eq!(
        route.region.range.start_key,
        Bytes::from_static(b"/registry/")
    );
    assert_eq!(
        route.region.range.end_key,
        Bytes::from_static(b"/registry0")
    );
    assert_eq!(
        route.region.epoch,
        RegionEpoch {
            version: 1,
            conf_ver: 1,
        }
    );
    assert_eq!(route.region.peers, peers);
    assert_eq!(route.leader, None);
    assert_eq!(route.leader_term, None);
    assert_eq!(
        client.get_region_by_id(region_id).await.unwrap(),
        route
    );
    scheduler.stop().await;
}

#[tokio::test]
async fn test_get_stores_return_registered_addresses() {
    let mut scheduler = SchedulerHarness::reserve(CLUSTER).await;
    scheduler.serve().await;
    let mut client = Client::connect(scheduler.endpoint())
        .await
        .unwrap();
    let mut expected = Vec::new();
    for index in 0..2u64 {
        let store_id = client.alloc_id(1).await.unwrap().first_id;
        let store = Store {
            store_id,
            client_address: format!("127.0.0.1:252{index}0"),
            peer_address: format!("127.0.0.1:253{index}0"),
        };
        client.put_store(&store).await.unwrap();
        expected.push(store);
    }
    let mut records = client.get_all_stores().await.unwrap();
    records.sort_by_key(|record| record.store_id);
    assert_eq!(records, expected);
    scheduler.stop().await;
}

#[tokio::test]
async fn test_get_region_without_bootstrap_record_is_region_not_found() {
    let mut scheduler = SchedulerHarness::reserve(CLUSTER).await;
    scheduler.serve().await;
    let mut client = Client::connect(scheduler.endpoint())
        .await
        .unwrap();
    let error = client
        .get_region(Bytes::from_static(b"/registry/"))
        .await
        .unwrap_err();
    assert!(error.is_region_not_found());
    scheduler.stop().await;
}
