use std::num::NonZeroU32;

use bytes::Bytes;
use kubemeta_proto::kubemeta as native;

use super::*;
use crate::command::{
    Interval, Peer, Region, RegionEpoch, RegionRoute, Store, TsoRange,
};
use crate::scheduler::Error;

const CLUSTER: u64 = 41;

fn wire_route() -> native::RegionRoute {
    native::RegionRoute {
        region: Some(native::Region {
            region_id: 7,
            range: Some(native::Interval {
                start_key: Bytes::from_static(b"/registry/"),
                end_key: Bytes::from_static(b"/registry0"),
            }),
            epoch: Some(native::RegionEpoch {
                version: 1,
                conf_ver: 2,
            }),
            peers: vec![
                native::Peer {
                    peer_id: 1,
                    store_id: 10,
                },
                native::Peer {
                    peer_id: 2,
                    store_id: 20,
                },
            ],
        }),
        leader: Some(native::Peer {
            peer_id: 1,
            store_id: 10,
        }),
        leader_term: Some(5),
    }
}

fn acknowledged() -> native::ResponseHeader {
    native::ResponseHeader {
        cluster_id: CLUSTER,
        error: None,
    }
}

#[test]
fn test_route_and_entity_conversions() {
    let route = RegionRoute::from(&wire_route());
    assert_eq!(route.region.region_id, 7);
    assert_eq!(route.region.range.start_key.as_ref(), b"/registry/");
    assert_eq!(route.region.range.end_key.as_ref(), b"/registry0");
    assert_eq!(
        route.region.epoch,
        RegionEpoch {
            version: 1,
            conf_ver: 2
        }
    );
    assert_eq!(
        route.region.peers,
        vec![
            Peer {
                peer_id: 1,
                store_id: 10,
            },
            Peer {
                peer_id: 2,
                store_id: 20,
            },
        ]
    );
    assert_eq!(
        route.leader,
        Some(Peer {
            peer_id: 1,
            store_id: 10
        })
    );
    assert_eq!(route.leader_term, Some(5));

    let region = Region {
        region_id: 7,
        range: Interval {
            start_key: Bytes::from_static(b"/registry/"),
            end_key: Bytes::from_static(b"/registry0"),
        },
        epoch: RegionEpoch {
            version: 1,
            conf_ver: 2,
        },
        peers: vec![Peer {
            peer_id: 1,
            store_id: 10,
        }],
    };
    let wire = native::Region::from(&region);
    assert_eq!(wire.region_id, 7);
    assert_eq!(wire.peers.len(), 1);

    let store = Store {
        store_id: 10,
        client_address: String::from("127.0.0.1:2380"),
        peer_address: String::from("127.0.0.1:2381"),
    };
    let wire = native::Store::from(&store);
    assert_eq!(wire.store_id, 10);
    assert_eq!(wire.client_address, store.client_address);
    assert_eq!(Store::from(&wire), store);

    let ids = IdRange::from(&native::AllocIdResponse {
        header: Some(acknowledged()),
        first_id: 11,
        count: 3,
    });
    assert_eq!(ids.first_id, 11);
    assert_eq!(ids.count, 3);
}

#[test]
fn test_envelope_validation() {
    validate(CLUSTER, Some(&acknowledged())).unwrap();

    assert!(matches!(
        validate(CLUSTER + 1, Some(&acknowledged())),
        Err(Error::ClusterMismatch)
    ));

    let remote = validate(
        CLUSTER,
        Some(&native::ResponseHeader {
            cluster_id: CLUSTER,
            error: Some(native::Error {
                message: String::from("region 9 is not registered"),
                kind: Some(native::error::Kind::RegionNotFound(
                    native::RegionNotFound { region_id: 9 },
                )),
            }),
        }),
    )
    .unwrap_err();
    let Error::Rejected(remote) = remote else {
        panic!("remote business error must remain typed");
    };
    assert!(remote.is_region_not_found());

    let bootstrapped = validate(
        CLUSTER,
        Some(&native::ResponseHeader {
            cluster_id: CLUSTER,
            error: Some(native::Error {
                message: String::from("bootstrap already recorded"),
                kind: Some(native::error::Kind::AlreadyBootstrapped(
                    native::AlreadyBootstrapped {
                        store_id: 10,
                        region_id: 7,
                        peer_id: 1,
                    },
                )),
            }),
        }),
    )
    .unwrap_err();
    let Error::Rejected(remote) = bootstrapped else {
        panic!("remote bootstrap error must remain typed");
    };
    assert_eq!(remote.already_bootstrapped_region_id(), Some(7));
}

#[test]
#[should_panic(expected = "scheduler response must carry a header")]
fn test_missing_header_is_an_invariant() {
    let _ = validate(CLUSTER, None);
}

#[test]
fn test_discovery_validation() {
    assert_eq!(validate_discovery(Some(&acknowledged())).unwrap(), CLUSTER);

    let remote = validate_discovery(Some(&native::ResponseHeader {
        cluster_id: CLUSTER,
        error: Some(native::Error {
            message: String::from("store 10 is not registered"),
            kind: Some(native::error::Kind::StoreNotFound(
                native::StoreNotFound { store_id: 10 },
            )),
        }),
    }))
    .unwrap_err();
    let Error::Rejected(remote) = remote else {
        panic!("remote discovery error must remain typed");
    };
    assert!(remote.is_store_not_found());
}

#[test]
#[should_panic(expected = "scheduler reported a zero cluster id")]
fn test_zero_cluster_is_an_invariant() {
    let _ = validate_discovery(Some(&native::ResponseHeader {
        cluster_id: 0,
        error: None,
    }));
}

#[test]
fn test_tso_conversions() {
    let range = TsoRange::from(&native::TsoResponse {
        header: Some(acknowledged()),
        first_revision: 2,
        count: 3,
        current_revision: 4,
    });
    assert_eq!(
        range,
        TsoRange {
            first_revision: 2,
            count: NonZeroU32::new(3).unwrap(),
            current_revision: 4,
        }
    );

    let allocate = tso_allocate_request(CLUSTER, NonZeroU32::new(3).unwrap(), 0);
    assert_eq!(allocate.header.unwrap().cluster_id, CLUSTER);
    assert_eq!(allocate.count, 3);
    assert!(!allocate.peek);
    assert_eq!(allocate.min_revision, 0);

    let peek = tso_peek_request(CLUSTER, 9);
    assert_eq!(peek.header.unwrap().cluster_id, CLUSTER);
    assert_eq!(peek.count, 0);
    assert!(peek.peek);
    assert_eq!(peek.min_revision, 9);
}

#[test]
#[should_panic(expected = "TSO allocation count must be positive")]
fn test_zero_tso_count_is_an_invariant() {
    let _ = TsoRange::from(&native::TsoResponse {
        header: Some(acknowledged()),
        first_revision: 2,
        count: 0,
        current_revision: 2,
    });
}

#[test]
#[should_panic(expected = "minimum TSO revision must be non-negative")]
fn test_negative_tso_floor_is_an_invariant() {
    let _ = tso_peek_request(CLUSTER, -1);
}

fn region_heartbeat() -> RegionHeartbeat {
    RegionHeartbeat {
        region_id: 7,
        store_id: 10,
        start_key: Bytes::from_static(b"/registry/"),
        end_key: Bytes::from_static(b"/registry0"),
        peer_id: 1,
        epoch: RegionEpoch {
            version: 1,
            conf_ver: 2,
        },
        peers: vec![
            Peer {
                peer_id: 1,
                store_id: 10,
            },
            Peer {
                peer_id: 2,
                store_id: 20,
            },
        ],
        leader_id: Some(1),
        leader_store_id: Some(10),
        leader_term: 5,
        watermark: 9,
    }
}

fn tso_response(first_revision: i64, count: u32, current_revision: i64) -> native::TsoResponse {
    native::TsoResponse {
        header: Some(acknowledged()),
        first_revision,
        count,
        current_revision,
    }
}

#[test]
fn test_region_heartbeat_request() {
    let request = region_heartbeat_request(CLUSTER, &region_heartbeat());
    assert_eq!(request.header.unwrap().cluster_id, CLUSTER);
    let region = request.region.unwrap();
    assert_eq!(region.region_id, 7);
    let range = region.range.unwrap();
    assert_eq!(range.start_key.as_ref(), b"/registry/");
    assert_eq!(range.end_key.as_ref(), b"/registry0");
    assert_eq!(
        region.epoch,
        Some(native::RegionEpoch {
            version: 1,
            conf_ver: 2
        })
    );
    assert_eq!(region.peers.len(), 2);
    assert_eq!(
        request.leader,
        Some(native::Peer {
            peer_id: 1,
            store_id: 10
        })
    );
    assert_eq!(request.leader_term, 5);
    assert_eq!(request.watermark, 9);
    assert_eq!(request.compact_revision, 0);
}

#[test]
#[should_panic(expected = "region heartbeat requires an elected leader")]
fn test_region_heartbeat_requires_elected_leader() {
    let mut heartbeat = region_heartbeat();
    heartbeat.leader_id = None;
    let _ = region_heartbeat_request(CLUSTER, &heartbeat);
}

#[test]
fn test_tso_allocation_contract() {
    let count = NonZeroU32::new(3).unwrap();
    assert_eq!(
        checked_tso_allocation(&tso_response(2, 3, 4), count, 0),
        TsoRange {
            first_revision: 2,
            count,
            current_revision: 4,
        }
    );
    assert_eq!(checked_tso_peek(&tso_response(0, 0, 3), 1), 3);
}

#[test]
#[should_panic(expected = "TSO allocation count must match the request")]
fn test_tso_allocation_count_contract() {
    let _ = checked_tso_allocation(&tso_response(2, 2, 3), NonZeroU32::new(3).unwrap(), 0);
}

#[test]
#[should_panic(expected = "TSO allocation must exceed the minimum revision")]
fn test_tso_allocation_floor_contract() {
    let _ = checked_tso_allocation(&tso_response(1, 1, 1), NonZeroU32::new(1).unwrap(), 1);
}

#[test]
#[should_panic(expected = "TSO peek current revision is below the minimum")]
fn test_tso_peek_floor_contract() {
    let _ = checked_tso_peek(&tso_response(0, 0, 2), 3);
}

#[test]
fn test_store_heartbeat_acknowledgement() {
    assert!(store_heartbeat_ack(&native::StoreHeartbeatResponse {
        header: Some(acknowledged()),
        store_state: native::StoreState::Up as i32,
    })
    .is_ok());
    assert!(matches!(
        store_heartbeat_ack(&native::StoreHeartbeatResponse {
            header: Some(acknowledged()),
            store_state: native::StoreState::Unspecified as i32,
        }),
        Err(Error::StoreNotUp)
    ));
}

#[test]
#[should_panic(expected = "scheduler store state must be known")]
fn test_unknown_store_state_is_an_invariant() {
    let _ = store_heartbeat_ack(&native::StoreHeartbeatResponse {
        header: Some(acknowledged()),
        store_state: 9,
    });
}
