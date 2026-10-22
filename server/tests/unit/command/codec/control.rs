use bytes::Bytes;
use kubemeta_proto::kubemeta as native;

use super::*;
use crate::command::{BootstrapInput, ControlDecodeError, PeerIdentity, RegionEpoch, StoreRecord};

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

#[test]
fn test_control_decode() {
    assert_eq!(
        decode_get_members(native::GetMembersResponse {
            header: Some(native::ResponseHeader {
                cluster_id: CLUSTER,
                error: None,
            }),
            ..native::GetMembersResponse::default()
        })
        .unwrap(),
        CLUSTER
    );
    assert!(matches!(
        decode_get_members(native::GetMembersResponse::default()),
        Err(ControlDecodeError::Protocol(_))
    ));
    assert!(matches!(
        decode_get_members(native::GetMembersResponse {
            header: Some(native::ResponseHeader {
                cluster_id: 0,
                error: None,
            }),
            ..native::GetMembersResponse::default()
        }),
        Err(ControlDecodeError::Protocol(_))
    ));

    let alloc_request = encode_alloc_id(CLUSTER, 3);
    assert_eq!(alloc_request.header.unwrap().cluster_id, CLUSTER);
    assert_eq!(alloc_request.count, 3);
    let ids = decode_alloc_id(
        native::AllocIdResponse {
            header: Some(native::ResponseHeader {
                cluster_id: CLUSTER,
                error: None,
            }),
            first_id: 11,
            count: 3,
        },
        CLUSTER,
        3,
    )
    .unwrap();
    assert_eq!(ids.first_id, 11);
    assert_eq!(ids.count, 3);
    for (first_id, response_count, requested_count) in [(0, 3, 3), (11, 2, 3), (u64::MAX - 1, 3, 3)]
    {
        assert!(matches!(
            decode_alloc_id(
                native::AllocIdResponse {
                    header: Some(native::ResponseHeader {
                        cluster_id: CLUSTER,
                        error: None,
                    }),
                    first_id,
                    count: response_count,
                },
                CLUSTER,
                requested_count,
            ),
            Err(ControlDecodeError::Protocol(_))
        ));
    }

    let store = StoreRecord {
        store_id: 10,
        client_address: String::from("127.0.0.1:2380"),
        peer_address: String::from("127.0.0.1:2381"),
    };
    let put_store = encode_put_store(CLUSTER, &store);
    assert_eq!(put_store.header.unwrap().cluster_id, CLUSTER);
    assert_eq!(
        put_store.store,
        Some(native::Store {
            store_id: 10,
            client_address: store.client_address.clone(),
            peer_address: store.peer_address.clone(),
        })
    );
    assert!(
        decode_put_store(
            native::PutStoreResponse {
                header: Some(native::ResponseHeader {
                    cluster_id: CLUSTER,
                    error: None,
                }),
                store: Some(native::Store {
                    store_id: 10,
                    client_address: store.client_address.clone(),
                    peer_address: store.peer_address.clone(),
                }),
            },
            CLUSTER,
            10,
        )
        .is_ok()
    );
    assert!(matches!(
        decode_put_store(
            native::PutStoreResponse {
                header: Some(native::ResponseHeader {
                    cluster_id: CLUSTER,
                    error: None,
                }),
                store: None,
            },
            CLUSTER,
            10,
        ),
        Err(ControlDecodeError::Protocol(_))
    ));
    assert!(matches!(
        decode_put_store(
            native::PutStoreResponse {
                header: Some(native::ResponseHeader {
                    cluster_id: CLUSTER,
                    error: None,
                }),
                store: Some(native::Store {
                    store_id: 11,
                    ..native::Store::default()
                }),
            },
            CLUSTER,
            10,
        ),
        Err(ControlDecodeError::Protocol(_))
    ));

    let bootstrap = encode_bootstrap(
        CLUSTER,
        &BootstrapInput {
            store_id: 10,
            region_id: 7,
            peers: vec![
                PeerIdentity {
                    peer_id: 2,
                    store_id: 20,
                },
                PeerIdentity {
                    peer_id: 1,
                    store_id: 10,
                },
            ],
            start_key: Bytes::from_static(b"/registry/"),
            end_key: Bytes::from_static(b"/registry0"),
            epoch: RegionEpoch {
                version: 1,
                conf_ver: 2,
            },
        },
    );
    assert_eq!(bootstrap.header.unwrap().cluster_id, CLUSTER);
    assert_eq!(
        bootstrap.region.unwrap().peers,
        vec![
            native::Peer {
                peer_id: 1,
                store_id: 10,
            },
            native::Peer {
                peer_id: 2,
                store_id: 20,
            },
        ]
    );
    assert!(
        decode_bootstrap(
            native::BootstrapResponse {
                header: Some(native::ResponseHeader {
                    cluster_id: CLUSTER,
                    error: None,
                }),
            },
            CLUSTER,
        )
        .is_ok()
    );

    let get_region = encode_get_region(CLUSTER, Bytes::from_static(b"/registry/pods"));
    assert_eq!(get_region.header.unwrap().cluster_id, CLUSTER);
    assert_eq!(get_region.key.as_ref(), b"/registry/pods");
    let route = decode_get_region(
        native::GetRegionResponse {
            header: Some(native::ResponseHeader {
                cluster_id: CLUSTER,
                error: None,
            }),
            route: Some(wire_route()),
        },
        CLUSTER,
        b"/registry/pods",
    )
    .unwrap();
    assert_eq!(route.region_id, 7);
    assert_eq!(route.start_key.as_ref(), b"/registry/");
    assert_eq!(route.end_key.as_ref(), b"/registry0");
    assert_eq!(
        route.epoch,
        RegionEpoch {
            version: 1,
            conf_ver: 2
        }
    );
    assert_eq!(
        route.peers,
        vec![
            PeerIdentity {
                peer_id: 1,
                store_id: 10,
            },
            PeerIdentity {
                peer_id: 2,
                store_id: 20,
            },
        ]
    );
    assert_eq!(
        route.leader,
        Some(PeerIdentity {
            peer_id: 1,
            store_id: 10
        })
    );
    assert_eq!(route.leader_term, Some(5));
    assert!(matches!(
        decode_get_region(
            native::GetRegionResponse {
                header: Some(native::ResponseHeader {
                    cluster_id: CLUSTER,
                    error: None,
                }),
                route: Some(wire_route()),
            },
            CLUSTER,
            b"/outside",
        ),
        Err(ControlDecodeError::Protocol(_))
    ));

    let by_id = encode_get_region_by_id(CLUSTER, 7);
    assert_eq!(by_id.header.unwrap().cluster_id, CLUSTER);
    assert!(
        decode_get_region_by_id(
            native::GetRegionByIdResponse {
                header: Some(native::ResponseHeader {
                    cluster_id: CLUSTER,
                    error: None,
                }),
                route: Some(wire_route()),
            },
            CLUSTER,
            7,
        )
        .is_ok()
    );
    assert!(matches!(
        decode_get_region_by_id(
            native::GetRegionByIdResponse {
                header: Some(native::ResponseHeader {
                    cluster_id: CLUSTER,
                    error: None,
                }),
                route: Some(wire_route()),
            },
            CLUSTER,
            8,
        ),
        Err(ControlDecodeError::Protocol(_))
    ));

    let get_all_stores = encode_get_all_stores(CLUSTER);
    assert_eq!(get_all_stores.header.unwrap().cluster_id, CLUSTER);
    assert_eq!(
        decode_get_all_stores(
            native::GetAllStoresResponse {
                header: Some(native::ResponseHeader {
                    cluster_id: CLUSTER,
                    error: None,
                }),
                stores: vec![native::Store {
                    store_id: 10,
                    client_address: store.client_address.clone(),
                    peer_address: store.peer_address.clone(),
                }],
            },
            CLUSTER,
        )
        .unwrap(),
        vec![store]
    );
    assert!(matches!(
        decode_get_all_stores(
            native::GetAllStoresResponse {
                header: Some(native::ResponseHeader {
                    cluster_id: CLUSTER,
                    error: None,
                }),
                stores: vec![
                    native::Store {
                        store_id: 10,
                        ..native::Store::default()
                    },
                    native::Store {
                        store_id: 10,
                        ..native::Store::default()
                    },
                ],
            },
            CLUSTER,
        ),
        Err(ControlDecodeError::Protocol(_))
    ));

    let remote = decode_get_region(
        native::GetRegionResponse {
            header: Some(native::ResponseHeader {
                cluster_id: CLUSTER,
                error: Some(native::Error {
                    message: String::from("region 9 is not registered"),
                    kind: Some(native::error::Kind::RegionNotFound(
                        native::RegionNotFound { region_id: 9 },
                    )),
                }),
            }),
            route: None,
        },
        CLUSTER,
        b"/registry/",
    )
    .unwrap_err();
    let ControlDecodeError::Remote(remote) = remote else {
        panic!("remote business error must remain typed");
    };
    assert!(remote.is_region_not_found());

    let bootstrapped = decode_bootstrap(
        native::BootstrapResponse {
            header: Some(native::ResponseHeader {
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
        },
        CLUSTER,
    )
    .unwrap_err();
    let ControlDecodeError::Remote(remote) = bootstrapped else {
        panic!("remote bootstrap error must remain typed");
    };
    assert_eq!(remote.already_bootstrapped_region_id(), Some(7));
}
