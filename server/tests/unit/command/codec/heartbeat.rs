use bytes::Bytes;
use kubemeta_proto::kubemeta as native;

use super::*;
use crate::command::{
    ControlDecodeError, PeerIdentity, PeerProgress, RegionEpoch, RegionHeartbeat, StoreHeartbeat,
};

const CLUSTER: u64 = 41;

#[test]
fn test_heartbeat_decode() {
    let store = StoreHeartbeat {
        store_id: 6,
        capacity_bytes: 100,
        available_bytes: 40,
        replica_count: 3,
    };
    let request = encode_store_heartbeat(CLUSTER, &store);
    assert_eq!(request.header.unwrap().cluster_id, CLUSTER);
    assert_eq!(request.store_id, store.store_id);
    assert_eq!(request.capacity_bytes, store.capacity_bytes);
    assert_eq!(request.available_bytes, store.available_bytes);
    assert_eq!(request.replica_count, store.replica_count);

    let acknowledged = native::StoreHeartbeatResponse {
        header: Some(native::ResponseHeader {
            cluster_id: CLUSTER,
            error: None,
        }),
        scheduler_time_unix_ms: 1_700_000_000_000,
        store_state: native::StoreState::Up as i32,
    };
    assert!(decode_store_heartbeat(acknowledged.clone(), CLUSTER).is_ok());
    assert!(matches!(
        decode_store_heartbeat(
            native::StoreHeartbeatResponse {
                store_state: native::StoreState::Unspecified as i32,
                ..acknowledged.clone()
            },
            CLUSTER,
        ),
        Err(ControlDecodeError::Protocol(_))
    ));
    assert!(matches!(
        decode_store_heartbeat(
            native::StoreHeartbeatResponse {
                scheduler_time_unix_ms: -1,
                ..acknowledged.clone()
            },
            CLUSTER,
        ),
        Err(ControlDecodeError::Protocol(_))
    ));
    assert!(matches!(
        decode_store_heartbeat(
            native::StoreHeartbeatResponse {
                header: None,
                ..acknowledged.clone()
            },
            CLUSTER,
        ),
        Err(ControlDecodeError::Protocol(_))
    ));

    let region = RegionHeartbeat {
        region_id: 7,
        store_id: 6,
        start_key: Bytes::from_static(b"/registry/"),
        end_key: Bytes::from_static(b"/registry0"),
        peer_id: 8,
        epoch: RegionEpoch {
            version: 1,
            conf_ver: 2,
        },
        peers: vec![
            PeerIdentity {
                peer_id: 8,
                store_id: 6,
            },
            PeerIdentity {
                peer_id: 9,
                store_id: 7,
            },
        ],
        leader_id: Some(8),
        leader_store_id: Some(6),
        leader_term: 4,
        watermark: 29,
        leader_last_log_index: Some(35),
        progress: vec![
            PeerProgress {
                peer_id: 9,
                matched_index: Some(33),
            },
            PeerProgress {
                peer_id: 10,
                matched_index: None,
            },
        ],
    };
    let request = encode_region_heartbeat(CLUSTER, &region).unwrap();
    assert_eq!(request.header.unwrap().cluster_id, CLUSTER);
    let wire_region = request.region.unwrap();
    assert_eq!(wire_region.region_id, region.region_id);
    assert_eq!(
        wire_region.range,
        Some(native::Interval {
            start_key: region.start_key.clone(),
            end_key: region.end_key.clone(),
        })
    );
    assert_eq!(
        wire_region.epoch,
        Some(native::RegionEpoch {
            version: 1,
            conf_ver: 2,
        })
    );
    assert_eq!(
        wire_region.peers,
        vec![
            native::Peer {
                peer_id: 8,
                store_id: 6,
            },
            native::Peer {
                peer_id: 9,
                store_id: 7,
            },
        ]
    );
    assert_eq!(request.leader.unwrap().peer_id, 8);
    assert_eq!(request.leader_term, 4);
    assert_eq!(request.watermark, 29);
    assert_eq!(request.leader_last_log_index, Some(35));
    assert_eq!(
        request.progress,
        vec![
            native::PeerProgress {
                peer_id: 9,
                matched_index: Some(33),
            },
            native::PeerProgress {
                peer_id: 10,
                matched_index: None,
            },
        ]
    );
    assert!(matches!(
        encode_region_heartbeat(
            CLUSTER,
            &RegionHeartbeat {
                leader_id: None,
                ..region.clone()
            }
        ),
        Err(ControlDecodeError::Protocol(_))
    ));

    assert!(
        decode_region_heartbeat(
            native::RegionHeartbeatResponse {
                header: Some(native::ResponseHeader {
                    cluster_id: CLUSTER,
                    error: None,
                }),
                region_id: 7,
            },
            CLUSTER,
            7,
        )
        .is_ok()
    );
    assert!(matches!(
        decode_region_heartbeat(
            native::RegionHeartbeatResponse {
                header: Some(native::ResponseHeader {
                    cluster_id: CLUSTER,
                    error: None,
                }),
                region_id: 8,
            },
            CLUSTER,
            7,
        ),
        Err(ControlDecodeError::Protocol(_))
    ));
    assert!(matches!(
        decode_region_heartbeat(
            native::RegionHeartbeatResponse {
                header: Some(native::ResponseHeader {
                    cluster_id: CLUSTER + 1,
                    error: None,
                }),
                region_id: 7,
            },
            CLUSTER,
            7,
        ),
        Err(ControlDecodeError::Protocol(_))
    ));
    assert!(matches!(
        decode_region_heartbeat(
            native::RegionHeartbeatResponse {
                header: Some(native::ResponseHeader {
                    cluster_id: CLUSTER,
                    error: Some(native::Error {
                        message: String::from("invalid request"),
                        kind: Some(native::error::Kind::InvalidRequest(
                            native::InvalidRequest { cause: None },
                        )),
                    }),
                }),
                region_id: 7,
            },
            CLUSTER,
            7,
        ),
        Err(ControlDecodeError::Remote(_))
    ));
}
