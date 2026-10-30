use kubemeta_proto::kubemeta as native;

use super::*;
use crate::command::ControlDecodeError;

const CLUSTER: u64 = 41;

#[test]
fn test_heartbeat_decode() {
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
