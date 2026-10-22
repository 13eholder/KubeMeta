use std::num::NonZeroU32;

use kubemeta_proto::kubemeta as native;

use super::*;
use crate::command::{ControlDecodeError, TsoRange};

const CLUSTER: u64 = 41;

fn tso_response(first_revision: i64, count: u32, current_revision: i64) -> native::TsoResponse {
    native::TsoResponse {
        header: Some(native::ResponseHeader {
            cluster_id: CLUSTER,
            error: None,
        }),
        first_revision,
        count,
        current_revision,
    }
}

#[test]
fn test_revision_decode() {
    let count = NonZeroU32::new(3).unwrap();
    let allocation = encode_tso_allocate(CLUSTER, count, 0).unwrap();
    assert_eq!(allocation.header.unwrap().cluster_id, CLUSTER);
    assert_eq!(allocation.count, count.get());
    assert!(!allocation.peek);
    assert_eq!(allocation.min_revision, 0);
    let peek = encode_tso_peek(CLUSTER, 4).unwrap();
    assert_eq!(peek.header.unwrap().cluster_id, CLUSTER);
    assert_eq!(peek.count, 0);
    assert!(peek.peek);
    assert_eq!(peek.min_revision, 4);
    assert!(matches!(
        encode_tso_allocate(CLUSTER, count, -1),
        Err(ControlDecodeError::Protocol(_))
    ));

    assert_eq!(
        decode_tso_allocation(tso_response(2, 3, 4), CLUSTER, count, 0).unwrap(),
        TsoRange {
            first_revision: 2,
            count,
            current_revision: 4,
        }
    );

    let invalid_allocations = [
        (tso_response(1, 3, 3), count, 0),
        (tso_response(2, 2, 3), count, 0),
        (tso_response(2, 3, 5), count, 0),
        (
            tso_response(i64::MAX, 2, i64::MAX),
            NonZeroU32::new(2).unwrap(),
            0,
        ),
        (tso_response(10, 1, 10), NonZeroU32::new(1).unwrap(), 10),
    ];
    for (response, requested_count, minimum) in invalid_allocations {
        assert!(matches!(
            decode_tso_allocation(response, CLUSTER, requested_count, minimum),
            Err(ControlDecodeError::Protocol(_))
        ));
    }
    assert!(matches!(
        decode_tso_allocation(
            native::TsoResponse {
                header: Some(native::ResponseHeader {
                    cluster_id: CLUSTER + 1,
                    error: None,
                }),
                ..tso_response(2, 3, 4)
            },
            CLUSTER,
            count,
            0,
        ),
        Err(ControlDecodeError::Protocol(_))
    ));
    assert!(matches!(
        decode_tso_allocation(
            native::TsoResponse {
                header: None,
                ..tso_response(2, 3, 4)
            },
            CLUSTER,
            count,
            0,
        ),
        Err(ControlDecodeError::Protocol(_))
    ));

    assert_eq!(
        decode_tso_peek(tso_response(0, 0, 3), CLUSTER, 3).unwrap(),
        3
    );
    for response in [
        tso_response(1, 0, 3),
        tso_response(0, 1, 3),
        tso_response(0, 0, 2),
        tso_response(0, 0, 0),
    ] {
        assert!(matches!(
            decode_tso_peek(response, CLUSTER, 3),
            Err(ControlDecodeError::Protocol(_))
        ));
    }
}
