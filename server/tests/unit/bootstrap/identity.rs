use std::collections::BTreeMap;
use std::error::Error;
use std::fs;
use std::net::{Ipv4Addr, SocketAddrV4};

use bytes::Bytes;

use super::{
    AllocatedIdentity, BoundIdentity, IdentityError, IdentityPeer, StoreIdentity, decode_identity,
    encode_identity, load_identity, persist_identity,
};
use crate::command::RegionEpoch;
use crate::scheduler::test_support::TempDir;

fn allocated_identity() -> AllocatedIdentity {
    AllocatedIdentity {
        cluster_id: 91,
        store_id: 7,
        client_address: SocketAddrV4::new(Ipv4Addr::new(10, 1, 2, 3), 2380),
        peer_address: SocketAddrV4::new(Ipv4Addr::new(10, 1, 2, 3), 2381),
    }
}

fn bound_identity() -> BoundIdentity {
    BoundIdentity {
        allocated: allocated_identity(),
        region_id: 11,
        local_peer_id: 13,
        start_key: Bytes::from_static(b"/registry/"),
        end_key: Bytes::from_static(b"/registry0"),
        epoch: RegionEpoch {
            version: 2,
            conf_ver: 3,
        },
        peers: BTreeMap::from([
            (
                13,
                IdentityPeer {
                    store_id: 7,
                    peer_address: String::from("10.1.2.3:2381"),
                },
            ),
            (
                17,
                IdentityPeer {
                    store_id: 8,
                    peer_address: String::from("10.1.2.4:2381"),
                },
            ),
        ]),
    }
}

#[test]
fn test_identity_allocated_bound_format() {
    let identities = [
        StoreIdentity::Allocated(allocated_identity()),
        StoreIdentity::Bound(bound_identity()),
    ];

    for identity in identities {
        let encoded = encode_identity(&identity).expect("identity encoding must succeed");
        assert_eq!(&encoded[..8], b"KMIDENT1");
        assert_eq!(&encoded[8..12], &1u32.to_le_bytes());
        assert_eq!(
            decode_identity(&encoded).expect("identity decoding must succeed"),
            identity
        );
    }
}

#[test]
fn test_identity_version_and_trailing_bytes() {
    let encoded = encode_identity(&StoreIdentity::Allocated(allocated_identity()))
        .expect("identity encoding must succeed");

    let mut invalid_magic = encoded.clone();
    invalid_magic[0] ^= 1;
    assert!(matches!(
        decode_identity(&invalid_magic),
        Err(IdentityError::Format { .. })
    ));

    let mut unknown_version = encoded.clone();
    unknown_version[8..12].copy_from_slice(&2u32.to_le_bytes());
    assert!(matches!(
        decode_identity(&unknown_version),
        Err(IdentityError::UnsupportedVersion { version: 2 })
    ));

    let truncated_payload = encoded[..12].to_vec();
    assert!(matches!(
        decode_identity(&truncated_payload),
        Err(IdentityError::Decode(_))
    ));

    let mut trailing_bytes = encoded;
    trailing_bytes.push(0);
    assert!(matches!(
        decode_identity(&trailing_bytes),
        Err(IdentityError::Format { .. })
    ));

    assert!(matches!(
        decode_identity(b"KMIDENT1"),
        Err(IdentityError::Format { .. })
    ));
}

#[test]
fn test_identity_persist_reopen() {
    let directory = TempDir::new("identity-persist");
    let data_dir = directory.path().join("store").join("data");
    assert_eq!(
        load_identity(&data_dir).expect("missing identity is valid"),
        None
    );
    assert!(!directory.path().exists());

    let identity = StoreIdentity::Bound(bound_identity());
    persist_identity(&data_dir, &identity).expect("identity persistence must succeed");
    assert_eq!(
        load_identity(&data_dir).expect("identity load must succeed"),
        Some(identity.clone())
    );

    let identity_path = data_dir.join("store-identity.bin");
    fs::write(&identity_path, b"damaged").expect("corrupt identity fixture must be written");
    assert!(matches!(
        load_identity(&data_dir),
        Err(IdentityError::Format { .. })
    ));
    let temp_path = data_dir.join("store-identity.bin.tmp");
    let other_path = data_dir.join("keep.bin");
    fs::write(
        &temp_path,
        encode_identity(&identity).expect("encoding must succeed"),
    )
    .expect("temporary identity fixture must be written");
    fs::write(&other_path, b"keep").expect("unrelated file fixture must be written");
    fs::remove_file(&identity_path).expect("formal identity must be removed");
    assert_eq!(
        load_identity(&data_dir).expect("temporary file is ignored"),
        None
    );
    assert!(temp_path.exists());

    persist_identity(&data_dir, &identity).expect("stale temporary identity must be replaced");
    assert_eq!(
        load_identity(&data_dir).expect("reopened identity must load"),
        Some(identity)
    );
    assert!(!temp_path.exists());
    assert_eq!(
        fs::read(&other_path).expect("unrelated file must remain"),
        b"keep"
    );
}

#[test]
fn test_identity_io_source() {
    let directory = TempDir::new("identity-io-source");
    let data_dir = directory.path().join("not-a-directory");
    fs::create_dir_all(directory.path()).expect("test directory must be created");
    fs::write(&data_dir, b"file").expect("blocking path fixture must be written");
    let expected_path = data_dir.join("store-identity.bin");

    let error = load_identity(&data_dir).expect_err("invalid directory path must fail");
    assert!(matches!(
        &error,
        IdentityError::Io { path, .. } if path == &expected_path
    ));
    let source = error.source().expect("original I/O error must be retained");
    let source = source
        .downcast_ref::<std::io::Error>()
        .expect("source must remain std::io::Error");
    assert_eq!(source.kind(), std::io::ErrorKind::NotADirectory);
}
