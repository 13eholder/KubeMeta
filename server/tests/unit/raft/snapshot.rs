use openraft::{CommittedLeaderId, LogId, SnapshotMeta, StoredMembership};

use super::*;
use crate::mvcc::{MvccStateMachine, MvccView};
use crate::node::test_support::unique_dir;

async fn store_in(tag: &str) -> (SnapshotStore, std::path::PathBuf) {
    let root = unique_dir(tag);
    let store = SnapshotManager::new(root.clone())
        .create_store(7)
        .await
        .unwrap();
    (store, root)
}

fn meta_at(index: u64) -> SnapshotMeta<NodeId, Node> {
    SnapshotMeta {
        last_log_id: Some(LogId::new(CommittedLeaderId::new(3, 1), index)),
        last_membership: StoredMembership::default(),
        snapshot_id: String::new(),
    }
}

fn empty_view() -> MvccView {
    MvccStateMachine::new().view()
}

async fn build_empty(
    store: &SnapshotStore,
    meta: SnapshotMeta<NodeId, Node>,
) -> (SnapshotFile, PublishOutcome) {
    store
        .build(
            SnapshotDataMeta {
                snapshot_meta: meta,
                region_id: 7,
                watermark: 0,
            },
            empty_view(),
        )
        .await
        .unwrap()
}

fn write_payload(file: fs_err::File, payload: SnapshotData) -> fs_err::File {
    let count = payload.records.len() as u64;
    encode_payload(file, payload.meta, count, payload.records).unwrap()
}

#[tokio::test]
async fn test_receiving_temp_file_removed_on_drop() {
    let (store, root) = store_in("snap").await;
    let file = store.begin_receive().await.unwrap();
    let path = file.path().to_path_buf();
    assert!(path.exists());
    assert!(path.starts_with(root.join("7")));
    assert!(
        file.path()
            .file_name()
            .unwrap()
            .to_str()
            .unwrap()
            .starts_with("incoming-")
    );
    drop(file);
    assert!(!path.exists());
}

#[tokio::test]
async fn test_snapshot_file_recovers_after_reopen() {
    let (store, root) = store_in("snap").await;
    let mut meta = meta_at(9);
    meta.snapshot_id = store.snapshot_id(meta.last_log_id);
    let path = store.snap_file_path(&meta.snapshot_id);
    let (mut file, outcome) = build_empty(&store, meta.clone()).await;
    assert!(matches!(outcome, PublishOutcome::Published));
    file.set_keep();
    let incoming = root.join("7/incoming-99.snap");
    std::fs::write(&incoming, b"partial").unwrap();
    drop(file);
    drop(store);

    let recovered = SnapshotManager::new(root).create_store(7).await.unwrap();
    let (recovered_meta, current) = recovered.open_current().await.unwrap().unwrap();
    assert_eq!(recovered_meta, meta);
    assert_eq!(current.path(), path);
    assert!(!incoming.exists());
}

#[tokio::test]
async fn test_snapshot_store_rejects_corrupt_file() {
    let root = unique_dir("snap");
    let region = root.join("7");
    std::fs::create_dir_all(&region).unwrap();
    let path = region.join("3-9-1.snap");
    std::fs::write(&path, b"corrupt").unwrap();
    let manager = SnapshotManager::new(root);
    assert!(matches!(
        manager.create_store(7).await,
        Err(SnapshotStoreError::InvalidSnapshot { path: found, .. }) if found == path
    ));
}

#[tokio::test]
async fn test_create_dir_error_context() {
    let root = unique_dir("snap-error");
    std::fs::write(&root, b"not a directory").unwrap();
    let region_dir = root.join("7");
    let io_error = std::fs::create_dir_all(&region_dir).unwrap_err();
    let snap_error = match SnapshotManager::new(root).create_store(7).await {
        Ok(_) => panic!("expected snapshot directory creation to fail"),
        Err(error) => error,
    };
    let SnapshotStoreError::Io(source) = &snap_error else {
        panic!("expected snapshot I/O error, got {snap_error:?}");
    };
    assert_eq!(source.kind(), io_error.kind());
    assert!(
        source
            .to_string()
            .contains(&region_dir.display().to_string())
    );
}

#[tokio::test]
async fn test_snapshot_id_format() {
    let (store, _) = store_in("snap").await;
    let log = LogId::new(CommittedLeaderId::new(3, 1), 7);
    let first = store.snapshot_id(Some(log));
    let second = store.snapshot_id(Some(log));
    assert_eq!(first, "3-7-1");
    assert_eq!(second, "3-7-2");
    assert_eq!(store.snapshot_id(None), "0-0-3");
}

#[tokio::test]
async fn test_snapshot_id_after_restart_does_not_reuse_current() {
    let (store, root) = store_in("snap").await;
    let mut meta = meta_at(9);
    meta.snapshot_id = store.snapshot_id(meta.last_log_id);
    let (mut file, _) = build_empty(&store, meta.clone()).await;
    file.set_keep();
    drop(file);
    drop(store);

    let recovered = SnapshotManager::new(root).create_store(7).await.unwrap();
    assert_eq!(recovered.snapshot_id(meta.last_log_id), "3-9-2");
}

#[tokio::test]
async fn test_publish_rejects_stale() {
    let (store, _) = store_in("snap").await;
    let mut meta = meta_at(10);
    meta.snapshot_id = store.snapshot_id(meta.last_log_id);
    let path = store.snap_file_path(&meta.snapshot_id);
    let (mut file, outcome) = build_empty(&store, meta.clone()).await;
    assert!(matches!(outcome, PublishOutcome::Published));
    file.set_keep();
    drop(file);

    let mut older = meta_at(5);
    older.snapshot_id = store.snapshot_id(older.last_log_id);
    let (_, outcome) = build_empty(&store, older).await;
    assert!(matches!(outcome, PublishOutcome::Obsolete));
    let (current, _) = store.current().unwrap();
    assert_eq!(current, meta);

    assert!(path.exists());
    let mut newer = meta_at(20);
    newer.snapshot_id = store.snapshot_id(newer.last_log_id);
    let (_, outcome) = build_empty(&store, newer.clone()).await;
    assert!(matches!(outcome, PublishOutcome::Published));
    assert!(!path.exists());

    let (current, _) = store.current().unwrap();
    assert_eq!(current, newer);
}

#[tokio::test]
async fn test_published_build_drop_keeps_current() {
    let (store, _) = store_in("snap").await;
    let mut meta = meta_at(10);
    meta.snapshot_id = store.snapshot_id(meta.last_log_id);
    let path = store.snap_file_path(&meta.snapshot_id);
    let (file, outcome) = build_empty(&store, meta.clone()).await;
    assert!(matches!(outcome, PublishOutcome::Published));
    drop(file);
    assert!(path.exists());
    let (current, _) = store.open_current().await.unwrap().unwrap();
    assert_eq!(current, meta);
}

#[tokio::test]
async fn test_obsolete_duplicate_snapshot_keeps_current() {
    let (store, _) = store_in("snap").await;
    let mut meta = meta_at(10);
    meta.snapshot_id = store.snapshot_id(meta.last_log_id);
    let path = store.snap_file_path(&meta.snapshot_id);
    let (mut file, _) = build_empty(&store, meta.clone()).await;
    file.set_keep();
    drop(file);

    let (file, outcome) = build_empty(&store, meta.clone()).await;
    assert!(matches!(outcome, PublishOutcome::Obsolete));
    drop(file);
    assert!(path.exists());
    let (current, _) = store.open_current().await.unwrap().unwrap();
    assert_eq!(current, meta);
}

#[tokio::test]
async fn test_snapshot_payload_checksum_roundtrip() {
    let (store, _) = store_in("snap").await;
    let mut meta = meta_at(7);
    meta.snapshot_id = store.snapshot_id(meta.last_log_id);
    let payload = SnapshotData {
        meta: SnapshotDataMeta {
            snapshot_meta: meta.clone(),
            region_id: 7,
            watermark: 9,
        },
        records: Vec::new(),
    };
    let file = store.create_temp_file().unwrap();
    let file = write_payload(file, payload);
    let path = file.path().to_path_buf();
    drop(file);

    let file = fs_err::File::open(&path).unwrap();
    let (decoded, file) = decode_payload(file).unwrap();
    assert_eq!(decoded.meta.snapshot_meta, meta);
    assert_eq!(decoded.meta.region_id, 7);
    assert_eq!(decoded.meta.watermark, 9);
    assert!(decoded.records.is_empty());
    drop(file);
}

#[tokio::test]
async fn test_read_meta_header_only() {
    let (store, _) = store_in("snap").await;
    let mut meta = meta_at(7);
    meta.snapshot_id = store.snapshot_id(meta.last_log_id);
    let payload = SnapshotData {
        meta: SnapshotDataMeta {
            snapshot_meta: meta.clone(),
            region_id: 7,
            watermark: 9,
        },
        records: Vec::new(),
    };
    let file = store.create_temp_file().unwrap();
    let file = write_payload(file, payload);
    let path = file.path().to_path_buf();
    drop(file);

    let mut bytes = std::fs::read(&path).unwrap();
    bytes.pop();
    std::fs::write(&path, bytes).unwrap();

    let file = fs_err::File::open(&path).unwrap();
    let header = super::format::read_meta(file).unwrap();
    assert_eq!(header.snapshot_meta, meta);
    assert_eq!(header.region_id, 7);
    assert_eq!(header.watermark, 9);

    let file = fs_err::File::open(&path).unwrap();
    assert!(decode_payload(file).is_err());
}

#[tokio::test]
async fn test_snapshot_payload_rejects_bad_checksum() {
    let (store, _) = store_in("snap").await;
    let mut meta = meta_at(7);
    meta.snapshot_id = store.snapshot_id(meta.last_log_id);
    let payload = SnapshotData {
        meta: SnapshotDataMeta {
            snapshot_meta: meta.clone(),
            region_id: 7,
            watermark: 9,
        },
        records: Vec::new(),
    };
    let file = store.create_temp_file().unwrap();
    let file = write_payload(file, payload);
    let path = file.path().to_path_buf();
    drop(file);

    let mut bytes = std::fs::read(&path).unwrap();
    let last = bytes.len() - 1;
    bytes[last] ^= 0xff;
    std::fs::write(&path, bytes).unwrap();

    let file = fs_err::File::open(&path).unwrap();
    let error = match decode_payload(file) {
        Ok(_) => panic!("corrupt checksum accepted"),
        Err(error) => error,
    };
    assert_eq!(error.kind(), std::io::ErrorKind::InvalidData);
    assert!(error.to_string().contains("checksum mismatch"));
}

#[tokio::test]
async fn test_restart_keeps_only_newest_snapshot() {
    let (store, root) = store_in("snap").await;
    let region = root.join("7");

    let mut older = meta_at(10);
    older.snapshot_id = store.snapshot_id(older.last_log_id);
    let (mut file, _) = build_empty(&store, older.clone()).await;
    file.set_keep();
    drop(file);

    let mut newer = meta_at(20);
    newer.snapshot_id = store.snapshot_id(newer.last_log_id);
    let (mut file, _) = build_empty(&store, newer.clone()).await;
    file.set_keep();
    drop(file);
    drop(store);

    let recovered = SnapshotManager::new(root).create_store(7).await.unwrap();
    let (current, current_file) = recovered.open_current().await.unwrap().unwrap();
    assert_eq!(current, newer);
    assert_eq!(
        current_file.path(),
        region.join(format!("{}.snap", newer.snapshot_id))
    );
    drop(current_file);

    let mut names: Vec<String> = std::fs::read_dir(&region)
        .unwrap()
        .map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned())
        .collect();
    names.sort();
    assert_eq!(names, vec![format!("{}.snap", newer.snapshot_id)]);
}

#[tokio::test]
async fn test_inventory_requires_identity_and_hands_off_once() {
    let (store, root) = store_in("snapshot-inventory").await;
    let mut meta = meta_at(9);
    meta.snapshot_id = store.snapshot_id(meta.last_log_id);
    let (mut file, _) = build_empty(&store, meta).await;
    file.set_keep();
    drop(file);
    drop(store);
    let missing = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        SnapshotManager::open(root.clone(), None)
    }));
    assert!(missing.is_err());

    let mut described = crate::context::StoreMeta::new(71, 5);
    described.add_region(crate::command::Region {
        region_id: 7,
        range: crate::command::Interval {
            start_key: bytes::Bytes::from_static(b"/registry/"),
            end_key: bytes::Bytes::from_static(b"/registry0"),
        },
        epoch: crate::command::RegionEpoch::default(),
        peers: vec![crate::command::Peer {
            peer_id: 11,
            store_id: 5,
        }],
    });
    let manager = SnapshotManager::open(root, Some(described.regions())).unwrap();
    let recovered = manager.create_store(7).await.unwrap();
    let (meta, _) = recovered.open_current().await.unwrap().unwrap();
    assert_eq!(meta.last_log_id, meta_at(9).last_log_id);
    let duplicate = tokio::spawn(async move { manager.create_store(7).await });
    match duplicate.await {
        Err(error) => assert!(error.is_panic()),
        Ok(_) => panic!("snapshot inventory was handed to two owners"),
    }
}
