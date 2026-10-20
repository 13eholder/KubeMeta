use openraft::{CommittedLeaderId, LogId, SnapshotMeta, StoredMembership};

use super::*;
use crate::node::test_support::unique_dir;

fn store_in(tag: &str) -> (SnapshotStore, std::path::PathBuf) {
    let root = unique_dir(tag);
    let store = SnapshotManager::new(root.clone()).create_store(7).unwrap();
    (store, root)
}

fn meta_at(index: u64) -> SnapshotMeta<NodeId, Node> {
    SnapshotMeta {
        last_log_id: Some(LogId::new(CommittedLeaderId::new(3, 1), index)),
        last_membership: StoredMembership::default(),
        snapshot_id: String::new(),
    }
}

#[tokio::test]
async fn test_receiving_temp_file_removed_on_drop() {
    let (store, root) = store_in("snap");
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
    let (store, root) = store_in("snap");
    let mut meta = meta_at(9);
    meta.snapshot_id = store.snapshot_id(meta.last_log_id);
    let path = store.snap_file_path(&meta.snapshot_id);
    let payload = SnapshotData {
        meta: SnapshotDataMeta {
            snapshot_meta: meta.clone(),
            region_id: 7,
            watermark: 42,
        },
        records: Vec::new(),
    };
    let mut file = store.build(payload).await.unwrap();
    assert!(matches!(
        store.publish(meta.clone()),
        PublishOutcome::Published
    ));
    file.set_keep();
    let incoming = root.join("7/incoming-99.snap");
    std::fs::write(&incoming, b"partial").unwrap();
    drop(file);
    drop(store);

    let recovered = SnapshotManager::new(root).create_store(7).unwrap();
    let (recovered_meta, current) = recovered.open_current().unwrap().unwrap();
    assert_eq!(recovered_meta, meta);
    assert_eq!(current.path(), path);
    assert!(!incoming.exists());
}

#[test]
fn test_manager_get_after_create() {
    let root = unique_dir("snap");
    let manager = SnapshotManager::new(root);
    assert!(manager.get(7).is_none());
    assert!(manager.create_store(7).is_ok());
    assert!(manager.get(7).is_some());
}

#[test]
#[should_panic(expected = "snapshot store for region 7 already exists")]
fn test_manager_duplicate_create_panics() {
    let root = unique_dir("snap");
    let manager = SnapshotManager::new(root);
    manager.create_store(7).unwrap();
    manager.create_store(7).unwrap();
}

#[test]
fn test_snapshot_store_rejects_corrupt_file() {
    let root = unique_dir("snap");
    let region = root.join("7");
    std::fs::create_dir_all(&region).unwrap();
    let path = region.join("3-9-1.snap");
    std::fs::write(&path, b"corrupt").unwrap();
    let manager = SnapshotManager::new(root);
    assert!(matches!(
        manager.create_store(7),
        Err(SnapshotStoreError::InvalidSnapshot { path: found, .. }) if found == path
    ));
}

#[test]
fn test_create_dir_error_context() {
    let root = unique_dir("snap-error");
    std::fs::write(&root, b"not a directory").unwrap();
    let region_dir = root.join("7");
    let io_error = std::fs::create_dir_all(&region_dir).unwrap_err();
    let snap_error = match SnapshotManager::new(root).create_store(7) {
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
    let (store, _) = store_in("snap");
    let log = LogId::new(CommittedLeaderId::new(3, 1), 7);
    let first = store.snapshot_id(Some(log));
    let second = store.snapshot_id(Some(log));
    assert_eq!(first, "3-7-1");
    assert_eq!(second, "3-7-2");
    assert_eq!(store.snapshot_id(None), "0-0-3");
}

#[test]
fn test_publish_rejects_stale() {
    let (store, _) = store_in("snap");
    let mut meta = meta_at(10);
    meta.snapshot_id = store.snapshot_id(meta.last_log_id);
    let path = store.snap_file_path(&meta.snapshot_id);
    assert!(matches!(
        store.publish(meta.clone()),
        PublishOutcome::Published
    ));
    std::fs::write(&path, b"old").unwrap();

    let mut older = meta_at(5);
    older.snapshot_id = store.snapshot_id(older.last_log_id);
    assert!(matches!(store.publish(older), PublishOutcome::Obsolete));
    let (current, _) = store.current().unwrap();
    assert_eq!(current, meta);

    assert!(path.exists());
    let mut newer = meta_at(20);
    newer.snapshot_id = store.snapshot_id(newer.last_log_id);
    assert!(matches!(
        store.publish(newer.clone()),
        PublishOutcome::Published
    ));
    assert!(!path.exists());
    let (current, _) = store.current().unwrap();
    assert_eq!(current, newer);
}

#[test]
fn test_snapshot_payload_checksum_roundtrip() {
    let (store, _) = store_in("snap");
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
    let file = encode_payload(file, payload).unwrap();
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

#[test]
fn test_read_meta_header_only() {
    let (store, _) = store_in("snap");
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
    let file = encode_payload(file, payload).unwrap();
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

#[test]
fn test_snapshot_payload_rejects_bad_checksum() {
    let (store, _) = store_in("snap");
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
    let file = encode_payload(file, payload).unwrap();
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
    let (store, root) = store_in("snap");
    let region = root.join("7");

    let mut older = meta_at(10);
    older.snapshot_id = store.snapshot_id(older.last_log_id);
    let mut file = store
        .build(SnapshotData {
            meta: SnapshotDataMeta {
                snapshot_meta: older.clone(),
                region_id: 7,
                watermark: 10,
            },
            records: Vec::new(),
        })
        .await
        .unwrap();
    assert!(matches!(store.publish(older), PublishOutcome::Published));
    file.set_keep();
    drop(file);

    let mut newer = meta_at(20);
    newer.snapshot_id = store.snapshot_id(newer.last_log_id);
    let mut file = store
        .build(SnapshotData {
            meta: SnapshotDataMeta {
                snapshot_meta: newer.clone(),
                region_id: 7,
                watermark: 20,
            },
            records: Vec::new(),
        })
        .await
        .unwrap();
    file.set_keep();
    drop(file);
    drop(store);

    let recovered = SnapshotManager::new(root).create_store(7).unwrap();
    let (current, current_file) = recovered.open_current().unwrap().unwrap();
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
