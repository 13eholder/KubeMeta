use openraft::{CommittedLeaderId, LogId, SnapshotMeta, StoredMembership};

use super::*;
use crate::node::test_support::unique_dir;

fn store_in(tag: &str) -> (SnapshotStore, std::path::PathBuf) {
    let root = unique_dir(tag);
    let store = SnapshotStore::new(7, root.clone()).unwrap();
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
    let file = store.create_temp().await.unwrap();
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
async fn test_current_snapshot_file_survives_drop_and_renames() {
    let (store, _) = store_in("snap");
    let mut file = store.create_temp().await.unwrap();
    let meta = SnapshotMeta {
        snapshot_id: store.snapshot_id(meta_at(9).last_log_id),
        ..meta_at(9)
    };
    let final_path = store.final_path(&meta.snapshot_id);
    file.rename_to(&final_path).unwrap();
    file.set_keep();
    assert!(final_path.exists());

    store.adopt_built(meta.clone(), final_path.clone());
    let (current_meta, current) = store.open_current().unwrap().unwrap();
    assert_eq!(current_meta, meta);
    assert_eq!(current.path(), &final_path);
    assert!(!current.path().to_string_lossy().contains("incoming-"));
    drop(current);
    assert!(final_path.exists());
}

#[tokio::test]
async fn test_snapshot_ids_are_unique_and_monotonic() {
    let (store, _) = store_in("snap");
    let log = LogId::new(CommittedLeaderId::new(3, 1), 7);
    let first = store.snapshot_id(Some(log));
    let second = store.snapshot_id(Some(log));
    assert_eq!(first, "3-7-1");
    assert_eq!(second, "3-7-2");
    assert_eq!(store.snapshot_id(None), "0-0-3");
}

#[test]
fn test_non_empty_region_dir_rejected() {
    let root = unique_dir("snap");
    let region = root.join("7");
    std::fs::create_dir_all(&region).unwrap();
    std::fs::write(region.join("stale.snap"), b"stale").unwrap();
    assert!(matches!(
        SnapshotStore::new(7, root),
        Err(SnapshotStoreError::NonEmptyDir { path }) if path == region
    ));
}

#[test]
fn test_existing_empty_region_dir_accepted() {
    let root = unique_dir("snap");
    let region = root.join("7");
    std::fs::create_dir_all(&region).unwrap();
    let store = SnapshotStore::new(7, root).unwrap();
    assert_eq!(store.region_id(), 7);
}

#[test]
fn test_adopt_built_rejects_stale_and_reports_stale_path() {
    let (store, _) = store_in("snap");
    let mut meta = meta_at(10);
    meta.snapshot_id = store.snapshot_id(meta.last_log_id);
    let path = store.final_path(&meta.snapshot_id);
    assert!(matches!(
        store.adopt_built(meta.clone(), path.clone()),
        BuiltAdoption::Current { stale: None }
    ));

    let mut older = meta_at(5);
    older.snapshot_id = store.snapshot_id(older.last_log_id);
    let older_path = store.final_path(&older.snapshot_id);
    assert!(matches!(
        store.adopt_built(older, older_path),
        BuiltAdoption::Obsolete
    ));
    let (current, _) = store.current().unwrap();
    assert_eq!(current, meta);

    let mut newer = meta_at(20);
    newer.snapshot_id = store.snapshot_id(newer.last_log_id);
    let newer_path = store.final_path(&newer.snapshot_id);
    assert!(matches!(
        store.adopt_built(newer.clone(), newer_path),
        BuiltAdoption::Current { stale: Some(stale) } if stale == path
    ));
    let (current, _) = store.current().unwrap();
    assert_eq!(current, newer);
}

#[test]
fn test_adopt_installed_replaces_current() {
    let (store, _) = store_in("snap");
    let mut first = meta_at(10);
    first.snapshot_id = store.snapshot_id(first.last_log_id);
    let first_path = store.final_path(&first.snapshot_id);
    assert!(
        store
            .adopt_installed(first.clone(), first_path.clone())
            .is_none()
    );

    let mut second = meta_at(4);
    second.snapshot_id = store.snapshot_id(second.last_log_id);
    let second_path = store.final_path(&second.snapshot_id);
    let stale = store.adopt_installed(second.clone(), second_path);
    assert_eq!(stale, Some(first_path));
    let (current, _) = store.current().unwrap();
    assert_eq!(current, second);
}
