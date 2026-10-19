use std::sync::atomic::{AtomicU32, Ordering};

use super::*;

static DIR_COUNTER: AtomicU32 = AtomicU32::new(0);

struct TempDir {
    path: PathBuf,
}

impl TempDir {
    fn new(tag: &str) -> Self {
        let id = DIR_COUNTER.fetch_add(1, Ordering::SeqCst);
        let path = std::env::temp_dir().join(format!(
            "kubemeta-scheduler-meta-store-{}-{id}-{tag}",
            std::process::id()
        ));
        Self { path }
    }

    fn path(&self) -> &Path {
        &self.path
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.path);
    }
}

fn cluster_id(value: u64) -> ClusterId {
    ClusterId::try_from(value).unwrap()
}

fn store_fixture(store_id: u64) -> PersistedStoreV1 {
    PersistedStoreV1 {
        store_id,
        client_address: format!("10.0.0.{store_id}:2379"),
        peer_address: format!("10.0.0.{store_id}:2380"),
    }
}

fn bootstrap_fixture(store_id: u64, region_id: u64, peers: &[(u64, u64)]) -> PersistedBootstrapV2 {
    PersistedBootstrapV2 {
        store_id,
        region_id,
        start_key: b"/registry/".to_vec(),
        end_key: b"/registry0".to_vec(),
        version: 1,
        conf_ver: 1,
        peers: peers
            .iter()
            .map(|&(peer_id, peer_store)| PersistedPeerV1 {
                peer_id,
                store_id: peer_store,
            })
            .collect(),
    }
}

fn bootstrap_v1_fixture(store_id: u64, region_id: u64, peer_id: u64) -> PersistedBootstrapV1 {
    PersistedBootstrapV1 {
        store_id,
        region_id,
        start_key: b"/registry/".to_vec(),
        end_key: b"/registry0".to_vec(),
        version: 1,
        conf_ver: 1,
        peer_id,
    }
}

fn versioned(version: u8, record: &impl Serialize) -> Vec<u8> {
    let mut value = vec![version];
    value.extend_from_slice(
        &bincode::serde::encode_to_vec(record, bincode::config::standard()).unwrap(),
    );
    value
}

fn cluster_entry(value: u64) -> (Vec<u8>, Vec<u8>) {
    (vec![CLUSTER_KEY], value.to_be_bytes().to_vec())
}

fn allocator_value(issued_end: u64, reserved_end: u64) -> Vec<u8> {
    let mut value = issued_end.to_be_bytes().to_vec();
    value.extend_from_slice(&reserved_end.to_be_bytes());
    value
}

fn allocator_entry(issued_end: u64, reserved_end: u64) -> (Vec<u8>, Vec<u8>) {
    (
        vec![ALLOCATOR_KEY],
        allocator_value(issued_end, reserved_end),
    )
}

fn tso_entry(reserved_end: i64) -> (Vec<u8>, Vec<u8>) {
    (
        vec![TSO_KEY],
        versioned(RECORD_VERSION, &TsoRecord { reserved_end }),
    )
}

fn store_raw_key(store_id: u64) -> Vec<u8> {
    let mut key = vec![STORE_KEY_PREFIX];
    key.extend_from_slice(&store_id.to_be_bytes());
    key
}

fn store_entry(record: &PersistedStoreV1) -> (Vec<u8>, Vec<u8>) {
    (
        store_raw_key(record.store_id),
        versioned(RECORD_VERSION, record),
    )
}

fn bootstrap_entry(record: &PersistedBootstrapV2) -> (Vec<u8>, Vec<u8>) {
    (vec![BOOTSTRAP_V2_KEY], versioned(RECORD_VERSION, record))
}

fn bootstrap_legacy_entry(record: &PersistedBootstrapV1) -> (Vec<u8>, Vec<u8>) {
    (
        vec![BOOTSTRAP_LEGACY_KEY],
        versioned(RECORD_VERSION, record),
    )
}

fn raw_write(path: &Path, entries: &[(Vec<u8>, Vec<u8>)]) {
    let db = Db::open(path, &[META_CF]).unwrap();
    let column_family = db.column_family(META_CF);
    let mut batch = WriteBatch::default();
    if entries
        .iter()
        .any(|(key, _)| key.as_slice() == &[CLUSTER_KEY][..])
        && !entries
            .iter()
            .any(|(key, _)| key.as_slice() == &[TSO_KEY][..])
    {
        let (key, value) = tso_entry(1);
        batch.put_cf(column_family, key.as_slice(), value.as_slice());
    }
    for (key, value) in entries {
        batch.put_cf(column_family, key.as_slice(), value.as_slice());
    }
    db.write_sync(batch).unwrap();
}

fn raw_delete(path: &Path, keys: &[Vec<u8>]) {
    let db = Db::open(path, &[META_CF]).unwrap();
    let column_family = db.column_family(META_CF);
    let mut batch = WriteBatch::default();
    for key in keys {
        batch.delete_cf(column_family, key.as_slice());
    }
    db.write_sync(batch).unwrap();
}

fn raw_get(path: &Path, key: &[u8]) -> Option<Vec<u8>> {
    let db = Db::open(path, &[META_CF]).unwrap();
    let value = db.get_pinned_cf(db.column_family(META_CF), key).unwrap();
    value.map(|slice| slice.as_ref().to_vec())
}

fn raw_keys(path: &Path, column_family: &'static str) -> Vec<Vec<u8>> {
    let db = Db::open(path, &[META_CF]).unwrap();
    db.iterator_cf(
        db.column_family(column_family),
        ReadOptions::default(),
        IteratorMode::Start,
    )
    .map(|item| item.unwrap().0.to_vec())
    .collect()
}

async fn open_error(path: &Path, cluster: ClusterId) -> StartupError {
    match MetaStore::open(path.to_path_buf(), cluster).await {
        Err(error) => error,
        Ok(_) => panic!("expected startup rejection"),
    }
}

fn corrupt_detail(error: StartupError) -> String {
    match error {
        StartupError::CorruptState(corrupt) => corrupt.to_string(),
        other => panic!("expected corrupt state, got {other:?}"),
    }
}

#[tokio::test]
async fn test_first_open_initializes_cluster_allocator_and_tso() {
    let dir = TempDir::new("first-open");
    let cluster = cluster_id(7);
    let (store, loaded) = MetaStore::open(dir.path().to_path_buf(), cluster)
        .await
        .unwrap();
    assert_eq!(loaded.cluster_id, cluster);
    assert_eq!(
        loaded.allocator,
        AllocatorRecord {
            issued_end: 1,
            reserved_end: 1
        }
    );
    assert_eq!(loaded.tso, TsoRecord { reserved_end: 1 });
    assert!(loaded.stores.is_empty());
    assert!(loaded.bootstrap.is_none());
    drop(store);

    assert_eq!(
        raw_get(dir.path(), &[CLUSTER_KEY]),
        Some(7u64.to_be_bytes().to_vec())
    );
    assert_eq!(
        raw_get(dir.path(), &[ALLOCATOR_KEY]),
        Some(allocator_value(1, 1))
    );
    assert_eq!(
        raw_get(dir.path(), &[TSO_KEY]),
        Some(versioned(RECORD_VERSION, &TsoRecord { reserved_end: 1 },))
    );
    assert_eq!(
        raw_keys(dir.path(), META_CF),
        vec![vec![CLUSTER_KEY], vec![ALLOCATOR_KEY], vec![TSO_KEY]]
    );
}

#[tokio::test]
async fn test_reopen_same_cluster_restores_allocator() {
    let dir = TempDir::new("reopen-same-cluster");
    let cluster = cluster_id(7);
    let (store, _) = MetaStore::open(dir.path().to_path_buf(), cluster)
        .await
        .unwrap();
    store
        .commit_allocator(AllocatorRecord {
            issued_end: 5,
            reserved_end: 9,
        })
        .await
        .unwrap();
    store
        .commit_tso(TsoRecord { reserved_end: 9 })
        .await
        .unwrap();
    drop(store);

    let (_reopened, loaded) = MetaStore::open(dir.path().to_path_buf(), cluster)
        .await
        .unwrap();
    assert_eq!(loaded.cluster_id, cluster);
    assert_eq!(
        loaded.allocator,
        AllocatorRecord {
            issued_end: 5,
            reserved_end: 9
        }
    );
    assert_eq!(loaded.tso, TsoRecord { reserved_end: 9 });
}

#[tokio::test]
async fn test_reopen_cluster_mismatch() {
    let dir = TempDir::new("cluster-mismatch");
    let (store, _) = MetaStore::open(dir.path().to_path_buf(), cluster_id(7))
        .await
        .unwrap();
    drop(store);

    let detail = corrupt_detail(open_error(dir.path(), cluster_id(8)).await);
    assert!(detail.contains("cluster"));
}

#[tokio::test]
async fn test_first_open_rejects_records_without_cluster() {
    let allocator_only = TempDir::new("allocator-without-cluster");
    raw_write(allocator_only.path(), &[allocator_entry(1, 1)]);
    let detail = corrupt_detail(open_error(allocator_only.path(), cluster_id(7)).await);
    assert!(detail.contains("cluster"));

    let store_only = TempDir::new("store-without-cluster");
    raw_write(store_only.path(), &[store_entry(&store_fixture(2))]);
    let detail = corrupt_detail(open_error(store_only.path(), cluster_id(7)).await);
    assert!(detail.contains("cluster"));
    let tso_only = TempDir::new("tso-without-cluster");
    raw_write(tso_only.path(), &[tso_entry(1)]);
    let detail = corrupt_detail(open_error(tso_only.path(), cluster_id(7)).await);
    assert!(detail.contains("cluster"));
}

#[tokio::test]
async fn test_load_missing_allocator_record() {
    let dir = TempDir::new("missing-allocator");
    let cluster = cluster_id(7);
    let (store, _) = MetaStore::open(dir.path().to_path_buf(), cluster)
        .await
        .unwrap();
    drop(store);

    raw_delete(dir.path(), &[vec![ALLOCATOR_KEY]]);
    let detail = corrupt_detail(open_error(dir.path(), cluster).await);
    assert!(detail.contains("allocator"));
}
#[tokio::test]
async fn test_load_missing_tso_record() {
    let dir = TempDir::new("missing-tso");
    let cluster = cluster_id(7);
    let (store, _) = MetaStore::open(dir.path().to_path_buf(), cluster)
        .await
        .unwrap();
    drop(store);

    raw_delete(dir.path(), &[vec![TSO_KEY]]);
    let detail = corrupt_detail(open_error(dir.path(), cluster).await);
    assert!(detail.contains("TSO record is missing"));
}

#[tokio::test]
async fn test_load_cluster_record_invalid() {
    let zero = TempDir::new("cluster-zero");
    raw_write(zero.path(), &[cluster_entry(0), allocator_entry(1, 1)]);
    let detail = corrupt_detail(open_error(zero.path(), cluster_id(7)).await);
    assert!(detail.contains("cluster record is zero"));

    let short = TempDir::new("cluster-short");
    raw_write(
        short.path(),
        &[(vec![CLUSTER_KEY], vec![0, 0, 0, 0, 0, 0, 7])],
    );
    let detail = corrupt_detail(open_error(short.path(), cluster_id(7)).await);
    assert!(detail.contains("8 byte"));
}

#[tokio::test]
async fn test_load_allocator_record_invalid() {
    let short = TempDir::new("allocator-short");
    raw_write(
        short.path(),
        &[
            cluster_entry(7),
            (
                vec![ALLOCATOR_KEY],
                vec![0, 0, 0, 0, 0, 0, 0, 1, 0, 0, 0, 0, 0, 0, 1],
            ),
        ],
    );
    let detail = corrupt_detail(open_error(short.path(), cluster_id(7)).await);
    assert!(detail.contains("allocator"));

    let zero_issued = TempDir::new("allocator-zero-issued");
    raw_write(
        zero_issued.path(),
        &[cluster_entry(7), allocator_entry(0, 0)],
    );
    let detail = corrupt_detail(open_error(zero_issued.path(), cluster_id(7)).await);
    assert!(detail.contains("issued_end"));

    let reserved_before_issued = TempDir::new("allocator-reserved-before-issued");
    raw_write(
        reserved_before_issued.path(),
        &[cluster_entry(7), allocator_entry(4, 3)],
    );
    let detail = corrupt_detail(open_error(reserved_before_issued.path(), cluster_id(7)).await);
    assert!(detail.contains("issued_end"));
}

#[tokio::test]
async fn test_load_record_version() {
    let dir = TempDir::new("record-version");
    let record = store_fixture(2);
    raw_write(
        dir.path(),
        &[
            cluster_entry(7),
            allocator_entry(3, 3),
            (store_raw_key(2), versioned(2, &record)),
        ],
    );
    let detail = corrupt_detail(open_error(dir.path(), cluster_id(7)).await);
    assert!(detail.contains("version"));
}

#[tokio::test]
async fn test_load_record_trailing_bytes() {
    let dir = TempDir::new("record-trailing");
    let mut value = versioned(RECORD_VERSION, &store_fixture(2));
    value.push(0x00);
    raw_write(
        dir.path(),
        &[
            cluster_entry(7),
            allocator_entry(3, 3),
            (store_raw_key(2), value),
        ],
    );
    let error = open_error(dir.path(), cluster_id(7)).await;
    assert!(
        matches!(error, StartupError::Storage(MetaStoreError::TrailingBytes)),
        "{error:?}"
    );
}

#[tokio::test]
async fn test_load_tso_record_invalid() {
    let invalid_version = TempDir::new("tso-invalid-version");
    raw_write(
        invalid_version.path(),
        &[
            cluster_entry(7),
            allocator_entry(1, 1),
            (vec![TSO_KEY], versioned(2, &TsoRecord { reserved_end: 1 })),
        ],
    );
    let detail = corrupt_detail(open_error(invalid_version.path(), cluster_id(7)).await);
    assert!(detail.contains("version"));

    let negative = TempDir::new("tso-negative");
    raw_write(
        negative.path(),
        &[cluster_entry(7), allocator_entry(1, 1), tso_entry(-1)],
    );
    let detail = corrupt_detail(open_error(negative.path(), cluster_id(7)).await);
    assert!(detail.contains("reserved_end"));
    let zero = TempDir::new("tso-zero");
    raw_write(
        zero.path(),
        &[cluster_entry(7), allocator_entry(1, 1), tso_entry(0)],
    );
    let detail = corrupt_detail(open_error(zero.path(), cluster_id(7)).await);
    assert!(detail.contains("reserved_end"));

    let trailing = TempDir::new("tso-trailing");
    let mut value = versioned(RECORD_VERSION, &TsoRecord { reserved_end: 1 });
    value.push(0x00);
    raw_write(
        trailing.path(),
        &[
            cluster_entry(7),
            allocator_entry(1, 1),
            (vec![TSO_KEY], value),
        ],
    );
    let error = open_error(trailing.path(), cluster_id(7)).await;
    assert!(matches!(
        error,
        StartupError::Storage(MetaStoreError::TrailingBytes)
    ));
}

#[tokio::test]
async fn test_load_record_undecodable() {
    let dir = TempDir::new("record-undecodable");
    raw_write(
        dir.path(),
        &[
            cluster_entry(7),
            allocator_entry(3, 3),
            (store_raw_key(2), vec![RECORD_VERSION, 0x02]),
        ],
    );
    let error = open_error(dir.path(), cluster_id(7)).await;
    assert!(
        matches!(error, StartupError::Storage(MetaStoreError::Decode(_))),
        "{error:?}"
    );
}

#[tokio::test]
async fn test_load_store_record_key_mismatch() {
    let dir = TempDir::new("store-key-mismatch");
    raw_write(
        dir.path(),
        &[
            cluster_entry(7),
            allocator_entry(5, 5),
            (
                store_raw_key(2),
                versioned(RECORD_VERSION, &store_fixture(3)),
            ),
        ],
    );
    let detail = corrupt_detail(open_error(dir.path(), cluster_id(7)).await);
    assert!(detail.contains("key"));
}

#[tokio::test]
async fn test_load_store_id_zero() {
    let dir = TempDir::new("store-id-zero");
    let record = PersistedStoreV1 {
        store_id: 0,
        client_address: "10.0.0.0:2379".to_string(),
        peer_address: "10.0.0.0:2380".to_string(),
    };
    raw_write(
        dir.path(),
        &[
            cluster_entry(7),
            allocator_entry(1, 1),
            (store_raw_key(0), versioned(RECORD_VERSION, &record)),
        ],
    );
    let detail = corrupt_detail(open_error(dir.path(), cluster_id(7)).await);
    assert!(detail.contains("valid metadata id"));
}

#[tokio::test]
async fn test_load_store_above_issued_end() {
    let dir = TempDir::new("store-above-issued-end");
    raw_write(
        dir.path(),
        &[
            cluster_entry(7),
            allocator_entry(3, 3),
            store_entry(&store_fixture(3)),
        ],
    );
    let detail = corrupt_detail(open_error(dir.path(), cluster_id(7)).await);
    assert!(detail.contains("issued_end"));
}

#[tokio::test]
async fn test_load_store_address_without_explicit_port() {
    let dir = TempDir::new("store-address-no-port");
    let record = PersistedStoreV1 {
        store_id: 2,
        client_address: "10.0.0.2".to_string(),
        peer_address: "10.0.0.2:2380".to_string(),
    };
    raw_write(
        dir.path(),
        &[
            cluster_entry(7),
            allocator_entry(3, 3),
            store_entry(&record),
        ],
    );
    let detail = corrupt_detail(open_error(dir.path(), cluster_id(7)).await);
    assert!(detail.contains("not a valid address"));
}

#[tokio::test]
async fn test_load_store_address_not_canonical() {
    let dir = TempDir::new("store-address-not-canonical");
    let record = PersistedStoreV1 {
        store_id: 2,
        client_address: "127.0.0.1:02379".to_string(),
        peer_address: "127.0.0.1:2380".to_string(),
    };
    raw_write(
        dir.path(),
        &[
            cluster_entry(7),
            allocator_entry(3, 3),
            store_entry(&record),
        ],
    );
    let detail = corrupt_detail(open_error(dir.path(), cluster_id(7)).await);
    assert!(detail.contains("canonical"));
}

#[tokio::test]
async fn test_load_store_address_shared_between_roles() {
    let dir = TempDir::new("store-address-one-role");
    let record = PersistedStoreV1 {
        store_id: 2,
        client_address: "127.0.0.1:2379".to_string(),
        peer_address: "127.0.0.1:2379".to_string(),
    };
    raw_write(
        dir.path(),
        &[
            cluster_entry(7),
            allocator_entry(3, 3),
            store_entry(&record),
        ],
    );
    let detail = corrupt_detail(open_error(dir.path(), cluster_id(7)).await);
    assert!(detail.contains("both roles"));
}

#[tokio::test]
async fn test_load_store_address_claimed_by_other_store() {
    let dir = TempDir::new("store-address-claimed");
    let first = store_fixture(2);
    let mut second = store_fixture(3);
    second.client_address = first.peer_address.clone();
    raw_write(
        dir.path(),
        &[
            cluster_entry(7),
            allocator_entry(4, 4),
            store_entry(&first),
            store_entry(&second),
        ],
    );
    let detail = corrupt_detail(open_error(dir.path(), cluster_id(7)).await);
    assert!(detail.contains("already claimed"));
}

#[tokio::test]
async fn test_load_bootstrap_store_unregistered() {
    let dir = TempDir::new("bootstrap-store-unregistered");
    raw_write(
        dir.path(),
        &[
            cluster_entry(7),
            allocator_entry(6, 6),
            store_entry(&store_fixture(2)),
            bootstrap_entry(&bootstrap_fixture(3, 4, &[(5, 2)])),
        ],
    );
    let detail = corrupt_detail(open_error(dir.path(), cluster_id(7)).await);
    assert!(detail.contains("not registered"));
}

#[tokio::test]
async fn test_load_bootstrap_region_claimed_by_peer() {
    let dir = TempDir::new("bootstrap-region-peer");
    raw_write(
        dir.path(),
        &[
            cluster_entry(7),
            allocator_entry(5, 5),
            store_entry(&store_fixture(2)),
            bootstrap_entry(&bootstrap_fixture(2, 4, &[(4, 2)])),
        ],
    );
    let detail = corrupt_detail(open_error(dir.path(), cluster_id(7)).await);
    assert!(detail.contains("already claimed"));
}

#[tokio::test]
async fn test_load_bootstrap_region_claimed_by_store() {
    let dir = TempDir::new("bootstrap-region-store");
    raw_write(
        dir.path(),
        &[
            cluster_entry(7),
            allocator_entry(5, 5),
            store_entry(&store_fixture(2)),
            bootstrap_entry(&bootstrap_fixture(2, 2, &[(3, 2)])),
        ],
    );
    let detail = corrupt_detail(open_error(dir.path(), cluster_id(7)).await);
    assert!(detail.contains("already claimed"));
}

#[tokio::test]
async fn test_load_bootstrap_above_issued_end() {
    let dir = TempDir::new("bootstrap-above-issued-end");
    raw_write(
        dir.path(),
        &[
            cluster_entry(7),
            allocator_entry(5, 5),
            store_entry(&store_fixture(2)),
            bootstrap_entry(&bootstrap_fixture(2, 5, &[(4, 2)])),
        ],
    );
    let detail = corrupt_detail(open_error(dir.path(), cluster_id(7)).await);
    assert!(detail.contains("issued_end"));
}

#[tokio::test]
async fn test_load_bootstrap_range() {
    let dir = TempDir::new("bootstrap-range");
    let mut record = bootstrap_fixture(2, 3, &[(4, 2)]);
    record.end_key = b"/registry1".to_vec();
    raw_write(
        dir.path(),
        &[
            cluster_entry(7),
            allocator_entry(5, 5),
            store_entry(&store_fixture(2)),
            bootstrap_entry(&record),
        ],
    );
    let detail = corrupt_detail(open_error(dir.path(), cluster_id(7)).await);
    assert!(detail.contains("range"));
}

#[tokio::test]
async fn test_load_bootstrap_epoch() {
    let dir = TempDir::new("bootstrap-epoch");
    let mut record = bootstrap_fixture(2, 3, &[(4, 2)]);
    record.version = 2;
    raw_write(
        dir.path(),
        &[
            cluster_entry(7),
            allocator_entry(5, 5),
            store_entry(&store_fixture(2)),
            bootstrap_entry(&record),
        ],
    );
    let detail = corrupt_detail(open_error(dir.path(), cluster_id(7)).await);
    assert!(detail.contains("epoch"));
}

#[tokio::test]
async fn test_load_rejects_bootstrap_v1() {
    let dir = TempDir::new("bootstrap-v1");
    raw_write(
        dir.path(),
        &[
            cluster_entry(7),
            allocator_entry(5, 5),
            store_entry(&store_fixture(2)),
            bootstrap_legacy_entry(&bootstrap_v1_fixture(2, 3, 4)),
        ],
    );
    let error = open_error(dir.path(), cluster_id(7)).await;
    let detail = corrupt_detail(error);
    assert!(detail.contains("legacy"));

    let both = TempDir::new("bootstrap-v1-and-v2");
    raw_write(
        both.path(),
        &[
            cluster_entry(7),
            allocator_entry(5, 5),
            store_entry(&store_fixture(2)),
            bootstrap_legacy_entry(&bootstrap_v1_fixture(2, 3, 4)),
            bootstrap_entry(&bootstrap_fixture(2, 3, &[(4, 2)])),
        ],
    );
    let detail = corrupt_detail(open_error(both.path(), cluster_id(7)).await);
    assert!(detail.contains("legacy"));
}

#[tokio::test]
async fn test_commit_bootstrap_n3_reload() {
    let dir = TempDir::new("commit-bootstrap-n3");
    let cluster = cluster_id(7);
    let (store, _) = MetaStore::open(dir.path().to_path_buf(), cluster)
        .await
        .unwrap();
    store
        .commit_allocator(AllocatorRecord {
            issued_end: 9,
            reserved_end: 9,
        })
        .await
        .unwrap();
    for store_id in [2u64, 3, 4] {
        store.commit_store(store_fixture(store_id)).await.unwrap();
    }
    store
        .commit_bootstrap(bootstrap_fixture(2, 5, &[(6, 2), (7, 3), (8, 4)]))
        .await
        .unwrap();
    drop(store);

    let (_reopened, loaded) = MetaStore::open(dir.path().to_path_buf(), cluster)
        .await
        .unwrap();
    let bootstrap = loaded.bootstrap.expect("bootstrap record");
    assert_eq!(bootstrap.store_id, 2);
    assert_eq!(bootstrap.region_id, 5);
    assert_eq!(
        bootstrap.peers,
        vec![
            PersistedPeerV1 {
                peer_id: 6,
                store_id: 2
            },
            PersistedPeerV1 {
                peer_id: 7,
                store_id: 3
            },
            PersistedPeerV1 {
                peer_id: 8,
                store_id: 4
            },
        ]
    );
    assert_eq!(loaded.stores.len(), 3);
}

#[tokio::test]
async fn test_load_bootstrap_v2_invalid() {
    let cases: Vec<(&str, PersistedBootstrapV2)> = vec![
        (
            "duplicate peer id",
            bootstrap_fixture(2, 3, &[(6, 2), (6, 3)]),
        ),
        (
            "duplicate peer store",
            bootstrap_fixture(2, 3, &[(6, 2), (7, 2)]),
        ),
        ("unsorted peers", bootstrap_fixture(2, 3, &[(7, 3), (6, 2)])),
        ("empty peers", bootstrap_fixture(2, 3, &[])),
        (
            "peer store unregistered",
            bootstrap_fixture(2, 3, &[(4, 2), (5, 9)]),
        ),
        (
            "bootstrap store without peer",
            bootstrap_fixture(3, 4, &[(5, 2)]),
        ),
    ];
    for (tag, record) in cases {
        let dir = TempDir::new("bootstrap-v2-invalid");
        raw_write(
            dir.path(),
            &[
                cluster_entry(7),
                allocator_entry(9, 9),
                store_entry(&store_fixture(2)),
                store_entry(&store_fixture(3)),
                bootstrap_entry(&record),
            ],
        );
        let error = open_error(dir.path(), cluster_id(7)).await;
        let detail = match error {
            StartupError::CorruptState(corrupt) => corrupt.to_string(),
            other => panic!("{tag}: expected corrupt state, got {other:?}"),
        };
        assert!(detail.contains("bootstrap"), "{tag}: {detail}");
    }
}

#[tokio::test]
async fn test_load_bootstrap_peer_at_issued_end() {
    let dir = TempDir::new("bootstrap-peer-at-issued-end");
    raw_write(
        dir.path(),
        &[
            cluster_entry(7),
            allocator_entry(6, 6),
            store_entry(&store_fixture(2)),
            bootstrap_entry(&bootstrap_fixture(2, 3, &[(6, 2)])),
        ],
    );
    let detail = corrupt_detail(open_error(dir.path(), cluster_id(7)).await);
    assert!(detail.contains("issued_end"));
}

#[tokio::test]
async fn test_commit_store_reload() {
    let dir = TempDir::new("commit-store");
    let cluster = cluster_id(7);
    let (store, _) = MetaStore::open(dir.path().to_path_buf(), cluster)
        .await
        .unwrap();
    store
        .commit_allocator(AllocatorRecord {
            issued_end: 3,
            reserved_end: 3,
        })
        .await
        .unwrap();
    store.commit_store(store_fixture(2)).await.unwrap();
    drop(store);

    let (_reopened, loaded) = MetaStore::open(dir.path().to_path_buf(), cluster)
        .await
        .unwrap();
    assert_eq!(
        loaded.allocator,
        AllocatorRecord {
            issued_end: 3,
            reserved_end: 3
        }
    );
    assert_eq!(loaded.stores.len(), 1);
    assert_eq!(loaded.stores[0].store_id, 2);
    assert_eq!(loaded.stores[0].client_address, "10.0.0.2:2379");
    assert_eq!(loaded.stores[0].peer_address, "10.0.0.2:2380");
    assert!(loaded.bootstrap.is_none());
}

#[tokio::test]
async fn test_commit_bootstrap_reload() {
    let dir = TempDir::new("commit-bootstrap");
    let cluster = cluster_id(7);
    let (store, _) = MetaStore::open(dir.path().to_path_buf(), cluster)
        .await
        .unwrap();
    store
        .commit_allocator(AllocatorRecord {
            issued_end: 5,
            reserved_end: 5,
        })
        .await
        .unwrap();
    store.commit_store(store_fixture(2)).await.unwrap();
    store
        .commit_bootstrap(bootstrap_fixture(2, 3, &[(4, 2)]))
        .await
        .unwrap();
    drop(store);

    let (reopened, loaded) = MetaStore::open(dir.path().to_path_buf(), cluster)
        .await
        .unwrap();
    let bootstrap = loaded.bootstrap.expect("bootstrap record");
    assert_eq!(bootstrap.store_id, 2);
    assert_eq!(bootstrap.region_id, 3);
    assert_eq!(
        bootstrap.peers,
        vec![PersistedPeerV1 {
            peer_id: 4,
            store_id: 2
        }]
    );
    assert_eq!(bootstrap.start_key.as_slice(), b"/registry/".as_slice());
    assert_eq!(bootstrap.end_key.as_slice(), b"/registry0".as_slice());
    assert_eq!(bootstrap.version, 1);
    assert_eq!(bootstrap.conf_ver, 1);
    drop(reopened);

    let (_reopened, loaded) = MetaStore::open(dir.path().to_path_buf(), cluster)
        .await
        .unwrap();
    assert_eq!(loaded.bootstrap.expect("bootstrap record").region_id, 3);
}

#[tokio::test]
async fn test_load_ignores_unrecognized_keys() {
    let dir = TempDir::new("unrecognized-keys");
    let cluster = cluster_id(7);
    let (store, _) = MetaStore::open(dir.path().to_path_buf(), cluster)
        .await
        .unwrap();
    store
        .commit_allocator(AllocatorRecord {
            issued_end: 2,
            reserved_end: 2,
        })
        .await
        .unwrap();
    drop(store);

    raw_write(
        dir.path(),
        &[
            (vec![0x7f], vec![1, 2, 3]),
            (vec![ALLOCATOR_KEY, 0xff], Vec::new()),
        ],
    );
    let (_reopened, loaded) = MetaStore::open(dir.path().to_path_buf(), cluster)
        .await
        .unwrap();
    assert_eq!(
        loaded.allocator,
        AllocatorRecord {
            issued_end: 2,
            reserved_end: 2
        }
    );
}
