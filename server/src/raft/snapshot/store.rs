use std::collections::BTreeMap;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use openraft::{LogId, SnapshotMeta};

use super::file::{SnapshotFile, TempPath};
use super::format::{SnapshotData, SnapshotDataMeta, encode_payload, read_meta};
use super::{Node, NodeId, SnapshotStoreError};

#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd)]
struct SnapshotKey {
    last_log_id: Option<LogId<NodeId>>,
    snapshot_id: String,
}

pub(in crate::raft) enum PublishOutcome {
    Published,
    Obsolete,
}

#[derive(Clone)]
pub(crate) struct SnapshotManager {
    dir: PathBuf,
    stores: Arc<Mutex<BTreeMap<u64, SnapshotStore>>>,
}

#[derive(Clone)]
pub(crate) struct SnapshotStore {
    inner: Arc<StoreInner>,
}

struct StoreInner {
    region_id: u64,
    dir: PathBuf,
    snap_id: AtomicU64,
    snapshots: Mutex<BTreeMap<SnapshotKey, SnapshotMeta<NodeId, Node>>>,
}

impl SnapshotStore {
    fn new(snap_dir: PathBuf, region_id: u64) -> Result<Self, SnapshotStoreError> {
        let dir = snap_dir.join(region_id.to_string());
        fs_err::create_dir_all(&dir)?;

        let mut snapshots = BTreeMap::new();
        let mut snap_id = 1;

        for entry in fs_err::read_dir(&dir)? {
            let entry = entry?;
            let path = entry.path();
            // 不处理非快照文件，避免误删其他文件。
            if !is_snapshot_file(&path) {
                continue;
            }

            // 删除残留的临时快照文件。
            if is_incoming_snapshot_file(&path) {
                fs_err::remove_file(&path)?;
                continue;
            }

            let (key, meta, id) = Self::recover(entry, region_id)?;
            snap_id = snap_id.max(id);
            snapshots.insert(key, meta);
        }

        if let Some((current, _)) = snapshots.last_key_value() {
            let current = current.clone();
            let stale: Vec<_> = snapshots
                .keys()
                .filter(|key| *key != &current)
                .map(|key| snapshot_path(&dir, &key.snapshot_id))
                .collect();
            remove_files(stale);
            snapshots.retain(|key, _| key == &current);
        }

        Ok(Self {
            inner: Arc::new(StoreInner {
                region_id,
                dir,
                snap_id: AtomicU64::new(snap_id),
                snapshots: Mutex::new(snapshots),
            }),
        })
    }

    fn recover(
        dentry: fs_err::DirEntry,
        region_id: u64,
    ) -> Result<(SnapshotKey, SnapshotMeta<NodeId, Node>, u64), SnapshotStoreError> {
        let path = dentry.path();

        let (file_stem, file_term, file_index, file_snap_id) = snapshot_file_id(&path)?;
        let file = fs_err::File::open(&path)?;

        let meta = read_meta(file).map_err(|e| SnapshotStoreError::InvalidSnapshot {
            path: path.clone(),
            message: format!("failed to decode snapshot data: {}", e),
        })?;

        validate_location(&meta, region_id, file_term, file_index, path)?;
        let key = SnapshotKey {
            last_log_id: meta.snapshot_meta.last_log_id,
            snapshot_id: file_stem,
        };
        Ok((key, meta.snapshot_meta, file_snap_id))
    }
}

fn validate_location(
    meta: &SnapshotDataMeta,
    region_id: u64,
    file_term: u64,
    file_index: u64,
    path: PathBuf,
) -> Result<(), SnapshotStoreError> {
    if meta.region_id != region_id {
        return Err(SnapshotStoreError::InvalidSnapshot {
            path,
            message: format!(
                "snapshot region {} does not match directory region {region_id}",
                meta.region_id
            ),
        });
    }

    let (meta_term, meta_index) = meta
        .snapshot_meta
        .last_log_id
        .map_or((0, 0), |log| (log.leader_id.term, log.index));

    if (file_term, file_index) != (meta_term, meta_index) {
        let file_name = path.to_string_lossy().to_string();
        return Err(SnapshotStoreError::InvalidSnapshot {
            path,
            message: format!(
                "snapshot {file_name} term/index {file_term}/{file_index} does not match metadata term/index {meta_term}/{meta_index}"
            ),
        });
    }
    Ok(())
}

impl SnapshotManager {
    pub(crate) fn new(snap_dir: PathBuf) -> Self {
        Self {
            dir: snap_dir,
            stores: Arc::new(Mutex::new(BTreeMap::new())),
        }
    }

    pub(crate) fn create_store(&self, region_id: u64) -> Result<SnapshotStore, SnapshotStoreError> {
        let mut stores = self.stores.lock().unwrap();
        assert!(
            !stores.contains_key(&region_id),
            "snapshot store for region {region_id} already exists"
        );
        let store = SnapshotStore::new(self.dir.clone(), region_id)?;
        stores.insert(region_id, store.clone());
        Ok(store)
    }

    pub(crate) fn get(&self, region_id: u64) -> Option<SnapshotStore> {
        self.stores.lock().unwrap().get(&region_id).cloned()
    }
}

impl SnapshotStore {
    pub(crate) fn region_id(&self) -> u64 {
        self.inner.region_id
    }

    pub(in crate::raft) fn snapshot_id(&self, last_log_id: Option<LogId<NodeId>>) -> String {
        let snap_id = self.inner.snap_id.fetch_add(1, Ordering::SeqCst);
        let (term, index) = last_log_id.map_or((0, 0), |log| (log.leader_id.term, log.index));
        format!("{term}-{index}-{snap_id}")
    }

    pub(super) fn snap_file_path(&self, snapshot_id: &str) -> PathBuf {
        snapshot_path(&self.inner.dir, snapshot_id)
    }

    fn temp_path(&self) -> PathBuf {
        let counter = self.inner.snap_id.fetch_add(1, Ordering::SeqCst);
        self.inner.dir.join(format!("incoming-{counter}.snap"))
    }

    pub(super) fn create_temp_file(&self) -> io::Result<fs_err::File> {
        fs_err::OpenOptions::new()
            .read(true)
            .write(true)
            .create_new(true)
            .open(self.temp_path())
    }

    pub(in crate::raft) async fn begin_receive(&self) -> io::Result<SnapshotFile> {
        let file = self.create_temp_file()?;
        Ok(SnapshotFile::from_file(file, true))
    }

    fn persist(
        &self,
        file: fs_err::File,
        temp_path: PathBuf,
        final_path: PathBuf,
        write: impl FnOnce(fs_err::File) -> io::Result<fs_err::File>,
    ) -> io::Result<fs_err::File> {
        let mut temp = TempPath::new(temp_path);
        let file = write(file)?;
        file.sync_all()?;
        temp.rename_to(&final_path)?;
        self.sync_dir()?;
        temp.keep();
        Ok(fs_err::File::from_parts(file.into_file(), final_path))
    }

    pub(in crate::raft) async fn build(&self, payload: SnapshotData) -> io::Result<SnapshotFile> {
        let final_path = self.snap_file_path(&payload.meta.snapshot_meta.snapshot_id);
        let store = self.clone();
        let file = tokio::task::spawn_blocking(move || {
            let file = store.create_temp_file()?;
            let temp_path = file.path().to_path_buf();
            store.persist(file, temp_path, final_path, |file| {
                encode_payload(file, payload)
            })
        })
        .await
        .map_err(io::Error::other)??;
        Ok(SnapshotFile::from_file(file, true))
    }

    pub(in crate::raft) async fn commit(
        &self,
        mut file: SnapshotFile,
        meta: &SnapshotMeta<NodeId, Node>,
    ) -> io::Result<PublishOutcome> {
        let temp_path = file.path().to_path_buf();
        let final_path = self.snap_file_path(&meta.snapshot_id);
        let std_file = file.lend_std().await?;
        let store = self.clone();
        let std_file = tokio::task::spawn_blocking(move || {
            store.persist(std_file, temp_path, final_path, |file| Ok(file))
        })
        .await
        .map_err(io::Error::other)??;

        file.reclaim_std(std_file);

        let outcome = self.publish(meta.clone());
        if matches!(&outcome, PublishOutcome::Published) {
            file.set_keep();
        }
        Ok(outcome)
    }

    fn sync_dir(&self) -> io::Result<()> {
        fs_err::File::open(&self.inner.dir)?.sync_all()
    }

    #[cfg(test)]
    pub(super) fn current(&self) -> Option<(SnapshotMeta<NodeId, Node>, PathBuf)> {
        let snapshots = self.inner.snapshots.lock().unwrap();
        snapshots
            .last_key_value()
            .map(|(key, meta)| (meta.clone(), self.snap_file_path(&key.snapshot_id)))
    }

    pub(in crate::raft) fn open_current(
        &self,
    ) -> io::Result<Option<(SnapshotMeta<NodeId, Node>, SnapshotFile)>> {
        let snapshots = self.inner.snapshots.lock().unwrap();
        let Some((key, meta)) = snapshots.last_key_value() else {
            return Ok(None);
        };
        let path = self.snap_file_path(&key.snapshot_id);
        let file = SnapshotFile::from_file(fs_err::File::open(&path)?, false);
        Ok(Some((meta.clone(), file)))
    }

    pub(in crate::raft) fn publish(&self, meta: SnapshotMeta<NodeId, Node>) -> PublishOutcome {
        let key = snapshot_key(&meta);
        let stale = {
            let mut snapshots = self.inner.snapshots.lock().unwrap();
            if snapshots
                .last_key_value()
                .is_some_and(|(latest, _)| key.last_log_id <= latest.last_log_id)
            {
                return PublishOutcome::Obsolete;
            }

            let stale: Vec<PathBuf> = std::mem::take(&mut *snapshots)
                .into_keys()
                .filter(|old| old.snapshot_id != key.snapshot_id)
                .map(|old| self.snap_file_path(&old.snapshot_id))
                .collect();
            snapshots.insert(key, meta);
            stale
        };
        remove_files(stale);
        PublishOutcome::Published
    }
}

fn remove_files(paths: impl IntoIterator<Item = PathBuf>) {
    for path in paths {
        let _ = fs_err::remove_file(path);
    }
}

fn snapshot_path(dir: &Path, snapshot_id: &str) -> PathBuf {
    dir.join(format!("{snapshot_id}.snap"))
}

fn snapshot_key(meta: &SnapshotMeta<NodeId, Node>) -> SnapshotKey {
    SnapshotKey {
        last_log_id: meta.last_log_id,
        snapshot_id: meta.snapshot_id.clone(),
    }
}

fn is_snapshot_file(path: &Path) -> bool {
    path.extension().and_then(|extension| extension.to_str()) == Some("snap")
}

fn is_incoming_snapshot_file(path: &Path) -> bool {
    path.file_name()
        .and_then(|name| name.to_str())
        .map_or(false, |name| name.starts_with("incoming-"))
}

fn snapshot_file_id(path: &Path) -> Result<(String, u64, u64, u64), SnapshotStoreError> {
    let invalid = || SnapshotStoreError::InvalidSnapshot {
        path: path.to_path_buf(),
        message: "invalid snapshot filename".to_string(),
    };

    let Some(stem) = path.file_stem().and_then(|stem| stem.to_str()) else {
        return Err(invalid());
    };

    let parts = stem.split('-').collect::<Vec<&str>>();
    if parts.len() != 3 {
        return Err(invalid());
    }

    let term = parts[0].parse().map_err(|_| invalid())?;
    let index = parts[1].parse().map_err(|_| invalid())?;
    let snap_id = parts[2].parse().map_err(|_| invalid())?;

    Ok((stem.to_string(), term, index, snap_id))
}
