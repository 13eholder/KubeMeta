use std::collections::BTreeMap;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use openraft::{LogId, SnapshotMeta};

use super::file::{SnapshotFile, TempPath};
use super::format::{SnapshotDataMeta, encode_payload, read_meta};
use super::{Node, NodeId, SnapshotStoreError};
use crate::command::Region;
use crate::mvcc::MvccView;
use crate::raft::join_error;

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
    stores: Arc<Mutex<BTreeMap<u64, (SnapshotStore, bool)>>>,
}

#[derive(Clone)]
pub(crate) struct SnapshotStore {
    inner: Arc<StoreInner>,
}

struct StoreInner {
    region_id: u64,
    dir: PathBuf,
    snap_id: AtomicU64,
    current: Mutex<Option<SnapshotMeta<NodeId, Node>>>,
}

impl SnapshotStore {
    fn open(snap_dir: PathBuf, region_id: u64) -> Result<(Self, bool), SnapshotStoreError> {
        let dir = snap_dir.join(region_id.to_string());
        fs_err::create_dir_all(&dir)?;

        let mut snapshots = BTreeMap::new();
        let mut snap_id = 1;
        let mut has_state = false;

        for entry in fs_err::read_dir(&dir)? {
            let entry = entry?;
            let path = entry.path();
            // 不处理非快照文件，避免误删其他文件。
            if !is_snapshot_file(&path) {
                continue;
            }
            has_state = true;

            // 删除残留的临时快照文件。
            if is_incoming_snapshot_file(&path) {
                fs_err::remove_file(&path)?;
                continue;
            }

            let (key, meta, id) = Self::recover(entry, region_id)?;
            snap_id = snap_id.max(
                id.checked_add(1)
                    .expect("snapshot identifier space exhausted"),
            );
            snapshots.insert(key, meta);
        }

        let current = snapshots.pop_last().map(|(_, meta)| meta);
        if let Some(current) = &current {
            let stale = snapshots
                .values()
                .filter(|meta| meta.snapshot_id != current.snapshot_id)
                .map(|meta| snapshot_path(&dir, &meta.snapshot_id))
                .collect::<Vec<_>>();
            remove_files(stale);
        }

        Ok((
            Self {
                inner: Arc::new(StoreInner {
                    region_id,
                    dir,
                    snap_id: AtomicU64::new(snap_id),
                    current: Mutex::new(current),
                }),
            },
            has_state,
        ))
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

    pub(crate) fn open(
        snap_dir: PathBuf,
        regions: Option<&BTreeMap<u64, Region>>,
    ) -> Result<Self, SnapshotStoreError> {
        fs_err::create_dir_all(&snap_dir)?;
        let manager = Self::new(snap_dir);
        {
            let mut stores = manager.stores.lock().unwrap();
            for entry in fs_err::read_dir(&manager.dir)? {
                let entry = entry?;
                if !entry.file_type()?.is_dir() {
                    continue;
                }
                let Some(region_id) = entry
                    .file_name()
                    .to_str()
                    .and_then(|name| name.parse::<u64>().ok())
                else {
                    continue;
                };
                let (store, has_state) = SnapshotStore::open(manager.dir.clone(), region_id)?;
                if has_state {
                    assert!(
                        regions.is_some_and(|regions| regions.contains_key(&region_id)),
                        "snapshot region {region_id} requires persisted store and region identity"
                    );
                }
                stores.insert(region_id, (store, false));
            }
        }
        Ok(manager)
    }

    pub(crate) async fn create_store(
        &self,
        region_id: u64,
    ) -> Result<SnapshotStore, SnapshotStoreError> {
        let manager = self.clone();
        tokio::task::spawn_blocking(move || {
            let mut stores = manager.stores.lock().unwrap();
            if let Some((store, claimed)) = stores.get_mut(&region_id) {
                assert!(
                    !*claimed,
                    "snapshot store for region {region_id} already exists"
                );
                *claimed = true;
                return Ok(store.clone());
            }
            let (store, _) = SnapshotStore::open(manager.dir.clone(), region_id)?;
            stores.insert(region_id, (store.clone(), true));
            Ok(store)
        })
        .await
        .map_err(|error| io::Error::other(join_error(error)))?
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
        let store = self.clone();
        let file = tokio::task::spawn_blocking(move || store.create_temp_file())
            .await
            .map_err(|error| io::Error::other(join_error(error)))??;
        Ok(SnapshotFile::from_file(file, true))
    }

    fn persist(
        &self,
        file: fs_err::File,
        temp_path: PathBuf,
        final_path: PathBuf,
        meta: SnapshotMeta<NodeId, Node>,
        write: impl FnOnce(fs_err::File) -> io::Result<fs_err::File>,
    ) -> io::Result<(fs_err::File, PublishOutcome)> {
        let mut temp = TempPath::new(temp_path);
        let file = write(file)?;
        file.sync_all()?;
        let mut current = self.inner.current.lock().unwrap();
        if current
            .as_ref()
            .is_some_and(|current| meta.last_log_id <= current.last_log_id)
        {
            temp.keep();
            return Ok((file, PublishOutcome::Obsolete));
        }
        temp.rename_to(&final_path)?;
        self.sync_dir()?;
        let stale = current
            .replace(meta)
            .map(|old| self.snap_file_path(&old.snapshot_id));
        drop(current);
        if let Some(stale) = stale {
            remove_files([stale]);
        }
        temp.keep();
        Ok((
            fs_err::File::from_parts(file.into_file(), final_path),
            PublishOutcome::Published,
        ))
    }

    pub(in crate::raft) async fn build(
        &self,
        data_meta: SnapshotDataMeta,
        view: MvccView,
    ) -> io::Result<(SnapshotFile, PublishOutcome)> {
        let final_path = self.snap_file_path(&data_meta.snapshot_meta.snapshot_id);
        let meta = data_meta.snapshot_meta.clone();
        let store = self.clone();
        let (file, outcome) = tokio::task::spawn_blocking(move || {
            let file = store.create_temp_file()?;
            let temp_path = file.path().to_path_buf();
            store.persist(file, temp_path, final_path, meta, move |file| {
                let count = u64::try_from(view.record_count()).map_err(io::Error::other)?;
                encode_payload(file, data_meta, count, view.records().cloned())
            })
        })
        .await
        .map_err(|error| io::Error::other(join_error(error)))??;
        let mut file = SnapshotFile::from_file(file, true);
        if matches!(outcome, PublishOutcome::Published) {
            file.set_keep();
        }
        Ok((file, outcome))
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
        let meta = meta.clone();
        let (std_file, outcome) = tokio::task::spawn_blocking(move || {
            store.persist(std_file, temp_path, final_path, meta, Ok)
        })
        .await
        .map_err(|error| io::Error::other(join_error(error)))??;

        file.reclaim_std(std_file);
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
        let current = self.inner.current.lock().unwrap();
        current
            .as_ref()
            .map(|meta| (meta.clone(), self.snap_file_path(&meta.snapshot_id)))
    }

    pub(in crate::raft) async fn open_current(
        &self,
    ) -> io::Result<Option<(SnapshotMeta<NodeId, Node>, SnapshotFile)>> {
        let store = self.clone();
        tokio::task::spawn_blocking(move || {
            let current = store.inner.current.lock().unwrap();
            let Some(meta) = current.as_ref() else {
                return Ok(None);
            };
            let path = store.snap_file_path(&meta.snapshot_id);
            let file = SnapshotFile::from_file(fs_err::File::open(&path)?, false);
            Ok(Some((meta.clone(), file)))
        })
        .await
        .map_err(|error| io::Error::other(join_error(error)))?
    }
}
fn remove_files(paths: impl IntoIterator<Item = PathBuf>) {
    for path in paths {
        if let Err(error) = fs_err::remove_file(&path)
            && error.kind() != io::ErrorKind::NotFound
        {
            tracing::warn!(event = "snapshot.cleanup_failed", phase = "snapshot_store", path = %path.display(), error = ?error);
        }
    }
}

fn snapshot_path(dir: &Path, snapshot_id: &str) -> PathBuf {
    dir.join(format!("{snapshot_id}.snap"))
}

fn is_snapshot_file(path: &Path) -> bool {
    path.extension().and_then(|extension| extension.to_str()) == Some("snap")
}

fn is_incoming_snapshot_file(path: &Path) -> bool {
    path.file_name()
        .and_then(|name| name.to_str())
        .is_some_and(|name| name.starts_with("incoming-"))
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
