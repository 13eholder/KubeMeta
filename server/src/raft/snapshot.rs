use std::io;
use std::io::{BufRead as _, Seek as _};
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};

use bincode::config::standard;
use openraft::storage::{RaftSnapshotBuilder, SnapshotSignature};
use openraft::{
    AnyError, LogId, Snapshot, SnapshotMeta, StorageError, StorageIOError, StoredMembership,
};
use serde::{Deserialize, Serialize};
use tokio::io::{AsyncRead, AsyncSeek, AsyncSeekExt, AsyncWrite, AsyncWriteExt, ReadBuf, SeekFrom};

use super::TypeConfig;
use crate::command::KeyValue;
use crate::mvcc::MvccSnapshotView;

type NodeId = <TypeConfig as openraft::RaftTypeConfig>::NodeId;
type Node = <TypeConfig as openraft::RaftTypeConfig>::Node;

pub(crate) const SNAPSHOT_FORMAT_VERSION: u32 = 1;

#[derive(Debug, thiserror::Error)]
pub enum SnapshotStoreError {
    #[error("snapshot directory {path} is not empty")]
    NonEmptyDir { path: PathBuf },
    #[error("read snapshot directory {path}")]
    ReadDir {
        path: PathBuf,
        #[source]
        source: io::Error,
    },
    #[error("create snapshot directory {path}")]
    CreateDir {
        path: PathBuf,
        #[source]
        source: io::Error,
    },
}

pub(crate) struct SnapshotFile {
    file: Option<tokio::fs::File>,
    path: PathBuf,
    remove_on_drop: bool,
}

impl SnapshotFile {
    #[cfg(test)]
    pub(crate) fn path(&self) -> &Path {
        &self.path
    }

    pub(crate) fn set_keep(&mut self) {
        self.remove_on_drop = false;
    }

    pub(crate) fn rename_to(&mut self, path: &Path) -> io::Result<()> {
        std::fs::rename(&self.path, path)?;
        self.path = path.to_path_buf();
        Ok(())
    }

    pub(crate) async fn sync_all(&mut self) -> io::Result<()> {
        self.handle().sync_all().await
    }

    async fn flush_pending(&mut self) -> io::Result<()> {
        self.handle().flush().await
    }

    fn handle(&mut self) -> &mut tokio::fs::File {
        self.file
            .as_mut()
            .expect("snapshot file handle is lent out")
    }

    async fn lend_std(&mut self) -> std::fs::File {
        let file = self.file.take().expect("snapshot file handle is lent out");
        file.into_std().await
    }

    fn reclaim_std(&mut self, std_file: std::fs::File) {
        self.file = Some(tokio::fs::File::from_std(std_file));
    }
}

impl Drop for SnapshotFile {
    fn drop(&mut self) {
        if self.remove_on_drop {
            let _ = std::fs::remove_file(&self.path);
        }
    }
}

impl AsyncRead for SnapshotFile {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(self.handle()).poll_read(cx, buf)
    }
}

impl AsyncWrite for SnapshotFile {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(self.handle()).poll_write(cx, buf)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(self.handle()).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(self.handle()).poll_shutdown(cx)
    }
}

impl AsyncSeek for SnapshotFile {
    fn start_seek(mut self: Pin<&mut Self>, position: SeekFrom) -> io::Result<()> {
        Pin::new(self.handle()).start_seek(position)
    }

    fn poll_complete(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<u64>> {
        Pin::new(self.handle()).poll_complete(cx)
    }
}

#[derive(Clone)]
pub(crate) struct SnapshotStore {
    inner: Arc<StoreInner>,
}

struct StoreInner {
    region_id: u64,
    dir: PathBuf,
    counter: AtomicU64,
    current: Mutex<Option<CurrentSnapshot>>,
}

struct CurrentSnapshot {
    meta: SnapshotMeta<NodeId, Node>,
    path: PathBuf,
}

enum BuiltAdoption {
    Current { stale: Option<PathBuf> },
    Obsolete,
}

impl SnapshotStore {
    pub(crate) fn new(region_id: u64, snap_dir: PathBuf) -> Result<Self, SnapshotStoreError> {
        let dir = snap_dir.join(region_id.to_string());
        match std::fs::read_dir(&dir) {
            Ok(mut entries) => {
                if let Some(entry) = entries.next() {
                    match entry {
                        Ok(_) => return Err(SnapshotStoreError::NonEmptyDir { path: dir }),
                        Err(source) => {
                            return Err(SnapshotStoreError::ReadDir { path: dir, source });
                        }
                    }
                }
            }
            Err(source) if source.kind() == io::ErrorKind::NotFound => {
                std::fs::create_dir_all(&dir).map_err(|source| SnapshotStoreError::CreateDir {
                    path: dir.clone(),
                    source,
                })?;
            }
            Err(source) => {
                return Err(SnapshotStoreError::ReadDir { path: dir, source });
            }
        }
        Ok(Self {
            inner: Arc::new(StoreInner {
                region_id,
                dir,
                counter: AtomicU64::new(0),
                current: Mutex::new(None),
            }),
        })
    }

    pub(crate) fn region_id(&self) -> u64 {
        self.inner.region_id
    }

    fn snapshot_id(&self, last_log_id: Option<LogId<NodeId>>) -> String {
        let counter = self.inner.counter.fetch_add(1, Ordering::SeqCst) + 1;
        let (term, index) = last_log_id.map_or((0, 0), |log| (log.leader_id.term, log.index));
        format!("{term}-{index}-{counter}")
    }

    fn final_path(&self, snapshot_id: &str) -> PathBuf {
        self.inner.dir.join(format!("{snapshot_id}.snap"))
    }

    pub(super) fn install_path(&self, meta: &SnapshotMeta<NodeId, Node>) -> PathBuf {
        let snapshot_id = self.snapshot_id(meta.last_log_id);
        self.final_path(&snapshot_id)
    }

    pub(super) async fn create_temp(&self) -> io::Result<SnapshotFile> {
        let counter = self.inner.counter.fetch_add(1, Ordering::SeqCst) + 1;
        let path = self.inner.dir.join(format!("incoming-{counter}.snap"));
        let file = tokio::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .create_new(true)
            .open(&path)
            .await?;
        Ok(SnapshotFile {
            file: Some(file),
            path,
            remove_on_drop: true,
        })
    }

    pub(super) fn sync_dir(&self) -> io::Result<()> {
        let dir = std::fs::File::open(&self.inner.dir)?;
        dir.sync_all()?;
        Ok(())
    }

    #[cfg(test)]
    fn current(&self) -> Option<(SnapshotMeta<NodeId, Node>, PathBuf)> {
        self.inner
            .current
            .lock()
            .unwrap()
            .as_ref()
            .map(|current| (current.meta.clone(), current.path.clone()))
    }

    pub(super) fn open_current(
        &self,
    ) -> io::Result<Option<(SnapshotMeta<NodeId, Node>, SnapshotFile)>> {
        let current = self.inner.current.lock().unwrap();
        let Some(current) = current.as_ref() else {
            return Ok(None);
        };
        let file = tokio::fs::File::from_std(std::fs::File::open(&current.path)?);
        Ok(Some((
            current.meta.clone(),
            SnapshotFile {
                file: Some(file),
                path: current.path.clone(),
                remove_on_drop: false,
            },
        )))
    }

    pub(super) fn adopt_installed(
        &self,
        meta: SnapshotMeta<NodeId, Node>,
        path: PathBuf,
    ) -> Option<PathBuf> {
        let mut current = self.inner.current.lock().unwrap();
        let stale = current
            .as_ref()
            .filter(|existing| existing.path != path)
            .map(|existing| existing.path.clone());
        *current = Some(CurrentSnapshot { meta, path });
        stale
    }

    fn adopt_built(&self, meta: SnapshotMeta<NodeId, Node>, path: PathBuf) -> BuiltAdoption {
        let mut current = self.inner.current.lock().unwrap();
        if let Some(existing) = current.as_ref()
            && !snapshot_newer(&meta, &existing.meta)
        {
            return BuiltAdoption::Obsolete;
        }
        let stale = current
            .as_ref()
            .filter(|existing| existing.path != path)
            .map(|existing| existing.path.clone());
        *current = Some(CurrentSnapshot { meta, path });
        BuiltAdoption::Current { stale }
    }
}

fn snapshot_newer(
    candidate: &SnapshotMeta<NodeId, Node>,
    existing: &SnapshotMeta<NodeId, Node>,
) -> bool {
    match (candidate.last_log_id, existing.last_log_id) {
        (Some(candidate), Some(existing)) => candidate.index > existing.index,
        (Some(_), None) => true,
        (None, _) => false,
    }
}

pub(crate) struct SnapshotBuilder {
    store: SnapshotStore,
    view: Option<MvccSnapshotView>,
    watermark: i64,
    applied: Option<LogId<NodeId>>,
    membership: StoredMembership<NodeId, Node>,
}

impl SnapshotBuilder {
    pub(super) fn new(
        store: SnapshotStore,
        view: MvccSnapshotView,
        watermark: i64,
        applied: Option<LogId<NodeId>>,
        membership: StoredMembership<NodeId, Node>,
    ) -> Self {
        Self {
            store,
            view: Some(view),
            watermark,
            applied,
            membership,
        }
    }
}

impl RaftSnapshotBuilder<TypeConfig> for SnapshotBuilder {
    async fn build_snapshot(&mut self) -> Result<Snapshot<TypeConfig>, StorageError<NodeId>> {
        let view = self
            .view
            .take()
            .expect("snapshot builder view already consumed");
        let payload = SnapshotPayload {
            format_version: SNAPSHOT_FORMAT_VERSION,
            region_id: self.store.region_id(),
            watermark: self.watermark,
            records: view.into_snapshot().records,
        };
        let meta = SnapshotMeta {
            last_log_id: self.applied,
            last_membership: self.membership.clone(),
            snapshot_id: self.store.snapshot_id(self.applied),
        };
        let signature = Some(meta.signature());
        let file = self
            .store
            .create_temp()
            .await
            .map_err(|error| write_snapshot_error(signature.clone(), &error))?;
        let mut file = encode_payload(file, payload)
            .await
            .map_err(|error| write_snapshot_error(signature.clone(), &error))?;
        file.sync_all()
            .await
            .map_err(|error| write_snapshot_error(signature.clone(), &error))?;
        let path = self.store.final_path(&meta.snapshot_id);
        file.rename_to(&path)
            .map_err(|error| write_snapshot_error(signature.clone(), &error))?;
        self.store
            .sync_dir()
            .map_err(|error| write_snapshot_error(signature.clone(), &error))?;
        match self.store.adopt_built(meta.clone(), path) {
            BuiltAdoption::Current { stale } => {
                file.set_keep();
                if let Some(stale) = stale {
                    let _ = std::fs::remove_file(&stale);
                }
            }
            BuiltAdoption::Obsolete => {}
        }
        file.seek(SeekFrom::Start(0))
            .await
            .map_err(|error| read_snapshot_error(signature, &error))?;
        Ok(Snapshot {
            meta,
            snapshot: Box::new(file),
        })
    }
}

#[derive(Serialize, Deserialize)]
pub(super) struct SnapshotPayload {
    pub(super) format_version: u32,
    pub(super) region_id: u64,
    pub(super) watermark: i64,
    pub(super) records: Vec<KeyValue>,
}

pub(super) async fn encode_payload(
    mut file: SnapshotFile,
    payload: SnapshotPayload,
) -> io::Result<SnapshotFile> {
    file.flush_pending().await?;
    let std_file = file.lend_std().await;
    let std_file = tokio::task::spawn_blocking(move || -> io::Result<std::fs::File> {
        let mut writer = std::io::BufWriter::new(std_file);
        bincode::serde::encode_into_std_write(&payload, &mut writer, standard())
            .map_err(io::Error::other)?;
        writer.into_inner().map_err(|error| error.into_error())
    })
    .await
    .map_err(io::Error::other)??;
    file.reclaim_std(std_file);
    Ok(file)
}

pub(super) async fn decode_payload(
    mut file: SnapshotFile,
) -> io::Result<(SnapshotPayload, SnapshotFile)> {
    file.flush_pending().await?;
    let std_file = file.lend_std().await;
    let (payload, std_file) =
        tokio::task::spawn_blocking(move || -> io::Result<(SnapshotPayload, std::fs::File)> {
            let mut reader = std::io::BufReader::new(std_file);
            reader.rewind()?;
            let payload = bincode::serde::decode_from_std_read(&mut reader, standard())
                .map_err(io::Error::other)?;
            if !reader.fill_buf()?.is_empty() {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "trailing bytes after snapshot payload",
                ));
            }
            Ok((payload, reader.into_inner()))
        })
        .await
        .map_err(io::Error::other)??;
    file.reclaim_std(std_file);
    Ok((payload, file))
}

pub(super) fn read_snapshot_error(
    signature: Option<SnapshotSignature<NodeId>>,
    error: &io::Error,
) -> StorageError<NodeId> {
    StorageIOError::read_snapshot(signature, error).into()
}

pub(super) fn write_snapshot_error(
    signature: Option<SnapshotSignature<NodeId>>,
    error: &io::Error,
) -> StorageError<NodeId> {
    StorageIOError::write_snapshot(signature, error).into()
}

pub(super) fn invalid_snapshot_error(
    signature: Option<SnapshotSignature<NodeId>>,
    message: String,
) -> StorageError<NodeId> {
    StorageIOError::read_snapshot(signature, AnyError::error(message)).into()
}

#[cfg(test)]
#[path = "../../tests/unit/raft/snapshot.rs"]
mod tests;
