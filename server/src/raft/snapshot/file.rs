use std::io::{self, SeekFrom};
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::task::{Context, Poll};

use tokio::io::{AsyncRead, AsyncSeek, AsyncWrite, AsyncWriteExt, ReadBuf};

pub(crate) struct SnapshotFile {
    file: Option<fs_err::tokio::File>,
    path: PathBuf,
    remove_on_drop: bool,
}

pub(super) struct TempPath {
    path: PathBuf,
    keep: bool,
}

impl SnapshotFile {
    pub(crate) fn path(&self) -> &Path {
        &self.path
    }

    pub(super) fn from_file(file: fs_err::File, remove_on_drop: bool) -> Self {
        let path = file.path().to_path_buf();
        Self {
            file: Some(fs_err::tokio::File::from_std(file)),
            path,
            remove_on_drop,
        }
    }

    pub(crate) fn set_keep(&mut self) {
        self.remove_on_drop = false;
    }

    async fn flush(&mut self) -> io::Result<()> {
        self.handle().flush().await
    }

    fn handle(&mut self) -> &mut fs_err::tokio::File {
        self.file
            .as_mut()
            .expect("snapshot file handle is lent out")
    }

    pub(in crate::raft) async fn lend_std(&mut self) -> io::Result<fs_err::File> {
        self.flush().await?;
        let file = self.file.take().expect("snapshot file handle is lent out");
        Ok(file.into_std().await)
    }

    pub(in crate::raft) fn reclaim_std(&mut self, std_file: fs_err::File) {
        self.path = std_file.path().to_path_buf();
        self.file = Some(fs_err::tokio::File::from_std(std_file));
    }
}

impl Drop for SnapshotFile {
    fn drop(&mut self) {
        if self.remove_on_drop {
            if let Err(error) = fs_err::remove_file(&self.path)
                && error.kind() != io::ErrorKind::NotFound
            {
                tracing::warn!(event = "snapshot.cleanup_failed", phase = "snapshot_file", path = %self.path.display(), error = ?error);
            }
        }
    }
}

impl Drop for TempPath {
    fn drop(&mut self) {
        if !self.keep {
            if let Err(error) = fs_err::remove_file(&self.path)
                && error.kind() != io::ErrorKind::NotFound
            {
                tracing::warn!(event = "snapshot.cleanup_failed", phase = "temp_path", path = %self.path.display(), error = ?error);
            }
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

impl TempPath {
    pub(super) fn new(path: PathBuf) -> Self {
        Self { path, keep: false }
    }

    pub(super) fn rename_to(&mut self, path: &Path) -> io::Result<()> {
        fs_err::rename(&self.path, path)?;
        self.path = path.to_path_buf();
        Ok(())
    }

    pub(super) fn keep(&mut self) {
        self.keep = true;
    }
}
