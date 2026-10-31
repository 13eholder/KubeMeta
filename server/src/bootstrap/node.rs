use std::path::Path;

use super::BootstrapError;
use crate::config::Config;
use crate::context::StoreMeta;
use crate::raft::{SharedStorage, SnapshotManager};

pub(super) async fn prepare(
    config: &Config,
) -> Result<(SharedStorage, SnapshotManager, Option<StoreMeta>), BootstrapError> {
    let data_dir = config.storage.data_dir.clone();
    let snap_dir = config.storage.snap_dir.clone();
    super::blocking(move || {
        prepare_directory(&data_dir)?;
        prepare_directory(&snap_dir)?;
        let storage = SharedStorage::open(&data_dir).map_err(BootstrapError::RocksDb)?;
        let meta = storage.load_meta().map_err(BootstrapError::Metadata)?;
        let snapshots = SnapshotManager::open(snap_dir, meta.as_ref().map(StoreMeta::regions))
            .map_err(BootstrapError::Snapshots)?;
        Ok((storage, snapshots, meta))
    })
    .await
}

/// 创建单个目录；失败保留精确路径与原始 I/O 来源。
#[allow(clippy::result_large_err)]
fn prepare_directory(path: &Path) -> Result<(), BootstrapError> {
    let mut missing = Vec::new();
    let mut current = path;
    loop {
        match fs_err::metadata(current) {
            Ok(metadata) if metadata.is_dir() => break,
            Ok(_) => {
                return Err(directory_error(
                    current,
                    std::io::ErrorKind::NotADirectory.into(),
                ));
            }
            Err(source) if source.kind() == std::io::ErrorKind::NotFound => {
                missing.push(current.to_path_buf())
            }
            Err(source) => return Err(directory_error(current, source)),
        }
        current = parent_directory(current);
    }
    for directory in missing.iter().rev() {
        fs_err::create_dir_all(directory).map_err(|source| directory_error(directory, source))?;
    }
    for directory in missing.iter().rev() {
        let parent = parent_directory(directory);
        fs_err::File::open(parent)
            .and_then(|directory| directory.sync_all())
            .map_err(|source| directory_error(parent, source))?;
    }
    Ok(())
}

fn parent_directory(path: &Path) -> &Path {
    path.parent()
        .filter(|parent| !parent.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."))
}

fn directory_error(path: &Path, source: std::io::Error) -> BootstrapError {
    BootstrapError::PrepareDirectory {
        path: path.to_path_buf(),
        source,
    }
}

#[cfg(test)]
#[path = "../../tests/unit/bootstrap/node.rs"]
mod tests;
