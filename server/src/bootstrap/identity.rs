use fs_err as fs;
use fs_err::OpenOptions;
use std::collections::BTreeMap;
use std::io::{self, Write};
use std::net::SocketAddrV4;
use std::path::{Path, PathBuf};

use bytes::Bytes;
use serde::{Deserialize, Serialize};

use crate::command::RegionEpoch;

const IDENTITY_FILE: &str = "store-identity.bin";
const TEMP_FILE: &str = "store-identity.bin.tmp";
const MAGIC: &[u8; 8] = b"KMIDENT1";
const VERSION: u32 = 1;
const HEADER_LENGTH: usize = MAGIC.len() + std::mem::size_of::<u32>();

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct AllocatedIdentity {
    pub(crate) cluster_id: u64,
    pub(crate) store_id: u64,
    pub(crate) client_address: SocketAddrV4,
    pub(crate) peer_address: SocketAddrV4,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct BoundIdentity {
    pub(crate) allocated: AllocatedIdentity,
    pub(crate) region_id: u64,
    pub(crate) local_peer_id: u64,
    pub(crate) start_key: Bytes,
    pub(crate) end_key: Bytes,
    pub(crate) epoch: RegionEpoch,
    pub(crate) peers: BTreeMap<u64, IdentityPeer>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct IdentityPeer {
    pub(crate) store_id: u64,
    pub(crate) peer_address: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) enum StoreIdentity {
    Allocated(AllocatedIdentity),
    Bound(BoundIdentity),
}

#[derive(Debug, thiserror::Error)]
pub(crate) enum IdentityError {
    #[error("store identity I/O at {path}")]
    Io {
        path: PathBuf,
        #[source]
        source: io::Error,
    },
    #[error("rename store identity from {from} to {to}")]
    Rename {
        from: PathBuf,
        to: PathBuf,
        #[source]
        source: io::Error,
    },
    #[error("invalid store identity format: {reason}")]
    Format { reason: &'static str },
    #[error("unsupported store identity version {version}")]
    UnsupportedVersion { version: u32 },
    #[error("failed to encode store identity")]
    Encode(#[source] bincode::error::EncodeError),
    #[error("failed to decode store identity")]
    Decode(#[source] bincode::error::DecodeError),
    #[error("store identity address conflict")]
    AddressConflict,
    #[error("store identity conflict")]
    IdentityConflict,
}

pub(crate) fn encode_identity(identity: &StoreIdentity) -> Result<Vec<u8>, IdentityError> {
    let mut encoded = Vec::with_capacity(HEADER_LENGTH);
    encoded.extend_from_slice(MAGIC);
    encoded.extend_from_slice(&VERSION.to_le_bytes());
    bincode::serde::encode_into_std_write(identity, &mut encoded, bincode::config::standard())
        .map_err(IdentityError::Encode)?;
    Ok(encoded)
}

pub(crate) fn decode_identity(bytes: &[u8]) -> Result<StoreIdentity, IdentityError> {
    if bytes.len() < HEADER_LENGTH {
        return Err(IdentityError::Format {
            reason: "truncated header",
        });
    }
    if &bytes[..MAGIC.len()] != MAGIC {
        return Err(IdentityError::Format {
            reason: "invalid magic",
        });
    }
    let version = u32::from_le_bytes([bytes[8], bytes[9], bytes[10], bytes[11]]);
    if version != VERSION {
        return Err(IdentityError::UnsupportedVersion { version });
    }

    let (identity, consumed) =
        bincode::serde::decode_from_slice(&bytes[HEADER_LENGTH..], bincode::config::standard())
            .map_err(IdentityError::Decode)?;
    if consumed != bytes.len() - HEADER_LENGTH {
        return Err(IdentityError::Format {
            reason: "trailing payload bytes",
        });
    }
    Ok(identity)
}

pub(crate) fn load_identity(data_dir: &Path) -> Result<Option<StoreIdentity>, IdentityError> {
    let path = data_dir.join(IDENTITY_FILE);
    match fs::symlink_metadata(&path) {
        Ok(_) => {}
        Err(source) if source.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(source) => return Err(io_error(&path, source)),
    }
    let bytes = fs::read(&path).map_err(|source| io_error(&path, source))?;
    decode_identity(&bytes).map(Some)
}

pub(crate) fn persist_identity(
    data_dir: &Path,
    identity: &StoreIdentity,
) -> Result<(), IdentityError> {
    let encoded = encode_identity(identity)?;
    let directory = if data_dir.as_os_str().is_empty() {
        Path::new(".")
    } else {
        data_dir
    };
    ensure_directory(directory)?;

    let temp_path = directory.join(TEMP_FILE);
    let final_path = directory.join(IDENTITY_FILE);
    let mut file = OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(true)
        .open(&temp_path)
        .map_err(|source| io_error(&temp_path, source))?;
    file.write_all(&encoded)
        .map_err(|source| io_error(&temp_path, source))?;
    file.sync_all()
        .map_err(|source| io_error(&temp_path, source))?;
    drop(file);
    fs::rename(&temp_path, &final_path).map_err(|source| IdentityError::Rename {
        from: temp_path,
        to: final_path,
        source,
    })?;
    sync_directory(directory)
}

fn ensure_directory(path: &Path) -> Result<(), IdentityError> {
    let mut missing = Vec::new();
    let mut current = path;
    loop {
        match fs::metadata(current) {
            Ok(metadata) if metadata.is_dir() => break,
            Ok(_) => {
                return Err(io_error(
                    current,
                    io::Error::from(io::ErrorKind::NotADirectory),
                ));
            }
            Err(source) if source.kind() == io::ErrorKind::NotFound => {
                missing.push(current.to_path_buf());
            }
            Err(source) => return Err(io_error(current, source)),
        }
        current = parent_directory(current);
    }
    for directory in missing.iter().rev() {
        fs::create_dir(directory).map_err(|source| io_error(directory, source))?;
    }
    for directory in missing.iter().rev() {
        sync_directory(parent_directory(directory))?;
    }
    Ok(())
}

fn parent_directory(path: &Path) -> &Path {
    path.parent()
        .filter(|parent| !parent.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."))
}

fn sync_directory(path: &Path) -> Result<(), IdentityError> {
    fs::File::open(path)
        .and_then(|directory| directory.sync_all())
        .map_err(|source| io_error(path, source))
}

fn io_error(path: &Path, source: io::Error) -> IdentityError {
    IdentityError::Io {
        path: path.to_path_buf(),
        source,
    }
}

#[cfg(test)]
#[path = "../../tests/unit/bootstrap/identity.rs"]
mod tests;
