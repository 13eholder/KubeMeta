use std::io::{self, Read as _, Seek as _, SeekFrom, Write as _};

use bincode::config::standard;
use openraft::SnapshotMeta;
use serde::{Deserialize, Serialize};

use super::{Node, NodeId};
use crate::command::KeyValue;

#[derive(Serialize, Deserialize)]
pub(in crate::raft) struct SnapshotDataMeta {
    pub(in crate::raft) snapshot_meta: SnapshotMeta<NodeId, Node>,
    pub(in crate::raft) region_id: u64,
    pub(in crate::raft) watermark: i64,
}

#[derive(Serialize, Deserialize)]
pub(in crate::raft) struct SnapshotData {
    pub(in crate::raft) meta: SnapshotDataMeta,
    pub(in crate::raft) records: Vec<KeyValue>,
}

pub(in crate::raft) fn validate_meta(
    actual: &SnapshotDataMeta,
    meta: &SnapshotMeta<NodeId, Node>,
    region_id: u64,
) -> Result<(), String> {
    if actual.region_id != region_id {
        return Err(format!(
            "snapshot region {} does not match local region {region_id}",
            actual.region_id
        ));
    }
    if actual.snapshot_meta != *meta {
        return Err("snapshot payload metadata does not match OpenRaft metadata".to_string());
    }
    Ok(())
}

struct CrcWriter<W> {
    inner: W,
    hasher: crc32fast::Hasher,
}

impl<W> CrcWriter<W> {
    fn new(inner: W) -> Self {
        Self {
            inner,
            hasher: crc32fast::Hasher::new(),
        }
    }

    fn finish(self) -> u32 {
        self.hasher.finalize()
    }
}

impl<W: io::Write> io::Write for CrcWriter<W> {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        let written = self.inner.write(buf)?;
        self.hasher.update(&buf[..written]);
        Ok(written)
    }

    fn flush(&mut self) -> io::Result<()> {
        self.inner.flush()
    }
}

struct CrcReader<R> {
    inner: R,
    hasher: crc32fast::Hasher,
}

impl<R> CrcReader<R> {
    fn new(inner: R) -> Self {
        Self {
            inner,
            hasher: crc32fast::Hasher::new(),
        }
    }

    fn finish(self) -> (R, u32) {
        (self.inner, self.hasher.finalize())
    }
}

impl<R: io::Read> io::Read for CrcReader<R> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        let read = self.inner.read(buf)?;
        self.hasher.update(&buf[..read]);
        Ok(read)
    }
}

pub(super) fn read_meta(file: fs_err::File) -> io::Result<SnapshotDataMeta> {
    let mut reader = std::io::BufReader::new(file);
    bincode::serde::decode_from_std_read(&mut reader, standard()).map_err(io::Error::other)
}

pub(in crate::raft) fn encode_payload<I>(
    file: fs_err::File,
    meta: SnapshotDataMeta,
    count: u64,
    records: I,
) -> io::Result<fs_err::File>
where
    I: IntoIterator<Item = KeyValue>,
{
    let mut writer = std::io::BufWriter::new(file);
    let mut hashing = CrcWriter::new(&mut writer);
    bincode::serde::encode_into_std_write(&meta, &mut hashing, standard())
        .map_err(io::Error::other)?;
    bincode::serde::encode_into_std_write(count, &mut hashing, standard())
        .map_err(io::Error::other)?;
    for record in records {
        bincode::serde::encode_into_std_write(&record, &mut hashing, standard())
            .map_err(io::Error::other)?;
    }
    let checksum = hashing.finish();
    writer.write_all(&checksum.to_le_bytes())?;
    writer.into_inner().map_err(|error| error.into_error())
}

pub(in crate::raft) fn decode_payload(
    file: fs_err::File,
) -> io::Result<(SnapshotData, fs_err::File)> {
    let mut file = file;
    let len = file.metadata()?.len();
    if len < 4 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "snapshot file is too short to contain a checksum",
        ));
    }

    file.seek(SeekFrom::End(-4))?;
    let mut checksum = [0u8; 4];
    file.read_exact(&mut checksum)?;
    let expected = u32::from_le_bytes(checksum);
    file.seek(SeekFrom::Start(0))?;

    let mut reader = std::io::BufReader::new(CrcReader::new(file.take(len - 4)));
    let meta =
        bincode::serde::decode_from_std_read(&mut reader, standard()).map_err(io::Error::other)?;
    let count: u64 =
        bincode::serde::decode_from_std_read(&mut reader, standard()).map_err(io::Error::other)?;
    let count = usize::try_from(count).map_err(|_| {
        io::Error::new(
            io::ErrorKind::InvalidData,
            "snapshot record count is not representable",
        )
    })?;
    let mut records = Vec::new();
    for _ in 0..count {
        let record = bincode::serde::decode_from_std_read(&mut reader, standard())
            .map_err(io::Error::other)?;
        records.push(record);
    }

    let mut trailing = [0u8; 8192];
    if reader.read(&mut trailing)? != 0 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "trailing bytes after snapshot payload",
        ));
    }

    let (reader, actual) = reader.into_inner().finish();
    if actual != expected {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("snapshot checksum mismatch: expected {expected:#010x}, got {actual:#010x}"),
        ));
    }
    Ok((SnapshotData { meta, records }, reader.into_inner()))
}
