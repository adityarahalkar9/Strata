//! Sparse offset (`.oidx`) and timestamp (`.tidx`) indexes (`FORMAT_SPEC.md` v1).

use std::fs::File;
use std::io::{Read, Write};
use std::path::Path;

use crate::error::{StorageError, StorageResult};
use crate::format::STORAGE_FORMAT_VERSION;

/// Fixed 16-byte header length for `.oidx` and `.tidx` files.
pub const INDEX_HEADER_LEN: usize = 16;

/// Magic identifier for sparse offset index files (`.oidx`).
pub const OFFSET_INDEX_MAGIC: [u8; 8] = *b"STRATAOI";

/// Magic identifier for sparse timestamp index files (`.tidx`).
pub const TIMESTAMP_INDEX_MAGIC: [u8; 8] = *b"STRATATI";

/// Fixed byte length of a single `.oidx` entry (`relative_offset: u32` + `physical_position: u64`).
pub const OFFSET_ENTRY_LEN: usize = 12;

/// Fixed byte length of a single `.tidx` entry (`max_timestamp_ms: i64` + `relative_offset: u32` + `reserved: u32`).
pub const TIMESTAMP_ENTRY_LEN: usize = 16;

/// A single entry in a sparse offset index (`.oidx`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OffsetIndexEntry {
    /// Offset relative to the owning segment's `base_offset`.
    pub relative_offset: u32,
    /// Physical byte position of the batch frame inside the `.seg` file.
    pub physical_position: u64,
}

/// Sparse offset index enabling `O(log N)` seeks into a `.seg` file.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct OffsetIndex {
    entries: Vec<OffsetIndexEntry>,
}

impl OffsetIndex {
    /// Creates an empty `OffsetIndex`.
    #[must_use]
    pub fn new() -> Self {
        Self {
            entries: Vec::new(),
        }
    }

    /// Returns all indexed entries.
    #[must_use]
    pub fn entries(&self) -> &[OffsetIndexEntry] {
        &self.entries
    }

    /// Appends a monotonically non-decreasing entry.
    pub fn push(&mut self, relative_offset: u32, physical_position: u64) -> StorageResult<()> {
        if let Some(last) = self.entries.last()
            && (relative_offset < last.relative_offset
                || physical_position < last.physical_position)
        {
            return Err(StorageError::InvalidFormat(
                "offset index entries must be monotonically non-decreasing".to_owned(),
            ));
        }
        self.entries.push(OffsetIndexEntry {
            relative_offset,
            physical_position,
        });
        Ok(())
    }

    /// Finds the largest indexed physical position whose `relative_offset <= target_relative`.
    #[must_use]
    pub fn lookup(&self, target_relative: u32) -> Option<u64> {
        let idx = self
            .entries
            .partition_point(|e| e.relative_offset <= target_relative);
        if idx == 0 {
            None
        } else {
            Some(self.entries[idx - 1].physical_position)
        }
    }

    /// Encodes the full `.oidx` file (header + entries).
    #[must_use]
    pub fn encode(&self) -> Vec<u8> {
        let mut buf = Vec::with_capacity(INDEX_HEADER_LEN + self.entries.len() * OFFSET_ENTRY_LEN);
        write_index_header(OFFSET_INDEX_MAGIC, &mut buf);
        for entry in &self.entries {
            buf.extend_from_slice(&entry.relative_offset.to_le_bytes());
            buf.extend_from_slice(&entry.physical_position.to_le_bytes());
        }
        buf
    }

    /// Decodes and validates a `.oidx` file buffer.
    pub fn decode(bytes: &[u8]) -> StorageResult<Self> {
        verify_index_header(bytes, OFFSET_INDEX_MAGIC, "offset_index")?;
        let body = &bytes[INDEX_HEADER_LEN..];
        let (chunks, remainder) = body.as_chunks::<OFFSET_ENTRY_LEN>();
        if !remainder.is_empty() {
            return Err(StorageError::Truncated {
                context: "offset_index_entries",
                needed: body.len() + (OFFSET_ENTRY_LEN - remainder.len()),
                available: body.len(),
            });
        }
        let mut index = Self {
            entries: Vec::with_capacity(chunks.len()),
        };
        for chunk in chunks {
            let relative_offset = u32::from_le_bytes([chunk[0], chunk[1], chunk[2], chunk[3]]);
            let physical_position = u64::from_le_bytes([
                chunk[4], chunk[5], chunk[6], chunk[7], chunk[8], chunk[9], chunk[10], chunk[11],
            ]);
            index.push(relative_offset, physical_position)?;
        }
        Ok(index)
    }

    /// Persists the `.oidx` file to disk.
    pub fn write_to_file(&self, path: &Path, sync: bool) -> StorageResult<()> {
        let mut file = File::create(path)?;
        file.write_all(&self.encode())?;
        if sync {
            file.sync_data()?;
        }
        Ok(())
    }

    /// Reads and validates a `.oidx` file from disk.
    pub fn read_from_file(path: &Path) -> StorageResult<Self> {
        let mut buf = Vec::new();
        File::open(path)?.read_to_end(&mut buf)?;
        Self::decode(&buf)
    }
}

/// A single entry in a sparse timestamp index (`.tidx`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TimestampIndexEntry {
    /// Monotonically non-decreasing maximum broker timestamp in UTC epoch milliseconds.
    pub max_timestamp_ms: i64,
    /// Relative offset within the owning segment.
    pub relative_offset: u32,
}

/// Sparse timestamp index enabling `O(log N)` timestamp-based seeks.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct TimestampIndex {
    entries: Vec<TimestampIndexEntry>,
}

impl TimestampIndex {
    /// Creates an empty `TimestampIndex`.
    #[must_use]
    pub fn new() -> Self {
        Self {
            entries: Vec::new(),
        }
    }

    /// Returns all indexed entries.
    #[must_use]
    pub fn entries(&self) -> &[TimestampIndexEntry] {
        &self.entries
    }

    /// Appends an entry while enforcing monotonically non-decreasing `max_timestamp_ms`.
    pub fn push(&mut self, max_timestamp_ms: i64, relative_offset: u32) -> StorageResult<()> {
        if let Some(last) = self.entries.last()
            && (max_timestamp_ms < last.max_timestamp_ms || relative_offset < last.relative_offset)
        {
            return Err(StorageError::InvalidFormat(
                "timestamp index entries must be monotonically non-decreasing".to_owned(),
            ));
        }
        self.entries.push(TimestampIndexEntry {
            max_timestamp_ms,
            relative_offset,
        });
        Ok(())
    }

    /// Finds the first indexed `relative_offset` whose `max_timestamp_ms >= target_ts_ms`.
    #[must_use]
    pub fn lookup_timestamp(&self, target_ts_ms: i64) -> Option<u32> {
        let idx = self
            .entries
            .partition_point(|e| e.max_timestamp_ms < target_ts_ms);
        self.entries.get(idx).map(|e| e.relative_offset)
    }

    /// Encodes the full `.tidx` file (header + entries).
    #[must_use]
    pub fn encode(&self) -> Vec<u8> {
        let mut buf =
            Vec::with_capacity(INDEX_HEADER_LEN + self.entries.len() * TIMESTAMP_ENTRY_LEN);
        write_index_header(TIMESTAMP_INDEX_MAGIC, &mut buf);
        for entry in &self.entries {
            buf.extend_from_slice(&entry.max_timestamp_ms.to_le_bytes());
            buf.extend_from_slice(&entry.relative_offset.to_le_bytes());
            buf.extend_from_slice(&0u32.to_le_bytes());
        }
        buf
    }

    /// Decodes and validates a `.tidx` file buffer.
    pub fn decode(bytes: &[u8]) -> StorageResult<Self> {
        verify_index_header(bytes, TIMESTAMP_INDEX_MAGIC, "timestamp_index")?;
        let body = &bytes[INDEX_HEADER_LEN..];
        let (chunks, remainder) = body.as_chunks::<TIMESTAMP_ENTRY_LEN>();
        if !remainder.is_empty() {
            return Err(StorageError::Truncated {
                context: "timestamp_index_entries",
                needed: body.len() + (TIMESTAMP_ENTRY_LEN - remainder.len()),
                available: body.len(),
            });
        }
        let mut index = Self {
            entries: Vec::with_capacity(chunks.len()),
        };
        for chunk in chunks {
            let max_timestamp_ms = i64::from_le_bytes([
                chunk[0], chunk[1], chunk[2], chunk[3], chunk[4], chunk[5], chunk[6], chunk[7],
            ]);
            let relative_offset = u32::from_le_bytes([chunk[8], chunk[9], chunk[10], chunk[11]]);
            index.push(max_timestamp_ms, relative_offset)?;
        }
        Ok(index)
    }

    /// Persists the `.tidx` file to disk.
    pub fn write_to_file(&self, path: &Path, sync: bool) -> StorageResult<()> {
        let mut file = File::create(path)?;
        file.write_all(&self.encode())?;
        if sync {
            file.sync_data()?;
        }
        Ok(())
    }

    /// Reads and validates a `.tidx` file from disk.
    pub fn read_from_file(path: &Path) -> StorageResult<Self> {
        let mut buf = Vec::new();
        File::open(path)?.read_to_end(&mut buf)?;
        Self::decode(&buf)
    }
}

fn write_index_header(magic: [u8; 8], dst: &mut Vec<u8>) {
    let mut hdr = [0u8; INDEX_HEADER_LEN];
    hdr[0..8].copy_from_slice(&magic);
    hdr[8..10].copy_from_slice(&STORAGE_FORMAT_VERSION.to_le_bytes());
    // Bytes 10..12 reserved zero.
    let crc = crc32c::crc32c(&hdr[0..12]);
    hdr[12..16].copy_from_slice(&crc.to_le_bytes());
    dst.extend_from_slice(&hdr);
}

fn verify_index_header(
    bytes: &[u8],
    expected_magic: [u8; 8],
    context: &'static str,
) -> StorageResult<()> {
    if bytes.len() < INDEX_HEADER_LEN {
        return Err(StorageError::Truncated {
            context,
            needed: INDEX_HEADER_LEN,
            available: bytes.len(),
        });
    }
    let stored_crc = u32::from_le_bytes([bytes[12], bytes[13], bytes[14], bytes[15]]);
    let computed_crc = crc32c::crc32c(&bytes[0..12]);
    if stored_crc != computed_crc {
        return Err(StorageError::ChecksumMismatch {
            context,
            expected: stored_crc,
            actual: computed_crc,
        });
    }
    if bytes[0..8] != expected_magic {
        return Err(StorageError::InvalidMagic { context });
    }
    let version = u16::from_le_bytes([bytes[8], bytes[9]]);
    if version != STORAGE_FORMAT_VERSION {
        return Err(StorageError::UnsupportedVersion {
            context,
            found: version,
            expected: STORAGE_FORMAT_VERSION,
        });
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn offset_index_lookup_and_roundtrip() {
        let mut idx = OffsetIndex::new();
        idx.push(0, 64).unwrap();
        idx.push(10, 4200).unwrap();
        idx.push(25, 9800).unwrap();

        assert_eq!(idx.lookup(0), Some(64));
        assert_eq!(idx.lookup(14), Some(4200));
        assert_eq!(idx.lookup(100), Some(9800));

        let encoded = idx.encode();
        let decoded = OffsetIndex::decode(&encoded).unwrap();
        assert_eq!(decoded, idx);
    }

    #[test]
    fn timestamp_index_lookup_and_roundtrip() {
        let mut idx = TimestampIndex::new();
        idx.push(1000, 0).unwrap();
        idx.push(2000, 10).unwrap();
        idx.push(3000, 20).unwrap();

        assert_eq!(idx.lookup_timestamp(500), Some(0));
        assert_eq!(idx.lookup_timestamp(1500), Some(10));
        assert_eq!(idx.lookup_timestamp(3000), Some(20));
        assert_eq!(idx.lookup_timestamp(4000), None);

        let encoded = idx.encode();
        let decoded = TimestampIndex::decode(&encoded).unwrap();
        assert_eq!(decoded, idx);
    }
}
