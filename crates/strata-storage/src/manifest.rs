//! Atomic partition segment manifest (`manifest.bin`) with CRC32C verification.

use std::fs::{self, File};
use std::io::{Read, Write};
use std::path::Path;

use bytes::{Buf, BufMut, BytesMut};
use strata_core::{EventOffset, RaftLogIndex};

use crate::error::{StorageError, StorageResult};
use crate::format::STORAGE_FORMAT_VERSION;

/// Magic identifier for `manifest.bin`.
pub const MANIFEST_MAGIC: [u8; 8] = *b"STRATAMF";

/// Metadata describing a single `.seg` file tracked in a partition manifest.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SegmentMeta {
    /// First logical event offset stored in this segment.
    pub base_offset: EventOffset,
    /// Highest logical event offset stored in this segment (`None` if empty).
    pub max_offset: Option<EventOffset>,
    /// Maximum broker timestamp in UTC epoch ms (`0` if empty).
    pub max_timestamp_ms: i64,
    /// `true` once the segment has been rotated and is immutable.
    pub sealed: bool,
}

/// Durable checkpoint of active segments, retention floor, and applied Raft progress.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PartitionManifest {
    /// Monotonically increasing manifest generation counter.
    pub generation: u64,
    /// Highest Raft log index materialized into this partition's segments.
    pub last_applied_raft_index: RaftLogIndex,
    /// Raft term corresponding to `last_applied_raft_index`.
    pub last_applied_raft_term: u64,
    /// Next logical event offset to assign on append.
    pub next_logical_offset: EventOffset,
    /// Lowest logical offset not yet eligible/removed by retention.
    pub retention_floor_offset: EventOffset,
    /// Active and sealed segments ordered by ascending `base_offset`.
    pub segments: Vec<SegmentMeta>,
}

impl PartitionManifest {
    /// Creates an initial empty manifest for a newly initialized partition.
    #[must_use]
    pub fn new() -> Self {
        Self {
            generation: 0,
            last_applied_raft_index: RaftLogIndex::new(0),
            last_applied_raft_term: 0,
            next_logical_offset: EventOffset::ZERO,
            retention_floor_offset: EventOffset::ZERO,
            segments: Vec::new(),
        }
    }

    /// Encodes the manifest into a versioned little-endian binary frame with trailing CRC32C.
    pub fn encode(&self) -> StorageResult<Vec<u8>> {
        let seg_count = u32::try_from(self.segments.len()).map_err(|_| {
            StorageError::InvalidFormat("segment count exceeds u32::MAX".to_owned())
        })?;

        let mut buf = BytesMut::with_capacity(64 + self.segments.len() * 32);
        buf.extend_from_slice(&MANIFEST_MAGIC);
        buf.put_u16_le(STORAGE_FORMAT_VERSION);
        buf.put_u16_le(0); // reserved
        buf.put_u64_le(self.generation);
        buf.put_u64_le(self.last_applied_raft_index.as_u64());
        buf.put_u64_le(self.last_applied_raft_term);
        buf.put_u64_le(self.next_logical_offset.as_u64());
        buf.put_u64_le(self.retention_floor_offset.as_u64());
        buf.put_u32_le(seg_count);

        for seg in &self.segments {
            buf.put_u64_le(seg.base_offset.as_u64());
            if let Some(max) = seg.max_offset {
                buf.put_u8(1);
                buf.put_u64_le(max.as_u64());
            } else {
                buf.put_u8(0);
                buf.put_u64_le(0);
            }
            buf.put_i64_le(seg.max_timestamp_ms);
            buf.put_u8(u8::from(seg.sealed));
        }

        let crc = crc32c::crc32c(&buf);
        buf.put_u32_le(crc);
        Ok(buf.to_vec())
    }

    /// Decodes and verifies a binary manifest frame.
    pub fn decode(bytes: &[u8]) -> StorageResult<Self> {
        const MIN_LEN: usize = 8 + 2 + 2 + 8 * 5 + 4 + 4;
        const ENTRY_BYTES: usize = 8 + 1 + 8 + 8 + 1;

        if bytes.len() < MIN_LEN {
            return Err(StorageError::Truncated {
                context: "partition_manifest",
                needed: MIN_LEN,
                available: bytes.len(),
            });
        }

        let split_at = bytes.len() - 4;
        let (body, crc_bytes) = bytes.split_at(split_at);
        let stored_crc =
            u32::from_le_bytes([crc_bytes[0], crc_bytes[1], crc_bytes[2], crc_bytes[3]]);
        let computed_crc = crc32c::crc32c(body);
        if stored_crc != computed_crc {
            return Err(StorageError::ChecksumMismatch {
                context: "partition_manifest",
                expected: stored_crc,
                actual: computed_crc,
            });
        }

        if body[0..8] != MANIFEST_MAGIC {
            return Err(StorageError::InvalidMagic {
                context: "partition_manifest",
            });
        }

        let mut cur = &body[8..];
        let version = cur.get_u16_le();
        if version != STORAGE_FORMAT_VERSION {
            return Err(StorageError::UnsupportedVersion {
                context: "partition_manifest",
                found: version,
                expected: STORAGE_FORMAT_VERSION,
            });
        }
        let _reserved = cur.get_u16_le();
        let generation = cur.get_u64_le();
        let last_applied_raft_index = RaftLogIndex::new(cur.get_u64_le());
        let last_applied_raft_term = cur.get_u64_le();
        let next_logical_offset = EventOffset::new(cur.get_u64_le());
        let retention_floor_offset = EventOffset::new(cur.get_u64_le());
        let seg_count = cur.get_u32_le() as usize;

        let expected_remaining = seg_count.checked_mul(ENTRY_BYTES).ok_or_else(|| {
            StorageError::InvalidFormat("manifest segment size overflow".to_owned())
        })?;
        if cur.len() != expected_remaining {
            return Err(StorageError::Truncated {
                context: "partition_manifest_segments",
                needed: expected_remaining,
                available: cur.len(),
            });
        }

        let mut segments = Vec::with_capacity(seg_count);
        for _ in 0..seg_count {
            let base_offset = EventOffset::new(cur.get_u64_le());
            let has_max = cur.get_u8();
            let raw_max = cur.get_u64_le();
            let max_offset = match has_max {
                0 => None,
                1 => Some(EventOffset::new(raw_max)),
                other => {
                    return Err(StorageError::InvalidFormat(format!(
                        "invalid max_offset presence flag: {other}"
                    )));
                }
            };
            let max_timestamp_ms = cur.get_i64_le();
            let sealed_byte = cur.get_u8();
            let sealed = match sealed_byte {
                0 => false,
                1 => true,
                other => {
                    return Err(StorageError::InvalidFormat(format!(
                        "invalid sealed boolean byte: {other}"
                    )));
                }
            };
            segments.push(SegmentMeta {
                base_offset,
                max_offset,
                max_timestamp_ms,
                sealed,
            });
        }

        Ok(Self {
            generation,
            last_applied_raft_index,
            last_applied_raft_term,
            next_logical_offset,
            retention_floor_offset,
            segments,
        })
    }

    /// Atomically persists `manifest.bin` inside `dir` via write -> `sync_all` -> close -> rename.
    ///
    /// Dropping the temp file handle before renaming ensures compatibility with Windows 11.
    pub fn write_atomic(&mut self, dir: &Path) -> StorageResult<()> {
        self.generation = self.generation.saturating_add(1);
        let encoded = self.encode()?;
        let tmp_path = dir.join(format!("manifest.bin.tmp.{}", self.generation));
        let final_path = dir.join("manifest.bin");

        {
            let mut file = File::create(&tmp_path)?;
            file.write_all(&encoded)?;
            file.sync_all()?;
        }

        fs::rename(&tmp_path, &final_path)?;

        // Best-effort directory sync on platforms that support opening directories for fsync.
        #[cfg(unix)]
        if let Ok(dir_file) = File::open(dir) {
            let _ = dir_file.sync_all();
        }

        Ok(())
    }

    /// Reads and validates `manifest.bin` from `dir`.
    pub fn read_from_dir(dir: &Path) -> StorageResult<Self> {
        let mut buf = Vec::new();
        File::open(dir.join("manifest.bin"))?.read_to_end(&mut buf)?;
        Self::decode(&buf)
    }
}

impl Default for PartitionManifest {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use strata_testkit::TestWorkspace;

    use super::*;

    #[test]
    fn manifest_atomic_write_and_reload() {
        let ws = TestWorkspace::new("manifest").unwrap();
        let mut manifest = PartitionManifest::new();
        manifest.last_applied_raft_index = RaftLogIndex::new(12);
        manifest.last_applied_raft_term = 3;
        manifest.next_logical_offset = EventOffset::new(50);
        manifest.segments.push(SegmentMeta {
            base_offset: EventOffset::ZERO,
            max_offset: Some(EventOffset::new(49)),
            max_timestamp_ms: 1_700_000_000_000,
            sealed: false,
        });

        manifest.write_atomic(ws.path()).unwrap();
        assert_eq!(manifest.generation, 1);

        let loaded = PartitionManifest::read_from_dir(ws.path()).unwrap();
        assert_eq!(loaded, manifest);

        // Second atomic write replaces existing manifest cleanly on Windows and Linux.
        manifest.next_logical_offset = EventOffset::new(75);
        manifest.write_atomic(ws.path()).unwrap();
        assert_eq!(manifest.generation, 2);
        let reloaded = PartitionManifest::read_from_dir(ws.path()).unwrap();
        assert_eq!(reloaded.next_logical_offset, EventOffset::new(75));
    }
}
