//! Segmented append-only partition event log with sparse indexing and automatic rotation.

use std::fs::{self, File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

use strata_core::{ClusterId, EventOffset, PartitionId, TopicId};

use crate::error::{StorageError, StorageResult};
use crate::format::{RecordBatch, SEGMENT_HEADER_LEN, SegmentHeader, SegmentKind};
use crate::index::{OffsetIndex, TimestampIndex};
use crate::manifest::{PartitionManifest, SegmentMeta};

/// Configuration for a single [`PartitionLog`] instance.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PartitionLogConfig {
    /// Owning cluster identifier written into segment headers.
    pub cluster_id: ClusterId,
    /// Immutable owning topic identifier.
    pub topic_id: TopicId,
    /// Zero-based partition index.
    pub partition_id: PartitionId,
    /// Maximum `.seg` file size in bytes before rotating to a new segment.
    pub segment_max_bytes: u64,
    /// Minimum bytes appended between sparse `.oidx` / `.tidx` entries.
    pub index_interval_bytes: u32,
    /// Maximum encoded record batch frame size in bytes.
    pub max_frame_bytes: usize,
    /// Maximum decompressed batch payload size in bytes.
    pub max_decompressed_bytes: usize,
}

struct ActiveSegment {
    base_offset: EventOffset,
    file: File,
    size_bytes: u64,
    bytes_since_last_index: u64,
    offset_index: OffsetIndex,
    timestamp_index: TimestampIndex,
    max_timestamp_ms: i64,
}

/// Durable, segmented append-only event log for a single topic partition.
pub struct PartitionLog {
    dir: PathBuf,
    cfg: PartitionLogConfig,
    manifest: PartitionManifest,
    active: ActiveSegment,
}

impl PartitionLog {
    /// Opens an existing partition log directory or initializes a fresh one.
    pub fn open(dir: impl AsRef<Path>, cfg: PartitionLogConfig) -> StorageResult<Self> {
        let dir = dir.as_ref().to_path_buf();
        fs::create_dir_all(&dir)?;

        let manifest_path = dir.join("manifest.bin");
        if manifest_path.exists() {
            let manifest = PartitionManifest::read_from_dir(&dir)?;
            let last_seg = manifest.segments.last().copied().ok_or_else(|| {
                StorageError::InvalidFormat("manifest has no segments".to_owned())
            })?;
            let active =
                open_existing_active(&dir, last_seg.base_offset, last_seg.max_timestamp_ms)?;
            Ok(Self {
                dir,
                cfg,
                manifest,
                active,
            })
        } else {
            let mut manifest = PartitionManifest::new();
            let active = create_segment(&dir, &cfg, EventOffset::ZERO)?;
            manifest.segments.push(SegmentMeta {
                base_offset: EventOffset::ZERO,
                max_offset: None,
                max_timestamp_ms: 0,
                sealed: false,
            });
            manifest.write_atomic(&dir)?;
            Ok(Self {
                dir,
                cfg,
                manifest,
                active,
            })
        }
    }

    /// Returns the filesystem directory backing this partition log.
    #[must_use]
    pub fn dir(&self) -> &Path {
        &self.dir
    }

    /// Returns a read-only view of the current partition manifest.
    #[must_use]
    pub const fn manifest(&self) -> &PartitionManifest {
        &self.manifest
    }

    pub(crate) fn manifest_mut(&mut self) -> &mut PartitionManifest {
        &mut self.manifest
    }

    /// Returns the next logical event offset that will be assigned on append.
    #[must_use]
    pub const fn next_offset(&self) -> EventOffset {
        self.manifest.next_logical_offset
    }

    /// Appends a [`RecordBatch`], rotating the active segment when `segment_max_bytes` is reached.
    ///
    /// Enforces `batch.base_offset == self.next_offset()`. When `sync` is `true`, calls
    /// `sync_data()` on the active segment and persists updated indexes and `manifest.bin`.
    pub fn append_batch(&mut self, batch: &RecordBatch, sync: bool) -> StorageResult<EventOffset> {
        let offsets = self.append_batch_group(std::slice::from_ref(batch), sync)?;
        offsets
            .into_iter()
            .next()
            .ok_or_else(|| StorageError::InvalidFormat("empty group commit result".to_owned()))
    }

    /// Appends one or more contiguous [`RecordBatch`]es and performs a single coalesced
    /// `sync_data()`, index flush, and atomic `manifest.bin` update at the end of the group.
    pub fn append_batch_group(
        &mut self,
        batches: &[RecordBatch],
        sync: bool,
    ) -> StorageResult<Vec<EventOffset>> {
        if batches.is_empty() {
            return Ok(Vec::new());
        }

        let mut max_offsets = Vec::with_capacity(batches.len());
        let mut index_dirty = false;

        for batch in batches {
            let expected = self.manifest.next_logical_offset;
            if batch.base_offset != expected {
                return Err(StorageError::OffsetMismatch {
                    expected: expected.as_u64(),
                    actual: batch.base_offset.as_u64(),
                });
            }
            let max_offset = batch.max_offset().ok_or_else(|| {
                StorageError::InvalidFormat("cannot append empty record batch".to_owned())
            })?;
            let next_offset = max_offset.checked_add(1).ok_or_else(|| {
                StorageError::InvalidFormat("logical event offset overflow".to_owned())
            })?;

            let frame = batch.encode_frame(self.cfg.max_frame_bytes)?;
            let frame_len = u64::try_from(frame.len())
                .map_err(|_| StorageError::InvalidFormat("frame length overflow".to_owned()))?;

            let active_has_records = self
                .manifest
                .segments
                .last()
                .and_then(|s| s.max_offset)
                .is_some();
            if active_has_records
                && self.active.size_bytes.saturating_add(frame_len) > self.cfg.segment_max_bytes
            {
                self.rotate_segment(expected, sync)?;
                index_dirty = false;
            }

            let physical_pos = self.active.size_bytes;
            self.active.file.write_all(&frame)?;

            self.active.size_bytes = self.active.size_bytes.saturating_add(frame_len);
            self.active.bytes_since_last_index =
                self.active.bytes_since_last_index.saturating_add(frame_len);
            self.active.max_timestamp_ms =
                self.active.max_timestamp_ms.max(batch.broker_timestamp_ms);

            let should_index = self.active.offset_index.entries().is_empty()
                || self.active.bytes_since_last_index >= u64::from(self.cfg.index_interval_bytes);
            if should_index {
                let rel_u64 = batch
                    .base_offset
                    .as_u64()
                    .saturating_sub(self.active.base_offset.as_u64());
                let rel = u32::try_from(rel_u64).map_err(|_| {
                    StorageError::InvalidFormat(
                        "segment relative offset exceeds u32::MAX".to_owned(),
                    )
                })?;
                self.active.offset_index.push(rel, physical_pos)?;
                self.active
                    .timestamp_index
                    .push(self.active.max_timestamp_ms, rel)?;
                self.active.bytes_since_last_index = 0;
                index_dirty = true;
            }

            if let Some(meta) = self.manifest.segments.last_mut() {
                meta.max_offset = Some(max_offset);
                meta.max_timestamp_ms = self.active.max_timestamp_ms;
            }
            self.manifest.next_logical_offset = next_offset;
            self.manifest.last_applied_raft_index = batch.raft_log_index;
            self.manifest.last_applied_raft_term = batch.raft_term;
            max_offsets.push(max_offset);
        }

        if sync {
            self.active.file.sync_data()?;
        }
        if index_dirty {
            self.flush_active_indexes(sync)?;
        }
        self.manifest.write_atomic(&self.dir)?;

        Ok(max_offsets)
    }

    /// Reads up to `max_batches` record batches starting at or after `start_offset`.
    ///
    /// Uses sparse `.oidx` binary search to seek close to `start_offset` in `O(log N)`.
    pub fn read_from(
        &self,
        start_offset: EventOffset,
        max_batches: usize,
    ) -> StorageResult<Vec<RecordBatch>> {
        if max_batches == 0 || start_offset >= self.manifest.next_logical_offset {
            return Ok(Vec::new());
        }

        let mut results = Vec::new();
        for seg in &self.manifest.segments {
            if let Some(seg_max) = seg.max_offset
                && seg_max < start_offset
            {
                continue;
            }
            let seek_pos = self.lookup_seek_position(seg.base_offset, start_offset)?;
            self.scan_segment(
                seg.base_offset,
                seek_pos,
                |batch| {
                    batch
                        .max_offset()
                        .is_some_and(|max_off| max_off >= start_offset)
                },
                max_batches,
                &mut results,
            )?;
            if results.len() >= max_batches {
                break;
            }
        }
        Ok(results)
    }

    /// Reads up to `max_batches` record batches whose `broker_timestamp_ms >= min_timestamp_ms`.
    pub fn read_by_timestamp(
        &self,
        min_timestamp_ms: i64,
        max_batches: usize,
    ) -> StorageResult<Vec<RecordBatch>> {
        if max_batches == 0 {
            return Ok(Vec::new());
        }

        let mut results = Vec::new();
        for seg in &self.manifest.segments {
            if seg.max_offset.is_none() || seg.max_timestamp_ms < min_timestamp_ms {
                continue;
            }
            let tidx = TimestampIndex::read_from_file(&tidx_path(&self.dir, seg.base_offset))?;
            let seek_pos = if let Some(rel) = tidx.lookup_timestamp(min_timestamp_ms) {
                let target = seg
                    .base_offset
                    .checked_add(u64::from(rel))
                    .unwrap_or(seg.base_offset);
                self.lookup_seek_position(seg.base_offset, target)?
            } else {
                u64::try_from(SEGMENT_HEADER_LEN).unwrap_or(64)
            };

            self.scan_segment(
                seg.base_offset,
                seek_pos,
                |batch| batch.broker_timestamp_ms >= min_timestamp_ms,
                max_batches,
                &mut results,
            )?;
            if results.len() >= max_batches {
                break;
            }
        }
        Ok(results)
    }

    fn rotate_segment(&mut self, next_base: EventOffset, sync: bool) -> StorageResult<()> {
        self.flush_active_indexes(sync)?;
        if sync {
            self.active.file.sync_all()?;
        }
        if let Some(meta) = self.manifest.segments.last_mut() {
            meta.sealed = true;
        }
        self.active = create_segment(&self.dir, &self.cfg, next_base)?;
        self.manifest.segments.push(SegmentMeta {
            base_offset: next_base,
            max_offset: None,
            max_timestamp_ms: 0,
            sealed: false,
        });
        Ok(())
    }

    fn flush_active_indexes(&self, sync: bool) -> StorageResult<()> {
        self.active
            .offset_index
            .write_to_file(&oidx_path(&self.dir, self.active.base_offset), sync)?;
        self.active
            .timestamp_index
            .write_to_file(&tidx_path(&self.dir, self.active.base_offset), sync)?;
        Ok(())
    }

    fn lookup_seek_position(
        &self,
        seg_base: EventOffset,
        target_offset: EventOffset,
    ) -> StorageResult<u64> {
        let header_end = u64::try_from(SEGMENT_HEADER_LEN).unwrap_or(64);
        if target_offset <= seg_base {
            return Ok(header_end);
        }
        let rel_u64 = target_offset.as_u64().saturating_sub(seg_base.as_u64());
        let Ok(rel) = u32::try_from(rel_u64) else {
            return Ok(header_end);
        };
        let oidx = OffsetIndex::read_from_file(&oidx_path(&self.dir, seg_base))?;
        Ok(oidx.lookup(rel).unwrap_or(header_end).max(header_end))
    }

    fn scan_segment<F>(
        &self,
        seg_base: EventOffset,
        seek_pos: u64,
        predicate: F,
        max_batches: usize,
        out: &mut Vec<RecordBatch>,
    ) -> StorageResult<()>
    where
        F: Fn(&RecordBatch) -> bool,
    {
        let mut file = File::open(seg_path(&self.dir, seg_base))?;
        let mut hdr_bytes = [0u8; SEGMENT_HEADER_LEN];
        file.read_exact(&mut hdr_bytes)?;
        let _hdr = SegmentHeader::decode(&hdr_bytes)?;

        file.seek(SeekFrom::Start(seek_pos))?;
        let mut tail = Vec::new();
        file.read_to_end(&mut tail)?;

        let mut cursor = tail.as_slice();
        while !cursor.is_empty() && out.len() < max_batches {
            let (batch, consumed) = RecordBatch::decode_frame(
                cursor,
                self.cfg.max_frame_bytes,
                self.cfg.max_decompressed_bytes,
            )?;
            cursor = &cursor[consumed..];
            if predicate(&batch) {
                out.push(batch);
            }
        }
        Ok(())
    }
}

fn create_segment(
    dir: &Path,
    cfg: &PartitionLogConfig,
    base_offset: EventOffset,
) -> StorageResult<ActiveSegment> {
    let header = SegmentHeader::new(
        SegmentKind::EventSegment,
        cfg.cluster_id,
        cfg.topic_id.as_uuid(),
        cfg.partition_id,
        base_offset.as_u64(),
    );
    let mut file = OpenOptions::new()
        .create_new(true)
        .write(true)
        .read(true)
        .open(seg_path(dir, base_offset))?;
    file.write_all(&header.encode())?;
    file.sync_data()?;

    let offset_index = OffsetIndex::new();
    let timestamp_index = TimestampIndex::new();
    offset_index.write_to_file(&oidx_path(dir, base_offset), true)?;
    timestamp_index.write_to_file(&tidx_path(dir, base_offset), true)?;

    Ok(ActiveSegment {
        base_offset,
        file,
        size_bytes: u64::try_from(SEGMENT_HEADER_LEN).unwrap_or(64),
        bytes_since_last_index: 0,
        offset_index,
        timestamp_index,
        max_timestamp_ms: 0,
    })
}

fn open_existing_active(
    dir: &Path,
    base_offset: EventOffset,
    max_timestamp_ms: i64,
) -> StorageResult<ActiveSegment> {
    let mut file = OpenOptions::new()
        .read(true)
        .append(true)
        .open(seg_path(dir, base_offset))?;
    let mut hdr_bytes = [0u8; SEGMENT_HEADER_LEN];
    file.read_exact(&mut hdr_bytes)?;
    let _hdr = SegmentHeader::decode(&hdr_bytes)?;
    let size_bytes = file.metadata()?.len();

    let offset_index = OffsetIndex::read_from_file(&oidx_path(dir, base_offset))?;
    let timestamp_index = TimestampIndex::read_from_file(&tidx_path(dir, base_offset))?;

    Ok(ActiveSegment {
        base_offset,
        file,
        size_bytes,
        bytes_since_last_index: 0,
        offset_index,
        timestamp_index,
        max_timestamp_ms,
    })
}

/// Returns the canonical `.seg` path for a given `base_offset`.
#[must_use]
pub fn seg_path(dir: &Path, base_offset: EventOffset) -> PathBuf {
    dir.join(format!("{:020}.seg", base_offset.as_u64()))
}

/// Returns the canonical `.oidx` path for a given `base_offset`.
#[must_use]
pub fn oidx_path(dir: &Path, base_offset: EventOffset) -> PathBuf {
    dir.join(format!("{:020}.oidx", base_offset.as_u64()))
}

/// Returns the canonical `.tidx` path for a given `base_offset`.
#[must_use]
pub fn tidx_path(dir: &Path, base_offset: EventOffset) -> PathBuf {
    dir.join(format!("{:020}.tidx", base_offset.as_u64()))
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;
    use strata_core::{ProducerEpoch, ProducerId, RaftLogIndex};
    use strata_testkit::TestWorkspace;

    use super::*;
    use crate::format::{CompressionCodec, EventRecord};

    fn make_batch(base_offset: u64, ts_ms: i64, payload_len: usize) -> RecordBatch {
        RecordBatch {
            base_offset: EventOffset::new(base_offset),
            raft_log_index: RaftLogIndex::new(base_offset + 1),
            raft_term: 1,
            broker_timestamp_ms: ts_ms,
            producer_id: ProducerId::new(1),
            producer_epoch: ProducerEpoch::new(0),
            base_sequence: u32::try_from(base_offset).unwrap(),
            compression: CompressionCodec::None,
            records: vec![EventRecord {
                offset_delta: 0,
                timestamp_delta_ms: 0,
                key: Bytes::from(format!("k-{base_offset}")),
                headers: Vec::new(),
                value: Bytes::from(vec![b'x'; payload_len]),
            }],
        }
    }

    #[test]
    fn append_rotates_segments_reopens_and_serves_indexed_reads() {
        let ws = TestWorkspace::new("partition-log").unwrap();
        let cfg = PartitionLogConfig {
            cluster_id: ClusterId::new(),
            topic_id: TopicId::new(),
            partition_id: PartitionId::new(0),
            segment_max_bytes: 512,
            index_interval_bytes: 128,
            max_frame_bytes: 1024 * 1024,
            max_decompressed_bytes: 1024 * 1024,
        };

        let mut log = PartitionLog::open(ws.path(), cfg).unwrap();
        for i in 0..10u64 {
            let batch = make_batch(i, 1_700_000_000_000 + i64::try_from(i).unwrap() * 1000, 120);
            let max_off = log.append_batch(&batch, true).unwrap();
            assert_eq!(max_off, EventOffset::new(i));
        }

        // Multiple segments must have been created due to 512-byte rotation threshold.
        assert!(log.manifest().segments.len() >= 3);
        assert_eq!(log.next_offset(), EventOffset::new(10));

        // Reject out-of-order offset append.
        let bad_batch = make_batch(99, 1_700_000_099_000, 16);
        assert!(matches!(
            log.append_batch(&bad_batch, false),
            Err(StorageError::OffsetMismatch {
                expected: 10,
                actual: 99
            })
        ));

        // Drop and reopen from disk to verify persistence and index reads.
        drop(log);
        let reopened = PartitionLog::open(ws.path(), cfg).unwrap();
        assert_eq!(reopened.next_offset(), EventOffset::new(10));

        let fetched = reopened.read_from(EventOffset::new(6), 10).unwrap();
        assert_eq!(fetched.len(), 4);
        assert_eq!(fetched[0].base_offset, EventOffset::new(6));
        assert_eq!(fetched[3].base_offset, EventOffset::new(9));

        let by_ts = reopened.read_by_timestamp(1_700_000_007_500, 10).unwrap();
        assert_eq!(by_ts.len(), 2);
        assert_eq!(by_ts[0].base_offset, EventOffset::new(8));
        assert_eq!(by_ts[1].base_offset, EventOffset::new(9));
    }
}
