//! Crash recovery, index reconstruction, and offline read-only storage inspection.

use std::fs::{self, File, OpenOptions};
use std::io::Read;
use std::path::Path;

use strata_core::EventOffset;

use crate::error::{StorageError, StorageResult};
use crate::format::{RecordBatch, SEGMENT_HEADER_LEN, SegmentHeader};
use crate::index::{OffsetIndex, TimestampIndex};
use crate::manifest::{PartitionManifest, SegmentMeta};
use crate::segment::{PartitionLogConfig, oidx_path, seg_path, tidx_path};

/// Summary of actions taken while recovering a partition directory on startup.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct RecoveryReport {
    /// Number of leftover `manifest.bin.tmp.*` files removed.
    pub cleaned_temp_manifests: usize,
    /// Total unacknowledged torn trailing bytes truncated from the active segment.
    pub truncated_tail_bytes: u64,
    /// Number of segments whose `.oidx`/`.tidx` indexes were missing or corrupted and rebuilt.
    pub rebuilt_indexes: usize,
    /// Total segments verified intact.
    pub verified_segments: usize,
}

/// Integrity status of a single `.seg` file returned by offline inspection.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SegmentHealth {
    /// Header and all record batches verified with valid CRC32C checksums.
    Healthy,
    /// Active segment contains unacknowledged trailing bytes beyond the last committed offset.
    TornTail {
        /// Number of trailing unacknowledged bytes.
        trailing_bytes: u64,
    },
    /// Corruption detected inside previously committed/acknowledged records.
    CorruptedCommitted {
        /// Byte offset inside `.seg` where corruption begins.
        byte_offset: u64,
        /// Human-readable cause.
        reason: String,
    },
}

/// Health status of a segment's derived sparse indexes (`.oidx` / `.tidx`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IndexHealth {
    /// Both `.oidx` and `.tidx` decoded cleanly with valid CRC32C headers.
    Valid,
    /// One or both index files are missing or failed validation (reconstructible from `.seg`).
    MissingOrCorrupted,
}

/// Read-only inspection summary for a single segment.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SegmentInspection {
    /// Segment base offset.
    pub base_offset: EventOffset,
    /// Highest committed offset recorded in manifest.
    pub max_offset: Option<EventOffset>,
    /// Whether the segment is sealed.
    pub sealed: bool,
    /// Physical `.seg` size in bytes on disk.
    pub size_bytes: u64,
    /// Count of valid decoded batches.
    pub batch_count: usize,
    /// Integrity status of the `.seg` file.
    pub health: SegmentHealth,
    /// Integrity status of `.oidx` and `.tidx`.
    pub index_health: IndexHealth,
}

/// Complete offline read-only inspection report for a partition directory.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PartitionInspectionReport {
    /// Manifest generation number.
    pub manifest_generation: u64,
    /// Next logical offset recorded in manifest.
    pub next_logical_offset: EventOffset,
    /// Current retention floor offset.
    pub retention_floor_offset: EventOffset,
    /// Total `.seg` bytes across all manifest segments.
    pub total_segment_bytes: u64,
    /// Per-segment inspection details.
    pub segments: Vec<SegmentInspection>,
}

impl PartitionInspectionReport {
    /// Returns `true` if every segment is `Healthy` and every index is `Valid`.
    #[must_use]
    pub fn is_fully_healthy(&self) -> bool {
        self.segments
            .iter()
            .all(|s| s.health == SegmentHealth::Healthy && s.index_health == IndexHealth::Valid)
    }
}

/// Performs read-only offline inspection and CRC32C verification of a partition directory.
///
/// Guaranteed never to modify, truncate, or delete any file on disk.
pub fn inspect_partition_readonly(
    dir: &Path,
    cfg: PartitionLogConfig,
) -> StorageResult<PartitionInspectionReport> {
    let manifest = PartitionManifest::read_from_dir(dir)?;
    let mut segments = Vec::with_capacity(manifest.segments.len());
    let mut total_segment_bytes = 0u64;

    for seg in &manifest.segments {
        let outcome = scan_segment_readonly(dir, *seg, cfg)?;
        total_segment_bytes = total_segment_bytes.saturating_add(outcome.size_bytes);
        let index_health = check_index_health(dir, seg.base_offset);
        segments.push(SegmentInspection {
            base_offset: seg.base_offset,
            max_offset: seg.max_offset,
            sealed: seg.sealed,
            size_bytes: outcome.size_bytes,
            batch_count: outcome.batch_count,
            health: outcome.health,
            index_health,
        });
    }

    Ok(PartitionInspectionReport {
        manifest_generation: manifest.generation,
        next_logical_offset: manifest.next_logical_offset,
        retention_floor_offset: manifest.retention_floor_offset,
        total_segment_bytes,
        segments,
    })
}

/// Recovers a partition directory after an unexpected crash.
///
/// - Cleans leftover `manifest.bin.tmp.*` files.
/// - Truncates unacknowledged torn trailing bytes on the active segment.
/// - Fails safely with [`StorageError::CorruptedCommittedData`] if committed data is corrupted.
/// - Deterministically rebuilds missing or damaged `.oidx` and `.tidx` files from `.seg`.
pub fn recover_partition(dir: &Path, cfg: PartitionLogConfig) -> StorageResult<RecoveryReport> {
    let mut report = RecoveryReport {
        cleaned_temp_manifests: cleanup_temp_manifests(dir)?,
        ..RecoveryReport::default()
    };

    let manifest = PartitionManifest::read_from_dir(dir)?;

    for seg in &manifest.segments {
        let outcome = scan_segment_readonly(dir, *seg, cfg)?;
        match outcome.health {
            SegmentHealth::Healthy => {}
            SegmentHealth::TornTail { trailing_bytes } => {
                let path = seg_path(dir, seg.base_offset);
                let file = OpenOptions::new().write(true).open(&path)?;
                file.set_len(outcome.valid_end_pos)?;
                file.sync_all()?;
                report.truncated_tail_bytes =
                    report.truncated_tail_bytes.saturating_add(trailing_bytes);
            }
            SegmentHealth::CorruptedCommitted {
                byte_offset,
                reason,
            } => {
                return Err(StorageError::CorruptedCommittedData {
                    segment_base_offset: seg.base_offset.as_u64(),
                    byte_offset,
                    detail: reason,
                });
            }
        }

        let needs_rebuild = check_index_health(dir, seg.base_offset) != IndexHealth::Valid
            || matches!(outcome.health, SegmentHealth::TornTail { .. });
        if needs_rebuild {
            outcome
                .rebuilt_oidx
                .write_to_file(&oidx_path(dir, seg.base_offset), true)?;
            outcome
                .rebuilt_tidx
                .write_to_file(&tidx_path(dir, seg.base_offset), true)?;
            report.rebuilt_indexes += 1;
        }
        report.verified_segments += 1;
    }

    Ok(report)
}

struct ScanOutcome {
    size_bytes: u64,
    valid_end_pos: u64,
    batch_count: usize,
    health: SegmentHealth,
    rebuilt_oidx: OffsetIndex,
    rebuilt_tidx: TimestampIndex,
}

fn corrupted_header_outcome(size_bytes: u64, reason: String) -> ScanOutcome {
    ScanOutcome {
        size_bytes,
        valid_end_pos: 0,
        batch_count: 0,
        health: SegmentHealth::CorruptedCommitted {
            byte_offset: 0,
            reason,
        },
        rebuilt_oidx: OffsetIndex::new(),
        rebuilt_tidx: TimestampIndex::new(),
    }
}

fn scan_segment_readonly(
    dir: &Path,
    seg: SegmentMeta,
    cfg: PartitionLogConfig,
) -> StorageResult<ScanOutcome> {
    let mut bytes = Vec::new();
    File::open(seg_path(dir, seg.base_offset))?.read_to_end(&mut bytes)?;

    let size_bytes = u64::try_from(bytes.len())
        .map_err(|_| StorageError::InvalidFormat("segment file size overflow".to_owned()))?;
    if bytes.len() < SEGMENT_HEADER_LEN {
        return Ok(corrupted_header_outcome(
            size_bytes,
            "segment header truncated".to_owned(),
        ));
    }
    if let Err(err) = SegmentHeader::decode(&bytes[..SEGMENT_HEADER_LEN]) {
        return Ok(corrupted_header_outcome(size_bytes, err.to_string()));
    }

    scan_segment_frames(&bytes, size_bytes, seg, cfg)
}

fn scan_segment_frames(
    bytes: &[u8],
    size_bytes: u64,
    seg: SegmentMeta,
    cfg: PartitionLogConfig,
) -> StorageResult<ScanOutcome> {
    let mut pos = SEGMENT_HEADER_LEN;
    let mut batch_count = 0usize;
    let mut highest_seen: Option<EventOffset> = None;
    let mut oidx = OffsetIndex::new();
    let mut tidx = TimestampIndex::new();
    let mut bytes_since_index = 0u64;
    let mut max_ts = 0i64;

    while pos < bytes.len() {
        match RecordBatch::decode_frame(
            &bytes[pos..],
            cfg.max_frame_bytes,
            cfg.max_decompressed_bytes,
        ) {
            Ok((batch, consumed)) => {
                max_ts = max_ts.max(batch.broker_timestamp_ms);
                if oidx.entries().is_empty()
                    || bytes_since_index >= u64::from(cfg.index_interval_bytes)
                {
                    let rel = u32::try_from(
                        batch
                            .base_offset
                            .as_u64()
                            .saturating_sub(seg.base_offset.as_u64()),
                    )
                    .map_err(|_| {
                        StorageError::InvalidFormat("relative offset overflow".to_owned())
                    })?;
                    let pos_u64 = u64::try_from(pos).map_err(|_| {
                        StorageError::InvalidFormat("physical position overflow".to_owned())
                    })?;
                    oidx.push(rel, pos_u64)?;
                    tidx.push(max_ts, rel)?;
                    bytes_since_index = 0;
                }
                highest_seen = batch.max_offset();
                batch_count += 1;
                pos += consumed;
                bytes_since_index = bytes_since_index
                    .saturating_add(u64::try_from(consumed).unwrap_or(u64::MAX));
            }
            Err(err) => {
                let pos_u64 = u64::try_from(pos).unwrap_or(u64::MAX);
                let health = classify_decode_failure(seg, highest_seen, size_bytes, pos_u64, &err);
                return Ok(ScanOutcome {
                    size_bytes,
                    valid_end_pos: pos_u64,
                    batch_count,
                    health,
                    rebuilt_oidx: oidx,
                    rebuilt_tidx: tidx,
                });
            }
        }
    }

    let health = if let Some(committed_max) = seg.max_offset
        && highest_seen.is_none_or(|seen| seen < committed_max)
    {
        SegmentHealth::CorruptedCommitted {
            byte_offset: size_bytes,
            reason: format!("segment ended before manifest committed max_offset {committed_max}"),
        }
    } else {
        SegmentHealth::Healthy
    };

    Ok(ScanOutcome {
        size_bytes,
        valid_end_pos: size_bytes,
        batch_count,
        health,
        rebuilt_oidx: oidx,
        rebuilt_tidx: tidx,
    })
}

fn classify_decode_failure(
    seg: SegmentMeta,
    highest_seen: Option<EventOffset>,
    size_bytes: u64,
    pos_u64: u64,
    err: &StorageError,
) -> SegmentHealth {
    let committed_intact = match (seg.max_offset, highest_seen) {
        (None, _) => true,
        (Some(committed_max), Some(seen_max)) => seen_max >= committed_max,
        (Some(_), None) => false,
    };
    if !seg.sealed && committed_intact {
        SegmentHealth::TornTail {
            trailing_bytes: size_bytes.saturating_sub(pos_u64),
        }
    } else {
        SegmentHealth::CorruptedCommitted {
            byte_offset: pos_u64,
            reason: err.to_string(),
        }
    }
}

fn check_index_health(dir: &Path, base_offset: EventOffset) -> IndexHealth {
    let oidx_ok = OffsetIndex::read_from_file(&oidx_path(dir, base_offset)).is_ok();
    let tidx_ok = TimestampIndex::read_from_file(&tidx_path(dir, base_offset)).is_ok();
    if oidx_ok && tidx_ok {
        IndexHealth::Valid
    } else {
        IndexHealth::MissingOrCorrupted
    }
}

fn cleanup_temp_manifests(dir: &Path) -> StorageResult<usize> {
    let mut cleaned = 0usize;
    for entry in fs::read_dir(dir)? {
        let entry = entry?;
        if let Some(name) = entry.file_name().to_str()
            && name.starts_with("manifest.bin.tmp.")
        {
            fs::remove_file(entry.path())?;
            cleaned += 1;
        }
    }
    Ok(cleaned)
}

#[cfg(test)]
mod tests {
    use std::io::Write;

    use bytes::Bytes;
    use strata_core::{
        ClusterId, PartitionId, ProducerEpoch, ProducerId, RaftLogIndex, TopicId,
    };
    use strata_testkit::TestWorkspace;

    use super::*;
    use crate::format::{CompressionCodec, EventRecord};
    use crate::segment::PartitionLog;

    fn test_cfg() -> PartitionLogConfig {
        PartitionLogConfig {
            cluster_id: ClusterId::new(),
            topic_id: TopicId::new(),
            partition_id: PartitionId::new(0),
            segment_max_bytes: 4096,
            index_interval_bytes: 64,
            max_frame_bytes: 1024 * 1024,
            max_decompressed_bytes: 1024 * 1024,
        }
    }

    fn make_batch(offset: u64) -> RecordBatch {
        RecordBatch {
            base_offset: EventOffset::new(offset),
            raft_log_index: RaftLogIndex::new(offset + 1),
            raft_term: 1,
            broker_timestamp_ms: 1_700_000_000_000 + i64::try_from(offset).unwrap() * 1000,
            producer_id: ProducerId::new(1),
            producer_epoch: ProducerEpoch::new(0),
            base_sequence: u32::try_from(offset).unwrap(),
            compression: CompressionCodec::None,
            records: vec![EventRecord {
                offset_delta: 0,
                timestamp_delta_ms: 0,
                key: Bytes::from(format!("key-{offset}")),
                headers: Vec::new(),
                value: Bytes::from_static(b"telemetry-payload-bytes"),
            }],
        }
    }

    #[test]
    fn recovers_torn_tail_rebuilds_missing_indexes_and_cleans_temp_manifests() {
        let ws = TestWorkspace::new("recovery-torn").unwrap();
        let cfg = test_cfg();

        {
            let mut log = PartitionLog::open(ws.path(), cfg).unwrap();
            for i in 0..4u64 {
                log.append_batch(&make_batch(i), true).unwrap();
            }
        }

        // Simulate an interrupted unacknowledged write at the tail of segment 0.
        {
            let mut f = OpenOptions::new()
                .append(true)
                .open(seg_path(ws.path(), EventOffset::ZERO))
                .unwrap();
            f.write_all(&[0xDE, 0xAD, 0xBE, 0xEF, 0x01, 0x02]).unwrap();
        }
        // Delete derived indexes and plant a leftover temp manifest.
        fs::remove_file(oidx_path(ws.path(), EventOffset::ZERO)).unwrap();
        fs::remove_file(tidx_path(ws.path(), EventOffset::ZERO)).unwrap();
        fs::write(ws.path().join("manifest.bin.tmp.999"), b"partial").unwrap();

        // Offline inspection detects torn tail + missing index without modifying disk.
        let before = inspect_partition_readonly(ws.path(), cfg).unwrap();
        assert!(!before.is_fully_healthy());
        assert_eq!(
            before.segments[0].health,
            SegmentHealth::TornTail { trailing_bytes: 6 }
        );
        assert_eq!(
            before.segments[0].index_health,
            IndexHealth::MissingOrCorrupted
        );

        // Recovery truncates torn tail, cleans temp manifest, and rebuilds indexes.
        let report = recover_partition(ws.path(), cfg).unwrap();
        assert_eq!(report.cleaned_temp_manifests, 1);
        assert_eq!(report.truncated_tail_bytes, 6);
        assert_eq!(report.rebuilt_indexes, 1);

        let after = inspect_partition_readonly(ws.path(), cfg).unwrap();
        assert!(after.is_fully_healthy());

        let log = PartitionLog::open(ws.path(), cfg).unwrap();
        let batches = log.read_from(EventOffset::ZERO, 10).unwrap();
        assert_eq!(batches.len(), 4);
    }

    #[test]
    fn refuses_to_silently_truncate_committed_corruption() {
        let ws = TestWorkspace::new("recovery-corrupt").unwrap();
        let cfg = test_cfg();

        {
            let mut log = PartitionLog::open(ws.path(), cfg).unwrap();
            log.append_batch(&make_batch(0), true).unwrap();
            log.append_batch(&make_batch(1), true).unwrap();
        }

        // Corrupt a byte inside the first committed batch payload.
        let path = seg_path(ws.path(), EventOffset::ZERO);
        let mut bytes = fs::read(&path).unwrap();
        bytes[SEGMENT_HEADER_LEN + 12] ^= 0xFF;
        fs::write(&path, &bytes).unwrap();

        let err = recover_partition(ws.path(), cfg).unwrap_err();
        assert!(matches!(err, StorageError::CorruptedCommittedData { .. }));
    }
}
