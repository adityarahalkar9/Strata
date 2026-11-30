//! Safe time-based and size-based segment retention.

use std::fs;

use strata_core::EventOffset;

use crate::error::StorageResult;
use crate::segment::{PartitionLog, oidx_path, seg_path, tidx_path};

/// Retention limits governing when sealed segments become eligible for deletion.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct RetentionPolicy {
    /// Maximum age in milliseconds (`now_ms - seg.max_timestamp_ms > max_age_ms`).
    pub max_age_ms: Option<i64>,
    /// Maximum total bytes across all `.seg` files in the partition.
    pub max_bytes: Option<u64>,
}

/// Summary of a retention pass.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct RetentionReport {
    /// Number of sealed segments deleted.
    pub deleted_segments: usize,
    /// Total `.seg` bytes reclaimed from disk.
    pub reclaimed_bytes: u64,
    /// Updated `retention_floor_offset` persisted in `manifest.bin`.
    pub new_retention_floor_offset: EventOffset,
}

/// Evaluates `policy` against sealed segments in `log`, atomically updates `manifest.bin`
/// first, and then deletes the unreferenced segment and index files.
///
/// The active (unsealed) segment is never deleted.
pub fn apply_retention(
    log: &mut PartitionLog,
    policy: RetentionPolicy,
    now_ms: i64,
) -> StorageResult<RetentionReport> {
    let dir = log.dir().to_path_buf();
    let segments = log.manifest().segments.clone();
    if segments.len() <= 1 {
        return Ok(RetentionReport {
            deleted_segments: 0,
            reclaimed_bytes: 0,
            new_retention_floor_offset: log.manifest().retention_floor_offset,
        });
    }

    // Compute per-segment sizes on disk.
    let mut seg_sizes = Vec::with_capacity(segments.len());
    let mut total_bytes = 0u64;
    for seg in &segments {
        let len = fs::metadata(seg_path(&dir, seg.base_offset)).map_or(0, |m| m.len());
        seg_sizes.push(len);
        total_bytes = total_bytes.saturating_add(len);
    }

    // Mark eligible oldest sealed segments (never touch the last/active segment).
    let mut delete_count = 0usize;
    let mut reclaimed_bytes = 0u64;
    for (idx, seg) in segments.iter().enumerate() {
        if !seg.sealed || idx + 1 == segments.len() {
            break;
        }
        let expired_by_age = policy
            .max_age_ms
            .is_some_and(|max_age| now_ms.saturating_sub(seg.max_timestamp_ms) > max_age);
        let exceeds_size = policy.max_bytes.is_some_and(|limit| total_bytes > limit);

        if expired_by_age || exceeds_size {
            delete_count += 1;
            let sz = seg_sizes[idx];
            total_bytes = total_bytes.saturating_sub(sz);
            reclaimed_bytes = reclaimed_bytes.saturating_add(sz);
        } else {
            break;
        }
    }

    if delete_count == 0 {
        return Ok(RetentionReport {
            deleted_segments: 0,
            reclaimed_bytes: 0,
            new_retention_floor_offset: log.manifest().retention_floor_offset,
        });
    }

    let to_delete: Vec<EventOffset> = segments[..delete_count]
        .iter()
        .map(|s| s.base_offset)
        .collect();
    let new_floor = segments[delete_count].base_offset;

    // Step 1: Atomically persist updated manifest BEFORE unlinking files.
    {
        let manifest = log.manifest_mut();
        manifest.segments.drain(..delete_count);
        manifest.retention_floor_offset = new_floor;
        manifest.write_atomic(&dir)?;
    }

    // Step 2: Unlink now-unreferenced segment and index files.
    for base in to_delete {
        let _ = fs::remove_file(seg_path(&dir, base));
        let _ = fs::remove_file(oidx_path(&dir, base));
        let _ = fs::remove_file(tidx_path(&dir, base));
    }

    Ok(RetentionReport {
        deleted_segments: delete_count,
        reclaimed_bytes,
        new_retention_floor_offset: new_floor,
    })
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;
    use strata_core::{
        ClusterId, PartitionId, ProducerEpoch, ProducerId, RaftLogIndex, TopicId,
    };
    use strata_testkit::TestWorkspace;

    use super::*;
    use crate::format::{CompressionCodec, EventRecord, RecordBatch};
    use crate::segment::PartitionLogConfig;

    #[test]
    fn size_and_time_retention_removes_sealed_segments_safely() {
        let ws = TestWorkspace::new("retention").unwrap();
        let cfg = PartitionLogConfig {
            cluster_id: ClusterId::new(),
            topic_id: TopicId::new(),
            partition_id: PartitionId::new(0),
            segment_max_bytes: 320,
            index_interval_bytes: 64,
            max_frame_bytes: 1024 * 1024,
            max_decompressed_bytes: 1024 * 1024,
        };

        let mut log = PartitionLog::open(ws.path(), cfg).unwrap();
        for i in 0..8u64 {
            let batch = RecordBatch {
                base_offset: EventOffset::new(i),
                raft_log_index: RaftLogIndex::new(i + 1),
                raft_term: 1,
                broker_timestamp_ms: 1_000_000 + i64::try_from(i).unwrap() * 10_000,
                producer_id: ProducerId::new(1),
                producer_epoch: ProducerEpoch::new(0),
                base_sequence: u32::try_from(i).unwrap(),
                compression: CompressionCodec::None,
                records: vec![EventRecord {
                    offset_delta: 0,
                    timestamp_delta_ms: 0,
                    key: Bytes::from_static(b"k"),
                    headers: Vec::new(),
                    value: Bytes::from(vec![b'v'; 120]),
                }],
            };
            log.append_batch(&batch, true).unwrap();
        }

        let initial_segments = log.manifest().segments.len();
        assert!(initial_segments >= 4);

        let report = apply_retention(
            &mut log,
            RetentionPolicy {
                max_age_ms: Some(30_000),
                max_bytes: None,
            },
            1_070_000,
        )
        .unwrap();

        assert!(report.deleted_segments >= 1);
        assert!(report.reclaimed_bytes > 0);
        assert!(log.manifest().segments.len() < initial_segments);
        assert!(report.new_retention_floor_offset > EventOffset::ZERO);

        // Remaining events from the new retention floor are still readable.
        let remaining = log
            .read_from(report.new_retention_floor_offset, 20)
            .unwrap();
        assert_ne!(remaining.len(), 0);
        assert_eq!(remaining[0].base_offset, report.new_retention_floor_offset);
    }
}
