//! Original crash-recoverable segmented append-only storage engine for Strata.
//!
//! Implements the byte-level formats defined in `docs/storage/FORMAT_SPEC.md`:
//! - Fixed 64-byte versioned segment headers with CRC32C (`format`)
//! - Length-prefixed, CRC32C-verified event record batches (`format`)
//! - Sparse offset (`.oidx`) and timestamp (`.tidx`) indexes (`index`)
//! - Atomic segment manifests (`manifest`)
//! - Segmented append-only partition event log with rotation and indexed reads (`segment`)
//! - Crash recovery, index reconstruction, and read-only offline inspection (`recovery`)
//! - Safe time- and size-based segment retention (`retention`)

pub mod error;
pub mod format;
pub mod index;
pub mod manifest;
pub mod recovery;
pub mod retention;
pub mod segment;

pub use error::{StorageError, StorageResult};
pub use format::{
    CompressionCodec, EventRecord, RecordBatch, SEGMENT_HEADER_LEN, SegmentHeader, SegmentKind,
};
pub use index::{OffsetIndex, OffsetIndexEntry, TimestampIndex, TimestampIndexEntry};
pub use manifest::{PartitionManifest, SegmentMeta};
pub use recovery::{
    IndexHealth, PartitionInspectionReport, RecoveryReport, SegmentHealth, SegmentInspection,
    inspect_partition_readonly, recover_partition,
};
pub use retention::{RetentionPolicy, RetentionReport, apply_retention};
pub use segment::{PartitionLog, PartitionLogConfig};
