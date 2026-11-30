//! Structured error types for Strata's durable storage engine.

use std::io;

use strata_core::{ExplanationReason, OperationalExplanation, StrataError};
use thiserror::Error;

/// Convenience result alias for storage engine operations.
pub type StorageResult<T> = std::result::Result<T, StorageError>;

/// Errors returned by binary storage codecs, indexes, manifests, and segment operations.
#[derive(Debug, Error)]
pub enum StorageError {
    /// File or record header magic bytes did not match the expected format.
    #[error("invalid storage magic in {context}")]
    InvalidMagic {
        /// File or structure being decoded.
        context: &'static str,
    },

    /// On-disk format version is incompatible with this binary.
    #[error("unsupported storage format version {found} in {context} (expected {expected})")]
    UnsupportedVersion {
        /// File or structure being decoded.
        context: &'static str,
        /// Version found on disk.
        found: u16,
        /// Version supported by this binary.
        expected: u16,
    },

    /// CRC32C verification failed, indicating torn or corrupted bytes.
    #[error("checksum mismatch in {context}: expected 0x{expected:08x}, found 0x{actual:08x}")]
    ChecksumMismatch {
        /// File or record context.
        context: &'static str,
        /// Expected CRC32C stored in header/frame.
        expected: u32,
        /// Recomputed CRC32C over bytes.
        actual: u32,
    },

    /// Buffer or file ended before the declared frame or header length.
    #[error("truncated storage data in {context}: needed {needed} bytes, found {available}")]
    Truncated {
        /// File or record context.
        context: &'static str,
        /// Required byte length.
        needed: usize,
        /// Available byte length.
        available: usize,
    },

    /// A frame, batch, or decompressed payload exceeded configured safety bounds.
    #[error("storage size limit exceeded in {context}: {actual} > {limit}")]
    LimitExceeded {
        /// Bound that was exceeded.
        context: &'static str,
        /// Actual or declared size.
        actual: usize,
        /// Configured upper bound.
        limit: usize,
    },

    /// Record or batch violated a structural invariant (e.g., empty batch, bad UTF-8, offset gap).
    #[error("storage invariant violation: {0}")]
    InvalidFormat(String),

    /// Attempted to append a batch whose `base_offset` did not match the expected next offset.
    #[error("offset mismatch: expected next offset {expected}, got {actual}")]
    OffsetMismatch {
        /// Expected monotonic next logical offset.
        expected: u64,
        /// Provided batch base offset.
        actual: u64,
    },

    /// Corruption detected at or below a previously committed/acknowledged logical offset.
    ///
    /// Strata refuses to silently truncate committed records; operators must inspect
    /// via `stratactl storage verify` or recover from a healthy Raft replica.
    #[error(
        "committed corruption in segment {segment_base_offset} at byte {byte_offset}: {detail}"
    )]
    CorruptedCommittedData {
        /// Base offset identifying the affected `.seg` file.
        segment_base_offset: u64,
        /// Physical byte offset where corruption was detected.
        byte_offset: u64,
        /// Specific verification failure description.
        detail: String,
    },

    /// Underlying filesystem I/O failure.
    #[error("storage I/O error: {0}")]
    Io(#[from] io::Error),
}

impl From<StorageError> for StrataError {
    fn from(err: StorageError) -> Self {
        let summary = err.to_string();
        let mut exp =
            OperationalExplanation::new(ExplanationReason::StorageDegraded, summary.clone())
                .with_factor(summary.clone())
                .with_action("Run `stratactl storage verify` to inspect segment integrity");

        if let StorageError::CorruptedCommittedData {
            segment_base_offset,
            byte_offset,
            ..
        } = &err
        {
            exp = exp
                .with_metric("segment_base_offset", segment_base_offset.to_string())
                .with_metric("byte_offset", byte_offset.to_string())
                .with_action(
                    "Do not silently truncate; restore partition from a healthy Raft replica",
                );
        }

        Self::StorageDegraded {
            message: summary,
            explanation: Box::new(exp),
        }
    }
}
