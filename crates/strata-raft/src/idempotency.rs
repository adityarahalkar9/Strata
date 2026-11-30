//! Persisted producer idempotency, sequence deduplication, and epoch fencing table.

use std::collections::BTreeMap;
use std::fs::{self, File};
use std::io::{self, Write};
use std::path::Path;

use serde::{Deserialize, Serialize};
use strata_core::EventOffset;

/// Persisted sequence and epoch state for a single idempotent producer on one partition.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProducerState {
    /// Highest active fencing epoch observed for this producer.
    pub epoch: u32,
    /// Last accepted sequence number (`base_sequence + record_count - 1`).
    pub last_sequence: u32,
    /// Starting logical offset of the last accepted batch (returned on duplicate retry).
    pub last_base_offset: EventOffset,
    /// High-watermark offset after the last accepted batch.
    pub last_high_watermark: EventOffset,
}

/// Evaluation outcome for an incoming idempotent produce batch.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IdempotencyDecision {
    /// Batch is new and valid; proceed with materialization.
    Accept,
    /// Batch is a retry of an already-committed sequence; return original offsets without appending.
    Duplicate {
        /// Original assigned starting offset.
        base_offset: EventOffset,
        /// Original high-watermark offset.
        high_watermark: EventOffset,
    },
    /// Producer epoch is older than the currently fenced epoch.
    Fenced {
        /// Current authoritative epoch for this producer.
        current_epoch: u32,
    },
    /// Sequence number jumped ahead of `last_sequence + 1` within the same epoch.
    OutOfOrderSequence {
        /// Next expected sequence number.
        expected_sequence: u32,
    },
}

/// Bounded, crash-recoverable deduplication table persisted alongside partition segments.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct IdempotencyTable {
    max_producers: usize,
    producers: BTreeMap<u64, ProducerState>,
}

impl Default for IdempotencyTable {
    fn default() -> Self {
        Self::new(10_000)
    }
}

impl IdempotencyTable {
    /// Creates an empty [`IdempotencyTable`] bounded to `max_producers` active entries.
    #[must_use]
    pub fn new(max_producers: usize) -> Self {
        Self {
            max_producers: max_producers.max(1),
            producers: BTreeMap::new(),
        }
    }

    /// Evaluates `(producer_id, epoch, base_sequence)` against persisted state.
    ///
    /// `producer_id == 0` disables idempotency tracking and always returns [`IdempotencyDecision::Accept`].
    #[must_use]
    pub fn evaluate(
        &self,
        producer_id: u64,
        epoch: u32,
        base_sequence: u32,
    ) -> IdempotencyDecision {
        if producer_id == 0 {
            return IdempotencyDecision::Accept;
        }
        let Some(state) = self.producers.get(&producer_id) else {
            return IdempotencyDecision::Accept;
        };

        if epoch < state.epoch {
            return IdempotencyDecision::Fenced {
                current_epoch: state.epoch,
            };
        }
        if epoch > state.epoch {
            return IdempotencyDecision::Accept;
        }

        if base_sequence <= state.last_sequence {
            return IdempotencyDecision::Duplicate {
                base_offset: state.last_base_offset,
                high_watermark: state.last_high_watermark,
            };
        }

        let expected = state.last_sequence.saturating_add(1);
        if base_sequence > expected {
            return IdempotencyDecision::OutOfOrderSequence {
                expected_sequence: expected,
            };
        }
        IdempotencyDecision::Accept
    }

    /// Records a newly materialized batch for `producer_id`.
    pub fn record(
        &mut self,
        producer_id: u64,
        epoch: u32,
        base_sequence: u32,
        record_count: u32,
        base_offset: EventOffset,
        high_watermark: EventOffset,
    ) {
        if producer_id == 0 || record_count == 0 {
            return;
        }
        if self.producers.len() >= self.max_producers && !self.producers.contains_key(&producer_id)
        {
            // Evict the lowest producer_id deterministically to keep table strictly bounded.
            if let Some(oldest_key) = self.producers.keys().next().copied() {
                self.producers.remove(&oldest_key);
            }
        }
        let last_sequence = base_sequence.saturating_add(record_count.saturating_sub(1));
        self.producers.insert(
            producer_id,
            ProducerState {
                epoch,
                last_sequence,
                last_base_offset: base_offset,
                last_high_watermark: high_watermark,
            },
        );
    }

    /// Loads `<dir>/idempotency.ckpt` if present, or returns an empty table.
    pub fn load_or_default(dir: &Path) -> io::Result<Self> {
        let path = dir.join("idempotency.ckpt");
        if !path.exists() {
            return Ok(Self::default());
        }
        let raw = fs::read(&path)?;
        if raw.len() < 4 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "idempotency.ckpt truncated before CRC32C",
            ));
        }
        let stored_crc = u32::from_le_bytes([raw[0], raw[1], raw[2], raw[3]]);
        let body = &raw[4..];
        let computed_crc = crc32c::crc32c(body);
        if stored_crc != computed_crc {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "idempotency.ckpt CRC32C mismatch",
            ));
        }
        serde_json::from_slice(body).map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))
    }

    /// Atomically persists `<dir>/idempotency.ckpt` with CRC32C verification.
    pub fn save_atomic(&self, dir: &Path) -> io::Result<()> {
        let body = serde_json::to_vec(self).map_err(io::Error::other)?;
        let crc = crc32c::crc32c(&body);
        let tmp_path = dir.join("idempotency.ckpt.tmp");
        let final_path = dir.join("idempotency.ckpt");

        {
            let mut file = File::create(&tmp_path)?;
            file.write_all(&crc.to_le_bytes())?;
            file.write_all(&body)?;
            file.sync_all()?;
        }
        fs::rename(&tmp_path, &final_path)?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use strata_testkit::TestWorkspace;

    use super::*;

    #[test]
    fn deduplicates_retries_fences_stale_epochs_and_persists() {
        let ws = TestWorkspace::new("idempotency").unwrap();
        let mut table = IdempotencyTable::new(100);

        assert_eq!(table.evaluate(42, 1, 0), IdempotencyDecision::Accept);
        table.record(42, 1, 0, 2, EventOffset::new(0), EventOffset::new(2));

        // Duplicate retry returns original offsets.
        assert_eq!(
            table.evaluate(42, 1, 0),
            IdempotencyDecision::Duplicate {
                base_offset: EventOffset::new(0),
                high_watermark: EventOffset::new(2),
            }
        );

        // Stale epoch is fenced.
        assert_eq!(
            table.evaluate(42, 0, 0),
            IdempotencyDecision::Fenced { current_epoch: 1 }
        );

        // Gap in sequence is rejected.
        assert_eq!(
            table.evaluate(42, 1, 5),
            IdempotencyDecision::OutOfOrderSequence {
                expected_sequence: 2
            }
        );

        // Next valid sequence is accepted, and state survives disk reload.
        assert_eq!(table.evaluate(42, 1, 2), IdempotencyDecision::Accept);
        table.save_atomic(ws.path()).unwrap();
        let loaded = IdempotencyTable::load_or_default(ws.path()).unwrap();
        assert_eq!(loaded, table);
    }
}
