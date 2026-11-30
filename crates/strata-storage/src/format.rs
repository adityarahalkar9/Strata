//! Byte-level codecs for segment headers and event record batches (`FORMAT_SPEC.md` v1).
use bytes::{Buf, BufMut, Bytes, BytesMut};
use std::io::Read;
use strata_core::{ClusterId, EventOffset, PartitionId, ProducerEpoch, ProducerId, RaftLogIndex};
use uuid::Uuid;

use crate::error::{StorageError, StorageResult};

/// Fixed byte length of a `.seg` or `.rwal` file header.
pub const SEGMENT_HEADER_LEN: usize = 64;

/// Current binary storage format version.
pub const STORAGE_FORMAT_VERSION: u16 = 1;

/// Fixed byte size of the record batch metadata block after `frame_len` (`4`) and `crc32c` (`4`).
const BATCH_META_LEN: usize = 58;

/// Magic identifier for materialized partition event segments (`.seg`).
pub const EVENT_SEGMENT_MAGIC: [u8; 8] = *b"STRATASG";

/// Magic identifier for Raft write-ahead log segments (`.rwal`).
pub const RAFT_WAL_MAGIC: [u8; 8] = *b"STRATARW";

/// Distinguishes materialized event log segments from Raft journal segments.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SegmentKind {
    /// Materialized partition event segment (`.seg`).
    EventSegment,
    /// Durable Raft write-ahead log segment (`.rwal`).
    RaftWal,
}

impl SegmentKind {
    /// Returns the 8-byte magic header for this segment kind.
    #[must_use]
    pub const fn magic(self) -> [u8; 8] {
        match self {
            Self::EventSegment => EVENT_SEGMENT_MAGIC,
            Self::RaftWal => RAFT_WAL_MAGIC,
        }
    }
}

/// Fixed 64-byte little-endian header written at byte offset `0` of every segment file.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SegmentHeader {
    /// Segment file kind (`.seg` or `.rwal`).
    pub kind: SegmentKind,
    /// Format version (`1`).
    pub format_version: u16,
    /// Reserved bitflags (`0` in v1).
    pub flags: u16,
    /// Owning cluster UUID.
    pub cluster_id: ClusterId,
    /// Owning `TopicId` UUID (for `.seg`) or zero-padded `GroupId` bytes (for `.rwal`).
    pub entity_id: Uuid,
    /// Partition index (`0` for controller/WAL).
    pub partition_id: PartitionId,
    /// First logical offset (`.seg`) or first Raft log index (`.rwal`).
    pub base_offset: u64,
}

impl SegmentHeader {
    /// Constructs a v1 `SegmentHeader`.
    #[must_use]
    pub const fn new(
        kind: SegmentKind,
        cluster_id: ClusterId,
        entity_id: Uuid,
        partition_id: PartitionId,
        base_offset: u64,
    ) -> Self {
        Self {
            kind,
            format_version: STORAGE_FORMAT_VERSION,
            flags: 0,
            cluster_id,
            entity_id,
            partition_id,
            base_offset,
        }
    }

    /// Encodes the header into a fixed 64-byte little-endian array with trailing CRC32C.
    #[must_use]
    pub fn encode(&self) -> [u8; SEGMENT_HEADER_LEN] {
        let mut buf = [0u8; SEGMENT_HEADER_LEN];
        buf[0..8].copy_from_slice(&self.kind.magic());
        buf[8..10].copy_from_slice(&self.format_version.to_le_bytes());
        buf[10..12].copy_from_slice(&self.flags.to_le_bytes());
        buf[12..28].copy_from_slice(self.cluster_id.as_uuid().as_bytes());
        buf[28..44].copy_from_slice(self.entity_id.as_bytes());
        buf[44..48].copy_from_slice(&self.partition_id.as_u32().to_le_bytes());
        buf[48..56].copy_from_slice(&self.base_offset.to_le_bytes());
        // Bytes 56..60 are reserved zero bytes.
        let crc = crc32c::crc32c(&buf[0..60]);
        buf[60..64].copy_from_slice(&crc.to_le_bytes());
        buf
    }

    /// Decodes and validates a 64-byte segment header, checking magic, version, and CRC32C.
    pub fn decode(bytes: &[u8]) -> StorageResult<Self> {
        if bytes.len() < SEGMENT_HEADER_LEN {
            return Err(StorageError::Truncated {
                context: "segment_header",
                needed: SEGMENT_HEADER_LEN,
                available: bytes.len(),
            });
        }

        let stored_crc = u32::from_le_bytes([bytes[60], bytes[61], bytes[62], bytes[63]]);
        let computed_crc = crc32c::crc32c(&bytes[0..60]);
        if stored_crc != computed_crc {
            return Err(StorageError::ChecksumMismatch {
                context: "segment_header",
                expected: stored_crc,
                actual: computed_crc,
            });
        }

        let magic = &bytes[0..8];
        let kind = if magic == EVENT_SEGMENT_MAGIC {
            SegmentKind::EventSegment
        } else if magic == RAFT_WAL_MAGIC {
            SegmentKind::RaftWal
        } else {
            return Err(StorageError::InvalidMagic {
                context: "segment_header",
            });
        };

        let format_version = u16::from_le_bytes([bytes[8], bytes[9]]);
        if format_version != STORAGE_FORMAT_VERSION {
            return Err(StorageError::UnsupportedVersion {
                context: "segment_header",
                found: format_version,
                expected: STORAGE_FORMAT_VERSION,
            });
        }

        let flags = u16::from_le_bytes([bytes[10], bytes[11]]);
        let cluster_uuid = Uuid::from_slice(&bytes[12..28])
            .map_err(|e| StorageError::InvalidFormat(format!("invalid cluster_id uuid: {e}")))?;
        let entity_id = Uuid::from_slice(&bytes[28..44])
            .map_err(|e| StorageError::InvalidFormat(format!("invalid entity_id uuid: {e}")))?;
        let partition_id = PartitionId::new(u32::from_le_bytes([
            bytes[44], bytes[45], bytes[46], bytes[47],
        ]));
        let base_offset = u64::from_le_bytes([
            bytes[48], bytes[49], bytes[50], bytes[51], bytes[52], bytes[53], bytes[54], bytes[55],
        ]);

        Ok(Self {
            kind,
            format_version,
            flags,
            cluster_id: ClusterId::from_uuid(cluster_uuid),
            entity_id,
            partition_id,
            base_offset,
        })
    }
}

/// Supported record batch compression codecs (bits `0..3` of batch `attributes`).
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
#[repr(u16)]
pub enum CompressionCodec {
    /// No compression.
    #[default]
    None = 0,
    /// LZ4 block compression (wired in producer/broker layers).
    Lz4 = 1,
    /// Zstandard compression (wired in producer/broker layers).
    Zstd = 2,
}

impl CompressionCodec {
    fn from_attributes(attr: u16) -> StorageResult<Self> {
        match attr & 0x0007 {
            0 => Ok(Self::None),
            1 => Ok(Self::Lz4),
            2 => Ok(Self::Zstd),
            other => Err(StorageError::InvalidFormat(format!(
                "unknown compression codec bits: {other}"
            ))),
        }
    }
}

/// A single event record stored inside a [`RecordBatch`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EventRecord {
    /// Offset delta relative to `RecordBatch::base_offset`.
    pub offset_delta: u32,
    /// Timestamp delta in milliseconds relative to `RecordBatch::broker_timestamp_ms`.
    pub timestamp_delta_ms: i64,
    /// Optional binary routing key (empty means no key).
    pub key: Bytes,
    /// Optional UTF-8 named binary headers.
    pub headers: Vec<(String, Bytes)>,
    /// Binary event payload.
    pub value: Bytes,
}

/// A durable batch of one or more [`EventRecord`] entries written atomically to a `.seg` file.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RecordBatch {
    /// First logical event offset in this batch.
    pub base_offset: EventOffset,
    /// Originating Raft log index for replay-safe idempotent application.
    pub raft_log_index: RaftLogIndex,
    /// Originating Raft term.
    pub raft_term: u64,
    /// Deterministic UTC epoch milliseconds assigned by leader before Raft proposal.
    pub broker_timestamp_ms: i64,
    /// Producer identity (`0` if non-idempotent).
    pub producer_id: ProducerId,
    /// Producer fencing epoch.
    pub producer_epoch: ProducerEpoch,
    /// First sequence number in this batch.
    pub base_sequence: u32,
    /// Payload compression codec.
    pub compression: CompressionCodec,
    /// Packed event records (`>= 1`).
    pub records: Vec<EventRecord>,
}

impl RecordBatch {
    /// Returns the last logical offset contained in this batch, if non-empty.
    #[must_use]
    pub fn max_offset(&self) -> Option<EventOffset> {
        let count = u64::try_from(self.records.len()).ok()?;
        let last_delta = count.checked_sub(1)?;
        self.base_offset.checked_add(last_delta)
    }

    /// Encodes the batch into a length-prefixed, CRC32C-protected binary frame.
    pub fn encode_frame(&self, max_frame_bytes: usize) -> StorageResult<Bytes> {
        if self.records.is_empty() {
            return Err(StorageError::InvalidFormat(
                "record batch must contain at least 1 record".to_owned(),
            ));
        }

        let record_count = u32::try_from(self.records.len())
            .map_err(|_| StorageError::InvalidFormat("record_count exceeds u32::MAX".to_owned()))?;

        let mut payload = BytesMut::new();
        for rec in &self.records {
            encode_record(rec, &mut payload)?;
        }

        let uncompressed_len = u32::try_from(payload.len()).map_err(|_| {
            StorageError::InvalidFormat("uncompressed payload exceeds u32::MAX".to_owned())
        })?;
        let wire_payload = compress_payload(self.compression, &payload)?;

        // frame_len covers crc32c (4) + batch metadata (58) + encoded payload.
        let frame_len_usize = 4usize
            .checked_add(BATCH_META_LEN)
            .and_then(|v| v.checked_add(wire_payload.len()))
            .ok_or_else(|| StorageError::InvalidFormat("frame length overflow".to_owned()))?;

        if frame_len_usize > max_frame_bytes {
            return Err(StorageError::LimitExceeded {
                context: "record_batch_frame",
                actual: frame_len_usize,
                limit: max_frame_bytes,
            });
        }

        let frame_len = u32::try_from(frame_len_usize)
            .map_err(|_| StorageError::InvalidFormat("frame_len exceeds u32::MAX".to_owned()))?;

        let mut body = BytesMut::with_capacity(BATCH_META_LEN + wire_payload.len());
        body.put_u64_le(self.base_offset.as_u64());
        body.put_u64_le(self.raft_log_index.as_u64());
        body.put_u64_le(self.raft_term);
        body.put_i64_le(self.broker_timestamp_ms);
        body.put_u64_le(self.producer_id.as_u64());
        body.put_u32_le(self.producer_epoch.as_u32());
        body.put_u32_le(self.base_sequence);
        body.put_u32_le(record_count);
        body.put_u16_le(self.compression as u16);
        body.put_u32_le(uncompressed_len);
        body.extend_from_slice(&wire_payload);

        let crc = crc32c::crc32c(&body);

        let mut out = BytesMut::with_capacity(4 + frame_len_usize);
        out.put_u32_le(frame_len);
        out.put_u32_le(crc);
        out.extend_from_slice(&body);
        Ok(out.freeze())
    }

    /// Decodes a single record batch frame from the start of `buf`, returning `(batch, bytes_consumed)`.
    pub fn decode_frame(
        buf: &[u8],
        max_frame_bytes: usize,
        max_decompressed_bytes: usize,
    ) -> StorageResult<(Self, usize)> {
        if buf.len() < 4 {
            return Err(StorageError::Truncated {
                context: "record_batch_frame_len",
                needed: 4,
                available: buf.len(),
            });
        }

        let frame_len = u32::from_le_bytes([buf[0], buf[1], buf[2], buf[3]]) as usize;
        if frame_len < 4 + BATCH_META_LEN {
            return Err(StorageError::InvalidFormat(format!(
                "record batch frame_len ({frame_len}) smaller than minimum header"
            )));
        }
        if frame_len > max_frame_bytes {
            return Err(StorageError::LimitExceeded {
                context: "record_batch_frame",
                actual: frame_len,
                limit: max_frame_bytes,
            });
        }

        let total_bytes = 4usize
            .checked_add(frame_len)
            .ok_or_else(|| StorageError::InvalidFormat("frame total length overflow".to_owned()))?;
        if buf.len() < total_bytes {
            return Err(StorageError::Truncated {
                context: "record_batch_body",
                needed: total_bytes,
                available: buf.len(),
            });
        }

        let stored_crc = u32::from_le_bytes([buf[4], buf[5], buf[6], buf[7]]);
        let body_slice = &buf[8..total_bytes];
        let computed_crc = crc32c::crc32c(body_slice);
        if stored_crc != computed_crc {
            return Err(StorageError::ChecksumMismatch {
                context: "record_batch",
                expected: stored_crc,
                actual: computed_crc,
            });
        }

        let mut cur = body_slice;
        let base_offset = EventOffset::new(cur.get_u64_le());
        let raft_log_index = RaftLogIndex::new(cur.get_u64_le());
        let raft_term = cur.get_u64_le();
        let broker_timestamp_ms = cur.get_i64_le();
        let producer_id = ProducerId::new(cur.get_u64_le());
        let producer_epoch = ProducerEpoch::new(cur.get_u32_le());
        let base_sequence = cur.get_u32_le();
        let record_count = cur.get_u32_le();
        let attributes = cur.get_u16_le();
        let uncompressed_len = cur.get_u32_le() as usize;

        if record_count == 0 {
            return Err(StorageError::InvalidFormat(
                "decoded record batch has record_count == 0".to_owned(),
            ));
        }
        if uncompressed_len > max_decompressed_bytes {
            return Err(StorageError::LimitExceeded {
                context: "record_batch_uncompressed_len",
                actual: uncompressed_len,
                limit: max_decompressed_bytes,
            });
        }

        let compression = CompressionCodec::from_attributes(attributes)?;
        let record_count_usize = usize::try_from(record_count)
            .map_err(|_| StorageError::InvalidFormat("record_count overflow".to_owned()))?;

        let raw_payload =
            decompress_payload(compression, cur, uncompressed_len, max_decompressed_bytes)?;
        // Guard against malformed count causing huge pre-allocation.
        let mut records = Vec::with_capacity(record_count_usize.min(1024));
        let mut payload_cur = raw_payload.as_slice();
        for _ in 0..record_count_usize {
            records.push(decode_record(&mut payload_cur)?);
        }
        if !payload_cur.is_empty() {
            return Err(StorageError::InvalidFormat(format!(
                "trailing {} unparsed bytes inside record batch",
                payload_cur.len()
            )));
        }

        Ok((
            Self {
                base_offset,
                raft_log_index,
                raft_term,
                broker_timestamp_ms,
                producer_id,
                producer_epoch,
                base_sequence,
                compression,
                records,
            },
            total_bytes,
        ))
    }
}

fn compress_payload(codec: CompressionCodec, raw: &[u8]) -> StorageResult<Vec<u8>> {
    match codec {
        CompressionCodec::None => Ok(raw.to_vec()),
        CompressionCodec::Lz4 => Ok(lz4_flex::block::compress(raw)),
        CompressionCodec::Zstd => zstd::stream::encode_all(raw, 3)
            .map_err(|e| StorageError::InvalidFormat(format!("zstd compression failed: {e}"))),
    }
}

fn decompress_payload(
    codec: CompressionCodec,
    compressed: &[u8],
    expected_uncompressed_len: usize,
    max_decompressed_bytes: usize,
) -> StorageResult<Vec<u8>> {
    if expected_uncompressed_len > max_decompressed_bytes {
        return Err(StorageError::LimitExceeded {
            context: "record_batch_uncompressed_len",
            actual: expected_uncompressed_len,
            limit: max_decompressed_bytes,
        });
    }
    match codec {
        CompressionCodec::None => {
            if compressed.len() != expected_uncompressed_len {
                return Err(StorageError::InvalidFormat(format!(
                    "uncompressed length mismatch: header={expected_uncompressed_len}, actual={}",
                    compressed.len()
                )));
            }
            Ok(compressed.to_vec())
        }
        CompressionCodec::Lz4 => {
            let out = lz4_flex::block::decompress(compressed, expected_uncompressed_len).map_err(
                |e| StorageError::InvalidFormat(format!("lz4 decompression failed: {e}")),
            )?;
            if out.len() != expected_uncompressed_len {
                return Err(StorageError::InvalidFormat(format!(
                    "lz4 decompressed length mismatch: expected {expected_uncompressed_len}, got {}",
                    out.len()
                )));
            }
            Ok(out)
        }
        CompressionCodec::Zstd => {
            let decoder = zstd::stream::read::Decoder::new(compressed).map_err(|e| {
                StorageError::InvalidFormat(format!("zstd decoder init failed: {e}"))
            })?;
            let cap = u64::try_from(max_decompressed_bytes.saturating_add(1)).unwrap_or(u64::MAX);
            let mut out = Vec::with_capacity(expected_uncompressed_len.min(64 * 1024));
            decoder.take(cap).read_to_end(&mut out).map_err(|e| {
                StorageError::InvalidFormat(format!("zstd decompression failed: {e}"))
            })?;
            if out.len() > max_decompressed_bytes {
                return Err(StorageError::LimitExceeded {
                    context: "record_batch_decompressed_payload",
                    actual: out.len(),
                    limit: max_decompressed_bytes,
                });
            }
            if out.len() != expected_uncompressed_len {
                return Err(StorageError::InvalidFormat(format!(
                    "zstd decompressed length mismatch: expected {expected_uncompressed_len}, got {}",
                    out.len()
                )));
            }
            Ok(out)
        }
    }
}

fn encode_record(rec: &EventRecord, dst: &mut BytesMut) -> StorageResult<()> {
    let key_len = u32::try_from(rec.key.len())
        .map_err(|_| StorageError::InvalidFormat("record key exceeds u32::MAX".to_owned()))?;
    let header_count = u16::try_from(rec.headers.len())
        .map_err(|_| StorageError::InvalidFormat("header_count exceeds u16::MAX".to_owned()))?;
    let val_len = u32::try_from(rec.value.len())
        .map_err(|_| StorageError::InvalidFormat("record value exceeds u32::MAX".to_owned()))?;

    dst.put_u32_le(rec.offset_delta);
    dst.put_i64_le(rec.timestamp_delta_ms);
    dst.put_u32_le(key_len);
    dst.extend_from_slice(&rec.key);
    dst.put_u16_le(header_count);
    for (name, val) in &rec.headers {
        let name_bytes = name.as_bytes();
        let name_len = u16::try_from(name_bytes.len())
            .map_err(|_| StorageError::InvalidFormat("header name exceeds u16::MAX".to_owned()))?;
        let hval_len = u32::try_from(val.len())
            .map_err(|_| StorageError::InvalidFormat("header value exceeds u32::MAX".to_owned()))?;
        dst.put_u16_le(name_len);
        dst.extend_from_slice(name_bytes);
        dst.put_u32_le(hval_len);
        dst.extend_from_slice(val);
    }
    dst.put_u32_le(val_len);
    dst.extend_from_slice(&rec.value);
    Ok(())
}

fn read_bytes<'a>(
    cur: &mut &'a [u8],
    len: usize,
    context: &'static str,
) -> StorageResult<&'a [u8]> {
    if cur.len() < len {
        return Err(StorageError::Truncated {
            context,
            needed: len,
            available: cur.len(),
        });
    }
    let (head, tail) = cur.split_at(len);
    *cur = tail;
    Ok(head)
}

fn decode_record(cur: &mut &[u8]) -> StorageResult<EventRecord> {
    let fixed = read_bytes(cur, 16, "event_record_prefix")?;
    let offset_delta = u32::from_le_bytes([fixed[0], fixed[1], fixed[2], fixed[3]]);
    let timestamp_delta_ms = i64::from_le_bytes([
        fixed[4], fixed[5], fixed[6], fixed[7], fixed[8], fixed[9], fixed[10], fixed[11],
    ]);
    let key_len = u32::from_le_bytes([fixed[12], fixed[13], fixed[14], fixed[15]]) as usize;
    let key = Bytes::copy_from_slice(read_bytes(cur, key_len, "event_record_key")?);

    let hc_bytes = read_bytes(cur, 2, "event_record_header_count")?;
    let header_count = u16::from_le_bytes([hc_bytes[0], hc_bytes[1]]) as usize;
    let mut headers = Vec::with_capacity(header_count.min(64));
    for _ in 0..header_count {
        let nl_bytes = read_bytes(cur, 2, "header_name_len")?;
        let name_len = u16::from_le_bytes([nl_bytes[0], nl_bytes[1]]) as usize;
        let name_slice = read_bytes(cur, name_len, "header_name")?;
        let name = std::str::from_utf8(name_slice)
            .map_err(|e| StorageError::InvalidFormat(format!("non-utf8 header name: {e}")))?
            .to_owned();
        let vl_bytes = read_bytes(cur, 4, "header_val_len")?;
        let val_len =
            u32::from_le_bytes([vl_bytes[0], vl_bytes[1], vl_bytes[2], vl_bytes[3]]) as usize;
        let val = Bytes::copy_from_slice(read_bytes(cur, val_len, "header_val")?);
        headers.push((name, val));
    }

    let vl_bytes = read_bytes(cur, 4, "event_record_val_len")?;
    let val_len = u32::from_le_bytes([vl_bytes[0], vl_bytes[1], vl_bytes[2], vl_bytes[3]]) as usize;
    let value = Bytes::copy_from_slice(read_bytes(cur, val_len, "event_record_val")?);

    Ok(EventRecord {
        offset_delta,
        timestamp_delta_ms,
        key,
        headers,
        value,
    })
}

#[cfg(test)]
mod tests {
    use proptest::prelude::*;

    use super::*;

    #[test]
    fn segment_header_roundtrip_and_corruption_detection() {
        let hdr = SegmentHeader::new(
            SegmentKind::EventSegment,
            ClusterId::new(),
            Uuid::new_v4(),
            PartitionId::new(3),
            42,
        );
        let mut raw = hdr.encode();
        assert_eq!(SegmentHeader::decode(&raw).unwrap(), hdr);

        // Flip a byte in the header body -> must fail CRC32C.
        raw[15] ^= 0xFF;
        assert!(matches!(
            SegmentHeader::decode(&raw),
            Err(StorageError::ChecksumMismatch { .. })
        ));
    }

    #[test]
    fn record_batch_rejects_empty_and_corrupted_frames() {
        let empty = RecordBatch {
            base_offset: EventOffset::ZERO,
            raft_log_index: RaftLogIndex::new(1),
            raft_term: 1,
            broker_timestamp_ms: 1_700_000_000_000,
            producer_id: ProducerId::new(0),
            producer_epoch: ProducerEpoch::new(0),
            base_sequence: 0,
            compression: CompressionCodec::None,
            records: Vec::new(),
        };
        assert!(empty.encode_frame(1024 * 1024).is_err());

        let valid = RecordBatch {
            records: vec![EventRecord {
                offset_delta: 0,
                timestamp_delta_ms: 0,
                key: Bytes::from_static(b"sensor-1"),
                headers: vec![("source".to_owned(), Bytes::from_static(b"edge"))],
                value: Bytes::from_static(b"{\"temp\":42.5}"),
            }],
            ..empty
        };
        let mut frame = valid.encode_frame(1024 * 1024).unwrap().to_vec();
        let (decoded, consumed) =
            RecordBatch::decode_frame(&frame, 1024 * 1024, 1024 * 1024).unwrap();
        assert_eq!(consumed, frame.len());
        assert_eq!(decoded, valid);

        // Corrupt a payload byte -> must fail CRC32C.
        let last = frame.len() - 1;
        frame[last] ^= 0x01;
        assert!(matches!(
            RecordBatch::decode_frame(&frame, 1024 * 1024, 1024 * 1024),
            Err(StorageError::ChecksumMismatch { .. })
        ));
    }

    proptest! {
        #[test]
        fn prop_record_batch_roundtrips(
            base_offset in 0u64..1_000_000,
            raft_index in 1u64..1_000_000,
            term in 1u64..10_000,
            ts in 0i64..2_000_000_000_000,
            key in prop::collection::vec(any::<u8>(), 0..64),
            val in prop::collection::vec(any::<u8>(), 0..256),
        ) {
            let batch = RecordBatch {
                base_offset: EventOffset::new(base_offset),
                raft_log_index: RaftLogIndex::new(raft_index),
                raft_term: term,
                broker_timestamp_ms: ts,
                producer_id: ProducerId::new(7),
                producer_epoch: ProducerEpoch::new(2),
                base_sequence: 10,
                compression: CompressionCodec::None,
                records: vec![EventRecord {
                    offset_delta: 0,
                    timestamp_delta_ms: 0,
                    key: Bytes::from(key),
                    headers: vec![("k".to_owned(), Bytes::from_static(b"v"))],
                    value: Bytes::from(val),
                }],
            };
            let encoded = batch.encode_frame(1024 * 1024).unwrap();
            let (decoded, consumed) =
                RecordBatch::decode_frame(&encoded, 1024 * 1024, 1024 * 1024).unwrap();
            prop_assert_eq!(consumed, encoded.len());
            prop_assert_eq!(decoded, batch);
        }
    }

    #[test]
    fn lz4_and_zstd_batches_compress_and_roundtrip() {
        let payload = Bytes::from(vec![b'A'; 4096]);
        let make_batch = |codec| RecordBatch {
            base_offset: EventOffset::new(10),
            raft_log_index: RaftLogIndex::new(5),
            raft_term: 2,
            broker_timestamp_ms: 1_700_000_000_000,
            producer_id: ProducerId::new(1),
            producer_epoch: ProducerEpoch::new(0),
            base_sequence: 0,
            compression: codec,
            records: vec![EventRecord {
                offset_delta: 0,
                timestamp_delta_ms: 0,
                key: Bytes::from_static(b"k"),
                headers: Vec::new(),
                value: payload.clone(),
            }],
        };

        let raw_frame = make_batch(CompressionCodec::None)
            .encode_frame(1024 * 1024)
            .unwrap();
        for codec in [CompressionCodec::Lz4, CompressionCodec::Zstd] {
            let batch = make_batch(codec);
            let frame = batch.encode_frame(1024 * 1024).unwrap();
            assert!(frame.len() < raw_frame.len());
            let (decoded, consumed) =
                RecordBatch::decode_frame(&frame, 1024 * 1024, 1024 * 1024).unwrap();
            assert_eq!(consumed, frame.len());
            assert_eq!(decoded, batch);
        }
    }

    #[test]
    fn zstd_decompression_bomb_is_rejected_before_oom() {
        let batch = RecordBatch {
            base_offset: EventOffset::ZERO,
            raft_log_index: RaftLogIndex::new(1),
            raft_term: 1,
            broker_timestamp_ms: 1_700_000_000_000,
            producer_id: ProducerId::new(0),
            producer_epoch: ProducerEpoch::new(0),
            base_sequence: 0,
            compression: CompressionCodec::Zstd,
            records: vec![EventRecord {
                offset_delta: 0,
                timestamp_delta_ms: 0,
                key: Bytes::new(),
                headers: Vec::new(),
                value: Bytes::from(vec![b'Z'; 65_536]),
            }],
        };
        let frame = batch.encode_frame(1024 * 1024).unwrap();
        let err = RecordBatch::decode_frame(&frame, 1024 * 1024, 4096).unwrap_err();
        assert!(matches!(err, StorageError::LimitExceeded { .. }));
    }
}
