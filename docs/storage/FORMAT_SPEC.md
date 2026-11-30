# Strata Binary Storage Format Specification (v1)

**Endianness:** Little-Endian (`LE`) for all multi-byte integers  
**Checksum Algorithm:** CRC32C (Castagnoli, hardware-accelerated where available via `crc32c`)

---

## 1. Storage Layout & Subsystem Separation

Each broker stores its durable data under `<data_dir>/`:

```text
<data_dir>/
├── broker.lock                      # Advisory/exclusive OS lock preventing dual-process corruption
├── cluster_identity.bin             # ClusterId, BrokerId, format version, CRC32C
├── raft/                            # Durable Raft Journal Store (votes, terms, Raft log entries)
│   └── group_<group_id_u64>/
│       ├── vote.bin                 # Atomic vote/term state (temp + fsync + replace + dir sync)
│       ├── manifest.bin             # Active Raft WAL segments & purge watermark
│       └── <base_raft_index_20d>.rwal
└── partitions/                      # Materialized Partition Event Log
    └── <topic_uuid>_p<partition_u32>/
        ├── manifest.bin             # Active segments, retention watermark, applied Raft index
        ├── idempotency.ckpt         # Checkpointed producer epoch/sequence state
        ├── <base_offset_20d>.seg    # Append-only event batch segment
        ├── <base_offset_20d>.oidx   # Sparse offset index
        └── <base_offset_20d>.tidx   # Sparse timestamp index
```

**Separation Invariant:** The Raft Journal (`raft/`) and Materialized Event Log (`partitions/`) are strictly separated. A Raft log entry may be purged after snapshot compaction without deleting retained events in `.seg`, and `.seg` retention may delete expired events without breaking Raft log continuity.

---

## 2. Segment File Header (`64 bytes`, Fixed)

Every `.seg` and `.rwal` file begins with a fixed 64-byte header:

| Byte Offset | Size | Field | Description |
| :--- | :--- | :--- | :--- |
| `0..8` | 8 | `magic` | `b"STRATASG"` (`0x53 54 52 41 54 41 53 47`) for `.seg`; `b"STRATARW"` for `.rwal` |
| `8..10` | 2 | `format_version` | `u16` (`1`) — readers MUST reject unknown major versions |
| `10..12` | 2 | `flags` | `u16` bitmask (reserved, `0` in v1) |
| `12..28` | 16 | `cluster_id` | UUIDv4 bytes of owning cluster |
| `28..44` | 16 | `entity_id` | `TopicId` UUID (for `.seg`) or zero-padded `GroupId` (for `.rwal`) |
| `44..48` | 4 | `partition_id` | `u32` partition index (`0` for controller/WAL) |
| `48..56` | 8 | `base_offset` | `u64` first logical offset (`.seg`) or first Raft log index (`.rwal`) |
| `56..60` | 4 | `reserved` | Zero-filled (`0u32`) |
| `60..64` | 4 | `header_crc32c` | CRC32C over bytes `0..60` |

---

## 3. Event Record Batch Layout (`.seg`)

Each append to a `.seg` file writes one **Record Batch Frame**:

| Byte Offset | Size | Field | Description |
| :--- | :--- | :--- | :--- |
| `0..4` | 4 | `frame_len` | `u32` total byte length of fields from offset `4` through end of `records_payload` (excluding the 4-byte `frame_len` itself) |
| `4..8` | 4 | `batch_crc32c` | CRC32C over bytes `8..(4 + frame_len)` |
| `8..16` | 8 | `base_offset` | `u64` first logical event offset in this batch |
| `16..24` | 8 | `raft_log_index` | `u64` originating Raft log index (for replay-safe idempotent application) |
| `24..32` | 8 | `raft_term` | `u64` originating Raft term |
| `32..40` | 8 | `broker_timestamp_ms` | `i64` UTC epoch ms assigned deterministically by leader before Raft proposal |
| `40..48` | 8 | `producer_id` | `u64` (`0` for non-idempotent/internal) |
| `48..52` | 4 | `producer_epoch` | `u32` |
| `52..56` | 4 | `base_sequence` | `u32` |
| `56..60` | 4 | `record_count` | `u32` number of records in batch (`>= 1`) |
| `60..62` | 2 | `attributes` | `u16`: bits `0..3` compression (`0=None`, `1=LZ4`, `2=Zstd`); bits `4..15` reserved |
| `62..66` | 4 | `uncompressed_len` | `u32` validated against `max_decompressed_batch_bytes` before allocation |
| `66..` | `N` | `records_payload` | Compressed or raw sequence of `record_count` packed records |

### Individual Record Format (inside `records_payload`)
- `offset_delta`: `u32`
- `timestamp_delta_ms`: `i64`
- `key_len`: `u32` (`0` = no key), followed by `key_bytes`
- `header_count`: `u16`, followed by `header_count` pairs of `(name_len: u16, name_utf8, val_len: u32, val_bytes)`
- `value_len`: `u32`, followed by `value_bytes`

---

## 4. Sparse Indexes (`.oidx` & `.tidx`)

- **Offset Index (`.oidx`):** 16-byte header (`magic = b"STRATAOI"`, `version = 1`, `header_crc32c`) followed by fixed **12-byte entries**:
  - `relative_offset: u32` (`batch.base_offset - segment.base_offset`)
  - `physical_position: u64` (byte offset in `.seg`)
  - Written every `index_interval_bytes` (default `4096` bytes).
- **Timestamp Index (`.tidx`):** 16-byte header (`magic = b"STRATATI"`, `version = 1`, `header_crc32c`) followed by fixed **16-byte entries**:
  - `max_timestamp_ms: i64` (monotonically non-decreasing max broker timestamp)
  - `relative_offset: u32`
  - `reserved: u32`
- **Reconstructibility:** Both `.oidx` and `.tidx` are strictly derived indexes. If missing, truncated, or checksum-corrupted on startup, recovery deterministically rebuilds them by scanning `.seg`.

---

## 5. Atomic Segment Manifest (`manifest.bin`)

Tracks: `magic = b"STRATAMF"`, `version = 1`, `generation: u64`, `last_applied_raft_index: u64`, `last_applied_raft_term: u64`, `next_logical_offset: u64`, `retention_floor_offset: u64`, list of active segments `(base_offset, max_offset, max_timestamp_ms, sealed: bool)`, and trailing `crc32c`.

**Atomic Update Protocol:**
1. Write full manifest to `manifest.bin.tmp.<gen>`.
2. Call `file.sync_all()`.
3. Atomically replace `manifest.bin` (POSIX `rename`; Windows `MoveFileExW` with `MOVEFILE_REPLACE_EXISTING | MOVEFILE_WRITE_THROUGH` or safe fallback via verified platform wrapper).
4. Sync parent directory (`fsync` on Linux; documented Windows semantics).

---

## 6. Durability Policies & Crash Recovery Invariants

### Durability Modes
1. **`StrictSync` (Default for production quorum):** `sync_data()` / `sync_all()` completes on a quorum of Raft replicas before client acknowledgement.
2. **`BoundedGroupCommit`:** Batches concurrent appends within a configurable `max_wait_us` (e.g., `500–2000 us`) or `max_batch_bytes` before issuing a single `sync_data()` and waking all waiters.
3. **`UnsafeDevOnly`:** OS page-cache writes only; explicitly refused in production profiles and labeled non-durable in metrics/admin APIs.

### Crash Recovery Rules
1. **Torn Tail vs. Committed Corruption:**
   - An incomplete trailing record (EOF before `frame_len` bytes or CRC mismatch *only* on the unacknowledged tail beyond `manifest.last_applied_raft_index` / Raft commit index) is truncated cleanly and logged as a `TornTailTruncated` recovery event.
   - A CRC32C mismatch or structural corruption at or below any **previously committed/acknowledged offset** MUST NOT be silently truncated. The partition enters `StorageDegraded` state with an explicit `OperationalExplanation` identifying the exact segment, byte offset, and offset range.
2. **Offline Inspection (`stratactl storage inspect|verify`):** Opens all files strictly read-only, never acquires a destructive write lock, and never modifies bytes unless an explicit, separately authorized offline repair command is invoked.
3. **Cross-Platform Filesystem Notes:** Windows prohibits unlinking open files; segment retention uses reference-counted segment handles (`Arc<SegmentReader>`) so physical file deletion is deferred until all active readers drop their handles on both Windows and Linux.
