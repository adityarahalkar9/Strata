//! 20-byte Big-Endian binary frame codec with strict pre-allocation size validation.

use bytes::{Buf, BufMut, Bytes, BytesMut};
use thiserror::Error;

/// Current binary wire protocol version (`1`).
pub const PROTOCOL_VERSION_V1: u16 = 1;

/// Fixed byte length of the Strata binary frame header (`4 + 2 + 2 + 8 + 2 + 2`).
pub const FRAME_HEADER_LEN: usize = 20;

/// Length of the frame header portion included in `frame_len` (bytes `4..20`).
const HEADER_BODY_LEN: usize = 16;

/// Convenience result alias for wire protocol operations.
pub type ProtocolResult<T> = std::result::Result<T, ProtocolError>;

/// Errors produced while encoding or decoding binary wire frames and Protobuf payloads.
#[derive(Debug, Error)]
pub enum ProtocolError {
    /// Declared frame length exceeded configured `max_frame_bytes` before allocation.
    #[error("frame length {actual} exceeds max_frame_bytes {limit}")]
    FrameTooLarge {
        /// Declared frame length.
        actual: usize,
        /// Configured upper bound.
        limit: usize,
    },

    /// Declared frame length was smaller than the minimum 16-byte header remainder.
    #[error("malformed frame length {length} (minimum is {HEADER_BODY_LEN})")]
    FrameTooSmall {
        /// Declared frame length.
        length: usize,
    },

    /// Wire protocol version is not supported by this node.
    #[error("unsupported protocol version {found} (supported: {PROTOCOL_VERSION_V1})")]
    UnsupportedVersion {
        /// Version received on the wire.
        found: u16,
    },

    /// Unknown or unsupported RPC opcode.
    #[error("unknown opcode 0x{0:04x}")]
    UnknownOpcode(u16),

    /// Header extension length exceeded remaining frame bytes.
    #[error("invalid header_ext_len {ext_len} exceeds payload bytes {available}")]
    InvalidHeaderExtension {
        /// Declared extension length.
        ext_len: usize,
        /// Remaining frame bytes.
        available: usize,
    },

    /// Protobuf payload decoding failed.
    #[error("protobuf decode error: {0}")]
    ProtobufDecode(#[from] prost::DecodeError),
}

/// Typed RPC opcodes matching `docs/protocol/WIRE_PROTOCOL.md`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(u16)]
pub enum Opcode {
    /// Initial connection version and capability negotiation.
    Handshake = 0x0001,
    /// Bidirectional connection liveness heartbeat.
    Heartbeat = 0x0002,
    /// Graceful connection close notification.
    Goodbye = 0x0003,
    /// Cluster topology and partition leader discovery.
    FetchClusterMetadata = 0x0010,
    /// Append event records to a topic partition.
    Produce = 0x0030,
    /// Fetch event records from a topic partition.
    Fetch = 0x0031,
    /// Query earliest/latest offsets for a partition.
    ListOffsets = 0x0032,
    /// Inter-broker Raft `AppendEntries` replication RPC.
    RaftAppendEntries = 0x0040,
    /// Inter-broker Raft leader election `Vote` RPC.
    RaftVote = 0x0041,
    /// Inter-broker Raft full snapshot installation RPC.
    RaftInstallSnapshot = 0x0042,
    /// Join a coordinated consumer group and trigger partition assignment.
    JoinGroup = 0x0050,
    /// Commit a generation-fenced consumer group offset.
    CommitOffset = 0x0051,
    /// Fetch the last committed consumer group offset for a partition.
    FetchOffset = 0x0052,
    /// Administrative topic creation.
    CreateTopic = 0x0070,
    /// Administrative topic deletion.
    DeleteTopic = 0x0071,
    /// Query structured operational explanations.
    ExplainState = 0x0075,
}

impl Opcode {
    /// Converts a raw big-endian `u16` opcode into a typed [`Opcode`].
    pub fn from_u16(raw: u16) -> ProtocolResult<Self> {
        match raw {
            0x0001 => Ok(Self::Handshake),
            0x0002 => Ok(Self::Heartbeat),
            0x0003 => Ok(Self::Goodbye),
            0x0010 => Ok(Self::FetchClusterMetadata),
            0x0030 => Ok(Self::Produce),
            0x0031 => Ok(Self::Fetch),
            0x0032 => Ok(Self::ListOffsets),
            0x0040 => Ok(Self::RaftAppendEntries),
            0x0041 => Ok(Self::RaftVote),
            0x0042 => Ok(Self::RaftInstallSnapshot),
            0x0050 => Ok(Self::JoinGroup),
            0x0051 => Ok(Self::CommitOffset),
            0x0052 => Ok(Self::FetchOffset),
            0x0070 => Ok(Self::CreateTopic),
            0x0071 => Ok(Self::DeleteTopic),
            0x0075 => Ok(Self::ExplainState),
            other => Err(ProtocolError::UnknownOpcode(other)),
        }
    }
}

/// Bitmask flags carried in bytes `16..18` of [`FrameHeader`].
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct FrameFlags(u16);

impl FrameFlags {
    /// Empty request flags.
    pub const NONE: Self = Self(0);
    /// Marks a frame as a response to a prior client request.
    pub const IS_RESPONSE: u16 = 0x0001;
    /// Marks a response frame whose payload is an `ErrorEnvelope`.
    pub const IS_ERROR: u16 = 0x0002;
    /// Marks a frame with a compressed payload.
    pub const COMPRESSED: u16 = 0x0004;

    /// Wraps raw wire flag bits.
    #[must_use]
    pub const fn from_bits(bits: u16) -> Self {
        Self(bits)
    }

    /// Returns raw flag bits.
    #[must_use]
    pub const fn bits(self) -> u16 {
        self.0
    }

    /// Returns `true` if `IS_RESPONSE` is set.
    #[must_use]
    pub const fn is_response(self) -> bool {
        (self.0 & Self::IS_RESPONSE) != 0
    }

    /// Returns `true` if `IS_ERROR` is set.
    #[must_use]
    pub const fn is_error(self) -> bool {
        (self.0 & Self::IS_ERROR) != 0
    }
}

/// Decoded 20-byte Big-Endian frame header.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FrameHeader {
    /// Wire protocol version (`1`).
    pub protocol_version: u16,
    /// RPC opcode.
    pub opcode: Opcode,
    /// Client-assigned correlation identifier for full-duplex multiplexing.
    pub correlation_id: u64,
    /// Frame bitmask flags.
    pub flags: FrameFlags,
}

/// Complete binary wire frame (header + Protobuf payload bytes).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Frame {
    /// Decoded frame header.
    pub header: FrameHeader,
    /// Protobuf-encoded message body.
    pub payload: Bytes,
}

impl Frame {
    /// Constructs a v1 request frame.
    #[must_use]
    pub const fn request(opcode: Opcode, correlation_id: u64, payload: Bytes) -> Self {
        Self {
            header: FrameHeader {
                protocol_version: PROTOCOL_VERSION_V1,
                opcode,
                correlation_id,
                flags: FrameFlags::NONE,
            },
            payload,
        }
    }

    /// Constructs a v1 success response frame.
    #[must_use]
    pub const fn response(opcode: Opcode, correlation_id: u64, payload: Bytes) -> Self {
        Self {
            header: FrameHeader {
                protocol_version: PROTOCOL_VERSION_V1,
                opcode,
                correlation_id,
                flags: FrameFlags::from_bits(FrameFlags::IS_RESPONSE),
            },
            payload,
        }
    }

    /// Constructs a v1 error response frame.
    #[must_use]
    pub const fn error_response(opcode: Opcode, correlation_id: u64, payload: Bytes) -> Self {
        Self {
            header: FrameHeader {
                protocol_version: PROTOCOL_VERSION_V1,
                opcode,
                correlation_id,
                flags: FrameFlags::from_bits(FrameFlags::IS_RESPONSE | FrameFlags::IS_ERROR),
            },
            payload,
        }
    }

    /// Encodes the frame into a length-prefixed big-endian byte buffer.
    pub fn encode(&self, max_frame_bytes: usize) -> ProtocolResult<Bytes> {
        let frame_len = HEADER_BODY_LEN.checked_add(self.payload.len()).ok_or(
            ProtocolError::FrameTooLarge {
                actual: usize::MAX,
                limit: max_frame_bytes,
            },
        )?;
        if frame_len > max_frame_bytes {
            return Err(ProtocolError::FrameTooLarge {
                actual: frame_len,
                limit: max_frame_bytes,
            });
        }
        let frame_len_u32 = u32::try_from(frame_len).map_err(|_| ProtocolError::FrameTooLarge {
            actual: frame_len,
            limit: max_frame_bytes,
        })?;

        let mut buf = BytesMut::with_capacity(4 + frame_len);
        buf.put_u32(frame_len_u32);
        buf.put_u16(self.header.protocol_version);
        buf.put_u16(self.header.opcode as u16);
        buf.put_u64(self.header.correlation_id);
        buf.put_u16(self.header.flags.bits());
        buf.put_u16(0); // header_ext_len = 0 in v1
        buf.extend_from_slice(&self.payload);
        Ok(buf.freeze())
    }

    /// Attempts to decode one complete frame from `src`, supporting arbitrary TCP chunking.
    ///
    /// Returns `Ok(None)` when more bytes must be read from the socket.
    pub fn decode_from(src: &mut BytesMut, max_frame_bytes: usize) -> ProtocolResult<Option<Self>> {
        if src.len() < 4 {
            return Ok(None);
        }

        let frame_len = u32::from_be_bytes([src[0], src[1], src[2], src[3]]) as usize;
        if frame_len < HEADER_BODY_LEN {
            return Err(ProtocolError::FrameTooSmall { length: frame_len });
        }
        if frame_len > max_frame_bytes {
            return Err(ProtocolError::FrameTooLarge {
                actual: frame_len,
                limit: max_frame_bytes,
            });
        }

        let total_len = 4usize
            .checked_add(frame_len)
            .ok_or(ProtocolError::FrameTooLarge {
                actual: usize::MAX,
                limit: max_frame_bytes,
            })?;
        if src.len() < total_len {
            return Ok(None);
        }

        let mut raw = src.split_to(total_len).freeze();
        raw.advance(4); // skip frame_len

        let protocol_version = raw.get_u16();
        if protocol_version != PROTOCOL_VERSION_V1 {
            return Err(ProtocolError::UnsupportedVersion {
                found: protocol_version,
            });
        }
        let opcode = Opcode::from_u16(raw.get_u16())?;
        let correlation_id = raw.get_u64();
        let flags = FrameFlags::from_bits(raw.get_u16());
        let header_ext_len = usize::from(raw.get_u16());

        if header_ext_len > raw.len() {
            return Err(ProtocolError::InvalidHeaderExtension {
                ext_len: header_ext_len,
                available: raw.len(),
            });
        }
        raw.advance(header_ext_len);

        Ok(Some(Self {
            header: FrameHeader {
                protocol_version,
                opcode,
                correlation_id,
                flags,
            },
            payload: raw,
        }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn handles_partial_reads_and_roundtrips() {
        let frame = Frame::request(Opcode::Heartbeat, 42, Bytes::from_static(b"ping"));
        let wire = frame.encode(1024).unwrap();

        let mut buf = BytesMut::new();
        // Feed 1 byte at a time to verify partial-read safety.
        for &byte in &wire[..wire.len() - 1] {
            buf.put_u8(byte);
            assert!(Frame::decode_from(&mut buf, 1024).unwrap().is_none());
        }
        buf.put_u8(wire[wire.len() - 1]);
        let decoded = Frame::decode_from(&mut buf, 1024).unwrap().unwrap();
        assert_eq!(decoded, frame);
        assert!(buf.is_empty());
    }

    #[test]
    fn rejects_oversized_frame_before_reading_body() {
        let mut buf = BytesMut::new();
        buf.put_u32(99_999);
        assert!(matches!(
            Frame::decode_from(&mut buf, 4096),
            Err(ProtocolError::FrameTooLarge {
                actual: 99_999,
                limit: 4096
            })
        ));
    }
}
