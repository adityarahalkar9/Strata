//! Streaming async frame read/write helpers over Tokio sockets.

use bytes::BytesMut;
use strata_protocol::Frame;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

use crate::error::{NetworkError, NetworkResult};

/// Reads the next complete [`Frame`] from `reader`, preserving leftover bytes in `read_buf`.
///
/// Returns `Ok(None)` on a clean EOF at a frame boundary, or `Err(NetworkError::ConnectionClosed)`
/// if EOF occurs mid-frame.
pub async fn read_frame<R>(
    reader: &mut R,
    read_buf: &mut BytesMut,
    max_frame_bytes: usize,
) -> NetworkResult<Option<Frame>>
where
    R: AsyncRead + Unpin,
{
    loop {
        if let Some(frame) = Frame::decode_from(read_buf, max_frame_bytes)? {
            return Ok(Some(frame));
        }

        let bytes_read = reader.read_buf(read_buf).await?;
        if bytes_read == 0 {
            if read_buf.is_empty() {
                return Ok(None);
            }
            return Err(NetworkError::ConnectionClosed);
        }
    }
}

/// Encodes and writes a single [`Frame`] to `writer`, flushing the stream.
pub async fn write_frame<W>(
    writer: &mut W,
    frame: &Frame,
    max_frame_bytes: usize,
) -> NetworkResult<()>
where
    W: AsyncWrite + Unpin,
{
    let wire = frame.encode(max_frame_bytes)?;
    writer.write_all(&wire).await?;
    writer.flush().await?;
    Ok(())
}
