//! Structured error types for Strata's asynchronous TCP transport layer.

use std::io;

use strata_core::StrataError;
use strata_protocol::ProtocolError;
use thiserror::Error;

/// Convenience result alias for network operations.
pub type NetworkResult<T> = std::result::Result<T, NetworkError>;

/// Errors produced by TCP framing, multiplexing, timeouts, and admission control.
#[derive(Debug, Error)]
pub enum NetworkError {
    /// Underlying socket I/O error.
    #[error("network I/O error: {0}")]
    Io(#[from] io::Error),

    /// Wire framing or Protobuf decode error.
    #[error("wire protocol error: {0}")]
    Protocol(#[from] ProtocolError),

    /// Resource budget backpressure or core domain error.
    #[error("resource budget error: {0}")]
    Core(#[from] StrataError),

    /// Request did not receive a response within the configured timeout.
    #[error("request timed out after {timeout_ms} ms")]
    Timeout {
        /// Configured timeout duration in milliseconds.
        timeout_ms: u128,
    },

    /// Peer closed the TCP connection cleanly or unexpectedly.
    #[error("connection closed")]
    ConnectionClosed,
}
