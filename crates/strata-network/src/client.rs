//! Full-duplex multiplexed async TCP client with bounded in-flight queues and timeouts.

use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::{Bytes, BytesMut};
use strata_protocol::{Frame, Opcode};
use tokio::net::TcpStream;
use tokio::sync::{mpsc, oneshot};

use crate::error::{NetworkError, NetworkResult};
use crate::transport::{read_frame, write_frame};

/// Configuration for [`MultiplexedClient`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ClientConfig {
    /// Maximum frame size accepted or sent in bytes.
    pub max_frame_bytes: usize,
    /// Maximum concurrent in-flight requests buffered on this connection.
    pub max_in_flight: usize,
}

impl Default for ClientConfig {
    fn default() -> Self {
        Self {
            max_frame_bytes: 16 * 1024 * 1024,
            max_in_flight: 256,
        }
    }
}

type PendingMap = Arc<Mutex<HashMap<u64, oneshot::Sender<Frame>>>>;

/// Full-duplex multiplexed TCP client correlating concurrent requests by `correlation_id`.
#[derive(Clone)]
pub struct MultiplexedClient {
    outbound_tx: mpsc::Sender<Frame>,
    pending: PendingMap,
    next_correlation_id: Arc<AtomicU64>,
}

impl MultiplexedClient {
    /// Connects to `addr` and spawns bounded reader/writer background tasks.
    pub async fn connect(addr: SocketAddr, cfg: ClientConfig) -> NetworkResult<Self> {
        let stream = TcpStream::connect(addr).await?;
        stream.set_nodelay(true)?;
        let (mut reader, mut writer) = stream.into_split();

        let (outbound_tx, mut outbound_rx) = mpsc::channel::<Frame>(cfg.max_in_flight.max(1));
        let pending: PendingMap = Arc::new(Mutex::new(HashMap::new()));
        let reader_pending = Arc::clone(&pending);

        let max_frame = cfg.max_frame_bytes;
        tokio::spawn(async move {
            while let Some(frame) = outbound_rx.recv().await {
                if write_frame(&mut writer, &frame, max_frame).await.is_err() {
                    break;
                }
            }
        });

        tokio::spawn(async move {
            let mut buf = BytesMut::with_capacity(4096);
            while let Ok(Some(frame)) = read_frame(&mut reader, &mut buf, max_frame).await {
                let tx = {
                    let mut guard = reader_pending
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner);
                    guard.remove(&frame.header.correlation_id)
                };
                if let Some(waiter) = tx {
                    let _ = waiter.send(frame);
                }
            }
            // Drop all remaining waiters on disconnect so callers fail fast.
            let mut guard = reader_pending
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            guard.clear();
        });

        Ok(Self {
            outbound_tx,
            pending,
            next_correlation_id: Arc::new(AtomicU64::new(1)),
        })
    }

    /// Sends a request frame and awaits its correlated response up to `timeout`.
    pub async fn send_request(
        &self,
        opcode: Opcode,
        payload: Bytes,
        timeout: Duration,
    ) -> NetworkResult<Frame> {
        let corr_id = self.next_correlation_id.fetch_add(1, Ordering::Relaxed);
        let (tx, rx) = oneshot::channel();
        {
            let mut guard = self
                .pending
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            guard.insert(corr_id, tx);
        }

        let frame = Frame::request(opcode, corr_id, payload);
        if self.outbound_tx.send(frame).await.is_err() {
            self.remove_pending(corr_id);
            return Err(NetworkError::ConnectionClosed);
        }

        match tokio::time::timeout(timeout, rx).await {
            Ok(Ok(response)) => Ok(response),
            Ok(Err(_)) => Err(NetworkError::ConnectionClosed),
            Err(_) => {
                self.remove_pending(corr_id);
                Err(NetworkError::Timeout {
                    timeout_ms: timeout.as_millis(),
                })
            }
        }
    }

    fn remove_pending(&self, corr_id: u64) {
        let mut guard = self
            .pending
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        guard.remove(&corr_id);
    }
}
