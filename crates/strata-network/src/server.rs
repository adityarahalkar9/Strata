//! Bounded-resource async TCP server with connection caps and byte-budget admission control.

use std::future::Future;
use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use bytes::{Bytes, BytesMut};
use prost::Message;
use strata_core::ResourceBudget;
use strata_protocol::{ErrorEnvelope, Frame};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{Semaphore, mpsc};
use tokio::task::JoinHandle;
use tracing::{debug, warn};

use crate::error::NetworkResult;
use crate::transport::{read_frame, write_frame};

/// Async request handler invoked for each admitted wire [`Frame`].
pub trait FrameHandler: Send + Sync + 'static {
    /// Processes an incoming request frame and returns the response frame.
    fn handle(&self, request: Frame) -> Pin<Box<dyn Future<Output = Frame> + Send + '_>>;
}

/// Configuration for [`TcpServer`].
#[derive(Debug, Clone)]
pub struct ServerConfig {
    /// Maximum frame size in bytes accepted on this listener.
    pub max_frame_bytes: usize,
    /// Global maximum concurrent TCP connections.
    pub max_connections: usize,
    /// Maximum concurrent in-flight requests per TCP connection.
    pub max_in_flight_per_conn: usize,
    /// Timeout waiting for byte-budget permits before rejecting with `backpressure`.
    pub budget_acquire_timeout: Duration,
    /// Shared network memory byte budget across all connections.
    pub network_budget: ResourceBudget,
}

/// Asynchronous TCP server enforcing connection limits and byte-budget backpressure.
pub struct TcpServer {
    local_addr: SocketAddr,
    handle: JoinHandle<()>,
}

impl TcpServer {
    /// Binds to `bind_addr` and spawns the accept loop.
    pub async fn bind_and_serve<H>(
        bind_addr: SocketAddr,
        cfg: ServerConfig,
        handler: Arc<H>,
    ) -> NetworkResult<Self>
    where
        H: FrameHandler,
    {
        let listener = TcpListener::bind(bind_addr).await?;
        let local_addr = listener.local_addr()?;
        let conn_limit = Arc::new(Semaphore::new(cfg.max_connections.max(1)));

        let handle = tokio::spawn(async move {
            loop {
                let Ok(permit) = Arc::clone(&conn_limit).acquire_owned().await else {
                    break;
                };
                match listener.accept().await {
                    Ok((stream, peer_addr)) => {
                        let conn_cfg = cfg.clone();
                        let conn_handler = Arc::clone(&handler);
                        tokio::spawn(async move {
                            let _conn_permit = permit;
                            if let Err(err) =
                                serve_connection(stream, conn_cfg, conn_handler).await
                            {
                                debug!(%peer_addr, error = %err, "connection closed");
                            }
                        });
                    }
                    Err(err) => {
                        warn!(error = %err, "TCP accept error");
                    }
                }
            }
        });

        Ok(Self { local_addr, handle })
    }

    /// Returns the actual bound socket address (useful when binding port `0`).
    #[must_use]
    pub const fn local_addr(&self) -> SocketAddr {
        self.local_addr
    }

    /// Stops the server accept loop.
    pub fn abort(self) {
        self.handle.abort();
    }
}

async fn serve_connection<H: FrameHandler>(
    stream: TcpStream,
    cfg: ServerConfig,
    handler: Arc<H>,
) -> NetworkResult<()> {
    stream.set_nodelay(true)?;
    let (mut reader, mut writer) = stream.into_split();

    let max_in_flight = cfg.max_in_flight_per_conn.max(1);
    let in_flight = Arc::new(Semaphore::new(max_in_flight));
    let (resp_tx, mut resp_rx) = mpsc::channel::<Frame>(max_in_flight);
    let max_frame = cfg.max_frame_bytes;

    let writer_task = tokio::spawn(async move {
        while let Some(frame) = resp_rx.recv().await {
            if write_frame(&mut writer, &frame, max_frame).await.is_err() {
                break;
            }
        }
    });

    let mut read_buf = BytesMut::with_capacity(4096);
    while let Some(frame) = read_frame(&mut reader, &mut read_buf, max_frame).await? {
        let Ok(in_flight_permit) = Arc::clone(&in_flight).acquire_owned().await else {
            break;
        };

        let frame_bytes = frame.payload.len().max(1);
        let budget_permit = match cfg
            .network_budget
            .acquire_timeout(frame_bytes, cfg.budget_acquire_timeout)
            .await
        {
            Ok(p) => p,
            Err(err) => {
                let env = ErrorEnvelope::new(
                    "backpressure",
                    true,
                    err.to_string(),
                    err.explanation(),
                );
                let err_frame = Frame::error_response(
                    frame.header.opcode,
                    frame.header.correlation_id,
                    Bytes::from(env.encode_to_vec()),
                );
                let _ = resp_tx.send(err_frame).await;
                continue;
            }
        };

        let tx = resp_tx.clone();
        let h = Arc::clone(&handler);
        tokio::spawn(async move {
            let _in_flight = in_flight_permit;
            let _budget = budget_permit;
            let response = h.handle(frame).await;
            let _ = tx.send(response).await;
        });
    }

    drop(resp_tx);
    let _ = writer_task.await;
    Ok(())
}

#[cfg(test)]
mod tests {
    use prost::Message;
    use strata_protocol::{
        HandshakeRequest, HandshakeResponse, HeartbeatRequest, HeartbeatResponse, Opcode,
        PROTOCOL_VERSION_V1,
    };

    use super::*;
    use crate::client::{ClientConfig, MultiplexedClient};

    struct TestHandler;

    impl FrameHandler for TestHandler {
        fn handle(&self, request: Frame) -> Pin<Box<dyn Future<Output = Frame> + Send + '_>> {
            Box::pin(async move {
                let corr = request.header.correlation_id;
                match request.header.opcode {
                    Opcode::Handshake => {
                        let req = HandshakeRequest::decode(request.payload.as_ref()).unwrap();
                        let resp = HandshakeResponse {
                            negotiated_protocol_version: req
                                .max_protocol_version
                                .min(u32::from(PROTOCOL_VERSION_V1)),
                            granted_capabilities: req.requested_capabilities,
                            max_frame_bytes: 1024 * 1024,
                            max_in_flight_requests: 64,
                            heartbeat_interval_ms: 5000,
                            cluster_id: "test-cluster".to_owned(),
                            broker_id: 1,
                        };
                        Frame::response(
                            Opcode::Handshake,
                            corr,
                            Bytes::from(resp.encode_to_vec()),
                        )
                    }
                    Opcode::Heartbeat => {
                        let req = HeartbeatRequest::decode(request.payload.as_ref()).unwrap();
                        let resp = HeartbeatResponse {
                            broker_timestamp_ms: req.client_timestamp_ms + 1,
                        };
                        Frame::response(
                            Opcode::Heartbeat,
                            corr,
                            Bytes::from(resp.encode_to_vec()),
                        )
                    }
                    other => {
                        let env = ErrorEnvelope::new("unsupported", false, "unsupported", None);
                        Frame::error_response(other, corr, Bytes::from(env.encode_to_vec()))
                    }
                }
            })
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn multiplexed_client_and_server_handle_concurrent_requests() {
        let budget = ResourceBudget::new("test_net", 1024 * 1024).unwrap();
        let server_cfg = ServerConfig {
            max_frame_bytes: 1024 * 1024,
            max_connections: 16,
            max_in_flight_per_conn: 64,
            budget_acquire_timeout: Duration::from_millis(50),
            network_budget: budget,
        };
        let server = TcpServer::bind_and_serve(
            "127.0.0.1:0".parse().unwrap(),
            server_cfg,
            Arc::new(TestHandler),
        )
        .await
        .unwrap();

        let client = MultiplexedClient::connect(server.local_addr(), ClientConfig::default())
            .await
            .unwrap();

        // 1. Handshake negotiation.
        let hs_req = HandshakeRequest {
            client_software_name: "strata-test".to_owned(),
            client_software_version: "0.1.0".to_owned(),
            min_protocol_version: 1,
            max_protocol_version: 1,
            requested_capabilities: 0x03,
        };
        let hs_frame = client
            .send_request(
                Opcode::Handshake,
                Bytes::from(hs_req.encode_to_vec()),
                Duration::from_secs(2),
            )
            .await
            .unwrap();
        assert!(hs_frame.header.flags.is_response());
        let hs_resp = HandshakeResponse::decode(hs_frame.payload.as_ref()).unwrap();
        assert_eq!(hs_resp.negotiated_protocol_version, 1);
        assert_eq!(hs_resp.broker_id, 1);

        // 2. Fire 16 concurrent multiplexed heartbeats over the single TCP connection.
        let mut handles = Vec::new();
        for i in 0..16i64 {
            let c = client.clone();
            handles.push(tokio::spawn(async move {
                let req = HeartbeatRequest {
                    client_timestamp_ms: 1000 + i,
                };
                let frame = c
                    .send_request(
                        Opcode::Heartbeat,
                        Bytes::from(req.encode_to_vec()),
                        Duration::from_secs(2),
                    )
                    .await
                    .unwrap();
                let resp = HeartbeatResponse::decode(frame.payload.as_ref()).unwrap();
                assert_eq!(resp.broker_timestamp_ms, 1000 + i + 1);
            }));
        }
        for h in handles {
            h.await.unwrap();
        }

        server.abort();
    }
}
