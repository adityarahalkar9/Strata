//! Asynchronous Tokio TCP transport, multiplexed client, and bounded-resource server.

pub mod client;
pub mod error;
pub mod server;
pub mod transport;

pub use client::{ClientConfig, MultiplexedClient};
pub use error::{NetworkError, NetworkResult};
pub use server::{FrameHandler, ServerConfig, TcpServer};
pub use transport::{read_frame, write_frame};
