//! Structured logging and tracing initialization.

use serde::{Deserialize, Serialize};
use tracing_subscriber::EnvFilter;

use crate::error::{Result, StrataError};

/// Output format for structured broker and CLI logs.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LogFormat {
    /// Human-readable formatted logs for local development.
    #[default]
    Pretty,
    /// Machine-readable newline-delimited JSON logs for production.
    Json,
}

/// Initializes the global `tracing` subscriber with the specified level filter and format.
///
/// Uses `try_init` so repeated calls in tests do not panic.
pub fn init_tracing(default_level: &str, format: LogFormat) -> Result<()> {
    let filter = EnvFilter::try_from_default_env()
        .or_else(|_| EnvFilter::try_new(default_level))
        .map_err(|e| StrataError::InvalidConfig {
            message: format!("invalid log_level '{default_level}': {e}"),
            explanation: None,
        })?;

    let result = match format {
        LogFormat::Pretty => tracing_subscriber::fmt()
            .with_env_filter(filter)
            .with_target(true)
            .try_init(),
        LogFormat::Json => tracing_subscriber::fmt()
            .with_env_filter(filter)
            .with_target(true)
            .json()
            .try_init(),
    };

    // Ignore already-initialized errors in multi-test processes.
    if let Err(err) = result {
        tracing::debug!("tracing subscriber already initialized: {err}");
    }
    Ok(())
}
