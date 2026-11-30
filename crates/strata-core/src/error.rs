//! Structured domain error types for Strata.

use thiserror::Error;

use crate::explanation::OperationalExplanation;
use crate::ids::BrokerId;

/// Convenience result alias for Strata operations.
pub type Result<T> = std::result::Result<T, StrataError>;

/// Top-level structured error type shared across Strata subsystems.
#[derive(Debug, Error)]
pub enum StrataError {
    /// An identifier failed syntactic or semantic validation.
    #[error("invalid {kind}: {reason}")]
    InvalidIdentifier {
        /// Identifier type name.
        kind: &'static str,
        /// Validation failure reason.
        reason: String,
    },

    /// Configuration loading or validation failed.
    #[error("configuration error: {message}")]
    InvalidConfig {
        /// Human-readable error message.
        message: String,
        /// Optional structured explanation.
        explanation: Option<Box<OperationalExplanation>>,
    },

    /// A bounded resource budget rejected or timed out an admission request.
    #[error("resource budget '{budget_name}' exhausted (requested {requested_bytes} bytes)")]
    BudgetExhausted {
        /// Name of the exhausted budget.
        budget_name: String,
        /// Requested allocation size in bytes.
        requested_bytes: usize,
        /// Structured causal explanation.
        explanation: Box<OperationalExplanation>,
    },

    /// Request targeted a broker that is not the current Raft leader.
    #[error("broker is not leader for requested group (hint: {leader_hint:?})")]
    NotLeader {
        /// Optional known leader broker ID.
        leader_hint: Option<BrokerId>,
    },

    /// Storage engine entered a degraded state (e.g., committed corruption).
    #[error("storage degraded: {message}")]
    StorageDegraded {
        /// Human-readable diagnostic summary.
        message: String,
        /// Structured causal explanation.
        explanation: Box<OperationalExplanation>,
    },

    /// Caller lacks authentication or authorization for the operation.
    #[error("unauthorized: {reason}")]
    Unauthorized {
        /// Sanitized reason for denial.
        reason: String,
    },

    /// Internal invariant or I/O failure.
    #[error("internal error: {0}")]
    Internal(String),
}

impl StrataError {
    /// Returns `true` when the caller may safely retry the operation with backoff.
    #[must_use]
    pub const fn retryable(&self) -> bool {
        matches!(self, Self::BudgetExhausted { .. } | Self::NotLeader { .. })
    }

    /// Returns the attached [`OperationalExplanation`], if present.
    #[must_use]
    pub fn explanation(&self) -> Option<&OperationalExplanation> {
        match self {
            Self::InvalidConfig { explanation, .. } => explanation.as_deref(),
            Self::BudgetExhausted { explanation, .. }
            | Self::StorageDegraded { explanation, .. } => Some(explanation.as_ref()),
            Self::InvalidIdentifier { .. }
            | Self::NotLeader { .. }
            | Self::Unauthorized { .. }
            | Self::Internal(_) => None,
        }
    }
}
