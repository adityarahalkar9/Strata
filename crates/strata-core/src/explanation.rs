//! Structured causal explanations for distributed operational events.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

/// Categorized root cause for an operational decision or degraded state.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ExplanationReason {
    /// A partition currently has no available quorum leader.
    PartitionUnavailable,
    /// A produce request was rejected before commitment.
    WriteRejected,
    /// A producer was fenced due to a stale epoch or invalid sequence.
    ProducerFenced,
    /// A consumer group triggered a partition rebalance.
    ConsumerRebalanced,
    /// A Raft follower replica is lagging behind the leader.
    ReplicaLagging,
    /// Segment retention cannot proceed (e.g., active readers or snapshot pin).
    RetentionBlocked,
    /// A node cannot participate in a Raft quorum.
    QuorumUnavailable,
    /// Storage engine detected committed corruption or critical I/O failure.
    StorageDegraded,
    /// Admission control applied backpressure due to exhausted resource budgets.
    BackpressureApplied,
    /// A tenant exceeded its configured resource or rate quota.
    QuotaExceeded,
    /// Configuration validation rejected an invalid or unsafe setting.
    InvalidConfiguration,
}

/// Machine- and human-readable explanation surfaced across protocol errors,
/// `stratactl cluster diagnose`, diagnostic bundles, and `Strata Console`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OperationalExplanation {
    /// Typed root-cause category.
    pub reason: ExplanationReason,
    /// Concise, factual summary of why the condition occurred.
    pub summary: String,
    /// Ordered list of contributing causal factors.
    pub factors: Vec<String>,
    /// Relevant point-in-time resource or consensus metrics (non-sensitive).
    pub metrics: BTreeMap<String, String>,
    /// Concrete operator actions to investigate or remediate.
    pub suggested_actions: Vec<String>,
}

impl OperationalExplanation {
    /// Creates a new `OperationalExplanation` with a reason and summary.
    #[must_use]
    pub fn new(reason: ExplanationReason, summary: impl Into<String>) -> Self {
        Self {
            reason,
            summary: summary.into(),
            factors: Vec::new(),
            metrics: BTreeMap::new(),
            suggested_actions: Vec::new(),
        }
    }

    /// Appends a contributing factor.
    #[must_use]
    pub fn with_factor(mut self, factor: impl Into<String>) -> Self {
        self.factors.push(factor.into());
        self
    }

    /// Attaches a point-in-time metric key/value pair.
    #[must_use]
    pub fn with_metric(mut self, key: impl Into<String>, value: impl Into<String>) -> Self {
        self.metrics.insert(key.into(), value.into());
        self
    }

    /// Appends a suggested operator action.
    #[must_use]
    pub fn with_action(mut self, action: impl Into<String>) -> Self {
        self.suggested_actions.push(action.into());
        self
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn explanation_serializes_cleanly_to_json() {
        let exp = OperationalExplanation::new(
            ExplanationReason::BackpressureApplied,
            "Network ingress memory budget exhausted",
        )
        .with_factor("global_network_memory reached 100% capacity")
        .with_metric("available_bytes", "0")
        .with_action("Inspect slow consumers or increase resources.max_network_memory_bytes");

        let json = serde_json::to_string(&exp).unwrap();
        let decoded: OperationalExplanation = serde_json::from_str(&json).unwrap();
        assert_eq!(decoded, exp);
    }
}
