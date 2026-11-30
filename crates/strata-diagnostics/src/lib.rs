//! Sanitized, offline-inspectable operational diagnostic bundles.
//!
//! Excludes private keys, credentials, and raw message payloads by default.

use std::fs;
use std::path::Path;

use serde::{Deserialize, Serialize};
use strata_config::StrataConfig;
use strata_core::{BrokerId, ClusterId, OperationalExplanation, Result, StrataError};
use strata_security::AuditEvent;
use strata_storage::{IndexHealth, PartitionInspectionReport, SegmentHealth};

/// Sanitized storage summary for one partition (contains zero event payload bytes).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SanitizedPartitionSummary {
    /// Partition identifier label.
    pub partition_label: String,
    /// Manifest generation.
    pub manifest_generation: u64,
    /// Next logical offset.
    pub next_logical_offset: u64,
    /// Current retention floor offset.
    pub retention_floor_offset: u64,
    /// Total segment bytes on disk.
    pub total_segment_bytes: u64,
    /// `true` if all segments and indexes verified healthy.
    pub fully_healthy: bool,
    /// Any detected integrity anomalies.
    pub issues: Vec<String>,
}

impl SanitizedPartitionSummary {
    /// Converts a read-only [`PartitionInspectionReport`] into a sanitized summary.
    #[must_use]
    pub fn from_inspection(
        label: impl Into<String>,
        report: &PartitionInspectionReport,
    ) -> Self {
        let mut issues = Vec::new();
        for seg in &report.segments {
            match &seg.health {
                SegmentHealth::Healthy => {}
                SegmentHealth::TornTail { trailing_bytes } => {
                    issues.push(format!(
                        "segment {}: torn tail ({trailing_bytes} trailing bytes)",
                        seg.base_offset
                    ));
                }
                SegmentHealth::CorruptedCommitted {
                    byte_offset,
                    reason,
                } => {
                    issues.push(format!(
                        "segment {}: committed corruption at byte {byte_offset}: {reason}",
                        seg.base_offset
                    ));
                }
            }
            if seg.index_health == IndexHealth::MissingOrCorrupted {
                issues.push(format!(
                    "segment {}: missing or corrupted derived index",
                    seg.base_offset
                ));
            }
        }
        Self {
            partition_label: label.into(),
            manifest_generation: report.manifest_generation,
            next_logical_offset: report.next_logical_offset.as_u64(),
            retention_floor_offset: report.retention_floor_offset.as_u64(),
            total_segment_bytes: report.total_segment_bytes,
            fully_healthy: report.is_fully_healthy(),
            issues,
        }
    }
}

/// Self-contained, sanitized diagnostic bundle inspectable independently of a running cluster.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DiagnosticBundle {
    /// Bundle schema version.
    pub bundle_version: u32,
    /// Strata software version.
    pub strata_version: String,
    /// Cluster UUID.
    pub cluster_id: ClusterId,
    /// Broker ID.
    pub broker_id: BrokerId,
    /// Sanitized broker configuration (TLS private key paths redacted).
    pub config: StrataConfig,
    /// Partition storage integrity summaries.
    pub storage_summaries: Vec<SanitizedPartitionSummary>,
    /// Recent structured operational explanations.
    pub recent_explanations: Vec<OperationalExplanation>,
    /// Recent administrative/security audit records.
    pub audit_events: Vec<AuditEvent>,
}

impl DiagnosticBundle {
    /// Constructs a sanitized bundle, redacting sensitive key paths from `config`.
    #[must_use]
    pub fn new(
        cluster_id: ClusterId,
        broker_id: BrokerId,
        mut config: StrataConfig,
        storage_summaries: Vec<SanitizedPartitionSummary>,
        recent_explanations: Vec<OperationalExplanation>,
        audit_events: Vec<AuditEvent>,
    ) -> Self {
        if config.security.tls_key_path.is_some() {
            config.security.tls_key_path = Some("[REDACTED]".into());
        }
        Self {
            bundle_version: 1,
            strata_version: env!("CARGO_PKG_VERSION").to_owned(),
            cluster_id,
            broker_id,
            config,
            storage_summaries,
            recent_explanations,
            audit_events,
        }
    }

    /// Exports the diagnostic bundle as pretty JSON to `path`.
    pub fn export_json(&self, path: &Path) -> Result<()> {
        let bytes = serde_json::to_vec_pretty(self)
            .map_err(|e| StrataError::Internal(format!("failed to serialize bundle: {e}")))?;
        fs::write(path, bytes)
            .map_err(|e| StrataError::Internal(format!("failed to write bundle: {e}")))?;
        Ok(())
    }

    /// Loads an exported diagnostic bundle offline from `path`.
    pub fn load_json(path: &Path) -> Result<Self> {
        let raw = fs::read_to_string(path)
            .map_err(|e| StrataError::Internal(format!("failed to read bundle: {e}")))?;
        serde_json::from_str(&raw)
            .map_err(|e| StrataError::Internal(format!("failed to parse bundle: {e}")))
    }
}

#[cfg(test)]
mod tests {
    use strata_config::parse_and_validate;
    use strata_testkit::TestWorkspace;

    use super::*;

    const PROD_TOML: &str = include_str!("../../../configs/prod-broker.toml");

    #[test]
    fn diagnostic_bundle_redacts_tls_key_path_and_roundtrips() {
        let ws = TestWorkspace::new("diag-bundle").unwrap();
        let cfg = parse_and_validate(PROD_TOML, |_| None).unwrap();
        let bundle = DiagnosticBundle::new(
            ClusterId::new(),
            BrokerId::new(1).unwrap(),
            cfg,
            Vec::new(),
            Vec::new(),
            Vec::new(),
        );

        let out_path = ws.path().join("bundle.json");
        bundle.export_json(&out_path).unwrap();

        let raw = fs::read_to_string(&out_path).unwrap();
        assert!(!raw.contains("broker.key"));
        assert!(raw.contains("[REDACTED]"));

        let loaded = DiagnosticBundle::load_json(&out_path).unwrap();
        assert_eq!(loaded, bundle);
    }
}
