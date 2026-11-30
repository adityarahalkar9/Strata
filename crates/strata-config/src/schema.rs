//! Versioned configuration schema and validation invariants.

use std::net::SocketAddr;
use std::path::PathBuf;

use serde::{Deserialize, Serialize};
use strata_core::telemetry::LogFormat;
use strata_core::{
    BrokerId, ExplanationReason, OperationalExplanation, Result, StrataError,
};

/// Currently supported configuration schema version.
pub const CURRENT_SCHEMA_VERSION: u32 = 1;

/// Deployment profile separating laptop development from production safety rules.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DeploymentProfile {
    /// Lightweight local development profile (loopback defaults, reduced memory budgets).
    LocalDev,
    /// Strict production profile (forbids insecure transport and unsafe durability modes).
    Production,
}

/// Storage engine persistence durability policy.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DurabilityMode {
    /// Synchronizes data to disk on quorum before client acknowledgement.
    StrictSync,
    /// Batches concurrent appends within `group_commit_max_wait_us` before `sync_data`.
    BoundedGroupCommit,
    /// Page-cache only; strictly forbidden in production profiles.
    UnsafeDevOnly,
}

/// Transport security mode for broker listeners.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SecurityMode {
    /// TLS 1.2/1.3 for client/admin listeners and mTLS for inter-broker replication.
    TlsMtls,
    /// Unencrypted local loopback-only development mode (requires explicit opt-in).
    InsecureLocalDev,
}

/// Top-level Strata broker configuration.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StrataConfig {
    /// Configuration schema version (must equal [`CURRENT_SCHEMA_VERSION`]).
    pub schema_version: u32,
    /// Deployment profile governing safety invariants.
    pub profile: DeploymentProfile,
    /// Broker identity and local storage root.
    pub broker: BrokerSection,
    /// Network listener addresses and framing limits.
    pub network: NetworkSection,
    /// Durable storage engine tuning and durability policy.
    pub storage: StorageSection,
    /// Explicit memory and queue resource budgets.
    pub resources: ResourcesSection,
    /// Transport security and certificate paths.
    pub security: SecuritySection,
    /// Structured logging and telemetry settings.
    pub observability: ObservabilitySection,
}

/// Broker identity and failure-domain placement settings.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BrokerSection {
    /// Unique numeric broker identifier (`>= 1`).
    pub broker_id: u64,
    /// Logical cluster name.
    pub cluster_name: String,
    /// Failure-domain label used for replica placement (e.g., `az-1`, `rack-a`).
    pub failure_domain: String,
    /// Root directory for Raft journals and materialized partition segments.
    pub data_dir: PathBuf,
}

/// Network listeners and protocol framing limits.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct NetworkSection {
    /// Bind address for client produce/fetch traffic.
    pub client_bind: SocketAddr,
    /// Bind address for administrative RPCs (`stratactl`, `Strata Console`).
    pub admin_bind: SocketAddr,
    /// Bind address for inter-broker Raft replication.
    pub replication_bind: SocketAddr,
    /// Bind address for HTTP `/healthz`, `/readyz`, and `/metrics`.
    pub health_bind: SocketAddr,
    /// Hard upper bound on a single network frame in bytes.
    pub max_frame_bytes: u32,
    /// Maximum concurrent in-flight requests per connection.
    pub max_in_flight_requests: u32,
    /// Global maximum concurrent TCP connections.
    pub max_connections: u32,
}

/// Segmented storage engine parameters.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StorageSection {
    /// Durability policy for Raft WAL and event segments.
    pub durability_mode: DurabilityMode,
    /// Maximum wait window in microseconds for `BoundedGroupCommit`.
    pub group_commit_max_wait_us: u64,
    /// Maximum size of a single `.seg` file before rotation.
    pub segment_max_bytes: u64,
    /// Byte interval between sparse `.oidx` index entries.
    pub index_interval_bytes: u32,
    /// Number of dedicated blocking storage worker threads.
    pub storage_worker_threads: usize,
}

/// Explicit broker memory and queue budgets in bytes.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ResourcesSection {
    /// Total broker memory budget in bytes.
    pub max_broker_memory_bytes: u64,
    /// Global network buffer budget in bytes.
    pub max_network_memory_bytes: u64,
    /// Storage worker submission queue budget in bytes.
    pub max_storage_queue_bytes: u64,
    /// Inter-broker replication queue budget in bytes.
    pub max_replication_queue_bytes: u64,
}

/// Security and TLS/mTLS configuration.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SecuritySection {
    /// Transport security mode.
    pub mode: SecurityMode,
    /// Explicit opt-in required to run in [`SecurityMode::InsecureLocalDev`].
    #[serde(default)]
    pub allow_insecure_local_dev: bool,
    /// Path to broker TLS certificate PEM file.
    pub tls_cert_path: Option<PathBuf>,
    /// Path to broker TLS private key PEM file.
    pub tls_key_path: Option<PathBuf>,
    /// Path to cluster CA bundle PEM file for mTLS peer verification.
    pub cluster_ca_path: Option<PathBuf>,
}

/// Logging and observability configuration.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ObservabilitySection {
    /// Default `tracing` filter directive (e.g., `info`, `strata_storage=debug`).
    pub log_level: String,
    /// Structured log format (`pretty` or `json`).
    pub log_format: LogFormat,
}

impl StrataConfig {
    /// Validates all schema, security, durability, and resource-budget invariants.
    pub fn validate(&self) -> Result<()> {
        if self.schema_version != CURRENT_SCHEMA_VERSION {
            return Err(config_err(
                format!(
                    "unsupported schema_version {} (expected {})",
                    self.schema_version, CURRENT_SCHEMA_VERSION
                ),
                "Update configuration file to schema_version = 1",
            ));
        }

        BrokerId::new(self.broker.broker_id)?;
        if self.broker.cluster_name.trim().is_empty() {
            return Err(config_err(
                "broker.cluster_name must not be empty",
                "Set a non-empty broker.cluster_name",
            ));
        }
        if self.broker.failure_domain.trim().is_empty() {
            return Err(config_err(
                "broker.failure_domain must not be empty",
                "Set broker.failure_domain (e.g. 'az-1' or 'local-dev-1')",
            ));
        }

        self.validate_network()?;
        self.validate_storage()?;
        self.validate_resources()?;
        self.validate_security()?;
        Ok(())
    }

    fn validate_network(&self) -> Result<()> {
        if self.network.max_frame_bytes < 1024 {
            return Err(config_err(
                "network.max_frame_bytes must be at least 1024 bytes",
                "Increase network.max_frame_bytes",
            ));
        }
        if self.network.max_in_flight_requests == 0 || self.network.max_connections == 0 {
            return Err(config_err(
                "network.max_in_flight_requests and network.max_connections must be >= 1",
                "Set positive network concurrency limits",
            ));
        }
        Ok(())
    }

    fn validate_storage(&self) -> Result<()> {
        if self.profile == DeploymentProfile::Production
            && self.storage.durability_mode == DurabilityMode::UnsafeDevOnly
        {
            return Err(config_err(
                "storage.durability_mode = 'unsafe_dev_only' is forbidden in production profile",
                "Use 'strict_sync' or 'bounded_group_commit' in production",
            ));
        }
        if self.storage.segment_max_bytes < 64 * 1024 {
            return Err(config_err(
                "storage.segment_max_bytes must be at least 64 KiB",
                "Increase storage.segment_max_bytes",
            ));
        }
        if self.storage.index_interval_bytes == 0 {
            return Err(config_err(
                "storage.index_interval_bytes must be >= 1",
                "Set storage.index_interval_bytes (recommended: 4096)",
            ));
        }
        if self.storage.storage_worker_threads == 0 {
            return Err(config_err(
                "storage.storage_worker_threads must be >= 1",
                "Set at least 1 dedicated storage worker thread",
            ));
        }
        Ok(())
    }

    fn validate_resources(&self) -> Result<()> {
        let total = self.resources.max_broker_memory_bytes;
        if total == 0 {
            return Err(config_err(
                "resources.max_broker_memory_bytes must be >= 1",
                "Configure a positive broker memory budget",
            ));
        }
        let sub_sum = self
            .resources
            .max_network_memory_bytes
            .saturating_add(self.resources.max_storage_queue_bytes)
            .saturating_add(self.resources.max_replication_queue_bytes);

        if sub_sum == 0 || sub_sum > total {
            return Err(config_err(
                format!(
                    "sum of subsystem budgets ({sub_sum} bytes) must be within 1..={total} bytes"
                ),
                "Ensure network + storage + replication budgets fit inside max_broker_memory_bytes",
            ));
        }
        Ok(())
    }

    fn validate_security(&self) -> Result<()> {
        match self.security.mode {
            SecurityMode::InsecureLocalDev => {
                if self.profile == DeploymentProfile::Production {
                    return Err(config_err(
                        "security.mode = 'insecure_local_dev' is forbidden in production profile",
                        "Switch security.mode to 'tls_mtls' and supply broker certificates",
                    ));
                }
                if !self.security.allow_insecure_local_dev {
                    return Err(config_err(
                        "insecure_local_dev requires security.allow_insecure_local_dev = true",
                        "Explicitly opt in for local development or enable tls_mtls",
                    ));
                }
                if !self.network.client_bind.ip().is_loopback() {
                    return Err(config_err(
                        "insecure_local_dev restricts network.client_bind to loopback addresses",
                        "Bind to 127.0.0.1 or ::1, or enable tls_mtls",
                    ));
                }
            }
            SecurityMode::TlsMtls => {
                if self.security.tls_cert_path.is_none()
                    || self.security.tls_key_path.is_none()
                    || self.security.cluster_ca_path.is_none()
                {
                    return Err(config_err(
                        "tls_mtls mode requires tls_cert_path, tls_key_path, and cluster_ca_path",
                        "Configure all three PEM paths under [security]",
                    ));
                }
            }
        }
        Ok(())
    }
}

fn config_err(message: impl Into<String>, action: &str) -> StrataError {
    let msg = message.into();
    let exp = OperationalExplanation::new(ExplanationReason::InvalidConfiguration, msg.clone())
        .with_action(action);
    StrataError::InvalidConfig {
        message: msg,
        explanation: Some(Box::new(exp)),
    }
}
