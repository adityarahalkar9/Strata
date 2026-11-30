//! Strongly typed identifiers and redacted secret wrappers.

use std::fmt;

use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::error::{Result, StrataError};

/// Globally unique identifier for a Strata cluster.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(transparent)]
pub struct ClusterId(Uuid);

impl ClusterId {
    /// Generates a new random v4 `ClusterId`.
    #[must_use]
    pub fn new() -> Self {
        Self(Uuid::new_v4())
    }

    /// Creates a `ClusterId` from an existing [`Uuid`].
    #[must_use]
    pub const fn from_uuid(uuid: Uuid) -> Self {
        Self(uuid)
    }

    /// Returns the underlying [`Uuid`].
    #[must_use]
    pub const fn as_uuid(self) -> Uuid {
        self.0
    }
}

impl Default for ClusterId {
    fn default() -> Self {
        Self::new()
    }
}

impl fmt::Display for ClusterId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.0)
    }
}

/// Unique numeric identifier for a broker within a cluster.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(transparent)]
pub struct BrokerId(u64);

impl BrokerId {
    /// Creates a validated `BrokerId` (must be greater than zero).
    pub fn new(id: u64) -> Result<Self> {
        if id == 0 {
            return Err(StrataError::InvalidIdentifier {
                kind: "BrokerId",
                reason: "broker_id must be >= 1".to_owned(),
            });
        }
        Ok(Self(id))
    }

    /// Returns the raw `u64` value.
    #[must_use]
    pub const fn as_u64(self) -> u64 {
        self.0
    }
}

impl fmt::Display for BrokerId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "broker-{}", self.0)
    }
}

/// Immutable UUID-backed identifier for a topic.
///
/// Using an immutable UUID ensures deleted and recreated topics with the same name
/// cannot accidentally inherit stale producer or consumer state.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(transparent)]
pub struct TopicId(Uuid);

impl TopicId {
    /// Generates a new random v4 `TopicId`.
    #[must_use]
    pub fn new() -> Self {
        Self(Uuid::new_v4())
    }

    /// Creates a `TopicId` from an existing [`Uuid`].
    #[must_use]
    pub const fn from_uuid(uuid: Uuid) -> Self {
        Self(uuid)
    }

    /// Returns the underlying [`Uuid`].
    #[must_use]
    pub const fn as_uuid(self) -> Uuid {
        self.0
    }
}

impl Default for TopicId {
    fn default() -> Self {
        Self::new()
    }
}

impl fmt::Display for TopicId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.0)
    }
}

/// Zero-based partition index within a topic.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(transparent)]
pub struct PartitionId(u32);

impl PartitionId {
    /// Creates a `PartitionId` from a `u32`.
    #[must_use]
    pub const fn new(id: u32) -> Self {
        Self(id)
    }

    /// Returns the raw `u32` value.
    #[must_use]
    pub const fn as_u32(self) -> u32 {
        self.0
    }
}

impl fmt::Display for PartitionId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "p{}", self.0)
    }
}

/// Identifier for a Raft consensus group hosted by a broker.
///
/// `GroupId::CONTROLLER` (`0`) is reserved for the replicated metadata controller.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(transparent)]
pub struct GroupId(u64);

impl GroupId {
    /// Reserved Raft group ID for the authoritative metadata controller.
    pub const CONTROLLER: Self = Self(0);

    /// Creates a `GroupId` from a `u64`.
    #[must_use]
    pub const fn new(id: u64) -> Self {
        Self(id)
    }

    /// Returns `true` if this group is the metadata controller group.
    #[must_use]
    pub const fn is_controller(self) -> bool {
        self.0 == 0
    }

    /// Returns the raw `u64` value.
    #[must_use]
    pub const fn as_u64(self) -> u64 {
        self.0
    }
}

impl fmt::Display for GroupId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if self.is_controller() {
            write!(f, "group-controller(0)")
        } else {
            write!(f, "group-{}", self.0)
        }
    }
}

/// Monotonically increasing logical event offset within a single partition.
///
/// Strictly decoupled from [`RaftLogIndex`].
#[derive(
    Debug, Default, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize,
)]
#[serde(transparent)]
pub struct EventOffset(u64);

impl EventOffset {
    /// The initial offset (`0`) of a newly created partition.
    pub const ZERO: Self = Self(0);

    /// Creates an `EventOffset` from a `u64`.
    #[must_use]
    pub const fn new(offset: u64) -> Self {
        Self(offset)
    }

    /// Returns the raw `u64` value.
    #[must_use]
    pub const fn as_u64(self) -> u64 {
        self.0
    }

    /// Checked addition returning `None` on overflow.
    #[must_use]
    pub const fn checked_add(self, delta: u64) -> Option<Self> {
        match self.0.checked_add(delta) {
            Some(next) => Some(Self(next)),
            None => None,
        }
    }
}

impl fmt::Display for EventOffset {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.0)
    }
}

/// Internal Raft log index within a consensus group.
///
/// Strictly decoupled from logical [`EventOffset`].
#[derive(
    Debug, Default, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize,
)]
#[serde(transparent)]
pub struct RaftLogIndex(u64);

impl RaftLogIndex {
    /// Creates a `RaftLogIndex` from a `u64`.
    #[must_use]
    pub const fn new(index: u64) -> Self {
        Self(index)
    }

    /// Returns the raw `u64` value.
    #[must_use]
    pub const fn as_u64(self) -> u64 {
        self.0
    }
}

impl fmt::Display for RaftLogIndex {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "raft#{}", self.0)
    }
}

/// Cluster-assigned identity for an idempotent producer.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(transparent)]
pub struct ProducerId(u64);

impl ProducerId {
    /// Creates a `ProducerId` from a `u64`.
    #[must_use]
    pub const fn new(id: u64) -> Self {
        Self(id)
    }

    /// Returns the raw `u64` value.
    #[must_use]
    pub const fn as_u64(self) -> u64 {
        self.0
    }
}

/// Monotonic fencing epoch for an idempotent producer.
#[derive(
    Debug, Default, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize,
)]
#[serde(transparent)]
pub struct ProducerEpoch(u32);

impl ProducerEpoch {
    /// Creates a `ProducerEpoch` from a `u32`.
    #[must_use]
    pub const fn new(epoch: u32) -> Self {
        Self(epoch)
    }

    /// Returns the raw `u32` value.
    #[must_use]
    pub const fn as_u32(self) -> u32 {
        self.0
    }
}

/// Validated tenant namespace identifier (`1..=64` ASCII `[a-z0-9_-]`).
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(transparent)]
pub struct TenantId(String);

impl TenantId {
    /// Maximum allowed length of a tenant identifier.
    pub const MAX_LEN: usize = 64;

    /// Creates a validated `TenantId`.
    pub fn new(value: impl Into<String>) -> Result<Self> {
        let s = value.into();
        if s.is_empty() || s.len() > Self::MAX_LEN {
            return Err(StrataError::InvalidIdentifier {
                kind: "TenantId",
                reason: format!("length must be between 1 and {} bytes", Self::MAX_LEN),
            });
        }
        if !s
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-' || b == b'_')
        {
            return Err(StrataError::InvalidIdentifier {
                kind: "TenantId",
                reason: "must contain only lowercase ASCII letters, digits, '-', or '_'".to_owned(),
            });
        }
        Ok(Self(s))
    }

    /// Returns the tenant identifier as a string slice.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for TenantId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// Redacted wrapper for sensitive credentials and tokens.
///
/// Both [`fmt::Debug`] and [`fmt::Display`] always emit `[REDACTED]` so secrets
/// cannot accidentally leak into structured logs, errors, or diagnostic bundles.
#[derive(Clone, PartialEq, Eq, Deserialize)]
#[serde(transparent)]
pub struct SecretString(String);

impl SecretString {
    /// Wraps a secret string.
    #[must_use]
    pub fn new(secret: impl Into<String>) -> Self {
        Self(secret.into())
    }

    /// Explicitly exposes the inner secret when required at an auth boundary.
    #[must_use]
    pub fn expose_secret(&self) -> &str {
        &self.0
    }
}

impl fmt::Debug for SecretString {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("[REDACTED]")
    }
}

impl fmt::Display for SecretString {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("[REDACTED]")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn broker_id_rejects_zero() {
        assert!(BrokerId::new(0).is_err());
        assert_eq!(BrokerId::new(1).unwrap().as_u64(), 1);
    }

    #[test]
    fn tenant_id_validation_enforces_charset_and_bounds() {
        assert!(TenantId::new("prod-edge_01").is_ok());
        assert!(TenantId::new("").is_err());
        assert!(TenantId::new("UpperCase").is_err());
        assert!(TenantId::new("bad/slash").is_err());
        assert!(TenantId::new("a".repeat(65)).is_err());
    }

    #[test]
    fn secret_string_redacts_debug_and_display() {
        let secret = SecretString::new("super-secret-token");
        assert_eq!(format!("{secret}"), "[REDACTED]");
        assert_eq!(format!("{secret:?}"), "[REDACTED]");
        assert_eq!(secret.expose_secret(), "super-secret-token");
    }

    #[test]
    fn event_offset_checked_add_prevents_overflow() {
        assert_eq!(
            EventOffset::new(10).checked_add(5),
            Some(EventOffset::new(15))
        );
        assert_eq!(EventOffset::new(u64::MAX).checked_add(1), None);
    }
}
