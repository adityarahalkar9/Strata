//! Role-based access control (RBAC), per-tenant quotas, and administrative audit logging.

use std::collections::{BTreeMap, BTreeSet};

use serde::{Deserialize, Serialize};
use strata_core::{ExplanationReason, OperationalExplanation, Result, StrataError, TenantId};

/// Fine-grained authorization permissions enforced at broker and admin boundaries.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Permission {
    /// Publish events to topics within the principal's tenant scope.
    TopicProduce,
    /// Consume events from topics within the principal's tenant scope.
    TopicConsume,
    /// Create new topics.
    TopicCreate,
    /// Delete existing topics.
    TopicDelete,
    /// Commit consumer group offsets.
    GroupCommit,
    /// Administratively reset consumer group offsets.
    GroupResetOffsets,
    /// Create and manage safe event replay sessions.
    ReplayExecute,
    /// Export sanitized operational diagnostic bundles.
    DiagnosticsExport,
    /// Full cluster administration.
    ClusterAdmin,
}

/// Authenticated caller identity scoped to a [`TenantId`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Principal {
    /// Principal identifier (e.g., mTLS certificate CN or service account ID).
    pub id: String,
    /// Tenant namespace owning this principal.
    pub tenant: TenantId,
    /// Assigned role names.
    pub roles: BTreeSet<String>,
}

/// Role-based access control policy evaluating permissions and tenant topic isolation.
#[derive(Debug, Default, Clone, Serialize, Deserialize)]
pub struct AccessControlPolicy {
    role_permissions: BTreeMap<String, BTreeSet<Permission>>,
}

impl AccessControlPolicy {
    /// Builds a default RBAC policy with `admin`, `producer`, `consumer`, and `operator` roles.
    #[must_use]
    pub fn standard() -> Self {
        let mut policy = Self::default();
        policy.define_role(
            "admin",
            [
                Permission::TopicProduce,
                Permission::TopicConsume,
                Permission::TopicCreate,
                Permission::TopicDelete,
                Permission::GroupCommit,
                Permission::GroupResetOffsets,
                Permission::ReplayExecute,
                Permission::DiagnosticsExport,
                Permission::ClusterAdmin,
            ],
        );
        policy.define_role("producer", [Permission::TopicProduce]);
        policy.define_role(
            "consumer",
            [Permission::TopicConsume, Permission::GroupCommit],
        );
        policy.define_role(
            "operator",
            [
                Permission::TopicCreate,
                Permission::DiagnosticsExport,
                Permission::ReplayExecute,
            ],
        );
        policy
    }

    /// Registers or replaces a role's granted permissions.
    pub fn define_role<I>(&mut self, role: impl Into<String>, perms: I)
    where
        I: IntoIterator<Item = Permission>,
    {
        self.role_permissions
            .insert(role.into(), perms.into_iter().collect());
    }

    /// Verifies that `principal` holds `required` permission and (if `topic_tenant` is supplied)
    /// belongs to the same tenant or holds [`Permission::ClusterAdmin`].
    pub fn authorize(
        &self,
        principal: &Principal,
        required: Permission,
        topic_tenant: Option<&TenantId>,
    ) -> Result<()> {
        let is_admin = self.has_permission(principal, Permission::ClusterAdmin);
        if !is_admin && !self.has_permission(principal, required) {
            return Err(StrataError::Unauthorized {
                reason: format!(
                    "principal '{}' lacks required permission '{required:?}'",
                    principal.id
                ),
            });
        }
        if let Some(target_tenant) = topic_tenant
            && !is_admin
            && &principal.tenant != target_tenant
        {
            return Err(StrataError::Unauthorized {
                reason: format!(
                    "cross-tenant access denied: principal tenant '{}' != resource tenant '{}'",
                    principal.tenant, target_tenant
                ),
            });
        }
        Ok(())
    }

    fn has_permission(&self, principal: &Principal, perm: Permission) -> bool {
        principal.roles.iter().any(|role| {
            self.role_permissions
                .get(role)
                .is_some_and(|perms| perms.contains(&perm))
        })
    }
}

/// Structured, secret-free audit record emitted for administrative and security events.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AuditEvent {
    /// UTC epoch timestamp in milliseconds.
    pub timestamp_ms: i64,
    /// Acting principal identifier.
    pub principal_id: String,
    /// Tenant namespace.
    pub tenant: String,
    /// Action performed (e.g., `topic.create`, `group.reset_offsets`, `authz.denied`).
    pub action: String,
    /// Target resource identifier (e.g., topic or group name).
    pub resource: String,
    /// Whether the action succeeded.
    pub allowed: bool,
}

/// Fixed-window per-tenant byte quota tracker.
#[derive(Debug, Default)]
pub struct TenantQuotaTracker {
    limits_bytes_per_sec: BTreeMap<TenantId, u64>,
    usage_window: BTreeMap<TenantId, (i64, u64)>,
}

impl TenantQuotaTracker {
    /// Configures a bytes-per-second quota for `tenant`.
    pub fn set_quota(&mut self, tenant: TenantId, bytes_per_sec: u64) {
        self.limits_bytes_per_sec.insert(tenant, bytes_per_sec);
    }

    /// Consumes `bytes` from `tenant`'s current 1-second window or returns a structured quota error.
    pub fn check_and_consume(&mut self, tenant: &TenantId, bytes: u64, now_sec: i64) -> Result<()> {
        let Some(&limit) = self.limits_bytes_per_sec.get(tenant) else {
            return Ok(());
        };
        let entry = self
            .usage_window
            .entry(tenant.clone())
            .or_insert((now_sec, 0));
        if entry.0 != now_sec {
            *entry = (now_sec, 0);
        }
        let projected = entry.1.saturating_add(bytes);
        if projected > limit {
            let exp = OperationalExplanation::new(
                ExplanationReason::QuotaExceeded,
                format!("Tenant '{tenant}' exceeded per-second byte quota ({limit} B/s)"),
            )
            .with_metric("tenant", tenant.as_str())
            .with_metric("limit_bytes_per_sec", limit.to_string())
            .with_metric("projected_bytes", projected.to_string())
            .with_action("Back off client traffic or increase tenant quota");
            return Err(StrataError::BudgetExhausted {
                budget_name: format!("tenant_quota:{tenant}"),
                requested_bytes: usize::try_from(bytes).unwrap_or(usize::MAX),
                explanation: Box::new(exp),
            });
        }
        entry.1 = projected;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rbac_enforces_permissions_and_tenant_isolation() {
        let policy = AccessControlPolicy::standard();
        let tenant_a = TenantId::new("tenant-a").unwrap();
        let tenant_b = TenantId::new("tenant-b").unwrap();

        let producer_a = Principal {
            id: "svc-ingest".to_owned(),
            tenant: tenant_a.clone(),
            roles: BTreeSet::from(["producer".to_owned()]),
        };

        assert!(
            policy
                .authorize(&producer_a, Permission::TopicProduce, Some(&tenant_a))
                .is_ok()
        );
        assert!(
            policy
                .authorize(&producer_a, Permission::TopicDelete, Some(&tenant_a))
                .is_err()
        );
        assert!(
            policy
                .authorize(&producer_a, Permission::TopicProduce, Some(&tenant_b))
                .is_err()
        );
    }

    #[test]
    fn tenant_quota_enforces_per_second_cap() {
        let mut quotas = TenantQuotaTracker::default();
        let tenant = TenantId::new("edge-1").unwrap();
        quotas.set_quota(tenant.clone(), 1000);

        assert!(quotas.check_and_consume(&tenant, 600, 10).is_ok());
        let err = quotas.check_and_consume(&tenant, 500, 10).unwrap_err();
        assert_eq!(
            err.explanation().unwrap().reason,
            ExplanationReason::QuotaExceeded
        );
        // Next second resets window cleanly.
        assert!(quotas.check_and_consume(&tenant, 500, 11).is_ok());
    }
}
