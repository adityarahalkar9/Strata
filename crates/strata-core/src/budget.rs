//! Bounded byte-based resource budgets for predictable admission control.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use tokio::sync::{OwnedSemaphorePermit, Semaphore};

use crate::error::{Result, StrataError};
use crate::explanation::{ExplanationReason, OperationalExplanation};

/// Thread-safe, byte-granular resource budget backed by a bounded semaphore.
///
/// Used across networking, storage queues, replication pipelines, and broker memory
/// pools to enforce predictable backpressure instead of unbounded allocation.
#[derive(Debug, Clone)]
pub struct ResourceBudget {
    name: Arc<str>,
    capacity_bytes: usize,
    semaphore: Arc<Semaphore>,
    rejected_total: Arc<AtomicU64>,
}

/// RAII guard representing reserved bytes from a [`ResourceBudget`].
///
/// Dropping the permit automatically returns the reserved bytes to the budget.
#[derive(Debug)]
pub struct BudgetPermit {
    bytes: usize,
    _permit: OwnedSemaphorePermit,
}

impl BudgetPermit {
    /// Returns the number of bytes reserved by this permit.
    #[must_use]
    pub const fn bytes(&self) -> usize {
        self.bytes
    }
}

impl ResourceBudget {
    /// Creates a new `ResourceBudget` with the given name and byte capacity.
    ///
    /// Capacity must be `>= 1` and `<= u32::MAX` bytes per semaphore unit.
    pub fn new(name: impl Into<String>, capacity_bytes: usize) -> Result<Self> {
        if capacity_bytes == 0 {
            return Err(StrataError::InvalidConfig {
                message: "resource budget capacity_bytes must be >= 1".to_owned(),
                explanation: None,
            });
        }
        if u32::try_from(capacity_bytes).is_err() {
            return Err(StrataError::InvalidConfig {
                message: format!(
                    "resource budget capacity_bytes ({capacity_bytes}) exceeds u32::MAX"
                ),
                explanation: None,
            });
        }
        Ok(Self {
            name: Arc::from(name.into()),
            capacity_bytes,
            semaphore: Arc::new(Semaphore::new(capacity_bytes)),
            rejected_total: Arc::new(AtomicU64::new(0)),
        })
    }

    /// Returns the configured budget name.
    #[must_use]
    pub fn name(&self) -> &str {
        &self.name
    }

    /// Returns the total byte capacity of this budget.
    #[must_use]
    pub const fn capacity_bytes(&self) -> usize {
        self.capacity_bytes
    }

    /// Returns the currently available bytes.
    #[must_use]
    pub fn available_bytes(&self) -> usize {
        self.semaphore.available_permits()
    }

    /// Returns the currently reserved bytes.
    #[must_use]
    pub fn in_use_bytes(&self) -> usize {
        self.capacity_bytes.saturating_sub(self.available_bytes())
    }

    /// Returns the cumulative count of rejected or timed-out acquisitions.
    #[must_use]
    pub fn rejected_count(&self) -> u64 {
        self.rejected_total.load(Ordering::Relaxed)
    }

    /// Attempts to reserve `bytes` immediately without waiting.
    pub fn try_acquire(&self, bytes: usize) -> Result<BudgetPermit> {
        let permits = self.validate_request(bytes)?;
        if let Ok(permit) = Arc::clone(&self.semaphore).try_acquire_many_owned(permits) {
            Ok(BudgetPermit {
                bytes,
                _permit: permit,
            })
        } else {
            self.rejected_total.fetch_add(1, Ordering::Relaxed);
            Err(self.exhausted_error(bytes, "immediate budget capacity unavailable"))
        }
    }

    /// Attempts to reserve `bytes`, waiting up to `timeout` before applying backpressure.
    pub async fn acquire_timeout(&self, bytes: usize, timeout: Duration) -> Result<BudgetPermit> {
        let permits = self.validate_request(bytes)?;
        let fut = Arc::clone(&self.semaphore).acquire_many_owned(permits);
        match tokio::time::timeout(timeout, fut).await {
            Ok(Ok(permit)) => Ok(BudgetPermit {
                bytes,
                _permit: permit,
            }),
            Ok(Err(_)) => Err(StrataError::Internal(format!(
                "resource budget '{}' semaphore closed unexpectedly",
                self.name
            ))),
            Err(_) => {
                self.rejected_total.fetch_add(1, Ordering::Relaxed);
                Err(self.exhausted_error(
                    bytes,
                    &format!(
                        "timed out after {} ms waiting for capacity",
                        timeout.as_millis()
                    ),
                ))
            }
        }
    }

    fn validate_request(&self, bytes: usize) -> Result<u32> {
        if bytes > self.capacity_bytes {
            self.rejected_total.fetch_add(1, Ordering::Relaxed);
            return Err(self.exhausted_error(bytes, "single request exceeds total budget capacity"));
        }
        u32::try_from(bytes).map_err(|_| {
            self.rejected_total.fetch_add(1, Ordering::Relaxed);
            self.exhausted_error(bytes, "request exceeds u32 semaphore limit")
        })
    }

    fn exhausted_error(&self, requested_bytes: usize, detail: &str) -> StrataError {
        let explanation = OperationalExplanation::new(
            ExplanationReason::BackpressureApplied,
            format!("Resource budget '{}' rejected request: {detail}", self.name),
        )
        .with_factor(detail.to_owned())
        .with_metric("budget_name", self.name.as_ref())
        .with_metric("capacity_bytes", self.capacity_bytes.to_string())
        .with_metric("available_bytes", self.available_bytes().to_string())
        .with_metric("requested_bytes", requested_bytes.to_string())
        .with_action("Retry with exponential backoff or tune resource budget limits");

        StrataError::BudgetExhausted {
            budget_name: self.name.to_string(),
            requested_bytes,
            explanation: Box::new(explanation),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn try_acquire_tracks_usage_and_releases_on_drop() {
        let budget = ResourceBudget::new("network_ingress", 1024).unwrap();
        assert_eq!(budget.available_bytes(), 1024);

        let p1 = budget.try_acquire(600).unwrap();
        assert_eq!(p1.bytes(), 600);
        assert_eq!(budget.in_use_bytes(), 600);
        assert_eq!(budget.available_bytes(), 424);

        let err = budget.try_acquire(500).unwrap_err();
        assert!(err.retryable());
        assert_eq!(
            err.explanation().unwrap().reason,
            ExplanationReason::BackpressureApplied
        );
        assert_eq!(budget.rejected_count(), 1);

        drop(p1);
        assert_eq!(budget.available_bytes(), 1024);
        assert!(budget.try_acquire(500).is_ok());
    }

    #[tokio::test]
    async fn acquire_timeout_rejects_when_saturated() {
        let budget = ResourceBudget::new("storage_queue", 100).unwrap();
        let _held = budget.try_acquire(100).unwrap();
        let res = budget.acquire_timeout(10, Duration::from_millis(15)).await;
        assert!(res.is_err());
        assert_eq!(budget.rejected_count(), 1);
    }
}
