//! Shared test infrastructure for Strata unit, integration, and fault-injection suites.

use std::path::Path;

use strata_core::telemetry::{LogFormat, init_tracing};
use strata_core::{Result, StrataError};
use tempfile::TempDir;

/// Isolated temporary workspace for storage and broker tests.
///
/// Automatically cleans up all files on drop.
#[derive(Debug)]
pub struct TestWorkspace {
    dir: TempDir,
}

impl TestWorkspace {
    /// Creates a new isolated temporary directory with a descriptive prefix.
    pub fn new(prefix: &str) -> Result<Self> {
        let dir = tempfile::Builder::new()
            .prefix(&format!("strata-test-{prefix}-"))
            .tempdir()
            .map_err(|e| StrataError::Internal(format!("failed to create test tempdir: {e}")))?;
        Ok(Self { dir })
    }

    /// Returns the root filesystem path of this test workspace.
    #[must_use]
    pub fn path(&self) -> &Path {
        self.dir.path()
    }
}

/// Initializes structured test logging once per test binary.
pub fn init_test_tracing() {
    let _ = init_tracing("debug", LogFormat::Pretty);
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_workspace_creates_and_cleans_directory() {
        init_test_tracing();
        let ws = TestWorkspace::new("smoke").unwrap();
        let path = ws.path().to_path_buf();
        assert!(path.exists());
        drop(ws);
        assert!(!path.exists());
    }
}
