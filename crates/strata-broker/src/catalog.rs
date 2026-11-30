//! Durable topic registry persisting immutable `TopicId` mappings across restarts.

use std::collections::BTreeMap;
use std::fs::{self, File};
use std::io::Write;
use std::path::Path;

use serde::{Deserialize, Serialize};
use strata_core::{ClusterId, Result, StrataError, TopicId};

/// Persistent metadata describing a registered topic.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TopicDescriptor {
    /// Globally unique immutable UUID for this topic instance.
    pub topic_id: TopicId,
    /// Human-readable topic name.
    pub name: String,
    /// Number of partitions (`>= 1`).
    pub partitions: u32,
}

/// Durable cluster identity and topic registry stored at `<data_dir>/catalog.json`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TopicCatalog {
    /// Persistent cluster UUID generated on initial bootstrap.
    pub cluster_id: ClusterId,
    /// Active topics indexed by name.
    pub topics: BTreeMap<String, TopicDescriptor>,
}

impl TopicCatalog {
    /// Loads `<data_dir>/catalog.json` or initializes and persists a fresh catalog.
    pub fn load_or_init(data_dir: &Path) -> Result<Self> {
        fs::create_dir_all(data_dir)
            .map_err(|e| StrataError::Internal(format!("failed to create data_dir: {e}")))?;

        let path = data_dir.join("catalog.json");
        if path.exists() {
            let raw = fs::read_to_string(&path)
                .map_err(|e| StrataError::Internal(format!("failed to read catalog.json: {e}")))?;
            let catalog: Self = serde_json::from_str(&raw).map_err(|e| {
                StrataError::Internal(format!("failed to parse catalog.json: {e}"))
            })?;
            Ok(catalog)
        } else {
            let catalog = Self {
                cluster_id: ClusterId::new(),
                topics: BTreeMap::new(),
            };
            catalog.save_atomic(data_dir)?;
            Ok(catalog)
        }
    }

    /// Atomically persists `catalog.json` via temp file -> `sync_all` -> close -> rename.
    pub fn save_atomic(&self, data_dir: &Path) -> Result<()> {
        let encoded = serde_json::to_vec_pretty(self)
            .map_err(|e| StrataError::Internal(format!("failed to serialize catalog: {e}")))?;
        let tmp_path = data_dir.join("catalog.json.tmp");
        let final_path = data_dir.join("catalog.json");

        {
            let mut file = File::create(&tmp_path).map_err(|e| {
                StrataError::Internal(format!("failed to create catalog.json.tmp: {e}"))
            })?;
            file.write_all(&encoded)
                .map_err(|e| StrataError::Internal(format!("failed to write catalog: {e}")))?;
            file.sync_all()
                .map_err(|e| StrataError::Internal(format!("failed to sync catalog: {e}")))?;
        }

        fs::rename(&tmp_path, &final_path)
            .map_err(|e| StrataError::Internal(format!("failed to replace catalog.json: {e}")))?;
        Ok(())
    }

    /// Validates a topic name (`1..=128` ASCII `[a-zA-Z0-9._-]`).
    pub fn validate_topic_name(name: &str) -> Result<()> {
        if name.is_empty() || name.len() > 128 {
            return Err(StrataError::InvalidIdentifier {
                kind: "TopicName",
                reason: "length must be between 1 and 128 bytes".to_owned(),
            });
        }
        if !name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'.' || b == b'_' || b == b'-')
        {
            return Err(StrataError::InvalidIdentifier {
                kind: "TopicName",
                reason: "must contain only ASCII alphanumeric, '.', '_', or '-'".to_owned(),
            });
        }
        Ok(())
    }
}
