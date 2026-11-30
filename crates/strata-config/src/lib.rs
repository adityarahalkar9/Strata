//! Versioned TOML configuration, environment-variable overrides, and strict safety validation.

pub mod loader;
pub mod schema;

pub use loader::{load_from_file, parse_and_validate};
pub use schema::{
    BrokerSection, DeploymentProfile, DurabilityMode, NetworkSection, ObservabilitySection,
    ResourcesSection, SecurityMode, SecuritySection, StorageSection, StrataConfig,
};
