//! TOML loading and environment-variable override helpers.

use std::net::SocketAddr;
use std::path::{Path, PathBuf};

use strata_core::{Result, StrataError};

use crate::schema::StrataConfig;

/// Loads, applies process environment overrides, and validates a TOML configuration file.
pub fn load_from_file(path: &Path) -> Result<StrataConfig> {
    let raw = std::fs::read_to_string(path).map_err(|e| StrataError::InvalidConfig {
        message: format!("failed to read config file '{}': {e}", path.display()),
        explanation: None,
    })?;
    parse_and_validate(&raw, |key| std::env::var(key).ok())
}

/// Parses TOML text, applies overrides from `env_lookup`, and validates the resulting config.
///
/// Accepting a closure for environment lookup avoids mutating global process state in tests,
/// keeping configuration tests thread-safe and free of `unsafe` under Rust Edition 2024.
pub fn parse_and_validate<F>(toml_str: &str, env_lookup: F) -> Result<StrataConfig>
where
    F: Fn(&str) -> Option<String>,
{
    let mut cfg: StrataConfig =
        toml::from_str(toml_str).map_err(|e| StrataError::InvalidConfig {
            message: format!("failed to parse TOML configuration: {e}"),
            explanation: None,
        })?;

    if let Some(val) = env_lookup("STRATA_BROKER_ID") {
        cfg.broker.broker_id = val.parse::<u64>().map_err(|e| StrataError::InvalidConfig {
            message: format!("invalid STRATA_BROKER_ID '{val}': {e}"),
            explanation: None,
        })?;
    }
    if let Some(val) = env_lookup("STRATA_DATA_DIR") {
        cfg.broker.data_dir = PathBuf::from(val);
    }
    if let Some(val) = env_lookup("STRATA_CLIENT_BIND") {
        cfg.network.client_bind =
            val.parse::<SocketAddr>()
                .map_err(|e| StrataError::InvalidConfig {
                    message: format!("invalid STRATA_CLIENT_BIND '{val}': {e}"),
                    explanation: None,
                })?;
    }
    if let Some(val) = env_lookup("STRATA_LOG_LEVEL") {
        cfg.observability.log_level = val;
    }

    cfg.validate()?;
    Ok(cfg)
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use super::*;
    use crate::schema::{DeploymentProfile, DurabilityMode, SecurityMode};

    const DEV_TOML: &str = include_str!("../../../configs/dev-single-node.toml");
    const PROD_TOML: &str = include_str!("../../../configs/prod-broker.toml");

    #[test]
    fn bundled_dev_and_prod_configs_validate_cleanly() {
        let dev = parse_and_validate(DEV_TOML, |_| None).unwrap();
        assert_eq!(dev.profile, DeploymentProfile::LocalDev);
        assert_eq!(dev.security.mode, SecurityMode::InsecureLocalDev);

        let prod = parse_and_validate(PROD_TOML, |_| None).unwrap();
        assert_eq!(prod.profile, DeploymentProfile::Production);
        assert_eq!(prod.security.mode, SecurityMode::TlsMtls);
        assert_eq!(prod.storage.durability_mode, DurabilityMode::StrictSync);
    }

    #[test]
    fn env_overrides_apply_safely() {
        let overrides = HashMap::from([
            ("STRATA_BROKER_ID", "3"),
            ("STRATA_LOG_LEVEL", "debug"),
            ("STRATA_CLIENT_BIND", "127.0.0.1:19092"),
        ]);

        let cfg =
            parse_and_validate(DEV_TOML, |k| overrides.get(k).map(|v| (*v).to_owned())).unwrap();
        assert_eq!(cfg.broker.broker_id, 3);
        assert_eq!(cfg.observability.log_level, "debug");
        assert_eq!(cfg.network.client_bind.port(), 19092);
    }

    #[test]
    fn production_profile_rejects_insecure_mode_and_unsafe_durability() {
        let bad_sec = PROD_TOML.replace("mode = \"tls_mtls\"", "mode = \"insecure_local_dev\"");
        assert!(parse_and_validate(&bad_sec, |_| None).is_err());

        let bad_dur = PROD_TOML.replace(
            "durability_mode = \"strict_sync\"",
            "durability_mode = \"unsafe_dev_only\"",
        );
        assert!(parse_and_validate(&bad_dur, |_| None).is_err());
    }

    #[test]
    fn insecure_dev_rejects_non_loopback_bind() {
        let non_loopback = DEV_TOML.replace(
            "client_bind = \"127.0.0.1:9092\"",
            "client_bind = \"0.0.0.0:9092\"",
        );
        assert!(parse_and_validate(&non_loopback, |_| None).is_err());
    }
}
