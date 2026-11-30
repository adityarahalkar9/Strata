//! Executable entrypoint for the Strata broker (`strata-broker`).

use std::path::PathBuf;
use std::process::ExitCode;
use std::sync::Arc;
use std::time::Duration;

use strata_broker::{BrokerEngine, BrokerHandler};
use strata_config::load_from_file;
use strata_core::ResourceBudget;
use strata_core::telemetry::init_tracing;
use strata_network::{ServerConfig, TcpServer};
use tracing::{error, info};

#[tokio::main]
async fn main() -> ExitCode {
    let config_path =
        parse_config_arg().unwrap_or_else(|| PathBuf::from("configs/dev-single-node.toml"));

    let cfg = match load_from_file(&config_path) {
        Ok(c) => c,
        Err(err) => {
            eprintln!("Failed to load config '{}': {err}", config_path.display());
            return ExitCode::FAILURE;
        }
    };

    if let Err(err) = init_tracing(&cfg.observability.log_level, cfg.observability.log_format) {
        eprintln!("Failed to initialize tracing: {err}");
        return ExitCode::FAILURE;
    }

    let bind_addr = cfg.network.client_bind;
    let net_budget_bytes =
        usize::try_from(cfg.resources.max_network_memory_bytes).unwrap_or(128 * 1024 * 1024);
    let max_frame_bytes = usize::try_from(cfg.network.max_frame_bytes).unwrap_or(16 * 1024 * 1024);
    let max_connections = usize::try_from(cfg.network.max_connections).unwrap_or(512);
    let max_in_flight = usize::try_from(cfg.network.max_in_flight_requests).unwrap_or(256);

    let engine = match BrokerEngine::open(cfg) {
        Ok(e) => Arc::new(e),
        Err(err) => {
            error!(error = %err, "failed to start broker engine");
            return ExitCode::FAILURE;
        }
    };

    let network_budget = match ResourceBudget::new("broker_network", net_budget_bytes) {
        Ok(b) => b,
        Err(err) => {
            error!(error = %err, "invalid network resource budget");
            return ExitCode::FAILURE;
        }
    };

    let server = match TcpServer::bind_and_serve(
        bind_addr,
        ServerConfig {
            max_frame_bytes,
            max_connections,
            max_in_flight_per_conn: max_in_flight,
            budget_acquire_timeout: Duration::from_millis(250),
            network_budget,
        },
        Arc::new(BrokerHandler::new(Arc::clone(&engine))),
    )
    .await
    {
        Ok(s) => s,
        Err(err) => {
            error!(error = %err, %bind_addr, "failed to bind client listener");
            return ExitCode::FAILURE;
        }
    };

    info!(
        broker_id = engine.broker_id().as_u64(),
        cluster_id = %engine.cluster_id(),
        listen_addr = %server.local_addr(),
        "Strata broker listening (press Ctrl+C to shut down)"
    );

    let _ = tokio::signal::ctrl_c().await;
    info!("shutdown signal received, stopping Strata broker");
    server.abort();
    ExitCode::SUCCESS
}

fn parse_config_arg() -> Option<PathBuf> {
    let mut args = std::env::args().skip(1);
    while let Some(arg) = args.next() {
        if arg == "--config" || arg == "-c" {
            return args.next().map(PathBuf::from);
        }
    }
    None
}
