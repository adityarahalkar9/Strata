//! Administrative and offline storage inspection CLI (`stratactl`).

use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::time::Duration;

use clap::{Parser, Subcommand};
use strata_client::{StrataClient, StrataClientConfig};
use strata_config::load_from_file;
use strata_consumer::StrataConsumer;
use strata_core::{ClusterId, EventOffset, PartitionId, TopicId};
use strata_diagnostics::SanitizedPartitionSummary;
use strata_producer::{PartitionStrategy, ProducerConfig, StrataProducer};
use strata_storage::{PartitionLogConfig, inspect_partition_readonly};

#[derive(Debug, Parser)]
#[command(
    name = "stratactl",
    version,
    about = "Strata cluster administration and offline storage CLI"
)]
struct Cli {
    /// Target broker address (used for online cluster commands).
    #[arg(long, default_value = "127.0.0.1:9092", global = true)]
    addr: SocketAddr,

    /// Emit machine-readable JSON output where supported.
    #[arg(long, global = true)]
    json: bool,

    #[command(subcommand)]
    command: Command,
}

#[derive(Debug, Subcommand)]
enum Command {
    /// Cluster health and metadata commands.
    Cluster {
        #[command(subcommand)]
        action: ClusterAction,
    },
    /// Topic lifecycle management.
    Topic {
        #[command(subcommand)]
        action: TopicAction,
    },
    /// Publish a single event to a topic.
    Produce {
        /// Target topic name.
        topic: String,
        /// Optional routing key.
        #[arg(long, default_value = "")]
        key: String,
        /// UTF-8 event payload.
        #[arg(long)]
        value: String,
        /// Optional explicit partition index.
        #[arg(long)]
        partition: Option<u32>,
    },
    /// Fetch events from a topic partition.
    Consume {
        /// Topic name.
        topic: String,
        /// Partition index.
        #[arg(long, default_value_t = 0)]
        partition: u32,
        /// Starting logical offset.
        #[arg(long, default_value_t = 0)]
        offset: u64,
        /// Maximum records to fetch.
        #[arg(long, default_value_t = 20)]
        max: u32,
    },
    /// Offline read-only storage inspection and CRC32C verification.
    Storage {
        #[command(subcommand)]
        action: StorageAction,
    },
    /// Validate a broker TOML configuration file.
    Config {
        #[command(subcommand)]
        action: ConfigAction,
    },
}

#[derive(Debug, Subcommand)]
enum ClusterAction {
    /// Show connected broker identity and topic count.
    Status,
}

#[derive(Debug, Subcommand)]
enum TopicAction {
    /// Create a new topic.
    Create {
        /// Topic name.
        name: String,
        /// Number of partitions.
        #[arg(long, default_value_t = 1)]
        partitions: u32,
    },
    /// List registered topics.
    List,
    /// Delete a topic by name.
    Delete {
        /// Topic name.
        name: String,
    },
}

#[derive(Debug, Subcommand)]
enum StorageAction {
    /// Inspect segment layout and integrity without modifying disk.
    Inspect {
        /// Path to a partition storage directory containing `manifest.bin`.
        dir: PathBuf,
    },
    /// Verify CRC32C integrity of all segments and indexes (exits non-zero if unhealthy).
    Verify {
        /// Path to a partition storage directory containing `manifest.bin`.
        dir: PathBuf,
    },
}

#[derive(Debug, Subcommand)]
enum ConfigAction {
    /// Parse and validate a TOML configuration file against safety invariants.
    Validate {
        /// Path to the TOML configuration file.
        path: PathBuf,
    },
}

#[tokio::main]
async fn main() -> ExitCode {
    let cli = Cli::parse();
    let res = match cli.command {
        Command::Cluster { action } => run_cluster(cli.addr, cli.json, action).await,
        Command::Topic { action } => run_topic(cli.addr, cli.json, action).await,
        Command::Produce {
            topic,
            key,
            value,
            partition,
        } => run_produce(cli.addr, cli.json, &topic, key, value, partition).await,
        Command::Consume {
            topic,
            partition,
            offset,
            max,
        } => run_consume(cli.addr, cli.json, &topic, partition, offset, max).await,
        Command::Storage { action } => run_storage(cli.json, &action),
        Command::Config { action } => run_config(&action),
    };

    match res {
        Ok(()) => ExitCode::SUCCESS,
        Err(msg) => {
            eprintln!("error: {msg}");
            ExitCode::FAILURE
        }
    }
}

async fn connect(addr: SocketAddr) -> Result<StrataClient, String> {
    StrataClient::connect(addr, StrataClientConfig::default())
        .await
        .map_err(|e| format!("failed to connect to {addr}: {e}"))
}

async fn run_cluster(addr: SocketAddr, json: bool, action: ClusterAction) -> Result<(), String> {
    match action {
        ClusterAction::Status => {
            let client = connect(addr).await?;
            let meta = client.fetch_metadata().await.map_err(|e| e.to_string())?;
            if json {
                let obj = serde_json::json!({
                    "cluster_id": meta.cluster_id,
                    "broker_id": meta.broker_id,
                    "topic_count": meta.topics.len(),
                });
                println!("{obj}");
            } else {
                println!(
                    "Cluster: {}\nBroker:  {}\nTopics:  {}",
                    meta.cluster_id,
                    meta.broker_id,
                    meta.topics.len()
                );
            }
            Ok(())
        }
    }
}

async fn run_topic(addr: SocketAddr, json: bool, action: TopicAction) -> Result<(), String> {
    let client = connect(addr).await?;
    match action {
        TopicAction::Create { name, partitions } => {
            let resp = client
                .create_topic(name, partitions, 1)
                .await
                .map_err(|e| e.to_string())?;
            if json {
                println!(
                    "{}",
                    serde_json::json!({
                        "topic_id": resp.topic_id,
                        "topic": resp.topic,
                        "partitions": resp.partitions,
                    })
                );
            } else {
                println!(
                    "Created topic '{}' (id={}, partitions={})",
                    resp.topic, resp.topic_id, resp.partitions
                );
            }
        }
        TopicAction::List => {
            let meta = client.fetch_metadata().await.map_err(|e| e.to_string())?;
            if json {
                let items: Vec<_> = meta
                    .topics
                    .iter()
                    .map(|t| {
                        serde_json::json!({
                            "topic_id": t.topic_id,
                            "name": t.name,
                            "partitions": t.partitions,
                        })
                    })
                    .collect();
                println!("{}", serde_json::Value::Array(items));
            } else if meta.topics.is_empty() {
                println!("(no topics)");
            } else {
                for t in meta.topics {
                    println!("{}  partitions={}  id={}", t.name, t.partitions, t.topic_id);
                }
            }
        }
        TopicAction::Delete { name } => {
            let deleted = client
                .delete_topic(&name)
                .await
                .map_err(|e| e.to_string())?;
            if json {
                println!(
                    "{}",
                    serde_json::json!({ "topic": name, "deleted": deleted })
                );
            } else if deleted {
                println!("Deleted topic '{name}'");
            } else {
                println!("Topic '{name}' did not exist");
            }
        }
    }
    Ok(())
}

async fn run_produce(
    addr: SocketAddr,
    json: bool,
    topic: &str,
    key: String,
    value: String,
    partition: Option<u32>,
) -> Result<(), String> {
    let client = connect(addr).await?;
    let strategy = partition.map_or(PartitionStrategy::KeyHash, PartitionStrategy::Fixed);
    let producer = StrataProducer::new(
        client,
        ProducerConfig {
            partition_strategy: strategy,
            ..ProducerConfig::default()
        },
    );
    let receipt = producer
        .send(topic, key, value)
        .await
        .map_err(|e| e.to_string())?;
    if json {
        println!(
            "{}",
            serde_json::json!({
                "partition": receipt.partition.as_u32(),
                "base_offset": receipt.base_offset.as_u64(),
                "high_watermark": receipt.high_watermark.as_u64(),
            })
        );
    } else {
        println!(
            "Produced to {topic}[{}] offset={} (hwm={})",
            receipt.partition.as_u32(),
            receipt.base_offset,
            receipt.high_watermark
        );
    }
    Ok(())
}

async fn run_consume(
    addr: SocketAddr,
    json: bool,
    topic: &str,
    partition: u32,
    offset: u64,
    max: u32,
) -> Result<(), String> {
    let client = connect(addr).await?;
    let mut consumer = StrataConsumer::assign(client, topic, PartitionId::new(partition));
    consumer.seek(EventOffset::new(offset));
    let records = consumer
        .poll(max, Duration::from_millis(200))
        .await
        .map_err(|e| e.to_string())?;

    if json {
        let items: Vec<_> = records
            .iter()
            .map(|r| {
                serde_json::json!({
                    "offset": r.offset,
                    "broker_timestamp_ms": r.broker_timestamp_ms,
                    "key": String::from_utf8_lossy(&r.key),
                    "value": String::from_utf8_lossy(&r.value),
                })
            })
            .collect();
        println!("{}", serde_json::Value::Array(items));
    } else {
        for r in records {
            println!(
                "offset={} ts={} key={} value={}",
                r.offset,
                r.broker_timestamp_ms,
                String::from_utf8_lossy(&r.key),
                String::from_utf8_lossy(&r.value)
            );
        }
    }
    Ok(())
}

fn run_storage(json: bool, action: &StorageAction) -> Result<(), String> {
    let (dir, verify_only) = match action {
        StorageAction::Inspect { dir } => (dir.as_path(), false),
        StorageAction::Verify { dir } => (dir.as_path(), true),
    };
    inspect_offline(dir, json, verify_only)
}

fn inspect_offline(dir: &Path, json: bool, verify_only: bool) -> Result<(), String> {
    let cfg = PartitionLogConfig {
        cluster_id: ClusterId::new(),
        topic_id: TopicId::new(),
        partition_id: PartitionId::new(0),
        segment_max_bytes: 512 * 1024 * 1024,
        index_interval_bytes: 4096,
        max_frame_bytes: 64 * 1024 * 1024,
        max_decompressed_bytes: 64 * 1024 * 1024,
    };
    let report = inspect_partition_readonly(dir, cfg).map_err(|e| e.to_string())?;
    let summary = SanitizedPartitionSummary::from_inspection(dir.display().to_string(), &report);

    if json {
        let out = serde_json::to_string_pretty(&summary).map_err(|e| e.to_string())?;
        println!("{out}");
    } else {
        println!(
            "Partition: {}\nManifest gen: {}\nOffsets: {}..{}\nSegments: {} ({} bytes)\nHealthy: {}",
            summary.partition_label,
            summary.manifest_generation,
            summary.retention_floor_offset,
            summary.next_logical_offset,
            report.segments.len(),
            summary.total_segment_bytes,
            summary.fully_healthy
        );
        for issue in &summary.issues {
            println!("  ISSUE: {issue}");
        }
    }

    if verify_only && !summary.fully_healthy {
        return Err("storage verification failed: integrity issues detected".to_owned());
    }
    Ok(())
}

fn run_config(action: &ConfigAction) -> Result<(), String> {
    match action {
        ConfigAction::Validate { path } => {
            let cfg = load_from_file(path).map_err(|e| e.to_string())?;
            println!(
                "Valid configuration: profile={:?}, broker_id={}, cluster='{}'",
                cfg.profile, cfg.broker.broker_id, cfg.broker.cluster_name
            );
            Ok(())
        }
    }
}
