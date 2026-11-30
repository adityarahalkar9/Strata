//! CLI entrypoint for `strata-bench` reproducible produce workload benchmarks.

use std::net::SocketAddr;
use std::process::ExitCode;
use std::time::{Instant, SystemTime, UNIX_EPOCH};

use bytes::Bytes;
use clap::Parser;
use strata_bench::{BenchmarkReport, LatencySummaryUs};
use strata_client::{StrataClient, StrataClientConfig};
use strata_protocol::{ProduceRecord, ProduceRequest};
use tokio::task::JoinSet;

#[derive(Debug, Parser)]
#[command(
    name = "strata-bench",
    version,
    about = "Reproducible latency and throughput benchmark harness for Strata brokers"
)]
struct Args {
    /// Target Strata broker address.
    #[arg(long, default_value = "127.0.0.1:9092")]
    addr: SocketAddr,
    /// Topic name (created automatically if absent).
    #[arg(long, default_value = "strata-bench")]
    topic: String,
    /// Total number of events to publish across all workers.
    #[arg(long, default_value_t = 10_000)]
    events: u32,
    /// Payload size in bytes per event.
    #[arg(long, default_value_t = 1024)]
    payload_bytes: usize,
    /// Records per produce RPC batch.
    #[arg(long, default_value_t = 32)]
    batch_size: u32,
    /// Number of concurrent producer tasks sharing the multiplexed connection.
    #[arg(long, default_value_t = 1)]
    concurrency: u32,
    /// Output CSV instead of pretty JSON.
    #[arg(long)]
    csv: bool,
}

#[tokio::main]
async fn main() -> ExitCode {
    let args = Args::parse();
    match run_bench(args).await {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("benchmark error: {e}");
            ExitCode::FAILURE
        }
    }
}

async fn run_bench(args: Args) -> Result<(), String> {
    if args.batch_size == 0 || args.concurrency == 0 {
        return Err("batch_size and concurrency must be >= 1".to_owned());
    }
    let client = StrataClient::connect(args.addr, StrataClientConfig::default())
        .await
        .map_err(|e| e.to_string())?;
    let _ = client.create_topic(&args.topic, 1, 1).await;

    let payload = Bytes::from(vec![b'x'; args.payload_bytes]);
    let workers = args.concurrency.min(args.events.max(1));
    let base_quota = args.events / workers;
    let remainder = args.events % workers;

    let started = Instant::now();
    let mut tasks = JoinSet::new();

    for worker_idx in 0..workers {
        let target_events = base_quota + u32::from(worker_idx < remainder);
        if target_events == 0 {
            continue;
        }
        let client_clone = client.clone();
        let topic_clone = args.topic.clone();
        let payload_clone = payload.clone();
        let batch_size = args.batch_size;

        tasks.spawn(async move {
            run_worker(
                client_clone,
                topic_clone,
                payload_clone,
                target_events,
                batch_size,
            )
            .await
        });
    }

    let mut latencies_us = Vec::new();
    let mut sent = 0_u32;
    while let Some(joined) = tasks.join_next().await {
        let (worker_sent, worker_lats) =
            joined.map_err(|e| format!("worker task panicked: {e}"))??;
        sent = sent.saturating_add(worker_sent);
        latencies_us.extend(worker_lats);
    }

    let elapsed_secs = started.elapsed().as_secs_f64().max(1e-9);
    let total_events = u64::from(sent);
    let payload_u64 = u64::try_from(args.payload_bytes).unwrap_or(0);
    let total_bytes = total_events.saturating_mul(payload_u64);
    let events_per_sec = f64::from(sent) / elapsed_secs;
    let mib_per_sec = (f64::from(sent)
        * f64::from(u32::try_from(args.payload_bytes).unwrap_or(u32::MAX)))
        / (1024.0 * 1024.0 * elapsed_secs);

    let report = BenchmarkReport {
        topic: args.topic,
        payload_bytes: args.payload_bytes,
        batch_size: usize::try_from(args.batch_size).unwrap_or(1),
        total_events,
        total_bytes,
        elapsed_secs,
        events_per_sec,
        mib_per_sec,
        batch_latency_us: LatencySummaryUs::from_samples(&latencies_us),
    };

    if args.csv {
        println!("{}", BenchmarkReport::csv_header());
        println!("{}", report.to_csv_row());
    } else {
        let json = serde_json::to_string_pretty(&report).map_err(|e| e.to_string())?;
        println!("{json}");
    }
    Ok(())
}

async fn run_worker(
    client: StrataClient,
    topic: String,
    payload: Bytes,
    target_events: u32,
    batch_size: u32,
) -> Result<(u32, Vec<u64>), String> {
    let mut latencies_us = Vec::new();
    let mut sent = 0_u32;
    while sent < target_events {
        let count = (target_events - sent).min(batch_size);
        let ts = i64::try_from(
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap_or_default()
                .as_millis(),
        )
        .unwrap_or(i64::MAX);
        let records = (0..count)
            .map(|_| ProduceRecord {
                key: Bytes::new(),
                value: payload.clone(),
                timestamp_ms: ts,
            })
            .collect();

        let rpc_start = Instant::now();
        let _ = client
            .produce_raw(&ProduceRequest {
                topic: topic.clone(),
                partition: 0,
                producer_id: 0,
                producer_epoch: 0,
                base_sequence: 0,
                records,
            })
            .await
            .map_err(|e| e.to_string())?;
        let us = u64::try_from(rpc_start.elapsed().as_micros()).unwrap_or(u64::MAX);
        latencies_us.push(us);
        sent = sent.saturating_add(count);
    }
    Ok((sent, latencies_us))
}
