//! Reproducible latency and throughput benchmark statistics and export utilities.

use serde::{Deserialize, Serialize};

/// Exact latency percentile summary computed from real measured microsecond samples.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct LatencySummaryUs {
    /// Sample count.
    pub count: usize,
    /// Minimum observed latency in microseconds.
    pub min_us: u64,
    /// Median (p50) latency in microseconds.
    pub p50_us: u64,
    /// 95th percentile latency in microseconds.
    pub p95_us: u64,
    /// 99th percentile latency in microseconds.
    pub p99_us: u64,
    /// 99.9th percentile latency in microseconds.
    pub p999_us: u64,
    /// Maximum observed latency in microseconds.
    pub max_us: u64,
}

impl LatencySummaryUs {
    /// Computes exact nearest-rank percentiles from a slice of microsecond latency samples.
    #[must_use]
    pub fn from_samples(samples_us: &[u64]) -> Self {
        if samples_us.is_empty() {
            return Self {
                count: 0,
                min_us: 0,
                p50_us: 0,
                p95_us: 0,
                p99_us: 0,
                p999_us: 0,
                max_us: 0,
            };
        }
        let mut sorted = samples_us.to_vec();
        sorted.sort_unstable();
        Self {
            count: sorted.len(),
            min_us: sorted[0],
            p50_us: percentile(&sorted, 500),
            p95_us: percentile(&sorted, 950),
            p99_us: percentile(&sorted, 990),
            p999_us: percentile(&sorted, 999),
            max_us: *sorted.last().unwrap_or(&0),
        }
    }
}

/// Complete reproducible benchmark result for a produce workload.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct BenchmarkReport {
    /// Target topic name.
    pub topic: String,
    /// Payload size per event in bytes.
    pub payload_bytes: usize,
    /// Records per produce RPC batch.
    pub batch_size: usize,
    /// Total events published.
    pub total_events: u64,
    /// Total payload bytes published.
    pub total_bytes: u64,
    /// Total elapsed wall-clock seconds.
    pub elapsed_secs: f64,
    /// Sustained throughput in events per second.
    pub events_per_sec: f64,
    /// Sustained throughput in mebibytes per second.
    pub mib_per_sec: f64,
    /// Per-batch RPC latency distribution in microseconds.
    pub batch_latency_us: LatencySummaryUs,
}

impl BenchmarkReport {
    /// Formats a single CSV row matching [`Self::csv_header`].
    #[must_use]
    pub fn to_csv_row(&self) -> String {
        format!(
            "{},{},{},{},{},{:.4},{:.2},{:.2},{},{},{},{}",
            self.topic,
            self.payload_bytes,
            self.batch_size,
            self.total_events,
            self.total_bytes,
            self.elapsed_secs,
            self.events_per_sec,
            self.mib_per_sec,
            self.batch_latency_us.p50_us,
            self.batch_latency_us.p95_us,
            self.batch_latency_us.p99_us,
            self.batch_latency_us.p999_us,
        )
    }

    /// Standard CSV header for benchmark report exports.
    #[must_use]
    pub const fn csv_header() -> &'static str {
        "topic,payload_bytes,batch_size,total_events,total_bytes,elapsed_secs,events_per_sec,mib_per_sec,p50_us,p95_us,p99_us,p999_us"
    }
}

fn percentile(sorted: &[u64], permille: usize) -> u64 {
    let last = sorted.len().saturating_sub(1);
    let idx = last.saturating_mul(permille) / 1000;
    sorted[idx.min(last)]
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn percentile_computation_handles_sorted_and_unsorted_samples() {
        let samples: Vec<u64> = (1..=1000).rev().collect();
        let summary = LatencySummaryUs::from_samples(&samples);
        assert_eq!(summary.count, 1000);
        assert_eq!(summary.min_us, 1);
        assert_eq!(summary.p50_us, 500);
        assert_eq!(summary.p95_us, 950);
        assert_eq!(summary.p99_us, 990);
        assert_eq!(summary.p999_us, 999);
        assert_eq!(summary.max_us, 1000);
    }

    #[test]
    fn csv_export_has_matching_column_count() {
        let report = BenchmarkReport {
            topic: "bench".to_owned(),
            payload_bytes: 1024,
            batch_size: 32,
            total_events: 1000,
            total_bytes: 1_024_000,
            elapsed_secs: 0.5,
            events_per_sec: 2000.0,
            mib_per_sec: 1.95,
            batch_latency_us: LatencySummaryUs::from_samples(&[100, 200, 300]),
        };
        let header_cols = BenchmarkReport::csv_header().split(',').count();
        let row_cols = report.to_csv_row().split(',').count();
        assert_eq!(header_cols, row_cols);
    }
}
