//! Benchmark harness: throughput + latency percentiles for the queue.
//!
//! Everything here is std-only (no criterion dependency) so `cargo test`
//! and `cargo run --release --bin rq-bench` work on a bare toolchain.
//! Scenarios measure what users actually do:
//!
//! - in-memory enqueue / claim+ack (direct [`Queue`](crate::queue::Queue))
//! - durable enqueue ([`PersistentQueue`](crate::persist::PersistentQueue),
//!   one `fsync` per op — the honest cost of durability)
//! - TCP round-trips against a real in-process [`Server`](crate::server::Server)
//!   over the wire protocol, one [`Client`](crate::client::Client) connection
//!
//! The `rq-bench` binary wraps these scenarios with CLI flags and can
//! render the results as Markdown for `docs/benchmarks.md`.
use crate::client::{Client, ClientError};
use crate::persist::{PersistError, PersistentQueue};
use crate::queue::Queue;
use crate::server::Server;
use crate::task::{Priority, Task};
use serde_json::json;
use std::net::TcpListener;
use std::path::PathBuf;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

/// Current Unix time in seconds (0 if the clock is unavailable).
pub fn now_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0)
}

/// Latency statistics over one scenario's per-operation durations.
#[derive(Debug, Clone, PartialEq)]
pub struct LatencyStats {
    /// Operations measured.
    pub ops: usize,
    /// Wall time for all operations combined.
    pub total: Duration,
    pub mean: Duration,
    pub p50: Duration,
    pub p95: Duration,
    pub p99: Duration,
    pub min: Duration,
    pub max: Duration,
}

impl LatencyStats {
    /// Build statistics from per-operation durations. Empty input yields
    /// a zeroed struct (ops = 0) instead of panicking, so a scenario
    /// that measured nothing still reports cleanly.
    pub fn from_durations(mut durations: Vec<Duration>) -> Self {
        let ops = durations.len();
        if ops == 0 {
            return Self {
                ops: 0,
                total: Duration::ZERO,
                mean: Duration::ZERO,
                p50: Duration::ZERO,
                p95: Duration::ZERO,
                p99: Duration::ZERO,
                min: Duration::ZERO,
                max: Duration::ZERO,
            };
        }
        durations.sort_unstable();
        let total: Duration = durations.iter().sum();
        let mean = total / ops as u32;
        // Nearest-rank percentile: ceil(p/100 * n), 1-based, clamped.
        let pct = |p: usize| -> Duration {
            let rank = (p * ops).div_ceil(100);
            durations[rank.saturating_sub(1).min(ops - 1)]
        };
        Self {
            ops,
            total,
            mean,
            p50: pct(50),
            p95: pct(95),
            p99: pct(99),
            min: *durations.first().unwrap(),
            max: *durations.last().unwrap(),
        }
    }

    /// Operations per second over the measured wall time.
    pub fn ops_per_sec(&self) -> f64 {
        if self.total.is_zero() || self.ops == 0 {
            0.0
        } else {
            self.ops as f64 / self.total.as_secs_f64()
        }
    }
}

/// One finished scenario: what ran, how many ops, and the latencies.
#[derive(Debug, Clone)]
pub struct ScenarioResult {
    pub name: &'static str,
    pub stats: LatencyStats,
    /// Extra context, e.g. queue depth at the end, or what the op was.
    pub note: String,
}

impl ScenarioResult {
    /// One Markdown table row: `| name | ops | ops/s | mean | p50 | p95 | p99 | note |`.
    /// Durations render in microseconds with one decimal, or milliseconds
    /// when the mean exceeds 1 ms, so the table stays readable.
    pub fn markdown_row(&self) -> String {
        let s = &self.stats;
        format!(
            "| {} | {} | {:.0} | {} | {} | {} | {} | {} |",
            self.name,
            s.ops,
            s.ops_per_sec(),
            fmt_duration(s.mean),
            fmt_duration(s.p50),
            fmt_duration(s.p95),
            fmt_duration(s.p99),
            self.note,
        )
    }
}

/// Human-readable duration: `123.4 us` below 1 ms, `1.23 ms` above.
pub fn fmt_duration(d: Duration) -> String {
    let micros = d.as_micros();
    if micros < 1_000 {
        format!("{}.{} us", micros, d.as_nanos() % 1_000 / 100)
    } else {
        format!("{:.2} ms", d.as_secs_f64() * 1_000.0)
    }
}

/// Render all scenario results as a Markdown document, with an
/// environment header so numbers are reproducible in context.
pub fn render_markdown(results: &[ScenarioResult], env: &str) -> String {
    let mut out = String::new();
    out.push_str("# Benchmarks\n\n");
    out.push_str("Measured with `cargo run --release --bin rq-bench` on this machine:\n\n");
    out.push_str(env);
    out.push_str("\n\n");
    out.push_str("| Scenario | Ops | Ops/s | Mean | p50 | p95 | p99 | Notes |\n");
    out.push_str("| --- | ---: | ---: | ---: | ---: | ---: | ---: | --- |\n");
    for r in results {
        out.push_str(&r.markdown_row());
        out.push('\n');
    }
    out.push_str(
        "\n## Reading the numbers\n\n\
         - **In-memory** ops are a single thread against `Queue` directly;\n\
         claim is an O(queue depth) scan for the highest-priority ready task,\n\
         so claim+ack throughput falls as the queue grows (see the note).\n\
         - **Durable** enqueue fsyncs the journal before the task is visible,\n\
         so its throughput is the disk's fsync rate, not CPU.\n\
         - **TCP** round-trips go through a real `rq-server` over loopback:\n\
         one client, one request at a time (the server holds a single global\n\
         lock per request). Parallel clients would overlap connection handling\n\
         but still serialize on that lock.\n\
         - Numbers vary run to run (disk, CPU frequency, load). Re-run\n\
         `rq-bench` to compare on your own hardware; do not treat these as\n\
         a service-level guarantee.\n",
    );
    out
}

/// A small, deterministic task payload for benchmarks.
pub fn make_task(i: usize) -> Task {
    Task::new(
        format!("bench-{i}"),
        "bench",
        json!({"job": "send-email", "n": i}),
    )
    .with_priority(Priority::Normal)
}

/// In-memory enqueue: `n` tasks into a fresh [`Queue`].
pub fn bench_mem_enqueue(n: usize) -> ScenarioResult {
    let mut queue = Queue::new("bench");
    let mut durations = Vec::with_capacity(n);
    for i in 0..n {
        let task = make_task(i);
        let start = Instant::now();
        queue.enqueue(task).expect("fresh ids never duplicate");
        durations.push(start.elapsed());
    }
    ScenarioResult {
        name: "mem enqueue",
        stats: LatencyStats::from_durations(durations),
        note: format!("queue depth {} after run", queue.len()),
    }
}

/// In-memory claim+ack: enqueue `n` tasks, then claim and ack each one.
/// Claim scans for the highest-priority ready task, so latency grows
/// with queue depth — the note records the starting depth.
pub fn bench_mem_claim_ack(n: usize) -> ScenarioResult {
    let mut queue = Queue::new("bench");
    for i in 0..n {
        queue
            .enqueue(make_task(i))
            .expect("fresh ids never duplicate");
    }
    let now = now_secs();
    let mut durations = Vec::with_capacity(n);
    for _ in 0..n {
        let start = Instant::now();
        let claimed = queue.claim(now, 30).expect("queue is full");
        queue.ack(&claimed.task.id).expect("just claimed");
        durations.push(start.elapsed());
    }
    debug_assert_eq!(queue.len(), 0);
    ScenarioResult {
        name: "mem claim+ack",
        stats: LatencyStats::from_durations(durations),
        note: format!("started at depth {n}; claim is O(depth) scan"),
    }
}

/// Durable enqueue: `n` tasks into a [`PersistentQueue`] in `dir`
/// (created if missing). Every op fsyncs the journal first.
pub fn bench_durable_enqueue(n: usize, dir: PathBuf) -> Result<ScenarioResult, PersistError> {
    let mut queue = PersistentQueue::open(&dir, "bench")?;
    let mut durations = Vec::with_capacity(n);
    for i in 0..n {
        let task = make_task(i);
        let start = Instant::now();
        queue.enqueue(task)?;
        durations.push(start.elapsed());
    }
    let depth = queue.queue().len();
    Ok(ScenarioResult {
        name: "durable enqueue (fsync)",
        stats: LatencyStats::from_durations(durations),
        note: format!("queue depth {depth} after run; 1 fsync/op"),
    })
}

/// TCP round-trip: enqueue `n` tasks over one [`Client`] connection to
/// an in-process [`Server`] on an ephemeral loopback port, then claim
/// and ack each one. Each measured op is one full request/response.
pub fn bench_tcp_roundtrip(n: usize) -> Result<ScenarioResult, ClientError> {
    let listener = TcpListener::bind("127.0.0.1:0").map_err(ClientError::Io)?;
    let addr = listener.local_addr().map_err(ClientError::Io)?;
    let server = Server::in_memory();
    std::thread::spawn(move || {
        // The thread runs for the life of the process; errors here only
        // surface as failed client calls in the benchmark.
        let _ = server.serve(listener);
    });
    let mut client = Client::connect(&addr.to_string())?;
    client.ping()?;

    let mut durations = Vec::with_capacity(n * 3);
    for i in 0..n {
        let start = Instant::now();
        client.enqueue("bench", make_task(i))?;
        durations.push(start.elapsed());
    }
    for _ in 0..n {
        let start = Instant::now();
        let claimed = client.claim("bench", 30)?.expect("queue holds n tasks");
        client.ack("bench", &claimed.task.id)?;
        durations.push(start.elapsed());
    }
    let status = client.status("bench")?;
    Ok(ScenarioResult {
        name: "tcp enqueue+claim+ack",
        stats: LatencyStats::from_durations(durations),
        note: format!(
            "{} enqueue + {} claim+ack round-trips; {} left queued",
            n, n, status.queued
        ),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn d(micros: u64) -> Duration {
        Duration::from_micros(micros)
    }

    #[test]
    fn stats_empty_is_zeroed() {
        let s = LatencyStats::from_durations(vec![]);
        assert_eq!(s.ops, 0);
        assert_eq!(s.total, Duration::ZERO);
        assert_eq!(s.ops_per_sec(), 0.0);
    }

    #[test]
    fn stats_percentiles_use_nearest_rank() {
        // 1..=100 us: p50 = 50, p95 = 95, p99 = 99, mean = 50.5 us.
        let durations: Vec<Duration> = (1..=100).map(d).collect();
        let s = LatencyStats::from_durations(durations);
        assert_eq!(s.ops, 100);
        assert_eq!(s.p50, d(50));
        assert_eq!(s.p95, d(95));
        assert_eq!(s.p99, d(99));
        assert_eq!(s.min, d(1));
        assert_eq!(s.max, d(100));
        assert_eq!(s.mean, Duration::from_nanos(50_500));
        assert!(s.ops_per_sec() > 0.0);
    }

    #[test]
    fn stats_single_sample() {
        let s = LatencyStats::from_durations(vec![d(7)]);
        assert_eq!(s.p50, d(7));
        assert_eq!(s.p99, d(7));
        assert_eq!(s.min, d(7));
        assert_eq!(s.max, d(7));
    }

    #[test]
    fn fmt_duration_units() {
        assert_eq!(fmt_duration(Duration::from_nanos(500)), "0.5 us");
        assert_eq!(fmt_duration(Duration::from_micros(250)), "250.0 us");
        assert_eq!(fmt_duration(Duration::from_millis(2)), "2.00 ms");
    }

    #[test]
    fn make_task_ids_are_unique() {
        let ids: Vec<String> = (0..50).map(|i| make_task(i).id).collect();
        let mut dedup = ids.clone();
        dedup.sort();
        dedup.dedup();
        assert_eq!(ids.len(), dedup.len());
    }

    #[test]
    fn mem_scenarios_measure_all_ops() {
        let enq = bench_mem_enqueue(25);
        assert_eq!(enq.stats.ops, 25);
        assert!(enq.stats.ops_per_sec() > 0.0);
        let ca = bench_mem_claim_ack(25);
        assert_eq!(ca.stats.ops, 25);
        assert!(ca.stats.ops_per_sec() > 0.0);
    }

    #[test]
    fn markdown_renders_a_table_row_per_scenario() {
        let results = vec![bench_mem_enqueue(5)];
        let md = render_markdown(&results, "test env");
        assert!(md.contains("| mem enqueue | 5 |"));
        assert!(md.contains("test env"));
        assert!(md.contains("## Reading the numbers"));
    }
}
