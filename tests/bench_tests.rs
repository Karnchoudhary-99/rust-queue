//! Integration tests for the benchmark harness (`src/bench.rs`):
//! every scenario runs end-to-end at small N and its results are
//! internally consistent — the numbers themselves are not asserted
//! (they vary by machine and load), only the counts and the state
//! left behind.
use rust_queue::bench::{
    bench_durable_enqueue, bench_mem_claim_ack, bench_mem_enqueue, bench_tcp_roundtrip,
};
use rust_queue::PersistentQueue;
use std::path::PathBuf;

fn temp_dir(tag: &str) -> PathBuf {
    std::env::temp_dir().join(format!("rq-bench-test-{}-{}", std::process::id(), tag))
}

#[test]
fn mem_enqueue_reports_every_op() {
    let r = bench_mem_enqueue(50);
    assert_eq!(r.stats.ops, 50);
    assert!(r.stats.ops_per_sec() > 0.0);
    assert!(r.note.contains("queue depth 50"));
}

#[test]
fn mem_claim_ack_drains_the_queue() {
    let r = bench_mem_claim_ack(50);
    assert_eq!(r.stats.ops, 50);
    assert!(r.stats.ops_per_sec() > 0.0);
    assert!(r.note.contains("started at depth 50"));
}

#[test]
fn durable_enqueue_survives_reopen() {
    let dir = temp_dir("durable");
    let _ = std::fs::remove_dir_all(&dir);
    let r = bench_durable_enqueue(10, dir.clone()).expect("bench in temp dir");
    assert_eq!(r.stats.ops, 10);
    assert!(r.stats.ops_per_sec() > 0.0);
    // The 10 tasks are really on disk: reopen and count them.
    let reopened = PersistentQueue::open(&dir, "bench").expect("reopen");
    assert_eq!(reopened.queue().len(), 10);
    assert_eq!(reopened.skipped_journal_lines(), 0);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn tcp_roundtrip_drains_the_queue() {
    // 10 enqueues + 10 claim+ack pairs = 20 measured round-trips.
    let r = bench_tcp_roundtrip(10).expect("in-process server");
    assert_eq!(r.stats.ops, 20);
    assert!(r.stats.ops_per_sec() > 0.0);
    assert!(r.note.contains("0 left queued"));
}
