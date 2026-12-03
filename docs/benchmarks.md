# Benchmarks

Measured with `cargo run --release --bin rq-bench` on this machine:

- OS: linux / x86_64
- Toolchain: rustc 1.99.1 (58cf8f9c3 2026-10-13)
- Date: 2026-12-03
- CPU: AMD EPYC 9D64 88-Core Processor (4 cores)

| Scenario | Ops | Ops/s | Mean | p50 | p95 | p99 | Notes |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | --- |
| mem enqueue | 10000 | 1004454 | 0.9 us | 0.1 us | 0.3 us | 4.5 us | queue depth 10000 after run |
| mem claim+ack | 10000 | 10485 | 95.3 us | 96.8 us | 178.0 us | 270.6 us | started at depth 10000; claim is O(depth) scan |
| durable enqueue (fsync) | 1000 | 110355 | 9.0 us | 7.5 us | 13.0 us | 35.9 us | queue depth 1000 after run; 1 fsync/op |
| tcp enqueue+claim+ack | 4000 | 9311 | 107.3 us | 110.4 us | 196.7 us | 263.4 us | 2000 enqueue + 2000 claim+ack round-trips; 0 left queued |

## Reading the numbers

- **In-memory** ops are a single thread against `Queue` directly;
claim is an O(queue depth) scan for the highest-priority ready task,
so claim+ack throughput falls as the queue grows (see the note).
- **Durable** enqueue fsyncs the journal before the task is visible,
so its throughput is the disk's fsync rate, not CPU.
- **TCP** round-trips go through a real `rq-server` over loopback:
one client, one request at a time (the server holds a single global
lock per request). Parallel clients would overlap connection handling
but still serialize on that lock.
- Numbers vary run to run (disk, CPU frequency, load). Re-run
`rq-bench` to compare on your own hardware; do not treat these as
a service-level guarantee.
