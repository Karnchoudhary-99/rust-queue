# Concurrent worker (parallel handlers)

A sequential worker handles one task at a time: claim, run the
handler to completion, ack, repeat. When the handler is slow — a
200 ms HTTP call, a shell command, a model inference — the queue
drains at one task per handler runtime, no matter how many tasks
are waiting. A concurrent worker runs `N` handler threads at once,
each with its own connection, so slow handlers overlap instead of
queueing behind each other.

## How it works

`WorkerConfig.concurrency` (default 1) sets the thread count.
`Worker::run_concurrent` / `run_concurrent_with_result` spawn that
many threads; each thread runs the same claim/handle/ack loop the
sequential worker runs, on its own connection (a `Client` is a
single TCP stream and cannot be shared — the connection is opened
with the same transport as the worker's main client, TLS + auth
when configured). One task is still claimed by exactly one thread:
the server hands each claim to a single connection, so two threads
never process the same task.

```rust
let config = WorkerConfig {
    queue: "emails".to_string(),
    concurrency: 4,
    max_tasks: Some(100),
    ..WorkerConfig::default()
};
let mut worker = Worker::new(client, config);
let stats = worker.run_concurrent(|task| {
    send_mail(&task.payload)?; // your handler; must be Fn, not FnMut
    Ok(())
})?;
println!("peak overlap: {}", stats.peak_in_flight);
```

The handler must be `Fn` (not `FnMut`): it is shared across
threads, so it cannot hold mutable state. Share state through
`Arc<Mutex<…>>` or atomics if the handler needs it — the same rule
as any multi-threaded code.

## Rules

- `concurrency` must be in `1..=64` (`MAX_CONCURRENCY`); anything
  else makes `run_concurrent` return `WorkerError::Config` before
  any thread starts, so nothing is claimed. `1` behaves exactly
  like the sequential loop (same stats, same error behaviour).
- `max_tasks` is a soft cap when concurrency is above 1: up to
  `concurrency - 1` extra tasks may be processed past it, because
  threads claim in parallel and each checks the budget before its
  own claim. With `max_tasks: Some(8)` and 4 threads, 8–11 tasks
  may be processed. If the cap must be exact, use concurrency 1.
- `WorkerStats.peak_in_flight` reports the most handlers running at
  once: 1 for a sequential run that processed at least one task, 0
  for a run that processed nothing, and the observed peak for a
  concurrent run — that is how you tell the threads actually
  overlapped, rather than taking the thread count on trust.
- A drain still finishes every in-flight task: the shutdown handle
  and `--stop-file` are checked by every thread between tasks, and
  the run joins all threads before returning, so a task claimed
  before the drain is acked/failed first. `stats.drained` is set.
- Transport errors behave like the sequential loop — a thread
  retries a few times (`max_consecutive_errors`), then records the
  error and the run fails with it. The difference is coordination:
  the first thread to give up records the error in shared state, so
  the other threads stop claiming too instead of working on a dead
  server. An ack/fail error fails the run the same way (the task
  itself is not lost: its visibility timeout requeues it).
- A handler panic kills only its thread: the run joins the rest,
  reports the stats for what was processed, and the panicked
  thread's task reappears when its visibility timeout expires.
- Heartbeats keep working per task: each thread starts a heartbeat
  for the task it is handling when `heartbeat_secs` is set, so a
  slow handler on a concurrent worker keeps its lease exactly like
  a slow handler on a sequential one.

## Using it

`rq-worker --concurrency N` runs N handler threads (default 1).
The `--exec` command and `--dry-run` handlers both work — they are
`Fn` handlers, so the same code runs in either mode. The done line
reports `peak_in_flight`:

```sh
rq-server &
rq-worker --queue emails --concurrency 4 --exec "python3 send_mail.py" --max-tasks 20
# rq-worker: done — processed=20 acked=20 failed=0 dead=0 errors=0 peak_in_flight=4 drained=false
```

Try `cargo run --bin rq -- concurrent`: 8 tasks with a 200 ms
handler, first with 1 thread then with 4 — about 1.7 s vs 0.5 s
on this machine, with `peak_in_flight` 1 vs 4.

## When not to use it

- The handler is CPU-bound on one core anyway: threads share the
  process, so N threads on a 1-core box buy nothing (and cost N
  connections).
- Tasks must run strictly in order: threads claim in parallel, so
  completion order is not enqueue order. Use concurrency 1, or
  make ordering a dependency chain (see `docs/task-dependencies.md`).
- The handler is not thread-safe: it writes to a shared file, uses
  a non-`Sync` client, or keeps mutable state. Keep concurrency 1
  until the handler is safe to share.
- The server is the bottleneck: N threads hold N connections and
  claim N tasks at once; if the server is a small box, that is N
  times the load for the same throughput.

## Honest limitations

- No work stealing or dynamic scaling: the thread count is fixed
  for the run. If the queue is empty, the extra threads just poll
  (or long-poll) like one thread would.
- `peak_in_flight` is observed, not guaranteed: if tasks arrive
  one at a time, 4 threads may never overlap, and the peak stays 1
  even though the worker was configured for 4. That is correct —
  the peak reports what happened, not what was configured.
- The soft `max_tasks` cap (above) is inherent to claiming in
  parallel; there is no lock around claim-then-count that would
  make it exact without serialising the claims.
