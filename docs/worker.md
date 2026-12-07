# Worker client library + `rq-worker` CLI

The server is only half a queue: something has to *do* the work. The
client library (`src/client.rs`) and worker loop (`src/worker.rs`) are
that half, and `rq-worker` is the ready-made consumer process.

## `Client`: a blocking TCP client

```rust
use rust_queue::{Client, Task};

let mut client = Client::connect("127.0.0.1:7878")?;
client.ping()?;
let id = client.enqueue("emails", Task::new("t1", "emails", serde_json::json!({"to": "a@b.c"})))?;
let claimed = client.claim("emails", 30)?;   // Option<ClaimedTask>
client.ack("emails", "t1")?;
let state = client.fail("emails", "t1", 5)?; // TaskState::Queued (retry) or Dead
let status = client.status("emails")?;       // QueueStatus { queued, claimed, dead }
```

Notes:

- One `Client` = one TCP connection, synchronous, std-only. A worker
  process runs one client per thread.
- Every call writes one NDJSON request line and reads one response
  line (same framing as `docs/wire-protocol.md`, same 1 MiB cap).
- Read/write timeouts default to 30 s (`Client::connect_timeout`
  overrides). A dead server fails a call instead of hanging the
  worker.
- `Client::request(&Request)` is the raw form: it returns the
  response as-is, including `Response::Error`. The typed methods map
  that to `ClientError::Server` and a wrong-kind response to
  `ClientError::UnexpectedResponse`.
- A client never reconnects. If the connection drops, calls fail with
  `ClientError::Io` / `ClientError::Protocol` and the caller should
  build a fresh client. `Worker` counts consecutive transport errors
  and gives up after `max_consecutive_errors` (default 5) so a
  supervisor can restart it cleanly.

## `Worker`: the claim/handle/ack loop

```rust
use rust_queue::{Client, HandlerError, Worker, WorkerConfig};

let client = Client::connect("127.0.0.1:7878")?;
let config = WorkerConfig {
    queue: "emails".to_string(),
    max_tasks: Some(100), // None = run forever
    ..WorkerConfig::default()
};
let mut worker = Worker::new(client, config);
let stats = worker.run(|task| {
    send_email(&task.payload).map_err(|e| HandlerError::retry(e.to_string()))
})?;
println!("acked={} failed={} dead={}", stats.acked, stats.failed, stats.dead);
```

- The handler returns `Ok(())` → ack, `Err(HandlerError)` → fail
  with the configured backoff. `HandlerError::retry` vs
  `HandlerError::permanent` is advisory only: the server retries a
  failed task until `max_attempts` either way, then dead-letters it.
  A permanent failure still consumes an attempt — the distinction
  exists so logs can tell a bad payload from a transient outage.
- `Worker::run_with_result` is the same loop with a handler that
  returns `Ok(Some(value))` to store `value` as the task's result
  (fetchable later with `get_result`), or `Ok(None)` to ack without
  one. See [task-results.md](task-results.md).
- An empty queue is polled every `poll_interval` (default 500 ms) —
  or waited on instead: `WorkerConfig.long_poll_secs`
  (`--long-poll-secs` on the CLI, max 20 s) makes an empty claim wait
  server-side for a task to arrive, and the worker does not sleep
  `poll_interval` after an empty long-poll. See
  [long-polling.md](long-polling.md).
- Handler failures never stop the loop. Transport errors sleep and
  retry; after `max_consecutive_errors` in a row the run returns
  `WorkerError::Client`.
- Shutdown: drain gracefully — `Worker::shutdown_handle()` from
  another thread, or `WorkerConfig.stop_file` (`--stop-file` on the
  CLI) for a supervisor to `touch`. The current task always
  finishes (acked/failed) before the loop exits; `stats.drained`
  is set. Killing the process still works too: a claimed-but-unacked
  task reappears when its visibility timeout expires. See
  [graceful-shutdown.md](graceful-shutdown.md).
- Long handlers: `WorkerConfig.heartbeat_secs` (`--heartbeat-secs`
  on the CLI) renews the claim every interval while a handler runs,
  so a job slower than the visibility timeout keeps its lease
  instead of being reclaimed mid-work. Pick an interval well under
  the timeout. See [claim-heartbeat.md](claim-heartbeat.md).
- Protected servers: `WorkerConfig.auth_token` (`--auth-token` on
  the CLI, or the `RQ_TOKEN` environment variable) authenticates
  the worker — and its heartbeat thread, which opens its own
  connection — against a server started with
  `rq-server --auth-token …`. Connect the main client with
  `Client::connect_auth`. See [auth.md](auth.md).
- TLS servers: `WorkerConfig.tls` (`--tls-ca` on the CLI, plus
  `--tls-server-name` when the certificate is not for `localhost`)
  connects the worker — and its heartbeat thread — over TLS to a
  server started with `rq-server --tls-cert … --tls-key …`.
  Connect the main client with `Client::connect_tls`. See
  [tls.md](tls.md).
- Parallel handlers: `WorkerConfig.concurrency` (`--concurrency`
  on the CLI, 1..=64, default 1) runs N handler threads at once via
  `Worker::run_concurrent` / `run_concurrent_with_result`, each
  with its own connection, so slow handlers overlap. The handler
  must be `Fn`, not `FnMut`. `max_tasks` is a soft cap there (up
  to `concurrency - 1` extra tasks may slip past it), and
  `stats.peak_in_flight` reports the observed overlap. A drain
  still finishes every in-flight task. See
  [concurrent-worker.md](concurrent-worker.md).

## `rq-worker`: the CLI consumer

```sh
rq-server &                                    # start a server first
rq-worker --queue emails --dry-run             # print payloads, ack them
rq-worker --queue emails --exec "python3 send_mail.py"
rq-worker --queue emails --exec "sh worker.sh" --max-tasks 10
```

With `--exec <command>`, each claimed task runs the command with:

- `RQ_TASK_ID` — the task id
- `RQ_QUEUE` — the queue name
- `RQ_PAYLOAD` — the task payload as compact JSON

Exit status 0 acks the task; anything else fails it (retry with
backoff, dead-letter after `max_attempts`). The command is split on
whitespace — no shell is involved, so use a wrapper script if you
need shell features.

Flags: `--addr` (default `127.0.0.1:7878`), `--queue` (required),
`--poll-ms` (default 500), `--visibility-timeout` (default 30 s),
`--backoff` (default 5 s), `--max-tasks` (default: run forever),
`--stop-file` (drain when the file appears), `--heartbeat-secs`
(renew the claim every N seconds while a task runs; pick N well
under `--visibility-timeout`), `--long-poll-secs` (wait up to N
seconds server-side for a task instead of polling; max 20),
`--concurrency` (run N handler threads at once; default 1).

## Honest limitations

- One connection per client, no pooling and no reconnect — a worker
  that loses its server must be restarted by its supervisor.
- The worker loop is single-threaded: one task at a time per worker.
  Scale by running more `rq-worker` processes (the visibility
  timeout keeps them from double-claiming).
- `--exec` splits on whitespace; commands with quoted arguments need
  a wrapper script.
- `HandlerError::permanent` does not skip the server's retry policy:
  the task still retries until `max_attempts`.
