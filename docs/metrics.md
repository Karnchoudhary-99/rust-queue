# Metrics + admin HTTP endpoints

`rq-server` exposes an optional admin HTTP endpoint for operators.
Start it with a second port:

```sh
rq-server --data-dir ./data --admin-addr 127.0.0.1:7879
```

Off by default. The admin port shares the server's stores and
counters, so what it reports is live.

## Endpoints

### `GET /healthz`

```json
{"status": "ok", "draining": false}
```

For load-balancer health checks. It answers as long as the process
is up; it does not check queue health. `draining` turns `true` once
a shutdown was requested, so a balancer can stop sending traffic
before the process exits. See
[graceful-shutdown.md](graceful-shutdown.md).

### `POST /shutdown`

```json
{"status": "shutting_down", "in_flight": 0}
```

Starts a graceful shutdown (same as the `shutdown` wire op). See
[graceful-shutdown.md](graceful-shutdown.md).

### `GET /metrics`

Prometheus text exposition (`text/plain; version=0.0.4`):

```text
# HELP rust_queue_enqueued_total Tasks enqueued.
# TYPE rust_queue_enqueued_total counter
rust_queue_enqueued_total 42
# HELP rust_queue_queued Ready-to-claim tasks per queue.
# TYPE rust_queue_queued gauge
rust_queue_queued{queue="emails"} 3
```

Counters (all `rust_queue_*_total`):

| Counter | Meaning |
| --- | --- |
| `enqueued` | Tasks enqueued (includes schedule firings). |
| `claimed` | Tasks claimed (each claim, including re-claims). |
| `acked` | Tasks acknowledged. |
| `failed` | Tasks failed (retries and dead-letters together). |
| `dead_lettered` | Tasks dead-lettered. |
| `schedules_registered` | Schedules registered. |
| `schedules_cancelled` | Schedules cancelled. |
| `schedules_fired` | Scheduled tasks fired. |
| `duplicates` | Duplicate enqueues skipped by idempotency key (nothing stored). |
| `rejected` | Enqueues rejected because the queue was at its capacity cap (`rust_queue_rejected_total{reason="full"}`). Direct producer enqueues only — scheduled firings lost to a full queue count as `errors`. See [capacity.md](capacity.md). |
| `rate_limited` | Enqueues rejected because the queue's intake bucket was empty (`rust_queue_rejected_total{reason="rate_limited"}`). Direct producer enqueues only — scheduled firings lost to the limit count as `errors`. See [rate-limiting.md](rate-limiting.md). |
| `aged_claims` | Claims where priority aging lifted the task above its base priority (`rust_queue_aged_claims_total`). A steadily climbing count means low-priority work is only getting done because aging rescued it. See [priority-aging.md](priority-aging.md). |
| `results_stored` | Acks that stored a task result (`rust_queue_results_stored_total`). See [task-results.md](task-results.md). |
| `claims_extended` | Claim extensions granted (`rust_queue_claims_extended_total`). See [claim-heartbeat.md](claim-heartbeat.md). |
| `pause_changes` | Queue pause/resume changes (`rust_queue_pause_changes_total`). Counts both directions — a pause and a resume are each one change. See [queue-pause.md](queue-pause.md). |
| `priority_changes` | Task reprioritizations granted (`rust_queue_priority_changes_total`). See [reprioritize.md](reprioritize.md). |
| `cancelled` | Tasks cancelled (`rust_queue_cancelled_total`). See [task-cancellation.md](task-cancellation.md). |
| `long_poll_served` | Long-poll claims that waited and were served a task (`rust_queue_long_poll_served_total`). A claim that finds a task on the first try does not count. See [long-polling.md](long-polling.md). |
| `long_poll_timeouts` | Long-poll claims that waited the full `wait_secs` and got nothing (`rust_queue_long_poll_timeouts_total`). See [long-polling.md](long-polling.md). |
| `imported` | Tasks restored by a dump import (`rust_queue_imported_total`). Counts tasks, not import calls — one import of 50 tasks adds 50. See [dump-restore.md](dump-restore.md). |
| `import_skipped` | Tasks skipped by a dump import (`rust_queue_import_skipped_total`). Counts tasks, not import calls, like `imported`. See [dump-restore.md](dump-restore.md). |
| `auth_failures` | Authentication failures (`rust_queue_auth_failures_total`): wrong tokens on the wire, requests on an unauthenticated connection, bad or missing `Authorization` headers on the admin port. A spike is someone guessing — alert on it. See [auth.md](auth.md). |
| `tls_handshakes` | TLS handshakes completed (`rust_queue_tls_handshakes_total`). See [tls.md](tls.md). |
| `tls_handshake_failures` | TLS handshakes that failed before any request was served (`rust_queue_tls_handshake_failures_total`): plain client, wrong CA, expired cert. A spike is a misconfigured client — or a probe. See [tls.md](tls.md). |
| `errors` | Requests answered with an `error` response. |

Gauges, one set per loaded queue: `rust_queue_queued`,
`rust_queue_claimed`, `rust_queue_delayed`, `rust_queue_dead`.
Only queues the server has loaded appear — a queue that was never
touched has no gauge series (it has no counts to report).

Scrape example:

```yaml
scrape_configs:
  - job_name: rust-queue
    static_configs:
      - targets: ["127.0.0.1:7879"]
```

### `GET /queues`

JSON array of one object per loaded queue:

```json
[{"queue":"emails","queued":3,"claimed":1,"delayed":0,"waiting":0,"dead":0,"paused":false}]
```

`paused` is true while the queue is paused (no task can be
claimed); see [queue-pause.md](queue-pause.md).

## Honest limitations

- **No authentication.** The admin port is an operator endpoint:
  bind it to localhost and put auth in front of it if it ever
  leaves the box.
- **Counters only, no histograms.** There is no request-latency
  tracking — rates and latency are a job for the scraper.
- **In-memory counters.** Counters reset on restart (queue contents
  do not, in durable mode). Do not use them as an audit log.
- **Loaded queues only.** `/metrics` gauges and `/queues` list the
  queues the server has loaded since startup; a durable queue that
  has not been touched yet this run is invisible until its first
  request.
- **No keep-alive.** Each admin connection handles one request and
  closes — fine for a scraper, not a general HTTP server.
