# rust-queue

A Redis-style distributed task queue in Rust — named queues, priority
claiming, visibility timeouts, retries with backoff, and dead-lettering.

> **Status:** complete — project #42 of the portfolio program (public since 2026-12-08).

## Roadmap

- [x] Project scaffold (Cargo workspace, README roadmap, license, gitignore, CI)
- [x] Core queue: enqueue / claim / ack / fail / dead-letter (in-memory)
- [x] Persistence (append-only log + snapshots)
- [x] TCP server + wire protocol (enqueue/claim/ack/fail over the network)
- [x] Worker client library + CLI
- [x] Delayed + scheduled jobs
- [x] Metrics + admin HTTP endpoints
- [x] Benchmarks + docs

## Depth (post-roadmap hardening)

The roadmap is complete, and the depth phase hardened it further before
the public flip on 2026-12-08 (pace rule: minimum 5–7 days per project):

- [x] Dead-letter management (2026-12-04): list / requeue / discard /
  purge-dead / purge-queue over the wire, on the typed client, and on
  the `rq` CLI — journaled in durable mode, with a fresh retry budget
  on requeue. See [docs/dead-letter.md](docs/dead-letter.md).
- [x] Task TTL + batch operations (2026-12-04): `expires_at` on tasks,
  `ttl_secs` on enqueue, a 1-second automatic expiry sweep (plus an
  on-demand `expire` op), atomic `enqueue_many` and priority-ordered
  `claim_many` over the wire, on the typed client, and `expire` on
  the `rq` CLI — journaled in durable mode via an `Expired` record.
  See [docs/task-ttl.md](docs/task-ttl.md).
- [x] Task dependencies (2026-12-04): `depends_on` on tasks — a task
  is claimable only once every dependency has finished (acked,
  expired, or discarded); dead-lettered dependencies keep blocking
  until requeued or discarded. Enqueue validates unknown
  dependencies and cycles; chains can be enqueued atomically with
  `enqueue_many`. Status reports dep-blocked tasks as `waiting`
  (wire, typed client, admin `/metrics` gauge and `/queues`). No
  new journal record — chains survive restarts and checkpoints.
  See [docs/task-dependencies.md](docs/task-dependencies.md).
- [x] Retry / backoff policies (2026-12-04): per-task `retry_policy` —
  fixed, linear, exponential, and jittered (deterministic, factor in
  [0.5, 1.0)) — evaluated from `attempts` on every failure; the wire
  `fail` op's `backoff_secs` is now optional and overrides the policy
  for one failure only, and the worker uses the policy unless
  `--backoff` is given. Schedules can set a policy for fired tasks.
  Policies survive restarts and journal replay. Try
  `cargo run --bin rq -- retry exponential:5:2:300`.
  See [docs/retry-policies.md](docs/retry-policies.md).
- [x] Idempotency keys (2026-12-04): per-task `idempotency_key` —
  enqueueing a second task with the same key in the same queue returns
  the original task's id (`duplicate: true` on the wire) and stores
  nothing new; the key is held while the task is live or
  dead-lettered, and released on ack, expiry, discard, or purge.
  Duplicates write no journal record and are counted as
  `rust_queue_duplicates_total`. Try
  `cargo run --bin rq -- idem order-42`.
  See [docs/idempotency.md](docs/idempotency.md).
- [x] Graceful shutdown / draining (2026-12-04): the `shutdown` wire
  op (or `POST /shutdown` on the admin port) stops new work
  (`enqueue`/`claim`/`schedule` rejected) while ack/fail/status keep
  working, stops the scheduler ticker, and exits once no request is
  in flight and no task is claimed (or the `--drain-timeout-secs`
  timeout elapses, default 30 s) — so a worker holding a task gets
  a chance to finish it. Workers drain too: `Worker::shutdown_handle()` in-process,
  or `--stop-file` for a supervisor to `touch` — the current task
  always finishes first (`stats.drained` is set). Status reports
  `draining` + `in_flight`; `/healthz` reports `draining` for load
  balancers.
  See [docs/graceful-shutdown.md](docs/graceful-shutdown.md).
- [x] Queue capacity limits & backpressure (2026-12-05): per-queue
  `max_depth` cap on live tasks (queued + claimed + delayed;
  dead-lettered tasks do not count) — enqueues past the cap are
  rejected with a `queue … is full` error, batches atomically, and
  counted as `rust_queue_rejected_total{reason="full"}`. Set with the
  `set_max_depth` wire op, `Client::set_max_depth`, or
  `rq capacity <n|none>`; reported in `status` as `max_depth`.
  Lowering a cap never drops tasks; idempotent duplicates are still
  reported when full; requeueing a dead task counts as a new live
  task. The cap is journaled in durable mode and folded into
  checkpoints, so it survives restarts.
  See [docs/capacity.md](docs/capacity.md).
- [x] Priority aging / anti-starvation (2026-12-05): per-queue
  `AgingConfig` (`boost_every_secs`, `max_boosts`) — a task that
  waits long enough climbs one priority step per interval, capped
  at Critical, so a stream of high-priority work cannot starve
  low-priority tasks forever. Claims order by effective priority
  (reported on each claim), wait measured from enqueue time;
  delayed and dependency-blocked tasks gain nothing while
  unclaimable. Set with the `set_aging` wire op,
  `Client::set_aging`, or `rq aging <boost_secs>:<max_boosts>|none`;
  reported in `status` as `aging`; aged claims counted as
  `rust_queue_aged_claims_total`. The config is journaled in
  durable mode and folded into checkpoints, so it survives restarts.
  See [docs/priority-aging.md](docs/priority-aging.md).
- [x] Task results (2026-12-05): the wire `ack` op takes an optional
  `result` (any JSON value) — stored as the task's return value and
  fetchable later with the read-only `get_result` op (`TaskResult`:
  `id`, `queue`, `result`, `finished_at`, `attempts`). At most 100
  results per queue, oldest evicted; a queue purge drops them, and
  re-enqueueing an id drops the previous run's result so a poll never
  sees a stale one. `Worker::run_with_result` lets handlers return a
  value; `Client::ack_with_result` / `get_result` on the typed
  client; `rq result <id>` on the CLI. Journaled with the ack in
  durable mode and folded into checkpoints; counted as
  `rust_queue_results_stored_total`.
  See [docs/task-results.md](docs/task-results.md).
- [x] Claim heartbeat / visibility-timeout extension (2026-12-05): the
  wire `extend_claim` op renews a claimed task's lease — the new
  deadline is `now + extra_secs` (never stacked), `extra_secs` in
  `1..=86400`, and only a live, unexpired claim can be extended, so
  an old holder cannot resurrect a lease another worker may have
  taken. Extensions are journaled in durable mode and folded into
  checkpoints, counted as `rust_queue_claims_extended_total`, and
  allowed while the server drains. `WorkerConfig.heartbeat_secs`
  (or `rq-worker --heartbeat-secs`) renews the claim on a background
  thread while a handler runs, so a job slower than its visibility
  timeout keeps its task; `rq extend <id>:<secs>` does it by hand,
  and `rq heartbeat` demos the pattern. Try
  `cargo run --bin rq -- heartbeat`.
  See [docs/claim-heartbeat.md](docs/claim-heartbeat.md).
- [x] Queue pause / resume (2026-12-05): the wire `set_paused` op
  pauses a queue — `claim`/`claim_many` return nothing while
  paused, but enqueues still land and in-flight work can still be
  acked, failed, or extended, so a pause is a maintenance window,
  not a shutdown. `status` reports `paused`, `Client::set_paused`
  / `QueueStatus.paused` on the typed client, `rq pause` / `rq
  resume` on the CLI, `rust_queue_pause_changes_total` counted,
  and `GET /queues` reports `paused` per queue. The state is
  journaled in durable mode and folded into checkpoints, so a
  restart never silently resumes a queue.
  See [docs/queue-pause.md](docs/queue-pause.md).
- [x] Batch ack / fail (2026-12-05): the wire `ack_many` /
  `fail_many` ops ack or fail several claimed tasks in one call,
  each id handled independently — a bad id is reported in `errors`
  and does not stop the rest, so a partial batch is a normal
  response, not an error. `fail_many` uses each task's own retry
  policy and reports `(id, state)` per task; `ack_many` stores no
  result. `Client::ack_many` / `fail_many` on the typed client,
  `rq ack-many` / `fail-many` on the CLI, both stay available while
  draining, and each entry counts in the acked/failed/dead
  counters. In durable mode each entry is journaled with the
  existing `Acked` / `Failed` records.
  See [docs/batch-ops.md](docs/batch-ops.md).
- [x] Task listing & inspection (2026-12-05): the wire `list_tasks`
  / `get_task` ops — list tasks oldest first, filtered by lifecycle
  state (`Queued` / `Claimed` / `Done` / `Dead`), paginated with
  `limit` / `offset` and a `total` for paging, or fetch one task by
  id (live or dead-lettered). Both are read-only: an unknown queue
  answers empty / `null` and is never created, a queue on disk is
  loaded first so the listing survives restarts, nothing is
  journaled, and both stay available while the server drains. A
  `Done` filter always finds nothing — acked tasks leave the queue;
  finished tasks live in the results store instead.
  `Client::list_tasks` / `get_task` on the typed client,
  `rq tasks [state] [--limit n] [--offset n]` / `rq inspect <id>`
  on the CLI.
  See [docs/task-listing.md](docs/task-listing.md).
- [x] Queue statistics & insights (2026-12-06): the wire
  `queue_stats` op — live depth (queued / claimed / delayed /
  waiting / dead / results stored), lifetime totals (enqueued /
  claimed / acked / failed / dead-lettered / expired since this
  process loaded the queue), wait (created to first claim) and
  processing (claim start to ack) timing as count / total / min /
  max with a derived mean, and oldest queued / claimed ages — plus
  `paused`, `max_depth`, and `rate_limit`. Read-only: an unknown queue answers
  all-zero stats and is never created, a queue on disk is loaded
  first so the depth survives restarts, nothing is journaled, and
  the op stays available while the server drains. Totals and timing
  samples are in-memory and reset on restart (live depth does not);
  a task claimed before a restart contributes no processing sample
  when it acks. `Client::queue_stats` on the typed client,
  `rq stats` on the CLI, `GET /queues/<name>/stats` on the admin
  port (loaded queues only).
  See [docs/queue-stats.md](docs/queue-stats.md).
- [x] Per-queue rate limiting (2026-12-06): token-bucket intake
  limiting — `rate_per_sec` tasks per second on average with
  bursts of up to `burst`, clocked by the task's `created_at`
  (stamped by the server on intake). Enqueues past the bucket are
  rejected with a `queue … is rate-limited` error, batches
  atomically (one token per task), and counted as
  `rust_queue_rejected_total{reason="rate_limited"}`. Validation
  errors win over the cap, the cap wins over the rate limit;
  idempotent duplicates are still reported when limited, and
  `requeue_dead` never spends a token. Set with the
  `set_rate_limit` wire op, `Client::set_rate_limit`, or
  `rq rate-limit <rate>:<burst>|none`; reported in `status` as
  `rate_limit` and in `queue_stats`. The config is journaled in
  durable mode and folded into checkpoints, so it survives
  restarts — the bucket itself is in-memory and refills on
  restart. The scheduler ticker now stamps `created_at` on fired
  tasks, so scheduled firings refill the bucket correctly (and
  their wait-time stats are no longer inflated).
  See [docs/rate-limiting.md](docs/rate-limiting.md).
- [x] Task reprioritization (2026-12-06): the wire `set_priority`
  op changes a queued task's priority — the new priority takes
  effect on the very next claim, and aging boosts still accrue from
  the original `created_at`. Only queued tasks can move: claimed
  tasks are rejected (`task … is not queued`), dead-lettered/acked
  ids are unknown. The change is journaled in durable mode and
  folded into checkpoints (the priority rides on the task itself),
  counted as `rust_queue_priority_changes_total`, and stays
  available while the server drains. `Client::set_priority` returns
  `(old, new)`; `rq priority <id>:<level>` on the CLI, `rq
  reprioritize` demos the jump. See
  [docs/reprioritize.md](docs/reprioritize.md).
- [x] Long-poll claims (2026-12-06): `wait_secs` on the wire
  `claim` / `claim_many` ops — the server waits up to that many
  seconds (max 20) for a task to become claimable before answering
  empty, re-checking every 100 ms with the store lock released
  between checks, so enqueues proceed while a worker waits. A claim
  that arrives while draining answers at once; over-cap waits and
  real errors answer at once too. `claim_many` waits for the first
  task and answers with whatever is ready then. Counted as
  `rust_queue_long_poll_served_total` /
  `rust_queue_long_poll_timeouts_total`. `Client::claim_wait` /
  `claim_many_wait` raise the read timeout for the one call;
  `WorkerConfig.long_poll_secs` / `rq-worker --long-poll-secs N`
  replace polling with waiting; `rq longpoll` demos the wire path
  (task enqueued 1.5 s later, claimed after ~1.6 s). See
  [docs/long-polling.md](docs/long-polling.md).
- [x] Queue dump & restore (2026-12-06): the wire `dump` op exports
  every task in a queue — live and dead-lettered, oldest first — as
  paginated JSON (1 MiB line cap, so big queues page), and `import`
  restores a dump into any queue. An import is deliberately *not*
  atomic: each task is judged on its own — duplicates, expired tasks,
  `Done` tasks, unknown dependencies, cycles, and over-cap live tasks
  are skipped with a reason, never failing the whole restore. Claimed
  tasks come back queued (a claim is a lease held by a worker that is
  gone); dead tasks land back dead with attempts intact. In durable
  mode the landing set is journaled as one `Imported` record and
  survives restarts and checkpoints; skipped tasks journal nothing.
  Counted as `rust_queue_imported_total` /
  `rust_queue_import_skipped_total`; `dump` stays available while
  draining, `import` is rejected like other new work.
  `Client::dump` / `Client::import`; `rq dump > backup.json` and `rq
  restore backup.json` on the CLI (live check caught a real bug: the
  `queued: N tasks` seeding line went to stdout and broke the
  redirected JSON — it now goes to stderr for `dump`). See
  [docs/dump-restore.md](docs/dump-restore.md).
- [x] Shared-secret authentication (2026-12-07): one token guards a
  server — `rq-server --auth-token <token>` (or `RQ_AUTH_TOKEN`).
  Every wire connection must authenticate first (`authenticate` op,
  before any other request; a wrong token gets one try per
  connection, then it is closed), and every admin HTTP request must
  carry `Authorization: Bearer <token>` (including `/healthz` and
  `/metrics`). No token set means no auth — existing clients keep
  working unchanged. `Client::connect_auth` / `Client::authenticate`
  on the typed client; `WorkerConfig.auth_token` /
  `rq-worker --auth-token` (or `RQ_TOKEN`) for workers, including
  the heartbeat thread's own connection. Token comparison is
  constant-time in content; failures count as
  `rust_queue_auth_failures_total`. The token is never logged and
  never written to the journal. The token travels in cleartext
  unless TLS is on — see the TLS entry below. `rq auth` demos the
  three outcomes. See [docs/auth.md](docs/auth.md).
- [x] TLS on the wire protocol (2026-12-07): the NDJSON wire
  protocol inside a TLS 1.2+ session (rustls, ring, default
  feature — `--no-default-features` keeps the std-only build).
  `rq-server --tls-cert/--tls-key` serves TLS (PEM chain + key,
  both flags together or neither; a bad file fails at startup
  instead of serving plain by accident), `Client::connect_tls` /
  `connect_timeout_tls` / `connect_tls_auth` (+ timeout variants)
  connect to it, and `WorkerConfig.tls` / `rq-worker --tls-ca`
  (+ `--tls-server-name`) covers the worker and its heartbeat
  thread. The client trusts exactly the CA file it is given (a CA
  bundle, or the server's own self-signed certificate) — there is
  deliberately no skip-verification mode. The handshake runs
  explicitly at connect time (10 s timeout), so a plain client on
  a TLS port, a wrong CA, a name mismatch, or a TLS client on a
  plain port all fail closed before any queue op. Counted as
  `rust_queue_tls_handshakes_total` /
  `rust_queue_tls_handshake_failures_total`. The admin HTTP port
  stays plain (localhost or a proxy), and there is no mTLS — auth
  is still the shared secret, now inside the encrypted session.
  `rq tls` demos the three outcomes (plain / wrong CA / right CA).
  See [docs/tls.md](docs/tls.md).
- [x] Concurrent worker (2026-12-07): `WorkerConfig.concurrency`
  (1..=64) runs N handler threads at once via
  `Worker::run_concurrent` / `run_concurrent_with_result`, each
  with its own connection (TLS + auth when configured), so slow
  handlers overlap instead of queueing behind each other — 8 tasks
  with a 200 ms handler take ~1.7 s with 1 thread vs ~0.5 s with 4.
  One task is still claimed by exactly one thread; a drain still
  finishes every in-flight task; `max_tasks` is a documented soft
  cap (up to `concurrency - 1` extra tasks may slip past it); and
  `WorkerStats.peak_in_flight` reports the observed overlap.
  `rq-worker --concurrency N` on the CLI; `rq concurrent` demos
  the wall-clock difference. See
  [docs/concurrent-worker.md](docs/concurrent-worker.md).
- [x] Task cancellation (2026-12-07): the wire `cancel` op removes
  a queued task permanently — it never runs, its id is freed, and
  the capacity it held is freed too. Only queued tasks can be
  cancelled (delayed and dependency-blocked count): claimed tasks
  are rejected (`task … is not queued`), dead-lettered/acked ids
  are unknown. The cancellation is journaled in durable mode and
  survives restarts and checkpoints, counted as
  `rust_queue_cancelled_total` and in the queue's lifetime
  `total_cancelled`, and stays available while the server drains.
  `Client::cancel`, `DELETE /queues/<name>/tasks/<id>` on the admin
  endpoint, `rq cancel <id>` on the CLI; `rq cancel-demo` demos
  the flow. See [docs/task-cancellation.md](docs/task-cancellation.md).
- [x] Per-queue visibility timeout (2026-12-07): the wire
  `set_visibility_timeout` op sets the lease applied to claims that
  carry no explicit per-call timeout (30 s default, 1 s..=24 h);
  an explicit per-call timeout still overrides it for one claim.
  `status` reports the timeout, `Client::set_visibility_timeout` /
  `claim_with_queue_timeout` / `claim_many_with_queue_timeout` on
  the typed client, `rq visibility` on the CLI, and the REST claim
  body follows the same rule. Journaled in durable mode and folded
  into checkpoints; old snapshots load with the historical 30 s.
  See [docs/visibility-timeout.md](docs/visibility-timeout.md).
- [x] Task labels (2026-12-07): free-form tags on tasks (max 10
  per task, 64 chars each, enforced at enqueue; import skips a
  bad-label task with a reason). `list_tasks` filters by one exact
  label, composing with the state filter and pagination;
  `Client::list_tasks_with_label`, `rq tasks --label`, and the REST
  `GET /queues/<name>/tasks?label=` carry it. Labels travel with
  the task through journals, snapshots, and dumps, and never affect
  claiming. See [docs/task-labels.md](docs/task-labels.md).
- [x] Multi-queue claim (2026-12-07): the wire `claim_any` op
  claims the highest-priority ready task from the first queue in a
  given list that has one — the answer is the existing `claimed`
  response, whose `queue` names where the task came from. Order is
  the priority: a busy first queue starves later ones by design.
  A paused queue is skipped; an empty list and a bad name are
  errors, validated before any claim is attempted; `wait_secs`
  long-polls across all listed queues. Served claims count in
  `rust_queue_claimed_total` like a plain claim. `Client::claim_any`
  / `claim_any_wait` return the winning queue with the claim, and
  `rq claim-any` demos the three outcomes. See
  [docs/multi-queue-claim.md](docs/multi-queue-claim.md).

## Quick start

```sh
cargo test
cargo run -- claim   # demo: enqueue 3 tasks, claim + ack one
```

## Persistence

```sh
cargo run -- --data-dir ./data        # enqueue 3 tasks, durably
cargo run -- --data-dir ./data claim  # claim + ack one (survives restarts)
cargo run -- --data-dir ./data status
cargo run -- --data-dir ./data checkpoint  # snapshot + truncate journal
```

Every mutation is appended to `journal.log` and `fsync`ed *before* it is
applied in memory; `checkpoint` writes an atomic `snapshot.json` and
truncates the journal. A crash loses at most a torn final journal line,
which is skipped on reopen. See [docs/persistence.md](docs/persistence.md)
for the format, recovery procedure, and honest limitations.

## TCP server

```sh
cargo run --bin rq-server                     # in-memory, 127.0.0.1:7878
cargo run --bin rq-server -- --data-dir ./data  # durable: queues survive restarts
cargo run --bin rq-server -- --tls-cert server.crt --tls-key server.key  # TLS on the wire port
```

Clients speak newline-delimited JSON — one request per line, one
response per line (`ping`, `enqueue`, `claim`, `ack`, `fail`, `status`).
See [docs/wire-protocol.md](docs/wire-protocol.md) for the full op table
and a live `nc` example. TLS clients use
`Client::connect_tls` (`rq-worker --tls-ca …`); see
[docs/tls.md](docs/tls.md).

## Worker client + CLI

```sh
cargo run --bin rq-server &  # start a server first
cargo run --bin rq-worker -- --queue demo --dry-run --max-tasks 3
cargo run --bin rq-worker -- --queue demo --exec "python3 send_mail.py"
```

`Client` (blocking, std-only) speaks the wire protocol from Rust
code; `Worker` runs the claim/handle/ack loop with retry stats; and
`rq-worker` consumes a queue by running a command per task
(`RQ_TASK_ID`, `RQ_QUEUE`, `RQ_PAYLOAD` in the environment, exit 0
acks). See [docs/worker.md](docs/worker.md) for the API, flags, and
honest limitations.

## Delayed + scheduled jobs

```sh
# enqueue with delay_secs=3600 via the client, or the raw NDJSON op
{"op":"enqueue","queue":"emails","task":{...},"delay_secs":3600}
{"op":"schedule","queue":"reports","payload":{"job":"nightly"},"interval_secs":3600}
{"op":"list_schedules"}
{"op":"cancel_schedule","id":"sched-1"}
```

Delayed tasks are unclaimable until their time comes and show as
`delayed` in status; schedules fire a fresh task (`sched-1-3`, ...)
every interval, skip missed runs instead of backfilling, and survive
restarts in durable mode (`<data-dir>/schedules.json`). See
[docs/scheduled-jobs.md](docs/scheduled-jobs.md) for the rules and
honest limitations.

## Metrics + admin HTTP endpoints

```sh
rq-server --data-dir ./data --admin-addr 127.0.0.1:7879
curl 127.0.0.1:7879/healthz   # {"status":"ok"}
curl 127.0.0.1:7879/metrics   # Prometheus text: op counters + per-queue gauges
curl 127.0.0.1:7879/queues    # JSON queue counts
```

Off by default; bind to localhost. See
[docs/metrics.md](docs/metrics.md) for the counter table, a scrape
example, and the honest limitations (no auth, counters only).

The same port also exposes a REST control plane for tasks — enqueue,
list, claim, ack, fail, extend-claim, and fetch results over plain
HTTP + JSON (the same semantics as the TCP wire protocol):

```sh
curl -X POST 127.0.0.1:7879/queues/emails/tasks \
  -d '{"id":"welcome-1","payload":{"to":"a@b.c"},"priority":"High"}'  # 201
curl 127.0.0.1:7879/queues/emails/tasks                                # list
curl -X POST 127.0.0.1:7879/queues/emails/claim -d '{}'               # claim one
curl -X POST 127.0.0.1:7879/queues/emails/tasks/welcome-1/ack \
  -d '{"result":{"sent":true}}'
```

See [docs/rest-api.md](docs/rest-api.md) for the endpoint table,
status codes, and the worked example — including queue management
(pause/resume, rate limits, max depth, reprioritize, dead letters).

## Dead-letter management

Tasks that exhaust `max_attempts` land in the dead-letter list. List
them, requeue one with a fresh retry budget, discard one, or purge
the list (or the whole queue):

```sh
rq-server --data-dir ./data &  # durable server on 127.0.0.1:7878
rq --data-dir ./data dead            # list dead-lettered tasks
rq --data-dir ./data requeue flaky-1 # try it again, attempts reset
rq --data-dir ./data purge-dead      # empty the dead-letter list
```

The same ops exist on the wire (`list_dead`, `requeue_dead`,
`discard_dead`, `purge_dead`, `purge_queue`) and on the typed
`Client`. Every admin op is journaled in durable mode, so it survives
restarts. See [docs/dead-letter.md](docs/dead-letter.md) for the
semantics and honest limitations (purges are irreversible, no failure
reason is stored).

## Task TTL + batch operations

Tasks can expire: enqueue with a TTL and the task is dropped once the
deadline passes — never claimable after that, swept automatically
once a second, or on demand with `rq expire`. Batches cut round-trips:
`enqueue_many` lands a whole batch atomically, `claim_many` takes up
to N tasks in priority order.

```sh
rq --data-dir ./data expire  # drop tasks whose TTL has passed
```

The same ops exist on the wire (`enqueue_many`, `claim_many`,
`expire`, `ttl_secs` on `enqueue`) and on the typed `Client`
(`enqueue_ttl`, `enqueue_many`, `claim_many`, `expire`). Sweeps are
journaled in durable mode via an `Expired` record. See
[docs/task-ttl.md](docs/task-ttl.md) for the semantics and honest
limitations (sweeps run only for loaded queues; batch atomicity is
about validation, not crash-atomicity across journal records).

## Task dependencies

A task can declare other tasks in the same queue that must finish
before it is claimable — a small DAG for pipelines like
`extract -> transform -> load`. No new wire op is needed: the
dependency list rides on the task (`depends_on`), and `enqueue_many`
can land a whole chain in one atomic call. Status reports
dep-blocked tasks as `waiting`.

```sh
cargo run --bin rq -- chain  # demo: extract -> transform -> load
```

See [docs/task-dependencies.md](docs/task-dependencies.md) for the
semantics and honest limitations (no conditional branching, no
dependency timeout — combine with a TTL if a step must not wait
forever).

## Idempotency keys

A producer that retries after a dropped response must not double-enqueue
the same logical work. Attach a key with
`Task::with_idempotency_key("order-42")`: a second enqueue with the same
key in the same queue returns the original task's id and stores nothing
new (`duplicate: true` in the `enqueued` response, `Client::enqueue_idempotent`
returns `(id, was_duplicate)`). The key is held while the task is live
or dead-lettered, and released on ack, expiry, discard, or purge.

```sh
cargo run --bin rq -- idem order-42  # demo: retry returns the original id
```

See [docs/idempotency.md](docs/idempotency.md) for the semantics and
honest limitations (linear-scan lookup, keys not retained after the task
is gone, `enqueue_many` does not deduplicate).

## Claim heartbeat

A claim is a lease: a handler slower than the visibility timeout
loses its task to another worker mid-work. Renew the lease instead —
the wire `extend_claim` op sets a new deadline (`now + extra_secs`,
never stacked), and the worker heartbeat does it automatically:
`WorkerConfig.heartbeat_secs`, or `rq-worker --heartbeat-secs N`
with N well under the visibility timeout.

```sh
cargo run --bin rq -- heartbeat      # demo: a 12s job keeps its 5s lease alive
rq-worker --queue jobs --heartbeat-secs 10 --visibility-timeout 30 --dry-run
```

See [docs/claim-heartbeat.md](docs/claim-heartbeat.md) for the rules
and honest limitations (extensions cannot resurrect a lapsed claim;
the ack tracks tasks, not workers).

## Long-poll claims

An idle worker polling an empty queue burns a request every
`poll_interval` for nothing. Long-poll instead: the claim waits
server-side for a task to arrive.

```sh
cargo run --bin rq -- longpoll    # demo: a task enqueued 1.5s later is claimed after ~1.6s
rq-worker --queue jobs --dry-run --long-poll-secs 10
```

`wait_secs` (max 20) rides on the wire `claim` / `claim_many` ops;
the server re-checks every 100 ms with the store lock released, so
enqueues proceed while a worker waits. `claim_many` waits for the
first task and answers with whatever is ready then. Served and timed
out waits count as `rust_queue_long_poll_served_total` /
`rust_queue_long_poll_timeouts_total`. See
[docs/long-polling.md](docs/long-polling.md) for the rules and honest
limitations (100 ms poll granularity, one waiter per connection,
no fairness between waiters).

## Benchmarks

```sh
cargo run --release --bin rq-bench                 # full run
cargo run --release --bin rq-bench -- --quick      # small N, CI-sized
cargo run --release --bin rq-bench -- --markdown docs/benchmarks.md
```

Measured 2026-12-03 on this VM (AMD EPYC, 4 cores, rustc 1.99.1):

| Scenario | Ops/s | p50 | p99 |
| --- | ---: | ---: | ---: |
| mem enqueue | 1,004,454 | 0.1 us | 4.5 us |
| mem claim+ack (depth 10,000) | 10,485 | 96.8 us | 270.6 us |
| durable enqueue (1 fsync/op) | 110,355 | 7.5 us | 35.9 us |
| tcp enqueue+claim+ack | 9,311 | 110.4 us | 263.4 us |

Two honest findings from the run: claim is an O(queue depth) scan,
so claim+ack throughput falls as the queue grows (~590k ops/s at
depth 200 vs ~10.5k ops/s at depth 10,000, both release builds); and
the first TCP run measured ~62 ms per round-trip until `TCP_NODELAY`
was enabled on both ends — small NDJSON lines had been hitting the
Nagle + delayed-ACK interaction. Full table and caveats in
[docs/benchmarks.md](docs/benchmarks.md).

## Design

- A task is claimed with a **visibility timeout**: if the worker does not
  `ack` before the deadline, the task returns to the queue.
- Failed tasks retry with backoff until `max_attempts`, then move to the
  dead-letter queue. The backoff is per-task: fixed, linear,
  exponential, or jittered — see
  [docs/retry-policies.md](docs/retry-policies.md).
- Within a priority, tasks are claimed FIFO by creation time.
