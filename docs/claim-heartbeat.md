# Claim heartbeat — renewing a visibility timeout

A claim is a lease: a worker that does not finish within the
visibility timeout loses its task — another worker claims it and the
work runs twice. The timeout has to cover the handler's worst case,
but a long worst case makes every crash wait that long before the
task reappears. Claim extensions break the trade-off: a worker renews
its lease while it is still working, so the timeout can stay short
for crash recovery while long jobs keep running.

```text
worker ──claim (30s lease)──▶ queue
worker ──extend_claim (+60s)──▶ queue   # every 20s, while working
worker ──ack──▶ queue
```

## How it works

- **Extend.** The wire `extend_claim` op takes `queue`, `id`, and
  `extra_secs`, and answers `claim_extended` with the new
  `claim_deadline`. The new deadline is measured from the server's
  clock at receipt — `now + extra_secs` — not stacked on the old
  deadline, so extending twice in a row does not accumulate. The
  typed client mirrors it: `Client::extend_claim(queue, id,
  extra_secs)` returns the new deadline (epoch seconds).
- **The worker heartbeat.** `WorkerConfig.heartbeat_secs` turns on a
  background thread per claimed task: every interval it extends the
  claim by `visibility_timeout_secs`, and stops before the ack/fail
  so an extension can never race a finished task. The thread opens
  its own connection (the worker's client is a single TCP stream and
  cannot be shared). The `rq-worker` CLI exposes it as
  `--heartbeat-secs N`. Pick an interval well under the visibility
  timeout — a third is a good rule. `rq-worker` warns when the
  heartbeat is at or above the timeout; the worker itself only logs
  failed extensions.
- **The CLI.** `rq extend <id>:<extra_secs>` renews a claimed task's
  lease on a local (durable) queue. `rq heartbeat` is an in-memory
  demo: a 12s job keeps its 5s lease alive with 2s renewals, then
  shows the contrast — a task never extended is reclaimable once its
  lease lapses.

## Rules — what an extension can and cannot do

- **Only a live claim can be extended.** Extending a queued, acked,
  or dead-lettered task fails with `not claimed`, and so does
  extending a claim whose deadline already passed: by then another
  worker may have claimed the task, and the old holder must not be
  able to resurrect its lease.
- **`extra_secs` must be in `1..=86_400`** (24h,
  `MAX_CLAIM_EXTENSION_SECS`). A worker that needs a lease longer
  than a day is holding a task, not processing one — split the work
  or raise `max_attempts` instead.
- **Extensions are durable.** In durable mode the new deadline is
  journaled (`ClaimExtended`) before it is applied, and folded into
  checkpoints via the task's `claim_deadline`, so a restart replays
  the same extension. A rejected extension writes no journal record.
- **Extensions are allowed while draining.** A worker finishing its
  task during a graceful shutdown still needs its lease — like
  ack/fail, `extend_claim` stays available while the server drains.
- **Extensions are counted** as `rust_queue_claims_extended_total`.

## Honest limitations

- An extension is a renewal, not a lock: it only moves the deadline.
  It does not stop another worker from claiming the task *after* the
  (extended) deadline passes, and it does not tell the worker the
  task was taken — a handler that keeps working past a lapsed lease
  and then acks will find the task gone (or, worse, ack a task
  another worker now holds — the ack still succeeds, because the
  server tracks claims by task, not by worker). The heartbeat exists
  so that does not happen in practice; set the interval with margin.
- A heartbeat thread that cannot connect logs once and exits; the
  handler still runs to completion, unprotected. A failed extension
  is logged, never fatal — the worst case is the old behaviour (the
  claim lapses and the task is reclaimed).
- The heartbeat extends by the full `visibility_timeout_secs` each
  time, even when the handler is nearly done — a task that finishes
  just after an extension keeps the queue from reclaiming it for one
  more full timeout if the worker then crashes before acking.
