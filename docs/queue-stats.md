# Queue statistics & insights

`status` tells you how deep a queue is right now; stats answer the
follow-up questions — how fast is it moving, how long do tasks wait
before a worker picks them up, and how long does the work itself
take. One read-only op, `queue_stats`, returns a `QueueStats`
snapshot: live depth, lifetime totals, and two timing distributions.

## What a snapshot holds

- **Live depth** — `queued` (ready to claim), `claimed`, `delayed`
  (queued with `not_before` still in the future), `waiting` (queued
  but blocked on unfinished dependencies), `dead`, and
  `results_stored`. The depth split matches `status` exactly, so
  the two never disagree.
- **Lifetime totals** — `total_enqueued`, `total_claimed`,
  `total_acked`, `total_failed`, `total_dead_lettered`,
  `total_expired`, `total_cancelled`. These count what happened since this process
  loaded the queue. A dead-letter requeue counts as another
  enqueue (the task re-entered the live queue); an idempotent
  duplicate does not (nothing was stored).
- **Wait** — `wait` is the distribution of created-to-first-claim
  times, in whole seconds: `count`, `total_secs`, `min_secs`,
  `max_secs`, with the mean derived. Only the *first* claim of a
  task is sampled: a re-claim after an expired lease or a retry
  would double-count one piece of work.
- **Processing** — `processing` is the distribution of
  claim-start-to-ack times, in whole seconds, same shape. Only
  claims that end in an ack contribute: a failed task was not
  processed, it was abandoned, so its time says nothing about
  processing speed. Batch acks record samples too.
- **Oldest ages** — `oldest_queued_age_secs` (from `created_at`, so
  a delayed task counts from when it was enqueued) and
  `oldest_claimed_age_secs` (from the claim's start, so it is how
  long a worker has held the task). Both are `null` when nothing
  is in that state.
- **Config** — `paused` and `max_depth`, plus `rate_limit`, so one
  call also answers "is this queue paused, capped, or throttled".

No percentiles: the queue keeps no per-task history, so a percentile
would need a reservoir the queue does not have — min / max / mean is
the honest summary of what is actually stored.

## The op, the client, the CLI, the admin endpoint

- **Wire.** `{"op":"queue_stats","queue":"emails"}` answers
  `queue_stats` with the snapshot. Read-only: an unknown queue
  answers all-zero stats and is **not** created (a queue that
  exists on disk is loaded first, so the depth is real after a
  restart), nothing is journaled, and the op stays available while
  the server is draining — watching a draining queue is exactly
  when its stats matter most.
- **Typed client.** `Client::queue_stats(queue)` returns
  `QueueStats`. The store seam has the same method
  (`QueueStore::stats`), so library users on either backend get
  the same view.
- **CLI.** `rq stats` prints live depth, lifetime totals, wait /
  processing timing, and oldest-task ages. It works on the
  in-memory demo and on `--data-dir` durable queues.
- **Admin HTTP.** `GET /queues/<name>/stats` returns the snapshot
  as JSON for a loaded queue (404 for a never-seen queue). Unlike
  the wire op it is loaded-only: it never loads a durable queue
  from disk — `/queues` and `/metrics` behave the same way.

## What resets on a restart, and what does not

Live depth survives a restart: tasks, dead letters, and results are
journaled / snapshotted, and the depth is recomputed from them.
Lifetime totals and timing samples do **not** survive: they are
in-memory accumulators, reset to 0 on load — like the Prometheus
counters in [metrics.md](metrics.md). Two consequences worth
knowing:

- A task claimed before a restart and acked after it contributes
  no processing sample: the claim's start was recorded before the
  restart, and replay restores the claim but not its start. The
  ack still counts in `total_acked`.
- A purge does not reset the totals: they are history since load,
  and a purge is an event in that history, not a fresh start.

## Example

```text
-> {"op":"queue_stats","queue":"emails"}
<- {"op":"queue_stats","queue":"emails","stats":{"queue":"emails","queued":1,"claimed":0,"delayed":0,"waiting":0,"dead":0,"results_stored":0,"total_enqueued":2,"total_claimed":1,"total_acked":1,"total_failed":0,"total_dead_lettered":0,"total_expired":0,"total_cancelled":0,"wait":{"count":1,"total_secs":0,"min_secs":0,"max_secs":0},"processing":{"count":1,"total_secs":0,"min_secs":0,"max_secs":0},"oldest_queued_age_secs":0,"oldest_claimed_age_secs":null,"paused":false,"max_depth":null,"rate_limit":null}}
```

```sh
$ cargo run --bin rq -- stats
demo: 3 queued, 0 claimed, 0 delayed, 0 waiting, 0 dead, 0 result(s) stored
lifetime: 3 enqueued, 0 claimed, 0 acked, 0 failed, 0 dead-lettered, 0 expired
wait: 0 sample(s), mean 0.0s, min 0s, max 0s
processing: 0 sample(s), mean 0.0s, min 0s, max 0s
oldest queued task: 1000000s old
oldest claimed task: none
```

(The demo's `created_at` values are fixed at 0, so the oldest
queued age reads 1000000s against the demo clock — real servers
stamp creation time, so the age is real there.)
```
