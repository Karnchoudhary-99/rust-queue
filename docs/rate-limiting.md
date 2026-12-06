# Per-queue rate limiting

A capacity cap bounds how *many* tasks a queue holds; a rate limit
bounds how *fast* new tasks arrive. A queue with a rate limit
accepts at most `rate_per_sec` new tasks per second on average, with
short bursts of up to `burst` tasks allowed at once. Past that point
the producer gets a rejection instead of the task silently landing —
the same backpressure contract as the cap in
[capacity.md](capacity.md), but over time instead of over depth.

Use it when the downstream cannot keep up with a burst even though
the queue itself has room: a webhook endpoint that calls a
third-party API with its own quota, a mailer that must not trip a
provider's per-second limit, or any producer that can outrun its
workers tenfold in a spike.

## How it works

The limit is a **token bucket**: the bucket holds up to `burst`
tokens, refills continuously at `rate_per_sec` tokens per second, and
every enqueue spends one token (a batch spends one per task). A
fractional rate is fine — `0.5/s` banks half a token per second, so
a task is admitted every two seconds, never rounded down to zero.

```
tokens(t) = min(burst, tokens(t0) + (t - t0) * rate_per_sec)
```

A long-idle queue can absorb one full burst, then settles back to
the steady rate. Setting (or re-setting) a limit refills the bucket
to a full burst: a newly limited queue starts with its whole burst
available, and reconfiguring is never a penalty.

## Setting a limit

A limit is per queue, set with the `set_rate_limit` wire op
(`null` = unlimited, the default):

```json
-> {"op":"set_rate_limit","queue":"emails","rate_limit":{"rate_per_sec":10.0,"burst":5}}
<- {"op":"rate_limit_set","queue":"emails","rate_limit":{"rate_per_sec":10.0,"burst":5}}

-> {"op":"set_rate_limit","queue":"emails","rate_limit":null}
<- {"op":"rate_limit_set","queue":"emails","rate_limit":null}
```

The typed client has `Client::set_rate_limit(queue, limit)`, and the
`rq` CLI has an admin command:

```sh
rq --data-dir ./data rate-limit       # show the limit
rq --data-dir ./data rate-limit 10:5  # 10 tasks/s, bursts of up to 5
rq --data-dir ./data rate-limit none  # clear the limit (unlimited)
```

`status` reports the limit as `rate_limit` (`null` when unlimited),
and `queue_stats` carries it too, so an operator can watch a queue
approach its limit without a second call:

```json
-> {"op":"status","queue":"emails"}
<- {"op":"status","queue":"emails","queued":4,"claimed":1,"delayed":0,"waiting":0,"dead":0,"draining":false,"in_flight":0,"max_depth":null,"aging":null,"rate_limit":{"rate_per_sec":10.0,"burst":5},"paused":false}
```

Setting a limit is admin config, not new work: it stays available
while the server is draining, like the dead-letter ops — an operator
can throttle a queue mid-shutdown.

## What a rejection looks like

An enqueue past the limit is rejected with an error — the task is
not stored, and the connection stays open:

```json
-> {"op":"enqueue","queue":"emails","task":{...}}
<- {"op":"error","message":"queue emails is rate-limited (1/s)"}
```

The typed client surfaces this as `ClientError::Server` with the
same message. Every rejection is counted in the Prometheus metric
`rust_queue_rejected_total{reason="rate_limited"}` (see
[metrics.md](metrics.md)) — alert on it, don't poll status.

## Semantics worth knowing

- **Validation errors win over the cap, and the cap wins over the
  rate limit.** A duplicate id is a caller bug, not backpressure;
  a full queue is a harder stop than a slow one. So an enqueue
  into a full *and* rate-limited queue reports `is full`, and a
  duplicate id is reported even when the bucket is empty.
- **Batches are atomic against the bucket.** `enqueue_many` spends
  one token per task and is rejected whole when the bucket cannot
  admit all of it — no partial batch ever lands, so a caller can
  retry the batch as a unit. A batch larger than the burst is
  rejected even when the queue is empty: split it, or raise the
  burst.
- **Idempotent duplicates are still reported when limited.** A
  producer retry under an existing idempotency key gets the
  original task's id back (`duplicate: true`) even with an empty
  bucket — the retry must not fail just because the bucket drained
  after its first enqueue, and no new task is stored, so the limit
  is not violated. A *new* key under the same empty bucket is
  still rejected. See [idempotency.md](idempotency.md).
- **Requeueing a dead task is not rate-limited.** `requeue_dead`
  is operator recovery, not producer traffic — it moves a task
  that already exists, so it never spends a token. (It *does*
  count against the capacity cap — see [capacity.md](capacity.md)
  — because it adds a live task back to the queue.)
- **Scheduled firings are rate-limited, like producer enqueues.**
  The scheduler advances `next_run_at` before firing, so a firing
  that hits an empty bucket is logged and skipped (missed runs are
  never backfilled — see [scheduled-jobs.md](scheduled-jobs.md)).
  It is counted in `rust_queue_errors_total`, not
  `rust_queue_rejected_total`, which counts direct producer
  enqueues only. Fired tasks are stamped with the firing time, so
  the bucket's clock follows wall time.
- **Clearing a limit reopens the queue immediately.**
  `set_rate_limit` with `null` (or `rq rate-limit none`) removes
  the limit, and the next enqueue is admitted at once.
- **Invalid configs are rejected, never silently treated as
  unlimited.** A rate of 0, a non-finite rate, or a burst of 0 is
  an error — a zero rate would reject every enqueue forever, so
  use `null` to turn limiting off. Configs decoded from the wire
  are validated too, not just ones built through `RateLimit::new`.

## Durability

In durable mode the *config* is part of the queue's durable state,
but the *bucket* is not:

- `set_rate_limit` journals a `RateLimitSet` record *before*
  applying the change, so a restart replays the limit exactly.
- A checkpoint folds the limit into `snapshot.json`, so reopening
  from a snapshot alone restores it. Snapshots written before rate
  limiting existed have no `rate_limit` field and load as
  unlimited.
- A **rejected** enqueue writes no journal record: a restart can
  never resurrect a task the server refused.
- **A restart refills the burst.** The token count and refill time
  live in memory only — a restart starts the bucket full, the same
  class of reset as the lifetime stats counters (see
  [queue-stats.md](queue-stats.md)). The limit itself survives;
  the burst allowance does not carry over. If a restart must not
  admit a burst, set the limit again after the restart — or keep
  the burst small.

## Choosing a limit

There is no universal number. A starting point: the sustained rate
the downstream actually handles, with a burst sized to the spike
you are willing to absorb (one retry storm, one cron fan-out).
Set the rate low enough that a runaway producer is stopped early,
high enough that normal traffic never sees a rejection — then watch
`rust_queue_rejected_total{reason="rate_limited"}` and tune. A
limit is cheap to change (one wire op, no restart), so treat the
first values as a guess and correct them from the metric. Pair it
with a capacity cap when you need both bounds: the cap stops the
queue growing, the limit stops it filling too fast.
