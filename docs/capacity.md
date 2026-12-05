# Queue capacity limits & backpressure

A queue that grows without bound eventually eats all memory (or all
disk, in durable mode). A capacity cap bounds a queue at a fixed number
of **live tasks**; past that point the producer gets a rejection
instead of the task silently landing. That is backpressure: the
producer — not the queue — decides what to do next (retry later, shed
load, page an operator).

## What counts

The cap counts **live tasks**: queued, claimed, and delayed (a task
with `not_before` in the future, or one waiting on dependencies).
Dead-lettered tasks do **not** count — they already failed and are
managed separately, so a queue full of dead letters can still take new
work.

```
live = queued + claimed + delayed + waiting
```

## Setting a cap

A cap is per queue, set with the `set_max_depth` wire op
(`None` = unlimited, the default):

```json
-> {"op":"set_max_depth","queue":"emails","max_depth":1000}
<- {"op":"max_depth_set","queue":"emails","max_depth":1000}

-> {"op":"set_max_depth","queue":"emails","max_depth":null}
<- {"op":"max_depth_set","queue":"emails","max_depth":null}
```

The typed client has `Client::set_max_depth(queue, limit)`, and the
`rq` CLI has an admin command:

```sh
rq --data-dir ./data capacity       # show the cap (and live count)
rq --data-dir ./data capacity 1000  # cap the queue at 1000 live tasks
rq --data-dir ./data capacity none  # clear the cap (unlimited)
```

`status` reports the cap as `max_depth` (`null` when unlimited), so
an operator can watch a queue approach its limit:

```json
-> {"op":"status","queue":"emails"}
<- {"op":"status","queue":"emails","queued":982,"claimed":12,"delayed":3,"waiting":0,"dead":4,"draining":false,"in_flight":0,"max_depth":1000}
```

Setting a cap is admin config, not new work: it stays available while
the server is draining, like the dead-letter ops.

## What a rejection looks like

An enqueue past the cap is rejected with an error — the task is not
stored, and the connection stays open:

```json
-> {"op":"enqueue","queue":"emails","task":{...}}
<- {"op":"error","message":"queue emails is full (limit 1000 live tasks)"}
```

The typed client surfaces this as `ClientError::Server` with the same
message. Every rejection is counted in the Prometheus metric
`rust_queue_rejected_total{reason="full"}` (see
[metrics.md](metrics.md)) — alert on it, don't poll status.

## Semantics worth knowing

- **Batches are atomic against the cap.** `enqueue_many` is rejected
  whole when the batch would overflow the queue — no partial batch
  ever lands, so a caller can retry the batch as a unit.
- **Lowering a cap never drops tasks.** A queue already over a new,
  lower cap keeps working: claims, acks, and failures are unaffected,
  and only new enqueues are rejected until the live count drains back
  under the cap. A cap of 0 rejects every new enqueue.
- **Clearing a cap reopens the queue immediately.** `set_max_depth`
  with `null` (or `rq capacity none`) removes the limit.
- **Idempotent duplicates are still reported when full.** A producer
  retry under an existing idempotency key gets the original task's id
  back (`duplicate: true`) even at the cap — the retry must not fail
  just because the queue filled up after the first enqueue, and no
  new task is stored, so the cap is not violated. A *new* key under
  the same cap is still rejected. See [idempotency.md](idempotency.md).
- **Requeueing a dead task counts as a new live task.** `requeue_dead`
  into a full queue is rejected — requeueing would just move the
  overload from the dead-letter list back into the live queue. Discard
  or purge first, or raise the cap.
- **Scheduled firings lost to a full queue are errors, not rejections.**
  The scheduler advances `next_run_at` before firing, so a firing
  that hits a full queue is logged and skipped (missed runs are never
  backfilled — see [scheduled-jobs.md](scheduled-jobs.md)). It is
  counted in `rust_queue_errors_total`, not `rust_queue_rejected_total`,
  which counts direct producer enqueues only.

## Durability

In durable mode the cap is part of the queue's durable state:

- `set_max_depth` journals a `MaxDepthSet` record *before* applying
  the change, so a restart replays the cap exactly.
- A checkpoint folds the cap into `snapshot.json`, so reopening from a
  snapshot alone restores it. Snapshots written before caps existed
  have no `max_depth` field and load as unlimited.
- A **rejected** enqueue writes no journal record: a restart can never
  resurrect a task the server refused.
- A cap lowered below the live count never blocks a restart: journal
  replay inserts tasks directly, bypassing the cap, so the tasks that
  were already there come back even though the queue is over its cap.

## Choosing a cap

There is no universal number. A starting point: the live-task count
at which the queue's memory (roughly the payload sizes in flight) or
the downstream workers' throughput starts to hurt, with headroom for
the burst you are willing to absorb. Set it low enough that a runaway
producer is stopped early, high enough that a normal burst is not
rejected — then watch `rust_queue_rejected_total` and tune. A cap is
cheap to change (one wire op, no restart), so treat the first value as
a guess and correct it from the metric.
