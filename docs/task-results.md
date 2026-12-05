# Task results

A task usually ends with an ack and nothing more — the producer knows
it finished, but not what it produced. Task results close that gap:
a worker hands back a return value when it acks, and the producer (or
an operator) fetches it later with `get_result`.

```text
producer ──enqueue──▶ queue ──claim──▶ worker ──ack {"rows": 42}──▶ queue
producer ──get_result──▶ queue ──▶ {"id": "t1", "result": {"rows": 42},
                                    "finished_at": 1733333333, "attempts": 1}
```

## How it works

- **Ack with a result.** The wire `ack` op takes an optional
  `result` field (any JSON value). When it is present, the ack stores
  it and answers `acked` with `result_stored: true`; an ack without a
  result stores nothing (`result_stored: false`). The typed client
  mirrors this: `Client::ack_with_result(queue, id, Some(value))`
  returns whether the result was stored, and `Client::ack` is the
  plain ack, unchanged.
- **Workers.** `Worker::run_with_result` takes a handler returning
  `Ok(Some(value))` to store a result, `Ok(None)` to ack without one,
  or `Err` to fail the task as before. `Worker::run` is unchanged — it
  is `run_with_result` with the handler's `Ok(())` mapped to `None`.
  The `rq-worker` CLI still uses `run` (it has no way to express a
  result from a subprocess exit code); library users get results.
- **Fetch.** The wire `get_result` op answers `task_result` with the
  stored `TaskResult` (`id`, `queue`, `result`, `finished_at`,
  `attempts`) or `result: null`. It is read-only like `status`: an
  unknown queue answers `null` and is not created.
- **The stored result** records `finished_at` (the epoch second of
  the ack) and `attempts` (the task's final attempt count, including
  the successful one), so a producer can tell how many tries a result
  cost.

## Limits — a rendezvous, not a database

- **At most 100 results per queue** (`MAX_STORED_RESULTS`). The 101st
  stored result evicts the oldest one, so a queue that acks thousands
  of tasks a minute keeps a flat memory footprint. Fetch results soon
  after the task finishes.
- **`get_result` cannot tell the three `null` cases apart:** the task
  was never acked with a result, was acked without one, or its result
  was already evicted. That is deliberate — a result is a rendezvous,
  not a record of what happened.
- **A queue purge drops its results too.** Ids are reusable after
  an ack, so enqueueing a task under an id that already has a stored
  result drops the old result first — a producer polling
  `get_result` while the new task is still running sees `null`,
  never the previous run's result. (The same drop happens on journal
  replay, so a restart cannot resurrect a stale result either.)

## Durability

In durable mode the result is journaled with the ack (`Acked`
record) before it is applied in memory, so a crash can never lose a
stored result, and a restart replays the same result with the same
`finished_at` and `attempts`. Checkpoints fold stored results into
the snapshot. Journal lines written before results existed carry no
`result` field on their ack record — they still decode (`None`) and
replay as plain acks. Results are counted as
`rust_queue_results_stored_total` (see [metrics.md](metrics.md)).

## CLI

```sh
rq --data-dir ./data result <id>   # show a finished task's stored result
```

Prints the result as pretty JSON with its finish time and attempt
count, or `no result stored for <id>` when there is none. Note this
reads the durable queue directly, not over the wire — for a running
server use `get_result`.

## Example

```sh
$ printf '%s\n' \
  '{"op":"enqueue","queue":"reports","task":{"id":"r1","queue":"reports","payload":{"month":"2026-11"},"priority":"Normal","state":"Queued","not_before":0,"attempts":0,"max_attempts":3,"claim_deadline":0,"created_at":0}}' \
  '{"op":"claim","queue":"reports"}' \
  '{"op":"ack","queue":"reports","id":"r1","result":{"rows": 42}}' \
  '{"op":"get_result","queue":"reports","id":"r1"}' \
  | nc 127.0.0.1 7878
{"op":"enqueued","queue":"reports","id":"r1","duplicate":false}
{"op":"claimed","queue":"reports","task":{"task":{"id":"r1",...},"claim_deadline":...}}
{"op":"acked","queue":"reports","id":"r1","result_stored":true}
{"op":"task_result","queue":"reports","id":"r1","result":{"id":"r1","queue":"reports","result":{"rows":42},"finished_at":1733333333,"attempts":1}}
```
