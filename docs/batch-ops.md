# Batch ack / fail

A worker that finishes a batch together — a bulk insert, a page of
sends — can ack or fail the whole batch in one call instead of one
round-trip per task.

## Semantics

`ack_many` / `fail_many` take a list of task ids. Each id is handled
independently:

- A good id is acked (or failed with its own retry policy — see
  [retry-policies.md](retry-policies.md)) and reported in the
  success list.
- A bad id — unknown, or not claimed — is reported in `errors` with
  the server's message and does **not** stop the rest of the batch.
  Partial success is the point of a batch: the caller retries just
  the failed ids.

A batch with every id bad is a normal response with empty successes,
not an `error` response — so the caller can tell a partial batch
from a bad request. Duplicate ids in the input ack once and error
once (the second ack finds the task already gone).

`fail_many` reports `(id, state)` per failed task: `Queued` for a
retry, `Dead` for a dead-letter. `ack_many` stores no result for any
task — use the single `ack` op with `result` when a worker produced
a return value (see [task-results.md](task-results.md)).

## Wire, client, CLI

```json
-> {"op":"ack_many","queue":"emails","ids":["t1","t2","nope"]}
<- {"op":"acked_many","queue":"emails","acked":["t1","t2"],"errors":[{"id":"nope","message":"task nope not found"}]}

-> {"op":"fail_many","queue":"emails","ids":["t3","gone"]}
<- {"op":"failed_many","queue":"emails","failed":[{"id":"t3","state":"Queued"}],"errors":[{"id":"gone","message":"task gone not found"}]}
```

The typed client has `Client::ack_many(queue, ids)` returning
`(acked, errors)` and `Client::fail_many(queue, ids)` returning
`((id, state) pairs, errors)`; the `rq` CLI has admin commands:

```sh
rq --data-dir ./data ack-many t1,t2,t3
rq --data-dir ./data fail-many t1,t2,t3
```

Both ops stay available while the server is draining, like single
ack/fail — a worker finishing a batch during a drain can still
complete it. Every entry counts in the usual counters
(`rust_queue_acked_total`, `rust_queue_failed_total`,
`rust_queue_dead_lettered_total`); see [metrics.md](metrics.md).

## Durability

In durable mode each ack/fail in the batch is journaled (the
existing `Acked` / `Failed` records) before it is applied, so a
restart replays the batch exactly. A journal failure part-way
through leaves the earlier entries applied and returns the error —
the caller sees a partial batch, not a silent loss (the same rule
as `claim_many`).

## Honest limitations

- There is no all-or-nothing batch: if atomicity matters, send
  one op per task and handle the failures yourself.
- A batch is not a transaction across queues: ids are all in the
  one `queue` named in the request.
- `ack_many` cannot store results. A worker that produces a return
  value per task must ack one by one with `result` set.
