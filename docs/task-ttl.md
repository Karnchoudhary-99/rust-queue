# Task TTL and batch operations

Tasks can carry a time-to-live: after the deadline passes the task is
stale work and is dropped instead of being claimed. Batches let a
producer enqueue many tasks in one request and a worker claim several
at once, cutting round-trips when a queue is hot.

## TTL

Set a TTL when enqueuing, in seconds from now:

```text
{"op":"enqueue","queue":"emails","task":{...},"ttl_secs":3600}
```

or on the task itself (`Task::with_ttl(now, secs)` /
`Task::with_expires_at(epoch)` in the library). A `ttl_secs` of 0
means "never expires" (the default), and an `expires_at` of 0 on the
task means the same. When both are given, the request's `ttl_secs`
wins, like `delay_secs` does for `not_before`.

Semantics, in order of strength:

- **An expired task is never claimable.** `Task::is_ready` refuses
  it, so even before any sweep runs, `claim` skips it for the next
  fresh task.
- **The server sweeps once a second.** The scheduler ticker
  (`Server::start_scheduler`) calls `Server::sweep_expired`, which
  drops expired tasks from every loaded queue. No request needed.
- **`expire` forces a sweep on demand:** `{"op":"expire","queue":"emails"}`
  answers `{"op":"expired","queue":"emails","ids":[...]}`. Mainly for
  tests and for operators who want the drop to happen now.
- **Expiry drops claimed tasks too.** A claimed task that outlives
  its deadline is stale work — the worker's `ack` would find it
  gone. Dead-lettered tasks are untouched: they already failed and
  are managed separately (see [dead-letter.md](dead-letter.md)).

Durable mode journals the sweep as one `Expired { ids }` record, so a
restart replays the same removal. An empty sweep writes nothing.
A stale id in an `Expired` record (acked between sweep and replay)
is skipped, never an error. Old journals and snapshots written
before `expires_at` existed still load: the field defaults to 0.

Use TTLs for work that loses value with age — verification codes,
price quotes, one-shot notifications — not as a retry mechanism.
Retries already have backoff + `max_attempts`; a TTL is a hard
deadline on the task itself.

## Batch operations

```text
{"op":"enqueue_many","queue":"emails","tasks":[{...},{...}],"delay_secs":0,"ttl_secs":0}
{"op":"claim_many","queue":"emails","visibility_timeout_secs":30,"count":10}
```

- `enqueue_many` is **atomic**: either every task lands or none
  does. A duplicate id anywhere in the batch — or an id already in
  the queue — rejects the whole batch, so the caller can retry it
  as a unit instead of guessing which prefix got in. `delay_secs`
  and `ttl_secs` apply to every task in the batch. Answers
  `{"op":"enqueued_many","queue":"emails","ids":[...]}` in batch
  order. In durable mode each task is journaled before it is
  visible, one `Enqueued` record per task.
- `claim_many` claims up to `count` ready tasks, highest priority
  first (the same order as repeated `claim` calls), and answers
  `{"op":"claimed_many","queue":"emails","tasks":[...]}`. The list
  is shorter than `count` when fewer tasks are ready; a `count` of
  0 claims nothing. Each claim is journaled separately in durable
  mode, so a journal failure part-way through leaves the earlier
  claims applied and returns the error — a partial batch, not a
  silent loss.

Typed client helpers: `Client::enqueue_many`,
`Client::enqueue_many_delayed`, `Client::enqueue_ttl`,
`Client::claim_many`, `Client::expire`. The `rq` CLI has an
`expire` subcommand (`rq --data-dir ./data expire`).

## Honest limitations

- Expiry is checked once a second by the ticker, and only for
  queues already loaded in memory. A queue that has never been
  touched since a restart holds its expired tasks until it is
  loaded and swept — but those tasks are still unclaimable, because
  `is_ready` refuses them.
- Batch enqueue validates the whole batch before journaling
  anything, but a crash mid-batch (between journal records) can
  leave a prefix of the batch durable. That is the same per-record
  durability as single enqueues; the atomicity guarantee is about
  validation, not crash-atomicity across records.
