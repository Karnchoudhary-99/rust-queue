# Idempotency keys

A producer that retries after a dropped response must not double-enqueue
the same logical work (a payment charged twice, an email sent twice).
An **idempotency key** is a client-supplied string attached to a task
(`Task::with_idempotency_key`, field `idempotency_key`); enqueueing a
second task with the same key in the same queue returns the original
task's id and stores nothing new.

## Semantics

- **Scope is one queue.** The same key in another queue is a different
  operation; keys never collide across queues.
- **The key is held while the task is around** — queued, claimed,
  delayed, waiting on dependencies, or dead-lettered. A retry during
  any of those states gets `Duplicate(original_id)` back.
- **The key is released when the task leaves for good:** acknowledged,
  expired by the TTL sweep, discarded from the dead-letter list, or
  purged. After that the same key enqueues fresh work again.
- **The payload is not compared.** The same key always returns the
  original task, whatever the retry carries — so a key must identify
  one logical operation (e.g. `order-42`), never a whole class of work.
  Reusing one key for different operations silently drops the later
  ones.
- **No key means no deduplication.** A task without a key (or with an
  empty key, which the builder normalises to `None`) behaves exactly
  as before.
- **Duplicate ids are still rejected.** The same task id under a
  *different* key is an id collision, not a producer retry, and is an
  error — idempotency never masks it.

## Wire

No new op: the key rides on the task, and the `enqueued` response
gains a `duplicate` flag.

```text
-> {"op":"enqueue","queue":"emails","task":{"id":"t1","queue":"emails","payload":{"to":"a@b.c"},"priority":"Normal","state":"Queued","not_before":0,"attempts":0,"max_attempts":3,"claim_deadline":0,"idempotency_key":"order-42","created_at":0}}
<- {"op":"enqueued","queue":"emails","id":"t1","duplicate":false}
-> {"op":"enqueue","queue":"emails","task":{"id":"t2","queue":"emails","payload":{"to":"a@b.c"},"priority":"Normal","state":"Queued","not_before":0,"attempts":0,"max_attempts":3,"claim_deadline":0,"idempotency_key":"order-42","created_at":0}}
<- {"op":"enqueued","queue":"emails","id":"t1","duplicate":true}
```

Responses from servers that predate idempotency carry no `duplicate`
field; clients decode that as `false`.

The typed client exposes it as `Client::enqueue_idempotent`, which
returns `(id, was_duplicate)`.

## Durability

A duplicate writes **nothing** to the journal: the original `Enqueued`
record is already durable, and replaying it reproduces the same key
lookup — a restart can never turn a duplicate into a second task. The
key rides on the task itself, so it also survives snapshots and
checkpoints. In-memory mode behaves identically, minus the journal.

Duplicates are counted: `rust_queue_duplicates_total` in the admin
`/metrics` endpoint.

## Demo

```sh
cargo run --bin rq -- idem order-42
# enqueued charge-1 (key order-42)
# duplicate of charge-1 (nothing stored, 1 queued)
# acked charge-1; key released
# enqueued charge-3 (key order-42 reused after ack)
```

## Honest limitations

- **Lookup is a linear scan** over live + dead-lettered tasks, like
  `claim` — fine at ordinary queue depths, and the cost grows with
  depth. There is no separate key index, deliberately: an index that
  could drift from the tasks would be worse than a slow scan that
  cannot disagree with them.
- **Keys are not retained after the task is gone.** Once a task is
  acked or purged, a late retry with the same key creates a new task.
  If a producer can retry arbitrarily late, it must keep its own
  record of completed keys — the queue only dedupes while the work
  is still in flight or awaiting an operator decision.
- **`enqueue_many` does not deduplicate.** Batch enqueue is strict:
  a duplicate id anywhere rejects the whole batch. Dedup applies to
  single enqueues only; batch producers should dedupe client-side or
  enqueue one by one.
