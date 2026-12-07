# Multi-queue claim

One worker often serves several queues — urgent work that must jump
the default queue, plus a slow lane for background jobs. Without a
multi-queue claim the worker polls each queue in turn: two requests
per poll interval, and a task sitting in the second queue waits a
whole extra poll while the first queue is checked first anyway.
`claim_any` flips that around: the worker asks once with its queues
in priority order, and the server returns the first task it finds.

## How it works

```json
-> {"op":"claim_any","queues":["urgent","default"]}
<- {"op":"claimed","queue":"default","task":{...}}
```

The server tries the queues in the order given. The first queue with
a claimable task wins, and the answer is the existing `claimed`
response — its `queue` field names the queue the task actually came
from, so the worker acks (or fails, or extends) against that queue.
Priority still rules inside the winning queue: the highest-priority
ready task in that queue is claimed, exactly as a single-queue claim
would. A paused queue yields nothing and the attempt moves on to the
next queue, so a maintenance pause on urgent does not stall the
default lane.

`wait_secs` works like on `claim` (see [long-polling.md](long-polling.md)):
the server waits up to that many seconds for a task to become
claimable in *any* of the listed queues before answering empty,
re-checking every 100 ms with the store lock released between checks.
`visibility_timeout_secs` works like on `claim` too: omitted means
each queue's own configured timeout — the timeout is resolved per
queue, so a task claimed from a 300 s queue gets a 300 s lease even
when the next queue in the list uses 30 s.

## Rules

- The queue order is the priority order: list the urgent queue
  first. The server does not compare priorities *across* queues — a
  Critical task waiting in `default` does not beat a Low task in
  `urgent`. If cross-queue priority matters, put the work in one
  queue and use priorities there.
- An empty list is an error (`claim_any needs at least one queue`),
  and every name is validated before any claim is attempted: a bad
  name after a good one fails without claiming from the earlier
  queue. A task that was in the first queue is still there after
  the error.
- An empty answer names the first queue in the list — the `queue`
  field has no better value then, and the typed client ignores it
  on `None` anyway.
- Like other claims, `claim_any` is rejected while the server drains,
  and a claim that arrives while draining answers at once instead
  of waiting out its budget.
- `wait_secs` is capped at 20 (`MAX_WAIT_SECS`), like on `claim`.
- A claim from a queue the server has never seen creates that
  (empty) queue, like a single-queue claim does.

## Using it

The typed client has `Client::claim_any(queues, visibility)` and
`Client::claim_any_wait(queues, visibility, wait_secs)`, returning
`Option<(String, ClaimedTask)>` — the winning queue with the claim,
since ack/fail need that queue name. `claim_any_wait` raises the
read timeout for the one call to `wait_secs + 15` s, like
`claim_wait`.

```rust
let mut client = Client::connect("127.0.0.1:7878")?;
if let Some((queue, claimed)) = client.claim_any(&["urgent", "default"], 30)? {
    println!("claimed {} from {queue}", claimed.task.id);
    client.ack(&queue, &claimed.task.id)?;
}
```

Try it with the demo — a real server on an ephemeral port, one
claim serving two queues in order:

```sh
cargo run --bin rq -- claim-any
# seeded: default-task in 'default', 'urgent' is empty
# claimed default-task from 'default' — the empty urgent queue was skipped
# seeded: urgent-task in 'urgent'
# claimed urgent-task from 'urgent' — order wins over arrival time
# nothing to claim — both queues are empty
```

The worker loop itself still binds one queue per worker (`Worker`
claims from its own queue); a multi-queue worker is one `claim_any`
call per loop iteration plus an ack against the returned queue, which
the typed client already supports — wiring that into `Worker` is
future work, not a wire change.

## Metrics

A served `claim_any` counts in `rust_queue_claimed_total` exactly
like a plain claim, and an aged claim counts in
`rust_queue_aged_claims_total`. A waited claim that is served counts
in `rust_queue_long_poll_served_total`; one that waits the whole
budget counts in `rust_queue_long_poll_timeouts_total`. There is no
separate per-queue claim counter — the metrics count claims, not
which queue served them. Both render on the admin `/metrics`
endpoint (see [metrics.md](metrics.md)).

## Durability

Nothing new is journaled: a multi-queue claim is a claim with a
queue list attached, not a state change. In durable mode the claim
itself is journaled exactly as an immediate claim is, and survives
restarts the same way.

## Honest limitations

- Order, not fairness: a busy first queue starves every later queue
  for as long as it has work. That is the point of listing it first
  — but if the later queue must get *some* share even under load,
  claim from it directly sometimes, or use one queue with
  priorities (and priority aging, see
  [priority-aging.md](priority-aging.md)).
- One task per call: `claim_any` returns a single task. For a batch
  across queues, call `claim_any` repeatedly or `claim_many` per
  queue.
- No fairness between waiters: two workers long-polling the same
  queue list race on the next task exactly like two polling workers
  do — whoever's 100 ms check lands first claims it.
