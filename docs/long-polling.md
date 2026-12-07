# Long-poll claims

A worker that polls an empty queue burns a request every `poll_interval`
for nothing. A long-poll claim flips that around: the worker asks once,
and the server waits — up to `wait_secs` seconds — for a task to become
claimable before answering. One request per wait instead of two per
second, and a task that arrives mid-wait is handed out within ~100 ms
instead of at the next poll.

## How it works

`claim` and `claim_many` take an optional `wait_secs` (default 0, which
keeps the old behaviour: answer at once), and so does `claim_any` —
which waits for a task in *any* of its queues (see
[multi-queue-claim.md](multi-queue-claim.md)):

```json
-> {"op":"claim","queue":"emails","wait_secs":10}
<- {"op":"claimed","queue":"emails","task":{...}}

-> {"op":"claim_many","queue":"emails","count":3,"wait_secs":10}
<- {"op":"claimed_many","queue":"emails","tasks":[...]}
```

The server tries once, and while nothing is claimable and the budget
remains, it releases the store lock, sleeps 100 ms, and tries again.
The lock is never held while waiting, so enqueues — including the one
that will satisfy the claim — and every other request proceed while a
worker waits. A claim that arrives while the server starts draining
answers at once instead of waiting out its budget, so a shutdown is
never held up by a long-poll.

`claim_many` waits for the *first* task and answers with whatever is
ready then — it does not wait until `count` tasks are available. A
task that becomes claimable mid-wait counts even if it arrives by
another path: a delayed task whose `not_before` passes, a dependency
that finishes, a scheduled firing, or a requeued dead task.

## Rules

- `wait_secs` is capped at 20 (`MAX_WAIT_SECS`): anything larger is
  an error (`wait_secs must be 0..=20`). Twenty seconds keeps a
  long-poll well inside the typed client's 30 s default read timeout.
- A real error answers at once instead of waiting: a bad queue name,
  or a journal failure in durable mode, will not fix itself in 20 s.
- Visibility works exactly as for an immediate claim: the claimed
  task's deadline is `now + visibility_timeout_secs` from the moment
  it is claimed, not from when the wait started.
- A paused queue stays paused: a long-poll claim on it waits out its
  budget and answers empty, like an immediate claim does.

## Using it

The typed client has `Client::claim_wait(queue, visibility, wait_secs)`
and `Client::claim_many_wait(queue, visibility, count, wait_secs)`.
`claim` / `claim_many` delegate to them with `wait_secs = 0`. A
`claim_wait` call raises the read timeout for that one call to
`wait_secs + 15` s and restores it afterwards, so even a client
connected with a short timeout can long-poll the full 20 s.

The worker has `WorkerConfig.long_poll_secs`: when set, an empty claim
waits server-side, and the worker does *not* sleep `poll_interval`
after an empty answer — the server already waited. `None` (the
default) keeps the old poll behaviour. `rq-worker` takes it as a
flag:

```sh
rq-worker --queue emails --dry-run --long-poll-secs 10
```

Try it with the demo — a real server on an ephemeral port, a producer
that enqueues 1.5 s later, and a claim that waits for it:

```sh
cargo run --bin rq -- longpoll
# claiming with wait_secs=10 on an empty queue ...
# producer: enqueued late-task at +1.5s
# claimed late-task after 1.6s — the server waited for it instead of answering empty
```

## Metrics

- `rust_queue_long_poll_served_total` — claims that waited and were
  served a task. A claim that finds a task on the first try does not
  count: only waiting that paid off.
- `rust_queue_long_poll_timeouts_total` — claims that waited the full
  budget and got nothing. A claim cut short by a drain counts as
  neither.

Both render on the admin `/metrics` endpoint (see
[metrics.md](metrics.md)).

## Durability

Nothing new is journaled: a long-poll is a claim with a wait attached,
not a state change. In durable mode the claim itself is journaled
exactly as an immediate claim is, and survives restarts the same way.

## Honest limitations

- Polling, not push: the server re-checks every 100 ms, so a task
  that arrives mid-wait is handed out up to 100 ms late. A
  notification-based wakeup would be faster, but would need a
  condition variable shared across the store lock — a bigger change
  for 100 ms.
- One waiter per connection: a long-poll holds its connection thread
  for the whole wait. A worker with ten threads long-polling holds
  ten server threads; the server is thread-per-connection, so that
  is the same cost as ten polling workers, just quieter.
- No fairness between waiters: two workers long-polling the same
  queue race on the next task exactly like two polling workers do —
  whoever's 100 ms check lands first claims it.
- `claim_many` answers with what is ready when the first task
  appears: it never waits to fill the batch. If a full batch matters,
  claim one task at a time or poll again.
