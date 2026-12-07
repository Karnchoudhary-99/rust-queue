# Task cancellation

A queued task can be withdrawn before any worker picks it up: cancel
it and it never runs. A producer that queued work by mistake, a job
that is no longer needed (an order that was itself cancelled, a
notification for a user who unsubscribed), or an operator clearing a
stale backlog — cancelling removes the task permanently, instead of
letting a worker spend time on work nobody wants anymore.

## What a cancel does

| Task state | Result |
| --- | --- |
| Queued (ready, delayed, or dependency-blocked) | Removed permanently; the next claim skips it |
| Claimed | Error (`task … is not queued`) — its worker holds the lease and is already doing the work |
| Dead-lettered | Error (`task … not found`) — the task is not live; discard it with `discard_dead` instead |
| Acked / expired / already cancelled | Error (`task … not found`) — the task is gone |

Cancellation is final: the task never runs, no result is stored, and
the id is freed — the same id can be enqueued again afterwards.
Cancelling also frees capacity: a cancelled task no longer counts
against the queue's `max_depth` cap, so a full queue has room again
after a cancel.

## Cancelling

Cancel a task with the `cancel` wire op:

```json
-> {"op":"cancel","queue":"emails","id":"t2"}
<- {"op":"cancelled","queue":"emails","id":"t2"}

-> {"op":"claim","queue":"emails","visibility_timeout_secs":30}
<- {"op":"claimed","queue":"emails","task":{"task":{"id":"t3", ...}, ...}}
```

The typed client has `Client::cancel(queue, id)` and the `rq` CLI has
an admin command:

```sh
rq --data-dir ./data cancel t2   # withdraw t2; it never runs
rq cancel-demo                   # in-memory demo: a queued task is
                                 # cancelled and never appears in a claim
```

A cancel is a removal, not new work: it stays available while the
server is draining, like `discard_dead` — an operator can withdraw
queued work mid-shutdown. Every granted cancel is counted as
`rust_queue_cancelled_total` (see [metrics.md](metrics.md)) and in
the queue's lifetime `total_cancelled` (see
[queue-stats.md](queue-stats.md)).

## Durability

In durable mode the cancellation is journaled (`Cancelled`) and
survives restarts and checkpoints — a cancelled task is simply absent
from the next checkpoint's snapshot, and a rejected cancel (claimed
or unknown task) journals nothing. A cancel followed by a restart
keeps the task gone: the journal replays the removal before any
claim can see the task again.

## Honest limitations

- A cancel cannot stop a claimed task: the worker holding the lease
  keeps working on it. Wait for the lease to lapse (then the task is
  queued again and cancellable), or fail the task first — failing it
  with no retries left dead-letters it, where `discard_dead` removes
  it.
- There is no batch cancel: withdraw tasks one at a time. (A batch
  would need per-id outcomes like `ack_many` — see
  [batch-ops.md](batch-ops.md) — and was not worth the extra op.)
- Cancellation is not undoable and leaves no trace of the task
  itself: only the `cancelled` counter and `total_cancelled` record
  that it happened. If you need an audit trail, dump the queue first
  (see [dump-restore.md](dump-restore.md)) — a cancelled task cannot
  be restored from the dump afterwards, but at least the record of
  what was queued survives.
- Cancelling does not refund rate-limit tokens or undo a schedule:
  a scheduled job that fires again re-enqueues a fresh task (see
  [scheduled-jobs.md](scheduled-jobs.md) — cancel the schedule, not
  just its tasks, to stop it for good).
