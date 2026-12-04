# Dead-letter management

A task that fails `max_attempts` times is moved to the queue's
dead-letter list instead of being retried forever. Dead-lettered
tasks are not claimable and do not count as queued — but they are not
gone either. These admin operations inspect them and decide what
happens next.

## Operations

| Op | What it does |
| --- | --- |
| `list_dead` | List dead-lettered tasks, oldest first (full task objects). Read-only: an unknown queue lists empty and is **not** created. |
| `requeue_dead` | Move one dead task back to the queue with a **fresh retry budget** (`attempts` reset to 0, `max_attempts` kept). It is claimable immediately. |
| `discard_dead` | Drop one dead task permanently. |
| `purge_dead` | Drop every dead-lettered task; reports how many were dropped. |
| `purge_queue` | Drop **every** task in the queue (queued, claimed, delayed, and dead); reports `(live, dead)` counts. |

All five are in the wire protocol (`list_dead`, `requeue_dead`,
`discard_dead`, `purge_dead`, `purge_queue` — see
[wire-protocol.md](wire-protocol.md)), on the typed
[`Client`](worker.md) (`list_dead`, `requeue_dead`, `discard_dead`,
`purge_dead`, `purge_queue`), and on the `rq` CLI:

```sh
rq --data-dir ./data dead            # list dead-lettered tasks
rq --data-dir ./data requeue flaky-1 # fresh retry budget, claimable now
rq --data-dir ./data discard flaky-1 # drop it for good
rq --data-dir ./data purge-dead      # empty the dead-letter list
rq --data-dir ./data purge           # empty the whole queue
```

## Requeue semantics

Requeueing is for the "the bug is fixed, try it again" case. The
task keeps its id, payload, priority and `max_attempts`, but its
attempt counter restarts, so it gets a full fresh set of tries. If a
live task has since reused the same id, requeueing is refused with a
duplicate-id error and the dead copy is left untouched — the live
task always wins.

Unknown ids are errors, not silent no-ops: `requeue_dead` and
`discard_dead` on an id that is not dead-lettered return a
`task … not found` error, and the typed client surfaces it as a
server error.

## Durability

In durable mode every admin op is journaled **before** it is applied,
like every other mutation: `DeadRequeued` (the reset task copy),
`DeadDiscarded`, `DeadPurged`, `Purged`. A crash mid-admin loses at
most the op itself — reopening replays the journal and restores the
exact state, and a checkpoint snapshot includes the dead list. The
in-memory and journaled paths share the reset logic
(`Task::reset_for_requeue`), so the journaled record and the
in-memory result can never disagree.

## Honest limitations

- **Purges are irreversible.** There is no undo and no trash: once
  `purge` or `purge_dead` returns, the tasks are gone from memory and
  from the journal's future (old journal lines still exist on disk
  until the next checkpoint, but replay applies the purge record after
  them).
- **No failure reason is stored.** A dead task carries its payload,
  `attempts`, and `max_attempts`, but not the error that killed it —
  workers fail tasks with a backoff only, they do not report a reason
  string. If you need the cause, log it on the worker side.
- **`list_dead` returns whole tasks, and the client caps response
  lines at 1 MiB.** A dead list with huge payloads can exceed that
  cap, and the typed client then fails the call with
  `ResponseTooLong` instead of returning a partial list. If the list
  grows unbounded, `purge_dead` (count-only reply) is the way to
  clear it; inspect tasks before they pile up.
- **No auth.** Like every other op, dead-letter admin trusts any
  client that can connect. Do not expose the server beyond localhost.
