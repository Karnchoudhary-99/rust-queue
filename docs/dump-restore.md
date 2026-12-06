# Queue dump & restore

A queue can be exported whole — every task, live and dead-lettered —
and imported back, into the same queue or a different one, on the same
server or another. That is the backup story (copy the queue before a
risky deploy), the migration story (move a queue to a new server), and
the seeding story (build a queue once, restore it wherever it is
needed). A dump is a plain JSON array of tasks: readable, diffable,
editable by hand, and importable by any client that can send JSON.

## What a dump contains

`dump` exports every task in the queue, oldest first (the same
`(created_at, id)` order as `list_tasks` with no state filter):

- live tasks: queued, claimed, and delayed — with their priority,
  attempts, `max_attempts`, retry policy, dependencies, idempotency
  key, `not_before`, and `expires_at` intact;
- dead-lettered tasks, with their attempt counts intact, so they can
  be requeued or discarded with the usual dead-letter ops after the
  restore.

Acked tasks export nothing: they have left the queue (see
`get_result` for finished tasks). A claimed task exports with its
`Claimed` state, but an import restores it as `Queued` — a claim is a
lease held by a worker that is gone, so it must not survive a restore;
its `claim_deadline` is cleared and it becomes claimable immediately.

## Dumping

Export a queue with the `dump` wire op:

```json
-> {"op":"dump","queue":"emails","limit":100,"offset":0}
<- {"op":"dumped","queue":"emails","tasks":[{...}, {...}],"total":3}
```

The answer is one page plus the `total` before pagination — page
through it with `limit`/`offset` (defaults 100/0) and concatenate the
pages to get the whole dump. Paging is not optional for big queues:
each response is one NDJSON line, and the 1 MiB line cap bounds it, so
a dump of a big queue must be fetched in pages, not one call. The
typed client has `Client::dump(queue, limit, offset)` (returns
`(page, total)`), and the `rq` CLI has an admin command:

```sh
rq --data-dir ./data dump > backup.json   # every task as a JSON array
```

`dump` is read-only: an unknown queue dumps empty and is **not**
created (a queue that exists on disk is loaded first), nothing is
journaled, and the op stays available while the server is draining —
an operator backing up a draining queue is exactly when this is
needed.

## Restoring

Restore a dump with the `import` wire op:

```json
-> {"op":"import","queue":"emails","tasks":[{...}, {...}]}
<- {"op":"imported","queue":"emails","imported":["t1"],"skipped":[{"id":"t2","message":"task t2 already exists in queue emails"}]}
```

Unlike `enqueue_many`, an import is **not** atomic: each task is
judged on its own, and the answer is the ids that landed plus the ids
skipped with a reason. A batch with every task skipped is a normal
response with an empty `imported`, not an error — partial success is
the point of an import, and a dump restored into a queue that already
holds some of its tasks imports the rest instead of failing the whole
restore.

| Skipped task | Reason |
| --- | --- |
| Duplicate id (live or dead-lettered, or twice in the batch — first occurrence wins) or a held idempotency key | `task … already exists in queue …` / `idempotency key … already held` — the queue already has that work |
| Expired (`expires_at` already passed) | `task is expired` — it could never be claimed again anyway |
| State `Done` | `done tasks cannot be imported` — finished work is not a task, and re-running it would be a surprise |
| Dependency unknown (not in the queue and not in the batch), or stranded by a skipped dependency | `task … depends on unknown task …` |
| In a dependency cycle | `dependency cycle: …` — the cycle is broken by skipping the task, and dependents stranded by the break are skipped too |
| Past the live-task cap | `queue … is full (limit … live tasks)` — the earliest tasks in the batch win; dead-lettered tasks never count toward the cap |

Imported tasks are stamped with the destination queue's name (the
`queue` field on a dumped task is ignored), so a dump restores into
any queue. A task whose `created_at` is 0 is stamped with the
server's current time on the wire, like a fresh enqueue — a dump from
a queue with no clock must not come back looking infinitely old to
priority aging. An id that has a stored result from a previous run has
that result dropped, like a fresh enqueue. Importing consumes no
rate-limit tokens: it is a bulk admin restore, not producer intake.

The typed client has `Client::import(queue, tasks)` (returns
`(imported, skipped)`), and the `rq` CLI has an admin command:

```sh
rq --data-dir ./data restore backup.json
# imported 3 task(s), skipped 0
rq --data-dir ./data restore backup.json
# imported 0 task(s), skipped 3
# skipped task-0: task task-0 already exists in queue demo
```

Import is new work, so it is rejected while the server is draining,
like `enqueue`. Restoring into a fresh queue creates it.

## Durability

In durable mode an import is journaled as one `Imported` record
holding only the tasks that actually landed — skipped tasks leave no
record at all, and an import that lands nothing journals nothing. A
restart replays the record exactly, and a checkpoint snapshot already
captures the imported tasks (they are ordinary tasks in the queue),
so imported work survives restarts and checkpoints like any other.
A dump itself needs no durability: it is just a read.

Every imported task is counted as `rust_queue_imported_total` and
every skipped one as `rust_queue_import_skipped_total` (see
[metrics.md](metrics.md)). Imported tasks count toward the queue's
lifetime `total_enqueued`, like a fresh enqueue; skipped tasks do
not.

## Honest limitations

- A dump is a point-in-time export: tasks enqueued after the dump
  started are not in it, and a task claimed between the dump and the
  restore comes back queued (its worker's lease is not part of the
  dump). For a consistent backup, pause the queue first (see
  [queue-pause.md](queue-pause.md)), dump, then resume.
- A dump does not carry the queue's config: no cap, aging, rate
  limit, or pause state, and no schedules, stored results, or
  lifetime stats. Restore those separately (`set_max_depth`,
  `set_aging`, `set_rate_limit`, `set_paused`, `schedule`) — or
  copy the data directory instead, which is the whole queue.
- A dump does not carry a task's stored result: `get_result` answers
  `null` for a restored task until it is acked with a result again.
- Very large payloads can still blow the 1 MiB line cap on a single
  page: lower the page `limit` (the CLI pages at 100) rather than
  raising the cap.
- Restoring a dump into a queue with a lower cap than the dump's
  live count skips the overflow — the earliest tasks in the dump win,
  so sort the dump first if some tasks matter more than others.
