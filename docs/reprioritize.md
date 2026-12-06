# Task reprioritization

A queued task's priority is not final: an operator can move it up or
down while it waits, and the next claim follows the new priority.
Promote a task that suddenly matters (an urgent order, a retry of a
payment), demote one that can wait — without re-enqueueing it and
losing its place, its attempts, or its idempotency key.

## What a reprioritize does

| Task state | Result |
| --- | --- |
| Queued (ready, delayed, or dependency-blocked) | Priority changes; the next claim follows the new priority |
| Claimed | Error (`task … is not queued`) — its order is already decided and its worker holds the lease |
| Dead-lettered | Error (`task … not found`) — the task is not live; requeue it first, then reprioritize |
| Acked / expired / discarded | Error (`task … not found`) — the task is gone |

The change takes effect on the very next claim: claims order by
*effective* priority (base priority plus any aging boosts), so a task
bumped to Critical jumps ahead of everything still waiting, and one
dropped to Low waits behind the rest. Within one priority, FIFO by
creation time still applies — a reprioritize changes the priority,
never the enqueue time.

## Setting it

Change a task's priority with the `set_priority` wire op:

```json
-> {"op":"set_priority","queue":"emails","id":"t2","priority":"Critical"}
<- {"op":"priority_set","queue":"emails","id":"t2","priority":"Critical","old_priority":"Normal"}

-> {"op":"claim","queue":"emails","visibility_timeout_secs":30}
<- {"op":"claimed","queue":"emails","task":{"task":{"id":"t2", ...}, ...}}
```

The typed client has `Client::set_priority(queue, id, priority)`
(returns `(old_priority, new_priority)`) and the `rq` CLI has an
admin command:

```sh
rq --data-dir ./data priority t2:critical   # t2: Normal -> Critical
rq --data-dir ./data priority t2:low        # demote it again
rq reprioritize                             # in-memory demo: a Normal
                                            # task jumps the queue
```

A reprioritize is a change to one task, not new work: it stays
available while the server is draining, like `set_paused` — an
operator can promote a task mid-shutdown. Every granted change is
counted as `rust_queue_priority_changes_total` (see
[metrics.md](metrics.md)).

## Durability

In durable mode the change is journaled (`PriorityChanged`) and
survives restarts and checkpoints — the priority rides on the task
itself, so a checkpoint snapshot already captures it, and a rejected
change (claimed or unknown task) journals nothing. A reprioritize
followed by a restart keeps the new claim order: the task's
`created_at` is untouched, so priority aging (if on) keeps accruing
boosts from the original enqueue time — the wait is never reset by
moving a task.

## Honest limitations

- A reprioritize cannot move a claimed task: the worker holding the
  lease keeps working on it, and the task returns to the queue at its
  (possibly new) priority only if the claim lapses or the task fails.
  Wait for the lease to lapse, or fail the task first.
- There is no batch reprioritize: move tasks one at a time. (A batch
  would need per-id outcomes like `ack_many` — see
  [batch-ops.md](batch-ops.md) — and was not worth the extra op.)
- Priority is a claim-order hint, not a reservation: a Critical task
  still waits behind a paused queue, behind its own `not_before`,
  and behind unfinished dependencies. Combine with a TTL if a task
  must not wait forever (see [task-ttl.md](task-ttl.md)).
- The old priority is returned, not stored anywhere else: there is
  no "priority history" — `get_task` shows only the current one.
