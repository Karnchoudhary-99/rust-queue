# Queue pause / resume

A paused queue hands out nothing new: workers claim nothing while
the queue is paused, but producers can still enqueue and in-flight
work can still finish (ack, fail, extend). A pause is a maintenance
window — deploy a new worker version, drain a bad consumer, hold a
queue while its downstream is down — not a shutdown: nothing is
lost, and resuming makes the queued tasks claimable again
immediately.

## What a pause does — and does not do

| Operation while paused | Result |
| --- | --- |
| `claim` / `claim_many` | `null` / empty — no task is handed out |
| `enqueue` / `enqueue_many` | Lands normally; the task waits, queued |
| `ack` / `fail` / `extend_claim` | Works — in-flight work can finish |
| `set_max_depth` / `set_aging` | Works — admin config is unaffected |
| `schedule` firings into the queue | Still enqueue (a schedule is a producer) |
| `status` | Reports the queue as usual, plus `paused: true` |

Pausing is per queue: other queues keep working. Pausing an
already-paused queue (or resuming a running one) is a harmless
no-op. A pause survives a server restart: in durable mode the
change is journaled (`PausedSet`) and folded into checkpoints, so
a restart never silently resumes a queue.

## Setting it

Pause or resume with the `set_paused` wire op:

```json
-> {"op":"set_paused","queue":"emails","paused":true}
<- {"op":"paused_set","queue":"emails","paused":true}

-> {"op":"status","queue":"emails"}
<- {"op":"status","queue":"emails","queued":3,"claimed":0,"delayed":0,"waiting":0,"dead":0,"draining":false,"in_flight":0,"max_depth":null,"aging":null,"paused":true}

-> {"op":"set_paused","queue":"emails","paused":false}
<- {"op":"paused_set","queue":"emails","paused":false}
```

The typed client has `Client::set_paused(queue, paused)` (returns
the stored state) and `QueueStatus.paused`; the `rq` CLI has admin
commands:

```sh
rq --data-dir ./data pause   # pause the queue
rq --data-dir ./data resume  # resume it (prints queued count)
rq --data-dir ./data status  # shows "(paused)" when paused
```

A pause change is admin config, not new work: it stays available
while the server is draining, like `set_max_depth` — an operator
can pause a queue mid-shutdown. Every pause or resume is counted
as `rust_queue_pause_changes_total` (see [metrics.md](metrics.md)),
and `GET /queues` on the admin endpoint reports `paused` per
queue.

## Honest limitations

- A pause does not stop work already claimed: a worker holding a
  task keeps it until its lease lapses or it acks/fails. To stop a
  queue *and* its in-flight work, pause it and wait out the
  visibility timeout (or shut the server down — see
  [graceful-shutdown.md](graceful-shutdown.md)).
- A pause does not stop scheduled firings into the queue: a
  schedule is a producer, and producers still land. Cancel the
  schedule (`cancel_schedule`) if the queue must stay empty.
- There is no per-queue "paused until" timer: a pause lasts until
  someone resumes it. If the operator who paused a queue goes away,
  the queue stays paused — that is the point, but it means a
  forgotten pause looks like a stuck queue. `status` and `/queues`
  both show it.
