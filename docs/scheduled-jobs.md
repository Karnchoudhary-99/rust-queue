# Delayed + scheduled jobs

Two ways to run work later: a one-off delay on enqueue, and a
recurring schedule that fires a fresh task every N seconds.

## Delayed enqueue

Enqueue with `delay_secs` and the task is not claimable until
`now + delay_secs`. Until then it shows up as `delayed` in status
— it is not lost, just waiting.

```json
-> {"op":"enqueue","queue":"emails","task":{...},"delay_secs":3600}
<- {"op":"enqueued","queue":"emails","id":"t1"}
```

```json
-> {"op":"status","queue":"emails"}
<- {"op":"status","queue":"emails","queued":0,"claimed":0,"delayed":1,"dead":0}
```

Rules:

- `delay_secs` is a server-side delay: the server sets
  `not_before = now + delay_secs`, overriding any `not_before` the
  client put on the task. Clients never have to compute epoch
  seconds themselves.
- A delayed task keeps its priority: when its time comes it claims
  in the normal priority order, ahead of lower-priority ready tasks.
- Retry backoff uses the same mechanism — a failed task's
  `not_before` is `now + backoff_secs`, so it also shows as
  `delayed` while it waits to retry.
- Delayed tasks are durable like any other: in durable mode the
  `not_before` is journaled with the task and survives a restart.

The library client has `Client::enqueue_delayed(queue, task, delay_secs)`.

## Scheduled (recurring) jobs

A schedule is a job template the server fires on a timer:

```json
-> {"op":"schedule","queue":"reports","payload":{"job":"nightly"},"priority":"Normal","max_attempts":3,"interval_secs":3600}
<- {"op":"scheduled","id":"sched-1","queue":"reports","next_run_at":1764787200}
-> {"op":"list_schedules"}
<- {"op":"schedules","schedules":[{"id":"sched-1","queue":"reports","payload":{"job":"nightly"},"priority":"Normal","max_attempts":3,"interval_secs":3600,"next_run_at":1764787200,"runs":0}]}
-> {"op":"cancel_schedule","id":"sched-1"}
<- {"op":"schedule_cancelled","id":"sched-1"}
```

Rules:

- The first firing is one full interval after registration — a
  schedule never fires immediately on creation.
- Each firing enqueues a fresh task with id `sched-<n>-<run>`
  (e.g. `sched-1-3`), so fired tasks are traceable back to their
  schedule and never collide with each other.
- The ticker sweeps once a second. A firing that is late fires once
  and skips the missed intervals — a schedule that was down for ten
  intervals does **not** produce a burst of ten catch-up tasks on
  restart.
- `interval_secs` must be at least 1; `0` is rejected. `priority`
  and `max_attempts` default to `Normal` and `3` when omitted.
- Cancelling an unknown id is an error; cancelling removes the
  schedule immediately (already-enqueued fired tasks are unaffected).
- In durable mode schedules live in `<data-dir>/schedules.json` and
  survive a server restart with their `next_run_at` and run counts
  intact. In-memory servers keep schedules in RAM only.
- A fired task is an ordinary task: it can be claimed, acked, failed
  (with backoff), and dead-lettered like any other.

The library client has `Client::schedule(...)`,
`Client::list_schedules()` and `Client::cancel_schedule(id)`.

## Honest limitations

- Scheduling is interval-based, not cron: no "every day at 09:00"
  or weekday rules — use an interval that divides the day, or a
  one-off delayed enqueue for a fixed time.
- The ticker's 1-second sweep is the timing granularity: a schedule
  fires within ~1 second of its due time, not exactly on it.
- There is no pause/resume: cancel and re-register to change a
  schedule's interval or payload.
- A schedule whose queue is deleted (not currently possible — queues
  are never deleted) would keep firing into a fresh empty queue.
