# Per-queue visibility timeout

Every claim is a lease: a worker that neither acks nor extends
within the visibility timeout loses the task, and the task becomes
claimable again. Until now the lease was a per-call number (30 s
when the caller said nothing). A queue can now configure its own
default lease, so every worker on that queue — including ones that
never pass a timeout — gets the lease the queue's work actually
needs.

The classic case is a queue of slow jobs: a video-render queue
where a task takes minutes should not lease at 30 s, or every
in-flight task gets reclaimed mid-render and runs twice. The
opposite case is a queue of fast idempotent jobs, where a 5 s lease
frees a crashed worker's task almost immediately. Set the timeout
per queue and the workers stop needing to know.

## What the timeout does — and does not do

| Claim | Lease applied |
| --- | --- |
| `claim` / `claim_many` with an explicit `visibility_timeout_secs` | That value, for this one claim only |
| `claim` / `claim_many` without one (`null` / omitted) | The queue's configured timeout (30 s default) |
| `POST /queues/<name>/claim` without `visibility_timeout_secs` | The queue's configured timeout |
| A task already claimed | Keeps the deadline it was claimed with — a timeout change affects only future claims |

The timeout is per queue: other queues keep their own. The range
is 1 s to 24 h; anything outside is rejected with an error, so a
typo cannot silently strand work for days. Changing the timeout is
admin config, not new work: it stays available while the server is
draining, like `set_paused` — an operator can lengthen a lease
mid-shutdown. The timeout survives a server restart: in durable
mode the change is journaled (`VisibilityTimeoutSet`) and folded
into checkpoints, and snapshots written before the timeout existed
load with the historical 30 s behaviour.

## Setting it

Set the timeout with the `set_visibility_timeout` wire op:

```json
-> {"op":"set_visibility_timeout","queue":"renders","secs":300}
<- {"op":"visibility_timeout_set","queue":"renders","secs":300}

-> {"op":"status","queue":"renders"}
<- {"op":"status","queue":"renders","queued":3,"claimed":0,"delayed":0,"waiting":0,"dead":0,"draining":false,"in_flight":0,"max_depth":null,"aging":null,"visibility_timeout_secs":300}

-> {"op":"claim","queue":"renders"}
<- {"op":"claimed","queue":"renders","task":{"task":{...},"claim_deadline":1730000300,"effective_priority":"Normal"}}
```

The typed client has `Client::set_visibility_timeout(queue, secs)`
(returns the stored timeout), `Client::claim_with_queue_timeout`
and `Client::claim_many_with_queue_timeout` (claim with the queue's
timeout instead of an explicit one), and `QueueStatus` reports
`visibility_timeout_secs`. The `rq` CLI has:

```sh
rq --data-dir ./data visibility        # show the timeout (30s default)
rq --data-dir ./data visibility 300    # set it to 300s
```

## Picking a value

- The timeout must exceed the slowest expected task: a worker that
  is still working when the lease lapses loses the task, and another
  worker picks it up — the same work then runs twice.
- A worker that is slower than the lease does not have to fail: the
  heartbeat (`extend_claim`, or `rq-worker --heartbeat-secs`) renews
  the lease while the job runs — see
  [claim-heartbeat.md](claim-heartbeat.md).
- Short leases recover fast from crashed workers; long leases suit
  slow jobs. When in doubt, set the timeout a little above the
  slowest normal task and let the heartbeat cover the outliers.

## Honest limitations

- A timeout change never touches a claim already out: a worker
  holding a task keeps its original deadline. To change the lease
  of an in-flight task, extend it (`extend_claim`).
- The timeout is a lease, not a deadline for the work: a task that
  runs longer than the lease is reclaimed and re-run, not killed —
  workers should ack promptly or heartbeat.
- There is no per-task timeout: a task that needs a different lease
  from its queue must claim with an explicit per-call
  `visibility_timeout_secs`, which overrides the queue's for that
  one claim.
