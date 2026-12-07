# Wire protocol

`rq-server` speaks **newline-delimited JSON (NDJSON)** over TCP: one
request object per line, one response object per line. No length prefix,
no binary framing — the protocol is debuggable with `nc` and scriptable
with `jq`.

```sh
rq-server --data-dir ./data        # durable server on 127.0.0.1:7878
```

## Requests

Every request is a JSON object with an `op` field. `queue` names a
queue (created on first use); the server validates names as single safe
path components — non-empty, no `/`, `\`, `.` or `..` — because in
durable mode a queue is a directory.

| `op` | Fields | Meaning |
| --- | --- | --- |
| `ping` | — | Liveness check. |
| `authenticate` | `token` | Authenticate this connection with the server's shared secret. On a protected server this must be the first request on the connection: anything else is rejected and the connection closed; a wrong token is answered with an error and the connection closed. Answers `authenticated`. On a server with no token configured, any token authenticates. See [auth.md](auth.md). |
| `enqueue` | `queue`, `task`, `delay_secs` (default 0), `ttl_secs` (default 0) | Enqueue `task` in `queue`. The server overwrites the task's `queue` field with the request's queue, and stamps `created_at` with the current time when the client left it at 0. Duplicate ids are rejected. A non-zero `delay_secs` sets `not_before = now + delay_secs`, so the task is unclaimable until then (see [scheduled-jobs.md](scheduled-jobs.md)). A non-zero `ttl_secs` sets `expires_at = now + ttl_secs`, after which the task is dropped by the expiry sweep (see [task-ttl.md](task-ttl.md)). When the task carries an `idempotency_key` that already exists in the queue, nothing new is stored and the answer is the original task's id with `duplicate: true` (see [idempotency.md](idempotency.md)). |
| `enqueue_many` | `queue`, `tasks`, `delay_secs` (default 0), `ttl_secs` (default 0) | Enqueue several tasks atomically (all or none — a duplicate id anywhere rejects the whole batch). `delay_secs` / `ttl_secs` apply to every task. Answers `enqueued_many` with the ids in batch order. See [task-ttl.md](task-ttl.md). |
| `import` | `queue`, `tasks` (array) | Restore tasks previously exported by `dump` (or built the same way) into `queue`, creating it if needed. Unlike `enqueue_many` the batch is *not* atomic: each task is judged on its own — duplicates, expired tasks, `Done` tasks, unknown dependencies, dependency cycles, and over-cap live tasks are skipped with a reason, and the answer is `imported` with the ids that landed and the ids skipped with a reason. A task whose `created_at` is 0 is stamped with the server's current time. In durable mode the landing set is journaled as one `Imported` record and survives restarts and checkpoints. New work, so it is rejected while the server is draining. See [dump-restore.md](dump-restore.md). |
| `claim` | `queue`, `visibility_timeout_secs` (optional — omitted means the queue's configured timeout, 30 s by default), `wait_secs` (default 0, max 20) | Claim the highest-priority ready task — highest *effective* priority when aging is on, and the claimed task reports the priority it was claimed at as `effective_priority` (see [priority-aging.md](priority-aging.md)); `task: null` when nothing is claimable. The claim expires after the visibility timeout, returning the task to the queue. A non-zero `wait_secs` long-polls: the server waits up to that many seconds for a task to become claimable before answering `null` (see [long-polling.md](long-polling.md)). |
| `claim_many` | `queue`, `visibility_timeout_secs` (optional — omitted means the queue's configured timeout, 30 s by default), `count`, `wait_secs` (default 0, max 20) | Claim up to `count` ready tasks, highest priority first. Answers `claimed_many`; the list is shorter than `count` when fewer tasks are ready. `wait_secs` long-polls for the *first* task and answers with whatever is ready then (see [long-polling.md](long-polling.md)). See [task-ttl.md](task-ttl.md). |
| `claim_any` | `queues` (array, in priority order), `visibility_timeout_secs` (optional — omitted means each queue's own configured timeout), `wait_secs` (default 0, max 20) | Claim the highest-priority ready task from the first queue in `queues` that has one; answers `claimed` with the winning queue in the `queue` field (an empty answer names the first queue). A paused queue is skipped. An empty list and a bad name are errors, validated before any claim is attempted. `wait_secs` long-polls across all listed queues (see [long-polling.md](long-polling.md)). See [multi-queue-claim.md](multi-queue-claim.md). |
| `expire` | `queue` | Drop every task in the queue whose TTL has passed; answers `expired` with the ids removed. The server also sweeps once a second on its own. See [task-ttl.md](task-ttl.md). |
| `ack` | `queue`, `id`, `result` (optional) | Acknowledge a claimed task: it is done and removed. When `result` is given, the value is stored as the task's result (answers `acked` with `result_stored: true`); an ack without a result stores nothing. Fetch it later with `get_result`. See [task-results.md](task-results.md). |
| `ack_many` | `queue`, `ids` (array) | Acknowledge several claimed tasks at once. Each id is acked independently; bad ids are reported in `errors` and do not stop the rest. Answers `acked_many` with the acked ids and per-id errors. No result is stored for any task. Allowed while draining, like `ack`. In durable mode each ack is journaled. See [batch-ops.md](batch-ops.md). |
| `get_result` | `queue`, `id` | Fetch the stored result of a finished task; answers `task_result` with the result or `null` when there is none (never acked with a result, acked without one, or already evicted — the three are indistinguishable by design). Read-only: an unknown queue answers `null` and is **not** created (a queue that exists on disk is loaded first, so a result survives a server restart). See [task-results.md](task-results.md). |
| `list_tasks` | `queue`, `state` (optional: `Queued` / `Claimed` / `Done` / `Dead`), `label` (optional: one exact label), `limit` (default 100), `offset` (default 0) | List tasks oldest first, live and dead-lettered; answers `task_list` with the page and the filtered `total` before pagination. A `Done` filter always finds nothing — acked tasks leave the queue (see `get_result` for finished tasks). Read-only: an unknown queue lists empty and is **not** created (a queue that exists on disk is loaded first), nothing is journaled, and the op stays available while draining. See [task-listing.md](task-listing.md) and [task-labels.md](task-labels.md). |
| `get_task` | `queue`, `id` | Fetch one task by id, live or dead-lettered; answers `task_found` with the task or `null` when unknown or acked. Read-only: an unknown queue answers `null` and is **not** created (a queue that exists on disk is loaded first), and the op stays available while draining. See [task-listing.md](task-listing.md). |
| `queue_stats` | `queue` | Point-in-time statistics for the queue: live depth (queued / claimed / delayed / waiting / dead / results stored), lifetime totals (enqueued / claimed / acked / failed / dead-lettered / expired since this process loaded the queue), wait and processing timing (count / total / min / max, mean derived), and oldest queued / claimed ages — plus `paused` and `max_depth`. Answers `queue_stats` with the snapshot. Read-only: an unknown queue answers all-zero stats and is **not** created (a queue that exists on disk is loaded first), nothing is journaled, and the op stays available while draining. See [queue-stats.md](queue-stats.md). |
| `dump` | `queue`, `limit` (default 100), `offset` (default 0) | Export every task in the queue — live (queued, claimed, delayed) and dead-lettered, oldest first; answers `dumped` with the page and the `total` before pagination. Page through it and concatenate the pages to get the whole dump (a JSON array of tasks, which is what `import` reads back). Read-only: an unknown queue dumps empty and is **not** created (a queue that exists on disk is loaded first), nothing is journaled, and the op stays available while draining. See [dump-restore.md](dump-restore.md). |
| `fail` | `queue`, `id`, `backoff_secs` (optional; omitted = use the task's retry policy) | Fail a claimed task: retry with backoff, or dead-letter it once `max_attempts` is reached. An explicit `backoff_secs` overrides the task's retry policy for this one failure only. See [retry-policies.md](retry-policies.md). |
| `fail_many` | `queue`, `ids` (array) | Fail several claimed tasks at once, each with its own retry policy. Each id is failed independently; bad ids are reported in `errors` and do not stop the rest. Answers `failed_many` with `(id, state)` pairs (`Queued` for a retry, `Dead` for a dead-letter) and per-id errors. Allowed while draining, like `fail`. In durable mode each failure is journaled. See [batch-ops.md](batch-ops.md). |
| `extend_claim` | `queue`, `id`, `extra_secs` | Renew a claimed task's visibility timeout: answers `claim_extended` with the new deadline (`now + extra_secs`, measured from the server clock, not stacked on the old deadline). `extra_secs` must be in `1..=86400`. Only a live claim can be extended — a queued/acked task, or a claim that already lapsed, is an error. Allowed while the server is draining, like ack/fail. In durable mode the new deadline is journaled and survives restarts and checkpoints. See [claim-heartbeat.md](claim-heartbeat.md). |
| `status` | `queue` | Queue depth and dead-letter counts, including `delayed` (queued tasks whose `not_before` is still in the future) and `waiting` (queued tasks blocked on unfinished dependencies). Also reports `draining` (true once a shutdown was requested), `in_flight` (requests being handled, excluding the status request itself), `max_depth` (the live-task cap, or `null` when unlimited), `aging` (the priority-aging config, or `null` when off), `rate_limit` (the intake rate limit, or `null` when unlimited), and `paused` (true while the queue is paused — no task can be claimed). Read-only: it does **not** create the queue, and an unknown queue reports all zeros — but a queue that exists on disk (durable mode, after a restart) is loaded first, so the counts are real. See [task-dependencies.md](task-dependencies.md), [graceful-shutdown.md](graceful-shutdown.md), [capacity.md](capacity.md), [priority-aging.md](priority-aging.md), [rate-limiting.md](rate-limiting.md), and [queue-pause.md](queue-pause.md). |
| `schedule` | `queue`, `payload`, `priority` (default Normal), `max_attempts` (default 3), `retry_policy` (optional; default fixed 5s), `interval_secs` | Register a recurring job: every `interval_secs` seconds the server enqueues a fresh task with `payload` into `queue`. `interval_secs` must be ≥ 1. Fired tasks carry `retry_policy` when given. See [scheduled-jobs.md](scheduled-jobs.md) and [retry-policies.md](retry-policies.md). |
| `cancel_schedule` | `id` | Cancel a schedule; unknown ids are an error. |
| `list_schedules` | — | List all schedules, sorted by id. |
| `list_dead` | `queue` | List dead-lettered tasks, oldest first. Read-only: an unknown queue lists empty and is **not** created (a queue that exists on disk is loaded first). See [dead-letter.md](dead-letter.md). |
| `requeue_dead` | `queue`, `id` | Move a dead task back to the queue with a fresh retry budget (`attempts` reset to 0). Unknown ids, or an id a live task has reused, are errors. |
| `discard_dead` | `queue`, `id` | Drop one dead-lettered task permanently. Unknown ids are an error. |
| `cancel` | `queue`, `id` | Cancel one queued task permanently (it never runs); answers `cancelled` with the queue and the id. Only a queued task can be cancelled — a claimed task, or an unknown/dead-lettered/acked id, is an error. In durable mode the cancellation is journaled and survives restarts and checkpoints. A removal, so it stays available while draining; see [task-cancellation.md](task-cancellation.md). |
| `purge_dead` | `queue` | Drop every dead-lettered task; reports how many were dropped. |
| `purge_queue` | `queue` | Drop every task in the queue (live + dead); reports `(live, dead)` counts. |
| `set_max_depth` | `queue`, `max_depth` (number or `null`) | Set the live-task cap for the queue (`null` = unlimited, the default); creates the queue if needed. Answers `max_depth_set` with the cap stored. In durable mode the change is journaled and survives restarts and checkpoints. Enqueues past the cap are rejected with an error; see [capacity.md](capacity.md). |
| `set_aging` | `queue`, `aging` (object `{boost_every_secs, max_boosts}` or `null`) | Set the priority-aging config for the queue (`null` = aging off, the default); creates the queue if needed. Answers `aging_set` with the config stored. In durable mode the change is journaled and survives restarts and checkpoints. A zero `boost_every_secs` is rejected with an error. Claims order by effective priority (base + earned boosts); see [priority-aging.md](priority-aging.md). |
| `set_rate_limit` | `queue`, `rate_limit` (object `{rate_per_sec, burst}` or `null`) | Set the intake rate limit for the queue (`null` = unlimited, the default); creates the queue if needed. Answers `rate_limit_set` with the config stored. In durable mode the change is journaled and survives restarts and checkpoints (the bucket itself refills on restart). Enqueues past the limit are rejected with an error; an invalid config (rate <= 0, non-finite, or burst 0) is rejected too. See [rate-limiting.md](rate-limiting.md). |
| `set_paused` | `queue`, `paused` (boolean) | Pause (`true`) or resume (`false`) the queue; creates the queue if needed. Answers `paused_set` with the state stored. While paused, `claim`/`claim_many` return nothing, but enqueues still land and in-flight work can still ack/fail/extend. In durable mode the change is journaled and survives restarts and checkpoints. Admin config, so it stays available while draining; see [queue-pause.md](queue-pause.md). |
| `set_visibility_timeout` | `queue`, `secs` (1..=86400) | Set the per-queue visibility timeout (seconds) applied to claims that do not carry an explicit per-call timeout; creates the queue if needed. Answers `visibility_timeout_set` with the timeout stored. An explicit per-call timeout still overrides it for that one claim. In durable mode the change is journaled and survives restarts and checkpoints. Admin config, so it stays available while draining; see [visibility-timeout.md](visibility-timeout.md). |
| `set_priority` | `queue`, `id`, `priority` (`Low` / `Normal` / `High` / `Critical`) | Change a queued task's priority; answers `priority_set` with the old and the new priority. Only a queued task can move — a claimed task, or an unknown/dead-lettered/acked id, is an error. The new priority takes effect on the next claim (claims order by effective priority; aging boosts still accrue from `created_at`). In durable mode the change is journaled and survives restarts and checkpoints. Admin config, so it stays available while draining; see [reprioritize.md](reprioritize.md). |
| `shutdown` | — | Start a graceful shutdown: no new work is accepted (`enqueue`/`claim`/`schedule` are rejected), in-flight requests finish, then the server exits. Answers `shutting_down` with the in-flight count. See [graceful-shutdown.md](graceful-shutdown.md). |

## Responses

Every response is a JSON object with an `op` field matching the request:

```json
{"op": "pong"}
{"op": "enqueued", "queue": "emails", "id": "t1", "duplicate": false}
{"op": "claimed", "queue": "emails", "task": {"task": {...}, "claim_deadline": 1733333333, "effective_priority": "Normal"}}
{"op": "claimed", "queue": "emails", "task": null}
{"op": "acked", "queue": "emails", "id": "t1", "result_stored": false}
{"op": "task_result", "queue": "emails", "id": "t1", "result": {"id": "t1", "queue": "emails", "result": {"rows": 42}, "finished_at": 1733333333, "attempts": 1}}
{"op": "task_result", "queue": "emails", "id": "t1", "result": null}
{"op": "failed", "queue": "emails", "id": "t1", "state": "Queued"}
{"op": "status", "queue": "emails", "queued": 2, "claimed": 1, "delayed": 0, "waiting": 0, "dead": 0, "draining": false, "in_flight": 0, "max_depth": null, "aging": null, "rate_limit": null}
{"op": "queue_stats", "queue": "emails", "stats": {"queue": "emails", "queued": 2, "claimed": 1, "delayed": 0, "waiting": 0, "dead": 0, "results_stored": 0, "total_enqueued": 5, "total_claimed": 3, "total_acked": 2, "total_failed": 0, "total_dead_lettered": 0, "total_expired": 0, "wait": {"count": 3, "total_secs": 12, "min_secs": 1, "max_secs": 9}, "processing": {"count": 2, "total_secs": 7, "min_secs": 2, "max_secs": 5}, "oldest_queued_age_secs": 4, "oldest_claimed_age_secs": 3, "paused": false, "max_depth": null, "rate_limit": null}}
{"op": "shutting_down", "in_flight": 0}
{"op": "scheduled", "id": "sched-1", "queue": "reports", "next_run_at": 1764787200}
{"op": "schedule_cancelled", "id": "sched-1"}
{"op": "schedules", "schedules": [{"id": "sched-1", "queue": "reports", "payload": {"job": "nightly"}, "priority": "Normal", "max_attempts": 3, "interval_secs": 3600, "next_run_at": 1764787200, "runs": 0}]}
{"op": "dead_tasks", "queue": "emails", "tasks": [{"id": "t1", "state": "Dead", "attempts": 3, ...}]}
{"op": "dead_requeued", "queue": "emails", "id": "t1"}
{"op": "dead_discarded", "queue": "emails", "id": "t1"}
{"op": "dead_purged", "queue": "emails", "count": 2}
{"op": "queue_purged", "queue": "emails", "live": 3, "dead": 2}
{"op": "error", "message": "task nope not found"}
```

Errors never close the connection (except an over-long line, below):
a bad request yields an `error` response and the next line is read
normally. Error messages are the store's own (`task … not found`,
`task … is not claimed`, `task … already exists in queue …`).

## Example session

```sh
$ printf '%s\n' \
  '{"op":"enqueue","queue":"emails","task":{"id":"t1","queue":"emails","payload":{"to":"a@b.c"},"priority":"High","state":"Queued","not_before":0,"attempts":0,"max_attempts":3,"claim_deadline":0,"created_at":0}}' \
  '{"op":"claim","queue":"emails"}' \
  '{"op":"ack","queue":"emails","id":"t1"}' \
  | nc 127.0.0.1 7878
{"op":"enqueued","queue":"emails","id":"t1","duplicate":false}
{"op":"claimed","queue":"emails","task":{"task":{"id":"t1",...},"claim_deadline":...}}
{"op":"acked","queue":"emails","id":"t1"}
```

## Durable layout

In durable mode (`--data-dir`), each queue is a [`PersistentQueue`]
under `<data-dir>/<queue-name>/` (`journal.log` + `snapshot.json`),
exactly the layout documented in `persistence.md`. A server restart
reloads each queue lazily on first use; the restart test in
`tests/server_tests.rs` kills the process with SIGKILL and verifies a
queued task is still claimable afterwards.

## Honest limitations

- **TLS is available, not default.** The server binds `127.0.0.1` by
  default and serves plain TCP unless started with
  `--tls-cert/--tls-key` (see [tls.md](tls.md)). Authentication
  exists — a shared-secret token (`rq-server --auth-token …`, see
  [auth.md](auth.md)) guards every wire connection and every admin
  request — but without TLS the token travels in cleartext, so do
  not expose a plain server to an untrusted network.
- **One global lock.** All queues share a single `Mutex`, locked for
  the duration of one request. Concurrent clients are correct, but
  requests never run in parallel; throughput is bounded by that lock
  (and by `fsync` in durable mode).
- **One request line is capped at 1 MiB.** A longer line gets an
  `error` response and the connection is closed, so the rest of the
  line cannot desync framing.
- **No signal handling.** `Ctrl-C` / SIGTERM kills the server
  abruptly; graceful shutdown is via the `shutdown` op or
  `POST /shutdown` (see [graceful-shutdown.md](graceful-shutdown.md)).
- **Ack/fail/claim/requeue/discard/purge on an unknown queue name
  create that (empty) queue.** Only `status`, `list_dead`,
  `get_result`, `list_tasks`, and `get_task` are read-only. In durable mode that means a mistyped queue name leaves
  behind an empty directory.
- **Thread per connection.** Connection count is bounded only by the
  OS; there is no connection limit or idle timeout yet.
