# Graceful shutdown & draining

Stopping a queue server or worker mid-flight must not lose work or
strand a task. Both sides drain: they finish what is in progress,
stop taking new work, and only then exit.

## Server: `shutdown`

Send the `shutdown` op (or `POST /shutdown` on the admin port) and
the server:

1. Sets the draining flag. From now on, new-work ops are rejected
   with `{"op":"error","message":"server is draining: no new work accepted"}`:
   `enqueue`, `enqueue_many`, `claim`, `claim_many`, `schedule`.
2. Keeps answering everything else — `ping`, `status`, `ack`, `fail`,
   dead-letter admin, `list_schedules` — so in-flight tasks can
   finish and operators can still inspect the queues.
3. Stops the scheduler ticker, so no schedule fires new work during
   the drain.
4. Exits once no request is in flight **and** no task is claimed, or
   once the drain timeout elapses (default 30 s,
   `--drain-timeout-secs N`), whichever comes first. Waiting for
   claimed tasks matters: a worker holding a task gets a chance to
   ack or fail it before the process exits. If a worker died
   mid-task, the timeout forces the exit anyway and the task
   reappears after its visibility timeout.

The answer is `{"op":"shutting_down","in_flight":N}`: how many
requests were being handled when shutdown was requested (excluding
the shutdown request itself). A second shutdown is idempotent — it
just re-reports the current count.

`status` reports the drain too: `draining: true` and `in_flight`
(requests being handled, excluding the status request itself, so a
drain-wait loop polling status can observe 0). `Client::status`
exposes both fields in `QueueStatus`; `Client::shutdown()` returns
the in-flight count.

```sh
$ rq-server --data-dir ./data --admin-addr 127.0.0.1:7879 &
$ curl -s -X POST 127.0.0.1:7879/shutdown
{"status":"shutting_down","in_flight":0}
$ curl -s 127.0.0.1:7879/healthz
{"status":"ok","draining":true}
```

`/healthz` reports `draining` so a load balancer can stop sending
traffic before the process exits. The drain timeout is a safety net,
not a target: if a client holds a request open forever, the server
still exits after the timeout. Queued tasks are safe either way — in
durable mode every mutation was already `fsync`ed, and a claimed
task whose worker never acks reappears when its visibility timeout
expires.

## Worker: drain after the current task

A worker never abandons a task it has claimed. A drain request is
checked between tasks, so the handler always runs to completion and
the task is acked or failed before the loop exits.
`WorkerStats.drained` is set when the loop stopped for a drain
rather than `max_tasks`.

Two ways to ask, for two kinds of supervisor:

- **In-process** — `Worker::shutdown_handle()` returns a
  `WorkerShutdown` flag; call `request()` from any thread:

  ```rust
  let handle = worker.shutdown_handle();
  // ... from another thread, or a signal handler in your own binary:
  handle.request();
  ```

- **From a supervisor** — `WorkerConfig.stop_file` names a file; the
  worker checks once per loop iteration and drains when the file
  appears. The worker never creates or deletes it: `touch` it to ask
  for a graceful stop, remove it before the next start. The CLI
  exposes it as `rq-worker --stop-file /run/rq-worker.stop`.

```sh
$ rq-worker --queue emails --dry-run --stop-file /tmp/rq.stop &
$ touch /tmp/rq.stop
# ... worker finishes its current task, acks it, and exits:
rq-worker: done — processed=1 acked=1 failed=0 dead=0 errors=0 drained=true
```

## Rolling restarts

The two halves compose into a zero-loss restart:

1. `POST /shutdown` to the server (or send the `shutdown` op).
2. `touch` each worker's stop file; workers finish their current
   tasks and exit.
3. The server exits once in flight hits 0. Restart it; durable
   queues reload from disk, and any task whose worker died mid-task
   reappears after its visibility timeout.

## Honest limitations

- **No OS signal handling.** `rq-server` and `rq-worker` are
  std-only and do not catch SIGINT/SIGTERM — Ctrl-C still kills the
  process abruptly. A supervisor (systemd, Kubernetes, a shell
  loop) should send the `shutdown` op / `POST /shutdown` and touch
  the stop file instead of signalling the process directly. (In
  durable mode an abrupt kill is still safe: tasks are `fsync`ed
  and claimed tasks reappear after the visibility timeout.)
- **In-flight means requests, not connections.** The server counts
  requests inside `handle()`; a connection thread blocked reading
  from an idle client does not hold the drain up — exiting the
  process drops it, and its client simply gets no further replies.
- **The drain timeout forces the exit.** If a request genuinely
  never returns (a stuck store call), the server exits after the
  timeout anyway. In durable mode the journal is consistent — a
  half-applied mutation cannot corrupt it — but an in-flight
  `enqueue` may or may not have landed; producers should check with
  `status` or retry with an idempotency key (see
  [idempotency.md](idempotency.md)).
