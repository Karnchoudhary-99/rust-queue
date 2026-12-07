# REST control plane

The admin HTTP endpoint is more than health checks and metrics: every
task operation from the TCP wire protocol is also available as plain
HTTP + JSON, so `curl`, a load balancer, or a dashboard can drive a
queue without speaking the wire protocol. Start the server with an
admin address:

```sh
rq-server --data-dir ./data --admin-addr 127.0.0.1:7879
```

## Task endpoints

| Method & path | Body | Answers |
|---|---|---|
| `POST /queues/<name>/tasks` | task JSON (below) | 201 `{"queue","id","duplicate":false}` |
| `POST /queues/<name>/tasks/batch` | `{"tasks":[…],"delay_secs":0,"ttl_secs":0}` | 201 `{"queue","ids":[…]}` |
| `GET /queues/<name>/tasks?state=&label=&limit=&offset=` | — | 200 `{"queue","tasks":[…],"total":N}` |
| `GET /queues/<name>/tasks/<id>` | — | 200 task JSON, or 404 |
| `POST /queues/<name>/claim` | `{"visibility_timeout_secs":30,"wait_secs":0}` (both optional; an omitted `visibility_timeout_secs` uses the queue's configured timeout — see [visibility-timeout.md](visibility-timeout.md)) | 200 `{"queue","task":… or null}` |
| `POST /queues/<name>/tasks/<id>/ack` | optional `{"result": …}` | 200 `{"queue","id","result_stored":bool}` |
| `POST /queues/<name>/tasks/<id>/fail` | optional `{"backoff_secs": N}` | 200 `{"queue","id","state":"Queued"\|"Dead"}` |
| `POST /queues/<name>/tasks/<id>/extend-claim` | `{"extra_secs": N}` (required) | 200 `{"queue","id","claim_deadline":N}` |
| `GET /queues/<name>/tasks/<id>/result` | — | 200 `{"queue","id","result":… or null}` |

## Enqueue body

`id` and `payload` are required; everything else is optional:

```sh
curl -X POST 127.0.0.1:7879/queues/emails/tasks \
  -H 'Content-Type: application/json' \
  -d '{"id":"welcome-1","payload":{"to":"a@b.c"},
       "priority":"High","delay_secs":60,"ttl_secs":3600,
       "max_attempts":5,"depends_on":["signup-1"],
       "idempotency_key":"welcome-a@b.c",
       "retry_policy":{"Exponential":{"base_secs":5,"factor":2,"max_secs":300}}}'
```

- `priority`: `Low` | `Normal` (default) | `High` | `Critical`.
- `delay_secs` / `ttl_secs`: seconds from now (0 = immediately / no
  expiry).
- `max_attempts`: default 3; 0 would dead-letter on the first failure.
- `depends_on`: ids in the same queue that must finish first (see
  [docs/task-dependencies.md](task-dependencies.md)).
- `idempotency_key`: enqueueing a second task with the same key in
  the same queue returns the original id with `duplicate: true` and
  HTTP 200 instead of storing a duplicate (see
  [docs/idempotency.md](idempotency.md)).
- `retry_policy`: `{"Fixed":{"delay_secs":5}}`,
  `{"Linear":{"base_secs":5,"step_secs":5,"max_secs":300}}`,
  `{"Exponential":{"base_secs":5,"factor":2,"max_secs":300}}`, or
  `{"Jittered":{"inner": …}}` (see [docs/retry-policies.md](retry-policies.md)).

## Queue-management endpoints

| Method & path | Body | Answers |
|---|---|---|
| `POST /queues/<name>/pause` | — | 200 `{"queue","paused":true}` |
| `POST /queues/<name>/resume` | — | 200 `{"queue","paused":false}` |
| `POST /queues/<name>/rate-limit` | `{"rate_limit": {"rate_per_sec":N,"burst":N}}` or `{"rate_limit": null}` | 200 `{"queue","rate_limit":… or null}` |
| `POST /queues/<name>/max-depth` | `{"max_depth": N}` or `{"max_depth": null}` | 200 `{"queue","max_depth":… or null}` |
| `POST /queues/<name>/tasks/<id>/priority` | `{"priority": "High"}` | 200 `{"queue","id","priority","old_priority"}` |
| `DELETE /queues/<name>/tasks/<id>` | — | 200 `{"queue","id"}` (404 unknown, 409 claimed) |
| `GET /queues/<name>/dead` | — | 200 `{"queue","tasks":[…]}` |
| `POST /queues/<name>/dead/<id>/requeue` | — | 200 `{"queue","id"}` |
| `DELETE /queues/<name>/dead/<id>` | — | 200 `{"queue","id"}` |
| `DELETE /queues/<name>/dead` | — | 200 `{"queue","count":N}` |

```sh
# Pause intake while a downstream is down; enqueues still land.
curl -s -X POST 127.0.0.1:7879/queues/emails/pause
curl -s -X POST 127.0.0.1:7879/queues/emails/resume

# Cap intake at 10 tasks/s with bursts of 20, and cap live tasks at 1000.
curl -s -X POST 127.0.0.1:7879/queues/emails/rate-limit \
  -d '{"rate_limit": {"rate_per_sec": 10.0, "burst": 20}}'
curl -s -X POST 127.0.0.1:7879/queues/emails/max-depth -d '{"max_depth": 1000}'

# Bump a stuck task to the front; retry a dead-lettered one.
curl -s -X POST 127.0.0.1:7879/queues/emails/tasks/t1/priority \
  -d '{"priority": "Critical"}'
curl -s 127.0.0.1:7879/queues/emails/dead
curl -s -X POST 127.0.0.1:7879/queues/emails/dead/t1/requeue
```

Notes:

- Pausing stops claims only; producers can still enqueue, and
  ack/fail keep working, so in-flight work drains. Pausing an
  unknown queue creates it (paused, empty).
- Rate limits and max-depth caps are durable in durable mode and
  survive restarts (see [docs/rate-limiting.md](rate-limiting.md)
  and [docs/capacity.md](capacity.md)). Invalid configs are 400.
- Reprioritizing works only on queued tasks (409 for claimed ones).
- Dead-letter ops mirror the wire ops exactly (see
  [docs/dead-letter.md](dead-letter.md)); purges are irreversible.

## Status codes

Wire errors map to the closest HTTP status:

| Status | Meaning |
|---|---|
| 201 | Created (enqueue / batch enqueue). |
| 200 | OK — including an idempotency duplicate and a claim with no task ready (`"task": null`). |
| 400 | Bad request: malformed JSON, missing/invalid body fields, validation error (unknown dependency, dependency cycle, invalid config). |
| 404 | Not found: unknown task id (get, ack, fail, extend-claim). A dead-lettered task is not found by fail — it left the live queue. Listing an unknown queue is an empty page, not a 404. |
| 405 | Method not allowed on a known REST path. |
| 409 | Conflict: task already exists, task is not claimed (ack/fail/extend-claim on a queued task), task is not queued. |
| 413 | Request body over the 1 MiB cap. |
| 429 | Queue full (max depth) or rate-limited. |
| 503 | Server is draining: no new work (enqueue/claim) is accepted. |

## Worked example

```sh
# Enqueue two tasks, one high priority.
curl -s -X POST 127.0.0.1:7879/queues/emails/tasks \
  -d '{"id":"t1","payload":{"to":"a@b.c"}}'
curl -s -X POST 127.0.0.1:7879/queues/emails/tasks \
  -d '{"id":"t2","payload":{"to":"d@e.f"},"priority":"High"}'

# Claim the highest-priority task (t2 first), ack it with a result.
curl -s -X POST 127.0.0.1:7879/queues/emails/claim -d '{}'
curl -s -X POST 127.0.0.1:7879/queues/emails/tasks/t2/ack \
  -d '{"result": {"sent": true}}'

# Fetch the stored result; list what is left.
curl -s 127.0.0.1:7879/queues/emails/tasks/t2/result
curl -s 127.0.0.1:7879/queues/emails/tasks
```

## How it works

- The REST layer is a thin translation over `Server::handle` — the
  same dispatch the TCP wire protocol uses — so a REST op and a wire
  op on the same queue have identical semantics, journaling, and
  metrics. The admin server is threaded, so a long-poll claim
  (`wait_secs` up to 20) blocks only its own connection.
- Request bodies are capped at 1 MiB and answered 413 above it; the
  admin API takes small control payloads, never bulk data. Malformed
  JSON is 400.
- Queue and task names in paths are percent-decoded (`%XX`); ids
  with `/` in them cannot be addressed by the item endpoints — use
  URL-safe ids (the wire protocol has no such restriction).
- Like the rest of the admin endpoint, this is an operator API, not
  a public one: bind it to localhost, and set a token
  (`rq-server --auth-token …`, see [auth.md](auth.md)) if it ever
  leaves the box — with a token set, every endpoint requires
  `Authorization: Bearer <token>`.

## Honest limitations

- No auth on the admin port unless a token is set (`rq-server
  --auth-token …`): without one, anyone who can reach it can
  enqueue, ack, or fail tasks. (Same limitation as the rest of the
  admin endpoint; see the module docs in `src/admin.rs`.)
- No bulk claim over HTTP yet (`claim_many` is wire-only); claim one
  task per request.
- No pagination cursor: `offset` paging can skip or repeat tasks if
  the queue changes between pages — same caveat as the wire
  `list_tasks` op (see [docs/task-listing.md](task-listing.md)).
