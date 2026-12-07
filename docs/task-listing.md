# Task listing & inspection

Status tells you how deep a queue is; listing tells you *what* is in
it. Two read-only ops — `list_tasks` for a page of tasks, `get_task`
for one task by id — cover the operator's basic questions: which tasks
are stuck, which are claimed and by how long, and what a specific
task's payload and retry state look like.

## How it works

- **List.** The wire `list_tasks` op takes `queue`, an optional
  `state` filter (`Queued` | `Claimed` | `Done` | `Dead`), an
  optional `label` filter (one exact label — see
  [task-labels.md](task-labels.md)), and `limit` / `offset` for
  pagination (defaults 100 / 0). It answers
  `task_list` with the page of tasks (oldest first — `(created_at,
  id)` order, so pages are stable while the queue is unchanged) and
  `total`, the filtered count before pagination, so a caller can page
  through a big queue. With no filter the list covers live tasks
  (queued, claimed, delayed) *and* dead-lettered ones; `list_dead`
  still exists for the dead-only view.
- **Get.** The wire `get_task` op takes `queue` and `id` and answers
  `task_found` with the full task, or `task: null` when the id is
  unknown.
- **Typed client.** `Client::list_tasks(queue, state, limit, offset)`
  returns `(Vec<Task>, usize)`; `Client::get_task(queue, id)` returns
  `Option<Task>`. The store seam has the same two methods
  (`QueueStore::list_tasks` / `get_task`), so library users on either
  backend get the same view.
- **CLI.** `rq tasks [state] [--limit n] [--offset n] [--label x]`
  lists tasks oldest first with state, priority, labels, attempts,
  and payload;
  `rq inspect <id>` prints one task as pretty JSON. Both work on the
  in-memory demo and on `--data-dir` durable queues.

## What a `Done` filter finds: nothing

Acked tasks leave the queue — there is no `Done` row to list. A
`Done` filter therefore always answers an empty page (total 0). The
finished-task record is the stored result instead: see
[task-results.md](task-results.md) (`get_result`, at most 100 per
queue).

## Read-only, like status

Both ops are read-only: an unknown queue lists empty / answers
`null` and is **not** created — but a queue that exists on disk
(durable mode, after a restart) is loaded first, so the listing is
real. Listing writes nothing to the journal, so it costs nothing
extra in durable mode. Both ops also stay available while the server
is draining — inspecting a draining queue is exactly when an
operator needs them.

## Example

```text
-> {"op":"list_tasks","queue":"emails","state":"Claimed","limit":10,"offset":0}
<- {"op":"task_list","queue":"emails","tasks":[{"id":"t2",...}],"total":1}
-> {"op":"get_task","queue":"emails","id":"t2"}
<- {"op":"task_found","queue":"emails","id":"t2","task":{"id":"t2",...}}
```

```sh
rq --data-dir ./data tasks            # every task, oldest first
rq --data-dir ./data tasks claimed    # only claimed tasks
rq --data-dir ./data tasks --limit 2 --offset 2
rq --data-dir ./data inspect t2       # one task as JSON
```

## Limits — inspection, not a query engine

- There is no payload search, no sort order other than oldest first,
  and no filter beyond the lifecycle state. For anything fancier,
  page through the list and filter client-side.
- A page returns full tasks, payloads included — listing a queue of
  huge payloads is a big response. Keep `limit` small for wide
  payloads.
- Two list calls can disagree if the queue changes between them;
  `total` is a snapshot at call time, not a lock.
