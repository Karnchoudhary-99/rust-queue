# Task labels

A label is a short tag on a task — a team name, a tenant, a job
kind, a region — so an operator can find a slice of a queue again
later without scanning every task. Labels are set by the producer
at enqueue time and travel with the task through journals,
snapshots, dumps, and restores, like every other task field.

```json
{"op":"enqueue","queue":"emails","task":{"id":"t1","queue":"emails","payload":{...},"labels":["team-a","fast"]}}
```

## Rules

- At most 10 labels per task, each at most 64 characters. More
  than that, or a longer label, is rejected at enqueue time with
  `invalid labels: …` — `enqueue_many` rejects the whole batch,
  and an import skips just that task with the reason.
- Labels are sorted and deduplicated, and empty labels are dropped,
  so the same set in any order stores identically.
- Labels never affect claiming: a labelled task claims exactly like
  an unlabelled one, in the same priority order. They are for
  finding tasks, not for routing them.

## Listing by label

`list_tasks` takes an optional label filter, which composes with
the state filter and with pagination (the `total` is the filtered
count, so pages still work):

```json
-> {"op":"list_tasks","queue":"emails","label":"team-a","limit":100,"offset":0}
<- {"op":"task_list","queue":"emails","tasks":[...],"total":2}
```

The typed client has `Client::list_tasks_with_label(queue, state,
label, limit, offset)` (`list_tasks` keeps its signature and lists
everything); the `rq` CLI has:

```sh
rq --data-dir ./data tasks --label team-a   # only team-a tasks
rq --data-dir ./data tasks queued --label team-a
```

and the admin endpoint takes `?label=`:

```sh
curl "http://127.0.0.1:8080/queues/emails/tasks?label=team-a"
```

## Honest limitations

- The filter matches one label exactly — there is no "any of these
  labels" query and no substring match. List with one label, then
  filter further on the client, or list everything and group by
  label there.
- Labels are free-form strings: nothing stops two producers from
  spelling the same team two ways (`team-a` vs `Team A`), and the
  queue does not canonicalize them. Agree on a spelling per queue.
- A label is metadata, not a routing rule: there is no "claim only
  team-a tasks" op. If a queue needs per-team workers, give each
  team its own queue.
