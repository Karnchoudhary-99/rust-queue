# Retry policies

A failed task waits before it can be claimed again. How long it waits
is decided by the task's own **retry policy** — not by one global
backoff — so a flaky payment webhook can back off exponentially while a
cheap idempotent job retries every 5 seconds.

## The policies

| Policy | Spec | Delay after attempt *n* (1-based) |
| --- | --- | --- |
| Fixed | `fixed:5` | Always 5s |
| Linear | `linear:5:10:60` | 5s, 15s, 25s, … capped at 60s |
| Exponential | `exponential:5:2:300` | 5s, 10s, 20s, 40s, … capped at 300s |
| Jittered | `jittered:exponential:5:2:300` | As the inner policy, each delay scaled by a deterministic factor in [0.5, 1.0) |

`max_secs` of 0 means "no cap". The default policy — for tasks
created without one, and for schedules created without one — is
`fixed:5`, the historical backoff, so old clients and old journals
behave exactly as before.

The delay is evaluated from `attempts`, which the claim step already
incremented: the first failure uses attempt 1, the second uses
attempt 2, and so on. Dead-lettering at `max_attempts` is unchanged —
a policy only shapes the wait between attempts, never whether a task
eventually dies.

## Setting a policy

A policy lives on the task, in the `retry_policy` field of the task
JSON, so it travels with the task through enqueue, the journal, and
snapshots:

```json
{"op": "enqueue", "queue": "emails", "task": {
  "id": "t1", "queue": "emails", "payload": {"to": "a@b.c"},
  "priority": "Normal", "state": "Queued", "not_before": 0,
  "attempts": 0, "max_attempts": 5, "claim_deadline": 0,
  "created_at": 0,
  "retry_policy": {"kind": "exponential", "base_secs": 5, "factor": 2, "max_secs": 300}
}}
```

In Rust: `Task::new(...).with_retry_policy(RetryPolicy::parse("exponential:5:2:300")?)`.
Schedules take one too — `Request::Schedule`'s optional
`retry_policy` is copied onto every task the schedule fires
(`Client::schedule_with_policy`, `ScheduleRegistry::add_with_policy`).

Try one without a server:

```sh
cargo run --bin rq -- retry exponential:5:2:300
# policy: exponential:5:2:300
# attempt 1 failed: next claimable at 1000005 (delay 5s)
# attempt 2 failed: next claimable at 1000015 (delay 10s)
# attempt 3 failed: next claimable at 1000035 (delay 20s)
# attempt 4 failed: next claimable at 1000075 (delay 40s)
# attempt 5 failed: dead-lettered after 5 attempts
```

## Failing a task: policy vs explicit backoff

`fail` takes an optional `backoff_secs`:

- **Omitted** — the server uses the task's policy (`Client::fail_with_policy`,
  `Queue::fail_with_policy`, `PersistentQueue::fail_with_policy`).
  This is the default everywhere: the worker uses it unless `--backoff`
  is given, and `rq-worker` without `--backoff` does the same.
- **Given** — an explicit value overrides the policy for that one
  failure only (`Client::fail(queue, id, secs)`). The task's policy is
  untouched, so the next failure goes back to the policy.

## Why jitter is deterministic

Random jitter would make two servers (or a journal replay) disagree
about when a task becomes claimable. The jitter factor is therefore
derived from the task id and the attempt number (splitmix64 over an
FNV-1a seed), so the same task always computes the same delay. The
factor lands in `[0.5, 1.0)`: a jittered retry never waits longer than
the plain policy would, and never less than half of it — a thundering
herd still spreads out without stalling a task. The journaled
`not_before` is the source of truth either way; the policy is only
re-evaluated when a failure happens.

## Durability

The policy is part of the task record, so it survives restarts,
checkpoints, and journal replay: a task enqueued with an exponential
policy, failed once (10s delay), and then crashed, still waits the
remaining time after reopen — and its second failure waits 20s, not
10s again. The journaled `Failed` record stores the computed
`not_before`, so a replay reproduces the exact retry timing without
re-evaluating the policy.

## Honest limitations

- A policy cannot extend `max_attempts`: after the last attempt the
  task dead-letters, however gentle the policy is. Requeue a dead task
  (`requeue_dead`) to give it a fresh attempt budget.
- `fail` with an explicit backoff bypasses the policy for that failure
  — a client passing `backoff_secs: 0` retries immediately, which is
  by design (tests and emergency replays rely on it), not a bug.
- Jitter spreads retries across tasks with different ids; tasks that
  share an id prefix still hash differently (FNV-1a over the whole
  id), but a fleet of identically-named tasks in different queues
  would jitter identically — use distinct ids if that matters.
