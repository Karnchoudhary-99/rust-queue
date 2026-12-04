# Task dependencies

A task can declare other tasks in the same queue that must finish
before it becomes claimable — a small DAG for pipelines like
`extract -> transform -> load`. No new wire op is needed: the
dependency list rides on the task itself (`depends_on`), so
`enqueue`, `enqueue_many`, the typed `Client`, and the journal all
handle it with no extra plumbing.

```rust
let chain = vec![
    Task::new("extract", "pipe", json!({"job": "extract"})),
    Task::new("transform", "pipe", json!({"job": "transform"}))
        .with_depends_on(["extract"]),
    Task::new("load", "pipe", json!({"job": "load"}))
        .with_depends_on(["transform"]),
];
queue.enqueue_many(chain).unwrap();
```

`rq chain` runs the same pipeline on a fresh in-memory queue and
prints the waiting count dropping `2 -> 1 -> 0` as each step is
claimed and acked.

## Semantics

- **Satisfied when gone.** A dependency is satisfied once it leaves
  the live queue — acknowledged, expired by the TTL sweep, or
  purged — or the dead-letter list (discarded). A task is claimable
  only when *every* dependency is satisfied; priority does not jump
  the queue, so a Critical dependent still waits behind its Low
  dependency.
- **Dead-lettered dependencies block.** A dependency that exhausts
  its retries is dead-lettered, not gone, so the dependent keeps
  waiting. That is deliberate: the operator can `requeue_dead` the
  dependency (it may then complete and unblock the chain) or
  `discard_dead` it (unblocks the dependent immediately). The
  dependent is never failed automatically — cascading failure is a
  policy decision, not a default.
- **Same queue only.** Dependencies must be tasks in the same queue.
  There is no cross-queue dependency: each queue is an independent
  store, and the server has no way to watch another queue's tasks.
- **Validation at enqueue.** Enqueue rejects unknown dependencies
  (`task X depends on unknown task Y`), duplicate ids, and cycles
  (`dependency cycle: a -> b -> a`, including a task depending on
  itself). `enqueue_many` may reference other tasks in the same
  batch, so a whole chain lands in one atomic call; a rejected batch
  lands nothing.
- **Waiting, not queued.** `status` reports dep-blocked tasks as
  `waiting` (and the typed `Client::status` exposes
  `QueueStatus.waiting`); `queued` means ready-to-claim. The admin
  `/metrics` endpoint gains a `rust_queue_waiting` gauge and
  `/queues` a `waiting` field.

## Durability

Dependencies need no new journal record: the `Enqueued` record
carries the whole task, so a chain survives a restart and a
checkpoint snapshot with its gating intact, and old journals and
snapshots (written before `depends_on` existed) still decode with
an empty dependency list.

Validation runs *before* journaling in durable mode, so a rejected
enqueue never leaves a record a replay would choke on — a rejected
batch leaves the journal exactly as it was.

## Honest limitations

- **No conditional branching.** A dependency is satisfied by the
  dependency *leaving* the queue, whatever the outcome was — an ack
  and a discard both count. There is no "run B only if A succeeded"
  or "run C if A failed": if you need outcome-dependent routing,
  have the worker enqueue the next step itself after inspecting
  A's result.
- **No cycle detection across restarts for hand-edited journals.**
  Cycles are rejected at enqueue time, and the journal only ever
  holds validated enqueues — but a journal edited by hand could
  still smuggle a cycle in, and replay would accept it (the two
  tasks would then wait on each other forever). Journals are an
  internal format, not an API.
- **Waiting tasks still occupy the queue.** A chain whose first step
  never finishes holds its later steps indefinitely. There is no
  dependency timeout — combine `depends_on` with a TTL if a step
  must not wait forever (an expired dependency unblocks the
  dependent via the sweep).
- **Claim cost is unchanged.** Gating is a check inside the
  existing claim scan, so the O(depth) claim cost documented in
  [benchmarks.md](benchmarks.md) is unaffected.
