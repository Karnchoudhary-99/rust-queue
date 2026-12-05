# Priority aging (anti-starvation)

Strict priority queues have a failure mode: a steady stream of
high-priority work starves low-priority tasks forever. Priority aging
fixes that — a task that waits long enough climbs the priority
ladder, one step at a time, until it is important enough to be
claimed. The climb is bounded and transparent: the task's stored
priority never changes, so the boost is recomputed from the wait each
time and is visible on every claim.

## How it works

Aging is **off by default** and configured per queue with two numbers:

- `boost_every_secs` — seconds of waiting that earn one priority step.
- `max_boosts` — the maximum steps a task can earn.

Every `boost_every_secs` seconds a task has waited since it was
enqueued earns it one step up the ladder
(Low → Normal → High → Critical), up to `max_boosts` steps and never
past Critical. Claims order by **effective priority** — base priority
plus earned steps — then FIFO by creation time, then task id, exactly
like strict priority otherwise.

```text
effective_priority = min(Critical, base + floor(waited / boost_every_secs)
                                        capped at max_boosts)
```

Example — aging `60:2` (one boost per minute, up to two steps):

| Task | Base | Waited | Effective |
| --- | --- | --- | --- |
| old-low | Low | 100 s | Normal (1 boost) |
| old-low | Low | 130 s | High (2 boosts, capped) |
| old-low | Low | 1 h | High (still 2 boosts — the cap holds) |
| fresh-high | High | 0 s | High |

The old Low task ties the fresh High task at 130 s and wins the FIFO
tie-break because it was created first; before that, the fresh task
wins. Aging never lets a task jump the whole ladder in one go — a
Low task needs at least `2 × boost_every_secs` to reach High — so
priorities still mean something, they just cannot starve a task
forever.

## What counts as waiting

Wait time accrues from enqueue (`created_at`), including any delay or
retry-backoff window: a task that waited a long time is old, whatever
kept it waiting. Only **ready** tasks can be claimed, so a delayed
task's boost only matters once its `not_before` passes, and a task
blocked on unfinished dependencies still waits however high its
effective priority climbs. A claimed task that fails and is requeued
keeps aging from its original enqueue time — its wait is not reset.

## Setting it

Aging is per queue, set with the `set_aging` wire op
(`null` = aging off, the default):

```json
-> {"op":"set_aging","queue":"emails","aging":{"boost_every_secs":60,"max_boosts":2}}
<- {"op":"aging_set","queue":"emails","aging":{"boost_every_secs":60,"max_boosts":2}}

-> {"op":"set_aging","queue":"emails","aging":null}
<- {"op":"aging_set","queue":"emails","aging":null}
```

A config with `boost_every_secs: 0` is rejected with an error — a
zero interval would divide by zero and means "boost instantly", which
is never what an operator wants; use `null` to turn aging off.

The typed client has `Client::set_aging(queue, config)`, and the `rq`
CLI has an admin command:

```sh
rq --data-dir ./data aging        # show the config (or "aging: off")
rq --data-dir ./data aging 60:2   # +1 priority every 60s, up to 2 boosts
rq --data-dir ./data aging none   # turn aging off
```

`status` reports the config as `aging` (`null` when off), and every
claim reports the priority it was actually claimed at as
`effective_priority` on the claimed task — so a worker can tell an
aged claim from a genuinely high-priority one:

```json
-> {"op":"claim","queue":"emails"}
<- {"op":"claimed","queue":"emails","task":{"task":{"id":"t1","priority":"Low","state":"Claimed", "...": "..."},"claim_deadline":1000030,"effective_priority":"High"}}
```

Setting a config takes effect on the very next claim: tasks already
waiting start earning boosts from their enqueue time, not from when
the config was set. Clearing it returns the queue to strict base
priority immediately.

## Durability

The config is journaled in durable mode (`AgingSet` record) and
folded into checkpoints, so it survives restarts — including the
claim order it produces, since waiting tasks keep their original
`created_at`. Snapshots written before aging existed carry no `aging`
key and still load, with aging off.

## Observability

Claims where aging lifted the task above its base priority are
counted as `rust_queue_aged_claims_total` (see
[metrics.md](metrics.md)). A queue whose aged-claims counter climbs
steadily is a queue whose low-priority work only gets done because
aging rescued it — a signal to add workers or rebalance priorities,
not just to widen the aging window.

## Choosing the numbers

- `boost_every_secs` should be long relative to a normal wait: if
  most tasks wait seconds, a 60 s interval only lifts genuinely
  stuck work. An interval shorter than the typical wait turns the
  queue effectively FIFO.
- `max_boosts` bounds the rescue: 1 step lets a Low task reach
  Normal; 2 lets it reach High; 3 lets it reach Critical. More than
  3 is meaningless — the ladder only has four rungs.
