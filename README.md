# rust-queue

A Redis-style distributed task queue in Rust — named queues, priority
claiming, visibility timeouts, retries with backoff, and dead-lettering.

> **Status:** in progress (project #42 of the portfolio program).

## Roadmap

- [x] Project scaffold (Cargo workspace, README roadmap, license, gitignore, CI)
- [x] Core queue: enqueue / claim / ack / fail / dead-letter (in-memory)
- [ ] Persistence (append-only log + snapshots)
- [ ] TCP server + wire protocol (enqueue/claim/ack/fail over the network)
- [ ] Worker client library + CLI
- [ ] Delayed + scheduled jobs
- [ ] Metrics + admin HTTP endpoints
- [ ] Benchmarks + docs

## Quick start

```sh
cargo test
cargo run -- claim   # demo: enqueue 3 tasks, claim + ack one
```

## Design

- A task is claimed with a **visibility timeout**: if the worker does not
  `ack` before the deadline, the task returns to the queue.
- Failed tasks retry with backoff until `max_attempts`, then move to the
  dead-letter queue.
- Within a priority, tasks are claimed FIFO by creation time.
