# rust-queue

A Redis-style distributed task queue in Rust — named queues, priority
claiming, visibility timeouts, retries with backoff, and dead-lettering.

> **Status:** in progress (project #42 of the portfolio program).

## Roadmap

- [x] Project scaffold (Cargo workspace, README roadmap, license, gitignore, CI)
- [x] Core queue: enqueue / claim / ack / fail / dead-letter (in-memory)
- [x] Persistence (append-only log + snapshots)
- [x] TCP server + wire protocol (enqueue/claim/ack/fail over the network)
- [ ] Worker client library + CLI
- [ ] Delayed + scheduled jobs
- [ ] Metrics + admin HTTP endpoints
- [ ] Benchmarks + docs

## Quick start

```sh
cargo test
cargo run -- claim   # demo: enqueue 3 tasks, claim + ack one
```

## Persistence

```sh
cargo run -- --data-dir ./data        # enqueue 3 tasks, durably
cargo run -- --data-dir ./data claim  # claim + ack one (survives restarts)
cargo run -- --data-dir ./data status
cargo run -- --data-dir ./data checkpoint  # snapshot + truncate journal
```

Every mutation is appended to `journal.log` and `fsync`ed *before* it is
applied in memory; `checkpoint` writes an atomic `snapshot.json` and
truncates the journal. A crash loses at most a torn final journal line,
which is skipped on reopen. See [docs/persistence.md](docs/persistence.md)
for the format, recovery procedure, and honest limitations.

## TCP server

```sh
cargo run --bin rq-server                     # in-memory, 127.0.0.1:7878
cargo run --bin rq-server -- --data-dir ./data  # durable: queues survive restarts
```

Clients speak newline-delimited JSON — one request per line, one
response per line (`ping`, `enqueue`, `claim`, `ack`, `fail`, `status`).
See [docs/wire-protocol.md](docs/wire-protocol.md) for the full op table
and a live `nc` example.

## Design

- A task is claimed with a **visibility timeout**: if the worker does not
  `ack` before the deadline, the task returns to the queue.
- Failed tasks retry with backoff until `max_attempts`, then move to the
  dead-letter queue.
- Within a priority, tasks are claimed FIFO by creation time.
