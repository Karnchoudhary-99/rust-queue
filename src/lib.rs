//! rust-queue: a Redis-style distributed task queue.
//!
//! Core concepts: named queues hold [`Task`]s. Workers claim tasks with a
//! visibility timeout; a claimed task that is not finished in time returns
//! to the queue. Failed tasks retry with backoff up to a limit, then move
//! to a dead-letter queue.
pub mod admin;
pub mod aging;
pub mod auth;
pub mod bench;
pub mod client;
pub mod metrics;
pub mod persist;
pub mod protocol;
pub mod queue;
pub mod rate_limit;
pub mod result;
pub mod retry;
pub mod schedule;
pub mod server;
pub mod stats;
pub mod store;
pub mod task;
#[cfg(feature = "tls")]
pub mod tls;
pub mod worker;

pub use admin::{route as admin_route, serve_admin, serve_admin_addr};
pub use aging::AgingConfig;
pub use auth::{bearer_token, constant_time_eq};
pub use client::{Client, ClientError, QueueStatus};
pub use metrics::{Metrics, MetricsSnapshot};
pub use persist::{Journal, PersistentQueue, Record, Replay, Snapshot};
pub use protocol::{BatchError, FailedOutcome, Request, Response, MAX_WAIT_SECS};
pub use queue::{
    BatchAcked, BatchErrors, BatchFailed, BatchImported, ClaimedTask, EnqueueOutcome,
    ImportOutcome, Queue, QueueError, MAX_CLAIM_EXTENSION_SECS,
};
pub use rate_limit::{RateLimit, RateLimiter};
pub use result::{TaskResult, MAX_STORED_RESULTS};
pub use retry::{seed_for, RetryPolicy};
pub use schedule::{Schedule, ScheduleError, ScheduleRegistry};
pub use server::Server;
pub use stats::{QueueStats, TimingStats};
pub use store::{QueueCounts, QueueStore, StoreError};
pub use task::{Priority, Task, TaskState, MAX_LABELS, MAX_LABEL_LEN};
#[cfg(feature = "tls")]
pub use tls::{TlsClientConfig, TlsError};
pub use worker::{
    HandlerError, Worker, WorkerConfig, WorkerError, WorkerShutdown, WorkerStats, MAX_CONCURRENCY,
};
