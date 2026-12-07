//! The wire protocol: newline-delimited JSON (NDJSON) over TCP.
//!
//! One request per line, one response per line. A client sends a JSON
//! object tagged by `op`; the server answers with a JSON object tagged
//! the same way. No length prefix, no binary framing — the protocol is
//! debuggable with `nc` and scriptable with `jq`.
//!
//! Example exchange:
//!
//! ```text
//! -> {"op":"enqueue","queue":"emails","task":{"id":"t1","queue":"emails","payload":{"to":"a@b.c"},"priority":"Normal","state":"Queued","not_before":0,"attempts":0,"max_attempts":3,"claim_deadline":0,"created_at":0}}
//! <- {"op":"enqueued","queue":"emails","id":"t1","duplicate":false}
//! -> {"op":"claim","queue":"emails","visibility_timeout_secs":30}
//! <- {"op":"claimed","queue":"emails","task":{"task":{...},"claim_deadline":...}}
//! -> {"op":"ack","queue":"emails","id":"t1"}
//! <- {"op":"acked","queue":"emails","id":"t1"}
//! ```
//!
//! Errors never close the connection (except an over-long line, see
//! [`MAX_LINE_BYTES`]): a bad request yields
//! `{"op":"error","message":"..."}` and the next line is read normally.
use crate::aging::AgingConfig;
use crate::queue::ClaimedTask;
use crate::rate_limit::RateLimit;
use crate::result::TaskResult;
use crate::retry::RetryPolicy;
use crate::schedule::Schedule;
use crate::stats::QueueStats;
use crate::task::{Task, TaskState};
use serde::{Deserialize, Serialize};

/// Maximum bytes in one request line (1 MiB). Longer lines are rejected
/// with an error and the connection is closed — a client sending more
/// than this is either broken or hostile, and the server must not grow
/// an unbounded buffer for one line.
pub const MAX_LINE_BYTES: usize = 1_048_576;

/// Longest a claim may wait for a task to arrive (`wait_secs` on
/// `claim` / `claim_many`). Twenty seconds keeps a long-poll well
/// inside the client's 30 s default read timeout, so a worker using
/// the typed client never has to raise its timeout to long-poll.
pub const MAX_WAIT_SECS: u64 = 20;

/// A client request: one JSON object per line.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case")]
pub enum Request {
    /// Liveness check; answered by [`Response::Pong`].
    Ping,
    /// Enqueue `task` in `queue`, creating the queue if needed.
    /// The server stamps `created_at` with the current time when the
    /// client left it at 0. When `delay_secs` is non-zero the task is
    /// not claimable until `now + delay_secs` (the server sets
    /// `not_before`); it overrides any `not_before` on the task.
    /// When `ttl_secs` is non-zero the task expires at
    /// `now + ttl_secs` (the server sets `expires_at`); it overrides
    /// any `expires_at` on the task.
    Enqueue {
        queue: String,
        task: Task,
        #[serde(default)]
        delay_secs: u64,
        #[serde(default)]
        ttl_secs: u64,
    },
    /// Enqueue several tasks at once, atomically (all or none — a
    /// duplicate id anywhere rejects the whole batch). Answered by
    /// [`Response::EnqueuedMany`]. `delay_secs` / `ttl_secs` apply
    /// to every task in the batch.
    EnqueueMany {
        queue: String,
        tasks: Vec<Task>,
        #[serde(default)]
        delay_secs: u64,
        #[serde(default)]
        ttl_secs: u64,
    },
    /// Restore tasks previously exported by [`Request::Dump`] (or
    /// built the same way) into `queue`, creating it if needed.
    /// Unlike [`Request::EnqueueMany`] the batch is *not* atomic:
    /// each task is judged on its own (see
    /// [`Queue::import_tasks`](crate::queue::Queue::import_tasks)),
    /// and the answer is [`Response::Imported`] with the ids that
    /// landed and the ids skipped with a reason. A task whose
    /// `created_at` is 0 is stamped with the server's current time,
    /// like a fresh enqueue. New work, so it is rejected while the
    /// server is draining. See `docs/dump-restore.md`.
    Import { queue: String, tasks: Vec<Task> },
    /// Claim the highest-priority ready task. `None` when the queue is
    /// empty or every task is claimed/delayed. When `wait_secs` is
    /// non-zero the server waits up to that many seconds for a task
    /// to become claimable before answering `None` (long-polling —
    /// see `docs/long-polling.md`); `wait_secs` above
    /// [`MAX_WAIT_SECS`] is rejected. When
    /// `visibility_timeout_secs` is omitted the server uses the
    /// queue's configured timeout (see
    /// [`Request::SetVisibilityTimeout`]); an explicit value
    /// overrides it for this one claim only.
    Claim {
        queue: String,
        #[serde(default)]
        visibility_timeout_secs: Option<u64>,
        #[serde(default)]
        wait_secs: u64,
    },
    /// Claim up to `count` ready tasks, highest priority first.
    /// Answered by [`Response::ClaimedMany`]; the list is shorter
    /// than `count` when fewer tasks are ready. `wait_secs` works
    /// like on [`Request::Claim`]: the server waits for the *first*
    /// task and answers with whatever is ready then.
    /// `visibility_timeout_secs` works like on [`Request::Claim`]:
    /// omitted means the queue's configured timeout.
    ClaimMany {
        queue: String,
        #[serde(default)]
        visibility_timeout_secs: Option<u64>,
        #[serde(default)]
        wait_secs: u64,
        count: usize,
    },
    /// Claim the highest-priority ready task from the first queue
    /// in `queues` that has one — the queues are tried in the order
    /// given, so list the urgent queue first. Answered by
    /// [`Response::Claimed`], whose `queue` names the queue the task
    /// actually came from. `wait_secs` works like on
    /// [`Request::Claim`]: the server waits for a task to become
    /// claimable in *any* of the queues before answering `None`.
    /// `visibility_timeout_secs` works like on [`Request::Claim`]:
    /// omitted means each queue's own configured timeout. An empty
    /// list is rejected, and every name is validated before any
    /// claim is attempted, so a bad name cannot claim from an
    /// earlier queue and then fail. See
    /// `docs/multi-queue-claim.md`.
    ClaimAny {
        queues: Vec<String>,
        #[serde(default)]
        visibility_timeout_secs: Option<u64>,
        #[serde(default)]
        wait_secs: u64,
    },
    /// Drop every task in `queue` whose TTL has passed. Answered by
    /// [`Response::Expired`]. The server also sweeps expired tasks
    /// automatically once a second, so this op is mainly for tests
    /// and for forcing a sweep on demand.
    Expire { queue: String },
    /// Acknowledge a claimed task (it is done and removed). When
    /// `result` is given, the value is stored as the task's result
    /// (see [`Request::GetResult`]) and the ack reports
    /// `result_stored: true`; an ack without a result stores nothing.
    /// Answered by [`Response::Acked`].
    Ack {
        queue: String,
        id: String,
        #[serde(default)]
        result: Option<serde_json::Value>,
    },
    /// Acknowledge several claimed tasks at once. Each id is acked
    /// independently — a bad id (unknown, or not claimed) is
    /// reported in `errors` and does not stop the rest. Answered by
    /// [`Response::AckedMany`]. No result is stored for any task;
    /// use [`Request::Ack`] when a worker produced a return value.
    /// See `docs/batch-ops.md`.
    AckMany { queue: String, ids: Vec<String> },
    /// Fetch the stored result of a finished task. Answered by
    /// [`Response::TaskResult`] with `result: None` when the task was
    /// never acked with a result, was acked without one, or its
    /// result was already evicted — the three cases are
    /// indistinguishable by design (a result is a rendezvous, not a
    /// record). Read-only: an unknown queue answers `None` and the
    /// queue is not created.
    GetResult { queue: String, id: String },
    /// List tasks in `queue` for inspection, oldest first. `state`
    /// filters by lifecycle state (`None` = every task, live and
    /// dead-lettered); `label` filters by one label (`None` = every
    /// task, whatever its labels); `limit`/`offset` paginate
    /// (defaults 100/0). Answered by [`Response::TaskList`] with
    /// the page and the filtered `total`. Read-only: an unknown
    /// queue lists empty and the queue is not created. See
    /// `docs/task-listing.md` and `docs/task-labels.md`.
    ListTasks {
        queue: String,
        #[serde(default)]
        state: Option<TaskState>,
        #[serde(default)]
        label: Option<String>,
        #[serde(default = "default_list_limit")]
        limit: usize,
        #[serde(default)]
        offset: usize,
    },
    /// Fetch one task by id, live or dead-lettered. Answered by
    /// [`Response::TaskFound`] with `task: None` when the id is
    /// unknown or was acked. Read-only: an unknown queue answers
    /// `None` and the queue is not created.
    GetTask { queue: String, id: String },
    /// Point-in-time statistics for `queue`: live depth, lifetime
    /// totals, and wait / processing timing. Answered by
    /// [`Response::QueueStats`]. Read-only: an unknown queue
    /// answers all-zero stats and the queue is not created.
    /// See `docs/queue-stats.md`.
    QueueStats { queue: String },
    /// Export `queue` for backup or migration: every task, live
    /// (queued, claimed, delayed) and dead-lettered, oldest first.
    /// Answered by [`Response::Dumped`] with the page and the total
    /// before pagination — page through it with `limit`/`offset`
    /// (defaults 100/0) and concatenate the pages to get the whole
    /// dump. The 1 MiB line cap ([`MAX_LINE_BYTES`]) bounds each
    /// page, so a dump of a big queue must be paged, not fetched in
    /// one call. Read-only: an unknown queue dumps empty and the
    /// queue is not created. The page serializes as a JSON array of
    /// tasks, which is exactly what [`Request::Import`] reads back.
    /// See `docs/dump-restore.md`.
    Dump {
        queue: String,
        #[serde(default = "default_list_limit")]
        limit: usize,
        #[serde(default)]
        offset: usize,
    },
    /// Fail a claimed task: retry with backoff, or dead-letter it once
    /// `max_attempts` is reached. When `backoff_secs` is `None` (the
    /// default when omitted) the server uses the task's own retry
    /// policy for the delay; an explicit value overrides the policy
    /// for this one failure only.
    Fail {
        queue: String,
        id: String,
        #[serde(default)]
        backoff_secs: Option<u64>,
    },
    /// Fail several claimed tasks at once, each with its own retry
    /// policy. Each id is failed independently — a bad id is
    /// reported in `errors` and does not stop the rest. Answered by
    /// [`Response::FailedMany`]. Allowed while the server is
    /// draining, like [`Request::Fail`]. See `docs/batch-ops.md`.
    FailMany { queue: String, ids: Vec<String> },
    /// Renew a claimed task's visibility timeout: the new deadline is
    /// `now + extra_secs` (measured from the server's clock at
    /// receipt, not stacked on the old deadline). Answered by
    /// [`Response::ClaimExtended`], or an error when the task is not
    /// currently claimed, its claim already lapsed, or `extra_secs`
    /// is outside `1..=MAX_CLAIM_EXTENSION_SECS`. Allowed while the
    /// server is draining, like ack/fail — a worker finishing its
    /// task during a drain still needs its lease.
    ExtendClaim {
        queue: String,
        id: String,
        extra_secs: u64,
    },
    /// Queue depth and dead-letter counts.
    Status { queue: String },
    /// Register a recurring job: every `interval_secs` seconds the
    /// server enqueues a fresh task with `payload` into `queue`.
    /// Answered by [`Response::Scheduled`]. When `retry_policy` is
    /// given, every fired task carries it; otherwise fired tasks use
    /// the default fixed 5-second backoff.
    Schedule {
        queue: String,
        payload: serde_json::Value,
        #[serde(default)]
        priority: crate::task::Priority,
        #[serde(default = "default_max_attempts")]
        max_attempts: u32,
        #[serde(default)]
        retry_policy: Option<RetryPolicy>,
        interval_secs: u64,
    },
    /// Cancel a schedule by id. Answered by
    /// [`Response::ScheduleCancelled`], or an error when unknown.
    CancelSchedule { id: String },
    /// List all schedules. Answered by [`Response::Schedules`].
    ListSchedules,
    /// List dead-lettered tasks in `queue`, oldest first. Read-only:
    /// an unknown queue lists empty and the queue is not created.
    /// Answered by [`Response::DeadTasks`].
    ListDead { queue: String },
    /// Requeue a dead-lettered task with a fresh retry budget.
    /// Answered by [`Response::DeadRequeued`], or an error when the
    /// id is not dead-lettered (or a live task reused the id).
    RequeueDead { queue: String, id: String },
    /// Discard one dead-lettered task permanently. Answered by
    /// [`Response::DeadDiscarded`], or an error when unknown.
    DiscardDead { queue: String, id: String },
    /// Cancel one queued task permanently (it never runs). Answered
    /// by [`Response::Cancelled`], or an error when the id is
    /// unknown (including dead-lettered or acked) or the task is
    /// claimed. A removal, not new work, so it stays available while
    /// the server is draining. See `docs/task-cancellation.md`.
    Cancel { queue: String, id: String },
    /// Drop every dead-lettered task. Answered by
    /// [`Response::DeadPurged`].
    PurgeDead { queue: String },
    /// Drop every task in the queue (queued, claimed, delayed, and
    /// dead-lettered). Answered by [`Response::QueuePurged`].
    PurgeQueue { queue: String },
    /// Set the live-task cap for `queue` (`None` = unlimited, the
    /// default). Creates the queue if needed. Answered by
    /// [`Response::MaxDepthSet`]. The cap is durable: in durable
    /// mode it is journaled and survives restarts and checkpoints.
    /// See `docs/capacity.md`.
    SetMaxDepth {
        queue: String,
        max_depth: Option<usize>,
    },
    /// Set the priority-aging config for `queue` (`None` = aging off,
    /// the default). Creates the queue if needed. Answered by
    /// [`Response::AgingSet`]. The config is durable: in durable
    /// mode it is journaled and survives restarts and checkpoints.
    /// A zero-interval config is rejected with an error. See
    /// `docs/priority-aging.md`.
    SetAging {
        queue: String,
        aging: Option<AgingConfig>,
    },
    /// Set the intake rate limit for `queue` (`None` = unlimited,
    /// the default). Creates the queue if needed. Answered by
    /// [`Response::RateLimitSet`]. The config is durable: in
    /// durable mode it is journaled and survives restarts and
    /// checkpoints. An invalid config (rate <= 0, non-finite, or
    /// burst 0) is rejected with an error. See
    /// `docs/rate-limiting.md`.
    SetRateLimit {
        queue: String,
        rate_limit: Option<RateLimit>,
    },
    /// Pause (`paused: true`) or resume (`paused: false`) `queue`.
    /// While paused no task can be claimed, but enqueues still land
    /// and in-flight work can still be acked or failed. Creates the
    /// queue if needed. Answered by [`Response::PausedSet`]. The
    /// state is durable: in durable mode it is journaled and
    /// survives restarts and checkpoints. A config change, not new
    /// work, so it stays available while the server is draining.
    /// See `docs/queue-pause.md`.
    SetPaused { queue: String, paused: bool },
    /// Set the per-queue visibility timeout (seconds) for `queue`:
    /// the lease applied to claims that do not carry an explicit
    /// per-call timeout. Creates the queue if needed. Answered by
    /// [`Response::VisibilityTimeoutSet`]. The timeout is durable:
    /// in durable mode it is journaled and survives restarts and
    /// checkpoints. Out of range (1 s..=24 h) is rejected with an
    /// error. A config change, not new work, so it stays available
    /// while the server is draining. See
    /// `docs/visibility-timeout.md`.
    SetVisibilityTimeout { queue: String, secs: u64 },
    /// Change a queued task's priority. Answered by
    /// [`Response::PrioritySet`] with the old and the new priority,
    /// or an error when the id is unknown (including dead-lettered
    /// or acked) or the task is claimed. A change to one task, not
    /// new work, so it stays available while the server is draining.
    /// See `docs/reprioritize.md`.
    SetPriority {
        queue: String,
        id: String,
        priority: crate::task::Priority,
    },
    /// Start a graceful shutdown: the server stops accepting new
    /// work (enqueue/claim/schedule are rejected from now on) but
    /// keeps answering ack/fail/status/ping so in-flight tasks can
    /// finish, then exits once no request is in flight (or the
    /// drain timeout elapses). Answered by
    /// [`Response::ShuttingDown`]. See `docs/graceful-shutdown.md`.
    Shutdown,
    /// Authenticate this connection with the server's shared secret
    /// (see `docs/auth.md`). Answered by
    /// [`Response::Authenticated`] when the token matches — or when
    /// the server has no token configured, in which case any token
    /// (including an empty one) authenticates. A wrong token on a
    /// protected server answers an error, and the connection is
    /// closed. On a protected server this must be the first request
    /// on the connection: anything else is rejected and the
    /// connection closed. The typed client sends this for you
    /// ([`Client::connect_auth`](crate::client::Client::connect_auth)).
    Authenticate { token: String },
}

fn default_max_attempts() -> u32 {
    3
}

fn default_visibility_timeout() -> u64 {
    30
}

fn default_list_limit() -> usize {
    100
}

/// One entry in a batch response's `errors`: the id that failed and
/// the server's message for it (e.g. `task t1 not found`). The rest
/// of the batch still landed — see [`Response::AckedMany`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BatchError {
    pub id: String,
    pub message: String,
}

/// One entry in a `fail_many` response's `failed`: the id and the
/// state it moved to (`Queued` for a retry, `Dead` for a
/// dead-letter).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FailedOutcome {
    pub id: String,
    pub state: TaskState,
}

/// A server response: one JSON object per line.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case")]
pub enum Response {
    Pong,
    Enqueued {
        queue: String,
        id: String,
        /// True when the task already existed under the same
        /// idempotency key — nothing new was stored, and `id` is the
        /// original task's id. Defaults to false for responses from
        /// older servers (which never deduplicated).
        #[serde(default)]
        duplicate: bool,
    },
    /// Every task in an `enqueue_many` batch landed, in batch order.
    EnqueuedMany {
        queue: String,
        ids: Vec<String>,
    },
    /// The outcome of an `import` restore: the ids that landed, in
    /// input order, and the ids skipped with the server's reason for
    /// each (`task … already exists`, `task is expired`, `task …
    /// depends on unknown task …`, `dependency cycle: …`, `queue …
    /// is full`). A batch with every task skipped is a normal
    /// response with an empty `imported`, not an error — partial
    /// success is the point of an import.
    Imported {
        queue: String,
        imported: Vec<String>,
        skipped: Vec<BatchError>,
    },
    Claimed {
        queue: String,
        task: Option<ClaimedTask>,
    },
    /// Tasks claimed by `claim_many`, highest priority first.
    ClaimedMany {
        queue: String,
        tasks: Vec<ClaimedTask>,
    },
    /// Ids dropped by an `expire` sweep.
    Expired {
        queue: String,
        ids: Vec<String>,
    },
    Acked {
        queue: String,
        id: String,
        /// True when the ack carried a result and it was stored.
        /// Defaults to false for responses from older servers (which
        /// never stored results).
        #[serde(default)]
        result_stored: bool,
    },
    /// The outcome of an `ack_many` batch: the ids acked, in the
    /// order given, and the ids that failed with the server's
    /// message for each (`task … not found`, `task … is not
    /// claimed`). A batch with every id bad answers with an empty
    /// `acked` and one error per id — not an `error` response, so
    /// the caller can tell a partial batch from a bad request.
    AckedMany {
        queue: String,
        acked: Vec<String>,
        errors: Vec<BatchError>,
    },
    /// The stored result of a finished task, or `None` when there is
    /// no stored result for that id (see [`Request::GetResult`]).
    TaskResult {
        queue: String,
        id: String,
        result: Option<TaskResult>,
    },
    /// One page of [`Request::ListTasks`]: the tasks in the page
    /// (oldest first) and the filtered count before pagination.
    TaskList {
        queue: String,
        tasks: Vec<Task>,
        total: usize,
    },
    /// One task from [`Request::GetTask`], or `None` when the id is
    /// unknown or was acked.
    TaskFound {
        queue: String,
        id: String,
        task: Option<Task>,
    },
    /// Statistics for a queue from [`Request::QueueStats`]: live
    /// depth, lifetime totals, and wait / processing timing. An
    /// unknown queue answers all-zero stats (see
    /// [`QueueStats::empty`](crate::stats::QueueStats::empty)).
    QueueStats {
        queue: String,
        stats: QueueStats,
    },
    /// One page of [`Request::Dump`]: the tasks in the page
    /// (oldest first, live and dead-lettered) and the total before
    /// pagination.
    Dumped {
        queue: String,
        tasks: Vec<Task>,
        total: usize,
    },
    Failed {
        queue: String,
        id: String,
        state: TaskState,
    },
    /// The outcome of a `fail_many` batch: `(id, state)` pairs for
    /// the tasks failed (`Queued` for a retry, `Dead` for a
    /// dead-letter), and the ids that failed to fail with the
    /// server's message for each. Like [`Response::AckedMany`], a
    /// batch with every id bad is a normal response with an empty
    /// `failed`, not an `error`.
    FailedMany {
        queue: String,
        failed: Vec<FailedOutcome>,
        errors: Vec<BatchError>,
    },
    /// A claimed task's visibility timeout was renewed;
    /// `claim_deadline` is the new deadline (epoch seconds).
    ClaimExtended {
        queue: String,
        id: String,
        claim_deadline: u64,
    },
    Status {
        queue: String,
        queued: usize,
        claimed: usize,
        /// Queued tasks whose `not_before` is still in the future.
        /// Defaults to 0 for responses from older servers.
        #[serde(default)]
        delayed: usize,
        /// Queued tasks blocked on unfinished dependencies.
        /// Defaults to 0 for responses from older servers.
        #[serde(default)]
        waiting: usize,
        dead: usize,
        /// True once a `shutdown` was requested: the server takes no
        /// new work. Defaults to false for older servers.
        #[serde(default)]
        draining: bool,
        /// Requests currently being handled. Defaults to 0 for older
        /// servers.
        #[serde(default)]
        in_flight: usize,
        /// The live-task cap, if one is set. Defaults to `None` for
        /// responses from older servers (which had no caps).
        #[serde(default)]
        max_depth: Option<usize>,
        /// The priority-aging config, if one is set. Defaults to
        /// `None` for responses from older servers (which had no
        /// aging).
        #[serde(default)]
        aging: Option<AgingConfig>,
        /// The intake rate limit, if one is set. Defaults to `None`
        /// for responses from older servers (which had no rate
        /// limiting).
        #[serde(default)]
        rate_limit: Option<RateLimit>,
        /// Whether the queue is paused: no task can be claimed
        /// while paused. Defaults to `false` for responses from
        /// older servers (which had no pause).
        #[serde(default)]
        paused: bool,
        /// The per-queue visibility timeout (seconds) applied to
        /// claims without an explicit per-call timeout. Defaults
        /// to 30 for responses from older servers (which had no
        /// per-queue timeout).
        #[serde(default = "default_visibility_timeout")]
        visibility_timeout_secs: u64,
    },
    /// The live-task cap for a queue was set (or cleared).
    MaxDepthSet {
        queue: String,
        max_depth: Option<usize>,
    },
    /// The priority-aging config for a queue was set (or cleared).
    AgingSet {
        queue: String,
        aging: Option<AgingConfig>,
    },
    /// The intake rate limit for a queue was set (or cleared).
    RateLimitSet {
        queue: String,
        rate_limit: Option<RateLimit>,
    },
    /// The queue was paused or resumed.
    PausedSet {
        queue: String,
        paused: bool,
    },
    /// The per-queue visibility timeout was set.
    VisibilityTimeoutSet {
        queue: String,
        secs: u64,
    },
    /// A queued task's priority was changed; `old_priority` is what
    /// the task had before, `priority` is what it has now.
    PrioritySet {
        queue: String,
        id: String,
        priority: crate::task::Priority,
        old_priority: crate::task::Priority,
    },
    /// The server accepted a `shutdown` request and is draining:
    /// `in_flight` is how many requests were being handled at that
    /// moment. New connections are still accepted until the drain
    /// finishes, but new-work ops are rejected (see
    /// [`Request::Shutdown`]).
    ShuttingDown {
        in_flight: usize,
    },
    /// A schedule was registered; `next_run_at` is its first firing.
    Scheduled {
        id: String,
        queue: String,
        next_run_at: u64,
    },
    /// A schedule was cancelled.
    ScheduleCancelled {
        id: String,
    },
    /// All registered schedules, sorted by id.
    Schedules {
        schedules: Vec<Schedule>,
    },
    /// Dead-lettered tasks in a queue, oldest first.
    DeadTasks {
        queue: String,
        tasks: Vec<Task>,
    },
    /// A dead-lettered task was requeued with a fresh retry budget.
    DeadRequeued {
        queue: String,
        id: String,
    },
    /// A dead-lettered task was discarded permanently.
    DeadDiscarded {
        queue: String,
        id: String,
    },
    /// A queued task was cancelled permanently (it never runs).
    Cancelled {
        queue: String,
        id: String,
    },
    /// The dead-letter list was purged; `count` tasks dropped.
    DeadPurged {
        queue: String,
        count: usize,
    },
    /// The whole queue was purged: `live` queued/claimed/delayed
    /// tasks and `dead` dead-lettered tasks dropped.
    QueuePurged {
        queue: String,
        live: usize,
        dead: usize,
    },
    /// A connection authenticated successfully (see
    /// [`Request::Authenticate`]). The connection may now send any
    /// other request.
    Authenticated,
    Error {
        message: String,
    },
}

/// Serialize a request as one NDJSON line (without the trailing newline).
pub fn encode_request(req: &Request) -> String {
    serde_json::to_string(req).expect("request is serializable")
}

/// Serialize a response as one NDJSON line (without the trailing newline).
pub fn encode_response(resp: &Response) -> String {
    serde_json::to_string(resp).expect("response is serializable")
}

/// Parse one request line. The trailing newline (if present) is ignored.
pub fn decode_request(line: &str) -> Result<Request, String> {
    serde_json::from_str(line.trim_end()).map_err(|e| e.to_string())
}

/// Parse one response line.
pub fn decode_response(line: &str) -> Result<Response, String> {
    serde_json::from_str(line.trim_end()).map_err(|e| e.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::task::Priority;

    fn sample_task() -> Task {
        Task::new("t1", "emails", serde_json::json!({"to": "a@b.c"}))
            .with_priority(Priority::High)
            .with_max_attempts(2)
    }

    #[test]
    fn request_round_trip_all_variants() {
        let requests = [
            Request::Ping,
            Request::Enqueue {
                queue: "emails".into(),
                task: sample_task(),
                delay_secs: 60,
                ttl_secs: 30,
            },
            Request::EnqueueMany {
                queue: "emails".into(),
                tasks: vec![sample_task()],
                delay_secs: 0,
                ttl_secs: 0,
            },
            Request::Import {
                queue: "emails".into(),
                tasks: vec![sample_task()],
            },
            Request::Claim {
                queue: "emails".into(),
                visibility_timeout_secs: Some(60),
                wait_secs: 0,
            },
            Request::ClaimMany {
                queue: "emails".into(),
                visibility_timeout_secs: Some(60),
                wait_secs: 0,
                count: 5,
            },
            Request::Expire {
                queue: "emails".into(),
            },
            Request::Ack {
                queue: "emails".into(),
                id: "t1".into(),
                result: Some(serde_json::json!({"rows": 42})),
            },
            Request::Ack {
                queue: "emails".into(),
                id: "t1".into(),
                result: None,
            },
            Request::AckMany {
                queue: "emails".into(),
                ids: vec!["t1".into(), "t2".into()],
            },
            Request::GetResult {
                queue: "emails".into(),
                id: "t1".into(),
            },
            Request::Fail {
                queue: "emails".into(),
                id: "t1".into(),
                backoff_secs: Some(10),
            },
            Request::Fail {
                queue: "emails".into(),
                id: "t1".into(),
                backoff_secs: None,
            },
            Request::FailMany {
                queue: "emails".into(),
                ids: vec!["t1".into(), "t2".into()],
            },
            Request::Status {
                queue: "emails".into(),
            },
            Request::Schedule {
                queue: "emails".into(),
                payload: serde_json::json!({"to": "a@b.c"}),
                priority: Priority::High,
                max_attempts: 2,
                retry_policy: Some(RetryPolicy::Exponential {
                    base_secs: 5,
                    factor: 2,
                    max_secs: 300,
                }),
                interval_secs: 3600,
            },
            Request::CancelSchedule {
                id: "sched-1".into(),
            },
            Request::ListSchedules,
            Request::ListDead {
                queue: "emails".into(),
            },
            Request::ListTasks {
                queue: "emails".into(),
                state: Some(TaskState::Queued),
                label: Some("team-a".to_string()),
                limit: 10,
                offset: 0,
            },
            Request::ListTasks {
                queue: "emails".into(),
                state: None,
                label: None,
                limit: 100,
                offset: 0,
            },
            Request::GetTask {
                queue: "emails".into(),
                id: "t1".into(),
            },
            Request::QueueStats {
                queue: "emails".into(),
            },
            Request::Dump {
                queue: "emails".into(),
                limit: 100,
                offset: 0,
            },
            Request::RequeueDead {
                queue: "emails".into(),
                id: "t1".into(),
            },
            Request::DiscardDead {
                queue: "emails".into(),
                id: "t1".into(),
            },
            Request::PurgeDead {
                queue: "emails".into(),
            },
            Request::PurgeQueue {
                queue: "emails".into(),
            },
            Request::SetMaxDepth {
                queue: "emails".into(),
                max_depth: Some(100),
            },
            Request::SetMaxDepth {
                queue: "emails".into(),
                max_depth: None,
            },
            Request::SetAging {
                queue: "emails".into(),
                aging: AgingConfig::new(60, 2),
            },
            Request::SetAging {
                queue: "emails".into(),
                aging: None,
            },
            Request::SetRateLimit {
                queue: "emails".into(),
                rate_limit: RateLimit::new(10.0, 5),
            },
            Request::SetRateLimit {
                queue: "emails".into(),
                rate_limit: None,
            },
            Request::SetPaused {
                queue: "emails".into(),
                paused: true,
            },
            Request::SetPaused {
                queue: "emails".into(),
                paused: false,
            },
            Request::SetVisibilityTimeout {
                queue: "emails".into(),
                secs: 300,
            },
            Request::Shutdown,
            Request::Authenticate {
                token: "hunter2".into(),
            },
        ];
        for req in requests {
            let line = encode_request(&req);
            assert!(!line.contains('\n'));
            let back = decode_request(&line).expect("round-trip");
            assert_eq!(encode_request(&back), line);
        }
    }

    #[test]
    fn enqueue_delay_defaults_to_zero() {
        let req = decode_request(
            r#"{"op":"enqueue","queue":"q","task":{"id":"t1","queue":"q","payload":null,"priority":"Normal","state":"Queued","not_before":0,"attempts":0,"max_attempts":3,"claim_deadline":0,"created_at":0}}"#,
        )
        .unwrap();
        match req {
            Request::Enqueue {
                delay_secs,
                ttl_secs,
                ..
            } => {
                assert_eq!(delay_secs, 0);
                assert_eq!(ttl_secs, 0);
            }
            other => panic!("unexpected variant: {other:?}"),
        }
    }

    #[test]
    fn claim_many_defaults_visibility_timeout_to_queue_config() {
        // An omitted timeout decodes to None: the server resolves it
        // against the queue's configured timeout, not a hard-coded 30.
        let req = decode_request(r#"{"op":"claim_many","queue":"q","count":3}"#).unwrap();
        match req {
            Request::ClaimMany {
                visibility_timeout_secs,
                count,
                ..
            } => {
                assert_eq!(visibility_timeout_secs, None);
                assert_eq!(count, 3);
            }
            other => panic!("unexpected variant: {other:?}"),
        }
    }

    #[test]
    fn claim_explicit_visibility_timeout_parses() {
        let req =
            decode_request(r#"{"op":"claim","queue":"q","visibility_timeout_secs":120}"#).unwrap();
        match req {
            Request::Claim {
                visibility_timeout_secs,
                ..
            } => assert_eq!(visibility_timeout_secs, Some(120)),
            other => panic!("unexpected variant: {other:?}"),
        }
    }

    #[test]
    fn set_visibility_timeout_decodes() {
        let req =
            decode_request(r#"{"op":"set_visibility_timeout","queue":"q","secs":300}"#).unwrap();
        match req {
            Request::SetVisibilityTimeout { queue, secs } => {
                assert_eq!(queue, "q");
                assert_eq!(secs, 300);
            }
            other => panic!("unexpected variant: {other:?}"),
        }
    }

    #[test]
    fn claim_wait_secs_defaults_to_zero_and_parses_when_given() {
        let req = decode_request(r#"{"op":"claim","queue":"q"}"#).unwrap();
        match req {
            Request::Claim { wait_secs, .. } => assert_eq!(wait_secs, 0),
            other => panic!("unexpected variant: {other:?}"),
        }
        let req =
            decode_request(r#"{"op":"claim_many","queue":"q","count":2,"wait_secs":10}"#).unwrap();
        match req {
            Request::ClaimMany { wait_secs, .. } => assert_eq!(wait_secs, 10),
            other => panic!("unexpected variant: {other:?}"),
        }
    }

    #[test]
    fn claim_any_decodes_queues_and_defaults() {
        let req =
            decode_request(r#"{"op":"claim_any","queues":["urgent","default"],"wait_secs":5}"#)
                .unwrap();
        match req {
            Request::ClaimAny {
                queues,
                visibility_timeout_secs,
                wait_secs,
            } => {
                assert_eq!(queues, vec!["urgent".to_string(), "default".to_string()]);
                assert_eq!(visibility_timeout_secs, None);
                assert_eq!(wait_secs, 5);
            }
            other => panic!("unexpected variant: {other:?}"),
        }
        // The op round-trips through encode too.
        let req = Request::ClaimAny {
            queues: vec!["a".to_string()],
            visibility_timeout_secs: Some(60),
            wait_secs: 0,
        };
        let line = encode_request(&req);
        assert!(line.contains("\"op\":\"claim_any\""));
        let back = decode_request(&line).unwrap();
        assert_eq!(encode_request(&back), line);
    }

    #[test]
    fn schedule_uses_defaults_when_omitted() {
        let req = decode_request(
            r#"{"op":"schedule","queue":"q","payload":{"job":"x"},"interval_secs":60}"#,
        )
        .unwrap();
        match req {
            Request::Schedule {
                priority,
                max_attempts,
                retry_policy,
                interval_secs,
                ..
            } => {
                assert_eq!(priority, Priority::Normal);
                assert_eq!(max_attempts, 3);
                assert_eq!(retry_policy, None);
                assert_eq!(interval_secs, 60);
            }
            other => panic!("unexpected variant: {other:?}"),
        }
    }

    #[test]
    fn list_tasks_label_defaults_to_none_and_parses_when_given() {
        let req = decode_request(r#"{"op":"list_tasks","queue":"q"}"#).unwrap();
        match req {
            Request::ListTasks { label, .. } => assert_eq!(label, None),
            other => panic!("unexpected variant: {other:?}"),
        }
        let req = decode_request(r#"{"op":"list_tasks","queue":"q","label":"team-a"}"#).unwrap();
        match req {
            Request::ListTasks { label, .. } => {
                assert_eq!(label.as_deref(), Some("team-a"))
            }
            other => panic!("unexpected variant: {other:?}"),
        }
    }

    #[test]
    fn claim_defaults_to_queue_timeout_when_omitted() {
        // An omitted timeout decodes to None: the server resolves it
        // against the queue's configured timeout.
        let req = decode_request(r#"{"op":"claim","queue":"q"}"#).unwrap();
        match req {
            Request::Claim {
                visibility_timeout_secs,
                ..
            } => assert_eq!(visibility_timeout_secs, None),
            other => panic!("unexpected variant: {other:?}"),
        }
        let req = decode_request(r#"{"op":"fail","queue":"q","id":"t1"}"#).unwrap();
        match req {
            // Omitted backoff means "use the task's retry policy";
            // the default policy is a fixed 5s, so the effective
            // delay is unchanged from the old default.
            Request::Fail { backoff_secs, .. } => assert_eq!(backoff_secs, None),
            other => panic!("unexpected variant: {other:?}"),
        }
        let req =
            decode_request(r#"{"op":"fail","queue":"q","id":"t1","backoff_secs":10}"#).unwrap();
        match req {
            Request::Fail { backoff_secs, .. } => assert_eq!(backoff_secs, Some(10)),
            other => panic!("unexpected variant: {other:?}"),
        }
    }

    #[test]
    fn response_round_trip_all_variants() {
        let responses = [
            Response::Pong,
            Response::Enqueued {
                queue: "q".into(),
                id: "t1".into(),
                duplicate: false,
            },
            Response::EnqueuedMany {
                queue: "q".into(),
                ids: vec!["t1".into()],
            },
            Response::Imported {
                queue: "q".into(),
                imported: vec!["t1".into()],
                skipped: vec![BatchError {
                    id: "t2".into(),
                    message: "task t2 already exists in queue q".into(),
                }],
            },
            Response::Claimed {
                queue: "q".into(),
                task: Some(ClaimedTask {
                    task: sample_task(),
                    claim_deadline: 1234,
                    effective_priority: Priority::High,
                }),
            },
            Response::ClaimedMany {
                queue: "q".into(),
                tasks: vec![ClaimedTask {
                    task: sample_task(),
                    claim_deadline: 1234,
                    effective_priority: Priority::High,
                }],
            },
            Response::Expired {
                queue: "q".into(),
                ids: vec!["t1".into()],
            },
            Response::Claimed {
                queue: "q".into(),
                task: None,
            },
            Response::Acked {
                queue: "q".into(),
                id: "t1".into(),
                result_stored: true,
            },
            Response::Acked {
                queue: "q".into(),
                id: "t1".into(),
                result_stored: false,
            },
            Response::AckedMany {
                queue: "q".into(),
                acked: vec!["t1".into()],
                errors: vec![BatchError {
                    id: "t2".into(),
                    message: "task t2 not found".into(),
                }],
            },
            Response::TaskResult {
                queue: "q".into(),
                id: "t1".into(),
                result: Some(TaskResult::new(
                    "t1",
                    "q",
                    serde_json::json!({"rows": 42}),
                    1_700_000_000,
                    2,
                )),
            },
            Response::TaskResult {
                queue: "q".into(),
                id: "t1".into(),
                result: None,
            },
            Response::QueueStats {
                queue: "q".into(),
                stats: QueueStats::empty("q"),
            },
            Response::Dumped {
                queue: "q".into(),
                tasks: vec![sample_task()],
                total: 1,
            },
            Response::Failed {
                queue: "q".into(),
                id: "t1".into(),
                state: TaskState::Dead,
            },
            Response::FailedMany {
                queue: "q".into(),
                failed: vec![FailedOutcome {
                    id: "t1".into(),
                    state: TaskState::Queued,
                }],
                errors: vec![BatchError {
                    id: "t2".into(),
                    message: "task t2 is not claimed".into(),
                }],
            },
            Response::Status {
                queue: "q".into(),
                queued: 2,
                claimed: 1,
                delayed: 1,
                waiting: 1,
                dead: 0,
                draining: true,
                in_flight: 3,
                max_depth: Some(100),
                aging: AgingConfig::new(60, 2),
                rate_limit: RateLimit::new(10.0, 5),
                paused: true,
                visibility_timeout_secs: 120,
            },
            Response::MaxDepthSet {
                queue: "q".into(),
                max_depth: Some(100),
            },
            Response::MaxDepthSet {
                queue: "q".into(),
                max_depth: None,
            },
            Response::AgingSet {
                queue: "q".into(),
                aging: AgingConfig::new(60, 2),
            },
            Response::AgingSet {
                queue: "q".into(),
                aging: None,
            },
            Response::PausedSet {
                queue: "q".into(),
                paused: true,
            },
            Response::PausedSet {
                queue: "q".into(),
                paused: false,
            },
            Response::ShuttingDown { in_flight: 2 },
            Response::Scheduled {
                id: "sched-1".into(),
                queue: "q".into(),
                next_run_at: 1234,
            },
            Response::ScheduleCancelled {
                id: "sched-1".into(),
            },
            Response::Schedules { schedules: vec![] },
            Response::DeadTasks {
                queue: "q".into(),
                tasks: vec![sample_task()],
            },
            Response::DeadRequeued {
                queue: "q".into(),
                id: "t1".into(),
            },
            Response::DeadDiscarded {
                queue: "q".into(),
                id: "t1".into(),
            },
            Response::DeadPurged {
                queue: "q".into(),
                count: 2,
            },
            Response::QueuePurged {
                queue: "q".into(),
                live: 3,
                dead: 2,
            },
            Response::Authenticated,
            Response::Error {
                message: "boom".into(),
            },
        ];
        for resp in responses {
            let line = encode_response(&resp);
            assert!(!line.contains('\n'));
            let back = decode_response(&line).expect("round-trip");
            assert_eq!(encode_response(&back), line);
        }
    }

    #[test]
    fn enqueued_duplicate_defaults_to_false() {
        // Responses from servers that predate idempotency carry no
        // `duplicate` field; they must still decode, as a fresh enqueue.
        let resp = decode_response(r#"{"op":"enqueued","queue":"q","id":"t1"}"#).unwrap();
        match resp {
            Response::Enqueued { duplicate, .. } => assert!(!duplicate),
            other => panic!("unexpected variant: {other:?}"),
        }
    }

    #[test]
    fn status_defaults_match_old_servers() {
        // Responses from servers that predate draining carry no
        // `draining` / `in_flight` fields; they must still decode.
        let resp = decode_response(
            r#"{"op":"status","queue":"q","queued":1,"claimed":0,"delayed":0,"waiting":0,"dead":0}"#,
        )
        .unwrap();
        match resp {
            Response::Status {
                draining,
                in_flight,
                max_depth,
                aging,
                paused,
                ..
            } => {
                assert!(!draining);
                assert_eq!(in_flight, 0);
                assert_eq!(max_depth, None);
                assert_eq!(aging, None);
                assert!(!paused);
            }
            other => panic!("unexpected variant: {other:?}"),
        }
    }

    #[test]
    fn set_max_depth_decodes_with_and_without_limit() {
        let req = decode_request(r#"{"op":"set_max_depth","queue":"q","max_depth":50}"#).unwrap();
        assert!(matches!(
            req,
            Request::SetMaxDepth {
                queue,
                max_depth: Some(50)
            } if queue == "q"
        ));
        let req = decode_request(r#"{"op":"set_max_depth","queue":"q","max_depth":null}"#).unwrap();
        assert!(matches!(
            req,
            Request::SetMaxDepth {
                queue,
                max_depth: None
            } if queue == "q"
        ));
    }

    #[test]
    fn set_aging_decodes_with_and_without_config() {
        let req = decode_request(
            r#"{"op":"set_aging","queue":"q","aging":{"boost_every_secs":60,"max_boosts":2}}"#,
        )
        .unwrap();
        assert!(matches!(
            req,
            Request::SetAging {
                queue,
                aging: Some(_)
            } if queue == "q"
        ));
        let req = decode_request(r#"{"op":"set_aging","queue":"q","aging":null}"#).unwrap();
        assert!(matches!(
            req,
            Request::SetAging {
                queue,
                aging: None
            } if queue == "q"
        ));
    }

    #[test]
    fn set_rate_limit_decodes_with_and_without_config() {
        let req = decode_request(
            r#"{"op":"set_rate_limit","queue":"q","rate_limit":{"rate_per_sec":10.0,"burst":5}}"#,
        )
        .unwrap();
        assert!(matches!(
            req,
            Request::SetRateLimit {
                queue,
                rate_limit: Some(_)
            } if queue == "q"
        ));
        let req =
            decode_request(r#"{"op":"set_rate_limit","queue":"q","rate_limit":null}"#).unwrap();
        assert!(matches!(
            req,
            Request::SetRateLimit {
                queue,
                rate_limit: None
            } if queue == "q"
        ));
    }

    #[test]
    fn status_decodes_without_rate_limit_for_old_servers() {
        // Responses from servers that predate rate limiting carry no
        // `rate_limit` key; the default keeps them decodable.
        let resp = decode_response(
            r#"{"op":"status","queue":"q","queued":1,"claimed":0,"delayed":0,"waiting":0,"dead":0,"draining":false,"in_flight":0,"max_depth":null,"aging":null,"paused":false}"#,
        )
        .unwrap();
        assert!(matches!(
            resp,
            Response::Status {
                rate_limit: None,
                ..
            }
        ));
    }

    #[test]
    fn extend_claim_decodes_both_directions() {
        let req = decode_request(r#"{"op":"extend_claim","queue":"q","id":"t1","extra_secs":60}"#)
            .unwrap();
        assert!(matches!(
            req,
            Request::ExtendClaim {
                queue,
                id,
                extra_secs: 60
            } if queue == "q" && id == "t1"
        ));
        let resp = decode_response(
            r#"{"op":"claim_extended","queue":"q","id":"t1","claim_deadline":1070}"#,
        )
        .unwrap();
        match resp {
            Response::ClaimExtended {
                queue,
                id,
                claim_deadline,
            } => {
                assert_eq!(queue, "q");
                assert_eq!(id, "t1");
                assert_eq!(claim_deadline, 1070);
            }
            other => panic!("unexpected variant: {other:?}"),
        }
    }

    #[test]
    fn set_priority_decodes_both_directions() {
        let req =
            decode_request(r#"{"op":"set_priority","queue":"q","id":"t1","priority":"Critical"}"#)
                .unwrap();
        assert!(matches!(
            req,
            Request::SetPriority {
                queue,
                id,
                priority: crate::task::Priority::Critical
            } if queue == "q" && id == "t1"
        ));
        let resp = decode_response(
            r#"{"op":"priority_set","queue":"q","id":"t1","priority":"Critical","old_priority":"Normal"}"#,
        )
        .unwrap();
        match resp {
            Response::PrioritySet {
                queue,
                id,
                priority,
                old_priority,
            } => {
                assert_eq!(queue, "q");
                assert_eq!(id, "t1");
                assert_eq!(priority, crate::task::Priority::Critical);
                assert_eq!(old_priority, crate::task::Priority::Normal);
            }
            other => panic!("unexpected variant: {other:?}"),
        }
    }

    #[test]
    fn dump_decodes_with_defaults_and_import_round_trips() {
        // `limit`/`offset` default to 100/0 when omitted, like
        // `list_tasks` — a bare dump request still pages sanely.
        let req = decode_request(r#"{"op":"dump","queue":"q"}"#).unwrap();
        assert!(matches!(
            req,
            Request::Dump {
                queue,
                limit: 100,
                offset: 0
            } if queue == "q"
        ));
        let req = decode_request(
            r#"{"op":"import","queue":"q","tasks":[{"id":"t1","queue":"q","payload":null,"priority":"Normal","state":"Queued","not_before":0,"attempts":0,"max_attempts":3,"claim_deadline":0,"expires_at":0,"created_at":0}]}"#,
        )
        .unwrap();
        assert!(
            matches!(req, Request::Import { queue, tasks } if queue == "q" && tasks.len() == 1)
        );
        let resp = decode_response(
            r#"{"op":"imported","queue":"q","imported":["t1"],"skipped":[{"id":"t2","message":"task t2 already exists in queue q"}]}"#,
        )
        .unwrap();
        match resp {
            Response::Imported {
                queue,
                imported,
                skipped,
            } => {
                assert_eq!(queue, "q");
                assert_eq!(imported, vec!["t1"]);
                assert_eq!(skipped.len(), 1);
                assert_eq!(skipped[0].id, "t2");
            }
            other => panic!("unexpected variant: {other:?}"),
        }
    }

    #[test]
    fn shutdown_decodes() {
        let req = decode_request(r#"{"op":"shutdown"}"#).unwrap();
        assert!(matches!(req, Request::Shutdown));
        let resp = decode_response(r#"{"op":"shutting_down","in_flight":2}"#).unwrap();
        match resp {
            Response::ShuttingDown { in_flight } => assert_eq!(in_flight, 2),
            other => panic!("unexpected variant: {other:?}"),
        }
    }

    #[test]
    fn ack_result_and_stored_flag_default_when_omitted() {
        // Requests from clients that predate results carry no
        // `result` field; they must still decode, as a plain ack.
        let req = decode_request(r#"{"op":"ack","queue":"q","id":"t1"}"#).unwrap();
        match req {
            Request::Ack { result, .. } => assert_eq!(result, None),
            other => panic!("unexpected variant: {other:?}"),
        }
        // Responses from servers that predate results carry no
        // `result_stored` field; they must still decode, as no
        // result stored.
        let resp = decode_response(r#"{"op":"acked","queue":"q","id":"t1"}"#).unwrap();
        match resp {
            Response::Acked { result_stored, .. } => assert!(!result_stored),
            other => panic!("unexpected variant: {other:?}"),
        }
    }

    #[test]
    fn decode_rejects_garbage_and_wrong_op() {
        assert!(decode_request("not json").is_err());
        assert!(decode_request(r#"{"op":"explode","queue":"q"}"#).is_err());
        assert!(decode_request("").is_err());
    }

    #[test]
    fn decode_tolerates_trailing_newline() {
        let req = decode_request("{\"op\":\"ping\"}\n").unwrap();
        assert!(matches!(req, Request::Ping));
    }
}
