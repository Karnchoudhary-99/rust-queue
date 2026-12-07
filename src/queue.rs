//! In-memory queue store: enqueue, claim with visibility timeout,
//! acknowledge, fail with backoff, dead-lettering, requeue of expired claims,
//! task dependencies (a task is claimable only once every task it
//! depends on has finished), task results (a finished task's
//! return value, kept briefly for the producer to fetch), and
//! per-queue rate limiting (a token bucket over enqueue intake).
use crate::aging::AgingConfig;
use crate::rate_limit::{RateLimit, RateLimiter};
use crate::result::{TaskResult, MAX_STORED_RESULTS};
use crate::stats::{QueueStats, TimingStats};
use crate::task::{Priority, Task, TaskState};
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, VecDeque};

#[derive(Debug, thiserror::Error)]
pub enum QueueError {
    #[error("task {0} not found")]
    NotFound(String),
    #[error("task {0} is not claimed")]
    NotClaimed(String),
    #[error("task {0} is not queued")]
    NotQueued(String),
    #[error("task {0} already exists in queue {1}")]
    Duplicate(String, String),
    #[error("task {0} depends on unknown task {1}")]
    UnknownDependency(String, String),
    #[error("dependency cycle: {0}")]
    DependencyCycle(String),
    #[error("queue {queue} is full (limit {limit} live tasks)")]
    QueueFull { queue: String, limit: usize },
    #[error("queue {queue} is rate-limited ({rate_per_sec}/s)")]
    RateLimited { queue: String, rate_per_sec: f64 },
    #[error("invalid rate limit: {0}")]
    InvalidRateLimit(String),
    #[error("invalid aging config: {0}")]
    InvalidAging(String),
    #[error("invalid labels: {0}")]
    InvalidLabels(String),
    #[error("invalid claim extension: {0}")]
    InvalidExtension(String),
    #[error("invalid visibility timeout: {0}")]
    InvalidVisibilityTimeout(String),
}

impl From<QueueError> for String {
    fn from(e: QueueError) -> Self {
        e.to_string()
    }
}

/// The result of an idempotent enqueue (see
/// [`Queue::enqueue_idempotent`](Queue::enqueue_idempotent)): either a
/// fresh task landed, or an earlier task with the same idempotency key
/// already exists — its id is returned and nothing new is stored.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum EnqueueOutcome {
    Enqueued,
    Duplicate(String),
}

/// The longest single claim extension: 24 hours. A worker that needs
/// a lease longer than this is holding a task, not processing one —
/// split the work or raise `max_attempts` instead.
pub const MAX_CLAIM_EXTENSION_SECS: u64 = 86_400;

/// Default visibility timeout (seconds) for a claimed task: the
/// claim expires and the task becomes claimable again after this
/// long when the queue has no per-queue timeout configured (see
/// [`Queue::set_visibility_timeout`]).
pub const DEFAULT_VISIBILITY_TIMEOUT_SECS: u64 = 30;

/// Bounds for a per-queue visibility timeout: 1 second (a worker
/// that cannot finish in a second should not claim) to 24 hours
/// (a claim longer than a day is a stuck worker, not a lease).
pub const MIN_VISIBILITY_TIMEOUT_SECS: u64 = 1;
pub const MAX_VISIBILITY_TIMEOUT_SECS: u64 = 86_400;

/// `(id, message)` pairs for the ids a batch operation failed on —
/// the id and the server's reason (`task t1 not found`, `task t1 is
/// not claimed`). Shared by the batch outcomes below so the nested
/// tuple types stay readable (and under clippy's complexity limit).
pub type BatchErrors = Vec<(String, String)>;

/// The outcome of an ack batch: the ids acked (in the order given),
/// plus the per-id errors for the ones that failed.
pub type BatchAcked = (Vec<String>, BatchErrors);

/// The outcome of an import batch (see
/// [`Queue::import_tasks`](Queue::import_tasks)): the ids that
/// landed, in input order, plus the ids skipped with the server's
/// reason for each. Named like [`BatchAcked`] so the nested tuple
/// type stays readable (and under clippy's complexity limit).
pub type BatchImported = (Vec<String>, BatchErrors);

/// The outcome of a fail batch: `(id, state)` pairs for the tasks
/// failed (`Queued` for a retry, `Dead` for a dead-letter), plus the
/// per-id errors for the ones that failed to fail.
pub type BatchFailed = (Vec<(String, TaskState)>, BatchErrors);

/// The outcome of importing tasks (see
/// [`Queue::import_tasks`](Queue::import_tasks)): the ids that
/// landed, in input order, and the ids that were skipped with the
/// reason for each. Partial success is the point — a dump restored
/// into a queue that already holds some of its tasks imports the
/// rest instead of failing the whole restore.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ImportOutcome {
    pub imported: Vec<String>,
    pub skipped: BatchErrors,
}

/// A named queue plus its dead-letter queue.
#[derive(Debug, Default)]
pub struct Queue {
    name: String,
    tasks: HashMap<String, Task>,
    dead: Vec<Task>,
    /// Finished tasks' return values, by task id. Bounded: at most
    /// [`MAX_STORED_RESULTS`] are kept, oldest evicted first (see
    /// [`Queue::ack_with_result`]). A queue purge drops these too.
    results: HashMap<String, TaskResult>,
    /// Insertion order of `results` (oldest first) — the eviction
    /// order. Kept separately because a `HashMap` has no order.
    result_order: VecDeque<String>,
    /// Maximum live tasks (queued, claimed, or delayed) this queue
    /// will hold. `None` means unlimited. Dead-lettered tasks do not
    /// count: they already failed and are managed separately. See
    /// [`Queue::set_max_depth`].
    max_depth: Option<usize>,
    /// Priority-aging config for this queue. `None` (the default)
    /// means aging is off and claims follow strict base priority.
    /// See [`Queue::set_aging`].
    aging: Option<AgingConfig>,
    /// Intake rate limit for this queue. `None` (the default)
    /// means unlimited. See [`Queue::set_rate_limit`].
    rate_limit: Option<RateLimit>,
    /// Token bucket enforcing [`Queue::rate_limit`]. In-memory
    /// only: a restart refills the burst (see
    /// [`RateLimiter`](crate::rate_limit::RateLimiter)).
    limiter: RateLimiter,
    /// Whether the queue is paused: while paused, no task can be
    /// claimed (see [`Queue::next_claimable`]), but enqueues still
    /// land and in-flight work can still be acked or failed. A
    /// maintenance window, not a shutdown: producers keep
    /// submitting, workers just get nothing new until the queue is
    /// resumed. See [`Queue::set_paused`].
    paused: bool,
    /// Visibility timeout (seconds) applied to claims that do not
    /// carry an explicit per-call timeout (see
    /// [`Queue::set_visibility_timeout`]). Defaults to
    /// [`DEFAULT_VISIBILITY_TIMEOUT_SECS`].
    visibility_timeout_secs: u64,
    /// Claim start times (epoch seconds) for currently claimed
    /// tasks, by id — the start of the processing-time sample an
    /// ack records (see [`Queue::stats`]). A task claimed before a
    /// restart has no entry here: journal replay restores the claim
    /// but not its start, so its ack contributes no processing
    /// sample — documented in `docs/queue-stats.md`.
    claimed_at: HashMap<String, u64>,
    /// Lifetime counters since this process loaded the queue (see
    /// [`QueueStats`](crate::stats::QueueStats)): enqueues, claims,
    /// acks, fails, dead-letters, expiries. In-memory only — journal
    /// replay never touches them, so a restart resets them to 0.
    total_enqueued: u64,
    total_claimed: u64,
    total_acked: u64,
    total_failed: u64,
    total_dead_lettered: u64,
    total_expired: u64,
    total_cancelled: u64,
    /// Wait-time samples (created to first claim) and processing
    /// samples (claim start to ack), in whole seconds. Recorded by
    /// [`Queue::claim`] and [`Queue::ack_with_result`].
    wait_stats: TimingStats,
    processing_stats: TimingStats,
}

impl Queue {
    pub fn new(name: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            tasks: HashMap::new(),
            dead: Vec::new(),
            results: HashMap::new(),
            result_order: VecDeque::new(),
            max_depth: None,
            aging: None,
            rate_limit: None,
            limiter: RateLimiter::new(),
            paused: false,
            visibility_timeout_secs: DEFAULT_VISIBILITY_TIMEOUT_SECS,
            claimed_at: HashMap::new(),
            total_enqueued: 0,
            total_claimed: 0,
            total_acked: 0,
            total_failed: 0,
            total_dead_lettered: 0,
            total_expired: 0,
            total_cancelled: 0,
            wait_stats: TimingStats::default(),
            processing_stats: TimingStats::default(),
        }
    }

    pub fn name(&self) -> &str {
        &self.name
    }

    /// The priority-aging config, if one is set.
    pub fn aging(&self) -> Option<AgingConfig> {
        self.aging
    }

    /// Set (or clear, with `None`) the priority-aging config. Aging
    /// is per queue and takes effect on the very next claim: tasks
    /// already waiting start earning boosts from their enqueue time,
    /// not from when the config was set. A config with
    /// `boost_every_secs == 0` is rejected — it would divide by zero
    /// (see [`AgingConfig::new`]); use `None` to turn aging off.
    pub fn set_aging(&mut self, aging: Option<AgingConfig>) -> Result<(), QueueError> {
        if let Some(cfg) = aging {
            if cfg.boost_every_secs == 0 {
                return Err(QueueError::InvalidAging(
                    "boost_every_secs must be greater than 0".to_string(),
                ));
            }
        }
        self.aging = aging;
        Ok(())
    }

    /// The intake rate limit, if one is set.
    pub fn rate_limit(&self) -> Option<RateLimit> {
        self.rate_limit
    }

    /// Set (or clear, with `None`) the intake rate limit. A limit
    /// of `rate_per_sec` tasks per second on average, with bursts of
    /// up to `burst` tasks at once (see
    /// [`RateLimit`](crate::rate_limit::RateLimit)). Setting a limit
    /// refills the bucket to a full burst, so a newly limited queue
    /// starts with its whole burst available. An invalid config
    /// (rate <= 0, non-finite, or burst 0 — including one decoded
    /// from the wire, which never went through `RateLimit::new`) is
    /// rejected; use `None` to turn limiting off.
    pub fn set_rate_limit(&mut self, limit: Option<RateLimit>) -> Result<(), QueueError> {
        if let Some(cfg) = limit {
            if !cfg.is_valid() {
                return Err(QueueError::InvalidRateLimit(format!(
                    "rate_per_sec must be finite and > 0 and burst >= 1, got {}/s burst {}",
                    cfg.rate_per_sec, cfg.burst
                )));
            }
        }
        self.rate_limit = limit;
        self.limiter.set_config(limit);
        Ok(())
    }

    /// The rejection for an enqueue the bucket cannot admit.
    fn rate_limited_error(&self) -> QueueError {
        QueueError::RateLimited {
            queue: self.name.clone(),
            rate_per_sec: self.rate_limit.map(|c| c.rate_per_sec).unwrap_or(0.0),
        }
    }

    /// Whether `additional` more tasks could be admitted right now
    /// without consuming any tokens. Called by durable backends
    /// *before* journaling an enqueue (and, for the in-memory
    /// queue, by [`Queue::enqueue`](Self::enqueue) /
    /// [`Queue::enqueue_many`](Self::enqueue_many) through
    /// `admit`), so a rejected enqueue leaves no trace. Callers
    /// that replay durable records must not use this — replay
    /// inserts directly, because the journal was written when the
    /// bucket admitted the task.
    pub fn check_rate_limit(&mut self, additional: usize, now: u64) -> Result<(), QueueError> {
        if self.limiter.has_tokens(additional, now) {
            Ok(())
        } else {
            Err(self.rate_limited_error())
        }
    }

    /// Admit `additional` tasks, consuming that many tokens (or
    /// erroring, consuming nothing, when the bucket is short).
    /// With no limit this always succeeds.
    fn admit(&mut self, additional: usize, now: u64) -> Result<(), QueueError> {
        if self.limiter.try_consume(additional, now) {
            Ok(())
        } else {
            Err(self.rate_limited_error())
        }
    }

    /// The priority `task` is claimed at right now: its base priority
    /// plus every aging step it has earned by waiting since it was
    /// enqueued, capped at Critical. With aging off this is just the
    /// base priority. The task's stored priority never changes — the
    /// boost is recomputed from the wait each time.
    pub fn effective_priority(&self, task: &Task, now: u64) -> Priority {
        match self.aging {
            Some(cfg) => cfg.effective_priority(task.priority, now.saturating_sub(task.created_at)),
            None => task.priority,
        }
    }

    /// The live-task cap, if one is set.
    pub fn max_depth(&self) -> Option<usize> {
        self.max_depth
    }

    /// Whether the queue is paused: no task can be claimed while
    /// paused (see [`Queue::next_claimable`]).
    pub fn is_paused(&self) -> bool {
        self.paused
    }

    /// Pause (`true`) or resume (`false`) the queue. Pausing stops
    /// new claims only — enqueues still land, and tasks already
    /// claimed can still be acked, failed, or extended, so a worker
    /// mid-task is never stranded by a pause. Resuming makes the
    /// queued tasks claimable again immediately; nothing was lost
    /// while paused, so there is no backlog to replay. Idempotent:
    /// pausing an already-paused queue (or resuming a running one)
    /// is a no-op. Callers that persist the queue should journal
    /// the change (see [`Record::PausedSet`](crate::persist::Record::PausedSet))
    /// so a restart replays the same paused state.
    pub fn set_paused(&mut self, paused: bool) {
        self.paused = paused;
    }

    /// The visibility timeout (seconds) applied to claims that do
    /// not carry an explicit per-call timeout.
    pub fn visibility_timeout_secs(&self) -> u64 {
        self.visibility_timeout_secs
    }

    /// Set the visibility timeout (seconds) for claims that do not
    /// carry an explicit per-call timeout. A worker that neither
    /// acks nor extends within the timeout loses the claim and the
    /// task becomes claimable again, so the timeout should exceed
    /// the slowest expected task. Valid range is 1 s to 24 h
    /// ([`MAX_VISIBILITY_TIMEOUT_SECS`]); anything else is
    /// rejected, so a typo cannot silently strand work for days.
    /// Changing the timeout affects only future claims — a task
    /// already claimed keeps the deadline it was claimed with.
    /// Callers that persist the queue should journal the change
    /// (see [`Record::VisibilityTimeoutSet`](crate::persist::Record::VisibilityTimeoutSet))
    /// so a restart replays the same timeout.
    pub fn set_visibility_timeout(&mut self, secs: u64) -> Result<(), QueueError> {
        if !(MIN_VISIBILITY_TIMEOUT_SECS..=MAX_VISIBILITY_TIMEOUT_SECS).contains(&secs) {
            return Err(QueueError::InvalidVisibilityTimeout(format!(
                "visibility_timeout_secs must be {MIN_VISIBILITY_TIMEOUT_SECS}..={MAX_VISIBILITY_TIMEOUT_SECS}, got {secs}"
            )));
        }
        self.visibility_timeout_secs = secs;
        Ok(())
    }

    /// Set (or clear, with `None`) the live-task cap. The cap counts
    /// live tasks only — queued, claimed, or delayed — so a queue
    /// already over the new cap keeps working: claims, acks, and
    /// failures are unaffected, and only new enqueues are rejected
    /// until the live count drops back under the cap. Lowering the
    /// cap never drops tasks. A cap of 0 rejects every new enqueue.
    pub fn set_max_depth(&mut self, limit: Option<usize>) {
        self.max_depth = limit;
    }

    /// Live tasks: queued, claimed, and delayed (everything in the
    /// live map). Dead-lettered tasks are not live.
    pub fn live_len(&self) -> usize {
        self.tasks.len()
    }

    /// Reject the enqueue of `additional` more live tasks when it
    /// would push the live count past the cap. Called by every
    /// enqueue path *before* anything is stored (and, for the durable
    /// backend, before anything is journaled), so a rejected enqueue
    /// leaves no trace. Callers that replay durable records must not
    /// use this — replay inserts directly, because the journal was
    /// written when the cap allowed the task.
    pub fn check_capacity(&self, additional: usize) -> Result<(), QueueError> {
        if let Some(limit) = self.max_depth {
            if self.live_len() + additional > limit {
                return Err(QueueError::QueueFull {
                    queue: self.name.clone(),
                    limit,
                });
            }
        }
        Ok(())
    }

    pub fn len(&self) -> usize {
        self.tasks
            .values()
            .filter(|t| t.state == TaskState::Queued)
            .count()
    }

    /// Tasks queued but not yet claimable because their `not_before`
    /// is in the future (delayed enqueue or retry backoff).
    pub fn delayed_len(&self, now: u64) -> usize {
        self.tasks
            .values()
            .filter(|t| t.state == TaskState::Queued && t.not_before > now)
            .count()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn dead_len(&self) -> usize {
        self.dead.len()
    }

    /// Point-in-time statistics for this queue (see
    /// [`QueueStats`](crate::stats::QueueStats)). Live depth is
    /// recomputed from the tasks, so it is always exact; the
    /// lifetime counters and timing samples are accumulated in
    /// memory since this process loaded the queue. `queued` here is
    /// ready-to-claim tasks only (delayed and dep-blocked tasks are
    /// reported separately, matching `status`).
    pub fn stats(&self, now: u64) -> QueueStats {
        let delayed = self.delayed_len(now);
        let waiting = self.waiting_len(now);
        let oldest_queued_age_secs = self
            .tasks
            .values()
            .filter(|t| t.state == TaskState::Queued)
            .map(|t| now.saturating_sub(t.created_at))
            .max();
        let oldest_claimed_age_secs = self
            .claimed_at
            .values()
            .map(|start| now.saturating_sub(*start))
            .max();
        QueueStats {
            queue: self.name.clone(),
            queued: self.len() - delayed - waiting,
            claimed: self
                .tasks
                .values()
                .filter(|t| t.state == TaskState::Claimed)
                .count(),
            delayed,
            waiting,
            dead: self.dead_len(),
            results_stored: self.results_len(),
            total_enqueued: self.total_enqueued,
            total_claimed: self.total_claimed,
            total_acked: self.total_acked,
            total_failed: self.total_failed,
            total_dead_lettered: self.total_dead_lettered,
            total_expired: self.total_expired,
            total_cancelled: self.total_cancelled,
            wait: self.wait_stats,
            processing: self.processing_stats,
            oldest_queued_age_secs,
            oldest_claimed_age_secs,
            paused: self.paused,
            max_depth: self.max_depth,
            rate_limit: self.rate_limit,
        }
    }

    /// Queued tasks that cannot be claimed yet because at least one
    /// dependency is still unfinished (live or dead-lettered). Delayed
    /// tasks (`not_before` in the future) are counted as delayed, not
    /// waiting, even when they also have unmet dependencies.
    pub fn waiting_len(&self, now: u64) -> usize {
        self.tasks
            .values()
            .filter(|t| {
                t.state == TaskState::Queued && t.not_before <= now && !self.deps_satisfied(t)
            })
            .count()
    }

    /// True when every dependency of `task` has finished: the
    /// dependency is gone from the live tasks (acknowledged or
    /// expired) and from the dead-letter list (discarded). A
    /// dead-lettered dependency still blocks — requeue it to retry,
    /// or discard it to unblock the dependent. A dependency on a
    /// task that was never enqueued cannot exist: enqueue rejects
    /// unknown dependencies (see [`Queue::validate_tasks`](Self::validate_tasks)).
    pub fn deps_satisfied(&self, task: &Task) -> bool {
        task.depends_on
            .iter()
            .all(|dep| !self.tasks.contains_key(dep) && !self.dead.iter().any(|t| &t.id == dep))
    }

    /// Validate tasks before they are enqueued (or journaled): no
    /// duplicate ids (against the queue or within the batch), every
    /// dependency exists (live in the queue or in the same batch),
    /// and the dependency graph stays acyclic. This is the single
    /// validation entry point: [`Queue::enqueue`](Self::enqueue) /
    /// [`Queue::enqueue_many`](Self::enqueue_many) and
    /// [`PersistentQueue`](crate::persist::PersistentQueue) — which
    /// must validate *before* journaling, so a rejected enqueue never
    /// leaves a record a replay would choke on — all go through it.
    pub fn validate_tasks(&self, tasks: &[Task]) -> Result<(), QueueError> {
        let mut seen = std::collections::HashSet::new();
        for task in tasks {
            if self.tasks.contains_key(&task.id) || !seen.insert(task.id.clone()) {
                return Err(QueueError::Duplicate(task.id.clone(), self.name.clone()));
            }
        }
        for task in tasks {
            if let Some(reason) = task.label_error() {
                return Err(QueueError::InvalidLabels(reason));
            }
        }
        for task in tasks {
            for dep in &task.depends_on {
                if !self.tasks.contains_key(dep) && !seen.contains(dep) {
                    return Err(QueueError::UnknownDependency(task.id.clone(), dep.clone()));
                }
            }
        }
        // Dependency graph: existing tasks plus the batch, so a cycle
        // spanning the batch boundary is caught too. The existing
        // graph is acyclic by induction (every enqueue validated),
        // so any cycle must pass through a new task.
        let mut deps: HashMap<String, Vec<String>> = HashMap::new();
        for task in self.tasks.values() {
            deps.insert(task.id.clone(), task.depends_on.clone());
        }
        for task in tasks {
            deps.insert(task.id.clone(), task.depends_on.clone());
        }
        for task in tasks {
            let mut path: Vec<String> = Vec::new();
            check_acyclic(&task.id, &deps, &mut path)?;
        }
        Ok(())
    }

    /// Enqueue a task. Duplicate ids, unknown dependencies, and
    /// dependency cycles are rejected, as is any enqueue that would
    /// push the live count past the cap (see
    /// [`Queue::set_max_depth`]) or that the intake bucket cannot
    /// admit (see [`Queue::set_rate_limit`]). Validation errors win
    /// over the cap, and the cap wins over the rate limit: a
    /// duplicate id is a caller bug, and a full queue is a harder
    /// stop than a slow one. The bucket's clock is the task's
    /// `created_at` — the server stamps it on intake, so the refill
    /// follows wall time; a task stamped earlier than the last
    /// refill adds no tokens. An id that already has a stored
    /// result (from a previous task acked under the same id) has
    /// that result dropped: the new task has not finished yet, and
    /// a producer polling `get_result` while it runs must see
    /// `null`, never the previous run's result.
    pub fn enqueue(&mut self, task: Task) -> Result<(), QueueError> {
        self.validate_tasks(std::slice::from_ref(&task))?;
        self.check_capacity(1)?;
        let now = task.created_at;
        self.admit(1, now)?;
        self.drop_result(&task.id);
        self.tasks.insert(task.id.clone(), task);
        self.total_enqueued += 1;
        Ok(())
    }

    /// Insert a task with no validation and no capacity check. Only
    /// for journal replay: the record was written when the enqueue
    /// was accepted, so replay must reproduce it exactly — including
    /// a queue whose cap has since been lowered below the live count.
    /// Like [`Queue::enqueue`], a stored result for the same id is
    /// dropped: replay must agree with the live path, which drops
    /// the previous run's result when the id is reused.
    pub(crate) fn enqueue_unchecked(&mut self, task: Task) {
        self.drop_result(&task.id);
        self.tasks.insert(task.id.clone(), task);
    }

    /// Drop the stored result for `id`, if any — used when the id is
    /// reused by a new task (see [`Queue::enqueue`]). Removes the id
    /// from the eviction order too, so the order never holds ids with
    /// no result.
    fn drop_result(&mut self, id: &str) {
        if self.results.remove(id).is_some() {
            self.result_order.retain(|stored| stored != id);
        }
    }

    /// The task holding `key` in this queue, if any — live (queued,
    /// claimed, or delayed) or dead-lettered. A key is held until its
    /// task leaves the queue for good (acknowledged, expired,
    /// discarded from the dead-letter list, or purged), so a producer
    /// retry while the original is still around can never create a
    /// second copy of the same logical work. Empty keys never match
    /// (see [`Task::with_idempotency_key`](crate::task::Task::with_idempotency_key)).
    /// The lookup is a linear scan, like [`Queue::claim`](Self::claim)
    /// — fine for a queue's usual depth, and documented honestly
    /// rather than hidden behind an index that could drift.
    pub fn find_by_idempotency_key(&self, key: &str) -> Option<&Task> {
        if key.is_empty() {
            return None;
        }
        self.tasks
            .values()
            .chain(self.dead.iter())
            .find(|t| t.idempotency_key.as_deref() == Some(key))
    }

    /// Enqueue a task, deduplicating on its idempotency key: when a
    /// task carrying the same non-empty key already exists in this
    /// queue (live or dead-lettered), the existing task's id is
    /// returned as [`EnqueueOutcome::Duplicate`] and nothing new is
    /// stored — the retrying producer gets the original id back, so
    /// it can track the work it already submitted. A task with no key
    /// behaves exactly like [`Queue::enqueue`](Self::enqueue),
    /// including its duplicate-id / dependency validation; a
    /// duplicate id under a *different* key is still rejected.
    /// The key is scoped to this queue only: the same key in another
    /// queue is a different operation. A duplicate key is reported
    /// even when the queue is at its cap — or out of rate-limit
    /// tokens: the producer's retry must not fail just because the
    /// queue filled up after its first enqueue — no new task is
    /// stored, so neither the cap nor the limit is violated.
    pub fn enqueue_idempotent(&mut self, task: Task) -> Result<EnqueueOutcome, QueueError> {
        if let Some(key) = task.idempotency_key.clone() {
            if let Some(existing) = self.find_by_idempotency_key(&key) {
                return Ok(EnqueueOutcome::Duplicate(existing.id.clone()));
            }
        }
        self.enqueue(task)?;
        Ok(EnqueueOutcome::Enqueued)
    }

    /// Enqueue several tasks at once, atomically: either every task
    /// lands or none does. Rejects the whole batch when any id
    /// already exists in the queue or appears twice in the batch, so
    /// a caller can retry the batch as a unit instead of guessing
    /// which prefix got in. Dependencies may point at other tasks in
    /// the same batch, so a whole chain can be enqueued in one call.
    /// The batch is also rejected whole when it would push the live
    /// count past the cap — no partial batch ever lands — or when
    /// the bucket cannot admit all of it at once: a batch consumes
    /// one token per task, so a batch larger than the burst is
    /// rejected even when the queue is empty. The bucket's clock is
    /// the latest `created_at` in the batch.
    pub fn enqueue_many(&mut self, tasks: Vec<Task>) -> Result<(), QueueError> {
        self.validate_tasks(&tasks)?;
        self.check_capacity(tasks.len())?;
        let now = tasks.iter().map(|t| t.created_at).max().unwrap_or(0);
        self.admit(tasks.len(), now)?;
        let n = tasks.len() as u64;
        for task in tasks {
            self.drop_result(&task.id);
            self.tasks.insert(task.id.clone(), task);
        }
        self.total_enqueued += n;
        Ok(())
    }

    /// Claim up to `count` ready tasks, highest priority first (same
    /// order as repeated [`Queue::claim`](Self::claim) calls). A
    /// `count` of 0 claims nothing. Expired claims are requeued first,
    /// like `claim`.
    pub fn claim_many(
        &mut self,
        now: u64,
        visibility_timeout_secs: u64,
        count: usize,
    ) -> Vec<ClaimedTask> {
        let mut out = Vec::new();
        for _ in 0..count {
            match self.claim(now, visibility_timeout_secs) {
                Some(claimed) => out.push(claimed),
                None => break,
            }
        }
        out
    }

    /// Drop every task whose TTL has passed — queued, delayed, or
    /// claimed (a claimed task that outlives its deadline is stale
    /// work; the worker's ack would find it gone). Returns the ids
    /// removed, in no particular order. Dead-lettered tasks are
    /// untouched: they already failed and are managed separately.
    /// Callers that persist the queue should journal the returned
    /// ids (see [`Record::Expired`](crate::persist::Record::Expired))
    /// so a restart replays the same removal.
    pub fn expire(&mut self, now: u64) -> Vec<String> {
        let expired: Vec<String> = self
            .tasks
            .values()
            .filter(|t| t.is_expired(now))
            .map(|t| t.id.clone())
            .collect();
        for id in &expired {
            self.tasks.remove(id);
            self.claimed_at.remove(id);
        }
        self.total_expired += expired.len() as u64;
        expired
    }

    /// Claim the highest-priority ready task (FIFO within a priority).
    /// The claim expires `visibility_timeout_secs` seconds after `now`.
    /// Priority here is the *effective* priority: with aging on, a
    /// long-waiting low-priority task can outrank a fresh
    /// high-priority one (see [`Queue::effective_priority`]).
    pub fn claim(&mut self, now: u64, visibility_timeout_secs: u64) -> Option<ClaimedTask> {
        // Expired claims return to the queue first.
        self.requeue_expired(now);
        let id = self.next_claimable(now)?.id.clone();
        let effective_priority = self.effective_priority(self.tasks.get(&id)?, now);
        let (first_claim, wait_secs) = {
            let task = self.tasks.get_mut(&id)?;
            task.state = TaskState::Claimed;
            task.attempts += 1;
            task.claim_deadline = now + visibility_timeout_secs;
            (task.attempts == 1, now.saturating_sub(task.created_at))
        };
        // First claim only: the wait sample is created-to-first-claim,
        // so a re-claim after an expired lease or a retry does not
        // double-count one piece of work.
        if first_claim {
            self.wait_stats.record(wait_secs);
        }
        self.total_claimed += 1;
        self.claimed_at.insert(id.clone(), now);
        let task = self.tasks.get(&id)?.clone();
        let claim_deadline = task.claim_deadline;
        Some(ClaimedTask {
            task,
            claim_deadline,
            effective_priority,
        })
    }

    /// Renew a claimed task's visibility timeout: the new deadline is
    /// `now + extra_secs`, so a worker whose handler runs longer than
    /// the original timeout can keep its lease instead of losing the
    /// task to another worker mid-work. The extension is relative to
    /// `now`, not to the old deadline — extending twice in a row does
    /// not stack. `extra_secs` must be in `1..=MAX_CLAIM_EXTENSION_SECS`
    /// (24h); a longer lease is a caller bug, not a queue feature.
    /// Fails with [`QueueError::NotClaimed`] when the task is not
    /// currently claimed — including when its claim already lapsed
    /// (`claim_deadline <= now`): by then another worker may have
    /// claimed it, so the old holder must not be able to resurrect
    /// its lease. Callers that persist the queue should journal the
    /// returned deadline (see
    /// [`Record::ClaimExtended`](crate::persist::Record::ClaimExtended))
    /// so a restart replays the same extension.
    pub fn extend_claim(&mut self, id: &str, now: u64, extra_secs: u64) -> Result<u64, QueueError> {
        if extra_secs == 0 || extra_secs > MAX_CLAIM_EXTENSION_SECS {
            return Err(QueueError::InvalidExtension(format!(
                "extra_secs must be in 1..={MAX_CLAIM_EXTENSION_SECS}, got {extra_secs}"
            )));
        }
        let task = self
            .tasks
            .get_mut(id)
            .ok_or_else(|| QueueError::NotFound(id.into()))?;
        if task.state != TaskState::Claimed || task.claim_deadline <= now {
            return Err(QueueError::NotClaimed(id.into()));
        }
        task.claim_deadline = now + extra_secs;
        Ok(task.claim_deadline)
    }

    /// Change a queued task's priority, returning its old priority.
    /// The new priority takes effect on the very next claim: claims
    /// order by *effective* priority (see [`Queue::effective_priority`]),
    /// so a task bumped to Critical jumps ahead of everything still
    /// waiting, and one dropped to Low waits behind the rest. With
    /// aging on, the boost still accrues from `created_at` — the
    /// reprioritize changes the base priority only, never the wait.
    /// Only a task in state `Queued` can be reprioritized: a claimed
    /// task's order is already decided (its worker holds the lease),
    /// and a dead-lettered task is not in the live queue at all —
    /// requeue it first, then reprioritize. Fails with
    /// [`QueueError::NotFound`] for an unknown id (including a
    /// dead-lettered or acked one) and [`QueueError::NotQueued`] for
    /// a claimed task. Callers that persist the queue should journal
    /// the change (see
    /// [`Record::PriorityChanged`](crate::persist::Record::PriorityChanged))
    /// so a restart replays the same priority.
    pub fn set_priority(&mut self, id: &str, priority: Priority) -> Result<Priority, QueueError> {
        let task = self
            .tasks
            .get_mut(id)
            .ok_or_else(|| QueueError::NotFound(id.into()))?;
        if task.state != TaskState::Queued {
            return Err(QueueError::NotQueued(id.into()));
        }
        let old = task.priority;
        task.priority = priority;
        Ok(old)
    }

    /// Cancel a queued task: remove it from the queue permanently
    /// and return it. Only a task that is still `Queued` can be
    /// cancelled — a delayed task counts (it was never claimed), a
    /// task waiting on dependencies counts too. A claimed task is
    /// already being worked on, so it is rejected with
    /// [`QueueError::NotQueued`]; a dead-lettered, acked, or unknown
    /// id is [`QueueError::NotFound`] (dead tasks have their own
    /// removal, [`Queue::discard_dead`]). Cancellation is final: the
    /// task never runs, and nothing about it is kept — unlike an
    /// ack, no result is stored. The lifetime counter
    /// [`QueueStats::total_cancelled`](crate::stats::QueueStats::total_cancelled)
    /// counts it, so an operator can see how often producers
    /// withdraw work.
    pub fn cancel(&mut self, id: &str) -> Result<Task, QueueError> {
        let task = self
            .tasks
            .get(id)
            .ok_or_else(|| QueueError::NotFound(id.into()))?;
        if task.state != TaskState::Queued {
            return Err(QueueError::NotQueued(id.into()));
        }
        let task = self.tasks.remove(id).expect("task was just found");
        self.total_cancelled += 1;
        Ok(task)
    }

    /// The task [`claim`](Self::claim) would pick right now, without
    /// mutating anything. Used to journal a claim before applying it.
    /// A paused queue has no claimable task, however many are queued
    /// (see [`Queue::set_paused`]) — the tasks wait, unclaimed,
    /// until the queue is resumed.
    pub fn next_claimable(&self, now: u64) -> Option<&Task> {
        if self.paused {
            return None;
        }
        let mut best: Option<&Task> = None;
        for task in self.tasks.values() {
            if !task.is_ready(now) {
                continue;
            }
            // A task whose dependencies have not finished yet waits,
            // however high its priority is.
            if !self.deps_satisfied(task) {
                continue;
            }
            let better = match best {
                None => true,
                Some(b) => {
                    // Highest *effective* priority first (aging can
                    // lift a long-waiting task above a fresh one);
                    // FIFO by creation time within a priority; id as
                    // the final tie-break so the choice is
                    // deterministic even when created_at ties.
                    let task_prio = self.effective_priority(task, now);
                    let best_prio = self.effective_priority(b, now);
                    task_prio > best_prio
                        || (task_prio == best_prio && task.created_at < b.created_at)
                        || (task_prio == best_prio
                            && task.created_at == b.created_at
                            && task.id < b.id)
                }
            };
            if better {
                best = Some(task);
            }
        }
        best
    }

    /// Acknowledge a claimed task: it is done and removed. No result
    /// is stored — use [`Queue::ack_with_result`] when the worker
    /// produced a return value.
    pub fn ack(&mut self, id: &str) -> Result<Task, QueueError> {
        self.ack_with_result(id, None, 0)
    }

    /// Acknowledge several claimed tasks in one call, for workers
    /// that finish a batch together (a bulk insert, a page of
    /// sends). Each id is acked independently: a bad id (unknown,
    /// or not claimed) is reported in `errors` and does not stop
    /// the rest of the batch — partial success is the point of a
    /// batch, and the caller can retry just the failed ids. No
    /// result is stored for any task — use
    /// [`Queue::ack_with_result`] when a worker produced a return
    /// value. `now` is the ack time: batch acks record processing
    /// samples like single acks do. Returns `(acked, errors)`: the
    /// ids acked, in the order given, and `(id, message)` pairs for
    /// the ones that failed. Duplicate ids in the input ack once and
    /// error once (the second ack finds the task already gone).
    pub fn ack_many(&mut self, ids: &[String], now: u64) -> BatchAcked {
        let mut acked = Vec::new();
        let mut errors = Vec::new();
        for id in ids {
            match self.ack_with_result(id, None, now) {
                Ok(task) => acked.push(task.id),
                Err(e) => errors.push((id.clone(), e.to_string())),
            }
        }
        (acked, errors)
    }

    /// Acknowledge a claimed task, storing its result when one is
    /// given: the task is removed and its [`TaskResult`] is kept for
    /// later retrieval with [`Queue::result`]. At most
    /// [`MAX_STORED_RESULTS`] results are kept per queue — the 101st
    /// stored result evicts the oldest one, so a fast queue never
    /// grows the result store without bound. An ack without a result
    /// stores nothing. The stored result records `finished_at` as
    /// `now` and `attempts` as the task's final attempt count, so a
    /// producer can tell how many tries a result cost.
    pub fn ack_with_result(
        &mut self,
        id: &str,
        result: Option<serde_json::Value>,
        now: u64,
    ) -> Result<Task, QueueError> {
        let task = self
            .tasks
            .get(id)
            .ok_or_else(|| QueueError::NotFound(id.into()))?;
        if task.state != TaskState::Claimed {
            return Err(QueueError::NotClaimed(id.into()));
        }
        let task = self.tasks.remove(id).unwrap();
        // The processing sample is claim-start to ack. `now == 0`
        // means the caller has no clock (the plain `ack` path): no
        // sample is recorded rather than a bogus zero-length one.
        // A claim made before a restart has no recorded start and
        // likewise contributes no sample.
        if let Some(start) = self.claimed_at.remove(id) {
            if now > 0 {
                self.processing_stats.record(now.saturating_sub(start));
            }
        }
        self.total_acked += 1;
        if let Some(result) = result {
            self.store_result(TaskResult::new(
                task.id.clone(),
                task.queue.clone(),
                result,
                now,
                task.attempts,
            ));
        }
        Ok(task)
    }

    /// Store one result, evicting the oldest stored result when the
    /// queue already holds [`MAX_STORED_RESULTS`]. Storing a result
    /// for an id that already has one replaces it in place — the
    /// order keeps its first position, so eviction stays by first
    /// storage, not by update.
    fn store_result(&mut self, result: TaskResult) {
        if !self.results.contains_key(&result.id) {
            self.result_order.push_back(result.id.clone());
        }
        self.results.insert(result.id.clone(), result);
        while self.result_order.len() > MAX_STORED_RESULTS {
            if let Some(oldest) = self.result_order.pop_front() {
                self.results.remove(&oldest);
            }
        }
    }

    /// The stored result for a finished task, if the task was acked
    /// with one and the result has not been evicted (or purged).
    /// `None` covers all three unknowns the same way: never acked
    /// with a result, acked without one, or already evicted.
    pub fn result(&self, id: &str) -> Option<&TaskResult> {
        self.results.get(id)
    }

    /// How many results are currently stored.
    pub fn results_len(&self) -> usize {
        self.results.len()
    }

    /// Stored results, oldest first (insertion order, not id order).
    pub fn stored_results(&self) -> Vec<TaskResult> {
        self.result_order
            .iter()
            .filter_map(|id| self.results.get(id))
            .cloned()
            .collect()
    }

    /// Fail a claimed task: retry with backoff, or dead-letter it.
    pub fn fail(&mut self, id: &str, now: u64, backoff_secs: u64) -> Result<TaskState, QueueError> {
        let task = self
            .tasks
            .get_mut(id)
            .ok_or_else(|| QueueError::NotFound(id.into()))?;
        if task.state != TaskState::Claimed {
            return Err(QueueError::NotClaimed(id.into()));
        }
        let state = if task.attempts >= task.max_attempts {
            task.state = TaskState::Dead;
            let dead = self.tasks.remove(id).unwrap();
            self.dead.push(dead);
            TaskState::Dead
        } else {
            task.state = TaskState::Queued;
            task.not_before = now + backoff_secs;
            task.claim_deadline = 0;
            TaskState::Queued
        };
        // The claim is over either way — a retry re-records its
        // start on the next claim, a dead-letter never acks.
        self.claimed_at.remove(id);
        self.total_failed += 1;
        if state == TaskState::Dead {
            self.total_dead_lettered += 1;
        }
        Ok(state)
    }

    /// Fail a claimed task using the task's own retry policy for the
    /// backoff: the delay is evaluated from `attempts` (already
    /// incremented by the claim), so an exponential policy grows
    /// across retries. An explicit backoff (see [`Queue::fail`])
    /// always wins when the caller passes one; this is the default
    /// when it does not. Dead-lettering at `max_attempts` is
    /// unchanged.
    pub fn fail_with_policy(&mut self, id: &str, now: u64) -> Result<TaskState, QueueError> {
        let backoff_secs = {
            let task = self
                .tasks
                .get(id)
                .ok_or_else(|| QueueError::NotFound(id.into()))?;
            if task.state != TaskState::Claimed {
                return Err(QueueError::NotClaimed(id.into()));
            }
            task.retry_policy
                .delay_for_attempt(task.attempts, crate::retry::seed_for(&task.id))
        };
        self.fail(id, now, backoff_secs)
    }

    /// Fail several claimed tasks in one call, each with its own
    /// retry policy (see [`Queue::fail_with_policy`]). Like
    /// [`Queue::ack_many`], each id is handled independently: a bad
    /// id is reported in `errors` and does not stop the rest.
    /// Returns `(failed, errors)`: `(id, state)` pairs for the
    /// tasks failed — `state` is `Queued` for a retry and `Dead`
    /// for a dead-letter — and `(id, message)` pairs for the ones
    /// that failed to fail.
    pub fn fail_many(&mut self, ids: &[String], now: u64) -> BatchFailed {
        let mut failed = Vec::new();
        let mut errors = Vec::new();
        for id in ids {
            match self.fail_with_policy(id, now) {
                Ok(state) => failed.push((id.clone(), state)),
                Err(e) => errors.push((id.clone(), e.to_string())),
            }
        }
        (failed, errors)
    }

    /// Return expired claims to the queued state.
    pub fn requeue_expired(&mut self, now: u64) -> usize {
        let mut n = 0;
        let mut lapsed: Vec<String> = Vec::new();
        for task in self.tasks.values_mut() {
            if task.state == TaskState::Claimed && task.claim_deadline <= now {
                task.state = TaskState::Queued;
                task.claim_deadline = 0;
                lapsed.push(task.id.clone());
                n += 1;
            }
        }
        // The lapsed claims ended without an ack, so their
        // processing samples never happen; the next claim starts a
        // fresh one.
        for id in lapsed {
            self.claimed_at.remove(&id);
        }
        n
    }

    pub fn get(&self, id: &str) -> Option<&Task> {
        self.tasks.get(id)
    }

    pub fn dead_tasks(&self) -> &[Task] {
        &self.dead
    }

    /// List tasks for inspection, oldest first. `state` filters by
    /// lifecycle state (`None` = every task, live and
    /// dead-lettered); `label` filters by one label (`None` = every
    /// task, whatever its labels); `limit`/`offset` paginate the
    /// filtered list. Returns `(page, total)`: the page of tasks
    /// and the filtered count before pagination, so callers can page
    /// through a big queue. A `Done` filter always finds nothing:
    /// acked tasks leave the queue (see [`Queue::result`] for
    /// finished tasks). Ordering is deterministic — `(created_at,
    /// id)` — so pages are stable while the queue is unchanged.
    pub fn list_tasks(
        &self,
        state: Option<TaskState>,
        label: Option<&str>,
        limit: usize,
        offset: usize,
    ) -> (Vec<Task>, usize) {
        let mut all: Vec<&Task> = self
            .tasks
            .values()
            .chain(self.dead.iter())
            .filter(|t| state.is_none_or(|s| t.state == s))
            .filter(|t| label.is_none_or(|l| t.labels.iter().any(|x| x == l)))
            .collect();
        all.sort_by_key(|t| (t.created_at, t.id.clone()));
        let total = all.len();
        let page = all.into_iter().skip(offset).take(limit).cloned().collect();
        (page, total)
    }

    /// One task by id, live or dead-lettered. `None` when the id is
    /// unknown — or when the task was acked and has left the queue.
    pub fn get_task(&self, id: &str) -> Option<Task> {
        self.tasks
            .get(id)
            .cloned()
            .or_else(|| self.dead.iter().find(|t| t.id == id).cloned())
    }

    /// Export every task in the queue — live (queued, claimed,
    /// delayed) and dead-lettered — oldest first, in the same
    /// `(created_at, id)` order as [`Queue::list_tasks`]. The
    /// result is a plain `Vec<Task>`, so it serializes straight to
    /// a JSON array: that array is the dump format
    /// [`Queue::import_tasks`] reads back. Claimed tasks export
    /// with their `Claimed` state, but an import restores them as
    /// `Queued` — a claim is a lease held by a worker that is gone,
    /// so it must not survive a restore. Acked tasks export
    /// nothing: they have left the queue (see [`Queue::result`]).
    pub fn dump(&self) -> Vec<Task> {
        self.list_tasks(None, None, usize::MAX, 0).0
    }

    /// Restore tasks previously exported by [`Queue::dump`] (or
    /// built the same way): live tasks land in the live map,
    /// dead-lettered tasks land back in the dead-letter list with
    /// their attempt counts intact, so they can be requeued or
    /// discarded with the usual dead-letter ops. Each task is
    /// judged on its own — a bad one is skipped with a reason in
    /// [`ImportOutcome::skipped`](ImportOutcome::skipped), never
    /// failing the whole import:
    ///
    /// - a duplicate id (live or dead-lettered, or twice in the
    ///   batch — first occurrence wins) or a held idempotency key
    ///   is skipped: the queue already has that work;
    /// - an expired task (`expires_at` already passed) is skipped:
    ///   it could never be claimed again anyway;
    /// - a task with invalid labels (more than [`MAX_LABELS`](crate::task::MAX_LABELS),
    ///   or a label longer than [`MAX_LABEL_LEN`](crate::task::MAX_LABEL_LEN)) is skipped:
    ///   the queue would reject it on enqueue too;
    /// - a task in state `Done` is skipped: finished work is not a
    ///   task, and re-running it would be a surprise;
    /// - a task whose dependency is unknown — not in the queue and
    ///   not in the batch — is skipped, and a task whose
    ///   dependency was itself skipped is skipped too, until the
    ///   set is consistent;
    /// - a task in a dependency cycle is skipped, breaking the
    ///   cycle for the rest of the batch;
    /// - once the live-task cap is reached, further live tasks are
    ///   skipped as full (dead-lettered tasks never count toward
    ///   the cap, like everywhere else).
    ///
    /// Imported tasks are stamped with this queue's name, and a
    /// claimed task comes back `Queued` with its claim deadline
    /// cleared. An id that has a stored result from a previous run
    /// has that result dropped, like a fresh enqueue. Importing
    /// consumes no rate-limit tokens: it is a bulk admin restore,
    /// not producer intake, and the bucket's clock is the tasks'
    /// own `created_at` anyway.
    pub fn import_tasks(&mut self, tasks: Vec<Task>, now: u64) -> ImportOutcome {
        let (landing, skipped) = self.import_plan(&tasks, now);
        let imported = self.insert_planned(landing);
        ImportOutcome { imported, skipped }
    }

    /// Decide what an import of `tasks` would land, without
    /// changing anything: the normalized tasks that would be
    /// inserted, and the per-task skips with reasons (see
    /// [`Queue::import_tasks`]). The durable backend plans first
    /// so it can journal exactly the landing set before applying
    /// it — a rejected or skipped task must never leave a record
    /// a replay would choke on.
    pub(crate) fn import_plan(&self, tasks: &[Task], now: u64) -> (Vec<Task>, BatchErrors) {
        let mut skipped: BatchErrors = Vec::new();
        // Pass 1: per-task admissibility, in input order. A task
        // that fails here can never land, whatever the rest of the
        // batch does.
        let mut candidates: Vec<Task> = Vec::new();
        let mut seen_ids: std::collections::HashSet<String> = std::collections::HashSet::new();
        let mut seen_keys: std::collections::HashSet<String> = std::collections::HashSet::new();
        for mut task in tasks.iter().cloned() {
            let id = task.id.clone();
            if task.state == TaskState::Done {
                skipped.push((id, "done tasks cannot be imported".to_string()));
                continue;
            }
            if task.is_expired(now) {
                skipped.push((id, "task is expired".to_string()));
                continue;
            }
            if let Some(reason) = task.label_error() {
                skipped.push((id, reason));
                continue;
            }
            if self.tasks.contains_key(&id)
                || self.dead.iter().any(|t| t.id == id)
                || !seen_ids.insert(id.clone())
            {
                skipped.push((
                    id.clone(),
                    QueueError::Duplicate(id, self.name.clone()).to_string(),
                ));
                continue;
            }
            if let Some(key) = task.idempotency_key.clone() {
                if self.find_by_idempotency_key(&key).is_some() || !seen_keys.insert(key.clone()) {
                    skipped.push((id, format!("idempotency key {key} already held")));
                    continue;
                }
            }
            // Normalize: the task belongs to this queue now, and a
            // claim is a lease held by a worker that is gone.
            task.queue = self.name.clone();
            if task.state == TaskState::Claimed {
                task.state = TaskState::Queued;
                task.claim_deadline = 0;
            }
            candidates.push(task);
        }
        // Passes 2 and 3 run together until both are stable: a
        // task skipped for a cycle can strand a dependent (its
        // dependency just vanished), and a task skipped for an
        // unknown dependency can break a cycle for the rest.
        loop {
            // Pass 2: every dependency must resolve to a task
            // already here or to another candidate — and a
            // candidate skipped here can strand a dependent, so
            // repeat until the set is consistent.
            loop {
                let available: std::collections::HashSet<String> = self
                    .tasks
                    .keys()
                    .cloned()
                    .chain(self.dead.iter().map(|t| t.id.clone()))
                    .chain(candidates.iter().map(|t| t.id.clone()))
                    .collect();
                let mut next = Vec::new();
                let mut dropped_any = false;
                for task in candidates {
                    match task
                        .depends_on
                        .iter()
                        .find(|dep| !available.contains(dep.as_str()))
                    {
                        Some(missing) => {
                            skipped.push((
                                task.id.clone(),
                                QueueError::UnknownDependency(task.id.clone(), missing.clone())
                                    .to_string(),
                            ));
                            dropped_any = true;
                        }
                        None => next.push(task),
                    }
                }
                candidates = next;
                if !dropped_any {
                    break;
                }
            }
            // Pass 3: the combined graph (existing live tasks plus
            // the batch) must stay acyclic. A cycle is broken by
            // skipping the task the check started from; if anything
            // was dropped, pass 2 runs again for the dependents it
            // may have stranded.
            let mut deps: std::collections::HashMap<String, Vec<String>> =
                std::collections::HashMap::new();
            for task in self.tasks.values() {
                deps.insert(task.id.clone(), task.depends_on.clone());
            }
            for task in &candidates {
                deps.insert(task.id.clone(), task.depends_on.clone());
            }
            let mut next = Vec::new();
            let mut dropped_any = false;
            for task in candidates {
                let mut path = Vec::new();
                match check_acyclic(&task.id, &deps, &mut path) {
                    Ok(()) => next.push(task),
                    Err(e) => {
                        skipped.push((task.id.clone(), e.to_string()));
                        dropped_any = true;
                    }
                }
            }
            candidates = next;
            if !dropped_any {
                break;
            }
        }
        // Pass 4: the live-task cap admits only so many live tasks;
        // the earliest in the batch win, the rest are skipped.
        // Dead-lettered tasks never count toward the cap.
        let allowed_live = match self.max_depth {
            Some(limit) => limit.saturating_sub(self.live_len()),
            None => usize::MAX,
        };
        let mut live_seen = 0;
        let mut landing: Vec<Task> = Vec::new();
        for task in candidates {
            if task.state == TaskState::Dead {
                landing.push(task);
            } else if live_seen < allowed_live {
                live_seen += 1;
                landing.push(task);
            } else {
                skipped.push((
                    task.id.clone(),
                    QueueError::QueueFull {
                        queue: self.name.clone(),
                        limit: self.max_depth.unwrap_or(0),
                    }
                    .to_string(),
                ));
            }
        }
        (landing, skipped)
    }

    /// Insert tasks already planned by [`Queue::import_plan`]:
    /// live tasks into the live map, dead-lettered tasks back into
    /// the dead list, dropping a stored result for any reused id.
    /// Live tasks count toward the lifetime enqueue total, like a
    /// fresh enqueue. Returns the inserted ids, in order.
    pub(crate) fn insert_planned(&mut self, tasks: Vec<Task>) -> Vec<String> {
        let mut ids = Vec::new();
        let mut live_imported = 0u64;
        for task in tasks {
            let id = task.id.clone();
            if task.state == TaskState::Dead {
                self.dead.push(task);
            } else {
                self.drop_result(&id);
                self.tasks.insert(id.clone(), task);
                live_imported += 1;
            }
            ids.push(id);
        }
        self.total_enqueued += live_imported;
        ids
    }

    /// Insert normalized tasks with no validation and no capacity
    /// check. Only for journal replay: the record was written when
    /// the import was accepted, so replay must reproduce it exactly
    /// — including a queue whose cap has since been lowered below
    /// the live count. Like [`Queue::enqueue_unchecked`], a stored
    /// result for a reused id is dropped, and the lifetime totals
    /// are untouched (they count what happened since this process
    /// loaded the queue).
    pub(crate) fn import_unchecked(&mut self, tasks: Vec<Task>) {
        for task in tasks {
            if task.state == TaskState::Dead {
                self.dead.push(task);
            } else {
                self.drop_result(&task.id);
                self.tasks.insert(task.id.clone(), task);
            }
        }
    }

    /// Move a dead-lettered task back to the queue for another round
    /// of attempts. The retry budget resets (`attempts` back to 0,
    /// `max_attempts` kept), so the task gets a full fresh set of
    /// tries; it is claimable immediately. Fails when the id is not
    /// dead-lettered, or when a live task has since reused the id
    /// (the dead copy is left untouched in that case). A requeue
    /// counts as a new live task, so it is also rejected when the
    /// queue is already at its cap — requeueing into a full queue
    /// would just move the overload around.
    pub fn requeue_dead(&mut self, id: &str) -> Result<Task, QueueError> {
        if self.tasks.contains_key(id) {
            return Err(QueueError::Duplicate(id.into(), self.name.clone()));
        }
        let pos = self
            .dead
            .iter()
            .position(|t| t.id == id)
            .ok_or_else(|| QueueError::NotFound(id.into()))?;
        self.check_capacity(1)?;
        let task = self.dead.remove(pos).reset_for_requeue();
        self.tasks.insert(task.id.clone(), task.clone());
        // The task re-enters the live queue, so it counts as an
        // enqueue for the lifetime total (its first enqueue counted
        // too — totals count entries, not unique ids).
        self.total_enqueued += 1;
        Ok(task)
    }

    /// Drop one dead-lettered task permanently. Fails when the id is
    /// not dead-lettered.
    pub fn discard_dead(&mut self, id: &str) -> Result<Task, QueueError> {
        let pos = self
            .dead
            .iter()
            .position(|t| t.id == id)
            .ok_or_else(|| QueueError::NotFound(id.into()))?;
        Ok(self.dead.remove(pos))
    }

    /// Drop every dead-lettered task. Returns how many were dropped;
    /// live tasks are untouched.
    pub fn purge_dead(&mut self) -> usize {
        let n = self.dead.len();
        self.dead.clear();
        n
    }

    /// Drop every task in the queue — queued, claimed, delayed, and
    /// dead-lettered — plus every stored result. Returns
    /// `(live_removed, dead_removed)`.
    pub fn purge(&mut self) -> (usize, usize) {
        let live = self.tasks.len();
        let dead = self.dead.len();
        self.tasks.clear();
        self.dead.clear();
        self.results.clear();
        self.result_order.clear();
        self.claimed_at.clear();
        // Lifetime totals are deliberately NOT reset: they count
        // what happened since the queue was loaded, and a purge is
        // an event in that history, not a fresh start.
        (live, dead)
    }

    /// All live tasks (queued, claimed, or delayed).
    pub fn tasks(&self) -> impl Iterator<Item = &Task> {
        self.tasks.values()
    }

    /// Rebuild a queue from a snapshot, restoring its tasks,
    /// dead-letter list, stored results, cap, aging config, rate
    /// limit, and paused state. Results arrive in storage order
    /// (oldest first), which becomes the eviction order again. The
    /// token bucket starts full: a restored queue's whole burst is
    /// available immediately (see
    /// [`RateLimiter`](crate::rate_limit::RateLimiter)).
    pub fn restore(snap: crate::persist::Snapshot) -> Self {
        let mut result_order = VecDeque::new();
        let mut result_map = HashMap::new();
        for result in snap.results {
            // A snapshot never holds two results for one id, but
            // guard anyway: the first copy wins the order, the last
            // copy wins the value — same rule as `store_result`.
            if !result_map.contains_key(&result.id) {
                result_order.push_back(result.id.clone());
            }
            result_map.insert(result.id.clone(), result);
        }
        let mut limiter = RateLimiter::new();
        limiter.set_config(snap.rate_limit);
        Self {
            name: snap.queue,
            tasks: snap.tasks.into_iter().map(|t| (t.id.clone(), t)).collect(),
            dead: snap.dead,
            results: result_map,
            result_order,
            max_depth: snap.max_depth,
            aging: snap.aging,
            rate_limit: snap.rate_limit,
            limiter,
            paused: snap.paused,
            visibility_timeout_secs: snap.visibility_timeout_secs,
            // A restored queue starts with fresh stats: the
            // snapshot carries no counters or claim starts, so the
            // totals count what happens after the restore, and a
            // task claimed before the snapshot contributes no
            // processing sample when it acks.
            claimed_at: HashMap::new(),
            total_enqueued: 0,
            total_claimed: 0,
            total_acked: 0,
            total_failed: 0,
            total_dead_lettered: 0,
            total_expired: 0,
            total_cancelled: 0,
            wait_stats: TimingStats::default(),
            processing_stats: TimingStats::default(),
        }
    }

    /// Apply one journal [`Record`](crate::persist::Record) to this queue.
    /// This is the reducer used when replaying a journal: every record
    /// produced by [`PersistentQueue`](crate::persist::PersistentQueue)
    /// round-trips through here.
    pub fn apply_record(&mut self, record: &crate::persist::Record) -> Result<(), QueueError> {
        use crate::persist::Record;
        match record {
            // Replay inserts directly, bypassing validation and the
            // capacity cap: the record was written when the enqueue
            // was accepted, so replay must reproduce it exactly.
            Record::Enqueued { task } => {
                self.enqueue_unchecked(task.clone());
                Ok(())
            }
            Record::Claimed {
                id,
                attempts,
                claim_deadline,
            } => {
                let task = self
                    .tasks
                    .get_mut(id)
                    .ok_or_else(|| QueueError::NotFound(id.clone()))?;
                task.state = TaskState::Claimed;
                task.attempts = *attempts;
                task.claim_deadline = *claim_deadline;
                Ok(())
            }
            Record::ClaimExtended { id, claim_deadline } => {
                let task = self
                    .tasks
                    .get_mut(id)
                    .ok_or_else(|| QueueError::NotFound(id.clone()))?;
                if task.state != TaskState::Claimed {
                    return Err(QueueError::NotClaimed(id.clone()));
                }
                task.claim_deadline = *claim_deadline;
                Ok(())
            }
            Record::PriorityChanged { id, priority } => {
                // Replay just sets the field: at this point in the
                // journal the task was queued (a reprioritize is
                // rejected for claimed tasks), and the priority is
                // data, not order — setting it even if the task has
                // since been claimed can never resurrect work.
                let task = self
                    .tasks
                    .get_mut(id)
                    .ok_or_else(|| QueueError::NotFound(id.clone()))?;
                task.priority = *priority;
                Ok(())
            }
            Record::Imported { tasks } => {
                // Replay inserts directly, bypassing validation and
                // the capacity cap: the record holds only the tasks
                // that actually landed when the import was accepted,
                // already normalized (claimed back to queued), so
                // replay must reproduce them exactly.
                self.import_unchecked(tasks.clone());
                Ok(())
            }
            Record::Acked { id, result } => {
                let task = self
                    .tasks
                    .get(id)
                    .ok_or_else(|| QueueError::NotFound(id.clone()))?;
                if task.state != TaskState::Claimed {
                    return Err(QueueError::NotClaimed(id.clone()));
                }
                self.tasks.remove(id);
                // Replay never touches the stats counters (they are
                // in-memory since load), but the claim-start map must
                // stay consistent with the live tasks.
                self.claimed_at.remove(id);
                // A journal line written before results existed
                // carries no `result` — the ack still replays, it
                // just stores nothing.
                if let Some(result) = result {
                    self.store_result(result.clone());
                }
                Ok(())
            }
            Record::Failed {
                id,
                state,
                not_before,
            } => {
                let task = self
                    .tasks
                    .get_mut(id)
                    .ok_or_else(|| QueueError::NotFound(id.clone()))?;
                if task.state != TaskState::Claimed {
                    return Err(QueueError::NotClaimed(id.clone()));
                }
                if *state == TaskState::Dead {
                    task.state = TaskState::Dead;
                    let dead = self.tasks.remove(id).unwrap();
                    self.dead.push(dead);
                } else {
                    task.state = TaskState::Queued;
                    task.not_before = *not_before;
                    task.claim_deadline = 0;
                }
                self.claimed_at.remove(id);
                Ok(())
            }
            Record::DeadRequeued { task } => {
                let pos = self
                    .dead
                    .iter()
                    .position(|t| t.id == task.id)
                    .ok_or_else(|| QueueError::NotFound(task.id.clone()))?;
                if self.tasks.contains_key(&task.id) {
                    return Err(QueueError::Duplicate(task.id.clone(), self.name.clone()));
                }
                self.dead.remove(pos);
                self.tasks.insert(task.id.clone(), task.clone());
                Ok(())
            }
            Record::DeadDiscarded { id } => {
                let pos = self
                    .dead
                    .iter()
                    .position(|t| t.id == *id)
                    .ok_or_else(|| QueueError::NotFound(id.clone()))?;
                self.dead.remove(pos);
                Ok(())
            }
            Record::Cancelled { id } => {
                // Replay removes the task from the live map: it was
                // queued when the record was written, so it is there
                // (and still Queued — nothing else could have moved
                // it between the enqueue and the cancel records).
                self.tasks
                    .remove(id)
                    .ok_or_else(|| QueueError::NotFound(id.clone()))?;
                Ok(())
            }
            Record::DeadPurged => {
                self.dead.clear();
                Ok(())
            }
            Record::Expired { ids } => {
                // Ids already gone (acked between sweep and replay)
                // are skipped, never an error.
                for id in ids {
                    self.tasks.remove(id);
                    self.claimed_at.remove(id);
                }
                Ok(())
            }
            Record::Purged => {
                self.tasks.clear();
                self.dead.clear();
                self.results.clear();
                self.result_order.clear();
                self.claimed_at.clear();
                Ok(())
            }
            Record::MaxDepthSet { limit } => {
                self.max_depth = *limit;
                Ok(())
            }
            Record::AgingSet { aging } => {
                self.set_aging(*aging)?;
                Ok(())
            }
            Record::RateLimitSet { rate_limit } => {
                self.set_rate_limit(*rate_limit)?;
                Ok(())
            }
            Record::PausedSet { paused } => {
                self.paused = *paused;
                Ok(())
            }
            Record::VisibilityTimeoutSet { secs } => {
                self.set_visibility_timeout(*secs)?;
                Ok(())
            }
        }
    }
}

/// Depth-first cycle check over a dependency graph (`id -> its
/// dependencies`). `path` is the current DFS stack; revisiting a node
/// already on it means the graph has a cycle, reported as
/// `a -> b -> a`.
fn check_acyclic(
    id: &str,
    deps: &HashMap<String, Vec<String>>,
    path: &mut Vec<String>,
) -> Result<(), QueueError> {
    if path.iter().any(|p| p == id) {
        let mut cycle: Vec<String> = path
            .iter()
            .skip_while(|p| p.as_str() != id)
            .cloned()
            .collect();
        cycle.push(id.to_string());
        return Err(QueueError::DependencyCycle(cycle.join(" -> ")));
    }
    path.push(id.to_string());
    if let Some(next) = deps.get(id) {
        for dep in next {
            check_acyclic(dep, deps, path)?;
        }
    }
    path.pop();
    Ok(())
}

/// A task handed to a worker, with its claim deadline.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ClaimedTask {
    pub task: Task,
    pub claim_deadline: u64,
    /// The priority the task was actually claimed at: its base
    /// priority plus any aging steps earned by waiting (see
    /// [`Queue::effective_priority`]). Equals the base priority when
    /// aging is off. Defaults to `Normal` for responses from older
    /// servers, which never aged — new servers always set it.
    #[serde(default)]
    pub effective_priority: Priority,
}
