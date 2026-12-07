//! A uniform store interface over the two queue backends.
//!
//! The TCP server must work the same whether the queue lives only in
//! memory ([`Queue`](crate::queue::Queue)) or is journaled to disk
//! ([`PersistentQueue`](crate::persist::PersistentQueue)). This trait is
//! the seam: the server talks to `dyn QueueStore` and never learns which
//! backend a queue uses.
use crate::aging::AgingConfig;
use crate::persist::{PersistError, PersistentQueue};
use crate::queue::{BatchAcked, BatchFailed, ClaimedTask, EnqueueOutcome, Queue, QueueError};
use crate::rate_limit::RateLimit;
use crate::result::TaskResult;
use crate::stats::QueueStats;
use crate::task::{Priority, Task, TaskState};

/// Per-queue depth snapshot: `(queued, claimed, delayed, waiting, dead)`.
pub type QueueCounts = (usize, usize, usize, usize, usize);

/// What can go wrong inside a store operation.
#[derive(Debug, thiserror::Error)]
pub enum StoreError {
    #[error("{0}")]
    Queue(#[from] QueueError),
    #[error("{0}")]
    Persist(#[from] PersistError),
}

impl StoreError {
    /// True when this error is a capacity rejection — the queue was
    /// at its cap. The durable backend wraps the queue error in a
    /// [`PersistError`], so both shapes have to be recognised; the
    /// server uses this to count rejections separately from generic
    /// errors.
    pub fn is_queue_full(&self) -> bool {
        matches!(
            self,
            StoreError::Queue(QueueError::QueueFull { .. })
                | StoreError::Persist(PersistError::Queue(QueueError::QueueFull { .. }))
        )
    }

    /// True when this error is a rate-limit rejection — the queue's
    /// intake bucket was empty. Like [`StoreError::is_queue_full`],
    /// both the direct and the durable-wrapped shapes count, so the
    /// server can count rate-limited enqueues separately from
    /// generic errors.
    pub fn is_rate_limited(&self) -> bool {
        matches!(
            self,
            StoreError::Queue(QueueError::RateLimited { .. })
                | StoreError::Persist(PersistError::Queue(QueueError::RateLimited { .. }))
        )
    }
}

/// A named queue that can enqueue, claim, ack, and fail tasks.
pub trait QueueStore: Send {
    fn name(&self) -> &str;

    fn enqueue(&mut self, task: Task) -> Result<(), StoreError>;

    /// Idempotent enqueue: returns [`EnqueueOutcome`] — `Enqueued`
    /// for a fresh task, `Duplicate(id)` when a task with the same
    /// idempotency key already exists (nothing new is stored). See
    /// [`Queue::enqueue_idempotent`](crate::queue::Queue::enqueue_idempotent).
    fn enqueue_idempotent(&mut self, task: Task) -> Result<EnqueueOutcome, StoreError>;

    /// Enqueue several tasks atomically (all or none).
    fn enqueue_many(&mut self, tasks: Vec<Task>) -> Result<(), StoreError>;

    fn claim(
        &mut self,
        now: u64,
        visibility_timeout_secs: u64,
    ) -> Result<Option<ClaimedTask>, StoreError>;

    /// Claim up to `count` ready tasks, highest priority first.
    fn claim_many(
        &mut self,
        now: u64,
        visibility_timeout_secs: u64,
        count: usize,
    ) -> Result<Vec<ClaimedTask>, StoreError>;

    /// Drop every task whose TTL has passed. Returns the ids removed.
    fn expire(&mut self, now: u64) -> Result<Vec<String>, StoreError>;

    fn ack(&mut self, id: &str) -> Result<Task, StoreError>;

    /// Acknowledge a claimed task, storing its result when one is
    /// given (see [`Queue::ack_with_result`](crate::queue::Queue::ack_with_result)).
    /// Durable backends journal the result, so it survives a restart.
    fn ack_with_result(
        &mut self,
        id: &str,
        result: Option<serde_json::Value>,
        now: u64,
    ) -> Result<Task, StoreError>;

    /// Acknowledge several claimed tasks at once (see
    /// [`Queue::ack_many`](crate::queue::Queue::ack_many)). Returns
    /// `(acked, errors)`: the ids acked, and `(id, message)` pairs
    /// for the ones that failed. `now` is the ack time: batch acks
    /// record processing samples like single acks do. A journal
    /// failure part-way through leaves the earlier acks applied
    /// (durable backends) and returns the error.
    fn ack_many(&mut self, ids: &[String], now: u64) -> Result<BatchAcked, StoreError>;

    /// Fail several claimed tasks at once, each with its own retry
    /// policy (see [`Queue::fail_many`](crate::queue::Queue::fail_many)).
    /// Returns `(failed, errors)`: `(id, state)` pairs for the
    /// tasks failed, and `(id, message)` pairs for the ones that
    /// failed to fail.
    fn fail_many(&mut self, ids: &[String], now: u64) -> Result<BatchFailed, StoreError>;

    /// The stored result for a finished task, if the task was acked
    /// with one and the result has not been evicted or purged.
    fn result(&self, id: &str) -> Option<TaskResult>;

    fn fail(&mut self, id: &str, now: u64, backoff_secs: u64) -> Result<TaskState, StoreError>;

    /// Fail a claimed task using the task's own retry policy for the
    /// backoff (see [`Queue::fail_with_policy`](crate::queue::Queue::fail_with_policy)).
    /// An explicit [`QueueStore::fail`] with a backoff always wins
    /// when the caller passes one.
    fn fail_with_policy(&mut self, id: &str, now: u64) -> Result<TaskState, StoreError>;

    /// Renew a claimed task's visibility timeout, returning the new
    /// claim deadline (`now + extra_secs`). See
    /// [`Queue::extend_claim`](crate::queue::Queue::extend_claim).
    /// Durable backends journal the new deadline, so it survives a
    /// restart. Fails when the task is not currently claimed (or its
    /// claim already lapsed), or when `extra_secs` is outside
    /// `1..=MAX_CLAIM_EXTENSION_SECS`.
    fn extend_claim(&mut self, id: &str, now: u64, extra_secs: u64) -> Result<u64, StoreError>;

    /// Dead-lettered tasks, oldest first, for admin inspection.
    fn dead_tasks(&self) -> Vec<Task>;

    /// List tasks for inspection (see
    /// [`Queue::list_tasks`](crate::queue::Queue::list_tasks)):
    /// filtered by state and by one label, oldest first,
    /// paginated. Returns `(page, total)` — the page and the
    /// filtered count before pagination. Read-only: nothing is
    /// journaled, so listing is free in durable mode too.
    fn list_tasks(
        &self,
        state: Option<TaskState>,
        label: Option<&str>,
        limit: usize,
        offset: usize,
    ) -> (Vec<Task>, usize);

    /// One task by id, live or dead-lettered (`None` when unknown or
    /// acked). Read-only.
    fn get_task(&self, id: &str) -> Option<Task>;

    /// Export every task in the queue — live and dead-lettered,
    /// oldest first (see [`Queue::dump`](crate::queue::Queue::dump)).
    /// Read-only: nothing is journaled, so dumping is free in
    /// durable mode too.
    fn dump(&self) -> Vec<Task>;

    /// Restore tasks from a dump (see
    /// [`Queue::import_tasks`](crate::queue::Queue::import_tasks)):
    /// the ids that landed and the ids skipped with a reason.
    /// Durable backends journal the landing set, so it survives a
    /// restart. New work, so the server rejects it while draining.
    fn import_tasks(
        &mut self,
        tasks: Vec<Task>,
        now: u64,
    ) -> Result<crate::queue::ImportOutcome, StoreError>;

    /// Point-in-time statistics for the queue (see
    /// [`Queue::stats`](crate::queue::Queue::stats)): live depth,
    /// lifetime totals, and wait / processing timing. Read-only.
    fn stats(&self, now: u64) -> QueueStats;

    /// Requeue a dead-lettered task with a fresh retry budget.
    fn requeue_dead(&mut self, id: &str) -> Result<Task, StoreError>;

    /// Discard one dead-lettered task permanently.
    fn discard_dead(&mut self, id: &str) -> Result<Task, StoreError>;

    /// Cancel one queued task permanently (see
    /// [`Queue::cancel`](crate::queue::Queue::cancel)). Durable
    /// backends journal the cancellation, so it survives a restart.
    /// Fails for an unknown id or a claimed task.
    fn cancel(&mut self, id: &str) -> Result<Task, StoreError>;

    /// Drop every dead-lettered task. Returns how many were dropped.
    fn purge_dead(&mut self) -> Result<usize, StoreError>;

    /// Drop every task in the queue (live + dead). Returns
    /// `(live_removed, dead_removed)`.
    fn purge(&mut self) -> Result<(usize, usize), StoreError>;

    /// Change a queued task's priority, returning its old priority
    /// (see [`Queue::set_priority`](crate::queue::Queue::set_priority)).
    /// Durable backends journal the change, so it survives a restart.
    /// Fails for an unknown id or a claimed task.
    fn set_priority(&mut self, id: &str, priority: Priority) -> Result<Priority, StoreError>;

    /// Set (or clear, with `None`) the live-task cap. Durable
    /// backends journal the change, so it survives a restart.
    fn set_max_depth(&mut self, limit: Option<usize>) -> Result<(), StoreError>;

    /// The live-task cap, if one is set.
    fn max_depth(&self) -> Option<usize>;

    /// Set (or clear, with `None`) the priority-aging config.
    /// Durable backends journal the change, so it survives a restart.
    /// A zero-interval config is rejected.
    fn set_aging(&mut self, aging: Option<AgingConfig>) -> Result<(), StoreError>;

    /// The priority-aging config, if one is set.
    fn aging(&self) -> Option<AgingConfig>;

    /// Set (or clear, with `None`) the intake rate limit.
    /// Durable backends journal the change, so it survives a restart.
    /// An invalid config (rate <= 0, non-finite, or burst 0) is
    /// rejected.
    fn set_rate_limit(&mut self, rate_limit: Option<RateLimit>) -> Result<(), StoreError>;

    /// The intake rate limit, if one is set.
    fn rate_limit(&self) -> Option<RateLimit>;

    /// Pause (`true`) or resume (`false`) the queue: while paused
    /// no task can be claimed. Durable backends journal the change,
    /// so it survives a restart. Enqueues still land and in-flight
    /// work can still be acked or failed while paused.
    fn set_paused(&mut self, paused: bool) -> Result<(), StoreError>;

    /// Whether the queue is currently paused.
    fn is_paused(&self) -> bool;

    /// Set the per-queue visibility timeout (seconds) applied to
    /// claims without an explicit per-call timeout. Durable
    /// backends journal the change, so it survives a restart. An
    /// out-of-range timeout (1 s..=24 h) is rejected.
    fn set_visibility_timeout(&mut self, secs: u64) -> Result<(), StoreError>;

    /// The per-queue visibility timeout (seconds).
    fn visibility_timeout_secs(&self) -> u64;

    /// `(queued, claimed, delayed, waiting, dead)` counts, for status
    /// reporting. `queued` is ready-to-claim tasks only; tasks whose
    /// `not_before` is still in the future are reported as `delayed`,
    /// and tasks blocked on unfinished dependencies as `waiting`.
    fn counts(&self, now: u64) -> QueueCounts;
}

fn count_states(queue: &Queue, now: u64) -> QueueCounts {
    let mut queued = 0;
    let mut claimed = 0;
    let mut delayed = 0;
    let mut waiting = 0;
    for task in queue.tasks() {
        match task.state {
            TaskState::Queued if task.not_before > now => delayed += 1,
            TaskState::Queued if !queue.deps_satisfied(task) => waiting += 1,
            TaskState::Queued => queued += 1,
            TaskState::Claimed => claimed += 1,
            _ => {}
        }
    }
    (queued, claimed, delayed, waiting, queue.dead_len())
}

impl QueueStore for Queue {
    fn name(&self) -> &str {
        self.name()
    }

    fn enqueue(&mut self, task: Task) -> Result<(), StoreError> {
        Ok(Queue::enqueue(self, task)?)
    }

    fn enqueue_idempotent(&mut self, task: Task) -> Result<EnqueueOutcome, StoreError> {
        Ok(Queue::enqueue_idempotent(self, task)?)
    }

    fn enqueue_many(&mut self, tasks: Vec<Task>) -> Result<(), StoreError> {
        Ok(Queue::enqueue_many(self, tasks)?)
    }

    fn claim(
        &mut self,
        now: u64,
        visibility_timeout_secs: u64,
    ) -> Result<Option<ClaimedTask>, StoreError> {
        Ok(Queue::claim(self, now, visibility_timeout_secs))
    }

    fn claim_many(
        &mut self,
        now: u64,
        visibility_timeout_secs: u64,
        count: usize,
    ) -> Result<Vec<ClaimedTask>, StoreError> {
        Ok(Queue::claim_many(self, now, visibility_timeout_secs, count))
    }

    fn expire(&mut self, now: u64) -> Result<Vec<String>, StoreError> {
        Ok(Queue::expire(self, now))
    }

    fn ack(&mut self, id: &str) -> Result<Task, StoreError> {
        Ok(Queue::ack(self, id)?)
    }

    fn ack_many(&mut self, ids: &[String], now: u64) -> Result<BatchAcked, StoreError> {
        Ok(Queue::ack_many(self, ids, now))
    }

    fn fail_many(&mut self, ids: &[String], now: u64) -> Result<BatchFailed, StoreError> {
        Ok(Queue::fail_many(self, ids, now))
    }

    fn ack_with_result(
        &mut self,
        id: &str,
        result: Option<serde_json::Value>,
        now: u64,
    ) -> Result<Task, StoreError> {
        Ok(Queue::ack_with_result(self, id, result, now)?)
    }

    fn result(&self, id: &str) -> Option<TaskResult> {
        Queue::result(self, id).cloned()
    }

    fn fail(&mut self, id: &str, now: u64, backoff_secs: u64) -> Result<TaskState, StoreError> {
        Ok(Queue::fail(self, id, now, backoff_secs)?)
    }

    fn fail_with_policy(&mut self, id: &str, now: u64) -> Result<TaskState, StoreError> {
        Ok(Queue::fail_with_policy(self, id, now)?)
    }

    fn extend_claim(&mut self, id: &str, now: u64, extra_secs: u64) -> Result<u64, StoreError> {
        Ok(Queue::extend_claim(self, id, now, extra_secs)?)
    }

    fn dead_tasks(&self) -> Vec<Task> {
        Queue::dead_tasks(self).to_vec()
    }

    fn list_tasks(
        &self,
        state: Option<TaskState>,
        label: Option<&str>,
        limit: usize,
        offset: usize,
    ) -> (Vec<Task>, usize) {
        Queue::list_tasks(self, state, label, limit, offset)
    }

    fn get_task(&self, id: &str) -> Option<Task> {
        Queue::get_task(self, id)
    }

    fn dump(&self) -> Vec<Task> {
        Queue::dump(self)
    }

    fn import_tasks(
        &mut self,
        tasks: Vec<Task>,
        now: u64,
    ) -> Result<crate::queue::ImportOutcome, StoreError> {
        Ok(Queue::import_tasks(self, tasks, now))
    }

    fn stats(&self, now: u64) -> QueueStats {
        Queue::stats(self, now)
    }

    fn requeue_dead(&mut self, id: &str) -> Result<Task, StoreError> {
        Ok(Queue::requeue_dead(self, id)?)
    }

    fn discard_dead(&mut self, id: &str) -> Result<Task, StoreError> {
        Ok(Queue::discard_dead(self, id)?)
    }

    fn cancel(&mut self, id: &str) -> Result<Task, StoreError> {
        Ok(Queue::cancel(self, id)?)
    }

    fn purge_dead(&mut self) -> Result<usize, StoreError> {
        Ok(Queue::purge_dead(self))
    }

    fn purge(&mut self) -> Result<(usize, usize), StoreError> {
        Ok(Queue::purge(self))
    }

    fn set_priority(&mut self, id: &str, priority: Priority) -> Result<Priority, StoreError> {
        Ok(Queue::set_priority(self, id, priority)?)
    }

    fn set_max_depth(&mut self, limit: Option<usize>) -> Result<(), StoreError> {
        Queue::set_max_depth(self, limit);
        Ok(())
    }

    fn max_depth(&self) -> Option<usize> {
        Queue::max_depth(self)
    }

    fn set_aging(&mut self, aging: Option<AgingConfig>) -> Result<(), StoreError> {
        Ok(Queue::set_aging(self, aging)?)
    }

    fn aging(&self) -> Option<AgingConfig> {
        Queue::aging(self)
    }

    fn set_rate_limit(&mut self, rate_limit: Option<RateLimit>) -> Result<(), StoreError> {
        Ok(Queue::set_rate_limit(self, rate_limit)?)
    }

    fn rate_limit(&self) -> Option<RateLimit> {
        Queue::rate_limit(self)
    }

    fn set_paused(&mut self, paused: bool) -> Result<(), StoreError> {
        Queue::set_paused(self, paused);
        Ok(())
    }

    fn is_paused(&self) -> bool {
        Queue::is_paused(self)
    }

    fn set_visibility_timeout(&mut self, secs: u64) -> Result<(), StoreError> {
        Ok(Queue::set_visibility_timeout(self, secs)?)
    }

    fn visibility_timeout_secs(&self) -> u64 {
        Queue::visibility_timeout_secs(self)
    }

    fn counts(&self, now: u64) -> QueueCounts {
        count_states(self, now)
    }
}

impl QueueStore for PersistentQueue {
    fn name(&self) -> &str {
        self.queue().name()
    }

    fn enqueue(&mut self, task: Task) -> Result<(), StoreError> {
        Ok(PersistentQueue::enqueue(self, task)?)
    }

    fn enqueue_idempotent(&mut self, task: Task) -> Result<EnqueueOutcome, StoreError> {
        Ok(PersistentQueue::enqueue_idempotent(self, task)?)
    }

    fn enqueue_many(&mut self, tasks: Vec<Task>) -> Result<(), StoreError> {
        Ok(PersistentQueue::enqueue_many(self, tasks)?)
    }

    fn claim(
        &mut self,
        now: u64,
        visibility_timeout_secs: u64,
    ) -> Result<Option<ClaimedTask>, StoreError> {
        Ok(PersistentQueue::claim(self, now, visibility_timeout_secs)?)
    }

    fn claim_many(
        &mut self,
        now: u64,
        visibility_timeout_secs: u64,
        count: usize,
    ) -> Result<Vec<ClaimedTask>, StoreError> {
        Ok(PersistentQueue::claim_many(
            self,
            now,
            visibility_timeout_secs,
            count,
        )?)
    }

    fn expire(&mut self, now: u64) -> Result<Vec<String>, StoreError> {
        Ok(PersistentQueue::expire(self, now)?)
    }

    fn ack(&mut self, id: &str) -> Result<Task, StoreError> {
        Ok(PersistentQueue::ack(self, id)?)
    }

    fn ack_many(&mut self, ids: &[String], now: u64) -> Result<BatchAcked, StoreError> {
        Ok(PersistentQueue::ack_many(self, ids, now)?)
    }

    fn fail_many(&mut self, ids: &[String], now: u64) -> Result<BatchFailed, StoreError> {
        Ok(PersistentQueue::fail_many(self, ids, now)?)
    }

    fn ack_with_result(
        &mut self,
        id: &str,
        result: Option<serde_json::Value>,
        now: u64,
    ) -> Result<Task, StoreError> {
        Ok(PersistentQueue::ack_with_result(self, id, result, now)?)
    }

    fn result(&self, id: &str) -> Option<TaskResult> {
        self.queue().result(id).cloned()
    }

    fn fail(&mut self, id: &str, now: u64, backoff_secs: u64) -> Result<TaskState, StoreError> {
        Ok(PersistentQueue::fail(self, id, now, backoff_secs)?)
    }

    fn fail_with_policy(&mut self, id: &str, now: u64) -> Result<TaskState, StoreError> {
        Ok(PersistentQueue::fail_with_policy(self, id, now)?)
    }

    fn extend_claim(&mut self, id: &str, now: u64, extra_secs: u64) -> Result<u64, StoreError> {
        Ok(PersistentQueue::extend_claim(self, id, now, extra_secs)?)
    }

    fn dead_tasks(&self) -> Vec<Task> {
        self.queue().dead_tasks().to_vec()
    }

    fn list_tasks(
        &self,
        state: Option<TaskState>,
        label: Option<&str>,
        limit: usize,
        offset: usize,
    ) -> (Vec<Task>, usize) {
        self.queue().list_tasks(state, label, limit, offset)
    }

    fn get_task(&self, id: &str) -> Option<Task> {
        self.queue().get_task(id)
    }

    fn dump(&self) -> Vec<Task> {
        self.queue().dump()
    }

    fn import_tasks(
        &mut self,
        tasks: Vec<Task>,
        now: u64,
    ) -> Result<crate::queue::ImportOutcome, StoreError> {
        Ok(PersistentQueue::import_tasks(self, tasks, now)?)
    }

    fn stats(&self, now: u64) -> QueueStats {
        self.queue().stats(now)
    }

    fn requeue_dead(&mut self, id: &str) -> Result<Task, StoreError> {
        Ok(PersistentQueue::requeue_dead(self, id)?)
    }

    fn discard_dead(&mut self, id: &str) -> Result<Task, StoreError> {
        Ok(PersistentQueue::discard_dead(self, id)?)
    }

    fn cancel(&mut self, id: &str) -> Result<Task, StoreError> {
        Ok(PersistentQueue::cancel(self, id)?)
    }

    fn purge_dead(&mut self) -> Result<usize, StoreError> {
        Ok(PersistentQueue::purge_dead(self)?)
    }

    fn purge(&mut self) -> Result<(usize, usize), StoreError> {
        Ok(PersistentQueue::purge(self)?)
    }

    fn set_priority(&mut self, id: &str, priority: Priority) -> Result<Priority, StoreError> {
        Ok(PersistentQueue::set_priority(self, id, priority)?)
    }

    fn set_max_depth(&mut self, limit: Option<usize>) -> Result<(), StoreError> {
        Ok(PersistentQueue::set_max_depth(self, limit)?)
    }

    fn max_depth(&self) -> Option<usize> {
        self.queue().max_depth()
    }

    fn set_aging(&mut self, aging: Option<AgingConfig>) -> Result<(), StoreError> {
        Ok(PersistentQueue::set_aging(self, aging)?)
    }

    fn aging(&self) -> Option<AgingConfig> {
        self.queue().aging()
    }

    fn set_rate_limit(&mut self, rate_limit: Option<RateLimit>) -> Result<(), StoreError> {
        Ok(PersistentQueue::set_rate_limit(self, rate_limit)?)
    }

    fn rate_limit(&self) -> Option<RateLimit> {
        self.queue().rate_limit()
    }

    fn set_paused(&mut self, paused: bool) -> Result<(), StoreError> {
        Ok(PersistentQueue::set_paused(self, paused)?)
    }

    fn is_paused(&self) -> bool {
        self.queue().is_paused()
    }

    fn set_visibility_timeout(&mut self, secs: u64) -> Result<(), StoreError> {
        Ok(PersistentQueue::set_visibility_timeout(self, secs)?)
    }

    fn visibility_timeout_secs(&self) -> u64 {
        self.queue().visibility_timeout_secs()
    }

    fn counts(&self, now: u64) -> QueueCounts {
        count_states(self.queue(), now)
    }
}
