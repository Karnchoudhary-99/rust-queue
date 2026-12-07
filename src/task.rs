//! Task model: payload, priority, retries, delays.
use crate::retry::RetryPolicy;
use serde::{Deserialize, Serialize};

/// Delivery priority. Higher values are claimed first.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize, Default)]
pub enum Priority {
    Low = 0,
    #[default]
    Normal = 1,
    High = 2,
    Critical = 3,
}

/// Lifecycle state of a task.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum TaskState {
    Queued,
    Claimed,
    Done,
    Dead,
}

/// A unit of work in a queue.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Task {
    pub id: String,
    pub queue: String,
    pub payload: serde_json::Value,
    pub priority: Priority,
    pub state: TaskState,
    /// Earliest epoch second the task may be claimed (0 = immediately).
    pub not_before: u64,
    /// Attempts made so far.
    pub attempts: u32,
    /// Maximum attempts before the task is dead-lettered.
    pub max_attempts: u32,
    /// Epoch second the current claim expires (0 = not claimed).
    pub claim_deadline: u64,
    /// Absolute epoch second after which the task is stale and must
    /// never be claimed (0 = no expiry). Set with
    /// [`Task::with_ttl`](Self::with_ttl). The expiry sweep
    /// ([`Queue::expire`](crate::queue::Queue::expire)) removes
    /// expired tasks; [`Task::is_ready`](Self::is_ready) already
    /// refuses them, so an expired task can never be claimed even
    /// between sweeps. `#[serde(default)]` keeps old journals and
    /// snapshots (written before this field existed) decodable.
    #[serde(default)]
    pub expires_at: u64,
    /// How long the task waits after each failure before it can be
    /// claimed again (see [`RetryPolicy`](crate::retry::RetryPolicy)).
    /// The delay is evaluated from `attempts` on every failure, so
    /// an exponential policy grows across retries. Defaults to a
    /// fixed 5-second backoff — the historical behaviour — and
    /// `#[serde(default)]` keeps old journals and snapshots (written
    /// before this field existed) decodable.
    #[serde(default)]
    pub retry_policy: RetryPolicy,
    /// Ids of tasks in the same queue that must finish before this
    /// task becomes claimable (see
    /// [`Queue::deps_satisfied`](crate::queue::Queue::deps_satisfied)).
    /// A dependency is satisfied once it leaves the live queue —
    /// acknowledged, expired, or discarded after dead-lettering. A
    /// dead-lettered dependency still blocks: the operator can requeue
    /// it (it may then complete) or discard it (unblocks the
    /// dependent). Empty means "no dependencies". `#[serde(default)]`
    /// keeps old journals and snapshots decodable.
    #[serde(default)]
    pub depends_on: Vec<String>,
    /// Client-supplied idempotency key (see
    /// [`Queue::enqueue_idempotent`](crate::queue::Queue::enqueue_idempotent)).
    /// Enqueueing a second task with the same key in the same queue
    /// returns the original task instead of storing a duplicate, so a
    /// producer that retries after a dropped response cannot
    /// double-enqueue the same logical work. `None` (the default)
    /// means "no deduplication". `#[serde(default)]` keeps old
    /// journals and snapshots (written before this field existed)
    /// decodable.
    #[serde(default)]
    pub idempotency_key: Option<String>,
    /// Free-form labels for grouping and filtering tasks (see
    /// [`Queue::list_tasks`](crate::queue::Queue::list_tasks)):
    /// a team name, a tenant, a job kind — whatever the producer
    /// uses to find a task again later. Empty by default; at most
    /// [`MAX_LABELS`] labels, each at most [`MAX_LABEL_LEN`]
    /// characters, enforced at enqueue time (see
    /// [`Task::label_error`](Self::label_error)). `#[serde(default)]`
    /// keeps old journals and snapshots (written before this field
    /// existed) decodable.
    #[serde(default)]
    pub labels: Vec<String>,
    pub created_at: u64,
}

/// Maximum labels on one task: enough to tag a team, a tenant, a
/// job kind, and a few more — a task carrying more is a taxonomy,
/// not a label set.
pub const MAX_LABELS: usize = 10;

/// Maximum length of one label, in characters: a label is a short
/// tag, not a sentence.
pub const MAX_LABEL_LEN: usize = 64;

impl Task {
    pub fn new(
        id: impl Into<String>,
        queue: impl Into<String>,
        payload: serde_json::Value,
    ) -> Self {
        Self {
            id: id.into(),
            queue: queue.into(),
            payload,
            priority: Priority::Normal,
            state: TaskState::Queued,
            not_before: 0,
            attempts: 0,
            max_attempts: 3,
            claim_deadline: 0,
            expires_at: 0,
            retry_policy: RetryPolicy::default(),
            depends_on: Vec::new(),
            idempotency_key: None,
            labels: Vec::new(),
            created_at: 0,
        }
    }

    /// Attach labels (see the [`labels`](Self::labels) field).
    /// Labels are sorted and deduplicated, and empty labels are
    /// dropped — so the same set in any order, or with repeats,
    /// always stores identically. The count / length limits are
    /// enforced at enqueue time, not here: a builder cannot fail,
    /// and the queue is the authority on what it accepts (see
    /// [`Task::label_error`](Self::label_error)).
    pub fn with_labels(mut self, labels: impl IntoIterator<Item = impl Into<String>>) -> Self {
        let mut labels: Vec<String> = labels
            .into_iter()
            .map(Into::into)
            .filter(|l| !l.is_empty())
            .collect();
        labels.sort();
        labels.dedup();
        self.labels = labels;
        self
    }

    /// The label problem with this task, if any: more than
    /// [`MAX_LABELS`] labels, or any label longer than
    /// [`MAX_LABEL_LEN`] characters. `None` means the labels are
    /// fine. Enqueue paths call this (see
    /// [`Queue::validate_tasks`](crate::queue::Queue::validate_tasks));
    /// an import skips a task with a label problem instead of
    /// failing the whole restore.
    pub fn label_error(&self) -> Option<String> {
        if self.labels.len() > MAX_LABELS {
            return Some(format!(
                "task {} has {} labels, max is {MAX_LABELS}",
                self.id,
                self.labels.len()
            ));
        }
        if let Some(long) = self
            .labels
            .iter()
            .find(|l| l.chars().count() > MAX_LABEL_LEN)
        {
            return Some(format!(
                "task {} label {long:?} is {} characters, max is {MAX_LABEL_LEN}",
                self.id,
                long.chars().count()
            ));
        }
        None
    }

    /// Attach an idempotency key (see the
    /// [`idempotency_key`](Self::idempotency_key) field). An empty key
    /// is treated as no key at all — it must never match another
    /// task's key, so the builder normalises it to `None`.
    pub fn with_idempotency_key(mut self, key: impl Into<String>) -> Self {
        let key = key.into();
        self.idempotency_key = if key.is_empty() { None } else { Some(key) };
        self
    }

    /// Declare tasks in the same queue that must finish before this
    /// one is claimable. Duplicate and empty ids are dropped; the
    /// queue validates at enqueue time that every dependency exists
    /// and that the dependency graph stays acyclic.
    pub fn with_depends_on(mut self, ids: impl IntoIterator<Item = impl Into<String>>) -> Self {
        let mut deps: Vec<String> = ids
            .into_iter()
            .map(Into::into)
            .filter(|id| !id.is_empty())
            .collect();
        deps.sort();
        deps.dedup();
        self.depends_on = deps;
        self
    }

    pub fn with_priority(mut self, priority: Priority) -> Self {
        self.priority = priority;
        self
    }

    /// Set how the task backs off after each failure (see
    /// [`RetryPolicy`](crate::retry::RetryPolicy)). An explicit
    /// backoff passed to a fail call always wins over the policy
    /// for that one failure.
    pub fn with_retry_policy(mut self, retry_policy: RetryPolicy) -> Self {
        self.retry_policy = retry_policy;
        self
    }

    pub fn with_max_attempts(mut self, max_attempts: u32) -> Self {
        self.max_attempts = max_attempts.max(1);
        self
    }

    pub fn with_delay(mut self, not_before: u64) -> Self {
        self.not_before = not_before;
        self
    }

    /// Set a time-to-live, in seconds from `now`: the task expires
    /// at `now + ttl_secs` and is dropped by the expiry sweep after
    /// that. A `ttl_secs` of 0 means "never expires".
    pub fn with_ttl(mut self, now: u64, ttl_secs: u64) -> Self {
        self.expires_at = if ttl_secs == 0 { 0 } else { now + ttl_secs };
        self
    }

    /// Set the absolute expiry epoch second directly (0 = never).
    pub fn with_expires_at(mut self, expires_at: u64) -> Self {
        self.expires_at = expires_at;
        self
    }

    /// True when the task has passed its expiry time. A task with
    /// `expires_at == 0` never expires.
    pub fn is_expired(&self, now: u64) -> bool {
        self.expires_at != 0 && self.expires_at <= now
    }

    /// Reset a dead-lettered task for another round of attempts:
    /// queued, fresh attempt budget (`attempts` back to 0,
    /// `max_attempts` kept), claimable immediately. Used by
    /// [`Queue::requeue_dead`](crate::queue::Queue::requeue_dead) and
    /// by the journal record for the same operation, so the in-memory
    /// result and the replayed record always agree.
    pub fn reset_for_requeue(mut self) -> Self {
        self.state = TaskState::Queued;
        self.attempts = 0;
        self.not_before = 0;
        self.claim_deadline = 0;
        self
    }

    /// True when the task is claimable right now. An expired task is
    /// never ready, even before the expiry sweep removes it.
    pub fn is_ready(&self, now: u64) -> bool {
        self.state == TaskState::Queued && self.not_before <= now && !self.is_expired(now)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn task() -> Task {
        Task::new("t1", "q", serde_json::json!({"job": "x"}))
    }

    #[test]
    fn ttl_sets_absolute_expiry() {
        let t = task().with_ttl(1000, 60);
        assert_eq!(t.expires_at, 1060);
        assert!(!t.is_expired(1059));
        assert!(t.is_expired(1060));
        assert!(t.is_expired(2000));
    }

    #[test]
    fn zero_ttl_never_expires() {
        let t = task().with_ttl(1000, 0);
        assert_eq!(t.expires_at, 0);
        assert!(!t.is_expired(u64::MAX));
    }

    #[test]
    fn expired_task_is_never_ready() {
        let t = task().with_expires_at(100);
        assert!(t.is_ready(99));
        assert!(!t.is_ready(100));
    }

    #[test]
    fn depends_on_builder_sorts_and_dedups() {
        let t = task().with_depends_on(["b", "a", "b", "", "a"]);
        assert_eq!(t.depends_on, vec!["a".to_string(), "b".to_string()]);
    }

    #[test]
    fn old_json_without_retry_policy_defaults_to_fixed_five() {
        // Journals/snapshots written before `retry_policy` existed
        // must keep loading: the default is the historical fixed 5s.
        let t: Task = serde_json::from_str(
            r#"{"id":"t1","queue":"q","payload":null,"priority":"Normal","state":"Queued","not_before":0,"attempts":0,"max_attempts":3,"claim_deadline":0,"expires_at":0,"created_at":0}"#,
        )
        .unwrap();
        assert_eq!(t.retry_policy, RetryPolicy::Fixed { delay_secs: 5 });
        assert_eq!(t.retry_policy.delay_for_attempt(1, 0), 5);
    }

    #[test]
    fn idempotency_key_builder_stores_key_and_empty_means_none() {
        let t = task().with_idempotency_key("order-42");
        assert_eq!(t.idempotency_key.as_deref(), Some("order-42"));
        let t = task().with_idempotency_key("");
        assert_eq!(t.idempotency_key, None);
    }

    #[test]
    fn old_json_without_idempotency_key_still_decodes() {
        // Journals/snapshots written before `idempotency_key` existed
        // must keep loading: the field defaults to no key.
        let t: Task = serde_json::from_str(
            r#"{"id":"t1","queue":"q","payload":null,"priority":"Normal","state":"Queued","not_before":0,"attempts":0,"max_attempts":3,"claim_deadline":0,"created_at":0}"#,
        )
        .unwrap();
        assert_eq!(t.idempotency_key, None);
    }

    #[test]
    fn old_json_without_depends_on_still_decodes() {
        // Journals/snapshots written before `depends_on` existed must
        // keep loading: the field defaults to no dependencies.
        let t: Task = serde_json::from_str(
            r#"{"id":"t1","queue":"q","payload":null,"priority":"Normal","state":"Queued","not_before":0,"attempts":0,"max_attempts":3,"claim_deadline":0,"expires_at":0,"created_at":0}"#,
        )
        .unwrap();
        assert!(t.depends_on.is_empty());
    }

    #[test]
    fn old_json_without_expires_at_still_decodes() {
        // Journals/snapshots written before `expires_at` existed must
        // keep loading: the field defaults to 0 (never expires).
        let t: Task = serde_json::from_str(
            r#"{"id":"t1","queue":"q","payload":null,"priority":"Normal","state":"Queued","not_before":0,"attempts":0,"max_attempts":3,"claim_deadline":0,"created_at":0}"#,
        )
        .unwrap();
        assert_eq!(t.expires_at, 0);
        assert!(!t.is_expired(u64::MAX));
    }
    #[test]
    fn labels_builder_sorts_dedups_and_drops_empties() {
        let t = task().with_labels(["zeta", "alpha", "zeta", "", "beta"]);
        assert_eq!(t.labels, vec!["alpha", "beta", "zeta"]);
    }

    #[test]
    fn label_error_none_when_within_bounds() {
        let t = task().with_labels(["team-a", "tenant-1"]);
        assert_eq!(t.label_error(), None);
        let t = task().with_labels((0..10).map(|i| format!("l{i}")));
        assert_eq!(t.label_error(), None);
    }

    #[test]
    fn label_error_too_many_labels() {
        let t = task().with_labels((0..11).map(|i| format!("l{i}")));
        let err = t.label_error().expect("11 labels is over the limit");
        assert!(err.contains("11 labels"), "got {err}");
    }

    #[test]
    fn label_error_too_long_label() {
        let long = "x".repeat(65);
        let t = task().with_labels(["ok", long.as_str()]);
        let err = t.label_error().expect("65 chars is over the limit");
        assert!(err.contains("65 characters"), "got {err}");
        // Exactly 64 is fine.
        let t = task().with_labels(["x".repeat(64).as_str()]);
        assert_eq!(t.label_error(), None);
    }

    #[test]
    fn old_json_without_labels_still_decodes() {
        // Journals/snapshots written before `labels` existed must
        // keep loading: the field defaults to no labels.
        let t: Task = serde_json::from_str(
            r#"{"id":"t1","queue":"q","payload":null,"priority":"Normal","state":"Queued","not_before":0,"attempts":0,"max_attempts":3,"claim_deadline":0,"created_at":0}"#,
        )
        .unwrap();
        assert!(t.labels.is_empty());
        assert_eq!(t.label_error(), None);
    }
}
