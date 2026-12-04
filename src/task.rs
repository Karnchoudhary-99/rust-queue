//! Task model: payload, priority, retries, delays.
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
    pub created_at: u64,
}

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
            created_at: 0,
        }
    }

    pub fn with_priority(mut self, priority: Priority) -> Self {
        self.priority = priority;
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

    /// True when the task is claimable right now.
    pub fn is_ready(&self, now: u64) -> bool {
        self.state == TaskState::Queued && self.not_before <= now
    }
}
