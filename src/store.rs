//! A uniform store interface over the two queue backends.
//!
//! The TCP server must work the same whether the queue lives only in
//! memory ([`Queue`](crate::queue::Queue)) or is journaled to disk
//! ([`PersistentQueue`](crate::persist::PersistentQueue)). This trait is
//! the seam: the server talks to `dyn QueueStore` and never learns which
//! backend a queue uses.
use crate::persist::{PersistError, PersistentQueue};
use crate::queue::{ClaimedTask, Queue, QueueError};
use crate::task::{Task, TaskState};

/// What can go wrong inside a store operation.
#[derive(Debug, thiserror::Error)]
pub enum StoreError {
    #[error("{0}")]
    Queue(#[from] QueueError),
    #[error("{0}")]
    Persist(#[from] PersistError),
}

/// A named queue that can enqueue, claim, ack, and fail tasks.
pub trait QueueStore: Send {
    fn name(&self) -> &str;

    fn enqueue(&mut self, task: Task) -> Result<(), StoreError>;

    fn claim(
        &mut self,
        now: u64,
        visibility_timeout_secs: u64,
    ) -> Result<Option<ClaimedTask>, StoreError>;

    fn ack(&mut self, id: &str) -> Result<Task, StoreError>;

    fn fail(&mut self, id: &str, now: u64, backoff_secs: u64) -> Result<TaskState, StoreError>;

    /// `(queued, claimed, delayed, dead)` counts, for status reporting.
    /// `queued` is ready-to-claim tasks only; tasks whose `not_before`
    /// is still in the future are reported as `delayed`.
    fn counts(&self, now: u64) -> (usize, usize, usize, usize);
}

fn count_states(queue: &Queue, now: u64) -> (usize, usize, usize, usize) {
    let mut queued = 0;
    let mut claimed = 0;
    let mut delayed = 0;
    for task in queue.tasks() {
        match task.state {
            TaskState::Queued if task.not_before > now => delayed += 1,
            TaskState::Queued => queued += 1,
            TaskState::Claimed => claimed += 1,
            _ => {}
        }
    }
    (queued, claimed, delayed, queue.dead_len())
}

impl QueueStore for Queue {
    fn name(&self) -> &str {
        self.name()
    }

    fn enqueue(&mut self, task: Task) -> Result<(), StoreError> {
        Ok(Queue::enqueue(self, task)?)
    }

    fn claim(
        &mut self,
        now: u64,
        visibility_timeout_secs: u64,
    ) -> Result<Option<ClaimedTask>, StoreError> {
        Ok(Queue::claim(self, now, visibility_timeout_secs))
    }

    fn ack(&mut self, id: &str) -> Result<Task, StoreError> {
        Ok(Queue::ack(self, id)?)
    }

    fn fail(&mut self, id: &str, now: u64, backoff_secs: u64) -> Result<TaskState, StoreError> {
        Ok(Queue::fail(self, id, now, backoff_secs)?)
    }

    fn counts(&self, now: u64) -> (usize, usize, usize, usize) {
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

    fn claim(
        &mut self,
        now: u64,
        visibility_timeout_secs: u64,
    ) -> Result<Option<ClaimedTask>, StoreError> {
        Ok(PersistentQueue::claim(self, now, visibility_timeout_secs)?)
    }

    fn ack(&mut self, id: &str) -> Result<Task, StoreError> {
        Ok(PersistentQueue::ack(self, id)?)
    }

    fn fail(&mut self, id: &str, now: u64, backoff_secs: u64) -> Result<TaskState, StoreError> {
        Ok(PersistentQueue::fail(self, id, now, backoff_secs)?)
    }

    fn counts(&self, now: u64) -> (usize, usize, usize, usize) {
        count_states(self.queue(), now)
    }
}
