//! In-memory queue store: enqueue, claim with visibility timeout,
//! acknowledge, fail with backoff, dead-lettering, requeue of expired claims.
use crate::task::{Task, TaskState};
use std::collections::HashMap;

#[derive(Debug, thiserror::Error)]
pub enum QueueError {
    #[error("task {0} not found")]
    NotFound(String),
    #[error("task {0} is not claimed")]
    NotClaimed(String),
    #[error("task {0} already exists in queue {1}")]
    Duplicate(String, String),
}

impl From<QueueError> for String {
    fn from(e: QueueError) -> Self {
        e.to_string()
    }
}

/// A named queue plus its dead-letter queue.
#[derive(Debug, Default)]
pub struct Queue {
    name: String,
    tasks: HashMap<String, Task>,
    dead: Vec<Task>,
}

impl Queue {
    pub fn new(name: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            tasks: HashMap::new(),
            dead: Vec::new(),
        }
    }

    pub fn name(&self) -> &str {
        &self.name
    }

    pub fn len(&self) -> usize {
        self.tasks
            .values()
            .filter(|t| t.state == TaskState::Queued)
            .count()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn dead_len(&self) -> usize {
        self.dead.len()
    }

    /// Enqueue a task. Duplicate ids are rejected.
    pub fn enqueue(&mut self, task: Task) -> Result<(), QueueError> {
        if self.tasks.contains_key(&task.id) {
            return Err(QueueError::Duplicate(task.id, self.name.clone()));
        }
        self.tasks.insert(task.id.clone(), task);
        Ok(())
    }

    /// Claim the highest-priority ready task (FIFO within a priority).
    /// The claim expires `visibility_timeout_secs` seconds after `now`.
    pub fn claim(&mut self, now: u64, visibility_timeout_secs: u64) -> Option<ClaimedTask> {
        // Expired claims return to the queue first.
        self.requeue_expired(now);
        let mut best: Option<&Task> = None;
        for task in self.tasks.values() {
            if !task.is_ready(now) {
                continue;
            }
            let better = match best {
                None => true,
                Some(b) => {
                    task.priority > b.priority
                        || (task.priority == b.priority && task.created_at < b.created_at)
                }
            };
            if better {
                best = Some(task);
            }
        }
        let id = best?.id.clone();
        let task = self.tasks.get_mut(&id)?;
        task.state = TaskState::Claimed;
        task.attempts += 1;
        task.claim_deadline = now + visibility_timeout_secs;
        Some(ClaimedTask {
            task: task.clone(),
            claim_deadline: task.claim_deadline,
        })
    }

    /// Acknowledge a claimed task: it is done and removed.
    pub fn ack(&mut self, id: &str) -> Result<Task, QueueError> {
        let task = self
            .tasks
            .get(id)
            .ok_or_else(|| QueueError::NotFound(id.into()))?;
        if task.state != TaskState::Claimed {
            return Err(QueueError::NotClaimed(id.into()));
        }
        Ok(self.tasks.remove(id).unwrap())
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
        if task.attempts >= task.max_attempts {
            task.state = TaskState::Dead;
            let dead = self.tasks.remove(id).unwrap();
            self.dead.push(dead);
            Ok(TaskState::Dead)
        } else {
            task.state = TaskState::Queued;
            task.not_before = now + backoff_secs;
            task.claim_deadline = 0;
            Ok(TaskState::Queued)
        }
    }

    /// Return expired claims to the queued state.
    pub fn requeue_expired(&mut self, now: u64) -> usize {
        let mut n = 0;
        for task in self.tasks.values_mut() {
            if task.state == TaskState::Claimed && task.claim_deadline <= now {
                task.state = TaskState::Queued;
                task.claim_deadline = 0;
                n += 1;
            }
        }
        n
    }

    pub fn get(&self, id: &str) -> Option<&Task> {
        self.tasks.get(id)
    }

    pub fn dead_tasks(&self) -> &[Task] {
        &self.dead
    }
}

/// A task handed to a worker, with its claim deadline.
#[derive(Debug, Clone)]
pub struct ClaimedTask {
    pub task: Task,
    pub claim_deadline: u64,
}
