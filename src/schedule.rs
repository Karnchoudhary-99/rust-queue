//! Recurring scheduled jobs: a schedule re-enqueues a task into a
//! queue every `interval_secs` seconds, until cancelled.
//!
//! A [`Schedule`] is a template (queue, payload, priority, max
//! attempts) plus the timing state (`next_run_at`, `runs`). The
//! [`ScheduleRegistry`] owns all schedules for a server and decides
//! which ones are due; the server's ticker thread asks it once a
//! second and enqueues one task per due schedule.
//!
//! Missed runs are skipped, never backfilled: if the server was down
//! (or a tick was late) for several intervals, the schedule fires once
//! at the next sweep and its `next_run_at` jumps forward past the
//! missed slots. A schedule that fires while the server is down does
//! not produce a burst of catch-up tasks on restart.
use crate::task::{Priority, Task};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;

/// What can go wrong when registering a schedule.
#[derive(Debug, thiserror::Error)]
pub enum ScheduleError {
    #[error("interval_secs must be at least 1, got {0}")]
    IntervalTooSmall(u64),
    #[error("schedule {0} not found")]
    NotFound(String),
}

/// A recurring job template.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Schedule {
    /// Server-assigned id (`sched-1`, `sched-2`, ...).
    pub id: String,
    /// Queue each fired task lands in.
    pub queue: String,
    /// Payload copied into every fired task.
    pub payload: serde_json::Value,
    pub priority: Priority,
    pub max_attempts: u32,
    /// Seconds between firings.
    pub interval_secs: u64,
    /// Epoch second of the next firing.
    pub next_run_at: u64,
    /// Tasks fired so far.
    pub runs: u64,
}

impl Schedule {
    /// Build the task this schedule fires on run `run_no`
    /// (1-based). The id embeds the schedule id and run number so
    /// fired tasks are unique and traceable back to their schedule.
    pub fn fired_task(&self, run_no: u64) -> Task {
        Task::new(
            format!("{}-{}", self.id, run_no),
            self.queue.clone(),
            self.payload.clone(),
        )
        .with_priority(self.priority)
        .with_max_attempts(self.max_attempts)
    }
}

/// All schedules for one server.
#[derive(Debug, Default)]
pub struct ScheduleRegistry {
    schedules: HashMap<String, Schedule>,
    next_id: u64,
}

impl ScheduleRegistry {
    pub fn new() -> Self {
        Self::default()
    }

    /// Register a new schedule. The first firing is `interval_secs`
    /// after `now` — a schedule never fires immediately on creation.
    pub fn add(
        &mut self,
        queue: impl Into<String>,
        payload: serde_json::Value,
        priority: Priority,
        max_attempts: u32,
        interval_secs: u64,
        now: u64,
    ) -> Result<Schedule, ScheduleError> {
        if interval_secs == 0 {
            return Err(ScheduleError::IntervalTooSmall(interval_secs));
        }
        self.next_id += 1;
        let schedule = Schedule {
            id: format!("sched-{}", self.next_id),
            queue: queue.into(),
            payload,
            priority,
            max_attempts: max_attempts.max(1),
            interval_secs,
            next_run_at: now + interval_secs,
            runs: 0,
        };
        self.schedules.insert(schedule.id.clone(), schedule.clone());
        Ok(schedule)
    }

    /// Cancel a schedule. Returns false when the id is unknown.
    pub fn remove(&mut self, id: &str) -> bool {
        self.schedules.remove(id).is_some()
    }

    pub fn get(&self, id: &str) -> Option<&Schedule> {
        self.schedules.get(id)
    }

    /// All schedules, sorted by id.
    pub fn list(&self) -> Vec<Schedule> {
        let mut out: Vec<Schedule> = self.schedules.values().cloned().collect();
        out.sort_by(|a, b| a.id.cmp(&b.id));
        out
    }

    /// Schedules due at `now`, with their `next_run_at` advanced past
    /// any missed slots and `runs` incremented. Each returned schedule
    /// fires exactly one task; missed intervals are skipped.
    pub fn take_due(&mut self, now: u64) -> Vec<Schedule> {
        let mut due: Vec<Schedule> = Vec::new();
        for schedule in self.schedules.values_mut() {
            if schedule.next_run_at <= now {
                let missed = (now - schedule.next_run_at) / schedule.interval_secs;
                schedule.next_run_at += (missed + 1) * schedule.interval_secs;
                schedule.runs += 1;
                due.push(schedule.clone());
            }
        }
        due.sort_by(|a, b| a.id.cmp(&b.id));
        due
    }

    pub fn len(&self) -> usize {
        self.schedules.len()
    }

    pub fn is_empty(&self) -> bool {
        self.schedules.is_empty()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn registry() -> ScheduleRegistry {
        ScheduleRegistry::new()
    }

    #[test]
    fn add_assigns_ids_and_first_run_after_interval() {
        let mut reg = registry();
        let s = reg
            .add(
                "q",
                serde_json::json!({"job": "x"}),
                Priority::Normal,
                3,
                60,
                1000,
            )
            .unwrap();
        assert_eq!(s.id, "sched-1");
        assert_eq!(s.next_run_at, 1060);
        assert_eq!(s.runs, 0);
        let s2 = reg
            .add("q", serde_json::json!({}), Priority::High, 1, 10, 1000)
            .unwrap();
        assert_eq!(s2.id, "sched-2");
    }

    #[test]
    fn zero_interval_is_rejected() {
        let mut reg = registry();
        let err = reg
            .add("q", serde_json::json!({}), Priority::Normal, 3, 0, 1000)
            .unwrap_err();
        assert!(matches!(err, ScheduleError::IntervalTooSmall(0)));
    }

    #[test]
    fn take_due_fires_once_and_advances() {
        let mut reg = registry();
        reg.add("q", serde_json::json!({}), Priority::Normal, 3, 10, 1000)
            .unwrap();
        assert!(reg.take_due(1005).is_empty());
        let due = reg.take_due(1010);
        assert_eq!(due.len(), 1);
        assert_eq!(due[0].runs, 1);
        assert_eq!(due[0].next_run_at, 1020);
        assert!(reg.take_due(1015).is_empty());
    }

    #[test]
    fn missed_intervals_are_skipped_not_backfilled() {
        let mut reg = registry();
        reg.add("q", serde_json::json!({}), Priority::Normal, 3, 10, 1000)
            .unwrap();
        // Three intervals pass with no sweep: one firing, next run jumps
        // past the missed slots.
        let due = reg.take_due(1035);
        assert_eq!(due.len(), 1);
        assert_eq!(due[0].runs, 1);
        assert_eq!(due[0].next_run_at, 1040);
    }

    #[test]
    fn fired_task_id_embeds_schedule_and_run() {
        let mut reg = registry();
        let s = reg
            .add(
                "emails",
                serde_json::json!({"to": "a@b.c"}),
                Priority::High,
                2,
                30,
                0,
            )
            .unwrap();
        let task = s.fired_task(3);
        assert_eq!(task.id, "sched-1-3");
        assert_eq!(task.queue, "emails");
        assert_eq!(task.priority, Priority::High);
        assert_eq!(task.max_attempts, 2);
    }

    #[test]
    fn remove_and_list() {
        let mut reg = registry();
        reg.add("q", serde_json::json!({}), Priority::Normal, 3, 10, 0)
            .unwrap();
        reg.add("q", serde_json::json!({}), Priority::Normal, 3, 10, 0)
            .unwrap();
        assert_eq!(reg.len(), 2);
        assert!(reg.remove("sched-1"));
        assert!(!reg.remove("sched-1"));
        assert_eq!(reg.list().len(), 1);
        assert_eq!(reg.list()[0].id, "sched-2");
    }
}
