//! Task results: what a finished task produced.
//!
//! A worker that finishes a task can hand back a result — a JSON value
//! such as `{"rows_written": 42}` or `{"url": "https://…"}` — and the
//! producer (or an operator) can fetch it later with the `get_result`
//! wire op. Results are deliberately small and short-lived: a queue
//! keeps at most [`MAX_STORED_RESULTS`] of them, oldest first out, so
//! a fast producer can never grow the result store without bound.
//! Results are not a database — they are a rendezvous: fetch the
//! result soon after the task finishes, then move on. A queue purge
//! drops its results too.
use serde::{Deserialize, Serialize};

/// Maximum results kept per queue. The 101st stored result evicts the
/// oldest one. Bounded so a queue that acks thousands of tasks a
/// minute keeps a flat memory footprint; 100 is enough for the
/// "what did my last batch produce" use case without pretending to be
/// durable history (durably stored results are journaled and snapshotted
/// like everything else, but the cap still applies on replay).
pub const MAX_STORED_RESULTS: usize = 100;

/// The outcome of one finished task, as stored by the queue.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TaskResult {
    /// The id of the task that produced this result.
    pub id: String,
    /// The queue the task ran in.
    pub queue: String,
    /// The value the worker returned (whatever the handler produced).
    pub result: serde_json::Value,
    /// Epoch second the task was acknowledged with this result.
    pub finished_at: u64,
    /// Attempts the task took, including the successful one.
    pub attempts: u32,
}

impl TaskResult {
    pub fn new(
        id: impl Into<String>,
        queue: impl Into<String>,
        result: serde_json::Value,
        finished_at: u64,
        attempts: u32,
    ) -> Self {
        Self {
            id: id.into(),
            queue: queue.into(),
            result,
            finished_at,
            attempts,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn result_round_trips_through_json() {
        let r = TaskResult::new(
            "t1",
            "emails",
            serde_json::json!({"rows": 42}),
            1_700_000_000,
            2,
        );
        let line = serde_json::to_string(&r).unwrap();
        let back: TaskResult = serde_json::from_str(&line).unwrap();
        assert_eq!(back, r);
    }
}
