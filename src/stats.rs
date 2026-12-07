//! Queue statistics: live depth, lifetime counters, and timing.
//!
//! `status` tells an operator how deep a queue is right now; stats
//! answer the follow-up questions — how fast is it moving, how long
//! do tasks wait before a worker picks them up, and how long does
//! the work itself take. Two timing distributions are kept:
//!
//! - **wait**: from a task's `created_at` to its *first* claim —
//!   the queueing delay a producer's task actually experiences.
//!   Re-claims after an expired lease or a retry do not add samples:
//!   the task already waited once, and counting it again would
//!   double-count one piece of work.
//! - **processing**: from a claim's start to its ack — how long the
//!   worker held the task. Only claims that end in an ack contribute:
//!   a failed task was not processed, it was abandoned, so its time
//!   says nothing about processing speed.
//!
//! Both are whole seconds (the queue clock is epoch seconds) and are
//! summarised as count / total / min / max, with the mean derived.
//! No percentiles: the queue keeps no per-task history, so a
//! percentile would need a reservoir the queue does not have —
//! min/max/mean is the honest summary of what is actually stored.
//!
//! Lifetime counters (`total_enqueued`, `total_acked`, …) are
//! in-memory: they count what happened since this process loaded
//! the queue, and reset to 0 on a restart — like the Prometheus
//! counters in [`crate::metrics::Metrics`]. Live depth (queued /
//! claimed / dead / …) is recomputed from the tasks themselves, so
//! it survives a restart; the counters do not, and the docs say so
//! rather than pretending otherwise.
use crate::rate_limit::RateLimit;
use serde::{Deserialize, Serialize};

/// Timing samples for one phase (waiting or processing), in whole
/// seconds. `mean_secs` is derived, not stored — the stored fields
/// are the raw aggregates, so a serialized snapshot stays exact.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct TimingStats {
    /// Samples recorded so far.
    pub count: u64,
    /// Sum of all sampled seconds.
    pub total_secs: u64,
    /// Shortest sampled phase (0 when no sample yet).
    pub min_secs: u64,
    /// Longest sampled phase (0 when no sample yet).
    pub max_secs: u64,
}

impl TimingStats {
    /// Record one phase duration, in whole seconds.
    pub fn record(&mut self, secs: u64) {
        if self.count == 0 {
            self.min_secs = secs;
            self.max_secs = secs;
        } else {
            self.min_secs = self.min_secs.min(secs);
            self.max_secs = self.max_secs.max(secs);
        }
        self.count += 1;
        self.total_secs += secs;
    }

    /// Mean phase duration in seconds; 0.0 when nothing was sampled.
    pub fn mean_secs(&self) -> f64 {
        if self.count == 0 {
            0.0
        } else {
            self.total_secs as f64 / self.count as f64
        }
    }
}

/// A point-in-time view of one queue: live depth, lifetime totals,
/// and wait / processing timing. Produced by
/// [`Queue::stats`](crate::queue::Queue::stats); see that method
/// and `docs/queue-stats.md` for what each field counts.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct QueueStats {
    pub queue: String,
    /// Ready-to-claim tasks (queued, not delayed, deps satisfied).
    pub queued: usize,
    /// Tasks currently held by a worker.
    pub claimed: usize,
    /// Queued tasks whose `not_before` is still in the future.
    pub delayed: usize,
    /// Queued tasks blocked on unfinished dependencies.
    pub waiting: usize,
    /// Dead-lettered tasks.
    pub dead: usize,
    /// Stored results kept for finished tasks (at most
    /// [`MAX_STORED_RESULTS`](crate::result::MAX_STORED_RESULTS)).
    pub results_stored: usize,
    /// Tasks that entered the live queue since this process loaded
    /// it (enqueues, batches, and dead-letter requeues; idempotent
    /// duplicates do not count — nothing was stored). Resets on
    /// restart; live depth above is the durable part.
    pub total_enqueued: u64,
    /// Claims made since this process loaded the queue (including
    /// re-claims after an expired lease or a retry). Resets on
    /// restart.
    pub total_claimed: u64,
    /// Acks since this process loaded the queue. Resets on restart.
    pub total_acked: u64,
    /// Fails since this process loaded the queue (retries and
    /// dead-letters both). Resets on restart.
    pub total_failed: u64,
    /// Tasks dead-lettered since this process loaded the queue.
    /// Resets on restart.
    pub total_dead_lettered: u64,
    /// Tasks dropped by the expiry sweep since this process loaded
    /// the queue. Resets on restart.
    pub total_expired: u64,
    /// Tasks cancelled since this process loaded the queue (see
    /// [`Queue::cancel`](crate::queue::Queue::cancel)). Resets on
    /// restart.
    #[serde(default)]
    pub total_cancelled: u64,
    /// Wait distribution: created to first claim, in seconds.
    pub wait: TimingStats,
    /// Processing distribution: claim start to ack, in seconds.
    pub processing: TimingStats,
    /// Age of the oldest queued task in seconds (`None` when
    /// nothing is queued). Measured from `created_at`, so a delayed
    /// task counts from when it was enqueued, not from when it
    /// becomes claimable.
    pub oldest_queued_age_secs: Option<u64>,
    /// Age of the oldest currently-claimed task in seconds (`None`
    /// when nothing is claimed). Measured from the claim's start,
    /// so it is how long a worker has held the task. A task claimed
    /// before a restart has no recorded claim start and is skipped
    /// — the age is a lower bound over the claims this process made.
    pub oldest_claimed_age_secs: Option<u64>,
    /// Whether the queue is paused (claims blocked).
    pub paused: bool,
    /// The live-task cap, if one is set.
    pub max_depth: Option<usize>,
    /// The intake rate limit, if one is set. Defaults to `None`
    /// for stats from older servers (which had no rate limiting).
    #[serde(default)]
    pub rate_limit: Option<RateLimit>,
}

impl QueueStats {
    /// All-zero stats for a queue that was never seen: what the
    /// `queue_stats` wire op answers for an unknown queue, so a
    /// stats check never creates the queue it inspects.
    pub fn empty(queue: impl Into<String>) -> Self {
        Self {
            queue: queue.into(),
            queued: 0,
            claimed: 0,
            delayed: 0,
            waiting: 0,
            dead: 0,
            results_stored: 0,
            total_enqueued: 0,
            total_claimed: 0,
            total_acked: 0,
            total_failed: 0,
            total_dead_lettered: 0,
            total_expired: 0,
            total_cancelled: 0,
            wait: TimingStats::default(),
            processing: TimingStats::default(),
            oldest_queued_age_secs: None,
            oldest_claimed_age_secs: None,
            paused: false,
            max_depth: None,
            rate_limit: None,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn timing_stats_record_tracks_min_max_and_mean() {
        let mut stats = TimingStats::default();
        assert_eq!(stats.mean_secs(), 0.0);
        stats.record(10);
        assert_eq!((stats.count, stats.min_secs, stats.max_secs), (1, 10, 10));
        assert_eq!(stats.mean_secs(), 10.0);
        stats.record(2);
        stats.record(6);
        assert_eq!((stats.count, stats.min_secs, stats.max_secs), (3, 2, 10));
        assert_eq!(stats.total_secs, 18);
        assert_eq!(stats.mean_secs(), 6.0);
    }

    #[test]
    fn timing_stats_serializes_and_round_trips() {
        let mut stats = TimingStats::default();
        stats.record(4);
        stats.record(8);
        let line = serde_json::to_string(&stats).unwrap();
        let back: TimingStats = serde_json::from_str(&line).unwrap();
        assert_eq!(back, stats);
        assert_eq!(back.mean_secs(), 6.0);
    }

    #[test]
    fn empty_stats_are_all_zero_with_no_ages() {
        let stats = QueueStats::empty("emails");
        assert_eq!(stats.queue, "emails");
        assert_eq!(stats.queued, 0);
        assert_eq!(stats.total_enqueued, 0);
        assert_eq!(stats.wait.count, 0);
        assert_eq!(stats.oldest_queued_age_secs, None);
        assert_eq!(stats.oldest_claimed_age_secs, None);
        assert!(!stats.paused);
        assert_eq!(stats.max_depth, None);
    }

    #[test]
    fn queue_stats_serializes_and_round_trips() {
        let mut stats = QueueStats::empty("emails");
        stats.queued = 2;
        stats.total_enqueued = 5;
        stats.wait.record(3);
        stats.oldest_queued_age_secs = Some(42);
        let line = serde_json::to_string(&stats).unwrap();
        let back: QueueStats = serde_json::from_str(&line).unwrap();
        assert_eq!(back.queue, "emails");
        assert_eq!(back.queued, 2);
        assert_eq!(back.total_enqueued, 5);
        assert_eq!(back.wait.count, 1);
        assert_eq!(back.wait.mean_secs(), 3.0);
        assert_eq!(back.oldest_queued_age_secs, Some(42));
    }
}
