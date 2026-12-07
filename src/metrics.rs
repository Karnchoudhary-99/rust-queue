//! Operation metrics: lock-free counters for everything the server
//! does, rendered as Prometheus text for the admin endpoint.
//!
//! Counters are `AtomicU64` so request handling never blocks on
//! metrics. Only totals are kept — rates and latency percentiles are
//! a job for the scraper, not the queue.
use std::sync::atomic::{AtomicU64, Ordering};

/// Counters for one server. Cheap to clone: clones share the counts.
#[derive(Debug, Default)]
pub struct Metrics {
    enqueued: AtomicU64,
    claimed: AtomicU64,
    acked: AtomicU64,
    failed: AtomicU64,
    dead_lettered: AtomicU64,
    schedules_registered: AtomicU64,
    schedules_cancelled: AtomicU64,
    schedules_fired: AtomicU64,
    duplicates: AtomicU64,
    /// Enqueues rejected because the queue was at its capacity cap.
    rejected: AtomicU64,
    /// Enqueues rejected because the queue's intake bucket was
    /// empty (rate limit). Kept apart from `rejected` so the two
    /// backpressure causes render under different `reason` labels
    /// of the same `rust_queue_rejected_total` metric.
    rate_limited: AtomicU64,
    /// Claims where aging lifted the task above its base priority —
    /// the task was claimed at an effective priority higher than the
    /// one it was enqueued with.
    aged_claims: AtomicU64,
    /// Acks that stored a task result (see
    /// [`TaskResult`](crate::result::TaskResult)).
    results_stored: AtomicU64,
    /// Claim extensions granted (see
    /// [`Queue::extend_claim`](crate::queue::Queue::extend_claim)).
    claims_extended: AtomicU64,
    /// Queue pause/resume changes (see
    /// [`Queue::set_paused`](crate::queue::Queue::set_paused)).
    /// Counts both directions — a pause and a resume are each one
    /// change, so an operator can see how often queues are frozen.
    pause_changes: AtomicU64,
    /// Task reprioritizations granted (see
    /// [`Queue::set_priority`](crate::queue::Queue::set_priority)).
    priority_changes: AtomicU64,
    /// Tasks cancelled (see
    /// [`Queue::cancel`](crate::queue::Queue::cancel)).
    cancelled: AtomicU64,
    /// Long-poll claims that waited and were served a task (see
    /// `docs/long-polling.md`).
    long_poll_served: AtomicU64,
    /// Long-poll claims that waited the full `wait_secs` and got
    /// nothing.
    long_poll_timeouts: AtomicU64,
    /// Tasks restored by a dump import (see
    /// [`Queue::import_tasks`](crate::queue::Queue::import_tasks)).
    imported: AtomicU64,
    /// Tasks skipped by a dump import (duplicates, expired tasks,
    /// unknown dependencies, cycles, over-cap — see
    /// [`Queue::import_tasks`](crate::queue::Queue::import_tasks)).
    import_skipped: AtomicU64,
    /// Authentication failures: wrong tokens on the wire
    /// (`authenticate` op) and on the admin endpoint (bad or missing
    /// `Authorization: Bearer` header), plus requests sent on an
    /// unauthenticated wire connection. A spike here is someone (or
    /// something) guessing — alert on it.
    auth_failures: AtomicU64,
    /// TLS handshakes completed (see `docs/tls.md`).
    tls_handshakes: AtomicU64,
    /// TLS handshakes that failed before any request was served:
    /// a plain client on a TLS port, a wrong CA, an expired cert.
    /// A spike here is a misconfigured client — or a probe.
    tls_handshake_failures: AtomicU64,
    errors: AtomicU64,
}

impl Metrics {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn inc_enqueued(&self) {
        self.enqueued.fetch_add(1, Ordering::Relaxed);
    }
    pub fn inc_claimed(&self) {
        self.claimed.fetch_add(1, Ordering::Relaxed);
    }
    pub fn inc_acked(&self) {
        self.acked.fetch_add(1, Ordering::Relaxed);
    }
    pub fn inc_failed(&self) {
        self.failed.fetch_add(1, Ordering::Relaxed);
    }
    pub fn inc_dead_lettered(&self) {
        self.dead_lettered.fetch_add(1, Ordering::Relaxed);
    }
    pub fn inc_schedules_registered(&self) {
        self.schedules_registered.fetch_add(1, Ordering::Relaxed);
    }
    pub fn inc_schedules_cancelled(&self) {
        self.schedules_cancelled.fetch_add(1, Ordering::Relaxed);
    }
    pub fn inc_schedules_fired(&self) {
        self.schedules_fired.fetch_add(1, Ordering::Relaxed);
    }
    /// A producer retry that matched an existing idempotency key —
    /// the enqueue stored nothing new.
    pub fn inc_duplicates(&self) {
        self.duplicates.fetch_add(1, Ordering::Relaxed);
    }
    /// An enqueue (or enqueue_many batch) rejected because the queue
    /// was at its capacity cap — backpressure, not a caller bug.
    /// Scheduled firings lost to a full queue are counted as errors
    /// by the scheduler, not here: this counter is for direct
    /// producer enqueues only.
    pub fn inc_rejected(&self) {
        self.rejected.fetch_add(1, Ordering::Relaxed);
    }
    /// An enqueue (or enqueue_many batch) rejected because the
    /// queue's intake bucket was empty — rate limiting, not a caller
    /// bug. Like [`Metrics::inc_rejected`], direct producer
    /// enqueues only; scheduled firings lost to the limit count as
    /// errors, not here.
    pub fn inc_rate_limited(&self) {
        self.rate_limited.fetch_add(1, Ordering::Relaxed);
    }
    /// A claim where priority aging lifted the task above its base
    /// priority (see [`AgingConfig`](crate::aging::AgingConfig)).
    pub fn inc_aged_claims(&self) {
        self.aged_claims.fetch_add(1, Ordering::Relaxed);
    }
    /// An ack that stored a task result.
    pub fn inc_results_stored(&self) {
        self.results_stored.fetch_add(1, Ordering::Relaxed);
    }
    /// A claim extension granted.
    pub fn inc_claims_extended(&self) {
        self.claims_extended.fetch_add(1, Ordering::Relaxed);
    }
    /// A queue pause or resume.
    pub fn inc_pause_changes(&self) {
        self.pause_changes.fetch_add(1, Ordering::Relaxed);
    }
    /// A task reprioritization granted.
    pub fn inc_priority_changes(&self) {
        self.priority_changes.fetch_add(1, Ordering::Relaxed);
    }
    /// A task cancellation granted.
    pub fn inc_cancelled(&self) {
        self.cancelled.fetch_add(1, Ordering::Relaxed);
    }
    /// A long-poll claim that waited and was served a task.
    pub fn inc_long_poll_served(&self) {
        self.long_poll_served.fetch_add(1, Ordering::Relaxed);
    }
    /// A long-poll claim that waited the full `wait_secs` and got
    /// nothing.
    pub fn inc_long_poll_timeouts(&self) {
        self.long_poll_timeouts.fetch_add(1, Ordering::Relaxed);
    }
    /// Tasks restored by a dump import. Counts tasks, not import
    /// calls — one import of 50 tasks adds 50.
    pub fn add_imported(&self, n: u64) {
        self.imported.fetch_add(n, Ordering::Relaxed);
    }
    /// Tasks skipped by a dump import. Counts tasks, not import
    /// calls, like [`Metrics::add_imported`].
    pub fn add_import_skipped(&self, n: u64) {
        self.import_skipped.fetch_add(n, Ordering::Relaxed);
    }
    pub fn inc_auth_failures(&self) {
        self.auth_failures.fetch_add(1, Ordering::Relaxed);
    }
    /// A TLS handshake completed (see `docs/tls.md`).
    pub fn inc_tls_handshakes(&self) {
        self.tls_handshakes.fetch_add(1, Ordering::Relaxed);
    }
    /// A TLS handshake failed before any request was served.
    pub fn inc_tls_handshake_failures(&self) {
        self.tls_handshake_failures.fetch_add(1, Ordering::Relaxed);
    }
    pub fn inc_errors(&self) {
        self.errors.fetch_add(1, Ordering::Relaxed);
    }

    /// A plain snapshot of every counter.
    pub fn snapshot(&self) -> MetricsSnapshot {
        MetricsSnapshot {
            enqueued: self.enqueued.load(Ordering::Relaxed),
            claimed: self.claimed.load(Ordering::Relaxed),
            acked: self.acked.load(Ordering::Relaxed),
            failed: self.failed.load(Ordering::Relaxed),
            dead_lettered: self.dead_lettered.load(Ordering::Relaxed),
            schedules_registered: self.schedules_registered.load(Ordering::Relaxed),
            schedules_cancelled: self.schedules_cancelled.load(Ordering::Relaxed),
            schedules_fired: self.schedules_fired.load(Ordering::Relaxed),
            duplicates: self.duplicates.load(Ordering::Relaxed),
            rejected: self.rejected.load(Ordering::Relaxed),
            rate_limited: self.rate_limited.load(Ordering::Relaxed),
            aged_claims: self.aged_claims.load(Ordering::Relaxed),
            results_stored: self.results_stored.load(Ordering::Relaxed),
            claims_extended: self.claims_extended.load(Ordering::Relaxed),
            pause_changes: self.pause_changes.load(Ordering::Relaxed),
            priority_changes: self.priority_changes.load(Ordering::Relaxed),
            cancelled: self.cancelled.load(Ordering::Relaxed),
            long_poll_served: self.long_poll_served.load(Ordering::Relaxed),
            long_poll_timeouts: self.long_poll_timeouts.load(Ordering::Relaxed),
            imported: self.imported.load(Ordering::Relaxed),
            import_skipped: self.import_skipped.load(Ordering::Relaxed),
            auth_failures: self.auth_failures.load(Ordering::Relaxed),
            tls_handshakes: self.tls_handshakes.load(Ordering::Relaxed),
            tls_handshake_failures: self.tls_handshake_failures.load(Ordering::Relaxed),
            errors: self.errors.load(Ordering::Relaxed),
        }
    }

    /// Prometheus text exposition for the counters. Per-queue gauges
    /// are appended by the caller via [`MetricsSnapshot::render_with_queues`].
    pub fn render_prometheus(&self) -> String {
        self.snapshot().render_with_queues(&[])
    }
}

/// A point-in-time copy of every counter.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct MetricsSnapshot {
    pub enqueued: u64,
    pub claimed: u64,
    pub acked: u64,
    pub failed: u64,
    pub dead_lettered: u64,
    pub schedules_registered: u64,
    pub schedules_cancelled: u64,
    pub schedules_fired: u64,
    /// Duplicate enqueues skipped by idempotency key.
    pub duplicates: u64,
    /// Enqueues rejected because the queue was at capacity.
    pub rejected: u64,
    /// Enqueues rejected because the intake bucket was empty.
    pub rate_limited: u64,
    /// Claims where aging lifted the task above its base priority.
    pub aged_claims: u64,
    /// Acks that stored a task result.
    pub results_stored: u64,
    /// Claim extensions granted.
    pub claims_extended: u64,
    /// Queue pause/resume changes.
    pub pause_changes: u64,
    /// Task reprioritizations granted.
    pub priority_changes: u64,
    /// Tasks cancelled.
    pub cancelled: u64,
    /// Long-poll claims that waited and were served a task.
    pub long_poll_served: u64,
    /// Long-poll claims that waited the full `wait_secs` and got
    /// nothing.
    pub long_poll_timeouts: u64,
    /// Tasks restored by a dump import.
    pub imported: u64,
    /// Tasks skipped by a dump import.
    pub import_skipped: u64,
    /// Authentication failures (wrong token / missing header /
    /// unauthenticated connection).
    pub auth_failures: u64,
    /// TLS handshakes completed.
    pub tls_handshakes: u64,
    /// TLS handshakes that failed before any request was served.
    pub tls_handshake_failures: u64,
    pub errors: u64,
}

impl MetricsSnapshot {
    /// Render counters plus one gauge set per queue:
    /// `rust_queue_queued{queue="x"}`, `..._claimed`, `..._delayed`,
    /// `..._dead`. Queues are the `(name, queued, claimed, delayed,
    /// dead)` tuples from the server.
    /// Render every counter plus one gauge sample per queue:
    /// `(name, queued, claimed, delayed, waiting, dead)`.
    pub fn render_with_queues(
        &self,
        queues: &[(&str, usize, usize, usize, usize, usize)],
    ) -> String {
        let mut out = String::new();
        let counters = [
            (
                "rust_queue_enqueued_total",
                self.enqueued,
                "Tasks enqueued.",
            ),
            ("rust_queue_claimed_total", self.claimed, "Tasks claimed."),
            ("rust_queue_acked_total", self.acked, "Tasks acknowledged."),
            (
                "rust_queue_failed_total",
                self.failed,
                "Tasks failed (retried or dead-lettered).",
            ),
            (
                "rust_queue_dead_lettered_total",
                self.dead_lettered,
                "Tasks dead-lettered.",
            ),
            (
                "rust_queue_schedules_registered_total",
                self.schedules_registered,
                "Schedules registered.",
            ),
            (
                "rust_queue_schedules_cancelled_total",
                self.schedules_cancelled,
                "Schedules cancelled.",
            ),
            (
                "rust_queue_schedules_fired_total",
                self.schedules_fired,
                "Scheduled tasks fired.",
            ),
            (
                "rust_queue_duplicates_total",
                self.duplicates,
                "Duplicate enqueues skipped by idempotency key.",
            ),
            (
                "rust_queue_aged_claims_total",
                self.aged_claims,
                "Claims where priority aging lifted the task above its base priority.",
            ),
            (
                "rust_queue_results_stored_total",
                self.results_stored,
                "Acks that stored a task result.",
            ),
            (
                "rust_queue_claims_extended_total",
                self.claims_extended,
                "Claim extensions granted.",
            ),
            (
                "rust_queue_pause_changes_total",
                self.pause_changes,
                "Queue pause/resume changes.",
            ),
            (
                "rust_queue_priority_changes_total",
                self.priority_changes,
                "Task reprioritizations granted.",
            ),
            (
                "rust_queue_cancelled_total",
                self.cancelled,
                "Tasks cancelled.",
            ),
            (
                "rust_queue_long_poll_served_total",
                self.long_poll_served,
                "Long-poll claims that waited and were served a task.",
            ),
            (
                "rust_queue_long_poll_timeouts_total",
                self.long_poll_timeouts,
                "Long-poll claims that waited the full wait_secs and got nothing.",
            ),
            (
                "rust_queue_imported_total",
                self.imported,
                "Tasks restored by a dump import.",
            ),
            (
                "rust_queue_import_skipped_total",
                self.import_skipped,
                "Tasks skipped by a dump import.",
            ),
            (
                "rust_queue_auth_failures_total",
                self.auth_failures,
                "Authentication failures (wrong token, missing header, unauthenticated connection).",
            ),
            (
                "rust_queue_tls_handshakes_total",
                self.tls_handshakes,
                "TLS handshakes completed.",
            ),
            (
                "rust_queue_tls_handshake_failures_total",
                self.tls_handshake_failures,
                "TLS handshakes that failed before any request was served.",
            ),
            (
                "rust_queue_errors_total",
                self.errors,
                "Requests answered with an error.",
            ),
        ];
        for (name, value, help) in counters {
            out.push_str(&format!(
                "# HELP {name} {help}\n# TYPE {name} counter\n{name} {value}\n"
            ));
        }
        // Rejections carry a reason label so new backpressure causes
        // can be added without renaming the metric. "full" is a queue
        // at its capacity cap; "rate_limited" is an empty intake
        // bucket.
        out.push_str(
            "# HELP rust_queue_rejected_total Enqueues rejected by backpressure.\n# TYPE rust_queue_rejected_total counter\n",
        );
        out.push_str(&format!(
            "rust_queue_rejected_total{{reason=\"full\"}} {}\n",
            self.rejected
        ));
        out.push_str(&format!(
            "rust_queue_rejected_total{{reason=\"rate_limited\"}} {}\n",
            self.rate_limited
        ));
        for (name, help) in [
            ("rust_queue_queued", "Ready-to-claim tasks per queue."),
            ("rust_queue_claimed", "Claimed tasks per queue."),
            ("rust_queue_delayed", "Delayed tasks per queue."),
            (
                "rust_queue_waiting",
                "Tasks blocked on unfinished dependencies per queue.",
            ),
            ("rust_queue_dead", "Dead-lettered tasks per queue."),
        ] {
            out.push_str(&format!("# HELP {name} {help}\n# TYPE {name} gauge\n"));
        }
        for (queue, queued, claimed, delayed, waiting, dead) in queues {
            out.push_str(&format!(
                "rust_queue_queued{{queue=\"{queue}\"}} {queued}\n"
            ));
            out.push_str(&format!(
                "rust_queue_claimed{{queue=\"{queue}\"}} {claimed}\n"
            ));
            out.push_str(&format!(
                "rust_queue_delayed{{queue=\"{queue}\"}} {delayed}\n"
            ));
            out.push_str(&format!(
                "rust_queue_waiting{{queue=\"{queue}\"}} {waiting}\n"
            ));
            out.push_str(&format!("rust_queue_dead{{queue=\"{queue}\"}} {dead}\n"));
        }
        out
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn counters_accumulate_and_snapshot() {
        let m = Metrics::new();
        m.inc_enqueued();
        m.inc_enqueued();
        m.inc_claimed();
        m.inc_dead_lettered();
        m.inc_duplicates();
        let snap = m.snapshot();
        assert_eq!(snap.enqueued, 2);
        assert_eq!(snap.claimed, 1);
        assert_eq!(snap.acked, 0);
        assert_eq!(snap.dead_lettered, 1);
        assert_eq!(snap.duplicates, 1);
    }

    #[test]
    fn duplicates_counter_renders() {
        let m = Metrics::new();
        m.inc_duplicates();
        assert!(m
            .render_prometheus()
            .contains("rust_queue_duplicates_total 1\n"));
    }

    #[test]
    fn aged_claims_counter_renders() {
        let m = Metrics::new();
        m.inc_aged_claims();
        m.inc_aged_claims();
        let snap = m.snapshot();
        assert_eq!(snap.aged_claims, 2);
        assert!(m
            .render_prometheus()
            .contains("rust_queue_aged_claims_total 2\n"));
    }

    #[test]
    fn results_stored_counter_renders() {
        let m = Metrics::new();
        m.inc_results_stored();
        let snap = m.snapshot();
        assert_eq!(snap.results_stored, 1);
        assert!(m
            .render_prometheus()
            .contains("rust_queue_results_stored_total 1\n"));
    }

    #[test]
    fn pause_changes_counter_renders() {
        let m = Metrics::new();
        m.inc_pause_changes();
        m.inc_pause_changes();
        let snap = m.snapshot();
        assert_eq!(snap.pause_changes, 2);
        assert!(m
            .render_prometheus()
            .contains("rust_queue_pause_changes_total 2\n"));
    }

    #[test]
    fn priority_changes_counter_renders() {
        let m = Metrics::new();
        m.inc_priority_changes();
        let snap = m.snapshot();
        assert_eq!(snap.priority_changes, 1);
        assert!(m
            .render_prometheus()
            .contains("rust_queue_priority_changes_total 1\n"));
    }

    #[test]
    fn cancelled_counter_renders() {
        let m = Metrics::new();
        m.inc_cancelled();
        m.inc_cancelled();
        let snap = m.snapshot();
        assert_eq!(snap.cancelled, 2);
        assert!(m
            .render_prometheus()
            .contains("rust_queue_cancelled_total 2\n"));
    }

    #[test]
    fn long_poll_counters_render() {
        let m = Metrics::new();
        m.inc_long_poll_served();
        m.inc_long_poll_timeouts();
        m.inc_long_poll_timeouts();
        let snap = m.snapshot();
        assert_eq!(snap.long_poll_served, 1);
        assert_eq!(snap.long_poll_timeouts, 2);
        let text = m.render_prometheus();
        assert!(text.contains("rust_queue_long_poll_served_total 1\n"));
        assert!(text.contains("rust_queue_long_poll_timeouts_total 2\n"));
    }

    #[test]
    fn rejected_counter_renders_with_full_reason() {
        let m = Metrics::new();
        m.inc_rejected();
        m.inc_rejected();
        let snap = m.snapshot();
        assert_eq!(snap.rejected, 2);
        assert!(m
            .render_prometheus()
            .contains("rust_queue_rejected_total{reason=\"full\"} 2\n"));
    }

    #[test]
    fn rate_limited_counter_renders_with_own_reason() {
        let m = Metrics::new();
        m.inc_rate_limited();
        let snap = m.snapshot();
        assert_eq!(snap.rate_limited, 1);
        assert_eq!(snap.rejected, 0);
        let text = m.render_prometheus();
        assert!(text.contains("rust_queue_rejected_total{reason=\"rate_limited\"} 1\n"));
        assert!(text.contains("rust_queue_rejected_total{reason=\"full\"} 0\n"));
    }

    #[test]
    fn prometheus_render_has_counters_and_queue_gauges() {
        let m = Metrics::new();
        m.inc_enqueued();
        m.inc_schedules_fired();
        let text = m
            .snapshot()
            .render_with_queues(&[("emails", 2, 1, 0, 1, 3)]);
        assert!(text.contains("rust_queue_enqueued_total 1\n"));
        assert!(text.contains("rust_queue_schedules_fired_total 1\n"));
        assert!(text.contains("rust_queue_queued{queue=\"emails\"} 2\n"));
        assert!(text.contains("rust_queue_claimed{queue=\"emails\"} 1\n"));
        assert!(text.contains("rust_queue_waiting{queue=\"emails\"} 1\n"));
        assert!(text.contains("rust_queue_dead{queue=\"emails\"} 3\n"));
        assert!(text.contains("# TYPE rust_queue_enqueued_total counter\n"));
        assert!(text.contains("# TYPE rust_queue_queued gauge\n"));
    }

    #[test]
    fn empty_queues_render_no_gauge_samples() {
        let text = Metrics::new().render_prometheus();
        assert!(text.contains("rust_queue_enqueued_total 0\n"));
        assert!(!text.contains("rust_queue_queued{"));
    }
}
