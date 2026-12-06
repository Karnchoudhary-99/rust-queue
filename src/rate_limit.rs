//! Per-queue rate limiting: a token bucket over enqueue intake.
//!
//! A queue with a rate limit accepts at most `rate_per_sec` new tasks
//! per second on average, with short bursts of up to `burst` tasks
//! allowed at once. The bucket refills continuously (`rate_per_sec`
//! tokens per second) and never holds more than `burst` tokens, so a
//! long-idle queue can absorb one burst, then settles back to the
//! steady rate. Enqueues that find the bucket empty are rejected —
//! the producer, not the queue, decides what to do next (retry later,
//! shed load), exactly like the capacity cap in `docs/capacity.md`.
//!
//! The clock is epoch seconds, taken from the enqueued task's
//! `created_at` (stamped by the server on intake — see
//! [`Queue::enqueue`](crate::queue::Queue::enqueue)). Passing the
//! time in, instead of reading a clock here, keeps the bucket
//! deterministic in tests: a test can move time forward just by
//! stamping later tasks.
//!
//! Only the *config* is durable: the bucket's token count and refill
//! time live in memory. A restart refills the burst — the same class
//! of reset as the lifetime stats counters (see `docs/queue-stats.md`),
//! and documented there rather than hidden.
use serde::{Deserialize, Serialize};

/// A per-queue intake rate: `rate_per_sec` new tasks per second on
/// average, with bursts of up to `burst` tasks at once. `None` on the
/// queue means no limit (the default).
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct RateLimit {
    /// Sustained intake rate in tasks per second. Must be finite and
    /// > 0 (see [`RateLimit::new`]).
    pub rate_per_sec: f64,
    /// Maximum burst: the bucket never holds more than this many
    /// tokens, so one burst can never exceed `burst` tasks. Must be
    /// >= 1.
    pub burst: u32,
}

impl RateLimit {
    /// Build a config. Returns `None` when the rate is not finite,
    /// is <= 0, or the burst is 0 — a zero rate would reject every
    /// enqueue forever and a zero burst would too; use `None` (no
    /// limit) instead. A fractional rate is fine: 0.5/s means one
    /// task every two seconds.
    pub fn new(rate_per_sec: f64, burst: u32) -> Option<Self> {
        let cfg = Self {
            rate_per_sec,
            burst,
        };
        if cfg.is_valid() {
            Some(cfg)
        } else {
            None
        }
    }

    /// Whether this config could ever admit a task: a finite rate
    /// above zero and a burst of at least one. Configs decoded from
    /// the wire or a journal are checked with this before they are
    /// applied — a stored `rate_per_sec: 0` must be rejected, not
    /// silently treated as "no limit".
    pub fn is_valid(&self) -> bool {
        self.rate_per_sec.is_finite() && self.rate_per_sec > 0.0 && self.burst >= 1
    }
}

/// A token bucket for one queue's intake. Created empty of config
/// (unlimited) and given a config by
/// [`Queue::set_rate_limit`](crate::queue::Queue::set_rate_limit).
#[derive(Debug, Clone, Copy)]
pub struct RateLimiter {
    config: Option<RateLimit>,
    /// Tokens currently in the bucket. Fractional: a rate of 0.5/s
    /// banks half a token per second, so a task is admitted every
    /// second refill — never rounded down to zero.
    tokens: f64,
    /// Epoch seconds of the last refill. 0 until the first refill,
    /// which is fine: the first refill at time `now` adds
    /// `now * rate` tokens and is capped at `burst` anyway.
    last_refill: u64,
}

impl RateLimiter {
    /// A fresh limiter: no config, no tokens, never refilled.
    pub fn new() -> Self {
        Self {
            config: None,
            tokens: 0.0,
            last_refill: 0,
        }
    }

    /// The config, if one is set.
    pub fn config(&self) -> Option<RateLimit> {
        self.config
    }

    /// Install (or clear, with `None`) the config. Setting a config
    /// refills the bucket to a full burst: a newly limited queue
    /// starts with its whole burst available, and re-setting the
    /// same config is a fresh burst, not a penalty for reconfiguring.
    /// Clearing the config empties the bucket — there is nothing to
    /// refill against without a rate.
    pub fn set_config(&mut self, config: Option<RateLimit>) {
        self.config = config;
        self.tokens = config.map(|c| c.burst as f64).unwrap_or(0.0);
        self.last_refill = 0;
    }

    /// Refill from the time since the last refill, capped at the
    /// burst. A clock that runs backwards (a task stamped earlier
    /// than the last refill) adds nothing — `saturating_sub` keeps
    /// the bucket from ever going negative on a skewed stamp.
    fn refill(&mut self, now: u64) {
        if let Some(cfg) = self.config {
            let elapsed = now.saturating_sub(self.last_refill) as f64;
            self.tokens = (self.tokens + elapsed * cfg.rate_per_sec).min(cfg.burst as f64);
            self.last_refill = now;
        }
    }

    /// Whether `n` tasks could be admitted right now — refills first,
    /// but takes no tokens. Used to check *before* journaling a
    /// durable enqueue, so a rejected enqueue leaves no record.
    pub fn has_tokens(&mut self, n: usize, now: u64) -> bool {
        if self.config.is_none() {
            return true;
        }
        self.refill(now);
        self.tokens >= n as f64
    }

    /// Admit `n` tasks if the bucket holds that many tokens after a
    /// refill, deducting them; `false` (nothing deducted) otherwise.
    /// With no config this always succeeds and deducts nothing.
    pub fn try_consume(&mut self, n: usize, now: u64) -> bool {
        if !self.has_tokens(n, now) {
            return false;
        }
        if self.config.is_some() {
            self.tokens -= n as f64;
        }
        true
    }

    /// Tokens available right now, after a refill — for inspection
    /// and tests. `None` when no limit is set.
    pub fn available(&mut self, now: u64) -> Option<f64> {
        self.config?;
        self.refill(now);
        Some(self.tokens)
    }
}

impl Default for RateLimiter {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn cfg() -> RateLimit {
        RateLimit::new(10.0, 5).unwrap()
    }

    #[test]
    fn invalid_configs_are_rejected() {
        assert_eq!(RateLimit::new(0.0, 5), None);
        assert_eq!(RateLimit::new(-1.0, 5), None);
        assert_eq!(RateLimit::new(f64::NAN, 5), None);
        assert_eq!(RateLimit::new(f64::INFINITY, 5), None);
        assert_eq!(RateLimit::new(10.0, 0), None);
        assert!(RateLimit::new(0.5, 1).is_some());
    }

    #[test]
    fn wire_decoded_invalid_config_is_caught_by_is_valid() {
        // A config that arrives as JSON is not built through
        // `new`, so the field check has to stand on its own.
        let zero = RateLimit {
            rate_per_sec: 0.0,
            burst: 5,
        };
        assert!(!zero.is_valid());
        let no_burst = RateLimit {
            rate_per_sec: 10.0,
            burst: 0,
        };
        assert!(!no_burst.is_valid());
    }

    #[test]
    fn unlimited_limiter_admits_everything() {
        let mut limiter = RateLimiter::new();
        assert!(limiter.try_consume(1000, 0));
        assert_eq!(limiter.available(0), None);
        assert_eq!(limiter.config(), None);
    }

    #[test]
    fn burst_is_available_at_once_then_empty() {
        let mut limiter = RateLimiter::new();
        limiter.set_config(Some(cfg()));
        // Burst of 5: five single consumes pass, the sixth fails.
        for _ in 0..5 {
            assert!(limiter.try_consume(1, 100));
        }
        assert!(!limiter.try_consume(1, 100));
        assert!(!limiter.has_tokens(1, 100));
    }

    #[test]
    fn refill_is_continuous_and_capped_at_burst() {
        let mut limiter = RateLimiter::new();
        limiter.set_config(Some(cfg()));
        // Drain the burst at t=100, then 1s at 10/s refills all 5.
        assert!(limiter.try_consume(5, 100));
        assert_eq!(limiter.available(101), Some(5.0));
        // A long idle never banks more than the burst.
        assert_eq!(limiter.available(10_000), Some(5.0));
    }

    #[test]
    fn fractional_rate_banks_part_tokens() {
        let mut limiter = RateLimiter::new();
        limiter.set_config(RateLimit::new(0.5, 1));
        assert!(limiter.try_consume(1, 100));
        // Half a token after 1s: not enough yet.
        assert!(!limiter.try_consume(1, 101));
        // Two seconds from the drain: a whole token again.
        assert!(limiter.try_consume(1, 102));
    }

    #[test]
    fn batch_consume_is_all_or_nothing() {
        let mut limiter = RateLimiter::new();
        limiter.set_config(Some(cfg()));
        // 3 tokens left after taking 2 of the 5-burst.
        assert!(limiter.try_consume(2, 100));
        assert!(!limiter.try_consume(4, 100));
        // The failed batch deducted nothing: 3 are still there.
        assert!(limiter.try_consume(3, 100));
    }

    #[test]
    fn resetting_config_refills_the_burst() {
        let mut limiter = RateLimiter::new();
        limiter.set_config(Some(cfg()));
        assert!(limiter.try_consume(5, 100));
        assert!(!limiter.has_tokens(1, 100));
        limiter.set_config(Some(cfg()));
        assert!(limiter.has_tokens(5, 100));
    }

    #[test]
    fn clearing_config_unlimits_and_empties() {
        let mut limiter = RateLimiter::new();
        limiter.set_config(Some(cfg()));
        limiter.set_config(None);
        assert_eq!(limiter.config(), None);
        assert!(limiter.try_consume(1000, 100));
    }

    #[test]
    fn backwards_clock_adds_no_tokens() {
        let mut limiter = RateLimiter::new();
        limiter.set_config(Some(cfg()));
        assert!(limiter.try_consume(5, 1000));
        // A task stamped earlier than the last refill must not
        // refill the bucket — or create tokens from thin air.
        assert!(!limiter.try_consume(1, 500));
    }
}
