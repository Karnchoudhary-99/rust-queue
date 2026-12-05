//! Priority aging (anti-starvation): a task that waits long enough
//! climbs the priority ladder, so a steady stream of high-priority
//! work cannot starve low-priority tasks forever.
//!
//! Aging is off by default and configured per queue (see
//! [`Queue::set_aging`](crate::queue::Queue::set_aging)): every
//! `boost_every_secs` seconds a task has waited since it was enqueued
//! earns it one priority step, up to `max_boosts` steps and never past
//! [`Priority::Critical`](crate::task::Priority::Critical). The boost
//! is *effective* priority only — the task's stored priority never
//! changes, so the climb is recomputed from the wait each time and a
//! task that is claimed, fails, and is requeued keeps aging from its
//! original enqueue time.
//!
//! Wait time accrues from enqueue (`created_at`), including any delay
//! or retry-backoff window: a task that waited a long time is old,
//! whatever kept it waiting. Only ready tasks can be claimed, so a
//! delayed task's boost only matters once its `not_before` passes.
use crate::task::Priority;
use serde::{Deserialize, Serialize};

/// How a queue ages waiting tasks. `None` on the queue means aging is
/// off and claim order is strict base priority, then FIFO.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct AgingConfig {
    /// Seconds of waiting that earn one priority step. Must be > 0
    /// (see [`AgingConfig::new`]).
    pub boost_every_secs: u64,
    /// Maximum steps a task can earn. A task at
    /// [`Priority::Critical`](crate::task::Priority::Critical) gains
    /// nothing further — the ladder tops out there.
    pub max_boosts: u32,
}

impl AgingConfig {
    /// Build a config. Returns `None` when `boost_every_secs` is 0 —
    /// a zero interval would divide by zero and means "boost
    /// instantly", which is never what an operator wants; use `None`
    /// (aging off) instead.
    pub fn new(boost_every_secs: u64, max_boosts: u32) -> Option<Self> {
        if boost_every_secs == 0 {
            None
        } else {
            Some(Self {
                boost_every_secs,
                max_boosts,
            })
        }
    }

    /// How many priority steps a task has earned after waiting
    /// `waited_secs` seconds: one per full `boost_every_secs`
    /// interval, capped at `max_boosts`.
    pub fn boosts_for(&self, waited_secs: u64) -> u32 {
        ((waited_secs / self.boost_every_secs) as u32).min(self.max_boosts)
    }

    /// The priority a task with base priority `base` is claimed at
    /// after waiting `waited_secs` seconds: base plus earned steps,
    /// capped at [`Priority::Critical`](crate::task::Priority::Critical).
    pub fn effective_priority(&self, base: Priority, waited_secs: u64) -> Priority {
        let boosted = (base as u8).saturating_add(self.boosts_for(waited_secs) as u8);
        match boosted.min(Priority::Critical as u8) {
            0 => Priority::Low,
            1 => Priority::Normal,
            2 => Priority::High,
            _ => Priority::Critical,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn cfg() -> AgingConfig {
        AgingConfig::new(60, 2).unwrap()
    }

    #[test]
    fn zero_interval_is_rejected() {
        assert_eq!(AgingConfig::new(0, 2), None);
        assert_eq!(AgingConfig::new(0, 0), None);
    }

    #[test]
    fn boosts_are_one_per_full_interval_capped() {
        let c = cfg();
        assert_eq!(c.boosts_for(0), 0);
        assert_eq!(c.boosts_for(59), 0);
        assert_eq!(c.boosts_for(60), 1);
        assert_eq!(c.boosts_for(119), 1);
        assert_eq!(c.boosts_for(120), 2);
        // Cap: even an hour of waiting earns at most max_boosts.
        assert_eq!(c.boosts_for(3600), 2);
    }

    #[test]
    fn zero_max_boosts_never_boosts() {
        let c = AgingConfig::new(60, 0).unwrap();
        assert_eq!(c.boosts_for(3600), 0);
        assert_eq!(
            c.effective_priority(Priority::Low, 3600),
            Priority::Low
        );
    }

    #[test]
    fn effective_priority_climbs_and_caps_at_critical() {
        let c = cfg();
        assert_eq!(
            c.effective_priority(Priority::Low, 60),
            Priority::Normal
        );
        assert_eq!(
            c.effective_priority(Priority::Low, 120),
            Priority::High
        );
        // Two steps from High would overshoot; the ladder tops out.
        assert_eq!(
            c.effective_priority(Priority::High, 120),
            Priority::Critical
        );
        assert_eq!(
            c.effective_priority(Priority::Critical, 3600),
            Priority::Critical
        );
        assert_eq!(
            c.effective_priority(Priority::Normal, 0),
            Priority::Normal
        );
    }

    #[test]
    fn config_round_trips_through_json() {
        let c = cfg();
        let line = serde_json::to_string(&c).unwrap();
        let back: AgingConfig = serde_json::from_str(&line).unwrap();
        assert_eq!(back, c);
    }
}
