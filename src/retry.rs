//! Retry policies: how long a failed task waits before it can be
//! claimed again.
//!
//! A policy lives on the [`Task`](crate::task::Task) and is evaluated
//! on every failure, so each task carries its own retry behaviour
//! instead of the whole queue sharing one fixed backoff. The delay
//! grows with the attempt number (`attempt` is 1-based: the count of
//! attempts already made, which the claim step incremented before the
//! handler ran).
//!
//! ```text
//! fixed:5                  — always 5s
//! linear:5:10:60           — 5s, 15s, 25s, … capped at 60s
//! exponential:5:2:300      — 5s, 10s, 20s, 40s, … capped at 300s
//! jittered:exponential:5:2:300 — as above, each delay scaled by a
//!                              deterministic factor in [0.5, 1.0)
//! ```
//!
//! Jitter is deterministic on purpose: the factor is derived from the
//! task id and the attempt number, so a journal replay (or a second
//! server looking at the same task) computes the exact same delay —
//! the recorded `not_before` in the journal stays the source of
//! truth, but nothing depends on wall-clock randomness. The factor
//! lands in `[0.5, 1.0)`: a jittered retry never waits longer than
//! the plain policy would, and never less than half of it, so a
//! thundering herd still spreads out without stalling a task.
use serde::{Deserialize, Serialize};
use std::fmt;

/// How a failed task's retry delay is computed.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum RetryPolicy {
    /// The same delay after every failure.
    Fixed { delay_secs: u64 },
    /// `base + step * (attempt - 1)`, capped at `max_secs`.
    /// A `max_secs` of 0 means "no cap".
    Linear {
        base_secs: u64,
        step_secs: u64,
        max_secs: u64,
    },
    /// `base * factor ^ (attempt - 1)`, capped at `max_secs`.
    /// Saturates instead of overflowing; a `max_secs` of 0 means
    /// "no cap".
    Exponential {
        base_secs: u64,
        factor: u32,
        max_secs: u64,
    },
    /// The inner policy's delay, scaled by a deterministic factor
    /// in `[0.5, 1.0)` derived from `seed` and the attempt number.
    Jittered { inner: Box<RetryPolicy> },
}

impl Default for RetryPolicy {
    /// The historical behaviour: a fixed 5-second backoff.
    fn default() -> Self {
        RetryPolicy::Fixed { delay_secs: 5 }
    }
}

impl RetryPolicy {
    /// Delay in seconds before the task may be claimed again after
    /// its `attempt`-th failure (1-based; 0 is treated as 1).
    /// `seed` only matters for [`RetryPolicy::Jittered`]; callers
    /// should pass a stable per-task seed (see [`seed_for`]) so the
    /// same task always computes the same jittered delay.
    pub fn delay_for_attempt(&self, attempt: u32, seed: u64) -> u64 {
        let attempt = attempt.max(1);
        match self {
            RetryPolicy::Fixed { delay_secs } => *delay_secs,
            RetryPolicy::Linear {
                base_secs,
                step_secs,
                max_secs,
            } => {
                let delay =
                    base_secs.saturating_add(step_secs.saturating_mul(u64::from(attempt - 1)));
                cap(delay, *max_secs)
            }
            RetryPolicy::Exponential {
                base_secs,
                factor,
                max_secs,
            } => {
                // factor^(attempt-1), saturating: with a factor of 2
                // the raw power overflows u64 after ~64 attempts, and
                // the cap (when set) bites long before that.
                let mut delay = *base_secs;
                for _ in 1..attempt {
                    delay = delay.saturating_mul(u64::from(*factor));
                    if *max_secs != 0 && delay >= *max_secs {
                        return *max_secs;
                    }
                }
                cap(delay, *max_secs)
            }
            RetryPolicy::Jittered { inner } => {
                let base = inner.delay_for_attempt(attempt, seed);
                if base == 0 {
                    return 0;
                }
                // Deterministic factor in [0.5, 1.0): take the top 53
                // bits of a splitmix64 hash as a fraction f in [0, 1),
                // then scale by (1 + f) / 2, in u128 to avoid overflow.
                let hash = splitmix64(seed ^ u64::from(attempt));
                let frac = (hash >> 11) as u128; // 53 bits
                let scaled = (base as u128 * ((1u128 << 53) + frac)) >> 54;
                scaled as u64
            }
        }
    }

    /// Parse a policy from its spec string (see the module docs):
    /// `fixed:5`, `linear:5:10:60`, `exponential:5:2:300`, or
    /// `jittered:<inner spec>`.
    pub fn parse(spec: &str) -> Result<RetryPolicy, String> {
        let mut parts = spec.split(':');
        match parts.next() {
            Some("fixed") => {
                let delay = parse_u64(parts.next(), "fixed:<delay_secs>")?;
                no_trailing(parts, spec)?;
                Ok(RetryPolicy::Fixed { delay_secs: delay })
            }
            Some("linear") => {
                let base = parse_u64(parts.next(), "linear:<base>:<step>:<max>")?;
                let step = parse_u64(parts.next(), "linear:<base>:<step>:<max>")?;
                let max = parse_u64(parts.next(), "linear:<base>:<step>:<max>")?;
                no_trailing(parts, spec)?;
                Ok(RetryPolicy::Linear {
                    base_secs: base,
                    step_secs: step,
                    max_secs: max,
                })
            }
            Some("exponential") => {
                let base = parse_u64(parts.next(), "exponential:<base>:<factor>:<max>")?;
                let factor = parse_u64(parts.next(), "exponential:<base>:<factor>:<max>")?
                    as u32;
                let max = parse_u64(parts.next(), "exponential:<base>:<factor>:<max>")?;
                no_trailing(parts, spec)?;
                Ok(RetryPolicy::Exponential {
                    base_secs: base,
                    factor,
                    max_secs: max,
                })
            }
            Some("jittered") => {
                let inner_spec = spec
                    .strip_prefix("jittered:")
                    .ok_or_else(|| format!("bad retry policy: {spec}"))?;
                Ok(RetryPolicy::Jittered {
                    inner: Box::new(RetryPolicy::parse(inner_spec)?),
                })
            }
            Some(other) => Err(format!(
                "unknown retry policy '{other}' in '{spec}' (expected fixed, linear, exponential, or jittered)"
            )),
            None => Err(format!("bad retry policy: {spec}")),
        }
    }
}

fn parse_u64(part: Option<&str>, usage: &str) -> Result<u64, String> {
    part.ok_or_else(|| format!("missing value, expected {usage}"))?
        .parse()
        .map_err(|_| format!("not a number, expected {usage}"))
}

fn no_trailing(mut parts: std::str::Split<'_, char>, spec: &str) -> Result<(), String> {
    match parts.next() {
        None => Ok(()),
        Some(extra) => Err(format!("unexpected trailing value '{extra}' in '{spec}'")),
    }
}

fn cap(delay: u64, max_secs: u64) -> u64 {
    if max_secs == 0 {
        delay
    } else {
        delay.min(max_secs)
    }
}

/// A stable per-task seed for jittered delays: FNV-1a over the task
/// id. Two tasks with different ids (almost always) jitter
/// differently; the same task always jitters the same way.
pub fn seed_for(task_id: &str) -> u64 {
    let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
    for b in task_id.as_bytes() {
        hash ^= u64::from(*b);
        hash = hash.wrapping_mul(0x0100_0000_01b3);
    }
    hash
}

/// splitmix64: a small, fast hash with good avalanche. Used only to
/// turn a seed into a deterministic jitter fraction.
fn splitmix64(mut x: u64) -> u64 {
    x = x.wrapping_add(0x9E37_79B9_7F4A_7C15);
    x = (x ^ (x >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    x = (x ^ (x >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    x ^ (x >> 31)
}

impl fmt::Display for RetryPolicy {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            RetryPolicy::Fixed { delay_secs } => write!(f, "fixed:{delay_secs}"),
            RetryPolicy::Linear {
                base_secs,
                step_secs,
                max_secs,
            } => write!(f, "linear:{base_secs}:{step_secs}:{max_secs}"),
            RetryPolicy::Exponential {
                base_secs,
                factor,
                max_secs,
            } => write!(f, "exponential:{base_secs}:{factor}:{max_secs}"),
            RetryPolicy::Jittered { inner } => write!(f, "jittered:{inner}"),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fixed_is_constant() {
        let p = RetryPolicy::Fixed { delay_secs: 5 };
        for attempt in [0, 1, 2, 100] {
            assert_eq!(p.delay_for_attempt(attempt, 0), 5);
        }
    }

    #[test]
    fn linear_grows_and_caps() {
        let p = RetryPolicy::Linear {
            base_secs: 5,
            step_secs: 10,
            max_secs: 60,
        };
        assert_eq!(p.delay_for_attempt(1, 0), 5);
        assert_eq!(p.delay_for_attempt(2, 0), 15);
        assert_eq!(p.delay_for_attempt(3, 0), 25);
        assert_eq!(p.delay_for_attempt(7, 0), 60);
        assert_eq!(p.delay_for_attempt(100, 0), 60);
    }

    #[test]
    fn linear_without_cap_keeps_growing() {
        let p = RetryPolicy::Linear {
            base_secs: 5,
            step_secs: 10,
            max_secs: 0,
        };
        assert_eq!(p.delay_for_attempt(100, 0), 995);
    }

    #[test]
    fn exponential_grows_and_caps() {
        let p = RetryPolicy::Exponential {
            base_secs: 5,
            factor: 2,
            max_secs: 300,
        };
        assert_eq!(p.delay_for_attempt(1, 0), 5);
        assert_eq!(p.delay_for_attempt(2, 0), 10);
        assert_eq!(p.delay_for_attempt(3, 0), 20);
        assert_eq!(p.delay_for_attempt(4, 0), 40);
        assert_eq!(p.delay_for_attempt(7, 0), 300);
        assert_eq!(p.delay_for_attempt(100, 0), 300);
    }

    #[test]
    fn exponential_saturates_without_overflow() {
        let p = RetryPolicy::Exponential {
            base_secs: 5,
            factor: 2,
            max_secs: 0,
        };
        // 5 * 2^62 overflows u64; saturating_mul pins at u64::MAX.
        assert_eq!(p.delay_for_attempt(100, 0), u64::MAX);
        // Factor 1 never grows.
        let p = RetryPolicy::Exponential {
            base_secs: 7,
            factor: 1,
            max_secs: 0,
        };
        assert_eq!(p.delay_for_attempt(50, 0), 7);
    }

    #[test]
    fn jittered_stays_in_half_to_full_and_is_deterministic() {
        let p = RetryPolicy::Jittered {
            inner: Box::new(RetryPolicy::Exponential {
                base_secs: 100,
                factor: 2,
                max_secs: 0,
            }),
        };
        for seed in [0u64, 1, 42, 12345] {
            for attempt in 1..=5 {
                let base = 100u64 << (attempt - 1);
                let d = p.delay_for_attempt(attempt, seed);
                assert!(
                    d >= base / 2 && d < base,
                    "seed {seed} attempt {attempt}: {d}"
                );
                assert_eq!(d, p.delay_for_attempt(attempt, seed), "not deterministic");
            }
        }
        // Different tasks (different seeds) do not all land on the
        // same delay — the herd actually spreads out.
        let delays: Vec<u64> = (0..20).map(|s| p.delay_for_attempt(1, s)).collect();
        let distinct = delays
            .iter()
            .collect::<std::collections::HashSet<_>>()
            .len();
        assert!(distinct > 10, "jitter did not spread: {delays:?}");
    }

    #[test]
    fn jittered_zero_stays_zero() {
        let p = RetryPolicy::Jittered {
            inner: Box::new(RetryPolicy::Fixed { delay_secs: 0 }),
        };
        assert_eq!(p.delay_for_attempt(3, 42), 0);
    }

    #[test]
    fn parse_round_trip() {
        for spec in [
            "fixed:5",
            "linear:5:10:60",
            "exponential:5:2:300",
            "jittered:exponential:5:2:300",
            "jittered:fixed:0",
        ] {
            let p = RetryPolicy::parse(spec).unwrap_or_else(|e| panic!("{spec}: {e}"));
            assert_eq!(p.to_string(), spec);
        }
    }

    #[test]
    fn parse_rejects_bad_specs() {
        for spec in [
            "",
            "unknown:5",
            "fixed:",
            "fixed:abc",
            "fixed:5:6",
            "linear:5:10",
            "exponential:5:2",
            "jittered:",
            "jittered:unknown:1",
        ] {
            assert!(RetryPolicy::parse(spec).is_err(), "{spec} should fail");
        }
    }

    #[test]
    fn serde_round_trip_and_default() {
        let p = RetryPolicy::Exponential {
            base_secs: 5,
            factor: 2,
            max_secs: 300,
        };
        let json = serde_json::to_string(&p).unwrap();
        assert_eq!(serde_json::from_str::<RetryPolicy>(&json).unwrap(), p);
        assert_eq!(RetryPolicy::default(), RetryPolicy::Fixed { delay_secs: 5 });
    }

    #[test]
    fn seeds_differ_per_task_id() {
        assert_ne!(seed_for("task-a"), seed_for("task-b"));
        assert_eq!(seed_for("task-a"), seed_for("task-a"));
    }
}
