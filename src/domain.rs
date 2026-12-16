//! Pure domain logic: delivery state machine, retry policy, response
//! classification. No I/O here — everything is unit-testable.
//!
//! [SDLC: Design] Decisions closing the spec's open questions (docs/SDLC.md §3.4):
//! the 6-interval schedule means 7 attempts total; permanent 4xx goes
//! straight to DLQ instead of burning the whole retry budget.

use std::time::Duration;

/// Delivery lifecycle:
/// `pending -> in_flight -> delivered`
/// `in_flight -> retry_scheduled -> in_flight -> ... -> dlq` (terminal)
/// `in_flight -> cancelled` (endpoint disabled / DLQ purged)
pub mod status {
    pub const PENDING: &str = "pending";
    pub const IN_FLIGHT: &str = "in_flight";
    pub const RETRY_SCHEDULED: &str = "retry_scheduled";
    pub const DELIVERED: &str = "delivered";
    pub const DLQ: &str = "dlq";
    pub const CANCELLED: &str = "cancelled";

    pub fn is_terminal(s: &str) -> bool {
        matches!(s, DELIVERED | DLQ | CANCELLED)
    }
}

pub mod outcome {
    pub const SUCCESS: &str = "success";
    pub const FAILED: &str = "failed";
}

/// 2xx is success. 408 / 429 / 5xx and transport errors are retryable.
/// Every other 4xx (and 3xx we refuse to follow to a new host) is permanent:
/// retrying a `400` for 18 hours helps nobody, so it goes straight to DLQ.
pub fn is_success(code: u16) -> bool {
    (200..300).contains(&code)
}

pub fn is_retryable_status(code: u16) -> bool {
    code == 408 || code == 429 || (500..600).contains(&code)
}

/// Apply jitter around a base delay. Full-range +/-20% spreads out retries
/// so a flapping receiver doesn't get hit by every worker at once
/// (thundering herd). `factor` is injected to keep this pure/testable.
pub fn jittered(delay: Duration, factor: f64) -> Duration {
    let factor = factor.clamp(0.8, 1.2);
    delay.mul_f64(factor)
}

/// Random factor in [0.8, 1.2] for production use.
pub fn random_jitter_factor() -> f64 {
    use rand::Rng;
    rand::thread_rng().gen_range(0.8..=1.2)
}

/// Delay before the next try after attempt `attempt_number` (1-based) failed.
/// Returns None when the schedule is exhausted — the delivery goes to DLQ.
pub fn retry_delay(schedule: &[Duration], attempt_number: i32) -> Option<Duration> {
    let idx = attempt_number.checked_sub(1)? as usize;
    schedule.get(idx).copied()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::Config;

    #[test]
    fn schedule_matches_spec() {
        let s = Config::default_retry_delays();
        let secs: Vec<u64> = s.iter().map(|d| d.as_secs()).collect();
        assert_eq!(secs, vec![5, 300, 1800, 7200, 18000, 36000]);
        // attempt 1..=6 can still be retried, attempt 7 exhausts the schedule
        for n in 1..=6 {
            assert!(retry_delay(&s, n).is_some(), "attempt {n}");
        }
        assert!(retry_delay(&s, 7).is_none());
        assert_eq!(Config::default().max_attempts(), 7);
    }

    #[test]
    fn jitter_stays_in_bounds() {
        let d = Duration::from_secs(100);
        assert_eq!(jittered(d, 1.0), d);
        assert_eq!(jittered(d, 0.8), Duration::from_secs(80));
        assert_eq!(jittered(d, 1.2), Duration::from_secs(120));
        // out-of-range factors are clamped, never destructive
        assert_eq!(jittered(d, 0.0), Duration::from_secs(80));
        assert_eq!(jittered(d, 99.0), Duration::from_secs(120));
    }

    #[test]
    fn classification() {
        assert!(is_success(200) && is_success(204) && is_success(299));
        assert!(!is_success(301) && !is_success(404) && !is_success(500));
        for code in [408, 429, 500, 502, 503] {
            assert!(is_retryable_status(code), "{code} retryable");
        }
        for code in [200, 301, 400, 401, 403, 404, 410, 422] {
            assert!(!is_retryable_status(code), "{code} not retryable");
        }
    }
}
