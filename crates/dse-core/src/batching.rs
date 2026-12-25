//! Caller supplies elapsed time since the last flush, including idle time.
use crate::{Error, Result};
use serde::{Deserialize, Serialize};
use std::time::Duration;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TriggerPolicy {
    pub max_rows: u64,
    pub max_bytes: u64,
    pub max_wait: Duration,
}
impl TriggerPolicy {
    pub fn ready(&self, rows: u64, bytes: u64, elapsed: Duration) -> bool {
        (rows > 0 || bytes > 0)
            && (rows >= self.max_rows || bytes >= self.max_bytes || elapsed >= self.max_wait)
    }
}
#[derive(Debug, PartialEq, Eq)]
pub enum OomAction {
    Retry,
    RetryAfter(Duration),
    PauseTable,
}

pub const DEFAULT_CDC_MAX_WAIT_MS: u64 = 2_000;
pub const MIN_CDC_MAX_WAIT_MS: u64 = 200;
pub const MAX_CDC_MAX_WAIT_MS: u64 = 60_000;
pub const DEFAULT_CDC_MAX_WAIT: Duration = Duration::from_millis(DEFAULT_CDC_MAX_WAIT_MS);

/// Validate a CDC `max_wait_ms` value (200 ms to 60 s inclusive).
pub fn validate_max_wait_ms(ms: u64) -> Result<Duration> {
    if !(MIN_CDC_MAX_WAIT_MS..=MAX_CDC_MAX_WAIT_MS).contains(&ms) {
        return Err(Error::InvalidInput(format!(
            "max_wait_ms must be between {MIN_CDC_MAX_WAIT_MS} and {MAX_CDC_MAX_WAIT_MS} (got {ms})"
        )));
    }
    Ok(Duration::from_millis(ms))
}

/// Resolve effective CDC `max_wait` in priority order:
/// per-table override -> global env override -> default (2000 ms).
pub fn resolve_max_wait(table_override_ms: Option<u64>, global_env_ms: Option<u64>) -> Duration {
    Duration::from_millis(
        table_override_ms
            .or(global_env_ms)
            .unwrap_or(DEFAULT_CDC_MAX_WAIT_MS),
    )
}

pub const DEFAULT_OOM_FLOOR_RETRIES: u64 = 3;
pub const DEFAULT_OOM_FLOOR_BACKOFF: Duration = Duration::from_secs(2);
const MAX_OOM_FLOOR_BACKOFF: Duration = Duration::from_secs(30);

/// Runtime state stored alongside the configured pause flag. A deadline is present only
/// for an OOM pause that the stream owner is allowed to clear.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct OomPauseState {
    pub count: u64,
    pub resume_at_ms: Option<u64>,
}

pub struct Aimd {
    size: u64,
    floor: u64,
    ceiling: u64,
    successes: u64,
    threshold: u64,
    floor_retries: u64,
    floor_failures: u64,
    floor_backoff: Duration,
    next_floor_backoff: Duration,
}
impl Aimd {
    pub fn new(initial: u64, floor: u64, ceiling: u64, successes: u64) -> Result<Self> {
        if floor == 0 || floor > initial || initial > ceiling || successes == 0 {
            return Err(Error::InvalidInput(
                "invalid AIMD bounds or success threshold".into(),
            ));
        }
        Ok(Self {
            size: initial,
            floor,
            ceiling,
            successes: 0,
            threshold: successes,
            floor_retries: DEFAULT_OOM_FLOOR_RETRIES,
            floor_failures: 0,
            floor_backoff: DEFAULT_OOM_FLOOR_BACKOFF,
            next_floor_backoff: DEFAULT_OOM_FLOOR_BACKOFF,
        })
    }
    pub fn with_floor_retry_policy(mut self, retries: u64, backoff: Duration) -> Self {
        self.floor_retries = retries;
        self.floor_backoff = backoff.min(MAX_OOM_FLOOR_BACKOFF);
        self.reset_floor_retries();
        self
    }
    fn reset_floor_retries(&mut self) {
        self.floor_failures = 0;
        self.next_floor_backoff = self.floor_backoff;
    }
    pub fn probe_at_floor(&mut self) {
        self.size = self.floor;
        self.reset_floor_retries();
        self.successes = 0;
    }
    pub fn size(&self) -> u64 {
        self.size
    }
    pub fn oom(&mut self) -> OomAction {
        self.successes = 0;
        if self.size == self.floor {
            if self.floor_failures >= self.floor_retries {
                self.reset_floor_retries();
                return OomAction::PauseTable;
            }
            let delay = self.next_floor_backoff;
            self.next_floor_backoff = delay.saturating_mul(2).min(MAX_OOM_FLOOR_BACKOFF);
            self.floor_failures += 1;
            return OomAction::RetryAfter(delay);
        }
        self.size = (self.size / 2).max(self.floor);
        OomAction::Retry
    }
    /// Halve the batch size (never below the floor) for engine-side memory pressure. Unlike
    /// [`Self::oom`] it never pauses the table or asks for a delay: the worker is not failing,
    /// it only sends smaller bodies until memory comes back down.
    pub fn shrink(&mut self) {
        self.successes = 0;
        self.size = (self.size / 2).max(self.floor);
    }
    pub fn success(&mut self) {
        self.reset_floor_retries();
        self.successes += 1;
        if self.successes == self.threshold {
            self.size = self
                .size
                .saturating_add((self.size / 10).max(1))
                .min(self.ceiling);
            self.successes = 0;
        }
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;
    #[test]
    fn triggers() {
        let p = TriggerPolicy {
            max_rows: 10,
            max_bytes: 100,
            max_wait: Duration::from_secs(5),
        };
        assert!(!p.ready(0, 0, Duration::from_secs(10)));
        assert!(!p.ready(9, 99, Duration::from_secs(4)));
        assert!(p.ready(10, 1, Duration::ZERO));
        assert!(p.ready(1, 100, Duration::ZERO));
        assert!(p.ready(1, 1, Duration::from_secs(5)));
        let cloned = p.clone();
        assert_eq!(cloned, p);
        assert!(format!("{cloned:?}").contains("TriggerPolicy"));
    }

    #[test]
    fn validate_max_wait_bounds() {
        assert!(validate_max_wait_ms(0).is_err());
        assert!(validate_max_wait_ms(199).is_err());
        assert_eq!(
            validate_max_wait_ms(200).unwrap(),
            Duration::from_millis(200)
        );
        assert_eq!(
            validate_max_wait_ms(2_000).unwrap(),
            Duration::from_millis(2_000)
        );
        assert_eq!(
            validate_max_wait_ms(60_000).unwrap(),
            Duration::from_secs(60)
        );
        assert!(validate_max_wait_ms(60_001).is_err());
    }

    #[test]
    fn resolve_max_wait_precedence() {
        // Default when neither is set
        assert_eq!(resolve_max_wait(None, None), Duration::from_millis(2_000));
        // Global env overrides default
        assert_eq!(
            resolve_max_wait(None, Some(5_000)),
            Duration::from_millis(5_000)
        );
        // Per-table overrides default
        assert_eq!(
            resolve_max_wait(Some(500), None),
            Duration::from_millis(500)
        );
        // Per-table overrides global env
        assert_eq!(
            resolve_max_wait(Some(500), Some(5_000)),
            Duration::from_millis(500)
        );
    }
    #[test]
    fn backoff_recovery_and_pause() {
        let mut a = Aimd::new(100, 25, 110, 2).unwrap();
        a.success();
        assert_eq!(a.size(), 100);
        a.success();
        assert_eq!(a.size(), 110);
        assert_eq!(a.oom(), OomAction::Retry);
        assert_eq!(a.size(), 55);
        a.success();
        a.oom();
        assert_eq!(a.size(), 27);
        a.oom();
        assert_eq!(a.size(), 25);
        for secs in [2, 4, 8] {
            assert_eq!(a.oom(), OomAction::RetryAfter(Duration::from_secs(secs)));
        }
        assert_eq!(a.oom(), OomAction::PauseTable);
        a.success();
        assert_eq!(a.size(), 25);
        a.success();
        assert_eq!(a.size(), 27);
    }
    #[test]
    fn a_success_replenishes_the_floor_retry_budget() {
        let base = Duration::from_secs(3);
        let mut a = Aimd::new(1, 1, 1, 3)
            .unwrap()
            .with_floor_retry_policy(1, base);
        assert_eq!(a.oom(), OomAction::RetryAfter(base));
        a.success();
        assert_eq!(a.oom(), OomAction::RetryAfter(base));
        assert_eq!(a.oom(), OomAction::PauseTable);
    }
    #[test]
    fn configured_floor_backoff_doubles_up_to_the_cap() {
        let mut a = Aimd::new(1, 1, 1, 3)
            .unwrap()
            .with_floor_retry_policy(4, Duration::from_secs(10));
        for secs in [10, 20, 30, 30] {
            assert_eq!(a.oom(), OomAction::RetryAfter(Duration::from_secs(secs)));
        }
        assert_eq!(a.oom(), OomAction::PauseTable);
        assert_eq!(a.oom(), OomAction::RetryAfter(Duration::from_secs(10)));
        let mut a = a.with_floor_retry_policy(1, Duration::MAX);
        assert_eq!(a.oom(), OomAction::RetryAfter(MAX_OOM_FLOOR_BACKOFF));
    }
    proptest! { #[test] fn bounds(ops in proptest::collection::vec(any::<bool>(),0..1000)) {
        let mut a=Aimd::new(100,3,1000,3).unwrap();
        for success in ops { if success { a.success(); } else { a.oom(); } prop_assert!((3..=1000).contains(&a.size())); }
    } }
}
