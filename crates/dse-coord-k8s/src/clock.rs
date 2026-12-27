//! Unified monotonic + wall-clock abstraction shared between K8s `Lease` timestamps
//! (`MicroTime`) and `dse-coord-local::Local` lease expiries.

use chrono::{DateTime, Utc};
use dse_coord_local::Clock as LocalClock;
use std::sync::Mutex;
use std::time::{Duration, Instant};

/// Clock supplying both monotonic durations (for `dse-coord-local`) and UTC timestamps
/// (for Kubernetes `coordination.k8s.io/v1 Lease` `acquireTime` / `renewTime`).
pub trait WallClock: LocalClock + Send + Sync {
    fn now_utc(&self) -> DateTime<Utc>;
}

/// Real system clock backed by `Instant::now()` anchored to `Utc::now()` at construction.
pub struct SystemWallClock {
    start_instant: Instant,
    start_utc: DateTime<Utc>,
}

impl Default for SystemWallClock {
    fn default() -> Self {
        Self::new()
    }
}

impl SystemWallClock {
    pub fn new() -> Self {
        Self {
            start_instant: Instant::now(),
            start_utc: Utc::now(),
        }
    }
}

impl LocalClock for SystemWallClock {
    fn now(&self) -> Duration {
        self.start_instant.elapsed()
    }

    fn wall_anchor(&self) -> (Duration, DateTime<Utc>) {
        (Duration::ZERO, self.start_utc)
    }
}

impl WallClock for SystemWallClock {
    fn now_utc(&self) -> DateTime<Utc> {
        let elapsed = self.start_instant.elapsed();
        self.start_utc
            + chrono::Duration::from_std(elapsed).unwrap_or_else(|_| chrono::Duration::zero())
    }
}

/// Deterministic controllable clock for unit, conformance, failover, and partition tests.
///
/// Advancing this clock advances BOTH the K8s Lease expiry calculations AND every
/// `dse-coord-local::Local` instance sharing it, with zero wall-clock sleeping.
pub struct ManualClock {
    base_utc: DateTime<Utc>,
    elapsed: Mutex<Duration>,
}

impl Default for ManualClock {
    fn default() -> Self {
        Self::new(Utc::now())
    }
}

impl ManualClock {
    pub fn new(base_utc: DateTime<Utc>) -> Self {
        Self {
            base_utc,
            elapsed: Mutex::new(Duration::ZERO),
        }
    }

    pub fn advance(&self, delta: Duration) {
        let mut guard = self.elapsed.lock().expect("manual clock lock poisoned");
        *guard = guard.saturating_add(delta);
    }
}

impl LocalClock for ManualClock {
    fn now(&self) -> Duration {
        *self.elapsed.lock().expect("manual clock lock poisoned")
    }

    fn wall_anchor(&self) -> (Duration, DateTime<Utc>) {
        (Duration::ZERO, self.base_utc)
    }
}

impl WallClock for ManualClock {
    fn now_utc(&self) -> DateTime<Utc> {
        let elapsed = self.now();
        self.base_utc
            + chrono::Duration::from_std(elapsed).unwrap_or_else(|_| chrono::Duration::zero())
    }
}
