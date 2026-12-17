//! Deterministic controllable clock implementing [`dse_coord_local::Clock`] for
//! simulation and scenario tests.

use dse_coord_local::Clock;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

/// Monotonic millisecond-precision clock controlled explicitly by tests/simulations.
#[derive(Debug, Default)]
pub struct ManualClock {
    millis: AtomicU64,
}

impl ManualClock {
    pub fn new(start_ms: u64) -> Self {
        Self {
            millis: AtomicU64::new(start_ms),
        }
    }

    pub fn advance(&self, delta: Duration) {
        let add = u64::try_from(delta.as_millis()).unwrap_or(u64::MAX);
        self.millis.fetch_add(add, Ordering::SeqCst);
    }

    pub fn now_ms(&self) -> u64 {
        self.millis.load(Ordering::SeqCst)
    }
}

impl Clock for ManualClock {
    fn now(&self) -> Duration {
        Duration::from_millis(self.millis.load(Ordering::SeqCst))
    }
}
