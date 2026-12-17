//! Serializable per-table checkpoint state persisted via [`dse_core::traits::StateStore`].

use dse_core::cdc_holes::Tracker;
use dse_core::{Error, Result};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::time::Duration;

/// Serializable CDC hole span preserving its `first_seen` timestamp across restarts.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SavedHole {
    pub start: u64,
    pub end: u64,
    pub first_seen_ms: u64,
}

/// Complete checkpoint payload stored in `StateStore` (`Checkpoint::state`).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct TableCheckpointState {
    pub source_name: String,
    pub epoch: u32,
    pub hw: u64,
    pub holes: Vec<SavedHole>,
    pub last_batch_id: u64,
    pub applied_batch_id: u64,
    pub incr_watermark_ms: Option<i64>,
    /// Optional SwitchSource rewind barrier: defer `apply_log_to_raw` until `hw >= barrier`
    /// so the entire rewind window is applied atomically without transient time-travel regression.
    #[serde(default)]
    pub rewind_apply_barrier: Option<u64>,
}

impl TableCheckpointState {
    pub fn from_json(v: &Value) -> Result<Self> {
        serde_json::from_value(v.clone())
            .map_err(|e| Error::Backend(format!("invalid checkpoint JSON: {e}")))
    }

    pub fn to_json(&self) -> Result<Value> {
        serde_json::to_value(self)
            .map_err(|e| Error::Backend(format!("serialize checkpoint JSON failed: {e}")))
    }

    pub fn capture_tracker(&mut self, tracker: &Tracker) {
        self.hw = tracker.high_watermark();
        self.holes = tracker
            .holes()
            .iter()
            .map(|(&start, h)| SavedHole {
                start,
                end: h.end,
                first_seen_ms: u64::try_from(h.first_seen.as_millis()).unwrap_or(u64::MAX),
            })
            .collect();
    }

    /// Reconstruct a [`dse_core::cdc_holes::Tracker`] preserving `hw`, all open hole ranges,
    /// and each hole's `first_seen` timestamp using `Tracker`'s public API.
    pub fn restore_tracker(&self) -> Tracker {
        if self.holes.is_empty() {
            return Tracker::new(self.hw);
        }
        let mut sorted = self.holes.clone();
        sorted.sort_by_key(|h| h.start);
        let prefix_done = sorted[0].start.saturating_sub(1);
        let mut tracker = Tracker::new(prefix_done);

        for (i, hole) in sorted.iter().enumerate() {
            let next_start = sorted
                .get(i + 1)
                .map_or(self.hw.saturating_add(1), |n| n.start);
            let filled_start = hole.end.saturating_add(1);
            let filled_end = next_start.saturating_sub(1).min(self.hw);
            if filled_start <= filled_end {
                let ids: Vec<u64> = (filled_start..=filled_end).collect();
                tracker.observe(&ids, Duration::from_millis(hole.first_seen_ms));
            }
        }
        tracker
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tracker_round_trip_preserves_hw_holes_and_first_seen() {
        let mut orig = Tracker::new(0);
        orig.observe(&[1, 2, 5, 6], Duration::from_millis(1000));
        orig.observe(&[8, 9, 10], Duration::from_millis(2500));

        let mut state = TableCheckpointState::default();
        state.capture_tracker(&orig);
        let restored = state.restore_tracker();

        assert_eq!(restored.high_watermark(), orig.high_watermark());
        assert_eq!(restored.low_watermark(), orig.low_watermark());
        assert_eq!(restored.holes(), orig.holes());
    }
}
