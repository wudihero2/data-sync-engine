//! Serializable per-table checkpoint state persisted via [`dse_core::traits::StateStore`].

use dse_core::cdc_holes::{Hole, Tracker};
use dse_core::{Error, Result};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::BTreeMap;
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

    /// Reconstruct a [`dse_core::cdc_holes::Tracker`] in O(#holes) time via `Tracker::from_parts`,
    /// preserving `hw`, all open hole ranges, and each hole's `first_seen` timestamp.
    pub fn restore_tracker(&self) -> Result<Tracker> {
        let mut holes = BTreeMap::new();
        for h in &self.holes {
            holes.insert(
                h.start,
                Hole {
                    first_seen: Duration::from_millis(h.first_seen_ms),
                    end: h.end,
                },
            );
        }
        Tracker::from_parts(self.hw, holes)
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
        let restored = state.restore_tracker().unwrap();

        assert_eq!(restored.high_watermark(), orig.high_watermark());
        assert_eq!(restored.low_watermark(), orig.low_watermark());
        assert_eq!(restored.holes(), orig.holes());
    }

    #[test]
    fn tracker_round_trip_handles_huge_u64_max_gap_in_constant_time() {
        let mut orig = Tracker::new(0);
        orig.observe(&[u64::MAX], Duration::from_millis(4200));
        let mut state = TableCheckpointState::default();
        state.capture_tracker(&orig);
        let restored = state.restore_tracker().unwrap();
        assert_eq!(restored.high_watermark(), u64::MAX);
        assert_eq!(restored.holes(), orig.holes());
    }
}
