//! Serializable per-table checkpoint state persisted via [`dse_core::traits::StateStore`].

use dse_core::cdc_holes::{Hole, Tracker};
use dse_core::time_capture::TimeCaptureState;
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
    /// Logged batches above `applied_batch_id` as `(batch_id, rows)`, ascending: each entry
    /// covers the batches after the previous entry up to `batch_id`. Bounded (adjacent entries
    /// are merged) so a restarted stream applies its backlog in capped chunks. Absent in older
    /// checkpoints and when caught up.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub apply_backlog: Vec<(u64, u64)>,
    /// Stream-owned time-mode writes registered before dispatch, scoped to this epoch.
    #[serde(default, skip_serializing_if = "TimeLogJournal::is_empty")]
    pub time_log_journal: TimeLogJournal,
    /// Source poll time backed by this epoch's durable CDC state.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub coverage_ms: Option<i64>,
    pub incr_watermark_ms: Option<i64>,
    /// Optional SwitchSource rewind barrier: defer `apply_log_to_raw` until `hw >= barrier`
    /// so the entire rewind window is applied atomically without transient time-travel regression.
    #[serde(default)]
    pub rewind_apply_barrier: Option<u64>,
    /// The serial range below the new source's start that a SwitchSource left open (Q56).
    /// Holes inside it are closed after a final read once `max_transaction_duration` has
    /// passed since the switch; ordinary holes never are. Absent in older checkpoints.
    #[serde(default)]
    pub switch_hole: Option<SwitchHoleRange>,
    /// Audit records of switch holes closed on this table (newest last, bounded by
    /// [`SWITCH_HOLE_AUDIT_KEEP`]).
    #[serde(default)]
    pub switch_hole_audit: Vec<SwitchHoleAudit>,
    /// Time-capture state (`hw_ts`, ledger, pause) of a time-mode table. Absent for serial
    /// tables, so their checkpoints serialize exactly as before.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub time_capture: Option<TimeCaptureState>,
    /// Settle window of a time-mode table, in seconds. The time-mode Oracle purge bounds its
    /// cutoff by `time_capture.hw_ts_micros - settle_window_secs`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub settle_window_secs: Option<u64>,
    /// `time_capture.hw_ts_micros` as a UTC instant (the earliest one of an ambiguous wall
    /// clock time). `hw_ts_micros` is in the column's native coordinates (source-local for a
    /// TZ-naive column); the Oracle purge reads this UTC value first.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub hw_ts_micros_min: Option<i64>,
}

/// Allocation frontier and unresolved writes for the time capture stream.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct TimeLogJournal {
    pub(crate) allocated_through: u64,
    pub(crate) pending: BTreeMap<u64, TimeLogIntent>,
}

impl TimeLogJournal {
    fn is_empty(&self) -> bool {
        self.allocated_through == 0 && self.pending.is_empty()
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct TimeLogIntent {
    pub(crate) expected_rows: u64,
    pub(crate) applied_rows: u64,
}

/// How many [`SwitchHoleAudit`] records a checkpoint keeps.
pub const SWITCH_HOLE_AUDIT_KEEP: usize = 16;

/// Tag for the range a SwitchSource left open below the new source's start serial: serials in
/// `start..=end` are those below the first serial created at or after the rewind start `T0`
/// that were not committed when the switch was planned (from 1 when the predecessor is 0).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct SwitchHoleRange {
    pub start: u64,
    pub end: u64,
    /// When the switch completed (engine clock, epoch ms).
    pub switched_at_ms: i64,
    /// `max_transaction_duration` of the switch's rewind policy, in ms.
    pub close_after_ms: u64,
}

impl SwitchHoleRange {
    /// The earliest engine-clock time (ms) the range may be closed.
    pub fn close_at_ms(&self) -> i64 {
        self.switched_at_ms
            .saturating_add(i64::try_from(self.close_after_ms).unwrap_or(i64::MAX))
    }

    /// Whether the range may be closed at `now_ms`.
    pub fn is_due(&self, now_ms: i64) -> bool {
        now_ms >= self.close_at_ms()
    }
}

/// Audit record written when a switch hole is closed.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SwitchHoleAudit {
    pub table: String,
    pub source_name: String,
    pub epoch: u32,
    pub start: u64,
    pub end: u64,
    /// Rows the final read returned for serials still open in the range (written to `log`).
    pub rows_read: u64,
    /// The hole spans inside the range that were still open before the final read.
    pub open_spans: Vec<(u64, u64)>,
    pub switched_at_ms: i64,
    pub closed_at_ms: i64,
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

    #[test]
    fn checkpoint_without_switch_hole_tag_still_loads() {
        let old = serde_json::json!({
            "source_name": "a", "epoch": 2, "hw": 10,
            "holes": [{"start": 3, "end": 4, "first_seen_ms": 7}],
            "last_batch_id": 5, "applied_batch_id": 5, "incr_watermark_ms": null
        });
        let s = TableCheckpointState::from_json(&old).unwrap();
        assert_eq!(s.switch_hole, None);
        assert!(s.switch_hole_audit.is_empty());
        assert_eq!(s.rewind_apply_barrier, None);
        assert_eq!(s.holes.len(), 1);
        s.restore_tracker().unwrap();
    }

    #[test]
    fn serial_checkpoint_json_has_no_time_capture_key_and_time_state_round_trips() {
        let s = TableCheckpointState::default();
        let v = s.to_json().unwrap();
        assert!(v.get("time_capture").is_none());
        assert!(v.get("settle_window_secs").is_none());
        assert!(v.get("hw_ts_micros_min").is_none());
        let mut t = TableCheckpointState::default();
        let mut st = TimeCaptureState::new(120_000_000);
        st.ledger.insert(60_000_000, 3);
        t.time_capture = Some(st.clone());
        let back = TableCheckpointState::from_json(&t.to_json().unwrap()).unwrap();
        assert_eq!(back.time_capture, Some(st));
    }

    #[test]
    fn switch_hole_range_round_trips_and_is_due_after_close_after() {
        let r = SwitchHoleRange {
            start: 1,
            end: 9,
            switched_at_ms: 1_000,
            close_after_ms: 500,
        };
        let s = TableCheckpointState {
            switch_hole: Some(r),
            ..TableCheckpointState::default()
        };
        let back = TableCheckpointState::from_json(&s.to_json().unwrap()).unwrap();
        assert_eq!(back.switch_hole, Some(r));
        assert!(!r.is_due(1_499));
        assert!(r.is_due(1_500));
    }
}
