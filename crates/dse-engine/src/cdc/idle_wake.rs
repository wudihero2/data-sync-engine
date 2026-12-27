//! Hooks for the pipeline's grouped change probe: where an idle stream stands and when it must
//! step again on its own, whatever the probe says.

use super::CdcStreamJob;
use crate::traits::ProbePosition;
use std::time::Duration;

impl CdcStreamJob {
    /// Where this stream stands for the grouped probe, `None` when it must keep polling on its
    /// own (buffered or unapplied rows, an open SwitchSource hole, a table that has not taken
    /// its first time probe, or a paused time capture).
    pub fn probe_position(&self) -> Option<ProbePosition> {
        if !self.pending_buffer.is_empty()
            || self.applied_batch_id != self.last_batch_id
            || self.switch_hole.is_some()
            || !self.time_log_journal.pending.is_empty()
        {
            return None;
        }
        match &self.time {
            None => Some(ProbePosition::Serial {
                hw: self.tracker.high_watermark(),
            }),
            Some(run) => run.probe_position(),
        }
    }

    /// The longest an idle stream may wait before its next own step: the next due hole
    /// re-read, the next buffered flush and the next time-capture sweep. A late commit does not
    /// change `MAX`, so none of these can be left to the probe. `None`: nothing is scheduled.
    pub fn idle_wake_delay(&self) -> Option<Duration> {
        let now = self.clock.now();
        let mut due = self.pending_flush_delay();
        let mut keep = |d: Option<Duration>| {
            if let Some(d) = d {
                due = Some(due.map_or(d, |c| c.min(d)));
            }
        };
        match &self.time {
            None => keep(
                self.tracker
                    .next_hole_due_in(now, self.cfg.hole_suspect_after),
            ),
            Some(run) => {
                let now_ms = i64::try_from(now.as_millis()).unwrap_or(i64::MAX);
                keep(run.sweep_due_in(now_ms));
            }
        }
        due
    }
}
