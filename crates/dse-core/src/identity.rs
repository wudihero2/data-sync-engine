//! Re-initialization after an approved identity change (design gap GC-02 / GA-C3).
//!
//! An approved `UpdateTableIdentity` that changes where or how a table is read (`source`,
//! `mode`, `src_table`, `cdc_table`, the raw key or the column mapping) makes the saved
//! checkpoint meaningless: its high watermark is a position in the *old* queue table, source or
//! mode. Continuing from it can skip rows (a new queue table whose `SERIAL_ID` restarts at 1)
//! or let old-mode rows win over new ones in raw (incremental `__seq` values are microsecond
//! timestamps, far above CDC serials of the same epoch).
//!
//! The approval therefore stores a [`ReinitRequired`] marker in the table configuration
//! (field [`REINIT_FIELD`] of `sync_table:{name}`). While the marker is
//! [`ReinitState::Required`] the CDC stream stays paused (alert `DSE-016`) and never reads from
//! the old position. The marker is resolved by:
//!
//! - **DataInit**: first resets the checkpoint to a new epoch at serial 0 on the configured
//!   source (the stream re-reads the new queue table from its start), moves the marker to
//!   [`ReinitState::PositionReset`] (the stream resumes), rebuilds raw from a snapshot, then
//!   clears the marker.
//! - **SwitchSource** to [`ReinitRequired::source`], only when `source` is the sole changed
//!   field ([`ReinitRequired::switch_source_resolves`]): SwitchSource already starts a new epoch
//!   on the new source with a rewind.

use serde::{Deserialize, Serialize};

/// Field of the table configuration record that holds the marker.
pub const REINIT_FIELD: &str = "reinit";

/// Alert code raised while a table waits for re-initialization.
pub const REINIT_ALERT_CODE: &str = "DSE-016";

/// Identity fields whose change voids the read position and needs a re-initialization.
/// Other identity fields (`seq_column`, risk acknowledgements, capture knobs, `layout`) do not
/// move the position; `cdc_capture.mode` has its own rebaseline path
/// (`docs/cdc-time-capture.md`). A `layout` change (raw partition, log retention) keeps the
/// stream running: the new raw partition is applied by the next manually submitted DataInit.
pub const REINIT_FIELDS: &[&str] = &[
    "source",
    "mode",
    "src_table",
    "cdc_table",
    "uk_cols",
    "number_overrides",
];

/// Changed fields that SwitchSource can resolve on its own.
pub const SWITCH_SOURCE_FIELDS: &[&str] = &["source"];

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ReinitState {
    /// The stream must not run: the checkpoint still points into the old source or queue.
    Required,
    /// A DataInit reset the checkpoint to a new epoch and the stream runs again; the DataInit
    /// still has to rebuild raw (the marker is cleared when it finishes).
    PositionReset,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReinitRequired {
    pub state: ReinitState,
    /// Changed identity fields that caused the marker (sorted).
    pub fields: Vec<String>,
    /// Configured source after the change (where the new epoch starts).
    pub source: String,
    /// Approval request that applied the change.
    #[serde(default)]
    pub approval_id: Option<u64>,
    /// When the change was applied (RFC 3339).
    #[serde(default)]
    pub requested_at: Option<String>,
    /// DataInit job that reset the position (set with [`ReinitState::PositionReset`]).
    #[serde(default)]
    pub reset_by_job: Option<u64>,
    /// Epoch the reset started (set with [`ReinitState::PositionReset`]).
    #[serde(default)]
    pub reset_epoch: Option<u32>,
}

impl ReinitRequired {
    /// The changed fields among `changes` that need a re-initialization (sorted, deduplicated);
    /// empty when none does.
    pub fn fields_needing_reinit<S: AsRef<str>>(changes: &[S]) -> Vec<String> {
        let mut out: Vec<String> = changes
            .iter()
            .map(|c| c.as_ref())
            .filter(|c| REINIT_FIELDS.contains(c))
            .map(str::to_string)
            .collect();
        out.sort();
        out.dedup();
        out
    }

    /// Merge a new change into an existing marker: the fields accumulate, the newest source
    /// wins and a position reset that already happened is voided (the new change may move the
    /// position again).
    pub fn merge(existing: Option<&Self>, next: Self) -> Self {
        let Some(old) = existing else {
            return next;
        };
        let mut fields = old.fields.clone();
        fields.extend(next.fields.iter().cloned());
        fields.sort();
        fields.dedup();
        Self {
            state: ReinitState::Required,
            fields,
            ..next
        }
    }

    /// The marker after a DataInit reset the position for `reset_for` (the `Required` marker it
    /// read before the reset): only that exact marker moves to [`ReinitState::PositionReset`].
    /// A newer approval merged in meanwhile (even one on the same field, review rv-main #6)
    /// differs from `reset_for` and stays `Required`: the reset was made for the older identity.
    pub fn after_reset(
        cur: Option<Self>,
        reset_for: &Self,
        job_id: u64,
        epoch: Option<u32>,
    ) -> Option<Self> {
        cur.map(|mut c| {
            if c == *reset_for && c.state == ReinitState::Required {
                c.state = ReinitState::PositionReset;
                c.reset_by_job = Some(job_id);
                c.reset_epoch = epoch;
            }
            c
        })
    }

    /// The marker after a DataInit succeeded. `observed` is the marker the job saw once its
    /// position phase was done (after its own reset, or the `PositionReset` a failed earlier
    /// DataInit left, review rv-main #5): it is cleared when it is still exactly that
    /// `PositionReset` marker. A newer approval (`Required` again) or a newer reset by another
    /// job is kept.
    pub fn after_data_init(cur: Option<Self>, observed: Option<&Self>) -> Option<Self> {
        match (cur, observed) {
            (Some(c), Some(o)) if c == *o && c.state == ReinitState::PositionReset => None,
            (cur, _) => cur,
        }
    }

    /// True while the stream must stay paused.
    pub fn blocks_stream(&self) -> bool {
        self.state == ReinitState::Required
    }

    /// True when a SwitchSource to `target` resolves the marker: only `source` changed and
    /// `target` is the configured source.
    pub fn switch_source_resolves(&self, target: &str) -> bool {
        self.state == ReinitState::Required
            && !self.fields.is_empty()
            && self
                .fields
                .iter()
                .all(|f| SWITCH_SOURCE_FIELDS.contains(&f.as_str()))
            && self.source == target
    }

    /// Short human description for alerts and errors.
    pub fn describe(&self, table: &str) -> String {
        let how = if self
            .fields
            .iter()
            .all(|f| SWITCH_SOURCE_FIELDS.contains(&f.as_str()))
        {
            format!("run DataInit, or SwitchSource to {}", self.source)
        } else {
            "run DataInit".to_string()
        };
        format!(
            "[{REINIT_ALERT_CODE}] {table}: identity fields {} changed (approval {}); the old \
             checkpoint is void and the CDC stream is paused until re-initialization: {how}",
            self.fields.join(", "),
            self.approval_id
                .map_or_else(|| "-".to_string(), |id| id.to_string()),
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn marker(fields: &[&str], source: &str) -> ReinitRequired {
        ReinitRequired {
            state: ReinitState::Required,
            fields: fields.iter().map(|s| s.to_string()).collect(),
            source: source.into(),
            approval_id: Some(7),
            requested_at: None,
            reset_by_job: None,
            reset_epoch: None,
        }
    }

    #[test]
    fn only_position_fields_need_reinit() {
        let f = ReinitRequired::fields_needing_reinit(&[
            "seq_column",
            "cdc_table",
            "accept_dst_fallback_risk",
            "mode",
            "cdc_table",
        ]);
        assert_eq!(f, vec!["cdc_table", "mode"]);
        assert!(ReinitRequired::fields_needing_reinit(&["seq_column"]).is_empty());
        for f in REINIT_FIELDS {
            assert_eq!(ReinitRequired::fields_needing_reinit(&[*f]), vec![*f]);
        }
    }

    #[test]
    fn switch_source_resolves_only_a_source_change_to_the_configured_source() {
        let m = marker(&["source"], "MFGB");
        assert!(m.switch_source_resolves("MFGB"));
        assert!(!m.switch_source_resolves("MFGA"));
        assert!(!marker(&["cdc_table", "source"], "MFGB").switch_source_resolves("MFGB"));
        let mut reset = m.clone();
        reset.state = ReinitState::PositionReset;
        assert!(!reset.switch_source_resolves("MFGB"));
        assert!(!reset.blocks_stream());
        assert!(m.blocks_stream());
        assert!(m.describe("t").contains("SwitchSource to MFGB"));
        assert!(
            !marker(&["cdc_table"], "MFGA")
                .describe("t")
                .contains("SwitchSource")
        );
    }

    #[test]
    fn reset_only_moves_the_marker_it_was_made_for() {
        let read = marker(&["cdc_table"], "MFGA");
        let reset = ReinitRequired::after_reset(Some(read.clone()), &read, 100, Some(2)).unwrap();
        assert_eq!(reset.state, ReinitState::PositionReset);
        assert_eq!(
            (reset.reset_by_job, reset.reset_epoch),
            (Some(100), Some(2))
        );
        // A second approval on the same field arrived during the reset (rv-main #6).
        let mut newer = read.clone();
        newer.approval_id = Some(8);
        let kept = ReinitRequired::after_reset(Some(newer.clone()), &read, 100, Some(2));
        assert_eq!(kept, Some(newer));
        // Other source or fields: kept as well; no marker: none.
        let other = marker(&["cdc_table", "source"], "MFGB");
        assert_eq!(
            ReinitRequired::after_reset(Some(other.clone()), &read, 100, None),
            Some(other)
        );
        assert_eq!(ReinitRequired::after_reset(None, &read, 100, None), None);
    }

    #[test]
    fn data_init_clears_the_reset_it_observed_only() {
        let mut left = marker(&["cdc_table"], "MFGA");
        left.state = ReinitState::PositionReset;
        left.reset_by_job = Some(100);
        // A retried DataInit (job 101) observed the reset of failed job 100 (rv-main #5).
        assert_eq!(
            ReinitRequired::after_data_init(Some(left.clone()), Some(&left)),
            None
        );
        // A newer approval meanwhile: Required again, kept.
        let required = ReinitRequired::merge(Some(&left), marker(&["source"], "MFGB"));
        assert_eq!(
            ReinitRequired::after_data_init(Some(required.clone()), Some(&left)),
            Some(required.clone())
        );
        // A newer reset by another job: kept.
        let mut other_reset = left.clone();
        other_reset.reset_by_job = Some(102);
        assert_eq!(
            ReinitRequired::after_data_init(Some(other_reset.clone()), Some(&left)),
            Some(other_reset)
        );
        // Observed Required (never reset): never cleared; nothing observed: unchanged.
        let r = marker(&["cdc_table"], "MFGA");
        assert_eq!(
            ReinitRequired::after_data_init(Some(r.clone()), Some(&r)),
            Some(r.clone())
        );
        assert_eq!(
            ReinitRequired::after_data_init(Some(r.clone()), None),
            Some(r)
        );
    }

    #[test]
    fn merge_accumulates_fields_and_voids_a_reset() {
        let mut old = marker(&["source"], "MFGB");
        old.state = ReinitState::PositionReset;
        old.reset_epoch = Some(3);
        let merged = ReinitRequired::merge(Some(&old), marker(&["cdc_table"], "MFGC"));
        assert_eq!(merged.state, ReinitState::Required);
        assert_eq!(merged.fields, vec!["cdc_table", "source"]);
        assert_eq!(merged.source, "MFGC");
        assert_eq!(merged.reset_epoch, None);
        let json = serde_json::to_value(&merged).unwrap();
        assert_eq!(json["state"], "required");
        let back: ReinitRequired = serde_json::from_value(json).unwrap();
        assert_eq!(back, merged);
    }
}
