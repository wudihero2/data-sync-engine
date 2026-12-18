//! Light SwitchSource that never skips a row committed after the switch.
//!
//! # Why the engine's `switch_source_light` loses rows
//!
//! It re-reads the new source from `binary_search(now - rewind) - 1`. Two things are wrong:
//!
//! 1. **Anchored on "now", not on what the old stream has read.** The old stream's checkpoint
//!    covers the old source only up to its last complete poll. Every change committed on the
//!    old source after that poll (or still open at it) is lost unless the new source is
//!    re-read from before it. When the old stream lags (slow log loads and applies under
//!    load, a stalled or dead old source — the usual reason to switch), `now - rewind` is
//!    after that point: inserts in the gap never reach raw (missing rows) and deletes and
//!    key changes in the gap are never applied (stale rows).
//! 2. **`first - 1` instead of the predecessor.** `binary_search` returns the first
//!    *committed* serial with `CDC_CREATED_AT >= T0`. A transaction that started after `T0`
//!    but is still open holds smaller serials than that first committed one, and `first - 1`
//!    puts them at or below the new high watermark, so they are never read (deterministic on
//!    a quiet table).
//!
//! # The rule used here
//!
//! `SERIAL_ID` and `CDC_CREATED_AT` come from the insert (trigger), not the commit, so a row
//! committed later than the old stream's coverage point `C` belongs to a transaction that
//! started at or after `C - max_transaction_duration`. The new source is re-read from
//!
//! ```text
//! T0 = min(now, C) - rewind,        rewind >= max_transaction_duration (validated)
//! start_hw = MAX(committed SERIAL_ID with CDC_CREATED_AT < T0)   (the predecessor)
//! ```
//!
//! Serials above `start_hw` that are not visible yet (open transactions) become holes on the
//! new source when newer serials are read, exactly as in normal CDC, and applies wait until
//! the high watermark reaches the new source's `MAX(SERIAL_ID)` at the switch (barrier), so
//! the rewind window lands in one apply without a transient regression.
//!
//! The rewind is configured per source group (default 90 minutes; the longest transaction is
//! about an hour) and must not be shorter than the group's `max_transaction_duration`; the
//! margin also absorbs clock skew between the worker and the sources. Serial order must follow
//! insert time (`ORDER` sequences on RAC).

use crate::control::{ControlStore, Coverage, EpochStart};
use dse_core::traits::{Checkpoint, StateStore};
use dse_core::{Error, Result, Split, SplitPayload};
use dse_engine::payload::CdcColumnsView;
use dse_engine::{EngineSource, EnumeratorLease, TableCheckpointState, TableSchema};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::time::Duration;

/// SwitchSource settings of one source group.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct SourceGroupSettings {
    /// How far before the old stream's coverage point the new source is re-read.
    pub rewind: Duration,
    /// Longest transaction expected on the group's sources.
    pub max_transaction_duration: Duration,
}

impl Default for SourceGroupSettings {
    fn default() -> Self {
        Self {
            rewind: Duration::from_secs(90 * 60),
            max_transaction_duration: Duration::from_secs(60 * 60),
        }
    }
}

impl SourceGroupSettings {
    /// The rewind must cover the longest transaction.
    pub fn validate(&self) -> Result<()> {
        if self.rewind < self.max_transaction_duration {
            return Err(Error::InvalidInput(format!(
                "SwitchSource rewind {:?} is shorter than max_transaction_duration {:?}: a \
                 transaction open across the switch would be skipped",
                self.rewind, self.max_transaction_duration
            )));
        }
        Ok(())
    }

    /// These settings with an explicit rewind (validated again by the caller).
    pub fn with_rewind(mut self, rewind: Option<Duration>) -> Self {
        if let Some(r) = rewind {
            self.rewind = r;
        }
        self
    }
}

/// SwitchSource settings per source group.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct SwitchSettings {
    /// Used for sources outside every group.
    pub default: SourceGroupSettings,
    /// Group name -> settings.
    pub groups: BTreeMap<String, SourceGroupSettings>,
    /// Source name -> group name.
    pub source_groups: BTreeMap<String, String>,
}

impl SwitchSettings {
    /// Settings of the group `source` belongs to.
    pub fn for_source(&self, source: &str) -> SourceGroupSettings {
        self.source_groups
            .get(source)
            .and_then(|g| self.groups.get(g))
            .copied()
            .unwrap_or(self.default)
    }

    /// Every group (and the default) must be valid.
    pub fn validate(&self) -> Result<()> {
        self.default.validate()?;
        for (name, g) in &self.groups {
            g.validate()
                .map_err(|e| Error::InvalidInput(format!("source group {name}: {e}")))?;
        }
        for (source, group) in &self.source_groups {
            if !self.groups.contains_key(group) {
                return Err(Error::InvalidInput(format!(
                    "source {source} is in unknown group {group}"
                )));
            }
        }
        Ok(())
    }
}

/// The rewind start `T0` for a switch at `now_ms` with the old stream covered up to
/// `coverage_ms` (see the module docs).
pub fn rewind_start_ms(now_ms: i64, coverage_ms: Option<i64>, rewind: Duration) -> i64 {
    let anchor = coverage_ms.map_or(now_ms, |c| c.min(now_ms));
    anchor.saturating_sub(i64::try_from(rewind.as_millis()).unwrap_or(i64::MAX))
}

/// `MAX(SERIAL_ID)` among committed rows with `CDC_CREATED_AT < t0_ms` (0 if none): every
/// serial above it was inserted at or after `t0_ms`.
pub async fn start_serial_before(
    source: &dyn EngineSource,
    schema: &TableSchema,
    t0_ms: i64,
) -> Result<u64> {
    let table = schema.table.as_str();
    let Some(first) = source.binary_search_serial_by_time(table, t0_ms).await? else {
        // Nothing committed at or after T0: everything visible is older.
        return Ok(source.max_serial_id(table).await?.unwrap_or(0));
    };
    // The predecessor: probe [first - k, first) with k doubling (usually k = 1 finds it).
    let mut k: u64 = 1;
    loop {
        let lo = first.saturating_sub(k).max(1);
        if lo >= first {
            return Ok(0);
        }
        let split = Split {
            id: 0,
            job_id: 0,
            table: table.to_string(),
            partition: None,
            payload: SplitPayload::Serial {
                lower: Some(lo),
                upper: Some(first),
            },
            estimated_rows: None,
        };
        let mut best: Option<u64> = None;
        for b in source.read_split_all(&split).await? {
            if let Some(m) = max_serial_in(schema, &b)? {
                best = Some(best.map_or(m, |x| x.max(m)));
            }
        }
        if let Some(p) = best {
            return Ok(p);
        }
        if lo == 1 {
            return Ok(0);
        }
        k = k.saturating_mul(2);
    }
}

fn max_serial_in(schema: &TableSchema, b: &dse_core::RecordBatch) -> Result<Option<u64>> {
    let view = CdcColumnsView::new(schema, b)?;
    let mut best = None;
    for i in 0..b.num_rows() {
        let s = view.serial(i)?;
        best = Some(best.map_or(s, |x: u64| x.max(s)));
    }
    Ok(best)
}

/// What a switch decided.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SwitchPlan {
    pub old_source: String,
    pub new_source: String,
    pub old_epoch: u32,
    pub new_epoch: u32,
    pub rewind_start_ms: i64,
    pub coverage_ms: Option<i64>,
    pub start_serial_hw: u64,
    pub switch_max_serial: u64,
    /// The checkpoint was already on the target from this operation (re-run).
    pub already_done: bool,
}

/// Move the table's checkpoint to `new_source` under `lease` (the enumerator lease; no stream
/// may run): bump the epoch, record the epoch start and the coverage carried over in the
/// control record, then save the checkpoint at the rewind start with the apply barrier.
#[allow(clippy::too_many_arguments)]
pub async fn switch_checkpoint(
    state: &dyn StateStore,
    control: &ControlStore,
    lease: &EnumeratorLease,
    schema: &TableSchema,
    new_source: &dyn EngineSource,
    group: SourceGroupSettings,
    op_id: Option<&str>,
    start_time_ms: Option<i64>,
    now_ms: i64,
) -> Result<SwitchPlan> {
    group.validate()?;
    let table = schema.table.as_str();
    let target = new_source.source_name().to_string();
    let cp = match state.load(table).await? {
        Some(c) => TableCheckpointState::from_json(&c.state)?,
        None => {
            return Err(Error::InvalidInput(format!(
                "{table} has no checkpoint: start its CdcStream before switching"
            )));
        }
    };
    let ctl = control.load(table).await?;
    if cp.source_name == target {
        let mine = op_id.is_some()
            && ctl
                .epochs
                .get(&cp.epoch)
                .is_some_and(|e| e.op.as_deref() == op_id);
        if mine {
            let start = ctl.epochs[&cp.epoch].start_serial;
            return Ok(SwitchPlan {
                old_source: target.clone(),
                new_source: target,
                old_epoch: cp.epoch.saturating_sub(1),
                new_epoch: cp.epoch,
                rewind_start_ms: 0,
                coverage_ms: None,
                start_serial_hw: start.saturating_sub(1),
                switch_max_serial: cp.rewind_apply_barrier.unwrap_or(0),
                already_done: true,
            });
        }
        return Err(Error::InvalidInput(format!(
            "{table} already reads {target}"
        )));
    }
    let coverage = ctl
        .coverage
        .filter(|c| c.epoch == cp.epoch)
        .map(|c| c.poll_ms);
    let t0 = match start_time_ms {
        Some(t) => t,
        None => {
            if coverage.is_none() {
                return Err(Error::InvalidInput(format!(
                    "{table}: no coverage point recorded for epoch {} on {} (the stream never \
                     completed a poll); pass extra.start_time_ms to choose the rewind start",
                    cp.epoch, cp.source_name
                )));
            }
            rewind_start_ms(now_ms, coverage, group.rewind)
        }
    };
    let new_epoch = cp.epoch.checked_add(1).ok_or(Error::Overflow)?;
    let switch_max = new_source.max_serial_id(table).await?.unwrap_or(0);
    let start_hw = start_serial_before(new_source, schema, t0).await?;
    // Carried coverage: rows created before T0 are in the log already; the new stream moves
    // it forward once it has caught up.
    let carried = Coverage {
        epoch: new_epoch,
        poll_ms: t0.saturating_add(i64::try_from(group.rewind.as_millis()).unwrap_or(0)),
    };
    let op = op_id.map(str::to_string);
    control
        .update(table, |c| {
            c.epochs.insert(
                new_epoch,
                EpochStart {
                    source: target.clone(),
                    start_serial: start_hw + 1,
                    op: op.clone(),
                },
            );
            c.coverage = Some(carried);
            c.dual_apply = None;
            Ok(())
        })
        .await?;
    let next = TableCheckpointState {
        source_name: target.clone(),
        epoch: new_epoch,
        hw: start_hw,
        holes: Vec::new(),
        last_batch_id: cp.last_batch_id,
        applied_batch_id: cp.applied_batch_id,
        incr_watermark_ms: None,
        rewind_apply_barrier: (switch_max > start_hw).then_some(switch_max),
    };
    state
        .save_batch(&[Checkpoint {
            table: table.to_string(),
            token: lease.fencing_token(),
            state: next.to_json()?,
        }])
        .await?;
    Ok(SwitchPlan {
        old_source: cp.source_name,
        new_source: target,
        old_epoch: cp.epoch,
        new_epoch,
        rewind_start_ms: t0,
        coverage_ms: coverage,
        start_serial_hw: start_hw,
        switch_max_serial: switch_max,
        already_done: false,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rewind_is_validated_against_the_longest_transaction() {
        let mut s = SwitchSettings::default();
        assert_eq!(s.default.rewind, Duration::from_secs(5400));
        s.validate().unwrap();
        s.groups.insert(
            "mfg".into(),
            SourceGroupSettings {
                rewind: Duration::from_secs(60),
                max_transaction_duration: Duration::from_secs(120),
            },
        );
        s.source_groups.insert("MFGB".into(), "mfg".into());
        assert!(s.validate().is_err());
        assert_eq!(s.for_source("MFGB").rewind, Duration::from_secs(60));
        assert_eq!(s.for_source("OTHER"), SourceGroupSettings::default());
        s.source_groups.insert("X".into(), "nope".into());
        assert!(s.validate().is_err());
    }

    #[test]
    fn rewind_starts_before_the_older_of_now_and_coverage() {
        let r = Duration::from_secs(10);
        assert_eq!(rewind_start_ms(100_000, None, r), 90_000);
        assert_eq!(rewind_start_ms(100_000, Some(50_000), r), 40_000);
        assert_eq!(rewind_start_ms(100_000, Some(150_000), r), 90_000);
    }
}
