//! SwitchSource orchestration: per-source-group rewind settings and the switch of a table's
//! checkpoint under the enumerator lease, recorded in the control record.
//!
//! Where the new source is re-read from is decided by the engine
//! ([`dse_engine::switch`]: `T0 = min(now, coverage) - rewind`, start at the predecessor of
//! the first serial created at or after `T0`, apply barrier, rewind validated against
//! `max_transaction_duration`). This module only supplies the inputs the engine cannot know
//! across processes (the old stream's coverage point persisted in the checkpoint, the
//! source group's policy, an operator's explicit start) and records the result (the new
//! epoch's start serial and the coverage carried over).

use crate::control::{ControlStore, Coverage, EpochStart};
use dse_core::traits::StateStore;
use dse_core::{Error, Result};
use dse_engine::{
    EngineSource, EnumeratorLease, RewindAnchor, RewindPolicy, SwitchPlan, TableCheckpointState,
    TableSchema, plan_switch, plan_switch_time,
};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::time::Duration;

/// SwitchSource settings of one source group (rewind and longest transaction; the rewind
/// must not be shorter, see [`RewindPolicy::validate`]).
pub type SourceGroupSettings = RewindPolicy;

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

/// A switch recorded by [`switch_checkpoint`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SwitchRecord {
    #[serde(flatten)]
    pub plan: SwitchPlan,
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
    time_settle: Option<Duration>,
) -> Result<SwitchRecord> {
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
        let mine = ctl
            .epochs
            .get(&cp.epoch)
            .filter(|e| op_id.is_some() && e.op.as_deref() == op_id);
        if let Some(e) = mine {
            let start = e.start_serial.saturating_sub(1);
            return Ok(SwitchRecord {
                plan: SwitchPlan {
                    old_source: target.clone(),
                    new_source: target,
                    old_epoch: cp.epoch.saturating_sub(1),
                    new_epoch: cp.epoch,
                    rewind_start_ms: 0,
                    coverage_ms: None,
                    start_serial_hw: start,
                    switch_max_serial: cp.rewind_apply_barrier.unwrap_or(0),
                    next: cp,
                },
                already_done: true,
            });
        }
        return Err(Error::InvalidInput(format!(
            "{table} already reads {target}"
        )));
    }
    let anchor = match start_time_ms {
        Some(t) => RewindAnchor::StartTime(t),
        None => RewindAnchor::Coverage(
            cp.coverage_ms.max(
                ctl.coverage
                    .filter(|c| c.epoch == cp.epoch)
                    .map(|c| c.poll_ms),
            ),
        ),
    };
    let planned = match time_settle {
        // A time-capture table restarts capture on the new source (fresh ledger).
        Some(settle) if schema.is_time_mode() => {
            plan_switch_time(&cp, schema, new_source, settle, anchor).await
        }
        _ => plan_switch(&cp, schema, new_source, group, anchor, now_ms).await,
    };
    let mut plan = planned.map_err(|e| match e {
        Error::InvalidInput(m) if m.contains("coverage point") => Error::InvalidInput(format!(
            "{m} (pass extra.start_time_ms to choose the rewind start)"
        )),
        e => e,
    })?;
    // The control record first: a crash before the checkpoint save leaves an entry for an
    // epoch the table never reached, which a re-run overwrites.
    let carried = Coverage {
        epoch: plan.new_epoch,
        poll_ms: plan.carried_coverage_ms(group),
    };
    let op = op_id.map(str::to_string);
    control
        .update(table, |c| {
            c.epochs.insert(
                plan.new_epoch,
                EpochStart {
                    source: target.clone(),
                    start_serial: plan.start_serial_hw + 1,
                    op: op.clone(),
                },
            );
            c.coverage = Some(carried);
            c.dual_apply = None;
            Ok(())
        })
        .await?;
    plan.mark_switched_at(new_source.current_time_ms().max(now_ms));
    plan.save(state, table, lease).await?;
    Ok(SwitchRecord {
        plan,
        already_done: false,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    #[test]
    fn every_group_is_validated() {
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
}
