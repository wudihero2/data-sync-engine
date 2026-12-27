//! Light SwitchSource planning: where to re-read the new source so that no row committed after
//! the switch is ever skipped.
//!
//! # The rule
//!
//! `SERIAL_ID` and `CDC_CREATED_AT` come from the insert (trigger), not the commit. The old
//! stream's **coverage point** `C` ([`crate::CdcStreamJob::coverage_ms`]) is the start of its
//! last poll after which every change committed before it was in `log`. A change committed on
//! the old source after `C` belongs to a transaction that started at or after
//! `C - max_transaction_duration`, and the standby has the same changes. So the new source is
//! re-read from
//!
//! ```text
//! T0       = min(now, C) - rewind,      rewind >= max_transaction_duration (validated)
//! start_hw = MAX(committed SERIAL_ID with CDC_CREATED_AT < T0)     (the predecessor)
//! ```
//!
//! Two mistakes this rules out:
//!
//! 1. **Anchoring on now.** When the old stream lags (slow log loads and applies, a stalled old
//!    source, the usual reason to switch), `now - rewind` is after `C`: inserts committed in
//!    the gap never reach raw (missing rows) and deletes and key changes in the gap are never
//!    applied (stale rows).
//! 2. **`first - 1` instead of the predecessor.** `binary_search_serial_by_time` returns the
//!    first *committed* serial with `CDC_CREATED_AT >= T0`. A transaction that started after
//!    `T0` and is still open holds smaller serials than that, and `first - 1` puts them at or
//!    below the new high watermark, so they are never read.
//!
//! Serials above `start_hw` that are not visible yet (open transactions) become holes on the
//! new source as soon as newer serials are read, exactly as in normal CDC. Applies wait until
//! the high watermark reaches the new source's `MAX(SERIAL_ID)` at the switch (the rewind apply
//! barrier), so the rewind window lands in one apply without a transient regression.
//!
//! The margin `rewind - max_transaction_duration` also absorbs clock skew between the worker
//! and the sources. Serial order must follow insert time (`ORDER` sequences on RAC).

use crate::checkpoint::{SwitchHoleRange, TableCheckpointState};
use crate::payload::{CdcColumnsView, TableSchema};
use crate::runtime::EnumeratorLease;
use crate::traits::EngineSource;
use dse_core::traits::{Checkpoint, StateStore};
use dse_core::{Error, RecordBatch, Result, Split, SplitPayload};
use serde::{Deserialize, Serialize};
use std::time::Duration;

/// How far a switch re-reads the new source, for one group of sources.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct RewindPolicy {
    /// How far before the old stream's coverage point the new source is re-read.
    pub rewind: Duration,
    /// Longest transaction expected on the sources.
    pub max_transaction_duration: Duration,
}

impl Default for RewindPolicy {
    /// 90 minutes of rewind for transactions of up to an hour.
    fn default() -> Self {
        Self {
            rewind: Duration::from_secs(90 * 60),
            max_transaction_duration: Duration::from_secs(60 * 60),
        }
    }
}

impl RewindPolicy {
    pub fn new(rewind: Duration, max_transaction_duration: Duration) -> Self {
        Self {
            rewind,
            max_transaction_duration,
        }
    }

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

    /// This policy with an explicit rewind (validate again before use).
    pub fn with_rewind(mut self, rewind: Option<Duration>) -> Self {
        if let Some(r) = rewind {
            self.rewind = r;
        }
        self
    }

    fn rewind_ms(&self) -> i64 {
        i64::try_from(self.rewind.as_millis()).unwrap_or(i64::MAX)
    }
}

/// What the rewind start is derived from.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RewindAnchor {
    /// The old stream's coverage point (`None`: it never completed a poll, which is refused).
    Coverage(Option<i64>),
    /// An explicit rewind start chosen by an operator (epoch milliseconds).
    StartTime(i64),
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
    let pre_search_max = source
        .max_serial_id(schema.table.as_str())
        .await?
        .unwrap_or(0);
    Ok(
        start_serial_and_first(source, schema, t0_ms, pre_search_max)
            .await?
            .0,
    )
}

/// [`start_serial_before`] plus the first committed serial created at or after `t0_ms` (the
/// new source's start serial), if any.
///
/// `pre_search_max` MUST be captured before calling `binary_search_serial_by_time`: when the
/// search returns `None` (no qualifying row committed yet), reusing `pre_search_max` avoids a
/// post-search `MAX` query that could leap over rows committed in the meantime.
async fn start_serial_and_first(
    source: &dyn EngineSource,
    schema: &TableSchema,
    t0_ms: i64,
    pre_search_max: u64,
) -> Result<(u64, Option<u64>)> {
    let table = schema.table.as_str();
    let Some(first) = source.binary_search_serial_by_time(table, t0_ms).await? else {
        // Nothing committed at or after T0 during the search: reuse the pre-search barrier
        // so rows committed after the search starts are never skipped.
        return Ok((pre_search_max, None));
    };
    let hw = predecessor_of(source, schema, first).await?;
    Ok((hw, Some(first)))
}

/// `MAX(SERIAL_ID)` among committed rows below `first` (0 if none).
async fn predecessor_of(
    source: &dyn EngineSource,
    schema: &TableSchema,
    first: u64,
) -> Result<u64> {
    let table = schema.table.as_str();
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

fn max_serial_in(schema: &TableSchema, b: &RecordBatch) -> Result<Option<u64>> {
    let view = CdcColumnsView::new(schema, b)?;
    let mut best = None;
    for i in 0..b.num_rows() {
        let s = view.serial(i)?;
        best = Some(best.map_or(s, |x: u64| x.max(s)));
    }
    Ok(best)
}

/// What a switch decided, and the checkpoint the new stream starts from.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SwitchPlan {
    pub old_source: String,
    pub new_source: String,
    pub old_epoch: u32,
    pub new_epoch: u32,
    /// `T0`: everything inserted at or after it on the new source is re-read.
    pub rewind_start_ms: i64,
    /// The old stream's coverage point the rewind was anchored on.
    pub coverage_ms: Option<i64>,
    /// New high watermark: the predecessor of the first serial created at or after `T0`.
    pub start_serial_hw: u64,
    /// The new source's `MAX(SERIAL_ID)` at the switch (the apply barrier when above the start).
    pub switch_max_serial: u64,
    /// The checkpoint to save for the new epoch.
    pub next: TableCheckpointState,
}

/// Plan a switch of a table whose stream is stopped at `current` to `new_source`.
pub async fn plan_switch(
    current: &TableCheckpointState,
    schema: &TableSchema,
    new_source: &dyn EngineSource,
    policy: RewindPolicy,
    anchor: RewindAnchor,
    now_ms: i64,
) -> Result<SwitchPlan> {
    policy.validate()?;
    let table = schema.table.as_str();
    if schema.is_time_mode() || current.time_capture.is_some() {
        return Err(Error::InvalidInput(format!(
            "{table}: a time-capture table is switched with plan_switch_time"
        )));
    }
    let (t0, coverage_ms) = match anchor {
        RewindAnchor::StartTime(t) => (t, None),
        RewindAnchor::Coverage(None) => {
            return Err(Error::InvalidInput(format!(
                "{table}: the stream on {} (epoch {}) has no coverage point (it never \
                 completed a poll), so the rewind start is unknown; choose one explicitly",
                current.source_name, current.epoch
            )));
        }
        RewindAnchor::Coverage(c) => (rewind_start_ms(now_ms, c, policy.rewind), c),
    };
    let new_epoch = current.epoch.checked_add(1).ok_or(Error::Overflow)?;
    let switch_max_serial = new_source.max_serial_id(table).await?.unwrap_or(0);
    let (start_serial_hw, first) =
        start_serial_and_first(new_source, schema, t0, switch_max_serial).await?;
    // Q56: serials between the predecessor and the start serial were not committed at the
    // switch; they become a hole that is closed after `max_transaction_duration`.
    let switch_hole = first
        .filter(|&f| f > start_serial_hw.saturating_add(1))
        .map(|f| SwitchHoleRange {
            start: start_serial_hw + 1,
            end: f - 1,
            switched_at_ms: now_ms,
            close_after_ms: u64::try_from(policy.max_transaction_duration.as_millis())
                .unwrap_or(u64::MAX),
        });
    let next = TableCheckpointState {
        source_name: new_source.source_name().to_string(),
        epoch: new_epoch,
        hw: start_serial_hw,
        holes: Vec::new(),
        last_batch_id: current.last_batch_id,
        applied_batch_id: current.applied_batch_id,
        apply_backlog: current.apply_backlog.clone(),
        time_log_journal: Default::default(),
        coverage_ms: None,
        incr_watermark_ms: None,
        rewind_apply_barrier: (switch_max_serial > start_serial_hw).then_some(switch_max_serial),
        switch_hole,
        switch_hole_audit: current.switch_hole_audit.clone(),
        time_capture: None,
        settle_window_secs: None,
        hw_ts_micros_min: None,
    };
    Ok(SwitchPlan {
        old_source: current.source_name.clone(),
        new_source: next.source_name.clone(),
        old_epoch: current.epoch,
        new_epoch,
        rewind_start_ms: t0,
        coverage_ms,
        start_serial_hw,
        switch_max_serial,
        next,
    })
}

/// Plan a SwitchSource of a time-capture table (docs/cdc-time-capture.md section 7.10).
///
/// The new source has its own queue table, ROWIDs and clock, so nothing of the old ledger
/// carries over. The new epoch starts with a fresh time-capture state at
///
/// ```text
/// anchor = min(new source db_now, old hw_ts)      (native micros; db_now alone without hw)
/// hw_ts  = anchor - settle_window                 (or the explicit start time)
/// ```
///
/// so it re-reads one settle window: every change the old stream had not settled yet (late
/// commits included) is read again from the standby, which has the same changes. Rows read
/// twice are harmless (at-least-once log, and the new epoch's `__seq` is greater than every
/// old one). Applies wait until the new `hw_ts` reaches `anchor` (the rewind apply barrier),
/// so the window lands in raw without a transient regression.
pub async fn plan_switch_time(
    current: &TableCheckpointState,
    schema: &TableSchema,
    new_source: &dyn EngineSource,
    settle_window: Duration,
    anchor: RewindAnchor,
) -> Result<SwitchPlan> {
    let table = schema.table.as_str();
    if !schema.is_time_mode() {
        return Err(Error::InvalidInput(format!(
            "{table}: plan_switch_time needs a time-capture table"
        )));
    }
    // State and anchors are native micros: they only carry over between columns with the
    // same coordinates (checked before any query of the target).
    let target = new_source.time_column(table)?.ok_or_else(|| {
        Error::InvalidInput(format!(
            "SwitchSource of time-capture table {table}: target source {} does not describe its \
             created-at column, so its time zone cannot be checked",
            new_source.source_name()
        ))
    })?;
    crate::payload::check_switch_time_column(table, &schema.time_column(), &target)?;
    let tz = schema.created_at_tz;
    let settle = i64::try_from(settle_window.as_micros()).map_err(|_| Error::Overflow)?;
    let new_epoch = current.epoch.checked_add(1).ok_or(Error::Overflow)?;
    let probe = new_source.time_probe(table).await?;
    let (start, barrier, coverage_ms) = match anchor {
        RewindAnchor::StartTime(t_ms) => {
            let start = crate::native_time::utc_to_native(tz, t_ms.saturating_mul(1000));
            (
                start,
                probe.db_now_micros.min(start.saturating_add(settle)),
                None,
            )
        }
        RewindAnchor::Coverage(c) => {
            let anchor = current
                .time_capture
                .as_ref()
                .map_or(probe.db_now_micros, |s| {
                    s.hw_ts_micros.min(probe.db_now_micros)
                });
            (anchor.saturating_sub(settle), anchor, c)
        }
    };
    let mut state = dse_core::time_capture::TimeCaptureState::new(start);
    state.scn_ordered = Some(schema.scn_seq_layout());
    let start_utc = crate::native_time::native_bound_to_utc(tz, start);
    let next = TableCheckpointState {
        source_name: new_source.source_name().to_string(),
        epoch: new_epoch,
        hw: 0,
        holes: Vec::new(),
        last_batch_id: current.last_batch_id,
        applied_batch_id: current.applied_batch_id,
        apply_backlog: current.apply_backlog.clone(),
        time_log_journal: Default::default(),
        coverage_ms: None,
        incr_watermark_ms: None,
        rewind_apply_barrier: (barrier > start).then(|| u64::try_from(barrier).unwrap_or(0)),
        switch_hole: None,
        switch_hole_audit: current.switch_hole_audit.clone(),
        time_capture: Some(state),
        settle_window_secs: Some(settle_window.as_secs()),
        hw_ts_micros_min: Some(start_utc),
    };
    Ok(SwitchPlan {
        old_source: current.source_name.clone(),
        new_source: next.source_name.clone(),
        old_epoch: current.epoch,
        new_epoch,
        rewind_start_ms: start_utc.div_euclid(1000),
        coverage_ms,
        start_serial_hw: 0,
        switch_max_serial: 0,
        next,
    })
}

impl SwitchPlan {
    /// Stamp the switch completion time (engine clock ms) on the switch hole tag, if any.
    pub fn mark_switched_at(&mut self, now_ms: i64) {
        if let Some(h) = self.next.switch_hole.as_mut() {
            h.switched_at_ms = now_ms;
        }
    }

    /// The coverage the new epoch starts with: everything created before `T0 + rewind` that
    /// the old stream had read is in `log`, and the new stream re-reads from `T0`.
    pub fn carried_coverage_ms(&self, policy: RewindPolicy) -> i64 {
        self.rewind_start_ms.saturating_add(policy.rewind_ms())
    }

    /// Save the new epoch's checkpoint of `table` under `lease` (its enumerator lease).
    pub async fn save(
        &self,
        state_store: &dyn StateStore,
        table: &str,
        lease: &EnumeratorLease,
    ) -> Result<()> {
        state_store
            .save_batch(&[Checkpoint {
                table: table.to_string(),
                token: lease.fencing_token(),
                state: self.next.to_json()?,
            }])
            .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn time_switch_needs_the_same_created_at_coordinates() {
        use crate::payload::{TimeColumn, check_switch_time_column};
        let col = |tz: Option<chrono_tz::Tz>, ty: &str| TimeColumn {
            tz,
            type_name: Some(ty.to_string()),
        };
        let taipei = Some(chrono_tz::Asia::Taipei);
        let la = Some(chrono_tz::America::Los_Angeles);
        // Same zone and type: native coordinates mean the same instants.
        check_switch_time_column(
            "T",
            &col(taipei, "TIMESTAMP(6)"),
            &col(taipei, "TIMESTAMP(6)"),
        )
        .unwrap();
        // Both explicit-TZ: UTC coordinates on both sides, whatever the exact type.
        check_switch_time_column("T", &col(None, "TSTZ(6)"), &col(None, "TSLTZ(6)")).unwrap();
        for (old, new) in [
            (col(taipei, "TIMESTAMP(6)"), col(la, "TIMESTAMP(6)")),
            (col(taipei, "TIMESTAMP(6)"), col(taipei, "DATE")),
            (col(taipei, "TIMESTAMP(6)"), col(None, "TSTZ(6)")),
            (col(None, "TSTZ(6)"), col(la, "TIMESTAMP(6)")),
        ] {
            let e = check_switch_time_column("T", &old, &new).unwrap_err();
            assert!(
                matches!(&e, Error::InvalidInput(m) if m.contains("same zone and type")),
                "{old:?} -> {new:?}: {e:?}"
            );
        }
    }

    #[test]
    fn rewind_is_validated_against_the_longest_transaction() {
        RewindPolicy::default().validate().unwrap();
        assert_eq!(RewindPolicy::default().rewind, Duration::from_secs(5400));
        let short = RewindPolicy::new(Duration::from_secs(60), Duration::from_secs(120));
        assert!(short.validate().is_err());
        assert!(
            short
                .with_rewind(Some(Duration::from_secs(120)))
                .validate()
                .is_ok()
        );
    }

    #[test]
    fn rewind_starts_before_the_older_of_now_and_coverage() {
        let r = Duration::from_secs(10);
        assert_eq!(rewind_start_ms(100_000, None, r), 90_000);
        assert_eq!(rewind_start_ms(100_000, Some(50_000), r), 40_000);
        assert_eq!(rewind_start_ms(100_000, Some(150_000), r), 90_000);
    }

    /// Audit #3 H4: when `binary_search_serial_by_time` returns `None` and a new row commits
    /// immediately afterward, `plan_switch` and `start_serial_before` must NOT issue a fresh
    /// post-search `MAX(SERIAL_ID)` that leaps past the newly committed row.
    #[tokio::test]
    async fn switch_none_search_uses_pre_search_max_and_never_skips_new_commit() {
        use async_trait::async_trait;
        use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};

        struct RacingCommitSource {
            max_serial: AtomicU64,
            max_calls: AtomicUsize,
            commit_on_search: u64,
        }

        #[async_trait]
        impl EngineSource for RacingCommitSource {
            fn source_name(&self) -> &str {
                "ora_standby"
            }
            fn current_time_ms(&self) -> i64 {
                100_000
            }
            fn open_reader(&self) -> Box<dyn dse_core::traits::Source> {
                unreachable!("open_reader not used by plan_switch")
            }
            async fn plan_snapshot_splits(
                &self,
                _job_id: u64,
                _table: &str,
                _target_splits: usize,
            ) -> Result<Vec<Split>> {
                Ok(Vec::new())
            }
            async fn read_split_all(&self, _split: &Split) -> Result<Vec<RecordBatch>> {
                Ok(Vec::new())
            }
            async fn max_serial_id(&self, _table: &str) -> Result<Option<u64>> {
                self.max_calls.fetch_add(1, Ordering::SeqCst);
                Ok(Some(self.max_serial.load(Ordering::SeqCst)))
            }
            async fn max_watermark(&self, _table: &str) -> Result<Option<i64>> {
                Ok(None)
            }
            async fn binary_search_serial_by_time(
                &self,
                _table: &str,
                _target_time_ms: i64,
            ) -> Result<Option<u64>> {
                // Simulate a row committing right as the search returns None: a subsequent
                // MAX(SERIAL_ID) query would see `commit_on_search` and skip it.
                self.max_serial
                    .store(self.commit_on_search, Ordering::SeqCst);
                Ok(None)
            }
            async fn reconcile_cdc_distinct_count(
                &self,
                _table: &str,
                _from_serial: u64,
                _to_serial: u64,
            ) -> Result<u64> {
                Ok(0)
            }
        }

        let schema = crate::testkit::lot_schema("mfg__lot");
        let current = TableCheckpointState {
            source_name: "ora_primary".into(),
            epoch: 1,
            hw: 100,
            holes: Vec::new(),
            last_batch_id: 0,
            applied_batch_id: 0,
            apply_backlog: Vec::new(),
            time_log_journal: Default::default(),
            coverage_ms: Some(90_000),
            incr_watermark_ms: None,
            rewind_apply_barrier: None,
            switch_hole: None,
            switch_hole_audit: Vec::new(),
            time_capture: None,
            settle_window_secs: None,
            hw_ts_micros_min: None,
        };
        let policy = RewindPolicy::new(Duration::from_secs(60), Duration::from_secs(30));

        // 1. `plan_switch` reuses pre-search `switch_max_serial` (100), not post-search 105.
        let src = RacingCommitSource {
            max_serial: AtomicU64::new(100),
            max_calls: AtomicUsize::new(0),
            commit_on_search: 105,
        };
        let plan = plan_switch(
            &current,
            &schema,
            &src,
            policy,
            RewindAnchor::Coverage(Some(90_000)),
            100_000,
        )
        .await
        .unwrap();
        assert_eq!(plan.switch_max_serial, 100);
        assert_eq!(plan.start_serial_hw, 100);
        assert_eq!(plan.next.hw, 100);
        assert_eq!(
            src.max_calls.load(Ordering::SeqCst),
            1,
            "plan_switch must not issue a post-search max_serial_id query"
        );

        // 2. `start_serial_before` also uses the pre-search max (100), not post-search 105.
        let src2 = RacingCommitSource {
            max_serial: AtomicU64::new(100),
            max_calls: AtomicUsize::new(0),
            commit_on_search: 105,
        };
        let hw = start_serial_before(&src2, &schema, 30_000).await.unwrap();
        assert_eq!(hw, 100);
        assert_eq!(src2.max_calls.load(Ordering::SeqCst), 1);
    }
}
