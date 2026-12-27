//! Source column type changes on a warm worker (reviews rv-cursor2 L2, rv-cursor3 M1).
//!
//! A worker keeps the `SourceSchema` read at bootstrap, and the snapshot reader binds index
//! split bounds by its column types. An in-place DDL that changes a column's *bind family*
//! (`VARCHAR2` <-> `NVARCHAR2`, string <-> `RAW`, any other type family change) would leave the
//! worker binding the old type. Length or precision changes keep the family (and the bind) and
//! are ignored.
//!
//! The change is handled without a re-bootstrap and without touching the Doris side:
//! 1. *Detect* ([`bind_family_changes`]) against the cached table metadata.
//! 2. *Prepare* ([`prepare_bind_family_swap`]) from fresh metadata: only the changed columns'
//!    Oracle types are replaced, and only if each one's Arrow and Doris types stay the same, so
//!    the log / raw tables and the sink bindings stay valid unchanged. Otherwise the change is
//!    refused, the old schema stays, and jobs of the table fail with the reason until the table
//!    is re-bootstrapped. Preparation is rate limited per table ([`SchemaSwapGate::may_prepare`]),
//!    so flapping metadata cannot loop on dictionary reads.
//! 3. *Apply* all at once ([`SchemaSwapGate::try_apply`]), only at a safe point of the table:
//!    no job of the table in flight on this worker, and either no stream of the table running or
//!    the stream itself applying with its job stopped (it then restarts from its checkpoint).
//!    Readers are opened per split, so applying between jobs keeps every job on one schema.
//!    A stream without a running job (standby on a non-owner worker, or after a lost lease)
//!    is a safe point too: it applies at its next config watch without starting a job.
//!
//! Waiting and failures (review rv-cursor4): a job start waits at most
//! [`SCHEMA_SAFE_POINT_JOB_WAIT`] for a safe point and is then refused; a change pending
//! longer than [`SCHEMA_SAFE_POINT_ALERT_AFTER`] raises one `DSE-012` alert per change. A
//! metadata read error is transient: it never bypasses a pending or refused change, never
//! records a refusal, and the fresh read is retried with backoff
//! ([`SCHEMA_PREPARE_RETRY_BASE`] doubling, capped at [`SCHEMA_PREPARE_MIN_INTERVAL`]). Only a
//! schema the swap cannot take ([`prepare_bind_family_swap`]) is refused.
use dse_core::{Error, Result};
use dse_source_oracle::types::OracleColumnType;
use dse_source_oracle::{SourceSchema, TableMeta};
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

/// At most one fresh-metadata preparation per table per this interval.
pub const SCHEMA_PREPARE_MIN_INTERVAL: Duration = Duration::from_secs(600);

/// First retry delay after a failed fresh-metadata read; doubles per failure, capped at
/// [`SCHEMA_PREPARE_MIN_INTERVAL`].
pub const SCHEMA_PREPARE_RETRY_BASE: Duration = Duration::from_secs(5);

/// How long a job start waits for a safe point before it is refused. A stream reaches its
/// safe point within one `config_watch_interval` (30 s by default) once no job of the table
/// is in flight, so this covers a stream restart with margin.
pub const SCHEMA_SAFE_POINT_JOB_WAIT: Duration = Duration::from_secs(60);

/// A prepared change still not applied after this long raises one alert (`DSE-012`,
/// `StepFailed` routing): a long job of the table, or a stream that does not reach its safe
/// point, blocks the swap and new jobs.
pub const SCHEMA_SAFE_POINT_ALERT_AFTER: Duration = Duration::from_secs(300);

/// The bind a column's values get, by type family. Lengths and precision do not matter: every
/// string of a family binds the same fixed type.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BindFamily {
    /// `VARCHAR2`, `CHAR`.
    Text,
    /// `NVARCHAR2`, `NCHAR`.
    NText,
    /// `NUMBER`, `FLOAT`, `BINARY_FLOAT`, `BINARY_DOUBLE`.
    Number,
    /// `DATE`, `TIMESTAMP`.
    DateTime,
    TimestampTz,
    TimestampLtz,
    Raw,
    Unsupported(String),
}

pub fn bind_family(ty: &OracleColumnType) -> BindFamily {
    use OracleColumnType as T;
    match ty {
        T::Varchar2 { .. } | T::Char { .. } => BindFamily::Text,
        T::NVarchar2 { .. } | T::NChar { .. } => BindFamily::NText,
        T::Number { .. } | T::Float { .. } | T::BinaryFloat | T::BinaryDouble => BindFamily::Number,
        T::Date | T::Timestamp { .. } => BindFamily::DateTime,
        T::TimestampTz { .. } => BindFamily::TimestampTz,
        T::TimestampLtz { .. } => BindFamily::TimestampLtz,
        T::Raw { .. } => BindFamily::Raw,
        T::Unsupported(t) => BindFamily::Unsupported(t.clone()),
    }
}

/// Registered source columns whose bind family in `meta` differs, or that `meta` no longer
/// has, as `COLUMN: old -> new`. Width and precision changes are not listed.
pub fn bind_family_changes(schema: &SourceSchema, meta: &TableMeta) -> Vec<String> {
    schema
        .columns
        .iter()
        .filter_map(|c| match meta.column(&c.name) {
            Some(m) if bind_family(&m.oracle_type) == bind_family(&c.oracle_type) => None,
            Some(m) => Some(format!(
                "{}: {:?} -> {:?}",
                c.name, c.oracle_type, m.oracle_type
            )),
            None => Some(format!("{}: {:?} -> (gone)", c.name, c.oracle_type)),
        })
        .collect()
}

/// The registered schema with the bind-family-changed columns' Oracle types taken from
/// `fresh` (the same table read again from the dictionary). Errs, naming the column, when a
/// column is gone or its Arrow or Doris type changed: the Doris tables and sink bindings would
/// need a change, which only a re-bootstrap may do.
pub fn prepare_bind_family_swap(
    registered: &SourceSchema,
    fresh: &SourceSchema,
) -> Result<SourceSchema> {
    let mut out = registered.clone();
    for col in &mut out.columns {
        let Some(f) = fresh.column(&col.name) else {
            return Err(Error::InvalidInput(format!(
                "{}.{}: column {} is gone at the source; re-bootstrap the table",
                registered.owner, registered.table, col.name
            )));
        };
        if bind_family(&f.oracle_type) == bind_family(&col.oracle_type) {
            continue;
        }
        if f.arrow_type != col.arrow_type || f.doris_type != col.doris_type {
            return Err(Error::InvalidInput(format!(
                "{}.{}: column {} changed from {:?} to {:?}, which changes its Doris type \
                 ({} -> {}) or Arrow type; the Doris tables are never altered in place, so \
                 re-bootstrap the table (docs/runbook.md)",
                registered.owner,
                registered.table,
                col.name,
                col.oracle_type,
                f.oracle_type,
                col.doris_type,
                f.doris_type
            )));
        }
        col.oracle_type = f.oracle_type.clone();
    }
    Ok(out)
}

#[derive(Debug, Default)]
struct TableState {
    jobs: usize,
    streams: usize,
    /// True while a job is currently fetching fresh metadata to prepare a swap.
    preparing: bool,
    pending: Option<(SourceSchema, Vec<String>)>,
    refused: Option<String>,
    /// No fresh-metadata preparation before this instant (rate limit or retry backoff).
    next_prepare: Option<Instant>,
    /// Consecutive failed fresh-metadata reads.
    prepare_failures: u32,
    /// When the pending change was prepared, and whether its overdue alert was sent.
    pending_since: Option<Instant>,
    alerted: bool,
}

/// Outcome of [`SchemaSwapGate::try_apply`].
#[derive(Debug, PartialEq, Eq)]
pub enum ApplyOutcome {
    Applied(Vec<String>),
    NothingPending,
    /// A job (or a running stream) of the table is in flight: the change stays pending.
    NotSafe,
}

/// Per-table busy counts and the prepared change, behind one lock so the safe-point test and
/// the swap are atomic.
#[derive(Debug, Clone)]
pub struct SchemaSwapGate {
    inner: Arc<Mutex<HashMap<String, TableState>>>,
    min_interval: Duration,
}

impl Default for SchemaSwapGate {
    fn default() -> Self {
        Self::new(SCHEMA_PREPARE_MIN_INTERVAL)
    }
}

/// Held while a job or stream of a table runs; see [`SchemaSwapGate::job`].
#[derive(Debug)]
pub struct BusyGuard {
    gate: SchemaSwapGate,
    table: String,
    stream: bool,
}

impl Drop for BusyGuard {
    fn drop(&mut self) {
        self.gate.with(&self.table, |s| {
            if self.stream {
                s.streams = s.streams.saturating_sub(1);
            } else {
                s.jobs = s.jobs.saturating_sub(1);
            }
        });
    }
}

/// Held while a fresh-metadata preparation is in flight for a table.
/// Clears `preparing` on drop (and clears `next_prepare` if dropped before completing, e.g. on
/// task cancellation) so a cancelled preparation never locks out retries.
#[derive(Debug)]
pub struct PrepareGuard {
    gate: SchemaSwapGate,
    table: String,
    completed: bool,
}

impl PrepareGuard {
    /// Mark the preparation outcome as recorded so dropping the guard preserves `next_prepare`.
    pub fn finish(mut self) {
        self.completed = true;
    }
}

impl Drop for PrepareGuard {
    fn drop(&mut self) {
        self.gate.with(&self.table, |s| {
            s.preparing = false;
            if !self.completed {
                s.next_prepare = None;
            }
        });
    }
}

impl SchemaSwapGate {
    pub fn new(min_interval: Duration) -> Self {
        Self {
            inner: Arc::default(),
            min_interval,
        }
    }

    fn with<T>(&self, table: &str, f: impl FnOnce(&mut TableState) -> T) -> T {
        let mut g = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        f(g.entry(table.to_string()).or_default())
    }

    /// Mark a job of `table` in flight until the guard drops.
    pub fn job(&self, table: &str) -> BusyGuard {
        self.with(table, |s| s.jobs += 1);
        BusyGuard {
            gate: self.clone(),
            table: table.to_string(),
            stream: false,
        }
    }

    /// Mark a stream of `table` running until the guard drops.
    pub fn stream(&self, table: &str) -> BusyGuard {
        self.with(table, |s| s.streams += 1);
        BusyGuard {
            gate: self.clone(),
            table: table.to_string(),
            stream: true,
        }
    }

    /// True while any one-shot job holds a [`BusyGuard`] for `table`.
    pub fn has_active_jobs(&self, table: &str) -> bool {
        let g = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        g.get(table).is_some_and(|s| s.jobs > 0)
    }

    /// True when neither a one-shot job nor a stream holds a [`BusyGuard`] for `table`.
    pub fn is_idle(&self, table: &str) -> bool {
        let g = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        g.get(table).is_none_or(|s| s.jobs == 0 && s.streams == 0)
    }

    /// True while another job is currently fetching fresh metadata to prepare a swap for `table`.
    pub fn is_preparing(&self, table: &str) -> bool {
        let g = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        g.get(table).is_some_and(|s| s.preparing)
    }

    /// Acquire a [`PrepareGuard`] when `table` is not already preparing, was not prepared within
    /// the interval, and no retry backoff is running.
    pub fn try_begin_prepare(&self, table: &str, now: Instant) -> Option<PrepareGuard> {
        let acquired = self.with(table, |s| {
            if s.preparing || s.next_prepare.is_some_and(|t| now < t) {
                return false;
            }
            s.preparing = true;
            s.next_prepare = Some(now + self.min_interval);
            true
        });
        acquired.then(|| PrepareGuard {
            gate: self.clone(),
            table: table.to_string(),
            completed: false,
        })
    }

    /// True (and the attempt recorded) when `table` is not preparing, was not prepared within
    /// the interval, and no retry backoff is running.
    pub fn may_prepare(&self, table: &str, now: Instant) -> bool {
        self.with(table, |s| {
            if s.preparing || s.next_prepare.is_some_and(|t| now < t) {
                return false;
            }
            s.next_prepare = Some(now + self.min_interval);
            true
        })
    }

    /// The fresh-metadata read of a preparation failed (a transient error, not a refusal):
    /// allow the next attempt after a backoff that doubles per consecutive failure, capped at
    /// the preparation interval. Pending and refused changes stay as they are.
    pub fn prepare_failed(&self, table: &str, now: Instant) -> Duration {
        self.with(table, |s| {
            s.prepare_failures = s.prepare_failures.saturating_add(1);
            let shift = (s.prepare_failures - 1).min(16);
            let backoff = SCHEMA_PREPARE_RETRY_BASE
                .saturating_mul(1 << shift)
                .min(self.min_interval);
            s.next_prepare = Some(now + backoff);
            backoff
        })
    }

    /// True when the last preparation failed transiently and is waiting out retry backoff.
    pub fn in_retry_backoff(&self, table: &str) -> bool {
        self.with(table, |s| s.prepare_failures > 0)
    }

    /// Once per pending change: its age and changes, when it has waited at least `after`.
    pub fn take_overdue_alert(
        &self,
        table: &str,
        now: Instant,
        after: Duration,
    ) -> Option<(Duration, Vec<String>)> {
        self.with(table, |s| {
            let since = s.pending_since?;
            let (_, changes) = s.pending.as_ref()?;
            let age = now.saturating_duration_since(since);
            if s.alerted || age < after {
                return None;
            }
            s.alerted = true;
            Some((age, changes.clone()))
        })
    }

    pub fn set_pending(&self, table: &str, schema: SourceSchema, changes: Vec<String>) {
        self.with(table, |s| {
            s.pending = Some((schema, changes));
            s.refused = None;
            s.prepare_failures = 0;
            s.pending_since = Some(Instant::now());
            s.alerted = false;
        });
    }

    /// A refused change: the old schema stays and [`Self::refused`] reports why.
    pub fn set_refused(&self, table: &str, reason: String) {
        self.with(table, |s| {
            s.pending = None;
            s.refused = Some(reason);
            s.prepare_failures = 0;
            s.pending_since = None;
        });
    }

    /// The source matches the registered schema again: drop any pending or refused change.
    pub fn clear(&self, table: &str) {
        self.with(table, |s| {
            s.pending = None;
            s.refused = None;
            s.prepare_failures = 0;
            s.pending_since = None;
        });
    }

    pub fn refused(&self, table: &str) -> Option<String> {
        self.with(table, |s| s.refused.clone())
    }

    /// The prepared change of `table`, if any (whether or not it can apply now).
    pub fn pending(&self, table: &str) -> Option<Vec<String>> {
        self.with(table, |s| s.pending.as_ref().map(|(_, c)| c.clone()))
    }

    /// The prepared change, only when a stream of `table` could apply it now (no job in
    /// flight): the stream then stops its job, calls [`Self::try_apply`] and restarts.
    pub fn pending_for_stream(&self, table: &str) -> Option<Vec<String>> {
        self.with(table, |s| {
            (s.jobs == 0)
                .then(|| s.pending.as_ref().map(|(_, c)| c.clone()))
                .flatten()
        })
    }

    /// Apply the prepared change with `apply` (all at once, under the gate's lock) when
    /// `table` is at a safe point: no job in flight, and no stream running unless the caller
    /// is that stream with its job stopped (`stream_stopped`).
    pub fn try_apply(
        &self,
        table: &str,
        stream_stopped: bool,
        apply: impl FnOnce(SourceSchema),
    ) -> ApplyOutcome {
        self.with(table, |s| {
            if s.pending.is_none() {
                return ApplyOutcome::NothingPending;
            }
            if s.jobs > 0 || (s.streams > 0 && !stream_stopped) {
                return ApplyOutcome::NotSafe;
            }
            let (schema, changes) = s.pending.take().expect("pending");
            s.pending_since = None;
            apply(schema);
            ApplyOutcome::Applied(changes)
        })
    }
}

/// What [`check_source_change`] needs from the worker for one table.
#[async_trait::async_trait]
pub trait SourceChangeProbe: Send + Sync {
    /// The registered source schema, if the table is registered.
    fn registered(&self) -> Option<SourceSchema>;
    /// The (cached) table metadata. An error is transient.
    async fn cached_meta(&self) -> Result<TableMeta>;
    /// The table metadata read fresh from the dictionary. An error is transient.
    async fn fresh_meta(&self) -> Result<TableMeta>;
    /// The source schema of fresh metadata. An error refuses the change.
    fn schema_of(&self, meta: &TableMeta) -> Result<SourceSchema>;
    /// Register the prepared schema (all at once, keeping the watermark).
    fn apply(&self, schema: SourceSchema);
    /// Raise the overdue alert.
    async fn alert(&self, subject: &str, body: &str);
}

/// Bounds of a job's wait for a safe point.
#[derive(Debug, Clone, Copy)]
pub struct SafePointWait {
    /// Longest wait of one job start.
    pub wait: Duration,
    /// Gate re-check interval while waiting.
    pub poll: Duration,
    /// Age of a pending change that raises its alert.
    pub alert_after: Duration,
}

impl Default for SafePointWait {
    fn default() -> Self {
        Self {
            wait: SCHEMA_SAFE_POINT_JOB_WAIT,
            poll: Duration::from_secs(1),
            alert_after: SCHEMA_SAFE_POINT_ALERT_AFTER,
        }
    }
}

/// At a job start of `table`: detect, prepare and (at a safe point, waiting at most
/// `w.wait`) apply a bind family change. `Ok` means the job may run on the registered
/// schema. Errs while a change is refused (`InvalidInput`), could not be prepared because a
/// metadata read failed (`Backend`, retried with backoff), is rate limited, or did not reach
/// a safe point in time (alerting once when it is older than `w.alert_after`).
pub async fn check_source_change(
    gate: &SchemaSwapGate,
    table: &str,
    probe: &dyn SourceChangeProbe,
    w: &SafePointWait,
) -> Result<()> {
    let Some(registered) = probe.registered() else {
        return Ok(());
    };
    let changes = match probe.cached_meta().await {
        Ok(meta) => {
            let changes = bind_family_changes(&registered, &meta);
            if changes.is_empty() {
                gate.clear(table);
                return Ok(());
            }
            Some(changes)
        }
        Err(e) => {
            // A transient read error does not bypass what is already known (review
            // rv-cursor4 L1): a refused change still refuses, a pending one still waits.
            if gate.refused(table).is_none() && gate.pending(table).is_none() {
                tracing::warn!(table = %table, error = %e, "source column type check skipped");
                return Ok(());
            }
            tracing::warn!(table = %table, error = %e, "source column type check failed; keeping the known change");
            None
        }
    };
    if let Some(changes) = &changes
        && gate.pending(table).is_none()
        && let Some(prep_guard) = gate.try_begin_prepare(table, Instant::now())
    {
        match probe.fresh_meta().await {
            Err(e) => {
                let backoff = gate.prepare_failed(table, Instant::now());
                prep_guard.finish();
                tracing::warn!(table = %table, error = %e, ?backoff, "reading fresh metadata for a source column type change failed; retrying");
                return Err(Error::Backend(format!(
                    "{table}: source column type change {changes:?} detected, but reading fresh \
                     metadata failed ({e}); retry the job (next read in {backoff:?})"
                )));
            }
            Ok(fresh) => {
                match probe
                    .schema_of(&fresh)
                    .and_then(|f| prepare_bind_family_swap(&registered, &f))
                {
                    Ok(schema) => {
                        tracing::warn!(table = %table, changes = ?changes, "source column type change prepared; applies at the next safe point");
                        gate.set_pending(table, schema, changes.clone());
                    }
                    Err(e) => {
                        tracing::warn!(table = %table, error = %e, "source column type change refused; the old schema stays");
                        gate.set_refused(table, e.to_string());
                    }
                }
                prep_guard.finish();
            }
        }
    }
    if let Some(reason) = gate.refused(table) {
        return Err(Error::InvalidInput(format!(
            "{table}: source column type change refused ({reason})"
        )));
    }
    let Some(pending) = gate.pending(table) else {
        if gate.is_preparing(table) {
            return Err(Error::Backend(format!(
                "{table}: source column type change {changes:?} is being prepared by another \
                 job; retry the job"
            )));
        }
        if gate.in_retry_backoff(table) {
            return Err(Error::Backend(format!(
                "{table}: source column type change {changes:?} detected, but reading fresh \
                 metadata failed earlier; retry the job after backoff"
            )));
        }
        return Err(Error::Backend(format!(
            "{table}: source column type change {changes:?} detected; preparation is rate \
             limited, retry the job later"
        )));
    };
    let deadline = Instant::now() + w.wait;
    loop {
        match gate.try_apply(table, false, |schema| probe.apply(schema)) {
            ApplyOutcome::Applied(applied) => {
                tracing::info!(table = %table, changes = ?applied, "source column type change applied at a job safe point");
                return Ok(());
            }
            // Taken meanwhile: applied by the table's stream, or dropped by a re-bootstrap.
            ApplyOutcome::NothingPending => {
                return match gate.refused(table) {
                    Some(reason) => Err(Error::InvalidInput(format!(
                        "{table}: source column type change refused ({reason})"
                    ))),
                    None => Ok(()),
                };
            }
            ApplyOutcome::NotSafe => {}
        }
        if Instant::now() >= deadline {
            break;
        }
        tokio::time::sleep(w.poll).await;
    }
    if let Some((age, changes)) = gate.take_overdue_alert(table, Instant::now(), w.alert_after) {
        probe
            .alert(
                &format!("source column type change of {table} waits for a safe point"),
                &format!(
                    "{table}: the prepared source column type change {changes:?} has waited \
                     {}s for a safe point (no job of the table in flight and its stream \
                     stopped); new jobs of the table are refused until it applies. Check for a \
                     long-running job of the table or a stuck stream.",
                    age.as_secs()
                ),
            )
            .await;
    }
    Err(Error::Backend(format!(
        "{table}: source column type change {pending:?} waits for the running job or stream \
         of the table to reach a safe point (waited {:?}); retry the job",
        w.wait
    )))
}

#[cfg(test)]
mod tests {
    use super::*;
    use dse_source_oracle::SourceSchemaOptions;
    use dse_source_oracle::metadata::{ColumnMeta, TableStats};

    fn meta(cols: &[(&str, OracleColumnType)]) -> TableMeta {
        TableMeta {
            owner: "MFG".into(),
            table_name: "LOT".into(),
            is_view: false,
            is_iot: false,
            partitioned: false,
            columns: cols
                .iter()
                .enumerate()
                .map(|(i, (n, t))| ColumnMeta {
                    name: (*n).into(),
                    oracle_type: t.clone(),
                    nullable: false,
                    column_id: i as u32 + 1,
                })
                .collect(),
            primary_key: vec!["K".into()],
            unique_keys: Vec::new(),
            indexes: Vec::new(),
            partitions: Vec::new(),
            stats: TableStats::default(),
        }
    }

    fn schema(m: &TableMeta) -> SourceSchema {
        SourceSchema::from_table_meta(m, chrono_tz::UTC, &SourceSchemaOptions::default()).unwrap()
    }

    fn num(p: u8) -> OracleColumnType {
        OracleColumnType::Number {
            precision: Some(p),
            scale: Some(0),
        }
    }

    /// rv-cursor3 M1: widening a column (length or precision) keeps its bind family and does
    /// not trigger anything; a charset or type family change and a dropped column do.
    #[test]
    fn widening_is_not_a_bind_family_change() {
        let before = meta(&[
            ("K", OracleColumnType::Varchar2 { byte_len: 20 }),
            ("N", OracleColumnType::NVarchar2 { char_len: 10 }),
            ("V", num(10)),
            ("R", OracleColumnType::Raw { byte_len: 8 }),
        ]);
        let s = schema(&before);
        let widened = meta(&[
            ("K", OracleColumnType::Varchar2 { byte_len: 50 }),
            ("N", OracleColumnType::NChar { char_len: 30 }),
            ("V", num(12)),
            ("R", OracleColumnType::Raw { byte_len: 16 }),
        ]);
        assert!(bind_family_changes(&s, &widened).is_empty());
        let changed = meta(&[
            ("K", OracleColumnType::NVarchar2 { char_len: 20 }),
            ("N", OracleColumnType::NVarchar2 { char_len: 10 }),
            ("V", num(10)),
            ("R", OracleColumnType::Varchar2 { byte_len: 16 }),
        ]);
        let ch = bind_family_changes(&s, &changed);
        assert_eq!(ch.len(), 2, "{ch:?}");
        assert!(
            ch[0].starts_with("K: Varchar2") && ch[1].starts_with("R: Raw"),
            "{ch:?}"
        );
        let dropped = meta(&[
            ("K", OracleColumnType::Varchar2 { byte_len: 20 }),
            ("N", OracleColumnType::NVarchar2 { char_len: 10 }),
            ("V", num(10)),
        ]);
        assert_eq!(bind_family_changes(&s, &dropped).len(), 1);
    }

    /// rv-cursor3 M1: a compatible change (same Doris and Arrow type) swaps only the Oracle
    /// type; a change that would need a Doris change is refused and leaves the old schema.
    #[test]
    fn prepare_swaps_only_doris_compatible_changes() {
        let before = meta(&[
            ("K", OracleColumnType::Varchar2 { byte_len: 20 }),
            ("V", num(10)),
        ]);
        let registered = schema(&before);
        let nk = schema(&meta(&[
            ("K", OracleColumnType::NVarchar2 { char_len: 20 }),
            ("V", num(10)),
        ]));
        // VARCHAR2(20) and NVARCHAR2(20) are both varchar(60) in Doris: only the Oracle type
        // (the bind) changes.
        let swapped = prepare_bind_family_swap(&registered, &nk).unwrap();
        let k = swapped.column("K").unwrap();
        assert_eq!(k.oracle_type, OracleColumnType::NVarchar2 { char_len: 20 });
        assert_eq!(k.doris_type, registered.column("K").unwrap().doris_type);
        assert_eq!(
            swapped.column("V").unwrap(),
            registered.column("V").unwrap()
        );
        // NVARCHAR2(40) would need varchar(120): a Doris change, refused.
        let wider = schema(&meta(&[
            ("K", OracleColumnType::NVarchar2 { char_len: 40 }),
            ("V", num(10)),
        ]));
        assert!(prepare_bind_family_swap(&registered, &wider).is_err());
        // VARCHAR2 -> NUMBER changes the Doris type: refused, nothing swapped.
        let to_number = schema(&meta(&[("K", num(10)), ("V", num(10))]));
        let err = prepare_bind_family_swap(&registered, &to_number)
            .unwrap_err()
            .to_string();
        assert!(
            err.contains("column K") && err.contains("re-bootstrap"),
            "{err}"
        );
        let gone = schema(&meta(&[("V", num(10))]));
        assert!(prepare_bind_family_swap(&registered, &gone).is_err());

        // A refused change never reaches the apply step: the registered schema stays.
        let gate = SchemaSwapGate::default();
        gate.set_refused("lot", err);
        let mut applied = false;
        assert_eq!(
            gate.try_apply("lot", false, |_| applied = true),
            ApplyOutcome::NothingPending
        );
        assert!(!applied && gate.refused("lot").is_some());
    }

    /// The change applies only at a safe point: not while a job is in flight, not under a
    /// running stream unless that stream applies it with its job stopped; and preparation is
    /// rate limited.
    #[test]
    fn apply_waits_for_a_safe_point_and_preparation_is_rate_limited() {
        let s = schema(&meta(&[("K", OracleColumnType::Varchar2 { byte_len: 20 })]));
        let gate = SchemaSwapGate::new(Duration::from_secs(600));
        let t0 = Instant::now();
        assert!(gate.may_prepare("lot", t0));
        assert!(!gate.may_prepare("lot", t0 + Duration::from_secs(599)));
        assert!(gate.may_prepare("lot", t0 + Duration::from_secs(600)));

        gate.set_pending("lot", s.clone(), vec!["K".into()]);
        let job = gate.job("lot");
        assert_eq!(
            gate.try_apply("lot", false, |_| panic!("job in flight")),
            ApplyOutcome::NotSafe
        );
        assert_eq!(gate.pending_for_stream("lot"), None, "a job is in flight");
        drop(job);
        let stream = gate.stream("lot");
        assert_eq!(
            gate.try_apply("lot", false, |_| panic!("stream running")),
            ApplyOutcome::NotSafe
        );
        assert_eq!(gate.pending_for_stream("lot"), Some(vec!["K".into()]));
        let mut got = None;
        assert_eq!(
            gate.try_apply("lot", true, |schema| got = Some(schema)),
            ApplyOutcome::Applied(vec!["K".into()])
        );
        assert!(got.is_some());
        assert_eq!(gate.pending("lot"), None);
        drop(stream);
        assert_eq!(
            gate.try_apply("lot", false, |_| ()),
            ApplyOutcome::NothingPending
        );
    }

    /// A probe with scripted metadata results.
    struct Probe {
        registered: SourceSchema,
        cached: Mutex<Result<TableMeta>>,
        fresh: Mutex<Result<TableMeta>>,
        applied: Mutex<u32>,
        alerts: Mutex<u32>,
    }

    impl Probe {
        fn new(registered: &TableMeta, now: &TableMeta) -> Self {
            Self {
                registered: schema(registered),
                cached: Mutex::new(Ok(now.clone())),
                fresh: Mutex::new(Ok(now.clone())),
                applied: Mutex::new(0),
                alerts: Mutex::new(0),
            }
        }
        fn cached(&self, r: Result<TableMeta>) {
            *self.cached.lock().unwrap() = r;
        }
        fn fresh(&self, r: Result<TableMeta>) {
            *self.fresh.lock().unwrap() = r;
        }
        fn applied(&self) -> u32 {
            *self.applied.lock().unwrap()
        }
        fn alerts(&self) -> u32 {
            *self.alerts.lock().unwrap()
        }
    }

    fn copy(r: &Result<TableMeta>) -> Result<TableMeta> {
        match r {
            Ok(m) => Ok(m.clone()),
            Err(e) => Err(Error::Backend(e.to_string())),
        }
    }

    #[async_trait::async_trait]
    impl SourceChangeProbe for Probe {
        fn registered(&self) -> Option<SourceSchema> {
            Some(self.registered.clone())
        }
        async fn cached_meta(&self) -> Result<TableMeta> {
            copy(&self.cached.lock().unwrap())
        }
        async fn fresh_meta(&self) -> Result<TableMeta> {
            copy(&self.fresh.lock().unwrap())
        }
        fn schema_of(&self, meta: &TableMeta) -> Result<SourceSchema> {
            Ok(schema(meta))
        }
        fn apply(&self, _: SourceSchema) {
            *self.applied.lock().unwrap() += 1;
        }
        async fn alert(&self, _: &str, _: &str) {
            *self.alerts.lock().unwrap() += 1;
        }
    }

    fn quick() -> SafePointWait {
        SafePointWait {
            wait: Duration::from_millis(20),
            poll: Duration::from_millis(2),
            alert_after: Duration::from_secs(300),
        }
    }

    fn oracle_down() -> Result<TableMeta> {
        Err(Error::Backend(
            "ORA-03113: end-of-file on communication channel".into(),
        ))
    }

    fn lot(k: OracleColumnType) -> TableMeta {
        meta(&[("K", k), ("V", num(10))])
    }

    /// rv-cursor4 L1: a transient cached-metadata error never bypasses a known pending or
    /// refused change, and a transient fresh-metadata error records no refusal: it retries
    /// with a doubling backoff (capped at the preparation interval), and the next good read
    /// prepares and applies the change.
    #[tokio::test]
    async fn transient_metadata_errors_neither_bypass_nor_refuse() {
        let before = lot(OracleColumnType::Varchar2 { byte_len: 20 });
        let national = lot(OracleColumnType::NVarchar2 { char_len: 20 });
        let gate = SchemaSwapGate::new(Duration::from_secs(600));

        // Nothing known and the dictionary is down: the job runs on the registered schema.
        let p = Probe::new(&before, &national);
        p.cached(oracle_down());
        check_source_change(&gate, "lot", &p, &quick())
            .await
            .unwrap();

        // A refused change still refuses while the cached read fails.
        gate.set_refused("lot", "needs a re-bootstrap".into());
        let e = check_source_change(&gate, "lot", &p, &quick())
            .await
            .unwrap_err();
        assert!(e.to_string().contains("refused"), "{e}");

        // A pending change still waits (here: a job is in flight) while the cached read fails.
        gate.set_pending("lot", schema(&national), vec!["K".into()]);
        let job = gate.job("lot");
        let e = check_source_change(&gate, "lot", &p, &quick())
            .await
            .unwrap_err();
        assert!(e.to_string().contains("safe point"), "{e}");
        assert_eq!(p.applied(), 0);
        drop(job);
        gate.clear("lot");

        // The fresh read fails: a Backend error, no refusal, and retries back off.
        let p = Probe::new(&before, &national);
        p.fresh(oracle_down());
        let e = check_source_change(&gate, "lot", &p, &quick())
            .await
            .unwrap_err();
        assert!(matches!(e, Error::Backend(_)), "{e}");
        assert!(e.to_string().contains("retry"), "{e}");
        assert_eq!(gate.refused("lot"), None);
        assert_eq!(gate.pending("lot"), None);
        // A second job during retry backoff also gets a transient Backend error, not a refusal.
        let e2 = check_source_change(&gate, "lot", &p, &quick())
            .await
            .unwrap_err();
        assert!(matches!(e2, Error::Backend(_)), "{e2}");
        assert!(e2.to_string().contains("backoff"), "{e2}");
        assert_eq!(gate.refused("lot"), None);
        let t = Instant::now();
        assert!(!gate.may_prepare("lot", t + Duration::from_secs(4)));
        assert_eq!(
            gate.prepare_failed("lot", t),
            Duration::from_secs(10),
            "second failure"
        );
        assert!(!gate.may_prepare("lot", t + Duration::from_secs(9)));
        for _ in 0..10 {
            gate.prepare_failed("lot", t);
        }
        assert_eq!(
            gate.prepare_failed("lot", t),
            Duration::from_secs(600),
            "capped at the preparation interval"
        );
        // Not a 10-minute lockout after one failure: a fresh gate retries after 5 s.
        let gate = SchemaSwapGate::new(Duration::from_secs(600));
        let t = Instant::now();
        assert!(gate.may_prepare("lot", t));
        assert_eq!(gate.prepare_failed("lot", t), SCHEMA_PREPARE_RETRY_BASE);
        assert!(gate.may_prepare("lot", t + SCHEMA_PREPARE_RETRY_BASE));
        let gate = SchemaSwapGate::new(Duration::ZERO);
        let e = check_source_change(&gate, "lot", &p, &quick())
            .await
            .unwrap_err();
        assert!(matches!(e, Error::Backend(_)), "{e}");
        p.fresh(Ok(national.clone()));
        check_source_change(&gate, "lot", &p, &quick())
            .await
            .unwrap();
        assert_eq!(p.applied(), 1, "the next good read prepares and applies");

        // A real refusal (needs a Doris change) is recorded as refused.
        let wider = lot(OracleColumnType::NVarchar2 { char_len: 40 });
        let p = Probe::new(&before, &wider);
        let gate = SchemaSwapGate::new(Duration::from_secs(600));
        let e = check_source_change(&gate, "lot", &p, &quick())
            .await
            .unwrap_err();
        assert!(matches!(e, Error::InvalidInput(_)), "{e}");
        assert!(gate.refused("lot").is_some());
        assert_eq!(p.applied(), 0);
    }

    /// rv-cursor4 M1: a job start waits (bounded) for a safe point and applies once the job
    /// in flight ends; when the wait runs out it is refused, and a change pending past the
    /// alert age raises exactly one alert.
    #[tokio::test]
    async fn a_job_waits_bounded_for_a_safe_point_and_alerts_once_when_overdue() {
        let before = lot(OracleColumnType::Varchar2 { byte_len: 20 });
        let national = lot(OracleColumnType::NVarchar2 { char_len: 20 });
        let gate = SchemaSwapGate::new(Duration::from_secs(600));
        let p = Probe::new(&before, &national);
        let job = gate.job("lot");
        let ends = tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(10)).await;
            drop(job);
        });
        let w = SafePointWait {
            wait: Duration::from_secs(5),
            ..quick()
        };
        check_source_change(&gate, "lot", &p, &w).await.unwrap();
        ends.await.unwrap();
        assert_eq!(p.applied(), 1);
        assert_eq!(p.alerts(), 0);

        // A stream that never reaches a safe point: refused after the wait, alerted once.
        let gate = SchemaSwapGate::new(Duration::from_secs(600));
        let p = Probe::new(&before, &national);
        let _stream = gate.stream("lot");
        let w = SafePointWait {
            alert_after: Duration::ZERO,
            ..quick()
        };
        let started = Instant::now();
        let e = check_source_change(&gate, "lot", &p, &w).await.unwrap_err();
        assert!(started.elapsed() >= w.wait, "waited");
        assert!(e.to_string().contains("safe point"), "{e}");
        assert_eq!(p.alerts(), 1);
        let _ = check_source_change(&gate, "lot", &p, &w).await.unwrap_err();
        assert_eq!(p.alerts(), 1, "one alert per pending change");
        assert_eq!(p.applied(), 0);
        let gate2 = SchemaSwapGate::new(Duration::from_secs(600));
        gate2.set_pending("lot", schema(&national), vec!["K".into()]);
        let t = Instant::now();
        assert_eq!(
            gate2.take_overdue_alert("lot", t, SCHEMA_SAFE_POINT_ALERT_AFTER),
            None,
            "not yet overdue"
        );
        assert!(
            gate2
                .take_overdue_alert(
                    "lot",
                    t + SCHEMA_SAFE_POINT_ALERT_AFTER,
                    SCHEMA_SAFE_POINT_ALERT_AFTER,
                )
                .is_some()
        );
        assert_eq!(
            gate2.take_overdue_alert(
                "lot",
                t + SCHEMA_SAFE_POINT_ALERT_AFTER,
                SCHEMA_SAFE_POINT_ALERT_AFTER,
            ),
            None,
            "already alerted"
        );
    }

    /// Audit #4 M6: a concurrent job arriving while another job is fetching fresh metadata
    /// receives a retryable `Error::Backend` (not terminal `Error::InvalidInput`), and once
    /// preparation finishes the swap applies cleanly.
    #[tokio::test]
    async fn concurrent_job_during_schema_preparation_gets_retryable_error() {
        struct GatedProbe {
            registered: SourceSchema,
            now: TableMeta,
            entered: Arc<tokio::sync::Notify>,
            release: Arc<tokio::sync::Notify>,
            applied: Mutex<u32>,
        }

        #[async_trait::async_trait]
        impl SourceChangeProbe for GatedProbe {
            fn registered(&self) -> Option<SourceSchema> {
                Some(self.registered.clone())
            }
            async fn cached_meta(&self) -> Result<TableMeta> {
                Ok(self.now.clone())
            }
            async fn fresh_meta(&self) -> Result<TableMeta> {
                self.entered.notify_one();
                self.release.notified().await;
                Ok(self.now.clone())
            }
            fn schema_of(&self, meta: &TableMeta) -> Result<SourceSchema> {
                Ok(schema(meta))
            }
            fn apply(&self, _: SourceSchema) {
                *self.applied.lock().unwrap() += 1;
            }
            async fn alert(&self, _: &str, _: &str) {}
        }

        let before = lot(OracleColumnType::Varchar2 { byte_len: 20 });
        let national = lot(OracleColumnType::NVarchar2 { char_len: 20 });
        let gate = SchemaSwapGate::new(Duration::from_secs(600));
        let entered = Arc::new(tokio::sync::Notify::new());
        let release = Arc::new(tokio::sync::Notify::new());
        let probe = Arc::new(GatedProbe {
            registered: schema(&before),
            now: national,
            entered: Arc::clone(&entered),
            release: Arc::clone(&release),
            applied: Mutex::new(0),
        });

        let gate1 = gate.clone();
        let probe1 = Arc::clone(&probe);
        let first = tokio::spawn(async move {
            check_source_change(&gate1, "lot", probe1.as_ref(), &quick()).await
        });

        // Wait until job 1 is actively inside `fresh_meta()`.
        entered.notified().await;
        assert!(gate.is_preparing("lot"));

        // Job 2 arrives concurrently: must get a retryable Backend error, NEVER InvalidInput.
        let err = check_source_change(&gate, "lot", probe.as_ref(), &quick())
            .await
            .unwrap_err();
        assert!(
            matches!(err, Error::Backend(_)),
            "expected retryable Backend error during concurrent preparation, got: {err:?}"
        );
        assert!(err.to_string().contains("being prepared"), "{err}");

        // Release job 1; preparation completes and applies at the safe point.
        release.notify_one();
        first.await.unwrap().unwrap();
        assert!(!gate.is_preparing("lot"));
        assert_eq!(*probe.applied.lock().unwrap(), 1);
    }
}
