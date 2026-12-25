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
use dse_core::{Error, Result};
use dse_source_oracle::types::OracleColumnType;
use dse_source_oracle::{SourceSchema, TableMeta};
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

/// At most one fresh-metadata preparation per table per this interval.
pub const SCHEMA_PREPARE_MIN_INTERVAL: Duration = Duration::from_secs(600);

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
    pending: Option<(SourceSchema, Vec<String>)>,
    refused: Option<String>,
    last_prepare: Option<Instant>,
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

    /// True (and the attempt recorded) when `table` was not prepared within the interval.
    pub fn may_prepare(&self, table: &str, now: Instant) -> bool {
        self.with(table, |s| {
            if s.last_prepare
                .is_some_and(|t| now.saturating_duration_since(t) < self.min_interval)
            {
                return false;
            }
            s.last_prepare = Some(now);
            true
        })
    }

    pub fn set_pending(&self, table: &str, schema: SourceSchema, changes: Vec<String>) {
        self.with(table, |s| {
            s.pending = Some((schema, changes));
            s.refused = None;
        });
    }

    /// A refused change: the old schema stays and [`Self::refused`] reports why.
    pub fn set_refused(&self, table: &str, reason: String) {
        self.with(table, |s| {
            s.pending = None;
            s.refused = Some(reason);
        });
    }

    /// The source matches the registered schema again: drop any pending or refused change.
    pub fn clear(&self, table: &str) {
        self.with(table, |s| {
            s.pending = None;
            s.refused = None;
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
            apply(schema);
            ApplyOutcome::Applied(changes)
        })
    }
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
}
