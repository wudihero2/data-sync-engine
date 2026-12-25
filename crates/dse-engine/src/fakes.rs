//! High-fidelity in-memory fakes for deterministic testing and simulation:
//! - [`FakeOracle`]: transactional source + CDC table with out-of-order commits, long transactions,
//!   rollbacks, UK-changing updates (`B` + `U` sharing `SERIAL_ID`, `B` carrying the old key),
//!   RAC sequence jumps, standby mirroring (`MFGA -> MFGB`), and full [`EngineSource`] +
//!   [`dse_core::traits::Source`] support. Rows are generic ([`Row`] in [`TableSchema`] order,
//!   composite [`RowKey`]); reads return Arrow batches in the same layout as `dse-source-oracle`.
//! - [`FakeDoris`]: at-least-once `log` table, MOW `raw` + `shadow` tables keyed by the composite
//!   unique key with the `seq` metadata column as the sequence column, exact Stage 0 Spike 3 swap
//!   quirk (silent loss of in-flight Stream Load / misrouted in-flight `INSERT ... SELECT` if
//!   swapped without `WriteGate`), and configurable OOM (`MEM_LIMIT_EXCEEDED`) injection. It is
//!   the behaviour spec for the real sink: it rejects batches whose layout differs from
//!   [`TableSchema::log_arrow_schema`] / [`TableSchema::raw_arrow_schema`] and reads every
//!   metadata column through the table's `MetaColumnNames`.
//!
//! Tests use the `(uk, value)` helpers (`insert`, `update`, `delete`, `tx_*`), which build rows
//! with the multi-column lot model in [`crate::testkit`]; the generic `*_row` methods take rows
//! of any schema registered with [`FakeOracle::create_table`].

use crate::payload::{TableSchema, meta_datum};
use crate::row::{Datum, Row, RowKey, datum_at, datums_to_array, sortable_key};
use crate::testkit::{LotView, lot_key, lot_row, lot_schema, lot_view};
use crate::traits::BackupRetention;
use crate::traits::{
    ApplyReceipt, ApplyRequest, CdcOp, EngineSource, LogBatch, LogRangeStats, LogSink,
    LogWriteReceipt, OOM_ERROR_TAG, RawApplier, RawTarget, RawWriteBatch, RawWriter, RestoreSwap,
    ShadowMarker, SwapReceipt, SwapTarget, check_rowid_range_limit, rowid_range_truncated,
};
use arrow::array::{ArrayRef, Int64Array, StringArray, TimestampMicrosecondArray};
use async_trait::async_trait;
use dse_coord_local::Clock;
use dse_core::chunking::{Chunk, from_samples};
use dse_core::meta_columns::MetaColumn;
use dse_core::traits::{Source, SourceCapabilities};
use dse_core::{Error, RecordBatch, Result, Split, SplitPayload};
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use tokio::sync::Notify;

// ===========================================================================
// FakeOracle
// ===========================================================================

/// Lot-model view of a committed source row (see [`crate::testkit`]).
pub type OracleRow = LotView;

#[derive(Debug, Clone)]
enum TxMutation {
    Upsert(RowKey, Row),
    Delete(RowKey),
}

/// One CDC table row: serial, op, created-at (µs, UTC) and the row image.
#[derive(Debug, Clone)]
struct CdcEntry {
    serial: u64,
    op: CdcOp,
    created_us: i64,
    row: Row,
    /// Queue-table `ROWID` (time mode) and the statement's SCN.
    rowid: String,
    scn: u64,
}

#[derive(Debug, Clone)]
struct PendingTx {
    table: String,
    mutations: Vec<TxMutation>,
    cdc_rows: Vec<CdcEntry>,
    /// Row keys locked by this transaction (mimics Oracle row-level locking).
    locked_keys: BTreeSet<RowKey>,
    /// SCN of the transaction's first statement, reused by its later statements when
    /// [`FakeOracle::set_scn_per_transaction`] is on.
    scn: Option<u64>,
}

#[derive(Debug)]
struct OracleTableState {
    schema: Arc<TableSchema>,
    key_idx: Vec<usize>,
    source_rows: BTreeMap<RowKey, Row>,
    cdc_rows: Vec<CdcEntry>,
    next_serial: u64,
    next_version: u64,
    locked_keys: BTreeSet<RowKey>,
    next_rowid: u64,
    /// Model a trigger that writes `B` only when the key changes (the "U-only" template).
    no_before_rows: bool,
    /// Time mode: statements in the same clock millisecond get increasing microseconds.
    last_stamp_ms: i64,
    stamp_seq: i64,
    /// [`FakeOracle::set_created_at_millis`]: `CDC_CREATED_AT` without the per-statement
    /// microseconds (a `TIMESTAMP(3)`-like column; statements of one millisecond tie).
    created_at_millis: bool,
    /// [`FakeOracle::set_reverse_time_reads`]: time-range and ROWID reads return rows in
    /// reverse statement order (the Oracle reads have no `ORDER BY`).
    reverse_time_reads: bool,
}

impl OracleTableState {
    fn new(schema: Arc<TableSchema>, start_serial: u64) -> Self {
        Self {
            key_idx: schema.key_indices(),
            schema,
            source_rows: BTreeMap::new(),
            cdc_rows: Vec::new(),
            next_serial: start_serial,
            next_version: 1,
            locked_keys: BTreeSet::new(),
            next_rowid: 0,
            no_before_rows: false,
            created_at_millis: false,
            reverse_time_reads: false,
            last_stamp_ms: i64::MIN,
            stamp_seq: 0,
        }
    }

    fn next_rowid(&mut self) -> String {
        self.next_rowid += 1;
        format!("AAAQ{:012}", self.next_rowid)
    }

    fn key_of(&self, row: &[Datum]) -> RowKey {
        self.key_idx.iter().map(|i| row[*i].clone()).collect()
    }

    /// Watermark position of `row` (see [`crate::WatermarkKind`]).
    fn watermark_pos(&self, row: &[Datum]) -> Option<i64> {
        let w = self.schema.watermark_column.as_deref()?;
        let i = self.schema.column_index(w)?;
        let dt = &self.schema.columns[i].data_type;
        crate::row::datum_watermark_pos(&row[i], dt, crate::WatermarkKind::of(dt).ok()?)
    }
}

/// Injected read fault for one split id ([`FakeOracle::fail_split_reads`]).
#[derive(Debug, Clone, Copy)]
pub struct SplitReadFault {
    /// Reads that fail before the split reads normally again (`u32::MAX`: practically always).
    pub times: u32,
    /// Fail with `InvalidInput` (non-retryable) instead of a backend error.
    pub invalid_input: bool,
}

#[derive(Debug)]
struct FakeOracleInner {
    tables: HashMap<String, OracleTableState>,
    pending_txs: HashMap<u64, PendingTx>,
    next_tx_id: u64,
    default_start_serial: u64,
    /// Injected fault: reads of exactly `SplitPayload::Serial { lower, upper }` fail.
    failing_serial_range: Option<(u64, u64)>,
    /// Injected faults by split id ([`FakeOracle::fail_split_reads`]).
    split_faults: HashMap<u64, SplitReadFault>,
    /// Database clock minus engine clock, in microseconds (NTP steps; see
    /// [`FakeOracle::step_db_clock`]). Applied to `CDC_CREATED_AT` and the time probe.
    clock_offset_us: i64,
    next_scn: u64,
    /// [`FakeOracle::set_scn_per_transaction`].
    scn_per_tx: bool,
}

impl FakeOracleInner {
    fn table(&mut self, table: &str) -> &mut OracleTableState {
        let start = self.default_start_serial;
        self.tables
            .entry(table.to_string())
            .or_insert_with(|| OracleTableState::new(lot_schema(table), start))
    }

    /// Current row for `key` as seen inside `tx_id` (committed state + the tx's own writes).
    fn visible(&self, tx_id: u64, table: &str, key: &RowKey) -> Option<Row> {
        let tx = self.pending_txs.get(&tx_id)?;
        let mut cur = self
            .tables
            .get(table)
            .and_then(|t| t.source_rows.get(key))
            .cloned();
        for m in &tx.mutations {
            match m {
                TxMutation::Upsert(k, r) if k == key => cur = Some(r.clone()),
                TxMutation::Delete(k) if k == key => cur = None,
                _ => {}
            }
        }
        cur
    }

    /// `(CDC_CREATED_AT µs, SCN)` of a statement on `table` at clock `ts_ms`. Serial tables keep
    /// the millisecond value; time-mode tables add a per-millisecond counter so successive
    /// statements get increasing microseconds, as a real `SYSTIMESTAMP` does.
    fn stamp(&mut self, table: &str, ts_ms: i64, tx_id: u64) -> (i64, u64) {
        let offset = self.clock_offset_us;
        let frozen = self
            .scn_per_tx
            .then(|| self.pending_txs.get(&tx_id).and_then(|t| t.scn))
            .flatten();
        let scn = match frozen {
            Some(scn) => scn,
            None => {
                self.next_scn += 1;
                let scn = self.next_scn;
                if let Some(t) = self.pending_txs.get_mut(&tx_id) {
                    t.scn = Some(scn);
                }
                scn
            }
        };
        let tbl = self.table(table);
        let mut us = ts_ms.saturating_mul(1000).saturating_add(offset);
        if tbl.schema.is_time_mode() && !tbl.created_at_millis {
            if tbl.last_stamp_ms == ts_ms {
                tbl.stamp_seq = (tbl.stamp_seq + 1).min(999);
            } else {
                tbl.last_stamp_ms = ts_ms;
                tbl.stamp_seq = 0;
            }
            us = us.saturating_add(tbl.stamp_seq);
        }
        (us, scn)
    }

    /// Lock `key` for `tx_id`; `Busy` if another open transaction holds it.
    fn lock(&mut self, tx_id: u64, table: &str, key: &RowKey) -> Result<bool> {
        let tx_locked = self
            .pending_txs
            .get(&tx_id)
            .is_some_and(|t| t.locked_keys.contains(key));
        let tbl = self.tables.get_mut(table).ok_or(Error::NotFound)?;
        if !tx_locked && tbl.locked_keys.contains(key) {
            return Err(Error::Busy);
        }
        Ok(tx_locked)
    }
}

/// In-memory transactional Oracle fake implementing [`EngineSource`] and [`Source`].
pub struct FakeOracle {
    name: String,
    clock: Arc<dyn Clock>,
    inner: Arc<Mutex<FakeOracleInner>>,
    mirrors: Mutex<Vec<Arc<FakeOracle>>>,
    /// `max_watermark` calls (each is a `MAX(wm)` query on a real source).
    max_watermark_calls: std::sync::atomic::AtomicU64,
}

impl FakeOracle {
    pub fn new(name: impl Into<String>, clock: Arc<dyn Clock>) -> Arc<Self> {
        Self::with_start_serial(name, clock, 1)
    }

    pub fn with_start_serial(
        name: impl Into<String>,
        clock: Arc<dyn Clock>,
        start_serial: u64,
    ) -> Arc<Self> {
        Arc::new(Self {
            name: name.into(),
            clock,
            inner: Arc::new(Mutex::new(FakeOracleInner {
                tables: HashMap::new(),
                pending_txs: HashMap::new(),
                next_tx_id: 1,
                default_start_serial: start_serial.max(1),
                failing_serial_range: None,
                split_faults: HashMap::new(),
                clock_offset_us: 0,
                next_scn: 1_000,
                scn_per_tx: false,
            })),
            mirrors: Mutex::new(Vec::new()),
            max_watermark_calls: std::sync::atomic::AtomicU64::new(0),
        })
    }

    /// How many `MAX(watermark)` reads were made (load-budget tests).
    pub fn max_watermark_calls(&self) -> u64 {
        self.max_watermark_calls
            .load(std::sync::atomic::Ordering::Relaxed)
    }

    /// Make reads of exactly `SplitPayload::Serial { lower: Some(lo), upper: Some(hi) }` fail
    /// with a backend error (`None` clears the fault).
    pub fn fail_serial_range_reads(&self, range: Option<(u64, u64)>) {
        self.inner.lock().unwrap().failing_serial_range = range;
    }

    /// Make the next `fault.times` reads of split `split_id` fail (`None` clears the fault).
    /// `invalid_input` makes the failure non-retryable for [`crate::ReaderRuntime`].
    pub fn fail_split_reads(&self, split_id: u64, fault: Option<SplitReadFault>) {
        let mut g = self.inner.lock().unwrap();
        match fault {
            Some(f) => g.split_faults.insert(split_id, f),
            None => g.split_faults.remove(&split_id),
        };
    }

    /// Register `schema.table` with an explicit schema (tables used without registration get
    /// the lot model's schema).
    pub fn create_table(&self, schema: Arc<TableSchema>) {
        let mut g = self.inner.lock().unwrap();
        let start = g.default_start_serial;
        g.tables
            .insert(schema.table.clone(), OracleTableState::new(schema, start));
    }

    /// Replace the schema of an existing table and keep its rows (e.g. the queue table moved
    /// to the time-capture trigger).
    pub fn set_schema(&self, schema: Arc<TableSchema>) {
        let mut g = self.inner.lock().unwrap();
        let t = g.table(&schema.table.clone());
        t.key_idx = schema.key_indices();
        t.schema = schema;
    }

    /// Create a standby replica (e.g. `MFGB`) containing an identical copy of current source
    /// rows and an independent CDC sequence starting at `standby_start_serial`, and attach
    /// it as a live mirror for subsequent commits.
    pub fn spawn_standby(
        &self,
        standby_name: impl Into<String>,
        standby_start_serial: u64,
    ) -> Arc<FakeOracle> {
        let standby = FakeOracle::with_start_serial(
            standby_name,
            Arc::clone(&self.clock),
            standby_start_serial,
        );
        {
            let src_g = self.inner.lock().unwrap();
            let mut dst_g = standby.inner.lock().unwrap();
            for (tname, st) in &src_g.tables {
                let mut t =
                    OracleTableState::new(Arc::clone(&st.schema), standby_start_serial.max(1));
                t.source_rows = st.source_rows.clone();
                t.next_version = st.next_version;
                dst_g.tables.insert(tname.clone(), t);
            }
        }
        self.mirrors.lock().unwrap().push(Arc::clone(&standby));
        standby
    }

    /// Detach all standby mirrors (used when failing over from MFGA to MFGB).
    pub fn detach_mirrors(&self) {
        self.mirrors.lock().unwrap().clear();
    }

    fn now_ms(&self) -> i64 {
        i64::try_from(self.clock.now().as_millis()).unwrap_or(i64::MAX)
    }

    /// Begin a new uncommitted transaction on `table`.
    pub fn begin_tx(&self, table: &str) -> u64 {
        let mut g = self.inner.lock().unwrap();
        g.table(table);
        let tx_id = g.next_tx_id;
        g.next_tx_id += 1;
        g.pending_txs.insert(
            tx_id,
            PendingTx {
                table: table.to_string(),
                mutations: Vec::new(),
                cdc_rows: Vec::new(),
                locked_keys: BTreeSet::new(),
                scn: None,
            },
        );
        tx_id
    }

    fn tx_table(g: &FakeOracleInner, tx_id: u64) -> Result<String> {
        Ok(g.pending_txs
            .get(&tx_id)
            .ok_or(Error::NotFound)?
            .table
            .clone())
    }

    /// INSERT inside `tx_id`; `make(version, ts_ms)` builds the row. The `SERIAL_ID` is taken
    /// immediately (before commit). `Busy` if another open transaction locks the key.
    fn insert_with(&self, tx_id: u64, make: impl FnOnce(u64, i64) -> Row) -> Result<u64> {
        let ts = self.now_ms();
        let mut g = self.inner.lock().unwrap();
        let table = Self::tx_table(&g, tx_id)?;
        let tbl = g.table(&table);
        let row = make(tbl.next_version, ts);
        if row.len() != tbl.schema.columns.len() {
            return Err(Error::InvalidInput(
                "row does not match the table schema".into(),
            ));
        }
        let key = tbl.key_of(&row);
        let tx_locked = g.lock(tx_id, &table, &key)?;
        let tbl = g.table(&table);
        if !tx_locked && tbl.source_rows.contains_key(&key) {
            return Err(Error::Conflict);
        }
        tbl.locked_keys.insert(key.clone());
        let serial = tbl.next_serial;
        tbl.next_serial += 1;
        tbl.next_version += 1;
        let rowid = tbl.next_rowid();
        let (created_us, scn) = g.stamp(&table, ts, tx_id);
        let tx = g.pending_txs.get_mut(&tx_id).unwrap();
        tx.locked_keys.insert(key.clone());
        tx.mutations.push(TxMutation::Upsert(key, row.clone()));
        tx.cdc_rows.push(CdcEntry {
            serial,
            op: CdcOp::Insert,
            created_us,
            row,
            rowid,
            scn,
        });
        Ok(serial)
    }

    /// UPDATE (optionally changing the key) inside `tx_id`: ONE `SERIAL_ID` shared by the
    /// `B` (`:old`, old key) and `U` (`:new`) CDC rows.
    fn update_with(
        &self,
        tx_id: u64,
        old_key: &RowKey,
        make: impl FnOnce(u64, i64) -> Row,
    ) -> Result<u64> {
        let ts = self.now_ms();
        let mut g = self.inner.lock().unwrap();
        let table = Self::tx_table(&g, tx_id)?;
        let current = g.visible(tx_id, &table, old_key).ok_or(Error::NotFound)?;
        let tbl = g.table(&table);
        let new_row = make(tbl.next_version, ts);
        let new_key = tbl.key_of(&new_row);
        g.lock(tx_id, &table, old_key)?;
        if &new_key != old_key {
            g.lock(tx_id, &table, &new_key)?;
            // As seen inside the transaction: a key it deleted earlier (A -> B, then B -> A)
            // is free again.
            if g.visible(tx_id, &table, &new_key).is_some() {
                return Err(Error::Conflict);
            }
        }
        let tbl = g.table(&table);
        tbl.locked_keys.insert(old_key.clone());
        tbl.locked_keys.insert(new_key.clone());
        let serial = tbl.next_serial;
        tbl.next_serial += 1;
        tbl.next_version += 1;
        let (b_rowid, u_rowid) = (tbl.next_rowid(), tbl.next_rowid());
        let (created_us, scn) = g.stamp(&table, ts, tx_id);

        let tx = g.pending_txs.get_mut(&tx_id).unwrap();
        tx.locked_keys.insert(old_key.clone());
        tx.locked_keys.insert(new_key.clone());
        if &new_key != old_key {
            tx.mutations.push(TxMutation::Delete(old_key.clone()));
        }
        tx.mutations
            .push(TxMutation::Upsert(new_key, new_row.clone()));
        // Tables without B rows (time-mode tables whose updates never change the key) are
        // modelled by [`FakeOracle::set_emit_before_rows`].
        let emit_b = !g
            .tables
            .get(&table)
            .is_some_and(|t| t.no_before_rows && t.key_of(&current) == t.key_of(&new_row));
        let tx = g.pending_txs.get_mut(&tx_id).unwrap();
        if emit_b {
            tx.cdc_rows.push(CdcEntry {
                serial,
                op: CdcOp::BeforeUpdate,
                created_us,
                row: current,
                rowid: b_rowid,
                scn,
            });
        }
        tx.cdc_rows.push(CdcEntry {
            serial,
            op: CdcOp::Update,
            created_us,
            row: new_row,
            rowid: u_rowid,
            scn,
        });
        Ok(serial)
    }

    /// DELETE inside `tx_id`; the `D` CDC row carries the `:old` image.
    pub fn tx_delete_row(&self, tx_id: u64, key: &RowKey) -> Result<u64> {
        let ts = self.now_ms();
        let mut g = self.inner.lock().unwrap();
        let table = Self::tx_table(&g, tx_id)?;
        let current = g.visible(tx_id, &table, key).ok_or(Error::NotFound)?;
        g.lock(tx_id, &table, key)?;
        let tbl = g.table(&table);
        tbl.locked_keys.insert(key.clone());
        let serial = tbl.next_serial;
        tbl.next_serial += 1;
        tbl.next_version += 1;
        let rowid = tbl.next_rowid();
        let (created_us, scn) = g.stamp(&table, ts, tx_id);
        let tx = g.pending_txs.get_mut(&tx_id).unwrap();
        tx.locked_keys.insert(key.clone());
        tx.mutations.push(TxMutation::Delete(key.clone()));
        tx.cdc_rows.push(CdcEntry {
            serial,
            op: CdcOp::Delete,
            created_us,
            row: current,
            rowid,
            scn,
        });
        Ok(serial)
    }

    /// INSERT a row of the table's schema inside `tx_id`.
    pub fn tx_insert_row(&self, tx_id: u64, row: Row) -> Result<u64> {
        self.insert_with(tx_id, |_, _| row)
    }

    /// UPDATE the row at `old_key` to `new_row` (the key may change) inside `tx_id`.
    pub fn tx_update_row(&self, tx_id: u64, old_key: &RowKey, new_row: Row) -> Result<u64> {
        self.update_with(tx_id, old_key, |_, _| new_row)
    }

    /// Lot-model INSERT inside `tx_id`.
    pub fn tx_insert(&self, tx_id: u64, uk: impl Into<String>, value: i64) -> Result<u64> {
        let uk = uk.into();
        self.insert_with(tx_id, |ver, ts| lot_row(&uk, value, ts, ver))
    }

    /// Lot-model UPDATE inside `tx_id` (supports a UK change).
    pub fn tx_update(
        &self,
        tx_id: u64,
        old_uk: &str,
        new_uk: impl Into<String>,
        new_value: i64,
    ) -> Result<u64> {
        let new_uk = new_uk.into();
        self.update_with(tx_id, &lot_key(old_uk), |ver, ts| {
            lot_row(&new_uk, new_value, ts, ver)
        })
    }

    /// Lot-model DELETE inside `tx_id`.
    pub fn tx_delete(&self, tx_id: u64, uk: &str) -> Result<u64> {
        self.tx_delete_row(tx_id, &lot_key(uk))
    }

    /// Commit `tx_id`, making its source mutations and pre-allocated CDC `SERIAL_ID`s visible,
    /// and mirroring the logical mutations to any attached standby replicas.
    pub fn commit_tx(&self, tx_id: u64) -> Result<()> {
        let (tx, next_version) = {
            let mut g = self.inner.lock().unwrap();
            let tx = g.pending_txs.remove(&tx_id).ok_or(Error::NotFound)?;
            let tbl = g.tables.get_mut(&tx.table).ok_or(Error::NotFound)?;
            for m in &tx.mutations {
                match m {
                    TxMutation::Upsert(k, r) => {
                        tbl.source_rows.insert(k.clone(), r.clone());
                    }
                    TxMutation::Delete(k) => {
                        tbl.source_rows.remove(k);
                    }
                }
            }
            tbl.cdc_rows.extend(tx.cdc_rows.iter().cloned());
            for k in &tx.locked_keys {
                tbl.locked_keys.remove(k);
            }
            (tx, tbl.next_version)
        };

        // Mirror committed logical changes to attached standby replicas (with independent SERIAL_IDs!)
        let mirrors = self.mirrors.lock().unwrap().clone();
        for m in mirrors {
            m.apply_mirrored_commit(&tx.table, &tx.mutations, &tx.cdc_rows, next_version);
        }
        Ok(())
    }

    fn apply_mirrored_commit(
        &self,
        table: &str,
        mutations: &[TxMutation],
        src_cdc: &[CdcEntry],
        next_version: u64,
    ) {
        let mut g = self.inner.lock().unwrap();
        let tbl = g.table(table);
        tbl.next_version = tbl.next_version.max(next_version);
        for m in mutations {
            match m {
                TxMutation::Upsert(k, r) => {
                    tbl.source_rows.insert(k.clone(), r.clone());
                }
                TxMutation::Delete(k) => {
                    tbl.source_rows.remove(k);
                }
            }
        }
        // Re-assign independent SERIAL_IDs on the standby (preserving B+U shared SERIAL_ID!)
        let mut serial_map: HashMap<u64, u64> = HashMap::new();
        for r in src_cdc {
            let new_serial = *serial_map.entry(r.serial).or_insert_with(|| {
                let s = tbl.next_serial;
                tbl.next_serial += 1;
                s
            });
            let mut cloned = r.clone();
            cloned.serial = new_serial;
            tbl.cdc_rows.push(cloned);
        }
    }

    /// Roll back `tx_id`, discarding buffered mutations while leaving permanent `SERIAL_ID` holes!
    pub fn rollback_tx(&self, tx_id: u64) -> Result<()> {
        let mut g = self.inner.lock().unwrap();
        let tx = g.pending_txs.remove(&tx_id).ok_or(Error::NotFound)?;
        if let Some(tbl) = g.tables.get_mut(&tx.table) {
            for k in &tx.locked_keys {
                tbl.locked_keys.remove(k);
            }
        }
        Ok(())
    }

    /// Step the database clock by `delta_us` (negative = NTP stepped it back). Affects
    /// `CDC_CREATED_AT` of later statements and [`EngineSource::time_probe`].
    pub fn step_db_clock(&self, delta_us: i64) {
        let mut g = self.inner.lock().unwrap();
        g.clock_offset_us = g.clock_offset_us.saturating_add(delta_us);
    }

    /// `false`: updates that keep the key write only a `U` row (the trigger template without
    /// `:old` for unchanged keys); key changes still write `B` + `U`.
    pub fn set_emit_before_rows(&self, table: &str, emit: bool) {
        let mut g = self.inner.lock().unwrap();
        g.table(table).no_before_rows = !emit;
    }

    /// All statements of one transaction get the SCN of its first statement, as
    /// `DBMS_FLASHBACK.GET_SYSTEM_CHANGE_NUMBER` often returns in a trigger (the SCN moves
    /// with commits, not statements). Off by default (one SCN per statement).
    pub fn set_scn_per_transaction(&self, on: bool) {
        self.inner.lock().unwrap().scn_per_tx = on;
    }

    /// `CDC_CREATED_AT` of `table` keeps whole milliseconds only (statements in one
    /// millisecond share it, like a `TIMESTAMP(3)` or `DATE` column within its unit).
    pub fn set_created_at_millis(&self, table: &str, on: bool) {
        self.inner.lock().unwrap().table(table).created_at_millis = on;
    }

    /// Time-range and ROWID reads of `table` return rows in reverse statement order.
    pub fn set_reverse_time_reads(&self, table: &str, on: bool) {
        self.inner.lock().unwrap().table(table).reverse_time_reads = on;
    }

    /// Delete committed queue rows (a purge that violates the time-capture contract).
    /// Returns how many were removed.
    pub fn delete_queue_rows(&self, table: &str, keep: impl Fn(i64, &str) -> bool) -> usize {
        let mut g = self.inner.lock().unwrap();
        let tbl = g.table(table);
        let before = tbl.cdc_rows.len();
        tbl.cdc_rows.retain(|r| keep(r.created_us, &r.rowid));
        before - tbl.cdc_rows.len()
    }

    /// Committed queue rows as `(created_us, rowid, op)`.
    /// `CDC_SCN` of every committed queue row of `table`, in commit order.
    pub fn queue_scns(&self, table: &str) -> Vec<u64> {
        let g = self.inner.lock().unwrap();
        g.tables
            .get(table)
            .map(|t| t.cdc_rows.iter().map(|r| r.scn).collect())
            .unwrap_or_default()
    }

    pub fn queue_rows(&self, table: &str) -> Vec<(i64, String, CdcOp)> {
        let g = self.inner.lock().unwrap();
        g.tables
            .get(table)
            .map(|t| {
                t.cdc_rows
                    .iter()
                    .map(|r| (r.created_us, r.rowid.clone(), r.op))
                    .collect()
            })
            .unwrap_or_default()
    }

    fn time_rows<T>(
        &self,
        table: &str,
        f: impl FnOnce(&OracleTableState, Vec<&CdcEntry>) -> Result<T>,
        keep: impl Fn(i64, &CdcEntry) -> bool,
    ) -> Result<T> {
        let g = self.inner.lock().unwrap();
        let tbl = g.tables.get(table).ok_or(Error::NotFound)?;
        if !tbl.schema.is_time_mode() {
            return Err(Error::InvalidInput(format!(
                "{table} is not a time-capture table"
            )));
        }
        // `keep` sees the native created-at (see `native_time`), as the Oracle reader filters.
        let rows: Vec<&CdcEntry> = tbl
            .cdc_rows
            .iter()
            .filter(|r| keep(tbl.schema.native_created_us(r.created_us), r))
            .collect();
        f(tbl, rows)
    }

    /// Simulate a RAC sequence cache drop (`CACHE 20` lost on node restart).
    pub fn jump_sequence(&self, table: &str, delta: u64) {
        let mut g = self.inner.lock().unwrap();
        let tbl = g.table(table);
        tbl.next_serial = tbl.next_serial.saturating_add(delta);
    }

    fn auto_commit(&self, table: &str, f: impl FnOnce(u64) -> Result<u64>) -> Result<u64> {
        let tx = self.begin_tx(table);
        match f(tx) {
            Ok(serial) => {
                self.commit_tx(tx)?;
                Ok(serial)
            }
            Err(e) => {
                let _ = self.rollback_tx(tx);
                Err(e)
            }
        }
    }

    /// Convenience auto-commit INSERT (lot model).
    pub fn insert(&self, table: &str, uk: impl Into<String>, value: i64) -> Result<u64> {
        self.auto_commit(table, |tx| self.tx_insert(tx, uk, value))
    }

    /// Convenience auto-commit UPDATE (lot model, supports UK change).
    pub fn update(
        &self,
        table: &str,
        old_uk: &str,
        new_uk: impl Into<String>,
        new_value: i64,
    ) -> Result<u64> {
        self.auto_commit(table, |tx| self.tx_update(tx, old_uk, new_uk, new_value))
    }

    /// Convenience auto-commit DELETE (lot model).
    pub fn delete(&self, table: &str, uk: &str) -> Result<u64> {
        self.auto_commit(table, |tx| self.tx_delete(tx, uk))
    }

    /// Current committed source rows for `table` (ground truth), keyed by composite key.
    pub fn rows(&self, table: &str) -> BTreeMap<RowKey, Row> {
        self.inner
            .lock()
            .unwrap()
            .tables
            .get(table)
            .map(|t| t.source_rows.clone())
            .unwrap_or_default()
    }

    /// Current committed lot rows for `table`, keyed by `uk`.
    pub fn snapshot_table(&self, table: &str) -> BTreeMap<String, OracleRow> {
        self.rows(table)
            .values()
            .map(|r| {
                let v = lot_view(r);
                (v.uk.clone(), v)
            })
            .collect()
    }

    /// Lot keys currently unlocked and present in `table` (helper for simulation generators).
    pub fn unlocked_existing_keys(&self, table: &str) -> Vec<String> {
        self.inner
            .lock()
            .unwrap()
            .tables
            .get(table)
            .map(|t| {
                t.source_rows
                    .iter()
                    .filter(|(k, _)| !t.locked_keys.contains(*k))
                    .map(|(_, r)| lot_view(r).uk)
                    .collect()
            })
            .unwrap_or_default()
    }

    /// Return open uncommitted transaction IDs.
    pub fn open_tx_ids(&self) -> Vec<u64> {
        let mut ids: Vec<u64> = self
            .inner
            .lock()
            .unwrap()
            .pending_txs
            .keys()
            .copied()
            .collect();
        ids.sort_unstable();
        ids
    }
}

/// Source-column arrays for `rows` (schema order).
fn source_arrays(schema: &TableSchema, rows: &[&Row]) -> Result<Vec<ArrayRef>> {
    schema
        .columns
        .iter()
        .enumerate()
        .map(|(i, c)| {
            let vals: Vec<Datum> = rows.iter().map(|r| r[i].clone()).collect();
            datums_to_array(&c.data_type, &vals)
        })
        .collect()
}

fn cdc_batch(schema: &TableSchema, rows: &[&CdcEntry]) -> Result<RecordBatch> {
    let imgs: Vec<&Row> = rows.iter().map(|r| &r.row).collect();
    let mut cols = source_arrays(schema, &imgs)?;
    cols.push(std::sync::Arc::new(Int64Array::from_iter_values(
        rows.iter().map(|r| r.serial as i64),
    )));
    cols.push(std::sync::Arc::new(StringArray::from_iter_values(
        rows.iter().map(|r| r.op.as_str()),
    )));
    cols.push(std::sync::Arc::new(
        TimestampMicrosecondArray::from_iter_values(rows.iter().map(|r| r.created_us))
            .with_timezone("UTC"),
    ));
    RecordBatch::try_new(schema.cdc_arrow_schema(), cols)
        .map_err(|e| Error::Backend(format!("fake CDC batch: {e}")))
}

/// Time-mode read batch: source columns + `CDC_ROWID`, op, created-at and the optional SCN.
fn time_cdc_batch(schema: &TableSchema, rows: &[&CdcEntry]) -> Result<RecordBatch> {
    let imgs: Vec<&Row> = rows.iter().map(|r| &r.row).collect();
    let mut cols = source_arrays(schema, &imgs)?;
    cols.push(std::sync::Arc::new(StringArray::from_iter_values(
        rows.iter().map(|r| r.rowid.as_str()),
    )));
    cols.push(std::sync::Arc::new(StringArray::from_iter_values(
        rows.iter().map(|r| r.op.as_str()),
    )));
    cols.push(std::sync::Arc::new(
        // A TZ-naive column stores the local wall clock; the reader returns its earliest UTC
        // instant (an hour early for the second pass of a fall-back hour).
        TimestampMicrosecondArray::from_iter_values(rows.iter().map(|r| {
            let tz = schema.created_at_tz;
            crate::native_time::native_to_utc_earliest(
                tz,
                crate::native_time::utc_to_native(tz, r.created_us),
            )
            .unwrap_or(r.created_us)
        }))
        .with_timezone("UTC"),
    ));
    if schema.cdc.scn.is_some() {
        cols.push(std::sync::Arc::new(Int64Array::from_iter_values(
            rows.iter().map(|r| r.scn as i64),
        )));
    }
    RecordBatch::try_new(schema.time_cdc_arrow_schema(), cols)
        .map_err(|e| Error::Backend(format!("fake time CDC batch: {e}")))
}

fn data_batch(schema: &TableSchema, rows: &[&Row]) -> Result<RecordBatch> {
    RecordBatch::try_new(schema.source_arrow_schema(), source_arrays(schema, rows)?)
        .map_err(|e| Error::Backend(format!("fake data batch: {e}")))
}

struct FakeOracleReader {
    inner: Arc<Mutex<FakeOracleInner>>,
    done: bool,
}

#[async_trait]
impl Source for FakeOracleReader {
    fn capabilities(&self) -> SourceCapabilities {
        SourceCapabilities {
            chunking: true,
            cdc: true,
            incremental: true,
            retention: false,
            direct_csv: false,
        }
    }

    async fn read(&mut self, split: &Split) -> Result<Option<RecordBatch>> {
        if self.done {
            return Ok(None);
        }
        self.done = true;

        let mut g = self.inner.lock().unwrap();
        if let Some(f) = g.split_faults.get_mut(&split.id)
            && f.times > 0
        {
            f.times -= 1;
            let msg = format!("injected read failure for split {}", split.id);
            return Err(if f.invalid_input {
                Error::InvalidInput(msg)
            } else {
                Error::Backend(msg)
            });
        }
        if let (
            Some((lo, hi)),
            SplitPayload::Serial {
                lower: Some(l),
                upper: Some(u),
            },
        ) = (g.failing_serial_range, &split.payload)
            && (lo, hi) == (*l, *u)
        {
            return Err(Error::Backend(format!(
                "injected read failure for serials [{lo}, {hi})"
            )));
        }
        let Some(tbl) = g.tables.get(&split.table) else {
            return Ok(None);
        };

        let cdc = |keep: &dyn Fn(u64) -> bool| -> Result<Option<RecordBatch>> {
            let mut rows: Vec<&CdcEntry> = tbl.cdc_rows.iter().filter(|r| keep(r.serial)).collect();
            rows.sort_by_key(|r| (r.serial, r.op.seq_sub_order()));
            if rows.is_empty() {
                Ok(None)
            } else {
                Ok(Some(cdc_batch(&tbl.schema, &rows)?))
            }
        };
        let data = |keep: &dyn Fn(&RowKey, &Row) -> bool| -> Result<Option<RecordBatch>> {
            let rows: Vec<&Row> = tbl
                .source_rows
                .iter()
                .filter(|(k, r)| keep(k, r))
                .map(|(_, r)| r)
                .collect();
            if rows.is_empty() {
                Ok(None)
            } else {
                Ok(Some(data_batch(&tbl.schema, &rows)?))
            }
        };

        match &split.payload {
            SplitPayload::Serial { lower, upper } => {
                cdc(&|s| lower.is_none_or(|lo| s >= lo) && upper.is_none_or(|hi| s < hi))
            }
            SplitPayload::Holes(ids) => {
                let set: BTreeSet<u64> = ids.iter().copied().collect();
                cdc(&|s| set.contains(&s))
            }
            SplitPayload::Watermark { lower, upper } => {
                let lo = lower.as_ref().and_then(|v| v.as_i64());
                let hi = upper.as_ref().and_then(|v| v.as_i64());
                data(&|_, r| {
                    tbl.watermark_pos(r)
                        .is_some_and(|w| lo.is_none_or(|l| w > l) && hi.is_none_or(|h| w <= h))
                })
            }
            SplitPayload::Index { lower, upper, .. } => {
                let lo = lower.as_ref().and_then(|v| v.as_str()).map(str::to_string);
                let hi = upper.as_ref().and_then(|v| v.as_str()).map(str::to_string);
                data(&|k, _| {
                    let sk = sortable_key(k);
                    lo.as_deref().is_none_or(|l| sk.as_str() >= l)
                        && hi.as_deref().is_none_or(|h| sk.as_str() < h)
                })
            }
            SplitPayload::RowId { lower, upper } => data(&|k, _| {
                let sk = sortable_key(k);
                lower.as_deref().is_none_or(|l| sk.as_str() >= l)
                    && upper.as_deref().is_none_or(|h| sk.as_str() < h)
            }),
            SplitPayload::Null { .. } => Ok(None),
        }
    }
}

#[async_trait]
impl EngineSource for FakeOracle {
    fn source_name(&self) -> &str {
        &self.name
    }

    fn open_reader(&self) -> Box<dyn Source> {
        Box::new(FakeOracleReader {
            inner: Arc::clone(&self.inner),
            done: false,
        })
    }

    async fn max_serial_id(&self, table: &str) -> Result<Option<u64>> {
        let g = self.inner.lock().unwrap();
        Ok(g.tables
            .get(table)
            .and_then(|t| t.cdc_rows.iter().map(|r| r.serial).max()))
    }

    async fn created_at_ms_at_or_after_serial(
        &self,
        table: &str,
        serial: u64,
    ) -> Result<Option<i64>> {
        let g = self.inner.lock().unwrap();
        Ok(g.tables.get(table).and_then(|t| {
            t.cdc_rows
                .iter()
                .filter(|r| r.serial >= serial)
                .min_by_key(|r| r.serial)
                .map(|r| r.created_us.div_euclid(1000))
        }))
    }

    async fn binary_search_serial_by_time(
        &self,
        table: &str,
        target_time_ms: i64,
    ) -> Result<Option<u64>> {
        let g = self.inner.lock().unwrap();
        let Some(tbl) = g.tables.get(table) else {
            return Ok(None);
        };
        if tbl.cdc_rows.is_empty() {
            return Ok(None);
        }
        let mut by_serial: Vec<(u64, i64)> = tbl
            .cdc_rows
            .iter()
            .map(|r| (r.serial, r.created_us.div_euclid(1000)))
            .collect();
        by_serial.sort_by_key(|&(s, _)| s);
        by_serial.dedup_by_key(|x| x.0);

        // Binary search by SERIAL_ID index for first entry with created_at >= target_time_ms
        let idx = by_serial.partition_point(|&(_, ts)| ts < target_time_ms);
        Ok(by_serial.get(idx).map(|&(s, _)| s))
    }

    async fn max_watermark(&self, table: &str) -> Result<Option<i64>> {
        self.max_watermark_calls
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let g = self.inner.lock().unwrap();
        Ok(g.tables.get(table).and_then(|t| {
            t.source_rows
                .values()
                .filter_map(|r| t.watermark_pos(r))
                .max()
        }))
    }

    async fn plan_snapshot_splits(
        &self,
        job_id: u64,
        table: &str,
        target_splits: usize,
    ) -> Result<Vec<Split>> {
        let keys: Vec<String> = {
            let g = self.inner.lock().unwrap();
            g.tables
                .get(table)
                .map(|t| t.source_rows.keys().map(|k| sortable_key(k)).collect())
                .unwrap_or_default()
        };
        let n = target_splits.max(1);
        let mut samples = Vec::new();
        if keys.len() >= n && n > 1 {
            for i in 1..n {
                let idx = (keys.len() * i) / n;
                samples.push(keys[idx].clone());
            }
        }
        samples.dedup();
        let chunks = from_samples(&samples, false)?;
        let base_id = (job_id << 20) + 1000;
        let mut splits = Vec::with_capacity(chunks.len());
        for (i, ch) in chunks.into_iter().enumerate() {
            if let Chunk::Range { lower, upper } = ch {
                splits.push(Split {
                    id: base_id + (i as u64),
                    job_id,
                    table: table.to_string(),
                    partition: None,
                    payload: SplitPayload::RowId { lower, upper },
                    estimated_rows: Some((keys.len() / n.max(1)).max(1) as u64),
                });
            }
        }
        Ok(splits)
    }

    async fn reconcile_cdc_distinct_count(
        &self,
        table: &str,
        from_serial: u64,
        to_serial: u64,
    ) -> Result<u64> {
        let g = self.inner.lock().unwrap();
        let Some(tbl) = g.tables.get(table) else {
            return Ok(0);
        };
        let distinct: BTreeSet<(u64, CdcOp)> = tbl
            .cdc_rows
            .iter()
            .filter(|r| r.serial >= from_serial && r.serial <= to_serial)
            .map(|r| (r.serial, r.op))
            .collect();
        Ok(distinct.len() as u64)
    }

    fn current_time_ms(&self) -> i64 {
        self.now_ms()
    }

    fn time_column(&self, table: &str) -> Result<Option<crate::payload::TimeColumn>> {
        let g = self.inner.lock().unwrap();
        Ok(g.tables.get(table).map(|t| t.schema.time_column()))
    }

    async fn time_probe(&self, table: &str) -> Result<crate::traits::TimeProbe> {
        let now = self.now_ms().saturating_mul(1000);
        let g = self.inner.lock().unwrap();
        let offset = g.clock_offset_us;
        let tz = g.tables.get(table).and_then(|t| t.schema.created_at_tz);
        let max = g.tables.get(table).and_then(|t| {
            t.cdc_rows
                .iter()
                .map(|r| t.schema.native_created_us(r.created_us))
                .max()
        });
        Ok(crate::traits::TimeProbe {
            db_now_micros: crate::native_time::utc_to_native(tz, now.saturating_add(offset)),
            max_created_micros: max,
        })
    }

    async fn read_time_range(&self, table: &str, lo: i64, hi: i64) -> Result<Vec<RecordBatch>> {
        self.time_rows(
            table,
            |t, mut rows| {
                if t.reverse_time_reads {
                    rows.reverse();
                }
                if rows.is_empty() {
                    Ok(vec![])
                } else {
                    Ok(vec![time_cdc_batch(&t.schema, &rows)?])
                }
            },
            |n, _| n > lo && n <= hi,
        )
    }

    async fn estimate_time_range(&self, table: &str, lo: i64, hi: i64, cap: u64) -> Result<u64> {
        self.time_rows(
            table,
            |_, rows| Ok((rows.len() as u64).min(cap)),
            |n, _| n > lo && n <= hi,
        )
    }

    async fn time_bucket_counts(
        &self,
        table: &str,
        lo: i64,
        hi: i64,
    ) -> Result<BTreeMap<i64, u64>> {
        self.time_rows(
            table,
            |t, rows| {
                let mut out = BTreeMap::new();
                for r in rows {
                    let n = t.schema.native_created_us(r.created_us);
                    *out.entry(n.div_euclid(60_000_000) * 60_000_000)
                        .or_insert(0) += 1;
                }
                Ok(out)
            },
            |n, _| n > lo && n <= hi,
        )
    }

    async fn time_rowids(
        &self,
        table: &str,
        lo: i64,
        hi: i64,
        limit: usize,
    ) -> Result<crate::traits::TimeRowidPage> {
        self.time_rows(
            table,
            |_, rows| {
                let truncated = rows.len() > limit;
                Ok(crate::traits::TimeRowidPage {
                    rowids: rows.iter().take(limit).map(|r| r.rowid.clone()).collect(),
                    truncated,
                })
            },
            |n, _| n > lo && n <= hi,
        )
    }

    async fn read_time_rowids(&self, table: &str, rowids: &[String]) -> Result<Vec<RecordBatch>> {
        let want: BTreeSet<&str> = rowids.iter().map(String::as_str).collect();
        self.time_rows(
            table,
            |t, mut rows| {
                if t.reverse_time_reads {
                    rows.reverse();
                }
                if rows.is_empty() {
                    Ok(vec![])
                } else {
                    Ok(vec![time_cdc_batch(&t.schema, &rows)?])
                }
            },
            |_, r| want.contains(r.rowid.as_str()),
        )
    }
}

// ===========================================================================
// FakeDoris (MOW by composite UK with the seq column + Stage 0 Spike 3 swap quirk + OOM)
// ===========================================================================

/// One decoded `log` row.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LogEntry {
    pub serial_id: u64,
    pub op: CdcOp,
    pub created_us: i64,
    pub src: String,
    pub epoch: u32,
    pub seq: i128,
    pub batch_id: u64,
    pub log_id: u64,
    /// `cdc_rowid` (time-capture mode); `None` in serial mode.
    pub cdc_rowid: Option<String>,
    pub key: RowKey,
    pub row: Row,
}

/// One `raw` / `shadow` row: source values plus the metadata the MOW merge and tests read.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FakeRawRow {
    pub key: RowKey,
    pub row: Row,
    pub seq: i128,
    pub epoch: u32,
    pub src: String,
    pub is_deleted: bool,
    pub serial_id: Option<u64>,
    pub op: Option<CdcOp>,
    pub batch_id: Option<u64>,
    pub mode: String,
}

#[derive(Debug, Default)]
struct DorisTableState {
    schema: Option<Arc<TableSchema>>,
    log: Vec<LogEntry>,
    seen_batch_ids: BTreeSet<u64>,
    batch_id_collisions: usize,
    live: BTreeMap<RowKey, FakeRawRow>,
    shadow: Option<BTreeMap<RowKey, FakeRawRow>>,
    /// Backup marker on Shadow: set by a swap (it travels with the old Live), cleared when a
    /// new Shadow is prepared or the Shadow is dropped.
    shadow_marker: Option<ShadowMarker>,
    /// `restore_of_ms` of the marker on Shadow: set by [`SwapTarget::restore_backup`].
    shadow_restore_of: Option<u64>,
    /// Generation tag of the Shadow ([`SwapTarget::prepare_shadow_for_job`]); cleared when
    /// the Shadow is replaced, swapped or dropped.
    shadow_job: Option<String>,
}

impl DorisTableState {
    /// The table binding is fixed by the first batch; later batches must use the same Doris
    /// layout. The queue-side settings (CDC source column names, capture mode) do not shape the
    /// Doris tables, so a table may switch them (serial → time rebaseline); the latest wins.
    fn bind(&mut self, schema: &Arc<TableSchema>) -> Result<()> {
        fn same_layout(a: &TableSchema, b: &TableSchema) -> bool {
            a.table == b.table
                && a.columns == b.columns
                && a.unique_key == b.unique_key
                && a.meta == b.meta
                && a.watermark_column == b.watermark_column
        }
        match &self.schema {
            Some(s) if !same_layout(s, schema) => Err(Error::InvalidInput(format!(
                "table {} written with a different schema or metadata names",
                schema.table
            ))),
            _ => {
                self.schema = Some(Arc::clone(schema));
                Ok(())
            }
        }
    }
}

/// Optional test barrier allowing tests to hold a `Live` write open right across `swap_shadow`
/// to prove Stage 0 Spike 3's silent data loss without `WriteGate` vs safety with `WriteGate`.
#[derive(Default)]
pub struct InFlightWriteBarrier {
    pub entered: Notify,
    pub release: Notify,
}

/// In-memory Doris fake implementing [`LogSink`], [`RawApplier`], [`RawWriter`], and [`SwapTarget`].
pub struct FakeDoris {
    tables: Mutex<HashMap<String, DorisTableState>>,
    live_generation: AtomicU64,
    in_flight_live_writes: AtomicUsize,
    unsynchronized_swaps: AtomicUsize,
    lost_writes_during_swap: AtomicUsize,
    misrouted_applies_during_swap: AtomicUsize,
    oom_row_threshold: AtomicU64,
    inject_oom_remaining: AtomicUsize,
    write_barrier: Mutex<Option<Arc<InFlightWriteBarrier>>>,
    shadows_prepared: AtomicUsize,
    swaps_committed: AtomicUsize,
}

/// Retention the fake writes into its backup markers (it never drops backups itself).
pub const FAKE_BACKUP_RETENTION_MS: u64 = 72 * 3_600_000;

impl Default for FakeDoris {
    fn default() -> Self {
        Self::new_inner()
    }
}

fn int_of(d: &Datum) -> Option<i64> {
    match d {
        Datum::Int(v) => Some(*v),
        Datum::UInt(v) => i64::try_from(*v).ok(),
        Datum::Decimal { value, scale: 0 } => i64::try_from(*value).ok(),
        _ => None,
    }
}

fn str_of(d: Datum) -> Option<String> {
    match d {
        Datum::Str(s) => Some(s),
        _ => None,
    }
}

fn bad_meta(col: MetaColumn) -> Error {
    Error::InvalidInput(format!("bad or NULL {} metadata value", col.key()))
}

fn check_layout(
    actual: &arrow::datatypes::Schema,
    expected: &arrow::datatypes::Schema,
) -> Result<()> {
    if actual.fields() != expected.fields() {
        return Err(Error::InvalidInput(format!(
            "batch layout does not match the table schema:\n  got      {:?}\n  expected {:?}",
            actual.fields().iter().map(|f| f.name()).collect::<Vec<_>>(),
            expected
                .fields()
                .iter()
                .map(|f| f.name())
                .collect::<Vec<_>>()
        )));
    }
    Ok(())
}

fn decode_log(batch: &LogBatch) -> Result<Vec<LogEntry>> {
    let schema = &batch.schema;
    let data = &batch.data;
    check_layout(data.schema().as_ref(), schema.log_arrow_schema().as_ref())?;
    let cols = schema.source_columns(data)?;
    let key_idx = schema.key_indices();
    let mut out = Vec::with_capacity(data.num_rows());
    for i in 0..data.num_rows() {
        let row: Row = cols
            .iter()
            .map(|a| datum_at(a.as_ref(), i))
            .collect::<Result<_>>()?;
        let m = |c: MetaColumn| meta_datum(schema, data, c, i);
        let num = |c: MetaColumn| -> Result<i64> { int_of(&m(c)?).ok_or_else(|| bad_meta(c)) };
        let op = str_of(m(MetaColumn::Op)?).ok_or_else(|| bad_meta(MetaColumn::Op))?;
        let created_us = match m(MetaColumn::CdcCreatedAt)? {
            Datum::Timestamp(v) => v,
            _ => return Err(bad_meta(MetaColumn::CdcCreatedAt)),
        };
        let seq = match m(MetaColumn::Seq)? {
            Datum::Decimal { value, scale: 0 } => value,
            _ => return Err(bad_meta(MetaColumn::Seq)),
        };
        out.push(LogEntry {
            serial_id: num(MetaColumn::SerialId)? as u64,
            op: CdcOp::parse(&op)?,
            created_us,
            src: str_of(m(MetaColumn::Src)?).ok_or_else(|| bad_meta(MetaColumn::Src))?,
            epoch: num(MetaColumn::Epoch)? as u32,
            seq,
            batch_id: num(MetaColumn::BatchId)? as u64,
            log_id: num(MetaColumn::LogId)? as u64,
            cdc_rowid: match m(MetaColumn::CdcRowid)? {
                Datum::Null => None,
                d => Some(str_of(d).ok_or_else(|| bad_meta(MetaColumn::CdcRowid))?),
            },
            key: key_idx.iter().map(|k| row[*k].clone()).collect(),
            row,
        });
    }
    Ok(out)
}

fn decode_raw(batch: &RawWriteBatch) -> Result<Vec<FakeRawRow>> {
    let schema = &batch.schema;
    let data = &batch.data;
    check_layout(data.schema().as_ref(), schema.raw_arrow_schema().as_ref())?;
    let cols = schema.source_columns(data)?;
    let key_idx = schema.key_indices();
    let mut out = Vec::with_capacity(data.num_rows());
    for i in 0..data.num_rows() {
        let row: Row = cols
            .iter()
            .map(|a| datum_at(a.as_ref(), i))
            .collect::<Result<_>>()?;
        let m = |c: MetaColumn| meta_datum(schema, data, c, i);
        let opt = |c: MetaColumn| -> Result<Option<i64>> { Ok(int_of(&m(c)?)) };
        let seq = match m(MetaColumn::Seq)? {
            Datum::Decimal { value, scale: 0 } => value,
            _ => return Err(bad_meta(MetaColumn::Seq)),
        };
        out.push(FakeRawRow {
            key: key_idx.iter().map(|k| row[*k].clone()).collect(),
            row,
            seq,
            epoch: opt(MetaColumn::Epoch)?.ok_or_else(|| bad_meta(MetaColumn::Epoch))? as u32,
            src: str_of(m(MetaColumn::Src)?).ok_or_else(|| bad_meta(MetaColumn::Src))?,
            is_deleted: opt(MetaColumn::IsDeleted)?
                .ok_or_else(|| bad_meta(MetaColumn::IsDeleted))?
                != 0,
            serial_id: opt(MetaColumn::SerialId)?.map(|v| v as u64),
            op: str_of(m(MetaColumn::Op)?)
                .map(|s| CdcOp::parse(&s))
                .transpose()?,
            batch_id: opt(MetaColumn::BatchId)?.map(|v| v as u64),
            mode: str_of(m(MetaColumn::Mode)?).ok_or_else(|| bad_meta(MetaColumn::Mode))?,
        });
    }
    Ok(out)
}

impl FakeDoris {
    fn new_inner() -> Self {
        Self {
            tables: Mutex::new(HashMap::new()),
            live_generation: AtomicU64::new(0),
            in_flight_live_writes: AtomicUsize::new(0),
            unsynchronized_swaps: AtomicUsize::new(0),
            lost_writes_during_swap: AtomicUsize::new(0),
            misrouted_applies_during_swap: AtomicUsize::new(0),
            oom_row_threshold: AtomicU64::new(u64::MAX),
            inject_oom_remaining: AtomicUsize::new(0),
            write_barrier: Mutex::new(None),
            shadows_prepared: AtomicUsize::new(0),
            swaps_committed: AtomicUsize::new(0),
        }
    }

    pub fn new() -> Arc<Self> {
        Arc::new(Self::new_inner())
    }

    /// Install a pause barrier invoked while a `Live` write is in flight (to test swap quirk).
    pub fn set_write_barrier(&self, barrier: Option<Arc<InFlightWriteBarrier>>) {
        *self.write_barrier.lock().unwrap() = barrier;
    }

    /// Reject any `write_log` batch with more than `max_rows` rows using `MEM_LIMIT_EXCEEDED`.
    pub fn set_oom_row_threshold(&self, max_rows: u64) {
        self.oom_row_threshold.store(max_rows, Ordering::SeqCst);
    }

    /// Reject the next `count` `write_log` calls with `MEM_LIMIT_EXCEEDED`.
    pub fn inject_oom_failures(&self, count: usize) {
        self.inject_oom_remaining.store(count, Ordering::SeqCst);
    }

    /// `prepare_shadow` calls so far (one per rebuild).
    pub fn shadows_prepared(&self) -> usize {
        self.shadows_prepared.load(Ordering::SeqCst)
    }

    /// Swaps that committed so far; each one leaves a backup behind.
    pub fn swaps_committed(&self) -> usize {
        self.swaps_committed.load(Ordering::SeqCst)
    }

    /// Put a backup marker on `table`'s Shadow, as an older swap would have left it.
    pub fn set_shadow_marker(&self, table: &str, marker: Option<ShadowMarker>) {
        let mut g = self.tables.lock().unwrap();
        g.entry(table.to_string()).or_default().shadow_marker = marker;
    }

    /// Delete `table`'s log rows with `__batch_id <= through` (a log purge).
    pub fn purge_log_through(&self, table: &str, through: u64) -> usize {
        let mut g = self.tables.lock().unwrap();
        let Some(tbl) = g.get_mut(table) else {
            return 0;
        };
        let before = tbl.log.len();
        tbl.log.retain(|r| r.batch_id > through);
        before - tbl.log.len()
    }

    /// Remove one row from `Live` directly (a defect of a rebuilt table, for tests).
    pub fn remove_live_row(&self, table: &str, key: &RowKey) -> bool {
        let mut g = self.tables.lock().unwrap();
        g.get_mut(table)
            .is_some_and(|t| t.live.remove(key).is_some())
    }

    /// The rows of `Shadow` that are not deleted (the retained backup after a swap).
    pub fn shadow_v(&self, table: &str) -> BTreeMap<RowKey, FakeRawRow> {
        self.tables
            .lock()
            .unwrap()
            .get(table)
            .and_then(|t| t.shadow.as_ref())
            .map(|m| {
                m.iter()
                    .filter(|(_, r)| !r.is_deleted)
                    .map(|(k, v)| (k.clone(), v.clone()))
                    .collect()
            })
            .unwrap_or_default()
    }

    pub fn unsynchronized_swaps(&self) -> usize {
        self.unsynchronized_swaps.load(Ordering::SeqCst)
    }

    pub fn lost_writes_during_swap(&self) -> usize {
        self.lost_writes_during_swap.load(Ordering::SeqCst)
    }

    pub fn misrouted_applies_during_swap(&self) -> usize {
        self.misrouted_applies_during_swap.load(Ordering::SeqCst)
    }

    /// User-visible `raw_v` (all live rows with `!is_deleted`), keyed by composite key.
    pub fn raw_v(&self, table: &str) -> BTreeMap<RowKey, FakeRawRow> {
        self.tables
            .lock()
            .unwrap()
            .get(table)
            .map(|t| {
                t.live
                    .iter()
                    .filter(|(_, r)| !r.is_deleted)
                    .map(|(k, v)| (k.clone(), v.clone()))
                    .collect()
            })
            .unwrap_or_default()
    }

    /// All `raw` rows (including soft-deleted rows with `is_deleted = true`).
    pub fn raw_all(&self, table: &str) -> BTreeMap<RowKey, FakeRawRow> {
        self.tables
            .lock()
            .unwrap()
            .get(table)
            .map(|t| t.live.clone())
            .unwrap_or_default()
    }

    /// Decoded `log` rows (duplicates included).
    pub fn log_rows(&self, table: &str) -> Vec<LogEntry> {
        self.tables
            .lock()
            .unwrap()
            .get(table)
            .map(|t| t.log.clone())
            .unwrap_or_default()
    }

    /// Total rows stored in `log` (including duplicates).
    pub fn log_len(&self, table: &str) -> usize {
        self.tables
            .lock()
            .unwrap()
            .get(table)
            .map_or(0, |t| t.log.len())
    }

    /// Number of times a `write_log` call reused a `__batch_id` already seen for `table`.
    pub fn batch_id_collisions(&self, table: &str) -> usize {
        self.tables
            .lock()
            .unwrap()
            .get(table)
            .map_or(0, |t| t.batch_id_collisions)
    }

    /// Distinct `(SERIAL_ID, OP_TYPE)` count in `log` over `[from_serial, to_serial]` (Reconcile).
    pub fn log_distinct_count(&self, table: &str, from_serial: u64, to_serial: u64) -> u64 {
        let g = self.tables.lock().unwrap();
        let Some(tbl) = g.get(table) else {
            return 0;
        };
        let distinct: BTreeSet<(u64, CdcOp)> = tbl
            .log
            .iter()
            .filter(|r| r.serial_id >= from_serial && r.serial_id <= to_serial)
            .map(|r| (r.serial_id, r.op))
            .collect();
        distinct.len() as u64
    }

    /// Merge one row using Doris MOW `function_column.sequence_col` semantics on the composite
    /// unique key: incoming `seq >= existing.seq` wins (equal sequence -> later write wins).
    fn upsert_mow(map: &mut BTreeMap<RowKey, FakeRawRow>, row: FakeRawRow) {
        match map.get(&row.key) {
            Some(existing) if row.seq < existing.seq => {
                // Stale sequence silently ignored by Doris MOW
            }
            _ => {
                map.insert(row.key.clone(), row);
            }
        }
    }

    async fn maybe_pause_in_flight(&self) {
        let barrier = self.write_barrier.lock().unwrap().clone();
        if let Some(b) = barrier {
            b.entered.notify_waiters();
            b.release.notified().await;
        }
    }
}

fn raw_from_log(r: &LogEntry, is_deleted: bool) -> FakeRawRow {
    FakeRawRow {
        key: r.key.clone(),
        row: r.row.clone(),
        seq: r.seq,
        epoch: r.epoch,
        src: r.src.clone(),
        is_deleted,
        serial_id: Some(r.serial_id),
        op: Some(r.op),
        batch_id: Some(r.batch_id),
        mode: "cdc".into(),
    }
}

#[async_trait]
impl LogSink for FakeDoris {
    async fn write_log(&self, batch: &LogBatch) -> Result<LogWriteReceipt> {
        // Check injected OOM faults first
        if self
            .inject_oom_remaining
            .fetch_update(Ordering::SeqCst, Ordering::SeqCst, |v| {
                if v > 0 { Some(v - 1) } else { None }
            })
            .is_ok()
        {
            return Err(Error::Backend(format!(
                "{OOM_ERROR_TAG}: injected OOM on batch {}",
                batch.batch_id
            )));
        }
        let max_rows = self.oom_row_threshold.load(Ordering::SeqCst);
        if (batch.num_rows() as u64) > max_rows {
            return Err(Error::Backend(format!(
                "{OOM_ERROR_TAG}: batch has {} rows > limit {max_rows}",
                batch.num_rows()
            )));
        }

        let rows = decode_log(batch)?;
        let mut g = self.tables.lock().unwrap();
        let tbl = g.entry(batch.table.clone()).or_default();
        tbl.bind(&batch.schema)?;
        if !tbl.seen_batch_ids.insert(batch.batch_id) {
            tbl.batch_id_collisions += 1;
        }
        let written = rows.len() as u64;
        tbl.log.extend(rows);
        Ok(LogWriteReceipt {
            batch_id: batch.batch_id,
            rows_written: written,
        })
    }

    async fn max_batch_id(&self, table: &str) -> Result<u64> {
        let g = self.tables.lock().unwrap();
        Ok(g.get(table)
            .and_then(|t| t.log.iter().map(|r| r.batch_id).max())
            .unwrap_or(0))
    }

    async fn max_serial_for_epoch(&self, table: &str, epoch: u32) -> Result<u64> {
        let g = self.tables.lock().unwrap();
        let Some(tbl) = g.get(table) else {
            return Ok(0);
        };
        Ok(tbl
            .log
            .iter()
            .filter(|r| r.epoch == epoch)
            .map(|r| r.serial_id)
            .max()
            .unwrap_or(0))
    }

    async fn log_rowids_in_range(
        &self,
        table: &str,
        epoch: u32,
        lo_created_at_exclusive_micros: i64,
        hi_inclusive_micros: i64,
        limit: usize,
    ) -> Result<Vec<String>> {
        check_rowid_range_limit(limit)?;
        let g = self.tables.lock().unwrap();
        let Some(tbl) = g.get(table) else {
            return Ok(Vec::new());
        };
        let ids: BTreeSet<&str> = tbl
            .log
            .iter()
            .filter(|r| {
                r.epoch == epoch
                    && r.created_us > lo_created_at_exclusive_micros
                    && r.created_us <= hi_inclusive_micros
            })
            .filter_map(|r| r.cdc_rowid.as_deref())
            .collect();
        if ids.len() > limit {
            return Err(rowid_range_truncated(table, limit));
        }
        Ok(ids.into_iter().map(str::to_string).collect())
    }

    async fn log_range_stats(
        &self,
        table: &str,
        from_exclusive: u64,
        to_inclusive: u64,
        epoch: u32,
    ) -> Result<LogRangeStats> {
        let g = self.tables.lock().unwrap();
        let Some(tbl) = g.get(table) else {
            return Ok(LogRangeStats::default());
        };
        let mut out = LogRangeStats::default();
        for r in tbl
            .log
            .iter()
            .filter(|r| r.batch_id > from_exclusive && r.batch_id <= to_inclusive)
        {
            out.rows += 1;
            let ms = r.created_us.div_euclid(1000);
            out.min_created_ms = Some(out.min_created_ms.map_or(ms, |m| m.min(ms)));
            if r.epoch == epoch {
                out.min_serial = Some(out.min_serial.map_or(r.serial_id, |m| m.min(r.serial_id)));
            }
        }
        Ok(out)
    }

    async fn batch_ids_since(&self, table: &str, since_ms: i64) -> Result<Vec<u64>> {
        let g = self.tables.lock().unwrap();
        let Some(tbl) = g.get(table) else {
            return Ok(Vec::new());
        };
        let ids: BTreeSet<u64> = tbl
            .log
            .iter()
            .filter(|r| r.created_us.div_euclid(1000) >= since_ms)
            .map(|r| r.batch_id)
            .collect();
        Ok(ids.into_iter().collect())
    }
}

#[async_trait]
impl RawApplier for FakeDoris {
    async fn count_log_rows(&self, req: &ApplyRequest) -> Result<Option<u64>> {
        let g = self.tables.lock().unwrap();
        Ok(Some(g.get(&req.table).map_or(0, |t| {
            t.log
                .iter()
                .filter(|r| {
                    r.batch_id >= req.batch_id_from
                        && r.batch_id <= req.batch_id_to
                        && req.epoch_filter.is_none_or(|e| r.epoch == e)
                        && req.min_serial_exclusive.is_none_or(|p| r.serial_id > p)
                        && req
                            .key_bucket
                            .is_none_or(|(b, n)| key_bucket_of(&r.key, n) == b)
                })
                .count() as u64
        })))
    }

    async fn apply_log_to_raw(&self, req: &ApplyRequest) -> Result<ApplyReceipt> {
        let start_gen = self.live_generation.load(Ordering::SeqCst);
        if req.target == RawTarget::Live {
            self.in_flight_live_writes.fetch_add(1, Ordering::SeqCst);
            self.maybe_pause_in_flight().await;
        }

        let res = (|| {
            let mut g = self.tables.lock().unwrap();
            let tbl = g.entry(req.table.clone()).or_default();

            // Select matching log rows (filtering batch_id, optional epoch, optional SERIAL_ID > P)
            let in_bucket = |r: &LogEntry| {
                req.key_bucket
                    .is_none_or(|(b, n)| key_bucket_of(&r.key, n) == b)
            };
            let filtered: Vec<LogEntry> = tbl
                .log
                .iter()
                .filter(|r| {
                    r.batch_id >= req.batch_id_from
                        && r.batch_id <= req.batch_id_to
                        && req.epoch_filter.is_none_or(|e| r.epoch == e)
                        && req.min_serial_exclusive.is_none_or(|p| r.serial_id > p)
                })
                .cloned()
                .collect();

            if filtered.is_empty() {
                return Ok(ApplyReceipt { rows_applied: 0 });
            }

            // Stage 0 Spike 3 quirk: if a swap happened while INSERT ... SELECT to Live was in flight,
            // the rows land in the swapped-out OLD table (now `shadow`) instead of the new `Live`!
            let effective_target = if req.target == RawTarget::Live
                && self.live_generation.load(Ordering::SeqCst) != start_gen
            {
                self.misrouted_applies_during_swap
                    .fetch_add(1, Ordering::SeqCst);
                RawTarget::Shadow
            } else {
                req.target
            };

            let target_map = match effective_target {
                RawTarget::Live => &mut tbl.live,
                RawTarget::Shadow => tbl.shadow.as_mut().ok_or(Error::NotFound)?,
            };

            // Pass 1: I / U / D — deduplicate per composite UK picking highest seq (schema.md 3.1).
            // A time-capture `B` row (it carries a `cdc_rowid`) is a tombstone candidate for its
            // (old) key at its own seq: a same-key `U` has the higher sub-order and wins, a key
            // change leaves the old key deleted (docs/cdc-time-capture.md section 2).
            let mut winners: BTreeMap<RowKey, &LogEntry> = BTreeMap::new();
            for row in filtered.iter().filter(|r| {
                in_bucket(r)
                    && (matches!(r.op, CdcOp::Insert | CdcOp::Update | CdcOp::Delete)
                        || (r.op == CdcOp::BeforeUpdate && r.cdc_rowid.is_some()))
            }) {
                match winners.get(&row.key) {
                    Some(prev) if row.seq < prev.seq => {}
                    _ => {
                        winners.insert(row.key.clone(), row);
                    }
                }
            }

            let mut applied = 0u64;
            for row in winners.values() {
                let deleted = matches!(row.op, CdcOp::Delete | CdcOp::BeforeUpdate);
                FakeDoris::upsert_mow(target_map, raw_from_log(row, deleted));
                applied += 1;
            }

            // Pass 2: B/U join for key-changing updates — B carries the OLD key, which gets
            // tombstoned when it differs from the U key of the same (epoch, serial_id)
            let mut b_by_serial: HashMap<(u32, u64), &LogEntry> = HashMap::new();
            let mut u_by_serial: HashMap<(u32, u64), &LogEntry> = HashMap::new();
            for row in filtered.iter().filter(|r| r.cdc_rowid.is_none()) {
                match row.op {
                    CdcOp::BeforeUpdate => {
                        b_by_serial.entry((row.epoch, row.serial_id)).or_insert(row);
                    }
                    CdcOp::Update => {
                        u_by_serial.entry((row.epoch, row.serial_id)).or_insert(row);
                    }
                    _ => {}
                }
            }
            for ((epoch, serial_id), b_row) in b_by_serial {
                if let Some(u_row) = u_by_serial.get(&(epoch, serial_id))
                    && b_row.key != u_row.key
                    && in_bucket(b_row)
                {
                    FakeDoris::upsert_mow(target_map, raw_from_log(b_row, true));
                    applied += 1;
                }
            }

            Ok(ApplyReceipt {
                rows_applied: applied,
            })
        })();

        if req.target == RawTarget::Live {
            self.in_flight_live_writes.fetch_sub(1, Ordering::SeqCst);
        }
        res
    }
}

/// Key bucket of `key` among `buckets` for [`ApplyRequest::key_bucket`] in the fake (any
/// stable partition of the key space works; Doris uses `murmur_hash3_32`).
pub fn key_bucket_of(key: &crate::row::RowKey, buckets: u32) -> u32 {
    let text = format!("{key:?}");
    let mut h: u32 = 0x811c_9dc5;
    for b in text.bytes() {
        h = (h ^ u32::from(b)).wrapping_mul(0x0100_0193);
    }
    h % buckets.max(1)
}

#[async_trait]
impl RawWriter for FakeDoris {
    async fn write_raw(&self, batch: &RawWriteBatch) -> Result<u64> {
        let rows = decode_raw(batch)?;
        let start_gen = self.live_generation.load(Ordering::SeqCst);
        if batch.target == RawTarget::Live {
            self.in_flight_live_writes.fetch_add(1, Ordering::SeqCst);
            self.maybe_pause_in_flight().await;
        }

        let res = (|| {
            // Stage 0 Spike 3 quirk: Stream Load in flight during a swap returns VISIBLE/Ok
            // while its rows are SILENTLY LOST (present in neither live nor shadow)!
            if batch.target == RawTarget::Live
                && self.live_generation.load(Ordering::SeqCst) != start_gen
            {
                self.lost_writes_during_swap
                    .fetch_add(rows.len(), Ordering::SeqCst);
                return Ok(rows.len() as u64);
            }

            let mut g = self.tables.lock().unwrap();
            let tbl = g.entry(batch.table.clone()).or_default();
            tbl.bind(&batch.schema)?;
            let target_map = match batch.target {
                RawTarget::Live => &mut tbl.live,
                RawTarget::Shadow => tbl.shadow.as_mut().ok_or(Error::NotFound)?,
            };
            let n = rows.len() as u64;
            for r in rows {
                FakeDoris::upsert_mow(target_map, r);
            }
            Ok(n)
        })();

        if batch.target == RawTarget::Live {
            self.in_flight_live_writes.fetch_sub(1, Ordering::SeqCst);
        }
        res
    }
}

#[async_trait]
impl SwapTarget for FakeDoris {
    async fn prepare_shadow(&self, table: &str) -> Result<()> {
        let mut g = self.tables.lock().unwrap();
        let tbl = g.entry(table.to_string()).or_default();
        tbl.shadow = Some(BTreeMap::new());
        tbl.shadow_marker = None;
        tbl.shadow_restore_of = None;
        tbl.shadow_job = None;
        self.shadows_prepared.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }

    async fn prepare_shadow_for_job(
        &self,
        table: &str,
        keep: Option<&str>,
        generation: &str,
    ) -> Result<bool> {
        {
            let g = self.tables.lock().unwrap();
            if let Some(keep) = keep
                && let Some(tbl) = g.get(table)
                && tbl.shadow.is_some()
                && tbl.shadow_job.as_deref() == Some(keep)
            {
                return Ok(true);
            }
        }
        self.prepare_shadow(table).await?;
        let mut g = self.tables.lock().unwrap();
        g.entry(table.to_string()).or_default().shadow_job = Some(generation.to_string());
        Ok(false)
    }

    async fn count_rows(&self, table: &str, target: RawTarget) -> Result<u64> {
        let g = self.tables.lock().unwrap();
        let Some(tbl) = g.get(table) else {
            return Ok(0);
        };
        let map = match target {
            RawTarget::Live => &tbl.live,
            RawTarget::Shadow => tbl.shadow.as_ref().ok_or(Error::NotFound)?,
        };
        Ok(map.values().filter(|r| !r.is_deleted).count() as u64)
    }

    async fn swap_shadow(&self, table: &str) -> Result<SwapReceipt> {
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |d| d.as_millis() as u64);
        self.swap_shadow_at(table, now).await
    }

    async fn swap_shadow_at(&self, table: &str, swapped_at_ms: u64) -> Result<SwapReceipt> {
        if self.in_flight_live_writes.load(Ordering::SeqCst) > 0 {
            self.unsynchronized_swaps.fetch_add(1, Ordering::SeqCst);
        }
        self.live_generation.fetch_add(1, Ordering::SeqCst);

        let mut g = self.tables.lock().unwrap();
        let tbl = g.get_mut(table).ok_or(Error::NotFound)?;
        let Some(mut shadow_map) = tbl.shadow.take() else {
            return Err(Error::NotFound);
        };
        std::mem::swap(&mut tbl.live, &mut shadow_map);
        let live_rows = tbl.live.values().filter(|r| !r.is_deleted).count() as u64;
        let backup_rows = shadow_map.values().filter(|r| !r.is_deleted).count() as u64;
        tbl.shadow = Some(shadow_map);
        tbl.shadow_job = None;
        tbl.shadow_marker = Some(ShadowMarker {
            retention: BackupRetention {
                table: table.to_string(),
                swapped_at_ms,
                retain_until_ms: swapped_at_ms.saturating_add(FAKE_BACKUP_RETENTION_MS),
            },
            prepared: true,
        });
        tbl.shadow_restore_of = None;
        self.swaps_committed.fetch_add(1, Ordering::SeqCst);
        Ok(SwapReceipt {
            table: table.to_string(),
            live_rows_after_swap: live_rows,
            backup_rows_in_shadow: backup_rows,
        })
    }

    async fn drop_shadow(&self, table: &str) -> Result<()> {
        let mut g = self.tables.lock().unwrap();
        if let Some(tbl) = g.get_mut(table) {
            tbl.shadow = None;
            tbl.shadow_marker = None;
            tbl.shadow_job = None;
            tbl.shadow_restore_of = None;
        }
        Ok(())
    }

    async fn restore_backup(&self, req: &RestoreSwap) -> Result<SwapReceipt> {
        if self.in_flight_live_writes.load(Ordering::SeqCst) > 0 {
            self.unsynchronized_swaps.fetch_add(1, Ordering::SeqCst);
        }
        let mut g = self.tables.lock().unwrap();
        let tbl = g.get_mut(&req.table).ok_or(Error::NotFound)?;
        let marker = tbl
            .shadow
            .as_ref()
            .and(tbl.shadow_marker.as_ref())
            .ok_or(Error::NotFound)?;
        let done = tbl.shadow_restore_of == Some(req.of_swapped_at_ms)
            && marker.retention.swapped_at_ms == req.restored_at_ms;
        if !done {
            if marker.retention.table != req.table
                || marker.retention.swapped_at_ms != req.of_swapped_at_ms
                || tbl.shadow_restore_of.is_some()
            {
                return Err(Error::NotFound);
            }
            self.live_generation.fetch_add(1, Ordering::SeqCst);
            let mut shadow_map = tbl.shadow.take().ok_or(Error::NotFound)?;
            std::mem::swap(&mut tbl.live, &mut shadow_map);
            tbl.shadow = Some(shadow_map);
            tbl.shadow_job = None;
            tbl.shadow_marker = Some(ShadowMarker {
                retention: BackupRetention {
                    table: req.table.clone(),
                    swapped_at_ms: req.restored_at_ms,
                    retain_until_ms: req.restored_at_ms.saturating_add(req.retention_ms),
                },
                prepared: false,
            });
            tbl.shadow_restore_of = Some(req.of_swapped_at_ms);
            self.swaps_committed.fetch_add(1, Ordering::SeqCst);
        }
        let count = |m: &BTreeMap<RowKey, FakeRawRow>| m.values().filter(|r| !r.is_deleted).count();
        Ok(SwapReceipt {
            table: req.table.clone(),
            live_rows_after_swap: count(&tbl.live) as u64,
            backup_rows_in_shadow: tbl.shadow.as_ref().map_or(0, count) as u64,
        })
    }

    async fn shadow_marker(&self, table: &str) -> Result<Option<ShadowMarker>> {
        let g = self.tables.lock().unwrap();
        Ok(g.get(table)
            .filter(|t| t.shadow.is_some())
            .and_then(|t| t.shadow_marker.clone()))
    }
}
