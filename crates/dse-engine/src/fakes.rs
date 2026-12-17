//! High-fidelity in-memory fakes for deterministic testing and simulation:
//! - [`FakeOracle`]: transactional source + CDC table with out-of-order commits, long transactions,
//!   rollbacks, UK-changing updates (`B` + `U` sharing `SERIAL_ID`), RAC sequence jumps,
//!   standby mirroring (`MFGA -> MFGB`), and full [`EngineSource`] + [`dse_core::traits::Source`] support.
//! - [`FakeDoris`]: at-least-once `log` table, MOW sequence-column `raw` + `shadow` tables,
//!   exact Stage 0 Spike 3 swap quirk (silent loss of in-flight Stream Load / misrouted in-flight
//!   `INSERT ... SELECT` if swapped without `WriteGate`), and configurable OOM (`MEM_LIMIT_EXCEEDED`)
//!   fault injection.

use crate::arrow_util::{
    DecodedCdcRow, DecodedDataRow, encode_cdc_batch, encode_data_batch,
};
use crate::traits::{
    ApplyReceipt, ApplyRequest, CdcOp, EngineSource, LogBatch, LogRow, LogSink, LogWriteReceipt,
    OOM_ERROR_TAG, RawApplier, RawTarget, RawWriteBatch, RawWriter, SwapReceipt, SwapTarget,
};
use async_trait::async_trait;
use dse_coord_local::Clock;
use dse_core::chunking::{Chunk, from_samples};
use dse_core::traits::{Source, SourceCapabilities};
use dse_core::{Error, RecordBatch, Result, Split, SplitPayload};
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use tokio::sync::Notify;

// ===========================================================================
// FakeOracle
// ===========================================================================

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OracleRow {
    pub uk: String,
    pub value: i64,
    pub updated_at_ms: i64,
    pub source_version: u64,
}

#[derive(Debug, Clone)]
enum TxMutation {
    Upsert(OracleRow),
    Delete(String),
}

#[derive(Debug, Clone)]
struct PendingTx {
    table: String,
    mutations: Vec<TxMutation>,
    cdc_rows: Vec<DecodedCdcRow>,
    /// Row keys locked by this transaction (mimics Oracle row-level locking).
    locked_keys: BTreeSet<String>,
}

#[derive(Debug, Default)]
struct OracleTableState {
    source_rows: BTreeMap<String, OracleRow>,
    cdc_rows: Vec<DecodedCdcRow>,
    next_serial: u64,
    next_version: u64,
    locked_keys: BTreeSet<String>,
}

#[derive(Debug)]
struct FakeOracleInner {
    tables: HashMap<String, OracleTableState>,
    pending_txs: HashMap<u64, PendingTx>,
    next_tx_id: u64,
    default_start_serial: u64,
}

/// In-memory transactional Oracle fake implementing [`EngineSource`] and [`Source`].
pub struct FakeOracle {
    name: String,
    clock: Arc<dyn Clock>,
    inner: Arc<Mutex<FakeOracleInner>>,
    mirrors: Mutex<Vec<Arc<FakeOracle>>>,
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
            })),
            mirrors: Mutex::new(Vec::new()),
        })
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
                dst_g.tables.insert(
                    tname.clone(),
                    OracleTableState {
                        source_rows: st.source_rows.clone(),
                        cdc_rows: Vec::new(),
                        next_serial: standby_start_serial.max(1),
                        next_version: st.next_version,
                        locked_keys: BTreeSet::new(),
                    },
                );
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

    fn ensure_table<'a>(
        tables: &'a mut HashMap<String, OracleTableState>,
        table: &str,
        default_start: u64,
    ) -> &'a mut OracleTableState {
        tables
            .entry(table.to_string())
            .or_insert_with(|| OracleTableState {
                source_rows: BTreeMap::new(),
                cdc_rows: Vec::new(),
                next_serial: default_start,
                next_version: 1,
                locked_keys: BTreeSet::new(),
            })
    }

    /// Begin a new uncommitted transaction on `table`.
    pub fn begin_tx(&self, table: &str) -> u64 {
        let mut g = self.inner.lock().unwrap();
        let start = g.default_start_serial;
        Self::ensure_table(&mut g.tables, table, start);
        let tx_id = g.next_tx_id;
        g.next_tx_id += 1;
        g.pending_txs.insert(
            tx_id,
            PendingTx {
                table: table.to_string(),
                mutations: Vec::new(),
                cdc_rows: Vec::new(),
                locked_keys: BTreeSet::new(),
            },
        );
        tx_id
    }

    /// Buffer an INSERT inside `tx_id`, allocating a CDC `SERIAL_ID` immediately (before commit!).
    /// Returns `Err(Error::Busy)` if another open transaction currently locks `uk`.
    pub fn tx_insert(&self, tx_id: u64, uk: impl Into<String>, value: i64) -> Result<u64> {
        let uk = uk.into();
        let ts = self.now_ms();
        let mut g = self.inner.lock().unwrap();
        let table = g
            .pending_txs
            .get(&tx_id)
            .ok_or(Error::NotFound)?
            .table
            .clone();

        let (serial, row) = {
            let tx_locked = g.pending_txs.get(&tx_id).unwrap().locked_keys.contains(&uk);
            let tbl = g.tables.get_mut(&table).ok_or(Error::NotFound)?;
            if !tx_locked && tbl.locked_keys.contains(&uk) {
                return Err(Error::Busy);
            }
            if !tx_locked && tbl.source_rows.contains_key(&uk) {
                return Err(Error::Conflict);
            }
            tbl.locked_keys.insert(uk.clone());
            let serial = tbl.next_serial;
            tbl.next_serial += 1;
            let ver = tbl.next_version;
            tbl.next_version += 1;
            let row = OracleRow {
                uk: uk.clone(),
                value,
                updated_at_ms: ts,
                source_version: ver,
            };
            (serial, row)
        };

        let tx = g.pending_txs.get_mut(&tx_id).unwrap();
        tx.locked_keys.insert(uk.clone());
        tx.mutations.push(TxMutation::Upsert(row.clone()));
        tx.cdc_rows.push(DecodedCdcRow {
            serial_id: serial,
            op: CdcOp::Insert,
            cdc_created_at_ms: ts,
            uk,
            value: row.value,
            updated_at_ms: ts,
            source_version: row.source_version,
        });
        Ok(serial)
    }

    /// Buffer an UPDATE (optionally changing UK!) inside `tx_id`, allocating ONE `SERIAL_ID`
    /// shared by both the `B` (`:old`) and `U` (`:new`) CDC rows.
    pub fn tx_update(
        &self,
        tx_id: u64,
        old_uk: &str,
        new_uk: impl Into<String>,
        new_value: i64,
    ) -> Result<u64> {
        let new_uk = new_uk.into();
        let ts = self.now_ms();
        let mut g = self.inner.lock().unwrap();
        let table = g
            .pending_txs
            .get(&tx_id)
            .ok_or(Error::NotFound)?
            .table
            .clone();

        // Determine current visible row state (including earlier mutations within the same tx)
        let current_row = {
            let tx = g.pending_txs.get(&tx_id).unwrap();
            let mut cur = g
                .tables
                .get(&table)
                .and_then(|t| t.source_rows.get(old_uk))
                .cloned();
            for m in &tx.mutations {
                match m {
                    TxMutation::Upsert(r) if r.uk == old_uk => cur = Some(r.clone()),
                    TxMutation::Delete(k) if k == old_uk => cur = None,
                    _ => {}
                }
            }
            cur.ok_or(Error::NotFound)?
        };

        let (serial, new_row) = {
            let tx_locked_old = g
                .pending_txs
                .get(&tx_id)
                .unwrap()
                .locked_keys
                .contains(old_uk);
            let tx_locked_new = g
                .pending_txs
                .get(&tx_id)
                .unwrap()
                .locked_keys
                .contains(&new_uk);
            let tbl = g.tables.get_mut(&table).ok_or(Error::NotFound)?;
            if !tx_locked_old && tbl.locked_keys.contains(old_uk) {
                return Err(Error::Busy);
            }
            if new_uk != old_uk {
                if !tx_locked_new && tbl.locked_keys.contains(&new_uk) {
                    return Err(Error::Busy);
                }
                if tbl.source_rows.contains_key(&new_uk) {
                    return Err(Error::Conflict);
                }
            }
            tbl.locked_keys.insert(old_uk.to_string());
            tbl.locked_keys.insert(new_uk.clone());
            let serial = tbl.next_serial;
            tbl.next_serial += 1;
            let ver = tbl.next_version;
            tbl.next_version += 1;
            let new_row = OracleRow {
                uk: new_uk.clone(),
                value: new_value,
                updated_at_ms: ts,
                source_version: ver,
            };
            (serial, new_row)
        };

        let tx = g.pending_txs.get_mut(&tx_id).unwrap();
        tx.locked_keys.insert(old_uk.to_string());
        tx.locked_keys.insert(new_uk.clone());
        if new_uk != old_uk {
            tx.mutations.push(TxMutation::Delete(old_uk.to_string()));
        }
        tx.mutations.push(TxMutation::Upsert(new_row.clone()));

        // Row-level AFTER UPDATE trigger: emits B (:old) and U (:new) with the SAME SERIAL_ID
        tx.cdc_rows.push(DecodedCdcRow {
            serial_id: serial,
            op: CdcOp::BeforeUpdate,
            cdc_created_at_ms: ts,
            uk: current_row.uk.clone(),
            value: current_row.value,
            updated_at_ms: current_row.updated_at_ms,
            source_version: current_row.source_version,
        });
        tx.cdc_rows.push(DecodedCdcRow {
            serial_id: serial,
            op: CdcOp::Update,
            cdc_created_at_ms: ts,
            uk: new_row.uk.clone(),
            value: new_row.value,
            updated_at_ms: ts,
            source_version: new_row.source_version,
        });
        Ok(serial)
    }

    /// Buffer a DELETE inside `tx_id`, allocating a CDC `SERIAL_ID` immediately.
    pub fn tx_delete(&self, tx_id: u64, uk: &str) -> Result<u64> {
        let ts = self.now_ms();
        let mut g = self.inner.lock().unwrap();
        let table = g
            .pending_txs
            .get(&tx_id)
            .ok_or(Error::NotFound)?
            .table
            .clone();

        let current_row = {
            let tx = g.pending_txs.get(&tx_id).unwrap();
            let mut cur = g
                .tables
                .get(&table)
                .and_then(|t| t.source_rows.get(uk))
                .cloned();
            for m in &tx.mutations {
                match m {
                    TxMutation::Upsert(r) if r.uk == uk => cur = Some(r.clone()),
                    TxMutation::Delete(k) if k == uk => cur = None,
                    _ => {}
                }
            }
            cur.ok_or(Error::NotFound)?
        };

        let (serial, del_ver) = {
            let tx_locked = g.pending_txs.get(&tx_id).unwrap().locked_keys.contains(uk);
            let tbl = g.tables.get_mut(&table).ok_or(Error::NotFound)?;
            if !tx_locked && tbl.locked_keys.contains(uk) {
                return Err(Error::Busy);
            }
            tbl.locked_keys.insert(uk.to_string());
            let serial = tbl.next_serial;
            tbl.next_serial += 1;
            let ver = tbl.next_version;
            tbl.next_version += 1;
            (serial, ver)
        };

        let tx = g.pending_txs.get_mut(&tx_id).unwrap();
        tx.locked_keys.insert(uk.to_string());
        tx.mutations.push(TxMutation::Delete(uk.to_string()));
        tx.cdc_rows.push(DecodedCdcRow {
            serial_id: serial,
            op: CdcOp::Delete,
            cdc_created_at_ms: ts,
            uk: current_row.uk,
            value: current_row.value,
            updated_at_ms: ts,
            source_version: del_ver,
        });
        Ok(serial)
    }

    /// Commit `tx_id`, making its source mutations and pre-allocated CDC `SERIAL_ID`s visible,
    /// and mirroring the logical mutations to any attached standby replicas.
    pub fn commit_tx(&self, tx_id: u64) -> Result<()> {
        let tx = {
            let mut g = self.inner.lock().unwrap();
            let tx = g.pending_txs.remove(&tx_id).ok_or(Error::NotFound)?;
            let tbl = g.tables.get_mut(&tx.table).ok_or(Error::NotFound)?;
            for m in &tx.mutations {
                match m {
                    TxMutation::Upsert(r) => {
                        tbl.source_rows.insert(r.uk.clone(), r.clone());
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
            tx
        };

        // Mirror committed logical changes to attached standby replicas (with independent SERIAL_IDs!)
        let mirrors = self.mirrors.lock().unwrap().clone();
        for m in mirrors {
            m.apply_mirrored_commit(&tx.table, &tx.mutations, &tx.cdc_rows);
        }
        Ok(())
    }

    fn apply_mirrored_commit(
        &self,
        table: &str,
        mutations: &[TxMutation],
        src_cdc: &[DecodedCdcRow],
    ) {
        let mut g = self.inner.lock().unwrap();
        let start = g.default_start_serial;
        let tbl = Self::ensure_table(&mut g.tables, table, start);
        for m in mutations {
            match m {
                TxMutation::Upsert(r) => {
                    tbl.next_version = tbl.next_version.max(r.source_version + 1);
                    tbl.source_rows.insert(r.uk.clone(), r.clone());
                }
                TxMutation::Delete(k) => {
                    tbl.source_rows.remove(k);
                }
            }
        }
        // Re-assign independent SERIAL_IDs on the standby (preserving B+U shared SERIAL_ID!)
        let mut serial_map: HashMap<u64, u64> = HashMap::new();
        for r in src_cdc {
            tbl.next_version = tbl.next_version.max(r.source_version + 1);
            let new_serial = *serial_map.entry(r.serial_id).or_insert_with(|| {
                let s = tbl.next_serial;
                tbl.next_serial += 1;
                s
            });
            let mut cloned = r.clone();
            cloned.serial_id = new_serial;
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

    /// Simulate a RAC sequence cache drop (`CACHE 20` lost on node restart).
    pub fn jump_sequence(&self, table: &str, delta: u64) {
        let mut g = self.inner.lock().unwrap();
        let start = g.default_start_serial;
        let tbl = Self::ensure_table(&mut g.tables, table, start);
        tbl.next_serial = tbl.next_serial.saturating_add(delta);
    }

    /// Convenience auto-commit INSERT.
    pub fn insert(&self, table: &str, uk: impl Into<String>, value: i64) -> Result<u64> {
        let tx = self.begin_tx(table);
        let res = self.tx_insert(tx, uk, value);
        match res {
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

    /// Convenience auto-commit UPDATE (supports UK change).
    pub fn update(
        &self,
        table: &str,
        old_uk: &str,
        new_uk: impl Into<String>,
        new_value: i64,
    ) -> Result<u64> {
        let tx = self.begin_tx(table);
        let res = self.tx_update(tx, old_uk, new_uk, new_value);
        match res {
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

    /// Convenience auto-commit DELETE.
    pub fn delete(&self, table: &str, uk: &str) -> Result<u64> {
        let tx = self.begin_tx(table);
        let res = self.tx_delete(tx, uk);
        match res {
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

    /// Current committed source rows for `table` (ground truth).
    pub fn snapshot_table(&self, table: &str) -> BTreeMap<String, OracleRow> {
        self.inner
            .lock()
            .unwrap()
            .tables
            .get(table)
            .map(|t| t.source_rows.clone())
            .unwrap_or_default()
    }

    /// Return keys currently unlocked and present in `table` (helper for simulation generators).
    pub fn unlocked_existing_keys(&self, table: &str) -> Vec<String> {
        self.inner
            .lock()
            .unwrap()
            .tables
            .get(table)
            .map(|t| {
                t.source_rows
                    .keys()
                    .filter(|k| !t.locked_keys.contains(*k))
                    .cloned()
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

        let g = self.inner.lock().unwrap();
        let Some(tbl) = g.tables.get(&split.table) else {
            return Ok(None);
        };

        match &split.payload {
            SplitPayload::Serial { lower, upper } => {
                let mut rows: Vec<DecodedCdcRow> = tbl
                    .cdc_rows
                    .iter()
                    .filter(|r| {
                        lower.is_none_or(|lo| r.serial_id >= lo)
                            && upper.is_none_or(|hi| r.serial_id < hi)
                    })
                    .cloned()
                    .collect();
                rows.sort_by_key(|r| (r.serial_id, r.op.seq_sub_order()));
                if rows.is_empty() {
                    Ok(None)
                } else {
                    Ok(Some(encode_cdc_batch(&rows)?))
                }
            }
            SplitPayload::Holes(ids) => {
                let set: BTreeSet<u64> = ids.iter().copied().collect();
                let mut rows: Vec<DecodedCdcRow> = tbl
                    .cdc_rows
                    .iter()
                    .filter(|r| set.contains(&r.serial_id))
                    .cloned()
                    .collect();
                rows.sort_by_key(|r| (r.serial_id, r.op.seq_sub_order()));
                if rows.is_empty() {
                    Ok(None)
                } else {
                    Ok(Some(encode_cdc_batch(&rows)?))
                }
            }
            SplitPayload::Watermark { lower, upper } => {
                let lo = lower.as_ref().and_then(|v| v.as_i64());
                let hi = upper.as_ref().and_then(|v| v.as_i64());
                let rows: Vec<DecodedDataRow> = tbl
                    .source_rows
                    .values()
                    .filter(|r| {
                        lo.is_none_or(|l| r.updated_at_ms > l)
                            && hi.is_none_or(|h| r.updated_at_ms <= h)
                    })
                    .map(|r| DecodedDataRow {
                        uk: r.uk.clone(),
                        value: r.value,
                        updated_at_ms: r.updated_at_ms,
                        source_version: r.source_version,
                    })
                    .collect();
                if rows.is_empty() {
                    Ok(None)
                } else {
                    Ok(Some(encode_data_batch(&rows)?))
                }
            }
            SplitPayload::Index { lower, upper, .. } => {
                let lo = lower.as_ref().and_then(|v| v.as_str());
                let hi = upper.as_ref().and_then(|v| v.as_str());
                let rows: Vec<DecodedDataRow> = tbl
                    .source_rows
                    .values()
                    .filter(|r| {
                        lo.is_none_or(|l| r.uk.as_str() >= l)
                            && hi.is_none_or(|h| r.uk.as_str() < h)
                    })
                    .map(|r| DecodedDataRow {
                        uk: r.uk.clone(),
                        value: r.value,
                        updated_at_ms: r.updated_at_ms,
                        source_version: r.source_version,
                    })
                    .collect();
                if rows.is_empty() {
                    Ok(None)
                } else {
                    Ok(Some(encode_data_batch(&rows)?))
                }
            }
            SplitPayload::RowId { lower, upper } => {
                let rows: Vec<DecodedDataRow> = tbl
                    .source_rows
                    .values()
                    .filter(|r| {
                        lower.as_deref().is_none_or(|l| r.uk.as_str() >= l)
                            && upper.as_deref().is_none_or(|h| r.uk.as_str() < h)
                    })
                    .map(|r| DecodedDataRow {
                        uk: r.uk.clone(),
                        value: r.value,
                        updated_at_ms: r.updated_at_ms,
                        source_version: r.source_version,
                    })
                    .collect();
                if rows.is_empty() {
                    Ok(None)
                } else {
                    Ok(Some(encode_data_batch(&rows)?))
                }
            }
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
            .and_then(|t| t.cdc_rows.iter().map(|r| r.serial_id).max()))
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
            .map(|r| (r.serial_id, r.cdc_created_at_ms))
            .collect();
        by_serial.sort_by_key(|&(s, _)| s);
        by_serial.dedup_by_key(|x| x.0);

        // Binary search by SERIAL_ID index for first entry with cdc_created_at_ms >= target_time_ms
        let idx = by_serial.partition_point(|&(_, ts)| ts < target_time_ms);
        Ok(by_serial.get(idx).map(|&(s, _)| s))
    }

    async fn max_watermark(&self, table: &str) -> Result<Option<i64>> {
        let g = self.inner.lock().unwrap();
        Ok(g.tables
            .get(table)
            .and_then(|t| t.source_rows.values().map(|r| r.updated_at_ms).max()))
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
                .map(|t| t.source_rows.keys().cloned().collect())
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
            .filter(|r| r.serial_id >= from_serial && r.serial_id <= to_serial)
            .map(|r| (r.serial_id, r.op))
            .collect();
        Ok(distinct.len() as u64)
    }

    fn current_time_ms(&self) -> i64 {
        self.now_ms()
    }
}

// ===========================================================================
// FakeDoris (with MOW sequence column + real Stage 0 Spike 3 swap quirk + OOM)
// ===========================================================================

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FakeRawRow {
    pub uk: String,
    pub value: i64,
    pub updated_at_ms: i64,
    pub seq: i128,
    pub epoch: u32,
    pub src: String,
    pub is_deleted: bool,
    pub source_version: u64,
}

#[derive(Debug, Default)]
struct DorisTableState {
    log: Vec<LogRow>,
    seen_batch_ids: BTreeSet<u64>,
    batch_id_collisions: usize,
    live: BTreeMap<String, FakeRawRow>,
    shadow: Option<BTreeMap<String, FakeRawRow>>,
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
}

impl Default for FakeDoris {
    fn default() -> Self {
        Self::new_inner()
    }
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

    pub fn unsynchronized_swaps(&self) -> usize {
        self.unsynchronized_swaps.load(Ordering::SeqCst)
    }

    pub fn lost_writes_during_swap(&self) -> usize {
        self.lost_writes_during_swap.load(Ordering::SeqCst)
    }

    pub fn misrouted_applies_during_swap(&self) -> usize {
        self.misrouted_applies_during_swap.load(Ordering::SeqCst)
    }

    /// Return user-visible `raw_v` (all live rows with `!is_deleted`).
    pub fn raw_v(&self, table: &str) -> BTreeMap<String, FakeRawRow> {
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

    /// Return all `raw` rows (including soft-deleted rows with `is_deleted = true`).
    pub fn raw_all(&self, table: &str) -> BTreeMap<String, FakeRawRow> {
        self.tables
            .lock()
            .unwrap()
            .get(table)
            .map(|t| t.live.clone())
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

    /// Merge one row using Doris MOW `function_column.sequence_col` semantics:
    /// incoming `__seq >= existing.__seq` wins (equal sequence -> later write wins).
    fn upsert_mow(map: &mut BTreeMap<String, FakeRawRow>, row: FakeRawRow) {
        match map.get(&row.uk) {
            Some(existing) if row.seq < existing.seq => {
                // Stale sequence silently ignored by Doris MOW
            }
            _ => {
                map.insert(row.uk.clone(), row);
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
        if (batch.rows.len() as u64) > max_rows {
            return Err(Error::Backend(format!(
                "{OOM_ERROR_TAG}: batch has {} rows > limit {max_rows}",
                batch.rows.len()
            )));
        }

        let mut g = self.tables.lock().unwrap();
        let tbl = g.entry(batch.table.clone()).or_default();
        if !tbl.seen_batch_ids.insert(batch.batch_id) {
            tbl.batch_id_collisions += 1;
        }
        let written = batch.rows.len() as u64;
        tbl.log.extend(batch.rows.iter().cloned());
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

    async fn batch_ids_since(&self, table: &str, since_ms: i64) -> Result<Vec<u64>> {
        let g = self.tables.lock().unwrap();
        let Some(tbl) = g.get(table) else {
            return Ok(Vec::new());
        };
        let ids: BTreeSet<u64> = tbl
            .log
            .iter()
            .filter(|r| r.cdc_created_at_ms >= since_ms)
            .map(|r| r.batch_id)
            .collect();
        Ok(ids.into_iter().collect())
    }
}

#[async_trait]
impl RawApplier for FakeDoris {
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
            let filtered: Vec<LogRow> = tbl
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

            // Pass 1: I / U / D — deduplicate per UK picking highest __seq (schema.md 3.1)
            let mut winners: BTreeMap<String, LogRow> = BTreeMap::new();
            for row in filtered
                .iter()
                .filter(|r| matches!(r.op, CdcOp::Insert | CdcOp::Update | CdcOp::Delete))
            {
                match winners.get(&row.uk) {
                    Some(prev) if row.seq < prev.seq => {}
                    _ => {
                        winners.insert(row.uk.clone(), row.clone());
                    }
                }
            }

            let mut applied = 0u64;
            for row in winners.values() {
                FakeDoris::upsert_mow(
                    target_map,
                    FakeRawRow {
                        uk: row.uk.clone(),
                        value: row.value,
                        updated_at_ms: row.updated_at_ms,
                        seq: row.seq,
                        epoch: row.epoch,
                        src: row.src.clone(),
                        is_deleted: row.op == CdcOp::Delete,
                        source_version: row.source_version,
                    },
                );
                applied += 1;
            }

            // Pass 2: B/U join for UK-changing updates — deduplicate B and U per (epoch, serial_id)
            let mut b_by_serial: HashMap<(u32, u64), &LogRow> = HashMap::new();
            let mut u_by_serial: HashMap<(u32, u64), &LogRow> = HashMap::new();
            for row in &filtered {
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
                    && b_row.uk != u_row.uk
                {
                    FakeDoris::upsert_mow(
                        target_map,
                        FakeRawRow {
                            uk: b_row.uk.clone(),
                            value: b_row.value,
                            updated_at_ms: b_row.updated_at_ms,
                            seq: b_row.seq,
                            epoch: b_row.epoch,
                            src: b_row.src.clone(),
                            is_deleted: true,
                            source_version: b_row.source_version,
                        },
                    );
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

#[async_trait]
impl RawWriter for FakeDoris {
    async fn write_raw(&self, batch: &RawWriteBatch) -> Result<u64> {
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
                    .fetch_add(batch.rows.len(), Ordering::SeqCst);
                return Ok(batch.rows.len() as u64);
            }

            let mut g = self.tables.lock().unwrap();
            let tbl = g.entry(batch.table.clone()).or_default();
            let target_map = match batch.target {
                RawTarget::Live => &mut tbl.live,
                RawTarget::Shadow => tbl.shadow.as_mut().ok_or(Error::NotFound)?,
            };
            for r in &batch.rows {
                FakeDoris::upsert_mow(
                    target_map,
                    FakeRawRow {
                        uk: r.uk.clone(),
                        value: r.value,
                        updated_at_ms: r.updated_at_ms,
                        seq: r.seq,
                        epoch: r.epoch,
                        src: r.src.clone(),
                        is_deleted: r.is_deleted,
                        source_version: r.source_version,
                    },
                );
            }
            Ok(batch.rows.len() as u64)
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
        Ok(())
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
        }
        Ok(())
    }
}
