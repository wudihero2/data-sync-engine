//! In-memory key sides with statement and scan counters (Tier 0 tests).
//!
//! [`FakeRaw`] keeps the Doris sequence-column rule: a written row replaces the stored one
//! only when its `seq` is at least the stored `seq`.

use super::{
    Cuts, DeleteStamp, KeyRange, KeyRawSide, KeyReconSpec, KeySourceSide, KeyVal, RangeFp, RawKey,
    SOFT_DELETE_BATCH, key_hash,
};
use async_trait::async_trait;
use dse_core::{Error, Result};
use dse_engine::write_gate::WriteGuard;
use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::sync::{Arc, Mutex};

type Key = super::Key;

/// Statements, rows returned and rows scanned by one fake side.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SideCounters {
    pub statements: u64,
    pub rows_returned: u64,
    pub rows_scanned: u64,
    /// Per fingerprint statement: rows of the range it scanned (shrinks level by level).
    pub fingerprint_scans: Vec<u64>,
}

fn fingerprint(
    spec: &KeyReconSpec,
    keys: &[&Key],
    range: &KeyRange,
    bounds: &[KeyVal],
) -> Vec<RangeFp> {
    let subs = range.split(bounds);
    let mut out = vec![RangeFp::default(); subs.len()];
    for k in keys {
        // The first sub-range whose upper bound is above the key (the SQL `CASE` order).
        let i = bounds
            .iter()
            .position(|b| &k[0] < b)
            .unwrap_or(bounds.len());
        out[i].count += 1;
        out[i].hash_sum += u128::from(key_hash(spec, k));
    }
    out
}

/// The Oracle table's key set.
#[derive(Clone)]
pub struct FakeSource {
    spec: KeyReconSpec,
    pub keys: Arc<Mutex<BTreeSet<Key>>>,
    pub counters: Arc<Mutex<SideCounters>>,
}

impl FakeSource {
    pub fn new(spec: &KeyReconSpec, keys: impl IntoIterator<Item = Key>) -> Self {
        Self {
            spec: spec.clone(),
            keys: Arc::new(Mutex::new(keys.into_iter().collect())),
            counters: Arc::default(),
        }
    }

    pub fn delete(&self, key: &Key) {
        self.keys.lock().unwrap().remove(key);
    }

    pub fn insert(&self, key: Key) {
        self.keys.lock().unwrap().insert(key);
    }

    pub fn counters(&self) -> SideCounters {
        self.counters.lock().unwrap().clone()
    }
}

#[async_trait]
impl KeySourceSide for FakeSource {
    async fn fingerprints(&self, range: &KeyRange, bounds: &[KeyVal]) -> Result<Vec<RangeFp>> {
        let keys = self.keys.lock().unwrap();
        let in_range: Vec<&Key> = keys.iter().filter(|k| range.contains(&k[0])).collect();
        let fps = fingerprint(&self.spec, &in_range, range, bounds);
        let mut c = self.counters.lock().unwrap();
        c.statements += 1;
        c.rows_scanned += in_range.len() as u64;
        c.fingerprint_scans.push(in_range.len() as u64);
        c.rows_returned += fps.iter().filter(|f| f.count > 0).count() as u64;
        Ok(fps)
    }

    async fn keys(&self, range: &KeyRange, limit: usize) -> Result<Vec<Key>> {
        let keys = self.keys.lock().unwrap();
        let out: Vec<Key> = keys
            .iter()
            .filter(|k| range.contains(&k[0]))
            .take(limit + 1)
            .cloned()
            .collect();
        let mut c = self.counters.lock().unwrap();
        c.statements += 1;
        c.rows_scanned += out.len() as u64;
        c.rows_returned += out.len() as u64;
        Ok(out)
    }

    async fn existing(&self, keys: &[Key]) -> Result<HashSet<Key>> {
        let set = self.keys.lock().unwrap();
        let out: HashSet<Key> = keys.iter().filter(|k| set.contains(*k)).cloned().collect();
        let mut c = self.counters.lock().unwrap();
        c.statements += keys.len().div_ceil(256) as u64;
        c.rows_returned += out.len() as u64;
        Ok(out)
    }
}

/// One stored `raw` row.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FakeRawRow {
    pub seq: i128,
    pub deleted: bool,
    pub deleted_at_us: Option<i64>,
    pub mode: String,
    /// Stands for the source value columns (copied by a soft delete).
    pub value: String,
}

type Hook = Box<dyn FnOnce(&mut BTreeMap<Key, FakeRawRow>) + Send>;

/// Doris `raw`.
#[derive(Clone)]
pub struct FakeRaw {
    spec: KeyReconSpec,
    pub rows: Arc<Mutex<BTreeMap<Key, FakeRawRow>>>,
    pub counters: Arc<Mutex<SideCounters>>,
    /// Runs inside the next `soft_delete`, before it reads the stored rows (a concurrent write).
    before_delete: Arc<Mutex<Option<Hook>>>,
}

impl FakeRaw {
    pub fn new(spec: &KeyReconSpec, keys: impl IntoIterator<Item = (Key, i128)>) -> Self {
        let rows = keys
            .into_iter()
            .map(|(k, seq)| {
                (
                    k,
                    FakeRawRow {
                        seq,
                        deleted: false,
                        deleted_at_us: None,
                        mode: "batch_incr".into(),
                        value: "v".into(),
                    },
                )
            })
            .collect();
        Self {
            spec: spec.clone(),
            rows: Arc::new(Mutex::new(rows)),
            counters: Arc::default(),
            before_delete: Arc::default(),
        }
    }

    /// A `batch_incr` write with the sequence-column rule (replaces only with `seq >=` stored).
    pub fn incr_upsert(&self, key: Key, seq: i128, value: &str) {
        upsert(&mut self.rows.lock().unwrap(), key, seq, value);
    }

    pub fn set_before_delete(&self, hook: Hook) {
        *self.before_delete.lock().unwrap() = Some(hook);
    }

    pub fn row(&self, key: &Key) -> Option<FakeRawRow> {
        self.rows.lock().unwrap().get(key).cloned()
    }

    pub fn live_keys(&self) -> BTreeSet<Key> {
        self.rows
            .lock()
            .unwrap()
            .iter()
            .filter(|(_, r)| !r.deleted)
            .map(|(k, _)| k.clone())
            .collect()
    }

    pub fn counters(&self) -> SideCounters {
        self.counters.lock().unwrap().clone()
    }
}

/// Doris sequence column: the stored row is replaced only by a `seq` at least as high.
pub fn upsert(rows: &mut BTreeMap<Key, FakeRawRow>, key: Key, seq: i128, value: &str) {
    let new = FakeRawRow {
        seq,
        deleted: false,
        deleted_at_us: None,
        mode: "batch_incr".into(),
        value: value.into(),
    };
    match rows.get(&key) {
        Some(old) if old.seq > seq => {}
        _ => {
            rows.insert(key, new);
        }
    }
}

#[async_trait]
impl KeyRawSide for FakeRaw {
    async fn live_count(&self) -> Result<u64> {
        let rows = self.rows.lock().unwrap();
        let n = rows.values().filter(|r| !r.deleted).count() as u64;
        let mut c = self.counters.lock().unwrap();
        c.statements += 1;
        c.rows_scanned += rows.len() as u64;
        c.rows_returned += 1;
        Ok(n)
    }

    async fn boundaries(
        &self,
        range: &KeyRange,
        parts: usize,
        _est_rows: Option<u64>,
    ) -> Result<Cuts> {
        let rows = self.rows.lock().unwrap();
        let lead: Vec<&KeyVal> = rows
            .iter()
            .filter(|(k, r)| !r.deleted && range.contains(&k[0]))
            .map(|(k, _)| &k[0])
            .collect();
        // NTILE(parts) over the sorted leading values; the first value of groups 2..parts.
        let n = lead.len();
        let parts = parts.max(1);
        let mut out = Vec::new();
        if n > 0 {
            let (base, extra) = (n / parts, n % parts);
            let mut start = 0usize;
            for g in 0..parts.min(n) {
                let size = base + usize::from(g < extra);
                if g > 0 {
                    out.push(lead[start].clone());
                }
                start += size;
            }
        }
        out.dedup();
        let mut c = self.counters.lock().unwrap();
        c.statements += 1;
        c.rows_scanned += n as u64;
        c.rows_returned += out.len() as u64 + u64::from(n > 0);
        Ok(Cuts {
            values: out,
            statements: 1,
        })
    }

    async fn fingerprints(&self, range: &KeyRange, bounds: &[KeyVal]) -> Result<Vec<RangeFp>> {
        let rows = self.rows.lock().unwrap();
        let in_range: Vec<&Key> = rows
            .iter()
            .filter(|(k, r)| !r.deleted && range.contains(&k[0]))
            .map(|(k, _)| k)
            .collect();
        let fps = fingerprint(&self.spec, &in_range, range, bounds);
        let mut c = self.counters.lock().unwrap();
        c.statements += 1;
        c.rows_scanned += in_range.len() as u64;
        c.fingerprint_scans.push(in_range.len() as u64);
        c.rows_returned += fps.iter().filter(|f| f.count > 0).count() as u64;
        Ok(fps)
    }

    async fn keys(&self, range: &KeyRange, limit: usize) -> Result<Vec<RawKey>> {
        let rows = self.rows.lock().unwrap();
        let out: Vec<RawKey> = rows
            .iter()
            .filter(|(k, r)| !r.deleted && range.contains(&k[0]))
            .take(limit + 1)
            .map(|(k, r)| RawKey {
                key: k.clone(),
                seq: r.seq,
            })
            .collect();
        let mut c = self.counters.lock().unwrap();
        c.statements += 1;
        c.rows_scanned += out.len() as u64;
        c.rows_returned += out.len() as u64;
        Ok(out)
    }

    async fn soft_delete(
        &self,
        rows: &[RawKey],
        stamp: &DeleteStamp,
        guard: &WriteGuard,
    ) -> Result<u64> {
        if rows.len() > SOFT_DELETE_BATCH {
            return Err(Error::InvalidInput("soft delete batch too large".into()));
        }
        let hook = self.before_delete.lock().unwrap().take();
        let mut stored = self.rows.lock().unwrap();
        if let Some(h) = hook {
            h(&mut stored);
        }
        guard.check()?;
        // INSERT ... SELECT of the matching live rows (key and seq unchanged), seq + 1.
        let mut written = 0u64;
        for r in rows {
            let Some(old) = stored.get(&r.key).cloned() else {
                continue;
            };
            if old.deleted || old.seq != r.seq {
                continue;
            }
            let new = FakeRawRow {
                seq: old.seq + 1,
                deleted: true,
                deleted_at_us: Some(stamp.deleted_at_us),
                mode: "key_repair".into(),
                value: old.value.clone(),
            };
            // Sequence rule: applies because seq + 1 > stored seq.
            stored.insert(r.key.clone(), new);
            written += 1;
        }
        let mut c = self.counters.lock().unwrap();
        c.statements += 1;
        c.rows_returned += written;
        Ok(written)
    }
}
