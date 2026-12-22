//! Append-only object checkpoints. A holder must have an exclusive fencing
//! token per table; concurrent instances using the same token are unsupported
//! on backends without conditional creation. Listing must be strongly consistent.
//!
//! Every object carries a unique `write_id`. When a conditional create fails with
//! `ConditionNotMatch`, the store reads the object back: if it holds this write's `write_id`, an
//! earlier attempt of the same write (retried by the `RetryLayer` after a lost response) already
//! created it and the save succeeded; otherwise another writer owns the key and the save returns
//! [`Error::Conflict`].
use async_trait::async_trait;
use dse_core::{Error, Result, traits::*};
use opendal::{
    Operator,
    layers::{RetryLayer, TimeoutLayer},
};
use std::{
    collections::BTreeMap,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use tokio::sync::Mutex;

pub mod counting;
pub mod meta;
pub use meta::{
    S3ApiTokenStore, S3ApprovalStore, S3AuditStore, S3ConfigStore, S3MetaStore, S3SessionStore,
};

/// Idempotently install the workspace `rustls` `ring` CryptoProvider before building an OpenDAL
/// S3 [`Operator`] with `http-transport-reqwest-rustls-no-provider`.
pub fn install_rustls_crypto_provider() {
    #[allow(deprecated)]
    let _ = rustls::crypto::ring::default_provider().install_default();
}

/// Retries per request: OpenDAL's exponential backoff (1 s, 2 s, 4 s; at most 3 retries, so 4
/// attempts) with jitter, so many tables or pods failing together during an outage do not
/// retry in lockstep. See "Backend load budgets" in `docs/testing.md`.
pub(crate) fn retry_layer() -> RetryLayer {
    RetryLayer::new().with_jitter()
}

#[derive(Clone)]
pub struct S3StateStore {
    op: Operator,
    sequences: Arc<Mutex<BTreeMap<(String, u64), u64>>>,
    /// Per-table view of the checkpoint objects, kept current by this store's own saves so a
    /// save needs no LIST. Only used on backends with conditional create (see `save_one`).
    listings: Arc<Mutex<BTreeMap<String, Listing>>>,
    keep: usize,
}
type Objects = Vec<(u64, u64, String)>;
#[derive(Default)]
struct Listing {
    objects: Objects,
    saves_since_list: u32,
}
/// Saves between two real LISTs of one table. The LIST also picks up objects other writers
/// created (a takeover's old/new owner) so retention still covers them.
const RELIST_EVERY_SAVES: u32 = 256;
/// A process-unique, restart-unique id for one checkpoint write.
fn new_write_id() -> String {
    static COUNTER: AtomicU64 = AtomicU64::new(0);
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    format!(
        "{}-{nanos}-{}",
        std::process::id(),
        COUNTER.fetch_add(1, Ordering::Relaxed)
    )
}
fn backend(e: impl std::fmt::Display) -> Error {
    Error::Backend(e.to_string())
}
fn prefix(table: &str) -> Result<String> {
    if table.is_empty()
        || !table
            .bytes()
            .all(|c| c.is_ascii_alphanumeric() || b"_-.".contains(&c))
        || table == "."
        || table == ".."
    {
        return Err(Error::InvalidInput(
            "table must be a nonempty safe path component".into(),
        ));
    }
    Ok(format!("checkpoints/{table}/"))
}
impl S3StateStore {
    /// Retain ten objects by default. GC is explicit so callers can schedule it.
    pub fn new(op: Operator) -> Self {
        Self {
            op: op
                .layer(TimeoutLayer::new().with_timeout(Duration::from_secs(30)))
                .layer(retry_layer()),
            sequences: Arc::new(Mutex::new(BTreeMap::new())),
            listings: Arc::new(Mutex::new(BTreeMap::new())),
            keep: 10,
        }
    }
    pub fn with_retention(mut self, keep: usize) -> Result<Self> {
        if keep == 0 {
            return Err(Error::InvalidInput("retention must be positive".into()));
        }
        self.keep = keep;
        Ok(self)
    }
    async fn objects(&self, table: &str) -> Result<Vec<(u64, u64, String)>> {
        let p = prefix(table)?;
        let mut objects = Vec::new();
        for entry in self.op.list(&p).await.map_err(backend)? {
            let Some(name) = entry
                .path()
                .strip_prefix(&p)
                .and_then(|n| n.strip_suffix(".json"))
            else {
                continue;
            };
            if name.len() != 41 || !name.is_ascii() || name.as_bytes()[20] != b'-' {
                continue;
            }
            if let (Ok(token), Ok(seq)) = (name[..20].parse::<u64>(), name[21..].parse::<u64>()) {
                objects.push((token, seq, entry.path().into()));
            }
        }
        objects.sort();
        Ok(objects)
    }
    async fn save_one(&self, c: &Checkpoint) -> Result<()> {
        let p = prefix(&c.table)?;
        let mut sequences = self.sequences.lock().await;
        let conditional = self.op.info().capability().write_with_if_not_exists();
        let mut listings = self.listings.lock().await;
        // Without conditional create a stale view could overwrite another writer's object, so
        // those backends keep one LIST per save. With it, a stale sequence collides on
        // `create_new` (Conflict) and the view is dropped, so the retry re-lists.
        let cached = conditional
            .then(|| listings.get_mut(&c.table))
            .flatten()
            .filter(|l| l.saves_since_list < RELIST_EVERY_SAVES);
        let snapshot = match cached {
            Some(l) => {
                l.saves_since_list += 1;
                l.objects.clone()
            }
            None => self.objects(&c.table).await?,
        };
        let disk = snapshot
            .iter()
            .filter(|(t, _, _)| *t == c.token)
            .map(|(_, s, _)| *s)
            .max()
            .unwrap_or(0);
        let seq = sequences
            .get(&(c.table.clone(), c.token))
            .copied()
            .unwrap_or(0)
            .max(disk)
            .checked_add(1)
            .ok_or(Error::Overflow)?;
        sequences.insert((c.table.clone(), c.token), seq);
        let path = format!("{p}{:020}-{seq:020}.json", c.token);
        let write_id = new_write_id();
        let bytes = serde_json::to_vec(&serde_json::json!({
            "table": c.table,
            "token": c.token,
            "state": c.state,
            "write_id": write_id,
        }))
        .map_err(backend)?;
        if conditional {
            if let Err(e) = self.create_new(&path, bytes, &write_id).await {
                listings.remove(&c.table);
                return Err(e);
            }
        } else {
            self.op.write(&path, bytes).await.map_err(backend)?;
        }
        let mut objects = snapshot;
        let deleted = self.prune(&objects).await;
        objects.drain(..deleted);
        if conditional {
            let fresh = !listings.contains_key(&c.table);
            let entry = listings.entry(c.table.clone()).or_default();
            if fresh || entry.saves_since_list >= RELIST_EVERY_SAVES {
                entry.saves_since_list = 0;
            }
            if !objects.iter().any(|(_, _, p)| *p == path) {
                objects.push((c.token, seq, path));
                objects.sort();
            }
            entry.objects = objects;
        }
        Ok(())
    }
    /// Retention on save, since no caller schedules [`Self::gc`]: once this save landed, delete
    /// the oldest objects of the pre-write listing so that `keep - 1` of them remain, i.e. `keep`
    /// objects with the new one. Two writers saving from the same listing (old and new owner
    /// around a takeover) delete the same keys and leave at most `keep + 1`. Same safety argument
    /// as `gc`: only keys below the snapshot's retained suffix go, never its maximum (a stale
    /// writer's new object may sort below it), and `load` re-lists on `NotFound`. A failed delete
    /// leaves an extra object for the next save and does not fail this one.
    ///
    /// The snapshot is the listing from the last real LIST plus this store's own saves since.
    /// Objects other writers added in between are not in it and are never deleted by it; the
    /// periodic re-LIST brings them under retention. Returns how many leading entries went.
    async fn prune(&self, snapshot: &[(u64, u64, String)]) -> usize {
        let count = (snapshot.len() + 1)
            .saturating_sub(self.keep)
            .min(snapshot.len().saturating_sub(1));
        let mut deleted = 0;
        for (_, _, path) in snapshot.iter().take(count) {
            if self.op.delete(path).await.is_err() {
                break;
            }
            deleted += 1;
        }
        deleted
    }
    /// Conditionally create `path`. `ConditionNotMatch` is success when the existing object is
    /// this write's own (an earlier attempt landed but its response was lost) and `Conflict`
    /// when another writer created it.
    async fn create_new(&self, path: &str, bytes: Vec<u8>, write_id: &str) -> Result<()> {
        match self.op.write_with(path, bytes).if_not_exists(true).await {
            Ok(_) => Ok(()),
            Err(e) if e.kind() == opendal::ErrorKind::ConditionNotMatch => {
                let existing = self.op.read(path).await.map_err(backend)?;
                let v: serde_json::Value =
                    serde_json::from_slice(&existing.to_vec()).map_err(backend)?;
                if v["write_id"].as_str() == Some(write_id) {
                    Ok(())
                } else {
                    Err(Error::Conflict)
                }
            }
            Err(e) => Err(backend(e)),
        }
    }
    /// Delete only objects below the retained suffix of this listing snapshot.
    /// Concurrent writers add greater keys; this collector never deletes its
    /// snapshot maximum. Multiple collectors are safe because deletes are idempotent.
    pub async fn gc(&self, table: &str) -> Result<usize> {
        let objects = self.objects(table).await?;
        let count = objects.len().saturating_sub(self.keep);
        for (_, _, path) in objects.into_iter().take(count) {
            self.op.delete(&path).await.map_err(backend)?;
        }
        Ok(count)
    }
}
#[async_trait]
impl StateStore for S3StateStore {
    fn guarantees(&self) -> StateStoreGuarantees {
        StateStoreGuarantees {
            reject_stale_writes: false,
            atomic_batch: false,
        }
    }
    async fn load(&self, table: &str) -> Result<Option<Checkpoint>> {
        // A concurrent GC can remove a listed candidate only when a newer one
        // exists. Re-list on NotFound rather than returning an older checkpoint.
        for _ in 0..8 {
            let Some((token, _, path)) = self.objects(table).await?.pop() else {
                return Ok(None);
            };
            match self.op.read(&path).await {
                Ok(bytes) => {
                    let v: serde_json::Value =
                        serde_json::from_slice(&bytes.to_vec()).map_err(backend)?;
                    if v["table"] != table || v["token"].as_u64() != Some(token) {
                        return Err(Error::Backend("checkpoint metadata mismatch".into()));
                    }
                    return Ok(Some(Checkpoint {
                        table: table.into(),
                        token,
                        state: v["state"].clone(),
                    }));
                }
                Err(e) if e.kind() == opendal::ErrorKind::NotFound => continue,
                Err(e) => return Err(backend(e)),
            }
        }
        Err(Error::Backend(
            "checkpoint changed repeatedly during load".into(),
        ))
    }
    async fn save_batch(&self, updates: &[Checkpoint]) -> Result<()> {
        let report = self.save_batch_report(updates).await;
        for item in report {
            item.result?;
        }
        Ok(())
    }
    async fn save_batch_report(&self, updates: &[Checkpoint]) -> Vec<TableSaveResult> {
        let mut results = Vec::new();
        for c in updates {
            results.push(TableSaveResult {
                table: c.table.clone(),
                result: self.save_one(c).await,
            });
        }
        results
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use opendal::services;

    fn object(write_id: &str) -> Vec<u8> {
        serde_json::to_vec(&serde_json::json!({
            "table": "t", "token": 1, "state": 1, "write_id": write_id,
        }))
        .unwrap()
    }

    /// The retry of a create whose first attempt landed finds its own object: success. A
    /// different writer's object at the same key is a Conflict, not a Backend error.
    #[tokio::test]
    async fn retried_create_that_already_landed_succeeds_and_a_foreign_one_conflicts() {
        let op = Operator::new(services::Memory::default()).unwrap();
        let store = S3StateStore::new(op.clone());
        let path = "checkpoints/t/00000000000000000001-00000000000000000001.json";
        // First attempt reached the backend; only its response was lost.
        op.write(path, object("mine")).await.unwrap();
        store
            .create_new(path, object("mine"), "mine")
            .await
            .unwrap();
        assert!(matches!(
            store.create_new(path, object("theirs"), "theirs").await,
            Err(Error::Conflict)
        ));
    }

    #[test]
    fn write_ids_are_unique() {
        assert_ne!(new_write_id(), new_write_id());
    }
}
