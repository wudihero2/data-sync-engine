//! S3 metadata stores (`metaStore.mode=s3`, `auditStore.mode=s3`): [`ConfigStore`] and the
//! console stores (audit, sessions, API tokens, approvals).
//!
//! # Concurrency model
//! The intended writer is a single process: in k8s mode every meta write goes through the leader.
//! Each store also serializes its own writes with an in-process lock. Across processes, the
//! stores use the backend's conditional writes when it has them:
//! - new objects (config entries, audit entries, tokens, approvals) are created with
//!   `If-None-Match: *`, so two writers never both create the same id or key;
//! - read-modify-write updates (config versions, approval transitions, token revoke and
//!   last-used) are written with `If-Match: <etag>`, so a lost race returns `Conflict` or retries
//!   instead of overwriting.
//!
//! Without conditional writes, only one writer is safe. Every object carries a unique write id,
//! so a write whose response was lost and that the retry layer repeats is recognized as this
//! store's own write, not as a conflict.
//!
//! # Layout (relative to the operator root)
//! - `config/e/<key>.json` `{version, value}` and `config/version.json` (global version)
//! - `audit/e/<id:020>.json`, one immutable object per entry, plus the hint `audit/head.json`
//! - `sessions/<token_hash>.json`
//! - `tokens/e/<id:020>.json`, the index `tokens/h/<token_hash>.json`, hint `tokens/head.json`
//! - `approvals/e/<id:020>.json` and hint `approvals/head.json`
//!
//! Keys are percent-encoded. Ids are dense (each new id is the previous maximum plus one,
//! created conditionally), so the audit count is the highest id. A config put writes the entry
//! and then the global version: if the writer dies in between, the change becomes visible to
//! `watch` with the next put.
use crate::{backend, new_write_id};
use async_trait::async_trait;
use chrono::{DateTime, Utc};
use dse_core::console::*;
use dse_core::traits::{ConfigEntry, ConfigStore};
use dse_core::{Error, Result};
use opendal::{ErrorKind, Operator, layers::TimeoutLayer};
use serde::{Serialize, de::DeserializeOwned};
use serde_json::{Value, json};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;
use tokio::sync::Mutex;

/// Parallel object reads for listings.
const READ_CONCURRENCY: usize = 16;
/// Retries of a read-modify-write that lost an `If-Match` race to another writer.
const CAS_RETRIES: usize = 16;

/// Percent-encode everything outside `[A-Za-z0-9_-]`, so any key is one safe path component.
fn enc(key: &str) -> String {
    let mut out = String::with_capacity(key.len());
    for b in key.bytes() {
        if b.is_ascii_alphanumeric() || b == b'_' || b == b'-' {
            out.push(b as char);
        } else {
            out.push_str(&format!("%{b:02X}"));
        }
    }
    out
}

fn to_value<T: Serialize>(v: &T) -> Result<Value> {
    serde_json::to_value(v).map_err(backend)
}

fn from_value<T: DeserializeOwned>(v: Value) -> Result<T> {
    serde_json::from_value(v).map_err(backend)
}

/// Object access with the backend's conditional-write capabilities.
struct Obj {
    op: Operator,
    if_not_exists: bool,
    if_match: bool,
    read_if_match: bool,
    start_after: bool,
}

impl Obj {
    fn new(op: Operator) -> Self {
        let op = op
            .layer(TimeoutLayer::new().with_timeout(Duration::from_secs(30)))
            .layer(crate::retry_layer());
        let cap = op.info().capability();
        Self {
            if_not_exists: cap.write_with_if_not_exists(),
            if_match: cap.write_with_if_match(),
            read_if_match: cap.read_with_if_match(),
            start_after: cap.list_with_start_after(),
            op,
        }
    }

    fn wrap(wid: &str, data: &Value) -> Result<Vec<u8>> {
        serde_json::to_vec(&json!({ "_wid": wid, "data": data })).map_err(backend)
    }

    fn unwrap_obj(bytes: &[u8]) -> Result<(Value, Option<String>)> {
        let mut v: Value = serde_json::from_slice(bytes).map_err(backend)?;
        let wid = v["_wid"].as_str().map(str::to_string);
        Ok((v["data"].take(), wid))
    }

    /// Plain read of the object's data.
    async fn get(&self, path: &str) -> Result<Option<Value>> {
        match self.op.read(path).await {
            Ok(b) => Ok(Some(Self::unwrap_obj(&b.to_vec())?.0)),
            Err(e) if e.kind() == ErrorKind::NotFound => Ok(None),
            Err(e) => Err(backend(e)),
        }
    }

    /// Read the data together with the ETag it was read at (when `If-Match` is available).
    async fn get_versioned(&self, path: &str) -> Result<Option<(Value, Option<String>)>> {
        if !self.if_match {
            return Ok(self.get(path).await?.map(|v| (v, None)));
        }
        for _ in 0..8 {
            let meta = match self.op.stat(path).await {
                Ok(m) => m,
                Err(e) if e.kind() == ErrorKind::NotFound => return Ok(None),
                Err(e) => return Err(backend(e)),
            };
            let Some(etag) = meta.etag().filter(|e| !e.is_empty()).map(str::to_string) else {
                return Err(Error::Backend(format!(
                    "conditional update requires ETag for {path}, but backend omitted it"
                )));
            };
            let read = if self.read_if_match {
                self.op.read_with(path).if_match(&etag).await
            } else {
                self.op.read(path).await
            };
            match read {
                Ok(b) => return Ok(Some((Self::unwrap_obj(&b.to_vec())?.0, Some(etag)))),
                Err(e) if e.kind() == ErrorKind::ConditionNotMatch => continue,
                Err(e) if e.kind() == ErrorKind::NotFound => return Ok(None),
                Err(e) => return Err(backend(e)),
            }
        }
        Err(Error::Backend(format!(
            "{path} changed repeatedly during read"
        )))
    }

    /// After a failed condition: true when the object is this write's own (a retried request
    /// whose first attempt landed).
    async fn is_own(&self, path: &str, wid: &str) -> Result<bool> {
        match self.op.read(path).await {
            Ok(b) => Ok(Self::unwrap_obj(&b.to_vec())?.1.as_deref() == Some(wid)),
            Err(e) if e.kind() == ErrorKind::NotFound => Ok(false),
            Err(e) => Err(backend(e)),
        }
    }

    /// Create `path` only if absent. Returns false when it already exists.
    async fn create(&self, path: &str, data: &Value) -> Result<bool> {
        let wid = new_write_id();
        let bytes = Self::wrap(&wid, data)?;
        if self.if_not_exists {
            return match self.op.write_with(path, bytes).if_not_exists(true).await {
                Ok(_) => Ok(true),
                Err(e) if e.kind() == ErrorKind::ConditionNotMatch => self.is_own(path, &wid).await,
                Err(e) => Err(backend(e)),
            };
        }
        match self.op.stat(path).await {
            Ok(_) => return Ok(false),
            Err(e) if e.kind() == ErrorKind::NotFound => {}
            Err(e) => return Err(backend(e)),
        }
        self.op.write(path, bytes).await.map_err(backend)?;
        Ok(true)
    }

    /// Replace `path`, conditional on `etag` when the backend supports `If-Match`. Returns false
    /// when another writer changed the object since it was read. Fails closed when the backend
    /// advertises `If-Match` but no ETag is present.
    async fn replace(&self, path: &str, data: &Value, etag: Option<&str>) -> Result<bool> {
        let wid = new_write_id();
        let bytes = Self::wrap(&wid, data)?;
        if self.if_match {
            let etag = etag.filter(|e| !e.is_empty()).ok_or_else(|| {
                Error::Backend(format!(
                    "conditional update for {path} requires a non-empty ETag"
                ))
            })?;
            match self.op.write_with(path, bytes).if_match(etag).await {
                Ok(_) => Ok(true),
                Err(e) if e.kind() == ErrorKind::ConditionNotMatch => self.is_own(path, &wid).await,
                Err(e) => Err(backend(e)),
            }
        } else {
            self.op.write(path, bytes).await.map_err(backend)?;
            Ok(true)
        }
    }

    async fn put_plain(&self, path: &str, data: &Value) -> Result<()> {
        let bytes = Self::wrap(&new_write_id(), data)?;
        self.op.write(path, bytes).await.map_err(backend)?;
        Ok(())
    }

    async fn delete(&self, path: &str) -> Result<()> {
        self.op.delete(path).await.map_err(backend)
    }

    /// Object names directly under `prefix` (without the prefix), ascending; only names after
    /// `start_after` when given and supported (callers filter again).
    async fn names(&self, prefix: &str, start_after: Option<&str>) -> Result<Vec<String>> {
        let entries = match start_after.filter(|_| self.start_after) {
            Some(s) => self
                .op
                .list_with(prefix)
                .start_after(&format!("{prefix}{s}"))
                .await
                .map_err(backend)?,
            None => self.op.list(prefix).await.map_err(backend)?,
        };
        let mut names: Vec<String> = entries
            .iter()
            .filter_map(|e| e.path().strip_prefix(prefix))
            .filter(|n| !n.is_empty() && !n.ends_with('/'))
            .map(str::to_string)
            .collect();
        names.sort();
        Ok(names)
    }

    /// Read many objects with bounded parallelism, in input order.
    async fn get_many(self: &Arc<Self>, paths: Vec<String>) -> Result<Vec<Option<Value>>> {
        let mut out = vec![None; paths.len()];
        for (chunk_no, chunk) in paths.chunks(READ_CONCURRENCY).enumerate() {
            let mut tasks = tokio::task::JoinSet::new();
            for (i, p) in chunk.iter().enumerate() {
                let obj = self.clone();
                let p = p.clone();
                tasks.spawn(async move { (i, obj.get(&p).await) });
            }
            while let Some(r) = tasks.join_next().await {
                let (i, v) = r.map_err(backend)?;
                out[chunk_no * READ_CONCURRENCY + i] = v?;
            }
        }
        Ok(out)
    }
}

/// Dense id sequence of immutable `<prefix>e/<id:020>.json` objects with a `head.json` hint.
struct IdSeq {
    prefix: &'static str,
    /// Next id to try; 0 until discovered.
    next: Mutex<u64>,
}

impl IdSeq {
    const fn new(prefix: &'static str) -> Self {
        Self {
            prefix,
            next: Mutex::const_new(0),
        }
    }
    fn dir(&self) -> String {
        format!("{}e/", self.prefix)
    }
    fn path(&self, id: u64) -> String {
        format!("{}e/{id:020}.json", self.prefix)
    }
    fn head(&self) -> String {
        format!("{}head.json", self.prefix)
    }
    fn name(id: u64) -> String {
        format!("{id:020}.json")
    }

    /// Ids above `after`, ascending.
    async fn ids_after(&self, obj: &Obj, after: u64) -> Result<Vec<u64>> {
        let start = (after > 0).then(|| Self::name(after));
        Ok(obj
            .names(&self.dir(), start.as_deref())
            .await?
            .iter()
            .filter_map(|n| n.strip_suffix(".json")?.parse::<u64>().ok())
            .filter(|id| *id > after)
            .collect())
    }

    /// Lower bound of the highest id: the hint written after each create.
    async fn hint(&self, obj: &Obj) -> Result<u64> {
        Ok(obj
            .get(&self.head())
            .await?
            .and_then(|v| v["id"].as_u64())
            .unwrap_or(0))
    }

    async fn max_id(&self, obj: &Obj) -> Result<u64> {
        let hint = self.hint(obj).await?;
        Ok(self
            .ids_after(obj, hint.saturating_sub(1))
            .await?
            .last()
            .copied()
            .unwrap_or(0)
            .max(hint))
    }

    /// Create the next id's object with `data(id)` and return the id.
    async fn append(&self, obj: &Obj, data: impl Fn(u64) -> Result<Value>) -> Result<u64> {
        let mut next = self.next.lock().await;
        if *next == 0 {
            *next = self.max_id(obj).await? + 1;
        }
        loop {
            let id = *next;
            if obj.create(&self.path(id), &data(id)?).await? {
                *next = id + 1;
                // Best effort: a stale hint only makes listings read a little more.
                let _ = obj.put_plain(&self.head(), &json!({ "id": id })).await;
                return Ok(id);
            }
            let ids = self.ids_after(obj, id.saturating_sub(1)).await?;
            *next = ids.last().copied().unwrap_or(id).max(id) + 1;
        }
    }

    /// The newest `limit` ids (all when 0), newest first.
    async fn newest(&self, obj: &Obj, limit: usize) -> Result<Vec<u64>> {
        let hint = self.hint(obj).await?;
        let limit64 = limit as u64;
        let mut ids = if limit > 0 && hint > limit64 {
            let ids = self.ids_after(obj, hint - limit64).await?;
            if ids.len() >= limit {
                ids
            } else {
                self.ids_after(obj, 0).await?
            }
        } else {
            self.ids_after(obj, 0).await?
        };
        ids.reverse();
        if limit > 0 {
            ids.truncate(limit);
        }
        Ok(ids)
    }

    async fn read_ids<T: DeserializeOwned>(&self, obj: &Arc<Obj>, ids: &[u64]) -> Result<Vec<T>> {
        let paths = ids.iter().map(|id| self.path(*id)).collect();
        obj.get_many(paths)
            .await?
            .into_iter()
            .flatten()
            .map(from_value)
            .collect()
    }
}

/// Factory for the S3 metadata stores; all stores share one operator.
#[derive(Clone)]
pub struct S3MetaStore {
    obj: Arc<Obj>,
}

impl S3MetaStore {
    /// `op` should be rooted at a prefix reserved for this deployment's metadata.
    pub fn new(op: Operator) -> Self {
        Self {
            obj: Arc::new(Obj::new(op)),
        }
    }
    /// Whether the backend supports both `If-None-Match` creates and `If-Match` updates, which
    /// several writers need. A single writer (the k8s leader) is safe either way.
    pub fn supports_conditional_writes(&self) -> bool {
        self.obj.if_not_exists && self.obj.if_match
    }
    pub fn config_store(&self) -> S3ConfigStore {
        S3ConfigStore {
            obj: self.obj.clone(),
            lock: Arc::default(),
            pending_bumps: Arc::new(AtomicU64::new(0)),
        }
    }
    pub fn audit_store(&self) -> S3AuditStore {
        S3AuditStore {
            obj: self.obj.clone(),
            seq: Arc::new(IdSeq::new("audit/")),
        }
    }
    pub fn session_store(&self) -> S3SessionStore {
        S3SessionStore {
            obj: self.obj.clone(),
            lock: Arc::default(),
        }
    }
    pub fn api_token_store(&self) -> S3ApiTokenStore {
        S3ApiTokenStore {
            obj: self.obj.clone(),
            seq: Arc::new(IdSeq::new("tokens/")),
            lock: Arc::default(),
        }
    }
    pub fn approval_store(&self) -> S3ApprovalStore {
        S3ApprovalStore {
            obj: self.obj.clone(),
            seq: Arc::new(IdSeq::new("approvals/")),
            lock: Arc::default(),
        }
    }
}

// ---------------------------------------------------------------------------
// ConfigStore
// ---------------------------------------------------------------------------

const CONFIG_VERSION: &str = "config/version.json";

/// S3 [`ConfigStore`]: one object per key holding `{version, value}`.
#[derive(Clone)]
pub struct S3ConfigStore {
    obj: Arc<Obj>,
    lock: Arc<Mutex<()>>,
    /// Number of committed config entries whose `config/version.json` bump has not yet succeeded.
    pending_bumps: Arc<AtomicU64>,
}

impl S3ConfigStore {
    async fn bump_config_version_locked(&self, delta: u64) -> Result<()> {
        for _ in 0..CAS_RETRIES {
            let ok = match self.obj.get_versioned(CONFIG_VERSION).await? {
                None => {
                    self.obj
                        .create(CONFIG_VERSION, &json!({ "version": delta }))
                        .await?
                }
                Some((v, etag)) => {
                    let next = v["version"]
                        .as_u64()
                        .unwrap_or(0)
                        .checked_add(delta)
                        .ok_or(Error::Overflow)?;
                    self.obj
                        .replace(CONFIG_VERSION, &json!({ "version": next }), etag.as_deref())
                        .await?
                }
            };
            if ok {
                return Ok(());
            }
        }
        Err(Error::Backend(
            "config version kept changing; the entry was written and will reconcile on the next \
             version read or update"
                .into(),
        ))
    }

    async fn reconcile_pending_bumps_locked(&self) -> Result<()> {
        let pending = self.pending_bumps.load(Ordering::Acquire);
        if pending == 0 {
            return Ok(());
        }
        self.bump_config_version_locked(pending).await?;
        self.pending_bumps.fetch_sub(pending, Ordering::AcqRel);
        Ok(())
    }
}

fn config_path(key: &str) -> Result<String> {
    if key.is_empty() || key.len() > 256 {
        return Err(Error::InvalidInput(
            "config key must be 1 to 256 bytes".into(),
        ));
    }
    Ok(format!("config/e/{}.json", enc(key)))
}

fn entry_of(v: Value) -> Result<ConfigEntry> {
    Ok(ConfigEntry {
        version: v["version"]
            .as_u64()
            .ok_or_else(|| Error::Backend("config entry without version".into()))?,
        value: v["value"].clone(),
    })
}

#[async_trait]
impl ConfigStore for S3ConfigStore {
    async fn get(&self, key: &str) -> Result<Option<ConfigEntry>> {
        if self.pending_bumps.load(Ordering::Acquire) > 0 {
            let _guard = self.lock.lock().await;
            let _ = self.reconcile_pending_bumps_locked().await;
        }
        self.obj
            .get(&config_path(key)?)
            .await?
            .map(entry_of)
            .transpose()
    }

    async fn get_many(&self, keys: &[String]) -> Result<Vec<Option<ConfigEntry>>> {
        let paths = keys.iter().map(|k| config_path(k)).collect::<Result<_>>()?;
        self.obj
            .get_many(paths)
            .await?
            .into_iter()
            .map(|v| v.map(entry_of).transpose())
            .collect()
    }

    async fn put(&self, key: &str, expected: Option<u64>, value: Value) -> Result<ConfigEntry> {
        let path = config_path(key)?;
        let _guard = self.lock.lock().await;
        self.reconcile_pending_bumps_locked().await?;
        let current = self.obj.get_versioned(&path).await?;
        let version = match (expected, &current) {
            (None, None) => 1,
            (Some(e), Some((cur, _))) if entry_of(cur.clone())?.version == e => {
                e.checked_add(1).ok_or(Error::Overflow)?
            }
            _ => return Err(Error::Conflict),
        };
        let data = json!({ "version": version, "value": value });
        let written = match &current {
            None => self.obj.create(&path, &data).await?,
            Some((_, etag)) => self.obj.replace(&path, &data, etag.as_deref()).await?,
        };
        if !written {
            return Err(Error::Conflict);
        }
        if !dse_core::traits::bumps_config_version(key) {
            return Ok(ConfigEntry { version, value });
        }
        self.pending_bumps.fetch_add(1, Ordering::AcqRel);
        if let Err(e) = self.reconcile_pending_bumps_locked().await {
            return Err(Error::Backend(format!(
                "config entry committed at version {version}, but bumping global config_version failed: {e}"
            )));
        }
        Ok(ConfigEntry { version, value })
    }

    async fn config_version(&self) -> Result<u64> {
        if self.pending_bumps.load(Ordering::Acquire) > 0 {
            let _guard = self.lock.lock().await;
            self.reconcile_pending_bumps_locked().await?;
        }
        Ok(self
            .obj
            .get(CONFIG_VERSION)
            .await?
            .and_then(|v| v["version"].as_u64())
            .unwrap_or(0))
    }
}

// ---------------------------------------------------------------------------
// Console stores
// ---------------------------------------------------------------------------

/// Append-only S3 [`AuditStore`]: one immutable object per entry, never rewritten or deleted.
#[derive(Clone)]
pub struct S3AuditStore {
    obj: Arc<Obj>,
    seq: Arc<IdSeq>,
}

#[async_trait]
impl AuditStore for S3AuditStore {
    async fn append(&self, entry: AuditEntry) -> Result<u64> {
        self.seq
            .append(&self.obj, |id| {
                to_value(&AuditEntry {
                    id,
                    ..entry.clone()
                })
            })
            .await
    }

    async fn list(&self, limit: usize) -> Result<Vec<AuditEntry>> {
        let ids = self.seq.newest(&self.obj, limit).await?;
        self.seq.read_ids(&self.obj, &ids).await
    }

    async fn count(&self) -> Result<u64> {
        self.seq.max_id(&self.obj).await
    }
}

/// S3 [`SessionStore`]: one object per session token hash.
#[derive(Clone)]
pub struct S3SessionStore {
    obj: Arc<Obj>,
    /// Serializes this process's prunes so concurrent pruners count each session once.
    lock: Arc<Mutex<()>>,
}

fn session_path(hash: &str) -> String {
    format!("sessions/{}.json", enc(hash))
}

impl S3SessionStore {
    async fn all(&self) -> Result<Vec<SessionRecord>> {
        let paths = self
            .obj
            .names("sessions/", None)
            .await?
            .into_iter()
            .map(|n| format!("sessions/{n}"))
            .collect();
        self.obj
            .get_many(paths)
            .await?
            .into_iter()
            .flatten()
            .map(from_value)
            .collect()
    }
}

#[async_trait]
impl SessionStore for S3SessionStore {
    async fn put(&self, record: SessionRecord) -> Result<()> {
        self.obj
            .put_plain(&session_path(&record.token_hash), &to_value(&record)?)
            .await
    }

    async fn get(&self, token_hash: &str) -> Result<Option<SessionRecord>> {
        let Some(v) = self.obj.get(&session_path(token_hash)).await? else {
            return Ok(None);
        };
        let r: SessionRecord = from_value(v)?;
        Ok((r.expires_at > Utc::now()).then_some(r))
    }

    async fn delete(&self, token_hash: &str) -> Result<()> {
        self.obj.delete(&session_path(token_hash)).await
    }

    async fn delete_for_user(&self, username: &str) -> Result<()> {
        for r in self.all().await? {
            if r.username == username {
                self.obj.delete(&session_path(&r.token_hash)).await?;
            }
        }
        Ok(())
    }

    async fn prune_expired(&self, batch_limit: usize) -> Result<u64> {
        if batch_limit == 0 {
            return Ok(0);
        }
        let _guard = self.lock.lock().await;
        let now = Utc::now();
        let mut expired: Vec<_> = self
            .all()
            .await?
            .into_iter()
            .filter(|r| r.expires_at <= now)
            .collect();
        expired.sort_by_key(|r| r.expires_at);
        expired.truncate(batch_limit);
        for r in &expired {
            self.obj.delete(&session_path(&r.token_hash)).await?;
        }
        Ok(expired.len() as u64)
    }
}

/// S3 [`ApiTokenStore`]: one object per token id plus a token-hash index object.
#[derive(Clone)]
pub struct S3ApiTokenStore {
    obj: Arc<Obj>,
    seq: Arc<IdSeq>,
    lock: Arc<Mutex<()>>,
}

fn token_index_path(hash: &str) -> String {
    format!("tokens/h/{}.json", enc(hash))
}

impl S3ApiTokenStore {
    /// Read-modify-write of token `id`, retried when another writer won the `If-Match` race.
    async fn update(
        &self,
        id: u64,
        f: impl Fn(&mut ApiTokenRecord),
    ) -> Result<Option<ApiTokenRecord>> {
        let _guard = self.lock.lock().await;
        let path = self.seq.path(id);
        for _ in 0..CAS_RETRIES {
            let Some((v, etag)) = self.obj.get_versioned(&path).await? else {
                return Ok(None);
            };
            let mut rec: ApiTokenRecord = from_value(v)?;
            f(&mut rec);
            if self
                .obj
                .replace(&path, &to_value(&rec)?, etag.as_deref())
                .await?
            {
                return Ok(Some(rec));
            }
        }
        Err(Error::Conflict)
    }
}

#[async_trait]
impl ApiTokenStore for S3ApiTokenStore {
    async fn insert(&self, record: ApiTokenRecord) -> Result<ApiTokenRecord> {
        let _guard = self.lock.lock().await;
        let index = token_index_path(&record.token_hash);
        if self.obj.get(&index).await?.is_some() {
            return Err(Error::Conflict);
        }
        let id = self
            .seq
            .append(&self.obj, |id| {
                to_value(&ApiTokenRecord {
                    id,
                    ..record.clone()
                })
            })
            .await?;
        if !self.obj.create(&index, &json!({ "id": id })).await? {
            // Another writer indexed the same hash first; this id stays unreachable by hash.
            return Err(Error::Conflict);
        }
        Ok(ApiTokenRecord { id, ..record })
    }

    async fn list(&self) -> Result<Vec<ApiTokenRecord>> {
        let ids = self.seq.newest(&self.obj, 0).await?;
        self.seq.read_ids(&self.obj, &ids).await
    }

    async fn get_by_id(&self, id: u64) -> Result<Option<ApiTokenRecord>> {
        if id == 0 {
            return Ok(None);
        }
        self.obj
            .get(&self.seq.path(id))
            .await?
            .map(from_value)
            .transpose()
    }

    async fn get_by_hash(&self, token_hash: &str) -> Result<Option<ApiTokenRecord>> {
        let Some(id) = self
            .obj
            .get(&token_index_path(token_hash))
            .await?
            .and_then(|v| v["id"].as_u64())
        else {
            return Ok(None);
        };
        Ok(self
            .get_by_id(id)
            .await?
            .filter(|r| r.token_hash == token_hash))
    }

    async fn touch_last_used(&self, id: u64, used_at: DateTime<Utc>) -> Result<()> {
        if id > 0 {
            self.update(id, |r| r.last_used_at = Some(used_at)).await?;
        }
        Ok(())
    }

    async fn revoke(&self, id: u64, revoked_at: DateTime<Utc>) -> Result<ApiTokenRecord> {
        if id == 0 {
            return Err(Error::NotFound);
        }
        self.update(id, |r| {
            r.revoked_at.get_or_insert(revoked_at);
        })
        .await?
        .ok_or(Error::NotFound)
    }
}

/// S3 [`ApprovalStore`]: one object per request; transitions are `If-Match` replaces.
#[derive(Clone)]
pub struct S3ApprovalStore {
    obj: Arc<Obj>,
    seq: Arc<IdSeq>,
    lock: Arc<Mutex<()>>,
}

#[async_trait]
impl ApprovalStore for S3ApprovalStore {
    async fn list(&self) -> Result<Vec<ApprovalRequest>> {
        let ids = self.seq.newest(&self.obj, 0).await?;
        self.seq.read_ids(&self.obj, &ids).await
    }

    async fn list_page(&self, before: Option<u64>, limit: usize) -> Result<Vec<ApprovalRequest>> {
        let mut ids = self.seq.newest(&self.obj, 0).await?;
        ids.retain(|id| before.is_none_or(|b| *id < b));
        ids.truncate(limit);
        self.seq.read_ids(&self.obj, &ids).await
    }

    async fn get(&self, id: u64) -> Result<Option<ApprovalRequest>> {
        if id == 0 {
            return Ok(None);
        }
        self.obj
            .get(&self.seq.path(id))
            .await?
            .map(from_value)
            .transpose()
    }

    async fn pending_count(&self) -> Result<usize> {
        Ok(self
            .list()
            .await?
            .iter()
            .filter(|r| r.status == ApprovalStatus::Pending)
            .count())
    }

    async fn insert(&self, req: ApprovalRequest) -> Result<ApprovalRequest> {
        let id = self
            .seq
            .append(&self.obj, |id| {
                to_value(&ApprovalRequest { id, ..req.clone() })
            })
            .await?;
        Ok(ApprovalRequest { id, ..req })
    }

    async fn transition(
        &self,
        id: u64,
        expected: ApprovalStatus,
        updated: ApprovalRequest,
    ) -> Result<ApprovalRequest> {
        if id == 0 {
            return Err(Error::NotFound);
        }
        let _guard = self.lock.lock().await;
        let path = self.seq.path(id);
        let Some((v, etag)) = self.obj.get_versioned(&path).await? else {
            return Err(Error::NotFound);
        };
        let cur: ApprovalRequest = from_value(v)?;
        if cur.status != expected {
            return Err(Error::Conflict);
        }
        let next = ApprovalRequest {
            status: updated.status,
            decided_by: updated.decided_by,
            decided_at: updated.decided_at,
            decision_note: updated.decision_note,
            execution_stub: updated.execution_stub,
            ..cur
        };
        if self
            .obj
            .replace(&path, &to_value(&next)?, etag.as_deref())
            .await?
        {
            Ok(next)
        } else {
            Err(Error::Conflict)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use opendal::services;
    use opendal_core::raw::{Layer, OpWrite, Service, Servicer, oio};
    use std::sync::atomic::AtomicBool;

    #[test]
    fn keys_encode_to_one_unambiguous_path_component() {
        assert_eq!(enc("auth:user:alice"), "auth%3Auser%3Aalice");
        assert_eq!(enc("a/b"), "a%2Fb");
        assert_eq!(enc(".."), "%2E%2E");
        assert_ne!(enc("a%3Ab"), enc("a:b"));
        assert_eq!(enc("表"), "%E8%A1%A8");
    }

    /// Audit #5 M4: When the backend advertises `If-Match`, a missing/empty ETag must fail
    /// closed rather than silently issuing an unconditional PUT.
    #[tokio::test]
    async fn conditional_update_fails_closed_when_etag_is_absent() {
        let op = Operator::new(services::Memory::default()).unwrap();
        let mut obj = Obj::new(op);
        obj.if_match = true;
        let obj = Arc::new(obj);

        let path = "config/e/k.json";
        obj.put_plain(path, &json!({ "version": 1, "value": "original" }))
            .await
            .unwrap();

        // Memory's `stat` returns no ETag; `get_versioned` must fail closed when `if_match` is set.
        let err = obj.get_versioned(path).await.unwrap_err();
        assert!(
            matches!(err, Error::Backend(ref m) if m.contains("ETag")),
            "expected Backend ETag error from get_versioned, got {err:?}"
        );

        // `replace` with missing or empty ETag must also fail closed and leave the object intact.
        for bad_etag in [None, Some("")] {
            let err = obj
                .replace(
                    path,
                    &json!({ "version": 2, "value": "clobbered" }),
                    bad_etag,
                )
                .await
                .unwrap_err();
            assert!(
                matches!(err, Error::Backend(ref m) if m.contains("ETag")),
                "expected Backend ETag error from replace({bad_etag:?}), got {err:?}"
            );
        }

        // ConfigStore update must also fail closed without overwriting the existing entry.
        let store = S3ConfigStore {
            obj: obj.clone(),
            lock: Arc::default(),
            pending_bumps: Arc::new(AtomicU64::new(0)),
        };
        let err = store
            .put("k", Some(1), json!("clobbered"))
            .await
            .unwrap_err();
        assert!(
            matches!(err, Error::Backend(ref m) if m.contains("ETag")),
            "expected Backend ETag error from config put, got {err:?}"
        );
        assert_eq!(
            store.get("k").await.unwrap().unwrap().value,
            json!("original")
        );
    }

    #[derive(Debug, Clone)]
    struct FailWritePathLayer {
        target: &'static str,
        failing: Arc<AtomicBool>,
    }

    impl Layer for FailWritePathLayer {
        fn apply_service(&self, inner: Servicer) -> Servicer {
            Arc::new(FailWritePathService {
                inner,
                target: self.target,
                failing: self.failing.clone(),
            })
        }
    }

    #[derive(Debug)]
    struct FailWritePathService {
        inner: Servicer,
        target: &'static str,
        failing: Arc<AtomicBool>,
    }

    impl Service for FailWritePathService {
        type Reader = oio::Reader;
        type Writer = oio::Writer;
        type Lister = oio::Lister;
        type Deleter = oio::Deleter;
        type Copier = oio::Copier;
        type Composer = oio::Composer;

        fn info(&self) -> opendal_core::raw::ServiceInfo {
            self.inner.info()
        }

        fn capability(&self) -> opendal_core::Capability {
            self.inner.capability()
        }

        fn hints(&self) -> opendal_core::Hints {
            self.inner.hints()
        }

        async fn create_dir(
            &self,
            ctx: &opendal_core::OperationContext,
            path: &str,
            args: opendal_core::raw::OpCreateDir,
        ) -> opendal_core::Result<opendal_core::raw::RpCreateDir> {
            self.inner.create_dir(ctx, path, args).await
        }

        async fn stat(
            &self,
            ctx: &opendal_core::OperationContext,
            path: &str,
            args: opendal_core::raw::OpStat,
        ) -> opendal_core::Result<opendal_core::raw::RpStat> {
            self.inner.stat(ctx, path, args).await
        }

        fn read(
            &self,
            ctx: &opendal_core::OperationContext,
            path: &str,
            args: opendal_core::raw::OpRead,
        ) -> opendal_core::Result<Self::Reader> {
            self.inner.read(ctx, path, args)
        }

        fn write(
            &self,
            ctx: &opendal_core::OperationContext,
            path: &str,
            args: OpWrite,
        ) -> opendal_core::Result<Self::Writer> {
            if path == self.target && self.failing.load(Ordering::SeqCst) {
                return Err(opendal_core::Error::new(
                    opendal_core::ErrorKind::Unexpected,
                    "injected version bump failure",
                ));
            }
            self.inner.write(ctx, path, args)
        }

        fn delete(
            &self,
            ctx: &opendal_core::OperationContext,
        ) -> opendal_core::Result<Self::Deleter> {
            self.inner.delete(ctx)
        }

        fn list(
            &self,
            ctx: &opendal_core::OperationContext,
            path: &str,
            args: opendal_core::raw::OpList,
        ) -> opendal_core::Result<Self::Lister> {
            self.inner.list(ctx, path, args)
        }

        fn copy(
            &self,
            ctx: &opendal_core::OperationContext,
            from: &str,
            to: &str,
            args: opendal_core::raw::OpCopy,
        ) -> opendal_core::Result<Self::Copier> {
            self.inner.copy(ctx, from, to, args)
        }

        async fn rename(
            &self,
            ctx: &opendal_core::OperationContext,
            from: &str,
            to: &str,
            args: opendal_core::raw::OpRename,
        ) -> opendal_core::Result<opendal_core::raw::RpRename> {
            self.inner.rename(ctx, from, to, args).await
        }

        async fn presign(
            &self,
            ctx: &opendal_core::OperationContext,
            path: &str,
            args: opendal_core::raw::OpPresign,
        ) -> opendal_core::Result<opendal_core::raw::RpPresign> {
            self.inner.presign(ctx, path, args).await
        }
    }

    /// Audit #5 H1: If a config entry commits and the global `config/version.json` bump fails,
    /// `put` returns a clear error and a subsequent `config_version()` (or `put`) reconciles and
    /// advances the global counter so watchers cannot stay permanently stale.
    #[tokio::test]
    async fn config_version_reconciles_after_counter_bump_failure() {
        let fail_version = Arc::new(AtomicBool::new(true));
        let op = Operator::new(services::Memory::default())
            .unwrap()
            .layer(FailWritePathLayer {
                target: CONFIG_VERSION,
                failing: fail_version.clone(),
            });
        let store = S3MetaStore::new(op).config_store();
        assert_eq!(store.config_version().await.unwrap(), 0);

        let err = store
            .put("app:cfg", None, json!({"v": 1}))
            .await
            .unwrap_err();
        assert!(
            matches!(err, Error::Backend(ref m) if m.contains("config_version")),
            "expected clear config_version bump error, got {err:?}"
        );
        // Entry was committed even though the global counter bump failed.
        assert_eq!(store.get("app:cfg").await.unwrap().unwrap().version, 1);

        // Once the backend recovers, the next `config_version()` poll reconciles and advances it.
        fail_version.store(false, Ordering::SeqCst);
        assert_eq!(store.config_version().await.unwrap(), 1);
        assert_eq!(store.pending_bumps.load(Ordering::Acquire), 0);

        // Repeat and verify a retry `put` (which hits Conflict) also reconciles the counter.
        fail_version.store(true, Ordering::SeqCst);
        assert!(
            store
                .put("app:cfg", Some(1), json!({"v": 2}))
                .await
                .is_err()
        );
        fail_version.store(false, Ordering::SeqCst);
        assert!(matches!(
            store.put("app:cfg", Some(1), json!({"v": 2})).await,
            Err(Error::Conflict)
        ));
        assert_eq!(store.config_version().await.unwrap(), 2);
    }
}
