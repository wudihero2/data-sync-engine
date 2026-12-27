//! `local` coordination on SQLite: leases, leader election, the work queue, trigger dedup,
//! concurrency slots, the worker registry and the runtime inspector, shared by the server and
//! worker processes of one host through one database file.
//!
//! Semantics follow the PG coordination store. Every write is one `BEGIN IMMEDIATE`
//! transaction, so processes are serialized by the database write lock (there is no
//! `SKIP LOCKED`; none is needed with one writer at a time). Time is the host clock in
//! microseconds: all processes run on the same host, so they share it.
use crate::{SqliteDb, err, from_us, json_text, parse_json, to_u64, token_text};
use async_trait::async_trait;
use chrono::{DateTime, Utc};
use dse_core::traits::*;
use dse_core::{Error, Result, Split};
use sqlx::{Row, Sqlite, Transaction};
use std::sync::Arc;
use std::sync::atomic::{AtomicI64, Ordering};
use std::time::Duration;

pub(crate) const COORD_SCHEMA: &str = r#"
CREATE TABLE IF NOT EXISTS dse_fence (
    id   INTEGER PRIMARY KEY CHECK (id = 1),
    next INTEGER NOT NULL
);
INSERT OR IGNORE INTO dse_fence (id, next) VALUES (1, 0);
CREATE TABLE IF NOT EXISTS dse_lease (
    key        TEXT PRIMARY KEY,
    owner      TEXT NOT NULL,
    token      INTEGER NOT NULL,
    expires_us INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS dse_work (
    id             TEXT PRIMARY KEY,
    split          TEXT NOT NULL,
    est_rows       TEXT NOT NULL,
    done           INTEGER NOT NULL DEFAULT 0,
    failed         INTEGER NOT NULL DEFAULT 0,
    failure_reason TEXT
);
CREATE INDEX IF NOT EXISTS dse_work_pending ON dse_work (done, failed, est_rows DESC, id);
CREATE TABLE IF NOT EXISTS dse_fire (
    schedule_id TEXT NOT NULL,
    fire_us     INTEGER NOT NULL,
    PRIMARY KEY (schedule_id, fire_us)
);
CREATE TABLE IF NOT EXISTS dse_scope (
    scope TEXT PRIMARY KEY,
    slots INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS dse_worker (
    id           TEXT PRIMARY KEY,
    host         TEXT NOT NULL,
    version      TEXT NOT NULL,
    capabilities TEXT NOT NULL,
    started_us   INTEGER NOT NULL,
    heartbeat_us INTEGER NOT NULL,
    expires_us   INTEGER NOT NULL
);
"#;

fn ttl_us(d: Duration) -> Result<i64> {
    if d.is_zero() || d.as_secs() > i32::MAX as u64 {
        return Err(Error::InvalidInput("TTL out of range".into()));
    }
    i64::try_from(d.as_micros()).map_err(|_| Error::Overflow)
}

fn token_i64(t: u64) -> Result<i64> {
    i64::try_from(t).map_err(|_| Error::StaleToken)
}

fn key(kind: &str, value: &str) -> String {
    format!("{kind}:{value}")
}

/// Coordination on a [`SqliteDb`]. Cheap to clone.
#[derive(Clone)]
pub struct SqliteCoord {
    db: SqliteDb,
    /// Test clock offset in microseconds, shared by clones (always 0 in production).
    skew: Arc<AtomicI64>,
}

impl SqliteDb {
    /// The `local` coordination store on this database.
    pub fn coord(&self) -> SqliteCoord {
        SqliteCoord {
            db: self.clone(),
            skew: Arc::default(),
        }
    }
}

impl SqliteCoord {
    fn now_us(&self) -> i64 {
        Utc::now().timestamp_micros() + self.skew.load(Ordering::Relaxed)
    }

    /// Move this handle's clock forward (conformance tests only).
    #[doc(hidden)]
    pub fn advance_clock(&self, d: Duration) {
        self.skew.fetch_add(
            i64::try_from(d.as_micros()).unwrap_or(i64::MAX),
            Ordering::Relaxed,
        );
    }

    async fn take(
        tx: &mut Transaction<'static, Sqlite>,
        now: i64,
        key: &str,
        owner: &str,
        d: Duration,
    ) -> Result<Option<Lease>> {
        let ttl = ttl_us(d)?;
        let live: Option<i64> =
            sqlx::query_scalar("SELECT expires_us FROM dse_lease WHERE key = ? AND expires_us > ?")
                .bind(key)
                .bind(now)
                .fetch_optional(&mut **tx)
                .await
                .map_err(err)?;
        if live.is_some() {
            return Ok(None);
        }
        let token: i64 =
            sqlx::query_scalar("UPDATE dse_fence SET next = next + 1 WHERE id = 1 RETURNING next")
                .fetch_one(&mut **tx)
                .await
                .map_err(err)?;
        sqlx::query(
            "INSERT INTO dse_lease (key, owner, token, expires_us) VALUES (?, ?, ?, ?) \
             ON CONFLICT (key) DO UPDATE SET owner = excluded.owner, token = excluded.token, \
             expires_us = excluded.expires_us",
        )
        .bind(key)
        .bind(owner)
        .bind(token)
        .bind(now + ttl)
        .execute(&mut **tx)
        .await
        .map_err(err)?;
        Ok(Some(Lease {
            key: key.into(),
            owner: owner.into(),
            token: to_u64(token)?,
        }))
    }

    async fn acquire_key(&self, key: &str, owner: &str, d: Duration) -> Result<Option<Lease>> {
        let mut tx = self.db.begin_write().await?;
        let l = Self::take(&mut tx, self.now_us(), key, owner, d).await?;
        tx.commit().await.map_err(err)?;
        Ok(l)
    }

    async fn renew_key(&self, l: &Lease, d: Duration) -> Result<()> {
        let ttl = ttl_us(d)?;
        let mut tx = self.db.begin_write().await?;
        let now = self.now_us();
        let n = sqlx::query(
            "UPDATE dse_lease SET expires_us = ? \
             WHERE key = ? AND owner = ? AND token = ? AND expires_us > ?",
        )
        .bind(now + ttl)
        .bind(&l.key)
        .bind(&l.owner)
        .bind(token_i64(l.token)?)
        .bind(now)
        .execute(&mut *tx)
        .await
        .map_err(err)?
        .rows_affected();
        tx.commit().await.map_err(err)?;
        if n == 1 {
            Ok(())
        } else {
            Err(Error::StaleToken)
        }
    }

    async fn end_lease(executor: &mut sqlx::SqliteConnection, now: i64, l: &Lease) -> Result<()> {
        let n = sqlx::query(
            "UPDATE dse_lease SET expires_us = ? \
             WHERE key = ? AND owner = ? AND token = ? AND expires_us > ?",
        )
        .bind(now)
        .bind(&l.key)
        .bind(&l.owner)
        .bind(token_i64(l.token)?)
        .bind(now)
        .execute(executor)
        .await
        .map_err(err)?
        .rows_affected();
        if n == 1 {
            Ok(())
        } else {
            Err(Error::StaleToken)
        }
    }

    async fn release_key(&self, l: &Lease) -> Result<()> {
        let mut tx = self.db.begin_write().await?;
        Self::end_lease(&mut tx, self.now_us(), l).await?;
        tx.commit().await.map_err(err)
    }

    async fn complete_inner(&self, l: &Lease) -> Result<()> {
        let id = l.key.strip_prefix("work:").ok_or(Error::StaleToken)?;
        let mut tx = self.db.begin_write().await?;
        Self::end_lease(&mut tx, self.now_us(), l).await?;
        sqlx::query("UPDATE dse_work SET done = 1, failed = 0, failure_reason = NULL WHERE id = ?")
            .bind(id)
            .execute(&mut *tx)
            .await
            .map_err(err)?;
        tx.commit().await.map_err(err)
    }

    async fn fail_inner(&self, l: &Lease, retryable: bool, reason: Option<&str>) -> Result<()> {
        let id = l.key.strip_prefix("work:").ok_or(Error::StaleToken)?;
        let mut tx = self.db.begin_write().await?;
        Self::end_lease(&mut tx, self.now_us(), l).await?;
        if retryable {
            sqlx::query(
                "UPDATE dse_work SET done = 0, failed = 0, failure_reason = NULL WHERE id = ?",
            )
            .bind(id)
            .execute(&mut *tx)
            .await
            .map_err(err)?;
        } else {
            sqlx::query(
                "UPDATE dse_work SET done = 0, failed = 1, failure_reason = ? WHERE id = ?",
            )
            .bind(reason)
            .bind(id)
            .execute(&mut *tx)
            .await
            .map_err(err)?;
        }
        tx.commit().await.map_err(err)
    }
}

#[async_trait]
impl LeaseStore for SqliteCoord {
    async fn acquire(&self, k: &str, o: &str, d: Duration) -> Result<Option<Lease>> {
        self.acquire_key(&key("lease", k), o, d).await
    }
    async fn renew(&self, l: &Lease, d: Duration) -> Result<()> {
        self.renew_key(l, d).await
    }
    async fn release(&self, l: &Lease) -> Result<()> {
        self.release_key(l).await
    }
}

#[async_trait]
impl LeaderElection for SqliteCoord {
    async fn campaign(&self, o: &str, d: Duration) -> Result<Option<Lease>> {
        self.acquire_key("leader", o, d).await
    }
    async fn renew(&self, l: &Lease, d: Duration) -> Result<()> {
        self.renew_key(l, d).await
    }
    async fn resign(&self, l: &Lease) -> Result<()> {
        self.release_key(l).await
    }
}

#[async_trait]
impl WorkQueue for SqliteCoord {
    async fn enqueue(&self, s: Split) -> Result<()> {
        let split = serde_json::to_value(&s).map_err(|e| Error::Backend(e.to_string()))?;
        let n = sqlx::query(
            "INSERT INTO dse_work (id, split, est_rows) VALUES (?, ?, ?) ON CONFLICT DO NOTHING",
        )
        .bind(s.id.to_string())
        .bind(json_text(&split)?)
        .bind(token_text(s.estimated_rows.unwrap_or(0)))
        .execute(&self.db.pool)
        .await
        .map_err(err)?
        .rows_affected();
        if n == 1 { Ok(()) } else { Err(Error::Conflict) }
    }

    async fn lease(&self, o: &str, n: usize, d: Duration) -> Result<Vec<LeasedSplit>> {
        ttl_us(d)?;
        if n == 0 {
            return Ok(Vec::new());
        }
        let mut tx = self.db.begin_write().await?;
        let rows = sqlx::query(LEASE_POLL_SQL)
            .bind(self.now_us())
            .bind(i64::try_from(n).map_err(|_| Error::Overflow)?)
            .fetch_all(&mut *tx)
            .await
            .map_err(err)?;
        let mut out = Vec::with_capacity(rows.len());
        for r in rows {
            let split: Split = serde_json::from_value(parse_json(r.get::<&str, _>("split"))?)
                .map_err(|e| Error::Backend(e.to_string()))?;
            if let Some(lease) = Self::take(
                &mut tx,
                self.now_us(),
                &key("work", &split.id.to_string()),
                o,
                d,
            )
            .await?
            {
                out.push(LeasedSplit { split, lease });
            }
        }
        tx.commit().await.map_err(err)?;
        Ok(out)
    }

    async fn renew(&self, l: &Lease, d: Duration) -> Result<()> {
        self.renew_key(l, d).await
    }
    async fn complete(&self, l: &Lease) -> Result<()> {
        self.complete_inner(l).await
    }
    async fn fail(&self, l: &Lease, retryable: bool) -> Result<()> {
        self.fail_inner(l, retryable, None).await
    }
    async fn fail_with_reason(
        &self,
        l: &Lease,
        retryable: bool,
        reason: Option<&str>,
    ) -> Result<()> {
        self.fail_inner(l, retryable, reason).await
    }
    async fn rerun(&self, split_id: u64) -> Result<()> {
        let id = split_id.to_string();
        let mut tx = self.db.begin_write().await?;
        let row = sqlx::query("SELECT failed FROM dse_work WHERE id = ?")
            .bind(&id)
            .fetch_optional(&mut *tx)
            .await
            .map_err(err)?
            .ok_or(Error::NotFound)?;
        let failed: bool = row.get("failed");
        if !failed {
            return Err(Error::Conflict);
        }
        sqlx::query("UPDATE dse_work SET failed = 0, done = 0, failure_reason = NULL WHERE id = ?")
            .bind(&id)
            .execute(&mut *tx)
            .await
            .map_err(err)?;
        tx.commit().await.map_err(err)
    }
    async fn item_state(&self, split_id: u64) -> Result<Option<WorkItemState>> {
        let row = sqlx::query(ITEM_STATE_SQL)
            .bind(self.now_us())
            .bind(split_id.to_string())
            .fetch_optional(&self.db.pool)
            .await
            .map_err(err)?;
        Ok(row.map(|r| {
            let (done, failed, leased): (bool, bool, bool) =
                (r.get("done"), r.get("failed"), r.get("leased"));
            if done {
                WorkItemState::Done
            } else if failed {
                WorkItemState::Failed
            } else if leased {
                WorkItemState::Leased
            } else {
                WorkItemState::Pending
            }
        }))
    }
    async fn cancel_pending(&self, split_id: u64, reason: &str) -> Result<bool> {
        let mut tx = self.db.begin_write().await?;
        let n = sqlx::query(CANCEL_PENDING_SQL)
            .bind(reason)
            .bind(split_id.to_string())
            .bind(self.now_us())
            .execute(&mut *tx)
            .await
            .map_err(err)?
            .rows_affected();
        tx.commit().await.map_err(err)?;
        Ok(n == 1)
    }
}

/// One keyed row: the scheduler's `overlap_policy` probe (primary key lookups only).
#[doc(hidden)]
pub const ITEM_STATE_SQL: &str = "SELECT w.done, w.failed, EXISTS (SELECT 1 FROM dse_lease l \
     WHERE l.key = 'work:' || w.id AND l.expires_us > ?) AS leased FROM dse_work w WHERE w.id = ?";
/// Cancels at most one row, and only while it is pending (not leased, not terminal).
#[doc(hidden)]
pub const CANCEL_PENDING_SQL: &str = "UPDATE dse_work SET failed = 1, failure_reason = ? \
     WHERE id = ? AND done = 0 AND failed = 0 AND NOT EXISTS (SELECT 1 FROM dse_lease l \
     WHERE l.key = 'work:' || dse_work.id AND l.expires_us > ?)";

#[async_trait]
impl TriggerDedup for SqliteCoord {
    async fn claim(&self, s: &str, t: DateTime<Utc>) -> Result<bool> {
        Ok(sqlx::query(
            "INSERT INTO dse_fire (schedule_id, fire_us) VALUES (?, ?) ON CONFLICT DO NOTHING",
        )
        .bind(s)
        .bind(t.timestamp_micros())
        .execute(&self.db.pool)
        .await
        .map_err(err)?
        .rows_affected()
            == 1)
    }
}

#[async_trait]
impl ConcurrencyLimiter for SqliteCoord {
    async fn acquire(&self, s: &str, o: &str, n: usize, d: Duration) -> Result<Option<Lease>> {
        ttl_us(d)?;
        let n = i64::try_from(n).map_err(|_| Error::Overflow)?;
        let mut tx = self.db.begin_write().await?;
        sqlx::query("INSERT INTO dse_scope (scope, slots) VALUES (?, ?) ON CONFLICT DO NOTHING")
            .bind(s)
            .bind(n)
            .execute(&mut *tx)
            .await
            .map_err(err)?;
        let old: i64 = sqlx::query_scalar("SELECT slots FROM dse_scope WHERE scope = ?")
            .bind(s)
            .fetch_one(&mut *tx)
            .await
            .map_err(err)?;
        if old != n {
            return Err(Error::Conflict);
        }
        let mut found = None;
        for slot in 0..n {
            if let Some(l) = Self::take(
                &mut tx,
                self.now_us(),
                &format!("slot:{}:{s}:{slot}", s.len()),
                o,
                d,
            )
            .await?
            {
                found = Some(l);
                break;
            }
        }
        tx.commit().await.map_err(err)?;
        Ok(found)
    }
    async fn renew(&self, l: &Lease, d: Duration) -> Result<()> {
        self.renew_key(l, d).await
    }
    async fn release(&self, l: &Lease) -> Result<()> {
        self.release_key(l).await
    }
}

fn worker_record(r: &sqlx::sqlite::SqliteRow) -> Result<WorkerRecord> {
    let capabilities: Vec<String> =
        serde_json::from_value(parse_json(r.get::<&str, _>("capabilities"))?)
            .map_err(|e| Error::Backend(e.to_string()))?;
    Ok(WorkerRecord {
        info: WorkerInfo {
            id: r.get("id"),
            host: r.get("host"),
            version: r.get("version"),
            capabilities,
        },
        started_at: from_us(r.get("started_us"))?,
        heartbeat_at: from_us(r.get("heartbeat_us"))?,
        expires_at: from_us(r.get("expires_us"))?,
    })
}

#[async_trait]
impl WorkerRegistry for SqliteCoord {
    async fn register(&self, info: &WorkerInfo, d: Duration) -> Result<()> {
        if info.id.trim().is_empty() {
            return Err(Error::InvalidInput("worker id must not be empty".into()));
        }
        let caps =
            serde_json::to_value(&info.capabilities).map_err(|e| Error::Backend(e.to_string()))?;
        let now = self.now_us();
        sqlx::query(
            "INSERT INTO dse_worker (id, host, version, capabilities, started_us, heartbeat_us, \
             expires_us) VALUES (?, ?, ?, ?, ?, ?, ?) \
             ON CONFLICT (id) DO UPDATE SET host = excluded.host, version = excluded.version, \
               capabilities = excluded.capabilities, \
               started_us = CASE WHEN dse_worker.expires_us <= excluded.heartbeat_us \
                            THEN excluded.started_us ELSE dse_worker.started_us END, \
               heartbeat_us = excluded.heartbeat_us, expires_us = excluded.expires_us",
        )
        .bind(&info.id)
        .bind(&info.host)
        .bind(&info.version)
        .bind(json_text(&caps)?)
        .bind(now)
        .bind(now)
        .bind(now + ttl_us(d)?)
        .execute(&self.db.pool)
        .await
        .map_err(err)?;
        Ok(())
    }
    async fn heartbeat(&self, worker_id: &str, d: Duration) -> Result<()> {
        let mut tx = self.db.begin_write().await?;
        let now = self.now_us();
        let n = sqlx::query(
            "UPDATE dse_worker SET heartbeat_us = ?, expires_us = ? WHERE id = ? AND expires_us > ?",
        )
        .bind(now)
        .bind(now + ttl_us(d)?)
        .bind(worker_id)
        .bind(now)
        .execute(&mut *tx)
        .await
        .map_err(err)?
        .rows_affected();
        tx.commit().await.map_err(err)?;
        if n == 1 { Ok(()) } else { Err(Error::NotFound) }
    }
    async fn deregister(&self, worker_id: &str) -> Result<()> {
        sqlx::query("DELETE FROM dse_worker WHERE id = ?")
            .bind(worker_id)
            .execute(&self.db.pool)
            .await
            .map_err(err)?;
        Ok(())
    }
    async fn list_workers(&self) -> Result<Vec<WorkerRecord>> {
        sqlx::query(
            "SELECT id, host, version, capabilities, started_us, heartbeat_us, expires_us \
             FROM dse_worker WHERE expires_us > ? ORDER BY id ASC",
        )
        .bind(self.now_us())
        .fetch_all(&self.db.pool)
        .await
        .map_err(err)?
        .iter()
        .map(worker_record)
        .collect()
    }
}

/// The idle work-queue poll. `dse_work_pending (done, failed, est_rows DESC, id)` serves the
/// filter and the order, so finished and failed history is never read (tested).
#[doc(hidden)]
pub const LEASE_POLL_SQL: &str = "SELECT w.id, w.split FROM dse_work w WHERE w.done = 0 AND w.failed = 0 AND NOT EXISTS \
     (SELECT 1 FROM dse_lease l WHERE l.key = 'work:' || w.id AND l.expires_us > ?) \
     ORDER BY w.est_rows DESC, w.id LIMIT ?";

fn limit_i64(limit: usize) -> Result<i64> {
    if limit == 0 {
        Ok(1000)
    } else {
        i64::try_from(limit).map_err(|_| Error::Overflow)
    }
}

impl SqliteCoord {
    async fn query_work_items(&self, limit: usize, active_only: bool) -> Result<Vec<WorkItemInfo>> {
        let now = self.now_us();
        let sql = if active_only {
            "SELECT w.split, w.done, w.failed, w.failure_reason, l.owner, l.token, l.expires_us \
             FROM dse_work w LEFT JOIN dse_lease l ON l.key = 'work:' || w.id \
             WHERE w.done = 0 AND w.failed = 0 \
             ORDER BY w.est_rows DESC, w.id ASC LIMIT ?"
        } else {
            "SELECT w.split, w.done, w.failed, w.failure_reason, l.owner, l.token, l.expires_us \
             FROM dse_work w LEFT JOIN dse_lease l ON l.key = 'work:' || w.id \
             ORDER BY (w.done OR w.failed) ASC, w.done ASC, w.est_rows DESC, w.id ASC LIMIT ?"
        };
        // `limit == 0`: console default 1000, but the active view (rebalance) is all (-1).
        let limit = if limit == 0 && active_only {
            -1
        } else {
            limit_i64(limit)?
        };
        let rows = sqlx::query(sql)
            .bind(limit)
            .fetch_all(&self.db.pool)
            .await
            .map_err(err)?;
        let mut out = Vec::with_capacity(rows.len());
        for r in rows {
            let split: Split = serde_json::from_value(parse_json(r.get::<&str, _>("split"))?)
                .map_err(|e| Error::Backend(e.to_string()))?;
            let done: bool = r.get("done");
            let failed: bool = r.get("failed");
            let failure_reason: Option<String> = r.get("failure_reason");
            let expires: Option<i64> = r.get("expires_us");
            let leased = !done && !failed && expires.is_some_and(|e| e > now);
            let state = if done {
                WorkItemState::Done
            } else if failed {
                WorkItemState::Failed
            } else if leased {
                WorkItemState::Leased
            } else {
                WorkItemState::Pending
            };
            let (owner, token, expires_at) = if leased {
                let token: Option<i64> = r.get("token");
                (
                    r.get::<Option<String>, _>("owner"),
                    token.and_then(|t| u64::try_from(t).ok()),
                    expires.map(from_us).transpose()?,
                )
            } else {
                (None, None, None)
            };
            out.push(WorkItemInfo {
                split,
                state,
                owner,
                token,
                expires_at,
                failure_reason: failed.then_some(failure_reason).flatten(),
            });
        }
        Ok(out)
    }
}

#[async_trait]
impl RuntimeInspector for SqliteCoord {
    async fn list_work_items(&self, limit: usize) -> Result<Vec<WorkItemInfo>> {
        self.query_work_items(limit, false).await
    }

    async fn list_active_work_items(&self, limit: usize) -> Result<Vec<WorkItemInfo>> {
        self.query_work_items(limit, true).await
    }

    async fn list_leases(&self, limit: usize) -> Result<Vec<LeaseInfo>> {
        let now = self.now_us();
        let rows = sqlx::query(
            "SELECT key, owner, token, expires_us, (expires_us > ?) AS active FROM dse_lease \
             ORDER BY active DESC, key ASC LIMIT ?",
        )
        .bind(now)
        .bind(limit_i64(limit)?)
        .fetch_all(&self.db.pool)
        .await
        .map_err(err)?;
        rows.iter()
            .map(|r| {
                Ok(LeaseInfo {
                    key: r.get("key"),
                    owner: r.get("owner"),
                    token: to_u64(r.get("token"))?,
                    expires_at: from_us(r.get("expires_us"))?,
                    active: r.get("active"),
                })
            })
            .collect()
    }

    async fn current_leader(&self) -> Result<Option<LeaseInfo>> {
        let row = sqlx::query(
            "SELECT key, owner, token, expires_us FROM dse_lease \
             WHERE key = 'leader' AND expires_us > ?",
        )
        .bind(self.now_us())
        .fetch_optional(&self.db.pool)
        .await
        .map_err(err)?;
        row.map(|r| {
            Ok(LeaseInfo {
                key: r.get("key"),
                owner: r.get("owner"),
                token: to_u64(r.get("token"))?,
                expires_at: from_us(r.get("expires_us"))?,
                active: true,
            })
        })
        .transpose()
    }

    async fn list_workers(&self) -> Result<Vec<WorkerRecord>> {
        <Self as WorkerRegistry>::list_workers(self).await
    }

    async fn list_checkpoint_tables(&self) -> Result<Vec<String>> {
        sqlx::query_scalar("SELECT table_name FROM dse_checkpoint ORDER BY table_name ASC")
            .fetch_all(&self.db.pool)
            .await
            .map_err(err)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::future::{Future, poll_fn};
    use std::task::Poll;

    #[tokio::test]
    async fn renew_and_heartbeat_cannot_revive_records_after_waiting_for_write_lock() {
        let dir = tempfile::tempdir().unwrap();
        let db = SqliteDb::open(dir.path().join("coord.db")).await.unwrap();
        let coord = db.coord();
        let ttl = Duration::from_secs(10);
        let lease = coord
            .acquire_key("test", "owner", ttl)
            .await
            .unwrap()
            .unwrap();
        coord
            .register(
                &WorkerInfo {
                    id: "owner".into(),
                    host: String::new(),
                    version: String::new(),
                    capabilities: vec![],
                },
                ttl,
            )
            .await
            .unwrap();
        let writer = db.begin_write().await.unwrap();
        let mut renew = std::pin::pin!(coord.renew_key(&lease, ttl));
        let mut heartbeat = std::pin::pin!(coord.heartbeat("owner", ttl));
        poll_fn(|cx| {
            assert!(renew.as_mut().poll(cx).is_pending());
            assert!(heartbeat.as_mut().poll(cx).is_pending());
            Poll::Ready(())
        })
        .await;
        coord.advance_clock(ttl);
        writer.commit().await.unwrap();
        assert!(matches!(renew.await, Err(Error::StaleToken)));
        assert!(matches!(heartbeat.await, Err(Error::NotFound)));
    }
}
