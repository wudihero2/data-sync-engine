//! SQLite metadata and state stores for single-host deployments (`metaStore.mode=sqlite`,
//! `stateStore.mode=sqlite`, and the `local` coordination mode).
//!
//! One database file is shared by the server and worker processes on one host:
//! - WAL journal, so readers do not block the writer;
//! - `busy_timeout`, so a writer waits for another process's write lock instead of failing;
//! - `synchronous=FULL`, so a committed write survives a power loss;
//! - every write is one statement or one `BEGIN IMMEDIATE` transaction, which takes the write
//!   lock up front (a deferred transaction that upgrades from read to write can fail with
//!   `SQLITE_BUSY` without waiting).
//!
//! The file must be on a local disk: SQLite locking is not reliable on network file systems.
pub mod coord;
pub use coord::SqliteCoord;

use async_trait::async_trait;
use chrono::{DateTime, TimeZone, Utc};
use dse_core::console::*;
use dse_core::traits::{Checkpoint, ConfigEntry, ConfigStore, StateStore};
use dse_core::{Error, Result};
use serde_json::Value;
use sqlx::sqlite::{
    SqliteConnectOptions, SqliteJournalMode, SqlitePool, SqlitePoolOptions, SqliteRow,
    SqliteSynchronous,
};
use sqlx::{Row, Sqlite, Transaction};
use std::collections::BTreeMap;
use std::path::Path;
use std::str::FromStr;
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

/// How long a statement waits for another connection's or process's write lock.
pub const DEFAULT_BUSY_TIMEOUT: Duration = Duration::from_secs(10);
const DEFAULT_MAX_CONNECTIONS: u32 = 4;

const SCHEMA: &str = r#"
CREATE TABLE IF NOT EXISTS dse_config (
    key     TEXT PRIMARY KEY,
    version INTEGER NOT NULL,
    value   TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS dse_config_version (
    id      INTEGER PRIMARY KEY CHECK (id = 1),
    version INTEGER NOT NULL
);
INSERT OR IGNORE INTO dse_config_version (id, version) VALUES (1, 0);
CREATE TABLE IF NOT EXISTS dse_checkpoint (
    table_name TEXT PRIMARY KEY,
    token      TEXT NOT NULL,
    write_seq  INTEGER NOT NULL,
    state      TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS dse_audit (
    id         INTEGER PRIMARY KEY AUTOINCREMENT,
    ts_us      INTEGER NOT NULL,
    actor      TEXT NOT NULL,
    role       TEXT NOT NULL,
    action     TEXT NOT NULL,
    target     TEXT NOT NULL,
    before_val TEXT,
    after_val  TEXT,
    result     TEXT NOT NULL,
    emergency  INTEGER NOT NULL,
    reason     TEXT
);
CREATE TRIGGER IF NOT EXISTS dse_audit_no_update BEFORE UPDATE ON dse_audit
BEGIN SELECT RAISE(ABORT, 'dse_audit is append-only'); END;
CREATE TRIGGER IF NOT EXISTS dse_audit_no_delete BEFORE DELETE ON dse_audit
BEGIN SELECT RAISE(ABORT, 'dse_audit is append-only'); END;
CREATE TABLE IF NOT EXISTS dse_approval (
    id             INTEGER PRIMARY KEY AUTOINCREMENT,
    action         TEXT NOT NULL,
    target_table   TEXT NOT NULL,
    params         TEXT NOT NULL,
    reason         TEXT NOT NULL,
    requested_by   TEXT NOT NULL,
    requested_us   INTEGER NOT NULL,
    status         TEXT NOT NULL,
    decided_by     TEXT,
    decided_us     INTEGER,
    decision_note  TEXT,
    emergency      INTEGER NOT NULL,
    execution_stub TEXT
);
CREATE INDEX IF NOT EXISTS dse_approval_status_idx ON dse_approval (status);
CREATE TABLE IF NOT EXISTS dse_session (
    token_hash TEXT PRIMARY KEY,
    username   TEXT NOT NULL,
    csrf_token TEXT NOT NULL,
    expires_us INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS dse_session_user_idx ON dse_session (username);
CREATE INDEX IF NOT EXISTS dse_session_exp_idx ON dse_session (expires_us);
CREATE TABLE IF NOT EXISTS dse_api_token (
    id           INTEGER PRIMARY KEY AUTOINCREMENT,
    name         TEXT NOT NULL,
    token_hash   TEXT NOT NULL UNIQUE,
    owner_user   TEXT NOT NULL,
    role         TEXT NOT NULL,
    created_by   TEXT NOT NULL,
    created_us   INTEGER NOT NULL,
    expires_us   INTEGER NOT NULL,
    last_used_us INTEGER,
    revoked_us   INTEGER
);
"#;

fn err(e: sqlx::Error) -> Error {
    Error::Backend(format!("sqlite: {e}"))
}

fn json_text(v: &Value) -> Result<String> {
    serde_json::to_string(v).map_err(|e| Error::Backend(format!("encode json: {e}")))
}

fn parse_json(s: &str) -> Result<Value> {
    serde_json::from_str(s).map_err(|e| Error::Backend(format!("decode json: {e}")))
}

fn opt_json(s: Option<String>) -> Result<Option<Value>> {
    s.as_deref().map(parse_json).transpose()
}

fn us(t: DateTime<Utc>) -> i64 {
    t.timestamp_micros()
}

fn from_us(v: i64) -> Result<DateTime<Utc>> {
    Utc.timestamp_micros(v)
        .single()
        .ok_or_else(|| Error::Backend(format!("invalid timestamp {v}")))
}

fn opt_from_us(v: Option<i64>) -> Result<Option<DateTime<Utc>>> {
    v.map(from_us).transpose()
}

fn to_u64(v: i64) -> Result<u64> {
    u64::try_from(v).map_err(|_| Error::Overflow)
}

/// Ids above `i64::MAX` cannot exist in SQLite, so they are reported as missing.
fn id_i64(id: u64) -> Option<i64> {
    i64::try_from(id).ok()
}

/// Fixed-width decimal text, so string order is numeric order for every `u64` token.
fn token_text(t: u64) -> String {
    format!("{t:020}")
}

/// A handle on one SQLite database file. Cheap to clone; every store shares the pool.
#[derive(Clone)]
pub struct SqliteDb {
    pool: SqlitePool,
}

impl SqliteDb {
    /// Open (creating if missing) the database at `path` and create the tables.
    pub async fn open(path: impl AsRef<Path>) -> Result<Self> {
        let opts = SqliteConnectOptions::new()
            .filename(path.as_ref())
            .create_if_missing(true);
        Self::open_with(opts, DEFAULT_MAX_CONNECTIONS).await
    }

    /// Open from a `sqlite://path` URL (or a bare path).
    pub async fn open_url(url: &str) -> Result<Self> {
        let url = if url.starts_with("sqlite:") {
            url.to_string()
        } else {
            format!("sqlite://{url}")
        };
        let opts = SqliteConnectOptions::from_str(&url)
            .map_err(|e| Error::InvalidInput(format!("bad sqlite url: {e}")))?
            .create_if_missing(true);
        Self::open_with(opts, DEFAULT_MAX_CONNECTIONS).await
    }

    async fn open_with(opts: SqliteConnectOptions, max_connections: u32) -> Result<Self> {
        let opts = opts
            .journal_mode(SqliteJournalMode::Wal)
            .synchronous(SqliteSynchronous::Full)
            .busy_timeout(DEFAULT_BUSY_TIMEOUT)
            .foreign_keys(true);
        let pool = SqlitePoolOptions::new()
            .max_connections(max_connections)
            .acquire_timeout(DEFAULT_BUSY_TIMEOUT + Duration::from_secs(5))
            .connect_with(opts)
            .await
            .map_err(|e| Error::Backend(format!("cannot open the sqlite store: {e}")))?;
        let db = Self { pool };
        let mut tx = db.begin_write().await?;
        sqlx::raw_sql(SCHEMA).execute(&mut *tx).await.map_err(err)?;
        sqlx::raw_sql(coord::COORD_SCHEMA)
            .execute(&mut *tx)
            .await
            .map_err(err)?;
        // Backward-compatible migration for existing SQLite DBs created before `failed` / `failure_reason`.
        for stmt in [
            "ALTER TABLE dse_work ADD COLUMN failed INTEGER NOT NULL DEFAULT 0",
            "ALTER TABLE dse_work ADD COLUMN failure_reason TEXT",
        ] {
            if let Err(e) = sqlx::query(stmt).execute(&mut *tx).await
                && !e.to_string().contains("duplicate column name")
            {
                return Err(err(e));
            }
        }
        tx.commit().await.map_err(err)?;
        Ok(db)
    }

    pub fn pool(&self) -> &SqlitePool {
        &self.pool
    }

    /// A write transaction that holds the database write lock from its first statement.
    async fn begin_write(&self) -> Result<Transaction<'static, Sqlite>> {
        self.pool.begin_with("BEGIN IMMEDIATE").await.map_err(err)
    }

    pub fn config_store(&self) -> SqliteConfigStore {
        SqliteConfigStore { db: self.clone() }
    }
    pub fn state_store(&self) -> SqliteStateStore {
        SqliteStateStore {
            db: self.clone(),
            write_seqs: Arc::default(),
        }
    }
    pub fn audit_store(&self) -> SqliteAuditStore {
        SqliteAuditStore { db: self.clone() }
    }
    pub fn session_store(&self) -> SqliteSessionStore {
        SqliteSessionStore { db: self.clone() }
    }
    pub fn api_token_store(&self) -> SqliteApiTokenStore {
        SqliteApiTokenStore { db: self.clone() }
    }
    pub fn approval_store(&self) -> SqliteApprovalStore {
        SqliteApprovalStore { db: self.clone() }
    }

    pub async fn close(&self) {
        self.pool.close().await;
    }
}

// ---------------------------------------------------------------------------
// ConfigStore
// ---------------------------------------------------------------------------

/// [`ConfigStore`] on `dse_config`; versions behave as in the PG store.
#[derive(Clone)]
pub struct SqliteConfigStore {
    db: SqliteDb,
}

fn config_entry(r: &SqliteRow) -> Result<ConfigEntry> {
    Ok(ConfigEntry {
        version: to_u64(r.get("version"))?,
        value: parse_json(r.get::<&str, _>("value"))?,
    })
}

#[async_trait]
impl ConfigStore for SqliteConfigStore {
    async fn get(&self, key: &str) -> Result<Option<ConfigEntry>> {
        sqlx::query("SELECT version, value FROM dse_config WHERE key = ?")
            .bind(key)
            .fetch_optional(&self.db.pool)
            .await
            .map_err(err)?
            .as_ref()
            .map(config_entry)
            .transpose()
    }

    async fn put(&self, key: &str, expected: Option<u64>, value: Value) -> Result<ConfigEntry> {
        let text = json_text(&value)?;
        let mut tx = self.db.begin_write().await?;
        let row = match expected {
            Some(v) => {
                let Some(v) = id_i64(v) else {
                    return Err(Error::Conflict);
                };
                sqlx::query(
                    "UPDATE dse_config SET version = version + 1, value = ? \
                     WHERE key = ? AND version = ? RETURNING version",
                )
                .bind(&text)
                .bind(key)
                .bind(v)
                .fetch_optional(&mut *tx)
                .await
            }
            None => {
                sqlx::query(
                    "INSERT INTO dse_config (key, version, value) VALUES (?, 1, ?) \
                     ON CONFLICT (key) DO NOTHING RETURNING version",
                )
                .bind(key)
                .bind(&text)
                .fetch_optional(&mut *tx)
                .await
            }
        }
        .map_err(err)?;
        let row = row.ok_or(Error::Conflict)?;
        if dse_core::traits::bumps_config_version(key) {
            sqlx::query("UPDATE dse_config_version SET version = version + 1 WHERE id = 1")
                .execute(&mut *tx)
                .await
                .map_err(err)?;
        }
        tx.commit().await.map_err(err)?;
        Ok(ConfigEntry {
            version: to_u64(row.get("version"))?,
            value,
        })
    }

    async fn config_version(&self) -> Result<u64> {
        let v: i64 = sqlx::query_scalar("SELECT version FROM dse_config_version WHERE id = 1")
            .fetch_one(&self.db.pool)
            .await
            .map_err(err)?;
        to_u64(v)
    }
}

// ---------------------------------------------------------------------------
// StateStore
// ---------------------------------------------------------------------------

/// Transactional [`StateStore`] on `dse_checkpoint`, with the PG store's ordering: a save wins
/// when `(token, write_seq)` is not lower than the stored pair, so a delayed write of the same
/// holder (equal token, older sequence) is refused with `StaleToken`.
#[derive(Clone)]
pub struct SqliteStateStore {
    db: SqliteDb,
    write_seqs: Arc<Mutex<BTreeMap<(String, u64), i64>>>,
}

impl SqliteStateStore {
    fn next_write_seq(&self, table: &str, token: u64) -> i64 {
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| i64::try_from(d.as_micros()).unwrap_or(i64::MAX))
            .unwrap_or(0);
        let mut seqs = self.write_seqs.lock().unwrap_or_else(|e| e.into_inner());
        let last = seqs.entry((table.to_string(), token)).or_insert(0);
        *last = last.saturating_add(1).max(now);
        *last
    }

    /// Tables with a stored checkpoint, sorted ascending.
    pub async fn list_checkpoint_tables(&self) -> Result<Vec<String>> {
        sqlx::query_scalar("SELECT table_name FROM dse_checkpoint ORDER BY table_name")
            .fetch_all(&self.db.pool)
            .await
            .map_err(err)
    }
}

#[async_trait]
impl StateStore for SqliteStateStore {
    async fn load(&self, table: &str) -> Result<Option<Checkpoint>> {
        let Some(r) = sqlx::query("SELECT token, state FROM dse_checkpoint WHERE table_name = ?")
            .bind(table)
            .fetch_optional(&self.db.pool)
            .await
            .map_err(err)?
        else {
            return Ok(None);
        };
        let token: &str = r.get("token");
        Ok(Some(Checkpoint {
            table: table.to_string(),
            token: token
                .parse()
                .map_err(|_| Error::Backend(format!("bad stored token '{token}'")))?,
            state: parse_json(r.get::<&str, _>("state"))?,
        }))
    }

    async fn save_batch(&self, updates: &[Checkpoint]) -> Result<()> {
        if updates.is_empty() {
            return Ok(());
        }
        let mut tx = self.db.begin_write().await?;
        for c in updates {
            let seq = self.next_write_seq(&c.table, c.token);
            let token = token_text(c.token);
            let res = sqlx::query(
                "INSERT INTO dse_checkpoint (table_name, token, write_seq, state) \
                 VALUES (?1, ?2, ?3, ?4) \
                 ON CONFLICT (table_name) DO UPDATE \
                 SET token = excluded.token, write_seq = excluded.write_seq, state = excluded.state \
                 WHERE dse_checkpoint.token < excluded.token \
                    OR (dse_checkpoint.token = excluded.token \
                        AND dse_checkpoint.write_seq <= excluded.write_seq)",
            )
            .bind(&c.table)
            .bind(&token)
            .bind(seq)
            .bind(json_text(&c.state)?)
            .execute(&mut *tx)
            .await
            .map_err(err)?;
            if res.rows_affected() == 0 {
                return Err(Error::StaleToken);
            }
        }
        tx.commit().await.map_err(err)
    }
}

// ---------------------------------------------------------------------------
// Console stores
// ---------------------------------------------------------------------------

/// Append-only [`AuditStore`]; triggers refuse UPDATE and DELETE on `dse_audit`.
#[derive(Clone)]
pub struct SqliteAuditStore {
    db: SqliteDb,
}

fn audit_row(r: &SqliteRow) -> Result<AuditEntry> {
    Ok(AuditEntry {
        id: to_u64(r.get("id"))?,
        timestamp: from_us(r.get("ts_us"))?,
        actor: r.get("actor"),
        role: Role::parse(r.get::<&str, _>("role"))?,
        action: r.get("action"),
        target: r.get("target"),
        before: opt_json(r.get("before_val"))?,
        after: opt_json(r.get("after_val"))?,
        result: r.get("result"),
        emergency: r.get("emergency"),
        reason: r.get("reason"),
    })
}

#[async_trait]
impl AuditStore for SqliteAuditStore {
    async fn append(&self, e: AuditEntry) -> Result<u64> {
        let id: i64 = sqlx::query_scalar(
            "INSERT INTO dse_audit \
             (ts_us, actor, role, action, target, before_val, after_val, result, emergency, reason) \
             VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?) RETURNING id",
        )
        .bind(us(e.timestamp))
        .bind(&e.actor)
        .bind(e.role.as_str())
        .bind(&e.action)
        .bind(&e.target)
        .bind(e.before.as_ref().map(json_text).transpose()?)
        .bind(e.after.as_ref().map(json_text).transpose()?)
        .bind(&e.result)
        .bind(e.emergency)
        .bind(&e.reason)
        .fetch_one(&self.db.pool)
        .await
        .map_err(err)?;
        to_u64(id)
    }

    async fn list(&self, limit: usize) -> Result<Vec<AuditEntry>> {
        let limit = if limit == 0 {
            -1
        } else {
            i64::try_from(limit).unwrap_or(i64::MAX)
        };
        sqlx::query("SELECT * FROM dse_audit ORDER BY id DESC LIMIT ?")
            .bind(limit)
            .fetch_all(&self.db.pool)
            .await
            .map_err(err)?
            .iter()
            .map(audit_row)
            .collect()
    }

    async fn count(&self) -> Result<u64> {
        let n: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM dse_audit")
            .fetch_one(&self.db.pool)
            .await
            .map_err(err)?;
        to_u64(n)
    }
}

/// [`SessionStore`] on `dse_session` (token hashes only). Expiry uses this host's clock, which
/// every process sharing the file also uses.
#[derive(Clone)]
pub struct SqliteSessionStore {
    db: SqliteDb,
}

#[async_trait]
impl SessionStore for SqliteSessionStore {
    async fn put(&self, r: SessionRecord) -> Result<()> {
        sqlx::query(
            "INSERT INTO dse_session (token_hash, username, csrf_token, expires_us) \
             VALUES (?, ?, ?, ?) \
             ON CONFLICT (token_hash) DO UPDATE SET username = excluded.username, \
             csrf_token = excluded.csrf_token, expires_us = excluded.expires_us",
        )
        .bind(&r.token_hash)
        .bind(&r.username)
        .bind(&r.csrf_token)
        .bind(us(r.expires_at))
        .execute(&self.db.pool)
        .await
        .map_err(err)?;
        Ok(())
    }

    async fn get(&self, token_hash: &str) -> Result<Option<SessionRecord>> {
        sqlx::query(
            "SELECT token_hash, username, csrf_token, expires_us FROM dse_session \
             WHERE token_hash = ? AND expires_us > ?",
        )
        .bind(token_hash)
        .bind(us(Utc::now()))
        .fetch_optional(&self.db.pool)
        .await
        .map_err(err)?
        .map(|r| {
            Ok(SessionRecord {
                token_hash: r.get("token_hash"),
                username: r.get("username"),
                csrf_token: r.get("csrf_token"),
                expires_at: from_us(r.get("expires_us"))?,
            })
        })
        .transpose()
    }

    async fn delete(&self, token_hash: &str) -> Result<()> {
        sqlx::query("DELETE FROM dse_session WHERE token_hash = ?")
            .bind(token_hash)
            .execute(&self.db.pool)
            .await
            .map_err(err)?;
        Ok(())
    }

    async fn delete_for_user(&self, username: &str) -> Result<()> {
        sqlx::query("DELETE FROM dse_session WHERE username = ?")
            .bind(username)
            .execute(&self.db.pool)
            .await
            .map_err(err)?;
        Ok(())
    }

    async fn prune_expired(&self, batch_limit: usize) -> Result<u64> {
        if batch_limit == 0 {
            return Ok(0);
        }
        // One statement holds the write lock, so concurrent pruners delete disjoint rows.
        let res = sqlx::query(
            "DELETE FROM dse_session WHERE token_hash IN ( \
                SELECT token_hash FROM dse_session WHERE expires_us <= ? \
                ORDER BY expires_us LIMIT ?)",
        )
        .bind(us(Utc::now()))
        .bind(i64::try_from(batch_limit).unwrap_or(i64::MAX))
        .execute(&self.db.pool)
        .await
        .map_err(err)?;
        Ok(res.rows_affected())
    }
}

/// [`ApiTokenStore`] on `dse_api_token` (token hashes only).
#[derive(Clone)]
pub struct SqliteApiTokenStore {
    db: SqliteDb,
}

fn token_row(r: &SqliteRow) -> Result<ApiTokenRecord> {
    Ok(ApiTokenRecord {
        id: to_u64(r.get("id"))?,
        name: r.get("name"),
        token_hash: r.get("token_hash"),
        owner_user: r.get("owner_user"),
        role: Role::parse(r.get::<&str, _>("role"))?,
        created_by: r.get("created_by"),
        created_at: from_us(r.get("created_us"))?,
        expires_at: from_us(r.get("expires_us"))?,
        last_used_at: opt_from_us(r.get("last_used_us"))?,
        revoked_at: opt_from_us(r.get("revoked_us"))?,
    })
}

#[async_trait]
impl ApiTokenStore for SqliteApiTokenStore {
    async fn insert(&self, r: ApiTokenRecord) -> Result<ApiTokenRecord> {
        let row = sqlx::query(
            "INSERT INTO dse_api_token (name, token_hash, owner_user, role, created_by, \
             created_us, expires_us, last_used_us, revoked_us) \
             VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?) RETURNING *",
        )
        .bind(&r.name)
        .bind(&r.token_hash)
        .bind(&r.owner_user)
        .bind(r.role.as_str())
        .bind(&r.created_by)
        .bind(us(r.created_at))
        .bind(us(r.expires_at))
        .bind(r.last_used_at.map(us))
        .bind(r.revoked_at.map(us))
        .fetch_one(&self.db.pool)
        .await
        .map_err(err)?;
        token_row(&row)
    }

    async fn list(&self) -> Result<Vec<ApiTokenRecord>> {
        sqlx::query("SELECT * FROM dse_api_token ORDER BY id DESC")
            .fetch_all(&self.db.pool)
            .await
            .map_err(err)?
            .iter()
            .map(token_row)
            .collect()
    }

    async fn get_by_id(&self, id: u64) -> Result<Option<ApiTokenRecord>> {
        let Some(id) = id_i64(id) else {
            return Ok(None);
        };
        sqlx::query("SELECT * FROM dse_api_token WHERE id = ?")
            .bind(id)
            .fetch_optional(&self.db.pool)
            .await
            .map_err(err)?
            .as_ref()
            .map(token_row)
            .transpose()
    }

    async fn get_by_hash(&self, token_hash: &str) -> Result<Option<ApiTokenRecord>> {
        sqlx::query("SELECT * FROM dse_api_token WHERE token_hash = ?")
            .bind(token_hash)
            .fetch_optional(&self.db.pool)
            .await
            .map_err(err)?
            .as_ref()
            .map(token_row)
            .transpose()
    }

    async fn touch_last_used(&self, id: u64, used_at: DateTime<Utc>) -> Result<()> {
        let Some(id) = id_i64(id) else {
            return Ok(());
        };
        sqlx::query("UPDATE dse_api_token SET last_used_us = ? WHERE id = ?")
            .bind(us(used_at))
            .bind(id)
            .execute(&self.db.pool)
            .await
            .map_err(err)?;
        Ok(())
    }

    async fn revoke(&self, id: u64, revoked_at: DateTime<Utc>) -> Result<ApiTokenRecord> {
        let id = id_i64(id).ok_or(Error::NotFound)?;
        let row = sqlx::query(
            "UPDATE dse_api_token SET revoked_us = COALESCE(revoked_us, ?) \
             WHERE id = ? RETURNING *",
        )
        .bind(us(revoked_at))
        .bind(id)
        .fetch_optional(&self.db.pool)
        .await
        .map_err(err)?
        .ok_or(Error::NotFound)?;
        token_row(&row)
    }
}

/// [`ApprovalStore`] on `dse_approval`; transitions are one conditional UPDATE.
#[derive(Clone)]
pub struct SqliteApprovalStore {
    db: SqliteDb,
}

fn approval_row(r: &SqliteRow) -> Result<ApprovalRequest> {
    Ok(ApprovalRequest {
        id: to_u64(r.get("id"))?,
        action: DangerousAction::parse(r.get::<&str, _>("action"))?,
        target_table: r.get("target_table"),
        params: parse_json(r.get::<&str, _>("params"))?,
        reason: r.get("reason"),
        requested_by: r.get("requested_by"),
        requested_at: from_us(r.get("requested_us"))?,
        status: ApprovalStatus::parse(r.get::<&str, _>("status"))?,
        decided_by: r.get("decided_by"),
        decided_at: opt_from_us(r.get("decided_us"))?,
        decision_note: r.get("decision_note"),
        emergency: r.get("emergency"),
        execution_stub: r.get("execution_stub"),
    })
}

#[async_trait]
impl ApprovalStore for SqliteApprovalStore {
    async fn list(&self) -> Result<Vec<ApprovalRequest>> {
        sqlx::query("SELECT * FROM dse_approval ORDER BY id DESC")
            .fetch_all(&self.db.pool)
            .await
            .map_err(err)?
            .iter()
            .map(approval_row)
            .collect()
    }

    async fn list_page(&self, before: Option<u64>, limit: usize) -> Result<Vec<ApprovalRequest>> {
        let before = before.map_or(i64::MAX, |b| i64::try_from(b).unwrap_or(i64::MAX));
        sqlx::query("SELECT * FROM dse_approval WHERE id < ? ORDER BY id DESC LIMIT ?")
            .bind(before)
            .bind(i64::try_from(limit).unwrap_or(i64::MAX))
            .fetch_all(&self.db.pool)
            .await
            .map_err(err)?
            .iter()
            .map(approval_row)
            .collect()
    }

    async fn get(&self, id: u64) -> Result<Option<ApprovalRequest>> {
        let Some(id) = id_i64(id) else {
            return Ok(None);
        };
        sqlx::query("SELECT * FROM dse_approval WHERE id = ?")
            .bind(id)
            .fetch_optional(&self.db.pool)
            .await
            .map_err(err)?
            .as_ref()
            .map(approval_row)
            .transpose()
    }

    async fn pending_count(&self) -> Result<usize> {
        let n: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM dse_approval WHERE status = ?")
            .bind(ApprovalStatus::Pending.as_str())
            .fetch_one(&self.db.pool)
            .await
            .map_err(err)?;
        usize::try_from(n).map_err(|_| Error::Overflow)
    }

    async fn insert(&self, r: ApprovalRequest) -> Result<ApprovalRequest> {
        let row = sqlx::query(
            "INSERT INTO dse_approval (action, target_table, params, reason, requested_by, \
             requested_us, status, decided_by, decided_us, decision_note, emergency, \
             execution_stub) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?) RETURNING *",
        )
        .bind(r.action.as_str())
        .bind(&r.target_table)
        .bind(json_text(&r.params)?)
        .bind(&r.reason)
        .bind(&r.requested_by)
        .bind(us(r.requested_at))
        .bind(r.status.as_str())
        .bind(&r.decided_by)
        .bind(r.decided_at.map(us))
        .bind(&r.decision_note)
        .bind(r.emergency)
        .bind(&r.execution_stub)
        .fetch_one(&self.db.pool)
        .await
        .map_err(err)?;
        approval_row(&row)
    }

    async fn transition(
        &self,
        id: u64,
        expected: ApprovalStatus,
        updated: ApprovalRequest,
    ) -> Result<ApprovalRequest> {
        let id_i = id_i64(id).ok_or(Error::NotFound)?;
        let row = sqlx::query(
            "UPDATE dse_approval SET status = ?, decided_by = ?, decided_us = ?, \
             decision_note = ?, execution_stub = ? WHERE id = ? AND status = ? RETURNING *",
        )
        .bind(updated.status.as_str())
        .bind(&updated.decided_by)
        .bind(updated.decided_at.map(us))
        .bind(&updated.decision_note)
        .bind(&updated.execution_stub)
        .bind(id_i)
        .bind(expected.as_str())
        .fetch_optional(&self.db.pool)
        .await
        .map_err(err)?;
        match row {
            Some(r) => approval_row(&r),
            None if self.get(id).await?.is_some() => Err(Error::Conflict),
            None => Err(Error::NotFound),
        }
    }
}
