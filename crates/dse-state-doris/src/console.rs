//! Apache Doris console stores (`metaStore.mode=doris` / `auditStore.mode=doris`): audit,
//! sessions, API tokens and approval requests, next to [`crate::DorisConfigStore`].
//!
//! # Single-writer concurrency assumption
//! Doris has no row locks, no multi-statement transactions and no conditional update, so ids are
//! allocated as `MAX(id) + 1` and compare-and-set steps (approval transitions, token revoke) are
//! read-check-write, all serialized by an in-process lock. That is safe for one writer process.
//! As with the config store, every meta write must go through that one writer (the k8s leader,
//! or the only server replica); several writing server replicas on one Doris database are not
//! supported.
//!
//! Tables are UNIQUE KEY merge-on-write; timestamps are stored as microseconds since the epoch
//! and JSON as text. `dse_audit` is only ever inserted into.
use crate::{DorisMetaOptions, backend_err, quote_sql_string as q, validate_ident};
use async_trait::async_trait;
use chrono::{DateTime, TimeZone, Utc};
use dse_core::console::*;
use dse_core::{Error, Result};
use mysql_async::prelude::Queryable;
use mysql_async::{Conn, Pool, Row};
use serde_json::Value;
use std::sync::Arc;
use tokio::sync::Mutex;

pub const AUDIT_TABLE: &str = "dse_audit";
pub const APPROVAL_TABLE: &str = "dse_approval";
pub const SESSION_TABLE: &str = "dse_session";
pub const API_TOKEN_TABLE: &str = "dse_api_token";

/// Rows per `IN (...)` list in batched deletes.
const DELETE_CHUNK: usize = 500;

fn props(replication_num: u32) -> String {
    format!(
        "PROPERTIES (\"replication_num\" = \"{replication_num}\", \
         \"enable_unique_key_merge_on_write\" = \"true\")"
    )
}

/// DDL for the four console tables in `opts.database`.
pub fn console_table_ddls(opts: &DorisMetaOptions) -> Result<Vec<String>> {
    opts.validate()?;
    let db = validate_ident(&opts.database)?;
    let p = props(opts.replication_num);
    Ok(vec![
        format!(
            "CREATE TABLE IF NOT EXISTS `{db}`.`{AUDIT_TABLE}` (\
             `id` BIGINT NOT NULL, `ts_us` BIGINT NOT NULL, `actor` STRING NOT NULL, \
             `role` STRING NOT NULL, `action` STRING NOT NULL, `target` STRING NOT NULL, \
             `before_val` STRING NULL, `after_val` STRING NULL, `result` STRING NOT NULL, \
             `emergency` BOOLEAN NOT NULL, `reason` STRING NULL) \
             UNIQUE KEY (`id`) DISTRIBUTED BY HASH (`id`) BUCKETS 1 {p}"
        ),
        format!(
            "CREATE TABLE IF NOT EXISTS `{db}`.`{APPROVAL_TABLE}` (\
             `id` BIGINT NOT NULL, `action` STRING NOT NULL, `target_table` STRING NOT NULL, \
             `params` STRING NOT NULL, `reason` STRING NOT NULL, `requested_by` STRING NOT NULL, \
             `requested_us` BIGINT NOT NULL, `status` STRING NOT NULL, \
             `decided_by` STRING NULL, `decided_us` BIGINT NULL, `decision_note` STRING NULL, \
             `emergency` BOOLEAN NOT NULL, `execution_stub` STRING NULL) \
             UNIQUE KEY (`id`) DISTRIBUTED BY HASH (`id`) BUCKETS 1 {p}"
        ),
        format!(
            "CREATE TABLE IF NOT EXISTS `{db}`.`{SESSION_TABLE}` (\
             `token_hash` VARCHAR(256) NOT NULL, `username` STRING NOT NULL, \
             `csrf_token` STRING NOT NULL, `expires_us` BIGINT NOT NULL) \
             UNIQUE KEY (`token_hash`) DISTRIBUTED BY HASH (`token_hash`) BUCKETS 1 {p}"
        ),
        format!(
            "CREATE TABLE IF NOT EXISTS `{db}`.`{API_TOKEN_TABLE}` (\
             `id` BIGINT NOT NULL, `name` STRING NOT NULL, `token_hash` STRING NOT NULL, \
             `owner_user` STRING NOT NULL, `role` STRING NOT NULL, `created_by` STRING NOT NULL, \
             `created_us` BIGINT NOT NULL, `expires_us` BIGINT NOT NULL, \
             `last_used_us` BIGINT NULL, `revoked_us` BIGINT NULL) \
             UNIQUE KEY (`id`) DISTRIBUTED BY HASH (`id`) BUCKETS 1 {p}"
        ),
    ])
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
fn opt_q(v: Option<&str>) -> String {
    v.map_or_else(|| "NULL".into(), q)
}
fn opt_i(v: Option<i64>) -> String {
    v.map_or_else(|| "NULL".into(), |v| v.to_string())
}
fn json_q(v: &Value) -> Result<String> {
    Ok(q(&serde_json::to_string(v).map_err(backend_err)?))
}
fn opt_json_q(v: Option<&Value>) -> Result<String> {
    v.map_or_else(|| Ok("NULL".into()), json_q)
}
fn parse_json(s: &str) -> Result<Value> {
    serde_json::from_str(s).map_err(backend_err)
}
fn to_u64(v: i64) -> Result<u64> {
    u64::try_from(v).map_err(|_| Error::Overflow)
}
/// Ids above `i64::MAX` cannot exist, so they read as missing.
fn id_i64(id: u64) -> Option<i64> {
    i64::try_from(id).ok().filter(|v| *v > 0)
}

/// Typed access to a result row by column index.
struct Cols(Row);
impl Cols {
    fn get<T: mysql_async::prelude::FromValue>(&mut self, i: usize) -> Result<T> {
        self.0
            .take_opt::<T, _>(i)
            .ok_or_else(|| Error::Backend(format!("missing column {i}")))?
            .map_err(backend_err)
    }
}

/// Shared connection pool, database and table names for the console stores.
#[derive(Clone)]
struct Db {
    pool: Pool,
    database: String,
}

impl Db {
    fn t(&self, table: &str) -> String {
        format!("`{}`.`{table}`", self.database)
    }
    async fn conn(&self) -> Result<Conn> {
        self.pool.get_conn().await.map_err(backend_err)
    }
    async fn rows(&self, sql: String) -> Result<Vec<Cols>> {
        let rows: Vec<Row> = self.conn().await?.query(sql).await.map_err(backend_err)?;
        Ok(rows.into_iter().map(Cols).collect())
    }
    async fn exec(&self, sql: String) -> Result<()> {
        self.conn()
            .await?
            .query_drop(sql)
            .await
            .map_err(backend_err)
    }
    async fn scalar_i64(&self, sql: String) -> Result<i64> {
        let v: Option<i64> = self
            .conn()
            .await?
            .query_first(sql)
            .await
            .map_err(backend_err)?;
        Ok(v.unwrap_or(0))
    }
    async fn next_id(&self, table: &str) -> Result<i64> {
        let max = self
            .scalar_i64(format!(
                "SELECT COALESCE(MAX(`id`), 0) FROM {}",
                self.t(table)
            ))
            .await?;
        max.checked_add(1).ok_or(Error::Overflow)
    }
}

/// Factory for the Doris console stores; [`DorisConsoleStores::new`] creates the tables.
#[derive(Clone)]
pub struct DorisConsoleStores {
    db: Db,
}

impl DorisConsoleStores {
    pub async fn new(pool: Pool, opts: &DorisMetaOptions) -> Result<Self> {
        let ddls = console_table_ddls(opts)?;
        let mut conn = pool.get_conn().await.map_err(backend_err)?;
        for ddl in ddls {
            conn.query_drop(ddl).await.map_err(backend_err)?;
        }
        drop(conn);
        Ok(Self {
            db: Db {
                pool,
                database: opts.database.clone(),
            },
        })
    }
    pub fn audit_store(&self) -> DorisAuditStore {
        DorisAuditStore {
            db: self.db.clone(),
            lock: Arc::default(),
        }
    }
    pub fn session_store(&self) -> DorisSessionStore {
        DorisSessionStore {
            db: self.db.clone(),
            lock: Arc::default(),
        }
    }
    pub fn api_token_store(&self) -> DorisApiTokenStore {
        DorisApiTokenStore {
            db: self.db.clone(),
            lock: Arc::default(),
        }
    }
    pub fn approval_store(&self) -> DorisApprovalStore {
        DorisApprovalStore {
            db: self.db.clone(),
            lock: Arc::default(),
        }
    }
}

// ---------------------------------------------------------------------------
// Audit
// ---------------------------------------------------------------------------

/// Append-only Doris [`AuditStore`].
#[derive(Clone)]
pub struct DorisAuditStore {
    db: Db,
    lock: Arc<Mutex<()>>,
}

const AUDIT_COLS: &str = "`id`, `ts_us`, `actor`, `role`, `action`, `target`, `before_val`, \
                          `after_val`, `result`, `emergency`, `reason`";

fn audit_row(mut r: Cols) -> Result<AuditEntry> {
    Ok(AuditEntry {
        id: to_u64(r.get(0)?)?,
        timestamp: from_us(r.get(1)?)?,
        actor: r.get(2)?,
        role: Role::parse(&r.get::<String>(3)?)?,
        action: r.get(4)?,
        target: r.get(5)?,
        before: r
            .get::<Option<String>>(6)?
            .as_deref()
            .map(parse_json)
            .transpose()?,
        after: r
            .get::<Option<String>>(7)?
            .as_deref()
            .map(parse_json)
            .transpose()?,
        result: r.get(8)?,
        emergency: r.get(9)?,
        reason: r.get(10)?,
    })
}

#[async_trait]
impl AuditStore for DorisAuditStore {
    async fn append(&self, e: AuditEntry) -> Result<u64> {
        let _guard = self.lock.lock().await;
        let id = self.db.next_id(AUDIT_TABLE).await?;
        self.db
            .exec(format!(
                "INSERT INTO {} ({AUDIT_COLS}) VALUES ({id}, {}, {}, {}, {}, {}, {}, {}, {}, {}, {})",
                self.db.t(AUDIT_TABLE),
                us(e.timestamp),
                q(&e.actor),
                q(e.role.as_str()),
                q(&e.action),
                q(&e.target),
                opt_json_q(e.before.as_ref())?,
                opt_json_q(e.after.as_ref())?,
                q(&e.result),
                e.emergency,
                opt_q(e.reason.as_deref()),
            ))
            .await?;
        to_u64(id)
    }

    async fn list(&self, limit: usize) -> Result<Vec<AuditEntry>> {
        let lim = if limit == 0 {
            String::new()
        } else {
            format!(" LIMIT {limit}")
        };
        self.db
            .rows(format!(
                "SELECT {AUDIT_COLS} FROM {} ORDER BY `id` DESC{lim}",
                self.db.t(AUDIT_TABLE)
            ))
            .await?
            .into_iter()
            .map(audit_row)
            .collect()
    }

    async fn count(&self) -> Result<u64> {
        to_u64(
            self.db
                .scalar_i64(format!("SELECT COUNT(*) FROM {}", self.db.t(AUDIT_TABLE)))
                .await?,
        )
    }
}

// ---------------------------------------------------------------------------
// Sessions
// ---------------------------------------------------------------------------

/// Doris [`SessionStore`] (token hashes only).
#[derive(Clone)]
pub struct DorisSessionStore {
    db: Db,
    /// Serializes prunes and per-user deletes so concurrent callers count each row once.
    lock: Arc<Mutex<()>>,
}

impl DorisSessionStore {
    async fn delete_hashes(&self, hashes: &[String]) -> Result<()> {
        for chunk in hashes.chunks(DELETE_CHUNK) {
            let list = chunk.iter().map(|h| q(h)).collect::<Vec<_>>().join(", ");
            self.db
                .exec(format!(
                    "DELETE FROM {} WHERE `token_hash` IN ({list})",
                    self.db.t(SESSION_TABLE)
                ))
                .await?;
        }
        Ok(())
    }
    async fn hashes(&self, filter: String) -> Result<Vec<String>> {
        self.db
            .rows(format!(
                "SELECT `token_hash` FROM {} WHERE {filter}",
                self.db.t(SESSION_TABLE)
            ))
            .await?
            .into_iter()
            .map(|mut r| r.get(0))
            .collect()
    }
}

#[async_trait]
impl SessionStore for DorisSessionStore {
    async fn put(&self, r: SessionRecord) -> Result<()> {
        self.db
            .exec(format!(
                "INSERT INTO {} (`token_hash`, `username`, `csrf_token`, `expires_us`) \
                 VALUES ({}, {}, {}, {})",
                self.db.t(SESSION_TABLE),
                q(&r.token_hash),
                q(&r.username),
                q(&r.csrf_token),
                us(r.expires_at)
            ))
            .await
    }

    async fn get(&self, token_hash: &str) -> Result<Option<SessionRecord>> {
        let Some(mut r) = self
            .db
            .rows(format!(
                "SELECT `token_hash`, `username`, `csrf_token`, `expires_us` FROM {} \
                 WHERE `token_hash` = {} AND `expires_us` > {}",
                self.db.t(SESSION_TABLE),
                q(token_hash),
                us(Utc::now())
            ))
            .await?
            .pop()
        else {
            return Ok(None);
        };
        Ok(Some(SessionRecord {
            token_hash: r.get(0)?,
            username: r.get(1)?,
            csrf_token: r.get(2)?,
            expires_at: from_us(r.get(3)?)?,
        }))
    }

    async fn delete(&self, token_hash: &str) -> Result<()> {
        self.delete_hashes(&[token_hash.to_string()]).await
    }

    async fn delete_for_user(&self, username: &str) -> Result<()> {
        let _guard = self.lock.lock().await;
        let hashes = self.hashes(format!("`username` = {}", q(username))).await?;
        self.delete_hashes(&hashes).await
    }

    async fn prune_expired(&self, batch_limit: usize) -> Result<u64> {
        if batch_limit == 0 {
            return Ok(0);
        }
        let _guard = self.lock.lock().await;
        let hashes = self
            .hashes(format!(
                "`expires_us` <= {} ORDER BY `expires_us` LIMIT {batch_limit}",
                us(Utc::now())
            ))
            .await?;
        self.delete_hashes(&hashes).await?;
        Ok(hashes.len() as u64)
    }
}

// ---------------------------------------------------------------------------
// API tokens
// ---------------------------------------------------------------------------

/// Doris [`ApiTokenStore`] (token hashes only).
#[derive(Clone)]
pub struct DorisApiTokenStore {
    db: Db,
    lock: Arc<Mutex<()>>,
}

const TOKEN_COLS: &str = "`id`, `name`, `token_hash`, `owner_user`, `role`, `created_by`, \
                          `created_us`, `expires_us`, `last_used_us`, `revoked_us`";

fn token_row(mut r: Cols) -> Result<ApiTokenRecord> {
    Ok(ApiTokenRecord {
        id: to_u64(r.get(0)?)?,
        name: r.get(1)?,
        token_hash: r.get(2)?,
        owner_user: r.get(3)?,
        role: Role::parse(&r.get::<String>(4)?)?,
        created_by: r.get(5)?,
        created_at: from_us(r.get(6)?)?,
        expires_at: from_us(r.get(7)?)?,
        last_used_at: opt_from_us(r.get(8)?)?,
        revoked_at: opt_from_us(r.get(9)?)?,
    })
}

impl DorisApiTokenStore {
    async fn select(&self, filter: &str) -> Result<Vec<ApiTokenRecord>> {
        self.db
            .rows(format!(
                "SELECT {TOKEN_COLS} FROM {} {filter}",
                self.db.t(API_TOKEN_TABLE)
            ))
            .await?
            .into_iter()
            .map(token_row)
            .collect()
    }

    /// Insert or replace the whole row (UNIQUE KEY upsert).
    async fn write(&self, r: &ApiTokenRecord, id: i64) -> Result<()> {
        self.db
            .exec(format!(
                "INSERT INTO {} ({TOKEN_COLS}) VALUES ({id}, {}, {}, {}, {}, {}, {}, {}, {}, {})",
                self.db.t(API_TOKEN_TABLE),
                q(&r.name),
                q(&r.token_hash),
                q(&r.owner_user),
                q(r.role.as_str()),
                q(&r.created_by),
                us(r.created_at),
                us(r.expires_at),
                opt_i(r.last_used_at.map(us)),
                opt_i(r.revoked_at.map(us)),
            ))
            .await
    }
}

#[async_trait]
impl ApiTokenStore for DorisApiTokenStore {
    async fn insert(&self, r: ApiTokenRecord) -> Result<ApiTokenRecord> {
        let _guard = self.lock.lock().await;
        if !self
            .select(&format!("WHERE `token_hash` = {}", q(&r.token_hash)))
            .await?
            .is_empty()
        {
            return Err(Error::Conflict);
        }
        let id = self.db.next_id(API_TOKEN_TABLE).await?;
        self.write(&r, id).await?;
        Ok(ApiTokenRecord {
            id: to_u64(id)?,
            ..r
        })
    }

    async fn list(&self) -> Result<Vec<ApiTokenRecord>> {
        self.select("ORDER BY `id` DESC").await
    }

    async fn get_by_id(&self, id: u64) -> Result<Option<ApiTokenRecord>> {
        let Some(id) = id_i64(id) else {
            return Ok(None);
        };
        Ok(self.select(&format!("WHERE `id` = {id}")).await?.pop())
    }

    async fn get_by_hash(&self, token_hash: &str) -> Result<Option<ApiTokenRecord>> {
        Ok(self
            .select(&format!("WHERE `token_hash` = {}", q(token_hash)))
            .await?
            .pop())
    }

    async fn touch_last_used(&self, id: u64, used_at: DateTime<Utc>) -> Result<()> {
        let _guard = self.lock.lock().await;
        let Some(mut r) = self.get_by_id(id).await? else {
            return Ok(());
        };
        r.last_used_at = Some(used_at);
        self.write(&r, id_i64(id).ok_or(Error::NotFound)?).await
    }

    async fn revoke(&self, id: u64, revoked_at: DateTime<Utc>) -> Result<ApiTokenRecord> {
        let _guard = self.lock.lock().await;
        let mut r = self.get_by_id(id).await?.ok_or(Error::NotFound)?;
        if r.revoked_at.is_none() {
            r.revoked_at = Some(revoked_at);
            self.write(&r, id_i64(id).ok_or(Error::NotFound)?).await?;
        }
        Ok(r)
    }
}

// ---------------------------------------------------------------------------
// Approvals
// ---------------------------------------------------------------------------

/// Doris [`ApprovalStore`]; transitions are read-check-write under the writer's lock.
#[derive(Clone)]
pub struct DorisApprovalStore {
    db: Db,
    lock: Arc<Mutex<()>>,
}

const APPROVAL_COLS: &str = "`id`, `action`, `target_table`, `params`, `reason`, \
                             `requested_by`, `requested_us`, `status`, `decided_by`, \
                             `decided_us`, `decision_note`, `emergency`, `execution_stub`";

fn approval_row(mut r: Cols) -> Result<ApprovalRequest> {
    Ok(ApprovalRequest {
        id: to_u64(r.get(0)?)?,
        action: DangerousAction::parse(&r.get::<String>(1)?)?,
        target_table: r.get(2)?,
        params: parse_json(&r.get::<String>(3)?)?,
        reason: r.get(4)?,
        requested_by: r.get(5)?,
        requested_at: from_us(r.get(6)?)?,
        status: ApprovalStatus::parse(&r.get::<String>(7)?)?,
        decided_by: r.get(8)?,
        decided_at: opt_from_us(r.get(9)?)?,
        decision_note: r.get(10)?,
        emergency: r.get(11)?,
        execution_stub: r.get(12)?,
    })
}

impl DorisApprovalStore {
    async fn select(&self, filter: &str) -> Result<Vec<ApprovalRequest>> {
        self.db
            .rows(format!(
                "SELECT {APPROVAL_COLS} FROM {} {filter}",
                self.db.t(APPROVAL_TABLE)
            ))
            .await?
            .into_iter()
            .map(approval_row)
            .collect()
    }

    async fn write(&self, r: &ApprovalRequest, id: i64) -> Result<()> {
        self.db
            .exec(format!(
                "INSERT INTO {} ({APPROVAL_COLS}) VALUES \
                 ({id}, {}, {}, {}, {}, {}, {}, {}, {}, {}, {}, {}, {})",
                self.db.t(APPROVAL_TABLE),
                q(r.action.as_str()),
                q(&r.target_table),
                json_q(&r.params)?,
                q(&r.reason),
                q(&r.requested_by),
                us(r.requested_at),
                q(r.status.as_str()),
                opt_q(r.decided_by.as_deref()),
                opt_i(r.decided_at.map(us)),
                opt_q(r.decision_note.as_deref()),
                r.emergency,
                opt_q(r.execution_stub.as_deref()),
            ))
            .await
    }
}

#[async_trait]
impl ApprovalStore for DorisApprovalStore {
    async fn list(&self) -> Result<Vec<ApprovalRequest>> {
        self.select("ORDER BY `id` DESC").await
    }

    async fn list_page(&self, before: Option<u64>, limit: usize) -> Result<Vec<ApprovalRequest>> {
        if limit == 0 {
            return Ok(Vec::new());
        }
        let filter = match before {
            Some(b) => format!("WHERE `id` < {}", i64::try_from(b).unwrap_or(i64::MAX)),
            None => String::new(),
        };
        self.select(&format!("{filter} ORDER BY `id` DESC LIMIT {limit}"))
            .await
    }

    async fn get(&self, id: u64) -> Result<Option<ApprovalRequest>> {
        let Some(id) = id_i64(id) else {
            return Ok(None);
        };
        Ok(self.select(&format!("WHERE `id` = {id}")).await?.pop())
    }

    async fn pending_count(&self) -> Result<usize> {
        let n = self
            .db
            .scalar_i64(format!(
                "SELECT COUNT(*) FROM {} WHERE `status` = {}",
                self.db.t(APPROVAL_TABLE),
                q(ApprovalStatus::Pending.as_str())
            ))
            .await?;
        usize::try_from(n).map_err(|_| Error::Overflow)
    }

    async fn insert(&self, r: ApprovalRequest) -> Result<ApprovalRequest> {
        let _guard = self.lock.lock().await;
        let id = self.db.next_id(APPROVAL_TABLE).await?;
        self.write(&r, id).await?;
        Ok(ApprovalRequest {
            id: to_u64(id)?,
            ..r
        })
    }

    async fn transition(
        &self,
        id: u64,
        expected: ApprovalStatus,
        updated: ApprovalRequest,
    ) -> Result<ApprovalRequest> {
        let _guard = self.lock.lock().await;
        let cur = self.get(id).await?.ok_or(Error::NotFound)?;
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
        self.write(&next, id_i64(id).ok_or(Error::NotFound)?)
            .await?;
        Ok(next)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn console_ddls_are_unique_key_mow_tables_in_the_configured_database() {
        let opts = DorisMetaOptions::default().with_database("meta_db");
        let ddls = console_table_ddls(&opts).unwrap();
        assert_eq!(ddls.len(), 4);
        for (ddl, table) in
            ddls.iter()
                .zip([AUDIT_TABLE, APPROVAL_TABLE, SESSION_TABLE, API_TOKEN_TABLE])
        {
            assert!(ddl.contains(&format!("`meta_db`.`{table}`")), "{ddl}");
            assert!(ddl.contains("enable_unique_key_merge_on_write"), "{ddl}");
        }
        assert!(console_table_ddls(&DorisMetaOptions::default().with_database("bad-db")).is_err());
    }
}
