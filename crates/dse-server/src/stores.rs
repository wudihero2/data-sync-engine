//! Store bundle types, the checkpoint-store settings, and the PostgreSQL implementations of
//! [`AuditStore`], [`ApprovalStore`], [`SessionStore`] and [`ApiTokenStore`]. How the bundle is
//! assembled from independently selected stores is in [`crate::store_select`]; the two fixed
//! bundles below are the all-in-one shortcuts used by tests:
//!
//! - `local` mode uses [`dse_coord_local::Local`] directly for `ConfigStore`, `StateStore`,
//!   `LeaseStore`, `LeaderElection`, `WorkQueue`, `WorkerRegistry`, and `RuntimeInspector`,
//!   alongside [`InMemoryAuditStore`], [`InMemoryApprovalStore`], and [`InMemorySessionStore`].
//! - `pg` mode uses [`dse_coord_pg::PgCoord`] and [`dse_state_pg::PgStateStore`] directly for
//!   all coordination, state, worker registry, and runtime inspection traits, runs idempotent
//!   console migrations (`migrations/001_console.sql`) for `dse_audit` (append-only),
//!   `dse_approval`, and `dse_session` (hashed tokens only).

use crate::approval::{
    ApprovalRequest, ApprovalStatus, ApprovalStore, DangerousAction, InMemoryApprovalStore,
};
use crate::audit::{AuditEntry, AuditStore, InMemoryAuditStore};
use crate::auth::{InMemorySessionStore, Role, SessionRecord, SessionStore};
use crate::meta::{LocalMetaRevisionStore, MetaRevisionStore, PgMetaRevisionStore};
use crate::tokens::{ApiTokenRecord, ApiTokenStore, InMemoryApiTokenStore};
use async_trait::async_trait;
use dse_coord_local::Local;
use dse_coord_pg::PgCoord;
use dse_core::traits::{
    ConfigStore, LeaderElection, LeaseStore, RuntimeInspector, SecretProvider, StateStore,
    WorkQueue, WorkerRegistry,
};
use dse_core::{Error, Result};
use dse_state_pg::PgStateStore;
use sqlx::postgres::PgPoolOptions;
use sqlx::{PgPool, Row};
use std::sync::Arc;

/// Storage backend mode selected via CLI `--store-mode` or `DSE_STORE_MODE`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StoreMode {
    Local,
    Pg,
    /// Kubernetes coordination: the server is an RPC client of the elected worker leader.
    K8s,
    S3,
}

impl StoreMode {
    pub fn parse(s: &str) -> Result<Self> {
        match s.trim().to_ascii_lowercase().as_str() {
            "local" => Ok(Self::Local),
            "pg" | "postgres" | "postgresql" => Ok(Self::Pg),
            "s3" => Ok(Self::S3),
            "k8s" | "kubernetes" => Ok(Self::K8s),
            other => Err(Error::InvalidInput(format!(
                "unsupported coordination mode '{other}' (expected local, pg, s3 or k8s)"
            ))),
        }
    }

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Local => "local",
            Self::Pg => "pg",
            Self::K8s => "k8s",
            Self::S3 => "s3",
        }
    }
}

/// Configuration for building the server's storage bundle.
#[derive(Clone)]
pub struct StoreConfig {
    pub mode: StoreMode,
    /// PostgreSQL connection URL (`DSE_PG_URL`); required when `mode == StoreMode::Pg`.
    /// Never logged or rendered.
    pub pg_url: Option<String>,
    /// Optional PostgreSQL schema (`DSE_PG_SCHEMA`) applied via `SET search_path TO <schema>`
    /// on every pooled connection.
    pub pg_schema: Option<String>,
    pub pg_max_connections: u32,
    /// Where the workers keep checkpoints (`DSE_STATE_STORE_MODE` and its settings); the
    /// console's checkpoint views and the Replay / Purge guards read them from there.
    pub state: StateStoreConfig,
    /// metaStore / auditStore selection (`DSE_META_STORE_MODE`, `DSE_AUDIT_STORE_MODE`).
    pub meta: crate::store_select::MetaSelection,
    /// Leader lookup and RPC settings for `mode == StoreMode::K8s`.
    pub k8s: crate::store_select::K8sClientConfig,
}

impl Default for StoreConfig {
    fn default() -> Self {
        Self {
            mode: StoreMode::Local,
            pg_url: None,
            pg_schema: None,
            pg_max_connections: 10,
            state: StateStoreConfig::default(),
            meta: Default::default(),
            k8s: Default::default(),
        }
    }
}

impl std::fmt::Debug for StoreConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("StoreConfig")
            .field("mode", &self.mode)
            .field("pg_url", &self.pg_url.as_ref().map(|_| "<redacted>"))
            .field("pg_schema", &self.pg_schema)
            .field("pg_max_connections", &self.pg_max_connections)
            .field("state", &self.state)
            .field("meta", &self.meta)
            .field("k8s", &self.k8s)
            .finish()
    }
}

pub(crate) fn validate_pg_schema(raw: &str) -> Result<String> {
    let trimmed = raw.trim();
    if trimmed.is_empty()
        || trimmed.len() > 63
        || !trimmed
            .chars()
            .next()
            .is_some_and(|c| c.is_ascii_alphabetic() || c == '_')
        || !trimmed
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '_')
    {
        return Err(Error::InvalidInput(format!(
            "invalid PostgreSQL schema identifier '{raw}'"
        )));
    }
    Ok(trimmed.to_string())
}

// ---------------------------------------------------------------------------
// PostgreSQL stores: migrations, PgAuditStore, PgApprovalStore, PgSessionStore
// ---------------------------------------------------------------------------

fn pg_err(e: sqlx::Error) -> Error {
    Error::Backend(e.to_string())
}

/// Longest a console store transaction may sit idle between statements before PostgreSQL ends
/// it (`idle_in_transaction_session_timeout`).
pub const PG_TX_IDLE_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(5);

/// Begin a console store transaction. PostgreSQL ends it once it sits idle for
/// [`PG_TX_IDLE_TIMEOUT`]: a pod frozen inside one (SIGSTOP, VM pause, long GC) would otherwise
/// keep its locks (for example the console migration's advisory lock) and block every other pod
/// until it resumes. Use it for every multi-statement transaction in the console stores.
#[doc(hidden)]
pub async fn begin_pg_tx(pool: &PgPool) -> Result<sqlx::Transaction<'static, sqlx::Postgres>> {
    let mut tx = pool.begin().await.map_err(pg_err)?;
    sqlx::query(&format!(
        "SET LOCAL idle_in_transaction_session_timeout = {}",
        PG_TX_IDLE_TIMEOUT.as_millis()
    ))
    .execute(&mut *tx)
    .await
    .map_err(pg_err)?;
    Ok(tx)
}

/// Run idempotent console migrations (`dse_audit` append-only table + trigger, `dse_approval`,
/// and `dse_session`) under a schema-scoped advisory transaction lock.
pub async fn run_console_migrations(pool: &PgPool) -> Result<()> {
    let mut tx = begin_pg_tx(pool).await?;
    sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended(current_schema() || $1, 0))")
        .bind("dse-server-console-migration")
        .execute(&mut *tx)
        .await
        .map_err(pg_err)?;
    sqlx::raw_sql(include_str!("../migrations/001_console.sql"))
        .execute(&mut *tx)
        .await
        .map_err(pg_err)?;
    tx.commit().await.map_err(pg_err)?;
    Ok(())
}

/// Strictly append-only PostgreSQL [`AuditStore`] backed by `dse_audit`.
///
/// Contains only `INSERT` and `SELECT` queries; `UPDATE` and `DELETE` are also blocked at the
/// database level by the `dse_audit_append_only` trigger.
#[derive(Clone)]
pub struct PgAuditStore {
    pool: PgPool,
}

impl PgAuditStore {
    pub fn from_pool(pool: PgPool) -> Self {
        Self { pool }
    }

    pub async fn new(pool: PgPool) -> Result<Self> {
        run_console_migrations(&pool).await?;
        Ok(Self { pool })
    }
}

#[async_trait]
impl AuditStore for PgAuditStore {
    async fn append(&self, entry: AuditEntry) -> Result<u64> {
        let id: i64 = sqlx::query_scalar(
            "INSERT INTO dse_audit \
             (ts, actor, role, action, target, before_val, after_val, result, emergency, reason) \
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10) \
             RETURNING id",
        )
        .bind(entry.timestamp)
        .bind(&entry.actor)
        .bind(entry.role.as_str())
        .bind(&entry.action)
        .bind(&entry.target)
        .bind(&entry.before)
        .bind(&entry.after)
        .bind(&entry.result)
        .bind(entry.emergency)
        .bind(&entry.reason)
        .fetch_one(&self.pool)
        .await
        .map_err(pg_err)?;
        u64::try_from(id).map_err(|_| Error::Overflow)
    }

    async fn list(&self, limit: usize) -> Result<Vec<AuditEntry>> {
        let rows = if limit == 0 {
            sqlx::query(
                "SELECT id, ts, actor, role, action, target, before_val, after_val, \
                        result, emergency, reason \
                 FROM dse_audit ORDER BY id DESC",
            )
            .fetch_all(&self.pool)
            .await
            .map_err(pg_err)?
        } else {
            let lim = i64::try_from(limit).map_err(|_| Error::Overflow)?;
            sqlx::query(
                "SELECT id, ts, actor, role, action, target, before_val, after_val, \
                        result, emergency, reason \
                 FROM dse_audit ORDER BY id DESC LIMIT $1",
            )
            .bind(lim)
            .fetch_all(&self.pool)
            .await
            .map_err(pg_err)?
        };

        let mut out = Vec::with_capacity(rows.len());
        for r in rows {
            let id = u64::try_from(r.get::<i64, _>("id")).map_err(|_| Error::Overflow)?;
            let role_str: String = r.get("role");
            let role = Role::parse(&role_str)?;
            out.push(AuditEntry {
                id,
                timestamp: r.get("ts"),
                actor: r.get("actor"),
                role,
                action: r.get("action"),
                target: r.get("target"),
                before: r.get("before_val"),
                after: r.get("after_val"),
                result: r.get("result"),
                emergency: r.get("emergency"),
                reason: r.get("reason"),
            });
        }
        Ok(out)
    }

    async fn count(&self) -> Result<u64> {
        let n: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM dse_audit")
            .fetch_one(&self.pool)
            .await
            .map_err(pg_err)?;
        u64::try_from(n).map_err(|_| Error::Overflow)
    }
}

/// PostgreSQL [`ApprovalStore`] backed by `dse_approval`.
#[derive(Clone)]
pub struct PgApprovalStore {
    pool: PgPool,
}

impl PgApprovalStore {
    pub fn from_pool(pool: PgPool) -> Self {
        Self { pool }
    }

    pub async fn new(pool: PgPool) -> Result<Self> {
        run_console_migrations(&pool).await?;
        Ok(Self { pool })
    }

    fn row_to_request(r: &sqlx::postgres::PgRow) -> Result<ApprovalRequest> {
        let id = u64::try_from(r.get::<i64, _>("id")).map_err(|_| Error::Overflow)?;
        let action_str: String = r.get("action");
        let status_str: String = r.get("status");
        Ok(ApprovalRequest {
            id,
            action: DangerousAction::parse(&action_str)?,
            target_table: r.get("target_table"),
            params: r.get("params"),
            reason: r.get("reason"),
            requested_by: r.get("requested_by"),
            requested_at: r.get("requested_at"),
            status: ApprovalStatus::parse(&status_str)?,
            decided_by: r.get("decided_by"),
            decided_at: r.get("decided_at"),
            decision_note: r.get("decision_note"),
            emergency: r.get("emergency"),
            execution_stub: r.get("execution_stub"),
        })
    }
}

#[async_trait]
impl ApprovalStore for PgApprovalStore {
    async fn list(&self) -> Result<Vec<ApprovalRequest>> {
        let rows = sqlx::query(
            "SELECT id, action, target_table, params, reason, requested_by, requested_at, \
                    status, decided_by, decided_at, decision_note, emergency, execution_stub \
             FROM dse_approval ORDER BY id DESC",
        )
        .fetch_all(&self.pool)
        .await
        .map_err(pg_err)?;
        rows.iter().map(Self::row_to_request).collect()
    }

    async fn list_page(&self, before: Option<u64>, limit: usize) -> Result<Vec<ApprovalRequest>> {
        let before_i64 = match before {
            Some(b) => i64::try_from(b).unwrap_or(i64::MAX),
            None => i64::MAX,
        };
        let limit_i64 = i64::try_from(limit).unwrap_or(i64::MAX);
        let rows = sqlx::query(
            "SELECT id, action, target_table, params, reason, requested_by, requested_at, \
                    status, decided_by, decided_at, decision_note, emergency, execution_stub \
             FROM dse_approval WHERE id < $1 ORDER BY id DESC LIMIT $2",
        )
        .bind(before_i64)
        .bind(limit_i64)
        .fetch_all(&self.pool)
        .await
        .map_err(pg_err)?;
        rows.iter().map(Self::row_to_request).collect()
    }

    async fn get(&self, id: u64) -> Result<Option<ApprovalRequest>> {
        let id_i64 = i64::try_from(id).map_err(|_| Error::NotFound)?;
        let row = sqlx::query(
            "SELECT id, action, target_table, params, reason, requested_by, requested_at, \
                    status, decided_by, decided_at, decision_note, emergency, execution_stub \
             FROM dse_approval WHERE id = $1",
        )
        .bind(id_i64)
        .fetch_optional(&self.pool)
        .await
        .map_err(pg_err)?;
        row.as_ref().map(Self::row_to_request).transpose()
    }

    async fn pending_count(&self) -> Result<usize> {
        let n: i64 =
            sqlx::query_scalar("SELECT COUNT(*) FROM dse_approval WHERE status = 'pending'")
                .fetch_one(&self.pool)
                .await
                .map_err(pg_err)?;
        usize::try_from(n).map_err(|_| Error::Overflow)
    }

    async fn insert(&self, req: ApprovalRequest) -> Result<ApprovalRequest> {
        let row = sqlx::query(
            "INSERT INTO dse_approval \
             (action, target_table, params, reason, requested_by, requested_at, \
              status, decided_by, decided_at, decision_note, emergency, execution_stub) \
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12) \
             RETURNING id, action, target_table, params, reason, requested_by, requested_at, \
                       status, decided_by, decided_at, decision_note, emergency, execution_stub",
        )
        .bind(req.action.as_str())
        .bind(&req.target_table)
        .bind(&req.params)
        .bind(&req.reason)
        .bind(&req.requested_by)
        .bind(req.requested_at)
        .bind(req.status.as_str())
        .bind(&req.decided_by)
        .bind(req.decided_at)
        .bind(&req.decision_note)
        .bind(req.emergency)
        .bind(&req.execution_stub)
        .fetch_one(&self.pool)
        .await
        .map_err(pg_err)?;
        Self::row_to_request(&row)
    }

    async fn transition(
        &self,
        id: u64,
        expected: ApprovalStatus,
        updated: ApprovalRequest,
    ) -> Result<ApprovalRequest> {
        let id_i64 = i64::try_from(id).map_err(|_| Error::NotFound)?;
        let row = sqlx::query(
            "UPDATE dse_approval \
             SET status = $3, decided_by = $4, decided_at = $5, decision_note = $6, execution_stub = $7 \
             WHERE id = $1 AND status = $2 \
             RETURNING id, action, target_table, params, reason, requested_by, requested_at, \
                       status, decided_by, decided_at, decision_note, emergency, execution_stub",
        )
        .bind(id_i64)
        .bind(expected.as_str())
        .bind(updated.status.as_str())
        .bind(&updated.decided_by)
        .bind(updated.decided_at)
        .bind(&updated.decision_note)
        .bind(&updated.execution_stub)
        .fetch_optional(&self.pool)
        .await
        .map_err(pg_err)?;

        match row {
            Some(r) => Self::row_to_request(&r),
            None => {
                if self.get(id).await?.is_some() {
                    Err(Error::Conflict)
                } else {
                    Err(Error::NotFound)
                }
            }
        }
    }
}

/// PostgreSQL [`SessionStore`] backed by `dse_session` (stores SHA-256 token hashes only).
#[derive(Clone)]
pub struct PgSessionStore {
    pool: PgPool,
}

impl PgSessionStore {
    pub fn from_pool(pool: PgPool) -> Self {
        Self { pool }
    }

    pub async fn new(pool: PgPool) -> Result<Self> {
        run_console_migrations(&pool).await?;
        Ok(Self { pool })
    }
}

#[async_trait]
impl SessionStore for PgSessionStore {
    async fn put(&self, record: SessionRecord) -> Result<()> {
        sqlx::query(
            "INSERT INTO dse_session (token_hash, username, csrf_token, expires_at) \
             VALUES ($1, $2, $3, $4) \
             ON CONFLICT (token_hash) DO UPDATE SET \
               username = EXCLUDED.username, \
               csrf_token = EXCLUDED.csrf_token, \
               expires_at = EXCLUDED.expires_at",
        )
        .bind(&record.token_hash)
        .bind(&record.username)
        .bind(&record.csrf_token)
        .bind(record.expires_at)
        .execute(&self.pool)
        .await
        .map_err(pg_err)?;
        Ok(())
    }

    async fn get(&self, token_hash: &str) -> Result<Option<SessionRecord>> {
        let row = sqlx::query(
            "SELECT token_hash, username, csrf_token, expires_at \
             FROM dse_session \
             WHERE token_hash = $1 AND expires_at > now()",
        )
        .bind(token_hash)
        .fetch_optional(&self.pool)
        .await
        .map_err(pg_err)?;
        Ok(row.map(|r| SessionRecord {
            token_hash: r.get("token_hash"),
            username: r.get("username"),
            csrf_token: r.get("csrf_token"),
            expires_at: r.get("expires_at"),
        }))
    }

    async fn delete(&self, token_hash: &str) -> Result<()> {
        sqlx::query("DELETE FROM dse_session WHERE token_hash = $1")
            .bind(token_hash)
            .execute(&self.pool)
            .await
            .map_err(pg_err)?;
        Ok(())
    }

    async fn delete_for_user(&self, username: &str) -> Result<()> {
        sqlx::query("DELETE FROM dse_session WHERE username = $1")
            .bind(username)
            .execute(&self.pool)
            .await
            .map_err(pg_err)?;
        Ok(())
    }

    async fn prune_expired(&self, batch_limit: usize) -> Result<u64> {
        if batch_limit == 0 {
            return Ok(0);
        }
        let lim = i64::try_from(batch_limit).map_err(|_| Error::Overflow)?;
        // Multi-pod safe bounded batch delete: FOR UPDATE SKIP LOCKED ensures concurrent
        // pruners across server pods lock disjoint rows without blocking or deadlocking.
        let res = sqlx::query(
            "WITH doomed AS ( \
                SELECT token_hash \
                FROM dse_session \
                WHERE expires_at <= now() \
                ORDER BY expires_at ASC \
                LIMIT $1 \
                FOR UPDATE SKIP LOCKED \
             ) \
             DELETE FROM dse_session s \
             USING doomed d \
             WHERE s.token_hash = d.token_hash",
        )
        .bind(lim)
        .execute(&self.pool)
        .await
        .map_err(pg_err)?;
        Ok(res.rows_affected())
    }
}

/// PostgreSQL [`ApiTokenStore`] backed by `dse_api_token` (stores SHA-256 token hashes only).
#[derive(Clone)]
pub struct PgApiTokenStore {
    pool: PgPool,
}

impl PgApiTokenStore {
    pub fn from_pool(pool: PgPool) -> Self {
        Self { pool }
    }

    pub async fn new(pool: PgPool) -> Result<Self> {
        run_console_migrations(&pool).await?;
        Ok(Self { pool })
    }

    fn row_to_record(r: &sqlx::postgres::PgRow) -> Result<ApiTokenRecord> {
        let id = u64::try_from(r.get::<i64, _>("id")).map_err(|_| Error::Overflow)?;
        let role_str: String = r.get("role");
        Ok(ApiTokenRecord {
            id,
            name: r.get("name"),
            token_hash: r.get("token_hash"),
            owner_user: r.get("owner_user"),
            role: Role::parse(&role_str)?,
            created_by: r.get("created_by"),
            created_at: r.get("created_at"),
            expires_at: r.get("expires_at"),
            last_used_at: r.get("last_used_at"),
            revoked_at: r.get("revoked_at"),
        })
    }
}

#[async_trait]
impl ApiTokenStore for PgApiTokenStore {
    async fn insert(&self, record: ApiTokenRecord) -> Result<ApiTokenRecord> {
        let row = sqlx::query(
            "INSERT INTO dse_api_token \
             (name, token_hash, owner_user, role, created_by, created_at, expires_at, last_used_at, revoked_at) \
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9) \
             RETURNING id, name, token_hash, owner_user, role, created_by, created_at, expires_at, last_used_at, revoked_at",
        )
        .bind(&record.name)
        .bind(&record.token_hash)
        .bind(&record.owner_user)
        .bind(record.role.as_str())
        .bind(&record.created_by)
        .bind(record.created_at)
        .bind(record.expires_at)
        .bind(record.last_used_at)
        .bind(record.revoked_at)
        .fetch_one(&self.pool)
        .await
        .map_err(pg_err)?;
        Self::row_to_record(&row)
    }

    async fn list(&self) -> Result<Vec<ApiTokenRecord>> {
        let rows = sqlx::query(
            "SELECT id, name, token_hash, owner_user, role, created_by, created_at, expires_at, last_used_at, revoked_at \
             FROM dse_api_token ORDER BY id DESC",
        )
        .fetch_all(&self.pool)
        .await
        .map_err(pg_err)?;
        rows.iter().map(Self::row_to_record).collect()
    }

    async fn get_by_id(&self, id: u64) -> Result<Option<ApiTokenRecord>> {
        let id_i64 = i64::try_from(id).map_err(|_| Error::NotFound)?;
        let row = sqlx::query(
            "SELECT id, name, token_hash, owner_user, role, created_by, created_at, expires_at, last_used_at, revoked_at \
             FROM dse_api_token WHERE id = $1",
        )
        .bind(id_i64)
        .fetch_optional(&self.pool)
        .await
        .map_err(pg_err)?;
        row.as_ref().map(Self::row_to_record).transpose()
    }

    async fn get_by_hash(&self, token_hash: &str) -> Result<Option<ApiTokenRecord>> {
        let row = sqlx::query(
            "SELECT id, name, token_hash, owner_user, role, created_by, created_at, expires_at, last_used_at, revoked_at \
             FROM dse_api_token WHERE token_hash = $1",
        )
        .bind(token_hash)
        .fetch_optional(&self.pool)
        .await
        .map_err(pg_err)?;
        row.as_ref().map(Self::row_to_record).transpose()
    }

    async fn touch_last_used(&self, id: u64, used_at: chrono::DateTime<chrono::Utc>) -> Result<()> {
        let id_i64 = i64::try_from(id).map_err(|_| Error::NotFound)?;
        sqlx::query("UPDATE dse_api_token SET last_used_at = $2 WHERE id = $1")
            .bind(id_i64)
            .bind(used_at)
            .execute(&self.pool)
            .await
            .map_err(pg_err)?;
        Ok(())
    }

    async fn revoke(
        &self,
        id: u64,
        revoked_at: chrono::DateTime<chrono::Utc>,
    ) -> Result<ApiTokenRecord> {
        let id_i64 = i64::try_from(id).map_err(|_| Error::NotFound)?;
        let row = sqlx::query(
            "UPDATE dse_api_token \
             SET revoked_at = COALESCE(revoked_at, $2) \
             WHERE id = $1 \
             RETURNING id, name, token_hash, owner_user, role, created_by, created_at, expires_at, last_used_at, revoked_at",
        )
        .bind(id_i64)
        .bind(revoked_at)
        .fetch_optional(&self.pool)
        .await
        .map_err(pg_err)?;
        let row = row.ok_or(Error::NotFound)?;
        Self::row_to_record(&row)
    }
}

// ---------------------------------------------------------------------------
// StateStore selection: the same store and settings the workers use
// ---------------------------------------------------------------------------

/// Checkpoint store mode (`DSE_STATE_STORE_MODE`, same values as the worker's).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum StateStoreMode {
    /// Unset: `local` or `pg` with that coordination mode, `doris` with `k8s`.
    #[default]
    SameAsStore,
    Local,
    Pg,
    Doris,
    S3,
    /// The single-node SQLite file (`DSE_SQLITE_PATH`).
    Sqlite,
}

impl StateStoreMode {
    pub fn parse(s: &str) -> Result<Self> {
        match s.trim().to_ascii_lowercase().as_str() {
            "" => Ok(Self::SameAsStore),
            "local" => Ok(Self::Local),
            "pg" | "postgres" | "postgresql" => Ok(Self::Pg),
            "doris" => Ok(Self::Doris),
            "s3" | "minio" => Ok(Self::S3),
            "sqlite" => Ok(Self::Sqlite),
            other => Err(Error::InvalidInput(format!(
                "unsupported state store mode '{other}' (expected local, pg, doris, s3 or sqlite)"
            ))),
        }
    }
}

/// Doris checkpoint store settings; env names and defaults match the worker's.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DorisStateSettings {
    pub host: String,
    pub port: u16,
    pub user: String,
    /// Secret reference (`env:NAME` or `file:/path`) for the password; `None`: no password.
    pub password_secret_ref: Option<String>,
    pub database: String,
    pub replication_num: u32,
}

impl Default for DorisStateSettings {
    fn default() -> Self {
        Self {
            host: "127.0.0.1".into(),
            port: 9030,
            user: "root".into(),
            password_secret_ref: None,
            database: dse_state_doris::DEFAULT_DATABASE.into(),
            replication_num: dse_state_doris::DEFAULT_REPLICATION_NUM,
        }
    }
}

/// S3 checkpoint store settings; env names and defaults match the worker's.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct S3StateSettings {
    pub endpoint: String,
    pub bucket: String,
    pub region: String,
    pub path_style: bool,
    pub access_key_secret_ref: String,
    pub secret_key_secret_ref: String,
}

impl Default for S3StateSettings {
    fn default() -> Self {
        Self {
            endpoint: String::new(),
            bucket: "dse-state".into(),
            region: "us-east-1".into(),
            path_style: true,
            access_key_secret_ref: "env:DSE_S3_ACCESS_KEY".into(),
            secret_key_secret_ref: "env:DSE_S3_SECRET_KEY".into(),
        }
    }
}

/// Where the server reads checkpoints from.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct StateStoreConfig {
    pub mode: StateStoreMode,
    pub doris: DorisStateSettings,
    pub s3: S3StateSettings,
}

impl StateStoreConfig {
    /// Read the worker's StateStore variables: `DSE_STATE_STORE_MODE`; for `doris`
    /// `DSE_DORIS_MYSQL_HOST`, `DSE_DORIS_MYSQL_PORT`, `DSE_DORIS_USER`,
    /// `DSE_DORIS_PASSWORD_SECRET_REF`, `DSE_DORIS_META_DB`; for `s3` `DSE_S3_ENDPOINT`,
    /// `DSE_S3_BUCKET`, `DSE_S3_REGION`, `DSE_S3_PATH_STYLE`, `DSE_S3_ACCESS_KEY_SECRET_REF`,
    /// `DSE_S3_SECRET_KEY_SECRET_REF`.
    pub fn from_env_with(get: impl Fn(&str) -> Option<String>) -> Result<Self> {
        let get = |k: &str| get(k).filter(|v| !v.trim().is_empty());
        let mut cfg = Self::default();
        if let Some(v) = get("DSE_STATE_STORE_MODE") {
            cfg.mode = StateStoreMode::parse(&v)?;
        }
        let d = &mut cfg.doris;
        if let Some(v) = get("DSE_DORIS_MYSQL_HOST") {
            d.host = v;
        }
        if let Some(v) = get("DSE_DORIS_MYSQL_PORT") {
            d.port = v.trim().parse().map_err(|e| {
                Error::InvalidInput(format!("DSE_DORIS_MYSQL_PORT '{v}' is not a port: {e}"))
            })?;
        }
        if let Some(v) = get("DSE_DORIS_USER") {
            d.user = v;
        }
        if let Some(v) = get("DSE_DORIS_PASSWORD_SECRET_REF") {
            d.password_secret_ref = Some(v);
        }
        if let Some(v) = get("DSE_DORIS_META_DB") {
            d.database = v;
        }
        let s3 = &mut cfg.s3;
        if let Some(v) = get("DSE_S3_ENDPOINT") {
            s3.endpoint = v;
        }
        if let Some(v) = get("DSE_S3_BUCKET") {
            s3.bucket = v;
        }
        if let Some(v) = get("DSE_S3_REGION") {
            s3.region = v;
        }
        if let Some(v) = get("DSE_S3_PATH_STYLE") {
            s3.path_style = matches!(v.to_ascii_lowercase().as_str(), "true" | "1" | "yes" | "on");
        }
        if let Some(v) = get("DSE_S3_ACCESS_KEY_SECRET_REF") {
            s3.access_key_secret_ref = v;
        }
        if let Some(v) = get("DSE_S3_SECRET_KEY_SECRET_REF") {
            s3.secret_key_secret_ref = v;
        }
        Ok(cfg)
    }
}

type StateInit = Box<
    dyn Fn() -> std::pin::Pin<
            Box<dyn std::future::Future<Output = Result<Arc<dyn StateStore>>> + Send>,
        > + Send
        + Sync,
>;

/// A state store built on first use and retried on every use until it succeeds, so a Doris
/// that is down when the server starts does not keep the console down; until then every read
/// fails (and the guards refuse) with the reason.
struct LazyStateStore {
    label: &'static str,
    init: StateInit,
    cell: tokio::sync::OnceCell<Arc<dyn StateStore>>,
}

impl LazyStateStore {
    async fn get(&self) -> Result<&Arc<dyn StateStore>> {
        self.cell
            .get_or_try_init(|| (self.init)())
            .await
            .map_err(|e| Error::Backend(format!("{} state store is unavailable: {e}", self.label)))
    }
}

#[async_trait]
impl StateStore for LazyStateStore {
    async fn load(&self, table: &str) -> Result<Option<dse_core::traits::Checkpoint>> {
        self.get().await?.load(table).await
    }
    async fn save_batch(&self, updates: &[dse_core::traits::Checkpoint]) -> Result<()> {
        self.get().await?.save_batch(updates).await
    }
}

/// Build the Doris checkpoint store the workers use (`dse_state_doris::DorisStateStore`). The
/// password is resolved now; connecting (and the idempotent table DDL) happens on first use.
pub async fn doris_state_store(
    d: &DorisStateSettings,
    secrets: &dyn SecretProvider,
) -> Result<Arc<dyn StateStore>> {
    let pass = match d.password_secret_ref.as_deref().map(str::trim) {
        Some(sref) if !sref.is_empty() => Some(secrets.resolve(sref).await?),
        _ => None,
    };
    let pool = mysql_async::Pool::new(dse_state_doris::doris_pool_opts(
        d.host.clone(),
        d.port,
        d.user.clone(),
        pass,
    ));
    let opts = dse_state_doris::DorisMetaOptions::default()
        .with_database(&d.database)
        .with_replication_num(d.replication_num);
    Ok(Arc::new(LazyStateStore {
        label: "Doris",
        init: Box::new(move || {
            let (pool, opts) = (pool.clone(), opts.clone());
            Box::pin(async move {
                let store = dse_state_doris::DorisStateStore::new(pool, opts).await?;
                Ok(Arc::new(store) as Arc<dyn StateStore>)
            })
        }),
        cell: tokio::sync::OnceCell::new(),
    }))
}

/// Build the S3 checkpoint store the workers use (`dse_state_s3::S3StateStore`). The server only
/// reads, so the retention setting does not apply.
pub async fn s3_state_store(
    s: &S3StateSettings,
    secrets: &dyn SecretProvider,
) -> Result<Arc<dyn StateStore>> {
    if s.endpoint.trim().is_empty() || s.bucket.trim().is_empty() {
        return Err(Error::InvalidInput(
            "DSE_STATE_STORE_MODE=s3 needs DSE_S3_ENDPOINT and DSE_S3_BUCKET".into(),
        ));
    }
    let op = s3_operator(s, secrets, None).await?;
    Ok(Arc::new(dse_state_s3::S3StateStore::new(op)))
}

/// An S3 operator for `s`, rooted at `root` (the bucket root when `None`).
pub async fn s3_operator(
    s: &S3StateSettings,
    secrets: &dyn SecretProvider,
    root: Option<&str>,
) -> Result<opendal::Operator> {
    if s.endpoint.trim().is_empty() || s.bucket.trim().is_empty() {
        return Err(Error::InvalidInput(
            "the S3 stores need DSE_S3_ENDPOINT and DSE_S3_BUCKET".into(),
        ));
    }
    let access_key = secrets.resolve(&s.access_key_secret_ref).await?;
    let secret_key = secrets.resolve(&s.secret_key_secret_ref).await?;
    let mut builder = opendal::services::S3::default()
        .endpoint(&s.endpoint)
        .bucket(&s.bucket)
        .region(&s.region)
        .access_key_id(&access_key)
        .secret_access_key(&secret_key);
    if let Some(root) = root {
        builder = builder.root(root);
    }
    if !s.path_style {
        builder = builder.enable_virtual_host_style();
    }
    dse_state_s3::install_rustls_crypto_provider();
    opendal::Operator::new(builder)
        .map_err(|e| Error::Backend(format!("failed to init S3 operator: {e}")))
}

/// The checkpoint store for `cfg`, given the bundle's own (`local` or `pg`) store.
pub async fn select_state_store(
    cfg: &StateStoreConfig,
    mode: StoreMode,
    own: Arc<dyn StateStore>,
    secrets: &dyn SecretProvider,
) -> Result<Arc<dyn StateStore>> {
    match (cfg.mode, mode) {
        (StateStoreMode::SameAsStore, StoreMode::S3) => s3_state_store(&cfg.s3, secrets).await,
        (StateStoreMode::Pg, StoreMode::S3) => Ok(own),
        (StateStoreMode::Local, StoreMode::S3) => Err(Error::InvalidInput(
            "S3 coordination requires shared state".into(),
        )),
        (StateStoreMode::SameAsStore, StoreMode::K8s) => {
            doris_state_store(&cfg.doris, secrets).await
        }
        (StateStoreMode::Local, StoreMode::K8s) => Err(Error::InvalidInput(
            "DSE_STATE_STORE_MODE=local does not work with k8s coordination".into(),
        )),
        (StateStoreMode::Pg, StoreMode::K8s) => Ok(own),
        (StateStoreMode::Sqlite, _) => Err(Error::InvalidInput(
            "DSE_STATE_STORE_MODE=sqlite is opened by the store selection (DSE_SQLITE_PATH)".into(),
        )),
        (StateStoreMode::SameAsStore, _)
        | (StateStoreMode::Local, StoreMode::Local)
        | (StateStoreMode::Pg, StoreMode::Pg) => Ok(own),
        (StateStoreMode::Local, StoreMode::Pg) => Err(Error::InvalidInput(
            "DSE_STATE_STORE_MODE=local needs store mode 'local' (the workers' local store is not \
             reachable from the server)"
                .into(),
        )),
        (StateStoreMode::Pg, StoreMode::Local) => Err(Error::InvalidInput(
            "DSE_STATE_STORE_MODE=pg needs store mode 'pg' (DSE_PG_URL)".into(),
        )),
        (StateStoreMode::Doris, _) => doris_state_store(&cfg.doris, secrets).await,
        (StateStoreMode::S3, _) => s3_state_store(&cfg.s3, secrets).await,
    }
}

// ---------------------------------------------------------------------------
// StoreBundle: unified store wiring for local or pg mode
// ---------------------------------------------------------------------------

/// All stores required by `dse-server`, wired consistently from either `local` or `pg` mode.
#[derive(Clone)]
pub struct StoreBundle {
    pub mode: StoreMode,
    pub config_store: Arc<dyn ConfigStore>,
    pub state_store: Arc<dyn StateStore>,
    pub lease_store: Arc<dyn LeaseStore>,
    pub leader_election: Arc<dyn LeaderElection>,
    pub work_queue: Arc<dyn WorkQueue>,
    pub worker_registry: Arc<dyn WorkerRegistry>,
    pub inspector: Arc<dyn RuntimeInspector>,
    pub audit_store: Arc<dyn AuditStore>,
    pub approval_store: Arc<dyn ApprovalStore>,
    pub session_store: Arc<dyn SessionStore>,
    pub api_token_store: Arc<dyn ApiTokenStore>,
    pub meta_revision_store: Arc<dyn MetaRevisionStore>,
    /// The server's leader-client node in k8s mode (kept alive with the bundle).
    pub k8s_node: Option<Arc<dse_coord_k8s::NodeHandle>>,
}

impl StoreBundle {
    /// Build a volatile single-process bundle backed by [`dse_coord_local::Local`].
    pub fn local() -> Self {
        Self::from_local(Arc::new(Local::default()))
    }

    /// Build a `local` bundle sharing an existing [`dse_coord_local::Local`] instance.
    pub fn from_local(local: Arc<Local>) -> Self {
        let meta_revs = Arc::new(LocalMetaRevisionStore(Arc::clone(&local)));
        Self {
            mode: StoreMode::Local,
            config_store: Arc::clone(&local) as Arc<dyn ConfigStore>,
            state_store: Arc::clone(&local) as Arc<dyn StateStore>,
            lease_store: Arc::clone(&local) as Arc<dyn LeaseStore>,
            leader_election: Arc::clone(&local) as Arc<dyn LeaderElection>,
            work_queue: Arc::clone(&local) as Arc<dyn WorkQueue>,
            worker_registry: Arc::clone(&local) as Arc<dyn WorkerRegistry>,
            inspector: local as Arc<dyn RuntimeInspector>,
            audit_store: Arc::new(InMemoryAuditStore::new()),
            approval_store: Arc::new(InMemoryApprovalStore::new()),
            session_store: Arc::new(InMemorySessionStore::new()),
            api_token_store: Arc::new(InMemoryApiTokenStore::new()),
            meta_revision_store: meta_revs as Arc<dyn MetaRevisionStore>,
            k8s_node: None,
        }
    }

    /// Build a PostgreSQL bundle on an existing [`PgPool`] (whose `search_path` selects the
    /// target schema), running all `dse-coord-pg`, `dse-state-pg`, and console migrations
    /// idempotently.
    pub async fn from_pg_pool(pool: PgPool) -> Result<Self> {
        let coord = Arc::new(PgCoord::new(pool.clone()).await?);
        let state = Arc::new(PgStateStore::new(pool.clone()).await?);
        run_console_migrations(&pool).await?;
        let audit = Arc::new(PgAuditStore::from_pool(pool.clone()));
        let approval = Arc::new(PgApprovalStore::from_pool(pool.clone()));
        let session = Arc::new(PgSessionStore::from_pool(pool.clone()));
        let api_token = Arc::new(PgApiTokenStore::from_pool(pool));
        let meta_revs = Arc::new(PgMetaRevisionStore((*coord).clone()));
        Ok(Self {
            mode: StoreMode::Pg,
            config_store: Arc::clone(&coord) as Arc<dyn ConfigStore>,
            state_store: state as Arc<dyn StateStore>,
            lease_store: Arc::clone(&coord) as Arc<dyn LeaseStore>,
            leader_election: Arc::clone(&coord) as Arc<dyn LeaderElection>,
            work_queue: Arc::clone(&coord) as Arc<dyn WorkQueue>,
            worker_registry: Arc::clone(&coord) as Arc<dyn WorkerRegistry>,
            inspector: coord as Arc<dyn RuntimeInspector>,
            audit_store: audit as Arc<dyn AuditStore>,
            approval_store: approval as Arc<dyn ApprovalStore>,
            session_store: session as Arc<dyn SessionStore>,
            api_token_store: api_token as Arc<dyn ApiTokenStore>,
            meta_revision_store: meta_revs as Arc<dyn MetaRevisionStore>,
            k8s_node: None,
        })
    }

    /// Build a [`StoreBundle`] from [`StoreConfig`]: the coordination mode plus independently
    /// selected meta, audit and state stores (see [`crate::store_select`]).
    pub async fn from_config(cfg: &StoreConfig) -> Result<Self> {
        Self::from_config_with(cfg, crate::store_select::BuildDeps::default()).await
    }
}

/// Connect the PostgreSQL pool for `cfg` (`DSE_PG_URL`, optional `DSE_PG_SCHEMA`).
pub(crate) async fn connect_pg(cfg: &StoreConfig, role: &str) -> Result<PgPool> {
    let url = cfg
        .pg_url
        .as_deref()
        .filter(|u| !u.trim().is_empty())
        .ok_or_else(|| {
            Error::InvalidInput(format!(
                "DSE_PG_URL (or --pg-url) is required: {role} uses pg"
            ))
        })?;
    let schema = cfg
        .pg_schema
        .as_deref()
        .filter(|s| !s.trim().is_empty())
        .map(validate_pg_schema)
        .transpose()?;
    if let Some(schema_name) = schema.as_deref() {
        ensure_pg_schema(url, schema_name).await?;
    }
    let mut opts = PgPoolOptions::new().max_connections(cfg.pg_max_connections.max(1));
    if let Some(schema_name) = schema {
        opts = opts.after_connect(move |conn, _meta| {
            let sql = format!("SET search_path TO \"{schema_name}\"");
            Box::pin(async move {
                sqlx::query(&sql).execute(conn).await?;
                Ok(())
            })
        });
    }
    let pool = opts
        .connect(url)
        .await
        .map_err(|e| Error::Backend(format!("connect PostgreSQL failed: {e}")))?;
    Ok(pool)
}

/// Create the configured PostgreSQL schema if it does not exist yet. Checks `pg_namespace`
/// first so a least-privilege role that cannot CREATE still works when a DBA pre-created it.
async fn ensure_pg_schema(url: &str, schema: &str) -> Result<()> {
    let pool = PgPoolOptions::new()
        .max_connections(1)
        .connect(url)
        .await
        .map_err(|e| Error::Backend(format!("connect PostgreSQL failed: {e}")))?;
    let exists: bool =
        sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM pg_namespace WHERE nspname = $1)")
            .bind(schema)
            .fetch_one(&pool)
            .await
            .map_err(|e| Error::Backend(format!("check PostgreSQL schema failed: {e}")))?;
    if !exists {
        sqlx::query(&format!("CREATE SCHEMA IF NOT EXISTS \"{schema}\""))
            .execute(&pool)
            .await
            .map_err(|e| {
                Error::Backend(format!(
                    "PostgreSQL schema '{schema}' does not exist and could not be created: {e}"
                ))
            })?;
    }
    pool.close().await;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::approval::load_checkpoint_for_guard;
    use std::collections::HashMap;

    struct NoSecrets;

    #[async_trait]
    impl SecretProvider for NoSecrets {
        async fn resolve(&self, reference: &str) -> Result<String> {
            Ok(format!("secret-for-{reference}"))
        }
    }

    fn env(pairs: &[(&str, &str)]) -> impl Fn(&str) -> Option<String> {
        let m: HashMap<String, String> = pairs
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect();
        move |k| m.get(k).cloned()
    }

    #[test]
    fn state_store_settings_are_read_from_the_worker_variables() {
        let cfg = StateStoreConfig::from_env_with(env(&[])).unwrap();
        assert_eq!(cfg, StateStoreConfig::default());
        assert_eq!(cfg.mode, StateStoreMode::SameAsStore);

        let cfg = StateStoreConfig::from_env_with(env(&[
            ("DSE_STATE_STORE_MODE", "doris"),
            ("DSE_DORIS_MYSQL_HOST", "fe"),
            ("DSE_DORIS_MYSQL_PORT", "19030"),
            ("DSE_DORIS_USER", "dse"),
            ("DSE_DORIS_PASSWORD_SECRET_REF", "env:DORIS_PW"),
            ("DSE_DORIS_META_DB", "meta_x"),
        ]))
        .unwrap();
        assert_eq!(cfg.mode, StateStoreMode::Doris);
        assert_eq!(
            (
                cfg.doris.host.as_str(),
                cfg.doris.port,
                cfg.doris.user.as_str()
            ),
            ("fe", 19030, "dse")
        );
        assert_eq!(
            cfg.doris.password_secret_ref.as_deref(),
            Some("env:DORIS_PW")
        );
        assert_eq!(cfg.doris.database, "meta_x");

        let cfg = StateStoreConfig::from_env_with(env(&[
            ("DSE_STATE_STORE_MODE", "MinIO"),
            ("DSE_S3_ENDPOINT", "http://s3:9000"),
            ("DSE_S3_BUCKET", "b"),
            ("DSE_S3_PATH_STYLE", "false"),
        ]))
        .unwrap();
        assert_eq!(cfg.mode, StateStoreMode::S3);
        assert!(!cfg.s3.path_style);
        assert_eq!(cfg.s3.access_key_secret_ref, "env:DSE_S3_ACCESS_KEY");

        for bad in [
            &[("DSE_STATE_STORE_MODE", "etcd")][..],
            &[("DSE_DORIS_MYSQL_PORT", "x")][..],
        ] {
            assert!(StateStoreConfig::from_env_with(env(bad)).is_err());
        }
    }

    #[tokio::test]
    async fn the_bundle_store_is_kept_unless_another_store_is_configured() {
        let local = Arc::new(Local::default());
        let own = Arc::clone(&local) as Arc<dyn StateStore>;
        let mut cfg = StateStoreConfig::default();
        for (mode, store) in [
            (StateStoreMode::SameAsStore, StoreMode::Pg),
            (StateStoreMode::Local, StoreMode::Local),
            (StateStoreMode::Pg, StoreMode::Pg),
        ] {
            cfg.mode = mode;
            let got = select_state_store(&cfg, store, Arc::clone(&own), &NoSecrets)
                .await
                .unwrap();
            assert!(Arc::ptr_eq(&got, &own));
        }
        for (mode, store) in [
            (StateStoreMode::Local, StoreMode::Pg),
            (StateStoreMode::Pg, StoreMode::Local),
            (StateStoreMode::S3, StoreMode::Pg), // no endpoint
        ] {
            cfg.mode = mode;
            let err = select_state_store(&cfg, store, Arc::clone(&own), &NoSecrets)
                .await
                .err()
                .expect("rejected");
            assert!(matches!(err, Error::InvalidInput(_)), "{err}");
        }
    }

    /// Doris down: the server still builds the store, and every guard read fails with the
    /// reason instead of looking like a table without a checkpoint.
    #[tokio::test]
    async fn an_unreachable_doris_state_store_fails_guard_reads() {
        let cfg = StateStoreConfig {
            mode: StateStoreMode::Doris,
            doris: DorisStateSettings {
                port: 1,
                ..DorisStateSettings::default()
            },
            ..StateStoreConfig::default()
        };
        let store = select_state_store(
            &cfg,
            StoreMode::Local,
            Arc::new(Local::default()),
            &NoSecrets,
        )
        .await
        .unwrap();
        let err = load_checkpoint_for_guard(store.as_ref(), "t")
            .await
            .unwrap_err();
        let msg = err.to_string();
        assert!(
            msg.contains("state store") && msg.contains("Doris"),
            "{msg}"
        );
    }

    /// S3 unreachable: same (no live S3 needed, nothing listens on the port).
    #[tokio::test(start_paused = true)]
    async fn an_unreachable_s3_state_store_fails_guard_reads() {
        let cfg = StateStoreConfig {
            mode: StateStoreMode::S3,
            s3: S3StateSettings {
                endpoint: "http://127.0.0.1:1".into(),
                ..S3StateSettings::default()
            },
            ..StateStoreConfig::default()
        };
        let store = select_state_store(&cfg, StoreMode::Pg, Arc::new(Local::default()), &NoSecrets)
            .await
            .unwrap();
        let err = load_checkpoint_for_guard(store.as_ref(), "t")
            .await
            .unwrap_err();
        assert!(err.to_string().contains("state store"), "{err}");
    }
}
