//! Store wiring (`local` vs `pg`) and PostgreSQL implementations of [`AuditStore`],
//! [`ApprovalStore`], and [`SessionStore`].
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
    ConfigStore, LeaderElection, LeaseStore, RuntimeInspector, StateStore, WorkQueue,
    WorkerRegistry,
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
}

impl StoreMode {
    pub fn parse(s: &str) -> Result<Self> {
        match s.trim().to_ascii_lowercase().as_str() {
            "local" => Ok(Self::Local),
            "pg" | "postgres" | "postgresql" => Ok(Self::Pg),
            other => Err(Error::InvalidInput(format!(
                "unsupported store mode '{other}' (expected 'local' or 'pg')"
            ))),
        }
    }

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Local => "local",
            Self::Pg => "pg",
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
}

impl Default for StoreConfig {
    fn default() -> Self {
        Self {
            mode: StoreMode::Local,
            pg_url: None,
            pg_schema: None,
            pg_max_connections: 10,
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
        })
    }

    /// Build a [`StoreBundle`] from [`StoreConfig`] (`local` or `pg`).
    pub async fn from_config(cfg: &StoreConfig) -> Result<Self> {
        match cfg.mode {
            StoreMode::Local => Ok(Self::local()),
            StoreMode::Pg => {
                let url = cfg.pg_url.as_deref().ok_or_else(|| {
                    Error::InvalidInput(
                        "DSE_PG_URL (or --pg-url) is required when store mode is 'pg'".into(),
                    )
                })?;
                if url.trim().is_empty() {
                    return Err(Error::InvalidInput(
                        "DSE_PG_URL (or --pg-url) must not be empty".into(),
                    ));
                }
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
                Self::from_pg_pool(pool).await
            }
        }
    }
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
