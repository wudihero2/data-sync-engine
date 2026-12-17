//! Store wiring (`local` vs `pg`), PostgreSQL implementations of [`AuditStore`] and
//! [`ApprovalStore`], and read-only runtime inspection for `/jobs` and `/cluster`.
//!
//! - `local` mode uses [`dse_coord_local::Local`] wrapped by [`LocalRuntime`] (which mirrors
//!   active work items and leases for read-only UI inspection without modifying `dse-core`),
//!   alongside [`InMemoryAuditStore`] and [`InMemoryApprovalStore`].
//! - `pg` mode uses [`dse_coord_pg::PgCoord`] and [`dse_state_pg::PgStateStore`], runs
//!   idempotent console migrations (`migrations/001_console.sql`) for `dse_audit` (append-only)
//!   and `dse_approval`, and reads live `dse_work` and `dse_lease` rows via [`PgRuntimeInspector`].

use crate::approval::{
    ApprovalRequest, ApprovalStatus, ApprovalStore, DangerousAction, InMemoryApprovalStore,
};
use crate::audit::{AuditEntry, AuditStore, InMemoryAuditStore};
use crate::auth::Role;
use async_trait::async_trait;
use chrono::{DateTime, Utc};
use dse_coord_local::Local;
use dse_coord_pg::PgCoord;
use dse_core::traits::{
    ConfigStore, LeaderElection, Lease, LeaseStore, LeasedSplit, StateStore, WorkQueue,
};
use dse_core::{Error, Result, Split, SplitPayload};
use dse_state_pg::PgStateStore;
use serde_json::Value;
use sqlx::postgres::PgPoolOptions;
use sqlx::{PgPool, Row};
use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::RwLock;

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
    pub pg_max_connections: u32,
}

impl Default for StoreConfig {
    fn default() -> Self {
        Self {
            mode: StoreMode::Local,
            pg_url: None,
            pg_max_connections: 10,
        }
    }
}

impl std::fmt::Debug for StoreConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("StoreConfig")
            .field("mode", &self.mode)
            .field("pg_url", &self.pg_url.as_ref().map(|_| "<redacted>"))
            .field("pg_max_connections", &self.pg_max_connections)
            .finish()
    }
}

// ---------------------------------------------------------------------------
// Read-only RuntimeInspector views (for /jobs and /cluster)
// ---------------------------------------------------------------------------

#[derive(Debug, Clone)]
pub struct WorkItemView {
    pub id: String,
    pub job_id: u64,
    pub table: String,
    pub payload_kind: String,
    pub estimated_rows: String,
    pub state: String,
    pub owner: String,
    pub token: String,
    pub expires_at: String,
}

#[derive(Debug, Clone)]
pub struct LeaseView {
    pub key: String,
    pub category: String,
    pub owner: String,
    pub token: u64,
    pub expires_at: String,
    pub active: bool,
}

#[derive(Debug, Clone)]
pub struct WorkerView {
    pub owner: String,
    pub is_leader: bool,
    pub active_leases: usize,
    pub held_keys: String,
    pub latest_expiry: String,
}

#[derive(Debug, Clone, Default)]
pub struct ClusterSnapshot {
    pub leader: Option<LeaseView>,
    pub workers: Vec<WorkerView>,
}

/// Read-only inspection contract for `/jobs` and `/cluster`.
///
/// `dse-core`'s coordination traits (`LeaseStore`, `WorkQueue`, `LeaderElection`) intentionally
/// expose write/claim primitives only; this internal trait bridges read-only UI inspection for
/// both PostgreSQL (`dse_work` / `dse_lease`) and Local mode.
#[async_trait]
pub trait RuntimeInspector: Send + Sync {
    async fn list_work_items(&self, limit: usize) -> Result<Vec<WorkItemView>>;
    async fn list_leases(&self, limit: usize) -> Result<Vec<LeaseView>>;
    async fn cluster_snapshot(&self) -> Result<ClusterSnapshot>;
}

fn payload_kind_label(payload: &SplitPayload) -> &'static str {
    match payload {
        SplitPayload::RowId { .. } => "rowid",
        SplitPayload::Index { .. } => "index",
        SplitPayload::Serial { .. } => "serial",
        SplitPayload::Holes(_) => "holes",
        SplitPayload::Watermark { .. } => "watermark",
        SplitPayload::Null { .. } => "null",
    }
}

fn lease_category(key: &str) -> &'static str {
    if key == "leader" {
        "leader"
    } else if key.starts_with("lease:") {
        "lease"
    } else if key.starts_with("work:") {
        "work"
    } else if key.starts_with("slot:") {
        "slot"
    } else {
        "other"
    }
}

fn fmt_ts(dt: DateTime<Utc>) -> String {
    dt.format("%Y-%m-%d %H:%M:%S UTC").to_string()
}

fn aggregate_cluster(active_leases: Vec<LeaseView>) -> ClusterSnapshot {
    let mut leader: Option<LeaseView> = None;
    let mut by_owner: BTreeMap<String, (bool, Vec<String>, String)> = BTreeMap::new();

    for l in active_leases {
        if !l.active {
            continue;
        }
        let is_leader_key = l.key == "leader";
        if is_leader_key {
            leader = Some(l.clone());
        }
        let entry = by_owner
            .entry(l.owner.clone())
            .or_insert_with(|| (false, Vec::new(), l.expires_at.clone()));
        if is_leader_key {
            entry.0 = true;
        }
        entry.1.push(l.key);
        if l.expires_at > entry.2 {
            entry.2 = l.expires_at;
        }
    }

    let workers = by_owner
        .into_iter()
        .map(|(owner, (is_leader, keys, latest_expiry))| {
            let active_leases = keys.len();
            let held_keys = if keys.len() <= 3 {
                keys.join(", ")
            } else {
                format!("{}, +{}", keys[..3].join(", "), keys.len() - 3)
            };
            WorkerView {
                owner,
                is_leader,
                active_leases,
                held_keys,
                latest_expiry,
            }
        })
        .collect();

    ClusterSnapshot { leader, workers }
}

// ---------------------------------------------------------------------------
// LocalRuntime: wraps dse_coord_local::Local + mirrors work/leases for UI
// ---------------------------------------------------------------------------

#[derive(Clone)]
struct TrackedLease {
    key: String,
    owner: String,
    token: u64,
    expires_at: DateTime<Utc>,
}

#[derive(Clone)]
struct TrackedWork {
    split: Split,
    done: bool,
}

#[derive(Default)]
struct LocalMirror {
    work: BTreeMap<u64, TrackedWork>,
    leases: BTreeMap<String, TrackedLease>,
}

/// Wrapper around [`dse_coord_local::Local`] that delegates all coordination calls to `Local`
/// and records active work items and leases so `/jobs` and `/cluster` work in `local` mode.
#[derive(Clone)]
pub struct LocalRuntime {
    inner: Arc<Local>,
    mirror: Arc<RwLock<LocalMirror>>,
}

impl LocalRuntime {
    pub fn new(inner: Arc<Local>) -> Self {
        Self {
            inner,
            mirror: Arc::new(RwLock::new(LocalMirror::default())),
        }
    }

    async fn record_lease(&self, lease: &Lease, ttl: Duration) {
        let expires_at =
            Utc::now() + chrono::Duration::from_std(ttl).unwrap_or_else(|_| chrono::Duration::zero());
        let mut g = self.mirror.write().await;
        g.leases.insert(
            lease.key.clone(),
            TrackedLease {
                key: lease.key.clone(),
                owner: lease.owner.clone(),
                token: lease.token,
                expires_at,
            },
        );
    }

    async fn expire_lease(&self, key: &str) {
        let mut g = self.mirror.write().await;
        if let Some(l) = g.leases.get_mut(key) {
            l.expires_at = Utc::now() - chrono::Duration::seconds(1);
        }
    }
}

#[async_trait]
impl LeaseStore for LocalRuntime {
    async fn acquire(&self, key: &str, owner: &str, ttl: Duration) -> Result<Option<Lease>> {
        let res = self.inner.acquire(key, owner, ttl).await?;
        if let Some(ref l) = res {
            self.record_lease(l, ttl).await;
        }
        Ok(res)
    }

    async fn renew(&self, lease: &Lease, ttl: Duration) -> Result<()> {
        <Local as LeaseStore>::renew(&*self.inner, lease, ttl).await?;
        self.record_lease(lease, ttl).await;
        Ok(())
    }

    async fn release(&self, lease: &Lease) -> Result<()> {
        <Local as LeaseStore>::release(&*self.inner, lease).await?;
        self.expire_lease(&lease.key).await;
        Ok(())
    }
}

#[async_trait]
impl LeaderElection for LocalRuntime {
    async fn campaign(&self, owner: &str, ttl: Duration) -> Result<Option<Lease>> {
        let res = self.inner.campaign(owner, ttl).await?;
        if let Some(ref l) = res {
            self.record_lease(l, ttl).await;
        }
        Ok(res)
    }

    async fn renew(&self, lease: &Lease, ttl: Duration) -> Result<()> {
        <Local as LeaderElection>::renew(&*self.inner, lease, ttl).await?;
        self.record_lease(lease, ttl).await;
        Ok(())
    }

    async fn resign(&self, lease: &Lease) -> Result<()> {
        self.inner.resign(lease).await?;
        self.expire_lease(&lease.key).await;
        Ok(())
    }
}

#[async_trait]
impl WorkQueue for LocalRuntime {
    async fn enqueue(&self, split: Split) -> Result<()> {
        self.inner.enqueue(split.clone()).await?;
        let mut g = self.mirror.write().await;
        g.work.insert(split.id, TrackedWork { split, done: false });
        Ok(())
    }

    async fn lease(&self, worker: &str, n: usize, ttl: Duration) -> Result<Vec<LeasedSplit>> {
        let res = self.inner.lease(worker, n, ttl).await?;
        for ls in &res {
            self.record_lease(&ls.lease, ttl).await;
        }
        Ok(res)
    }

    async fn renew(&self, lease: &Lease, ttl: Duration) -> Result<()> {
        <Local as WorkQueue>::renew(&*self.inner, lease, ttl).await?;
        self.record_lease(lease, ttl).await;
        Ok(())
    }

    async fn complete(&self, lease: &Lease) -> Result<()> {
        self.inner.complete(lease).await?;
        if let Some(id) = lease
            .key
            .strip_prefix("work:")
            .and_then(|s| s.parse::<u64>().ok())
        {
            let mut g = self.mirror.write().await;
            if let Some(w) = g.work.get_mut(&id) {
                w.done = true;
            }
            if let Some(l) = g.leases.get_mut(&lease.key) {
                l.expires_at = Utc::now() - chrono::Duration::seconds(1);
            }
        }
        Ok(())
    }

    async fn fail(&self, lease: &Lease, retryable: bool) -> Result<()> {
        self.inner.fail(lease, retryable).await?;
        if let Some(id) = lease
            .key
            .strip_prefix("work:")
            .and_then(|s| s.parse::<u64>().ok())
        {
            let mut g = self.mirror.write().await;
            if let Some(w) = g.work.get_mut(&id) {
                w.done = !retryable;
            }
            if let Some(l) = g.leases.get_mut(&lease.key) {
                l.expires_at = Utc::now() - chrono::Duration::seconds(1);
            }
        }
        Ok(())
    }
}

#[async_trait]
impl RuntimeInspector for LocalRuntime {
    async fn list_work_items(&self, limit: usize) -> Result<Vec<WorkItemView>> {
        let now = Utc::now();
        let g = self.mirror.read().await;
        let mut items: Vec<&TrackedWork> = g.work.values().collect();
        items.sort_by_key(|w| {
            (
                w.done,
                std::cmp::Reverse(w.split.estimated_rows.unwrap_or(0)),
                w.split.id,
            )
        });
        let take_n = if limit == 0 { items.len() } else { limit };
        let out = items
            .into_iter()
            .take(take_n)
            .map(|w| {
                let lease_key = format!("work:{}", w.split.id);
                let active_lease = g.leases.get(&lease_key).filter(|l| l.expires_at > now);
                let state = if w.done {
                    "done"
                } else if active_lease.is_some() {
                    "leased"
                } else {
                    "pending"
                };
                WorkItemView {
                    id: w.split.id.to_string(),
                    job_id: w.split.job_id,
                    table: w.split.table.clone(),
                    payload_kind: payload_kind_label(&w.split.payload).to_string(),
                    estimated_rows: w
                        .split
                        .estimated_rows
                        .map(|v| v.to_string())
                        .unwrap_or_else(|| "-".into()),
                    state: state.into(),
                    owner: active_lease
                        .map(|l| l.owner.clone())
                        .unwrap_or_else(|| "-".into()),
                    token: active_lease
                        .map(|l| l.token.to_string())
                        .unwrap_or_else(|| "-".into()),
                    expires_at: active_lease
                        .map(|l| fmt_ts(l.expires_at))
                        .unwrap_or_else(|| "-".into()),
                }
            })
            .collect();
        Ok(out)
    }

    async fn list_leases(&self, limit: usize) -> Result<Vec<LeaseView>> {
        let now = Utc::now();
        let g = self.mirror.read().await;
        let mut rows: Vec<LeaseView> = g
            .leases
            .values()
            .map(|l| LeaseView {
                key: l.key.clone(),
                category: lease_category(&l.key).into(),
                owner: l.owner.clone(),
                token: l.token,
                expires_at: fmt_ts(l.expires_at),
                active: l.expires_at > now,
            })
            .collect();
        rows.sort_by(|a, b| b.active.cmp(&a.active).then_with(|| a.key.cmp(&b.key)));
        if limit > 0 {
            rows.truncate(limit);
        }
        Ok(rows)
    }

    async fn cluster_snapshot(&self) -> Result<ClusterSnapshot> {
        let leases = self.list_leases(0).await?;
        Ok(aggregate_cluster(leases))
    }
}

// ---------------------------------------------------------------------------
// PostgreSQL stores: migrations, PgAuditStore, PgApprovalStore, PgRuntimeInspector
// ---------------------------------------------------------------------------

fn pg_err(e: sqlx::Error) -> Error {
    Error::Backend(e.to_string())
}

/// Run idempotent console migrations (`dse_audit` append-only table + trigger, `dse_approval`)
/// under a schema-scoped advisory transaction lock.
pub async fn run_console_migrations(pool: &PgPool) -> Result<()> {
    let mut tx = pool.begin().await.map_err(pg_err)?;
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
                // Distinguish NotFound vs Conflict (status already changed).
                if self.get(id).await?.is_some() {
                    Err(Error::Conflict)
                } else {
                    Err(Error::NotFound)
                }
            }
        }
    }
}

/// Read-only PostgreSQL runtime inspector reading live `dse_work` and `dse_lease` tables
/// maintained by `dse-coord-pg`.
#[derive(Clone)]
pub struct PgRuntimeInspector {
    pool: PgPool,
}

impl PgRuntimeInspector {
    pub fn from_pool(pool: PgPool) -> Self {
        Self { pool }
    }
}

#[async_trait]
impl RuntimeInspector for PgRuntimeInspector {
    async fn list_work_items(&self, limit: usize) -> Result<Vec<WorkItemView>> {
        let lim = if limit == 0 {
            1000i64
        } else {
            i64::try_from(limit).map_err(|_| Error::Overflow)?
        };
        let rows = sqlx::query(
            "SELECT w.id, w.split, w.est_rows::text AS est_rows, w.done, \
                    l.owner, l.token, l.expires, (l.expires > now()) AS lease_active \
             FROM dse_work w \
             LEFT JOIN dse_lease l ON l.key = 'work:' || w.id \
             ORDER BY w.done ASC, w.est_rows DESC, w.id ASC \
             LIMIT $1",
        )
        .bind(lim)
        .fetch_all(&self.pool)
        .await
        .map_err(pg_err)?;

        let mut out = Vec::with_capacity(rows.len());
        for r in rows {
            let id: String = r.get("id");
            let split_val: Value = r.get("split");
            let est_rows: String = r.get("est_rows");
            let done: bool = r.get("done");
            let owner: Option<String> = r.get("owner");
            let token: Option<i64> = r.get("token");
            let expires: Option<DateTime<Utc>> = r.get("expires");
            let lease_active: Option<bool> = r.get("lease_active");

            let (job_id, table, payload_kind) =
                if let Ok(split) = serde_json::from_value::<Split>(split_val) {
                    (
                        split.job_id,
                        split.table,
                        payload_kind_label(&split.payload).to_string(),
                    )
                } else {
                    (0, "-".into(), "unknown".into())
                };

            let is_leased = lease_active.unwrap_or(false);
            let state = if done {
                "done"
            } else if is_leased {
                "leased"
            } else {
                "pending"
            };
            out.push(WorkItemView {
                id,
                job_id,
                table,
                payload_kind,
                estimated_rows: est_rows,
                state: state.into(),
                owner: if is_leased {
                    owner.unwrap_or_else(|| "-".into())
                } else {
                    "-".into()
                },
                token: if is_leased {
                    token.map(|v| v.to_string()).unwrap_or_else(|| "-".into())
                } else {
                    "-".into()
                },
                expires_at: if is_leased {
                    expires.map(fmt_ts).unwrap_or_else(|| "-".into())
                } else {
                    "-".into()
                },
            });
        }
        Ok(out)
    }

    async fn list_leases(&self, limit: usize) -> Result<Vec<LeaseView>> {
        let lim = if limit == 0 {
            1000i64
        } else {
            i64::try_from(limit).map_err(|_| Error::Overflow)?
        };
        let rows = sqlx::query(
            "SELECT key, owner, token, expires, (expires > now()) AS active \
             FROM dse_lease \
             ORDER BY active DESC, key ASC \
             LIMIT $1",
        )
        .bind(lim)
        .fetch_all(&self.pool)
        .await
        .map_err(pg_err)?;

        let mut out = Vec::with_capacity(rows.len());
        for r in rows {
            let key: String = r.get("key");
            let owner: String = r.get("owner");
            let token = u64::try_from(r.get::<i64, _>("token")).unwrap_or(0);
            let expires: DateTime<Utc> = r.get("expires");
            let active: bool = r.get("active");
            out.push(LeaseView {
                category: lease_category(&key).into(),
                key,
                owner,
                token,
                expires_at: fmt_ts(expires),
                active,
            });
        }
        Ok(out)
    }

    async fn cluster_snapshot(&self) -> Result<ClusterSnapshot> {
        let leases = self.list_leases(0).await?;
        Ok(aggregate_cluster(leases))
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
    pub audit_store: Arc<dyn AuditStore>,
    pub approval_store: Arc<dyn ApprovalStore>,
    pub inspector: Arc<dyn RuntimeInspector>,
}

impl StoreBundle {
    /// Build a volatile single-process bundle backed by [`dse_coord_local::Local`].
    pub fn local() -> Self {
        Self::from_local(Arc::new(Local::default()))
    }

    /// Build a `local` bundle sharing an existing [`dse_coord_local::Local`] instance.
    pub fn from_local(local: Arc<Local>) -> Self {
        let runtime = Arc::new(LocalRuntime::new(Arc::clone(&local)));
        Self {
            mode: StoreMode::Local,
            config_store: Arc::clone(&local) as Arc<dyn ConfigStore>,
            state_store: local as Arc<dyn StateStore>,
            lease_store: Arc::clone(&runtime) as Arc<dyn LeaseStore>,
            leader_election: Arc::clone(&runtime) as Arc<dyn LeaderElection>,
            work_queue: Arc::clone(&runtime) as Arc<dyn WorkQueue>,
            audit_store: Arc::new(InMemoryAuditStore::new()),
            approval_store: Arc::new(InMemoryApprovalStore::new()),
            inspector: runtime as Arc<dyn RuntimeInspector>,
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
        let inspector = Arc::new(PgRuntimeInspector::from_pool(pool));
        Ok(Self {
            mode: StoreMode::Pg,
            config_store: Arc::clone(&coord) as Arc<dyn ConfigStore>,
            state_store: state as Arc<dyn StateStore>,
            lease_store: Arc::clone(&coord) as Arc<dyn LeaseStore>,
            leader_election: Arc::clone(&coord) as Arc<dyn LeaderElection>,
            work_queue: coord as Arc<dyn WorkQueue>,
            audit_store: audit as Arc<dyn AuditStore>,
            approval_store: approval as Arc<dyn ApprovalStore>,
            inspector: inspector as Arc<dyn RuntimeInspector>,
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
                let pool = PgPoolOptions::new()
                    .max_connections(cfg.pg_max_connections.max(1))
                    .connect(url)
                    .await
                    .map_err(|e| Error::Backend(format!("connect PostgreSQL failed: {e}")))?;
                Self::from_pg_pool(pool).await
            }
        }
    }
}
