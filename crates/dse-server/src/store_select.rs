//! Independent store selection for the server: the coordination mode (`local`, `pg`, `k8s`)
//! plus a metaStore (config, users, tokens, approvals, sessions), an auditStore and a stateStore
//! (checkpoints), each chosen from `pg`, `doris`, `s3` or `sqlite` (and the in-memory `local`
//! for single-process development).
//!
//! Environment (CLI flags override some of them, see `main.rs`):
//! - `DSE_COORD_MODE` (or the older `DSE_STORE_MODE`): `local` | `pg` | `k8s`;
//! - `DSE_META_STORE_MODE`: local coordination defaults to SQLite with `DSE_SQLITE_PATH`,
//!   otherwise memory. PG defaults to PG and k8s to Doris.
//! - `DSE_AUDIT_STORE_MODE`: default the metaStore mode;
//! - `DSE_STATE_STORE_MODE`: same defaults as metadata, independently selectable.
//! - `DSE_PG_URL` for every role on `pg`; `DSE_DORIS_*` for `doris`; `DSE_S3_*` plus
//!   `DSE_S3_META_PREFIX` (default `dse-meta/`) for `s3`; `DSE_SQLITE_PATH` for `sqlite`.
//!
//! - `DSE_S3_META_CONDITIONAL_WRITES` (default `true`): `false` treats the S3 metaStore as
//!   single-writer.
//!
//! Single-writer meta backends (Doris, and S3 without conditional writes) need one writer at a
//! time. In pg coordination each of their writes takes the one slot of the `meta:write` PG
//! limiter scope first ([`dse_core::meta_lock`]); in k8s coordination the leader applies them.
//!
//! In k8s mode the server never runs for leader. It starts a client-only coordination node
//! (internal RPC bound to `127.0.0.1:0`, no election loop) that finds the leader from the
//! Kubernetes Lease and forwards the work queue, run-now, worker and lease views to it, and it
//! wraps the metaStore's config store and the four console stores (audit, sessions, API tokens,
//! approvals) in leader-routed stores, so every meta write is applied by the leader: one writer
//! however many server replicas run.
//!
//! Every store is opened at startup; an unreachable one stops the server with an error that
//! names the role and the mode (the Doris and S3 checkpoint readers are the exception: they
//! connect on first use and fail each read until the store answers).
use crate::approval::{ApprovalStore, InMemoryApprovalStore};
use crate::audit::{AuditStore, InMemoryAuditStore};
use crate::auth::{InMemorySessionStore, SessionStore};
use crate::meta::{
    ConfigMetaRevisionStore, LocalMetaRevisionStore, MetaRevisionStore, PgMetaRevisionStore,
};
use crate::stores::{
    PgApiTokenStore, PgApprovalStore, PgAuditStore, PgSessionStore, StateStoreMode, StoreBundle,
    StoreConfig, StoreMode, connect_pg, run_console_migrations, s3_operator, select_state_store,
};
use crate::tokens::{ApiTokenStore, InMemoryApiTokenStore};
use dse_coord_k8s::{K8sCoordConfig, K8sCoordNode, K8sLeaseConfig, TrackedTables};
use dse_coord_local::Local;
use dse_coord_pg::PgCoord;
use dse_core::meta_lock::{
    LockedApiTokenStore, LockedApprovalStore, LockedAuditStore, LockedConfigStore,
    LockedSessionStore, MetaWriteLock,
};
use dse_core::traits::{
    ConfigStore, LeaderElection, LeaseStore, RuntimeInspector, SecretProvider, StateStore,
    WorkQueue, WorkerRegistry,
};
use dse_core::{Error, Result};
use dse_state_doris::{DorisConfigStore, DorisConsoleStores, DorisMetaOptions, doris_pool_opts};
use dse_state_pg::PgStateStore;
use dse_state_s3::S3MetaStore;
use dse_store_sqlite::SqliteDb;
use sqlx::PgPool;
use std::sync::Arc;
use std::time::Duration;

/// Backend of the metaStore or the auditStore.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MetaStoreMode {
    /// In-memory, single process (development and tests).
    Local,
    Pg,
    Doris,
    S3,
    Sqlite,
}

impl MetaStoreMode {
    pub fn parse(s: &str) -> Result<Self> {
        match s.trim().to_ascii_lowercase().as_str() {
            "local" | "memory" => Ok(Self::Local),
            "pg" | "postgres" | "postgresql" => Ok(Self::Pg),
            "doris" => Ok(Self::Doris),
            "s3" | "minio" => Ok(Self::S3),
            "sqlite" => Ok(Self::Sqlite),
            other => Err(Error::InvalidInput(format!(
                "unsupported meta store mode '{other}' (expected pg, doris, s3, sqlite or local)"
            ))),
        }
    }
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Local => "local",
            Self::Pg => "pg",
            Self::Doris => "doris",
            Self::S3 => "s3",
            Self::Sqlite => "sqlite",
        }
    }
    /// The default metaStore for a coordination mode.
    pub const fn default_for(coord: StoreMode) -> Self {
        match coord {
            StoreMode::Local => Self::Local,
            StoreMode::Pg => Self::Pg,
            StoreMode::K8s => Self::Doris,
            StoreMode::S3 => Self::S3,
        }
    }
}

/// metaStore and auditStore selection.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MetaSelection {
    /// `None`: [`MetaStoreMode::default_for`] the coordination mode.
    pub meta: Option<MetaStoreMode>,
    /// `None`: the metaStore mode.
    pub audit: Option<MetaStoreMode>,
    /// SQLite database file for every role on `sqlite`.
    pub sqlite_path: Option<String>,
    /// Object prefix of the S3 metaStore and auditStore inside `DSE_S3_BUCKET`.
    pub s3_prefix: String,
    /// `DSE_S3_META_CONDITIONAL_WRITES` (default true). `false` treats the S3 metaStore as
    /// single-writer even when the client reports conditional-write support (an S3-compatible
    /// store that accepts the headers but ignores them).
    pub s3_conditional_writes: bool,
}

impl Default for MetaSelection {
    fn default() -> Self {
        Self {
            meta: None,
            audit: None,
            sqlite_path: None,
            s3_prefix: "dse-meta/".into(),
            s3_conditional_writes: true,
        }
    }
}

impl MetaSelection {
    /// A local file switches the default from process-private to shared metadata.
    pub fn effective_mode(&self, coord: StoreMode) -> MetaStoreMode {
        self.meta.unwrap_or_else(|| {
            if coord == StoreMode::Local && self.sqlite_path.is_some() {
                MetaStoreMode::Sqlite
            } else {
                MetaStoreMode::default_for(coord)
            }
        })
    }

    /// `DSE_META_STORE_MODE`, `DSE_AUDIT_STORE_MODE`, `DSE_SQLITE_PATH`, `DSE_S3_META_PREFIX`.
    pub fn from_env_with(get: impl Fn(&str) -> Option<String>) -> Result<Self> {
        let get = |k: &str| get(k).filter(|v| !v.trim().is_empty());
        let mut s = Self::default();
        if let Some(v) = get("DSE_META_STORE_MODE") {
            s.meta = Some(MetaStoreMode::parse(&v)?);
        }
        if let Some(v) = get("DSE_AUDIT_STORE_MODE") {
            s.audit = Some(MetaStoreMode::parse(&v)?);
        }
        s.sqlite_path = get("DSE_SQLITE_PATH");
        if let Some(v) = get("DSE_S3_META_CONDITIONAL_WRITES") {
            s.s3_conditional_writes = match v.trim().to_ascii_lowercase().as_str() {
                "true" | "1" | "yes" => true,
                "false" | "0" | "no" => false,
                other => {
                    return Err(Error::InvalidInput(format!(
                        "DSE_S3_META_CONDITIONAL_WRITES must be true or false, got '{other}'"
                    )));
                }
            };
        }
        if let Some(v) = get("DSE_S3_META_PREFIX") {
            let v = v.trim().trim_start_matches('/');
            s.s3_prefix = if v.ends_with('/') {
                v.to_string()
            } else {
                format!("{v}/")
            };
        }
        Ok(s)
    }
}

/// How the server finds and calls the leader in k8s mode; names match the worker's settings.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct K8sClientConfig {
    /// Identity of this server pod (`POD_NAME`), prefixed so it never matches a worker.
    pub pod_id: String,
    pub namespace: String,
    pub lease_name: String,
    /// Secret reference of the internal RPC bearer secret shared with the workers.
    pub rpc_secret_ref: String,
}

impl Default for K8sClientConfig {
    fn default() -> Self {
        Self {
            pod_id: "dse-server".into(),
            namespace: "default".into(),
            lease_name: "dse-leader".into(),
            rpc_secret_ref: "env:DSE_K8S_RPC_SECRET".into(),
        }
    }
}

impl K8sClientConfig {
    /// `POD_NAME`, `DSE_K8S_NAMESPACE` (or `POD_NAMESPACE`), `DSE_K8S_LEASE_NAME`,
    /// `DSE_K8S_RPC_SECRET_REF`.
    pub fn from_env_with(get: impl Fn(&str) -> Option<String>) -> Self {
        let get = |k: &str| get(k).filter(|v| !v.trim().is_empty());
        let mut c = Self::default();
        if let Some(v) = get("POD_NAME").or_else(|| get("HOSTNAME")) {
            c.pod_id = format!("server-{v}");
        }
        if let Some(v) = get("DSE_K8S_NAMESPACE").or_else(|| get("POD_NAMESPACE")) {
            c.namespace = v;
        }
        if let Some(v) = get("DSE_K8S_LEASE_NAME") {
            c.lease_name = v;
        }
        if let Some(v) = get("DSE_K8S_RPC_SECRET_REF") {
            c.rpc_secret_ref = v;
        }
        c
    }
}

/// Injectable dependencies of [`StoreBundle::from_config_with`].
#[derive(Clone, Default)]
pub struct BuildDeps {
    /// Secret provider for store credentials; the standard chain when `None`.
    pub secrets: Option<Arc<dyn SecretProvider>>,
    /// Kubernetes client for k8s mode; the in-cluster or kubeconfig client when `None`.
    pub kube_client: Option<dse_coord_k8s::kube::Client>,
}

fn unreachable(role: &str, mode: &str, e: Error) -> Error {
    match e {
        Error::InvalidInput(m) => Error::InvalidInput(format!("{role} '{mode}': {m}")),
        other => Error::Backend(format!(
            "{role} '{mode}' is unreachable or misconfigured, refusing to start: {other}"
        )),
    }
}

/// Everything the metaStore provides except audit.
struct MetaStores {
    config: Arc<dyn ConfigStore>,
    approval: Arc<dyn ApprovalStore>,
    session: Arc<dyn SessionStore>,
    api_token: Arc<dyn ApiTokenStore>,
    /// Native revision store when the backend has one.
    revisions: Option<Arc<dyn MetaRevisionStore>>,
}

/// Lazily opened shared backends, so roles on the same backend share one pool or file.
struct Backends<'a> {
    cfg: &'a StoreConfig,
    secrets: Arc<dyn SecretProvider>,
    local: Option<Arc<Local>>,
    pg: Option<PgPool>,
    pg_coord: Option<Arc<PgCoord>>,
    doris: Option<mysql_async::Pool>,
    sqlite: Option<SqliteDb>,
    s3_meta: Option<S3MetaStore>,
}

impl Backends<'_> {
    fn local(&mut self) -> Arc<Local> {
        Arc::clone(self.local.get_or_insert_with(|| Arc::new(Local::default())))
    }
    async fn pg(&mut self, role: &str) -> Result<PgPool> {
        if let Some(p) = &self.pg {
            return Ok(p.clone());
        }
        let p = connect_pg(self.cfg, role).await?;
        self.pg = Some(p.clone());
        Ok(p)
    }
    async fn pg_coord(&mut self, role: &str) -> Result<Arc<PgCoord>> {
        if let Some(c) = &self.pg_coord {
            return Ok(Arc::clone(c));
        }
        let pool = self.pg(role).await?;
        let c = Arc::new(PgCoord::new(pool).await?);
        self.pg_coord = Some(Arc::clone(&c));
        Ok(c)
    }
    async fn doris(&mut self) -> Result<mysql_async::Pool> {
        if let Some(p) = &self.doris {
            return Ok(p.clone());
        }
        let d = &self.cfg.state.doris;
        let pass = match d.password_secret_ref.as_deref().map(str::trim) {
            Some(sref) if !sref.is_empty() => Some(self.secrets.resolve(sref).await?),
            _ => None,
        };
        let p = mysql_async::Pool::new(doris_pool_opts(
            d.host.clone(),
            d.port,
            d.user.clone(),
            pass,
        ));
        self.doris = Some(p.clone());
        Ok(p)
    }
    fn doris_opts(&self) -> DorisMetaOptions {
        let d = &self.cfg.state.doris;
        DorisMetaOptions::default()
            .with_database(&d.database)
            .with_replication_num(d.replication_num)
    }
    async fn sqlite(&mut self) -> Result<SqliteDb> {
        if let Some(db) = &self.sqlite {
            return Ok(db.clone());
        }
        let path = self.cfg.meta.sqlite_path.as_deref().ok_or_else(|| {
            Error::InvalidInput("DSE_SQLITE_PATH is required for the sqlite stores".into())
        })?;
        let db = SqliteDb::open(path).await?;
        self.sqlite = Some(db.clone());
        Ok(db)
    }
    async fn s3_meta(&mut self) -> Result<S3MetaStore> {
        if let Some(s) = &self.s3_meta {
            return Ok(s.clone());
        }
        let op = s3_operator(
            &self.cfg.state.s3,
            self.secrets.as_ref(),
            Some(&self.cfg.meta.s3_prefix),
        )
        .await?;
        // Fail closed now rather than on the first login.
        op.list("config/")
            .await
            .map_err(|e| Error::Backend(format!("cannot list the S3 meta prefix: {e}")))?;
        let s = S3MetaStore::new(op);
        if !s.supports_conditional_writes() {
            tracing::warn!(
                "the S3 metaStore backend lacks conditional writes; only one writer is safe \
                 (run scripts/s3-cas-check.sh against it)"
            );
        }
        self.s3_meta = Some(s.clone());
        Ok(s)
    }

    /// Whether `mode` (already opened) cannot arbitrate between several writers: Doris, and S3
    /// without conditional writes.
    fn single_writer(&self, mode: MetaStoreMode) -> bool {
        match mode {
            MetaStoreMode::Doris => true,
            MetaStoreMode::S3 => {
                !(self.cfg.meta.s3_conditional_writes
                    && self
                        .s3_meta
                        .as_ref()
                        .is_some_and(S3MetaStore::supports_conditional_writes))
            }
            _ => false,
        }
    }

    async fn meta(&mut self, mode: MetaStoreMode) -> Result<MetaStores> {
        Ok(match mode {
            MetaStoreMode::Local => {
                let local = self.local();
                MetaStores {
                    config: Arc::clone(&local) as _,
                    approval: Arc::new(InMemoryApprovalStore::new()),
                    session: Arc::new(InMemorySessionStore::new()),
                    api_token: Arc::new(InMemoryApiTokenStore::new()),
                    revisions: Some(Arc::new(LocalMetaRevisionStore(local))),
                }
            }
            MetaStoreMode::Pg => {
                let coord = self.pg_coord("metaStore").await?;
                let pool = self.pg("metaStore").await?;
                run_console_migrations(&pool).await?;
                MetaStores {
                    config: Arc::clone(&coord) as _,
                    approval: Arc::new(PgApprovalStore::from_pool(pool.clone())),
                    session: Arc::new(PgSessionStore::from_pool(pool.clone())),
                    api_token: Arc::new(PgApiTokenStore::from_pool(pool)),
                    revisions: Some(Arc::new(PgMetaRevisionStore((*coord).clone()))),
                }
            }
            MetaStoreMode::Doris => {
                let pool = self.doris().await?;
                let opts = self.doris_opts();
                let config = DorisConfigStore::new(pool.clone(), opts.clone()).await?;
                let console = DorisConsoleStores::new(pool, &opts).await?;
                MetaStores {
                    config: Arc::new(config),
                    approval: Arc::new(console.approval_store()),
                    session: Arc::new(console.session_store()),
                    api_token: Arc::new(console.api_token_store()),
                    revisions: None,
                }
            }
            MetaStoreMode::S3 => {
                let s = self.s3_meta().await?;
                MetaStores {
                    config: Arc::new(s.config_store()),
                    approval: Arc::new(s.approval_store()),
                    session: Arc::new(s.session_store()),
                    api_token: Arc::new(s.api_token_store()),
                    revisions: None,
                }
            }
            MetaStoreMode::Sqlite => {
                let db = self.sqlite().await?;
                MetaStores {
                    config: Arc::new(db.config_store()),
                    approval: Arc::new(db.approval_store()),
                    session: Arc::new(db.session_store()),
                    api_token: Arc::new(db.api_token_store()),
                    revisions: None,
                }
            }
        })
    }

    async fn audit(&mut self, mode: MetaStoreMode) -> Result<Arc<dyn AuditStore>> {
        Ok(match mode {
            MetaStoreMode::Local => Arc::new(InMemoryAuditStore::new()),
            MetaStoreMode::Pg => {
                let pool = self.pg("auditStore").await?;
                run_console_migrations(&pool).await?;
                Arc::new(PgAuditStore::from_pool(pool))
            }
            MetaStoreMode::Doris => {
                let pool = self.doris().await?;
                let opts = self.doris_opts();
                Arc::new(DorisConsoleStores::new(pool, &opts).await?.audit_store())
            }
            MetaStoreMode::S3 => Arc::new(self.s3_meta().await?.audit_store()),
            MetaStoreMode::Sqlite => Arc::new(self.sqlite().await?.audit_store()),
        })
    }
}

/// The metaStore and auditStore of one process, for callers outside the server (the worker,
/// whose k8s leader applies the routed meta writes).
pub struct MetaBackends {
    /// Term-fenced storage on the metadata backend, independent of configuration changes.
    pub snapshots: Option<Arc<dyn StateStore>>,
    pub config: Arc<dyn ConfigStore>,
    pub console: dse_coord_k8s::ConsoleBackends,
    /// Native meta-column revision store, when the backend has one.
    pub revisions: Option<Arc<dyn MetaRevisionStore>>,
    /// The metaStore (config, sessions, tokens, approvals) cannot arbitrate between writers.
    pub single_writer_meta: bool,
    /// The auditStore cannot arbitrate between writers.
    pub single_writer_audit: bool,
}

impl MetaBackends {
    /// In coordination without a leader (pg), serialize the writes of the single-writer stores
    /// through `lock` (a one-slot PG limiter scope). Multi-writer stores are returned as they are.
    pub fn serialize_single_writer(self, lock: &MetaWriteLock) -> Self {
        let (config, console) = lock_single_writer(
            self.config,
            self.console,
            lock,
            self.single_writer_meta,
            self.single_writer_audit,
        );
        Self {
            config,
            console,
            ..self
        }
    }
}

/// Wrap the single-writer stores' writes in `lock`.
pub fn lock_single_writer(
    config: Arc<dyn ConfigStore>,
    console: dse_coord_k8s::ConsoleBackends,
    lock: &MetaWriteLock,
    meta: bool,
    audit: bool,
) -> (Arc<dyn ConfigStore>, dse_coord_k8s::ConsoleBackends) {
    let l = || lock.clone();
    let config: Arc<dyn ConfigStore> = if meta {
        Arc::new(LockedConfigStore {
            inner: config,
            lock: l(),
        })
    } else {
        config
    };
    let c = console;
    let console = dse_coord_k8s::ConsoleBackends {
        audit: if audit {
            Arc::new(LockedAuditStore {
                inner: c.audit,
                lock: l(),
            })
        } else {
            c.audit
        },
        session: if meta {
            Arc::new(LockedSessionStore {
                inner: c.session,
                lock: l(),
            })
        } else {
            c.session
        },
        api_token: if meta {
            Arc::new(LockedApiTokenStore {
                inner: c.api_token,
                lock: l(),
            })
        } else {
            c.api_token
        },
        approval: if meta {
            Arc::new(LockedApprovalStore {
                inner: c.approval,
                lock: l(),
            })
        } else {
            c.approval
        },
    };
    (config, console)
}

/// The process-wide [`MetaWriteLock`] owner: the pod name (or host) plus the process id, so two
/// processes never share an owner even with the default name.
pub fn meta_lock_owner(default_name: &str) -> String {
    let name = std::env::var("POD_NAME")
        .ok()
        .filter(|s| !s.trim().is_empty())
        .unwrap_or_else(|| default_name.to_string());
    format!("{name}:{}", std::process::id())
}

/// Open the metaStore and auditStore selected by `cfg` (the coordination parts are not built).
/// Errors name the role and mode like [`StoreBundle::from_config_with`].
pub async fn open_meta_stores(
    cfg: &StoreConfig,
    secrets: Arc<dyn SecretProvider>,
) -> Result<MetaBackends> {
    validate_selection(cfg)?;
    let mut b = Backends {
        cfg,
        secrets,
        local: None,
        pg: None,
        pg_coord: None,
        doris: None,
        sqlite: None,
        s3_meta: None,
    };
    let meta_mode = cfg.meta.effective_mode(cfg.mode);
    let audit_mode = cfg.meta.audit.unwrap_or(meta_mode);
    let meta = b
        .meta(meta_mode)
        .await
        .map_err(|e| unreachable("metaStore", meta_mode.as_str(), e))?;
    let audit = b
        .audit(audit_mode)
        .await
        .map_err(|e| unreachable("auditStore", audit_mode.as_str(), e))?;
    // Reuse the backend's token ordering for election terms. S3 snapshots live
    // under the deployment's metadata prefix, separate from table checkpoints.
    let snapshots: Option<Arc<dyn StateStore>> =
        if matches!(cfg.mode, StoreMode::K8s | StoreMode::S3) {
            Some(match meta_mode {
                MetaStoreMode::Pg => {
                    Arc::new(PgStateStore::new(b.pg("leader snapshots").await?).await?)
                }
                MetaStoreMode::Doris => Arc::new(
                    dse_state_doris::DorisStateStore::new(b.doris().await?, b.doris_opts()).await?,
                ),
                MetaStoreMode::S3 => Arc::new(dse_state_s3::S3StateStore::new(
                    s3_operator(&cfg.state.s3, b.secrets.as_ref(), Some(&cfg.meta.s3_prefix))
                        .await?,
                )),
                MetaStoreMode::Local | MetaStoreMode::Sqlite => {
                    return Err(Error::InvalidInput(
                        "leader snapshots require shared metadata".into(),
                    ));
                }
            })
        } else {
            None
        };
    Ok(MetaBackends {
        snapshots,
        config: meta.config,
        console: dse_coord_k8s::ConsoleBackends {
            audit,
            session: meta.session,
            api_token: meta.api_token,
            approval: meta.approval,
        },
        revisions: meta.revisions,
        single_writer_meta: b.single_writer(meta_mode),
        single_writer_audit: b.single_writer(audit_mode),
    })
}

/// Reject combinations that cannot work before opening anything.
pub fn validate_selection(cfg: &StoreConfig) -> Result<()> {
    let coord = cfg.mode;
    let meta = cfg.meta.effective_mode(coord);
    let audit = cfg.meta.audit.unwrap_or(meta);
    for (role, m) in [("metaStore", meta), ("auditStore", audit)] {
        if m == MetaStoreMode::Local && coord != StoreMode::Local {
            return Err(Error::InvalidInput(format!(
                "{role} 'local' is in-memory and only works with coordination 'local'"
            )));
        }
        if m == MetaStoreMode::Sqlite && coord != StoreMode::Local {
            return Err(Error::InvalidInput(format!(
                "{role} 'sqlite' is single-node and requires local coordination"
            )));
        }
    }
    if cfg.state.mode == StateStoreMode::Sqlite && coord != StoreMode::Local {
        return Err(Error::InvalidInput(
            "stateStore 'sqlite' is single-node and requires local coordination".into(),
        ));
    }
    Ok(())
}

impl StoreBundle {
    /// [`StoreBundle::from_config`] with injectable secrets and Kubernetes client.
    pub async fn from_config_with(cfg: &StoreConfig, deps: BuildDeps) -> Result<Self> {
        validate_selection(cfg)?;
        let secrets: Arc<dyn SecretProvider> = deps
            .secrets
            .unwrap_or_else(|| Arc::new(dse_ops::ChainSecretProvider::default_standard()));
        let mut b = Backends {
            cfg,
            secrets: Arc::clone(&secrets),
            local: None,
            pg: None,
            pg_coord: None,
            doris: None,
            sqlite: None,
            s3_meta: None,
        };
        let meta_mode = cfg.meta.effective_mode(cfg.mode);
        let audit_mode = cfg.meta.audit.unwrap_or(meta_mode);

        // stateStore first: the k8s node is built with it.
        let sqlite_local = cfg.mode == StoreMode::Local && cfg.meta.sqlite_path.is_some();
        let state_mode = if sqlite_local
            && matches!(
                cfg.state.mode,
                StateStoreMode::SameAsStore | StateStoreMode::Local
            ) {
            StateStoreMode::Sqlite
        } else {
            cfg.state.mode
        };
        let state_store: Arc<dyn StateStore> = match (state_mode, cfg.mode) {
            (StateStoreMode::Sqlite, _) => Arc::new(
                b.sqlite()
                    .await
                    .map_err(|e| unreachable("stateStore", "sqlite", e))?
                    .state_store(),
            ),
            (StateStoreMode::Local, _) | (StateStoreMode::SameAsStore, StoreMode::Local) => {
                b.local() as _
            }
            (StateStoreMode::Pg, _) | (StateStoreMode::SameAsStore, StoreMode::Pg) => {
                let pool = b
                    .pg("stateStore")
                    .await
                    .map_err(|e| unreachable("stateStore", "pg", e))?;
                Arc::new(
                    PgStateStore::new(pool)
                        .await
                        .map_err(|e| unreachable("stateStore", "pg", e))?,
                )
            }
            (mode, coord) => {
                select_state_store(&cfg.state, coord, b.local() as _, secrets.as_ref())
                    .await
                    .map_err(|e| unreachable("stateStore", state_label(mode), e))?
            }
        };

        let meta = b
            .meta(meta_mode)
            .await
            .map_err(|e| unreachable("metaStore", meta_mode.as_str(), e))?;
        let audit_store = b
            .audit(audit_mode)
            .await
            .map_err(|e| unreachable("auditStore", audit_mode.as_str(), e))?;

        struct Coord {
            lease: Arc<dyn LeaseStore>,
            election: Arc<dyn LeaderElection>,
            queue: Arc<dyn WorkQueue>,
            registry: Arc<dyn WorkerRegistry>,
            inspector: Arc<dyn RuntimeInspector>,
        }
        let mut k8s_node = None;
        let mut config_store = meta.config;
        let mut console = dse_coord_k8s::ConsoleBackends {
            audit: audit_store,
            session: meta.session,
            api_token: meta.api_token,
            approval: meta.approval,
        };
        let coord = match cfg.mode {
            StoreMode::Local if sqlite_local => {
                let c = Arc::new(b.sqlite().await?.coord());
                let (meta_single, audit_single) =
                    (b.single_writer(meta_mode), b.single_writer(audit_mode));
                if meta_single || audit_single {
                    let lock = MetaWriteLock::new(c.clone(), &meta_lock_owner("dse-server"));
                    (config_store, console) =
                        lock_single_writer(config_store, console, &lock, meta_single, audit_single);
                }
                Coord {
                    lease: c.clone(),
                    election: c.clone(),
                    queue: c.clone(),
                    registry: c.clone(),
                    inspector: c,
                }
            }
            StoreMode::Local => {
                let l = b.local();
                Coord {
                    lease: Arc::clone(&l) as _,
                    election: Arc::clone(&l) as _,
                    queue: Arc::clone(&l) as _,
                    registry: Arc::clone(&l) as _,
                    inspector: l as _,
                }
            }
            StoreMode::Pg => {
                let c = b
                    .pg_coord("coordination")
                    .await
                    .map_err(|e| unreachable("coordination", "pg", e))?;
                // No leader to route through: PG serializes the single-writer stores' writes.
                let (meta_single, audit_single) =
                    (b.single_writer(meta_mode), b.single_writer(audit_mode));
                if meta_single || audit_single {
                    let lock =
                        MetaWriteLock::new(Arc::clone(&c) as _, &meta_lock_owner("dse-server"));
                    (config_store, console) =
                        lock_single_writer(config_store, console, &lock, meta_single, audit_single);
                }
                Coord {
                    lease: Arc::clone(&c) as _,
                    election: Arc::clone(&c) as _,
                    queue: Arc::clone(&c) as _,
                    registry: Arc::clone(&c) as _,
                    inspector: c as _,
                }
            }
            StoreMode::K8s | StoreMode::S3 => {
                let (node, handle) = if cfg.mode == StoreMode::S3 {
                    let op = election_operator(cfg, secrets.as_ref()).await?;
                    K8sCoordNode::start_s3(
                        client_config(&cfg.k8s),
                        op,
                        state_store.clone(),
                        Arc::new(TrackedTables::new(Vec::<String>::new())),
                        secrets,
                    )
                    .await
                } else {
                    start_leader_client(
                        &cfg.k8s,
                        deps.kube_client,
                        Arc::clone(&state_store),
                        secrets,
                    )
                    .await
                }
                .map_err(|e| unreachable("coordination", cfg.mode.as_str(), e))?;
                config_store = Arc::new(node.leader_routed_config_store(config_store).await);
                // Console writes too go through the leader, so the single-writer Doris (and
                // non-CAS S3) console stores stay safe with several server replicas.
                let routed = node.leader_routed_console_stores(console).await;
                console = dse_coord_k8s::ConsoleBackends {
                    audit: routed.audit,
                    session: routed.session,
                    api_token: routed.api_token,
                    approval: routed.approval,
                };
                k8s_node = Some(Arc::new(handle));
                let n = Arc::new(node);
                Coord {
                    lease: Arc::clone(&n) as _,
                    election: Arc::clone(&n) as _,
                    queue: Arc::clone(&n) as _,
                    registry: Arc::clone(&n) as _,
                    inspector: n as _,
                }
            }
        };
        let meta_revision_store = match (cfg.mode, meta.revisions) {
            // Revisions written through the leader-routed store stay consistent with the
            // workers' view in k8s mode.
            (StoreMode::K8s | StoreMode::S3, _) | (_, None) => {
                Arc::new(ConfigMetaRevisionStore(Arc::clone(&config_store))) as _
            }
            (_, Some(r)) => r,
        };
        Ok(Self {
            mode: cfg.mode,
            config_store,
            state_store,
            lease_store: coord.lease,
            leader_election: coord.election,
            work_queue: coord.queue,
            worker_registry: coord.registry,
            inspector: coord.inspector,
            audit_store: console.audit,
            approval_store: console.approval,
            session_store: console.session,
            api_token_store: console.api_token,
            meta_revision_store,
            k8s_node,
        })
    }
}

fn state_label(mode: StateStoreMode) -> &'static str {
    match mode {
        StateStoreMode::SameAsStore => "default",
        StateStoreMode::Local => "local",
        StateStoreMode::Pg => "pg",
        StateStoreMode::Doris => "doris",
        StateStoreMode::S3 => "s3",
        StateStoreMode::Sqlite => "sqlite",
    }
}

/// Share an election prefix across all nodes, independently of the metadata backend.
pub async fn election_operator(
    cfg: &StoreConfig,
    secrets: &dyn SecretProvider,
) -> Result<opendal::Operator> {
    let root = format!("{}coordination/", cfg.meta.s3_prefix);
    s3_operator(&cfg.state.s3, secrets, Some(&root)).await
}
fn client_config(k: &K8sClientConfig) -> K8sCoordConfig {
    K8sCoordConfig {
        pod_id: k.pod_id.clone(),
        bind_addr: "127.0.0.1:0".into(),
        advertise_addr: None,
        rpc_secret_ref: k.rpc_secret_ref.clone(),
        lease: K8sLeaseConfig {
            namespace: k.namespace.clone(),
            lease_name: k.lease_name.clone(),
            leader_addr: None,
            lease_duration: Duration::from_secs(15),
            renew_deadline: Duration::from_secs(10),
            retry_period: Duration::from_secs(2),
        },
    }
}

/// Start the server's client-only coordination node: it binds its internal RPC to loopback
/// (nothing calls a non-leader), never campaigns, and routes every operation to the leader it
/// finds in the Lease.
pub async fn start_leader_client(
    k: &K8sClientConfig,
    client: Option<dse_coord_k8s::kube::Client>,
    state_store: Arc<dyn StateStore>,
    secrets: Arc<dyn SecretProvider>,
) -> Result<(K8sCoordNode, dse_coord_k8s::NodeHandle)> {
    let client = match client {
        Some(c) => c,
        None => dse_coord_k8s::try_default_kube_client()
            .await
            .map_err(|e| Error::Backend(format!("failed to initialize Kubernetes client: {e}")))?,
    };
    let cfg = client_config(k);
    let tracked = Arc::new(TrackedTables::new(Vec::<String>::new()));
    K8sCoordNode::start(cfg, client, state_store, tracked, secrets).await
}

#[cfg(test)]
mod tests {
    use super::*;

    fn cfg(mode: StoreMode) -> StoreConfig {
        StoreConfig {
            mode,
            ..StoreConfig::default()
        }
    }

    #[test]
    fn defaults_follow_the_coordination_mode() {
        assert_eq!(
            MetaStoreMode::default_for(StoreMode::Local),
            MetaStoreMode::Local
        );
        assert_eq!(MetaStoreMode::default_for(StoreMode::Pg), MetaStoreMode::Pg);
        assert_eq!(
            MetaStoreMode::default_for(StoreMode::K8s),
            MetaStoreMode::Doris
        );
    }

    #[test]
    fn impossible_combinations_are_rejected_before_connecting() {
        let mut c = cfg(StoreMode::Pg);
        c.meta.meta = Some(MetaStoreMode::Local);
        assert!(
            validate_selection(&c)
                .unwrap_err()
                .to_string()
                .contains("in-memory")
        );
        let mut c = cfg(StoreMode::K8s);
        c.meta.audit = Some(MetaStoreMode::Sqlite);
        assert!(
            validate_selection(&c)
                .unwrap_err()
                .to_string()
                .contains("single-node")
        );
        let mut c = cfg(StoreMode::K8s);
        c.state.mode = StateStoreMode::Sqlite;
        assert!(validate_selection(&c).is_err());
        let mut c = cfg(StoreMode::K8s);
        c.meta.meta = Some(MetaStoreMode::S3);
        c.meta.audit = Some(MetaStoreMode::Pg);
        validate_selection(&c).unwrap();
    }

    #[test]
    fn env_selection_parses_each_role() {
        let env = |k: &str| {
            match k {
                "DSE_META_STORE_MODE" => Some("s3"),
                "DSE_AUDIT_STORE_MODE" => Some("pg"),
                "DSE_SQLITE_PATH" => Some("/data/dse.sqlite"),
                "DSE_S3_META_PREFIX" => Some("/prod/meta"),
                "DSE_S3_META_CONDITIONAL_WRITES" => Some("false"),
                _ => None,
            }
            .map(str::to_string)
        };
        let s = MetaSelection::from_env_with(env).unwrap();
        assert_eq!(s.meta, Some(MetaStoreMode::S3));
        assert_eq!(s.audit, Some(MetaStoreMode::Pg));
        assert_eq!(s.sqlite_path.as_deref(), Some("/data/dse.sqlite"));
        assert_eq!(s.s3_prefix, "prod/meta/");
        assert!(!s.s3_conditional_writes);
        assert!(MetaSelection::default().s3_conditional_writes);
        assert!(
            MetaSelection::from_env_with(|k| {
                (k == "DSE_S3_META_CONDITIONAL_WRITES").then(|| "maybe".to_string())
            })
            .is_err()
        );
        assert!(
            MetaSelection::from_env_with(|k| {
                (k == "DSE_META_STORE_MODE").then(|| "cassandra".to_string())
            })
            .is_err()
        );
        let k = K8sClientConfig::from_env_with(|k| {
            match k {
                "POD_NAME" => Some("dse-server-0"),
                "POD_NAMESPACE" => Some("dse"),
                _ => None,
            }
            .map(str::to_string)
        });
        assert_eq!(k.pod_id, "server-dse-server-0");
        assert_eq!(k.namespace, "dse");
        assert_eq!(k.lease_name, "dse-leader");
    }
}
