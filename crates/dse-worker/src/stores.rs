//! Construction of coordination (`local`, `pg`, `k8s`) and state (`local`, `pg`, `doris`, `s3`)
//! stores from [`WorkerConfig`], resolving all credentials exclusively through [`SecretProvider`].

use crate::config::{CoordMode, StateStoreMode, WorkerConfig};
use dse_coord_k8s::{K8sCoordConfig, K8sCoordNode, K8sLeaseConfig, NodeHandle, TrackedTables};
use dse_coord_local::Local;
use dse_coord_pg::PgCoord;
use dse_core::traits::{
    ConcurrencyLimiter, ConfigStore, LeaderElection, LeaseStore, RuntimeInspector, SecretProvider,
    StateStore, TriggerDedup, WorkQueue, WorkerRegistry,
};
use dse_core::{Error, Result};
use dse_server::{LocalMetaRevisionStore, MetaRevisionStore, PgMetaRevisionStore};
use dse_state_doris::{DorisConfigStore, DorisMetaOptions, DorisStateStore, doris_pool_opts};
use dse_state_pg::PgStateStore;
use dse_state_s3::S3StateStore;
use mysql_async::Pool as DorisPool;
use opendal::{Operator, services};
use sqlx::PgPool;
use sqlx::postgres::PgPoolOptions;
use std::sync::Arc;
use std::time::Duration;

/// Ready-to-run bundle of coordination, state, and config stores for a worker pod.
pub struct WorkerStores {
    pub config_store: Arc<dyn ConfigStore>,
    pub lease_store: Arc<dyn LeaseStore>,
    pub leader_election: Arc<dyn LeaderElection>,
    pub work_queue: Arc<dyn WorkQueue>,
    pub trigger_dedup: Arc<dyn TriggerDedup>,
    pub concurrency_limiter: Arc<dyn ConcurrencyLimiter>,
    pub worker_registry: Arc<dyn WorkerRegistry>,
    pub state_store: Arc<dyn StateStore>,
    pub inspector: Option<Arc<dyn RuntimeInspector>>,
    pub k8s_handle: Option<NodeHandle>,
    pub pg_pool: Option<PgPool>,
    pub meta_revisions: Option<Arc<dyn MetaRevisionStore>>,
}

fn validate_pg_schema(raw: &str) -> Result<String> {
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

async fn connect_pg_pool(
    url: &str,
    max_connections: u32,
    schema: Option<&str>,
    label: &str,
) -> Result<PgPool> {
    let schema_name = schema
        .filter(|s| !s.trim().is_empty())
        .map(validate_pg_schema)
        .transpose()?;
    let mut opts = PgPoolOptions::new().max_connections(max_connections.max(1));
    if let Some(s) = schema_name {
        opts = opts.after_connect(move |conn, _meta| {
            let sql = format!("SET search_path TO \"{s}\"");
            Box::pin(async move {
                sqlx::query(&sql).execute(conn).await?;
                Ok(())
            })
        });
    }
    opts.connect(url)
        .await
        .map_err(|e| Error::Backend(format!("failed to connect {label}: {e}")))
}

impl WorkerStores {
    /// Wire all traits to a shared in-memory [`Local`] backend (dev & in-process tests).
    pub fn from_local(local: Arc<Local>) -> Self {
        Self {
            config_store: Arc::clone(&local) as _,
            lease_store: Arc::clone(&local) as _,
            leader_election: Arc::clone(&local) as _,
            work_queue: Arc::clone(&local) as _,
            trigger_dedup: Arc::clone(&local) as _,
            concurrency_limiter: Arc::clone(&local) as _,
            worker_registry: Arc::clone(&local) as _,
            state_store: Arc::clone(&local) as _,
            inspector: Some(Arc::clone(&local) as _),
            k8s_handle: None,
            pg_pool: None,
            meta_revisions: Some(Arc::new(LocalMetaRevisionStore(local))),
        }
    }

    /// Wire all traits to an existing schema-scoped PostgreSQL pool (used by PG IT tests).
    pub async fn from_pg_pool(pool: PgPool) -> Result<Self> {
        let coord = Arc::new(PgCoord::new(pool.clone()).await?);
        let state = Arc::new(PgStateStore::new(pool.clone()).await?);
        Ok(Self {
            config_store: Arc::clone(&coord) as _,
            lease_store: Arc::clone(&coord) as _,
            leader_election: Arc::clone(&coord) as _,
            work_queue: Arc::clone(&coord) as _,
            trigger_dedup: Arc::clone(&coord) as _,
            concurrency_limiter: Arc::clone(&coord) as _,
            worker_registry: Arc::clone(&coord) as _,
            state_store: state,
            inspector: Some(Arc::clone(&coord) as _),
            k8s_handle: None,
            pg_pool: Some(pool),
            meta_revisions: Some(Arc::new(PgMetaRevisionStore((*coord).clone()))),
        })
    }

    /// Build coordination and state stores from [`WorkerConfig`] using `secrets`.
    pub async fn build(cfg: &WorkerConfig, secrets: Arc<dyn SecretProvider>) -> Result<Self> {
        cfg.validate()?;

        let local_shared: Option<Arc<Local>> = if cfg.coordination.mode == CoordMode::Local
            || cfg.state_store.mode == StateStoreMode::Local
        {
            Some(Arc::new(Local::default()))
        } else {
            None
        };

        // Share a single PgPool when both coordination and state store point to the same PG URL.
        let mut pg_pool: Option<(String, PgPool)> = None;
        let need_coord_pg = cfg.coordination.mode == CoordMode::Pg;
        let need_state_pg = cfg.state_store.mode == StateStoreMode::Pg;

        if need_coord_pg {
            let url = secrets.resolve(&cfg.coordination.pg_url_secret_ref).await?;
            let pool = connect_pg_pool(
                &url,
                cfg.coordination.pg_max_connections,
                cfg.coordination.pg_schema.as_deref(),
                "PG coord pool",
            )
            .await?;
            pg_pool = Some((cfg.coordination.pg_url_secret_ref.clone(), pool));
        }

        // 1. Build StateStore
        let mut doris_pool: Option<DorisPool> = None;
        let state_store: Arc<dyn StateStore> = match cfg.state_store.mode {
            StateStoreMode::Local => Arc::clone(local_shared.as_ref().unwrap()) as _,
            StateStoreMode::Pg => {
                let pool = match &pg_pool {
                    Some((sref, p))
                        if sref == &cfg.state_store.pg_url_secret_ref
                            && cfg.coordination.pg_schema == cfg.state_store.pg_schema =>
                    {
                        p.clone()
                    }
                    _ => {
                        let url = secrets.resolve(&cfg.state_store.pg_url_secret_ref).await?;
                        connect_pg_pool(
                            &url,
                            cfg.coordination.pg_max_connections.max(4),
                            cfg.state_store.pg_schema.as_deref(),
                            "PG state pool",
                        )
                        .await?
                    }
                };
                if pg_pool.is_none() {
                    pg_pool = Some((cfg.state_store.pg_url_secret_ref.clone(), pool.clone()));
                }
                Arc::new(PgStateStore::new(pool).await?)
            }
            StateStoreMode::Doris => {
                let d = &cfg.state_store.doris;
                let pass = match d.password_secret_ref.as_deref().map(str::trim) {
                    Some(sref) if !sref.is_empty() => Some(secrets.resolve(sref).await?),
                    _ => None,
                };
                let opts = doris_pool_opts(&d.host, d.port, &d.user, pass).pool_opts(
                    mysql_async::PoolOpts::default().with_constraints(
                        mysql_async::PoolConstraints::new(0, cfg.doris_concurrency_limit)
                            .ok_or_else(|| {
                                dse_core::Error::InvalidInput(
                                    "Doris connection limit must be positive".into(),
                                )
                            })?,
                    ),
                );
                let pool = DorisPool::new(opts);
                let meta_opts = DorisMetaOptions::default()
                    .with_database(&d.database)
                    .with_replication_num(d.replication_num);
                let store = DorisStateStore::new(pool.clone(), meta_opts).await?;
                doris_pool = Some(pool);
                Arc::new(store)
            }
            StateStoreMode::S3 => {
                let s = &cfg.state_store.s3;
                let access_key = secrets.resolve(&s.access_key_secret_ref).await?;
                let secret_key = secrets.resolve(&s.secret_key_secret_ref).await?;
                let mut builder = services::S3::default()
                    .endpoint(&s.endpoint)
                    .bucket(&s.bucket)
                    .region(&s.region)
                    .access_key_id(&access_key)
                    .secret_access_key(&secret_key);
                if !s.path_style {
                    builder = builder.enable_virtual_host_style();
                }
                dse_state_s3::install_rustls_crypto_provider();
                let op = Operator::new(builder)
                    .map_err(|e| Error::Backend(format!("failed to init S3 operator: {e}")))?;
                let store = S3StateStore::new(op).with_retention(s.retention)?;
                Arc::new(store)
            }
        };

        let shared_pg_pool = pg_pool.as_ref().map(|(_, p)| p.clone());

        // 2. Build Coordination + ConfigStore
        match cfg.coordination.mode {
            CoordMode::Local => {
                let local = Arc::clone(local_shared.as_ref().unwrap());
                Ok(Self {
                    config_store: Arc::clone(&local) as _,
                    lease_store: Arc::clone(&local) as _,
                    leader_election: Arc::clone(&local) as _,
                    work_queue: Arc::clone(&local) as _,
                    trigger_dedup: Arc::clone(&local) as _,
                    concurrency_limiter: Arc::clone(&local) as _,
                    worker_registry: Arc::clone(&local) as _,
                    state_store,
                    inspector: Some(Arc::clone(&local) as _),
                    k8s_handle: None,
                    pg_pool: shared_pg_pool,
                    meta_revisions: Some(Arc::new(LocalMetaRevisionStore(local))),
                })
            }
            CoordMode::Pg => {
                let (_, pool) = pg_pool.expect("pg_pool initialized for CoordMode::Pg");
                let coord = Arc::new(PgCoord::new(pool.clone()).await?);
                Ok(Self {
                    config_store: Arc::clone(&coord) as _,
                    lease_store: Arc::clone(&coord) as _,
                    leader_election: Arc::clone(&coord) as _,
                    work_queue: Arc::clone(&coord) as _,
                    trigger_dedup: Arc::clone(&coord) as _,
                    concurrency_limiter: Arc::clone(&coord) as _,
                    worker_registry: Arc::clone(&coord) as _,
                    state_store,
                    inspector: Some(Arc::clone(&coord) as _),
                    k8s_handle: None,
                    pg_pool: Some(pool),
                    meta_revisions: Some(Arc::new(PgMetaRevisionStore((*coord).clone()))),
                })
            }
            CoordMode::K8s => {
                let k = &cfg.coordination.k8s;
                let client = dse_coord_k8s::try_default_kube_client()
                    .await
                    .map_err(|e| {
                        Error::Backend(format!("failed to initialize Kubernetes client: {e}"))
                    })?;
                let k8s_cfg = K8sCoordConfig {
                    pod_id: cfg.worker_id.clone(),
                    bind_addr: k.rpc_bind.clone(),
                    advertise_addr: k.rpc_advertise_addr.clone(),
                    rpc_secret_ref: k.rpc_secret_ref.clone(),
                    lease: K8sLeaseConfig {
                        namespace: k.namespace.clone(),
                        lease_name: k.lease_name.clone(),
                        leader_addr: k.rpc_advertise_addr.clone(),
                        lease_duration: Duration::from_secs(k.lease_duration_secs),
                        renew_deadline: Duration::from_secs(k.renew_deadline_secs),
                        retry_period: Duration::from_secs(k.retry_period_secs),
                    },
                };
                let tracked = Arc::new(TrackedTables::new(cfg.tables.iter().cloned()));
                let (node, mut handle) = K8sCoordNode::start(
                    k8s_cfg,
                    client,
                    Arc::clone(&state_store),
                    tracked,
                    Arc::clone(&secrets),
                )
                .await?;
                handle.start_election_loop();

                let config_store: Arc<dyn ConfigStore> = if let Some(pool) = doris_pool {
                    let d = &cfg.state_store.doris;
                    let meta_opts = DorisMetaOptions::default()
                        .with_database(&d.database)
                        .with_replication_num(d.replication_num);
                    // DorisConfigStore's CAS is only safe inside one process, so every
                    // pod's writes go through the leader (reads stay local).
                    let backend = Arc::new(DorisConfigStore::new(pool, meta_opts).await?);
                    Arc::new(node.leader_routed_config_store(backend).await)
                } else if need_state_pg {
                    let url = secrets.resolve(&cfg.state_store.pg_url_secret_ref).await?;
                    let pool = PgPoolOptions::new()
                        .max_connections(4)
                        .connect(&url)
                        .await
                        .map_err(|e| {
                            Error::Backend(format!("failed to connect PG config pool: {e}"))
                        })?;
                    Arc::new(PgCoord::new(pool).await?)
                } else {
                    Arc::new(Local::default())
                };

                let node = Arc::new(node);
                Ok(Self {
                    config_store,
                    lease_store: Arc::clone(&node) as _,
                    leader_election: Arc::clone(&node) as _,
                    work_queue: Arc::clone(&node) as _,
                    trigger_dedup: Arc::clone(&node) as _,
                    concurrency_limiter: Arc::clone(&node) as _,
                    worker_registry: Arc::clone(&node) as _,
                    state_store,
                    inspector: Some(node as _),
                    k8s_handle: Some(handle),
                    pg_pool: shared_pg_pool,
                    meta_revisions: None,
                })
            }
        }
    }

    /// Verify both coordination and state store are reachable (used by `/readyz`).
    pub async fn check_ready(&self) -> Result<()> {
        let _ = self.config_store.config_version().await?;
        let _ = self.state_store.load("__dse_readyz_probe").await?;
        Ok(())
    }
}
