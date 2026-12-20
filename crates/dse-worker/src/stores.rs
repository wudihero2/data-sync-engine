//! Construction of coordination (`local`, `pg`, `k8s`) and state (`local`, `pg`, `doris`, `s3`, `sqlite`)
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
use dse_state_doris::{DorisMetaOptions, DorisStateStore, doris_pool_opts};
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

/// The `dse-server` store selection for this worker's metaStore settings, so worker and
/// server open the same meta backends from the same variables.
async fn meta_store_config(
    cfg: &WorkerConfig,
    coord: dse_server::StoreMode,
    secrets: &dyn SecretProvider,
) -> Result<dse_server::StoreConfig> {
    use dse_server::store_select::MetaStoreMode;
    let m = &cfg.meta_store;
    let mut sc = dse_server::StoreConfig {
        mode: coord,
        ..dse_server::StoreConfig::default()
    };
    sc.meta.meta = m.mode.as_deref().map(MetaStoreMode::parse).transpose()?;
    sc.meta.audit = m
        .audit_mode
        .as_deref()
        .map(MetaStoreMode::parse)
        .transpose()?;
    sc.meta.sqlite_path = m.sqlite_path.clone();
    if let Some(c) = m.s3_conditional_writes {
        sc.meta.s3_conditional_writes = c;
    }
    if let Some(p) = &m.s3_prefix {
        let p = p.trim().trim_start_matches('/');
        sc.meta.s3_prefix = if p.ends_with('/') {
            p.to_string()
        } else {
            format!("{p}/")
        };
    }
    let meta = sc.meta.effective_mode(coord);
    let audit = sc.meta.audit.unwrap_or(meta);
    if meta == MetaStoreMode::Pg || audit == MetaStoreMode::Pg {
        sc.pg_url = Some(secrets.resolve(&cfg.coordination.pg_url_secret_ref).await?);
        sc.pg_schema = cfg.coordination.pg_schema.clone();
    }
    let d = &cfg.state_store.doris;
    sc.state.doris = dse_server::DorisStateSettings {
        host: d.host.clone(),
        port: d.port,
        user: d.user.clone(),
        password_secret_ref: d.password_secret_ref.clone(),
        database: d.database.clone(),
        replication_num: d.replication_num,
    };
    let s3 = &cfg.state_store.s3;
    sc.state.s3 = dse_server::S3StateSettings {
        endpoint: s3.endpoint.clone(),
        bucket: s3.bucket.clone(),
        region: s3.region.clone(),
        path_style: s3.path_style,
        access_key_secret_ref: s3.access_key_secret_ref.clone(),
        secret_key_secret_ref: s3.secret_key_secret_ref.clone(),
    };
    Ok(sc)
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

        let sqlite = match (&cfg.coordination.mode, &cfg.meta_store.sqlite_path) {
            (CoordMode::Local, Some(path)) => Some(dse_store_sqlite::SqliteDb::open(path).await?),
            _ => None,
        };

        // 1. Build StateStore
        let state_store: Arc<dyn StateStore> = match cfg.state_store.mode {
            StateStoreMode::Local | StateStoreMode::Sqlite => match &sqlite {
                Some(db) => Arc::new(db.state_store()),
                None => Arc::clone(local_shared.as_ref().unwrap()) as _,
            },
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
                let mut stores = Self::from_local(local_shared.unwrap());
                stores.state_store = state_store;
                stores.pg_pool = shared_pg_pool;
                if let Some(db) = sqlite {
                    let coord = Arc::new(db.coord());
                    stores.lease_store = coord.clone();
                    stores.leader_election = coord.clone();
                    stores.work_queue = coord.clone();
                    stores.trigger_dedup = coord.clone();
                    stores.concurrency_limiter = coord.clone();
                    stores.worker_registry = coord.clone();
                    stores.inspector = Some(coord);
                } else if cfg.meta_store.mode.is_none() && cfg.meta_store.audit_mode.is_none() {
                    return Ok(stores);
                }
                let sc =
                    meta_store_config(cfg, dse_server::StoreMode::Local, secrets.as_ref()).await?;
                let lock = dse_core::meta_lock::MetaWriteLock::new(
                    stores.concurrency_limiter.clone(),
                    &dse_server::store_select::meta_lock_owner(&cfg.worker_id),
                );
                let meta = dse_server::store_select::open_meta_stores(&sc, secrets)
                    .await?
                    .serialize_single_writer(&lock);
                stores.config_store = meta.config;
                stores.meta_revisions = Some(meta.revisions.unwrap_or_else(|| {
                    Arc::new(dse_server::ConfigMetaRevisionStore(
                        stores.config_store.clone(),
                    ))
                }));
                Ok(stores)
            }
            CoordMode::Pg => {
                let (_, pool) = pg_pool.expect("pg_pool initialized for CoordMode::Pg");
                let coord = Arc::new(PgCoord::new(pool.clone()).await?);
                // A metaStore other than pg keeps config there; PG then only coordinates.
                let (config_store, meta_revisions): (
                    Arc<dyn ConfigStore>,
                    Arc<dyn MetaRevisionStore>,
                ) = match cfg
                    .meta_store
                    .mode
                    .as_deref()
                    .map(dse_server::store_select::MetaStoreMode::parse)
                    .transpose()?
                {
                    None | Some(dse_server::store_select::MetaStoreMode::Pg) => (
                        Arc::clone(&coord) as _,
                        Arc::new(PgMetaRevisionStore((*coord).clone())),
                    ),
                    Some(_) => {
                        let sc =
                            meta_store_config(cfg, dse_server::StoreMode::Pg, secrets.as_ref())
                                .await?;
                        // No leader in pg coordination: PG serializes the writes of a
                        // single-writer metaStore (Doris, S3 without conditional writes).
                        let lock = dse_core::meta_lock::MetaWriteLock::new(
                            Arc::clone(&coord) as _,
                            &dse_server::store_select::meta_lock_owner(&cfg.worker_id),
                        );
                        let meta =
                            dse_server::store_select::open_meta_stores(&sc, Arc::clone(&secrets))
                                .await?
                                .serialize_single_writer(&lock);
                        let revs: Arc<dyn MetaRevisionStore> = match meta.revisions {
                            Some(r) => r,
                            None => Arc::new(dse_server::ConfigMetaRevisionStore(Arc::clone(
                                &meta.config,
                            ))),
                        };
                        (meta.config, revs)
                    }
                };
                Ok(Self {
                    config_store,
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
                    meta_revisions: Some(meta_revisions),
                })
            }
            CoordMode::K8s | CoordMode::S3 => {
                let k = &cfg.coordination.k8s;
                let s3 = cfg.coordination.mode == CoordMode::S3;
                let mode = if s3 {
                    dse_server::StoreMode::S3
                } else {
                    dse_server::StoreMode::K8s
                };
                let sc = meta_store_config(cfg, mode, secrets.as_ref()).await?;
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
                let (node, mut handle) = if s3 {
                    let op =
                        dse_server::store_select::election_operator(&sc, secrets.as_ref()).await?;
                    K8sCoordNode::start_s3(
                        k8s_cfg,
                        op,
                        state_store.clone(),
                        tracked,
                        secrets.clone(),
                    )
                    .await?
                } else {
                    let client = dse_coord_k8s::try_default_kube_client()
                        .await
                        .map_err(|e| {
                            Error::Backend(format!("failed to initialize Kubernetes client: {e}"))
                        })?;
                    K8sCoordNode::start(
                        k8s_cfg,
                        client,
                        Arc::clone(&state_store),
                        tracked,
                        Arc::clone(&secrets),
                    )
                    .await?
                };

                // The metaStore (default doris) is opened here too: as leader this pod
                // applies every routed config and console write (from other workers and from
                // the server replicas) to it, so there is a single writer.
                let meta =
                    dse_server::store_select::open_meta_stores(&sc, Arc::clone(&secrets)).await?;
                let config_store: Arc<dyn ConfigStore> =
                    Arc::new(node.leader_routed_config_store(meta.config).await);
                let _console = node.leader_routed_console_stores(meta.console).await;
                let meta_revisions: Arc<dyn MetaRevisionStore> = Arc::new(
                    dse_server::ConfigMetaRevisionStore(Arc::clone(&config_store)),
                );
                let snapshots = Arc::new(crate::snapshot::StateSnapshots::new(
                    meta.snapshots.ok_or_else(|| {
                        Error::InvalidInput("missing leader snapshot backend".into())
                    })?,
                    Arc::clone(&state_store),
                    Arc::clone(&config_store),
                ));
                let settings =
                    dse_coord_k8s::TakeoverSettings::for_work_lease_ttl(snapshots, cfg.lease_ttl())
                        .with_snapshot_interval(crate::runtime::k8s_snapshot_interval())
                        .with_reconciler(Arc::new(crate::runtime::CdcTableReconciler::new(
                            dse_server::ConfigRepo::new(Arc::clone(&config_store)),
                        )));
                // Install persistence before the pod can become leader and acknowledge work.
                node.configure_takeover(settings).await;
                handle.start_election_loop();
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
                    meta_revisions: Some(meta_revisions),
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
