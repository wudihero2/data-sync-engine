//! `dse-worker` binary entrypoint.
//!
//! Loads YAML config + env overrides, builds secrets/coordination/state stores, wires
//! [`PipelineJobExecutor`] + [`DynamicDqExecutor`] + [`PurgeJobExecutor`] when Doris is
//! configured (falling back to [`StubJobExecutor`] otherwise), starts [`RunningWorker`], waits
//! for `SIGTERM` or `SIGINT`, and performs bounded-deadline graceful shutdown.

use clap::Parser;
use dse_core::traits::SecretProvider;
use dse_dq::{ConfigStoreDqResultSink, DqResultSink, PgDqResultSink, TeeDqResultSink};
use dse_ops::ChainSecretProvider;
use dse_pipeline::{PipelineSettings, Sinks, SourceGroupSettings, SwitchSettings};
use dse_purge_doris::DorisPurgeClient;
use dse_server::ConfigRepo;
use dse_sink_doris::Doris;
use dse_worker::{
    DynamicDqExecutor, DynamicPipelineLoader, DynamicReconcileSides, JobExecutor,
    LoaderConfigWatch, PipelineJobExecutor, PurgeJobExecutor, RunningWorker, StubJobExecutor,
    WorkerAlertRouter, WorkerConfig, WorkerStores, build_pipeline_context,
};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;
use tracing::{error, info};

#[derive(Debug, Parser)]
#[command(name = "dse-worker", version, about = "Data Sync Engine worker pod")]
struct Args {
    /// Path to optional YAML configuration file (env overrides apply on top).
    #[arg(long, env = "DSE_WORKER_CONFIG")]
    config: Option<PathBuf>,
}

async fn wait_for_shutdown_signal() {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{SignalKind, signal};
        let mut sigterm =
            signal(SignalKind::terminate()).expect("failed to install SIGTERM handler");
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {
                info!("received SIGINT");
            }
            _ = sigterm.recv() => {
                info!("received SIGTERM");
            }
        }
    }
    #[cfg(not(unix))]
    {
        let _ = tokio::signal::ctrl_c().await;
        info!("received Ctrl-C");
    }
}

/// How often a worker checks its sources' health (memory reads); writes are rate-bounded by
/// [`dse_worker::source_health::SourceHealthPublisher`].
const SOURCE_HEALTH_INTERVAL: Duration = Duration::from_secs(60);

fn spawn_source_health_publisher(
    loader: DynamicPipelineLoader,
    store: Arc<dyn dse_core::traits::ConfigStore>,
    leases: Arc<dyn dse_core::traits::LeaseStore>,
    worker_id: String,
) {
    let publisher = dse_worker::source_health::SourceHealthPublisher::new(worker_id.clone());
    tokio::spawn(async move {
        loop {
            tokio::time::sleep(SOURCE_HEALTH_INTERVAL).await;
            let snaps = loader.source_health_snapshots(&worker_id).await;
            if let Err(e) = publisher
                .tick(snaps, &*store, &*leases, chrono::Utc::now())
                .await
            {
                tracing::warn!(error = %e, "publishing source health failed");
            }
        }
    });
}

async fn build_executor(
    cfg: &WorkerConfig,
    stores: &WorkerStores,
    secrets: Arc<dyn SecretProvider>,
    alerts: WorkerAlertRouter,
) -> Result<Arc<dyn JobExecutor>, String> {
    let Some(ref d) = cfg.doris_pipeline else {
        info!("doris_pipeline not configured; starting worker with StubJobExecutor");
        return Ok(Arc::new(StubJobExecutor));
    };

    // Snowflake worker number: leased, so no two live pods share one (ids stay unique).
    let id_ttl = cfg.lease_ttl();
    let id_lease =
        dse_core::snowflake::acquire_worker_no(stores.lease_store.as_ref(), &cfg.worker_id, id_ttl)
            .await
            .map_err(|e| format!("failed to lease a snowflake worker number: {e}"))?;
    dse_core::snowflake::install_worker_no(&id_lease, id_ttl)
        .map_err(|e| format!("failed to install snowflake worker number: {e}"))?;
    info!(worker_no = id_lease.no, "leased snowflake worker number");
    let id_leases = Arc::clone(&stores.lease_store);
    tokio::spawn(async move {
        let mut tick = tokio::time::interval((id_ttl / 3).max(Duration::from_secs(1)));
        loop {
            tick.tick().await;
            match dse_core::snowflake::renew_worker_no(id_leases.as_ref(), &id_lease, id_ttl).await
            {
                Ok(()) => {}
                Err(dse_core::Error::StaleToken) => {
                    error!(
                        worker_no = id_lease.no,
                        "snowflake worker number lease lost; exiting"
                    );
                    std::process::exit(1);
                }
                // Transient: ids stop at the deadline if renewals keep failing.
                Err(e) => error!(error = %e, "snowflake worker number renew failed"),
            }
        }
    });

    let doris_password = match d.password_secret_ref.as_deref().map(str::trim) {
        Some(sref) if !sref.is_empty() => secrets
            .resolve(sref)
            .await
            .map_err(|e| format!("failed to resolve Doris password secret: {e}"))?,
        _ => std::env::var("DSE_DORIS_PASSWORD").unwrap_or_default(),
    };

    let doris = Doris::with_connection_limit(
        &d.mysql_host,
        d.mysql_port,
        &d.user,
        &doris_password,
        Duration::from_secs(5),
        Duration::from_secs(120),
        cfg.doris_concurrency_limit,
    )
    .map_err(|e| format!("failed to create Doris client: {e}"))?
    .with_adaptive_flush(d.adaptive_flush);

    let be_host = d.be_host.clone();
    doris
        .discover(move |h, p| format!("http://{}:{p}", be_host.as_deref().unwrap_or(h)))
        .await
        .map_err(|e| format!("failed to discover Doris BE: {e}"))?;

    let (sinks, _bindings) = Sinks::doris(
        doris.clone(),
        &cfg.worker_id,
        Duration::from_secs(72 * 3600),
        None,
    )
    .map_err(|e| format!("failed to initialize Doris sinks: {e}"))?;
    // GA-L7: every log load, apply and raw load holds a cluster-wide `doris:write` slot.
    let write_slots = dse_worker::doris_write_cap::DorisWriteSlots::new(
        dse_worker::pipeline_executor::ClusterSlotConfig {
            limiter: Arc::clone(&stores.concurrency_limiter),
            owner: cfg.worker_id.clone(),
            ttl: cfg.lease_ttl(),
        },
        cfg.doris_write_concurrency_limit,
    );
    let sinks = dse_worker::doris_write_cap::cap_doris_writes(sinks, &write_slots);

    let mut switch = SwitchSettings::default();
    if d.switch_rewind_secs.is_some() || d.switch_max_txn_secs.is_some() {
        let mut group = SourceGroupSettings::default();
        if let Some(secs) = d.switch_max_txn_secs {
            group.max_transaction_duration = Duration::from_secs(secs);
        }
        if let Some(secs) = d.switch_rewind_secs {
            group.rewind = Duration::from_secs(secs);
        }
        group
            .validate()
            .map_err(|e| format!("invalid pipeline switch rewind config: {e}"))?;
        switch.default = group;
    }

    let mut settings = PipelineSettings {
        lease_ttl: cfg.lease_ttl(),
        poll_interval: d
            .poll_interval_ms
            .map(|ms| Duration::from_millis(ms.max(1)))
            .unwrap_or_else(|| cfg.poll_interval()),
        checkpoint_interval: d
            .checkpoint_interval_secs
            .map(|s| Duration::from_secs(s.max(1)))
            .unwrap_or_else(|| Duration::from_secs(1).min(cfg.lease_ttl() / 2)),
        max_wait: dse_core::batching::resolve_max_wait(None, d.max_wait_ms),
        drain_timeout: cfg.shutdown_deadline(),
        oracle_readers: cfg.oracle_concurrency_limit.max(1),
        doris_writers: cfg.doris_concurrency_limit.max(1),
        switch,
        snapshot_gss: d.snapshot_gss,
        ..Default::default()
    };
    if let Some(ms) = d.control_poll_ms {
        settings.control_poll = Duration::from_millis(ms.max(1));
    }
    if let Some(retries) = d.aimd_floor_retries {
        settings.aimd_floor_retries = retries;
    }
    if let Some(secs) = d.aimd_floor_backoff_secs {
        settings.aimd_floor_backoff = Duration::from_secs(secs);
    }
    if let Some(secs) = d.oom_cooldown_secs {
        settings.oom_recovery.cooldown = Duration::from_secs(secs);
    }
    if let Some(cap) = d.oom_max_pauses {
        settings.oom_recovery.max_pauses = cap;
    }
    if let Some(cap) = d.max_poll_serials {
        settings.max_poll_serials = Some(cap.max(1));
    }
    if let Some(bucket) = d.reconcile_bucket_size {
        settings.reconcile_bucket_size = bucket.max(1);
    }

    let config_repo = ConfigRepo::new(Arc::clone(&stores.config_store));
    let bucket_policy = d
        .bucket_policy()
        .map_err(|e| format!("invalid Doris buckets config: {e}"))?;
    let replication_num = Some(d.replication_num.min(u32::from(u16::MAX)) as u16);
    let loader = DynamicPipelineLoader::new(
        config_repo.clone(),
        doris.clone(),
        Arc::clone(&secrets),
        &d.log_db,
        &d.raw_db,
        &d.raw_v_db,
        bucket_policy,
        replication_num,
    )
    .with_oracle_concurrency(cfg.oracle_concurrency_limit.max(1))
    .with_datainit_concurrency(cfg.datainit_concurrency_limit)
    .with_concurrency_limiter(
        Arc::clone(&stores.concurrency_limiter),
        cfg.worker_id.clone(),
        cfg.lease_ttl(),
    );

    spawn_source_health_publisher(
        loader.clone(),
        Arc::clone(&stores.config_store),
        Arc::clone(&stores.lease_store),
        cfg.worker_id.clone(),
    );

    let config_watch_interval = settings.config_watch_interval;
    let ctx = build_pipeline_context(
        &cfg.worker_id,
        stores,
        Arc::clone(&secrets),
        alerts.clone(),
        sinks,
        settings,
        stores.meta_revisions.clone(),
    )
    .with_reconcile(Arc::new(DynamicReconcileSides::new(
        loader.clone(),
        doris.clone(),
    )))
    .with_config_watch(Arc::new(LoaderConfigWatch::new(
        loader.clone(),
        config_watch_interval,
    )));

    // DQ, purge, apply and visibility reads share the sink SQL budget.
    let doris_pool = doris.sql.clone();

    // Results live in the meta config store (every backend, restart-safe, bounded per table);
    // with PG the legacy `dq_result` table is also written.
    let config_sink: Arc<dyn DqResultSink> = Arc::new(ConfigStoreDqResultSink::new(Arc::clone(
        &stores.config_store,
    )));
    let dq_sink: Arc<dyn DqResultSink> = match &stores.pg_pool {
        Some(pool) => Arc::new(TeeDqResultSink {
            primary: config_sink,
            secondary: Arc::new(
                PgDqResultSink::new(pool.clone())
                    .await
                    .map_err(|e| format!("failed to initialize PgDqResultSink: {e}"))?,
            ),
        }),
        None => config_sink,
    };

    let dq_executor = Arc::new(
        DynamicDqExecutor::new(
            config_repo.clone(),
            Arc::clone(&stores.state_store),
            doris_pool.clone(),
            Arc::clone(&secrets),
            dq_sink,
            alerts.clone(),
            &d.log_db,
            &d.raw_db,
        )
        .with_pipeline_loader(loader.clone())
        .with_write_gate(ctx.write_gate.clone(), cfg.worker_id.clone())
        .with_concurrency_limiter(
            Arc::clone(&stores.concurrency_limiter),
            cfg.worker_id.clone(),
            cfg.lease_ttl(),
        ),
    );

    let purge_client = DorisPurgeClient::new(doris_pool).with_pool_sets_utc(true);
    let purge_executor = Arc::new(
        PurgeJobExecutor::new(Some(purge_client), Arc::clone(&stores.config_store), alerts)
            .with_default_dbs(&d.log_db, &d.raw_db)
            .with_config_repo(config_repo)
            .with_state_store(Arc::clone(&stores.state_store))
            .with_pipeline_loader(loader.clone())
            .with_concurrency_limiter(
                Arc::clone(&stores.concurrency_limiter),
                cfg.worker_id.clone(),
                cfg.lease_ttl(),
            )
            .with_maintenance_leases(
                Arc::clone(&stores.lease_store),
                cfg.worker_id.clone(),
                cfg.lease_ttl(),
            ),
    );

    info!(
        worker_id = %cfg.worker_id,
        doris_host = %d.mysql_host,
        doris_port = d.mysql_port,
        log_db = %d.log_db,
        raw_db = %d.raw_db,
        raw_v_db = %d.raw_v_db,
        "wired real PipelineJobExecutor + DynamicDqExecutor + PurgeJobExecutor"
    );

    Ok(Arc::new(
        PipelineJobExecutor::new(ctx)
            .with_dynamic_loader(loader)
            .with_dq_executor(dq_executor)
            .with_purge(purge_executor),
    ))
}

#[tokio::main]
async fn main() {
    #[allow(deprecated)]
    let _ = rustls::crypto::ring::default_provider().install_default();

    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info")),
        )
        .init();

    let args = Args::parse();
    let cfg = match WorkerConfig::load(args.config.as_deref()) {
        Ok(c) => c,
        Err(e) => {
            error!(error = %e, "failed to load worker configuration");
            std::process::exit(2);
        }
    };

    let secrets: Arc<dyn SecretProvider> = match &cfg.secrets_dir {
        Some(dir) => Arc::new(ChainSecretProvider::with_k8s_secrets_dir(dir)),
        None => Arc::new(ChainSecretProvider::default_standard()),
    };

    let stores = match WorkerStores::build(&cfg, Arc::clone(&secrets)).await {
        Ok(s) => s,
        Err(e) => {
            error!(error = %e, "failed to initialize worker stores");
            std::process::exit(1);
        }
    };

    let config_repo = ConfigRepo::new(Arc::clone(&stores.config_store));
    let alerts =
        WorkerAlertRouter::new(config_repo, cfg.notifications.clone(), Arc::clone(&secrets));
    let executor = match build_executor(&cfg, &stores, secrets, alerts.clone()).await {
        Ok(e) => e,
        Err(e) => {
            error!(error = %e, "failed to initialize worker executor");
            std::process::exit(1);
        }
    };

    let worker = match RunningWorker::start(cfg, stores, executor, alerts).await {
        Ok(w) => w,
        Err(e) => {
            error!(error = %e, "failed to start worker runtime");
            std::process::exit(1);
        }
    };

    wait_for_shutdown_signal().await;

    match worker.shutdown().await {
        Ok(true) => {}
        Ok(false) => {
            error!("worker shutdown deadline exceeded");
            std::process::exit(1);
        }
        Err(e) => {
            error!(error = %e, "worker shutdown failed");
            std::process::exit(1);
        }
    }
}
