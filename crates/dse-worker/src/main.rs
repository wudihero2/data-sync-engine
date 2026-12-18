//! `dse-worker` binary entrypoint.
//!
//! Loads YAML config + env overrides, builds secrets/coordination/state stores, starts
//! [`RunningWorker`] with [`StubJobExecutor`], waits for `SIGTERM` or `SIGINT`, and performs
//! bounded-deadline graceful shutdown.

use clap::Parser;
use dse_core::traits::SecretProvider;
use dse_ops::ChainSecretProvider;
use dse_server::ConfigRepo;
use dse_worker::{RunningWorker, StubJobExecutor, WorkerAlertRouter, WorkerConfig, WorkerStores};
use std::path::PathBuf;
use std::sync::Arc;
use tracing::{error, info};

#[derive(Debug, Parser)]
#[command(name = "dse-worker", version, about = "Doris Sync Engine worker pod")]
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
    let alerts = WorkerAlertRouter::new(config_repo, cfg.notifications.clone(), secrets);
    let executor = Arc::new(StubJobExecutor);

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
