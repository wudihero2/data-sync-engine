//! Binary entrypoint for `dse-server`.
//!
//! Binds `127.0.0.1:8080` by default, builds its stores from config (coordination
//! `--store-mode local|pg|k8s|s3` / `DSE_COORD_MODE` (or `DSE_STORE_MODE`), `--pg-url` /
//! `DSE_PG_URL`, and the independent `DSE_META_STORE_MODE`, `DSE_AUDIT_STORE_MODE` and
//! `DSE_STATE_STORE_MODE`, see `dse_server::store_select`), and supports first-admin bootstrap via CLI flags
//! or environment variables (`--bootstrap-admin` / `DSE_BOOTSTRAP_ADMIN` and
//! `--bootstrap-admin-password` / `DSE_BOOTSTRAP_ADMIN_PASSWORD`). Never uses a default password
//! and never prints secrets or connection URLs.

use dse_core::traits::SecretProvider;
use dse_ops::ChainSecretProvider;
use dse_server::{
    ApiTokenConfig, AppState, DEFAULT_TOKEN_MAX_TTL_DAYS, DEFAULT_TOKEN_TTL_DAYS, LoginRateLimiter,
    PipelineTableBootstrapper, SessionPruneConfig, StateStoreConfig, StoreBundle, StoreConfig,
    StoreMode, build_router, generate_signing_key,
};
use dse_sink_doris::Doris;
use std::env;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

struct DorisCliConfig {
    mysql_host: String,
    mysql_port: u16,
    be_host: Option<String>,
    user: String,
    password: String,
    log_db: String,
    raw_db: String,
    raw_v_db: String,
    replication_num: u16,
    bucket_policy: dse_sink_doris::ddl::BucketPolicy,
}

struct CliArgs {
    bind: SocketAddr,
    store: StoreConfig,
    session_prune: SessionPruneConfig,
    token_cfg: ApiTokenConfig,
    bootstrap_admin: Option<String>,
    bootstrap_admin_password: Option<String>,
    session_secret: Option<String>,
    doris: Option<DorisCliConfig>,
    approval_ttl_days: i64,
    cookie_secure: bool,
    oidc: Option<dse_server::OidcConfig>,
}

/// Secrets passed as flags are visible to other local users (`ps`, `/proc/<pid>/cmdline`) and
/// often end up in shell history; the flags keep working but warn.
fn warn_secret_flag(flag: &str, env_name: &str) {
    eprintln!(
        "warning: {flag} puts a secret on the command line, where other local users can read it \
         (ps, /proc) and shell history may keep it; set {env_name} instead"
    );
}

fn parse_args() -> Result<CliArgs, String> {
    let mut bind_str = env::var("DSE_BIND").unwrap_or_else(|_| "127.0.0.1:8080".to_string());
    let mut pg_url = env::var("DSE_PG_URL").ok().filter(|s| !s.trim().is_empty());
    let mut pg_schema = env::var("DSE_PG_SCHEMA")
        .ok()
        .filter(|s| !s.trim().is_empty());
    // DSE_COORD_MODE matches the worker's name; DSE_STORE_MODE is the older one.
    let mut store_mode_str = env::var("DSE_COORD_MODE")
        .ok()
        .filter(|s| !s.trim().is_empty())
        .or_else(|| env::var("DSE_STORE_MODE").ok());
    let mut bootstrap_admin = env::var("DSE_BOOTSTRAP_ADMIN").ok();
    let mut bootstrap_admin_password = env::var("DSE_BOOTSTRAP_ADMIN_PASSWORD").ok();
    let mut session_secret = env::var("DSE_SESSION_SECRET").ok();
    let mut prune_interval_secs: u64 = env::var("DSE_SESSION_PRUNE_INTERVAL_SECS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(600);
    let mut prune_batch_limit: usize = env::var("DSE_SESSION_PRUNE_BATCH_LIMIT")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(1000);
    let mut token_max_ttl_days: u64 = env::var("DSE_TOKEN_MAX_TTL_DAYS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(DEFAULT_TOKEN_MAX_TTL_DAYS);

    let mut approval_ttl_days: i64 = env::var("DSE_APPROVAL_TTL_DAYS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(dse_server::approval::DEFAULT_APPROVAL_TTL_DAYS);

    let mut args = env::args().skip(1);
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--bind" => {
                bind_str = args
                    .next()
                    .ok_or_else(|| "--bind requires an address value".to_string())?;
            }
            "--store-mode" => {
                store_mode_str = Some(
                    args.next()
                        .ok_or_else(|| "--store-mode requires local, pg, k8s or s3".to_string())?,
                );
            }
            "--pg-url" => {
                pg_url = Some(
                    args.next()
                        .ok_or_else(|| "--pg-url requires a PostgreSQL URL".to_string())?,
                );
            }
            "--pg-schema" => {
                pg_schema = Some(
                    args.next()
                        .ok_or_else(|| "--pg-schema requires a schema name".to_string())?,
                );
            }
            "--bootstrap-admin" => {
                bootstrap_admin = Some(
                    args.next()
                        .ok_or_else(|| "--bootstrap-admin requires a username".to_string())?,
                );
            }
            "--bootstrap-admin-password" => {
                warn_secret_flag("--bootstrap-admin-password", "DSE_BOOTSTRAP_ADMIN_PASSWORD");
                bootstrap_admin_password =
                    Some(args.next().ok_or_else(|| {
                        "--bootstrap-admin-password requires a password".to_string()
                    })?);
            }
            "--session-secret" => {
                warn_secret_flag("--session-secret", "DSE_SESSION_SECRET");
                session_secret =
                    Some(args.next().ok_or_else(|| {
                        "--session-secret requires a hex/string secret".to_string()
                    })?);
            }
            "--session-prune-interval-secs" => {
                let raw = args.next().ok_or_else(|| {
                    "--session-prune-interval-secs requires a positive integer".to_string()
                })?;
                prune_interval_secs = raw
                    .parse()
                    .map_err(|_| format!("invalid --session-prune-interval-secs '{raw}'"))?;
            }
            "--session-prune-batch-limit" => {
                let raw = args.next().ok_or_else(|| {
                    "--session-prune-batch-limit requires a positive integer".to_string()
                })?;
                prune_batch_limit = raw
                    .parse()
                    .map_err(|_| format!("invalid --session-prune-batch-limit '{raw}'"))?;
            }
            "--token-max-ttl-days" => {
                let raw = args.next().ok_or_else(|| {
                    "--token-max-ttl-days requires a positive integer".to_string()
                })?;
                token_max_ttl_days = raw
                    .parse()
                    .map_err(|_| format!("invalid --token-max-ttl-days '{raw}'"))?;
            }
            "--approval-ttl-days" => {
                let raw = args
                    .next()
                    .ok_or_else(|| "--approval-ttl-days requires a positive integer".to_string())?;
                approval_ttl_days = raw
                    .parse()
                    .map_err(|_| format!("invalid --approval-ttl-days '{raw}'"))?;
            }
            "--help" | "-h" => {
                eprintln!(
                    "Usage: dse-server [--bind 127.0.0.1:8080] [--store-mode local|pg|k8s|s3] \
                     [--pg-url URL] [--bootstrap-admin USER --bootstrap-admin-password PASS] \
                     [--session-secret SECRET] [--session-prune-interval-secs 600] \
                     [--session-prune-batch-limit 1000] [--approval-ttl-days 7]"
                );
                std::process::exit(0);
            }
            other => return Err(format!("unknown argument '{other}'")),
        }
    }

    let bind: SocketAddr = bind_str
        .parse()
        .map_err(|e| format!("invalid --bind address '{bind_str}': {e}"))?;

    let mode = match store_mode_str {
        Some(raw) => StoreMode::parse(&raw).map_err(|e| e.to_string())?,
        None if pg_url.is_some() => StoreMode::Pg,
        None => StoreMode::Local,
    };

    if prune_interval_secs == 0 {
        return Err("--session-prune-interval-secs must be > 0".to_string());
    }
    if prune_batch_limit == 0 {
        return Err("--session-prune-batch-limit must be > 0".to_string());
    }

    let oidc = dse_server::OidcConfig::from_env_vars(
        |k| env::var(k).ok(),
        env::var("DSE_PUBLIC_URL").ok().as_deref(),
    )?;

    let cookie_secure = dse_server::resolve_cookie_secure(
        env::var("DSE_COOKIE_SECURE").ok().as_deref(),
        env::var("DSE_PUBLIC_URL").ok().as_deref(),
    )?;

    if approval_ttl_days <= 0 {
        return Err("--approval-ttl-days must be > 0".to_string());
    }

    if token_max_ttl_days == 0 {
        return Err("--token-max-ttl-days must be > 0".to_string());
    }

    let bucket_policy = dse_sink_doris::ddl::BucketPolicy::parse(
        env::var("DSE_DORIS_BUCKETS").ok().as_deref(),
        env::var("DSE_DORIS_TABLE_BUCKETS").ok().as_deref(),
    )
    .map_err(|e| format!("DSE_DORIS_BUCKETS / DSE_DORIS_TABLE_BUCKETS: {e}"))?;

    let doris = env::var("DSE_DORIS_MYSQL_HOST")
        .ok()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .map(|mysql_host| {
            let mysql_port = env::var("DSE_DORIS_MYSQL_PORT")
                .ok()
                .and_then(|v| v.parse::<u16>().ok())
                .unwrap_or(9030);
            let be_host = env::var("DSE_DORIS_BE_HOST")
                .ok()
                .map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty());
            let user = env::var("DSE_DORIS_USER")
                .ok()
                .filter(|s| !s.trim().is_empty())
                .unwrap_or_else(|| "root".to_string());
            let password = env::var("DSE_DORIS_PASSWORD").unwrap_or_default();
            let log_db = env::var("DSE_DORIS_LOG_DB")
                .ok()
                .filter(|s| !s.trim().is_empty())
                .unwrap_or_else(|| "log".to_string());
            let raw_db = env::var("DSE_DORIS_RAW_DB")
                .ok()
                .filter(|s| !s.trim().is_empty())
                .unwrap_or_else(|| "raw".to_string());
            let raw_v_db = env::var("DSE_DORIS_RAW_V_DB")
                .ok()
                .filter(|s| !s.trim().is_empty())
                .unwrap_or_else(|| "raw_v".to_string());
            let replication_num = env::var("DSE_DORIS_REPLICATION_NUM")
                .ok()
                .and_then(|v| v.parse::<u16>().ok())
                .unwrap_or(1);
            DorisCliConfig {
                mysql_host,
                mysql_port,
                be_host,
                user,
                password,
                log_db,
                raw_db,
                raw_v_db,
                replication_num,
                bucket_policy,
            }
        });

    Ok(CliArgs {
        bind,
        store: StoreConfig {
            mode,
            pg_url,
            pg_schema,
            pg_max_connections: 10,
            state: StateStoreConfig::from_env_with(|k| env::var(k).ok())
                .map_err(|e| e.to_string())?,
            meta: dse_server::store_select::MetaSelection::from_env_with(|k| env::var(k).ok())
                .map_err(|e| e.to_string())?,
            k8s: dse_server::store_select::K8sClientConfig::from_env_with(|k| env::var(k).ok()),
        },
        session_prune: SessionPruneConfig {
            interval: Duration::from_secs(prune_interval_secs),
            batch_limit: prune_batch_limit,
        },
        token_cfg: ApiTokenConfig {
            default_ttl_days: DEFAULT_TOKEN_TTL_DAYS.min(token_max_ttl_days),
            max_ttl_days: token_max_ttl_days,
        },
        bootstrap_admin,
        bootstrap_admin_password,
        session_secret,
        doris,
        approval_ttl_days,
        cookie_secure,
        oidc,
    })
}

#[tokio::main]
async fn main() {
    #[allow(deprecated)]
    let _ = rustls::crypto::ring::default_provider().install_default();

    let cli = match parse_args() {
        Ok(c) => c,
        Err(e) => {
            eprintln!("error: {e}");
            std::process::exit(2);
        }
    };

    let signing_key = match cli.session_secret {
        Some(s) if s.len() >= 16 => s.into_bytes(),
        Some(_) => {
            eprintln!("error: session secret must be at least 16 bytes");
            std::process::exit(2);
        }
        None => generate_signing_key(),
    };

    let bundle = match StoreBundle::from_config(&cli.store).await {
        Ok(b) => b,
        Err(e) => {
            eprintln!(
                "error: failed to initialize the stores (coordination '{}'): {e}",
                cli.store.mode.as_str()
            );
            std::process::exit(1);
        }
    };

    let mut state = AppState::from_bundle_full(
        bundle,
        signing_key,
        Duration::from_secs(8 * 3600),
        LoginRateLimiter::new(
            5,
            Duration::from_secs(15 * 60),
            Duration::from_secs(15 * 60),
        ),
        cli.token_cfg,
    );
    state.approvals = state
        .approvals
        .clone()
        .with_approval_ttl(chrono::Duration::days(cli.approval_ttl_days));
    state = state.with_cookie_secure(cli.cookie_secure);
    if let Some(cfg) = cli.oidc {
        let local = if cfg.disable_local_login {
            "disabled"
        } else {
            "enabled"
        };
        eprintln!(
            "OIDC sign-on: issuer {} client {} (local password sign-in {local})",
            cfg.issuer, cfg.client_id
        );
        match dse_server::OidcClient::new(cfg) {
            Ok(client) => state = state.with_oidc(client),
            Err(e) => {
                eprintln!("error: OIDC configuration: {e}");
                std::process::exit(2);
            }
        }
    }
    if !cli.cookie_secure && !cli.bind.ip().is_loopback() {
        eprintln!(
            "warning: console cookies are sent without the Secure attribute; set DSE_PUBLIC_URL \
             to the https:// address users open (or DSE_COOKIE_SECURE=true) when serving over TLS"
        );
    }

    if let Some(d) = cli.doris {
        let doris = match Doris::new(
            &d.mysql_host,
            d.mysql_port,
            &d.user,
            &d.password,
            Duration::from_secs(5),
            Duration::from_secs(120),
        ) {
            Ok(client) => client,
            Err(e) => {
                eprintln!("error: failed to build Doris client for table bootstrapper: {e}");
                std::process::exit(1);
            }
        };
        let be_host = d.be_host.clone();
        if let Err(e) = doris
            .discover(move |h, p| format!("http://{}:{p}", be_host.as_deref().unwrap_or(h)))
            .await
        {
            eprintln!("error: failed to discover Doris BE for table bootstrapper: {e}");
            std::process::exit(1);
        }
        let secrets: Arc<dyn SecretProvider> = Arc::new(ChainSecretProvider::default_standard());
        // Purge approvals show (and re-check at approval) what the purge would drop, computed
        // with the same dse-purge-doris code the worker runs.
        let purge_client =
            dse_purge_doris::DorisPurgeClient::from_opts(dse_purge_doris::doris_pool_opts(
                d.mysql_host.clone(),
                d.mysql_port,
                d.user.clone(),
                Some(d.password.clone()),
            ));
        state = state.with_purge_previewer(
            Arc::new(dse_server::DorisPreviewer::new(purge_client)),
            d.log_db.clone(),
            d.raw_db.clone(),
        );
        // Replay previews: bounded log counts on a small separate pool.
        let estimate_pool = mysql_async::Pool::new(dse_purge_doris::doris_pool_opts(
            d.mysql_host.clone(),
            d.mysql_port,
            d.user.clone(),
            Some(d.password.clone()),
        ));
        state = state.with_replay_estimator(
            Arc::new(dse_server::replay_estimate::DorisReplayEstimator::new(
                estimate_pool,
            )),
            d.log_db.clone(),
        );
        let bootstrapper = PipelineTableBootstrapper::new(doris, secrets)
            .with_databases(d.log_db, d.raw_db, d.raw_v_db)
            .with_bucket_policy(d.bucket_policy, Some(d.replication_num));
        state = state.with_bootstrapper(Arc::new(bootstrapper));
    }

    match (cli.bootstrap_admin, cli.bootstrap_admin_password) {
        (Some(user), Some(pass)) => {
            if let Err(e) = state.users.bootstrap_admin(&user, &pass).await {
                eprintln!("error: bootstrap admin failed: {e}");
                std::process::exit(1);
            }
        }
        (Some(_), None) | (None, Some(_)) => {
            eprintln!(
                "error: both --bootstrap-admin (or DSE_BOOTSTRAP_ADMIN) and \
                 --bootstrap-admin-password (or DSE_BOOTSTRAP_ADMIN_PASSWORD) must be set together; \
                 default passwords are never allowed"
            );
            std::process::exit(2);
        }
        (None, None) => {}
    }

    let pruner = state.sessions.spawn_maintenance(
        cli.session_prune,
        Some((
            state.config_repo.raw_store_arc(),
            std::sync::Arc::clone(&state.work_queue),
        )),
    );
    let app = build_router(state);
    let listener = match tokio::net::TcpListener::bind(cli.bind).await {
        Ok(l) => l,
        Err(e) => {
            pruner.shutdown().await;
            eprintln!("error: failed to bind {}: {e}", cli.bind);
            std::process::exit(1);
        }
    };
    let actual_addr = listener.local_addr().unwrap_or(cli.bind);
    eprintln!(
        "dse-server listening on http://{} (store={})",
        actual_addr,
        cli.store.mode.as_str()
    );
    // Connect info gives handlers the peer address (login lockout is keyed by user and IP).
    let service = app.into_make_service_with_connect_info::<SocketAddr>();
    if let Err(e) = axum::serve(listener, service).await {
        pruner.shutdown().await;
        eprintln!("server error: {e}");
        std::process::exit(1);
    }
    pruner.shutdown().await;
}
