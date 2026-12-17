//! Binary entrypoint for `dse-server`.
//!
//! Binds `127.0.0.1:8080` by default, builds its stores from config (`--store-mode local|pg` /
//! `DSE_STORE_MODE`, `--pg-url` / `DSE_PG_URL`), and supports first-admin bootstrap via CLI flags
//! or environment variables (`--bootstrap-admin` / `DSE_BOOTSTRAP_ADMIN` and
//! `--bootstrap-admin-password` / `DSE_BOOTSTRAP_ADMIN_PASSWORD`). Never uses a default password
//! and never prints secrets or connection URLs.

use dse_server::{
    AppState, StoreBundle, StoreConfig, StoreMode, build_router, generate_signing_key,
};
use std::env;
use std::net::SocketAddr;

struct CliArgs {
    bind: SocketAddr,
    store: StoreConfig,
    bootstrap_admin: Option<String>,
    bootstrap_admin_password: Option<String>,
    session_secret: Option<String>,
}

fn parse_args() -> Result<CliArgs, String> {
    let mut bind_str = env::var("DSE_BIND").unwrap_or_else(|_| "127.0.0.1:8080".to_string());
    let mut pg_url = env::var("DSE_PG_URL").ok().filter(|s| !s.trim().is_empty());
    let mut store_mode_str = env::var("DSE_STORE_MODE").ok();
    let mut bootstrap_admin = env::var("DSE_BOOTSTRAP_ADMIN").ok();
    let mut bootstrap_admin_password = env::var("DSE_BOOTSTRAP_ADMIN_PASSWORD").ok();
    let mut session_secret = env::var("DSE_SESSION_SECRET").ok();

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
                        .ok_or_else(|| "--store-mode requires 'local' or 'pg'".to_string())?,
                );
            }
            "--pg-url" => {
                pg_url = Some(
                    args.next()
                        .ok_or_else(|| "--pg-url requires a PostgreSQL URL".to_string())?,
                );
            }
            "--bootstrap-admin" => {
                bootstrap_admin = Some(
                    args.next()
                        .ok_or_else(|| "--bootstrap-admin requires a username".to_string())?,
                );
            }
            "--bootstrap-admin-password" => {
                bootstrap_admin_password =
                    Some(args.next().ok_or_else(|| {
                        "--bootstrap-admin-password requires a password".to_string()
                    })?);
            }
            "--session-secret" => {
                session_secret =
                    Some(args.next().ok_or_else(|| {
                        "--session-secret requires a hex/string secret".to_string()
                    })?);
            }
            "--help" | "-h" => {
                eprintln!(
                    "Usage: dse-server [--bind 127.0.0.1:8080] [--store-mode local|pg] \
                     [--pg-url URL] [--bootstrap-admin USER --bootstrap-admin-password PASS] \
                     [--session-secret SECRET]"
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

    Ok(CliArgs {
        bind,
        store: StoreConfig {
            mode,
            pg_url,
            pg_max_connections: 10,
        },
        bootstrap_admin,
        bootstrap_admin_password,
        session_secret,
    })
}

#[tokio::main]
async fn main() {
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
                "error: failed to initialize {} store: {e}",
                cli.store.mode.as_str()
            );
            std::process::exit(1);
        }
    };

    let state = AppState::from_bundle(bundle, signing_key);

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

    let app = build_router(state);
    let listener = match tokio::net::TcpListener::bind(cli.bind).await {
        Ok(l) => l,
        Err(e) => {
            eprintln!("error: failed to bind {}: {e}", cli.bind);
            std::process::exit(1);
        }
    };
    eprintln!(
        "dse-server listening on http://{} (store={})",
        cli.bind,
        cli.store.mode.as_str()
    );
    if let Err(e) = axum::serve(listener, app).await {
        eprintln!("server error: {e}");
        std::process::exit(1);
    }
}
