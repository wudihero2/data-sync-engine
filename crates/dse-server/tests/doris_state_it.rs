#![cfg(feature = "it")]
//! Live Doris test: with `DSE_STATE_STORE_MODE=doris` the server reads checkpoints from the
//! workers' Doris meta database, and the Replay guard compares a serial start within the epoch
//! found there.
//!
//! Uses a random `dse_it_srv_state_*` database that is always dropped at the end. Honors
//! `DSE_DORIS_MYSQL_HOST` (default `127.0.0.1` when `DSE_IT_REQUIRED=1`), `DSE_DORIS_MYSQL_PORT`
//! (9030), `DSE_DORIS_USER` (root) and `DSE_DORIS_PASSWORD` (empty). Without a host and without
//! `DSE_IT_REQUIRED=1` the test is skipped.

use dse_coord_local::Local;
use dse_core::traits::{Checkpoint, ConfigStore};
use dse_purge_doris::{
    DorisPurgeLayer, LayerPurgeBound, doris_pool_opts, record_purge_bound_in_epoch,
};
use dse_server::approval::InMemoryApprovalStore;
use dse_server::{
    ApprovalService, DangerousAction, DorisStateSettings, InMemoryAuditStore, Metrics, Role,
    StateStoreConfig, StateStoreMode, StoreBundle, StoreConfig, StoreMode,
};
use mysql_async::Pool;
use mysql_async::prelude::Queryable;
use serde_json::json;
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

struct Conn {
    host: String,
    port: u16,
    user: String,
    password: Option<String>,
}

fn conn() -> Option<Conn> {
    let required = std::env::var("DSE_IT_REQUIRED").ok().as_deref() == Some("1");
    let opt = |k: &str| std::env::var(k).ok().filter(|v| !v.is_empty());
    Some(Conn {
        host: opt("DSE_DORIS_MYSQL_HOST").or_else(|| required.then(|| "127.0.0.1".into()))?,
        port: opt("DSE_DORIS_MYSQL_PORT")
            .map(|s| s.parse().expect("valid DSE_DORIS_MYSQL_PORT"))
            .unwrap_or(9030),
        user: opt("DSE_DORIS_USER").unwrap_or_else(|| "root".into()),
        password: opt("DSE_DORIS_PASSWORD"),
    })
}

fn pool(c: &Conn) -> Pool {
    Pool::new(doris_pool_opts(
        c.host.clone(),
        c.port,
        c.user.clone(),
        c.password.clone(),
    ))
}

/// Drops the database on every exit, also when an assertion fails.
struct DropDb {
    opts: mysql_async::OptsBuilder,
    db: String,
}

impl Drop for DropDb {
    fn drop(&mut self) {
        let (opts, db) = (self.opts.clone(), self.db.clone());
        assert!(db.starts_with("dse_it_srv_state_"));
        let _ = std::thread::spawn(move || {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .expect("cleanup runtime");
            rt.block_on(async {
                let pool = Pool::new(opts);
                if let Ok(mut c) = pool.get_conn().await {
                    let r = c
                        .query_drop(format!("DROP DATABASE IF EXISTS `{db}`"))
                        .await;
                    eprintln!("drop Doris database {db}: {r:?}");
                }
                let _ = pool.disconnect().await;
            });
        })
        .join();
    }
}

fn approvals(config: &Arc<Local>, bundle: Option<&StoreBundle>) -> ApprovalService {
    let svc = ApprovalService::new(
        Arc::new(InMemoryApprovalStore::new()),
        Arc::new(InMemoryAuditStore::new()),
        Arc::new(Metrics::new()),
    )
    .with_config_store(Arc::clone(config) as Arc<dyn ConfigStore>);
    match bundle {
        Some(b) => svc.with_state_store(Arc::clone(&b.state_store)),
        None => svc,
    }
}

#[tokio::test]
async fn replay_guard_reads_the_epoch_from_the_doris_state_store() {
    let Some(c) = conn() else {
        eprintln!("skipped: set DSE_DORIS_MYSQL_HOST or DSE_IT_REQUIRED=1");
        return;
    };
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let db = format!("dse_it_srv_state_{}_{nanos}", std::process::id());
    let _drop = DropDb {
        opts: doris_pool_opts(c.host.clone(), c.port, c.user.clone(), c.password.clone()),
        db: db.clone(),
    };
    let admin = pool(&c);
    admin
        .get_conn()
        .await
        .expect("connect Doris")
        .query_drop(format!("CREATE DATABASE `{db}`"))
        .await
        .expect("create database");

    let bundle = StoreBundle::from_config(&StoreConfig {
        mode: StoreMode::Local,
        state: StateStoreConfig {
            mode: StateStoreMode::Doris,
            doris: DorisStateSettings {
                host: c.host.clone(),
                port: c.port,
                user: c.user.clone(),
                password_secret_ref: c.password.as_ref().map(|_| "env:DSE_DORIS_PASSWORD".into()),
                database: db.clone(),
                replication_num: 1,
            },
            ..StateStoreConfig::default()
        },
        ..StoreConfig::default()
    })
    .await
    .expect("bundle with Doris state store");
    // What a worker on epoch 2 wrote (through the same dse-state-doris store).
    bundle
        .state_store
        .save_batch(&[Checkpoint {
            table: "t".into(),
            token: 7,
            state: json!({"source_name": "mes", "epoch": 2, "hw": 80, "holes": []}),
        }])
        .await
        .expect("save checkpoint to Doris");
    let rows: Vec<String> = admin
        .get_conn()
        .await
        .unwrap()
        .query(format!("SELECT table_name FROM `{db}`.`dse_checkpoint`"))
        .await
        .unwrap();
    assert_eq!(
        rows,
        vec!["t".to_string()],
        "checkpoint row lives in the Doris meta db"
    );

    // The log was purged up to serial 1000 of epoch 1 only.
    let config = Arc::new(Local::default());
    record_purge_bound_in_epoch(
        &*config,
        "t",
        DorisPurgeLayer::Log,
        LayerPurgeBound {
            purged_before_serial: Some(1000),
            last_method: Some("lightweight_delete".into()),
            ..LayerPurgeBound::default()
        },
        Some(1),
    )
    .await
    .unwrap();
    let replay = json!({"from_serial": 50});

    // Reading epoch 2 from Doris, serial 50 of epoch 2 is not purged.
    approvals(&config, Some(&bundle))
        .request(
            "oper1",
            Role::Operator,
            DangerousAction::Replay,
            "t",
            replay.clone(),
            "fix",
        )
        .await
        .expect("replay in epoch 2 is allowed");
    // Without the checkpoint the guard compares with every epoch's bound and refuses.
    let err = approvals(&config, None)
        .request(
            "oper1",
            Role::Operator,
            DangerousAction::Replay,
            "t",
            replay,
            "fix",
        )
        .await
        .unwrap_err();
    assert!(err.to_string().contains("1000"), "{err}");

    let _ = admin.disconnect().await;
}
