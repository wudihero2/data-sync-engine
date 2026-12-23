#![cfg(feature = "it")]
//! Live store selection: full server bundles for coordination {pg, k8s} × metaStore
//! {pg, doris, s3} on the shared PG, Doris and S3, each in a random `dse_it_*` namespace that is
//! dropped afterwards. k8s uses the in-process fake Lease API with a worker leader node.
//!
//! Needs `DSE_PG_URL`, `DSE_DORIS_MYSQL_HOST`/`_PORT`/`_USER` (password in `DSE_DORIS_PASSWORD`,
//! may be empty) and the four `DSE_S3_*` variables; skips unless `DSE_IT_REQUIRED=1`.
use dse_coord_k8s::mock_k8s::FakeK8sLeaseServer;
use dse_coord_k8s::{ElectionStep, K8sCoordConfig, K8sCoordNode, K8sSecretProvider, TrackedTables};
use dse_coord_local::Local;
use dse_core::traits::{Checkpoint, SecretProvider};
use dse_server::store_select::{BuildDeps, K8sClientConfig, MetaStoreMode};
use dse_server::{
    ApprovalRequest, ApprovalStatus, AuditEntry, DangerousAction, Role, StateStoreMode,
    StoreBundle, StoreConfig, StoreMode,
};
use mysql_async::prelude::Queryable;
use serde_json::json;
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

fn env(k: &str) -> Option<String> {
    std::env::var(k).ok().filter(|v| !v.trim().is_empty())
}

fn unique(prefix: &str) -> String {
    let n = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos()
        % 1_000_000_000_000;
    format!("{prefix}_{}_{n}", std::process::id())
}

struct Live {
    pg_url: String,
    pg_schema: String,
    doris: mysql_async::Pool,
    doris_db: String,
    s3_prefix: String,
}

impl Live {
    async fn start() -> Option<Self> {
        let required = env("DSE_IT_REQUIRED").as_deref() == Some("1");
        let (Some(pg_url), Some(host), Some(_), Some(_)) = (
            env("DSE_PG_URL"),
            env("DSE_DORIS_MYSQL_HOST"),
            env("DSE_S3_ENDPOINT"),
            env("DSE_S3_BUCKET"),
        ) else {
            assert!(
                !required,
                "DSE_PG_URL, DSE_DORIS_MYSQL_HOST and DSE_S3_* are required"
            );
            return None;
        };
        let port = env("DSE_DORIS_MYSQL_PORT").map_or(9030, |p| p.parse().unwrap());
        let doris = mysql_async::Pool::new(dse_state_doris::doris_pool_opts(
            host,
            port,
            env("DSE_DORIS_USER").unwrap_or_else(|| "root".into()),
            env("DSE_DORIS_PASSWORD"),
        ));
        let doris_db = unique("dse_it_sel");
        doris
            .get_conn()
            .await
            .unwrap()
            .query_drop(format!("CREATE DATABASE `{doris_db}`"))
            .await
            .unwrap();
        Some(Self {
            pg_url,
            pg_schema: unique("dse_it_sel"),
            doris,
            doris_db,
            s3_prefix: format!("{}/", unique("dse_it_sel")),
        })
    }

    fn config(&self, mode: StoreMode, meta: MetaStoreMode) -> StoreConfig {
        let mut c = StoreConfig {
            mode,
            pg_url: Some(self.pg_url.clone()),
            pg_schema: Some(self.pg_schema.clone()),
            pg_max_connections: 4,
            ..StoreConfig::default()
        };
        c.meta.meta = Some(meta);
        c.meta.s3_prefix = self.s3_prefix.clone();
        c.state.mode = StateStoreMode::Pg;
        let d = &mut c.state.doris;
        d.host = env("DSE_DORIS_MYSQL_HOST").unwrap();
        d.port = env("DSE_DORIS_MYSQL_PORT").map_or(9030, |p| p.parse().unwrap());
        d.user = env("DSE_DORIS_USER").unwrap_or_else(|| "root".into());
        d.password_secret_ref = env("DSE_DORIS_PASSWORD").map(|_| "env:DSE_DORIS_PASSWORD".into());
        d.database = self.doris_db.clone();
        let s = &mut c.state.s3;
        s.endpoint = env("DSE_S3_ENDPOINT").unwrap();
        s.bucket = env("DSE_S3_BUCKET").unwrap();
        c
    }

    async fn cleanup(self) {
        let admin = sqlx::PgPool::connect(&self.pg_url).await.unwrap();
        sqlx::query(&format!("DROP SCHEMA IF EXISTS {} CASCADE", self.pg_schema))
            .execute(&admin)
            .await
            .unwrap();
        admin.close().await;
        let _ = self
            .doris
            .get_conn()
            .await
            .unwrap()
            .query_drop(format!("DROP DATABASE IF EXISTS `{}` FORCE", self.doris_db))
            .await;
        let _ = self.doris.clone().disconnect().await;
        let secrets = dse_ops::ChainSecretProvider::default_standard();
        let op = dse_server::stores::s3_operator(
            &self.config(StoreMode::Pg, MetaStoreMode::S3).state.s3,
            &secrets,
            Some(&self.s3_prefix),
        )
        .await
        .unwrap();
        for e in op.list_with("").recursive(true).await.unwrap() {
            if !e.path().ends_with('/') {
                op.delete(e.path()).await.unwrap();
            }
        }
    }
}

/// Exercise every store of a bundle once; `tag` keeps keys distinct across runs on shared stores.
async fn exercise(b: &StoreBundle, tag: &str) {
    let key = format!("it:{tag}");
    let e = b
        .config_store
        .put(&key, None, json!({"tag": tag}))
        .await
        .unwrap();
    assert_eq!(
        b.config_store.get(&key).await.unwrap().unwrap().version,
        e.version
    );
    let id = b
        .audit_store
        .append(AuditEntry {
            id: 0,
            timestamp: chrono::Utc::now(),
            actor: "admin".into(),
            role: Role::Admin,
            action: tag.into(),
            target: "t".into(),
            before: None,
            after: None,
            result: "ok".into(),
            emergency: false,
            reason: None,
        })
        .await
        .unwrap();
    assert!(b.audit_store.list(1).await.unwrap()[0].id >= id);
    let req = b
        .approval_store
        .insert(ApprovalRequest {
            id: 0,
            action: DangerousAction::Replay,
            target_table: format!("S.{tag}"),
            params: json!({}),
            reason: "it".into(),
            requested_by: "alice".into(),
            requested_at: chrono::Utc::now(),
            status: ApprovalStatus::Pending,
            decided_by: None,
            decided_at: None,
            decision_note: None,
            emergency: false,
            execution_stub: None,
        })
        .await
        .unwrap();
    assert_eq!(
        b.approval_store
            .get(req.id)
            .await
            .unwrap()
            .unwrap()
            .target_table,
        format!("S.{tag}")
    );
    assert!(b.state_store.load("no_such_table").await.unwrap().is_none());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn pg_coordination_with_each_meta_store() {
    let Some(live) = Live::start().await else {
        return;
    };
    for meta in [MetaStoreMode::Pg, MetaStoreMode::Doris, MetaStoreMode::S3] {
        let b = StoreBundle::from_config(&live.config(StoreMode::Pg, meta))
            .await
            .unwrap_or_else(|e| panic!("pg + {}: {e}", meta.as_str()));
        exercise(&b, &format!("pg_{}", meta.as_str())).await;
    }
    live.cleanup().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn k8s_coordination_with_each_meta_store_routes_config_through_the_leader() {
    let Some(live) = Live::start().await else {
        return;
    };
    let k8s = FakeK8sLeaseServer::new();
    k8s.put_secret(
        "default",
        "dse-rpc-secret",
        "token",
        "store-select-it-secret-0123456789",
    )
    .await;
    let secret_ref = "k8s:default/dse-rpc-secret/token";
    for meta in [MetaStoreMode::Pg, MetaStoreMode::Doris, MetaStoreMode::S3] {
        for (state, label) in [
            (StateStoreMode::Pg, "pg"),
            (StateStoreMode::Doris, "doris"),
            (StateStoreMode::S3, "s3"),
        ] {
            let cell_start = std::time::Instant::now();
            let lease = format!("dse-leader-{}-{label}", meta.as_str());
            let mut cfg = live.config(StoreMode::K8s, meta);
            cfg.state.mode = state;
            // The worker leader applies routed writes to the same metaStore backend.
            let leader_meta = dse_server::store_select::open_meta_stores(
                &cfg,
                Arc::new(dse_ops::ChainSecretProvider::default_standard()),
            )
            .await
            .unwrap();
            let snapshots = leader_meta.snapshots.as_ref().unwrap();
            let before = leader_meta.config.config_version().await.unwrap();
            let key = format!("snapshot_{label}");
            snapshots
                .save_batch(&[Checkpoint {
                    table: key.clone(),
                    token: 5,
                    state: json!(label),
                }])
                .await
                .unwrap();
            assert_eq!(snapshots.load(&key).await.unwrap().unwrap().token, 5);
            assert_eq!(leader_meta.config.config_version().await.unwrap(), before);
            let wcfg = K8sCoordConfig::for_local_test("worker-0", &lease, secret_ref);
            let client = k8s.client_for_pod("worker-0", "default");
            let secrets: Arc<dyn SecretProvider> =
                Arc::new(K8sSecretProvider::new(client.clone(), "default"));
            let (leader, _lh) = K8sCoordNode::start(
                wcfg,
                client,
                Arc::new(Local::default()) as _,
                Arc::new(TrackedTables::new(Vec::<String>::new())),
                secrets,
            )
            .await
            .unwrap();
            let _ = leader.leader_routed_config_store(leader_meta.config).await;
            let _ = leader
                .leader_routed_console_stores(leader_meta.console)
                .await;
            assert!(matches!(
                leader.step_election().await.unwrap(),
                ElectionStep::Leader { .. }
            ));

            let server_client = k8s.client_for_pod("server-0", "default");
            cfg.k8s = K8sClientConfig {
                pod_id: "server-0".into(),
                namespace: "default".into(),
                lease_name: lease.clone(),
                rpc_secret_ref: secret_ref.into(),
            };
            let deps = BuildDeps {
                secrets: Some(Arc::new(
                    dse_ops::ChainSecretProvider::default_standard().with_prefix(
                        "k8s:",
                        Arc::new(K8sSecretProvider::new(server_client.clone(), "default")),
                    ),
                )),
                kube_client: Some(server_client),
            };
            let b = StoreBundle::from_config_with(&cfg, deps)
                .await
                .unwrap_or_else(|e| panic!("k8s + {}: {e}", meta.as_str()));
            exercise(&b, &format!("k8s_{}_{label}", meta.as_str())).await;
            let table = format!("{}_{}_{label}", live.pg_schema, meta.as_str());
            b.state_store
                .save_batch(&[Checkpoint {
                    table: table.clone(),
                    token: 7,
                    state: json!(label),
                }])
                .await
                .unwrap();
            assert_eq!(
                b.state_store.load(&table).await.unwrap().unwrap().state,
                json!(label)
            );
            if state == StateStoreMode::S3 {
                let op = dse_server::stores::s3_operator(
                    &cfg.state.s3,
                    &dse_ops::ChainSecretProvider::default_standard(),
                    None,
                )
                .await
                .unwrap();
                op.delete_with(&format!("checkpoints/{table}/"))
                    .recursive(true)
                    .await
                    .unwrap();
            }
            leader.resign_leadership().await.unwrap();
            // No leader: a config write from the server is refused, not applied locally.
            assert!(
                b.config_store
                    .put("it:no_leader", None, json!(1))
                    .await
                    .is_err()
            );
            eprintln!(
                "PASS fake-k8s/{}/{label} in {:?}",
                meta.as_str(),
                cell_start.elapsed()
            );
        }
    }
    live.cleanup().await;
}
