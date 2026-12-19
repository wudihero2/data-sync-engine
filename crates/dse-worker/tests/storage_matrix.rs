//! Real server and worker store bundles. SQLite also crosses an OS process boundary.
use dse_core::{Split, SplitPayload, traits::Checkpoint};
use dse_server::{StoreBundle, StoreConfig};
use dse_worker::{WorkerConfig, WorkerStores};
use serde_json::json;
use std::{sync::Arc, time::Duration};

fn secrets() -> Arc<dyn dse_core::traits::SecretProvider> {
    Arc::new(dse_ops::ChainSecretProvider::default_standard())
}
async fn submit(server: &StoreBundle, table: &str, id: u64) {
    server
        .config_store
        .put(table, None, json!(id))
        .await
        .unwrap();
    server
        .work_queue
        .enqueue(Split {
            id,
            job_id: id,
            table: table.into(),
            partition: None,
            payload: SplitPayload::Holes(vec![id]),
            estimated_rows: Some(1),
        })
        .await
        .unwrap();
}
async fn execute(worker: &WorkerStores, table: &str, id: u64) {
    assert_eq!(
        worker.config_store.get(table).await.unwrap().unwrap().value,
        json!(id)
    );
    let work = worker
        .work_queue
        .lease("worker", 1, Duration::from_secs(30))
        .await
        .unwrap();
    assert_eq!(work.len(), 1);
    assert_eq!(work[0].split.id, id);
    worker
        .state_store
        .save_batch(&[Checkpoint {
            table: table.into(),
            token: work[0].lease.token,
            state: json!(id),
        }])
        .await
        .unwrap();
    worker.work_queue.complete(&work[0].lease).await.unwrap();
}
async fn verify(server: &StoreBundle, table: &str, id: u64) {
    assert_eq!(
        server.state_store.load(table).await.unwrap().unwrap().state,
        json!(id)
    );
    assert!(
        server
            .work_queue
            .lease("other", 1, Duration::from_secs(30))
            .await
            .unwrap()
            .is_empty()
    );
}
#[tokio::test]
async fn sqlite_processes() {
    if let Ok(path) = std::env::var("DSE_IT_MATRIX_CHILD_PATH") {
        let mut cfg = WorkerConfig::default();
        cfg.apply_env_with(|k| (k == "DSE_SQLITE_PATH").then(|| path.clone()))
            .unwrap();
        let worker = WorkerStores::build(&cfg, secrets()).await.unwrap();
        assert!(
            worker
                .leader_election
                .campaign("worker", Duration::from_secs(30))
                .await
                .unwrap()
                .is_none()
        );
        execute(&worker, "orders", 1).await;
        return;
    }
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("matrix.sqlite");
    let mut cfg = StoreConfig::default();
    cfg.meta.sqlite_path = Some(path.display().to_string());
    let server = StoreBundle::from_config(&cfg).await.unwrap();
    assert!(
        server
            .leader_election
            .campaign("server", Duration::from_secs(30))
            .await
            .unwrap()
            .is_some()
    );
    submit(&server, "orders", 1).await;
    let status = std::process::Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "sqlite_processes"])
        .env("DSE_IT_MATRIX_CHILD_PATH", path)
        .status()
        .unwrap();
    assert!(status.success());
    drop(server);
    verify(&StoreBundle::from_config(&cfg).await.unwrap(), "orders", 1).await;
}

#[cfg(feature = "it")]
#[tokio::test]
async fn pg_matrix() {
    use dse_server::{StateStoreConfig, StoreMode, store_select::MetaSelection};
    use mysql_async::prelude::Queryable;
    use std::time::{SystemTime, UNIX_EPOCH};
    if std::env::var("DSE_IT_MATRIX").as_deref() != Ok("1") {
        return;
    }
    let tag = format!(
        "dse_it_matrix_{}",
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    );
    let url = std::env::var("DSE_PG_URL").unwrap();
    let pg = sqlx::PgPool::connect(&url).await.unwrap();
    let doris = mysql_async::Pool::new(dse_state_doris::doris_pool_opts(
        std::env::var("DSE_DORIS_MYSQL_HOST").unwrap(),
        std::env::var("DSE_DORIS_MYSQL_PORT")
            .unwrap()
            .parse()
            .unwrap(),
        std::env::var("DSE_DORIS_USER").unwrap(),
        std::env::var("DSE_DORIS_PASSWORD").ok(),
    ));
    let mut conn = doris.get_conn().await.unwrap();
    let settings = StateStoreConfig::from_env_with(|k| std::env::var(k).ok()).unwrap();
    let op = dse_server::stores::s3_operator(&settings.s3, secrets().as_ref(), None)
        .await
        .unwrap();
    conn.query_drop(format!("CREATE DATABASE `{tag}`"))
        .await
        .unwrap();
    let run_tag = tag.clone();
    let local = tokio::task::LocalSet::new();
    let child = local.spawn_local(async move {
        let mut id = 0;
        for meta in ["pg", "doris", "s3"] {
            for state in ["pg", "doris", "s3"] {
                id += 1;
                let tag = &run_tag;
                let lookup = |k: &str| match k {
                    "DSE_COORD_MODE" => Some("pg".into()),
                    "DSE_PG_MAX_CONNECTIONS" => Some("4".into()),
                    "DSE_PG_SCHEMA" | "DSE_DORIS_META_DB" => Some(tag.clone()),
                    "DSE_META_STORE_MODE" => Some(meta.into()),
                    "DSE_STATE_STORE_MODE" => Some(state.into()),
                    "DSE_S3_META_PREFIX" => Some(format!("{tag}/")),
                    "DSE_AUDIT_STORE_MODE" | "DSE_PG_URL_SECRET_REF" => None,
                    _ => std::env::var(k).ok(),
                };
                let sc = StoreConfig {
                    mode: StoreMode::Pg,
                    pg_url: Some(url.clone()),
                    pg_schema: Some(tag.clone()),
                    pg_max_connections: 4,
                    meta: MetaSelection::from_env_with(lookup).unwrap(),
                    state: StateStoreConfig::from_env_with(lookup).unwrap(),
                    ..Default::default()
                };
                let mut wc = WorkerConfig::default();
                wc.apply_env_with(lookup).unwrap();
                let table = format!("{tag}_{id}");
                let server = StoreBundle::from_config(&sc).await.unwrap();
                let worker = WorkerStores::build(&wc, secrets()).await.unwrap();
                submit(&server, &table, id).await;
                execute(&worker, &table, id).await;
                verify(&server, &table, id).await;
                eprintln!("PASS pg/{meta}/{state}");
            }
        }
    });
    let result = local.run_until(child).await;
    sqlx::query(&format!("DROP SCHEMA IF EXISTS {tag} CASCADE"))
        .execute(&pg)
        .await
        .unwrap();
    conn.query_drop(format!("DROP DATABASE `{tag}` FORCE"))
        .await
        .unwrap();
    op.delete_with(&format!("{tag}/"))
        .recursive(true)
        .await
        .unwrap();
    for id in [3, 6, 9] {
        op.delete_with(&format!("checkpoints/{tag}_{id}/"))
            .recursive(true)
            .await
            .unwrap();
    }
    result.unwrap();
}
