//! Real server and worker store bundles. SQLite also crosses an OS process boundary.
use dse_core::{Split, SplitPayload, traits::Checkpoint};
use dse_server::{StoreBundle, StoreConfig};
use dse_worker::{WorkerConfig, WorkerStores};
use serde_json::json;
use std::{sync::Arc, time::Duration};

fn secrets() -> Arc<dyn dse_core::traits::SecretProvider> {
    Arc::new(dse_ops::ChainSecretProvider::default_standard())
}
#[cfg(feature = "it")]
async fn wait_for_dispatch(node: &dse_coord_k8s::K8sCoordNode) {
    // A campaign publishes leadership before snapshot loading and the
    // resubmission grace finish. Dispatch is deliberately held in that window.
    tokio::time::timeout(Duration::from_secs(60), async {
        loop {
            if node.is_leader().await
                && node
                    .takeover_phase()
                    .await
                    .is_some_and(|phase| !phase.holds_dispatch())
            {
                return;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("S3 leader did not become ready to dispatch after takeover");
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
async fn shared_matrix() {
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
        let settings = StateStoreConfig::from_env_with(|k| std::env::var(k).ok()).unwrap();
        for journal in [false, true] {
            let prefix = format!("{run_tag}/failover-{journal}/");
            let election =
                dse_server::stores::s3_operator(&settings.s3, secrets().as_ref(), Some(&prefix))
                    .await
                    .unwrap();
            failover(election, journal).await;
        }
        let short = std::env::var("DSE_IT_SHORT").as_deref() == Ok("1");
        for coord in ["pg", "s3"] {
            for meta in ["pg", "doris", "s3"] {
                let mut row_server: Option<StoreBundle> = None;
                for state in ["pg", "doris", "s3"] {
                    let started = std::time::Instant::now();
                    id += 1;
                    let tag = &run_tag;
                    let lookup = |k: &str| match k {
                        "DSE_COORD_MODE" => Some(coord.into()),
                        "DSE_K8S_RPC_BIND" => Some("127.0.0.1:0".into()),
                        "DSE_PG_MAX_CONNECTIONS" => Some("4".into()),
                        "DSE_PG_SCHEMA" | "DSE_DORIS_META_DB" => Some(tag.clone()),
                        "DSE_META_STORE_MODE" => Some(meta.into()),
                        "DSE_STATE_STORE_MODE" => Some(state.into()),
                        "DSE_S3_META_PREFIX" => Some(format!("{tag}/")),
                        "DSE_AUDIT_STORE_MODE" | "DSE_PG_URL_SECRET_REF" => None,
                        _ => std::env::var(k).ok(),
                    };
                    let sc = StoreConfig {
                        mode: StoreMode::parse(coord).unwrap(),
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
                    // A server only routes to the worker leader. Its checkpoint
                    // reader is independent of the row's metadata and RPC client.
                    // Keep a fresh worker (and thus a fresh leader) in every cell.
                    let server = if let Some(base) = &row_server {
                        let mut server = base.clone();
                        server.state_store = dse_server::stores::select_state_store(
                            &sc.state, sc.mode, base.state_store.clone(), secrets().as_ref(),
                        ).await.unwrap();
                        server
                    } else {
                        let server = StoreBundle::from_config(&sc).await.unwrap();
                        if short {
                            row_server = Some(server.clone());
                        }
                        server
                    };
                    let server_time = started.elapsed();
                    let mut worker = WorkerStores::build(&wc, secrets()).await.unwrap();
                    if let Some(handle) = &worker.k8s_handle {
                        wait_for_dispatch(handle.node()).await;
                    }
                    if (coord, meta, state) == ("s3", "s3", "s3") {
                        let first = worker.k8s_handle.take().unwrap();
                        let term = first.node().observed_term();
                        wc.worker_id = "replacement".into();
                        let standby = WorkerStores::build(&wc, secrets()).await.unwrap();
                        let next = standby.k8s_handle.as_ref().unwrap().node();
                        assert!(!next.is_leader().await);
                        first.crash_without_resign().await;
                        wait_for_dispatch(next).await;
                        assert!(next.observed_term() > term);
                        eprintln!(
                            "PASS S3 crash without resignation, term {term} -> {}",
                            next.observed_term()
                        );
                        worker = standby;
                    }
                    let ready = started.elapsed();
                    submit(&server, &table, id).await;
                    execute(&worker, &table, id).await;
                    verify(&server, &table, id).await;
                    if let Some(handle) = worker.k8s_handle.take() {
                        handle.shutdown().await;
                    }
                    eprintln!("PASS {coord}/{meta}/{state} server={server_time:?} worker_and_election={:?} operations_and_shutdown={:?}", ready-server_time, started.elapsed()-ready);
                }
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
    for id in [3, 6, 9, 12, 15, 18] {
        op.delete_with(&format!("checkpoints/{tag}_{id}/"))
            .recursive(true)
            .await
            .unwrap();
    }
    result.unwrap();
}

#[cfg(feature = "it")]
async fn failover(op: opendal::Operator, journal: bool) {
    use dse_coord_k8s::{K8sLeaseConfig, ManualClock, s3::S3Election};
    use dse_core::traits::LeaderElection;
    let clock = Arc::new(ManualClock::default());
    if journal {
        op.write("leader.json", "journal").await.unwrap();
    }
    let a = S3Election::new(op.clone(), K8sLeaseConfig::default(), clock.clone())
        .await
        .unwrap();
    let b = S3Election::new(op, K8sLeaseConfig::default(), clock.clone())
        .await
        .unwrap();
    assert_eq!(a.uses_if_match(), !journal);
    dse_core::conformance::leader(|| a.clone(), |d| clock.advance(d)).await;
    let ttl = Duration::from_secs(15);
    let (x, y) = tokio::join!(a.campaign("a", ttl), b.campaign("b", ttl));
    let (leader, other, lease) = match (x.unwrap(), y.unwrap()) {
        (Some(l), None) => (a, b, l),
        (None, Some(l)) => (b, a, l),
        result => panic!("expected one winner: {result:?}"),
    };
    clock.advance(ttl);
    let next = other.campaign("successor", ttl).await.unwrap().unwrap();
    assert!(next.token > lease.token);
    assert!(matches!(
        leader.renew(&lease, ttl).await,
        Err(dse_core::Error::StaleToken)
    ));
    assert_eq!(
        leader.inspect_leader().await.unwrap().unwrap().token,
        next.token
    );
    eprintln!("PASS S3 conformance and takeover journal={journal}");
}

#[cfg(feature = "it")]
#[tokio::test]
async fn s3_journal_restart() {
    use dse_coord_k8s::{ManualClock, s3::S3Election};
    use dse_core::traits::LeaderElection;
    if std::env::var("DSE_IT_MATRIX").as_deref() != Ok("1") {
        return;
    }
    let cfg = dse_server::StateStoreConfig::from_env_with(|k| std::env::var(k).ok()).unwrap();
    let prefix = format!(
        "dse-journal-{}/",
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    );
    let root = dse_server::stores::s3_operator(&cfg.s3, secrets().as_ref(), None)
        .await
        .unwrap();
    let op = dse_server::stores::s3_operator(&cfg.s3, secrets().as_ref(), Some(&prefix))
        .await
        .unwrap();
    let test = tokio::spawn(async move {
        op.write("leader.json","journal").await.unwrap();
        let clock = Arc::new(ManualClock::default());
        let start = || S3Election::new(op.clone(), Default::default(), clock.clone());
        let a = start().await.unwrap();
        let ttl = Duration::from_secs(15);
        let stale = a.campaign("old",ttl).await.unwrap().unwrap();
        clock.advance(ttl);
        let current = a.campaign("current",ttl).await.unwrap().unwrap();
        for _ in 0..48 {
            clock.advance(Duration::from_secs(1));
            a.renew(&current,ttl).await.unwrap();
        }
        drop(a);
        let count = op.list("terms/").await.unwrap().len();
        assert!(count <= 32, "{count} journal slots after 50 writes");
        assert!(!op.exists("terms/00000000000000000001.json").await.unwrap());
        let b = start().await.unwrap();
        assert_eq!(b.inspect_leader().await.unwrap().unwrap().token,current.token);
        assert!(matches!(b.renew(&stale,ttl).await,Err(dse_core::Error::StaleToken)));
        b.renew(&current,ttl).await.unwrap();
        eprintln!("PASS create-only journal retained {count} slots after 50 writes, restarted, rejected stale renewal");
    }).await;
    root.delete_with(&prefix).recursive(true).await.unwrap();
    test.unwrap();
}
