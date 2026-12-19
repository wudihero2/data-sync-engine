//! Host-side steps of the local k8s end-to-end test (`scripts/k8s-e2e.sh`), run inside the
//! `dse-oracle-it:dev` runner on the Doris/Oracle docker network. Does nothing unless
//! `DSE_K8S_E2E_STEP` is set:
//!
//! - `seed`: create the Doris databases and the Oracle tables, write sources, tables and one-shot
//!   `cdc_stream` schedules into the selected metadata backend before startup, and bootstrap the Doris
//!   `log`/`raw`/`raw_v` tables as `dse tables bootstrap` would. Run before `helm install`:
//!   `DorisConfigStore` CAS is only safe inside one process, and the workers route writes through
//!   their leader.
//! - `load`: random inserts, updates, unique-key changes and deletes for `DSE_K8S_LOAD_SECS`.
//! - `check`: wait until every table's `raw_v` equals Oracle row for row (up to
//!   `DSE_K8S_CHECK_SECS`) and print each table's checkpoint token from the state store.
//!
//! Environment (set by the script): `DSE_DORIS_MYSQL_HOST`, `DSE_DORIS_MYSQL_PORT`,
//! `DSE_DORIS_USER`, `DSE_DORIS_PASSWORD`, `DSE_K8S_TAG`, `DSE_K8S_TABLES`, `DSE_K8S_POD_DSN`
//! (the Oracle DSN the pods use), `DSE_K8S_FIRE_AT` (`<minute> <hour>` UTC of the one-shot
//! schedule), `DSE_K8S_STATE` (`pg`|`doris`|`s3`), and the `with-oracle-users.sh` variables.

use dse_server::models::{ScheduleConfig, SourceConfig, SyncTableConfig};
use dse_server::{ConfigRepo, PipelineTableBootstrapper, TableBootstrapper};
use dse_state_doris::doris_pool_opts;
use mysql_async::prelude::Queryable;
use serde_json::json;
use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

const SEED_ROWS: i64 = 100;

fn env(name: &str) -> String {
    std::env::var(name).unwrap_or_else(|_| panic!("{name} is required"))
}

struct Names {
    tag: String,
    tables: usize,
}

impl Names {
    fn from_env() -> Self {
        Self {
            tag: env("DSE_K8S_TAG"),
            tables: env("DSE_K8S_TABLES").parse().expect("DSE_K8S_TABLES"),
        }
    }
    fn db(&self, kind: &str) -> String {
        format!("dse_it_k8s_{}_{kind}", self.tag)
    }
    fn lname(&self, i: usize) -> String {
        format!("k8_t{i}_{}", self.tag)
    }
    fn oname(i: usize) -> String {
        format!("K8_T{i}")
    }
}

fn doris_pool() -> mysql_async::Pool {
    let pass = std::env::var("DSE_DORIS_PASSWORD")
        .ok()
        .filter(|p| !p.is_empty());
    mysql_async::Pool::new(doris_pool_opts(
        env("DSE_DORIS_MYSQL_HOST"),
        env("DSE_DORIS_MYSQL_PORT").parse().expect("port"),
        env("DSE_DORIS_USER"),
        pass,
    ))
}

fn oracle_owner() -> oracle::Connection {
    oracle::Connection::connect(
        env("DSE_ORACLE_OWNER"),
        env("DSE_ORACLE_OWNER_PASSWORD"),
        env("DSE_ORACLE_DSN"),
    )
    .expect("connect Oracle owner")
}

fn create_oracle_tables(n: &Names) {
    let conn = oracle_owner();
    let reader = env("DSE_ORACLE_USER");
    for i in 0..n.tables {
        let t = Names::oname(i);
        let ddl = [
            format!(
                "CREATE TABLE {t} (ID NUMBER(12) NOT NULL, PART_KEY VARCHAR2(16) NOT NULL, \
                 VAL_NUM NUMBER(18,4), STATUS VARCHAR2(16), \
                 CONSTRAINT PK_{t} PRIMARY KEY (ID, PART_KEY))"
            ),
            format!(
                "CREATE TABLE {t}_CDC (SERIAL_ID NUMBER(19) NOT NULL, OP_TYPE VARCHAR2(2) NOT NULL, \
                 CDC_CREATED_AT TIMESTAMP(6) NOT NULL, ID NUMBER(12), PART_KEY VARCHAR2(16), \
                 VAL_NUM NUMBER(18,4), STATUS VARCHAR2(16), \
                 CONSTRAINT PK_{t}_CDC PRIMARY KEY (SERIAL_ID, OP_TYPE))"
            ),
            format!("CREATE SEQUENCE {t}_SEQ START WITH 1 INCREMENT BY 1 NOCACHE ORDER"),
            format!(
                "CREATE OR REPLACE TRIGGER {t}_TRG AFTER INSERT OR UPDATE OR DELETE ON {t} \
                 FOR EACH ROW DECLARE v_ser NUMBER(19); v_ts TIMESTAMP(6) := SYSTIMESTAMP; \
                 BEGIN v_ser := {t}_SEQ.NEXTVAL; \
                 IF INSERTING THEN \
                   INSERT INTO {t}_CDC VALUES (v_ser, 'I', v_ts, :NEW.ID, :NEW.PART_KEY, :NEW.VAL_NUM, :NEW.STATUS); \
                 ELSIF UPDATING THEN \
                   INSERT INTO {t}_CDC VALUES (v_ser, 'B', v_ts, :OLD.ID, :OLD.PART_KEY, :OLD.VAL_NUM, :OLD.STATUS); \
                   INSERT INTO {t}_CDC VALUES (v_ser, 'U', v_ts, :NEW.ID, :NEW.PART_KEY, :NEW.VAL_NUM, :NEW.STATUS); \
                 ELSE \
                   INSERT INTO {t}_CDC VALUES (v_ser, 'D', v_ts, :OLD.ID, :OLD.PART_KEY, :OLD.VAL_NUM, :OLD.STATUS); \
                 END IF; END;"
            ),
            format!("GRANT SELECT ON {t} TO {reader}"),
            format!("GRANT SELECT ON {t}_CDC TO {reader}"),
        ];
        for sql in &ddl {
            conn.execute(sql, &[])
                .unwrap_or_else(|e| panic!("{t}: {e}\n{sql}"));
        }
        conn.execute(
            &format!(
                "BEGIN FOR i IN 1..{SEED_ROWS} LOOP \
                   INSERT INTO {t} VALUES (i, 'P0', i * 1.25, CASE MOD(i, 4) WHEN 0 THEN NULL ELSE 'SEED' END); \
                 END LOOP; END;"
            ),
            &[],
        )
        .unwrap_or_else(|e| panic!("seed {t}: {e}"));
        conn.commit().expect("commit seed");
    }
}

// Open the selected backends directly in the fixture runner, without joining the election.
async fn bundle() -> dse_server::StoreBundle {
    let get = |k: &str| std::env::var(k).ok();
    let cfg = dse_server::StoreConfig {
        mode: dse_server::StoreMode::Local,
        pg_url: get("DSE_PG_URL"),
        pg_schema: get("DSE_PG_SCHEMA"),
        meta: dse_server::store_select::MetaSelection::from_env_with(get).unwrap(),
        state: dse_server::StateStoreConfig::from_env_with(get).unwrap(),
        ..Default::default()
    };
    dse_server::StoreBundle::from_config(&cfg).await.unwrap()
}

async fn cleanup_s3(n: &Names) {
    assert!(n.tag.len() == 6 && n.tag.bytes().all(|c| c.is_ascii_alphanumeric()));
    let s = dse_server::StateStoreConfig::from_env_with(|k| std::env::var(k).ok()).unwrap();
    let op = dse_server::stores::s3_operator(
        &s.s3,
        &dse_ops::ChainSecretProvider::default_standard(),
        None,
    )
    .await
    .unwrap();
    op.delete_with(&format!("{}/", n.db("meta")))
        .recursive(true)
        .await
        .unwrap();
    for i in 0..n.tables {
        op.delete_with(&format!("checkpoints/{}/", n.lname(i)))
            .recursive(true)
            .await
            .unwrap();
    }
}

async fn seed(n: &Names) {
    let pool = doris_pool();
    {
        let mut c = pool.get_conn().await.expect("connect Doris");
        for kind in ["log", "raw", "v", "meta"] {
            c.query_drop(format!("CREATE DATABASE IF NOT EXISTS `{}`", n.db(kind)))
                .await
                .expect("create Doris db");
        }
    }
    let names = Names {
        tag: n.tag.clone(),
        tables: n.tables,
    };
    tokio::task::spawn_blocking(move || create_oracle_tables(&names))
        .await
        .expect("Oracle fixture");

    let repo = ConfigRepo::new(bundle().await.config_store);
    let owner = env("DSE_ORACLE_OWNER");
    let source = |dsn: &str| -> SourceConfig {
        serde_json::from_value(json!({
            "name": "ora_k8s", "kind": "oracle", "source_group": "mfg", "dsn": dsn,
            "username": env("DSE_ORACLE_USER"), "secret_ref": "env:DSE_ORACLE_PASSWORD",
            "timezone": "UTC", "change_probe": false, "enabled": true, "default_owner": owner,
        }))
        .expect("source")
    };
    // Stored with the DSN the pods reach; bootstrapped here with the runner's own DSN.
    repo.put_source(source(&env("DSE_K8S_POD_DSN")), None)
        .await
        .expect("put source");
    let local_source = source(&env("DSE_ORACLE_DSN"));
    let fire_at = env("DSE_K8S_FIRE_AT");
    let doris = dse_sink_doris::Doris::new(
        &env("DSE_DORIS_MYSQL_HOST"),
        env("DSE_DORIS_MYSQL_PORT").parse().expect("port"),
        &env("DSE_DORIS_USER"),
        &std::env::var("DSE_DORIS_PASSWORD").unwrap_or_default(),
        Duration::from_secs(5),
        Duration::from_secs(120),
    )
    .expect("Doris client");
    doris
        .discover(|h, p| format!("http://{h}:{p}"))
        .await
        .expect("discover BE");
    let bootstrapper = PipelineTableBootstrapper::new(
        doris,
        Arc::new(dse_ops::ChainSecretProvider::default_standard()),
    )
    .with_databases(n.db("log"), n.db("raw"), n.db("v"))
    .with_ddl_options(dse_sink_doris::ddl::DdlOptions {
        buckets: Some(1),
        replication_num: Some(1),
    });
    for i in 0..n.tables {
        let name = n.lname(i);
        let table: SyncTableConfig = serde_json::from_value(json!({
            "name": name, "source": "ora_k8s", "mode": "cdc",
            "src_table": format!("{owner}.{}", Names::oname(i)),
            "cdc_table": format!("{owner}.{}_CDC", Names::oname(i)),
            "uk_cols": ["ID", "PART_KEY"], "seq_column": null, "group_commit": "off",
            "two_phase_commit": false, "paused": false,
            "source_columns": ["VAL_NUM", "STATUS"],
        }))
        .expect("table");
        repo.put_table(table.clone(), None)
            .await
            .expect("put table");
        let status = bootstrapper
            .bootstrap(&table, Some(&local_source))
            .await
            .unwrap_or_else(|e| panic!("bootstrap {name}: {e}"));
        repo.put_table_bootstrap(&name, &status)
            .await
            .expect("put bootstrap");
        let schedule: ScheduleConfig = serde_json::from_value(json!({
            "name": format!("cdc_{name}"), "sync_table": name, "job_kind": "cdc_stream",
            "cron": format!("{fire_at} * * *"), "timezone": "UTC", "misfire_policy": "run_once",
            "overlap_policy": "skip", "paused": false,
        }))
        .expect("schedule");
        repo.put_schedule(schedule, None)
            .await
            .expect("put schedule");
    }
    eprintln!(
        "[k8s-e2e] seeded {} tables, cdc_stream fires at '{fire_at}' UTC",
        n.tables
    );
}

fn load(n: &Names, secs: u64) {
    let conn = oracle_owner();
    let deadline = Instant::now() + Duration::from_secs(secs);
    let mut rng: u64 = 0x9E37_79B9_7F4A_7C15 ^ u64::from(std::process::id());
    let mut next = || {
        rng ^= rng << 13;
        rng ^= rng >> 7;
        rng ^= rng << 17;
        rng
    };
    let mut next_id = SEED_ROWS + 1_000_000;
    let mut ops = 0u64;
    while Instant::now() < deadline {
        let t = Names::oname((next() % n.tables as u64) as usize);
        let roll = next() % 100;
        let id = (next() % SEED_ROWS as u64) as i64 + 1;
        let val = (next() % 1_000_000) as f64 / 4.0;
        let res = if roll < 45 {
            next_id += 1;
            let pk = format!("P{}", next() % 4);
            conn.execute(
                &format!("INSERT INTO {t} VALUES (:1, :2, :3, 'L')"),
                &[&next_id, &pk, &val],
            )
        } else if roll < 70 {
            conn.execute(
                &format!("UPDATE {t} SET VAL_NUM = :1, STATUS = 'U' WHERE ID = :2"),
                &[&val, &id],
            )
        } else if roll < 85 {
            // Unique-key change: move the row to another PART_KEY.
            let pk = format!("Q{}", next() % 4);
            conn.execute(
                &format!(
                    "UPDATE {t} SET PART_KEY = :1 WHERE ID = :2 AND ROWNUM = 1 \
                     AND NOT EXISTS (SELECT 1 FROM {t} x WHERE x.ID = :2 AND x.PART_KEY = :1)"
                ),
                &[&pk, &id],
            )
        } else {
            conn.execute(&format!("DELETE FROM {t} WHERE ID = :1"), &[&id])
        };
        if let Err(e) = res {
            eprintln!("[k8s-e2e] load op on {t} failed: {e}");
        }
        conn.commit().expect("commit load");
        ops += 1;
        std::thread::sleep(Duration::from_millis(50));
    }
    eprintln!("[k8s-e2e] load done: {ops} ops in {secs}s");
}

type Rows = BTreeMap<(i64, String), (Option<i64>, Option<String>)>;

fn oracle_rows(conn: &oracle::Connection, i: usize) -> Rows {
    conn.query_as::<(i64, String, Option<i64>, Option<String>)>(
        &format!(
            "SELECT ID, PART_KEY, VAL_NUM * 10000, STATUS FROM {}",
            Names::oname(i)
        ),
        &[],
    )
    .expect("Oracle snapshot")
    .map(|r| {
        let (id, pk, v, s) = r.expect("row");
        ((id, pk), (v, s))
    })
    .collect()
}

async fn doris_rows(pool: &mysql_async::Pool, n: &Names, i: usize) -> Result<Rows, String> {
    let mut c = pool.get_conn().await.map_err(|e| e.to_string())?;
    let rows: Vec<(i64, String, Option<i64>, Option<String>)> = c
        .query(format!(
            "SELECT CAST(`ID` AS BIGINT), `PART_KEY`, CAST(`VAL_NUM` * 10000 AS BIGINT), `STATUS` \
             FROM `{}`.`{}`",
            n.db("v"),
            n.lname(i)
        ))
        .await
        .map_err(|e| e.to_string())?;
    Ok(rows
        .into_iter()
        .map(|(id, pk, v, s)| ((id, pk), (v, s)))
        .collect())
}

async fn check(n: &Names, secs: u64) {
    let pool = doris_pool();
    let conn = oracle_owner();
    let deadline = Instant::now() + Duration::from_secs(secs);
    let started = Instant::now();
    let mut diff: BTreeMap<String, String> = BTreeMap::new();
    loop {
        diff.clear();
        for i in 0..n.tables {
            let src = oracle_rows(&conn, i);
            match doris_rows(&pool, n, i).await {
                Ok(dst) if dst == src => {}
                Ok(dst) => {
                    diff.insert(
                        n.lname(i),
                        format!("oracle {} rows, raw_v {} rows", src.len(), dst.len()),
                    );
                }
                Err(e) => {
                    diff.insert(n.lname(i), e);
                }
            }
        }
        if diff.is_empty() || Instant::now() > deadline {
            break;
        }
        tokio::time::sleep(Duration::from_secs(5)).await;
    }
    assert!(diff.is_empty(), "not converged after {secs}s: {diff:?}");
    eprintln!(
        "[k8s-e2e] all {} tables converged (raw_v == Oracle row for row) after {:?}",
        n.tables,
        started.elapsed()
    );
    let state = bundle().await.state_store;
    for i in 0..n.tables {
        let table = n.lname(i);
        let cp = state
            .load(&table)
            .await
            .unwrap()
            .expect("missing checkpoint");
        eprintln!(
            "[k8s-e2e] {} checkpoint {table} token {}",
            env("DSE_STATE_STORE_MODE"),
            cp.token
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn k8s_e2e_step() {
    let Ok(step) = std::env::var("DSE_K8S_E2E_STEP") else {
        return;
    };
    #[allow(deprecated)]
    let _ = rustls::crypto::ring::default_provider().install_default();
    let n = Names::from_env();
    match step.as_str() {
        "cleanup" => cleanup_s3(&n).await,
        "seed" => seed(&n).await,
        "load" => {
            let secs = env("DSE_K8S_LOAD_SECS").parse().expect("DSE_K8S_LOAD_SECS");
            tokio::task::spawn_blocking(move || load(&n, secs))
                .await
                .expect("load");
        }
        "check" => {
            let secs = env("DSE_K8S_CHECK_SECS")
                .parse()
                .expect("DSE_K8S_CHECK_SECS");
            check(&n, secs).await;
        }
        other => panic!("unknown DSE_K8S_E2E_STEP '{other}'"),
    }
}
