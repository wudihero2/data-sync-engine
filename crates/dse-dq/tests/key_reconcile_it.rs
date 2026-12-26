//! Live key reconcile with delete repair (`oracle-reconcile` chunk, docs/testing.md).
//!
//! A `batch_incr`-shaped `raw` table in a random `dse_it_kr_*` Doris database mirrors an Oracle
//! table in the run's random `DSE_IT_*` schema. Rows deleted in Oracle are soft-deleted in raw
//! (`__is_deleted = 1`, `__seq + 1`, `__mode = 'key_repair'`); every other row is unchanged; a
//! second run finds nothing. Afterwards `V$SQL` (as the `SELECT_CATALOG_ROLE` reader) gives the
//! per-statement load and `V$SQL_PLAN` proves the key SQL never touches the table: bounded ranges
//! are `INDEX RANGE SCAN`, never `FAST FULL SCAN`, and no statement has `TABLE ACCESS`.
//!
//! Gated behind `--features it`; `DSE_IT_REQUIRED=1` turns missing variables into failures.
//! Uses `DSE_ORACLE_{DSN,USER,PASSWORD,OWNER,OWNER_PASSWORD,DBA_USER,DBA_PASSWORD}` and
//! `DSE_DORIS_{MYSQL_HOST,MYSQL_PORT,USER,PASSWORD}`.

#![cfg(feature = "it")]

use async_trait::async_trait;
use dse_coord_local::{Local, SystemClock};
use dse_core::meta_columns::MetaColumnNames;
use dse_core::traits::SecretProvider;
use dse_core::{Error, Result};
use dse_dq::keyrecon::{
    DeleteStamp, DorisKeySide, KeyReconCursor, KeyReconLimits, KeyReconSpec,
    MAX_DORIS_STATEMENTS_PER_RUN, MAX_ORACLE_ROWS_PER_RUN, MAX_ORACLE_STATEMENTS_PER_RUN,
    OracleKeySide, run_key_reconcile,
};
use dse_dq::{DqColumn, DqColumnType, NormOptions, doris_pool_opts};
use dse_engine::{MemoryNotifier, WriteGate};
use dse_source_oracle::{OracleConfig, OracleConnector};
use mysql_async::Pool;
use mysql_async::prelude::Queryable;
use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

/// Rows in both tables: above `FANOUT * LEAF_KEYS`, so differing slice ranges are fingerprinted
/// again over bounded ranges (`INDEX_RS_ASC`) before the leaves are fetched.
const ROWS: i64 = 40_000;
const TABLE: &str = "KR_ORDERS";

struct MapSecrets(HashMap<String, String>);

#[async_trait]
impl SecretProvider for MapSecrets {
    async fn resolve(&self, reference: &str) -> Result<String> {
        self.0.get(reference).cloned().ok_or(Error::NotFound)
    }
}

#[derive(Clone)]
struct Env {
    dsn: String,
    user: String,
    password: String,
    owner: String,
    owner_password: String,
    dba_user: String,
    dba_password: String,
    doris_host: String,
    doris_port: u16,
    doris_user: String,
    doris_password: String,
}

fn load_env() -> Option<Env> {
    let required = std::env::var("DSE_IT_REQUIRED").ok().as_deref() == Some("1");
    let get = |name: &str| match std::env::var(name).ok().filter(|v| !v.is_empty()) {
        Some(v) => Some(v),
        None if required => panic!("DSE_IT_REQUIRED=1 but {name} is missing"),
        None => None,
    };
    Some(Env {
        dsn: get("DSE_ORACLE_DSN")?,
        user: get("DSE_ORACLE_USER")?,
        password: get("DSE_ORACLE_PASSWORD")?,
        owner: get("DSE_ORACLE_OWNER")?,
        owner_password: get("DSE_ORACLE_OWNER_PASSWORD")?,
        dba_user: get("DSE_ORACLE_DBA_USER")?,
        dba_password: get("DSE_ORACLE_DBA_PASSWORD")?,
        doris_host: get("DSE_DORIS_MYSQL_HOST")?,
        doris_port: std::env::var("DSE_DORIS_MYSQL_PORT")
            .ok()
            .filter(|v| !v.is_empty())
            .map_or(9030, |p| p.parse().expect("valid DSE_DORIS_MYSQL_PORT")),
        doris_user: get("DSE_DORIS_USER")?,
        doris_password: std::env::var("DSE_DORIS_PASSWORD").unwrap_or_default(),
    })
}

fn oracle_owner(env: &Env) -> oracle::Connection {
    oracle::Connection::connect(&env.owner, &env.owner_password, &env.dsn)
        .expect("connect as the fixture owner")
}

fn setup_oracle(env: &Env) {
    let conn = oracle_owner(env);
    let _ = conn.execute("DROP TABLE KR_ORDERS PURGE", &[]);
    conn.execute(
        "CREATE TABLE KR_ORDERS (ORDER_ID NUMBER(18) NOT NULL, AMOUNT NUMBER(18, 2), \
         NOTE VARCHAR2(64), CONSTRAINT PK_KR_ORDERS PRIMARY KEY (ORDER_ID))",
        &[],
    )
    .expect("create KR_ORDERS");
    conn.execute(
        "INSERT INTO KR_ORDERS (ORDER_ID, AMOUNT, NOTE) \
         SELECT LEVEL, LEVEL * 1.5, 'n' || LEVEL FROM DUAL CONNECT BY LEVEL <= :1",
        &[&ROWS],
    )
    .expect("seed KR_ORDERS");
    conn.commit().expect("commit seed");
    for grantee in [&env.user, &env.dba_user] {
        let g = format!("GRANT SELECT ON KR_ORDERS TO {grantee}");
        conn.execute(&g, &[]).expect(&g);
    }
    conn.execute(
        "BEGIN DBMS_STATS.GATHER_TABLE_STATS(USER, 'KR_ORDERS'); END;",
        &[],
    )
    .expect("gather stats");
}

/// The rows deleted in Oracle: three clusters (32 rows), so only a few level-1 ranges differ.
fn deleted_ids() -> Vec<i64> {
    let cluster = |from: i64, to: i64, step: usize| (from..to).step_by(step);
    cluster(5_000, 5_400, 37)
        .chain(cluster(21_000, 21_400, 41))
        .chain(cluster(33_000, 33_300, 29))
        .collect()
}

async fn setup_doris(pool: &Pool, db: &str, national_key: bool) {
    let key_type = if national_key {
        "VARCHAR(256)"
    } else {
        "BIGINT"
    };
    let mut c = pool.get_conn().await.expect("connect Doris");
    c.query_drop(format!("CREATE DATABASE `{db}`"))
        .await
        .expect("create db");
    c.query_drop(format!(
        "CREATE TABLE `{db}`.`kr_orders` ( \
            `ORDER_ID` {key_type} NOT NULL, \
            `AMOUNT` DECIMAL(18, 2) NULL, \
            `NOTE` VARCHAR(64) NULL, \
            `__src` VARCHAR(16) NOT NULL, \
            `__epoch` INT NOT NULL, \
            `__seq` LARGEINT NOT NULL, \
            `__op` CHAR(1) NULL, \
            `__mode` VARCHAR(16) NOT NULL, \
            `__job_id` BIGINT NOT NULL, \
            `__worker` VARCHAR(64) NOT NULL, \
            `__extracted_at` DATETIME(6) NOT NULL, \
            `__is_deleted` TINYINT NOT NULL DEFAULT \"0\", \
            `__deleted_at` DATETIME(6) NULL, \
            `__write_id` BIGINT NOT NULL, \
            `__written_at` DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6) \
         ) UNIQUE KEY (`ORDER_ID`) DISTRIBUTED BY HASH (`ORDER_ID`) BUCKETS 2 \
         PROPERTIES (\"replication_num\" = \"1\", \"enable_unique_key_merge_on_write\" = \"true\", \
            \"function_column.sequence_col\" = \"__seq\")"
    ))
    .await
    .expect("create raw table");
    if national_key {
        return;
    }
    c.query_drop(format!(
        "INSERT INTO `{db}`.`kr_orders` (`ORDER_ID`, `AMOUNT`, `NOTE`, `__src`, `__epoch`, `__seq`, \
            `__op`, `__mode`, `__job_id`, `__worker`, `__extracted_at`, `__is_deleted`, `__write_id`) \
         SELECT number + 1, (number + 1) * 1.5, CONCAT('n', number + 1), 'oracle', 1, \
            CAST(1000000 AS LARGEINT) + number, 'U', 'batch_incr', 1, 'w0', '2026-12-01 00:00:00', 0, number \
         FROM numbers(\"number\" = \"{ROWS}\")"
    ))
    .await
    .expect("seed raw");
}

/// (live rows, Σ seq of live rows, rows written by key_repair).
async fn raw_state(pool: &Pool, db: &str) -> (i64, String, i64) {
    let mut c = pool.get_conn().await.unwrap();
    let live: (i64, String) = c
        .query_first(format!(
            "SELECT COUNT(*), CAST(SUM(`__seq`) AS STRING) FROM `{db}`.`kr_orders` WHERE `__is_deleted` = 0"
        ))
        .await
        .unwrap()
        .unwrap();
    let repaired: i64 = c
        .query_first(format!(
            "SELECT COUNT(*) FROM `{db}`.`kr_orders` WHERE `__mode` = 'key_repair'"
        ))
        .await
        .unwrap()
        .unwrap();
    (live.0, live.1, repaired)
}

fn gate() -> WriteGate {
    let clock = Arc::new(SystemClock::default());
    let local = Arc::new(Local::new(clock.clone()));
    WriteGate::new(
        local.clone(),
        local,
        Arc::new(MemoryNotifier::new()),
        clock,
        4,
        Duration::from_secs(30),
    )
}

#[derive(Debug)]
struct VsqlRow {
    sql_id: String,
    child: i64,
    executions: i64,
    buffer_gets: i64,
    cpu_us: i64,
    parse_calls: i64,
    rows: i64,
    text: String,
    plan: Vec<String>,
}

/// `(executions, buffer_gets, cpu_us)` of the reader's session-init PL/SQL block (run once
/// per new pooled session and, unless the operation is read-only, at every release).
fn init_block_load(env: &Env) -> (i64, i64, i64) {
    let c = oracle::Connection::connect(&env.dba_user, &env.dba_password, &env.dsn)
        .expect("connect as the catalog reader");
    let row = c
        .query_row(
            "SELECT NVL(SUM(executions), 0), NVL(SUM(buffer_gets), 0), NVL(SUM(cpu_time), 0) \
               FROM v$sql WHERE parsing_schema_name = :1 AND command_type = 47 \
                AND sql_text LIKE :2",
            &[&env.user.to_uppercase(), &"%NLS_NUMERIC_CHARACTERS%"],
        )
        .expect("query V$SQL for the init block");
    (
        row.get(0).unwrap(),
        row.get(1).unwrap(),
        row.get(2).unwrap(),
    )
}

/// Key reconcile statements against the fixture table, with their plans.
fn vsql(env: &Env, table: &str) -> Vec<VsqlRow> {
    let c = oracle::Connection::connect(&env.dba_user, &env.dba_password, &env.dsn)
        .expect("connect as the catalog reader");
    let table_name = format!("\"{}\".\"{table}\"", env.owner.to_uppercase());
    let rows = c
        .query(
            "SELECT sql_id, child_number, executions, buffer_gets, cpu_time, parse_calls, \
                    rows_processed, SUBSTR(sql_text, 1, 400) \
               FROM v$sql WHERE parsing_schema_name = :1 AND command_type = 3 \
                AND DBMS_LOB.INSTR(sql_fulltext, :2) > 0 AND sql_text NOT LIKE :3 \
              ORDER BY sql_id, child_number",
            &[
                &env.user.to_uppercase(),
                &dse_source_oracle::binds::TextBind(&table_name),
                &"%/* OPT_DYN_SAMP */%",
            ],
        )
        .expect("query V$SQL");
    let mut out = Vec::new();
    for r in rows {
        let r = r.unwrap();
        let sql_id: String = r.get(0).unwrap();
        let child: i64 = r.get(1).unwrap();
        let plan = c
            .query(
                "SELECT operation || ' ' || NVL(options, '-') || ' ' || NVL(object_name, '-') \
                   FROM v$sql_plan WHERE sql_id = :1 AND child_number = :2 ORDER BY id",
                &[&sql_id, &child],
            )
            .expect("query V$SQL_PLAN")
            .map(|p| p.unwrap().get::<usize, String>(0).unwrap())
            .collect();
        out.push(VsqlRow {
            sql_id,
            child,
            executions: r.get(2).unwrap(),
            buffer_gets: r.get(3).unwrap(),
            cpu_us: r.get(4).unwrap(),
            parse_calls: r.get(5).unwrap(),
            rows: r.get(6).unwrap(),
            text: r.get::<usize, String>(7).unwrap().replace('\n', " "),
            plan,
        });
    }
    out
}

#[tokio::test]
async fn key_reconcile_soft_deletes_rows_deleted_in_oracle() {
    let Some(env) = load_env() else {
        eprintln!("skipping: Oracle/Doris environment not set");
        return;
    };
    let started = Instant::now();
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let db = format!("dse_it_kr_{}_{}", std::process::id(), nanos % 1_000_000_000);
    let pool = Pool::new(doris_pool_opts(
        env.doris_host.clone(),
        env.doris_port,
        env.doris_user.clone(),
        Some(env.doris_password.clone()),
    ));
    setup_oracle(&env);
    setup_doris(&pool, &db, false).await;

    let result = run(&env, &pool, &db).await;

    if let Ok(mut c) = pool.get_conn().await {
        let _ = c
            .query_drop(format!("DROP DATABASE IF EXISTS `{db}` FORCE"))
            .await;
    }
    let _ = oracle_owner(&env).execute("DROP TABLE KR_ORDERS PURGE", &[]);
    pool.disconnect().await.ok();
    result.unwrap();
    eprintln!("key_reconcile_it: {:.1} s", started.elapsed().as_secs_f64());
}

async fn run(env: &Env, pool: &Pool, db: &str) -> Result<()> {
    let spec = KeyReconSpec::new(
        "kr_orders",
        (&env.owner.to_uppercase(), TABLE),
        (db, "kr_orders"),
        vec![DqColumn::new("ORDER_ID", DqColumnType::Integer, false)],
        NormOptions::default(),
        MetaColumnNames::default(),
    )?;
    let cfg = OracleConfig::new("kr_it", &env.dsn, &env.user, "reader_pw", "Asia/Taipei");
    let secrets = MapSecrets(HashMap::from([(
        "reader_pw".to_string(),
        env.password.clone(),
    )]));
    // Pooled like the worker's source connector (sessions return to the pool).
    let connector = Arc::new(OracleConnector::new(cfg, Arc::new(secrets))?.with_pool(1)?);
    let source = OracleKeySide::new(connector, &spec);
    let raw = DorisKeySide::new(pool.clone(), &spec);
    let g = gate();
    let stamp = DeleteStamp {
        deleted_at_us: 1_766_000_000_000_000,
        job_id: 42,
        worker: "kr-it".into(),
        worker_no: 3,
    };
    let limits = KeyReconLimits {
        slices: 1,
        ..Default::default()
    };

    let (live0, seq0, _) = raw_state(pool, db).await;
    assert_eq!(live0, ROWS);

    let deleted = deleted_ids();
    {
        let conn = oracle_owner(env);
        for id in &deleted {
            conn.execute("DELETE FROM KR_ORDERS WHERE ORDER_ID = :1", &[id])
                .map_err(|e| Error::Backend(e.to_string()))?;
        }
        conn.commit().map_err(|e| Error::Backend(e.to_string()))?;
    }

    let t = Instant::now();
    let (rep, cur) = run_key_reconcile(
        &spec,
        &source,
        &raw,
        &g,
        &stamp,
        &limits,
        &KeyReconCursor::default(),
    )
    .await?;
    eprintln!(
        "run 1 ({:.2} s): {}",
        t.elapsed().as_secs_f64(),
        rep.summary()
    );
    let n = deleted.len() as u64;
    assert_eq!(rep.candidates, n, "{}", rep.summary());
    assert_eq!(rep.deleted, n, "{}", rep.summary());
    assert!(rep.guard.is_none() && rep.unresolved.is_empty() && rep.missing_in_raw == 0);
    assert!(
        rep.depth_reached >= 1,
        "40,000 keys drill down: {}",
        rep.summary()
    );
    assert!(rep.cycle_complete);
    assert!(rep.oracle_statements <= MAX_ORACLE_STATEMENTS_PER_RUN as u64);
    assert!(rep.oracle_rows <= MAX_ORACLE_ROWS_PER_RUN as u64);
    assert!(rep.doris_statements <= MAX_DORIS_STATEMENTS_PER_RUN as u64);

    // Raw: the deleted rows are soft-deleted with seq + 1; everything else is unchanged.
    let (live1, seq1, repaired) = raw_state(pool, db).await;
    assert_eq!(live1, ROWS - deleted.len() as i64);
    assert_eq!(repaired, deleted.len() as i64);
    let seq_deleted: i128 = deleted
        .iter()
        .map(|id| 1_000_000 + i128::from(*id - 1))
        .sum();
    assert_eq!(
        seq0.parse::<i128>().unwrap() - seq_deleted,
        seq1.parse::<i128>().unwrap(),
        "untouched rows keep their seq"
    );
    {
        let mut c = pool.get_conn().await.unwrap();
        let bad: i64 = c
            .query_first(format!(
                "SELECT COUNT(*) FROM `{db}`.`kr_orders` WHERE `__mode` = 'key_repair' AND NOT ( \
                   `__is_deleted` = 1 AND `__op` = 'D' AND `__seq` = CAST(1000000 AS LARGEINT) + `ORDER_ID` \
                   AND `__deleted_at` IS NOT NULL AND `__job_id` = 42 AND `__worker` = 'kr-it' \
                   AND `NOTE` = CONCAT('n', `ORDER_ID`))"
            ))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            bad, 0,
            "soft-deleted rows carry the repair stamp and keep their data"
        );
    }

    // A second run (a new cycle) finds nothing.
    let (rep2, _) = run_key_reconcile(&spec, &source, &raw, &g, &stamp, &limits, &cur).await?;
    eprintln!("run 2: {}", rep2.summary());
    assert_eq!(
        (rep2.candidates, rep2.deleted),
        (0, 0),
        "{}",
        rep2.summary()
    );
    assert!(rep2.is_clean(), "{}", rep2.summary());

    // V$SQL: per-statement load and plans of every key reconcile statement.
    let stmts = vsql(env, TABLE);
    let (init_execs, init_gets, init_cpu) = init_block_load(env);
    eprintln!(
        "session init block: {init_execs} executions, {init_gets} buffer gets, {init_cpu} cpu_us \
         for {} key statements",
        rep.oracle_statements + rep2.oracle_statements
    );
    // Read-only checkouts: the init block runs when the pooled session opens, not at every
    // release (rv-delrep #6; before: one execution per key statement plus one).
    assert!(init_execs <= 2, "init block ran {init_execs} times");
    eprintln!("| sql_id | child | execs | buffer_gets | cpu_us | parses | rows | plan | text |");
    for s in &stmts {
        eprintln!(
            "| {} | {} | {} | {} | {} | {} | {} | {} | {} |",
            s.sql_id,
            s.child,
            s.executions,
            s.buffer_gets,
            s.cpu_us,
            s.parse_calls,
            s.rows,
            s.plan.join(" > "),
            s.text.chars().take(160).collect::<String>()
        );
    }
    assert!(
        !stmts.is_empty(),
        "V$SQL shows the key reconcile statements"
    );
    let execs: i64 = stmts.iter().map(|s| s.executions).sum();
    assert_eq!(
        execs as u64,
        rep.oracle_statements + rep2.oracle_statements,
        "V$SQL executions match the engine's count"
    );
    let sql_ids: std::collections::HashSet<&str> =
        stmts.iter().map(|s| s.sql_id.as_str()).collect();
    assert!(
        sql_ids.len() <= 12,
        "fixed SQL shapes: {} SQL_IDs",
        sql_ids.len()
    );
    assert!(
        stmts
            .iter()
            .any(|s| s.text.contains("INDEX_RS_ASC") && s.text.contains("hash_sum")),
        "a bounded-range fingerprint ran: {stmts:?}"
    );
    for s in &stmts {
        assert!(
            !s.plan.iter().any(|p| p.starts_with("TABLE ACCESS")),
            "key SQL must be index-only: {s:?}"
        );
        let scan = |prefix: &str| s.plan.iter().any(|p| p.starts_with(prefix));
        if s.text.contains("INDEX_FFS") {
            // The slice-wide fingerprint (whole key space) reads the PK index once.
            continue;
        }
        assert!(
            !s.plan.iter().any(|p| p.contains("FULL SCAN")),
            "bounded key SQL never scans the whole index: {s:?}"
        );
        if s.text.contains(" IN (") {
            assert!(
                scan("INLIST ITERATOR") && (scan("INDEX UNIQUE SCAN") || scan("INDEX RANGE SCAN")),
                "PK confirmation probes the index per key: {s:?}"
            );
        } else {
            assert!(
                s.text.contains("INDEX_RS_ASC") && scan("INDEX RANGE SCAN"),
                "bounded range uses a range scan: {s:?}"
            );
        }
    }
    Ok(())
}

#[tokio::test]
async fn key_reconcile_nvarchar2_detects_only_real_deletes() {
    use dse_dq::keyrecon::{KeyRange, KeySourceSide, KeyVal};
    use dse_source_oracle::OracleColumnType;
    use dse_source_oracle::binds::NTextBind;

    let Some(env) = load_env() else { return };
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let db = format!(
        "dse_it_kr_n_{}_{}",
        std::process::id(),
        nanos % 1_000_000_000
    );
    let pool = Pool::new(doris_pool_opts(
        &env.doris_host,
        env.doris_port,
        &env.doris_user,
        Some(env.doris_password.clone()),
    ));
    setup_doris(&pool, &db, true).await;
    let result = tokio::spawn({
        let db = db.clone();
        let pool = pool.clone();
        let env = env.clone();
        async move {
            let keys = ["𠮷", "한국어", "Кириллица", "é", "中文"];
            {
                let owner = oracle_owner(&env);
                owner
                    .execute(
                        "CREATE TABLE KR_NATIONAL (ORDER_ID NVARCHAR2(64) PRIMARY KEY)",
                        &[],
                    )
                    .unwrap();
                owner
                    .execute(&format!("GRANT SELECT ON KR_NATIONAL TO {}", env.user), &[])
                    .unwrap();
                for key in keys {
                    owner
                        .execute("INSERT INTO KR_NATIONAL VALUES (:1)", &[&NTextBind(key)])
                        .unwrap();
                }
                owner.commit().unwrap();
                owner
                    .execute(
                        "BEGIN DBMS_STATS.GATHER_TABLE_STATS(USER, 'KR_NATIONAL'); END;",
                        &[],
                    )
                    .unwrap();
            }
            let mut conn = pool.get_conn().await.unwrap();
            for (idx, key) in keys.into_iter().enumerate() {
                conn.exec_drop(
                    format!(
                        "INSERT INTO `{db}`.`kr_orders` (`ORDER_ID`, `__src`, `__epoch`, `__seq`, \
                             `__mode`, `__job_id`, `__worker`, `__extracted_at`, `__write_id`) \
                         VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)"
                    ),
                    (
                        key,
                        "oracle",
                        1,
                        idx + 1,
                        "batch_incr",
                        1,
                        "w0",
                        "2026-12-01 00:00:00",
                        idx + 1,
                    ),
                )
                .await
                .unwrap();
            }
            let spec = KeyReconSpec::new(
                "kr_national",
                (&env.owner, "KR_NATIONAL"),
                (&db, "kr_orders"),
                vec![DqColumn::new(
                    "ORDER_ID",
                    DqColumnType::String { fixed_char: false },
                    false,
                )],
                NormOptions::default(),
                MetaColumnNames::defaults(),
            )
            .unwrap()
            .with_oracle_key_types(&[(
                "order_id".into(),
                OracleColumnType::NVarchar2 { char_len: 64 },
            )])
            .unwrap();
            let cfg = OracleConfig::new("kr_it", &env.dsn, &env.user, "reader_pw", "Asia/Taipei");
            let secrets = MapSecrets(HashMap::from([(
                "reader_pw".to_owned(),
                env.password.clone(),
            )]));
            let connector = Arc::new(
                OracleConnector::new(cfg, Arc::new(secrets))
                    .unwrap()
                    .with_pool(1)
                    .unwrap(),
            );
            let source = OracleKeySide::new(connector, &spec);
            let raw = DorisKeySide::new(pool.clone(), &spec);
            let g = gate();
            let stamp = DeleteStamp {
                deleted_at_us: 1_766_000_000_000_000,
                job_id: 42,
                worker: "kr-it".into(),
                worker_no: 3,
            };
            let limits = KeyReconLimits {
                slices: 1,
                ..Default::default()
            };
            let start = KeyReconCursor::default();
            let run = || run_key_reconcile(&spec, &source, &raw, &g, &stamp, &limits, &start);
            let (clean, _) = run().await.unwrap();
            assert!(
                clean.is_clean() && clean.candidates == 0 && clean.deleted == 0,
                "{}",
                clean.summary()
            );

            // Explicitly exercise bounded fingerprints and fetches as well as the leaf lookup.
            let range = KeyRange::new(Some(KeyVal::Str("é".into())), None);
            assert_eq!(source.fingerprints(&range, &[]).await.unwrap()[0].count, 5);
            assert_eq!(source.keys(&range, 2).await.unwrap().len(), 3);

            let deleted = ["𠮷", "é"];
            {
                let owner = oracle_owner(&env);
                for key in deleted {
                    owner
                        .execute(
                            "DELETE FROM KR_NATIONAL WHERE ORDER_ID = :1",
                            &[&NTextBind(key)],
                        )
                        .unwrap();
                }
                owner.commit().unwrap();
            }
            let retained = vec![KeyVal::Str("한국어".into())];
            let absent = vec![KeyVal::Str("𠮷".into())];
            assert_eq!(
                source.existing(&[retained.clone(), absent]).await.unwrap(),
                std::collections::HashSet::from([retained])
            );
            let (rep, _) = run().await.unwrap();
            assert_eq!(
                (rep.candidates, rep.deleted, rep.missing_in_raw),
                (2, 2, 0),
                "{}",
                rep.summary()
            );
            assert!(rep.oracle_statements <= MAX_ORACLE_STATEMENTS_PER_RUN as u64);
            assert!(rep.oracle_rows <= MAX_ORACLE_ROWS_PER_RUN as u64);
            assert!(rep.doris_statements <= MAX_DORIS_STATEMENTS_PER_RUN as u64);
            let mut actual: Vec<String> = conn
                .query(format!(
                    "SELECT ORDER_ID FROM `{db}`.`kr_orders` WHERE `__is_deleted` = 1"
                ))
                .await
                .unwrap();
            actual.sort();
            assert_eq!(actual, ["é", "𠮷"]);

            let stmts = vsql(&env, "KR_NATIONAL");
            assert_eq!(
                stmts.iter().map(|s| s.executions as u64).sum::<u64>(),
                clean.oracle_statements + rep.oracle_statements + 3,
            );
            assert!(
                stmts
                    .iter()
                    .any(|s| s.plan.iter().any(|p| p.starts_with("INDEX FAST FULL SCAN")))
            );
            assert!(
                stmts
                    .iter()
                    .any(|s| s.plan.iter().any(|p| p.starts_with("INDEX RANGE SCAN")))
            );
            assert!(
                stmts
                    .iter()
                    .any(|s| s.plan.iter().any(|p| p.starts_with("INDEX UNIQUE SCAN")))
            );
            for s in stmts {
                assert!(
                    !s.plan.iter().any(|p| p.starts_with("TABLE ACCESS")),
                    "{s:?}"
                );
            }
        }
    })
    .await;
    if let Ok(mut conn) = pool.get_conn().await {
        let _ = conn
            .query_drop(format!("DROP DATABASE IF EXISTS `{db}` FORCE"))
            .await;
    }
    let _ = oracle_owner(&env).execute("DROP TABLE KR_NATIONAL PURGE", &[]);
    pool.disconnect().await.unwrap();
    result.unwrap();
}
