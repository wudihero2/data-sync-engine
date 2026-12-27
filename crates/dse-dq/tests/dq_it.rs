//! End-to-end integration tests for `dse-dq` against live Oracle Free 23 and Apache Doris 4.1.5
//! (plus optional PostgreSQL `dq_result` verification when `DSE_PG_URL` is set).
//!
//! Gated behind `--features it`. When `DSE_IT_REQUIRED=1`, missing required Oracle or Doris
//! environment variables panic rather than skipping.
//!
//! Required environment variables:
//! - `DSE_ORACLE_DSN`            (e.g. `oracle:1521/FREEPDB1`)
//! - `DSE_ORACLE_USER`           (e.g. `DSE_IT_DQ_READER`, ALL_-only reader)
//! - `DSE_ORACLE_PASSWORD`
//! - `DSE_ORACLE_OWNER`          (e.g. `DSE_IT_DQ_MFG`, schema owner for test table DML)
//! - `DSE_ORACLE_OWNER_PASSWORD`
//! - `DSE_DORIS_MYSQL_HOST`      (e.g. `doris-fe` inside container, or `127.0.0.1` on host)
//! - `DSE_DORIS_MYSQL_PORT`      (optional, default `9030`)
//! - `DSE_DORIS_USER`            (e.g. `root`)
//! - `DSE_DORIS_PASSWORD`        (optional, default empty)
//! - `DSE_PG_URL`                (optional; if set, also verifies `PgDqResultSink`)

#![cfg(feature = "it")]

use async_trait::async_trait;
use dse_core::meta_columns::{MetaColumn, MetaColumnNames};
use dse_core::traits::{DqCheck, SecretProvider};
use dse_core::{Error, Result};
use dse_dq::{
    CdcPosition, CheckKind, DiffKind, DorisDqClient, DqColumn, DqColumnType, DqEngine, DqReport,
    DqResultSink, DqStatus, InMemoryDqResultSink, NormOptions, OracleDqClient, PgDqResultSink,
    StaticPositionProvider, StringTrimRule, TableDqSpec, doris_pool_opts,
};
use dse_source_oracle::OracleConfig;
use mysql_async::Pool;
use mysql_async::prelude::Queryable;
use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

static DB_COUNTER: AtomicU64 = AtomicU64::new(0);

struct MapSecrets(HashMap<String, String>);

#[async_trait]
impl SecretProvider for MapSecrets {
    async fn resolve(&self, reference: &str) -> Result<String> {
        self.0.get(reference).cloned().ok_or(Error::NotFound)
    }
}

#[derive(Clone)]
struct ItEnv {
    oracle_dsn: String,
    oracle_user: String,
    oracle_password: String,
    oracle_owner: String,
    oracle_owner_password: String,
    doris_host: String,
    doris_port: u16,
    doris_user: String,
    doris_password: String,
}

fn load_env() -> Option<ItEnv> {
    let required = std::env::var("DSE_IT_REQUIRED").ok().as_deref() == Some("1");
    let get_req = |name: &str| -> Option<String> {
        match std::env::var(name).ok().filter(|v| !v.is_empty()) {
            Some(v) => Some(v),
            None if required => panic!("DSE_IT_REQUIRED=1 but missing required env var {name}"),
            None => None,
        }
    };

    let oracle_dsn = get_req("DSE_ORACLE_DSN")?;
    let oracle_user = get_req("DSE_ORACLE_USER")?;
    let oracle_password = get_req("DSE_ORACLE_PASSWORD")?;
    let oracle_owner = get_req("DSE_ORACLE_OWNER")?;
    let oracle_owner_password = get_req("DSE_ORACLE_OWNER_PASSWORD")?;
    let doris_host = get_req("DSE_DORIS_MYSQL_HOST")?;
    let doris_user = get_req("DSE_DORIS_USER")?;
    let doris_port: u16 = std::env::var("DSE_DORIS_MYSQL_PORT")
        .ok()
        .filter(|v| !v.is_empty())
        .map(|s| s.parse().expect("valid DSE_DORIS_MYSQL_PORT"))
        .unwrap_or(9030);
    let doris_password = std::env::var("DSE_DORIS_PASSWORD").unwrap_or_default();

    Some(ItEnv {
        oracle_dsn,
        oracle_user,
        oracle_password,
        oracle_owner,
        oracle_owner_password,
        doris_host,
        doris_port,
        doris_user,
        doris_password,
    })
}

fn unique_doris_db() -> String {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let seq = DB_COUNTER.fetch_add(1, Ordering::Relaxed);
    format!(
        "dse_it_dq_{}_{}_{}",
        std::process::id(),
        nanos % 1_000_000_000,
        seq
    )
}

fn make_oracle_client(env: &ItEnv) -> OracleDqClient {
    let cfg = OracleConfig::new(
        "dq_it",
        &env.oracle_dsn,
        &env.oracle_user,
        "reader_pw",
        "Asia/Taipei",
    );
    let mut map = HashMap::new();
    map.insert("reader_pw".to_string(), env.oracle_password.clone());
    OracleDqClient::new(cfg, Arc::new(MapSecrets(map))).expect("valid OracleConfig")
}

fn connect_oracle_owner(env: &ItEnv) -> oracle::Connection {
    let conn = oracle::Connection::connect(
        &env.oracle_owner,
        &env.oracle_owner_password,
        &env.oracle_dsn,
    )
    .expect("connect to Oracle as DSE_IT_DQ owner");
    conn.execute("ALTER SESSION SET TIME_ZONE = 'Asia/Taipei'", &[])
        .expect("set Oracle session timezone");
    conn
}

async fn setup_doris_db(pool: &Pool, db: &str) {
    let mut conn = pool.get_conn().await.expect("connect to Doris FE");
    conn.query_drop(format!("CREATE DATABASE `{db}`"))
        .await
        .expect("create temporary dse_it_dq_ database");
    conn.query_drop("SET time_zone = '+00:00'")
        .await
        .expect("set Doris UTC timezone");

    conn.query_drop(format!(
        "CREATE TABLE `{db}`.`raw_lot_hist` ( \
            `LOT_ID` VARCHAR(64) NOT NULL, \
            `SEQ_NO` INT NOT NULL, \
            `QTY` DECIMAL(18, 4) NULL, \
            `STATUS` VARCHAR(16) NULL, \
            `NOTE` VARCHAR(64) NULL, \
            `UPDATED_AT` DATETIME(6) NULL, \
            `__serial_id` BIGINT NULL, \
            `__seq` LARGEINT NOT NULL, \
            `__is_deleted` TINYINT NOT NULL DEFAULT 0 \
         ) UNIQUE KEY (`LOT_ID`, `SEQ_NO`) \
         DISTRIBUTED BY HASH (`LOT_ID`) BUCKETS 4 \
         PROPERTIES ( \
            \"replication_num\" = \"1\", \
            \"enable_unique_key_merge_on_write\" = \"true\", \
            \"function_column.sequence_col\" = \"__seq\" \
         )"
    ))
    .await
    .expect("create Doris raw_lot_hist");

    conn.query_drop(format!(
        "CREATE TABLE `{db}`.`log_lot_hist` ( \
            `__serial_id` BIGINT NOT NULL, \
            `__op` CHAR(1) NOT NULL, \
            `__cdc_created_at` DATETIME(6) NOT NULL \
         ) DUPLICATE KEY (`__serial_id`, `__op`) \
         DISTRIBUTED BY HASH (`__serial_id`) BUCKETS 4 \
         PROPERTIES (\"replication_num\" = \"1\")"
    ))
    .await
    .expect("create Doris log_lot_hist");

    conn.query_drop(format!(
        "CREATE TABLE `{db}`.`raw_work_order` ( \
            `ORDER_ID` BIGINT NOT NULL, \
            `AMOUNT` DECIMAL(18, 2) NULL, \
            `dse_sid` BIGINT NULL COMMENT 'dse:meta=serial_id', \
            `dse_seq` LARGEINT NOT NULL COMMENT 'dse:meta=seq', \
            `dse_deleted` TINYINT NOT NULL DEFAULT 0 COMMENT 'dse:meta=is_deleted' \
         ) UNIQUE KEY (`ORDER_ID`) \
         DISTRIBUTED BY HASH (`ORDER_ID`) BUCKETS 4 \
         PROPERTIES ( \
            \"replication_num\" = \"1\", \
            \"enable_unique_key_merge_on_write\" = \"true\", \
            \"function_column.sequence_col\" = \"dse_seq\" \
         )"
    ))
    .await
    .expect("create Doris raw_work_order");
}

async fn drop_doris_db(pool: &Pool, db: &str) {
    if let Ok(mut conn) = pool.get_conn().await {
        let _ = conn
            .query_drop(format!("DROP DATABASE IF EXISTS `{db}` FORCE"))
            .await;
    }
}

fn drop_oracle_tables(env: &ItEnv) {
    let conn = connect_oracle_owner(env);
    for tbl in ["DQ_LOT_HIST_CDC", "DQ_LOT_HIST", "DQ_WORK_ORDER"] {
        let _ = conn.execute(&format!("DROP TABLE {tbl} PURGE"), &[]);
    }
}

fn setup_oracle_tables(env: &ItEnv) {
    drop_oracle_tables(env);
    let conn = connect_oracle_owner(env);
    for ddl in [
        "CREATE TABLE DQ_LOT_HIST ( \
            LOT_ID VARCHAR2(64) NOT NULL, \
            SEQ_NO NUMBER(10) NOT NULL, \
            QTY NUMBER(18, 4), \
            STATUS CHAR(8), \
            NOTE VARCHAR2(256), \
            UPDATED_AT TIMESTAMP(6), \
            CONSTRAINT PK_DQ_LOT_HIST PRIMARY KEY (LOT_ID, SEQ_NO) \
         )",
        "CREATE TABLE DQ_LOT_HIST_CDC ( \
            SERIAL_ID NUMBER(18) NOT NULL, \
            OP_TYPE CHAR(1) NOT NULL, \
            CDC_CREATED_AT TIMESTAMP(6) NOT NULL, \
            LOT_ID VARCHAR2(64), \
            SEQ_NO NUMBER(10), \
            QTY NUMBER(18, 4), \
            STATUS CHAR(8), \
            NOTE VARCHAR2(256), \
            UPDATED_AT TIMESTAMP(6) \
         )",
        "CREATE TABLE DQ_WORK_ORDER ( \
            ORDER_ID NUMBER(18) NOT NULL, \
            AMOUNT NUMBER(18, 2), \
            CONSTRAINT PK_DQ_WORK_ORDER PRIMARY KEY (ORDER_ID) \
         )",
    ] {
        conn.execute(ddl, &[]).expect(ddl);
    }
    for tbl in ["DQ_LOT_HIST", "DQ_LOT_HIST_CDC", "DQ_WORK_ORDER"] {
        let grant = format!("GRANT SELECT ON {tbl} TO {}", env.oracle_user);
        conn.execute(&grant, &[]).expect(&grant);
    }

    // Seed 5 rows in DQ_LOT_HIST (Asia/Taipei timestamps, CHAR(8) right-padded, NULL + non-NULL NOTE, decimals)
    let seed_rows = [
        (
            "LOT001",
            1,
            "12.3400",
            "OK",
            Some("alpha"),
            "2026-06-15 08:30:00.123456",
        ),
        (
            "LOT002",
            2,
            "0.5000",
            "HOLD",
            None,
            "2026-06-15 20:45:10.000000",
        ),
        (
            "LOT003",
            3,
            "-0.2500",
            "DONE",
            Some("gamma"),
            "2026-06-16 00:00:00.500000",
        ),
        (
            "LOT004",
            4,
            "0.0000",
            "NEW",
            None,
            "2026-06-16 12:15:30.000001",
        ),
        (
            "LOT005",
            5,
            "999.9900",
            "OK",
            Some("omega"),
            "2026-06-16 23:59:59.999999",
        ),
    ];
    for (idx, (lot, seq, qty, status, note, ts)) in seed_rows.iter().enumerate() {
        conn.execute(
            "INSERT INTO DQ_LOT_HIST (LOT_ID, SEQ_NO, QTY, STATUS, NOTE, UPDATED_AT) \
             VALUES (:1, :2, TO_NUMBER(:3), :4, :5, TO_TIMESTAMP(:6, 'YYYY-MM-DD HH24:MI:SS.FF6'))",
            &[lot, seq, qty, status, note, ts],
        )
        .expect("insert DQ_LOT_HIST");

        let serial = (idx as i64) + 1;
        conn.execute(
            "INSERT INTO DQ_LOT_HIST_CDC (SERIAL_ID, OP_TYPE, CDC_CREATED_AT, LOT_ID, SEQ_NO, QTY, STATUS, NOTE, UPDATED_AT) \
             VALUES (:1, 'I', TO_TIMESTAMP(:2, 'YYYY-MM-DD HH24:MI:SS.FF6'), :3, :4, TO_NUMBER(:5), :6, :7, TO_TIMESTAMP(:8, 'YYYY-MM-DD HH24:MI:SS.FF6'))",
            &[&serial, ts, lot, seq, qty, status, note, ts],
        )
        .expect("insert DQ_LOT_HIST_CDC");
    }

    // Seed 20 integer-PK rows in DQ_WORK_ORDER to exercise NumericRange segmentation
    for id in 1i64..=20 {
        let amt = format!("{}.50", id * 10);
        conn.execute(
            "INSERT INTO DQ_WORK_ORDER (ORDER_ID, AMOUNT) VALUES (:1, TO_NUMBER(:2))",
            &[&id, &amt],
        )
        .expect("insert DQ_WORK_ORDER");
    }
    conn.commit().expect("commit Oracle seed");
}

async fn seed_doris_matching(pool: &Pool, db: &str) {
    let mut conn = pool.get_conn().await.expect("connect Doris");
    conn.query_drop("SET time_zone = '+00:00'").await.unwrap();

    // Exact UTC equivalents of Asia/Taipei (+08:00) timestamps above!
    // Also includes:
    // - empty string '' for LOT004.NOTE (testing Oracle NULL == Doris '' normalisation)
    // - soft-deleted row LOT_DEL with __is_deleted = 1 (MUST be excluded from count & fingerprint)
    conn.query_drop(format!(
        "INSERT INTO `{db}`.`raw_lot_hist` \
         (`LOT_ID`, `SEQ_NO`, `QTY`, `STATUS`, `NOTE`, `UPDATED_AT`, `__serial_id`, `__seq`, `__is_deleted`) VALUES \
         ('LOT001', 1, 12.3400, 'OK', 'alpha', '2026-06-15 00:30:00.123456', 1, 1, 0), \
         ('LOT002', 2, 0.5000, 'HOLD', NULL, '2026-06-15 12:45:10.000000', 2, 2, 0), \
         ('LOT003', 3, -0.2500, 'DONE', 'gamma', '2026-06-15 16:00:00.500000', 3, 3, 0), \
         ('LOT004', 4, 0.0000, 'NEW', '', '2026-06-16 04:15:30.000001', 4, 4, 0), \
         ('LOT005', 5, 999.9900, 'OK', 'omega', '2026-06-16 15:59:59.999999', 5, 5, 0), \
         ('LOT_DEL', 9, 1.0000, 'DEL', 'gone', '2026-06-15 00:00:00.000000', 5, 5, 1)"
    ))
    .await
    .expect("seed Doris raw_lot_hist");

    // Seed Doris log_lot_hist WITH intentional duplicate of serial_id=1 to verify COUNT(DISTINCT)
    conn.query_drop(format!(
        "INSERT INTO `{db}`.`log_lot_hist` (`__serial_id`, `__op`, `__cdc_created_at`) VALUES \
         (1, 'I', '2026-06-15 00:30:00.123456'), \
         (1, 'I', '2026-06-15 00:30:00.123456'), \
         (2, 'I', '2026-06-15 12:45:10.000000'), \
         (3, 'I', '2026-06-15 16:00:00.500000'), \
         (4, 'I', '2026-06-16 04:15:30.000001'), \
         (5, 'I', '2026-06-16 15:59:59.999999')"
    ))
    .await
    .expect("seed Doris log_lot_hist");

    let mut wo_vals = Vec::new();
    for id in 1i64..=20 {
        wo_vals.push(format!("({id}, {}.50, {id}, {id}, 0)", id * 10));
    }
    conn.query_drop(format!(
        "INSERT INTO `{db}`.`raw_work_order` (`ORDER_ID`, `AMOUNT`, `dse_sid`, `dse_seq`, `dse_deleted`) VALUES {}",
        wo_vals.join(", ")
    ))
    .await
    .expect("seed Doris raw_work_order");
}

fn lot_hist_spec(owner: &str, doris_db: &str, max_diff_keys: usize) -> TableDqSpec {
    TableDqSpec {
        sync_table_id: Some(101),
        table_name: "mfg__dq_lot_hist".to_string(),
        oracle_owner: owner.to_string(),
        oracle_table: "DQ_LOT_HIST".to_string(),
        oracle_cdc_table: Some("DQ_LOT_HIST_CDC".to_string()),
        doris_raw_db: doris_db.to_string(),
        doris_raw_table: "raw_lot_hist".to_string(),
        doris_log_db: Some(doris_db.to_string()),
        doris_log_table: Some("log_lot_hist".to_string()),
        uk_columns: vec![
            DqColumn::new("LOT_ID", DqColumnType::String { fixed_char: false }, false),
            DqColumn::new("SEQ_NO", DqColumnType::Integer, false),
        ],
        value_columns: vec![
            DqColumn::new(
                "QTY",
                DqColumnType::Decimal {
                    precision: 18,
                    scale: 4,
                },
                true,
            ),
            DqColumn::new("STATUS", DqColumnType::String { fixed_char: true }, true),
            DqColumn::new("NOTE", DqColumnType::String { fixed_char: false }, true),
            DqColumn::new("UPDATED_AT", DqColumnType::DateTimeUtc { frac: 6 }, true),
        ],
        segment_count: 4,
        max_diff_keys,
        cdc_bucket_size: 100,
        cdc_window: None,
        norm_opts: NormOptions {
            varchar_trim: StringTrimRule::None,
            empty_string_is_null: true,
            float_scale: 6,
            source_timezone: "Asia/Taipei".to_string(),
        },
        meta_columns: MetaColumnNames::defaults(),
        capture_mode: dse_core::time_capture::CdcCaptureMode::Serial,
        time_cdc: None,
    }
}

fn work_order_meta() -> MetaColumnNames {
    MetaColumnNames::with_overrides([
        (MetaColumn::SerialId, "dse_sid"),
        (MetaColumn::Seq, "dse_seq"),
        (MetaColumn::IsDeleted, "dse_deleted"),
        (MetaColumn::Op, "dse_op"),
    ])
    .unwrap()
}

fn work_order_spec(owner: &str, doris_db: &str) -> TableDqSpec {
    TableDqSpec {
        sync_table_id: Some(102),
        table_name: "mfg__dq_work_order".to_string(),
        oracle_owner: owner.to_string(),
        oracle_table: "DQ_WORK_ORDER".to_string(),
        oracle_cdc_table: None,
        doris_raw_db: doris_db.to_string(),
        doris_raw_table: "raw_work_order".to_string(),
        doris_log_db: None,
        doris_log_table: None,
        uk_columns: vec![DqColumn::new("ORDER_ID", DqColumnType::Integer, false)],
        value_columns: vec![DqColumn::new(
            "AMOUNT",
            DqColumnType::Decimal {
                precision: 18,
                scale: 2,
            },
            true,
        )],
        segment_count: 4,
        max_diff_keys: 100,
        cdc_bucket_size: 100,
        cdc_window: None,
        norm_opts: NormOptions::default(),
        meta_columns: work_order_meta(),
        capture_mode: dse_core::time_capture::CdcCaptureMode::Serial,
        time_cdc: None,
    }
}

#[tokio::test]
async fn dq_identical_data_passes_all_three_checks_and_numeric_range_segmentation() {
    let Some(env) = load_env() else { return };
    let db = unique_doris_db();
    let pool = Pool::new(doris_pool_opts(
        &env.doris_host,
        env.doris_port,
        &env.doris_user,
        Some(env.doris_password.clone()),
    ));
    setup_doris_db(&pool, &db).await;

    let res = tokio::spawn({
        let env = env.clone();
        let pool = pool.clone();
        let db = db.clone();
        async move {
            setup_oracle_tables(&env);
            seed_doris_matching(&pool, &db).await;

            let ora = make_oracle_client(&env);
            let dor = DorisDqClient::new(pool.clone());
            let sink = Arc::new(InMemoryDqResultSink::new());
            let engine = DqEngine::new(
                ora,
                dor,
                vec![
                    lot_hist_spec(&env.oracle_owner, &db, 100),
                    work_order_spec(&env.oracle_owner, &db),
                ],
                sink.clone(),
            );

            // 1. source_vs_raw_count via DqCheck trait
            let count_check = engine.as_check(CheckKind::SourceVsRawCount);
            let count_val = count_check.check("mfg__dq_lot_hist").await.unwrap();
            let count_rep: DqReport = serde_json::from_value(count_val).unwrap();
            assert_eq!(count_rep.status, DqStatus::Pass);
            assert_eq!(count_rep.summary["oracle_count"], 5);
            assert_eq!(count_rep.summary["raw_count"], 5);

            // 2. source_vs_raw_fingerprint (composite UK hash buckets + TZ + CHAR + NULL/'' alignment)
            let fp_check = engine.as_check(CheckKind::SourceVsRawFingerprint);
            let fp_val = fp_check.check("mfg__dq_lot_hist").await.unwrap();
            let fp_rep: DqReport = serde_json::from_value(fp_val).unwrap();
            assert_eq!(
                fp_rep.status,
                DqStatus::Pass,
                "expected identical data to pass fingerprint check: {}",
                fp_rep.summary
            );

            // 3. source_vs_raw_fingerprint on single integer UK (NumericRange via Oracle planner + dse-core chunking)
            let wo_val = fp_check.check("mfg__dq_work_order").await.unwrap();
            let wo_rep: DqReport = serde_json::from_value(wo_val).unwrap();
            assert_eq!(
                wo_rep.status,
                DqStatus::Pass,
                "expected work_order numeric-range fingerprint to pass: {}",
                wo_rep.summary
            );

            // 4. cdc_vs_log (with intentional duplicate in Doris log)
            let cdc_check = engine.as_check(CheckKind::CdcVsLog);
            let cdc_val = cdc_check.check("mfg__dq_lot_hist").await.unwrap();
            let cdc_rep: DqReport = serde_json::from_value(cdc_val).unwrap();
            assert_eq!(
                cdc_rep.status,
                DqStatus::Pass,
                "expected cdc_vs_log to pass with duplicate in log: {}",
                cdc_rep.summary
            );

            // Sink recorded all 4 reports
            let recent = sink.list_recent(None, 10).await.unwrap();
            assert_eq!(recent.len(), 4);
        }
    })
    .await;

    drop_oracle_tables(&env);
    drop_doris_db(&pool, &db).await;
    let _ = pool.disconnect().await;
    res.unwrap();
}

#[tokio::test]
async fn dq_detects_changed_value_missing_row_and_extra_row_exactly() {
    let Some(env) = load_env() else { return };
    let db = unique_doris_db();
    let pool = Pool::new(doris_pool_opts(
        &env.doris_host,
        env.doris_port,
        &env.doris_user,
        Some(env.doris_password.clone()),
    ));
    setup_doris_db(&pool, &db).await;

    let res = tokio::spawn({
        let env = env.clone();
        let pool = pool.clone();
        let db = db.clone();
        async move {
            setup_oracle_tables(&env);
            seed_doris_matching(&pool, &db).await;

            // Inject 3 exact discrepancies in Doris raw:
            // 1. Changed value on (LOT002, 2): QTY 0.5000 -> 9.9900
            // 2. Missing row (LOT003, 3): soft-deleted in raw (__is_deleted = 1)
            // 3. Extra row (LOT999, 99): inserted in raw only
            let mut conn = pool.get_conn().await.unwrap();
            conn.query_drop(format!(
                "INSERT INTO `{db}`.`raw_lot_hist` \
                 (`LOT_ID`, `SEQ_NO`, `QTY`, `STATUS`, `NOTE`, `UPDATED_AT`, `__serial_id`, `__seq`, `__is_deleted`) VALUES \
                 ('LOT002', 2, 9.9900, 'HOLD', NULL, '2026-06-15 12:45:10.000000', 5, 10, 0), \
                 ('LOT003', 3, -0.2500, 'DONE', 'gamma', '2026-06-15 16:00:00.500000', 5, 10, 1), \
                 ('LOT999', 99, 1.2300, 'EXTRA', 'phantom', '2026-06-15 00:00:00.000000', 5, 10, 0)"
            ))
            .await
            .expect("inject 3 diffs into Doris raw");

            let ora = make_oracle_client(&env);
            let dor = DorisDqClient::new(pool.clone());
            let sink = Arc::new(InMemoryDqResultSink::new());
            let engine = DqEngine::new(
                ora,
                dor,
                vec![lot_hist_spec(&env.oracle_owner, &db, 100)],
                sink.clone(),
            );

            let fp_rep = engine
                .run_source_vs_raw_fingerprint("mfg__dq_lot_hist")
                .await
                .unwrap();
            assert_eq!(fp_rep.status, DqStatus::Diff);

            let dd = &fp_rep.summary["drill_down"];
            assert_eq!(dd["missing_in_raw"], 1);
            assert_eq!(dd["extra_in_raw"], 1);
            assert_eq!(dd["value_diffs"], 1);
            assert_eq!(dd["total_diff_keys"], 3);
            assert_eq!(dd["truncated"], false);

            let diffs: Vec<dse_dq::RowDiff> =
                serde_json::from_value(dd["diffs"].clone()).unwrap();
            assert_eq!(diffs.len(), 3);

            let val_diff = diffs.iter().find(|d| d.kind == DiffKind::ValueDiff).unwrap();
            assert_eq!(val_diff.key, vec!["VLOT002", "V2"]);
            assert_eq!(val_diff.columns.len(), 1);
            assert_eq!(val_diff.columns[0].column, "QTY");
            assert_eq!(val_diff.columns[0].oracle, "V0.5000");
            assert_eq!(val_diff.columns[0].doris, "V9.9900");

            let missing = diffs
                .iter()
                .find(|d| d.kind == DiffKind::MissingInRaw)
                .unwrap();
            assert_eq!(missing.key, vec!["VLOT003", "V3"]);

            let extra = diffs
                .iter()
                .find(|d| d.kind == DiffKind::ExtraInRaw)
                .unwrap();
            assert_eq!(extra.key, vec!["VLOT999", "V99"]);
        }
    })
    .await;

    drop_oracle_tables(&env);
    drop_doris_db(&pool, &db).await;
    let _ = pool.disconnect().await;
    res.unwrap();
}

#[tokio::test]
async fn dq_classifies_unapplied_cdc_tail_as_lag_across_all_three_checks() {
    let Some(env) = load_env() else { return };
    let db = unique_doris_db();
    let pool = Pool::new(doris_pool_opts(
        &env.doris_host,
        env.doris_port,
        &env.doris_user,
        Some(env.doris_password.clone()),
    ));
    setup_doris_db(&pool, &db).await;

    let res = tokio::spawn({
        let env = env.clone();
        let pool = pool.clone();
        let db = db.clone();
        async move {
            setup_oracle_tables(&env);
            seed_doris_matching(&pool, &db).await;

            // Insert a brand-new row in Oracle source + Oracle CDC at SERIAL_ID=250
            // (not yet ingested into Doris log or applied to Doris raw; hw = 5).
            let conn = connect_oracle_owner(&env);
            conn.execute(
                "INSERT INTO DQ_LOT_HIST (LOT_ID, SEQ_NO, QTY, STATUS, NOTE, UPDATED_AT) \
                 VALUES ('LOT100', 100, 42.0000, 'NEW', 'in_flight', TO_TIMESTAMP('2026-06-17 08:00:00.000000', 'YYYY-MM-DD HH24:MI:SS.FF6'))",
                &[],
            )
            .expect("insert lagging source row");
            conn.execute(
                "INSERT INTO DQ_LOT_HIST_CDC (SERIAL_ID, OP_TYPE, CDC_CREATED_AT, LOT_ID, SEQ_NO, QTY, STATUS, NOTE, UPDATED_AT) \
                 VALUES (250, 'I', TO_TIMESTAMP('2026-06-17 08:00:00.000000', 'YYYY-MM-DD HH24:MI:SS.FF6'), \
                         'LOT100', 100, 42.0000, 'NEW', 'in_flight', TO_TIMESTAMP('2026-06-17 08:00:00.000000', 'YYYY-MM-DD HH24:MI:SS.FF6'))",
                &[],
            )
            .expect("insert lagging CDC row");
            conn.commit().unwrap();

            let ora = make_oracle_client(&env);
            let dor = DorisDqClient::new(pool.clone());
            let sink = Arc::new(InMemoryDqResultSink::new());
            let pos_provider = Arc::new(StaticPositionProvider::new().with_position(
                "mfg__dq_lot_hist",
                CdcPosition {
                    oracle_max_serial: Some(250),
                    log_hw_serial: Some(5),
                    applied_hw_serial: Some(5),
                    open_holes: vec![],
                    open_holes_truncated: false,
                    ..CdcPosition::default()
                },
            ));
            let engine = DqEngine::new(
                ora,
                dor,
                vec![lot_hist_spec(&env.oracle_owner, &db, 100)],
                sink.clone(),
            )
            .with_position_provider(pos_provider);

            // 1. source_vs_raw_count -> LAG (not diff!)
            let cnt = engine
                .run_source_vs_raw_count("mfg__dq_lot_hist")
                .await
                .unwrap();
            assert_eq!(cnt.status, DqStatus::Lag, "count lag: {}", cnt.summary);

            // 2. source_vs_raw_fingerprint -> LAG (key LOT100/100 is in unapplied CDC range > 5)
            let fp = engine
                .run_source_vs_raw_fingerprint("mfg__dq_lot_hist")
                .await
                .unwrap();
            assert_eq!(fp.status, DqStatus::Lag, "fingerprint lag: {}", fp.summary);
            assert_eq!(fp.summary["lag_breakdown"]["lag_explained_keys"], 1);
            assert_eq!(fp.summary["lag_breakdown"]["unexplained_diff_keys"], 0);

            // 3. cdc_vs_log -> LAG (mismatch is strictly in bucket 2 [200..299] > log_hw=5)
            let cdc = engine.run_cdc_vs_log("mfg__dq_lot_hist").await.unwrap();
            assert_eq!(cdc.status, DqStatus::Lag, "cdc_vs_log lag: {}", cdc.summary);
        }
    })
    .await;

    drop_oracle_tables(&env);
    drop_doris_db(&pool, &db).await;
    let _ = pool.disconnect().await;
    res.unwrap();
}

#[tokio::test]
async fn pg_dq_result_sink_roundtrip_when_pg_url_is_configured() {
    let Ok(pg_url) = std::env::var("DSE_PG_URL") else {
        return;
    };
    if pg_url.trim().is_empty() {
        return;
    }

    let admin = sqlx::PgPool::connect(&pg_url)
        .await
        .expect("connect to PG for dq_result test");
    let schema = format!(
        "dse_it_dq_{}_{}",
        std::process::id(),
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos()
            % 1_000_000_000
    );
    sqlx::query(&format!("CREATE SCHEMA \"{schema}\""))
        .execute(&admin)
        .await
        .expect("create temp PG schema");

    let opts = admin
        .connect_options()
        .as_ref()
        .clone()
        .options([("search_path", schema.as_str())]);
    let pool = sqlx::postgres::PgPoolOptions::new()
        .max_connections(2)
        .connect_with(opts)
        .await
        .expect("connect scoped PG pool");

    let sink = PgDqResultSink::new(pool.clone())
        .await
        .expect("migrate dq_result");
    let run = tokio::spawn(async move {
        let report = DqReport {
            id: None,
            sync_table_id: Some(77),
            table: "mfg__lot_hist".to_string(),
            check_kind: CheckKind::SourceVsRawFingerprint,
            ran_at: chrono::Utc::now(),
            status: DqStatus::Pass,
            at_position: Some("oracle_max=10,applied_hw=10".to_string()),
            summary: serde_json::json!({"table": "mfg__lot_hist", "oracle_total_rows": 5}),
            detail_ref: None,
        };
        let id = sink.record(&report).await.expect("insert dq_result");
        assert!(id > 0);
        let rows = sink.list_recent(Some(77), 5).await.expect("list dq_result");
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].id, Some(id));
        assert_eq!(rows[0].status, DqStatus::Pass);
        assert_eq!(rows[0].check_kind, CheckKind::SourceVsRawFingerprint);
        assert_eq!(rows[0].table, "mfg__lot_hist");
    })
    .await;

    pool.close().await;
    let _ = sqlx::query(&format!("DROP SCHEMA IF EXISTS \"{schema}\" CASCADE"))
        .execute(&admin)
        .await;
    admin.close().await;
    run.unwrap();
}

#[tokio::test]
async fn doris_dq_queries_succeed_with_non_default_meta_column_names() {
    let required = std::env::var("DSE_IT_REQUIRED").as_deref() == Ok("1");
    let Ok(host) = std::env::var("DSE_DORIS_MYSQL_HOST") else {
        assert!(!required, "DSE_DORIS_MYSQL_HOST is required");
        return;
    };
    let port: u16 = std::env::var("DSE_DORIS_MYSQL_PORT")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(9030);
    let user = std::env::var("DSE_DORIS_USER").unwrap_or_else(|_| "root".into());
    let pass = std::env::var("DSE_DORIS_PASSWORD").unwrap_or_default();

    let pool = Pool::new(doris_pool_opts(&host, port, &user, Some(pass)));
    if pool.get_conn().await.is_err() {
        if required {
            panic!("Doris unreachable at {host}:{port} while DSE_IT_REQUIRED=1");
        }
        eprintln!("skipping doris non-default meta DQ test: Doris unreachable");
        return;
    }

    let db = unique_doris_db();
    let meta = MetaColumnNames::with_overrides([
        (MetaColumn::SerialId, "custom_sid"),
        (MetaColumn::Op, "custom_op"),
        (MetaColumn::Seq, "custom_seq"),
        (MetaColumn::IsDeleted, "custom_deleted"),
        (MetaColumn::CdcCreatedAt, "custom_cdc_ts"),
    ])
    .unwrap();

    let run = tokio::spawn({
        let pool = pool.clone();
        let db = db.clone();
        let meta = meta.clone();
        async move {
            let mut conn = pool.get_conn().await.unwrap();
            conn.query_drop(format!("CREATE DATABASE `{db}`"))
                .await
                .unwrap();
            conn.query_drop("SET time_zone = '+00:00'").await.unwrap();
            conn.query_drop(format!(
                "CREATE TABLE `{db}`.`raw_custom` ( \
                    `ID` BIGINT NOT NULL, \
                    `VAL` VARCHAR(32) NULL, \
                    `custom_sid` BIGINT NULL COMMENT 'dse:meta=serial_id', \
                    `custom_seq` LARGEINT NOT NULL COMMENT 'dse:meta=seq', \
                    `custom_deleted` TINYINT NOT NULL DEFAULT 0 COMMENT 'dse:meta=is_deleted' \
                 ) UNIQUE KEY (`ID`) \
                 DISTRIBUTED BY HASH (`ID`) BUCKETS 2 \
                 PROPERTIES ( \
                    \"replication_num\" = \"1\", \
                    \"enable_unique_key_merge_on_write\" = \"true\", \
                    \"function_column.sequence_col\" = \"custom_seq\" \
                 )"
            ))
            .await
            .unwrap();
            conn.query_drop(format!(
                "CREATE TABLE `{db}`.`log_custom` ( \
                    `custom_sid` BIGINT NOT NULL COMMENT 'dse:meta=serial_id', \
                    `custom_op` CHAR(1) NOT NULL COMMENT 'dse:meta=op', \
                    `custom_cdc_ts` DATETIME(6) NOT NULL COMMENT 'dse:meta=cdc_created_at' \
                 ) DUPLICATE KEY (`custom_sid`, `custom_op`) \
                 DISTRIBUTED BY HASH (`custom_sid`) BUCKETS 2 \
                 PROPERTIES (\"replication_num\" = \"1\")"
            ))
            .await
            .unwrap();

            conn.query_drop(format!(
                "INSERT INTO `{db}`.`raw_custom` (`ID`, `VAL`, `custom_sid`, `custom_seq`, `custom_deleted`) VALUES \
                 (1, 'alpha', 10, 10, 0), \
                 (2, 'beta', 20, 20, 0), \
                 (3, 'gone', 30, 30, 1)"
            ))
            .await
            .unwrap();
            conn.query_drop(format!(
                "INSERT INTO `{db}`.`log_custom` (`custom_sid`, `custom_op`, `custom_cdc_ts`) VALUES \
                 (10, 'I', '2026-12-18 01:00:00'), \
                 (10, 'I', '2026-12-18 01:00:00'), \
                 (20, 'U', '2026-12-18 01:01:00'), \
                 (30, 'D', '2026-12-18 01:02:00')"
            ))
            .await
            .unwrap();

            let spec = TableDqSpec {
                sync_table_id: Some(501),
                table_name: "mfg__custom".into(),
                oracle_owner: "MFGA".into(),
                oracle_table: "CUSTOM".into(),
                oracle_cdc_table: Some("CUSTOM_CDC".into()),
                doris_raw_db: db.clone(),
                doris_raw_table: "raw_custom".into(),
                doris_log_db: Some(db.clone()),
                doris_log_table: Some("log_custom".into()),
                uk_columns: vec![DqColumn::new("ID", DqColumnType::Integer, false)],
                value_columns: vec![DqColumn::new(
                    "VAL",
                    DqColumnType::String { fixed_char: false },
                    true,
                )],
                segment_count: 2,
                max_diff_keys: 50,
                cdc_bucket_size: 100,
                cdc_window: None,
                norm_opts: NormOptions::default(),
                meta_columns: meta,
                capture_mode: dse_core::time_capture::CdcCaptureMode::Serial,
                time_cdc: None,
            };

            let doris = DorisDqClient::new(pool.clone());
            assert_eq!(doris.raw_count(&spec).await.unwrap(), 2);
            assert_eq!(doris.raw_max_serial(&spec).await.unwrap(), Some(30));
            assert_eq!(doris.log_max_serial(&spec).await.unwrap(), Some(30));

            let plan = dse_dq::sqlgen::SegmentPlan::hash_buckets(2).unwrap();
            let fps = doris.segment_fingerprints(&spec, &plan).await.unwrap();
            let total_rows: u64 = fps.iter().map(|f| f.row_count).sum();
            assert_eq!(total_rows, 2);

            let mut fetched = 0usize;
            for fp in &fps {
                fetched += doris
                    .fetch_segment_rows(&spec, &plan, fp.segment_id)
                    .await
                    .unwrap()
                    .len();
            }
            assert_eq!(fetched, 2);

            let buckets = doris.log_cdc_buckets(&spec, 1, 100).await.unwrap();
            assert_eq!(buckets.len(), 3);
            assert!(buckets.iter().all(|b| b.distinct_count == 1));
        }
    })
    .await;

    drop_doris_db(&pool, &db).await;
    let _ = pool.disconnect().await;
    run.unwrap();
}

#[tokio::test]
async fn dq_time_capture_cdc_vs_log_live_settled_pending_diff_and_truncation() {
    let Some(env) = load_env() else { return };
    let db = unique_doris_db();
    let pool = Pool::new(doris_pool_opts(
        &env.doris_host,
        env.doris_port,
        &env.doris_user,
        (!env.doris_password.is_empty()).then(|| env.doris_password.clone()),
    ));

    // Native Asia/Taipei minute buckets:
    //   m0 = 2026-12-23 09:00:00 (settled)  -> UTC 2026-12-23 01:00:00
    //   m1 = 2026-12-23 09:01:00 (settled)  -> UTC 2026-12-23 01:01:00
    //   m2 = 2026-12-23 09:02:00 (unsettled)-> UTC 2026-12-23 01:02:00
    let m0_local = chrono::NaiveDate::from_ymd_opt(2026, 12, 23)
        .unwrap()
        .and_hms_opt(9, 0, 0)
        .unwrap();
    let m0_us = m0_local.and_utc().timestamp_micros();
    let m1_us = m0_us + 60_000_000;
    let m2_us = m0_us + 120_000_000;
    let hw_us = m2_us + 30_000_000;

    // 1. Setup Oracle queue table (no SERIAL_ID) and insert rows across 3 minute buckets.
    let env_ora = env.clone();
    let ora_rows: Vec<(String, i64, i64)> = tokio::task::spawn_blocking(move || {
        let conn = oracle::Connection::connect(
            &env_ora.oracle_owner,
            &env_ora.oracle_owner_password,
            &env_ora.oracle_dsn,
        )
        .expect("oracle owner connect");
        let _ = conn.execute("DROP TABLE DQ_TIME_CDC PURGE", &[]);
        conn.execute(
            "CREATE TABLE DQ_TIME_CDC (
                CDC_CREATED_AT TIMESTAMP(6) NOT NULL,
                OP_TYPE CHAR(1) NOT NULL,
                ID NUMBER(18) NOT NULL
            )",
            &[],
        )
        .expect("create DQ_TIME_CDC");
        conn.execute(
            "CREATE INDEX IDX_DQ_TIME_CDC_TS ON DQ_TIME_CDC (CDC_CREATED_AT)",
            &[],
        )
        .expect("create index");
        let grant = format!("GRANT SELECT ON DQ_TIME_CDC TO {}", env_ora.oracle_user);
        conn.execute(&grant, &[]).expect("grant select");

        let seed = [
            (1i64, m0_local + chrono::Duration::seconds(5)),
            (2i64, m0_local + chrono::Duration::seconds(20)),
            (3i64, m0_local + chrono::Duration::seconds(45)),
            (4i64, m0_local + chrono::Duration::seconds(70)),
            (5i64, m0_local + chrono::Duration::seconds(95)),
            (6i64, m0_local + chrono::Duration::seconds(125)),
            (7i64, m0_local + chrono::Duration::seconds(140)),
        ];
        for (id, ts) in seed {
            conn.execute(
                "INSERT INTO DQ_TIME_CDC (CDC_CREATED_AT, OP_TYPE, ID) VALUES (:1, 'I', :2)",
                &[&ts, &id],
            )
            .expect("insert seed row");
        }
        conn.commit().expect("commit seed");

        let mut out = Vec::new();
        let rows = conn
            .query(
                "SELECT ROWIDTOCHAR(ROWID), ID FROM DQ_TIME_CDC ORDER BY ID",
                &[],
            )
            .expect("select rowids");
        for r in rows {
            let r = r.expect("row");
            let rid: String = r.get(0).expect("rowid");
            let id: i64 = r.get(1).expect("id");
            let bkt = if id <= 3 {
                m0_us
            } else if id <= 5 {
                m1_us
            } else {
                m2_us
            };
            out.push((rid, id, bkt));
        }
        out
    })
    .await
    .expect("oracle setup");

    let run = tokio::spawn({
        let pool = pool.clone();
        let db = db.clone();
        let env = env.clone();
        async move {
            let mut conn = pool.get_conn().await.expect("doris conn");
            conn.query_drop(format!("CREATE DATABASE `{db}`"))
                .await
                .expect("create db");
            conn.query_drop(format!(
                "CREATE TABLE `{db}`.`log_time_orders` (
                    `__cdc_date` DATE NOT NULL,
                    `__cdc_created_at` DATETIME(6) NOT NULL,
                    `__cdc_rowid` VARCHAR(32) NOT NULL,
                    `__op` VARCHAR(2) NOT NULL,
                    `__epoch` INT NOT NULL,
                    `ID` BIGINT NOT NULL
                ) DUPLICATE KEY(`__cdc_date`, `__cdc_created_at`)
                DISTRIBUTED BY HASH(`ID`) BUCKETS 1
                PROPERTIES ('replication_num' = '1')"
            ))
            .await
            .expect("create log table");

            // Insert all rows for settled buckets m0 (plus 1 duplicate rowid to test DISTINCT)
            // and m1, and only 1 of 2 rows for unsettled bucket m2.
            let insert_row = |rid: &str, id: i64, utc_ts: &str| -> String {
                format!(
                    "INSERT INTO `{db}`.`log_time_orders` \
                     (`__cdc_date`, `__cdc_created_at`, `__cdc_rowid`, `__op`, `__epoch`, `ID`) \
                     VALUES ('2026-12-23', '{utc_ts}', '{rid}', 'I', 1, {id})"
                )
            };
            let utc_for = |id: i64| match id {
                1 => "2026-12-23 01:00:05.000000",
                2 => "2026-12-23 01:00:20.000000",
                3 => "2026-12-23 01:00:45.000000",
                4 => "2026-12-23 01:01:10.000000",
                5 => "2026-12-23 01:01:35.000000",
                6 => "2026-12-23 01:02:05.000000",
                _ => "2026-12-23 01:02:20.000000",
            };
            for (rid, id, _) in &ora_rows {
                if *id == 7 {
                    continue; // omit one row in unsettled bucket m2
                }
                conn.query_drop(insert_row(rid, *id, utc_for(*id)))
                    .await
                    .expect("insert log row");
            }
            // Duplicate of row 1 in settled bucket m0: COUNT(DISTINCT __cdc_rowid) must ignore it.
            conn.query_drop(insert_row(&ora_rows[0].0, 1, utc_for(1)))
                .await
                .expect("insert dup log row");

            let base_spec = TableDqSpec {
                sync_table_id: Some(701),
                table_name: "mfg__dq_time_orders".into(),
                oracle_owner: env.oracle_owner.clone(),
                oracle_table: "DQ_TIME_CDC".into(),
                oracle_cdc_table: Some("DQ_TIME_CDC".into()),
                doris_raw_db: db.clone(),
                doris_raw_table: "log_time_orders".into(),
                doris_log_db: Some(db.clone()),
                doris_log_table: Some("log_time_orders".into()),
                uk_columns: vec![DqColumn::new("ID", DqColumnType::Integer, false)],
                value_columns: vec![],
                segment_count: 1,
                max_diff_keys: 100,
                cdc_bucket_size: 100,
                cdc_window: None,
                norm_opts: NormOptions {
                    source_timezone: "Asia/Taipei".into(),
                    ..NormOptions::default()
                },
                meta_columns: MetaColumnNames::defaults(),
                capture_mode: dse_core::time_capture::CdcCaptureMode::Time,
                time_cdc: Some(dse_dq::TimeCdcDqSpec::default()),
            };

            let pos = CdcPosition {
                capture_mode: dse_core::time_capture::CdcCaptureMode::Time,
                hw_ts_micros: Some(hw_us),
                hw_ts_micros_min: Some(hw_us - 8 * 3600 * 1_000_000),
                settle_window_secs: Some(60),
                unsettled_buckets: 1,
                unsettled_bucket_keys: vec![m2_us],
                ..CdcPosition::default()
            };

            let sink = Arc::new(InMemoryDqResultSink::new());
            let engine = DqEngine::new(
                make_oracle_client(&env),
                DorisDqClient::new(pool.clone()),
                vec![base_spec.clone()],
                sink.clone(),
            )
            .with_position_provider(Arc::new(
                StaticPositionProvider::new().with_position("mfg__dq_time_orders", pos.clone()),
            ));

            // 1. Settled buckets m0 & m1 match (with duplicate rowid in m0); unsettled m2 is missing 1 -> Lag (not Diff).
            let r1 = engine.run_cdc_vs_log("mfg__dq_time_orders").await.unwrap();
            assert_eq!(r1.status, DqStatus::Lag, "summary={}", r1.summary);
            assert_eq!(r1.summary["comparison"]["settled_buckets_compared"], 2);
            assert_eq!(r1.summary["comparison"]["matched_settled_buckets"], 2);
            assert_eq!(
                r1.summary["comparison"]["pending_buckets"]
                    .as_array()
                    .unwrap()
                    .len(),
                1
            );
            assert!(
                r1.summary["comparison"]["diff_buckets"]
                    .as_array()
                    .unwrap()
                    .is_empty()
            );

            // 2. Insert the missing row 7 in unsettled m2 -> Pass.
            conn.query_drop(insert_row(&ora_rows[6].0, 7, utc_for(7)))
                .await
                .expect("insert row 7");
            let r2 = engine.run_cdc_vs_log("mfg__dq_time_orders").await.unwrap();
            assert_eq!(r2.status, DqStatus::Pass, "summary={}", r2.summary);

            // 3. Truncated budget (max_buckets = 1 over a 3-bucket span) -> Inconclusive, never Pass.
            let mut trunc_spec = base_spec.clone();
            trunc_spec.time_cdc = Some(dse_dq::TimeCdcDqSpec {
                max_buckets: 1,
                ..dse_dq::TimeCdcDqSpec::default()
            });
            let trunc_engine = DqEngine::new(
                make_oracle_client(&env),
                DorisDqClient::new(pool.clone()),
                vec![trunc_spec],
                sink.clone(),
            )
            .with_position_provider(Arc::new(
                StaticPositionProvider::new().with_position("mfg__dq_time_orders", pos.clone()),
            ));
            let r3 = trunc_engine
                .run_cdc_vs_log("mfg__dq_time_orders")
                .await
                .unwrap();
            assert_eq!(r3.status, DqStatus::Inconclusive, "summary={}", r3.summary);
            assert_eq!(r3.summary["comparison"]["truncated"], true);

            // 4. Insert an extra row into settled bucket m0 on Oracle -> Diff!
            let env_diff = env.clone();
            tokio::task::spawn_blocking(move || {
                let c = oracle::Connection::connect(
                    &env_diff.oracle_owner,
                    &env_diff.oracle_owner_password,
                    &env_diff.oracle_dsn,
                )
                .expect("oracle connect");
                let ts = m0_local + chrono::Duration::seconds(55);
                c.execute(
                    "INSERT INTO DQ_TIME_CDC (CDC_CREATED_AT, OP_TYPE, ID) VALUES (:1, 'I', :2)",
                    &[&ts, &8i64],
                )
                .expect("insert diff row");
                c.commit().expect("commit diff row");
            })
            .await
            .unwrap();

            let r4 = engine.run_cdc_vs_log("mfg__dq_time_orders").await.unwrap();
            assert_eq!(r4.status, DqStatus::Diff, "summary={}", r4.summary);
            assert_eq!(
                r4.summary["comparison"]["diff_buckets"][0]["bucket_key_micros"],
                m0_us
            );
        }
    })
    .await;

    // Cleanup Oracle + Doris.
    let env_clean = env.clone();
    let _ = tokio::task::spawn_blocking(move || {
        if let Ok(c) = oracle::Connection::connect(
            &env_clean.oracle_owner,
            &env_clean.oracle_owner_password,
            &env_clean.oracle_dsn,
        ) {
            let _ = c.execute("DROP TABLE DQ_TIME_CDC PURGE", &[]);
        }
    })
    .await;
    drop_doris_db(&pool, &db).await;
    let _ = pool.disconnect().await;
    run.unwrap();
}

#[tokio::test]
async fn dq_unicode_fingerprints_match_utf8_for_mixed_and_wide_rows() {
    use dse_dq::SegmentPlan;
    use dse_source_oracle::binds::NTextBind;

    let Some(env) = load_env() else { return };
    let db = unique_doris_db();
    let pool = Pool::new(doris_pool_opts(
        &env.doris_host,
        env.doris_port,
        &env.doris_user,
        Some(env.doris_password.clone()),
    ));
    // The wide row has over 4,000 UTF-8 bytes, across columns that fit SQL scalar types.
    let wide = "中文".repeat(450);
    let result =
        tokio::spawn({
            let env = env.clone();
            let db = db.clone();
            let pool = pool.clone();
            async move {
                let rows = [
                    ("A", "ascii", "status", 1),
                    ("𠮷é€한국어", "中文€", "𠮷한국어é€", 2),
                    ("中文", wide.as_str(), "한국어", 3),
                    ("null", "", "   ", 4),
                    ("separator", "a\x1fVb", "c", 5),
                ];
                {
                    let owner = connect_oracle_owner(&env);
                    owner.execute(
                    "CREATE TABLE DQ_UNICODE (K NVARCHAR2(40) PRIMARY KEY, V VARCHAR2(3000), \
                     C NCHAR(20), N NUMBER(8), D DATE, W NVARCHAR2(1500))", &[],
                ).unwrap();
                    let grant = format!("GRANT SELECT ON DQ_UNICODE TO {}", env.oracle_user);
                    owner.execute(&grant, &[]).unwrap();
                    for (k, v, c, n) in rows {
                        owner.execute(
                        "INSERT INTO DQ_UNICODE VALUES (:1, :2, :3, :4, DATE '2026-01-02', :5)",
                        &[&NTextBind(k), &v, &NTextBind(c), &n, &NTextBind(v)],
                    ).unwrap();
                    }
                    owner.commit().unwrap();
                }
                let mut conn = pool.get_conn().await.unwrap();
                conn.query_drop(format!("CREATE DATABASE `{db}`"))
                    .await
                    .unwrap();
                conn.query_drop(format!(
                    r#"CREATE TABLE `{db}`.`dq_unicode` (K VARCHAR(160), V STRING, C STRING,
                 N INT, D DATETIME, W STRING, __is_deleted TINYINT) DUPLICATE KEY(K)
                 DISTRIBUTED BY HASH(K) BUCKETS 1 PROPERTIES ("replication_num" = "1")"#
                ))
                .await
                .unwrap();
                for (k, v, c, n) in rows {
                    conn.exec_drop(
                        format!("INSERT INTO `{db}`.`dq_unicode` VALUES (?, ?, ?, ?, ?, ?, ?)"),
                        (k, v, c, n, "2026-01-02 00:00:00", v, 0),
                    )
                    .await
                    .unwrap();
                }
                let mut spec = lot_hist_spec(&env.oracle_owner, &db, 20);
                spec.oracle_table = "DQ_UNICODE".into();
                spec.doris_raw_table = "dq_unicode".into();
                spec.oracle_cdc_table = None;
                spec.norm_opts = NormOptions::default();
                spec.uk_columns = vec![DqColumn::new(
                    "K",
                    DqColumnType::NationalString { fixed_char: false },
                    false,
                )];
                spec.value_columns = vec![
                    DqColumn::new("V", DqColumnType::String { fixed_char: false }, true),
                    DqColumn::new("C", DqColumnType::NationalString { fixed_char: true }, true),
                    DqColumn::new("N", DqColumnType::Integer, false),
                    DqColumn::new("D", DqColumnType::DateTimeUtc { frac: 0 }, false),
                    DqColumn::new(
                        "W",
                        DqColumnType::NationalString { fixed_char: false },
                        true,
                    ),
                ];

                let oracle = make_oracle_client(&env);
                let doris = DorisDqClient::new(pool);
                let plan = SegmentPlan::hash_buckets(8).unwrap();
                let mut narrow = spec.clone();
                narrow.value_columns.retain(|column| column.name != "W");
                let mut narrow_oracle = oracle.segment_fingerprints(&narrow, &plan).await.unwrap();
                let mut narrow_doris = doris.segment_fingerprints(&narrow, &plan).await.unwrap();
                narrow_oracle.sort_by_key(|fp| fp.segment_id);
                narrow_doris.sort_by_key(|fp| fp.segment_id);
                assert_eq!(narrow_oracle, narrow_doris);

                let mut actual = oracle.segment_fingerprints(&spec, &plan).await.unwrap();
                let mut expected = doris.segment_fingerprints(&spec, &plan).await.unwrap();
                actual.sort_by_key(|fp| fp.segment_id);
                expected.sort_by_key(|fp| fp.segment_id);
                assert_eq!(actual, expected);
                assert_eq!(actual.iter().map(|fp| fp.row_count).sum::<u64>(), 5);

                let mut seen = 0;
                for fp in actual {
                    let a = oracle
                        .fetch_segment_rows(&spec, &plan, fp.segment_id)
                        .await
                        .unwrap();
                    let b = doris
                        .fetch_segment_rows(&spec, &plan, fp.segment_id)
                        .await
                        .unwrap();
                    assert_eq!(a.len(), fp.row_count as usize);
                    assert!(
                        a.iter()
                            .all(|r| b.iter().any(|o| r.uk == o.uk && r.values == o.values))
                    );
                    seen += a.len();
                }
                assert_eq!(seen, 5);

                // Keep W identical so that only the two adjacent fields differ.
                // Their pre-fix encodings were identical.
                conn.exec_drop(
                    format!("DELETE FROM `{db}`.`dq_unicode` WHERE K = ?"),
                    ("separator",),
                )
                .await
                .unwrap();
                conn.exec_drop(
                    format!("INSERT INTO `{db}`.`dq_unicode` VALUES (?, ?, ?, ?, ?, ?, ?)"),
                    (
                        "separator",
                        "a",
                        "b\x1fVc",
                        5,
                        "2026-01-02 00:00:00",
                        "a\x1fVb",
                        0,
                    ),
                )
                .await
                .unwrap();
                let mut collided = doris.segment_fingerprints(&narrow, &plan).await.unwrap();
                collided.sort_by_key(|fp| fp.segment_id);
                assert_eq!(collided.iter().map(|fp| fp.row_count).sum::<u64>(), 5);
                assert_ne!(narrow_oracle, collided);
            }
        })
        .await;
    drop_doris_db(&pool, &db).await;
    let _ = connect_oracle_owner(&env).execute("DROP TABLE DQ_UNICODE PURGE", &[]);
    pool.disconnect().await.unwrap();
    result.unwrap();
}
