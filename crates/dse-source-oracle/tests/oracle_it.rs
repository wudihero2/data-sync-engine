//! Integration tests against a real Oracle database (gated behind `--features it`).
//!
//! Required environment variables:
//!   - `DSE_ORACLE_DSN`          (e.g. `oracle:1521/FREEPDB1`)
//!   - `DSE_ORACLE_USER`         (ALL_-only reader, e.g. `DSE_IT_READER`)
//!   - `DSE_ORACLE_PASSWORD`
//!   - `DSE_ORACLE_DBA_USER`     (DBA-view reader, e.g. `DSE_IT_READER_DBA`)
//!   - `DSE_ORACLE_DBA_PASSWORD`
//!
//! Optional:
//!   - `DSE_ORACLE_OWNER`          (default: `DSE_IT_MFG`)
//!   - `DSE_ORACLE_OWNER_PASSWORD` (default: `dse_it_owner`)
//!   - `DSE_IT_REQUIRED=1`         (panic instead of skip when env vars are missing)

#![cfg(feature = "it")]

use arrow::array::{Array, Int64Array, StringArray, TimestampMicrosecondArray};
use async_trait::async_trait;
use chrono::{DateTime, NaiveDate, Utc};
use dse_core::cdc_holes::Tracker;
use dse_core::traits::{SecretProvider, Source};
use dse_core::{Error, Result};
use dse_source_oracle::{
    CdcColumnNames, ChangeProbeTarget, ChunkMethod, DictLevel, DictView, OracleCheckout,
    OracleClient, OracleConfig, OracleConnector, OracleSource, PlanRequest, SourceSchema,
    SourceSchemaOptions,
};
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

struct StaticSecrets(HashMap<String, String>);

#[async_trait]
impl SecretProvider for StaticSecrets {
    async fn resolve(&self, reference: &str) -> Result<String> {
        self.0
            .get(reference)
            .cloned()
            .ok_or_else(|| Error::NotFound)
    }
}

#[derive(Clone)]
struct ItEnv {
    dsn: String,
    reader_user: String,
    reader_pass: String,
    dba_user: String,
    dba_pass: String,
    owner_user: String,
    owner_pass: String,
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

    let dsn = get_req("DSE_ORACLE_DSN")?;
    let reader_user = get_req("DSE_ORACLE_USER")?;
    let reader_pass = get_req("DSE_ORACLE_PASSWORD")?;
    let dba_user = get_req("DSE_ORACLE_DBA_USER")?;
    let dba_pass = get_req("DSE_ORACLE_DBA_PASSWORD")?;
    let owner_user = std::env::var("DSE_ORACLE_OWNER").unwrap_or_else(|_| "DSE_IT_MFG".to_string());
    let owner_pass =
        std::env::var("DSE_ORACLE_OWNER_PASSWORD").unwrap_or_else(|_| "dse_it_owner".to_string());

    Some(ItEnv {
        dsn,
        reader_user,
        reader_pass,
        dba_user,
        dba_pass,
        owner_user,
        owner_pass,
    })
}

fn make_client(dsn: &str, user: &str, pass: &str, tz: &str, batch_size: usize) -> OracleClient {
    let mut cfg = OracleConfig::new("IT_SRC", dsn, user, "pw", tz);
    cfg.batch_size = batch_size;
    cfg.fetch_array_size = 500;
    let mut map = HashMap::new();
    map.insert("pw".into(), pass.to_string());
    let connector = OracleConnector::new(cfg, Arc::new(StaticSecrets(map)))
        .unwrap()
        .with_pool(2)
        .unwrap();
    OracleClient::new(connector)
}

fn owner_connect(env: &ItEnv) -> oracle::Connection {
    oracle::Connection::connect(&env.owner_user, &env.owner_pass, &env.dsn)
        .expect("connect as DSE_IT owner")
}

async fn lot_hist_cdc_schema(client: &OracleClient, env: &ItEnv) -> SourceSchema {
    client
        .source_schema(
            &env.owner_user,
            "LOT_HIST",
            Some(("LOT_HIST_CDC", CdcColumnNames::default())),
            &SourceSchemaOptions::default(),
        )
        .await
        .unwrap()
}

#[tokio::test]
async fn dict_resolver_all_vs_dba_and_metadata() {
    let Some(env) = load_env() else { return };

    // 1. ALL_-only reader must resolve ALL_TABLES and never DBA_TABLES / DBA_EXTENTS
    let all_client = make_client(
        &env.dsn,
        &env.reader_user,
        &env.reader_pass,
        "Asia/Taipei",
        100,
    );
    let lot_meta = all_client
        .table_metadata(&env.owner_user, "LOT_HIST")
        .await
        .unwrap();
    assert_eq!(
        all_client.dict_resolver().get_cached(DictView::Tables),
        Some(DictLevel::All)
    );
    assert!(!lot_meta.is_iot);
    assert!(!lot_meta.partitioned);
    assert_eq!(
        lot_meta.preferred_unique_key(),
        Some(&["LOT_ID".to_string(), "SEQ_NO".to_string()][..])
    );
    assert!(lot_meta.arrow_schema().is_ok());

    let part_meta = all_client
        .table_metadata(&env.owner_user, "PROD_TXN")
        .await
        .unwrap();
    assert!(part_meta.partitioned);
    assert!(!part_meta.partitions.is_empty());

    let iot_meta = all_client
        .table_metadata(&env.owner_user, "RECIPE_IOT")
        .await
        .unwrap();
    assert!(iot_meta.is_iot);
    assert_eq!(
        iot_meta.primary_key,
        vec!["RECIPE_ID".to_string(), "STEP_NO".to_string()]
    );

    // 2. DBA-view reader must resolve DBA_TABLES and DBA_EXTENTS
    let dba_client = make_client(&env.dsn, &env.dba_user, &env.dba_pass, "Asia/Taipei", 100);
    let _ = dba_client
        .table_metadata(&env.owner_user, "LOT_HIST")
        .await
        .unwrap();
    assert_eq!(
        dba_client.dict_resolver().get_cached(DictView::Tables),
        Some(DictLevel::Dba)
    );
    let conn = dba_client.connector().connect().await.unwrap();
    let ext_lvl = dba_client
        .dict_resolver()
        .resolve(&conn.conn(), DictView::Extents)
        .unwrap();
    assert_eq!(ext_lvl, DictLevel::Dba);
}

#[tokio::test]
async fn planner_coverage_sum_of_chunks_equals_count_star() {
    let Some(env) = load_env() else { return };

    // Seed LOT_HIST (heap), PROD_TXN (partitioned), RECIPE_IOT (IOT), WORK_ORDER (single NUMBER PK)
    {
        let conn = owner_connect(&env);
        for i in 1..=200i64 {
            conn.execute(
                "INSERT INTO LOT_HIST (LOT_ID, SEQ_NO, QTY, STATUS, STEP_CODE, UPDATED_AT) \
                 VALUES (:1, 1, :2, 'RUN', 'ETCH', SYSTIMESTAMP)",
                &[&format!("PLAN-LOT-{i:05}"), &(i as f64 * 1.25)],
            )
            .unwrap();
            conn.execute(
                "INSERT INTO WORK_ORDER (ORDER_ID, LOT_ID, PRODUCT_CODE, PLAN_QTY, STATUS, CREATED_AT, UPDATED_AT) \
                 VALUES (:1, :2, 'PRD-A', :3, 'ACTIVE', SYSTIMESTAMP, SYSTIMESTAMP)",
                &[&(10_000 + i), &format!("PLAN-LOT-{i:05}"), &(i as f64)],
            )
            .unwrap();
            let dt = if i <= 100 {
                NaiveDate::from_ymd_opt(2026, 1, 15).unwrap()
            } else {
                NaiveDate::from_ymd_opt(2026, 2, 15).unwrap()
            };
            conn.execute(
                "INSERT INTO PROD_TXN (TXN_ID, TXN_DATE, LOT_ID, EQP_ID, AMOUNT, STATUS, UPDATED_AT) \
                 VALUES (:1, :2, :3, 'EQP-1', :4, 'DONE', SYSTIMESTAMP)",
                &[&(20_000 + i), &dt, &format!("PLAN-LOT-{i:05}"), &(i as f64 * 2.5)],
            )
            .unwrap();
            conn.execute(
                "INSERT INTO RECIPE_IOT (RECIPE_ID, STEP_NO, RECIPE_NAME, TARGET_TEMP, DURATION_SEC, UPDATED_AT) \
                 VALUES (:1, :2, 'RCP-IT', 350.5, 120, SYSTIMESTAMP)",
                &[&(30_000 + (i / 10)), &(i % 10)],
            )
            .unwrap();
        }
        conn.commit().unwrap();
        // Only this test's tables: other tests create and drop tables in the same schema
        // concurrently, and a schema-wide gather fails on a table that is mid-DDL.
        for t in ["LOT_HIST", "WORK_ORDER", "PROD_TXN", "RECIPE_IOT"] {
            conn.execute(
                &format!(
                    "BEGIN DBMS_STATS.GATHER_TABLE_STATS(ownname => USER, tabname => '{t}'); END;"
                ),
                &[],
            )
            .unwrap();
        }
    }

    let all_client = make_client(
        &env.dsn,
        &env.reader_user,
        &env.reader_pass,
        "Asia/Taipei",
        64,
    );
    let dba_client = make_client(&env.dsn, &env.dba_user, &env.dba_pass, "Asia/Taipei", 64);

    // Helper: sum rows across all planned splits using OracleSource (dse_core::traits::Source)
    async fn read_all_splits(
        client: &OracleClient,
        meta: &dse_source_oracle::TableMeta,
        splits: &[dse_core::Split],
    ) -> usize {
        let schema = SourceSchema::from_table_meta(
            meta,
            client.connector().timezone(),
            &SourceSchemaOptions::default(),
        )
        .unwrap();
        let mut src = OracleSource::new(client.clone(), schema);
        let mut total = 0usize;
        for sp in splits {
            while let Some(batch) = src.read(sp).await.unwrap() {
                total += batch.num_rows();
            }
        }
        total
    }

    // 1. Heap table via SampleBlock (ALL_-only user)
    let lot_meta = all_client
        .table_metadata(&env.owner_user, "LOT_HIST")
        .await
        .unwrap();
    let lot_req = PlanRequest::new(1, "mfg__lot_hist", 2);
    let lot_splits = all_client.plan_chunks(&lot_meta, &lot_req).await.unwrap();
    let lot_actual = read_all_splits(&all_client, &lot_meta, &lot_splits).await;
    let lot_expected: i64 = owner_connect(&env)
        .query_row_as("SELECT COUNT(*) FROM LOT_HIST", &[])
        .unwrap();
    assert_eq!(lot_actual as i64, lot_expected);

    // 2. Partitioned table per-partition SampleBlock (ALL_-only user)
    let part_meta = all_client
        .table_metadata(&env.owner_user, "PROD_TXN")
        .await
        .unwrap();
    let part_req = PlanRequest::new(2, "mfg__prod_txn", 2);
    let part_splits = all_client.plan_chunks(&part_meta, &part_req).await.unwrap();
    assert!(part_splits.iter().all(|s| s.partition.is_some()));
    let part_actual = read_all_splits(&all_client, &part_meta, &part_splits).await;
    let part_expected: i64 = owner_connect(&env)
        .query_row_as("SELECT COUNT(*) FROM PROD_TXN", &[])
        .unwrap();
    assert_eq!(part_actual as i64, part_expected);

    // 3. IOT auto-selects Index chunking (including Null chunk)
    let iot_meta = all_client
        .table_metadata(&env.owner_user, "RECIPE_IOT")
        .await
        .unwrap();
    let iot_req = PlanRequest::new(3, "mfg__recipe_iot", 2);
    let iot_splits = all_client.plan_chunks(&iot_meta, &iot_req).await.unwrap();
    assert!(
        iot_splits
            .iter()
            .any(|s| matches!(s.payload, dse_core::SplitPayload::Null { .. }))
    );
    let iot_actual = read_all_splits(&all_client, &iot_meta, &iot_splits).await;
    let iot_expected: i64 = owner_connect(&env)
        .query_row_as("SELECT COUNT(*) FROM RECIPE_IOT", &[])
        .unwrap();
    assert_eq!(iot_actual as i64, iot_expected);

    // 4. DBA user: Extents planning on LOT_HIST + IndexFfs planning on WORK_ORDER
    let mut ext_req = PlanRequest::new(4, "mfg__lot_hist", 2);
    ext_req.method = ChunkMethod::Extents;
    let ext_splits = dba_client.plan_chunks(&lot_meta, &ext_req).await.unwrap();
    let ext_actual = read_all_splits(&dba_client, &lot_meta, &ext_splits).await;
    assert_eq!(ext_actual as i64, lot_expected);

    let wo_meta = dba_client
        .table_metadata(&env.owner_user, "WORK_ORDER")
        .await
        .unwrap();
    let mut ffs_req = PlanRequest::new(5, "mfg__work_order", 2);
    ffs_req.method = ChunkMethod::IndexFfs;
    let ffs_splits = dba_client.plan_chunks(&wo_meta, &ffs_req).await.unwrap();
    let ffs_actual = read_all_splits(&dba_client, &wo_meta, &ffs_splits).await;
    let wo_expected: i64 = owner_connect(&env)
        .query_row_as("SELECT COUNT(*) FROM WORK_ORDER", &[])
        .unwrap();
    assert_eq!(ffs_actual as i64, wo_expected);

    // Pipeline snapshots request an exact count, with balanced key-index ranges.
    ffs_req.target_chunks = Some(2);
    ffs_req.timeout = Some(Duration::from_secs(120));
    let exact = dba_client.plan_chunks(&wo_meta, &ffs_req).await.unwrap();
    assert_eq!(exact.len(), 2);
    let mut sizes = Vec::new();
    for split in &exact {
        sizes.push(read_all_splits(&dba_client, &wo_meta, std::slice::from_ref(split)).await);
    }
    assert_eq!(sizes.iter().sum::<usize>() as i64, wo_expected);
    assert!(
        sizes.iter().max().unwrap() - sizes.iter().min().unwrap() <= 1,
        "{sizes:?}"
    );

    // An exact plan past its deadline is interrupted and reported, and the same client still
    // plans afterwards (the pipeline then falls back to the sampled plan).
    let mut late = ffs_req.clone();
    late.timeout = Some(Duration::from_millis(1));
    // The warm 200-row query can finish within 1 ms. Exercise real cancellation
    // on a separate indexed relation without changing the coverage fixture.
    let owner = owner_connect(&env);
    let reader = dse_source_oracle::config::quote_ident(&env.dba_user).unwrap();
    owner.execute("CREATE TABLE DSE_PLAN_TIMEOUT AS SELECT LEVEL AS ORDER_ID FROM DUAL CONNECT BY LEVEL <= 100000", &[]).unwrap();
    owner
        .execute(
            "ALTER TABLE DSE_PLAN_TIMEOUT ADD PRIMARY KEY (ORDER_ID)",
            &[],
        )
        .unwrap();
    owner
        .execute(
            &format!("GRANT SELECT ON DSE_PLAN_TIMEOUT TO {reader}"),
            &[],
        )
        .unwrap();
    let slow_meta = dba_client
        .table_metadata(&env.owner_user, "DSE_PLAN_TIMEOUT")
        .await
        .unwrap();
    let started = std::time::Instant::now();
    let result = dba_client.plan_chunks(&slow_meta, &late).await;
    let elapsed = started.elapsed();
    owner
        .execute("DROP TABLE DSE_PLAN_TIMEOUT PURGE", &[])
        .unwrap();
    let err = result.unwrap_err();
    assert!(
        elapsed < Duration::from_secs(30),
        "interrupt took {elapsed:?}"
    );
    let msg = err.to_string();
    assert!(
        msg.contains("deadline exceeded") || msg.contains("ORA-03156") || msg.contains("DPI-1067"),
        "{msg}"
    );
    let sampled = PlanRequest::new(10, "WORK_ORDER", 2);
    let fallback = dba_client.plan_chunks(&wo_meta, &sampled).await.unwrap();
    assert_eq!(
        read_all_splits(&dba_client, &wo_meta, &fallback).await as i64,
        wo_expected
    );

    // 5. Automatic axis by CLUSTERING_FACTOR (design 7.2): a table inserted in key order picks
    // the PK index, a shuffled copy of the same rows picks ROWID, and both plans cover every row.
    // Two 20,000-row tables (about 2.5 MB each), dropped at the end; takes a few seconds.
    let suffix = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .subsec_nanos()
        % 1_000_000;
    let ord = format!("DSE_IT_CFO_{suffix}");
    let shuf = format!("DSE_IT_CFS_{suffix}");
    let reader = dse_source_oracle::config::quote_ident(&env.reader_user).unwrap();
    let owner = owner_connect(&env);
    for (name, order) in [(&ord, "ID"), (&shuf, "DBMS_RANDOM.VALUE")] {
        owner
            .execute(
                &format!("CREATE TABLE {name} (ID NUMBER(10) NOT NULL, PAD VARCHAR2(100))"),
                &[],
            )
            .unwrap();
        owner
            .execute(
                &format!("ALTER TABLE {name} ADD CONSTRAINT {name}_PK PRIMARY KEY (ID)"),
                &[],
            )
            .unwrap();
        owner
            .execute(
                &format!(
                    "INSERT INTO {name} SELECT ID, RPAD('x', 100, 'x') FROM \
                     (SELECT LEVEL AS ID FROM DUAL CONNECT BY LEVEL <= 20000) ORDER BY {order}"
                ),
                &[],
            )
            .unwrap();
        owner.commit().unwrap();
        owner
            .execute(
                &format!(
                    "BEGIN DBMS_STATS.GATHER_TABLE_STATS(ownname => USER, tabname => '{name}'); END;"
                ),
                &[],
            )
            .unwrap();
        owner
            .execute(&format!("GRANT SELECT ON {name} TO {reader}"), &[])
            .unwrap();
    }
    let outcome = async {
        let mut axes = Vec::new();
        for name in [&ord, &shuf] {
            let meta = all_client
                .table_metadata(&env.owner_user, name)
                .await
                .unwrap();
            let d = dse_source_oracle::planner::select_chunk_axis_at(
                &meta,
                ChunkMethod::SampleBlock,
                None,
                Utc::now(),
            )
            .unwrap();
            let req = PlanRequest::new(20, name.as_str(), 2);
            let splits = all_client.plan_chunks(&meta, &req).await.unwrap();
            let got = read_all_splits(&all_client, &meta, &splits).await;
            axes.push((d, got, meta.stats.blocks, meta.indexes[0].clustering_factor));
        }
        axes
    }
    .await;
    for name in [&ord, &shuf] {
        owner
            .execute(&format!("DROP TABLE {name} PURGE"), &[])
            .unwrap();
    }
    let (ord_d, ord_rows, ob, ocf) = &outcome[0];
    let (shuf_d, shuf_rows, sb, scf) = &outcome[1];
    assert_eq!(*ord_rows, 20_000);
    assert_eq!(*shuf_rows, 20_000);
    assert!(
        matches!(ord_d.axis, dse_source_oracle::ChunkAxis::Index { .. }),
        "ordered: {ord_d:?} blocks={ob:?} cf={ocf:?}"
    );
    assert_eq!(
        shuf_d.axis,
        dse_source_oracle::ChunkAxis::RowId,
        "shuffled: {shuf_d:?} blocks={sb:?} cf={scf:?}"
    );
}

#[tokio::test]
async fn cdc_reader_sees_bu_pairs_same_serial_and_change_probe() {
    let Some(env) = load_env() else { return };

    // Use tiny batch_size=1 to verify B and U sharing SERIAL_ID are NEVER split across batches
    let reader = make_client(
        &env.dsn,
        &env.reader_user,
        &env.reader_pass,
        "Asia/Taipei",
        1,
    );
    let cdc_meta = lot_hist_cdc_schema(&reader, &env).await;

    let hw_before: u64 = owner_connect(&env)
        .query_row_as::<Option<i64>>("SELECT MAX(SERIAL_ID) FROM LOT_HIST_CDC", &[])
        .unwrap()
        .unwrap_or(0) as u64;

    {
        let conn = owner_connect(&env);
        conn.execute(
            "INSERT INTO LOT_HIST (LOT_ID, SEQ_NO, QTY, STATUS, STEP_CODE, UPDATED_AT) \
             VALUES ('CDC-BU-LOT', 1, 10.5, 'RUN', 'CMP', SYSTIMESTAMP)",
            &[],
        )
        .unwrap();
        // UK-changing update: SEQ_NO 1 -> 2
        conn.execute(
            "UPDATE LOT_HIST SET SEQ_NO = 2, QTY = 20.5 WHERE LOT_ID = 'CDC-BU-LOT' AND SEQ_NO = 1",
            &[],
        )
        .unwrap();
        conn.execute(
            "DELETE FROM LOT_HIST WHERE LOT_ID = 'CDC-BU-LOT' AND SEQ_NO = 2",
            &[],
        )
        .unwrap();
        conn.commit().unwrap();
    }

    // max_rows = 2 deliberately cuts right after 'I' + 'B' of the UPDATE pair!
    // Reader must pull the trailing 'U' into the same poll & same batch.
    let batches = reader
        .read_cdc_after_hw(&cdc_meta, hw_before, 2)
        .await
        .unwrap();
    let mut found_uk_bu = false;
    for cb in &batches {
        let op_col = cb
            .batch
            .column_by_name("OP_TYPE")
            .unwrap()
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let seq_col = cb
            .batch
            .column_by_name("SEQ_NO")
            .unwrap()
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        let ser_col = cb
            .batch
            .column_by_name("SERIAL_ID")
            .unwrap()
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        let ops: Vec<&str> = (0..op_col.len()).map(|i| op_col.value(i)).collect();
        if ops.contains(&"B") || ops.contains(&"U") {
            // B and U MUST appear together in this batch with identical SERIAL_ID
            assert_eq!(cb.batch.num_rows(), 2);
            assert_eq!(ser_col.value(0), ser_col.value(1));
            assert_eq!(cb.serial_ids[0], cb.serial_ids[1]);
            assert_eq!(ser_col.value(0), cb.serial_ids[0] as i64);
            assert!(ops.contains(&"B") && ops.contains(&"U"));
            let seqs: Vec<i64> = (0..seq_col.len()).map(|i| seq_col.value(i)).collect();
            assert!(seqs.contains(&1) && seqs.contains(&2));
            found_uk_bu = true;
        }
    }
    assert!(
        found_uk_bu,
        "expected B/U pair with identical SERIAL_ID and UK change 1 -> 2"
    );

    // Also test grouped change_probe across all 3 CDC tables
    let probe = reader
        .change_probe(
            &[
                ChangeProbeTarget::new("lot", &env.owner_user, "LOT_HIST_CDC"),
                ChangeProbeTarget::new("wo", &env.owner_user, "WORK_ORDER_CDC"),
                ChangeProbeTarget::new("txn", &env.owner_user, "PROD_TXN_CDC"),
            ],
            2,
        )
        .await
        .unwrap();
    assert!(probe["lot"].unwrap() > hw_before);
}

#[tokio::test]
async fn cdc_long_tx_creates_hole_that_later_fills() {
    let Some(env) = load_env() else { return };

    let reader = make_client(
        &env.dsn,
        &env.reader_user,
        &env.reader_pass,
        "Asia/Taipei",
        100,
    );
    let cdc_meta = lot_hist_cdc_schema(&reader, &env).await;

    let hw_start: u64 = owner_connect(&env)
        .query_row_as::<Option<i64>>("SELECT MAX(SERIAL_ID) FROM LOT_HIST_CDC", &[])
        .unwrap()
        .unwrap_or(0) as u64;
    let mut tracker = Tracker::new(hw_start);

    let conn_long = owner_connect(&env);
    conn_long
        .execute(
            "INSERT INTO LOT_HIST (LOT_ID, SEQ_NO, QTY, STATUS, STEP_CODE, UPDATED_AT) \
             VALUES ('LONG-TX-LOT', 1, 1.0, 'HOLD', 'ETCH', SYSTIMESTAMP)",
            &[],
        )
        .unwrap();
    let long_sid: u64 = conn_long
        .query_row_as::<i64>(
            "SELECT SERIAL_ID FROM LOT_HIST_CDC WHERE LOT_ID = 'LONG-TX-LOT' AND OP_TYPE = 'I'",
            &[],
        )
        .unwrap() as u64;

    let conn_fast = owner_connect(&env);
    conn_fast
        .execute(
            "INSERT INTO LOT_HIST (LOT_ID, SEQ_NO, QTY, STATUS, STEP_CODE, UPDATED_AT) \
             VALUES ('FAST-TX-LOT', 1, 2.0, 'RUN', 'ETCH', SYSTIMESTAMP)",
            &[],
        )
        .unwrap();
    conn_fast.commit().unwrap();

    let tail = reader
        .read_cdc_after_hw(&cdc_meta, tracker.high_watermark(), 100)
        .await
        .unwrap();
    let seen: Vec<u64> = tail
        .iter()
        .flat_map(|b| b.serial_ids.iter().copied())
        .collect();
    assert!(!seen.contains(&long_sid));
    tracker.observe(&seen, Duration::from_secs(1));
    assert!(
        tracker
            .holes()
            .iter()
            .any(|(&s, h)| s <= long_sid && long_sid <= h.end),
        "long_sid {long_sid} must be tracked as a hole"
    );

    let before_commit = reader
        .read_cdc_holes(&cdc_meta, &tracker, 500, 10)
        .await
        .unwrap();
    assert!(before_commit.is_empty());

    conn_long.commit().unwrap();
    let filled = reader
        .read_cdc_holes(&cdc_meta, &tracker, 500, 10)
        .await
        .unwrap();
    let filled_ids: Vec<u64> = filled
        .iter()
        .flat_map(|b| b.serial_ids.iter().copied())
        .collect();
    assert!(filled_ids.contains(&long_sid));
    tracker.observe(&filled_ids, Duration::from_secs(2));
    assert!(
        !tracker
            .holes()
            .iter()
            .any(|(&s, h)| s <= long_sid && long_sid <= h.end),
        "long_sid {long_sid} must be cleared from holes after commit"
    );
}

#[tokio::test]
async fn cdc_rollback_hole_stays_unfilled() {
    let Some(env) = load_env() else { return };

    let reader = make_client(
        &env.dsn,
        &env.reader_user,
        &env.reader_pass,
        "Asia/Taipei",
        100,
    );
    let cdc_meta = lot_hist_cdc_schema(&reader, &env).await;

    let hw_start: u64 = owner_connect(&env)
        .query_row_as::<Option<i64>>("SELECT MAX(SERIAL_ID) FROM LOT_HIST_CDC", &[])
        .unwrap()
        .unwrap_or(0) as u64;
    let mut tracker = Tracker::new(hw_start);

    let conn_rb = owner_connect(&env);
    conn_rb
        .execute(
            "INSERT INTO LOT_HIST (LOT_ID, SEQ_NO, QTY, STATUS, STEP_CODE, UPDATED_AT) \
             VALUES ('ROLLBACK-LOT', 1, 9.0, 'HOLD', 'CMP', SYSTIMESTAMP)",
            &[],
        )
        .unwrap();
    let rb_sid: u64 = conn_rb
        .query_row_as::<i64>(
            "SELECT SERIAL_ID FROM LOT_HIST_CDC WHERE LOT_ID = 'ROLLBACK-LOT' AND OP_TYPE = 'I'",
            &[],
        )
        .unwrap() as u64;
    conn_rb.rollback().unwrap();

    let conn_fast = owner_connect(&env);
    conn_fast
        .execute(
            "INSERT INTO LOT_HIST (LOT_ID, SEQ_NO, QTY, STATUS, STEP_CODE, UPDATED_AT) \
             VALUES ('AFTER-RB-LOT', 1, 3.0, 'DONE', 'CMP', SYSTIMESTAMP)",
            &[],
        )
        .unwrap();
    conn_fast.commit().unwrap();

    let tail = reader
        .read_cdc_after_hw(&cdc_meta, tracker.high_watermark(), 100)
        .await
        .unwrap();
    let seen: Vec<u64> = tail
        .iter()
        .flat_map(|b| b.serial_ids.iter().copied())
        .collect();
    tracker.observe(&seen, Duration::from_secs(10));
    assert!(
        tracker
            .holes()
            .iter()
            .any(|(&s, h)| s <= rb_sid && rb_sid <= h.end)
    );

    let rb_poll = reader
        .read_cdc_holes(&cdc_meta, &tracker, 500, 10)
        .await
        .unwrap();
    assert!(rb_poll.is_empty());
    assert!(
        tracker
            .holes()
            .iter()
            .any(|(&s, h)| s <= rb_sid && rb_sid <= h.end)
    );
}

#[tokio::test]
async fn dst_conversion_and_incremental_window() {
    let Some(env) = load_env() else { return };

    // Insert 3 rows into EQP_PARAM spanning America/Los_Angeles autumn DST fall-back (2026-11-01 01:30)
    {
        let conn = owner_connect(&env);
        let t_before = NaiveDate::from_ymd_opt(2026, 11, 1)
            .unwrap()
            .and_hms_opt(0, 30, 0)
            .unwrap(); // 07:30 UTC (PDT -07:00)
        let t_ambig = NaiveDate::from_ymd_opt(2026, 11, 1)
            .unwrap()
            .and_hms_opt(1, 30, 0)
            .unwrap(); // Ambiguous: 08:30 UTC (PDT) or 09:30 UTC (PST) -> design 1.3 picks 08:30 UTC + warns!
        let t_after = NaiveDate::from_ymd_opt(2026, 11, 1)
            .unwrap()
            .and_hms_opt(2, 30, 0)
            .unwrap(); // 10:30 UTC (PST -08:00)

        for (id, ts) in [(9001i64, t_before), (9002, t_ambig), (9003, t_after)] {
            conn.execute(
                "INSERT INTO EQP_PARAM (PARAM_ID, EQP_ID, PARAM_NAME, PARAM_VALUE, UNIT, LAST_UPDATE_TIME) \
                 VALUES (:1, 'EQP-DST', 'TEMP', 100.0, 'C', :2)",
                &[&id, &ts],
            )
            .unwrap();
        }
        conn.commit().unwrap();
    }

    let la_client = make_client(
        &env.dsn,
        &env.reader_user,
        &env.reader_pass,
        "America/Los_Angeles",
        100,
    );
    let eqp_meta = la_client
        .source_schema(
            &env.owner_user,
            "EQP_PARAM",
            None,
            &SourceSchemaOptions::default(),
        )
        .await
        .unwrap();

    // Window: watermark=08:00 UTC, overlap=1h (-> lo=07:00 UTC), now=11:00 UTC, safety=15m (-> hi=10:45 UTC)
    let wm: DateTime<Utc> = "2026-11-01T08:00:00Z".parse().unwrap();
    let now: DateTime<Utc> = "2026-11-01T11:00:00Z".parse().unwrap();
    let (batches, hi_utc, warnings) = la_client
        .read_incremental_window(
            &eqp_meta,
            "LAST_UPDATE_TIME",
            wm,
            Duration::from_secs(3600),
            Duration::from_secs(900),
            Some(now),
        )
        .await
        .unwrap();

    assert_eq!(
        hi_utc,
        "2026-11-01T10:45:00Z".parse::<DateTime<Utc>>().unwrap()
    );
    assert!(
        !warnings.is_empty(),
        "expected DST ambiguity warning for 01:30 local"
    );

    let mut got: HashMap<i64, DateTime<Utc>> = HashMap::new();
    for b in &batches {
        let ids = b
            .column_by_name("PARAM_ID")
            .unwrap()
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        let luts = b
            .column_by_name("LAST_UPDATE_TIME")
            .unwrap()
            .as_any()
            .downcast_ref::<TimestampMicrosecondArray>()
            .unwrap();
        for i in 0..b.num_rows() {
            let dt = DateTime::from_timestamp_micros(luts.value(i)).unwrap();
            got.insert(ids.value(i), dt);
        }
    }

    assert_eq!(
        got[&9001],
        "2026-11-01T07:30:00Z".parse::<DateTime<Utc>>().unwrap()
    );
    // Ambiguous 01:30 local -> earlier instant (08:30 UTC) per design 1.3
    assert_eq!(
        got[&9002],
        "2026-11-01T08:30:00Z".parse::<DateTime<Utc>>().unwrap()
    );
    assert_eq!(
        got[&9003],
        "2026-11-01T10:30:00Z".parse::<DateTime<Utc>>().unwrap()
    );
}

#[tokio::test]
async fn binary_search_serial_at_timestamp() {
    let Some(env) = load_env() else { return };

    let reader = make_client(&env.dsn, &env.reader_user, &env.reader_pass, "UTC", 100);
    let conn = owner_connect(&env);
    // Use WORK_ORDER_CDC (separate sequence from LOT_HIST_CDC so timestamps are isolated and clean)
    conn.execute("ALTER SESSION SET TIME_ZONE = 'UTC'", &[])
        .unwrap();

    // Group 1 (t1): 3 rows
    for i in 1..=3i64 {
        conn.execute(
            "INSERT INTO WORK_ORDER (ORDER_ID, LOT_ID, PRODUCT_CODE, PLAN_QTY, STATUS, CREATED_AT, UPDATED_AT) \
             VALUES (:1, 'BS-1', 'PRD-BS', 10, 'RUN', SYSTIMESTAMP, SYSTIMESTAMP)",
            &[&(500_000 + i)],
        )
        .unwrap();
    }
    conn.commit().unwrap();

    std::thread::sleep(Duration::from_millis(1200));
    let mid_ts: oracle::sql_type::Timestamp = conn
        .query_row_as("SELECT SYSTIMESTAMP FROM DUAL", &[])
        .unwrap();
    let (mid_utc, _) =
        dse_source_oracle::tz::oracle_timestamp_to_utc(&mid_ts, true, chrono_tz::UTC).unwrap();

    // Inject a rollback hole right at the boundary to ensure binary search tolerates holes
    conn.execute(
        "INSERT INTO WORK_ORDER (ORDER_ID, LOT_ID, PRODUCT_CODE, PLAN_QTY, STATUS, CREATED_AT, UPDATED_AT) \
         VALUES (500999, 'BS-HOLE', 'PRD-BS', 10, 'RUN', SYSTIMESTAMP, SYSTIMESTAMP)",
        &[],
    )
    .unwrap();
    conn.rollback().unwrap();

    std::thread::sleep(Duration::from_millis(1200));
    // Group 2 (t2 > mid_utc): 3 rows
    for i in 1..=3i64 {
        conn.execute(
            "INSERT INTO WORK_ORDER (ORDER_ID, LOT_ID, PRODUCT_CODE, PLAN_QTY, STATUS, CREATED_AT, UPDATED_AT) \
             VALUES (:1, 'BS-2', 'PRD-BS', 10, 'RUN', SYSTIMESTAMP, SYSTIMESTAMP)",
            &[&(501_000 + i)],
        )
        .unwrap();
    }
    conn.commit().unwrap();

    let expected_first_group2: u64 = conn
        .query_row_as::<i64>(
            "SELECT MIN(SERIAL_ID) FROM WORK_ORDER_CDC WHERE LOT_ID = 'BS-2'",
            &[],
        )
        .unwrap() as u64;

    let wo = reader
        .source_schema(
            &env.owner_user,
            "WORK_ORDER",
            Some(("WORK_ORDER_CDC", CdcColumnNames::default())),
            &SourceSchemaOptions::default(),
        )
        .await
        .unwrap();
    let found = reader.binary_search_serial_at(&wo, mid_utc).await.unwrap();
    assert_eq!(found, Some(expected_first_group2));

    // Far future timestamp -> None
    let future = Utc::now() + chrono::Duration::hours(24);
    let none_found = reader.binary_search_serial_at(&wo, future).await.unwrap();
    assert_eq!(none_found, None);
}

#[tokio::test]
async fn pooled_session_resets_and_discards_errors() {
    let Some(env) = load_env() else { return };
    let client = make_client(&env.dsn, &env.reader_user, &env.reader_pass, "UTC", 100);
    let first = client.connector().checkout().await.unwrap();
    let id = tokio::task::spawn_blocking(move || {
        first.run(|conn| {
            let id: String = conn
                .query_row_as("SELECT DBMS_SESSION.UNIQUE_SESSION_ID FROM DUAL", &[])
                .map_err(|e| Error::Backend(e.to_string()))?;
            conn.execute("ALTER SESSION SET NLS_DATE_FORMAT = 'YYYY'", &[])
                .map_err(|e| Error::Backend(e.to_string()))?;
            Ok(id)
        })
    })
    .await
    .unwrap()
    .unwrap();
    let discarded_id = id.clone();
    let second = client.connector().checkout().await.unwrap();
    tokio::task::spawn_blocking(move || {
        second.run(|conn| {
            let format: String = conn
                .query_row_as(
                    "SELECT VALUE FROM NLS_SESSION_PARAMETERS WHERE PARAMETER = :1",
                    &[&"NLS_DATE_FORMAT"],
                )
                .map_err(|e| Error::Backend(e.to_string()))?;
            assert_eq!(format, "YYYY-MM-DD HH24:MI:SS");
            let next: String = conn
                .query_row_as("SELECT DBMS_SESSION.UNIQUE_SESSION_ID FROM DUAL", &[])
                .map_err(|e| Error::Backend(e.to_string()))?;
            assert_eq!(id, next);
            Err::<(), _>(Error::Backend(
                "ORA-03113: simulated connection loss".into(),
            ))
        })
    })
    .await
    .unwrap()
    .unwrap_err();
    let third = client.connector().checkout().await.unwrap();
    tokio::task::spawn_blocking(move || {
        third.run(|conn| {
            let next: String = conn
                .query_row_as("SELECT DBMS_SESSION.UNIQUE_SESSION_ID FROM DUAL", &[])
                .map_err(|e| Error::Backend(e.to_string()))?;
            assert_ne!(discarded_id, next);
            let one: i64 = conn
                .query_row_as("SELECT 1 FROM DUAL", &[])
                .map_err(|e| Error::Backend(e.to_string()))?;
            assert_eq!(one, 1);
            Ok(())
        })
    })
    .await
    .unwrap()
    .unwrap();
}

/// WP-01: read-only checkouts reuse the tagged session (init once, no rollback)
/// and an ordinary SQL error does not discard it.
#[tokio::test]
async fn pooled_read_only_reuses_tagged_session_and_sql_error_keeps_it() {
    let Some(env) = load_env() else { return };
    let client = make_client(&env.dsn, &env.reader_user, &env.reader_pass, "UTC", 100);
    let sid = |c: OracleCheckout| {
        tokio::task::spawn_blocking(move || {
            c.read_only().run(|conn| {
                let id: String = conn
                    .query_row_as("SELECT DBMS_SESSION.UNIQUE_SESSION_ID FROM DUAL", &[])
                    .map_err(|e| Error::Backend(e.to_string()))?;
                let fmt: String = conn
                    .query_row_as(
                        "SELECT VALUE FROM NLS_SESSION_PARAMETERS WHERE PARAMETER = :1",
                        &[&"NLS_DATE_FORMAT"],
                    )
                    .map_err(|e| Error::Backend(e.to_string()))?;
                assert_eq!(fmt, "YYYY-MM-DD HH24:MI:SS");
                Ok(id)
            })
        })
    };
    let first = sid(client.connector().checkout().await.unwrap())
        .await
        .unwrap()
        .unwrap();
    let second_checkout = client.connector().checkout().await.unwrap();
    let err = tokio::task::spawn_blocking(move || {
        second_checkout.read_only().run(|conn| {
            conn.query_row_as::<i64>("SELECT 1 FROM DSE_NO_SUCH_TABLE_WP01", &[])
                .map_err(|e| Error::Backend(format!("query: {e}")))
        })
    })
    .await
    .unwrap()
    .unwrap_err();
    assert!(err.to_string().contains("ORA-00942"), "{err}");
    let third = sid(client.connector().checkout().await.unwrap())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(first, third, "SQL error must not drop the pooled session");
}

#[tokio::test]
async fn pooled_success_rolls_back_uncommitted_work() {
    let Some(env) = load_env() else { return };
    let client = make_client(&env.dsn, &env.owner_user, &env.owner_pass, "UTC", 100);
    let first = client.connector().checkout().await.unwrap();
    tokio::task::spawn_blocking(move || {
        first.run(|conn| {
            conn.execute("CREATE TABLE DSE_POOL_ROLLBACK_TEST (V NUMBER)", &[])
                .map_err(|e| Error::Backend(e.to_string()))?;
            conn.execute("INSERT INTO DSE_POOL_ROLLBACK_TEST VALUES (1)", &[])
                .map_err(|e| Error::Backend(e.to_string()))?;
            Ok(())
        })
    })
    .await
    .unwrap()
    .unwrap();
    let second = client.connector().checkout().await.unwrap();
    tokio::task::spawn_blocking(move || {
        second.run(|conn| {
            let count: i64 = conn
                .query_row_as("SELECT COUNT(*) FROM DSE_POOL_ROLLBACK_TEST", &[])
                .map_err(|e| Error::Backend(e.to_string()))?;
            conn.execute("DROP TABLE DSE_POOL_ROLLBACK_TEST PURGE", &[])
                .map_err(|e| Error::Backend(e.to_string()))?;
            assert_eq!(count, 0);
            Ok(())
        })
    })
    .await
    .unwrap()
    .unwrap();
}

/// Use the normal hole reader and planner against an isolated real Oracle fixture.
#[tokio::test]
async fn hole_reads_and_planning_reuse_oracle_cursors() {
    let Some(env) = load_env() else { return };
    let suffix = env
        .owner_user
        .strip_prefix("DSE_IT_")
        .and_then(|name| name.strip_suffix("_MFG"))
        .filter(|s| {
            s.len() == 6
                && s.bytes()
                    .all(|b| b.is_ascii_uppercase() || b.is_ascii_digit())
        })
        .expect("run cursor instrumentation under with-oracle-users.sh");
    assert_eq!(env.dba_user, format!("DSE_IT_{suffix}_DBA"));
    let owner = owner_connect(&env);
    owner
        .execute(
            "CREATE TABLE PARSE_LOAD_BASE (ID NUMBER(18) NOT NULL PRIMARY KEY)",
            &[],
        )
        .unwrap();
    owner.execute(
        "CREATE TABLE PARSE_LOAD_CDC (ID NUMBER(18) NOT NULL, SERIAL_ID NUMBER(18) NOT NULL PRIMARY KEY, \
         OP_TYPE VARCHAR2(1) NOT NULL, CDC_CREATED_AT TIMESTAMP(6) NOT NULL)", &[],
    ).unwrap();
    owner
        .execute(
            "INSERT INTO PARSE_LOAD_BASE SELECT LEVEL FROM dual CONNECT BY LEVEL <= :1",
            &[&4098],
        )
        .unwrap();
    owner
        .execute(
            "INSERT INTO PARSE_LOAD_CDC SELECT ID, ID, 'I', SYSTIMESTAMP FROM PARSE_LOAD_BASE",
            &[],
        )
        .unwrap();
    owner.commit().unwrap();
    for table in ["PARSE_LOAD_BASE", "PARSE_LOAD_CDC"] {
        owner
            .execute(
                "BEGIN DBMS_STATS.GATHER_TABLE_STATS(USER, :1); END;",
                &[&table],
            )
            .unwrap();
        let grantee = dse_source_oracle::config::quote_ident(&env.dba_user).unwrap();
        owner
            .execute(&format!("GRANT SELECT ON {table} TO {grantee}"), &[])
            .unwrap();
    }
    let client = make_client(&env.dsn, &env.dba_user, &env.dba_pass, "UTC", 1024);
    let schema = client
        .source_schema(
            &env.owner_user,
            "PARSE_LOAD_BASE",
            Some(("PARSE_LOAD_CDC", CdcColumnNames::default())),
            &SourceSchemaOptions::default(),
        )
        .await
        .unwrap();
    let meta = client
        .table_metadata(&env.owner_user, "PARSE_LOAD_BASE")
        .await
        .unwrap();

    async fn hard_parses(client: &OracleClient) -> (u64, u64) {
        client.connector().checkout().await.unwrap().spawn(|conn| {
            conn.query_row_as(
                "SELECT m.sid, m.value FROM v$mystat m JOIN v$statname s ON s.statistic# = m.statistic# \
                 WHERE s.name = :1", &[&"parse count (hard)"],
            ).map_err(|e| Error::Backend(e.to_string()))
        }).await.unwrap().unwrap()
    }

    async fn exercise(
        client: &OracleClient,
        schema: &SourceSchema,
        meta: &dse_source_oracle::TableMeta,
        sizes: &[u64],
        chunks: &[usize],
        start: u64,
    ) {
        for &size in sizes {
            let mut tracker = Tracker::new(start);
            tracker.observe(
                &(1..=size).map(|n| start + n * 2).collect::<Vec<_>>(),
                Duration::ZERO,
            );
            for (in_limit, range_limit) in [(4096, 16), (0, 16)] {
                let batches = client
                    .read_cdc_holes(schema, &tracker, in_limit, range_limit)
                    .await
                    .unwrap();
                let ids: Vec<_> = batches.into_iter().flat_map(|b| b.serial_ids).collect();
                assert_eq!(
                    ids,
                    (0..size).map(|n| start + n * 2 + 1).collect::<Vec<_>>()
                );
            }
        }
        for &chunks in chunks {
            let mut req = PlanRequest::new(chunks as u64, "parse_load", chunks);
            req.target_chunks = Some(chunks);
            req.method = ChunkMethod::IndexFfs;
            let splits = client.plan_chunks(meta, &req).await.unwrap();
            assert_eq!(splits.len(), chunks);
        }
    }

    exercise(
        &client,
        &schema,
        &meta,
        &[1, 4, 5, 16, 17, 63, 64, 65, 256, 257, 1025, 2049],
        &[2, 3, 5, 7],
        0,
    )
    .await;
    let before = hard_parses(&client).await;
    exercise(
        &client,
        &schema,
        &meta,
        &[2, 3, 6, 15, 18, 62, 66, 255, 258, 1026, 2048],
        &[11, 13, 17, 19, 23],
        1,
    )
    .await;
    let after = hard_parses(&client).await;
    assert_eq!(before.0, after.0, "measure the same Oracle session");
    let parses = after.1 - before.1;

    let sql_pattern = format!("%\"{}\".\"PARSE_LOAD_%", env.owner_user);
    let username = env.dba_user.clone();
    let sql_rows: Vec<(String, u64, String)> = client
        .connector().checkout().await.unwrap().spawn(move |conn| {
            let rows = conn.query_as(
                "SELECT sql_id, loads, sql_text FROM v$sql WHERE parsing_schema_name = :1 AND sql_text LIKE :2",
                &[&username, &sql_pattern],
            ).map_err(|e| Error::Backend(e.to_string()))?;
            rows.map(|row| row.map_err(|e| Error::Backend(e.to_string()))).collect()
        }).await.unwrap().unwrap();
    let ids: std::collections::BTreeSet<_> =
        sql_rows.iter().map(|(id, _, _)| id.as_str()).collect();
    let texts = ids.len();
    let loads = sql_rows.iter().map(|(_, loads, _)| loads).sum::<u64>();
    eprintln!(
        "Oracle cursor regression: {texts} SQL IDs, {loads} cursor loads, {parses} hard parses"
    );
    assert_eq!(
        texts, 7,
        "expected three IN shapes, three BETWEEN shapes and one NTILE shape: {sql_rows:?}"
    );
    assert!(loads <= 21, "unexpected shared-pool cursor loads: {loads}");
    assert!(parses <= 4, "unexpected warm-session hard parses: {parses}");
}

/// fix-cursor: identifier binds keep one child cursor. The `oracle` crate binds `&str` as
/// `NVARCHAR2(len)` sized from the value, and a cached statement recreates the bind when a longer
/// value comes in, so the same text got new children per session history ("Bind mismatch",
/// up to 9 versions of the metadata queries in the dev PDB). `IdentBind` binds `VARCHAR2(128)`.
/// A run-unique copy of the preflight text, called from 3 fresh connections with identifier
/// lengths 3..100 in different orders: plain `&str` is only reported, `IdentBind` must stay at
/// one child (12 executions) with no `SYS_OP_C2C` in its plan; then the product's own
/// `run_table_preflight` (12 calls from 3 sessions) must touch one child only.
#[tokio::test]
async fn identifier_binds_keep_one_child_cursor_across_connections() {
    let Some(env) = load_env() else { return };
    // The reader user is unique per run; the clock separates reruns with kept users.
    let marker = format!(
        "{}_{}",
        env.reader_user.to_ascii_lowercase(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis()
    );
    let names: Vec<String> = [3usize, 30, 100, 17]
        .iter()
        .map(|n| format!("T{}", "X".repeat(n - 1)))
        .collect();
    let dba = make_client(&env.dsn, &env.dba_user, &env.dba_pass, "UTC", 100);
    // A fixed text per run and mode. The marker is a column alias (an identifier), not a
    // literal: texts differing only in a literal fail the chunk's V$SQL literal check.
    let plain_sql = format!(
        "SELECT num_rows AS {marker}_plain, last_analyzed FROM ALL_TABLES \
         WHERE owner = :1 AND table_name = :2"
    );
    let ident_sql = format!(
        "SELECT num_rows AS {marker}_ident, last_analyzed FROM ALL_TABLES \
         WHERE owner = :1 AND table_name = :2"
    );
    let (env2, plain_sql2, ident_sql2, names2) = (
        env.clone(),
        plain_sql.clone(),
        ident_sql.clone(),
        names.clone(),
    );
    tokio::task::spawn_blocking(move || {
        let run_plain = |conn_no: usize| {
            let conn = oracle::Connection::connect(&env2.reader_user, &env2.reader_pass, &env2.dsn)
                .expect("reader connect");
            // A different order per connection: short-then-long and long-then-short.
            let mut order = names2.clone();
            order.rotate_left(conn_no);
            for name in &order {
                match conn.query_row(&plain_sql2, &[&"SYS", &name.as_str()]) {
                    Ok(_) => {}
                    Err(e) if e.kind() == oracle::ErrorKind::NoDataFound => {}
                    Err(e) => panic!("plain: {e}"),
                }
            }
        };
        let run_ident = |conn_no: usize| {
            let conn = oracle::Connection::connect(&env2.reader_user, &env2.reader_pass, &env2.dsn)
                .expect("reader connect");
            let mut order = names2.clone();
            order.rotate_left(conn_no);
            for name in &order {
                match conn.query_row(
                    &ident_sql2,
                    &[
                        &dse_source_oracle::IdentBind("SYS"),
                        &dse_source_oracle::IdentBind(name),
                    ],
                ) {
                    Ok(_) => {}
                    Err(e) if e.kind() == oracle::ErrorKind::NoDataFound => {}
                    Err(e) => panic!("ident: {e}"),
                }
            }
        };
        run_plain(0);
        run_plain(1);
        run_plain(2);
        run_ident(0);
        run_ident(1);
        run_ident(2);
    })
    .await
    .unwrap();

    // Reuse one checked-out DBA connection for V$SQL child counts, SYS_OP_C2C plan check,
    // and the pre-flight baseline.
    let (plain_rows, ident_rows, converted, before) = dba
        .connector()
        .checkout()
        .await
        .unwrap()
        .spawn(move |conn| {
            let plain_rows = vsql_children_on(conn, &plain_sql)?;
            let ident_rows = vsql_children_on(conn, &ident_sql)?;
            // No implicit conversion of the dictionary columns: an `NVARCHAR2` bind against
            // `VARCHAR2` made Oracle filter `SYS_OP_C2C(U.NAME) = :1` on a full scan.
            let converted: Vec<String> = if let Some(sql_id) =
                ident_rows.values().next().map(|c| c.0.clone())
            {
                let rows = conn
                    .query_as(
                        "SELECT NVL(access_predicates, filter_predicates) FROM v$sql_plan \
                         WHERE sql_id = :1 AND (access_predicates LIKE :2 OR filter_predicates LIKE :2)",
                        &[&sql_id, &"%SYS_OP_C2C%"],
                    )
                    .map_err(|e| Error::Backend(e.to_string()))?;
                rows.map(|r| r.map_err(|e| Error::Backend(e.to_string())))
                    .collect::<Result<Vec<_>>>()?
            } else {
                Vec::new()
            };
            let before = vsql_children_on(conn, dse_source_oracle::PREFLIGHT_TABLE_SQL)?;
            Ok((plain_rows, ident_rows, converted, before))
        })
        .await
        .unwrap()
        .unwrap();

    let plain_execs: u64 = plain_rows.values().map(|c| c.2).sum();
    let ident_execs: u64 = ident_rows.values().map(|c| c.2).sum();
    eprintln!(
        "plain: {} child cursor(s), {plain_execs} executions",
        plain_rows.len()
    );
    eprintln!(
        "ident: {} child cursor(s), {ident_execs} executions",
        ident_rows.len()
    );
    let children = [
        ("plain", plain_rows.len(), plain_execs),
        ("ident", ident_rows.len(), ident_execs),
    ];
    assert_eq!(ident_execs, 12, "{children:?}");
    assert_eq!(
        ident_rows.len(),
        1,
        "identifier binds must share one child cursor across connections: {children:?}"
    );
    assert!(converted.is_empty(), "converted columns: {converted:?}");

    // The product statement itself: `run_table_preflight` from 3 separate pools (sessions) with
    // missing tables of 4 name lengths. This run may touch at most one child of the text (new,
    // reloaded, or with more executions); plain `&str` binds used two or more.
    let run_preflight_session = |conn_no: usize| {
        let env = env.clone();
        let mut order = names.clone();
        order.rotate_left(conn_no);
        async move {
            let client = make_client(&env.dsn, &env.reader_user, &env.reader_pass, "UTC", 100);
            let o = env.owner_user.clone();
            client
                .connector()
                .checkout()
                .await
                .unwrap()
                .spawn(move |conn| {
                    for name in order {
                        let rep = dse_source_oracle::run_table_preflight(
                            conn,
                            &o,
                            &name,
                            chrono_tz::UTC,
                        )?;
                        assert!(!rep.exists);
                    }
                    Ok(())
                })
                .await
                .unwrap()
                .unwrap();
        }
    };
    run_preflight_session(0).await;
    run_preflight_session(1).await;
    run_preflight_session(2).await;

    let after = dba
        .connector()
        .checkout()
        .await
        .unwrap()
        .spawn(|conn| vsql_children_on(conn, dse_source_oracle::PREFLIGHT_TABLE_SQL))
        .await
        .unwrap()
        .unwrap();
    let touched: Vec<_> = after
        .iter()
        .filter(|(addr, (_, loads, execs, ..))| {
            before
                .get(*addr)
                .is_none_or(|(_, l0, e0, ..)| l0 != loads || e0 != execs)
        })
        .collect();
    let execs: u64 = touched
        .iter()
        .map(|(addr, (_, loads, e, ..))| match before.get(*addr) {
            Some((_, l0, e0, ..)) if l0 == loads => e - e0,
            _ => *e,
        })
        .sum();
    eprintln!(
        "product ALL_TABLES preflight: {} child(ren) touched, {execs} executions",
        touched.len()
    );
    assert_eq!(
        touched.len(),
        1,
        "12 preflight calls from 3 sessions must use one child: before {before:?}, after {after:?}"
    );
    // A child reloaded during the run (aged out of the small dev shared pool: its address or
    // LOADS changes) restarts its counters, so the 12 executions are only exact without a reload.
    let reloaded = touched
        .iter()
        .any(|(addr, (_, loads, ..))| match before.get(*addr) {
            Some((_, l0, ..)) => l0 != loads,
            None => *loads > 1,
        });
    assert!(
        execs >= 12 || (reloaded && execs >= 1),
        "before {before:?}, after {after:?}"
    );
}

/// Review C2 (fix-cursor): snapshot index splits on an `NVARCHAR2` primary key whose values
/// lie outside common non-Unicode database charsets (Greek, CJK, a supplementary character).
/// The bounds must bind as `NVARCHAR2` (`NTextBind`): every key is read exactly once across the
/// splits, the plan compares `"K" >= :1` without `SYS_OP_C2C(:1)` (a `VARCHAR2` bind is
/// converted through the database charset, which loses these characters on `ZHT16BIG5` /
/// `WE8MSWIN1252`), and the two-bound statement keeps one child cursor across 3 sessions with
/// bounds of different lengths. The dev PDB is `AL32UTF8`, which holds every character, so
/// the loss itself cannot be reproduced here; the conversion in the plan is what shows it.
#[tokio::test]
async fn national_index_split_bounds_bind_as_nvarchar2() {
    let Some(env) = load_env() else { return };
    let owner = owner_connect(&env);
    let _ = owner.execute("DROP TABLE NK_BIND PURGE", &[]);
    owner
        .execute(
            "CREATE TABLE NK_BIND (K NVARCHAR2(20) PRIMARY KEY, V NUMBER(6) NOT NULL)",
            &[],
        )
        .unwrap();
    let keys = [
        "A",
        "B",
        "Z",
        "Ωz",
        "αβ",
        "αβγδεζηθ",
        "中",
        "中文鍵值",
        "日本語",
        "😀x",
        "𝔘nicode",
        "ｚ",
    ];
    for (i, k) in keys.iter().enumerate() {
        owner
            .execute(
                "INSERT INTO NK_BIND (K, V) VALUES (:1, :2)",
                &[&dse_source_oracle::NTextBind(k), &(i as i64)],
            )
            .unwrap();
    }
    owner.commit().unwrap();
    let grantee = dse_source_oracle::config::quote_ident(&env.dba_user).unwrap();
    owner
        .execute(&format!("GRANT SELECT ON NK_BIND TO {grantee}"), &[])
        .unwrap();
    // The keys in Oracle's binary order (AL16UTF16 code units).
    let ordered: Vec<String> = owner
        .query_as(
            "SELECT K FROM NK_BIND ORDER BY NLSSORT(K, 'NLS_SORT=BINARY')",
            &[],
        )
        .unwrap()
        .map(|r| r.unwrap())
        .collect();
    assert_eq!(ordered.len(), keys.len());
    let mut stored = ordered.clone();
    stored.sort();
    let mut want = keys.map(String::from).to_vec();
    want.sort();
    assert_eq!(stored, want, "NVARCHAR2 insert is lossless");

    // Cuts at every other key: bounds of 1 to 8 characters, all but "B" outside BIG5/1252.
    let cuts: Vec<String> = ordered.iter().skip(1).step_by(2).cloned().collect();
    let mut ranges = vec![(None, Some(cuts[0].clone()))];
    for w in cuts.windows(2) {
        ranges.push((Some(w[0].clone()), Some(w[1].clone())));
    }
    ranges.push((cuts.last().cloned(), None));

    let dba = make_client(&env.dsn, &env.dba_user, &env.dba_pass, "UTC", 100);
    let schema = dba
        .source_schema(
            &env.owner_user,
            "NK_BIND",
            None,
            &SourceSchemaOptions::default(),
        )
        .await
        .unwrap();
    let (two_bound_sql, binds) = dse_source_oracle::sql::build_snapshot_query(
        &schema.owner,
        &schema.table,
        &schema.read_columns(),
        None,
        &dse_core::SplitPayload::Index {
            column: "K".into(),
            lower: Some(serde_json::json!("a")),
            upper: Some(serde_json::json!("b")),
        },
    )
    .unwrap();
    assert!(
        binds
            .iter()
            .all(|b| matches!(b, dse_source_oracle::sql::BindValue::NString(_))),
        "{binds:?}"
    );
    let before = dba
        .connector()
        .checkout()
        .await
        .unwrap()
        .spawn({
            let sql = two_bound_sql.clone();
            move |conn| vsql_children_on(conn, &sql)
        })
        .await
        .unwrap()
        .unwrap();

    // 3 sessions (one pool each), the ranges in a different order per session.
    let run_split_session = |conn_no: usize| {
        let env = env.clone();
        let schema = schema.clone();
        let mut order = ranges.clone();
        order.rotate_left(conn_no);
        async move {
            let client = make_client(&env.dsn, &env.dba_user, &env.dba_pass, "UTC", 100);
            let mut rows = Vec::new();
            for (i, (lo, hi)) in order.into_iter().enumerate() {
                let split = dse_core::Split {
                    id: i as u64,
                    job_id: 1,
                    table: "nk_bind".into(),
                    partition: None,
                    payload: dse_core::SplitPayload::Index {
                        column: "K".into(),
                        lower: lo.map(serde_json::Value::String),
                        upper: hi.map(serde_json::Value::String),
                    },
                    estimated_rows: None,
                };
                let (batches, _) = client.read_snapshot_split(&schema, &split).await.unwrap();
                if conn_no == 0 {
                    for b in &batches {
                        let col = b.column(0).as_any().downcast_ref::<StringArray>().unwrap();
                        rows.extend((0..col.len()).map(|r| col.value(r).to_string()));
                    }
                }
            }
            rows
        }
    };
    let mut seen = run_split_session(0).await;
    run_split_session(1).await;
    run_split_session(2).await;
    seen.sort();
    assert_eq!(
        seen, want,
        "every NVARCHAR2 key read exactly once across the splits"
    );

    let after = dba
        .connector()
        .checkout()
        .await
        .unwrap()
        .spawn({
            let sql = two_bound_sql.clone();
            move |conn| vsql_children_on(conn, &sql)
        })
        .await
        .unwrap()
        .unwrap();
    let touched: Vec<_> = after
        .iter()
        .filter(|(addr, (_, loads, execs, ..))| {
            before
                .get(*addr)
                .is_none_or(|(_, l0, e0, ..)| l0 != loads || e0 != execs)
        })
        .collect();
    eprintln!(
        "NVARCHAR2 index split: {} child(ren) touched: {touched:?}",
        touched.len()
    );
    assert_eq!(
        touched.len(),
        1,
        "two-bound split statement from 3 sessions must use one child: {after:?}"
    );
    let predicates = plan_predicates(&dba, touched[0].1.0.clone()).await;
    eprintln!("NVARCHAR2 index split predicates: {predicates:?}");
    assert!(!predicates.is_empty());
    assert!(
        predicates.iter().all(|p| !p.contains("SYS_OP_C2C")),
        "an NVARCHAR2 bound must not be converted: {predicates:?}"
    );

    // Contrast: the same predicate with a VARCHAR2 bound (`TextBind`, the b12d867 bind) is
    // converted through the database charset: `SYS_OP_C2C(:1)`.
    let probe = format!(
        "SELECT K AS nk_bind_varchar2_probe FROM {}.NK_BIND WHERE K >= :1",
        dse_source_oracle::config::quote_ident(&env.owner_user).unwrap()
    );
    let (n, probe_id) = dba
        .connector()
        .checkout()
        .await
        .unwrap()
        .spawn(move |conn| {
            let n = conn
                .query(&probe, &[&dse_source_oracle::TextBind("中")])
                .map(|rows| rows.count())
                .map_err(|e| Error::Backend(e.to_string()))?;
            let probe_id = vsql_children_on(conn, &probe)?
                .into_values()
                .next()
                .expect("probe child")
                .0;
            Ok((n, probe_id))
        })
        .await
        .unwrap()
        .unwrap();
    assert!(n > 0);
    let vc_predicates = plan_predicates(&dba, probe_id).await;
    eprintln!("VARCHAR2 bound predicates: {vc_predicates:?}");
    assert!(
        vc_predicates.iter().any(|p| p.contains("SYS_OP_C2C(:1)")),
        "a VARCHAR2 bound is converted to the national charset: {vc_predicates:?}"
    );
    owner.execute("DROP TABLE NK_BIND PURGE", &[]).unwrap();
}

/// Access and filter predicates of every child plan of `sql_id` (`V$SQL_PLAN`).
async fn plan_predicates(dba: &OracleClient, sql_id: String) -> Vec<String> {
    dba.connector()
        .checkout()
        .await
        .unwrap()
        .spawn(move |conn| {
            let rows = conn
                .query_as(
                    "SELECT NVL(access_predicates, filter_predicates) FROM v$sql_plan \
                     WHERE sql_id = :1 AND (access_predicates IS NOT NULL \
                     OR filter_predicates IS NOT NULL)",
                    &[&sql_id],
                )
                .map_err(|e| Error::Backend(e.to_string()))?;
            rows.map(|r| r.map_err(|e| Error::Backend(e.to_string())))
                .collect()
        })
        .await
        .unwrap()
        .unwrap()
}

/// One `V$SQL` child: `(sql_id, loads, executions, parse_calls, buffer_gets, cpu_time,
/// rows_processed)`.
type VsqlChild = (String, u64, u64, u64, u64, u64, u64);

/// Per-child `V$SQL` counters of one exact statement text (any parsing schema), keyed by
/// `CHILD_ADDRESS`. Exact match: `LIKE` would treat every `_` in the text as a wildcard.
fn vsql_children_on(
    conn: &dse_source_oracle::OracleConn,
    sql_exact: &str,
) -> Result<std::collections::BTreeMap<String, VsqlChild>> {
    let rows = conn
        .query_as(
            "SELECT RAWTOHEX(child_address), sql_id, loads, executions, parse_calls, \
             buffer_gets, cpu_time, rows_processed \
             FROM v$sql \
             WHERE sql_text = SUBSTR(:1, 1, 1000) \
             AND DBMS_LOB.COMPARE(sql_fulltext, TO_CLOB(:2)) = 0",
            &[&sql_exact, &sql_exact],
        )
        .map_err(|e| Error::Backend(e.to_string()))?;
    let mut out = std::collections::BTreeMap::new();
    for r in rows {
        let (addr, id, loads, e, p, g, c, rp): (String, String, u64, u64, u64, u64, u64, u64) =
            r.map_err(|e| Error::Backend(e.to_string()))?;
        out.insert(addr, (id, loads, e, p, g, c, rp));
    }
    Ok(out)
}

#[tokio::test]
async fn table_preflight_live_and_vsql_profile() {
    let Some(env) = load_env() else {
        return;
    };
    let owner = oracle::Connection::connect(&env.owner_user, &env.owner_pass, &env.dsn)
        .expect("owner connect");
    let _ = owner.execute("DROP TABLE PREFLIGHT_IT_TBL PURGE", &[]);
    owner
        .execute(
            "CREATE TABLE PREFLIGHT_IT_TBL ( \
               ID NUMBER(18) NOT NULL PRIMARY KEY, \
               CODE VARCHAR2(32) NOT NULL UNIQUE, \
               UPDATED_AT TIMESTAMP(6) NOT NULL, \
               NOTE VARCHAR2(64) \
             )",
            &[],
        )
        .unwrap();
    owner
        .execute(
            "CREATE INDEX IDX_PF_UPDATED_AT ON PREFLIGHT_IT_TBL (UPDATED_AT)",
            &[],
        )
        .unwrap();
    owner
        .execute(
            "INSERT INTO PREFLIGHT_IT_TBL SELECT LEVEL, 'C' || LEVEL, SYSTIMESTAMP, 'ok' \
             FROM dual CONNECT BY LEVEL <= :1",
            &[&10],
        )
        .unwrap();
    owner.commit().unwrap();
    owner
        .execute(
            "BEGIN DBMS_STATS.GATHER_TABLE_STATS(USER, :1); END;",
            &[&"PREFLIGHT_IT_TBL"],
        )
        .unwrap();
    let grantee = dse_source_oracle::config::quote_ident(&env.reader_user).unwrap();
    owner
        .execute(
            &format!("GRANT SELECT ON PREFLIGHT_IT_TBL TO {grantee}"),
            &[],
        )
        .unwrap();

    let reader_client = make_client(&env.dsn, &env.reader_user, &env.reader_pass, "UTC", 100);
    let owner_name = env.owner_user.clone();

    // The three fixed-shape preflight statements and how often this test runs each: twice on the
    // existing table, once more (ALL_TABLES only) on the missing one.
    let specs: [(&str, &str, u64); 3] = [
        ("ALL_TABLES", dse_source_oracle::PREFLIGHT_TABLE_SQL, 3),
        (
            "ALL_CONSTRAINTS",
            dse_source_oracle::PREFLIGHT_CONSTRAINTS_SQL,
            2,
        ),
        (
            "ALL_IND_COLUMNS",
            dse_source_oracle::PREFLIGHT_LEADING_INDEXES_SQL,
            2,
        ),
    ];
    // Counters before the calls. The texts touch only public dictionary views, so their cursors
    // are shared by every schema and a child keeps the name of the schema that loaded it: an
    // earlier run's or another chunk's reader that still exists. Filtering on this run's
    // `parsing_schema_name` then misses this run's executions (integ34). So: every child of the
    // exact text, before and after.
    let dba_client = make_client(&env.dsn, &env.dba_user, &env.dba_pass, "UTC", 100);
    let specs_before: Vec<String> = specs.iter().map(|(_, s, _)| (*s).to_string()).collect();
    let before: Vec<std::collections::BTreeMap<String, VsqlChild>> = dba_client
        .connector()
        .checkout()
        .await
        .unwrap()
        .spawn(move |conn| {
            specs_before
                .iter()
                .map(|sql_exact| vsql_children_on(conn, sql_exact))
                .collect::<Result<Vec<_>>>()
        })
        .await
        .unwrap()
        .unwrap();

    // Run preflight twice on existing table + once on missing table to verify cursor reuse
    let o = owner_name.clone();
    let (reports, missing) = reader_client
        .connector()
        .checkout()
        .await
        .unwrap()
        .spawn(move |conn| {
            let mut reports = Vec::with_capacity(2);
            for _ in 0..2 {
                reports.push(dse_source_oracle::run_table_preflight(
                    conn,
                    &o,
                    "PREFLIGHT_IT_TBL",
                    chrono_tz::UTC,
                )?);
            }
            let missing = dse_source_oracle::run_table_preflight(
                conn,
                &o,
                "PREFLIGHT_IT_MISSING",
                chrono_tz::UTC,
            )?;
            Ok::<_, Error>((reports, missing))
        })
        .await
        .unwrap()
        .unwrap();

    let rep = &reports[0];
    assert!(rep.exists, "expected PREFLIGHT_IT_TBL to exist");
    assert_eq!(rep.num_rows, Some(10));
    assert!(rep.last_analyzed.is_some());
    assert_eq!(rep.primary_key, vec!["ID".to_string()]);
    assert_eq!(rep.unique_keys, vec![vec!["CODE".to_string()]]);
    assert!(rep.has_usable_watermark_index);
    assert!(
        rep.watermark_index_candidates
            .iter()
            .any(|c| c.column_name == "UPDATED_AT"),
        "expected UPDATED_AT in watermark_index_candidates: {:?}",
        rep.watermark_index_candidates
    );
    assert!(!missing.exists, "missing table must report exists=false");

    // V$SQL and V$SQL_PLAN metrics of the 3 fixed-shape preflight statements: this run's share
    // per child is `after - before`, or all of `after` when the child was (re)loaded since
    // (`LOADS` moved, or it is new: a reload resets the counters, and it happens at this run's
    // first execution on that child, so nothing of this run is lost).
    let reader_schema = env.reader_user.to_ascii_uppercase();
    eprintln!(
        "\n=== V$SQL PREFLIGHT LOAD PROFILE (schema={reader_schema}) ===\n\
         | Statement | SQL_ID | Execs | ParseCalls | BufferGets/Exec | CPU_us/Exec | Rows/Exec | Plan Operations |"
    );
    type PlanRow = (String, Option<String>, Option<String>);
    type VsqlMap = std::collections::BTreeMap<String, VsqlChild>;
    let specs_after: Vec<String> = specs.iter().map(|(_, s, _)| (*s).to_string()).collect();
    let after_and_plans: Vec<(VsqlMap, Vec<PlanRow>)> = dba_client
        .connector()
        .checkout()
        .await
        .unwrap()
        .spawn(move |conn| {
            let mut out = Vec::with_capacity(specs_after.len());
            for sql_exact in &specs_after {
                let after = vsql_children_on(conn, sql_exact)?;
                let sql_ids: std::collections::BTreeSet<_> =
                    after.values().map(|(id, ..)| id.clone()).collect();
                let plan_ops = if let Some(sid) = sql_ids.iter().next() {
                    let rows = conn
                        .query_as(
                            "SELECT operation, options, object_name \
                             FROM v$sql_plan \
                             WHERE sql_id = :1 AND child_number = 0 \
                             ORDER BY id",
                            &[sid],
                        )
                        .map_err(|e| Error::Backend(e.to_string()))?;
                    rows.map(|r| r.map_err(|e| Error::Backend(e.to_string())))
                        .collect::<Result<Vec<_>>>()?
                } else {
                    Vec::new()
                };
                out.push((after, plan_ops));
            }
            Ok::<_, Error>(out)
        })
        .await
        .unwrap()
        .unwrap();

    for (((label, _, calls), before), (after, plan_ops)) in
        specs.into_iter().zip(before).zip(after_and_plans)
    {
        let sql_ids: std::collections::BTreeSet<_> =
            after.values().map(|(id, ..)| id.clone()).collect();
        assert_eq!(
            sql_ids.len(),
            1,
            "expected exactly 1 SQL_ID (fixed shape, no literal variation) for {label}, got {after:?}"
        );
        let sql_id = sql_ids.into_iter().next().unwrap();
        let (mut execs, mut parses, mut gets, mut cpu, mut rows_proc) =
            (0u64, 0u64, 0u64, 0u64, 0u64);
        for (addr, (_, loads, e, p, g, c, r)) in &after {
            let base = match before.get(addr) {
                Some((_, l0, e0, p0, g0, c0, r0)) if l0 == loads => (*e0, *p0, *g0, *c0, *r0),
                _ => (0, 0, 0, 0, 0),
            };
            execs += e.saturating_sub(base.0);
            parses += p.saturating_sub(base.1);
            gets += g.saturating_sub(base.2);
            cpu += c.saturating_sub(base.3);
            rows_proc += r.saturating_sub(base.4);
        }
        let gets_per_exec = gets / execs.max(1);
        let cpu_per_exec = cpu / execs.max(1);
        let rows_per_exec = rows_proc / execs.max(1);
        let ops_summary: String = plan_ops
            .iter()
            .filter(|(op, _, _)| op != "SELECT STATEMENT")
            .take(8)
            .map(|(op, opt, obj)| match (opt, obj) {
                (Some(o), Some(n)) => format!("{op} {o}({n})"),
                (Some(o), None) => format!("{op} {o}"),
                (None, Some(n)) => format!("{op}({n})"),
                (None, None) => op.clone(),
            })
            .collect::<Vec<_>>()
            .join(" -> ");

        eprintln!(
            "| {label} | {sql_id} | {execs} | {parses} | {gets_per_exec} | {cpu_per_exec} | {rows_per_exec} | {ops_summary} |"
        );
        assert!(
            execs >= calls,
            "expected >={calls} executions for {label} (this run's calls), got {execs}: before {before:?}, after {after:?}"
        );
        assert!(
            rows_per_exec <= dse_source_oracle::PREFLIGHT_ROW_LIMIT as u64,
            "unbounded rows/exec for {label}: {rows_per_exec}"
        );
    }

    let _ = owner.execute("DROP TABLE PREFLIGHT_IT_TBL PURGE", &[]);
}

/// GSS (design 7.2) on a real table: a skewed ROWID plan (one split holds ~80% of the blocks),
/// four readers interleaved deterministically, idle readers take the unread tail of the big
/// split. Reads the exact row set once, with only the existing bound-only snapshot shapes, and
/// a bounded statement count (checked in `V$SQL`).
#[tokio::test]
async fn gss_tail_cuts_read_the_exact_row_set_with_bounded_statements() {
    use dse_core::rowid::RowIdCoord;
    use dse_core::{Split, SplitPayload};
    use dse_engine::{GssConfig, GssScheduler, SplitCuts};

    let Some(env) = load_env() else { return };
    let started = std::time::Instant::now();
    let owner = owner_connect(&env);
    let table = "GSS_SKEW";
    let _ = owner.execute(&format!("DROP TABLE {table} PURGE"), &[]);
    owner
        .execute(
            &format!(
                "CREATE TABLE {table} (ID NUMBER(18) NOT NULL PRIMARY KEY, PAD VARCHAR2(200)) PCTFREE 0"
            ),
            &[],
        )
        .unwrap();
    let total: i64 = 6_000;
    owner
        .execute(
            &format!(
                "INSERT INTO {table} SELECT LEVEL, RPAD('x', 150, 'x') FROM dual CONNECT BY LEVEL <= :1"
            ),
            &[&total],
        )
        .unwrap();
    // Delete a few rows so the expected set is not a dense range.
    owner
        .execute(&format!("DELETE FROM {table} WHERE MOD(ID, 97) = 0"), &[])
        .unwrap();
    owner.commit().unwrap();
    // Stats, so the optimizer does not add dynamic-sampling SQL to the V$SQL check.
    owner
        .execute(
            "BEGIN DBMS_STATS.GATHER_TABLE_STATS(USER, :1); END;",
            &[&table],
        )
        .unwrap();
    let reader_ident = dse_source_oracle::config::quote_ident(&env.reader_user).unwrap();
    owner
        .execute(&format!("GRANT SELECT ON {table} TO {reader_ident}"), &[])
        .unwrap();
    let mut want: Vec<i64> = owner
        .query_as::<i64>(&format!("SELECT ID FROM {table}"), &[])
        .unwrap()
        .map(|r| r.unwrap())
        .collect();
    want.sort_unstable();
    // Test-side layout: data object and the occupied blocks (linear numbers, ascending).
    let blocks: Vec<(u64, u64)> = owner
        .query_as::<(i64, i64)>(
            &format!(
                "SELECT DISTINCT DBMS_ROWID.ROWID_OBJECT(ROWID), \
                 DBMS_ROWID.ROWID_RELATIVE_FNO(ROWID) * 4194304 + DBMS_ROWID.ROWID_BLOCK_NUMBER(ROWID) \
                 FROM {table}"
            ),
            &[],
        )
        .unwrap()
        .map(|r| {
            let (o, l) = r.unwrap();
            (o as u64, l as u64)
        })
        .collect();
    let obj = blocks[0].0;
    assert!(blocks.iter().all(|(o, _)| *o == obj), "one data object");
    let mut linear: Vec<u64> = blocks.iter().map(|(_, l)| *l).collect();
    linear.sort_unstable();
    assert!(linear.len() >= 40, "need enough blocks: {}", linear.len());

    // Plan: open-ended guards (empty, unsteppable), one split with 80% of the blocks, eight
    // small ones. Estimates follow block counts, as a sampled plan would.
    let rows_per_block = want.len() as u64 / linear.len() as u64;
    let bound = |l: u64| RowIdCoord::block_start(obj, l).encode();
    let first = linear[0];
    let end = linear[linear.len() - 1] + 1;
    let big_end = linear[linear.len() * 8 / 10];
    let mut cuts = vec![first, big_end];
    let small = (end - big_end).div_ceil(8);
    let mut b = big_end + small;
    while b < end {
        cuts.push(b);
        b += small;
    }
    cuts.push(end);
    let mk = |id: u64, lower: Option<String>, upper: Option<String>, blocks: u64| Split {
        id,
        job_id: 1,
        table: table.into(),
        partition: None,
        payload: SplitPayload::RowId { lower, upper },
        estimated_rows: Some(blocks * rows_per_block),
    };
    let mut splits = vec![
        mk(1, None, Some(bound(first)), 0),
        mk(2, Some(bound(end)), None, 0),
    ];
    for (i, w) in cuts.windows(2).enumerate() {
        let n = linear.iter().filter(|l| **l >= w[0] && **l < w[1]).count() as u64;
        splits.push(mk(i as u64 + 3, Some(bound(w[0])), Some(bound(w[1])), n));
    }
    let n_splits = splits.len();

    let client = make_client(&env.dsn, &env.reader_user, &env.reader_pass, "UTC", 256);
    let meta = client.table_metadata(&env.owner_user, table).await.unwrap();
    let schema = SourceSchema::from_table_meta(
        &meta,
        client.connector().timezone(),
        &SourceSchemaOptions::default(),
    )
    .unwrap();
    let readers = 4;
    let gss_cfg = |cuts: bool| {
        let mut cfg = GssConfig::for_readers(readers, 64);
        cfg.min_piece_rows = 64;
        cfg.cuts = cuts;
        cfg
    };
    let steps_per_piece = gss_cfg(true).steps_per_piece as usize;
    let max_subdivisions = gss_cfg(true).max_subdivisions;

    // Load diff (docs/oracle-sql-audit.md): the same plan read the base way (one statement per
    // split, `cuts = false`) and with GSS; V$SQL deltas per SQL_ID for each pass, as the DBA
    // reader, for statements the reader parsed on this table.
    let dba = make_client(&env.dsn, &env.dba_user, &env.dba_pass, "UTC", 64);
    let pattern = format!("%\"{}\".\"{table}\"%", env.owner_user);
    let base_load = SqlLoad::snapshot(&dba, &env.reader_user, &pattern).await;
    let (base_got, base_statements, base_stats) = gss_read_pass(
        &client,
        &schema,
        GssScheduler::new(splits.clone(), SplitCuts::RowId, gss_cfg(false)),
        readers,
    )
    .await;
    let after_base = SqlLoad::snapshot(&dba, &env.reader_user, &pattern).await;
    let (got, statements, stats) = gss_read_pass(
        &client,
        &schema,
        GssScheduler::new(splits, SplitCuts::RowId, gss_cfg(true)),
        readers,
    )
    .await;
    let after_gss = SqlLoad::snapshot(&dba, &env.reader_user, &pattern).await;
    let base_delta = after_base.minus(&base_load);
    let gss_delta = after_gss.minus(&after_base);

    for (name, mut rows) in [("base", base_got), ("gss", got)] {
        rows.sort_unstable();
        let dups = rows.windows(2).filter(|w| w[0] == w[1]).count();
        rows.dedup();
        assert_eq!(dups, 0, "{name}: no row read twice");
        assert_eq!(rows, want, "{name}: exact row set");
    }
    assert_eq!(base_stats.subdivisions, 0);
    assert_eq!(base_statements, n_splits, "base: one statement per split");
    assert!(stats.subdivisions >= 1, "the big split was cut: {stats:?}");
    assert!(stats.subdivisions <= max_subdivisions);
    assert_eq!(stats.pieces, n_splits + stats.subdivisions);
    assert!(
        statements <= stats.pieces * steps_per_piece,
        "{statements} statements for {} pieces",
        stats.pieces
    );

    let plans = SqlLoad::plans(&dba, after_gss.ids()).await;
    let _ = owner.execute(&format!("DROP TABLE {table} PURGE"), &[]);
    eprintln!(
        "GSS load diff on {} rows, {n_splits} splits, {} cuts:",
        want.len(),
        stats.subdivisions
    );
    for (name, d) in [("base", &base_delta), ("gss", &gss_delta)] {
        for (id, l) in &d.by_id {
            eprintln!(
                "  {name:4} {id} execs={} gets/exec={:.1} cpu_us/exec={:.0} rows/exec={:.1} plan=[{}] {}",
                l.executions,
                l.per_exec(l.buffer_gets),
                l.per_exec(l.cpu_us),
                l.per_exec(l.rows),
                plans.get(id).map(|p| p.join("; ")).unwrap_or_default(),
                l.text
            );
        }
        let t = d.total();
        eprintln!(
            "  {name:4} TOTAL execs={} buffer_gets={} cpu_us={} rows={}",
            t.executions, t.buffer_gets, t.cpu_us, t.rows
        );
    }
    eprintln!("  elapsed {:?}", started.elapsed());

    // Only the three bound-only ROWID shapes (both, lower-only, upper-only), every one a
    // ROWID range scan, and every execution one of the statements counted above.
    let ids = after_gss.ids();
    assert!(
        ids.len() <= 3,
        "bound-only ROWID shapes only: {after_gss:?}"
    );
    assert!(
        after_gss
            .by_id
            .values()
            .all(|l| l.text.contains("ROWID") && l.text.contains("CHARTOROWID(:1)")),
        "{after_gss:?}"
    );
    for id in &ids {
        let ops = plans.get(id).cloned().unwrap_or_default();
        assert!(
            !ops.is_empty() && ops.iter().all(|o| o == "TABLE ACCESS BY ROWID RANGE"),
            "{id}: not a ROWID range scan: {ops:?}"
        );
    }
    let (b, g) = (base_delta.total(), gss_delta.total());
    assert_eq!(b.executions as usize, base_statements);
    assert_eq!(g.executions as usize, statements);
    assert_eq!((b.rows, g.rows), (want.len() as u64, want.len() as u64));
    // Stepping re-reads no block: total gets stay within a small per-statement overhead.
    assert!(
        g.buffer_gets <= b.buffer_gets + 8 * g.executions,
        "GSS buffer gets {} vs base {} ({} statements)",
        g.buffer_gets,
        b.buffer_gets,
        g.executions
    );
    assert!(started.elapsed() < Duration::from_secs(60));
}

/// Snapshot resume (design 7.2) on a real table: a GSS read records each finished piece in a
/// progress record and is stopped after a few pieces (the worker died); the resumed read
/// schedules only the unread ranges of the recorded plan. `V$SQL` before/after each pass: the
/// resumed pass processes exactly the rows no finished piece read, so finished ranges are not
/// read again, and the two passes together read every row once.
#[tokio::test]
async fn resumed_snapshot_reads_only_the_unfinished_ranges() {
    use dse_core::rowid::RowIdCoord;
    use dse_core::{Split, SplitPayload};
    use dse_engine::snapshot_resume::{ProgressLog, SnapshotProgress};
    use dse_engine::{GssConfig, GssScheduler, SplitCuts};

    let Some(env) = load_env() else { return };
    let started = std::time::Instant::now();
    let owner = owner_connect(&env);
    let table = "GSS_RESUME";
    let _ = owner.execute(&format!("DROP TABLE {table} PURGE"), &[]);
    owner
        .execute(
            &format!(
                "CREATE TABLE {table} (ID NUMBER(18) NOT NULL PRIMARY KEY, PAD VARCHAR2(200)) PCTFREE 0"
            ),
            &[],
        )
        .unwrap();
    let total: i64 = 6_000;
    owner
        .execute(
            &format!(
                "INSERT INTO {table} SELECT LEVEL, RPAD('x', 150, 'x') FROM dual CONNECT BY LEVEL <= :1"
            ),
            &[&total],
        )
        .unwrap();
    owner.commit().unwrap();
    owner
        .execute(
            "BEGIN DBMS_STATS.GATHER_TABLE_STATS(USER, :1); END;",
            &[&table],
        )
        .unwrap();
    let reader_ident = dse_source_oracle::config::quote_ident(&env.reader_user).unwrap();
    owner
        .execute(&format!("GRANT SELECT ON {table} TO {reader_ident}"), &[])
        .unwrap();
    let mut want: Vec<i64> = owner
        .query_as::<i64>(&format!("SELECT ID FROM {table}"), &[])
        .unwrap()
        .map(|r| r.unwrap())
        .collect();
    want.sort_unstable();
    let blocks: Vec<(u64, u64)> = owner
        .query_as::<(i64, i64)>(
            &format!(
                "SELECT DISTINCT DBMS_ROWID.ROWID_OBJECT(ROWID), \
                 DBMS_ROWID.ROWID_RELATIVE_FNO(ROWID) * 4194304 + DBMS_ROWID.ROWID_BLOCK_NUMBER(ROWID) \
                 FROM {table}"
            ),
            &[],
        )
        .unwrap()
        .map(|r| {
            let (o, l) = r.unwrap();
            (o as u64, l as u64)
        })
        .collect();
    let obj = blocks[0].0;
    assert!(blocks.iter().all(|(o, _)| *o == obj), "one data object");
    let mut linear: Vec<u64> = blocks.iter().map(|(_, l)| *l).collect();
    linear.sort_unstable();
    assert!(linear.len() >= 40, "need enough blocks: {}", linear.len());

    // Eight bounded splits of equal block counts plus the two open-ended guards.
    let rows_per_block = want.len() as u64 / linear.len() as u64;
    let bound = |l: u64| RowIdCoord::block_start(obj, l).encode();
    let (first, end) = (linear[0], linear[linear.len() - 1] + 1);
    let mut edges: Vec<u64> = (0..8).map(|i| linear[i * linear.len() / 8]).collect();
    edges.push(end);
    let mk = |id: u64, lower: Option<String>, upper: Option<String>, blocks: u64| Split {
        id,
        job_id: 1,
        table: table.into(),
        partition: None,
        payload: SplitPayload::RowId { lower, upper },
        estimated_rows: Some(blocks * rows_per_block),
    };
    let mut plan = vec![
        mk(1, None, Some(bound(first)), 0),
        mk(2, Some(bound(end)), None, 0),
    ];
    for (i, w) in edges.windows(2).enumerate() {
        let n = linear.iter().filter(|l| **l >= w[0] && **l < w[1]).count() as u64;
        plan.push(mk(i as u64 + 3, Some(bound(w[0])), Some(bound(w[1])), n));
    }

    let client = make_client(&env.dsn, &env.reader_user, &env.reader_pass, "UTC", 256);
    let meta = client.table_metadata(&env.owner_user, table).await.unwrap();
    let schema = SourceSchema::from_table_meta(
        &meta,
        client.connector().timezone(),
        &SourceSchemaOptions::default(),
    )
    .unwrap();
    let readers = 4;
    let cfg = || {
        let mut c = GssConfig::for_readers(readers, 64);
        c.min_piece_rows = 64;
        c
    };
    let store = Arc::new(dse_coord_local::Local::new(Arc::new(
        dse_engine::ManualClock::new(1_700_000_000_000),
    )));
    let log = ProgressLog::new(
        Arc::clone(&store) as _,
        "gss_resume",
        1,
        SnapshotProgress {
            job_id: 1,
            shadow: Some("live-1".into()),
            plan: plan.clone(),
            ..SnapshotProgress::default()
        },
    );
    log.save().await.unwrap();

    let dba = make_client(&env.dsn, &env.dba_user, &env.dba_pass, "UTC", 64);
    let pattern = format!("%\"{}\".\"{table}\"%", env.owner_user);
    let before = SqlLoad::snapshot(&dba, &env.reader_user, &pattern).await;
    // Attempt 1: stopped once 4 pieces finished.
    let sched = GssScheduler::new(plan.clone(), SplitCuts::RowId, cfg());
    let first_pass = resume_read_pass(&client, &schema, &sched, readers, &log, Some(4)).await;
    drop(sched);
    let after_first = SqlLoad::snapshot(&dba, &env.reader_user, &pattern).await;

    // Attempt 2: only the unread ranges of the recorded plan.
    let cp =
        dse_core::traits::StateStore::load(&*store, &dse_core::snapshot_progress_key("gss_resume"))
            .await
            .unwrap()
            .expect("progress record");
    let progress: SnapshotProgress = serde_json::from_value(cp.state).unwrap();
    assert_eq!(progress.plan, plan);
    assert!(progress.done_ranges() >= 1);
    let pieces = progress.unread();
    let sched = GssScheduler::with_roots(pieces, SplitCuts::RowId, cfg());
    let second_pass = resume_read_pass(&client, &schema, &sched, readers, &log, None).await;
    assert!(sched.is_drained());
    let after_second = SqlLoad::snapshot(&dba, &env.reader_user, &pattern).await;
    let (d1, d2) = (after_first.minus(&before), after_second.minus(&after_first));
    let _ = owner.execute(&format!("DROP TABLE {table} PURGE"), &[]);

    let finished_rows = first_pass.finished_rows.len() as u64;
    assert_eq!(
        finished_rows, progress.rows,
        "the record counts the finished rows"
    );
    assert!(finished_rows > 0 && finished_rows < want.len() as u64);
    // Every row exactly once over the finished pieces of attempt 1 and all of attempt 2.
    let mut rows = first_pass.finished_rows.clone();
    rows.extend(&second_pass.all_rows);
    rows.sort_unstable();
    let dups = rows.windows(2).filter(|w| w[0] == w[1]).count();
    assert_eq!(dups, 0, "a finished row was read again");
    assert_eq!(rows, want, "exact row set");

    let (t1, t2) = (d1.total(), d2.total());
    eprintln!(
        "snapshot resume on {} rows: attempt 1 (stopped after 4 pieces): execs={} rows={} \
         buffer_gets={} cpu_us={}; resume: execs={} rows={} buffer_gets={} cpu_us={}; \
         finished rows kept {finished_rows}; elapsed {:?}",
        want.len(),
        t1.executions,
        t1.rows,
        t1.buffer_gets,
        t1.cpu_us,
        t2.executions,
        t2.rows,
        t2.buffer_gets,
        t2.cpu_us,
        started.elapsed()
    );
    // V$SQL: the resumed pass ran exactly its statements and processed only unread rows.
    assert_eq!(t1.executions as usize, first_pass.statements);
    assert_eq!(t2.executions as usize, second_pass.statements);
    assert_eq!(t2.rows, want.len() as u64 - finished_rows);
    assert_eq!(t1.rows, first_pass.all_rows.len() as u64);
    assert!(
        d2.by_id
            .values()
            .all(|l| l.text.contains("ROWID") && l.text.contains("CHARTOROWID(:1)")),
        "bound-only ROWID shapes only: {d2:?}"
    );
    assert!(started.elapsed() < Duration::from_secs(60));
}

/// Rows of one [`resume_read_pass`].
struct ResumePass {
    /// Rows of pieces that finished (and were recorded).
    finished_rows: Vec<i64>,
    /// Every row read, finished pieces or not.
    all_rows: Vec<i64>,
    statements: usize,
}

/// [`gss_read_pass`] that records every finished piece in `log` and stops (as a dying worker)
/// once `stop_after` pieces finished.
async fn resume_read_pass(
    client: &OracleClient,
    schema: &SourceSchema,
    sched: &dse_engine::GssScheduler,
    readers: usize,
    log: &dse_engine::snapshot_resume::ProgressLog,
    stop_after: Option<usize>,
) -> ResumePass {
    let mut clock = vec![0u64; readers];
    let mut held: Vec<Option<(u64, Vec<i64>)>> = vec![None; readers];
    let mut live = vec![true; readers];
    let mut out = ResumePass {
        finished_rows: Vec::new(),
        all_rows: Vec::new(),
        statements: 0,
    };
    let mut finished = 0usize;
    while let Some(r) = (0..readers)
        .filter(|r| live[*r])
        .min_by_key(|r| (clock[*r], *r))
    {
        if stop_after.is_some_and(|n| finished >= n) {
            break;
        }
        match held[r].take() {
            None => match sched.acquire() {
                Some(l) => held[r] = Some((l.id, Vec::new())),
                None => live[r] = false,
            },
            Some((id, mut rows)) => match sched.next_step(id) {
                Some(step) => {
                    out.statements += 1;
                    clock[r] += 1;
                    let mut src = OracleSource::new(client.clone(), schema.clone());
                    while let Some(batch) = src.read(&step).await.unwrap() {
                        let ids = batch
                            .column(0)
                            .as_any()
                            .downcast_ref::<Int64Array>()
                            .expect("ID is Int64");
                        clock[r] += ids.len() as u64;
                        rows.extend(ids.iter().map(|v| v.unwrap()));
                    }
                    held[r] = Some((id, rows));
                }
                None => {
                    let done = sched.finish(id).expect("an active piece");
                    log.record(&done, rows.len() as u64).await.unwrap();
                    finished += 1;
                    out.finished_rows.extend(&rows);
                }
            },
        }
    }
    for (_, rows) in held.into_iter().flatten() {
        out.all_rows.extend(rows);
    }
    out.all_rows.extend(&out.finished_rows.clone());
    out
}

/// One read of a GSS plan by `readers` readers on a virtual clock (rows read): the least busy
/// reader acts next, so a reader of a big step stays busy longer, as in real time, but
/// deterministically. A reader that acquires nothing exits, as DataInit's writer tasks do.
/// Returns the IDs read, the statements run and the scheduler's counters.
async fn gss_read_pass(
    client: &OracleClient,
    schema: &SourceSchema,
    sched: dse_engine::GssScheduler,
    readers: usize,
) -> (Vec<i64>, usize, dse_engine::GssStats) {
    let mut clock = vec![0u64; readers];
    let mut held: Vec<Option<u64>> = vec![None; readers];
    let mut live = vec![true; readers];
    let mut got: Vec<i64> = Vec::new();
    let mut statements = 0usize;
    while let Some(r) = (0..readers)
        .filter(|r| live[*r])
        .min_by_key(|r| (clock[*r], *r))
    {
        match held[r] {
            None => match sched.acquire() {
                Some(l) => held[r] = Some(l.id),
                None => live[r] = false,
            },
            Some(id) => match sched.next_step(id) {
                Some(step) => {
                    statements += 1;
                    clock[r] += 1;
                    let mut src = OracleSource::new(client.clone(), schema.clone());
                    while let Some(batch) = src.read(&step).await.unwrap() {
                        let ids = batch
                            .column(0)
                            .as_any()
                            .downcast_ref::<Int64Array>()
                            .expect("ID is Int64");
                        clock[r] += ids.len() as u64;
                        got.extend(ids.iter().map(|v| v.unwrap()));
                    }
                }
                None => {
                    sched.finish(id);
                    held[r] = None;
                }
            },
        }
    }
    (got, statements, sched.stats())
}

/// Cumulative V$SQL counters of one SQL_ID.
#[derive(Debug, Clone, Default)]
struct StmtLoad {
    executions: u64,
    buffer_gets: u64,
    cpu_us: u64,
    rows: u64,
    text: String,
}

impl StmtLoad {
    fn per_exec(&self, v: u64) -> f64 {
        v as f64 / self.executions.max(1) as f64
    }
}

/// V$SQL counters by SQL_ID (optimizer recursive SQL excluded).
#[derive(Debug, Clone, Default)]
struct SqlLoad {
    by_id: std::collections::BTreeMap<String, StmtLoad>,
}

impl SqlLoad {
    async fn snapshot(dba: &OracleClient, parsing_user: &str, pattern: &str) -> Self {
        let (user, pattern) = (parsing_user.to_string(), pattern.to_string());
        let rows: Vec<(String, u64, u64, u64, u64, String)> = dba
            .connector()
            .checkout()
            .await
            .unwrap()
            .spawn(move |conn| {
                let rows = conn
                    .query_as(
                        "SELECT sql_id, SUM(executions), SUM(buffer_gets), SUM(cpu_time), \
                         SUM(rows_processed), MAX(SUBSTR(sql_text, 1, 200)) FROM v$sql \
                         WHERE parsing_schema_name = :1 AND sql_text LIKE :2 \
                         AND sql_text NOT LIKE :3 GROUP BY sql_id",
                        &[&user, &pattern, &"%OPT_DYN_SAMP%"],
                    )
                    .map_err(|e| Error::Backend(e.to_string()))?;
                rows.map(|row| row.map_err(|e| Error::Backend(e.to_string())))
                    .collect()
            })
            .await
            .unwrap()
            .unwrap();
        Self {
            by_id: rows
                .into_iter()
                .map(|(id, executions, buffer_gets, cpu_us, rows, text)| {
                    (
                        id,
                        StmtLoad {
                            executions,
                            buffer_gets,
                            cpu_us,
                            rows,
                            text,
                        },
                    )
                })
                .collect(),
        }
    }

    fn minus(&self, before: &Self) -> Self {
        let by_id = self
            .by_id
            .iter()
            .filter_map(|(id, a)| {
                let b = before.by_id.get(id).cloned().unwrap_or_default();
                let d = StmtLoad {
                    executions: a.executions.saturating_sub(b.executions),
                    buffer_gets: a.buffer_gets.saturating_sub(b.buffer_gets),
                    cpu_us: a.cpu_us.saturating_sub(b.cpu_us),
                    rows: a.rows.saturating_sub(b.rows),
                    text: a.text.clone(),
                };
                (d.executions > 0).then(|| (id.clone(), d))
            })
            .collect();
        Self { by_id }
    }

    fn total(&self) -> StmtLoad {
        self.by_id.values().fold(StmtLoad::default(), |mut t, l| {
            t.executions += l.executions;
            t.buffer_gets += l.buffer_gets;
            t.cpu_us += l.cpu_us;
            t.rows += l.rows;
            t
        })
    }

    fn ids(&self) -> Vec<String> {
        self.by_id.keys().cloned().collect()
    }

    /// Table and index access operations (`operation options`) of each SQL_ID's plans.
    async fn plans(
        dba: &OracleClient,
        ids: Vec<String>,
    ) -> std::collections::BTreeMap<String, Vec<String>> {
        dba.connector()
            .checkout()
            .await
            .unwrap()
            .spawn(move |conn| {
                let mut out = std::collections::BTreeMap::new();
                for id in ids {
                    let rows = conn
                        .query_as(
                            "SELECT DISTINCT operation || ' ' || options FROM v$sql_plan \
                             WHERE sql_id = :1 AND (operation LIKE :2 OR operation LIKE :3)",
                            &[&id, &"TABLE ACCESS%", &"INDEX%"],
                        )
                        .map_err(|e| Error::Backend(e.to_string()))?;
                    let ops: Vec<String> = rows
                        .map(|row| row.map_err(|e| Error::Backend(e.to_string())))
                        .collect::<Result<Vec<_>>>()?;
                    out.insert(id, ops);
                }
                Ok::<_, Error>(out)
            })
            .await
            .unwrap()
            .unwrap()
    }
}

/// BatchIncr on an exact-NUMBER watermark (review GC-04): bounds bind as integer positions
/// (value times `10^scale`) with the divisor bound too, for `NUMBER(12)` (scale 0) and
/// `NUMBER(18, 6)` with negative and fractional values; `MAX(wm) * 10^scale` reads the top.
#[tokio::test]
async fn number_watermark_incremental_window() {
    use arrow::array::Decimal128Array;
    let Some(env) = load_env() else { return };
    // (PARAM_ID, PARAM_VALUE in millionths): -1.5, 0.000001, 2.25, 7.
    let rows: [(i64, i64); 4] = [
        (9101, -1_500_000),
        (9102, 1),
        (9103, 2_250_000),
        (9104, 7_000_000),
    ];
    {
        let conn = owner_connect(&env);
        let lut = NaiveDate::from_ymd_opt(2026, 6, 1)
            .unwrap()
            .and_hms_opt(0, 0, 0)
            .unwrap();
        // Rerun-safe: drop leftovers of an earlier interrupted run first.
        conn.execute(
            "DELETE FROM EQP_PARAM WHERE PARAM_ID BETWEEN :1 AND :2",
            &[&9101i64, &9104i64],
        )
        .unwrap();
        for (id, micro) in &rows {
            conn.execute(
                "INSERT INTO EQP_PARAM (PARAM_ID, EQP_ID, PARAM_NAME, PARAM_VALUE, UNIT, \
                 LAST_UPDATE_TIME) VALUES (:1, :2, :3, :4 / :5, :6, :7)",
                &[id, &"EQP-NUM", &"WM", micro, &1_000_000i64, &"C", &lut],
            )
            .unwrap();
        }
        conn.commit().unwrap();
    }
    let client = make_client(&env.dsn, &env.reader_user, &env.reader_pass, "UTC", 100);
    let schema = client
        .source_schema(
            &env.owner_user,
            "EQP_PARAM",
            None,
            &SourceSchemaOptions::default(),
        )
        .await
        .unwrap();

    // NUMBER(12) -> Int64, scale 0: (9100, 9103] holds exactly 9101..=9103.
    let batches = client
        .read_incremental_number_window(&schema, "PARAM_ID", 9100, 9103)
        .await
        .unwrap();
    let mut ids: Vec<i64> = batches
        .iter()
        .flat_map(|b| {
            let a = b
                .column_by_name("PARAM_ID")
                .unwrap()
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .clone();
            (0..a.len()).map(move |i| a.value(i))
        })
        .collect();
    ids.sort_unstable();
    assert_eq!(ids, vec![9101, 9102, 9103]);

    // NUMBER(18, 6), scale 6: (-1.5, 2.25] as positions (-1_500_000, 2_250_000].
    let batches = client
        .read_incremental_number_window(&schema, "PARAM_VALUE", -1_500_000, 2_250_000)
        .await
        .unwrap();
    let mut got: Vec<(i64, i128)> = Vec::new();
    for b in &batches {
        let ids = b
            .column_by_name("PARAM_ID")
            .unwrap()
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        let vals = b
            .column_by_name("PARAM_VALUE")
            .unwrap()
            .as_any()
            .downcast_ref::<Decimal128Array>()
            .unwrap();
        for i in 0..b.num_rows() {
            if (9101..=9104).contains(&ids.value(i)) {
                got.push((ids.value(i), vals.value(i)));
            }
        }
    }
    got.sort_unstable();
    assert_eq!(got, vec![(9102, 1), (9103, 2_250_000)]);

    // MAX as an integer position through the reader account.
    let max_sql = dse_source_oracle::sql::build_number_watermark_max_query(
        &env.owner_user,
        "EQP_PARAM",
        "PARAM_VALUE",
    )
    .unwrap();
    let conn = client.connector().checkout().await.unwrap().read_only();
    let max: Option<i64> = conn
        .spawn(move |c| {
            c.query_row_as::<Option<i64>>(&max_sql, &[&1_000_000i64])
                .map_err(|e| Error::Backend(e.to_string()))
        })
        .await
        .unwrap()
        .unwrap();
    assert!(max.is_some_and(|m| m >= 7_000_000), "{max:?}");
    let conn = owner_connect(&env);
    conn.execute(
        "DELETE FROM EQP_PARAM WHERE PARAM_ID BETWEEN :1 AND :2",
        &[&9101i64, &9104i64],
    )
    .unwrap();
    conn.commit().unwrap();
}

/// Single-read BatchIncr round on an unindexed NUMBER watermark (design 6, round shapes):
/// the open-top window the engine sends (`lower` = W - overlap, `upper` = the 18-digit limit)
/// is one statement that reads the table once, and it streams in `batch_size` batches instead
/// of collecting the window.
#[tokio::test]
async fn unindexed_number_watermark_round_is_one_streamed_table_read() {
    let Some(env) = load_env() else { return };
    let owner = owner_connect(&env);
    owner
        .execute(
            "CREATE TABLE INCR_NOIDX (ID NUMBER(12) PRIMARY KEY, VER NUMBER(12) NOT NULL, \
             PAD VARCHAR2(100))",
            &[],
        )
        .unwrap();
    owner
        .execute(
            "INSERT INTO INCR_NOIDX SELECT LEVEL, LEVEL, RPAD('x', 100, 'x') FROM DUAL \
             CONNECT BY LEVEL <= :1",
            &[&20_000i64],
        )
        .unwrap();
    owner.commit().unwrap();
    owner
        .execute(
            "BEGIN DBMS_STATS.GATHER_TABLE_STATS(USER, :1); END;",
            &[&"INCR_NOIDX"],
        )
        .unwrap();
    let blocks: i64 = owner
        .query_row_as(
            "SELECT blocks FROM user_tables WHERE table_name = :1",
            &[&"INCR_NOIDX"],
        )
        .unwrap();
    let grantee = dse_source_oracle::config::quote_ident(&env.dba_user).unwrap();
    owner
        .execute(&format!("GRANT SELECT ON INCR_NOIDX TO {grantee}"), &[])
        .unwrap();

    let client = make_client(&env.dsn, &env.dba_user, &env.dba_pass, "UTC", 1024);
    let schema = client
        .source_schema(
            &env.owner_user,
            "INCR_NOIDX",
            None,
            &SourceSchemaOptions::default(),
        )
        .await
        .unwrap();
    let mut src = OracleSource::new(client.clone(), schema).with_watermark_column("VER");
    // A first round (lower open, sent as the negative limit) and a later one (W - overlap).
    let limit = 1_000_000_000_000_000_000i64;
    for (id, lower, want_rows) in [(1u64, -limit, 20_000usize), (2, 19_000, 1_000)] {
        let split = dse_core::Split {
            id,
            job_id: 1,
            table: "incr_noidx".into(),
            partition: None,
            payload: dse_core::SplitPayload::Watermark {
                lower: Some(serde_json::json!(lower)),
                upper: Some(serde_json::json!(limit)),
            },
            estimated_rows: None,
        };
        let (mut rows, mut batches) = (0usize, 0usize);
        while let Some(b) = src.read(&split).await.unwrap() {
            assert!(b.num_rows() <= 1024, "batches stay at batch_size");
            rows += b.num_rows();
            batches += 1;
        }
        assert_eq!(rows, want_rows);
        assert!(batches >= want_rows / 1024, "streamed: {batches} batches");
    }

    // V$SQL: one statement text over the table, one execution per round, one full read each.
    let pattern = format!("%\"{}\".\"INCR_NOIDX\"%", env.owner_user);
    let username = env.dba_user.clone();
    let rows: Vec<(String, i64, i64, String)> = client
        .connector()
        .checkout()
        .await
        .unwrap()
        .spawn(move |conn| {
            let rows = conn
                .query_as(
                    "SELECT s.sql_id, s.executions, s.buffer_gets, \
                     (SELECT LISTAGG(p.operation || ' ' || p.options || ' ') WITHIN GROUP (ORDER BY p.id) \
                        FROM v$sql_plan p WHERE p.sql_id = s.sql_id AND p.child_number = s.child_number) \
                     FROM v$sql s WHERE s.parsing_schema_name = :1 AND s.sql_text LIKE :2 \
                     AND s.command_type = :3",
                    &[&username, &pattern, &3i64],
                )
                .map_err(|e| Error::Backend(e.to_string()))?;
            rows.map(|r| r.map_err(|e| Error::Backend(e.to_string())))
                .collect()
        })
        .await
        .unwrap()
        .unwrap();
    eprintln!("unindexed single read: blocks={blocks} v$sql={rows:?}");
    assert_eq!(rows.len(), 1, "one statement shape: {rows:?}");
    let (_, execs, gets, plan) = &rows[0];
    assert_eq!(*execs, 2, "one execution per round");
    assert!(plan.contains("TABLE ACCESS FULL"), "{plan}");
    assert!(
        *gets <= 2 * (blocks + blocks / 2 + 64),
        "each round reads the table about once: {gets} gets for {blocks} blocks"
    );
    owner.execute("DROP TABLE INCR_NOIDX PURGE", &[]).unwrap();
}

/// Review rv-incr #2: a `TIMESTAMP WITH [LOCAL] TIME ZONE` watermark window read with a
/// session in `America/Los_Angeles` across the 2026-11-01 fall-back. The window
/// `(08:40Z, 09:15Z]` is `(01:40 PDT, 01:15 PST]` in wall clock: bound in the source zone it
/// was empty; bound in UTC it returns exactly the rows inside it.
#[tokio::test]
async fn zoned_time_watermark_window_across_dst_fall_back_reads_the_utc_range() {
    let Some(env) = load_env() else { return };
    let owner = owner_connect(&env);
    let grantee = dse_source_oracle::config::quote_ident(&env.dba_user).unwrap();
    let at = |h, m| {
        NaiveDate::from_ymd_opt(2026, 11, 1)
            .unwrap()
            .and_hms_opt(h, m, 0)
            .unwrap()
    };
    let rows = [
        (1i64, at(8, 30)),
        (2, at(8, 50)),
        (3, at(9, 0)),
        (4, at(9, 15)),
        (5, at(9, 20)),
    ];
    let client = make_client(
        &env.dsn,
        &env.dba_user,
        &env.dba_pass,
        "America/Los_Angeles",
        100,
    );
    for (table, ty) in [
        ("INCR_TSTZ", "TIMESTAMP(6) WITH TIME ZONE"),
        ("INCR_TSLTZ", "TIMESTAMP(6) WITH LOCAL TIME ZONE"),
    ] {
        owner
            .execute(
                &format!("CREATE TABLE {table} (ID NUMBER(12) PRIMARY KEY, WM {ty} NOT NULL)"),
                &[],
            )
            .unwrap();
        owner
            .execute(&format!("CREATE INDEX {table}_WM ON {table} (WM)"), &[])
            .unwrap();
        for (id, utc) in &rows {
            owner
                .execute(
                    &format!("INSERT INTO {table} (ID, WM) VALUES (:1, FROM_TZ(:2, 'UTC'))"),
                    &[id, utc],
                )
                .unwrap();
        }
        owner.commit().unwrap();
        owner
            .execute(&format!("GRANT SELECT ON {table} TO {grantee}"), &[])
            .unwrap();
        let schema = client
            .source_schema(
                &env.owner_user,
                table,
                None,
                &SourceSchemaOptions::default(),
            )
            .await
            .unwrap();
        let got = Arc::new(std::sync::Mutex::new(Vec::new()));
        let sink = Arc::clone(&got);
        client
            .read_incremental_time_range_each(
                &schema,
                "WM",
                at(8, 40).and_utc(),
                at(9, 15).and_utc(),
                move |b| {
                    let ids = b
                        .column_by_name("ID")
                        .unwrap()
                        .as_any()
                        .downcast_ref::<Int64Array>()
                        .unwrap();
                    sink.lock().unwrap().extend(ids.iter().flatten());
                    Ok(())
                },
            )
            .await
            .unwrap();
        let mut got = got.lock().unwrap().clone();
        got.sort_unstable();
        owner
            .execute(&format!("DROP TABLE {table} PURGE"), &[])
            .unwrap();
        assert_eq!(got, vec![2, 3, 4], "{table}: (08:40Z, 09:15Z]");
    }
}

/// Review rv-incr #7: an INVISIBLE index is not reported (the optimizer ignores it, so a
/// watermark on it gets the unindexed one-read round, not range splits of full scans); made
/// VISIBLE it is.
#[tokio::test]
async fn invisible_index_is_not_reported_as_usable() {
    let Some(env) = load_env() else { return };
    let owner = owner_connect(&env);
    owner
        .execute(
            "CREATE TABLE INCR_INVIS (ID NUMBER(12) PRIMARY KEY, VER NUMBER(12) NOT NULL)",
            &[],
        )
        .unwrap();
    owner
        .execute(
            "CREATE INDEX INCR_INVIS_VER ON INCR_INVIS (VER) INVISIBLE",
            &[],
        )
        .unwrap();
    let grantee = dse_source_oracle::config::quote_ident(&env.dba_user).unwrap();
    owner
        .execute(&format!("GRANT SELECT ON INCR_INVIS TO {grantee}"), &[])
        .unwrap();
    let client = make_client(&env.dsn, &env.dba_user, &env.dba_pass, "UTC", 100);
    let names = |m: &dse_source_oracle::TableMeta| {
        m.indexes.iter().map(|i| i.name.clone()).collect::<Vec<_>>()
    };
    let hidden = client
        .table_metadata_fresh(&env.owner_user, "INCR_INVIS")
        .await
        .unwrap();
    owner
        .execute("ALTER INDEX INCR_INVIS_VER VISIBLE", &[])
        .unwrap();
    let shown = client
        .table_metadata_fresh(&env.owner_user, "INCR_INVIS")
        .await
        .unwrap();
    owner.execute("DROP TABLE INCR_INVIS PURGE", &[]).unwrap();
    assert!(
        !names(&hidden).contains(&"INCR_INVIS_VER".to_string()),
        "{:?}",
        names(&hidden)
    );
    assert!(
        names(&shown).contains(&"INCR_INVIS_VER".to_string()),
        "{:?}",
        names(&shown)
    );
}
