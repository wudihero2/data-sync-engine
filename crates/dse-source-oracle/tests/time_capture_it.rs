//! Live Oracle integration tests for sequence-free CDC time capture (`--features it`).
//!
//! Covers:
//! - U-only trigger (PK-immutable) and B+U trigger with PK change (local `v_ts := SYSTIMESTAMP`)
//! - Missing `created_at` index rejection during schema discovery
//! - Fast-path range read, bucket counts, capped range estimate, ROWID list + truncation,
//!   and `MAX(created_at)` change probe
//! - Late-commit scenario (Session A uncommitted, Session B committed, read, A commits,
//!   bucket count increases, ROWID diff isolates A, `read_time_cdc_by_rowids` fetches A)
//! - Load-safety plan regression: `TIMESTAMP WITH TIME ZONE` bucket count, ROWID list,
//!   range estimate, and `MAX` change probe stay 100% index-only (no `TABLE ACCESS`).

#![cfg(feature = "it")]

use arrow::array::{Array, Int64Array, StringArray, TimestampMicrosecondArray};
use async_trait::async_trait;
use chrono::Utc;
use dse_core::traits::SecretProvider;
use dse_core::{Error, Result};
use dse_source_oracle::sql::{
    build_time_cdc_bucket_count_query, build_time_cdc_change_probe_queries,
    build_time_cdc_range_estimate_query, build_time_cdc_rowid_list_query,
};
use dse_source_oracle::{
    CdcTimeColumnNames, OracleClient, OracleColumnType, OracleConfig, OracleConnector,
    SourceSchemaOptions, TIME_CDC_BUCKET_SECS, TimeChangeProbeTarget,
};
use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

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

struct ItEnv {
    dsn: String,
    reader_user: String,
    reader_pass: String,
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
    let owner_user = std::env::var("DSE_ORACLE_OWNER").unwrap_or_else(|_| "DSE_IT_MFG".to_string());
    let owner_pass =
        std::env::var("DSE_ORACLE_OWNER_PASSWORD").unwrap_or_else(|_| "dse_it_owner".to_string());

    Some(ItEnv {
        dsn,
        reader_user,
        reader_pass,
        owner_user,
        owner_pass,
    })
}

fn rand_suffix() -> String {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    format!("{:08X}", (nanos ^ (std::process::id() as u128)) as u32)
}

fn make_client(env: &ItEnv, tz: &str) -> OracleClient {
    let mut cfg = OracleConfig::new("IT_TC", &env.dsn, &env.reader_user, "pw", tz);
    cfg.batch_size = 500;
    cfg.fetch_array_size = 500;
    let mut map = HashMap::new();
    map.insert("pw".into(), env.reader_pass.clone());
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

struct DropGuard {
    dsn: String,
    user: String,
    pass: String,
    tables: Vec<String>,
}

impl Drop for DropGuard {
    fn drop(&mut self) {
        if let Ok(conn) = oracle::Connection::connect(&self.user, &self.pass, &self.dsn) {
            for t in &self.tables {
                let _ = conn.execute(
                    &format!("DROP TABLE \"{t}\" CASCADE CONSTRAINTS PURGE"),
                    &[],
                );
            }
        }
    }
}

fn collect_rows(
    batches: &[dse_source_oracle::TimeCdcBatch],
) -> Vec<(String, String, i64, i64, String)> {
    let mut out = Vec::new();
    for tb in batches {
        let b = &tb.batch;
        let rids = b.column(0).as_any().downcast_ref::<StringArray>().unwrap();
        let ops = b.column(1).as_any().downcast_ref::<StringArray>().unwrap();
        let ts = b
            .column(2)
            .as_any()
            .downcast_ref::<TimestampMicrosecondArray>()
            .unwrap();
        let ids = b.column(3).as_any().downcast_ref::<Int64Array>().unwrap();
        let vals = b.column(4).as_any().downcast_ref::<StringArray>().unwrap();
        for i in 0..b.num_rows() {
            out.push((
                rids.value(i).to_string(),
                ops.value(i).to_string(),
                ts.value(i),
                ids.value(i),
                vals.value(i).to_string(),
            ));
        }
    }
    out
}

#[tokio::test]
async fn time_capture_u_only_bu_pk_change_and_late_commit() {
    let Some(env) = load_env() else { return };
    let suf = rand_suffix();
    let u_biz = format!("DSE_IT_TCU_{suf}");
    let u_cdc = format!("DSE_IT_TCU_Q_{suf}");
    let u_trg = format!("TRG_TCU_{suf}");
    let u_idx = format!("IDX_TCU_{suf}");

    let bu_biz = format!("DSE_IT_TCBU_{suf}");
    let bu_cdc = format!("DSE_IT_TCBU_Q_{suf}");
    let bu_trg = format!("TRG_TCBU_{suf}");
    let bu_idx = format!("IDX_TCBU_{suf}");

    let _guard = DropGuard {
        dsn: env.dsn.clone(),
        user: env.owner_user.clone(),
        pass: env.owner_pass.clone(),
        tables: vec![u_biz.clone(), u_cdc.clone(), bu_biz.clone(), bu_cdc.clone()],
    };

    let owner = owner_connect(&env);

    // 1. U-only business + queue table (no sequence, local v_ts := SYSTIMESTAMP)
    owner
        .execute(
            &format!("CREATE TABLE {u_biz} (ID NUMBER(12) PRIMARY KEY, VAL VARCHAR2(64) NOT NULL)"),
            &[],
        )
        .unwrap();
    owner
        .execute(
            &format!(
                "CREATE TABLE {u_cdc} (\
                    ID NUMBER(12) NOT NULL, \
                    VAL VARCHAR2(64) NOT NULL, \
                    CDC_CREATED_AT TIMESTAMP(6) NOT NULL, \
                    OP_TYPE CHAR(1) NOT NULL\
                 )"
            ),
            &[],
        )
        .unwrap();
    owner
        .execute(
            &format!("GRANT SELECT ON {u_biz} TO {}", env.reader_user),
            &[],
        )
        .unwrap();
    owner
        .execute(
            &format!("GRANT SELECT ON {u_cdc} TO {}", env.reader_user),
            &[],
        )
        .unwrap();

    let client = make_client(&env, "UTC");

    // Discovery MUST reject missing CDC_CREATED_AT index before index creation.
    let missing_idx_err = client
        .source_schema_time_cdc(
            &env.owner_user,
            &u_biz,
            &u_cdc,
            CdcTimeColumnNames::default(),
            &SourceSchemaOptions::default(),
        )
        .await
        .unwrap_err()
        .to_string();
    assert!(
        missing_idx_err.contains("index") && missing_idx_err.contains("CDC_CREATED_AT"),
        "expected missing-index error, got: {missing_idx_err}"
    );

    // Create the index and U-only trigger.
    owner
        .execute(
            &format!("CREATE INDEX {u_idx} ON {u_cdc} (CDC_CREATED_AT)"),
            &[],
        )
        .unwrap();
    owner
        .execute(
            &format!(
                "CREATE OR REPLACE TRIGGER {u_trg} \
                 AFTER INSERT OR UPDATE OR DELETE ON {u_biz} \
                 FOR EACH ROW \
                 DECLARE \
                   v_ts TIMESTAMP(6) := SYSTIMESTAMP; \
                 BEGIN \
                   IF INSERTING THEN \
                     INSERT INTO {u_cdc} (ID, VAL, CDC_CREATED_AT, OP_TYPE) \
                     VALUES (:NEW.ID, :NEW.VAL, v_ts, 'I'); \
                   ELSIF UPDATING THEN \
                     INSERT INTO {u_cdc} (ID, VAL, CDC_CREATED_AT, OP_TYPE) \
                     VALUES (:NEW.ID, :NEW.VAL, v_ts, 'U'); \
                   ELSIF DELETING THEN \
                     INSERT INTO {u_cdc} (ID, VAL, CDC_CREATED_AT, OP_TYPE) \
                     VALUES (:OLD.ID, :OLD.VAL, v_ts, 'D'); \
                   END IF; \
                 END;"
            ),
            &[],
        )
        .unwrap();

    let u_schema = client
        .source_schema_time_cdc(
            &env.owner_user,
            &u_biz,
            &u_cdc,
            CdcTimeColumnNames::default(),
            &SourceSchemaOptions::default(),
        )
        .await
        .unwrap();

    let lo_micros = (Utc::now() - chrono::Duration::minutes(5)).timestamp_micros();

    // Insert 2 rows + update 1 row -> U-only produces 3 queue rows (I, I, U).
    owner
        .execute(&format!("INSERT INTO {u_biz} VALUES (1, 'A')"), &[])
        .unwrap();
    owner
        .execute(&format!("INSERT INTO {u_biz} VALUES (2, 'B')"), &[])
        .unwrap();
    owner
        .execute(&format!("UPDATE {u_biz} SET VAL = 'A2' WHERE ID = 1"), &[])
        .unwrap();
    owner.commit().unwrap();

    let hi_micros = (Utc::now() + chrono::Duration::minutes(5)).timestamp_micros();

    let batches = client
        .read_time_cdc_range(&u_schema, lo_micros, hi_micros)
        .await
        .unwrap();
    let rows = collect_rows(&batches);
    assert_eq!(rows.len(), 3, "U-only should emit I, I, U without B");
    assert!(rows.iter().all(|(rid, _, _, _, _)| rid.len() == 18));
    assert_eq!(rows.iter().filter(|r| r.1 == "B").count(), 0);
    assert_eq!(rows.iter().filter(|r| r.1 == "U").count(), 1);

    let buckets = client
        .read_time_cdc_bucket_counts(&u_schema, lo_micros, hi_micros, TIME_CDC_BUCKET_SECS)
        .await
        .unwrap();
    let total_bucket_count: u64 = buckets.iter().map(|(_, c)| *c).sum();
    assert_eq!(total_bucket_count, 3);

    // Capped estimate & ROWID pagination/truncation
    assert_eq!(
        client
            .estimate_time_cdc_range_count(&u_schema, lo_micros, hi_micros, 2)
            .await
            .unwrap(),
        2
    );
    assert_eq!(
        client
            .estimate_time_cdc_range_count(&u_schema, lo_micros, hi_micros, 100)
            .await
            .unwrap(),
        3
    );
    let page_trunc = client
        .read_time_cdc_rowids(&u_schema, lo_micros, hi_micros, 2)
        .await
        .unwrap();
    assert_eq!(page_trunc.rowids.len(), 2);
    assert!(page_trunc.truncated);

    // Change probe
    let max_expected = rows.iter().map(|r| r.2).max().unwrap();
    let probe = client
        .time_change_probe(
            &[TimeChangeProbeTarget::new(
                "u_only",
                &env.owner_user,
                &u_cdc,
                "CDC_CREATED_AT",
                OracleColumnType::Timestamp { scale: 6 },
            )],
            32,
        )
        .await
        .unwrap();
    assert_eq!(probe.get("u_only").copied().flatten(), Some(max_expected));

    // 2. Late-commit scenario: Session A inserts uncommitted, Session B inserts & commits,
    //    reader snapshots buckets & ROWIDs, Session A commits, bucket count increases,
    //    ROWID diff isolates A's row, and fetch-by-ROWID returns A's row.
    let conn_a = owner_connect(&env);
    conn_a
        .execute(&format!("INSERT INTO {u_biz} VALUES (99, 'LATE_A')"), &[])
        .unwrap();
    // Ensure B's trigger fires strictly after A's trigger.
    tokio::time::sleep(Duration::from_millis(250)).await;

    owner
        .execute(&format!("INSERT INTO {u_biz} VALUES (100, 'FAST_B')"), &[])
        .unwrap();
    owner.commit().unwrap();

    let hi2 = (Utc::now() + chrono::Duration::minutes(5)).timestamp_micros();
    let before_buckets = client
        .read_time_cdc_bucket_counts(&u_schema, lo_micros, hi2, TIME_CDC_BUCKET_SECS)
        .await
        .unwrap();
    let before_total: u64 = before_buckets.iter().map(|(_, c)| *c).sum();
    assert_eq!(before_total, 4, "must see 3 initial + FAST_B, not LATE_A");

    let before_rids: HashSet<String> = client
        .read_time_cdc_rowids(&u_schema, lo_micros, hi2, 100)
        .await
        .unwrap()
        .rowids
        .into_iter()
        .collect();
    assert_eq!(before_rids.len(), 4);

    let b_rows = collect_rows(
        &client
            .read_time_cdc_range(&u_schema, lo_micros, hi2)
            .await
            .unwrap(),
    );
    let b_ts = b_rows.iter().find(|r| r.3 == 100).unwrap().2;

    // Now Session A commits late.
    conn_a.commit().unwrap();
    drop(conn_a);

    let after_buckets = client
        .read_time_cdc_bucket_counts(&u_schema, lo_micros, hi2, TIME_CDC_BUCKET_SECS)
        .await
        .unwrap();
    let after_total: u64 = after_buckets.iter().map(|(_, c)| *c).sum();
    assert_eq!(
        after_total,
        before_total + 1,
        "bucket count must increase by 1 after late commit"
    );

    let after_rids = client
        .read_time_cdc_rowids(&u_schema, lo_micros, hi2, 100)
        .await
        .unwrap()
        .rowids;
    let missing_rids: Vec<String> = after_rids
        .into_iter()
        .filter(|rid| !before_rids.contains(rid))
        .collect();
    assert_eq!(
        missing_rids.len(),
        1,
        "ROWID diff must isolate exactly A's row"
    );

    let backfilled = collect_rows(
        &client
            .read_time_cdc_by_rowids(&u_schema, &missing_rids)
            .await
            .unwrap(),
    );
    assert_eq!(backfilled.len(), 1);
    assert_eq!(backfilled[0].0, missing_rids[0]);
    assert_eq!(backfilled[0].1, "I");
    assert_eq!(backfilled[0].3, 99);
    assert_eq!(backfilled[0].4, "LATE_A");
    assert!(
        backfilled[0].2 < b_ts,
        "late-committed A ({}) must have older CDC_CREATED_AT than B ({b_ts})",
        backfilled[0].2
    );

    // 3. B+U table with a PK change: B and U share identical CDC_CREATED_AT.
    owner
        .execute(
            &format!(
                "CREATE TABLE {bu_biz} (ID NUMBER(12) PRIMARY KEY, VAL VARCHAR2(64) NOT NULL)"
            ),
            &[],
        )
        .unwrap();
    owner
        .execute(
            &format!(
                "CREATE TABLE {bu_cdc} (\
                    ID NUMBER(12) NOT NULL, \
                    VAL VARCHAR2(64) NOT NULL, \
                    CDC_CREATED_AT TIMESTAMP(6) NOT NULL, \
                    OP_TYPE CHAR(1) NOT NULL\
                 )"
            ),
            &[],
        )
        .unwrap();
    owner
        .execute(
            &format!("CREATE INDEX {bu_idx} ON {bu_cdc} (CDC_CREATED_AT)"),
            &[],
        )
        .unwrap();
    owner
        .execute(
            &format!(
                "CREATE OR REPLACE TRIGGER {bu_trg} \
                 AFTER INSERT OR UPDATE OR DELETE ON {bu_biz} \
                 FOR EACH ROW \
                 DECLARE \
                   v_ts TIMESTAMP(6) := SYSTIMESTAMP; \
                 BEGIN \
                   IF INSERTING THEN \
                     INSERT INTO {bu_cdc} (ID, VAL, CDC_CREATED_AT, OP_TYPE) \
                     VALUES (:NEW.ID, :NEW.VAL, v_ts, 'I'); \
                   ELSIF UPDATING THEN \
                     INSERT INTO {bu_cdc} (ID, VAL, CDC_CREATED_AT, OP_TYPE) \
                     VALUES (:OLD.ID, :OLD.VAL, v_ts, 'B'); \
                     INSERT INTO {bu_cdc} (ID, VAL, CDC_CREATED_AT, OP_TYPE) \
                     VALUES (:NEW.ID, :NEW.VAL, v_ts, 'U'); \
                   ELSIF DELETING THEN \
                     INSERT INTO {bu_cdc} (ID, VAL, CDC_CREATED_AT, OP_TYPE) \
                     VALUES (:OLD.ID, :OLD.VAL, v_ts, 'D'); \
                   END IF; \
                 END;"
            ),
            &[],
        )
        .unwrap();
    owner
        .execute(
            &format!("GRANT SELECT ON {bu_biz} TO {}", env.reader_user),
            &[],
        )
        .unwrap();
    owner
        .execute(
            &format!("GRANT SELECT ON {bu_cdc} TO {}", env.reader_user),
            &[],
        )
        .unwrap();

    owner
        .execute(&format!("INSERT INTO {bu_biz} VALUES (1, 'OLD')"), &[])
        .unwrap();
    owner.commit().unwrap();
    owner
        .execute(
            &format!("UPDATE {bu_biz} SET ID = 2, VAL = 'NEW' WHERE ID = 1"),
            &[],
        )
        .unwrap();
    owner.commit().unwrap();

    let bu_schema = client
        .source_schema_time_cdc(
            &env.owner_user,
            &bu_biz,
            &bu_cdc,
            CdcTimeColumnNames::default(),
            &SourceSchemaOptions::default(),
        )
        .await
        .unwrap();
    let bu_rows = collect_rows(
        &client
            .read_time_cdc_range(
                &bu_schema,
                lo_micros,
                (Utc::now() + chrono::Duration::minutes(5)).timestamp_micros(),
            )
            .await
            .unwrap(),
    );
    assert_eq!(bu_rows.len(), 3, "B+U PK update must emit I, B, U");
    let b_row = bu_rows.iter().find(|r| r.1 == "B").unwrap();
    let u_row = bu_rows.iter().find(|r| r.1 == "U").unwrap();
    assert_eq!((b_row.3, b_row.4.as_str()), (1, "OLD"));
    assert_eq!((u_row.3, u_row.4.as_str()), (2, "NEW"));
    assert_eq!(
        b_row.2, u_row.2,
        "B and U must share identical CDC_CREATED_AT"
    );
}

fn explain_plan(conn: &oracle::Connection, sql: &str) -> String {
    // STATEMENT_ID cannot be bound in EXPLAIN PLAN; PLAN_TABLE is a
    // session-private temporary table and the rows are deleted below, so a
    // fixed id is enough.
    let stmt_id = "DSE_IT_TC_PLAN";
    conn.execute(
        &format!("EXPLAIN PLAN SET STATEMENT_ID = 'DSE_IT_TC_PLAN' FOR {sql}"),
        &[],
    )
    .unwrap_or_else(|e| panic!("EXPLAIN PLAN failed for `{sql}`: {e}"));
    let rows = conn
        .query(
            "SELECT plan_table_output FROM TABLE(DBMS_XPLAN.DISPLAY(NULL, :1, 'BASIC'))",
            &[&stmt_id],
        )
        .unwrap();
    let mut lines = Vec::new();
    for r in rows {
        let line: String = r.unwrap().get(0).unwrap();
        lines.push(line);
    }
    let _ = conn.execute(
        "DELETE FROM PLAN_TABLE WHERE STATEMENT_ID = :1",
        &[&stmt_id],
    );
    let _ = conn.commit();
    lines.join("\n")
}

#[tokio::test]
async fn time_capture_tstz_index_only_plan_regression() {
    let Some(env) = load_env() else { return };
    let suf = rand_suffix();
    let tz_biz = format!("DSE_IT_TCTZ_{suf}");
    let tz_cdc = format!("DSE_IT_TCTZ_Q_{suf}");
    let tz_idx = format!("IDX_TCTZ_{suf}");

    let _guard = DropGuard {
        dsn: env.dsn.clone(),
        user: env.owner_user.clone(),
        pass: env.owner_pass.clone(),
        tables: vec![tz_biz.clone(), tz_cdc.clone()],
    };

    let owner = owner_connect(&env);
    owner
        .execute(
            &format!("CREATE TABLE {tz_biz} (ID NUMBER(12) PRIMARY KEY, VAL VARCHAR2(64))"),
            &[],
        )
        .unwrap();
    owner
        .execute(
            &format!(
                "CREATE TABLE {tz_cdc} (\
                    ID NUMBER(12) NOT NULL, \
                    VAL VARCHAR2(64), \
                    CDC_CREATED_AT TIMESTAMP(6) WITH TIME ZONE NOT NULL, \
                    OP_TYPE CHAR(1) NOT NULL\
                 )"
            ),
            &[],
        )
        .unwrap();
    owner
        .execute(
            &format!("CREATE INDEX {tz_idx} ON {tz_cdc} (CDC_CREATED_AT)"),
            &[],
        )
        .unwrap();

    // Populate 2,000 rows over 2 hours so a selective range picks INDEX RANGE SCAN
    // instead of a tiny-table full scan.
    owner
        .execute(
            &format!(
                "INSERT INTO {tz_cdc} (ID, VAL, CDC_CREATED_AT, OP_TYPE) \
                 SELECT LEVEL, 'V-' || LEVEL, \
                        FROM_TZ(TIMESTAMP '2026-12-22 10:00:00', '+08:00') + NUMTODSINTERVAL(LEVEL * 7200 / 2000, 'SECOND'), \
                        'I' \
                 FROM DUAL CONNECT BY LEVEL <= 2000"
            ),
            &[],
        )
        .unwrap();
    owner.commit().unwrap();
    owner
        .execute(
            &format!(
                "BEGIN DBMS_STATS.GATHER_TABLE_STATS(USER, '{tz_cdc}', cascade => TRUE); END;"
            ),
            &[],
        )
        .unwrap();
    owner
        .execute(
            &format!("GRANT SELECT ON {tz_biz} TO {}", env.reader_user),
            &[],
        )
        .unwrap();
    owner
        .execute(
            &format!("GRANT SELECT ON {tz_cdc} TO {}", env.reader_user),
            &[],
        )
        .unwrap();

    // 1. Schema discovery must recognize the TSTZ SYS_EXTRACT_UTC virtual index!
    let client = make_client(&env, "Asia/Taipei");
    let schema = client
        .source_schema_time_cdc(
            &env.owner_user,
            &tz_biz,
            &tz_cdc,
            CdcTimeColumnNames::default(),
            &SourceSchemaOptions::default(),
        )
        .await
        .unwrap();
    assert_eq!(
        schema.cdc_table().unwrap().created_at_type,
        OracleColumnType::TimestampTz { scale: 6 }
    );

    // 2. Load-safety plan assertions: bucket COUNT, ROWID list, range estimate, and MAX
    //    must ALL be index-only (no TABLE ACCESS) on TIMESTAMP WITH TIME ZONE!
    let tstz = OracleColumnType::TimestampTz { scale: 6 };
    let bucket_sql = build_time_cdc_bucket_count_query(
        &env.owner_user,
        &tz_cdc,
        "CDC_CREATED_AT",
        &tstz,
        TIME_CDC_BUCKET_SECS,
    )
    .unwrap();
    let rowid_sql =
        build_time_cdc_rowid_list_query(&env.owner_user, &tz_cdc, "CDC_CREATED_AT", &tstz).unwrap();
    let est_sql =
        build_time_cdc_range_estimate_query(&env.owner_user, &tz_cdc, "CDC_CREATED_AT", &tstz)
            .unwrap();
    let probe_sql = build_time_cdc_change_probe_queries(
        &[TimeChangeProbeTarget::new(
            "tz",
            &env.owner_user,
            &tz_cdc,
            "CDC_CREATED_AT",
            tstz,
        )],
        32,
    )
    .unwrap()
    .pop()
    .unwrap()
    .0;

    for (label, sql) in [
        ("TSTZ bucket count", bucket_sql.as_str()),
        ("TSTZ rowid list", rowid_sql.as_str()),
        ("TSTZ range estimate", est_sql.as_str()),
        ("TSTZ MAX change probe", probe_sql.as_str()),
    ] {
        let plan = explain_plan(&owner, sql);
        assert!(
            !plan.contains("TABLE ACCESS"),
            "{label} fell back to TABLE ACCESS!\nSQL: {sql}\nPlan:\n{plan}"
        );
        assert!(
            plan.contains("INDEX"),
            "{label} did not use an INDEX scan!\nSQL: {sql}\nPlan:\n{plan}"
        );
    }

    // 3. Functional check on TSTZ UTC conversion (10:00..12:00 +08:00 == 02:00..04:00 UTC)
    let lo_utc = chrono::DateTime::parse_from_rfc3339("2026-12-22T02:00:00Z")
        .unwrap()
        .timestamp_micros();
    let hi_utc = chrono::DateTime::parse_from_rfc3339("2026-12-22T04:00:00Z")
        .unwrap()
        .timestamp_micros();
    let buckets = client
        .read_time_cdc_bucket_counts(&schema, lo_utc, hi_utc, TIME_CDC_BUCKET_SECS)
        .await
        .unwrap();
    let sum: u64 = buckets.iter().map(|(_, c)| *c).sum();
    assert_eq!(sum, 2000);

    let max_probe = client
        .time_change_probe(
            &[TimeChangeProbeTarget::new(
                "tz",
                &env.owner_user,
                &tz_cdc,
                "CDC_CREATED_AT",
                OracleColumnType::TimestampTz { scale: 6 },
            )],
            32,
        )
        .await
        .unwrap();
    assert_eq!(max_probe.get("tz").copied().flatten(), Some(hi_utc));
}

#[tokio::test]
async fn time_capture_dst_and_timezone_correctness() {
    use chrono::NaiveDate;
    use dse_core::time_capture::{
        TimeCaptureConfig, TimeCaptureState, missing_rowids, on_backfill, on_fast_read, on_sweep,
        sweep_window, time_seq,
    };
    use std::collections::BTreeMap;

    let Some(env) = load_env() else { return };
    let suf = rand_suffix();
    let ts_biz = format!("DSE_IT_TCDST_TSB_{suf}");
    let ts_cdc = format!("DSE_IT_TCDST_TSQ_{suf}");
    let tz_biz = format!("DSE_IT_TCDST_TZB_{suf}");
    let tz_cdc = format!("DSE_IT_TCDST_TZQ_{suf}");
    let tp_biz = format!("DSE_IT_TCDST_TPB_{suf}");
    let tp_cdc = format!("DSE_IT_TCDST_TPQ_{suf}");

    let _guard = DropGuard {
        dsn: env.dsn.clone(),
        user: env.owner_user.clone(),
        pass: env.owner_pass.clone(),
        tables: vec![
            ts_cdc.clone(),
            ts_biz.clone(),
            tz_cdc.clone(),
            tz_biz.clone(),
            tp_cdc.clone(),
            tp_biz.clone(),
        ],
    };

    let owner = owner_connect(&env);
    for (biz, cdc, ts_type, idx_prefix) in [
        (&ts_biz, &ts_cdc, "TIMESTAMP(6)", "IDX_DST_TS"),
        (
            &tz_biz,
            &tz_cdc,
            "TIMESTAMP(6) WITH TIME ZONE",
            "IDX_DST_TZ",
        ),
        (&tp_biz, &tp_cdc, "TIMESTAMP(6)", "IDX_DST_TP"),
    ] {
        owner
            .execute(
                &format!("CREATE TABLE {biz} (ID NUMBER(10) PRIMARY KEY, VAL VARCHAR2(32))"),
                &[],
            )
            .unwrap();
        owner
            .execute(
                &format!(
                    "CREATE TABLE {cdc} (\
                       CDC_CREATED_AT {ts_type} NOT NULL, \
                       OP_TYPE CHAR(1) NOT NULL, \
                       ID NUMBER(10) NOT NULL, \
                       VAL VARCHAR2(32)\
                     )"
                ),
                &[],
            )
            .unwrap();
        owner
            .execute(
                &format!("CREATE INDEX {idx_prefix}_{suf} ON {cdc} (CDC_CREATED_AT)"),
                &[],
            )
            .unwrap();
        owner
            .execute(
                &format!("GRANT SELECT ON {biz} TO {}", env.reader_user),
                &[],
            )
            .unwrap();
        owner
            .execute(
                &format!("GRANT SELECT ON {cdc} TO {}", env.reader_user),
                &[],
            )
            .unwrap();
    }

    let naive_micros = |y: i32, mo: u32, d: u32, h: u32, mi: u32, s: u32| -> i64 {
        NaiveDate::from_ymd_opt(y, mo, d)
            .unwrap()
            .and_hms_opt(h, mi, s)
            .unwrap()
            .and_utc()
            .timestamp_micros()
    };

    // -------------------------------------------------------------------------
    // 1. America/Los_Angeles + TIMESTAMP(6) (fall-back 2026-11-01 + spring-forward 2026-03-08)
    // -------------------------------------------------------------------------
    for (ts_lit, id, val) in [
        ("2026-11-01 00:55:10", 1, "PRE_FB"),
        ("2026-11-01 01:15:10", 2, "FB_PDT_1"),
        ("2026-11-01 01:15:20", 3, "FB_PST_1"),
        ("2026-11-01 01:45:10", 4, "FB_PDT_2"),
        ("2026-11-01 01:45:20", 5, "FB_PST_2"),
        ("2026-11-01 02:05:10", 6, "POST_FB"),
        ("2026-03-08 01:55:10", 7, "PRE_GAP"),
        ("2026-03-08 03:05:10", 8, "POST_GAP"),
    ] {
        owner
            .execute(
                &format!(
                    "INSERT INTO {ts_cdc} VALUES \
                     (TO_TIMESTAMP(:1, 'YYYY-MM-DD HH24:MI:SS'), 'I', :2, :3)"
                ),
                &[&ts_lit, &id, &val],
            )
            .unwrap();
    }
    owner.commit().unwrap();

    let la_client = make_client(&env, "America/Los_Angeles");
    let ts_schema = la_client
        .source_schema_time_cdc(
            &env.owner_user,
            &ts_biz,
            &ts_cdc,
            CdcTimeColumnNames::default(),
            &SourceSchemaOptions::default(),
        )
        .await
        .unwrap();

    // Contiguous native-local sub-windows across fall-back return all 6 rows exactly once.
    let fb_lo = naive_micros(2026, 11, 1, 0, 50, 0);
    let fb_mid = naive_micros(2026, 11, 1, 1, 30, 0);
    let fb_hi = naive_micros(2026, 11, 1, 2, 10, 0);
    let b1 = la_client
        .read_time_cdc_range(&ts_schema, fb_lo, fb_mid)
        .await
        .unwrap();
    let b2 = la_client
        .read_time_cdc_range(&ts_schema, fb_mid, fb_hi)
        .await
        .unwrap();
    let total_warnings: usize = b1
        .iter()
        .chain(b2.iter())
        .map(|b| b.dst_warnings.len())
        .sum();
    assert_eq!(
        total_warnings, 4,
        "4 rows inside 01:00..02:00 must emit DST ambiguity warnings"
    );
    let fb_rows: Vec<_> = collect_rows(&b1)
        .into_iter()
        .chain(collect_rows(&b2))
        .collect();
    assert_eq!(fb_rows.len(), 6);
    let fb_ids: HashSet<i64> = fb_rows.iter().map(|r| r.3).collect();
    assert_eq!(fb_ids, HashSet::from([1, 2, 3, 4, 5, 6]));

    // Bucket counts match native-local minute buckets.
    let fb_buckets: BTreeMap<i64, u64> = la_client
        .read_time_cdc_bucket_counts(&ts_schema, fb_lo, fb_hi, TIME_CDC_BUCKET_SECS)
        .await
        .unwrap()
        .into_iter()
        .collect();
    assert_eq!(
        fb_buckets,
        BTreeMap::from([
            (naive_micros(2026, 11, 1, 0, 55, 0), 1),
            (naive_micros(2026, 11, 1, 1, 15, 0), 2),
            (naive_micros(2026, 11, 1, 1, 45, 0), 2),
            (naive_micros(2026, 11, 1, 2, 5, 0), 1),
        ])
    );

    // ROWID diff finds a deliberately omitted row inside the ambiguous 01:15 bucket,
    // and TimeCaptureState sweep + backfill converges cleanly.
    let bkt_0115_lo = naive_micros(2026, 11, 1, 1, 15, 0) - 1;
    let bkt_0115_hi = naive_micros(2026, 11, 1, 1, 16, 0) - 1;
    let page = la_client
        .read_time_cdc_rowids(&ts_schema, bkt_0115_lo, bkt_0115_hi, 100)
        .await
        .unwrap();
    assert_eq!(page.rowids.len(), 2);
    let simulated_doris = vec![page.rowids[0].clone()];
    let missing = missing_rowids(&page.rowids, &simulated_doris);
    assert_eq!(missing, vec![page.rowids[1].clone()]);
    let fetched = collect_rows(
        &la_client
            .read_time_cdc_by_rowids(&ts_schema, &missing)
            .await
            .unwrap(),
    );
    assert_eq!(fetched.len(), 1);
    assert_eq!(fetched[0].0, page.rowids[1]);

    // Verify TimeCaptureState sweep converges when 1 row was missed in 01:15 bucket.
    let tc_cfg = TimeCaptureConfig::default();
    let mut tc_st = TimeCaptureState::new(fb_lo);
    let mut initial_ledger = fb_buckets.clone();
    *initial_ledger
        .get_mut(&naive_micros(2026, 11, 1, 1, 15, 0))
        .unwrap() = 1;
    on_fast_read(&mut tc_st, &tc_cfg, (fb_lo, fb_hi), &initial_ledger).unwrap();
    let sw = sweep_window(&tc_st, fb_hi, &tc_cfg).unwrap();
    let sw_out = on_sweep(&mut tc_st, &tc_cfg, &sw, 100_000, &fb_buckets).unwrap();
    assert!(sw_out.deleted_buckets.is_empty());
    assert_eq!(
        sw_out.mismatched_buckets,
        vec![(naive_micros(2026, 11, 1, 1, 15, 0), 2, 1)]
    );
    on_backfill(
        &mut tc_st,
        &tc_cfg,
        naive_micros(2026, 11, 1, 1, 15, 0),
        1,
        1,
    )
    .unwrap();
    assert_eq!(
        tc_st.ledger.get(&naive_micros(2026, 11, 1, 1, 15, 0)),
        Some(&2)
    );

    // Spring-forward gap (2026-03-08 01:55 -> 03:05): every row read once, 0 warnings, strictly monotonic time_seq.
    let sp_lo = naive_micros(2026, 3, 8, 1, 50, 0);
    let sp_hi = naive_micros(2026, 3, 8, 3, 10, 0);
    let sp_batches = la_client
        .read_time_cdc_range(&ts_schema, sp_lo, sp_hi)
        .await
        .unwrap();
    assert_eq!(
        sp_batches
            .iter()
            .map(|b| b.dst_warnings.len())
            .sum::<usize>(),
        0
    );
    let sp_rows = collect_rows(&sp_batches);
    assert_eq!(sp_rows.len(), 2);
    let sp_pre_ts = sp_rows.iter().find(|r| r.3 == 7).unwrap().2;
    let sp_post_ts = sp_rows.iter().find(|r| r.3 == 8).unwrap().2;
    assert!(
        time_seq(1, sp_post_ts, None, 0).unwrap() > time_seq(1, sp_pre_ts, None, 0).unwrap(),
        "spring-forward time_seq must be strictly monotonic"
    );

    // -------------------------------------------------------------------------
    // 2. America/Los_Angeles + TIMESTAMP(6) WITH TIME ZONE (unambiguous UTC buckets)
    // -------------------------------------------------------------------------
    for (ts_lit, id, val) in [
        ("2026-11-01 01:30:10 -07:00", 11, "TZ_PDT"), // 08:30:10 UTC
        ("2026-11-01 01:30:10 -08:00", 12, "TZ_PST"), // 09:30:10 UTC
        ("2026-03-08 01:55:10 -08:00", 13, "TZ_SP1"), // 09:55:10 UTC
        ("2026-03-08 03:05:10 -07:00", 14, "TZ_SP2"), // 10:05:10 UTC
    ] {
        owner
            .execute(
                &format!(
                    "INSERT INTO {tz_cdc} VALUES \
                     (TO_TIMESTAMP_TZ(:1, 'YYYY-MM-DD HH24:MI:SS TZH:TZM'), 'I', :2, :3)"
                ),
                &[&ts_lit, &id, &val],
            )
            .unwrap();
    }
    owner.commit().unwrap();

    let tz_schema = la_client
        .source_schema_time_cdc(
            &env.owner_user,
            &tz_biz,
            &tz_cdc,
            CdcTimeColumnNames::default(),
            &SourceSchemaOptions::default(),
        )
        .await
        .unwrap();

    let tz_fb_lo = naive_micros(2026, 11, 1, 8, 0, 0);
    let tz_fb_hi = naive_micros(2026, 11, 1, 10, 0, 0);
    let tz_batches = la_client
        .read_time_cdc_range(&tz_schema, tz_fb_lo, tz_fb_hi)
        .await
        .unwrap();
    assert_eq!(
        tz_batches
            .iter()
            .map(|b| b.dst_warnings.len())
            .sum::<usize>(),
        0
    );
    let tz_rows = collect_rows(&tz_batches);
    assert_eq!(tz_rows.len(), 2);
    let pdt_ts = tz_rows.iter().find(|r| r.3 == 11).unwrap().2;
    let pst_ts = tz_rows.iter().find(|r| r.3 == 12).unwrap().2;
    assert_eq!(
        pst_ts - pdt_ts,
        3_600_000_000,
        "PST row must be exactly +1h after PDT row in UTC"
    );
    assert!(time_seq(1, pst_ts, None, 0).unwrap() > time_seq(1, pdt_ts, None, 0).unwrap());

    let tz_buckets: BTreeMap<i64, u64> = la_client
        .read_time_cdc_bucket_counts(&tz_schema, tz_fb_lo, tz_fb_hi, TIME_CDC_BUCKET_SECS)
        .await
        .unwrap()
        .into_iter()
        .collect();
    assert_eq!(
        tz_buckets,
        BTreeMap::from([
            (naive_micros(2026, 11, 1, 8, 30, 0), 1),
            (naive_micros(2026, 11, 1, 9, 30, 0), 1),
        ])
    );

    // -------------------------------------------------------------------------
    // 3. Asia/Taipei + TIMESTAMP(6) (no-DST control)
    // -------------------------------------------------------------------------
    for (ts_lit, id, val) in [
        ("2026-11-01 01:15:10", 21, "TPE_1"),
        ("2026-11-01 01:45:10", 22, "TPE_2"),
    ] {
        owner
            .execute(
                &format!(
                    "INSERT INTO {tp_cdc} VALUES \
                     (TO_TIMESTAMP(:1, 'YYYY-MM-DD HH24:MI:SS'), 'I', :2, :3)"
                ),
                &[&ts_lit, &id, &val],
            )
            .unwrap();
    }
    owner.commit().unwrap();

    let tpe_client = make_client(&env, "Asia/Taipei");
    let tp_schema = tpe_client
        .source_schema_time_cdc(
            &env.owner_user,
            &tp_biz,
            &tp_cdc,
            CdcTimeColumnNames::default(),
            &SourceSchemaOptions::default(),
        )
        .await
        .unwrap();
    let tp_batches = tpe_client
        .read_time_cdc_range(&tp_schema, fb_lo, fb_hi)
        .await
        .unwrap();
    assert_eq!(
        tp_batches
            .iter()
            .map(|b| b.dst_warnings.len())
            .sum::<usize>(),
        0
    );
    let tp_rows = collect_rows(&tp_batches);
    assert_eq!(tp_rows.len(), 2);
    let tp1_ts = tp_rows.iter().find(|r| r.3 == 21).unwrap().2;
    let tp2_ts = tp_rows.iter().find(|r| r.3 == 22).unwrap().2;
    // 2026-11-01 01:15:10 +08:00 == 2026-10-31 17:15:10 UTC
    assert_eq!(tp1_ts, naive_micros(2026, 10, 31, 17, 15, 10));
    assert!(time_seq(1, tp2_ts, None, 0).unwrap() > time_seq(1, tp1_ts, None, 0).unwrap());
    let tp_buckets: BTreeMap<i64, u64> = tpe_client
        .read_time_cdc_bucket_counts(&tp_schema, fb_lo, fb_hi, TIME_CDC_BUCKET_SECS)
        .await
        .unwrap()
        .into_iter()
        .collect();
    assert_eq!(
        tp_buckets,
        BTreeMap::from([
            (naive_micros(2026, 11, 1, 1, 15, 0), 1),
            (naive_micros(2026, 11, 1, 1, 45, 0), 1),
        ])
    );
}

/// The previous `TIMESTAMP WITH LOCAL TIME ZONE` form of a statement: the bounds as
/// `FROM_TZ(:n, 'UTC')` (a `TIMESTAMP WITH TIME ZONE`, which made Oracle convert the column)
/// and no index hint. Asserts the text really changed, so old and new are two forms.
fn ltz_previous_form(new_sql: &str) -> String {
    let mut old = new_sql.replace("/*+ INDEX_RS_ASC(q (\"CDC_CREATED_AT\")) */ ", "");
    for n in 1..=3 {
        old = old.replace(
            &format!("CAST(FROM_TZ(:{n}, 'UTC') AS TIMESTAMP WITH LOCAL TIME ZONE)"),
            &format!("FROM_TZ(:{n}, 'UTC')"),
        );
    }
    assert_ne!(old, new_sql, "no LTZ bound in {new_sql}");
    assert!(
        !old.contains("CAST(FROM_TZ") && !old.contains("/*+"),
        "{old}"
    );
    old
}

/// Correctness of the `TIMESTAMP WITH LOCAL TIME ZONE` bound change
/// (`"COL" > FROM_TZ(:1, 'UTC')` -> `"COL" > CAST(FROM_TZ(:1, 'UTC') AS TIMESTAMP WITH LOCAL TIME
/// ZONE)` plus the index hint): the settle bucket counts, the ROWID list, the range estimate, the
/// fast range read and the time-mode purge COUNT / DELETE select exactly the same rows in both
/// forms, and exactly the rows a ground truth computed from the inserted UTC instants selects.
///
/// - Session time zones `America/New_York` (fall-back 2026-11-01 06:00 UTC, spring-forward
///   2026-03-08 07:00 UTC) and `Asia/Taipei` (its last DST, 1979: spring-forward 1979-06-30
///   16:00 UTC, fall-back 1979-09-30 15:00 UTC), each session crossing its own two transitions
///   (the test asserts the session offset really changes there). The reads go through the
///   product client (`TIME_ZONE` set by session init) and through raw sessions with
///   `ALTER SESSION SET TIME_ZONE`.
/// - Rows every 5 minutes for 3 h either side of each transition, plus rows exactly on the
///   transition, the edges of the repeated / skipped local hour and +-1 us around them; windows
///   start on and next to those rows so `>` / `<=` / `<` edges are hit.
/// - Absolute instants: the ground truth is defined on UTC instants only, and every row reads
///   back as its inserted UTC instant in every session zone. LTZ values are normalised to
///   `DBTIMEZONE` and both bounds are absolute instants, so `DBTIMEZONE` cannot change the
///   result; this instance runs with `DBTIMEZONE = +00:00` (asserted), so a run with a non-UTC
///   `DBTIMEZONE` is still open (it needs a database restart).
/// - Bounded: fixed statement texts with binds; executions counted and capped below.
#[tokio::test]
async fn time_capture_ltz_bounds_select_the_same_rows_across_dst() {
    use chrono::{DateTime, NaiveDateTime};
    use dse_source_oracle::purge::{build_time_delete_batch_sql, build_time_purge_count_sql};
    use std::collections::{BTreeMap, BTreeSet};

    let Some(env) = load_env() else { return };
    let suf = rand_suffix();
    let biz = format!("DSE_IT_TCLTZ_B_{suf}");
    let cdc = format!("DSE_IT_TCLTZ_Q_{suf}");
    let _guard = DropGuard {
        dsn: env.dsn.clone(),
        user: env.owner_user.clone(),
        pass: env.owner_pass.clone(),
        tables: vec![cdc.clone(), biz.clone()],
    };
    let owner = owner_connect(&env);
    for ddl in [
        format!("CREATE TABLE {biz} (ID NUMBER(10) PRIMARY KEY, VAL VARCHAR2(32))"),
        format!(
            "CREATE TABLE {cdc} (CDC_CREATED_AT TIMESTAMP(6) WITH LOCAL TIME ZONE NOT NULL, \
             OP_TYPE CHAR(1) NOT NULL, ID NUMBER(10) NOT NULL, VAL VARCHAR2(32))"
        ),
        format!("CREATE INDEX IDX_TCLTZ_{suf} ON {cdc} (CDC_CREATED_AT)"),
        format!("GRANT SELECT ON {biz} TO {}", env.reader_user),
        format!("GRANT SELECT ON {cdc} TO {}", env.reader_user),
    ] {
        owner.execute(&ddl, &[]).unwrap();
    }

    const MIN: i64 = 60_000_000;
    const HOUR: i64 = 60 * MIN;
    let utc = |s: &str| {
        NaiveDateTime::parse_from_str(s, "%Y-%m-%d %H:%M:%S")
            .unwrap()
            .and_utc()
            .timestamp_micros()
    };
    // (transition instant, session zone it belongs to)
    let transitions = [
        (utc("2026-11-01 06:00:00"), "America/New_York"),
        (utc("2026-03-08 07:00:00"), "America/New_York"),
        (utc("1979-06-30 16:00:00"), "Asia/Taipei"),
        (utc("1979-09-30 15:00:00"), "Asia/Taipei"),
    ];
    // Ground truth: ID -> UTC instant (micros).
    let mut truth: BTreeMap<i64, i64> = BTreeMap::new();
    let mut instants: BTreeSet<i64> = BTreeSet::new();
    for &(t, _) in &transitions {
        for k in -36..=36 {
            instants.insert(t + k * 5 * MIN + 123_456 * (k.rem_euclid(3)));
        }
        for edge in [t - HOUR, t, t + HOUR] {
            for d in [-1, 0, 1] {
                instants.insert(edge + d);
            }
        }
    }
    for (i, u) in instants.iter().enumerate() {
        truth.insert(i as i64 + 1, *u);
    }
    let to_naive = |u: i64| DateTime::from_timestamp_micros(u).unwrap().naive_utc();
    {
        let mut batch = owner
            .batch(
                &format!(
                    "INSERT INTO {cdc} (CDC_CREATED_AT, OP_TYPE, ID, VAL) \
                     VALUES (FROM_TZ(:1, 'UTC'), 'I', :2, 'V')"
                ),
                truth.len(),
            )
            .build()
            .unwrap();
        for (id, u) in &truth {
            batch.append_row(&[&to_naive(*u), id]).unwrap();
        }
        batch.execute().unwrap();
    }
    owner.commit().unwrap();
    let n_rows = truth.len();
    assert!((300..=400).contains(&n_rows), "{n_rows} rows");

    let reader_session = |tz: &str| {
        let c = oracle::Connection::connect(&env.reader_user, &env.reader_pass, &env.dsn).unwrap();
        c.execute(&format!("ALTER SESSION SET TIME_ZONE = '{tz}'"), &[])
            .unwrap();
        c
    };
    let mut executions = 0usize;

    // Windows (lo, hi] in UTC micros around each transition: on and next to row instants.
    let mut windows: Vec<(i64, i64)> = Vec::new();
    for &(t, _) in &transitions {
        let mut lo = t - 3 * HOUR - MIN;
        while lo < t + 3 * HOUR {
            for w in [MIN, 7 * MIN, 61 * MIN, 125 * MIN] {
                windows.push((lo, lo + w));
            }
            lo += 25 * MIN;
        }
        for edge in [t - HOUR, t, t + HOUR] {
            for (a, b) in [
                (edge - 1, edge),
                (edge, edge + 1),
                (edge - 1, edge + 1),
                (edge, edge + 5 * MIN),
            ] {
                windows.push((a, b));
            }
        }
    }
    let expect_ids = |lo: i64, hi: i64| -> BTreeSet<i64> {
        truth
            .iter()
            .filter(|(_, u)| **u > lo && **u <= hi)
            .map(|(id, _)| *id)
            .collect()
    };

    let owner_s = &env.owner_user;
    let rowid_new = build_time_cdc_rowid_list_query(
        owner_s,
        &cdc,
        "CDC_CREATED_AT",
        &OracleColumnType::TimestampLtz { scale: 6 },
    )
    .unwrap();
    let bucket_new = build_time_cdc_bucket_count_query(
        owner_s,
        &cdc,
        "CDC_CREATED_AT",
        &OracleColumnType::TimestampLtz { scale: 6 },
        TIME_CDC_BUCKET_SECS,
    )
    .unwrap();
    let est_new = build_time_cdc_range_estimate_query(
        owner_s,
        &cdc,
        "CDC_CREATED_AT",
        &OracleColumnType::TimestampLtz { scale: 6 },
    )
    .unwrap();
    let (rowid_old, bucket_old, est_old) = (
        ltz_previous_form(&rowid_new),
        ltz_previous_form(&bucket_new),
        ltz_previous_form(&est_new),
    );
    let rid_cap = 100_000_i64;

    for tz in ["America/New_York", "Asia/Taipei"] {
        let conn = reader_session(tz);
        let client = make_client(&env, tz);
        let schema = client
            .source_schema_time_cdc(
                &env.owner_user,
                &biz,
                &cdc,
                CdcTimeColumnNames::default(),
                &SourceSchemaOptions::default(),
            )
            .await
            .unwrap();
        let cdc_t = schema.cdc_table().unwrap().clone();

        // Session zone and database zone as used by the comparison.
        let (sess, dbtz): (String, String) = conn
            .query_row_as("SELECT SESSIONTIMEZONE, DBTIMEZONE FROM DUAL", &[])
            .unwrap();
        executions += 1;
        assert_eq!(sess, tz);
        assert_eq!(
            dbtz, "+00:00",
            "a non-UTC DBTIMEZONE run is a separate, still open case"
        );

        // Every row reads back as its inserted UTC instant (absolute instants), and the session
        // offset really changes at this zone's transitions.
        let rows: Vec<(String, i64, NaiveDateTime, String)> = conn
            .query_as(
                &format!(
                    "SELECT ROWIDTOCHAR(ROWID), ID, \
                     SYS_EXTRACT_UTC(CAST(CDC_CREATED_AT AS TIMESTAMP(6) WITH TIME ZONE)), \
                     TO_CHAR(CAST(CDC_CREATED_AT AS TIMESTAMP(6) WITH TIME ZONE), 'TZH:TZM') \
                     FROM {owner_s}.{cdc}"
                ),
                &[],
            )
            .unwrap()
            .map(|r| r.unwrap())
            .collect();
        executions += 1;
        assert_eq!(rows.len(), n_rows);
        let mut rid_to_id: HashMap<String, i64> = HashMap::new();
        let mut offset_of: BTreeMap<i64, String> = BTreeMap::new();
        for (rid, id, back, off) in rows {
            assert_eq!(
                back.and_utc().timestamp_micros(),
                truth[&id],
                "{tz} id {id}"
            );
            offset_of.insert(truth[&id], off);
            rid_to_id.insert(rid, id);
        }
        for &(t, zone) in &transitions {
            if zone == tz {
                assert_ne!(
                    offset_of[&(t - 1)],
                    offset_of[&t],
                    "{tz}: the session offset must change at the transition"
                );
            }
        }
        let ids_of =
            |rids: Vec<String>| -> BTreeSet<i64> { rids.iter().map(|r| rid_to_id[r]).collect() };

        for (wi, &(lo, hi)) in windows.iter().enumerate() {
            let want = expect_ids(lo, hi);
            let (blo, bhi) = (to_naive(lo), to_naive(hi));
            // ROWID list (new and previous form).
            let mut got = Vec::new();
            for sql in [&rowid_new, &rowid_old] {
                let r: Vec<String> = conn
                    .query_as(sql, &[&blo, &bhi, &rid_cap])
                    .unwrap()
                    .map(|r| r.unwrap())
                    .collect();
                executions += 1;
                got.push(ids_of(r));
            }
            assert_eq!(got[0], want, "{tz} new rowid list ({lo}, {hi}]");
            assert_eq!(got[1], want, "{tz} previous rowid list ({lo}, {hi}]");
            // Fast range read through the product client (session init sets the zone).
            let read: BTreeSet<i64> =
                collect_rows(&client.read_time_cdc_range(&schema, lo, hi).await.unwrap())
                    .iter()
                    .map(|r| r.3)
                    .collect();
            executions += 1;
            assert_eq!(read, want, "{tz} range read ({lo}, {hi}]");
            if wi % 3 != 0 {
                continue;
            }
            // Bucket counts and capped estimate (new and previous form).
            let mut want_buckets: BTreeMap<i64, i64> = BTreeMap::new();
            for id in &want {
                *want_buckets
                    .entry(truth[id].div_euclid(MIN) * MIN)
                    .or_default() += 1;
            }
            for sql in [&bucket_new, &bucket_old] {
                let got: BTreeMap<i64, i64> = conn
                    .query_as::<(NaiveDateTime, i64)>(sql, &[&blo, &bhi])
                    .unwrap()
                    .map(|r| {
                        let (b, c) = r.unwrap();
                        (b.and_utc().timestamp_micros(), c)
                    })
                    .collect();
                executions += 1;
                assert_eq!(got, want_buckets, "{tz} buckets ({lo}, {hi}] {sql}");
            }
            for cap in [2_i64, rid_cap] {
                for sql in [&est_new, &est_old] {
                    let n: i64 = conn.query_row_as(sql, &[&blo, &bhi, &cap]).unwrap();
                    executions += 1;
                    assert_eq!(n, (want.len() as i64).min(cap), "{tz} estimate cap {cap}");
                }
            }
        }

        // Purge: COUNT and the bounded DELETE batch delete exactly the rows below the cutoff,
        // in both forms (as the owner, same session zone; every DELETE is rolled back).
        let purge_conn = owner_connect(&env);
        purge_conn
            .execute(&format!("ALTER SESSION SET TIME_ZONE = '{tz}'"), &[])
            .unwrap();
        executions += 1;
        let del_new = build_time_delete_batch_sql(&cdc_t).unwrap();
        let cnt_new = build_time_purge_count_sql(&cdc_t).unwrap();
        let (del_old, cnt_old) = (ltz_previous_form(&del_new), ltz_previous_form(&cnt_new));
        let left_sql = format!("SELECT ID FROM {owner_s}.{cdc}");
        for &(t, _) in &transitions {
            for cut in [t - HOUR, t - 1, t, t + 1, t + HOUR] {
                let want: BTreeSet<i64> = truth
                    .iter()
                    .filter(|(_, u)| **u < cut)
                    .map(|(id, _)| *id)
                    .collect();
                let bcut = to_naive(cut);
                for sql in [&cnt_new, &cnt_old] {
                    let n: i64 = purge_conn.query_row_as(sql, &[&bcut]).unwrap();
                    executions += 1;
                    assert_eq!(n as usize, want.len(), "{tz} purge count {sql}");
                }
                for sql in [&del_new, &del_old] {
                    // Uncapped (cap above the table size) and capped batches.
                    for cap in [n_rows as i64 + 1, 3] {
                        let st = purge_conn.execute(sql, &[&bcut, &cap]).unwrap();
                        executions += 1;
                        let deleted = st.row_count().unwrap() as usize;
                        let left: BTreeSet<i64> = purge_conn
                            .query_as::<i64>(&left_sql, &[])
                            .unwrap()
                            .map(|r| r.unwrap())
                            .collect();
                        executions += 1;
                        let gone: BTreeSet<i64> = truth
                            .keys()
                            .filter(|id| !left.contains(id))
                            .copied()
                            .collect();
                        assert_eq!(deleted, gone.len());
                        if cap as usize > n_rows {
                            assert_eq!(gone, want, "{tz} purge delete cut {cut} {sql}");
                        } else {
                            assert_eq!(gone.len(), want.len().min(3));
                            assert!(gone.is_subset(&want), "{tz} capped purge cut {cut}");
                        }
                        purge_conn.rollback().unwrap();
                    }
                }
            }
        }
    }
    // Bounded: 2 zones x (windows x 3 + every third window x 6) + purge, all on fixed texts.
    let cap = 2 * (windows.len() * 3 + windows.len().div_ceil(3) * 6 + 4 + 20 * 10) + 10;
    assert!(executions <= cap, "{executions} executions > {cap}");
    eprintln!(
        "ltz equivalence: {n_rows} rows, {} windows, {executions} executions",
        windows.len()
    );
}
