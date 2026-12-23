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
