//! Container IT for the CDC purge: partition truncate / drop, batched delete,
//! refusal without guards, an open hole and an active job blocking the purge,
//! and a fresh guard tightening an approved plan.
//!
//! Same environment as `oracle_it.rs`; run through
//! `crates/dse-source-oracle/it/with-oracle-users.sh dev/it/run-oracle-it.sh dse-source-oracle`.

#![cfg(feature = "it")]

use async_trait::async_trait;
use dse_core::Result;
use dse_core::traits::SecretProvider;
use dse_source_oracle::{
    CdcColumnNames, OracleClient, OracleConfig, OracleConnector, PartitionAction, PurgeGuards,
    PurgeMethod, PurgeRequest, SourceSchema, SourceSchemaOptions, purge::ResolvedMethod,
};
use std::sync::Arc;
use std::time::Duration;

struct StaticSecrets(String);

#[async_trait]
impl SecretProvider for StaticSecrets {
    async fn resolve(&self, _reference: &str) -> Result<String> {
        Ok(self.0.clone())
    }
}

struct Env {
    dsn: String,
    reader: String,
    reader_pw: String,
    owner: String,
    owner_pw: String,
}

fn env() -> Option<Env> {
    let required = std::env::var("DSE_IT_REQUIRED").ok().as_deref() == Some("1");
    let get = |n: &str| match std::env::var(n).ok().filter(|v| !v.is_empty()) {
        Some(v) => Some(v),
        None if required => panic!("DSE_IT_REQUIRED=1 but {n} is missing"),
        None => None,
    };
    Some(Env {
        dsn: get("DSE_ORACLE_DSN")?,
        reader: get("DSE_ORACLE_USER")?,
        reader_pw: get("DSE_ORACLE_PASSWORD")?,
        owner: get("DSE_ORACLE_OWNER")?,
        owner_pw: get("DSE_ORACLE_OWNER_PASSWORD")?,
    })
}

fn client(dsn: &str, user: &str, pw: &str) -> OracleClient {
    let cfg = OracleConfig::new("IT_PURGE", dsn, user, "pw", "UTC");
    OracleClient::new(OracleConnector::new(cfg, Arc::new(StaticSecrets(pw.into()))).unwrap())
}

fn guards(hw: u64, holes: &[u64], jobs: &[u64]) -> PurgeGuards {
    PurgeGuards {
        applied_high_watermark: Some(hw),
        open_hole_starts: Some(holes.to_vec()),
        active_job_low_watermarks: Some(jobs.to_vec()),
    }
}

const DAY: Duration = Duration::from_secs(86_400);

fn setup_tables(conn: &oracle::Connection, reader: &str) {
    for t in ["DSE_PURGE_CDC", "DSE_PURGE_HEAP_CDC", "DSE_PURGE_SRC"] {
        let _ = conn.execute(&format!("DROP TABLE {t} PURGE"), &[]);
    }
    for ddl in [
        "CREATE TABLE DSE_PURGE_SRC (ID NUMBER(10) PRIMARY KEY, V VARCHAR2(10))",
        "CREATE TABLE DSE_PURGE_CDC (ID NUMBER(10), V VARCHAR2(10),
            SERIAL_ID NUMBER(19) NOT NULL, CDC_CREATED_AT TIMESTAMP(6) NOT NULL,
            OP_TYPE CHAR(1) NOT NULL)
         PARTITION BY RANGE (CDC_CREATED_AT) INTERVAL (NUMTODSINTERVAL(1, 'DAY'))
         (PARTITION P_INIT VALUES LESS THAN (TIMESTAMP '2026-01-01 00:00:00'))",
        "CREATE INDEX IDX_DSE_PURGE_CDC_SER ON DSE_PURGE_CDC (SERIAL_ID)",
        "CREATE TABLE DSE_PURGE_HEAP_CDC (ID NUMBER(10), V VARCHAR2(10),
            SERIAL_ID NUMBER(19) NOT NULL, CDC_CREATED_AT TIMESTAMP(6) NOT NULL,
            OP_TYPE CHAR(1) NOT NULL)",
        "CREATE INDEX IDX_DSE_PURGE_HEAP_SER ON DSE_PURGE_HEAP_CDC (SERIAL_ID)",
    ] {
        conn.execute(ddl, &[]).unwrap();
    }
    for t in ["DSE_PURGE_SRC", "DSE_PURGE_CDC", "DSE_PURGE_HEAP_CDC"] {
        conn.execute(&format!("GRANT SELECT ON {t} TO {reader}"), &[])
            .unwrap();
    }
}

fn insert(
    conn: &oracle::Connection,
    table: &str,
    serials: std::ops::RangeInclusive<i64>,
    created: Option<&str>,
) {
    // `created` is bound; None means now (UTC).
    for s in serials {
        conn.execute(
            &format!(
                "INSERT INTO {table} VALUES (:1, 'v', :2, \
                 NVL(TO_TIMESTAMP(:3, 'YYYY-MM-DD HH24:MI:SS'), SYS_EXTRACT_UTC(SYSTIMESTAMP)), 'I')"
            ),
            &[&s, &s, &created],
        )
        .unwrap();
    }
}

fn count(conn: &oracle::Connection, sql: &str) -> i64 {
    conn.query_row_as::<i64>(sql, &[]).unwrap()
}

async fn schema(c: &OracleClient, owner: &str, cdc: &str) -> SourceSchema {
    c.source_schema(
        owner,
        "DSE_PURGE_SRC",
        Some((cdc, CdcColumnNames::default())),
        &SourceSchemaOptions::default(),
    )
    .await
    .unwrap()
}

#[tokio::test]
async fn partition_purge_respects_holes_jobs_and_fresh_guards() {
    let Some(e) = env() else { return };
    let owner_conn = oracle::Connection::connect(&e.owner, &e.owner_pw, &e.dsn).unwrap();
    setup_tables(&owner_conn, &e.reader);
    insert(
        &owner_conn,
        "DSE_PURGE_CDC",
        1..=5,
        Some("2025-12-31 10:00:00"),
    );
    insert(
        &owner_conn,
        "DSE_PURGE_CDC",
        6..=15,
        Some("2026-01-01 10:00:00"),
    );
    insert(
        &owner_conn,
        "DSE_PURGE_CDC",
        16..=17,
        Some("2026-01-02 10:00:00"),
    );
    insert(
        &owner_conn,
        "DSE_PURGE_CDC",
        19..=25,
        Some("2026-01-02 11:00:00"),
    );
    insert(
        &owner_conn,
        "DSE_PURGE_CDC",
        26..=30,
        Some("2026-01-03 10:00:00"),
    );
    insert(&owner_conn, "DSE_PURGE_CDC", 31..=31, None);
    owner_conn.commit().unwrap();
    // Serial 18 is an open transaction: the hole tracker reports it as a hole.
    let open_tx = oracle::Connection::connect(&e.owner, &e.owner_pw, &e.dsn).unwrap();
    insert(
        &open_tx,
        "DSE_PURGE_CDC",
        18..=18,
        Some("2026-01-02 10:30:00"),
    );

    let reader = client(&e.dsn, &e.reader, &e.reader_pw);
    let purger = client(&e.dsn, &e.owner, &e.owner_pw);
    let s = schema(&reader, &e.owner, "DSE_PURGE_CDC").await;

    // 1. Missing guards: refused with an explanation, nothing read.
    let mut req = PurgeRequest::new(PurgeMethod::Auto, DAY, PurgeGuards::default());
    let err = reader
        .purge_preview(&s, &req)
        .await
        .unwrap_err()
        .to_string();
    assert!(
        err.contains("purge refused") && err.contains("applied high watermark"),
        "{err}"
    );

    // 2. An active DataInit low watermark at 3 blocks every partition.
    req.guards = guards(31, &[], &[3]);
    let plan = reader.purge_preview(&s, &req).await.unwrap();
    assert_eq!(plan.method, ResolvedMethod::Partition);
    assert_eq!(plan.safe_bound.bound, 3);
    assert_eq!(plan.estimated_rows, 0);
    assert!(
        plan.partitions
            .iter()
            .all(|p| matches!(p.action, PartitionAction::Skip { .. }))
    );

    // 3. The open hole at 18 is the bound: P_INIT (range section) is truncated,
    //    the 2026-01-01 interval partition dropped, 2026-01-02 kept.
    req.method = PurgeMethod::DropPartition;
    req.guards = guards(31, &[18], &[]);
    let plan = reader.purge_preview(&s, &req).await.unwrap();
    println!("{}", plan.summary());
    assert_eq!(plan.safe_bound.bound, 18);
    assert_eq!(plan.estimated_rows, 15);
    let acts: Vec<(&str, &PartitionAction)> = plan
        .partitions
        .iter()
        .map(|p| (p.stats.name.as_str(), &p.action))
        .collect();
    assert_eq!(acts[0], ("P_INIT", &PartitionAction::Truncate));
    assert_eq!(acts[1].1, &PartitionAction::Drop);
    assert!(matches!(acts[2].1, PartitionAction::Skip { reason } if reason.contains("safe bound")));
    assert!(matches!(
        acts.last().unwrap().1,
        PartitionAction::Skip { .. }
    ));
    // The preview changed nothing.
    assert_eq!(count(&owner_conn, "SELECT COUNT(*) FROM DSE_PURGE_CDC"), 30);

    let report = purger
        .purge_execute(&s, &plan, &guards(31, &[18], &[]))
        .await
        .unwrap();
    assert_eq!(report.truncated, vec!["P_INIT".to_string()]);
    assert_eq!(report.dropped.len(), 1);
    assert_eq!(report.rows_deleted, 15);
    assert_eq!(
        count(
            &owner_conn,
            "SELECT COUNT(*) FROM DSE_PURGE_CDC WHERE SERIAL_ID < 18"
        ),
        2
    );
    assert_eq!(count(&owner_conn, "SELECT COUNT(*) FROM DSE_PURGE_CDC"), 15);
    assert_eq!(
        count(
            &owner_conn,
            "SELECT COUNT(*) FROM USER_INDEXES WHERE INDEX_NAME = 'IDX_DSE_PURGE_CDC_SER' AND STATUS = 'VALID'"
        ),
        1,
        "global index kept usable"
    );
    // The hole fills later and nothing was lost.
    open_tx.commit().unwrap();
    assert_eq!(
        count(
            &owner_conn,
            "SELECT COUNT(*) FROM DSE_PURGE_CDC WHERE SERIAL_ID = 18"
        ),
        1
    );

    // 4. Approved without holes, but a new hole at 20 appears before execution:
    //    the 2026-01-02 partition (max serial 25) is skipped at execution.
    req.method = PurgeMethod::TruncatePartition;
    req.guards = guards(31, &[], &[]);
    let plan = reader.purge_preview(&s, &req).await.unwrap();
    let jan2 = plan
        .partitions
        .iter()
        .find(|p| p.stats.max_serial == Some(25))
        .unwrap();
    assert_eq!(jan2.action, PartitionAction::Truncate);
    let report = purger
        .purge_execute(&s, &plan, &guards(31, &[20], &[]))
        .await
        .unwrap();
    assert_eq!(report.bound, 20);
    assert!(report.truncated.is_empty(), "{report:?}");
    assert_eq!(
        report.skipped.len(),
        plan.partitions
            .iter()
            .filter(|p| !matches!(p.action, PartitionAction::Skip { .. }))
            .count()
    );
    assert!(
        report
            .skipped
            .iter()
            .any(|(n, why)| *n == jan2.stats.name && why.contains("safe bound"))
    );
    assert_eq!(count(&owner_conn, "SELECT COUNT(*) FROM DSE_PURGE_CDC"), 16);

    // Missing guards at execution also refuse.
    assert!(
        purger
            .purge_execute(&s, &plan, &PurgeGuards::default())
            .await
            .is_err()
    );

    for t in ["DSE_PURGE_CDC", "DSE_PURGE_HEAP_CDC", "DSE_PURGE_SRC"] {
        owner_conn
            .execute(&format!("DROP TABLE {t} PURGE"), &[])
            .unwrap();
    }
}

#[tokio::test]
async fn batched_delete_stops_at_hole_and_retention() {
    let Some(e) = env() else { return };
    let owner_conn = oracle::Connection::connect(&e.owner, &e.owner_pw, &e.dsn).unwrap();
    setup_tables(&owner_conn, &e.reader);
    insert(
        &owner_conn,
        "DSE_PURGE_HEAP_CDC",
        1..=20,
        Some("2026-01-01 00:00:00"),
    );
    insert(&owner_conn, "DSE_PURGE_HEAP_CDC", 21..=25, None);
    owner_conn.commit().unwrap();

    let reader = client(&e.dsn, &e.reader, &e.reader_pw);
    let purger = client(&e.dsn, &e.owner, &e.owner_pw);
    let s = schema(&reader, &e.owner, "DSE_PURGE_HEAP_CDC").await;

    // Partition methods need a partitioned table.
    let req = PurgeRequest::new(PurgeMethod::TruncatePartition, DAY, guards(25, &[], &[]));
    assert!(reader.purge_preview(&s, &req).await.is_err());

    // Auto picks delete; the hole at 12 bounds it.
    let mut req = PurgeRequest::new(PurgeMethod::Auto, DAY, guards(25, &[12], &[]));
    req.delete_batch_rows = 3;
    let plan = reader.purge_preview(&s, &req).await.unwrap();
    println!("{}", plan.summary());
    assert_eq!(plan.method, ResolvedMethod::Delete);
    assert_eq!((plan.estimated_rows, plan.estimated_batches), (11, 4));
    let report = purger
        .purge_execute(&s, &plan, &guards(25, &[12], &[]))
        .await
        .unwrap();
    assert_eq!((report.rows_deleted, report.batches), (11, 4));
    assert_eq!(
        count(&owner_conn, "SELECT MIN(SERIAL_ID) FROM DSE_PURGE_HEAP_CDC"),
        12
    );

    // max_delete_batches stops early; the next run continues.
    req.guards = guards(100, &[], &[]);
    req.max_delete_batches = Some(1);
    let plan = reader.purge_preview(&s, &req).await.unwrap();
    assert_eq!(
        plan.estimated_rows, 9,
        "rows 21..25 are inside the retention window"
    );
    let r1 = purger
        .purge_execute(&s, &plan, &guards(100, &[], &[]))
        .await
        .unwrap();
    assert_eq!((r1.rows_deleted, r1.batches), (3, 1));
    req.max_delete_batches = None;
    let plan = reader.purge_preview(&s, &req).await.unwrap();
    let r2 = purger
        .purge_execute(&s, &plan, &guards(100, &[], &[]))
        .await
        .unwrap();
    assert_eq!(r2.rows_deleted, 6);
    assert_eq!(
        count(&owner_conn, "SELECT COUNT(*) FROM DSE_PURGE_HEAP_CDC"),
        5
    );
    assert_eq!(
        count(&owner_conn, "SELECT MIN(SERIAL_ID) FROM DSE_PURGE_HEAP_CDC"),
        21
    );

    // The reader (SELECT only) cannot execute a purge.
    let denied = reader
        .purge_execute(&s, &plan, &guards(100, &[], &[]))
        .await;
    assert!(denied.is_err(), "{denied:?}");

    for t in ["DSE_PURGE_CDC", "DSE_PURGE_HEAP_CDC", "DSE_PURGE_SRC"] {
        owner_conn
            .execute(&format!("DROP TABLE {t} PURGE"), &[])
            .unwrap();
    }
}

#[tokio::test]
async fn time_mode_batched_delete_and_partition_purge_respect_settle_window() {
    use dse_source_oracle::{CdcTimeColumnNames, TimePurgeBound, TimePurgeRequest};

    let Some(e) = env() else { return };
    let owner_conn = oracle::Connection::connect(&e.owner, &e.owner_pw, &e.dsn).unwrap();
    for t in [
        "DSE_TPURGE_PART_CDC",
        "DSE_TPURGE_HEAP_CDC",
        "DSE_TPURGE_SRC",
    ] {
        let _ = owner_conn.execute(&format!("DROP TABLE {t} PURGE"), &[]);
    }
    owner_conn
        .execute(
            "CREATE TABLE DSE_TPURGE_SRC (ID NUMBER(12) PRIMARY KEY, NAME VARCHAR2(20))",
            &[],
        )
        .unwrap();
    owner_conn
        .execute(
            "CREATE TABLE DSE_TPURGE_HEAP_CDC (\
                ID NUMBER(12) NOT NULL, \
                NAME VARCHAR2(20), \
                OP_TYPE CHAR(1) NOT NULL, \
                CDC_CREATED_AT TIMESTAMP(6) WITH TIME ZONE NOT NULL\
             )",
            &[],
        )
        .unwrap();
    owner_conn
        .execute(
            "CREATE INDEX IDX_TPURGE_HEAP_TS ON DSE_TPURGE_HEAP_CDC (CDC_CREATED_AT)",
            &[],
        )
        .unwrap();
    owner_conn
        .execute(
            "CREATE TABLE DSE_TPURGE_PART_CDC (\
                ID NUMBER(12) NOT NULL, \
                NAME VARCHAR2(20), \
                OP_TYPE CHAR(1) NOT NULL, \
                CDC_CREATED_AT TIMESTAMP(6) NOT NULL\
             ) PARTITION BY RANGE (CDC_CREATED_AT) INTERVAL (NUMTODSINTERVAL(1, 'DAY')) (\
                PARTITION P_INIT VALUES LESS THAN (TIMESTAMP '2026-01-01 00:00:00')\
             )",
            &[],
        )
        .unwrap();
    owner_conn
        .execute(
            "CREATE INDEX IDX_TPURGE_PART_TS ON DSE_TPURGE_PART_CDC (CDC_CREATED_AT) LOCAL",
            &[],
        )
        .unwrap();
    for t in [
        "DSE_TPURGE_SRC",
        "DSE_TPURGE_HEAP_CDC",
        "DSE_TPURGE_PART_CDC",
    ] {
        owner_conn
            .execute(&format!("GRANT SELECT ON {t} TO {}", e.reader), &[])
            .unwrap();
    }

    // 1. Heap table (TIMESTAMP WITH TIME ZONE):
    //    - 10 old rows at 2026-01-01 00:00:00 UTC (outside settle window & reconciled)
    //    - 5 rows at 2026-06-01 11:00:00 UTC (inside 2h settle window when hw_ts = 12:00:00 UTC)
    owner_conn
        .execute(
            "INSERT INTO DSE_TPURGE_HEAP_CDC (ID, NAME, OP_TYPE, CDC_CREATED_AT) \
             SELECT LEVEL, 'OLD', 'I', FROM_TZ(TIMESTAMP '2026-01-01 00:00:00', '+00:00') \
             FROM DUAL CONNECT BY LEVEL <= 10",
            &[],
        )
        .unwrap();
    owner_conn
        .execute(
            "INSERT INTO DSE_TPURGE_HEAP_CDC (ID, NAME, OP_TYPE, CDC_CREATED_AT) \
             SELECT 100 + LEVEL, 'SETTLE', 'I', FROM_TZ(TIMESTAMP '2026-06-01 11:00:00', '+00:00') \
             FROM DUAL CONNECT BY LEVEL <= 5",
            &[],
        )
        .unwrap();
    owner_conn.commit().unwrap();

    let reader = client(&e.dsn, &e.reader, &e.reader_pw);
    let purger = client(&e.dsn, &e.owner, &e.owner_pw);
    let heap_schema = reader
        .source_schema_time_cdc(
            &e.owner,
            "DSE_TPURGE_SRC",
            "DSE_TPURGE_HEAP_CDC",
            CdcTimeColumnNames::default(),
            &SourceSchemaOptions::default(),
        )
        .await
        .unwrap();

    let hw_ts = chrono::DateTime::parse_from_rfc3339("2026-06-01T12:00:00Z")
        .unwrap()
        .timestamp_micros();
    let bound = TimePurgeBound {
        hw_ts_micros_min: Some(hw_ts),
        settle_window: Some(Duration::from_secs(7200)), // cutoff = 2026-06-01 10:00:00Z
        reconciled_through_micros: Some(hw_ts),
    };
    let mut req = TimePurgeRequest::new(PurgeMethod::Delete, Duration::ZERO, bound.clone());
    req.delete_batch_rows = 4;

    let plan = reader.time_purge_preview(&heap_schema, &req).await.unwrap();
    assert_eq!(plan.method, ResolvedMethod::Delete);
    assert_eq!((plan.estimated_rows, plan.estimated_batches), (10, 3));

    let rep = purger
        .time_purge_execute(&heap_schema, &plan, &bound)
        .await
        .unwrap();
    assert_eq!((rep.rows_deleted, rep.batches), (10, 3));
    assert_eq!(
        count(&owner_conn, "SELECT COUNT(*) FROM DSE_TPURGE_HEAP_CDC"),
        5,
        "rows inside settle window must never be purged"
    );

    // 2. Partitioned table: 1 old interval partition (2026-01-02) + 1 settle-window partition (2026-06-01).
    owner_conn
        .execute(
            "INSERT INTO DSE_TPURGE_PART_CDC (ID, NAME, OP_TYPE, CDC_CREATED_AT) \
             SELECT LEVEL, 'OLD', 'I', TIMESTAMP '2026-01-02 00:00:00' \
             FROM DUAL CONNECT BY LEVEL <= 6",
            &[],
        )
        .unwrap();
    owner_conn
        .execute(
            "INSERT INTO DSE_TPURGE_PART_CDC (ID, NAME, OP_TYPE, CDC_CREATED_AT) \
             SELECT 100 + LEVEL, 'SETTLE', 'I', TIMESTAMP '2026-06-01 11:00:00' \
             FROM DUAL CONNECT BY LEVEL <= 4",
            &[],
        )
        .unwrap();
    owner_conn.commit().unwrap();

    let part_schema = reader
        .source_schema_time_cdc(
            &e.owner,
            "DSE_TPURGE_SRC",
            "DSE_TPURGE_PART_CDC",
            CdcTimeColumnNames::default(),
            &SourceSchemaOptions::default(),
        )
        .await
        .unwrap();
    let part_req = TimePurgeRequest::new(PurgeMethod::DropPartition, Duration::ZERO, bound.clone());
    let part_plan = reader
        .time_purge_preview(&part_schema, &part_req)
        .await
        .unwrap();
    assert_eq!(part_plan.method, ResolvedMethod::Partition);
    assert_eq!(part_plan.estimated_rows, 6);

    let part_rep = purger
        .time_purge_execute(&part_schema, &part_plan, &bound)
        .await
        .unwrap();
    assert_eq!(part_rep.rows_deleted, 6);
    assert_eq!(part_rep.dropped.len(), 1);
    assert_eq!(
        count(&owner_conn, "SELECT COUNT(*) FROM DSE_TPURGE_PART_CDC"),
        4,
        "partition inside settle window must remain untouched"
    );

    for t in [
        "DSE_TPURGE_PART_CDC",
        "DSE_TPURGE_HEAP_CDC",
        "DSE_TPURGE_SRC",
    ] {
        owner_conn
            .execute(&format!("DROP TABLE {t} PURGE"), &[])
            .unwrap();
    }
}
