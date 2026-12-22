//! Container IT: Oracle CDC table in a random `DSE_IT_*` owner and a Doris log table
//! in a random `dse_it_recon_*` database, both with non-default column names.
//!
//! Run:
//! ```sh
//! DSE_DORIS_MYSQL_HOST=doris-fe DSE_DORIS_MYSQL_PORT=9030 DSE_DORIS_USER=root DSE_DORIS_PASSWORD= \
//! crates/dse-source-oracle/it/with-oracle-users.sh dev/it/run-oracle-it.sh dse-reconcile
//! ```

#![cfg(feature = "it")]

use async_trait::async_trait;
use dse_core::Result;
use dse_core::meta_columns::{MetaColumn, MetaColumnNames};
use dse_core::traits::SecretProvider;
use dse_reconcile::doris::doris_opts;
use dse_reconcile::{
    DorisLogSide, Key, OracleCdcSide, ReconcileBinding, ReconcileReport, ReconcileRequest,
    SerialRange, reconcile,
};
use dse_source_oracle::{CdcColumnNames, OracleConfig, OracleConnector};
use mysql_async::prelude::Queryable;
use std::sync::Arc;

struct StaticSecret(String);

#[async_trait]
impl SecretProvider for StaticSecret {
    async fn resolve(&self, _reference: &str) -> Result<String> {
        Ok(self.0.clone())
    }
}

struct Env {
    dsn: String,
    owner: String,
    owner_pw: String,
    reader: String,
    reader_pw: String,
    doris_host: String,
    doris_port: u16,
    doris_user: String,
    doris_pw: String,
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
        owner: get("DSE_ORACLE_OWNER")?,
        owner_pw: get("DSE_ORACLE_OWNER_PASSWORD")?,
        reader: get("DSE_ORACLE_USER")?,
        reader_pw: get("DSE_ORACLE_PASSWORD")?,
        doris_host: get("DSE_DORIS_MYSQL_HOST")?,
        doris_port: get("DSE_DORIS_MYSQL_PORT")?.parse().unwrap(),
        doris_user: get("DSE_DORIS_USER")?,
        doris_pw: std::env::var("DSE_DORIS_PASSWORD").unwrap_or_default(),
    })
}

fn k(serial: u64, op: char) -> Key {
    Key { serial, op }
}

const N: u64 = 20_000;

/// Oracle: serials 1..=N, `I` unless divisible by 3, then `B` and `U`.
fn setup_oracle(e: &Env) {
    let conn = oracle::Connection::connect(&e.owner, &e.owner_pw, &e.dsn).unwrap();
    let _ = conn.execute("DROP TABLE DSE_RECON_CDC PURGE", &[]);
    conn.execute(
        "CREATE TABLE DSE_RECON_CDC (CHG_NO NUMBER(19) NOT NULL, CHG_KIND CHAR(1) NOT NULL, \
         CHG_TS TIMESTAMP DEFAULT SYS_EXTRACT_UTC(SYSTIMESTAMP) NOT NULL, LOT_ID VARCHAR2(20))",
        &[],
    )
    .unwrap();
    conn.execute(
        &format!(
            "INSERT INTO DSE_RECON_CDC (CHG_NO, CHG_KIND, LOT_ID) \
             SELECT n, k, 'L' || n FROM (SELECT LEVEL n FROM DUAL CONNECT BY LEVEL <= {N}) \
             CROSS JOIN (SELECT 'I' k FROM DUAL UNION ALL SELECT 'B' FROM DUAL UNION ALL SELECT 'U' FROM DUAL) \
             WHERE (k = 'I' AND MOD(n, 3) <> 0) OR (k <> 'I' AND MOD(n, 3) = 0)"
        ),
        &[],
    )
    .unwrap();
    conn.execute(
        "CREATE INDEX DSE_RECON_CDC_IX ON DSE_RECON_CDC (CHG_NO)",
        &[],
    )
    .unwrap();
    conn.execute(
        &format!("GRANT SELECT ON DSE_RECON_CDC TO {}", e.reader),
        &[],
    )
    .unwrap();
    conn.commit().unwrap();
}

/// What the log lacks (epoch 1) and what it has that Oracle does not.
const DROPPED: [(u64, char); 6] = [
    (5, 'I'),      // below the purge bound
    (1_201, 'I'),  // missing
    (1_203, 'U'),  // missing U of a B+U pair
    (7_777, 'I'),  // missing, offset by an extra in the same bucket
    (15_001, 'I'), // in an open hole: pending
    (19_998, 'U'), // above the high watermark: pending
];

async fn setup_doris(conn: &mut mysql_async::Conn, db: &str, names: &MetaColumnNames) {
    let n = |c| names.name(c).to_string();
    let (date, sid, op, epoch) = (
        n(MetaColumn::CdcDate),
        n(MetaColumn::SerialId),
        n(MetaColumn::Op),
        n(MetaColumn::Epoch),
    );
    conn.query_drop(format!("CREATE DATABASE `{db}`"))
        .await
        .unwrap();
    conn.query_drop(format!(
        "CREATE TABLE `{db}`.`log_lot_hist` (\
         `{date}` DATE NOT NULL COMMENT '{}', \
         `{sid}` BIGINT NOT NULL COMMENT '{}', \
         `{op}` CHAR(1) NOT NULL COMMENT '{}', \
         `{epoch}` INT NOT NULL COMMENT '{}') \
         DUPLICATE KEY (`{date}`, `{sid}`) DISTRIBUTED BY HASH (`{sid}`) BUCKETS 1 \
         PROPERTIES (\"replication_num\" = \"1\")",
        MetaColumn::CdcDate.comment_tag(),
        MetaColumn::SerialId.comment_tag(),
        MetaColumn::Op.comment_tag(),
        MetaColumn::Epoch.comment_tag(),
    ))
    .await
    .unwrap();
    let dropped: Vec<String> = DROPPED
        .iter()
        .map(|(s, o)| format!("NOT (s = {s} AND o = '{o}')"))
        .collect();
    let all = format!(
        "SELECT number AS s, 'I' AS o FROM numbers(\"number\" = \"{m}\") WHERE number >= 1 AND number % 3 != 0 \
         UNION ALL SELECT number, 'B' FROM numbers(\"number\" = \"{m}\") WHERE number >= 1 AND number % 3 = 0 \
         UNION ALL SELECT number, 'U' FROM numbers(\"number\" = \"{m}\") WHERE number >= 1 AND number % 3 = 0",
        m = N + 1
    );
    let insert =
        format!("INSERT INTO `{db}`.`log_lot_hist` (`{date}`, `{sid}`, `{op}`, `{epoch}`)");
    // epoch 1: everything except the dropped keys and the bucket [3000, 4000)
    conn.query_drop(format!(
        "{insert} SELECT '2026-12-18', s, o, 1 FROM ({all}) x WHERE NOT (s >= 3000 AND s < 4000) AND {}",
        dropped.join(" AND ")
    ))
    .await
    .unwrap();
    // duplicates (at-least-once retries)
    conn.query_drop(format!(
        "{insert} SELECT '2026-12-18', s, o, 1 FROM ({all}) x WHERE s >= 10000 AND s < 12000"
    ))
    .await
    .unwrap();
    // extras: one Oracle never had, one below the purge bound, and epoch-2 rows to be filtered out
    conn.query_drop(format!(
        "{insert} VALUES ('2026-12-18', 7778, 'D', 1), ('2026-12-18', 50, 'X', 1), \
         ('2026-12-18', 9000, 'Z', 2), ('2026-12-18', 3500, 'I', 2)"
    ))
    .await
    .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn reconcile_oracle_cdc_against_doris_log() {
    let Some(e) = env() else { return };
    setup_oracle(&e);

    let names = MetaColumnNames::with_overrides([
        (MetaColumn::CdcDate, "chg_date"),
        (MetaColumn::SerialId, "chg_serial"),
        (MetaColumn::Op, "chg_op"),
        (MetaColumn::Epoch, "chg_epoch"),
    ])
    .unwrap();
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let db = format!(
        "dse_it_recon_{:x}",
        (nanos as u64) ^ u64::from(std::process::id())
    );
    let pool = mysql_async::Pool::new(doris_opts(
        &e.doris_host,
        e.doris_port,
        &e.doris_user,
        &e.doris_pw,
    ));
    let mut conn = pool.get_conn().await.unwrap();
    setup_doris(&mut conn, &db, &names).await;

    let binding = ReconcileBinding {
        oracle_owner: e.owner.clone(),
        oracle_cdc_table: "DSE_RECON_CDC".into(),
        cdc_columns: CdcColumnNames {
            serial_id: "CHG_NO".into(),
            op_type: "CHG_KIND".into(),
            created_at: "CHG_TS".into(),
        },
        doris_db: db.clone(),
        doris_log_table: "log_lot_hist".into(),
        meta_names: names,
        log_epoch: Some(1),
    };
    let cfg = OracleConfig::new("IT_RECON", &e.dsn, &e.reader, "pw", "UTC");
    let connector = OracleConnector::new(cfg, Arc::new(StaticSecret(e.reader_pw.clone()))).unwrap();

    let run = async {
        let oracle = OracleCdcSide::connect(&connector, &binding).await?;
        let log = DorisLogSide::new(pool.clone(), &binding)?;
        let mut req = ReconcileRequest::new(SerialRange::new(1, N + 1), 1_000, 19_990);
        req.open_holes = vec![(15_000, 15_010)];
        req.purge_bound = Some(1_000);
        let full = reconcile(&oracle, &log, &req).await?;
        req.limits.max_queries = 4;
        req.limits.leaf_width = 100;
        req.limits.max_probes_per_query = 1;
        let capped = reconcile(&oracle, &log, &req).await?;
        Ok::<(ReconcileReport, ReconcileReport), dse_core::Error>((full, capped))
    };
    let res = run.await;
    conn.query_drop(format!("DROP DATABASE `{db}` FORCE"))
        .await
        .unwrap();
    drop(conn);
    pool.disconnect().await.unwrap();
    let (r, capped) = res.unwrap();
    println!("{}\n{}", r.summary(), capped.summary());

    assert_eq!(r.compared, SerialRange::new(1_000, N + 1));
    assert_eq!(
        r.missing_keys,
        vec![k(1_201, 'I'), k(1_203, 'U'), k(7_777, 'I')]
    );
    assert_eq!(r.missing_ranges.len(), 1);
    assert_eq!(r.missing_ranges[0].range, SerialRange::new(3_000, 4_000));
    assert_eq!(
        (
            r.missing_ranges[0].oracle_keys,
            r.missing_ranges[0].log_keys
        ),
        (1_334, 0)
    );
    assert_eq!(r.pending_keys, vec![k(15_001, 'I'), k(19_998, 'U')]);
    assert_eq!(r.extra_keys, vec![k(7_778, 'D')]);
    assert!(r.extra_ranges.is_empty() && r.unresolved.is_empty() && r.pending_ranges.is_empty());
    assert_eq!(
        r.repull,
        vec![
            SerialRange::new(1_201, 1_202),
            SerialRange::new(1_203, 1_204),
            SerialRange::new(3_000, 4_000),
            SerialRange::new(7_777, 7_778),
        ]
    );
    assert_eq!(r.reconciled_through, 1_201);
    assert_eq!((r.buckets, r.matched_buckets), (20, 15));
    // top-level digests, then one key query pair for the four leaf buckets
    assert_eq!(r.queries(), 4);

    // Small leaves and a 4-query cap: only the lowest bucket is narrowed once.
    assert!(capped.budget_exhausted);
    assert_eq!(capped.queries(), 4);
    assert!(capped.unresolved.iter().any(|u| u.range.contains(7_777)));
    for s in [1_201, 1_203, 3_000, 7_777] {
        assert!(
            capped.repull.iter().any(|g| g.contains(s)),
            "{s} not re-pulled"
        );
    }
    assert!(capped.reconciled_through <= 1_201);
}

#[tokio::test]
async fn time_mode_reconcile_and_rowid_backfill_live() {
    use dse_reconcile::{
        DorisTimeLogSide, OracleTimeCdcSide, TimeRange, TimeReconcileBinding, TimeReconcileRequest,
        reconcile_time,
    };
    use dse_source_oracle::{
        CdcTimeColumnNames, OracleClient, OracleColumnType, SourceSchemaOptions,
    };

    let Some(e) = env() else { return };
    let owner_conn = oracle::Connection::connect(&e.owner, &e.owner_pw, &e.dsn).unwrap();
    for t in ["DSE_TRECON_CDC", "DSE_TRECON_SRC"] {
        let _ = owner_conn.execute(&format!("DROP TABLE {t} PURGE"), &[]);
    }
    owner_conn
        .execute(
            "CREATE TABLE DSE_TRECON_SRC (ID NUMBER(12) PRIMARY KEY, VAL VARCHAR2(32))",
            &[],
        )
        .unwrap();
    owner_conn
        .execute(
            "CREATE TABLE DSE_TRECON_CDC (\
                ID NUMBER(12) NOT NULL, \
                VAL VARCHAR2(32), \
                OP_TYPE CHAR(1) NOT NULL, \
                CDC_CREATED_AT TIMESTAMP(6) WITH TIME ZONE NOT NULL\
             )",
            &[],
        )
        .unwrap();
    owner_conn
        .execute(
            "CREATE INDEX IDX_TRECON_CDC_TS ON DSE_TRECON_CDC (CDC_CREATED_AT)",
            &[],
        )
        .unwrap();

    // Insert 6 rows across 3 UTC minutes (10:00, 10:01, 10:02 UTC).
    let rows_spec = [
        (1, "M0_A", "2026-12-22 10:00:10"),
        (2, "M0_B", "2026-12-22 10:00:20"),
        (3, "M1_A", "2026-12-22 10:01:10"),
        (4, "M1_MISS", "2026-12-22 10:01:20"),
        (5, "M2_A", "2026-12-22 10:02:10"),
        (6, "M2_MISS", "2026-12-22 10:02:20"),
    ];
    for (id, val, ts) in rows_spec {
        owner_conn
            .execute(
                &format!(
                    "INSERT INTO DSE_TRECON_CDC (ID, VAL, OP_TYPE, CDC_CREATED_AT) \
                     VALUES (:1, :2, 'I', FROM_TZ(TIMESTAMP '{ts}', '+00:00'))"
                ),
                &[&id, &val],
            )
            .unwrap();
    }
    owner_conn.commit().unwrap();
    for t in ["DSE_TRECON_SRC", "DSE_TRECON_CDC"] {
        owner_conn
            .execute(&format!("GRANT SELECT ON {t} TO {}", e.reader), &[])
            .unwrap();
    }

    // Collect Oracle ROWIDs so we can seed Doris with all except IDs 4 and 6 (+1 dup +1 extra).
    let mut ora_rows: Vec<(i64, String, String)> = Vec::new();
    for r in owner_conn
        .query(
            "SELECT ID, ROWIDTOCHAR(ROWID), TO_CHAR(SYS_EXTRACT_UTC(CDC_CREATED_AT), 'YYYY-MM-DD HH24:MI:SS.FF6') \
             FROM DSE_TRECON_CDC ORDER BY ID",
            &[],
        )
        .unwrap()
    {
        let r = r.unwrap();
        ora_rows.push((r.get(0).unwrap(), r.get(1).unwrap(), r.get(2).unwrap()));
    }
    let miss_rid_4 = ora_rows[3].1.clone();
    let miss_rid_6 = ora_rows[5].1.clone();

    let names = MetaColumnNames::with_overrides([
        (MetaColumn::CdcDate, "chg_dt"),
        (MetaColumn::CdcCreatedAt, "chg_ts"),
        (MetaColumn::Epoch, "chg_ep"),
    ])
    .unwrap();
    let db = format!(
        "dse_it_trecon_{:08x}",
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos() as u32
    );
    let pool = mysql_async::Pool::new(doris_opts(
        &e.doris_host,
        e.doris_port,
        &e.doris_user,
        &e.doris_pw,
    ));
    let mut conn = pool.get_conn().await.unwrap();
    conn.query_drop(format!("CREATE DATABASE `{db}`"))
        .await
        .unwrap();
    conn.query_drop(format!(
        "CREATE TABLE `{db}`.`log_trecon` (\
            `chg_dt` DATE NOT NULL, \
            `chg_ts` DATETIME(6) NOT NULL, \
            `chg_rid` VARCHAR(32) NOT NULL, \
            `chg_ep` INT NOT NULL\
         ) DUPLICATE KEY (`chg_dt`, `chg_ts`) DISTRIBUTED BY HASH (`chg_rid`) BUCKETS 1 \
         PROPERTIES (\"replication_num\" = \"1\")"
    ))
    .await
    .unwrap();

    // Seed Doris: IDs 1, 2, 3, 5 + duplicate of ID 1 + extra phantom ROWID in minute 10:00.
    let mut values = Vec::new();
    for (id, rid, ts) in &ora_rows {
        if *id == 4 || *id == 6 {
            continue;
        }
        values.push(format!("('2026-12-22', '{ts}', '{rid}', 1)"));
    }
    // Duplicate of ID 1 (COUNT(DISTINCT) must ignore duplicate)
    values.push(format!(
        "('2026-12-22', '{}', '{}', 1)",
        ora_rows[0].2, ora_rows[0].1
    ));
    // Extra row in minute 10:00
    values.push("('2026-12-22', '2026-12-22 10:00:30.000000', 'AAAPhantomExtra001', 1)".into());
    conn.query_drop(format!(
        "INSERT INTO `{db}`.`log_trecon` VALUES {}",
        values.join(", ")
    ))
    .await
    .unwrap();

    let binding = TimeReconcileBinding {
        oracle_owner: e.owner.clone(),
        oracle_cdc_table: "DSE_TRECON_CDC".into(),
        oracle_created_at_col: "CDC_CREATED_AT".into(),
        oracle_created_at_type: OracleColumnType::TimestampTz { scale: 6 },
        source_timezone: "UTC".into(),
        doris_db: db.clone(),
        doris_log_table: "log_trecon".into(),
        meta_names: names,
        doris_rowid_column: "chg_rid".into(),
        log_epoch: Some(1),
    };
    let cfg = OracleConfig::new("IT_TRECON", &e.dsn, &e.reader, "pw", "UTC");
    let connector = OracleConnector::new(cfg, Arc::new(StaticSecret(e.reader_pw.clone()))).unwrap();

    let lo = chrono::DateTime::parse_from_rfc3339("2026-12-22T09:59:59Z")
        .unwrap()
        .timestamp_micros();
    let hi = chrono::DateTime::parse_from_rfc3339("2026-12-22T10:03:00Z")
        .unwrap()
        .timestamp_micros();
    let m1 = chrono::DateTime::parse_from_rfc3339("2026-12-22T10:01:00Z")
        .unwrap()
        .timestamp_micros();

    let run = async {
        let ora_side = OracleTimeCdcSide::connect(&connector, &binding).await?;
        let log_side = DorisTimeLogSide::new(pool.clone(), &binding)?;
        let req = TimeReconcileRequest::new(TimeRange::new(lo, hi));
        let rep1 = reconcile_time(&ora_side, &log_side, &req).await?;

        // Backfill missing ROWIDs via OracleClient::read_time_cdc_by_rowids (16/64/256 binds).
        let client = OracleClient::new(connector.clone());
        let schema = client
            .source_schema_time_cdc(
                &e.owner,
                "DSE_TRECON_SRC",
                "DSE_TRECON_CDC",
                CdcTimeColumnNames::default(),
                &SourceSchemaOptions::default(),
            )
            .await?;
        let backfilled = client
            .read_time_cdc_by_rowids(&schema, &rep1.missing_rowids)
            .await?;
        let backfilled_rows: usize = backfilled.iter().map(|b| b.batch.num_rows()).sum();

        // Insert missing rows into Doris and re-reconcile -> clean!
        let backfill_vals: Vec<String> = [&ora_rows[3], &ora_rows[5]]
            .into_iter()
            .map(|(_, rid, ts)| format!("('2026-12-22', '{ts}', '{rid}', 1)"))
            .collect();
        conn.query_drop(format!(
            "INSERT INTO `{db}`.`log_trecon` VALUES {}",
            backfill_vals.join(", ")
        ))
        .await
        .map_err(|err| dse_core::Error::Backend(err.to_string()))?;
        let rep2 = reconcile_time(&ora_side, &log_side, &req).await?;
        Ok::<_, dse_core::Error>((rep1, backfilled_rows, rep2))
    };

    let res = run.await;
    let _ = conn.query_drop(format!("DROP DATABASE `{db}` FORCE")).await;
    drop(conn);
    pool.disconnect().await.unwrap();
    for t in ["DSE_TRECON_CDC", "DSE_TRECON_SRC"] {
        let _ = owner_conn.execute(&format!("DROP TABLE {t} PURGE"), &[]);
    }

    let (rep1, backfilled_rows, rep2) = res.unwrap();
    let mut expected_missing = vec![miss_rid_4, miss_rid_6];
    expected_missing.sort();
    assert!(!rep1.is_clean());
    assert_eq!(rep1.missing_rowids, expected_missing);
    assert_eq!(rep1.extra_rowids, vec!["AAAPhantomExtra001"]);
    assert_eq!(rep1.reconciled_through_micros, m1);
    assert_eq!(backfilled_rows, 2);

    assert!(
        rep2.is_clean(),
        "after backfill reconcile must be clean: {}",
        rep2.summary()
    );
    assert_eq!(rep2.missing_rowids, Vec::<String>::new());
    assert_eq!(rep2.extra_rowids, vec!["AAAPhantomExtra001"]);
    assert_eq!(rep2.reconciled_through_micros, hi);
}
