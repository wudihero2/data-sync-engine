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
