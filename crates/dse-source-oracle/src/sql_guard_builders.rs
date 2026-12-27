//! Offline runtime-guard check: the SQL every source-oracle builder produces
//! passes `sql_guard::debug_check`, the same check `OracleConn` runs in live
//! debug builds. Kept out of `sql_guard.rs`, which `dse-sqllint` includes.

use crate::schema::{CdcColumnNames, CdcTable, ReadColumn};
use crate::sql::{self, ChangeProbeTarget};
use crate::sql_guard::{debug_check, literal_issues};
use crate::types::OracleColumnType;
use arrow::datatypes::{DataType, TimeUnit};
use dse_core::SplitPayload;
use dse_core::cdc_holes::QueryPlan;
use serde_json::json;

fn columns() -> Vec<ReadColumn> {
    vec![
        ReadColumn {
            name: "LOT_ID".into(),
            oracle_type: OracleColumnType::Varchar2 { byte_len: 20 },
            arrow_type: DataType::Utf8,
        },
        ReadColumn {
            name: "SEEN_AT".into(),
            oracle_type: OracleColumnType::TimestampLtz { scale: 6 },
            arrow_type: DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
        },
        ReadColumn {
            name: "ZONED_AT".into(),
            oracle_type: OracleColumnType::TimestampTz { scale: 3 },
            arrow_type: DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
        },
    ]
}

fn check(sql: &str) {
    assert!(literal_issues(sql).is_empty(), "{sql}");
    debug_check(sql);
}

#[test]
fn source_oracle_builders_pass_the_runtime_guard() {
    let cols = columns();
    let cdc = CdcColumnNames::default();
    let payloads = [
        SplitPayload::RowId {
            lower: Some("AAAS1aAAEAAAAADAAA".into()),
            upper: Some("AAAS1aAAEAAAAADAAB".into()),
        },
        SplitPayload::Index {
            column: "LOT_ID".into(),
            lower: Some(json!("A-1")),
            upper: Some(json!(42)),
        },
        SplitPayload::Null {
            column: "LOT_ID".into(),
        },
    ];
    for p in &payloads {
        check(
            &sql::build_snapshot_query("mfg", "lot_hist", &cols, Some("P1"), p)
                .unwrap()
                .0,
        );
    }
    check(&sql::build_cdc_tail_query("mfg", "lot_cdc", &cols, &cdc).unwrap());
    check(
        &sql::build_cdc_serial_range_query("mfg", "lot_cdc", &cols, &cdc, Some(5), Some(900))
            .unwrap()
            .0,
    );
    check(&sql::build_cdc_exact_serial_query("mfg", "lot_cdc", &cols, &cdc).unwrap());
    let plans = [
        QueryPlan::In((1..=300).collect()),
        QueryPlan::Between(vec![(10, 20), (50, 100), (7, 7)]),
    ];
    for plan in &plans {
        for (q, _) in sql::build_cdc_holes_queries("mfg", "lot_cdc", &cols, &cdc, plan).unwrap() {
            check(&q);
        }
    }
    for ty in [
        OracleColumnType::Date,
        OracleColumnType::TimestampTz { scale: 6 },
        OracleColumnType::TimestampLtz { scale: 6 },
    ] {
        check(&sql::build_incremental_query("mfg", "lot_hist", &cols, "UPDATED_AT", &ty).unwrap());
    }
    check(&sql::build_incremental_number_query("mfg", "lot_hist", &cols, "VERSION_NO").unwrap());
    check(&sql::build_number_watermark_max_query("mfg", "lot_hist", "VERSION_NO").unwrap());
    for pct in [0.0001, 0.37, 12.0, 100.0] {
        check(
            &sql::build_sample_block_ntile_sql("mfg", "lot_hist", None, "\"LOT_ID\"", pct, 7, 8)
                .unwrap(),
        );
        check(
            &sql::build_sample_block_ntile_sql("mfg", "lot_hist", Some("P1"), "ROWID", pct, 7, 8)
                .unwrap(),
        );
    }
    check(&sql::build_index_ffs_ntile_sql("mfg", "lot_hist", None, "PK_LOT", "LOT_ID", 8).unwrap());
    check(&sql::build_serial_minmax_query("mfg", "lot_cdc", &cdc).unwrap());
    for t in [
        OracleColumnType::Date,
        OracleColumnType::TimestampTz { scale: 6 },
        OracleColumnType::TimestampLtz { scale: 9 },
    ] {
        check(&sql::build_serial_probe_query("mfg", "lot_cdc", &cdc, &t).unwrap());
        let table = CdcTable {
            owner: "mfg".into(),
            table: "lot_cdc".into(),
            mode: crate::CdcCaptureMode::Serial,
            columns: cdc.clone(),
            scn_column: None,
            created_at_type: t,
        };
        check(&crate::purge::build_delete_batch_sql(&table).unwrap());
        check(&crate::purge::build_purge_count_sql(&table).unwrap());
        check(&crate::purge::build_partition_stats_sql(&table, "SYS_P42").unwrap());
        check(&crate::purge::build_partition_lock_sql(&table, "SYS_P42").unwrap());
    }
    let targets: Vec<_> = (0..40)
        .map(|i| ChangeProbeTarget::new(format!("mfg__t{i}"), "mfg", format!("T{i}_CDC")))
        .collect();
    for (q, _) in sql::build_change_probe_queries(&targets, 32).unwrap() {
        check(&q);
    }
    check(crate::preflight::PREFLIGHT_TABLE_SQL);
    check(crate::preflight::PREFLIGHT_CONSTRAINTS_SQL);
    check(crate::preflight::PREFLIGHT_LEADING_INDEXES_SQL);
}

#[test]
fn session_and_ddl_text_is_skipped_but_queries_are_not() {
    for stmt in crate::config::session_init_statements(chrono_tz::Asia::Taipei) {
        debug_check(&stmt);
    }
    debug_check(&crate::config::session_init_block(chrono_tz::UTC));
    let r = std::panic::catch_unwind(|| debug_check("SELECT * FROM T WHERE C = 'ABC'"));
    assert_eq!(r.is_err(), cfg!(debug_assertions));
}

#[test]
fn time_mode_builders_pass_the_runtime_guard() {
    use crate::schema::CdcCaptureMode;
    use crate::sql::{TIME_CDC_BUCKET_SECS, TimeChangeProbeTarget};
    let mut cols = vec![ReadColumn {
        name: crate::schema::CDC_ROWID_ALIAS.into(),
        oracle_type: OracleColumnType::Varchar2 { byte_len: 32 },
        arrow_type: DataType::Utf8,
    }];
    cols.extend(columns());
    let rowids: Vec<String> = (0..20).map(|i| format!("AAAR{i:014}")).collect();
    for t in [
        OracleColumnType::Date,
        OracleColumnType::Timestamp { scale: 6 },
        OracleColumnType::TimestampTz { scale: 6 },
        OracleColumnType::TimestampLtz { scale: 9 },
    ] {
        let c = "CDC_CREATED_AT";
        check(&sql::build_time_cdc_range_query("mfg", "q_cdc", &cols, c, &t).unwrap());
        check(
            &sql::build_time_cdc_bucket_count_query("mfg", "q_cdc", c, &t, TIME_CDC_BUCKET_SECS)
                .unwrap(),
        );
        check(
            &sql::build_time_cdc_bucket_digest_query("mfg", "q_cdc", c, &t, TIME_CDC_BUCKET_SECS)
                .unwrap(),
        );
        check(&sql::build_time_cdc_rowid_list_query("mfg", "q_cdc", c, &t).unwrap());
        check(&sql::build_time_cdc_range_estimate_query("mfg", "q_cdc", c, &t).unwrap());
        for n in [1, 17, 20] {
            for (q, _) in
                sql::build_time_cdc_fetch_by_rowid_queries("mfg", "q_cdc", &cols, &rowids[..n])
                    .unwrap()
            {
                check(&q);
            }
        }
        let targets: Vec<_> = (0..40)
            .map(|i| {
                TimeChangeProbeTarget::new(format!("t{i}"), "mfg", format!("Q{i}"), c, t.clone())
            })
            .collect();
        for (q, _) in sql::build_time_cdc_change_probe_queries(&targets, 32).unwrap() {
            check(&q);
        }
        let table = CdcTable {
            owner: "mfg".into(),
            table: "q_cdc".into(),
            mode: CdcCaptureMode::Time,
            columns: CdcColumnNames::default(),
            scn_column: Some("CDC_SCN".into()),
            created_at_type: t,
        };
        check(&crate::purge::build_time_delete_batch_sql(&table).unwrap());
        check(&crate::purge::build_time_purge_count_sql(&table).unwrap());
        check(&crate::purge::build_time_partition_stats_sql(&table, "SYS_P42").unwrap());
    }
}
