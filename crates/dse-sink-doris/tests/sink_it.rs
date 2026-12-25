//! Live DDL, LogSink and RawWriter on the test Doris, checked against `FakeDoris`.
#![cfg(feature = "it")]
mod support;

use dse_engine::{
    CdcOp, FakeDoris, LogSink, RawApplier, RawTarget, RawWriter, SwapTarget,
    testkit::{lot_raw_batch, lot_row, lot_schema, lot_schema_with_meta, renamed_meta},
    traits::ApplyRequest,
};
use dse_sink_doris::{
    Doris,
    apply::{Bindings, DorisRawApplier},
    ddl::{ObjectState, columns},
    log_sink::DorisLogSink,
    raw_writer::DorisRawWriter,
    swap::{Always, DorisSwapTarget, TxnDecision},
};
use mysql_async::prelude::Queryable;
use std::{sync::Arc, time::Duration};
use support::*;

fn spec(serial: u64, op: CdcOp, uk: &str, value: i64, epoch: u32) -> LogSpec {
    LogSpec {
        serial,
        op,
        epoch,
        row: lot_row(uk, value, 1_766_000_000_000 + value, serial),
        created_us: None,
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn ddl_is_idempotent_and_reports_drift_without_altering() {
    with_db(|doris, db| async move {
        let b = binding(lot_schema_with_meta("lot_ddl", renamed_meta()), &db);
        let first = create_tables(&doris, &b).await;
        assert_eq!(
            (first.log, first.raw, first.raw_v),
            (
                ObjectState::Created,
                ObjectState::Created,
                ObjectState::Created
            )
        );
        let again = create_tables(&doris, &b).await;
        assert_eq!(
            (again.log, again.raw, again.raw_v),
            (
                ObjectState::Existing,
                ObjectState::Existing,
                ObjectState::Existing
            )
        );
        // Metadata comments are on the columns.
        let raw_cols = columns(&doris, &db, &b.raw_table).await.unwrap();
        let seq = raw_cols.iter().find(|c| c.name == "chg_seq").unwrap();
        assert_eq!(seq.comment, "dse:meta=seq");
        // raw_v exposes only the source columns.
        let view: Vec<String> = columns(&doris, &format!("{db}_v"), &b.raw_table)
            .await
            .unwrap()
            .into_iter()
            .map(|c| c.name)
            .collect();
        assert_eq!(
            view,
            [
                "LOT_ID",
                "STEP_NO",
                "QTY",
                "NOTE",
                "UPDATED_AT",
                "ROW_VERSION"
            ]
        );

        // Drift: a different expected type and an unexpected column are reported, not fixed.
        doris
            .query(&format!(
                "ALTER TABLE {} ADD COLUMN `EXTRA` INT NULL",
                b.raw(RawTarget::Live).unwrap()
            ))
            .await
            .unwrap();
        // Schema change is asynchronous; wait until the column shows up.
        for _ in 0..100 {
            if columns(&doris, &db, &b.raw_table)
                .await
                .unwrap()
                .iter()
                .any(|c| c.name == "EXTRA")
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        let drifted = table_ddl(&b)
            .with_source_type("LOT_ID", "VARCHAR(64)")
            .ensure(&doris)
            .await
            .unwrap();
        let found: Vec<(String, String)> = drifted
            .diffs
            .iter()
            .map(|d| (d.column.clone().unwrap_or_default(), d.what.clone()))
            .collect();
        assert!(
            found.contains(&("LOT_ID".into(), "type".into())),
            "{found:?}"
        );
        assert!(
            found.contains(&("EXTRA".into(), "extra column".into())),
            "{found:?}"
        );
        // A log table created the old way (dynamic partition window) is reported.
        let legacy = binding(lot_schema("lot_legacy"), &db);
        let auto = table_ddl(&legacy).log_sql().unwrap();
        let old_sql = auto
            .replace(
                "AUTO PARTITION BY RANGE (date_trunc(`__cdc_date`, 'day')) ()",
                "PARTITION BY RANGE(`__cdc_date`) ()",
            )
            .replace(
                "\"replication_num\" = \"1\"",
                "\"replication_num\" = \"1\", \"dynamic_partition.enable\" = \"true\", \
                 \"dynamic_partition.time_unit\" = \"DAY\", \"dynamic_partition.start\" = \"-30\", \
                 \"dynamic_partition.end\" = \"3\", \"dynamic_partition.prefix\" = \"p\", \
                 \"dynamic_partition.replication_num\" = \"1\", \"dynamic_partition.buckets\" = \"1\"",
            );
        assert_ne!(old_sql, auto);
        doris.query(&old_sql).await.unwrap();
        let report = table_ddl(&legacy).ensure(&doris).await.unwrap();
        let kinds: Vec<&str> = report.diffs.iter().map(|d| d.what.as_str()).collect();
        assert!(kinds.contains(&"auto partition by cdc_date day"), "{kinds:?}");
        assert!(kinds.contains(&"no dynamic partition window"), "{kinds:?}");
        let lot = columns(&doris, &db, &b.raw_table)
            .await
            .unwrap()
            .into_iter()
            .find(|c| c.name == "LOT_ID")
            .unwrap();
        assert_eq!(lot.sql_type.to_ascii_lowercase(), "varchar(192)");
    })
    .await;
}

/// The log never rejects a row for its date: CDC 400 days behind (an outage, or a Replay of
/// old Oracle CDC rows) loads into partitions created on demand next to today's rows.
#[tokio::test(flavor = "multi_thread")]
async fn log_accepts_rows_from_any_date() {
    with_db(|doris, db| async move {
        let table = "lot_old";
        let b = binding(lot_schema(table), &db);
        create_tables(&doris, &b).await;
        let bindings = Bindings::default();
        bindings.insert(b.clone()).unwrap();
        let applier = DorisRawApplier::new(doris.clone(), bindings, "it", 905).unwrap();
        let fake = FakeDoris::new();
        let mut w = LogWriter {
            doris: &doris,
            fake: &fake,
            db: &db,
            binding: &b,
            next_log_id: 1,
        };
        let day_us = 86_400_000_000i64;
        let now = base_us() + 3_600_000_000;
        let at = |s: LogSpec, us: i64| LogSpec {
            created_us: Some(us),
            ..s
        };
        use CdcOp::*;
        // One batch spanning 400 days ago, 399 days ago and today.
        w.write(
            1,
            &[
                at(spec(1, Insert, "OLD", 1, 1), now - 400 * day_us),
                at(spec(2, Insert, "OLD2", 2, 1), now - 399 * day_us),
                at(spec(3, Insert, "NOW", 3, 1), now),
                at(spec(6, Insert, "ANCIENT", 6, 1), now - 400 * day_us),
            ],
        )
        .await;
        // A later batch updates the old row today and deletes the other old one.
        w.write(
            2,
            &[
                at(spec(4, BeforeUpdate, "OLD", 1, 1), now),
                at(spec(4, Update, "OLD", 40, 1), now),
                at(spec(5, Delete, "OLD2", 2, 1), now),
            ],
        )
        .await;
        let mut conn = doris.sql.get_conn().await.unwrap();
        let parts: Vec<mysql_async::Row> = conn
            .query(format!("SHOW PARTITIONS FROM {}", b.log().unwrap()))
            .await
            .unwrap();
        assert!(
            parts.len() >= 3,
            "one partition per day, got {}",
            parts.len()
        );
        let req = ApplyRequest {
            table: table.into(),
            target: RawTarget::Live,
            batch_id_from: 1,
            batch_id_to: 2,
            epoch_filter: None,
            min_serial_exclusive: None,
            job_id: 1,
            key_bucket: None,
        };
        applier.apply_log_to_raw(&req).await.unwrap();
        fake.apply_log_to_raw(&req).await.unwrap();
        assert_eq!(
            doris_raw(&doris, &b, RawTarget::Live).await,
            fake_raw(&fake, table)
        );
        let visible: Vec<String> = conn
            .query(format!(
                "SELECT LOT_ID FROM `{db}_v`.`{table}` ORDER BY LOT_ID"
            ))
            .await
            .unwrap();
        assert_eq!(visible, ["ANCIENT", "NOW", "OLD"]);
        // The old CDC timestamp is carried into raw as-is.
        let old_at: Vec<String> = conn
            .query(format!(
                "SELECT CAST(`__cdc_created_at` AS STRING) FROM {} WHERE LOT_ID = 'ANCIENT'",
                b.raw(RawTarget::Live).unwrap()
            ))
            .await
            .unwrap();
        assert_eq!(old_at, [ts_text(now - 400 * day_us)]);
        let since = (now - 400 * day_us) / 1000;
        assert_eq!(
            DorisLogSink::new(doris.clone(), {
                let bs = Bindings::default();
                bs.insert(b.clone()).unwrap();
                bs
            })
            .batch_ids_since(table, since)
            .await
            .unwrap(),
            fake.batch_ids_since(table, since).await.unwrap()
        );
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn log_sink_queries_and_raw_v_match_fake() {
    with_db(|doris, db| async move {
        let table = "lot_sink";
        let b = binding(lot_schema(table), &db);
        create_tables(&doris, &b).await;
        let bindings = Bindings::default();
        bindings.insert(b.clone()).unwrap();
        let sink = DorisLogSink::new(doris.clone(), bindings.clone());
        let applier = DorisRawApplier::new(doris.clone(), bindings, "it", 903).unwrap();
        let fake = FakeDoris::new();
        assert_eq!(sink.max_batch_id(table).await.unwrap(), 0);
        assert_eq!(sink.max_serial_for_epoch(table, 1).await.unwrap(), 0);
        let mut w = LogWriter {
            doris: &doris,
            fake: &fake,
            db: &db,
            binding: &b,
            next_log_id: 1,
        };
        use CdcOp::*;
        w.write(
            5,
            &[
                spec(1, Insert, "A", 1, 1),
                spec(2, Insert, "B", 2, 1),
                spec(3, Insert, "C", 3, 0),
            ],
        )
        .await;
        w.write(
            9,
            &[
                spec(4, Delete, "B", 2, 1),
                spec(5, BeforeUpdate, "A", 1, 1),
                spec(5, Update, "A2", 5, 1),
            ],
        )
        .await;
        w.write(7, &[spec(6, Insert, "D", 8, 0)]).await;
        assert_eq!(
            sink.max_batch_id(table).await.unwrap(),
            fake.max_batch_id(table).await.unwrap()
        );
        for e in [0, 1, 2] {
            assert_eq!(
                sink.max_serial_for_epoch(table, e).await.unwrap(),
                fake.max_serial_for_epoch(table, e).await.unwrap(),
                "epoch {e}"
            );
        }
        let base_ms = base_us() / 1000;
        for since in [
            0,
            base_ms,
            base_ms + 2_500,
            base_ms + 4_500,
            base_ms + 60_000,
        ] {
            assert_eq!(
                sink.batch_ids_since(table, since).await.unwrap(),
                fake.batch_ids_since(table, since).await.unwrap(),
                "since {since}"
            );
        }
        let req = ApplyRequest {
            table: table.into(),
            target: RawTarget::Live,
            batch_id_from: 0,
            batch_id_to: 100,
            epoch_filter: Some(1),
            min_serial_exclusive: None,
            job_id: 1,
            key_bucket: None,
        };
        applier.apply_log_to_raw(&req).await.unwrap();
        fake.apply_log_to_raw(&req).await.unwrap();
        assert_eq!(
            doris_raw(&doris, &b, RawTarget::Live).await,
            fake_raw(&fake, table)
        );
        // raw_v hides deleted rows and metadata.
        let mut conn = doris.sql.get_conn().await.unwrap();
        let visible: Vec<String> = conn
            .query(format!(
                "SELECT LOT_ID FROM `{db}_v`.`{table}` ORDER BY LOT_ID"
            ))
            .await
            .unwrap();
        assert_eq!(visible, ["A2"]);
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn raw_writer_merges_by_seq_like_fake() {
    with_db(|doris, db| async move {
        let table = "lot_rw";
        let schema = lot_schema_with_meta(table, renamed_meta());
        let b = binding(schema.clone(), &db);
        create_tables(&doris, &b).await;
        let bindings = Bindings::default();
        bindings.insert(b.clone()).unwrap();
        let writer = DorisRawWriter::new(doris.clone(), bindings.clone());
        let swap = DorisSwapTarget::new(
            doris.clone(),
            bindings,
            Arc::new(Always(TxnDecision::Abort)),
            Duration::from_secs(60),
        );
        let fake = FakeDoris::new();
        let ts = 1_766_000_000_000;
        let batches = [
            (RawTarget::Live, vec![("A", 1, ts, 1), ("B", 2, ts, 1)], 10),
            (RawTarget::Live, vec![("A", 100, ts, 9)], 5), // stale seq: ignored
            (RawTarget::Live, vec![("B", 20, ts + 1, 2)], 20),
            (RawTarget::Live, vec![("B", 20, ts + 1, 2)], 20), // rerun
        ];
        for (target, rows, seq) in &batches {
            let batch = lot_raw_batch(&schema, *target, "snap", rows, *seq, 1, "MFGA").unwrap();
            assert_eq!(
                writer.write_raw(&batch).await.unwrap(),
                fake.write_raw(&batch).await.unwrap()
            );
        }
        assert_eq!(
            doris_raw(&doris, &b, RawTarget::Live).await,
            fake_raw(&fake, table)
        );
        // Empty batches write nothing.
        let empty = lot_raw_batch(&schema, RawTarget::Live, "e", &[], 1, 1, "MFGA").unwrap();
        assert_eq!(writer.write_raw(&empty).await.unwrap(), 0);

        swap.prepare_shadow(table).await.unwrap();
        fake.prepare_shadow(table).await.unwrap();
        let shadow = lot_raw_batch(
            &schema,
            RawTarget::Shadow,
            "snap",
            &[("C", 3, ts, 1), ("D", 4, ts, 1), ("E", 5, ts, 1)],
            1,
            1,
            "MFGB",
        )
        .unwrap();
        writer.write_raw(&shadow).await.unwrap();
        fake.write_raw(&shadow).await.unwrap();
        for t in [RawTarget::Live, RawTarget::Shadow] {
            assert_eq!(
                swap.count_rows(table, t).await.unwrap(),
                fake.count_rows(table, t).await.unwrap()
            );
        }
        // Shadow rows carry their own seq and src.
        let shadow_rows = doris_raw(&doris, &b, RawTarget::Shadow).await;
        assert_eq!(shadow_rows.len(), 3);
        assert!(shadow_rows.iter().all(|r| r[8].as_deref() == Some("MFGB")));
        // A mismatched layout is rejected before loading.
        let mut wrong = shadow.clone();
        wrong.schema = lot_schema(table);
        assert!(writer.write_raw(&wrong).await.is_err());
        let _: &Doris = &doris;
    })
    .await;
}

/// `log_rowids_in_range` on the real log (two days, a duplicate rowid, a NULL rowid, a renamed
/// `cdc_rowid` column) equals `FakeDoris`, prunes partitions, errors instead of cutting at the
/// limit, and a log table created before the column existed still takes serial-mode batches
/// while refusing rowids it could not store.
#[tokio::test(flavor = "multi_thread")]
async fn log_rowids_in_range_matches_fake_and_tolerates_legacy_log() {
    use dse_engine::testkit::lot_log_batch_with_rowids as batch;
    use dse_engine::{MAX_ROWID_RANGE_LIMIT, is_rowid_range_truncated};
    with_db(|doris, db| async move {
        let table = "lot_rowid";
        let schema = lot_schema_with_meta(table, renamed_meta());
        let b = binding(schema.clone(), &db);
        create_tables(&doris, &b).await;
        let bindings = Bindings::default();
        bindings.insert(b.clone()).unwrap();
        let sink = DorisLogSink::new(doris.clone(), bindings.clone());
        let fake = FakeDoris::new();

        // Day boundary three days back: rows on two daily partitions.
        let day = 86_400_000_000i64;
        let d1 = (base_us() / day - 3) * day;
        let d2 = d1 + day;
        let rows = [
            (1, d1 + day - 2_000_000, Some("AAA1")),
            (2, d1 + day - 1_000_000, Some("AAA2")),
            (3, d2 + 1_000_000, Some("BBB1")),
            (4, d2 + 1_000_000, Some("BBB1")), // same queue row, second image
            (5, d2 + 2_000_000, None),         // serial-mode row
            (6, d2 + 3_000_000, Some("BBB2")),
        ];
        let first = batch(&schema, 1, &rows[..3]);
        let second = batch(&schema, 2, &rows[3..]);
        for w in [&first, &second] {
            sink.write_log(w).await.unwrap();
            fake.write_log(w).await.unwrap();
        }
        // The column is stored under its renamed physical name.
        let mut conn = doris.sql.get_conn().await.unwrap();
        let stored: Vec<Option<String>> = conn
            .query(format!(
                "SELECT `chg_rowid` FROM {} ORDER BY `chg_serial`",
                b.log().unwrap()
            ))
            .await
            .unwrap();
        let expected: Vec<Option<String>> =
            rows.iter().map(|r| r.2.map(str::to_string)).collect();
        assert_eq!(stored, expected);

        for (lo, hi) in [
            (d1, d2 + day),                 // everything
            (d1 + day - 2_000_000, d2 + 1_000_000), // lo exclusive, hi inclusive
            (d2, d2 + 3_000_000),           // one day
            (d2 + 3_000_000, d2 + day),     // nothing after
            (d2 + 9, d2 + 9),               // empty
        ] {
            assert_eq!(
                sink.log_rowids_in_range(table, 1, lo, hi, 100).await.unwrap(),
                fake.log_rowids_in_range(table, 1, lo, hi, 100).await.unwrap(),
                "range ({lo}, {hi}]"
            );
        }
        assert_eq!(
            sink.log_rowids_in_range(table, 1, d1, d2 + day, 100).await.unwrap(),
            ["AAA1", "AAA2", "BBB1", "BBB2"]
        );

        // Truncation: exactly the limit is fine, one more is an error on both sides.
        assert_eq!(
            sink.log_rowids_in_range(table, 1, d1, d2 + day, 4).await.unwrap().len(),
            4
        );
        let e = sink.log_rowids_in_range(table, 1, d1, d2 + day, 3).await.unwrap_err();
        assert!(is_rowid_range_truncated(&e), "{e}");
        assert!(
            is_rowid_range_truncated(
                &fake.log_rowids_in_range(table, 1, d1, d2 + day, 3).await.unwrap_err()
            )
        );
        assert!(sink.log_rowids_in_range(table, 1, d1, d2, 0).await.is_err());
        assert!(
            sink.log_rowids_in_range(table, 1, d1, d2, MAX_ROWID_RANGE_LIMIT + 1)
                .await
                .is_err()
        );

        // A one-day range scans one daily partition.
        let sql = dse_sink_doris::log_sink::log_rowids_in_range_sql(&b, 1, d2, d2 + day, 10).unwrap();
        let plan: Vec<String> = conn.query(format!("EXPLAIN {sql}")).await.unwrap();
        let plan = plan.join("\n");
        assert!(plan.contains("partitions=1/2"), "no partition pruning:\n{plan}");

        // Legacy log table: created without the column.
        let lt = "lot_legacy_rowid";
        let lb = binding(lot_schema(lt), &db);
        let ddl = table_ddl(&lb);
        let with_col = ddl.log_sql().unwrap();
        let legacy_sql = with_col.replace(
            ",\n    `__cdc_rowid` VARCHAR(32) NULL COMMENT 'dse:meta=cdc_rowid'",
            "",
        );
        assert_ne!(with_col, legacy_sql);
        doris.query(&legacy_sql).await.unwrap();
        doris.query(&ddl.raw_sql().unwrap()).await.unwrap();
        doris.query(&ddl.raw_v_sql().unwrap()).await.unwrap();
        let report = ddl.ensure(&doris).await.unwrap();
        let kinds: Vec<(String, String)> = report
            .diffs
            .iter()
            .map(|d| (d.column.clone().unwrap_or_default(), d.what.clone()))
            .collect();
        assert_eq!(kinds, [("__cdc_rowid".to_string(), "missing column".to_string())]);
        let lbind = Bindings::default();
        lbind.insert(lb.clone()).unwrap();
        let lsink = DorisLogSink::new(doris.clone(), lbind);
        let lschema = lot_schema(lt);
        // Serial mode (NULL rowids) loads; reading reports no rowids.
        lsink
            .write_log(&batch(&lschema, 1, &[(1, d2 + 1, None), (2, d2 + 2, None)]))
            .await
            .unwrap();
        assert!(lsink.log_rowids_in_range(lt, 1, d2, d2 + day, 10).await.unwrap().is_empty());
        // A rowid it cannot store is refused, not dropped.
        let e = lsink
            .write_log(&batch(&lschema, 2, &[(3, d2 + 3, Some("ZZZ"))]))
            .await
            .unwrap_err();
        assert!(e.to_string().contains("add-missing"), "{e}");
        // After the operator adds the column, rowids flow.
        doris
            .query(&format!(
                "ALTER TABLE {} ADD COLUMN `__cdc_rowid` VARCHAR(32) NULL COMMENT 'dse:meta=cdc_rowid'",
                lb.log().unwrap()
            ))
            .await
            .unwrap();
        for _ in 0..100 {
            if ddl.ensure(&doris).await.unwrap().is_clean() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        assert!(ddl.ensure(&doris).await.unwrap().is_clean());
        lsink
            .write_log(&batch(&lschema, 3, &[(3, d2 + 3, Some("ZZZ"))]))
            .await
            .unwrap();
        assert_eq!(
            lsink.log_rowids_in_range(lt, 1, d2, d2 + day, 10).await.unwrap(),
            ["ZZZ"]
        );
    })
    .await;
}
