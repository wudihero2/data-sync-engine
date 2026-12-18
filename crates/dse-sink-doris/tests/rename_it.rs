//! Live metadata column renames on Doris 4.1.5.
#![cfg(feature = "it")]
mod support;

use dse_core::meta_columns::{Layer, MetaColumn, MetaColumnNames};
use dse_engine::{
    CdcOp, FakeDoris, RawApplier, RawTarget, RawWriter, SwapTarget,
    testkit::{lot_raw_batch, lot_row, lot_schema, lot_schema_with_meta, renamed_meta},
    traits::ApplyRequest,
};
use dse_sink_doris::{
    Doris,
    apply::{Bindings, DorisRawApplier, TableBinding},
    ddl::columns,
    raw_writer::DorisRawWriter,
    rename::{renamable, rename_meta_columns, rename_sql},
    swap::{Always, DorisSwapTarget, TxnDecision},
};
use mysql_async::prelude::Queryable;
use std::{sync::Arc, time::Duration};
use support::*;

fn spec(serial: u64, op: CdcOp, uk: &str, value: i64) -> LogSpec {
    LogSpec {
        serial,
        op,
        epoch: 1,
        row: lot_row(uk, value, 1_766_000_000_000 + value, serial),
        created_us: None,
    }
}

fn bindings(b: &TableBinding) -> Bindings {
    let bs = Bindings::default();
    bs.insert(b.clone()).unwrap();
    bs
}

fn swap(doris: &Doris, b: &TableBinding) -> DorisSwapTarget {
    DorisSwapTarget::new(
        doris.clone(),
        bindings(b),
        Arc::new(Always(TxnDecision::Abort)),
        Duration::from_secs(60),
    )
}

fn apply_all(table: &str) -> ApplyRequest {
    ApplyRequest {
        table: table.into(),
        target: RawTarget::Live,
        batch_id_from: 0,
        batch_id_to: 1_000,
        epoch_filter: None,
        min_serial_exclusive: None,
        job_id: 1,
    }
}

/// Try renaming every metadata column on log, raw and shadow (holding data) and compare
/// with `renamable`.
#[tokio::test(flavor = "multi_thread")]
async fn renamability_matches_doris() {
    with_db(|doris, db| async move {
        let table = "lot_probe";
        let b = binding(lot_schema(table), &db);
        create_tables(&doris, &b).await;
        let fake = FakeDoris::new();
        LogWriter {
            doris: &doris,
            fake: &fake,
            db: &db,
            binding: &b,
            next_log_id: 1,
        }
        .write(1, &[spec(1, CdcOp::Insert, "A", 1)])
        .await;
        DorisRawApplier::new(doris.clone(), bindings(&b), "it", 906)
            .unwrap()
            .apply_log_to_raw(&apply_all(table))
            .await
            .unwrap();
        swap(&doris, &b).prepare_shadow(table).await.unwrap();
        let tables = [
            (Layer::Log, b.log().unwrap()),
            (Layer::Raw, b.raw(RawTarget::Live).unwrap()),
            (Layer::Raw, b.raw(RawTarget::Shadow).unwrap()),
        ];
        let mut conn = doris.sql.get_conn().await.unwrap();
        let mut report = Vec::new();
        for (layer, t) in &tables {
            for col in MetaColumn::ALL
                .into_iter()
                .filter(|c| c.layers().contains(layer))
            {
                let from = col.default_name();
                let to = format!("x{}", from.trim_start_matches('_'));
                let ok = conn
                    .query_drop(rename_sql(t, from, &to).unwrap())
                    .await
                    .map_err(|e| e.to_string());
                if ok.is_ok() {
                    conn.query_drop(rename_sql(t, &to, from).unwrap())
                        .await
                        .unwrap();
                }
                report.push(format!("{t} {}: {ok:?}", col.key()));
                assert_eq!(ok.is_ok(), renamable(col), "{t} {}: {ok:?}", col.key());
            }
        }
        eprintln!("{}", report.join("\n"));
        // The table still works with the default names after the round trips.
        fake.apply_log_to_raw(&apply_all(table)).await.unwrap();
        assert_eq!(
            doris_raw(&doris, &b, RawTarget::Live).await,
            fake_raw(&fake, table)
        );
    })
    .await;
}

/// Rename ten metadata columns (seq included) on tables holding data, after a simulated partial
/// failure, then keep writing and applying with the new names; compare with FakeDoris, which
/// sees every batch with the new names.
#[tokio::test(flavor = "multi_thread")]
async fn rename_with_data_is_rerunnable_and_writes_continue() {
    with_db(|doris, db| async move {
        let table = "lot_ren";
        let old = binding(lot_schema(table), &db);
        create_tables(&doris, &old).await;
        let new_schema = lot_schema_with_meta(table, renamed_meta());
        let fake = FakeDoris::new();
        let mut w = LogWriter {
            doris: &doris,
            fake: &fake,
            db: &db,
            binding: &old,
            next_log_id: 1,
        };
        use CdcOp::*;
        w.write_as(
            1,
            &[
                spec(1, Insert, "A", 1),
                spec(2, Insert, "B", 2),
                spec(3, Insert, "C", 3),
            ],
            &new_schema,
        )
        .await;
        w.write_as(
            2,
            &[spec(4, BeforeUpdate, "A", 1), spec(4, Update, "A", 11)],
            &new_schema,
        )
        .await;
        let next_log_id = w.next_log_id;
        DorisRawApplier::new(doris.clone(), bindings(&old), "it", 907)
            .unwrap()
            .apply_log_to_raw(&apply_all(table))
            .await
            .unwrap();
        fake.apply_log_to_raw(&apply_all(table)).await.unwrap();
        // A shadow holding data is renamed too.
        swap(&doris, &old).prepare_shadow(table).await.unwrap();
        DorisRawWriter::new(doris.clone(), bindings(&old))
            .write_raw(
                &lot_raw_batch(
                    &old.schema,
                    RawTarget::Shadow,
                    "s",
                    &[("S", 5, 1_766_000_000_000, 1)],
                    1,
                    1,
                    "MFGA",
                )
                .unwrap(),
            )
            .await
            .unwrap();

        // Partial failure: the seq rename already happened on log only.
        doris
            .query(&rename_sql(&old.log().unwrap(), "__seq", "chg_seq").unwrap())
            .await
            .unwrap();
        let ddl = table_ddl(&old);
        let report = rename_meta_columns(&doris, &ddl, &renamed_meta())
            .await
            .unwrap();
        let log_seq = report
            .steps
            .iter()
            .find(|s| s.column == MetaColumn::Seq && s.table.ends_with("_log"))
            .unwrap();
        assert!(!log_seq.applied, "already renamed on log");
        assert!(
            report
                .steps
                .iter()
                .any(|s| s.column == MetaColumn::Seq && s.table.ends_with("__shadow") && s.applied)
        );
        assert_eq!(
            report.steps.iter().filter(|s| s.applied).count(),
            report.steps.len() - 1
        );
        // A full rerun is a no-op.
        let again = rename_meta_columns(&doris, &ddl, &renamed_meta())
            .await
            .unwrap();
        assert!(again.steps.iter().all(|s| !s.applied), "{:?}", again.steps);
        // Renaming back to an impossible state is refused, not half-applied.
        let date = MetaColumnNames::with_overrides([(MetaColumn::CdcDate, "chg_date")]).unwrap();
        assert!(
            rename_meta_columns(&doris, &report.ddl, &date)
                .await
                .is_err()
        );

        // The renamed layout is exactly what ddl.rs would create with the new names
        // (dse:meta comments and the sequence column included), shadow too.
        let new = report.ddl.binding.clone();
        assert_eq!(new.schema, new_schema);
        let check = report.ddl.ensure(&doris).await.unwrap();
        assert!(check.is_clean(), "{:?}", check.diffs);
        let shadow_cols = columns(&doris, &db, &new.shadow_table()).await.unwrap();
        let seq = shadow_cols.iter().find(|c| c.name == "chg_seq").unwrap();
        assert_eq!(seq.comment, "dse:meta=seq");
        assert_eq!(
            swap(&doris, &new)
                .count_rows(table, RawTarget::Shadow)
                .await
                .unwrap(),
            1
        );

        // Old data reads back under the new names.
        assert_eq!(
            doris_raw(&doris, &new, RawTarget::Live).await,
            fake_raw(&fake, table)
        );
        // Writes and applies continue with the new names, including changes to old rows.
        let mut w = LogWriter {
            doris: &doris,
            fake: &fake,
            db: &db,
            binding: &new,
            next_log_id,
        };
        w.write(
            3,
            &[
                spec(5, BeforeUpdate, "B", 2),
                spec(5, Update, "B_NEW", 22),
                spec(6, Delete, "C", 3),
                spec(7, Insert, "D", 4),
            ],
        )
        .await;
        // An older batch resent after the rename, and an older seq for A: both lose to newer rows.
        w.write(4, &[spec(4, Update, "A", 11), spec(2, Insert, "B", 2)])
            .await;
        let applier = DorisRawApplier::new(doris.clone(), bindings(&new), "it", 908).unwrap();
        for (from, to) in [(3, 3), (4, 4), (0, 1_000)] {
            let mut r = apply_all(table);
            r.batch_id_from = from;
            r.batch_id_to = to;
            assert_eq!(
                applier.apply_log_to_raw(&r).await.unwrap(),
                fake.apply_log_to_raw(&r).await.unwrap()
            );
            assert_eq!(
                doris_raw(&doris, &new, RawTarget::Live).await,
                fake_raw(&fake, table),
                "after {from}..={to}"
            );
        }
        let mut conn = doris.sql.get_conn().await.unwrap();
        let visible: Vec<String> = conn
            .query(format!(
                "SELECT LOT_ID FROM `{db}_v`.`{table}` ORDER BY LOT_ID"
            ))
            .await
            .unwrap();
        assert_eq!(visible, ["A", "B_NEW", "D"]);
    })
    .await;
}
