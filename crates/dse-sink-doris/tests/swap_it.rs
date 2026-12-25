//! Live shadow lifecycle, swap and two-phase settlement on the test Doris.
#![cfg(feature = "it")]
mod support;

use dse_coord_local::{Local, SystemClock};
use dse_core::meta_columns::MetaColumn;
use dse_engine::{
    MemoryNotifier, RawTarget, SwapTarget, WriteGate,
    testkit::{lot_schema, lot_schema_with_meta, renamed_meta},
};
use dse_sink_doris::{
    Doris, Format, LoadMode,
    apply::{Bindings, TableBinding},
    swap::{
        Always, BackupDrop, DorisSwapTarget, ReconcileOutcome, TxnDecision, parse_backup_comment,
    },
};
use mysql_async::prelude::Queryable;
use serde_json::{Map, Value, json};
use std::{
    collections::BTreeSet,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};
use support::*;

fn target(
    doris: &Doris,
    b: &TableBinding,
    decision: TxnDecision,
    retention: Duration,
) -> DorisSwapTarget {
    let bindings = Bindings::default();
    bindings.insert(b.clone()).unwrap();
    DorisSwapTarget::new(
        doris.clone(),
        bindings,
        Arc::new(Always(decision)),
        retention,
    )
    .with_settle_timeout(Duration::from_secs(30))
}

/// JSON lines for direct raw rows with the given LOT_IDs.
fn raw_rows(b: &TableBinding, keys: &[String], seq: i64) -> Vec<u8> {
    let s = &b.schema;
    let n = |c| s.meta_name(c).to_string();
    let mut body = Vec::new();
    for k in keys {
        let mut o = Map::new();
        o.insert("LOT_ID".into(), json!(k));
        o.insert("STEP_NO".into(), json!(1));
        o.insert("QTY".into(), json!("1.000"));
        o.insert("NOTE".into(), Value::Null);
        o.insert("UPDATED_AT".into(), json!(ts_text(base_us())));
        o.insert("ROW_VERSION".into(), json!(1));
        o.insert(n(MetaColumn::Src), json!("MFGA"));
        o.insert(n(MetaColumn::Epoch), json!(1));
        o.insert(n(MetaColumn::Seq), json!(seq.to_string()));
        o.insert(n(MetaColumn::Mode), json!("batch_full"));
        o.insert(n(MetaColumn::JobId), json!(1));
        o.insert(n(MetaColumn::Worker), json!("it"));
        o.insert(n(MetaColumn::ExtractedAt), json!(ts_text(base_us())));
        o.insert(n(MetaColumn::IsDeleted), json!(0));
        o.insert(n(MetaColumn::WriteId), json!(1));
        serde_json::to_writer(&mut body, &Value::Object(o)).unwrap();
        body.push(b'\n');
    }
    body
}

async fn keys(doris: &Doris, b: &TableBinding, t: RawTarget) -> BTreeSet<String> {
    let mut conn = doris.sql.get_conn().await.unwrap();
    conn.query::<String, _>(format!("SELECT LOT_ID FROM {}", b.raw(t).unwrap()))
        .await
        .unwrap()
        .into_iter()
        .collect()
}

#[tokio::test(flavor = "multi_thread")]
async fn shadow_lifecycle_swap_and_backup_marker() {
    with_db(|doris, db| async move {
        let b = binding(lot_schema_with_meta("lot_swap", renamed_meta()), &db);
        create_tables(&doris, &b).await;
        doris
            .query(&format!(
                "ALTER TABLE {} MODIFY COMMENT 'raw lot table'",
                b.raw(RawTarget::Live).unwrap()
            ))
            .await
            .unwrap();
        let swap = target(&doris, &b, TxnDecision::Abort, Duration::from_secs(3600));
        let old: Vec<String> = (0..3).map(|i| format!("OLD{i}")).collect();
        let new: Vec<String> = (0..5).map(|i| format!("NEW{i}")).collect();
        doris
            .load(&db, &b.raw_table, 1, Format::JsonLines, LoadMode::Off, raw_rows(&b, &old, 1))
            .await
            .unwrap();

        // Missing shadow: swap is NotFound.
        assert!(matches!(
            swap.swap_shadow("lot_swap").await,
            Err(dse_core::Error::NotFound)
        ));
        swap.prepare_shadow("lot_swap").await.unwrap();
        assert_eq!(swap.count_rows("lot_swap", RawTarget::Shadow).await.unwrap(), 0);
        doris
            .load(&db, &b.shadow_table(), 1, Format::JsonLines, LoadMode::Off, raw_rows(&b, &new, 1))
            .await
            .unwrap();
        // A second prepare on an unswapped shadow recreates it empty.
        swap.prepare_shadow("lot_swap").await.unwrap();
        assert_eq!(swap.count_rows("lot_swap", RawTarget::Shadow).await.unwrap(), 0);
        doris
            .load(&db, &b.shadow_table(), 1, Format::JsonLines, LoadMode::Off, raw_rows(&b, &new, 1))
            .await
            .unwrap();
        assert_eq!(swap.count_rows("lot_swap", RawTarget::Shadow).await.unwrap(), 5);
        assert_eq!(swap.count_rows("lot_swap", RawTarget::Live).await.unwrap(), 3);

        let receipt = swap.swap_shadow("lot_swap").await.unwrap();
        assert_eq!(receipt.live_rows_after_swap, 5);
        assert_eq!(receipt.backup_rows_in_shadow, 3);
        assert_eq!(keys(&doris, &b, RawTarget::Live).await, new.iter().cloned().collect());
        assert_eq!(keys(&doris, &b, RawTarget::Shadow).await, old.iter().cloned().collect());

        let marker = swap.backup_retention("lot_swap").await.unwrap().unwrap();
        assert_eq!(marker.table, "lot_swap");
        assert_eq!(marker.retain_until_ms - marker.swapped_at_ms, 3_600_000);
        let shadow_comment = swap
            .table_comment(&db, &b.shadow_table())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(parse_backup_comment(&shadow_comment), Some(marker));
        assert_eq!(
            swap.table_comment(&db, &b.raw_table).await.unwrap().as_deref(),
            Some("raw lot table"),
            "new live table keeps the live comment"
        );
        // Sequence column and MOW survive the swap on the new live table.
        let create: Vec<(String, String)> = doris
            .sql
            .get_conn()
            .await
            .unwrap()
            .query(format!("SHOW CREATE TABLE {}", b.raw(RawTarget::Live).unwrap()))
            .await
            .unwrap();
        assert!(create[0].1.contains("chg_seq"), "{}", create[0].1);

        // Retained backup: neither drop nor prepare may remove it.
        assert!(swap.drop_shadow("lot_swap").await.is_err());
        assert!(swap.prepare_shadow("lot_swap").await.is_err());
        assert_eq!(swap.count_rows("lot_swap", RawTarget::Shadow).await.unwrap(), 3);
        // A second DataInit archives the retained backup instead of deleting it.
        let rotation = swap.plan_backup_rotation("lot_swap").await.unwrap();
        assert!(rotation.drops.is_empty());
        let archive = rotation.archive_name.clone().unwrap();
        assert!(swap.execute_backup_rotation(&rotation).await.unwrap().is_empty());
        assert!(swap.table_comment(&db, &archive).await.unwrap().is_some());
        swap.prepare_shadow("lot_swap").await.unwrap();
        // Emulate the next successful swap's retention marker: the one archive slot
        // is occupied, so another rotation cannot break its unexpired promise.
        doris.query(&format!("ALTER TABLE {} MODIFY COMMENT '{}'", b.raw(RawTarget::Shadow).unwrap(), shadow_comment)).await.unwrap();
        assert!(swap.plan_backup_rotation("lot_swap").await.is_err());
        doris.query(&format!("ALTER TABLE `{db}`.`{archive}` MODIFY COMMENT 'dse:backup of=lot_swap swapped_at_ms=1 retain_until_ms=2'")).await.unwrap();
        let cleanup = swap.plan_backup_rotation("lot_swap").await.unwrap();
        assert_eq!(cleanup.drops.len(), 1);
        assert_eq!(cleanup.drops[0].archive, archive);
        // Caller would persist this plan before executing it.
        let dropped = swap.execute_backup_rotation(&cleanup).await.unwrap();
        assert_eq!(dropped.len(), 1);
        assert!(swap.table_comment(&db, &archive).await.unwrap().is_none());
        // Restore an active shadow backup for the legacy retention checks below.
        swap.prepare_shadow("lot_swap").await.unwrap();
        doris.query(&format!("ALTER TABLE {} MODIFY COMMENT '{}'", b.raw(RawTarget::Shadow).unwrap(), shadow_comment)).await.unwrap();
        // Once retention has expired the backup goes.
        let expired = target(&doris, &b, TxnDecision::Abort, Duration::ZERO);
        let again = expired.prepare_shadow("lot_swap").await;
        // The first target recorded a 1 h retention; rewrite the marker as expired.
        assert!(again.is_err());
        doris
            .query(&format!(
                "ALTER TABLE {} MODIFY COMMENT 'dse:backup of=lot_swap swapped_at_ms=1 retain_until_ms=2'",
                b.raw(RawTarget::Shadow).unwrap()
            ))
            .await
            .unwrap();
        expired.drop_shadow("lot_swap").await.unwrap();
        assert!(swap.backup_retention("lot_swap").await.unwrap().is_none());
        assert!(swap.table_comment(&db, &b.shadow_table()).await.unwrap().is_none());
        // Dropping an absent shadow is fine.
        expired.drop_shadow("lot_swap").await.unwrap();
    })
    .await;
}

/// Snapshot resume: a prepared shadow carries its generation tag; a prepare that keeps that
/// generation keeps the shadow with its rows, any other prepare recreates it under the new
/// generation, and a swap replaces the tag (the old live becomes the tag-free backup).
#[tokio::test(flavor = "multi_thread")]
async fn shadow_job_tag_keeps_or_recreates_the_shadow() {
    with_db(|doris, db| async move {
        let b = binding(lot_schema("lot_resume"), &db);
        create_tables(&doris, &b).await;
        let swap = target(&doris, &b, TxnDecision::Abort, Duration::from_secs(3600));
        let rows: Vec<String> = (0..5).map(|i| format!("R{i}")).collect();
        let tag = |g: &str| dse_sink_doris::swap::shadow_job_comment(&b.raw_table, g);

        assert!(
            !swap
                .prepare_shadow_for_job("lot_resume", Some("g0"), "g1")
                .await
                .unwrap()
        );
        assert_eq!(
            swap.table_comment(&db, &b.shadow_table()).await.unwrap(),
            Some(tag("g1"))
        );
        doris
            .load(
                &db,
                &b.shadow_table(),
                1,
                Format::JsonLines,
                LoadMode::Off,
                raw_rows(&b, &rows, 0),
            )
            .await
            .unwrap();
        // Resuming generation g1 keeps the shadow and its rows.
        assert!(
            swap.prepare_shadow_for_job("lot_resume", Some("g1"), "g2")
                .await
                .unwrap()
        );
        assert_eq!(
            swap.count_rows("lot_resume", RawTarget::Shadow)
                .await
                .unwrap(),
            5
        );
        // Not resuming: recreated empty under a new generation.
        assert!(
            !swap
                .prepare_shadow_for_job("lot_resume", None, "g3")
                .await
                .unwrap()
        );
        assert_eq!(
            swap.count_rows("lot_resume", RawTarget::Shadow)
                .await
                .unwrap(),
            0
        );
        doris
            .load(
                &db,
                &b.shadow_table(),
                1,
                Format::JsonLines,
                LoadMode::Off,
                raw_rows(&b, &rows, 0),
            )
            .await
            .unwrap();
        // An older generation (a stale record): never kept, recreated under g4.
        assert!(
            !swap
                .prepare_shadow_for_job("lot_resume", Some("g1"), "g4")
                .await
                .unwrap()
        );
        assert_eq!(
            swap.count_rows("lot_resume", RawTarget::Shadow)
                .await
                .unwrap(),
            0
        );
        assert_eq!(
            swap.table_comment(&db, &b.shadow_table()).await.unwrap(),
            Some(tag("g4"))
        );
        doris
            .load(
                &db,
                &b.shadow_table(),
                1,
                Format::JsonLines,
                LoadMode::Off,
                raw_rows(&b, &rows, 0),
            )
            .await
            .unwrap();
        swap.swap_shadow("lot_resume").await.unwrap();
        assert_eq!(
            keys(&doris, &b, RawTarget::Live).await,
            rows.iter().cloned().collect()
        );
        let backup = swap
            .table_comment(&db, &b.shadow_table())
            .await
            .unwrap()
            .unwrap();
        assert!(parse_backup_comment(&backup).is_some(), "{backup}");
        let live = swap.table_comment(&db, &b.raw_table).await.unwrap();
        assert_ne!(live, Some(tag("g4")), "the tag does not travel to live");
        // The backup is no shadow of g4: a resume cannot keep it (and must not drop a
        // retained backup).
        assert!(
            swap.prepare_shadow_for_job("lot_resume", Some("g4"), "g5")
                .await
                .is_err()
        );
    })
    .await;
}

/// Precommitted 2PC loads on either table are settled before the swap.
#[tokio::test(flavor = "multi_thread")]
async fn swap_settles_precommitted_transactions() {
    for decision in [TxnDecision::Commit, TxnDecision::Abort] {
        with_db(move |doris, db| async move {
            let b = binding(lot_schema("lot_2pc"), &db);
            create_tables(&doris, &b).await;
            let swap = target(&doris, &b, decision, Duration::from_secs(60));
            swap.prepare_shadow("lot_2pc").await.unwrap();
            let live = doris
                .load(
                    &db,
                    &b.raw_table,
                    7,
                    Format::JsonLines,
                    LoadMode::TwoPhase,
                    raw_rows(&b, &["P_LIVE".into()], 1),
                )
                .await
                .unwrap();
            let shadow = doris
                .load(
                    &db,
                    &b.shadow_table(),
                    8,
                    Format::JsonLines,
                    LoadMode::TwoPhase,
                    raw_rows(&b, &["P_SHADOW".into()], 1),
                )
                .await
                .unwrap();
            let open = swap
                .open_transactions(&db, &[b.raw_table.clone(), b.shadow_table()])
                .await
                .unwrap();
            let ids: BTreeSet<u64> = open.iter().map(|t| t.id).collect();
            assert_eq!(
                ids,
                [live.transaction.unwrap(), shadow.transaction.unwrap()].into(),
                "{open:?}"
            );
            assert!(open.iter().all(|t| t.status == "PRECOMMITTED"), "{open:?}");

            swap.swap_shadow("lot_2pc").await.unwrap();
            assert!(
                swap.open_transactions(&db, &[b.raw_table.clone(), b.shadow_table()])
                    .await
                    .unwrap()
                    .is_empty()
            );
            // Committed rows landed before the swap: live's row is now in the backup.
            let (in_live, in_backup) = (
                keys(&doris, &b, RawTarget::Live).await,
                keys(&doris, &b, RawTarget::Shadow).await,
            );
            match decision {
                TxnDecision::Commit => {
                    assert_eq!(in_live, ["P_SHADOW".to_string()].into());
                    assert_eq!(in_backup, ["P_LIVE".to_string()].into());
                }
                TxnDecision::Abort => {
                    assert!(in_live.is_empty() && in_backup.is_empty());
                }
            }
        })
        .await;
    }
}

/// A writer keeps loading into live under the shared write gate while the swap takes the
/// exclusive gate: every acknowledged row ends up in exactly the table it was written to.
#[tokio::test(flavor = "multi_thread")]
async fn swap_under_write_gate_loses_no_rows() {
    with_db(|doris, db| async move {
        let b = binding(lot_schema("lot_gate"), &db);
        create_tables(&doris, &b).await;
        let swap = Arc::new(target(
            &doris,
            &b,
            TxnDecision::Abort,
            Duration::from_secs(60),
        ));
        swap.prepare_shadow("lot_gate").await.unwrap();
        doris
            .load(
                &db,
                &b.shadow_table(),
                1,
                Format::JsonLines,
                LoadMode::Off,
                raw_rows(&b, &["SEED".into()], 1),
            )
            .await
            .unwrap();
        let clock = Arc::new(SystemClock::default());
        let coord = Arc::new(Local::new(clock.clone() as _));
        let gate = Arc::new(WriteGate::new(
            coord.clone() as _,
            coord.clone() as _,
            Arc::new(MemoryNotifier::new()) as _,
            clock as _,
            2,
            Duration::from_secs(30),
        ));
        let swapped = Arc::new(AtomicBool::new(false));

        let writer = {
            let (doris, db, b, gate, swapped) = (
                doris.clone(),
                db.clone(),
                b.clone(),
                gate.clone(),
                swapped.clone(),
            );
            tokio::spawn(async move {
                let (mut before, mut after) = (Vec::new(), Vec::new());
                for i in 0..40 {
                    let permit = loop {
                        match gate.acquire_shared("lot_gate", "writer").await {
                            Ok(p) => break p,
                            Err(_) => tokio::time::sleep(Duration::from_millis(20)).await,
                        }
                    };
                    let key = format!("W{i:03}");
                    let was_swapped = swapped.load(Ordering::SeqCst);
                    doris
                        .load(
                            &db,
                            &b.raw_table,
                            i,
                            Format::JsonLines,
                            LoadMode::Off,
                            raw_rows(&b, std::slice::from_ref(&key), 1),
                        )
                        .await
                        .unwrap();
                    permit.release().await.unwrap();
                    if was_swapped {
                        after.push(key)
                    } else {
                        before.push(key)
                    }
                    tokio::time::sleep(Duration::from_millis(30)).await;
                }
                (before, after)
            })
        };
        tokio::time::sleep(Duration::from_millis(400)).await;
        let permit = gate
            .acquire_exclusive(
                "lot_gate",
                "swapper",
                Duration::from_secs(30),
                Duration::from_millis(20),
            )
            .await
            .unwrap();
        swap.swap_shadow("lot_gate").await.unwrap();
        swapped.store(true, Ordering::SeqCst);
        permit.release().await.unwrap();
        let (before, after) = writer.await.unwrap();
        assert!(
            !before.is_empty() && !after.is_empty(),
            "{before:?} {after:?}"
        );

        let live = keys(&doris, &b, RawTarget::Live).await;
        let backup = keys(&doris, &b, RawTarget::Shadow).await;
        let expect_live: BTreeSet<String> =
            after.iter().cloned().chain(["SEED".to_string()]).collect();
        assert_eq!(live, expect_live);
        assert_eq!(backup, before.iter().cloned().collect());
    })
    .await;
}

/// A crash during an audited archive drop leaves intents without receipts. Reconciliation
/// drops only a table that is still exactly the planned expired backup.
#[tokio::test(flavor = "multi_thread")]
async fn interrupted_backup_drop_reconciliation() {
    with_db(|doris, db| async move {
        let b = binding(lot_schema("lot_rec"), &db);
        create_tables(&doris, &b).await;
        let swap = target(&doris, &b, TxnDecision::Abort, Duration::from_secs(3600));
        let live = b.raw(RawTarget::Live).unwrap();
        let archive = |s: &str| format!("lot_rec__backup_{}", s.repeat(32));
        let make = |name: String, comment: &'static str| {
            let doris = doris.clone();
            let db = db.clone();
            let live = live.clone();
            async move {
                doris
                    .query(&format!("CREATE TABLE `{db}`.`{name}` LIKE {live}"))
                    .await
                    .unwrap();
                doris
                    .query(&format!(
                        "ALTER TABLE `{db}`.`{name}` MODIFY COMMENT '{comment}'"
                    ))
                    .await
                    .unwrap();
            }
        };
        let expired = "dse:backup=true table=lot_rec swapped_at_ms=1 retain_until_ms=2";
        make(archive("a"), expired).await;
        make(archive("b"), expired).await; // expired, but no intent names it
        make(
            b.shadow_table(),
            "dse:backup=true table=lot_rec swapped_at_ms=1 retain_until_ms=99999999999999",
        )
        .await;
        let record = |name: String, expiry_ms| BackupDrop {
            table: "lot_rec".into(),
            archive: name,
            expiry_ms,
            reason: "retention expired".into(),
        };

        // Still the planned expired backup: dropped.
        assert_eq!(
            swap.reconcile_backup_drop(&record(archive("a"), 2))
                .await
                .unwrap(),
            ReconcileOutcome::Dropped
        );
        assert!(
            swap.table_comment(&db, &archive("a"))
                .await
                .unwrap()
                .is_none()
        );
        // Already gone (the crash came after the DROP): receipt only.
        assert_eq!(
            swap.reconcile_backup_drop(&record(archive("a"), 2))
                .await
                .unwrap(),
            ReconcileOutcome::Gone
        );
        assert_eq!(
            swap.reconcile_backup_drop(&record(archive("c"), 2))
                .await
                .unwrap(),
            ReconcileOutcome::Gone
        );
        // The planned expired shadow was replaced by a newer, retained backup: not dropped.
        assert_eq!(
            swap.reconcile_backup_drop(&record(b.shadow_table(), 2))
                .await
                .unwrap(),
            ReconcileOutcome::Gone
        );
        assert!(
            swap.table_comment(&db, &b.shadow_table())
                .await
                .unwrap()
                .is_some()
        );
        // An intent for a backup that has not expired (clock skew) stays pending.
        assert_eq!(
            swap.reconcile_backup_drop(&record(b.shadow_table(), 99_999_999_999_999))
                .await
                .unwrap(),
            ReconcileOutcome::Kept
        );
        assert!(
            swap.table_comment(&db, &b.shadow_table())
                .await
                .unwrap()
                .is_some()
        );
        // The backup no intent names is untouched.
        assert!(
            swap.table_comment(&db, &archive("b"))
                .await
                .unwrap()
                .is_some()
        );
    })
    .await;
}

/// A raw table partitioned on a date key column (gap-b G21): the configured DDL creates it with
/// `AUTO PARTITION`, the DataInit shadow keeps the layout through `CREATE TABLE ... LIKE`, rows
/// spread over day partitions on load, and a changed layout is applied by the next shadow
/// (re-laid out from the configured DDL) and swap, with the rows intact.
#[tokio::test(flavor = "multi_thread")]
async fn partitioned_raw_survives_shadow_swap_and_relayout() {
    use arrow::datatypes::{DataType, TimeUnit};
    use dse_core::{PartitionGranularity, RawPartition};
    use dse_engine::payload::{CdcColumns, ColumnDef, TableSchema};
    use dse_sink_doris::ddl::auto_partition_clause;

    with_db(|doris, db| async move {
        let cols = vec![
            ColumnDef::new("LOT_ID", DataType::Utf8, false),
            ColumnDef::new(
                "TX_AT",
                DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
                false,
            ),
            ColumnDef::new("QTY", DataType::Decimal128(18, 3), true),
        ];
        let schema = TableSchema::new(
            "lot_part",
            cols,
            ["LOT_ID", "TX_AT"],
            CdcColumns::default(),
            dse_core::meta_columns::MetaColumnNames::defaults(),
        )
        .unwrap();
        let b = binding(Arc::new(schema), &db);
        let ddl = |g| table_ddl(&b).with_raw_partition(Some(RawPartition::new("TX_AT", g)));
        let day = ddl(PartitionGranularity::Day);
        let report = day.ensure(&doris).await.unwrap();
        assert!(report.is_clean(), "{:?}", report.diffs);
        let show = |t: String| {
            let doris = doris.clone();
            let db = db.clone();
            async move {
                let mut conn = doris.sql.get_conn().await.unwrap();
                let row: (String, String) = conn
                    .query_first(format!("SHOW CREATE TABLE `{db}`.`{t}`"))
                    .await
                    .unwrap()
                    .unwrap();
                row.1
            }
        };
        let part_of = |create: &str| auto_partition_clause(create).unwrap_or_default();
        assert!(part_of(&show(b.raw_table.clone()).await).contains("'day'"));

        let rows = |keys: &[(&str, i64)]| {
            let n = |c| b.schema.meta_name(c).to_string();
            let mut body = Vec::new();
            for (k, day) in keys {
                // Fixed days: 2026-03-02 + day (0..=2 in March, 40..=41 in April).
                let at = ts_text(1_772_409_600_000_000 + day * 86_400_000_000);
                let mut o = Map::new();
                o.insert("LOT_ID".into(), json!(k));
                o.insert("TX_AT".into(), json!(at));
                o.insert("QTY".into(), json!("1.000"));
                o.insert(n(MetaColumn::Src), json!("MFGA"));
                o.insert(n(MetaColumn::Epoch), json!(1));
                o.insert(n(MetaColumn::Seq), json!("1"));
                o.insert(n(MetaColumn::Mode), json!("datainit"));
                o.insert(n(MetaColumn::JobId), json!(1));
                o.insert(n(MetaColumn::Worker), json!("it"));
                o.insert(n(MetaColumn::ExtractedAt), json!(at));
                o.insert(n(MetaColumn::IsDeleted), json!(0));
                o.insert(n(MetaColumn::WriteId), json!(1));
                serde_json::to_writer(&mut body, &Value::Object(o)).unwrap();
                body.push(b'\n');
            }
            body
        };
        let partitions = |t: String| {
            let doris = doris.clone();
            let db = db.clone();
            async move {
                let mut conn = doris.sql.get_conn().await.unwrap();
                conn.query_iter(format!("SHOW PARTITIONS FROM `{db}`.`{t}`"))
                    .await
                    .unwrap()
                    .collect::<mysql_async::Row>()
                    .await
                    .unwrap()
                    .len()
            }
        };

        // DataInit with an unchanged layout: the shadow is LIKE live and keeps the partitioning.
        // No backup retention: the second DataInit below may drop the first one's backup.
        let swap = target(&doris, &b, TxnDecision::Abort, Duration::ZERO);
        swap.register_layout(&day).unwrap();
        swap.prepare_shadow("lot_part").await.unwrap();
        assert!(part_of(&show(b.shadow_table()).await).contains("'day'"));
        doris
            .load(
                &db,
                &b.shadow_table(),
                1,
                Format::JsonLines,
                LoadMode::Off,
                rows(&[("A", 0), ("B", 1), ("C", 2), ("D", 40)]),
            )
            .await
            .unwrap();
        assert_eq!(partitions(b.shadow_table()).await, 4);
        swap.swap_shadow("lot_part").await.unwrap();
        assert_eq!(
            swap.count_rows("lot_part", RawTarget::Live).await.unwrap(),
            4
        );
        assert!(part_of(&show(b.raw_table.clone()).await).contains("'day'"));

        // The configured layout changes to monthly (an approved identity change): ensure only
        // reports it, the next DataInit re-lays the shadow out and the swap applies it.
        let month = ddl(PartitionGranularity::Month);
        let report = month.ensure(&doris).await.unwrap();
        assert!(
            report
                .diffs
                .iter()
                .any(|d| format!("{d:?}").contains("raw partition")),
            "{:?}",
            report.diffs
        );
        assert!(part_of(&show(b.raw_table.clone()).await).contains("'day'"));
        swap.register_layout(&month).unwrap();
        swap.prepare_shadow("lot_part").await.unwrap();
        assert!(part_of(&show(b.shadow_table()).await).contains("'month'"));
        doris
            .load(
                &db,
                &b.shadow_table(),
                1,
                Format::JsonLines,
                LoadMode::Off,
                rows(&[("A", 0), ("B", 1), ("C", 2), ("D", 40), ("E", 41)]),
            )
            .await
            .unwrap();
        assert_eq!(partitions(b.shadow_table()).await, 2);
        swap.swap_shadow("lot_part").await.unwrap();
        assert!(part_of(&show(b.raw_table.clone()).await).contains("'month'"));
        assert_eq!(
            keys(&doris, &b, RawTarget::Live).await,
            ["A", "B", "C", "D", "E"]
                .map(String::from)
                .into_iter()
                .collect()
        );
        // The backup (old live) keeps the daily layout until it is dropped.
        assert!(part_of(&show(b.shadow_table()).await).contains("'day'"));
    })
    .await;
}
