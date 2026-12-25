//! Live `log -> raw` apply on the test Doris, checked against `FakeDoris` (the behaviour spec).
#![cfg(feature = "it")]
mod support;

use dse_engine::{
    CdcOp, FakeDoris, RawApplier, RawTarget, SwapTarget,
    testkit::{lot_row, lot_schema, lot_schema_with_meta, renamed_meta},
    traits::ApplyRequest,
};
use dse_sink_doris::{
    Doris,
    apply::{Bindings, DorisRawApplier, TableBinding},
};
use mysql_async::prelude::Queryable;
use std::collections::BTreeMap;
use support::*;

fn spec(serial: u64, op: CdcOp, uk: &str, value: i64) -> LogSpec {
    LogSpec {
        serial,
        op,
        epoch: 1,
        row: lot_row(uk, value, 1_766_000_000_000 + value * 1_001, serial),
        created_us: None,
    }
}

fn req(table: &str, from: u64, to: u64) -> ApplyRequest {
    ApplyRequest {
        table: table.into(),
        target: RawTarget::Live,
        batch_id_from: from,
        batch_id_to: to,
        epoch_filter: None,
        min_serial_exclusive: None,
        job_id: 9,
        key_bucket: None,
    }
}

async fn scalar(doris: &Doris, sql: String) -> u64 {
    let mut conn = doris.sql.get_conn().await.unwrap();
    conn.query_first::<u64, _>(sql).await.unwrap().unwrap()
}

/// Apply on both sides and require identical raw contents and row counts.
async fn apply_both(
    doris: &Doris,
    applier: &DorisRawApplier,
    fake: &FakeDoris,
    b: &TableBinding,
    r: &ApplyRequest,
) {
    let real = applier.apply_log_to_raw(r).await.unwrap();
    let spec = fake.apply_log_to_raw(r).await.unwrap();
    assert_eq!(real, spec, "rows_applied for {r:?}");
    assert_eq!(
        doris_raw(doris, b, RawTarget::Live).await,
        fake_raw(fake, &b.schema.table),
        "raw contents after {r:?}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn apply_semantics_with_renamed_metadata() {
    with_db(|doris, db| async move {
        let table = "lot_apply";
        let schema = lot_schema_with_meta(table, renamed_meta());
        let b = binding(schema.clone(), &db);
        create_tables(&doris, &b).await;
        let bindings = Bindings::default();
        bindings.insert(b.clone()).unwrap();
        let applier = DorisRawApplier::new(doris.clone(), bindings, "it-applier", 900).unwrap();
        let fake = FakeDoris::new();
        let mut w = LogWriter {
            doris: &doris,
            fake: &fake,
            db: &db,
            binding: &b,
            next_log_id: 1,
        };
        use CdcOp::*;
        w.write(
            10,
            &[
                spec(1, Insert, "A", 1),
                spec(2, Insert, "B", 2),
                spec(3, Insert, "C", 3),
            ],
        )
        .await;
        let second = [
            spec(4, BeforeUpdate, "A", 1),
            spec(4, Update, "A", 11),
            spec(5, BeforeUpdate, "B", 2),
            spec(5, Update, "NEWB", 12),
            spec(6, Delete, "C", 3),
        ];
        w.write(20, &second).await;
        // At-least-once resend of batch 20 under a new batch id.
        w.write(30, &second).await;
        let mut stale = spec(7, Insert, "Z", 7);
        stale.epoch = 0;
        w.write(40, &[stale, spec(8, Insert, "Y", 8)]).await;

        // Out of order: the later batches first, then the first batch.
        apply_both(&doris, &applier, &fake, &b, &req(table, 20, 30)).await;
        apply_both(&doris, &applier, &fake, &b, &req(table, 10, 10)).await;
        // Epoch filter drops the stale epoch-0 row.
        let mut epoch = req(table, 40, 40);
        epoch.epoch_filter = Some(1);
        apply_both(&doris, &applier, &fake, &b, &epoch).await;
        // Idempotent rerun over everything (with the epoch filter) changes nothing.
        let before = doris_raw(&doris, &b, RawTarget::Live).await;
        let mut all = req(table, 0, 100);
        all.epoch_filter = Some(1);
        apply_both(&doris, &applier, &fake, &b, &all).await;
        assert_eq!(doris_raw(&doris, &b, RawTarget::Live).await, before);
        // An empty range writes nothing.
        apply_both(&doris, &applier, &fake, &b, &req(table, 50, 60)).await;

        let raw = b.raw(RawTarget::Live).unwrap();
        let rows: BTreeMap<String, (String, String)> = {
            let mut conn = doris.sql.get_conn().await.unwrap();
            conn.query_map(
                format!("SELECT LOT_ID, CAST(chg_deleted AS STRING), chg_op FROM {raw}"),
                |(k, d, o): (String, String, String)| (k, (d, o)),
            )
            .await
            .unwrap()
            .into_iter()
            .collect()
        };
        let expect = |k: &str, d: &str, o: &str| {
            assert_eq!(rows.get(k), Some(&(d.to_string(), o.to_string())), "{k}");
        };
        expect("A", "0", "U");
        expect("B", "1", "B"); // old key of a UK change: tombstone
        expect("NEWB", "0", "U");
        expect("C", "1", "D");
        expect("Y", "0", "I");
        assert!(!rows.contains_key("Z"), "epoch filter");
        assert_eq!(
            scalar(
                &doris,
                format!(
                    "SELECT COUNT(*) FROM {raw} WHERE chg_deleted = 1 \
                     AND (__deleted_at IS NULL OR __deleted_at <> chg_at)"
                )
            )
            .await,
            0,
            "deleted_at = cdc_created_at for soft deletes"
        );
        assert_eq!(
            scalar(
                &doris,
                format!("SELECT COUNT(*) - COUNT(DISTINCT __write_id) FROM {raw}")
            )
            .await,
            0
        );
        assert_eq!(
            scalar(
                &doris,
                format!(
                    "SELECT COUNT(*) FROM {raw} WHERE __mode <> 'cdc' OR __job_id <> 9 \
                     OR __worker <> 'it-applier'"
                )
            )
            .await,
            0
        );
        // Without the epoch filter the stale row lands.
        apply_both(&doris, &applier, &fake, &b, &req(table, 40, 40)).await;

        // Shadow target with min_serial_exclusive; the fake applies the same request to its
        // live table, which must equal the Doris shadow.
        let swap = dse_sink_doris::swap::DorisSwapTarget::new(
            doris.clone(),
            {
                let bs = Bindings::default();
                bs.insert(b.clone()).unwrap();
                bs
            },
            std::sync::Arc::new(dse_sink_doris::swap::Always(
                dse_sink_doris::swap::TxnDecision::Abort,
            )),
            std::time::Duration::from_secs(60),
        );
        swap.prepare_shadow(table).await.unwrap();
        let shadow_fake = FakeDoris::new();
        let mut w2 = LogWriter {
            doris: &doris,
            fake: &shadow_fake,
            db: &db,
            binding: &b,
            next_log_id: 1000,
        };
        // Same log content in the second fake (the Doris log gets a harmless duplicate batch 70).
        w2.write(70, &[spec(9, Insert, "S", 9), spec(10, Insert, "T", 10)])
            .await;
        let mut sh = req(table, 70, 70);
        sh.target = RawTarget::Shadow;
        sh.min_serial_exclusive = Some(9);
        let n = applier.apply_log_to_raw(&sh).await.unwrap();
        let mut sh_live = sh.clone();
        sh_live.target = RawTarget::Live;
        assert_eq!(n, shadow_fake.apply_log_to_raw(&sh_live).await.unwrap());
        assert_eq!(
            doris_raw(&doris, &b, RawTarget::Shadow).await,
            fake_raw(&shadow_fake, table)
        );
        assert_eq!(swap.count_rows(table, RawTarget::Shadow).await.unwrap(), 1);
        // Live is untouched by the shadow apply.
        assert_eq!(
            doris_raw(&doris, &b, RawTarget::Live).await,
            fake_raw(&fake, table)
        );
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn shadow_apply_without_shadow_is_not_found() {
    with_db(|doris, db| async move {
        let b = binding(lot_schema("lot_ns"), &db);
        create_tables(&doris, &b).await;
        let bindings = Bindings::default();
        bindings.insert(b.clone()).unwrap();
        let applier = DorisRawApplier::new(doris.clone(), bindings, "it", 901).unwrap();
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
        let mut r = req("lot_ns", 1, 1);
        r.target = RawTarget::Shadow;
        assert!(matches!(
            applier.apply_log_to_raw(&r).await,
            Err(dse_core::Error::NotFound)
        ));
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn pooled_connection_keeps_enable_insert_strict_after_reuse() {
    let Ok(host) = std::env::var("DSE_DORIS_MYSQL_HOST") else {
        assert!(
            std::env::var("DSE_IT_REQUIRED").as_deref() != Ok("1"),
            "Doris environment required"
        );
        return;
    };
    let port = std::env::var("DSE_DORIS_MYSQL_PORT")
        .unwrap_or_else(|_| "9030".into())
        .parse()
        .unwrap();
    let user = std::env::var("DSE_DORIS_USER").unwrap_or_else(|_| "root".into());
    let password = std::env::var("DSE_DORIS_PASSWORD").unwrap_or_default();

    // Pool limit = 1 guarantees the second and third checkouts reuse the same physical
    // connection after `COM_RESET_CONNECTION`.
    let doris = Doris::with_connection_limit(
        &host,
        port,
        &user,
        &password,
        std::time::Duration::from_secs(5),
        std::time::Duration::from_secs(30),
        1,
    )
    .unwrap();

    let first_id = {
        let mut conn = doris.sql.get_conn().await.unwrap();
        let strict: Option<u64> = conn
            .query_first("SELECT @@enable_insert_strict")
            .await
            .unwrap();
        assert_eq!(
            strict,
            Some(1),
            "fresh pooled connection must have strict=1"
        );
        conn.query_drop("SET enable_insert_strict = false")
            .await
            .unwrap();
        conn.id()
    };
    // Give mysql_async's Drop handler a moment to return the connection to the idle pool.
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;

    // Second checkout reuses the connection; COM_RESET_CONNECTION + OptsBuilder::setup must
    // restore enable_insert_strict = 1.
    {
        let mut conn = doris.sql.get_conn().await.unwrap();
        assert_eq!(conn.id(), first_id, "expected pooled connection reuse");
        let strict: Option<u64> = conn
            .query_first("SELECT @@enable_insert_strict")
            .await
            .unwrap();
        assert_eq!(
            strict,
            Some(1),
            "reused pooled connection must still have enable_insert_strict = 1"
        );
    }
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;

    // Third checkout without any explicit SET must also remain strict = 1.
    {
        let mut conn = doris.sql.get_conn().await.unwrap();
        assert_eq!(conn.id(), first_id, "expected pooled connection reuse");
        let strict: Option<u64> = conn
            .query_first("SELECT @@enable_insert_strict")
            .await
            .unwrap();
        assert_eq!(
            strict,
            Some(1),
            "subsequent reused pooled connection must have enable_insert_strict = 1"
        );
    }
}

/// Random CDC history: inserts, deletes, same-key updates, key-changing updates, stale-epoch
/// rows and resent batches, applied in random ranges and orders on both sides.
#[tokio::test(flavor = "multi_thread")]
async fn differential_random_batches_match_fake() {
    let run_seed = |seed: u64| async move {
        with_db(move |doris, db| async move {
            let table = format!("lot_diff_{}", seed % 1000);
            let schema = if seed.is_multiple_of(2) {
                lot_schema(&table)
            } else {
                lot_schema_with_meta(&table, renamed_meta())
            };
            let b = binding(schema, &db);
            create_tables(&doris, &b).await;
            let bindings = Bindings::default();
            bindings.insert(b.clone()).unwrap();
            let applier = DorisRawApplier::new(doris.clone(), bindings, "it", 902).unwrap();
            let fake = FakeDoris::new();
            let mut w = LogWriter {
                doris: &doris,
                fake: &fake,
                db: &db,
                binding: &b,
                next_log_id: 1,
            };
            let mut rng = Rng(seed);
            let pool: Vec<String> = (0..8).map(|i| format!("K{i}")).collect();
            let mut state: BTreeMap<String, i64> = BTreeMap::new();
            let mut serial = 0u64;
            let mut batch_id = 100u64;
            let mut written: Vec<(u64, Vec<LogSpec>)> = Vec::new();
            for _ in 0..12 {
                let mut specs = Vec::new();
                for _ in 0..=rng.below(5) {
                    serial += 1;
                    let value = serial as i64 * 10 + rng.below(10) as i64;
                    let free: Vec<&String> =
                        pool.iter().filter(|k| !state.contains_key(*k)).collect();
                    let roll = rng.below(100);
                    if state.is_empty() || (roll < 35 && !free.is_empty()) {
                        let k = free[rng.below(free.len() as u64) as usize].clone();
                        specs.push(spec(serial, CdcOp::Insert, &k, value));
                        state.insert(k, value);
                    } else {
                        let keys: Vec<String> = state.keys().cloned().collect();
                        let k = keys[rng.below(keys.len() as u64) as usize].clone();
                        let old = state[&k];
                        if roll < 55 {
                            specs.push(spec(serial, CdcOp::Delete, &k, old));
                            state.remove(&k);
                        } else {
                            let new_key = if roll < 75 && !free.is_empty() {
                                free[rng.below(free.len() as u64) as usize].clone()
                            } else {
                                k.clone()
                            };
                            specs.push(spec(serial, CdcOp::BeforeUpdate, &k, old));
                            specs.push(spec(serial, CdcOp::Update, &new_key, value));
                            state.remove(&k);
                            state.insert(new_key, value);
                        }
                    }
                    if rng.below(10) == 0 {
                        let mut stale = spec(
                            serial,
                            CdcOp::Insert,
                            &pool[rng.below(8) as usize],
                            -(serial as i64),
                        );
                        stale.epoch = 0;
                        specs.push(stale);
                    }
                }
                w.write(batch_id, &specs).await;
                written.push((batch_id, specs));
                batch_id += 10;
                if rng.below(4) == 0 {
                    // Resend an earlier batch under a new id.
                    let (_, again) = written[rng.below(written.len() as u64) as usize].clone();
                    w.write(batch_id, &again).await;
                    batch_id += 10;
                }
            }
            let mut ids: Vec<u64> = (100..batch_id).step_by(10).collect();
            for _ in 0..8 {
                let i = rng.below(ids.len() as u64) as usize;
                let j = (i + rng.below(4) as usize).min(ids.len() - 1);
                let mut r = req(&table, ids[i], ids[j]);
                r.epoch_filter = (rng.below(2) == 0).then_some(1);
                if rng.below(5) == 0 {
                    r.min_serial_exclusive = Some(rng.below(serial));
                }
                apply_both(&doris, &applier, &fake, &b, &r).await;
            }
            // Cover everything, in shuffled single-batch order, twice (second pass = rerun).
            // Check rows_applied on every apply and full-table equality at the end of every pass.
            for pass in 0..2 {
                for k in (1..ids.len()).rev() {
                    ids.swap(k, rng.below(k as u64 + 1) as usize);
                }
                for id in &ids {
                    let mut r = req(&table, *id, *id);
                    r.epoch_filter = Some(1);
                    let real = applier.apply_log_to_raw(&r).await.unwrap();
                    let expected = fake.apply_log_to_raw(&r).await.unwrap();
                    assert_eq!(real, expected, "rows_applied for {r:?}");
                }
                assert_eq!(
                    doris_raw(&doris, &b, RawTarget::Live).await,
                    fake_raw(&fake, &b.schema.table),
                    "raw contents after pass {pass} (seed {seed})"
                );
            }
        })
        .await;
    };
    tokio::join!(
        run_seed(0x9e37_79b9_7f4a_7c15u64),
        run_seed(0xdead_beef_1234_5678),
        run_seed(42),
    );
}

/// Review of GA-L2: a rewind replay split into key buckets (`murmur_hash3_32` in Doris) ends
/// exactly where one whole-range apply ends, including key changes (the old key's tombstone
/// is in the `B` key's bucket, its `U` joined from the whole range), deletes and resent
/// duplicates, and the per-bucket row counts add up to the whole apply's.
#[tokio::test(flavor = "multi_thread")]
async fn key_bucket_sweep_matches_one_whole_apply() {
    with_db(|doris, db| async move {
        let table = "lot_buckets";
        let schema = lot_schema(table);
        let b = binding(schema.clone(), &db);
        create_tables(&doris, &b).await;
        let bindings = Bindings::default();
        bindings.insert(b.clone()).unwrap();
        let applier = DorisRawApplier::new(doris.clone(), bindings, "it-buckets", 901).unwrap();
        let fake = FakeDoris::new();
        let mut w = LogWriter {
            doris: &doris,
            fake: &fake,
            db: &db,
            binding: &b,
            next_log_id: 1,
        };
        use CdcOp::*;
        let inserts: Vec<LogSpec> = (0..24)
            .map(|i| spec(i + 1, Insert, &format!("K{i:02}"), i as i64))
            .collect();
        w.write(10, &inserts).await;
        let mut changes = Vec::new();
        for i in 0..24u64 {
            let s = 100 + i;
            let k = format!("K{i:02}");
            match i % 4 {
                0 => {
                    changes.push(spec(s, BeforeUpdate, &k, i as i64));
                    changes.push(spec(s, Update, &k, 1_000 + i as i64));
                }
                1 => {
                    changes.push(spec(s, BeforeUpdate, &k, i as i64));
                    changes.push(spec(s, Update, &format!("N{i:02}"), 2_000 + i as i64));
                }
                2 => changes.push(spec(s, Delete, &k, i as i64)),
                _ => {}
            }
        }
        w.write(20, &changes).await;
        // At-least-once resend under a new batch id.
        w.write(30, &changes).await;

        let whole = fake.apply_log_to_raw(&req(table, 1, 100)).await.unwrap();
        let mut rows = 0;
        for bucket in 0..4 {
            let mut r = req(table, 1, 100);
            r.key_bucket = Some((bucket, 4));
            rows += applier.apply_log_to_raw(&r).await.unwrap().rows_applied;
        }
        assert_eq!(rows, whole.rows_applied, "bucket row counts add up");
        assert_eq!(
            doris_raw(&doris, &b, RawTarget::Live).await,
            fake_raw(&fake, table),
            "four key buckets end where one whole apply ends"
        );
    })
    .await;
}
