//! RestoreBackup on FakeOracle + FakeDoris (G01, GO-02, GO-03): the backup a DataInit swapped
//! out goes back under the write gate and every log batch applied after the swap is replayed,
//! so raw equals "pre-swap snapshot + all later batches". Refused when the backup is gone or
//! the log was purged past the needed point. Expired backups are dropped automatically.

mod support;

use dse_engine::testkit::{lot_key, lot_schema};
use dse_engine::{FakeOracle, RawTarget, Row, RowKey, SwapTarget};
use dse_jobs::{CdcStreamParams, DataInitParams};
use dse_pipeline::hooks::StaticPurgeBounds;
use dse_pipeline::restore::{RestorePoint, run_restore_backup};
use dse_pipeline::runners::run_data_init;
use dse_pipeline::stream::acquire_table_maintenance;
use dse_pipeline::{CdcHandle, Hooks, PipelineContext, PurgedBounds, WallClock};
use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;
use support::{Cluster, CoordStores, T};

struct H {
    ctx: PipelineContext,
    oracle: Arc<FakeOracle>,
    purge: Arc<StaticPurgeBounds>,
    cluster: Cluster,
}

fn harness(tune: impl FnOnce(&mut Cluster)) -> H {
    let clock: Arc<WallClock> = Arc::new(WallClock);
    let oracle = FakeOracle::new("MFGA", clock.clone());
    oracle.create_table(lot_schema(T));
    let mut cluster = Cluster::new(
        clock.clone(),
        CoordStores::local(clock),
        vec![oracle.clone()],
    );
    tune(&mut cluster);
    let purge = Arc::new(StaticPurgeBounds::default());
    let ctx = cluster.worker("w1").with_hooks(Hooks {
        purge: purge.clone(),
        names: cluster.names.clone(),
    });
    H {
        ctx,
        oracle,
        purge,
        cluster,
    }
}

fn rows_of(m: BTreeMap<RowKey, dse_engine::FakeRawRow>) -> BTreeMap<RowKey, Row> {
    m.into_iter().map(|(k, r)| (k, r.row)).collect()
}

impl H {
    fn raw_v(&self) -> BTreeMap<RowKey, Row> {
        self.cluster.raw_v()
    }

    fn shadow(&self) -> BTreeMap<RowKey, Row> {
        rows_of(self.cluster.doris.shadow_v(T))
    }

    /// 30 rows, a stream, a DataInit under writes; returns the stream and the restore point.
    async fn swapped(&self) -> (Arc<CdcHandle>, RestorePoint) {
        for i in 0..30 {
            self.oracle.insert(T, format!("K{i:02}"), i).unwrap();
        }
        let s = CdcHandle::start(&self.ctx, T, CdcStreamParams::default(), 1)
            .await
            .unwrap();
        support::drain(&s).await;
        let ctx = self.ctx.clone();
        let di =
            tokio::spawn(
                async move { run_data_init(&ctx, T, &DataInitParams::default(), 7).await },
            );
        let mut i = 0;
        while !di.is_finished() {
            i += 1;
            if i % 2 == 0 {
                self.oracle
                    .update(T, &format!("K{:02}", i % 20), format!("K{:02}", i % 20), i)
                    .unwrap();
            } else {
                self.oracle.insert(T, format!("D{i:04}"), i).unwrap();
            }
            s.step().await.unwrap();
            tokio::time::sleep(Duration::from_millis(1)).await;
            assert!(i < 5000, "DataInit did not finish");
        }
        di.await.unwrap().unwrap();
        support::drain(&s).await;
        assert_eq!(self.raw_v(), self.oracle.rows(T));
        let records = dse_pipeline::swap_receipt::all(self.ctx.control.config().as_ref(), T)
            .await
            .unwrap();
        let point = records
            .iter()
            .find(|r| r.job_id == 7)
            .and_then(|r| RestorePoint::of_resume(&r.resume))
            .expect("the swap records its restore point");
        (s, point)
    }

    /// Writes after the swap: updates, inserts and deletes (also of rows the backup holds).
    async fn later_writes(&self, s: &CdcHandle, round: i64) {
        for i in 0..12 {
            let k = format!("K{:02}", 20 + (i % 8));
            self.oracle.update(T, &k, &k, 10_000 * round + i).unwrap();
            self.oracle
                .insert(T, format!("L{round}_{i:02}"), i)
                .unwrap();
            s.step().await.unwrap();
        }
        self.oracle.delete(T, &format!("K{}", 20 - round)).unwrap();
        self.oracle.delete(T, &format!("L{round}_03")).unwrap();
        support::drain(s).await;
    }
}

fn applied_batch_id(p: &RestorePoint) -> u64 {
    match p {
        RestorePoint::Log {
            applied_batch_id, ..
        } => *applied_batch_id,
        RestorePoint::Incremental { .. } => panic!("a CDC table records a log point"),
    }
}

/// The equality of G01: after the restore raw is the backup plus every batch logged after
/// the swap, including writes that land while the restore holds the gate. A row the rebuilt
/// table lost (the reason to restore) is back; the backup alone would miss the later batches.
#[tokio::test(flavor = "multi_thread")]
async fn restore_is_the_backup_plus_every_later_batch() {
    let h = harness(|_| {});
    let (s, point) = h.swapped().await;
    let backup = h.shadow();
    assert!(!backup.is_empty());
    let b = applied_batch_id(&point);

    // Batches applied to the rebuilt table after the swap.
    h.later_writes(&s, 1).await;
    let after_swap = h.oracle.rows(T);
    assert_ne!(
        backup, after_swap,
        "a manual swap back (backup alone) would lose the later batches"
    );
    // The rebuilt table has a defect: a row the source still has is missing.
    assert!(h.cluster.doris.remove_live_row(T, &lot_key("K05")));
    let rebuilt = h.raw_v();
    assert_ne!(rebuilt, after_swap);

    let swaps = h.cluster.doris.swaps_committed();
    let ctx = h.ctx.clone();
    let job = tokio::spawn(async move { run_restore_backup(&ctx, T, 31).await });
    // The stream and the source keep going while the restore runs.
    let mut i = 0;
    while !job.is_finished() {
        i += 1;
        h.oracle.insert(T, format!("R{i:04}"), i).unwrap();
        s.step().await.unwrap();
        tokio::time::sleep(Duration::from_millis(1)).await;
        assert!(i < 5000, "RestoreBackup did not finish");
    }
    let out = job.await.unwrap().unwrap();
    support::drain(&s).await;

    assert_eq!(h.raw_v(), h.oracle.rows(T), "backup + every later batch");
    assert!(h.raw_v().contains_key(&lot_key("K05")));
    assert_eq!(out.replay_from, Some(b + 1));
    assert!(out.replay_to.unwrap() > b);
    assert!(out.rows_replayed > 0);
    assert_eq!(h.cluster.doris.swaps_committed(), swaps + 1);
    assert_eq!(
        h.cluster.doris.unsynchronized_swaps(),
        0,
        "swapped under the gate"
    );
    // The rebuilt (defective) table is now the backup (plus what the stream applied to it
    // before the restore took the gate).
    let swapped_out = h.shadow();
    assert!(!swapped_out.contains_key(&lot_key("K05")));
    assert!(rebuilt.iter().all(|(k, _)| swapped_out.contains_key(k)));
    let m = h.cluster.doris.shadow_marker(T).await.unwrap().unwrap();
    assert_eq!(m.retention.swapped_at_ms, out.restored_at_ms);

    // A retried job finishes with the stored outcome and swaps nothing again.
    let again = run_restore_backup(&h.ctx, T, 31).await.unwrap();
    assert_eq!(again, out);
    assert_eq!(h.cluster.doris.swaps_committed(), swaps + 1);
    // The restore's own backup has no restore point: restoring it again is refused.
    let e = run_restore_backup(&h.ctx, T, 32)
        .await
        .unwrap_err()
        .to_string();
    assert!(e.contains("no restore point"), "{e}");

    h.later_writes(&s, 2).await;
    assert_eq!(h.raw_v(), h.oracle.rows(T));
    s.shutdown(&h.ctx).await.unwrap();
}

/// purge_guard: a purge past the batch, serial or time the restore needs refuses it before
/// anything is swapped; so does a missing backup.
#[tokio::test(flavor = "multi_thread")]
async fn restore_refuses_when_the_log_was_purged_or_the_backup_is_gone() {
    let h = harness(|_| {});
    let (s, point) = h.swapped().await;
    h.later_writes(&s, 1).await;
    let b = applied_batch_id(&point);
    let live = h.raw_v();
    let backup = h.shadow();
    let swaps = h.cluster.doris.swaps_committed();
    let need_time = point.needed_time_ms().unwrap();
    let need_serial = point.needed_serial().unwrap();

    // At the needed point exactly: allowed coordinates, checked on a dry plan only below.
    for (job, bounds, why) in [
        (
            40,
            PurgedBounds {
                log_batch_id: Some(b + 2),
                ..Default::default()
            },
            "log batches below",
        ),
        (
            41,
            PurgedBounds {
                cdc_serial: Some(need_serial + 1),
                ..Default::default()
            },
            "log serials below",
        ),
        (
            42,
            PurgedBounds {
                log_time_ms: Some(need_time + 1),
                ..Default::default()
            },
            "log rows created before",
        ),
    ] {
        h.purge.set(T, bounds);
        let e = run_restore_backup(&h.ctx, T, job)
            .await
            .unwrap_err()
            .to_string();
        assert!(e.contains("refused") && e.contains(why), "{e}");
        assert_eq!(h.raw_v(), live);
        assert_eq!(h.shadow(), backup);
        assert_eq!(h.cluster.doris.swaps_committed(), swaps);
    }

    // The backup is gone (dropped by expiry or a Purge).
    h.purge.set(T, PurgedBounds::default());
    h.cluster.doris.drop_shadow(T).await.unwrap();
    let e = run_restore_backup(&h.ctx, T, 43)
        .await
        .unwrap_err()
        .to_string();
    assert!(e.contains("no retained backup"), "{e}");
    assert_eq!(h.raw_v(), live);
    assert_eq!(h.cluster.doris.swaps_committed(), swaps);
    s.shutdown(&h.ctx).await.unwrap();
}

/// A purge bound at the needed point exactly still allows the restore.
#[tokio::test(flavor = "multi_thread")]
async fn restore_runs_with_purge_bounds_at_the_needed_point() {
    let h = harness(|_| {});
    let (s, point) = h.swapped().await;
    h.later_writes(&s, 1).await;
    h.purge.set(
        T,
        PurgedBounds {
            log_batch_id: Some(applied_batch_id(&point) + 1),
            cdc_serial: point.needed_serial(),
            log_time_ms: point.needed_time_ms(),
        },
    );
    run_restore_backup(&h.ctx, T, 50).await.unwrap();
    support::drain(&s).await;
    assert_eq!(h.raw_v(), h.oracle.rows(T));
    s.shutdown(&h.ctx).await.unwrap();
}

/// GO-03: an expired backup is dropped by the stream owner without any Purge schedule, and a
/// restore of it is then refused.
#[tokio::test(flavor = "multi_thread")]
async fn expired_backup_is_dropped_automatically() {
    let h = harness(|c| {
        c.settings.backup_expiry_interval = Duration::from_millis(1);
    });
    *h.cluster.admin.expiry.lock().unwrap() = Some(h.cluster.doris.clone());
    let (s, _) = h.swapped().await;
    // Unexpired: the stream steps and keeps the backup.
    for _ in 0..5 {
        s.step().await.unwrap();
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
    let mut marker = h.cluster.doris.shadow_marker(T).await.unwrap().unwrap();
    assert!(h.cluster.admin.expiry_plans.load(Ordering::SeqCst) > 0);
    assert!(h.cluster.admin.expired.lock().unwrap().is_empty());
    // Its keep_old_hours pass (the marker's retention deadline moves to now).
    marker.retention.retain_until_ms = h.ctx_now_ms().saturating_sub(1);
    h.cluster.doris.set_shadow_marker(T, Some(marker));
    for _ in 0..50 {
        s.step().await.unwrap();
        tokio::time::sleep(Duration::from_millis(2)).await;
        if h.cluster.doris.shadow_marker(T).await.unwrap().is_none() {
            break;
        }
    }
    assert!(h.cluster.doris.shadow_marker(T).await.unwrap().is_none());
    assert_eq!(
        *h.cluster.admin.expired.lock().unwrap(),
        vec![format!("{T}__shadow")]
    );
    assert!(matches!(
        h.cluster.doris.count_rows(T, RawTarget::Shadow).await,
        Err(dse_core::Error::NotFound)
    ));
    let e = run_restore_backup(&h.ctx, T, 60)
        .await
        .unwrap_err()
        .to_string();
    assert!(e.contains("no retained backup"), "{e}");
    s.shutdown(&h.ctx).await.unwrap();
}

impl H {
    fn ctx_now_ms(&self) -> u64 {
        u64::try_from(
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_millis(),
        )
        .unwrap()
    }
}

/// A maintenance job waits for a short automatic expiry pass instead of failing; any other
/// holder is still `Busy` at once.
#[tokio::test(flavor = "multi_thread")]
async fn maintenance_waits_only_for_an_expiry_pass() {
    let h = harness(|_| {});
    let leases = h.ctx.leases.clone();
    let ttl = Duration::from_secs(5);
    let expiry = leases
        .acquire(&format!("table:{T}:expiry"), "pass", ttl)
        .await
        .unwrap()
        .unwrap();
    let held = acquire_table_maintenance(leases.clone(), T, "pass", ttl)
        .await
        .unwrap();
    let l2 = leases.clone();
    let waiter = tokio::spawn(async move { acquire_table_maintenance(l2, T, "job", ttl).await });
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(!waiter.is_finished(), "waits while the expiry pass runs");
    held.release().await.unwrap();
    leases.release(&expiry).await.unwrap();
    let job = waiter.await.unwrap().unwrap();

    // Held by a job (no expiry lease): Busy without waiting.
    let start = std::time::Instant::now();
    let other = acquire_table_maintenance(leases.clone(), T, "other", ttl).await;
    assert!(matches!(other, Err(dse_core::Error::Busy)));
    assert!(start.elapsed() < Duration::from_secs(1));
    job.release().await.unwrap();
}

/// Switch the harness table to batch-incremental (no stream, no log; BatchIncr writes raw).
fn incremental(h: &H) {
    let schema = lot_schema(T);
    let column = schema
        .watermark_column
        .clone()
        .expect("lot has a watermark");
    let mut e = h.ctx.table(T).unwrap();
    e.mode = dse_pipeline::SyncMode::Incremental {
        watermark_column: column,
    };
    h.ctx.put_table(e).unwrap();
}

/// Overlap of the incremental harness; the test waits past it so a round that resumed from
/// the current watermark would miss the changes made after the swap.
const OVERLAP_MS: u64 = 50;

fn incr_harness() -> H {
    let h = harness(|c| {
        c.settings.incr_safety_buffer = Duration::ZERO;
        c.settings.incr_overlap = Duration::from_millis(OVERLAP_MS);
    });
    incremental(&h);
    h
}

async fn incr_round(h: &H, job: u64) {
    dse_pipeline::runners::run_batch_incr(&h.ctx, T, &Default::default(), job)
        .await
        .unwrap();
}

#[derive(Clone, Copy, Debug)]
enum Rebuild {
    Full,
    DataInit,
}

async fn rebuild(h: &H, how: Rebuild, job: u64) {
    match how {
        Rebuild::Full => {
            dse_pipeline::runners::run_full(&h.ctx, T, &Default::default(), job)
                .await
                .unwrap();
        }
        Rebuild::DataInit => {
            run_data_init(&h.ctx, T, &DataInitParams::default(), job)
                .await
                .unwrap();
        }
    }
}

/// A batch_incr table has no log to replay: the restore swaps the backup back and resets the
/// incremental watermark to the one recorded for the backup minus the overlap, so the next
/// rounds re-read every change since. raw then equals the source, the lost row included.
#[tokio::test(flavor = "multi_thread")]
async fn incremental_restore_rereads_every_change_since_the_backup() {
    for how in [Rebuild::Full, Rebuild::DataInit] {
        let h = incr_harness();
        for i in 0..30 {
            h.oracle.insert(T, format!("K{i:02}"), i).unwrap();
        }
        incr_round(&h, 1).await;
        assert_eq!(h.raw_v(), h.oracle.rows(T), "{how:?}");
        let w0 = dse_pipeline::stream::load_checkpoint(&h.ctx, T, "MFGA")
            .await
            .unwrap()
            .incr_watermark_ms
            .expect("a completed round sets the watermark");

        rebuild(&h, how, 7).await;
        assert_eq!(h.raw_v(), h.oracle.rows(T), "{how:?}");
        let backup = h.shadow();

        // Changes the rounds write to the rebuilt table after the swap.
        tokio::time::sleep(Duration::from_millis(5)).await;
        for i in 0..10 {
            let k = format!("K{:02}", 20 + i);
            h.oracle.update(T, &k, &k, 5_000 + i).unwrap();
            h.oracle.insert(T, format!("N{i:02}"), i).unwrap();
        }
        // Round 2 ends well past the overlap after these changes: a round resuming from its
        // watermark would not re-read them, only the watermark reset does.
        tokio::time::sleep(Duration::from_millis(3 * OVERLAP_MS)).await;
        incr_round(&h, 2).await;
        assert_eq!(h.raw_v(), h.oracle.rows(T), "{how:?}");
        assert_ne!(
            backup,
            h.oracle.rows(T),
            "the backup alone lacks the later changes"
        );
        // The rebuilt table loses a row no later change touches.
        assert!(h.cluster.doris.remove_live_row(T, &lot_key("K05")));

        let out = run_restore_backup(&h.ctx, T, 31).await.unwrap();
        assert_eq!(out.replay_from, None, "{how:?}: nothing to replay");
        assert_eq!(
            out.incr_watermark_ms,
            Some(w0 - OVERLAP_MS as i64),
            "{how:?}"
        );
        let cp = dse_pipeline::stream::load_checkpoint(&h.ctx, T, "MFGA")
            .await
            .unwrap();
        assert_eq!(
            cp.incr_watermark_ms,
            Some(w0 - OVERLAP_MS as i64),
            "{how:?}"
        );
        // Right after the swap raw is the backup: the later changes are not there yet.
        assert_eq!(h.raw_v(), backup, "{how:?}");

        h.oracle.insert(T, "AFTER_RESTORE", 1).unwrap();
        incr_round(&h, 3).await;
        incr_round(&h, 4).await;
        assert_eq!(
            h.raw_v(),
            h.oracle.rows(T),
            "{how:?}: backup + every later change"
        );
        assert!(h.raw_v().contains_key(&lot_key("K05")), "{how:?}");
        assert_eq!(h.cluster.doris.unsynchronized_swaps(), 0, "{how:?}");
    }
}

/// Without a recorded incremental watermark (BatchIncr never completed a round before the
/// rebuild) the restore is refused before anything is swapped.
#[tokio::test(flavor = "multi_thread")]
async fn incremental_restore_without_a_watermark_is_refused() {
    let h = incr_harness();
    for i in 0..10 {
        h.oracle.insert(T, format!("K{i:02}"), i).unwrap();
    }
    rebuild(&h, Rebuild::Full, 7).await;
    let live = h.raw_v();
    let swaps = h.cluster.doris.swaps_committed();
    let e = run_restore_backup(&h.ctx, T, 31)
        .await
        .unwrap_err()
        .to_string();
    assert!(e.contains("no incremental watermark"), "{e}");
    assert_eq!(h.raw_v(), live);
    assert_eq!(h.cluster.doris.swaps_committed(), swaps);
}

/// Review rv-main #4: a batch_incr restore holds the table's enumerator lease from before the
/// write-gate drain until the watermark reset. A drain longer than `lease_ttl` (a writer keeps
/// its slot) must not let that lease expire: otherwise a BatchIncr round takes it, runs on the
/// restored backup with the old watermark, and the reset fails with StaleToken after the swap.
#[tokio::test(flavor = "multi_thread")]
async fn incremental_restore_keeps_its_enumerator_lease_through_a_long_drain() {
    const TTL_MS: u64 = 300;
    let h = harness(|c| {
        c.settings.incr_safety_buffer = Duration::ZERO;
        c.settings.incr_overlap = Duration::from_millis(OVERLAP_MS);
        c.settings.lease_ttl = Duration::from_millis(TTL_MS);
        c.settings.drain_timeout = Duration::from_secs(10);
    });
    incremental(&h);
    for i in 0..10 {
        h.oracle.insert(T, format!("K{i:02}"), i).unwrap();
    }
    incr_round(&h, 1).await;
    let w0 = dse_pipeline::stream::load_checkpoint(&h.ctx, T, "MFGA")
        .await
        .unwrap()
        .incr_watermark_ms
        .unwrap();
    rebuild(&h, Rebuild::Full, 7).await;

    // A writer holds its slot, so the restore waits in the drain for several lease TTLs.
    let writer = h
        .ctx
        .write_gate
        .acquire_shared(T, "slow-writer")
        .await
        .unwrap();
    let ctx = h.ctx.clone();
    let job = tokio::spawn(async move { run_restore_backup(&ctx, T, 31).await });
    tokio::time::sleep(Duration::from_millis(4 * TTL_MS)).await;
    assert!(!job.is_finished(), "the restore is still draining");
    let intruder = dse_engine::EnumeratorLease::acquire(
        h.ctx.leases.clone(),
        T,
        "batch-incr-round",
        Duration::from_millis(TTL_MS),
    )
    .await
    .unwrap();
    let stolen = intruder.is_some();
    if let Some(l) = intruder {
        l.release().await.unwrap();
    }
    writer.release().await.unwrap();
    let out = job.await.unwrap();
    assert!(
        !stolen,
        "a BatchIncr round took the enumerator lease mid-restore"
    );
    let out = out.unwrap();
    assert_eq!(out.incr_watermark_ms, Some(w0 - OVERLAP_MS as i64));
}
