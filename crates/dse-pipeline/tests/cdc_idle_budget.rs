//! Oracle load of idle CDC streams (Tier 0, `docs/load-safety.md`): FakeOracle behind a
//! counting source, Tokio virtual time (`start_paused`), well under a second of wall time.
//!
//! - A stream that keeps finding nothing doubles its sleep from `poll_interval` up to 5 s
//!   (+/-25% jitter), so 100 idle tables cost about 1,500 `MAX(SERIAL_ID)` probes a minute
//!   instead of 12,000 at the 500 ms default. A change is still picked up within one backoff.
//! - `poll_interval_ms` has a 200 ms floor.

mod support;

use dse_core::{Result, Split};
use dse_engine::testkit::lot_schema;
use dse_engine::{EngineSource, FakeOracle, ManualClock};
use dse_jobs::CdcStreamParams;
use dse_pipeline::{CdcHandle, PipelineContext, SyncMode, TableEntry};
use dse_sink_doris::apply::TableBinding;
use dse_sink_doris::ddl::TableDdl;
use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;
use support::{Cluster, CoordStores};

/// Counts `MAX(SERIAL_ID)` probes and split reads, then delegates to `FakeOracle`.
struct CountingSource {
    inner: Arc<FakeOracle>,
    probes: AtomicU64,
    reads: AtomicU64,
}

#[async_trait::async_trait]
impl EngineSource for CountingSource {
    fn source_name(&self) -> &str {
        self.inner.source_name()
    }
    fn open_reader(&self) -> Box<dyn dse_core::traits::Source> {
        self.inner.open_reader()
    }
    async fn read_split_all(&self, split: &Split) -> Result<Vec<dse_core::RecordBatch>> {
        self.reads.fetch_add(1, Ordering::Relaxed);
        self.inner.read_split_all(split).await
    }
    async fn max_serial_id(&self, t: &str) -> Result<Option<u64>> {
        self.probes.fetch_add(1, Ordering::Relaxed);
        self.inner.max_serial_id(t).await
    }
    async fn binary_search_serial_by_time(&self, t: &str, ms: i64) -> Result<Option<u64>> {
        self.inner.binary_search_serial_by_time(t, ms).await
    }
    async fn max_watermark(&self, t: &str) -> Result<Option<i64>> {
        self.inner.max_watermark(t).await
    }
    async fn plan_snapshot_splits(&self, j: u64, t: &str, n: usize) -> Result<Vec<Split>> {
        self.inner.plan_snapshot_splits(j, t, n).await
    }
    async fn reconcile_cdc_distinct_count(&self, t: &str, a: u64, b: u64) -> Result<u64> {
        self.inner.reconcile_cdc_distinct_count(t, a, b).await
    }
    fn current_time_ms(&self) -> i64 {
        self.inner.current_time_ms()
    }
}

/// A worker with `tables` registered on a counting MFGA source.
fn worker(
    poll: Duration,
    tables: &[String],
) -> (
    PipelineContext,
    Arc<FakeOracle>,
    Arc<CountingSource>,
    Cluster,
) {
    let clock = Arc::new(ManualClock::new(1_700_000_000_000));
    let oracle = FakeOracle::with_start_serial("MFGA", clock.clone(), 1);
    let mut c = Cluster::new(
        clock.clone(),
        CoordStores::local(clock.clone()),
        vec![oracle.clone()],
    );
    c.settings.poll_interval = poll;
    let ctx = c.worker("w1");
    let counting = Arc::new(CountingSource {
        inner: oracle.clone(),
        probes: AtomicU64::new(0),
        reads: AtomicU64::new(0),
    });
    ctx.add_source(counting.clone()).unwrap();
    for t in tables {
        oracle.create_table(lot_schema(t));
        ctx.put_table(TableEntry {
            ddl: TableDdl::new(TableBinding::new(lot_schema(t), "log", "raw"), "raw_v"),
            source: "MFGA".into(),
            mode: SyncMode::Cdc,
            cdc_tables: HashMap::new(),
            meta_version: Some(1),
            epoch_start_serial: None,
            max_wait_ms: None,
            hole_suspect_after: None,
            tuning: Default::default(),
            cdc_capture: Default::default(),
            accept_dst_fallback_risk: false,
            accept_late_commit_risk: false,
            watermark_indexed: None,
        })
        .unwrap();
    }
    (ctx, oracle, counting, c)
}

/// 100 idle streams at the 500 ms default poll for 60 s of virtual time.
#[tokio::test(start_paused = true)]
async fn idle_cdc_streams_back_off() {
    let tables: Vec<String> = (0..100).map(|i| format!("idle_{i:03}")).collect();
    let (ctx, oracle, counting, c) = worker(Duration::from_millis(500), &tables);
    let mut handles = Vec::new();
    let mut runs = Vec::new();
    for (i, t) in tables.iter().enumerate() {
        let h = CdcHandle::start(&ctx, t, CdcStreamParams::default(), i as u64 + 1)
            .await
            .unwrap();
        let (h2, ctx2) = (Arc::clone(&h), ctx.clone());
        runs.push(tokio::spawn(async move { h2.run(&ctx2).await }));
        handles.push(h);
    }
    tokio::time::sleep(Duration::from_secs(60)).await;
    let probes = counting.probes.load(Ordering::Relaxed);
    println!("100 idle streams, 60 s: {probes} MAX(SERIAL_ID) probes");
    // Per stream: 0.5 + 1 + 2 + 4 s, then every 5 s (+/-25%): about 15 probes a minute.
    assert!(
        probes <= 100 * 17,
        "{probes} MAX(SERIAL_ID) probes for 100 idle tables in 60 s (no backoff: 12,000)"
    );
    assert!(probes >= 100 * 10, "streams stopped polling: {probes}");
    assert_eq!(counting.reads.load(Ordering::Relaxed), 0);
    // Idle CDC polls must issue 0 Doris writes / apply statements.
    assert_eq!(
        handles
            .iter()
            .map(|h| h.stats().batches_written)
            .sum::<u64>(),
        0,
        "idle CDC streams must not write or apply to Doris"
    );

    // A change on an idle table is still picked up within one backoff (5 s * 1.25).
    oracle.insert(&tables[7], "LOT_NEW", 1).unwrap();
    tokio::time::sleep(Duration::from_millis(6_300)).await;
    assert_eq!(c.doris.raw_v(&tables[7]).len(), 1);

    for h in &handles {
        h.stop();
    }
    for r in runs {
        r.await.unwrap().unwrap();
    }
}

/// `poll_interval_ms = 1` is raised to 200 ms: an idle stream steps at most 4 times in its
/// first second (200, 400 ms, +/-25%) instead of about 10.
#[tokio::test(start_paused = true)]
async fn poll_interval_has_a_floor() {
    let tables = vec!["floor_t".to_string()];
    let (ctx, _oracle, counting, _c) = worker(Duration::from_millis(500), &tables);
    let params = CdcStreamParams {
        poll_interval_ms: Some(1),
        ..Default::default()
    };
    let h = CdcHandle::start(&ctx, &tables[0], params, 1).await.unwrap();
    let (h2, ctx2) = (Arc::clone(&h), ctx.clone());
    let run = tokio::spawn(async move { h2.run(&ctx2).await });
    tokio::time::sleep(Duration::from_millis(1_000)).await;
    let steps = h.stats().steps;
    assert!(steps <= 4, "{steps} steps in 1 s with poll_interval_ms = 1");
    assert!(counting.probes.load(Ordering::Relaxed) <= 4);
    h.stop();
    run.await.unwrap().unwrap();
}
