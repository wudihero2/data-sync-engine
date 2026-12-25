//! Grouped change probe of idle CDC streams (Tier 0, `docs/load-safety.md`): FakeOracle behind a
//! counting source with a grouped `probe_changes`, Tokio virtual time (`start_paused`), well
//! under a second of wall time.
//!
//! - 100 idle tables: the grouped probe costs `ceil(100 / 32) = 4` statements per 5 s tick, and
//!   the individual polls fall to the ramp plus one safety-net poll per table and 30 s, instead
//!   of one poll per table every 5 s.
//! - A change on one table is read within one probe tick; only that table is polled for it.
//! - A failed probe wakes every table (individual polls); a probe that never reports a change
//!   (a lost wake) still costs at most `MAX_IDLE_INTERVAL`.

mod support;

use async_trait::async_trait;
use dse_core::{Result, Split};
use dse_engine::testkit::lot_schema;
use dse_engine::{EngineSource, FakeOracle, MAX_PROBE_GROUP, ManualClock, ProbeMax, ProbeRequest};
use dse_jobs::CdcStreamParams;
use dse_pipeline::probe::{MAX_IDLE_INTERVAL, PROBE_TICK};
use dse_pipeline::{CdcHandle, PipelineContext, SyncMode, TableEntry};
use dse_sink_doris::apply::TableBinding;
use dse_sink_doris::ddl::TableDdl;
use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicU8, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use support::{Cluster, CoordStores};

const NORMAL: u8 = 0;
/// Every grouped probe fails.
const FAIL: u8 = 1;
/// Every grouped probe answers "nothing changed" (a lost wake).
const STALE: u8 = 2;

struct GroupedSource {
    inner: Arc<FakeOracle>,
    grouped: bool,
    behaviour: AtomicU8,
    /// Individual `MAX(SERIAL_ID)` polls, per table.
    polls: Mutex<BTreeMap<String, u64>>,
    /// Grouped statements, and the tables each one covered.
    statements: Mutex<Vec<usize>>,
    reads: AtomicU64,
}

impl GroupedSource {
    fn new(inner: Arc<FakeOracle>, grouped: bool) -> Arc<Self> {
        Arc::new(Self {
            inner,
            grouped,
            behaviour: AtomicU8::new(NORMAL),
            polls: Mutex::default(),
            statements: Mutex::default(),
            reads: AtomicU64::new(0),
        })
    }
    fn total_polls(&self) -> u64 {
        self.polls.lock().unwrap().values().sum()
    }
    fn polls_of(&self, t: &str) -> u64 {
        self.polls.lock().unwrap().get(t).copied().unwrap_or(0)
    }
    fn statements(&self) -> Vec<usize> {
        self.statements.lock().unwrap().clone()
    }
}

#[async_trait]
impl EngineSource for GroupedSource {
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
        *self.polls.lock().unwrap().entry(t.to_string()).or_default() += 1;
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
    fn supports_grouped_probe(&self) -> bool {
        self.grouped
    }
    async fn probe_changes(&self, tables: &[ProbeRequest]) -> Result<BTreeMap<String, ProbeMax>> {
        assert!(tables.len() <= MAX_PROBE_GROUP, "{} tables", tables.len());
        self.statements.lock().unwrap().push(tables.len());
        match self.behaviour.load(Ordering::Relaxed) {
            FAIL => return Err(dse_core::Error::Backend("probe down".into())),
            STALE => {
                // Report what every stream has already read: never ahead of its position.
                return Ok(tables
                    .iter()
                    .map(|t| (t.table.clone(), ProbeMax::Serial(Some(0))))
                    .collect());
            }
            _ => {}
        }
        let mut out = BTreeMap::new();
        for t in tables {
            let max = self.inner.max_serial_id(&t.table).await?;
            out.insert(t.table.clone(), ProbeMax::Serial(max));
        }
        Ok(out)
    }
}

fn worker(
    grouped: bool,
    tables: &[String],
) -> (
    PipelineContext,
    Arc<FakeOracle>,
    Arc<GroupedSource>,
    Cluster,
) {
    let clock = Arc::new(ManualClock::new(1_700_000_000_000));
    let oracle = FakeOracle::with_start_serial("MFGA", clock.clone(), 1);
    let mut c = Cluster::new(
        clock.clone(),
        CoordStores::local(clock.clone()),
        vec![oracle.clone()],
    );
    c.settings.poll_interval = Duration::from_millis(500);
    let ctx = c.worker("w1");
    let source = GroupedSource::new(oracle.clone(), grouped);
    ctx.add_source(source.clone()).unwrap();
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
    (ctx, oracle, source, c)
}

struct Streams {
    handles: Vec<Arc<CdcHandle>>,
    runs: Vec<tokio::task::JoinHandle<dse_core::Result<dse_pipeline::stream::StreamStats>>>,
}

async fn start_all(ctx: &PipelineContext, tables: &[String]) -> Streams {
    let mut s = Streams {
        handles: Vec::new(),
        runs: Vec::new(),
    };
    for (i, t) in tables.iter().enumerate() {
        let h = CdcHandle::start(ctx, t, CdcStreamParams::default(), i as u64 + 1)
            .await
            .unwrap();
        let (h2, ctx2) = (Arc::clone(&h), ctx.clone());
        s.runs
            .push(tokio::spawn(async move { h2.run(&ctx2).await }));
        s.handles.push(h);
    }
    s
}

impl Streams {
    async fn stop(self) {
        for h in &self.handles {
            h.stop();
        }
        for r in self.runs {
            r.await.unwrap().unwrap();
        }
    }
}

fn names(n: usize) -> Vec<String> {
    (0..n).map(|i| format!("idle_{i:03}")).collect()
}

/// 100 idle tables, 60 s of steady state (after a 20 s warm-up): grouped statements and
/// individual polls against the per-table polling of the same scenario.
#[tokio::test(start_paused = true)]
async fn grouped_probe_cuts_idle_statements() {
    let tables = names(100);

    // Baseline: the source has no grouped probe, every stream polls on its own.
    let (ctx, _o, base, _c) = worker(false, &tables);
    let s = start_all(&ctx, &tables).await;
    tokio::time::sleep(Duration::from_secs(20)).await;
    let from = base.total_polls();
    tokio::time::sleep(Duration::from_secs(60)).await;
    let baseline = base.total_polls() - from;
    s.stop().await;

    let (ctx, _o, src, _c) = worker(true, &tables);
    let s = start_all(&ctx, &tables).await;
    tokio::time::sleep(Duration::from_secs(20)).await;
    let (polls_from, stmts_from) = (src.total_polls(), src.statements().len());
    tokio::time::sleep(Duration::from_secs(60)).await;
    let polls = src.total_polls() - polls_from;
    let stmts = src.statements()[stmts_from..].to_vec();
    println!(
        "100 idle tables, 60 s steady: baseline {baseline} polls; grouped: {polls} polls + {} statements",
        stmts.len()
    );
    // ceil(100 / 32) = 4 statements per tick, 12 ticks, none above 32 tables.
    let per_tick = 100usize.div_ceil(MAX_PROBE_GROUP);
    assert!(
        stmts.len() <= per_tick * 12 + per_tick,
        "{} grouped statements in 60 s",
        stmts.len()
    );
    assert!(
        stmts.len() >= (per_tick - 1) * 11,
        "the probe stopped ticking: {}",
        stmts.len()
    );
    assert!(stmts.iter().all(|&n| n <= MAX_PROBE_GROUP));
    // The safety net: about two polls per table a minute (30 s +/-25%).
    assert!(polls <= 100 * 3, "{polls} individual polls");
    assert!(
        polls + (stmts.len() as u64) < baseline / 3,
        "{} statements against {baseline}",
        polls + stmts.len() as u64
    );
    assert_eq!(src.reads.load(Ordering::Relaxed), 0);
    s.stop().await;
}

/// A change on one idle table is read within one probe tick, and only that table is polled
/// for it.
#[tokio::test(start_paused = true)]
async fn a_changed_table_is_woken_within_one_tick() {
    let tables = names(40);
    let (ctx, oracle, src, c) = worker(true, &tables);
    let s = start_all(&ctx, &tables).await;
    // Everything settles into the probe wait (ramp 7.5 s plus a tick).
    tokio::time::sleep(Duration::from_secs(20)).await;
    let before: Vec<u64> = tables.iter().map(|t| src.polls_of(t)).collect();
    oracle.insert(&tables[7], "LOT_NEW", 1).unwrap();
    tokio::time::sleep(PROBE_TICK + Duration::from_secs(2)).await;
    assert_eq!(
        c.doris.raw_v(&tables[7]).len(),
        1,
        "the change was not read"
    );
    // The target was polled by its wake; every other table at most by its safety net (once
    // in a window shorter than `MAX_IDLE_INTERVAL`).
    for (i, t) in tables.iter().enumerate() {
        let n = src.polls_of(t) - before[i];
        if i == 7 {
            assert!(n >= 1, "{t} was never polled for its change");
        } else {
            assert!(n <= 1, "{t} was polled {n} times without a change");
        }
    }
    s.stop().await;
}

/// A failing probe wakes every table: each polls on its own and a change is still read within
/// a tick, the way it was before the probe.
#[tokio::test(start_paused = true)]
async fn probe_errors_fall_back_to_individual_polls() {
    let tables = names(10);
    let (ctx, oracle, src, c) = worker(true, &tables);
    src.behaviour.store(FAIL, Ordering::Relaxed);
    let s = start_all(&ctx, &tables).await;
    tokio::time::sleep(Duration::from_secs(20)).await;
    oracle.insert(&tables[3], "LOT_ERR", 1).unwrap();
    tokio::time::sleep(PROBE_TICK + Duration::from_secs(2)).await;
    assert_eq!(c.doris.raw_v(&tables[3]).len(), 1);
    // Every table kept being polled while the probe was down (about one poll a tick).
    for t in &tables {
        assert!(src.polls_of(t) >= 6, "{t} polled {} times", src.polls_of(t));
    }
    s.stop().await;
}

/// A probe that never reports a change (a lost wake) cannot stall a table: the safety net polls
/// within `MAX_IDLE_INTERVAL`.
#[tokio::test(start_paused = true)]
async fn a_lost_wake_costs_at_most_the_idle_interval() {
    let tables = names(5);
    let (ctx, oracle, src, c) = worker(true, &tables);
    src.behaviour.store(STALE, Ordering::Relaxed);
    let s = start_all(&ctx, &tables).await;
    tokio::time::sleep(Duration::from_secs(12)).await;
    oracle.insert(&tables[2], "LOT_LOST", 1).unwrap();
    tokio::time::sleep(MAX_IDLE_INTERVAL + Duration::from_secs(2)).await;
    assert_eq!(c.doris.raw_v(&tables[2]).len(), 1, "the table stalled");
    s.stop().await;
}

/// Stop is prompt even while a stream sleeps on the probe.
#[tokio::test(start_paused = true)]
async fn stop_wakes_a_probe_sleeper() {
    let tables = names(3);
    let (ctx, _o, _src, _c) = worker(true, &tables);
    let s = start_all(&ctx, &tables).await;
    tokio::time::sleep(Duration::from_secs(15)).await;
    let t0 = tokio::time::Instant::now();
    s.stop().await;
    assert!(
        t0.elapsed() <= Duration::from_secs(2),
        "stop took {:?}",
        t0.elapsed()
    );
}
