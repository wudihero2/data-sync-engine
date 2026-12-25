//! Full job with in-process parallel readers and GSS (design 7.2) against fakes: a skewed plan
//! (one split 10x the others), a paused clock. Every source row reaches live exactly once
//! after the swap, the tail is subdivided, and the makespan drops versus one statement per
//! split. Every test runs in milliseconds of wall time.

use dse_coord_local::Local;
use dse_core::rowid::RowIdCoord;
use dse_core::traits::ConcurrencyLimiter;
use dse_core::{Split, SplitPayload};
use dse_engine::testkit::{RowIdSource, lot_raw_v, lot_schema};
use dse_engine::{
    FakeDoris, FullJob, FullJobConfig, ManualClock, MemoryNotifier, ReaderConcurrency,
    ReaderRuntime, ShutdownSignal, SplitCuts, SplitRetryPolicy, WriteGate,
};
use std::sync::Arc;
use std::time::Duration;

const OBJ: u64 = 91_002;
const TABLE: &str = "full_skew";

fn rid(linear: u64, row: u64) -> String {
    let mut c = RowIdCoord::block_start(OBJ, linear);
    c.row = row;
    c.encode()
}

/// One split of 1,000 blocks and nine of 100, one row per block plus one extra row in the
/// first block of each split; uniform estimates, as a sampled plan makes them.
fn skewed(job_id: u64) -> (Vec<Split>, Vec<(String, String)>) {
    let mut spans = vec![(0u64, 1000u64)];
    for i in 0..9 {
        spans.push((1000 + i * 100, 1100 + i * 100));
    }
    let mut rows = Vec::new();
    for (lo, hi) in &spans {
        for b in *lo..*hi {
            rows.push((rid(b, 0), format!("K{b:05}")));
        }
        rows.push((rid(*lo, 1), format!("K{lo:05}x")));
    }
    let est = rows.len() as u64 / spans.len() as u64;
    let splits = spans
        .iter()
        .enumerate()
        .map(|(i, (lo, hi))| Split {
            id: (job_id << 20) + i as u64 + 1,
            job_id,
            table: TABLE.into(),
            partition: None,
            payload: SplitPayload::RowId {
                lower: Some(rid(*lo, 0)),
                upper: Some(rid(*hi, 0)),
            },
            estimated_rows: Some(est),
        })
        .collect();
    (splits, rows)
}

struct Run {
    makespan: Duration,
    live_keys: Vec<String>,
    rows_written: u64,
    statements: usize,
    oracle_slots_left: usize,
}

async fn run_full(gss: bool, readers: usize, oracle_limit: usize) -> Run {
    let job_id = 5;
    let (splits, rows) = skewed(job_id);
    let source = Arc::new(
        RowIdSource::new(
            lot_schema(TABLE),
            &rows,
            SplitCuts::RowId,
            Duration::from_millis(1),
            16,
        )
        .with_plan(splits),
    );
    let clock = Arc::new(ManualClock::new(1_700_000_000_000));
    let coord = Arc::new(Local::new(Arc::clone(&clock) as _));
    let gate = WriteGate::new(
        Arc::clone(&coord) as _,
        Arc::clone(&coord) as _,
        Arc::new(MemoryNotifier::new()) as _,
        Arc::clone(&clock) as _,
        4,
        Duration::from_secs(30),
    );
    let doris = FakeDoris::new();
    let reader = ReaderRuntime::new(
        "worker",
        Arc::new(Local::new(Arc::clone(&clock) as _)) as _,
        Arc::clone(&coord) as _,
        ReaderConcurrency::for_endpoints(
            "ROWID_FAKE",
            oracle_limit,
            "DORIS_MAIN",
            16,
            Duration::from_secs(30),
        ),
        Duration::from_secs(10),
        ShutdownSignal::new(),
    )
    .with_retry_policy(SplitRetryPolicy {
        split_attempts: 3,
        initial_backoff: Duration::from_millis(1),
        max_backoff: Duration::from_millis(2),
        max_waits: 5,
    });
    let cfg = FullJobConfig {
        table: TABLE.into(),
        schema: lot_schema(TABLE),
        worker_id: "full-1".into(),
        job_id,
        epoch: 0,
        target_splits: readers,
        drain_timeout: Duration::from_secs(5),
        backup_retention: Duration::from_secs(3600),
        readers,
        snapshot_gss: gss,
        fetch_rows: 10,
        load_rows: 50,
        resume: None,
    };
    let started = tokio::time::Instant::now();
    let r = FullJob::run_to_completion(
        &cfg,
        Arc::clone(&source) as _,
        Arc::clone(&doris) as _,
        Arc::clone(&doris) as _,
        Arc::new(Local::new(Arc::clone(&clock) as _)) as _,
        &reader,
        &gate,
        clock.as_ref(),
    )
    .await
    .unwrap();
    let makespan = started.elapsed();
    // Every reader released its slots: the whole Oracle scope is free again.
    let mut held = Vec::new();
    while let Some(l) = ConcurrencyLimiter::acquire(
        &*coord,
        "oracle:ROWID_FAKE",
        "probe",
        oracle_limit,
        Duration::from_secs(60),
    )
    .await
    .unwrap()
    {
        held.push(l);
        if held.len() > oracle_limit {
            break;
        }
    }
    Run {
        makespan,
        live_keys: lot_raw_v(&doris, TABLE).into_keys().collect(),
        rows_written: r.rows_written_to_shadow,
        statements: source.statements(),
        oracle_slots_left: held.len(),
    }
}

#[tokio::test(start_paused = true)]
async fn full_skewed_table_every_row_once_and_gss_cuts_the_tail() {
    let (splits, rows) = skewed(5);
    let mut want: Vec<String> = rows.iter().map(|(_, k)| k.clone()).collect();
    want.sort();
    let plain = run_full(false, 4, 4).await;
    let gss = run_full(true, 4, 4).await;
    eprintln!(
        "Full plain {:?} ({} statements), gss {:?} ({} statements)",
        plain.makespan, plain.statements, gss.makespan, gss.statements
    );
    for (name, r) in [("plain", &plain), ("gss", &gss)] {
        assert_eq!(r.live_keys, want, "{name}: every row reaches live once");
        assert_eq!(
            r.rows_written,
            want.len() as u64,
            "{name}: rows counted once"
        );
        assert_eq!(r.oracle_slots_left, 4, "{name}: no slot left held");
    }
    assert_eq!(
        plain.statements,
        splits.len(),
        "no GSS: one statement per split"
    );
    // Statement bound: (splits + cuts) x 8 steps; cuts <= 4 x readers.
    assert!(gss.statements > splits.len(), "stepped reads");
    assert!(
        gss.statements <= (splits.len() + 16) * 8,
        "{}",
        gss.statements
    );
    // Without cuts one reader tails the 1,001-row split for >= 1.001 s; ideal is ~0.48 s.
    assert!(
        plain.makespan >= Duration::from_millis(1001),
        "{:?}",
        plain.makespan
    );
    assert!(
        gss.makespan * 10 <= plain.makespan * 7,
        "GSS {:?} vs plain {:?}",
        gss.makespan,
        plain.makespan
    );
}

/// More readers requested than Oracle slots: the job runs with the slot limit (2 readers)
/// and still reads every row once.
#[tokio::test(start_paused = true)]
async fn full_readers_are_capped_by_oracle_slots() {
    let (_, rows) = skewed(5);
    let mut want: Vec<String> = rows.iter().map(|(_, k)| k.clone()).collect();
    want.sort();
    let r = run_full(true, 8, 2).await;
    assert_eq!(r.live_keys, want);
    assert_eq!(r.oracle_slots_left, 2);
    // Two readers over 1,910 rows at 1 ms per row: at least ~0.955 s.
    assert!(r.makespan >= Duration::from_millis(955), "{:?}", r.makespan);
}
