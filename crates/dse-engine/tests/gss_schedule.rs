//! GSS snapshot scheduling (design 7.2) against fakes: a skewed plan, N readers, a paused clock.
//! Every row is read exactly once, the tail is subdivided, and the makespan drops.

use arrow::array::{Array, StringArray};
use dse_core::rowid::RowIdCoord;
use dse_core::{Split, SplitPayload};
use dse_engine::testkit::{RowIdSource, lot_schema};
use dse_engine::{EngineSource, GssConfig, GssScheduler, SplitCuts};
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

const OBJ: u64 = 88_001;

fn rid(linear: u64, row: u64) -> String {
    let mut c = RowIdCoord::block_start(OBJ, linear);
    c.row = row;
    c.encode()
}

/// Nine splits of 100 blocks and one of 1,000 (10x), one row per block, plus two rows in the
/// first block of each split; estimates are uniform, as the sampled planner makes them.
fn skewed() -> (Vec<Split>, Vec<(String, String)>) {
    let mut spans = vec![(0u64, 1000u64)];
    for i in 0..9 {
        spans.push((1000 + i * 100, 1100 + i * 100));
    }
    let mut rows = Vec::new();
    for (lo, hi) in &spans {
        for b in *lo..*hi {
            rows.push((rid(b, 0), format!("K{b}")));
        }
        rows.push((rid(*lo, 1), format!("K{lo}x")));
    }
    let total = rows.len() as u64;
    let splits = spans
        .iter()
        .enumerate()
        .map(|(i, (lo, hi))| Split {
            id: i as u64 + 1,
            job_id: 7,
            table: "lot".into(),
            partition: None,
            payload: SplitPayload::RowId {
                lower: Some(rid(*lo, 0)),
                upper: Some(rid(*hi, 0)),
            },
            estimated_rows: Some(total / spans.len() as u64),
        })
        .collect();
    (splits, rows)
}

struct Run {
    makespan: Duration,
    keys: Vec<String>,
    subdivisions: usize,
    statements: usize,
    pieces: usize,
}

async fn run(cuts: bool, readers: usize) -> Run {
    let (splits, rows) = skewed();
    let source = Arc::new(RowIdSource::new(
        lot_schema("lot"),
        &rows,
        SplitCuts::RowId,
        Duration::from_millis(1),
        16,
    ));
    let mut cfg = GssConfig::for_readers(readers, 10);
    cfg.cuts = cuts;
    let sched = Arc::new(GssScheduler::new(
        splits,
        source.split_cuts("lot").await.unwrap(),
        cfg,
    ));
    let keys = Arc::new(Mutex::new(Vec::new()));
    let started = tokio::time::Instant::now();
    let mut set = tokio::task::JoinSet::new();
    for _ in 0..readers {
        let (sched, source, keys) = (Arc::clone(&sched), Arc::clone(&source), Arc::clone(&keys));
        set.spawn(async move {
            while let Some(piece) = sched.acquire() {
                while let Some(step) = sched.next_step(piece.id) {
                    assert_eq!(step.id, piece.id);
                    let mut reader = source.open_reader();
                    while let Some(b) = reader.read(&step).await.unwrap() {
                        let col = b.column(0).as_any().downcast_ref::<StringArray>().unwrap();
                        let mut k = keys.lock().unwrap();
                        k.extend((0..col.len()).map(|i| col.value(i).to_string()));
                    }
                }
                sched.finish(piece.id);
            }
        });
    }
    while let Some(r) = set.join_next().await {
        r.unwrap();
    }
    let stats = sched.stats();
    let mut keys = keys.lock().unwrap().clone();
    keys.sort();
    Run {
        makespan: started.elapsed(),
        keys,
        subdivisions: stats.subdivisions,
        statements: source.statements(),
        pieces: stats.pieces,
    }
}

#[tokio::test(start_paused = true)]
async fn skewed_tail_is_subdivided_every_row_once_and_makespan_drops() {
    let (splits, rows) = skewed();
    let mut want: Vec<String> = rows.iter().map(|(_, k)| k.clone()).collect();
    want.sort();
    let readers = 4;
    let plain = run(false, readers).await;
    let gss = run(true, readers).await;
    eprintln!(
        "plain {:?} ({} statements), gss {:?} ({} statements, {} cuts)",
        plain.makespan, plain.statements, gss.makespan, gss.statements, gss.subdivisions
    );
    assert_eq!(plain.keys, want, "without cuts: every row once");
    assert_eq!(gss.keys, want, "with cuts: every row once");
    assert_eq!(plain.subdivisions, 0);
    assert_eq!(plain.statements, splits.len());
    assert!(
        gss.subdivisions >= 2,
        "tail subdivided: {}",
        gss.subdivisions
    );
    let cfg = GssConfig::for_readers(readers, 10);
    assert!(gss.subdivisions <= cfg.max_subdivisions);
    // Statement bound of the module docs: (splits + cuts) * steps per piece.
    assert!(
        gss.statements <= gss.pieces * cfg.steps_per_piece as usize,
        "{} statements for {} pieces",
        gss.statements,
        gss.pieces
    );
    assert_eq!(gss.pieces, splits.len() + gss.subdivisions);
    // One reader holds the 1,001-row split for >= 1.001 s without cuts; the ideal is
    // 1,910 rows / 4 readers = 0.48 s.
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

/// The hand-over race on real threads: owners step through their pieces while idle threads
/// cut them, with no sleeps to order them. Rows read by finished pieces equal the table.
#[test]
fn handover_race_on_threads_never_loses_or_repeats_rows() {
    for round in 0..24u64 {
        let blocks = 120 + round * 13;
        let splits: Vec<Split> = (0..3u64)
            .map(|i| Split {
                id: i + 1,
                job_id: 1,
                table: "t".into(),
                partition: None,
                payload: SplitPayload::RowId {
                    lower: Some(rid(i * blocks, (round % 3) * i)),
                    upper: Some(rid((i + 1) * blocks, 0)),
                },
                estimated_rows: Some(blocks),
            })
            .collect();
        let rows: Arc<Vec<String>> = Arc::new(
            (0..3 * blocks)
                .flat_map(|b| (0..3).map(move |r| rid(b, r)))
                .collect(),
        );
        let mut cfg = GssConfig::for_readers(6, 1);
        cfg.steps_per_piece = 1 + (round % 7) as u32;
        cfg.max_depth = 4;
        let sched = Arc::new(GssScheduler::new(splits.clone(), SplitCuts::RowId, cfg));
        let done: Arc<Mutex<BTreeMap<String, u32>>> = Arc::default();
        std::thread::scope(|scope| {
            for t in 0..6 {
                let (sched, rows, done) =
                    (Arc::clone(&sched), Arc::clone(&rows), Arc::clone(&done));
                scope.spawn(move || {
                    while let Some(piece) = sched.acquire() {
                        let mut mine = Vec::new();
                        while let Some(step) = sched.next_step(piece.id) {
                            let SplitPayload::RowId { lower, upper } = &step.payload else {
                                unreachable!()
                            };
                            let (lo, hi) = (lower.clone().unwrap(), upper.clone().unwrap());
                            for r in rows.iter() {
                                let after = dse_core::rowid::cmp_rowid_text(r, &lo).is_ge();
                                let before = dse_core::rowid::cmp_rowid_text(r, &hi).is_lt();
                                if after && before {
                                    mine.push(r.clone());
                                }
                            }
                            if t % 2 == 0 {
                                std::thread::yield_now();
                            }
                        }
                        sched.finish(piece.id);
                        let mut d = done.lock().unwrap();
                        for r in mine {
                            *d.entry(r).or_default() += 1;
                        }
                    }
                });
            }
        });
        // Rows below a split's lower bound with a row slot belong to no split.
        let expected: Vec<String> = rows
            .iter()
            .filter(|r| {
                splits.iter().any(|s| {
                    let SplitPayload::RowId { lower, upper } = &s.payload else {
                        unreachable!()
                    };
                    dse_core::rowid::cmp_rowid_text(r, lower.as_ref().unwrap()).is_ge()
                        && dse_core::rowid::cmp_rowid_text(r, upper.as_ref().unwrap()).is_lt()
                })
            })
            .cloned()
            .collect();
        let d = done.lock().unwrap();
        assert!(
            d.values().all(|n| *n == 1),
            "round {round}: a row was read twice"
        );
        let mut got: Vec<String> = d.keys().cloned().collect();
        let mut want = expected;
        got.sort_by(|a, b| dse_core::rowid::cmp_rowid_text(a, b));
        want.sort_by(|a, b| dse_core::rowid::cmp_rowid_text(a, b));
        assert_eq!(got, want, "round {round}: rows lost");
    }
}
