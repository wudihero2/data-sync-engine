//! SwitchSource (light): deterministic reproductions of the rows a switch can lose, and a
//! simulation where the old stream lags and transactions stay open across the switch.
//!
//! The sources are two independent FakeOracles fed the same changes, each assigning its own
//! `SERIAL_ID` and `CDC_CREATED_AT` at insert time, like MFGA and MFGB written by the same
//! application (`spawn_standby` assigns serials at commit time and would hide insert-time
//! effects).
//!
//! Each reproduction guards one rule of [`dse_engine::switch`]:
//! - `transaction_open_across_the_rewind_start`: the rewind covers the longest transaction
//!   (and a shorter one is refused),
//! - `quiet_table_open_transaction_after_the_rewind_start`: the start is the predecessor of the
//!   first serial created at or after `T0`, not `first - 1`,
//! - `lagging_old_stream`: `T0` is anchored on the old stream's coverage point, not on now.

use dse_coord_local::{Clock, Local};
use dse_core::Error;
use dse_engine::testkit::{lot_key, lot_row, lot_schema};
use dse_engine::{
    CdcStepOutcome, CdcStreamConfig, CdcStreamJob, DualApplyState, FakeDoris, FakeOracle,
    ManualClock, MemoryNotifier, PauseController, RewindPolicy, Row, RowKey, ShutdownSignal,
    SwitchSourceResult, WriteGate, switch_source_light,
};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex};
use std::time::Duration;

const T: &str = "lot_hist";
const START_MS: u64 = 1_766_000_000_000;

/// Two sources written by the same application (insert-time serials on each).
struct Mirror {
    a: Arc<FakeOracle>,
    b: Arc<FakeOracle>,
    clock: Arc<ManualClock>,
    version: Mutex<u64>,
}

struct MirrorTx {
    a: u64,
    b: u64,
}

impl Mirror {
    fn new() -> Self {
        let clock = Arc::new(ManualClock::new(START_MS));
        let a = FakeOracle::with_start_serial("MFGA", Arc::clone(&clock) as _, 1);
        let b = FakeOracle::with_start_serial("MFGB", Arc::clone(&clock) as _, 70_001);
        a.create_table(lot_schema(T));
        b.create_table(lot_schema(T));
        Self {
            a,
            b,
            clock,
            version: Mutex::new(1),
        }
    }
    fn now_ms(&self) -> u64 {
        u64::try_from(self.clock.now().as_millis()).unwrap()
    }
    fn tick(&self, d: Duration) {
        self.clock.advance(d);
    }
    fn row(&self, uk: &str, value: i64) -> Row {
        let mut v = self.version.lock().unwrap();
        *v += 1;
        lot_row(uk, value, i64::try_from(self.now_ms()).unwrap(), *v)
    }
    fn begin(&self) -> MirrorTx {
        MirrorTx {
            a: self.a.begin_tx(T),
            b: self.b.begin_tx(T),
        }
    }
    fn tx_insert(&self, tx: &MirrorTx, uk: &str, value: i64) {
        let r = self.row(uk, value);
        self.a.tx_insert_row(tx.a, r.clone()).unwrap();
        self.b.tx_insert_row(tx.b, r).unwrap();
    }
    fn tx_update(&self, tx: &MirrorTx, uk: &str, new_uk: &str, value: i64) {
        let r = self.row(new_uk, value);
        self.a.tx_update_row(tx.a, &lot_key(uk), r.clone()).unwrap();
        self.b.tx_update_row(tx.b, &lot_key(uk), r).unwrap();
    }
    fn tx_delete(&self, tx: &MirrorTx, uk: &str) {
        self.a.tx_delete_row(tx.a, &lot_key(uk)).unwrap();
        self.b.tx_delete_row(tx.b, &lot_key(uk)).unwrap();
    }
    fn commit(&self, tx: MirrorTx) {
        self.a.commit_tx(tx.a).unwrap();
        self.b.commit_tx(tx.b).unwrap();
    }
    fn rollback(&self, tx: MirrorTx) {
        self.a.rollback_tx(tx.a).unwrap();
        self.b.rollback_tx(tx.b).unwrap();
    }
    fn insert(&self, uk: &str, value: i64) {
        let tx = self.begin();
        self.tx_insert(&tx, uk, value);
        self.commit(tx);
    }
    fn update(&self, uk: &str, new_uk: &str, value: i64) {
        let tx = self.begin();
        self.tx_update(&tx, uk, new_uk, value);
        self.commit(tx);
    }
    fn delete(&self, uk: &str) {
        let tx = self.begin();
        self.tx_delete(&tx, uk);
        self.commit(tx);
    }
}

/// The engine side: FakeDoris, local coordination and a CDC stream on MFGA.
struct Engine {
    coord: Arc<Local>,
    doris: Arc<FakeDoris>,
    notifier: Arc<MemoryNotifier>,
    pause: PauseController,
    shutdown: ShutdownSignal,
    gate: WriteGate,
    dual_apply: Arc<Mutex<DualApplyState>>,
    clock: Arc<ManualClock>,
}

impl Engine {
    fn new(m: &Mirror) -> Self {
        let clock = Arc::clone(&m.clock);
        let coord = Arc::new(Local::new(Arc::clone(&clock) as _));
        let notifier = Arc::new(MemoryNotifier::new());
        let gate = WriteGate::new(
            Arc::clone(&coord) as _,
            Arc::clone(&coord) as _,
            Arc::clone(&notifier) as _,
            Arc::clone(&clock) as _,
            4,
            Duration::from_secs(30),
        );
        Self {
            coord,
            doris: FakeDoris::new(),
            notifier,
            pause: PauseController::new(),
            shutdown: ShutdownSignal::new(),
            gate,
            dual_apply: Arc::new(Mutex::new(DualApplyState::default())),
            clock,
        }
    }

    fn cfg(worker: &str) -> CdcStreamConfig {
        let mut c = CdcStreamConfig::default_for(lot_schema(T), worker);
        // The manual clock jumps: keep the lease alive across the jumps.
        c.lease_ttl = Duration::from_secs(24 * 3600);
        c.trigger.max_wait = Duration::ZERO;
        c.checkpoint_interval = Duration::ZERO;
        c.parallel_split_threshold = 10_000_000;
        c.max_poll_serials = Some(4);
        c
    }

    async fn start(&self, source: &Arc<FakeOracle>) -> CdcStreamJob {
        CdcStreamJob::start(
            Self::cfg("pod-1"),
            Arc::clone(&self.coord) as _,
            Arc::clone(source) as _,
            Arc::clone(&self.doris) as _,
            Arc::clone(&self.doris) as _,
            Arc::clone(&self.coord) as _,
            Arc::clone(&self.coord) as _,
            self.gate.clone(),
            Arc::clone(&self.notifier) as _,
            self.pause.clone(),
            self.shutdown.clone(),
            Arc::clone(&self.clock) as _,
            Arc::clone(&self.dual_apply),
        )
        .await
        .unwrap()
        .expect("lease")
    }

    async fn switch(
        &self,
        old: CdcStreamJob,
        to: &Arc<FakeOracle>,
        rewind: RewindPolicy,
    ) -> dse_core::Result<(CdcStreamJob, SwitchSourceResult)> {
        switch_source_light(
            old,
            Self::cfg("pod-2"),
            rewind,
            Arc::clone(&self.coord) as _,
            Arc::clone(to) as _,
            Arc::clone(&self.doris) as _,
            Arc::clone(&self.doris) as _,
            Arc::clone(&self.coord) as _,
            Arc::clone(&self.coord) as _,
            self.gate.clone(),
            Arc::clone(&self.notifier) as _,
            self.pause.clone(),
            self.shutdown.clone(),
            Arc::clone(&self.clock) as _,
            Arc::clone(&self.dual_apply),
        )
        .await
    }

    fn raw_v(&self) -> BTreeMap<RowKey, Row> {
        self.doris
            .raw_v(T)
            .into_iter()
            .map(|(k, r)| (k, r.row))
            .collect()
    }
}

async fn drain(job: &mut CdcStreamJob) {
    for _ in 0..1000 {
        if job.step_once(false).await.unwrap() == CdcStepOutcome::Idle {
            return;
        }
    }
    panic!("the stream did not catch up");
}

/// Keys of `want` and `got` that differ (missing, stale or different), by `uk`.
fn diff(want: &BTreeMap<RowKey, Row>, got: &BTreeMap<RowKey, Row>) -> Vec<String> {
    let uk = |k: &RowKey| match &k[0] {
        dse_engine::Datum::Str(s) => s.clone(),
        other => format!("{other:?}"),
    };
    let mut out: Vec<String> = want
        .iter()
        .filter(|(k, v)| got.get(*k) != Some(*v))
        .map(|(k, _)| uk(k))
        .chain(got.keys().filter(|k| !want.contains_key(*k)).map(uk))
        .collect();
    out.sort();
    out.dedup();
    out
}

fn policy(rewind_s: u64, max_txn_s: u64) -> RewindPolicy {
    RewindPolicy::new(
        Duration::from_secs(rewind_s),
        Duration::from_secs(max_txn_s),
    )
}

fn seed_rows(m: &Mirror, n: usize) {
    for i in 0..n {
        m.insert(&format!("K{i:02}"), i as i64);
    }
}

/// A transaction that starts long before the switch and commits after it.
#[tokio::test]
async fn transaction_open_across_the_rewind_start() {
    // A rewind shorter than the longest transaction is refused, before the stream is stopped.
    let m = Mirror::new();
    let e = Engine::new(&m);
    seed_rows(&m, 2);
    let mut job = e.start(&m.a).await;
    drain(&mut job).await;
    let Err(err) = e.switch(job, &m.b, policy(5, 30)).await else {
        panic!("the switch was not refused");
    };
    assert!(
        matches!(&err, Error::InvalidInput(s) if s.contains("max_transaction_duration")),
        "{err}"
    );

    // Rewind 25 s >= the 21 s transaction: nothing is lost.
    let m = Mirror::new();
    let e = Engine::new(&m);
    seed_rows(&m, 10);
    m.tick(Duration::from_secs(1));
    let mut job = e.start(&m.a).await;
    drain(&mut job).await;
    m.tick(Duration::from_secs(1));
    let long = m.begin();
    m.tx_insert(&long, "LONG", 7);
    m.tx_update(&long, "K01", "K01", 101);
    for i in 0..20 {
        m.tick(Duration::from_secs(1));
        let k = format!("K{:02}", 2 + i % 8);
        m.update(&k, &k, 1000 + i);
    }
    drain(&mut job).await; // LONG and K01's update are holes on MFGA
    let (mut job, sw) = e.switch(job, &m.b, policy(25, 21)).await.unwrap();
    assert_eq!((sw.old_epoch, sw.new_epoch), (0, 1));
    m.tick(Duration::from_secs(1));
    m.commit(long);
    m.tick(Duration::from_secs(1));
    m.insert("AFTER", 1);
    drain(&mut job).await;
    assert_eq!(m.a.rows(T), m.b.rows(T));
    assert_eq!(diff(&m.b.rows(T), &e.raw_v()), Vec::<String>::new());
}

/// Quiet table: a transaction starts after the rewind start and is still open at the switch,
/// so the first committed serial after the rewind start is newer than its serials.
#[tokio::test]
async fn quiet_table_open_transaction_after_the_rewind_start() {
    let m = Mirror::new();
    let e = Engine::new(&m);
    seed_rows(&m, 5);
    let mut job = e.start(&m.a).await;
    drain(&mut job).await;
    m.tick(Duration::from_secs(100));
    let long = m.begin(); // starts 30 s before the switch (inside the 60 s rewind)
    m.tx_insert(&long, "LONG", 7);
    m.tick(Duration::from_secs(20));
    m.insert("X", 1); // first commit after the rewind start, newer serial than LONG
    m.tick(Duration::from_secs(10));
    drain(&mut job).await;
    let (mut job, sw) = e.switch(job, &m.b, policy(60, 45)).await.unwrap();
    // The predecessor of X's serial on MFGB is the last seed row, not LONG's serial.
    assert_eq!(sw.start_serial_hw, 70_005);
    // LONG's serial is not visible yet: a hole on the new source once X is read.
    job.step_once(false).await.unwrap();
    assert_eq!(job.open_holes(), vec![(70_006, 70_006)]);
    m.commit(long);
    m.tick(Duration::from_secs(1));
    drain(&mut job).await;
    assert_eq!(diff(&m.b.rows(T), &e.raw_v()), Vec::<String>::new());
    assert!(job.open_holes().is_empty());
}

/// The live failure: the old stream lags (its last complete poll is long before the switch),
/// so a rewind anchored on now misses the gap: inserts go missing and deletes, key changes and
/// updates are never applied.
#[tokio::test]
async fn lagging_old_stream() {
    let m = Mirror::new();
    let e = Engine::new(&m);
    seed_rows(&m, 10);
    let mut job = e.start(&m.a).await;
    drain(&mut job).await;
    let covered = job.coverage_ms().expect("caught up");
    // The stream stops polling (slow loads, stalled source) while writes go on for 20 s.
    m.tick(Duration::from_secs(2));
    m.insert("GAP_INS", 1);
    m.tick(Duration::from_secs(1));
    m.delete("K03");
    m.tick(Duration::from_secs(1));
    m.update("K04", "K04X", 44);
    m.tick(Duration::from_secs(1));
    m.update("K05", "K05", 55);
    m.tick(Duration::from_secs(14));
    m.insert("RECENT", 2);
    m.tick(Duration::from_secs(1));
    let (mut job, sw) = e.switch(job, &m.b, policy(5, 2)).await.unwrap();
    assert_eq!(sw.plan.coverage_ms, Some(covered));
    assert_eq!(sw.plan.rewind_start_ms, covered - 5_000);
    drain(&mut job).await;
    assert_eq!(diff(&m.b.rows(T), &e.raw_v()), Vec::<String>::new());
}

/// A stream that never completed a poll has no coverage point: the switch is refused instead
/// of guessing a rewind start.
#[tokio::test]
async fn switch_without_a_coverage_point_is_refused() {
    let m = Mirror::new();
    let e = Engine::new(&m);
    seed_rows(&m, 3);
    let job = e.start(&m.a).await;
    assert_eq!(job.coverage_ms(), None);
    let Err(err) = e.switch(job, &m.b, policy(60, 30)).await else {
        panic!("the switch was not refused");
    };
    assert!(
        matches!(&err, Error::InvalidInput(s) if s.contains("coverage")),
        "{err}"
    );
}

/// The coverage point never claims a change that is only buffered: a long transaction that
/// commits into a hole is read into the buffer while the trigger waits, and coverage moves
/// past its commit only once it is in `log`.
#[tokio::test]
async fn coverage_waits_for_buffered_rows() {
    let m = Mirror::new();
    let e = Engine::new(&m);
    m.insert("K1", 1);
    let long = m.begin();
    m.tx_insert(&long, "LONG", 2);
    m.insert("K3", 3);
    let mut cfg = Engine::cfg("pod-1");
    cfg.trigger.max_wait = Duration::from_secs(60);
    cfg.trigger.max_rows = 1_000_000;
    let mut job = CdcStreamJob::start(
        cfg,
        Arc::clone(&e.coord) as _,
        Arc::clone(&m.a) as _,
        Arc::clone(&e.doris) as _,
        Arc::clone(&e.doris) as _,
        Arc::clone(&e.coord) as _,
        Arc::clone(&e.coord) as _,
        e.gate.clone(),
        Arc::clone(&e.notifier) as _,
        e.pause.clone(),
        e.shutdown.clone(),
        Arc::clone(&e.clock) as _,
        Arc::clone(&e.dual_apply),
    )
    .await
    .unwrap()
    .unwrap();
    // K1 and K3 wait in the buffer: nothing is covered yet.
    assert_eq!(job.step_once(false).await.unwrap(), CdcStepOutcome::Idle);
    assert_eq!(job.coverage_ms(), None);
    m.tick(Duration::from_secs(61));
    let flushed_at = i64::try_from(m.now_ms()).unwrap();
    assert!(matches!(
        job.step_once(false).await.unwrap(),
        CdcStepOutcome::Processed { .. }
    ));
    assert_eq!(job.coverage_ms(), Some(flushed_at));
    assert_eq!(job.open_holes().len(), 1, "LONG's serial");
    // LONG commits into the hole and is buffered (the trigger waits 60 s): not covered.
    m.commit(long);
    m.tick(Duration::from_secs(1));
    assert_eq!(job.step_once(false).await.unwrap(), CdcStepOutcome::Idle);
    assert_eq!(job.coverage_ms(), Some(flushed_at));
    m.tick(Duration::from_secs(60));
    let logged_at = i64::try_from(m.now_ms()).unwrap();
    assert!(matches!(
        job.step_once(false).await.unwrap(),
        CdcStepOutcome::Processed { .. }
    ));
    assert_eq!(job.coverage_ms(), Some(logged_at));
    assert!(job.open_holes().is_empty());
}

// ---------------------------------------------------------------------------------------------
// Simulation: the old stream lags and transactions stay open across the switch
// ---------------------------------------------------------------------------------------------

/// Deterministic xorshift64* PRNG.
struct Rng(u64);

impl Rng {
    fn new(seed: u64) -> Self {
        Self(seed.max(1) ^ 0x9E37_79B9_7F4A_7C15)
    }
    fn next(&mut self) -> u64 {
        let mut x = self.0;
        x ^= x >> 12;
        x ^= x << 25;
        x ^= x >> 27;
        self.0 = x;
        x.wrapping_mul(0x2545_F491_4F6C_DD1D)
    }
    fn below(&mut self, n: u64) -> u64 {
        if n == 0 { 0 } else { self.next() % n }
    }
    fn range(&mut self, lo: u64, hi: u64) -> u64 {
        lo + self.below(hi - lo)
    }
}

struct OpenTx {
    tx: MirrorTx,
    opened_ms: u64,
    keys: Vec<String>,
    inserts_only: bool,
}

struct SimOutcome {
    wrong: Vec<String>,
    holes_after_switch: usize,
    lag_at_switch_ms: i64,
    open_at_switch: usize,
    switch_holes_closed: usize,
}

/// Random mirrored workload with transactions up to `max_transaction_duration`, a stream that
/// lags in random stretches, and one switch in the middle that always happens while the old
/// stream lags and a transaction is open.
async fn simulate(seed: u64) -> SimOutcome {
    let max_txn_ms = 20_000u64;
    let rewind = policy(30, 20);
    let m = Mirror::new();
    let e = Engine::new(&m);
    let mut rng = Rng::new(seed);
    let mut existing: BTreeSet<String> = BTreeSet::new();
    let mut locked: BTreeSet<String> = BTreeSet::new();
    let mut next_key = 0u32;
    let mut fresh = |p: &str| {
        next_key += 1;
        format!("{p}{next_key:04}")
    };
    for _ in 0..20 {
        let k = fresh("S");
        m.insert(&k, 1);
        existing.insert(k);
    }
    let mut job = e.start(&m.a).await;
    drain(&mut job).await;
    let mut open: Vec<OpenTx> = Vec::new();
    let mut lag_until = 0u64;
    let steps = 300;
    let switch_at = steps / 2;
    let mut out = SimOutcome {
        wrong: Vec::new(),
        holes_after_switch: 0,
        lag_at_switch_ms: 0,
        open_at_switch: 0,
        switch_holes_closed: 0,
    };
    for step in 0..steps {
        m.tick(Duration::from_millis(rng.below(1500)));
        let now = m.now_ms();
        // Commit (or roll back) transactions before they exceed the longest transaction.
        let mut i = 0;
        while i < open.len() {
            let age = now - open[i].opened_ms;
            if age + 1500 >= max_txn_ms || rng.below(100) < 6 {
                let o = open.swap_remove(i);
                for k in &o.keys {
                    locked.remove(k);
                }
                if o.inserts_only && rng.below(4) == 0 {
                    m.rollback(o.tx);
                    for k in &o.keys {
                        existing.remove(k);
                    }
                } else {
                    m.commit(o.tx);
                }
            } else {
                i += 1;
            }
        }
        // Right before the switch, make sure a transaction is open across it.
        let force_tx = step + 1 == switch_at && open.is_empty();
        let free: Vec<String> = existing.difference(&locked).cloned().collect();
        match if force_tx { 0 } else { rng.below(10) } {
            0 if open.len() < 3 => {
                let o = OpenTx {
                    tx: m.begin(),
                    opened_ms: now,
                    keys: vec![fresh("T")],
                    inserts_only: true,
                };
                m.tx_insert(&o.tx, &o.keys[0], rng.below(1000) as i64);
                existing.insert(o.keys[0].clone());
                locked.insert(o.keys[0].clone());
                open.push(o);
            }
            1..=4 if !open.is_empty() => {
                let i = rng.below(open.len() as u64) as usize;
                let o = &mut open[i];
                if free.is_empty() || rng.below(3) == 0 {
                    let k = fresh("T");
                    m.tx_insert(&o.tx, &k, rng.below(1000) as i64);
                    existing.insert(k.clone());
                    locked.insert(k.clone());
                    o.keys.push(k);
                } else {
                    let k = free[rng.below(free.len() as u64) as usize].clone();
                    o.inserts_only = false;
                    locked.insert(k.clone());
                    o.keys.push(k.clone());
                    match rng.below(4) {
                        0 => {
                            m.tx_delete(&o.tx, &k);
                            existing.remove(&k);
                        }
                        1 => {
                            let nk = fresh("R");
                            m.tx_update(&o.tx, &k, &nk, rng.below(1000) as i64);
                            existing.remove(&k);
                            existing.insert(nk.clone());
                            locked.insert(nk.clone());
                            o.keys.push(nk);
                        }
                        _ => m.tx_update(&o.tx, &k, &k, rng.below(1000) as i64),
                    }
                }
            }
            _ => {
                if free.is_empty() || rng.below(3) == 0 {
                    let k = fresh("A");
                    m.insert(&k, rng.below(1000) as i64);
                    existing.insert(k);
                } else {
                    let k = free[rng.below(free.len() as u64) as usize].clone();
                    match rng.below(4) {
                        0 => {
                            m.delete(&k);
                            existing.remove(&k);
                        }
                        1 => {
                            let nk = fresh("R");
                            m.update(&k, &nk, rng.below(1000) as i64);
                            existing.remove(&k);
                            existing.insert(nk);
                        }
                        _ => m.update(&k, &k, rng.below(1000) as i64),
                    }
                }
            }
        }
        // The stream lags in random stretches of up to 40 s, and always for the 25 steps
        // (about 19 s) before the switch.
        if step + 25 == switch_at {
            lag_until = u64::MAX;
        }
        if now >= lag_until {
            if rng.below(25) == 0 {
                lag_until = now + rng.range(5_000, 40_000);
            } else {
                job.step_once(false).await.unwrap();
            }
        }
        if step == switch_at {
            lag_until = 0;
            let covered = job.coverage_ms().expect("the stream caught up once");
            out.lag_at_switch_ms = i64::try_from(m.now_ms()).unwrap() - covered;
            out.open_at_switch = open.len();
            let (new_job, sw) = e.switch(job, &m.b, rewind).await.unwrap();
            assert_eq!(sw.plan.coverage_ms, Some(covered), "seed {seed}");
            job = new_job;
            // Serials of transactions still open are holes on the new source.
            job.step_once(false).await.unwrap();
            job.step_once(false).await.unwrap();
            out.holes_after_switch = job.open_holes().len();
        }
    }
    for o in open.drain(..) {
        m.commit(o.tx);
    }
    m.tick(Duration::from_secs(1));
    drain(&mut job).await;
    assert_eq!(m.a.rows(T), m.b.rows(T), "seed {seed}: sources diverged");
    assert_eq!(job.epoch(), 1, "seed {seed}");
    // Q56: the switch hole is closed `max_transaction_duration` after the switch (well before
    // the end of the run), and nothing above was lost by closing it.
    m.tick(Duration::from_millis(max_txn_ms));
    drain(&mut job).await;
    assert_eq!(
        job.switch_hole(),
        None,
        "seed {seed}: switch hole still open"
    );
    for a in job.switch_hole_audit() {
        assert!(
            job.open_holes()
                .iter()
                .all(|&(s, e)| e < a.start || s > a.end),
            "seed {seed}: a hole inside the closed switch range is still open"
        );
        assert!(a.closed_at_ms - a.switched_at_ms >= i64::try_from(max_txn_ms).unwrap());
    }
    out.switch_holes_closed = job.switch_hole_audit().len();
    out.wrong = diff(&m.b.rows(T), &e.raw_v());
    out
}

#[tokio::test]
async fn simulated_switches_with_a_lagging_stream_never_skip_a_committed_row() {
    const SEEDS: u64 = 64;
    let mut with_holes = 0;
    let mut closed = 0;
    for seed in 1..=SEEDS {
        let o = simulate(seed).await;
        closed += o.switch_holes_closed;
        assert!(
            o.wrong.is_empty(),
            "seed {seed}: switch got {:?} wrong (lag {} ms, {} open transactions)",
            o.wrong,
            o.lag_at_switch_ms,
            o.open_at_switch
        );
        assert!(
            o.lag_at_switch_ms >= 15_000,
            "seed {seed}: the stream did not lag"
        );
        assert!(o.open_at_switch > 0, "seed {seed}: no transaction was open");
        with_holes += usize::from(o.holes_after_switch > 0);
    }
    // Transactions open across the switch were tracked as holes on the new source.
    assert!(
        with_holes > 0,
        "no open transaction became a hole on the new source"
    );
    // Switch holes were closed after `max_transaction_duration` without losing a row.
    assert!(closed > 0, "no switch hole was closed");
    eprintln!(
        "holes on the new source after {with_holes} of {SEEDS} switches; {closed} switch holes \
         closed"
    );
}

// ---------------------------------------------------------------------------
// Q56: the hole below the new source's start serial is closed after
// `max_transaction_duration`, after one final read.
// ---------------------------------------------------------------------------

/// The quiet-table setup: LONG is open across the switch with a serial below the new source's
/// start serial (X), so `70_006..=70_006` is the switch hole. Returns the switched job.
async fn switched_with_open_long(m: &Mirror, e: &Engine) -> (CdcStreamJob, MirrorTx) {
    seed_rows(m, 5);
    let mut job = e.start(&m.a).await;
    drain(&mut job).await;
    m.tick(Duration::from_secs(100));
    let long = m.begin();
    m.tx_insert(&long, "LONG", 7);
    m.tick(Duration::from_secs(20));
    m.insert("X", 1);
    m.tick(Duration::from_secs(10));
    drain(&mut job).await;
    let (mut job, sw) = e.switch(job, &m.b, policy(60, 45)).await.unwrap();
    assert_eq!(sw.start_serial_hw, 70_005);
    let hole = job.switch_hole().expect("switch hole tagged");
    assert_eq!((hole.start, hole.end), (70_006, 70_006));
    assert_eq!(hole.switched_at_ms, i64::try_from(m.now_ms()).unwrap());
    assert_eq!(hole.close_after_ms, 45_000);
    job.step_once(false).await.unwrap();
    assert_eq!(job.open_holes(), vec![(70_006, 70_006)]);
    (job, long)
}

#[tokio::test]
async fn switch_hole_closes_after_max_transaction_duration_with_a_final_read() {
    let m = Mirror::new();
    let e = Engine::new(&m);
    let (mut job, long) = switched_with_open_long(&m, &e).await;
    let switched_at = job.switch_hole().unwrap().switched_at_ms;

    // An ordinary hole above the start serial: OPEN2 stays open for good.
    let open2 = m.begin();
    m.tx_insert(&open2, "OPEN2", 2);
    m.insert("Y", 3);
    drain(&mut job).await;
    assert_eq!(job.open_holes(), vec![(70_006, 70_006), (70_008, 70_008)]);

    // Before the deadline the switch hole stays open.
    m.tick(Duration::from_millis(45_000 - 2));
    drain(&mut job).await;
    assert_eq!(job.open_holes(), vec![(70_006, 70_006), (70_008, 70_008)]);
    assert!(job.switch_hole().is_some());
    assert!(job.switch_hole_audit().is_empty());
    job.graceful_shutdown().await.unwrap();
    let mut job = e.start(&m.b).await;
    assert_eq!(job.switch_hole().unwrap().switched_at_ms, switched_at);
    assert_eq!(
        job.switch_hole().unwrap().close_at_ms(),
        switched_at + 45_000
    );

    // LONG commits just before the deadline, and the stream does not poll in between: the
    // final pass reads and applies it.
    m.tick(Duration::from_millis(1));
    m.commit(long);
    m.tick(Duration::from_millis(1));
    let out = job.step_once(false).await.unwrap();
    assert!(
        matches!(
            out,
            CdcStepOutcome::Processed {
                applied_to_raw: true,
                ..
            }
        ),
        "{out:?}"
    );
    assert_eq!(job.switch_hole(), None);
    let audit = job.switch_hole_audit().to_vec();
    assert_eq!(audit.len(), 1);
    let a = &audit[0];
    assert_eq!((a.table.as_str(), a.start, a.end), (T, 70_006, 70_006));
    assert_eq!(a.rows_read, 1);
    assert_eq!(a.open_spans, vec![(70_006, 70_006)]);
    assert_eq!(a.switched_at_ms, switched_at);
    assert_eq!(a.closed_at_ms, switched_at + 45_000);
    assert!(e.raw_v().contains_key(&lot_key("LONG")));
    // The ordinary hole is not affected, however old it gets.
    assert_eq!(job.open_holes(), vec![(70_008, 70_008)]);
    m.tick(Duration::from_secs(3600));
    drain(&mut job).await;
    assert_eq!(job.open_holes(), vec![(70_008, 70_008)]);
    assert_eq!(job.switch_hole_audit().len(), 1);

    // The close (and the audit) is durable across a restart.
    job.graceful_shutdown().await.unwrap();
    let mut job = e.start(&m.b).await;
    assert_eq!(job.switch_hole(), None);
    assert_eq!(job.switch_hole_audit(), audit.as_slice());
    assert_eq!(job.open_holes(), vec![(70_008, 70_008)]);

    m.commit(open2);
    drain(&mut job).await;
    assert!(job.open_holes().is_empty());
    assert_eq!(diff(&m.b.rows(T), &e.raw_v()), Vec::<String>::new());
    assert!(
        e.notifier
            .alerts()
            .iter()
            .any(|(s, _)| s.contains("SwitchSource hole closed"))
    );
}

#[tokio::test]
async fn failed_final_read_keeps_the_switch_hole_and_retries() {
    let m = Mirror::new();
    let e = Engine::new(&m);
    let (job, long) = switched_with_open_long(&m, &e).await;
    m.rollback(long); // nothing to read: the serial never commits

    // The tag survives a restart before the deadline.
    job.graceful_shutdown().await.unwrap();
    let mut job = e.start(&m.b).await;
    assert_eq!(
        job.switch_hole().map(|h| (h.start, h.end)),
        Some((70_006, 70_006))
    );

    m.b.fail_serial_range_reads(Some((70_006, 70_007)));
    m.tick(Duration::from_secs(46));
    drain(&mut job).await;
    assert!(job.switch_hole().is_some());
    assert_eq!(job.open_holes(), vec![(70_006, 70_006)]);
    assert!(job.switch_hole_audit().is_empty());
    assert!(
        job.switch_hole_error()
            .is_some_and(|e| e.contains("injected read failure")),
        "{:?}",
        job.switch_hole_error()
    );

    m.b.fail_serial_range_reads(None);
    m.tick(Duration::from_secs(1));
    job.step_once(false).await.unwrap();
    assert_eq!(job.switch_hole(), None);
    assert_eq!(job.switch_hole_error(), None);
    assert!(job.open_holes().is_empty());
    let a = &job.switch_hole_audit()[0];
    assert_eq!(
        (a.rows_read, a.open_spans.clone()),
        (0, vec![(70_006, 70_006)])
    );
    assert_eq!(diff(&m.b.rows(T), &e.raw_v()), Vec::<String>::new());
}

#[tokio::test]
async fn no_switch_hole_when_the_start_serial_follows_the_predecessor() {
    // Every serial below the start serial is committed: nothing to tag.
    let m = Mirror::new();
    let e = Engine::new(&m);
    seed_rows(&m, 5);
    let mut job = e.start(&m.a).await;
    drain(&mut job).await;
    m.tick(Duration::from_secs(100));
    m.insert("X", 1);
    m.tick(Duration::from_secs(10));
    drain(&mut job).await;
    let (job, _) = e.switch(job, &m.b, policy(60, 45)).await.unwrap();
    assert_eq!(job.switch_hole(), None);
}

/// `(rows read from log for the statement's keys, key_bucket)` of one apply.
type ApplySeen = (usize, Option<(u32, u32)>);

/// Records every apply and checks after each one that raw still equals the source: during a
/// rewind replay raw already holds the final values, so any apply that shows an older value
/// for a key (a batch-id chunk of the window) is a transient regression.
struct RewindWatch {
    doris: Arc<FakeDoris>,
    want: BTreeMap<RowKey, Row>,
    applies: Mutex<Vec<ApplySeen>>,
    regressions: Mutex<Vec<String>>,
}

#[async_trait::async_trait]
impl dse_engine::RawApplier for RewindWatch {
    async fn apply_log_to_raw(
        &self,
        req: &dse_engine::ApplyRequest,
    ) -> dse_core::Result<dse_engine::ApplyReceipt> {
        let rows = self
            .doris
            .log_rows(T)
            .iter()
            .filter(|r| (req.batch_id_from..=req.batch_id_to).contains(&r.batch_id))
            .filter(|r| {
                req.key_bucket
                    .is_none_or(|(b, n)| dse_engine::fakes::key_bucket_of(&r.key, n) == b)
            })
            .count();
        self.applies.lock().unwrap().push((rows, req.key_bucket));
        let receipt = self.doris.apply_log_to_raw(req).await?;
        let got: BTreeMap<RowKey, Row> = self
            .doris
            .raw_v(T)
            .into_iter()
            .map(|(k, r)| (k, r.row))
            .collect();
        let d = diff(&self.want, &got);
        if !d.is_empty() {
            self.regressions.lock().unwrap().push(d.join(","));
        }
        Ok(receipt)
    }
}

/// GA-L2 review: a large SwitchSource rewind window is applied as a key bucket sweep under
/// the barrier. Every statement stays within `apply_max_rows`, raw never shows an older value
/// for any key while the sweep runs, and the barrier clears only after the last bucket.
#[tokio::test]
async fn large_rewind_is_applied_in_capped_key_buckets_without_regression() {
    const CAP: u64 = 40;
    let m = Mirror::new();
    let e = Engine::new(&m);
    for i in 0..200 {
        m.insert(&format!("K{i:03}"), i);
    }
    let mut job = e.start(&m.a).await;
    drain(&mut job).await;
    m.tick(Duration::from_secs(3600));
    // Inside the rewind window: every key changes once, half of them twice, some keys change
    // (B/U pairs) and some are deleted.
    for i in 0..200 {
        m.update(&format!("K{i:03}"), &format!("K{i:03}"), 1_000 + i);
        m.tick(Duration::from_millis(200));
    }
    for i in (0..200).step_by(2) {
        m.update(&format!("K{i:03}"), &format!("K{i:03}"), 2_000 + i);
    }
    for i in (1..60).step_by(6) {
        m.update(&format!("K{i:03}"), &format!("N{i:03}"), 3_000 + i);
    }
    for i in (3..60).step_by(6) {
        m.delete(&format!("K{i:03}"));
    }
    m.tick(Duration::from_secs(5));
    drain(&mut job).await;
    let want = m.b.rows(T);
    assert_eq!(diff(&want, &e.raw_v()), Vec::<String>::new());

    let watch = Arc::new(RewindWatch {
        doris: Arc::clone(&e.doris),
        want: want.clone(),
        applies: Mutex::default(),
        regressions: Mutex::default(),
    });
    let mut cfg = Engine::cfg("pod-2");
    cfg.apply_max_rows = CAP;
    cfg.max_poll_serials = Some(64);
    let (mut job, sw) = switch_source_light(
        job,
        cfg,
        policy(600, 300),
        Arc::clone(&e.coord) as _,
        Arc::clone(&m.b) as _,
        Arc::clone(&e.doris) as _,
        Arc::clone(&watch) as _,
        Arc::clone(&e.coord) as _,
        Arc::clone(&e.coord) as _,
        e.gate.clone(),
        Arc::clone(&e.notifier) as _,
        e.pause.clone(),
        e.shutdown.clone(),
        Arc::clone(&e.clock) as _,
        Arc::clone(&e.dual_apply),
    )
    .await
    .unwrap();
    assert!(job.rewind_apply_barrier().is_some(), "{sw:?}");
    for _ in 0..200 {
        let _ = job.step_once(false).await.unwrap();
        if job.rewind_apply_barrier().is_none() && job.applied_batch_id() == job.last_batch_id() {
            break;
        }
        m.tick(Duration::from_millis(100));
    }
    assert!(
        job.rewind_apply_barrier().is_none(),
        "barrier cleared after the sweep"
    );
    let applies = watch.applies.lock().unwrap().clone();
    let total: usize = e
        .doris
        .log_rows(T)
        .iter()
        .filter(|r| r.epoch == job.epoch())
        .count();
    assert!(
        total as u64 > 4 * CAP,
        "a rewind window several caps wide: {total} rows"
    );
    let buckets = applies.iter().filter(|a| a.1.is_some()).count();
    assert!(buckets >= 2, "split into key buckets: {applies:?}");
    for (rows, bucket) in &applies {
        assert!(
            *rows as u64 <= CAP,
            "{rows} rows in one apply ({bucket:?}): {applies:?}"
        );
    }
    assert_eq!(
        watch.regressions.lock().unwrap().clone(),
        Vec::<String>::new(),
        "raw regressed during the rewind sweep"
    );
    assert_eq!(diff(&want, &e.raw_v()), Vec::<String>::new());
}

/// Review rv-dload #3: a rewind sweep that needs several steps while new rows keep arriving.
/// The barrier must clear in the step the sweep's last bucket commits, even though batches
/// logged after the sweep started are still unapplied; they then go through normal capped
/// applies instead of another whole-range sweep.
#[tokio::test]
async fn rewind_barrier_clears_when_the_sweep_finishes_under_new_writes() {
    const CAP: u64 = 4;
    let m = Mirror::new();
    let e = Engine::new(&m);
    for i in 0..120 {
        m.insert(&format!("K{i:03}"), i);
    }
    let mut job = e.start(&m.a).await;
    drain(&mut job).await;
    m.tick(Duration::from_secs(3600));
    for i in 0..120 {
        m.update(&format!("K{i:03}"), &format!("K{i:03}"), 1_000 + i);
        m.tick(Duration::from_millis(200));
    }
    m.tick(Duration::from_secs(5));
    drain(&mut job).await;
    let mut cfg = Engine::cfg("pod-2");
    cfg.apply_max_rows = CAP;
    cfg.max_poll_serials = Some(64);
    let (mut job, _) = switch_source_light(
        job,
        cfg,
        policy(600, 300),
        Arc::clone(&e.coord) as _,
        Arc::clone(&m.b) as _,
        Arc::clone(&e.doris) as _,
        Arc::clone(&e.doris) as _,
        Arc::clone(&e.coord) as _,
        Arc::clone(&e.coord) as _,
        e.gate.clone(),
        Arc::clone(&e.notifier) as _,
        e.pause.clone(),
        e.shutdown.clone(),
        Arc::clone(&e.clock) as _,
        Arc::clone(&e.dual_apply),
    )
    .await
    .unwrap();
    let start_applied = job.applied_batch_id();
    let mut finished_at = None;
    for step in 0..400 {
        // A new change on the new source every step.
        m.b.insert(T, format!("NEW{step:03}"), step).unwrap();
        m.tick(Duration::from_millis(100));
        let barrier_before = job.rewind_apply_barrier();
        let _ = job.step_once(false).await.unwrap();
        if barrier_before.is_some() && job.applied_batch_id() > start_applied {
            finished_at = Some(step);
            assert!(
                job.rewind_apply_barrier().is_none(),
                "step {step}: the rewind sweep committed (applied {} of {}) but the barrier \
                 is still set",
                job.applied_batch_id(),
                job.last_batch_id()
            );
            break;
        }
    }
    assert!(finished_at.is_some(), "the rewind sweep finished");
    drain(&mut job).await;
    assert_eq!(diff(&m.b.rows(T), &e.raw_v()), Vec::<String>::new());
}
