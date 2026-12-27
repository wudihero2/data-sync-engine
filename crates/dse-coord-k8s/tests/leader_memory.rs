//! Tier 0 guards for leader memory and snapshot size (audit backlog WP-08, `self-resource`
//! S-05 and S-09). Counting fakes and a manual clock; nothing sleeps in real time.
//!
//! - The leader keeps no per-table checkpoints after takeover; they are read on demand.
//! - Finished cron work and trigger keys fold into one watermark per schedule after
//!   [`CRON_COMPACT_AFTER`], so a day of fires does not bloat memory and every snapshot.
//!   Compacted fires stay retired; pending and leased work is never compacted.
//! - `list_active_work_items` returns and ships only pending and leased items.

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use dse_coord_k8s::takeover::{CRON_COMPACT_AFTER, QUEUE_RETENTION};
use dse_coord_k8s::{
    ElectionStep, InspectorTableLister, K8sCoordConfig, K8sCoordNode, LeaderMemoryState,
    LeaderSnapshot, LeaderSnapshotStore, ManualClock, SharedSecret, TakeoverPhase,
    TakeoverSettings, TrackedTables, WallClock, mock_k8s::FakeK8sLeaseServer, rpc::RpcClient,
    takeover::SnapshotFire, takeover::SnapshotWork,
};
use dse_coord_local::Local;
use dse_core::traits::{
    Checkpoint, Lease, RuntimeInspector, SecretProvider, StateStore, WorkItemState, WorkQueue,
};
use dse_core::{Error, Result, Split, SplitPayload};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

const TABLES: usize = 3_000;
const SCHEDULES: usize = 50;
const FIRES_PER_SCHEDULE: usize = 1_000;
const SNAPSHOT_BUDGET: usize = 5 * 1024 * 1024;
const LONG: Duration = Duration::from_secs(3600);

/// Counts checkpoint reads.
struct CountingState {
    inner: Local,
    loads: AtomicUsize,
}

#[async_trait]
impl StateStore for CountingState {
    async fn load(&self, table: &str) -> Result<Option<Checkpoint>> {
        self.loads.fetch_add(1, Ordering::Relaxed);
        self.inner.load(table).await
    }
    async fn save_batch(&self, updates: &[Checkpoint]) -> Result<()> {
        self.inner.save_batch(updates).await
    }
}

/// In-memory snapshot store that records the encoded size of every save.
#[derive(Default)]
struct MemSnapshots {
    current: Mutex<Option<LeaderSnapshot>>,
    sizes: Mutex<Vec<usize>>,
    archived: Mutex<std::collections::BTreeSet<u64>>,
}

impl MemSnapshots {
    fn last(&self) -> LeaderSnapshot {
        self.current.lock().unwrap().clone().unwrap()
    }
    fn last_size(&self) -> usize {
        *self.sizes.lock().unwrap().last().unwrap()
    }
}

#[async_trait]
impl LeaderSnapshotStore for MemSnapshots {
    async fn load(&self) -> Result<Option<LeaderSnapshot>> {
        Ok(self.current.lock().unwrap().clone())
    }
    async fn save(&self, snapshot: &LeaderSnapshot) -> Result<()> {
        let mut cur = self.current.lock().unwrap();
        if cur.as_ref().is_some_and(|c| c.term > snapshot.term) {
            return Err(Error::StaleToken);
        }
        self.sizes
            .lock()
            .unwrap()
            .push(serde_json::to_vec(snapshot).unwrap().len());
        *cur = Some(snapshot.clone());
        Ok(())
    }
    async fn archive_finished(&self, _term: u64, ids: &[u64]) -> Result<bool> {
        self.archived.lock().unwrap().extend(ids);
        Ok(true)
    }
    async fn is_archived(&self, id: u64) -> Result<bool> {
        Ok(self.archived.lock().unwrap().contains(&id))
    }
}

fn table(i: usize) -> String {
    format!("schema_{:02}.table_{i:05}", i % 40)
}

fn cdc_split(id: u64, table: String) -> Split {
    Split {
        id,
        job_id: id,
        table,
        partition: None,
        payload: SplitPayload::Serial {
            lower: None,
            upper: None,
        },
        estimated_rows: Some(1),
    }
}

fn cron_split(schedule: &str, fire_at: DateTime<Utc>) -> Split {
    let id = dse_jobs::scheduled_job_id(schedule, fire_at);
    dse_jobs::JobSpec::new(
        format!("{schedule}_target"),
        dse_jobs::JobAction::Dq(Default::default()),
    )
    .with_schedule(schedule, Some(fire_at))
    .into_split(id, id)
    .unwrap()
}

fn schedule(i: usize) -> String {
    format!("dq_hourly_{i:03}")
}

async fn leader(
    term: u64,
    clock: &Arc<ManualClock>,
    state: &Arc<CountingState>,
    lister: &TrackedTables,
) -> LeaderMemoryState {
    LeaderMemoryState::rebuild(
        Lease {
            key: "leader".into(),
            owner: format!("pod-{term}"),
            token: term << 32,
        },
        clock.clone() as Arc<dyn WallClock>,
        state.clone() as _,
        Arc::new(lister.clone()),
        LONG,
        LONG,
    )
    .await
    .unwrap()
}

/// Steps the takeover through the (short) grace window to `Ready`.
async fn take_over(st: &LeaderMemoryState, settings: &TakeoverSettings, clock: &ManualClock) {
    st.hold_for_takeover().await;
    st.drive_takeover(settings).await.unwrap();
    assert!(matches!(st.phase().await, TakeoverPhase::Holding { .. }));
    clock.advance(settings.grace + Duration::from_millis(1));
    st.drive_takeover(settings).await.unwrap();
    assert!(matches!(st.phase().await, TakeoverPhase::Ready { .. }));
}

#[tokio::test(start_paused = true)]
async fn leader_snapshot_stays_compact_with_3000_tables_and_50k_cron_fires() {
    let clock = Arc::new(ManualClock::new(Utc::now()));
    let state = Arc::new(CountingState {
        inner: Local::new(clock.clone()),
        loads: AtomicUsize::new(0),
    });
    let tables: Vec<String> = (0..TABLES).map(table).collect();
    let checkpoints: Vec<_> = tables
        .iter()
        .map(|t| Checkpoint {
            table: t.clone(),
            token: 7,
            state: serde_json::json!({"hw": 123_456_789, "holes": [1, 2, 3]}),
        })
        .collect();
    state.save_batch(&checkpoints).await.unwrap();
    let lister = TrackedTables::new(tables.clone());

    // A term-1 snapshot holding a day of hourly-ish fires: 50 schedules × 1,000 finished
    // cron items (finished an hour ago) plus their trigger keys, and one CDC item per table.
    let now = clock.now_utc();
    let first_fire = now - chrono::Duration::hours(20);
    let fire = |k: usize| first_fire + chrono::Duration::minutes(k as i64);
    let mut old = LeaderSnapshot::empty(1, now);
    for (i, t) in tables.iter().enumerate() {
        old.work.push(SnapshotWork {
            split: cdc_split(1 + i as u64, t.clone()),
            done: false,
            failed: false,
            failure_reason: None,
            finished_at: None,
        });
    }
    for s in 0..SCHEDULES {
        for k in 0..FIRES_PER_SCHEDULE {
            old.work.push(SnapshotWork {
                split: cron_split(&schedule(s), fire(k)),
                done: true,
                failed: false,
                failure_reason: None,
                finished_at: Some(now - chrono::Duration::hours(1)),
            });
            old.fires.push(SnapshotFire {
                schedule: schedule(s),
                fire_at: fire(k),
            });
        }
    }
    // Never finished: must survive, stay leasable, and cap schedule 0's watermark.
    let stuck = cron_split(&schedule(0), fire(10));
    old.work.retain(|w| w.split.id != stuck.id);
    old.work.push(SnapshotWork {
        split: stuck.clone(),
        done: false,
        failed: false,
        failure_reason: None,
        finished_at: None,
    });
    // Finished a minute ago, above schedule 1's watermark: kept until it ages.
    let recent = cron_split(&schedule(1), fire(FIRES_PER_SCHEDULE));
    old.work.push(SnapshotWork {
        split: recent.clone(),
        done: true,
        failed: false,
        failure_reason: None,
        finished_at: Some(now - chrono::Duration::minutes(1)),
    });
    // Encoding all 50k records takes seconds in a debug build: size one record and its key.
    let record = serde_json::to_vec(&old.work[TABLES]).unwrap().len()
        + serde_json::to_vec(&old.fires[0]).unwrap().len();
    let bloated = record * SCHEDULES * FIRES_PER_SCHEDULE;
    assert!(
        bloated > 4 * SNAPSHOT_BUDGET,
        "fixture must exceed the budget by far, got {bloated} bytes"
    );
    let snapshots = Arc::new(MemSnapshots::default());
    *snapshots.current.lock().unwrap() = Some(old);

    // Takeover: the token offset still covers every checkpoint token...
    let st = leader(2, &clock, &state, &lister).await;
    assert_eq!(state.loads.load(Ordering::Relaxed), TABLES);
    assert_eq!(
        st.token_offset(),
        2u64 << 32,
        "leader token beats checkpoint token 7"
    );
    let settings = TakeoverSettings::new(snapshots.clone(), Duration::from_secs(1));
    take_over(&st, &settings, &clock).await;

    // ...and checkpoints are read on demand instead of being kept for the term.
    let before = state.loads.load(Ordering::Relaxed);
    let recovered = st.recovered_checkpoints().await.unwrap();
    assert_eq!(recovered.len(), TABLES);
    assert_eq!(state.loads.load(Ordering::Relaxed) - before, TABLES);
    drop(recovered);

    let snap = snapshots.last();
    let size = snapshots.last_size();
    eprintln!("leader snapshot: {size} bytes after compaction, ~{bloated} bytes before");
    assert!(
        size <= SNAPSHOT_BUDGET,
        "compacted snapshot is {size} bytes (from {bloated}), budget {SNAPSHOT_BUDGET}"
    );
    assert_eq!(snap.term, 2);
    assert_eq!(snap.cron_watermarks.len(), SCHEDULES);
    // The pending fire 10 caps schedule 0's watermark at fire 9; its later finished fires
    // stay listed until fire 10 finishes. Other schedules fold completely.
    assert_eq!(snap.cron_watermarks[&schedule(0)], fire(9));
    assert_eq!(
        snap.cron_watermarks[&schedule(2)],
        fire(FIRES_PER_SCHEDULE - 1)
    );
    let held_back = FIRES_PER_SCHEDULE - 11;
    assert_eq!(
        snap.work.len(),
        TABLES + 2 + held_back,
        "CDC items + stuck + recent + schedule 0 above the cap"
    );
    assert!(snap.work.iter().any(|w| w.split.id == stuck.id && !w.done));
    assert!(snap.work.iter().any(|w| w.split.id == recent.id && w.done));
    assert_eq!(snap.fires.len(), held_back + 1);
    assert!(snap.fires.iter().all(|f| f.schedule == schedule(0)));

    // Compacted fires stay retired: no second run, no second claim.
    for (s, k) in [(0, 0), (7, 500), (SCHEDULES - 1, FIRES_PER_SCHEDULE - 1)] {
        assert!(matches!(
            st.work_enqueue(cron_split(&schedule(s), fire(k))).await,
            Err(dse_coord_k8s::LeaderOpError::Core(Error::Conflict))
        ));
        assert!(!st.trigger_claim(&schedule(s), fire(k)).await.unwrap());
    }
    // The next fire is new.
    let next = fire(FIRES_PER_SCHEDULE + 1);
    st.work_enqueue(cron_split(&schedule(3), next))
        .await
        .unwrap();
    assert!(st.trigger_claim(&schedule(3), next).await.unwrap());

    // Active-only listing: every CDC item, the stuck item and the new fire; nothing done.
    let active = st.inspect_active_work_items(0).await.unwrap();
    assert_eq!(active.len(), TABLES + 2);
    assert!(active.iter().all(|w| w.state != WorkItemState::Done));
    let all = st.inspect_work_items(0).await.unwrap();
    assert_eq!(
        all.len() - active.len(),
        1 + FIRES_PER_SCHEDULE - 11,
        "done: `recent` and schedule 0 above the cap"
    );

    // Nothing was dropped: every not-done item is still dispatched.
    let leased = st.work_lease("w", TABLES + 10, LONG).await.unwrap();
    assert_eq!(leased.len(), TABLES + 2);
    assert!(leased.iter().any(|l| l.split.id == stuck.id));
}

#[tokio::test(start_paused = true)]
async fn finished_cron_work_folds_into_watermark_only_after_delay_and_survives_takeover() {
    let clock = Arc::new(ManualClock::new(Utc::now()));
    let state = Arc::new(CountingState {
        inner: Local::new(clock.clone()),
        loads: AtomicUsize::new(0),
    });
    let lister = TrackedTables::default();
    let snapshots = Arc::new(MemSnapshots::default());
    let settings = TakeoverSettings::new(snapshots.clone(), Duration::from_secs(1));
    let st = leader(1, &clock, &state, &lister).await;
    take_over(&st, &settings, &clock).await;

    let t0 = clock.now_utc();
    let fire = |k: i64| t0 + chrono::Duration::minutes(k);
    for k in 1..=5 {
        st.work_enqueue(cron_split("s", fire(k))).await.unwrap();
        assert!(st.trigger_claim("s", fire(k)).await.unwrap());
    }
    let mut held = st.work_lease("w", 10, LONG).await.unwrap();
    held.sort_by_key(|l| {
        dse_jobs::JobSpec::from_split(&l.split)
            .unwrap()
            .unwrap()
            .scheduled_fire_at
    });
    // Finish 1..=4; 5 stays leased.
    for l in &held[..4] {
        st.work_complete(&l.lease).await.unwrap();
    }
    assert_eq!(
        snapshots.last().work.len(),
        5,
        "not compacted before the delay"
    );
    assert!(snapshots.last().cron_watermarks.is_empty());

    clock.advance(CRON_COMPACT_AFTER + Duration::from_secs(1));
    st.record_renewal(LONG, LONG).await;
    st.save_snapshot(&settings).await.unwrap();
    let snap = snapshots.last();
    assert_eq!(snap.cron_watermarks["s"], fire(4));
    let mut kept: Vec<_> = snap.work.iter().map(|w| (w.split.id, w.done)).collect();
    kept.sort();
    assert_eq!(kept, [(cron_split("s", fire(5)).id, false)]);
    assert_eq!(
        snap.fires.len(),
        1,
        "only fire 5's key is above the watermark"
    );

    for k in [1, 2, 3, 4] {
        assert!(matches!(
            st.work_enqueue(cron_split("s", fire(k))).await,
            Err(dse_coord_k8s::LeaderOpError::Core(Error::Conflict))
        ));
        assert!(!st.trigger_claim("s", fire(k)).await.unwrap());
    }
    // Another schedule is not affected by s's watermark.
    st.work_enqueue(cron_split("other", fire(2))).await.unwrap();

    // A new leader restores the watermark and keeps rejecting compacted fires.
    st.mark_stepped_down();
    let st2 = leader(2, &clock, &state, &lister).await;
    take_over(&st2, &settings, &clock).await;
    assert_eq!(snapshots.last().cron_watermarks["s"], fire(4));
    for k in [1, 3] {
        assert!(matches!(
            st2.work_enqueue(cron_split("s", fire(k))).await,
            Err(dse_coord_k8s::LeaderOpError::Core(Error::Conflict))
        ));
    }
    assert!(!st2.trigger_claim("s", fire(2)).await.unwrap());
    st2.work_enqueue(cron_split("s", fire(6))).await.unwrap();
    // Fire 5 is still leased by `w` from the old term and is resubmitted, not lost.
    st2.work_resubmit(held[4].split.clone(), &held[4].lease, LONG)
        .await
        .unwrap();
}

/// The 24 h time fence (`retired_through`) never covers live work. A cron job leased for
/// longer than [`QUEUE_RETENTION`] keeps its schedule's fence below its fire: across a
/// takeover it can still be claimed late, resubmitted and completed, and finished later
/// fires of that schedule stay listed until it finishes. Archive markers for non-cron work
/// are written for finished items only; an old pending manual item is still dispatched.
#[tokio::test(start_paused = true)]
async fn cron_job_leased_past_retention_is_resubmitted_and_claimed_across_takeover() {
    const DAY_AND_MORE: Duration = Duration::from_secs(48 * 3600);
    let clock = Arc::new(ManualClock::new(Utc::now()));
    let state = Arc::new(CountingState {
        inner: Local::new(clock.clone()),
        loads: AtomicUsize::new(0),
    });
    let lister = TrackedTables::default();
    let snapshots = Arc::new(MemSnapshots::default());
    let settings = TakeoverSettings::new(snapshots.clone(), Duration::from_secs(1));
    let st = leader(1, &clock, &state, &lister).await;
    take_over(&st, &settings, &clock).await;

    let t0 = clock.now_utc();
    let (f0, f1, f2) = (
        t0 - chrono::Duration::minutes(1),
        t0,
        t0 + chrono::Duration::minutes(1),
    );
    let done_manual = cdc_split(501, "manual_done".into());
    let pending_manual = cdc_split(502, "manual_pending".into());
    for split in [
        cron_split("s", f0),
        cron_split("s", f1),
        cron_split("s", f2),
        done_manual.clone(),
    ] {
        st.work_enqueue(split).await.unwrap();
    }
    // F1's trigger claim is late (the scheduler claims after enqueueing).
    assert!(st.trigger_claim("s", f0).await.unwrap());
    assert!(st.trigger_claim("s", f2).await.unwrap());
    let held = st.work_lease("w", 10, DAY_AND_MORE).await.unwrap();
    let lease_of = |id: u64| held.iter().find(|l| l.split.id == id).unwrap().clone();
    let l1 = lease_of(cron_split("s", f1).id);
    for id in [
        cron_split("s", f0).id,
        cron_split("s", f2).id,
        done_manual.id,
    ] {
        st.work_complete(&lease_of(id).lease).await.unwrap();
    }
    st.work_enqueue(pending_manual.clone()).await.unwrap();

    // A day and an hour later F1 is still leased: the fence passes all three fires.
    clock.advance(QUEUE_RETENTION + Duration::from_secs(3600));
    st.record_renewal(LONG, LONG).await;
    st.save_snapshot(&settings).await.unwrap();
    let snap = snapshots.last();
    assert!(snap.retired_through.unwrap() > f2);
    let mut kept: Vec<_> = snap.work.iter().map(|w| (w.split.id, w.done)).collect();
    kept.sort();
    let mut want = vec![
        (cron_split("s", f1).id, false),
        (cron_split("s", f2).id, true),
        (pending_manual.id, false),
    ];
    want.sort();
    assert_eq!(
        kept, want,
        "F0 and the finished manual item retire; F1 holds F2 back"
    );
    assert_eq!(
        snap.fires
            .iter()
            .map(|f| (f.schedule.as_str(), f.fire_at))
            .collect::<Vec<_>>(),
        [("s", f2)]
    );
    assert_eq!(
        *snapshots.archived.lock().unwrap(),
        [done_manual.id].into_iter().collect(),
        "archive markers only for finished items"
    );

    // Takeover while `w` still holds F1.
    st.mark_stepped_down();
    let st2 = leader(2, &clock, &state, &lister).await;
    take_over(&st2, &settings, &clock).await;
    assert!(
        st2.trigger_claim("s", f1).await.unwrap(),
        "late claim of F1"
    );
    st2.work_resubmit(l1.split.clone(), &l1.lease, DAY_AND_MORE)
        .await
        .unwrap();
    st2.work_complete(&l1.lease).await.unwrap();
    for f in [f0, f1, f2] {
        assert!(matches!(
            st2.work_enqueue(cron_split("s", f)).await,
            Err(dse_coord_k8s::LeaderOpError::Core(Error::Conflict))
        ));
        assert!(!st2.trigger_claim("s", f).await.unwrap());
    }
    assert!(matches!(
        st2.work_enqueue(done_manual.clone()).await,
        Err(dse_coord_k8s::LeaderOpError::Core(Error::Conflict))
    ));
    let leased = st2.work_lease("w2", 10, LONG).await.unwrap();
    assert_eq!(
        leased.iter().map(|l| l.split.id).collect::<Vec<_>>(),
        [pending_manual.id]
    );

    // With F1 finished the cap is gone: F2 retires by time, F1 stays until it ages.
    clock.advance(Duration::from_secs(60));
    st2.record_renewal(LONG, LONG).await;
    st2.save_snapshot(&settings).await.unwrap();
    let snap = snapshots.last();
    let ids: Vec<_> = snap.work.iter().map(|w| w.split.id).collect();
    assert!(!ids.contains(&cron_split("s", f2).id));
    assert!(ids.contains(&cron_split("s", f1).id));
    assert!(snap.fires.iter().all(|f| f.fire_at > f2));
    for f in [f0, f2] {
        assert!(matches!(
            st2.work_enqueue(cron_split("s", f)).await,
            Err(dse_coord_k8s::LeaderOpError::Core(Error::Conflict))
        ));
        assert!(!st2.trigger_claim("s", f).await.unwrap());
    }
    assert!(!st2.trigger_claim("s", f1).await.unwrap());
}

const SECRET: &str = "leader-memory-shared-rpc-secret-0123456789";

/// A live (pending or leased) fire caps its schedule's watermark: the watermark only covers
/// a contiguous finished prefix, so the live fire can still be claimed late, resubmitted and
/// completed across a takeover, while finished fires stay retired.
#[tokio::test(start_paused = true)]
async fn live_cron_fire_caps_watermark_and_is_resubmitted_across_takeover() {
    let clock = Arc::new(ManualClock::new(Utc::now()));
    let state = Arc::new(CountingState {
        inner: Local::new(clock.clone()),
        loads: AtomicUsize::new(0),
    });
    let lister = TrackedTables::default();
    let snapshots = Arc::new(MemSnapshots::default());
    let settings = TakeoverSettings::new(snapshots.clone(), Duration::from_secs(1));
    let st = leader(1, &clock, &state, &lister).await;
    take_over(&st, &settings, &clock).await;

    let t0 = clock.now_utc();
    let fire = |k: i64| t0 + chrono::Duration::minutes(k);
    let (f0, f1, f2) = (fire(0), fire(1), fire(2));
    for f in [f0, f1, f2] {
        st.work_enqueue(cron_split("s", f)).await.unwrap();
    }
    // F1's trigger claim is late (the scheduler claims after enqueueing).
    assert!(st.trigger_claim("s", f0).await.unwrap());
    assert!(st.trigger_claim("s", f2).await.unwrap());
    let held = st.work_lease("w", 10, LONG).await.unwrap();
    let lease_of = |f| {
        held.iter()
            .find(|l| l.split.id == cron_split("s", f).id)
            .unwrap()
            .clone()
    };
    let l1 = lease_of(f1);
    st.work_complete(&lease_of(f0).lease).await.unwrap();
    st.work_complete(&lease_of(f2).lease).await.unwrap();

    clock.advance(CRON_COMPACT_AFTER + Duration::from_secs(1));
    st.record_renewal(LONG, LONG).await;
    st.save_snapshot(&settings).await.unwrap();
    let snap = snapshots.last();
    assert_eq!(
        snap.cron_watermarks["s"], f0,
        "watermark must stop below the leased F1"
    );
    let mut kept: Vec<_> = snap.work.iter().map(|w| (w.split.id, w.done)).collect();
    kept.sort();
    let mut want = vec![
        (cron_split("s", f1).id, false),
        (cron_split("s", f2).id, true),
    ];
    want.sort();
    assert_eq!(kept, want, "F0 compacted, F1 live, F2 kept above the cap");

    // Takeover while `w` still holds F1.
    st.mark_stepped_down();
    let st2 = leader(2, &clock, &state, &lister).await;
    take_over(&st2, &settings, &clock).await;
    assert!(
        st2.trigger_claim("s", f1).await.unwrap(),
        "late claim of F1"
    );
    st2.work_resubmit(l1.split.clone(), &l1.lease, LONG)
        .await
        .unwrap();
    st2.work_complete(&l1.lease).await.unwrap();
    for f in [f0, f1, f2] {
        assert!(matches!(
            st2.work_enqueue(cron_split("s", f)).await,
            Err(dse_coord_k8s::LeaderOpError::Core(Error::Conflict))
        ));
        assert!(!st2.trigger_claim("s", f).await.unwrap());
    }

    // With F1 finished the prefix is contiguous again and folds through F2.
    clock.advance(CRON_COMPACT_AFTER + Duration::from_secs(1));
    st2.record_renewal(LONG, LONG).await;
    st2.save_snapshot(&settings).await.unwrap();
    let snap = snapshots.last();
    assert_eq!(snap.cron_watermarks["s"], f2);
    assert!(snap.work.is_empty());
    assert!(snap.fires.is_empty());
    for f in [f1, f2] {
        assert!(matches!(
            st2.work_enqueue(cron_split("s", f)).await,
            Err(dse_coord_k8s::LeaderOpError::Core(Error::Conflict))
        ));
        assert!(!st2.trigger_claim("s", f).await.unwrap());
    }
}

struct StaticSecret;

#[async_trait]
impl SecretProvider for StaticSecret {
    async fn resolve(&self, _reference: &str) -> Result<String> {
        Ok(SECRET.into())
    }
}

/// A follower's `list_active_work_items` goes over the internal RPC and returns only pending
/// and leased items, so the rebalance tick does not pull the finished history every tick.
#[tokio::test]
async fn follower_lists_only_active_work_items_over_rpc() {
    const DONE: u64 = 200;
    let k8s = FakeK8sLeaseServer::new();
    let clock = Arc::new(ManualClock::new(Utc::now()));
    let state = Arc::new(Local::new(clock.clone()));
    let lister = Arc::new(InspectorTableLister(Arc::clone(&state) as _));
    let mut nodes = Vec::new();
    let mut handles = Vec::new();
    for pod in ["pod-a", "pod-b"] {
        let cfg = K8sCoordConfig::for_local_test(pod, "leader-memory", "static");
        let client = k8s.client_for_pod(pod, &cfg.lease.namespace);
        let (node, handle) = K8sCoordNode::start_with_clock(
            cfg,
            client,
            state.clone() as _,
            lister.clone() as _,
            Arc::new(StaticSecret),
            clock.clone() as Arc<dyn WallClock>,
        )
        .await
        .unwrap();
        nodes.push(node);
        handles.push(handle);
    }
    assert!(matches!(
        nodes[0].step_election().await.unwrap(),
        ElectionStep::Leader { .. }
    ));
    assert!(matches!(
        nodes[1].step_election().await.unwrap(),
        ElectionStep::Follower { .. }
    ));
    let follower = &nodes[1];
    for id in 1..=DONE + 3 {
        follower
            .enqueue(cdc_split(id, format!("t{id}")))
            .await
            .unwrap();
    }
    let leased = follower.lease("w", DONE as usize + 1, LONG).await.unwrap();
    for l in &leased[..DONE as usize] {
        follower.complete(&l.lease).await.unwrap();
    }
    let all = follower.list_work_items(0).await.unwrap();
    assert_eq!(all.len() as u64, DONE + 3);
    let active = follower.list_active_work_items(0).await.unwrap();
    assert_eq!(active.len(), 3);
    assert_eq!(
        active
            .iter()
            .filter(|w| w.state == WorkItemState::Leased)
            .count(),
        1
    );
    assert!(active.iter().all(|w| w.state != WorkItemState::Done));
    assert_eq!(follower.list_active_work_items(2).await.unwrap().len(), 2);
    // What the leader actually ships for `active=true` (the client also filters, for
    // older leaders that ignore the flag).
    let rpc = RpcClient::new(SharedSecret::new(SECRET.into()).unwrap());
    let (wire, _): (Vec<serde_json::Value>, u64) = rpc
        .get_json(
            &format!("http://{}", handles[0].bound_addr()),
            "/internal/v1/inspect/work?limit=0&active=true",
            follower.observed_term(),
        )
        .await
        .unwrap();
    assert_eq!(wire.len(), 3, "leader shipped finished items");
    for h in handles {
        h.shutdown().await;
    }
}
