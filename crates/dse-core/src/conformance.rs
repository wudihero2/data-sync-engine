//! Each factory must return a fresh isolated backend. Advance callbacks move the
//! backend's injected clock; no wall-clock sleeping is required for expiry.
use crate::{Error, Split, SplitPayload, traits::*};
use serde_json::json;
use std::{sync::Arc, time::Duration};
// Short enough that real-clock backends (PostgreSQL) wait seconds, not tens of
// seconds, yet far above statement latency (milliseconds) so held leases stay held.
const TTL: Duration = Duration::from_secs(5);
const HALF_TTL: Duration = Duration::from_millis(2500);
// 55 percent of TTL: two steps pass the first TTL, while a heartbeat after the first keeps its
// worker alive.
const HEARTBEAT_STEP: Duration = Duration::from_millis(2750);
// The inspector suite runs many statements between electing its leader and expiring it, so its
// leader and leases get a longer TTL than the single-operation suites.
const INSPECTOR_TTL: Duration = Duration::from_secs(8);
pub async fn lease_store<T: LeaseStore>(factory: impl Fn() -> T, advance: impl Fn(Duration)) {
    let s = factory();
    let a = s.acquire("x", "a", TTL).await.unwrap().unwrap();
    assert!(s.acquire("x", "b", TTL).await.unwrap().is_none());
    advance(HALF_TTL);
    s.renew(&a, TTL).await.unwrap();
    advance(HALF_TTL);
    assert!(s.acquire("x", "b", TTL).await.unwrap().is_none());
    advance(TTL);
    let b = s.acquire("x", "b", TTL).await.unwrap().unwrap();
    assert!(b.token > a.token);
    assert!(matches!(s.renew(&a, TTL).await, Err(Error::StaleToken)));
    assert!(matches!(s.release(&a).await, Err(Error::StaleToken)));
    s.release(&b).await.unwrap();
}
pub async fn leader<T: LeaderElection>(factory: impl Fn() -> T, advance: impl Fn(Duration)) {
    let s = factory();
    let a = s.campaign("a", TTL).await.unwrap().unwrap();
    assert!(s.campaign("b", TTL).await.unwrap().is_none());
    s.renew(&a, TTL).await.unwrap();
    advance(TTL);
    let b = s.campaign("b", TTL).await.unwrap().unwrap();
    assert!(b.token > a.token);
    assert!(matches!(s.resign(&a).await, Err(Error::StaleToken)));
    s.resign(&b).await.unwrap();
}
fn split(id: u64) -> Split {
    Split {
        id,
        job_id: 1,
        table: "x".into(),
        partition: None,
        payload: SplitPayload::Holes(vec![id]),
        estimated_rows: Some(id),
    }
}
pub async fn work_queue<T: WorkQueue>(factory: impl Fn() -> T, advance: impl Fn(Duration)) {
    let s = factory();
    s.enqueue(split(1)).await.unwrap();
    s.enqueue(split(2)).await.unwrap();
    assert!(matches!(s.enqueue(split(1)).await, Err(Error::Conflict)));
    let a = s.lease("a", 1, TTL).await.unwrap().remove(0);
    assert_eq!(a.split.id, 2);
    s.renew(&a.lease, TTL).await.unwrap();
    s.complete(&a.lease).await.unwrap();
    let b = s.lease("b", 1, TTL).await.unwrap().remove(0);
    s.fail(&b.lease, true).await.unwrap();
    let c = s.lease("c", 1, TTL).await.unwrap().remove(0);
    advance(TTL);
    let d = s.lease("d", 1, TTL).await.unwrap().remove(0);
    assert!(d.lease.token > c.lease.token);
    assert!(matches!(s.complete(&c.lease).await, Err(Error::StaleToken)));
    // Terminal failure marks item Failed (never leased again), still dedups its deterministic id,
    // and can be explicitly rerun into a new attempt.
    s.fail_with_reason(&d.lease, false, Some("bad schema"))
        .await
        .unwrap();
    assert!(s.lease("e", 10, TTL).await.unwrap().is_empty());
    assert!(matches!(s.enqueue(split(1)).await, Err(Error::Conflict)));
    assert!(matches!(s.rerun(2).await, Err(Error::Conflict)));
    assert!(matches!(s.rerun(9_999).await, Err(Error::NotFound)));
    s.rerun(1).await.unwrap();
    assert!(matches!(s.enqueue(split(1)).await, Err(Error::Conflict)));
    assert!(matches!(s.rerun(1).await, Err(Error::Conflict)));
    let e = s.lease("e", 10, TTL).await.unwrap().remove(0);
    assert_eq!(e.split.id, 1);
    assert!(e.lease.token > d.lease.token);
    s.complete(&e.lease).await.unwrap();
    assert!(s.lease("f", 10, TTL).await.unwrap().is_empty());
    assert!(matches!(s.rerun(1).await, Err(Error::Conflict)));
    work_queue_renew_many(&factory(), &advance).await;
    work_queue_item_state(&factory(), &advance).await;
}
/// `item_state` / `cancel_pending` (the scheduler's `overlap_policy` probes): a keyed state
/// lookup, and a cancel that only ever touches a pending item, never a running or finished one.
/// Ids are large so their `estimated_rows` lease first even on a shared backend.
async fn work_queue_item_state<T: WorkQueue>(s: &T, advance: &impl Fn(Duration)) {
    let (a, b, c) = (1_000_001, 1_000_002, 1_000_003);
    s.enqueue(split(a)).await.unwrap();
    s.enqueue(split(b)).await.unwrap();
    assert_eq!(s.item_state(999_999_999).await.unwrap(), None);
    assert!(!s.cancel_pending(999_999_999, "absent").await.unwrap());
    let run = s.lease("w", 1, TTL).await.unwrap().remove(0);
    assert_eq!(run.split.id, b);
    assert_eq!(s.item_state(b).await.unwrap(), Some(WorkItemState::Leased));
    assert_eq!(s.item_state(a).await.unwrap(), Some(WorkItemState::Pending));
    assert!(!s.cancel_pending(b, "running").await.unwrap());
    assert_eq!(s.item_state(b).await.unwrap(), Some(WorkItemState::Leased));
    assert!(s.cancel_pending(a, "superseded").await.unwrap());
    assert!(!s.cancel_pending(a, "again").await.unwrap());
    assert_eq!(s.item_state(a).await.unwrap(), Some(WorkItemState::Failed));
    s.complete(&run.lease).await.unwrap();
    assert_eq!(s.item_state(b).await.unwrap(), Some(WorkItemState::Done));
    assert!(!s.cancel_pending(b, "done").await.unwrap());
    // An expired lease makes the item pending again, so it can be cancelled.
    s.enqueue(split(c)).await.unwrap();
    let stale = s.lease("w", 1, TTL).await.unwrap().remove(0);
    assert_eq!(stale.split.id, c);
    advance(TTL);
    assert_eq!(s.item_state(c).await.unwrap(), Some(WorkItemState::Pending));
    assert!(s.cancel_pending(c, "superseded").await.unwrap());
    assert_eq!(s.item_state(c).await.unwrap(), Some(WorkItemState::Failed));
    assert!(
        s.lease("w", 10, TTL)
            .await
            .unwrap()
            .iter()
            .all(|l| ![a, b, c].contains(&l.split.id))
    );
}
/// `renew_many` must give each lease the outcome `renew` would: live ones renewed, expired,
/// stolen, forged-token, foreign-owner and completed ones `StaleToken`, in input order.
async fn work_queue_renew_many<T: WorkQueue>(s: &T, advance: &impl Fn(Duration)) {
    for id in 10..16 {
        s.enqueue(split(id)).await.unwrap();
    }
    let got = s.lease("w", 6, TTL).await.unwrap();
    assert_eq!(got.len(), 6);
    let mut l: Vec<Lease> = got.into_iter().map(|g| g.lease).collect();
    assert!(s.renew_many(&[], TTL).await.is_empty());
    let all = s.renew_many(&l, TTL).await;
    assert_eq!(all.len(), 6);
    assert!(all.iter().all(Result::is_ok), "{all:?}");
    // Completed, forged token, foreign owner, duplicate of a live lease.
    s.complete(&l[0]).await.unwrap();
    let mut forged = l[1].clone();
    forged.token += 1000;
    let mut foreign = l[2].clone();
    foreign.owner = "other".into();
    let batch = vec![
        l[0].clone(),
        forged.clone(),
        foreign.clone(),
        l[3].clone(),
        l[3].clone(),
        l[4].clone(),
    ];
    let out = s.renew_many(&batch, TTL).await;
    for (i, (r, lease)) in out.iter().zip(&batch).enumerate() {
        let single = s.renew(lease, TTL).await;
        assert_eq!(r.is_ok(), single.is_ok(), "entry {i}: {r:?} vs {single:?}");
    }
    assert!(matches!(out[0], Err(Error::StaleToken)));
    assert!(matches!(out[1], Err(Error::StaleToken)));
    assert!(matches!(out[2], Err(Error::StaleToken)));
    assert!(out[3].is_ok() && out[4].is_ok() && out[5].is_ok());
    // Expired then stolen: the old holder is fenced, the new holder renews.
    advance(TTL);
    let stolen = s.lease("thief", 6, TTL).await.unwrap();
    assert!(!stolen.is_empty());
    let fresh: Vec<Lease> = stolen.into_iter().map(|g| g.lease).collect();
    let mixed: Vec<Lease> = l.drain(1..).chain(fresh.iter().cloned()).collect();
    let out = s.renew_many(&mixed, TTL).await;
    for (r, lease) in out.iter().zip(&mixed) {
        let is_old = lease.owner == "w";
        if is_old {
            assert!(matches!(r, Err(Error::StaleToken)), "{lease:?}: {r:?}");
        } else {
            assert!(r.is_ok(), "{lease:?}: {r:?}");
        }
    }
}
pub async fn trigger_dedup<T: TriggerDedup + 'static>(factory: impl Fn() -> T) {
    let s = Arc::new(factory());
    let mut tasks = tokio::task::JoinSet::new();
    for _ in 0..50 {
        let s = s.clone();
        tasks.spawn(async move {
            s.claim("daily", chrono::DateTime::UNIX_EPOCH)
                .await
                .unwrap()
        });
    }
    let mut wins = 0;
    while let Some(r) = tasks.join_next().await {
        wins += usize::from(r.unwrap());
    }
    assert_eq!(wins, 1);
}
pub async fn concurrency_limiter<T: ConcurrencyLimiter + 'static>(
    factory: impl Fn() -> T,
    advance: impl Fn(Duration),
) {
    let s = Arc::new(factory());
    let mut tasks = tokio::task::JoinSet::new();
    for n in 0..100 {
        let s = s.clone();
        // A queued contender can legitimately acquire a second-generation
        // slot if the first lease expires during this 100-way race. Keep
        // the initial grants alive until we can check them together.
        tasks.spawn(async move {
            s.acquire("oracle", &n.to_string(), 3, Duration::from_secs(120))
                .await
                .unwrap()
        });
    }
    let mut held = Vec::new();
    while let Some(r) = tasks.join_next().await {
        if let Some(l) = r.unwrap() {
            held.push(l);
        }
    }
    assert_eq!(held.len(), 3);
    // Verify that all three are still valid, then exercise the original
    // short expiration interval and stale-release check.
    for lease in &held {
        s.renew(lease, TTL).await.unwrap();
    }
    advance(TTL);
    let next = s.acquire("oracle", "new", 3, TTL).await.unwrap().unwrap();
    assert!(next.token > held.iter().map(|l| l.token).max().unwrap());
    assert!(matches!(s.release(&held[0]).await, Err(Error::StaleToken)));
    s.release(&next).await.unwrap();
}
pub async fn state_store_strict<T: StateStore>(factory: impl Fn() -> T) {
    let s = factory();
    let a = Checkpoint {
        table: "a".into(),
        token: 2,
        state: json!(1),
    };
    s.save_batch(std::slice::from_ref(&a)).await.unwrap();
    let b = Checkpoint {
        table: "b".into(),
        token: 1,
        state: json!(2),
    };
    let stale = Checkpoint {
        token: 1,
        ..a.clone()
    };
    assert!(matches!(
        s.save_batch(&[b.clone(), stale]).await,
        Err(Error::StaleToken)
    ));
    assert!(s.load("b").await.unwrap().is_none());
    s.save_batch(&[b]).await.unwrap();
    assert_eq!(s.load("a").await.unwrap(), Some(a));
}
pub async fn config_store<T: ConfigStore + 'static>(factory: impl Fn() -> T) {
    let s = Arc::new(factory());
    let a = s.put("x", None, json!(1)).await.unwrap();
    let version = s.config_version().await.unwrap();
    assert!(matches!(
        s.put("x", None, json!(2)).await,
        Err(Error::Conflict)
    ));
    assert_eq!(s.config_version().await.unwrap(), version);
    let watch = s.watch(version, Duration::from_millis(1));
    tokio::pin!(watch);
    assert!(
        tokio::time::timeout(Duration::from_millis(2), &mut watch)
            .await
            .is_err()
    );
    let b = s.put("x", Some(a.version), json!(3)).await.unwrap();
    assert!(b.version > a.version);
    assert!(
        tokio::time::timeout(Duration::from_secs(1), watch)
            .await
            .unwrap()
            .unwrap()
            > version
    );
    assert_eq!(s.get("x").await.unwrap(), Some(b));
    config_store_progress_keys(&*s).await;
}

/// Scheduler progress keys (`PROGRESS_KEY_PREFIX`) are ordinary durable CAS entries that leave
/// the global `config_version` alone, so frequent progress writes never make workers reload
/// their config caches; ordinary keys still bump it.
async fn config_store_progress_keys<S: ConfigStore + ?Sized>(s: &S) {
    let key = format!("{PROGRESS_KEY_PREFIX}conformance");
    let before = s.config_version().await.unwrap();
    let p1 = s.put(&key, None, json!({"through": 1})).await.unwrap();
    let p2 = s
        .put(&key, Some(p1.version), json!({"through": 2}))
        .await
        .unwrap();
    assert!(p2.version > p1.version);
    assert!(matches!(
        s.put(&key, Some(p1.version), json!({"through": 3})).await,
        Err(Error::Conflict)
    ));
    assert!(matches!(
        s.put(&key, None, json!({"through": 3})).await,
        Err(Error::Conflict)
    ));
    assert_eq!(s.get(&key).await.unwrap(), Some(p2.clone()));
    assert_eq!(
        s.get_many(std::slice::from_ref(&key)).await.unwrap(),
        vec![Some(p2)]
    );
    assert_eq!(
        s.config_version().await.unwrap(),
        before,
        "progress must not bump"
    );
    let dq_key = format!("{DQ_RESULT_KEY_PREFIX}conformance");
    s.put(&dq_key, None, json!({"reports": []})).await.unwrap();
    assert_eq!(
        s.config_version().await.unwrap(),
        before,
        "dq results must not bump"
    );
    let req_key = format!("{}conformance", crate::traits::TABLE_REQUEST_KEY_PREFIX);
    s.put(&req_key, None, json!({"status": "submitted"}))
        .await
        .unwrap();
    assert_eq!(
        s.config_version().await.unwrap(),
        before,
        "table requests must not bump"
    );
    let cancel_key = format!("{JOB_CANCEL_KEY_PREFIX}4242");
    let c1 = s
        .put(&cancel_key, None, json!({"state": "requested"}))
        .await
        .unwrap();
    s.put(&cancel_key, Some(c1.version), json!({"state": "applied"}))
        .await
        .unwrap();
    assert_eq!(
        s.get_many(std::slice::from_ref(&cancel_key)).await.unwrap()[0]
            .as_ref()
            .map(|e| e.value["state"].clone()),
        Some(json!("applied"))
    );
    assert_eq!(
        s.config_version().await.unwrap(),
        before,
        "job cancel records must not bump"
    );
    s.put("conformance-ordinary", None, json!(1)).await.unwrap();
    assert!(s.config_version().await.unwrap() > before);
}

/// Common read-fencing and incremental persistence contract; additionally runs
/// the strict suite for implementations advertising transactional guarantees.
pub async fn state_store<T: StateStore>(factory: impl Fn() -> T) {
    let s = factory();
    let a = Checkpoint {
        table: "common_a".into(),
        token: 9,
        state: json!(9),
    };
    let report = s.save_batch_report(std::slice::from_ref(&a)).await;
    assert_eq!(report.len(), 1);
    assert_eq!(report[0].table, a.table);
    assert!(report[0].result.is_ok());
    let stale = Checkpoint {
        token: 1,
        state: json!(1),
        ..a.clone()
    };
    let report = s.save_batch_report(&[stale]).await;
    assert!(report[0].result.is_ok() || matches!(report[0].result, Err(Error::StaleToken)));
    assert_eq!(s.load(&a.table).await.unwrap(), Some(a.clone()));
    let b = Checkpoint {
        table: "common_b".into(),
        token: 1,
        state: json!(2),
    };
    assert!(s.save_batch_report(&[b]).await[0].result.is_ok());
    assert_eq!(s.load(&a.table).await.unwrap(), Some(a));
    let guarantees = s.guarantees();
    if guarantees.atomic_batch && guarantees.reject_stale_writes {
        state_store_strict(factory).await;
    }
}

/// Conformance suite for [`WorkerRegistry`]: register, heartbeat renewal, TTL expiry,
/// re-registration, and graceful deregistration.
pub async fn worker_registry<T: WorkerRegistry>(
    factory: impl Fn() -> T,
    advance: impl Fn(Duration),
) {
    let reg = factory();
    let w1 = WorkerInfo {
        id: "worker-1".into(),
        host: "pod-1.local".into(),
        version: "0.1.0".into(),
        capabilities: vec!["cdc".into(), "snapshot".into()],
    };
    let w2 = WorkerInfo {
        id: "worker-2".into(),
        host: "pod-2.local".into(),
        version: "0.1.0".into(),
        capabilities: vec!["dq".into()],
    };

    // Zero TTL rejected
    assert!(matches!(
        reg.register(&w1, Duration::ZERO).await,
        Err(Error::InvalidInput(_))
    ));
    assert!(matches!(
        reg.heartbeat("worker-1", Duration::ZERO).await,
        Err(Error::InvalidInput(_))
    ));
    // Unknown worker heartbeat -> NotFound
    assert!(matches!(
        reg.heartbeat("missing", TTL).await,
        Err(Error::NotFound)
    ));

    // Register both workers
    reg.register(&w1, TTL).await.unwrap();
    reg.register(&w2, TTL).await.unwrap();
    let list = reg.list_workers().await.unwrap();
    assert_eq!(list.len(), 2);
    assert_eq!(list[0].info, w1);
    assert_eq!(list[1].info, w2);
    assert!(list[0].expires_at > list[0].heartbeat_at);

    // Advance half TTL and heartbeat w1 only; then advance past w2's original TTL
    advance(HEARTBEAT_STEP);
    reg.heartbeat(&w1.id, TTL).await.unwrap();
    advance(HEARTBEAT_STEP);

    let alive = reg.list_workers().await.unwrap();
    assert_eq!(alive.len(), 1);
    assert_eq!(alive[0].info.id, w1.id);
    // Expired worker cannot heartbeat without re-registering
    assert!(matches!(
        reg.heartbeat(&w2.id, TTL).await,
        Err(Error::NotFound)
    ));

    // Re-registering w2 brings it back; deregistering w1 removes it immediately (and is idempotent)
    reg.register(&w2, TTL).await.unwrap();
    reg.deregister(&w1.id).await.unwrap();
    reg.deregister(&w1.id).await.unwrap();
    let final_list = reg.list_workers().await.unwrap();
    assert_eq!(final_list.len(), 1);
    assert_eq!(final_list[0].info.id, w2.id);
    reg.deregister(&w2.id).await.unwrap();
    assert!(reg.list_workers().await.unwrap().is_empty());
}

/// Conformance suite for [`RuntimeInspector`] paired with a [`StateStore`] on the same backend.
///
/// `ensure_leader` is called first with a handle to the coordinator and the leader `TTL` so
/// backends that require an active leader before serving queue/lease operations (such as
/// Kubernetes leader-memory mode) can elect or await a leader before the suite inspects and
/// mutates runtime state. Backends whose queues work without a leader (local, PG) can pass
/// `|c, ttl| async move { c.campaign("leader-1", ttl).await.unwrap().unwrap() }`.
pub async fn runtime_inspector<T, S, F, Fut>(
    coord_factory: impl Fn() -> T,
    state_factory: impl Fn() -> S,
    ensure_leader: F,
    advance: impl Fn(Duration),
) where
    T: Clone + LeaseStore + LeaderElection + WorkQueue + WorkerRegistry + RuntimeInspector,
    S: StateStore,
    F: FnOnce(T, Duration) -> Fut,
    Fut: std::future::Future<Output = Lease>,
{
    const WORKER_TTL: Duration = Duration::from_secs(1);

    let coord = coord_factory();
    let state = state_factory();

    // 0. Elect / wait for an active leader before touching WorkQueue or LeaseStore
    let leader_l = ensure_leader(coord.clone(), INSPECTOR_TTL).await;
    let cur_leader = RuntimeInspector::current_leader(&coord)
        .await
        .unwrap()
        .expect("active leader must be visible");
    assert_eq!(cur_leader.owner, leader_l.owner);
    assert_eq!(cur_leader.token, leader_l.token);
    assert!(cur_leader.active);

    // Initially empty runtime collections
    assert!(
        RuntimeInspector::list_work_items(&coord, 100)
            .await
            .unwrap()
            .is_empty()
    );
    assert!(
        RuntimeInspector::list_workers(&coord)
            .await
            .unwrap()
            .is_empty()
    );
    assert!(
        RuntimeInspector::list_checkpoint_tables(&coord)
            .await
            .unwrap()
            .is_empty()
    );

    // 1. Work items: pending -> leased -> done
    let s1 = split(10);
    let s2 = split(20);
    coord.enqueue(s1.clone()).await.unwrap();
    coord.enqueue(s2.clone()).await.unwrap();
    let pending = RuntimeInspector::list_work_items(&coord, 100)
        .await
        .unwrap();
    assert_eq!(pending.len(), 2);
    assert!(pending.iter().all(|w| w.state == WorkItemState::Pending));

    // Highest est_rows (id=20) is leased first
    let leased = coord.lease("reader-a", 1, INSPECTOR_TTL).await.unwrap();
    assert_eq!(leased.len(), 1);
    assert_eq!(leased[0].split.id, 20);
    let after_lease = RuntimeInspector::list_work_items(&coord, 100)
        .await
        .unwrap();
    let w20 = after_lease.iter().find(|w| w.split.id == 20).unwrap();
    assert_eq!(w20.state, WorkItemState::Leased);
    assert_eq!(w20.owner.as_deref(), Some("reader-a"));
    assert_eq!(w20.token, Some(leased[0].lease.token));
    assert!(w20.expires_at.is_some());

    coord.complete(&leased[0].lease).await.unwrap();
    let after_done = RuntimeInspector::list_work_items(&coord, 100)
        .await
        .unwrap();
    let w20_done = after_done.iter().find(|w| w.split.id == 20).unwrap();
    assert_eq!(w20_done.state, WorkItemState::Done);
    assert!(w20_done.owner.is_none());
    assert!(w20_done.failure_reason.is_none());

    // 1b. Terminal failure -> Failed with reason, excluded from active list, then explicit rerun
    let leased_s1 = coord.lease("reader-b", 1, INSPECTOR_TTL).await.unwrap();
    assert_eq!(leased_s1.len(), 1);
    assert_eq!(leased_s1[0].split.id, 10);
    coord
        .fail_with_reason(&leased_s1[0].lease, false, Some("invalid column"))
        .await
        .unwrap();
    let after_fail = RuntimeInspector::list_work_items(&coord, 100)
        .await
        .unwrap();
    let w10_fail = after_fail.iter().find(|w| w.split.id == 10).unwrap();
    assert_eq!(w10_fail.state, WorkItemState::Failed);
    assert_eq!(w10_fail.failure_reason.as_deref(), Some("invalid column"));
    assert!(w10_fail.owner.is_none());
    assert!(
        RuntimeInspector::list_active_work_items(&coord, 100)
            .await
            .unwrap()
            .is_empty(),
        "both Done and Failed items must be excluded from list_active_work_items"
    );
    coord.rerun(10).await.unwrap();
    let after_rerun = RuntimeInspector::list_active_work_items(&coord, 100)
        .await
        .unwrap();
    assert_eq!(after_rerun.len(), 1);
    assert_eq!(after_rerun[0].split.id, 10);
    assert_eq!(after_rerun[0].state, WorkItemState::Pending);
    assert!(after_rerun[0].failure_reason.is_none());

    // 2. Leases via LeaseStore + RuntimeInspector::list_leases
    let enum_l = LeaseStore::acquire(&coord, "enum:t1", "worker-x", INSPECTOR_TTL)
        .await
        .unwrap()
        .unwrap();
    let leases = RuntimeInspector::list_leases(&coord, 100).await.unwrap();
    let found_enum = leases
        .iter()
        .find(|l| l.key == enum_l.key)
        .expect("enumerator lease must appear in list_leases");
    assert_eq!(found_enum.owner, "worker-x");
    assert_eq!(found_enum.token, enum_l.token);
    assert!(found_enum.active);

    // 3. Workers via WorkerRegistry + RuntimeInspector::list_workers
    let worker = WorkerInfo {
        id: "worker-x".into(),
        host: "host-x".into(),
        version: "0.2.0".into(),
        capabilities: vec!["cdc".into()],
    };
    coord.register(&worker, WORKER_TTL).await.unwrap();
    let workers = RuntimeInspector::list_workers(&coord).await.unwrap();
    assert_eq!(workers.len(), 1);
    assert_eq!(workers[0].info, worker);

    // 4. Checkpoint tables via StateStore + RuntimeInspector::list_checkpoint_tables
    state
        .save_batch(&[
            Checkpoint {
                table: "tbl_b".into(),
                token: enum_l.token,
                state: json!({"hw": 10}),
            },
            Checkpoint {
                table: "tbl_a".into(),
                token: enum_l.token,
                state: json!({"hw": 20}),
            },
        ])
        .await
        .unwrap();
    let cp_tables = RuntimeInspector::list_checkpoint_tables(&coord)
        .await
        .unwrap();
    assert_eq!(cp_tables, vec!["tbl_a".to_string(), "tbl_b".to_string()]);

    // 5. Worker expires after WORKER_TTL while leader is still active
    advance(WORKER_TTL);
    assert!(
        RuntimeInspector::list_workers(&coord)
            .await
            .unwrap()
            .is_empty()
    );
    assert!(
        RuntimeInspector::current_leader(&coord)
            .await
            .unwrap()
            .is_some()
    );

    // 6. Leader expires after remaining INSPECTOR_TTL
    advance(INSPECTOR_TTL);
    assert!(
        RuntimeInspector::current_leader(&coord)
            .await
            .unwrap()
            .is_none()
    );
}

// ---------------------------------------------------------------------------
// Console stores (metaStore / auditStore). Times use the wall clock because some
// backends compare expiry with their own clock; whole milliseconds keep the
// round-trip exact on every backend.
// ---------------------------------------------------------------------------
use crate::console::*;
use chrono::{DateTime, TimeZone, Utc};

fn ms_now(offset_secs: i64) -> DateTime<Utc> {
    let ms = Utc::now().timestamp_millis() + offset_secs * 1000;
    Utc.timestamp_millis_opt(ms)
        .single()
        .expect("valid timestamp")
}

fn fixed(n: u64) -> DateTime<Utc> {
    Utc.timestamp_millis_opt(1_780_000_000_123 + n as i64 * 1000)
        .single()
        .expect("valid timestamp")
}

fn audit_entry(n: u64) -> AuditEntry {
    AuditEntry {
        id: 0,
        timestamp: fixed(n),
        actor: format!("actor{n}"),
        role: if n.is_multiple_of(2) {
            Role::Admin
        } else {
            Role::Operator
        },
        action: format!("action{n}"),
        target: format!("target{n}"),
        before: n.is_multiple_of(2).then(|| json!({"n": n, "s": "前"})),
        after: Some(json!({"n": n + 1})),
        result: "ok".into(),
        emergency: n.is_multiple_of(3),
        reason: (n % 2 == 1).then(|| format!("reason {n}")),
    }
}

fn assert_audit_eq(got: &AuditEntry, want: &AuditEntry) {
    assert_eq!(got.timestamp, want.timestamp);
    assert_eq!(got.actor, want.actor);
    assert_eq!(got.role, want.role);
    assert_eq!(got.action, want.action);
    assert_eq!(got.target, want.target);
    assert_eq!(got.before, want.before);
    assert_eq!(got.after, want.after);
    assert_eq!(got.result, want.result);
    assert_eq!(got.emergency, want.emergency);
    assert_eq!(got.reason, want.reason);
}

/// Append-only audit: increasing ids, newest-first listing, limits, concurrent appends.
pub async fn audit_store<T: AuditStore + 'static>(factory: impl Fn() -> T) {
    let s = Arc::new(factory());
    assert_eq!(s.count().await.unwrap(), 0);
    assert!(s.list(0).await.unwrap().is_empty());
    let mut ids = Vec::new();
    for n in 1..=3 {
        ids.push(s.append(audit_entry(n)).await.unwrap());
    }
    assert!(ids.windows(2).all(|w| w[0] < w[1]), "ids increase: {ids:?}");
    assert_eq!(s.count().await.unwrap(), 3);
    let all = s.list(0).await.unwrap();
    assert_eq!(all.iter().map(|e| e.id).collect::<Vec<_>>(), {
        let mut r = ids.clone();
        r.reverse();
        r
    });
    for (e, n) in all.iter().zip([3, 2, 1]) {
        assert_audit_eq(e, &audit_entry(n));
    }
    let two = s.list(2).await.unwrap();
    assert_eq!(two.len(), 2);
    assert_eq!(two[0].id, ids[2]);
    let mut tasks = tokio::task::JoinSet::new();
    for n in 10..30 {
        let s = s.clone();
        tasks.spawn(async move { s.append(audit_entry(n)).await.unwrap() });
    }
    let mut new_ids = std::collections::BTreeSet::new();
    while let Some(id) = tasks.join_next().await {
        assert!(new_ids.insert(id.unwrap()), "audit ids are unique");
    }
    assert_eq!(new_ids.len(), 20);
    assert!(new_ids.iter().all(|id| *id > ids[2]));
    assert_eq!(s.count().await.unwrap(), 23);
    assert_eq!(s.list(0).await.unwrap().len(), 23);
}

fn session(hash: &str, user: &str, offset_secs: i64) -> SessionRecord {
    SessionRecord {
        token_hash: hash.into(),
        username: user.into(),
        csrf_token: format!("csrf-{hash}"),
        expires_at: ms_now(offset_secs),
    }
}

fn assert_session_eq(got: Option<SessionRecord>, want: &SessionRecord) {
    let got = got.expect("session exists");
    assert_eq!(got.token_hash, want.token_hash);
    assert_eq!(got.username, want.username);
    assert_eq!(got.csrf_token, want.csrf_token);
    assert_eq!(got.expires_at, want.expires_at);
}

/// Sessions: upsert, expiry hiding, delete, delete-for-user, bounded and concurrent prune.
pub async fn session_store<T: SessionStore + 'static>(factory: impl Fn() -> T) {
    let s = Arc::new(factory());
    let a = session("ha", "alice", 3600);
    s.put(a.clone()).await.unwrap();
    assert_session_eq(s.get("ha").await.unwrap(), &a);
    assert!(s.get("nope").await.unwrap().is_none());
    let a2 = SessionRecord {
        csrf_token: "rotated".into(),
        ..a.clone()
    };
    s.put(a2.clone()).await.unwrap();
    assert_session_eq(s.get("ha").await.unwrap(), &a2);
    s.put(session("hx", "alice", -3600)).await.unwrap();
    assert!(s.get("hx").await.unwrap().is_none(), "expired is hidden");
    s.delete("ha").await.unwrap();
    s.delete("ha").await.unwrap();
    assert!(s.get("ha").await.unwrap().is_none());
    for (h, u) in [("b1", "bob"), ("b2", "bob"), ("c1", "carol")] {
        s.put(session(h, u, 3600)).await.unwrap();
    }
    s.delete_for_user("bob").await.unwrap();
    assert!(s.get("b1").await.unwrap().is_none());
    assert!(s.get("b2").await.unwrap().is_none());
    assert!(s.get("c1").await.unwrap().is_some());
    // A get may already have removed "hx"; drain it so the counts below are exact.
    while s.prune_expired(100).await.unwrap() > 0 {}
    for n in 0..4 {
        s.put(session(&format!("e{n}"), "eve", -60 - n))
            .await
            .unwrap();
    }
    assert_eq!(s.prune_expired(0).await.unwrap(), 0);
    assert_eq!(s.prune_expired(2).await.unwrap(), 2);
    assert_eq!(s.prune_expired(100).await.unwrap(), 2);
    assert_eq!(s.prune_expired(100).await.unwrap(), 0);
    assert!(
        s.get("c1").await.unwrap().is_some(),
        "live sessions survive"
    );
    for n in 0..40 {
        s.put(session(&format!("p{n}"), "pat", -120)).await.unwrap();
    }
    let mut tasks = tokio::task::JoinSet::new();
    for _ in 0..4 {
        let s = s.clone();
        tasks.spawn(async move {
            let mut total = 0;
            loop {
                let n = s.prune_expired(7).await.unwrap();
                if n == 0 {
                    return total;
                }
                total += n;
            }
        });
    }
    let mut pruned = 0;
    while let Some(n) = tasks.join_next().await {
        pruned += n.unwrap();
    }
    assert_eq!(pruned, 40, "concurrent pruners delete each session once");
}

fn token(hash: &str, owner: &str) -> ApiTokenRecord {
    ApiTokenRecord {
        id: 0,
        name: format!("name-{hash}"),
        token_hash: hash.into(),
        owner_user: owner.into(),
        role: Role::Operator,
        created_by: "admin".into(),
        created_at: fixed(0),
        expires_at: fixed(86_400),
        last_used_at: None,
        revoked_at: None,
    }
}

fn assert_token_eq(got: &ApiTokenRecord, want: &ApiTokenRecord) {
    assert_eq!(got.id, want.id);
    assert_eq!(got.name, want.name);
    assert_eq!(got.token_hash, want.token_hash);
    assert_eq!(got.owner_user, want.owner_user);
    assert_eq!(got.role, want.role);
    assert_eq!(got.created_by, want.created_by);
    assert_eq!(got.created_at, want.created_at);
    assert_eq!(got.expires_at, want.expires_at);
    assert_eq!(got.last_used_at, want.last_used_at);
    assert_eq!(got.revoked_at, want.revoked_at);
}

/// API tokens: id assignment, lookups, last-used, idempotent revoke, newest-first list.
pub async fn api_token_store<T: ApiTokenStore + 'static>(factory: impl Fn() -> T) {
    let s = factory();
    assert!(s.list().await.unwrap().is_empty());
    let a = s.insert(token("hash-a", "alice")).await.unwrap();
    let b = s.insert(token("hash-b", "bob")).await.unwrap();
    assert!(a.id > 0 && b.id > a.id);
    let want_a = ApiTokenRecord {
        id: a.id,
        ..token("hash-a", "alice")
    };
    assert_token_eq(&a, &want_a);
    assert_token_eq(&s.get_by_id(a.id).await.unwrap().unwrap(), &want_a);
    assert_token_eq(&s.get_by_hash("hash-a").await.unwrap().unwrap(), &want_a);
    assert!(s.get_by_id(b.id + 100).await.unwrap().is_none());
    assert!(s.get_by_hash("missing").await.unwrap().is_none());
    assert_eq!(
        s.list()
            .await
            .unwrap()
            .iter()
            .map(|r| r.id)
            .collect::<Vec<_>>(),
        vec![b.id, a.id]
    );
    let used = fixed(5);
    s.touch_last_used(a.id, used).await.unwrap();
    s.touch_last_used(b.id + 100, used).await.unwrap();
    assert_eq!(
        s.get_by_id(a.id).await.unwrap().unwrap().last_used_at,
        Some(used)
    );
    let first = fixed(10);
    let r = s.revoke(a.id, first).await.unwrap();
    assert_eq!(r.revoked_at, Some(first));
    let r = s.revoke(a.id, fixed(20)).await.unwrap();
    assert_eq!(r.revoked_at, Some(first), "revoke keeps the first time");
    assert_eq!(
        s.get_by_hash("hash-a").await.unwrap().unwrap().revoked_at,
        Some(first)
    );
    assert!(matches!(
        s.revoke(b.id + 100, first).await,
        Err(Error::NotFound)
    ));
    assert!(
        s.get_by_id(b.id)
            .await
            .unwrap()
            .unwrap()
            .revoked_at
            .is_none(),
        "other tokens are untouched"
    );
}

fn approval(n: u64) -> ApprovalRequest {
    ApprovalRequest {
        id: 0,
        action: [
            DangerousAction::DataInit,
            DangerousAction::Replay,
            DangerousAction::Purge,
        ][(n % 3) as usize],
        target_table: format!("S.T{n}"),
        params: json!({"n": n, "nested": {"k": [1, 2]}}),
        reason: format!("reason {n}"),
        requested_by: "alice".into(),
        requested_at: fixed(n),
        status: ApprovalStatus::Pending,
        decided_by: None,
        decided_at: None,
        decision_note: None,
        emergency: false,
        execution_stub: None,
    }
}

/// Approvals: insert ids, pages, pending count, compare-and-set transitions under contention.
pub async fn approval_store<T: ApprovalStore + 'static>(factory: impl Fn() -> T) {
    let s = Arc::new(factory());
    assert!(s.list().await.unwrap().is_empty());
    assert_eq!(s.pending_count().await.unwrap(), 0);
    let mut ids = Vec::new();
    for n in 1..=3 {
        let r = s.insert(approval(n)).await.unwrap();
        assert_eq!(r.target_table, format!("S.T{n}"));
        ids.push(r.id);
    }
    assert!(ids.windows(2).all(|w| w[0] < w[1]), "ids increase: {ids:?}");
    let got = s.get(ids[0]).await.unwrap().unwrap();
    let want = approval(1);
    assert_eq!(got.action, want.action);
    assert_eq!(got.params, want.params);
    assert_eq!(got.reason, want.reason);
    assert_eq!(got.requested_by, want.requested_by);
    assert_eq!(got.requested_at, want.requested_at);
    assert_eq!(got.status, ApprovalStatus::Pending);
    assert!(s.get(ids[2] + 100).await.unwrap().is_none());
    let ids_of = |v: Vec<ApprovalRequest>| v.into_iter().map(|r| r.id).collect::<Vec<_>>();
    assert_eq!(
        ids_of(s.list().await.unwrap()),
        vec![ids[2], ids[1], ids[0]]
    );
    assert_eq!(
        ids_of(s.list_page(None, 2).await.unwrap()),
        vec![ids[2], ids[1]]
    );
    assert_eq!(
        ids_of(s.list_page(Some(ids[1]), 10).await.unwrap()),
        vec![ids[0]]
    );
    assert_eq!(s.pending_count().await.unwrap(), 3);
    let decided = ApprovalRequest {
        status: ApprovalStatus::ApprovedExecuted,
        decided_by: Some("bob".into()),
        decided_at: Some(fixed(30)),
        decision_note: Some("ok".into()),
        execution_stub: Some("job-1".into()),
        ..got.clone()
    };
    let r = s
        .transition(ids[0], ApprovalStatus::Pending, decided.clone())
        .await
        .unwrap();
    assert_eq!(r.status, ApprovalStatus::ApprovedExecuted);
    assert_eq!(r.decided_by.as_deref(), Some("bob"));
    assert_eq!(r.decided_at, decided.decided_at);
    assert_eq!(r.decision_note.as_deref(), Some("ok"));
    assert_eq!(r.execution_stub.as_deref(), Some("job-1"));
    assert_eq!(
        s.get(ids[0]).await.unwrap().unwrap().status,
        ApprovalStatus::ApprovedExecuted
    );
    assert_eq!(s.pending_count().await.unwrap(), 2);
    assert!(matches!(
        s.transition(ids[0], ApprovalStatus::Pending, decided.clone())
            .await,
        Err(Error::Conflict)
    ));
    assert!(matches!(
        s.transition(ids[2] + 100, ApprovalStatus::Pending, decided)
            .await,
        Err(Error::NotFound)
    ));
    let base = s.get(ids[1]).await.unwrap().unwrap();
    let mut tasks = tokio::task::JoinSet::new();
    for n in 0..8 {
        let s = s.clone();
        let upd = ApprovalRequest {
            status: ApprovalStatus::Rejected,
            decided_by: Some(format!("approver{n}")),
            ..base.clone()
        };
        tasks.spawn(async move { s.transition(upd.id, ApprovalStatus::Pending, upd).await });
    }
    let (mut ok, mut conflict) = (0, 0);
    while let Some(r) = tasks.join_next().await {
        match r.unwrap() {
            Ok(_) => ok += 1,
            Err(Error::Conflict) => conflict += 1,
            Err(e) => panic!("unexpected {e}"),
        }
    }
    assert_eq!((ok, conflict), (1, 7), "exactly one transition wins");
    assert_eq!(s.pending_count().await.unwrap(), 1);
}
