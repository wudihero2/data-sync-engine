//! Each factory must return a fresh isolated backend. Advance callbacks move the
//! backend's injected clock; no wall-clock sleeping is required for expiry.
use crate::{Error, Split, SplitPayload, traits::*};
use serde_json::json;
use std::{sync::Arc, time::Duration};
const TTL: Duration = Duration::from_secs(10);
pub async fn lease_store<T: LeaseStore>(factory: impl Fn() -> T, advance: impl Fn(Duration)) {
    let s = factory();
    let a = s.acquire("x", "a", TTL).await.unwrap().unwrap();
    assert!(s.acquire("x", "b", TTL).await.unwrap().is_none());
    advance(Duration::from_secs(5));
    s.renew(&a, TTL).await.unwrap();
    advance(Duration::from_secs(5));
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
    s.fail(&d.lease, false).await.unwrap();
    assert!(s.lease("e", 10, TTL).await.unwrap().is_empty());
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
        tasks.spawn(async move { s.acquire("oracle", &n.to_string(), 3, TTL).await.unwrap() });
    }
    let mut held = Vec::new();
    while let Some(r) = tasks.join_next().await {
        if let Some(l) = r.unwrap() {
            held.push(l);
        }
    }
    assert_eq!(held.len(), 3);
    s.renew(&held[0], TTL).await.unwrap();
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
    advance(Duration::from_secs(6));
    reg.heartbeat(&w1.id, TTL).await.unwrap();
    advance(Duration::from_secs(6));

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
    const WORKER_TTL: Duration = Duration::from_secs(2);

    let coord = coord_factory();
    let state = state_factory();

    // 0. Elect / wait for an active leader before touching WorkQueue or LeaseStore
    let leader_l = ensure_leader(coord.clone(), TTL).await;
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
    let leased = coord.lease("reader-a", 1, TTL).await.unwrap();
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

    // 2. Leases via LeaseStore + RuntimeInspector::list_leases
    let enum_l = LeaseStore::acquire(&coord, "enum:t1", "worker-x", TTL)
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

    // 6. Leader expires after remaining TTL
    advance(TTL);
    assert!(
        RuntimeInspector::current_leader(&coord)
            .await
            .unwrap()
            .is_none()
    );
}
