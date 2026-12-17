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
