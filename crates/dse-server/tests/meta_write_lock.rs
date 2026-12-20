//! Single-writer meta backends (Doris, S3 without conditional writes) in pg coordination: writes
//! from several processes are serialized by a one-slot `meta:write` limiter scope.
//!
//! Each test first shows that two writers on a racy backend collide without the lock, then that
//! the same writers serialize with it. The limiter is the in-process one and, with the `it`
//! feature and `DSE_PG_URL`, the PostgreSQL one (`PgCoord`) in a random `dse_it_*` schema.
use async_trait::async_trait;
use dse_core::console::{AuditEntry, AuditStore, Role};
use dse_core::meta_lock::{LockedAuditStore, LockedConfigStore, MetaWriteLock};
use dse_core::traits::{ConcurrencyLimiter, ConfigEntry, ConfigStore};
use dse_core::{Error, Result};
use serde_json::{Value, json};
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

const GAP: Duration = Duration::from_millis(20);

/// Doris-like shared rows: no row locks, `MAX(id) + 1` ids, read-check-write updates with a gap.
#[derive(Default)]
struct Rows {
    config: Mutex<HashMap<String, ConfigEntry>>,
    version: Mutex<u64>,
    audit: Mutex<Vec<AuditEntry>>,
}

/// One writer process's view of the shared rows; its lock covers only its own instance.
struct Racy {
    rows: Arc<Rows>,
    local: tokio::sync::Mutex<()>,
}

impl Racy {
    fn new(rows: &Arc<Rows>) -> Arc<Self> {
        Arc::new(Self {
            rows: Arc::clone(rows),
            local: tokio::sync::Mutex::new(()),
        })
    }
}

#[async_trait]
impl ConfigStore for Racy {
    async fn get(&self, key: &str) -> Result<Option<ConfigEntry>> {
        Ok(self.rows.config.lock().unwrap().get(key).cloned())
    }
    async fn put(&self, key: &str, expected: Option<u64>, value: Value) -> Result<ConfigEntry> {
        let _g = self.local.lock().await;
        let cur = self.get(key).await?.map(|e| e.version);
        if cur != expected {
            return Err(Error::Conflict);
        }
        tokio::time::sleep(GAP).await;
        let entry = ConfigEntry {
            version: cur.unwrap_or(0) + 1,
            value,
        };
        self.rows
            .config
            .lock()
            .unwrap()
            .insert(key.into(), entry.clone());
        *self.rows.version.lock().unwrap() += 1;
        Ok(entry)
    }
    async fn config_version(&self) -> Result<u64> {
        Ok(*self.rows.version.lock().unwrap())
    }
}

#[async_trait]
impl AuditStore for Racy {
    async fn append(&self, mut entry: AuditEntry) -> Result<u64> {
        let _g = self.local.lock().await;
        let id = self
            .rows
            .audit
            .lock()
            .unwrap()
            .iter()
            .map(|e| e.id)
            .max()
            .unwrap_or(0)
            + 1;
        tokio::time::sleep(GAP).await;
        entry.id = id;
        self.rows.audit.lock().unwrap().push(entry);
        Ok(id)
    }
    async fn list(&self, _limit: usize) -> Result<Vec<AuditEntry>> {
        Ok(self.rows.audit.lock().unwrap().clone())
    }
    async fn count(&self) -> Result<u64> {
        Ok(self.rows.audit.lock().unwrap().len() as u64)
    }
}

fn audit(actor: &str) -> AuditEntry {
    AuditEntry {
        id: 0,
        timestamp: chrono::Utc::now(),
        actor: actor.into(),
        role: Role::Admin,
        action: "a".into(),
        target: "t".into(),
        before: None,
        after: None,
        result: "ok".into(),
        emergency: false,
        reason: None,
    }
}

struct Writer {
    config: Arc<dyn ConfigStore>,
    audit: Arc<dyn AuditStore>,
}

/// Two writer processes, each with its own client of the shared lock service.
fn writers(rows: &Arc<Rows>, limiters: Option<[Arc<dyn ConcurrencyLimiter>; 2]>) -> [Writer; 2] {
    let mut limiters = limiters.map(|l| l.into_iter());
    ["server-0", "worker-0"].map(|pod| {
        let racy = Racy::new(rows);
        match limiters.as_mut().map(|l| l.next().unwrap()) {
            None => Writer {
                config: Arc::clone(&racy) as _,
                audit: racy as _,
            },
            Some(l) => {
                let lock = MetaWriteLock::new(l, pod).with_timing(
                    Duration::from_secs(5),
                    // Twenty competing appends queue multiple PG round trips each.
                    // This race checks serialization. The held-slot test checks Busy.
                    Duration::from_secs(60),
                    Duration::from_millis(5),
                );
                Writer {
                    config: Arc::new(LockedConfigStore {
                        inner: Arc::clone(&racy) as _,
                        lock: lock.clone(),
                    }),
                    audit: Arc::new(LockedAuditStore {
                        inner: racy as _,
                        lock,
                    }),
                }
            }
        }
    })
}

/// Both writers update one key from the same version, and append 10 audit rows each.
/// Returns (successful puts, distinct audit ids, audit rows).
async fn race(ws: &[Writer; 2]) -> (usize, usize, usize) {
    ws[0].config.put("k", None, json!(0)).await.unwrap();
    let puts = futures_join(
        ws.iter()
            .map(|w| {
                let c = Arc::clone(&w.config);
                tokio::spawn(async move { c.put("k", Some(1), json!(1)).await })
            })
            .collect(),
    )
    .await;
    let ok = puts.iter().filter(|r| r.is_ok()).count();
    for r in &puts {
        assert!(matches!(r, Ok(_) | Err(Error::Conflict)), "{r:?}");
    }
    let appends = futures_join(
        (0..20)
            .map(|i| {
                let a = Arc::clone(&ws[i % 2].audit);
                tokio::spawn(async move { a.append(audit(&format!("u{i}"))).await })
            })
            .collect(),
    )
    .await;
    let mut ids: Vec<u64> = appends.into_iter().map(|r| r.unwrap()).collect();
    ids.sort_unstable();
    ids.dedup();
    let rows = ws[0].audit.count().await.unwrap() as usize;
    (ok, ids.len(), rows)
}

async fn futures_join<T: Send + 'static>(hs: Vec<tokio::task::JoinHandle<T>>) -> Vec<T> {
    let mut out = Vec::with_capacity(hs.len());
    for h in hs {
        out.push(h.await.unwrap());
    }
    out
}

async fn assert_collide_then_serialize(limiters: [Arc<dyn ConcurrencyLimiter>; 2]) {
    // Without the lock: a lost update (both puts win) and duplicate audit ids.
    let rows = Arc::new(Rows::default());
    let (ok, distinct, n) = race(&writers(&rows, None)).await;
    assert_eq!(
        ok, 2,
        "both racy writers win the same version without the lock"
    );
    assert!(distinct < n, "racy appends reuse ids without the lock");

    // With the lock: exactly one put wins, ids 1..=20 are distinct.
    let rows = Arc::new(Rows::default());
    let (ok, distinct, n) = race(&writers(&rows, Some(limiters))).await;
    assert_eq!(ok, 1, "exactly one writer wins under the lock");
    assert_eq!((distinct, n), (20, 20));
    let mut ids: Vec<u64> = rows.audit.lock().unwrap().iter().map(|e| e.id).collect();
    ids.sort_unstable();
    assert_eq!(ids, (1..=20).collect::<Vec<_>>());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn two_writers_collide_without_the_lock_and_serialize_with_it() {
    let local: Arc<dyn ConcurrencyLimiter> = Arc::new(dse_coord_local::Local::default());
    assert_collide_then_serialize([Arc::clone(&local), local]).await;
}

/// A held slot makes writes wait, then fail closed with Busy without touching the backend.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn write_fails_closed_when_the_slot_cannot_be_taken() {
    let limiter: Arc<dyn ConcurrencyLimiter> = Arc::new(dse_coord_local::Local::default());
    let held = limiter
        .acquire(
            dse_core::meta_lock::META_WRITE_SCOPE,
            "someone-else",
            1,
            Duration::from_secs(30),
        )
        .await
        .unwrap()
        .expect("slot");
    let rows = Arc::new(Rows::default());
    let lock = MetaWriteLock::new(Arc::clone(&limiter), "server-0").with_timing(
        Duration::from_secs(5),
        Duration::from_millis(100),
        Duration::from_millis(10),
    );
    let store = LockedConfigStore {
        inner: Racy::new(&rows) as _,
        lock: lock.clone(),
    };
    assert!(matches!(
        store.put("k", None, json!(1)).await,
        Err(Error::Busy)
    ));
    assert!(rows.config.lock().unwrap().is_empty());
    limiter.release(&held).await.unwrap();
    store.put("k", None, json!(1)).await.unwrap();

    // A write that outlives its slot is dropped (Busy) rather than finishing unlocked.
    let slow = MetaWriteLock::new(limiter, "server-1").with_timing(
        Duration::from_secs(1),
        Duration::from_secs(1),
        Duration::from_millis(10),
    );
    let r: Result<()> = slow
        .run(async {
            tokio::time::sleep(Duration::from_secs(3)).await;
            Ok(())
        })
        .await;
    assert!(matches!(r, Err(Error::Busy)), "{r:?}");
}

/// An unreachable lock service refuses the write instead of writing unlocked.
#[tokio::test]
async fn write_is_refused_when_the_lock_service_errors() {
    struct Down;
    #[async_trait]
    impl ConcurrencyLimiter for Down {
        async fn acquire(
            &self,
            _: &str,
            _: &str,
            _: usize,
            _: Duration,
        ) -> Result<Option<dse_core::traits::Lease>> {
            Err(Error::Backend("connection refused".into()))
        }
        async fn renew(&self, _: &dse_core::traits::Lease, _: Duration) -> Result<()> {
            Ok(())
        }
        async fn release(&self, _: &dse_core::traits::Lease) -> Result<()> {
            Ok(())
        }
    }
    let rows = Arc::new(Rows::default());
    let store = LockedAuditStore {
        inner: Racy::new(&rows) as _,
        lock: MetaWriteLock::new(Arc::new(Down), "server-0"),
    };
    let e = store.append(audit("a")).await.unwrap_err();
    assert!(e.to_string().contains("write refused"), "{e}");
    assert!(rows.audit.lock().unwrap().is_empty());
}

#[cfg(feature = "it")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn two_writers_serialize_through_the_postgres_lock() {
    use sqlx::postgres::PgPoolOptions;
    let url = match std::env::var("DSE_PG_URL") {
        Ok(u) if !u.trim().is_empty() => u,
        _ => {
            assert_ne!(
                std::env::var("DSE_IT_REQUIRED").as_deref(),
                Ok("1"),
                "DSE_PG_URL must be set when DSE_IT_REQUIRED=1"
            );
            return;
        }
    };
    let admin = PgPoolOptions::new()
        .max_connections(1)
        .connect(&url)
        .await
        .unwrap();
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let schema = format!("dse_it_metalock_{}_{nanos}", std::process::id());
    sqlx::query(&format!("CREATE SCHEMA {schema}"))
        .execute(&admin)
        .await
        .unwrap();
    let sp = schema.clone();
    let pool = PgPoolOptions::new()
        .max_connections(6)
        .after_connect(move |c, _| {
            let sql = format!("SET search_path TO {sp}");
            Box::pin(async move {
                sqlx::query(&sql).execute(c).await?;
                Ok(())
            })
        })
        .connect(&url)
        .await
        .unwrap();
    // Two processes: separate PgCoord instances on the same database.
    let a: Arc<dyn ConcurrencyLimiter> =
        Arc::new(dse_coord_pg::PgCoord::new(pool.clone()).await.unwrap());
    let b: Arc<dyn ConcurrencyLimiter> =
        Arc::new(dse_coord_pg::PgCoord::new(pool.clone()).await.unwrap());
    let r = tokio::spawn(async move { assert_collide_then_serialize([a, b]).await }).await;
    pool.close().await;
    sqlx::query(&format!("DROP SCHEMA IF EXISTS {schema} CASCADE"))
        .execute(&admin)
        .await
        .unwrap();
    r.unwrap();
}
