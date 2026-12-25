//! Conformance and multi-connection / multi-process tests for the SQLite stores.
use dse_core::Error;
use dse_core::conformance;
use dse_core::traits::{Checkpoint, ConfigStore, StateStore};
use dse_store_sqlite::SqliteDb;
use serde_json::json;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU32, Ordering};

static SEQ: AtomicU32 = AtomicU32::new(0);

/// A fresh database file in `dir` (opened synchronously for the conformance factories).
fn fresh(dir: &Path) -> SqliteDb {
    let path = dir.join(format!("db{}.sqlite", SEQ.fetch_add(1, Ordering::Relaxed)));
    tokio::task::block_in_place(|| tokio::runtime::Handle::current().block_on(SqliteDb::open(path)))
        .expect("open sqlite")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn sqlite_stores_pass_the_conformance_suites() {
    let dir = tempfile::tempdir().unwrap();
    let d = dir.path();
    conformance::config_store(|| fresh(d).config_store()).await;
    conformance::state_store(|| fresh(d).state_store()).await;
    conformance::audit_store(|| fresh(d).audit_store()).await;
    conformance::session_store(|| fresh(d).session_store()).await;
    conformance::api_token_store(|| fresh(d).api_token_store()).await;
    conformance::approval_store(|| fresh(d).approval_store()).await;
}

#[tokio::test]
async fn reopening_keeps_data_and_the_schema_step_is_idempotent() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("x.sqlite");
    let db = SqliteDb::open(&path).await.unwrap();
    db.config_store()
        .put("k", None, json!({"a": 1}))
        .await
        .unwrap();
    db.close().await;
    let db = SqliteDb::open_url(&format!("sqlite://{}", path.display()))
        .await
        .unwrap();
    let e = db.config_store().get("k").await.unwrap().unwrap();
    assert_eq!((e.version, e.value), (1, json!({"a": 1})));
    assert_eq!(db.config_store().config_version().await.unwrap(), 1);
    let mode: String = sqlx::query_scalar("PRAGMA journal_mode")
        .fetch_one(db.pool())
        .await
        .unwrap();
    assert_eq!(mode, "wal");
    let sync: i64 = sqlx::query_scalar("PRAGMA synchronous")
        .fetch_one(db.pool())
        .await
        .unwrap();
    assert_eq!(sync, 2, "synchronous=FULL");
}

#[tokio::test]
async fn audit_rows_cannot_be_updated_or_deleted() {
    let dir = tempfile::tempdir().unwrap();
    let db = SqliteDb::open(dir.path().join("a.sqlite")).await.unwrap();
    sqlx::query(
        "INSERT INTO dse_audit (ts_us, actor, role, action, target, result, emergency) \
         VALUES (0, 'a', 'admin', 'x', 't', 'ok', 0)",
    )
    .execute(db.pool())
    .await
    .unwrap();
    for sql in ["UPDATE dse_audit SET actor = 'b'", "DELETE FROM dse_audit"] {
        let e = sqlx::query(sql).execute(db.pool()).await.unwrap_err();
        assert!(e.to_string().contains("append-only"), "{e}");
    }
}

#[tokio::test]
async fn an_unopenable_path_fails_with_a_clear_error() {
    let dir = tempfile::tempdir().unwrap();
    let e = SqliteDb::open(dir.path().join("missing-dir/x.sqlite"))
        .await
        .err()
        .expect("must fail");
    assert!(
        e.to_string().contains("cannot open the sqlite store"),
        "{e}"
    );
}

/// CAS-increment `counter` `n` times through `store`, retrying on conflicts.
async fn bump(store: &dyn ConfigStore, n: u64) {
    for _ in 0..n {
        loop {
            let cur = store.get("counter").await.unwrap();
            let (expected, value) = match &cur {
                Some(e) => (Some(e.version), e.value.as_u64().unwrap() + 1),
                None => (None, 1),
            };
            match store.put("counter", expected, json!(value)).await {
                Ok(_) => break,
                Err(Error::Conflict) => continue,
                Err(e) => panic!("put failed: {e}"),
            }
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn two_pools_on_one_file_serialize_cas_writes() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("shared.sqlite");
    let a = SqliteDb::open(&path).await.unwrap();
    let b = SqliteDb::open(&path).await.unwrap();
    let mut tasks = tokio::task::JoinSet::new();
    for db in [a.clone(), b.clone(), a.clone(), b.clone()] {
        tasks.spawn(async move { bump(&db.config_store(), 25).await });
    }
    while let Some(r) = tasks.join_next().await {
        r.unwrap();
    }
    let e = b.config_store().get("counter").await.unwrap().unwrap();
    assert_eq!(e.value, json!(100));
    assert_eq!(e.version, 100);
    assert_eq!(a.config_store().config_version().await.unwrap(), 100);
    // Checkpoints written through one pool are fenced for the other.
    let sa = a.state_store();
    let sb = b.state_store();
    sa.save_batch(&[Checkpoint {
        table: "t".into(),
        token: 5,
        state: json!(1),
    }])
    .await
    .unwrap();
    assert!(matches!(
        sb.save_batch(&[Checkpoint {
            table: "t".into(),
            token: 4,
            state: json!(2),
        }])
        .await,
        Err(Error::StaleToken)
    ));
    assert_eq!(sb.load("t").await.unwrap().unwrap().token, 5);
}

const CHILD_ENV: &str = "DSE_SQLITE_CHILD_DB";

/// Child half of the two-process test; does nothing unless the parent set `CHILD_ENV`.
#[tokio::test]
async fn child_process_bumps_the_shared_counter() {
    let Ok(path) = std::env::var(CHILD_ENV) else {
        return;
    };
    let db = SqliteDb::open(PathBuf::from(path)).await.unwrap();
    bump(&db.config_store(), 50).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn two_processes_share_one_database() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("procs.sqlite");
    let db = SqliteDb::open(&path).await.unwrap();
    let exe = std::env::current_exe().unwrap();
    let spawn = || {
        std::process::Command::new(&exe)
            .args([
                "--exact",
                "child_process_bumps_the_shared_counter",
                "--test-threads=1",
            ])
            .env(CHILD_ENV, &path)
            .stdout(std::process::Stdio::null())
            .spawn()
            .unwrap()
    };
    let (mut c1, mut c2) = (spawn(), spawn());
    bump(&db.config_store(), 50).await;
    let ok = tokio::task::spawn_blocking(move || {
        c1.wait().unwrap().success() && c2.wait().unwrap().success()
    })
    .await
    .unwrap();
    assert!(ok, "child processes succeeded");
    let e = db.config_store().get("counter").await.unwrap().unwrap();
    assert_eq!(e.value, json!(150), "no lost update across three processes");
    assert_eq!(e.version, 150);
}

/// A fresh coordination store; `advance` moves the clock of every clone of it.
fn coord(dir: &Path) -> dse_store_sqlite::SqliteCoord {
    fresh(dir).coord()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn sqlite_coordination_passes_the_conformance_suites() {
    let dir = tempfile::tempdir().unwrap();
    let d = dir.path();
    macro_rules! suite {
        ($f:ident) => {{
            let c = coord(d);
            let adv = c.clone();
            conformance::$f(|| c.clone(), move |t| adv.advance_clock(t)).await;
        }};
    }
    suite!(lease_store);
    suite!(leader);
    suite!(work_queue);
    suite!(concurrency_limiter);
    suite!(worker_registry);
    conformance::trigger_dedup(|| coord(d)).await;
    let db = fresh(d);
    let c = db.coord();
    let adv = c.clone();
    conformance::runtime_inspector(
        || c.clone(),
        || db.state_store(),
        |coord, ttl| async move {
            use dse_core::traits::LeaderElection;
            coord.campaign("leader-1", ttl).await.unwrap().unwrap()
        },
        move |t| adv.advance_clock(t),
    )
    .await;
}

/// The server and a worker are separate processes on one host: two pools on one file stand in
/// for them. One leader at a time, and every queued split is leased exactly once.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn two_pools_share_leadership_and_the_work_queue() {
    use dse_core::traits::{LeaderElection, WorkQueue};
    use dse_core::{Split, SplitPayload};
    use std::time::Duration;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("coord.sqlite");
    let a = SqliteDb::open(&path).await.unwrap().coord();
    let b = SqliteDb::open(&path).await.unwrap().coord();
    let ttl = Duration::from_secs(30);
    let la = a.campaign("server", ttl).await.unwrap();
    let lb = b.campaign("worker", ttl).await.unwrap();
    assert!(la.is_some() ^ lb.is_some(), "exactly one leader");
    for id in 1..=40u64 {
        a.enqueue(Split {
            id,
            job_id: 1,
            table: "t".into(),
            partition: None,
            payload: SplitPayload::Holes(vec![id]),
            estimated_rows: Some(id),
        })
        .await
        .unwrap();
    }
    let mut tasks = tokio::task::JoinSet::new();
    for (i, c) in [a.clone(), b.clone(), a, b].into_iter().enumerate() {
        tasks.spawn(async move {
            let mut got = Vec::new();
            loop {
                let l = c.lease(&format!("w{i}"), 3, ttl).await.unwrap();
                if l.is_empty() {
                    break got;
                }
                for s in l {
                    got.push(s.split.id);
                    c.complete(&s.lease).await.unwrap();
                }
            }
        });
    }
    let mut all = Vec::new();
    while let Some(r) = tasks.join_next().await {
        all.extend(r.unwrap());
    }
    all.sort_unstable();
    assert_eq!(all, (1..=40).collect::<Vec<_>>());
}

/// 3,000 finished items must not cost the idle poll or the rebalance view anything: the poll
/// is an index range over `(done, failed, ...)` with no table scan, and the active view returns
/// every queued item (not the console's 1000 default) without the history.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn idle_poll_and_active_view_skip_finished_history() {
    use dse_core::traits::{RuntimeInspector, WorkQueue};
    use dse_core::{Split, SplitPayload};
    use sqlx::Row;
    let dir = tempfile::tempdir().unwrap();
    let db = fresh(dir.path());
    let c = db.coord();
    sqlx::query(
        "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 3000) \
         INSERT INTO dse_work (id, split, est_rows, done) SELECT 'd' || i, '{}', '1', 1 FROM n",
    )
    .execute(db.pool())
    .await
    .unwrap();
    for id in 1..=1200u64 {
        c.enqueue(Split {
            id,
            job_id: 1,
            table: format!("t{id}"),
            partition: None,
            payload: SplitPayload::Holes(vec![id]),
            estimated_rows: Some(1),
        })
        .await
        .unwrap();
    }
    let plan = sqlx::query(&format!(
        "EXPLAIN QUERY PLAN {}",
        dse_store_sqlite::coord::LEASE_POLL_SQL
    ))
    .bind(0_i64)
    .bind(32_i64)
    .fetch_all(db.pool())
    .await
    .unwrap()
    .iter()
    .map(|r| r.get::<String, _>("detail"))
    .collect::<Vec<_>>()
    .join("\n");
    assert!(plan.contains("dse_work_pending"), "{plan}");
    assert!(!plan.contains("SCAN w"), "{plan}");
    assert!(
        !plan.contains("USE TEMP B-TREE"),
        "poll must not sort: {plan}"
    );
    let active = c.list_active_work_items(0).await.unwrap();
    assert_eq!(active.len(), 1200, "active view is not capped at 1000");
    assert!(active.iter().all(|w| !w.state.is_terminal()));
}

/// `overlap_policy` probes: keyed one-row reads/updates (primary key, no scan), and
/// `cancel_pending` never touches a leased or finished item.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn item_state_and_cancel_pending_are_keyed_and_spare_running_work() {
    use dse_core::traits::{WorkItemState, WorkQueue};
    use dse_core::{Split, SplitPayload};
    use sqlx::Row;
    use std::time::Duration;
    let dir = tempfile::tempdir().unwrap();
    let db = fresh(dir.path());
    let c = db.coord();
    let split = |id: u64| Split {
        id,
        job_id: id,
        table: "t".into(),
        partition: None,
        payload: SplitPayload::Holes(vec![id]),
        estimated_rows: Some(id),
    };
    for id in 1..=3 {
        c.enqueue(split(id)).await.unwrap();
    }
    assert_eq!(c.item_state(9).await.unwrap(), None);
    // Highest estimate first: id 3 is leased (running).
    let leased = c.lease("w", 1, Duration::from_secs(60)).await.unwrap();
    assert_eq!(leased[0].split.id, 3);
    assert_eq!(c.item_state(3).await.unwrap(), Some(WorkItemState::Leased));
    assert_eq!(c.item_state(2).await.unwrap(), Some(WorkItemState::Pending));
    assert!(
        !c.cancel_pending(3, "x").await.unwrap(),
        "running work is spared"
    );
    assert!(c.cancel_pending(2, "superseded").await.unwrap());
    assert!(!c.cancel_pending(2, "again").await.unwrap());
    assert!(!c.cancel_pending(9, "absent").await.unwrap());
    assert_eq!(c.item_state(2).await.unwrap(), Some(WorkItemState::Failed));
    c.complete(&leased[0].lease).await.unwrap();
    assert_eq!(c.item_state(3).await.unwrap(), Some(WorkItemState::Done));
    assert!(
        !c.cancel_pending(3, "x").await.unwrap(),
        "finished work is spared"
    );
    // Only id 1 is still runnable.
    let next = c.lease("w", 10, Duration::from_secs(60)).await.unwrap();
    assert_eq!(next.len(), 1);
    assert_eq!(next[0].split.id, 1);
    for sql in [
        dse_store_sqlite::coord::ITEM_STATE_SQL,
        dse_store_sqlite::coord::CANCEL_PENDING_SQL,
    ] {
        let explain = format!("EXPLAIN QUERY PLAN {sql}");
        let mut q = sqlx::query(&explain);
        for _ in 0..sql.matches('?').count() {
            q = q.bind(0_i64);
        }
        let plan = q
            .fetch_all(db.pool())
            .await
            .unwrap()
            .iter()
            .map(|r| r.get::<String, _>("detail"))
            .collect::<Vec<_>>()
            .join("\n");
        assert!(!plan.contains("SCAN"), "{sql}: {plan}");
    }
}

/// DQ results persist in the SQLite meta store (bounded ring per table, no config bump).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn sqlite_store_keeps_dq_results() {
    let dir = tempfile::tempdir().unwrap();
    dse_dq::sink::conformance(std::sync::Arc::new(fresh(dir.path()).config_store())).await;
}

/// A job cancel (request, worker resolution, a second request, rerun clear) never bumps the
/// global `config_version`: workers must not reload configuration (or disturb CDC streams)
/// because of a cancel. They learn about it only from their own poll.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn sqlite_job_cancel_leaves_config_version_unchanged() {
    use dse_jobs::cancel::{CancelState, request_cancel, resolve_cancel};
    let dir = tempfile::tempdir().unwrap();
    let store = fresh(dir.path()).config_store();
    store
        .put("table:lot_hist", None, json!({"x": 1}))
        .await
        .unwrap();
    let before = store.config_version().await.unwrap();
    let now = chrono::Utc::now();
    request_cancel(&store, 7, "alice", "overlap", now)
        .await
        .unwrap();
    resolve_cancel(&store, 7, CancelState::Applied, "w1", "stopped", now)
        .await
        .unwrap()
        .unwrap();
    request_cancel(&store, 7, "bob", "", now).await.unwrap();
    dse_jobs::clear_cancel(&store, 7, "carol", now)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(store.config_version().await.unwrap(), before);
    // Ordinary configuration still bumps.
    store
        .put("table:lot_hist2", None, json!({"x": 2}))
        .await
        .unwrap();
    assert!(store.config_version().await.unwrap() > before);
}
