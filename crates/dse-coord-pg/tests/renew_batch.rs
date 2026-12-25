#![cfg(feature = "it")]
//! Batched lease renewal: bounded statement count and per-lease fencing.
mod support;
use dse_coord_pg::{PgCoord, RENEW_BATCH};
use dse_core::{Error, traits::*};
use std::{
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};
use tracing_subscriber::{Layer, layer::SubscriberExt};

#[derive(Clone, Default)]
struct Statements(Arc<AtomicU64>);
impl<S: tracing::Subscriber> Layer<S> for Statements {
    fn on_event(&self, event: &tracing::Event<'_>, _: tracing_subscriber::layer::Context<'_, S>) {
        if event.metadata().target() == "sqlx::query" {
            self.0.fetch_add(1, Ordering::Relaxed);
        }
    }
}

/// The counter is global, so the counting tests take turns.
static SERIAL: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

/// One global statement counter per test binary (the subscriber can only be set once).
fn counter() -> Arc<AtomicU64> {
    static C: std::sync::OnceLock<Statements> = std::sync::OnceLock::new();
    C.get_or_init(|| {
        let s = Statements::default();
        tracing::subscriber::set_global_default(tracing_subscriber::registry().with(s.clone()))
            .unwrap();
        s
    })
    .0
    .clone()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn renew_many_3000_leases_in_at_most_12_statements() {
    let _turn = SERIAL.lock().await;
    let statements = counter();
    let Some((admin, pool, schema)) = support::setup().await else {
        return;
    };
    let coord = PgCoord::new(pool.clone()).await.unwrap();
    let ttl = Duration::from_secs(60);
    sqlx::query(
        "INSERT INTO dse_lease(key,owner,token,expires) \
         SELECT 'work:'||g,'w',nextval('dse_fence'),now()+interval '60 second' \
         FROM generate_series(1,3000) g",
    )
    .execute(&pool)
    .await
    .unwrap();
    let mut leases: Vec<Lease> =
        sqlx::query_as::<_, (String, String, i64)>("SELECT key,owner,token FROM dse_lease")
            .fetch_all(&pool)
            .await
            .unwrap()
            .into_iter()
            .map(|(key, owner, token)| Lease {
                key,
                owner,
                token: token as u64,
            })
            .collect();
    // Forge three: wrong token, wrong owner, unknown key.
    leases[0].token += 7;
    leases[1].owner = "other".into();
    leases[2].key = "work:nope".into();
    let before = statements.load(Ordering::Relaxed);
    let out = coord.renew_many(&leases, ttl).await;
    let used = statements.load(Ordering::Relaxed) - before;
    assert_eq!(out.len(), 3000);
    assert_eq!(used, 3000_usize.div_ceil(RENEW_BATCH) as u64);
    assert!(used <= 12, "{used} statements");
    assert!(out[..3].iter().all(|r| matches!(r, Err(Error::StaleToken))));
    assert!(out[3..].iter().all(Result::is_ok));
    support::cleanup(admin, pool, schema).await;
}

/// Scan-bounding checks for the idle poll, the rebalance view and slot acquire.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn idle_poll_active_view_and_slot_acquire_are_bounded() {
    use dse_coord_pg::LEASE_POLL_SQL;
    let _turn = SERIAL.lock().await;
    let Some((admin, pool, schema)) = support::setup().await else {
        return;
    };
    let coord = PgCoord::new(pool.clone()).await.unwrap();
    // 3,000 finished + 1,200 queued items.
    sqlx::query(
        "INSERT INTO dse_work(id,split,est_rows,done) \
         SELECT 'd'||g,'{}'::jsonb,1,true FROM generate_series(1,3000) g",
    )
    .execute(&pool)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO dse_work(id,split,est_rows) \
         SELECT g::text, jsonb_build_object('id',g,'job_id',1,'table','t'||g,'partition',null, \
         'payload',jsonb_build_object('Holes',jsonb_build_array(g)),'estimated_rows',1),1 \
         FROM generate_series(1,1200) g",
    )
    .execute(&pool)
    .await
    .unwrap();
    sqlx::query("ANALYZE dse_work")
        .execute(&pool)
        .await
        .unwrap();
    // The poll's plan never reads a finished row: every dse_work scan node returns at most
    // the LIMIT plus skipped held rows, and none is sequential.
    let plan: (serde_json::Value,) = sqlx::query_as(&format!(
        "EXPLAIN (ANALYZE, FORMAT JSON) {}",
        LEASE_POLL_SQL.replace("$1", "32")
    ))
    .fetch_one(&pool)
    .await
    .unwrap();
    let text = plan.0.to_string();
    assert!(!text.contains("Seq Scan"), "{text}");
    assert!(text.contains("dse_work_pending"), "{text}");
    fn scan_rows(v: &serde_json::Value, rows: &mut Vec<u64>) {
        match v {
            serde_json::Value::Object(o) => {
                if o.get("Relation Name").and_then(|r| r.as_str()) == Some("dse_work") {
                    rows.push(o["Actual Rows"].as_f64().unwrap_or(0.0) as u64);
                }
                o.values().for_each(|c| scan_rows(c, rows));
            }
            serde_json::Value::Array(a) => a.iter().for_each(|c| scan_rows(c, rows)),
            _ => {}
        }
    }
    let mut rows = Vec::new();
    scan_rows(&plan.0, &mut rows);
    assert!(
        rows.iter().all(|r| *r <= 32),
        "poll read {rows:?} dse_work rows"
    );
    // Rebalance view: all 1,200 queued items, none of the 3,000 finished.
    let active = coord.list_active_work_items(0).await.unwrap();
    assert_eq!(active.len(), 1200);
    assert!(active.iter().all(|w| !w.state.is_terminal()));
    // Slot acquire: 20 slots, 19 held -> a constant number of statements, not 20 upserts.
    let counter = counter();
    for n in 0..19 {
        assert!(
            ConcurrencyLimiter::acquire(
                &coord,
                "scope",
                &format!("o{n}"),
                20,
                Duration::from_secs(60),
            )
            .await
            .unwrap()
            .is_some()
        );
    }
    let before = counter.load(Ordering::Relaxed);
    let last = ConcurrencyLimiter::acquire(&coord, "scope", "last", 20, Duration::from_secs(60))
        .await
        .unwrap()
        .expect("last free slot");
    assert!(last.key.ends_with(":19"), "{}", last.key);
    let none = ConcurrencyLimiter::acquire(&coord, "scope", "late", 20, Duration::from_secs(60))
        .await
        .unwrap();
    assert!(none.is_none());
    let used = counter.load(Ordering::Relaxed) - before;
    // Per acquire: begin, SET LOCAL, scope SELECT FOR UPDATE, slot INSERT, commit.
    assert!(used <= 12, "{used} statements for two full-scope acquires");
    // overlap_policy probes: one keyed row each, never a scan of dse_work (4,200 rows here).
    for sql in [
        dse_coord_pg::ITEM_STATE_SQL.replace("$1", "'600'"),
        dse_coord_pg::CANCEL_PENDING_SQL
            .replace("$1", "'r'")
            .replace("$2", "'600'"),
    ] {
        let plan: (serde_json::Value,) = sqlx::query_as(&format!("EXPLAIN (FORMAT JSON) {sql}"))
            .fetch_one(&pool)
            .await
            .unwrap();
        let text = plan.0.to_string();
        assert!(!text.contains("Seq Scan"), "{sql}: {text}");
    }
    assert_eq!(
        coord.item_state(600).await.unwrap(),
        Some(WorkItemState::Pending)
    );
    support::cleanup(admin, pool, schema).await;
}
