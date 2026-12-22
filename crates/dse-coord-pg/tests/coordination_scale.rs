#![cfg(feature = "it")]
//! Tier 2, real PG coordination with a bounded in-memory fake source and sink.
mod support;
use dse_coord_pg::PgCoord;
use dse_core::{Split, SplitPayload, traits::WorkQueue};
use std::{
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, AtomicUsize, Ordering},
    },
    time::{Duration, Instant},
};
use tracing_subscriber::{Layer, layer::SubscriberExt};

#[derive(Clone, Default)]
struct Queries(Arc<AtomicU64>);
impl<S: tracing::Subscriber> Layer<S> for Queries {
    fn on_event(&self, event: &tracing::Event<'_>, _: tracing_subscriber::layer::Context<'_, S>) {
        if event.metadata().target() == "sqlx::query" {
            self.0.fetch_add(1, Ordering::Relaxed);
        }
    }
}
#[derive(Default, Clone)]
struct Cell {
    token: u64,
    rows: u64,
    owner: usize,
}
#[derive(Default)]
struct FakeSink {
    cells: Vec<Cell>,
    churn: u64,
    stale: u64,
}
impl FakeSink {
    fn apply(&mut self, table: usize, owner: usize, token: u64) -> bool {
        let cell = &mut self.cells[table];
        if token < cell.token {
            self.stale += 1;
            return false;
        }
        if cell.token != 0 && token != cell.token {
            self.churn += 1;
        }
        cell.token = token;
        cell.owner = owner;
        cell.rows += 1; // Fake source emits exactly one tiny record per tick.
        true
    }
}
struct Workers(Vec<tokio::task::JoinHandle<()>>);
impl Drop for Workers {
    fn drop(&mut self) {
        for worker in &self.0 {
            worker.abort();
        }
    }
}
struct RenewalTask(tokio::task::JoinHandle<()>);
impl Drop for RenewalTask {
    fn drop(&mut self) {
        self.0.abort();
    }
}
async fn worker(
    id: usize,
    coord: PgCoord,
    sink: Arc<Mutex<FakeSink>>,
    limit: Arc<AtomicUsize>,
    renew_errors: Arc<AtomicU64>,
) {
    // Renew independently. At 3,000 tables a batch can take longer than a
    // timer period, so a continuously ready interval must not starve dispatch.
    let held = Arc::new(Mutex::new(Vec::<dse_core::traits::LeasedSplit>::new()));
    let renewal = {
        let (held, coord, sink) = (held.clone(), coord.clone(), sink.clone());
        RenewalTask(tokio::spawn(async move {
            loop {
                tokio::time::sleep(Duration::from_secs(2)).await;
                let snapshot = held.lock().unwrap().clone();
                let mut renewals = tokio::task::JoinSet::new();
                for item in snapshot {
                    let coord = coord.clone();
                    renewals.spawn(async move {
                        let result = coord.renew(&item.lease, Duration::from_secs(20)).await;
                        (item, result)
                    });
                }
                while let Some(result) = renewals.join_next().await {
                    let (item, renewed) = result.unwrap();
                    if renewed.is_ok() {
                        sink.lock()
                            .unwrap()
                            .apply(item.split.id as usize, id, item.lease.token);
                    } else {
                        renew_errors.fetch_add(1, Ordering::Relaxed);
                        held.lock().unwrap().retain(|old| {
                            old.lease.key != item.lease.key || old.lease.token != item.lease.token
                        });
                    }
                }
            }
        }))
    };
    let _renewal = renewal;
    loop {
        let free = limit
            .load(Ordering::Relaxed)
            .saturating_sub(held.lock().unwrap().len());
        if free > 0 {
            let work = coord
                .lease(&format!("fake-{id}"), free.min(32), Duration::from_secs(20))
                .await
                .unwrap();
            for item in work {
                sink.lock()
                    .unwrap()
                    .apply(item.split.id as usize, id, item.lease.token);
                held.lock().unwrap().push(item);
            }
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "manual Tier 2 PG-only coordination simulation"]
async fn pg_3000_table_coordination() {
    let tables = std::env::var("DSE_SIM_TABLES")
        .unwrap_or("3000".into())
        .parse::<usize>()
        .unwrap();
    assert!(tables > 0 && tables <= 3000);
    let queries = Queries::default();
    tracing::subscriber::set_global_default(tracing_subscriber::registry().with(queries.clone()))
        .unwrap();
    let Some((admin, pool, schema)) = support::setup().await else {
        panic!("DSE_PG_URL required")
    };
    let scoped = pool.clone();
    let local = tokio::task::LocalSet::new();
    let run = local.spawn_local(async move {
        let coord = PgCoord::new(scoped.clone()).await.unwrap();
        let splits = (0..tables).map(|id| serde_json::to_value(Split {
            id: id as u64, job_id: id as u64, table: format!("fake_{id}"), partition: None,
            payload: SplitPayload::Holes(vec![id as u64]), estimated_rows: Some(1),
        }).unwrap()).collect::<Vec<_>>();
        // Fixture seeding is outside the measurement. Workers use the production
        // queue and renewal APIs. No source DB, Doris or checkpoint payloads exist.
        sqlx::query("INSERT INTO dse_work(id,split,est_rows)
            SELECT item->>'id', item, 1 FROM jsonb_array_elements($1::jsonb) item")
            .bind(serde_json::json!(splits)).execute(&scoped).await.unwrap();
        let sink = Arc::new(Mutex::new(FakeSink { cells: vec![Cell::default(); tables], ..Default::default() }));
        let errors = Arc::new(AtomicU64::new(0));
        let start = Instant::now();
        let q0 = queries.0.load(Ordering::Relaxed);
        let limit = Arc::new(AtomicUsize::new(tables.div_ceil(4)));
        let mut workers = Workers((0..4).map(|id| tokio::spawn(worker(id, coord.clone(), sink.clone(),
            limit.clone(), errors.clone()))).collect::<Vec<_>>());
        let deadline = start + Duration::from_secs(300);
        loop {
            if sink.lock().unwrap().cells.iter().all(|c| c.token > 0) { break; }
            assert!(Instant::now() < deadline, "initial dispatch exceeded 300s");
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
        let dispatch = start.elapsed().as_secs_f64();
        tokio::time::sleep(Duration::from_secs(10)).await;
        let (victim, before, distribution, churn_before) = {
            let s = sink.lock().unwrap();
            let mut counts = [0usize;4];
            for c in &s.cells { counts[c.owner] += 1; }
            let victim = counts.iter().enumerate().max_by_key(|(_,n)| *n).unwrap().0;
            let before = s.cells.iter().enumerate().filter(|(_,c)| c.owner==victim)
                .map(|(i,c)| (i,c.token)).collect::<Vec<_>>();
            (victim, before, counts, s.churn)
        };
        let victim_task = workers.0.remove(victim);
        victim_task.abort();
        let _ = victim_task.await;
        limit.store(tables, Ordering::Relaxed);
        let killed = Instant::now();
        loop {
            let complete = {
                let s = sink.lock().unwrap();
                before.iter().all(|(i,token)| s.cells[*i].token > *token && s.cells[*i].owner != victim)
            };
            if complete { break; }
            assert!(killed.elapsed() < Duration::from_secs(120), "takeover exceeded 120s");
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
        let takeover = killed.elapsed().as_secs_f64();
        for w in &workers.0 { w.abort(); }
        for w in workers.0.drain(..) { let _ = w.await; }
        let elapsed = start.elapsed().as_secs_f64();
        let completed_queries = queries.0.load(Ordering::Relaxed)-q0;
        for (i, token) in &before {
            let stale = dse_core::traits::Lease {
                key: format!("work:{i}"), owner: format!("fake-{victim}"), token: *token,
            };
            assert!(matches!(coord.renew(&stale, Duration::from_secs(20)).await,
                Err(dse_core::Error::StaleToken)));
        }
        assert!(completed_queries >= tables as u64, "SQLx query counter was not active");
        let mut state = sink.lock().unwrap();
        for (i,token) in &before { assert!(!state.apply(*i, victim, *token)); }
        println!("{}", serde_json::json!({
            "tables":tables, "workers":4, "distribution_before_kill":distribution,
            "dispatch_seconds":dispatch, "takeover_seconds":takeover, "elapsed_seconds":elapsed,
            "sqlx_query_completions":completed_queries, "client_query_completions_per_second":completed_queries as f64/elapsed,
            "lease_changes_before_kill":churn_before, "lease_changes_total":state.churn,
            "renew_errors":errors.load(Ordering::Relaxed), "stale_fake_writes_rejected":state.stale,
            "sink_cells":state.cells.len()
        }));
    });
    let result = local.run_until(run).await;
    support::cleanup(admin, pool, schema).await;
    result.unwrap();
}
