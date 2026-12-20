#![cfg(feature = "it")]
mod support;
use dse_coord_pg::PgCoord;
use dse_core::{Split, SplitPayload, conformance, traits::*};
use dse_state_pg::PgStateStore;
use std::time::Duration;
async fn suite(which: u8) {
    let Some((admin, pool, schema)) = support::setup().await else {
        return;
    };
    let s = PgCoord::new(pool.clone()).await.unwrap();
    let st = if which == 7 {
        Some(PgStateStore::new(pool.clone()).await.unwrap())
    } else {
        None
    };
    let result = tokio::spawn(async move {
        // Conformance uses a synchronous clock callback. These suites run on a
        // multithread runtime and wait real server time, never a simulated clock.
        // Add a modest buffer for container/VM clock skew under parallel load.
        let advance = |d: Duration| std::thread::sleep(d + Duration::from_millis(250));
        match which {
            0 => conformance::lease_store(|| s.clone(), advance).await,
            1 => conformance::leader(|| s.clone(), advance).await,
            2 => conformance::work_queue(|| s.clone(), advance).await,
            3 => conformance::trigger_dedup(|| s.clone()).await,
            4 => conformance::concurrency_limiter(|| s.clone(), advance).await,
            5 => conformance::config_store(|| s.clone()).await,
            6 => conformance::worker_registry(|| s.clone(), advance).await,
            _ => {
                let st = st.unwrap();
                conformance::runtime_inspector(
                    || s.clone(),
                    || st.clone(),
                    |coord, ttl| async move {
                        coord.campaign("leader-1", ttl).await.unwrap().unwrap()
                    },
                    advance,
                )
                .await;
            }
        }
    })
    .await;
    support::cleanup(admin, pool, schema).await;
    result.unwrap();
}
#[tokio::test(flavor = "multi_thread")]
async fn leases() {
    suite(0).await;
}
#[tokio::test(flavor = "multi_thread")]
async fn leader() {
    suite(1).await;
}
#[tokio::test(flavor = "multi_thread")]
async fn queue() {
    suite(2).await;
}
#[tokio::test(flavor = "multi_thread")]
async fn dedup() {
    suite(3).await;
}
#[tokio::test(flavor = "multi_thread")]
async fn slots() {
    suite(4).await;
}
#[tokio::test(flavor = "multi_thread")]
async fn config() {
    suite(5).await;
}
#[tokio::test(flavor = "multi_thread")]
async fn workers() {
    suite(6).await;
}
#[tokio::test(flavor = "multi_thread")]
async fn inspector() {
    suite(7).await;
}
#[tokio::test(flavor = "multi_thread")]
async fn contention() {
    let Some((admin, pool, schema)) = support::setup().await else {
        return;
    };
    let s = PgCoord::new(pool.clone()).await.unwrap();
    for id in 1..=20 {
        s.enqueue(Split {
            id,
            job_id: 1,
            table: "race".into(),
            partition: None,
            payload: SplitPayload::Holes(vec![id]),
            estimated_rows: Some(id),
        })
        .await
        .unwrap();
    }
    let test_pool = pool.clone();
    let result = tokio::spawn(async move {
        let mut tasks = tokio::task::JoinSet::new();
        let barrier = std::sync::Arc::new(tokio::sync::Barrier::new(20));
        for i in 0..20 {
            // A separate single-connection pool per contender forces independent
            // database sessions while retaining the isolated schema search_path.
            let options = (*test_pool.connect_options()).clone();
            let schema = schema.clone();
            let barrier = barrier.clone();
            tasks.spawn(async move {
                let p = sqlx::postgres::PgPoolOptions::new()
                    .max_connections(1)
                    .after_connect(move |c, _| {
                        let q = format!("SET search_path TO {schema}");
                        Box::pin(async move {
                            sqlx::query(&q).execute(c).await?;
                            Ok(())
                        })
                    })
                    .connect_with(options)
                    .await
                    .unwrap();
                let s = PgCoord::from_pool(p.clone());
                barrier.wait().await;
                let lease =
                    LeaseStore::acquire(&s, "race", &i.to_string(), Duration::from_secs(60))
                        .await
                        .unwrap();
                let work = s
                    .lease(&i.to_string(), 1, Duration::from_secs(60))
                    .await
                    .unwrap();
                p.close().await;
                (lease, work)
            });
        }
        let mut holders = 0;
        let mut ids = std::collections::BTreeSet::new();
        while let Some(r) = tasks.join_next().await {
            let (lease, work) = r.unwrap();
            holders += usize::from(lease.is_some());
            for w in work {
                assert!(ids.insert(w.split.id));
            }
        }
        assert_eq!(holders, 1);
        assert_eq!(ids.len(), 20);
    });
    let result = result.await;
    // Fetch schema from search_path because ownership moved into the test task.
    let schema: String = sqlx::query_scalar("SELECT current_schema()")
        .fetch_one(&pool)
        .await
        .unwrap();
    support::cleanup(admin, pool, schema).await;
    result.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn meta_column_revisions_append_only_in_pg() {
    let Some((admin, pool, schema)) = support::setup().await else {
        return;
    };
    let s = PgCoord::new(pool.clone()).await.unwrap();
    let rev1 = dse_core::meta_columns::MetaColumnNamesRevision {
        table: "lot_hist".into(),
        version: 1,
        names: dse_core::meta_columns::MetaColumnNames::with_overrides([(
            dse_core::meta_columns::MetaColumn::Seq,
            "dse_seq",
        )])
        .unwrap(),
        changed_by: "admin1".into(),
        changed_at_ms: 1_700_000_000_000,
        reason: Some("initial creation".into()),
    };
    s.append_meta_revision(&rev1).await.unwrap();
    // Duplicate version rejected with Conflict
    assert!(matches!(
        s.append_meta_revision(&rev1).await,
        Err(dse_core::Error::Conflict)
    ));
    let rev2 = dse_core::meta_columns::MetaColumnNamesRevision {
        table: "lot_hist".into(),
        version: 2,
        names: dse_core::meta_columns::MetaColumnNames::with_overrides([
            (dse_core::meta_columns::MetaColumn::Seq, "dse_seq"),
            (dse_core::meta_columns::MetaColumn::Op, "dse_op"),
        ])
        .unwrap(),
        changed_by: "appr1".into(),
        changed_at_ms: 1_700_000_060_000,
        reason: Some("approved rename".into()),
    };
    s.append_meta_revision(&rev2).await.unwrap();
    let all = s.list_meta_revisions("lot_hist").await.unwrap();
    assert_eq!(all, vec![rev1, rev2.clone()]);
    assert_eq!(
        s.latest_meta_revision("lot_hist").await.unwrap(),
        Some(rev2)
    );

    // Append-only trigger blocks UPDATE and DELETE at the database level
    let upd_err = sqlx::query(
        "UPDATE dse_meta_column_revision SET reason = 'tampered' WHERE table_name = 'lot_hist'",
    )
    .execute(&pool)
    .await
    .expect_err("UPDATE on dse_meta_column_revision must fail");
    assert!(upd_err.to_string().contains("append-only"));

    let del_err = sqlx::query("DELETE FROM dse_meta_column_revision WHERE table_name = 'lot_hist'")
        .execute(&pool)
        .await
        .expect_err("DELETE on dse_meta_column_revision must fail");
    assert!(del_err.to_string().contains("append-only"));

    support::cleanup(admin, pool, schema).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn config_bulk_matches_single_reads() {
    let Some((admin, pool, schema)) = support::setup().await else {
        return;
    };
    let store = PgCoord::new(pool.clone()).await.unwrap();
    let result = tokio::spawn(async move {
        store
            .put("schedule:a", None, serde_json::json!({"a": 1}))
            .await
            .unwrap();
        store
            .put("schedule:b", None, serde_json::json!({"b": 2}))
            .await
            .unwrap();
        store
            .put("schedule:a", Some(1), serde_json::json!({"a": 3}))
            .await
            .unwrap();
        let keys = ["schedule:b", "missing", "schedule:a", "schedule:b"].map(String::from);
        let mut expected = Vec::new();
        for key in &keys {
            expected.push(store.get(key).await.unwrap());
        }
        assert_eq!(store.get_many(&keys).await.unwrap(), expected);
        assert!(store.get_many(&[]).await.unwrap().is_empty());
    })
    .await;
    support::cleanup(admin, pool, schema).await;
    result.unwrap();
}

#[tokio::test]
async fn drain_claims_only_free_slots_and_fences_previous_owner() {
    let Some((admin, pool, schema)) = support::setup().await else {
        return;
    };
    let coord = PgCoord::new(pool.clone()).await.unwrap();
    let result = tokio::spawn(async move {
        let scope = "table:orders:write";
        let ttl = Duration::from_secs(60);
        let writer = ConcurrencyLimiter::acquire(&coord, scope, "writer", 32, ttl)
            .await
            .unwrap()
            .unwrap();
        let mut slots = Vec::new();
        coord
            .acquire_available(scope, "swap", 32, ttl, 32, &mut |l| slots.push(l))
            .await
            .unwrap();
        assert_eq!(slots.len(), 31);
        assert!(slots.iter().all(|l| l.key != writer.key));
        ConcurrencyLimiter::release(&coord, &writer).await.unwrap();
        coord
            .acquire_available(scope, "swap", 32, ttl, 1, &mut |l| slots.push(l))
            .await
            .unwrap();
        assert_eq!(slots.len(), 32);
        assert_eq!(slots[31].key, writer.key);
        assert!(slots[31].token > writer.token);
        assert!(matches!(
            ConcurrencyLimiter::release(&coord, &writer).await,
            Err(dse_core::Error::StaleToken)
        ));
        assert!(
            ConcurrencyLimiter::acquire(&coord, scope, "remote", 32, ttl)
                .await
                .unwrap()
                .is_none()
        );
        for lease in slots {
            ConcurrencyLimiter::release(&coord, &lease).await.unwrap();
        }
    })
    .await;
    support::cleanup(admin, pool, schema).await;
    result.unwrap();
}
