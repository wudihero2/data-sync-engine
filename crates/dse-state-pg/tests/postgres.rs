#![cfg(feature = "it")]
mod support;
use dse_state_pg::PgStateStore;
#[tokio::test]
async fn common_and_strict() {
    let Some((admin, pool, schema)) = support::setup().await else {
        return;
    };
    let store = PgStateStore::new(pool.clone()).await.unwrap();
    let result = tokio::spawn(async move {
        dse_core::conformance::state_store(|| store.clone()).await;
        let tables = store.list_checkpoint_tables().await.unwrap();
        assert_eq!(tables, vec!["a", "b", "common_a", "common_b"]);
    })
    .await;
    support::cleanup(admin, pool, schema).await;
    result.unwrap();
}

/// A save of the same holder (equal token) that lands after a newer save must not regress the
/// checkpoint; a table created before `write_seq` existed is migrated in place and keeps its row.
#[tokio::test]
async fn delayed_equal_token_write_cannot_regress_and_old_tables_migrate() {
    use dse_core::traits::{Checkpoint, StateStore};
    use serde_json::json;
    let Some((admin, pool, schema)) = support::setup().await else {
        return;
    };
    // A table as created by the first migration only, with a row in it.
    sqlx::raw_sql(include_str!("../migrations/001.sql"))
        .execute(&pool)
        .await
        .unwrap();
    sqlx::raw_sql(
        "INSERT INTO dse_checkpoint(table_name,token,state) VALUES('old', 7, '{\"hw\":1}')",
    )
    .execute(&pool)
    .await
    .unwrap();
    let store = PgStateStore::new(pool.clone()).await.unwrap();
    let result = tokio::spawn({
        async move {
            let cp = |table: &str, state| Checkpoint {
                table: table.into(),
                token: 7,
                state,
            };
            assert_eq!(
                store.load("old").await.unwrap(),
                Some(cp("old", json!({"hw": 1})))
            );
            store
                .save_batch(&[cp("old", json!({"hw": 2}))])
                .await
                .unwrap();
            assert_eq!(
                store.load("old").await.unwrap(),
                Some(cp("old", json!({"hw": 2})))
            );

            // The first attempt took its sequence, then landed after a newer save.
            let delayed_seq = store.next_write_seq("t", 7);
            store
                .save_batch(&[cp("t", json!({"hw": 2}))])
                .await
                .unwrap();
            let delayed = store
                .save_batch_with_seqs(&[(cp("t", json!({"hw": 1})), delayed_seq)])
                .await;
            assert!(
                matches!(delayed, Err(dse_core::Error::StaleToken)),
                "{delayed:?}"
            );
            assert_eq!(
                store.load("t").await.unwrap(),
                Some(cp("t", json!({"hw": 2}))),
                "the delayed equal-token write regressed the checkpoint"
            );
            // A higher token still wins regardless of sequence.
            store
                .save_batch_with_seqs(&[(
                    Checkpoint {
                        token: 8,
                        ..cp("t", json!({"hw": 3}))
                    },
                    0,
                )])
                .await
                .unwrap();
        }
    })
    .await;
    support::cleanup(admin, pool, schema).await;
    result.unwrap();
}

#[tokio::test]
async fn concurrent_saves_isolate_stale_tables() {
    use dse_core::traits::{Checkpoint, StateStore};
    let Some((admin, pool, schema)) = support::setup().await else {
        return;
    };
    let store = PgStateStore::new(pool.clone()).await.unwrap();
    let cp = |table: &str, token| Checkpoint {
        table: table.into(),
        token,
        state: serde_json::json!({"token": token}),
    };
    store.save_batch(&[cp("a", 2)]).await.unwrap();
    let stale = [cp("a", 1)];
    let valid = [cp("b", 1)];
    let (a, b) = tokio::join!(store.save_batch(&stale), store.save_batch(&valid));
    let saved = store.load("b").await.unwrap();
    support::cleanup(admin, pool, schema).await;
    assert!(matches!(a, Err(dse_core::Error::StaleToken)));
    b.unwrap();
    assert_eq!(saved, Some(cp("b", 1)));
}
