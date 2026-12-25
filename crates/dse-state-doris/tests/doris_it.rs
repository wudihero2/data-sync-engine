//! Integration tests for `DorisStateStore` and `DorisConfigStore` against Apache Doris 4.1.5
//! (gated behind `--features it`).
//!
//! Environment variables:
//!   - `DSE_DORIS_MYSQL_HOST` (required, e.g. `127.0.0.1`)
//!   - `DSE_DORIS_MYSQL_PORT` (optional, default `9030`)
//!   - `DSE_DORIS_USER`       (required, e.g. `root`)
//!   - `DSE_DORIS_PASSWORD`   (optional, default empty string)
//!   - `DSE_IT_REQUIRED=1`    (panic instead of skip when required env vars are missing)
//!
//! Each test creates an isolated database named `dse_it_state_<unique>` and drops it
//! unconditionally via `DROP DATABASE IF EXISTS ... FORCE` when done.

#![cfg(feature = "it")]

use dse_core::Error;
use dse_core::conformance;
use dse_core::traits::{Checkpoint, ConfigStore, StateStore};
use dse_state_doris::{
    DorisConfigStore, DorisConsoleStores, DorisMetaOptions, DorisStateStore, doris_pool_opts,
};
use mysql_async::Pool;
use mysql_async::prelude::Queryable;
use serde_json::json;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

static DB_COUNTER: AtomicU64 = AtomicU64::new(0);

struct DorisItEnv {
    host: String,
    port: u16,
    user: String,
    password: String,
}

fn load_env() -> Option<DorisItEnv> {
    let required = std::env::var("DSE_IT_REQUIRED").ok().as_deref() == Some("1");
    let get_req = |name: &str| -> Option<String> {
        match std::env::var(name).ok().filter(|v| !v.is_empty()) {
            Some(v) => Some(v),
            None if required => panic!("DSE_IT_REQUIRED=1 but missing required env var {name}"),
            None => None,
        }
    };

    let host = get_req("DSE_DORIS_MYSQL_HOST")?;
    let user = get_req("DSE_DORIS_USER")?;
    let port: u16 = std::env::var("DSE_DORIS_MYSQL_PORT")
        .ok()
        .filter(|v| !v.is_empty())
        .map(|s| s.parse().expect("valid DSE_DORIS_MYSQL_PORT"))
        .unwrap_or(9030);
    let password = std::env::var("DSE_DORIS_PASSWORD").unwrap_or_default();

    Some(DorisItEnv {
        host,
        port,
        user,
        password,
    })
}

fn make_pool(env: &DorisItEnv) -> Pool {
    Pool::new(doris_pool_opts(
        env.host.clone(),
        env.port,
        env.user.clone(),
        Some(env.password.clone()),
    ))
}

fn unique_db_name() -> String {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let seq = DB_COUNTER.fetch_add(1, Ordering::Relaxed);
    format!(
        "dse_it_state_{}_{}_{}",
        std::process::id(),
        nanos % 1_000_000_000,
        seq
    )
}

async fn create_temp_db(pool: &Pool, db: &str) {
    let mut conn = pool.get_conn().await.expect("connect to Doris FE");
    conn.query_drop(format!("CREATE DATABASE `{db}`"))
        .await
        .expect("create temporary dse_it_state_ database");
}

async fn drop_temp_db(pool: &Pool, db: &str) {
    if let Ok(mut conn) = pool.get_conn().await {
        let _ = conn
            .query_drop(format!("DROP DATABASE IF EXISTS `{db}` FORCE"))
            .await;
    }
}

#[tokio::test]
async fn state_store_common_conformance() {
    let Some(env) = load_env() else { return };
    let pool = make_pool(&env);
    let db = unique_db_name();
    create_temp_db(&pool, &db).await;

    let opts = DorisMetaOptions::default().with_database(&db);
    let store = DorisStateStore::new(pool.clone(), opts)
        .await
        .expect("init DorisStateStore");

    let run = tokio::spawn({
        let store = store.clone();
        async move {
            conformance::state_store(|| store.clone()).await;
        }
    })
    .await;

    drop_temp_db(&pool, &db).await;
    let _ = pool.disconnect().await;
    run.expect("state_store conformance suite panicked");
}

#[tokio::test]
async fn state_store_per_table_report_u64_max_and_json_escaping() {
    let Some(env) = load_env() else { return };
    let pool = make_pool(&env);
    let db = unique_db_name();
    create_temp_db(&pool, &db).await;

    let opts = DorisMetaOptions::default().with_database(&db);
    let store = DorisStateStore::new(pool.clone(), opts)
        .await
        .expect("init DorisStateStore");

    let run = tokio::spawn({
        let store = store.clone();
        async move {
            let good_max = Checkpoint {
                table: "mfg__lot_hist".into(),
                token: u64::MAX,
                state: json!({
                    "hw": 999,
                    "note": "quote ' and backslash \\ and 中文",
                    "holes": [{"id": 5, "first_seen": 10}]
                }),
            };
            let bad_empty = Checkpoint {
                table: String::new(),
                token: 1,
                state: json!(1),
            };
            let good_other = Checkpoint {
                table: "mes__work_order".into(),
                token: 42,
                state: json!({"hw": 10}),
            };

            let report = store
                .save_batch_report(&[good_max.clone(), bad_empty, good_other.clone()])
                .await;
            assert_eq!(report.len(), 3);
            assert!(report[0].result.is_ok());
            assert!(matches!(report[1].result, Err(Error::InvalidInput(_))));
            assert!(report[2].result.is_ok());

            // Stale write with u64::MAX - 1 must NOT overwrite u64::MAX
            let stale = Checkpoint {
                table: "mfg__lot_hist".into(),
                token: u64::MAX - 1,
                state: json!({"hw": 1}),
            };
            let r2 = store.save_batch_report(&[stale]).await;
            assert!(r2[0].result.is_ok());
            assert_eq!(store.load("mfg__lot_hist").await.unwrap(), Some(good_max));
            assert_eq!(
                store.load("mes__work_order").await.unwrap(),
                Some(good_other)
            );
            assert_eq!(store.load("nonexistent").await.unwrap(), None);
        }
    })
    .await;

    drop_temp_db(&pool, &db).await;
    let _ = pool.disconnect().await;
    run.expect("state_store_per_table_report panicked");
}

#[tokio::test]
async fn config_store_conformance() {
    let Some(env) = load_env() else { return };
    let pool = make_pool(&env);
    let db = unique_db_name();
    create_temp_db(&pool, &db).await;

    let opts = DorisMetaOptions::default().with_database(&db);
    let store = DorisConfigStore::new(pool.clone(), opts)
        .await
        .expect("init DorisConfigStore");

    let run = tokio::spawn({
        let store = store.clone();
        async move {
            conformance::config_store(|| store.clone()).await;
        }
    })
    .await;

    drop_temp_db(&pool, &db).await;
    let _ = pool.disconnect().await;
    run.expect("config_store conformance suite panicked");
}

#[tokio::test]
async fn config_store_single_leader_serializes_concurrent_puts() {
    let Some(env) = load_env() else { return };
    let pool = make_pool(&env);
    let db = unique_db_name();
    create_temp_db(&pool, &db).await;

    let opts = DorisMetaOptions::default().with_database(&db);
    let store = DorisConfigStore::new(pool.clone(), opts)
        .await
        .expect("init DorisConfigStore");

    let run = tokio::spawn({
        let store = store.clone();
        async move {
            let initial = store
                .put("source:MFGA", None, json!({"tz": "Asia/Taipei"}))
                .await
                .unwrap();
            assert_eq!(initial.version, 1);
            let ver_after_init = store.config_version().await.unwrap();
            assert_eq!(ver_after_init, 1);

            let mut tasks = tokio::task::JoinSet::new();
            for i in 0..8u64 {
                let s = store.clone();
                tasks.spawn(
                    async move { s.put("source:MFGA", Some(1), json!({"winner": i})).await },
                );
            }
            let mut successes = 0usize;
            let mut conflicts = 0usize;
            while let Some(res) = tasks.join_next().await {
                match res.unwrap() {
                    Ok(entry) => {
                        assert_eq!(entry.version, 2);
                        successes += 1;
                    }
                    Err(Error::Conflict) => conflicts += 1,
                    Err(other) => panic!("unexpected error: {other}"),
                }
            }
            assert_eq!(successes, 1);
            assert_eq!(conflicts, 7);
            assert_eq!(store.config_version().await.unwrap(), 2);
            let final_entry = store.get("source:MFGA").await.unwrap().unwrap();
            assert_eq!(final_entry.version, 2);
        }
    })
    .await;

    drop_temp_db(&pool, &db).await;
    let _ = pool.disconnect().await;
    run.expect("config_store_single_leader_serializes_concurrent_puts panicked");
}

/// A save whose first attempt is delayed until after a newer save of the same holder (equal
/// token) must not regress the checkpoint. A table created before `write_seq` still works.
#[tokio::test]
async fn delayed_equal_token_write_cannot_regress_and_legacy_tables_still_work() {
    let Some(env) = load_env() else { return };
    let pool = make_pool(&env);
    let db = unique_db_name();
    create_temp_db(&pool, &db).await;

    let run = tokio::spawn({
        let pool = pool.clone();
        let db = db.clone();
        async move {
            let opts = DorisMetaOptions::default().with_database(&db);
            let store = DorisStateStore::new(pool.clone(), opts)
                .await
                .expect("init DorisStateStore");
            let cp = |state| Checkpoint {
                table: "mfg__lot_hist".into(),
                token: 7,
                state,
            };
            // The first attempt's statement is built (and its sequence taken) but lands late.
            let delayed_seq = store.next_write_seq_for(&cp(json!({"hw": 1})));
            let delayed_sql = store
                .checkpoint_insert_sql(&cp(json!({"hw": 1})), delayed_seq)
                .unwrap();
            store.save_batch(&[cp(json!({"hw": 2}))]).await.unwrap();
            let mut conn = pool.get_conn().await.unwrap();
            conn.query_drop(delayed_sql).await.unwrap();
            assert_eq!(
                store.load("mfg__lot_hist").await.unwrap(),
                Some(cp(json!({"hw": 2}))),
                "the delayed equal-token write regressed the checkpoint"
            );

            // A table created by an older version (sequence column `token`).
            let mut legacy = DorisMetaOptions::default().with_database(&db);
            legacy.checkpoint_table = "dse_checkpoint_legacy".into();
            conn.query_drop(format!(
                "CREATE TABLE `{db}`.`dse_checkpoint_legacy` (\
                    `table_name` VARCHAR(256) NOT NULL, `token` LARGEINT NOT NULL, \
                    `state` STRING NOT NULL, \
                    `updated_at` DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6)) \
                 UNIQUE KEY (`table_name`) DISTRIBUTED BY HASH (`table_name`) BUCKETS 1 \
                 PROPERTIES (\"replication_num\" = \"1\", \
                    \"enable_unique_key_merge_on_write\" = \"true\", \
                    \"function_column.sequence_col\" = \"token\")"
            ))
            .await
            .unwrap();
            let old = DorisStateStore::new(pool.clone(), legacy)
                .await
                .expect("legacy table is accepted");
            old.save_batch(&[cp(json!({"hw": 3}))]).await.unwrap();
            assert_eq!(
                old.load("mfg__lot_hist").await.unwrap(),
                Some(cp(json!({"hw": 3})))
            );
        }
    })
    .await;

    drop_temp_db(&pool, &db).await;
    let _ = pool.disconnect().await;
    run.expect("delayed write test panicked");
}

/// The four console stores pass the shared conformance suites on live Doris; all four use
/// distinct tables (`dse_audit`, `dse_session`, `dse_api_token`, `dse_approval`) and share
/// one temporary database that is created and dropped once.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn console_stores_conformance() {
    let Some(env) = load_env() else { return };
    let pool = make_pool(&env);
    let db = unique_db_name();
    create_temp_db(&pool, &db).await;
    let opts = DorisMetaOptions::default().with_database(&db);
    let stores = DorisConsoleStores::new(pool.clone(), &opts)
        .await
        .expect("create console tables");
    let run = tokio::spawn({
        let s = stores.clone();
        async move {
            // Four suites on four disjoint tables in one temporary database; run them together
            // (four clients in total) rather than back to back.
            tokio::join!(
                conformance::audit_store(|| s.audit_store()),
                conformance::session_store(|| s.session_store()),
                conformance::api_token_store(|| s.api_token_store()),
                conformance::approval_store(|| s.approval_store()),
            );
        }
    })
    .await;
    drop_temp_db(&pool, &db).await;
    let _ = pool.disconnect().await;
    run.expect("console store conformance suites panicked");
}

/// Multi-chunk payloads above `INLINE_THRESHOLD_BYTES` round-trip through chunked rows in
/// `dse_blob_chunk` while preserving MOW fencing (`token`, `write_seq`) and ConfigStore
/// version CAS semantics. (The >4 MiB size path is also exercised offline through both
/// stores in `dse_state_doris::tests::state_store_and_config_store_over_4mib_round_trip`.)
#[tokio::test]
async fn state_store_and_config_store_large_payload_round_trip() {
    let Some(env) = load_env() else { return };
    let pool = make_pool(&env);
    let t0 = std::time::Instant::now();
    let db = unique_db_name();
    create_temp_db(&pool, &db).await;

    let opts = DorisMetaOptions::default().with_database(&db);
    let state_store = DorisStateStore::new(pool.clone(), opts.clone())
        .await
        .expect("init DorisStateStore");
    let config_store = DorisConfigStore::new(pool.clone(), opts)
        .await
        .expect("init DorisConfigStore");

    let run = tokio::spawn(async move {
        // ~430 KiB JSON: well above INLINE_THRESHOLD_BYTES (64 KiB) and spans 4 chunks at
        // production BLOB_CHUNK_BYTES (120 KiB), exercising multi-chunk write, MOW fencing,
        // CAS, and reassembly against live Doris without writing ~80 sequential chunk INSERTs.
        let work: Vec<_> = (0..1_300)
            .map(|i| {
                json!({
                    "split": {
                        "id": i,
                        "table": format!("mfg__lot_hist_{}", i % 50),
                        "payload": format!("entry-{i}-quote'and\\slash\n中文-{}", "x".repeat(220))
                    },
                    "done": i % 3 == 0
                })
            })
            .collect();
        let big_snapshot = json!({
            "format": 1,
            "term": 7,
            "work": work,
        });
        let serialized_len = serde_json::to_string(&big_snapshot).unwrap().len();
        assert!(
            serialized_len > 3 * dse_state_doris::BLOB_CHUNK_BYTES,
            "test payload ({serialized_len} B) must span at least 4 chunks (> {} B)",
            3 * dse_state_doris::BLOB_CHUNK_BYTES
        );

        eprintln!(
            "[large] payload built ({serialized_len} B) {:?}",
            t0.elapsed()
        );
        let cp = Checkpoint {
            table: ".dse-meta-leader-snapshot".into(),
            token: 7,
            state: big_snapshot.clone(),
        };
        state_store
            .save_batch(std::slice::from_ref(&cp))
            .await
            .expect("save multi-chunk checkpoint");

        eprintln!("[large] ckpt saved {:?}", t0.elapsed());
        // Lower-token stale write must not overwrite the large chunked checkpoint.
        let stale = Checkpoint {
            table: ".dse-meta-leader-snapshot".into(),
            token: 6,
            state: json!({"term": 6}),
        };
        state_store
            .save_batch(&[stale])
            .await
            .expect("stale save acknowledged by MOW");
        assert_eq!(
            state_store.load(".dse-meta-leader-snapshot").await.unwrap(),
            Some(cp)
        );

        eprintln!("[large] stale+load {:?}", t0.elapsed());
        // Large ConfigStore entry round-trips and enforces CAS version checks.
        let v1 = config_store
            .put("large:snapshot", None, big_snapshot.clone())
            .await
            .expect("put 4+ MiB config value");
        assert_eq!(v1.version, 1);
        assert!(matches!(
            config_store.put("large:snapshot", None, json!(1)).await,
            Err(Error::Conflict)
        ));
        let loaded = config_store
            .get("large:snapshot")
            .await
            .unwrap()
            .expect("large config present");
        assert_eq!(loaded.version, 1);
        assert_eq!(loaded.value, big_snapshot);

        eprintln!("[large] config put/get {:?}", t0.elapsed());
        // Transition back to an inline value under CAS.
        let v2 = config_store
            .put("large:snapshot", Some(1), json!({"compact": true}))
            .await
            .expect("cas update to inline value");
        assert_eq!(v2.version, 2);
        assert_eq!(
            config_store
                .get("large:snapshot")
                .await
                .unwrap()
                .unwrap()
                .value,
            json!({"compact": true})
        );
    })
    .await;

    drop_temp_db(&pool, &db).await;
    let _ = pool.disconnect().await;
    run.expect("large payload round-trip test panicked");
}

/// Concurrent single-table saves to the same table with different tokens coalesce within the
/// batching window and the higher fencing token always wins; `ConfigStore::get_many` with
/// fixed-bucket binds works across varied key counts on live Doris.
#[tokio::test]
async fn coalesced_concurrent_saves_higher_token_wins_and_get_many_binds() {
    let Some(env) = load_env() else { return };
    let pool = make_pool(&env);
    let t0 = std::time::Instant::now();
    let db = unique_db_name();
    create_temp_db(&pool, &db).await;

    let opts = DorisMetaOptions::default().with_database(&db);
    let state_store = DorisStateStore::new(pool.clone(), opts.clone())
        .await
        .expect("init DorisStateStore");
    let config_store = DorisConfigStore::new(pool.clone(), opts)
        .await
        .expect("init DorisConfigStore");

    eprintln!("[coalesce] setup {:?}", t0.elapsed());
    let run = tokio::spawn(async move {
        // Two concurrent saves to the same table with different tokens (lower first, then higher).
        let low = Checkpoint {
            table: "mfg__coalesce_same".into(),
            token: 5,
            state: json!({"hw": 50}),
        };
        let high = Checkpoint {
            table: "mfg__coalesce_same".into(),
            token: 9,
            state: json!({"hw": 90}),
        };
        let (r1, r2) = tokio::join!(
            state_store.save_batch(std::slice::from_ref(&low)),
            state_store.save_batch(std::slice::from_ref(&high)),
        );
        r1.expect("low token save");
        r2.expect("high token save");
        assert_eq!(
            state_store.load("mfg__coalesce_same").await.unwrap(),
            Some(high)
        );

        eprintln!("[coalesce] first pair {:?}", t0.elapsed());
        // Reverse arrival order (higher first, then lower): higher token must still win.
        let newer = Checkpoint {
            table: "mfg__coalesce_same".into(),
            token: 12,
            state: json!({"hw": 120}),
        };
        let stale = Checkpoint {
            table: "mfg__coalesce_same".into(),
            token: 10,
            state: json!({"hw": 100}),
        };
        let (r3, r4) = tokio::join!(
            state_store.save_batch(std::slice::from_ref(&newer)),
            state_store.save_batch(std::slice::from_ref(&stale)),
        );
        r3.expect("newer token save");
        r4.expect("stale token save");
        assert_eq!(
            state_store.load("mfg__coalesce_same").await.unwrap(),
            Some(newer)
        );

        // Live `get_many` with fixed-bucket prepared binds across varied sizes (1, 17, 70).
        eprintln!("[coalesce] second pair {:?}", t0.elapsed());
        // 70 looked-up keys reach every IN bucket (16, 64, 256). Every `put` is serialized by the
        // store's write lock and costs about 0.8 s on live Doris, so only seven of the keys
        // exist, placed at bucket edges and the ends; the rest must come back as `None`, in
        // order. Binds, ordering and missing-key handling over 3,000 keys are asserted by the
        // offline mock test.
        let keys: Vec<String> = (0..70usize)
            .map(|i| format!("sync_table:live_{i:03}"))
            .collect();
        let present = [0usize, 15, 16, 32, 63, 64, 69];
        for &i in &present {
            config_store
                .put(&keys[i], None, json!({"idx": i}))
                .await
                .expect("put config");
        }
        eprintln!("[coalesce] seeded {:?}", t0.elapsed());
        for size in [1usize, 17, 70] {
            let got = config_store
                .get_many(&keys[..size])
                .await
                .expect("get_many");
            assert_eq!(got.len(), size);
            for (i, entry) in got.iter().enumerate() {
                if present.contains(&i) {
                    assert_eq!(entry.as_ref().unwrap().value, json!({"idx": i}));
                } else {
                    assert!(entry.is_none(), "key {i} must be missing");
                }
            }
        }
        let mixed = config_store
            .get_many(&[
                keys[0].clone(),
                "sync_table:missing".into(),
                keys[0].clone(),
            ])
            .await
            .expect("get_many mixed");
        assert_eq!(mixed.len(), 3);
        assert_eq!(mixed[0], mixed[2]);
        assert!(mixed[1].is_none());
    })
    .await;

    drop_temp_db(&pool, &db).await;
    let _ = pool.disconnect().await;
    run.expect("coalesced concurrent saves / get_many test panicked");
}

#[tokio::test]
async fn short_circuit_point_lookups_and_existing_table_upgrade() {
    let Some(env) = load_env() else { return };
    let pool = make_pool(&env);
    let db = unique_db_name();
    create_temp_db(&pool, &db).await;

    let opts = DorisMetaOptions::default().with_database(&db);
    let run = tokio::spawn({
        let pool = pool.clone();
        let db = db.clone();
        let opts = opts.clone();
        async move {
            let _state = DorisStateStore::new(pool.clone(), opts.clone())
                .await
                .expect("init DorisStateStore");
            let _cfg = DorisConfigStore::new(pool.clone(), opts.clone())
                .await
                .expect("init DorisConfigStore");
            let _console = DorisConsoleStores::new(pool.clone(), &opts)
                .await
                .expect("init DorisConsoleStores");

            let mut conn = pool.get_conn().await.expect("connect");

            // 1. All 6 hot point-lookup queries on newly created MOW tables must use SHORT-CIRCUIT.
            let queries = [
                (
                    "dse_checkpoint",
                    format!(
                        "EXPLAIN SELECT CAST(`token` AS CHAR), `state` FROM `{db}`.`dse_checkpoint` WHERE `table_name` = 't1'"
                    ),
                ),
                (
                    "dse_config",
                    format!(
                        "EXPLAIN SELECT CAST(`version` AS CHAR), `value` FROM `{db}`.`dse_config` WHERE `config_key` = 'k1'"
                    ),
                ),
                (
                    "dse_config_meta",
                    format!(
                        "EXPLAIN SELECT CAST(`config_version` AS CHAR) FROM `{db}`.`dse_config_meta` WHERE `meta_key` = 'global'"
                    ),
                ),
                (
                    "dse_approval",
                    format!(
                        "EXPLAIN SELECT `id`, `action` FROM `{db}`.`dse_approval` WHERE `id` = 1"
                    ),
                ),
                (
                    "dse_session",
                    format!(
                        "EXPLAIN SELECT `token_hash`, `username` FROM `{db}`.`dse_session` WHERE `token_hash` = 'abc'"
                    ),
                ),
                (
                    "dse_api_token",
                    format!(
                        "EXPLAIN SELECT `id`, `name` FROM `{db}`.`dse_api_token` WHERE `id` = 1"
                    ),
                ),
            ];
            for (name, sql) in queries {
                let rows: Vec<String> = conn.query(&sql).await.expect("EXPLAIN");
                let has_sc = rows.iter().any(|l| l.to_ascii_uppercase().contains("SHORT-CIRCUIT"));
                assert!(
                    has_sc,
                    "expected SHORT-CIRCUIT plan for {name}, got:\n{}",
                    rows.join("\n")
                );
            }

            // 2. Existing legacy checkpoint table without store_row_column is idempotently upgraded
            //    at bootstrap while preserving existing rows and write_seq fencing semantics.
            let legacy_tbl = "dse_checkpoint_legacy";
            conn.query_drop(format!(
                "CREATE TABLE `{db}`.`{legacy_tbl}` (\
                    `table_name` VARCHAR(256) NOT NULL, \
                    `token` LARGEINT NOT NULL, \
                    `write_seq` LARGEINT NOT NULL, \
                    `state` STRING NOT NULL, \
                    `updated_at` DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6)\
                 ) UNIQUE KEY (`table_name`) \
                 DISTRIBUTED BY HASH (`table_name`) BUCKETS 4 \
                 PROPERTIES (\
                    \"replication_num\" = \"1\", \
                    \"enable_unique_key_merge_on_write\" = \"true\", \
                    \"function_column.sequence_col\" = \"write_seq\"\
                 )"
            ))
            .await
            .expect("create legacy checkpoint table");

            let seed_write_seq: u128 = (5u128 << 64) | 1;
            conn.query_drop(format!(
                "INSERT INTO `{db}`.`{legacy_tbl}` (`table_name`, `token`, `write_seq`, `state`) \
                 VALUES ('legacy_t', 5, {seed_write_seq}, '{{\"hw\":50}}')"
            ))
            .await
            .expect("seed legacy row");

            let before_ex: Vec<String> = conn
                .query(format!(
                    "EXPLAIN SELECT CAST(`token` AS CHAR), `state` FROM `{db}`.`{legacy_tbl}` WHERE `table_name` = 'legacy_t'"
                ))
                .await
                .expect("EXPLAIN before upgrade");
            assert!(
                !before_ex
                    .iter()
                    .any(|l| l.to_ascii_uppercase().contains("SHORT-CIRCUIT")),
                "legacy table without store_row_column should not use SHORT-CIRCUIT yet"
            );

            let mut legacy_opts = opts.clone();
            legacy_opts.checkpoint_table = legacy_tbl.to_string();
            let upgraded = DorisStateStore::new(pool.clone(), legacy_opts.clone())
                .await
                .expect("upgrade legacy DorisStateStore");

            // Wait briefly for Doris async SCHEMA_CHANGE to finish (typically < 1 s).
            let mut is_sc = false;
            for _ in 0..30 {
                let after_ex: Vec<String> = conn
                    .query(format!(
                        "EXPLAIN SELECT CAST(`token` AS CHAR), `state` FROM `{db}`.`{legacy_tbl}` WHERE `table_name` = 'legacy_t'"
                    ))
                    .await
                    .expect("EXPLAIN after upgrade");
                if after_ex
                    .iter()
                    .any(|l| l.to_ascii_uppercase().contains("SHORT-CIRCUIT"))
                {
                    is_sc = true;
                    break;
                }
                tokio::time::sleep(std::time::Duration::from_millis(250)).await;
            }
            assert!(
                is_sc,
                "upgraded legacy table did not switch to SHORT-CIRCUIT within 7.5 s"
            );

            // Existing row is readable and write_seq fencing still rejects stale tokens.
            let loaded = upgraded
                .load("legacy_t")
                .await
                .expect("load legacy_t")
                .expect("legacy_t present");
            assert_eq!(loaded.token, 5);
            assert_eq!(loaded.state, json!({"hw": 50}));

            let stale = Checkpoint {
                table: "legacy_t".into(),
                token: 4,
                state: json!({"hw": 10}),
            };
            let _ = upgraded.save_batch(&[stale]).await;
            assert_eq!(
                upgraded.load("legacy_t").await.unwrap().unwrap().token,
                5,
                "stale token must not overwrite existing checkpoint after rowstore upgrade"
            );

            // Second bootstrap is an idempotent no-op.
            let _second = DorisStateStore::new(pool.clone(), legacy_opts)
                .await
                .expect("idempotent second DorisStateStore::new");
        }
    })
    .await;

    drop_temp_db(&pool, &db).await;
    let _ = pool.disconnect().await;
    run.expect("short_circuit_point_lookups_and_existing_table_upgrade panicked");
}
