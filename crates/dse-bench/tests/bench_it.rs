//! Small end-to-end bench run against the local Oracle and Doris.
//!
//! `--features it`; Oracle variables as in dse-source-oracle's IT, Doris through
//! `DSE_DORIS_MYSQL_HOST` / `DSE_DORIS_MYSQL_PORT` / `DSE_DORIS_USER` /
//! `DSE_DORIS_PASSWORD`. `DSE_IT_BENCH_ROWS` (default 50,000) sizes the run.
//! Prints the markdown table (use `-- --nocapture`).

#![cfg(feature = "it")]

use dse_bench::{BenchConfig, doris_from_env, markdown_table, oracle_from_env, run};
use std::collections::HashMap;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn bench_small_run() {
    let env: HashMap<String, String> = std::env::vars().collect();
    let required = env.get("DSE_IT_REQUIRED").map(String::as_str) == Some("1");
    let Some(oracle) = oracle_from_env(&env) else {
        assert!(
            !required,
            "DSE_IT_REQUIRED=1 but Oracle env vars are missing"
        );
        return;
    };
    let doris = doris_from_env(&env);
    assert!(
        !required || doris.is_some(),
        "DSE_IT_REQUIRED=1 but DSE_DORIS_MYSQL_HOST is missing"
    );
    let rows = env
        .get("DSE_IT_BENCH_ROWS")
        .and_then(|v| v.parse().ok())
        .unwrap_or(50_000);
    let cfg = BenchConfig {
        rows,
        readers: vec![1, 2, 4],
        load_rows: 25_000,
        ..BenchConfig::default()
    };
    let m = run(&oracle, doris.as_ref(), &cfg).await.unwrap();
    println!("\n{}", markdown_table(&m));
    assert!(
        m.iter()
            .any(|x| x.stage == "oracle read" && x.parallel == 4)
    );
    if doris.is_some() {
        assert!(m.iter().any(|x| x.stage == "doris stream load"));
    }
    assert!(m.iter().all(|x| x.rows == rows));
}

fn targets() -> Option<(dse_bench::OracleTarget, Option<dse_bench::DorisTarget>)> {
    let env: HashMap<String, String> = std::env::vars().collect();
    let required = env.get("DSE_IT_REQUIRED").map(String::as_str) == Some("1");
    match oracle_from_env(&env) {
        Some(o) => Some((o, doris_from_env(&env))),
        None => {
            assert!(
                !required,
                "DSE_IT_REQUIRED=1 but Oracle env vars are missing"
            );
            None
        }
    }
}

/// many-tables with non-default metadata names in the Doris log tables.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn many_tables_small_run() {
    use dse_bench::cdc::{CdcBenchConfig, run_many_tables};
    use dse_core::meta_columns::{MetaColumn, MetaColumnNames};
    let Some((oracle, doris)) = targets() else {
        return;
    };
    let env: HashMap<String, String> = std::env::vars().collect();
    let get = |k: &str, d: u64| env.get(k).and_then(|v| v.parse().ok()).unwrap_or(d);
    let cfg = CdcBenchConfig {
        tables: get("DSE_IT_BENCH_TABLES", 10) as usize,
        duration: std::time::Duration::from_secs(get("DSE_IT_BENCH_SECS", 10)),
        ops_per_sec: get("DSE_IT_BENCH_OPS", 50) as u32,
        poll_interval: std::time::Duration::from_millis(500),
        meta_names: MetaColumnNames::with_overrides([
            (MetaColumn::SerialId, "chg_serial"),
            (MetaColumn::Op, "chg_op"),
            (MetaColumn::CdcCreatedAt, "chg_at"),
        ])
        .unwrap(),
        ..CdcBenchConfig::default()
    };
    let r = run_many_tables(&oracle, doris.as_ref(), &cfg)
        .await
        .unwrap();
    println!("\n{}", r.markdown(cfg.per_table_rows));
    assert_eq!(r.tables, cfg.tables);
    assert!(r.ops.iter().all(|n| *n > 0), "{:?}", r.ops);
    assert_eq!(r.loaded_rows, r.cdc_rows);
    // Every op writes one CDC row, updates two (B + U).
    assert_eq!(r.cdc_rows, r.ops[0] + 2 * r.ops[1] + r.ops[2]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cdc_probe_small_run() {
    use dse_bench::cdc::{CdcBenchConfig, probe_markdown, run_cdc_probe};
    let Some((oracle, _)) = targets() else { return };
    let list = |k: &str, d: Vec<usize>| {
        std::env::var(k)
            .ok()
            .map(|v| dse_bench::parse_counts(&v).unwrap())
            .unwrap_or(d)
    };
    let counts = list("DSE_IT_PROBE_COUNTS", vec![5, 30]);
    let small = counts == [5, 30];
    let cfg = CdcBenchConfig {
        probe_counts: counts,
        probe_groups: list("DSE_IT_PROBE_GROUPS", vec![10, 30]),
        probe_repeats: 5,
        ..CdcBenchConfig::default()
    };
    let (setup, m) = run_cdc_probe(&oracle, &cfg).await.unwrap();
    println!("\n{}", probe_markdown(setup, &m));
    assert_eq!(m[0].tables, 0, "connect-only baseline first");
    if small {
        assert!(m.iter().any(|x| x.tables == 30 && x.queries == 3));
    }
}
