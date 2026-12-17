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
