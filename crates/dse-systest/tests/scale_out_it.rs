#![cfg(feature = "it")]
//! Scenario I (roadmap stage 4): scale the workers 2 -> 5 -> 2 under load. Real `dse-server`
//! and `dse-worker` processes on 127.0.0.1 with PG coordination, 10 (short) or 20 CDC tables under a steady
//! Oracle write load, as in `chaos_it.rs` (shared code in `drill/drill.rs`).
//!
//! 1. Start 2 workers; once all streams run, load for `SCALE_WARMUP_SECS`.
//! 2. Start 3 more; cooperative rebalance (incumbents above `ceil(tables / 5) + 1` streams hand
//!    one off per renew interval at a safe point) must give each new worker at least one table
//!    lease within `SCALE_REBALANCE_LIMIT_SECS` (`rebalance_after`, asserted and reported).
//! 3. SIGTERM (sh builtin) the 3 workers holding the most tables; the 2 left must hold all
//!    within `SCALE_TAKEOVER_LIMIT_SECS` (`takeover_after`, asserted).
//!
//! `dse_lease` is sampled every second throughout: no table may have two holders. The end checks
//! are chaos_it's: `raw_v` equals Oracle row for row, no hole outside a SwitchSource hole, a free
//! write gate and no stuck work item.
//!
//! Run like chaos_it (runbook section 6) with `DSE_IT_SCALE_OUT=1` instead of `DSE_IT_CHAOS=1`
//! and `--test scale_out_it`; `DSE_IT_CHAOS_SEEDS` and `DSE_IT_CHAOS_STATE` apply too.

include!("drill/drill.rs");

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn scale_out_2_5_2() {
    let Some(env) = load_env("DSE_IT_SCALE_OUT") else {
        return;
    };
    #[allow(deprecated)]
    let _ = rustls::crypto::ring::default_provider().install_default();
    let seed = seeds()[0];
    eprintln!("[scale] ===== seed={seed} (replay with DSE_IT_CHAOS_SEEDS={seed}) =====");
    let report = run_round(&env, seed, Scenario::ScaleOut).await;
    eprintln!("[scale] seed={seed} PASSED: {report:?}");
}
