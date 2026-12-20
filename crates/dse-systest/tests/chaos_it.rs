#![cfg(feature = "it")]
//! Failure drill (roadmap stages 4 and 6): real `dse-server` and three real `dse-worker`
//! processes on 127.0.0.1 with PG coordination, 10 (short) or 20 CDC tables under a steady Oracle write load
//! (inserts, updates including unique-key changes, deletes), and a seeded random schedule of:
//!
//! - SIGKILL + restart of workers, the first one aimed at the worker holding the most table
//!   leases while the load is applying;
//! - a two-person approved DataInit on one table and a SwitchSource (MFGA -> MFGB, light) on
//!   another, each followed by a SIGKILL of a worker while the job runs;
//! - SIGSTOP of one worker for longer than the lease TTL, then SIGCONT: its table leases must be
//!   taken over (new fencing tokens) before it resumes, so it is fenced as a stale holder.
//!
//! At the end the load stops and the test waits for convergence, then checks for every table:
//! Doris `raw_v` equals the Oracle source exactly (row count and a per-row hash of every row),
//! no open hole outside a SwitchSource hole, the write gate is free (no active swap lease or
//! write slot), and no work item is stuck (DataInit / SwitchSource done; every unfinished
//! `cdc_stream` item is leased by a live worker).
//!
//! `DSE_IT_CHAOS_STATE=pg|doris|s3` (default `pg`) picks where the workers keep checkpoints;
//! coordination stays on PG. `doris` uses a random `dse_it_chaos_state_*` meta database, `s3`
//! the dev bucket (`DSE_S3_*`) with run-unique table names, so every checkpoint path
//! `checkpoints/<table>/` is new; it is read and removed through the SeaweedFS filer
//! (`DSE_IT_CHAOS_S3_FILER`, default: the S3 endpoint with port 19001). A sampler reads every
//! checkpoint from the chosen store every few seconds; at the end every table's checkpoint must be
//! readable and no checkpoint may have gone backwards (fencing token, or `(epoch, hw)`).
//!
//! The seed of each round is printed (`[chaos] seed=...`); replay a failure with
//! `DSE_IT_CHAOS_SEEDS=<seed>` (the seed fixes the event schedule and the load; targets such as
//! "the worker with the most leases" depend on the lease layout at that moment). Without it two
//! random seeds run. Everything created (PG schema,
//! `dse_it_chaos_*` Doris databases, Oracle tables in the random `DSE_IT_*` owners, processes) is
//! removed also on failure; the Oracle users are dropped by `with-oracle-users.sh`.
//!
//! Run (same environment preparation as the default mode of `scripts/systest.sh`: `dev/.env`,
//! `DSE_PG_URL` / Doris host rewritten for the container), from the repository root:
//!
//! ```sh
//! DSE_IT_CHAOS=1 [DSE_IT_CHAOS_SEEDS=11,42] \
//! crates/dse-source-oracle/it/with-oracle-users.sh \
//!   crates/dse-pipeline/it/as-mfgb.sh \
//!   crates/dse-source-oracle/it/with-oracle-users.sh \
//!   dev/it/run-oracle-it.sh dse-systest -- --test chaos_it -- --nocapture
//! ```

include!("drill/drill.rs");

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn chaos_drill() {
    let Some(env) = load_env("DSE_IT_CHAOS") else {
        return;
    };
    #[allow(deprecated)]
    let _ = rustls::crypto::ring::default_provider().install_default();
    for seed in seeds() {
        eprintln!("[chaos] ===== seed={seed} (replay with DSE_IT_CHAOS_SEEDS={seed}) =====");
        let report = run_round(&env, seed, Scenario::Chaos).await;
        eprintln!("[chaos] seed={seed} PASSED: {report:?}");
    }
}
