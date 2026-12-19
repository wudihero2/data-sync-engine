# Remaining batch handoff

No commits made by this worker. Runtime/shutdown/rebalance commits remain coordinator-owned.

## File inventory

- `Cargo.lock`: Dependency resolution for the batch.
- `crates/dse-bench/tests/datainit_it.rs`: Report snapshot planning duration separately from DataInit wall time.
- `crates/dse-pipeline/Cargo.toml`: Add purge guard dependency.
- `crates/dse-pipeline/src/bootstrap.rs`: Name logical table and missing mirror in schema errors.
- `crates/dse-pipeline/src/context.rs`: Share swap adapter and expose archive rotation through SinkAdmin.
- `crates/dse-pipeline/src/datainit.rs`: Persist archive drop intents and receipts; test intent durability on failure.
- `crates/dse-pipeline/src/hooks.rs`: Add backward-compatible epoch-aware purge bounds callback.
- `crates/dse-pipeline/src/runners.rs`: Scope replay guard to serial epoch and rotate incremental DataInit backups.
- `crates/dse-pipeline/src/source.rs`: Use pooled Oracle checkout and bounded exact snapshot planning with sampled fallback.
- `crates/dse-pipeline/src/switch.rs`: Mark switch timestamp before saving checkpoint for Q56 closure.
- `crates/dse-pipeline/tests/fake_pipeline.rs`: Exercise epoch-scoped replay guards.
- `crates/dse-pipeline/tests/switch_sim.rs`: Verify switch-hole deadline closure without missing rows.
- `crates/dse-purge-doris/src/backup.rs`: Only backup_base_table_name and its naming test changed: accept UUID archive suffixes.
- `crates/dse-sink-doris/Cargo.toml`: Add serde and tracing for archive records and events.
- `crates/dse-sink-doris/src/ddl.rs`: Eliminate nested pool checkout deadlock during concurrent bootstrap.
- `crates/dse-sink-doris/src/lib.rs`: Bound shared SQL and HTTP concurrency; configurable default 32.
- `crates/dse-sink-doris/src/swap.rs`: Plan and execute retained backup archival/expired drops; canonical marker compatibility.
- `crates/dse-sink-doris/tests/swap_it.rs`: Add archive retention, capacity refusal and expiry integration coverage (not yet run).
- `crates/dse-source-oracle/src/config.rs`: Bounded credential-aware Oracle pool, cleanup/discard rules and timed planner cancellation.
- `crates/dse-source-oracle/src/planner.rs`: Optional exact index range count without partition oversplitting; preserve legacy defaults.
- `crates/dse-source-oracle/src/purge.rs`: Route Oracle operations through pooled checkout.
- `crates/dse-source-oracle/src/reader.rs`: Use pooled connections for readers and bounded planning.
- `crates/dse-source-oracle/src/sql.rs`: Permit one-range index NTILE planning.
- `crates/dse-source-oracle/tests/oracle_it.rs`: Pool reuse/reset/rollback/discard tests and new exact split balance assertions.
- `crates/dse-systest/tests/scale_it.rs`: Per-table lag, stage/counter reporting, configurable caps, preserved logs and shell-builtin SIGTERM.
- `crates/dse-worker/src/config.rs`: Document connection budget and set Doris default to 32.
- `crates/dse-worker/src/main.rs`: Share bounded Doris SQL client across pipeline, DQ and purge.
- `crates/dse-worker/src/metrics.rs`: Expose Oracle split/row/empty/MAX counters.
- `crates/dse-worker/src/pipeline_executor.rs`: Oracle pool/permit wiring, approval verification, epoch guards and contextual mirror errors; preserve committed request_drain.
- `crates/dse-worker/src/stores.rs`: Bound Doris metadata SQL pool with configured limit.
- `scripts/systest.sh`: Guard VM available memory and BE 90 percent limit while preserving disk guard.
- `docs/bench/scale-300-capped-recheck-2026-12-19.md`: Recorded scale measurement; filename identifies experiment.
- `docs/bench/scale-300-oracle8-2026-12-18.md`: Recorded scale measurement; filename identifies experiment.
- `docs/bench/scale-300-pool-capped-2026-12-19.md`: Recorded scale measurement; filename identifies experiment.
- `docs/bench/scale-300-pool-capped-fixed-2026-12-19.md`: Recorded scale measurement; filename identifies experiment.
- `docs/bench/scale-300-pool8-2026-12-19.md`: Recorded scale measurement; filename identifies experiment.
- `docs/bench/round2-memory-investigation.md`: BE memory observations and configurable connection budget.

## Incomplete and deferred

PG pool 32, control/config caching, config-version contention removal and checkpoint batching are NOT implemented. No new 32-cap/18-GiB VM scale run has been performed. Last eight-cap recheck: pre p50/p95/p99 43.65/95.92/109.91 s; post 78.21/203.36/257.41 s; 14/60 convergence; guard clear. Targets not met.

Planner and archive work already exists in this batch but is incomplete: exact planner Oracle IT, timeout/fallback behavior and archive Doris IT need live validation; planning benchmark is not rerun. Earlier Oracle pool IT passed before planner additions. Archive drop intent/receipt local tests exist, but partial-drop receipt reconciliation is not implemented. Sink now emits canonical markers; legacy marker cleanup compatibility still needs review. The small mirror diagnostic and SIGTERM items are implemented; mirror unit test passed. Coordinator assigned remaining planner/archive/small-item completion to claude; do not present these as fully validated.

The previous library-test tool output expired, so it was not assumed passing; a fresh run is recorded in target/batch-lib-tests.log. Workspace Clippy and fresh test outcomes will be appended below.

## Final validation

Workspace `cargo fmt --all -- --check` passed (owned crates formatted with `-p` only). Workspace `cargo clippy --workspace --all-targets --all-features -- -D warnings` passed. Fresh library suites passed: pipeline 8, purge-doris 19, sink-doris 30, source-oracle 49, worker 19; fake_pipeline 4 and switch_sim 4 also passed (133 tests total). No live tests were started during the coordinator's restart hold. The batch includes partial planner/archive work explicitly listed above for the next worker; it is not a claim that those integration paths or performance targets are complete.

`docs/bench/batch-handoff-2026-12-19.md` is this file-by-file inventory and validation/deferred-work report.

## Validation and fixes after handover (claude, 2026-12-19)

**systest (`scripts/systest.sh`): passes 2/2 with the whole batch** (`target/systest-batch-3.log`, 499 s).

- The first batch failure (DataInit on `sys_orders` failing with "resource is already held") was environmental. It ran right after a colima restart, PG lock waits of 1 to 1.7 s appear throughout that log, and DataInit passed in every later run.
- HEAD alone (`ea922a6`, run in a separate worktree) also failed: scenario 2 RenameMetaColumns looped on "optimistic version conflict". The cause was not the batch.
- Note for the next person: running systest from a worktree shares the container's `dse-it-target` cache under `/src`, so cargo may consider the main tree's crates up to date afterwards. Touch the changed files before the next run.

Fixes:

1. **Rename retry was not idempotent** (on HEAD too). One attempt applied the rename but reported Busy; every retry then saw the version already at 2 and failed with Conflict. A retry of the same rename now returns "already applied" when the table is at the target version with exactly the requested names; any other stale request is still refused. Changed in `runners.rs` and `ops.rs`. Test (failed first): `crates/dse-pipeline/tests/distributed.rs`.
2. **The Busy itself: an ops takeover race.** A non-owner waiting on a queued operation took the enumerator lease whenever it was momentarily free, including while the owner had claimed the operation and was between stopping its job and re-taking the lease. The waiter now takes over only an operation that is runnable: pending, or running under a stale claim (`ControlOp::is_runnable`, unit test in `control.rs`). The owner's lease re-acquire is now bounded by the lease TTL rather than 50 tries (`stream.rs`). Rename still retried 5 times on a transient Busy in the passing run, so some other short-lived holder remains; the job then completed. It is not investigated further.
3. **systest backup-marker parser** rejected the sink's canonical marker (`dse:backup=true table=...`), which the batch introduced. `crates/dse-systest/src/lib.rs` now accepts both forms. Unit test failed first.

Integration tests flagged as not yet run:

- `dse-sink-doris` swap_it, including the archive retention, capacity refusal and expiry steps: passes. All other sink-doris live ITs (apply, doris, e2e, guard, rename, sink) also pass.
- `dse-source-oracle` oracle_it: 9/9, twice. It covers the exact planner's balanced index ranges and the pool tests. Added: an exact plan with a 1 ms deadline is interrupted and reported, and the same client then produces a correct sampled plan. The pipeline's exact-then-sampled fallback is now a small helper with a unit test (`source.rs`).
- Fixed a flake: the planner test's schema-wide `GATHER_SCHEMA_STATS` failed on `DSE_POOL_ROLLBACK_TEST`, which the new pool test creates concurrently. It now gathers its own four tables only.

Still open (unchanged by this pass):

- Archive drop receipt reconciliation. A crash between the Doris drop and the "completed" write leaves the `backup-drop:*` record at "planned". Nothing reconciles it yet; the next rotation simply no longer finds the archive.
- The planning benchmark has not been rerun.
- The scale targets are not met.
- PG pool 32, config caching and checkpoint batching are not implemented.
- Legacy marker compatibility, reviewed: `parse_backup_comment` accepts both `of=` and `table=`, and purge accepts UUID archive suffixes.
