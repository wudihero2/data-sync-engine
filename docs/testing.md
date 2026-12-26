# Regression tests

Run from the repository root. Keep builds and live tests separate and run one live suite at a time. On the development Mac, leave k3s off. If Colima stops, stop the run and check the last suite's disposable users, schemas and databases before retrying.

| Tier | Entry point | Budget on a warm build | Coverage |
|---|---|---|---|
| 0 | `scripts/check.sh` | Under 5 minutes of tests | Rustfmt, workspace Clippy with warnings denied, all-feature workspace tests and doctests. Live entry points return without credentials. |
| 1 | `scripts/it.sh` | Under 15 minutes on development services | PG, Doris sink and state, S3, Oracle, DQ, reconcile, pipeline, worker and operator flows, storage matrix, CAS, Helm and alerts, one chaos seed and one scale-out drill. |
| 2 | Manual commands below | No laptop time budget | Longer workloads, extra seeds, quickstart, throughput and real Kubernetes failover. |

## Running one live suite

Use `scripts/it.sh --chunk coord-pg` to run just the PostgreSQL coordination checks. Each chunk reads `dev/.env` and expects the dev services to be up. The runner uses at most two build jobs by default and a 2 GiB Oracle runner. Large worker and system binaries link serially. The full run reports exit status and elapsed seconds per suite and returns nonzero on failure. Losing Docker stops the run.

* Host chunks are `postgres-s3-health`, `coord-pg`, `state-pg`, `state-s3`, `state-doris`, `purge-doris`, `server` and `sink-doris`. The server suite includes the simulated Kubernetes matrix.
* `storage-matrix` runs the worker matrix with SQLite, PG and S3 coordination. `s3-cas` checks status codes, stale writes, and the winning object in a 20-writer race. `helm-and-alerts` runs Helm and promtool without a cluster.
* Oracle runner chunks are `oracle-source`, `oracle-dq`, `oracle-reconcile`, `oracle-bench`, `worker-all`, `pipeline`, `pipeline-time`, `systest`, `chaos` and `scale-out`. Each receives fresh Oracle accounts. The `oracle-source` chunk includes a cursor-reuse test that reads up to 2,049 CDC holes and varies snapshot split counts. The disposable catalog reader checks SQL IDs and loads in `V$SQL` and measures hard parses in `V$MYSTAT` after warming the same session and changing the bind values. See the [Oracle SQL audit](oracle-sql-audit.md).

The short storage matrix starts a server per coordination and metadata pair, opens the selected checkpoint reader for each cell and boots a fresh worker each time. Set `DSE_IT_SHORT=0` to rebuild both bundles per cell. The short pipeline workload stops extra writes after at least 100 operations per writer once the scenario reaches its join point. Both switch directions, deliberate stalls, rollback, the long transaction and final comparisons remain. Short chaos and scale-out use ten tables, including both fault targets. Full runs use twenty. Short system tests use the production default of 32 Doris writer slots per worker. Short chaos halves the planned event offsets, keeps all six injections, and allows 135 seconds plus convergence. Scale-out still uses 2 → 5 → 2 workers with 12 seconds each for warmup and tail. Real lease TTLs and takeover bounds are unchanged.

### Container build cache

Every container build and test (`dev/it/run-oracle-it.sh`, `scripts/k8s-matrix-build.sh`) goes through `dev/it/docker-run.sh`. All worktrees share one cargo target in the `dse-it-target` volume, so a new worktree does not pay for a cold build or add gigabytes of disk.

**What went wrong before.** Each worktree used to be bind-mounted as `/src`, and cargo decides freshness by mtime. After a build from worktree A, worktree B's older files at the same paths looked up to date, so cargo reused A's crates. A merge that added a module then failed with "unresolved import", and a stale crate could also pass silently.

**How builds work now.**
- The host worktree is mounted at `/host-src`, and `/src` is the volume's `workspace/` subdirectory.
- `dev/it/manifest.py` hashes the worktree on the host. That takes about 0.2 s, while reading it through the VM's 9p mount takes 20 to 30 s.
- `dev/it/in-workspace.sh` compares that manifest with a hash of `/src` and copies only the files whose content differs. A copied file gets the current mtime, so cargo rebuilds exactly the crates that changed, whichever worktree or branch the run comes from. Unchanged files keep their mtime. Files removed from the worktree are removed from `/src`.
- `/src/target` is a symlink to the host worktree's `target/`. Per-run command files and test outputs under the workspace `target/` (chaos logs, scale diagnostics) still land on the host. `scripts/systest.sh` exchanges files through `/host-src/<dir>`.
- **Guard for other builds.** A build that bypassed the mirror (a worktree still on the old scripts, or a run killed mid-way) leaves fingerprints newer than `/tmp/dse-it-target/.in-workspace-stamp`, which is written after every completed command. The next run then marks every mirrored file changed, and cargo rebuilds the workspace crates once. Registry dependencies stay cached.

Measured with `dse-reconcile --features it --no-run`, 2 build jobs, 2 GiB container, qemu VM:

| Run | Sync | Wall | Crates compiled |
|---|---|---|---|
| First run after another build (guard) | 1 s | 23 s | 3 (all workspace crates of `dse-reconcile`) |
| Rerun, no change | 0 s | 2 s | 0 |
| One file changed with an old mtime (the old stale case) | 0 s | 7 s | 1 (the error surfaced) |
| Same file reverted, old mtime | 1 s | 18 s | 1 |

The first mirror of a fresh volume copies all 486 files in about 45 s, once. The volume does not grow, because the build path stays `/src` and the target is shared. Plain `cargo test` on the host is unaffected.

## Tier 2 and coverage

* `DSE_IT_SHORT=0 DSE_IT_CHAOS_SEEDS=11,42 scripts/it.sh --chunk chaos` runs the full schedules. Set `DSE_IT_CHAOS_STATE=pg|doris|s3` to choose the checkpoint store. Use `DSE_IT_SHORT=0` with the pipeline, scale-out and Oracle bench chunks for full sizes.
* `scripts/systest.sh --scale` and `scripts/systest.sh --datainit` exercise the scale and DataInit benchmarks on sufficiently provisioned hardware.
* `scripts/systest.sh --tc-soak` runs the sequence-free CDC time-capture soak driver & chunked verifier (`dse-systest/tc_soak_it`, gated behind `DSE_IT_TC_SOAK=1`). By default (`DSE_TC_SOAK_STANDALONE=1`) it runs a fast (<60 s) standalone driver + verifier check against live Oracle and Doris; set `DSE_TC_SOAK_TABLES`, `DSE_TC_SOAK_DURATION_SECS` (default 300 s in non-standalone), `DSE_TC_SOAK_RATE_RPS` (default 50), `DSE_TC_SOAK_LONG_TX_SECS`, `DSE_TC_SOAK_BURST_ROWS`, and opt-in chaos flags (`DSE_TC_SOAK_CHAOS_KILL_WORKER=1`, `DSE_TC_SOAK_CHAOS_DROP_ORACLE=1`, `DSE_TC_SOAK_CHAOS_PAUSE_DORIS_SECS=3`).
* `scripts/matrix.sh --k8s` exercises all nine real Kubernetes cells on a provisioned Colima cluster. See [the matrix report](bench/matrix-2026-12-20.md) before attempting this.
* Run the live quickstart with the Oracle runner described in [quickstart](quickstart.md) and `DSE_IT_QUICKSTART=1`.

### Reachability audit & automated tier guard (`scripts/tier-guard.py`)

Every Rust integration test target (`crates/*/tests/*.rs` and `[[test]]` entries in `crates/*/Cargo.toml`) and every live-gated or `#[ignore]` test function **must** belong to a tier. `scripts/check.sh` enforces this automatically via `python3 scripts/tier-guard.py` (with unit tests in `scripts/tests/test_tier_guard.py`):

- **Tier 0 (`scripts/check.sh`)**: runs `cargo test --workspace --all-features --no-fail-fast` with no `--exclude` or `--skip`. Every offline integration test target and unit test runs here; unmapped `#[ignore]` tests fail the check unless listed in `EXCEPTIONS` in `scripts/tier-guard.py` with a reason.
- **Tier 1 (`scripts/it.sh`, `scripts/matrix.sh`, `scripts/it-artifacts.py`)**: every live test target (`#[cfg(feature = "it")]` or live env-var gated) must be wired into a Tier 1 chunk or a Tier 2 runner, and `scripts/it.sh` and `scripts/it-artifacts.py` must agree on the exact set of Tier 1 targets.
- **Tier 2 (`scripts/systest.sh`, `scripts/matrix.sh --k8s`, `scripts/coordination-sim.sh`, `docs/quickstart.md`)**: long-running, high-scale, or cluster-specific live tests.

Run `python3 scripts/tier-guard.py --list` to print the current tier map. As of 2026-12-26, all **109** top-level integration test targets are mapped with zero unmapped targets:

| Tier | Count | Chunks / Entry Points |
|---|---:|---|
| Tier 0 (offline) | 61 | `scripts/check.sh` — all offline integration targets across `dse-cli`, `dse-coord-k8s`, `dse-coord-local`, `dse-dq` (`key_reconcile`), `dse-engine` (including `rowid_range`), `dse-pipeline` (including `swap_receipt`), `dse-reconcile`, `dse-server`, `dse-source-oracle`, `dse-sqllint`, `dse-state-s3`, `dse-store-sqlite`, `dse-worker` |
| Tier 1 (live) | 44 | Host chunks (`coord-pg` 4, `state-pg` 2, `state-s3` 2, `state-doris` 1, `purge-doris` 1, `server` 6, `sink-doris` 7, `storage-matrix` 1) + Oracle container chunks (`oracle-source` 4 including `time_capture_it` and time-mode `oracle_purge_it`, `oracle-dq` 1, `oracle-reconcile` 3 including time-mode reconcile, the repair test `time_reconcile_repairs_missed_settled_rows` (dse-pipeline `time_capture_it`, about 30 s), the serial-mode scheduled reconcile test `serial_reconcile_uses_data_dates_against_live_oracle_and_doris` (same file, about 20 s: five-day-old queue rows, one deleted log row, date bounds from the data) and the batch_incr delete repair `key_reconcile_it` (dse-dq, about 15 s), `oracle-bench` 2, `worker-all` 5, `pipeline` 2, `chaos` 1, `scale-out` 1, `systest` 1) |
| Tier 2 (manual) | 4 | `dse-systest/scale_it` (`scripts/systest.sh --scale`), `dse-systest/tc_soak_it` (`scripts/systest.sh --tc-soak`), `dse-systest/quickstart_it` (`docs/quickstart.md`, `DSE_IT_QUICKSTART=1`), `dse-worker/k8s_e2e_it` (`scripts/matrix.sh --k8s`); plus `#[ignore]` `pg_3000_table_coordination` in `dse-coord-pg/coordination_scale` (`scripts/coordination-sim.sh`) |

### Live suites exceeding the ~60 s per-target guideline (measured in `dse-wt/logs`)

| Chunk / Target | Measured Test Binary | Measured Chunk Wall | Notes |
|---|---:|---:|---|
| `pipeline-time` (`dse-pipeline/time_capture_it`) | 43–59 s | 43–59 s warm (after `fix-conn`) | Five time-capture tests (`--test-threads=3`, down from 130.0–167.6 s / 132–194 s after replacing migration fixed sleeps with condition polls, stopping DataInit/restore writers on completion, and pooling connections in `fix-conn`); sits near the 60 s boundary due to the 60 s wall-clock minute-bucket phase wait (`TRUNC(..., 'MI')`) |
| `scale-out` (`dse-systest/scale_out_it`) | 62.5 s | 116 s (67 s step + 49 s bin pre-build) | 2 -> 5 -> 2 multi-worker takeover drill (down from 424.6 s / 454 s after pre-building `DSE_IT_BIN_DIR` for chunk runs and parallel teardown) |

Suites previously above 60 s (or recently sped up) that are now well below the guideline: `state-doris` (`doris_it` 2.7–3.0 s; 3 s warm chunk, down from 81.0–127.4 s / 187 s), `sink-doris` (`doris` 0.5–0.6 s, down from 10.4–10.5 s; 18–20 s warm chunk), `pipeline` (`e2e_it` 33.7 s, `distributed` 4.5 s; 59 s chunk), `coord-pg` (`postgres` 21.8 s, `frozen_holder` 5.1 s, `renew_batch` 0.3 s), and `server` (5.1 s max binary; 43–45 s chunk).

### CDC time capture (Tier 0 and Tier 1)

BatchIncr watermark kinds (review GC-03, GC-04), all Tier 0 unless noted:

* `cargo test --offline -p dse-engine --lib watermark` — `seq_order` for numbers (negative offset, scaled decimals, more than 18 digits refused) and times (microseconds, never below the old millisecond order), `WatermarkKind` refusals (strings, floats, wide or negative-scale decimals), numeric positions.
* `cargo test --offline -p dse-engine --test scenarios scenario_k2` — a BatchIncr round on an `Int64` watermark: top is `MAX(watermark)`, overlap in units, splits capped by `max_splits`, a stale lower version loses by `__seq`.
* `cargo test --offline -p dse-pipeline --lib dst_zone` — the DST overlap guard (`America/Los_Angeles` `TIMESTAMP` watermark: 300 s refused, 3,600 s and 3,700 s accepted, `accept_dst_fallback_risk` allows less; explicit TZ, `Asia/Taipei` and numbers unaffected). `numeric_watermark_bounds_stay_integer_positions` covers the source-side bound translation.
* `cargo test --offline -p dse-engine --test scenarios scenario_k3` — a late commit on a NUMBER watermark (version 4 commits after version 5 was read): lost with overlap 0 and 1 (the lower bound is exclusive), captured with 2.
* `cargo test --offline -p dse-pipeline --lib numeric_watermark_needs` and `--test fake_pipeline numeric_watermark_batch_incr` — a numeric-watermark job without `tuning.incr_overlap_units` is refused before reading (0 refused too), runs with it (re-reading the overlap) and with `accept_late_commit_risk`; the server models/metrics tests cover the flag being identity-level and the `dse_table_late_commit_risk_accepted` gauge.
* `cargo test --offline -p dse-engine --lib round_windows` and `--test scenarios scenario_k4` — round shapes and their load budget: unindexed is one statement per round (no `MAX` call, 1 split even for a wide window, W from the rows read, unchanged when nothing is read), indexed is one `MAX` plus range splits capped at `max_splits`; `scenario_k4b` checks that the single read keeps the late-commit overlap rule.
* Review rv-incr fast tests (Tier 0): `scenario_k4c_long_streamed_round_keeps_its_leases` (paused time: a 45 s write against 30 s / 10 s TTLs keeps the enumerator lease, split lease and slots, no `StaleToken`), `scenario_k4d_single_read_watermark_comes_from_the_completed_attempt` (W from the completed attempt, not a failed one), `scenario_k4e_round_stops_when_its_lease_is_lost` (paused time: enumerator renewal fails during the first write; the round stops with `StaleToken` after one write and saves no checkpoint), `round_windows_extreme_bounds_do_not_overflow_and_stay_capped`, `tz::tests::incremental_time_binds_are_utc_for_zoned_columns_across_dst_fall_back` (`-p dse-source-oracle --lib`), `fake_pipeline numeric_batch_incr_backfill_without_upper_bound_keeps_the_watermark_in_value_units` (`-p dse-pipeline`), `identity_approval api_create_and_import_refuse_risk_flags_without_approval` (`-p dse-server`).
* Live (`oracle-source` chunk, review rv-incr): `zoned_time_watermark_window_across_dst_fall_back_reads_the_utc_range` (TSTZ and LTZ watermarks, `America/Los_Angeles` session, the fall-back window `(08:40Z, 09:15Z]` returns exactly its rows) and `invisible_index_is_not_reported_as_usable`.
* Live (`oracle-source` chunk): `unindexed_number_watermark_round_is_one_streamed_table_read` — on a 20,000-row unindexed table the open-top window is one statement shape with one execution per round, a full scan of about one table's worth of buffer gets, streamed in `batch_size` batches.
* Bind types (fix-cursor, [Oracle SQL audit](oracle-sql-audit.md#bind-types-one-child-cursor-per-statement)): Tier 0 `binds::tests::dictionary_lookups_bind_identifiers_with_a_fixed_type` (`-p dse-source-oracle --lib`, milliseconds) and live `identifier_binds_keep_one_child_cursor_across_connections` (`oracle-source` chunk, under 1 s): identifier binds keep one child cursor across 3 sessions and identifier lengths 3 to 100, with no `SYS_OP_C2C` conversion, and `run_table_preflight` (12 calls) touches one child. Review rv-cursor: Tier 0 `binds::tests::source_data_strings_bind_by_column_type`, `binds::tests::string_binds_have_fixed_types_and_national_columns_get_nvarchar2`, `binds::tests::values_longer_than_the_bind_err_with_table_and_column`, `binds::tests::bind_slices_join_wrapped_slices`, `sql::tests::index_split_bounds_bind_by_the_split_column_type` (`-p dse-source-oracle --lib`), `keyrecon::sql::tests::oracle_string_keys_bind_by_the_key_column_type` and `keyrecon::sql::tests::oracle_key_binds_go_through_the_typed_chooser` (`-p dse-dq --lib keyrecon`): `NVARCHAR2` / `NCHAR` columns get `NVARCHAR2` binds at every string data bind site. Live `national_index_split_bounds_bind_as_nvarchar2` (`oracle-source`, about 4 s) reads an `NVARCHAR2` key with characters outside BIG5 / 1252 through index splits: each key read once, one child, no `SYS_OP_C2C`. Review rv-cursor2 (Tier 0, milliseconds): `binds::tests::unknown_or_non_string_types_are_refused`, `sql::tests::index_split_bounds_refuse_types_without_a_bind` (`-p dse-source-oracle --lib`), Review rv-cursor3 (Tier 0, milliseconds): `sql::tests::binds_index_bounds_matches_index_bound` and `planner::tests::raw_key_columns_are_never_index_split_columns` (`-p dse-source-oracle --lib`); `schema_swap::tests::widening_is_not_a_bind_family_change`, `schema_swap::tests::prepare_swaps_only_doris_compatible_changes` (a change that needs Doris changes leaves the old schema) and `schema_swap::tests::apply_waits_for_a_safe_point_and_preparation_is_rate_limited` (`-p dse-pipeline --lib schema_swap`); `time_ops` `source_type_change_applies_at_a_stream_safe_point_without_lost_rows` (`-p dse-pipeline --test time_ops`).
* Live (`oracle-source` chunk): `number_watermark_incremental_window` in `crates/dse-source-oracle/tests/oracle_it.rs` reads `NUMBER(12)` and `NUMBER(18, 6)` windows with bound positions and divisors and reads `MAX(wm) * 10^scale`.

Automatic ROWID-vs-index axis (design 7.2): Tier 0 unit tests `auto_axis_decision_table`, `extents_keeps_rowid_for_ordered_heap_and_snapshot_requests_never_mismatch` and `select_axis_precedence_override_iot_and_auto` in `dse-source-oracle` cover every branch of the decision with an injected clock. Tier 1 `oracle-source` extends `planner_coverage_sum_of_chunks_equals_count_star` with an ordered-insert 20,000-row table (expects the PK index axis) and a shuffled one (expects ROWID); both plans must read every row. The extension adds about 2 s.

Time capture (`cdc_capture.mode = time`, see [CDC time capture](cdc-time-capture.md)) has three test layers, all wired into the tiers above:

* Tier 0 simulation: `cargo test --offline -p dse-engine --test time_capture` (about 1 to 4 s). It covers a fresh table, a late commit captured exactly once, a crash between the log write and the checkpoint, a burst wider than `max_span` after an outage, catch-up over empty spans that never reports `Idle` while a full `max_span` is still behind (`catching_up_over_empty_spans_is_not_idle`, so the stream loop does not back off between spans), a deleted queue row that pauses the table with `DSE-013`, tables with and without B rows and with `CDC_SCN`, the serial to time rebaseline (and the refusals), a database clock stepping back, and a seeded random workload (4 seeds × B rows on/off, with late commits, crashes, outages and SCN-ordered clock steps).
* Tier 0 operations: `cargo test --offline -p dse-pipeline --test time_ops` (under 1 s, manual clock; the harness scales `lease_ttl` and `drain_timeout` to its clock, which jumps 1 s per step, because the write-gate drain deadline counts that clock. Before this change, `data_init_of_a_time_table_under_writes_converges` failed with Busy about 1 run in 10. It then passed 100 of 100 runs, and the whole file 50 of 50 runs). `oracle_cdc_replay_of_a_time_table_is_refused_and_leaves_the_checkpoint` checks that an Oracle CDC Replay (serial rewind) of a time table returns `InvalidInput` before any lease or Oracle read and leaves the checkpoint as it was (review GC-05). Reconcile writes the per-epoch `reconciled_through` watermark only over settled buckets, stops it before a queue row the stream missed and repairs that row by ROWID through the stream (audited; more than `MAX_TIME_REPAIR_ROWS` missing rows alert and recommend DataInit instead), is bounded to one day per run and refuses a paused table; DataInit under writes with a transaction across the snapshot; SwitchSource restarts capture on the new source one settle window back; a capture-configuration change restarts the running stream at a checkpoint (and a failed reload keeps it running). The worker test `time_purge_waits_for_the_reconcile_watermark_of_the_current_epoch` (`cargo test -p dse-worker --lib purge_executor`) checks that the time-mode purge stays refused until that watermark exists for the checkpoint's epoch.
* Tier 0 migration plan (serial table to time capture, `docs/runbook.md` section 7): `cargo test --offline -p dse-server --lib migrate_plan` (9 tests, milliseconds: checks, ordered steps, every failed check reported in one pass including two simultaneous failures, nothing planned for tables that cannot migrate), `cargo test --offline -p dse-source-oracle --lib time_cdc_dry_run` (index and layout reported independently) and `cargo test --offline -p dse-cli --test e2e migrate_plan` (3 tests, about 0.2 s: `dse tables migrate-plan` against an in-process server with a stub preflight; the table config and the approval list stay unchanged, viewers are refused, bad knobs are rejected).
* Tier 0 load budget: `cargo test --offline -p dse-engine --test time_capture_load_budget` (milliseconds). See the Oracle rows in the budget table below.
* Tier 1 LTZ bounds: `scripts/it.sh --chunk oracle-source` runs `time_capture_ltz_bounds_select_the_same_rows_across_dst` (about 1 s, 316 rows, about 3,300 executions on fixed texts, capped in the test). For a `TIMESTAMP WITH LOCAL TIME ZONE` queue table it checks that the bucket counts, ROWID list, estimate, fast range read and time-mode purge COUNT / DELETE select exactly the same rows with the previous `FROM_TZ(:n, 'UTC')` bounds, with the current `CAST(... AS TIMESTAMP WITH LOCAL TIME ZONE)` bounds and in a UTC ground truth. Session zones are America/New_York and Asia/Taipei across fall-back and spring-forward. `DBTIMEZONE` is `+00:00` on the dev instance; a non-UTC `DBTIMEZONE` run is still open. See [Oracle load baseline](bench/oracle-load-baseline.md), "LTZ queue tables".
* Known flake, not fixed: `time_reconcile_repairs_missed_settled_rows` (`oracle-reconcile`) failed 1 of 7 runs on 2026-12-25 with `no catch-up`. The stream must pass `now − 60 s` within 30 s; the failing run made 10 change probes in those 30 s against 14 to 17 in passing runs. Its profile also lacked cursors that passing runs show, so it does not show where the stream stalled. The test output has no stream log. Root cause unknown; the test's timing stays unchanged until one is found. Next step: rerun with stream logging forwarded (`RUST_LOG` is not in the container's forwarded variables).
* Tier 1 live: `scripts/it.sh --chunk pipeline-time` runs `crates/dse-pipeline/tests/time_capture_it.rs` in the Oracle container with `--test-threads=3` (43–59 s warm after `fix-conn`, most of it waiting for the late row's 60 s minute bucket; `oracle-reconcile` also runs its two `time_capture_it` tests with `--test-threads=3` in 23–24 s binary / 30 s warm chunk). It creates a random `TU_*` table with the U-only trigger template, a `TB_*` table with the B+U template and a `TS_*` table with `CDC_SCN`, applies a workload with primary key changes plus a transaction that commits 3 s late, checks that `raw_v` equals the source and that every queue ROWID is in the log exactly once, then drops the Oracle tables and the `dse_it_*` databases. The same chunk runs `time_capture_data_init_under_writes_converges` (about 14–19 s): DataInit of a time table whose seed rows exist only in the source table, under concurrent writes and a transaction open across the snapshot. It also runs `serial_table_migrates_to_time_capture_under_writes` (about 12–13 s) and `serial_table_migrates_when_serial_id_is_dropped_with_the_trigger_swap` (about 12 s): a serial table with the old sequence trigger under continuous writes, the DBA indexes the queue table and swaps in the no-sequence trigger (the second test also drops `SERIAL_ID` and the sequence there), the capture mode is then switched through the config watch (rebaseline), and `raw_v` equals the source at the end (the first test also drops `SERIAL_ID` afterwards and checks again).

### Oracle SQL bind lint (Tier 0 & Tier 1)

`cargo test -p dse-sqllint --offline` (part of `cargo test --workspace`) parses every Rust file of the crates that depend on `oracle` and fails on SQL that formats a value into the text, embeds a non-allowlisted literal, or cannot be traced to a literal, constant or approved builder. It also fails when a file outside the `OracleConn` wrapper module names `oracle::Connection`, `Statement`, `StatementBuilder` or the pool, unless the file has a `[raw-oracle]` allowlist entry. It takes about 2 seconds in a debug build. `sql_guard` unit tests in `dse-source-oracle` cover the shared tokenizer and the debug-build runtime guard, which also runs during every live Oracle suite. The `oracle-source`, `oracle-dq` and `oracle-reconcile` chunks end with a `V$SQL` literal-variation check in `with-oracle-users.sh`. See [Oracle SQL audit, Enforcement](oracle-sql-audit.md#enforcement).

The same crate runs two more lints in that command:

- `workspace_doris_sql_is_injection_safe_and_bounded` checks every crate that depends on `mysql_async`. Values must go through typed literal helpers or be integers, and identifiers must go through validating helpers. `IN` lists and `OR` chains must use a registered cap of at most 256.
- `workspace_sqlx_sql_formats_only_identifiers` checks every crate that depends on `sqlx`. Values must be passed with `.bind`, and `format!` may add only validated identifiers.

Each lint takes about 2 seconds. See [Doris and sqlx SQL audit](doris-sql-audit.md).

### Oracle load profile and baseline diff (Tier 0 and Tier 1)

Every change to SQL that DSE sends to Oracle must be measured before and after. Large differences go to the user (see [load safety](load-safety.md), "Oracle session 標記與負載剖析").

* `scripts/it.sh --chunk oracle-source --oracle-profile` runs the chunk as usual. For each Oracle step, `with-oracle-users.sh` runs `scripts/oracle-load-profile.sh` three ways: a `V$SQL` snapshot before the step, one bounded read every 15 s while the step runs (`DSE_IT_ORACLE_PROFILE_INTERVAL`), and one after it, before the step's users are dropped. Each read goes through `docker exec … sqlplus / as sysdba`, so it reads no password. A read returns at most 3,000 child cursors, with the `V$SQL_PLAN` steps as a scalar subquery, and takes about 1 s. The step's profile is the per-cursor delta between the snapshot and the latest sample that still holds the cursor. Two problems made one read at the end unreliable. Statements on public objects (`DUAL`, `V$` and `DBA_` views) share a cursor with earlier runs, and that cursor keeps the first run's `PARSING_SCHEMA_NAME`. Cursors on tables the tests drop also leave the shared pool at unpredictable times: two runs of the same code kept 20 and 70 cursors. The reads therefore cover the step's reader users, cursors parsed by earlier `DSE_IT_*` users and cursors with `MODULE = 'dse'`. Fixture SQL of the step's owner that hits such a shared cursor is counted too. The machine-wide runner lock keeps other runs out of the delta. The sampler adds no wall time (`oracle-source` takes 17 to 30 s, `pipeline-time` 110 to 145 s, with or without profiling). The runner combines the steps of a chunk into `logs/oracle-profile-<chunk>.json` (set `DSE_IT_LOG_DIR` to write elsewhere) and diffs it against `docs/bench/oracle-load-baseline.json` into `logs/oracle-profile-<chunk>.diff.md`. The diff is report-only by default. `--strict` fails the run when any statement is flagged. Only the outermost users of nested runners (`as-mfgb.sh`) are profiled.
* Each statement is keyed by `dse:<name>` when its text carries a fixed `/* dse:<name> */` tag. Otherwise it is keyed by a hash of the normalized text: whitespace is collapsed, and the random parts of `DSE_IT_<R>_*` accounts, hex test-table suffixes and `SYS_P<n>` names are replaced. The profile records executions, parse calls, loads (hard parses), buffer gets, disk reads, CPU and elapsed time, rows, the plan steps (`operation options owner.object`), the modules, and the largest number of SQL_IDs under one `FORCE_MATCHING_SIGNATURE`. Oracle's recursive dynamic-sampling SQL (`OPT_DYN_SAMP`) is counted but not keyed.
* `scripts/oracle-load-diff.py BASE NEW [--chunk C] [--all]` prints a Markdown table and exits 1 when it flags something. The flags:
  * `GETS`: buffer gets per execution above 2× the base and at least 50 more, with at least 2 executions on both sides. A rise that comes with more hard parses per execution is noted, not flagged, because the hard parse's recursive dictionary gets are charged to the cursor.
  * `CPU`: CPU per execution above 3× the base and at least 10 ms more, judged only with at least 5 executions on both sides. Two runs of the same code differed up to 10× in CPU on statements run 2 or 3 times.
  * `FULLSCAN`: a plan gains `TABLE ACCESS FULL` or `INDEX FAST FULL SCAN` on a non-dictionary object where the base used index or ROWID access.
  * `NEW`: a statement with no baseline.
  * `LITERAL`: several SQL_IDs under one signature where the base had none.

  Exit status 2 means bad input.
* Measured noise: two runs of the base code, same fixture data, gave 0 flags in `oracle-dq`, `oracle-reconcile` and `oracle-source`. `pipeline-time` gave one `FULLSCAN`: the time-capture settle query on the `TM_*` table used an index range scan in one run and an index fast full scan in the other (1 of 4 runs). This is not masked, because the same bind-peeking flip can happen on a large production queue table. See [Oracle load baseline](bench/oracle-load-baseline.md), "Settle query plan flip". The time-capture range statements now carry an index range-scan hint (same section, "Fix"), so a `FULLSCAN` on them is a regression.
* Tier 0: `python3 -m unittest scripts/tests/test_oracle_load_diff.py` (part of `scripts/check.sh`, well under 1 s) covers every flag, the floors, the folding of random names, the CSV parsing and the combining of steps.

**Refreshing the baseline.** The baseline covers `oracle-source`, `oracle-reconcile`, `oracle-dq` and `pipeline-time` on the standard fixture data (`DSE_IT_SHORT=1`). Refresh it only when a reviewed change moves the numbers on purpose, and state the reason and the flagged statements in the commit message (for example `Oracle load baseline: refresh after <change>; GETS on dse:cdc_tail 12→25/exec, reviewed because …`):

```sh
for c in oracle-source oracle-reconcile oracle-dq pipeline-time; do DSE_IT_LOG_DIR=logs/run1 scripts/it.sh --chunk "$c" --oracle-profile; done
# Run the loop twice (DSE_IT_LOG_DIR=logs/run1, then logs/run2); combine per chunk, then merge.
for c in oracle-source oracle-reconcile oracle-dq pipeline-time; do
  python3 scripts/oracle_load_profile.py combine --name "$c" logs/run1/oracle-profile-$c.json logs/run2/oracle-profile-$c.json > logs/oracle-profile-$c.json
done
python3 scripts/oracle_load_profile.py merge logs/oracle-profile-{oracle-source,oracle-reconcile,oracle-dq,pipeline-time}.json > docs/bench/oracle-load-baseline.json
```

**What workers attach to their reports.** Any change to SQL sent to Oracle runs the affected chunks with `--oracle-profile` on the base branch and on the change. Attach `scripts/oracle-load-diff.py base.json new.json --all` for the changed statements: executions, buffer gets/exec, CPU us/exec, rows/exec, hard parses and plan. Call out every flag, and any rise above 2× in buffer gets or CPU per execution, even when it stays under the floor. Statements that only some runs execute (timing-dependent CDC polls) show up as `NEW` or gone. Check their text before calling them a regression.

### Swap receipts (Tier 0)

`crates/dse-pipeline/tests/swap_receipt.rs` runs offline with FakeOracle and FakeDoris under `cargo test`. It covers a DataInit whose swap commits but whose acknowledgement is lost: the retry completes with no second rebuild and the same backup count. A crash before the swap makes the retry rebuild and swap exactly once. An older backup on `X__shadow` is never taken as this job's swap. A Full with a lost acknowledgement also completes on retry. The unit tests in `crates/dse-pipeline/src/swap_receipt.rs` check the match rule and the per-table bound, and `crates/dse-sink-doris/src/swap.rs` checks the marker parsing.

### Alert routing and production-path metrics (Tier 0)

These tests cover reviews G03 to G09 and GO-10 (gap reviews of 2026-12-23). All run offline under `scripts/check.sh`; each takes well under a second of wall time (manual clocks and Tokio virtual time).

- `cargo test --offline -p dse-worker --lib alert_routing_tests`: every `EngineAlert` kind maps to the code and severity of `docs/runbook.md` section 3 (the test parses the table), a subject/kind table (DSE-014, DSE-015, `CDC error`, `-235`, `needs DataInit`), no free-text `.notify(` call left in `dse-engine` or `dse-pipeline`, and the bridge sends identical alerts once per 5 minutes with a bounded dedup map.
- `cargo test --offline -p dse-worker --test failed_state fenced_work_lease_counts_lease_lost_and_alerts_dse_006`: with `manages_enumerator_leases = true` (the production executor, no sticky enumerator loop) a work lease renewal refused with `StaleToken` adds 1 to `dse_worker_lease_lost_total` and raises DSE-006 once.
- `cargo test --offline -p dse-engine --test stream_alerts`: DSE-002 once per hole that turns suspect (a shrinking hole is the same hole) and DSE-003 once per lag excursion, re-armed below half the threshold.
- `cargo test --offline -p dse-pipeline --test alert_paths`: a pipeline OOM sequence shows `dse_aimd_backoff_total{table}`, `dse_oom_paused{table}` and the AIMD floor batch size on the `/metrics` text and raises DSE-005; a stream that loses its table lease raises DSE-006 and counts it; a SwitchSource job raises DSE-008 once; a failed DataInit raises DSE-007 (`Busy` does not).
- Review rv-alerts fixes (2026-12-25): `stream_alerts` `permanent_rollback_hole_does_not_raise_lag_alerts` (a suspect hole re-read every 15 minutes is not lag), distinct DSE-002 holes and DSE-003 excursions have distinct subjects so the 5-minute dedup keeps them; `failed_state` `renewal_racing_completion_is_not_a_lost_lease` (a renewal rejected after the item completed raises no DSE-006 and counts nothing); `dse-pipeline --lib step_alert_tests` (DSE-005 and DSE-012 each alert once per failure streak); `alert_paths` checks the DSE-007 subject names the job; `alert_routing_tests` checks the runbook default severities against the `dse-ops` catalogue for all codes (DSE-016 included) and the `[DSE-nnn] ` fallback for non-engine codes.
- `cargo test --offline -p dse-engine --lib ops_metrics` and `python3 -m unittest scripts/tests/test_monitoring_metrics.py`: the new series are typed, per table, dropped with the stream, and listed in `dse_ops::EXPORTED_METRICS` (the Python test now checks that the catalogue matches every `# TYPE` line).

### RestoreBackup and automatic backup expiry (Tier 0 & Tier 1)

Runbook 2.1.1 (G01, GO-02, GO-03). Tier 0, all offline:

* `cargo test --offline -p dse-pipeline --test restore_backup` (8 tests, about 1.2 s, FakeOracle + FakeDoris). A DataInit swaps under writes. CDC batches then land on the rebuilt table, which loses a row. The restore runs while the stream and the source keep writing, and raw must equal the source afterwards: the backup plus every later batch, with the lost row back. The test also checks that the swap ran under the write gate, that a retried job swaps nothing again and that the restore's own backup cannot be restored. The purge guard refuses a purge past the needed batch, serial or time, and a missing backup, before anything is swapped. Bounds exactly at the needed point still allow the restore. An expired backup is dropped by the stream owner with no Purge schedule. A maintenance job waits only for a short automatic expiry pass, and any other holder is still `Busy` at once. For a batch_incr table (no log), after both a Full and a DataInit, the restore resets the incremental watermark to the recorded one minus the overlap. The changes made after the swap fall outside the overlap of the current watermark, so only that reset lets the next rounds re-read them, and raw then equals the source. Skipping the reset makes the test fail. Without a recorded watermark the restore is refused before anything is swapped. The batch_incr restore keeps its enumerator lease through a write-gate drain several `lease_ttl` long (a writer holds its slot), so no BatchIncr round can take the lease mid-restore (review rv-main #4).
* `cargo test --offline -p dse-pipeline --lib restore` covers the needed coordinates and the purge-bound refusals. `--lib backup_audit` shows that the automatic expiry writes its durable audit before each drop (fail-closed).
* `cargo test --offline -p dse-sink-doris --lib swap` checks the restore stages read from the table comments (a retry finishes the swap) and the expiry planner: only expired markers of the table, bounded by the drop cap, with an information-schema list of fixed shape and `LIMIT`. `--lib log_sink` checks that `log_range_stats` is one bound aggregate row.
* `cargo test --offline -p dse-server --test security_review` (the RestoreBackup route files a pending two-person approval, and delegated and viewer tokens are refused) and `cargo test --offline -p dse-jobs --lib restore_backup_needs_an_approval`.

Tier 1: `time_capture_restore_backup_replays_later_batches` in `crates/dse-pipeline/tests/time_capture_it.rs` runs in the `pipeline-time` chunk with a budget under 60 s. It runs a live DataInit on a time-capture table, then CDC writes, then deletes a row from raw. The restore then runs while the source keeps writing, and `raw_v` must equal Oracle with the deleted row back.

### Job completeness (Tier 0)

`cargo test --offline -p dse-engine --test job_completeness` (7 tests, about 0.05 s, in-memory fakes with 1 ms backoff) covers design gap review items GA-C1, GA-C2 and GA-L6. Job loops now drain their splits through `ReaderRuntime::drain_splits`. That function retries a split at most `SplitRetryPolicy::split_attempts` times (3) and waits at most `max_waits` times in a row, with doubling backoff, while the reader is saturated or idle. The tests:

* Review appendix A: every Oracle slot is taken during a BatchIncr round. The round fails and the watermark stays, so `O1` reaches raw in the next round.
* A BatchIncr window that keeps failing stops the watermark at the end of the completed prefix of windows. A non-retryable failure of the first window keeps the watermark unchanged. A transient failure is retried within the round.
* A Full job with one `InvalidInput` split fails with no swap, and live is untouched. The same holds for a split that keeps failing with retryable errors: it is read exactly 3 times.
* Under saturation a drain polls exactly `max_waits + 1` times and backs off between polls.
* A DataInit of a BatchIncr table with a failing snapshot split fails before the catch-up and the swap (the old loop spun forever). The retried job swaps in all rows.

The unit test `jobs::tests::watermark_stops_at_first_unread_window` checks the prefix rule.

### Key reconcile and batch_incr delete repair (Tier 0 & Tier 1)

* Tier 0 engine: `cargo test --offline -p dse-dq --test key_reconcile` (9 tests, about 2 s) on in-memory sides (`dse_dq::keyrecon::fake`). It covers exact repair of rows deleted in Oracle (`seq + 1`, untouched rows unchanged), the race with `batch_incr` writing a newer version (the newer version wins), no delete without the fresh Oracle confirmation, the mass-delete guard (stops before writing), dry run and missing-in-raw reports, rolling coverage with the persisted cursor, composite keys and an unsplittable leading value, the shared write-gate permit, and the per-run Oracle and Doris statement and row bounds (`MAX_ORACLE_STATEMENTS_PER_RUN`, `MAX_ORACLE_ROWS_PER_RUN`, `MAX_DORIS_STATEMENTS_PER_RUN`), with each level narrowing the range.
* Tier 0 units: `cargo test --offline -p dse-dq --lib keyrecon` (canonical tokens, split bounds, cursor, guard, fixed SQL shapes and bind buckets), `-p dse-worker --lib key_reconcile` (limits, status, `DSE-017` alert), `-p dse-server --lib key_reconcile` (batch_incr only, approval), `-p dse-jobs --lib key_reconcile`, `-p dse-engine --lib key_reconcile` (metrics), and `-p dse-sqllint` (the builders are registered).
* Tier 1 live: `scripts/it.sh --chunk oracle-reconcile` runs `dse-dq` `key_reconcile_it` (40,000 rows, 32 deleted in Oracle in three clusters, so level-1 ranges are fingerprinted with `INDEX_RS_ASC`). It checks the soft deletes and the unchanged rows in Doris, a clean second run, the `V$SQL` executions against the engine's statement count, and `V$SQL_PLAN`: no `TABLE ACCESS`, bounded ranges use `INDEX RANGE SCAN` and never `FAST FULL SCAN`, and the PK confirmation is an index probe. It prints the per-statement load table with `--nocapture`.

### Job cancel (Tier 0)

Cooperative cancel (runbook section 1.2.1) is covered by these offline tests. Each takes milliseconds, except the server and worker tests, which take under a second.

* `cargo test --offline -p dse-engine --test job_cancel` (6 tests): BatchIncr cancelled between windows keeps the watermark at the completed prefix and the next round reads the rest. Full cancelled between chunks, after the last chunk (stops before the swap) and while still queued (reads nothing) swaps nothing, and live is untouched. A cancel during the swap waits for it and the job completes. DataInit of a BatchIncr table cancelled during its snapshot keeps live and the watermark.
* `cargo test --offline -p dse-reconcile --test cancel`: reconcile stops between rounds.
* `cargo test --offline -p dse-source-oracle --lib delete_batches_stop`: the Oracle purge stops between committed delete batches.
* `cargo test --offline -p dse-worker --lib dq_checks_stop`: DQ stops between checks.
* `cargo test --offline -p dse-worker --test job_cancel` (paused time): through the worker runtime, a running job stops within one poll and fails as cancelled. A queued one stops before any work. A wrapped error after a cancel is still terminal. A job with no safe point left completes and its record is `moot`. Nothing is retried or alerted, and a rerun runs normally.
* `cargo test --offline -p dse-jobs --lib cancel`: record lifecycle, one `get` per worker poll, a concurrent cancel and resolve both kept (CAS retry), expiry dropping only resolved records older than 7 days, the 1000-record cap refusing rather than evicting pending requests, and the cancellable kinds.
* `cargo test --offline -p dse-store-sqlite --test sqlite sqlite_job_cancel`: a whole cancel lifecycle leaves `config_version` unchanged; the shared `config_store` conformance suite checks the same on every backend (PG in Tier 1).
* `cargo test --offline -p dse-core --lib cancel`: the token and its task scope.
* `cargo test --offline -p dse-server --test job_cancel` (4 tests): the API returns 202, 403, 404 and 400, writes audit records, keeps the first request, clears it on rerun, and the console button is shown to operators only. The server maintenance task expires old resolved records without a config bump. `console_acceptance` covers `/jobs/{id}/cancel` for every role.
* `cargo test --offline -p dse-cli --test e2e jobs_cancel`: `dse jobs cancel`.
* `cargo test --offline -p dse-engine --test reader_slots cancel_during_a_failing_piece`: a GSS piece that fails after the cancel is not retried (no more Oracle reads), and the drain ends as cancelled.
* `cargo test --offline -p dse-pipeline --test time_ops data_init_cancelled_while_waiting`: a CDC DataInit waiting for a new time-capture stream's first checkpoint stops when cancelled.

### Doris chunked metadata payloads (Tier 0 & Tier 1)

`crates/dse-state-doris/src/lib.rs` unit tests run offline under `cargo test -p dse-state-doris --offline` and verify that >4 MiB `LeaderSnapshot` JSON payloads split into bounded `dse_blob_chunk` `INSERT`s (<= 256 KiB each, well under `max_allowed_packet`), round-trip exactly through both `DorisStateStore` and `DorisConfigStore` (`state_store_and_config_store_over_4mib_round_trip`), preserve MOW `(token, write_seq)` fencing and CAS semantics, and fail closed on missing or corrupt chunks. The live Doris check `state_store_and_config_store_large_payload_round_trip` in `crates/dse-state-doris/tests/doris_it.rs` is gated behind `--features it`, runs a multi-chunk (~430 KiB, 4 chunks at production `BLOB_CHUNK_BYTES = 120 KiB`) round trip with MOW fencing and CAS on live Doris, and executes as part of `scripts/it.sh --chunk state-doris` (or directly with `DSE_DORIS_MYSQL_HOST=127.0.0.1 DSE_DORIS_USER=root cargo test -p dse-state-doris --features it --test doris_it state_store_and_config_store_large_payload_round_trip`).

## Backend load budgets

The [load-safety checklist](load-safety.md) asks for each backend's request rate as a formula in tables `T` and workers `W`, with no `T × W` growth and no retry storms. These Tier 0 tests enforce the budgets for PG, SQLite, the Kubernetes API, S3/MinIO and Oracle CDC polling. They use counting fakes and Tokio virtual time (`start_paused`), never real sleeps. All seven files (eight commands below) finish in seconds of wall time on a warm build.

```sh
cargo test --offline -p dse-state-s3 --test load_budget
cargo test --offline -p dse-coord-k8s --test load_budget
cargo test --offline -p dse-coord-k8s --test leader_memory -- --nocapture   # prints snapshot size
cargo test --offline -p dse-worker --test load_budget -- --nocapture   # prints measured rates
cargo test --offline -p dse-engine --test cdc_load_budget
cargo test --offline -p dse-engine --test time_capture_load_budget
cargo test --offline -p dse-pipeline --test cdc_idle_budget -- --nocapture
cargo test --offline -p dse-pipeline --test cdc_probe_budget -- --nocapture   # grouped change probe
```

| Backend | Path | Budget | Test |
|---|---|---|---|
| Coordination store (PG transactions, SQLite `BEGIN IMMEDIATE`, routed k8s/s3 leader calls) | heartbeat, idle work-queue poll, work-item renewals, rebalance, scheduler | `1.1·W·(1/5 + 1/0.2 + 1/1 + 2/5) + 1.1·T/5 + 2` calls/s. Measured with 3 workers: 29.0 calls/s for 50 tables, 39.2 calls/s for 100. Doubling `T` adds only the `T/5` renewals. | `dse-worker` `cluster_coordination_rate_stays_within_budget_and_is_linear_in_tables` |
| Oracle source (idle CDC streams, grouped change probe) | 100 idle tables, 60 s steady state | `ceil(100/32) = 4` grouped `UNION ALL` statements per 5 s tick (serial and time tables in separate statements, at most 32 branches each), plus the 30 s safety-net poll per table: 248 statements against 1,296 per-table polls; a change wakes only its table within one tick; a failed probe wakes everyone; a lost wake costs at most `MAX_IDLE_INTERVAL` | `dse-pipeline` `cdc_probe_budget`, `probe::tests`, `dse-engine` `idle_time_job_reports_position_and_sweep_deadline` |
| Coordination store | 15 s outage | attempted calls during the outage ≤ 1.1 × the healthy rate (fixed intervals, no amplification); every stream keeps an owner | `coordination_outage_does_not_amplify_requests` |
| Coordination store | stream handed back by a full or cooling worker | ≤ 1 `fail` per two poll intervals | `full_worker_hands_streams_back_at_most_once_per_two_polls` |
| Coordination store | built-in enumerator loop (executors without their own leases) | per worker per renew interval: one lease listing, one checkpoint read per held table, acquire attempts only for free tables; startup ≤ `W·T` attempts | `enumerator_loop_lease_calls_track_tables_not_tables_times_workers` |
| Kubernetes API | election | `2·W / retry_period` requests/s (leader GET + PUT, follower 2 × GET), independent of `T` | `dse-coord-k8s` `election_traffic_is_per_pod_and_independent_of_tables` |
| Kubernetes API, S3 election | leader rediscovery for routed calls during a handover | ≤ 1 leader-record read per pod per `LEADER_REFRESH_FLOOR` (500 ms) | `handover_leader_lookups_are_rate_limited_per_pod` |
| k8s/s3 leader memory | leader snapshot and memory with 3,000 tables and 50k finished cron fires | snapshot ≤ 5 MiB (measured ≈ 1 MB with one schedule held back by a pending fire, ≈ 24.5 MB before); no checkpoints kept after takeover (read on demand: one load per table per call); compacted fires stay retired across a takeover; neither a watermark nor the 24 h fence covers a pending or leased fire; archive markers only for finished items; `list_active_work_items` ships 0 `Done` items over RPC | `dse-coord-k8s` `leader_memory.rs`: `leader_snapshot_stays_compact_with_3000_tables_and_50k_cron_fires`, `finished_cron_work_folds_into_watermark_only_after_delay_and_survives_takeover`, `live_cron_fire_caps_watermark_and_is_resubmitted_across_takeover`, `cron_job_leased_past_retention_is_resubmitted_and_claimed_across_takeover`, `follower_lists_only_active_work_items_over_rpc` (≈ 2 s together) |
| S3/MinIO | S3 election | per step ≤ 3 reads per pod, plus ≤ 2 requests for the leader; no LIST in `If-Match` mode | `s3_election_requests_per_step_are_bounded` |
| S3/MinIO | checkpoints | save = LIST + PUT + ≤ 1 DELETE, load = LIST + GET: `≤ 0.6·T` requests/s at the 5 s checkpoint interval, linear in `T` | `dse-state-s3` `checkpoint_requests_stay_within_per_table_budget_and_scale_linearly` |
| Coordination store | capture-config watch of running streams (3,000 tables, 3 workers) | per worker per `config_watch_interval`: one `config_version` read; only on a version change (or a newly watched table) `⌈tables on worker / 256⌉` `get_many` calls; nothing per stream | `dse-worker` `load_budget` `capture_config_watch_reads_are_per_worker_not_per_table` |
| S3/MinIO | metaStore `config_version` poll | one GET per poll, no LIST | `config_version_poll_is_one_get_per_interval` |
| Oracle | idle CDC streams | `poll_interval` floor 200 ms; idle backoff `poll -> 5 s` (±25%): ≤ 17 `MAX(SERIAL_ID)` probes per idle table per minute (100 tables: ≤ 1,700, not 12,000); a new row is still read within 6.3 s | `dse-pipeline` `idle_cdc_streams_back_off`, `poll_interval_has_a_floor` |
| Oracle | CDC hole re-reads | by hole age: every step < 5 s, 2 s < 60 s, 15 s < 10 min, 60 s after, 15 min past `hole_suspect_after`; one permanent hole ≤ 130 reads in 2 h (not 7,200). The hole stays tracked and suspect; a commit 90 min late is applied within 15 min | `dse-engine` `permanent_hole_rereads_back_off_and_the_hole_stays_tracked`, `dse-core` `cdc_holes` unit tests and proptest |
| Oracle | idle time-capture stream | one statement per poll (`SYSTIMESTAMP` and `MAX(created_at)` together, no binds), plus one bucket-count statement per `sweep_interval` | `dse-engine` `time_capture_load_budget` `idle_poll_is_one_probe` |
| Oracle | busy time-capture stream | per poll one probe, one capped index-only estimate and at most `MAX_SPLITS` range reads, each range ≤ `max_span` | `busy_poll_is_probe_estimate_and_bounded_reads` |
| Oracle | time-mode reconcile repair | ≤ `MAX_TIME_REPAIR_ROWS` (10,000) ROWIDs per repair, fetched in chunks of ≤ 256 with fixed 16/64/256 bind shapes; above the bound nothing is fetched (alert, DataInit) | `time_ops` `reconcile_refuses_to_repair_more_than_the_bound_and_alerts`, `dse-core` `old_checkpoints_get_a_safe_start_on_load` (bounded repair list) |
| Oracle + Doris | time-mode reconcile | per run one bucket-count statement per side over ≤ 24 h (`MAX_TIME_RECONCILE_SPAN`, ≤ 1,440 rows), then ROWID lists of mismatched buckets within the 24-query budget (≤ 10,000 ROWIDs per bucket) | `dse-pipeline` `time_ops` `reconcile_is_blocked_while_paused_and_compares_at_most_one_day` |
| Oracle | time-capture sweep | settled: one bucket count over ≤ the settle window; with late rows: ≤ 16 one-bucket ROWID lists per sweep (≤ 100,000 ROWIDs each) and fetches of ≤ 256 ROWIDs in fixed 16/64/256 bind shapes | `settled_sweep_is_one_bucket_count`, `late_rows_cost_one_rowid_list_per_bucket_and_chunked_fetches` |
| Oracle | bounded `oracle_cdc` Replay (`to_serial` / `log_only`) | existing serial-range read only, in chunks of `chunk_serials` (≤ 50,000); span ≤ 10,000,000 serials, so ≤ 2,000 reads; an end past the high watermark and time-capture tables are refused before any read | `dse-engine` `cdc_replay` `range_checks_and_read_counts_are_bounded`, `cdc_replay` `replay_ids_come_from_the_shared_generator_above_the_floor`, `fake_pipeline` `oracle_cdc_replay_with_an_end_and_a_log_only_target` (log only needs a paused table), `replay_and_reconcile_are_refused_while_reinit_is_required`, `time_ops` `oracle_cdc_replay_of_a_time_table_is_refused` |
| Doris | Replay preview estimate | ≤ 1 fixed, bind-only `COUNT(*)` per preview over ≤ 1,000,000 log rows (`LIMIT ?`); none for a start by time | `dse-server` `replay_estimate` tests, `workflows` `replay_preview_shows_a_bounded_row_estimate` |
| Oracle + Doris | key reconcile (batch_incr delete repair) | per run ≤ `MAX_ORACLE_STATEMENTS_PER_RUN` (104) Oracle statements and ≤ `MAX_ORACLE_ROWS_PER_RUN` rows, all index-only with fixed bind shapes (16/64/256 for PK confirmation); ≤ `MAX_DORIS_STATEMENTS_PER_RUN` Doris statements; ≤ 10,000 soft deletes in batches of 64 | `dse-dq` `key_reconcile` `statements_and_rows_are_bounded_and_levels_shrink_the_range`, live `key_reconcile_it` |
| Oracle | CDC tail | `max_poll_serials = N`: every tail read asks for ≤ `N` serials; a sequence jump wider than `N` does not stall | `cdc_tail_caps_the_source_range_and_never_stalls` |
| Engine memory | CDC pending rows | byte trigger uses real Arrow buffer size: 20 × 16 KiB rows flush at 256 KiB, narrow rows wait for the time trigger | `wide_rows_flush_at_real_arrow_bytes` |
| Doris | `log -> raw` apply after a backlog | each `INSERT … SELECT` covers ≤ `apply_max_batches` (32) batches and ≤ `apply_max_rows` (500,000) rows; halved on `MEM_LIMIT_EXCEEDED`, grows back after 8 clean applies; ≤ 16 applies per step until caught up; a restarted owner splits the checkpointed backlog the same way | `dse-engine` `cdc_load_budget` `apply_range_is_capped_and_halves_on_mem_limit`, `restarted_stream_applies_the_checkpointed_backlog_in_capped_chunks`, `cdc::apply_cap::tests` |
| Doris | SwitchSource rewind window and oversized merged backlog entries | key bucket sweep: `ceil(3·rows/cap)` statements (≤ 256) over the same batch range, each ≤ `apply_max_rows`; raw never shows an older value while it runs; the barrier clears after the last bucket | `dse-engine` `switch_source` `large_rewind_is_applied_in_capped_key_buckets_without_regression`, `apply_cap::tests::oversized_single_entry_and_rewind_split_into_key_buckets`, `switch_source` `rewind_barrier_clears_when_the_sweep_finishes_under_new_writes`, `dse-sink-doris` `key_bucket_filters_winners_and_tombstones_by_key` |
| Doris | restore log replay, operator `doris_log` Replay and the `oracle_cdc` Replay apply over a long range | `apply_range_capped`: one statement when the counted rows fit, else `ceil(3·rows/cap)` key buckets (≤ 256), guard before each, OOM doubles | `dse-engine` `apply_cap::tests::range_within_the_cap_is_one_statement`, `long_range_is_split_into_key_buckets_under_the_cap`, `oom_doubles_the_buckets_and_restarts` |
| Doris | one Stream Load body (log and raw) | ≤ `MAX_STREAM_LOAD_ROWS` (200,000) rows and ≤ `MAX_STREAM_LOAD_BYTES` (128 MiB) estimated JSON | `dse-sink-doris` `load_chunks_respect_row_and_byte_bounds` |
| Doris | `group_commit = "sync"` log loads | one HTTP request, `group_commit: sync_mode`, no label, no 2PC; a lost answer re-sends under a new batch id without loss or corruption | `dse-sink-doris` `sync_load_*`, `off_table_keeps_labelled_two_phase_load`; `dse-engine` `lost_sync_load_answers_resend_without_loss_or_corruption` |
| Doris | concurrent data writes over all workers | ≤ `doris_write_concurrency_limit` (16) log loads, applies and raw loads at once cluster-wide; writers wait, never fail | `dse-worker` `doris_write_cap::tests::cluster_cap_bounds_concurrent_log_loads_across_workers`, `mismatched_worker_limits_use_the_stored_count_and_never_fail` (workers configured differently: the stored count wins, no write fails) |
| Engine memory | RSS above 80 % of the cgroup limit (Linux) | AIMD log batch halves before the next write; no-op without a limit or off Linux | `engine_memory_pressure_halves_the_batch_size`, `memory::tests` |
| Coordination store | backlog reader with full concurrency slots | 50 ms → 500 ms jittered wait: ≤ 30 polls in 10 s (was 500) | `dse-pipeline` `backlog_reader_waits_back_off_with_jitter` |
| S3/MinIO | 60 s outage | ≤ 4 attempts per request (backoff 1 s, 2 s, 4 s) with jitter; outage rate below the healthy rate | `outage_retries_back_off_with_jitter_and_stay_below_healthy_rate` |

Helpers for new tests: `dse_state_s3::counting::CountingLayer` is an OpenDAL layer that counts S3 requests by kind, records their virtual-time instants and can fail every request. Put it on the raw operator so the store's own retry layer sits above it. `FakeK8sLeaseServer::request_counts()` counts Kubernetes API requests by method. `crates/dse-worker/tests/load_budget.rs` wraps `dse-coord-local::Local` in a counting, fault-injecting store that implements every coordination trait.

Notes for writing more of these tests:

* One trait call corresponds to one PG transaction or SQLite write transaction. The per-call PG statement counts are listed in the audit report (`target/load-budget/report.md` when it has been generated).
* Paused Tokio time costs about 1 ms of wall time per timer wake-up on the development Mac, so simulated runs last about a minute and fakes wait on `Notify` rather than polling.
* The worker runtime measures the rebalance cooldown with `std::time::Instant`, which does not advance under virtual time. The cluster test therefore uses a zero cooldown.
* SQLite's 10 s busy timeout runs on real time inside SQLite, so busy behaviour is covered by the audit, not by a Tier 0 test.

## Measurements on the development Mac

The baseline used two build jobs, a 2 GiB Oracle container, k3s off and existing development services. Times include compilation unless noted. The baseline integration run stopped when Colima exited, so its elapsed time is a partial run. The original Cargo selection stopped at the first failing test binary within each suite.

| Original live suite | Seconds | Result |
|---|---:|---|
| PG and S3 health | 3 | Passed |
| Host workspace | 145 | PG slot conformance failed |
| Oracle source | 108 | Exact planner beat the 1 ms deadline |
| Oracle DQ | 80 | Passed |
| Oracle reconcile | 41 | Passed |
| Oracle bench | 110 | Passed |
| Worker | 201 | Linker killed by signal 9 |
| Pipeline | 576 | Passed |
| System test | 447 | Worker link killed, then VM lost during scenario 2 |
| Total wall time | 1712.55 | Incomplete |

### Failure triage

* The PG test counts grants over 100 acquisitions as if all grants are simultaneous. Each grant lasts 10 seconds. The original concurrent test binary took 23.58 seconds and six grants were observed for three slots. The isolated test also failed in 15.61 seconds. All three lease rows were already expired while the race was still running. The test now uses a 120-second initial TTL for the same 100 contenders, verifies exactly three winners and renews all three with the original 10-second TTL before checking expiry, takeover and stale release. The isolated retest passed in 25.83 seconds including expiry.
* A 200-row indexed Oracle plan can complete within 1 ms. The timeout check now creates a separate 100,000-key indexed table. It still checks cancellation, the time bound, and a subsequent successful fallback on the same client.
* Both signal 9 failures occurred during linking with a 2 GiB container cap. The system test then lost its Docker connection when Colima stopped. These failures did not demonstrate an application assertion failure. Large targets link one at a time.
* The warm baseline also exposed a flaky backlog test at 556 ms against a 540 ms limit. Virtual time keeps the overlap threshold and both reader checks while excluding host scheduling delay. The revised deterministic simulation runs the same 200 seeds on two threads.

### Tier 0 before and after

| Run | Wall seconds | Clippy seconds | Cargo test build seconds | Sum of test binary seconds |
|---|---:|---:|---:|---:|
| Baseline, partial rebuild | 315.82 | 42.27 | 146 | 90.50 |
| Revised, warm except for one changed test | 81.54 | 2.00 | 3.05 | 64.05 |
| Final recheck after PG and purge fixture edits, partial rebuild | 255.22 | 33.99 | 122 | 62.79 |

All three runs passed. The final offline recheck reported 595 passed and zero failures across the workspace, including all 71 integration targets. Build cache differences account for much of the wall time change. The final test binaries alone took 27.71 seconds less than the baseline. The larger original run included an accidental localhost Doris query in a DQ test. That test now requires explicit endpoint settings and runs in Tier 1. The revised run and final recheck used Cargo offline mode. A temporary Cargo target runner passed `-Z unstable-options --report-time` to libtest for measurement only. The regular scripts require neither nightly tooling nor a custom runner.

#### Twenty slowest individual tests in the revised offline run

Times overlap inside each binary. These figures exclude live fixtures and compilation.

| Test | Seconds |
|---|---:|
| `every_form_for_every_role_with_csrf` | 9.150 |
| `every_page_for_every_role_in_both_languages` | 7.127 |
| `joining_worker_receives_handed_off_cdc_streams` | 7.035 |
| `two_processes_share_one_database` | 6.350 |
| `sqlite_coordination_passes_the_conformance_suites` | 5.974 |
| `two_pools_on_one_file_serialize_cas_writes` | 5.093 |
| `scenario_q_deterministic_simulation_200_seeds` | 4.710 |
| `simulated_switches_with_a_lagging_stream_never_skip_a_committed_row` | 4.004 |
| `simulated_switches_never_skip_a_committed_row` | 3.950 |
| `workers_share_only_stores_local` | 3.319 |
| `worker_start_survives_a_leader_handover` | 3.057 |
| `two_pools_share_leadership_and_the_work_queue` | 2.813 |
| `interleaved_writers_and_gc` | 2.702 |
| `login_lockout_is_per_username_and_client_ip` | 2.605 |
| `sqlite_stores_pass_the_conformance_suites` | 2.385 |
| `delegated_admin_token_cannot_mint_tokens` | 2.360 |
| `e2e_replay_preview_submit_and_two_person_approval_flow` | 2.229 |
| `e2e_meta_profile_show_history_rename_approval_and_yaml_export_import` | 2.228 |
| `console_pages_are_not_cacheable` | 2.211 |
| `approvals_list_is_paged_in_api_and_console` | 2.208 |

### Tier 1 serial retries, 20 December 2026

| Chunk | Wall seconds | Outcome |
|---|---:|---|
| postgres-s3-health | 3.84 | Passed |
| coord-pg | 137.25 | Only slots failed. The corrected isolated test passed as described above. |
| oracle-source | 110.58 | Passed, including the real planner timeout and fallback |
| s3-cas | 3.32 | Passed, exactly one winner |
| helm-and-alerts | 73.29 | Passed both alert modes |
| worker-all | 710.65 | Serial linking passed in 643 seconds. Six tests passed. One approved Oracle purge fixture lacked the required fixed cutoff. The updated fixture awaits a live retry. |
| systest | 490.82 | Both builds succeeded. Colima stopped during scenario 1 at 07:35 local time. |

The run stopped on VM loss. The remaining chunks and the 15-minute warm budget are unverified. These partial timings include cold links and cannot establish a full-suite speedup. The final offline recheck covers the PG conformance and purge fixture edits. Live validation of the changed purge fixture is still pending.

### Follow-up on a76ce91, 20 December 2026

| Chunk | Wall seconds | Result |
|---|---:|---|
| worker-all | 1086.48 | Six passed. The Oracle purge fixture supplied an approval ID without a matching record. The fixture now stores the record and awaits a live retry. Linking and compilation took 16 min 53 s. |
| coord-pg | 122.43 | All 12 passed, including slots |
| state-pg | 17.30 | All 4 passed |
| state-s3 | 58.54 | All 11 passed |
| state-doris | 69.82 | All 6 passed |
| purge-doris | 15.46 | Passed |
| sink-doris | 350.12 | All 16 passed |
| server | 188.41 | 18 passed. `two_writers_serialize_through_the_postgres_lock` returned `Busy` at `meta_write_lock.rs:176`. |

Colima stopped during `storage-matrix` at about 08:25 local time. Journal restart, both S3 election protocols, `pg/pg/pg` and `pg/pg/doris` passed. The next cell lost its PG connection during work leasing. Check for leftover `dse_it_matrix_*` schemas, Doris databases and S3 prefixes before retrying. The remaining Oracle chunks, pipeline, chaos, scale-out and the single final systest attempt did not run in this pass. This VM loss happened before systest started.

### Serial retry with 10 GiB Colima

Removed the interrupted matrix's PG schema, Doris database and three S3 objects. Both S3 prefixes were empty on recheck. The isolated PG lock race reproduced `Busy` in 14.68 s with a 10 s acquisition timeout. Twenty concurrent appends contend for one slot and each attempt needs multiple PG round trips. Extending only the test's acquisition timeout to 60 s let all four lock tests pass in 22.06 s. The 5 s lease, write budget, poll interval, exact audit IDs, CAS assertions and explicit fail-closed checks are unchanged. Production lock settings are unchanged.

| Chunk | Wall seconds including build | Result |
|---|---:|---|
| server lock tests | 28.13 | 4 passed |
| storage-matrix | 674.58 | 3 passed, including all 18 shared combinations and journal restart |
| oracle-dq | 126.84 | 5 passed, 85 s build |
| oracle-reconcile | 20.45 | 10 passed, 4.52 s build |
| oracle-bench | 190.68 | 4 passed, 117 s build |
| worker-all | 207.15 | 7 passed, including the corrected Oracle purge fixture, 142 s build |
| pipeline | 309.49 | 11 passed, 93 s build |
| chaos | 195.17 | Docker exited 125 during compilation, before test execution |

Colima stopped at 09:10:07 local time, about 34 minutes after service startup. The Docker OOM event stream ended with unexpected EOF and recorded no OOM kills. The five services had zero restarts at the last check. Oracle cleanup failed for `DSE_IT_4C2JNT_*` and `DSE_IT_DV0621_*` (MFG, RD and DBA). Check for fixtures under `dse_it_chaos_42_2a66` after restart. Scale-out and systest did not start. The matrix and pipeline test binaries alone took 874.72 s, leaving only 25.28 s of the Tier 1 budget for all other suites.

### Final three chunks before the VM migration

The old Oracle accounts were removed. No matching PG, Doris or S3 resources remained. The interrupted build had left a zero-byte CLI executable and its hard link in the Cargo volume. The first chaos attempt failed to launch it. Removing just those two paths let Cargo relink the CLI in 21.21 s. No container OOM event was recorded and all five services survived the following runs.

| Chunk | Wall seconds | Test binary seconds | Outcome |
|---|---:|---:|---|
| chaos, seed 42 | 426.21 | 390.75 | All six events ran. All 20 tables converged and 51 checkpoint samples showed no regression. |
| scale-out | 443.18 | 348.68 | All five workers received work. After three stopped, the survivors took over in 23.07 s and held 9 and 11 tables. All tables converged. |
| systest, one attempt | 515.24 | 485.21 | Scenario 2 passed. Scenario 1 exceeded the 120 s DataInit deadline. |

The scenario 1 planner took 0.205 s. The write gate drained 31 of 32 slots in 50.96 s and returned Busy. The retry logged a successful swap of 2,842 rows at 01:45:08 UTC, 127 s after the first plan. A permanent stale holder is unlikely. Gate drain takes one PG acquisition per slot while renewing the leases already held. The short fixture now uses four slots on every worker. Production capacity, lease TTLs, timeout and the cross-worker ownership assertion remain unchanged.

### Tier 1 budget analysis

The latest pre-optimization wall times for 20 distinct chunks sum to **3,926.93 s**. This combines separate runs including builds and the failed server and systest chunks. It excludes extra retries and is unsuitable as a warm passing total. Even the last three test binaries alone took 1,224.64 s, including nested builds. A new full total requires live validation after the VM migration.

* The matrix took 671.64 s inside the test binary. The 18 cells previously opened 18 server and 18 worker bundles. Nine S3 cells each ran the election checks on both sides. Short mode now opens six servers and still starts 18 workers. The matrix prints setup, election and operation timings for each cell. The original logs did not separate those costs.
* Pipeline took 31.53 s for distributed tests and 171.55 s for the six Oracle scenarios. Seeding sent 16,000 single-row inserts across both mirrors. Array DML now sends 64 batches of 250 with the same trigger, values and transaction boundaries. Both six-second stalls remain because the reverse switch asserts at least five seconds of coverage lag. Each scenario reports fixture setup and total time.
* The two drills each issued 40 sequential bootstrap and schedule commands before waiting for stream leases. Ten tables cut that to 20 commands per short drill and keep all fault injections, ownership checks, checkpoint checks and per-table comparisons. The scale-out limit remains 30 s.

### Qemu validation on 197c3b6

The PG `acquire_available` integration test passed in 5.43 s (13.38 s runner wall time), checking free-slot acquisition, exclusion of the existing holder and stale-token rejection. Both system fixtures now use the production default of 32 Doris slots.

Systest ran once and passed both scenarios. Runner wall time was **1,142.09 s**. The test binary took 1,005.57 s including an 11 min 14 s nested build of the real executables. The fresh qemu runner image and Cargo volume required first-use setup. This result validates the production-cap drain but cannot establish a warm full Tier 1 time.

On resuming at 16:12 local, Docker's qemu socket was unavailable and the watchdog process was absent. Its last sample at 16:11:35 recorded qemu PID 32024 up with RSS 5,747,616 KiB. The coordinator confirmed both qemu and its watchdog were killed at 16:11:56 by the coordinator session restart. They have since been detached from that session, with the watchdog under launchd. No full Tier 1 run had started. The new total against the 900 s budget remains pending service availability. Oracle cleanup completed after systest, and no OOM event was recorded during that run.

A drain deadline can cancel PG while commit is in flight. If commit wins before the grant callback, the unreported slots stay occupied for at most the slot TTL because no renewal starts. The swap fails closed and releases every reported grant. This bounded leak is documented in the limiter contract and gate implementation. The callback and cancellation behavior was left intact.


### Full serial qemu run on 6b560bb

The run completed in **4,838.79 seconds (80 min 38.79 s)**, **5.38 times** the 900 s budget. It returned nonzero and collected all chunk outcomes. The run began with populated host and VM Cargo caches, but several package selections still rebuilt dependencies and test binaries. This is the actual repeat-run wall time, not evidence of a fully warm build meeting its budget. Earlier mount hangs and diagnostic retries are excluded because this was a new uninterrupted invocation.

| Chunk | Seconds | Result |
|---|---:|---|
| postgres-s3-health | 3 | Passed |
| coord-pg | 182 | Passed |
| state-pg | 31 | Passed |
| state-s3 | 47 | Passed |
| state-doris | 71 | Passed |
| purge-doris | 18 | Passed |
| server | 375 | Failed, exit 101 |
| sink-doris | 552 | Passed |
| storage-matrix | 141 | Failed, exit 101 |
| s3-cas | 2 | Passed |
| helm-and-alerts | 97 | Passed |
| oracle-source | 100 | Passed |
| oracle-dq | 65 | Passed |
| oracle-reconcile | 45 | Passed |
| oracle-bench | 297 | Passed |
| worker-all | 1505 | Failed, exit 101 |
| pipeline | 381 | Passed |
| chaos | 476 | Passed |
| scale-out | 152 | Passed |
| systest | 285 | Passed |

Systest passed both scenarios with 32 writer slots. Chaos passed all ten tables and 48 checkpoint samples without regression. Scale-out passed. The reconcile source scan was skipped inside the container and remains in host Tier 0. All five services remained running with zero restart and OOM flags after the full run.

The first actionable failures were:

* Server `pg_session_pruning_bounded_batches_multi_pod_concurrent_and_background_task`, `pg_it.rs:790`, expected two remaining rows and observed four.
* Worker `shared_matrix`, `storage_matrix.rs:40`, leased zero work items after enqueue where one was expected, at the first S3 coordination cell after all nine PG cells passed.
* Worker `live_schedule_fire_to_dq_worker_to_stored_result_and_diff_alert`, `dq_e2e_it.rs:351`, did not store a Diff report for the second scheduled run.

These failures need isolated triage. The full log is `target/tier/qemu-warm-6b560bb/full`. The earlier interrupted sequence at 17:35:07 lost Docker during systest scenario 2 and did not provide a complete total.

### Isolated failure triage, 21 December

The full-run log reports 2,261.54 s of Cargo builds, including 262.74 s of builds launched inside the system tests. Subtracting those nested builds and the duplicated SQLite child measurement from test binary times leaves 2,331.74 s of test execution. Setup, Docker clients, alert tooling and other runner overhead account for the remaining 245.51 s of the 4,838.79 s run. These are serial log measurements, with nested time counted once. Test execution alone is 2.59 times the 900 s budget.

The worker chunk took 1,505 s, including a 1,372 s build and 101.40 s of tests. Build time is material across the suite at 46.7 percent of total wall time. It does not account for the entire budget miss.

| Build-time experiment | Expected mechanism | Constraint |
|---|---|---|
| Build all selected targets with one feature set before dispatch | Avoid repeated package feature changes and linking during live phases | Run builds with two jobs and keep the measured build phase separate |
| Stage a pinned source tree into the VM's native volume | Remove 9p source reads from compilation and file-scanning guards | Record the exact revision and include copy time |
| Consolidate integration targets per crate | Share one link and common fixture setup | Keep every existing assertion and independent failure reporting |
| Increase build parallelism | Overlap independent compilation | Measure memory first. A 2 GiB runner and serial links already saw pressure. |

The pruning test reproduced in isolation with four remaining rows rather than two. Its fixed 180 ms sleep allowed only one of two required PG batches to finish. Polling for exactly two rows under a ten-second bound passed all original assertions in 12.00 s of total test execution. The test predates d98e41a and 6b560bb. Validation used a pinned committed tree because another worker was editing the shared coordination types during the first retest.

The first isolated DQ attempt failed before its assertions because Doris FE was OOM-killed at 02:31:19 local (exit 137, Docker OOMKilled=true). The guest was briefly unresponsive during linking but recovered without a VM restart. The run took 1,040.85 s including the build and only 4.07 s inside the test. The wrapper completed Oracle account cleanup. This attempt does not diagnose the scheduled Diff failure.

### Resolution of the three isolated failures

All three fixes affect fixtures and preserve their correctness assertions. Reproductions used committed tree `1fe3a34` copied under `target/tier/isolate/tree`, with only the relevant fixture changes applied. This avoided compiling incomplete edits from the other worker in the shared tree.

| Failure | Reproduction and cause | Fix and validation |
|---|---|---|
| PG session pruning | Reproduced exactly, four sessions rather than two. The background task completed one two-row batch before the fixture stopped it after 180 ms. This test predates d98e41a and 6b560bb. | Poll for exactly two rows under ten seconds before stopping the task. Original batch bounds, concurrent-pruner checks and active-session checks remain. Passed in 12.00 test seconds. |
| Scheduled DQ | The historical manual scheduler shared configuration with RunningWorker's real-time scheduler. The second claim assertion had passed, ruling out a skipped or deduplicated second fire at that point. A pinned reproduction failed even the first exact-result assertion. Persisted historical progress lets the real-time scheduler enqueue catch-up work into that same queue. | Give the worker's automatic scheduler an empty configuration store while preserving the shared queue and dedup stores driven by the explicit scheduler. The two exact result counts, Pass/Diff statuses and diff alert assertions remain. Added result IDs and statuses to assertion diagnostics. Passed in 10.99 test seconds. |
| First S3 matrix lease | Reproduced exactly, zero leased items. The instrumented node reported `TakeoverPhase::Loading` immediately before enqueue. Leadership publication precedes dispatch readiness. | Wait for active leadership and a phase allowing dispatch, both on initial startup and after crash takeover. Keep the exact single-item, ID, checkpoint and completion assertions. All 18 shared combinations and crash takeover passed in 401.99 test seconds (405.16 s wall including build). |

The DQ fixture already mixed clocks before d98e41a. Persisted scheduler progress makes that mistake affect catch-up behavior, while the scheduler correctly enqueues the reported second fire. Commit 6b560bb did not change that scheduling code. For S3, 6b560bb did not change the matrix readiness check or queue implementation. The existing API intentionally held dispatch during takeover, and 8d32d2a subsequently moved durable takeover configuration into WorkerStores construction. The isolated current-tree failure demonstrates the fixture's missing readiness condition. The earlier full run used a shared worktree, so its log cannot establish a single introducing commit for every concurrently edited coordination path.

The later S3 validation included the real takeover grace. It adds roughly 25–29 s of worker readiness per S3 cell. This wait is required for correctness and the 900 s full-suite budget remains unmet. No new full-suite total is claimed after these fixture fixes.

After isolated validation, one leftover PG schema and one Doris database were removed. No Oracle fixture users or matching S3 objects remained. Doris FE had been restarted after the recorded OOM kill, and no VM restart was performed.


### Shared build preparation and PG coordination simulation

A full `scripts/it.sh` invocation now builds its selected host integration targets as one feature union. It then builds the Linux integration targets and the real server, worker and CLI before opening any live fixture. Cargo's JSON artifact output supplies the exact executable paths. The serial test phase executes those binaries directly, preserving each package's target selection, filters and libtest options. System tests use `DSE_IT_BIN_DIR` for the prepared processes. Each build and test prints its duration separately. Per-chunk and ad-hoc runs retain their existing Cargo path.

The host orchestrator parses JSON and generates temporary shell command files for the Oracle runner. These files contain paths and arguments, with credentials forwarded through the existing environment. The container image needs no additional interpreter. Tier 0 includes the launcher selection and failure-propagation tests under `scripts/tests`.

Run `scripts/coordination-sim.sh` manually for the Tier 2 PG-only simulation. It defaults to 3,000 logical tables and four fake executors, using the production PG work queue and renewal operations. Each table has one small fake record and one sink cell. It reports initial dispatch duration, distribution, lease changes, renewal errors, takeover time after aborting the largest owner, and stale write rejection. Fixture setup is outside the measurement. `DSE_SIM_TABLES` can reduce the table count for a smoke check and is capped at 3,000.

The query metric counts SQLx query-completion events in the client and divides by measured elapsed time. It does not rely on `pg_stat_statements` or mislabel API calls or transaction counts as server QPS. Protocol-only operations without a SQLx query event are outside that metric. The simulation uses no Oracle or Doris connections and drops its private PG schema on completion.


The shared-build experiment is measured in [the 22 December report](bench/tier1-build-2026-12-22.md). Repeated-cache builds took 84.97 s. Tests and overhead took 1,759.50 s, exceeding the 900 s budget. The run retained a scale-out fairness failure. No assertion was relaxed to obtain the timing.
