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
* Oracle runner chunks are `oracle-source`, `oracle-dq`, `oracle-reconcile`, `oracle-bench`, `worker-all`, `pipeline`, `systest`, `chaos` and `scale-out`. Each receives fresh Oracle accounts.

The short pipeline workload stops extra writes after at least 250 operations per writer once the scenario reaches its join point. Both switch directions, deliberate stalls, rollback, the long transaction and final comparisons remain. Short chaos halves the planned event offsets, keeps all six injections, and allows 135 seconds plus convergence. Scale-out still uses 2 → 5 → 2 workers with 12 seconds each for warmup and tail. Real lease TTLs and takeover bounds are unchanged.

## Tier 2 and coverage

* `DSE_IT_SHORT=0 DSE_IT_CHAOS_SEEDS=11,42 scripts/it.sh --chunk chaos` runs the full schedules. Set `DSE_IT_CHAOS_STATE=pg|doris|s3` to choose the checkpoint store. Use `DSE_IT_SHORT=0` with the pipeline, scale-out and Oracle bench chunks for full sizes.
* `scripts/systest.sh --scale` and `scripts/systest.sh --datainit` exercise the scale and DataInit benchmarks on sufficiently provisioned hardware.
* `scripts/matrix.sh --k8s` exercises all nine real Kubernetes cells on a provisioned Colima cluster. See [the matrix report](bench/matrix-2026-12-20.md) before attempting this.
* Run the live quickstart with the Oracle runner described in [quickstart](quickstart.md) and `DSE_IT_QUICKSTART=1`.

### Reachability audit

All 71 top-level Rust integration files under `crates/*/tests` are Cargo targets. Seven nested Rust files supply helpers through modules or includes. Tier 0 runs the workspace with all features and compiles the gated targets. Of the 41 files with an explicit `it` feature check, the live host packages are selected by their gate. Oracle source, DQ, reconcile and bench run in the Oracle container. Worker and pipeline select their live targets explicitly. System tests cover operator flow, chaos and scale-out. Tier 2 activates the extra environment gates for quickstart, scale, DataInit and the worker Kubernetes fixture. No existing test file was found without a tier. When adding a live worker, pipeline or system target, add its invocation to `scripts/it.sh` or document the Tier 2 command here.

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
