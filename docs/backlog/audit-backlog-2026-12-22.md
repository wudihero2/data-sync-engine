# Consolidated Load & Resource Audit Backlog

**Sources Merged:**
1. `target/doris-sql-audit/report.md` (Doris FE SQL limits & statement inventory)
2. `target/doris-load-audit/report.md` (Doris BE/FE load safety)
3. `target/oracle-load-audit/report.md` (Oracle source load safety beyond bind variables)
4. `target/self-resource-audit/report.md` (DSE worker 2 GiB pod self-resource safety at $T = 3{,}000, W = 5$)

**Deduplication & Structure:** All overlapping findings across the four reports have been merged (see Section 2), items already being fixed are tracked in Section 1, and all remaining items are grouped into **10 mutually file-disjoint work packages (`WP-01` – `WP-10`)** so workers can execute them in parallel in separate worktrees with zero merge conflicts.

---

## 1. Track Status (verified 2026-12-23 against the code and tests on the integration branch)

| Track | Source Findings Covered | Status | Evidence |
|---|---|---|---|
| **Doris Top-5 Fixes** | `doris-load` F1 (`-235` backoff, `max_wait`/`flush_hint`), F2 (non-OOM Doris error backoff), F3 (MySQL `PoolConstraints` + shared pools), F4 (`SHOW TRANSACTION` polling in `wait_visible`; also `doris-sql` L2), F5 (`pool_max_idle_per_host` keep-alive; **deduplicated with** `self-resource` S-02) | **Done** | `ab899db`, `ed6068b`, `826c6bb`, `4f242c2`, `00e4f92`; `log_sink.rs` tests `too_many_versions_235_errors_are_tagged_and_not_oom`, `wait_visible_poll_count_is_bounded_and_starts_later`, `fixed_flush_ignores_visibility_without_changing_transaction_budget`; `RetryBackoff` in `dse-pipeline/src/stream.rs` |
| **Reconcile OR Chain** | `doris-sql` H1 (`doris_keys_sql` left-deep `OR` chain exceeding `expr_depth_limit = 3,000`) | **Done** | `7522a90`; `DORIS_KEY_RANGES_PER_QUERY = 256` chunks and merges ranges; test `doris_key_queries_bound_sparse_ranges_and_merge_touching_ranges` |
| **Oracle SQL Text & Binds** | Bind variables, fixed IN-list buckets, 1,000-item `ORA-01795` cap | **Done** | `7522a90`; `docs/oracle-sql-audit.md` |
| **Schedule-Progress `config_version` Cascade** | `self-resource` S-07 part 1 (`LeaderlessScheduler::save_progress` bumping global `config_version`) | **Done** | `5ed5ce1`, merge `10c581f`; tests in `crates/dse-worker/tests/scheduler.rs` |

---

## 2. Deduplicated Overlap Map

| Merged Topic | Appeared In | Resolved Location |
|---|---|---|
| `Doris` `pool_max_idle_per_host(0)` TCP `TIME_WAIT` port exhaustion | `doris-load` F5, `self-resource` S-02 | **Done** (Doris Top-5) |
| `wait_visible` `SHOW TRANSACTION` polling | `doris-load` F4, `doris-sql` L2 | **Done** (Doris Top-5) |
| `apply_sql` 3× `log` scan / Nereids parse load + per-batch `SET enable_insert_strict` | `doris-sql` H3 & L1, `doris-load` F7 | **WP-04** (Done) |
| `doris_segment_fingerprints_sql` 255× repeated UK `MD5` in `CASE` | `doris-sql` M1, `doris-load` F7 | **WP-06** (Done) |
| `doris_digest_sql` 64-way `UNION ALL` + Oracle 8× query budget undercount | `doris-sql` M2, `doris-load` F7, `oracle-load` F-12 | **WP-10** (Done) |
| `LeaderSnapshot` 24h bloat (memory DOM spike + `16 MiB` `max_allowed_packet` breach) | `doris-sql` H2, `self-resource` S-05 | **WP-07** (Doris transport, Done) + **WP-08** (Leader state/serialization, Done) |
| `InMemoryDqResultSink` + unbounded DQ drill-down & Reconcile key materialization | `oracle-load` F-07, `self-resource` S-03 | **WP-06** (DQ, Done) + **WP-10** (Reconcile, Done) |
| CDC open holes never pruned (200ms poll storm + 1.92 GiB RAM bloat) | `oracle-load` F-06, `self-resource` S-04 | **WP-03** (Tracker/CDC, Partial) + **WP-05** (`StateStorePositionProvider`, Done) |
| `DorisStateStore` / `DorisConfigStore` N+1 & MOW `-235` + `touch_last_used` | `doris-sql` M3/M4, `doris-load` F6 | **WP-07** (Done) |
| Verified controls (no fix needed now) | `oracle-load` F-13 (LOBs rejected in v1), `self-resource` S-10 (0 `unbounded_channel`), `doris-sql` L3 (bounded purge/DDL) | Retained as existing unit test guards |

---

## 3. Parallel Dispatch Schedule (Zero File Overlap Across All 10 Packages)

> All three waves have been dispatched and merged; the table is kept as history. Current status per package is in Section 6.

| Wave | Packages That Can Run in Parallel | Prerequisites |
|---|---|---|
| **Wave 1 (Immediate)** | **`WP-03`**, **`WP-06`**, **`WP-07`**, **`WP-08`** | None (100% disjoint from all in-progress branches and from each other) |
| **Wave 2** | **`WP-01`**, **`WP-02`**, **`WP-05`**, **`WP-09`** | Merge **Oracle SQL Text** (for `WP-01`/`WP-02`) and **Schedule-Progress Cascade** (for `WP-09`); `WP-05` can start in Wave 1 if `main.rs` is not touched by Doris Top-5 |
| **Wave 3** | **`WP-04`**, **`WP-10`** | Merge **Doris Top-5** (for `WP-04`) and **Reconcile OR Chain** (for `WP-10`) |

---

## 4. Prioritized Work Packages

### WP-01 [Critical] — Oracle Session Lifecycle, Circuit Breaker, Fetch Sizing & `TableMeta` Cache
- **Status (2026-12-23):** **Done.** Merge `b112f37`. `session.rs` tests `pooled_checkout_inits_session_once_and_skips_read_rollback`, `oracle_circuit_breaker_prevents_00018_retry_storm`, `table_meta_cache_deduplicates_concurrent_lookups`, `effective_fetch_array_size_clamps_wide_rows`; `OracleConfig.stmt_cache_size` validated `1..=500`; `CloseMode::Drop` only after fatal errors.
- **Source Findings:** `oracle-load` F-01, F-03 (connector/checkout), F-08 (`TableMeta` cache), F-09 (`stmt_cache_size`), F-11 (`fetch_array_size` width cap + `read_explicit_holes`/`fetch_extents`).
- **Files Touched:**
  - `crates/dse-source-oracle/src/config.rs`
  - `crates/dse-source-oracle/src/reader.rs`
  - `crates/dse-source-oracle/src/metadata.rs`
- **Concrete Fix:**
  1. Combine the 5 `ALTER SESSION` statements into one compound statement and execute it **once per physical session creation** (via ODPI-C pool session tag/callback) instead of on every `checkout()` and `run()` return; skip `rollback()` on read-only operations.
  2. Add a per-source circuit breaker on `OracleConnector` for `ORA-00018`, `ORA-00020`, `ORA-12516`, `ORA-12519`, `ORA-12520`, and timeouts; add full-jittered retry to both `connect()` and pooled `checkout()`; configure `wait_timeout(10s)` and idle `timeout(300s)` on `PoolBuilder`.
  3. In `OracleCheckout::drop`, call `CloseMode::Drop` only on connection-fatal errors (e.g., `ORA-03113`/`03114`/`03135`, cancelled/timed-out call, failed rollback), not normal SQL errors.
  4. Make `stmt_cache_size` configurable on `OracleConfig` (default 128, validated `1..=500`).
  5. Add width-aware `effective_fetch_array_size(cfg, columns)` (target ≤16 MiB buffer, clamped `100..=cfg.fetch_array_size`) and apply it in `read_explicit_holes` and `fetch_extents`.
  6. Add a TTL-bounded, single-flight `TableMeta` cache (e.g., 15 min TTL with invalidation) in `OracleClient`.
- **Fast Guard Tests (counting fakes + Tokio virtual time, <2s total):**
  - `pooled_checkout_inits_session_once_and_skips_read_rollback`: 100 checkouts on a counting session fake → `init_session <= pool_limit`, `rollback == 0`.
  - `oracle_circuit_breaker_prevents_00018_retry_storm`: 200 concurrent callers under `ORA-00018` over 120s virtual time → attempts bounded by half-open probes (≤20) with jittered timestamps; SQL error (`ORA-01555`) does not drop pooled session.
  - `table_meta_cache_deduplicates_concurrent_lookups`: 50 concurrent `table_metadata` calls within TTL → 1 dictionary fetch.
  - `effective_fetch_array_size_clamps_wide_rows`: 100×`VARCHAR2(4000)` clamps to ~100; narrow table stays 5,000.

---

### WP-02 [Critical] — Oracle Snapshot Planner (`ORA-01555` / TEMP Sort), `BatchIncr` Sort & CDC Purge Throttling
- **Status (2026-12-23):** **Done.** Merge `896f3f5` (`069660a`). `planner.rs` `planner_avoids_index_ffs_on_large_heap_and_bounds_partition_splits`, `sql.rs` `incremental_sql_omits_order_by`, `purge.rs` `oracle_purge_respects_batch_cap_and_pause`.
- **Source Findings:** `oracle-load` F-05, F-10 (`build_incremental_query`, `purge_execute`).
- **Files Touched:**
  - `crates/dse-source-oracle/src/planner.rs`
  - `crates/dse-source-oracle/src/sql.rs`
  - `crates/dse-source-oracle/src/purge.rs`
  - `crates/dse-pipeline/src/source.rs`
- **Concrete Fix:**
  1. In `plan_snapshot_splits`, prefer `Extents` or `SampleBlock` (lowering `DEFAULT_SAMPLE_TARGET_ROWS` from `5_000_000` to `200_000`) **before** `IndexFfs`; restrict `IndexFfs` to small tables (`num_rows <= 5_000_000`) or IOTs/views.
  2. Scale `target_splits` by `num_rows / max_rows_per_split` (e.g., `2_000_000` rows/split, clamped `8..=512`) so snapshot cursors finish quickly without `ORA-01555`.
  3. Allocate partitioned `SampleBlock` chunks proportionally across partitions (instead of `48 × P`), apply `timeout` to fallback queries, and refuse un-sampled full-table `NTILE` fallback when `num_rows > 1_000_000`.
  4. Remove `ORDER BY wm` from `build_incremental_query` (Doris MOW merges by `__seq`).
  5. Add a default `max_delete_batches: Some(500)` cap and configurable `delete_batch_pause` (default `100 ms`) to `PurgeRequest` / `purge_execute`.
- **Fast Guard Tests (<1s total):**
  - `planner_avoids_index_ffs_on_large_heap_and_bounds_partition_splits`: synthetic `TableMeta` (`num_rows = 500_000_000`, 365 partitions, and large IOT) asserts `SampleBlock`/`Extents` chosen, `estimated_rows <= max_rows_per_split`, total splits bounded, no un-sampled `NTILE` on large IOT.
  - `incremental_sql_omits_order_by` and `oracle_purge_respects_batch_cap_and_pause` (Tokio virtual time asserting pause between batches and stop at 500 batches).

---

### WP-03 [Critical] — CDC Idle Backoff, Grouped `change_probe`, Hole Backoff/Closure & Real Byte Trigger
- **Status (2026-12-23):** **Partial.** Merge `9e9427e` (`d13060f`, `0632174`). Done: poll floor and idle backoff (`cdc_idle_budget.rs`: `idle_cdc_streams_back_off`, `poll_interval_has_a_floor`), age-based hole re-read backoff (`cdc_load_budget.rs`: `permanent_hole_rereads_back_off_and_the_hole_stays_tracked`), tail range cap (`cdc_tail_caps_the_source_range_and_never_stalls`), real Arrow bytes (`wide_rows_flush_at_real_arrow_bytes`), jittered error and backlog backoff. Missing: (a) the per-source grouped `change_probe` that wakes idle streams (the 100-idle-stream budget is about 1,200 single-table `MAX(SERIAL_ID)` probes a minute, not the 240 grouped probes the guard test asked for); `change_probe` exists on `OracleClient` and as a source flag but the stream does not use it. (b) Closing holes older than `max_hole_age` after a final read was replaced on purpose by "holes are never dropped" (a hole may still fill from a very late commit), so permanent holes stay in the checkpoint at the 15-minute re-read rate.
- **Source Findings:** `oracle-load` F-02, F-03 (`CdcHandle::run` / `drain_backlog`), F-06, F-10 (`poll_holes_and_tail` range cap); `self-resource` S-01 (`buf_bytes` real size), S-04 (hole closure), S-09 (`drain_backlog` spin).
- **Files Touched:**
  - `crates/dse-core/src/cdc_holes.rs`
  - `crates/dse-engine/src/cdc.rs`
  - `crates/dse-pipeline/src/stream.rs`
- **Concrete Fix:**
  1. Enforce a safe `poll_interval_ms` floor (≥200ms, default 1,000ms) and add per-table exponential **idle backoff + jitter** (`poll_interval → 5s–10s`) in `CdcHandle::run`; wire a per-source grouped `change_probe` (`UNION ALL` of up to 32 tables) to wake idle streams only when `max_serial > hw`.
  2. Add **age-based per-hole re-poll backoff** in `Tracker` / `CdcStreamJob` (<5s: every tick; 5–60s: 2s; 1–10m: 15s; 10–60m: 60s; >`hole_suspect_after`: 15m) plus verified archival/closure of holes older than `max_hole_age` after a final Oracle read.
  3. Cap `poll_holes_and_tail`'s tail `SplitPayload::Serial` upper bound to `hw + max_poll_serials` (or use `FETCH FIRST`) so Oracle never transfers 200k serials only for Rust to slice 20k.
  4. Replace hardcoded `buf_rows * 128` in `CdcStreamJob::step_once` with actual Arrow `get_array_memory_size()` and a per-table `PendingRows` byte cap (e.g., 16 MiB).
  5. Add full jitter to `CdcHandle::run` error backoff and exponential backoff+jitter (50ms→500ms) to `drain_backlog` retries/waits.
- **Fast Guard Tests (Tokio virtual time + counting `FakeOracle`, <2s total):**
  - `idle_cdc_streams_back_off_and_group_change_probe`: 100 idle streams over 60s virtual time → total Oracle polls stay below budget (≤240 grouped probes, not 30,000).
  - `permanent_hole_backs_off_and_closes_after_max_age`: 1 rolled-back serial over 2h virtual time → <100 hole queries (not 36,000) and hole map shrinks to 0 after `max_hole_age` verification.
  - `cdc_tail_caps_oracle_range_and_measures_real_arrow_bytes`: 150k-serial backlog requests ≤`max_poll_serials`; wide-row `PendingRows` flushes at real `max_bytes`.

---

### WP-04 [Critical] — Doris Stream Load Memory Guard, Streaming JSON Encoder & `apply_sql` CTE Refactor
- **Status (2026-12-23):** **Done.** Merge `61889a4` (`183ba68`, `4f242c2`). `log_sink.rs` `stream_load_encodes_only_after_acquiring_txn_permit`; `apply.rs` `apply_sql_uses_single_base_cte_and_no_per_batch_set`; `SET enable_insert_strict` runs in pool setup.
- **Source Findings:** `self-resource` S-01 (pre-permit JSON buffering), S-07 (async-thread `encode_log`); `doris-sql` H3 & L1 (`apply_sql` 3× projection + per-batch `SET`); `doris-load` F7 (`apply_sql`).
- **Prerequisite:** Merge **Doris Top-5** first.
- **Files Touched:**
  - `crates/dse-sink-doris/src/log_sink.rs`
  - `crates/dse-sink-doris/src/raw_writer.rs`
  - `crates/dse-sink-doris/src/apply.rs`
- **Concrete Fix:**
  1. Acquire `doris.transactions` permit (and a worker-wide byte-budget semaphore, e.g., 384–512 MiB) **before** calling `encode_log` / `encode_flat` so at most `doris_concurrency_limit` JSON bodies exist in RAM at once.
  2. Rewrite `encode_log` / `encode_flat` to stream JSON directly with `serde_json::Serializer` (zero `serde_json::Map` / `Value::Object` allocations) and offload batches >1,000 rows to `tokio::task::spawn_blocking`.
  3. Refactor `apply_sql` to scan `log` and project `json_payload` **once** inside a `WITH base AS (...)` CTE (cutting SQL/AST size and BE `VARIANT` extraction by ~3×).
  4. Move `SET enable_insert_strict = true` to MySQL pool connection init (`OptsBuilder::init`) instead of executing it on every `apply_log_to_raw` call.
- **Fast Guard Tests (<1s total):**
  - `stream_load_encodes_only_after_acquiring_txn_permit`: 200 concurrent `write_log` calls against a barriered fake `Doris` (`limit = 8`) → peak concurrent encoded bodies ≤8 and total buffered bytes ≤ budget.
  - `apply_sql_uses_single_base_cte_and_no_per_batch_set`: SQL snapshot test asserting `WITH base AS` appears once, `json_payload` is projected once per column (not 3×), and `SET enable_insert_strict` is not sent per apply.

---

### WP-05 [Critical] — Unified Worker/Server Oracle Pooling, `BoundedSource` Permit Fix, DDL/DQ Caps & Cache Eviction
- **Status (2026-12-23):** **Done.** Merge `bf683de` (`4e82677`, `79788e4`). `pipeline_executor.rs` `unified_oracle_pool_and_bounded_source_cap_sessions`, `stream_handoff_evicts_table_caches`, `midnight_purge_and_dq_burst_respects_cluster_caps`; `dq_executor.rs` `position_provider_caps_expanded_holes`; `doris:dq`, `doris:reconcile` and `doris:ddl` scopes; `dse-purge-doris` sets `time_zone` in pool setup; `bootstrap_table` checks leading indexes.
- **Source Findings:** `oracle-load` F-04, F-08 (worker/server pooling), F-10 (bootstrap index check); `self-resource` S-04 (`StateStorePositionProvider` cap), S-08 (cache eviction); `doris-load` F7 & F8 (cluster `doris:dq`/`reconcile`/`ddl` caps + `dse-purge-doris` `utc_conn`).
- **Files Touched:**
  - `crates/dse-worker/src/pipeline_executor.rs`
  - `crates/dse-worker/src/dq_executor.rs`
  - `crates/dse-worker/src/purge_executor.rs`
  - `crates/dse-worker/src/main.rs`
  - `crates/dse-pipeline/src/bootstrap.rs`
  - `crates/dse-server/src/bootstrap.rs`
  - `crates/dse-purge-doris/src/lib.rs`
- **Concrete Fix:**
  1. Route Pipeline, `DynamicDqExecutor`, `DynamicReconcileSides`, and `PurgeJobExecutor` through `DynamicPipelineLoader`'s single shared per-source `OracleClient` pool + shared `oracle_permits` / distributed `ConcurrencyLimiter` (`"oracle:{source}"`); give `dse-server` `TableBootstrapper` a bounded pool (`max_connections = 2`) per source.
  2. Fix `BoundedSource` so its permit is owned by the streaming reader task until EOF/drop (not released after batch 1).
  3. Defer mirror `source_schema` introspection in `ensure_table_loaded` until `SwitchSource` runs; check `TableMeta.indexes` for a leading index on `SERIAL_ID` / `watermark_column` during `bootstrap_table`.
  4. Cap total expanded `open_holes` in `StateStorePositionProvider::position_for` (e.g., max 10,000 total across all spans).
  5. Evict table entries from `PipelineContext.tables`, `OracleEngineSource.tables`, `Bindings`, `Doris.gates`, and `observed_max` when a stream is drained/handed off.
  6. Gate DQ, Reconcile, and Purge/Swap/Bootstrap DDL with cluster-wide `ConcurrencyLimiter` scopes (`doris:dq`, `doris:reconcile`, `doris:ddl`, default 4 slots); move `SET time_zone = '+00:00'` in `dse-purge-doris/src/lib.rs` to pool init.
- **Fast Guard Tests (<1s total):**
  - `unified_oracle_pool_and_bounded_source_cap_sessions`: 20 `DataInit` splits + 50 CDC streams + 4 DQ + 4 Reconcile jobs → peak active Oracle sessions ≤ cap, paused `BoundedSource` retains permit.
  - `stream_handoff_evicts_table_caches` and `position_provider_caps_expanded_holes`.
  - `midnight_purge_and_dq_burst_respects_cluster_caps`: 200 simultaneous Purge/DQ jobs under virtual time → concurrent executions ≤ 4.

---

### WP-06 [Critical] — DQ Ring Buffer, Bounded Drill-Down & Doris MD5 Subquery Refactor
- **Status (2026-12-23):** **Done.** Merge `fdba1ab`. `dse-dq` tests `in_memory_dq_sink_evicts_oldest_above_cap`, `doris_fingerprint_sql_computes_uk_md5_once`, `dq_drill_down_bounds_queries_and_rows`; `OracleDqClient` sets call timeout and fetch size; Doris pool sets `time_zone` once.
- **Source Findings:** `self-resource` S-03 (`InMemoryDqResultSink` + drill-down OOM); `oracle-load` F-07, F-11 (`OracleDqClient` fetch size); `doris-sql` M1, L1 (`utc_conn`); `doris-load` F7 (DQ MD5).
- **Files Touched:**
  - `crates/dse-dq/src/sink.rs`
  - `crates/dse-dq/src/checks.rs`
  - `crates/dse-dq/src/sqlgen.rs`
  - `crates/dse-dq/src/oracle_exec.rs`
  - `crates/dse-dq/src/doris.rs`
- **Concrete Fix:**
  1. Convert `InMemoryDqResultSink.rows` to a bounded `VecDeque<DqReport>` ring buffer (max `1_000` reports).
  2. Cap `mismatched_segments` drilled down per run (e.g., max 2) and add `FETCH FIRST :limit ROWS ONLY` / `LIMIT` (e.g., `10_000`) to `oracle_fetch_segment_sql` and `doris_fetch_segment_sql`; for `HashBuckets`, fetch mismatched segments in a single scan instead of $K$ full table scans.
  3. Compute `seg_key` once in an inner subquery in `doris_segment_fingerprints_sql` (mirroring Oracle) and enforce `MAX_DORIS_SEGMENTS = 256`.
  4. Avoid calling `cdc_serial_bounds` 3× per job; set `call_timeout` (e.g., 300s) and `fetch_array_size`/`prefetch_rows` in `OracleDqClient`; move `SET time_zone = '+00:00'` in `dse-dq/src/doris.rs` to pool init.
- **Fast Guard Tests (<1s total):**
  - `in_memory_dq_sink_evicts_oldest_above_cap`: insert 5,000 reports → `len == 1_000`.
  - `doris_fingerprint_sql_computes_uk_md5_once`: 256 `HashBuckets` segments → `MD5(` appears twice total (1 UK + 1 row), not 256×.
  - `dq_drill_down_bounds_queries_and_rows`: 8 mismatched segments on counting fake → ≤2 drill-down queries, SQL includes row cap, `cdc_serial_bounds` called once.

---

### WP-07 [High] — `dse-state-doris` Checkpoint Batching, Snapshot Size Safety & Prepared Metadata Queries
- **Status (2026-12-23):** **Done.** Merge `d9d0f10`. `dse-state-doris` tests `doris_checkpoint_batching_bounds_inserts_and_packet_size`, `large_leader_snapshot_round_trips_under_packet_limit`, `config_get_many_and_token_touch_throttle`; oversized payloads go through chunked blob rows; `ControlStore` reads config with `get_many`.
- **Source Findings:** `doris-sql` H2, M3, M4; `doris-load` F6.
- **Files Touched:**
  - `crates/dse-state-doris/src/lib.rs`
  - `crates/dse-state-doris/src/console.rs`
  - `crates/dse-worker/src/snapshot.rs`
- **Concrete Fix:**
  1. Coalesce `DorisStateStore` checkpoint writes across tables on a worker into a single multi-row `INSERT` every 100–500ms (capped at `256 KiB`/statement), cutting `dse_checkpoint` MOW versions from 600/s to ~10–50/s.
  2. Route oversized `DorisStateStore` payloads (>64 KiB, notably `.dse-meta-leader-snapshot`) via Stream Load or chunked rows so they never breach Doris `max_allowed_packet = 16 MiB`.
  3. Implement batched `ConfigStore::get_many` (`WHERE config_key IN (...)` in chunks of 500) to eliminate the $W \times T$ N+1 config reload burst.
  4. Convert high-QPS point lookups (`get`, `load`, `session::get`, `token::get_by_*`, `approval::get`) to prepared `conn.exec_first`; simplify `delete_for_user` to `DELETE ... WHERE username = ?`; throttle `touch_last_used` to at most once per 60s per token.
- **Fast Guard Tests (Tokio virtual time + counting fake, <1s total):**
  - `doris_checkpoint_batching_bounds_inserts_and_packet_size`: 3,000 checkpoint saves over 10s virtual time → `INSERT` count $O(W \cdot s)$, max SQL packet ≤256 KiB; 20 MiB snapshot routes to Stream Load/chunks without failing.
  - `config_get_many_and_token_touch_throttle`: 3,000 table reloads → ≤6 batched queries; 100 API calls in 10s virtual time → 1 `touch_last_used` write.

---

### WP-08 [High] — K8s/S3 Leader Memory, Streaming Snapshot Serialization & Filtered Work-Item Listing
- **Status (2026-12-23):** **Done.** Merge `ae13010` (`679c7b7`, `ac3de46`, `da79f96`, `6fb484d`, `8363f3b`). `crates/dse-coord-k8s/tests/leader_memory.rs`: `leader_snapshot_stays_compact_with_3000_tables_and_50k_cron_fires`, `follower_lists_only_active_work_items_over_rpc`, plus cron watermark tests. `ConfigSnapshotStore::save` still builds one `serde_json::Value` because `ConfigStore::put` takes a value; the tree is built once and the compacted snapshot keeps it small.
- **Source Findings:** `self-resource` S-05, S-09 (`list_work_items` RPC dump).
- **Files Touched:**
  - `crates/dse-coord-k8s/src/leader_state.rs`
  - `crates/dse-coord-k8s/src/takeover.rs`
  - `crates/dse-coord-k8s/src/rpc.rs`
  - `crates/dse-coord-local/src/lib.rs`
- **Concrete Fix:**
  1. Drop `LeaderMemoryState.recovered_checkpoints` immediately after `rebuild()` computes `token_offset` (read on demand if inspected).
  2. Serialize `LeaderSnapshot` directly with `serde_json::to_vec` instead of constructing an intermediate `serde_json::Value` DOM tree.
  3. Compact 24h finished cron `work` and `fires` per schedule into `(schedule, max_fire_at)` watermarks instead of retaining 144,000 individual records in memory and snapshots.
  4. Add an active-only `list_active_work_items` RPC/method (excluding `Done` items) for `rebalance_tick`.
- **Fast Guard Tests (<1s total):**
  - `leader_snapshot_stays_compact_with_3000_tables_and_50k_cron_fires`: assert `recovered_checkpoints` is empty after `rebuild()`, compacted snapshot JSON ≤5 MiB, and `list_active_work_items` returns only active items (0 `Done` items).

---

### WP-09 [High] — Worker Lease-Renewal Batching, Lock-Free `ControlStore` Refresh, Non-CDC Retry Backoff & `PgStateStore` Leak Fix
- **Status (2026-12-23):** **Done.** Merge `eaa6c48` (`06e473d`, `91aa8e4`). `crates/dse-worker/tests/wp09_guards.rs` `batched_lease_renewals_bound_tasks_and_rpcs`, `non_cdc_split_failure_backs_off_with_capped_exponential_delay_and_recovers`; `dse-state-pg` `pg_state_store_write_seqs_bounded_across_token_turnover`; `rebalance_next_interval` is 15-30 s jittered. The doc's test name `non_cdc_split_failure_backs_off_and_caps_retries` became the longer name above.
- **Source Findings:** `self-resource` S-06, S-07 (`PollCache` mutex across `.await`), S-08 (`PgStateStore.write_seqs`), S-09 (`rebalance_tick` + dispatcher slot wait); `oracle-load` F-03 (non-CDC `work_queue.fail` infinite retry).
- **Prerequisite:** Coordinate `crates/dse-pipeline/src/control.rs` with the in-progress **Schedule-Progress Cascade** fix.
- **Files Touched:**
  - `crates/dse-worker/src/runtime.rs`
  - `crates/dse-engine/src/runtime.rs`
  - `crates/dse-engine/src/write_gate.rs`
  - `crates/dse-pipeline/src/control.rs`
  - `crates/dse-state-pg/src/lib.rs`
- **Concrete Fix:**
  1. Consolidate per-table `work_queue` renewal tasks (`runtime.rs`) and `EnumeratorLease` renewal tasks (`dse-engine/src/runtime.rs`) into batched worker-level renewal loops (cutting 1,200 tasks/worker down to 2 tasks/worker).
  2. In `WriteGate`, avoid spawning a `tokio::spawn` renewal task for short (<`ttl/3`) writes (use a shared worker renewal wheel).
  3. In `ControlStore::poll`, release the `PollCache` lock before calling `config_version().await` (single-flight refresh).
  4. In `PgStateStore`, change `write_seqs` from `BTreeMap<(String, u64), i64>` to `BTreeMap<String, (u64, i64)>` so old tokens are overwritten instead of leaking forever.
  5. Add exponential retry delay + `max_attempts` cap for failed non-CDC splits in `RunningWorker`, and switch `rebalance_tick` to active-only listing at 15–30s jittered interval.
- **Fast Guard Tests (Tokio virtual time + counting fakes, <1s total):**
  - `batched_lease_renewals_bound_tasks_and_rpcs`: 300 active streams over 15s virtual time → $O(1)$ renewal tasks.
  - `pg_state_store_write_seqs_bounded_across_token_turnover`: 1,000 lease handovers → `write_seqs.len() == 1`.
  - `non_cdc_split_failure_backs_off_and_caps_retries`: failing non-CDC split stops after `max_attempts` with increasing delays.

---

### WP-10 [Medium] — Reconcile Digest Batching, Budget Accounting, Bounded Key Fetch & `DataInit` Split Backoff
- **Status (2026-12-23):** **Done.** Merge `01a3a98` (`6cf0a6c`). `crates/dse-reconcile/tests/fake_sides.rs` `reconcile_respects_actual_sql_budget_and_max_keys`; `datainit.rs` `datainit_split_retry_uses_exponential_jittered_backoff`; `runners.rs` `shared_permit_uses_exponential_jittered_backoff`; scheduled runs resume from `last_reconciled_serial`.
- **Source Findings:** `oracle-load` F-12, F-11 (`OracleCdcSide` fetch size), F-03 (`DataInit` split retry); `doris-sql` M2; `doris-load` F7 (Reconcile 64-way `UNION ALL`); `self-resource` S-03 (Reconcile `whole` keys), S-09 (`shared_permit` spin).
- **Prerequisite:** Merge **Reconcile OR Chain** (`dse-reconcile/src/sql.rs`) first.
- **Files Touched:**
  - `crates/dse-reconcile/src/lib.rs`
  - `crates/dse-reconcile/src/engine.rs`
  - `crates/dse-reconcile/src/sql.rs`
  - `crates/dse-reconcile/src/oracle_side.rs`
  - `crates/dse-pipeline/src/runners.rs`
  - `crates/dse-pipeline/src/datainit.rs`
- **Concrete Fix:**
  1. Align `ReconcileLimits::max_probes_per_query` with Oracle's batch size (`8`) or charge `rep.oracle_queries` by actual SQL statements executed (`probes.len().div_ceil(8)`); batch `doris_digest_sql` to ≤8–16 `UNION ALL` branches per query.
  2. Default `window_minutes` (e.g., 24h) or persist `last_reconciled_serial` so scheduled Reconcile does not re-scan the entire unpurged CDC history.
  3. Pass `max_keys` into `oracle.keys(&whole, max_keys)` (with SQL `FETCH FIRST`) so Reconcile never materializes unbounded missing ranges in RAM; configure `fetch_array_size`/`prefetch_rows` in `OracleCdcSide::rows`.
  4. Add exponential backoff + jitter to `DataInit::write_split` retries and `runners::shared_permit` wait loop.
- **Fast Guard Tests (Tokio virtual time + counting fakes, <1s total):**
  - `reconcile_respects_actual_sql_budget_and_max_keys`: 64 differing buckets + 1M missing serials with `max_keys = Some(500)` → actual Oracle SQL calls ≤ `max_queries / 2`, `doris_digest_sql` ≤16 `UNION ALL` branches, keys materialized ≤500.
  - `datainit_split_retry_uses_exponential_jittered_backoff`: failing split retries with increasing delays under virtual time.

---

## 5. Verification Run (2026-12-23)

The guard tests named in Section 4 were run together on the integration branch with `cargo test --offline --workspace --lib --tests -- <names>`: every guard that exists passed (38 tests, 0 failed). Two names differ from this document (`WP-03` guards live in `cdc_load_budget.rs` and `cdc_idle_budget.rs` under other names; the `WP-09` non-CDC test is longer). Nothing was found that contradicts a "Done" claim.

## 6. Status Summary and Remaining Work

| Package | Status | Remaining |
|---|---|---|
| WP-01, WP-02, WP-04, WP-05, WP-06, WP-07, WP-08, WP-09, WP-10 | **Done** | none |
| WP-03 | **Done** (grouped probe, branch `probe`); hole closure part decided against | grouped `change_probe` wake for idle streams: Done (see below); hole closure after `max_hole_age` (decided against, see WP-03) |
| Doris Top-5, Reconcile OR Chain, Oracle SQL Text & Binds, Schedule-Progress Cascade | **Done** | none |

**Open: grouped change probe (WP-03 item 1).** Proposal, about 300-400 lines in `dse-pipeline/src/stream.rs` plus a small trait method on the engine source (no change to `cdc.rs`): one probe task per source, started by the first idle stream, runs `change_probe` for up to 32 idle tables (`UNION ALL`, existing `build_change_probe_queries`; time-capture tables use `time_change_probe`) at the idle ceiling (5 s), and wakes a stream through its `Notify` only when `max_serial > hw`. Streams then idle-sleep on the notify with the existing 5-10 s timer as a safety net, so a lost wake costs one tick. Guard test: 100 idle streams for 60 s of virtual time make at most 240 probe statements, and a change on one table is read within one probe period. Needs the `time_capture` branch to land first so that the probe covers both modes.

**Done (branch `probe`): grouped change probe (WP-03 item 1).** `dse-pipeline/src/probe.rs` holds a per-source `ProbeCoordinator`; `EngineSource::probe_changes` is the trait hook, and `cdc.rs` gained one line (`mod idle_wake;`). Streams at the idle ceiling register and sleep on a `Notify`. A tick every 5 s runs `change_probe` / `time_change_probe` (at most 32 tables per statement, serial and time in separate statements) and wakes only the streams whose table moved. A failed probe, a table missing from the answer or a kind mismatch wakes the stream, which then polls on its own. A stream sleeps at most 30 s (safety net) and never past its next hole re-read, buffered flush or time-mode sweep. Guard (`cdc_probe_budget`, virtual time, 100 idle tables, 60 s steady state): 1,296 single-table polls before, 200 polls plus 48 grouped statements (at most 4 per tick, each at most 32 tables) after.
