# Doris 4.1.5 FE Parse/Plan Load Spike (Literals vs Server-Side Prepared Statements)

> Date: 2026-12-23  
> Script: [dev/spikes/doris-prepare/bench_doris_prepare.py](../../dev/spikes/doris-prepare/bench_doris_prepare.py)  
> Target: Local Doris `4.1.5-release-917b20be838` (`colima-qemu`, containers `doris-fe` and `doris-be`, MySQL wire `5.7.99`, 2 GiB FE JVM heap max). All live tables were created in disposable `dse_it_prep_*` databases and dropped on exit. FE memory stayed within `1.76–2.44 GiB` (`< 3.0 GiB` cap) with `0` query errors.

---

## 1. Inventory of Repeated / Hot-Path Doris SQL in DSE

Every repeated Doris MySQL-protocol query across `dse-sink-doris`, `dse-state-doris`, `dse-reconcile`, `dse-dq`, `dse-purge-doris`, and `dse-server` (which delegates Doris SQL to `dse-state-doris`):

| Crate / File | Operation | Frequency | Current Protocol | SQL Text Shape | Notes |
|---|---|---|---|---|---|
| `dse-sink-doris/src/log_sink.rs` | `wait_visible`: `SHOW TRANSACTION FROM db WHERE ID = {txn}` | 1–2× per Stream Load commit | `COM_QUERY` | Literal-varying (`txn`) | Polls FE metadata only; backed off `100 ms → 2 s`. |
| `dse-sink-doris/src/log_sink.rs` | `max_batch_id`, `max_serial_for_epoch`, `batch_ids_since` | On startup / rewind / replay | `COM_QUERY` | Fixed (`max_batch_id`) / Literal-varying (`epoch`, `since_ms`) | Low frequency (not per poll). |
| `dse-sink-doris/src/log_sink.rs` *(time-capture)* | `log_rowids_in_range`: `SELECT DISTINCT __cdc_rowid FROM log WHERE ...` | Per mismatched settlement bucket | `COM_QUERY` (planned) | Literal-varying (`cdc_date`, `ts` bounds) | Only runs on late-commit mismatch buckets; **0** queries when counts match. |
| `dse-sink-doris/src/apply.rs` | `count_sql`: `SELECT COUNT(*) FROM log WHERE __batch_id BETWEEN ...` | 1× per CDC apply batch | `COM_QUERY` | Literal-varying (`from_batch`, `to_batch`) | Exists to reserve snowflake `write_id` space and skip empty ranges. |
| `dse-sink-doris/src/apply.rs` | `apply_sql`: `INSERT INTO raw (...) WITH base AS (...) SELECT ...` | 1× per CDC apply batch | `COM_QUERY` | Literal-varying (`from_batch`, `to_batch`, `job_id`, `id_base`) | Heavy DML; single-scan CTE. |
| `dse-sink-doris/src/ddl.rs` | `information_schema.columns` / `tables` lookups | Bootstrap / drift check | `COM_STMT_PREPARE` (`exec`/`exec_first`) | Fixed (bound `?`) | Low frequency. |
| `dse-sink-doris/src/swap.rs` | `SHOW PROC '/transactions'`, `ALTER TABLE ... REPLACE` | DataInit / Full swap only | `COM_QUERY` + `exec_first` | Fixed / Literal-varying | Rare maintenance path. |
| `dse-state-doris/src/lib.rs` | `DorisStateStore::load`, `DorisConfigStore::get`, `config_version`, blob fetch | High QPS (per poll / reload / startup) | `COM_STMT_PREPARE` (`exec_first`/`exec`) | Fixed (bound `?`) | **Already prepared**, but MOW tables lack `store_row_column = "true"`. |
| `dse-state-doris/src/lib.rs` | `DorisConfigStore::get_many` (`WHERE config_key IN (?,...)`) | Per config reload | `COM_STMT_PREPARE` (`exec`) | Fixed buckets (`16 / 64 / 256` binds) | Bounded to `<= 3` SQL shapes. |
| `dse-state-doris/src/lib.rs` | `DorisStateStore::save` / `DorisConfigStore::put` | Batched every `200 ms` (`<= 64` rows, `<= 256 KiB`) | `COM_QUERY` | Literal-varying (multi-row `INSERT`) | Uses literals because `write_seq` is 128-bit `LARGEINT` and multi-row `VALUES` is not short-circuited. |
| `dse-state-doris/src/console.rs` | `session::get`, `token::get_by_id/hash`, `approval::get` | Per console/API request | `COM_STMT_PREPARE` (`exec_first`) | Fixed (bound `?`) | **Already prepared**, but MOW tables lack `store_row_column = "true"`. |
| `dse-state-doris/src/console.rs` | Console writes (`INSERT`/`DELETE`/`UPDATE` audit, session, token) | Per login / admin write | `COM_QUERY` | Literal-varying | Low frequency; `touch_last_used` throttled to `>= 60 s`. |
| `dse-reconcile/src/doris.rs` | `doris_digest_queries` (`<= 8` `UNION ALL` probes), `doris_key_queries` | Scheduled reconcile (hourly/daily) | `COM_QUERY` | Literal-varying (serial ranges) | Gated by cluster `doris:reconcile` concurrency limit (default 4). |
| `dse-dq/src/doris.rs` | `raw_count`, `raw/log_max_serial`, `segment_fingerprints`, `fetch_segment_rows`, `log_cdc_buckets` | Scheduled DQ | `COM_QUERY` | Fixed (`raw_count`, `max_serial`) / Literal-varying (segments, serial bounds) | Gated by cluster `doris:dq` concurrency limit (default 4). |
| `dse-purge-doris/src/lib.rs` | Partition probe, `COUNT(*)`, `DELETE` / `ALTER TABLE DROP PARTITION` | Scheduled purge | `COM_QUERY` | Literal-varying (date / batch cutoff) | Low frequency; gated by `doris:ddl`. |

**Hot-path summary:** During steady-state CDC across $T$ tables, the highest-frequency Doris MySQL statements are:
1. `dse-state-doris` point lookups (`config_version`, `get`, `load`, `session`/`token`) when `metaStore`/`stateStore = doris`.
2. `apply::count_sql` + `apply::apply_sql` (2 statements per CDC flush batch per table) + `wait_visible` (`SHOW TRANSACTION`).
3. `log_rowids_in_range` on time-capture late-commit mismatches.

---

## 2. Server-Side Prepared Statement Support & Correctness Probes (Doris 4.1.5)

FE session variables (defaults on Doris 4.1.5):
- `enable_server_side_prepared_statement = true`
- `max_prepared_stmt_count = 100000`
- `enable_sql_cache = true`
- `enable_short_circuit_query = true`
- `enable_short_circuit_query_access_column_store = true`

All 11 wire-level `COM_STMT_PREPARE` + `COM_STMT_EXECUTE` probes succeeded on Doris 4.1.5:

| Probe | Result | Rows | Caveat / Finding |
|---|---|---:|---|
| MOW point lookup (`WHERE table_name = ?`, `CAST(write_seq AS STRING)`) — **no rowstore** | **OK** | 1 | `EXPLAIN` shows **`short_circuit=False`** (runs full Nereids planner + OLAP scan). |
| MOW point lookup (`WHERE table_name = ?`, raw `LARGEINT` column) | **OK** | 1 | Doris returns `LARGEINT` cleanly in binary protocol. |
| MOW point lookup (`store_row_column = "true"`, `CAST(write_seq AS STRING)`) | **OK** | 1 | `EXPLAIN` shows **`SHORT-CIRCUIT`** even with `CAST(write_seq AS STRING)`. |
| MOW `WHERE write_seq = ?` (`LARGEINT` bound as `VAR_STRING`) | **OK** | 1 | MySQL binary protocol has no 128-bit int bind type; binding as string works. |
| MOW `WHERE updated_at = ?` (`DATETIME(6)` binary `MYSQL_TYPE_DATETIME`) | **OK** | 1 | Microsecond precision preserved. |
| MOW `WHERE updated_at = ?` (`DATETIME(6)` string `'YYYY-MM-DD HH:MM:SS.ffffff'`) | **OK** | 1 | Implicit cast works cleanly. |
| `DUPLICATE KEY` `SELECT COUNT(*) ... WHERE __batch_id >= ? AND <= ?` | **OK** | 1 | No short-circuit; full Nereids plan on every execute. |
| `DUPLICATE KEY` `log_rowids_in_range` (`DATE` + `DATETIME(6)` binary binds) | **OK** | 40 | Works cleanly; no short-circuit. |
| `DUPLICATE KEY` `log_rowids_in_range` (`DATE` + `DATETIME(6)` string binds) | **OK** | 40 | Works cleanly; identical row count (40). |
| MOW `WHERE table_name IN (?, ?, ?, ?)` (4 binds) | **OK** | 4 | Works cleanly (matches `DorisConfigStore::get_many`). |
| `INSERT INTO ... SELECT ... WHERE table_name = ?` | **OK** | 0 | Prepares & executes cleanly, but does not short-circuit. |

---

## 3. Benchmark Results (FE CPU, BE CPU, Latency, SQL Cache)

Measured with `bench_doris_prepare.py --concurrency 8 --iters 2000` (22,000 total executions across 11 variants; single-connection 200-iter run showed identical relative ratios). FE and BE CPU were read directly from container cgroup v2 `/sys/fs/cgroup/cpu.stat` (`usage_usec` / `user_usec`); SQL cache hits and JVM heap from `http://127.0.0.1:8030/metrics`.

| Variant | QPS | p50 (ms) | p95 (ms) | p99 (ms) | FE CPU (µs/q) | BE CPU (µs/q) | SQL Cache Hits | FE Mem / Heap |
|---|---:|---:|---:|---:|---:|---:|---:|---|
| **Q1a** MOW lookup \| literal-vary \| `cache=off` | 87.2 | 75.5 | 176.9 | 265.5 | **13,199** | 4,978 | 0 | 2.37 GiB / 0.47 GiB |
| **Q1c** MOW lookup \| literal-300 \| `cache=on` | 75.1 | 92.1 | 193.9 | 257.9 | **15,033** | 5,904 | 442 | 2.39 GiB / 0.66 GiB |
| **Q1c2** MOW lookup \| fixed-text \| `cache=on` | 167.0 | 35.1 | 126.6 | 167.8 | **7,233** | 2,481 | 1,992 | 2.39 GiB / 1.06 GiB |
| **Q1b** MOW lookup \| prepared (no rowstore) \| `cache=off` | 88.8 | 80.4 | 167.6 | 231.6 | **11,607** (−12%) | 5,508 | 0 | 2.41 GiB / 1.21 GiB |
| **Q1b+** MOW lookup \| **prepared + `store_row_column=true`** | **155.9** | **40.6** | **105.6** | **145.6** | **2,114 (−84% / 6.2×)** | **1,007 (−80% / 4.9×)** | 0 | 2.42 GiB / 1.37 GiB |
| **Q2a** `apply::count_sql` \| literal-vary \| `cache=off` | 93.3 | 72.8 | 160.2 | 292.1 | **14,545** | 8,049 | 0 | 2.43 GiB / 0.47 GiB |
| **Q2c** `apply::count_sql` \| fixed-text \| `cache=on` | 152.8 | 41.6 | 105.6 | 149.0 | **3,256** | 1,098 | 1,992 | 2.43 GiB / 0.74 GiB |
| **Q2b** `apply::count_sql` \| prepared \| `cache=off` | 87.9 | 84.2 | 153.4 | 192.4 | **12,499** (−14%) | 8,176 | 0 | 2.43 GiB / 1.02 GiB |
| **Q3a** `log_rowids_in_range` \| literal-vary \| `cache=off` | 80.4 | 81.0 | 195.2 | 288.1 | **14,393** | 11,779 | 0 | 2.44 GiB / 0.79 GiB |
| **Q3c** `log_rowids_in_range` \| fixed-text \| `cache=on` | 123.5 | 44.1 | 158.5 | 383.2 | **3,683** | 1,389 | 1,992 | 2.44 GiB / 1.22 GiB |
| **Q3b** `log_rowids_in_range` \| prepared \| `cache=off` | 75.8 | 91.1 | 192.8 | 267.2 | **9,759** (−32%) | 9,566 | 0 | 2.44 GiB / 0.78 GiB |

### Key Findings

1. **Doris FE does NOT have a general OLAP plan cache like Oracle's shared pool.**
   - On `DUPLICATE KEY` OLAP queries (`Q2`, `Q3`) and on `UNIQUE KEY MOW` tables **without** `store_row_column = "true"` (`Q1b`), `COM_STMT_PREPARE` skips ANTLR4 lexing/parsing (saving **12%–32% FE CPU**), but Doris still runs Nereids planning and normal BE OLAP execution on every `COM_STMT_EXECUTE`. Wall latency (`p50`) is slightly *worse* (`+5–11 ms`) due to binary-protocol execute overhead.
2. **Prepared statements + `store_row_column = "true"` on MOW tables is a 6.2× FE CPU / 4.9× BE CPU win (`Q1b+`).**
   - Enabling `"store_row_column" = "true"` causes `EXPLAIN` to emit `SHORT-CIRCUIT`, activating Doris's `ShortCircuitQueryContext` fast path: FE CPU drops from **13.20 ms/q → 2.11 ms/q (−84%)**, BE CPU drops from **4.98 ms/q → 1.01 ms/q (−80%)**, and p50 latency drops from **75.5 ms → 40.6 ms**.
   - `dse-state-doris` *already* uses prepared `exec_first` for `dse_checkpoint`, `dse_config`, `dse_session`, `dse_api_token`, and `dse_approval`, but none of those tables currently set `"store_row_column" = "true"`.
3. **SQL Cache (`enable_sql_cache = true`) is ineffective for write-heavy or key-varying hot paths.**
   - `Q1c` (300 varying keys, even with zero writes) had only 442/2,000 cache hits and consumed *more* FE CPU than `cache=off` (`15.0 ms` vs `13.2 ms`). On actively written tables (`dse_checkpoint`, `cdc_log`), every flush advances tablet version and invalidates SQL cache entries immediately. It only benefits read-mostly fixed queries (e.g. `config_version`).
4. **Prepared-statement slot hygiene:** `max_prepared_stmt_count` defaults to `100,000` on FE. `mysql_async` caches prepared statements per connection (`stmt_cache_size`, default 10), so total server-side slots are bounded by `W × pool_conns × stmt_cache_size` (well under 100k as long as SQL text shapes stay fixed and bounded).

---

## 4. Recommendations

1. **Enable `"store_row_column" = "true"` on `dse-state-doris` MOW metadata tables** (`dse_checkpoint`, `dse_config`, `dse_session`, `dse_api_token`, `dse_approval`) when creating new tables. Those tables are small and point-lookup heavy; combined with the existing `exec_first` prepared calls, this immediately cuts FE CPU by **6.2×** and BE CPU by **4.9×** with zero query changes.
2. **Reduce statement count via batching rather than converting OLAP/DML queries to prepared statements:**
   - **Keep literals** on `apply_sql`, `dse-reconcile`, `dse-dq`, `dse-purge-doris`, and `DorisStateStore` multi-row `INSERT`s (switching them to `COM_STMT_PREPARE` yields little or no net win and complicates `LARGEINT` / dynamic `IN` / CTE generation).
   - **High-leverage reduction #1 (already landed in `MAXWAIT`):** Raising CDC `max_wait` default from `500 ms` → `2000 ms` reduces `apply` + `SHOW TRANSACTION` statement rate by up to **4×**.
   - **High-leverage reduction #2 (follow-up):** On the normal CDC `apply_log_to_raw` path, pass `rows_written` from `LogWriteReceipt` as an upper bound for snowflake `write_id` reservation so `apply::count_sql` can be skipped (cutting per-batch Doris SQL statements by **50%**, far larger than the 14% parse saving of preparing `count_sql`).
   - **`log_rowids_in_range` (time-capture):** Either literals or prepared `exec` (both verified working with `DATE` and `DATETIME(6)`) is acceptable; because it only executes on late-commit mismatch buckets (not every poll), statement rate is already near zero at steady state.

---

## 5. Proposed Doris Load-Safety Budget Tests (for `docs/load-safety.md`)

Currently `docs/load-safety.md` checks Oracle SQL budgets and Doris connection-pool/checkpoint-batch bounds, but has no explicit **per-poll / per-batch Doris SQL statement count budget** test. Proposed Tier 0 counting-exec tests (`< 100 ms` total):

| Path | Assertion / Budget | Where to add |
|---|---|---|
| **Idle CDC poll** | `0` Doris SQL statements per idle poll (Oracle-only). | `dse-pipeline/tests/cdc_idle_budget.rs` |
| **Active CDC flush + apply** | `<= 2` Doris SQL statements per flushed batch (`count_sql` + `apply_sql`, or `<= 1` once `count_sql` is skipped on known `rows_written`), plus `<= 2` `SHOW TRANSACTION` polls at nominal publish latency. | `dse-sink-doris/src/apply.rs` + `log_sink.rs` unit tests |
| **Time-capture settlement tick (60 s)** | `0` Doris SQL statements when Oracle bucket counts match ledger; `<= 1` `log_rowids_in_range` statement per mismatched bucket, capped by `max_backfill_buckets_per_tick`. | `dse-engine` / `dse-sink-doris` time-capture unit tests |
| **Doris checkpoint save window (200 ms)** | `<= ceil(dirty_tables / 64)` multi-row `INSERT` statements; each statement `<= 64` rows and `<= 256 KiB`. | Already partially covered in `dse-state-doris/src/lib.rs` (assert exact statement count for 300 tables → `<= 5` statements). |
| **Prepared statement shape cap** | Total distinct prepared SQL strings per `dse-state-doris` store `<= 16` (ensuring `W × pool_conns × shapes << max_prepared_stmt_count = 100,000`). | `dse-state-doris/src/lib.rs` + `console.rs` unit tests |
