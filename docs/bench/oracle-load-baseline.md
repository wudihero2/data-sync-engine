# Oracle load baseline (2026-12-25)

`docs/bench/oracle-load-baseline.json` is the reference for `scripts/oracle-load-diff.py` and for `scripts/it.sh --oracle-profile` (see [testing](../testing.md), "Oracle load profile and baseline diff"). It combines two runs each of `oracle-source`, `oracle-reconcile`, `oracle-dq` and `pipeline-time` (`DSE_IT_SHORT=1`, standard fixture data, Oracle 23ai Free in Colima). The branch is `ora-load`, which adds session tagging (`MODULE 'dse'`, `ACTION <job kind>`, `CLIENT_IDENTIFIER <worker id>`).

**Refreshed (second version)** on the `ora-load` tree with `integ-failed` merged and the time-capture index hint (see "Settle query plan flip", "Fix"). Reviewed reason: the hint and the `INVISIBLE`-index filter change the text of the four time-capture range statements and of the index metadata query, and the merge brought statements from `integ-failed` (time reconcile, `TD_*`/`TR_*` tests) that showed as `NEW`. A single new run of `oracle-source` or `pipeline-time` against it shows 0 `NEW` and 0 flags. **Third version:** only the `oracle-source` chunk was regenerated (two runs) after the LTZ bound change. Reviewed reason: the new LTZ equivalence test adds its statements, in both the previous and the new form, to that chunk; no other chunk runs LTZ SQL, so the other chunks are unchanged.

**Refreshed (fourth version, 2026-12-26)** on `main` (`217e325`) across all four chunks (two sequential runs each). Reviewed reason: `fix-cursor` (fixed bind types, 1 child cursor per `SQL_ID`, `NVARCHAR2` split test), `fix-conn` (pooled `OracleEngineSource`, `.read_only()` on `with_conn` changing `init_session` text, `V$SYSSTAT` logons check), and `test-speed3` (parallel `time_capture_it` and `serial_reconcile_uses_data_dates_against_live_oracle_and_doris` in `oracle-reconcile`) changed session-init text, added new test SQL, and shifted cursor/execution counts. `scripts/oracle_load_profile.py` also normalizes the lowercase `dse_it_<6>_<role>` alias prefix used by the bind-type test in `oracle_it`. Key before → after numbers (two-run sums):

* **`init_session` executions (connection reuse via `fix-conn`):** `pipeline-time` **1,058 → 7** (−99.3%; total parses 1,963 → 162, wall time 109–146 s → 38–58 s); `oracle-reconcile` **60 → 18** (−70%, despite adding the serial-reconcile step, 24 → 39 statements); `oracle-dq` 66 → 65; `oracle-source` 185 → 233 (new bind-type/`NVARCHAR2`/read-only tests, 113 → 136 statements).
* **Child cursors (`fix-cursor`):** in `oracle-source` (2 runs / 2 `SQL_ID`s), `ALL_TAB_COLUMNS` **11 → 2** (1.0/SQL_ID), `ALL_TABLES` **11 → 2** (1.0/SQL_ID), `ALL_INDEXES` **8 → 2** (1.0/SQL_ID), `ALL_TAB_PARTITIONS` **4 → 1** (1.0/SQL_ID), and `ALL_CONSTRAINTS` **11 → 6**. In the new bind-type test, unfixed binds produce 3 children/run (`dse_it_#_rd_#_plain`: 6/2 runs) while fixed binds produce **1 child/run** (`dse_it_#_rd_#_ident`: 2/2 runs), and all three `NK_BIND` (`NVARCHAR2`) split shapes stay at 1 child/`SQL_ID`.
* **Logons check (`fix-conn`):** `SELECT VALUE FROM V$SYSSTAT WHERE NAME = :1` (`sql:b7d8c096d79c9de0`) is now recorded in `oracle-reconcile` (8 execs) and `pipeline-time` (12 execs).
* **Strict verification:** a fresh `scripts/it.sh --chunk <c> --oracle-profile --strict` run against the refreshed baseline gives **0 `NEW` and 0 flags** on both `oracle-source` (136 statements, 14 s) and `pipeline-time` (47 statements, 40 s).

The sections below up to "Per-statement diff" describe the first version (before the merge); "Index hint: live before and after" compares the two versions.

## Session tagging: before and after

Before means the base `integ-failed` (6611934) with the harness only; after means the same plus session tagging. There were two runs per side, and each profile is the per-cursor `V$SQL` delta of the step. *Private* statements carry the run's own owner in their text, so their cursors are new in every run. The others are on public objects (`DUAL`, `V$` and `DBA_` views) and share cursors, and their hard-parse counts move with shared-pool churn: two runs of the base code gave 262 and 478 loads in `oracle-source`.

| run | chunk | statements | executions | parse calls | private statements | private executions | private parse calls | private hard parses | MODULE |
|---|---|---|---|---|---|---|---|---|---|
| before | oracle-source | 104 | 630 | 388 | 68 | 205 | 82 | 74 | other |
| before | oracle-reconcile | 24 | 100 | 94 | 11 | 41 | 35 | 12 | other |
| before | oracle-dq | 13 | 54 | 19 | 9 | 17 | 11 | 13 | other |
| before | pipeline-time | 41 | 1262 | 1129 | 27 | 407 | 407 | 46 | other |
| before2 | oracle-source | 97 | 581 | 343 | 68 | 205 | 82 | 74 | other |
| before2 | oracle-reconcile | 24 | 99 | 93 | 11 | 40 | 34 | 12 | other |
| before2 | oracle-dq | 12 | 53 | 18 | 8 | 16 | 10 | 12 | other |
| before2 | pipeline-time | 41 | 847 | 769 | 27 | 270 | 270 | 50 | other |
| after | oracle-source | 105 | 653 | 411 | 70 | 216 | 93 | 76 | dse |
| after | oracle-reconcile | 24 | 100 | 94 | 11 | 39 | 33 | 12 | dse |
| after | oracle-dq | 13 | 54 | 19 | 9 | 17 | 11 | 13 | dse |
| after | pipeline-time | 41 | 1250 | 1118 | 27 | 402 | 402 | 46 | dse |
| after2 | oracle-source | 100 | 607 | 369 | 70 | 216 | 93 | 76 | dse |
| after2 | oracle-reconcile | 24 | 101 | 95 | 11 | 41 | 35 | 12 | dse |
| after2 | oracle-dq | 12 | 53 | 18 | 8 | 16 | 10 | 12 | dse |
| after2 | pipeline-time | 38 | 1311 | 1181 | 27 | 444 | 444 | 50 | dse |

Results:

* Tagging adds no statement, no parse call and no round trip. On private cursors, executions, parse calls and hard parses are identical in `oracle-reconcile` (12 hard parses on both sides), `oracle-dq` (13 and 12) and `pipeline-time` (46 and 50; executions follow the CDC polling time). The `MODULE`, `ACTION` and `CLIENT_IDENTIFIER` values are OCI attributes that travel with the next call. They never appear in `V$SQL` as SQL.
* `oracle-source` shows 2 more private statements per run, with 11 more executions and 11 more parse calls. These are the batched purge DELETEs (`DELETE FROM … DSE_PURGE_HEAP_CDC` and `… DSE_TPURGE_HEAP_CDC`, 8 and 3 executions). The test runs them as the schema owner, which the profile excludes, so they were invisible before. With tagging they report `MODULE 'dse'` and are now counted. Their SQL did not change.
* `MODULE` is `dse` on every statement after the change (before: the test binary name, recorded as `other`).
* The diff of the combined before and after profiles raises no `GETS`, `CPU`, `FULLSCAN` or `LITERAL` flag. The only flags are the two `NEW` purge DELETEs above.
* Two runs of identical code gave 0 flags in `oracle-dq`, `oracle-reconcile` and `oracle-source`. `pipeline-time` gave one real plan flip, in 1 of the 4 runs. The baseline was built from the two after runs, which both chose the range scan, so it holds only that plan. See "Settle query plan flip" below.

Profile cost: each read takes about 1 s (at most 3,000 child cursors; about 350 to 1,400 rows in `V$SQL` here). Each step makes one read before it starts, one every 15 s while it runs and one at the end, so `pipeline-time` makes about 10. Chunk wall time stays within the runs' normal spread (`oracle-source` 13 to 45 s, `pipeline-time` 109 to 146 s).

## Settle query plan flip

**Statement** (`sql:917b1980ba6bd5ac` before the fix below, `build_time_cdc_bucket_count_query` in `dse-source-oracle` `sql.rs`, called once per `sweep_interval` (60 s) per time-capture table through `time_bucket_counts`):

```sql
SELECT TRUNC("CDC_CREATED_AT", 'MI') AS bucket_ts, COUNT(*) AS row_cnt
  FROM "<owner>"."<queue table>"
 WHERE "CDC_CREATED_AT" > :1 AND "CDC_CREATED_AT" <= :2
 GROUP BY TRUNC("CDC_CREATED_AT", 'MI')
```

**Plans** (both index-only, on the `CDC_CREATED_AT` index):

* `HASH GROUP BY; FILTER; INDEX RANGE SCAN <queue>_TS`: chosen in 7 of 8 profiles.
* `HASH GROUP BY; FILTER; INDEX FAST FULL SCAN <queue>_TS`: chosen in 1 of 4 base runs, with 3 executions and 20 gets/exec on a table with 3 rows.

**Why it flips.** The `:1`/`:2` window is always the whole settle window (`sweep_window`: 2 h by default, back from `max(db_now, hw)`). In `serial_table_migrates_*` the `TM_*` queue table is new and holds a few rows. The DBA-step index gets its statistics at `CREATE INDEX`, and the cost of a range scan (1) and a fast full scan (2) is nearly the same. The plan is fixed at hard parse from the **peeked binds**. When the window covers the whole tiny table, a fast full scan is as cheap as a range scan, and either can win. Missing table statistics and dynamic sampling only decide the near-tie; adaptive plans are not involved, because the plan has no adaptive step.

**Can it pick the worse plan on a large table?** Yes, through bind peeking. A disposable `DSE_IT_*_PF` schema held a 150,000-row queue table spanning 3 days, so the 2 h window is about 4,170 rows (2.8%). Gets per execution were the average of 3 executions:

| Statistics on the queue table | Default plan, 2 h window | Gets/exec, default | Forced range scan (`INDEX_RS_ASC`) | Forced fast full scan |
|---|---|---|---|---|
| Fresh `GATHER_TABLE_STATS` | INDEX RANGE SCAN | 17.7 | 15 | 490 |
| None (dynamic sampling) | INDEX RANGE SCAN | 46.3 | 15.7 | 492 |
| Stale: gathered at 3 rows (index created on a new table) | INDEX RANGE SCAN | 16.7 | 14 | 506 |
| Stale: gathered when the table held only 2 h of rows | INDEX RANGE SCAN | 16.7 | 14 | 576 |
| Empty: gathered at 0 rows, never regathered (as with locked queue-table stats) | INDEX RANGE SCAN | 16.7 | 14 | 506 |
| Fresh, but the cursor was **first parsed with a window covering the whole table** | **INDEX FAST FULL SCAN** | **≈489** for every later 2 h sweep (13 executions) | ≈15 for every later 2 h sweep | n/a |

With every statistics state, a cursor parsed for a normal 2 h window picks the range scan. The bad case is a hard parse while the window covers (nearly) the whole table: a newly created or migrated queue table, a table a purge emptied, or a restart right after such a period. The cursor then keeps the fast full scan as the table grows. Every 60 s sweep then reads the whole index, about 30× the gets here, and growing with the table. A busy queue table with millions of rows means tens of thousands of gets per table per minute. Adaptive cursor sharing did not correct it: after 12 more executions the cursor was still `IS_BIND_SENSITIVE = Y`, `IS_BIND_AWARE = N`. A gather or aging of the cursor would end it eventually. The test sees the same mechanism, only on a 3-row table where it costs nothing.

### Fix: index range-scan hint on the four time-capture range statements

The four statements that read the queue table by a `created_at` window now carry a fixed hint that pins the range scan on the `created_at` index (`time_cdc_index_hint` in `dse-source-oracle` `sql.rs`; the table gets alias `q`):

| Statement | Builder | Window |
|---|---|---|
| A settle bucket counts (`sql:917b1980ba6bd5ac` before) | `build_time_cdc_bucket_count_query` | whole settle window (2 h) every `sweep_interval` |
| B ROWID list, `ROWNUM <= :3` | `build_time_cdc_rowid_list_query` | settle backfill of one bucket |
| C fast range read | `build_time_cdc_range_query` | at most `max_span` (5 min) |
| D range estimate, `ROWNUM <= :3` | `build_time_cdc_range_estimate_query` | oversized fast window, before a split |

| `created_at` type | Hint | Why |
|---|---|---|
| `TIMESTAMP`, `DATE`, `TIMESTAMP WITH LOCAL TIME ZONE` | `/*+ INDEX_RS_ASC(q ("CDC_CREATED_AT")) */` | column-list form, so the index name does not matter (LTZ: with LTZ bounds, see "LTZ queue tables" below) |
| `TIMESTAMP WITH TIME ZONE` | `/*+ INDEX_RS_ASC(q) */` | the index key is Oracle's hidden `SYS_NCnnnnn$` column (`SYS_EXTRACT_UTC(col)`). Oracle silently ignores a column-list hint here (measured: with it, a wide-peeked cursor still went to a full table scan). The generic form asks for a range scan of a usable index; only the `created_at` index matches the predicate. |

Each statement keeps one text per table and column type (binds only); the Tier 0 test `time_cdc_range_statements_carry_created_at_index_hint` checks the hint in all four builders for every type, and the exact-text tests pin the full statements.

**Measured** on the disposable 150,000-row, 3-day queue table (`DSE_IT_*_PF`, dropped afterwards) for each statistics state (fresh, none, stale at 3 rows, stale at 2 h of rows, gathered at 0 rows). Windows: A 2 h, B/C/D 5 min (B capped at 10,001 rows). *Wide-peeked* means the cursor was first parsed with a window covering the whole table and then run 3 times with the normal window. *Whole table* means the window itself covers all 150,000 rows. Gets per execution, range over the five statistics states:

| Stmt | Type | Normal window: default → hint | Wide-peeked: default → hint | Whole table: hint vs forced full / fast full scan |
|---|---|---|---|---|
| A | TIMESTAMP | 14.3–46 → 14–14.7 | 14–**483** (IFFS) → 14 | 433–435 vs IFFS 483–485 |
| A | TSTZ | 14.7–46.7 → 14.7–46.7 | 14–**2140** (FTS) → 14 | 435–437 vs FTS 2141+ |
| B | TIMESTAMP | 3.3–32.3 → 3–3.7 | 3 → 3 | 30–32 vs IFFS 46–48 |
| B | TSTZ | 4–29.7 → 3.7–29.7 | 3 → 3 | 32–34 vs IFFS 49+ |
| C | TIMESTAMP | 7–9 → 7–7.7 | 7–**2131** (FTS) → 7 | **2517–2519** vs FTS 2130–2133 |
| C | TSTZ | 6.7–8.7 → 6.7–13.3 | 6–**2140** (FTS) → 6 | **2548–2550** vs FTS 2139–2144 |
| D | TIMESTAMP | 3.3–32.3 → 3–3.7 | 3 → 3 | 30–32 vs IFFS 47–49 |
| D | TSTZ | 4–33 → 3.7–4.3 | 3 → 3 | 32–34 vs IFFS 50–52 |

(The upper ends near 30–47 in the normal-window columns are the "no statistics" state, where dynamic sampling adds its own gets to the first execution.)

Results:

* With the hint every statement uses `INDEX RANGE SCAN` in every case, and a wide-peeked cursor no longer flips: A stays at 14 gets instead of 483 (TIMESTAMP) or 2,140 (TSTZ) for every later sweep, C at 7 instead of 2,131.
* A, B and D never use more gets than the fast full scan, also over the whole table.
* **One exception: C over a window covering the whole table** costs about 18% more gets than a full table scan (2,517 vs 2,130), because it reads every row through the index. C's window is capped at `max_span` (5 min), so this needs a queue table holding no more than 5 minutes of rows, where the absolute cost is small. Without the hint the same full-table window, if it is the first parse, fixes a full scan for every later 5-minute read (2,131 vs 7 gets here). The hint is kept on C.
* D (range estimate) shares the predicate and a production caller (`estimate_time_range` in `dse-pipeline`), so it got the same hint and was measured the same way (third experiment).

**Precondition.** The hint needs a visible, usable index leading on `created_at`. Attach refuses a time-capture table without one: `SourceSchema::with_time_cdc_table` (`dse-source-oracle` `schema.rs`) returns `requires a usable index with leading column CDC_CREATED_AT: without a visible, usable index … every settle sweep … and every fast range read scans the whole queue table, and the statements' index hint cannot help`. The dry run (`time_cdc_dry_run`) reports the same check as `created_at_index` in `bootstrap` `time_preflight_checks` and in `migrate-plan` (`PREFLIGHT_CHECKS`, "the queue table has an index starting with CDC_CREATED_AT"). The index metadata read now also leaves out `INVISIBLE` indexes (it already left out `UNUSABLE` ones), because the optimizer and the hint ignore them; before, an invisible index passed the check.

**LTZ queue tables (fixed).** For `TIMESTAMP WITH LOCAL TIME ZONE` the bounds used to be `"COL" > FROM_TZ(:1, 'UTC')`. That compares the column as `TIMESTAMP WITH TIME ZONE`, so Oracle converted every column value and could never range-scan the index: every statement read the whole index or table. The bounds are now `CAST(FROM_TZ(:n, 'UTC') AS TIMESTAMP WITH LOCAL TIME ZONE)` (`ltz_utc_bound` in `sql.rs`), the four range statements carry the column-list hint, and the time-mode purge COUNT and DELETE batch (`time_cdc_created_lt_predicate`) use the same bound, with no hint and still capped by `ROWNUM <= :2`.

*Why the result cannot change.* Oracle stores an LTZ value as an absolute instant normalised to `DBTIMEZONE` and compares LTZ values by that instant; the session time zone only affects display and conversion to or from zoneless types. `FROM_TZ(:n, 'UTC')` is an absolute instant, and the `CAST` to LTZ keeps it (it normalises to `DBTIMEZONE`; it does not pass through the session's wall clock), so a DST gap or overlap cannot shift it. Binds are microsecond UTC instants, so the default LTZ precision (6) does not round them.

*Tested* by `time_capture_ltz_bounds_select_the_same_rows_across_dst` (`dse-source-oracle` `tests/time_capture_it.rs`, Tier 1 `oracle-source`, about 1 s): 316 rows every 5 minutes for 3 h either side of four DST transitions, plus rows on the transition, on the edges of the repeated or skipped local hour and ±1 µs around them. The transitions are America/New_York fall-back 2026-11-01 and spring-forward 2026-03-08, and Asia/Taipei's last DST, spring-forward 1979-07-01 and fall-back 1979-10-01 (Oracle's time zone file v46 and IANA agree). For session time zones America/New_York and Asia/Taipei, through the product client (session init) and raw sessions, it checks 288 windows: the ROWID list and the fast range read on every window, and the bucket counts and capped estimate on every third. Purge COUNT and the DELETE batch (uncapped and capped at 3, rolled back) run at 20 cutoffs. All of them select exactly the same rows in the previous form, in the new form, and in a ground truth computed only from the inserted UTC instants. Every row also reads back as its inserted UTC instant in both session zones, and the session offset changes at each zone's transitions. This instance runs with `DBTIMEZONE = +00:00` (the test asserts it). **A run with a non-UTC `DBTIMEZONE` is still open**: it needs a database restart or a separate PDB, which the shared development instance does not allow.

*Measured* on a disposable 150,000-row, 3-day LTZ queue table (same five statistics states and windows as above; session zone Asia/Taipei). Purge: the cutoff removes the oldest day (50,000 rows); *small step* is a cutoff 10 minutes in (347 rows); the DELETE batch is capped at 1,000 rows and rolled back. Gets per execution (CPU per execution), range over the statistics states:

| Stmt | Case | Previous form | New form |
|---|---|---|---|
| A bucket counts | 2 h window | 433–526, IFFS/IFS (42–45 ms) | 14–38.7, IRS (1.6–2.3 ms) |
| A | wide-peeked | 433–499 | 14 |
| A | whole table | 434–501 (127–131 ms) | 433–435 (53–54 ms) |
| B ROWID list | 5 min | 433–521, IFFS/IFS (41–42 ms) | 3–25.7, IRS (0.3–0.5 ms) |
| B | whole table (10,001 cap) | 31–46 | 30–32 |
| C range read | 5 min | 2,139–2,146, FTS (46–50 ms) | 7–7.7, IRS (0.4 ms) |
| C | wide-peeked | 2,139–2,140 | 7 |
| C | whole table | 2,139–2,142 (172–175 ms) | **2,517–2,519** (95–98 ms) |
| D estimate | 5 min | 433–500, IFFS/IFS (39–44 ms) | 3–3.7, IRS (0.3 ms) |
| D | whole table (10,001 cap) | 31–46 | 30–32 |
| Purge COUNT | oldest day | 433–521, IFS/IFFS (39–43 ms) | 145 IRS (no or stale stats) / 498–526 IFFS (fresh or none) (0.9–2.6 ms) |
| Purge COUNT | small step | 433–521 (39–45 ms) | 2.3–24.3, IRS (0.2–0.3 ms) |
| Purge COUNT | whole table | 434–501 (40–43 ms) | 434–501 (2.9–3.9 ms) |
| Purge DELETE batch | oldest day, 1,000 rows | 3,144–3,161 (3.6–5.0 ms) | 3,144–3,159 (3.3–4.3 ms) |
| Purge DELETE batch | small step, 347 rows | 1,523–1,592 (42–46 ms) | 1,092–1,097 (1.4–2.1 ms) |
| Purge DELETE batch | whole table, 1,000 rows | 3,144–3,158 | 3,145–3,170 |

Results: the new form never takes more gets than the previous one beyond noise, with the same C exception as the other types. The purge COUNT with no statistics is 526 against 521 (+1%), and the DELETE batches differ by under 0.5%: deleting 1,000 rows costs the same index maintenance and undo in both forms. CPU drops in every case, because the column is no longer converted row by row (about 40 ms per execution on 150,000 rows before, rising with the table). The C exception: over a window covering the whole table the range scan costs 18% more gets than a full scan, with lower CPU (95 ms vs 172 ms); C's window is capped at `max_span`.

The diff tool flags any `FULLSCAN` on these statements. With the hint a fast full or full scan on them is a regression (for example a missing or invisible index), not the old flip.

## Index hint: live before and after

First baseline version (`b`, before the merge, no hint) against the refreshed one (`n`, two runs each; `oracle-reconcile` from the two passing runs). Rows are the hinted statements paired by text without the hint and alias; `(no base)` rows are tests from the `integ-failed` merge. Gets, CPU and rows are per execution; executions follow the CDC polling time.

#### oracle-source

| stmt | old key → new key | exec o/n | gets/exec o/n | CPU us/exec o/n | rows/exec o/n | plan o → n |
|---|---|---|---|---|---|---|
| D estimate TS | `sql:6bc53ebeb4782d3f` → `sql:32f9c65ba1f87168` | 4/4 | 2.0/2.0 | 218/302 | 1.0/1.0 | IRS → IRS |
| C range TS | `sql:cd7befb79078fe3e` → `sql:3ae6c0f0cbaad1b1` | 2/2 | 59.5/48.0 | 2656/4384 | 3.0/3.0 | FTS → TABR+IRS |
| C range TS | `sql:78b1d62484d09b8a` → `sql:b47ff11a4e754760` | 2/2 | 62.0/51.5 | 3484/2958 | 2.0/2.0 | FTS → TABR+IRS |
| C range TS | `sql:0c4762daf09687ff` → `sql:6f2b65c8831ddce6` | 6/6 | 25.3/18.5 | 1001/1219 | 2.7/2.7 | FTS → TABR+IRS |
| C range TS | `sql:1fd09e2cf8f9d20c` → `sql:983af98f66b27791` | 4/4 | 35.5/27.5 | 1667/1390 | 3.5/3.5 | FTS → TABR+IRS |
| B rowid TS | `sql:718cebed34e33a32` → `sql:4561dea846de0328` | 2/2 | 11.0/11.0 | 383/549 | 2.0/2.0 | IRS → IRS |
| B rowid TS | `sql:68094f20acb88bf6` → `sql:77ba40a6db4f4f45` | 6/6 | 2.3/2.3 | 114/12 | 4.0/4.0 | IRS → IRS |
| A bucket TS | `sql:c456e532fe99d4e5` → `sql:6631add2ed00950d` | 2/2 | 10.0/10.0 | 390/600 | 2.0/2.0 | IRS → IRS |
| A bucket TS | `sql:a06ac69ea92d8c7b` → `sql:3c725520bddb92d1` | 2/2 | 18.0/18.0 | 313/510 | 4.0/4.0 | IRS → IRS |
| A bucket TS | `sql:8f21b7eb7db08cad` → `sql:0d4263be0bb21d35` | 6/6 | 4.7/4.7 | 346/187 | 1.0/1.0 | IRS → IRS |
| C range TSTZ | `sql:efd1f0868f78226f` → `sql:80de835f8720369f` | 2/2 | 71.0/66.0 | 2612/3022 | 2.0/2.0 | FTS → TABR+IRS |
| A bucket TSTZ | `sql:1d2637bdc92843f4` → `sql:63f49ec64f9579bf` | 2/2 | 18.5/12.0 | 404/680 | 2.0/2.0 | FTS → IRS |
| A bucket TSTZ | `sql:35d06153ad4dee4c` → `sql:8378c906dee89e2d` | 2/2 | 17.0/9.0 | 1342/1810 | 121.0/121.0 | FTS → IRS |

#### pipeline-time

| stmt | old key → new key | exec o/n | gets/exec o/n | CPU us/exec o/n | rows/exec o/n | plan o → n |
|---|---|---|---|---|---|---|
| D estimate TS | `sql:722ae6f65a341810` → `sql:f81150d4f656cc50` | 4/5 | 6.0/5.0 | 1294/2028 | 1.0/1.0 | IRS → IRS |
| D estimate TS | `sql:da6db3fa4438a245` → `sql:006b3cd4b6702fcd` | 85/59 | 1.6/1.8 | 152/192 | 1.0/1.0 | IRS → IRS |
| D estimate TS | `sql:e86aff874e419ab2` → `sql:890fb44ab969e6ca` | 64/55 | 2.8/2.9 | 244/443 | 1.0/1.0 | IRS → IRS |
| D estimate TS | (no base) → `sql:af74227e27f83f65` | -/28 | -/1.7 | -/349 | -/1.0 | - → IRS |
| D estimate TS | `sql:58e4cbc805313205` → `sql:57034db66fb07c78` | 7/4 | 3.9/6.0 | 874/1910 | 1.0/1.0 | IRS → IRS |
| D estimate TS | `sql:12c438e5e5a92234` → `sql:44e9a4256ef842cd` | 10/8 | 5.8/6.5 | 668/1512 | 1.0/1.0 | IRS → IRS |
| C range TS | `sql:02aaa6340b4dc454` → `sql:4ed4740dc1eb22b4` | 7/4 | 31.7/41.5 | 1101/1363 | 28.6/50.0 | FTS → TABR+IRS |
| C range TS | `sql:c32fb20b0fd8c56d` → `sql:95e897a280c06bd1` | 2/3 | 91.0/54.3 | 3688/2426 | 93.0/62.0 | FTS → TABR+IRS |
| C range TS | `sql:06764b747d0bb096` → `sql:84fb5d19b42c6f61` | 75/50 | 9.6/5.5 | 220/186 | 2.4/3.6 | FTS → TABR+IRS |
| C range TS | `sql:e5e14c9b772ceef2` → `sql:304bf0201d7544c8` | 52/44 | 8.2/4.8 | 277/471 | 25.1/29.4 | FTS / TABR+IRS → TABR+IRS |
| C range TS | (no base) → `sql:bbe83893a594d7c5` | -/17 | -/11.2 | -/720 | -/11.9 | - → TABR+IRS |
| C range TS | `sql:ac070a6898ce3521` → `sql:8d8f2296aaa638b8` | 8/5 | 31.0/37.0 | 872/5856 | 19.0/30.4 | FTS → TABR+IRS |
| B rowid TS | (no base) → `sql:d253e21cb3360822` | -/1 | -/11.0 | -/1237 | -/30.0 | - → IRS |
| B rowid TS | `sql:e209fdb3f800a8ec` → `sql:dd590a75a1731e77` | 2/2 | 14.0/7.0 | 1764/2182 | 77.0/77.0 | IFFS → IRS |
| A bucket TS | `sql:48c6eaf6db771d90` → `sql:06294996e90caa82` | 12/7 | 1.3/2.7 | 337/854 | 0.2/0.3 | IRS → IRS |
| A bucket TS | `sql:610308cb17a2c5b9` → `sql:f7e847235cca660a` | 6/6 | 1.7/10.3 | 481/1629 | 0.0/0.3 | IRS → IRS |
| A bucket TS | `sql:917b1980ba6bd5ac` → `sql:72c21f4ed2d2244b` | 4/5 | 24.0/17.8 | 2612/3292 | 0.2/0.8 | IRS → IRS |
| A bucket TS | (no base) → `sql:e415583e32694ef3` | -/6 | -/7.7 | -/5808 | -/0.0 | - → IRS |
| A bucket TS | `sql:3280e509b06eb0c9` → `sql:593893d72642b038` | 12/8 | 1.3/2.5 | 570/464 | 0.2/0.4 | IRS → IRS |
| A bucket TS | `sql:f34d5f2160af1041` → `sql:3fdab618c07377d6` | 12/7 | 1.7/3.0 | 316/892 | 0.2/0.3 | IRS → IRS |

#### oracle-reconcile

| stmt | old key → new key | exec o/n | gets/exec o/n | CPU us/exec o/n | rows/exec o/n | plan o → n |
|---|---|---|---|---|---|---|
| D estimate TS | `sql:d0dab91184058c14` → `sql:af74227e27f83f65` | 6/6 | 4.3/4.3 | 491/641 | 1.0/1.0 | IRS → IRS |
| C range TS | `sql:38f7a32526f8040e` → `sql:bbe83893a594d7c5` | 2/2 | 92.0/84.0 | 2426/15125 | 10.0/10.0 | FTS → TABR+IRS |
| B rowid TS | `sql:2ab2b114ef74056c` → `sql:33dcf36f52c2620b` | 2/2 | 12.0/12.0 | 1573/2239 | 30.0/30.0 | IRS → IRS |
| A bucket TS | `sql:4e75f6db7f077a3a` → `sql:e415583e32694ef3` | 11/11 | 4.6/4.9 | 607/1423 | 0.4/0.4 | IRS → IRS |
| B rowid TSTZ | `sql:583eba93219b2d9a` → `sql:cbe1c68de9a529b1` | 8/8 | 4.8/4.8 | 391/591 | 2.0/2.0 | IRS → IRS |
| A bucket TSTZ | `sql:c4b81512937041e6` → `sql:3026fc374cf18e21` | 4/4 | 25.0/19.2 | 1960/8577 | 3.0/3.0 | FTS → IRS |

#### oracle-dq

| stmt | old key → new key | exec o/n | gets/exec o/n | CPU us/exec o/n | rows/exec o/n | plan o → n |
|---|---|---|---|---|---|---|
| A bucket TS | `sql:dd4b6927fc5bf835` → `sql:249765623b9eb325` | 8/8 | 10.5/6.0 | 1358/757 | 2.5/2.5 | IFFS → IRS |

Results:

* No statement changed to a full scan. Every hinted statement uses `INDEX RANGE SCAN`. On these small test tables the fast range read (C) went from `TABLE ACCESS FULL` to an index range scan with table access by ROWID, with fewer gets (for example 9.6 to 5.5, 91 to 54). The TSTZ bucket counts went from a full scan to a range scan (18.5 to 12, 25 to 19.2). The `oracle-dq` bucket count went from a fast full scan to a range scan (10.5 to 6).
* Gets rising above 2×: two settle bucket counts on near-empty tables, 1.3 to 2.7 and 1.7 to 10.3 gets per execution (0.2 to 0.3 rows). They stay under the 50-gets flag floor. CPU per execution rising above 3×: a range read with 8 and 5 executions (0.9 to 5.9 ms), under the 10 ms floor. Statements run 2 to 8 times on this VM vary that much between identical runs (see "Session tagging"), and neither is flagged by the diff tool.
* The index metadata query (`… AND i.visibility = 'VISIBLE'`) keeps its gets (65 to 78 before, 68.5 to 83 after) and the same adaptive dictionary plans. Its CPU per execution rose (pipeline-time 1.1 to 5.7 ms, `oracle-reconcile` 18.9 to 56.8 ms) with hard parses: test DDL invalidates the cursor, and in `oracle-reconcile` 7 executions made 25 loads. CPU per load is similar (about 12 to 16 ms).
* Test stability: 1 of 7 `oracle-reconcile` runs on this tree failed `time_reconcile_repairs_missed_settled_rows` with `no catch-up` (the stream must pass `now − 60 s` within 30 s; that run made 10 probes in 30 s against 14 to 17 in passing runs). The other 6 runs passed, and so did both `pipeline-time` runs. The hint does not change any result (only the access path), so this is treated as a timing flake of the test's 30 s limit.
* Hard parses: one per new text and table, as before. There is no new literal pattern and no `LITERAL` flag.
* Outside product SQL: the test helper `SELECT m.sid, m.value FROM v$mystat …` (a shared cursor on a public view) shows `GETS` 16 to 234 in `oracle-source` with 2 executions and a reload; its text and the product SQL around it are unchanged.

## Per-statement diff (base → this branch)

`b/n` = base/new. Gets, CPU and rows are per execution, and hard parses are V$SQL `LOADS` summed over both runs.

### oracle-dq

13 statements (0 new, 0 gone), 0 flagged.

| flags | statement | exec b/n | gets/exec b/n | CPU us/exec b/n | rows/exec b/n | hard parses b/n | plan (new) | text |
|---|---|---|---|---|---|---|---|---|
| ok | `sql:14d5d6061c27fa8a` | 2/2 | 40.0/40.0 | 2558/2980 | 1.00/1.00 | 4/4 | SELECT STATEMENT;SORT GROUP BY;VIEW .VM_NWVW_1;HASH GROUP BY;FILTER;TABLE ACCESS | SELECT bucket_id, op_type, COUNT(DISTINCT serial_id) AS distinct_cnt FROM (SELECT FLOOR("S |
| ok | `sql:260e696dd5db9482` | 2/2 | 18.0/18.0 | 1624/836 | 3.50/3.00 | 2/2 | SELECT STATEMENT;SORT GROUP BY;TABLE ACCESS FULL DSE_IT_#_MFG.DQ_WORK_ORDER | SELECT seg_id, COUNT(*) AS row_cnt, TO_CHAR(NVL(SUM(row_hash), 0), 'FM99999999999999999999 |
| ok | `sql:2e0838deb3797c71` | 1/1 | 3.00/3.00 | 1257/528 | 3.00/3.00 | 1/1 | SELECT STATEMENT;SORT GROUP BY;VIEW;WINDOW BUFFER;INDEX FULL SCAN DSE_IT_#_MFG.P | SELECT MAX(v) FROM (SELECT "ORDER_ID" AS v, NTILE(:1) OVER (ORDER BY "ORDER_ID") AS b FROM |
| ok | `sql:5a1014e4c8a96501` | 8/8 | 4.50/4.50 | 272/316 | 1.00/1.00 | 2/2 | SELECT STATEMENT;SORT AGGREGATE;INDEX FAST FULL SCAN DSE_IT_#_MFG.IDX_DQ_TIME_CD | SELECT MIN("CDC_CREATED_AT"), MAX("CDC_CREATED_AT") FROM "DSE_IT_#_MFG"."DQ_TIME_CDC" |
| ok | `sql:7e4005abdfc9d65c` | 6/6 | 13.7/13.7 | 741/691 | 1.00/1.00 | 6/6 | SELECT STATEMENT;SORT AGGREGATE;TABLE ACCESS FULL DSE_IT_#_MFG.DQ_LOT_HIST_CDC | SELECT MIN("SERIAL_ID"), MAX("SERIAL_ID") FROM "DSE_IT_#_MFG"."DQ_LOT_HIST_CDC" |
| ok | `sql:95d32a2743aba391` | 66/66 | 0.00/0.00 | 158/154 | 1.00/1.00 | 16/42 |  | BEGIN EXECUTE IMMEDIATE 'ALTER SESSION SET NLS_DATE_FORMAT = ''YYYY-MM-DD HH24:MI:SS'''; E |
| ok | `sql:97948bb551da5f11` | 2/2 | 13.0/13.0 | 1646/1306 | 1.00/1.00 | 4/4 | SELECT STATEMENT;SORT AGGREGATE;INDEX FAST FULL SCAN DSE_IT_#_MFG.PK_DQ_LOT_HIST | SELECT COUNT(*) FROM "DSE_IT_#_MFG"."DQ_LOT_HIST" |
| ok | `sql:9d54c1fa8fd4ea6c` | 2/2 | 59.0/61.0 | 3200/2986 | 4.00/4.00 | 6/6 | SELECT STATEMENT;SORT GROUP BY;TABLE ACCESS FULL DSE_IT_#_MFG.DQ_LOT_HIST | SELECT seg_id, COUNT(*) AS row_cnt, TO_CHAR(NVL(SUM(row_hash), 0), 'FM99999999999999999999 |
| ok | `sql:a62a7c6290f91087` | 2/2 | 33.0/33.0 | 4562/1473 | 1.00/1.00 | 2/2 | SELECT STATEMENT;HASH UNIQUE;TABLE ACCESS FULL DSE_IT_#_MFG.DQ_LOT_HIST_CDC | SELECT DISTINCT CASE WHEN "LOT_ID" IS NULL THEN 'N' ELSE 'V' \|\| "LOT_ID" END, CASE WHEN "S |
| ok | `sql:d46b612822b992ff` | 2/2 | 33.0/33.0 | 2918/3365 | 2.00/1.00 | 2/2 | SELECT STATEMENT;SORT GROUP BY;VIEW;WINDOW BUFFER;INDEX FULL SCAN DSE_IT_#_MFG.P | SELECT MIN(k) FROM (SELECT "ORDER_ID" AS k, NTILE(:1) OVER (ORDER BY "ORDER_ID") AS nt FRO |
| ok | `sql:dd4b6927fc5bf835` | 8/8 | 10.5/10.5 | 793/1358 | 2.50/2.50 | 2/2 | SELECT STATEMENT;HASH GROUP BY;FILTER;INDEX FAST FULL SCAN DSE_IT_#_MFG.IDX_DQ_T | SELECT TRUNC("CDC_CREATED_AT", 'MI') AS bucket_ts, COUNT(*) AS row_cnt FROM "DSE_IT_#_MFG" |
| ok | `sql:ef8f5516a305372b` | 4/4 | 26.8/25.8 | 1542/1540 | 1.50/1.50 | 4/4 | SELECT STATEMENT;COUNT STOPKEY;FILTER;TABLE ACCESS FULL DSE_IT_#_MFG.DQ_LOT_HIST | SELECT CASE WHEN "LOT_ID" IS NULL THEN 'N' ELSE 'V' \|\| "LOT_ID" END, CASE WHEN "SEQ_NO" IS |
| ok | `sql:fb38f7add1284d13` | 2/2 | 27.0/27.0 | 3777/2622 | 1.00/1.00 | 2/2 | SELECT STATEMENT;SORT AGGREGATE;TABLE ACCESS FULL DSE_IT_#_MFG.DQ_LOT_HIST_CDC | SELECT COUNT(*) FROM "DSE_IT_#_MFG"."DQ_LOT_HIST_CDC" WHERE "SERIAL_ID" > :1 |

### oracle-reconcile

24 statements (0 new, 0 gone), 0 flagged.

| flags | statement | exec b/n | gets/exec b/n | CPU us/exec b/n | rows/exec b/n | hard parses b/n | plan (new) | text |
|---|---|---|---|---|---|---|---|---|
| ok | `sql:02ebfd668e20301f` | 2/2 | 12.0/12.0 | 6780/8416 | 30.0/30.0 | 2/2 | SELECT STATEMENT;INLIST ITERATOR;TABLE ACCESS BY USER ROWID DSE_IT_#_MFG.TR_#_CD | SELECT ROWIDTOCHAR(ROWID) AS "CDC_ROWID", "OP_TYPE", "CDC_CREATED_AT", "ORDER_ID", "LOT_ID |
| ok | `sql:08c25644ad6f5f4d` | 65/64 | 0.00/0.00 | 326/301 | 1.00/1.00 | 29/80 |  | BEGIN EXECUTE IMMEDIATE 'ALTER SESSION SET NLS_DATE_FORMAT = ''YYYY-MM-DD HH24:MI:SS'''; E |
| ok | `sql:09f56e11fbf35cc8` | 2/2 | 52.0/52.0 | 23247/24365 | 1.00/1.00 | 11/38 | SELECT STATEMENT;FILTER;HASH JOIN;NESTED LOOPS;STATISTICS COLLECTOR;HASH JOIN;NE | SELECT index_name, column_position, column_expression FROM ALL_IND_EXPRESSIONS WHERE table |
| ok | `sql:1de876047212a4ab` | 6/8 | 72.5/75.0 | 17922/18112 | 4.00/4.50 | 11/12 | SELECT STATEMENT;TABLE ACCESS BY INDEX ROWID BATCHED SYS.OBJ$;INDEX RANGE SCAN S | SELECT column_name, data_type, data_length, data_precision, data_scale, char_length, nulla |
| ok | `sql:24fc978c089d1ffd` | 8/8 | 434/427 | 17540/13703 | 0.50/0.50 | 18/12 | SELECT STATEMENT;SORT ORDER BY;FILTER;HASH JOIN OUTER;NESTED LOOPS OUTER;STATIST | SELECT c.constraint_name, c.constraint_type, c.index_name, cc.column_name FROM ALL_CONSTRA |
| ok | `sql:28e80b1d3293aba8` | 4/4 | 24.2/23.5 | 53961/52378 | 0.00/0.00 | 44/146 | SELECT STATEMENT;COUNT STOPKEY;FILTER;FILTER;NESTED LOOPS;HASH JOIN;INDEX FULL S | SELECT 1 FROM ALL_CONS_COLUMNS WHERE ROWNUM = 0 |
| ok | `sql:2ab2b114ef74056c` | 2/2 | 12.0/12.0 | 1906/1573 | 30.0/30.0 | 2/2 | SELECT STATEMENT;COUNT STOPKEY;FILTER;INDEX RANGE SCAN DSE_IT_#_MFG.TR_#_CDC_TS | SELECT ROWIDTOCHAR(ROWID) FROM "DSE_IT_#_MFG"."TR_#_CDC" WHERE "CDC_CREATED_AT" > :1 AND " |
| ok | `sql:31903b73bf982b79` | 2/2 | 37.5/37.0 | 4146/3479 | 2.00/2.00 | 2/2 | SELECT STATEMENT;INLIST ITERATOR;TABLE ACCESS BY USER ROWID DSE_IT_#_MFG.DSE_TRE | SELECT ROWIDTOCHAR(ROWID) AS "CDC_ROWID", "OP_TYPE", SYS_EXTRACT_UTC("CDC_CREATED_AT") AS  |
| ok | `sql:38f7a32526f8040e` | 2/2 | 91.0/92.0 | 3296/2426 | 10.0/10.0 | 2/2 | SELECT STATEMENT;FILTER;TABLE ACCESS FULL DSE_IT_#_MFG.TR_#_CDC | SELECT ROWIDTOCHAR(ROWID) AS "CDC_ROWID", "OP_TYPE", "CDC_CREATED_AT", "ORDER_ID", "LOT_ID |
| ok | `sql:4966607a58c7b3cf` | 6/6 | 299/293 | 33435/36272 | 18.7/18.7 | 2/2 | SELECT STATEMENT;HASH GROUP BY;VIEW;HASH UNIQUE;FILTER;NESTED LOOPS;FAST DUAL;TA | WITH probes AS (SELECT :1 AS probe_no, :2 AS lo, :3 AS hi, :4 AS width FROM dual), key_row |
| ok | `sql:4b83a6cbe26627a6` | 3/4 | 23.0/23.0 | 67739/69793 | 0.00/0.00 | 36/146 | SELECT STATEMENT;COUNT STOPKEY;FILTER;FILTER;HASH JOIN;NESTED LOOPS;HASH JOIN;NE | SELECT 1 FROM ALL_IND_COLUMNS WHERE ROWNUM = 0 |
| ok | `sql:4e75f6db7f077a3a` | 12/11 | 4.33/4.64 | 697/607 | 0.33/0.36 | 2/2 | SELECT STATEMENT;HASH GROUP BY;FILTER;INDEX RANGE SCAN DSE_IT_#_MFG.TR_#_CDC_TS | SELECT TRUNC("CDC_CREATED_AT", 'MI') AS bucket_ts, COUNT(*) AS row_cnt FROM "DSE_IT_#_MFG" |
| ok | `sql:583eba93219b2d9a` | 8/8 | 4.75/4.75 | 427/391 | 2.00/2.00 | 2/2 | SELECT STATEMENT;COUNT STOPKEY;FILTER;INDEX RANGE SCAN DSE_IT_#_MFG.IDX_TRECON_C | SELECT ROWIDTOCHAR(ROWID) FROM "DSE_IT_#_MFG"."DSE_TRECON_CDC" WHERE SYS_EXTRACT_UTC("CDC_ |
| ok | `sql:65decb274f858c34` | 6/6 | 78.2/78.2 | 18454/18852 | 1.00/1.00 | 15/9 | SELECT STATEMENT;NESTED LOOPS OUTER;TABLE ACCESS BY INDEX ROWID SYS.COL$;INDEX U | SELECT i.index_name, i.uniqueness, i.clustering_factor, i.distinct_keys, i.leaf_blocks, ic |
| ok | `sql:66da38e2f693ec23` | 3/4 | 17.0/17.0 | 106959/104686 | 0.00/0.00 | 36/146 | SELECT STATEMENT;COUNT STOPKEY;FILTER;FILTER;HASH JOIN;INDEX FULL SCAN SYS.I_USE | SELECT 1 FROM ALL_INDEXES WHERE ROWNUM = 0 |
| ok | `sql:764f7e61c3180e06` | 4/3 | 37.8/37.0 | 30433/29904 | 0.00/0.00 | 44/107 | SELECT STATEMENT;COUNT STOPKEY;FILTER;FILTER;HASH JOIN OUTER;NESTED LOOPS OUTER; | SELECT 1 FROM ALL_TAB_COLUMNS WHERE ROWNUM = 0 |
| ok | `sql:773d9f50b56ccbbf` | 8/8 | 45.0/45.0 | 13420/13546 | 1.00/1.00 | 18/12 | SELECT STATEMENT;FILTER;HASH JOIN OUTER;NESTED LOOPS OUTER;STATISTICS COLLECTOR; | SELECT num_rows, blocks, avg_row_len, last_analyzed, partitioned, iot_type FROM ALL_TABLES |
| ok | `sql:8a7aeac8af438f29` | 4/4 | 34.2/32.8 | 24854/22085 | 0.00/0.00 | 44/146 | SELECT STATEMENT;COUNT STOPKEY;FILTER;FILTER;HASH JOIN;INDEX FULL SCAN SYS.I_USE | SELECT 1 FROM ALL_TABLES WHERE ROWNUM = 0 |
| ok | `sql:9be4275a3ab5e823` | 3/4 | 109/23.0 | 63115/2327 | 0.00/0.00 | 29/146 | SELECT STATEMENT;COUNT STOPKEY;FILTER;FILTER;PARTITION LIST ALL;EXTENDED DATA LI | SELECT 1 FROM ALL_CONSTRAINTS WHERE ROWNUM = 0 |
| ok | `sql:b8fa085b72772438` | 35/35 | 4.11/4.11 | 174/156 | 1.00/1.00 | 4/4 | SELECT STATEMENT;SORT AGGREGATE;INDEX FAST FULL SCAN DSE_IT_#_MFG.TR_#_CDC_TS | SELECT CAST(SYSTIMESTAMP AS TIMESTAMP) AS db_now, MAX("CDC_CREATED_AT") AS max_created_at  |
| ok | `sql:c4b81512937041e6` | 4/4 | 25.0/25.0 | 8450/1960 | 3.00/3.00 | 2/2 | SELECT STATEMENT;HASH GROUP BY;FILTER;TABLE ACCESS FULL DSE_IT_#_MFG.DSE_TRECON_ | SELECT TRUNC(SYS_EXTRACT_UTC("CDC_CREATED_AT"), 'MI') AS bucket_ts, COUNT(*) AS row_cnt FR |
| ok | `sql:ca0d591fc757b89d` | 2/2 | 18.0/18.0 | 20863/20924 | 0.00/0.00 | 11/38 | SELECT STATEMENT;COUNT STOPKEY;FILTER;FILTER;NESTED LOOPS;HASH JOIN;NESTED LOOPS | SELECT 1 FROM ALL_IND_EXPRESSIONS WHERE ROWNUM = 0 |
| ok | `sql:d0dab91184058c14` | 6/6 | 4.33/4.33 | 573/491 | 1.00/1.00 | 2/2 | SELECT STATEMENT;SORT AGGREGATE;COUNT STOPKEY;FILTER;INDEX RANGE SCAN DSE_IT_#_M | SELECT COUNT(*) FROM "DSE_IT_#_MFG"."TR_#_CDC" WHERE "CDC_CREATED_AT" > :1 AND "CDC_CREATE |
| ok | `sql:f79f3f5279465139` | 2/2 | 809/809 | 19878/23260 | 5333/5333 | 2/2 | SELECT STATEMENT;HASH UNIQUE;TABLE ACCESS FULL DSE_IT_#_MFG.DSE_RECON_CDC | SELECT DISTINCT "CHG_NO", "CHG_KIND" FROM "DSE_IT_#_MFG"."DSE_RECON_CDC" WHERE ("CHG_NO" > |

### oracle-source

106 statements (2 new, 0 gone), 2 flagged.

| flags | statement | exec b/n | gets/exec b/n | CPU us/exec b/n | rows/exec b/n | hard parses b/n | plan (new) | text |
|---|---|---|---|---|---|---|---|---|
| ok | `sql:015fd1fe9ab501f7` | 2/2 | 5.00/5.00 | 2512/0.00 | 16.0/16.0 | 2/2 | SELECT STATEMENT;TABLE ACCESS BY ROWID RANGE DSE_IT_#_MFG.LOT_HIST | SELECT "LOT_ID", "SEQ_NO", "QTY", "STATUS", "STEP_CODE", "UPDATED_AT" FROM "DSE_IT_#_MFG". |
| ok | `sql:03a44be3b1e7681b` | 2/2 | 58.0/56.0 | 2192/2082 | 3.00/3.00 | 2/2 | SELECT STATEMENT;COUNT STOPKEY;VIEW;SORT ORDER BY STOPKEY;TABLE ACCESS BY GLOBAL | SELECT "ORDER_ID", "LOT_ID", "PRODUCT_CODE", "PLAN_QTY", "STATUS", "CREATED_AT", "UPDATED_ |
| ok | `sql:04671c290cc8b73c` | 6/6 | 6.00/6.00 | 41.8/35.5 | 57.0/57.0 | 2/2 | SELECT STATEMENT;TABLE ACCESS FULL DSE_IT_#_MFG.WORK_ORDER | SELECT "ORDER_ID", "LOT_ID", "PRODUCT_CODE", "PLAN_QTY", "STATUS", "CREATED_AT", "UPDATED_ |
| ok | `sql:08c25644ad6f5f4d` | 130/140 | 0.00/0.00 | 144/186 | 1.00/1.00 | 2/76 |  | BEGIN EXECUTE IMMEDIATE 'ALTER SESSION SET NLS_DATE_FORMAT = ''YYYY-MM-DD HH24:MI:SS'''; E |
| ok | `sql:09f56e11fbf35cc8` | 3/6 | 43.3/43.3 | 9205/7677 | 1.00/1.00 | 6/36 | SELECT STATEMENT;FILTER;HASH JOIN;NESTED LOOPS;STATISTICS COLLECTOR;HASH JOIN;NE | SELECT index_name, column_position, column_expression FROM ALL_IND_EXPRESSIONS WHERE table |
| ok | `sql:0c4762daf09687ff` | 6/6 | 25.3/25.3 | 1112/1001 | 2.67/2.67 | 2/2 | SELECT STATEMENT;FILTER;TABLE ACCESS FULL DSE_IT_#_MFG.DSE_IT_TCDST_TSQ_# | SELECT ROWIDTOCHAR(ROWID) AS "CDC_ROWID", "OP_TYPE", "CDC_CREATED_AT", "ID", "VAL" FROM "D |
| ok | `sql:0d90745f39e6075e` | 2/2 | 19.5/19.0 | 1458/1026 | 12.0/12.0 | 2/2 | SELECT STATEMENT;SORT GROUP BY;VIEW;WINDOW SORT;INDEX FULL SCAN DSE_IT_#_MFG.UK_ | SELECT ROWIDTOCHAR(MIN(k)) FROM (SELECT ROWID AS k, NTILE(:1) OVER (ORDER BY ROWID) AS nt  |
| ok | `sql:132c687770fa2d09` | 20/20 | 2.15/2.10 | 125/77.5 | 17.0/17.0 | 2/2 | SELECT STATEMENT;FILTER;TABLE ACCESS BY ROWID RANGE DSE_IT_#_MFG.LOT_HIST | SELECT "LOT_ID", "SEQ_NO", "QTY", "STATUS", "STEP_CODE", "UPDATED_AT" FROM "DSE_IT_#_MFG". |
| ok | `sql:17e216e79122577d` | 7/5 | 72.6/1.60 | 978/363 | 1.00/1.00 | 2/10 | SELECT STATEMENT;FAST DUAL | SELECT DBMS_SESSION.UNIQUE_SESSION_ID FROM DUAL |
| ok | `sql:18d2f265c2baae4e` | 6/6 | 4.33/4.33 | 12668/12403 | 0.00/0.00 | 51/210 | SELECT STATEMENT;COUNT STOPKEY;FILTER;FILTER;HASH JOIN;INDEX FULL SCAN SYS.I_USE | SELECT 1 FROM DBA_INDEXES WHERE ROWNUM = 0 |
| ok | `sql:194550c9951228d9` | 6/6 | 6.33/6.33 | 5544/5290 | 0.00/0.00 | 51/210 | SELECT STATEMENT;COUNT STOPKEY;FILTER;FILTER;HASH JOIN;NESTED LOOPS;HASH JOIN;NE | SELECT 1 FROM DBA_IND_COLUMNS WHERE ROWNUM = 0 |
| ok | `sql:195b7fde98cc0f8a` | 2/2 | 43.0/43.0 | 1358/1240 | 5.00/5.00 | 2/2 | SELECT STATEMENT;SORT GROUP BY;VIEW;WINDOW SORT;PARTITION RANGE SINGLE;TABLE ACC | SELECT ROWIDTOCHAR(MIN(k)) FROM (SELECT ROWID AS k, NTILE(:1) OVER (ORDER BY ROWID) AS nt  |
| ok | `sql:1af7e2556fb80ab2` | 20/20 | 2.10/2.10 | 30.8/18.6 | 17.0/17.0 | 2/2 | SELECT STATEMENT;FILTER;INDEX RANGE SCAN DSE_IT_#_MFG.PK_RECIPE_IOT | SELECT "RECIPE_ID", "STEP_NO", "RECIPE_NAME", "TARGET_TEMP", "DURATION_SEC", "UPDATED_AT"  |
| ok | `sql:1ca16f3400ddf03c` | 2/2 | 32.0/32.0 | 1152/966 | 1.00/1.00 | 2/2 | SELECT STATEMENT;SORT AGGREGATE;PARTITION RANGE SINGLE;INDEX FAST FULL SCAN DSE_ | SELECT COUNT(*), MAX("CDC_CREATED_AT") FROM "DSE_IT_#_MFG"."DSE_TPURGE_PART_CDC" PARTITION |
| ok | `sql:1d2637bdc92843f4` | 2/2 | 18.0/18.5 | 676/404 | 2.00/2.00 | 2/2 | SELECT STATEMENT;HASH GROUP BY;FILTER;TABLE ACCESS FULL DSE_IT_#_MFG.DSE_IT_TCDS | SELECT TRUNC(SYS_EXTRACT_UTC("CDC_CREATED_AT"), 'MI') AS bucket_ts, COUNT(*) AS row_cnt FR |
| ok | `sql:1de876047212a4ab` | 83/84 | 60.9/61.1 | 3104/3503 | 5.57/5.54 | 29/44 | SELECT STATEMENT;TABLE ACCESS BY INDEX ROWID BATCHED SYS.OBJ$;INDEX RANGE SCAN S | SELECT column_name, data_type, data_length, data_precision, data_scale, char_length, nulla |
| ok | `sql:1e3221258c2e3b36` | 2/2 | 5.00/5.00 | 908/454 | 1.00/1.00 | 2/2 | SELECT STATEMENT;SORT AGGREGATE;INDEX FULL SCAN (MIN/MAX) DSE_IT_#_MFG.IDX_TCTZ_ | SELECT :1 AS tbl_tag, MAX(SYS_EXTRACT_UTC("CDC_CREATED_AT")) AS max_created_at FROM "DSE_I |
| ok | `sql:1ee8310e5945174a` | 6/6 | 7.00/6.00 | 4084/3820 | 0.00/0.00 | 51/210 | SELECT STATEMENT;COUNT STOPKEY;FILTER;FILTER;NESTED LOOPS;HASH JOIN;INDEX FULL S | SELECT 1 FROM DBA_CONS_COLUMNS WHERE ROWNUM = 0 |
| ok | `sql:1fd09e2cf8f9d20c` | 4/4 | 36.5/35.5 | 1961/1667 | 3.50/3.50 | 2/2 | SELECT STATEMENT;FILTER;TABLE ACCESS FULL DSE_IT_#_MFG.DSE_IT_TCU_Q_# | SELECT ROWIDTOCHAR(ROWID) AS "CDC_ROWID", "OP_TYPE", "CDC_CREATED_AT", "ID", "VAL" FROM "D |
| ok | `sql:2419f28ce03be803` | 2/2 | 2.00/2.00 | 1232/1076 | 1.00/1.00 | 2/2 | SELECT STATEMENT;SORT AGGREGATE;PARTITION RANGE SINGLE;TABLE ACCESS FULL DSE_IT_ | SELECT COUNT(*), MAX("CDC_CREATED_AT") FROM "DSE_IT_#_MFG"."DSE_TPURGE_PART_CDC" PARTITION |
| ok | `sql:24fc978c089d1ffd` | 83/84 | 373/375 | 4714/4640 | 0.86/0.82 | 29/44 | SELECT STATEMENT;SORT ORDER BY;FILTER;HASH JOIN OUTER;NESTED LOOPS OUTER;STATIST | SELECT c.constraint_name, c.constraint_type, c.index_name, cc.column_name FROM ALL_CONSTRA |
| ok | `sql:28e80b1d3293aba8` | 32/28 | 1.47/0.89 | 3253/1842 | 0.00/0.00 | 19/34 | SELECT STATEMENT;COUNT STOPKEY;FILTER;FILTER;NESTED LOOPS;HASH JOIN;INDEX FULL S | SELECT 1 FROM ALL_CONS_COLUMNS WHERE ROWNUM = 0 |
| ok | `sql:2c163d4f8515abd3` | 2/2 | 1.00/1.00 | 190/372 | 0.00/0.00 | 2/2 | SELECT STATEMENT;FILTER;INDEX FAST FULL SCAN DSE_IT_#_MFG.PK_RECIPE_IOT | SELECT "RECIPE_ID", "STEP_NO", "RECIPE_NAME", "TARGET_TEMP", "DURATION_SEC", "UPDATED_AT"  |
| ok | `sql:2cdf64b67187a694` | 6/6 | 21.0/21.0 | 149/156 | 20.0/20.0 | 2/2 | SELECT STATEMENT;FILTER;PARTITION RANGE SINGLE;TABLE ACCESS BY ROWID RANGE DSE_I | SELECT "TXN_ID", "TXN_DATE", "LOT_ID", "EQP_ID", "AMOUNT", "STATUS", "UPDATED_AT" FROM "DS |
| ok | `sql:33f14fd421355801` | 2/2 | 3.00/3.00 | 1220/209 | 1.00/1.00 | 2/2 | SELECT STATEMENT;SORT AGGREGATE;INDEX FULL SCAN (MIN/MAX) DSE_IT_#_MFG.IDX_PROD_ | SELECT :1 AS tbl_tag, MAX("SERIAL_ID") AS max_serial FROM "DSE_IT_#_MFG"."PROD_TXN_CDC" |
| ok | `sql:35d06153ad4dee4c` | 2/2 | 17.0/17.0 | 1508/1342 | 121/121 | 2/2 | SELECT STATEMENT;HASH GROUP BY;FILTER;TABLE ACCESS FULL DSE_IT_#_MFG.DSE_IT_TCTZ | SELECT TRUNC(SYS_EXTRACT_UTC("CDC_CREATED_AT"), 'MI') AS bucket_ts, COUNT(*) AS row_cnt FR |
| ok | `sql:38f1a40f8b69125e` | 6/6 | 18.7/18.5 | 2176/836 | 1.33/1.33 | 2/2 | SELECT STATEMENT;COUNT STOPKEY;VIEW;SORT ORDER BY STOPKEY;TABLE ACCESS BY GLOBAL | SELECT "LOT_ID", "SEQ_NO", "QTY", "STATUS", "STEP_CODE", "UPDATED_AT", "SERIAL_ID", "OP_TY |
| ok | `sql:3cb3b55f8052512f` | 2/2 | 29.0/29.0 | 2710/2526 | 1.00/1.00 | 2/2 | SELECT STATEMENT;SORT AGGREGATE;INDEX RANGE SCAN DSE_IT_#_MFG.IDX_TPURGE_HEAP_TS | SELECT COUNT(*) FROM "DSE_IT_#_MFG"."DSE_TPURGE_HEAP_CDC" WHERE SYS_EXTRACT_UTC("CDC_CREAT |
| ok | `sql:3fafe33aa78d2ef6` | 2/2 | 43735/43520 | 182240/148026 | 1.00/1.00 | 2/9 | SELECT STATEMENT;SORT ORDER BY;NESTED LOOPS;VIEW SYS.DBA_EXTENTS;UNION-ALL;NESTE | SELECT ROWIDTOCHAR(DBMS_ROWID.ROWID_CREATE(1, o.data_object_id, e.relative_fno, e.block_id |
| ok | `sql:401f42c83dc60833` | 6/6 | 6.33/6.33 | 355/472 | 0.00/0.00 | 51/210 | SELECT STATEMENT;COUNT STOPKEY;FILTER;PARTITION LIST ALL;EXTENDED DATA LINK FULL | SELECT 1 FROM DBA_CONSTRAINTS WHERE ROWNUM = 0 |
| ok | `sql:427c66d1d6ca066c` | 5/8 | 36.6/36.0 | 5455/5268 | 1.00/1.00 | 2/28 | SELECT STATEMENT;FILTER;HASH JOIN OUTER;NESTED LOOPS OUTER;STATISTICS COLLECTOR; | SELECT num_rows, blocks, avg_row_len, last_analyzed, partitioned, iot_type FROM DBA_TABLES |
| ok | `sql:43553a7fd97fb0e4` | 2/2 | 12.0/12.0 | 2046/1620 | 12.0/12.0 | 2/2 | SELECT STATEMENT;SORT GROUP BY;VIEW;WINDOW BUFFER;INDEX FULL SCAN DSE_IT_#_MFG.P | SELECT MIN(k) FROM (SELECT "ORDER_ID" AS k, NTILE(:1) OVER (ORDER BY "ORDER_ID") AS nt FRO |
| ok | `sql:4436f0ea306e1744` | 7/14 | 0.00/0.00 | 255/367 | 1.00/1.00 | 1/19 |  | BEGIN EXECUTE IMMEDIATE 'ALTER SESSION SET NLS_DATE_FORMAT = ''YYYY-MM-DD HH24:MI:SS'''; E |
| ok | `sql:496b47a8a9839c79` | 2/2 | 3.50/4.00 | 1093/544 | 17.0/17.0 | 2/2 | SELECT STATEMENT;TABLE ACCESS BY ROWID RANGE DSE_IT_#_MFG.LOT_HIST | SELECT "LOT_ID", "SEQ_NO", "QTY", "STATUS", "STEP_CODE", "UPDATED_AT" FROM "DSE_IT_#_MFG". |
| ok | `sql:4b83a6cbe26627a6` | 31/32 | 0.74/1.44 | 2440/4172 | 0.00/0.00 | 14/70 | SELECT STATEMENT;COUNT STOPKEY;FILTER;FILTER;HASH JOIN;NESTED LOOPS;HASH JOIN;NE | SELECT 1 FROM ALL_IND_COLUMNS WHERE ROWNUM = 0 |
| ok | `sql:4eb667d6f6832340` | 2/2 | 12.0/12.0 | 2196/1922 | 1.00/1.00 | 4/4 | SELECT STATEMENT;SORT AGGREGATE;PARTITION RANGE SINGLE;TABLE ACCESS FULL DSE_IT_ | SELECT COUNT(*), MAX("SERIAL_ID"), MAX("CDC_CREATED_AT") FROM "DSE_IT_#_MFG"."DSE_PURGE_CD |
| ok | `sql:4f8116517b37ba12` | 12/12 | 6.08/6.08 | 326/128 | 1.00/1.00 | 2/2 | SELECT STATEMENT;COUNT STOPKEY;VIEW;TABLE ACCESS BY GLOBAL INDEX ROWID DSE_IT_#_ | SELECT "SERIAL_ID", "CDC_CREATED_AT" FROM "DSE_IT_#_MFG"."WORK_ORDER_CDC" WHERE "SERIAL_ID |
| ok | `sql:5224df87c0aacc5a` | 2/1 | 46.0/15.0 | 27786/29931 | 7.00/7.00 | 2/4 | SELECT STATEMENT;FIXED TABLE FULL SYS.X$KGLCURSOR_CHILD | SELECT sql_id, loads, sql_text FROM v$sql WHERE parsing_schema_name = :1 AND sql_text LIKE |
| ok | `sql:58981bb93d59e988` | 2/2 | 45.5/46.0 | 617/910 | 20.0/20.0 | 2/2 | SELECT STATEMENT;PARTITION RANGE SINGLE;TABLE ACCESS BY ROWID RANGE DSE_IT_#_MFG | SELECT "TXN_ID", "TXN_DATE", "LOT_ID", "EQP_ID", "AMOUNT", "STATUS", "UPDATED_AT" FROM "DS |
| ok | `sql:593e27847e65066c` | 2/1 | 0.00/0.00 | 790/586 | 1.00/1.00 | 2/4 | SELECT STATEMENT;FAST DUAL | SELECT 1 FROM DUAL |
| ok | `sql:5a9309047f0f6fe9` | 2/4 | 194/22.2 | 52202/55520 | 0.00/0.00 | 1/32 | SELECT STATEMENT;COUNT STOPKEY;FILTER;VIEW SYS.DBA_EXTENTS;UNION-ALL;NESTED LOOP | SELECT 1 FROM DBA_EXTENTS WHERE ROWNUM = 0 |
| ok | `sql:5b630d24ea5ba74c` | 7/8 | 67.0/65.4 | 10045/8432 | 1.14/1.25 | 5/28 | SELECT STATEMENT;NESTED LOOPS OUTER;TABLE ACCESS BY INDEX ROWID SYS.COL$;INDEX U | SELECT i.index_name, i.uniqueness, i.clustering_factor, i.distinct_keys, i.leaf_blocks, ic |
| ok | `sql:5d5589cb1cfc9bda` | 24/24 | 2.17/2.17 | 48.0/26.8 | 22.8/22.8 | 2/2 | SELECT STATEMENT;FILTER;TABLE ACCESS BY INDEX ROWID BATCHED DSE_IT_#_MFG.WORK_OR | SELECT "ORDER_ID", "LOT_ID", "PRODUCT_CODE", "PLAN_QTY", "STATUS", "CREATED_AT", "UPDATED_ |
| ok | `sql:5ee590844ab8f11e` | 5/8 | 59.8/60.1 | 13781/14385 | 3.80/4.12 | 2/28 | SELECT STATEMENT;TABLE ACCESS BY INDEX ROWID BATCHED SYS.OBJ$;INDEX RANGE SCAN S | SELECT column_name, data_type, data_length, data_precision, data_scale, char_length, nulla |
| ok | `sql:5f265c0f3767b64b` | 6/6 | 18.2/18.0 | 718/325 | 57.7/57.7 | 2/2 | SELECT STATEMENT;TABLE ACCESS BY INDEX ROWID BATCHED DSE_IT_#_MFG.WORK_ORDER;IND | SELECT "ORDER_ID", "LOT_ID", "PRODUCT_CODE", "PLAN_QTY", "STATUS", "CREATED_AT", "UPDATED_ |
| ok | `sql:619564e1c23ddc8f` | 2/2 | 4.00/4.00 | 0.00/366 | 21.0/21.0 | 2/2 | SELECT STATEMENT;INDEX RANGE SCAN DSE_IT_#_MFG.PK_RECIPE_IOT | SELECT "RECIPE_ID", "STEP_NO", "RECIPE_NAME", "TARGET_TEMP", "DURATION_SEC", "UPDATED_AT"  |
| ok | `sql:62cc5078c6601b3b` | 2/2 | 6.00/6.00 | 741/925 | 203/203 | 2/2 | SELECT STATEMENT;TABLE ACCESS FULL DSE_IT_#_MFG.LOT_HIST | SELECT "LOT_ID", "SEQ_NO", "QTY", "STATUS", "STEP_CODE", "UPDATED_AT" FROM "DSE_IT_#_MFG". |
| ok | `sql:62f8f25eed1b9938` | 4/4 | 12.0/12.0 | 2760/684 | 3.00/3.00 | 2/2 | SELECT STATEMENT;SORT GROUP BY;VIEW;WINDOW SORT;INDEX FAST FULL SCAN DSE_IT_#_MF | SELECT MIN(k) FROM (SELECT /*+ INDEX_FFS(t PK_WORK_ORDER) */ "ORDER_ID" AS k, NTILE(:1) OV |
| ok | `sql:65decb274f858c34` | 83/84 | 69.2/69.3 | 3432/3698 | 1.22/1.20 | 29/44 | SELECT STATEMENT;NESTED LOOPS OUTER;TABLE ACCESS BY INDEX ROWID SYS.COL$;INDEX U | SELECT i.index_name, i.uniqueness, i.clustering_factor, i.distinct_keys, i.leaf_blocks, ic |
| ok | `sql:66da38e2f693ec23` | 32/32 | 1.06/1.06 | 6614/6287 | 0.00/0.00 | 19/70 | SELECT STATEMENT;COUNT STOPKEY;FILTER;FILTER;HASH JOIN;INDEX FULL SCAN SYS.I_USE | SELECT 1 FROM ALL_INDEXES WHERE ROWNUM = 0 |
| ok | `sql:68094f20acb88bf6` | 6/6 | 2.33/2.33 | 36.3/114 | 4.00/4.00 | 2/2 | SELECT STATEMENT;COUNT STOPKEY;FILTER;INDEX RANGE SCAN DSE_IT_#_MFG.IDX_TCU_# | SELECT ROWIDTOCHAR(ROWID) FROM "DSE_IT_#_MFG"."DSE_IT_TCU_Q_#" WHERE "CDC_CREATED_AT" > :1 |
| ok | `sql:69459c1880330eb1` | 6/6 | 16.2/16.0 | 1052/881 | 1.00/1.00 | 2/2 | SELECT STATEMENT;SORT AGGREGATE;TABLE ACCESS FULL DSE_IT_#_MFG.DSE_PURGE_HEAP_CD | SELECT COUNT(*) FROM "DSE_IT_#_MFG"."DSE_PURGE_HEAP_CDC" WHERE "SERIAL_ID" < :1 AND "CDC_C |
| ok | `sql:6bc53ebeb4782d3f` | 4/4 | 2.00/2.00 | 296/218 | 1.00/1.00 | 2/2 | SELECT STATEMENT;SORT AGGREGATE;COUNT STOPKEY;FILTER;INDEX RANGE SCAN DSE_IT_#_M | SELECT COUNT(*) FROM "DSE_IT_#_MFG"."DSE_IT_TCU_Q_#" WHERE "CDC_CREATED_AT" > :1 AND "CDC_ |
| ok | `sql:6cde9f289fccaf80` | 2/2 | 3.00/3.00 | 228/601 | 1.00/1.00 | 2/2 | SELECT STATEMENT;SORT ORDER BY;FILTER;TABLE ACCESS BY INDEX ROWID BATCHED DSE_IT | SELECT "ID", "SERIAL_ID", "OP_TYPE", "CDC_CREATED_AT" FROM "DSE_IT_#_MFG"."PARSE_LOAD_CDC" |
| ok | `sql:718cebed34e33a32` | 2/2 | 11.0/11.0 | 389/383 | 2.00/2.00 | 2/2 | SELECT STATEMENT;COUNT STOPKEY;FILTER;INDEX RANGE SCAN DSE_IT_#_MFG.IDX_DST_TS_# | SELECT ROWIDTOCHAR(ROWID) FROM "DSE_IT_#_MFG"."DSE_IT_TCDST_TSQ_#" WHERE "CDC_CREATED_AT"  |
| ok | `sql:725265678b0ae2ec` | 7/8 | 514/452 | 35479/7929 | 1.14/1.25 | 5/28 | SELECT STATEMENT;SORT ORDER BY;FILTER;HASH JOIN OUTER;NESTED LOOPS OUTER;STATIST | SELECT c.constraint_name, c.constraint_type, c.index_name, cc.column_name FROM DBA_CONSTRA |
| ok | `sql:764f7e61c3180e06` | 32/28 | 2.41/1.43 | 1979/1137 | 0.00/0.00 | 19/34 | SELECT STATEMENT;COUNT STOPKEY;FILTER;FILTER;HASH JOIN OUTER;NESTED LOOPS OUTER; | SELECT 1 FROM ALL_TAB_COLUMNS WHERE ROWNUM = 0 |
| ok | `sql:773d9f50b56ccbbf` | 83/84 | 35.5/35.7 | 2680/2676 | 1.00/1.00 | 29/44 | SELECT STATEMENT;FILTER;HASH JOIN OUTER;NESTED LOOPS OUTER;STATISTICS COLLECTOR; | SELECT num_rows, blocks, avg_row_len, last_analyzed, partitioned, iot_type FROM ALL_TABLES |
| ok | `sql:77f90a2df853ea3f` | 60/60 | 19.8/18.6 | 88.3/131 | 243/243 | 2/2 | SELECT STATEMENT;SORT ORDER BY;INLIST ITERATOR;TABLE ACCESS BY INDEX ROWID DSE_I | SELECT "ID", "SERIAL_ID", "OP_TYPE", "CDC_CREATED_AT" FROM "DSE_IT_#_MFG"."PARSE_LOAD_CDC" |
| ok | `sql:78b1d62484d09b8a` | 2/2 | 62.0/62.0 | 3350/3484 | 2.00/2.00 | 2/2 | SELECT STATEMENT;FILTER;TABLE ACCESS FULL DSE_IT_#_MFG.DSE_IT_TCDST_TPQ_# | SELECT ROWIDTOCHAR(ROWID) AS "CDC_ROWID", "OP_TYPE", "CDC_CREATED_AT", "ID", "VAL" FROM "D |
| ok | `sql:7c9626f2c52776ec` | 2/2 | 4.00/4.00 | 398/554 | 2.00/2.00 | 2/2 | SELECT STATEMENT;SORT ORDER BY;TABLE ACCESS BY GLOBAL INDEX ROWID BATCHED DSE_IT | SELECT "LOT_ID", "SEQ_NO", "QTY", "STATUS", "STEP_CODE", "UPDATED_AT", "SERIAL_ID", "OP_TY |
| ok | `sql:7f03f0f2806a42e2` | 2/2 | 3.00/3.00 | 378/369 | 9.00/9.00 | 2/2 | SELECT STATEMENT;INDEX RANGE SCAN DSE_IT_#_MFG.PK_RECIPE_IOT | SELECT "RECIPE_ID", "STEP_NO", "RECIPE_NAME", "TARGET_TEMP", "DURATION_SEC", "UPDATED_AT"  |
| ok | `sql:83612b02b3666f7e` | 6/6 | 8.33/8.33 | 6946/6300 | 0.00/0.00 | 51/210 | SELECT STATEMENT;COUNT STOPKEY;FILTER;FILTER;HASH JOIN;TABLE ACCESS FULL SYS.TS$ | SELECT 1 FROM DBA_TABLES WHERE ROWNUM = 0 |
| ok | `sql:83f67e9065874af5` | 2/2 | 49.5/49.0 | 662/194 | 20.0/20.0 | 2/2 | SELECT STATEMENT;PARTITION RANGE SINGLE;TABLE ACCESS BY ROWID RANGE DSE_IT_#_MFG | SELECT "TXN_ID", "TXN_DATE", "LOT_ID", "EQP_ID", "AMOUNT", "STATUS", "UPDATED_AT" FROM "DS |
| ok | `sql:8a7aeac8af438f29` | 32/28 | 2.28/1.25 | 1578/868 | 0.00/0.00 | 19/34 | SELECT STATEMENT;COUNT STOPKEY;FILTER;FILTER;HASH JOIN;INDEX FULL SCAN SYS.I_USE | SELECT 1 FROM ALL_TABLES WHERE ROWNUM = 0 |
| ok | `sql:8ec5366c8a2537c4` | 2/2 | 4.00/4.00 | 680/932 | 12.0/12.0 | 2/2 | SELECT STATEMENT;SORT GROUP BY;VIEW;WINDOW BUFFER;INDEX FULL SCAN DSE_IT_#_MFG.P | SELECT MIN(k) FROM (SELECT "RECIPE_ID" AS k, NTILE(:1) OVER (ORDER BY "RECIPE_ID") AS nt F |
| ok | `sql:8f21b7eb7db08cad` | 6/6 | 4.67/4.67 | 336/346 | 1.00/1.00 | 2/2 | SELECT STATEMENT;HASH GROUP BY;FILTER;INDEX RANGE SCAN DSE_IT_#_MFG.IDX_TCU_# | SELECT TRUNC("CDC_CREATED_AT", 'MI') AS bucket_ts, COUNT(*) AS row_cnt FROM "DSE_IT_#_MFG" |
| ok | `sql:901a59bc9d4d6200` | 4/4 | 1.50/1.50 | 1514/260 | 1.00/1.00 | 2/2 | SELECT STATEMENT;SORT AGGREGATE;INDEX FULL SCAN DSE_IT_#_MFG.IDX_WORK_ORDER_CDC_ | SELECT MIN("SERIAL_ID"), MAX("SERIAL_ID") FROM "DSE_IT_#_MFG"."WORK_ORDER_CDC" |
| ok | `sql:94c2fe4b8a8bffa4` | 4/4 | 0.00/0.00 | 174/242 | 0.00/0.00 | 2/2 | SELECT STATEMENT;FILTER;TABLE ACCESS FULL DSE_IT_#_MFG.WORK_ORDER | SELECT "ORDER_ID", "LOT_ID", "PRODUCT_CODE", "PLAN_QTY", "STATUS", "CREATED_AT", "UPDATED_ |
| ok | `sql:95d32a2743aba391` | 14/28 | 0.00/0.00 | 312/328 | 1.00/1.00 | 5/40 |  | BEGIN EXECUTE IMMEDIATE 'ALTER SESSION SET NLS_DATE_FORMAT = ''YYYY-MM-DD HH24:MI:SS'''; E |
| ok | `sql:99b801160d490c87` | 6/6 | 2.67/2.67 | 378/339 | 0.33/0.33 | 2/2 | SELECT STATEMENT;SORT ORDER BY;INLIST ITERATOR;TABLE ACCESS BY GLOBAL INDEX ROWI | SELECT "LOT_ID", "SEQ_NO", "QTY", "STATUS", "STEP_CODE", "UPDATED_AT", "SERIAL_ID", "OP_TY |
| ok | `sql:9be4275a3ab5e823` | 31/28 | 0.74/0.82 | 272/109 | 0.00/0.00 | 14/34 | SELECT STATEMENT;COUNT STOPKEY;FILTER;FILTER;PARTITION LIST ALL;EXTENDED DATA LI | SELECT 1 FROM ALL_CONSTRAINTS WHERE ROWNUM = 0 |
| ok | `sql:9cbdb4a66213540a` | 4/4 | 122/122 | 2382/2484 | 2.50/2.50 | 2/2 | SELECT STATEMENT;TABLE ACCESS FULL DSE_IT_#_MFG.DSE_IT_TYPES | SELECT "ID", "N_INT9", "N_INT18", "N_DEC38", "N_DEC_S", "N_SMALLSCALE", "N_NEGSCALE", "N_P |
| ok | `sql:a06ac69ea92d8c7b` | 2/2 | 18.0/18.0 | 682/313 | 4.00/4.00 | 2/2 | SELECT STATEMENT;HASH GROUP BY;FILTER;INDEX RANGE SCAN DSE_IT_#_MFG.IDX_DST_TS_# | SELECT TRUNC("CDC_CREATED_AT", 'MI') AS bucket_ts, COUNT(*) AS row_cnt FROM "DSE_IT_#_MFG" |
| ok | `sql:a48ff8bcfa8f1e80` | 2/2 | 10.0/10.0 | 2390/1950 | 1.00/1.00 | 2/2 | SELECT STATEMENT;INLIST ITERATOR;TABLE ACCESS BY USER ROWID DSE_IT_#_MFG.DSE_IT_ | SELECT ROWIDTOCHAR(ROWID) AS "CDC_ROWID", "OP_TYPE", "CDC_CREATED_AT", "ID", "VAL" FROM "D |
| ok | `sql:a76e5534bf70de50` | 2/2 | 10.0/10.0 | 971/824 | 1.00/1.00 | 2/2 | SELECT STATEMENT;SORT AGGREGATE;INDEX FULL SCAN (MIN/MAX) DSE_IT_#_MFG.IDX_TCU_# | SELECT :1 AS tbl_tag, MAX("CDC_CREATED_AT") AS max_created_at FROM "DSE_IT_#_MFG"."DSE_IT_ |
| ok | `sql:ab876e35d13e911f` | 2/2 | 49.5/49.0 | 452/147 | 20.0/20.0 | 2/2 | SELECT STATEMENT;PARTITION RANGE SINGLE;TABLE ACCESS BY ROWID RANGE DSE_IT_#_MFG | SELECT "TXN_ID", "TXN_DATE", "LOT_ID", "EQP_ID", "AMOUNT", "STATUS", "UPDATED_AT" FROM "DS |
| ok | `sql:ae6ef22888643af4` | 10/10 | 44.6/44.6 | 548/657 | 1.00/1.00 | 12/12 | SELECT STATEMENT;SORT AGGREGATE;PARTITION RANGE SINGLE;TABLE ACCESS FULL DSE_IT_ | SELECT COUNT(*), MAX("SERIAL_ID"), MAX("CDC_CREATED_AT") FROM "DSE_IT_#_MFG"."DSE_PURGE_CD |
| ok | `sql:b0ad7a9c5bfef722` | 2/2 | 16.0/16.0 | 2186/1835 | 5.00/5.00 | 2/2 | SELECT STATEMENT;TABLE ACCESS FULL DSE_IT_#_MFG.DSE_IT_TYPES | SELECT "ID", "N_INT9", "N_INT18", "N_DEC38", "N_DEC_S", "N_SMALLSCALE", "N_NEGSCALE", "N_P |
| ok | `sql:b1a0291f2104406c` | 1/1 | 289/19.0 | 9996/7248 | 0.00/0.00 | 1/16 | SELECT STATEMENT;COUNT STOPKEY;FILTER;VIEW SYS.DBA_OBJECTS;UNION-ALL;FILTER;HASH | SELECT 1 FROM DBA_OBJECTS WHERE ROWNUM = 0 |
| ok | `sql:b1ef65c151eecd3e` | 10/10 | 10.0/10.0 | 113/171 | 44.8/44.8 | 2/2 | SELECT STATEMENT;SORT ORDER BY;INLIST ITERATOR;TABLE ACCESS BY INDEX ROWID DSE_I | SELECT "ID", "SERIAL_ID", "OP_TYPE", "CDC_CREATED_AT" FROM "DSE_IT_#_MFG"."PARSE_LOAD_CDC" |
| ok | `sql:b85f64fdfb8a183b` | 2/2 | 4.00/4.00 | 444/145 | 2.00/2.00 | 2/2 | SELECT STATEMENT;UNION-ALL;SORT AGGREGATE;INDEX FULL SCAN (MIN/MAX) DSE_IT_#_MFG | SELECT :1 AS tbl_tag, MAX("SERIAL_ID") AS max_serial FROM "DSE_IT_#_MFG"."LOT_HIST_CDC" UN |
| ok | `sql:bf799cf2853e830f` | 4/4 | 209/16.0 | 7998/1076 | 1.00/1.00 | 2/9 | SELECT STATEMENT;NESTED LOOPS;FIXED TABLE FULL SYS.X$KSUSD;FIXED TABLE FIXED IND | SELECT m.sid, m.value FROM v$mystat m JOIN v$statname s ON s.statistic# = m.statistic# WHE |
| ok | `sql:bf8fe52659957eef` | 2/2 | 38.0/38.0 | 846/716 | 5.00/5.00 | 2/2 | SELECT STATEMENT;SORT GROUP BY;VIEW;WINDOW SORT;PARTITION RANGE SINGLE;TABLE ACC | SELECT ROWIDTOCHAR(MIN(k)) FROM (SELECT ROWID AS k, NTILE(:1) OVER (ORDER BY ROWID) AS nt  |
| ok | `sql:bfcd55e4661b0826` | 2/2 | 45.5/46.0 | 508/692 | 20.0/20.0 | 2/2 | SELECT STATEMENT;PARTITION RANGE SINGLE;TABLE ACCESS BY ROWID RANGE DSE_IT_#_MFG | SELECT "TXN_ID", "TXN_DATE", "LOT_ID", "EQP_ID", "AMOUNT", "STATUS", "UPDATED_AT" FROM "DS |
| ok | `sql:c456e532fe99d4e5` | 2/2 | 10.0/10.0 | 848/390 | 2.00/2.00 | 2/2 | SELECT STATEMENT;HASH GROUP BY;FILTER;INDEX RANGE SCAN DSE_IT_#_MFG.IDX_DST_TP_# | SELECT TRUNC("CDC_CREATED_AT", 'MI') AS bucket_ts, COUNT(*) AS row_cnt FROM "DSE_IT_#_MFG" |
| ok | `sql:c4dfc87ba1b3bbd7` | 2/2 | 56.5/70.0 | 3862/3138 | 0.00/0.00 | 2/2 | SELECT STATEMENT;SORT GROUP BY;VIEW;WINDOW SORT;INDEX FAST FULL SCAN DSE_IT_#_MF | SELECT MIN(k) FROM (SELECT /*+ INDEX_FFS(t SYS_#) */ "ORDER_ID" AS k, NTILE(:1) OVER (ORDE |
| ok | `sql:ca0d591fc757b89d` | 4/5 | 7.00/3.60 | 10208/4058 | 0.00/0.00 | 9/18 | SELECT STATEMENT;COUNT STOPKEY;FILTER;FILTER;NESTED LOOPS;HASH JOIN;NESTED LOOPS | SELECT 1 FROM ALL_IND_EXPRESSIONS WHERE ROWNUM = 0 |
| ok | `sql:cd7befb79078fe3e` | 2/2 | 59.0/59.5 | 2532/2656 | 3.00/3.00 | 2/2 | SELECT STATEMENT;FILTER;TABLE ACCESS FULL DSE_IT_#_MFG.DSE_IT_TCBU_Q_# | SELECT ROWIDTOCHAR(ROWID) AS "CDC_ROWID", "OP_TYPE", "CDC_CREATED_AT", "ID", "VAL" FROM "D |
| NEW | `sql:d04a0cf331ac858d` | -/16 | -/13.4 | -/388 | -/2.50 | -/2 | DELETE STATEMENT;DELETE DSE_IT_#_MFG.DSE_PURGE_HEAP_CDC;COUNT STOPKEY;TABLE ACCE | DELETE FROM "DSE_IT_#_MFG"."DSE_PURGE_HEAP_CDC" WHERE "SERIAL_ID" < :1 AND "CDC_CREATED_AT |
| ok | `sql:d63078e9b0c5d91e` | 2/2 | 49.0/49.5 | 807/948 | 0.00/0.00 | 2/2 | SELECT STATEMENT;PARTITION RANGE SINGLE;TABLE ACCESS FULL DSE_IT_#_MFG.PROD_TXN | SELECT "TXN_ID", "TXN_DATE", "LOT_ID", "EQP_ID", "AMOUNT", "STATUS", "UPDATED_AT" FROM "DS |
| ok | `sql:d7706de0eb63d774` | 17/15 | 101/100 | 5577/4590 | 2.82/2.87 | 8/13 | SELECT STATEMENT;SORT ORDER BY;VIEW SYS.ALL_TAB_PARTITIONS;UNION-ALL;WINDOW SORT | SELECT partition_name, partition_position, num_rows, blocks FROM ALL_TAB_PARTITIONS WHERE  |
| ok | `sql:d907a42b5f62facc` | 4/3 | 11.2/5.00 | 696/303 | 1.00/1.00 | 6/6 | SELECT STATEMENT;FIXED TABLE FULL SYS.X$NLS_PARAMETERS | SELECT VALUE FROM NLS_SESSION_PARAMETERS WHERE PARAMETER = :1 |
| ok | `sql:dcd25f9b466899a4` | 6/6 | 11.0/11.0 | 28900/30145 | 0.00/0.00 | 51/210 | SELECT STATEMENT;COUNT STOPKEY;FILTER;FILTER;HASH JOIN OUTER;NESTED LOOPS OUTER; | SELECT 1 FROM DBA_TAB_COLUMNS WHERE ROWNUM = 0 |
| NEW | `sql:df19660f6e2e18a5` | -/6 | -/19.2 | -/542 | -/3.33 | -/2 | DELETE STATEMENT;DELETE DSE_IT_#_MFG.DSE_TPURGE_HEAP_CDC;COUNT STOPKEY;TABLE ACC | DELETE FROM "DSE_IT_#_MFG"."DSE_TPURGE_HEAP_CDC" WHERE SYS_EXTRACT_UTC("CDC_CREATED_AT") < |
| ok | `sql:df2200e19456ed6f` | 2/2 | 40.5/40.5 | 1150/1156 | 3.00/3.00 | 2/2 | SELECT STATEMENT;FILTER;TABLE ACCESS BY INDEX ROWID BATCHED DSE_IT_#_MFG.EQP_PAR | SELECT "PARAM_ID", "EQP_ID", "PARAM_NAME", "PARAM_VALUE", "UNIT", "LAST_UPDATE_TIME" FROM  |
| ok | `sql:e373d22218611c7d` | 38/38 | 22.0/22.0 | 333/364 | 782/782 | 2/2 | SELECT STATEMENT;SORT ORDER BY;TABLE ACCESS FULL DSE_IT_#_MFG.PARSE_LOAD_CDC | SELECT "ID", "SERIAL_ID", "OP_TYPE", "CDC_CREATED_AT" FROM "DSE_IT_#_MFG"."PARSE_LOAD_CDC" |
| ok | `sql:ea69fc33b18d2066` | 6/6 | 24.0/24.0 | 439/610 | 3.00/3.00 | 2/2 | SELECT STATEMENT;SORT ORDER BY;TABLE ACCESS FULL DSE_IT_#_MFG.PARSE_LOAD_CDC | SELECT "ID", "SERIAL_ID", "OP_TYPE", "CDC_CREATED_AT" FROM "DSE_IT_#_MFG"."PARSE_LOAD_CDC" |
| ok | `sql:eab6d0ef4355a826` | 10/10 | 25.8/3.30 | 3321/2772 | 0.00/0.00 | 1/9 | SELECT STATEMENT;COUNT STOPKEY;FILTER;VIEW SYS.ALL_TAB_PARTITIONS;UNION-ALL;FILT | SELECT 1 FROM ALL_TAB_PARTITIONS WHERE ROWNUM = 0 |
| ok | `sql:ef5d4c06d564a3f8` | 18/18 | 17.9/21.4 | 757/633 | 11.1/11.1 | 2/2 | SELECT STATEMENT;SORT GROUP BY;VIEW;WINDOW SORT;INDEX FAST FULL SCAN DSE_IT_#_MF | SELECT MIN(k) FROM (SELECT /*+ INDEX_FFS(t SYS_#) */ "ID" AS k, NTILE(:1) OVER (ORDER BY " |
| ok | `sql:efbbb34cc42d9f3c` | 10/9 | 75.7/78.9 | 2670/2868 | 1.70/1.89 | 2/10 | SELECT STATEMENT;SORT ORDER BY;VIEW SYS.ALL_TAB_PARTITIONS;UNION-ALL;WINDOW SORT | SELECT partition_name, partition_position, interval FROM ALL_TAB_PARTITIONS WHERE table_ow |
| ok | `sql:efd1f0868f78226f` | 2/2 | 71.0/71.0 | 2761/2612 | 2.00/2.00 | 2/2 | SELECT STATEMENT;FILTER;TABLE ACCESS FULL DSE_IT_#_MFG.DSE_IT_TCDST_TZQ_# | SELECT ROWIDTOCHAR(ROWID) AS "CDC_ROWID", "OP_TYPE", SYS_EXTRACT_UTC("CDC_CREATED_AT") AS  |
| ok | `sql:f0acacbd8c45c241` | 2/2 | 0.00/0.00 | 272/178 | 0.00/0.00 | 2/2 | SELECT STATEMENT;PARTITION RANGE SINGLE;TABLE ACCESS FULL DSE_IT_#_MFG.PROD_TXN | SELECT "TXN_ID", "TXN_DATE", "LOT_ID", "EQP_ID", "AMOUNT", "STATUS", "UPDATED_AT" FROM "DS |
| ok | `sql:f23b7c3e4eb8004b` | 6/6 | 21.0/21.0 | 246/166 | 20.0/20.0 | 2/2 | SELECT STATEMENT;FILTER;PARTITION RANGE SINGLE;TABLE ACCESS BY ROWID RANGE DSE_I | SELECT "TXN_ID", "TXN_DATE", "LOT_ID", "EQP_ID", "AMOUNT", "STATUS", "UPDATED_AT" FROM "DS |
| ok | `sql:fb30b216a7846659` | 2/2 | 10.0/10.0 | 1993/1840 | 1.00/1.00 | 2/2 | SELECT STATEMENT;INLIST ITERATOR;TABLE ACCESS BY USER ROWID DSE_IT_#_MFG.DSE_IT_ | SELECT ROWIDTOCHAR(ROWID) AS "CDC_ROWID", "OP_TYPE", "CDC_CREATED_AT", "ID", "VAL" FROM "D |
| ok | `sql:fe9cf95acfdf46a4` | 26/26 | 8.31/8.35 | 181/124 | 4.54/4.54 | 2/2 | SELECT STATEMENT;SORT ORDER BY;INLIST ITERATOR;TABLE ACCESS BY INDEX ROWID DSE_I | SELECT "ID", "SERIAL_ID", "OP_TYPE", "CDC_CREATED_AT" FROM "DSE_IT_#_MFG"."PARSE_LOAD_CDC" |

### pipeline-time

41 statements (0 new, 0 gone), 0 flagged.

| flags | statement | exec b/n | gets/exec b/n | CPU us/exec b/n | rows/exec b/n | hard parses b/n | plan (new) | text |
|---|---|---|---|---|---|---|---|---|
| ok | `sql:02aaa6340b4dc454` | 4/7 | 52.0/31.7 | 3326/1101 | 50.0/28.6 | 2/2 | SELECT STATEMENT;FILTER;TABLE ACCESS FULL DSE_IT_#_MFG.TS_#_CDC | SELECT ROWIDTOCHAR(ROWID) AS "CDC_ROWID", "OP_TYPE", "CDC_CREATED_AT", "CDC_SCN", "ORDER_I |
| ok | `sql:06764b747d0bb096` | 52/75 | 10.7/9.57 | 278/220 | 3.46/2.40 | 2/2 | SELECT STATEMENT;FILTER;TABLE ACCESS FULL DSE_IT_#_MFG.TD_#_CDC | SELECT ROWIDTOCHAR(ROWID) AS "CDC_ROWID", "OP_TYPE", "CDC_CREATED_AT", "ORDER_ID", "LOT_ID |
| ok | `sql:08c25644ad6f5f4d` | 1172/1460 | 0.00/0.00 | 238/226 | 1.00/1.00 | 2/2 |  | BEGIN EXECUTE IMMEDIATE 'ALTER SESSION SET NLS_DATE_FORMAT = ''YYYY-MM-DD HH24:MI:SS'''; E |
| ok | `sql:12c438e5e5a92234` | 9/10 | 6.11/5.80 | 661/668 | 1.00/1.00 | 2/2 | SELECT STATEMENT;SORT AGGREGATE;COUNT STOPKEY;FILTER;INDEX RANGE SCAN DSE_IT_#_M | SELECT COUNT(*) FROM "DSE_IT_#_MFG"."TU_#_CDC" WHERE "CDC_CREATED_AT" > :1 AND "CDC_CREATE |
| ok | `sql:1dca5ffc2a35581a` | 73/90 | 2.00/1.82 | 166/150 | 1.00/1.00 | 9/9 | SELECT STATEMENT;SORT AGGREGATE;INDEX FULL SCAN (MIN/MAX) DSE_IT_#_MFG.TM_#_CDC_ | SELECT MAX("SERIAL_ID") FROM "DSE_IT_#_MFG"."TM_#_CDC" |
| ok | `sql:1de876047212a4ab` | 53/52 | 63.7/63.0 | 1156/440 | 6.40/6.38 | 13/2 | SELECT STATEMENT;TABLE ACCESS BY INDEX ROWID BATCHED SYS.OBJ$;INDEX RANGE SCAN S | SELECT column_name, data_type, data_length, data_precision, data_scale, char_length, nulla |
| ok | `sql:23ac6245f5e3f32b` | 9/8 | 4.33/4.50 | 566/837 | 3.00/3.00 | 2/2 | SELECT STATEMENT;UNION-ALL;SORT AGGREGATE;INDEX FULL SCAN (MIN/MAX) DSE_IT_#_MFG | SELECT :1 AS tbl_tag, MAX("CDC_CREATED_AT") AS max_created_at FROM "DSE_IT_#_MFG"."TB_#_CD |
| ok | `sql:24fc978c089d1ffd` | 53/52 | 333/332 | 5316/4714 | 0.49/0.50 | 13/2 | SELECT STATEMENT;SORT ORDER BY;FILTER;HASH JOIN OUTER;NESTED LOOPS OUTER;STATIST | SELECT c.constraint_name, c.constraint_type, c.index_name, cc.column_name FROM ALL_CONSTRA |
| ok | `sql:28e80b1d3293aba8` | 7/7 | 3.57/3.57 | 7225/7415 | 0.00/0.00 | 10/41 | SELECT STATEMENT;COUNT STOPKEY;FILTER;FILTER;NESTED LOOPS;HASH JOIN;INDEX FULL S | SELECT 1 FROM ALL_CONS_COLUMNS WHERE ROWNUM = 0 |
| ok | `sql:2968c82501bbfdd4` | 28/26 | 4.14/4.15 | 201/200 | 1.00/1.00 | 4/4 | SELECT STATEMENT;SORT AGGREGATE;INDEX FAST FULL SCAN DSE_IT_#_MFG.TB_#_CDC_TS | SELECT CAST(SYSTIMESTAMP AS TIMESTAMP) AS db_now, MAX("CDC_CREATED_AT") AS max_created_at  |
| ok | `sql:29f57bf1edb54c98` | 56/73 | 7.70/7.22 | 354/251 | 1.00/1.00 | 8/6 | SELECT STATEMENT;SORT AGGREGATE;TABLE ACCESS FULL DSE_IT_#_MFG.TM_#_CDC | SELECT CAST(SYSTIMESTAMP AS TIMESTAMP) AS db_now, MAX("CDC_CREATED_AT") AS max_created_at  |
| ok | `sql:3280e509b06eb0c9` | 12/12 | 1.33/1.33 | 350/570 | 0.17/0.17 | 4/4 | SELECT STATEMENT;HASH GROUP BY;FILTER;INDEX RANGE SCAN DSE_IT_#_MFG.TS_#_CDC_TS | SELECT TRUNC("CDC_CREATED_AT", 'MI') AS bucket_ts, COUNT(*) AS row_cnt FROM "DSE_IT_#_MFG" |
| ok | `sql:38a44d45a211b2d8` | 2/1 | 706/329 | 40284/27499 | 0.00/0.00 | 2/1 | SELECT STATEMENT;COUNT STOPKEY;FILTER;VIEW SYS.ALL_OBJECTS;UNION-ALL;FILTER;HASH | SELECT 1 FROM ALL_OBJECTS WHERE ROWNUM = 0 |
| ok | `sql:48c6eaf6db771d90` | 12/12 | 1.33/1.33 | 576/337 | 0.17/0.17 | 4/4 | SELECT STATEMENT;HASH GROUP BY;FILTER;INDEX RANGE SCAN DSE_IT_#_MFG.TB_#_CDC_TS | SELECT TRUNC("CDC_CREATED_AT", 'MI') AS bucket_ts, COUNT(*) AS row_cnt FROM "DSE_IT_#_MFG" |
| ok | `sql:4b83a6cbe26627a6` | 6/7 | 0.00/3.29 | 1057/10140 | 0.00/0.00 | 2/41 | SELECT STATEMENT;COUNT STOPKEY;FILTER;FILTER;HASH JOIN;NESTED LOOPS;HASH JOIN;NE | SELECT 1 FROM ALL_IND_COLUMNS WHERE ROWNUM = 0 |
| ok | `sql:58e4cbc805313205` | 5/7 | 5.00/3.86 | 1446/874 | 1.00/1.00 | 2/2 | SELECT STATEMENT;SORT AGGREGATE;COUNT STOPKEY;FILTER;INDEX RANGE SCAN DSE_IT_#_M | SELECT COUNT(*) FROM "DSE_IT_#_MFG"."TS_#_CDC" WHERE "CDC_CREATED_AT" > :1 AND "CDC_CREATE |
| ok | `sql:5f1557863159bcb7` | 2/2 | 12.0/12.0 | 5691/3768 | 1.00/1.00 | 2/2 | SELECT STATEMENT;INLIST ITERATOR;TABLE ACCESS BY USER ROWID DSE_IT_#_MFG.TU_#_CD | SELECT ROWIDTOCHAR(ROWID) AS "CDC_ROWID", "OP_TYPE", "CDC_CREATED_AT", "ORDER_ID", "LOT_ID |
| ok | `sql:60973b837729e343` | 2/2 | 9.00/9.00 | 908/1052 | 119/117 | 2/2 | SELECT STATEMENT;TABLE ACCESS FULL DSE_IT_#_MFG.TD_# | SELECT "ORDER_ID", "LOT_ID", "STATUS", "QTY", "UPDATED_AT" FROM "DSE_IT_#_MFG"."TD_#" |
| ok | `sql:610308cb17a2c5b9` | 6/6 | 5.67/1.67 | 746/481 | 0.00/0.00 | 3/4 | SELECT STATEMENT;HASH GROUP BY;FILTER;INDEX RANGE SCAN DSE_IT_#_MFG.TD_#_CDC_TS | SELECT TRUNC("CDC_CREATED_AT", 'MI') AS bucket_ts, COUNT(*) AS row_cnt FROM "DSE_IT_#_MFG" |
| ok | `sql:65decb274f858c34` | 53/54 | 69.3/69.3 | 1205/1132 | 1.11/1.11 | 13/5 | SELECT STATEMENT;NESTED LOOPS OUTER;TABLE ACCESS BY INDEX ROWID SYS.COL$;INDEX U | SELECT i.index_name, i.uniqueness, i.clustering_factor, i.distinct_keys, i.leaf_blocks, ic |
| ok | `sql:66da38e2f693ec23` | 7/7 | 2.43/2.43 | 15309/16062 | 0.00/0.00 | 10/41 | SELECT STATEMENT;COUNT STOPKEY;FILTER;FILTER;HASH JOIN;INDEX FULL SCAN SYS.I_USE | SELECT 1 FROM ALL_INDEXES WHERE ROWNUM = 0 |
| ok | `sql:701b8fdfcdee9825` | 2/1 | 570/141 | 117311/73060 | 0.00/0.00 | 2/1 | SELECT STATEMENT;COUNT STOPKEY;FILTER;VIEW SYS.USER_EXTENTS;UNION-ALL;NESTED LOO | SELECT 1 FROM USER_EXTENTS WHERE ROWNUM = 0 |
| ok | `sql:722ae6f65a341810` | 5/4 | 5.00/6.00 | 1413/1294 | 1.00/1.00 | 2/2 | SELECT STATEMENT;SORT AGGREGATE;COUNT STOPKEY;FILTER;INDEX RANGE SCAN DSE_IT_#_M | SELECT COUNT(*) FROM "DSE_IT_#_MFG"."TB_#_CDC" WHERE "CDC_CREATED_AT" > :1 AND "CDC_CREATE |
| ok | `sql:764f7e61c3180e06` | 6/7 | 0.50/5.29 | 1035/4467 | 0.00/0.00 | 2/41 | SELECT STATEMENT;COUNT STOPKEY;FILTER;FILTER;HASH JOIN OUTER;NESTED LOOPS OUTER; | SELECT 1 FROM ALL_TAB_COLUMNS WHERE ROWNUM = 0 |
| ok | `sql:773d9f50b56ccbbf` | 53/52 | 33.0/32.5 | 1144/529 | 1.00/1.00 | 13/2 | SELECT STATEMENT;FILTER;HASH JOIN OUTER;NESTED LOOPS OUTER;STATISTICS COLLECTOR; | SELECT num_rows, blocks, avg_row_len, last_analyzed, partitioned, iot_type FROM ALL_TABLES |
| ok | `sql:8a7aeac8af438f29` | 8/7 | 9.88/4.14 | 5573/3183 | 0.00/0.00 | 25/37 | SELECT STATEMENT;COUNT STOPKEY;FILTER;FILTER;HASH JOIN;INDEX FULL SCAN SYS.I_USE | SELECT 1 FROM ALL_TABLES WHERE ROWNUM = 0 |
| ok | `sql:917b1980ba6bd5ac` | 5/4 | 33.8/24.0 | 2928/2612 | 0.60/0.25 | 4/4 | SELECT STATEMENT;HASH GROUP BY;FILTER;INDEX RANGE SCAN DSE_IT_#_MFG.TM_#_CDC_TS | SELECT TRUNC("CDC_CREATED_AT", 'MI') AS bucket_ts, COUNT(*) AS row_cnt FROM "DSE_IT_#_MFG" |
| ok | `sql:9a4568d0aee92f93` | 92/113 | 7.48/7.42 | 292/268 | 7.89/7.39 | 8/8 | SELECT STATEMENT;SORT ORDER BY;FILTER;TABLE ACCESS FULL DSE_IT_#_MFG.TM_#_CDC | SELECT "ORDER_ID", "LOT_ID", "STATUS", "QTY", "UPDATED_AT", "SERIAL_ID", "OP_TYPE", "CDC_C |
| ok | `sql:9be4275a3ab5e823` | 8/7 | 5.75/3.29 | 611/405 | 0.00/0.00 | 25/37 | SELECT STATEMENT;COUNT STOPKEY;FILTER;FILTER;PARTITION LIST ALL;EXTENDED DATA LI | SELECT 1 FROM ALL_CONSTRAINTS WHERE ROWNUM = 0 |
| ok | `sql:a44287e0feb11f62` | 71/100 | 4.37/4.28 | 139/131 | 1.00/1.00 | 4/4 | SELECT STATEMENT;SORT AGGREGATE;INDEX FAST FULL SCAN DSE_IT_#_MFG.TD_#_CDC_TS | SELECT CAST(SYSTIMESTAMP AS TIMESTAMP) AS db_now, MAX("CDC_CREATED_AT") AS max_created_at  |
| ok | `sql:ac070a6898ce3521` | 7/8 | 34.1/31.0 | 999/872 | 21.7/19.0 | 2/2 | SELECT STATEMENT;FILTER;TABLE ACCESS FULL DSE_IT_#_MFG.TU_#_CDC | SELECT ROWIDTOCHAR(ROWID) AS "CDC_ROWID", "OP_TYPE", "CDC_CREATED_AT", "ORDER_ID", "LOT_ID |
| ok | `sql:c32fb20b0fd8c56d` | 3/2 | 63.0/91.0 | 1954/3688 | 62.0/93.0 | 2/2 | SELECT STATEMENT;FILTER;TABLE ACCESS FULL DSE_IT_#_MFG.TB_#_CDC | SELECT ROWIDTOCHAR(ROWID) AS "CDC_ROWID", "OP_TYPE", "CDC_CREATED_AT", "ORDER_ID", "LOT_ID |
| ok | `sql:c6d7809c4573778a` | 26/29 | 4.15/4.14 | 240/230 | 1.00/1.00 | 4/4 | SELECT STATEMENT;SORT AGGREGATE;INDEX FAST FULL SCAN DSE_IT_#_MFG.TS_#_CDC_TS | SELECT CAST(SYSTIMESTAMP AS TIMESTAMP) AS db_now, MAX("CDC_CREATED_AT") AS max_created_at  |
| ok | `sql:d6a60aa438b24b65` | 38/39 | 5.21/5.23 | 239/200 | 1.00/1.00 | 4/4 | SELECT STATEMENT;SORT AGGREGATE;INDEX FAST FULL SCAN DSE_IT_#_MFG.TU_#_CDC_TS | SELECT CAST(SYSTIMESTAMP AS TIMESTAMP) AS db_now, MAX("CDC_CREATED_AT") AS max_created_at  |
| ok | `sql:da6db3fa4438a245` | 58/85 | 1.86/1.61 | 169/152 | 1.00/1.00 | 2/2 | SELECT STATEMENT;SORT AGGREGATE;COUNT STOPKEY;FILTER;INDEX RANGE SCAN DSE_IT_#_M | SELECT COUNT(*) FROM "DSE_IT_#_MFG"."TD_#_CDC" WHERE "CDC_CREATED_AT" > :1 AND "CDC_CREATE |
| ok | `sql:e209fdb3f800a8ec` | 2/2 | 14.0/14.0 | 3074/1764 | 77.0/77.0 | 2/2 | SELECT STATEMENT;COUNT STOPKEY;FILTER;INDEX FAST FULL SCAN DSE_IT_#_MFG.TU_#_CDC | SELECT ROWIDTOCHAR(ROWID) FROM "DSE_IT_#_MFG"."TU_#_CDC" WHERE "CDC_CREATED_AT" > :1 AND " |
| ok | `sql:e5e14c9b772ceef2` | 36/52 | 8.67/8.15 | 481/277 | 33.2/25.1 | 6/6 | SELECT STATEMENT;FILTER;TABLE ACCESS BY INDEX ROWID BATCHED DSE_IT_#_MFG.TM_#_CD | SELECT ROWIDTOCHAR(ROWID) AS "CDC_ROWID", "OP_TYPE", "CDC_CREATED_AT", "ORDER_ID", "LOT_ID |
| ok | `sql:e86aff874e419ab2` | 49/64 | 3.06/2.78 | 374/244 | 1.00/1.00 | 4/5 | SELECT STATEMENT;SORT AGGREGATE;COUNT STOPKEY;FILTER;INDEX RANGE SCAN DSE_IT_#_M | SELECT COUNT(*) FROM "DSE_IT_#_MFG"."TM_#_CDC" WHERE "CDC_CREATED_AT" > :1 AND "CDC_CREATE |
| ok | `sql:e8bc8c3506a9073c` | 2/2 | 23.0/23.0 | 6604/2770 | 0.00/0.00 | 2/2 | SELECT STATEMENT;SORT GROUP BY;VIEW;WINDOW SORT;TABLE ACCESS SAMPLE DSE_IT_#_MFG | SELECT ROWIDTOCHAR(MIN(k)) FROM (SELECT ROWID AS k, NTILE(:1) OVER (ORDER BY ROWID) AS nt  |
| ok | `sql:f34d5f2160af1041` | 13/12 | 1.62/1.67 | 318/316 | 0.15/0.17 | 4/4 | SELECT STATEMENT;HASH GROUP BY;FILTER;INDEX RANGE SCAN DSE_IT_#_MFG.TU_#_CDC_TS | SELECT TRUNC("CDC_CREATED_AT", 'MI') AS bucket_ts, COUNT(*) AS row_cnt FROM "DSE_IT_#_MFG" |
| ok | `sql:fd9f8b92b555858a` | 2/1 | 286/84.0 | 12029/3800 | 1.00/1.00 | 2/1 | SELECT STATEMENT;FAST DUAL | SELECT TIMESTAMP_TO_SCN(SYSTIMESTAMP) FROM DUAL |

