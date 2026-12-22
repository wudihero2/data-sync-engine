# CDC Time-Capture Spike (Trigger Without Sequence)

> Date: 2026-12-22  
> Design doc: [docs/cdc-time-capture.md](../cdc-time-capture.md)  
> Scripts: [dev/spikes/cdc-time-capture/](../../dev/spikes/cdc-time-capture/)

## Environment

- **Database**: Oracle AI Database 26ai Free (`gvenzl/oracle-free:23-slim`, Release `23.26.4.0.0`, `compatible = 23.6.0`), PDB `FREEPDB1`, single-instance inside Colima QEMU (`cpu_count = 2`, `pga_aggregate_target = 512 MiB`).
- **Isolation**: Every experiment ran inside a disposable random `DSE_IT_TC_*` schema in `FREEPDB1` created with the standard `source_schema.sql` owner privileges (`CREATE SESSION, CREATE TABLE, CREATE SEQUENCE, CREATE TRIGGER, CREATE PROCEDURE`) and dropped `CASCADE` on exit.
- **Single-instance caveat**: This container is a single-instance Oracle database. It **cannot** measure Oracle RAC cross-node `ORDER` sequence coordination (`enq: SV - contention`, `enq: SQ - contention`, `DFS lock handle`, Global Cache Service round-trips). On single-instance Oracle, `CACHE 20 ORDER` and `CACHE 20 NOORDER` execute the same local path; the primary production motivation for removing sequences is eliminating RAC `ORDER` serialization.

---

## 1. Trigger Cost Benchmark (200k Single-Row DML Statements)

### Workload

- Business table `BIZ_WORK_ORDER` modeled after `WORK_ORDER` in `dev/init/oracle/sql/source_schema.sql` (7 columns, PK on `ORDER_ID`).
- Per run: **100,000 single-row `INSERT`s** followed by **100,000 single-row `UPDATE`s** (200,000 single-row DML statements total), committing every 1,000 statements.
- Each variant ran **twice** (`run = 1`, `run = 2`).
- Metrics: wall-clock elapsed (`SYSTIMESTAMP` delta), session CPU (`v$mystat` `'CPU used by this session'`, 10 ms granularity), and redo volume (`v$mystat` `'redo size'`).
- Queue tables:
  - Sequence variants (`a1`–`a3`): `Q_SEQ` with B-tree index on `SERIAL_ID`.
  - Time-capture variants (`b`, `c`, `e1`): `Q_TIME` with B-tree index on `CDC_CREATED_AT`.
  - Time-capture + SCN variants (`d`, `e2`): `Q_TIME_SCN` with B-tree index on `CDC_CREATED_AT` and `CDC_SCN NUMBER(19)`.

### Results

| Variant | Run | INS ms | INS CPU ms | INS Redo MB | UPD ms | UPD CPU ms | UPD Redo MB | Total ms | Total CPU ms | Total Redo MB | µs / stmt | Queue rows |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| `0_no_trigger` (baseline) | 1 | 2,411.5 | 960 | 57.6 | 1,186.0 | 890 | 26.7 | 3,597.6 | 1,850 | 84.4 | 18.0 | 0 |
| `0_no_trigger` (baseline) | 2 | 2,483.6 | 980 | 57.6 | 1,463.3 | 860 | 26.7 | 3,946.9 | 1,840 | 84.3 | 19.7 | 0 |
| `a1_seq_nocache_bu` | 1 | 14,080.3 | 6,650 | 173.0 | 17,457.9 | 7,950 | 206.3 | 31,538.2 | 14,600 | 379.3 | 157.7 | 300,000 |
| `a1_seq_nocache_bu` | 2 | 20,499.8 | 8,530 | 172.9 | 25,019.3 | 8,570 | 206.3 | 45,519.0 | 17,100 | 379.2 | 227.6 | 300,000 |
| `a2_seq_c20_noorder_bu` | 1 | 12,765.9 | 4,850 | 118.0 | 15,643.2 | 6,080 | 151.3 | 28,409.1 | 10,930 | 269.4 | 142.0 | 300,000 |
| `a2_seq_c20_noorder_bu` | 2 | 11,135.8 | 4,250 | 118.1 | 12,301.7 | 5,280 | 151.3 | 23,437.5 | 9,530 | 269.4 | 117.2 | 300,000 |
| `a3_seq_c20_order_bu` (current) | 1 | 9,428.0 | 4,400 | 118.1 | 14,050.1 | 6,420 | 151.3 | 23,478.1 | 10,820 | 269.4 | 117.4 | 300,000 |
| `a3_seq_c20_order_bu` (current) | 2 | 13,610.4 | 4,430 | 118.0 | 15,793.1 | 6,220 | 151.4 | 29,403.5 | 10,650 | 269.4 | 147.0 | 300,000 |
| `b_default_ts_bu` | 1 | 9,730.8 | 3,790 | 120.3 | 16,257.7 | 5,980 | 155.8 | 25,988.5 | 9,770 | 276.0 | 129.9 | 300,000 |
| `b_default_ts_bu` | 2 | 16,294.6 | 6,720 | 120.4 | 16,161.9 | 5,790 | 155.8 | 32,456.5 | 12,510 | 276.1 | 162.3 | 300,000 |
| `c_var_ts_bu` | 1 | 10,917.9 | 4,240 | 120.2 | 14,605.3 | 6,520 | 155.7 | 25,523.2 | 10,760 | 276.0 | 127.6 | 300,000 |
| `c_var_ts_bu` | 2 | 13,449.2 | 5,530 | 120.3 | 15,580.6 | 6,070 | 155.8 | 29,029.7 | 11,600 | 276.0 | 145.1 | 300,000 |
| `d_var_ts_scn_bu` | 1 | 12,526.3 | 4,710 | 121.5 | 17,991.9 | 6,540 | 158.4 | 30,518.3 | 11,250 | 279.9 | 152.6 | 300,000 |
| `d_var_ts_scn_bu` | 2 | 13,872.9 | 4,620 | 121.6 | 14,351.3 | 6,400 | 158.2 | 28,224.2 | 11,020 | 279.7 | 141.1 | 300,000 |
| `e1_var_ts_u_only` | 1 | 10,237.3 | 3,800 | 120.4 | 10,531.1 | 3,470 | 93.4 | 20,768.4 | 7,270 | 213.8 | 103.8 | 200,000 |
| `e1_var_ts_u_only` | 2 | 10,538.6 | 3,390 | 120.2 | 9,696.3 | 3,730 | 93.3 | 20,234.9 | 7,120 | 213.6 | 101.2 | 200,000 |
| `e2_var_ts_scn_u_only` | 1 | 12,470.0 | 3,610 | 121.4 | 11,840.8 | 3,740 | 94.4 | 24,310.8 | 7,350 | 215.8 | 121.6 | 200,000 |
| `e2_var_ts_scn_u_only` | 2 | 9,779.5 | 3,700 | 121.5 | 8,477.2 | 4,500 | 94.5 | 18,256.7 | 8,200 | 216.0 | 91.3 | 200,000 |

### Observations

1. **Sequence `NOCACHE` (`a1`) is far more expensive**: +110 MB redo (+41% over `CACHE 20`, ~550 bytes/stmt from recursive `SYS.SEQ$` updates) and +50% CPU (~15.8 s vs ~10.7 s).
2. **`CACHE 20 NOORDER` (`a2`) vs `CACHE 20 ORDER` (`a3`)**: Identical on single-instance (~26.4 s elapsed, ~10.5 s CPU, 269.4 MB redo). **On RAC, `ORDER` forces global `SV` enqueue synchronization across instances**, which is the bottleneck eliminated by time capture.
3. **`DEFAULT SYSTIMESTAMP` (`b`) vs local `v_ts := SYSTIMESTAMP` (`c`)**: Indistinguishable in CPU/redo (~27.3–29.2 s, ~11.2 s CPU, 276.0 MB redo). Variant (`c`) is preferred because it evaluates `SYSTIMESTAMP` once per UPDATE and guarantees identical `CDC_CREATED_AT` on paired `B` and `U` rows (so sub-order `B=0, U=1` is deterministic and `B` and `U` always land in the same minute bucket). The +6.6 MB redo vs `a2`/`a3` is solely the wider indexed key (`TIMESTAMP(6)` = 11 bytes vs `NUMBER` `SERIAL_ID` ≈ 4 bytes).
4. **Adding `CDC_SCN` via `DBMS_FLASHBACK.GET_SYSTEM_CHANGE_NUMBER` (`d`)**: Negligible CPU overhead (mean 11.1 s vs 11.2 s for `c`) and only +3.8 MB redo across 300k queue rows (~13 bytes/queue row).
5. **Only-U (`e1`, `e2`) vs B+U (`c`, `d`)**: Largest single-instance win. Removing the `B` row on PK-immutable tables reduces:
   - `UPDATE` CPU by **~42%** (~3.6 s vs ~6.3 s)
   - `UPDATE` elapsed by **~33%** (~10.1 s vs ~15.1 s)
   - `UPDATE` redo by **~40%** (93.4 MB vs 155.8 MB; saves ~654 bytes/update)
   - Total 200k-statement workload by **~25% elapsed / ~35% CPU / ~23% redo** (and cuts queue table storage in half for update-heavy tables).

### `DBMS_FLASHBACK.GET_SYSTEM_CHANGE_NUMBER` Grant Check

- Default grantees in `FREEPDB1` (`DBA_TAB_PRIVS WHERE TABLE_NAME = 'DBMS_FLASHBACK'`): `DBA`, `OGG_APPLY`, `OGG_CAPTURE`. **`PUBLIC` does not have `EXECUTE`.**
- Compiling a trigger calling `DBMS_FLASHBACK.GET_SYSTEM_CHANGE_NUMBER` as a standard schema owner (matching `source_schema.sql` grants) **fails**:
  ```
  TRG_GRANT_CHECK  TRIGGER  line 2 pos 21
  PLS-00201: identifier 'DBMS_FLASHBACK' must be declared
  ```
- **Required grant** (must be a **direct** grant to the schema owner, not via a role, because definer-rights triggers ignore roles):
  ```sql
  GRANT EXECUTE ON SYS.DBMS_FLASHBACK TO <schema_owner>;
  ```

---

## 2. 1M-Row Queue Index Plans and Timings

### Setup

- Two tables populated with **1,000,000 rows** evenly spread across 2 hours (`2026-12-22 10:00:00` .. `12:00:00`, ~8,333 rows/min):
  - `Q_TS`: `CDC_CREATED_AT TIMESTAMP(6) NOT NULL`, B-tree index `IDX_Q_TS_CA (CDC_CREATED_AT)`.
  - `Q_TSTZ`: `CDC_CREATED_AT TIMESTAMP(6) WITH TIME ZONE NOT NULL`, B-tree index `IDX_Q_TSTZ_CA (CDC_CREATED_AT)`.
- Statistics gathered with `DBMS_STATS.GATHER_TABLE_STATS(..., cascade => TRUE)`.
- Plans captured from `V$SQL` with `DBMS_XPLAN.DISPLAY_CURSOR(..., 'ALLSTATS LAST')` and `GATHER_PLAN_STATISTICS`.

### Summary Table

| # | Query | Column Type | Window | Plan Operation | Index-Only? | Buffers | Run 1 ms | Run 2 ms |
|---|---|---|---|---|---:|---:|---:|---:|
| 2.1a | `TRUNC(CDC_CREATED_AT, 'MI')` bucket `COUNT(*)` | `TIMESTAMP(6)` | 2h (100%) | `INDEX FAST FULL SCAN` (`IDX_Q_TS_CA`) | **Yes** | 3,226 | 219.71 | 122.00 |
| 2.1b | `TRUNC(CDC_CREATED_AT, 'MI')` bucket `COUNT(*)` | `TIMESTAMP(6) WITH TZ` | 2h (100%) | `TABLE ACCESS FULL` (`Q_TSTZ`) | **No** | 11,118 | 1,976.24 | 327.34 |
| 2.1c | `TRUNC(SYS_EXTRACT_UTC(CDC_CREATED_AT), 'MI')` | `TIMESTAMP(6) WITH TZ` | 2h (100%) | `TABLE ACCESS FULL` (`Q_TSTZ`) | **No*** | 11,118 | 206.49 | 208.19 |
| 2.1d | `TRUNC(SYS_EXTRACT_UTC(CDC_CREATED_AT), 'MI')` | `TIMESTAMP(6)` | 2h (100%) | `INDEX FAST FULL SCAN` (`IDX_Q_TS_CA`) | **Yes** | 3,226 | — | 420.00 |
| 2.1e | `TO_CHAR(CDC_CREATED_AT, 'YYYY-MM-DD HH24:MI')` | `TIMESTAMP(6)` | 2h (100%) | `INDEX FAST FULL SCAN` (`IDX_Q_TS_CA`) | **Yes** | 3,226 | 288.87 | 259.68 |
| 2.1f | `TRUNC(CDC_CREATED_AT, 'MI')` bucket `COUNT(*)` | `TIMESTAMP(6) WITH TZ` | 15m (12.5%) | `TABLE ACCESS BY INDEX ROWID BATCHED` + `INDEX RANGE SCAN` | **No** | 1,794 | 144.46 | 27.83 |
| 2.1g | `TRUNC(SYS_EXTRACT_UTC(CDC_CREATED_AT), 'MI')` | `TIMESTAMP(6) WITH TZ` | 15m (12.5%) | `INDEX RANGE SCAN` (`IDX_Q_TSTZ_CA`) | **Yes** | 404 | 19.52 | 34.91 |
| 2.1h | `TRUNC(CDC_CREATED_AT, 'MI')` bucket `COUNT(*)` | `TIMESTAMP(6)` | 15m (12.5%) | `INDEX RANGE SCAN` (`IDX_Q_TS_CA`) | **Yes** | 404 | 14.72 | 11.61 |
| 2.2 | `SELECT ROWIDTOCHAR(ROWID)` | `TIMESTAMP(6)` | 1m (8,333 rows) | `INDEX RANGE SCAN` (`IDX_Q_TS_CA`) | **Yes** | 30 | 2.50 | 0.98 |
| 2.2b | `SELECT ROWIDTOCHAR(ROWID)` | `TIMESTAMP(6) WITH TZ` | 1m (8,333 rows) | `INDEX RANGE SCAN` (`IDX_Q_TSTZ_CA`) | **Yes** | 30 | 2.11 | 0.90 |
| 2.3 | `WHERE ROWID IN (CHARTOROWID(:1)..CHARTOROWID(:64))` | `TIMESTAMP(6)` | 64 rows | `INLIST ITERATOR` -> `TABLE ACCESS BY USER ROWID` | N/A (direct) | 2 | 1.10 | 0.06 |
| 2.4a | `SELECT MAX(CDC_CREATED_AT)` | `TIMESTAMP(6)` | all | `INDEX FULL SCAN (MIN/MAX)` (`IDX_Q_TS_CA`) | **Yes** | 3 | 0.48 | 0.02 |
| 2.4b | `SELECT MAX(CDC_CREATED_AT)` | `TIMESTAMP(6) WITH TZ` | all | `TABLE ACCESS FULL` (`Q_TSTZ`) | **No** | 11,118 | 54.61 | 33.54 |
| 2.4c | `SELECT MAX(SYS_EXTRACT_UTC(CDC_CREATED_AT))` | `TIMESTAMP(6) WITH TZ` | all | `INDEX FULL SCAN (MIN/MAX)` (`IDX_Q_TSTZ_CA`) | **Yes** | 3 | 3.80 | 0.02 |
| 2.5 | Fast-path `WHERE CDC_CREATED_AT > :hw AND <= :hi` | `TIMESTAMP(6)` | 1m (8,333 rows) | `TABLE ACCESS BY INDEX ROWID BATCHED` -> `INDEX RANGE SCAN` | No (full row) | 287 | 6.64 | 3.89 |

\* *In 2.1c the 2h window matched 100% of the table; Oracle's hidden virtual column `SYS_NC00010$` backing a `TIMESTAMP WITH TIME ZONE` index is internally nullable, so the optimizer declined `INDEX FAST FULL SCAN` when scanning 100% of rows. Whenever the settle window is a subset of retained queue rows (e.g. 2h out of multi-day retention, simulated by 2.1g at 12.5% selectivity), Oracle chooses **`INDEX RANGE SCAN` with zero table access** (404 buffers).*

### Critical Optimizer Finding for `TIMESTAMP WITH TIME ZONE`

Oracle indexes a `TIMESTAMP WITH TIME ZONE` column via a hidden UTC virtual column (`SYS_NC00010$ = SYS_EXTRACT_UTC(CDC_CREATED_AT)`). The index leaf stores only the UTC timestamp, **not** the original timezone offset. Consequently:

1. **Bucket expression**:
   - `TRUNC(CDC_CREATED_AT, 'MI')` on `TIMESTAMP WITH TIME ZONE` **forces table access** (`TABLE ACCESS BY INDEX ROWID BATCHED`, 1,794 buffers in 2.1f) because Oracle must fetch the row's timezone offset from the table.
   - **`TRUNC(SYS_EXTRACT_UTC(CDC_CREATED_AT), 'MI')`** stays **100% index-only** (`INDEX RANGE SCAN`, 404 buffers in 2.1g) on `TIMESTAMP WITH TIME ZONE`, **and** also works index-only on plain `TIMESTAMP(6)` (2.1d).
   - **Recommendation**:
     - For `TIMESTAMP(6)` columns: `TRUNC(CDC_CREATED_AT, 'MI')` (avoids implicit session-TZ conversion of `SYS_EXTRACT_UTC` on TZ-naive timestamps, fastest at ~122 ms for 1M rows / 11.6 ms for 125k rows).
     - For `TIMESTAMP(6) WITH TIME ZONE` columns: `TRUNC(SYS_EXTRACT_UTC(CDC_CREATED_AT), 'MI')` (stays index-only and produces UTC minute buckets directly).
2. **`MAX(...)` change probe**:
   - `SELECT MAX(CDC_CREATED_AT)` on `TIMESTAMP WITH TIME ZONE` triggers a **`TABLE ACCESS FULL`** (11,118 buffers, 33.5 ms in 2.4b)!
   - `SELECT MAX(SYS_EXTRACT_UTC(CDC_CREATED_AT))` uses **`INDEX FULL SCAN (MIN/MAX)`** (3 buffers, **0.02 ms** in 2.4c — **>1,500x faster**).
   - On `TIMESTAMP(6)`, `SELECT MAX(CDC_CREATED_AT)` directly uses **`INDEX FULL SCAN (MIN/MAX)`** (3 buffers, **0.02 ms** in 2.4a).

### Selected Actual Execution Plans (`DBMS_XPLAN.DISPLAY_CURSOR`)

#### Bucket COUNT — `TIMESTAMP(6)` (2.1h, 15m selective range, index-only)
```
| Id  | Operation          | Name        | Starts | E-Rows | A-Rows |   A-Time   | Buffers |
|   0 | SELECT STATEMENT   |             |      1 |        |     16 |00:00:00.01 |     404 |
|   1 |  HASH GROUP BY     |             |      1 |    124K|     16 |00:00:00.01 |     404 |
|*  2 |   INDEX RANGE SCAN | IDX_Q_TS_CA |      1 |    125K|    125K|00:00:00.01 |     404 |
```

#### Bucket COUNT — `TIMESTAMP(6) WITH TIME ZONE` with `TRUNC(SYS_EXTRACT_UTC(...), 'MI')` (2.1g, index-only)
```
| Id  | Operation          | Name          | Starts | E-Rows | A-Rows |   A-Time   | Buffers |
|   0 | SELECT STATEMENT   |               |      1 |        |     16 |00:00:00.03 |     404 |
|   1 |  HASH GROUP BY     |               |      1 |    125K|     16 |00:00:00.03 |     404 |
|*  2 |   INDEX RANGE SCAN | IDX_Q_TSTZ_CA |      1 |    125K|    125K|00:00:00.01 |     404 |
Predicate: access("Q_TSTZ"."SYS_NC00010$">TIMESTAMP' 2026-12-22 03:00:00' AND <= '03:15:00')
```

#### ROWID list for 1-minute bucket (2.2 / 2.2b, index-only on both types)
```
| Id  | Operation          | Name        | Starts | E-Rows | A-Rows |   A-Time   | Buffers |
|   0 | SELECT STATEMENT   |             |      1 |        |   8333 |00:00:00.01 |      30 |
|*  1 |  FILTER            |             |      1 |        |   8333 |00:00:00.01 |      30 |
|*  2 |   INDEX RANGE SCAN | IDX_Q_TS_CA |      1 |   8334 |   8333 |00:00:00.01 |      30 |
```

#### Backfill fetch by 64 `CHARTOROWID` binds (2.3)
```
| Id  | Operation                   | Name | Starts | E-Rows | A-Rows |   A-Time   | Buffers |
|   0 | SELECT STATEMENT            |      |      1 |        |     64 |00:00:00.01 |       2 |
|   1 |  INLIST ITERATOR            |      |      1 |        |     64 |00:00:00.01 |       2 |
|   2 |   TABLE ACCESS BY USER ROWID| Q_TS |     64 |      1 |     64 |00:00:00.01 |       2 |
```

#### Change probe `MAX(...)` (2.4a `TIMESTAMP(6)` and 2.4c `TIMESTAMP(6) WITH TIME ZONE`)
```
| Id  | Operation                   | Name          | Starts | E-Rows | A-Rows |   A-Time   | Buffers |
|   0 | SELECT STATEMENT            |               |      1 |        |      1 |00:00:00.01 |       3 |
|   1 |  SORT AGGREGATE             |               |      1 |      1 |      1 |00:00:00.01 |       3 |
|   2 |   INDEX FULL SCAN (MIN/MAX) | IDX_Q_TSTZ_CA |      1 |      1 |      1 |00:00:00.01 |       3 |
```

#### Fast-path range read (2.5, 1-minute window, 8,333 rows)
```
| Id  | Operation                            | Name        | Starts | E-Rows | A-Rows |   A-Time   | Buffers |
|   0 | SELECT STATEMENT                     |             |      1 |        |   8333 |00:00:00.01 |     287 |
|*  1 |  FILTER                              |             |      1 |        |   8333 |00:00:00.01 |     287 |
|   2 |   TABLE ACCESS BY INDEX ROWID BATCHED| Q_TS        |      1 |   8334 |   8333 |00:00:00.01 |     287 |
|*  3 |    INDEX RANGE SCAN                  | IDX_Q_TS_CA |      1 |   8334 |   8333 |00:00:00.01 |     113 |
```

---

## 3. Late Commit Check (30 s Delay)

Executed via [03_late_commit.sh](../../dev/spikes/cdc-time-capture/03_late_commit.sh) with two concurrent sessions:

1. **Session A** inserted `ID = 1` (`SESSION_A_LATE`) — trigger fired at `15:46:05.133731` — and held the transaction open for 30 s.
2. **Session B** inserted `ID = 2` (`SESSION_B_FAST`) and committed immediately at `15:46:07.447881`.
3. **Reader Pass 1 (before A committed)**:
   - Visible rows: `ID=2 TAG=SESSION_B_FAST RID=AAATQrAAYAAAAjDAAA TS=2026-12-22 15:46:07.447881`
   - Bucket `2026-12-22 15:46`: **`count = 1`**
4. **Session A** committed at `15:46:35.153773` (30.02 s after trigger fire).
5. **Reader Pass 2 (after A committed)**:
   - Visible rows:
     - `ID=1 TAG=SESSION_A_LATE RID=AAATQrAAYAAAAjFAAA TS=2026-12-22 15:46:05.133731`
     - `ID=2 TAG=SESSION_B_FAST RID=AAATQrAAYAAAAjDAAA TS=2026-12-22 15:46:07.447881`
   - Bucket `2026-12-22 15:46`: **`count = 2`**

**Result**: Confirmed `A.CDC_CREATED_AT < B.CDC_CREATED_AT` (2.31 s older), invisible before commit, visible after commit, causing the minute-bucket `COUNT(*)` to increase from 1 to 2 — validating the bucket-count settlement design.

---

## 4. ROWID Stability and Reuse Check

Executed via [04_rowid_stability.sql](../../dev/spikes/cdc-time-capture/04_rowid_stability.sql):

1. **Round-trip**: `ROWIDTOCHAR(ROWID)` returned `AAATQuAAYAAAAi1AAA` (18-character extended base64 ROWID); `WHERE ROWID = CHARTOROWID(:rid)` returned the exact row (`ID = 1`).
2. **Reuse after DELETE**: Inserted 50 rows, recorded all 50 ROWIDs, executed `DELETE` + `COMMIT`, waited 1 s, and inserted 100 new rows:
   - **50 out of 50 deleted ROWIDs were immediately reused** in the same block(s) with new `ID`s and newer `CDC_CREATED_AT` timestamps (e.g., `AAATQuAAYAAAAi1AAA` reused from `15:46:38.031246` to `ID=1001` at `15:46:39.035974`).
3. **Design implications**:
   - Queue row identity across time MUST be **`(ROWID, CDC_CREATED_AT)`**, never bare `ROWID`.
   - Within `settle_window`, the queue table MUST be strictly append-only (no `DELETE`, `ALTER TABLE ... MOVE`, or `SHRINK SPACE`); purge must only delete partitions/rows strictly older than `min(hw_ts) - settle_window` after reconciliation.

---

## 5. Conclusions and Recommended DDL Templates

### Conclusions

1. Dropping the sequence removes RAC `ORDER` serialization with zero single-instance regression and keeps all 5 reader query families fast and index-driven (bucket `COUNT` ~12–122 ms, 1-min ROWID list ~1 ms, 64-ROWID backfill ~0.06 ms, `MAX` probe ~0.02 ms, 1-min fast-path read ~4 ms).
2. Prefer **local `v_ts TIMESTAMP(6) := SYSTIMESTAMP`** over `DEFAULT SYSTIMESTAMP` so `B` and `U` share an exact timestamp.
3. Use **only-U triggers** on all tables whose PK/UK is immutable — saves ~35–42% UPDATE CPU and ~40% UPDATE redo.
4. Adding optional `CDC_SCN` (`DBMS_FLASHBACK.GET_SYSTEM_CHANGE_NUMBER`) is effectively free on CPU and adds only ~13 bytes/row of redo, but requires a direct `EXECUTE` grant on `SYS.DBMS_FLASHBACK`.
5. **Prefer `TIMESTAMP(6)`** for `CDC_CREATED_AT` when possible (simpler index plans). When `TIMESTAMP(6) WITH TIME ZONE` is used, the Oracle reader **must** wrap `CDC_CREATED_AT` in `SYS_EXTRACT_UTC(...)` for both bucket `TRUNC(...)` and `MAX(...)` to stay index-only.

### Required Grants

- **Source schema owner** (owns business table, queue table, and trigger):
  ```sql
  GRANT CREATE SESSION, CREATE TABLE, CREATE TRIGGER TO <owner>;
  -- Only if using optional CDC_SCN column (must be direct, not via a role):
  GRANT EXECUTE ON SYS.DBMS_FLASHBACK TO <owner>;
  ```
- **DSE reader**:
  ```sql
  GRANT SELECT ON <owner>.<queue_table> TO <reader>;
  ```
  (No `DBMS_FLASHBACK` grant is needed for the reader.)

### Recommended Queue Table DDL

```sql
CREATE TABLE <owner>.<table_name>_CDC (
    -- business columns ...
    CDC_CREATED_AT TIMESTAMP(6) NOT NULL,
    -- optional, for RAC clock-skew immunity:
    -- CDC_SCN     NUMBER(19)   NOT NULL,
    OP_TYPE        CHAR(1)      NOT NULL,
    CONSTRAINT CK_<table_name>_CDC_OP CHECK (OP_TYPE IN ('I', 'B', 'U', 'D'))
)
PARTITION BY RANGE (CDC_CREATED_AT)
INTERVAL (NUMTODSINTERVAL(1, 'DAY')) (
    PARTITION P_INIT VALUES LESS THAN (TIMESTAMP '2026-01-01 00:00:00')
);

-- Local index aligns with daily interval partitions for instant partition-drop purge
CREATE INDEX <owner>.IDX_<table_name>_CDC_TS
    ON <owner>.<table_name>_CDC (CDC_CREATED_AT) LOCAL;
```

### Recommended Trigger Template A: Only-U (PK/UK Immutable — Default)

```sql
CREATE OR REPLACE TRIGGER <owner>.TRG_<table_name>_CDC
AFTER INSERT OR UPDATE OR DELETE ON <owner>.<table_name>
FOR EACH ROW
DECLARE
    v_ts  TIMESTAMP(6) := SYSTIMESTAMP;
    -- optional (requires direct GRANT EXECUTE ON SYS.DBMS_FLASHBACK TO <owner>):
    -- v_scn NUMBER(19) := DBMS_FLASHBACK.GET_SYSTEM_CHANGE_NUMBER;
BEGIN
    IF INSERTING THEN
        INSERT INTO <owner>.<table_name>_CDC (
            /* business cols, */ CDC_CREATED_AT, /* CDC_SCN, */ OP_TYPE
        ) VALUES (
            /* :NEW..., */ v_ts, /* v_scn, */ 'I'
        );
    ELSIF UPDATING THEN
        INSERT INTO <owner>.<table_name>_CDC (
            /* business cols, */ CDC_CREATED_AT, /* CDC_SCN, */ OP_TYPE
        ) VALUES (
            /* :NEW..., */ v_ts, /* v_scn, */ 'U'
        );
    ELSIF DELETING THEN
        INSERT INTO <owner>.<table_name>_CDC (
            /* business cols, */ CDC_CREATED_AT, /* CDC_SCN, */ OP_TYPE
        ) VALUES (
            /* :OLD..., */ v_ts, /* v_scn, */ 'D'
        );
    END IF;
END;
/
```

### Recommended Trigger Template B: B + U (PK/UK May Change on UPDATE)

```sql
CREATE OR REPLACE TRIGGER <owner>.TRG_<table_name>_CDC
AFTER INSERT OR UPDATE OR DELETE ON <owner>.<table_name>
FOR EACH ROW
DECLARE
    v_ts  TIMESTAMP(6) := SYSTIMESTAMP;
    -- optional (requires direct GRANT EXECUTE ON SYS.DBMS_FLASHBACK TO <owner>):
    -- v_scn NUMBER(19) := DBMS_FLASHBACK.GET_SYSTEM_CHANGE_NUMBER;
BEGIN
    IF INSERTING THEN
        INSERT INTO <owner>.<table_name>_CDC (
            /* business cols, */ CDC_CREATED_AT, /* CDC_SCN, */ OP_TYPE
        ) VALUES (
            /* :NEW..., */ v_ts, /* v_scn, */ 'I'
        );
    ELSIF UPDATING THEN
        INSERT INTO <owner>.<table_name>_CDC (
            /* business cols, */ CDC_CREATED_AT, /* CDC_SCN, */ OP_TYPE
        ) VALUES (
            /* :OLD..., */ v_ts, /* v_scn, */ 'B'
        );
        INSERT INTO <owner>.<table_name>_CDC (
            /* business cols, */ CDC_CREATED_AT, /* CDC_SCN, */ OP_TYPE
        ) VALUES (
            /* :NEW..., */ v_ts, /* v_scn, */ 'U'
        );
    ELSIF DELETING THEN
        INSERT INTO <owner>.<table_name>_CDC (
            /* business cols, */ CDC_CREATED_AT, /* CDC_SCN, */ OP_TYPE
        ) VALUES (
            /* :OLD..., */ v_ts, /* v_scn, */ 'D'
        );
    END IF;
END;
/
```
