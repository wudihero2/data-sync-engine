# Oracle load baseline (2026-12-25)

`docs/bench/oracle-load-baseline.json` is the reference for `scripts/oracle-load-diff.py` and for `scripts/it.sh --oracle-profile` (see [testing](../testing.md), "Oracle load profile and baseline diff"). It combines two runs each of `oracle-source`, `oracle-reconcile`, `oracle-dq` and `pipeline-time` (`DSE_IT_SHORT=1`, standard fixture data, Oracle 23ai Free in Colima). The branch is `ora-load`, which adds session tagging (`MODULE 'dse'`, `ACTION <job kind>`, `CLIENT_IDENTIFIER <worker id>`).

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

**Statement** (`sql:917b1980ba6bd5ac`, `build_time_cdc_bucket_count_query` in `dse-source-oracle` `sql.rs`, called once per `sweep_interval` (60 s) per time-capture table through `time_bucket_counts`):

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

**Proposed fix (not applied; product SQL unchanged pending review).** Give the settle query a fixed access path: `SELECT /*+ INDEX_RS_ASC(q ("CDC_CREATED_AT")) */ … FROM "<owner>"."<queue>" q WHERE …` (the column-list form needs no index name). Measured above, the hint gave 14 to 15.7 gets/exec on the 2 h window in every statistics state, against 16.7 to 46.3 for the default plan. Over a window covering the whole table it gave 482 against 488 for the fast full scan, so a range scan never costs more gets than the fast full scan. For `TIMESTAMP WITH TIME ZONE` columns the predicate is on `SYS_EXTRACT_UTC(col)`, so the hint has to be `INDEX_RS_ASC(q)` (any range scan) or name the function-based index; that variant is not measured yet. The text changes once per table (one hard parse), and the literal-variation check is unaffected. A statistics precondition does not help: with every statistics state the plan still follows the binds peeked at hard parse. `build_time_cdc_rowid_list_query` and `build_time_cdc_range_query` share the predicate and are run with narrow fast-path windows (`max_span` 5 min); a hard parse during a wide catch-up has the reverse risk and needs the same review.

The diff tool keeps flagging this flip. It is not only a tiny-table effect, so treating the fast full scan as a known alternative would hide a real production risk.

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

