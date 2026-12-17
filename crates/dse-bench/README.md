# dse-bench

Small benches for the two ends of the pipeline. `--mode read` (the default) is the throughput
bench below; `--mode many-tables` and `--mode cdc-probe` are the CDC benches described in
[CDC modes](#cdc-modes).

The read bench covers:

- **Oracle read**: `dse-source-oracle` readers producing Arrow batches. One reader over the
  whole table, then N readers (default 1, 2, 4) pulling ROWID chunks planned by the chunk
  planner (`SampleBlock`, oversplit 4–8 × readers). Reports rows/s and MB/s of Arrow data
  (bytes the batches actually reference).
- **Doris Stream Load**: `dse-sink-doris`'s public API as it is today (`DorisEncoder` +
  `Doris::load`, `LoadMode::Off`), per format (CSV, CSV + zstd, JSON lines) and per number of
  concurrent loads (default 1 and 4). Encoding time is reported on its own row. MB/s is the
  size of the request bodies.

The bench creates a throwaway table `DSE_BENCH_<random>` in the given Oracle owner schema
(about 150 bytes per row, MES-like columns: NUMBER, VARCHAR2, CHAR, DATE, TIMESTAMP) and a
throwaway Doris database `dse_it_bench_<random>`, and drops both at the end (`--keep` keeps
them). The default run is 200,000 rows (about 36 MB of Arrow data); more than 5,000,000 rows
needs `--allow-large`.

## Running

Oracle needs the Instant Client, so on macOS run inside the Linux test container. The easiest
path creates random `DSE_IT_*` Oracle users in the running `oracle` container, runs the bench
as an integration test and drops the users:

```sh
DSE_DORIS_MYSQL_HOST=doris-fe DSE_DORIS_MYSQL_PORT=9030 DSE_DORIS_USER=root DSE_DORIS_PASSWORD= \
DSE_IT_BENCH_ROWS=200000 \
crates/dse-source-oracle/it/with-oracle-users.sh \
  dev/it/run-oracle-it.sh dse-bench -- --release --test bench_it -- --nocapture
```

The binary takes the same settings as flags or environment variables
(`DSE_ORACLE_DSN`, `DSE_ORACLE_OWNER`, `DSE_ORACLE_OWNER_PASSWORD`, `DSE_ORACLE_USER`,
`DSE_ORACLE_PASSWORD`, `DSE_ORACLE_TIMEZONE`, `DSE_DORIS_MYSQL_HOST`, `DSE_DORIS_MYSQL_PORT`,
`DSE_DORIS_USER`, `DSE_DORIS_PASSWORD`):

```sh
dse-bench --rows 1000000 --readers 1,4,8 --load-concurrency 1,4,8 --formats csv,csv-zstd
dse-bench --help
```

Doris backends are discovered with `SHOW BACKENDS` and reached at the advertised host and HTTP
port, so run the bench on a host that can reach the BEs directly (inside the Docker network
locally).

## Sample result (local, 2026-12-18)

Oracle Free 23 and Doris 4.1.5 (1 FE, 1 BE) from test_doris_pipeline in Colima on an Apple
silicon laptop; bench in the `ora2doris-dev` container, `--release`, 200,000 rows. Treat the
numbers as a smoke test of the code paths, not as capacity figures: everything shares one VM.

| stage | detail | parallel | rows | MB | seconds | rows/s | MB/s |
|---|---|---:|---:|---:|---:|---:|---:|
| oracle setup | generate DSE_BENCH_55BCC6848C | 1 | 200000 | 0.0 | 5.76 | 34734 | 0.0 |
| oracle read | whole table, 1 split | 1 | 200000 | 36.2 | 0.24 | 829650 | 150.3 |
| oracle read | ROWID chunks: 6 splits (plan 0.05s) | 1 | 200000 | 36.2 | 0.29 | 691399 | 125.3 |
| oracle read | ROWID chunks: 12 splits (plan 0.05s) | 2 | 200000 | 36.2 | 0.20 | 1003399 | 181.8 |
| oracle read | ROWID chunks: 24 splits (plan 0.05s) | 4 | 200000 | 36.2 | 0.17 | 1167767 | 211.6 |
| encode | csv | 1 | 200000 | 39.2 | 0.32 | 625258 | 122.5 |
| doris stream load | csv, 25000 rows/request | 1 | 200000 | 39.2 | 0.47 | 426014 | 83.5 |
| doris stream load | csv, 25000 rows/request | 4 | 200000 | 39.2 | 0.13 | 1512371 | 296.3 |
| encode | csv+zstd | 1 | 200000 | 19.5 | 0.37 | 533985 | 52.2 |
| doris stream load | csv+zstd, 25000 rows/request | 1 | 200000 | 19.5 | 0.41 | 484581 | 47.3 |
| doris stream load | csv+zstd, 25000 rows/request | 4 | 200000 | 19.5 | 0.12 | 1623343 | 158.6 |
| encode | json lines | 1 | 200000 | 57.8 | 0.07 | 2866521 | 828.8 |
| doris stream load | json lines, 25000 rows/request | 1 | 200000 | 57.8 | 0.51 | 390426 | 112.9 |
| doris stream load | json lines, 25000 rows/request | 4 | 200000 | 57.8 | 0.22 | 892278 | 258.0 |

At this size the table sits in the Oracle buffer cache and every run is well under a second,
so the read rows mostly measure fetch, conversion and Arrow building, not disk.

## CDC modes

Both modes create their own tables in the Oracle owner schema with a random prefix
(`B<6 hex>T0000` source tables, `B<6 hex>C0000` CDC tables). Each CDC table has a `SERIAL_ID`
sequence (`ORDER`), `OP_TYPE`, and `CDC_CREATED_AT` stored as UTC by an after-row trigger
(I, B + U, D; the before and after images of an update share one serial id). Everything is
dropped at the end, including on errors (`--keep` keeps it). Tables are capped at 5,000.

### many-tables

N small CDC tables (default 50) and a mixed insert / update / delete workload (default
50 / 35 / 15, 100 operations per second in total over 4 writer connections for 30 seconds)
from a seeded Rust generator; each operation is its own commit. While writers run, the bench
does what the engine will do:

1. probe all tables with `change_probe` (grouped `UNION ALL MAX(SERIAL_ID)`) every poll interval;
2. for each table that moved, pull new rows with `read_cdc_after_hw` plus `read_cdc_holes`
   (at most `--pollers` tables at a time) and track the high watermark and holes with
   `dse_core::cdc_holes::Tracker`;
3. write the pulled batch to a Doris log table (`dse_it_bench_<random>.l0000`, CSV Stream
   Load), renaming the CDC metadata columns to the configured physical names
   (`--meta-name serial_id=chg_serial`, repeatable).

After the workload it drains until every table's high watermark reaches the Oracle maximum with
no open holes, then checks that rows pulled equal rows in each CDC table. Lag is measured from
`CDC_CREATED_AT` (the commit-time trigger timestamp) to when the rows were pulled ("pull") and
to when Doris acknowledged the load ("log"); the report has p50 / p95 / p99 for all tables and
the worst tables by log p99. `--no-doris` measures pull lag only.

```sh
DSE_IT_REQUIRED=1 DSE_DORIS_MYSQL_HOST=doris-fe DSE_DORIS_MYSQL_PORT=9030 DSE_DORIS_USER=root \
DSE_DORIS_PASSWORD= DSE_IT_BENCH_TABLES=50 DSE_IT_BENCH_SECS=30 DSE_IT_BENCH_OPS=100 \
crates/dse-source-oracle/it/with-oracle-users.sh \
  dev/it/run-oracle-it.sh dse-bench -- --release --test bench_it -- --nocapture many_tables

dse-bench --mode many-tables --tables 50 --duration-secs 30 --ops-per-sec 100 \
  --writers 4 --mix 50,35,15 --pollers 8 --poll-ms 1000
```

The default run takes under a minute and a few MB. Sample (same local setup as above,
50 tables, 30 s, 100 ops/s, 8 pollers, 1 s poll; lag in ms):

| metric | value |
|---|---:|
| setup seconds | 2.8 |
| operations I / U / D | 1650 / 946 / 428 |
| CDC rows = rows written to Doris log | 3970 |
| probe rounds | 33 |

| scope | changes | pulls | pull p50 | pull p95 | pull p99 | log p50 | log p95 | log p99 |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| all tables | 3970 | 1023 | 632 | 3036 | 3806 | 722 | 3113 | 3954 |

With 10 tables (same rates, 0.5 s poll) p50 / p99 log lag was 299 / 588 ms. At 50 tables most
of the lag is queueing: each changed table costs one pull plus one Stream Load per round, and
8 pollers against one Doris BE fall behind the 1 s poll. That is the signal to batch several
tables per load (or group commit) before scaling to thousands of tables.

### cdc-probe

Creates `max(--probe-counts)` CDC tables with one change each and times `change_probe` over the
first N tables for each `--probe-counts` × `--probe-groups` pair (`--probe-repeats` calls each;
a group larger than N is clamped). Each probe call opens a connection, so a `connect only` row
gives that part alone.

```sh
DSE_IT_REQUIRED=1 DSE_IT_PROBE_COUNTS=10,50,200 DSE_IT_PROBE_GROUPS=50,200 \
crates/dse-source-oracle/it/with-oracle-users.sh \
  dev/it/run-oracle-it.sh dse-bench -- --release --test bench_it -- --nocapture cdc_probe

dse-bench --mode cdc-probe --probe-counts 10,50,200 --probe-groups 50,200 --probe-repeats 20
```

Sample (local, 5 repeats):

| tables | group size | queries | p50 ms | p95 ms | max ms | p50 ms per table |
|---:|---:|---:|---:|---:|---:|---:|
| connect only | - | 0 | 20.1 | 37.9 | 37.9 | - |
| 10 | 10 | 1 | 15.3 | 27.5 | 27.5 | 1.53 |
| 50 | 50 | 1 | 15.5 | 47.3 | 47.3 | 0.31 |
| 200 | 50 | 4 | 20.8 | 117.7 | 117.7 | 0.10 |
| 200 | 200 | 1 | 18.6 | 62.5 | 62.5 | 0.09 |

Up to 200 tables the probe is dominated by the connection; the `MAX(SERIAL_ID)` lookups (index
min/max scans on the global `SERIAL_ID` index) add little. Re-run with
`--probe-counts 500,1000,3000 --probe-groups 50,200,500` on a staging database to size the
probe interval and group for 3,000 tables.

## Scaling toward the 3,000-table target

The target is about 3,000 tables across MFGA / MFGB / MES. The single-table bench answers
"how fast is one reader / one load"; the questions for 3,000 tables are different. Grow it in
this order, and keep each step's data well under the host's memory:

1. **Bigger single table, cold cache.** `--rows 5000000 --allow-large` (~750 MB in Oracle,
   similar in Arrow; the single-reader pass keeps every batch in memory for the Doris stage, so
   give the container 3 GB or more, or pass `--no-doris`). Flush or restart nothing on shared
   databases; instead read a table larger than the buffer cache so reads hit disk.
2. **Reader scaling curve.** `--readers 1,2,4,8,16` on the bigger table. Expect a knee where
   Oracle CPU or I/O saturates; that knee is the per-source reader budget for the
   `ConcurrencyLimiter`. Repeat with `--fetch-array-size 1000,5000,20000` style runs (one value
   per run) to pick the default.
3. **Many CDC tables.** `--mode many-tables --tables 300`, then 1,000 and 3,000 (raise
   `--writers` for DDL parallelism; 3,000 tables is 6,000 tables plus 3,000 sequences and
   triggers, so use a staging database, not the shared one). Watch log p99 against the poll
   interval, and raise `--pollers` until Oracle sessions or Doris load rate become the limit.
   Still missing: a snapshot-read version with a long-tail table size mix, which measures
   connection setup, dictionary queries (`table_metadata`, `plan_chunks`) and per-load overhead.
4. **CDC polling cost.** `--mode cdc-probe` with counts up to 3,000 and groups of 50–500 to
   size the probe interval and group.
5. **Doris side.** Load concurrency `--load-concurrency 1,4,8,16` and request size
   `--load-rows 10000,50000,200000` against a multi-BE cluster (`dev/` profile `multi-be`), then
   watch FE transaction rate and BE compaction (`SHOW PROC '/transactions'`, tablet version
   counts). At 3,000 tables the limits are publish rate and version count per tablet, so also
   try group commit (`LoadMode::Sync`) once the engine uses it.
6. **Run on production-like hosts.** Laptop numbers only check that the code paths work. For
   sizing, run the binary in a pod in the target Kubernetes cluster against a staging copy of
   MFGA / MES and a staging Doris, with the same flags, and keep the markdown tables in
   `docs/` for comparison across runs.
