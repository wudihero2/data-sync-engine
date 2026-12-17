# dse-bench

Small throughput bench for the two ends of the pipeline:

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
3. **Many tables at once (not built yet).** Add a mode that creates K tables (for example 50,
   100, 300 small tables with a long-tail size mix: most under 100k rows, a few over 10M) and
   runs them through a shared reader pool. This measures what dominates at 3,000 tables:
   connection setup, dictionary queries (`table_metadata`, `plan_chunks`), and per-load
   overhead, not raw row throughput. Record time per table and requests per second to the FE.
4. **CDC polling cost.** The change probe (`OracleClient::change_probe`, grouped `UNION ALL`
   of `MAX(SERIAL_ID)`) should be benched with 3,000 CDC tables in groups of 50–200 to size the
   probe interval; add this next to the read bench once K-table setup exists.
5. **Doris side.** Load concurrency `--load-concurrency 1,4,8,16` and request size
   `--load-rows 10000,50000,200000` against a multi-BE cluster (`dev/` profile `multi-be`), then
   watch FE transaction rate and BE compaction (`SHOW PROC '/transactions'`, tablet version
   counts). At 3,000 tables the limits are publish rate and version count per tablet, so also
   try group commit (`LoadMode::Sync`) once the engine uses it.
6. **Run on production-like hosts.** Laptop numbers only check that the code paths work. For
   sizing, run the binary in a pod in the target Kubernetes cluster against a staging copy of
   MFGA / MES and a staging Doris, with the same flags, and keep the markdown tables in
   `docs/` for comparison across runs.
