# Oracle snapshot planning and streaming reads, 19 December 2026

Both plans returned **10,000,000 rows**. Exact NTILE produced eight nearly equal ranges. The sampled fallback planned faster and had higher sequential read throughput in this single comparison, with much more variation in split size.

| Planner | Planning | Splits | Min rows | Mean rows | Max rows | CV | Read time | Read rows/s |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| Index fast full scan + NTILE | 9.270 s | 8 | 1,249,999 | 1,250,000 | 1,250,001 | 0.00004% | 71.769 s | 139,336 |
| SAMPLE BLOCK fallback | 5.137 s | 48 | 128,475 | 208,333 | 356,914 | 24.56% | 50.031 s | 199,876 |

CV is the population standard deviation divided by the mean. The exact plan requested eight ranges. The fallback uses the default six ranges per requested reader to spread skew. Its largest split held 2.78 times as many rows as its smallest.

## Method and limits

The release integration test seeded one Oracle table with 20 columns and a composite primary key on `(LOT_ID, SEQ_NO)`. Setup took 98 s and the table segment occupied 1,857 MiB. The test called each planner directly so an exact planning failure would fail the test. Planning includes metadata lookup. A single reader streamed each split in sequence, counting Arrow rows and dropping each batch. Read time includes reader setup and guard checks. It excludes planning, encoding and Doris writes.

Exact ran first, followed by sampled on the same table without resetting caches. The order and host activity may have affected the timings. The row totals check coverage by count only. They cannot rule out offsetting duplicates and omissions. Keep the exact default for predictable split sizes and the sampled fallback for planning failures. Recheck parallel throughput and data checksums in the company environment before drawing conclusions about end-to-end performance.

Earlier full DataInit attempts at eight and two concurrent writers stopped at the 1,536 MiB VM memory guard with 1,371 and 1,502 MiB available respectively. Neither completed verification. The reduced comparison passed in 237.17 s on Colima with 8 CPUs and 12 GiB RAM. Minimum free host disk was 14.27 GiB. The runner cleaned up its Oracle users.

## Reproduce

Use the existing systest services and runner. The wrapper still checks Doris, PG and S3 health. Read-only mode seeds a temporary Oracle table and skips Doris database creation and loading.

```sh
CARGO_BUILD_JOBS=2 DSE_IT_BUILD_JOBS=2 DSE_IT_DATAINIT_READ_ONLY=1 \
  DSE_SCALE_DORIS_BE_LIMIT_MIB=5120 DSE_BENCH_MIN_DISK_GIB=12.25 \
  scripts/systest.sh --datainit --rows 10000000 --splits 8 --report /tmp/dse-plan-read.md
```
