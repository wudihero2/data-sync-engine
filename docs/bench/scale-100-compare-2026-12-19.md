# CDC flush comparison, 50 tables, 2026-12-19

**Both runs caught up on all 50 tables.** The original adaptive policy cut mean Doris visibility wait from 5.67 s to 2.90 s, but post-failover p95 lag rose from 19.34 s to 36.78 s. Overall p95 rose by 12.68 s. The adaptive run also achieved a lower write rate. With one run per setting and different achieved loads, these measurements cannot isolate the effect of pacing alone.

For a latency-sensitive deployment, use fixed flushing (`DSE_PIPELINE_ADAPTIVE_FLUSH=false`) until the revised policy has been measured on representative infrastructure. The code still defaults to adaptive flushing. Keep the 2PC bound and independent lease renewal in both modes. Size production concurrency on the company cluster using the [FE connection budget](../deploy.md#7-效能與併發調校環境變數). This local test held the Doris cap constant.

## Method

The [local test decision](../open-questions.md) reduced the comparison to 50 tables and two runs. A superseded 100-table run was stopped through the harness stop file and excluded. Both measured runs used the worker code from `ed6068b` and a harness compile fix that saves the sample-presence flag before dropping the lag lock. Fixed ran first (`68ecb_16`), then adaptive (`6905b_16`). Colima had 12 GiB and eight CPUs, one Doris BE had a 5 GiB budget, and each test runner had a 2 GiB limit. Worker poll and baseline batch waits were 5 s and 1 s. Both runs used three workers and a per-worker Doris cap of 16. Neither memory guard tripped.

Run each mode separately with no other live suite or host build active. Set `mode=false` for fixed and `mode=true` for adaptive. Reproducing the original adaptive numbers requires the pre-fix policy described below.

```sh
CARGO_BUILD_JOBS=2 DSE_IT_BUILD_JOBS=2 DSE_IT_CONTAINER_MEMORY=2g \
DSE_SCALE_DORIS_BE_LIMIT_MIB=5120 DSE_IT_SCALE_DORIS_CAP=16 \
DSE_IT_SCALE_ADAPTIVE_FLUSH="$mode" scripts/systest.sh --scale --tables 50 \
  --duration 300 --workers 3 --kill-at 150 --rate 200 --report "/tmp/scale-50-$mode.md"
```

## Workload and convergence

| Measure | Fixed | Adaptive |
| --- | ---: | ---: |
| Actual duration | 301.7 s | 301.9 s |
| Committed writes | 35,133 | 28,658 |
| Write errors | 0 | 0 |
| Achieved rows/s, target 200 | 116.4 | 94.9 |
| Killed worker's tables reclaimed | 16/16 in 31.0 s | 18/18 in 27.5 s |
| Final probe convergence | 50/50 | 50/50 |
| BE mean RSS | 2,979.1 MiB | 3,132.8 MiB |
| BE peak RSS | 3,177.5 MiB (62.1%) | 3,228.7 MiB (63.1%) |
| Minimum VM available memory | 2,342 MiB | 2,203 MiB |

The harness killed worker 1 at 151 s in both runs. The post-failover window began at 212 s for fixed and 209 s for adaptive. Lag samples are observed Oracle commits reaching Doris `raw_v`, grouped by the window when visibility was observed. Final convergence checks each table's highest visible probe sequence against its final target. It does not verify every row. The archived worker logs were empty, so they cannot establish lease-loss counts.

## End-to-end lag

| Window | Mode | Samples | p50 | p95 | p99 |
| --- | --- | ---: | ---: | ---: | ---: |
| Pre-kill steady state (3 workers) | Fixed | 8965 | 13.89 s | 19.92 s | 23.97 s |
| Pre-kill steady state (3 workers) | Adaptive | 9630 | 11.98 s | 23.87 s | 29.22 s |
| Failover window (killed worker's tables) | Fixed | 1281 | 21.38 s | 49.33 s | 53.63 s |
| Failover window (killed worker's tables) | Adaptive | 852 | 33.44 s | 49.96 s | 62.67 s |
| Failover window (surviving workers' tables) | Fixed | 2707 | 11.24 s | 16.55 s | 17.87 s |
| Failover window (surviving workers' tables) | Adaptive | 1607 | 9.82 s | 20.67 s | 24.24 s |
| Post-failover steady state (2 workers) | Fixed | 5512 | 14.51 s | 19.34 s | 20.54 s |
| Post-failover steady state (2 workers) | Adaptive | 3206 | 20.99 s | 36.78 s | 41.75 s |
| Overall | Fixed | 18465 | 13.82 s | 21.10 s | 43.23 s |
| Overall | Adaptive | 15295 | 13.64 s | 33.78 s | 44.01 s |

## Worker stage timings

Cumulative stage measurements include startup. Each worker contributes its last successful scrape. Operations overlap across tables, so cumulative seconds can exceed elapsed time. Gate wait includes multiple acquisition sites.

| Stage | Fixed count | Fixed total s | Fixed mean s | Adaptive count | Adaptive total s | Adaptive mean s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| `oracle_permit_wait` | 3306 | 17.284 | 0.005228 | 5140 | 13.990 | 0.002722 |
| `oracle_read` | 3306 | 133.681 | 0.040436 | 5137 | 150.705 | 0.029337 |
| `doris_gate_wait` | 4652 | 1908.479 | 0.410249 | 2842 | 424.687 | 0.149433 |
| `stream_load` | 1564 | 868.858 | 0.555536 | 950 | 742.206 | 0.781269 |
| `commit_2pc` | 1563 | 483.377 | 0.309263 | 950 | 418.177 | 0.440186 |
| `wait_visible` | 1520 | 8614.472 | 5.667416 | 941 | 2728.973 | 2.900078 |
| `apply_sql` | 1514 | 1671.457 | 1.104001 | 936 | 1519.170 | 1.623045 |
| `checkpoint_write` | 786 | 131.756 | 0.167629 | 887 | 218.138 | 0.245928 |
| `control_read` | 1804 | 24.590 | 0.013631 | 2727 | 37.863 | 0.013885 |

## Backoff correction after measurement

The measured policy waited up to 15 s **after** publication, then could sleep for a full 5 s source poll while rows were buffered. At the adaptive run's mean visibility of 2.90 s, the old formula would request 9.6 s of extra waiting if the moving average equalled that mean. This is an illustration, not a measured per-table delay.

The revised policy measures from the start of the previous batch, counting time spent loading, committing and waiting for visibility. Above a 500 ms moving average it uses one smoothed visibility interval capped at 2 s, subject to the configured baseline. Buffered rows wake the loop at the earlier of the next poll or the remaining flush deadline. Row and byte limits still trigger immediate flushing.

A manual-clock regression reproduced the redundant wait and passed after the change. All 62 library and 16 pipeline integration tests passed. The two-run comparison ended before the correction, so its live latency impact remains unmeasured.
