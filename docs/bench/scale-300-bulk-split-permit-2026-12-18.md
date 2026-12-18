# DSE Scale Test Report (300 CDC Tables)

## Run Configuration & Lifecycle

| Metric | Value |
| --- | --- |
| Tables | 300 CDC tables (1 Oracle schema) |
| Workers | 3 `dse-worker` processes (1 killed via `SIGKILL` at 300s) |
| Target / Achieved Workload | 200 rows/s target / 200.0 rows/s achieved (115473 commits, 0 errors) |
| Workload Duration | 577.4 s (configured 600 s) |
| Memory Guard | doris-be memory 5745 MiB (80.1% of 7168 MiB limit, docker 36.0%) >= 80% |
| Oracle DDL + Seed Time | 2.6 s |
| `dse config import` Time | 6.2 s |
| `dse tables bootstrap` Time | 16.4 s (300/300 ok, 0 err) |
| Stream Startup (active leases) | 59.1 s (300/300 active; {"scale-worker-1": 128, "scale-worker-2": 100, "scale-worker-3": 72}) |
| Failover Lease Takeover (`scale-worker-1`) | 41.2 s (128 victim tables; post={"scale-worker-2": 156, "scale-worker-3": 136}) |
| Sampled Final Convergence (`raw_v`) | 0/0 sampled tables caught up |

## End-to-End Lag (Oracle Commit -> Doris `raw_v` Visible)

| Window | Samples | p50 | p95 | p99 | Max | Mean |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Overall | 61533 | 16.82 s | 48.53 s | 95.68 s | 175.28 s | 20.41 s |
| Pre-kill steady state (3 workers) | 30945 | 16.54 s | 31.85 s | 56.17 s | 118.13 s | 18.27 s |
| Failover window (killed worker's tables) | 2182 | 38.92 s | 81.56 s | 110.92 s | 139.43 s | 41.57 s |
| Failover window (surviving workers' tables) | 3986 | 12.91 s | 28.10 s | 32.93 s | 36.00 s | 14.15 s |
| Post-failover steady state (2 workers) | 24420 | 17.32 s | 66.18 s | 109.13 s | 175.28 s | 22.25 s |

## Worker & Server Process Resources (`/proc`)

| Process | Avg CPU% | Peak CPU% | Avg RSS (MiB) | Peak RSS (MiB) |
| --- | ---: | ---: | ---: | ---: |
| dse-server | 0.1% | 1.9% | 89.7 | 89.9 |
| scale-worker-1 | 12.1% | 35.4% | 163.4 | 185.1 |
| scale-worker-2 | 14.1% | 35.4% | 170.9 | 189.2 |
| scale-worker-3 | 14.5% | 49.2% | 161.1 | 189.3 |

## Container Memory & VM Headroom (`docker stats`)

| Container | Samples | Avg RSS (MiB) | Peak RSS (MiB) | Eff Limit (MiB) | Peak Eff Mem% | Peak CPU% |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| doris-be | 153 | 5153.5 | 5766.1 | 7168 | 80.4% | 306.7% |
| doris-fe | 153 | 3157.3 | 3171.3 | 4608 | 68.8% | 331.7% |
| dse-postgres | 153 | 160.2 | 203.6 | 384 | 53.0% | 17.6% |
| oracle | 153 | 2599.8 | 3109.9 | 15954 | 19.5% | 291.7% |

Linux Docker VM memory: total **15958 MiB**, minimum `MemAvailable` observed **3950 MiB**.

## PostgreSQL Coordination QPS (`pg_stat_database` & `pg_stat_user_tables`)

| Scope | Metric | Rate |
| --- | --- | ---: |
| Database (whole workload) | Transactions/s (TPS) | 149.2 tx/s |
| Database (pre-kill) | Transactions/s (TPS) | 150.3 tx/s |
| Database (whole workload) | Tuple writes/s | 120.0 rows/s |
| `dse_api_token` | scans/s / writes/s | 0.1 / 0.0 |
| `dse_checkpoint` | scans/s / writes/s | 10.9 / 9.1 |
| `dse_config` | scans/s / writes/s | 44.2 / 9.2 |
| `dse_config_version` | scans/s / writes/s | 9.2 / 9.2 |
| `dse_lease` | scans/s / writes/s | 227.3 / 91.4 |
| `dse_scope` | scans/s / writes/s | 34.9 / 0.3 |
| `dse_work` | scans/s / writes/s | 1.3 / 0.0 |
| `dse_worker` | scans/s / writes/s | 0.9 / 0.5 |

## Stage timing summary

| Stage | Observations | Total seconds | Mean seconds |
| --- | ---: | ---: | ---: |
| apply_sql | 10166 | 3091.973 | 0.304148 |
| checkpoint_write | 5712 | 30.124 | 0.005274 |
| commit_2pc | 10227 | 441.855 | 0.043205 |
| control_read | 13673 | 32.706 | 0.002392 |
| doris_gate_wait | 20393 | 87.806 | 0.004306 |
| oracle_permit_wait | 22926 | 159674.113 | 6.964761 |
| oracle_read | 22914 | 6052.499 | 0.264140 |
| stream_load | 10227 | 1521.179 | 0.148741 |
| wait_visible | 10227 | 1724.671 | 0.168639 |

## Stage timing snapshots

Cumulative per-process Prometheus histograms; killed workers retain their last successful scrape.

```text
# http://127.0.0.1:37061/metrics
dse_stage_seconds_bucket{stage="oracle_permit_wait",le="0.001"} 16
dse_stage_seconds_bucket{stage="oracle_permit_wait",le="0.01"} 17
dse_stage_seconds_bucket{stage="oracle_permit_wait",le="0.1"} 28
dse_stage_seconds_bucket{stage="oracle_permit_wait",le="0.5"} 64
dse_stage_seconds_bucket{stage="oracle_permit_wait",le="1"} 65
dse_stage_seconds_bucket{stage="oracle_permit_wait",le="5"} 669
dse_stage_seconds_bucket{stage="oracle_permit_wait",le="30"} 8895
dse_stage_seconds_bucket{stage="oracle_permit_wait",le="60"} 8895
dse_stage_seconds_bucket{stage="oracle_permit_wait",le="+Inf"} 8895
dse_stage_seconds_count{stage="oracle_permit_wait"} 8895
dse_stage_seconds_sum{stage="oracle_permit_wait"} 68767.743544
dse_stage_seconds_bucket{stage="oracle_read",le="0.001"} 0
dse_stage_seconds_bucket{stage="oracle_read",le="0.01"} 0
dse_stage_seconds_bucket{stage="oracle_read",le="0.1"} 7118
dse_stage_seconds_bucket{stage="oracle_read",le="0.5"} 8130
dse_stage_seconds_bucket{stage="oracle_read",le="1"} 8130
dse_stage_seconds_bucket{stage="oracle_read",le="5"} 8869
dse_stage_seconds_bucket{stage="oracle_read",le="30"} 8891
dse_stage_seconds_bucket{stage="oracle_read",le="60"} 8891
dse_stage_seconds_bucket{stage="oracle_read",le="+Inf"} 8891
dse_stage_seconds_count{stage="oracle_read"} 8891
dse_stage_seconds_sum{stage="oracle_read"} 2377.346107
dse_stage_seconds_bucket{stage="doris_gate_wait",le="0.001"} 3973
dse_stage_seconds_bucket{stage="doris_gate_wait",le="0.01"} 7001
dse_stage_seconds_bucket{stage="doris_gate_wait",le="0.1"} 7949
dse_stage_seconds_bucket{stage="doris_gate_wait",le="0.5"} 7949
dse_stage_seconds_bucket{stage="doris_gate_wait",le="1"} 7949
dse_stage_seconds_bucket{stage="doris_gate_wait",le="5"} 7949
dse_stage_seconds_bucket{stage="doris_gate_wait",le="30"} 7949
dse_stage_seconds_bucket{stage="doris_gate_wait",le="60"} 7949
dse_stage_seconds_bucket{stage="doris_gate_wait",le="+Inf"} 7949
dse_stage_seconds_count{stage="doris_gate_wait"} 7949
dse_stage_seconds_sum{stage="doris_gate_wait"} 34.112143
dse_stage_seconds_bucket{stage="stream_load",le="0.001"} 0
dse_stage_seconds_bucket{stage="stream_load",le="0.01"} 3
dse_stage_seconds_bucket{stage="stream_load",le="0.1"} 1672
dse_stage_seconds_bucket{stage="stream_load",le="0.5"} 3945
dse_stage_seconds_bucket{stage="stream_load",le="1"} 3986
dse_stage_seconds_bucket{stage="stream_load",le="5"} 3986
dse_stage_seconds_bucket{stage="stream_load",le="30"} 3986
dse_stage_seconds_bucket{stage="stream_load",le="60"} 3986
dse_stage_seconds_bucket{stage="stream_load",le="+Inf"} 3986
dse_stage_seconds_count{stage="stream_load"} 3986
dse_stage_seconds_sum{stage="stream_load"} 575.161494
dse_stage_seconds_bucket{stage="commit_2pc",le="0.001"} 0
dse_stage_seconds_bucket{stage="commit_2pc",le="0.01"} 1042
dse_stage_seconds_bucket{stage="commit_2pc",le="0.1"} 3608
dse_stage_seconds_bucket{stage="commit_2pc",le="0.5"} 3986
dse_stage_seconds_bucket{stage="commit_2pc",le="1"} 3986
dse_stage_seconds_bucket{stage="commit_2pc",le="5"} 3986
dse_stage_seconds_bucket{stage="commit_2pc",le="30"} 3986
dse_stage_seconds_bucket{stage="commit_2pc",le="60"} 3986
dse_stage_seconds_bucket{stage="commit_2pc",le="+Inf"} 3986
dse_stage_seconds_count{stage="commit_2pc"} 3986
dse_stage_seconds_sum{stage="commit_2pc"} 166.091596
dse_stage_seconds_bucket{stage="wait_visible",le="0.001"} 3
dse_stage_seconds_bucket{stage="wait_visible",le="0.01"} 34
dse_stage_seconds_bucket{stage="wait_visible",le="0.1"} 1776
dse_stage_seconds_bucket{stage="wait_visible",le="0.5"} 3873
dse_stage_seconds_bucket{stage="wait_visible",le="1"} 3986
dse_stage_seconds_bucket{stage="wait_visible",le="5"} 3986
dse_stage_seconds_bucket{stage="wait_visible",le="30"} 3986
dse_stage_seconds_bucket{stage="wait_visible",le="60"} 3986
dse_stage_seconds_bucket{stage="wait_visible",le="+Inf"} 3986
dse_stage_seconds_count{stage="wait_visible"} 3986
dse_stage_seconds_sum{stage="wait_visible"} 649.510583
dse_stage_seconds_bucket{stage="apply_sql",le="0.001"} 0
dse_stage_seconds_bucket{stage="apply_sql",le="0.01"} 0
dse_stage_seconds_bucket{stage="apply_sql",le="0.1"} 20
dse_stage_seconds_bucket{stage="apply_sql",le="0.5"} 3589
dse_stage_seconds_bucket{stage="apply_sql",le="1"} 3960
dse_stage_seconds_bucket{stage="apply_sql",le="5"} 3963
dse_stage_seconds_bucket{stage="apply_sql",le="30"} 3963
dse_stage_seconds_bucket{stage="apply_sql",le="60"} 3963
dse_stage_seconds_bucket{stage="apply_sql",le="+Inf"} 3963
dse_stage_seconds_count{stage="apply_sql"} 3963
dse_stage_seconds_sum{stage="apply_sql"} 1253.428929
dse_stage_seconds_bucket{stage="checkpoint_write",le="0.001"} 0
dse_stage_seconds_bucket{stage="checkpoint_write",le="0.01"} 1981
dse_stage_seconds_bucket{stage="checkpoint_write",le="0.1"} 2066
dse_stage_seconds_bucket{stage="checkpoint_write",le="0.5"} 2066
dse_stage_seconds_bucket{stage="checkpoint_write",le="1"} 2066
dse_stage_seconds_bucket{stage="checkpoint_write",le="5"} 2066
dse_stage_seconds_bucket{stage="checkpoint_write",le="30"} 2066
dse_stage_seconds_bucket{stage="checkpoint_write",le="60"} 2066
dse_stage_seconds_bucket{stage="checkpoint_write",le="+Inf"} 2066
dse_stage_seconds_count{stage="checkpoint_write"} 2066
dse_stage_seconds_sum{stage="checkpoint_write"} 11.105634
dse_stage_seconds_bucket{stage="control_read",le="0.001"} 49
dse_stage_seconds_bucket{stage="control_read",le="0.01"} 5390
dse_stage_seconds_bucket{stage="control_read",le="0.1"} 5409
dse_stage_seconds_bucket{stage="control_read",le="0.5"} 5409
dse_stage_seconds_bucket{stage="control_read",le="1"} 5409
dse_stage_seconds_bucket{stage="control_read",le="5"} 5409
dse_stage_seconds_bucket{stage="control_read",le="30"} 5409
dse_stage_seconds_bucket{stage="control_read",le="60"} 5409
dse_stage_seconds_bucket{stage="control_read",le="+Inf"} 5409
dse_stage_seconds_count{stage="control_read"} 5409
dse_stage_seconds_sum{stage="control_read"} 13.194815
# http://127.0.0.1:37885/metrics
dse_stage_seconds_bucket{stage="oracle_permit_wait",le="0.001"} 98
dse_stage_seconds_bucket{stage="oracle_permit_wait",le="0.01"} 102
dse_stage_seconds_bucket{stage="oracle_permit_wait",le="0.1"} 135
dse_stage_seconds_bucket{stage="oracle_permit_wait",le="0.5"} 210
dse_stage_seconds_bucket{stage="oracle_permit_wait",le="1"} 259
dse_stage_seconds_bucket{stage="oracle_permit_wait",le="5"} 3215
dse_stage_seconds_bucket{stage="oracle_permit_wait",le="30"} 9645
dse_stage_seconds_bucket{stage="oracle_permit_wait",le="60"} 9645
dse_stage_seconds_bucket{stage="oracle_permit_wait",le="+Inf"} 9645
dse_stage_seconds_count{stage="oracle_permit_wait"} 9645
dse_stage_seconds_sum{stage="oracle_permit_wait"} 52394.292377
dse_stage_seconds_bucket{stage="oracle_read",le="0.001"} 0
dse_stage_seconds_bucket{stage="oracle_read",le="0.01"} 0
dse_stage_seconds_bucket{stage="oracle_read",le="0.1"} 7864
dse_stage_seconds_bucket{stage="oracle_read",le="0.5"} 8888
dse_stage_seconds_bucket{stage="oracle_read",le="1"} 8888
dse_stage_seconds_bucket{stage="oracle_read",le="5"} 9622
dse_stage_seconds_bucket{stage="oracle_read",le="30"} 9641
dse_stage_seconds_bucket{stage="oracle_read",le="60"} 9641
dse_stage_seconds_bucket{stage="oracle_read",le="+Inf"} 9641
dse_stage_seconds_count{stage="oracle_read"} 9641
dse_stage_seconds_sum{stage="oracle_read"} 2359.950554
dse_stage_seconds_bucket{stage="doris_gate_wait",le="0.001"} 4437
dse_stage_seconds_bucket{stage="doris_gate_wait",le="0.01"} 7755
dse_stage_seconds_bucket{stage="doris_gate_wait",le="0.1"} 8881
dse_stage_seconds_bucket{stage="doris_gate_wait",le="0.5"} 8881
dse_stage_seconds_bucket{stage="doris_gate_wait",le="1"} 8881
dse_stage_seconds_bucket{stage="doris_gate_wait",le="5"} 8881
dse_stage_seconds_bucket{stage="doris_gate_wait",le="30"} 8881
dse_stage_seconds_bucket{stage="doris_gate_wait",le="60"} 8881
dse_stage_seconds_bucket{stage="doris_gate_wait",le="+Inf"} 8881
dse_stage_seconds_count{stage="doris_gate_wait"} 8881
dse_stage_seconds_sum{stage="doris_gate_wait"} 38.668371
dse_stage_seconds_bucket{stage="stream_load",le="0.001"} 0
dse_stage_seconds_bucket{stage="stream_load",le="0.01"} 3
dse_stage_seconds_bucket{stage="stream_load",le="0.1"} 1735
dse_stage_seconds_bucket{stage="stream_load",le="0.5"} 4412
dse_stage_seconds_bucket{stage="stream_load",le="1"} 4452
dse_stage_seconds_bucket{stage="stream_load",le="5"} 4452
dse_stage_seconds_bucket{stage="stream_load",le="30"} 4452
dse_stage_seconds_bucket{stage="stream_load",le="60"} 4452
dse_stage_seconds_bucket{stage="stream_load",le="+Inf"} 4452
dse_stage_seconds_count{stage="stream_load"} 4452
dse_stage_seconds_sum{stage="stream_load"} 657.970285
dse_stage_seconds_bucket{stage="commit_2pc",le="0.001"} 1
dse_stage_seconds_bucket{stage="commit_2pc",le="0.01"} 1063
dse_stage_seconds_bucket{stage="commit_2pc",le="0.1"} 4054
dse_stage_seconds_bucket{stage="commit_2pc",le="0.5"} 4452
dse_stage_seconds_bucket{stage="commit_2pc",le="1"} 4452
dse_stage_seconds_bucket{stage="commit_2pc",le="5"} 4452
dse_stage_seconds_bucket{stage="commit_2pc",le="30"} 4452
dse_stage_seconds_bucket{stage="commit_2pc",le="60"} 4452
dse_stage_seconds_bucket{stage="commit_2pc",le="+Inf"} 4452
dse_stage_seconds_count{stage="commit_2pc"} 4452
dse_stage_seconds_sum{stage="commit_2pc"} 190.375482
dse_stage_seconds_bucket{stage="wait_visible",le="0.001"} 2
dse_stage_seconds_bucket{stage="wait_visible",le="0.01"} 23
dse_stage_seconds_bucket{stage="wait_visible",le="0.1"} 1799
dse_stage_seconds_bucket{stage="wait_visible",le="0.5"} 4347
dse_stage_seconds_bucket{stage="wait_visible",le="1"} 4452
dse_stage_seconds_bucket{stage="wait_visible",le="5"} 4452
dse_stage_seconds_bucket{stage="wait_visible",le="30"} 4452
dse_stage_seconds_bucket{stage="wait_visible",le="60"} 4452
dse_stage_seconds_bucket{stage="wait_visible",le="+Inf"} 4452
dse_stage_seconds_count{stage="wait_visible"} 4452
dse_stage_seconds_sum{stage="wait_visible"} 765.068183
dse_stage_seconds_bucket{stage="apply_sql",le="0.001"} 0
dse_stage_seconds_bucket{stage="apply_sql",le="0.01"} 0
dse_stage_seconds_bucket{stage="apply_sql",le="0.1"} 41
dse_stage_seconds_bucket{stage="apply_sql",le="0.5"} 4165
dse_stage_seconds_bucket{stage="apply_sql",le="1"} 4429
dse_stage_seconds_bucket{stage="apply_sql",le="5"} 4429
dse_stage_seconds_bucket{stage="apply_sql",le="30"} 4429
dse_stage_seconds_bucket{stage="apply_sql",le="60"} 4429
dse_stage_seconds_bucket{stage="apply_sql",le="+Inf"} 4429
dse_stage_seconds_count{stage="apply_sql"} 4429
dse_stage_seconds_sum{stage="apply_sql"} 1341.481289
dse_stage_seconds_bucket{stage="checkpoint_write",le="0.001"} 0
dse_stage_seconds_bucket{stage="checkpoint_write",le="0.01"} 2500
dse_stage_seconds_bucket{stage="checkpoint_write",le="0.1"} 2602
dse_stage_seconds_bucket{stage="checkpoint_write",le="0.5"} 2602
dse_stage_seconds_bucket{stage="checkpoint_write",le="1"} 2602
dse_stage_seconds_bucket{stage="checkpoint_write",le="5"} 2602
dse_stage_seconds_bucket{stage="checkpoint_write",le="30"} 2602
dse_stage_seconds_bucket{stage="checkpoint_write",le="60"} 2602
dse_stage_seconds_bucket{stage="checkpoint_write",le="+Inf"} 2602
dse_stage_seconds_count{stage="checkpoint_write"} 2602
dse_stage_seconds_sum{stage="checkpoint_write"} 13.600751
dse_stage_seconds_bucket{stage="control_read",le="0.001"} 30
dse_stage_seconds_bucket{stage="control_read",le="0.01"} 5321
dse_stage_seconds_bucket{stage="control_read",le="0.1"} 5338
dse_stage_seconds_bucket{stage="control_read",le="0.5"} 5338
dse_stage_seconds_bucket{stage="control_read",le="1"} 5338
dse_stage_seconds_bucket{stage="control_read",le="5"} 5338
dse_stage_seconds_bucket{stage="control_read",le="30"} 5338
dse_stage_seconds_bucket{stage="control_read",le="60"} 5338
dse_stage_seconds_bucket{stage="control_read",le="+Inf"} 5338
dse_stage_seconds_count{stage="control_read"} 5338
dse_stage_seconds_sum{stage="control_read"} 12.893408
# http://127.0.0.1:39813/metrics
dse_stage_seconds_bucket{stage="oracle_permit_wait",le="0.001"} 33
dse_stage_seconds_bucket{stage="oracle_permit_wait",le="0.01"} 41
dse_stage_seconds_bucket{stage="oracle_permit_wait",le="0.1"} 88
dse_stage_seconds_bucket{stage="oracle_permit_wait",le="0.5"} 137
dse_stage_seconds_bucket{stage="oracle_permit_wait",le="1"} 137
dse_stage_seconds_bucket{stage="oracle_permit_wait",le="5"} 483
dse_stage_seconds_bucket{stage="oracle_permit_wait",le="30"} 4386
dse_stage_seconds_bucket{stage="oracle_permit_wait",le="60"} 4386
dse_stage_seconds_bucket{stage="oracle_permit_wait",le="+Inf"} 4386
dse_stage_seconds_count{stage="oracle_permit_wait"} 4386
dse_stage_seconds_sum{stage="oracle_permit_wait"} 38512.07732
dse_stage_seconds_bucket{stage="oracle_read",le="0.001"} 0
dse_stage_seconds_bucket{stage="oracle_read",le="0.01"} 0
dse_stage_seconds_bucket{stage="oracle_read",le="0.1"} 3211
dse_stage_seconds_bucket{stage="oracle_read",le="0.5"} 3965
dse_stage_seconds_bucket{stage="oracle_read",le="1"} 3965
dse_stage_seconds_bucket{stage="oracle_read",le="5"} 4369
dse_stage_seconds_bucket{stage="oracle_read",le="30"} 4382
dse_stage_seconds_bucket{stage="oracle_read",le="60"} 4382
dse_stage_seconds_bucket{stage="oracle_read",le="+Inf"} 4382
dse_stage_seconds_count{stage="oracle_read"} 4382
dse_stage_seconds_sum{stage="oracle_read"} 1315.202677
dse_stage_seconds_bucket{stage="doris_gate_wait",le="0.001"} 1783
dse_stage_seconds_bucket{stage="doris_gate_wait",le="0.01"} 3178
dse_stage_seconds_bucket{stage="doris_gate_wait",le="0.1"} 3563
dse_stage_seconds_bucket{stage="doris_gate_wait",le="0.5"} 3563
dse_stage_seconds_bucket{stage="doris_gate_wait",le="1"} 3563
dse_stage_seconds_bucket{stage="doris_gate_wait",le="5"} 3563
dse_stage_seconds_bucket{stage="doris_gate_wait",le="30"} 3563
dse_stage_seconds_bucket{stage="doris_gate_wait",le="60"} 3563
dse_stage_seconds_bucket{stage="doris_gate_wait",le="+Inf"} 3563
dse_stage_seconds_count{stage="doris_gate_wait"} 3563
dse_stage_seconds_sum{stage="doris_gate_wait"} 15.025252
dse_stage_seconds_bucket{stage="stream_load",le="0.001"} 0
dse_stage_seconds_bucket{stage="stream_load",le="0.01"} 2
dse_stage_seconds_bucket{stage="stream_load",le="0.1"} 572
dse_stage_seconds_bucket{stage="stream_load",le="0.5"} 1759
dse_stage_seconds_bucket{stage="stream_load",le="1"} 1789
dse_stage_seconds_bucket{stage="stream_load",le="5"} 1789
dse_stage_seconds_bucket{stage="stream_load",le="30"} 1789
dse_stage_seconds_bucket{stage="stream_load",le="60"} 1789
dse_stage_seconds_bucket{stage="stream_load",le="+Inf"} 1789
dse_stage_seconds_count{stage="stream_load"} 1789
dse_stage_seconds_sum{stage="stream_load"} 288.047126
dse_stage_seconds_bucket{stage="commit_2pc",le="0.001"} 0
dse_stage_seconds_bucket{stage="commit_2pc",le="0.01"} 357
dse_stage_seconds_bucket{stage="commit_2pc",le="0.1"} 1599
dse_stage_seconds_bucket{stage="commit_2pc",le="0.5"} 1789
dse_stage_seconds_bucket{stage="commit_2pc",le="1"} 1789
dse_stage_seconds_bucket{stage="commit_2pc",le="5"} 1789
dse_stage_seconds_bucket{stage="commit_2pc",le="30"} 1789
dse_stage_seconds_bucket{stage="commit_2pc",le="60"} 1789
dse_stage_seconds_bucket{stage="commit_2pc",le="+Inf"} 1789
dse_stage_seconds_count{stage="commit_2pc"} 1789
dse_stage_seconds_sum{stage="commit_2pc"} 85.387905
dse_stage_seconds_bucket{stage="wait_visible",le="0.001"} 0
dse_stage_seconds_bucket{stage="wait_visible",le="0.01"} 8
dse_stage_seconds_bucket{stage="wait_visible",le="0.1"} 660
dse_stage_seconds_bucket{stage="wait_visible",le="0.5"} 1721
dse_stage_seconds_bucket{stage="wait_visible",le="1"} 1789
dse_stage_seconds_bucket{stage="wait_visible",le="5"} 1789
dse_stage_seconds_bucket{stage="wait_visible",le="30"} 1789
dse_stage_seconds_bucket{stage="wait_visible",le="60"} 1789
dse_stage_seconds_bucket{stage="wait_visible",le="+Inf"} 1789
dse_stage_seconds_count{stage="wait_visible"} 1789
dse_stage_seconds_sum{stage="wait_visible"} 310.092093
dse_stage_seconds_bucket{stage="apply_sql",le="0.001"} 0
dse_stage_seconds_bucket{stage="apply_sql",le="0.01"} 0
dse_stage_seconds_bucket{stage="apply_sql",le="0.1"} 15
dse_stage_seconds_bucket{stage="apply_sql",le="0.5"} 1703
dse_stage_seconds_bucket{stage="apply_sql",le="1"} 1774
dse_stage_seconds_bucket{stage="apply_sql",le="5"} 1774
dse_stage_seconds_bucket{stage="apply_sql",le="30"} 1774
dse_stage_seconds_bucket{stage="apply_sql",le="60"} 1774
dse_stage_seconds_bucket{stage="apply_sql",le="+Inf"} 1774
dse_stage_seconds_count{stage="apply_sql"} 1774
dse_stage_seconds_sum{stage="apply_sql"} 497.063015
dse_stage_seconds_bucket{stage="checkpoint_write",le="0.001"} 0
dse_stage_seconds_bucket{stage="checkpoint_write",le="0.01"} 1013
dse_stage_seconds_bucket{stage="checkpoint_write",le="0.1"} 1044
dse_stage_seconds_bucket{stage="checkpoint_write",le="0.5"} 1044
dse_stage_seconds_bucket{stage="checkpoint_write",le="1"} 1044
dse_stage_seconds_bucket{stage="checkpoint_write",le="5"} 1044
dse_stage_seconds_bucket{stage="checkpoint_write",le="30"} 1044
dse_stage_seconds_bucket{stage="checkpoint_write",le="60"} 1044
dse_stage_seconds_bucket{stage="checkpoint_write",le="+Inf"} 1044
dse_stage_seconds_count{stage="checkpoint_write"} 1044
dse_stage_seconds_sum{stage="checkpoint_write"} 5.41713
dse_stage_seconds_bucket{stage="control_read",le="0.001"} 39
dse_stage_seconds_bucket{stage="control_read",le="0.01"} 2920
dse_stage_seconds_bucket{stage="control_read",le="0.1"} 2926
dse_stage_seconds_bucket{stage="control_read",le="0.5"} 2926
dse_stage_seconds_bucket{stage="control_read",le="1"} 2926
dse_stage_seconds_bucket{stage="control_read",le="5"} 2926
dse_stage_seconds_bucket{stage="control_read",le="30"} 2926
dse_stage_seconds_bucket{stage="control_read",le="60"} 2926
dse_stage_seconds_bucket{stage="control_read",le="+Inf"} 2926
dse_stage_seconds_count{stage="control_read"} 2926
dse_stage_seconds_sum{stage="control_read"} 6.617884
```
