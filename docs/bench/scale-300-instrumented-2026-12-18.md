# DSE Scale Test Report (300 CDC Tables)

## Run Configuration & Lifecycle

| Metric | Value |
| --- | --- |
| Tables | 300 CDC tables (1 Oracle schema) |
| Workers | 3 `dse-worker` processes (1 killed via `SIGKILL` at 300s) |
| Target / Achieved Workload | 200 rows/s target / 199.8 rows/s achieved (120018 commits, 0 errors) |
| Workload Duration | 600.8 s (configured 600 s) |
| Memory Guard | OK (not tripped) |
| Oracle DDL + Seed Time | 2.6 s |
| `dse config import` Time | 5.2 s |
| `dse tables bootstrap` Time | 16.5 s (300/300 ok, 0 err) |
| Stream Startup (active leases) | 63.3 s (300/300 active; {"scale-worker-1": 136, "scale-worker-2": 96, "scale-worker-3": 68}) |
| Failover Lease Takeover (`scale-worker-1`) | 43.6 s (77 victim tables; post={"scale-worker-2": 144, "scale-worker-3": 106}) |
| Sampled Final Convergence (`raw_v`) | 49/60 sampled tables caught up |

## End-to-End Lag (Oracle Commit -> Doris `raw_v` Visible)

| Window | Samples | p50 | p95 | p99 | Max | Mean |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Overall | 63799 | 21.61 s | 132.06 s | 227.16 s | 382.46 s | 37.87 s |
| Pre-kill steady state (3 workers) | 28225 | 22.00 s | 114.72 s | 197.20 s | 288.55 s | 36.86 s |
| Failover window (killed worker's tables) | 1350 | 79.61 s | 266.46 s | 345.83 s | 367.59 s | 105.35 s |
| Failover window (surviving workers' tables) | 4404 | 17.25 s | 96.66 s | 189.13 s | 233.53 s | 28.85 s |
| Post-failover steady state (2 workers) | 29820 | 21.46 s | 133.03 s | 242.42 s | 382.46 s | 37.11 s |

## Worker & Server Process Resources (`/proc`)

| Process | Avg CPU% | Peak CPU% | Avg RSS (MiB) | Peak RSS (MiB) |
| --- | ---: | ---: | ---: | ---: |
| dse-server | 0.1% | 2.9% | 89.1 | 89.3 |
| scale-worker-1 | 21.7% | 47.7% | 250.0 | 323.8 |
| scale-worker-2 | 22.9% | 55.4% | 276.9 | 319.7 |
| scale-worker-3 | 22.2% | 47.6% | 235.8 | 315.8 |

## Container Memory & VM Headroom (`docker stats`)

| Container | Samples | Avg RSS (MiB) | Peak RSS (MiB) | Eff Limit (MiB) | Peak Eff Mem% | Peak CPU% |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| doris-be | 164 | 4977.7 | 5630.0 | 7168 | 78.5% | 286.0% |
| doris-fe | 164 | 3168.7 | 3184.6 | 4608 | 69.1% | 322.6% |
| dse-postgres | 164 | 157.6 | 181.4 | 384 | 47.2% | 30.0% |
| oracle | 164 | 2582.0 | 3175.4 | 15954 | 19.9% | 289.8% |

Linux Docker VM memory: total **15958 MiB**, minimum `MemAvailable` observed **3581 MiB**.

## PostgreSQL Coordination QPS (`pg_stat_database` & `pg_stat_user_tables`)

| Scope | Metric | Rate |
| --- | --- | ---: |
| Database (whole workload) | Transactions/s (TPS) | 848.0 tx/s |
| Database (pre-kill) | Transactions/s (TPS) | 957.9 tx/s |
| Database (whole workload) | Tuple writes/s | 108.9 rows/s |
| `dse_api_token` | scans/s / writes/s | 0.1 / 0.0 |
| `dse_checkpoint` | scans/s / writes/s | 11.4 / 7.6 |
| `dse_config` | scans/s / writes/s | 748.1 / 7.6 |
| `dse_config_version` | scans/s / writes/s | 7.6 / 7.6 |
| `dse_lease` | scans/s / writes/s | 224.7 / 84.9 |
| `dse_scope` | scans/s / writes/s | 27.7 / 0.2 |
| `dse_work` | scans/s / writes/s | 1.3 / 0.0 |
| `dse_worker` | scans/s / writes/s | 0.9 / 0.5 |

## Stage timing snapshots

Cumulative per-process Prometheus histograms; killed workers retain their last successful scrape.

```text
# http://127.0.0.1:34349/metrics
dse_stage_seconds_bucket{stage="oracle_permit_wait",le="0.001"} 72
dse_stage_seconds_bucket{stage="oracle_permit_wait",le="0.01"} 78
dse_stage_seconds_bucket{stage="oracle_permit_wait",le="0.1"} 135
dse_stage_seconds_bucket{stage="oracle_permit_wait",le="0.5"} 351
dse_stage_seconds_bucket{stage="oracle_permit_wait",le="1"} 461
dse_stage_seconds_bucket{stage="oracle_permit_wait",le="5"} 1410
dse_stage_seconds_bucket{stage="oracle_permit_wait",le="30"} 3963
dse_stage_seconds_bucket{stage="oracle_permit_wait",le="60"} 3963
dse_stage_seconds_bucket{stage="oracle_permit_wait",le="+Inf"} 3963
dse_stage_seconds_count{stage="oracle_permit_wait"} 3963
dse_stage_seconds_sum{stage="oracle_permit_wait"} 22741.970705
dse_stage_seconds_bucket{stage="oracle_read",le="0.001"} 1962
dse_stage_seconds_bucket{stage="oracle_read",le="0.01"} 1970
dse_stage_seconds_bucket{stage="oracle_read",le="0.1"} 3022
dse_stage_seconds_bucket{stage="oracle_read",le="0.5"} 3768
dse_stage_seconds_bucket{stage="oracle_read",le="1"} 3775
dse_stage_seconds_bucket{stage="oracle_read",le="5"} 3955
dse_stage_seconds_bucket{stage="oracle_read",le="30"} 3963
dse_stage_seconds_bucket{stage="oracle_read",le="60"} 3963
dse_stage_seconds_bucket{stage="oracle_read",le="+Inf"} 3963
dse_stage_seconds_count{stage="oracle_read"} 3963
dse_stage_seconds_sum{stage="oracle_read"} 615.579685
dse_stage_seconds_bucket{stage="doris_gate_wait",le="0.001"} 1091
dse_stage_seconds_bucket{stage="doris_gate_wait",le="0.01"} 1103
dse_stage_seconds_bucket{stage="doris_gate_wait",le="0.1"} 1104
dse_stage_seconds_bucket{stage="doris_gate_wait",le="0.5"} 1104
dse_stage_seconds_bucket{stage="doris_gate_wait",le="1"} 1104
dse_stage_seconds_bucket{stage="doris_gate_wait",le="5"} 1104
dse_stage_seconds_bucket{stage="doris_gate_wait",le="30"} 1104
dse_stage_seconds_bucket{stage="doris_gate_wait",le="60"} 1104
dse_stage_seconds_bucket{stage="doris_gate_wait",le="+Inf"} 1104
dse_stage_seconds_count{stage="doris_gate_wait"} 1104
dse_stage_seconds_sum{stage="doris_gate_wait"} 0.070435
dse_stage_seconds_bucket{stage="stream_load",le="0.001"} 0
dse_stage_seconds_bucket{stage="stream_load",le="0.01"} 0
dse_stage_seconds_bucket{stage="stream_load",le="0.1"} 142
dse_stage_seconds_bucket{stage="stream_load",le="0.5"} 775
dse_stage_seconds_bucket{stage="stream_load",le="1"} 1018
dse_stage_seconds_bucket{stage="stream_load",le="5"} 1099
dse_stage_seconds_bucket{stage="stream_load",le="30"} 1099
dse_stage_seconds_bucket{stage="stream_load",le="60"} 1099
dse_stage_seconds_bucket{stage="stream_load",le="+Inf"} 1099
dse_stage_seconds_count{stage="stream_load"} 1099
dse_stage_seconds_sum{stage="stream_load"} 475.62768
dse_stage_seconds_bucket{stage="commit_2pc",le="0.001"} 0
dse_stage_seconds_bucket{stage="commit_2pc",le="0.01"} 67
dse_stage_seconds_bucket{stage="commit_2pc",le="0.1"} 532
dse_stage_seconds_bucket{stage="commit_2pc",le="0.5"} 1047
dse_stage_seconds_bucket{stage="commit_2pc",le="1"} 1093
dse_stage_seconds_bucket{stage="commit_2pc",le="5"} 1096
dse_stage_seconds_bucket{stage="commit_2pc",le="30"} 1096
dse_stage_seconds_bucket{stage="commit_2pc",le="60"} 1096
dse_stage_seconds_bucket{stage="commit_2pc",le="+Inf"} 1096
dse_stage_seconds_count{stage="commit_2pc"} 1096
dse_stage_seconds_sum{stage="commit_2pc"} 165.273966
dse_stage_seconds_bucket{stage="wait_visible",le="0.001"} 0
dse_stage_seconds_bucket{stage="wait_visible",le="0.01"} 12
dse_stage_seconds_bucket{stage="wait_visible",le="0.1"} 232
dse_stage_seconds_bucket{stage="wait_visible",le="0.5"} 634
dse_stage_seconds_bucket{stage="wait_visible",le="1"} 875
dse_stage_seconds_bucket{stage="wait_visible",le="5"} 1083
dse_stage_seconds_bucket{stage="wait_visible",le="30"} 1086
dse_stage_seconds_bucket{stage="wait_visible",le="60"} 1086
dse_stage_seconds_bucket{stage="wait_visible",le="+Inf"} 1086
dse_stage_seconds_count{stage="wait_visible"} 1086
dse_stage_seconds_sum{stage="wait_visible"} 742.129882
dse_stage_seconds_bucket{stage="apply_sql",le="0.001"} 0
dse_stage_seconds_bucket{stage="apply_sql",le="0.01"} 0
dse_stage_seconds_bucket{stage="apply_sql",le="0.1"} 7
dse_stage_seconds_bucket{stage="apply_sql",le="0.5"} 523
dse_stage_seconds_bucket{stage="apply_sql",le="1"} 762
dse_stage_seconds_bucket{stage="apply_sql",le="5"} 789
dse_stage_seconds_bucket{stage="apply_sql",le="30"} 789
dse_stage_seconds_bucket{stage="apply_sql",le="60"} 789
dse_stage_seconds_bucket{stage="apply_sql",le="+Inf"} 789
dse_stage_seconds_count{stage="apply_sql"} 789
dse_stage_seconds_sum{stage="apply_sql"} 379.246939
dse_stage_seconds_bucket{stage="checkpoint_write",le="0.001"} 0
dse_stage_seconds_bucket{stage="checkpoint_write",le="0.01"} 399
dse_stage_seconds_bucket{stage="checkpoint_write",le="0.1"} 491
dse_stage_seconds_bucket{stage="checkpoint_write",le="0.5"} 491
dse_stage_seconds_bucket{stage="checkpoint_write",le="1"} 491
dse_stage_seconds_bucket{stage="checkpoint_write",le="5"} 491
dse_stage_seconds_bucket{stage="checkpoint_write",le="30"} 491
dse_stage_seconds_bucket{stage="checkpoint_write",le="60"} 491
dse_stage_seconds_bucket{stage="checkpoint_write",le="+Inf"} 491
dse_stage_seconds_count{stage="checkpoint_write"} 491
dse_stage_seconds_sum{stage="checkpoint_write"} 4.014998
dse_stage_seconds_bucket{stage="control_read",le="0.001"} 5
dse_stage_seconds_bucket{stage="control_read",le="0.01"} 3041
dse_stage_seconds_bucket{stage="control_read",le="0.1"} 3807
dse_stage_seconds_bucket{stage="control_read",le="0.5"} 3809
dse_stage_seconds_bucket{stage="control_read",le="1"} 3809
dse_stage_seconds_bucket{stage="control_read",le="5"} 3809
dse_stage_seconds_bucket{stage="control_read",le="30"} 3809
dse_stage_seconds_bucket{stage="control_read",le="60"} 3809
dse_stage_seconds_bucket{stage="control_read",le="+Inf"} 3809
dse_stage_seconds_count{stage="control_read"} 3809
dse_stage_seconds_sum{stage="control_read"} 26.794947
# http://127.0.0.1:40623/metrics
dse_stage_seconds_bucket{stage="oracle_permit_wait",le="0.001"} 69
dse_stage_seconds_bucket{stage="oracle_permit_wait",le="0.01"} 76
dse_stage_seconds_bucket{stage="oracle_permit_wait",le="0.1"} 154
dse_stage_seconds_bucket{stage="oracle_permit_wait",le="0.5"} 416
dse_stage_seconds_bucket{stage="oracle_permit_wait",le="1"} 577
dse_stage_seconds_bucket{stage="oracle_permit_wait",le="5"} 6561
dse_stage_seconds_bucket{stage="oracle_permit_wait",le="30"} 9875
dse_stage_seconds_bucket{stage="oracle_permit_wait",le="60"} 9875
dse_stage_seconds_bucket{stage="oracle_permit_wait",le="+Inf"} 9875
dse_stage_seconds_count{stage="oracle_permit_wait"} 9875
dse_stage_seconds_sum{stage="oracle_permit_wait"} 39115.32229
dse_stage_seconds_bucket{stage="oracle_read",le="0.001"} 4906
dse_stage_seconds_bucket{stage="oracle_read",le="0.01"} 4914
dse_stage_seconds_bucket{stage="oracle_read",le="0.1"} 8516
dse_stage_seconds_bucket{stage="oracle_read",le="0.5"} 9399
dse_stage_seconds_bucket{stage="oracle_read",le="1"} 9401
dse_stage_seconds_bucket{stage="oracle_read",le="5"} 9865
dse_stage_seconds_bucket{stage="oracle_read",le="30"} 9872
dse_stage_seconds_bucket{stage="oracle_read",le="60"} 9872
dse_stage_seconds_bucket{stage="oracle_read",le="+Inf"} 9872
dse_stage_seconds_count{stage="oracle_read"} 9872
dse_stage_seconds_sum{stage="oracle_read"} 1397.015585
dse_stage_seconds_bucket{stage="doris_gate_wait",le="0.001"} 4588
dse_stage_seconds_bucket{stage="doris_gate_wait",le="0.01"} 4618
dse_stage_seconds_bucket{stage="doris_gate_wait",le="0.1"} 4619
dse_stage_seconds_bucket{stage="doris_gate_wait",le="0.5"} 4619
dse_stage_seconds_bucket{stage="doris_gate_wait",le="1"} 4619
dse_stage_seconds_bucket{stage="doris_gate_wait",le="5"} 4619
dse_stage_seconds_bucket{stage="doris_gate_wait",le="30"} 4619
dse_stage_seconds_bucket{stage="doris_gate_wait",le="60"} 4619
dse_stage_seconds_bucket{stage="doris_gate_wait",le="+Inf"} 4619
dse_stage_seconds_count{stage="doris_gate_wait"} 4619
dse_stage_seconds_sum{stage="doris_gate_wait"} 0.155492
dse_stage_seconds_bucket{stage="stream_load",le="0.001"} 0
dse_stage_seconds_bucket{stage="stream_load",le="0.01"} 0
dse_stage_seconds_bucket{stage="stream_load",le="0.1"} 1157
dse_stage_seconds_bucket{stage="stream_load",le="0.5"} 4097
dse_stage_seconds_bucket{stage="stream_load",le="1"} 4484
dse_stage_seconds_bucket{stage="stream_load",le="5"} 4619
dse_stage_seconds_bucket{stage="stream_load",le="30"} 4619
dse_stage_seconds_bucket{stage="stream_load",le="60"} 4619
dse_stage_seconds_bucket{stage="stream_load",le="+Inf"} 4619
dse_stage_seconds_count{stage="stream_load"} 4619
dse_stage_seconds_sum{stage="stream_load"} 1225.27507
dse_stage_seconds_bucket{stage="commit_2pc",le="0.001"} 0
dse_stage_seconds_bucket{stage="commit_2pc",le="0.01"} 529
dse_stage_seconds_bucket{stage="commit_2pc",le="0.1"} 3519
dse_stage_seconds_bucket{stage="commit_2pc",le="0.5"} 4540
dse_stage_seconds_bucket{stage="commit_2pc",le="1"} 4611
dse_stage_seconds_bucket{stage="commit_2pc",le="5"} 4619
dse_stage_seconds_bucket{stage="commit_2pc",le="30"} 4619
dse_stage_seconds_bucket{stage="commit_2pc",le="60"} 4619
dse_stage_seconds_bucket{stage="commit_2pc",le="+Inf"} 4619
dse_stage_seconds_count{stage="commit_2pc"} 4619
dse_stage_seconds_sum{stage="commit_2pc"} 388.083107
dse_stage_seconds_bucket{stage="wait_visible",le="0.001"} 1
dse_stage_seconds_bucket{stage="wait_visible",le="0.01"} 32
dse_stage_seconds_bucket{stage="wait_visible",le="0.1"} 1375
dse_stage_seconds_bucket{stage="wait_visible",le="0.5"} 3600
dse_stage_seconds_bucket{stage="wait_visible",le="1"} 4331
dse_stage_seconds_bucket{stage="wait_visible",le="5"} 4611
dse_stage_seconds_bucket{stage="wait_visible",le="30"} 4619
dse_stage_seconds_bucket{stage="wait_visible",le="60"} 4619
dse_stage_seconds_bucket{stage="wait_visible",le="+Inf"} 4619
dse_stage_seconds_count{stage="wait_visible"} 4619
dse_stage_seconds_sum{stage="wait_visible"} 1694.056577
dse_stage_seconds_bucket{stage="apply_sql",le="0.001"} 0
dse_stage_seconds_bucket{stage="apply_sql",le="0.01"} 0
dse_stage_seconds_bucket{stage="apply_sql",le="0.1"} 22
dse_stage_seconds_bucket{stage="apply_sql",le="0.5"} 3353
dse_stage_seconds_bucket{stage="apply_sql",le="1"} 3914
dse_stage_seconds_bucket{stage="apply_sql",le="5"} 4010
dse_stage_seconds_bucket{stage="apply_sql",le="30"} 4010
dse_stage_seconds_bucket{stage="apply_sql",le="60"} 4010
dse_stage_seconds_bucket{stage="apply_sql",le="+Inf"} 4010
dse_stage_seconds_count{stage="apply_sql"} 4010
dse_stage_seconds_sum{stage="apply_sql"} 1453.053189
dse_stage_seconds_bucket{stage="checkpoint_write",le="0.001"} 0
dse_stage_seconds_bucket{stage="checkpoint_write",le="0.01"} 2127
dse_stage_seconds_bucket{stage="checkpoint_write",le="0.1"} 2408
dse_stage_seconds_bucket{stage="checkpoint_write",le="0.5"} 2408
dse_stage_seconds_bucket{stage="checkpoint_write",le="1"} 2408
dse_stage_seconds_bucket{stage="checkpoint_write",le="5"} 2408
dse_stage_seconds_bucket{stage="checkpoint_write",le="30"} 2408
dse_stage_seconds_bucket{stage="checkpoint_write",le="60"} 2408
dse_stage_seconds_bucket{stage="checkpoint_write",le="+Inf"} 2408
dse_stage_seconds_count{stage="checkpoint_write"} 2408
dse_stage_seconds_sum{stage="checkpoint_write"} 16.50121
dse_stage_seconds_bucket{stage="control_read",le="0.001"} 24
dse_stage_seconds_bucket{stage="control_read",le="0.01"} 5427
dse_stage_seconds_bucket{stage="control_read",le="0.1"} 5728
dse_stage_seconds_bucket{stage="control_read",le="0.5"} 5749
dse_stage_seconds_bucket{stage="control_read",le="1"} 5749
dse_stage_seconds_bucket{stage="control_read",le="5"} 5749
dse_stage_seconds_bucket{stage="control_read",le="30"} 5749
dse_stage_seconds_bucket{stage="control_read",le="60"} 5749
dse_stage_seconds_bucket{stage="control_read",le="+Inf"} 5749
dse_stage_seconds_count{stage="control_read"} 5749
dse_stage_seconds_sum{stage="control_read"} 26.50816
# http://127.0.0.1:44195/metrics
dse_stage_seconds_bucket{stage="oracle_permit_wait",le="0.001"} 116
dse_stage_seconds_bucket{stage="oracle_permit_wait",le="0.01"} 127
dse_stage_seconds_bucket{stage="oracle_permit_wait",le="0.1"} 230
dse_stage_seconds_bucket{stage="oracle_permit_wait",le="0.5"} 642
dse_stage_seconds_bucket{stage="oracle_permit_wait",le="1"} 1091
dse_stage_seconds_bucket{stage="oracle_permit_wait",le="5"} 6612
dse_stage_seconds_bucket{stage="oracle_permit_wait",le="30"} 9255
dse_stage_seconds_bucket{stage="oracle_permit_wait",le="60"} 9255
dse_stage_seconds_bucket{stage="oracle_permit_wait",le="+Inf"} 9255
dse_stage_seconds_count{stage="oracle_permit_wait"} 9255
dse_stage_seconds_sum{stage="oracle_permit_wait"} 33272.033589
dse_stage_seconds_bucket{stage="oracle_read",le="0.001"} 4595
dse_stage_seconds_bucket{stage="oracle_read",le="0.01"} 4608
dse_stage_seconds_bucket{stage="oracle_read",le="0.1"} 8054
dse_stage_seconds_bucket{stage="oracle_read",le="0.5"} 8935
dse_stage_seconds_bucket{stage="oracle_read",le="1"} 8939
dse_stage_seconds_bucket{stage="oracle_read",le="5"} 9252
dse_stage_seconds_bucket{stage="oracle_read",le="30"} 9255
dse_stage_seconds_bucket{stage="oracle_read",le="60"} 9255
dse_stage_seconds_bucket{stage="oracle_read",le="+Inf"} 9255
dse_stage_seconds_count{stage="oracle_read"} 9255
dse_stage_seconds_sum{stage="oracle_read"} 1030.17441
dse_stage_seconds_bucket{stage="doris_gate_wait",le="0.001"} 4263
dse_stage_seconds_bucket{stage="doris_gate_wait",le="0.01"} 4292
dse_stage_seconds_bucket{stage="doris_gate_wait",le="0.1"} 4292
dse_stage_seconds_bucket{stage="doris_gate_wait",le="0.5"} 4292
dse_stage_seconds_bucket{stage="doris_gate_wait",le="1"} 4292
dse_stage_seconds_bucket{stage="doris_gate_wait",le="5"} 4292
dse_stage_seconds_bucket{stage="doris_gate_wait",le="30"} 4292
dse_stage_seconds_bucket{stage="doris_gate_wait",le="60"} 4292
dse_stage_seconds_bucket{stage="doris_gate_wait",le="+Inf"} 4292
dse_stage_seconds_count{stage="doris_gate_wait"} 4292
dse_stage_seconds_sum{stage="doris_gate_wait"} 0.119607
dse_stage_seconds_bucket{stage="stream_load",le="0.001"} 0
dse_stage_seconds_bucket{stage="stream_load",le="0.01"} 0
dse_stage_seconds_bucket{stage="stream_load",le="0.1"} 634
dse_stage_seconds_bucket{stage="stream_load",le="0.5"} 3254
dse_stage_seconds_bucket{stage="stream_load",le="1"} 4072
dse_stage_seconds_bucket{stage="stream_load",le="5"} 4292
dse_stage_seconds_bucket{stage="stream_load",le="30"} 4292
dse_stage_seconds_bucket{stage="stream_load",le="60"} 4292
dse_stage_seconds_bucket{stage="stream_load",le="+Inf"} 4292
dse_stage_seconds_count{stage="stream_load"} 4292
dse_stage_seconds_sum{stage="stream_load"} 1595.73791
dse_stage_seconds_bucket{stage="commit_2pc",le="0.001"} 0
dse_stage_seconds_bucket{stage="commit_2pc",le="0.01"} 365
dse_stage_seconds_bucket{stage="commit_2pc",le="0.1"} 2945
dse_stage_seconds_bucket{stage="commit_2pc",le="0.5"} 4177
dse_stage_seconds_bucket{stage="commit_2pc",le="1"} 4279
dse_stage_seconds_bucket{stage="commit_2pc",le="5"} 4292
dse_stage_seconds_bucket{stage="commit_2pc",le="30"} 4292
dse_stage_seconds_bucket{stage="commit_2pc",le="60"} 4292
dse_stage_seconds_bucket{stage="commit_2pc",le="+Inf"} 4292
dse_stage_seconds_count{stage="commit_2pc"} 4292
dse_stage_seconds_sum{stage="commit_2pc"} 439.220866
dse_stage_seconds_bucket{stage="wait_visible",le="0.001"} 2
dse_stage_seconds_bucket{stage="wait_visible",le="0.01"} 77
dse_stage_seconds_bucket{stage="wait_visible",le="0.1"} 1382
dse_stage_seconds_bucket{stage="wait_visible",le="0.5"} 3272
dse_stage_seconds_bucket{stage="wait_visible",le="1"} 4008
dse_stage_seconds_bucket{stage="wait_visible",le="5"} 4279
dse_stage_seconds_bucket{stage="wait_visible",le="30"} 4292
dse_stage_seconds_bucket{stage="wait_visible",le="60"} 4292
dse_stage_seconds_bucket{stage="wait_visible",le="+Inf"} 4292
dse_stage_seconds_count{stage="wait_visible"} 4292
dse_stage_seconds_sum{stage="wait_visible"} 1651.001591
dse_stage_seconds_bucket{stage="apply_sql",le="0.001"} 0
dse_stage_seconds_bucket{stage="apply_sql",le="0.01"} 3
dse_stage_seconds_bucket{stage="apply_sql",le="0.1"} 35
dse_stage_seconds_bucket{stage="apply_sql",le="0.5"} 3094
dse_stage_seconds_bucket{stage="apply_sql",le="1"} 3582
dse_stage_seconds_bucket{stage="apply_sql",le="5"} 3677
dse_stage_seconds_bucket{stage="apply_sql",le="30"} 3677
dse_stage_seconds_bucket{stage="apply_sql",le="60"} 3677
dse_stage_seconds_bucket{stage="apply_sql",le="+Inf"} 3677
dse_stage_seconds_count{stage="apply_sql"} 3677
dse_stage_seconds_sum{stage="apply_sql"} 1307.838628
dse_stage_seconds_bucket{stage="checkpoint_write",le="0.001"} 0
dse_stage_seconds_bucket{stage="checkpoint_write",le="0.01"} 2035
dse_stage_seconds_bucket{stage="checkpoint_write",le="0.1"} 2403
dse_stage_seconds_bucket{stage="checkpoint_write",le="0.5"} 2403
dse_stage_seconds_bucket{stage="checkpoint_write",le="1"} 2403
dse_stage_seconds_bucket{stage="checkpoint_write",le="5"} 2403
dse_stage_seconds_bucket{stage="checkpoint_write",le="30"} 2403
dse_stage_seconds_bucket{stage="checkpoint_write",le="60"} 2403
dse_stage_seconds_bucket{stage="checkpoint_write",le="+Inf"} 2403
dse_stage_seconds_count{stage="checkpoint_write"} 2403
dse_stage_seconds_sum{stage="checkpoint_write"} 17.829387
dse_stage_seconds_bucket{stage="control_read",le="0.001"} 32
dse_stage_seconds_bucket{stage="control_read",le="0.01"} 5391
dse_stage_seconds_bucket{stage="control_read",le="0.1"} 5633
dse_stage_seconds_bucket{stage="control_read",le="0.5"} 5637
dse_stage_seconds_bucket{stage="control_read",le="1"} 5637
dse_stage_seconds_bucket{stage="control_read",le="5"} 5637
dse_stage_seconds_bucket{stage="control_read",le="30"} 5637
dse_stage_seconds_bucket{stage="control_read",le="60"} 5637
dse_stage_seconds_bucket{stage="control_read",le="+Inf"} 5637
dse_stage_seconds_count{stage="control_read"} 5637
dse_stage_seconds_sum{stage="control_read"} 19.948439
```
