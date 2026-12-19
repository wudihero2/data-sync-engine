# DSE Scale Test Report (300 CDC Tables)

## Run Configuration & Lifecycle

| Metric | Value |
| --- | --- |
| Tables | 300 CDC tables (1 Oracle schema) |
| Workers | 3 `dse-worker` processes (1 killed via `SIGKILL` at 300s) |
| Target / Achieved Workload | 200 rows/s target / 0.0 rows/s achieved (0 commits, 0 errors) |
| Workload Duration | 0.0 s (configured 600 s) |
| Memory Guard | OK (not tripped) |
| Oracle DDL + Seed Time | 3.4 s |
| `dse config import` Time | 5.1 s |
| `dse tables bootstrap` Time | 654.2 s (0/300 ok, 300 err) |
| Stream Startup (active leases) | 0.0 s (0/300 active; {}) |
| Failover Lease Takeover (`scale-worker-1`) | n/a (0 victim tables; post={}) |
| Sampled Final Convergence (`raw_v`) | 0/0 sampled tables caught up |

## Per-table lag distribution

| Table / window | Samples | p50 | p95 | p99 | Max | Mean |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |

## End-to-End Lag (Oracle Commit -> Doris `raw_v` Visible)

| Window | Samples | p50 | p95 | p99 | Max | Mean |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Overall | 0 | - | - | - | - | - |
| Pre-kill steady state (3 workers) | 0 | - | - | - | - | - |
| Failover window (killed worker's tables) | 0 | - | - | - | - | - |
| Failover window (surviving workers' tables) | 0 | - | - | - | - | - |
| Post-failover steady state (2 workers) | 0 | - | - | - | - | - |

## Worker & Server Process Resources (`/proc`)

| Process | Avg CPU% | Peak CPU% | Avg RSS (MiB) | Peak RSS (MiB) |
| --- | ---: | ---: | ---: | ---: |

## Container Memory & VM Headroom (`docker stats`)

| Container | Samples | Avg RSS (MiB) | Peak RSS (MiB) | Eff Limit (MiB) | Peak Eff Mem% | Peak CPU% |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| doris-be | 163 | 4574.4 | 4575.2 | 7168 | 63.8% | 36.1% |
| doris-fe | 163 | 3160.8 | 3162.1 | 4608 | 68.6% | 35.2% |
| dse-postgres | 163 | 84.7 | 91.1 | 384 | 23.7% | 10.6% |
| oracle | 163 | 2558.3 | 2706.4 | 15954 | 17.0% | 315.5% |

Linux Docker VM memory: total **15958 MiB**, minimum `MemAvailable` observed **3956 MiB**.

## PostgreSQL Coordination QPS (`pg_stat_database` & `pg_stat_user_tables`)

| Scope | Metric | Rate |
| --- | --- | ---: |
| Database (whole workload) | Transactions/s (TPS) | 24.2 tx/s |
| Database (whole workload) | Tuple writes/s | 0.0 rows/s |

## Stage timing summary

| Stage | Observations | Total seconds | Mean seconds |
| --- | ---: | ---: | ---: |

## Stage timing snapshots

Cumulative per-process Prometheus histograms; killed workers retain their last successful scrape.

```text
```
