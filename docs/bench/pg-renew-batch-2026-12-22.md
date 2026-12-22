# PG 3000-table coordination sim: per-lease vs batched renewal

`DSE_SIM_TABLES=3000`, 4 fake workers sharing a 25-connection pool, lease TTL 20 s, renew every 2 s.

| | per-lease renew | `renew_many` (256 per statement) |
|---|---|---|
| initial dispatch | 178.7 s | 44.6 s |
| takeover after killing a worker (750 tables) | 98.7 s | 34.6 s |
| renew errors | 547 | 0 |
| lease changes before kill | 297 | 0 |
| SQLx statements, whole run | 57,724 | 4,955 |
| statements per second | 200.8 | 55.5 |
| stale fake writes rejected | 750 | 750 |

## After bounded slot acquire / uncapped active view (coord-scan)

Dispatch 34.7 s, takeover 29.7 s, 0 renew errors, 0 lease changes before the kill, 5,051 statements (68/s), 750 stale writes rejected. The sim harness does not use slots or the rebalance view, so the gain over the previous run is mostly noise from the shared pool; the changes are verified by the counting tests in `crates/dse-coord-pg/tests/renew_batch.rs`.
