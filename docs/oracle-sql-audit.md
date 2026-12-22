# Oracle SQL parse stability audit

| Priority | Query family and finding | Change |
|---|---|---|
| 1 | DQ lag counts and pending keys inlined every serial in an unbounded `IN` list. More than 1,000 holes could fail with ORA-01795. | Bind with 16, 64 and 256 slots. Deduplicate hole IDs and exclude IDs already covered by the bound tail query before adding the counts or unioning the keys. |
| 2 | CDC hole reads bound values but generated a statement for every list or range count. A large range budget could also create a long OR chain. | Use the same bounded IN buckets and 1, 4 and 16 range pairs. Repeat the final value within a statement for padding. |
| 3 | Reconciliation interpolated serial ranges and widths into variable-length UNION and OR queries. | Bind probe index, bounds and width. Use 1, 4 or 8 probes per digest query and at most 16 ranges per key query. Empty padded probes contribute nothing. The Oracle checksum and distinct-key semantics are preserved. |
| 4 | DQ fingerprints, drill-down and CDC buckets interpolated boundaries. Planner NTILE counts and change-probe tags also varied as literals. | Bind all these runtime values. Bound DQ plans to 256 segments, keep the hash expression in one projection and limit change-probe UNIONs to 32 tables. |
| 5 | The connector inherited ODPI-C’s 20-entry statement cache. DQ bypassed the connector pool when executing a query. | Set 64 cache entries in standalone and pool modes. DQ checks out from the shared worker pool or uses a one-session pool when it owns the connector. |

Snapshot split bounds, incremental dates, tail limits, serial probes, purge bounds and cutoffs, dictionary lookups, pipeline source checks, and benchmark DML already used binds. Remaining literal text includes fixed SQL constants and format masks, validated object names and index hints, session settings, and generated fixture DDL. These vary by operation or configured object. Oracle requires literals in `SAMPLE BLOCK` and `SEED`. The sample percentage now rounds up to one of 16 rates and normal planner calls use seed 7. Wide DQ projections and change-probe table combinations still vary with the configured schema.

The offline tests vary hole, bound and probe counts and assert a bounded set of SQL shapes. The Tier 1 `oracle-source` test uses random fixture accounts and checks exact CDC serials and split counts. On the analyzed fixture, `V$SQL` showed seven SQL IDs and seven cursor loads. `V$MYSTAT` showed zero hard parses when the same session repeated the workload with different bind values. The focused test ran in 4.56 seconds.

Doris reconciliation now merges touching or overlapping key ranges and sends at most 256 range predicates per statement. The 32,768-singleton regression verifies that sparse ranges are split without gaps and touching ranges collapse to one predicate, with the log epoch filter on every statement.
