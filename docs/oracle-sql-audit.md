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

## Enforcement

Three checks keep every SQL text sent to Oracle bound and drawn from a bounded set. The static lint sees how SQL is built, the runtime guard sees the final text in debug builds, and the live check sees what Oracle actually parsed.

### Static lint (Tier 0)

`crates/dse-sqllint` is a test-only crate (`publish = false`, nothing depends on it). Its test `workspace_oracle_sql_uses_binds` parses every `.rs` file under `src`, `tests`, `benches` and `examples` of each crate whose manifest depends on `oracle`, with syn 2. It finds every call of `query`, `query_as`, `query_named`, `query_as_named`, `query_row`, `query_row_as`, `query_row_named`, `query_row_as_named`, `execute`, `execute_named`, `batch` (two arguments) and `statement` (one argument). Awaited calls with the same names belong to the Doris and PG drivers and are skipped. `Statement` methods take only binds, so the SQL is checked where `statement(sql)` builds it. The run reports 245 call sites in 95 files, 212 of them with a receiver typed or bound as an Oracle connection, in about 1.5 seconds in a debug build. A comparison with a plain text search found no other two-argument call.

The SQL argument must be a string literal, a constant, a call to an approved builder, or a local bound from these. Tracing follows `let` chains, shadowing, `if` and `match` arms, tuple destructuring, `for` loops, closures over builder results, `push_str`, `+=` and `write!`. Approved builders, approved identifier functions, integer constants, SQL-carrying struct fields and SQL-forwarding helpers are listed in `crates/dse-sqllint/tests/engine/registry.rs`, each with its file so a renamed function fails the test. Each builder body is checked: every `format!`, `write!` and `push_str` outside error, log and assertion text may interpolate only

* identifiers from `quote_ident`, `validate_ident` or their aliases,
* bind placeholders: `placeholders()` and any `:{n}` hole,
* other approved builders, parameters declared as SQL fragments (`sql_params`) or registered SQL fields,
* integer constants named in `INT_CONSTS` with a reason,
* fixed string literals inside quotes when every possible value passes the literal check (format masks).

Every string the lint can see is tokenized by `crates/dse-source-oracle/src/sql_guard.rs`. Numeric and quoted-string literals fail unless they are on its allowlist: `0` and `1`, datetime and number format masks, type precision such as `NUMBER(38)`, the `SAMPLE BLOCK` and `SEED` clauses, `CHR` codes, non-first arguments of `SUBSTR`, `ROUND`, `TRUNC`, `LPAD` and `RPAD`, the `FROM_TZ` zone, and a short list of dictionary and DQ canonical constants, each with its reason. A failure prints `file:line`, the function, the interpolated expression and a hint.

Tests and the `dse-bench` and `dse-systest` harnesses are linted in fixture mode. Fixed literal text and fixture DDL or PL/SQL are accepted. A value formatted into a fixture query or DML, or into a quoted literal, still fails; holes in identifier positions (after `FROM`, `INTO`, `TABLE` or `.`, or glued to an identifier) are accepted. Product code that calls an Oracle SQL method on a raw `oracle::Connection` fails because it bypasses the runtime guard.

Exceptions live in `crates/dse-sqllint/allowlist.toml` with file, function, reason and an optional message filter. An unused entry fails the test. The current entries are the DQ canonical hash expressions (masks from column precision and scale, the float scale and the source time zone), the session time zone, the `TIMESTAMP(n)` precision, the `SAMPLE BLOCK` rate and seed, and `init_session`, which runs before a checkout exists. Negative fixtures in `crates/dse-sqllint/tests/fixtures` check that the lint flags a formatted value, an `IN` list joined from literals, a `'ABC'` literal, a numeric literal in `WHERE`, an untraceable builder, a `self` field and a raw connection. A positive fixture covers the accepted patterns.

To add a builder, append it to `BUILDERS` (with `sql_params` for fragment parameters) and run `cargo test -p dse-sqllint --offline`.

### Runtime guard

`OracleCheckout::run` and `spawn` hand operations an `OracleConn`, a thin wrapper over `&oracle::Connection`. Its `query*`, `execute*`, `statement` and `batch` methods shadow the connection's and call `sql_guard::debug_check` first. Other methods deref to the connection, so call sites did not change. DQ, the pipeline source, reconciliation and the source-oracle metadata, planner, purge and dictionary helpers all take `&OracleConn`. In debug builds, which include unit tests and the live IT runs, a query or DML text with a non-allowlisted literal panics with the text. DDL, session statements and PL/SQL blocks are skipped because Oracle cannot bind them; the static lint checks how they are built. Release builds compile the check away.

### Live `V$SQL` check (Tier 1)

`crates/dse-source-oracle/it/with-oracle-users.sh` creates the random `DSE_IT_*` accounts for every Oracle chunk. With `DSE_IT_VSQL_CHECK=1` it queries `V$SQL` through `sqlplus / as sysdba` inside the Oracle container after the suite and before dropping the accounts, so no grant is needed. It considers queries, DML and PL/SQL calls parsed by the reader and DBA reader accounts. The owner account only runs fixture DDL and DML and is excluded. Any `FORCE_MATCHING_SIGNATURE` with more than one `SQL_ID` means texts that differ only in literals: the step prints them and fails. It also prints the number of distinct `SQL_ID`s and fails above `DSE_IT_VSQL_MAX_SQL_IDS`. `scripts/it.sh` enables the check for the `oracle-source` chunk (bound 120), the `oracle-dq` chunk (bound 40) and the `oracle-reconcile` chunk (bound 40). On 23 December 2026 that chunk passed its 16 tests with the runtime guard active; `V$SQL` showed 95 distinct `SQL_ID`s for the reader accounts and no literal variation, and the check took 1 second. The same day `oracle-dq` passed its 5 tests in 29 seconds with 17 `SQL_ID`s, and `oracle-reconcile` passed its 10 tests in 28 seconds with 14 `SQL_ID`s. Neither showed literal variation, and the check took under 1 second in each. The `oracle-dq` run also verified the interleaved segment binds live.

### Fixes found by the checks

* DQ segment fingerprints wrote segment numbers as `THEN 0 ... THEN n` literals. They are now binds, so the text holds no literals and stays fixed per bucket. Oracle binds positional placeholders in order of appearance (not by number), so the binds interleave as `WHEN seg_key < :2i+1 THEN :2i+2` pairs followed by the `ELSE` bind. A first attempt that numbered the segments `:n+1..:2n` after all the upper bounds passed the unit tests but misassigned values live; the `oracle-dq` chunk caught it.
* The reconcile checksum constants are on the runtime allowlist, and a `dse-reconcile` test keeps the values in sync.
* Fixture code formatted values into SQL in three places: the CDC purge test's created-at timestamps, the DataInit benchmark's seed chunk bounds and the operator-flow backdating interval. All three now bind the value.
* Two cursor-instrumentation test queries compared against string literals (`'NLS_DATE_FORMAT'`, `'parse count (hard)'`) through the guarded connection. They now bind them.
