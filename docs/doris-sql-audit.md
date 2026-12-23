# Doris and sqlx SQL audit

Doris over the MySQL protocol has no useful server-side binds (see [Doris parse load](bench/doris-parse-load-2026-12-23.md)): Doris FE rejects `COM_STMT_PREPARE` for most statements, and the binds it accepts do not avoid the per-statement FE parse. Doris SQL is therefore text, and the Oracle goal ("bind every value") becomes three rules:

1. **Injection safety.** Every value that reaches Doris SQL text goes through a typed literal helper or is a number. Every identifier goes through a validating identifier helper.
2. **Bounded shapes.** An `IN` list or `OR` chain is built only by a registered function that chunks by a cap of at most `dse_core::sql_literal::MAX_SQL_LIST_ITEMS` (256).
3. **Statement budgets.** The per-operation statement-count tests stay as they are (apply, swap, purge, reconcile, DQ, state store).

PostgreSQL and SQLite go through sqlx, which binds properly. There the rule is: `sqlx::query(..).bind(..)` for values, and `format!` into sqlx SQL only for identifiers that come from a validating helper.

## Helpers

`crates/dse-core/src/sql_literal.rs` holds the shared helpers:

| Helper | Output |
|---|---|
| `string_literal(&str)` | `'...'`, with `\`, `'`, NUL, CR, LF and `\x1a` escaped |
| `property_literal(&str)` | `"..."` for `PROPERTIES ("k" = "v")`, with `\` and `"` escaped |
| `datetime_literal(&NaiveDateTime)` | `'YYYY-MM-DD HH:MM:SS.ffffff'` |
| `date_literal(&NaiveDate)` | `'YYYY-MM-DD'` |
| `MAX_SQL_LIST_ITEMS` | 256 |

Older crate-local helpers that do the same job are registered too: `quote_sql_string`, `opt_q`, `json_q` and `us` in dse-state-doris; `literal`, `sql_string` and `sql::string_literal` in dse-sink-doris; `string_literal`, `prop_literal`, `KeyLiteral::as_sql` and `format_cutoff_literal` in dse-purge-doris. Identifier helpers are `quote_doris`, `quote_doris_ident`, `identifier`, `qualified`, `validate_ident`, `quote_ident` and `format_table_ref`.

## Static lint (Tier 0)

Two tests in `crates/dse-sqllint/tests/sqllint.rs` run the same syn engine as the Oracle lint, each with its own registry (`DORIS_REGISTRY`, `SQLX_REGISTRY` in `tests/engine/registry.rs`):

- `workspace_doris_sql_is_injection_safe_and_bounded` covers every crate that depends on `mysql_async`: dse-sink-doris, dse-state-doris, dse-purge-doris, dse-reconcile, dse-dq, dse-server, dse-worker, dse-pipeline, dse-systest and dse-bench. It finds awaited `Queryable` calls (`query`, `query_drop`, `query_first`, `query_iter`, `exec*`) and the registered wrapper sinks. The last run found 271 call sites and 47 sink calls in 143 files, and checked 88 builder bodies, in about 2 seconds.
- `workspace_sqlx_sql_formats_only_identifiers` covers every crate that depends on `sqlx`: `sqlx::query*` / `raw_sql` calls, plus `Executor` methods called with a string. The last run found 225 call sites in about 2 seconds.

The SQL argument is traced as for Oracle: through literals, constants, approved builders and locals. A `format!` hole is accepted when it is one of these:

- an identifier helper, a literal helper or an approved builder;
- a registered validated field;
- a constant;
- an integer expression.

Integer expressions are literals, numeric casts, arithmetic, `T::from`, `len()` and similar, and a parameter, `let` or closure parameter with a numeric type. They also include a struct or enum field whose declared type is numeric. That includes generic substitution, so `Chunk<i64>`'s `upper: Option<T>` counts, and `Option<N>` counts too. A function whose every definition returns a number also counts. A hole inside `'...'` must be a fixed literal or an integer; any other value there is flagged, because it needs a literal helper. Fixed text is never flagged in Doris mode: there is no shared pool to bloat.

List rule: in a registered builder, a sink, or any function with a driver call site, the lint flags a `.join(" OR ")` or a word `IN (` followed by a hole. The function must have an entry in `DORIS_LIST_CAPS`, its body must name the cap constant, and the constant must evaluate to at most 256. The entries today:

- reconcile `doris_keys_sql`: `DORIS_KEY_RANGES_PER_QUERY`, which equals `MAX_SQL_LIST_ITEMS`;
- console `delete_hashes`: `DELETE_CHUNK`;
- state store `get_many`: `CONFIG_GET_MANY_MAX`.

Fixture code (test files and `#[cfg(test)]` items) counts call sites but is not checked in Doris and sqlx mode, because its SQL carries only test-generated names and values. Oracle still checks fixtures. Exceptions would go in `allowlist_doris.toml` and `allowlist_sqlx.toml`, which use the same format as the Oracle allowlist. Both files are empty: every finding was fixed in code or covered by a registry entry with a reason.

Fixtures:

- `bad_doris.rs` checks that the lint flags each of these:
  - a value in quotes;
  - a raw identifier;
  - a hand-escaped value;
  - an unquoted string value;
  - an unbounded `IN` list;
  - an unbounded `OR` chain;
  - a cap of 1000.
- `bad_sqlx.rs` checks a value in quotes, a raw table name and an `Executor` call with a value.
- `good_doris.rs` and `good_sqlx.rs` cover the accepted patterns and assert their exact call-site counts.
- Each registry entry must exist where it says, so a renamed function fails the test.

## Fixes found by the lint

- **dse-state-doris.** The session `DELETE ... IN (...)` chunked by 500. It now chunks by 256 (`DELETE_CHUNK = MAX_SQL_LIST_ITEMS`). `get_many` chunks by the named cap `CONFIG_GET_MANY_MAX`.
- **dse-sink-doris `ddl.rs`.** Table `PROPERTIES` values were placed between `"..."` unescaped, and one of them is the configurable sequence column name. They now go through `property_literal`.
- **dse-sink-doris, other files.**
  - The rename comment, the VARIANT key cast and the apply `__dse_op` value use a literal helper instead of inline escaping.
  - The log-sink partition and timestamp bounds use `date_literal` / `datetime_literal` instead of `'{text}'` and slicing.
  - `SHOW PROC '/transactions/{id}'` parses the DbId as `u64`.
  - The apply-SQL closures became small registered functions.
- **dse-purge-doris.** Key bounds are a typed `KeyLiteral` (`serial(i128)`, or `text(&str)` via `string_literal`) instead of a pre-rendered `&str`. Table properties use `prop_literal`.
- **dse-reconcile.**
  - Time-mode `WHERE` uses `date_literal` / `datetime_literal`, and the time zone uses `string_literal`.
  - `DORIS_KEY_RANGES_PER_QUERY` is now `MAX_SQL_LIST_ITEMS`, with a `debug_assert!` in `doris_keys_sql`.
- **dse-dq.** The zero-value literal of the canonical field uses `string_literal`.
- **sqlx.** The PostgreSQL schema name reaches `SET search_path` / `CREATE SCHEMA` only through `validate_pg_schema` (`[A-Za-z_][A-Za-z0-9_]*`, at most 63 bytes). The lint now registers it as the identifier helper.
