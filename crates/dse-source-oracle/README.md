# dse-source-oracle

Oracle source: metadata, chunk planning and readers that return Arrow `RecordBatch`es.

## Source description (`SourceSchema`)

`SourceSchema::from_table_meta(&TableMeta, tz, &SourceSchemaOptions)` (or
`OracleClient::source_schema`) builds what the engine needs about one source table:

- ordered columns (Oracle `COLUMN_ID` order) with Oracle type, Arrow type, Doris DDL type and
  nullability;
- the unique key: the PK, else the first unique constraint, or a chosen UK that must match a
  PK, unique constraint or unique index (`unique_key_origin` says which);
- the source IANA timezone;
- optionally the CDC table (`with_cdc_table`), checked to contain every source column with the
  same Oracle type plus the serial id, op and created-at columns (Oracle names configurable
  through `CdcColumnNames`, default `SERIAL_ID`, `OP_TYPE`, `CDC_CREATED_AT`).

### Type mapping

| Oracle | Arrow | Doris |
|---|---|---|
| `NUMBER(p,0)`, p ≤ 18 | `Int64` | `INT` (p ≤ 9) / `BIGINT` |
| `NUMBER(p,0)`, 19 ≤ p ≤ 38 | `Decimal128(p,0)` | `DECIMAL(p,0)` |
| `NUMBER(p,s)`, 0 < s ≤ p | `Decimal128(p,s)` | `DECIMAL(p,s)` |
| `NUMBER(p,s)`, s > p | `Decimal128(s,s)` | `DECIMAL(s,s)` |
| `NUMBER(p,-k)` | `Decimal128(min(p+k,38),0)` | `DECIMAL(..,0)` |
| `NUMBER` (no precision) | `Decimal128(38,10)` | `DECIMAL(38,10)` |
| `INTEGER` / `NUMBER(*,0)` | `Decimal128(38,0)` | `DECIMAL(38,0)` |
| `FLOAT(b)`, `BINARY_DOUBLE` | `Float64` | `DOUBLE` |
| `BINARY_FLOAT` | `Float32` | `FLOAT` |
| `VARCHAR2`, `NVARCHAR2`, `CHAR`, `NCHAR` | `Utf8` | `VARCHAR(n×3)` or `STRING` |
| `DATE` | `Timestamp(µs, UTC)` | `DATETIME` |
| `TIMESTAMP[(n)]` [WITH [LOCAL] TIME ZONE] | `Timestamp(µs, UTC)` | `DATETIME(6)` |
| `RAW(n)` | `Binary` | `VARCHAR(n×2)` |
| LOB, `LONG`, `INTERVAL`, `ROWID`, `XMLTYPE` | refused | refused |

- Per-column override for `NUMBER` / `FLOAT`: `SourceSchemaOptions::number_overrides`
  (`Int64`, `Decimal { precision, scale }`, `Float64`). A value that does not fit the mapped
  type fails the read with a message naming the column and the override; nothing is rounded.
- `DATE` / `TIMESTAMP` are wall clocks in the source timezone and are converted to UTC. In a
  DST fall-back overlap the earlier instant is used and a `DstAmbiguityWarning` is returned; a
  wall clock inside a spring-forward gap fails the read. `TIMESTAMP WITH [LOCAL] TIME ZONE`
  is converted on the server with `SYS_EXTRACT_UTC` (exact, and avoids ORA-01805 from Instant
  Client / database time zone file differences). Nanoseconds are truncated to microseconds.
- `CHAR` padding is kept. Oracle stores `''` as NULL, so it reads as NULL.

## Arrow output

- Snapshot and incremental readers: `SourceSchema::arrow_schema()` (source columns only).
- CDC readers (`read_cdc_after_hw`, `read_cdc_holes`, `Serial` / `Holes` splits):
  `SourceSchema::cdc_arrow_schema()` = source columns (nullable), then serial id (`Int64`),
  op (`Utf8`) and created-at (`Timestamp(µs, UTC)`), named after the Oracle CDC columns and
  tagged with field metadata `dse:cdc = serial_id | op | cdc_created_at`
  (`MetaColumn::key`). Use `cdc_field_index(MetaColumn::X)` to find them.
- This crate never names an engine metadata column. The engine renames the role fields with
  `MetaColumnNames` (`rename_cdc_fields` does that and checks collisions with source columns);
  `tests/no_meta_names.rs` fails if a default physical metadata name appears in this crate.

## Purge (source side)

`purge` removes applied rows from a CDC table. Two methods:

- **Batched DELETE** below the safe bound and older than the retention window:
  `DELETE ... WHERE SERIAL_ID < :bound AND CDC_CREATED_AT < :cutoff AND ROWNUM <= :batch`,
  one commit per batch (`delete_batch_rows`, default 10,000; `max_delete_batches` caps a run).
- **TRUNCATE / DROP PARTITION** when the CDC table is partitioned (read from
  `ALL_TAB_PARTITIONS`). A partition is purged only if it is non-empty, its
  `MAX(SERIAL_ID)` is below the bound and its newest row is older than the cutoff. DROP is used
  only for interval partitions and only when asked (`PurgeMethod::DropPartition`); the range
  partition the interval starts from is truncated instead. DDL uses
  `UPDATE GLOBAL INDEXES`. `PurgeMethod::Auto` picks partitions when the table has them.

Safety. The caller passes `PurgeGuards`: the applied high watermark, the open hole starts and
the low watermarks of active DataInit / Replay jobs (`PurgeGuards::from_tracker` fills the first
two from `cdc_holes::Tracker`). Nothing at or above the minimum of these is purged. If any of
the three is missing (`None`; an empty list means "none open") the purge is refused with an
error naming the missing guard.

Flow:

1. `OracleClient::purge_preview(&schema, &PurgeRequest)` is read-only and returns a
   `PurgePlan` (serde) for the approval step: method, safe bound and which guard limits it,
   Oracle time and retention cutoff, estimated rows and DELETE batches, and per partition the
   row count, max serial, newest row and action (`truncate`, `drop`, or `skip` with a reason).
   `PurgePlan::summary()` is a one-line text form.
2. `OracleClient::purge_execute(&schema, &plan, &fresh_guards)` uses the lower of the plan's
   bound and the bound from guards taken at execution time. For partitions it takes
   `LOCK TABLE ... PARTITION ... IN EXCLUSIVE MODE NOWAIT`, re-reads the partition stats and
   skips (with a reason in `PurgeReport::skipped`) any partition that is locked, changed or no
   longer below the bound and cutoff. It never upgrades an approved TRUNCATE to DROP.

The purge user needs DELETE on the CDC table for the DELETE method; partition DDL on another
schema's table needs DROP ANY TABLE, so in practice run partition purges as the CDC table owner. `tests/oracle_purge_it.rs` covers a hole from an uncommitted transaction that
blocks the partition holding it, an active job low watermark that blocks everything, a fresh
hole appearing between preview and execution, batch limits, retention, and a reader without
privileges.

## Tests

- Unit and property tests: `cargo test -p dse-source-oracle` (type mapping, decimal parsing,
  DST gaps and overlaps in several zones, SQL generation, schema building).
- Container IT (macOS has no Instant Client). Creates random `DSE_IT_*` users in the running
  `oracle` container with `sqlplus / as sysdba` inside it (no admin password is read), runs the
  tests in `ora2doris-dev`, and drops the users:

  ```sh
  crates/dse-source-oracle/it/with-oracle-users.sh dev/it/run-oracle-it.sh dse-source-oracle
  ```
