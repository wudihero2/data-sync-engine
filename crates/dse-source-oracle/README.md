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

## Tests

- Unit and property tests: `cargo test -p dse-source-oracle` (type mapping, decimal parsing,
  DST gaps and overlaps in several zones, SQL generation, schema building).
- Container IT (macOS has no Instant Client). Creates random `DSE_IT_*` users in the running
  `oracle` container with `sqlplus / as sysdba` inside it (no admin password is read), runs the
  tests in `ora2doris-dev`, and drops the users:

  ```sh
  crates/dse-source-oracle/it/with-oracle-users.sh dev/it/run-oracle-it.sh dse-source-oracle
  ```
