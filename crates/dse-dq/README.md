# `dse-dq` — Data-Quality Verification Checks

Implements the [`dse_core::traits::DqCheck`] contract for `data-sync-engine` (`docs/design.md` sections 2.3 and 13.1; `docs/schema.md` section 4.3).

## Checks

| `check_kind` | What it compares | Notes |
|---|---|---|
| `source_vs_raw_count` | Oracle `COUNT(*)` vs Doris raw `COUNT(*) WHERE __is_deleted = 0` | Classifies deltas within the unapplied CDC range as `lag` |
| `source_vs_raw_fingerprint` | Per-UK-segment `(row_count, SUM(md5_u64(canonical_row)))` on Oracle vs Doris raw (`__is_deleted = 0`) | Drills down into mismatched segments to report `missing_in_raw`, `extra_in_raw`, and `value_diff` keys (capped by `max_diff_keys`) |
| `cdc_vs_log` | Per `(FLOOR(SERIAL_ID / bucket_size), OP_TYPE)` `COUNT(DISTINCT SERIAL_ID \|\| '\|' \|\| OP_TYPE)` | Tolerates at-least-once duplicates in Doris `log`; classifies mismatches in buckets overlapping `> log_hw` or active open holes as `lag` |

## Canonical Value Normalisation Rules

Both Oracle SQL (`STANDARD_HASH(..., 'MD5')`), Apache Doris SQL (`MD5(...)`), and Rust drill-down (`normalize::normalize_value`) reduce every column value to the **exact same UTF-8 token** before hashing so identical logical values hash identically across engines.

### 1. NULL and Empty-String Tagging
- Every column value is prefixed with a 1-byte nullability tag:
  - `NULL` -> `"N"`
  - Non-`NULL` -> `"V"` + canonical text
- **Oracle empty-string alignment** (`NormOptions::empty_string_is_null = true`, default): Oracle treats `''` as `NULL` in `VARCHAR2`/`CHAR`. After string trimming, an empty string `""` on Doris is also mapped to `"N"` so Oracle `NULL` and Doris `""` hash identically.

### 2. Numbers (`Integer`, `Decimal { precision, scale }`, `Float`)
- **Integer**: minimal base-10 integer without `+`, without leading zeros, with `"-0"` normalized to `"0"` and trailing `.000` stripped.
  - Oracle: `TO_CHAR(col, 'TM9')`
  - Doris: `CAST(col AS STRING)`
- **Decimal (`scale > 0`)**: fixed `scale` decimal digits with a single leading `0` for values in `(-1, 1)`, no `+`, and negative zero normalized to `0.00...0`.
  - Examples (`scale = 4`): `.5` / `+0.5` / `0.5000` -> `"0.5000"`, `-0.00` -> `"0.0000"`, `12.34` -> `"12.3400"`.
  - Oracle: `TO_CHAR(col, 'FM99...90.00...0')` (with explicit `WHEN col = 0` guard)
  - Doris: `CAST(CAST(col AS DECIMAL(p, s)) AS STRING)`
- **Decimal (`scale = 0`)**: formatted identically to `Integer`.
- **Float (`BINARY_FLOAT` / `BINARY_DOUBLE` / `FLOAT` / `DOUBLE`)**: rounded to `NormOptions::float_scale` (default `6`) fixed decimal places, with `-0` normalized to `0.000000` and special values `"NaN"`, `"Inf"`, `"-Inf"` in Rust.

### 3. Dates and Timestamps in UTC (`DateTimeUtc { frac }`)
- All temporal values are normalized to **UTC**:
  - `frac == 0` (`DATE` / `DATETIME(0)`): `"YYYY-MM-DD HH:MM:SS"` (19 chars)
  - `frac > 0` (`TIMESTAMP(n)` / `DATETIME(6)`): `"YYYY-MM-DD HH:MM:SS.ffffff"` (26 chars, zero-padded to 6 microsecond digits)
- **Oracle**:
  - When `source_timezone` is `UTC` / `Etc/UTC`, formatted directly with `TO_CHAR(..., 'YYYY-MM-DD HH24:MI:SS[.FF6]')`.
  - Otherwise (e.g. `Asia/Taipei`), converted via `SYS_EXTRACT_UTC(FROM_TZ(CAST(col AS TIMESTAMP(6)), '<source_timezone>'))`.
  - In Rust drill-down (`ValueOrigin::OracleLocal`), DST fall-back ambiguity chooses the earlier instant (`chrono_tz::Tz::from_local_datetime(...).earliest()`, matching `docs/design.md` section 1.3).
- **Doris**:
  - Every MySQL session executes `SET time_zone = '+00:00'` upon acquisition (Doris `raw`/`log` timestamps are stored in UTC per `docs/schema.md`).
  - Formatted via `DATE_FORMAT(col, '%Y-%m-%d %H:%i:%s')` (plus `'.' || LPAD(CAST(MICROSECOND(col) AS STRING), 6, '0')` when `frac > 0`).

### 4. Strings and Trimming Rules (`String` and `NationalString`)
- **Fixed-width `CHAR` / `NCHAR` (`fixed_char = true`)**: Oracle right-pads `CHAR(n)` with ASCII spaces (`' '`). Trailing ASCII spaces are **always** right-trimmed (`RTRIM(col, ' ')` on Oracle, `RTRIM(col)` on Doris; or full `TRIM` when `varchar_trim = TrimBoth`). A value consisting only of spaces becomes empty and maps to `"N"` when `empty_string_is_null = true`.
- **Variable-length `VARCHAR2` / `NVARCHAR2` / `VARCHAR` / `STRING` (`fixed_char = false`)**: governed by `NormOptions::varchar_trim`:
  - `None` (default): preserve exact spaces.
  - `RightTrim`: strip trailing ASCII spaces.
  - `TrimBoth`: strip leading and trailing ASCII spaces.

### 5. Booleans (`Bool`)
- Normalized to `"V1"` (`1`, `true`) or `"V0"` (`0`, `false`).

### 6. Row Framing and Order-Independent Segment Fingerprint
- Columns are ordered deterministically: all UK columns first, followed by all value columns.
- Canonical tokens are joined with ASCII Unit Separator (`0x1F`):
  - Oracle: canonical tokens in the same character set, separated by the unit separator
  - Doris: `CONCAT(f1, CHAR(31), f2, ...)`
- Each row's hash is the first **64 bits** (16 hex chars, big-endian unsigned integer) of `MD5(UTF-8 payload)`:
  - Oracle: convert the national payload to `AL32UTF8` bytes with `UTL_I18N.STRING_TO_RAW`, then take the first 16 hex digits of `STANDARD_HASH(..., 'MD5')`
  - Doris: `CAST(CONV(SUBSTR(MD5(payload), 1, 16), 16, 10) AS LARGEINT)`
  - Rust: `normalize::md5_u64_prefix(payload)`
- A segment's fingerprint is `(COUNT(*), SUM(row_hash))` accumulated in 128-bit integer arithmetic (Oracle `NUMBER(38)` / Doris `LARGEINT` / Rust `u128`), which is exact and completely **order-independent**.

Oracle caches the database character set per connector. On AL32UTF8 the
normal hash path uses native SQL strings, converting national tokens with
`TO_CHAR`. On other charsets, ASCII numeric and temporal payloads use native
hashing and character payloads use `UTL_I18N.STRING_TO_RAW`. SQL RAW is limited
to 2,000 bytes with `MAX_STRING_SIZE=STANDARD`.

On a scalar size error, the query retries once with LOB concatenation. Oracle
`STANDARD_HASH` rejects LOB arguments. On AL32UTF8 the wide path wraps the
payload in a single-element JSON array and extracts the original string as
`VARCHAR2(32767)` before hashing. Other database charsets use a statement-local
function to convert the national LOB to UTF-8 RAW. Values exceeding the scalar
or conversion buffer limit fail the check.

## UK Segmentation
- **Single integer UK**: samples boundary values from Oracle using `dse-source-oracle`'s `build_sample_block_ntile_sql` (falling back to exact `NTILE` on small tables) and feeds them into `dse_core::chunking::from_samples` to produce gapless half-open segments.
- **Composite or non-integer UK**: splits the 32-bit MD5 key hash space `[0, 2^32)` evenly via `dse_core::chunking::from_samples`.

## Lag Classification Rule
At check time, `DqEngine` captures `CdcPosition { oracle_max_serial, log_hw_serial, applied_hw_serial, open_holes }` (combining an optional `CdcPositionProvider` with live `MAX(SERIAL_ID)` / `MAX(__serial_id)` queries) and persists it in `dq_result.at_position`:
- `source_vs_raw_count`: if `oracle_count != raw_count`, counts unapplied CDC events (`SERIAL_ID > applied_hw` or in `open_holes`); if `|delta| <= pending_events`, classifies as `lag`, otherwise `diff`.
- `source_vs_raw_fingerprint`: queries distinct canonical UKs in the unapplied Oracle CDC range; if every differing key is present in that pending set (and drill-down was not truncated), classifies as `lag`, otherwise `diff`.
- `cdc_vs_log`: any mismatched `(bucket_id, op_type)` whose bucket overlaps `> log_hw` (with `oracle >= doris`) or contains an open hole is classified as `lag`; if all mismatches are `lag`, the check reports `lag`, otherwise `diff`.

## Result Sinks (`DqResultSink`)
- `InMemoryDqResultSink`: thread-safe in-memory store for unit tests and leader-memory mode.
- `PgDqResultSink`: PostgreSQL `dq_result` table matching `docs/schema.md` section 4.3 (`migrations/001_dq_result.sql`), initialized under an advisory transaction lock via `sqlx::PgPool`.

## Running Tests

```sh
# Unit & property tests (no external databases required)
cargo test -p dse-dq

# Full Oracle + Doris integration tests (inside Linux container with Instant Client)
DSE_ORACLE_DSN=oracle:1521/FREEPDB1 \
DSE_ORACLE_USER=DSE_IT_DQ_READER \
DSE_ORACLE_PASSWORD=<reader_pw> \
DSE_ORACLE_OWNER=DSE_IT_DQ_MFG \
DSE_ORACLE_OWNER_PASSWORD=<owner_pw> \
DSE_DORIS_MYSQL_HOST=doris-fe \
DSE_DORIS_MYSQL_PORT=9030 \
DSE_DORIS_USER=root \
./dev/it/run-oracle-it.sh dse-dq
```
