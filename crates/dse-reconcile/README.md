# dse-reconcile

Core of the Reconcile job (docs/design.md 2.3): the safety net behind the CDC hole tracker.
It compares a serial range of the Oracle CDC table with the Doris log table and reports
exactly which `(serial_id, op)` keys the log is missing.

## How it compares

1. Both sides are read as sets of **distinct** `(serial_id, op)` keys. The log is
   at-least-once and may hold duplicates, so counts are `COUNT(*)` over `SELECT DISTINCT`.
2. One query per side digests the range by bucket (`bucket_size` serials): distinct key count
   plus a checksum: per key `x = ((serial mod P) * A + ascii(op) * B) mod P`, then `x^5 mod P`
   (P = 2^31 - 1), summed. Same count and checksum: the bucket matches. The fifth power
   matters: with a linear term, a missing pair and an extra pair with the same serial sum
   (1169 D + 1362 I vs 1156 I + 1375 D, found by the property test) cancel out.
3. A differing bucket where one side is empty is settled from the counts alone: the whole
   range is missing (log empty), pending (log empty and the range is all pending) or extra
   (Oracle empty).
4. Other differing buckets are split into `fanout` sub-buckets and digested again until they are
   at most `leaf_width` serials wide; then both sides' keys are fetched and diffed.
   Buckets are batched: up to `max_probes_per_query` digests (`UNION ALL`) or
   `max_leaf_width_per_query` serials of key ranges per query, lowest serials first.
5. `max_queries` caps a run (both sides counted). Whatever is still differing when the budget
   runs out is reported as `unresolved` and goes to `repull` whole. Re-pulling is safe: the log
   accepts duplicates.

Defaults: bucket size is the caller's (10,000 suits most tables), `fanout` 16, `leaf_width`
1,024, `max_queries` 24. A bucket of 10,000 with a few lost keys costs one digest pair and one
key pair (4 queries).

## Input and output

- `ReconcileBinding`: Oracle owner, CDC table and `CdcColumnNames`; Doris database, log table
  and `MetaColumnNames` (serial id, op and, with `log_epoch`, the epoch column are looked up
  there, never hard-coded).
- `ReconcileRequest`: `[from, to)` (normally the last fully reconciled point to the applied
  high watermark + 1), bucket size, applied high watermark, open holes (inclusive spans,
  `from_tracker` copies them from `cdc_holes::Tracker`), the Oracle purge bound and limits.
- `ReconcileReport` (serde):
  - `matched` buckets (count and merged ranges);
  - `missing_keys` / `missing_ranges`: in Oracle, not in the log, at or below the high
    watermark and outside open holes;
  - `pending_keys` / `pending_ranges`: not in the log yet but above the high watermark or in an
    open hole, so the CDC reader has not had them; not an error;
  - `extra_keys` / `extra_ranges`: in the log, not in Oracle; reported only, nothing is deleted;
  - `unresolved`: still differing when the query budget ran out;
  - `repull`: missing and unresolved serial ranges, merged, for CdcCatchup;
  - `reconciled_through` (exclusive): every serial below it matched or was purged. It never
    passes the lowest open hole, the high watermark + 1, or anything missing, pending or
    unresolved. Extra rows do not hold it back.
  - `skipped_purged`: the part of the range below the purge bound, which is never compared, so
    purged rows are never reported as missing (or log rows as extra).

Sides implement `KeySide` (`digests`, `keys`; one query each): `OracleCdcSide` (one
connection for the run, queries on the blocking pool), `DorisLogSide` (`mysql_async` pool) and
`testing::MemSide` for tests.

Not built here: scheduling (every 1–5 minutes per table), persisting the reconciled point, the
daily whole-day pass and handing `repull` to CdcCatchup; those belong to `dse-engine`.

## Tests

- `cargo test -p dse-reconcile`: SQL generation with non-default names, the engine against
  in-memory sides, and property tests (random keys, gaps, duplicates, extras, holes, high
  watermark, purge bound, bucket shape): with enough budget every gap and extra is found
  exactly and nothing else is reported; with a tight budget everything reported is true and no
  missing key is left out of `repull`. `tests/no_meta_names.rs` guards against default
  metadata column names in this crate.
- Container IT (Oracle needs the Instant Client, so it runs in `ora2doris-dev`; random
  `DSE_IT_*` Oracle users and a `dse_it_recon_*` Doris database, both dropped afterwards):

  ```sh
  DSE_DORIS_MYSQL_HOST=doris-fe DSE_DORIS_MYSQL_PORT=9030 DSE_DORIS_USER=root DSE_DORIS_PASSWORD= \
  crates/dse-source-oracle/it/with-oracle-users.sh dev/it/run-oracle-it.sh dse-reconcile
  ```
