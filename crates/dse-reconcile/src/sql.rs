//! SQL for both sides. Oracle binds range values; Doris inlines numeric bounds.
//! Identifiers are validated and quoted.

use crate::{
    CHECKSUM_HIGH_MUL, CHECKSUM_MOD, CHECKSUM_OP_MUL, CHECKSUM_SERIAL_MUL, Probe, ReconcileBinding,
    SerialRange, merge_ranges,
};
use dse_core::meta_columns::MetaColumn;
use dse_core::{Error, Result};
use dse_source_oracle::config::quote_ident as quote_oracle;

/// Leaves room below Doris FE's default expression-depth limit even for a
/// left-deep OR tree and the epoch filter.
pub(crate) const DORIS_KEY_RANGES_PER_QUERY: usize = dse_core::sql_literal::MAX_SQL_LIST_ITEMS;

/// Maximum `UNION ALL` branches in one Doris digest query (bounded <= 16 for FE parse load).
pub const DORIS_DIGEST_MAX_PROBES: usize = 8;

/// Maximum probes in one Oracle digest query (`padded_batches` buckets `&[1, 4, 8]`).
pub const ORACLE_DIGEST_MAX_PROBES: usize = 8;

/// Maximum ranges in one Oracle key query (`RANGE_BIND_BUCKETS` `&[1, 4, 16]`).
pub const ORACLE_KEY_MAX_RANGES: usize = 16;

/// A table holding `(serial, op)` keys, with quoted names and an optional extra filter.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct KeyTable {
    pub table: String,
    pub serial: String,
    pub op: String,
    /// Extra condition ANDed to every scan (for example the log epoch).
    pub filter: Option<String>,
}

/// Validate and backtick-quote a Doris identifier.
pub fn quote_doris(ident: &str) -> Result<String> {
    if ident.is_empty() || ident.len() > 128 || ident.contains(['`', '\0']) {
        return Err(Error::InvalidInput(format!(
            "invalid Doris identifier '{ident}'"
        )));
    }
    Ok(format!("`{ident}`"))
}

impl KeyTable {
    /// The Oracle CDC table of a binding.
    pub fn oracle(b: &ReconcileBinding) -> Result<Self> {
        Ok(Self {
            table: format!(
                "{}.{}",
                quote_oracle(&b.oracle_owner)?,
                quote_oracle(&b.oracle_cdc_table)?
            ),
            serial: quote_oracle(&b.cdc_columns.serial_id)?,
            op: quote_oracle(&b.cdc_columns.op_type)?,
            filter: None,
        })
    }

    /// The Doris log table of a binding; metadata columns come from `meta_names`.
    pub fn doris(b: &ReconcileBinding) -> Result<Self> {
        Self::doris_from(b, crate::LogDates::default())
    }

    /// [`Self::doris`] restricted to log rows dated within `dates`, so Doris prunes the daily
    /// `cdc_date` partitions outside them (typed dates, never free text).
    pub fn doris_from(b: &ReconcileBinding, dates: crate::LogDates) -> Result<Self> {
        let mut parts = Vec::new();
        if let Some(e) = b.log_epoch {
            parts.push(format!(
                "{} = {e}",
                quote_doris(b.meta_names.name(MetaColumn::Epoch))?
            ));
        }
        for (op, d) in [(">=", dates.from), ("<=", dates.to)] {
            if let Some(d) = d {
                parts.push(format!(
                    "{} {op} {}",
                    quote_doris(b.meta_names.name(MetaColumn::CdcDate))?,
                    dse_core::sql_literal::date_literal(&d)
                ));
            }
        }
        let filter = if parts.is_empty() {
            None
        } else {
            Some(parts.join(" AND "))
        };
        Ok(Self {
            table: format!(
                "{}.{}",
                quote_doris(&b.doris_db)?,
                quote_doris(&b.doris_log_table)?
            ),
            serial: quote_doris(b.meta_names.name(MetaColumn::SerialId))?,
            op: quote_doris(b.meta_names.name(MetaColumn::Op))?,
            filter,
        })
    }

    fn range_pred(&self, r: SerialRange) -> String {
        format!("{s} >= {} AND {s} < {}", r.start, r.end, s = self.serial)
    }

    fn extra(&self) -> String {
        self.filter
            .as_ref()
            .map(|f| format!(" AND {f}"))
            .unwrap_or_default()
    }

    /// One query: per probe and sub-bucket, `COUNT` and checksum over the distinct keys.
    /// Columns: probe number, bucket number, key count, checksum.
    fn doris_digest_batch_sql(&self, batch: &[(usize, Probe)]) -> String {
        let branches: Vec<String> = batch
            .iter()
            .map(|&(i, p): &(usize, Probe)| {
                let a = p.range.start;
                let w = p.width.max(1);
                let bucket = format!("(ks - {a}) DIV {w}");
                let m = CHECKSUM_MOD;
                let high = format!("(ks DIV {m})");
                format!(
                    "SELECT {i} AS probe_no, {bucket} AS bucket_no, COUNT(*) AS key_cnt, \
                     SUM(MOD(MOD(MOD(kx * kx, {m}) * MOD(kx * kx, {m}), {m}) * kx, {m})) AS key_sum \
                     FROM (SELECT ks, MOD(MOD(ks, {m}) * {CHECKSUM_SERIAL_MUL} + MOD({high}, {m}) * {CHECKSUM_HIGH_MUL} + ASCII(ko) * {CHECKSUM_OP_MUL}, {m}) AS kx \
                     FROM (SELECT DISTINCT {s} AS ks, {o} AS ko FROM {t} WHERE {pred}{extra}) d{i}) e{i} \
                     GROUP BY {bucket}",
                    s = self.serial,
                    o = self.op,
                    t = self.table,
                    pred = self.range_pred(p.range),
                    extra = self.extra(),
                )
            })
            .collect();
        branches.join(" UNION ALL ")
    }

    /// Batched Doris digest queries, each with at most [`DORIS_DIGEST_MAX_PROBES`] `UNION ALL`
    /// branches, preserving each probe's original index as `probe_no`.
    pub fn doris_digest_queries(&self, probes: &[Probe]) -> Vec<String> {
        let numbered: Vec<(usize, Probe)> = probes.iter().copied().enumerate().collect();
        numbered
            .chunks(DORIS_DIGEST_MAX_PROBES)
            .map(|chunk| self.doris_digest_batch_sql(chunk))
            .collect()
    }

    /// One query: distinct `(serial, op)` keys in the ranges.
    fn doris_keys_sql(&self, ranges: &[SerialRange]) -> String {
        debug_assert!(ranges.len() <= DORIS_KEY_RANGES_PER_QUERY);
        let preds: Vec<String> = ranges
            .iter()
            .map(|r| format!("({})", self.range_pred(*r)))
            .collect();
        format!(
            "SELECT DISTINCT {s}, {o} FROM {t} WHERE ({preds}){extra}",
            s = self.serial,
            o = self.op,
            t = self.table,
            preds = preds.join(" OR "),
            extra = self.extra(),
        )
    }

    pub(crate) fn doris_key_queries(&self, ranges: &[SerialRange]) -> Vec<String> {
        merge_ranges(ranges.to_vec())
            .chunks(DORIS_KEY_RANGES_PER_QUERY)
            .map(|chunk| self.doris_keys_sql(chunk))
            .collect()
    }
}

/// The Oracle side batches probes into small, fixed statements with inactive
/// padding ranges. Deduplication includes the probe number for overlapping probes.
pub(crate) fn oracle_digest_queries(
    table: &KeyTable,
    probes: &[Probe],
) -> Vec<dse_source_oracle::sql::SqlQuery<u64>> {
    let numbered: Vec<_> = probes.iter().copied().enumerate().collect();
    dse_source_oracle::sql::padded_batches(&numbered, &[1, 4, 8]).scan(0usize, |offset, batch| {
        let mut binds = Vec::new();
        let mut branches = Vec::new();
        for (idx, (probe_no, probe)) in batch.into_iter().enumerate() {
            let n = binds.len() + 1;
            let hi = if *offset + idx < probes.len() { probe.range.end } else { probe.range.start };
            binds.extend([probe_no as u64, probe.range.start, hi, probe.width.max(1)]);
            branches.push(format!("SELECT :{n} AS probe_no, :{} AS lo, :{} AS hi, :{} AS width FROM dual", n+1, n+2, n+3));
        }
        *offset += branches.len();
        let m = CHECKSUM_MOD;
        let sql = format!(
            "WITH probes AS ({}), \
             key_rows AS (SELECT DISTINCT p.probe_no, p.lo, p.width, c.{s} AS ks, c.{o} AS ko \
             FROM probes p JOIN {t} c ON c.{s} >= p.lo AND c.{s} < p.hi), \
             hashes AS (SELECT probe_no, TRUNC((ks - lo) / width) AS bucket_no, \
             MOD(MOD(ks, {m}) * {CHECKSUM_SERIAL_MUL} + MOD(TRUNC(ks / {m}), {m}) * {CHECKSUM_HIGH_MUL} + ASCII(ko) * {CHECKSUM_OP_MUL}, {m}) AS kx FROM key_rows) \
             SELECT probe_no, bucket_no, COUNT(*), SUM(MOD(MOD(MOD(kx * kx, {m}) * MOD(kx * kx, {m}), {m}) * kx, {m})) \
             FROM hashes GROUP BY probe_no, bucket_no",
            branches.join(" UNION ALL "), s = table.serial, o = table.op, t = table.table,
        );
        Some((sql, binds))
    }).collect()
}

pub(crate) fn oracle_key_queries(
    table: &KeyTable,
    ranges: &[SerialRange],
) -> Vec<dse_source_oracle::sql::SqlQuery<u64>> {
    oracle_key_queries_limited(table, ranges, None)
}

pub(crate) fn oracle_key_queries_limited(
    table: &KeyTable,
    ranges: &[SerialRange],
    max_keys: Option<u64>,
) -> Vec<dse_source_oracle::sql::SqlQuery<u64>> {
    dse_source_oracle::sql::padded_batches(ranges, dse_source_oracle::sql::RANGE_BIND_BUCKETS)
        .map(|batch| {
            let s = &table.serial;
            let predicates = (0..batch.len())
                .map(|i| format!("({s} >= :{} AND {s} < :{})", 2 * i + 1, 2 * i + 2))
                .collect::<Vec<_>>()
                .join(" OR ");
            let mut binds: Vec<u64> = batch.iter().flat_map(|r| [r.start, r.end]).collect();
            let sql = match max_keys {
                Some(limit) => {
                    let limit_bind = binds.len() + 1;
                    binds.push(limit);
                    format!(
                        "SELECT DISTINCT {s}, {} FROM {} WHERE {predicates} \
                         ORDER BY {s}, {} FETCH FIRST :{limit_bind} ROWS ONLY",
                        table.op, table.table, table.op
                    )
                }
                None => format!(
                    "SELECT DISTINCT {s}, {} FROM {} WHERE {predicates}",
                    table.op, table.table
                ),
            };
            (sql, binds)
        })
        .collect()
}

/// First character of a trimmed op value.
pub fn parse_op(raw: &str) -> Result<char> {
    raw.trim()
        .chars()
        .next()
        .ok_or_else(|| Error::Backend("empty op value".into()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use dse_core::meta_columns::MetaColumnNames;
    use dse_source_oracle::CdcColumnNames;

    fn binding() -> ReconcileBinding {
        ReconcileBinding {
            oracle_owner: "mfg".into(),
            oracle_cdc_table: "lot_hist_cdc".into(),
            cdc_columns: CdcColumnNames {
                serial_id: "CHG_NO".into(),
                op_type: "CHG_KIND".into(),
                created_at: "CHG_TS".into(),
            },
            doris_db: "log".into(),
            doris_log_table: "mfg__lot_hist".into(),
            meta_names: MetaColumnNames::with_overrides([
                (MetaColumn::SerialId, "chg_serial"),
                (MetaColumn::Op, "chg_op"),
                (MetaColumn::Epoch, "chg_epoch"),
            ])
            .unwrap(),
            log_epoch: Some(2),
        }
    }

    /// Review of GA-L1: a `group_commit = "sync"` log load has no label, so a retried load
    /// can leave duplicate `(serial, op)` rows in `log`. Every Doris reconcile query reads
    /// distinct keys before it counts or sums, so duplicates never show up as a mismatch.
    #[test]
    fn doris_queries_count_distinct_keys_so_log_duplicates_never_mismatch() {
        let t = KeyTable::doris(&binding()).unwrap();
        let probes: Vec<Probe> = (0..10)
            .map(|i| Probe {
                range: SerialRange::new(i * 100, i * 100 + 100),
                width: 10,
            })
            .collect();
        for sql in t.doris_digest_queries(&probes) {
            let branches = sql.split(" UNION ALL ").count();
            assert_eq!(sql.matches("COUNT(*)").count(), branches, "{sql}");
            assert_eq!(
                sql.matches("FROM (SELECT DISTINCT `chg_serial` AS ks, `chg_op` AS ko FROM ")
                    .count(),
                branches,
                "each COUNT(*) is over distinct keys: {sql}"
            );
        }
        for sql in t.doris_key_queries(&[SerialRange::new(1, 5), SerialRange::new(9, 10)]) {
            assert!(
                sql.starts_with("SELECT DISTINCT `chg_serial`, `chg_op` FROM "),
                "{sql}"
            );
        }
    }

    #[test]
    fn oracle_sql_uses_cdc_column_names() {
        let t = KeyTable::oracle(&binding()).unwrap();
        let probes = [
            Probe {
                range: SerialRange::new(100, 200),
                width: 10,
            },
            Probe {
                range: SerialRange::new(300, 305),
                width: 1,
            },
        ];
        let queries = oracle_digest_queries(&t, &probes);
        assert_eq!(queries.len(), 1);
        let (sql, binds) = &queries[0];
        assert!(sql.contains("c.\"CHG_NO\" >= p.lo AND c.\"CHG_NO\" < p.hi"));
        assert!(sql.contains("TRUNC((ks - lo) / width)"));
        assert!(sql.contains("MOD(TRUNC(ks / 2147483647), 2147483647)"));
        assert_eq!(
            binds,
            &[
                0, 100, 200, 10, 1, 300, 305, 1, 1, 300, 300, 1, 1, 300, 300, 1
            ]
        );
        let keys = oracle_key_queries(&t, &[SerialRange::new(1, 5), SerialRange::new(9, 10)]);
        assert!(keys[0].0.contains("\"CHG_NO\" >= :1 AND \"CHG_NO\" < :2"));
        assert_eq!(keys[0].1, vec![1, 5, 9, 10, 9, 10, 9, 10]);
    }

    /// Oracle digest and key SQL passes the literal guard `OracleConn` runs in
    /// live debug builds; the checksum constants are on its allowlist.
    #[test]
    fn oracle_sql_passes_the_runtime_literal_guard() {
        use dse_source_oracle::sql_guard::{ALLOWED_NUMBERS, literal_issues};
        for c in [
            CHECKSUM_MOD,
            CHECKSUM_SERIAL_MUL,
            CHECKSUM_HIGH_MUL,
            CHECKSUM_OP_MUL,
        ] {
            assert!(
                ALLOWED_NUMBERS.iter().any(|(n, _)| *n == c.to_string()),
                "add {c} to sql_guard::ALLOWED_NUMBERS"
            );
        }
        let t = KeyTable::oracle(&binding()).unwrap();
        for count in [1, 3, 9, 40] {
            let ranges: Vec<_> = (0..count)
                .map(|n| SerialRange::new(n * 100, n * 100 + 7))
                .collect();
            let probes: Vec<_> = ranges
                .iter()
                .map(|&range| Probe { range, width: 3 })
                .collect();
            for (sql, _) in oracle_digest_queries(&t, &probes)
                .into_iter()
                .chain(oracle_key_queries(&t, &ranges))
                .chain(oracle_key_queries_limited(&t, &ranges, Some(10)))
            {
                assert!(literal_issues(&sql).is_empty(), "{sql}");
            }
        }
    }

    #[test]
    fn oracle_reconciliation_has_bounded_query_shapes() {
        let table = KeyTable::oracle(&binding()).unwrap();
        let mut digests = std::collections::BTreeSet::new();
        let mut keys = std::collections::BTreeSet::new();
        for count in 1..=200 {
            let ranges: Vec<_> = (90_000..90_000 + count)
                .map(|n| SerialRange::new(n * 10, n * 10 + 3))
                .collect();
            let probes: Vec<_> = ranges
                .iter()
                .copied()
                .map(|range| Probe { range, width: 2 })
                .collect();
            for (sql, binds) in oracle_digest_queries(&table, &probes) {
                assert!(binds.len() <= 32);
                assert_eq!(binds.len(), sql.matches(':').count());
                assert!(!sql.contains("900000"));
                digests.insert(sql);
            }
            for (sql, binds) in oracle_key_queries(&table, &ranges) {
                assert!(binds.len() <= 32);
                assert!(!sql.contains("900000"));
                keys.insert(sql);
            }
        }
        assert_eq!(digests.len(), 3);
        assert_eq!(keys.len(), 3);

        let mut limited_keys = std::collections::BTreeSet::new();
        for (i, count) in (1..=200).enumerate() {
            let ranges: Vec<_> = (90_000..90_000 + count)
                .map(|n| SerialRange::new(n * 10, n * 10 + 3))
                .collect();
            let limit = 500 + i as u64;
            for (sql, binds) in oracle_key_queries_limited(&table, &ranges, Some(limit)) {
                assert!(binds.len() <= 33);
                assert_eq!(binds.len(), sql.matches(':').count());
                assert!(sql.contains("FETCH FIRST :"));
                assert_eq!(binds.last(), Some(&limit));
                assert!(!sql.contains("900000"));
                assert!(!sql.contains(&limit.to_string()));
                limited_keys.insert(sql);
            }
        }
        assert_eq!(limited_keys.len(), 3);
    }

    #[test]
    fn doris_sql_uses_meta_names_and_epoch() {
        let t = KeyTable::doris(&binding()).unwrap();
        let queries = t.doris_digest_queries(&[Probe {
            range: SerialRange::new(0, 1000),
            width: 100,
        }]);
        assert_eq!(queries.len(), 1);
        let sql = &queries[0];
        assert!(sql.contains(
            "SELECT DISTINCT `chg_serial` AS ks, `chg_op` AS ko FROM `log`.`mfg__lot_hist`"
        ));
        assert!(sql.contains("AND `chg_epoch` = 2) d0) e0 GROUP BY (ks - 0) DIV 100"));
        assert!(sql.contains("MOD((ks DIV 2147483647), 2147483647)"));
        let keys = t.doris_keys_sql(&[SerialRange::new(7, 8)]);
        assert!(
            keys.ends_with("WHERE ((`chg_serial` >= 7 AND `chg_serial` < 8)) AND `chg_epoch` = 2")
        );
    }

    /// The log is partitioned by its date column: a known lower date bound prunes old partitions
    /// in both the digest and the key queries.
    #[test]
    fn doris_sql_prunes_log_partitions_with_a_date_lower_bound() {
        let from = chrono::NaiveDate::from_ymd_opt(2026, 12, 20).unwrap();
        let date_col = binding().meta_names.name(MetaColumn::CdcDate).to_string();
        let tail = format!(
            "AND `chg_epoch` = 2 AND `{date_col}` >= '2026-12-20' AND `{date_col}` <= '2026-12-25'"
        );
        let t = KeyTable::doris_from(
            &binding(),
            crate::LogDates {
                from: Some(from),
                to: chrono::NaiveDate::from_ymd_opt(2026, 12, 25),
            },
        )
        .unwrap();
        let digest = &t.doris_digest_queries(&[Probe {
            range: SerialRange::new(0, 1000),
            width: 100,
        }])[0];
        assert!(digest.contains(&tail), "{digest}");
        let keys = t.doris_keys_sql(&[SerialRange::new(7, 8)]);
        assert!(keys.ends_with(&tail), "{keys}");
        // Without a bound the statements are unchanged.
        let plain = KeyTable::doris_from(&binding(), crate::LogDates::default()).unwrap();
        assert_eq!(plain, KeyTable::doris(&binding()).unwrap());
    }

    #[test]
    fn doris_digest_queries_batch_union_all_branches() {
        let t = KeyTable::doris(&binding()).unwrap();
        let probes: Vec<_> = (0..64)
            .map(|i| Probe {
                range: SerialRange::new(i * 100, (i + 1) * 100),
                width: 10,
            })
            .collect();
        let queries = t.doris_digest_queries(&probes);
        assert_eq!(queries.len(), 64usize.div_ceil(DORIS_DIGEST_MAX_PROBES));
        for (batch_idx, sql) in queries.iter().enumerate() {
            let branches = sql.matches(" UNION ALL ").count() + 1;
            assert!(branches <= DORIS_DIGEST_MAX_PROBES);
            assert!(branches <= 16);
            let first_probe = batch_idx * DORIS_DIGEST_MAX_PROBES;
            assert!(sql.contains(&format!("SELECT {first_probe} AS probe_no")));
        }
        assert!(t.doris_digest_queries(&[]).is_empty());
    }

    #[test]
    fn doris_key_queries_bound_sparse_ranges_and_merge_touching_ranges() {
        let table = KeyTable::doris(&binding()).unwrap();
        let sparse: Vec<_> = (0..32_768)
            .map(|i| SerialRange::new(i * 2, i * 2 + 1))
            .collect();
        let queries = table.doris_key_queries(&sparse);
        assert_eq!(queries.len(), 128);
        for (sql, chunk) in queries
            .iter()
            .zip(sparse.chunks(DORIS_KEY_RANGES_PER_QUERY))
        {
            assert_eq!(sql.matches(" OR ").count(), chunk.len() - 1);
            assert!(sql.ends_with("AND `chg_epoch` = 2"));
            for range in chunk {
                assert!(sql.contains(&format!(
                    "(`chg_serial` >= {} AND `chg_serial` < {})",
                    range.start, range.end
                )));
            }
        }

        let touching: Vec<_> = (0..32_768)
            .rev()
            .map(|i| SerialRange::new(i, i + 1))
            .collect();
        let merged = table.doris_key_queries(&touching);
        assert_eq!(merged.len(), 1);
        assert!(merged[0].contains("(`chg_serial` >= 0 AND `chg_serial` < 32768)"));
        assert!(!merged[0].contains(" OR "));
        assert!(table.doris_key_queries(&[]).is_empty());
    }

    #[test]
    fn rejects_bad_identifiers() {
        let mut b = binding();
        b.oracle_cdc_table = "X; DROP".into();
        assert!(KeyTable::oracle(&b).is_err());
        let mut b = binding();
        b.doris_log_table = "a`b".into();
        assert!(KeyTable::doris(&b).is_err());
        assert_eq!(parse_op(" U ").unwrap(), 'U');
        assert!(parse_op("  ").is_err());
    }
}
