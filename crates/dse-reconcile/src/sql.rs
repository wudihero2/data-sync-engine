//! SQL for both sides. Only numbers are inlined (serial bounds, widths, constants);
//! identifiers are validated and quoted.

use crate::{
    CHECKSUM_HIGH_MUL, CHECKSUM_MOD, CHECKSUM_OP_MUL, CHECKSUM_SERIAL_MUL, Probe, ReconcileBinding,
    SerialRange,
};
use dse_core::meta_columns::MetaColumn;
use dse_core::{Error, Result};
use dse_source_oracle::config::quote_ident as quote_oracle;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Dialect {
    Oracle,
    Doris,
}

/// A table holding `(serial, op)` keys, with quoted names and an optional extra filter.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct KeyTable {
    pub dialect: Dialect,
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
            dialect: Dialect::Oracle,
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
        let filter = match b.log_epoch {
            Some(e) => Some(format!(
                "{} = {e}",
                quote_doris(b.meta_names.name(MetaColumn::Epoch))?
            )),
            None => None,
        };
        Ok(Self {
            dialect: Dialect::Doris,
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
    pub fn digest_sql(&self, probes: &[Probe]) -> String {
        let branches: Vec<String> = probes
            .iter()
            .enumerate()
            .map(|(i, p)| {
                let a = p.range.start;
                let w = p.width.max(1);
                let bucket = match self.dialect {
                    Dialect::Oracle => format!("TRUNC((ks - {a}) / {w})"),
                    Dialect::Doris => format!("(ks - {a}) DIV {w}"),
                };
                let m = CHECKSUM_MOD;
                let high = match self.dialect {
                    Dialect::Oracle => format!("TRUNC(ks / {m})"),
                    Dialect::Doris => format!("(ks DIV {m})"),
                };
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

    /// One query: distinct `(serial, op)` keys in the ranges.
    pub fn keys_sql(&self, ranges: &[SerialRange]) -> String {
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
        let sql = t.digest_sql(&probes);
        assert!(sql.contains(
            "FROM \"MFG\".\"LOT_HIST_CDC\" WHERE \"CHG_NO\" >= 100 AND \"CHG_NO\" < 200"
        ));
        assert!(sql.contains("SELECT DISTINCT \"CHG_NO\" AS ks, \"CHG_KIND\" AS ko"));
        assert!(sql.contains("TRUNC((ks - 300) / 1)"));
        assert!(sql.contains("MOD(TRUNC(ks / 2147483647), 2147483647)"));
        assert_eq!(sql.matches(" UNION ALL ").count(), 1);
        assert!(!sql.contains("chg_epoch"));
        let keys = t.keys_sql(&[SerialRange::new(1, 5), SerialRange::new(9, 10)]);
        assert_eq!(
            keys,
            "SELECT DISTINCT \"CHG_NO\", \"CHG_KIND\" FROM \"MFG\".\"LOT_HIST_CDC\" WHERE \
             ((\"CHG_NO\" >= 1 AND \"CHG_NO\" < 5) OR (\"CHG_NO\" >= 9 AND \"CHG_NO\" < 10))"
        );
    }

    #[test]
    fn doris_sql_uses_meta_names_and_epoch() {
        let t = KeyTable::doris(&binding()).unwrap();
        let sql = t.digest_sql(&[Probe {
            range: SerialRange::new(0, 1000),
            width: 100,
        }]);
        assert!(sql.contains(
            "SELECT DISTINCT `chg_serial` AS ks, `chg_op` AS ko FROM `log`.`mfg__lot_hist`"
        ));
        assert!(sql.contains("AND `chg_epoch` = 2) d0) e0 GROUP BY (ks - 0) DIV 100"));
        assert!(sql.contains("MOD((ks DIV 2147483647), 2147483647)"));
        let keys = t.keys_sql(&[SerialRange::new(7, 8)]);
        assert!(
            keys.ends_with("WHERE ((`chg_serial` >= 7 AND `chg_serial` < 8)) AND `chg_epoch` = 2")
        );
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
