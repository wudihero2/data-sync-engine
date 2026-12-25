//! Fixed-shape SQL of the key reconcile (docs/oracle-sql-audit.md, docs/doris-sql-audit.md).
//!
//! Oracle: every value is a bind. Per table there are at most 4 range predicates (`lo` / `hi`
//! present or not) × 2 fingerprint shapes (0 or `FANOUT - 1` bounds), 4 key-fetch shapes and 3
//! lookup shapes (bind buckets 16 / 64 / 256). Statements read only key columns, hinted to the
//! PK index by column list (`INDEX_RS_ASC` for a bounded range, `INDEX_FFS` for the whole key
//! space), so Oracle never visits the table.
//!
//! Doris: values reach the text only through [`doris_key_literal`] (integers or escaped string
//! literals); `OR` chains are capped by [`SOFT_DELETE_BATCH`].

use super::{DeleteStamp, FANOUT, KeyRange, KeyReconSpec, KeyVal, RawKey, SOFT_DELETE_BATCH};
use crate::sqlgen::{
    doris_col_field_sql, doris_fqn, doris_md5_u64_sql, doris_payload_sql, oracle_col_field_sql,
    oracle_fqn, oracle_md5_u64_sql, oracle_payload_sql, quote_doris_ident,
};
use dse_core::meta_columns::MetaColumn;
use dse_core::sql_literal::{datetime_literal, string_literal};
use dse_core::{Error, Result};
use dse_source_oracle::config::quote_ident as quote_oracle_ident;
use dse_source_oracle::sql::{IN_BIND_BUCKETS, SqlQuery};

/// Oracle bind of a key reconcile statement (key values, segment ids, row limits).
pub type KeyBinds = Vec<KeyVal>;

/// The PK index hint by its key column list: `INDEX_FFS` for the whole key space,
/// `INDEX_RS_ASC` for a bounded range.
fn oracle_index_hint(spec: &KeyReconSpec, range: &KeyRange) -> Result<String> {
    let cols = oracle_key_col_list(spec)?;
    Ok(if range.lo.is_none() && range.hi.is_none() {
        format!("/*+ INDEX_FFS(t ({cols})) */")
    } else {
        format!("/*+ INDEX_RS_ASC(t ({cols})) */")
    })
}

/// The PK probe hint (`INDEX_RS_ASC`): an `IN` list becomes an `INLIST ITERATOR` over index
/// probes. Unhinted, the optimizer picked an index fast full scan for a 64-key list on a
/// 40,000-row table (live `key_reconcile_it`).
fn oracle_probe_hint(spec: &KeyReconSpec) -> Result<String> {
    Ok(format!(
        "/*+ INDEX_RS_ASC(t ({})) */",
        oracle_key_col_list(spec)?
    ))
}

fn oracle_key_col_list(spec: &KeyReconSpec) -> Result<String> {
    Ok(spec
        .key_columns
        .iter()
        .map(|c| quote_oracle_ident(&c.name))
        .collect::<Result<Vec<_>>>()?
        .join(", "))
}

/// `WHERE` predicate on the leading column with binds starting at `:first`; pushes the binds.
fn oracle_range_pred(
    spec: &KeyReconSpec,
    range: &KeyRange,
    first: usize,
    binds: &mut KeyBinds,
) -> Result<String> {
    let k = quote_oracle_ident(&spec.key_columns[0].name)?;
    let mut preds = Vec::new();
    if let Some(lo) = &range.lo {
        binds.push(lo.clone());
        preds.push(format!("{k} >= :{}", first + preds.len()));
    }
    if let Some(hi) = &range.hi {
        binds.push(hi.clone());
        preds.push(format!("{k} < :{}", first + preds.len()));
    }
    Ok(if preds.is_empty() {
        String::new()
    } else {
        format!(" WHERE {}", preds.join(" AND "))
    })
}

fn check_bounds(bounds: &[KeyVal]) -> Result<()> {
    if !bounds.is_empty() && bounds.len() != FANOUT - 1 {
        return Err(Error::InvalidInput(format!(
            "key fingerprint takes 0 or {} bounds, got {}",
            FANOUT - 1,
            bounds.len()
        )));
    }
    Ok(())
}

/// Oracle `(seg, count, hash_sum)` of `range` cut at `bounds` (0 or `FANOUT - 1` binds; pad by
/// repeating the last bound). Segment ids are binds too, so the text depends only on the shape.
pub fn oracle_key_fingerprint_sql(
    spec: &KeyReconSpec,
    range: &KeyRange,
    bounds: &[KeyVal],
) -> Result<SqlQuery<KeyVal>> {
    check_bounds(bounds)?;
    let fqn = oracle_fqn(&spec.oracle_owner, &spec.oracle_table)?;
    let hint = oracle_index_hint(spec, range)?;
    let hash = oracle_md5_u64_sql(&oracle_payload_sql(&spec.key_columns, &spec.norm_opts)?);
    let k = quote_oracle_ident(&spec.key_columns[0].name)?;
    let mut binds: KeyBinds = Vec::new();
    let seg = if bounds.is_empty() {
        binds.push(KeyVal::Int(0));
        format!(":{}", binds.len())
    } else {
        let mut s = String::from("CASE");
        for (i, b) in bounds.iter().enumerate() {
            binds.push(b.clone());
            binds.push(KeyVal::Int(i as i64));
            s.push_str(&format!(
                " WHEN {k} < :{} THEN :{}",
                binds.len() - 1,
                binds.len()
            ));
        }
        binds.push(KeyVal::Int(bounds.len() as i64));
        s.push_str(&format!(" ELSE :{} END", binds.len()));
        s
    };
    let pred = oracle_range_pred(spec, range, binds.len() + 1, &mut binds)?;
    Ok((
        format!(
            "SELECT seg, COUNT(*) AS cnt, \
             TO_CHAR(NVL(SUM(h), 0), 'FM99999999999999999999999999999999999990') AS hash_sum \
             FROM (SELECT {hint} {seg} AS seg, {hash} AS h FROM {fqn} t{pred}) GROUP BY seg"
        ),
        binds,
    ))
}

/// Oracle canonical key tokens of `range`, at most `limit + 1` rows.
pub fn oracle_key_fetch_sql(
    spec: &KeyReconSpec,
    range: &KeyRange,
    limit: usize,
) -> Result<SqlQuery<KeyVal>> {
    let fqn = oracle_fqn(&spec.oracle_owner, &spec.oracle_table)?;
    let hint = oracle_index_hint(spec, range)?;
    let fields = spec
        .key_columns
        .iter()
        .map(|c| oracle_col_field_sql(c, &spec.norm_opts))
        .collect::<Result<Vec<_>>>()?
        .join(", ");
    let mut binds = Vec::new();
    let pred = oracle_range_pred(spec, range, 1, &mut binds)?;
    binds.push(KeyVal::Int(
        i64::try_from(limit + 1).map_err(|_| Error::Overflow)?,
    ));
    Ok((
        format!(
            "SELECT {hint} {fields} FROM {fqn} t{pred} FETCH FIRST :{} ROWS ONLY",
            binds.len()
        ),
        binds,
    ))
}

/// Oracle PK lookup of `keys` (canonical key tokens of the ones that exist), one statement per
/// bind bucket of 16 / 64 / 256 keys (the last key repeats as padding).
pub fn oracle_key_lookup_sql(
    spec: &KeyReconSpec,
    keys: &[super::Key],
) -> Result<Vec<SqlQuery<KeyVal>>> {
    let fqn = oracle_fqn(&spec.oracle_owner, &spec.oracle_table)?;
    let fields = spec
        .key_columns
        .iter()
        .map(|c| oracle_col_field_sql(c, &spec.norm_opts))
        .collect::<Result<Vec<_>>>()?
        .join(", ");
    let cols = spec
        .key_columns
        .iter()
        .map(|c| quote_oracle_ident(&c.name))
        .collect::<Result<Vec<_>>>()?;
    let width = cols.len();
    let hint = oracle_probe_hint(spec)?;
    let max = *IN_BIND_BUCKETS.last().expect("buckets");
    let mut out = Vec::new();
    for chunk in keys.chunks(max) {
        let size = *IN_BIND_BUCKETS
            .iter()
            .find(|&&n| n >= chunk.len())
            .expect("fitting bucket");
        let mut binds: KeyBinds = Vec::with_capacity(size * width);
        for i in 0..size {
            let key = chunk.get(i).unwrap_or(&chunk[chunk.len() - 1]);
            if key.len() != width {
                return Err(Error::InvalidInput("key width mismatch".into()));
            }
            binds.extend(key.iter().cloned());
        }
        let list = if width == 1 {
            format!(
                "{} IN ({})",
                cols[0],
                dse_source_oracle::sql::placeholders(size)
            )
        } else {
            let tuples = (0..size)
                .map(|i| {
                    let ph = (0..width)
                        .map(|j| format!(":{}", i * width + j + 1))
                        .collect::<Vec<_>>()
                        .join(", ");
                    format!("({ph})")
                })
                .collect::<Vec<_>>()
                .join(", ");
            format!("({}) IN ({tuples})", cols.join(", "))
        };
        out.push((
            format!("SELECT {hint} {fields} FROM {fqn} t WHERE {list}"),
            binds,
        ));
    }
    Ok(out)
}

// ---- Doris -----------------------------------------------------------------------------------

/// A key value as a Doris literal: an integer, or an escaped string literal.
pub fn doris_key_literal(v: &KeyVal) -> String {
    match v {
        KeyVal::Int(i) => i.to_string(),
        KeyVal::Str(s) => string_literal(s),
    }
}

fn doris_is_deleted(spec: &KeyReconSpec) -> Result<String> {
    quote_doris_ident(spec.meta_columns.name(MetaColumn::IsDeleted))
}

/// Live rows of `range`: `is_deleted = 0 AND <leading-key bounds>`.
fn doris_range_where(spec: &KeyReconSpec, range: &KeyRange) -> Result<String> {
    let k = quote_doris_ident(&spec.key_columns[0].name)?;
    let mut w = format!("{} = 0", doris_is_deleted(spec)?);
    if let Some(lo) = &range.lo {
        w.push_str(&format!(" AND {k} >= {}", doris_key_literal(lo)));
    }
    if let Some(hi) = &range.hi {
        w.push_str(&format!(" AND {k} < {}", doris_key_literal(hi)));
    }
    Ok(w)
}

/// Live rows of the whole table.
pub fn doris_live_count_sql(spec: &KeyReconSpec) -> Result<String> {
    let fqn = doris_fqn(&spec.doris_raw_db, &spec.doris_raw_table)?;
    Ok(format!(
        "SELECT COUNT(*) FROM {fqn} WHERE {} = 0",
        doris_is_deleted(spec)?
    ))
}

/// The first leading-key value of each of `parts` `NTILE` groups of the live keys of `range`.
/// With `sample_mod = Some(m)` only keys whose hash is divisible by `m` are sorted (a sample of
/// about `rows / m` keys); the scan still reads the range once.
pub fn doris_boundaries_sql(
    spec: &KeyReconSpec,
    range: &KeyRange,
    parts: usize,
    sample_mod: Option<u64>,
) -> Result<String> {
    let fqn = doris_fqn(&spec.doris_raw_db, &spec.doris_raw_table)?;
    let k = quote_doris_ident(&spec.key_columns[0].name)?;
    let mut w = doris_range_where(spec, range)?;
    if let Some(m) = sample_mod.filter(|m| *m > 1) {
        // Hash the whole canonical key: per row, not all-or-nothing per leading value.
        let payload = doris_payload_sql(&spec.key_columns, &spec.norm_opts)?;
        w.push_str(&format!(" AND ABS(MURMUR_HASH3_32({payload})) % {m} = 0"));
    }
    let parts = parts.clamp(1, super::MAX_SLICES as usize);
    Ok(format!(
        "SELECT CAST(MIN(k) AS STRING) AS b FROM (SELECT {k} AS k, NTILE({parts}) OVER (ORDER BY {k}) AS nt \
         FROM {fqn} WHERE {w}) t GROUP BY nt ORDER BY nt"
    ))
}

/// Doris `(seg, count, hash_sum)` of the live keys of `range` cut at `bounds`.
pub fn doris_key_fingerprint_sql(
    spec: &KeyReconSpec,
    range: &KeyRange,
    bounds: &[KeyVal],
) -> Result<String> {
    check_bounds(bounds)?;
    let fqn = doris_fqn(&spec.doris_raw_db, &spec.doris_raw_table)?;
    let k = quote_doris_ident(&spec.key_columns[0].name)?;
    let hash = doris_md5_u64_sql(&doris_payload_sql(&spec.key_columns, &spec.norm_opts)?);
    let seg = if bounds.is_empty() {
        "0".to_string()
    } else {
        let mut s = String::from("CASE");
        for (i, b) in bounds.iter().enumerate() {
            s.push_str(&format!(" WHEN {k} < {} THEN {i}", doris_key_literal(b)));
        }
        s.push_str(&format!(" ELSE {} END", bounds.len()));
        s
    };
    Ok(format!(
        "SELECT seg, COUNT(*) AS cnt, CAST(COALESCE(SUM(h), 0) AS STRING) AS hash_sum \
         FROM (SELECT {seg} AS seg, {hash} AS h FROM {fqn} WHERE {}) t GROUP BY seg",
        doris_range_where(spec, range)?
    ))
}

/// Canonical key tokens and the stored `seq` of the live keys of `range`, at most
/// `limit + 1` rows.
pub fn doris_key_fetch_sql(spec: &KeyReconSpec, range: &KeyRange, limit: usize) -> Result<String> {
    let fqn = doris_fqn(&spec.doris_raw_db, &spec.doris_raw_table)?;
    let fields = spec
        .key_columns
        .iter()
        .map(|c| doris_col_field_sql(c, &spec.norm_opts))
        .collect::<Result<Vec<_>>>()?
        .join(", ");
    let seq = quote_doris_ident(spec.meta_columns.name(MetaColumn::Seq))?;
    Ok(format!(
        "SELECT {fields}, CAST({seq} AS STRING) FROM {fqn} WHERE {} LIMIT {}",
        doris_range_where(spec, range)?,
        limit + 1
    ))
}

/// Column names of the raw table in table order (`information_schema`).
pub fn doris_raw_columns_sql(spec: &KeyReconSpec) -> Result<String> {
    // Validate the names like every other statement, then pass them as string literals.
    quote_doris_ident(&spec.doris_raw_db)?;
    quote_doris_ident(&spec.doris_raw_table)?;
    Ok(format!(
        "SELECT COLUMN_NAME FROM information_schema.columns WHERE TABLE_SCHEMA = {} \
         AND TABLE_NAME = {} ORDER BY ORDINAL_POSITION",
        string_literal(&spec.doris_raw_db),
        string_literal(&spec.doris_raw_table)
    ))
}

/// Soft delete of at most [`SOFT_DELETE_BATCH`] rows: `INSERT INTO raw SELECT` of each stored
/// live row whose key and `seq` still match, with `is_deleted = 1`, `deleted_at`, `op = 'D'`,
/// `mode = 'key_repair'`, `seq + 1`, one reserved `write_id` per row (`write_ids`, from the
/// worker's generator), `written_at = CURRENT_TIMESTAMP(6)`, this job and worker. All other
/// columns (source values, `serial_id`, `epoch`, ...) are copied unchanged. A row that changed
/// since it was read (another `seq`) matches nothing, and a version written later with a
/// higher `seq` replaces the delete (Doris sequence column).
pub fn doris_soft_delete_sql(
    spec: &KeyReconSpec,
    raw_columns: &[String],
    rows: &[RawKey],
    stamp: &DeleteStamp,
    write_ids: &[u64],
) -> Result<String> {
    if write_ids.len() != rows.len() {
        return Err(Error::InvalidInput(format!(
            "soft delete needs one write id per row ({} ids, {} rows)",
            write_ids.len(),
            rows.len()
        )));
    }
    if rows.is_empty() || rows.len() > SOFT_DELETE_BATCH {
        return Err(Error::InvalidInput(format!(
            "soft delete takes 1..={SOFT_DELETE_BATCH} rows, got {}",
            rows.len()
        )));
    }
    let fqn = doris_fqn(&spec.doris_raw_db, &spec.doris_raw_table)?;
    let m = &spec.meta_columns;
    let name = |c: MetaColumn| m.name(c).to_ascii_lowercase();
    let seq = quote_doris_ident(m.name(MetaColumn::Seq))?;
    let deleted_at = chrono::DateTime::from_timestamp_micros(stamp.deleted_at_us)
        .ok_or(Error::Overflow)?
        .naive_utc();
    if stamp.deleted_at_us < 0 {
        return Err(Error::Overflow);
    }
    let key_cols = spec
        .key_columns
        .iter()
        .map(|c| quote_doris_ident(&c.name))
        .collect::<Result<Vec<_>>>()?;
    let mut ors = Vec::with_capacity(rows.len());
    for r in rows.iter().take(SOFT_DELETE_BATCH) {
        if r.key.len() != key_cols.len() {
            return Err(Error::InvalidInput("key width mismatch".into()));
        }
        let mut conj: Vec<String> = key_cols
            .iter()
            .zip(&r.key)
            .map(|(c, v)| format!("{c} = {}", doris_key_literal(v)))
            .collect();
        let stored_seq: i128 = r.seq;
        conj.push(format!("{seq} = {stored_seq}"));
        ors.push(format!("({})", conj.join(" AND ")));
    }
    let mut cols = Vec::with_capacity(raw_columns.len());
    let mut exprs = Vec::with_capacity(raw_columns.len());
    let mut seen_seq = false;
    let mut seen_deleted = false;
    for c in raw_columns {
        let q = quote_doris_ident(c)?;
        let lc = c.to_ascii_lowercase();
        let expr = if lc == name(MetaColumn::IsDeleted) {
            seen_deleted = true;
            "1".to_string()
        } else if lc == name(MetaColumn::DeletedAt) {
            datetime_literal(&deleted_at)
        } else if lc == name(MetaColumn::Seq) {
            seen_seq = true;
            format!("{q} + 1")
        } else if lc == name(MetaColumn::Op) {
            string_literal("D")
        } else if lc == name(MetaColumn::Mode) {
            string_literal("key_repair")
        } else if lc == name(MetaColumn::JobId) {
            stamp.job_id.to_string()
        } else if lc == name(MetaColumn::Worker) {
            string_literal(&stamp.worker)
        } else if lc == name(MetaColumn::WriteId) {
            // One reserved snowflake id per row (the worker's generator, shared with
            // batch_incr), matched by the same condition that selects the row.
            let mut case = String::from("CASE");
            for (cond, id) in ors.iter().zip(write_ids) {
                let id: u64 = *id;
                case.push_str(&format!(" WHEN {cond} THEN {id}"));
            }
            case.push_str(" END");
            case
        } else if lc == name(MetaColumn::WrittenAt) {
            "CURRENT_TIMESTAMP(6)".to_string()
        } else {
            q.clone()
        };
        cols.push(q);
        exprs.push(expr);
    }
    if !seen_seq || !seen_deleted {
        return Err(Error::InvalidInput(format!(
            "raw table {}.{} has no seq or is_deleted column",
            spec.doris_raw_db, spec.doris_raw_table
        )));
    }
    Ok(format!(
        "INSERT INTO {fqn} ({}) SELECT {} FROM {fqn} WHERE {} = 0 AND ({})",
        cols.join(", "),
        exprs.join(", "),
        doris_is_deleted(spec)?,
        ors.join(" OR ")
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::normalize::{DqColumn, DqColumnType, NormOptions};
    use dse_core::meta_columns::MetaColumnNames;
    use dse_source_oracle::sql_guard;

    fn spec(cols: &[(&str, DqColumnType)]) -> KeyReconSpec {
        KeyReconSpec::new(
            "t",
            ("OWN", "TAB"),
            ("raw_db", "tab"),
            cols.iter()
                .map(|(n, t)| DqColumn::new(*n, t.clone(), false))
                .collect(),
            NormOptions::default(),
            MetaColumnNames::default(),
        )
        .unwrap()
    }

    fn int(i: i64) -> KeyVal {
        KeyVal::Int(i)
    }

    #[test]
    fn oracle_shapes_are_fixed_and_bind_only() {
        let s = spec(&[
            ("ID", DqColumnType::Integer),
            ("SUB", DqColumnType::String { fixed_char: false }),
        ]);
        let bounds: Vec<KeyVal> = (1..FANOUT as i64).map(|i| int(i * 10)).collect();
        let other: Vec<KeyVal> = (1..FANOUT as i64).map(|i| int(i * 7 + 3)).collect();
        let r1 = KeyRange::new(Some(int(0)), Some(int(1000)));
        let r2 = KeyRange::new(Some(int(5)), Some(int(99)));
        let (a, ab) = oracle_key_fingerprint_sql(&s, &r1, &bounds).unwrap();
        let (b, _) = oracle_key_fingerprint_sql(&s, &r2, &other).unwrap();
        assert_eq!(a, b, "values must not change the text");
        assert_eq!(ab.len(), 2 * (FANOUT - 1) + 1 + 2);
        assert!(a.contains("INDEX_RS_ASC(t (\"ID\", \"SUB\"))"), "{a}");
        assert!(a.contains("\"ID\" >= :32 AND \"ID\" < :33"), "{a}");
        // The hash reads only key columns.
        assert!(!a.contains("SELECT *"));
        for (sql, _) in [
            oracle_key_fingerprint_sql(&s, &KeyRange::ALL, &[]).unwrap(),
            oracle_key_fetch_sql(&s, &r1, 2048).unwrap(),
            oracle_key_fetch_sql(&s, &KeyRange::new(None, Some(int(3))), 2048).unwrap(),
        ] {
            assert!(sql_guard::literal_issues(&sql).is_empty(), "{sql}");
        }
        let (all, _) = oracle_key_fingerprint_sql(&s, &KeyRange::ALL, &[]).unwrap();
        assert!(all.contains("INDEX_FFS"), "{all}");
        assert!(!all.contains("WHERE"), "{all}");
        assert!(oracle_key_fingerprint_sql(&s, &r1, &bounds[..3]).is_err());
    }

    #[test]
    fn oracle_lookup_uses_bind_buckets() {
        let single = spec(&[("ID", DqColumnType::Integer)]);
        let keys: Vec<super::super::Key> = (0..300).map(|i| vec![int(i)]).collect();
        let qs = oracle_key_lookup_sql(&single, &keys).unwrap();
        assert_eq!(qs.len(), 2);
        assert_eq!(qs[0].1.len(), 256);
        assert_eq!(qs[1].1.len(), 64, "44 keys pad to the 64 bucket");
        assert_eq!(qs[1].1[63], int(299));
        assert!(qs[0].0.contains("\"ID\" IN (:1, :2,"));
        assert!(
            qs[0].0.contains("/*+ INDEX_RS_ASC(t (\"ID\")) */"),
            "PK probes are hinted to the index: {}",
            qs[0].0
        );
        let composite = spec(&[
            ("A", DqColumnType::Integer),
            ("B", DqColumnType::String { fixed_char: false }),
        ]);
        let keys = vec![vec![int(1), KeyVal::Str("x".into())]];
        let qs = oracle_key_lookup_sql(&composite, &keys).unwrap();
        assert_eq!(qs[0].1.len(), 32);
        assert!(
            qs[0].0.contains("(\"A\", \"B\") IN ((:1, :2), (:3, :4)"),
            "{}",
            qs[0].0
        );
        for (sql, _) in qs {
            assert!(sql_guard::literal_issues(&sql).is_empty(), "{sql}");
        }
    }

    #[test]
    fn doris_statements_escape_values_and_cap_the_or_chain() {
        let s = spec(&[("CODE", DqColumnType::String { fixed_char: false })]);
        let r = KeyRange::new(Some(KeyVal::Str("a'b".into())), None);
        let fp = doris_key_fingerprint_sql(&s, &r, &[]).unwrap();
        assert!(
            fp.contains("`CODE` >= 'a''b'") || fp.contains("`CODE` >= 'a\\'b'"),
            "{fp}"
        );
        assert!(fp.contains("`__is_deleted` = 0"), "{fp}");
        let b = doris_boundaries_sql(&s, &KeyRange::ALL, 16, Some(5)).unwrap();
        assert!(b.contains("NTILE(16)") && b.contains("% 5 = 0"), "{b}");
        let exact = doris_boundaries_sql(&s, &KeyRange::ALL, 16, None).unwrap();
        assert!(!exact.contains("MURMUR"), "{exact}");
        let cols: Vec<String> = [
            "CODE",
            "VAL",
            "__seq",
            "__is_deleted",
            "__deleted_at",
            "__op",
            "__mode",
            "__job_id",
            "__worker",
            "__write_id",
            "__epoch",
        ]
        .iter()
        .map(|c| c.to_string())
        .collect();
        let stamp = DeleteStamp {
            deleted_at_us: 1_766_000_000_000_000,
            job_id: 9,
            worker: "w1".into(),
            worker_no: 3,
        };
        let rows: Vec<RawKey> = (0..2)
            .map(|i| RawKey {
                key: vec![KeyVal::Str(format!("k{i}"))],
                seq: 100 + i as i128,
            })
            .collect();
        let del = doris_soft_delete_sql(&s, &cols, &rows, &stamp, &[1, 2]).unwrap();
        assert!(
            del.contains("CASE WHEN (`CODE` = 'k0' AND `__seq` = 100) THEN 1 WHEN (`CODE` = 'k1' AND `__seq` = 101) THEN 2 END"),
            "{del}"
        );
        assert!(del.starts_with("INSERT INTO `raw_db`.`tab` (`CODE`, `VAL`, `__seq`"));
        assert!(del.contains("`__seq` + 1"), "{del}");
        assert!(
            del.contains("(`CODE` = 'k0' AND `__seq` = 100) OR (`CODE` = 'k1' AND `__seq` = 101)")
        );
        assert!(del.contains("'key_repair'") && del.contains("'D'"), "{del}");
        assert!(del.contains("WHERE `__is_deleted` = 0 AND"), "{del}");
        let too_many: Vec<RawKey> = (0..=SOFT_DELETE_BATCH)
            .map(|i| RawKey {
                key: vec![KeyVal::Str(i.to_string())],
                seq: 1,
            })
            .collect();
        let many_ids: Vec<u64> = (0..too_many.len() as u64).collect();
        assert!(doris_soft_delete_sql(&s, &cols, &too_many, &stamp, &many_ids).is_err());
        assert!(
            doris_soft_delete_sql(&s, &cols, &rows, &stamp, &[1]).is_err(),
            "one id per row"
        );
        assert!(doris_soft_delete_sql(&s, &cols[..2], &rows, &stamp, &[1, 2]).is_err());
    }

    /// Review rv-delrep #2: the boundary sample hashes the whole key, so a low-cardinality
    /// leading column of a composite key does not sample all-or-nothing per value.
    #[test]
    fn sampled_boundaries_hash_every_key_column() {
        let s = spec(&[
            ("TENANT", DqColumnType::Integer),
            ("ORDER_NO", DqColumnType::String { fixed_char: false }),
        ]);
        let b = doris_boundaries_sql(&s, &KeyRange::ALL, 16, Some(50)).unwrap();
        let hash = &b[b.find("MURMUR_HASH3_32").expect("sampled")..];
        assert!(
            hash.contains("`TENANT`") && hash.contains("`ORDER_NO`"),
            "both key columns feed the sample hash: {b}"
        );
        assert!(
            b.contains("NTILE(16) OVER (ORDER BY `TENANT`)"),
            "cuts stay on the leading column: {b}"
        );
    }

    /// Review rv-delrep #4: every soft-delete batch of a run carries its own write ids (two
    /// batches with one stamp used to get the same ids) and refreshes `__written_at`.
    #[test]
    fn soft_delete_batches_get_distinct_write_ids_and_a_fresh_written_at() {
        let s = spec(&[("ID", DqColumnType::Integer)]);
        let cols: Vec<String> = ["ID", "__seq", "__is_deleted", "__write_id", "__written_at"]
            .iter()
            .map(|c| c.to_string())
            .collect();
        let stamp = DeleteStamp {
            deleted_at_us: 1_766_000_000_000_000,
            job_id: 9,
            worker: "w1".into(),
            worker_no: 3,
        };
        let batch = |from: i64| -> Vec<RawKey> {
            (from..from + 2)
                .map(|i| RawKey {
                    key: vec![KeyVal::Int(i)],
                    seq: 7,
                })
                .collect()
        };
        let ids = |sql: &str| -> String {
            let at = sql.find("SELECT").unwrap();
            sql[at..].split(", ").nth(3).unwrap().to_string()
        };
        // The caller (`DorisKeySide::soft_delete`) reserves ids per batch from the worker's
        // generator, as here.
        let now = 1_766_000_000_000;
        let ids_a = dse_engine::next_write_ids("w1", 2, now).unwrap();
        let ids_b = dse_engine::next_write_ids("w1", 2, now).unwrap();
        let a = doris_soft_delete_sql(&s, &cols, &batch(0), &stamp, &ids_a).unwrap();
        let b = doris_soft_delete_sql(&s, &cols, &batch(10), &stamp, &ids_b).unwrap();
        assert_ne!(
            ids(&a),
            ids(&b),
            "write ids of two batches differ:\n{a}\n{b}"
        );
        assert!(
            a.contains("CURRENT_TIMESTAMP(6)"),
            "__written_at is refreshed: {a}"
        );
    }
}
