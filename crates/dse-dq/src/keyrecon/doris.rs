//! Doris side of the key reconcile: live rows of `raw` (`is_deleted = 0`).

use super::sql::{
    doris_boundaries_sql, doris_key_fetch_sql, doris_key_fingerprint_sql, doris_live_count_sql,
    doris_raw_columns_sql, doris_soft_delete_sql,
};
use super::{
    Cuts, DeleteStamp, EXACT_BOUNDARY_MAX_ROWS, KeyRange, KeyRawSide, KeyReconSpec, KeyVal,
    RangeFp, RawKey,
};
use crate::doris::mysql_val_to_string;
use async_trait::async_trait;
use dse_core::{Error, Result};
use dse_engine::write_gate::WriteGuard;
use mysql_async::prelude::Queryable;
use mysql_async::{Pool, Row};
use tokio::sync::OnceCell;

fn backend_err(e: impl std::fmt::Display) -> Error {
    Error::Backend(format!("doris key reconcile: {e}"))
}

/// [`KeyRawSide`] on a real Doris cluster.
pub struct DorisKeySide {
    pool: Pool,
    spec: KeyReconSpec,
    raw_columns: OnceCell<Vec<String>>,
}

impl DorisKeySide {
    pub fn new(pool: Pool, spec: &KeyReconSpec) -> Self {
        Self {
            pool,
            spec: spec.clone(),
            raw_columns: OnceCell::new(),
        }
    }

    async fn columns(&self) -> Result<&Vec<String>> {
        self.raw_columns
            .get_or_try_init(|| async {
                let sql = doris_raw_columns_sql(&self.spec)?;
                let mut conn = self.pool.get_conn().await.map_err(backend_err)?;
                let cols: Vec<String> = conn.query(sql).await.map_err(backend_err)?;
                if cols.is_empty() {
                    return Err(Error::NotFound);
                }
                Ok(cols)
            })
            .await
    }
}

/// Hash-sample modulus for a range of about `rows` live rows (`None`: exact boundaries).
pub fn sample_mod(rows: Option<u64>) -> Option<u64> {
    match rows {
        Some(n) if n > EXACT_BOUNDARY_MAX_ROWS => Some(n.div_ceil(EXACT_BOUNDARY_MAX_ROWS)),
        _ => None,
    }
}

/// A sampled boundary query that returned under two rows (NTILE groups) sampled a range far
/// smaller than its estimate (a stale slice estimate after the table shrank): redo it exactly.
/// That range holds about `rows < 2 × sample modulus` keys, so the exact query stays small.
/// Two or more sampled rows are kept even without a cut (one leading value holds them all;
/// the exact query could not cut either).
pub fn needs_exact_retry(sample_mod: Option<u64>, groups: usize) -> bool {
    sample_mod.is_some_and(|m| m > 1) && groups < 2
}

#[async_trait]
impl KeyRawSide for DorisKeySide {
    async fn live_count(&self) -> Result<u64> {
        let sql = doris_live_count_sql(&self.spec)?;
        let mut conn = self.pool.get_conn().await.map_err(backend_err)?;
        let n: Option<u64> = conn.query_first(sql).await.map_err(backend_err)?;
        Ok(n.unwrap_or(0))
    }

    async fn boundaries(
        &self,
        range: &KeyRange,
        parts: usize,
        est_rows: Option<u64>,
    ) -> Result<Cuts> {
        let sample = sample_mod(est_rows);
        let sql = doris_boundaries_sql(&self.spec, range, parts, sample)?;
        let mut conn = self.pool.get_conn().await.map_err(backend_err)?;
        let mut rows: Vec<Option<String>> = conn.query(sql).await.map_err(backend_err)?;
        let mut statements = 1;
        if needs_exact_retry(sample, rows.len()) {
            let sql = doris_boundaries_sql(&self.spec, range, parts, None)?;
            rows = conn.query(sql).await.map_err(backend_err)?;
            statements += 1;
        }
        let kind = self.spec.leading_kind();
        let mut out = Vec::with_capacity(rows.len());
        // The first group's minimum is the range's first key, not a cut.
        for v in rows.into_iter().skip(1).flatten() {
            out.push(KeyVal::from_text(kind, &v)?);
        }
        out.sort();
        out.dedup();
        Ok(Cuts {
            values: out,
            statements,
        })
    }

    async fn fingerprints(&self, range: &KeyRange, bounds: &[KeyVal]) -> Result<Vec<RangeFp>> {
        let sql = doris_key_fingerprint_sql(&self.spec, range, bounds)?;
        let mut conn = self.pool.get_conn().await.map_err(backend_err)?;
        let rows: Vec<(i64, u64, String)> = conn.query(sql).await.map_err(backend_err)?;
        let mut out = vec![RangeFp::default(); bounds.len() + 1];
        for (seg, count, sum) in rows {
            let slot = usize::try_from(seg)
                .ok()
                .and_then(|i| out.get_mut(i))
                .ok_or_else(|| Error::Backend(format!("key fingerprint segment {seg}")))?;
            slot.count = count;
            slot.hash_sum = sum
                .trim()
                .parse()
                .map_err(|e| Error::Backend(format!("doris hash sum '{sum}': {e}")))?;
        }
        Ok(out)
    }

    async fn keys(&self, range: &KeyRange, limit: usize) -> Result<Vec<RawKey>> {
        let sql = doris_key_fetch_sql(&self.spec, range, limit)?;
        let width = self.spec.key_columns.len();
        let mut conn = self.pool.get_conn().await.map_err(backend_err)?;
        let rows: Vec<Row> = conn.query(sql).await.map_err(backend_err)?;
        let mut out = Vec::with_capacity(rows.len());
        for row in rows {
            let mut fields: Vec<String> =
                row.unwrap().into_iter().map(mysql_val_to_string).collect();
            if fields.len() != width + 1 {
                return Err(Error::Backend(format!(
                    "expected {} columns from the raw key fetch, got {}",
                    width + 1,
                    fields.len()
                )));
            }
            let seq_text = fields.pop().unwrap_or_default();
            let seq: i128 = seq_text
                .trim()
                .parse()
                .map_err(|e| Error::Backend(format!("raw seq '{seq_text}': {e}")))?;
            if let Some(key) = self.spec.parse_key(&fields)? {
                out.push(RawKey { key, seq });
            }
        }
        Ok(out)
    }

    async fn soft_delete(
        &self,
        rows: &[RawKey],
        stamp: &DeleteStamp,
        guard: &WriteGuard,
    ) -> Result<u64> {
        let cols = self.columns().await?.clone();
        // Fresh ids from the worker's generator for every batch (unique across the run's
        // batches and against concurrent batch_incr writes of this worker).
        let ids = dse_engine::next_write_ids(
            &stamp.worker,
            rows.len(),
            chrono::Utc::now().timestamp_millis(),
        )?;
        let sql = doris_soft_delete_sql(&self.spec, &cols, rows, stamp, &ids)?;
        let mut conn = self.pool.get_conn().await.map_err(backend_err)?;
        guard.check()?;
        conn.query_drop(sql).await.map_err(backend_err)?;
        Ok(conn.affected_rows())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_sample_with_under_two_rows_is_redone_exactly() {
        assert!(
            needs_exact_retry(Some(72), 0),
            "empty sample of a shrunken slice"
        );
        assert!(needs_exact_retry(Some(72), 1));
        assert!(
            !needs_exact_retry(Some(72), 2),
            "enough rows: keep the sample"
        );
        assert!(!needs_exact_retry(None, 0), "already exact");
        assert_eq!(sample_mod(Some(EXACT_BOUNDARY_MAX_ROWS)), None);
        assert_eq!(sample_mod(Some(14_300_000)), Some(72));
    }
}
