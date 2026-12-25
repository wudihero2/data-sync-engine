//! Estimated affected rows for a Replay preview (design 10; review GA-O8).
//!
//! The estimate counts rows of the table's Doris `log` in the current epoch: by batch id for a
//! `doris_log` Replay, by serial for an `oracle_cdc` Replay (the log holds every CDC row the
//! stream captured, so it approximates what the re-read brings back without querying Oracle).
//! Each count is one fixed-shape, bind-only statement capped by `LIMIT`, so it reads at most
//! `cap` rows: `SELECT COUNT(*) FROM (SELECT 1 FROM log WHERE epoch = ? AND col >= ? AND col <= ?
//! LIMIT ?) t`. A count equal to the cap is reported as "at least". The log is at-least-once,
//! so duplicates can make the estimate high; it is a sizing aid, not an exact figure.
use async_trait::async_trait;
use dse_core::meta_columns::{MetaColumn, MetaColumnNames};
use dse_core::{Error, Result};
use dse_sink_doris::sql::{identifier, qualified};
use mysql_async::prelude::Queryable;
use serde::{Deserialize, Serialize};
use serde_json::Value;

/// Rows a preview count reads at most.
pub const DEFAULT_ESTIMATE_CAP: u64 = 1_000_000;

/// Which log column the estimate ranges over.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum EstimateBasis {
    Batch,
    Serial,
}

/// One bounded count.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReplayEstimateRequest {
    pub log_db: String,
    pub log_table: String,
    pub meta: MetaColumnNames,
    pub epoch: u32,
    pub basis: EstimateBasis,
    pub from: u64,
    pub to: u64,
    pub cap: u64,
}

impl ReplayEstimateRequest {
    /// The statement and its binds (epoch, from, to, cap).
    pub fn sql(&self) -> Result<(String, (u32, u64, u64, u64))> {
        let col = match self.basis {
            EstimateBasis::Batch => MetaColumn::BatchId,
            EstimateBasis::Serial => MetaColumn::SerialId,
        };
        let sql = format!(
            "SELECT COUNT(*) FROM (SELECT 1 FROM {} WHERE {} = ? AND {c} >= ? AND {c} <= ? \
             LIMIT ?) t",
            qualified(&self.log_db, &self.log_table)?,
            identifier(self.meta.name(MetaColumn::Epoch))?,
            c = identifier(self.meta.name(col))?,
        );
        Ok((sql, (self.epoch, self.from, self.to, self.cap)))
    }
}

/// The estimate shown in the preview.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReplayEstimate {
    /// Log rows counted (at least this many when `capped`).
    pub rows: u64,
    pub capped: bool,
    pub basis: EstimateBasis,
    pub from: u64,
    pub to: u64,
    pub epoch: u32,
}

#[async_trait]
pub trait ReplayEstimator: Send + Sync {
    async fn count(&self, req: &ReplayEstimateRequest) -> Result<u64>;
}

/// [`ReplayEstimator`] on the Doris FE (MySQL protocol).
pub struct DorisReplayEstimator {
    pool: mysql_async::Pool,
}

impl DorisReplayEstimator {
    pub fn new(pool: mysql_async::Pool) -> Self {
        Self { pool }
    }
}

#[async_trait]
impl ReplayEstimator for DorisReplayEstimator {
    async fn count(&self, req: &ReplayEstimateRequest) -> Result<u64> {
        let (sql, binds) = req.sql()?;
        let mut conn = self
            .pool
            .get_conn()
            .await
            .map_err(|e| Error::Backend(e.to_string()))?;
        let n: Option<u64> = conn
            .exec_first(sql, binds)
            .await
            .map_err(|e| Error::Backend(e.to_string()))?;
        Ok(n.unwrap_or(0))
    }
}

/// The range a Replay's params cover, or `None` when it cannot be estimated from the log
/// (a start given by time, an `oracle_source` Replay, nothing to bound it).
/// `hw` / `last_batch` are the table's checkpoint values (default ends).
pub fn estimate_range(
    params: &Value,
    hw: Option<u64>,
    last_batch: Option<u64>,
) -> Option<(EstimateBasis, u64, u64)> {
    let u = |k: &str| params.get(k).and_then(Value::as_u64);
    let mode = params.get("mode").and_then(Value::as_str);
    let cdc = matches!(mode, Some("oracle_cdc" | "cdc"))
        || (mode.is_none() && u("from_batch").is_none() && u("to_batch").is_none());
    let log = matches!(mode, Some("doris_log" | "log"))
        || (mode.is_none() && (u("from_batch").is_some() || u("to_batch").is_some()));
    if log {
        let from = u("from_batch").or_else(|| params.get("from_time").is_none().then_some(1))?;
        let to = u("to_batch").or(last_batch)?;
        return (from <= to).then_some((EstimateBasis::Batch, from, to));
    }
    if cdc {
        let from = u("from_serial")?.max(1);
        let to = u("to_serial").or(hw)?;
        return (from <= to).then_some((EstimateBasis::Serial, from, to));
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn count_is_one_fixed_capped_bind_only_statement() {
        let req = ReplayEstimateRequest {
            log_db: "log".into(),
            log_table: "lot_hist_log".into(),
            meta: MetaColumnNames::defaults(),
            epoch: 3,
            basis: EstimateBasis::Serial,
            from: 100,
            to: 200,
            cap: DEFAULT_ESTIMATE_CAP,
        };
        let (sql, binds) = req.sql().unwrap();
        assert_eq!(
            sql,
            "SELECT COUNT(*) FROM (SELECT 1 FROM `log`.`lot_hist_log` WHERE `__epoch` = ? AND \
             `__serial_id` >= ? AND `__serial_id` <= ? LIMIT ?) t"
        );
        assert_eq!(binds, (3, 100, 200, DEFAULT_ESTIMATE_CAP));
        // The shape never carries values: another range gives the same text.
        let other = ReplayEstimateRequest {
            from: 1,
            to: 9_999_999,
            epoch: 7,
            ..req.clone()
        };
        assert_eq!(other.sql().unwrap().0, sql);
        let batch = ReplayEstimateRequest {
            basis: EstimateBasis::Batch,
            ..req
        };
        assert!(batch.sql().unwrap().0.contains("`__batch_id` >= ?"));
    }

    #[test]
    fn ranges_from_replay_params() {
        use EstimateBasis::*;
        let hw = Some(500);
        let lb = Some(90);
        assert_eq!(
            estimate_range(&json!({"from_batch": 10, "to_batch": 20}), hw, lb),
            Some((Batch, 10, 20))
        );
        assert_eq!(
            estimate_range(&json!({"from_batch": 10}), hw, lb),
            Some((Batch, 10, 90))
        );
        assert_eq!(
            estimate_range(&json!({"mode": "doris_log"}), hw, lb),
            Some((Batch, 1, 90))
        );
        assert_eq!(
            estimate_range(
                &json!({"mode": "doris_log", "from_time": "2026-01-01T00:00:00Z"}),
                hw,
                lb
            ),
            None
        );
        assert_eq!(
            estimate_range(&json!({"from_serial": 100, "to_serial": 300}), hw, lb),
            Some((Serial, 100, 300))
        );
        assert_eq!(
            estimate_range(&json!({"from_serial": 100}), hw, lb),
            Some((Serial, 100, 500))
        );
        assert_eq!(estimate_range(&json!({"from_serial": 600}), hw, lb), None);
        assert_eq!(
            estimate_range(&json!({"from_time": "2026-01-01T00:00:00Z"}), hw, lb),
            None
        );
        assert_eq!(
            estimate_range(&json!({"mode": "oracle_source"}), hw, lb),
            None
        );
    }
}
