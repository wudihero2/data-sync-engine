//! Result sink trait ([`DqResultSink`]) with in-memory and PostgreSQL `dq_result`
//! (`docs/schema.md` section 4.3) implementations.

use crate::types::{CheckKind, DqReport, DqStatus};
use async_trait::async_trait;
use chrono::{DateTime, Utc};
use dse_core::{Error, Result};
use serde_json::Value;
use sqlx::{PgPool, Row};
use std::collections::VecDeque;
use std::sync::Arc;
use tokio::sync::RwLock;

/// Sink persisting DQ check results (pass / lag / diff / error).
#[async_trait]
pub trait DqResultSink: Send + Sync {
    /// Persist one [`DqReport`] and return its assigned monotonic ID.
    async fn record(&self, report: &DqReport) -> Result<i64>;

    /// Fetch the most recent DQ results (optionally filtered by `sync_table_id`).
    async fn list_recent(&self, sync_table_id: Option<i64>, limit: usize) -> Result<Vec<DqReport>>;
}

/// Thread-safe in-memory [`DqResultSink`] for unit tests and lightweight runs.
#[derive(Default, Clone)]
pub struct InMemoryDqResultSink {
    rows: Arc<RwLock<InMemoryRows>>,
}

/// Maximum reports kept by [`InMemoryDqResultSink`]; the oldest are evicted first.
pub const IN_MEMORY_DQ_SINK_CAP: usize = 1_000;

#[derive(Default)]
struct InMemoryRows {
    /// Last assigned ID (monotonic, never reused after eviction).
    last_id: i64,
    ring: VecDeque<DqReport>,
}

impl InMemoryDqResultSink {
    pub fn new() -> Self {
        Self::default()
    }
}

#[async_trait]
impl DqResultSink for InMemoryDqResultSink {
    async fn record(&self, report: &DqReport) -> Result<i64> {
        let mut guard = self.rows.write().await;
        guard.last_id += 1;
        let id = guard.last_id;
        let mut stored = report.clone();
        stored.id = Some(id);
        if guard.ring.len() >= IN_MEMORY_DQ_SINK_CAP {
            guard.ring.pop_front();
        }
        guard.ring.push_back(stored);
        Ok(id)
    }

    async fn list_recent(&self, sync_table_id: Option<i64>, limit: usize) -> Result<Vec<DqReport>> {
        let guard = self.rows.read().await;
        let iter = guard
            .ring
            .iter()
            .rev()
            .filter(|r| sync_table_id.is_none() || r.sync_table_id == sync_table_id);
        let out = if limit == 0 {
            iter.cloned().collect()
        } else {
            iter.take(limit).cloned().collect()
        };
        Ok(out)
    }
}

/// PostgreSQL `dq_result` implementation reusing `dse-coord-pg`'s `sqlx::PgPool` +
/// advisory-lock idempotent migration pattern (`docs/schema.md` section 4.3).
#[derive(Clone)]
pub struct PgDqResultSink {
    pool: PgPool,
}

fn pg_err(e: sqlx::Error) -> Error {
    Error::Backend(e.to_string())
}

impl PgDqResultSink {
    /// Wrap an already-migrated pool without running DDL.
    pub fn from_pool(pool: PgPool) -> Self {
        Self { pool }
    }

    /// Run idempotent `dq_result` DDL under a schema-scoped advisory transaction lock.
    pub async fn new(pool: PgPool) -> Result<Self> {
        let mut tx = pool.begin().await.map_err(pg_err)?;
        sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended(current_schema() || $1, 0))")
            .bind("dse-dq-migration")
            .execute(&mut *tx)
            .await
            .map_err(pg_err)?;
        sqlx::raw_sql(include_str!("../migrations/001_dq_result.sql"))
            .execute(&mut *tx)
            .await
            .map_err(pg_err)?;
        tx.commit().await.map_err(pg_err)?;
        Ok(Self { pool })
    }
}

#[async_trait]
impl DqResultSink for PgDqResultSink {
    async fn record(&self, report: &DqReport) -> Result<i64> {
        let row = sqlx::query(
            "INSERT INTO dq_result (sync_table_id, check_kind, ran_at, status, at_position, summary, detail_ref) \
             VALUES ($1, $2, $3, $4, $5, $6, $7) \
             RETURNING id",
        )
        .bind(report.sync_table_id)
        .bind(report.check_kind.as_str())
        .bind(report.ran_at)
        .bind(report.status.as_str())
        .bind(&report.at_position)
        .bind(&report.summary)
        .bind(&report.detail_ref)
        .fetch_one(&self.pool)
        .await
        .map_err(pg_err)?;
        Ok(row.get::<i64, _>("id"))
    }

    async fn list_recent(&self, sync_table_id: Option<i64>, limit: usize) -> Result<Vec<DqReport>> {
        let lim = i64::try_from(if limit == 0 { 100 } else { limit }).unwrap_or(100);
        let rows = if let Some(tid) = sync_table_id {
            sqlx::query(
                "SELECT id, sync_table_id, check_kind, ran_at, status, at_position, summary, detail_ref \
                 FROM dq_result \
                 WHERE sync_table_id = $1 \
                 ORDER BY ran_at DESC, id DESC \
                 LIMIT $2",
            )
            .bind(tid)
            .bind(lim)
            .fetch_all(&self.pool)
            .await
            .map_err(pg_err)?
        } else {
            sqlx::query(
                "SELECT id, sync_table_id, check_kind, ran_at, status, at_position, summary, detail_ref \
                 FROM dq_result \
                 ORDER BY ran_at DESC, id DESC \
                 LIMIT $1",
            )
            .bind(lim)
            .fetch_all(&self.pool)
            .await
            .map_err(pg_err)?
        };

        let mut out = Vec::with_capacity(rows.len());
        for r in rows {
            let ck_str: String = r.get("check_kind");
            let st_str: String = r.get("status");
            let summary: Option<Value> = r.get("summary");
            let table = summary
                .as_ref()
                .and_then(|v| v.get("table"))
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_string();
            out.push(DqReport {
                id: Some(r.get::<i64, _>("id")),
                sync_table_id: r.get("sync_table_id"),
                table,
                check_kind: CheckKind::parse(&ck_str)
                    .ok_or_else(|| Error::Backend(format!("unknown check_kind '{ck_str}'")))?,
                ran_at: r.get::<DateTime<Utc>, _>("ran_at"),
                status: DqStatus::parse(&st_str)
                    .ok_or_else(|| Error::Backend(format!("unknown dq status '{st_str}'")))?,
                at_position: r.get("at_position"),
                summary: summary.unwrap_or(Value::Null),
                detail_ref: r.get("detail_ref"),
            });
        }
        Ok(out)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[tokio::test]
    async fn in_memory_sink_records_and_filters_recent_reports() {
        let sink = InMemoryDqResultSink::new();
        let r1 = DqReport {
            id: None,
            sync_table_id: Some(10),
            table: "mfg__t1".into(),
            check_kind: CheckKind::SourceVsRawCount,
            ran_at: Utc::now(),
            status: DqStatus::Pass,
            at_position: Some("oracle_max=100,applied_hw=100".into()),
            summary: json!({"table": "mfg__t1", "oracle_count": 50, "raw_count": 50}),
            detail_ref: None,
        };
        let r2 = DqReport {
            id: None,
            sync_table_id: Some(20),
            table: "mfg__t2".into(),
            check_kind: CheckKind::CdcVsLog,
            ran_at: Utc::now(),
            status: DqStatus::Lag,
            at_position: Some("oracle_max=210,log_hw=200".into()),
            summary: json!({"table": "mfg__t2"}),
            detail_ref: None,
        };
        assert_eq!(sink.record(&r1).await.unwrap(), 1);
        assert_eq!(sink.record(&r2).await.unwrap(), 2);

        let all = sink.list_recent(None, 10).await.unwrap();
        assert_eq!(all.len(), 2);
        assert_eq!(all[0].id, Some(2));
        assert_eq!(all[0].status, DqStatus::Lag);

        let only_10 = sink.list_recent(Some(10), 10).await.unwrap();
        assert_eq!(only_10.len(), 1);
        assert_eq!(only_10[0].table, "mfg__t1");
    }

    #[tokio::test]
    async fn in_memory_dq_sink_evicts_oldest_above_cap() {
        let sink = InMemoryDqResultSink::new();
        let report = DqReport {
            id: None,
            sync_table_id: Some(1),
            table: "t".into(),
            check_kind: CheckKind::SourceVsRawCount,
            ran_at: Utc::now(),
            status: DqStatus::Pass,
            at_position: None,
            summary: json!({}),
            detail_ref: None,
        };
        for _ in 0..5_000 {
            sink.record(&report).await.unwrap();
        }
        assert_eq!(sink.rows.read().await.ring.len(), IN_MEMORY_DQ_SINK_CAP);
        let all = sink.list_recent(None, 0).await.unwrap();
        assert_eq!(all.len(), IN_MEMORY_DQ_SINK_CAP);
        // Newest first, IDs stay monotonic across eviction; the oldest kept is 4001.
        assert_eq!(all[0].id, Some(5_000));
        assert_eq!(all.last().unwrap().id, Some(4_001));
    }
}
