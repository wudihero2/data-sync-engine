//! Result sink trait ([`DqResultSink`]) with in-memory and PostgreSQL `dq_result`
//! (`docs/schema.md` section 4.3) implementations.

use crate::types::{CheckKind, DqReport, DqStatus};
use async_trait::async_trait;
use chrono::{DateTime, Utc};
use dse_core::traits::{ConfigStore, DQ_RESULT_KEY_PREFIX};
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

    /// Most recent results of one table, newest first (at most `limit`, capped by retention).
    async fn list_for_table(&self, table: &str, limit: usize) -> Result<Vec<DqReport>> {
        let all = self.list_recent(None, DQ_SCAN_CAP).await?;
        Ok(all
            .into_iter()
            .filter(|r| r.table == table)
            .take(limit)
            .collect())
    }

    /// The latest result of each check kind for each of `tables` (bounded by the caller's page).
    async fn latest_for_tables(&self, tables: &[String]) -> Result<Vec<DqReport>> {
        let all = self.list_recent(None, DQ_SCAN_CAP).await?;
        Ok(latest_per_kind(
            all.into_iter().filter(|r| tables.contains(&r.table)),
        ))
    }
}

/// Rows scanned by the default [`DqResultSink::list_for_table`] / `latest_for_tables`.
pub const DQ_SCAN_CAP: usize = 1_000;
/// Results kept per table by [`ConfigStoreDqResultSink`]; the oldest are dropped first.
pub const DQ_RESULTS_PER_TABLE: usize = 10;
/// Serialized size above which a report's `summary` is replaced by a truncation marker.
pub const DQ_SUMMARY_MAX_BYTES: usize = 16 * 1024;
/// Compare-and-swap attempts of one [`ConfigStoreDqResultSink::record`].
const DQ_CAS_ATTEMPTS: usize = 6;

/// Keep the first (newest) report of every (table, check kind) of a newest-first iterator.
pub fn latest_per_kind(reports: impl Iterator<Item = DqReport>) -> Vec<DqReport> {
    let mut seen = std::collections::HashSet::new();
    reports
        .filter(|r| seen.insert((r.table.clone(), r.check_kind.as_str())))
        .collect()
}

/// DQ results kept in the meta [`ConfigStore`] (Doris, S3, SQLite, k8s, PG or local alike):
/// one entry `dq-result:<table>` holds a ring of the last [`DQ_RESULTS_PER_TABLE`] reports.
/// Writes are compare-and-swap with a bounded retry, never bump the global `config_version`,
/// and survive restarts because the config store is durable.
#[derive(Clone)]
pub struct ConfigStoreDqResultSink {
    store: Arc<dyn ConfigStore>,
}

impl ConfigStoreDqResultSink {
    pub fn new(store: Arc<dyn ConfigStore>) -> Self {
        Self { store }
    }

    fn key(table: &str) -> String {
        format!("{DQ_RESULT_KEY_PREFIX}{table}")
    }

    fn decode(value: &Value) -> Result<(i64, Vec<DqReport>)> {
        let next = value.get("next_id").and_then(Value::as_i64).unwrap_or(1);
        let reports = match value.get("reports") {
            Some(v) => serde_json::from_value(v.clone())
                .map_err(|e| Error::Backend(format!("corrupt dq-result entry: {e}")))?,
            None => Vec::new(),
        };
        Ok((next, reports))
    }
}

/// Replace an oversized `summary` by a marker so one entry stays bounded.
fn bound_summary(report: &mut DqReport) {
    let bytes = serde_json::to_vec(&report.summary).map_or(0, |v| v.len());
    if bytes > DQ_SUMMARY_MAX_BYTES {
        let table = report.summary.get("table").cloned().unwrap_or(Value::Null);
        report.summary = serde_json::json!({
            "table": table, "truncated": true, "original_bytes": bytes,
        });
    }
}

#[async_trait]
impl DqResultSink for ConfigStoreDqResultSink {
    async fn record(&self, report: &DqReport) -> Result<i64> {
        if report.table.is_empty() {
            return Err(Error::InvalidInput("dq report without a table".into()));
        }
        let key = Self::key(&report.table);
        for _ in 0..DQ_CAS_ATTEMPTS {
            let current = self.store.get(&key).await?;
            let (next, mut reports, expected) = match &current {
                Some(e) => {
                    let (n, r) = Self::decode(&e.value)?;
                    (n, r, Some(e.version))
                }
                None => (1, Vec::new(), None),
            };
            let mut stored = report.clone();
            stored.id = Some(next);
            bound_summary(&mut stored);
            reports.push(stored);
            if reports.len() > DQ_RESULTS_PER_TABLE {
                let drop = reports.len() - DQ_RESULTS_PER_TABLE;
                reports.drain(..drop);
            }
            let value = serde_json::json!({"next_id": next + 1, "reports": reports});
            match self.store.put(&key, expected, value).await {
                Ok(_) => return Ok(next),
                Err(Error::Conflict) => continue,
                Err(e) => return Err(e),
            }
        }
        Err(Error::Conflict)
    }

    async fn list_recent(&self, _: Option<i64>, _: usize) -> Result<Vec<DqReport>> {
        Err(Error::InvalidInput(
            "the config-store DQ sink is read per table (list_for_table / latest_for_tables)"
                .into(),
        ))
    }

    async fn list_for_table(&self, table: &str, limit: usize) -> Result<Vec<DqReport>> {
        let Some(e) = self.store.get(&Self::key(table)).await? else {
            return Ok(Vec::new());
        };
        let (_, reports) = Self::decode(&e.value)?;
        Ok(reports.into_iter().rev().take(limit).collect())
    }

    async fn latest_for_tables(&self, tables: &[String]) -> Result<Vec<DqReport>> {
        let keys: Vec<String> = tables.iter().map(|t| Self::key(t)).collect();
        let mut out = Vec::new();
        for e in self.store.get_many(&keys).await?.into_iter().flatten() {
            let (_, reports) = Self::decode(&e.value)?;
            out.extend(latest_per_kind(reports.into_iter().rev()));
        }
        Ok(out)
    }
}

/// Writes to `primary` (the read side) and, best effort, to `secondary` (e.g. the legacy PG
/// `dq_result` table).
pub struct TeeDqResultSink {
    pub primary: Arc<dyn DqResultSink>,
    pub secondary: Arc<dyn DqResultSink>,
}

#[async_trait]
impl DqResultSink for TeeDqResultSink {
    async fn record(&self, report: &DqReport) -> Result<i64> {
        let id = self.primary.record(report).await?;
        if let Err(e) = self.secondary.record(report).await {
            tracing::warn!(error = %e, "secondary dq sink write failed");
        }
        Ok(id)
    }
    async fn list_recent(&self, t: Option<i64>, l: usize) -> Result<Vec<DqReport>> {
        self.primary.list_recent(t, l).await
    }
    async fn list_for_table(&self, table: &str, limit: usize) -> Result<Vec<DqReport>> {
        self.primary.list_for_table(table, limit).await
    }
    async fn latest_for_tables(&self, tables: &[String]) -> Result<Vec<DqReport>> {
        self.primary.latest_for_tables(tables).await
    }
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

/// Contract of [`ConfigStoreDqResultSink`] on any [`ConfigStore`] backend (used by each
/// backend's fake-based tests): round trip, bounded ring, per-table ids, no `config_version`
/// bump, survives re-creating the sink (a restart).
pub async fn conformance(store: Arc<dyn ConfigStore>) {
    use serde_json::json;
    let report = |table: &str, kind: CheckKind, n: i64| DqReport {
        id: None,
        sync_table_id: None,
        table: table.into(),
        check_kind: kind,
        ran_at: Utc::now(),
        status: DqStatus::Pass,
        at_position: Some(format!("pos={n}")),
        summary: json!({"table": table, "n": n}),
        detail_ref: None,
    };
    let sink = ConfigStoreDqResultSink::new(Arc::clone(&store));
    let v0 = store.config_version().await.unwrap();
    for n in 1..=(DQ_RESULTS_PER_TABLE as i64 + 5) {
        let id = sink
            .record(&report("a", CheckKind::SourceVsRawCount, n))
            .await;
        assert_eq!(id.unwrap(), n, "ids are monotonic per table");
    }
    sink.record(&report("a", CheckKind::CdcVsLog, 99))
        .await
        .unwrap();
    sink.record(&report("b", CheckKind::SourceVsRawCount, 1))
        .await
        .unwrap();
    assert_eq!(store.config_version().await.unwrap(), v0, "no config bump");

    let a = sink.list_for_table("a", 100).await.unwrap();
    assert_eq!(a.len(), DQ_RESULTS_PER_TABLE, "ring is bounded");
    assert_eq!(a[0].check_kind, CheckKind::CdcVsLog, "newest first");
    assert_eq!(a[1].id, Some(DQ_RESULTS_PER_TABLE as i64 + 5));
    assert_eq!(sink.list_for_table("a", 3).await.unwrap().len(), 3);
    assert!(sink.list_for_table("zzz", 3).await.unwrap().is_empty());
    let latest = sink
        .latest_for_tables(&["a".into(), "b".into(), "zzz".into()])
        .await
        .unwrap();
    assert_eq!(latest.len(), 3, "one per (table, kind)");

    let again = ConfigStoreDqResultSink::new(store);
    assert_eq!(again.list_for_table("b", 5).await.unwrap().len(), 1);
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

    fn report(table: &str, kind: CheckKind, n: i64) -> DqReport {
        DqReport {
            id: None,
            sync_table_id: None,
            table: table.into(),
            check_kind: kind,
            ran_at: Utc::now(),
            status: DqStatus::Pass,
            at_position: Some(format!("pos={n}")),
            summary: json!({"table": table, "n": n}),
            detail_ref: None,
        }
    }

    #[tokio::test]
    async fn config_store_sink_round_trips_and_bounds_retention() {
        conformance(Arc::new(dse_coord_local::Local::default())).await;
    }

    #[tokio::test]
    async fn config_store_sink_write_cost_per_run_is_bounded() {
        use dse_core::traits::ConfigEntry;
        use std::sync::atomic::{AtomicUsize, Ordering};
        struct Counting {
            inner: dse_coord_local::Local,
            puts: AtomicUsize,
            conflict_always: bool,
        }
        #[async_trait]
        impl ConfigStore for Counting {
            async fn get(&self, k: &str) -> Result<Option<ConfigEntry>> {
                self.inner.get(k).await
            }
            async fn put(&self, k: &str, e: Option<u64>, v: Value) -> Result<ConfigEntry> {
                self.puts.fetch_add(1, Ordering::SeqCst);
                if self.conflict_always {
                    return Err(Error::Conflict);
                }
                self.inner.put(k, e, v).await
            }
            async fn config_version(&self) -> Result<u64> {
                self.inner.config_version().await
            }
        }
        let ok = Arc::new(Counting {
            inner: Default::default(),
            puts: AtomicUsize::new(0),
            conflict_always: false,
        });
        let sink = ConfigStoreDqResultSink::new(ok.clone());
        sink.record(&report("t", CheckKind::CdcVsLog, 1))
            .await
            .unwrap();
        assert_eq!(
            ok.puts.load(Ordering::SeqCst),
            1,
            "one CAS write per DQ run"
        );

        let bad = Arc::new(Counting {
            inner: Default::default(),
            puts: AtomicUsize::new(0),
            conflict_always: true,
        });
        let sink = ConfigStoreDqResultSink::new(bad.clone());
        assert!(matches!(
            sink.record(&report("t", CheckKind::CdcVsLog, 1)).await,
            Err(Error::Conflict)
        ));
        assert_eq!(
            bad.puts.load(Ordering::SeqCst),
            DQ_CAS_ATTEMPTS,
            "bounded retries"
        );
    }

    #[tokio::test]
    async fn config_store_sink_truncates_oversized_summaries() {
        let store: Arc<dyn ConfigStore> = Arc::new(dse_coord_local::Local::default());
        let sink = ConfigStoreDqResultSink::new(store);
        let mut r = report("big", CheckKind::SourceVsRawCount, 1);
        r.summary = json!({"table": "big", "ranges": "x".repeat(DQ_SUMMARY_MAX_BYTES * 2)});
        sink.record(&r).await.unwrap();
        let got = sink.list_for_table("big", 1).await.unwrap();
        assert_eq!(got[0].summary["truncated"], json!(true));
        assert_eq!(got[0].summary["table"], json!("big"));
    }

    #[tokio::test]
    async fn config_store_sink_concurrent_writers_lose_nothing() {
        let store: Arc<dyn ConfigStore> = Arc::new(dse_coord_local::Local::default());
        let sink = ConfigStoreDqResultSink::new(store);
        let mut tasks = Vec::new();
        for n in 0..5 {
            let s = sink.clone();
            tasks.push(tokio::spawn(async move {
                s.record(&report("c", CheckKind::SourceVsRawCount, n))
                    .await
                    .unwrap()
            }));
        }
        let mut ids = Vec::new();
        for t in tasks {
            ids.push(t.await.unwrap());
        }
        ids.sort();
        assert_eq!(ids, vec![1, 2, 3, 4, 5]);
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
