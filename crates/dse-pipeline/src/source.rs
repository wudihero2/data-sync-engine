//! [`EngineSource`] on top of dse-source-oracle.
//!
//! One [`OracleEngineSource`] is one Oracle source (`MFGA`, `MFGB`, ...). Tables are registered
//! under their engine name with their [`SourceSchema`]; `Split::table` selects the table.
//!
//! Split handling (same semantics as `FakeOracle`):
//! - `Serial { lower, upper }` and `Holes(ids)`: CDC rows (`[lower, upper)` / exact serials),
//!   read by `OracleSource` from the CDC table, never splitting a serial.
//! - `RowId` / `Index` / `Null`: snapshot splits from `plan_snapshot_splits`.
//! - `Watermark { lower, upper }`: the engine sends epoch milliseconds (`wm > lower AND
//!   wm <= upper`, `lower = None` means from the beginning); they are turned into the RFC 3339
//!   bounds `OracleSource` reads.

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use dse_core::traits::{SecretProvider, Source, SourceCapabilities};
use dse_core::{Error, RecordBatch, Result, Split, SplitPayload};
use dse_engine::EngineSource;
use dse_source_oracle::config::quote_ident;
use dse_source_oracle::tz::oracle_timestamp_to_utc;
use dse_source_oracle::{
    OracleClient, OracleConfig, OracleConnector, OracleSource, PlanRequest, SourceSchema,
};
use serde_json::Value;
use std::collections::HashMap;
use std::sync::{Arc, RwLock};

/// One registered table of a source.
#[derive(Debug, Clone)]
pub struct SourceTable {
    pub schema: SourceSchema,
    /// Watermark column for BatchIncr, if the table is synced incrementally.
    pub watermark: Option<String>,
}

type Tables = Arc<RwLock<HashMap<String, SourceTable>>>;

fn err(e: impl std::fmt::Display) -> Error {
    Error::Backend(e.to_string())
}

/// An Oracle source seen by the engine.
#[derive(Clone)]
pub struct OracleEngineSource {
    name: String,
    client: OracleClient,
    tables: Tables,
}

impl OracleEngineSource {
    pub fn new(client: OracleClient) -> Self {
        Self {
            name: client.connector().config().source_name.clone(),
            client,
            tables: Arc::default(),
        }
    }

    /// Build the client from a config whose password is resolved through `secrets`.
    pub fn connect(config: OracleConfig, secrets: Arc<dyn SecretProvider>) -> Result<Self> {
        Ok(Self::new(OracleClient::new(OracleConnector::new(
            config, secrets,
        )?)))
    }

    pub fn client(&self) -> &OracleClient {
        &self.client
    }

    /// Register (or replace) `table` with its source description.
    pub fn register(&self, table: &str, schema: SourceSchema, watermark: Option<String>) {
        if let Ok(mut g) = self.tables.write() {
            g.insert(table.to_string(), SourceTable { schema, watermark });
        }
    }

    /// Remove `table` from this source's local table registry (used on stream drain/handoff).
    pub fn unregister(&self, table: &str) -> bool {
        self.tables
            .write()
            .map(|mut g| g.remove(table).is_some())
            .unwrap_or(false)
    }

    pub fn table(&self, table: &str) -> Result<SourceTable> {
        self.tables
            .read()
            .map_err(|_| err("source tables poisoned"))?
            .get(table)
            .cloned()
            .ok_or_else(|| {
                Error::InvalidInput(format!(
                    "table {table} is not registered on source {}",
                    self.name
                ))
            })
    }

    /// Run a blocking closure on a fresh connection.
    async fn with_conn<T: Send + 'static>(
        &self,
        f: impl FnOnce(&oracle::Connection) -> Result<T> + Send + 'static,
    ) -> Result<T> {
        let conn = self.client.connector().checkout().await?;
        conn.spawn(f)
            .await
            .map_err(|e| err(format!("Oracle task join error: {e}")))?
    }

    fn cdc_target(&self, table: &str) -> Result<(String, String, String)> {
        let t = self.table(table)?;
        let cdc = t.schema.cdc_table()?;
        Ok((
            format!("{}.{}", quote_ident(&cdc.owner)?, quote_ident(&cdc.table)?),
            quote_ident(&cdc.columns.serial_id)?,
            quote_ident(&cdc.columns.op_type)?,
        ))
    }
}

fn ms_to_rfc3339(ms: i64) -> Result<Value> {
    let t = DateTime::<Utc>::from_timestamp_millis(ms).ok_or(Error::Overflow)?;
    Ok(Value::String(t.to_rfc3339()))
}

/// Turn the engine's millisecond watermark bounds into RFC 3339 strings.
fn translate(split: &Split) -> Result<Split> {
    let SplitPayload::Watermark { lower, upper } = &split.payload else {
        return Ok(split.clone());
    };
    let bound = |v: &Option<Value>, default: i64| -> Result<Value> {
        match v {
            None | Some(Value::Null) => ms_to_rfc3339(default),
            Some(Value::Number(n)) => ms_to_rfc3339(
                n.as_i64()
                    .ok_or_else(|| Error::InvalidInput(format!("bad watermark bound {n}")))?,
            ),
            Some(other) => Ok(other.clone()),
        }
    };
    let mut out = split.clone();
    out.payload = SplitPayload::Watermark {
        // Before any realistic watermark (1900-01-01).
        lower: Some(bound(lower, -2_208_988_800_000)?),
        upper: Some(bound(upper, Utc::now().timestamp_millis())?),
    };
    Ok(out)
}

/// `Source` reader dispatching on `Split::table`.
struct Reader {
    client: OracleClient,
    tables: Tables,
    current: Option<(String, OracleSource)>,
}

#[async_trait]
impl Source for Reader {
    fn capabilities(&self) -> SourceCapabilities {
        SourceCapabilities {
            chunking: true,
            cdc: true,
            incremental: true,
            retention: false,
            direct_csv: false,
        }
    }

    async fn read(&mut self, split: &Split) -> Result<Option<RecordBatch>> {
        if self.current.as_ref().is_none_or(|(t, _)| t != &split.table) {
            let t = self
                .tables
                .read()
                .map_err(|_| err("source tables poisoned"))?
                .get(&split.table)
                .cloned()
                .ok_or_else(|| Error::InvalidInput(format!("unknown table {}", split.table)))?;
            let mut src = OracleSource::new(self.client.clone(), t.schema);
            if let Some(w) = t.watermark {
                src = src.with_watermark_column(w);
            }
            self.current = Some((split.table.clone(), src));
        }
        let split = translate(split)?;
        let (_, src) = self.current.as_mut().expect("reader initialized");
        src.read(&split).await
    }
}

#[async_trait]
impl EngineSource for OracleEngineSource {
    fn source_name(&self) -> &str {
        &self.name
    }

    fn open_reader(&self) -> Box<dyn Source> {
        Box::new(Reader {
            client: self.client.clone(),
            tables: Arc::clone(&self.tables),
            current: None,
        })
    }

    async fn max_serial_id(&self, table: &str) -> Result<Option<u64>> {
        let (cdc, serial, _) = self.cdc_target(table)?;
        let sql = format!("SELECT MAX({serial}) FROM {cdc}");
        self.with_conn(move |c| {
            let v: Option<i64> = c.query_row_as(&sql, &[]).map_err(err)?;
            v.map(|v| u64::try_from(v).map_err(|_| Error::Overflow))
                .transpose()
        })
        .await
    }

    async fn binary_search_serial_by_time(
        &self,
        table: &str,
        target_time_ms: i64,
    ) -> Result<Option<u64>> {
        let t = self.table(table)?;
        let at = DateTime::<Utc>::from_timestamp_millis(target_time_ms).ok_or(Error::Overflow)?;
        self.client.binary_search_serial_at(&t.schema, at).await
    }

    async fn max_watermark(&self, table: &str) -> Result<Option<i64>> {
        let t = self.table(table)?;
        let col_name = t.watermark.clone().ok_or_else(|| {
            Error::InvalidInput(format!("{table} has no watermark column configured"))
        })?;
        let col = t
            .schema
            .column(&col_name)
            .ok_or_else(|| Error::InvalidInput(format!("{table}: no column {col_name}")))?
            .clone();
        let has_tz = col.oracle_type.has_explicit_tz();
        let tz = t.schema.timezone;
        let sql = format!(
            "SELECT MAX({}) FROM {}.{}",
            quote_ident(&col.name)?,
            quote_ident(&t.schema.owner)?,
            quote_ident(&t.schema.table)?
        );
        self.with_conn(move |c| {
            let v: Option<oracle::sql_type::Timestamp> = c.query_row_as(&sql, &[]).map_err(err)?;
            v.map(|ts| {
                Ok(oracle_timestamp_to_utc(&ts, has_tz, tz)?
                    .0
                    .timestamp_millis())
            })
            .transpose()
        })
        .await
    }

    async fn plan_snapshot_splits(
        &self,
        job_id: u64,
        table: &str,
        target_splits: usize,
    ) -> Result<Vec<Split>> {
        let t = self.table(table)?;
        let meta = self
            .client
            .table_metadata(&t.schema.owner, &t.schema.table)
            .await?;
        let started = std::time::Instant::now();
        let seconds = std::env::var("DSE_PIPELINE_SNAPSHOT_PLAN_TIMEOUT_SECS")
            .unwrap_or_else(|_| "120".into())
            .parse::<u64>()
            .map_err(|_| Error::InvalidInput("invalid snapshot planning timeout".into()))?;
        if seconds == 0 {
            return Err(Error::InvalidInput(
                "snapshot planning timeout must be positive".into(),
            ));
        }
        let sampled = PlanRequest::new(job_id, table, target_splits.max(1));
        let mut exact = sampled.clone();
        exact.method = dse_source_oracle::ChunkMethod::IndexFfs;
        exact.target_chunks = Some(target_splits.max(1));
        exact.timeout = Some(std::time::Duration::from_secs(seconds));
        let mut splits = exact_or_sampled(table, self.client.plan_chunks(&meta, &exact), || {
            self.client.plan_chunks(&meta, &sampled)
        })
        .await?;
        tracing::info!(
            table,
            planning_seconds = started.elapsed().as_secs_f64(),
            splits = splits.len(),
            "snapshot planning complete"
        );
        for s in &mut splits {
            s.table = table.to_string();
        }
        Ok(splits)
    }

    async fn reconcile_cdc_distinct_count(
        &self,
        table: &str,
        from_serial: u64,
        to_serial: u64,
    ) -> Result<u64> {
        let (cdc, serial, op) = self.cdc_target(table)?;
        let sql = format!(
            "SELECT COUNT(*) FROM (SELECT DISTINCT {serial}, {op} FROM {cdc} \
             WHERE {serial} BETWEEN :1 AND :2)"
        );
        let lo = i64::try_from(from_serial).map_err(|_| Error::Overflow)?;
        let hi = i64::try_from(to_serial).map_err(|_| Error::Overflow)?;
        self.with_conn(move |c| {
            let n: i64 = c.query_row_as(&sql, &[&lo, &hi]).map_err(err)?;
            u64::try_from(n).map_err(|_| Error::Overflow)
        })
        .await
    }

    fn current_time_ms(&self) -> i64 {
        Utc::now().timestamp_millis()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn split(payload: SplitPayload) -> Split {
        Split {
            id: 7,
            job_id: 1,
            table: "t".into(),
            partition: None,
            payload,
            estimated_rows: None,
        }
    }

    #[test]
    fn watermark_ms_become_rfc3339() {
        let s = translate(&split(SplitPayload::Watermark {
            lower: Some(json!(1_766_000_000_000_i64)),
            upper: Some(json!(1_766_000_060_000_i64)),
        }))
        .unwrap();
        assert_eq!(
            s.payload,
            SplitPayload::Watermark {
                lower: Some(json!("2025-12-17T19:33:20+00:00")),
                upper: Some(json!("2025-12-17T19:34:20+00:00")),
            }
        );
        let open = translate(&split(SplitPayload::Watermark {
            lower: None,
            upper: Some(json!(0)),
        }))
        .unwrap();
        assert_eq!(
            open.payload,
            SplitPayload::Watermark {
                lower: Some(json!("1900-01-01T00:00:00+00:00")),
                upper: Some(json!("1970-01-01T00:00:00+00:00")),
            }
        );
        let serial = split(SplitPayload::Serial {
            lower: Some(1),
            upper: None,
        });
        assert_eq!(translate(&serial).unwrap(), serial);
    }
}

/// The exact (index) snapshot plan, or the sampled plan when the exact one fails or misses its
/// deadline.
async fn exact_or_sampled<E, S, SF>(table: &str, exact: E, sampled: S) -> Result<Vec<Split>>
where
    E: std::future::Future<Output = Result<Vec<Split>>>,
    S: FnOnce() -> SF,
    SF: std::future::Future<Output = Result<Vec<Split>>>,
{
    match exact.await {
        Ok(splits) => Ok(splits),
        Err(error) => {
            tracing::warn!(table, %error, "index snapshot planning failed; falling back to sampled plan");
            sampled().await
        }
    }
}

#[cfg(test)]
mod plan_fallback_tests {
    use super::*;

    fn split(id: u64) -> Split {
        Split {
            id,
            job_id: 1,
            table: "t".into(),
            partition: None,
            payload: SplitPayload::Serial {
                lower: None,
                upper: None,
            },
            estimated_rows: None,
        }
    }

    #[tokio::test]
    async fn sampled_plan_is_used_only_when_the_exact_plan_fails() {
        let got = exact_or_sampled(
            "t",
            async { Err(Error::Backend("snapshot planning deadline exceeded".into())) },
            || async { Ok(vec![split(7)]) },
        )
        .await
        .unwrap();
        assert_eq!(got.iter().map(|s| s.id).collect::<Vec<_>>(), vec![7]);

        let got = exact_or_sampled("t", async { Ok(vec![split(1), split(2)]) }, || async {
            panic!("sampled plan must not run when the exact plan succeeds")
        })
        .await
        .unwrap();
        assert_eq!(got.len(), 2);
    }
}
