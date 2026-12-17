//! Small throughput bench for the two ends of the pipeline:
//!
//! - Oracle source read throughput (rows/s and MB/s of Arrow data) with one
//!   reader over the whole table and with N readers over ROWID chunks planned
//!   by `dse-source-oracle`'s chunk planner.
//! - Doris Stream Load throughput through `dse-sink-doris`'s public API
//!   (`DorisEncoder` + `Doris::load`), per format and concurrency.
//!
//! The bench creates its own throwaway objects (an Oracle table in the given
//! owner schema and a random `dse_it_bench_*` Doris database) and drops them
//! afterwards. Defaults stay far below 1 GB of data.
//!
//! [`cdc`] adds the many-tables CDC lag mode and the change-probe cost mode.

pub mod cdc;

use arrow::array::{Array, ArrayRef};
use arrow::compute::{cast, concat_batches};
use arrow::datatypes::{DataType, Field, Schema, TimeUnit};
use arrow::record_batch::RecordBatch;
use async_trait::async_trait;
use dse_core::traits::{Encoder, SecretProvider};
use dse_core::{Error, Result, Split, SplitPayload};
use dse_sink_doris::{Doris, DorisEncoder, Format, LoadMode};
use dse_source_oracle::{
    OracleClient, OracleConfig, OracleConnector, PlanRequest, SourceSchema, SourceSchemaOptions,
};
use std::collections::{HashMap, VecDeque};
use std::fmt::Write as _;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};
use tokio::sync::Mutex;

/// Refuse to generate more than this many rows unless explicitly allowed
/// (about 150 bytes per row, so ~750 MB).
pub const MAX_DEFAULT_ROWS: u64 = 5_000_000;
const ROW_GEN_CHUNK: u64 = 500_000;

/// Oracle connection details for the bench.
#[derive(Debug, Clone)]
pub struct OracleTarget {
    pub dsn: String,
    /// Schema that owns the generated table (needs CREATE TABLE).
    pub owner: String,
    pub owner_password: String,
    /// Least-privilege reader the source uses.
    pub reader: String,
    pub reader_password: String,
    pub timezone: String,
}

/// Doris connection details for the bench (MySQL protocol on the FE).
#[derive(Debug, Clone)]
pub struct DorisTarget {
    pub host: String,
    pub port: u16,
    pub user: String,
    pub password: String,
}

#[derive(Debug, Clone)]
pub struct BenchConfig {
    pub rows: u64,
    /// Reader counts to try on ROWID chunks, e.g. `[1, 2, 4]`.
    pub readers: Vec<usize>,
    pub batch_size: usize,
    pub fetch_array_size: u32,
    /// Rows per Stream Load request.
    pub load_rows: usize,
    /// Concurrent Stream Loads to try, e.g. `[1, 4]`.
    pub load_concurrency: Vec<usize>,
    pub formats: Vec<Format>,
    pub allow_large: bool,
    pub keep_objects: bool,
}

impl Default for BenchConfig {
    fn default() -> Self {
        Self {
            rows: 200_000,
            readers: vec![1, 2, 4],
            batch_size: 5_000,
            fetch_array_size: 5_000,
            load_rows: 50_000,
            load_concurrency: vec![1, 4],
            formats: vec![Format::Csv, Format::CsvZstd, Format::JsonLines],
            allow_large: false,
            keep_objects: false,
        }
    }
}

/// One line of the result table.
#[derive(Debug, Clone)]
pub struct Measurement {
    pub stage: String,
    pub detail: String,
    pub parallel: usize,
    pub rows: u64,
    pub bytes: u64,
    pub elapsed: Duration,
}

impl Measurement {
    pub fn rows_per_sec(&self) -> f64 {
        self.rows as f64 / self.elapsed.as_secs_f64().max(1e-9)
    }
    pub fn mb_per_sec(&self) -> f64 {
        self.bytes as f64 / 1e6 / self.elapsed.as_secs_f64().max(1e-9)
    }
}

/// Render measurements as a markdown table.
pub fn markdown_table(rows: &[Measurement]) -> String {
    let mut out = String::from(
        "| stage | detail | parallel | rows | MB | seconds | rows/s | MB/s |\n\
         |---|---|---:|---:|---:|---:|---:|---:|\n",
    );
    for m in rows {
        let _ = writeln!(
            out,
            "| {} | {} | {} | {} | {:.1} | {:.2} | {:.0} | {:.1} |",
            m.stage,
            m.detail,
            m.parallel,
            m.rows,
            m.bytes as f64 / 1e6,
            m.elapsed.as_secs_f64(),
            m.rows_per_sec(),
            m.mb_per_sec()
        );
    }
    out
}

pub(crate) struct StaticSecret(pub(crate) String);

#[async_trait]
impl SecretProvider for StaticSecret {
    async fn resolve(&self, _reference: &str) -> Result<String> {
        Ok(self.0.clone())
    }
}

pub(crate) fn backend(e: impl std::fmt::Display) -> Error {
    Error::Backend(e.to_string())
}

pub(crate) fn random_suffix() -> String {
    // Nanosecond clock + pid is unique enough for throwaway object names.
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    format!("{:x}{:x}", nanos & 0xffff_ffff, std::process::id() & 0xfff)
}

/// Bytes of the Arrow values actually referenced by a batch.
pub fn arrow_bytes(batch: &RecordBatch) -> u64 {
    batch
        .columns()
        .iter()
        .map(|c| c.to_data().get_slice_memory_size().unwrap_or(0) as u64)
        .sum()
}

/// Representative MES-like row: ~150 bytes in Oracle.
const BENCH_DDL: &str = "(
    TXN_ID      NUMBER(12)    NOT NULL,
    LOT_ID      VARCHAR2(64)  NOT NULL,
    STEP_NO     NUMBER(6)     NOT NULL,
    EQP_ID      CHAR(8),
    QTY         NUMBER(18,4),
    YIELD_PCT   NUMBER,
    STATUS      VARCHAR2(16),
    NOTE        VARCHAR2(200),
    TXN_DATE    DATE,
    UPDATED_AT  TIMESTAMP(6),
    CONSTRAINT PK_{T} PRIMARY KEY (TXN_ID)
)";

const BENCH_FILL: &str = "INSERT /*+ APPEND */ INTO {T}
SELECT k,
       'LOT-' || TO_CHAR(MOD(k, 100000), 'FM000000'),
       MOD(k, 400),
       'EQP-' || TO_CHAR(MOD(k, 999), 'FM000'),
       ROUND(DBMS_RANDOM.VALUE(0, 100000), 4),
       ROUND(DBMS_RANDOM.VALUE(0, 100), 6),
       DECODE(MOD(k, 3), 0, 'RUN', 1, 'HOLD', 'DONE'),
       DBMS_RANDOM.STRING('A', 40 + MOD(k, 80)),
       DATE '2026-01-01' + MOD(k, 300) + MOD(k, 86400) / 86400,
       TIMESTAMP '2026-01-01 00:00:00' + NUMTODSINTERVAL(MOD(k, 25000000), 'SECOND')
FROM (SELECT :1 + LEVEL AS k FROM DUAL CONNECT BY LEVEL <= :2)";

/// A generated Oracle table; dropped by [`OracleTable::drop_table`].
pub struct OracleTable {
    pub target: OracleTarget,
    pub table: String,
}

impl OracleTable {
    /// Create and fill `DSE_BENCH_<random>` with `rows` rows and grant SELECT to the reader.
    pub async fn create(target: &OracleTarget, rows: u64) -> Result<Self> {
        let table = format!("DSE_BENCH_{}", random_suffix().to_ascii_uppercase());
        let t = target.clone();
        let name = table.clone();
        tokio::task::spawn_blocking(move || -> Result<()> {
            let conn = oracle::Connection::connect(&t.owner, &t.owner_password, &t.dsn)
                .map_err(backend)?;
            let ddl = format!("CREATE TABLE {name} {}", BENCH_DDL.replace("{T}", &name));
            conn.execute(&ddl, &[]).map_err(backend)?;
            let fill = BENCH_FILL.replace("{T}", &name);
            let mut done = 0u64;
            while done < rows {
                let n = (rows - done).min(ROW_GEN_CHUNK);
                conn.execute(&fill, &[&(done as i64), &(n as i64)])
                    .map_err(backend)?;
                conn.commit().map_err(backend)?;
                done += n;
            }
            conn.execute(
                &format!("BEGIN DBMS_STATS.GATHER_TABLE_STATS(USER, '{name}'); END;"),
                &[],
            )
            .map_err(backend)?;
            conn.execute(&format!("GRANT SELECT ON {name} TO {}", t.reader), &[])
                .map_err(backend)?;
            Ok(())
        })
        .await
        .map_err(backend)??;
        Ok(Self {
            target: target.clone(),
            table,
        })
    }

    pub async fn drop_table(&self) -> Result<()> {
        let t = self.target.clone();
        let name = self.table.clone();
        tokio::task::spawn_blocking(move || -> Result<()> {
            let conn = oracle::Connection::connect(&t.owner, &t.owner_password, &t.dsn)
                .map_err(backend)?;
            conn.execute(&format!("DROP TABLE {name} PURGE"), &[])
                .map_err(backend)?;
            Ok(())
        })
        .await
        .map_err(backend)?
    }
}

fn reader_client(t: &OracleTarget, cfg: &BenchConfig) -> Result<OracleClient> {
    let mut oc = OracleConfig::new("BENCH", &t.dsn, &t.reader, "bench", &t.timezone);
    oc.batch_size = cfg.batch_size;
    oc.fetch_array_size = cfg.fetch_array_size;
    oc.prefetch_rows = cfg.fetch_array_size;
    let connector = OracleConnector::new(oc, Arc::new(StaticSecret(t.reader_password.clone())))?;
    Ok(OracleClient::new(connector))
}

fn whole_table_split(table: &str) -> Split {
    Split {
        id: 0,
        job_id: 0,
        table: table.into(),
        partition: None,
        payload: SplitPayload::RowId {
            lower: None,
            upper: None,
        },
        estimated_rows: None,
    }
}

/// Read `splits` with `readers` concurrent workers pulling from a shared queue.
/// Batches go to `keep` when given (used to feed the Doris bench).
async fn read_splits(
    client: &OracleClient,
    schema: &SourceSchema,
    splits: Vec<Split>,
    readers: usize,
    keep: Option<Arc<std::sync::Mutex<Vec<RecordBatch>>>>,
) -> Result<(u64, u64, Duration)> {
    let queue = Arc::new(Mutex::new(VecDeque::from(splits)));
    let rows = Arc::new(AtomicU64::new(0));
    let bytes = Arc::new(AtomicU64::new(0));
    let start = Instant::now();
    let mut tasks = Vec::new();
    for _ in 0..readers.max(1) {
        let (queue, rows, bytes) = (queue.clone(), rows.clone(), bytes.clone());
        let (client, schema, keep) = (client.clone(), schema.clone(), keep.clone());
        tasks.push(tokio::spawn(async move {
            loop {
                let Some(split) = queue.lock().await.pop_front() else {
                    return Ok::<(), Error>(());
                };
                let (rows, bytes, keep) = (rows.clone(), bytes.clone(), keep.clone());
                client
                    .read_snapshot_split_each(&schema, &split, move |b| {
                        rows.fetch_add(b.num_rows() as u64, Ordering::Relaxed);
                        bytes.fetch_add(arrow_bytes(&b), Ordering::Relaxed);
                        if let Some(k) = &keep {
                            k.lock().map_err(|_| backend("poisoned"))?.push(b);
                        }
                        Ok(())
                    })
                    .await?;
            }
        }));
    }
    for t in tasks {
        t.await.map_err(backend)??;
    }
    Ok((
        rows.load(Ordering::Relaxed),
        bytes.load(Ordering::Relaxed),
        start.elapsed(),
    ))
}

/// Oracle read bench. Returns measurements and the batches read by the
/// single-reader pass (input for the Doris bench).
pub async fn bench_source(
    target: &OracleTarget,
    table: &OracleTable,
    cfg: &BenchConfig,
) -> Result<(Vec<Measurement>, SourceSchema, Vec<RecordBatch>)> {
    let client = reader_client(target, cfg)?;
    let meta = client.table_metadata(&target.owner, &table.table).await?;
    let schema = SourceSchema::from_table_meta(
        &meta,
        client.connector().timezone(),
        &SourceSchemaOptions::default(),
    )?;
    let mut out = Vec::new();

    let kept = Arc::new(std::sync::Mutex::new(Vec::new()));
    let (rows, bytes, elapsed) = read_splits(
        &client,
        &schema,
        vec![whole_table_split(&table.table)],
        1,
        Some(kept.clone()),
    )
    .await?;
    if rows != cfg.rows {
        return Err(backend(format!(
            "read {rows} rows but the table has {}",
            cfg.rows
        )));
    }
    out.push(Measurement {
        stage: "oracle read".into(),
        detail: "whole table, 1 split".into(),
        parallel: 1,
        rows,
        bytes,
        elapsed,
    });

    for &n in &cfg.readers {
        let mut req = PlanRequest::new(1, table.table.to_ascii_lowercase(), n);
        req.method = dse_source_oracle::ChunkMethod::SampleBlock;
        let plan_start = Instant::now();
        let splits = client.plan_chunks(&meta, &req).await?;
        let plan_time = plan_start.elapsed();
        let count = splits.len();
        let (rows, bytes, elapsed) = read_splits(&client, &schema, splits, n, None).await?;
        if rows != cfg.rows {
            return Err(backend(format!(
                "ROWID chunks read {rows} rows but the table has {}",
                cfg.rows
            )));
        }
        out.push(Measurement {
            stage: "oracle read".into(),
            detail: format!(
                "ROWID chunks: {count} splits (plan {:.2}s)",
                plan_time.as_secs_f64()
            ),
            parallel: n,
            rows,
            bytes,
            elapsed,
        });
    }
    let batches = std::mem::take(&mut *kept.lock().map_err(|_| backend("poisoned"))?);
    Ok((out, schema, batches))
}

/// Timestamps become `YYYY-MM-DDTHH:MM:SS.ffffff` UTC wall-clock text so
/// Doris `DATETIME(6)` parses them regardless of session time zone.
pub(crate) fn doris_ready(batch: &RecordBatch) -> Result<RecordBatch> {
    let schema = batch.schema();
    let mut fields = Vec::with_capacity(schema.fields().len());
    let mut cols: Vec<ArrayRef> = Vec::with_capacity(schema.fields().len());
    for (f, c) in schema.fields().iter().zip(batch.columns()) {
        if let DataType::Timestamp(unit, Some(_)) = f.data_type() {
            let naive = cast(c, &DataType::Timestamp(*unit, None)).map_err(backend)?;
            cols.push(cast(&naive, &DataType::Utf8).map_err(backend)?);
            fields.push(Field::new(f.name(), DataType::Utf8, f.is_nullable()));
        } else {
            cols.push(c.clone());
            fields.push(f.as_ref().clone());
        }
    }
    RecordBatch::try_new(Arc::new(Schema::new(fields)), cols).map_err(backend)
}

fn format_name(f: Format) -> &'static str {
    match f {
        Format::Csv => "csv",
        Format::CsvZstd => "csv+zstd",
        Format::JsonLines => "json lines",
    }
}

/// Doris Stream Load bench over the given batches.
pub async fn bench_doris(
    doris: &DorisTarget,
    schema: &SourceSchema,
    batches: &[RecordBatch],
    cfg: &BenchConfig,
) -> Result<Vec<Measurement>> {
    if batches.is_empty() {
        return Ok(Vec::new());
    }
    let client = Doris::new(
        &doris.host,
        doris.port,
        &doris.user,
        &doris.password,
        Duration::from_secs(10),
        Duration::from_secs(300),
    )?;
    client
        .discover(|host, port| format!("http://{host}:{port}"))
        .await?;
    let db = format!("dse_it_bench_{}", random_suffix());
    client
        .query(&format!("CREATE DATABASE {db}"))
        .await
        .map_err(|e| backend(format!("create {db}: {e}")))?;
    let result = run_doris(&client, &db, schema, batches, cfg).await;
    if !cfg.keep_objects {
        let _ = client.query(&format!("DROP DATABASE {db} FORCE")).await;
    }
    result
}

async fn run_doris(
    client: &Doris,
    db: &str,
    schema: &SourceSchema,
    batches: &[RecordBatch],
    cfg: &BenchConfig,
) -> Result<Vec<Measurement>> {
    // Re-chunk to `load_rows` per request.
    let arrow_schema = batches[0].schema();
    let all = concat_batches(&arrow_schema, batches).map_err(backend)?;
    let all = doris_ready(&all)?;
    let total = all.num_rows();
    let step = cfg.load_rows.max(1);
    let chunks: Vec<RecordBatch> = (0..total)
        .step_by(step)
        .map(|off| all.slice(off, step.min(total - off)))
        .collect();

    let cols: Vec<String> = schema
        .columns
        .iter()
        .map(|c| format!("`{}` {} NULL", c.name, c.doris_type))
        .collect();
    let key = &schema.columns[0].name;
    let mut out = Vec::new();
    let mut run = 0u64;
    for &format in &cfg.formats {
        // Encode once per format; encode time is reported separately.
        let enc = DorisEncoder(format);
        let enc_start = Instant::now();
        let mut bodies = Vec::with_capacity(chunks.len());
        for c in &chunks {
            bodies.push((c.num_rows(), enc.encode(c.clone()).await?));
        }
        let enc_time = enc_start.elapsed();
        let body_bytes: u64 = bodies.iter().map(|(_, b)| b.len() as u64).sum();
        out.push(Measurement {
            stage: "encode".into(),
            detail: format_name(format).into(),
            parallel: 1,
            rows: total as u64,
            bytes: body_bytes,
            elapsed: enc_time,
        });
        let bodies = Arc::new(bodies);
        for &conc in &cfg.load_concurrency {
            run += 1;
            let table = format!("t{run}");
            client
                .query(&format!(
                    "CREATE TABLE {db}.{table} ({}) DUPLICATE KEY(`{key}`) \
                     DISTRIBUTED BY HASH(`{key}`) BUCKETS 4 \
                     PROPERTIES (\"replication_num\" = \"1\")",
                    cols.join(", ")
                ))
                .await?;
            let next = Arc::new(AtomicU64::new(0));
            let start = Instant::now();
            let mut tasks = Vec::new();
            for _ in 0..conc.max(1) {
                let (client, bodies, next) = (client.clone(), bodies.clone(), next.clone());
                let (db, table) = (db.to_string(), table.clone());
                tasks.push(tokio::spawn(async move {
                    loop {
                        let i = next.fetch_add(1, Ordering::Relaxed) as usize;
                        let Some((_, body)) = bodies.get(i) else {
                            return Ok::<(), Error>(());
                        };
                        client
                            .load(&db, &table, i as u64, format, LoadMode::Off, body.clone())
                            .await?;
                    }
                }));
            }
            for t in tasks {
                t.await.map_err(backend)??;
            }
            let elapsed = start.elapsed();
            let rows = client
                .query(&format!("SELECT COUNT(*) AS n FROM {db}.{table}"))
                .await?
                .first()
                .and_then(|r| r.get::<u64, _>("n"))
                .unwrap_or(0);
            if rows != total as u64 {
                return Err(backend(format!(
                    "Doris has {rows} rows after load, expected {total}"
                )));
            }
            out.push(Measurement {
                stage: "doris stream load".into(),
                detail: format!("{}, {} rows/request", format_name(format), step),
                parallel: conc,
                rows,
                bytes: body_bytes,
                elapsed,
            });
        }
    }
    Ok(out)
}

/// Full run: create the Oracle table, read bench, Doris bench, clean up.
pub async fn run(
    oracle: &OracleTarget,
    doris: Option<&DorisTarget>,
    cfg: &BenchConfig,
) -> Result<Vec<Measurement>> {
    if cfg.rows == 0 {
        return Err(Error::InvalidInput("rows must be positive".into()));
    }
    if cfg.rows > MAX_DEFAULT_ROWS && !cfg.allow_large {
        return Err(Error::InvalidInput(format!(
            "{} rows is above the {MAX_DEFAULT_ROWS} safety cap (~750 MB); pass --allow-large",
            cfg.rows
        )));
    }
    let gen_start = Instant::now();
    let table = OracleTable::create(oracle, cfg.rows).await?;
    let mut out = vec![Measurement {
        stage: "oracle setup".into(),
        detail: format!("generate {}", table.table),
        parallel: 1,
        rows: cfg.rows,
        bytes: 0,
        elapsed: gen_start.elapsed(),
    }];
    let result = async {
        let (m, schema, batches) = bench_source(oracle, &table, cfg).await?;
        out.extend(m);
        if let Some(d) = doris {
            out.extend(bench_doris(d, &schema, &batches, cfg).await?);
        }
        Ok::<(), Error>(())
    }
    .await;
    if !cfg.keep_objects {
        table.drop_table().await?;
    }
    result.map(|()| out)
}

/// Parse a format list like `csv,csv-zstd,json`.
pub fn parse_formats(s: &str) -> Result<Vec<Format>> {
    s.split(',')
        .map(|f| match f.trim().to_ascii_lowercase().as_str() {
            "csv" => Ok(Format::Csv),
            "csv-zstd" | "csv+zstd" | "zstd" => Ok(Format::CsvZstd),
            "json" | "jsonl" | "json-lines" => Ok(Format::JsonLines),
            other => Err(Error::InvalidInput(format!("unknown format {other}"))),
        })
        .collect()
}

/// Parse a list of positive integers like `1,2,4`.
pub fn parse_counts(s: &str) -> Result<Vec<usize>> {
    s.split(',')
        .map(|n| {
            n.trim()
                .parse::<usize>()
                .ok()
                .filter(|v| *v > 0)
                .ok_or_else(|| Error::InvalidInput(format!("bad count {n:?}")))
        })
        .collect()
}

/// Environment-driven targets shared by the binary and the IT.
pub fn oracle_from_env(env: &HashMap<String, String>) -> Option<OracleTarget> {
    let get = |k: &str| env.get(k).filter(|v| !v.is_empty()).cloned();
    Some(OracleTarget {
        dsn: get("DSE_ORACLE_DSN")?,
        owner: get("DSE_ORACLE_OWNER")?,
        owner_password: get("DSE_ORACLE_OWNER_PASSWORD")?,
        reader: get("DSE_ORACLE_USER")?,
        reader_password: get("DSE_ORACLE_PASSWORD")?,
        timezone: get("DSE_ORACLE_TIMEZONE").unwrap_or_else(|| "Asia/Taipei".into()),
    })
}

pub fn doris_from_env(env: &HashMap<String, String>) -> Option<DorisTarget> {
    let host = env.get("DSE_DORIS_MYSQL_HOST").filter(|v| !v.is_empty())?;
    Some(DorisTarget {
        host: host.clone(),
        port: env
            .get("DSE_DORIS_MYSQL_PORT")
            .and_then(|p| p.parse().ok())
            .unwrap_or(9030),
        user: env
            .get("DSE_DORIS_USER")
            .cloned()
            .unwrap_or_else(|| "root".into()),
        password: env.get("DSE_DORIS_PASSWORD").cloned().unwrap_or_default(),
    })
}

/// Timestamp type check helper used by tests.
pub fn is_utc_timestamp(dt: &DataType) -> bool {
    matches!(dt, DataType::Timestamp(TimeUnit::Microsecond, Some(tz)) if tz.as_ref() == "UTC")
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::{Int64Array, TimestampMicrosecondArray};

    #[test]
    fn parses_lists() {
        assert_eq!(parse_counts("1, 2,4").unwrap(), vec![1, 2, 4]);
        assert!(parse_counts("0").is_err());
        assert!(parse_counts("x").is_err());
        assert_eq!(parse_formats("csv,json").unwrap().len(), 2);
        assert!(parse_formats("parquet").is_err());
    }

    #[test]
    fn markdown_table_has_header_and_rates() {
        let t = markdown_table(&[Measurement {
            stage: "oracle read".into(),
            detail: "x".into(),
            parallel: 2,
            rows: 1000,
            bytes: 2_000_000,
            elapsed: Duration::from_secs(2),
        }]);
        assert!(t.starts_with("| stage |"));
        assert!(t.contains("| oracle read | x | 2 | 1000 | 2.0 | 2.00 | 500 | 1.0 |"));
    }

    #[test]
    fn doris_ready_formats_utc_timestamps_as_text() {
        let ts = TimestampMicrosecondArray::from(vec![Some(1_750_000_000_123_456), None])
            .with_timezone("UTC");
        assert!(is_utc_timestamp(ts.data_type()));
        let schema = Arc::new(Schema::new(vec![
            Field::new("ID", DataType::Int64, false),
            Field::new("AT", ts.data_type().clone(), true),
        ]));
        let b = RecordBatch::try_new(
            schema,
            vec![Arc::new(Int64Array::from(vec![1, 2])), Arc::new(ts)],
        )
        .unwrap();
        let out = doris_ready(&b).unwrap();
        let s = out
            .column(1)
            .as_any()
            .downcast_ref::<arrow::array::StringArray>()
            .unwrap();
        assert_eq!(s.value(0), "2025-06-15T15:06:40.123456");
        assert!(s.is_null(1));
        assert!(arrow_bytes(&out) > 0);
    }

    #[test]
    fn env_targets() {
        let mut env = HashMap::new();
        assert!(oracle_from_env(&env).is_none());
        for (k, v) in [
            ("DSE_ORACLE_DSN", "oracle:1521/FREEPDB1"),
            ("DSE_ORACLE_OWNER", "O"),
            ("DSE_ORACLE_OWNER_PASSWORD", "p"),
            ("DSE_ORACLE_USER", "R"),
            ("DSE_ORACLE_PASSWORD", "q"),
            ("DSE_DORIS_MYSQL_HOST", "doris-fe"),
        ] {
            env.insert(k.to_string(), v.to_string());
        }
        assert_eq!(oracle_from_env(&env).unwrap().timezone, "Asia/Taipei");
        let d = doris_from_env(&env).unwrap();
        assert_eq!(
            (d.port, d.user.as_str(), d.password.as_str()),
            (9030, "root", "")
        );
    }
}
