//! Shared helpers for the live Doris integration tests (`--features it`).
//!
//! Every test runs in its own random `dse_it_*` database that is dropped afterwards. Log and raw
//! tables are created with plain DDL here; the sink's DDL module is not used.
#![allow(dead_code)]
use arrow::datatypes::DataType;
use chrono::{DateTime, Utc};
use dse_core::meta_columns::MetaColumn;
use dse_engine::{
    CdcOp, Datum, FakeDoris, FakeRawRow, LogSink, Row, TableSchema, payload::LogMeta,
    testkit::rows_to_batch, traits::LogBatch,
};
use dse_sink_doris::{
    Doris, Format, LoadMode,
    apply::{TableBinding, doris_type},
};
use mysql_async::prelude::Queryable;
use serde_json::{Map, Value, json};
use std::{future::Future, sync::Arc, time::Duration};

pub fn connect() -> Option<Doris> {
    let Ok(host) = std::env::var("DSE_DORIS_MYSQL_HOST") else {
        assert!(
            std::env::var("DSE_IT_REQUIRED").as_deref() != Ok("1"),
            "Doris environment required"
        );
        eprintln!("Skipping Doris integration test: DSE_DORIS_MYSQL_HOST unset");
        return None;
    };
    let port = std::env::var("DSE_DORIS_MYSQL_PORT")
        .unwrap_or_else(|_| "9030".into())
        .parse()
        .unwrap();
    let user = std::env::var("DSE_DORIS_USER").unwrap_or_else(|_| "root".into());
    let password = std::env::var("DSE_DORIS_PASSWORD").unwrap_or_default();
    Some(
        Doris::new(
            &host,
            port,
            &user,
            &password,
            Duration::from_secs(5),
            Duration::from_secs(120),
        )
        .unwrap(),
    )
}

/// Run `body` against a fresh `dse_it_*` database, dropping it even when the body panics.
pub async fn with_db<F, Fut>(body: F)
where
    F: FnOnce(Doris, String) -> Fut,
    Fut: Future<Output = ()> + Send + 'static,
{
    let Some(doris) = connect() else { return };
    let host = std::env::var("DSE_DORIS_BE_HOST").unwrap_or_else(|_| "127.0.0.1".into());
    doris
        .discover(move |_, p| format!("http://{host}:{p}"))
        .await
        .unwrap();
    let db = format!("dse_it_{}", uuid::Uuid::new_v4().simple());
    doris
        .query(&format!("CREATE DATABASE `{db}`"))
        .await
        .unwrap();
    let result = tokio::spawn(body(doris.clone(), db.clone())).await;
    doris
        .query(&format!("DROP DATABASE IF EXISTS `{db}` FORCE"))
        .await
        .unwrap();
    if let Err(e) = result {
        std::panic::resume_unwind(e.into_panic());
    }
}

fn source_type(schema: &TableSchema, i: usize) -> String {
    let c = &schema.columns[i];
    match c.data_type {
        // STRING cannot be a key column.
        DataType::Utf8 if schema.unique_key.contains(&c.name) => "VARCHAR(255)".into(),
        DataType::Utf8 => "VARCHAR(1024)".into(),
        ref t => doris_type(t).unwrap(),
    }
}

fn m(schema: &TableSchema, c: MetaColumn) -> String {
    format!("`{}`", schema.meta_name(c))
}

/// Log table like docs/schema.md section 2, without partitions.
pub fn log_ddl(b: &TableBinding) -> String {
    let s = &b.schema;
    let col = |c, t: &str| format!("{} {t}", m(s, c));
    let cols = [
        col(MetaColumn::CdcDate, "DATE NOT NULL"),
        col(MetaColumn::SerialId, "BIGINT NOT NULL"),
        col(MetaColumn::Op, "CHAR(1) NOT NULL"),
        col(MetaColumn::CdcCreatedAt, "DATETIME(6) NOT NULL"),
        col(MetaColumn::Src, "VARCHAR(16) NOT NULL"),
        col(MetaColumn::Epoch, "INT NOT NULL"),
        col(MetaColumn::Seq, "LARGEINT NOT NULL"),
        col(MetaColumn::BatchId, "BIGINT NOT NULL"),
        col(MetaColumn::SplitId, "BIGINT NULL"),
        col(MetaColumn::JobId, "BIGINT NOT NULL"),
        col(MetaColumn::Worker, "VARCHAR(64) NOT NULL"),
        col(MetaColumn::Label, "VARCHAR(128) NOT NULL"),
        col(MetaColumn::LogId, "BIGINT NOT NULL"),
        col(MetaColumn::ExtractedAt, "DATETIME(6) NOT NULL"),
        col(
            MetaColumn::IngestedAt,
            "DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6)",
        ),
        col(MetaColumn::JsonPayload, "VARIANT NOT NULL"),
    ];
    format!(
        "CREATE TABLE {} ({}) DUPLICATE KEY({}, {}) DISTRIBUTED BY HASH({}) BUCKETS 1 \
         PROPERTIES ('replication_num' = '1')",
        b.log().unwrap(),
        cols.join(", "),
        m(s, MetaColumn::CdcDate),
        m(s, MetaColumn::SerialId),
        m(s, MetaColumn::SerialId)
    )
}

/// Raw table like docs/schema.md section 3.
pub fn raw_ddl(b: &TableBinding) -> String {
    let s = &b.schema;
    let mut cols: Vec<String> = s
        .columns
        .iter()
        .enumerate()
        .map(|(i, c)| {
            format!(
                "`{}` {} {}",
                c.name,
                source_type(s, i),
                if c.nullable { "NULL" } else { "NOT NULL" }
            )
        })
        .collect();
    let col = |c, t: &str| format!("{} {t}", m(s, c));
    cols.extend([
        col(MetaColumn::SerialId, "BIGINT NULL"),
        col(MetaColumn::Op, "CHAR(1) NULL"),
        col(MetaColumn::CdcCreatedAt, "DATETIME(6) NULL"),
        col(MetaColumn::Src, "VARCHAR(16) NOT NULL"),
        col(MetaColumn::Epoch, "INT NOT NULL"),
        col(MetaColumn::LogId, "BIGINT NULL"),
        col(MetaColumn::BatchId, "BIGINT NULL"),
        col(MetaColumn::IngestedAt, "DATETIME(6) NULL"),
        col(MetaColumn::Seq, "LARGEINT NOT NULL"),
        col(MetaColumn::Mode, "VARCHAR(16) NOT NULL"),
        col(MetaColumn::JobId, "BIGINT NOT NULL"),
        col(MetaColumn::SplitId, "BIGINT NULL"),
        col(MetaColumn::Worker, "VARCHAR(64) NOT NULL"),
        col(MetaColumn::ExtractedAt, "DATETIME(6) NOT NULL"),
        col(MetaColumn::IsDeleted, "TINYINT NOT NULL DEFAULT '0'"),
        col(MetaColumn::DeletedAt, "DATETIME(6) NULL"),
        col(MetaColumn::WriteId, "BIGINT NOT NULL"),
        col(
            MetaColumn::WrittenAt,
            "DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6)",
        ),
    ]);
    let keys: Vec<String> = s.unique_key.iter().map(|k| format!("`{k}`")).collect();
    format!(
        "CREATE TABLE {} ({}) UNIQUE KEY({}) DISTRIBUTED BY HASH({}) BUCKETS 2 \
         PROPERTIES ('replication_num' = '1', 'enable_unique_key_merge_on_write' = 'true', \
         'function_column.sequence_col' = '{}')",
        b.raw(dse_engine::RawTarget::Live).unwrap(),
        cols.join(", "),
        keys.join(", "),
        keys[0],
        s.meta_name(MetaColumn::Seq)
    )
}

pub async fn create_tables(doris: &Doris, b: &TableBinding) {
    doris.query(&log_ddl(b)).await.unwrap();
    doris.query(&raw_ddl(b)).await.unwrap();
}

/// One CDC row in a test log batch.
#[derive(Debug, Clone)]
pub struct LogSpec {
    pub serial: u64,
    pub op: CdcOp,
    pub epoch: u32,
    pub row: Row,
}

pub fn seq_of(spec: &LogSpec) -> i128 {
    let sub = match spec.op {
        CdcOp::BeforeUpdate => 0,
        _ => 1,
    };
    dse_core::seq::encode(spec.epoch, spec.serial, sub).unwrap()
}

pub const BASE_US: i64 = 1_766_000_000_000_000;

fn created_us(serial: u64) -> i64 {
    BASE_US + serial as i64 * 1_000_123
}

pub fn ts_text(us: i64) -> String {
    DateTime::<Utc>::from_timestamp_micros(us)
        .unwrap()
        .format("%Y-%m-%d %H:%M:%S%.6f")
        .to_string()
}

pub fn decimal_text(value: i128, scale: i8) -> String {
    if scale <= 0 {
        return value.to_string();
    }
    let p = 10i128.pow(scale as u32);
    let sign = if value < 0 { "-" } else { "" };
    format!(
        "{sign}{}.{:0width$}",
        (value / p).abs(),
        (value % p).abs(),
        width = scale as usize
    )
}

/// Doris text rendering of a value (what the MySQL text protocol returns).
pub fn datum_text(d: &Datum) -> Option<String> {
    match d {
        Datum::Null => None,
        Datum::Bool(b) => Some(if *b { "1" } else { "0" }.into()),
        Datum::Int(v) => Some(v.to_string()),
        Datum::UInt(v) => Some(v.to_string()),
        Datum::Str(s) => Some(s.clone()),
        Datum::Decimal { value, scale } => Some(decimal_text(*value, *scale)),
        Datum::Timestamp(us) => Some(ts_text(*us)),
        Datum::Date(d) => Some(
            (chrono::NaiveDate::from_ymd_opt(1970, 1, 1).unwrap()
                + chrono::Duration::days(i64::from(*d)))
            .to_string(),
        ),
    }
}

/// JSON payload value following the payload contract in `dse_sink_doris::apply`.
fn payload_value(d: &Datum) -> Value {
    match d {
        Datum::Null => Value::Null,
        Datum::Bool(b) => json!(b),
        Datum::Int(v) => json!(v),
        Datum::UInt(v) => json!(v),
        Datum::Str(s) => json!(s),
        Datum::Decimal { .. } | Datum::Timestamp(_) | Datum::Date(_) => {
            json!(datum_text(d).unwrap())
        }
    }
}

/// Write one log batch to both FakeDoris and the real Doris log table.
pub struct LogWriter<'a> {
    pub doris: &'a Doris,
    pub fake: &'a FakeDoris,
    pub db: &'a str,
    pub binding: &'a TableBinding,
    pub next_log_id: u64,
}

impl LogWriter<'_> {
    pub async fn write(&mut self, batch_id: u64, specs: &[LogSpec]) {
        let schema: &Arc<TableSchema> = &self.binding.schema;
        let rows: Vec<Row> = specs.iter().map(|s| s.row.clone()).collect();
        let source = rows_to_batch(schema, &rows).unwrap();
        let log_ids: Vec<u64> = (0..specs.len() as u64)
            .map(|i| self.next_log_id + i)
            .collect();
        self.next_log_id += specs.len() as u64;
        // The fake needs one epoch per batch; split by epoch.
        let mut epochs: Vec<u32> = specs.iter().map(|s| s.epoch).collect();
        epochs.dedup();
        epochs.sort_unstable();
        epochs.dedup();
        let label = format!("log_{batch_id}");
        for epoch in epochs {
            let idx: Vec<usize> = (0..specs.len())
                .filter(|i| specs[*i].epoch == epoch)
                .collect();
            let pick =
                arrow::array::UInt32Array::from(idx.iter().map(|i| *i as u32).collect::<Vec<_>>());
            let cols = source
                .columns()
                .iter()
                .map(|c| arrow::compute::take(c.as_ref(), &pick, None).unwrap())
                .collect();
            let serials: Vec<u64> = idx.iter().map(|i| specs[*i].serial).collect();
            let ops: Vec<CdcOp> = idx.iter().map(|i| specs[*i].op).collect();
            let created: Vec<i64> = serials.iter().map(|s| created_us(*s)).collect();
            let seqs: Vec<i128> = idx.iter().map(|i| seq_of(&specs[*i])).collect();
            let ids: Vec<u64> = idx.iter().map(|i| log_ids[*i]).collect();
            let data = schema
                .build_log_batch(
                    cols,
                    &LogMeta {
                        serial_ids: &serials,
                        ops: &ops,
                        created_us: &created,
                        seqs: &seqs,
                        log_ids: &ids,
                        src: "MFGA",
                        epoch,
                        batch_id,
                        split_id: None,
                        job_id: 1,
                        worker: "it",
                        label: &label,
                        extracted_at_us: BASE_US,
                    },
                )
                .unwrap();
            self.fake
                .write_log(&LogBatch {
                    table: schema.table.clone(),
                    schema: Arc::clone(schema),
                    batch_id,
                    label: label.clone(),
                    bytes_len: 0,
                    data,
                })
                .await
                .unwrap();
        }

        let mut body = Vec::new();
        for (i, spec) in specs.iter().enumerate() {
            let mut payload = Map::new();
            for (c, d) in schema.columns.iter().zip(&spec.row) {
                payload.insert(c.name.clone(), payload_value(d));
            }
            let created = created_us(spec.serial);
            let n = |c| schema.meta_name(c).to_string();
            let mut obj = Map::new();
            obj.insert(n(MetaColumn::CdcDate), json!(ts_text(created)[..10]));
            obj.insert(n(MetaColumn::SerialId), json!(spec.serial));
            obj.insert(n(MetaColumn::Op), json!(spec.op.as_str()));
            obj.insert(n(MetaColumn::CdcCreatedAt), json!(ts_text(created)));
            obj.insert(n(MetaColumn::Src), json!("MFGA"));
            obj.insert(n(MetaColumn::Epoch), json!(spec.epoch));
            obj.insert(n(MetaColumn::Seq), json!(seq_of(spec).to_string()));
            obj.insert(n(MetaColumn::BatchId), json!(batch_id));
            obj.insert(n(MetaColumn::SplitId), Value::Null);
            obj.insert(n(MetaColumn::JobId), json!(1));
            obj.insert(n(MetaColumn::Worker), json!("it"));
            obj.insert(n(MetaColumn::Label), json!(label));
            obj.insert(n(MetaColumn::LogId), json!(log_ids[i]));
            obj.insert(n(MetaColumn::ExtractedAt), json!(ts_text(BASE_US)));
            obj.insert(n(MetaColumn::JsonPayload), Value::Object(payload));
            serde_json::to_writer(&mut body, &Value::Object(obj)).unwrap();
            body.push(b'\n');
        }
        self.doris
            .load(
                self.db,
                &self.binding.log_table,
                batch_id,
                Format::JsonLines,
                LoadMode::Off,
                body,
            )
            .await
            .unwrap();
    }
}

/// Comparable raw row: source values then seq, epoch, src, is_deleted, serial, op, batch, mode.
pub type RawText = Vec<Option<String>>;

pub fn fake_text(r: &FakeRawRow) -> RawText {
    let mut out: RawText = r.row.iter().map(datum_text).collect();
    out.extend([
        Some(r.seq.to_string()),
        Some(r.epoch.to_string()),
        Some(r.src.clone()),
        Some(if r.is_deleted { "1" } else { "0" }.into()),
        r.serial_id.map(|v| v.to_string()),
        r.op.map(|o| o.as_str().to_string()),
        r.batch_id.map(|v| v.to_string()),
        Some(r.mode.clone()),
    ]);
    out
}

pub fn fake_raw(fake: &FakeDoris, table: &str) -> Vec<RawText> {
    let mut v: Vec<RawText> = fake.raw_all(table).values().map(fake_text).collect();
    v.sort();
    v
}

/// All rows of a raw table (live or shadow), rendered like [`fake_text`].
pub async fn doris_raw(
    doris: &Doris,
    b: &TableBinding,
    target: dse_engine::RawTarget,
) -> Vec<RawText> {
    let s = &b.schema;
    let mut cols: Vec<String> = s
        .columns
        .iter()
        .map(|c| format!("CAST(`{}` AS STRING)", c.name))
        .collect();
    for c in [
        MetaColumn::Seq,
        MetaColumn::Epoch,
        MetaColumn::Src,
        MetaColumn::IsDeleted,
        MetaColumn::SerialId,
        MetaColumn::Op,
        MetaColumn::BatchId,
        MetaColumn::Mode,
    ] {
        cols.push(format!("CAST({} AS STRING)", m(s, c)));
    }
    let sql = format!("SELECT {} FROM {}", cols.join(", "), b.raw(target).unwrap());
    let mut conn = doris.sql.get_conn().await.unwrap();
    let rows: Vec<mysql_async::Row> = conn.query(sql).await.unwrap();
    let mut out: Vec<RawText> = rows
        .into_iter()
        .map(|r| {
            (0..r.len())
                .map(|i| r.get::<Option<String>, _>(i).unwrap())
                .collect()
        })
        .collect();
    out.sort();
    out
}

/// Tiny deterministic RNG for the differential tests.
pub struct Rng(pub u64);
impl Rng {
    pub fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }
    pub fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }
}

/// Log and raw tables in one test database (`{table}_log` and `{table}`).
pub fn binding(schema: Arc<TableSchema>, db: &str) -> TableBinding {
    let mut b = TableBinding::new(schema, db, db);
    b.log_table = format!("{}_log", b.raw_table);
    b
}
