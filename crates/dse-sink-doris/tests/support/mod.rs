//! Shared helpers for the live Doris integration tests (`--features it`).
//!
//! Every test runs in its own random `dse_it_*` database that is dropped afterwards. Log and raw
//! tables are created through `dse_sink_doris::ddl` and log rows are written through
//! `DorisLogSink`; the same `LogBatch`es go to `FakeDoris`.
#![allow(dead_code)]
use chrono::{DateTime, Utc};
use dse_core::meta_columns::MetaColumn;
use dse_engine::{
    CdcOp, Datum, FakeDoris, FakeRawRow, LogSink, Row, TableSchema, payload::LogMeta,
    testkit::rows_to_batch, traits::LogBatch,
};
use dse_sink_doris::{
    Doris,
    apply::{Bindings, TableBinding},
    ddl::{DdlOptions, DdlReport, TableDdl},
    log_sink::DorisLogSink,
};
use mysql_async::prelude::Queryable;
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
    doris
        .query(&format!("CREATE DATABASE `{db}_v`"))
        .await
        .unwrap();
    let result = tokio::spawn(body(doris.clone(), db.clone())).await;
    for d in [format!("{db}_v"), db] {
        doris
            .query(&format!("DROP DATABASE IF EXISTS `{d}` FORCE"))
            .await
            .unwrap();
    }
    if let Err(e) = result {
        std::panic::resume_unwind(e.into_panic());
    }
}

fn m(schema: &TableSchema, c: MetaColumn) -> String {
    format!("`{}`", schema.meta_name(c))
}

/// Log, raw and raw_v (in `{db}_v`) created through `dse_sink_doris::ddl`.
pub async fn create_tables(doris: &Doris, b: &TableBinding) -> DdlReport {
    let report = table_ddl(b).ensure(doris).await.unwrap();
    assert!(report.is_clean(), "{:?}", report.diffs);
    report
}

pub fn table_ddl(b: &TableBinding) -> TableDdl {
    TableDdl::new(b.clone(), &format!("{}_v", b.raw_db))
        .with_source_type("LOT_ID", "VARCHAR(192)")
        .with_options(DdlOptions {
            buckets: Some(1),
            replication_num: Some(1),
        })
}

/// One CDC row in a test log batch.
#[derive(Debug, Clone)]
pub struct LogSpec {
    pub serial: u64,
    pub op: CdcOp,
    pub epoch: u32,
    pub row: Row,
    /// CDC_CREATED_AT override; default `base_us()` plus about a second per serial.
    pub created_us: Option<i64>,
}

pub fn seq_of(spec: &LogSpec) -> i128 {
    let sub = match spec.op {
        CdcOp::BeforeUpdate => 0,
        _ => 1,
    };
    dse_core::seq::encode(spec.epoch, spec.serial, sub).unwrap()
}

/// One hour ago (whole seconds): log rows must fall inside the dynamic partitions.
pub fn base_us() -> i64 {
    static BASE: std::sync::OnceLock<i64> = std::sync::OnceLock::new();
    *BASE.get_or_init(|| (chrono::Utc::now().timestamp() - 3600) * 1_000_000)
}

fn created_us(serial: u64) -> i64 {
    base_us() + serial as i64 * 1_000_123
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
        let schema = Arc::clone(&self.binding.schema);
        self.write_as(batch_id, specs, &schema).await;
    }

    /// Like [`Self::write`], but the fake receives the batch laid out with `fake_schema`
    /// (same rows, possibly different metadata names).
    pub async fn write_as(
        &mut self,
        batch_id: u64,
        specs: &[LogSpec],
        fake_schema: &Arc<TableSchema>,
    ) {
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
            let cols: Vec<arrow::array::ArrayRef> = source
                .columns()
                .iter()
                .map(|c| arrow::compute::take(c.as_ref(), &pick, None).unwrap())
                .collect();
            let serials: Vec<u64> = idx.iter().map(|i| specs[*i].serial).collect();
            let ops: Vec<CdcOp> = idx.iter().map(|i| specs[*i].op).collect();
            let created: Vec<i64> = idx
                .iter()
                .map(|i| {
                    specs[*i]
                        .created_us
                        .unwrap_or_else(|| created_us(specs[*i].serial))
                })
                .collect();
            let seqs: Vec<i128> = idx.iter().map(|i| seq_of(&specs[*i])).collect();
            let ids: Vec<u64> = idx.iter().map(|i| log_ids[*i]).collect();
            let meta = LogMeta {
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
                extracted_at_us: base_us(),
                cdc_rowids: None,
            };
            let make = |s: &Arc<TableSchema>, cols: Vec<arrow::array::ArrayRef>| LogBatch {
                table: s.table.clone(),
                schema: Arc::clone(s),
                batch_id,
                label: label.clone(),
                bytes_len: 0,
                data: s.build_log_batch(cols, &meta).unwrap(),
            };
            self.fake
                .write_log(&make(fake_schema, cols.clone()))
                .await
                .unwrap();
            let batch = make(schema, cols);
            let bindings = Bindings::default();
            bindings.insert(self.binding.clone()).unwrap();
            let receipt = DorisLogSink::new(self.doris.clone(), bindings)
                .write_log(&batch)
                .await
                .unwrap();
            assert_eq!(receipt.rows_written, batch.num_rows() as u64);
        }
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
