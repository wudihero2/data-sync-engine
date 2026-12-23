//! CDC bench modes.
//!
//! - **many-tables**: N small source tables, each with a CDC table, sequence and
//!   row trigger (I / B+U / D, B and U share a serial id). A seeded Rust generator
//!   drives a mixed I/U/D workload; a poller runs the change probe, pulls changed
//!   tables with `read_cdc_after_hw` + hole re-poll, and writes each pull to a Doris
//!   log table with Stream Load. Lag per change is measured against the CDC
//!   created-at time: *pull lag* when the rows are in memory, *log lag* when the
//!   Stream Load returned. Percentiles per table and overall.
//! - **cdc-probe**: time of the grouped `UNION ALL MAX(SERIAL_ID)` change probe as
//!   the table count and group size grow, next to the bare connect time.
//!
//! Engine metadata columns in the Doris log tables are named through
//! `MetaColumnNames`; nothing here hard-codes a physical metadata name.

use crate::{DorisTarget, OracleTarget, StaticSecret, backend, doris_ready, random_suffix};
use arrow::array::{Array, TimestampMicrosecondArray};
use arrow::compute::concat_batches;
use arrow::record_batch::RecordBatch;
use chrono::Utc;
use dse_core::cdc_holes::Tracker;
use dse_core::meta_columns::{MetaColumn, MetaColumnNames};
use dse_core::traits::Encoder;
use dse_core::{Error, Result};
use dse_sink_doris::{Doris, DorisEncoder, Format, LoadMode};
use dse_source_oracle::{
    CdcColumnNames, ChangeProbeTarget, OracleClient, OracleConfig, OracleConnector, SourceSchema,
    SourceSchemaOptions, rename_cdc_fields,
};
use std::fmt::Write as _;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};
use tokio::sync::{Mutex, Semaphore};

/// Hard cap on generated tables (the 3,000-table target plus headroom).
pub const MAX_TABLES: usize = 5_000;

#[derive(Debug, Clone)]
pub struct CdcBenchConfig {
    /// many-tables: number of CDC tables.
    pub tables: usize,
    /// Workload duration.
    pub duration: Duration,
    /// Total operations per second across all writers.
    pub ops_per_sec: u32,
    pub writers: usize,
    /// Weights for insert / update / delete.
    pub mix: [u32; 3],
    /// Concurrent table pulls (and Stream Loads) per poll round.
    pub pollers: usize,
    pub poll_interval: Duration,
    pub max_rows_per_read: usize,
    /// Change-probe group size used by the many-tables poller.
    pub probe_group: usize,
    /// Per-table lag rows to print (worst p99 first); the overall row is always printed.
    pub per_table_rows: usize,
    /// Time to wait for the pipeline to catch up after the workload stops.
    pub drain_timeout: Duration,
    /// cdc-probe: table counts to measure.
    pub probe_counts: Vec<usize>,
    /// cdc-probe: group sizes to measure.
    pub probe_groups: Vec<usize>,
    pub probe_repeats: usize,
    /// Physical names for the metadata columns in the Doris log tables.
    pub meta_names: MetaColumnNames,
    pub seed: u64,
    pub keep_objects: bool,
}

impl Default for CdcBenchConfig {
    fn default() -> Self {
        Self {
            tables: 50,
            duration: Duration::from_secs(30),
            ops_per_sec: 100,
            writers: 4,
            mix: [50, 35, 15],
            pollers: 8,
            poll_interval: Duration::from_secs(1),
            max_rows_per_read: 10_000,
            probe_group: 100,
            per_table_rows: 10,
            drain_timeout: Duration::from_secs(120),
            probe_counts: vec![10, 50, 200],
            probe_groups: vec![50, 200],
            probe_repeats: 20,
            meta_names: MetaColumnNames::defaults(),
            seed: 42,
            keep_objects: false,
        }
    }
}

/// Small deterministic PRNG (xorshift64*), enough for workload shaping.
#[derive(Debug, Clone)]
pub struct Rng(u64);

impl Rng {
    pub fn new(seed: u64) -> Self {
        Self(seed.max(1))
    }
    pub fn next_u64(&mut self) -> u64 {
        let mut x = self.0;
        x ^= x >> 12;
        x ^= x << 25;
        x ^= x >> 27;
        self.0 = x;
        x.wrapping_mul(0x2545_F491_4F6C_DD1D)
    }
    pub fn below(&mut self, n: u64) -> u64 {
        if n == 0 { 0 } else { self.next_u64() % n }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Op {
    Insert,
    Update,
    Delete,
}

/// Pick an operation by weight; with no live rows only inserts are possible.
pub fn pick_op(rng: &mut Rng, mix: [u32; 3], live: usize) -> Op {
    if live == 0 {
        return Op::Insert;
    }
    let total = u64::from(mix[0] + mix[1] + mix[2]).max(1);
    let r = rng.below(total);
    if r < u64::from(mix[0]) {
        Op::Insert
    } else if r < u64::from(mix[0] + mix[1]) {
        Op::Update
    } else {
        Op::Delete
    }
}

/// Nearest-rank percentile of sorted values.
pub fn percentile(sorted: &[f64], p: f64) -> f64 {
    if sorted.is_empty() {
        return f64::NAN;
    }
    let rank = ((p / 100.0) * sorted.len() as f64).ceil() as usize;
    sorted[rank.clamp(1, sorted.len()) - 1]
}

/// Lag samples (milliseconds) for one table.
#[derive(Debug, Clone, Default)]
pub struct LagStats {
    pub pull_ms: Vec<f64>,
    pub log_ms: Vec<f64>,
    pub pulls: u64,
    pub loads: u64,
}

impl LagStats {
    fn sorted(&self) -> (Vec<f64>, Vec<f64>) {
        let mut a = self.pull_ms.clone();
        let mut b = self.log_ms.clone();
        a.sort_by(f64::total_cmp);
        b.sort_by(f64::total_cmp);
        (a, b)
    }
}

fn lag_row(scope: &str, s: &LagStats) -> String {
    let (pull, log) = s.sorted();
    let f = |v: f64| {
        if v.is_nan() {
            "-".to_string()
        } else {
            format!("{v:.0}")
        }
    };
    format!(
        "| {scope} | {} | {} | {} | {} | {} | {} | {} | {} |\n",
        pull.len(),
        s.pulls,
        f(percentile(&pull, 50.0)),
        f(percentile(&pull, 95.0)),
        f(percentile(&pull, 99.0)),
        f(percentile(&log, 50.0)),
        f(percentile(&log, 95.0)),
        f(percentile(&log, 99.0)),
    )
}

/// Result of a many-tables run.
#[derive(Debug, Clone, Default)]
pub struct ManyTablesResult {
    pub tables: usize,
    pub setup: Duration,
    pub workload: Duration,
    pub drain: Duration,
    pub ops: [u64; 3],
    pub cdc_rows: u64,
    pub loaded_rows: u64,
    pub probe_rounds: u64,
    pub per_table: Vec<(String, LagStats)>,
    pub doris: bool,
}

impl ManyTablesResult {
    pub fn markdown(&self, per_table_rows: usize) -> String {
        let mut out = String::new();
        let _ = writeln!(out, "| metric | value |\n|---|---:|");
        let rows = [
            ("tables", self.tables.to_string()),
            ("setup seconds", format!("{:.1}", self.setup.as_secs_f64())),
            (
                "workload seconds",
                format!("{:.1}", self.workload.as_secs_f64()),
            ),
            ("drain seconds", format!("{:.1}", self.drain.as_secs_f64())),
            (
                "operations I / U / D",
                format!("{} / {} / {}", self.ops[0], self.ops[1], self.ops[2]),
            ),
            ("CDC rows", self.cdc_rows.to_string()),
            (
                if self.doris {
                    "rows written to Doris log"
                } else {
                    "rows pulled (Doris skipped)"
                },
                self.loaded_rows.to_string(),
            ),
            ("probe rounds", self.probe_rounds.to_string()),
        ];
        for (k, v) in rows {
            let _ = writeln!(out, "| {k} | {v} |");
        }
        out.push_str(
            "\nLag from CDC created-at, milliseconds (log = Stream Load returned).\n\n\
             | scope | changes | pulls | pull p50 | pull p95 | pull p99 | log p50 | log p95 | log p99 |\n\
             |---|---:|---:|---:|---:|---:|---:|---:|---:|\n",
        );
        let mut all = LagStats::default();
        for (_, s) in &self.per_table {
            all.pull_ms.extend(&s.pull_ms);
            all.log_ms.extend(&s.log_ms);
            all.pulls += s.pulls;
            all.loads += s.loads;
        }
        out.push_str(&lag_row("all tables", &all));
        let mut worst: Vec<&(String, LagStats)> = self.per_table.iter().collect();
        let key = |s: &LagStats| {
            let (p, l) = s.sorted();
            let v = if l.is_empty() { p } else { l };
            percentile(&v, 99.0)
        };
        worst.sort_by(|a, b| key(&b.1).total_cmp(&key(&a.1)));
        for (name, s) in worst.into_iter().take(per_table_rows) {
            out.push_str(&lag_row(name, s));
        }
        out
    }
}

/// Throwaway CDC tables `B<suffix>T<i>` / `B<suffix>C<i>` with sequence and trigger.
pub struct CdcTables {
    pub target: OracleTarget,
    pub prefix: String,
    pub count: usize,
}

impl CdcTables {
    pub fn source(&self, i: usize) -> String {
        format!("{}T{i:04}", self.prefix)
    }
    pub fn cdc(&self, i: usize) -> String {
        format!("{}C{i:04}", self.prefix)
    }

    fn ddl(prefix: &str, i: usize) -> Vec<String> {
        let (t, c, s, g, k, x) = (
            format!("{prefix}T{i:04}"),
            format!("{prefix}C{i:04}"),
            format!("{prefix}S{i:04}"),
            format!("{prefix}G{i:04}"),
            format!("{prefix}K{i:04}"),
            format!("{prefix}X{i:04}"),
        );
        let cols = "ID NUMBER(12), QTY NUMBER(12,2), STATUS VARCHAR2(16), NOTE VARCHAR2(64), UPDATED_AT TIMESTAMP(6)";
        let row = |side: &str, op: &str| {
            format!(
                "INSERT INTO {c} VALUES (:{side}.ID, :{side}.QTY, :{side}.STATUS, :{side}.NOTE, :{side}.UPDATED_AT, v, t, '{op}');"
            )
        };
        vec![
            format!(
                "CREATE TABLE {t} (ID NUMBER(12) NOT NULL, QTY NUMBER(12,2), STATUS VARCHAR2(16), \
                 NOTE VARCHAR2(64), UPDATED_AT TIMESTAMP(6), CONSTRAINT {k} PRIMARY KEY (ID))"
            ),
            format!(
                "CREATE TABLE {c} ({cols}, SERIAL_ID NUMBER(19) NOT NULL, \
                 CDC_CREATED_AT TIMESTAMP(6) NOT NULL, OP_TYPE CHAR(1) NOT NULL)"
            ),
            format!("CREATE INDEX {x} ON {c} (SERIAL_ID)"),
            format!("CREATE SEQUENCE {s} ORDER CACHE 20"),
            format!(
                "CREATE OR REPLACE TRIGGER {g} AFTER INSERT OR UPDATE OR DELETE ON {t} FOR EACH ROW \
                 DECLARE v NUMBER; t TIMESTAMP(6) := SYS_EXTRACT_UTC(SYSTIMESTAMP); \
                 BEGIN v := {s}.NEXTVAL; \
                 IF INSERTING THEN {} ELSIF DELETING THEN {} ELSE {} {} END IF; END;",
                row("NEW", "I"),
                row("OLD", "D"),
                row("OLD", "B"),
                row("NEW", "U")
            ),
        ]
    }

    /// Create `count` tables with `parallel` owner connections.
    pub async fn create(target: &OracleTarget, count: usize, parallel: usize) -> Result<Self> {
        if count == 0 || count > MAX_TABLES {
            return Err(Error::InvalidInput(format!(
                "table count must be within 1..={MAX_TABLES}"
            )));
        }
        let prefix = format!("B{}", &random_suffix().to_ascii_uppercase()[..6]);
        let me = Self {
            target: target.clone(),
            prefix: prefix.clone(),
            count,
        };
        let mut tasks = Vec::new();
        let parallel = parallel.clamp(1, 8);
        for w in 0..parallel {
            let (t, prefix) = (target.clone(), prefix.clone());
            tasks.push(tokio::task::spawn_blocking(move || -> Result<()> {
                let conn = oracle::Connection::connect(&t.owner, &t.owner_password, &t.dsn)
                    .map_err(backend)?;
                for i in (w..count).step_by(parallel) {
                    for sql in Self::ddl(&prefix, i) {
                        conn.execute(&sql, &[])
                            .map_err(|e| backend(format!("{sql}: {e}")))?;
                    }
                    for obj in [format!("{prefix}T{i:04}"), format!("{prefix}C{i:04}")] {
                        conn.execute(&format!("GRANT SELECT ON {obj} TO {}", t.reader), &[])
                            .map_err(backend)?;
                    }
                }
                Ok(())
            }));
        }
        let mut res = Ok(());
        for t in tasks {
            if let Err(e) = t.await.map_err(backend).and_then(|r| r) {
                res = Err(e);
            }
        }
        if let Err(e) = res {
            let _ = me.drop_all().await;
            return Err(e);
        }
        Ok(me)
    }

    /// Drop every generated object (tables first; triggers and indexes go with them).
    pub async fn drop_all(&self) -> Result<()> {
        let t = self.target.clone();
        let (prefix, count) = (self.prefix.clone(), self.count);
        tokio::task::spawn_blocking(move || -> Result<()> {
            let conn = oracle::Connection::connect(&t.owner, &t.owner_password, &t.dsn)
                .map_err(backend)?;
            for i in 0..count {
                for sql in [
                    format!("DROP TABLE {prefix}T{i:04} PURGE"),
                    format!("DROP TABLE {prefix}C{i:04} PURGE"),
                    format!("DROP SEQUENCE {prefix}S{i:04}"),
                ] {
                    // Objects may not exist when creation failed half way.
                    let _ = conn.execute(&sql, &[]);
                }
            }
            Ok(())
        })
        .await
        .map_err(backend)?
    }

    async fn schemas(&self, client: &OracleClient, n: usize) -> Result<Vec<SourceSchema>> {
        let mut out = Vec::with_capacity(n);
        for i in 0..n {
            out.push(
                client
                    .source_schema(
                        &self.target.owner,
                        &self.source(i),
                        Some((&self.cdc(i), CdcColumnNames::default())),
                        &SourceSchemaOptions::default(),
                    )
                    .await?,
            );
        }
        Ok(out)
    }

    fn probe_targets(&self, n: usize) -> Vec<ChangeProbeTarget> {
        (0..n)
            .map(|i| ChangeProbeTarget::new(i.to_string(), &self.target.owner, self.cdc(i)))
            .collect()
    }
}

fn utc_reader(t: &OracleTarget) -> Result<OracleClient> {
    // The triggers store SYS_EXTRACT_UTC(SYSTIMESTAMP), so the source zone is UTC.
    let cfg = OracleConfig::new("BENCH_CDC", &t.dsn, &t.reader, "bench", "UTC");
    Ok(OracleClient::new(OracleConnector::new(
        cfg,
        Arc::new(StaticSecret(t.reader_password.clone())),
    )?))
}

/// Run the mixed workload on blocking threads until `stop`; returns I/U/D counts.
fn spawn_writers(
    tables: &CdcTables,
    cfg: &CdcBenchConfig,
    stop: Arc<AtomicBool>,
) -> Vec<tokio::task::JoinHandle<Result<[u64; 3]>>> {
    let writers = cfg.writers.max(1);
    let per_writer = f64::from(cfg.ops_per_sec.max(1)) / writers as f64;
    let interval = Duration::from_secs_f64(1.0 / per_writer);
    (0..writers)
        .map(|w| {
            let t = tables.target.clone();
            let names: Vec<String> = (0..tables.count).map(|i| tables.source(i)).collect();
            let (stop, mix) = (stop.clone(), cfg.mix);
            let mut rng = Rng::new(cfg.seed.wrapping_add(w as u64 * 7919));
            tokio::task::spawn_blocking(move || -> Result<[u64; 3]> {
                let conn = oracle::Connection::connect(&t.owner, &t.owner_password, &t.dsn)
                    .map_err(backend)?;
                let mut live: Vec<Vec<i64>> = vec![Vec::new(); names.len()];
                let mut next_id = (w as i64 + 1) * 100_000_000;
                let mut counts = [0u64; 3];
                let mut deadline = Instant::now();
                while !stop.load(Ordering::Relaxed) {
                    let ti = rng.below(names.len() as u64) as usize;
                    let table = &names[ti];
                    let qty = rng.below(1_000_000) as f64 / 100.0;
                    let status = ["RUN", "HOLD", "DONE"][rng.below(3) as usize];
                    match pick_op(&mut rng, mix, live[ti].len()) {
                        Op::Insert => {
                            next_id += 1;
                            conn.execute(
                                &format!(
                                    "INSERT INTO {table} (ID, QTY, STATUS, NOTE, UPDATED_AT) \
                                     VALUES (:1, :2, :3, :4, SYS_EXTRACT_UTC(SYSTIMESTAMP))"
                                ),
                                &[&next_id, &qty, &status, &format!("w{w} n{next_id}")],
                            )
                            .map_err(backend)?;
                            live[ti].push(next_id);
                            counts[0] += 1;
                        }
                        Op::Update => {
                            let id = live[ti][rng.below(live[ti].len() as u64) as usize];
                            conn.execute(
                                &format!(
                                    "UPDATE {table} SET QTY = :1, STATUS = :2, \
                                     UPDATED_AT = SYS_EXTRACT_UTC(SYSTIMESTAMP) WHERE ID = :3"
                                ),
                                &[&qty, &status, &id],
                            )
                            .map_err(backend)?;
                            counts[1] += 1;
                        }
                        Op::Delete => {
                            let k = rng.below(live[ti].len() as u64) as usize;
                            let id = live[ti].swap_remove(k);
                            conn.execute(&format!("DELETE FROM {table} WHERE ID = :1"), &[&id])
                                .map_err(backend)?;
                            counts[2] += 1;
                        }
                    }
                    conn.commit().map_err(backend)?;
                    deadline += interval;
                    let now = Instant::now();
                    if deadline > now {
                        std::thread::sleep(deadline - now);
                    } else if now - deadline > Duration::from_secs(1) {
                        deadline = now; // falling behind: do not burst
                    }
                }
                Ok(counts)
            })
        })
        .collect()
}

struct TableState {
    tracker: Tracker,
    stats: LagStats,
    loaded_rows: u64,
}

fn created_micros(schema: &SourceSchema, batch: &RecordBatch) -> Result<Vec<i64>> {
    let idx = schema
        .cdc_field_index(MetaColumn::CdcCreatedAt)
        .ok_or_else(|| backend("no created-at field"))?;
    let col = batch
        .column(idx)
        .as_any()
        .downcast_ref::<TimestampMicrosecondArray>()
        .ok_or_else(|| backend("created-at is not a timestamp"))?;
    Ok((0..col.len()).map(|i| col.value(i)).collect())
}

struct Pipeline {
    reader: OracleClient,
    schemas: Vec<SourceSchema>,
    doris: Option<(Doris, String)>,
    names: MetaColumnNames,
    states: Vec<Mutex<TableState>>,
    start: Instant,
    max_rows: usize,
}

impl Pipeline {
    /// Pull one table (tail + holes), then write the rows to its Doris log table.
    async fn pull(&self, i: usize) -> Result<()> {
        let mut st = self.states[i].lock().await;
        let schema = &self.schemas[i];
        let mut batches = self
            .reader
            .read_cdc_after_hw(schema, st.tracker.high_watermark(), self.max_rows)
            .await?;
        if !st.tracker.holes().is_empty() {
            batches.extend(
                self.reader
                    .read_cdc_holes(schema, &st.tracker, 500, 50)
                    .await?,
            );
        }
        if batches.is_empty() {
            return Ok(());
        }
        let pulled = Utc::now().timestamp_micros();
        let mut created = Vec::new();
        let mut serials = Vec::new();
        for b in &batches {
            created.extend(created_micros(schema, &b.batch)?);
            serials.extend_from_slice(&b.serial_ids);
        }
        st.tracker.observe(&serials, self.start.elapsed());
        st.stats.pulls += 1;
        st.stats
            .pull_ms
            .extend(created.iter().map(|c| (pulled - c) as f64 / 1000.0));
        let rows = created.len() as u64;
        if let Some((doris, db)) = &self.doris {
            let all: Vec<RecordBatch> = batches.iter().map(|b| b.batch.clone()).collect();
            let merged = concat_batches(&all[0].schema(), &all).map_err(backend)?;
            let renamed = rename_cdc_fields(&merged, &self.names)?;
            let body = DorisEncoder(Format::Csv)
                .encode(doris_ready(&renamed)?)
                .await?;
            doris
                .load(
                    db,
                    &format!("l{i:04}"),
                    st.stats.loads,
                    Format::Csv,
                    LoadMode::Off,
                    body,
                )
                .await?;
            let loaded = Utc::now().timestamp_micros();
            st.stats.loads += 1;
            st.stats
                .log_ms
                .extend(created.iter().map(|c| (loaded - c) as f64 / 1000.0));
        }
        st.loaded_rows += rows;
        Ok(())
    }
}

async fn create_doris_tables(
    d: &DorisTarget,
    schemas: &[SourceSchema],
    names: &MetaColumnNames,
) -> Result<(Doris, String)> {
    let client = Doris::new(
        &d.host,
        d.port,
        &d.user,
        &d.password,
        Duration::from_secs(10),
        Duration::from_secs(120),
    )?;
    client
        .discover(|host, port| format!("http://{host}:{port}"))
        .await?;
    let db = format!("dse_it_bench_{}", random_suffix());
    client.query(&format!("CREATE DATABASE {db}")).await?;
    for (i, s) in schemas.iter().enumerate() {
        let mut cols: Vec<String> = s
            .columns
            .iter()
            .map(|c| format!("`{}` {} NULL", c.name, c.doris_type))
            .collect();
        for (role, ty) in [
            (MetaColumn::SerialId, "BIGINT"),
            (MetaColumn::Op, "VARCHAR(1)"),
            (MetaColumn::CdcCreatedAt, "DATETIME(6)"),
        ] {
            cols.push(format!(
                "`{}` {ty} NOT NULL COMMENT '{}'",
                names.name(role),
                role.comment_tag()
            ));
        }
        let key = &s.columns[0].name;
        let sql = format!(
            "CREATE TABLE {db}.l{i:04} ({}) DUPLICATE KEY(`{key}`) \
             DISTRIBUTED BY HASH(`{key}`) BUCKETS 1 PROPERTIES (\"replication_num\" = \"1\")",
            cols.join(", ")
        );
        if let Err(e) = client.query(&sql).await {
            let _ = client.query(&format!("DROP DATABASE {db} FORCE")).await;
            return Err(e);
        }
    }
    Ok((client, db))
}

/// many-tables mode.
pub async fn run_many_tables(
    oracle: &OracleTarget,
    doris: Option<&DorisTarget>,
    cfg: &CdcBenchConfig,
) -> Result<ManyTablesResult> {
    let setup_start = Instant::now();
    let tables = CdcTables::create(oracle, cfg.tables, cfg.writers).await?;
    let result = async {
        let reader = utc_reader(oracle)?;
        let schemas = tables.schemas(&reader, cfg.tables).await?;
        for s in &schemas {
            s.validate_meta_names(&cfg.meta_names)?;
        }
        let doris_conn = match doris {
            Some(d) => Some(create_doris_tables(d, &schemas, &cfg.meta_names).await?),
            None => None,
        };
        let setup = setup_start.elapsed();
        let pipe = Arc::new(Pipeline {
            reader: reader.clone(),
            schemas,
            doris: doris_conn,
            names: cfg.meta_names.clone(),
            states: (0..cfg.tables)
                .map(|_| {
                    Mutex::new(TableState {
                        tracker: Tracker::new(0),
                        stats: LagStats::default(),
                        loaded_rows: 0,
                    })
                })
                .collect(),
            start: Instant::now(),
            max_rows: cfg.max_rows_per_read,
        });
        let out = drive(&tables, &pipe, cfg).await;
        if let Some((d, db)) = &pipe.doris
            && !cfg.keep_objects
        {
            let _ = d.query(&format!("DROP DATABASE {db} FORCE")).await;
        }
        let (workload, drain, ops, rounds) = out?;

        // Verify: every CDC row reached the log exactly once per pull.
        let mut cdc_rows = 0u64;
        let conn = reader.connector().connect().await?;
        let counts: Vec<u64> = {
            let names: Vec<String> = (0..cfg.tables).map(|i| tables.cdc(i)).collect();
            let owner = oracle.owner.clone();
            tokio::task::spawn_blocking(move || -> Result<Vec<u64>> {
                names
                    .iter()
                    .map(|n| {
                        conn.conn()
                            .query_row_as::<i64>(&format!("SELECT COUNT(*) FROM {owner}.{n}"), &[])
                            .map(|v| v as u64)
                            .map_err(backend)
                    })
                    .collect()
            })
            .await
            .map_err(backend)??
        };
        let mut per_table = Vec::new();
        let mut loaded_rows = 0;
        for (i, st) in pipe.states.iter().enumerate() {
            let st = st.lock().await;
            cdc_rows += counts[i];
            loaded_rows += st.loaded_rows;
            if st.loaded_rows != counts[i] {
                return Err(backend(format!(
                    "table {}: pulled {} rows but the CDC table has {}",
                    tables.cdc(i),
                    st.loaded_rows,
                    counts[i]
                )));
            }
            per_table.push((tables.source(i), st.stats.clone()));
        }
        Ok(ManyTablesResult {
            tables: cfg.tables,
            setup,
            workload,
            drain,
            ops,
            cdc_rows,
            loaded_rows,
            probe_rounds: rounds,
            per_table,
            doris: doris.is_some(),
        })
    }
    .await;
    if !cfg.keep_objects {
        tables.drop_all().await?;
    }
    result
}

/// Pull every table in `todo` with at most `pollers` at a time.
async fn pull_all(pipe: &Arc<Pipeline>, sem: &Arc<Semaphore>, todo: Vec<usize>) -> Result<()> {
    let mut set = tokio::task::JoinSet::new();
    for i in todo {
        let (pipe, sem) = (pipe.clone(), sem.clone());
        set.spawn(async move {
            let _permit = sem.acquire_owned().await.map_err(backend)?;
            pipe.pull(i).await
        });
    }
    while let Some(r) = set.join_next().await {
        r.map_err(backend)??;
    }
    Ok(())
}

/// Poll loop. Phase 1 runs while the writers work: probe, pull changed tables.
/// Phase 2 stops the writers, takes one final probe, and pulls until every
/// table reached its final maximum with no open holes.
async fn drive(
    tables: &CdcTables,
    pipe: &Arc<Pipeline>,
    cfg: &CdcBenchConfig,
) -> Result<(Duration, Duration, [u64; 3], u64)> {
    let stop = Arc::new(AtomicBool::new(false));
    let writers = spawn_writers(tables, cfg, stop.clone());
    let targets = tables.probe_targets(cfg.tables);
    let sem = Arc::new(Semaphore::new(cfg.pollers.max(1)));
    let work_start = Instant::now();
    let mut rounds = 0u64;
    let phase1: Result<()> = async {
        while work_start.elapsed() < cfg.duration {
            let round = Instant::now();
            let probe = pipe.reader.change_probe(&targets, cfg.probe_group).await?;
            rounds += 1;
            let mut todo = Vec::new();
            for i in 0..cfg.tables {
                let max = probe.get(&i.to_string()).copied().flatten().unwrap_or(0);
                let st = pipe.states[i].lock().await;
                if max > st.tracker.high_watermark() || !st.tracker.holes().is_empty() {
                    todo.push(i);
                }
            }
            pull_all(pipe, &sem, todo).await?;
            if let Some(rest) = cfg.poll_interval.checked_sub(round.elapsed()) {
                tokio::time::sleep(rest).await;
            }
        }
        Ok(())
    }
    .await;
    stop.store(true, Ordering::Relaxed);
    let workload = work_start.elapsed();
    let mut ops = [0u64; 3];
    for w in writers {
        let c = w.await.map_err(backend)??;
        for (o, n) in ops.iter_mut().zip(c) {
            *o += n;
        }
    }
    phase1?;

    let drain_start = Instant::now();
    let final_probe = pipe.reader.change_probe(&targets, cfg.probe_group).await?;
    rounds += 1;
    loop {
        let round = Instant::now();
        let mut todo = Vec::new();
        for i in 0..cfg.tables {
            let max = final_probe
                .get(&i.to_string())
                .copied()
                .flatten()
                .unwrap_or(0);
            let st = pipe.states[i].lock().await;
            if st.tracker.high_watermark() < max || !st.tracker.holes().is_empty() {
                todo.push(i);
            }
        }
        if todo.is_empty() {
            return Ok((workload, drain_start.elapsed(), ops, rounds));
        }
        if drain_start.elapsed() > cfg.drain_timeout {
            return Err(backend(format!(
                "{} table(s) did not catch up within {:?} after the workload stopped",
                todo.len(),
                cfg.drain_timeout
            )));
        }
        pull_all(pipe, &sem, todo).await?;
        if let Some(rest) = cfg.poll_interval.checked_sub(round.elapsed()) {
            tokio::time::sleep(rest).await;
        }
    }
}

/// One cdc-probe measurement.
#[derive(Debug, Clone)]
pub struct ProbeMeasurement {
    pub tables: usize,
    pub group: usize,
    pub queries: usize,
    pub p50_ms: f64,
    pub p95_ms: f64,
    pub max_ms: f64,
}

pub fn probe_markdown(setup: Duration, rows: &[ProbeMeasurement]) -> String {
    let mut out = format!(
        "Setup (create tables, one change each): {:.1} s. Each probe call opens a connection; \
         the `connect only` row is that part alone.\n\n\
         | tables | group size | queries | p50 ms | p95 ms | max ms | p50 ms per table |\n\
         |---:|---:|---:|---:|---:|---:|---:|\n",
        setup.as_secs_f64()
    );
    for m in rows {
        let label = if m.tables == 0 {
            "connect only".to_string()
        } else {
            m.tables.to_string()
        };
        let per = if m.tables == 0 {
            "-".to_string()
        } else {
            format!("{:.2}", m.p50_ms / m.tables as f64)
        };
        let _ = writeln!(
            out,
            "| {label} | {} | {} | {:.1} | {:.1} | {:.1} | {per} |",
            if m.tables == 0 {
                "-".into()
            } else {
                m.group.to_string()
            },
            m.queries,
            m.p50_ms,
            m.p95_ms,
            m.max_ms
        );
    }
    out
}

fn summarize(mut samples: Vec<f64>) -> (f64, f64, f64) {
    samples.sort_by(f64::total_cmp);
    (
        percentile(&samples, 50.0),
        percentile(&samples, 95.0),
        samples.last().copied().unwrap_or(f64::NAN),
    )
}

/// cdc-probe mode.
pub async fn run_cdc_probe(
    oracle: &OracleTarget,
    cfg: &CdcBenchConfig,
) -> Result<(Duration, Vec<ProbeMeasurement>)> {
    let max = cfg.probe_counts.iter().copied().max().unwrap_or(0);
    if max == 0 {
        return Err(Error::InvalidInput("probe counts must be positive".into()));
    }
    let start = Instant::now();
    let tables = CdcTables::create(oracle, max, cfg.writers).await?;
    let result = async {
        // One change per table so MAX(SERIAL_ID) is not NULL.
        let t = oracle.clone();
        let names: Vec<String> = (0..max).map(|i| tables.source(i)).collect();
        tokio::task::spawn_blocking(move || -> Result<()> {
            let conn = oracle::Connection::connect(&t.owner, &t.owner_password, &t.dsn)
                .map_err(backend)?;
            for n in &names {
                conn.execute(&format!("INSERT INTO {n} (ID) VALUES (1)"), &[])
                    .map_err(backend)?;
            }
            conn.commit().map_err(backend)
        })
        .await
        .map_err(backend)??;
        let setup = start.elapsed();
        let reader = utc_reader(oracle)?;
        let repeats = cfg.probe_repeats.max(1);
        let mut out = Vec::new();
        let mut connect = Vec::with_capacity(repeats);
        for _ in 0..repeats {
            let t = Instant::now();
            drop(reader.connector().connect().await?);
            connect.push(t.elapsed().as_secs_f64() * 1000.0);
        }
        let (p50, p95, mx) = summarize(connect);
        out.push(ProbeMeasurement {
            tables: 0,
            group: 0,
            queries: 0,
            p50_ms: p50,
            p95_ms: p95,
            max_ms: mx,
        });
        let all = tables.probe_targets(max);
        for &n in &cfg.probe_counts {
            for &g in &cfg.probe_groups {
                let g = g.clamp(1, n);
                let mut samples = Vec::with_capacity(repeats);
                for _ in 0..repeats {
                    let t = Instant::now();
                    let res = reader.change_probe(&all[..n], g).await?;
                    samples.push(t.elapsed().as_secs_f64() * 1000.0);
                    if res.len() != n || res.values().any(Option::is_none) {
                        return Err(backend(format!(
                            "probe returned {} of {n} tables",
                            res.len()
                        )));
                    }
                }
                let (p50, p95, mx) = summarize(samples);
                out.push(ProbeMeasurement {
                    tables: n,
                    group: g,
                    queries: n.div_ceil(g),
                    p50_ms: p50,
                    p95_ms: p95,
                    max_ms: mx,
                });
            }
        }
        out.dedup_by(|a, b| a.tables == b.tables && a.group == b.group);
        Ok((setup, out))
    }
    .await;
    if !cfg.keep_objects {
        tables.drop_all().await?;
    }
    result
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rng_and_mix() {
        let mut r = Rng::new(7);
        let mut counts = [0usize; 3];
        for _ in 0..10_000 {
            match pick_op(&mut r, [50, 35, 15], 10) {
                Op::Insert => counts[0] += 1,
                Op::Update => counts[1] += 1,
                Op::Delete => counts[2] += 1,
            }
        }
        assert!((4_500..5_500).contains(&counts[0]), "{counts:?}");
        assert!((3_000..4_000).contains(&counts[1]), "{counts:?}");
        assert!((1_000..2_000).contains(&counts[2]), "{counts:?}");
        assert_eq!(pick_op(&mut r, [0, 50, 50], 0), Op::Insert);
        let mut a = Rng::new(1);
        let mut b = Rng::new(1);
        assert_eq!(a.next_u64(), b.next_u64());
        assert_eq!(Rng::new(0).below(0), 0);
    }

    #[test]
    fn percentiles_nearest_rank() {
        let v: Vec<f64> = (1..=100).map(f64::from).collect();
        assert_eq!(percentile(&v, 50.0), 50.0);
        assert_eq!(percentile(&v, 95.0), 95.0);
        assert_eq!(percentile(&v, 99.0), 99.0);
        assert_eq!(percentile(&v, 100.0), 100.0);
        assert_eq!(percentile(&[3.0], 99.0), 3.0);
        assert!(percentile(&[], 50.0).is_nan());
    }

    #[test]
    fn trigger_ddl_shares_serial_for_b_and_u() {
        let ddl = CdcTables::ddl("BX", 7);
        assert_eq!(ddl.len(), 5);
        assert!(ddl[0].starts_with("CREATE TABLE BXT0007 "));
        let trig = &ddl[4];
        assert_eq!(
            trig.matches("NEXTVAL").count(),
            1,
            "one serial per row change"
        );
        assert!(trig.contains("'B');") && trig.contains("'U');"));
        assert!(trig.contains("SYS_EXTRACT_UTC(SYSTIMESTAMP)"));
    }

    #[test]
    fn markdown_outputs() {
        let s = LagStats {
            pull_ms: vec![10.0, 20.0, 30.0],
            log_ms: vec![100.0, 200.0, 300.0],
            pulls: 2,
            ..Default::default()
        };
        let r = ManyTablesResult {
            tables: 1,
            per_table: vec![("T0".into(), s)],
            doris: true,
            ..Default::default()
        };
        let md = r.markdown(5);
        assert!(
            md.contains("| all tables | 3 | 2 | 20 | 30 | 30 | 200 | 300 | 300 |"),
            "{md}"
        );
        assert!(md.contains("| T0 |"));
        let p = probe_markdown(
            Duration::from_secs(1),
            &[ProbeMeasurement {
                tables: 50,
                group: 50,
                queries: 1,
                p50_ms: 25.0,
                p95_ms: 30.0,
                max_ms: 31.0,
            }],
        );
        assert!(
            p.contains("| 50 | 50 | 1 | 25.0 | 30.0 | 31.0 | 0.50 |"),
            "{p}"
        );
    }
}
