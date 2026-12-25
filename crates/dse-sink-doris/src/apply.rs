//! Server-side `log -> raw` apply (`RawApplier`, docs/schema.md 3.1).
//!
//! One `INSERT INTO raw SELECT ... FROM log` runs inside Doris over a `batch_id` range. It has
//! the same semantics as the engine's `FakeDoris` apply, which is the behaviour spec:
//!
//! 1. Log rows are filtered by `batch_id_from..=batch_id_to`, then by the optional `epoch`
//!    filter and the optional `serial_id > P` bound.
//! 2. Among `I` / `U` / `D` rows, each composite unique key keeps the row with the highest
//!    `seq`. Duplicates of one log row (at-least-once resends) carry the same `seq`; the one
//!    with the highest `batch_id`, then `log_id`, wins, as the later write does in the fake.
//!    A `D` row becomes a soft delete (`is_deleted = 1`, `deleted_at = cdc_created_at`).
//! 3. `B` and `U` rows are paired by `(epoch, serial_id)` after each side is deduplicated with
//!    `ROW_NUMBER` (lowest `batch_id`, then `log_id`, as the fake keeps the first). When the `B`
//!    key differs from the `U` key the update changed the unique key, and the old key gets a
//!    tombstone built from the `B` row with the `B` row's `seq`.
//! 4. Both sets are written in one statement; the raw table's merge-on-write sequence column
//!    (`seq`) decides between them and against rows already in `raw`, so ranges can be applied
//!    in any order, in parallel, and rerun without changing the result.
//!
//! Every metadata column name comes from the table's [`MetaColumnNames`]
//! (`TableSchema::meta`); source values are read from the log `json_payload` with an explicit
//! `CAST` to the source column's Doris type ([`doris_type`]).
//!
//! **Payload contract** (for the log writer): `json_payload` is a JSON object keyed by source
//! column name. Integers are JSON numbers, decimals are JSON strings or numbers holding the exact
//! decimal text, timestamps are UTC text `YYYY-MM-DD HH:MM:SS[.ffffff]`, dates `YYYY-MM-DD`, and
//! NULL is JSON `null`.
//!
//! `write_id` is a snowflake-shaped id computed in SQL from a millisecond range the applier
//! reserves for the statement (`ROW_NUMBER` spread over 4096 ids per millisecond). Give the
//! applier a worker number that no other snowflake generator uses.
use crate::{Doris, sql::identifier, sql::qualified};
use async_trait::async_trait;
use dse_core::{Error, Result, meta_columns::MetaColumn};
use dse_engine::{
    TableSchema,
    traits::{ApplyReceipt, ApplyRequest, RawApplier, RawTarget},
};
use mysql_async::prelude::Queryable;
use std::{
    collections::HashMap,
    sync::{Arc, RwLock},
    time::{SystemTime, UNIX_EPOCH},
};

fn err(e: impl std::fmt::Display) -> Error {
    Error::Backend(e.to_string())
}

/// Physical location of one synced table's `log`, `raw` and shadow tables.
#[derive(Debug, Clone)]
pub struct TableBinding {
    pub schema: Arc<TableSchema>,
    pub log_db: String,
    pub log_table: String,
    pub raw_db: String,
    pub raw_table: String,
}

impl TableBinding {
    /// Log and raw tables named after `schema.table` in the given databases.
    pub fn new(schema: Arc<TableSchema>, log_db: &str, raw_db: &str) -> Self {
        let table = schema.table.clone();
        Self {
            schema,
            log_db: log_db.into(),
            log_table: table.clone(),
            raw_db: raw_db.into(),
            raw_table: table,
        }
    }

    /// `{raw_table}__shadow` (docs/schema.md 1): the shadow before a swap, the backup after it.
    pub fn shadow_table(&self) -> String {
        format!("{}__shadow", self.raw_table)
    }

    pub fn target_table(&self, target: RawTarget) -> String {
        match target {
            RawTarget::Live => self.raw_table.clone(),
            RawTarget::Shadow => self.shadow_table(),
        }
    }

    pub fn log(&self) -> Result<String> {
        qualified(&self.log_db, &self.log_table)
    }

    pub fn raw(&self, target: RawTarget) -> Result<String> {
        qualified(&self.raw_db, &self.target_table(target))
    }

    fn meta(&self, col: MetaColumn) -> Result<String> {
        identifier(self.schema.meta_name(col))
    }
}

/// Shared table registry keyed by the engine table name (`ApplyRequest::table`).
#[derive(Debug, Clone, Default)]
pub struct Bindings(Arc<RwLock<HashMap<String, TableBinding>>>);

impl Bindings {
    pub fn insert(&self, binding: TableBinding) -> Result<()> {
        binding.schema.validate()?;
        self.0
            .write()
            .map_err(|_| err("bindings poisoned"))?
            .insert(binding.schema.table.clone(), binding);
        Ok(())
    }

    pub fn get(&self, table: &str) -> Result<TableBinding> {
        self.0
            .read()
            .map_err(|_| err("bindings poisoned"))?
            .get(table)
            .cloned()
            .ok_or_else(|| Error::InvalidInput(format!("no Doris binding for table {table}")))
    }

    /// Remove and return the binding for `table`, if present.
    pub fn remove(&self, table: &str) -> Result<Option<TableBinding>> {
        Ok(self
            .0
            .write()
            .map_err(|_| err("bindings poisoned"))?
            .remove(table))
    }

    pub fn len(&self) -> usize {
        self.0.read().map(|g| g.len()).unwrap_or(0)
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

/// Doris type used to `CAST` a payload value and to declare the raw column.
pub fn doris_type(data_type: &arrow::datatypes::DataType) -> Result<String> {
    use arrow::datatypes::{DataType as D, TimeUnit};
    Ok(match data_type {
        D::Boolean => "BOOLEAN".into(),
        D::Int8 => "TINYINT".into(),
        D::Int16 | D::UInt8 => "SMALLINT".into(),
        D::Int32 | D::UInt16 => "INT".into(),
        D::Int64 | D::UInt32 => "BIGINT".into(),
        D::UInt64 => "LARGEINT".into(),
        D::Float32 => "FLOAT".into(),
        D::Float64 => "DOUBLE".into(),
        D::Utf8 | D::LargeUtf8 | D::Utf8View => "STRING".into(),
        D::Decimal128(p, s) if *p >= 1 && *p <= 38 && *s >= 0 && (*s as u8) <= *p => {
            let (p, s): (u8, i8) = (*p, *s);
            format!("DECIMAL({p},{s})")
        }
        D::Date32 => "DATE".into(),
        D::Timestamp(TimeUnit::Second, _) => "DATETIME".into(),
        D::Timestamp(TimeUnit::Millisecond, _) => "DATETIME(3)".into(),
        D::Timestamp(TimeUnit::Microsecond | TimeUnit::Nanosecond, _) => "DATETIME(6)".into(),
        other => {
            return Err(Error::InvalidInput(format!(
                "no Doris type for source column type {other}"
            )));
        }
    })
}

/// Raw metadata columns the apply writes, in statement order (`WrittenAt` uses its default).
const RAW_APPLY_META: [MetaColumn; 17] = [
    MetaColumn::SerialId,
    MetaColumn::Op,
    MetaColumn::CdcCreatedAt,
    MetaColumn::Src,
    MetaColumn::Epoch,
    MetaColumn::LogId,
    MetaColumn::BatchId,
    MetaColumn::IngestedAt,
    MetaColumn::Seq,
    MetaColumn::Mode,
    MetaColumn::JobId,
    MetaColumn::SplitId,
    MetaColumn::Worker,
    MetaColumn::ExtractedAt,
    MetaColumn::IsDeleted,
    MetaColumn::DeletedAt,
    MetaColumn::WriteId,
];

/// Log metadata carried through the statement, with the internal alias used for it.
const CARRIED: [(MetaColumn, &str); 10] = [
    (MetaColumn::SerialId, "__dse_serial"),
    (MetaColumn::Op, "__dse_op"),
    (MetaColumn::CdcCreatedAt, "__dse_created"),
    (MetaColumn::Src, "__dse_src"),
    (MetaColumn::Epoch, "__dse_epoch"),
    (MetaColumn::LogId, "__dse_log_id"),
    (MetaColumn::BatchId, "__dse_batch"),
    (MetaColumn::IngestedAt, "__dse_ingested"),
    (MetaColumn::Seq, "__dse_seq"),
    (MetaColumn::SplitId, "__dse_split"),
];
const EXTRACTED_ALIAS: &str = "__dse_extracted";

/// Values the applier stamps on every row it writes.
#[derive(Debug, Clone)]
pub struct ApplyStamp {
    pub worker: String,
    /// Snowflake worker number (< 1024) reserved for this applier's `write_id`s.
    pub worker_no: u16,
    /// First reserved millisecond; ids are `(ms << 22) | (worker_no << 12) | n`.
    pub write_ms: u64,
}

fn sql_string(s: &str) -> String {
    format!("'{}'", s.replace('\\', "\\\\").replace('\'', "''"))
}

/// Backquoted per-column alias in the apply CTE.
fn src_alias(i: usize) -> String {
    format!("`__dse_c{i}`")
}

/// `p.a1, p.a2, ...` over the given aliases.
fn pick(p: &str, aliases: &[String]) -> String {
    aliases
        .iter()
        .map(|a| format!("{p}.{a}"))
        .collect::<Vec<_>>()
        .join(", ")
}

/// First row per `(epoch, serial)` of op `op_val` in the `base` CTE. In time
/// mode only serial-keyed rows (no `__dse_rowid`) pair by serial.
/// `p.<alias>` for each alias.
fn qualify(p: &str, aliases: &[String]) -> Vec<String> {
    aliases.iter().map(|a| format!("{p}.{a}")).collect()
}

/// ` AND <key hash bucket> = bucket` over the key expressions `keys` (each one a key
/// column's typed value), or nothing without a `key_bucket`. NULL key parts hash as ''.
fn bucket_pred(key_bucket: Option<(u32, u32)>, keys: &[String]) -> String {
    let Some(kb) = key_bucket else {
        return String::new();
    };
    let (bucket, buckets): (u32, u32) = kb;
    let hashed = keys
        .iter()
        .map(|k| format!("IFNULL(CAST({k} AS STRING), '')"))
        .collect::<Vec<_>>()
        .join(", ");
    format!(" AND PMOD(CAST(murmur_hash3_32({hashed}) AS BIGINT), {buckets}) = {bucket}")
}

/// `extra` is appended to the filter (a key bucket on `B`, the bucket's pairs on `U`).
fn dedup(alias: &str, op_val: &str, time_mode: bool, extra: &str) -> String {
    let serial_only = if time_mode {
        format!(" AND {alias}.`__dse_rowid` IS NULL")
    } else {
        String::new()
    };
    format!(
        "SELECT {alias}.*, ROW_NUMBER() OVER (PARTITION BY {alias}.`__dse_epoch`, {alias}.`__dse_serial` \
         ORDER BY {alias}.`__dse_batch` ASC, {alias}.`__dse_log_id` ASC) AS `__dse_dup` \
         FROM base {alias} WHERE {alias}.`__dse_op` = {}{serial_only}{extra}",
        sql_string(op_val)
    )
}

/// The `c.<alias>` of a meta column carried through from the log.
fn carried(col: MetaColumn) -> String {
    CARRIED
        .iter()
        .find(|(c, _)| *c == col)
        .map(|(_, a)| format!("c.`{a}`"))
        .expect("carried column")
}

/// Filter on the log rows for one request.
fn log_filter(b: &TableBinding, req: &ApplyRequest) -> Result<String> {
    if req.batch_id_from > req.batch_id_to {
        return Err(Error::InvalidInput(format!(
            "empty batch range {}..={}",
            req.batch_id_from, req.batch_id_to
        )));
    }
    if let Some((bucket, buckets)) = req.key_bucket
        && (buckets == 0 || bucket >= buckets)
    {
        return Err(Error::InvalidInput(format!(
            "key bucket {bucket} of {buckets} is out of range"
        )));
    }
    let mut f = format!(
        "l.{} BETWEEN {} AND {}",
        b.meta(MetaColumn::BatchId)?,
        req.batch_id_from,
        req.batch_id_to
    );
    if let Some(e) = req.epoch_filter {
        f.push_str(&format!(" AND l.{} = {e}", b.meta(MetaColumn::Epoch)?));
    }
    if let Some(p) = req.min_serial_exclusive {
        f.push_str(&format!(" AND l.{} > {p}", b.meta(MetaColumn::SerialId)?));
    }
    Ok(f)
}

/// `SELECT COUNT(*)` of the log rows a request covers (an upper bound on rows written).
pub fn count_sql(b: &TableBinding, req: &ApplyRequest) -> Result<String> {
    // With a `key_bucket` only the bucket's rows count (the same key hash as `apply_sql`, over
    // the typed key values), so each bucket of a sweep reserves `write_id` space for its own
    // rows, not the whole range's (review rv-dload #5).
    let mut keys = Vec::new();
    if req.key_bucket.is_some() {
        let payload = b.meta(MetaColumn::JsonPayload)?;
        for i in b.schema.key_indices() {
            let c = &b.schema.columns[i];
            keys.push(format!(
                "CAST(l.{payload}[{}] AS {})",
                sql_string(&c.name),
                doris_type(&c.data_type)?
            ));
        }
    }
    Ok(format!(
        "SELECT COUNT(*) FROM {} l WHERE {}{}",
        b.log()?,
        log_filter(b, req)?,
        bucket_pred(req.key_bucket, &keys)
    ))
}

/// The `INSERT INTO raw SELECT` statement for one request.
pub fn apply_sql(b: &TableBinding, req: &ApplyRequest, stamp: &ApplyStamp) -> Result<String> {
    let schema = &b.schema;
    schema.validate()?;
    if stamp.worker_no >= 1024 {
        return Err(Error::InvalidInput("worker_no must be < 1024".into()));
    }
    let filter = log_filter(b, req)?;
    let log = b.log()?;
    let payload = b.meta(MetaColumn::JsonPayload)?;
    let op = b.meta(MetaColumn::Op)?;

    // Scan `log` and project `json_payload` once in a shared `base` CTE instead of repeating
    // the casts across the winners, before-image (`B`) and after-image (`U`) subqueries.
    let mut proj = Vec::new();
    for (i, c) in schema.columns.iter().enumerate() {
        proj.push(format!(
            "CAST(l.{payload}[{}] AS {}) AS {}",
            sql_string(&c.name),
            doris_type(&c.data_type)?,
            src_alias(i)
        ));
    }
    for (col, alias) in CARRIED {
        proj.push(format!("l.{} AS `{alias}`", b.meta(col)?));
    }
    proj.push(format!(
        "l.{} AS `{EXTRACTED_ALIAS}`",
        b.meta(MetaColumn::ExtractedAt)?
    ));
    // Time-capture tables (docs/cdc-time-capture.md section 2): a `B` row carrying a
    // `cdc_rowid` is a tombstone candidate of its own key at its own seq (a same-key `U` wins by
    // sub-order), so it needs no `(epoch, serial_id)` pairing. Serial rows (NULL `cdc_rowid`)
    // keep the pairing. Serial tables get exactly the statement they always had.
    let time_mode = schema.is_time_mode();
    if time_mode {
        proj.push(format!(
            "l.{} AS `__dse_rowid`",
            b.meta(MetaColumn::CdcRowid)?
        ));
    }
    let base_cte = format!(
        "WITH base AS (SELECT {} FROM {log} l WHERE {filter} AND l.{op} IN ('I', 'U', 'D', 'B'))",
        proj.join(", ")
    );

    let all_aliases: Vec<String> = (0..schema.columns.len())
        .map(src_alias)
        .chain(CARRIED.iter().map(|(_, a)| format!("`{a}`")))
        .chain(std::iter::once(format!("`{EXTRACTED_ALIAS}`")))
        .collect();
    let key_aliases: Vec<String> = schema.key_indices().into_iter().map(src_alias).collect();
    // `key_bucket`: keep only keys hashing into one bucket (rewind replay split by key; see
    // `ApplyRequest::key_bucket`). NULL key parts hash as '' (same bucket, never dropped).
    // `key_bucket`: keep only keys hashing into one bucket (rewind replay split by key; see
    // `ApplyRequest::key_bucket`).
    let bucket_x = bucket_pred(req.key_bucket, &qualify("x", &key_aliases));
    let bucket_b = bucket_pred(req.key_bucket, &qualify("b", &key_aliases));
    let bucket_k = bucket_pred(req.key_bucket, &qualify("k", &key_aliases));

    // I / U / D: one winner per key by seq; duplicates resolved toward the latest write.
    let (del_ops, win_ops) = if time_mode {
        (
            "IN ('D', 'B')",
            "(x.`__dse_op` IN ('I', 'U', 'D') OR (x.`__dse_op` = 'B' AND x.`__dse_rowid` IS NOT NULL))",
        )
    } else {
        ("= 'D'", "x.`__dse_op` IN ('I', 'U', 'D')")
    };
    let winners = format!(
        "SELECT {}, IF(w.`__dse_op` {del_ops}, 1, 0) AS `__dse_del` FROM (\
         SELECT x.*, ROW_NUMBER() OVER (PARTITION BY {} ORDER BY x.`__dse_seq` DESC, x.`__dse_batch` DESC, x.`__dse_log_id` DESC) AS `__dse_win` \
         FROM base x WHERE {win_ops}{}) w WHERE w.`__dse_win` = 1",
        pick("w", &all_aliases),
        key_aliases
            .iter()
            .map(|a| format!("x.{a}"))
            .collect::<Vec<_>>()
            .join(", "),
        bucket_x,
    );
    // B rows whose key differs from the paired U row: tombstone the old key.
    let same_key = key_aliases
        .iter()
        .map(|a| format!("bb.{a} <=> uu.{a}"))
        .collect::<Vec<_>>()
        .join(" AND ");
    // With a key bucket both sides shrink with it (review rv-dload #2): `B` rows are filtered
    // by their own (old) key, which every duplicate of one `(epoch, serial)` shares, and `U`
    // rows to the `(epoch, serial)` pairs of those `B` rows, whatever bucket their new key
    // falls in. Both filters keep or drop whole `ROW_NUMBER` partitions.
    let u_pairs = if req.key_bucket.is_some() {
        format!(
            " AND EXISTS (SELECT 1 FROM base k WHERE k.`__dse_op` = 'B' \
             AND k.`__dse_epoch` = u.`__dse_epoch` AND k.`__dse_serial` = u.`__dse_serial`{bucket_k})"
        )
    } else {
        String::new()
    };
    let tombstones = format!(
        "SELECT {}, 1 AS `__dse_del` FROM ({}) bb JOIN ({}) uu \
         ON bb.`__dse_epoch` = uu.`__dse_epoch` AND bb.`__dse_serial` = uu.`__dse_serial` AND uu.`__dse_dup` = 1 \
         WHERE bb.`__dse_dup` = 1 AND NOT ({same_key})",
        pick("bb", &all_aliases),
        dedup("b", "B", time_mode, &bucket_b),
        dedup("u", "U", time_mode, &u_pairs),
    );

    let mut columns: Vec<String> = schema
        .columns
        .iter()
        .map(|c| identifier(&c.name))
        .collect::<Result<_>>()?;
    for col in RAW_APPLY_META {
        columns.push(b.meta(col)?);
    }
    let mut select: Vec<String> = (0..schema.columns.len())
        .map(|i| format!("c.{}", src_alias(i)))
        .collect();
    let id_base = (stamp.write_ms << 22) | (u64::from(stamp.worker_no) << 12);
    for col in RAW_APPLY_META {
        select.push(match col {
            MetaColumn::Mode => "'cdc'".into(),
            MetaColumn::JobId => req.job_id.to_string(),
            MetaColumn::Worker => sql_string(&stamp.worker),
            MetaColumn::ExtractedAt => format!("c.`{EXTRACTED_ALIAS}`"),
            MetaColumn::IsDeleted => "c.`__dse_del`".into(),
            MetaColumn::DeletedAt => "IF(c.`__dse_del` = 1, c.`__dse_created`, NULL)".into(),
            MetaColumn::WriteId => {
                format!("{id_base} + (c.`__dse_rn` DIV 4096) * 4194304 + c.`__dse_rn` MOD 4096")
            }
            other => carried(other),
        });
    }
    Ok(format!(
        "INSERT INTO {} ({}) {base_cte} SELECT {} FROM (SELECT u.*, ROW_NUMBER() OVER (ORDER BY u.`__dse_seq`, u.`__dse_del`) - 1 AS `__dse_rn` \
         FROM ({winners} UNION ALL {tombstones}) u) c",
        b.raw(req.target)?,
        columns.join(", "),
        select.join(", ")
    ))
}

/// Milliseconds of snowflake space a statement writing up to `rows` rows needs.
fn reserved_ms(rows: u64) -> u64 {
    rows.div_ceil(4096).max(1)
}

/// [`RawApplier`] on a real Doris cluster.
pub struct DorisRawApplier {
    doris: Doris,
    bindings: Bindings,
    worker: String,
    worker_no: u16,
    ids: dse_core::snowflake::SharedSnowflake,
}

impl DorisRawApplier {
    pub fn new(doris: Doris, bindings: Bindings, worker: &str, worker_no: u16) -> Result<Self> {
        if worker_no >= 1024 {
            return Err(Error::InvalidInput("worker_no must be < 1024".into()));
        }
        Ok(Self {
            doris,
            bindings,
            worker: worker.into(),
            worker_no,
            ids: dse_core::snowflake::shared(worker_no)?,
        })
    }

    /// Reserve a millisecond range for `rows` ids that never overlaps an earlier reservation.
    fn reserve(&self, rows: u64) -> Result<u64> {
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_err(err)?
            .as_millis() as u64;
        // The process-wide generator of this worker number also serves CDC / DataInit ids, so
        // the reserved range can never overlap an id issued elsewhere in this process.
        self.ids.reserve_ms(now, reserved_ms(rows))
    }
    async fn apply_with_exec<E: ApplyExec>(
        &self,
        req: &ApplyRequest,
        exec: &mut E,
    ) -> Result<ApplyReceipt> {
        let b = self.bindings.get(&req.table)?;
        // When `DorisLogSink::write_log` committed this exact single batch in-process and no
        // extra epoch/serial filter narrows it, `rows_written` is an exact upper bound on the
        // candidate rows in `log` (each `I`/`U`/`D`/`B` is one row in `log`, and 2PC is atomic).
        // Reusing it skips the redundant `SELECT COUNT(*)` round-trip (cutting per-batch Doris
        // SQL statements from 2 to 1) without risking snowflake `write_id` overlap.
        let candidates = if req.batch_id_from == req.batch_id_to
            && req.epoch_filter.is_none()
            && req.min_serial_exclusive.is_none()
        {
            match self.doris.known_batch_rows(&req.table, req.batch_id_from) {
                Some(rows) => rows,
                None => exec.query_count(count_sql(&b, req)?).await?,
            }
        } else {
            exec.query_count(count_sql(&b, req)?).await?
        };
        if candidates == 0 {
            return Ok(ApplyReceipt { rows_applied: 0 });
        }
        let stamp = ApplyStamp {
            worker: self.worker.clone(),
            worker_no: self.worker_no,
            write_ms: self.reserve(candidates)?,
        };
        // `SET enable_insert_strict = true` runs via `OptsBuilder::setup` in
        // `Doris::build_sql_opts` (re-applied after `COM_RESET_CONNECTION`), never per apply batch.
        let rows_applied = exec.exec_apply(apply_sql(&b, req, &stamp)?).await?;
        Ok(ApplyReceipt { rows_applied })
    }
}

#[async_trait]
trait ApplyExec: Send {
    async fn query_count(&mut self, sql: String) -> Result<u64>;
    async fn exec_apply(&mut self, sql: String) -> Result<u64>;
}

#[async_trait]
impl ApplyExec for mysql_async::Conn {
    async fn query_count(&mut self, sql: String) -> Result<u64> {
        let count: Option<u64> = self.query_first(sql).await.map_err(map_missing)?;
        Ok(count.unwrap_or(0))
    }

    async fn exec_apply(&mut self, sql: String) -> Result<u64> {
        self.query_drop(sql).await.map_err(map_missing)?;
        Ok(self.affected_rows())
    }
}

pub(crate) fn map_missing(e: mysql_async::Error) -> Error {
    let text = e.to_string();
    if text.contains("does not exist") || text.contains("Unknown table") {
        Error::NotFound
    } else {
        // Tag `MEM_LIMIT_EXCEEDED` / `-235` so the engine halves the apply range (GA-L2).
        crate::log_sink::map_load_error(Error::Backend(text))
    }
}

#[async_trait]
impl RawApplier for DorisRawApplier {
    async fn apply_log_to_raw(&self, req: &ApplyRequest) -> Result<ApplyReceipt> {
        let _timer = dse_engine::timing::Timer::start(dse_engine::timing::Stage::ApplySql);
        let mut conn = self.doris.sql.get_conn().await.map_err(err)?;
        self.apply_with_exec(req, &mut conn).await
    }

    async fn count_log_rows(&self, req: &ApplyRequest) -> Result<Option<u64>> {
        let b = self.bindings.get(&req.table)?;
        let mut conn = self.doris.sql.get_conn().await.map_err(err)?;
        Ok(Some(conn.query_count(count_sql(&b, req)?).await?))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use dse_engine::testkit::{lot_schema, lot_schema_with_meta, renamed_meta};

    fn req() -> ApplyRequest {
        ApplyRequest {
            table: "lot".into(),
            target: RawTarget::Live,
            batch_id_from: 10,
            batch_id_to: 20,
            epoch_filter: None,
            min_serial_exclusive: None,
            job_id: 7,
            key_bucket: None,
        }
    }
    fn stamp() -> ApplyStamp {
        ApplyStamp {
            worker: "w'1".into(),
            worker_no: 3,
            write_ms: 1,
        }
    }

    /// Compare with a golden file; `DSE_BLESS=1` rewrites it.
    fn golden(name: &str, sql: &str) {
        let path = format!("{}/tests/golden/{name}", env!("CARGO_MANIFEST_DIR"));
        // One clause per line keeps golden diffs readable.
        let pretty = sql
            .replace(" FROM (", "\nFROM (")
            .replace(" UNION ALL ", "\nUNION ALL\n")
            + "\n";
        if std::env::var("DSE_BLESS").as_deref() == Ok("1") {
            std::fs::write(&path, &pretty).unwrap();
        }
        assert_eq!(std::fs::read_to_string(&path).unwrap(), pretty, "{path}");
    }

    #[test]
    fn apply_golden_default_names() {
        let b = TableBinding::new(lot_schema("lot"), "log", "raw");
        let sql = apply_sql(&b, &req(), &stamp()).unwrap();
        golden("apply_default.sql", &sql);
    }

    #[test]
    fn time_mode_b_rows_are_tombstone_candidates_and_skip_serial_pairing() {
        let schema = std::sync::Arc::new(
            (*lot_schema("lot"))
                .clone()
                .with_capture_mode(dse_core::CdcCaptureMode::Time),
        );
        let b = TableBinding::new(schema, "log", "raw");
        let sql = apply_sql(&b, &req(), &stamp()).unwrap();
        assert!(sql.contains("l.`__cdc_rowid` AS `__dse_rowid`"), "{sql}");
        assert!(sql.contains(
            "WHERE (x.`__dse_op` IN ('I', 'U', 'D') OR (x.`__dse_op` = 'B' AND x.`__dse_rowid` IS NOT NULL))"
        ));
        assert!(sql.contains("IF(w.`__dse_op` IN ('D', 'B'), 1, 0)"));
        assert_eq!(sql.matches("`__dse_rowid` IS NULL").count(), 2, "{sql}");
        // serial tables keep the golden statement byte for byte
        let serial = apply_sql(
            &TableBinding::new(lot_schema("lot"), "log", "raw"),
            &req(),
            &stamp(),
        )
        .unwrap();
        assert!(!serial.contains("__dse_rowid"));
    }

    #[test]
    fn apply_golden_renamed_meta_shadow_and_filters() {
        let b = TableBinding::new(lot_schema_with_meta("lot", renamed_meta()), "log", "raw");
        let mut r = req();
        r.target = RawTarget::Shadow;
        r.epoch_filter = Some(2);
        r.min_serial_exclusive = Some(99);
        let sql = apply_sql(&b, &r, &stamp()).unwrap();
        golden("apply_renamed.sql", &sql);
        assert!(!sql.contains("`__seq`") && !sql.contains("`__op`"));
        assert!(sql.starts_with("INSERT INTO `raw`.`lot__shadow` ("));
        assert_eq!(
            count_sql(&b, &r).unwrap(),
            "SELECT COUNT(*) FROM `log`.`lot` l WHERE l.`chg_batch` BETWEEN 10 AND 20 \
             AND l.`chg_epoch` = 2 AND l.`chg_serial` > 99"
        );
    }

    /// A rewind replay split by key: the bucket predicate filters the winners by their key
    /// and the key-change tombstones by the old (`B`) key; the `U` side stays unfiltered.
    #[test]
    fn key_bucket_filters_winners_and_tombstones_by_key() {
        let b = TableBinding::new(lot_schema("lot"), "log", "raw");
        let mut r = req();
        r.key_bucket = Some((3, 8));
        let sql = apply_sql(&b, &r, &stamp()).unwrap();
        assert_eq!(
            sql.matches("PMOD(CAST(murmur_hash3_32(").count(),
            3,
            "{sql}"
        );
        assert!(
            sql.contains("AS BIGINT), 8) = 3) w WHERE w.`__dse_win` = 1"),
            "{sql}"
        );
        assert!(sql.contains("IFNULL(CAST(x."), "{sql}");
        // rv-dload #2: the bucket bounds both dedup windows of the tombstone join: B by its
        // own key inside the window's FROM, U by the bucket's B pairs.
        assert!(
            sql.contains("FROM base b WHERE b.`__dse_op` = 'B' AND PMOD("),
            "{sql}"
        );
        assert!(
            sql.contains(
                "FROM base u WHERE u.`__dse_op` = 'U' AND EXISTS (SELECT 1 FROM base k \
                 WHERE k.`__dse_op` = 'B' AND k.`__dse_epoch` = u.`__dse_epoch` \
                 AND k.`__dse_serial` = u.`__dse_serial` AND PMOD("
            ),
            "{sql}"
        );
        assert!(
            !sql.contains("IFNULL(CAST(uu.") && !sql.contains("IFNULL(CAST(bb."),
            "{sql}"
        );
        // rv-dload #5: the count covers only the bucket's rows.
        let count = count_sql(&b, &r).unwrap();
        assert!(count.contains("AS BIGINT), 8) = 3"), "{count}");
        assert!(
            count.contains("IFNULL(CAST(CAST(l.`json_payload`["),
            "{count}"
        );
        assert!(!count_sql(&b, &req()).unwrap().contains("murmur"));
        // Without a bucket the statement is unchanged (golden tests).
        assert!(
            !apply_sql(&b, &req(), &stamp())
                .unwrap()
                .contains("murmur_hash3_32")
        );
        for bad in [(0, 0), (8, 8)] {
            r.key_bucket = Some(bad);
            assert!(apply_sql(&b, &r, &stamp()).is_err(), "{bad:?}");
        }
    }

    #[test]
    fn rejects_bad_requests() {
        let b = TableBinding::new(lot_schema("lot"), "log", "raw");
        let mut r = req();
        r.batch_id_from = 21;
        assert!(apply_sql(&b, &r, &stamp()).is_err());
        let mut s = stamp();
        s.worker_no = 1024;
        assert!(apply_sql(&b, &req(), &s).is_err());
    }

    #[test]
    fn write_ids_are_snowflake_shaped() {
        assert_eq!(reserved_ms(0), 1);
        assert_eq!(reserved_ms(4096), 1);
        assert_eq!(reserved_ms(4097), 2);
        // id_base + 4096th row moves to the next millisecond, keeping worker bits.
        let base = (5u64 << 22) | (3 << 12);
        let row = 4096u64;
        let id = base + (row / 4096) * 4_194_304 + row % 4096;
        assert_eq!(id >> 22, 6);
        assert_eq!((id >> 12) & 1023, 3);
    }

    #[test]
    fn doris_types() {
        use arrow::datatypes::{DataType, TimeUnit};
        assert_eq!(
            doris_type(&DataType::Decimal128(18, 3)).unwrap(),
            "DECIMAL(18,3)"
        );
        assert_eq!(
            doris_type(&DataType::Timestamp(
                TimeUnit::Microsecond,
                Some("UTC".into())
            ))
            .unwrap(),
            "DATETIME(6)"
        );
        assert!(doris_type(&DataType::Decimal128(40, 2)).is_err());
        assert!(doris_type(&DataType::Binary).is_err());
    }

    #[tokio::test]
    async fn apply_sql_uses_single_base_cte_and_no_per_batch_set() {
        let schema = lot_schema("lot");
        let b = TableBinding::new(Arc::clone(&schema), "log", "raw");
        let sql = apply_sql(&b, &req(), &stamp()).unwrap();

        assert_eq!(
            sql.matches("WITH base AS (").count(),
            1,
            "apply_sql must define a single `base` CTE: {sql}"
        );
        assert_eq!(
            sql.matches("FROM `log`.`lot`").count(),
            1,
            "apply_sql must scan the log table once: {sql}"
        );
        for col in &schema.columns {
            let needle = format!("`json_payload`['{}']", col.name);
            assert_eq!(
                sql.matches(&needle).count(),
                1,
                "column {} must be projected from json_payload once (not 3x): {sql}",
                col.name
            );
        }

        // Pool setup configures `SET enable_insert_strict = true` so it survives
        // `COM_RESET_CONNECTION` on connection reuse (unlike `OptsBuilder::init`).
        let opts = Doris::build_sql_opts("127.0.0.1", 9030, "root", "", 4);
        assert!(
            opts.setup()
                .iter()
                .any(|s| s == "SET enable_insert_strict = true"),
            "Doris SQL pool must set enable_insert_strict in OptsBuilder::setup"
        );
        assert!(
            opts.init().is_empty(),
            "enable_insert_strict must be in setup, not init (reset_connection clears init vars)"
        );
        let doris = Doris::with_connection_limit(
            "127.0.0.1",
            9030,
            "root",
            "",
            std::time::Duration::from_secs(1),
            std::time::Duration::from_secs(1),
            4,
        )
        .unwrap();

        // Per-batch apply issues only COUNT(*) and INSERT ... WITH base AS, never SET.
        struct RecordingExec {
            statements: Vec<String>,
        }
        #[async_trait]
        impl ApplyExec for RecordingExec {
            async fn query_count(&mut self, sql: String) -> Result<u64> {
                self.statements.push(sql);
                Ok(5)
            }
            async fn exec_apply(&mut self, sql: String) -> Result<u64> {
                self.statements.push(sql);
                Ok(5)
            }
        }

        let bindings = Bindings::default();
        bindings.insert(b).unwrap();
        let applier = DorisRawApplier::new(doris, bindings, "w1", 3).unwrap();
        let mut exec = RecordingExec {
            statements: Vec::new(),
        };
        let receipt = applier.apply_with_exec(&req(), &mut exec).await.unwrap();
        assert_eq!(receipt.rows_applied, 5);
        assert_eq!(exec.statements.len(), 2);
        assert!(
            exec.statements
                .iter()
                .all(|s| !s.to_ascii_uppercase().contains("SET ENABLE_INSERT_STRICT")),
            "SET enable_insert_strict must not be sent per apply batch: {:?}",
            exec.statements
        );
        assert!(exec.statements[1].contains("WITH base AS ("));
    }

    #[tokio::test]
    async fn apply_statement_count_budget_skips_count_sql_when_rows_known() {
        let b = TableBinding::new(lot_schema("lot_hist"), "log", "raw");
        let doris = Doris::with_connection_limit(
            "127.0.0.1",
            9030,
            "root",
            "",
            std::time::Duration::from_secs(1),
            std::time::Duration::from_secs(1),
            4,
        )
        .unwrap();

        struct RecordingExec {
            statements: Vec<String>,
        }
        #[async_trait]
        impl ApplyExec for RecordingExec {
            async fn query_count(&mut self, sql: String) -> Result<u64> {
                self.statements.push(sql);
                Ok(5)
            }
            async fn exec_apply(&mut self, sql: String) -> Result<u64> {
                self.statements.push(sql);
                Ok(5)
            }
        }

        let bindings = Bindings::default();
        bindings.insert(b).unwrap();
        let applier = DorisRawApplier::new(doris.clone(), bindings, "w1", 3).unwrap();

        // 1. Clean first-attempt single batch -> 1 SQL statement (no COUNT(*)).
        let clean1 = doris.begin_batch_write("lot_hist", 42);
        assert!(clean1);
        doris.finish_batch_write("lot_hist", 42, 12, clean1);
        let single_req = ApplyRequest {
            table: "lot_hist".into(),
            target: RawTarget::Live,
            batch_id_from: 42,
            batch_id_to: 42,
            epoch_filter: None,
            min_serial_exclusive: None,
            job_id: 9,
            key_bucket: None,
        };
        let mut exec = RecordingExec {
            statements: Vec::new(),
        };
        let receipt = applier
            .apply_with_exec(&single_req, &mut exec)
            .await
            .unwrap();
        assert_eq!(receipt.rows_applied, 5);
        assert_eq!(
            exec.statements.len(),
            1,
            "single-batch CDC apply with known rows_written must issue only 1 SQL statement: {:?}",
            exec.statements
        );
        assert!(exec.statements[0].starts_with("INSERT INTO "));

        // 2. Empty clean first-attempt batch (rows_written == 0) -> 0 SQL statements.
        let clean0 = doris.begin_batch_write("lot_hist", 43);
        assert!(clean0);
        doris.finish_batch_write("lot_hist", 43, 0, clean0);
        let empty_req = ApplyRequest {
            batch_id_from: 43,
            batch_id_to: 43,
            ..single_req.clone()
        };
        let mut exec_empty = RecordingExec {
            statements: Vec::new(),
        };
        let r0 = applier
            .apply_with_exec(&empty_req, &mut exec_empty)
            .await
            .unwrap();
        assert_eq!(r0.rows_applied, 0);
        assert_eq!(exec_empty.statements.len(), 0);

        // 3. Retried write after a failed/ambiguous attempt -> MUST fall back to COUNT(*) + INSERT (2 statements).
        let a1 = doris.begin_batch_write("lot_hist", 44);
        assert!(a1);
        doris.mark_batch_ambiguous("lot_hist", 44);
        let a2 = doris.begin_batch_write("lot_hist", 44);
        assert!(
            !a2,
            "retry for same batch_id must not be treated as clean first attempt"
        );
        doris.finish_batch_write("lot_hist", 44, 10, a2);
        assert_eq!(doris.known_batch_rows("lot_hist", 44), None);
        let retried_req = ApplyRequest {
            batch_id_from: 44,
            batch_id_to: 44,
            ..single_req.clone()
        };
        let mut exec_retried = RecordingExec {
            statements: Vec::new(),
        };
        applier
            .apply_with_exec(&retried_req, &mut exec_retried)
            .await
            .unwrap();
        assert_eq!(
            exec_retried.statements.len(),
            2,
            "retried batch_id must fall back to COUNT(*) + INSERT: {:?}",
            exec_retried.statements
        );
        assert!(exec_retried.statements[0].starts_with("SELECT COUNT(*)"));
        assert!(exec_retried.statements[1].starts_with("INSERT INTO "));

        // 4. Duplicate write for a previously succeeded batch_id also poisons the cache -> falls back to COUNT(*).
        let dup = doris.begin_batch_write("lot_hist", 42);
        assert!(!dup);
        doris.finish_batch_write("lot_hist", 42, 6, dup);
        assert_eq!(doris.known_batch_rows("lot_hist", 42), None);
        let mut exec_dup = RecordingExec {
            statements: Vec::new(),
        };
        applier
            .apply_with_exec(&single_req, &mut exec_dup)
            .await
            .unwrap();
        assert_eq!(exec_dup.statements.len(), 2);
        assert!(exec_dup.statements[0].starts_with("SELECT COUNT(*)"));

        // 5. Unknown batch (e.g. after process restart) or multi-batch range -> falls back to COUNT(*) + INSERT (<= 2).
        let unknown_req = ApplyRequest {
            batch_id_from: 99,
            batch_id_to: 99,
            ..single_req
        };
        let mut exec_fb = RecordingExec {
            statements: Vec::new(),
        };
        applier
            .apply_with_exec(&unknown_req, &mut exec_fb)
            .await
            .unwrap();
        assert_eq!(exec_fb.statements.len(), 2);
        assert!(exec_fb.statements[0].starts_with("SELECT COUNT(*)"));
        assert!(exec_fb.statements[1].starts_with("INSERT INTO "));
    }
}
