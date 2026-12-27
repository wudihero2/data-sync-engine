//! Apache Doris implementations of [`StateStore`] and [`ConfigStore`] for
//! leader-memory coordination mode (`docs/architecture.md` sections 6 and 6.1).
//!
//! # StateStore (`DorisStateStore`)
//! Stores one row per synced table in a Doris `UNIQUE KEY` Merge-on-Write table
//! whose `function_column.sequence_col` is `write_seq` (`LARGEINT`): the fencing `token` in
//! the high 64 bits and a per-holder write sequence (monotonic within the store instance and
//! seeded from the wall clock in microseconds, so it also grows across restarts) in the low 63.
//! Stale holders with a lower fencing token are automatically ignored on merge, so
//! [`StateStore::load`] never exposes a lower token, and a delayed write from the same holder
//! (same token, older sequence) cannot overwrite a newer checkpoint. Tables created before
//! `write_seq` existed (sequence column `token`) keep working without that second guarantee;
//! [`DorisStateStore::new`] logs a warning for them. Advertises common guarantees
//! (`reject_stale_writes: false`, `atomic_batch: false`) with per-table atomic writes
//! and per-table reporting via [`StateStore::save_batch_report`].
//!
//! # ConfigStore (`DorisConfigStore`)
//! Apache Doris does not provide row-level locks or multi-statement transactions.
//! In leader-memory mode (`docs/architecture.md` section 6.1), **all configuration
//! mutations are routed through the single active leader**. `DorisConfigStore`
//! enforces optimistic concurrency (`expected: Option<u64>`) via read-check-write
//! serialized by an internal async mutex inside that single writer, updating both
//! the entry row (`dse_config`) and the monotonic `config_version` counter row
//! (`dse_config_meta`). Concurrent external writers bypassing the leader are NOT
//! safe and are unsupported by design: in k8s coordination mode every pod wraps its
//! store in `dse_coord_k8s::LeaderRoutedConfigStore` (see `dse-worker` `stores.rs`), which
//! keeps reads local and sends every `put` to the active leader over the term-fenced RPC.

pub mod console;
pub use console::{
    DorisApiTokenStore, DorisApprovalStore, DorisAuditStore, DorisConsoleStores, DorisSessionStore,
};

use async_trait::async_trait;
use dse_core::traits::{
    Checkpoint, ConfigEntry, ConfigStore, StateStore, StateStoreGuarantees, TableSaveResult,
};
use dse_core::{Error, Result};
use mysql_async::prelude::Queryable;
use mysql_async::{OptsBuilder, Pool, PoolConstraints, PoolOpts};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use tokio::sync::{Mutex, oneshot};

pub const DEFAULT_DATABASE: &str = "dse_meta";
pub const DEFAULT_CHECKPOINT_TABLE: &str = "dse_checkpoint";
pub const DEFAULT_CONFIG_TABLE: &str = "dse_config";
pub const DEFAULT_CONFIG_META_TABLE: &str = "dse_config_meta";
pub const DEFAULT_BLOB_CHUNK_TABLE: &str = "dse_blob_chunk";
pub const DEFAULT_REPLICATION_NUM: u32 = 1;

/// Serialized JSON payloads up to this byte size are stored inline in `dse_checkpoint` /
/// `dse_config`; larger payloads are split across `dse_blob_chunk` rows so no single MySQL
/// statement approaches Doris FE's `max_allowed_packet` (16 MiB default, 1 MiB in older versions)
/// and every inline row fits comfortably inside [`MAX_CHECKPOINT_INSERT_BYTES`].
pub const INLINE_THRESHOLD_BYTES: usize = 64 * 1024;

/// Maximum unescaped UTF-8 byte length of one `dse_blob_chunk.data` row. Even under worst-case
/// SQL escaping (2×), one chunk `INSERT` statement stays under [`MAX_CHECKPOINT_INSERT_BYTES`]
/// (256 KiB, far below Doris's 16 MiB `max_allowed_packet`).
pub const BLOB_CHUNK_BYTES: usize = 120 * 1024;

/// Maximum SQL byte length of a single `dse_checkpoint` multi-row `INSERT` statement.
pub const MAX_CHECKPOINT_INSERT_BYTES: usize = 256 * 1024;

/// Maximum rows per `dse_checkpoint` multi-row `INSERT` statement.
pub const MAX_CHECKPOINT_INSERT_ROWS: usize = 64;

/// Coalescing window for single-table `DorisStateStore` checkpoint saves on a worker,
/// reducing `dse_checkpoint` MOW versions per second from `O(tables / tick)` to `O(1 / window)`.
pub const DEFAULT_COALESCE_WINDOW: Duration = Duration::from_millis(200);

/// Fixed `IN (?, ..., ?)` bucket sizes for [`DorisConfigStore::get_many`].
/// Unused slots are padded with a repeated key from the chunk so the number of distinct
/// prepared SQL statement texts stays bounded (`<= CONFIG_GET_MANY_BUCKETS.len()`).
pub const CONFIG_GET_MANY_BUCKETS: &[usize] = &[16, 64, CONFIG_GET_MANY_MAX];
/// Largest `get_many` IN list; keys beyond it go to further statements.
pub const CONFIG_GET_MANY_MAX: usize = dse_core::sql_literal::MAX_SQL_LIST_ITEMS;

fn select_in_bucket(len: usize) -> usize {
    CONFIG_GET_MANY_BUCKETS
        .iter()
        .copied()
        .find(|&b| b >= len)
        .unwrap_or(*CONFIG_GET_MANY_BUCKETS.last().expect("non-empty buckets"))
}

/// Grace period before best-effort deletion of a superseded blob's chunks, so concurrent readers
/// that observed the previous manifest can finish reading its chunks.
const BLOB_GC_GRACE: Duration = Duration::from_secs(60);

const CHUNKED_BLOB_KEY: &str = "__dse_chunked_blob_v1";
const MAX_KEY_LEN: usize = 256;
const GLOBAL_META_KEY: &str = "global";

/// Default upper bound on connections per `dse-state-doris` MySQL pool (used by `dse-server`
/// metaStore/auditStore and stateStore reader pools; `dse-worker` overrides its stateStore pool
/// with `doris_concurrency_limit`).
///
/// Cluster connection budget formula across `W` workers and `S` servers:
/// `W * (L_sink + L_state + 4_dq + 4_reconcile + 4_purge) + S * (8_meta + 8_state + 4_purge)`.
pub const DEFAULT_META_POOL_MAX_CONNS: usize = 8;

/// Build `mysql_async::OptsBuilder` configured for Apache Doris FE's MySQL protocol.
///
/// Sets `prefer_socket(false)` because Doris FE rejects `mysql_async`'s default
/// localhost `SELECT @@socket` probe (`Unsupported system variable: socket`), and bounds the
/// pool to [`DEFAULT_META_POOL_MAX_CONNS`] so callers never inherit the driver's 100-connection
/// default.
pub fn doris_pool_opts(
    host: impl Into<String>,
    port: u16,
    user: impl Into<String>,
    password: Option<String>,
) -> OptsBuilder {
    let pool_opts = PoolOpts::default().with_constraints(
        PoolConstraints::new(0, DEFAULT_META_POOL_MAX_CONNS).expect("valid pool bounds"),
    );
    let mut builder = OptsBuilder::default()
        .pool_opts(pool_opts)
        .ip_or_hostname(host.into())
        .tcp_port(port)
        .user(Some(user.into()))
        .prefer_socket(false);
    if let Some(pw) = password.filter(|p| !p.is_empty()) {
        builder = builder.pass(Some(pw));
    }
    builder
}

/// Configuration options for Doris metadata tables.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DorisMetaOptions {
    pub database: String,
    pub checkpoint_table: String,
    pub config_table: String,
    pub config_meta_table: String,
    pub blob_chunk_table: String,
    pub replication_num: u32,
}

impl Default for DorisMetaOptions {
    fn default() -> Self {
        Self {
            database: DEFAULT_DATABASE.to_string(),
            checkpoint_table: DEFAULT_CHECKPOINT_TABLE.to_string(),
            config_table: DEFAULT_CONFIG_TABLE.to_string(),
            config_meta_table: DEFAULT_CONFIG_META_TABLE.to_string(),
            blob_chunk_table: DEFAULT_BLOB_CHUNK_TABLE.to_string(),
            replication_num: DEFAULT_REPLICATION_NUM,
        }
    }
}

impl DorisMetaOptions {
    pub fn with_database(mut self, db: impl Into<String>) -> Self {
        self.database = db.into();
        self
    }

    pub fn with_replication_num(mut self, replication_num: u32) -> Self {
        self.replication_num = replication_num;
        self
    }

    pub fn validate(&self) -> Result<()> {
        validate_ident(&self.database)?;
        validate_ident(&self.checkpoint_table)?;
        validate_ident(&self.config_table)?;
        validate_ident(&self.config_meta_table)?;
        validate_ident(&self.blob_chunk_table)?;
        if self.replication_num == 0 {
            return Err(Error::InvalidInput(
                "replication_num must be positive".into(),
            ));
        }
        Ok(())
    }

    /// DDL for the `StateStore` checkpoint table (UNIQUE KEY MOW, `write_seq` as the `LARGEINT`
    /// sequence column, see [`DorisStateStore`]).
    pub fn checkpoint_table_ddl(&self) -> Result<String> {
        self.validate()?;
        Ok(format!(
            "CREATE TABLE IF NOT EXISTS `{}`.`{}` (\
                `table_name` VARCHAR(256) NOT NULL, \
                `token` LARGEINT NOT NULL, \
                `write_seq` LARGEINT NOT NULL, \
                `state` STRING NOT NULL, \
                `updated_at` DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6)\
             ) \
             UNIQUE KEY (`table_name`) \
             DISTRIBUTED BY HASH (`table_name`) BUCKETS 4 \
             PROPERTIES (\
                \"replication_num\" = \"{}\", \
                \"enable_unique_key_merge_on_write\" = \"true\", \
                \"store_row_column\" = \"true\", \
                \"function_column.sequence_col\" = \"write_seq\"\
             )",
            self.database, self.checkpoint_table, self.replication_num
        ))
    }

    /// DDL for the `ConfigStore` entries table.
    pub fn config_table_ddl(&self) -> Result<String> {
        self.validate()?;
        Ok(format!(
            "CREATE TABLE IF NOT EXISTS `{}`.`{}` (\
                `config_key` VARCHAR(256) NOT NULL, \
                `version` LARGEINT NOT NULL, \
                `value` STRING NOT NULL, \
                `updated_at` DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6)\
             ) \
             UNIQUE KEY (`config_key`) \
             DISTRIBUTED BY HASH (`config_key`) BUCKETS 4 \
             PROPERTIES (\
                \"replication_num\" = \"{}\", \
                \"enable_unique_key_merge_on_write\" = \"true\", \
                \"store_row_column\" = \"true\", \
                \"function_column.sequence_col\" = \"version\"\
             )",
            self.database, self.config_table, self.replication_num
        ))
    }

    /// DDL for the `ConfigStore` global `config_version` counter table.
    pub fn config_meta_table_ddl(&self) -> Result<String> {
        self.validate()?;
        Ok(format!(
            "CREATE TABLE IF NOT EXISTS `{}`.`{}` (\
                `meta_key` VARCHAR(64) NOT NULL, \
                `config_version` LARGEINT NOT NULL, \
                `updated_at` DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6)\
             ) \
             UNIQUE KEY (`meta_key`) \
             DISTRIBUTED BY HASH (`meta_key`) BUCKETS 1 \
             PROPERTIES (\
                \"replication_num\" = \"{}\", \
                \"enable_unique_key_merge_on_write\" = \"true\", \
                \"store_row_column\" = \"true\", \
                \"function_column.sequence_col\" = \"config_version\"\
             )",
            self.database, self.config_meta_table, self.replication_num
        ))
    }

    /// DDL for the chunked-blob table storing large `dse_checkpoint` / `dse_config` payloads
    /// (such as k8s/s3 `LeaderSnapshot`) in bounded rows so no single `INSERT` exceeds
    /// `max_allowed_packet`.
    pub fn blob_chunk_table_ddl(&self) -> Result<String> {
        self.validate()?;
        Ok(format!(
            "CREATE TABLE IF NOT EXISTS `{}`.`{}` (\
                `blob_id` VARCHAR(128) NOT NULL, \
                `chunk_idx` INT NOT NULL, \
                `data` STRING NOT NULL, \
                `created_at` DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6)\
             ) \
             UNIQUE KEY (`blob_id`, `chunk_idx`) \
             DISTRIBUTED BY HASH (`blob_id`) BUCKETS 4 \
             PROPERTIES (\
                \"replication_num\" = \"{}\", \
                \"enable_unique_key_merge_on_write\" = \"true\"\
             )",
            self.database, self.blob_chunk_table, self.replication_num
        ))
    }
}

fn backend_err(e: impl std::fmt::Display) -> Error {
    Error::Backend(e.to_string())
}

/// Idempotently enable `"store_row_column" = "true"` on an existing MOW point-lookup table so
/// Doris FE uses the `SHORT-CIRCUIT` point-query fast path (~6.2× less FE CPU).
/// Inspects `SHOW CREATE TABLE` first so already-enabled tables issue zero `ALTER TABLE` statements.
/// Logs a warning rather than failing startup if an `ALTER` is already in progress or unsupported.
pub(crate) async fn ensure_store_row_column(conn: &mut mysql_async::Conn, db: &str, table: &str) {
    let show_sql = format!("SHOW CREATE TABLE `{db}`.`{table}`");
    let create_ddl: Option<String> = match conn.query_first::<mysql_async::Row, _>(show_sql).await {
        Ok(Some(row)) => row.get::<String, _>(1),
        Ok(None) => return,
        Err(e) => {
            tracing::warn!(
                database = %db,
                table = %table,
                error = %e,
                "failed to inspect SHOW CREATE TABLE for store_row_column"
            );
            return;
        }
    };
    let Some(ddl) = create_ddl else { return };
    if ddl.contains("\"store_row_column\" = \"true\"") {
        return;
    }
    let alter_sql = format!("ALTER TABLE `{db}`.`{table}` SET (\"store_row_column\" = \"true\")");
    if let Err(e) = conn.query_drop(alter_sql).await {
        tracing::warn!(
            database = %db,
            table = %table,
            error = %e,
            "failed to enable store_row_column=true on existing table; continuing on standard OLAP path"
        );
    }
}

/// Validate a Doris SQL identifier (database or table name).
pub fn validate_ident(raw: &str) -> Result<&str> {
    if raw.is_empty() || raw.len() > 64 {
        return Err(Error::InvalidInput(format!(
            "invalid Doris identifier length: '{raw}'"
        )));
    }
    let bytes = raw.as_bytes();
    if !(bytes[0].is_ascii_alphabetic() || bytes[0] == b'_') {
        return Err(Error::InvalidInput(format!(
            "Doris identifier must start with a letter or underscore: '{raw}'"
        )));
    }
    if !bytes
        .iter()
        .all(|b| b.is_ascii_alphanumeric() || *b == b'_')
    {
        return Err(Error::InvalidInput(format!(
            "Doris identifier contains invalid characters: '{raw}'"
        )));
    }
    Ok(raw)
}

fn validate_key(kind: &str, key: &str) -> Result<()> {
    if key.is_empty() || key.len() > MAX_KEY_LEN || key.contains('\0') {
        return Err(Error::InvalidInput(format!(
            "{kind} must be non-empty, <= {MAX_KEY_LEN} bytes, and contain no NUL bytes"
        )));
    }
    Ok(())
}

/// Escape and single-quote a string literal for Doris MySQL text queries.
pub fn quote_sql_string(s: &str) -> String {
    let mut out = String::with_capacity(s.len() + 2);
    out.push('\'');
    for ch in s.chars() {
        match ch {
            '\\' => out.push_str("\\\\"),
            '\'' => out.push_str("\\'"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\0' => out.push_str("\\0"),
            '\x1a' => out.push_str("\\Z"),
            other => out.push(other),
        }
    }
    out.push('\'');
    out
}

/// Manifest stored in `dse_checkpoint.state` or `dse_config.value` when a serialized JSON
/// payload exceeds [`INLINE_THRESHOLD_BYTES`]. Chunks are always written to `dse_blob_chunk`
/// under a unique `blob_id` *before* this manifest is inserted, so:
/// - a crash mid-write leaves the previous manifest/inline value intact;
/// - stale writers with lower `(token, write_seq)` or CAS versions write under distinct
///   `blob_id`s and cannot corrupt the winning payload.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct BlobManifest {
    blob_id: String,
    chunks: u32,
    total_bytes: usize,
}

fn new_blob_id() -> String {
    static COUNTER: AtomicU64 = AtomicU64::new(0);
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    format!(
        "b-{}-{nanos}-{}",
        std::process::id(),
        COUNTER.fetch_add(1, Ordering::Relaxed)
    )
}

/// Split `s` into valid UTF-8 chunks, each at most `max_bytes` bytes long.
fn split_utf8_chunks(s: &str, max_bytes: usize) -> Vec<&str> {
    let limit = max_bytes.max(4);
    let mut out = Vec::with_capacity(s.len().div_ceil(limit).max(1));
    let mut start = 0;
    while start < s.len() {
        let mut end = (start + limit).min(s.len());
        while end > start && !s.is_char_boundary(end) {
            end -= 1;
        }
        out.push(&s[start..end]);
        start = end;
    }
    out
}

fn blob_chunk_insert_sql(
    db: &str,
    chunk_table: &str,
    blob_id: &str,
    chunk_idx: u32,
    data: &str,
) -> String {
    format!(
        "INSERT INTO `{db}`.`{chunk_table}` (`blob_id`, `chunk_idx`, `data`) \
         VALUES ({}, {chunk_idx}, {})",
        quote_sql_string(blob_id),
        quote_sql_string(data)
    )
}

fn encode_manifest_json(m: &BlobManifest) -> Result<String> {
    let mut obj = serde_json::Map::with_capacity(1);
    obj.insert(
        CHUNKED_BLOB_KEY.to_string(),
        serde_json::to_value(m).map_err(backend_err)?,
    );
    serde_json::to_string(&Value::Object(obj)).map_err(backend_err)
}

fn parse_manifest(v: &Value) -> Option<BlobManifest> {
    let obj = v.as_object()?;
    if obj.len() != 1 {
        return None;
    }
    let inner = obj.get(CHUNKED_BLOB_KEY)?;
    serde_json::from_value(inner.clone()).ok()
}

fn reassemble_chunks(manifest: &BlobManifest, rows: Vec<(u32, String)>) -> Result<Value> {
    let expected = manifest.chunks as usize;
    if rows.len() != expected {
        return Err(Error::Backend(format!(
            "incomplete chunked blob '{}': expected {expected} chunks, got {}",
            manifest.blob_id,
            rows.len()
        )));
    }
    let mut assembled = String::with_capacity(manifest.total_bytes);
    for (idx, (chunk_idx, data)) in rows.into_iter().enumerate() {
        if chunk_idx as usize != idx {
            return Err(Error::Backend(format!(
                "corrupt chunked blob '{}': expected chunk {idx}, got {chunk_idx}",
                manifest.blob_id
            )));
        }
        assembled.push_str(&data);
    }
    if assembled.len() != manifest.total_bytes {
        return Err(Error::Backend(format!(
            "corrupt chunked blob '{}': expected {} bytes, got {}",
            manifest.blob_id,
            manifest.total_bytes,
            assembled.len()
        )));
    }
    serde_json::from_str(&assembled).map_err(backend_err)
}

struct RetiredBlob {
    key: String,
    id: String,
    order: i128,
    check_at: Instant,
    superseded: bool,
}

/// Tracks publication order and recently superseded blobs for delayed cleanup.
#[derive(Default)]
struct BlobGc {
    latest_by_key: BTreeMap<String, (i128, Option<String>)>,
    retired: VecDeque<RetiredBlob>,
}

impl BlobGc {
    fn record(
        &mut self,
        key: &str,
        token: u64,
        seq: Option<i128>,
        blob_id: Option<String>,
        now: Instant,
    ) {
        let order = seq.unwrap_or(i128::from(token));
        let retired = if self
            .latest_by_key
            .get(key)
            .is_some_and(|(latest, _)| order < *latest)
        {
            (order, blob_id)
        } else {
            self.latest_by_key
                .insert(key.to_string(), (order, blob_id))
                .unwrap_or((0, None))
        };
        if let (order, Some(id)) = retired {
            self.retired.push_back(RetiredBlob {
                key: key.to_string(),
                id,
                order,
                check_at: now + BLOB_GC_GRACE,
                superseded: false,
            });
        }
    }

    fn drain_due(&mut self, now: Instant) -> Vec<RetiredBlob> {
        let count = self
            .retired
            .iter()
            .take(64)
            .take_while(|blob| now >= blob.check_at)
            .count();
        self.retired.drain(..count).collect()
    }
}

enum ManifestTable {
    SequencedCheckpoint,
    LegacyCheckpoint,
    Config,
}

/// Minimal SQL execution seam used by [`DorisStateStore`] and [`DorisConfigStore`] so
/// production uses `mysql_async::Pool` (with prepared `exec_first`/`exec` for point lookups)
/// while Tier 0 unit tests can drive the full store logic against a counting in-memory fake.
#[async_trait]
trait SqlBackend: Send + Sync {
    async fn query_drop(&self, sql: String) -> Result<()>;
    async fn delete_blob(&self, opts: &DorisMetaOptions, blob_id: &str) -> Result<()>;
    async fn exec_first_two_strings(
        &self,
        sql: String,
        param: String,
    ) -> Result<Option<(String, String)>>;
    async fn exec_first_string(&self, sql: String, param: String) -> Result<Option<String>>;
    async fn exec_blob_chunks(&self, sql: String, blob_id: String) -> Result<Vec<(u32, String)>>;
    async fn exec_three_strings(
        &self,
        sql: String,
        params: Vec<String>,
    ) -> Result<Vec<(String, String, String)>>;
}

struct PoolSqlBackend {
    pool: Pool,
}

#[async_trait]
impl SqlBackend for PoolSqlBackend {
    async fn query_drop(&self, sql: String) -> Result<()> {
        let mut conn = self.pool.get_conn().await.map_err(backend_err)?;
        conn.query_drop(sql).await.map_err(backend_err)
    }

    async fn delete_blob(&self, opts: &DorisMetaOptions, blob_id: &str) -> Result<()> {
        let sql = format!(
            "DELETE FROM `{}`.`{}` WHERE `blob_id` = ?",
            opts.database, opts.blob_chunk_table
        );
        let mut conn = self.pool.get_conn().await.map_err(backend_err)?;
        conn.exec_drop(sql, (blob_id,)).await.map_err(backend_err)
    }

    async fn exec_first_two_strings(
        &self,
        sql: String,
        param: String,
    ) -> Result<Option<(String, String)>> {
        let mut conn = self.pool.get_conn().await.map_err(backend_err)?;
        conn.exec_first(sql, (param,)).await.map_err(backend_err)
    }

    async fn exec_first_string(&self, sql: String, param: String) -> Result<Option<String>> {
        let mut conn = self.pool.get_conn().await.map_err(backend_err)?;
        conn.exec_first(sql, (param,)).await.map_err(backend_err)
    }

    async fn exec_blob_chunks(&self, sql: String, blob_id: String) -> Result<Vec<(u32, String)>> {
        let mut conn = self.pool.get_conn().await.map_err(backend_err)?;
        conn.exec(sql, (blob_id,)).await.map_err(backend_err)
    }

    async fn exec_three_strings(
        &self,
        sql: String,
        params: Vec<String>,
    ) -> Result<Vec<(String, String, String)>> {
        let mut conn = self.pool.get_conn().await.map_err(backend_err)?;
        let params = mysql_async::Params::Positional(
            params.into_iter().map(mysql_async::Value::from).collect(),
        );
        conn.exec(sql, params).await.map_err(backend_err)
    }
}

async fn ensure_blob_table(
    backend: &dyn SqlBackend,
    opts: &DorisMetaOptions,
    ready: &AtomicBool,
) -> Result<()> {
    if !ready.load(Ordering::Acquire) {
        let ddl = opts.blob_chunk_table_ddl()?;
        backend.query_drop(ddl).await?;
        ready.store(true, Ordering::Release);
    }
    Ok(())
}

/// Prepare `payload_json` for storage: return it inline when `<= INLINE_THRESHOLD_BYTES`, or
/// write bounded chunks into `dse_blob_chunk` and return the compact manifest JSON plus the
/// allocated `blob_id`.
async fn store_payload_json(
    backend: &dyn SqlBackend,
    opts: &DorisMetaOptions,
    blob_table_ready: &AtomicBool,
    payload_json: String,
) -> Result<(String, Option<String>)> {
    if payload_json.len() <= INLINE_THRESHOLD_BYTES {
        return Ok((payload_json, None));
    }
    ensure_blob_table(backend, opts, blob_table_ready).await?;
    let blob_id = new_blob_id();
    let chunks = split_utf8_chunks(&payload_json, BLOB_CHUNK_BYTES);
    let chunk_count = u32::try_from(chunks.len()).map_err(|_| Error::Overflow)?;
    for (idx, chunk) in chunks.into_iter().enumerate() {
        let sql = blob_chunk_insert_sql(
            &opts.database,
            &opts.blob_chunk_table,
            &blob_id,
            idx as u32,
            chunk,
        );
        backend.query_drop(sql).await?;
    }
    let manifest = BlobManifest {
        blob_id: blob_id.clone(),
        chunks: chunk_count,
        total_bytes: payload_json.len(),
    };
    let manifest_json = encode_manifest_json(&manifest)?;
    Ok((manifest_json, Some(blob_id)))
}

async fn resolve_stored_json(
    backend: &dyn SqlBackend,
    opts: &DorisMetaOptions,
    raw_json: &str,
) -> Result<Value> {
    let val: Value = serde_json::from_str(raw_json).map_err(backend_err)?;
    let Some(manifest) = parse_manifest(&val) else {
        return Ok(val);
    };
    let sql = format!(
        "SELECT `chunk_idx`, `data` FROM `{}`.`{}` WHERE `blob_id` = ? ORDER BY `chunk_idx` ASC",
        opts.database, opts.blob_chunk_table
    );
    let rows = backend
        .exec_blob_chunks(sql, manifest.blob_id.clone())
        .await?;
    reassemble_chunks(&manifest, rows)
}

async fn gc_retired_blobs(
    backend: &dyn SqlBackend,
    opts: &DorisMetaOptions,
    gc: &std::sync::Mutex<BlobGc>,
    table: ManifestTable,
    now: Instant,
) {
    let due = gc.lock().unwrap_or_else(|e| e.into_inner()).drain_due(now);
    if due.is_empty() {
        return;
    }
    let sql = match table {
        ManifestTable::SequencedCheckpoint => format!(
            "SELECT CAST(`write_seq` AS STRING), `state` FROM `{}`.`{}` WHERE `table_name` = ?",
            opts.database, opts.checkpoint_table
        ),
        ManifestTable::LegacyCheckpoint => format!(
            "SELECT CAST(`token` AS STRING), `state` FROM `{}`.`{}` WHERE `table_name` = ?",
            opts.database, opts.checkpoint_table
        ),
        ManifestTable::Config => format!(
            "SELECT CAST(`version` AS STRING), `value` FROM `{}`.`{}` WHERE `config_key` = ?",
            opts.database, opts.config_table
        ),
    };
    for mut blob in due {
        let result = async {
            let Some((order, payload)) = backend
                .exec_first_two_strings(sql.clone(), blob.key.clone())
                .await?
            else {
                return Ok(false);
            };
            let order = order.trim().parse::<i128>().map_err(backend_err)?;
            let value = serde_json::from_str(&payload).map_err(backend_err)?;
            // INSERT may acknowledge a commit before the manifest is visible. A strictly
            // greater visible sequence proves the candidate cannot become the winner later.
            if order <= blob.order || parse_manifest(&value).is_some_and(|m| m.blob_id == blob.id) {
                blob.superseded = false;
                return Ok(false);
            }
            // Give readers of the previous manifest a full grace interval from observed
            // supersession, then check the committed reference again before deletion.
            if !blob.superseded {
                blob.superseded = true;
                return Ok(false);
            }
            backend.delete_blob(opts, &blob.id).await?;
            Ok::<_, Error>(true)
        }
        .await;
        if let Err(e) = &result {
            tracing::debug!(blob_id = %blob.id, error = %e, "best-effort blob chunk cleanup failed");
        }
        if !matches!(result, Ok(true)) {
            blob.check_at = now.max(Instant::now()) + BLOB_GC_GRACE;
            gc.lock()
                .unwrap_or_else(|e| e.into_inner())
                .retired
                .push_back(blob);
        }
    }
}

/// Largest per-holder write sequence (63 bits, so `token << 63 | seq` fits a positive `LARGEINT`).
const MAX_HOLDER_SEQ: u64 = (1 << 63) - 1;

/// The `write_seq` sequence value: the fencing token in the high bits, so a higher token always
/// wins, then the holder's own write sequence, so a later write of the same holder wins.
fn write_seq(token: u64, holder_seq: u64) -> i128 {
    (i128::from(token) << 63) | i128::from(holder_seq.min(MAX_HOLDER_SEQ))
}

type CheckpointReply = oneshot::Sender<Result<()>>;

struct PendingCheckpoint {
    table: String,
    token: u64,
    seq: Option<i128>,
    state_json: String,
    reply: CheckpointReply,
}

struct CoalescedCheckpoint {
    row: CheckpointRow,
    replies: Vec<CheckpointReply>,
}

struct CheckpointRow {
    table: String,
    token: u64,
    seq: Option<i128>,
    state_json: String,
    blob_id: Option<String>,
}

/// Doris-backed [`StateStore`] using a UNIQUE KEY MOW table with `write_seq` as sequence column.
#[derive(Clone)]
pub struct DorisStateStore {
    backend: Arc<dyn SqlBackend>,
    opts: DorisMetaOptions,
    /// Whether the table has the `write_seq` column (false for tables created by older versions).
    sequenced: bool,
    coalesce_window: Duration,
    pending: Arc<std::sync::Mutex<Vec<PendingCheckpoint>>>,
    /// Last holder sequence used per `(table, token)`.
    holder_seqs: Arc<std::sync::Mutex<BTreeMap<(String, u64), u64>>>,
    blob_table_ready: Arc<AtomicBool>,
    blob_gc: Arc<std::sync::Mutex<BlobGc>>,
}

impl DorisStateStore {
    /// Ensure the checkpoint and blob-chunk tables exist in `opts.database` and return the store.
    pub async fn new(pool: Pool, opts: DorisMetaOptions) -> Result<Self> {
        let ddl = opts.checkpoint_table_ddl()?;
        let blob_ddl = opts.blob_chunk_table_ddl()?;
        let mut conn = pool.get_conn().await.map_err(backend_err)?;
        conn.query_drop(ddl).await.map_err(backend_err)?;
        conn.query_drop(blob_ddl).await.map_err(backend_err)?;
        ensure_store_row_column(&mut conn, &opts.database, &opts.checkpoint_table).await;
        let found: Option<u64> = conn
            .query_first(format!(
                "SELECT COUNT(*) FROM information_schema.columns \
                 WHERE table_schema = {} AND table_name = {} AND column_name = 'write_seq'",
                quote_sql_string(&opts.database),
                quote_sql_string(&opts.checkpoint_table)
            ))
            .await
            .map_err(backend_err)?;
        let sequenced = found.unwrap_or(0) > 0;
        if !sequenced {
            tracing::warn!(
                database = %opts.database,
                table = %opts.checkpoint_table,
                "checkpoint table predates write_seq: a delayed write with an equal token can \
                 regress a checkpoint; recreate the table to enable the per-holder sequence"
            );
        }
        Ok(Self::build(
            Arc::new(PoolSqlBackend { pool }),
            opts,
            sequenced,
            true,
        ))
    }

    /// Construct without running DDL (assumes the table already exists with `write_seq`).
    pub fn from_existing(pool: Pool, opts: DorisMetaOptions) -> Result<Self> {
        opts.validate()?;
        Ok(Self::build(
            Arc::new(PoolSqlBackend { pool }),
            opts,
            true,
            false,
        ))
    }

    /// Override the coalescing window for single-table checkpoint saves (default
    /// [`DEFAULT_COALESCE_WINDOW`]; `Duration::ZERO` disables coalescing).
    pub fn with_coalesce_window(mut self, window: Duration) -> Self {
        self.coalesce_window = window;
        self
    }

    fn build(
        backend: Arc<dyn SqlBackend>,
        opts: DorisMetaOptions,
        sequenced: bool,
        blob_ready: bool,
    ) -> Self {
        Self {
            backend,
            opts,
            sequenced,
            coalesce_window: DEFAULT_COALESCE_WINDOW,
            pending: Arc::new(std::sync::Mutex::new(Vec::new())),
            holder_seqs: Arc::new(std::sync::Mutex::new(BTreeMap::new())),
            blob_table_ready: Arc::new(AtomicBool::new(blob_ready)),
            blob_gc: Arc::new(std::sync::Mutex::new(BlobGc::default())),
        }
    }

    /// Next `write_seq` for a write of `table` under `token`: strictly greater than any earlier
    /// write of this store for the pair, and at least the current wall clock in microseconds so a
    /// restarted holder with the same token continues above its previous writes.
    fn next_write_seq(&self, table: &str, token: u64) -> i128 {
        let now_micros = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| u64::try_from(d.as_micros()).unwrap_or(MAX_HOLDER_SEQ))
            .unwrap_or(0);
        let mut seqs = self.holder_seqs.lock().unwrap_or_else(|e| e.into_inner());
        let last = seqs.entry((table.to_string(), token)).or_insert(0);
        *last = last.saturating_add(1).max(now_micros).min(MAX_HOLDER_SEQ);
        write_seq(token, *last)
    }

    fn checkpoint_insert_header(&self) -> String {
        let db = &self.opts.database;
        let tbl = &self.opts.checkpoint_table;
        if self.sequenced {
            format!(
                "INSERT INTO `{db}`.`{tbl}` (`table_name`, `token`, `write_seq`, `state`) VALUES "
            )
        } else {
            format!("INSERT INTO `{db}`.`{tbl}` (`table_name`, `token`, `state`) VALUES ")
        }
    }

    fn checkpoint_row_tuple(
        table: &str,
        token: u64,
        state_json: &str,
        write_seq: Option<i128>,
    ) -> String {
        let table = quote_sql_string(table);
        let state = quote_sql_string(state_json);
        match write_seq {
            Some(seq) => format!("({table}, {token}, {seq}, {state})"),
            None => format!("({table}, {token}, {state})"),
        }
    }

    fn checkpoint_insert_raw_sql(
        &self,
        table: &str,
        token: u64,
        state_json: &str,
        write_seq: Option<i128>,
    ) -> Result<String> {
        validate_key("table", table)?;
        let db = &self.opts.database;
        let tbl = &self.opts.checkpoint_table;
        let tuple = Self::checkpoint_row_tuple(table, token, state_json, write_seq);
        Ok(match write_seq {
            Some(_) => format!(
                "INSERT INTO `{db}`.`{tbl}` (`table_name`, `token`, `write_seq`, `state`) \
                 VALUES {tuple}"
            ),
            None => format!(
                "INSERT INTO `{db}`.`{tbl}` (`table_name`, `token`, `state`) \
                 VALUES {tuple}"
            ),
        })
    }

    /// The `INSERT` for one checkpoint carrying `write_seq` (`None` for a table without the
    /// column). Exposed for integration tests that replay a delayed write.
    #[doc(hidden)]
    pub fn checkpoint_insert_sql(&self, c: &Checkpoint, write_seq: Option<i128>) -> Result<String> {
        validate_key("table", &c.table)?;
        let state_json = serde_json::to_string(&c.state).map_err(backend_err)?;
        self.checkpoint_insert_raw_sql(&c.table, c.token, &state_json, write_seq)
    }

    /// The `write_seq` the next save of `c` would carry, if the table has the column. Exposed for
    /// integration tests.
    #[doc(hidden)]
    pub fn next_write_seq_for(&self, c: &Checkpoint) -> Option<i128> {
        self.sequenced
            .then(|| self.next_write_seq(&c.table, c.token))
    }

    pub fn options(&self) -> &DorisMetaOptions {
        &self.opts
    }

    /// Pack deduplicated checkpoint rows into multi-row `INSERT` statements each bounded by
    /// [`MAX_CHECKPOINT_INSERT_BYTES`] and [`MAX_CHECKPOINT_INSERT_ROWS`].
    ///
    /// Escaped literals (rather than MySQL binary prepared DML) are used here because
    /// `write_seq` is a 128-bit Doris `LARGEINT` (which `mysql_async::Value` has no native
    /// binary bind variant for) and Doris FE prepared statements target point lookups rather
    /// than multi-row `INSERT ... VALUES` batches. Capping both row count (`64`) and packet
    /// size (`256 KiB`) keeps FE parse cost and `max_allowed_packet` headroom strictly bounded.
    ///
    /// Returns `(sql, indices_in_chunk)`.
    fn build_multi_row_inserts(&self, rows: &[CheckpointRow]) -> Vec<(String, Vec<usize>)> {
        let header = self.checkpoint_insert_header();
        let mut statements = Vec::new();
        let mut current_sql = header.clone();
        let mut current_indices = Vec::new();

        for (idx, row) in rows.iter().enumerate() {
            let tuple = Self::checkpoint_row_tuple(&row.table, row.token, &row.state_json, row.seq);
            let sep_len = if current_indices.is_empty() { 0 } else { 2 };
            if !current_indices.is_empty()
                && (current_indices.len() >= MAX_CHECKPOINT_INSERT_ROWS
                    || current_sql.len() + sep_len + tuple.len() > MAX_CHECKPOINT_INSERT_BYTES)
            {
                statements.push((current_sql, std::mem::take(&mut current_indices)));
                current_sql = header.clone();
            }
            if !current_indices.is_empty() {
                current_sql.push_str(", ");
            }
            current_sql.push_str(&tuple);
            current_indices.push(idx);
        }

        if !current_indices.is_empty() {
            statements.push((current_sql, current_indices));
        }
        statements
    }

    fn supersedes(
        new_seq: Option<i128>,
        new_token: u64,
        old_seq: Option<i128>,
        old_token: u64,
    ) -> bool {
        match (new_seq, old_seq) {
            (Some(ns), Some(os)) => ns >= os,
            _ => new_token >= old_token,
        }
    }

    async fn enqueue_single(
        &self,
        table: String,
        token: u64,
        seq: Option<i128>,
        state_json: String,
    ) -> Result<()> {
        let (reply, wait) = oneshot::channel();
        let first = {
            let mut pending = self.pending.lock().unwrap_or_else(|e| e.into_inner());
            pending.push(PendingCheckpoint {
                table,
                token,
                seq,
                state_json,
                reply,
            });
            pending.len() == 1
        };
        if first {
            let store = self.clone();
            tokio::spawn(async move {
                tokio::time::sleep(store.coalesce_window).await;
                store.flush_pending().await;
            });
        }
        wait.await
            .map_err(|_| Error::Backend("checkpoint flush stopped".into()))?
    }

    async fn flush_pending(&self) {
        let pending = {
            let mut guard = self.pending.lock().unwrap_or_else(|e| e.into_inner());
            std::mem::take(&mut *guard)
        };
        if pending.is_empty() {
            return;
        }

        // Coalesce multiple updates for the same table in the window using Doris MOW order.
        let mut by_table: BTreeMap<String, CoalescedCheckpoint> = BTreeMap::new();
        for item in pending {
            match by_table.get_mut(&item.table) {
                Some(entry) => {
                    if Self::supersedes(item.seq, item.token, entry.row.seq, entry.row.token) {
                        entry.row.token = item.token;
                        entry.row.seq = item.seq;
                        entry.row.state_json = item.state_json;
                    }
                    entry.replies.push(item.reply);
                }
                None => {
                    let table = item.table.clone();
                    by_table.insert(
                        table,
                        CoalescedCheckpoint {
                            row: CheckpointRow {
                                table: item.table,
                                token: item.token,
                                seq: item.seq,
                                state_json: item.state_json,
                                blob_id: None,
                            },
                            replies: vec![item.reply],
                        },
                    );
                }
            }
        }

        let mut rows = Vec::with_capacity(by_table.len());
        let mut reply_groups = Vec::with_capacity(by_table.len());
        for (_, entry) in by_table {
            rows.push(entry.row);
            reply_groups.push(entry.replies);
        }

        let statements = self.build_multi_row_inserts(&rows);
        let mut any_ok = false;
        for (sql, indices) in statements {
            match self.backend.query_drop(sql).await {
                Ok(()) => {
                    any_ok = true;
                    let now = Instant::now();
                    {
                        let mut gc = self.blob_gc.lock().unwrap_or_else(|e| e.into_inner());
                        for &idx in &indices {
                            gc.record(&rows[idx].table, rows[idx].token, rows[idx].seq, None, now);
                        }
                    }
                    for idx in indices {
                        for reply in std::mem::take(&mut reply_groups[idx]) {
                            let _ = reply.send(Ok(()));
                        }
                    }
                }
                Err(e) => {
                    let msg = e.to_string();
                    for idx in indices {
                        for reply in std::mem::take(&mut reply_groups[idx]) {
                            let _ = reply.send(Err(Error::Backend(msg.clone())));
                        }
                    }
                }
            }
        }
        if any_ok {
            self.gc_retired(Instant::now()).await;
        }
    }

    async fn gc_retired(&self, now: Instant) {
        let table = if self.sequenced {
            ManifestTable::SequencedCheckpoint
        } else {
            ManifestTable::LegacyCheckpoint
        };
        gc_retired_blobs(&*self.backend, &self.opts, &self.blob_gc, table, now).await;
    }

    async fn save_one_immediate(
        &self,
        table: &str,
        token: u64,
        seq: Option<i128>,
        state_json: String,
    ) -> Result<()> {
        let (stored_json, blob_id) = store_payload_json(
            &*self.backend,
            &self.opts,
            &self.blob_table_ready,
            state_json,
        )
        .await?;
        let sql = self.checkpoint_insert_raw_sql(table, token, &stored_json, seq)?;
        self.backend.query_drop(sql).await?;
        self.blob_gc
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .record(table, token, seq, blob_id, Instant::now());
        self.gc_retired(Instant::now()).await;
        Ok(())
    }

    async fn save_single(&self, c: &Checkpoint) -> Result<()> {
        validate_key("table", &c.table)?;
        let state_json = serde_json::to_string(&c.state).map_err(backend_err)?;
        let seq = self.next_write_seq_for(c);
        // Dot-prefixed reserved metadata keys (e.g., `.dse-meta-leader-snapshot`) and
        // chunked oversized payloads flush immediately; normal table checkpoints coalesce.
        if !c.table.starts_with('.')
            && state_json.len() <= INLINE_THRESHOLD_BYTES
            && !self.coalesce_window.is_zero()
        {
            return self
                .enqueue_single(c.table.clone(), c.token, seq, state_json)
                .await;
        }
        self.save_one_immediate(&c.table, c.token, seq, state_json)
            .await
    }
}

#[async_trait]
impl StateStore for DorisStateStore {
    /// Common guarantees only: Doris MOW sequence column silently discards lower-token
    /// writes on merge (read fencing), and `save_batch` writes bounded multi-row INSERTs.
    fn guarantees(&self) -> StateStoreGuarantees {
        StateStoreGuarantees {
            reject_stale_writes: false,
            atomic_batch: false,
        }
    }

    async fn load(&self, table: &str) -> Result<Option<Checkpoint>> {
        validate_key("table", table)?;
        let sql = format!(
            "SELECT CAST(`token` AS STRING), `state` FROM `{}`.`{}` WHERE `table_name` = ?",
            self.opts.database, self.opts.checkpoint_table
        );
        let row = self
            .backend
            .exec_first_two_strings(sql, table.to_string())
            .await?;
        match row {
            Some((token_str, state_str)) => {
                let token: u64 = token_str.trim().parse().map_err(|_| Error::Overflow)?;
                let state = resolve_stored_json(&*self.backend, &self.opts, &state_str).await?;
                Ok(Some(Checkpoint {
                    table: table.to_string(),
                    token,
                    state,
                }))
            }
            None => Ok(None),
        }
    }

    async fn save_batch(&self, updates: &[Checkpoint]) -> Result<()> {
        if let [cp] = updates {
            return self.save_single(cp).await;
        }
        let report = self.save_batch_report(updates).await;
        for item in report {
            item.result?;
        }
        Ok(())
    }

    async fn save_batch_report(&self, updates: &[Checkpoint]) -> Vec<TableSaveResult> {
        if updates.is_empty() {
            return Vec::new();
        }
        if let [cp] = updates {
            return vec![TableSaveResult {
                table: cp.table.clone(),
                result: self.save_single(cp).await,
            }];
        }

        let mut outcomes: Vec<Option<Result<()>>> = (0..updates.len()).map(|_| None).collect();
        let mut by_table: BTreeMap<String, (CheckpointRow, Vec<usize>)> = BTreeMap::new();

        for (idx, c) in updates.iter().enumerate() {
            if let Err(e) = validate_key("table", &c.table) {
                outcomes[idx] = Some(Err(e));
                continue;
            }
            let state_json = match serde_json::to_string(&c.state).map_err(backend_err) {
                Ok(s) => s,
                Err(e) => {
                    outcomes[idx] = Some(Err(e));
                    continue;
                }
            };
            let seq = self.next_write_seq_for(c);
            let (stored_json, blob_id) = match store_payload_json(
                &*self.backend,
                &self.opts,
                &self.blob_table_ready,
                state_json,
            )
            .await
            {
                Ok(pair) => pair,
                Err(e) => {
                    outcomes[idx] = Some(Err(e));
                    continue;
                }
            };

            match by_table.get_mut(&c.table) {
                Some((existing, orig_indices)) => {
                    if Self::supersedes(seq, c.token, existing.seq, existing.token) {
                        existing.token = c.token;
                        existing.seq = seq;
                        existing.state_json = stored_json;
                        existing.blob_id = blob_id;
                    }
                    orig_indices.push(idx);
                }
                None => {
                    by_table.insert(
                        c.table.clone(),
                        (
                            CheckpointRow {
                                table: c.table.clone(),
                                token: c.token,
                                seq,
                                state_json: stored_json,
                                blob_id,
                            },
                            vec![idx],
                        ),
                    );
                }
            }
        }

        let mut rows = Vec::with_capacity(by_table.len());
        let mut orig_groups = Vec::with_capacity(by_table.len());
        for (_, (row, orig_indices)) in by_table {
            rows.push(row);
            orig_groups.push(orig_indices);
        }

        let statements = self.build_multi_row_inserts(&rows);
        let mut any_ok = false;
        for (sql, indices) in statements {
            match self.backend.query_drop(sql).await {
                Ok(()) => {
                    any_ok = true;
                    let now = Instant::now();
                    {
                        let mut gc = self.blob_gc.lock().unwrap_or_else(|e| e.into_inner());
                        for &idx in &indices {
                            gc.record(
                                &rows[idx].table,
                                rows[idx].token,
                                rows[idx].seq,
                                rows[idx].blob_id.clone(),
                                now,
                            );
                        }
                    }
                    for idx in indices {
                        for &orig in &orig_groups[idx] {
                            outcomes[orig] = Some(Ok(()));
                        }
                    }
                }
                Err(e) => {
                    let msg = e.to_string();
                    for idx in indices {
                        for &orig in &orig_groups[idx] {
                            outcomes[orig] = Some(Err(Error::Backend(msg.clone())));
                        }
                    }
                }
            }
        }
        if any_ok {
            self.gc_retired(Instant::now()).await;
        }

        updates
            .iter()
            .zip(outcomes)
            .map(|(c, res)| TableSaveResult {
                table: c.table.clone(),
                result: res.unwrap_or(Ok(())),
            })
            .collect()
    }
}

/// Doris-backed [`ConfigStore`] for leader-memory mode (`docs/architecture.md` section 6.1).
///
/// # Single-writer concurrency assumption
/// Apache Doris does not support row-level locks or ACID multi-table transactions.
/// Optimistic concurrency (`expected: Option<u64>`) is implemented via read-check-write
/// serialized by an internal async mutex inside this store. In production, all config
/// writes MUST be forwarded to the single active leader holding this store; followers
/// read via [`ConfigStore::get`], [`ConfigStore::get_many`], [`ConfigStore::config_version`],
/// and [`ConfigStore::watch`].
#[derive(Clone)]
pub struct DorisConfigStore {
    backend: Arc<dyn SqlBackend>,
    opts: DorisMetaOptions,
    write_lock: Arc<Mutex<()>>,
    blob_table_ready: Arc<AtomicBool>,
    blob_gc: Arc<std::sync::Mutex<BlobGc>>,
    /// Minimum global `config_version` that must be published after an entry commit whose counter
    /// bump failed; 0 when no bump is pending.
    pending_global_version: Arc<AtomicU64>,
}

impl DorisConfigStore {
    /// Ensure `dse_config`, `dse_config_meta`, and `dse_blob_chunk` tables exist in
    /// `opts.database`.
    pub async fn new(pool: Pool, opts: DorisMetaOptions) -> Result<Self> {
        let cfg_ddl = opts.config_table_ddl()?;
        let meta_ddl = opts.config_meta_table_ddl()?;
        let blob_ddl = opts.blob_chunk_table_ddl()?;
        let mut conn = pool.get_conn().await.map_err(backend_err)?;
        conn.query_drop(cfg_ddl).await.map_err(backend_err)?;
        conn.query_drop(meta_ddl).await.map_err(backend_err)?;
        conn.query_drop(blob_ddl).await.map_err(backend_err)?;
        ensure_store_row_column(&mut conn, &opts.database, &opts.config_table).await;
        ensure_store_row_column(&mut conn, &opts.database, &opts.config_meta_table).await;
        Ok(Self::build(Arc::new(PoolSqlBackend { pool }), opts, true))
    }

    /// Construct without running DDL (assumes tables already exist).
    pub fn from_existing(pool: Pool, opts: DorisMetaOptions) -> Result<Self> {
        opts.validate()?;
        Ok(Self::build(Arc::new(PoolSqlBackend { pool }), opts, false))
    }

    fn build(backend: Arc<dyn SqlBackend>, opts: DorisMetaOptions, blob_ready: bool) -> Self {
        Self {
            backend,
            opts,
            write_lock: Arc::new(Mutex::new(())),
            blob_table_ready: Arc::new(AtomicBool::new(blob_ready)),
            blob_gc: Arc::new(std::sync::Mutex::new(BlobGc::default())),
            pending_global_version: Arc::new(AtomicU64::new(0)),
        }
    }

    pub fn options(&self) -> &DorisMetaOptions {
        &self.opts
    }

    async fn get_entry(&self, key: &str) -> Result<Option<ConfigEntry>> {
        let sql = format!(
            "SELECT CAST(`version` AS STRING), `value` FROM `{}`.`{}` WHERE `config_key` = ?",
            self.opts.database, self.opts.config_table
        );
        let row = self
            .backend
            .exec_first_two_strings(sql, key.to_string())
            .await?;
        match row {
            Some((ver_str, val_str)) => {
                let version: u64 = ver_str.trim().parse().map_err(|_| Error::Overflow)?;
                let value = resolve_stored_json(&*self.backend, &self.opts, &val_str).await?;
                Ok(Some(ConfigEntry { version, value }))
            }
            None => Ok(None),
        }
    }

    async fn read_config_version(&self) -> Result<u64> {
        let sql = format!(
            "SELECT CAST(`config_version` AS STRING) FROM `{}`.`{}` WHERE `meta_key` = ?",
            self.opts.database, self.opts.config_meta_table
        );
        let row = self
            .backend
            .exec_first_string(sql, GLOBAL_META_KEY.to_string())
            .await?;
        match row {
            Some(ver_str) => ver_str.trim().parse().map_err(|_| Error::Overflow),
            None => Ok(0),
        }
    }

    async fn write_config_version(&self, version: u64) -> Result<()> {
        let insert_meta = format!(
            "INSERT INTO `{}`.`{}` (`meta_key`, `config_version`) VALUES ({}, {})",
            self.opts.database,
            self.opts.config_meta_table,
            quote_sql_string(GLOBAL_META_KEY),
            version
        );
        self.backend.query_drop(insert_meta).await
    }

    async fn reconcile_pending_version_locked(&self) -> Result<()> {
        let target = self.pending_global_version.load(Ordering::Acquire);
        if target == 0 {
            return Ok(());
        }
        let cur = self.read_config_version().await?;
        if cur < target {
            self.write_config_version(target).await?;
        }
        self.pending_global_version.store(0, Ordering::Release);
        Ok(())
    }
}

#[async_trait]
impl ConfigStore for DorisConfigStore {
    async fn get(&self, key: &str) -> Result<Option<ConfigEntry>> {
        validate_key("config key", key)?;
        if self.pending_global_version.load(Ordering::Acquire) > 0 {
            let _guard = self.write_lock.lock().await;
            let _ = self.reconcile_pending_version_locked().await;
        }
        self.get_entry(key).await
    }

    async fn get_many(&self, keys: &[String]) -> Result<Vec<Option<ConfigEntry>>> {
        if keys.is_empty() {
            return Ok(Vec::new());
        }
        for key in keys {
            validate_key("config key", key)?;
        }
        let mut unique: Vec<&str> = Vec::with_capacity(keys.len());
        let mut seen = HashSet::with_capacity(keys.len());
        for key in keys {
            if seen.insert(key.as_str()) {
                unique.push(key.as_str());
            }
        }
        let mut found: HashMap<String, ConfigEntry> = HashMap::with_capacity(unique.len());
        for chunk in unique.chunks(CONFIG_GET_MANY_MAX) {
            let bucket = select_in_bucket(chunk.len());
            let mut placeholders = String::with_capacity(bucket * 3);
            for i in 0..bucket {
                if i > 0 {
                    placeholders.push_str(", ");
                }
                placeholders.push('?');
            }
            let sql = format!(
                "SELECT `config_key`, CAST(`version` AS STRING), `value` \
                 FROM `{}`.`{}` WHERE `config_key` IN ({placeholders})",
                self.opts.database, self.opts.config_table
            );
            let pad = *chunk.last().expect("non-empty chunk");
            let mut params = Vec::with_capacity(bucket);
            for &k in chunk {
                params.push(k.to_string());
            }
            while params.len() < bucket {
                params.push(pad.to_string());
            }
            let rows = self.backend.exec_three_strings(sql, params).await?;
            for (key, ver_str, val_str) in rows {
                let version: u64 = ver_str.trim().parse().map_err(|_| Error::Overflow)?;
                let value = resolve_stored_json(&*self.backend, &self.opts, &val_str).await?;
                found.insert(key, ConfigEntry { version, value });
            }
        }
        Ok(keys.iter().map(|k| found.get(k).cloned()).collect())
    }

    async fn put(&self, key: &str, expected: Option<u64>, value: Value) -> Result<ConfigEntry> {
        validate_key("config key", key)?;
        let _guard = self.write_lock.lock().await;
        self.reconcile_pending_version_locked().await?;

        let current = self.get_entry(key).await?;
        let next_version = match (expected, current) {
            (None, None) => 1u64,
            (None, Some(_)) => return Err(Error::Conflict),
            (Some(exp), Some(cur)) if cur.version == exp => {
                exp.checked_add(1).ok_or(Error::Overflow)?
            }
            (Some(_), _) => return Err(Error::Conflict),
        };

        let cur_global = self
            .read_config_version()
            .await?
            .max(self.pending_global_version.load(Ordering::Acquire));
        let next_global = cur_global.checked_add(1).ok_or(Error::Overflow)?;
        let value_json = serde_json::to_string(&value).map_err(backend_err)?;
        let (stored_json, blob_id) = store_payload_json(
            &*self.backend,
            &self.opts,
            &self.blob_table_ready,
            value_json,
        )
        .await?;

        let insert_entry = format!(
            "INSERT INTO `{}`.`{}` (`config_key`, `version`, `value`) VALUES ({}, {}, {})",
            self.opts.database,
            self.opts.config_table,
            quote_sql_string(key),
            next_version,
            quote_sql_string(&stored_json)
        );
        self.backend.query_drop(insert_entry).await?;

        if dse_core::traits::bumps_config_version(key) {
            self.pending_global_version
                .fetch_max(next_global, Ordering::AcqRel);
            if let Err(e) = self.reconcile_pending_version_locked().await {
                return Err(Error::Backend(format!(
                    "config entry committed at version {next_version}, but bumping global \
                     config_version to {next_global} failed: {e}"
                )));
            }
        }

        self.blob_gc
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .record(key, next_version, None, blob_id, Instant::now());
        gc_retired_blobs(
            &*self.backend,
            &self.opts,
            &self.blob_gc,
            ManifestTable::Config,
            Instant::now(),
        )
        .await;

        Ok(ConfigEntry {
            version: next_version,
            value,
        })
    }

    async fn config_version(&self) -> Result<u64> {
        if self.pending_global_version.load(Ordering::Acquire) > 0 {
            let _guard = self.write_lock.lock().await;
            self.reconcile_pending_version_locked().await?;
        }
        self.read_config_version().await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn validates_identifiers_and_keys() {
        assert_eq!(validate_ident("dse_meta").unwrap(), "dse_meta");
        assert_eq!(
            validate_ident("dse_it_state_123").unwrap(),
            "dse_it_state_123"
        );
        assert!(validate_ident("").is_err());
        assert!(validate_ident("1bad").is_err());
        assert!(validate_ident("bad;drop").is_err());
        assert!(validate_ident("bad-name").is_err());

        assert!(validate_key("table", "mfg__lot_hist").is_ok());
        assert!(validate_key("table", "").is_err());
        assert!(validate_key("table", "has\0nul").is_err());
        assert!(validate_key("table", &"a".repeat(257)).is_err());
    }

    #[test]
    fn escapes_sql_string_literals_safely() {
        assert_eq!(quote_sql_string("plain"), "'plain'");
        assert_eq!(quote_sql_string("O'Brien"), "'O\\'Brien'");
        assert_eq!(quote_sql_string("a\\b\nc\rd"), "'a\\\\b\\nc\\rd'");
        assert_eq!(
            quote_sql_string(r#"{"k":"v'1","p":"c:\\dir"}"#),
            r#"'{"k":"v\'1","p":"c:\\\\dir"}'"#
        );
    }

    #[test]
    fn generates_valid_doris_mow_sequence_ddls() {
        let opts = DorisMetaOptions::default()
            .with_database("dse_it_state_abc")
            .with_replication_num(3);

        let ck = opts.checkpoint_table_ddl().unwrap();
        assert!(ck.contains("`dse_it_state_abc`.`dse_checkpoint`"));
        assert!(ck.contains("`token` LARGEINT NOT NULL"));
        assert!(ck.contains("\"enable_unique_key_merge_on_write\" = \"true\""));
        assert!(ck.contains("`write_seq` LARGEINT NOT NULL"));
        assert!(ck.contains("\"function_column.sequence_col\" = \"write_seq\""));
        assert!(ck.contains("\"replication_num\" = \"3\""));

        let cfg = opts.config_table_ddl().unwrap();
        assert!(cfg.contains("`dse_it_state_abc`.`dse_config`"));
        assert!(cfg.contains("\"function_column.sequence_col\" = \"version\""));

        let meta = opts.config_meta_table_ddl().unwrap();
        assert!(meta.contains("`dse_it_state_abc`.`dse_config_meta`"));
        assert!(meta.contains("\"function_column.sequence_col\" = \"config_version\""));
    }

    #[test]
    fn rejects_zero_replication_num() {
        let opts = DorisMetaOptions::default().with_replication_num(0);
        assert!(opts.validate().is_err());
    }

    #[test]
    fn state_store_advertises_common_guarantees_only() {
        let pool = Pool::new(mysql_async::Opts::default());
        let store = DorisStateStore::from_existing(pool, DorisMetaOptions::default()).unwrap();
        let g = store.guarantees();
        assert!(!g.reject_stale_writes);
        assert!(!g.atomic_batch);
    }

    /// Doris MOW with a sequence column keeps the row with the greatest sequence value; on a
    /// tie the later load wins.
    fn mow_apply(row: &mut Option<(i128, Value)>, seq: i128, state: Value) {
        if row.as_ref().is_none_or(|(cur, _)| seq >= *cur) {
            *row = Some((seq, state));
        }
    }

    /// A retry of an older save that lands after a newer save of the same holder (equal token)
    /// must not regress the checkpoint; a higher token still beats any sequence of a lower one.
    #[test]
    fn delayed_equal_token_write_cannot_regress_the_checkpoint() {
        let pool = Pool::new(mysql_async::Opts::default());
        let store = DorisStateStore::from_existing(pool, DorisMetaOptions::default()).unwrap();
        let c = |token, state| Checkpoint {
            table: "t".into(),
            token,
            state,
        };
        let older = store.next_write_seq_for(&c(7, json!(1))).unwrap();
        let newer = store.next_write_seq_for(&c(7, json!(2))).unwrap();
        let mut row = None;
        mow_apply(&mut row, newer, json!(2));
        mow_apply(&mut row, older, json!(1)); // the delayed first attempt
        assert_eq!(row.as_ref().unwrap().1, json!(2));

        let lower_token = store.next_write_seq_for(&c(6, json!(0))).unwrap();
        mow_apply(&mut row, lower_token, json!(0));
        assert_eq!(row.as_ref().unwrap().1, json!(2));
        let higher_token = write_seq(8, 0);
        assert!(higher_token > newer);

        assert_eq!(write_seq(u64::MAX, u64::MAX), i128::MAX);
        let sql = store
            .checkpoint_insert_sql(&c(7, json!(2)), Some(newer))
            .unwrap();
        assert!(sql.contains(&format!(", {newer}, ")), "{sql}");
    }

    #[test]
    fn doris_pool_opts_sets_bounded_pool_constraints() {
        let opts = mysql_async::Opts::from(doris_pool_opts("127.0.0.1", 9030, "root", None));
        assert_eq!(
            opts.pool_opts().constraints().max(),
            DEFAULT_META_POOL_MAX_CONNS
        );
    }

    #[test]
    fn blob_chunk_table_ddl_is_unique_key_mow() {
        let opts = DorisMetaOptions::default()
            .with_database("dse_it_state_abc")
            .with_replication_num(3);
        let ddl = opts.blob_chunk_table_ddl().unwrap();
        assert!(ddl.contains("`dse_it_state_abc`.`dse_blob_chunk`"));
        assert!(ddl.contains("UNIQUE KEY (`blob_id`, `chunk_idx`)"));
        assert!(ddl.contains("\"enable_unique_key_merge_on_write\" = \"true\""));
        assert!(ddl.contains("\"replication_num\" = \"3\""));
    }

    /// Build a multi-MiB `LeaderSnapshot`-shaped JSON containing quotes, backslashes, newlines,
    /// and multi-byte UTF-8 characters.
    fn synthetic_large_snapshot(entries: usize) -> Value {
        let work: Vec<Value> = (0..entries)
            .map(|i| {
                json!({
                    "split": {
                        "id": i,
                        "table": format!("mfg__lot_hist_{}", i % 50),
                        "payload": format!("entry-{i}-quote'and\\slash\n中文-{}", "x".repeat(220))
                    },
                    "done": i % 3 == 0,
                    "finished_at": "2026-12-22T00:00:00Z"
                })
            })
            .collect();
        json!({
            "format": 1,
            "term": 42,
            "taken_at": "2026-12-22T06:00:00Z",
            "work": work,
            "leases": [],
            "fires": [],
            "limits": {}
        })
    }

    #[test]
    fn large_leader_snapshot_round_trips_under_packet_limit() {
        let pool = Pool::new(mysql_async::Opts::default());
        let opts = DorisMetaOptions::default();
        let store = DorisStateStore::from_existing(pool, opts.clone()).unwrap();

        // ~4.5 MiB serialized JSON (> 4 MiB, well above INLINE_THRESHOLD_BYTES).
        let payload = synthetic_large_snapshot(14_000);
        let serialized = serde_json::to_string(&payload).unwrap();
        assert!(
            serialized.len() > 4 * 1024 * 1024,
            "expected > 4 MiB payload, got {} bytes",
            serialized.len()
        );

        let blob_id = new_blob_id();
        let chunks = split_utf8_chunks(&serialized, BLOB_CHUNK_BYTES);
        assert!(chunks.len() > 16);

        // Simulate writing every chunk to `dse_blob_chunk` and verify every SQL statement stays
        // far below Doris's 16 MiB (and even legacy 1 MiB) `max_allowed_packet`.
        let mut stored_chunks: Vec<(u32, String)> = Vec::with_capacity(chunks.len());
        for (idx, chunk) in chunks.iter().enumerate() {
            assert!(chunk.len() <= BLOB_CHUNK_BYTES);
            let sql = blob_chunk_insert_sql(
                &opts.database,
                &opts.blob_chunk_table,
                &blob_id,
                idx as u32,
                chunk,
            );
            assert!(
                sql.len() < 1024 * 1024,
                "chunk {idx} INSERT SQL was {} bytes (must stay < 1 MiB)",
                sql.len()
            );
            stored_chunks.push((idx as u32, (*chunk).to_string()));
        }

        let manifest = BlobManifest {
            blob_id: blob_id.clone(),
            chunks: chunks.len() as u32,
            total_bytes: serialized.len(),
        };
        let manifest_json = encode_manifest_json(&manifest).unwrap();
        let cp_sql = store
            .checkpoint_insert_raw_sql(
                ".dse-meta-leader-snapshot",
                42,
                &manifest_json,
                Some(write_seq(42, 1)),
            )
            .unwrap();
        assert!(
            cp_sql.len() < 1024,
            "manifest INSERT should be tiny, got {} bytes",
            cp_sql.len()
        );

        let parsed_manifest =
            parse_manifest(&serde_json::from_str(&manifest_json).unwrap()).unwrap();
        assert_eq!(parsed_manifest, manifest);

        let restored = reassemble_chunks(&parsed_manifest, stored_chunks).unwrap();
        assert_eq!(restored, payload);
    }

    #[test]
    fn chunked_writes_preserve_mow_fencing_and_gc_grace() {
        let mut blobs: BTreeMap<String, Vec<(u32, String)>> = BTreeMap::new();
        let mut mow_row: Option<(i128, String)> = None;

        let mut save_sim = |seq: i128, val: &Value| -> String {
            let s = serde_json::to_string(val).unwrap();
            let id = new_blob_id();
            let chunks = split_utf8_chunks(&s, BLOB_CHUNK_BYTES);
            blobs.insert(
                id.clone(),
                chunks
                    .iter()
                    .enumerate()
                    .map(|(i, c)| (i as u32, (*c).to_string()))
                    .collect(),
            );
            let m = BlobManifest {
                blob_id: id.clone(),
                chunks: chunks.len() as u32,
                total_bytes: s.len(),
            };
            let m_json = encode_manifest_json(&m).unwrap();
            if mow_row.as_ref().is_none_or(|(cur, _)| seq >= *cur) {
                mow_row = Some((seq, m_json));
            }
            id
        };

        let newer_val = synthetic_large_snapshot(9_000); // ~3 MiB
        let stale_val = synthetic_large_snapshot(9_001); // ~3 MiB, different content
        let newer_id = save_sim(write_seq(10, 200), &newer_val);
        let stale_id = save_sim(write_seq(10, 100), &stale_val); // delayed equal-token write
        let lower_tok_id = save_sim(write_seq(9, 999), &stale_val); // stale lower-token write
        assert_ne!(newer_id, stale_id);
        assert_ne!(newer_id, lower_tok_id);

        // Winning manifest must still be `newer_id` and reassemble to `newer_val`.
        let winning_json = &mow_row.as_ref().unwrap().1;
        let winning_manifest =
            parse_manifest(&serde_json::from_str(winning_json).unwrap()).unwrap();
        assert_eq!(winning_manifest.blob_id, newer_id);
        let rows = blobs.get(&winning_manifest.blob_id).unwrap().clone();
        assert_eq!(
            reassemble_chunks(&winning_manifest, rows).unwrap(),
            newer_val
        );

        // GC respects grace period before retiring superseded blobs.
        let mut gc = BlobGc::default();
        let t0 = Instant::now();
        gc.record("k", 1, Some(1), Some("b1".into()), t0);
        gc.record(
            "k",
            1,
            Some(2),
            Some("b2".into()),
            t0 + Duration::from_secs(5),
        );
        assert!(gc.drain_due(t0 + Duration::from_secs(30)).is_empty());
        let due = gc.drain_due(t0 + Duration::from_secs(66));
        assert_eq!(due.len(), 1);
        assert_eq!(due[0].id, "b1");
    }

    #[test]
    fn chunked_reassembly_fails_closed_on_missing_or_corrupt_chunks() {
        let m = BlobManifest {
            blob_id: "b-test".into(),
            chunks: 2,
            total_bytes: 10,
        };
        // Missing chunk
        assert!(reassemble_chunks(&m, vec![(0, "{\"a\":".into())]).is_err());
        // Wrong chunk index
        assert!(reassemble_chunks(&m, vec![(0, "{\"a\":".into()), (2, "1234}".into())]).is_err());
        // Wrong byte length
        assert!(reassemble_chunks(&m, vec![(0, "{\"a\":".into()), (1, "1}".into())]).is_err());
        // Valid reassembly
        assert_eq!(
            reassemble_chunks(&m, vec![(0, "{\"a\":".into()), (1, "1234}".into())]).unwrap(),
            json!({"a": 1234})
        );
        // Normal user JSON is never mistaken for a manifest.
        assert!(parse_manifest(&json!({"hw": 1})).is_none());
        assert!(
            parse_manifest(&json!({CHUNKED_BLOB_KEY: {"blob_id": "x", "chunks": 1, "total_bytes": 2}, "extra": 1}))
                .is_none()
        );
    }

    // -----------------------------------------------------------------------
    // Tier 0 counting fake + virtual-time load-safety guard tests (WP-07)
    // -----------------------------------------------------------------------

    /// Unescape a SQL single-quoted literal produced by `quote_sql_string`.
    fn unquote_sql_string(s: &str) -> String {
        let inner = s
            .strip_prefix('\'')
            .and_then(|v| v.strip_suffix('\''))
            .expect("quoted SQL literal");
        let mut out = String::with_capacity(inner.len());
        let mut chars = inner.chars();
        while let Some(ch) = chars.next() {
            if ch == '\\' {
                match chars.next().expect("escape char") {
                    '\\' => out.push('\\'),
                    '\'' => out.push('\''),
                    'n' => out.push('\n'),
                    'r' => out.push('\r'),
                    '0' => out.push('\0'),
                    'Z' => out.push('\x1a'),
                    other => out.push(other),
                }
            } else {
                out.push(ch);
            }
        }
        out
    }

    /// Parse comma-separated SQL tuples `(...), (...)` from the `VALUES` tail of an `INSERT`.
    fn parse_values_tuples(values_sql: &str) -> Vec<Vec<String>> {
        let mut tuples = Vec::new();
        let bytes = values_sql.as_bytes();
        let mut i = 0;
        while i < bytes.len() {
            while i < bytes.len() && bytes[i] != b'(' {
                i += 1;
            }
            if i >= bytes.len() {
                break;
            }
            i += 1; // skip '('
            let mut fields = Vec::new();
            let mut cur: Vec<u8> = Vec::new();
            let mut in_str = false;
            while i < bytes.len() {
                let b = bytes[i];
                if in_str {
                    cur.push(b);
                    if b == b'\\' && i + 1 < bytes.len() {
                        i += 1;
                        cur.push(bytes[i]);
                    } else if b == b'\'' {
                        in_str = false;
                    }
                    i += 1;
                } else if b == b'\'' {
                    in_str = true;
                    cur.push(b'\'');
                    i += 1;
                } else if b == b',' {
                    let s = String::from_utf8(std::mem::take(&mut cur)).expect("valid utf-8");
                    fields.push(s.trim().to_string());
                    i += 1;
                } else if b == b')' {
                    let s = String::from_utf8(std::mem::take(&mut cur)).expect("valid utf-8");
                    fields.push(s.trim().to_string());
                    tuples.push(fields);
                    i += 1;
                    break;
                } else {
                    cur.push(b);
                    i += 1;
                }
            }
        }
        tuples
    }

    #[derive(Default)]
    struct FakeDorisState {
        checkpoints: HashMap<String, (u64, i128, String)>,
        blobs: HashMap<String, BTreeMap<u32, String>>,
        configs: HashMap<String, (u64, String)>,
        config_version: u64,
        checkpoint_inserts: usize,
        blob_inserts: usize,
        get_many_queries: usize,
        get_many_sqls: HashSet<String>,
        prepared_point_lookups: usize,
        max_sql_bytes: usize,
        max_checkpoint_rows: usize,
        max_allowed_packet: usize,
        fail_config_meta_inserts: bool,
    }

    struct FakeSqlBackend {
        state: std::sync::Mutex<FakeDorisState>,
    }

    impl FakeSqlBackend {
        fn new(max_allowed_packet: usize) -> Arc<Self> {
            Arc::new(Self {
                state: std::sync::Mutex::new(FakeDorisState {
                    max_allowed_packet,
                    ..Default::default()
                }),
            })
        }

        fn snapshot(&self) -> (usize, usize, usize, usize, usize) {
            let s = self.state.lock().unwrap();
            (
                s.checkpoint_inserts,
                s.blob_inserts,
                s.get_many_queries,
                s.prepared_point_lookups,
                s.max_sql_bytes,
            )
        }
    }

    #[async_trait]
    impl SqlBackend for FakeSqlBackend {
        async fn query_drop(&self, sql: String) -> Result<()> {
            let mut s = self.state.lock().unwrap();
            s.max_sql_bytes = s.max_sql_bytes.max(sql.len());
            if sql.len() > s.max_allowed_packet {
                return Err(Error::Backend(format!(
                    "SQL packet {} bytes exceeds max_allowed_packet {}",
                    sql.len(),
                    s.max_allowed_packet
                )));
            }
            if sql.starts_with("CREATE TABLE") || sql.starts_with("DELETE FROM") {
                return Ok(());
            }
            let values_idx = sql.find(" VALUES ").expect("INSERT VALUES");
            let values_part = &sql[values_idx + " VALUES ".len()..];
            if sql.contains("`dse_checkpoint`") {
                s.checkpoint_inserts += 1;
                let tuples = parse_values_tuples(values_part);
                s.max_checkpoint_rows = s.max_checkpoint_rows.max(tuples.len());
                for tuple in tuples {
                    let table = unquote_sql_string(&tuple[0]);
                    let token: u64 = tuple[1].parse().unwrap();
                    let seq: i128 = tuple[2].parse().unwrap();
                    let state = unquote_sql_string(&tuple[3]);
                    let replace = s
                        .checkpoints
                        .get(&table)
                        .is_none_or(|(_, cur_seq, _)| seq >= *cur_seq);
                    if replace {
                        s.checkpoints.insert(table, (token, seq, state));
                    }
                }
            } else if sql.contains("`dse_blob_chunk`") {
                s.blob_inserts += 1;
                for tuple in parse_values_tuples(values_part) {
                    let blob_id = unquote_sql_string(&tuple[0]);
                    let idx: u32 = tuple[1].parse().unwrap();
                    let data = unquote_sql_string(&tuple[2]);
                    s.blobs.entry(blob_id).or_default().insert(idx, data);
                }
            } else if sql.contains("`dse_config_meta`") {
                if s.fail_config_meta_inserts {
                    return Err(Error::Backend("injected dse_config_meta failure".into()));
                }
                for tuple in parse_values_tuples(values_part) {
                    let ver: u64 = tuple[1].parse().unwrap();
                    if ver >= s.config_version {
                        s.config_version = ver;
                    }
                }
            } else if sql.contains("`dse_config`") {
                for tuple in parse_values_tuples(values_part) {
                    let key = unquote_sql_string(&tuple[0]);
                    let ver: u64 = tuple[1].parse().unwrap();
                    let val = unquote_sql_string(&tuple[2]);
                    let replace = s
                        .configs
                        .get(&key)
                        .is_none_or(|(cur_ver, _)| ver >= *cur_ver);
                    if replace {
                        s.configs.insert(key, (ver, val));
                    }
                }
            }
            Ok(())
        }

        async fn delete_blob(&self, _opts: &DorisMetaOptions, blob_id: &str) -> Result<()> {
            self.state.lock().unwrap().blobs.remove(blob_id);
            Ok(())
        }

        async fn exec_first_two_strings(
            &self,
            sql: String,
            param: String,
        ) -> Result<Option<(String, String)>> {
            assert!(sql.contains("= ?"), "expected prepared placeholder: {sql}");
            let mut s = self.state.lock().unwrap();
            s.prepared_point_lookups += 1;
            s.max_sql_bytes = s.max_sql_bytes.max(sql.len());
            if sql.contains("`dse_checkpoint`") {
                Ok(s.checkpoints.get(&param).map(|(tok, seq, st)| {
                    let order = if sql.contains("CAST(`write_seq`") {
                        seq.to_string()
                    } else {
                        tok.to_string()
                    };
                    (order, st.clone())
                }))
            } else {
                Ok(s.configs
                    .get(&param)
                    .map(|(ver, val)| (ver.to_string(), val.clone())))
            }
        }

        async fn exec_first_string(&self, sql: String, _param: String) -> Result<Option<String>> {
            assert!(sql.contains("= ?"), "expected prepared placeholder: {sql}");
            let mut s = self.state.lock().unwrap();
            s.prepared_point_lookups += 1;
            s.max_sql_bytes = s.max_sql_bytes.max(sql.len());
            Ok(Some(s.config_version.to_string()))
        }

        async fn exec_blob_chunks(
            &self,
            sql: String,
            blob_id: String,
        ) -> Result<Vec<(u32, String)>> {
            assert!(sql.contains("= ?"), "expected prepared placeholder: {sql}");
            let mut s = self.state.lock().unwrap();
            s.prepared_point_lookups += 1;
            Ok(s.blobs
                .get(&blob_id)
                .map(|m| m.iter().map(|(&k, v)| (k, v.clone())).collect())
                .unwrap_or_default())
        }

        async fn exec_three_strings(
            &self,
            sql: String,
            params: Vec<String>,
        ) -> Result<Vec<(String, String, String)>> {
            let in_idx = sql.find(" IN (").expect("IN clause");
            let list = &sql[in_idx + " IN (".len()..sql.len() - 1];
            let placeholders: Vec<&str> = list.split(", ").collect();
            assert!(
                placeholders.iter().all(|&p| p == "?"),
                "get_many must use bind placeholders only, got: {sql}"
            );
            assert!(
                CONFIG_GET_MANY_BUCKETS.contains(&placeholders.len()),
                "unexpected IN bucket size {}",
                placeholders.len()
            );
            assert_eq!(
                placeholders.len(),
                params.len(),
                "bind param count must match placeholder count"
            );
            let mut s = self.state.lock().unwrap();
            s.get_many_queries += 1;
            s.get_many_sqls.insert(sql.clone());
            s.max_sql_bytes = s.max_sql_bytes.max(sql.len());
            let mut seen = HashSet::new();
            let mut out = Vec::new();
            for key in params {
                if seen.insert(key.clone())
                    && let Some((ver, val)) = s.configs.get(&key)
                {
                    out.push((key, ver.to_string(), val.clone()));
                }
            }
            Ok(out)
        }
    }

    #[tokio::test(start_paused = true)]
    async fn stale_checkpoint_writes_cannot_gc_the_winning_blob() {
        for delayed in [json!("inline"), json!("x".repeat(INLINE_THRESHOLD_BYTES))] {
            let backend = FakeSqlBackend::new(16 * 1024 * 1024);
            let store =
                DorisStateStore::build(backend.clone(), DorisMetaOptions::default(), true, true);
            let winner = json!("a".repeat(INLINE_THRESHOLD_BYTES));
            store
                .save_one_immediate("orders", 10, Some(write_seq(10, 200)), winner.to_string())
                .await
                .unwrap();
            store
                .save_one_immediate("orders", 10, Some(write_seq(10, 100)), delayed.to_string())
                .await
                .unwrap();

            store
                .enqueue_single("orders".into(), 10, Some(write_seq(10, 100)), "null".into())
                .await
                .unwrap();
            store
                .save_batch(&[
                    Checkpoint {
                        table: "orders".into(),
                        token: 9,
                        state: json!(null),
                    },
                    Checkpoint {
                        table: "other".into(),
                        token: 9,
                        state: json!(null),
                    },
                ])
                .await
                .unwrap();

            let winner_id = {
                let state = backend.state.lock().unwrap();
                let payload = serde_json::from_str(&state.checkpoints["orders"].2).unwrap();
                parse_manifest(&payload).unwrap().blob_id
            };
            let after_grace = Instant::now() + BLOB_GC_GRACE;
            {
                let gc = store.blob_gc.lock().unwrap();
                assert_eq!(
                    gc.latest_by_key["orders"].1.as_deref(),
                    Some(winner_id.as_str())
                );
                assert!(gc.retired.iter().all(|blob| blob.id != winner_id));
            }
            let committed = backend
                .state
                .lock()
                .unwrap()
                .checkpoints
                .remove("orders")
                .unwrap();
            // The higher sequence can be committed but still invisible to a point read.
            store.gc_retired(after_grace).await;
            {
                let mut state = backend.state.lock().unwrap();
                assert!(state.blobs.contains_key(&winner_id));
                if delayed.to_string().len() > INLINE_THRESHOLD_BYTES {
                    assert_eq!(state.blobs.len(), 2);
                }
                state.checkpoints.insert("orders".into(), committed);
            }
            store.gc_retired(after_grace + BLOB_GC_GRACE).await;
            store.gc_retired(after_grace + 2 * BLOB_GC_GRACE).await;
            {
                let state = backend.state.lock().unwrap();
                assert_eq!(state.blobs.len(), 1);
                assert!(state.blobs.contains_key(&winner_id));
            }
            // Inject a candidate that still has a committed reference, even though its
            // recorded order would otherwise allow deletion.
            store
                .blob_gc
                .lock()
                .unwrap()
                .retired
                .push_back(RetiredBlob {
                    key: "orders".into(),
                    id: winner_id,
                    order: write_seq(10, 100),
                    check_at: after_grace,
                    superseded: true,
                });
            store.gc_retired(after_grace).await;
            assert_eq!(store.load("orders").await.unwrap().unwrap().state, winner);
        }
    }

    #[test]
    fn blob_gc_bounds_each_retirement_batch() {
        let mut gc = BlobGc::default();
        let now = Instant::now();
        for id in 0..65 {
            gc.retired.push_back(RetiredBlob {
                key: "orders".into(),
                id: id.to_string(),
                order: 0,
                check_at: now + BLOB_GC_GRACE,
                superseded: false,
            });
        }
        assert_eq!(gc.drain_due(now + BLOB_GC_GRACE).len(), 64);
        assert_eq!(gc.drain_due(now + BLOB_GC_GRACE).len(), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn doris_checkpoint_batching_bounds_inserts_and_packet_size() {
        let backend = FakeSqlBackend::new(16 * 1024 * 1024);
        let store =
            DorisStateStore::build(backend.clone(), DorisMetaOptions::default(), true, true);

        // 3,000 checkpoint saves across 60 tables over 10s of virtual time (50 waves × 60 tables).
        for wave in 0..50u64 {
            let mut join = tokio::task::JoinSet::new();
            for t in 0..60u64 {
                let s = store.clone();
                join.spawn(async move {
                    s.save_batch(&[Checkpoint {
                        table: format!("mfg__table_{t:03}"),
                        token: 10,
                        state: json!({"hw": wave * 100 + t, "holes": []}),
                    }])
                    .await
                    .unwrap();
                });
            }
            // Let all 60 saves enqueue in the same 200ms coalesce window, then advance time.
            tokio::task::yield_now().await;
            tokio::time::advance(DEFAULT_COALESCE_WINDOW).await;
            while let Some(res) = join.join_next().await {
                res.unwrap();
            }
        }

        let (cp_inserts, _, _, _, max_sql) = backend.snapshot();
        assert!(
            cp_inserts <= 60,
            "3,000 saves over 10s must coalesce to <= 60 INSERTs, got {cp_inserts}"
        );
        assert!(
            max_sql <= MAX_CHECKPOINT_INSERT_BYTES,
            "max SQL packet {max_sql} exceeded {MAX_CHECKPOINT_INSERT_BYTES}"
        );
        assert!(
            backend.state.lock().unwrap().max_checkpoint_rows <= MAX_CHECKPOINT_INSERT_ROWS,
            "multi-row INSERT exceeded MAX_CHECKPOINT_INSERT_ROWS"
        );

        // A 150-table batch splits at MAX_CHECKPOINT_INSERT_ROWS (64) -> 3 statements.
        let many: Vec<Checkpoint> = (0..150u64)
            .map(|i| Checkpoint {
                table: format!("batch_cap_{i:03}"),
                token: 1,
                state: json!({"i": i}),
            })
            .collect();
        let before_cap_inserts = backend.snapshot().0;
        store.save_batch(&many).await.unwrap();
        assert_eq!(
            backend.snapshot().0 - before_cap_inserts,
            150usize.div_ceil(MAX_CHECKPOINT_INSERT_ROWS)
        );
        assert!(backend.state.lock().unwrap().max_checkpoint_rows <= MAX_CHECKPOINT_INSERT_ROWS);

        // Verify final values readable via prepared `load` and MOW fencing still holds.
        let loaded = store.load("mfg__table_059").await.unwrap().unwrap();
        assert_eq!(loaded.token, 10);
        assert_eq!(loaded.state["hw"], json!(49 * 100 + 59));

        // Stale lower-token write coalesced with a newer write must not regress state.
        let cp_new = [Checkpoint {
            table: "mfg__table_000".into(),
            token: 11,
            state: json!({"hw": 999_999}),
        }];
        let cp_stale = [Checkpoint {
            table: "mfg__table_000".into(),
            token: 9,
            state: json!({"hw": 1}),
        }];
        let (r1, r2) = tokio::join!(store.save_batch(&cp_new), store.save_batch(&cp_stale));
        r1.unwrap();
        r2.unwrap();
        let after_fence = store.load("mfg__table_000").await.unwrap().unwrap();
        assert_eq!(after_fence.token, 11);
        assert_eq!(after_fence.state["hw"], json!(999_999));

        // 20 MiB `.dse-meta-leader-snapshot` routes through `dse_blob_chunk` immediately (no
        // coalesce delay) with every SQL statement staying <= 256 KiB.
        let big_payload = json!({
            "format": 1,
            "term": 77,
            "blob": "A".repeat(20 * 1024 * 1024),
        });
        let t0 = tokio::time::Instant::now();
        store
            .save_batch(&[Checkpoint {
                table: ".dse-meta-leader-snapshot".into(),
                token: 77,
                state: big_payload.clone(),
            }])
            .await
            .unwrap();
        assert_eq!(
            t0.elapsed(),
            Duration::ZERO,
            "leader snapshot must flush immediately without waiting for coalesce window"
        );
        let (_, blob_inserts, _, _, max_sql_after_big) = backend.snapshot();
        assert!(blob_inserts > 100, "20 MiB payload must be chunked");
        assert!(
            max_sql_after_big <= MAX_CHECKPOINT_INSERT_BYTES,
            "20 MiB snapshot SQL packet {max_sql_after_big} exceeded {MAX_CHECKPOINT_INSERT_BYTES}"
        );
        let restored = store
            .load(".dse-meta-leader-snapshot")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(restored.token, 77);
        assert_eq!(restored.state, big_payload);
        assert!(backend.snapshot().3 >= 4);

        // Multi-row save_batch_report isolates invalid keys while batching valid ones.
        let report = store
            .save_batch_report(&[
                Checkpoint {
                    table: "ok_a".into(),
                    token: 1,
                    state: json!(1),
                },
                Checkpoint {
                    table: String::new(),
                    token: 1,
                    state: json!(2),
                },
                Checkpoint {
                    table: "ok_b".into(),
                    token: 1,
                    state: json!(3),
                },
            ])
            .await;
        assert_eq!(report.len(), 3);
        assert!(report[0].result.is_ok());
        assert!(matches!(report[1].result, Err(Error::InvalidInput(_))));
        assert!(report[2].result.is_ok());
    }

    #[tokio::test]
    async fn config_get_many_batches_3000_keys_and_uses_prepared_point_lookups() {
        let backend = FakeSqlBackend::new(16 * 1024 * 1024);
        let store = DorisConfigStore::build(backend.clone(), DorisMetaOptions::default(), true);

        // Seed 3,000 table configs directly into the fake store (including one >64 KiB chunked entry).
        let mut keys = Vec::with_capacity(3_000);
        {
            let mut s = backend.state.lock().unwrap();
            for i in 0..2_999usize {
                let k = format!("sync_table:t_{i:04}");
                s.configs
                    .insert(k.clone(), (1, format!(r#"{{"table":"t_{i:04}"}}"#)));
                keys.push(k);
            }
        }
        let large_key = "sync_table:t_2999".to_string();
        let large_val = json!({"table": "t_2999", "extra": "Z".repeat(90 * 1024)});
        store
            .put(&large_key, None, large_val.clone())
            .await
            .unwrap();
        keys.push(large_key.clone());

        let before_get_many_prepared = backend.snapshot().3;
        let loaded = store.get_many(&keys).await.unwrap();
        assert_eq!(loaded.len(), 3_000);
        assert_eq!(
            loaded[0].as_ref().unwrap().value,
            json!({"table": "t_0000"})
        );
        assert_eq!(loaded[2_999].as_ref().unwrap().value, large_val);

        let (_, _, get_many_queries, after_get_many_prepared, max_sql) = backend.snapshot();
        let expected_batches = 3_000usize.div_ceil(*CONFIG_GET_MANY_BUCKETS.last().unwrap());
        assert!(
            (1..=expected_batches).contains(&get_many_queries),
            "3,000 config reloads must take 1..={expected_batches} batched IN queries, got {get_many_queries}"
        );
        // Only the single >64 KiB chunked entry should issue an extra blob chunk lookup (no N+1).
        assert_eq!(
            after_get_many_prepared - before_get_many_prepared,
            1,
            "get_many must not fall back to N+1 point lookups"
        );
        assert!(max_sql <= MAX_CHECKPOINT_INSERT_BYTES);

        // Many calls of varying sizes must only ever emit the fixed bucket SQL texts (binds only).
        for size in [1usize, 2, 5, 16, 17, 40, 64, 65, 100, 256, 257, 300, 500] {
            let got = store.get_many(&keys[..size]).await.unwrap();
            assert_eq!(got.len(), size);
            assert!(got.iter().all(Option::is_some));
        }
        let distinct_sqls = backend.state.lock().unwrap().get_many_sqls.len();
        assert!(
            distinct_sqls <= CONFIG_GET_MANY_BUCKETS.len(),
            "expected at most {} distinct get_many SQL texts, got {distinct_sqls}",
            CONFIG_GET_MANY_BUCKETS.len()
        );

        // Order, duplicates, and missing keys are preserved.
        let mixed = store
            .get_many(&[
                "sync_table:t_0001".into(),
                "sync_table:missing".into(),
                "sync_table:t_0001".into(),
            ])
            .await
            .unwrap();
        assert_eq!(mixed.len(), 3);
        assert_eq!(mixed[0], mixed[2]);
        assert!(mixed[1].is_none());

        // Single-key `get` and `config_version` use prepared `exec_first`.
        let before = backend.snapshot().3;
        assert!(store.get("sync_table:t_0000").await.unwrap().is_some());
        assert_eq!(store.config_version().await.unwrap(), 1);
        let after = backend.snapshot().3;
        assert_eq!(after - before, 2);
    }

    #[test]
    fn point_lookup_ddls_enable_store_row_column() {
        let opts = DorisMetaOptions::default();
        assert!(
            opts.checkpoint_table_ddl()
                .unwrap()
                .contains("\"store_row_column\" = \"true\"")
        );
        assert!(
            opts.config_table_ddl()
                .unwrap()
                .contains("\"store_row_column\" = \"true\"")
        );
        assert!(
            opts.config_meta_table_ddl()
                .unwrap()
                .contains("\"store_row_column\" = \"true\"")
        );
        // Chunked blob table is range-scanned by blob_id, not single-PK point-looked-up.
        assert!(
            !opts
                .blob_chunk_table_ddl()
                .unwrap()
                .contains("store_row_column")
        );

        let console_ddls = crate::console::console_table_ddls(&opts).unwrap();
        assert_eq!(console_ddls.len(), 4);
        // audit is append+scan; approval, session, api_token are point-looked-up.
        assert!(!console_ddls[0].contains("store_row_column"));
        for ddl in &console_ddls[1..] {
            assert!(
                ddl.contains("\"store_row_column\" = \"true\""),
                "expected store_row_column=true in console DDL: {ddl}"
            );
        }
    }

    #[tokio::test]
    async fn checkpoint_save_statement_count_budget_for_300_tables() {
        let backend = FakeSqlBackend::new(16 * 1024 * 1024);
        let opts = DorisMetaOptions::default();
        let store = DorisStateStore::build(Arc::clone(&backend) as _, opts, true, true);

        let batch: Vec<Checkpoint> = (0..300)
            .map(|i| Checkpoint {
                table: format!("mfg__tbl_{i:03}"),
                token: 1,
                state: json!({"hw": i * 100}),
            })
            .collect();
        store.save_batch(&batch).await.unwrap();

        let (inserts, _total_rows, _get_many, _prepared, max_sql_bytes) = backend.snapshot();
        let expected_max = 300usize.div_ceil(MAX_CHECKPOINT_INSERT_ROWS); // ceil(300 / 64) = 5
        assert!(
            inserts <= expected_max,
            "300 checkpoint saves must fit in <= {expected_max} batched INSERTs, got {inserts}"
        );
        assert!(
            max_sql_bytes <= MAX_CHECKPOINT_INSERT_BYTES,
            "INSERT size {max_sql_bytes} exceeded budget {MAX_CHECKPOINT_INSERT_BYTES}"
        );
    }

    #[tokio::test]
    async fn state_store_and_config_store_over_4mib_round_trip() {
        let backend = FakeSqlBackend::new(16 * 1024 * 1024);
        let opts = DorisMetaOptions::default();
        let state_store =
            DorisStateStore::build(Arc::clone(&backend) as _, opts.clone(), true, true);
        let config_store = DorisConfigStore::build(Arc::clone(&backend) as _, opts, true);

        let big_snapshot = synthetic_large_snapshot(14_000);
        let serialized_len = serde_json::to_string(&big_snapshot).unwrap().len();
        assert!(
            serialized_len > 4 * 1024 * 1024,
            "expected > 4 MiB payload, got {serialized_len} bytes"
        );
        let expected_chunks = serialized_len.div_ceil(BLOB_CHUNK_BYTES);
        assert!(expected_chunks > 30);

        // StateStore: >4 MiB chunked save, stale MOW write rejected, exact reassembly on load.
        let cp = Checkpoint {
            table: ".dse-meta-leader-snapshot".into(),
            token: 7,
            state: big_snapshot.clone(),
        };
        state_store
            .save_batch(std::slice::from_ref(&cp))
            .await
            .expect("save >4 MiB checkpoint");
        let (_, blob_inserts_after_state, _, _, max_sql_after_state) = backend.snapshot();
        assert!(
            blob_inserts_after_state >= expected_chunks,
            "expected >= {expected_chunks} blob chunk INSERTs, got {blob_inserts_after_state}"
        );
        assert!(
            max_sql_after_state <= MAX_CHECKPOINT_INSERT_BYTES,
            "SQL packet {max_sql_after_state} exceeded {MAX_CHECKPOINT_INSERT_BYTES}"
        );

        let stale = Checkpoint {
            table: ".dse-meta-leader-snapshot".into(),
            token: 6,
            state: json!({"term": 6}),
        };
        state_store
            .save_batch(&[stale])
            .await
            .expect("stale save acknowledged by MOW");
        assert_eq!(
            state_store.load(".dse-meta-leader-snapshot").await.unwrap(),
            Some(cp)
        );

        // ConfigStore: >4 MiB chunked put, CAS conflict, exact reassembly on get,
        // and CAS transition back to an inline value.
        let v1 = config_store
            .put("large:snapshot", None, big_snapshot.clone())
            .await
            .expect("put >4 MiB config value");
        assert_eq!(v1.version, 1);
        let (_, blob_inserts_after_config, _, _, max_sql_after_config) = backend.snapshot();
        assert!(
            blob_inserts_after_config >= blob_inserts_after_state + expected_chunks,
            "config put must also write >= {expected_chunks} blob chunks"
        );
        assert!(
            max_sql_after_config <= MAX_CHECKPOINT_INSERT_BYTES,
            "SQL packet {max_sql_after_config} exceeded {MAX_CHECKPOINT_INSERT_BYTES}"
        );
        assert!(matches!(
            config_store.put("large:snapshot", None, json!(1)).await,
            Err(Error::Conflict)
        ));
        let loaded = config_store
            .get("large:snapshot")
            .await
            .unwrap()
            .expect("large config present");
        assert_eq!(loaded.version, 1);
        assert_eq!(loaded.value, big_snapshot);

        let v2 = config_store
            .put("large:snapshot", Some(1), json!({"compact": true}))
            .await
            .expect("cas update to inline value");
        assert_eq!(v2.version, 2);
        assert_eq!(
            config_store
                .get("large:snapshot")
                .await
                .unwrap()
                .unwrap()
                .value,
            json!({"compact": true})
        );
    }

    /// Audit #5 H1: If a Doris config entry commits and the `dse_config_meta` counter bump fails,
    /// `put` returns a clear error and subsequent `config_version()` or `put()` reconciles and
    /// advances the global counter so watchers cannot stay permanently stale.
    #[tokio::test]
    async fn doris_config_version_reconciles_after_counter_bump_failure() {
        let backend = FakeSqlBackend::new(16 * 1024 * 1024);
        let store = DorisConfigStore::build(backend.clone(), DorisMetaOptions::default(), true);
        assert_eq!(store.config_version().await.unwrap(), 0);

        backend.state.lock().unwrap().fail_config_meta_inserts = true;
        let err = store
            .put("app:cfg", None, json!({"v": 1}))
            .await
            .unwrap_err();
        assert!(
            matches!(err, Error::Backend(ref m) if m.contains("config_version")),
            "expected clear config_version bump error, got {err:?}"
        );
        // Entry was committed even though the global counter bump failed.
        assert_eq!(store.get("app:cfg").await.unwrap().unwrap().version, 1);

        // Once Doris recovers, the next `config_version()` poll reconciles and advances it.
        backend.state.lock().unwrap().fail_config_meta_inserts = false;
        assert_eq!(store.config_version().await.unwrap(), 1);
        assert_eq!(store.pending_global_version.load(Ordering::Acquire), 0);

        // Repeat and verify a retry `put` (which hits Conflict) also reconciles the counter.
        backend.state.lock().unwrap().fail_config_meta_inserts = true;
        assert!(
            store
                .put("app:cfg", Some(1), json!({"v": 2}))
                .await
                .is_err()
        );
        backend.state.lock().unwrap().fail_config_meta_inserts = false;
        assert!(matches!(
            store.put("app:cfg", Some(1), json!({"v": 2})).await,
            Err(Error::Conflict)
        ));
        assert_eq!(store.config_version().await.unwrap(), 2);
    }
}
