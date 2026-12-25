//! Buffered Content-Length Stream Load and SQL access.
pub mod apply;
pub mod ddl;
pub mod log_sink;
pub mod raw_writer;
pub mod rename;
pub mod sql;
pub mod swap;
use async_trait::async_trait;
use dse_core::{
    Error, RecordBatch, Result,
    batching::{Aimd, OomAction},
    traits::{Encoder, EncoderCapabilities},
};
use mysql_async::{OptsBuilder, Pool, PoolConstraints, PoolOpts, Row, prelude::Queryable};
use serde_json::Value;
use std::{
    collections::BTreeMap,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};
use tokio::sync::{Mutex, OwnedRwLockWriteGuard, RwLock};
fn err(e: impl std::fmt::Display) -> Error {
    Error::Backend(e.to_string())
}
/// Cancel a legacy/in-flight chunked upload by corrupting the chunk framing
/// before closing. Normal buffered loads use Content-Length and never call this.
/// A caller must separately abort a known precommitted transaction via 2PC.
pub async fn abort_chunked_upload(mut stream: tokio::net::TcpStream) -> Result<()> {
    use tokio::io::AsyncWriteExt;
    tokio::time::timeout(Duration::from_millis(500), async {
        stream.write_all(b"Z\r\n").await?;
        stream.shutdown().await
    })
    .await
    .map_err(err)?
    .map_err(err)
}
#[derive(Clone, Copy, Debug)]
pub enum Format {
    Csv,
    CsvZstd,
    JsonLines,
}
pub struct DorisEncoder(pub Format);
#[async_trait]
impl Encoder for DorisEncoder {
    fn capabilities(&self) -> EncoderCapabilities {
        EncoderCapabilities {
            format: match self.0 {
                Format::JsonLines => "json",
                _ => "csv",
            }
            .into(),
            compression: matches!(self.0, Format::CsvZstd).then(|| "zstd".into()),
        }
    }
    async fn encode(&self, batch: RecordBatch) -> Result<Vec<u8>> {
        let mut writer = arrow::json::LineDelimitedWriter::new(Vec::new());
        writer.write(&batch).map_err(err)?;
        writer.finish().map_err(err)?;
        let json = writer.into_inner();
        if matches!(self.0, Format::JsonLines) {
            return Ok(json);
        }
        let mut csv = String::new();
        for line in json.split(|b| *b == b'\n').filter(|l| !l.is_empty()) {
            let row: Value = serde_json::from_slice(line).map_err(err)?;
            for (i, field) in batch.schema().fields().iter().enumerate() {
                if i > 0 {
                    csv.push(',');
                }
                match &row[field.name()] {
                    Value::Null => csv.push_str("\\N"),
                    value => {
                        let text = match value {
                            Value::String(s) => s.clone(),
                            v => v.to_string(),
                        };
                        csv.push('"');
                        for c in text.chars() {
                            if c == '"' || c == '\\' {
                                csv.push('\\');
                            }
                            csv.push(c);
                        }
                        csv.push('"');
                    }
                }
            }
            csv.push('\n');
        }
        if matches!(self.0, Format::CsvZstd) {
            zstd::encode_all(csv.as_bytes(), 1).map_err(err)
        } else {
            Ok(csv.into_bytes())
        }
    }
}
/// Sync group commit cannot be combined with two-phase commit. Async is absent.
#[derive(Clone, Copy, Debug)]
pub enum LoadMode {
    Off,
    TwoPhase,
    Sync,
}
#[derive(Debug)]
pub struct LoadResult {
    pub label: String,
    pub transaction: Option<u64>,
    pub response: Value,
}
/// Default worker-wide in-flight Stream Load JSON body byte budget (384 MiB).
pub const DEFAULT_STREAM_LOAD_BYTE_BUDGET: usize = 384 * 1024 * 1024;

/// Most rows in one Stream Load body (GA-L2). Larger raw batches (a whole BatchIncr, Full or
/// Replay split) and larger log batches are sent as several loads of at most this many rows.
pub const MAX_STREAM_LOAD_ROWS: usize = 200_000;
/// Most estimated JSON bytes in one Stream Load body (GA-L2), well under the worker byte
/// budget so several tables can load at once.
pub const MAX_STREAM_LOAD_BYTES: usize = 128 * 1024 * 1024;

#[cfg(test)]
#[derive(Default)]
pub(crate) struct EncodeTracker {
    pub active_bodies: AtomicUsize,
    pub peak_bodies: AtomicUsize,
    pub active_bytes: AtomicUsize,
    pub peak_bytes: AtomicUsize,
}

#[cfg(test)]
pub(crate) struct EncodeTrackGuard {
    tracker: Arc<EncodeTracker>,
    bytes: usize,
}

#[cfg(test)]
impl EncodeTracker {
    pub(crate) fn record_body(self: &Arc<Self>, bytes: usize) -> EncodeTrackGuard {
        let bodies = self.active_bodies.fetch_add(1, Ordering::SeqCst) + 1;
        self.peak_bodies.fetch_max(bodies, Ordering::SeqCst);
        let total = self.active_bytes.fetch_add(bytes, Ordering::SeqCst) + bytes;
        self.peak_bytes.fetch_max(total, Ordering::SeqCst);
        EncodeTrackGuard {
            tracker: Arc::clone(self),
            bytes,
        }
    }
}

#[cfg(test)]
impl Drop for EncodeTrackGuard {
    fn drop(&mut self) {
        self.tracker.active_bodies.fetch_sub(1, Ordering::SeqCst);
        self.tracker
            .active_bytes
            .fetch_sub(self.bytes, Ordering::SeqCst);
    }
}

const MAX_RECENT_BATCH_ROWS: usize = 4_096;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum BatchRowState {
    /// First attempt in progress (no prior attempt for this `(table, batch_id)`).
    InFlight,
    /// First and only attempt succeeded cleanly with `rows` committed.
    Exact(u64),
    /// A prior attempt failed/timed out or a second attempt ran for this `(table, batch_id)`;
    /// `apply_log_to_raw` MUST fall back to `SELECT COUNT(*)`.
    Ambiguous,
}

/// Bounded FIFO cache of `(table, batch_id)` write outcomes populated by `DorisLogSink::write_log`
/// and read by `DorisRawApplier::apply_log_to_raw`.
///
/// Only a clean first-attempt write with no prior failed or duplicate attempt for the same
/// `(table, batch_id)` is recorded as `Exact(rows)`. Any retry or failed attempt poisons the
/// entry to `Ambiguous` so `apply_log_to_raw` falls back to `SELECT COUNT(*)` and never
/// under-reserves snowflake `write_id` space. In-memory only (never persisted across restarts).
#[derive(Default)]
struct RecentBatchRows {
    map: std::collections::HashMap<(String, u64), BatchRowState>,
    order: std::collections::VecDeque<(String, u64)>,
}

impl RecentBatchRows {
    fn touch(&mut self, key: (String, u64), state: BatchRowState) {
        if self.map.insert(key.clone(), state).is_none() {
            self.order.push_back(key);
            while self.order.len() > MAX_RECENT_BATCH_ROWS {
                if let Some(old) = self.order.pop_front() {
                    self.map.remove(&old);
                }
            }
        }
    }

    /// Record the start of a `write_log` attempt. Returns `true` iff this is the first attempt
    /// for `(table, batch_id)` in this process; otherwise poisons the key as `Ambiguous`.
    fn begin(&mut self, table: String, batch_id: u64) -> bool {
        let key = (table, batch_id);
        match self.map.entry(key) {
            std::collections::hash_map::Entry::Occupied(mut e) => {
                e.insert(BatchRowState::Ambiguous);
                false
            }
            std::collections::hash_map::Entry::Vacant(e) => {
                let k = e.key().clone();
                e.insert(BatchRowState::InFlight);
                self.order.push_back(k);
                while self.order.len() > MAX_RECENT_BATCH_ROWS {
                    if let Some(old) = self.order.pop_front() {
                        self.map.remove(&old);
                    }
                }
                true
            }
        }
    }

    /// Poison `(table, batch_id)` after a failed/ambiguous attempt so retries fall back to `COUNT(*)`.
    fn mark_ambiguous(&mut self, table: String, batch_id: u64) {
        self.touch((table, batch_id), BatchRowState::Ambiguous);
    }

    /// Record `Exact(rows)` only when `clean_first_attempt` is true and no concurrent/later
    /// attempt has poisoned the key; otherwise leave it `Ambiguous`.
    fn finish(&mut self, table: String, batch_id: u64, rows: u64, clean_first_attempt: bool) {
        let key = (table, batch_id);
        if clean_first_attempt && self.map.get(&key) == Some(&BatchRowState::InFlight) {
            self.map.insert(key, BatchRowState::Exact(rows));
        } else {
            self.touch(key, BatchRowState::Ambiguous);
        }
    }

    fn get_exact(&self, table: &str, batch_id: u64) -> Option<u64> {
        match self.map.get(&(table.to_string(), batch_id)) {
            Some(BatchRowState::Exact(rows)) => Some(*rows),
            _ => None,
        }
    }
}

#[derive(Clone)]
pub struct Doris {
    http: reqwest::Client,
    http_permits: Arc<tokio::sync::Semaphore>,
    // Independent of request permits so a full queue can still commit.
    transactions: Arc<tokio::sync::Semaphore>,
    // Worker-wide byte budget for encoded Stream Load bodies held in RAM concurrently.
    stream_load_bytes: Arc<tokio::sync::Semaphore>,
    stream_load_byte_budget: usize,
    visibility_ms: Arc<AtomicUsize>,
    adaptive_flush: bool,
    recent_batch_rows: Arc<std::sync::Mutex<RecentBatchRows>>,
    pub sql: Pool,
    user: String,
    password: String,
    backends: Arc<RwLock<Vec<String>>>,
    next: Arc<AtomicUsize>,
    gates: Arc<Mutex<BTreeMap<String, Arc<RwLock<()>>>>>,
    /// Engine tables whose log loads use `group_commit: sync_mode` (table config
    /// `group_commit = "sync"`); every other table loads its log with two-phase commit.
    sync_group_commit: Arc<std::sync::RwLock<std::collections::HashSet<String>>>,
    #[cfg(test)]
    pub(crate) encode_tracker: Option<Arc<EncodeTracker>>,
}
impl Doris {
    pub fn new(
        host: &str,
        port: u16,
        user: &str,
        password: &str,
        connect: Duration,
        read: Duration,
    ) -> Result<Self> {
        let limit = std::env::var("DSE_WORKER_DORIS_CONCURRENCY_LIMIT")
            .unwrap_or_else(|_| "32".into())
            .parse::<usize>()
            .map_err(|_| Error::InvalidInput("invalid Doris concurrency limit".into()))?;
        Self::with_connection_limit(host, port, user, password, connect, read, limit)
    }

    pub(crate) fn build_sql_opts(
        host: &str,
        port: u16,
        user: &str,
        password: &str,
        limit: usize,
    ) -> mysql_async::Opts {
        // Hundreds of table tasks share this pool. The driver default permits each worker
        // to consume the FE per-user connection budget, starving its peers and visibility reads.
        // Keep idle connections warm for 30 s so pooled sessions are actually reused while still
        // shrinking back to 0 when idle.
        let pool_opts = PoolOpts::default()
            .with_constraints(PoolConstraints::new(0, limit).expect("valid pool bounds"))
            .with_inactive_connection_ttl(Duration::from_secs(30));
        OptsBuilder::default()
            .pool_opts(pool_opts)
            .prefer_socket(false)
            .ip_or_hostname(host)
            .tcp_port(port)
            .user(Some(user))
            .pass(Some(password))
            // Use `setup` (not `init`) because `PoolOpts::reset_connection` defaults to true:
            // `COM_RESET_CONNECTION` clears session variables on pool return, and mysql_async
            // re-runs only `setup` commands on reuse.
            .setup(vec![
                "SET enable_insert_strict = true".to_string(),
                "SET time_zone = '+00:00'".to_string(),
            ])
            .into()
    }

    /// Bound shared SQL sessions and concurrent HTTP requests independently to `limit`.
    pub fn with_connection_limit(
        host: &str,
        port: u16,
        user: &str,
        password: &str,
        connect: Duration,
        read: Duration,
        limit: usize,
    ) -> Result<Self> {
        if limit == 0 {
            return Err(Error::InvalidInput(
                "Doris connection limit must be positive".into(),
            ));
        }
        let opts = Self::build_sql_opts(host, port, user, password, limit);
        Ok(Self {
            http_permits: Arc::new(tokio::sync::Semaphore::new(limit)),
            transactions: Arc::new(tokio::sync::Semaphore::new(limit)),
            stream_load_bytes: Arc::new(tokio::sync::Semaphore::new(
                DEFAULT_STREAM_LOAD_BYTE_BUDGET,
            )),
            stream_load_byte_budget: DEFAULT_STREAM_LOAD_BYTE_BUDGET,
            visibility_ms: Arc::default(),
            adaptive_flush: true,
            recent_batch_rows: Arc::default(),
            // Reuse keep-alive connections across buffered Content-Length Stream Load requests,
            // bounded to `limit` idle sockets per BE host and evicted after 30 s.
            http: reqwest::Client::builder()
                .pool_max_idle_per_host(limit)
                .pool_idle_timeout(Duration::from_secs(30))
                .connect_timeout(connect)
                .read_timeout(read)
                .timeout(read)
                .redirect(reqwest::redirect::Policy::none())
                .build()
                .map_err(err)?,
            sql: Pool::new(opts),
            user: user.into(),
            password: password.into(),
            backends: Arc::new(RwLock::new(Vec::new())),
            next: Arc::new(AtomicUsize::new(0)),
            gates: Arc::new(Mutex::new(BTreeMap::new())),
            sync_group_commit: Arc::default(),
            #[cfg(test)]
            encode_tracker: None,
        })
    }
    /// Override the worker-wide in-flight Stream Load JSON body byte budget.
    pub fn with_stream_load_byte_budget(mut self, bytes: usize) -> Result<Self> {
        if bytes == 0 {
            return Err(Error::InvalidInput(
                "Doris stream load byte budget must be positive".into(),
            ));
        }
        let budget = bytes.min(u32::MAX as usize);
        self.stream_load_bytes = Arc::new(tokio::sync::Semaphore::new(budget));
        self.stream_load_byte_budget = budget;
        Ok(self)
    }
    /// Set how `table`'s log is loaded: `sync = true` for the table config
    /// `group_commit = "sync"` (group commit `sync_mode`, no label, no two-phase commit),
    /// `false` for `off` (a labelled two-phase load per batch, the default).
    pub fn set_log_group_commit_sync(&self, table: &str, sync: bool) {
        if let Ok(mut g) = self.sync_group_commit.write() {
            if sync {
                g.insert(table.to_string());
            } else {
                g.remove(table);
            }
        }
    }

    /// Whether `table`'s log loads use group commit `sync_mode`.
    pub fn log_group_commit_sync(&self, table: &str) -> bool {
        self.sync_group_commit
            .read()
            .map(|g| g.contains(table))
            .unwrap_or(false)
    }

    /// Toggle CDC flush pacing without changing the transaction or request limits.
    pub fn with_adaptive_flush(mut self, enabled: bool) -> Self {
        self.adaptive_flush = enabled;
        self
    }

    /// Mark the start of a `write_log` attempt for `(table, batch_id)`.
    /// Returns `true` iff no earlier attempt has been seen for this `(table, batch_id)`.
    pub(crate) fn begin_batch_write(&self, table: &str, batch_id: u64) -> bool {
        self.recent_batch_rows
            .lock()
            .map(|mut g| g.begin(table.to_string(), batch_id))
            .unwrap_or(false)
    }

    /// Poison `(table, batch_id)` after a failed/ambiguous write attempt so `apply_log_to_raw`
    /// falls back to `SELECT COUNT(*)`.
    pub(crate) fn mark_batch_ambiguous(&self, table: &str, batch_id: u64) {
        if let Ok(mut g) = self.recent_batch_rows.lock() {
            g.mark_ambiguous(table.to_string(), batch_id);
        }
    }

    /// Record the exact row count committed by `DorisLogSink::write_log` for `(table, batch_id)`
    /// only if it completed on a clean first attempt with no retry.
    pub(crate) fn finish_batch_write(
        &self,
        table: &str,
        batch_id: u64,
        rows: u64,
        clean_first_attempt: bool,
    ) {
        if let Ok(mut g) = self.recent_batch_rows.lock() {
            g.finish(table.to_string(), batch_id, rows, clean_first_attempt);
        }
    }

    /// Look up the exact row count written for `(table, batch_id)` iff it completed in this
    /// process on a clean first attempt with no prior failed or duplicate attempt.
    pub(crate) fn known_batch_rows(&self, table: &str, batch_id: u64) -> Option<u64> {
        self.recent_batch_rows
            .lock()
            .ok()
            .and_then(|g| g.get_exact(table, batch_id))
    }

    pub async fn query(&self, sql: &str) -> Result<Vec<Row>> {
        self.sql
            .get_conn()
            .await
            .map_err(err)?
            .query(sql)
            .await
            .map_err(err)
    }
    /// Override advertised addresses only through an explicit deployment mapping
    /// (for example Docker publishes internal BE addresses on localhost).
    pub async fn discover(&self, map: impl Fn(&str, u16) -> String) -> Result<()> {
        let rows = self.query("SHOW BACKENDS").await?;
        let mut backends = Vec::new();
        for r in rows {
            if r.get::<String, _>("Alive")
                .is_some_and(|v| v.eq_ignore_ascii_case("true"))
            {
                let host = r
                    .get::<String, _>("Host")
                    .ok_or_else(|| err("missing BE Host"))?;
                let port = r
                    .get::<u16, _>("HttpPort")
                    .ok_or_else(|| err("missing BE HttpPort"))?;
                backends.push(map(&host, port));
            }
        }
        if backends.is_empty() {
            return Err(err("no alive backends"));
        }
        *self.backends.write().await = backends;
        Ok(())
    }
    async fn endpoint(&self) -> Result<String> {
        let b = self.backends.read().await;
        if b.is_empty() {
            return Err(err("discover backends before loading"));
        }
        Ok(b[self.next.fetch_add(1, Ordering::Relaxed) % b.len()].clone())
    }
    async fn gate(&self, db: &str, table: &str) -> Arc<RwLock<()>> {
        self.gates
            .lock()
            .await
            .entry(format!("{db}.{table}"))
            .or_insert_with(|| Arc::new(RwLock::new(())))
            .clone()
    }
    /// Evict a cached per-table gate entry only when no other task holds or waits on it
    /// (`Arc::strong_count == 1`). Returns `false` if the gate is still referenced or absent.
    pub async fn evict_gate(&self, db: &str, table: &str) -> bool {
        let key = format!("{db}.{table}");
        let mut gates = self.gates.lock().await;
        if gates.get(&key).is_some_and(|g| Arc::strong_count(g) > 1) {
            return false;
        }
        gates.remove(&key).is_some()
    }
    /// Atomically evict all listed `(db, table)` gates iff none of them is referenced by any
    /// active holder or waiter (`Arc::strong_count > 1`). Returns `false` (leaving every gate
    /// intact) if any entry is still in use.
    pub async fn evict_table_gates(&self, entries: &[(&str, &str)]) -> bool {
        let keys: Vec<String> = entries.iter().map(|(db, t)| format!("{db}.{t}")).collect();
        let mut gates = self.gates.lock().await;
        if keys
            .iter()
            .any(|k| gates.get(k).is_some_and(|g| Arc::strong_count(g) > 1))
        {
            return false;
        }
        for key in keys {
            gates.remove(&key);
        }
        true
    }
    /// Number of currently cached per-table gate entries (diagnostics / tests).
    pub async fn cached_gate_count(&self) -> usize {
        self.gates.lock().await.len()
    }
    /// Hold the returned guard across a swap. It drains active HTTP loads and
    /// blocks new ones; the engine must also resolve precommitted transactions.
    pub async fn drain_table(&self, db: &str, table: &str) -> OwnedRwLockWriteGuard<()> {
        self.gate(db, table).await.write_owned().await
    }
    pub async fn load(
        &self,
        db: &str,
        table: &str,
        batch: u64,
        format: Format,
        mode: LoadMode,
        body: Vec<u8>,
    ) -> Result<LoadResult> {
        for name in [db, table] {
            if name.is_empty() || !name.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_') {
                return Err(Error::InvalidInput("unsafe identifier".into()));
            }
        }
        let label = format!("{table}_{batch}_{}", uuid::Uuid::new_v4().simple());
        let timer = dse_engine::timing::Timer::start(dse_engine::timing::Stage::DorisGateWait);
        let _guard = self.gate(db, table).await.read_owned().await;
        let _http_permit = self.http_permits.acquire().await.map_err(err)?;
        drop(timer);
        let endpoint = self.endpoint().await?;
        let mut request = self
            .http
            .put(format!("{endpoint}/api/{db}/{table}/_stream_load"))
            .basic_auth(&self.user, Some(&self.password))
            .header("Content-Length", body.len())
            .header("strict_mode", "true")
            .header("max_filter_ratio", "0");
        request = match mode {
            LoadMode::Sync => request.header("group_commit", "sync_mode"),
            LoadMode::TwoPhase => request
                .header("label", &label)
                .header("group_commit", "off_mode")
                .header("two_phase_commit", "true"),
            LoadMode::Off => request
                .header("label", &label)
                .header("group_commit", "off_mode"),
        };
        request = match format {
            Format::JsonLines => request
                .header("format", "json")
                .header("read_json_by_line", "true"),
            Format::Csv | Format::CsvZstd => request
                .header("format", "csv")
                .header("column_separator", ",")
                .header("enclose", "\"")
                .header("escape", "\\"),
        };
        if matches!(format, Format::CsvZstd) {
            request = request.header("compress_type", "zstd");
        }
        let response: Value = request
            .body(body)
            .send()
            .await
            .map_err(err)?
            .error_for_status()
            .map_err(err)?
            .json()
            .await
            .map_err(err)?;
        if !matches!(
            response["Status"].as_str(),
            Some("Success" | "Publish Timeout")
        ) {
            return Err(err(response));
        }
        Ok(LoadResult {
            label,
            transaction: response["TxnId"].as_u64(),
            response,
        })
    }
    pub async fn finish_transaction(&self, db: &str, transaction: u64, commit: bool) -> Result<()> {
        let _http_permit = self.http_permits.acquire().await.map_err(err)?;
        if db.is_empty() || !db.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_') {
            return Err(Error::InvalidInput("unsafe database".into()));
        }
        let response: Value = self
            .http
            .put(format!(
                "{}/api/{db}/_stream_load_2pc",
                self.endpoint().await?
            ))
            .basic_auth(&self.user, Some(&self.password))
            .header("txn_id", transaction)
            .header("txn_operation", if commit { "commit" } else { "abort" })
            .body(Vec::new())
            .send()
            .await
            .map_err(err)?
            .error_for_status()
            .map_err(err)?
            .json()
            .await
            .map_err(err)?;
        if response["status"]
            .as_str()
            .or(response["Status"].as_str())
            .is_some_and(|s| s.eq_ignore_ascii_case("success"))
        {
            Ok(())
        } else {
            Err(err(response))
        }
    }
}
/// The engine decides retry versus pause; never silently discard a failed batch.
pub fn apply_oom(error: &Error, aimd: &mut Aimd) -> Option<OomAction> {
    error
        .to_string()
        .contains("MEM_LIMIT_EXCEEDED")
        .then(|| aimd.oom())
}
#[cfg(test)]
mod tests {
    use super::*;
    use arrow::{
        array::StringArray,
        datatypes::{DataType, Field, Schema},
    };
    #[tokio::test]
    async fn encoders() {
        let b = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new("v", DataType::Utf8, true)])),
            vec![Arc::new(StringArray::from(vec![
                Some("a,\n\"\\N"),
                None,
                Some(""),
            ]))],
        )
        .unwrap();
        let csv = DorisEncoder(Format::Csv).encode(b.clone()).await.unwrap();
        assert_eq!(
            String::from_utf8(csv.clone()).unwrap(),
            "\"a,\n\\\"\\\\N\"\n\\N\n\"\"\n"
        );
        assert_eq!(
            zstd::decode_all(
                DorisEncoder(Format::CsvZstd)
                    .encode(b.clone())
                    .await
                    .unwrap()
                    .as_slice()
            )
            .unwrap(),
            csv
        );
        assert_eq!(
            DorisEncoder(Format::JsonLines)
                .encode(b)
                .await
                .unwrap()
                .split(|b| *b == b'\n')
                .filter(|l| !l.is_empty())
                .count(),
            3
        );
    }
    #[test]
    fn oom() {
        let mut a = Aimd::new(10, 5, 20, 2).unwrap();
        assert_eq!(
            apply_oom(&err("MEM_LIMIT_EXCEEDED"), &mut a),
            Some(OomAction::Retry)
        );
        for secs in [2, 4, 8] {
            assert_eq!(
                apply_oom(&err("MEM_LIMIT_EXCEEDED"), &mut a),
                Some(OomAction::RetryAfter(std::time::Duration::from_secs(secs)))
            );
        }
        assert_eq!(
            apply_oom(&err("MEM_LIMIT_EXCEEDED"), &mut a),
            Some(OomAction::PauseTable)
        );
    }

    #[tokio::test]
    async fn stream_load_reuses_http_keep_alive_connections() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let accepts = Arc::new(AtomicUsize::new(0));
        let accepts_srv = Arc::clone(&accepts);

        let server = tokio::spawn(async move {
            while let Ok((mut sock, _)) = listener.accept().await {
                accepts_srv.fetch_add(1, Ordering::SeqCst);
                tokio::spawn(async move {
                    let mut buf = vec![0u8; 4096];
                    while let Ok(n) = sock.read(&mut buf).await {
                        if n == 0 {
                            break;
                        }
                        let body = r#"{"Status":"Success","TxnId":1}"#;
                        let resp = format!(
                            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\n\
                             Content-Length: {}\r\nConnection: keep-alive\r\n\r\n{body}",
                            body.len()
                        );
                        if sock.write_all(resp.as_bytes()).await.is_err() {
                            break;
                        }
                    }
                });
            }
        });

        let client = Doris::with_connection_limit(
            "127.0.0.1",
            9030,
            "root",
            "",
            Duration::from_secs(2),
            Duration::from_secs(2),
            4,
        )
        .unwrap();
        *client.backends.write().await = vec![format!("http://{addr}")];

        for batch in 1..=10 {
            client
                .load(
                    "log",
                    "t",
                    batch,
                    Format::JsonLines,
                    LoadMode::TwoPhase,
                    b"{\"a\":1}\n".to_vec(),
                )
                .await
                .unwrap();
        }
        server.abort();
        let opened = accepts.load(Ordering::SeqCst);
        assert!(
            opened <= 2,
            "expected HTTP keep-alive reuse (<= 2 TCP accepts for 10 loads), got {opened}"
        );
    }
}
