//! Oracle source connection configuration, session initialization, and identifier validation.

use crate::session::{CircuitBreaker, SessionIo, acquire_with_retry, on_acquire, on_release};
use crate::session_label::{LabelSink, SessionLabel, apply_label, current_session_label};
use crate::tz::parse_iana_tz;
use chrono_tz::Tz;
use dse_core::traits::SecretProvider;
use dse_core::{Error, Result};
use serde::{Deserialize, Serialize};
use std::sync::Arc;

pub const DEFAULT_FETCH_ARRAY_SIZE: u32 = 5000;
pub const DEFAULT_PREFETCH_ROWS: u32 = 1000;
pub const DEFAULT_BATCH_SIZE: usize = 5000;
pub const DEFAULT_STMT_CACHE_SIZE: u32 = 64;
pub const MAX_STMT_CACHE_SIZE: u32 = 500;

/// Configuration for connecting to an Oracle source instance (`MFGA`, `MFGB`, `MES`).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OracleConfig {
    pub source_name: String,
    pub dsn: String,
    pub username: String,
    /// Reference passed to `SecretProvider::resolve`.
    pub secret_ref: String,
    /// IANA timezone name (e.g. `Asia/Taipei`, `America/Los_Angeles`).
    pub timezone: String,
    #[serde(default = "default_fetch_array_size")]
    pub fetch_array_size: u32,
    #[serde(default = "default_prefetch_rows")]
    pub prefetch_rows: u32,
    #[serde(default = "default_batch_size")]
    pub batch_size: usize,
    /// Per-session statement cache size (`1..=500`, default 64).
    #[serde(default = "default_stmt_cache_size")]
    pub stmt_cache_size: u32,
}

const fn default_stmt_cache_size() -> u32 {
    DEFAULT_STMT_CACHE_SIZE
}
const fn default_fetch_array_size() -> u32 {
    DEFAULT_FETCH_ARRAY_SIZE
}
const fn default_prefetch_rows() -> u32 {
    DEFAULT_PREFETCH_ROWS
}
const fn default_batch_size() -> usize {
    DEFAULT_BATCH_SIZE
}

impl OracleConfig {
    pub fn new(
        source_name: impl Into<String>,
        dsn: impl Into<String>,
        username: impl Into<String>,
        secret_ref: impl Into<String>,
        timezone: impl Into<String>,
    ) -> Self {
        Self {
            source_name: source_name.into(),
            dsn: dsn.into(),
            username: username.into(),
            secret_ref: secret_ref.into(),
            timezone: timezone.into(),
            fetch_array_size: DEFAULT_FETCH_ARRAY_SIZE,
            prefetch_rows: DEFAULT_PREFETCH_ROWS,
            batch_size: DEFAULT_BATCH_SIZE,
            stmt_cache_size: DEFAULT_STMT_CACHE_SIZE,
        }
    }

    pub fn parsed_timezone(&self) -> Result<Tz> {
        parse_iana_tz(&self.timezone)
    }

    pub fn validate(&self) -> Result<Tz> {
        if self.dsn.trim().is_empty() {
            return Err(Error::InvalidInput("Oracle DSN must not be empty".into()));
        }
        if self.username.trim().is_empty() {
            return Err(Error::InvalidInput(
                "Oracle username must not be empty".into(),
            ));
        }
        if self.fetch_array_size == 0 {
            return Err(Error::InvalidInput(
                "fetch_array_size must be positive".into(),
            ));
        }
        if self.batch_size == 0 {
            return Err(Error::InvalidInput("batch_size must be positive".into()));
        }
        if !(1..=MAX_STMT_CACHE_SIZE).contains(&self.stmt_cache_size) {
            return Err(Error::InvalidInput(format!(
                "stmt_cache_size must be in 1..={MAX_STMT_CACHE_SIZE}"
            )));
        }
        self.parsed_timezone()
    }
}

/// Build the deterministic session-initialization DDL statements so DATE,
/// TIMESTAMP, and numeric decimal separators are read unambiguously, and string
/// comparison and sorting are byte order (`BINARY`) like Doris, whatever the
/// instance default (`LINGUISTIC` would order key ranges differently and stop
/// range predicates from using a binary PK index).
pub fn session_init_statements(tz: Tz) -> Vec<String> {
    vec![
        "ALTER SESSION SET NLS_DATE_FORMAT = 'YYYY-MM-DD HH24:MI:SS'".into(),
        "ALTER SESSION SET NLS_TIMESTAMP_FORMAT = 'YYYY-MM-DD HH24:MI:SS.FF6'".into(),
        "ALTER SESSION SET NLS_TIMESTAMP_TZ_FORMAT = 'YYYY-MM-DD HH24:MI:SS.FF6 TZH:TZM'".into(),
        "ALTER SESSION SET NLS_NUMERIC_CHARACTERS = '.,'".into(),
        "ALTER SESSION SET NLS_COMP = 'BINARY'".into(),
        "ALTER SESSION SET NLS_SORT = 'BINARY'".into(),
        format!("ALTER SESSION SET TIME_ZONE = '{tz}'"),
    ]
}

/// The session statements as ONE anonymous PL/SQL block: one round trip
/// (and one parse) per physical session instead of one per statement.
pub fn session_init_block(tz: Tz) -> String {
    let mut out = String::from("BEGIN\n");
    for stmt in session_init_statements(tz) {
        out.push_str("  EXECUTE IMMEDIATE '");
        out.push_str(&stmt.replace('\'', "''"));
        out.push_str("';\n");
    }
    out.push_str("END;");
    out
}

/// Apply the session init block on an established Oracle connection. Call
/// once per physical session (pool tag), not per checkout.
pub fn init_session(conn: &oracle::Connection, tz: Tz) -> Result<()> {
    conn.set_call_timeout(None)
        .map_err(|e| Error::Backend(e.to_string()))?;
    conn.execute(&session_init_block(tz), &[])
        .map_err(|e| Error::Backend(format!("Oracle session init failed: {e}")))?;
    Ok(())
}

/// Validate and normalize an Oracle identifier (owner, table, column, partition, index).
pub fn validate_ident(raw: &str) -> Result<String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() || trimmed.len() > 128 {
        return Err(Error::InvalidInput(format!(
            "invalid Oracle identifier length: '{raw}'"
        )));
    }
    let bytes = trimmed.as_bytes();
    if !(bytes[0].is_ascii_alphabetic() || bytes[0] == b'_') {
        return Err(Error::InvalidInput(format!(
            "Oracle identifier must start with a letter or underscore: '{raw}'"
        )));
    }
    if !bytes
        .iter()
        .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'$' | b'#'))
    {
        return Err(Error::InvalidInput(format!(
            "Oracle identifier contains disallowed characters: '{raw}'"
        )));
    }
    Ok(trimmed.to_ascii_uppercase())
}

/// Quote a validated Oracle identifier as `"UPPER_IDENT"`.
pub fn quote_ident(raw: &str) -> Result<String> {
    Ok(format!("\"{}\"", validate_ident(raw)?))
}

impl LabelSink for oracle::Connection {
    fn set_module(&self, module: &str) -> bool {
        oracle::Connection::set_module(self, module).is_ok()
    }
    fn set_action(&self, action: &str) -> bool {
        oracle::Connection::set_action(self, action).is_ok()
    }
    fn set_client_identifier(&self, id: &str) -> bool {
        oracle::Connection::set_client_identifier(self, id).is_ok()
    }
}

type SharedPool = Arc<std::sync::Mutex<Option<(String, oracle::pool::Pool)>>>;

/// Pool session tag: sessions carrying it already ran [`init_session`].
fn session_tag(tz: Tz) -> String {
    format!("DSE_SESSION=v1;TZ={tz}")
}

/// Pool wait for a free session; beyond it the caller fails (and feeds the breaker).
const POOL_WAIT_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(10);
/// Idle pooled sessions above `min_connections` are closed after this long.
const POOL_IDLE_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(300);
/// Listener-busy retries (full-jitter backoff, 200 ms doubling, 5 s cap).
const CONNECT_RETRIES: u32 = 5;

/// Connector combining `OracleConfig` and a `SecretProvider`.
#[derive(Clone)]
pub struct OracleConnector {
    config: OracleConfig,
    secrets: Arc<dyn SecretProvider>,
    tz: Tz,
    pool: Option<SharedPool>,
    pool_limit: u32,
    /// Shared by every clone: one breaker per source connector.
    breaker: Arc<CircuitBreaker>,
    database_charset: Arc<tokio::sync::OnceCell<String>>,
}

impl OracleConnector {
    pub fn new(config: OracleConfig, secrets: Arc<dyn SecretProvider>) -> Result<Self> {
        let tz = config.validate()?;
        Ok(Self {
            config,
            secrets,
            tz,
            pool: None,
            pool_limit: 1,
            breaker: CircuitBreaker::standard(),
            database_charset: Arc::default(),
        })
    }

    /// The per-source circuit breaker (for diagnostics and tests).
    pub fn breaker(&self) -> &Arc<CircuitBreaker> {
        &self.breaker
    }

    /// Enable a bounded pool using the worker Oracle concurrency limit.
    pub fn with_pool(mut self, limit: usize) -> Result<Self> {
        self.pool_limit = u32::try_from(limit).map_err(|_| Error::Overflow)?;
        if self.pool_limit == 0 {
            return Err(Error::InvalidInput("pool size must be positive".into()));
        }
        self.pool = Some(Arc::new(std::sync::Mutex::new(None)));
        Ok(self)
    }

    /// Checkout for an operation. Failed-fatal operations discard their session;
    /// session init runs once per physical pooled session (pool tag).
    pub async fn checkout(&self) -> Result<OracleCheckout> {
        let Some(state) = self.pool.clone() else {
            return Ok(OracleCheckout::new(
                Arc::new(self.connect().await?.into_raw()),
                None,
                self.tz,
            ));
        };
        let password = self.secrets.resolve(&self.config.secret_ref).await?;
        let user = self.config.username.clone();
        let dsn = self.config.dsn.clone();
        let limit = self.pool_limit;
        let stmt_cache = self.config.stmt_cache_size;
        let tz = self.tz;
        let label = current_session_label();
        acquire_with_retry(&self.breaker, "pooled checkout", CONNECT_RETRIES, || {
            let (state, password, user, dsn, label) = (
                state.clone(),
                password.clone(),
                user.clone(),
                dsn.clone(),
                label.clone(),
            );
            async move {
                tokio::task::spawn_blocking(move || {
                    pool_get(
                        &state, &password, &user, &dsn, limit, stmt_cache, tz, &label,
                    )
                })
                .await
                .map_err(|e| format!("Oracle checkout task: {e}"))?
            }
        })
        .await
    }

    /// Database character set, shared by all clones of this connector.
    pub async fn database_charset(&self) -> Result<&str> {
        self.database_charset
            .get_or_try_init(|| async {
                self.checkout()
                    .await?
                    .read_only()
                    .spawn(|conn| {
                        conn.query_row_as(
                            "SELECT VALUE FROM NLS_DATABASE_PARAMETERS WHERE PARAMETER = :1",
                            &[&crate::binds::IdentBind("NLS_CHARACTERSET")],
                        )
                        .map_err(|err| Error::Backend(format!("Oracle database charset: {err}")))
                    })
                    .await
                    .map_err(|err| Error::Backend(format!("Oracle charset task: {err}")))?
            })
            .await
            .map(String::as_str)
    }

    pub fn config(&self) -> &OracleConfig {
        &self.config
    }

    pub fn timezone(&self) -> Tz {
        self.tz
    }

    /// Resolve password via `SecretProvider`, connect to Oracle on a blocking thread,
    /// and apply session NLS + timezone settings. Goes through the circuit breaker.
    pub async fn connect(&self) -> Result<OracleSession> {
        let password = self.secrets.resolve(&self.config.secret_ref).await?;
        let user = self.config.username.clone();
        let dsn = self.config.dsn.clone();
        let stmt_cache = self.config.stmt_cache_size;
        let tz = self.tz;
        let label = current_session_label();
        let what = format!("connect to '{dsn}'");
        acquire_with_retry(&self.breaker, &what, CONNECT_RETRIES, || {
            let (u, p, d, label) = (user.clone(), password.clone(), dsn.clone(), label.clone());
            async move {
                tokio::task::spawn_blocking(move || {
                    let conn = oracle::Connector::new(&u, &p, &d)
                        .stmt_cache_size(stmt_cache)
                        .connect()
                        .map_err(|e| e.to_string())?;
                    // Piggybacked on the init block below: no extra round trip.
                    apply_label(&conn, &label);
                    init_session(&conn, tz).map_err(|e| e.to_string())?;
                    Ok(OracleSession(conn))
                })
                .await
                .map_err(|e| format!("Oracle connect task join error: {e}"))?
            }
        })
        .await
    }
}

#[allow(clippy::too_many_arguments)]
fn pool_get(
    state: &SharedPool,
    password: &str,
    user: &str,
    dsn: &str,
    limit: u32,
    stmt_cache: u32,
    tz: Tz,
    label: &SessionLabel,
) -> std::result::Result<OracleCheckout, String> {
    let pool = {
        let mut slot = state
            .lock()
            .map_err(|_| "Oracle pool lock poisoned".to_string())?;
        if slot.as_ref().is_none_or(|(old, _)| old != password) {
            let mut builder = oracle::pool::PoolBuilder::new(user, password, dsn);
            builder
                .stmt_cache_size(stmt_cache)
                .min_connections(0)
                .max_connections(limit)
                .connection_increment(1)
                .get_mode(oracle::pool::GetMode::TimedWait(POOL_WAIT_TIMEOUT));
            builder
                .timeout(POOL_IDLE_TIMEOUT)
                .map_err(|e| e.to_string())?;
            builder
                .ping_interval(Some(std::time::Duration::from_secs(30)))
                .map_err(|e| e.to_string())?;
            let pool = builder.build().map_err(|e| e.to_string())?;
            *slot = Some((password.to_string(), pool));
        }
        slot.as_ref().expect("pool initialized").1.clone()
    };
    let tag = session_tag(tz);
    let conn = pool
        .get_with_options(&oracle::pool::PoolOptions::new().tag(tag.clone()))
        .map_err(|e| e.to_string())?;
    let found = conn.tag_found();
    // Once per checkout, client side only: the attributes ride on the operation's first
    // call (or on the init block of a new session), so labelling adds no round trip.
    apply_label(&conn, label);
    let checkout = OracleCheckout::new(Arc::new(conn), Some(pool), tz).with_tag(tag);
    if let Err(e) = on_acquire(found, &checkout.session_io()) {
        // Never hand out (or pool) a half-initialised session.
        let _ = checkout.conn.close_with_mode(oracle::conn::CloseMode::Drop);
        return Err(e.to_string());
    }
    Ok(checkout)
}

/// Oracle connection handed to checkout operations: the single choke point
/// where product SQL text reaches the `oracle` crate.
///
/// The SQL entry points below shadow `oracle::Connection`'s and run
/// [`crate::sql_guard::debug_check`] first (a panic on a value literal in debug
/// builds, nothing in release). Every other method derefs to the connection.
#[derive(Clone, Copy)]
pub struct OracleConn<'a>(&'a oracle::Connection);

impl std::ops::Deref for OracleConn<'_> {
    type Target = oracle::Connection;
    fn deref(&self) -> &oracle::Connection {
        self.0
    }
}

/// Owned Oracle connection for code outside checkouts (reconcile sides, tools).
///
/// It exposes no SQL entry points of its own: SQL goes through
/// [`OracleSession::conn`], the guarded [`OracleConn`]. Outside this module
/// the `dse-sqllint` structural rule forbids naming `oracle::Connection`, so
/// this type and [`OracleConn`] are the only ways product code reaches Oracle.
pub struct OracleSession(oracle::Connection);

impl OracleSession {
    pub fn new(conn: oracle::Connection) -> Self {
        Self(conn)
    }

    /// The guarded view used for every statement.
    pub fn conn(&self) -> OracleConn<'_> {
        OracleConn(&self.0)
    }

    pub(crate) fn into_raw(self) -> oracle::Connection {
        self.0
    }
}

impl From<oracle::Connection> for OracleSession {
    fn from(conn: oracle::Connection) -> Self {
        Self(conn)
    }
}

type OraResult<T> = oracle::Result<T>;
type Params<'p> = &'p [&'p dyn oracle::sql_type::ToSql];
type NamedParams<'p> = &'p [(&'p str, &'p dyn oracle::sql_type::ToSql)];

impl<'a> OracleConn<'a> {
    pub fn new(conn: &'a oracle::Connection) -> Self {
        Self(conn)
    }

    pub fn query(
        &self,
        sql: &str,
        params: Params<'_>,
    ) -> OraResult<oracle::ResultSet<'static, oracle::Row>> {
        crate::sql_guard::debug_check(sql);
        self.0.query(sql, params)
    }

    pub fn query_named(
        &self,
        sql: &str,
        params: NamedParams<'_>,
    ) -> OraResult<oracle::ResultSet<'static, oracle::Row>> {
        crate::sql_guard::debug_check(sql);
        self.0.query_named(sql, params)
    }

    pub fn query_as<T: oracle::RowValue>(
        &self,
        sql: &str,
        params: Params<'_>,
    ) -> OraResult<oracle::ResultSet<'static, T>> {
        crate::sql_guard::debug_check(sql);
        self.0.query_as(sql, params)
    }

    pub fn query_as_named<T: oracle::RowValue>(
        &self,
        sql: &str,
        params: NamedParams<'_>,
    ) -> OraResult<oracle::ResultSet<'static, T>> {
        crate::sql_guard::debug_check(sql);
        self.0.query_as_named(sql, params)
    }

    pub fn query_row(&self, sql: &str, params: Params<'_>) -> OraResult<oracle::Row> {
        crate::sql_guard::debug_check(sql);
        self.0.query_row(sql, params)
    }

    pub fn query_row_named(&self, sql: &str, params: NamedParams<'_>) -> OraResult<oracle::Row> {
        crate::sql_guard::debug_check(sql);
        self.0.query_row_named(sql, params)
    }

    pub fn query_row_as<T: oracle::RowValue>(&self, sql: &str, params: Params<'_>) -> OraResult<T> {
        crate::sql_guard::debug_check(sql);
        self.0.query_row_as(sql, params)
    }

    pub fn query_row_as_named<T: oracle::RowValue>(
        &self,
        sql: &str,
        params: NamedParams<'_>,
    ) -> OraResult<T> {
        crate::sql_guard::debug_check(sql);
        self.0.query_row_as_named(sql, params)
    }

    pub fn execute(&self, sql: &str, params: Params<'_>) -> OraResult<oracle::Statement> {
        crate::sql_guard::debug_check(sql);
        self.0.execute(sql, params)
    }

    pub fn execute_named(
        &self,
        sql: &str,
        params: NamedParams<'_>,
    ) -> OraResult<oracle::Statement> {
        crate::sql_guard::debug_check(sql);
        self.0.execute_named(sql, params)
    }

    pub fn statement<'s>(&self, sql: &'s str) -> oracle::StatementBuilder<'a, 's> {
        crate::sql_guard::debug_check(sql);
        self.0.statement(sql)
    }

    pub fn batch<'s>(&self, sql: &'s str, max_batch_size: usize) -> oracle::BatchBuilder<'a, 's> {
        crate::sql_guard::debug_check(sql);
        self.0.batch(sql, max_batch_size)
    }
}

/// A pooled session is returned for reuse unless the operation hit a
/// connection-fatal error (see `session::is_connection_fatal`) or cleanup failed.
pub struct OracleCheckout {
    conn: Arc<oracle::Connection>,
    reusable: bool,
    pooled: Option<oracle::pool::Pool>,
    tag: Option<String>,
    read_only: bool,
    tz: Tz,
}

struct ConnIo<'a>(&'a oracle::Connection, Tz);
impl SessionIo for ConnIo<'_> {
    fn init(&self) -> Result<()> {
        init_session(self.0, self.1)
    }
    fn rollback(&self) -> bool {
        self.0.rollback().is_ok()
    }
    fn reset_call_timeout(&self) -> bool {
        self.0.set_call_timeout(None).is_ok()
    }
}

impl OracleCheckout {
    fn new(conn: Arc<oracle::Connection>, pooled: Option<oracle::pool::Pool>, tz: Tz) -> Self {
        Self {
            conn,
            reusable: false,
            pooled,
            tag: None,
            read_only: false,
            tz,
        }
    }

    fn with_tag(mut self, tag: String) -> Self {
        self.tag = Some(tag);
        self
    }

    fn session_io(&self) -> impl SessionIo + '_ {
        ConnIo(&self.conn, self.tz)
    }

    /// Mark the operation as read-only (SELECT only): the end-of-operation
    /// `rollback()` round trip is skipped. Never use for DML.
    #[must_use]
    pub fn read_only(mut self) -> Self {
        self.read_only = true;
        self
    }

    /// Interrupt and join an expired operation before the caller starts a fallback.
    pub async fn run_timed<T: Send + 'static>(
        self,
        timeout: std::time::Duration,
        operation: impl FnOnce(&OracleConn<'_>) -> Result<T> + Send + 'static,
    ) -> Result<T> {
        let breaker = Arc::clone(&self.conn);
        let mut task = self.spawn(move |conn| {
            conn.set_call_timeout(Some(timeout))
                .map_err(|e| Error::Backend(e.to_string()))?;
            operation(conn)
        });
        match tokio::time::timeout(timeout, &mut task).await {
            Ok(result) => result.map_err(|e| Error::Backend(format!("planner task: {e}")))?,
            Err(_) => {
                let _ = tokio::task::spawn_blocking(move || breaker.break_execution()).await;
                let _ = task.await;
                Err(Error::Backend("snapshot planning deadline exceeded".into()))
            }
        }
    }

    pub fn spawn<T: Send + 'static>(
        self,
        operation: impl FnOnce(&OracleConn<'_>) -> Result<T> + Send + 'static,
    ) -> tokio::task::JoinHandle<Result<T>> {
        tokio::task::spawn_blocking(move || self.run(operation))
    }

    pub fn run<T>(mut self, operation: impl FnOnce(&OracleConn<'_>) -> Result<T>) -> Result<T> {
        let result = operation(&OracleConn::new(&self.conn));
        let err = result.as_ref().err().map(ToString::to_string);
        let reusable = on_release(&self.session_io(), err.as_deref(), self.read_only);
        self.reusable = reusable;
        result
    }
}
impl Drop for OracleCheckout {
    fn drop(&mut self) {
        if self.pooled.is_none() {
            return;
        }
        let mode = match (&self.tag, self.reusable) {
            (_, false) => oracle::conn::CloseMode::Drop,
            (Some(tag), true) => oracle::conn::CloseMode::Retag(tag),
            (None, true) => oracle::conn::CloseMode::Default,
        };
        let _ = self.conn.close_with_mode(mode);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn session_init_includes_nls_and_timezone() {
        let tz = parse_iana_tz("America/Los_Angeles").unwrap();
        let stmts = session_init_statements(tz);
        assert_eq!(stmts.len(), 7);
        let block = session_init_block(tz);
        assert!(block.starts_with("BEGIN") && block.ends_with("END;"));
        assert_eq!(block.matches("EXECUTE IMMEDIATE").count(), 7);
        assert!(block.contains("NLS_COMP = ''BINARY''"), "{block}");
        assert!(block.contains("NLS_SORT = ''BINARY''"), "{block}");
        assert!(block.contains("NLS_DATE_FORMAT = ''YYYY-MM-DD HH24:MI:SS''"));
        assert!(
            stmts
                .iter()
                .any(|s| s.contains("NLS_NUMERIC_CHARACTERS = '.,'"))
        );
        assert!(
            stmts
                .iter()
                .any(|s| s.contains("TIME_ZONE = 'America/Los_Angeles'"))
        );
    }

    #[test]
    fn validates_and_quotes_identifiers() {
        assert_eq!(quote_ident("lot_hist").unwrap(), "\"LOT_HIST\"");
        assert_eq!(quote_ident("MFG$1_#A").unwrap(), "\"MFG$1_#A\"");
        assert!(validate_ident("").is_err());
        assert!(validate_ident("1BAD").is_err());
        assert!(validate_ident("LOT_HIST; DROP TABLE X").is_err());
        assert!(validate_ident("LOT\"HIST").is_err());
    }

    #[test]
    fn rejects_invalid_config() {
        let mut cfg = OracleConfig::new("MFGA", "127.0.0.1:11521/MFGA", "DSE", "pw", "Asia/Taipei");
        assert!(cfg.validate().is_ok());
        cfg.fetch_array_size = 0;
        assert!(cfg.validate().is_err());
        cfg.fetch_array_size = 5000;
        for bad in [0, 501] {
            cfg.stmt_cache_size = bad;
            assert!(cfg.validate().is_err(), "{bad}");
        }
        for ok in [1, 64, 500] {
            cfg.stmt_cache_size = ok;
            assert!(cfg.validate().is_ok(), "{ok}");
        }
        cfg.timezone = "+08:00".into();
        assert!(cfg.validate().is_err());
    }
}
