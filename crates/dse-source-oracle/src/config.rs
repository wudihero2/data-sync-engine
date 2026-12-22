//! Oracle source connection configuration, session initialization, and identifier validation.

use crate::tz::parse_iana_tz;
use chrono_tz::Tz;
use dse_core::traits::SecretProvider;
use dse_core::{Error, Result};
use serde::{Deserialize, Serialize};
use std::sync::Arc;

pub const DEFAULT_FETCH_ARRAY_SIZE: u32 = 5000;
pub const DEFAULT_PREFETCH_ROWS: u32 = 1000;
pub const DEFAULT_BATCH_SIZE: usize = 5000;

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
        self.parsed_timezone()
    }
}

/// Build the deterministic session-initialization DDL statements so DATE,
/// TIMESTAMP, and numeric decimal separators are read unambiguously.
pub fn session_init_statements(tz: Tz) -> Vec<String> {
    vec![
        "ALTER SESSION SET NLS_DATE_FORMAT = 'YYYY-MM-DD HH24:MI:SS'".into(),
        "ALTER SESSION SET NLS_TIMESTAMP_FORMAT = 'YYYY-MM-DD HH24:MI:SS.FF6'".into(),
        "ALTER SESSION SET NLS_TIMESTAMP_TZ_FORMAT = 'YYYY-MM-DD HH24:MI:SS.FF6 TZH:TZM'".into(),
        "ALTER SESSION SET NLS_NUMERIC_CHARACTERS = '.,'".into(),
        format!("ALTER SESSION SET TIME_ZONE = '{tz}'"),
    ]
}

/// Apply `session_init_statements` on an established Oracle connection.
pub fn init_session(conn: &oracle::Connection, tz: Tz) -> Result<()> {
    conn.set_call_timeout(None)
        .map_err(|e| Error::Backend(e.to_string()))?;
    for stmt in session_init_statements(tz) {
        conn.execute(&stmt, &[])
            .map_err(|e| Error::Backend(format!("Oracle session init failed ({stmt}): {e}")))?;
    }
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

type SharedPool = Arc<std::sync::Mutex<Option<(String, oracle::pool::Pool)>>>;

/// Connector combining `OracleConfig` and a `SecretProvider`.
#[derive(Clone)]
pub struct OracleConnector {
    config: OracleConfig,
    secrets: Arc<dyn SecretProvider>,
    tz: Tz,
    pool: Option<SharedPool>,
    pool_limit: u32,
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
        })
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

    /// Checkout for an operation. Unfinished or failed operations discard their session.
    pub async fn checkout(&self) -> Result<OracleCheckout> {
        let Some(state) = self.pool.clone() else {
            return Ok(OracleCheckout {
                conn: Arc::new(self.connect().await?),
                reusable: false,
                _pool: None,
                tz: self.tz,
            });
        };
        let password = self.secrets.resolve(&self.config.secret_ref).await?;
        let user = self.config.username.clone();
        let dsn = self.config.dsn.clone();
        let limit = self.pool_limit;
        let tz = self.tz;
        tokio::task::spawn_blocking(move || {
            let pool = {
                let mut slot = state
                    .lock()
                    .map_err(|_| Error::Backend("Oracle pool lock poisoned".into()))?;
                if slot.as_ref().is_none_or(|(old, _)| old != &password) {
                    let mut builder = oracle::pool::PoolBuilder::new(&user, &password, &dsn);
                    builder
                        .stmt_cache_size(64)
                        .min_connections(0)
                        .max_connections(limit)
                        .connection_increment(1)
                        .get_mode(oracle::pool::GetMode::Wait);
                    builder
                        .ping_interval(Some(std::time::Duration::from_secs(30)))
                        .map_err(|e| Error::Backend(e.to_string()))?;
                    let pool = builder.build().map_err(|e| Error::Backend(e.to_string()))?;
                    *slot = Some((password, pool));
                }
                slot.as_ref().expect("pool initialized").1.clone()
            };
            let conn = pool.get().map_err(|e| Error::Backend(e.to_string()))?;
            let checkout = OracleCheckout {
                conn: Arc::new(conn),
                reusable: false,
                _pool: Some(pool),
                tz,
            };
            init_session(&checkout.conn, tz)?;
            Ok(checkout)
        })
        .await
        .map_err(|e| Error::Backend(format!("Oracle checkout task: {e}")))?
    }

    pub fn config(&self) -> &OracleConfig {
        &self.config
    }

    pub fn timezone(&self) -> Tz {
        self.tz
    }

    /// Resolve password via `SecretProvider`, connect to Oracle on a blocking thread,
    /// and apply session NLS + timezone settings.
    pub async fn connect(&self) -> Result<oracle::Connection> {
        let password = self.secrets.resolve(&self.config.secret_ref).await?;
        let user = self.config.username.clone();
        let dsn = self.config.dsn.clone();
        let tz = self.tz;

        let mut attempt = 0u32;
        loop {
            let (u, p, d) = (user.clone(), password.clone(), dsn.clone());
            let res = tokio::task::spawn_blocking(move || {
                oracle::Connector::new(&u, &p, &d)
                    .stmt_cache_size(64)
                    .connect()
            })
            .await
            .map_err(|e| Error::Backend(format!("Oracle connect task join error: {e}")))?;
            match res {
                Ok(conn) => {
                    return tokio::task::spawn_blocking(move || {
                        init_session(&conn, tz)?;
                        Ok(conn)
                    })
                    .await
                    .map_err(|e| Error::Backend(format!("Oracle session init join error: {e}")))?;
                }
                Err(e) if attempt < CONNECT_RETRIES && is_transient_listener_error(&e) => {
                    attempt += 1;
                    tracing::warn!(dsn = %dsn, attempt, error = %e, "Oracle listener busy; retrying connect");
                    tokio::time::sleep(std::time::Duration::from_millis(200 << attempt)).await;
                }
                Err(e) => {
                    return Err(Error::Backend(format!(
                        "Oracle connect to '{dsn}' failed: {e}"
                    )));
                }
            }
        }
    }
}

/// Connect retries for transient listener refusals (about 12 s in total).
const CONNECT_RETRIES: u32 = 5;

/// ORA-12516 / ORA-12519 / ORA-12520: the listener has no handler ready right
/// now (connection bursts, dedicated server spawn rate). Safe to retry.
fn is_transient_listener_error(e: &oracle::Error) -> bool {
    e.db_error()
        .is_some_and(|d| matches!(d.code(), 12516 | 12519 | 12520))
        || ["ORA-12516", "ORA-12519", "ORA-12520"]
            .iter()
            .any(|c| e.to_string().contains(c))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn session_init_includes_nls_and_timezone() {
        let tz = parse_iana_tz("America/Los_Angeles").unwrap();
        let stmts = session_init_statements(tz);
        assert_eq!(stmts.len(), 5);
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
        cfg.timezone = "+08:00".into();
        assert!(cfg.validate().is_err());
    }
}

/// A connection is reusable only after an explicitly successful operation and cleanup.
pub struct OracleCheckout {
    conn: Arc<oracle::Connection>,
    reusable: bool,
    _pool: Option<oracle::pool::Pool>,
    tz: Tz,
}
impl OracleCheckout {
    /// Interrupt and join an expired operation before the caller starts a fallback.
    pub async fn run_timed<T: Send + 'static>(
        self,
        timeout: std::time::Duration,
        operation: impl FnOnce(&oracle::Connection) -> Result<T> + Send + 'static,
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
        operation: impl FnOnce(&oracle::Connection) -> Result<T> + Send + 'static,
    ) -> tokio::task::JoinHandle<Result<T>> {
        tokio::task::spawn_blocking(move || self.run(operation))
    }

    pub fn run<T>(mut self, operation: impl FnOnce(&oracle::Connection) -> Result<T>) -> Result<T> {
        let result = operation(&self.conn);
        self.reusable = reusable_after(
            result.is_ok(),
            || self.conn.rollback().is_ok(),
            || init_session(&self.conn, self.tz).is_ok(),
        );
        result
    }
}
impl Drop for OracleCheckout {
    fn drop(&mut self) {
        if self._pool.is_some() && !self.reusable {
            let _ = self.conn.close_with_mode(oracle::conn::CloseMode::Drop);
        }
    }
}

fn reusable_after(
    success: bool,
    rollback: impl FnOnce() -> bool,
    reset: impl FnOnce() -> bool,
) -> bool {
    success && rollback() && reset()
}
#[cfg(test)]
mod pool_return_tests {
    use super::reusable_after;
    #[test]
    fn operation_error_discards_without_returning() {
        assert!(!reusable_after(
            false,
            || panic!("must discard"),
            || panic!("must discard")
        ));
    }
    #[test]
    fn cleanup_failure_discards() {
        assert!(!reusable_after(
            true,
            || false,
            || panic!("rollback failed")
        ));
        assert!(!reusable_after(true, || true, || false));
    }
    #[test]
    fn successful_cleanup_returns_in_order() {
        let order = std::cell::Cell::new(0);
        assert!(reusable_after(
            true,
            || {
                order.set(1);
                true
            },
            || {
                assert_eq!(order.get(), 1);
                order.set(2);
                true
            }
        ));
        assert_eq!(order.get(), 2);
    }
}
