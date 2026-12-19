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
use mysql_async::{Conn, OptsBuilder, Pool};
use serde_json::Value;
use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};
use tokio::sync::Mutex;

pub const DEFAULT_DATABASE: &str = "dse_meta";
pub const DEFAULT_CHECKPOINT_TABLE: &str = "dse_checkpoint";
pub const DEFAULT_CONFIG_TABLE: &str = "dse_config";
pub const DEFAULT_CONFIG_META_TABLE: &str = "dse_config_meta";
pub const DEFAULT_REPLICATION_NUM: u32 = 1;

const MAX_KEY_LEN: usize = 256;
const GLOBAL_META_KEY: &str = "global";

/// Build `mysql_async::OptsBuilder` configured for Apache Doris FE's MySQL protocol.
///
/// Sets `prefer_socket(false)` because Doris FE rejects `mysql_async`'s default
/// localhost `SELECT @@socket` probe (`Unsupported system variable: socket`).
pub fn doris_pool_opts(
    host: impl Into<String>,
    port: u16,
    user: impl Into<String>,
    password: Option<String>,
) -> OptsBuilder {
    let mut builder = OptsBuilder::default()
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
    pub replication_num: u32,
}

impl Default for DorisMetaOptions {
    fn default() -> Self {
        Self {
            database: DEFAULT_DATABASE.to_string(),
            checkpoint_table: DEFAULT_CHECKPOINT_TABLE.to_string(),
            config_table: DEFAULT_CONFIG_TABLE.to_string(),
            config_meta_table: DEFAULT_CONFIG_META_TABLE.to_string(),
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
                \"function_column.sequence_col\" = \"config_version\"\
             )",
            self.database, self.config_meta_table, self.replication_num
        ))
    }
}

fn backend_err(e: impl std::fmt::Display) -> Error {
    Error::Backend(e.to_string())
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

/// Largest per-holder write sequence (63 bits, so `token << 63 | seq` fits a positive `LARGEINT`).
const MAX_HOLDER_SEQ: u64 = (1 << 63) - 1;

/// The `write_seq` sequence value: the fencing token in the high bits, so a higher token always
/// wins, then the holder's own write sequence, so a later write of the same holder wins.
fn write_seq(token: u64, holder_seq: u64) -> i128 {
    (i128::from(token) << 63) | i128::from(holder_seq.min(MAX_HOLDER_SEQ))
}

/// Doris-backed [`StateStore`] using a UNIQUE KEY MOW table with `write_seq` as sequence column.
#[derive(Clone)]
pub struct DorisStateStore {
    pool: Pool,
    opts: DorisMetaOptions,
    /// Whether the table has the `write_seq` column (false for tables created by older versions).
    sequenced: bool,
    /// Last holder sequence used per `(table, token)`.
    holder_seqs: Arc<std::sync::Mutex<BTreeMap<(String, u64), u64>>>,
}

impl DorisStateStore {
    /// Ensure the checkpoint table exists in `opts.database` and return the store.
    pub async fn new(pool: Pool, opts: DorisMetaOptions) -> Result<Self> {
        let ddl = opts.checkpoint_table_ddl()?;
        let mut conn = pool.get_conn().await.map_err(backend_err)?;
        conn.query_drop(ddl).await.map_err(backend_err)?;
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
        Ok(Self::build(pool, opts, sequenced))
    }

    /// Construct without running DDL (assumes the table already exists with `write_seq`).
    pub fn from_existing(pool: Pool, opts: DorisMetaOptions) -> Result<Self> {
        opts.validate()?;
        Ok(Self::build(pool, opts, true))
    }

    fn build(pool: Pool, opts: DorisMetaOptions, sequenced: bool) -> Self {
        Self {
            pool,
            opts,
            sequenced,
            holder_seqs: Arc::new(std::sync::Mutex::new(BTreeMap::new())),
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

    /// The `INSERT` for one checkpoint carrying `write_seq` (`None` for a table without the
    /// column). Exposed for integration tests that replay a delayed write.
    #[doc(hidden)]
    pub fn checkpoint_insert_sql(&self, c: &Checkpoint, write_seq: Option<i128>) -> Result<String> {
        validate_key("table", &c.table)?;
        let state_json = serde_json::to_string(&c.state).map_err(backend_err)?;
        let db = &self.opts.database;
        let tbl = &self.opts.checkpoint_table;
        let table = quote_sql_string(&c.table);
        let state = quote_sql_string(&state_json);
        Ok(match write_seq {
            Some(seq) => format!(
                "INSERT INTO `{db}`.`{tbl}` (`table_name`, `token`, `write_seq`, `state`) \
                 VALUES ({table}, {}, {seq}, {state})",
                c.token
            ),
            None => format!(
                "INSERT INTO `{db}`.`{tbl}` (`table_name`, `token`, `state`) \
                 VALUES ({table}, {}, {state})",
                c.token
            ),
        })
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

    async fn save_one(&self, c: &Checkpoint) -> Result<()> {
        validate_key("table", &c.table)?;
        let sql = self.checkpoint_insert_sql(c, self.next_write_seq_for(c))?;
        let mut conn = self.pool.get_conn().await.map_err(backend_err)?;
        conn.query_drop(sql).await.map_err(backend_err)?;
        Ok(())
    }
}

#[async_trait]
impl StateStore for DorisStateStore {
    /// Common guarantees only: Doris MOW sequence column silently discards lower-token
    /// writes on merge (read fencing), and `save_batch` writes one table per INSERT.
    fn guarantees(&self) -> StateStoreGuarantees {
        StateStoreGuarantees {
            reject_stale_writes: false,
            atomic_batch: false,
        }
    }

    async fn load(&self, table: &str) -> Result<Option<Checkpoint>> {
        validate_key("table", table)?;
        let sql = format!(
            "SELECT CAST(`token` AS STRING), `state` FROM `{}`.`{}` WHERE `table_name` = {}",
            self.opts.database,
            self.opts.checkpoint_table,
            quote_sql_string(table)
        );
        let mut conn = self.pool.get_conn().await.map_err(backend_err)?;
        let row: Option<(String, String)> = conn.query_first(sql).await.map_err(backend_err)?;
        match row {
            Some((token_str, state_str)) => {
                let token: u64 = token_str.trim().parse().map_err(|_| Error::Overflow)?;
                let state: Value = serde_json::from_str(&state_str).map_err(backend_err)?;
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
        let report = self.save_batch_report(updates).await;
        for item in report {
            item.result?;
        }
        Ok(())
    }

    async fn save_batch_report(&self, updates: &[Checkpoint]) -> Vec<TableSaveResult> {
        let mut results = Vec::with_capacity(updates.len());
        for c in updates {
            results.push(TableSaveResult {
                table: c.table.clone(),
                result: self.save_one(c).await,
            });
        }
        results
    }
}

/// Doris-backed [`ConfigStore`] for leader-memory mode (`docs/architecture.md` section 6.1).
///
/// # Single-writer concurrency assumption
/// Apache Doris does not support row-level locks or ACID multi-table transactions.
/// Optimistic concurrency (`expected: Option<u64>`) is implemented via read-check-write
/// serialized by an internal async mutex inside this store. In production, all config
/// writes MUST be forwarded to the single active leader holding this store; followers
/// read via [`ConfigStore::get`], [`ConfigStore::config_version`], and [`ConfigStore::watch`].
#[derive(Clone)]
pub struct DorisConfigStore {
    pool: Pool,
    opts: DorisMetaOptions,
    write_lock: Arc<Mutex<()>>,
}

impl DorisConfigStore {
    /// Ensure both `dse_config` and `dse_config_meta` tables exist in `opts.database`.
    pub async fn new(pool: Pool, opts: DorisMetaOptions) -> Result<Self> {
        let cfg_ddl = opts.config_table_ddl()?;
        let meta_ddl = opts.config_meta_table_ddl()?;
        let mut conn = pool.get_conn().await.map_err(backend_err)?;
        conn.query_drop(cfg_ddl).await.map_err(backend_err)?;
        conn.query_drop(meta_ddl).await.map_err(backend_err)?;
        Ok(Self {
            pool,
            opts,
            write_lock: Arc::new(Mutex::new(())),
        })
    }

    /// Construct without running DDL (assumes tables already exist).
    pub fn from_existing(pool: Pool, opts: DorisMetaOptions) -> Result<Self> {
        opts.validate()?;
        Ok(Self {
            pool,
            opts,
            write_lock: Arc::new(Mutex::new(())),
        })
    }

    pub fn options(&self) -> &DorisMetaOptions {
        &self.opts
    }

    async fn get_on_conn(&self, conn: &mut Conn, key: &str) -> Result<Option<ConfigEntry>> {
        let sql = format!(
            "SELECT CAST(`version` AS STRING), `value` FROM `{}`.`{}` WHERE `config_key` = {}",
            self.opts.database,
            self.opts.config_table,
            quote_sql_string(key)
        );
        let row: Option<(String, String)> = conn.query_first(sql).await.map_err(backend_err)?;
        match row {
            Some((ver_str, val_str)) => {
                let version: u64 = ver_str.trim().parse().map_err(|_| Error::Overflow)?;
                let value: Value = serde_json::from_str(&val_str).map_err(backend_err)?;
                Ok(Some(ConfigEntry { version, value }))
            }
            None => Ok(None),
        }
    }

    async fn config_version_on_conn(&self, conn: &mut Conn) -> Result<u64> {
        let sql = format!(
            "SELECT CAST(`config_version` AS STRING) FROM `{}`.`{}` WHERE `meta_key` = {}",
            self.opts.database,
            self.opts.config_meta_table,
            quote_sql_string(GLOBAL_META_KEY)
        );
        let row: Option<String> = conn.query_first(sql).await.map_err(backend_err)?;
        match row {
            Some(ver_str) => ver_str.trim().parse().map_err(|_| Error::Overflow),
            None => Ok(0),
        }
    }
}

#[async_trait]
impl ConfigStore for DorisConfigStore {
    async fn get(&self, key: &str) -> Result<Option<ConfigEntry>> {
        validate_key("config key", key)?;
        let mut conn = self.pool.get_conn().await.map_err(backend_err)?;
        self.get_on_conn(&mut conn, key).await
    }

    async fn put(&self, key: &str, expected: Option<u64>, value: Value) -> Result<ConfigEntry> {
        validate_key("config key", key)?;
        let _guard = self.write_lock.lock().await;
        let mut conn = self.pool.get_conn().await.map_err(backend_err)?;

        let current = self.get_on_conn(&mut conn, key).await?;
        let next_version = match (expected, current) {
            (None, None) => 1u64,
            (None, Some(_)) => return Err(Error::Conflict),
            (Some(exp), Some(cur)) if cur.version == exp => {
                exp.checked_add(1).ok_or(Error::Overflow)?
            }
            (Some(_), _) => return Err(Error::Conflict),
        };

        let cur_global = self.config_version_on_conn(&mut conn).await?;
        let next_global = cur_global.checked_add(1).ok_or(Error::Overflow)?;
        let value_json = serde_json::to_string(&value).map_err(backend_err)?;

        let insert_entry = format!(
            "INSERT INTO `{}`.`{}` (`config_key`, `version`, `value`) VALUES ({}, {}, {})",
            self.opts.database,
            self.opts.config_table,
            quote_sql_string(key),
            next_version,
            quote_sql_string(&value_json)
        );
        conn.query_drop(insert_entry).await.map_err(backend_err)?;

        let insert_meta = format!(
            "INSERT INTO `{}`.`{}` (`meta_key`, `config_version`) VALUES ({}, {})",
            self.opts.database,
            self.opts.config_meta_table,
            quote_sql_string(GLOBAL_META_KEY),
            next_global
        );
        conn.query_drop(insert_meta).await.map_err(backend_err)?;

        Ok(ConfigEntry {
            version: next_version,
            value,
        })
    }

    async fn config_version(&self) -> Result<u64> {
        let mut conn = self.pool.get_conn().await.map_err(backend_err)?;
        self.config_version_on_conn(&mut conn).await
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
}
