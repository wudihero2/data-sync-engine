//! Shadow table lifecycle and atomic swap on Doris (`SwapTarget`, design 7.1 / 8.1).
//!
//! * `prepare_shadow` creates `raw.{table}__shadow` with `CREATE TABLE ... LIKE` the live
//!   table. An existing shadow is dropped first unless it is a backup still inside its
//!   retention window, which is an error.
//! * `swap_shadow` runs `ALTER TABLE raw.X REPLACE WITH TABLE X__shadow PROPERTIES('swap'='true')`.
//!   The caller must hold the engine's exclusive `WriteGate`. Before swapping, this client's
//!   HTTP loads into both tables are drained ([`Doris::drain_table`]) and every two-phase
//!   transaction on either table that is still precommitted is settled through a
//!   [`TxnResolver`] (commit or abort); the swap then waits until no transaction for those
//!   tables is still preparing, precommitted or committed-but-unpublished. Stage 0 spike 3
//!   showed that a load in flight across a swap is silently lost.
//! * Before the swap, copy the live comment to the new table and mark the old table for
//!   retention. Both comments travel with their physical tables across the atomic swap.
//! * `drop_shadow` drops the shadow unless it is a backup whose retention has not expired.
//!
//! Transactions are matched to a table by the Stream Load label `{table}_{batch}_{uuid}` that
//! [`Doris::load`] assigns.
use crate::{
    Doris,
    apply::{Bindings, TableBinding, map_missing},
    ddl::{TableDdl, auto_partition_clause, same_partition},
    sql::qualified,
};
use async_trait::async_trait;
use dse_core::{Error, Result, meta_columns::MetaColumn};
use dse_engine::traits::{
    BackupRetention, RawTarget, RestoreSwap, ShadowMarker, SwapReceipt, SwapTarget,
};
use mysql_async::{Row, prelude::Queryable};
use std::{
    sync::Arc,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

fn err(e: impl std::fmt::Display) -> Error {
    Error::Backend(e.to_string())
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_millis() as u64)
}

const BACKUP_TAG: &str = "dse:backup";
const PREPARED_SWAP: &str = " dse_swap_prepared=true";

/// The backup marker COMMENT for a swapped-out table.
pub fn backup_comment(r: &BackupRetention) -> String {
    format!(
        "{BACKUP_TAG}=true table={} swapped_at_ms={} retain_until_ms={}",
        r.table, r.swapped_at_ms, r.retain_until_ms
    )
}

/// Parse a backup marker COMMENT; `None` when the comment is not one.
pub fn parse_backup_comment(comment: &str) -> Option<BackupRetention> {
    let rest = comment.strip_prefix(BACKUP_TAG)?;
    let (mut table, mut swapped, mut retain) = (None, None, None);
    for part in rest.split_whitespace() {
        match part.split_once('=')? {
            ("of" | "table", v) => table = Some(v.to_string()),
            ("swapped_at_ms", v) => swapped = v.parse().ok(),
            ("retain_until_ms", v) => retain = v.parse().ok(),
            _ => {}
        }
    }
    Some(BackupRetention {
        table: table?,
        swapped_at_ms: swapped?,
        retain_until_ms: retain?,
    })
}

/// The backup marker in a Shadow COMMENT that belongs to `table`, with its
/// `dse_swap_prepared=true` flag. A marker of another table is not evidence for this one.
pub fn shadow_marker_of(comment: &str, table: &str) -> Option<ShadowMarker> {
    let retention = parse_backup_comment(comment).filter(|r| r.table == table)?;
    Some(ShadowMarker {
        retention,
        prepared: comment.ends_with(PREPARED_SWAP),
    })
}

const RESTORE_OF: &str = "restore_of_ms";

/// The marker of the table a `RestoreBackup` swapped out: a backup marker plus
/// `restore_of_ms`, the `swapped_at_ms` of the backup it put back.
pub fn restore_comment(r: &BackupRetention, of_swapped_at_ms: u64) -> String {
    format!("{} {RESTORE_OF}={of_swapped_at_ms}", backup_comment(r))
}

/// `restore_of_ms` of a marker written by [`restore_comment`].
pub fn parse_restore_of(comment: &str) -> Option<u64> {
    parse_backup_comment(comment)?;
    comment.split_whitespace().find_map(|p| {
        p.strip_prefix(RESTORE_OF)
            .and_then(|v| v.strip_prefix('='))
            .and_then(|v| v.parse().ok())
    })
}

/// Where an interrupted or finished [`SwapTarget::restore_backup`] stands, read from the
/// comments of Live and Shadow (they travel with the physical tables across the swap).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RestoreStage {
    /// Shadow holds the backup; Live is the ordinary table.
    NotStarted,
    /// Live carries the restore marker; the swap has not run.
    Marked,
    /// Swapped: Live is the backup (still marked), Shadow carries the restore marker.
    Swapped,
    /// Live has its ordinary comment again; Shadow carries the restore marker.
    Done,
}

/// Classify the comments for a restore of the backup `of` at `restored_at`. `NotFound` when
/// Shadow is missing; `Conflict` for any other layout (another backup, another restore).
pub fn restore_stage(
    live: &str,
    shadow: Option<&str>,
    table: &str,
    of: u64,
    restored_at: u64,
) -> Result<RestoreStage> {
    let shadow = shadow.ok_or(Error::NotFound)?;
    let restore_marker = |c: &str| {
        parse_backup_comment(c).is_some_and(|r| r.table == table && r.swapped_at_ms == restored_at)
            && parse_restore_of(c) == Some(of)
    };
    let backup_of = |c: &str| {
        parse_backup_comment(c).is_some_and(|r| r.table == table && r.swapped_at_ms == of)
    };
    let plain = |c: &str| parse_backup_comment(c).is_none();
    Ok(if restore_marker(shadow) && plain(live) {
        RestoreStage::Done
    } else if restore_marker(shadow) && backup_of(live) {
        RestoreStage::Swapped
    } else if restore_marker(live) && backup_of(shadow) {
        RestoreStage::Marked
    } else if backup_of(shadow) && plain(live) {
        RestoreStage::NotStarted
    } else if parse_backup_comment(shadow).is_none() {
        // Shadow is a plain shadow (a rebuild in progress), not a backup.
        return Err(Error::NotFound);
    } else {
        return Err(Error::Conflict);
    })
}

/// `LIKE` pattern matching names that start with `prefix` (`\`, `%` and `_` escaped).
pub fn like_prefix(prefix: &str) -> String {
    let mut out = String::with_capacity(prefix.len() + 8);
    for c in prefix.chars() {
        if matches!(c, '\\' | '%' | '_') {
            out.push('\\');
        }
        out.push(c);
    }
    out.push('%');
    out
}

/// Archived backups listed per expiry pass at most (`information_schema` rows).
pub const EXPIRY_LIST_LIMIT: usize = 64;

/// Information schema query of a table's archived backups: fixed shape, two bind parameters
/// (database, `LIKE` prefix), at most [`EXPIRY_LIST_LIMIT`] rows.
pub fn archived_backups_sql() -> String {
    format!(
        "SELECT TABLE_NAME, TABLE_COMMENT FROM information_schema.tables WHERE TABLE_SCHEMA = ? \
         AND TABLE_TYPE = 'BASE TABLE' AND TABLE_NAME LIKE ? ORDER BY TABLE_NAME LIMIT {EXPIRY_LIST_LIMIT}"
    )
}

/// The expired backups among `shadow` (the `{table}__shadow` comment) and `archives`
/// (`(name, comment)` of `{table}__backup_{32 hex}` tables), at most `max_drops`, oldest expiry
/// first. Only markers of `raw_table` count; an unexpired backup is never listed.
pub fn expired_backups(
    table: &str,
    raw_table: &str,
    shadow_table: &str,
    shadow: Option<&str>,
    archives: &[(String, String)],
    now_ms: u64,
    max_drops: usize,
) -> Vec<BackupDrop> {
    let prefix = format!("{raw_table}__backup_");
    let mut out: Vec<BackupDrop> = archives
        .iter()
        .filter(|(name, _)| {
            name.strip_prefix(&prefix).is_some_and(|suffix| {
                suffix.len() == 32 && suffix.bytes().all(|c| c.is_ascii_hexdigit())
            })
        })
        .filter_map(|(name, comment)| {
            let r = parse_backup_comment(comment)?;
            (r.table == raw_table && r.retain_until_ms <= now_ms).then(|| BackupDrop {
                table: table.into(),
                archive: name.clone(),
                expiry_ms: r.retain_until_ms,
                reason: "retention expired (automatic expiry)".into(),
            })
        })
        .collect();
    if let Some(r) = shadow.and_then(parse_backup_comment)
        && r.table == raw_table
        && r.retain_until_ms <= now_ms
    {
        out.push(BackupDrop {
            table: table.into(),
            archive: shadow_table.into(),
            expiry_ms: r.retain_until_ms,
            reason: "shadow retention expired (automatic expiry)".into(),
        });
    }
    out.sort_by_key(|d| d.expiry_ms);
    out.truncate(max_drops);
    out
}

fn interrupted_swap_comment<'a>(
    live: &str,
    shadow: Option<&'a str>,
    table: &str,
) -> Result<Option<&'a str>> {
    if !live.ends_with(PREPARED_SWAP) {
        return Ok(None);
    }
    if parse_backup_comment(live).is_some_and(|r| r.table == table)
        && let Some(comment) = shadow.filter(|c| parse_backup_comment(c).is_none())
    {
        return Ok(Some(comment));
    }
    Err(Error::Conflict)
}

fn literal(s: &str) -> String {
    format!("'{}'", s.replace('\\', "\\\\").replace('\'', "''"))
}

/// Golden SQL for the swap statements.
pub fn prepare_shadow_sql(b: &TableBinding) -> Result<String> {
    Ok(format!(
        "CREATE TABLE {} LIKE {}",
        b.raw(RawTarget::Shadow)?,
        b.raw(RawTarget::Live)?
    ))
}
/// Comment that tags a prepared shadow with its snapshot generation (a resumed snapshot keeps
/// only a shadow carrying the generation its progress record names; a swap overwrites it).
pub fn shadow_job_comment(table: &str, generation: &str) -> String {
    format!("dse-snapshot-job:{table}:{generation}")
}
pub fn swap_sql(b: &TableBinding) -> Result<String> {
    Ok(format!(
        "ALTER TABLE {} REPLACE WITH TABLE {} PROPERTIES('swap' = 'true')",
        b.raw(RawTarget::Live)?,
        crate::sql::identifier(&b.shadow_table())?
    ))
}
pub fn comment_sql(b: &TableBinding, target: RawTarget, comment: &str) -> Result<String> {
    Ok(format!(
        "ALTER TABLE {} MODIFY COMMENT {}",
        b.raw(target)?,
        literal(comment)
    ))
}
pub fn count_live_sql(b: &TableBinding, target: RawTarget) -> Result<String> {
    Ok(format!(
        "SELECT COUNT(*) FROM {} WHERE {} = 0",
        b.raw(target)?,
        crate::sql::identifier(b.schema.meta_name(MetaColumn::IsDeleted))?
    ))
}

/// One two-phase Stream Load transaction found on a table before a swap.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OpenTxn {
    pub id: u64,
    pub label: String,
    /// Physical table the label belongs to.
    pub table: String,
    /// Doris `TransactionStatus` (`PREPARE`, `PRECOMMITTED`, `COMMITTED`).
    pub status: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TxnDecision {
    Commit,
    Abort,
}

/// Decides what happens to a precommitted transaction found before a swap. The engine knows
/// whether the batch behind the label was checkpointed (commit) or will be resent (abort).
#[async_trait]
pub trait TxnResolver: Send + Sync {
    async fn decide(&self, txn: &OpenTxn) -> Result<TxnDecision>;
}

/// Resolver that gives every precommitted transaction the same decision.
pub struct Always(pub TxnDecision);

#[async_trait]
impl TxnResolver for Always {
    async fn decide(&self, _txn: &OpenTxn) -> Result<TxnDecision> {
        Ok(self.0)
    }
}

/// Whether `label` was produced by [`Doris::load`] for `table`: `{table}_{digits}_{32 hex}`.
pub fn label_matches(label: &str, table: &str) -> bool {
    let Some(rest) = label.strip_prefix(table).and_then(|r| r.strip_prefix('_')) else {
        return false;
    };
    let Some((batch, id)) = rest.split_once('_') else {
        return false;
    };
    !batch.is_empty()
        && batch.bytes().all(|c| c.is_ascii_digit())
        && id.len() == 32
        && id.bytes().all(|c| c.is_ascii_hexdigit())
}

/// Durable audit payload returned to the pipeline for retention-driven drops.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct BackupDrop {
    pub table: String,
    pub archive: String,
    pub expiry_ms: u64,
    pub reason: String,
}
/// What to do with a backup drop whose intent was recorded but whose receipt is missing.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReconcileAction {
    /// The planned backup no longer exists (the name is free or held by another table):
    /// record the receipt.
    Gone,
    /// The planned backup is still there and expired: drop it, then record the receipt.
    Drop,
    /// The planned backup is still there and not expired: leave the intent pending.
    Keep,
}

/// Outcome of [`DorisSwapTarget::reconcile_backup_drop`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ReconcileOutcome {
    Gone,
    Dropped,
    Kept,
}

/// Decide a pending drop from the table's current COMMENT (`None`: no such table). Only the
/// exact backup in the intent (same name, marker for `raw_table` and same expiry) is ever
/// dropped; a table that merely reuses the name (a later shadow) means the planned one is gone.
pub fn reconcile_action(
    current_comment: Option<&str>,
    raw_table: &str,
    record: &BackupDrop,
    now_ms: u64,
) -> ReconcileAction {
    let Some(retention) = current_comment.and_then(parse_backup_comment) else {
        return ReconcileAction::Gone;
    };
    if retention.table != raw_table || retention.retain_until_ms != record.expiry_ms {
        return ReconcileAction::Gone;
    }
    if retention.retain_until_ms <= now_ms {
        ReconcileAction::Drop
    } else {
        ReconcileAction::Keep
    }
}

#[derive(Debug, Clone, Default)]
pub struct BackupRotation {
    pub table: String,
    pub drops: Vec<BackupDrop>,
    pub archive_name: Option<String>,
    pub shadow_comment: Option<String>,
}

/// [`SwapTarget`] on a real Doris cluster.
pub struct DorisSwapTarget {
    doris: Doris,
    bindings: Bindings,
    resolver: Arc<dyn TxnResolver>,
    retention: Duration,
    settle_timeout: Duration,
    layouts: Arc<std::sync::RwLock<std::collections::HashMap<String, ShadowLayout>>>,
}

/// The configured raw layout of one table, registered when its DDL is bound
/// ([`DorisSwapTarget::register_layout`]).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ShadowLayout {
    /// `CREATE TABLE <shadow> (...)` with the configured layout ([`TableDdl::shadow_sql`]).
    pub create_sql: String,
    /// The configured `AUTO PARTITION` clause (`None`: unpartitioned).
    pub partition: Option<String>,
}

impl ShadowLayout {
    pub fn of(ddl: &TableDdl) -> Result<Self> {
        Ok(Self {
            create_sql: ddl.shadow_sql()?,
            partition: ddl.raw_partition_clause()?,
        })
    }

    /// The statement that creates the shadow for a live table whose `SHOW CREATE TABLE` is
    /// `live_create`: `None` (use `CREATE TABLE ... LIKE`) when the live partitioning already
    /// matches, else [`Self::create_sql`], which re-lays the table out at this DataInit.
    pub fn relayout_sql(&self, live_create: &str) -> Option<String> {
        let have = auto_partition_clause(live_create);
        (!same_partition(self.partition.as_deref(), have.as_deref()))
            .then(|| self.create_sql.clone())
    }
}

impl DorisSwapTarget {
    pub fn new(
        doris: Doris,
        bindings: Bindings,
        resolver: Arc<dyn TxnResolver>,
        retention: Duration,
    ) -> Self {
        Self {
            doris,
            bindings,
            resolver,
            retention,
            settle_timeout: Duration::from_secs(60),
            layouts: Arc::default(),
        }
    }

    /// Record the configured raw layout of `ddl`'s table; [`SwapTarget::prepare_shadow`] uses
    /// it when the live table is partitioned differently.
    pub fn register_layout(&self, ddl: &TableDdl) -> Result<()> {
        let layout = ShadowLayout::of(ddl)?;
        self.layouts
            .write()
            .map_err(|_| err("layouts poisoned"))?
            .insert(ddl.binding.schema.table.clone(), layout);
        Ok(())
    }

    fn layout(&self, table: &str) -> Option<ShadowLayout> {
        self.layouts.read().ok()?.get(table).cloned()
    }

    pub fn with_settle_timeout(mut self, timeout: Duration) -> Self {
        self.settle_timeout = timeout;
        self
    }

    async fn first_u64(&self, sql: String) -> Result<u64> {
        let mut conn = self.doris.sql.get_conn().await.map_err(err)?;
        let v: Option<u64> = conn.query_first(sql).await.map_err(map_missing)?;
        Ok(v.unwrap_or(0))
    }

    async fn exec(&self, sql: String) -> Result<()> {
        let mut conn = self.doris.sql.get_conn().await.map_err(err)?;
        conn.query_drop(sql).await.map_err(map_missing)
    }

    /// Table COMMENT, or `None` when the table does not exist.
    pub async fn table_comment(&self, db: &str, table: &str) -> Result<Option<String>> {
        let mut conn = self.doris.sql.get_conn().await.map_err(err)?;
        let row: Option<Option<String>> = conn
            .exec_first(
                "SELECT TABLE_COMMENT FROM information_schema.tables \
                 WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ?",
                (db, table),
            )
            .await
            .map_err(err)?;
        Ok(row.map(Option::unwrap_or_default))
    }

    /// Retention marker of the shadow table, if it is a swapped-out backup.
    pub async fn backup_retention(&self, table: &str) -> Result<Option<BackupRetention>> {
        let b = self.bindings.get(table)?;
        Ok(self
            .table_comment(&b.raw_db, &b.shadow_table())
            .await?
            .as_deref()
            .and_then(parse_backup_comment))
    }

    /// Plan only: the caller must durably audit every drop before executing this plan.
    pub async fn plan_backup_rotation(&self, table: &str) -> Result<BackupRotation> {
        let b = self.bindings.get(table)?;
        let max = std::env::var("DSE_DORIS_MAX_ARCHIVED_BACKUPS")
            .unwrap_or_else(|_| "1".into())
            .parse::<usize>()
            .map_err(|_| Error::InvalidInput("invalid archive count".into()))?;
        let shadow_comment = self.table_comment(&b.raw_db, &b.shadow_table()).await?;
        let shadow = shadow_comment.as_deref().and_then(parse_backup_comment);
        let mut conn = self.doris.sql.get_conn().await.map_err(err)?;
        let rows: Vec<(String, String)> = conn.exec("SELECT TABLE_NAME,TABLE_COMMENT FROM information_schema.tables WHERE TABLE_SCHEMA=? AND TABLE_TYPE='BASE TABLE'", (&b.raw_db,)).await.map_err(err)?;
        let prefix = format!("{}__backup_", b.raw_table);
        let mut archives = Vec::new();
        for (name, comment) in rows {
            if name.strip_prefix(&prefix).is_some_and(|suffix| {
                suffix.len() == 32 && suffix.bytes().all(|c| c.is_ascii_hexdigit())
            }) && let Some(retention) = parse_backup_comment(&comment)
                && retention.table == b.raw_table
            {
                archives.push((name, retention));
            }
        }
        let now = now_ms();
        let mut plan = BackupRotation {
            table: table.into(),
            shadow_comment,
            ..Default::default()
        };
        let retained = archives
            .iter()
            .filter(|(_, r)| r.retain_until_ms > now)
            .count();
        if shadow.as_ref().is_some_and(|r| r.retain_until_ms > now) && retained >= max {
            return Err(Error::InvalidInput("archive limit reached by unexpired backups; wait for retention expiry before DataInit".into()));
        }
        for (name, retention) in archives {
            if retention.retain_until_ms <= now {
                plan.drops.push(BackupDrop {
                    table: table.into(),
                    archive: name,
                    expiry_ms: retention.retain_until_ms,
                    reason: "retention expired".into(),
                });
            }
        }
        if let Some(retention) = shadow {
            if retention.table != b.raw_table {
                return Err(Error::Conflict);
            }
            if retention.retain_until_ms <= now {
                plan.drops.push(BackupDrop {
                    table: table.into(),
                    archive: b.shadow_table(),
                    expiry_ms: retention.retain_until_ms,
                    reason: "shadow retention expired".into(),
                });
            } else {
                plan.archive_name = Some(format!("{}{}", prefix, uuid::Uuid::new_v4().simple()));
            }
        }
        Ok(plan)
    }

    /// Plan only the drops of expired backups (Shadow and archives) of `table`, at most
    /// `max_drops`. Never archives and never refuses: automatic expiry (GO-03) runs without a
    /// DataInit. Two information-schema reads, the archive list bounded by
    /// [`EXPIRY_LIST_LIMIT`]. The caller audits every drop before executing the plan.
    pub async fn plan_backup_expiry(
        &self,
        table: &str,
        max_drops: usize,
    ) -> Result<BackupRotation> {
        let b = self.bindings.get(table)?;
        let shadow_comment = self.table_comment(&b.raw_db, &b.shadow_table()).await?;
        let mut conn = self.doris.sql.get_conn().await.map_err(err)?;
        let archives: Vec<(String, String)> = conn
            .exec(
                archived_backups_sql(),
                (&b.raw_db, like_prefix(&format!("{}__backup_", b.raw_table))),
            )
            .await
            .map_err(err)?;
        Ok(BackupRotation {
            table: table.into(),
            drops: expired_backups(
                table,
                &b.raw_table,
                &b.shadow_table(),
                shadow_comment.as_deref(),
                &archives,
                now_ms(),
                max_drops,
            ),
            archive_name: None,
            shadow_comment,
        })
    }

    pub async fn execute_backup_rotation(&self, plan: &BackupRotation) -> Result<Vec<BackupDrop>> {
        let b = self.bindings.get(&plan.table)?;
        self.recover_live_comment(&b).await?;
        if self.table_comment(&b.raw_db, &b.shadow_table()).await? != plan.shadow_comment {
            return Err(Error::Conflict);
        }
        let mut dropped = Vec::new();
        for record in &plan.drops {
            let comment = self
                .table_comment(&b.raw_db, &record.archive)
                .await?
                .ok_or(Error::Conflict)?;
            let retention = parse_backup_comment(&comment).ok_or(Error::Conflict)?;
            if retention.table != b.raw_table
                || retention.retain_until_ms != record.expiry_ms
                || retention.retain_until_ms > now_ms()
            {
                return Err(Error::Conflict);
            }
            tracing::warn!(table = %plan.table, archive = %record.archive, expiry_ms = record.expiry_ms, reason = %record.reason, "audited backup drop starting");
            self.exec(format!(
                "DROP TABLE {}",
                qualified(&b.raw_db, &record.archive)?
            ))
            .await?;
            dropped.push(record.clone());
            tracing::warn!(table = %plan.table, archive = %record.archive, "audited backup drop completed");
        }
        if let Some(name) = &plan.archive_name {
            self.exec(format!(
                "ALTER TABLE {} RENAME {}",
                b.raw(RawTarget::Shadow)?,
                crate::sql::identifier(name)?
            ))
            .await?;
        }
        Ok(dropped)
    }

    /// Reconcile one planned drop that has no receipt (a crash during
    /// [`Self::execute_backup_rotation`]). Drops the table only when it is still exactly
    /// the planned, expired backup; see [`reconcile_action`].
    pub async fn reconcile_backup_drop(&self, record: &BackupDrop) -> Result<ReconcileOutcome> {
        let b = self.bindings.get(&record.table)?;
        let comment = self.table_comment(&b.raw_db, &record.archive).await?;
        match reconcile_action(comment.as_deref(), &b.raw_table, record, now_ms()) {
            ReconcileAction::Gone => Ok(ReconcileOutcome::Gone),
            ReconcileAction::Keep => Ok(ReconcileOutcome::Kept),
            ReconcileAction::Drop => {
                tracing::warn!(table = %record.table, archive = %record.archive, expiry_ms = record.expiry_ms, reason = %record.reason, "reconciling interrupted backup drop");
                self.exec(format!(
                    "DROP TABLE IF EXISTS {}",
                    qualified(&b.raw_db, &record.archive)?
                ))
                .await?;
                Ok(ReconcileOutcome::Dropped)
            }
        }
    }

    /// Drop the shadow unless it is a backup still inside its retention window.
    async fn drop_unretained(&self, b: &TableBinding) -> Result<()> {
        self.recover_live_comment(b).await?;
        let Some(comment) = self.table_comment(&b.raw_db, &b.shadow_table()).await? else {
            return Ok(());
        };
        if let Some(r) = parse_backup_comment(&comment)
            && r.retain_until_ms > now_ms()
        {
            return Err(Error::InvalidInput(format!(
                "{} is a backup of {} retained until {} ms",
                b.shadow_table(),
                r.table,
                r.retain_until_ms
            )));
        }
        self.exec(format!(
            "DROP TABLE IF EXISTS {}",
            b.raw(RawTarget::Shadow)?
        ))
        .await
    }

    /// A marker still on Live means the swap did not happen. Recover the original
    /// comment from the prepared shadow before replacing or dropping that shadow.
    async fn recover_live_comment(&self, b: &TableBinding) -> Result<()> {
        let live = self
            .table_comment(&b.raw_db, &b.raw_table)
            .await?
            .ok_or(Error::NotFound)?;
        if live.ends_with(PREPARED_SWAP) {
            let shadow = self.table_comment(&b.raw_db, &b.shadow_table()).await?;
            if let Some(original) =
                interrupted_swap_comment(&live, shadow.as_deref(), &b.raw_table)?
            {
                self.exec(comment_sql(b, RawTarget::Live, original)?)
                    .await?;
            }
        }
        Ok(())
    }

    /// Transactions on `tables` in `db` that are not finished yet.
    pub async fn open_transactions(&self, db: &str, tables: &[String]) -> Result<Vec<OpenTxn>> {
        let mut conn = self.doris.sql.get_conn().await.map_err(err)?;
        let dbs: Vec<Row> = conn.query("SHOW PROC '/transactions'").await.map_err(err)?;
        let Some(db_id) = dbs.iter().find_map(|r| {
            (r.get_opt::<String, _>("DbName")?.ok()? == db)
                .then(|| r.get_opt::<String, _>("DbId")?.ok())
                .flatten()
        }) else {
            return Ok(Vec::new());
        };
        if !db_id.bytes().all(|c| c.is_ascii_digit()) {
            return Err(err(format!("unexpected DbId {db_id}")));
        }
        let db_id: u64 = db_id
            .parse()
            .map_err(|_| err(format!("unexpected DbId {db_id}")))?;
        let rows: Vec<Row> = conn
            .query(format!("SHOW PROC '/transactions/{db_id}/running'"))
            .await
            .map_err(err)?;
        let mut out = Vec::new();
        for r in rows {
            let get = |name: &str| r.get_opt::<String, _>(name).and_then(|v| v.ok());
            let (Some(id), Some(label), Some(status)) =
                (get("TransactionId"), get("Label"), get("TransactionStatus"))
            else {
                continue;
            };
            // `label_matches` on `X` also rejects `X__shadow_...`: its batch part is not digits.
            if let Some(table) = tables.iter().find(|t| label_matches(&label, t)) {
                out.push(OpenTxn {
                    id: id.parse().map_err(err)?,
                    label,
                    table: table.clone(),
                    status,
                });
            }
        }
        Ok(out)
    }

    /// Commit or abort every precommitted transaction on the tables and wait until no
    /// transaction on them is still running.
    pub async fn settle_transactions(&self, db: &str, tables: &[String]) -> Result<Vec<OpenTxn>> {
        let deadline = Instant::now() + self.settle_timeout;
        let mut settled = Vec::new();
        loop {
            let open = self.open_transactions(db, tables).await?;
            if open.is_empty() {
                return Ok(settled);
            }
            for txn in open.iter().filter(|t| t.status == "PRECOMMITTED") {
                let decision = self.resolver.decide(txn).await?;
                self.doris
                    .finish_transaction(db, txn.id, decision == TxnDecision::Commit)
                    .await?;
                settled.push(txn.clone());
            }
            if Instant::now() >= deadline {
                return Err(Error::Backend(format!(
                    "transactions still open on {db}.{tables:?} after {:?}: {open:?}",
                    self.settle_timeout
                )));
            }
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
    }
}

tokio::task_local! {
    static SWAP_RETENTION_DEADLINE_MS: u64;
}

/// Carry a job's deadline through the engine's object-safe swap interface.
pub async fn with_swap_retention_deadline<T>(
    deadline_ms: u64,
    swap: impl std::future::Future<Output = T>,
) -> T {
    SWAP_RETENTION_DEADLINE_MS.scope(deadline_ms, swap).await
}

fn swap_retention_deadline(swapped_at_ms: u64, default: Duration) -> u64 {
    SWAP_RETENTION_DEADLINE_MS
        .try_with(|deadline| *deadline)
        .unwrap_or_else(|_| dse_engine::traits::retention_deadline_ms(swapped_at_ms, default))
}

#[async_trait]
impl SwapTarget for DorisSwapTarget {
    async fn prepare_shadow(&self, table: &str) -> Result<()> {
        let b = self.bindings.get(table)?;
        self.drop_unretained(&b).await?;
        if let Some(layout) = self.layout(table) {
            let mut conn = self.doris.sql.get_conn().await.map_err(err)?;
            let live: Option<(String, String)> = conn
                .query_first(format!("SHOW CREATE TABLE {}", b.raw(RawTarget::Live)?))
                .await
                .map_err(map_missing)?;
            drop(conn);
            let relayout = live.and_then(|(_, create)| layout.relayout_sql(&create));
            if let Some(sql) = relayout {
                tracing::warn!(table, partition = ?layout.partition,
                    "raw partitioning differs from the configured layout; this DataInit \
                     creates the shadow with the configured layout");
                return self.exec(sql).await;
            }
        }
        self.exec(prepare_shadow_sql(&b)?).await
    }

    async fn prepare_shadow_for_job(
        &self,
        table: &str,
        keep: Option<&str>,
        generation: &str,
    ) -> Result<bool> {
        let b = self.bindings.get(table)?;
        if let Some(keep) = keep {
            self.recover_live_comment(&b).await?;
            let want = shadow_job_comment(&b.raw_table, keep);
            if self
                .table_comment(&b.raw_db, &b.shadow_table())
                .await?
                .as_deref()
                == Some(&want)
            {
                return Ok(true);
            }
        }
        self.prepare_shadow(table).await?;
        // A crash before the tag leaves an untagged shadow: the retry recreates it.
        let tag = shadow_job_comment(&b.raw_table, generation);
        self.exec(comment_sql(&b, RawTarget::Shadow, &tag)?).await?;
        Ok(false)
    }

    async fn count_rows(&self, table: &str, target: RawTarget) -> Result<u64> {
        let b = self.bindings.get(table)?;
        self.first_u64(count_live_sql(&b, target)?).await
    }

    async fn swap_shadow(&self, table: &str) -> Result<SwapReceipt> {
        self.swap_shadow_at(table, now_ms()).await
    }

    async fn shadow_marker(&self, table: &str) -> Result<Option<ShadowMarker>> {
        let b = self.bindings.get(table)?;
        Ok(self
            .table_comment(&b.raw_db, &b.shadow_table())
            .await?
            .and_then(|c| shadow_marker_of(&c, &b.raw_table)))
    }

    async fn swap_shadow_at(&self, table: &str, swapped_at_ms: u64) -> Result<SwapReceipt> {
        let b = self.bindings.get(table)?;
        let shadow = b.shadow_table();
        // Lock order: live name sorts before `{live}__shadow`.
        let _live = self.doris.drain_table(&b.raw_db, &b.raw_table).await;
        let _shadow = self.doris.drain_table(&b.raw_db, &shadow).await;
        self.settle_transactions(&b.raw_db, &[b.raw_table.clone(), shadow.clone()])
            .await?;
        self.recover_live_comment(&b).await?;
        let shadow_comment = self
            .table_comment(&b.raw_db, &shadow)
            .await?
            .ok_or(Error::NotFound)?;
        if parse_backup_comment(&shadow_comment).is_some() {
            return Err(Error::Conflict);
        }
        let live_comment = self
            .table_comment(&b.raw_db, &b.raw_table)
            .await?
            .ok_or(Error::NotFound)?;
        let retention = BackupRetention {
            table: b.raw_table.clone(),
            swapped_at_ms,
            retain_until_ms: swap_retention_deadline(swapped_at_ms, self.retention),
        };
        self.exec(comment_sql(&b, RawTarget::Shadow, &live_comment)?)
            .await?;
        let staged = format!("{}{PREPARED_SWAP}", backup_comment(&retention));
        self.exec(comment_sql(&b, RawTarget::Live, &staged)?)
            .await?;
        // A failed call may have committed. Leave the comments in place so recovery
        // can distinguish the two physical layouts by where the marker ended up.
        self.exec(swap_sql(&b)?).await?;
        Ok(SwapReceipt {
            table: table.to_string(),
            live_rows_after_swap: self.count_rows(table, RawTarget::Live).await?,
            backup_rows_in_shadow: self.count_rows(table, RawTarget::Shadow).await?,
        })
    }

    async fn drop_shadow(&self, table: &str) -> Result<()> {
        let b = self.bindings.get(table)?;
        self.drop_unretained(&b).await
    }

    async fn restore_backup(&self, req: &RestoreSwap) -> Result<SwapReceipt> {
        let b = self.bindings.get(&req.table)?;
        let shadow = b.shadow_table();
        let _live = self.doris.drain_table(&b.raw_db, &b.raw_table).await;
        let _shadow = self.doris.drain_table(&b.raw_db, &shadow).await;
        self.settle_transactions(&b.raw_db, &[b.raw_table.clone(), shadow.clone()])
            .await?;
        let live_comment = self
            .table_comment(&b.raw_db, &b.raw_table)
            .await?
            .ok_or(Error::NotFound)?;
        let shadow_comment = self.table_comment(&b.raw_db, &shadow).await?;
        let stage = restore_stage(
            &live_comment,
            shadow_comment.as_deref(),
            &b.raw_table,
            req.of_swapped_at_ms,
            req.restored_at_ms,
        )?;
        let marker = restore_comment(
            &BackupRetention {
                table: b.raw_table.clone(),
                swapped_at_ms: req.restored_at_ms,
                retain_until_ms: req.restored_at_ms.saturating_add(req.retention_ms),
            },
            req.of_swapped_at_ms,
        );
        // Each step leaves a layout `restore_stage` recognizes, so a retry finishes the job.
        if stage == RestoreStage::NotStarted {
            self.exec(comment_sql(&b, RawTarget::Live, &marker)?)
                .await?;
        }
        if matches!(stage, RestoreStage::NotStarted | RestoreStage::Marked) {
            self.exec(swap_sql(&b)?).await?;
        }
        if stage != RestoreStage::Done {
            self.exec(comment_sql(&b, RawTarget::Live, &req.live_comment)?)
                .await?;
        }
        Ok(SwapReceipt {
            table: req.table.clone(),
            live_rows_after_swap: self.count_rows(&req.table, RawTarget::Live).await?,
            backup_rows_in_shadow: self.count_rows(&req.table, RawTarget::Shadow).await?,
        })
    }
}

impl DorisSwapTarget {
    /// Comment of the live table (the restored table gets it back), `NotFound` if missing.
    pub async fn live_comment(&self, table: &str) -> Result<String> {
        let b = self.bindings.get(table)?;
        self.table_comment(&b.raw_db, &b.raw_table)
            .await?
            .ok_or(Error::NotFound)
    }
}

/// `db.table` of the shadow, for logs and errors.
pub fn shadow_name(b: &TableBinding) -> Result<String> {
    qualified(&b.raw_db, &b.shadow_table())
}

#[cfg(test)]
mod tests {
    /// A configured partitioning the live table lacks (or a removed one) makes DataInit
    /// create the shadow from the configured DDL; a matching one keeps `CREATE TABLE LIKE`.
    #[tokio::test]
    async fn backup_marker_uses_the_job_deadline_instead_of_the_sink_default() {
        let start = 1_000;
        let deadline = start + 7 * 24 * 60 * 60 * 1_000;
        let default = Duration::from_secs(72 * 60 * 60);
        let marker = with_swap_retention_deadline(deadline, async {
            backup_comment(&BackupRetention {
                table: "orders".into(),
                swapped_at_ms: start,
                retain_until_ms: swap_retention_deadline(start, default),
            })
        })
        .await;
        assert_eq!(
            parse_backup_comment(&marker).unwrap().retain_until_ms,
            deadline
        );
        assert_eq!(
            swap_retention_deadline(start, default),
            start + 72 * 60 * 60 * 1_000
        );
    }

    #[test]
    fn shadow_relayout_only_when_partitioning_differs() {
        let part = ShadowLayout {
            create_sql: "CREATE TABLE `raw`.`t__shadow` (...)".into(),
            partition: Some("AUTO PARTITION BY RANGE (date_trunc(`TX`, 'day')) ()".into()),
        };
        let plain_live = "CREATE TABLE `t` (`TX` datetime NOT NULL) ENGINE=OLAP\nUNIQUE KEY(`TX`)\nDISTRIBUTED BY HASH(`TX`) BUCKETS 1";
        let day_live = "CREATE TABLE `t` (`TX` datetime NOT NULL) ENGINE=OLAP\nUNIQUE KEY(`TX`)\nAUTO PARTITION BY RANGE (date_trunc(`TX`, 'day'))\n(PARTITION p1 VALUES [('2026-01-01 00:00:00'), ('2026-01-02 00:00:00')))\nDISTRIBUTED BY HASH(`TX`) BUCKETS 1";
        assert_eq!(part.relayout_sql(plain_live), Some(part.create_sql.clone()));
        assert_eq!(part.relayout_sql(day_live), None);
        let month = ShadowLayout {
            partition: Some("AUTO PARTITION BY RANGE (date_trunc(`TX`, 'month')) ()".into()),
            ..part.clone()
        };
        assert!(month.relayout_sql(day_live).is_some());
        let unpartitioned = ShadowLayout {
            partition: None,
            ..part.clone()
        };
        assert_eq!(unpartitioned.relayout_sql(plain_live), None);
        assert!(unpartitioned.relayout_sql(day_live).is_some());
    }

    use super::*;
    use dse_engine::testkit::{lot_schema, lot_schema_with_meta, renamed_meta};

    #[test]
    fn swap_golden() {
        let b = TableBinding::new(lot_schema("lot"), "log", "raw");
        assert_eq!(
            prepare_shadow_sql(&b).unwrap(),
            "CREATE TABLE `raw`.`lot__shadow` LIKE `raw`.`lot`"
        );
        assert_eq!(
            swap_sql(&b).unwrap(),
            "ALTER TABLE `raw`.`lot` REPLACE WITH TABLE `lot__shadow` PROPERTIES('swap' = 'true')"
        );
        assert_eq!(
            count_live_sql(&b, RawTarget::Shadow).unwrap(),
            "SELECT COUNT(*) FROM `raw`.`lot__shadow` WHERE `__is_deleted` = 0"
        );
        let r = TableBinding::new(lot_schema_with_meta("lot", renamed_meta()), "log", "raw");
        assert_eq!(
            count_live_sql(&r, RawTarget::Live).unwrap(),
            "SELECT COUNT(*) FROM `raw`.`lot` WHERE `chg_deleted` = 0"
        );
        assert_eq!(
            comment_sql(&b, RawTarget::Shadow, "it's").unwrap(),
            "ALTER TABLE `raw`.`lot__shadow` MODIFY COMMENT 'it''s'"
        );
        assert_eq!(shadow_name(&b).unwrap(), "`raw`.`lot__shadow`");
    }

    #[test]
    fn shadow_job_tag_is_no_backup_marker() {
        let tag = shadow_job_comment("lot_hist", "42-7-1700000000000000000");
        assert_eq!(tag, "dse-snapshot-job:lot_hist:42-7-1700000000000000000");
        assert!(parse_backup_comment(&tag).is_none());
        assert!(shadow_marker_of(&tag, "lot_hist").is_none());
    }

    #[test]
    fn backup_comment_roundtrip() {
        let r = BackupRetention {
            table: "lot".into(),
            swapped_at_ms: 5,
            retain_until_ms: 9,
        };
        let c = backup_comment(&r);
        assert_eq!(
            c,
            "dse:backup=true table=lot swapped_at_ms=5 retain_until_ms=9"
        );
        assert_eq!(parse_backup_comment(&c), Some(r));
        assert_eq!(parse_backup_comment("raw table"), None);
        assert_eq!(parse_backup_comment("dse:backup of=lot"), None);
    }

    #[test]
    fn backup_marker_distinguishes_both_sides_of_an_interrupted_swap() {
        let retention = BackupRetention {
            table: "lot".into(),
            swapped_at_ms: 5,
            retain_until_ms: 9,
        };
        let marked = format!("{}{PREPARED_SWAP}", backup_comment(&retention));
        let original = "live table comment";
        assert_eq!(
            interrupted_swap_comment(&marked, Some(original), "lot").unwrap(),
            Some(original)
        );
        assert!(matches!(
            interrupted_swap_comment(&marked, None, "lot"),
            Err(Error::Conflict)
        ));
        assert_eq!(
            interrupted_swap_comment(original, Some(&marked), "lot").unwrap(),
            None
        );
        assert_eq!(parse_backup_comment(&marked), Some(retention.clone()));
        assert_eq!(
            shadow_marker_of(&marked, "lot"),
            Some(ShadowMarker {
                retention: retention.clone(),
                prepared: true
            })
        );
        let plain = backup_comment(&retention);
        assert_eq!(
            shadow_marker_of(&plain, "lot").map(|m| m.prepared),
            Some(false)
        );
        assert_eq!(shadow_marker_of(&marked, "other"), None);
        assert_eq!(shadow_marker_of(original, "lot"), None);
    }

    #[test]
    fn reconcile_drops_only_the_planned_expired_backup() {
        let record = BackupDrop {
            table: "lot".into(),
            archive: "lot__backup_x".into(),
            expiry_ms: 9,
            reason: "retention expired".into(),
        };
        let marker = |table: &str, until: u64| {
            backup_comment(&BackupRetention {
                table: table.into(),
                swapped_at_ms: 1,
                retain_until_ms: until,
            })
        };
        use ReconcileAction::*;
        assert_eq!(reconcile_action(None, "lot", &record, 10), Gone);
        assert_eq!(
            reconcile_action(Some(&marker("lot", 9)), "lot", &record, 10),
            Drop
        );
        assert_eq!(
            reconcile_action(Some(&marker("lot", 9)), "lot", &record, 9),
            Drop
        );
        // Same backup, not expired (clock went backwards): never drop.
        assert_eq!(
            reconcile_action(Some(&marker("lot", 9)), "lot", &record, 8),
            Keep
        );
        // The name now holds a different table: a newer backup, a backup of another
        // table, or a plain shadow. The planned one is gone; nothing is dropped.
        assert_eq!(
            reconcile_action(Some(&marker("lot", 99)), "lot", &record, 10),
            Gone
        );
        assert_eq!(
            reconcile_action(Some(&marker("other", 9)), "lot", &record, 10),
            Gone
        );
        assert_eq!(
            reconcile_action(Some("raw lot table"), "lot", &record, 10),
            Gone
        );
        assert_eq!(reconcile_action(Some(""), "lot", &record, 10), Gone);
    }

    #[test]
    fn restore_stages_follow_the_comments_across_the_swap() {
        let backup = backup_comment(&BackupRetention {
            table: "lot".into(),
            swapped_at_ms: 100,
            retain_until_ms: 900,
        }) + PREPARED_SWAP;
        let restore = restore_comment(
            &BackupRetention {
                table: "lot".into(),
                swapped_at_ms: 500,
                retain_until_ms: 1_500,
            },
            100,
        );
        assert_eq!(parse_restore_of(&restore), Some(100));
        assert_eq!(parse_restore_of(&backup), None);
        assert_eq!(
            parse_backup_comment(&restore).unwrap().retain_until_ms,
            1_500
        );
        let stage = |live: &str, shadow: Option<&str>| restore_stage(live, shadow, "lot", 100, 500);
        use RestoreStage::*;
        assert_eq!(stage("user comment", Some(&backup)).unwrap(), NotStarted);
        assert_eq!(stage(&restore, Some(&backup)).unwrap(), Marked);
        assert_eq!(stage(&backup, Some(&restore)).unwrap(), Swapped);
        assert_eq!(stage("user comment", Some(&restore)).unwrap(), Done);
        // No backup at all, or a rebuild's plain shadow: nothing to restore.
        assert!(matches!(stage("c", None), Err(Error::NotFound)));
        assert!(matches!(stage("c", Some("plain")), Err(Error::NotFound)));
        // Another backup (other swap time, other table) or another restore: refused.
        let other = backup_comment(&BackupRetention {
            table: "lot".into(),
            swapped_at_ms: 101,
            retain_until_ms: 900,
        });
        assert!(matches!(stage("c", Some(&other)), Err(Error::Conflict)));
        assert!(matches!(
            restore_stage("c", Some(&restore), "lot", 100, 501),
            Err(Error::Conflict)
        ));
        assert!(matches!(
            restore_stage("c", Some(&backup), "other", 100, 500),
            Err(Error::Conflict)
        ));
    }

    #[test]
    fn expiry_lists_only_expired_backups_of_the_table_bounded() {
        let marker = |table: &str, until: u64| {
            backup_comment(&BackupRetention {
                table: table.into(),
                swapped_at_ms: 1,
                retain_until_ms: until,
            })
        };
        let hex = |c: char| std::iter::repeat_n(c, 32).collect::<String>();
        let archives = vec![
            (format!("lot__backup_{}", hex('a')), marker("lot", 5)),
            (format!("lot__backup_{}", hex('b')), marker("lot", 50)),
            (format!("lot__backup_{}", hex('c')), marker("other", 5)),
            ("lot__backup_short".to_string(), marker("lot", 5)),
            (format!("lot__backup_{}", hex('d')), "plain".to_string()),
            (format!("lot__backup_{}", hex('e')), marker("lot", 7)),
        ];
        let shadow = marker("lot", 6);
        let all = expired_backups("lot", "lot", "lot__shadow", Some(&shadow), &archives, 10, 8);
        let names: Vec<_> = all.iter().map(|d| d.archive.as_str()).collect();
        assert_eq!(
            names,
            vec![
                archives[0].0.as_str(),
                "lot__shadow",
                archives[5].0.as_str()
            ]
        );
        let capped = expired_backups("lot", "lot", "lot__shadow", Some(&shadow), &archives, 10, 1);
        assert_eq!(capped.len(), 1);
        assert!(
            expired_backups("lot", "lot", "lot__shadow", Some(&shadow), &archives, 4, 8).is_empty()
        );
        assert_eq!(like_prefix("lot_a%\\"), "lot\\_a\\%\\\\%");
        let sql = archived_backups_sql();
        assert_eq!(sql.matches('?').count(), 2);
        assert!(sql.ends_with(&format!("LIMIT {EXPIRY_LIST_LIMIT}")));
    }

    #[test]
    fn labels_match_only_their_table() {
        let id = "0123456789abcdef0123456789abcdef";
        assert!(label_matches(&format!("lot_42_{id}"), "lot"));
        assert!(!label_matches(&format!("lot__shadow_42_{id}"), "lot"));
        assert!(label_matches(
            &format!("lot__shadow_42_{id}"),
            "lot__shadow"
        ));
        assert!(!label_matches(&format!("lot_x_42_{id}"), "lot"));
        assert!(!label_matches("lot_42_short", "lot"));
    }
}
