//! Apache Doris purge, Replay/Reconcile guard, and DataInit backup retention.
//!
//! Connects directly to Apache Doris FE over MySQL protocol (`mysql_async`) without depending
//! on `dse-sink-doris`.

pub mod backup;
pub mod guard;
pub mod request;
pub mod sql;
pub mod types;

pub use backup::{
    BACKUP_MARKER_KEY, BACKUP_TABLE_SUFFIX, BackupCleanupDecision, BackupCleanupPlan,
    BackupCleanupReport, BackupMarker, BackupTableEntry, backup_base_table_name,
    evaluate_backup_candidate, format_backup_comment, is_backup_table_name, parse_backup_marker,
};
pub use guard::{
    GuardCheckRequest, GuardedOperation, LayerPurgeBound, PURGE_GUARD_KEY_PREFIX, TablePurgeGuard,
    check_replay_or_reconcile_allowed, ensure_replay_or_reconcile_allowed, load_purge_guard,
    purge_guard_key, record_purge_bound, record_purge_bound_in_epoch,
};
pub use request::{
    DorisPurgeRequestInput, build_doris_purge_request, is_dynamic_partition_ttl,
    normalized_purge_method,
};
pub use types::{
    DEFAULT_DELETE_BATCH_ROWS, DorisPurgeLayer, DorisPurgeMethod, DorisPurgePreview,
    DorisPurgeReport, DorisPurgeRequest, DynamicPartitionConfig, DynamicPartitionPlan,
    DynamicPartitionTimeUnit, LogApplyCoverage, PartitionDecision, PartitionInfo, PartitionPurgeOp,
    PartitionPurgePlan, PartitionUpperBound, PurgeCutoff, clamp_log_cutoff,
};

use chrono::{DateTime, Utc};
use dse_core::meta_columns::MetaColumn;
use dse_core::traits::ConfigStore;
use dse_core::{Error, Result};
use mysql_async::prelude::Queryable;
use mysql_async::{Conn, OptsBuilder, Pool, PoolConstraints, PoolOpts, Row, Value as MySqlValue};
use std::collections::{BTreeMap, HashSet};
use tracing::info;

/// Maximum MySQL connections held by one `DorisPurgeClient` pool (worker or server preview).
/// Contributes `+4` per worker and `+4` per server to the cluster cap formula:
/// `W * (L_sink + L_state + 4_dq + 4_reconcile + 4_purge) + S * (8_meta + 8_state + 4_purge)`.
pub const DEFAULT_PURGE_POOL_MAX_CONNS: usize = 4;

/// Build `mysql_async::OptsBuilder` for Apache Doris FE MySQL protocol.
/// Sets `prefer_socket(false)` because Doris FE rejects `SELECT @@socket`, bounds the pool
/// to [`DEFAULT_PURGE_POOL_MAX_CONNS`], keeps idle sessions warm for 30 s, and configures
/// `SET time_zone = '+00:00'` in pool `setup` (so it survives `COM_RESET_CONNECTION` on reuse
/// without issuing a per-checkout `SET` round-trip).
pub fn doris_pool_opts(
    host: impl Into<String>,
    port: u16,
    user: impl Into<String>,
    password: Option<String>,
) -> OptsBuilder {
    let pool_opts = PoolOpts::default()
        .with_constraints(
            PoolConstraints::new(0, DEFAULT_PURGE_POOL_MAX_CONNS).expect("valid pool bounds"),
        )
        .with_inactive_connection_ttl(std::time::Duration::from_secs(30));
    let mut builder = OptsBuilder::default()
        .pool_opts(pool_opts)
        .ip_or_hostname(host.into())
        .tcp_port(port)
        .user(Some(user.into()))
        .prefer_socket(false)
        .setup(vec!["SET time_zone = '+00:00'".to_string()]);
    if let Some(pw) = password.filter(|p| !p.is_empty()) {
        builder = builder.pass(Some(pw));
    }
    builder
}

fn backend_err(e: impl std::fmt::Display) -> Error {
    Error::Backend(e.to_string())
}

fn mysql_val_as_string(v: &MySqlValue) -> Option<String> {
    match v {
        MySqlValue::NULL => None,
        MySqlValue::Bytes(b) => Some(String::from_utf8_lossy(b).into_owned()),
        MySqlValue::Int(i) => Some(i.to_string()),
        MySqlValue::UInt(u) => Some(u.to_string()),
        MySqlValue::Float(f) => Some(f.to_string()),
        MySqlValue::Double(d) => Some(d.to_string()),
        MySqlValue::Date(y, m, d, hh, mm, ss, us) => {
            if *hh == 0 && *mm == 0 && *ss == 0 && *us == 0 {
                Some(format!("{y:04}-{m:02}-{d:02}"))
            } else if *us > 0 {
                Some(format!(
                    "{y:04}-{m:02}-{d:02} {hh:02}:{mm:02}:{ss:02}.{us:06}"
                ))
            } else {
                Some(format!("{y:04}-{m:02}-{d:02} {hh:02}:{mm:02}:{ss:02}"))
            }
        }
        MySqlValue::Time(neg, days, h, m, s, us) => {
            let sign = if *neg { "-" } else { "" };
            let total_h = days * 24 + u32::from(*h);
            Some(format!("{sign}{total_h:02}:{m:02}:{s:02}.{us:06}"))
        }
    }
}

fn mysql_val_as_sql_literal(v: &MySqlValue, cutoff: PurgeCutoff) -> Result<sql::KeyLiteral> {
    match cutoff {
        PurgeCutoff::BeforeSerial(_) => {
            let s = mysql_val_as_string(v)
                .ok_or_else(|| Error::Backend("unexpected NULL serial bound".into()))?;
            // Only an integer is embedded unquoted.
            let n: i128 = s
                .parse()
                .map_err(|_| Error::Backend(format!("non-integer serial key '{s}'")))?;
            Ok(sql::KeyLiteral::serial(n))
        }
        PurgeCutoff::BeforeTime(_) | PurgeCutoff::BeforeDate(_) => {
            let s = mysql_val_as_string(v)
                .ok_or_else(|| Error::Backend("unexpected NULL time bound".into()))?;
            Ok(sql::KeyLiteral::text(&s))
        }
    }
}

fn row_column_str(row: &Row, col_name: &str) -> Option<String> {
    let idx = row
        .columns_ref()
        .iter()
        .position(|c| c.name_str().eq_ignore_ascii_case(col_name))?;
    let val = row.as_ref(idx)?;
    mysql_val_as_string(val)
}

/// Async MySQL-protocol client for Doris purge and DataInit backup retention.
#[derive(Clone)]
pub struct DorisPurgeClient {
    pool: Pool,
    raw_partition_tz: chrono_tz::Tz,
    pool_sets_utc: bool,
}

impl DorisPurgeClient {
    pub fn new(pool: Pool) -> Self {
        Self {
            pool,
            raw_partition_tz: chrono_tz::Tz::UTC,
            pool_sets_utc: false,
        }
    }

    pub fn from_opts(opts: OptsBuilder) -> Self {
        let mysql_opts = mysql_async::Opts::from(opts);
        let pool_sets_utc = mysql_opts
            .setup()
            .iter()
            .any(|s| s.eq_ignore_ascii_case("SET time_zone = '+00:00'"));
        Self {
            pool: Pool::new(mysql_opts),
            raw_partition_tz: chrono_tz::Tz::UTC,
            pool_sets_utc,
        }
    }

    /// Declare whether the underlying pool already executes `SET time_zone = '+00:00'` in its
    /// connection `setup` hook (e.g., when sharing `dse-sink-doris`'s SQL pool).
    pub fn with_pool_sets_utc(mut self, enabled: bool) -> Self {
        self.pool_sets_utc = enabled;
        self
    }

    pub fn pool_sets_utc(&self) -> bool {
        self.pool_sets_utc
    }

    /// Zone of the `DATE` / `DATETIME` partition bounds of `raw` tables (default UTC), e.g. the
    /// source's business time zone when raw tables are partitioned by a local date. Only raw
    /// partition purges (which need `allow_raw_purge`) use it; `log` partitions stay UTC.
    pub fn with_raw_partition_time_zone(mut self, tz: chrono_tz::Tz) -> Self {
        self.raw_partition_tz = tz;
        self
    }

    /// [`Self::with_raw_partition_time_zone`] from an IANA name (e.g. a source's `timezone`).
    pub fn with_raw_partition_time_zone_name(self, name: &str) -> Result<Self> {
        let tz: chrono_tz::Tz = name.trim().parse().map_err(|_| {
            Error::InvalidInput(format!(
                "invalid IANA time zone '{name}' for raw partitions"
            ))
        })?;
        Ok(self.with_raw_partition_time_zone(tz))
    }

    /// IANA name of the zone used for raw partition bounds.
    pub fn raw_partition_time_zone_name(&self) -> &'static str {
        self.raw_partition_tz.name()
    }

    fn partition_tz(&self, layer: DorisPurgeLayer) -> chrono_tz::Tz {
        match layer {
            DorisPurgeLayer::Raw => self.raw_partition_tz,
            DorisPurgeLayer::Log => chrono_tz::Tz::UTC,
        }
    }

    async fn utc_conn(&self) -> Result<Conn> {
        let mut conn = self.pool.get_conn().await.map_err(backend_err)?;
        if !self.pool_sets_utc {
            conn.query_drop("SET time_zone = '+00:00'")
                .await
                .map_err(backend_err)?;
        }
        Ok(conn)
    }

    async fn list_partitions(
        &self,
        conn: &mut Conn,
        db: &str,
        table: &str,
    ) -> Result<Vec<PartitionInfo>> {
        let q = sql::build_show_partitions_sql(db, table)?;
        let rows: Vec<Row> = conn.query(q).await.map_err(backend_err)?;
        let mut out = Vec::with_capacity(rows.len());
        for row in rows {
            let name = row_column_str(&row, "PartitionName").unwrap_or_default();
            if name.is_empty() {
                continue;
            }
            let range_raw = row_column_str(&row, "Range").unwrap_or_default();
            let row_count = row_column_str(&row, "RowCount")
                .and_then(|s| s.parse::<u64>().ok())
                .unwrap_or(0);
            let upper_bound = sql::parse_partition_upper_bound(&range_raw);
            out.push(PartitionInfo {
                name,
                range_raw,
                upper_bound,
                row_count,
            });
        }
        Ok(out)
    }

    async fn show_create_table(&self, conn: &mut Conn, db: &str, table: &str) -> Result<String> {
        let q = sql::build_show_create_table_sql(db, table)?;
        let row: Option<Row> = conn.query_first(q).await.map_err(backend_err)?;
        let row = row.ok_or(Error::NotFound)?;
        let ddl = row
            .as_ref(1)
            .and_then(mysql_val_as_string)
            .ok_or_else(|| Error::Backend("SHOW CREATE TABLE returned empty DDL".into()))?;
        Ok(ddl)
    }

    /// Produce a read-only dry-run preview (partitions, row estimates, method) for approval display.
    /// Does not modify any data or table properties.
    pub async fn preview(&self, req: &DorisPurgeRequest) -> Result<DorisPurgePreview> {
        self.preview_at(req, Utc::now()).await
    }

    /// Deterministic variant of [`Self::preview`] accepting an explicit `now_utc`.
    ///
    /// A `log` purge is clamped to the table's apply coverage ([`DorisPurgeRequest::apply_coverage`],
    /// refused when absent) so rows not yet applied to raw are never purged, and a serial cutoff
    /// on `log` is scoped to the current epoch. With [`DorisPurgeRequest::approved_partitions`],
    /// a partition purge that would act on any other partition is refused.
    pub async fn preview_at(
        &self,
        req: &DorisPurgeRequest,
        now_utc: DateTime<Utc>,
    ) -> Result<DorisPurgePreview> {
        req.validate()?;
        let mut conn = self.utc_conn().await?;
        let (req, clamp_note, serial_epoch) = self.clamp_log_request(&mut conn, req).await?;
        let mut preview = self
            .preview_on(&mut conn, &req, now_utc, serial_epoch.clone())
            .await?;
        if let Some((epoch, column)) = serial_epoch {
            preview.serial_epoch = Some(epoch);
            preview.epoch_column = Some(column);
        }
        if let Some(note) = clamp_note {
            preview.summary = format!("{}; {note}", preview.summary);
        }
        if let Some(approved) = &req.approved_partitions {
            let unapproved: Vec<String> = preview
                .targeted_partition_names()
                .into_iter()
                .filter(|p| !approved.contains(p))
                .collect();
            if !unapproved.is_empty() {
                return Err(Error::InvalidInput(format!(
                    "purge of {}.{} refused: it would act on partition(s) [{}] that the approval did not cover (approved: [{}])",
                    req.database,
                    req.table,
                    unapproved.join(", "),
                    approved.join(", ")
                )));
            }
        }
        Ok(preview)
    }

    /// Clamp a `log` request's cutoff to its apply coverage. Returns the request to preview, a
    /// note when the cutoff moved, and the `(epoch, epoch column)` a serial cutoff is scoped to.
    async fn clamp_log_request(
        &self,
        conn: &mut Conn,
        req: &DorisPurgeRequest,
    ) -> Result<(DorisPurgeRequest, Option<String>, Option<(u32, String)>)> {
        let cutoff = match &req.method {
            DorisPurgeMethod::DropOrTruncatePartition { cutoff, .. }
            | DorisPurgeMethod::LightweightDelete { cutoff, .. } => *cutoff,
            DorisPurgeMethod::DynamicPartitionTtl(_) => return Ok((req.clone(), None, None)),
        };
        if req.layer != DorisPurgeLayer::Log {
            return Ok((req.clone(), None, None));
        }
        let coverage = req.apply_coverage.as_ref().ok_or_else(|| {
            Error::InvalidInput(format!(
                "log purge of {}.{} refused: the applied high watermark of '{}' is unknown (no checkpoint), so rows not yet applied to raw could be purged",
                req.database, req.table, req.logical_table
            ))
        })?;
        let m = &req.meta_columns;
        let probe = sql::build_first_unapplied_log_sql(
            &req.database,
            &req.table,
            m.name(MetaColumn::CdcCreatedAt),
            m.name(MetaColumn::SerialId),
            m.name(MetaColumn::BatchId),
            m.name(MetaColumn::Epoch),
            coverage.epoch,
            coverage.applied_batch_id,
            coverage.first_unsettled_serial(),
        )?;
        let row: Option<Row> = conn.query_first(probe).await.map_err(backend_err)?;
        let (first_time, first_serial) = match row {
            Some(row) => (
                row.as_ref(0)
                    .and_then(mysql_val_as_string)
                    .map(|s| sql::parse_doris_utc(&s))
                    .transpose()?,
                row.as_ref(1)
                    .and_then(mysql_val_as_string)
                    .map(|s| {
                        s.parse::<u64>().map_err(|_| {
                            Error::Backend(format!("unexpected serial value '{s}' in log"))
                        })
                    })
                    .transpose()?,
            ),
            None => (None, None),
        };
        let (clamped, note) = clamp_log_cutoff(cutoff, coverage, first_time, first_serial);
        let mut out = req.clone();
        match &mut out.method {
            DorisPurgeMethod::DropOrTruncatePartition { cutoff, .. }
            | DorisPurgeMethod::LightweightDelete { cutoff, .. } => *cutoff = clamped,
            DorisPurgeMethod::DynamicPartitionTtl(_) => {}
        }
        let scope = matches!(clamped, PurgeCutoff::BeforeSerial(_))
            .then(|| (coverage.epoch, m.name(MetaColumn::Epoch).to_string()));
        Ok((out, note, scope))
    }

    async fn preview_on(
        &self,
        conn: &mut Conn,
        req: &DorisPurgeRequest,
        now_utc: DateTime<Utc>,
        serial_epoch: Option<(u32, String)>,
    ) -> Result<DorisPurgePreview> {
        let conn = &mut *conn;

        match &req.method {
            DorisPurgeMethod::DynamicPartitionTtl(cfg) => {
                let ddl = self
                    .show_create_table(conn, &req.database, &req.table)
                    .await?;
                let ddl_upper = ddl.to_ascii_uppercase();
                if !ddl_upper.contains("PARTITION BY RANGE") {
                    return Err(Error::InvalidInput(format!(
                        "dynamic_partition_ttl requires a range-partitioned raw table; '{}.{}' is not range-partitioned",
                        req.database, req.table
                    )));
                }
                if ddl_upper.contains("AUTO PARTITION") {
                    return Err(Error::InvalidInput(format!(
                        "dynamic_partition_ttl cannot be enabled on AUTO PARTITION table '{}.{}'; use drop_partition or truncate_partition instead",
                        req.database, req.table
                    )));
                }
                let current_properties = sql::parse_dynamic_partition_properties(&ddl);
                let desired_properties = cfg.to_properties();
                let alter_sql = sql::build_alter_dynamic_partition_sql(
                    &req.database,
                    &req.table,
                    &desired_properties,
                )?;
                let cutoff_utc = sql::dynamic_partition_cutoff_utc(cfg, now_utc);
                let effective_cutoff = PurgeCutoff::BeforeTime(cutoff_utc);

                let raw_parts = self
                    .list_partitions(conn, &req.database, &req.table)
                    .await?;
                let mut plans = Vec::with_capacity(raw_parts.len());
                let mut est_rows = 0u64;
                for p in raw_parts {
                    let decision = sql::decide_partition_purge_in(
                        &p,
                        effective_cutoff,
                        PartitionDecision::ExpireByTtl,
                        self.partition_tz(req.layer),
                    );
                    if matches!(decision, PartitionDecision::ExpireByTtl) {
                        est_rows = est_rows.saturating_add(p.row_count);
                    }
                    plans.push(PartitionPurgePlan {
                        partition: p,
                        decision,
                    });
                }

                let expiring_count = plans
                    .iter()
                    .filter(|p| matches!(p.decision, PartitionDecision::ExpireByTtl))
                    .count();
                let summary = format!(
                    "dynamic_partition_ttl on {}.{} ({}): start=-{} {}, {} partition(s) estimated to expire (~{} rows)",
                    req.database,
                    req.table,
                    req.layer.as_str(),
                    cfg.retain_units,
                    cfg.time_unit.as_str(),
                    expiring_count,
                    est_rows
                );

                Ok(DorisPurgePreview {
                    logical_table: req.logical_table.clone(),
                    database: req.database.clone(),
                    table: req.table.clone(),
                    layer: req.layer,
                    method_name: req.method.name().into(),
                    method: req.method.clone(),
                    allow_raw_purge: req.allow_raw_purge,
                    previewed_at: now_utc,
                    effective_cutoff: Some(effective_cutoff),
                    delete_column: None,
                    estimated_rows: est_rows,
                    estimated_batches: 0,
                    partitions: plans,
                    dynamic_partition: Some(DynamicPartitionPlan {
                        current_properties,
                        desired_properties,
                        alter_sql,
                    }),
                    summary,
                    serial_epoch: None,
                    epoch_column: None,
                })
            }

            DorisPurgeMethod::DropOrTruncatePartition { op, cutoff } => {
                let raw_parts = self
                    .list_partitions(conn, &req.database, &req.table)
                    .await?;
                let mut plans = Vec::with_capacity(raw_parts.len());
                let mut est_rows = 0u64;
                let target_decision = sql::op_to_decision(*op);

                for p in raw_parts {
                    let decision = sql::decide_partition_purge_in(
                        &p,
                        *cutoff,
                        target_decision.clone(),
                        self.partition_tz(req.layer),
                    );
                    if !matches!(decision, PartitionDecision::Skip { .. }) {
                        est_rows = est_rows.saturating_add(p.row_count);
                    }
                    plans.push(PartitionPurgePlan {
                        partition: p,
                        decision,
                    });
                }

                let acted: Vec<String> = plans
                    .iter()
                    .filter(|p| !matches!(p.decision, PartitionDecision::Skip { .. }))
                    .map(|p| p.partition.name.clone())
                    .collect();
                let summary = format!(
                    "{} on {}.{} ({}): {} partition(s) [{}] (~{} rows); {} kept",
                    op.as_str(),
                    req.database,
                    req.table,
                    req.layer.as_str(),
                    acted.len(),
                    acted.join(", "),
                    est_rows,
                    plans.len().saturating_sub(acted.len())
                );

                Ok(DorisPurgePreview {
                    logical_table: req.logical_table.clone(),
                    database: req.database.clone(),
                    table: req.table.clone(),
                    layer: req.layer,
                    method_name: req.method.name().into(),
                    method: req.method.clone(),
                    allow_raw_purge: req.allow_raw_purge,
                    previewed_at: now_utc,
                    effective_cutoff: Some(*cutoff),
                    delete_column: None,
                    estimated_rows: est_rows,
                    estimated_batches: 0,
                    partitions: plans,
                    dynamic_partition: None,
                    summary,
                    serial_epoch: None,
                    epoch_column: None,
                })
            }

            DorisPurgeMethod::LightweightDelete {
                cutoff, batch_rows, ..
            } => {
                let col = req.resolve_delete_column()?;
                let scope = serial_epoch
                    .as_ref()
                    .map(|(epoch, column)| sql::EpochScope {
                        column,
                        epoch: *epoch,
                    });
                let cnt_sql = sql::build_count_before_cutoff_sql(
                    &req.database,
                    &req.table,
                    &col,
                    *cutoff,
                    scope,
                )?;
                let est_rows: Option<u64> = conn.query_first(cnt_sql).await.map_err(backend_err)?;
                let est_rows = est_rows.unwrap_or(0);
                let est_batches = est_rows.div_ceil(*batch_rows);
                let summary = format!(
                    "lightweight_delete on {}.{} ({}): {} < {:?} (~{} rows in {} batch(es) of {})",
                    req.database,
                    req.table,
                    req.layer.as_str(),
                    col,
                    cutoff,
                    est_rows,
                    est_batches,
                    batch_rows
                );

                Ok(DorisPurgePreview {
                    logical_table: req.logical_table.clone(),
                    database: req.database.clone(),
                    table: req.table.clone(),
                    layer: req.layer,
                    method_name: req.method.name().into(),
                    method: req.method.clone(),
                    allow_raw_purge: req.allow_raw_purge,
                    previewed_at: now_utc,
                    effective_cutoff: Some(*cutoff),
                    delete_column: Some(col),
                    estimated_rows: est_rows,
                    estimated_batches: est_batches,
                    partitions: Vec::new(),
                    dynamic_partition: None,
                    summary,
                    serial_epoch: None,
                    epoch_column: None,
                })
            }
        }
    }

    /// Execute a previously previewed purge without touching the Replay Guard.
    /// Prefer [`Self::execute_and_record_guard`] in production so Replay/Reconcile guards stay updated.
    pub async fn execute(&self, preview: &DorisPurgePreview) -> Result<DorisPurgeReport> {
        check_executable(preview)?;
        // Safe point: before any connection or DDL (covers `dynamic_partition_ttl`, one ALTER).
        dse_core::check_cancelled(&format!(
            "purge of {}.{} before it started",
            preview.database, preview.table
        ))?;

        let mut conn = self.utc_conn().await?;
        let mut report = DorisPurgeReport {
            logical_table: preview.logical_table.clone(),
            database: preview.database.clone(),
            table: preview.table.clone(),
            layer: preview.layer.as_str().into(),
            method: preview.method_name.clone(),
            ..DorisPurgeReport::default()
        };

        match &preview.method {
            DorisPurgeMethod::DynamicPartitionTtl(cfg) => {
                if preview.layer == DorisPurgeLayer::Log {
                    return Err(Error::InvalidInput(format!(
                        "dynamic_partition_ttl is forbidden on log table '{}.{}'; use drop_partition or truncate_partition instead",
                        preview.database, preview.table
                    )));
                }
                cfg.validate()?;
                let props = cfg.to_properties();
                let alter_sql = sql::build_alter_dynamic_partition_sql(
                    &preview.database,
                    &preview.table,
                    &props,
                )?;
                conn.query_drop(alter_sql).await.map_err(backend_err)?;
                report.dynamic_properties_applied = props;
                report.rows_purged = preview.estimated_rows;
                report.summary = format!(
                    "applied dynamic_partition_ttl on {}.{} (start=-{} {})",
                    preview.database,
                    preview.table,
                    cfg.retain_units,
                    cfg.time_unit.as_str()
                );
            }

            DorisPurgeMethod::DropOrTruncatePartition { op, cutoff } => {
                // Only act on partitions approved in `preview`, re-verified against live metadata.
                let approved: HashSet<&str> = preview
                    .partitions
                    .iter()
                    .filter(|p| !matches!(p.decision, PartitionDecision::Skip { .. }))
                    .map(|p| p.partition.name.as_str())
                    .collect();

                let live_parts = self
                    .list_partitions(&mut conn, &preview.database, &preview.table)
                    .await?;
                let live_map: BTreeMap<String, PartitionInfo> = live_parts
                    .into_iter()
                    .map(|p| (p.name.clone(), p))
                    .collect();
                let desired = sql::op_to_decision(*op);

                for plan in &preview.partitions {
                    if !approved.contains(plan.partition.name.as_str()) {
                        continue;
                    }
                    // Safe point: between partitions. The bound was recorded before execution
                    // (`execute_and_record_guard`), so stopping here is conservative.
                    dse_core::check_cancelled(&format!(
                        "purge of {}.{} between partitions",
                        preview.database, preview.table
                    ))?;
                    let Some(live) = live_map.get(&plan.partition.name) else {
                        report.skipped_partitions.push((
                            plan.partition.name.clone(),
                            "partition no longer exists".into(),
                        ));
                        continue;
                    };
                    if let PartitionDecision::Skip { reason } = sql::decide_partition_purge_in(
                        live,
                        *cutoff,
                        desired.clone(),
                        self.partition_tz(preview.layer),
                    ) {
                        report.skipped_partitions.push((live.name.clone(), reason));
                        continue;
                    }

                    let ddl = match op {
                        PartitionPurgeOp::Drop => sql::build_drop_partition_sql(
                            &preview.database,
                            &preview.table,
                            &live.name,
                        )?,
                        PartitionPurgeOp::Truncate => sql::build_truncate_partition_sql(
                            &preview.database,
                            &preview.table,
                            &live.name,
                        )?,
                    };
                    conn.query_drop(ddl).await.map_err(backend_err)?;
                    report.rows_purged = report.rows_purged.saturating_add(live.row_count);
                    match op {
                        PartitionPurgeOp::Drop => report.dropped_partitions.push(live.name.clone()),
                        PartitionPurgeOp::Truncate => {
                            report.truncated_partitions.push(live.name.clone())
                        }
                    }
                }
                report.summary = format!(
                    "{} on {}.{}: dropped={} truncated={} skipped={} rows~={}",
                    op.as_str(),
                    preview.database,
                    preview.table,
                    report.dropped_partitions.len(),
                    report.truncated_partitions.len(),
                    report.skipped_partitions.len(),
                    report.rows_purged
                );
            }

            DorisPurgeMethod::LightweightDelete {
                cutoff,
                batch_rows,
                max_batches,
                ..
            } => {
                if *batch_rows == 0 {
                    return Err(Error::InvalidInput("batch_rows must be positive".into()));
                }
                let col = preview.delete_column.as_deref().ok_or_else(|| {
                    Error::InvalidInput("lightweight delete preview missing delete_column".into())
                })?;
                let scope = match (
                    cutoff,
                    preview.serial_epoch,
                    preview.epoch_column.as_deref(),
                ) {
                    (PurgeCutoff::BeforeSerial(_), Some(epoch), Some(column)) => {
                        Some(sql::EpochScope { column, epoch })
                    }
                    (PurgeCutoff::BeforeSerial(_), _, _)
                        if preview.layer == DorisPurgeLayer::Log =>
                    {
                        return Err(Error::InvalidInput(
                            "serial lightweight delete on log needs the epoch it is scoped to"
                                .into(),
                        ));
                    }
                    _ => None,
                };
                let mut prev_upper: Option<sql::KeyLiteral> = None;

                loop {
                    if max_batches.is_some_and(|m| report.batches >= u64::from(m)) {
                        break;
                    }
                    // Safe point: between delete batches.
                    dse_core::check_cancelled(&format!(
                        "purge of {}.{} between delete batches",
                        preview.database, preview.table
                    ))?;
                    let probe_sql = sql::build_next_delete_batch_sql(
                        &preview.database,
                        &preview.table,
                        col,
                        prev_upper.as_ref(),
                        *cutoff,
                        *batch_rows,
                        scope,
                    )?;
                    let row: Option<Row> =
                        conn.query_first(probe_sql).await.map_err(backend_err)?;
                    let Some(row) = row else {
                        break;
                    };
                    let batch_cnt: u64 = row
                        .as_ref(1)
                        .and_then(mysql_val_as_string)
                        .and_then(|s| s.parse().ok())
                        .unwrap_or(0);
                    if batch_cnt == 0 {
                        break;
                    }
                    let max_val = row
                        .as_ref(0)
                        .ok_or_else(|| Error::Backend("missing MAX key column".into()))?;
                    if matches!(max_val, MySqlValue::NULL) {
                        break;
                    }
                    let batch_upper_lit = mysql_val_as_sql_literal(max_val, *cutoff)?;

                    // Count actual rows in `[prev_upper, batch_upper]` (may exceed `batch_rows`
                    // if there are ties on `batch_upper`, which are deleted together so cursor advances).
                    let exact_cnt_sql = sql::build_count_batch_sql(
                        &preview.database,
                        &preview.table,
                        col,
                        prev_upper.as_ref(),
                        &batch_upper_lit,
                        *cutoff,
                        scope,
                    )?;
                    let exact_cnt: u64 = conn
                        .query_first(exact_cnt_sql)
                        .await
                        .map_err(backend_err)?
                        .unwrap_or(batch_cnt);

                    let del_sql = sql::build_delete_batch_sql(
                        &preview.database,
                        &preview.table,
                        col,
                        prev_upper.as_ref(),
                        &batch_upper_lit,
                        *cutoff,
                        scope,
                    )?;
                    conn.query_drop(del_sql).await.map_err(backend_err)?;
                    report.batches += 1;
                    report.rows_purged = report.rows_purged.saturating_add(exact_cnt);
                    prev_upper = Some(batch_upper_lit);

                    if batch_cnt < *batch_rows {
                        break;
                    }
                }

                report.summary = format!(
                    "lightweight_delete on {}.{}: deleted {} rows in {} batch(es)",
                    preview.database, preview.table, report.rows_purged, report.batches
                );
            }
        }

        info!(
            table = %report.logical_table,
            db = %report.database,
            physical = %report.table,
            method = %report.method,
            rows_purged = report.rows_purged,
            batches = report.batches,
            "Doris purge completed"
        );
        Ok(report)
    }

    /// Execute a previewed purge AND record the purged bound in [`ConfigStore`] so Replay and
    /// Reconcile refuse starting earlier than the purged boundary.
    pub async fn execute_and_record_guard(
        &self,
        preview: &DorisPurgePreview,
        config_store: &dyn ConfigStore,
    ) -> Result<DorisPurgeReport> {
        // Record the bound BEFORE touching data: execution can fail after it already dropped some
        // partitions or deleted some batches, and a Replay must never start inside a range that
        // may be gone. If execution then fails, the guard is conservative (it may refuse a
        // Replay whose data still exists until the purge is retried), never permissive.
        check_executable(preview)?;
        // Safe point: a cancelled purge records no guard (it would block Replay/Reconcile
        // before a cutoff whose data was never purged).
        dse_core::check_cancelled(&format!(
            "purge of {}.{} before recording its guard",
            preview.database, preview.table
        ))?;
        let mut recorded = false;
        if let Some(cutoff) = preview.effective_cutoff {
            let bound = LayerPurgeBound {
                purged_before_time: cutoff.as_utc_time(),
                purged_before_serial: cutoff.as_serial(),
                last_method: Some(preview.method_name.clone()),
                drops_sequence_tombstones: preview.method.drops_sequence_tombstones(),
                updated_at: Some(Utc::now()),
            };
            record_purge_bound_in_epoch(
                config_store,
                &preview.logical_table,
                preview.layer,
                bound,
                preview.serial_epoch,
            )
            .await?;
            recorded = true;
        }
        let mut report = self.execute(preview).await?;
        report.replay_guard_recorded = recorded;
        Ok(report)
    }

    /// Stamp a DataInit backup table (`{table}__shadow`) with the canonical DSE backup marker
    /// (`dse:backup=true;table=...;retain_until=...`) in its Doris table `COMMENT`.
    pub async fn mark_backup_table(
        &self,
        database: &str,
        shadow_table: &str,
        source_table: &str,
        retain_until: DateTime<Utc>,
    ) -> Result<()> {
        if !is_backup_table_name(shadow_table) {
            return Err(Error::InvalidInput(format!(
                "refusing to mark '{shadow_table}': does not match {{table}}__shadow backup naming"
            )));
        }
        let comment = format_backup_comment(source_table, retain_until);
        let stmt = sql::build_modify_table_comment_sql(database, shadow_table, &comment)?;
        let mut conn = self.utc_conn().await?;
        conn.query_drop(stmt).await.map_err(backend_err)?;
        Ok(())
    }

    /// Inspect `database` and plan which expired, marked `{table}__shadow` DataInit backup tables
    /// may be safely dropped. Never touches live tables, views, or unmarked tables.
    pub async fn preview_backup_cleanup(
        &self,
        database: &str,
        now_utc: DateTime<Utc>,
    ) -> Result<BackupCleanupPlan> {
        let q = sql::build_list_tables_sql(database)?;
        let mut conn = self.utc_conn().await?;
        let rows: Vec<Row> = conn.query(q).await.map_err(backend_err)?;

        let mut entries = Vec::with_capacity(rows.len());
        let mut drop_candidates = Vec::new();
        for row in rows {
            let name = row
                .as_ref(0)
                .and_then(mysql_val_as_string)
                .unwrap_or_default();
            let ttype = row
                .as_ref(1)
                .and_then(mysql_val_as_string)
                .unwrap_or_default();
            let comment = row
                .as_ref(2)
                .and_then(mysql_val_as_string)
                .unwrap_or_default();
            if name.is_empty() {
                continue;
            }
            let entry = evaluate_backup_candidate(database, &name, &ttype, &comment, now_utc);
            if entry.decision == BackupCleanupDecision::Drop {
                drop_candidates.push(entry.table_name.clone());
            }
            entries.push(entry);
        }

        Ok(BackupCleanupPlan {
            database: database.to_string(),
            evaluated_at: now_utc,
            entries,
            drop_candidates,
        })
    }

    /// Re-verify and drop all expired, marked DataInit backup tables in `database`.
    pub async fn drop_expired_backups(
        &self,
        database: &str,
        now_utc: DateTime<Utc>,
    ) -> Result<BackupCleanupReport> {
        dse_core::check_cancelled(&format!("backup cleanup of {database}"))?;
        let plan = self.preview_backup_cleanup(database, now_utc).await?;
        self.execute_backup_cleanup(&plan, now_utc).await
    }

    /// Execute a previously previewed [`BackupCleanupPlan`], re-checking live table metadata
    /// before each `DROP TABLE` so unmarked or renewed tables are never dropped.
    pub async fn execute_backup_cleanup(
        &self,
        plan: &BackupCleanupPlan,
        now_utc: DateTime<Utc>,
    ) -> Result<BackupCleanupReport> {
        dse_core::check_cancelled(&format!("backup cleanup of {}", plan.database))?;
        let approved: HashSet<&str> = plan.drop_candidates.iter().map(String::as_str).collect();
        let fresh = self.preview_backup_cleanup(&plan.database, now_utc).await?;

        let mut conn = self.utc_conn().await?;
        let mut report = BackupCleanupReport {
            database: plan.database.clone(),
            ..BackupCleanupReport::default()
        };

        for entry in fresh.entries {
            if !approved.contains(entry.table_name.as_str()) {
                if let BackupCleanupDecision::Skip { reason } = entry.decision {
                    report.skipped.push((entry.table_name, reason));
                }
                continue;
            }
            match entry.decision {
                BackupCleanupDecision::Drop => {
                    // Double-check both safety invariants locally right before DDL.
                    if !is_backup_table_name(&entry.table_name) || entry.marker.is_none() {
                        report.skipped.push((
                            entry.table_name,
                            "safety guard refused non-backup or unmarked table".into(),
                        ));
                        continue;
                    }
                    // Safe point: between tables (each DROP is whole).
                    dse_core::check_cancelled(&format!(
                        "backup cleanup of {} before dropping {}",
                        plan.database, entry.table_name
                    ))?;
                    let stmt = sql::build_drop_table_sql(&plan.database, &entry.table_name)?;
                    conn.query_drop(stmt).await.map_err(backend_err)?;
                    report.dropped.push(entry.table_name);
                }
                BackupCleanupDecision::Skip { reason } => {
                    report.skipped.push((entry.table_name, reason));
                }
            }
        }

        info!(
            database = %report.database,
            dropped = report.dropped.len(),
            skipped = report.skipped.len(),
            "DataInit backup cleanup completed"
        );
        Ok(report)
    }
}

/// Refusals that do not depend on Doris state (checked before any guard is recorded).
fn check_executable(preview: &DorisPurgePreview) -> Result<()> {
    if preview.layer == DorisPurgeLayer::Raw && !preview.allow_raw_purge {
        return Err(Error::InvalidInput(format!(
            "raw purge refused for '{}.{}': allow_raw_purge must be true",
            preview.database, preview.table
        )));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use dse_coord_local::Local;

    fn log_drop_preview(cutoff: DateTime<Utc>) -> DorisPurgePreview {
        DorisPurgePreview {
            logical_table: "lot_hist".into(),
            database: "log".into(),
            table: "lot_hist".into(),
            layer: DorisPurgeLayer::Log,
            method_name: "drop_partition".into(),
            method: DorisPurgeMethod::DropOrTruncatePartition {
                op: PartitionPurgeOp::Drop,
                cutoff: PurgeCutoff::BeforeTime(cutoff),
            },
            allow_raw_purge: false,
            previewed_at: cutoff,
            effective_cutoff: Some(PurgeCutoff::BeforeTime(cutoff)),
            delete_column: None,
            estimated_rows: 0,
            estimated_batches: 0,
            partitions: Vec::new(),
            dynamic_partition: None,
            summary: String::new(),
            serial_epoch: None,
            epoch_column: None,
        }
    }

    /// A client whose every connection attempt fails (nothing listens on port 1).
    fn unreachable_client() -> DorisPurgeClient {
        DorisPurgeClient::from_opts(doris_pool_opts("127.0.0.1", 1, "root", None))
    }

    /// A purge can fail after it already dropped some partitions (the loop stops at the first
    /// failing DDL). The replay guard must already cover the cutoff then, or a Replay could start
    /// inside the purged range and read a log with holes.
    #[test]
    fn doris_pool_opts_sets_bounded_pool_constraints() {
        let opts = mysql_async::Opts::from(doris_pool_opts("127.0.0.1", 9030, "root", None));
        assert_eq!(
            opts.pool_opts().constraints().max(),
            DEFAULT_PURGE_POOL_MAX_CONNS
        );
        assert!(
            opts.setup()
                .iter()
                .any(|s| s.eq_ignore_ascii_case("SET time_zone = '+00:00'")),
            "pool setup must set UTC time_zone: {:?}",
            opts.setup()
        );
        let client = DorisPurgeClient::from_opts(doris_pool_opts("127.0.0.1", 9030, "root", None));
        assert!(client.pool_sets_utc());
    }

    #[tokio::test]
    async fn failed_execution_still_records_the_replay_guard() {
        let store = Local::default();
        let cutoff: DateTime<Utc> = "2026-06-01T00:00:00Z".parse().unwrap();
        let res = unreachable_client()
            .execute_and_record_guard(&log_drop_preview(cutoff), &store)
            .await;
        assert!(res.is_err(), "the unreachable Doris must fail the purge");
        let guard = load_purge_guard(&store, "lot_hist").await.unwrap();
        assert_eq!(
            guard.and_then(|g| g.log).and_then(|b| b.purged_before_time),
            Some(cutoff),
            "the guard must be recorded before any partition is touched"
        );
    }

    /// A refused raw purge never touches data, so it must not record a guard either.
    #[tokio::test]
    async fn refused_raw_purge_records_no_guard() {
        let store = Local::default();
        let cutoff: DateTime<Utc> = "2026-06-01T00:00:00Z".parse().unwrap();
        let mut preview = log_drop_preview(cutoff);
        preview.layer = DorisPurgeLayer::Raw;
        let res = unreachable_client()
            .execute_and_record_guard(&preview, &store)
            .await;
        assert!(matches!(res, Err(Error::InvalidInput(_))), "{res:?}");
        assert!(
            load_purge_guard(&store, "lot_hist")
                .await
                .unwrap()
                .is_none()
        );
    }

    fn cancelled() -> dse_core::CancelToken {
        let t = dse_core::CancelToken::new();
        t.cancel("operator");
        t
    }

    /// Review rv-jobs #2: a cancelled purge records no replay guard and opens no connection
    /// (the unreachable client would fail with a backend error if it tried).
    #[tokio::test]
    async fn cancelled_purge_records_no_guard_and_touches_nothing() {
        let store = Local::default();
        let cutoff: DateTime<Utc> = "2026-06-01T00:00:00Z".parse().unwrap();
        let res = cancelled()
            .scope(unreachable_client().execute_and_record_guard(&log_drop_preview(cutoff), &store))
            .await;
        assert!(matches!(res, Err(Error::Cancelled(_))), "{res:?}");
        assert!(
            load_purge_guard(&store, "lot_hist")
                .await
                .unwrap()
                .is_none()
        );
    }

    /// Review rv-jobs #2: `dynamic_partition_ttl` (one ALTER) and the backup cleanup (DROP TABLE
    /// per backup) stop before any statement once cancelled.
    #[tokio::test]
    async fn cancelled_dynamic_partition_ttl_and_backup_cleanup_send_no_ddl() {
        let cutoff: DateTime<Utc> = "2026-06-01T00:00:00Z".parse().unwrap();
        let mut preview = log_drop_preview(cutoff);
        preview.layer = DorisPurgeLayer::Raw;
        preview.allow_raw_purge = true;
        preview.method = DorisPurgeMethod::DynamicPartitionTtl(DynamicPartitionConfig::days(30));
        let res = cancelled()
            .scope(unreachable_client().execute(&preview))
            .await;
        assert!(matches!(res, Err(Error::Cancelled(_))), "{res:?}");

        let plan = BackupCleanupPlan {
            database: "dw".into(),
            evaluated_at: cutoff,
            entries: Vec::new(),
            drop_candidates: vec!["lot_hist__shadow".into()],
        };
        let res = cancelled()
            .scope(unreachable_client().execute_backup_cleanup(&plan, cutoff))
            .await;
        assert!(matches!(res, Err(Error::Cancelled(_))), "{res:?}");
        let res = cancelled()
            .scope(unreachable_client().drop_expired_backups("dw", cutoff))
            .await;
        assert!(matches!(res, Err(Error::Cancelled(_))), "{res:?}");
    }
}
