//! `dse-cli` — Thin HTTP CLI client (`dse`) for `dse-server`.
//!
//! All reads and mutations go through `dse-server`'s `/api/v1/*` JSON API so RBAC,
//! two-person approvals, config validation, and append-only audit trails apply uniformly.

pub mod cli;
pub mod client;
pub mod output;
pub mod yaml;

use crate::cli::{
    ApprovalsAction, AuditAction, Cli, Command, ConfigAction, EXIT_BAD_INPUT, EXIT_OK, JobsAction,
    MetaAction, PurgeAction, ReplayAction, RequestsAction, SchedulesAction, SourcesAction,
    TableCheckpointAction, TablesAction, TokenAction, TokensAction, UsersAction,
};
use crate::client::{ApiClient, CliError, check_server_transport, resolve_token};
use crate::output::{summarize_json_diff, write_json, write_table};
use clap::Parser;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::ffi::OsString;
use std::io::Write;

// ---------------------------------------------------------------------------
// Wire DTOs matching `dse-server`'s `/api/v1/*` payloads
// ---------------------------------------------------------------------------

/// `base` with the tuning flags that were given applied over it.
fn tuning_from_args(
    a: &crate::cli::TuningArgs,
    base: dse_core::TableTuning,
) -> Result<dse_core::TableTuning, CliError> {
    let mut t = base;
    t.rewind_window_secs = a.rewind_window_secs.or(t.rewind_window_secs);
    t.max_rows = a.max_rows.or(t.max_rows);
    t.max_bytes = a.max_bytes.or(t.max_bytes);
    t.poll_interval_ms = a.poll_interval_ms.or(t.poll_interval_ms);
    t.poll_max_ms = a.poll_max_ms.or(t.poll_max_ms);
    if let Some(m) = &a.chunk_method {
        t.chunk_method = Some(
            dse_core::ChunkMethodSetting::parse(m)
                .map_err(|e| CliError::bad_input(e.to_string()))?,
        );
    }
    t.chunk_column = a.chunk_column.clone().or(t.chunk_column);
    t.incr_overlap_secs = a.incr_overlap_secs.or(t.incr_overlap_secs);
    t.incr_safety_secs = a.incr_safety_secs.or(t.incr_safety_secs);
    t.incr_overlap_units = a.incr_overlap_units.or(t.incr_overlap_units);
    t.checkpoint_interval_secs = a.checkpoint_interval_secs.or(t.checkpoint_interval_secs);
    t.validate()
        .map_err(|e| CliError::bad_input(e.to_string()))?;
    Ok(t)
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct SourceItem {
    version: u64,
    name: String,
    kind: String,
    source_group: Option<String>,
    dsn: String,
    username: String,
    secret_ref: String,
    timezone: String,
    change_probe: bool,
    enabled: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    default_owner: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    hole_suspect_after_secs: Option<u64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct CheckpointStatus {
    has_checkpoint: bool,
    token: u64,
    epoch: u32,
    high_watermark: u64,
    hole_count: usize,
    suspect_hole_count: usize,
    last_batch_id: u64,
    applied_batch_id: u64,
    lag_seconds: Option<u64>,
    lag_display: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    source_name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    rewind_apply_barrier: Option<u64>,
    #[serde(default)]
    capture_mode: dse_core::CdcCaptureMode,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    hw_ts_micros: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    hw_ts_display: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    unsettled_buckets: Option<usize>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    last_sweep_ms: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    last_sweep_display: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    time_paused_reason: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    time_paused_code: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    reconciled_through_micros: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    reconciled_through_display: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct BootstrapStatusItem {
    bootstrapped_at: String,
    log_state: String,
    raw_state: String,
    raw_v_state: String,
    clean: bool,
    #[serde(default)]
    drift_items: Vec<String>,
    #[serde(default)]
    error: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct UserItem {
    username: String,
    role: String,
    enabled: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct TableItem {
    version: u64,
    name: String,
    source: String,
    mode: String,
    src_table: String,
    cdc_table: Option<String>,
    uk_cols: Vec<String>,
    seq_column: Option<String>,
    group_commit: String,
    two_phase_commit: bool,
    #[serde(default)]
    max_wait_ms: Option<u64>,
    #[serde(default)]
    tuning: dse_core::TableTuning,
    #[serde(default)]
    cdc_capture: dse_core::time_capture::CdcCaptureSpec,
    #[serde(default)]
    accept_dst_fallback_risk: bool,
    #[serde(default)]
    accept_tied_order_risk: bool,
    #[serde(default)]
    accept_late_commit_risk: bool,
    paused: bool,
    checkpoint: CheckpointStatus,
    #[serde(default)]
    bootstrap: Option<BootstrapStatusItem>,
}

impl TableItem {
    fn is_time_capture(&self) -> bool {
        self.cdc_capture.mode == dse_core::CdcCaptureMode::Time
            || self.checkpoint.capture_mode == dse_core::CdcCaptureMode::Time
    }
}

fn format_table_list_row(t: &TableItem) -> Vec<String> {
    let is_time = t.is_time_capture();
    let mode = if is_time {
        if t.accept_dst_fallback_risk {
            format!("{}(time,dst-risk)", t.mode)
        } else {
            format!("{}(time)", t.mode)
        }
    } else if t.accept_late_commit_risk {
        format!("{}(late-commit-risk)", t.mode)
    } else {
        t.mode.clone()
    };
    let status = if let Some(reason) = &t.checkpoint.time_paused_reason {
        // The server's code (DSE-013 rows deleted, DSE-014 clock step, unknown); an older
        // server only sends the reason, which starts with `CODE: `.
        let code = t.checkpoint.time_paused_code.clone().or_else(|| {
            reason
                .split_once(':')
                .map(|(c, _)| c.trim().to_string())
                .filter(|c| c.starts_with("DSE-"))
        });
        format!("paused({})", code.as_deref().unwrap_or("time"))
    } else if t.paused {
        "paused".into()
    } else {
        "active".into()
    };
    let hw = if !t.checkpoint.has_checkpoint {
        "-".into()
    } else if is_time {
        t.checkpoint
            .hw_ts_display
            .clone()
            .unwrap_or_else(|| "-".into())
    } else {
        t.checkpoint.high_watermark.to_string()
    };
    let holes_or_unsettled = if is_time {
        format!("unsettled={}", t.checkpoint.unsettled_buckets.unwrap_or(0))
    } else {
        format!(
            "{}/{}",
            t.checkpoint.hole_count, t.checkpoint.suspect_hole_count
        )
    };
    let batch = if t.checkpoint.has_checkpoint {
        t.checkpoint.last_batch_id.to_string()
    } else {
        "-".into()
    };
    vec![
        t.name.clone(),
        t.source.clone(),
        mode,
        status,
        hw,
        holes_or_unsettled,
        batch,
        t.checkpoint.lag_display.clone(),
    ]
}

fn format_table_show_rows(t: &TableItem) -> Vec<Vec<String>> {
    let is_time = t.is_time_capture();
    let mut rows = vec![
        vec!["name".into(), t.name.clone()],
        vec!["version".into(), t.version.to_string()],
        vec!["source".into(), t.source.clone()],
        vec!["mode".into(), t.mode.clone()],
        vec!["src_table".into(), t.src_table.clone()],
        vec![
            "cdc_table".into(),
            t.cdc_table.clone().unwrap_or_else(|| "-".into()),
        ],
        vec!["uk_cols".into(), t.uk_cols.join(",")],
        vec![
            "seq_column".into(),
            t.seq_column.clone().unwrap_or_else(|| "-".into()),
        ],
        vec!["group_commit".into(), t.group_commit.clone()],
        vec!["two_phase_commit".into(), t.two_phase_commit.to_string()],
        vec![
            "max_wait_ms".into(),
            t.max_wait_ms
                .map(|ms| format!("{ms} ms"))
                .unwrap_or_else(|| "-".into()),
        ],
        vec!["paused".into(), t.paused.to_string()],
    ];
    if let Ok(serde_json::Value::Object(m)) = serde_json::to_value(&t.tuning) {
        for (k, v) in m {
            rows.push(vec![
                format!("tuning.{k}"),
                v.to_string().trim_matches('"').into(),
            ]);
        }
    }
    if is_time {
        rows.push(vec!["cdc_capture.mode".into(), "time".into()]);
        if let Some(scn) = &t.cdc_capture.scn_column {
            rows.push(vec!["cdc_capture.scn_column".into(), scn.clone()]);
        }
        rows.push(vec![
            "accept_dst_fallback_risk".into(),
            t.accept_dst_fallback_risk.to_string(),
        ]);
        rows.push(vec![
            "accept_tied_order_risk".into(),
            t.accept_tied_order_risk.to_string(),
        ]);
        rows.push(vec![
            "checkpoint.has_checkpoint".into(),
            t.checkpoint.has_checkpoint.to_string(),
        ]);
        rows.push(vec![
            "checkpoint.hw_ts".into(),
            t.checkpoint
                .hw_ts_display
                .clone()
                .unwrap_or_else(|| "-".into()),
        ]);
        let lag = match t.checkpoint.lag_seconds {
            Some(s) => format!("{s}s ({})", t.checkpoint.lag_display),
            None => t.checkpoint.lag_display.clone(),
        };
        rows.push(vec!["checkpoint.lag".into(), lag]);
        rows.push(vec![
            "checkpoint.unsettled_buckets".into(),
            t.checkpoint.unsettled_buckets.unwrap_or(0).to_string(),
        ]);
        rows.push(vec![
            "checkpoint.last_sweep".into(),
            t.checkpoint
                .last_sweep_display
                .clone()
                .unwrap_or_else(|| "-".into()),
        ]);
        rows.push(vec![
            "checkpoint.paused_reason".into(),
            t.checkpoint
                .time_paused_reason
                .clone()
                .unwrap_or_else(|| "-".into()),
        ]);
        rows.push(vec![
            "checkpoint.reconciled_through".into(),
            t.checkpoint
                .reconciled_through_display
                .clone()
                .unwrap_or_else(|| "-".into()),
        ]);
        rows.push(vec![
            "checkpoint.last_batch_id".into(),
            t.checkpoint.last_batch_id.to_string(),
        ]);
    } else {
        rows.push(vec![
            "checkpoint.has_checkpoint".into(),
            t.checkpoint.has_checkpoint.to_string(),
        ]);
        rows.push(vec![
            "checkpoint.high_watermark".into(),
            t.checkpoint.high_watermark.to_string(),
        ]);
        rows.push(vec![
            "checkpoint.holes".into(),
            format!(
                "{} (suspect={})",
                t.checkpoint.hole_count, t.checkpoint.suspect_hole_count
            ),
        ]);
        rows.push(vec![
            "checkpoint.last_batch_id".into(),
            t.checkpoint.last_batch_id.to_string(),
        ]);
        rows.push(vec![
            "checkpoint.lag".into(),
            t.checkpoint.lag_display.clone(),
        ]);
    }
    rows
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct ScheduleItem {
    version: u64,
    name: String,
    sync_table: Option<String>,
    job_kind: String,
    cron: String,
    timezone: String,
    misfire_policy: String,
    overlap_policy: String,
    paused: bool,
    #[serde(default)]
    next_fires: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct ScheduleRunResponse {
    schedule: String,
    table: String,
    job_kind: String,
    split_id: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct WorkItem {
    id: u64,
    job_id: u64,
    table: String,
    payload_kind: String,
    #[serde(default)]
    job_kind: Option<String>,
    #[serde(default)]
    approval_id: Option<u64>,
    #[serde(default)]
    schedule_name: Option<String>,
    estimated_rows: Option<u64>,
    state: String,
    owner: Option<String>,
    token: Option<u64>,
    expires_at: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct LeaseItem {
    key: String,
    owner: String,
    token: u64,
    expires_at: String,
    active: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct JobCancelResponse {
    id: u64,
    state: String,
    job_state: String,
    kind: String,
    table: String,
    requested_by: String,
    reason: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct JobsResponse {
    work_items: Vec<WorkItem>,
    leases: Vec<LeaseItem>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct WorkerItem {
    id: String,
    host: String,
    version: String,
    capabilities: Vec<String>,
    started_at: String,
    heartbeat_at: String,
    expires_at: String,
    is_leader: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct ClusterResponse {
    store_mode: String,
    config_version: u64,
    leader: Option<LeaseItem>,
    workers: Vec<WorkerItem>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct PurgePreviewSummaryItem {
    target: String,
    method: String,
    #[serde(default)]
    partitions: Vec<String>,
    #[serde(default)]
    estimated_rows: Option<u64>,
    #[serde(default)]
    estimated_batches: Option<u64>,
    #[serde(default)]
    allow_raw_purge: bool,
    #[serde(default)]
    note: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct ReplayPreview {
    action: String,
    target_table: String,
    params: Value,
    reason: String,
    table_found: bool,
    bound_source: Option<String>,
    sync_mode: Option<String>,
    checkpoint_hw: Option<u64>,
    checkpoint_holes: usize,
    checkpoint_last_batch: Option<u64>,
    impact_summary: String,
    #[serde(default)]
    purge_preview: Option<PurgePreviewSummaryItem>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct ApprovalItem {
    id: u64,
    action: String,
    target_table: String,
    params: Value,
    reason: String,
    requested_by: String,
    requested_at: String,
    status: String,
    decided_by: Option<String>,
    decided_at: Option<String>,
    decision_note: Option<String>,
    emergency: bool,
    execution_stub: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct AuditItem {
    id: u64,
    timestamp: String,
    actor: String,
    role: String,
    action: String,
    target: String,
    result: String,
    emergency: bool,
    reason: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct ConfigBundle {
    #[serde(default)]
    config_version: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    meta_profile: Option<Value>,
    #[serde(default)]
    sources: Vec<Value>,
    #[serde(default)]
    tables: Vec<Value>,
    #[serde(default)]
    schedules: Vec<Value>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct ConfigDiffItem {
    kind: String,
    name: String,
    action: String,
    #[serde(default)]
    before: Option<Value>,
    after: Value,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct ConfigImportResponse {
    dry_run: bool,
    applied_count: usize,
    config_version: u64,
    changes: Vec<ConfigDiffItem>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct ApiTokenItem {
    id: u64,
    name: String,
    owner_user: String,
    role: String,
    created_by: String,
    created_at: String,
    expires_at: String,
    last_used_at: Option<String>,
    revoked_at: Option<String>,
    status: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct CreatedApiTokenItem {
    token: ApiTokenItem,
    plaintext: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct MetaColumnEntry {
    logical_key: String,
    default_name: String,
    physical_name: String,
    is_overridden: bool,
    layers: Vec<String>,
    comment_tag: String,
    renamable: bool,
    #[serde(default)]
    policy_note: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct MetaProfileResponse {
    version: u64,
    names: Value,
    columns: Vec<MetaColumnEntry>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct MetaTableResponse {
    table: String,
    version: u64,
    source_columns: Vec<String>,
    names: Value,
    columns: Vec<MetaColumnEntry>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct MetaRevisionItem {
    table: String,
    version: u64,
    names: Value,
    changed_by: String,
    changed_at_ms: i64,
    #[serde(default)]
    reason: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct MetaRenameChangeItem {
    logical_key: String,
    old_name: String,
    new_name: String,
    layers: Vec<String>,
    comment_tag: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct MetaRenamePreviewItem {
    table: String,
    from_version: u64,
    to_version: u64,
    reason: String,
    changes: Vec<MetaRenameChangeItem>,
    next_names: Value,
}

fn parse_key_value_overrides(raw: &[String]) -> Result<BTreeMap<String, String>, CliError> {
    let mut map = BTreeMap::new();
    for item in raw {
        let Some((k, v)) = item.split_once('=') else {
            return Err(CliError::bad_input(format!(
                "invalid --set value '{item}': expected KEY=PHYSICAL_NAME"
            )));
        };
        let key = k.trim();
        if key.is_empty() {
            return Err(CliError::bad_input(format!(
                "invalid --set value '{item}': empty logical key"
            )));
        }
        map.insert(key.to_string(), v.trim().to_string());
    }
    Ok(map)
}

fn write_meta_columns_table(
    out: &mut dyn Write,
    columns: &[MetaColumnEntry],
) -> std::io::Result<()> {
    let rows: Vec<Vec<String>> = columns
        .iter()
        .map(|c| {
            vec![
                c.logical_key.clone(),
                c.physical_name.clone(),
                if c.is_overridden {
                    "override"
                } else {
                    "default"
                }
                .into(),
                c.layers.join(","),
                c.comment_tag.clone(),
                if c.renamable {
                    "renamable"
                } else {
                    "creation-only"
                }
                .into(),
            ]
        })
        .collect();
    write_table(
        out,
        &[
            "LOGICAL_KEY",
            "PHYSICAL_NAME",
            "STATUS",
            "LAYERS",
            "COMMENT_TAG",
            "POLICY",
        ],
        &rows,
    )
}

// ---------------------------------------------------------------------------
// Entrypoint helper (testable without spawning a subprocess)
// ---------------------------------------------------------------------------

/// Parse CLI args, execute against `dse-server`, write output to `out`/`err`, and return exit code:
/// - `0` ok
/// - `2` bad input
/// - `3` not authorized
/// - `4` server error
pub async fn run_with_args<I, T>(
    args: I,
    env_token: Option<&str>,
    out: &mut dyn Write,
    err: &mut dyn Write,
) -> i32
where
    I: IntoIterator<Item = T>,
    T: Into<OsString> + Clone,
{
    let parsed = match Cli::try_parse_from(args) {
        Ok(c) => c,
        Err(e) => {
            let code = match e.kind() {
                clap::error::ErrorKind::DisplayHelp | clap::error::ErrorKind::DisplayVersion => {
                    let _ = write!(out, "{e}");
                    EXIT_OK
                }
                _ => {
                    let _ = write!(err, "{e}");
                    EXIT_BAD_INPUT
                }
            };
            return code;
        }
    };

    match execute(parsed, env_token, out, err).await {
        Ok(()) => EXIT_OK,
        Err(e) => {
            let _ = writeln!(err, "error: {}", e.message);
            e.exit_code
        }
    }
}

/// `dse token create`: authenticate with username and password and mint a self-owned token.
async fn token_self_service(
    cli: &Cli,
    action: &TokenAction,
    out: &mut dyn Write,
) -> Result<(), CliError> {
    let io_err = |e: std::io::Error| CliError::server_error(format!("output write failed: {e}"));
    let TokenAction::Create {
        username,
        id_token_file,
        password_file,
        password_env,
        name,
        role,
        expires_days,
    } = action;
    let payload = if let Some(path) = id_token_file {
        let raw = std::fs::read_to_string(path).map_err(|e| {
            CliError::bad_input(format!(
                "failed to read ID token file '{}': {e}",
                path.display()
            ))
        })?;
        let id_token = raw.trim();
        if id_token.is_empty() {
            return Err(CliError::bad_input("ID token file is empty"));
        }
        json!({
            "id_token": id_token,
            "name": name,
            "role": role,
            "expires_in_days": expires_days,
        })
    } else {
        let username = username.as_deref().unwrap_or_default();
        let password = read_password(password_file.as_deref(), password_env)?;
        json!({
            "username": username,
            "password": password,
            "name": name,
            "role": role,
            "expires_in_days": expires_days,
        })
    };
    let api = ApiClient::anonymous(&cli.server)?;
    let created: CreatedApiTokenItem = api.post_json("/api/v1/tokens/self", &payload).await?;
    if cli.json {
        write_json(out, &created).map_err(io_err)?;
    } else {
        let rows = vec![
            vec!["id".into(), created.token.id.to_string()],
            vec!["name".into(), created.token.name],
            vec!["owner".into(), created.token.owner_user],
            vec!["role".into(), created.token.role],
            vec!["expires_at".into(), created.token.expires_at],
            vec!["token (shown once)".into(), created.plaintext],
        ];
        write_table(out, &["FIELD", "VALUE"], &rows).map_err(io_err)?;
    }
    Ok(())
}

fn read_password(
    password_file: Option<&std::path::Path>,
    password_env: &str,
) -> Result<String, CliError> {
    let password = match password_file {
        Some(path) => {
            let raw = std::fs::read_to_string(path).map_err(|e| {
                CliError::bad_input(format!(
                    "failed to read password file '{}': {e}",
                    path.display()
                ))
            })?;
            raw.lines().next().unwrap_or("").to_string()
        }
        None => std::env::var(password_env).unwrap_or_default(),
    };
    if password.is_empty() {
        return Err(CliError::bad_input(format!(
            "missing password: pass --password-file or set {password_env}"
        )));
    }
    Ok(password)
}

/// Parse `--set FIELD=VALUE` pairs of `dse tables identity-change` into the request's
/// `changes` object (`uk_cols` as a list, empty/`null` as JSON null).
fn parse_identity_sets(pairs: &[String]) -> Result<serde_json::Map<String, Value>, CliError> {
    let mut out = serde_json::Map::new();
    for p in pairs {
        let (k, v) = p
            .split_once('=')
            .ok_or_else(|| CliError::bad_input(format!("--set expects FIELD=VALUE, got '{p}'")))?;
        let k = k.trim();
        let v = v.trim();
        let value = match k {
            "uk_cols" => json!(
                v.split(',')
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .collect::<Vec<_>>()
            ),
            // JSON object, e.g. {"QTY":{"kind":"decimal","precision":38,"scale":18}}; empty
            // or `null` clears every override.
            "number_overrides" if v.is_empty() || v == "null" => json!({}),
            "number_overrides" => {
                let parsed: Value = serde_json::from_str(v).map_err(|e| {
                    CliError::bad_input(format!("number_overrides must be a JSON object: {e}"))
                })?;
                if !parsed.is_object() {
                    return Err(CliError::bad_input(
                        "number_overrides must be a JSON object keyed by column",
                    ));
                }
                parsed
            }
            "cdc_table" | "seq_column" if v.is_empty() || v == "null" => Value::Null,
            "source" | "mode" | "src_table" | "cdc_table" | "seq_column" => json!(v),
            "accept_late_commit_risk" | "accept_dst_fallback_risk" => match v {
                "true" => json!(true),
                "false" => json!(false),
                _ => {
                    return Err(CliError::bad_input(format!(
                        "{k} takes true or false, got '{v}'"
                    )));
                }
            },
            other => {
                return Err(CliError::bad_input(format!(
                    "unsupported identity field '{other}' (source, mode, src_table, cdc_table, uk_cols, seq_column, number_overrides, accept_late_commit_risk, accept_dst_fallback_risk for batch_incr)"
                )));
            }
        };
        if out.insert(k.to_string(), value).is_some() {
            return Err(CliError::bad_input(format!("--set {k} given twice")));
        }
    }
    Ok(out)
}

fn validate_path_segment<'a>(label: &str, name: &'a str) -> Result<&'a str, CliError> {
    let trimmed = name.trim();
    if trimmed.is_empty()
        || trimmed.contains('/')
        || trimmed.contains('\\')
        || trimmed.contains('?')
        || trimmed.contains('#')
        || trimmed == "."
        || trimmed == ".."
    {
        return Err(CliError::bad_input(format!("invalid {label} '{name}'")));
    }
    Ok(trimmed)
}

async fn execute(
    cli: Cli,
    env_token: Option<&str>,
    out: &mut dyn Write,
    err: &mut dyn Write,
) -> Result<(), CliError> {
    check_server_transport(&cli.server, cli.insecure)?;
    if cli.insecure {
        let _ = writeln!(
            err,
            "warning: --insecure: credentials may be sent unencrypted to {}",
            cli.server.trim()
        );
    }
    if let Command::Token { action } = &cli.command {
        return token_self_service(&cli, action, out).await;
    }
    let token = resolve_token(cli.token_file.as_deref(), env_token)?;
    let api = ApiClient::new(&cli.server, token)?;

    let io_err = |e: std::io::Error| CliError::server_error(format!("output write failed: {e}"));

    match cli.command {
        Command::Sources { action } => match action {
            SourcesAction::List => {
                let items: Vec<SourceItem> = api.get_json("/api/v1/sources").await?;
                if cli.json {
                    write_json(out, &items).map_err(io_err)?;
                } else {
                    let rows: Vec<Vec<String>> = items
                        .into_iter()
                        .map(|s| {
                            vec![
                                s.name,
                                s.kind,
                                s.dsn,
                                s.username,
                                s.secret_ref,
                                s.timezone,
                                if s.change_probe { "on" } else { "off" }.into(),
                                if s.enabled { "enabled" } else { "disabled" }.into(),
                            ]
                        })
                        .collect();
                    write_table(
                        out,
                        &[
                            "NAME",
                            "KIND",
                            "DSN",
                            "USER",
                            "SECRET_REF",
                            "TIMEZONE",
                            "PROBE",
                            "STATUS",
                        ],
                        &rows,
                    )
                    .map_err(io_err)?;
                }
            }
            SourcesAction::Show { name } => {
                let seg = validate_path_segment("source name", &name)?;
                let item: SourceItem = api.get_json(&format!("/api/v1/sources/{seg}")).await?;
                if cli.json {
                    write_json(out, &item).map_err(io_err)?;
                } else {
                    let rows = vec![
                        vec!["name".into(), item.name],
                        vec!["version".into(), item.version.to_string()],
                        vec!["kind".into(), item.kind],
                        vec![
                            "source_group".into(),
                            item.source_group.unwrap_or_else(|| "-".into()),
                        ],
                        vec!["dsn".into(), item.dsn],
                        vec!["username".into(), item.username],
                        vec!["secret_ref".into(), item.secret_ref],
                        vec!["timezone".into(), item.timezone],
                        vec!["change_probe".into(), item.change_probe.to_string()],
                        vec!["enabled".into(), item.enabled.to_string()],
                    ];
                    write_table(out, &["FIELD", "VALUE"], &rows).map_err(io_err)?;
                }
            }
            SourcesAction::Create(args) => {
                let payload = json!({
                    "name": args.name,
                    "kind": args.kind,
                    "source_group": args.source_group,
                    "dsn": args.dsn,
                    "username": args.username,
                    "secret_ref": args.secret_ref,
                    "timezone": args.timezone,
                    "change_probe": args.change_probe,
                    "enabled": !args.disabled,
                    "default_owner": args.default_owner,
                    "hole_suspect_after_secs": args.hole_suspect_after_secs,
                });
                let item: SourceItem = api.post_json("/api/v1/sources", &payload).await?;
                if cli.json {
                    write_json(out, &item).map_err(io_err)?;
                } else {
                    writeln!(
                        out,
                        "created source '{}' (kind={}, version={})",
                        item.name, item.kind, item.version
                    )
                    .map_err(io_err)?;
                }
            }
        },

        Command::Tables { action } => match action {
            TablesAction::List => {
                let items: Vec<TableItem> = api.get_json("/api/v1/tables").await?;
                if cli.json {
                    write_json(out, &items).map_err(io_err)?;
                } else {
                    let rows: Vec<Vec<String>> = items.iter().map(format_table_list_row).collect();
                    write_table(
                        out,
                        &[
                            "TABLE",
                            "SOURCE",
                            "MODE",
                            "STATUS",
                            "HW",
                            "HOLES/UNSETTLED",
                            "LAST_BATCH",
                            "LAG",
                        ],
                        &rows,
                    )
                    .map_err(io_err)?;
                }
            }
            TablesAction::Show { name } => {
                let seg = validate_path_segment("table name", &name)?;
                let t: TableItem = api.get_json(&format!("/api/v1/tables/{seg}")).await?;
                if cli.json {
                    write_json(out, &t).map_err(io_err)?;
                } else {
                    let rows = format_table_show_rows(&t);
                    write_table(out, &["FIELD", "VALUE"], &rows).map_err(io_err)?;
                }
            }
            TablesAction::Create(args) => {
                let uk_cols: Vec<String> = args
                    .uk_cols
                    .iter()
                    .flat_map(|s| s.split(','))
                    .map(|s| s.trim().to_string())
                    .filter(|s| !s.is_empty())
                    .collect();
                let meta_columns = parse_key_value_overrides(&args.meta_overrides)?;
                let payload = json!({
                    "name": args.name,
                    "source": args.source,
                    "mode": args.mode,
                    "src_table": args.src_table,
                    "cdc_table": args.cdc_table,
                    "uk_cols": uk_cols,
                    "seq_column": args.seq_column,
                    "group_commit": args.group_commit,
                    "two_phase_commit": args.two_phase_commit,
                    "paused": args.paused,
                    "max_wait_ms": args.max_wait_ms,
                    "tuning": tuning_from_args(&args.tuning, dse_core::TableTuning::default())?,
                    "meta_columns": meta_columns,
                    "meta_columns_version": 1,
                });
                let path = if args.no_default_reconcile {
                    "/api/v1/tables?default_reconcile=false"
                } else {
                    "/api/v1/tables"
                };
                let item: TableItem = api.post_json(path, &payload).await?;
                if cli.json {
                    write_json(out, &item).map_err(io_err)?;
                } else {
                    writeln!(
                        out,
                        "created table '{}' (source={}, mode={}, version={})",
                        item.name, item.source, item.mode, item.version
                    )
                    .map_err(io_err)?;
                }
            }
            TablesAction::MigratePlan(args) => {
                let seg = validate_path_segment("table name", &args.name)?;
                let mut query = Vec::new();
                for (k, v) in [
                    ("settle_window_secs", args.settle_window_secs),
                    ("sweep_interval_secs", args.sweep_interval_secs),
                    ("safety_lag_ms", args.safety_lag_ms),
                    ("max_span_secs", args.max_span_secs),
                ] {
                    if let Some(v) = v {
                        query.push(format!("{k}={v}"));
                    }
                }
                if let Some(scn) = &args.scn_column {
                    if scn.is_empty()
                        || !scn
                            .chars()
                            .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '$')
                    {
                        return Err(CliError::bad_input(
                            "--scn-column must be a plain column name (letters, digits, _ or $)",
                        ));
                    }
                    query.push(format!("scn_column={scn}"));
                }
                let path = if query.is_empty() {
                    format!("/api/v1/tables/{seg}/migrate-plan")
                } else {
                    format!("/api/v1/tables/{seg}/migrate-plan?{}", query.join("&"))
                };
                let plan: dse_core::migrate_plan::MigratePlan = api.get_json(&path).await?;
                if cli.json {
                    write_json(out, &plan).map_err(io_err)?;
                } else {
                    write!(out, "{}", dse_core::migrate_plan::render(&plan)).map_err(io_err)?;
                }
            }
            TablesAction::Tuning(args) => {
                let seg = validate_path_segment("table name", &args.name)?;
                let base = if args.reset {
                    dse_core::TableTuning::default()
                } else {
                    let current: TableItem = api.get_json(&format!("/api/v1/tables/{seg}")).await?;
                    current.tuning
                };
                let tuning = tuning_from_args(&args.tuning, base)?;
                let v: Value = api
                    .post_json(&format!("/api/v1/tables/{seg}/tuning"), &tuning)
                    .await?;
                if cli.json {
                    write_json(out, &v).map_err(io_err)?;
                } else {
                    writeln!(
                        out,
                        "table '{seg}' tuning set (version={}); a running CDC stream applies a \
                         new poll interval within about 30 s without a restart",
                        v.get("version").and_then(Value::as_u64).unwrap_or_default()
                    )
                    .map_err(io_err)?;
                }
            }
            TablesAction::CdcCapture(args) => {
                let seg = validate_path_segment("table name", &args.name)?;
                let mut payload = json!({ "mode": args.mode });
                for (k, v) in [
                    ("settle_window_secs", args.settle_window_secs),
                    ("sweep_interval_secs", args.sweep_interval_secs),
                    ("safety_lag_ms", args.safety_lag_ms),
                    ("max_span_secs", args.max_span_secs),
                ] {
                    if let Some(v) = v {
                        payload[k] = json!(v);
                    }
                }
                if let Some(scn) = &args.scn_column {
                    payload["scn_column"] = json!(scn);
                }
                if let Some(reason) = &args.reason {
                    payload["reason"] = json!(reason);
                }
                if args.accept_dst_fallback_risk {
                    payload["accept_dst_fallback_risk"] = json!(true);
                }
                if args.accept_tied_order_risk {
                    payload["accept_tied_order_risk"] = json!(true);
                }
                // 200: the table (applied); 202: an approval request (identity-level change).
                let v: Value = api
                    .post_json(&format!("/api/v1/tables/{seg}/cdc-capture"), &payload)
                    .await?;
                if cli.json {
                    write_json(out, &v).map_err(io_err)?;
                } else if v.get("action").is_some() {
                    writeln!(
                        out,
                        "cdc capture change of '{seg}' needs two-person approval: request #{} \
                         is pending; once approved, the running CDC stream applies it by itself within \
                         about 30 s",
                        v.get("id").and_then(Value::as_u64).unwrap_or_default()
                    )
                    .map_err(io_err)?;
                } else {
                    writeln!(
                        out,
                        "table '{seg}' cdc capture set to {} (version={}); the running CDC \
                         stream restarts itself at a checkpoint within about 30 s",
                        args.mode,
                        v.get("version").and_then(Value::as_u64).unwrap_or_default()
                    )
                    .map_err(io_err)?;
                }
            }
            TablesAction::IdentityChange {
                name,
                set,
                reason,
                preview,
            } => {
                let seg = validate_path_segment("table name", &name)?;
                let changes = parse_identity_sets(&set)?;
                let reason = reason.unwrap_or_default();
                if !preview && reason.trim().is_empty() {
                    return Err(CliError::bad_input("--reason is required unless --preview"));
                }
                let payload = json!({
                    "changes": changes,
                    "reason": reason,
                    "dry_run": preview,
                });
                let resp: Value = api
                    .post_json(&format!("/api/v1/tables/{seg}/identity-change"), &payload)
                    .await?;
                if cli.json {
                    write_json(out, &resp).map_err(io_err)?;
                } else {
                    for c in resp["changes"].as_array().into_iter().flatten() {
                        writeln!(
                            out,
                            "{}: {} -> {}",
                            c["field"].as_str().unwrap_or("?"),
                            c["from"],
                            c["to"]
                        )
                        .map_err(io_err)?;
                    }
                    match resp["approval"]["id"].as_u64() {
                        Some(id) => writeln!(
                            out,
                            "submitted approval #{id} (UpdateTableIdentity on {name}, status={})",
                            resp["approval"]["status"].as_str().unwrap_or("?")
                        ),
                        None => writeln!(out, "preview only; nothing submitted"),
                    }
                    .map_err(io_err)?;
                }
            }
            TablesAction::RestoreBackup { name, reason } => {
                let seg = validate_path_segment("table name", &name)?;
                let req: ApprovalItem = api
                    .post_json(
                        &format!("/api/v1/tables/{seg}/restore-backup"),
                        &json!({ "reason": reason }),
                    )
                    .await?;
                if cli.json {
                    write_json(out, &req).map_err(io_err)?;
                } else {
                    writeln!(
                        out,
                        "submitted approval #{} (RestoreBackup on {}, status={}); a second \
                         approver must approve it before the worker swaps the backup back",
                        req.id, req.target_table, req.status
                    )
                    .map_err(io_err)?;
                }
            }
            TablesAction::Checkpoint { action } => match action {
                TableCheckpointAction::Show { name } => {
                    let seg = validate_path_segment("table name", &name)?;
                    let v: Value = api
                        .get_json(&format!("/api/v1/tables/{seg}/checkpoint"))
                        .await?;
                    if cli.json {
                        write_json(out, &v).map_err(io_err)?;
                    } else {
                        let rows = vec![
                            vec![
                                "table".into(),
                                v["table"].as_str().unwrap_or("-").to_string(),
                            ],
                            vec![
                                "sync_mode".into(),
                                v["sync_mode"].as_str().unwrap_or("-").to_string(),
                            ],
                            vec![
                                "capture_mode".into(),
                                v["capture_mode"].as_str().unwrap_or("-").to_string(),
                            ],
                            vec![
                                "effective_checkpoint_interval_secs".into(),
                                v["effective_checkpoint_interval_secs"].to_string(),
                            ],
                            vec!["epoch".into(), v["epoch"].to_string()],
                            vec!["high_watermark".into(), v["high_watermark"].to_string()],
                            vec!["last_batch_id".into(), v["last_batch_id"].to_string()],
                            vec!["applied_batch_id".into(), v["applied_batch_id"].to_string()],
                            vec!["coverage_ms".into(), v["coverage_ms"].to_string()],
                            vec!["incr_watermark".into(), v["incr_watermark"].to_string()],
                        ];
                        write_table(out, &["FIELD", "VALUE"], &rows).map_err(io_err)?;
                    }
                }
                TableCheckpointAction::Adjust {
                    name,
                    high_watermark,
                    time_coverage_ms,
                    incr_watermark,
                    clear_paused,
                    reason,
                } => {
                    let seg = validate_path_segment("table name", &name)?;
                    let body = json!({
                        "high_watermark": high_watermark,
                        "time_coverage_ms": time_coverage_ms,
                        "incr_watermark": incr_watermark,
                        "clear_paused": clear_paused,
                        "reason": reason,
                    });
                    let req: ApprovalItem = api
                        .post_json(&format!("/api/v1/tables/{seg}/checkpoint/adjust"), &body)
                        .await?;
                    if cli.json {
                        write_json(out, &req).map_err(io_err)?;
                    } else {
                        writeln!(
                            out,
                            "submitted approval #{} (AdjustCheckpoint on {}, status={}); a second \
                             approver must approve it before the worker adjusts the checkpoint",
                            req.id, req.target_table, req.status
                        )
                        .map_err(io_err)?;
                    }
                }
            },
            TablesAction::Pause { name } => {
                let seg = validate_path_segment("table name", &name)?;
                let v: Value = api
                    .post_empty(&format!("/api/v1/tables/{seg}/pause"))
                    .await?;
                if cli.json {
                    write_json(out, &v).map_err(io_err)?;
                } else {
                    writeln!(
                        out,
                        "table '{seg}' paused (version={})",
                        v.get("version").and_then(Value::as_u64).unwrap_or_default()
                    )
                    .map_err(io_err)?;
                }
            }
            TablesAction::Resume { name } => {
                let seg = validate_path_segment("table name", &name)?;
                let v: Value = api
                    .post_empty(&format!("/api/v1/tables/{seg}/resume"))
                    .await?;
                if cli.json {
                    write_json(out, &v).map_err(io_err)?;
                } else {
                    writeln!(
                        out,
                        "table '{seg}' resumed (version={})",
                        v.get("version").and_then(Value::as_u64).unwrap_or_default()
                    )
                    .map_err(io_err)?;
                }
            }
            TablesAction::Bootstrap { name } => {
                let seg = validate_path_segment("table name", &name)?;
                let status: BootstrapStatusItem = api
                    .post_empty(&format!("/api/v1/tables/{seg}/bootstrap"))
                    .await?;
                if cli.json {
                    write_json(out, &status).map_err(io_err)?;
                } else {
                    writeln!(
                        out,
                        "bootstrapped table '{}' (log={}, raw={}, raw_v={}, clean={}, drift={})",
                        seg,
                        status.log_state,
                        status.raw_state,
                        status.raw_v_state,
                        status.clean,
                        status.drift_items.len()
                    )
                    .map_err(io_err)?;
                }
            }
        },

        Command::Schedules { action } => match action {
            SchedulesAction::List => {
                let items: Vec<ScheduleItem> = api.get_json("/api/v1/schedules").await?;
                if cli.json {
                    write_json(out, &items).map_err(io_err)?;
                } else {
                    let rows: Vec<Vec<String>> = items
                        .into_iter()
                        .map(|s| {
                            vec![
                                s.name,
                                s.sync_table.unwrap_or_else(|| "-".into()),
                                s.job_kind,
                                s.cron,
                                s.timezone,
                                if s.paused { "paused" } else { "active" }.into(),
                                s.next_fires.first().cloned().unwrap_or_else(|| "-".into()),
                            ]
                        })
                        .collect();
                    write_table(
                        out,
                        &[
                            "NAME",
                            "TABLE",
                            "KIND",
                            "CRON",
                            "TIMEZONE",
                            "STATUS",
                            "NEXT_FIRE",
                        ],
                        &rows,
                    )
                    .map_err(io_err)?;
                }
            }
            SchedulesAction::Create(args) => {
                let params: Option<Value> = match args.params.as_deref() {
                    Some(raw) if !raw.trim().is_empty() => {
                        Some(serde_json::from_str(raw).map_err(|e| {
                            CliError::bad_input(format!("invalid --params JSON: {e}"))
                        })?)
                    }
                    _ => None,
                };
                let payload = json!({
                    "name": args.name,
                    "sync_table": args.table,
                    "job_kind": args.kind,
                    "cron": args.cron,
                    "timezone": args.timezone,
                    "misfire_policy": args.misfire_policy,
                    "overlap_policy": args.overlap_policy,
                    "paused": args.paused,
                    "params": params,
                });
                let item: ScheduleItem = api.post_json("/api/v1/schedules", &payload).await?;
                if cli.json {
                    write_json(out, &item).map_err(io_err)?;
                } else {
                    writeln!(
                        out,
                        "created schedule '{}' (kind={}, cron='{}', version={})",
                        item.name, item.job_kind, item.cron, item.version
                    )
                    .map_err(io_err)?;
                }
            }
            SchedulesAction::Pause { name } => {
                let seg = validate_path_segment("schedule name", &name)?;
                let item: ScheduleItem = api
                    .post_empty(&format!("/api/v1/schedules/{seg}/pause"))
                    .await?;
                if cli.json {
                    write_json(out, &item).map_err(io_err)?;
                } else {
                    writeln!(
                        out,
                        "schedule '{}' paused (version={})",
                        item.name, item.version
                    )
                    .map_err(io_err)?;
                }
            }
            SchedulesAction::Resume { name } => {
                let seg = validate_path_segment("schedule name", &name)?;
                let item: ScheduleItem = api
                    .post_empty(&format!("/api/v1/schedules/{seg}/resume"))
                    .await?;
                if cli.json {
                    write_json(out, &item).map_err(io_err)?;
                } else {
                    writeln!(
                        out,
                        "schedule '{}' resumed (version={})",
                        item.name, item.version
                    )
                    .map_err(io_err)?;
                }
            }
            SchedulesAction::RunNow { name } => {
                let seg = validate_path_segment("schedule name", &name)?;
                let resp: ScheduleRunResponse = api
                    .post_empty(&format!("/api/v1/schedules/{seg}/run-now"))
                    .await?;
                if cli.json {
                    write_json(out, &resp).map_err(io_err)?;
                } else {
                    writeln!(
                        out,
                        "enqueued split {} for schedule '{}' (table={}, kind={})",
                        resp.split_id, resp.schedule, resp.table, resp.job_kind
                    )
                    .map_err(io_err)?;
                }
            }
        },

        Command::Jobs { action } => match action {
            JobsAction::List => {
                let resp: JobsResponse = api.get_json("/api/v1/jobs").await?;
                if cli.json {
                    write_json(out, &resp).map_err(io_err)?;
                } else {
                    writeln!(out, "WORK QUEUE").map_err(io_err)?;
                    let w_rows: Vec<Vec<String>> = resp
                        .work_items
                        .into_iter()
                        .map(|w| {
                            vec![
                                w.id.to_string(),
                                w.job_id.to_string(),
                                w.table,
                                w.job_kind.unwrap_or(w.payload_kind),
                                w.approval_id
                                    .map(|a| format!("#{a}"))
                                    .or(w.schedule_name)
                                    .unwrap_or_else(|| "-".into()),
                                w.state,
                                w.owner.unwrap_or_else(|| "-".into()),
                                w.token.map(|t| t.to_string()).unwrap_or_else(|| "-".into()),
                                w.expires_at.unwrap_or_else(|| "-".into()),
                            ]
                        })
                        .collect();
                    write_table(
                        out,
                        &[
                            "SPLIT_ID", "JOB_ID", "TABLE", "KIND", "SOURCE", "STATE", "OWNER",
                            "TOKEN", "EXPIRES",
                        ],
                        &w_rows,
                    )
                    .map_err(io_err)?;

                    writeln!(out).map_err(io_err)?;
                    writeln!(out, "LEASES").map_err(io_err)?;
                    let l_rows: Vec<Vec<String>> = resp
                        .leases
                        .into_iter()
                        .map(|l| {
                            vec![
                                l.key,
                                l.owner,
                                l.token.to_string(),
                                if l.active { "active" } else { "expired" }.into(),
                                l.expires_at,
                            ]
                        })
                        .collect();
                    write_table(
                        out,
                        &["KEY", "OWNER", "TOKEN", "STATUS", "EXPIRES"],
                        &l_rows,
                    )
                    .map_err(io_err)?;
                }
            }
            JobsAction::Cancel { id, reason } => {
                let resp: JobCancelResponse = api
                    .post_json(
                        &format!("/api/v1/jobs/{id}/cancel"),
                        &json!({ "reason": reason }),
                    )
                    .await?;
                if cli.json {
                    write_json(out, &resp).map_err(io_err)?;
                } else {
                    writeln!(
                        out,
                        "cancel requested for job {} ({} on {}, {}); it stops at its next safe point",
                        resp.id, resp.kind, resp.table, resp.job_state
                    )
                    .map_err(io_err)?;
                }
            }
        },

        Command::Cluster => {
            let resp: ClusterResponse = api.get_json("/api/v1/cluster").await?;
            if cli.json {
                write_json(out, &resp).map_err(io_err)?;
            } else {
                let leader_str = match &resp.leader {
                    Some(l) => format!("{} (token={}, expires={})", l.owner, l.token, l.expires_at),
                    None => "none".into(),
                };
                writeln!(
                    out,
                    "store_mode={}  config_version=v{}  leader={}",
                    resp.store_mode, resp.config_version, leader_str
                )
                .map_err(io_err)?;
                writeln!(out).map_err(io_err)?;
                let rows: Vec<Vec<String>> = resp
                    .workers
                    .into_iter()
                    .map(|w| {
                        vec![
                            w.id,
                            if w.is_leader { "leader" } else { "-" }.into(),
                            w.host,
                            w.version,
                            w.capabilities.join(","),
                            w.heartbeat_at,
                            w.expires_at,
                        ]
                    })
                    .collect();
                write_table(
                    out,
                    &[
                        "WORKER_ID",
                        "ROLE",
                        "HOST",
                        "VERSION",
                        "CAPABILITIES",
                        "HEARTBEAT",
                        "EXPIRES",
                    ],
                    &rows,
                )
                .map_err(io_err)?;
            }
        }

        Command::Purge { action } => match action {
            PurgeAction::Preview(args) => {
                let mut params: Value = serde_json::from_str(&args.params)
                    .map_err(|e| CliError::bad_input(format!("invalid --params JSON: {e}")))?;
                let obj = params
                    .as_object_mut()
                    .ok_or_else(|| CliError::bad_input("--params must be a JSON object"))?;
                obj.entry("target".to_string())
                    .or_insert_with(|| Value::String(args.target.clone()));
                if let Some(ref method) = args.method {
                    obj.insert("method".to_string(), Value::String(method.clone()));
                }
                if args.allow_raw_purge {
                    obj.insert("allow_raw_purge".to_string(), Value::Bool(true));
                }
                let payload = json!({
                    "target_table": args.table,
                    "params": params,
                    "reason": args.reason,
                });
                let pv: ReplayPreview = api.post_json("/api/v1/purge/preview", &payload).await?;
                if cli.json {
                    write_json(out, &pv).map_err(io_err)?;
                } else {
                    let mut rows = vec![
                        vec!["action".into(), pv.action],
                        vec!["target_table".into(), pv.target_table],
                    ];
                    if let Some(pp) = pv.purge_preview {
                        rows.push(vec!["purge_target".into(), pp.target]);
                        rows.push(vec!["method".into(), pp.method]);
                        rows.push(vec![
                            "partitions".into(),
                            if pp.partitions.is_empty() {
                                "-".into()
                            } else {
                                pp.partitions.join(", ")
                            },
                        ]);
                        rows.push(vec![
                            "estimated_rows".into(),
                            pp.estimated_rows
                                .map(|r| r.to_string())
                                .unwrap_or_else(|| "-".into()),
                        ]);
                        if let Some(b) = pp.estimated_batches {
                            rows.push(vec!["estimated_batches".into(), b.to_string()]);
                        }
                        rows.push(vec![
                            "allow_raw_purge".into(),
                            pp.allow_raw_purge.to_string(),
                        ]);
                        if let Some(note) = pp.note {
                            rows.push(vec!["note".into(), note]);
                        }
                    }
                    rows.push(vec!["impact".into(), pv.impact_summary]);
                    write_table(out, &["FIELD", "VALUE"], &rows).map_err(io_err)?;
                }
            }
        },

        Command::Replay { action } => match action {
            ReplayAction::Preview(args) => {
                let params: Value = serde_json::from_str(&args.params)
                    .map_err(|e| CliError::bad_input(format!("invalid --params JSON: {e}")))?;
                let payload = json!({
                    "target_table": args.table,
                    "params": params,
                    "reason": args.reason,
                });
                let pv: ReplayPreview = api.post_json("/api/v1/replay/preview", &payload).await?;
                if cli.json {
                    write_json(out, &pv).map_err(io_err)?;
                } else {
                    let rows = vec![
                        vec!["action".into(), pv.action],
                        vec!["target_table".into(), pv.target_table],
                        vec!["table_found".into(), pv.table_found.to_string()],
                        vec![
                            "bound_source".into(),
                            pv.bound_source.unwrap_or_else(|| "-".into()),
                        ],
                        vec![
                            "sync_mode".into(),
                            pv.sync_mode.unwrap_or_else(|| "-".into()),
                        ],
                        vec![
                            "checkpoint_hw".into(),
                            pv.checkpoint_hw
                                .map(|v| v.to_string())
                                .unwrap_or_else(|| "-".into()),
                        ],
                        vec!["checkpoint_holes".into(), pv.checkpoint_holes.to_string()],
                        vec!["impact".into(), pv.impact_summary],
                    ];
                    write_table(out, &["FIELD", "VALUE"], &rows).map_err(io_err)?;
                }
            }
            ReplayAction::Submit(args) => {
                let params: Value = serde_json::from_str(&args.params)
                    .map_err(|e| CliError::bad_input(format!("invalid --params JSON: {e}")))?;
                let payload = json!({
                    "target_table": args.table,
                    "params": params,
                    "reason": args.reason,
                });
                let req: ApprovalItem = api.post_json("/api/v1/replay/submit", &payload).await?;
                if cli.json {
                    write_json(out, &req).map_err(io_err)?;
                } else {
                    writeln!(
                        out,
                        "submitted approval #{} ({} on {}, status={})",
                        req.id, req.action, req.target_table, req.status
                    )
                    .map_err(io_err)?;
                }
            }
        },

        Command::Approvals { action } => match action {
            ApprovalsAction::List { limit, before } => {
                let mut query = Vec::new();
                if let Some(l) = limit {
                    query.push(format!("limit={l}"));
                }
                if let Some(b) = before {
                    query.push(format!("before={b}"));
                }
                let path = if query.is_empty() {
                    "/api/v1/approvals".to_string()
                } else {
                    format!("/api/v1/approvals?{}", query.join("&"))
                };
                let (items, headers): (Vec<ApprovalItem>, _) =
                    api.get_json_with_headers(&path).await?;
                if let Some(nb) = headers
                    .get("x-dse-next-before")
                    .and_then(|v| v.to_str().ok())
                {
                    let _ = writeln!(err, "more requests: rerun with --before {nb}");
                }
                if cli.json {
                    write_json(out, &items).map_err(io_err)?;
                } else {
                    let rows: Vec<Vec<String>> = items
                        .into_iter()
                        .map(|a| {
                            vec![
                                a.id.to_string(),
                                a.action,
                                a.target_table,
                                a.requested_by,
                                a.decided_by.unwrap_or_else(|| "-".into()),
                                a.status,
                                a.reason,
                            ]
                        })
                        .collect();
                    write_table(
                        out,
                        &[
                            "ID",
                            "ACTION",
                            "TARGET",
                            "REQUESTER",
                            "REVIEWER",
                            "STATUS",
                            "REASON",
                        ],
                        &rows,
                    )
                    .map_err(io_err)?;
                }
            }
            ApprovalsAction::Submit(args) => {
                let params: Value = serde_json::from_str(&args.params)
                    .map_err(|e| CliError::bad_input(format!("invalid --params JSON: {e}")))?;
                let payload = json!({
                    "action": args.action,
                    "target_table": args.table,
                    "params": params,
                    "reason": args.reason,
                });
                let req: ApprovalItem = api.post_json("/api/v1/approvals", &payload).await?;
                if cli.json {
                    write_json(out, &req).map_err(io_err)?;
                } else {
                    writeln!(
                        out,
                        "submitted approval #{} ({} on {}, status={})",
                        req.id, req.action, req.target_table, req.status
                    )
                    .map_err(io_err)?;
                }
            }
            ApprovalsAction::Approve { id, note } => {
                let item: ApprovalItem = api
                    .post_json(
                        &format!("/api/v1/approvals/{id}/approve"),
                        &json!({ "note": note }),
                    )
                    .await?;
                if cli.json {
                    write_json(out, &item).map_err(io_err)?;
                } else {
                    writeln!(
                        out,
                        "approved #{} ({} on {}, status={})",
                        item.id, item.action, item.target_table, item.status
                    )
                    .map_err(io_err)?;
                }
            }
            ApprovalsAction::Reject { id, note } => {
                let item: ApprovalItem = api
                    .post_json(
                        &format!("/api/v1/approvals/{id}/reject"),
                        &json!({ "note": note }),
                    )
                    .await?;
                if cli.json {
                    write_json(out, &item).map_err(io_err)?;
                } else {
                    writeln!(
                        out,
                        "rejected #{} ({} on {}, status={})",
                        item.id, item.action, item.target_table, item.status
                    )
                    .map_err(io_err)?;
                }
            }
        },

        Command::Audit { action } => match action {
            AuditAction::Tail { limit } => {
                let lim = limit.clamp(1, 1000);
                let items: Vec<AuditItem> =
                    api.get_json(&format!("/api/v1/audit?limit={lim}")).await?;
                if cli.json {
                    write_json(out, &items).map_err(io_err)?;
                } else {
                    let rows: Vec<Vec<String>> = items
                        .into_iter()
                        .map(|e| {
                            vec![
                                e.id.to_string(),
                                e.timestamp,
                                e.actor,
                                e.role,
                                e.action,
                                e.target,
                                e.result,
                                if e.emergency { "YES" } else { "-" }.into(),
                            ]
                        })
                        .collect();
                    write_table(
                        out,
                        &[
                            "ID",
                            "TIMESTAMP",
                            "ACTOR",
                            "ROLE",
                            "ACTION",
                            "TARGET",
                            "RESULT",
                            "EMERGENCY",
                        ],
                        &rows,
                    )
                    .map_err(io_err)?;
                }
            }
        },

        Command::Config { action } => match action {
            ConfigAction::Export => {
                let bundle: ConfigBundle = api.get_json("/api/v1/config/export").await?;
                if cli.json {
                    write_json(out, &bundle).map_err(io_err)?;
                } else {
                    let yaml = crate::yaml::to_string(&bundle)
                        .map_err(|e| CliError::server_error(format!("YAML encode failed: {e}")))?;
                    write!(out, "{yaml}").map_err(io_err)?;
                }
            }
            ConfigAction::Import { file, yes } => {
                let raw = std::fs::read_to_string(&file).map_err(|e| {
                    CliError::bad_input(format!(
                        "failed to read config file '{}': {e}",
                        file.display()
                    ))
                })?;
                let bundle: ConfigBundle = crate::yaml::from_str(&raw).map_err(|e| {
                    CliError::bad_input(format!("invalid YAML in '{}': {e}", file.display()))
                })?;

                // Always compute dry-run diff first so the operator sees exact planned changes
                let dry_payload = json!({
                    "meta_profile": bundle.meta_profile,
                    "sources": bundle.sources,
                    "tables": bundle.tables,
                    "schedules": bundle.schedules,
                    "dry_run": true,
                });
                let preview: ConfigImportResponse =
                    api.post_json("/api/v1/config/import", &dry_payload).await?;
                let pending_changes = preview
                    .changes
                    .iter()
                    .filter(|c| c.action != "unchanged")
                    .count();

                if !yes {
                    render_config_diff(out, &preview, cli.json).map_err(io_err)?;
                    if pending_changes > 0 {
                        let _ = writeln!(
                            err,
                            "dry-run only ({pending_changes} pending change(s)); re-run with --yes to apply"
                        );
                        return Err(CliError::bad_input(
                            "import requires --yes to apply pending changes",
                        ));
                    }
                    return Ok(());
                }

                let apply_payload = json!({
                    "meta_profile": bundle.meta_profile,
                    "sources": bundle.sources,
                    "tables": bundle.tables,
                    "schedules": bundle.schedules,
                    "dry_run": false,
                });
                let applied: ConfigImportResponse = api
                    .post_json("/api/v1/config/import", &apply_payload)
                    .await?;
                render_config_diff(out, &applied, cli.json).map_err(io_err)?;
            }
        },

        // Handled before a bearer token is resolved.
        Command::Token { .. } => unreachable!("dse token is dispatched earlier"),
        Command::Tokens { action } => match action {
            TokensAction::List => {
                let items: Vec<ApiTokenItem> = api.get_json("/api/v1/tokens").await?;
                if cli.json {
                    write_json(out, &items).map_err(io_err)?;
                } else {
                    let rows: Vec<Vec<String>> = items
                        .into_iter()
                        .map(|t| {
                            vec![
                                t.id.to_string(),
                                t.name,
                                t.owner_user,
                                t.role,
                                t.status,
                                t.expires_at,
                                t.last_used_at.unwrap_or_else(|| "-".into()),
                            ]
                        })
                        .collect();
                    write_table(
                        out,
                        &[
                            "ID",
                            "NAME",
                            "OWNER",
                            "ROLE",
                            "STATUS",
                            "EXPIRES",
                            "LAST_USED",
                        ],
                        &rows,
                    )
                    .map_err(io_err)?;
                }
            }
            TokensAction::Create {
                name,
                role,
                user,
                expires_days,
            } => {
                let payload = json!({
                    "name": name,
                    "role": role,
                    "owner_user": user,
                    "expires_in_days": expires_days,
                });
                let created: CreatedApiTokenItem =
                    api.post_json("/api/v1/tokens", &payload).await?;
                if cli.json {
                    write_json(out, &created).map_err(io_err)?;
                } else {
                    let rows = vec![
                        vec!["id".into(), created.token.id.to_string()],
                        vec!["name".into(), created.token.name],
                        vec!["owner".into(), created.token.owner_user],
                        vec!["role".into(), created.token.role],
                        vec!["expires_at".into(), created.token.expires_at],
                        vec!["token (shown once)".into(), created.plaintext],
                    ];
                    write_table(out, &["FIELD", "VALUE"], &rows).map_err(io_err)?;
                }
            }
            TokensAction::Revoke { id } => {
                let revoked: ApiTokenItem = api
                    .post_empty(&format!("/api/v1/tokens/{id}/revoke"))
                    .await?;
                if cli.json {
                    write_json(out, &revoked).map_err(io_err)?;
                } else {
                    writeln!(
                        out,
                        "revoked token #{} '{}' (status={})",
                        revoked.id, revoked.name, revoked.status
                    )
                    .map_err(io_err)?;
                }
            }
        },

        Command::Meta { action } => match action {
            MetaAction::Show { table } => match table {
                None => {
                    let resp: MetaProfileResponse = api.get_json("/api/v1/meta/profile").await?;
                    if cli.json {
                        write_json(out, &resp).map_err(io_err)?;
                    } else {
                        writeln!(out, "scope=global  version=v{}", resp.version).map_err(io_err)?;
                        write_meta_columns_table(out, &resp.columns).map_err(io_err)?;
                    }
                }
                Some(name) => {
                    let seg = validate_path_segment("table name", &name)?;
                    let resp: MetaTableResponse =
                        api.get_json(&format!("/api/v1/meta/tables/{seg}")).await?;
                    if cli.json {
                        write_json(out, &resp).map_err(io_err)?;
                    } else {
                        writeln!(
                            out,
                            "table={}  meta_version=v{}  source_columns={}",
                            resp.table,
                            resp.version,
                            if resp.source_columns.is_empty() {
                                "-".to_string()
                            } else {
                                resp.source_columns.join(",")
                            }
                        )
                        .map_err(io_err)?;
                        write_meta_columns_table(out, &resp.columns).map_err(io_err)?;
                    }
                }
            },
            MetaAction::History { table } => {
                let seg = validate_path_segment("table name", &table)?;
                let revs: Vec<MetaRevisionItem> = api
                    .get_json(&format!("/api/v1/meta/tables/{seg}/history"))
                    .await?;
                if cli.json {
                    write_json(out, &revs).map_err(io_err)?;
                } else {
                    let rows: Vec<Vec<String>> = revs
                        .into_iter()
                        .map(|r| {
                            vec![
                                format!("v{}", r.version),
                                r.changed_by,
                                r.changed_at_ms.to_string(),
                                r.reason.unwrap_or_else(|| "-".into()),
                                serde_json::to_string(&r.names).unwrap_or_else(|_| "{}".into()),
                            ]
                        })
                        .collect();
                    write_table(
                        out,
                        &[
                            "VERSION",
                            "CHANGED_BY",
                            "CHANGED_AT_MS",
                            "REASON",
                            "OVERRIDES",
                        ],
                        &rows,
                    )
                    .map_err(io_err)?;
                }
            }
            MetaAction::SetProfile { overrides, replace } => {
                if overrides.is_empty() && !replace {
                    return Err(CliError::bad_input(
                        "provide at least one --set KEY=NAME or pass --replace to reset to defaults",
                    ));
                }
                let parsed = parse_key_value_overrides(&overrides)?;
                let payload = json!({
                    "overrides": parsed,
                    "replace": replace,
                });
                let resp: MetaProfileResponse =
                    api.post_json("/api/v1/meta/profile", &payload).await?;
                if cli.json {
                    write_json(out, &resp).map_err(io_err)?;
                } else {
                    writeln!(
                        out,
                        "updated global meta profile (version=v{})",
                        resp.version
                    )
                    .map_err(io_err)?;
                    write_meta_columns_table(out, &resp.columns).map_err(io_err)?;
                }
            }
            MetaAction::AddMissing { table, reason } => {
                let seg = validate_path_segment("table name", &table)?;
                let payload = json!({"overrides": {}, "reason": reason});
                let req: ApprovalItem = api
                    .post_json(&format!("/api/v1/meta/tables/{seg}/add-missing"), &payload)
                    .await?;
                if cli.json {
                    write_json(out, &req).map_err(io_err)?;
                } else {
                    writeln!(
                        out,
                        "submitted approval #{} ({} on {}, status={})",
                        req.id, req.action, req.target_table, req.status
                    )
                    .map_err(io_err)?;
                }
            }
            MetaAction::Rename {
                table,
                overrides,
                reason,
                preview,
            } => {
                let seg = validate_path_segment("table name", &table)?;
                let parsed = parse_key_value_overrides(&overrides)?;
                let payload = json!({
                    "overrides": parsed,
                    "reason": reason,
                });
                if preview {
                    let pv: MetaRenamePreviewItem = api
                        .post_json(
                            &format!("/api/v1/meta/tables/{seg}/rename/preview"),
                            &payload,
                        )
                        .await?;
                    if cli.json {
                        write_json(out, &pv).map_err(io_err)?;
                    } else {
                        writeln!(
                            out,
                            "preview rename table={}  v{} -> v{}  reason={}",
                            pv.table, pv.from_version, pv.to_version, pv.reason
                        )
                        .map_err(io_err)?;
                        let rows: Vec<Vec<String>> = pv
                            .changes
                            .into_iter()
                            .map(|c| {
                                vec![
                                    c.logical_key,
                                    c.old_name,
                                    c.new_name,
                                    c.layers.join(","),
                                    c.comment_tag,
                                ]
                            })
                            .collect();
                        write_table(
                            out,
                            &[
                                "LOGICAL_KEY",
                                "OLD_NAME",
                                "NEW_NAME",
                                "LAYERS",
                                "COMMENT_TAG",
                            ],
                            &rows,
                        )
                        .map_err(io_err)?;
                    }
                } else {
                    let req: ApprovalItem = api
                        .post_json(&format!("/api/v1/meta/tables/{seg}/rename"), &payload)
                        .await?;
                    if cli.json {
                        write_json(out, &req).map_err(io_err)?;
                    } else {
                        writeln!(
                            out,
                            "submitted approval #{} ({} on {}, status={})",
                            req.id, req.action, req.target_table, req.status
                        )
                        .map_err(io_err)?;
                    }
                }
            }
        },
        Command::Users { action } => match action {
            UsersAction::Create {
                username,
                password_env,
                role,
            } => {
                let password = std::env::var(&password_env).map_err(|_| {
                    CliError::bad_input(format!(
                        "password environment variable '{password_env}' is not set"
                    ))
                })?;
                if password.is_empty() {
                    return Err(CliError::bad_input(format!(
                        "password environment variable '{password_env}' is empty"
                    )));
                }
                let payload = json!({
                    "username": username,
                    "password": password,
                    "role": role,
                });
                let created: UserItem = api.post_json("/api/v1/users", &payload).await?;
                if cli.json {
                    write_json(out, &created).map_err(io_err)?;
                } else {
                    writeln!(
                        out,
                        "created user '{}' (role={}, enabled={})",
                        created.username, created.role, created.enabled
                    )
                    .map_err(io_err)?;
                }
            }
        },
        Command::Requests { action } => match action {
            RequestsAction::List {
                status,
                source,
                requester,
                mine_only,
            } => {
                let mut qs = Vec::new();
                if let Some(s) = status {
                    qs.push(format!("status={}", url_encode_query(&s)));
                }
                if let Some(s) = source {
                    qs.push(format!("source={}", url_encode_query(&s)));
                }
                if let Some(s) = requester {
                    qs.push(format!("requester={}", url_encode_query(&s)));
                }
                if mine_only {
                    qs.push("mine_only=true".to_string());
                }
                let path = if qs.is_empty() {
                    "/api/v1/requests".to_string()
                } else {
                    format!("/api/v1/requests?{}", qs.join("&"))
                };
                let resp: Value = api.get_json(&path).await?;
                if cli.json {
                    write_json(out, &resp).map_err(io_err)?;
                } else {
                    let items = resp
                        .get("items")
                        .and_then(Value::as_array)
                        .cloned()
                        .unwrap_or_default();
                    let rows: Vec<Vec<String>> = items
                        .into_iter()
                        .map(|v| {
                            vec![
                                v["id"].to_string(),
                                v["source"].as_str().unwrap_or("-").to_string(),
                                format!(
                                    "{}.{}",
                                    v["oracle_owner"].as_str().unwrap_or("-"),
                                    v["oracle_table"].as_str().unwrap_or("-")
                                ),
                                v["desired_mode"].as_str().unwrap_or("-").to_string(),
                                v["requester"].as_str().unwrap_or("-").to_string(),
                                v["status"].as_str().unwrap_or("-").to_string(),
                                v["resulting_table"].as_str().unwrap_or("-").to_string(),
                            ]
                        })
                        .collect();
                    write_table(
                        out,
                        &[
                            "ID",
                            "SOURCE",
                            "ORACLE_TABLE",
                            "MODE",
                            "REQUESTER",
                            "STATUS",
                            "TABLE",
                        ],
                        &rows,
                    )
                    .map_err(io_err)?;
                }
            }
            RequestsAction::Show { id } => {
                let resp: Value = api.get_json(&format!("/api/v1/requests/{id}")).await?;
                if cli.json {
                    write_json(out, &resp).map_err(io_err)?;
                } else {
                    let r = &resp["request"];
                    let rows = vec![
                        vec!["id".into(), r["id"].to_string()],
                        vec!["status".into(), r["status"].as_str().unwrap_or("-").into()],
                        vec![
                            "requester".into(),
                            r["requester"].as_str().unwrap_or("-").into(),
                        ],
                        vec!["source".into(), r["source"].as_str().unwrap_or("-").into()],
                        vec![
                            "oracle_table".into(),
                            format!(
                                "{}.{}",
                                r["oracle_owner"].as_str().unwrap_or("-"),
                                r["oracle_table"].as_str().unwrap_or("-")
                            ),
                        ],
                        vec![
                            "desired_mode".into(),
                            r["desired_mode"].as_str().unwrap_or("-").into(),
                        ],
                        vec![
                            "desired_freshness".into(),
                            r["desired_freshness"].as_str().unwrap_or("-").into(),
                        ],
                        vec![
                            "target_doris_db".into(),
                            r["target_doris_db"].as_str().unwrap_or("-").into(),
                        ],
                        vec![
                            "business_reason".into(),
                            r["business_reason"].as_str().unwrap_or("-").into(),
                        ],
                        vec![
                            "contact".into(),
                            r["contact"].as_str().unwrap_or("-").into(),
                        ],
                        vec![
                            "reviewer".into(),
                            r["reviewer"].as_str().unwrap_or("-").into(),
                        ],
                        vec![
                            "review_note".into(),
                            r["review_note"].as_str().unwrap_or("-").into(),
                        ],
                        vec![
                            "resulting_table".into(),
                            r["resulting_table"].as_str().unwrap_or("-").into(),
                        ],
                    ];
                    write_table(out, &["FIELD", "VALUE"], &rows).map_err(io_err)?;
                }
            }
            RequestsAction::New {
                source,
                owner,
                table,
                mode,
                freshness,
                doris_db,
                reason,
                contact,
            } => {
                let payload = json!({
                    "source": source,
                    "oracle_owner": owner,
                    "oracle_table": table,
                    "desired_mode": mode,
                    "desired_freshness": freshness,
                    "target_doris_db": doris_db,
                    "business_reason": reason,
                    "contact": contact,
                });
                let created: Value = api.post_json("/api/v1/requests", &payload).await?;
                if cli.json {
                    write_json(out, &created).map_err(io_err)?;
                } else {
                    writeln!(
                        out,
                        "submitted table request #{} ({}.{} on {}, status={})",
                        created["id"],
                        created["oracle_owner"].as_str().unwrap_or("-"),
                        created["oracle_table"].as_str().unwrap_or("-"),
                        created["source"].as_str().unwrap_or("-"),
                        created["status"].as_str().unwrap_or("-"),
                    )
                    .map_err(io_err)?;
                }
            }
            RequestsAction::Withdraw { id } => {
                let updated: Value = api
                    .post_empty(&format!("/api/v1/requests/{id}/withdraw"))
                    .await?;
                if cli.json {
                    write_json(out, &updated).map_err(io_err)?;
                } else {
                    writeln!(
                        out,
                        "withdrew table request #{} (status={})",
                        updated["id"],
                        updated["status"].as_str().unwrap_or("-")
                    )
                    .map_err(io_err)?;
                }
            }
            RequestsAction::Reject { id, note } => {
                let payload = json!({ "review_note": note });
                let updated: Value = api
                    .post_json(&format!("/api/v1/requests/{id}/reject"), &payload)
                    .await?;
                if cli.json {
                    write_json(out, &updated).map_err(io_err)?;
                } else {
                    writeln!(
                        out,
                        "rejected table request #{} (status={})",
                        updated["id"],
                        updated["status"].as_str().unwrap_or("-")
                    )
                    .map_err(io_err)?;
                }
            }
        },
    }

    Ok(())
}

fn render_config_diff(
    out: &mut dyn Write,
    resp: &ConfigImportResponse,
    as_json: bool,
) -> std::io::Result<()> {
    if as_json {
        return write_json(out, resp);
    }
    let rows: Vec<Vec<String>> = resp
        .changes
        .iter()
        .map(|c| {
            vec![
                c.kind.clone(),
                c.name.clone(),
                c.action.clone(),
                summarize_json_diff(c.before.as_ref(), &c.after),
            ]
        })
        .collect();
    write_table(out, &["KIND", "NAME", "ACTION", "DIFF"], &rows)?;
    writeln!(
        out,
        "mode={}  applied={}  config_version=v{}",
        if resp.dry_run { "dry-run" } else { "applied" },
        resp.applied_count,
        resp.config_version
    )
}

fn url_encode_query(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for b in s.bytes() {
        if b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b'~') {
            out.push(b as char);
        } else {
            out.push_str(&format!("%{b:02X}"));
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn identity_sets_parse_the_late_commit_approval_as_a_bool() {
        let m = parse_identity_sets(&["accept_late_commit_risk=true".into()]).unwrap();
        assert_eq!(m["accept_late_commit_risk"], json!(true));
        assert!(parse_identity_sets(&["accept_late_commit_risk=yes".into()]).is_err());
        let m = parse_identity_sets(&["accept_dst_fallback_risk=false".into()]).unwrap();
        assert_eq!(m["accept_dst_fallback_risk"], json!(false));
    }
    use crate::cli::{EXIT_BAD_INPUT, EXIT_NOT_AUTHORIZED, EXIT_SERVER_ERROR};
    use crate::client::map_http_error;
    use reqwest::StatusCode;

    #[test]
    fn identity_sets_parse_number_overrides_and_uk_cols() {
        let m = parse_identity_sets(&[
            r#"number_overrides={"QTY":{"kind":"decimal","precision":38,"scale":18}}"#.into(),
            "uk_cols=LOT_ID, SEQ_NO".into(),
        ])
        .unwrap();
        assert_eq!(m["number_overrides"]["QTY"]["scale"], 18);
        assert_eq!(m["uk_cols"], json!(["LOT_ID", "SEQ_NO"]));
        let cleared = parse_identity_sets(&["number_overrides=".into()]).unwrap();
        assert_eq!(cleared["number_overrides"], json!({}));
        assert!(parse_identity_sets(&["number_overrides=[1]".into()]).is_err());
        assert!(parse_identity_sets(&["number_overrides={bad".into()]).is_err());
    }

    #[test]
    fn clap_parses_all_subcommands_and_global_flags() {
        let c1 = Cli::try_parse_from([
            "dse",
            "--server",
            "http://127.0.0.1:9999",
            "--json",
            "sources",
            "show",
            "ora_mfga",
        ])
        .unwrap();
        assert_eq!(c1.server, "http://127.0.0.1:9999");
        assert!(c1.json);
        assert!(matches!(
            c1.command,
            Command::Sources {
                action: SourcesAction::Show { .. }
            }
        ));

        let c2 = Cli::try_parse_from([
            "dse",
            "replay",
            "submit",
            "--table",
            "lot_hist",
            "--reason",
            "backfill",
            "--params",
            r#"{"from_batch":10}"#,
            "--json",
        ])
        .unwrap();
        assert!(c2.json);
        assert!(matches!(
            c2.command,
            Command::Replay {
                action: ReplayAction::Submit(_)
            }
        ));

        let c3 = Cli::try_parse_from(["dse", "config", "import", "cfg.yaml", "--yes"]).unwrap();
        assert!(matches!(
            c3.command,
            Command::Config {
                action: ConfigAction::Import { yes: true, .. }
            }
        ));

        let c4 = Cli::try_parse_from(["dse", "schedules", "run-now", "dq_hourly"]).unwrap();
        assert!(matches!(
            c4.command,
            Command::Schedules {
                action: SchedulesAction::RunNow { .. }
            }
        ));

        let c_req_list = Cli::try_parse_from([
            "dse",
            "requests",
            "list",
            "--status",
            "submitted",
            "--mine-only",
        ])
        .unwrap();
        assert!(matches!(
            c_req_list.command,
            Command::Requests {
                action: RequestsAction::List {
                    mine_only: true,
                    ..
                }
            }
        ));

        let c_req_show = Cli::try_parse_from(["dse", "requests", "show", "42"]).unwrap();
        assert!(matches!(
            c_req_show.command,
            Command::Requests {
                action: RequestsAction::Show { id: 42 }
            }
        ));

        let c_req_new = Cli::try_parse_from([
            "dse",
            "requests",
            "new",
            "--source",
            "ora_mfga",
            "--owner",
            "MFGA",
            "--table",
            "LOT_HIST",
            "--mode",
            "cdc",
            "--reason",
            "yield analytics",
        ])
        .unwrap();
        assert!(matches!(
            c_req_new.command,
            Command::Requests {
                action: RequestsAction::New { .. }
            }
        ));

        let c5 = Cli::try_parse_from([
            "dse",
            "tokens",
            "create",
            "--name",
            "ci-bot",
            "--role",
            "viewer",
            "--expires-days",
            "30",
        ])
        .unwrap();
        assert!(matches!(
            c5.command,
            Command::Tokens {
                action: TokensAction::Create {
                    expires_days: Some(30),
                    ..
                }
            }
        ));

        let c6 = Cli::try_parse_from(["dse", "tokens", "revoke", "7"]).unwrap();
        assert!(matches!(
            c6.command,
            Command::Tokens {
                action: TokensAction::Revoke { id: 7 }
            }
        ));

        let c7a = Cli::try_parse_from([
            "dse",
            "meta",
            "add-missing",
            "lot_hist",
            "--reason",
            "time capture",
        ])
        .unwrap();
        assert!(matches!(
            c7a.command,
            Command::Meta {
                action: MetaAction::AddMissing { .. }
            }
        ));

        let c7 = Cli::try_parse_from([
            "dse",
            "meta",
            "rename",
            "lot_hist",
            "--set",
            "op=dse_op",
            "--reason",
            "naming std",
            "--preview",
        ])
        .unwrap();
        assert!(matches!(
            c7.command,
            Command::Meta {
                action: MetaAction::Rename { preview: true, .. }
            }
        ));
    }

    #[test]
    fn token_resolution_supports_env_and_file_and_never_leaks_secret_on_error() {
        // Missing token -> NotAuthorized (exit 3)
        let missing = resolve_token(None, None).unwrap_err();
        assert_eq!(missing.exit_code, EXIT_NOT_AUTHORIZED);

        // Env token trimmed
        assert_eq!(
            resolve_token(None, Some("  tok.abc  \n")).unwrap(),
            "tok.abc"
        );

        // Missing file -> BadInput (exit 2)
        let bad_file = resolve_token(
            Some(std::path::Path::new("/nonexistent/dse_token_xyz")),
            None,
        )
        .unwrap_err();
        assert_eq!(bad_file.exit_code, EXIT_BAD_INPUT);

        // ApiClient Debug redacts token
        let client = ApiClient::new("http://127.0.0.1:8080", "super-secret-token".into()).unwrap();
        let dbg = format!("{client:?}");
        assert!(!dbg.contains("super-secret-token"));
        assert!(dbg.contains("<redacted>"));
    }

    #[test]
    fn http_status_maps_to_standardized_exit_codes() {
        assert_eq!(
            map_http_error(StatusCode::BAD_REQUEST, r#"{"error":"bad"}"#).exit_code,
            EXIT_BAD_INPUT
        );
        assert_eq!(
            map_http_error(StatusCode::NOT_FOUND, r#"{"error":"missing"}"#).exit_code,
            EXIT_BAD_INPUT
        );
        assert_eq!(
            map_http_error(StatusCode::CONFLICT, r#"{"error":"conflict"}"#).exit_code,
            EXIT_BAD_INPUT
        );
        assert_eq!(
            map_http_error(StatusCode::UNAUTHORIZED, r#"{"error":"unauth"}"#).exit_code,
            EXIT_NOT_AUTHORIZED
        );
        assert_eq!(
            map_http_error(StatusCode::FORBIDDEN, r#"{"error":"denied"}"#).exit_code,
            EXIT_NOT_AUTHORIZED
        );
        assert_eq!(
            map_http_error(StatusCode::INTERNAL_SERVER_ERROR, "oops").exit_code,
            EXIT_SERVER_ERROR
        );
    }

    #[test]
    fn table_and_diff_formatters_align_columns_and_show_field_changes() {
        let mut buf = Vec::new();
        write_table(
            &mut buf,
            &["NAME", "MODE"],
            &[
                vec!["lot_hist".into(), "cdc".into()],
                vec!["orders".into(), "batch_incr".into()],
            ],
        )
        .unwrap();
        let text = String::from_utf8(buf).unwrap();
        let lines: Vec<&str> = text.lines().collect();
        assert_eq!(lines[0], "NAME      MODE");
        assert_eq!(lines[1], "--------  ----------");
        assert_eq!(lines[2], "lot_hist  cdc");
        assert_eq!(lines[3], "orders    batch_incr");

        let diff = summarize_json_diff(
            Some(&json!({"cron": "0 * * * *", "paused": false})),
            &json!({"cron": "*/15 * * * *", "paused": false}),
        );
        assert!(diff.contains("cron: 0 * * * * -> */15 * * * *"));
        assert!(!diff.contains("paused"));
    }

    #[test]
    fn server_transport_check_allows_tls_loopback_and_explicit_insecure() {
        use crate::client::check_server_transport as check;
        for ok in [
            "https://dse.example.com",
            "http://127.0.0.1:8080",
            "http://127.9.9.9",
            "http://localhost:8080",
            "http://[::1]:8080",
        ] {
            assert!(check(ok, false).is_ok(), "{ok}");
        }
        for remote in [
            "http://10.0.0.1:8080",
            "http://dse.internal",
            "http://[2001:db8::1]",
        ] {
            assert_eq!(
                check(remote, false).unwrap_err().exit_code,
                EXIT_BAD_INPUT,
                "{remote}"
            );
            assert!(check(remote, true).is_ok(), "{remote} with --insecure");
        }
        assert!(check("ftp://x", true).is_err());
        assert!(check("not a url", true).is_err());

        let c = Cli::try_parse_from(["dse", "--insecure", "jobs", "list"]).unwrap();
        assert!(c.insecure);
    }

    #[test]
    fn token_create_takes_a_password_or_an_id_token() {
        use crate::cli::TokenAction;
        let c = Cli::try_parse_from([
            "dse",
            "token",
            "create",
            "--id-token-file",
            "/tmp/t",
            "--name",
            "sso",
        ])
        .unwrap();
        assert!(matches!(
            c.command,
            Command::Token {
                action: TokenAction::Create {
                    id_token_file: Some(_),
                    username: None,
                    ..
                }
            }
        ));
        assert!(
            Cli::try_parse_from([
                "dse",
                "token",
                "create",
                "--id-token-file",
                "/tmp/t",
                "--password-file",
                "/tmp/p",
                "--name",
                "x",
            ])
            .is_err()
        );
    }

    #[test]
    fn formats_serial_and_time_capture_tables_for_list_and_show() {
        let serial: TableItem = serde_json::from_value(json!({
            "version": 1,
            "name": "orders_serial",
            "source": "ora_mfga",
            "mode": "cdc",
            "src_table": "MFGA.ORDERS",
            "cdc_table": "MFGA.ORDERS_CDC",
            "uk_cols": ["ORDER_ID"],
            "seq_column": null,
            "group_commit": "off",
            "two_phase_commit": false,
            "paused": false,
            "checkpoint": {
                "has_checkpoint": true,
                "token": 1,
                "epoch": 1,
                "high_watermark": 900,
                "hole_count": 2,
                "suspect_hole_count": 1,
                "last_batch_id": 50,
                "applied_batch_id": 50,
                "lag_seconds": 5,
                "lag_display": "5s"
            }
        }))
        .unwrap();
        let s_row = format_table_list_row(&serial);
        assert_eq!(s_row[2], "cdc");
        assert_eq!(s_row[4], "900");
        assert_eq!(s_row[5], "2/1");

        let time: TableItem = serde_json::from_value(json!({
            "version": 2,
            "name": "orders_time",
            "source": "ora_mfga",
            "mode": "cdc",
            "src_table": "MFGA.ORDERS",
            "cdc_table": "MFGA.ORDERS_CDC",
            "uk_cols": ["ORDER_ID"],
            "seq_column": null,
            "group_commit": "off",
            "two_phase_commit": false,
            "paused": false,
            "cdc_capture": { "mode": "time" },
            "accept_dst_fallback_risk": true,
            "checkpoint": {
                "has_checkpoint": true,
                "token": 3,
                "epoch": 2,
                "high_watermark": 0,
                "hole_count": 0,
                "suspect_hole_count": 0,
                "last_batch_id": 88,
                "applied_batch_id": 88,
                "lag_seconds": 18,
                "lag_display": "18s",
                "capture_mode": "time",
                "hw_ts_micros": 1766448000000000i64,
                "hw_ts_display": "2026-12-23T00:00:00Z",
                "unsettled_buckets": 3,
                "last_sweep_ms": 1766448050000i64,
                "last_sweep_display": "2026-12-23T00:00:50Z",
                "time_paused_reason": "DSE-013: rows deleted in bucket 2026-12-23T00:00:00Z (oracle=1, ledger=4)",
                "reconciled_through_micros": 1766444400000000i64,
                "reconciled_through_display": "2026-12-22T23:00:00Z"
            }
        }))
        .unwrap();
        let t_row = format_table_list_row(&time);
        assert_eq!(t_row[2], "cdc(time,dst-risk)");
        assert_eq!(t_row[3], "paused(DSE-013)");
        let mut stepped = time.clone();
        stepped.checkpoint.time_paused_reason =
            Some("DSE-014: database clock 2026-12-23T00:00:00Z is far below hw_ts".into());
        assert_eq!(format_table_list_row(&stepped)[3], "paused(DSE-014)");
        stepped.checkpoint.time_paused_code = Some("unknown".into());
        stepped.checkpoint.time_paused_reason = Some("unknown: paused (future_thing)".into());
        assert_eq!(format_table_list_row(&stepped)[3], "paused(unknown)");
        assert_eq!(t_row[4], "2026-12-23T00:00:00Z");
        assert_eq!(t_row[5], "unsettled=3");
        assert_eq!(t_row[7], "18s");

        let show_rows = format_table_show_rows(&time);
        let find = |k: &str| {
            show_rows
                .iter()
                .find(|r| r[0] == k)
                .map(|r| r[1].as_str())
                .unwrap_or("")
        };
        assert_eq!(find("cdc_capture.mode"), "time");
        assert_eq!(find("accept_dst_fallback_risk"), "true");
        assert_eq!(find("accept_tied_order_risk"), "false");
        assert_eq!(find("checkpoint.hw_ts"), "2026-12-23T00:00:00Z");
        assert_eq!(find("checkpoint.lag"), "18s (18s)");
        assert_eq!(find("checkpoint.unsettled_buckets"), "3");
        assert_eq!(find("checkpoint.last_sweep"), "2026-12-23T00:00:50Z");
        assert!(find("checkpoint.paused_reason").contains("DSE-013"));
        assert_eq!(
            find("checkpoint.reconciled_through"),
            "2026-12-22T23:00:00Z"
        );
    }
}
