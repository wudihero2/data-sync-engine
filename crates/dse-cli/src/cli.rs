//! Command-line argument definitions and exit-code constants for `dse`.

use clap::{Args, Parser, Subcommand};
use std::path::PathBuf;

/// Standardized CLI exit codes.
pub const EXIT_OK: i32 = 0;
pub const EXIT_BAD_INPUT: i32 = 2;
pub const EXIT_NOT_AUTHORIZED: i32 = 3;
pub const EXIT_SERVER_ERROR: i32 = 4;

/// Thin HTTP CLI client for `dse-server`.
#[derive(Debug, Parser)]
#[command(
    name = "dse",
    version,
    about = "Data Sync Engine CLI (thin HTTP client)"
)]
pub struct Cli {
    /// Base URL of dse-server (e.g. http://127.0.0.1:8080).
    #[arg(
        long,
        env = "DSE_SERVER",
        default_value = "http://127.0.0.1:8080",
        global = true
    )]
    pub server: String,

    /// Path to a file containing the Bearer token (alternative to DSE_TOKEN env).
    #[arg(long, global = true)]
    pub token_file: Option<PathBuf>,

    /// Emit machine-readable JSON instead of tables (or YAML for config export).
    #[arg(long, global = true)]
    pub json: bool,

    /// Allow plain http:// to a non-loopback server. Without TLS the bearer token and any
    /// password travel in clear text, so this is refused by default.
    #[arg(long, global = true)]
    pub insecure: bool,

    #[command(subcommand)]
    pub command: Command,
}

#[derive(Debug, Subcommand)]
pub enum Command {
    /// Manage data sources.
    Sources {
        #[command(subcommand)]
        action: SourcesAction,
    },
    /// Inspect, create, and bootstrap sync tables.
    Tables {
        #[command(subcommand)]
        action: TablesAction,
    },
    /// Inspect, create, and control schedules.
    Schedules {
        #[command(subcommand)]
        action: SchedulesAction,
    },
    /// Inspect WorkQueue splits and active leases.
    Jobs {
        #[command(subcommand)]
        action: JobsAction,
    },
    /// Show cluster leader/rebalancer and registered workers.
    Cluster,
    /// Preview or submit a Replay approval request.
    Replay {
        #[command(subcommand)]
        action: ReplayAction,
    },
    /// Preview a Purge approval request (partitions, row estimates, method).
    Purge {
        #[command(subcommand)]
        action: PurgeAction,
    },
    /// List, approve, or reject two-person approval requests.
    Approvals {
        #[command(subcommand)]
        action: ApprovalsAction,
    },
    /// Tail append-only audit log entries.
    Audit {
        #[command(subcommand)]
        action: AuditAction,
    },
    /// Export or import declarative configuration as YAML.
    Config {
        #[command(subcommand)]
        action: ConfigAction,
    },
    /// Manage API tokens for CLI, CI, and scripts (admin only).
    Tokens {
        #[command(subcommand)]
        action: TokensAction,
    },
    /// Self-service: mint an API token for your own account (any role).
    Token {
        #[command(subcommand)]
        action: TokenAction,
    },
    /// Inspect and manage metadata column naming profiles and per-table renames.
    Meta {
        #[command(subcommand)]
        action: MetaAction,
    },
    /// Manage user accounts (admin only).
    Users {
        #[command(subcommand)]
        action: UsersAction,
    },
    /// Submit and inspect self-service table sync requests.
    Requests {
        #[command(subcommand)]
        action: RequestsAction,
    },
}

#[derive(Debug, Subcommand)]
pub enum RequestsAction {
    /// List table sync requests (own requests for viewers; all with filters for operators).
    List {
        #[arg(long)]
        status: Option<String>,
        #[arg(long)]
        source: Option<String>,
        #[arg(long)]
        requester: Option<String>,
        #[arg(long, default_value_t = false)]
        mine_only: bool,
    },
    /// Show details of a table sync request.
    Show { id: u64 },
    /// Submit a new self-service table sync request.
    New {
        #[arg(long)]
        source: String,
        #[arg(long)]
        owner: String,
        #[arg(long)]
        table: String,
        /// Desired sync mode hint: cdc, batch_incr, full, or not_sure.
        #[arg(long, default_value = "not_sure")]
        mode: String,
        #[arg(long, default_value = "")]
        freshness: String,
        #[arg(long)]
        doris_db: Option<String>,
        #[arg(long)]
        reason: String,
        #[arg(long, default_value = "")]
        contact: String,
    },
    /// Withdraw your own submitted request.
    Withdraw { id: u64 },
    /// Reject a request (operator/admin only).
    Reject {
        id: u64,
        #[arg(long)]
        note: Option<String>,
    },
}

#[derive(Debug, Subcommand)]
pub enum UsersAction {
    /// Create a user account reading the password from an environment variable.
    Create {
        #[arg(long)]
        username: String,
        /// Environment variable containing the user's password (never passed on argv).
        #[arg(long)]
        password_env: String,
        /// Role: viewer, operator, approver, or admin.
        #[arg(long)]
        role: String,
    },
}

#[derive(Debug, Args)]
pub struct SourceCreateArgs {
    #[arg(long)]
    pub name: String,
    /// `oracle` or `doris`.
    #[arg(long, default_value = "oracle")]
    pub kind: String,
    #[arg(long)]
    pub source_group: Option<String>,
    #[arg(long)]
    pub dsn: String,
    #[arg(long)]
    pub username: String,
    /// SecretProvider reference (e.g. `env:DSE_ORACLE_PASSWORD`).
    #[arg(long)]
    pub secret_ref: String,
    #[arg(long, default_value = "UTC")]
    pub timezone: String,
    #[arg(long, default_value_t = false)]
    pub change_probe: bool,
    #[arg(long, default_value_t = false)]
    pub disabled: bool,
    /// Optional default Oracle schema owner when acting as a mirror in a source group.
    #[arg(long)]
    pub default_owner: Option<String>,
    /// Age in seconds after which a CDC hole of a table fed by this source is flagged suspect
    /// (60..=604800, default 3600). Set it above the source's longest transaction.
    #[arg(long)]
    pub hole_suspect_after_secs: Option<u64>,
}

#[derive(Debug, Subcommand)]
pub enum SourcesAction {
    List,
    Show { name: String },
    Create(SourceCreateArgs),
}

#[derive(Debug, Args)]
pub struct TableCreateArgs {
    #[arg(long)]
    pub name: String,
    #[arg(long)]
    pub source: String,
    /// `cdc`, `batch_incr`, or `batch_full`.
    #[arg(long, default_value = "cdc")]
    pub mode: String,
    /// Source table (`OWNER.TABLE`).
    #[arg(long)]
    pub src_table: String,
    /// Oracle CDC table (`OWNER.CDC_TABLE`), required when `--mode cdc`.
    #[arg(long)]
    pub cdc_table: Option<String>,
    /// Unique key column(s) (repeatable or comma-separated).
    #[arg(long = "uk", required = true)]
    pub uk_cols: Vec<String>,
    #[arg(long)]
    pub seq_column: Option<String>,
    #[arg(long, default_value = "off")]
    pub group_commit: String,
    #[arg(long, default_value_t = false)]
    pub two_phase_commit: bool,
    #[arg(long, default_value_t = false)]
    pub paused: bool,
    /// Do not create the default Reconcile schedules (an incremental watermark-resuming run every
    /// 5 minutes, plus a daily full-day window) for a CDC table.
    #[arg(long, default_value_t = false)]
    pub no_default_reconcile: bool,
    /// Optional per-table CDC flush max wait in milliseconds (200..=60000).
    #[arg(long)]
    pub max_wait_ms: Option<u64>,
    /// Optional metadata column name overrides (`KEY=PHYSICAL_NAME`, repeatable).
    #[arg(long = "meta", value_name = "KEY=NAME")]
    pub meta_overrides: Vec<String>,
    #[command(flatten)]
    pub tuning: TuningArgs,
}

/// Per-table tuning (empty = worker default); bounds are checked by the server.
#[derive(Debug, Args, Default)]
pub struct TuningArgs {
    /// DataInit rewind before the snapshot, seconds (60..=604800, default 1800).
    #[arg(long)]
    pub rewind_window_secs: Option<u64>,
    /// CDC flush row limit (100..=500000, default: worker batch size).
    #[arg(long)]
    pub max_rows: Option<u64>,
    /// CDC flush byte limit (1 MiB..=256 MiB, default 64 MiB).
    #[arg(long)]
    pub max_bytes: Option<u64>,
    /// Minimum CDC poll interval in ms (200..=60000); a running stream applies it without a restart.
    #[arg(long)]
    pub poll_interval_ms: Option<u64>,
    /// Ceiling of the idle backoff of a quiet stream in ms (default 5000, up to 300000).
    #[arg(long)]
    pub poll_max_ms: Option<u64>,
    /// Snapshot chunk method: `sample_block`, `extents`, `histogram` or `index_ffs`.
    #[arg(long)]
    pub chunk_method: Option<String>,
    /// Column to chunk the snapshot on (IOT, view, poorly sampled table).
    #[arg(long)]
    pub chunk_column: Option<String>,
    /// Batch-incremental overlap re-read before the watermark, seconds (default 300).
    #[arg(long)]
    pub incr_overlap_secs: Option<u64>,
    /// Batch-incremental safety buffer behind now, seconds (default 5).
    #[arg(long)]
    pub incr_safety_secs: Option<u64>,
    /// Batch-incremental overlap of a NUMBER watermark, in units of its last digit (>= 1;
    /// required for a numeric watermark: cover the largest value gap that can commit late).
    #[arg(long)]
    pub incr_overlap_units: Option<u64>,
    /// Periodic CDC checkpoint persistence interval in seconds (1..=3600, default 5);
    /// a running stream applies it live without a restart.
    #[arg(long)]
    pub checkpoint_interval_secs: Option<u64>,
}

#[derive(Debug, Args)]
pub struct TableTuningArgs {
    pub name: String,
    #[command(flatten)]
    pub tuning: TuningArgs,
    /// Start from the worker defaults instead of the table's current tuning (fields not given
    /// are cleared).
    #[arg(long, default_value_t = false)]
    pub reset: bool,
}

#[derive(Debug, Subcommand)]
pub enum TablesAction {
    List,
    Show {
        name: String,
    },
    Create(Box<TableCreateArgs>),
    /// Pause a table (audited, same as the console button): the CDC stream stops advancing its
    /// checkpoint and keeps its lease. Resume with `dse tables resume`.
    Pause {
        name: String,
    },
    /// Resume a paused table (audited).
    Resume {
        name: String,
    },
    /// Ensure Doris `log`, `raw`, and `raw_v` objects exist and record drift status.
    Bootstrap {
        name: String,
    },
    /// File a two-person approval to swap the retained DataInit/Full backup back
    /// (`RestoreBackup`): under the write gate, then the log batches applied after the
    /// original swap are replayed. Never swap `__shadow` back by hand.
    RestoreBackup {
        name: String,
        /// Operational reason (required).
        #[arg(long)]
        reason: String,
    },
    /// Set a CDC table's capture mode (`serial` or `time`) and time-capture knobs. Switching
    /// to `time` runs the preflight (created-at index, log `cdc_rowid`) and refuses on failure;
    /// a running CDC stream restarts itself with the new settings within about 30 s.
    CdcCapture(TableCdcCaptureArgs),
    /// Set per-table tuning (rewind window, flush rows/bytes, poll interval, chunk method and
    /// column, batch-incremental overlap). Fields not given keep their current value
    /// (`--reset` clears them). Single-operator; a running stream picks up the poll interval
    /// within about 30 s without a restart.
    Tuning(TableTuningArgs),
    /// Dry run of moving a serial CDC table to time capture: runs the checks of the
    /// `cdc-capture` preflight (created-at index, `cdc_rowid`, DST guard, settle window),
    /// reads the serial lag and open holes, and prints the ordered steps with their commands.
    /// Changes nothing and files no approval.
    MigratePlan(TableMigratePlanArgs),
    /// Preview or submit a two-person approval for identity-level changes of a table
    /// (source, mode, src_table, cdc_table, uk_cols, seq_column, number_overrides,
    /// accept_late_commit_risk, and accept_dst_fallback_risk for a batch_incr table; a CDC table
    /// sets it with cdc-capture). Once approved, a change of source, mode, src_table, cdc_table,
    /// uk_cols or number_overrides pauses the stream until a DataInit (alert DSE-016; see
    /// docs/runbook.md).
    IdentityChange {
        name: String,
        /// Field to change as FIELD=VALUE (repeatable). `uk_cols` takes a comma list,
        /// `number_overrides` a JSON object; an empty value or `null` clears `cdc_table`,
        /// `seq_column` or `number_overrides`.
        #[arg(long = "set", value_name = "FIELD=VALUE", required = true)]
        set: Vec<String>,
        /// Operational reason (required unless --preview).
        #[arg(long)]
        reason: Option<String>,
        /// Show the diff without filing an approval request.
        #[arg(long)]
        preview: bool,
    },
    /// Inspect or request a two-person-approved manual adjustment of a table's checkpoint.
    Checkpoint {
        #[command(subcommand)]
        action: TableCheckpointAction,
    },
}

#[derive(Debug, Subcommand)]
pub enum TableCheckpointAction {
    /// Inspect the table's current checkpoint state and effective checkpoint interval.
    Show { name: String },
    /// Submit a two-person approval request to manually adjust the table's checkpoint position.
    Adjust {
        name: String,
        /// Target serial CDC high watermark (>= 0).
        #[arg(long)]
        high_watermark: Option<i64>,
        /// Target time-capture CDC coverage timestamp in epoch milliseconds (>= 0).
        #[arg(long)]
        time_coverage_ms: Option<i64>,
        /// Target BatchIncr incremental watermark (integer ms/units or RFC 3339 timestamp).
        #[arg(long)]
        incr_watermark: Option<String>,
        /// Clear paused_reason when resuming from the adjusted checkpoint.
        #[arg(long, default_value_t = false)]
        clear_paused: bool,
        /// Operational reason (required).
        #[arg(long)]
        reason: String,
    },
}

#[derive(Debug, Args)]
pub struct TableMigratePlanArgs {
    pub name: String,
    /// Settle window in seconds to plan for (multiple of 60; default 7200).
    #[arg(long)]
    pub settle_window_secs: Option<u64>,
    /// Seconds between sweeps (default 60).
    #[arg(long)]
    pub sweep_interval_secs: Option<u64>,
    /// Fast-path distance behind the Oracle clock in ms (default 2000).
    #[arg(long)]
    pub safety_lag_ms: Option<u64>,
    /// Widest single fast-path range in seconds (default 300).
    #[arg(long)]
    pub max_span_secs: Option<u64>,
    /// Optional queue-table SCN column used as the order value (e.g. `CDC_SCN`).
    #[arg(long)]
    pub scn_column: Option<String>,
}

#[derive(Debug, Args)]
pub struct TableCdcCaptureArgs {
    pub name: String,
    /// `serial` or `time`.
    #[arg(long)]
    pub mode: String,
    /// Settle window in seconds (multiple of 60; default 7200).
    #[arg(long)]
    pub settle_window_secs: Option<u64>,
    /// Seconds between sweeps (default 60).
    #[arg(long)]
    pub sweep_interval_secs: Option<u64>,
    /// Fast-path distance behind the Oracle clock in ms (default 2000).
    #[arg(long)]
    pub safety_lag_ms: Option<u64>,
    /// Widest single fast-path range in seconds (default 300).
    #[arg(long)]
    pub max_span_secs: Option<u64>,
    /// Optional queue-table SCN column used as the order value (e.g. `CDC_SCN`).
    #[arg(long)]
    pub scn_column: Option<String>,
    /// Reason for a change that needs two-person approval (mode, SCN column, or a smaller
    /// settle window); such a change is filed as an approval request.
    #[arg(long)]
    pub reason: Option<String>,
    /// Accept the autumn DST fall-back ordering risk (TZ-naive created-at column in a DST
    /// zone without an SCN column); needs approval.
    #[arg(long, default_value_t = false)]
    pub accept_dst_fallback_risk: bool,
    /// Accept tied change order (created-at column coarser than microseconds, e.g. `DATE`,
    /// without an SCN column; ties are broken by ROWID and alerted as DSE-015); needs approval.
    #[arg(long, default_value_t = false)]
    pub accept_tied_order_risk: bool,
}

#[derive(Debug, Args)]
pub struct ScheduleCreateArgs {
    #[arg(long)]
    pub name: String,
    #[arg(long)]
    pub table: Option<String>,
    /// `cdc_stream`, `batch_incr`, `full`, `reconcile`, `dq`, or `purge`.
    #[arg(long)]
    pub kind: String,
    #[arg(long)]
    pub cron: String,
    #[arg(long, default_value = "UTC")]
    pub timezone: String,
    #[arg(long, default_value = "run_once")]
    pub misfire_policy: String,
    #[arg(long, default_value = "skip")]
    pub overlap_policy: String,
    #[arg(long, default_value_t = false)]
    pub paused: bool,
    /// Optional JSON parameters object (e.g. '{"checks":["source_vs_raw_count","source_vs_raw_fingerprint","cdc_vs_log"]}').
    #[arg(long)]
    pub params: Option<String>,
}

#[derive(Debug, Subcommand)]
pub enum SchedulesAction {
    List,
    Create(ScheduleCreateArgs),
    Pause { name: String },
    Resume { name: String },
    RunNow { name: String },
}

#[derive(Debug, Subcommand)]
pub enum JobsAction {
    List,
    /// Ask a queued or running BatchIncr, Full, DataInit, Reconcile, DQ or Purge job to stop
    /// at its next safe point (operator role; no approval needed). The job then fails as
    /// cancelled: no swap, live untouched, watermark only over completed work.
    Cancel {
        /// Work item (split) id, as shown by `dse jobs list`.
        id: u64,
        /// Reason recorded in the cancel request and the audit log.
        #[arg(long)]
        reason: Option<String>,
    },
}

#[derive(Debug, Args)]
pub struct ReplayArgs {
    /// Target sync table name.
    #[arg(long)]
    pub table: String,
    /// Mandatory operational reason.
    #[arg(long)]
    pub reason: String,
    /// Optional JSON parameters object (e.g. '{"from_batch":100}').
    #[arg(long, default_value = "{}")]
    pub params: String,
}

#[derive(Debug, Subcommand)]
pub enum ReplayAction {
    Preview(ReplayArgs),
    Submit(ReplayArgs),
}

#[derive(Debug, Args)]
pub struct PurgePreviewArgs {
    /// Target sync table name (or database/source name).
    #[arg(long)]
    pub table: String,
    /// Mandatory operational reason.
    #[arg(long)]
    pub reason: String,
    /// Purge target layer: log, raw, oracle_cdc, or backup.
    #[arg(long, default_value = "log")]
    pub target: String,
    /// Purge method (e.g. dynamic_partition_ttl, drop_partition, truncate_partition, lightweight_delete).
    #[arg(long)]
    pub method: Option<String>,
    /// Explicit opt-in required for raw table purge (defaults to false).
    #[arg(long, default_value_t = false)]
    pub allow_raw_purge: bool,
    /// Optional JSON parameters object (e.g. '{"partitions":["p20260101"],"estimated_rows":500}').
    #[arg(long, default_value = "{}")]
    pub params: String,
}

#[derive(Debug, Subcommand)]
pub enum PurgeAction {
    Preview(PurgePreviewArgs),
}

#[derive(Debug, Args)]
pub struct ApprovalSubmitArgs {
    /// Dangerous action: `datainit`, `switch_source`, `replay`, `purge`, `rename_meta_columns`,
    /// `restore_backup`, or `update_table_identity`.
    #[arg(long)]
    pub action: String,
    /// Target sync table name.
    #[arg(long)]
    pub table: String,
    /// Mandatory operational reason.
    #[arg(long)]
    pub reason: String,
    /// Optional JSON parameters object.
    #[arg(long, default_value = "{}")]
    pub params: String,
}

#[derive(Debug, Subcommand)]
pub enum ApprovalsAction {
    /// List approval requests, newest first, one page at a time.
    List {
        /// Page size (server default 100, max 1000).
        #[arg(long)]
        limit: Option<usize>,
        /// Show requests with an ID lower than this (cursor printed at the end of a page).
        #[arg(long)]
        before: Option<u64>,
    },
    Submit(ApprovalSubmitArgs),
    Approve {
        id: u64,
        #[arg(long)]
        note: Option<String>,
    },
    Reject {
        id: u64,
        #[arg(long)]
        note: Option<String>,
    },
}

#[derive(Debug, Subcommand)]
pub enum AuditAction {
    Tail {
        #[arg(long, default_value_t = 50)]
        limit: usize,
    },
}

#[derive(Debug, Subcommand)]
pub enum ConfigAction {
    /// Export sources, tables, and schedules as YAML (or JSON with --json).
    Export,
    /// Import sources, tables, and schedules from a YAML file (shows diff; requires --yes to apply).
    Import {
        file: PathBuf,
        #[arg(long)]
        yes: bool,
    },
}

#[derive(Debug, Subcommand)]
pub enum TokensAction {
    /// List API tokens (metadata only; plaintext is never shown again).
    List,
    /// Create a new API token (plaintext shown once).
    Create {
        /// Human-readable token name (e.g. ci-deploy).
        #[arg(long)]
        name: String,
        /// Role assigned to this token (viewer, operator, approver, admin; cannot exceed creator's role).
        #[arg(long)]
        role: String,
        /// Account that owns this token (defaults to the authenticated admin).
        #[arg(long)]
        user: Option<String>,
        /// Expiry in days (default 90; capped by server max_ttl_days).
        #[arg(long)]
        expires_days: Option<u64>,
    },
    /// Revoke an API token by ID.
    Revoke { id: u64 },
}

#[derive(Debug, Subcommand)]
pub enum TokenAction {
    /// Mint a token owned by --username after checking that account's password. Only tokens
    /// minted by their owner (this command or the console Tokens page) may submit or approve
    /// dangerous actions. Needs no DSE_TOKEN.
    Create {
        /// Your account name (local accounts; not needed with --id-token-file).
        #[arg(long, env = "DSE_USERNAME", required_unless_present = "id_token_file")]
        username: Option<String>,
        /// Single sign-on: read an OIDC ID token (issued for dse's client ID, at most 10
        /// minutes old) from this file instead of using a password.
        #[arg(long, conflicts_with = "password_file")]
        id_token_file: Option<PathBuf>,
        /// Read the password from this file (first line).
        #[arg(long)]
        password_file: Option<PathBuf>,
        /// Read the password from this environment variable (used when --password-file is
        /// not given).
        #[arg(long, default_value = "DSE_PASSWORD")]
        password_env: String,
        /// Human-readable token name (e.g. laptop-cli).
        #[arg(long)]
        name: String,
        /// Token role; defaults to your account role and cannot exceed it.
        #[arg(long)]
        role: Option<String>,
        /// Expiry in days (default 90; capped by server max_ttl_days).
        #[arg(long)]
        expires_days: Option<u64>,
    },
}

#[derive(Debug, Subcommand)]
pub enum MetaAction {
    /// Show the global metadata naming profile, or a specific table's frozen mapping.
    Show {
        /// Optional sync table name; omit to show the global profile.
        table: Option<String>,
    },
    /// Show the append-only metadata naming revision history for a table.
    History {
        /// Sync table name.
        table: String,
    },
    /// Update the global metadata naming profile used as defaults for newly created tables.
    SetProfile {
        /// Override in the form KEY=PHYSICAL_NAME (repeatable; use KEY= to reset to default).
        #[arg(long = "set", value_name = "KEY=NAME")]
        overrides: Vec<String>,
        /// Replace the entire global profile instead of merging into existing overrides.
        #[arg(long)]
        replace: bool,
    },
    /// Submit a two-person approval request to add the optional log metadata columns
    /// (`cdc_rowid`) that a table created before they existed lacks (needed before time capture).
    AddMissing {
        /// Sync table name.
        table: String,
        /// Mandatory operational reason.
        #[arg(long)]
        reason: String,
    },
    /// Preview or submit a two-person approval request to rename metadata columns on an existing table.
    Rename {
        /// Sync table name.
        table: String,
        /// Override in the form KEY=PHYSICAL_NAME (repeatable, required).
        #[arg(long = "set", value_name = "KEY=NAME", required = true)]
        overrides: Vec<String>,
        /// Mandatory operational reason.
        #[arg(long)]
        reason: String,
        /// Preview the validated diff without submitting an approval request.
        #[arg(long)]
        preview: bool,
    },
}

#[cfg(test)]
mod tests {
    use super::*;
    use clap::CommandFactory;
    use dse_core::tuning::{MAX_MAX_BYTES, MAX_MAX_ROWS, MIN_MAX_BYTES, MIN_MAX_ROWS};

    #[test]
    fn cli_help_matches_tuning_bounds_and_dangerous_actions() {
        let cmd = Cli::command();

        let tables = cmd.find_subcommand("tables").expect("tables subcommand");
        let tuning = tables.find_subcommand("tuning").expect("tuning subcommand");

        let max_rows_help = tuning
            .get_arguments()
            .find(|a| a.get_id() == "max_rows")
            .and_then(|a| a.get_help())
            .map(ToString::to_string)
            .expect("--max-rows help");
        assert!(
            max_rows_help.contains(&format!("{MIN_MAX_ROWS}..={MAX_MAX_ROWS}")),
            "--max-rows help drifted from dse_core::tuning: {max_rows_help}"
        );

        let max_bytes_help = tuning
            .get_arguments()
            .find(|a| a.get_id() == "max_bytes")
            .and_then(|a| a.get_help())
            .map(ToString::to_string)
            .expect("--max-bytes help");
        let min_mib = MIN_MAX_BYTES / (1024 * 1024);
        let max_mib = MAX_MAX_BYTES / (1024 * 1024);
        assert!(
            max_bytes_help.contains(&format!("{min_mib} MiB..={max_mib} MiB")),
            "--max-bytes help drifted from dse_core::tuning: {max_bytes_help}"
        );

        let approvals = cmd
            .find_subcommand("approvals")
            .expect("approvals subcommand");
        let submit = approvals
            .find_subcommand("submit")
            .expect("submit subcommand");
        let action_help = submit
            .get_arguments()
            .find(|a| a.get_id() == "action")
            .and_then(|a| a.get_help())
            .map(ToString::to_string)
            .expect("--action help");
        for action in [
            "datainit",
            "switch_source",
            "replay",
            "purge",
            "rename_meta_columns",
            "restore_backup",
            "update_table_identity",
        ] {
            assert!(
                action_help.contains(action),
                "approvals submit --action help missing '{action}': {action_help}"
            );
            assert!(
                dse_core::console::DangerousAction::parse(action).is_ok(),
                "action '{action}' in test is not a valid DangerousAction"
            );
        }
    }
}
