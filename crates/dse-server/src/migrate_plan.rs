//! `dse tables migrate-plan NAME`: the dry run of moving a serial CDC table to time capture
//! (docs/runbook.md section 7). It runs the checks the `cdc-capture` setter would run, reads
//! the table's serial position, and returns the ordered steps with the exact commands. It
//! changes nothing: the preflight only reads (docs/cdc-time-capture.md 7.1) and no approval
//! is filed.

use crate::models::{CheckpointSummary, SyncTableConfig};
pub use dse_core::migrate_plan::render;
use dse_core::migrate_plan::{CheckStatus, MigratePlan, PlanCheck, PlanStep};
use dse_core::{CdcCaptureMode, CdcCaptureSpec};
use dse_pipeline::PreflightOutcome;

/// A serial lag above this is worth waiting out before the switch (the rebaseline starts from
/// the serial stream's last coverage point).
pub const LAG_WARN_SECS: u64 = 300;

/// What the bootstrap preflight said. `None` error: it passed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Preflight {
    Passed,
    Failed(String),
    /// Every check run on its own (the dry run's normal result): all of them are reported.
    Items(Vec<dse_pipeline::PreflightItem>),
    /// This server has no bootstrapper (the setter would refuse too).
    Unavailable,
}

fn check(id: &str, status: CheckStatus, detail: impl Into<String>) -> PlanCheck {
    PlanCheck {
        id: id.into(),
        status,
        detail: detail.into(),
    }
}

/// The three things the preflight verifies, in the order it verifies them. A failure message
/// is attributed to one of them; the ones after it were not reached.
const PREFLIGHT_CHECKS: [&str; 4] = ["created_at_index", "queue_layout", "dst_guard", "cdc_rowid"];

fn failed_preflight_check(msg: &str) -> &'static str {
    let m = msg.to_ascii_lowercase();
    if m.contains("cdc_rowid") || m.contains("add-missing") {
        "cdc_rowid"
    } else if m.contains("dst") || m.contains("settle_window_secs >=") {
        "dst_guard"
    } else {
        // Also the fallback: the missing index is the usual refusal.
        "created_at_index"
    }
}

fn preflight_checks(p: &Preflight) -> Vec<PlanCheck> {
    let label = |id: &str| match id {
        "created_at_index" => "the queue table has an index starting with CDC_CREATED_AT",
        "queue_layout" => "the queue table has the OP_TYPE / CDC_CREATED_AT / source columns",
        "dst_guard" => "the DST guard (time zone, created-at type, SCN column, settle window)",
        _ => "the Doris log has the cdc_rowid column",
    };
    match p {
        Preflight::Passed => PREFLIGHT_CHECKS
            .iter()
            .map(|id| check(id, CheckStatus::Ok, label(id)))
            .collect(),
        Preflight::Unavailable => PREFLIGHT_CHECKS
            .iter()
            .map(|id| {
                check(
                    id,
                    CheckStatus::Unchecked,
                    "this server has no table bootstrapper; the preflight cannot run here",
                )
            })
            .collect(),
        Preflight::Items(items) => PREFLIGHT_CHECKS
            .iter()
            .map(|id| match items.iter().find(|i| i.id == *id) {
                Some(i) => match &i.outcome {
                    PreflightOutcome::Ok => check(id, CheckStatus::Ok, label(id)),
                    PreflightOutcome::Fail(m) => check(id, CheckStatus::Fail, m.clone()),
                    PreflightOutcome::NotApplicable(m) => {
                        check(id, CheckStatus::NotApplicable, m.clone())
                    }
                },
                None => check(
                    id,
                    CheckStatus::Unchecked,
                    "the preflight did not report this check",
                ),
            })
            .collect(),
        Preflight::Failed(msg) => {
            let bad = failed_preflight_check(msg);
            let bad_at = PREFLIGHT_CHECKS.iter().position(|c| *c == bad).unwrap_or(0);
            PREFLIGHT_CHECKS
                .iter()
                .enumerate()
                .map(|(i, id)| match i.cmp(&bad_at) {
                    std::cmp::Ordering::Less => check(id, CheckStatus::Ok, label(id)),
                    std::cmp::Ordering::Equal => check(id, CheckStatus::Fail, msg.clone()),
                    std::cmp::Ordering::Greater => check(
                        id,
                        CheckStatus::Unchecked,
                        "not reached: the preflight stops at its first failure; run the plan \
                         again after fixing the one above",
                    ),
                })
                .collect()
        }
    }
}

fn quote_target(spec: &CdcCaptureSpec) -> String {
    let mut s = String::from("--mode time");
    if let Some(v) = spec.settle_window_secs {
        s.push_str(&format!(" --settle-window-secs {v}"));
    }
    if let Some(v) = spec.sweep_interval_secs {
        s.push_str(&format!(" --sweep-interval-secs {v}"));
    }
    if let Some(v) = spec.safety_lag_ms {
        s.push_str(&format!(" --safety-lag-ms {v}"));
    }
    if let Some(v) = spec.max_span_secs {
        s.push_str(&format!(" --max-span-secs {v}"));
    }
    if let Some(v) = &spec.scn_column {
        s.push_str(&format!(" --scn-column {v}"));
    }
    s
}

/// Build the plan. `target` is the capture the operator wants (time mode, with any knobs).
pub fn build_plan(
    table: &SyncTableConfig,
    target: &CdcCaptureSpec,
    checkpoint: &CheckpointSummary,
    preflight: &Preflight,
) -> MigratePlan {
    let name = &table.name;
    let mut checks = Vec::new();
    let mut applicable = true;

    // 1. Is there something to migrate?
    if table.mode != "cdc" {
        applicable = false;
        checks.push(check(
            "table_mode",
            CheckStatus::Fail,
            format!(
                "table is mode '{}'; only cdc tables have a capture mode",
                table.mode
            ),
        ));
    } else if table.cdc_capture.mode == CdcCaptureMode::Time {
        applicable = false;
        checks.push(check(
            "table_mode",
            CheckStatus::Fail,
            "the table already runs time capture; nothing to migrate",
        ));
    } else {
        checks.push(check(
            "table_mode",
            CheckStatus::Ok,
            "cdc table in serial capture",
        ));
    }
    if let Err(e) = target.validate() {
        applicable = false;
        checks.push(check("settings", CheckStatus::Fail, e.to_string()));
    } else {
        let settle = target.time_config().map(|c| c.settle_window.as_secs());
        checks.push(check(
            "settings",
            CheckStatus::Info,
            match settle {
                Ok(s) => format!(
                    "settle window {s} s: the switch re-reads that much of the queue table \
                     (one catch-up read; run it off-peak), and a trigger swapped before the \
                     switch must be followed by the switch within it"
                ),
                Err(e) => e.to_string(),
            },
        ));
    }

    if applicable {
        // 2. What the cdc-capture setter's preflight verifies.
        checks.extend(preflight_checks(preflight));
        // 3. The serial position.
        if !checkpoint.has_checkpoint {
            checks.push(check(
                "serial_position",
                CheckStatus::Fail,
                "the serial stream has no checkpoint with a coverage point yet; the switch is \
                 refused until it has completed a read round",
            ));
        } else {
            let lag = checkpoint.lag_seconds.unwrap_or(0);
            let (status, detail) = if lag > LAG_WARN_SECS {
                (
                    CheckStatus::Warn,
                    format!(
                        "serial lag is {lag} s (> {LAG_WARN_SECS} s): let the stream catch up \
                         first, the rebaseline starts from its last coverage point"
                    ),
                )
            } else {
                (CheckStatus::Ok, format!("serial lag {lag} s"))
            };
            checks.push(check("serial_lag", status, detail));
            checks.push(if checkpoint.hole_count == 0 {
                check("open_holes", CheckStatus::Ok, "no open holes")
            } else {
                check(
                    "open_holes",
                    CheckStatus::Warn,
                    format!(
                        "{} open hole(s) ({} suspect): rows of a hole whose CDC_CREATED_AT is \
                         older than the settle window are not re-read by time capture; wait \
                         for the holes to close or accept them",
                        checkpoint.hole_count, checkpoint.suspect_hole_count
                    ),
                )
            });
        }
        if table.paused {
            checks.push(check(
                "paused",
                CheckStatus::Warn,
                "the table is paused; resume it, otherwise the stream cannot restart in time mode",
            ));
        }
    }
    let ready = applicable
        && !checks
            .iter()
            .any(|c| matches!(c.status, CheckStatus::Fail | CheckStatus::Unchecked));
    let steps = build_steps(table, target, &checks, applicable);
    MigratePlan {
        table: name.clone(),
        source: table.source.clone(),
        current_mode: format!("{:?}", table.cdc_capture.mode).to_ascii_lowercase(),
        target: target.clone(),
        applicable,
        ready,
        checks,
        steps,
    }
}

fn build_steps(
    table: &SyncTableConfig,
    target: &CdcCaptureSpec,
    checks: &[PlanCheck],
    applicable: bool,
) -> Vec<PlanStep> {
    if !applicable {
        return Vec::new();
    }
    let name = &table.name;
    let queue = table
        .cdc_table
        .clone()
        .unwrap_or_else(|| "<queue table>".into());
    let status_of = |id: &str| checks.iter().find(|c| c.id == id).map(|c| c.status);
    let mut steps: Vec<(&str, String, Option<String>)> = Vec::new();
    if status_of("created_at_index") != Some(CheckStatus::Ok) {
        steps.push((
            "dba",
            "Index the queue table on the created-at column (online; the old trigger keeps \
             running and keeps filling SERIAL_ID and CDC_CREATED_AT)"
                .into(),
            Some(format!("CREATE INDEX <index> ON {queue} (CDC_CREATED_AT)")),
        ));
    }
    if status_of("queue_layout") == Some(CheckStatus::Fail) {
        steps.push((
            "dba",
            "Fix the queue table layout (columns OP_TYPE, CDC_CREATED_AT and every source column \
             with the same types; see the queue_layout check for the exact problem)"
                .into(),
            None,
        ));
    }
    if status_of("cdc_rowid") != Some(CheckStatus::Ok) {
        steps.push((
            "operator",
            "Add the cdc_rowid column to the Doris log (two-person approval, an ALTER of the \
             log only)"
                .into(),
            Some(format!("dse meta add-missing {name} --reason '<reason>'")),
        ));
    }
    steps.push((
        "operator",
        "Run this plan again until every check is ok".into(),
        Some(format!("dse tables migrate-plan {name}")),
    ));
    steps.push((
        "operator",
        "Request the capture switch (identity-level: it is filed for approval)".into(),
        Some(format!(
            "dse tables cdc-capture {name} {} --reason '<reason>'",
            quote_target(target)
        )),
    ));
    steps.push((
        "approver",
        "A second person approves the UpdateTableIdentity request".into(),
        Some("dse approvals approve <id>".into()),
    ));
    steps.push((
        "operator",
        "Within about 30 s the running stream restarts, epoch + 1, and re-reads one settle \
         window; confirm capture_mode=time and that the lag falls"
            .into(),
        Some(format!("dse tables show {name}")),
    ));
    steps.push((
        "dba",
        "Swap in the no-sequence trigger (template A or B of docs/oracle-cdc-trigger.md); make \
         SERIAL_ID nullable first if the new trigger leaves it out"
            .into(),
        Some(format!("ALTER TABLE {queue} MODIFY (SERIAL_ID NULL)")),
    ));
    steps.push((
        "operator",
        "Verify: DQ cdc_vs_log (time mode) and a reconcile pass are clean, no DSE-013".into(),
        None,
    ));
    steps.push((
        "dba",
        "After a few days of clean checks only: drop SERIAL_ID and the sequence".into(),
        Some(format!("ALTER TABLE {queue} DROP COLUMN SERIAL_ID")),
    ));
    steps
        .into_iter()
        .enumerate()
        .map(|(i, (actor, action, command))| PlanStep {
            n: i + 1,
            actor: actor.into(),
            action,
            command,
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn table(mode: &str, capture: CdcCaptureMode) -> SyncTableConfig {
        SyncTableConfig {
            name: "lot_hist".into(),
            source: "ora_mfga".into(),
            mode: mode.into(),
            src_table: "MFGA.LOT_HIST".into(),
            cdc_table: Some("MFGA.LOT_HIST_CDC".into()),
            uk_cols: vec!["LOT_ID".into()],
            seq_column: None,
            group_commit: "off".into(),
            two_phase_commit: false,
            paused: false,
            source_columns: vec![],
            meta_columns: dse_core::meta_columns::MetaColumnNames::defaults(),
            meta_columns_version: 1,
            max_wait_ms: None,
            tuning: Default::default(),
            cdc_capture: CdcCaptureSpec {
                mode: capture,
                ..Default::default()
            },
            accept_dst_fallback_risk: false,
            accept_tied_order_risk: false,
            accept_late_commit_risk: false,
            layout: Default::default(),
            number_overrides: Default::default(),
            key_reconcile: Default::default(),
        }
    }

    fn cp(has: bool, lag: u64, holes: usize) -> CheckpointSummary {
        CheckpointSummary {
            has_checkpoint: has,
            lag_seconds: Some(lag),
            hole_count: holes,
            suspect_hole_count: holes,
            ..CheckpointSummary::from_checkpoint(None, chrono::Utc::now(), 0)
        }
    }

    fn status(p: &MigratePlan, id: &str) -> CheckStatus {
        p.checks.iter().find(|c| c.id == id).unwrap().status
    }

    #[test]
    fn a_clean_serial_table_is_ready_with_ordered_steps() {
        let p = build_plan(
            &table("cdc", CdcCaptureMode::Serial),
            &CdcCaptureSpec::time(),
            &cp(true, 3, 0),
            &Preflight::Passed,
        );
        assert!(p.applicable && p.ready, "{p:#?}");
        for id in [
            "created_at_index",
            "dst_guard",
            "cdc_rowid",
            "serial_lag",
            "open_holes",
        ] {
            assert_eq!(status(&p, id), CheckStatus::Ok, "{id}");
        }
        let actors: Vec<_> = p.steps.iter().map(|s| s.actor.as_str()).collect();
        assert_eq!(
            actors,
            [
                "operator", "operator", "approver", "operator", "dba", "operator", "dba"
            ]
        );
        assert!(p.steps.iter().enumerate().all(|(i, s)| s.n == i + 1));
        // The DBA's trigger change comes after the capture switch (order B of the runbook).
        let pos = |needle: &str| {
            p.steps
                .iter()
                .position(|s| s.command.as_deref().is_some_and(|c| c.contains(needle)))
                .unwrap()
        };
        assert!(pos("cdc-capture") < pos("MODIFY (SERIAL_ID NULL)"));
        assert!(pos("MODIFY (SERIAL_ID NULL)") < pos("DROP COLUMN SERIAL_ID"));
        assert!(
            p.steps[1]
                .command
                .as_deref()
                .unwrap()
                .starts_with("dse tables cdc-capture lot_hist --mode time")
        );
    }

    #[test]
    fn a_missing_index_fails_and_later_checks_are_unchecked() {
        let p = build_plan(
            &table("cdc", CdcCaptureMode::Serial),
            &CdcCaptureSpec::time(),
            &cp(true, 3, 0),
            &Preflight::Failed(
                "time-mode CDC table MFGA.LOT_HIST_CDC requires a usable index with leading \
                 column CDC_CREATED_AT"
                    .into(),
            ),
        );
        assert!(!p.ready);
        assert_eq!(status(&p, "created_at_index"), CheckStatus::Fail);
        assert_eq!(status(&p, "dst_guard"), CheckStatus::Unchecked);
        assert_eq!(status(&p, "cdc_rowid"), CheckStatus::Unchecked);
        assert!(
            p.steps[0]
                .command
                .as_deref()
                .unwrap()
                .starts_with("CREATE INDEX")
        );
    }

    #[test]
    fn a_missing_cdc_rowid_points_at_add_missing() {
        let p = build_plan(
            &table("cdc", CdcCaptureMode::Serial),
            &CdcCaptureSpec::time(),
            &cp(true, 3, 0),
            &Preflight::Failed("log lacks cdc_rowid; run dse meta add-missing first".into()),
        );
        assert_eq!(status(&p, "created_at_index"), CheckStatus::Ok);
        assert_eq!(status(&p, "dst_guard"), CheckStatus::Ok);
        assert_eq!(status(&p, "cdc_rowid"), CheckStatus::Fail);
        assert!(p.steps.iter().any(|s| {
            s.command
                .as_deref()
                .is_some_and(|c| c.starts_with("dse meta add-missing lot_hist"))
        }));
        assert!(!p.ready);
    }

    #[test]
    fn the_dst_guard_is_reported_by_name() {
        let p = build_plan(
            &table("cdc", CdcCaptureMode::Serial),
            &CdcCaptureSpec::time(),
            &cp(true, 3, 0),
            &Preflight::Failed(
                "table lot_hist: time capture on a TZ-naive created-at column in DST time zone \
                 'America/Los_Angeles' needs settle_window_secs >= 4500"
                    .into(),
            ),
        );
        assert_eq!(status(&p, "dst_guard"), CheckStatus::Fail);
        assert_eq!(status(&p, "created_at_index"), CheckStatus::Ok);
        assert_eq!(status(&p, "cdc_rowid"), CheckStatus::Unchecked);
    }

    fn item(id: &'static str, outcome: PreflightOutcome) -> dse_pipeline::PreflightItem {
        dse_pipeline::PreflightItem { id, outcome }
    }

    #[test]
    fn two_simultaneous_failures_are_both_reported() {
        let p = build_plan(
            &table("cdc", CdcCaptureMode::Serial),
            &CdcCaptureSpec::time(),
            &cp(true, 3, 0),
            &Preflight::Items(vec![
                item(
                    "created_at_index",
                    PreflightOutcome::Fail("no index with leading column CDC_CREATED_AT".into()),
                ),
                item("queue_layout", PreflightOutcome::Ok),
                item("dst_guard", PreflightOutcome::Ok),
                item(
                    "cdc_rowid",
                    PreflightOutcome::Fail("log lacks cdc_rowid; run dse meta add-missing".into()),
                ),
            ]),
        );
        assert!(!p.ready);
        assert_eq!(status(&p, "created_at_index"), CheckStatus::Fail);
        assert_eq!(status(&p, "cdc_rowid"), CheckStatus::Fail);
        assert_eq!(status(&p, "queue_layout"), CheckStatus::Ok);
        assert_eq!(
            status(&p, "dst_guard"),
            CheckStatus::Ok,
            "nothing is left unchecked"
        );
        assert!(p.checks.iter().all(|c| c.status != CheckStatus::Unchecked));
        let cmds: Vec<_> = p
            .steps
            .iter()
            .filter_map(|s| s.command.as_deref())
            .collect();
        assert!(
            cmds.iter().any(|c| c.starts_with("CREATE INDEX")),
            "{cmds:?}"
        );
        assert!(
            cmds.iter().any(|c| c.starts_with("dse meta add-missing")),
            "{cmds:?}"
        );
        let text = render(&p);
        assert!(
            text.contains("[FAIL     ] created_at_index") && text.contains("[FAIL     ] cdc_rowid")
        );
    }

    #[test]
    fn a_broken_layout_makes_the_checks_that_need_it_not_applicable() {
        let p = build_plan(
            &table("cdc", CdcCaptureMode::Serial),
            &CdcCaptureSpec::time(),
            &cp(true, 3, 0),
            &Preflight::Items(vec![
                item(
                    "created_at_index",
                    PreflightOutcome::Fail("no index".into()),
                ),
                item("queue_layout", PreflightOutcome::Fail("no OP_TYPE".into())),
                item(
                    "dst_guard",
                    PreflightOutcome::NotApplicable("needs layout".into()),
                ),
                item(
                    "cdc_rowid",
                    PreflightOutcome::NotApplicable("needs layout".into()),
                ),
            ]),
        );
        assert!(!p.ready);
        assert_eq!(status(&p, "queue_layout"), CheckStatus::Fail);
        assert_eq!(status(&p, "dst_guard"), CheckStatus::NotApplicable);
        assert!(render(&p).contains("[n/a      ] cdc_rowid"));
        assert!(
            p.steps
                .iter()
                .any(|s| s.action.contains("queue table layout"))
        );
    }

    #[test]
    fn lag_holes_and_a_missing_checkpoint_are_reported() {
        let t = table("cdc", CdcCaptureMode::Serial);
        let busy = build_plan(
            &t,
            &CdcCaptureSpec::time(),
            &cp(true, LAG_WARN_SECS + 1, 2),
            &Preflight::Passed,
        );
        assert_eq!(status(&busy, "serial_lag"), CheckStatus::Warn);
        assert_eq!(status(&busy, "open_holes"), CheckStatus::Warn);
        assert!(busy.ready, "warnings do not block");
        let fresh = build_plan(
            &t,
            &CdcCaptureSpec::time(),
            &cp(false, 0, 0),
            &Preflight::Passed,
        );
        assert_eq!(status(&fresh, "serial_position"), CheckStatus::Fail);
        assert!(!fresh.ready);
    }

    #[test]
    fn not_applicable_tables_get_no_steps() {
        let inc = build_plan(
            &table("incremental", CdcCaptureMode::Serial),
            &CdcCaptureSpec::time(),
            &cp(true, 0, 0),
            &Preflight::Passed,
        );
        assert!(!inc.applicable && !inc.ready && inc.steps.is_empty());
        let done = build_plan(
            &table("cdc", CdcCaptureMode::Time),
            &CdcCaptureSpec::time(),
            &cp(true, 0, 0),
            &Preflight::Passed,
        );
        assert!(!done.applicable && done.steps.is_empty());
        let bad = build_plan(
            &table("cdc", CdcCaptureMode::Serial),
            &CdcCaptureSpec {
                settle_window_secs: Some(61),
                ..CdcCaptureSpec::time()
            },
            &cp(true, 0, 0),
            &Preflight::Passed,
        );
        assert_eq!(status(&bad, "settings"), CheckStatus::Fail);
        assert!(!bad.applicable);
    }

    #[test]
    fn without_a_bootstrapper_the_plan_is_never_ready() {
        let p = build_plan(
            &table("cdc", CdcCaptureMode::Serial),
            &CdcCaptureSpec::time(),
            &cp(true, 0, 0),
            &Preflight::Unavailable,
        );
        assert!(!p.ready);
        assert_eq!(status(&p, "created_at_index"), CheckStatus::Unchecked);
        let text = render(&p);
        assert!(text.contains("NOT ready") && text.contains("steps, in this order"));
    }
}
