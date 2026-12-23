//! The plan `dse tables migrate-plan` prints (docs/runbook.md section 7): checks and ordered
//! steps for moving a serial CDC table to time capture. The server builds it; the CLI shows it.

use crate::CdcCaptureSpec;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CheckStatus {
    Ok,
    Warn,
    Fail,
    /// The preflight stops at its first failure; later checks were not reached.
    Unchecked,
    /// The check cannot run because something it depends on failed.
    NotApplicable,
    Info,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PlanCheck {
    pub id: String,
    pub status: CheckStatus,
    pub detail: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PlanStep {
    pub n: usize,
    /// Who does it: `dba`, `operator` or `approver`.
    pub actor: String,
    pub action: String,
    /// The exact command or SQL, when there is one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub command: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MigratePlan {
    pub table: String,
    pub source: String,
    pub current_mode: String,
    pub target: CdcCaptureSpec,
    /// `false` when the table cannot be migrated at all (not a serial CDC table).
    pub applicable: bool,
    /// `true` when no check failed: the capture switch can be requested now.
    pub ready: bool,
    pub checks: Vec<PlanCheck>,
    pub steps: Vec<PlanStep>,
}

/// A readable report of the plan (what the CLI prints without `--json`).
pub fn render(plan: &MigratePlan) -> String {
    let mut out = format!(
        "migrate-plan for '{}' (source {}, capture {} -> time)\n",
        plan.table, plan.source, plan.current_mode
    );
    out.push_str("\nchecks:\n");
    for c in &plan.checks {
        let tag = match c.status {
            CheckStatus::Ok => "ok       ",
            CheckStatus::Warn => "WARN     ",
            CheckStatus::Fail => "FAIL     ",
            CheckStatus::Unchecked => "unchecked",
            CheckStatus::NotApplicable => "n/a      ",
            CheckStatus::Info => "info     ",
        };
        out.push_str(&format!("  [{tag}] {}: {}\n", c.id, c.detail));
    }
    out.push_str(&format!(
        "\nresult: {}\n",
        if !plan.applicable {
            "not applicable"
        } else if plan.ready {
            "ready (no step below was run; this was a dry run)"
        } else {
            "NOT ready: fix the failed checks first (nothing was changed)"
        }
    ));
    if !plan.steps.is_empty() {
        out.push_str("\nsteps, in this order:\n");
        for s in &plan.steps {
            out.push_str(&format!("  {}. [{}] {}\n", s.n, s.actor, s.action));
            if let Some(c) = &s.command {
                out.push_str(&format!("       {c}\n"));
            }
        }
    }
    out
}
