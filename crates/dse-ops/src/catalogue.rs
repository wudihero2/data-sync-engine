//! System alert catalogue with stable codes, default severities, and bilingual (`zh-TW` / `en`)
//! templates.
//!
//! Extends `dse_core::traits::Notifier` cleanly through [`AlertEvent`] (carrying severity, code,
//! table, and deduplication key) without changing the core trait signature.

use chrono::{DateTime, Utc};
use dse_core::{Error, Result};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::fmt;

/// Severity level for an operational alert.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum AlertSeverity {
    Info,
    Warning,
    Critical,
}

impl AlertSeverity {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Info => "info",
            Self::Warning => "warning",
            Self::Critical => "critical",
        }
    }

    pub fn parse(s: &str) -> Result<Self> {
        match s.trim().to_ascii_lowercase().as_str() {
            "info" => Ok(Self::Info),
            "warning" | "warn" => Ok(Self::Warning),
            "critical" | "crit" | "error" => Ok(Self::Critical),
            other => Err(Error::InvalidInput(format!(
                "invalid alert severity '{other}' (expected info, warning, or critical)"
            ))),
        }
    }
}

impl fmt::Display for AlertSeverity {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Language for alert template rendering.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default, Serialize, Deserialize)]
pub enum AlertLang {
    #[default]
    ZhTw,
    En,
}

impl AlertLang {
    pub fn from_code(code: &str) -> Self {
        if code.trim().to_ascii_lowercase().starts_with("en") {
            Self::En
        } else {
            Self::ZhTw
        }
    }
}

/// Every operational alert raised by `data-sync-engine`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AlertKind {
    DqDiff,
    SuspectHole,
    LagOverThreshold,
    WriteGateDrainTimeout,
    AimdFloorPause,
    LeaseLost,
    DataInitFailure,
    SwitchSourceDone,
    PurgeDone,
    ApprovalPending,
    DqInconclusive,
    WorkItemFailed,
    TimeCaptureRowsDeleted,
    TimeCaptureClockStep,
    TimeCaptureSeqTie,
    TableReinitRequired,
    KeyReconcileMassDelete,
}

impl AlertKind {
    /// Complete catalogue of all system alerts in stable code order.
    pub const ALL: [AlertKind; 17] = [
        Self::DqDiff,
        Self::SuspectHole,
        Self::LagOverThreshold,
        Self::WriteGateDrainTimeout,
        Self::AimdFloorPause,
        Self::LeaseLost,
        Self::DataInitFailure,
        Self::SwitchSourceDone,
        Self::PurgeDone,
        Self::ApprovalPending,
        Self::DqInconclusive,
        Self::WorkItemFailed,
        Self::TimeCaptureRowsDeleted,
        Self::TimeCaptureClockStep,
        Self::TimeCaptureSeqTie,
        Self::TableReinitRequired,
        Self::KeyReconcileMassDelete,
    ];

    /// Stable, immutable alert code (referenced in `docs/runbook.md` and webhook/SMTP headers).
    pub const fn code(self) -> &'static str {
        match self {
            Self::DqDiff => "DSE-001",
            Self::SuspectHole => "DSE-002",
            Self::LagOverThreshold => "DSE-003",
            Self::WriteGateDrainTimeout => "DSE-004",
            Self::AimdFloorPause => "DSE-005",
            Self::LeaseLost => "DSE-006",
            Self::DataInitFailure => "DSE-007",
            Self::SwitchSourceDone => "DSE-008",
            Self::PurgeDone => "DSE-009",
            Self::ApprovalPending => "DSE-010",
            Self::DqInconclusive => "DSE-011",
            Self::WorkItemFailed => "DSE-012",
            Self::TimeCaptureRowsDeleted => "DSE-013",
            Self::TimeCaptureClockStep => "DSE-014",
            Self::TimeCaptureSeqTie => "DSE-015",
            Self::TableReinitRequired => "DSE-016",
            Self::KeyReconcileMassDelete => "DSE-017",
        }
    }

    pub fn from_code(code: &str) -> Option<Self> {
        let trimmed = code.trim().to_ascii_uppercase();
        Self::ALL.into_iter().find(|k| k.code() == trimmed)
    }

    pub const fn default_severity(self) -> AlertSeverity {
        match self {
            Self::DqDiff
            | Self::WriteGateDrainTimeout
            | Self::DataInitFailure
            | Self::WorkItemFailed
            | Self::TimeCaptureRowsDeleted
            | Self::TimeCaptureClockStep
            | Self::TableReinitRequired
            | Self::KeyReconcileMassDelete => AlertSeverity::Critical,
            Self::SuspectHole
            | Self::LagOverThreshold
            | Self::AimdFloorPause
            | Self::LeaseLost
            | Self::ApprovalPending
            | Self::DqInconclusive
            | Self::TimeCaptureSeqTie => AlertSeverity::Warning,
            Self::SwitchSourceDone | Self::PurgeDone => AlertSeverity::Info,
        }
    }

    /// Short localized title for display in the console alert catalogue and runbook.
    pub const fn title(self, lang: AlertLang) -> &'static str {
        match (self, lang) {
            (Self::DqDiff, AlertLang::ZhTw) => "資料品質比對異常（DQ Diff）",
            (Self::DqDiff, AlertLang::En) => "Data Quality Diff Detected",
            (Self::SuspectHole, AlertLang::ZhTw) => "CDC 可疑缺號逾時",
            (Self::SuspectHole, AlertLang::En) => "CDC Suspect Hole Overdue",
            (Self::LagOverThreshold, AlertLang::ZhTw) => "同步延遲超過門檻",
            (Self::LagOverThreshold, AlertLang::En) => "Sync Lag Over Threshold",
            (Self::WriteGateDrainTimeout, AlertLang::ZhTw) => "寫入閘門排空逾時",
            (Self::WriteGateDrainTimeout, AlertLang::En) => "Write Gate Drain Timeout",
            (Self::AimdFloorPause, AlertLang::ZhTw) => "AIMD 退避達下限暫停",
            (Self::AimdFloorPause, AlertLang::En) => "AIMD Floor Pause Triggered",
            (Self::LeaseLost, AlertLang::ZhTw) => "工作租約遺失",
            (Self::LeaseLost, AlertLang::En) => "Coordination Lease Lost",
            (Self::DataInitFailure, AlertLang::ZhTw) => "DataInit 初始化失敗",
            (Self::DataInitFailure, AlertLang::En) => "DataInit Job Failed",
            (Self::SwitchSourceDone, AlertLang::ZhTw) => "SwitchSource 來源切換完成",
            (Self::SwitchSourceDone, AlertLang::En) => "SwitchSource Completed",
            (Self::PurgeDone, AlertLang::ZhTw) => "Purge 資料清理完成",
            (Self::PurgeDone, AlertLang::En) => "Purge Job Completed",
            (Self::ApprovalPending, AlertLang::ZhTw) => "高風險作業待雙人覆核",
            (Self::ApprovalPending, AlertLang::En) => "Approval Request Pending Review",
            (Self::DqInconclusive, AlertLang::ZhTw) => "資料品質比對無法判定（DQ Inconclusive）",
            (Self::DqInconclusive, AlertLang::En) => "Data Quality Check Inconclusive",
            (Self::WorkItemFailed, AlertLang::ZhTw) => "工作項目永久失敗（Failed）",
            (Self::WorkItemFailed, AlertLang::En) => "Work Item Terminally Failed",
            (Self::TimeCaptureRowsDeleted, AlertLang::ZhTw) => "時間擷取佇列列被刪除（已暫停）",
            (Self::TimeCaptureRowsDeleted, AlertLang::En) => {
                "Time Capture Queue Rows Deleted (Paused)"
            }
            (Self::TimeCaptureClockStep, AlertLang::ZhTw) => {
                "時間擷取：資料庫時鐘遠落後高水位（已暫停）"
            }
            (Self::TimeCaptureClockStep, AlertLang::En) => {
                "Time Capture Database Clock Stepped Back (Paused)"
            }
            (Self::TimeCaptureSeqTie, AlertLang::ZhTw) => "時間擷取：同一個 key 的 __seq 相同",
            (Self::TimeCaptureSeqTie, AlertLang::En) => "Time Capture __seq Tie on One Key",
            (Self::TableReinitRequired, AlertLang::ZhTw) => {
                "身分欄位已變更，需重新初始化（已暫停）"
            }
            (Self::TableReinitRequired, AlertLang::En) => {
                "Identity Changed: Re-initialization Required (Paused)"
            }
            (Self::KeyReconcileMassDelete, AlertLang::ZhTw) => {
                "Key reconcile 大量刪除防護觸發（未修復）"
            }
            (Self::KeyReconcileMassDelete, AlertLang::En) => {
                "Key Reconcile Mass-Delete Guard Tripped (No Repair)"
            }
        }
    }

    /// Render a complete [`AlertEvent`] using the localized `zh-TW` or `en` template.
    pub fn render(self, lang: AlertLang, ctx: &AlertContext) -> AlertEvent {
        let table = ctx.table.as_deref().unwrap_or("-");
        let source = ctx.source.as_deref().unwrap_or("-");
        let actor = ctx.actor.as_deref().unwrap_or("-");
        let action = ctx.action.as_deref().unwrap_or("-");
        let detail = ctx.detail.as_deref().unwrap_or("-");
        let metric = ctx.metric_value.as_deref().unwrap_or("-");
        let threshold = ctx.threshold.as_deref().unwrap_or("-");
        let approval_id = ctx
            .approval_id
            .map(|id| format!("#{id}"))
            .unwrap_or_else(|| "-".into());

        let (subject, message) = match (self, lang) {
            (Self::DqDiff, AlertLang::ZhTw) => (
                format!("[{}] 資料品質差異: {}", self.code(), table),
                format!(
                    "表 {table}（來源 {source}）偵測到資料品質差異。詳情：{detail}。請依 runbook 排查延遲或比對明細。"
                ),
            ),
            (Self::DqDiff, AlertLang::En) => (
                format!("[{}] DQ Diff on {}", self.code(), table),
                format!(
                    "Data quality mismatch detected on table {table} (source {source}). Details: {detail}. Inspect lag vs true diff per runbook."
                ),
            ),
            (Self::SuspectHole, AlertLang::ZhTw) => (
                format!("[{}] 可疑缺號逾時: {}", self.code(), table),
                format!(
                    "表 {table}（來源 {source}）存在超過門檻（{threshold}）仍未補齊的 CDC 缺號（數量：{metric}）。詳情：{detail}。"
                ),
            ),
            (Self::SuspectHole, AlertLang::En) => (
                format!("[{}] Suspect CDC Hole on {}", self.code(), table),
                format!(
                    "Table {table} (source {source}) has CDC holes exceeding suspect window ({threshold}), count={metric}. Details: {detail}."
                ),
            ),
            (Self::LagOverThreshold, AlertLang::ZhTw) => (
                format!("[{}] 同步延遲過高: {}", self.code(), table),
                format!(
                    "表 {table}（來源 {source}）目前延遲 {metric}，已超過門檻 {threshold}。詳情：{detail}。"
                ),
            ),
            (Self::LagOverThreshold, AlertLang::En) => (
                format!("[{}] Sync Lag Over Threshold on {}", self.code(), table),
                format!(
                    "Table {table} (source {source}) lag is {metric}, exceeding threshold {threshold}. Details: {detail}."
                ),
            ),
            (Self::WriteGateDrainTimeout, AlertLang::ZhTw) => (
                format!("[{}] 寫入閘門排空逾時: {}", self.code(), table),
                format!(
                    "表 {table} 申請獨佔寫入閘門排空逾時（作業：{action}）。詳情：{detail}。請檢查卡住的 reader 或租約。"
                ),
            ),
            (Self::WriteGateDrainTimeout, AlertLang::En) => (
                format!("[{}] Write Gate Drain Timeout on {}", self.code(), table),
                format!(
                    "Exclusive write gate drain timed out for table {table} (operation: {action}). Details: {detail}. Check stalled readers or leases."
                ),
            ),
            (Self::AimdFloorPause, AlertLang::ZhTw) => (
                format!("[{}] AIMD 退避達下限暫停: {}", self.code(), table),
                format!(
                    "表 {table} 寫入 Doris 連續退避至下限（{metric}），已暫停以保護叢集。詳情：{detail}。"
                ),
            ),
            (Self::AimdFloorPause, AlertLang::En) => (
                format!("[{}] AIMD Floor Pause on {}", self.code(), table),
                format!(
                    "Table {table} hit AIMD backoff floor ({metric}) and paused writes to protect Doris. Details: {detail}."
                ),
            ),
            (Self::LeaseLost, AlertLang::ZhTw) => (
                format!("[{}] 租約遺失: {}", self.code(), table),
                format!(
                    "表或協調資源 {table} 的租約已失效或遭新持有者接手（fencing token 遞增）。詳情：{detail}。"
                ),
            ),
            (Self::LeaseLost, AlertLang::En) => (
                format!("[{}] Lease Lost on {}", self.code(), table),
                format!(
                    "Lease for {table} expired or was fenced by a newer holder. Details: {detail}."
                ),
            ),
            (Self::DataInitFailure, AlertLang::ZhTw) => (
                format!("[{}] DataInit 失敗: {}", self.code(), table),
                format!(
                    "表 {table}（來源 {source}）的 DataInit 作業失敗。詳情：{detail}。正式表未受影響，請排查後重跑。"
                ),
            ),
            (Self::DataInitFailure, AlertLang::En) => (
                format!("[{}] DataInit Failed on {}", self.code(), table),
                format!(
                    "DataInit failed for table {table} (source {source}). Details: {detail}. Live raw table remains intact."
                ),
            ),
            (Self::SwitchSourceDone, AlertLang::ZhTw) => (
                format!("[{}] SwitchSource 完成: {}", self.code(), table),
                format!(
                    "表 {table} 已完成來源切換至 {source}（操作者：{actor}）。詳情：{detail}。"
                ),
            ),
            (Self::SwitchSourceDone, AlertLang::En) => (
                format!("[{}] SwitchSource Completed on {}", self.code(), table),
                format!(
                    "Table {table} switched to source {source} (actor: {actor}). Details: {detail}."
                ),
            ),
            (Self::PurgeDone, AlertLang::ZhTw) => (
                format!("[{}] Purge 完成: {}", self.code(), table),
                format!("表 {table}（來源 {source}）已完成資料清理作業。詳情：{detail}。"),
            ),
            (Self::PurgeDone, AlertLang::En) => (
                format!("[{}] Purge Completed on {}", self.code(), table),
                format!("Purge completed for table {table} (source {source}). Details: {detail}."),
            ),
            (Self::DqInconclusive, AlertLang::ZhTw) => (
                format!("[{}] 資料品質無法判定: {}", self.code(), table),
                format!(
                    "表 {table}（來源 {source}）的資料品質檢查 {action} 無法得出結論（不是通過）。詳情：{detail}。請依 runbook 確認 CDC 表映射或指紋設定後重跑。"
                ),
            ),
            (Self::DqInconclusive, AlertLang::En) => (
                format!("[{}] DQ Inconclusive on {}", self.code(), table),
                format!(
                    "Data quality check {action} on table {table} (source {source}) could not reach a conclusion (not a pass). Details: {detail}. Check the CDC table mapping or fingerprint settings per runbook and rerun."
                ),
            ),
            (Self::WorkItemFailed, AlertLang::ZhTw) => (
                format!("[{}] 工作項目失敗: {} ({})", self.code(), table, action),
                format!(
                    "表 {table} 的工作項目 {action}（worker {actor}）發生不可重試錯誤並標記為 Failed，不再自動派工。原因：{detail}。排除問題後請由主控台 /jobs 或 API 手動重跑。"
                ),
            ),
            (Self::WorkItemFailed, AlertLang::En) => (
                format!("[{}] Work Item Failed: {} ({})", self.code(), table, action),
                format!(
                    "Work item {action} for table {table} (worker {actor}) failed terminally and is marked Failed (will not auto-retry). Reason: {detail}. Fix the underlying cause and rerun explicitly from /jobs or the API."
                ),
            ),
            (Self::TimeCaptureRowsDeleted, AlertLang::ZhTw) => (
                format!("[{}] 時間擷取佇列列被刪除: {}", self.code(), table),
                format!(
                    "表 {table}（來源 {source}）的 CDC 佇列表在結算窗口內的列數少於已寫入 log 的列數，代表佇列列被刪除或搬移（MOVE/SHRINK 會改變 ROWID）。時間擷取已暫停，這些時間桶不會結算。詳情：{detail}。請排查後依 runbook 重新建立基準（rebaseline）。"
                ),
            ),
            (Self::TimeCaptureRowsDeleted, AlertLang::En) => (
                format!("[{}] Time Capture Rows Deleted on {}", self.code(), table),
                format!(
                    "The CDC queue table of {table} (source {source}) holds fewer rows than were shipped inside the settle window: rows were deleted or moved (MOVE/SHRINK changes ROWIDs). Time capture is paused and will not settle those buckets. Details: {detail}. Investigate, then re-baseline per runbook."
                ),
            ),
            (Self::TimeCaptureClockStep, AlertLang::ZhTw) => (
                format!("[{}] 時間擷取資料庫時鐘倒退: {}", self.code(), table),
                format!(
                    "表 {table}（來源 {source}）的資料庫時鐘遠低於時間擷取的高水位 hw_ts（超過結算窗口的一半）。時鐘可能曾往前跳又被校正，hw_ts 已跑到前面，現在寫入的列會落在結算掃描範圍之外。時間擷取已暫停。詳情：{detail}。請確認資料庫時鐘後依 runbook 重新建立基準（rebaseline），擷取會從偵測當時的時鐘往前一個結算窗口重新開始。"
                ),
            ),
            (Self::TimeCaptureClockStep, AlertLang::En) => (
                format!(
                    "[{}] Time Capture Clock Stepped Back on {}",
                    self.code(),
                    table
                ),
                format!(
                    "The database clock of {table} (source {source}) is far below the time-capture high watermark hw_ts (more than half the settle window). The clock was probably stepped forward and corrected, so hw_ts ran ahead and rows stamped now fall below the settle sweep. Time capture is paused. Details: {detail}. Check the database clock, then re-baseline per runbook; capture restarts one settle window before the clock seen at detection."
                ),
            ),
            (Self::TimeCaptureSeqTie, AlertLang::ZhTw) => (
                format!("[{}] 時間擷取 __seq 相同: {}", self.code(), table),
                format!(
                    "表 {table}（來源 {source}）同一批 log 裡，同一個 key 有多筆變更的 __seq 完全相同，無法分出先後；已改用佇列 ROWID 決定順序（可重現，但不一定是交易順序）。詳情：{detail}。請改用 TIMESTAMP(6) 的 created-at 或加上 CDC_SCN。"
                ),
            ),
            (Self::TimeCaptureSeqTie, AlertLang::En) => (
                format!("[{}] Time Capture __seq Tie on {}", self.code(), table),
                format!(
                    "In one log batch of {table} (source {source}) several changes of one key share the same __seq, so their order is unknown; the tie was broken by the queue ROWID (deterministic, but not necessarily the transaction order). Details: {detail}. Use a TIMESTAMP(6) created-at column or add CDC_SCN."
                ),
            ),
            (Self::TableReinitRequired, AlertLang::ZhTw) => (
                format!("[{}] 需要重新初始化: {}", self.code(), table),
                format!(
                    "表 {table}（來源 {source}）核准的身分變更改了讀取位置相關的欄位，舊的 checkpoint 已作廢，CDC stream 已暫停、不會從舊的高水位繼續。詳情：{detail}。請送審 DataInit（只改 source 時也可以用 SwitchSource 切到新來源），完成後會開新的 epoch 並自動恢復。"
                ),
            ),
            (Self::TableReinitRequired, AlertLang::En) => (
                format!("[{}] Re-initialization Required on {}", self.code(), table),
                format!(
                    "An approved identity change of {table} (source {source}) changed a field the read position depends on, so the old checkpoint is void. The CDC stream is paused and will not continue from the old high watermark. Details: {detail}. Request a DataInit (a source-only change may use SwitchSource to the new source instead); it starts a new epoch and resumes the stream."
                ),
            ),
            (Self::KeyReconcileMassDelete, AlertLang::ZhTw) => (
                format!("[{}] Key reconcile 大量刪除防護: {}", self.code(), table),
                format!(
                    "表 {table}（來源 {source}）的 key reconcile 發現 raw 裡有大量 Oracle 已不存在的 key（{metric}，門檻 {threshold}），超過大量刪除防護，已停止修復，沒有寫入任何刪除。詳情：{detail}。可能是來源表被清空、連到錯的來源或大量刪除；請先確認 Oracle 端，再依 runbook 跑 Full 重建。"
                ),
            ),
            (Self::KeyReconcileMassDelete, AlertLang::En) => (
                format!(
                    "[{}] Key Reconcile Mass-Delete Guard on {}",
                    self.code(),
                    table
                ),
                format!(
                    "Key reconcile of {table} (source {source}) found many raw keys that Oracle no longer has ({metric}, threshold {threshold}). The mass-delete guard stopped the repair; nothing was deleted. Details: {detail}. The source table may have been truncated, the wrong source configured, or a mass delete run; check Oracle first, then run a Full per runbook."
                ),
            ),
            (Self::ApprovalPending, AlertLang::ZhTw) => (
                format!(
                    "[{}] 待覆核申請 {}: {} ({})",
                    self.code(),
                    approval_id,
                    action,
                    table
                ),
                format!(
                    "申請單 {approval_id} 需要另一位覆核者審批：操作={action}、目標表={table}、申請人={actor}、原因={detail}。"
                ),
            ),
            (Self::ApprovalPending, AlertLang::En) => (
                format!(
                    "[{}] Approval Pending {}: {} ({})",
                    self.code(),
                    approval_id,
                    action,
                    table
                ),
                format!(
                    "Approval request {approval_id} requires second-person review: action={action}, table={table}, requester={actor}, reason={detail}."
                ),
            ),
        };

        let mut metadata = ctx.extra.clone();
        if let Some(s) = &ctx.source {
            metadata.insert("source".into(), s.clone());
        }
        if let Some(a) = &ctx.actor {
            metadata.insert("actor".into(), a.clone());
        }
        if let Some(act) = &ctx.action {
            metadata.insert("action".into(), act.clone());
        }
        if let Some(id) = ctx.approval_id {
            metadata.insert("approval_id".into(), id.to_string());
        }
        if let Some(m) = &ctx.metric_value {
            metadata.insert("metric_value".into(), m.clone());
        }
        if let Some(th) = &ctx.threshold {
            metadata.insert("threshold".into(), th.clone());
        }

        let dedup_key = if let Some(id) = ctx.approval_id {
            format!("{}:{table}:{id}", self.code())
        } else {
            format!("{}:{table}:{action}", self.code())
        };

        AlertEvent {
            code: self.code().to_string(),
            kind: Some(self),
            severity: self.default_severity(),
            subject,
            message,
            table: ctx.table.clone(),
            dedup_key,
            occurred_at: Utc::now(),
            metadata,
        }
    }
}

/// Structured parameters substituted into an [`AlertKind`] template.
#[derive(Debug, Clone, Default)]
pub struct AlertContext {
    pub table: Option<String>,
    pub source: Option<String>,
    pub actor: Option<String>,
    pub action: Option<String>,
    pub approval_id: Option<u64>,
    pub metric_value: Option<String>,
    pub threshold: Option<String>,
    pub detail: Option<String>,
    pub extra: BTreeMap<String, String>,
}

/// Rich alert payload delivered by `dse-ops` notifiers (extends `Notifier` with severity,
/// stable code, and deduplication key without modifying `dse-core::traits::Notifier`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AlertEvent {
    pub code: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub kind: Option<AlertKind>,
    pub severity: AlertSeverity,
    pub subject: String,
    pub message: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub table: Option<String>,
    pub dedup_key: String,
    pub occurred_at: DateTime<Utc>,
    #[serde(default)]
    pub metadata: BTreeMap<String, String>,
}

impl AlertEvent {
    /// Construct a custom alert event (used when bridging `dse_core::traits::Notifier::notify`).
    pub fn custom(
        code: impl Into<String>,
        severity: AlertSeverity,
        subject: impl Into<String>,
        message: impl Into<String>,
    ) -> Self {
        let code_s = code.into();
        let subj = subject.into();
        let msg = message.into();
        let dedup_key = format!("{code_s}:{subj}:{msg}");
        Self {
            code: code_s,
            kind: None,
            severity,
            subject: subj,
            message: msg,
            table: None,
            dedup_key,
            occurred_at: Utc::now(),
            metadata: BTreeMap::new(),
        }
    }

    /// Construct a diagnostic test alert for verifying a notification channel from the console/API.
    pub fn test_alert(lang: AlertLang, actor: &str, channel: &str) -> Self {
        let now = Utc::now();
        let (subject, message) = match lang {
            AlertLang::ZhTw => (
                format!("[DSE-TEST] 測試告警通道: {channel}"),
                format!(
                    "這是由 {actor} 從 DSE 主控台發送的測試告警，用於驗證通道 {channel} 的連線與簽章設定。"
                ),
            ),
            AlertLang::En => (
                format!("[DSE-TEST] Test Alert for Channel: {channel}"),
                format!(
                    "Diagnostic test alert triggered by {actor} from the DSE console to verify channel {channel}."
                ),
            ),
        };
        let mut metadata = BTreeMap::new();
        metadata.insert("actor".into(), actor.to_string());
        metadata.insert("channel".into(), channel.to_string());
        metadata.insert("test".into(), "true".into());
        Self {
            code: "DSE-TEST".into(),
            kind: None,
            severity: AlertSeverity::Info,
            subject,
            message,
            table: None,
            // Unique per invocation so operator test clicks are never deduplicated away.
            dedup_key: format!(
                "DSE-TEST:{channel}:{}",
                now.timestamp_nanos_opt().unwrap_or(0)
            ),
            occurred_at: now,
            metadata,
        }
    }
}

/// Static catalogue summary row exposed by the server console and JSON API.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AlertCatalogueEntry {
    pub code: String,
    pub kind: AlertKind,
    pub default_severity: AlertSeverity,
    pub title_zh_tw: String,
    pub title_en: String,
    pub sample_zh_tw: String,
    pub sample_en: String,
}

/// Return all 10 catalogue entries with localized titles and example messages.
pub fn catalogue_entries() -> Vec<AlertCatalogueEntry> {
    let sample_ctx = AlertContext {
        table: Some("mfg__mfg_lot_hist".into()),
        source: Some("ora_mfga".into()),
        actor: Some("oper1".into()),
        action: Some("DataInit".into()),
        approval_id: Some(42),
        metric_value: Some("360s".into()),
        threshold: Some("180s".into()),
        detail: Some("sample".into()),
        extra: BTreeMap::new(),
    };
    AlertKind::ALL
        .into_iter()
        .map(|kind| {
            let zh = kind.render(AlertLang::ZhTw, &sample_ctx);
            let en = kind.render(AlertLang::En, &sample_ctx);
            AlertCatalogueEntry {
                code: kind.code().to_string(),
                kind,
                default_severity: kind.default_severity(),
                title_zh_tw: kind.title(AlertLang::ZhTw).to_string(),
                title_en: kind.title(AlertLang::En).to_string(),
                sample_zh_tw: zh.message,
                sample_en: en.message,
            }
        })
        .collect()
}

/// Prometheus metrics dse exports today (dse-server `/metrics` and dse-worker `/metrics`,
/// including the `dse_stage_seconds` histogram from `dse_engine::timing`). Alert rules and
/// dashboards may only use these; anything else has to be added to the exporters first.
pub const EXPORTED_METRICS: &[&str] = &[
    // dse-server
    "dse_http_requests_total",
    "dse_http_login_failures_total",
    "dse_approvals_emergency_total",
    "dse_audit_entries_total",
    "dse_audit_append_failures_total",
    "dse_work_queue_depth",
    "dse_work_queue_backlog",
    "dse_table_queue_depth",
    "dse_table_lag_seconds",
    "dse_table_holes",
    "dse_table_suspect_holes",
    "dse_table_dst_fallback_risk_accepted",
    "dse_table_tied_order_risk_accepted",
    // dse-worker
    "dse_worker_leases_held",
    "dse_worker_jobs_running",
    "dse_worker_heartbeat_age_seconds",
    "dse_worker_splits_total",
    "dse_worker_work_items_failed_total",
    "dse_worker_lease_lost_total",
    "dse_worker_shutdown_timeout_total",
    "dse_batch_size_current",
    "dse_oracle_splits_total",
    "dse_oracle_empty_splits_total",
    "dse_oracle_rows_total",
    "dse_oracle_max_checks_total",
    "dse_oracle_max_unchanged_total",
    "dse_source_up",
    "dse_schedule_overlap_total",
    "dse_cluster_slot_limit",
    "dse_table_late_commit_risk_accepted",
    "dse_job_duration_seconds",
    "dse_job_last_success_timestamp",
    "dse_stage_seconds",
    // dse-engine ops_metrics (rendered by the worker with the stage histograms)
    "dse_write_guard_lost_total",
    "dse_stale_token_total",
    "dse_switch_hole_open_seconds",
    "dse_switch_hole_close_failures_total",
    "dse_dq_status",
    "dse_cdc_time_lag_seconds",
    "dse_cdc_time_unsettled_buckets",
    "dse_cdc_time_paused",
    "dse_cdc_time_seq_ties_total",
    "dse_aimd_backoff_total",
    "dse_gss_subdivisions_total",
    "dse_gss_steps_total",
    "dse_gss_pieces_in_flight",
    "dse_oom_paused",
    "dse_key_reconcile_keys_checked_total",
    "dse_key_reconcile_candidates_total",
    "dse_key_reconcile_deleted_total",
    "dse_key_reconcile_guard_trips_total",
    "dse_cdc_time_dst_ambiguous_total",
    "dse_reconcile_recheck_capped_total",
    "dse_reconcile_watermark_guard_trips_total",
    "dse_shadow_count_shortfall_rows",
    // dse-coord-k8s through dse-engine ops_metrics (k8s and s3 coordination modes)
    "dse_leader",
    "dse_leader_term",
    "dse_leader_snapshot_loading",
];

/// One Prometheus alert shipped in the Helm chart (`deploy/helm/dse/templates/prometheusrule.yaml`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PrometheusAlert {
    /// The `alert:` name in the PrometheusRule.
    pub name: &'static str,
    /// The engine notification it corresponds to, if any (its `dse_code` label).
    pub kind: Option<AlertKind>,
    pub severity: AlertSeverity,
    /// Exported metrics the expression reads (all in [`EXPORTED_METRICS`]).
    pub metrics: &'static [&'static str],
}

/// Alerts evaluated by Prometheus on the exported metrics, complementing the notifications the
/// engine sends itself ([`AlertKind`]). Kept in sync with the chart by a unit test.
pub const PROMETHEUS_ALERTS: &[PrometheusAlert] = &[
    PrometheusAlert {
        name: "DseKeyReconcileMassDeleteGuard",
        kind: Some(AlertKind::KeyReconcileMassDelete),
        severity: AlertSeverity::Critical,
        metrics: &["dse_key_reconcile_guard_trips_total"],
    },
    PrometheusAlert {
        name: "DseReconcileWatermarkGuardTripped",
        kind: None,
        severity: AlertSeverity::Critical,
        metrics: &["dse_reconcile_watermark_guard_trips_total"],
    },
    PrometheusAlert {
        name: "DseReconcileRecheckCapped",
        kind: None,
        severity: AlertSeverity::Warning,
        metrics: &["dse_reconcile_recheck_capped_total"],
    },
    PrometheusAlert {
        name: "DseTableLagHigh",
        kind: Some(AlertKind::LagOverThreshold),
        severity: AlertSeverity::Warning,
        metrics: &["dse_table_lag_seconds"],
    },
    PrometheusAlert {
        name: "DseTableStuck",
        kind: Some(AlertKind::LagOverThreshold),
        severity: AlertSeverity::Critical,
        metrics: &["dse_table_lag_seconds"],
    },
    PrometheusAlert {
        name: "DseSuspectHoles",
        kind: Some(AlertKind::SuspectHole),
        severity: AlertSeverity::Warning,
        metrics: &["dse_table_suspect_holes"],
    },
    PrometheusAlert {
        name: "DseTableHolesHigh",
        kind: None,
        severity: AlertSeverity::Warning,
        metrics: &["dse_table_holes"],
    },
    PrometheusAlert {
        name: "DseTimeCaptureUnsettledBuckets",
        kind: None,
        severity: AlertSeverity::Warning,
        metrics: &["dse_cdc_time_unsettled_buckets"],
    },
    PrometheusAlert {
        name: "DseTimeCapturePaused",
        kind: Some(AlertKind::TimeCaptureRowsDeleted),
        severity: AlertSeverity::Critical,
        metrics: &["dse_cdc_time_paused"],
    },
    PrometheusAlert {
        name: "DseSplitFailures",
        kind: Some(AlertKind::AimdFloorPause),
        severity: AlertSeverity::Warning,
        metrics: &["dse_worker_splits_total"],
    },
    PrometheusAlert {
        name: "DseEnumeratorLeaseLost",
        kind: Some(AlertKind::LeaseLost),
        severity: AlertSeverity::Warning,
        metrics: &["dse_worker_lease_lost_total"],
    },
    PrometheusAlert {
        name: "DseWorkerHeartbeatStale",
        kind: Some(AlertKind::LeaseLost),
        severity: AlertSeverity::Critical,
        metrics: &["dse_worker_heartbeat_age_seconds"],
    },
    PrometheusAlert {
        name: "DseWorkerMissing",
        kind: None,
        severity: AlertSeverity::Critical,
        metrics: &["dse_worker_heartbeat_age_seconds"],
    },
    PrometheusAlert {
        name: "DseServerMetricsAbsent",
        kind: None,
        severity: AlertSeverity::Critical,
        metrics: &["dse_work_queue_backlog"],
    },
    PrometheusAlert {
        name: "DseSwitchHoleNotClosed",
        kind: None,
        severity: AlertSeverity::Warning,
        metrics: &["dse_switch_hole_open_seconds"],
    },
    PrometheusAlert {
        name: "DseWriteGuardLost",
        kind: Some(AlertKind::WriteGateDrainTimeout),
        severity: AlertSeverity::Warning,
        metrics: &["dse_write_guard_lost_total", "dse_stale_token_total"],
    },
    PrometheusAlert {
        name: "DseLeaderSnapshotLoading",
        kind: None,
        severity: AlertSeverity::Critical,
        metrics: &["dse_leader_snapshot_loading"],
    },
    PrometheusAlert {
        name: "DseLeaderMissing",
        kind: Some(AlertKind::LeaseLost),
        severity: AlertSeverity::Critical,
        metrics: &["dse_leader"],
    },
    PrometheusAlert {
        name: "DseDqDiff",
        kind: Some(AlertKind::DqDiff),
        severity: AlertSeverity::Critical,
        metrics: &["dse_dq_status"],
    },
    PrometheusAlert {
        name: "DseDqInconclusive",
        kind: Some(AlertKind::DqInconclusive),
        severity: AlertSeverity::Warning,
        metrics: &["dse_dq_status"],
    },
    PrometheusAlert {
        name: "DseOraclePermitWaitHigh",
        kind: None,
        severity: AlertSeverity::Warning,
        metrics: &["dse_stage_seconds"],
    },
    PrometheusAlert {
        name: "DseDorisWaitVisibleHigh",
        kind: Some(AlertKind::AimdFloorPause),
        severity: AlertSeverity::Warning,
        metrics: &["dse_stage_seconds"],
    },
];

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeSet;

    #[test]
    fn catalogue_has_unique_stable_codes_and_bilingual_templates() {
        let mut codes = BTreeSet::new();
        let ctx = AlertContext {
            table: Some("lot_hist".into()),
            source: Some("ora_mfga".into()),
            actor: Some("oper1".into()),
            action: Some("SwitchSource".into()),
            approval_id: Some(7),
            metric_value: Some("400s".into()),
            threshold: Some("120s".into()),
            detail: Some("mismatch=3".into()),
            extra: BTreeMap::new(),
        };

        for kind in AlertKind::ALL {
            assert!(
                codes.insert(kind.code()),
                "duplicate alert code {}",
                kind.code()
            );
            assert_eq!(AlertKind::from_code(kind.code()), Some(kind));

            let zh = kind.render(AlertLang::ZhTw, &ctx);
            let en = kind.render(AlertLang::En, &ctx);
            assert_eq!(zh.code, kind.code());
            assert_eq!(en.code, kind.code());
            assert_eq!(zh.severity, kind.default_severity());
            assert!(zh.subject.contains(kind.code()));
            assert!(en.subject.contains(kind.code()));
            assert!(!zh.message.is_empty());
            assert!(!en.message.is_empty());
            assert_ne!(zh.subject, en.subject);
        }
        assert_eq!(codes.len(), 17);
    }

    #[test]
    fn severity_ordering_and_parsing() {
        assert!(AlertSeverity::Info < AlertSeverity::Warning);
        assert!(AlertSeverity::Warning < AlertSeverity::Critical);
        assert_eq!(AlertSeverity::parse("info").unwrap(), AlertSeverity::Info);
        assert_eq!(
            AlertSeverity::parse("WARN").unwrap(),
            AlertSeverity::Warning
        );
        assert_eq!(
            AlertSeverity::parse("critical").unwrap(),
            AlertSeverity::Critical
        );
        assert!(AlertSeverity::parse("unknown").is_err());
    }

    const RULE_TEMPLATE: &str =
        include_str!("../../../deploy/helm/dse/templates/prometheusrule.yaml");
    const STANDALONE_RULES: &str = include_str!("../../../deploy/monitoring/prometheus-rules.yaml");
    const STANDALONE_K8S_RULES: &str =
        include_str!("../../../deploy/monitoring/prometheus-rules-k8s.yaml");

    /// `(alert name, rule body up to the next alert)` pairs from a Prometheus rule YAML.
    fn parse_rules(src: &str) -> Vec<(String, String)> {
        let mut out: Vec<(String, String)> = Vec::new();
        for line in src.lines() {
            if let Some(name) = line.trim().strip_prefix("- alert: ") {
                out.push((name.trim().to_string(), String::new()));
            } else if let Some((_, body)) = out.last_mut() {
                body.push_str(line);
                body.push('\n');
            }
        }
        out
    }

    fn template_rules() -> Vec<(String, String)> {
        parse_rules(RULE_TEMPLATE)
    }

    #[test]
    fn prometheus_alerts_match_the_helm_rule_template() {
        let rules = template_rules();
        let in_chart: BTreeSet<&str> = rules.iter().map(|(n, _)| n.as_str()).collect();
        let listed: BTreeSet<&str> = PROMETHEUS_ALERTS.iter().map(|a| a.name).collect();
        assert_eq!(
            listed.len(),
            PROMETHEUS_ALERTS.len(),
            "duplicate alert names"
        );
        assert_eq!(in_chart, listed);
        for a in PROMETHEUS_ALERTS {
            let body = &rules.iter().find(|(n, _)| n == a.name).unwrap().1;
            assert!(
                body.contains(&format!("severity: {}", a.severity.as_str())),
                "{}: severity differs from the chart",
                a.name
            );
            match a.kind {
                Some(k) => assert!(
                    body.contains(&format!("dse_code: {}", k.code())),
                    "{}: missing dse_code {}",
                    a.name,
                    k.code()
                ),
                None => assert!(
                    !body.contains("dse_code:"),
                    "{}: unexpected dse_code",
                    a.name
                ),
            }
            for m in a.metrics {
                assert!(
                    EXPORTED_METRICS.contains(m),
                    "{}: {m} is not exported",
                    a.name
                );
                assert!(body.contains(m), "{}: expression does not read {m}", a.name);
            }
        }
    }

    #[test]
    fn rule_template_reads_only_exported_metrics() {
        for (source, rules) in [
            ("helm", template_rules()),
            ("standalone", parse_rules(STANDALONE_RULES)),
            ("standalone-k8s", parse_rules(STANDALONE_K8S_RULES)),
        ] {
            for (name, body) in rules {
                let expr = body
                    .lines()
                    .find_map(|l| l.trim().strip_prefix("expr: "))
                    .unwrap_or_else(|| panic!("{source}/{name}: no expr"));
                let mut rest = expr;
                while let Some(i) = rest.find("dse_") {
                    let tail = &rest[i..];
                    let end = tail
                        .find(|c: char| !(c.is_ascii_alphanumeric() || c == '_'))
                        .unwrap_or(tail.len());
                    let metric = &tail[..end];
                    let base = metric.strip_suffix("_bucket").unwrap_or(metric);
                    assert!(
                        EXPORTED_METRICS.contains(&base),
                        "{source}/{name}: {metric} is not an exported metric"
                    );
                    rest = &tail[end..];
                }
            }
        }
    }

    #[test]
    fn standalone_leader_rule_is_k8s_only() {
        let general: Vec<String> = parse_rules(STANDALONE_RULES)
            .into_iter()
            .map(|(n, _)| n)
            .collect();
        assert!(!general.iter().any(|n| n == "DseLeaderMissing"));
        let k8s: Vec<String> = parse_rules(STANDALONE_K8S_RULES)
            .into_iter()
            .map(|(n, _)| n)
            .collect();
        assert_eq!(k8s, ["DseLeaderMissing"]);
    }

    #[test]
    fn shared_standalone_and_helm_alerts_agree_on_dse_code_and_severity() {
        let mut standalone: BTreeMap<String, String> = parse_rules(STANDALONE_RULES)
            .into_iter()
            .chain(parse_rules(STANDALONE_K8S_RULES))
            .collect();
        for a in PROMETHEUS_ALERTS {
            let body = standalone
                .remove(a.name)
                .unwrap_or_else(|| panic!("standalone rules missing Helm alert {}", a.name));
            assert!(
                body.contains(&format!("severity: {}", a.severity.as_str())),
                "standalone/{}: severity differs from PROMETHEUS_ALERTS",
                a.name
            );
            match a.kind {
                Some(k) => assert!(
                    body.contains(&format!("dse_code: {}", k.code())),
                    "standalone/{}: missing dse_code {}",
                    a.name,
                    k.code()
                ),
                None => assert!(
                    !body.contains("dse_code:"),
                    "standalone/{}: unexpected dse_code",
                    a.name
                ),
            }
        }
    }
}
