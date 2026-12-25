//! Self-service table sync request workflow (申請頁).
//!
//! Any authenticated user (including `viewer`) can submit a [`TableRequest`] asking for an
//! Oracle table to be synced. Requests are stored in `ConfigStore` under
//! [`dse_core::traits::TABLE_REQUEST_KEY_PREFIX`] so writes never bump `config_version`.
//! Operators review requests, optionally run a bounded, cached, rate-limited Oracle preflight
//! check, and either reject or convert the request through the existing table create path.

use crate::audit::{AuditEntry, AuditStore};
use crate::models::{ConfigRepo, SourceConfig};
use async_trait::async_trait;
use chrono::{DateTime, Duration as ChronoDuration, Utc};
use chrono_tz::Tz;
use dse_core::console::{Role, canonical_principal};
use dse_core::traits::{ConfigStore, SecretProvider, TABLE_REQUEST_KEY_PREFIX};
use dse_core::{Error, Result};
use dse_source_oracle::config::validate_ident;
use dse_source_oracle::{OracleConfig, OracleConnector, TablePreflightReport, run_table_preflight};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::collections::{HashMap, VecDeque};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::Mutex;

/// Maximum open (`submitted` or `approved`) requests across the whole system.
pub const MAX_OPEN_REQUESTS_TOTAL: usize = 500;
/// Maximum open (`submitted` or `approved`) requests per requester principal.
pub const MAX_OPEN_REQUESTS_PER_REQUESTER: usize = 20;
/// Maximum character length for the required business reason.
pub const MAX_BUSINESS_REASON_CHARS: usize = 1000;
/// Maximum character length for desired freshness.
pub const MAX_FRESHNESS_CHARS: usize = 120;
/// Maximum character length for contact info.
pub const MAX_CONTACT_CHARS: usize = 200;
/// Maximum character length for operator review note.
pub const MAX_REVIEW_NOTE_CHARS: usize = 1000;
/// Per-request preflight cache TTL (10 minutes).
pub const PREFLIGHT_CACHE_TTL_SECS: i64 = 600;
/// Maximum Oracle preflight calls per operator within the rate-limit window.
pub const PREFLIGHT_RATE_LIMIT_MAX: usize = 10;
/// Rate-limit window for preflight calls (60 seconds).
pub const PREFLIGHT_RATE_LIMIT_WINDOW_SECS: u64 = 60;

const REQUEST_INDEX_KEY: &str = "table-request:index";
const CAS_MAX_RETRIES: usize = 16;

fn request_item_key(id: u64) -> String {
    format!("{TABLE_REQUEST_KEY_PREFIX}item:{id}")
}

/// Lifecycle state of a self-service table sync request.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TableRequestStatus {
    Submitted,
    Approved,
    Rejected,
    Withdrawn,
    Created,
}

impl TableRequestStatus {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Submitted => "submitted",
            Self::Approved => "approved",
            Self::Rejected => "rejected",
            Self::Withdrawn => "withdrawn",
            Self::Created => "created",
        }
    }

    pub fn parse(s: &str) -> Result<Self> {
        match s.trim().to_ascii_lowercase().as_str() {
            "submitted" => Ok(Self::Submitted),
            "approved" => Ok(Self::Approved),
            "rejected" => Ok(Self::Rejected),
            "withdrawn" => Ok(Self::Withdrawn),
            "created" => Ok(Self::Created),
            other => Err(Error::InvalidInput(format!(
                "unknown table request status '{other}'"
            ))),
        }
    }

    /// True while the request is still open and counts toward the open-request bounds.
    pub const fn is_open(self) -> bool {
        matches!(self, Self::Submitted | Self::Approved)
    }

    /// Allowed state machine transitions.
    pub const fn can_transition_to(self, next: Self) -> bool {
        matches!(
            (self, next),
            (
                Self::Submitted,
                Self::Withdrawn | Self::Rejected | Self::Approved | Self::Created
            ) | (Self::Approved, Self::Created | Self::Rejected)
        )
    }
}

/// Sync mode hint chosen by the requester.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DesiredSyncMode {
    Cdc,
    BatchIncr,
    Full,
    NotSure,
}

impl DesiredSyncMode {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Cdc => "cdc",
            Self::BatchIncr => "batch_incr",
            Self::Full => "full",
            Self::NotSure => "not_sure",
        }
    }

    pub fn parse(s: &str) -> Result<Self> {
        match s.trim().to_ascii_lowercase().as_str() {
            "cdc" => Ok(Self::Cdc),
            "batch_incr" => Ok(Self::BatchIncr),
            "full" | "batch_full" => Ok(Self::Full),
            "not_sure" | "not sure" | "" => Ok(Self::NotSure),
            other => Err(Error::InvalidInput(format!(
                "unsupported desired mode '{other}' (expected cdc, batch_incr, full, or not_sure)"
            ))),
        }
    }

    /// Default `SyncTableConfig.mode` pre-filled when an operator converts the request.
    pub const fn suggested_table_mode(self) -> &'static str {
        match self {
            Self::Cdc | Self::NotSure => "cdc",
            Self::BatchIncr => "batch_incr",
            Self::Full => "batch_full",
        }
    }
}

/// Persisted self-service table sync request record.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TableRequest {
    pub id: u64,
    pub requester: String,
    pub created_at: DateTime<Utc>,
    pub status: TableRequestStatus,
    pub source: String,
    pub oracle_owner: String,
    pub oracle_table: String,
    pub desired_mode: DesiredSyncMode,
    pub desired_freshness: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target_doris_db: Option<String>,
    pub business_reason: String,
    #[serde(default)]
    pub contact: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reviewer: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub review_note: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reviewed_at: Option<DateTime<Utc>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resulting_table: Option<String>,
}

impl TableRequest {
    /// Formatted `OWNER.TABLE` reference for table creation pre-fill.
    pub fn qualified_src_table(&self) -> String {
        format!("{}.{}", self.oracle_owner, self.oracle_table)
    }

    /// Suggested default DSE sync table name (`owner_table`, lowercased).
    pub fn suggested_table_name(&self) -> String {
        let raw = format!(
            "{}_{}",
            self.oracle_owner.to_ascii_lowercase(),
            self.oracle_table.to_ascii_lowercase()
        );
        raw.chars()
            .map(|c| {
                if c.is_ascii_alphanumeric() || c == '_' {
                    c
                } else {
                    '_'
                }
            })
            .take(64)
            .collect()
    }

    /// True if `actor` is the requester (canonical principal comparison).
    pub fn is_owned_by(&self, actor: &str) -> bool {
        canonical_principal(&self.requester) == canonical_principal(actor)
    }
}

/// Input payload for submitting a new table sync request.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NewTableRequest {
    pub source: String,
    pub oracle_owner: String,
    pub oracle_table: String,
    #[serde(default = "default_desired_mode_str")]
    pub desired_mode: String,
    #[serde(default)]
    pub desired_freshness: String,
    #[serde(default)]
    pub target_doris_db: Option<String>,
    pub business_reason: String,
    #[serde(default)]
    pub contact: String,
}

fn default_desired_mode_str() -> String {
    "not_sure".to_string()
}

/// Filter options for listing table requests.
#[derive(Debug, Clone, Default)]
pub struct TableRequestFilter {
    pub status: Option<TableRequestStatus>,
    pub source: Option<String>,
    pub requester: Option<String>,
    pub mine_only: bool,
}

/// Result returned by a preflight check (including whether it was served from cache).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PreflightResult {
    pub report: TablePreflightReport,
    pub cached: bool,
    pub cached_until: DateTime<Utc>,
}

/// Index persisted under `table-request:index` (does not bump `config_version`).
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
struct RequestIndex {
    next_id: u64,
    ids: Vec<u64>,
}

/// Validate a Doris database name hint (optional).
pub fn validate_doris_db_ident(raw: &str) -> Result<String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err(Error::InvalidInput(
            "target_doris_db cannot be blank".into(),
        ));
    }
    if trimmed.len() > 128 {
        return Err(Error::InvalidInput(
            "target_doris_db must be at most 128 characters".into(),
        ));
    }
    let mut chars = trimmed.chars();
    let first = chars.next().unwrap_or(' ');
    if !(first.is_ascii_alphabetic() || first == '_')
        || !chars.all(|c| c.is_ascii_alphanumeric() || c == '_')
    {
        return Err(Error::InvalidInput(format!(
            "invalid target_doris_db identifier '{trimmed}'"
        )));
    }
    Ok(trimmed.to_string())
}

/// Validate and normalize an optional review note.
pub fn validate_review_note(note: Option<&str>) -> Result<Option<String>> {
    let Some(raw) = note else {
        return Ok(None);
    };
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Ok(None);
    }
    if trimmed.chars().count() > MAX_REVIEW_NOTE_CHARS {
        return Err(Error::InvalidInput(format!(
            "review_note exceeds maximum length of {MAX_REVIEW_NOTE_CHARS} characters"
        )));
    }
    Ok(Some(trimmed.to_string()))
}

/// Pluggable Oracle preflight executor so unit tests can mock Oracle calls cleanly.
#[async_trait]
pub trait TablePreflightRunner: Send + Sync {
    async fn run_preflight(
        &self,
        source: &SourceConfig,
        owner: &str,
        table: &str,
    ) -> Result<TablePreflightReport>;
}

/// Production [`TablePreflightRunner`] connecting to Oracle via `SecretProvider` + `OracleConnector`
/// and running the fixed-shape bind-only [`run_table_preflight`] queries.
pub struct OraclePreflightRunner {
    secrets: Arc<dyn SecretProvider>,
}

impl OraclePreflightRunner {
    pub fn new(secrets: Arc<dyn SecretProvider>) -> Self {
        Self { secrets }
    }
}

#[async_trait]
impl TablePreflightRunner for OraclePreflightRunner {
    async fn run_preflight(
        &self,
        source: &SourceConfig,
        owner: &str,
        table: &str,
    ) -> Result<TablePreflightReport> {
        let tz: Tz = source.timezone.parse().unwrap_or(chrono_tz::Asia::Taipei);
        let oracle_cfg = OracleConfig {
            source_name: source.name.clone(),
            dsn: source.dsn.clone(),
            username: source.username.clone(),
            secret_ref: source.secret_ref.clone(),
            timezone: source.timezone.clone(),
            fetch_array_size: 100,
            prefetch_rows: 100,
            batch_size: 200,
            stmt_cache_size: 16,
        };
        let connector = OracleConnector::new(oracle_cfg, Arc::clone(&self.secrets))?;
        let session = connector.connect().await?;
        let owner_s = owner.to_string();
        let table_s = table.to_string();
        tokio::task::spawn_blocking(move || {
            let conn = session.conn();
            run_table_preflight(&conn, &owner_s, &table_s, tz)
        })
        .await
        .map_err(|e| Error::Backend(format!("preflight worker join failed: {e}")))?
    }
}

#[derive(Debug, Clone)]
struct CachedPreflight {
    report: TablePreflightReport,
    cached_at: DateTime<Utc>,
}

/// Service managing self-service table sync requests, bounds, audit, preflight cache, and rate limits.
#[derive(Clone)]
pub struct TableRequestService {
    store: Arc<dyn ConfigStore>,
    config_repo: ConfigRepo,
    audit: Arc<dyn AuditStore>,
    preflight_runner: Arc<dyn TablePreflightRunner>,
    preflight_cache: Arc<Mutex<HashMap<u64, CachedPreflight>>>,
    preflight_limiter: Arc<Mutex<HashMap<String, VecDeque<Instant>>>>,
    max_open_total: usize,
    max_open_per_requester: usize,
    preflight_cache_ttl: ChronoDuration,
    preflight_rate_limit_max: usize,
    preflight_rate_limit_window: Duration,
}

impl TableRequestService {
    pub fn new(
        store: Arc<dyn ConfigStore>,
        config_repo: ConfigRepo,
        audit: Arc<dyn AuditStore>,
        preflight_runner: Arc<dyn TablePreflightRunner>,
    ) -> Self {
        Self {
            store,
            config_repo,
            audit,
            preflight_runner,
            preflight_cache: Arc::new(Mutex::new(HashMap::new())),
            preflight_limiter: Arc::new(Mutex::new(HashMap::new())),
            max_open_total: MAX_OPEN_REQUESTS_TOTAL,
            max_open_per_requester: MAX_OPEN_REQUESTS_PER_REQUESTER,
            preflight_cache_ttl: ChronoDuration::seconds(PREFLIGHT_CACHE_TTL_SECS),
            preflight_rate_limit_max: PREFLIGHT_RATE_LIMIT_MAX,
            preflight_rate_limit_window: Duration::from_secs(PREFLIGHT_RATE_LIMIT_WINDOW_SECS),
        }
    }

    pub fn with_bounds(mut self, max_open_total: usize, max_open_per_requester: usize) -> Self {
        self.max_open_total = max_open_total;
        self.max_open_per_requester = max_open_per_requester;
        self
    }

    pub fn with_preflight_limits(
        mut self,
        cache_ttl: ChronoDuration,
        rate_limit_max: usize,
        rate_limit_window: Duration,
    ) -> Self {
        self.preflight_cache_ttl = cache_ttl;
        self.preflight_rate_limit_max = rate_limit_max;
        self.preflight_rate_limit_window = rate_limit_window;
        self
    }

    pub fn with_preflight_runner(mut self, runner: Arc<dyn TablePreflightRunner>) -> Self {
        self.preflight_runner = runner;
        self
    }

    async fn read_index(&self) -> Result<(Option<u64>, RequestIndex)> {
        match self.store.get(REQUEST_INDEX_KEY).await? {
            Some(entry) => {
                let idx: RequestIndex = serde_json::from_value(entry.value)
                    .map_err(|e| Error::Backend(format!("corrupt request index: {e}")))?;
                Ok((Some(entry.version), idx))
            }
            None => Ok((None, RequestIndex::default())),
        }
    }

    async fn load_all_raw(&self) -> Result<Vec<TableRequest>> {
        let (_, idx) = self.read_index().await?;
        if idx.ids.is_empty() {
            return Ok(Vec::new());
        }
        let keys: Vec<String> = idx.ids.iter().map(|id| request_item_key(*id)).collect();
        let entries = self.store.get_many(&keys).await?;
        let mut out = Vec::with_capacity(entries.len());
        for entry in entries.into_iter().flatten() {
            let req: TableRequest = serde_json::from_value(entry.value)
                .map_err(|e| Error::Backend(format!("corrupt table request record: {e}")))?;
            out.push(req);
        }
        // Newest first
        out.sort_by_key(|r| std::cmp::Reverse(r.id));
        Ok(out)
    }

    /// Fetch a request by ID without role filtering (callers must enforce visibility).
    pub async fn get(&self, id: u64) -> Result<Option<TableRequest>> {
        let Some(entry) = self.store.get(&request_item_key(id)).await? else {
            return Ok(None);
        };
        let req: TableRequest = serde_json::from_value(entry.value)
            .map_err(|e| Error::Backend(format!("corrupt table request {id}: {e}")))?;
        Ok(Some(req))
    }

    async fn get_versioned(&self, id: u64) -> Result<Option<(u64, TableRequest)>> {
        let Some(entry) = self.store.get(&request_item_key(id)).await? else {
            return Ok(None);
        };
        let req: TableRequest = serde_json::from_value(entry.value)
            .map_err(|e| Error::Backend(format!("corrupt table request {id}: {e}")))?;
        Ok(Some((entry.version, req)))
    }

    /// List requests visible to `(actor, role)` applying optional filters.
    /// Non-operators (`!role.can_operate()`) only ever see their own requests.
    pub async fn list(
        &self,
        actor: &str,
        role: Role,
        filter: &TableRequestFilter,
    ) -> Result<Vec<TableRequest>> {
        let all = self.load_all_raw().await?;
        let actor_canon = canonical_principal(actor);
        let restrict_to_self = !role.can_operate() || filter.mine_only;
        let filter_req_canon = filter
            .requester
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(canonical_principal);
        let filter_source = filter
            .source
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty());

        Ok(all
            .into_iter()
            .filter(|r| {
                if restrict_to_self && canonical_principal(&r.requester) != actor_canon {
                    return false;
                }
                if let Some(st) = filter.status
                    && r.status != st
                {
                    return false;
                }
                if let Some(src) = filter_source
                    && r.source != src
                {
                    return false;
                }
                if let Some(ref req_u) = filter_req_canon
                    && canonical_principal(&r.requester) != *req_u
                {
                    return false;
                }
                true
            })
            .collect())
    }

    /// Count open requests visible to operators (for navigation badge).
    pub async fn open_count(&self) -> Result<usize> {
        let all = self.load_all_raw().await?;
        Ok(all.iter().filter(|r| r.status.is_open()).count())
    }

    /// Submit a new table sync request. Allowed for any authenticated role (including `viewer`).
    pub async fn submit(
        &self,
        actor: &str,
        role: Role,
        input: NewTableRequest,
    ) -> Result<TableRequest> {
        let source = input.source.trim().to_string();
        if source.is_empty() {
            return Err(Error::InvalidInput("source is required".into()));
        }
        if self.config_repo.get_source(&source).await?.is_none() {
            return Err(Error::InvalidInput(format!(
                "source '{source}' is not configured"
            )));
        }

        let oracle_owner = validate_ident(&input.oracle_owner)
            .map_err(|e| Error::InvalidInput(format!("invalid Oracle owner: {e}")))?;
        let oracle_table = validate_ident(&input.oracle_table)
            .map_err(|e| Error::InvalidInput(format!("invalid Oracle table: {e}")))?;
        let desired_mode = DesiredSyncMode::parse(&input.desired_mode)?;

        let desired_freshness = input.desired_freshness.trim().to_string();
        if desired_freshness.chars().count() > MAX_FRESHNESS_CHARS {
            return Err(Error::InvalidInput(format!(
                "desired_freshness exceeds maximum length of {MAX_FRESHNESS_CHARS} characters"
            )));
        }

        let target_doris_db = match input
            .target_doris_db
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            Some(db) => Some(validate_doris_db_ident(db)?),
            None => None,
        };

        let business_reason = input.business_reason.trim().to_string();
        if business_reason.is_empty() {
            return Err(Error::InvalidInput("business_reason is required".into()));
        }
        if business_reason.chars().count() > MAX_BUSINESS_REASON_CHARS {
            return Err(Error::InvalidInput(format!(
                "business_reason exceeds maximum length of {MAX_BUSINESS_REASON_CHARS} characters"
            )));
        }

        let contact = input.contact.trim().to_string();
        if contact.chars().count() > MAX_CONTACT_CHARS {
            return Err(Error::InvalidInput(format!(
                "contact exceeds maximum length of {MAX_CONTACT_CHARS} characters"
            )));
        }

        // Enforce open-request bounds.
        let existing = self.load_all_raw().await?;
        let actor_canon = canonical_principal(actor);
        let total_open = existing.iter().filter(|r| r.status.is_open()).count();
        if total_open >= self.max_open_total {
            return Err(Error::InvalidInput(format!(
                "open request limit reached ({total_open}/{}); wait for existing requests to be reviewed",
                self.max_open_total
            )));
        }
        let requester_open = existing
            .iter()
            .filter(|r| r.status.is_open() && canonical_principal(&r.requester) == actor_canon)
            .count();
        if requester_open >= self.max_open_per_requester {
            return Err(Error::InvalidInput(format!(
                "per-requester open request limit reached ({requester_open}/{}); withdraw or wait for existing requests",
                self.max_open_per_requester
            )));
        }

        // Allocate a new ID via CAS on the index (key starts with TABLE_REQUEST_KEY_PREFIX).
        let mut allocated_id = None;
        for _ in 0..CAS_MAX_RETRIES {
            let (ver, mut idx) = self.read_index().await?;
            let id = idx.next_id + 1;
            idx.next_id = id;
            idx.ids.push(id);
            match self
                .store
                .put(REQUEST_INDEX_KEY, ver, serde_json::to_value(&idx).unwrap())
                .await
            {
                Ok(_) => {
                    allocated_id = Some(id);
                    break;
                }
                Err(Error::Conflict) => continue,
                Err(e) => return Err(e),
            }
        }
        let id = allocated_id.ok_or(Error::Conflict)?;

        let record = TableRequest {
            id,
            requester: actor.to_string(),
            created_at: Utc::now(),
            status: TableRequestStatus::Submitted,
            source,
            oracle_owner,
            oracle_table,
            desired_mode,
            desired_freshness,
            target_doris_db,
            business_reason,
            contact,
            reviewer: None,
            review_note: None,
            reviewed_at: None,
            resulting_table: None,
        };

        self.store
            .put(
                &request_item_key(id),
                None,
                serde_json::to_value(&record).unwrap(),
            )
            .await?;

        self.write_audit(
            actor,
            role,
            "request.submit",
            &format!("table_request:{id}"),
            None,
            Some(serde_json::to_value(&record).unwrap_or(Value::Null)),
            "ok",
            Some(record.business_reason.clone()),
        )
        .await;

        Ok(record)
    }

    /// Requester withdraws their own request while it is still `submitted`.
    pub async fn withdraw(&self, id: u64, actor: &str, role: Role) -> Result<TableRequest> {
        let (ver, current) = self.get_versioned(id).await?.ok_or(Error::NotFound)?;
        if !current.is_owned_by(actor) {
            return Err(Error::InvalidInput(
                "only the requester may withdraw this request".into(),
            ));
        }
        if current.status != TableRequestStatus::Submitted {
            return Err(Error::Conflict);
        }
        if !current
            .status
            .can_transition_to(TableRequestStatus::Withdrawn)
        {
            return Err(Error::Conflict);
        }

        let mut updated = current.clone();
        updated.status = TableRequestStatus::Withdrawn;
        updated.reviewed_at = Some(Utc::now());

        self.store
            .put(
                &request_item_key(id),
                Some(ver),
                serde_json::to_value(&updated).unwrap(),
            )
            .await?;

        self.write_audit(
            actor,
            role,
            "request.withdraw",
            &format!("table_request:{id}"),
            Some(serde_json::to_value(&current).unwrap_or(Value::Null)),
            Some(serde_json::to_value(&updated).unwrap_or(Value::Null)),
            "ok",
            None,
        )
        .await;

        Ok(updated)
    }

    /// Operator or admin rejects an open request with an optional review note.
    pub async fn reject(
        &self,
        id: u64,
        actor: &str,
        role: Role,
        note: Option<&str>,
    ) -> Result<TableRequest> {
        if !role.can_operate() {
            return Err(Error::InvalidInput(
                "operator or admin role required to reject requests".into(),
            ));
        }
        let review_note = validate_review_note(note)?;
        let (ver, current) = self.get_versioned(id).await?.ok_or(Error::NotFound)?;
        if !current
            .status
            .can_transition_to(TableRequestStatus::Rejected)
        {
            return Err(Error::Conflict);
        }

        let mut updated = current.clone();
        updated.status = TableRequestStatus::Rejected;
        updated.reviewer = Some(actor.to_string());
        updated.review_note = review_note.clone();
        updated.reviewed_at = Some(Utc::now());

        self.store
            .put(
                &request_item_key(id),
                Some(ver),
                serde_json::to_value(&updated).unwrap(),
            )
            .await?;

        self.write_audit(
            actor,
            role,
            "request.reject",
            &format!("table_request:{id}"),
            Some(serde_json::to_value(&current).unwrap_or(Value::Null)),
            Some(serde_json::to_value(&updated).unwrap_or(Value::Null)),
            "ok",
            review_note,
        )
        .await;

        Ok(updated)
    }

    /// Operator or admin marks a `submitted` request as `approved` (refuses self-approval).
    pub async fn approve(
        &self,
        id: u64,
        actor: &str,
        role: Role,
        note: Option<&str>,
    ) -> Result<TableRequest> {
        if !role.can_operate() {
            return Err(Error::InvalidInput(
                "operator or admin role required to approve requests".into(),
            ));
        }
        let review_note = validate_review_note(note)?;
        let (ver, current) = self.get_versioned(id).await?.ok_or(Error::NotFound)?;
        if !current
            .status
            .can_transition_to(TableRequestStatus::Approved)
        {
            return Err(Error::Conflict);
        }
        if current.is_owned_by(actor) {
            return Err(Error::InvalidInput(
                "requester may not approve their own table request".into(),
            ));
        }

        let mut updated = current.clone();
        updated.status = TableRequestStatus::Approved;
        updated.reviewer = Some(actor.to_string());
        updated.review_note = review_note;
        updated.reviewed_at = Some(Utc::now());

        self.store
            .put(
                &request_item_key(id),
                Some(ver),
                serde_json::to_value(&updated).unwrap(),
            )
            .await?;

        Ok(updated)
    }

    /// Validate that `(actor, role)` may convert request `id` into a sync table before
    /// executing the table create path. Refuses non-operators, non-open requests, and self-approval.
    pub async fn validate_convertible(
        &self,
        id: u64,
        actor: &str,
        role: Role,
    ) -> Result<TableRequest> {
        if !role.can_operate() {
            return Err(Error::InvalidInput(
                "operator or admin role required to convert requests".into(),
            ));
        }
        let current = self.get(id).await?.ok_or(Error::NotFound)?;
        if !current
            .status
            .can_transition_to(TableRequestStatus::Created)
        {
            return Err(Error::Conflict);
        }
        if current.is_owned_by(actor) {
            return Err(Error::InvalidInput(
                "requester may not approve or convert their own table request".into(),
            ));
        }
        Ok(current)
    }

    /// Transition request `id` to `created` and link it to `resulting_table` after the table
    /// has been created through the standard table create path.
    pub async fn mark_created(
        &self,
        id: u64,
        actor: &str,
        role: Role,
        resulting_table: &str,
        note: Option<&str>,
    ) -> Result<TableRequest> {
        if !role.can_operate() {
            return Err(Error::InvalidInput(
                "operator or admin role required to convert requests".into(),
            ));
        }
        let review_note = validate_review_note(note)?;
        let (ver, current) = self.get_versioned(id).await?.ok_or(Error::NotFound)?;
        if !current
            .status
            .can_transition_to(TableRequestStatus::Created)
        {
            return Err(Error::Conflict);
        }
        if current.is_owned_by(actor) {
            return Err(Error::InvalidInput(
                "requester may not approve or convert their own table request".into(),
            ));
        }

        let mut updated = current.clone();
        updated.status = TableRequestStatus::Created;
        updated.reviewer = Some(actor.to_string());
        updated.review_note = review_note.clone();
        updated.reviewed_at = Some(Utc::now());
        updated.resulting_table = Some(resulting_table.to_string());

        self.store
            .put(
                &request_item_key(id),
                Some(ver),
                serde_json::to_value(&updated).unwrap(),
            )
            .await?;

        self.write_audit(
            actor,
            role,
            "request.convert",
            &format!("table_request:{id}"),
            Some(serde_json::to_value(&current).unwrap_or(Value::Null)),
            Some(json!({
                "request": updated,
                "resulting_table": resulting_table,
            })),
            "ok",
            review_note,
        )
        .await;

        Ok(updated)
    }

    /// Return a cached preflight report for request `id` if it has not expired.
    pub async fn cached_preflight(&self, id: u64) -> Option<PreflightResult> {
        let now = Utc::now();
        let cache = self.preflight_cache.lock().await;
        let entry = cache.get(&id)?;
        let expires = entry.cached_at + self.preflight_cache_ttl;
        if now < expires {
            Some(PreflightResult {
                report: entry.report.clone(),
                cached: true,
                cached_until: expires,
            })
        } else {
            None
        }
    }

    /// Operator-triggered optional Oracle preflight check (one round per click, cached 10 min
    /// per request, rate limited per operator).
    pub async fn run_preflight(&self, id: u64, actor: &str, role: Role) -> Result<PreflightResult> {
        if !role.can_operate() {
            return Err(Error::InvalidInput(
                "operator or admin role required to run preflight".into(),
            ));
        }
        let req = self.get(id).await?.ok_or(Error::NotFound)?;

        // 1. Check 10-minute per-request cache first (cache hits do not hit Oracle or rate limit).
        if let Some(hit) = self.cached_preflight(id).await {
            return Ok(hit);
        }

        // 2. Enforce per-operator rate limit.
        {
            let now_inst = Instant::now();
            let key = canonical_principal(actor);
            let mut limiter = self.preflight_limiter.lock().await;
            let q = limiter.entry(key).or_default();
            while q
                .front()
                .is_some_and(|t| now_inst.duration_since(*t) >= self.preflight_rate_limit_window)
            {
                q.pop_front();
            }
            if q.len() >= self.preflight_rate_limit_max {
                return Err(Error::Busy);
            }
            q.push_back(now_inst);
        }

        // 3. Look up configured source and run fixed-shape bind-only preflight queries.
        let source = self
            .config_repo
            .get_source(&req.source)
            .await?
            .ok_or_else(|| Error::InvalidInput(format!("source '{}' not found", req.source)))?
            .item;

        let report = self
            .preflight_runner
            .run_preflight(&source, &req.oracle_owner, &req.oracle_table)
            .await?;

        let now = Utc::now();
        let cached_until = now + self.preflight_cache_ttl;
        {
            let mut cache = self.preflight_cache.lock().await;
            cache.insert(
                id,
                CachedPreflight {
                    report: report.clone(),
                    cached_at: now,
                },
            );
        }

        Ok(PreflightResult {
            report,
            cached: false,
            cached_until,
        })
    }

    #[allow(clippy::too_many_arguments)]
    async fn write_audit(
        &self,
        actor: &str,
        role: Role,
        action: &str,
        target: &str,
        before: Option<Value>,
        after: Option<Value>,
        result: &str,
        reason: Option<String>,
    ) {
        let _ = self
            .audit
            .append(AuditEntry {
                id: 0,
                timestamp: Utc::now(),
                actor: actor.to_string(),
                role,
                action: action.to_string(),
                target: target.to_string(),
                before,
                after,
                result: result.to_string(),
                emergency: false,
                reason,
            })
            .await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::audit::InMemoryAuditStore;
    use dse_coord_local::Local as LocalConfigStore;
    use dse_source_oracle::LeadingIndexColumn;
    use std::sync::atomic::{AtomicUsize, Ordering};

    struct CountingPreflightRunner {
        calls: AtomicUsize,
    }

    impl CountingPreflightRunner {
        fn new() -> Self {
            Self {
                calls: AtomicUsize::new(0),
            }
        }

        fn calls(&self) -> usize {
            self.calls.load(Ordering::SeqCst)
        }
    }

    #[async_trait]
    impl TablePreflightRunner for CountingPreflightRunner {
        async fn run_preflight(
            &self,
            _source: &SourceConfig,
            owner: &str,
            table: &str,
        ) -> Result<TablePreflightReport> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            let col = LeadingIndexColumn {
                index_name: "IDX_UPDATED_AT".into(),
                column_name: "UPDATED_AT".into(),
                likely_watermark: true,
            };
            Ok(TablePreflightReport {
                owner: owner.to_ascii_uppercase(),
                table_name: table.to_ascii_uppercase(),
                exists: true,
                num_rows: Some(12345),
                last_analyzed: Some(Utc::now()),
                primary_key: vec!["ID".into()],
                unique_keys: vec![],
                leading_indexes: vec![col.clone()],
                watermark_index_candidates: vec![col],
                has_usable_watermark_index: true,
                checked_at: Utc::now(),
            })
        }
    }

    async fn setup() -> (
        TableRequestService,
        Arc<LocalConfigStore>,
        Arc<InMemoryAuditStore>,
        Arc<CountingPreflightRunner>,
    ) {
        let store = Arc::new(LocalConfigStore::new(Arc::new(
            dse_coord_local::SystemClock::default(),
        )));
        let repo = ConfigRepo::new(store.clone());
        repo.put_source(
            SourceConfig {
                name: "ora_mfga".into(),
                kind: "oracle".into(),
                source_group: None,
                dsn: "127.0.0.1:11521/FREEPDB1".into(),
                username: "DSE_READER".into(),
                secret_ref: "oracle/mfga".into(),
                timezone: "Asia/Taipei".into(),
                change_probe: true,
                enabled: true,
                default_owner: None,
                hole_suspect_after_secs: None,
            },
            None,
        )
        .await
        .unwrap();
        let audit = Arc::new(InMemoryAuditStore::new());
        let runner = Arc::new(CountingPreflightRunner::new());
        let svc = TableRequestService::new(store.clone(), repo, audit.clone(), runner.clone());
        (svc, store, audit, runner)
    }

    fn sample_input() -> NewTableRequest {
        NewTableRequest {
            source: "ora_mfga".into(),
            oracle_owner: "mfga".into(),
            oracle_table: "lot_hist".into(),
            desired_mode: "cdc".into(),
            desired_freshness: "< 5 min".into(),
            target_doris_db: Some("ods_mfg".into()),
            business_reason: "Need real-time yield dashboard".into(),
            contact: "alice@example.com".into(),
        }
    }

    #[tokio::test]
    async fn state_machine_transitions_and_self_approval_refused() {
        let (svc, store, audit, _) = setup().await;
        let ver_before = store.config_version().await.unwrap();

        let req = svc
            .submit("viewer1", Role::Viewer, sample_input())
            .await
            .unwrap();
        assert_eq!(req.status, TableRequestStatus::Submitted);
        assert_eq!(req.oracle_owner, "MFGA");
        assert_eq!(req.oracle_table, "LOT_HIST");
        assert_eq!(
            store.config_version().await.unwrap(),
            ver_before,
            "submit must not bump config_version"
        );

        // Non-owner cannot withdraw
        assert!(svc.withdraw(req.id, "other", Role::Viewer).await.is_err());

        // Self-approval / self-convert refused (case-insensitive canonical principal)
        let req2 = svc
            .submit("oper1", Role::Operator, sample_input())
            .await
            .unwrap();
        let err = svc
            .validate_convertible(req2.id, "OPER1", Role::Operator)
            .await
            .unwrap_err();
        assert!(err.to_string().contains("own table request"));
        assert!(
            svc.approve(req2.id, " oper1 ", Role::Operator, None)
                .await
                .is_err()
        );

        // Withdraw transitions submitted -> withdrawn; further transitions refused
        let w = svc.withdraw(req.id, "viewer1", Role::Viewer).await.unwrap();
        assert_eq!(w.status, TableRequestStatus::Withdrawn);
        assert!(matches!(
            svc.reject(req.id, "oper1", Role::Operator, Some("late"))
                .await,
            Err(Error::Conflict)
        ));
        assert!(matches!(
            svc.mark_created(req.id, "oper1", Role::Operator, "t1", None)
                .await,
            Err(Error::Conflict)
        ));

        // Reject transitions submitted -> rejected; cannot withdraw or convert afterwards
        let r = svc
            .reject(req2.id, "admin1", Role::Admin, Some("duplicate"))
            .await
            .unwrap();
        assert_eq!(r.status, TableRequestStatus::Rejected);
        assert_eq!(r.reviewer.as_deref(), Some("admin1"));
        assert!(matches!(
            svc.withdraw(req2.id, "oper1", Role::Operator).await,
            Err(Error::Conflict)
        ));

        // Convert transitions submitted -> created; terminal afterwards
        let req3 = svc
            .submit("viewer1", Role::Viewer, sample_input())
            .await
            .unwrap();
        let c = svc
            .mark_created(
                req3.id,
                "oper1",
                Role::Operator,
                "mfga_lot_hist",
                Some("ok"),
            )
            .await
            .unwrap();
        assert_eq!(c.status, TableRequestStatus::Created);
        assert_eq!(c.resulting_table.as_deref(), Some("mfga_lot_hist"));
        assert!(matches!(
            svc.reject(req3.id, "oper1", Role::Operator, None).await,
            Err(Error::Conflict)
        ));

        assert_eq!(
            store.config_version().await.unwrap(),
            ver_before,
            "all request transitions must leave config_version unchanged"
        );

        let entries = audit.list(20).await.unwrap();
        let actions: Vec<&str> = entries.iter().map(|e| e.action.as_str()).collect();
        assert!(actions.contains(&"request.submit"));
        assert!(actions.contains(&"request.withdraw"));
        assert!(actions.contains(&"request.reject"));
        assert!(actions.contains(&"request.convert"));
    }

    #[tokio::test]
    async fn open_request_bounds_are_enforced() {
        let (svc, _, _, _) = setup().await;
        let svc = svc.with_bounds(3, 2);

        let r1 = svc
            .submit("alice", Role::Viewer, sample_input())
            .await
            .unwrap();
        let _r2 = svc
            .submit("alice", Role::Viewer, sample_input())
            .await
            .unwrap();
        // 3rd open for alice refused (per-requester limit = 2)
        let err = svc
            .submit("ALICE", Role::Viewer, sample_input())
            .await
            .unwrap_err();
        assert!(err.to_string().contains("per-requester open request limit"));

        // bob can still submit 1 (total becomes 3)
        let _r3 = svc
            .submit("bob", Role::Viewer, sample_input())
            .await
            .unwrap();
        // carol refused (total limit = 3)
        let err = svc
            .submit("carol", Role::Viewer, sample_input())
            .await
            .unwrap_err();
        assert!(err.to_string().contains("open request limit reached"));

        // Withdrawing r1 frees a slot
        svc.withdraw(r1.id, "alice", Role::Viewer).await.unwrap();
        assert!(
            svc.submit("carol", Role::Viewer, sample_input())
                .await
                .is_ok()
        );
    }

    #[tokio::test]
    async fn input_validation_blocks_sql_injection_and_oversized_reason() {
        let (svc, _, _, _) = setup().await;

        for bad_ident in [
            "",
            "MFGA; DROP TABLE USERS",
            "MFGA' OR '1'='1",
            "MFGA.LOT",
            "123BAD",
            "A B",
            "\"QUOTED\"",
        ] {
            let mut inp = sample_input();
            inp.oracle_owner = bad_ident.into();
            assert!(
                svc.submit("viewer1", Role::Viewer, inp).await.is_err(),
                "owner '{bad_ident}' should be rejected"
            );

            let mut inp2 = sample_input();
            inp2.oracle_table = bad_ident.into();
            assert!(
                svc.submit("viewer1", Role::Viewer, inp2).await.is_err(),
                "table '{bad_ident}' should be rejected"
            );
        }

        let mut empty_reason = sample_input();
        empty_reason.business_reason = "   ".into();
        assert!(
            svc.submit("viewer1", Role::Viewer, empty_reason)
                .await
                .is_err()
        );

        let mut long_reason = sample_input();
        long_reason.business_reason = "x".repeat(MAX_BUSINESS_REASON_CHARS + 1);
        assert!(
            svc.submit("viewer1", Role::Viewer, long_reason)
                .await
                .is_err()
        );

        let mut bad_db = sample_input();
        bad_db.target_doris_db = Some("ods; drop database".into());
        assert!(svc.submit("viewer1", Role::Viewer, bad_db).await.is_err());

        let mut bad_src = sample_input();
        bad_src.source = "nonexistent_src".into();
        assert!(svc.submit("viewer1", Role::Viewer, bad_src).await.is_err());
    }

    #[tokio::test]
    async fn preflight_is_cached_and_rate_limited() {
        let (svc, _, _, runner) = setup().await;
        let svc =
            svc.with_preflight_limits(ChronoDuration::seconds(600), 2, Duration::from_secs(60));

        let r1 = svc
            .submit("viewer1", Role::Viewer, sample_input())
            .await
            .unwrap();
        let r2 = svc
            .submit("viewer1", Role::Viewer, sample_input())
            .await
            .unwrap();
        let r3 = svc
            .submit("viewer1", Role::Viewer, sample_input())
            .await
            .unwrap();

        // Viewer cannot run preflight
        assert!(
            svc.run_preflight(r1.id, "viewer1", Role::Viewer)
                .await
                .is_err()
        );

        // First call hits Oracle
        let p1 = svc
            .run_preflight(r1.id, "oper1", Role::Operator)
            .await
            .unwrap();
        assert!(!p1.cached);
        assert!(p1.report.exists);
        assert!(p1.report.has_usable_watermark_index);
        assert_eq!(runner.calls(), 1);

        // Second call on same request hits cache (does not increment calls or consume rate limit)
        let p1_again = svc
            .run_preflight(r1.id, "oper1", Role::Operator)
            .await
            .unwrap();
        assert!(p1_again.cached);
        assert_eq!(runner.calls(), 1);

        // Second distinct request consumes 2nd rate-limit token
        let p2 = svc
            .run_preflight(r2.id, "oper1", Role::Operator)
            .await
            .unwrap();
        assert!(!p2.cached);
        assert_eq!(runner.calls(), 2);

        // Third distinct request within window is rate limited (Error::Busy)
        assert!(matches!(
            svc.run_preflight(r3.id, "oper1", Role::Operator).await,
            Err(Error::Busy)
        ));
        assert_eq!(runner.calls(), 2);
    }
}
