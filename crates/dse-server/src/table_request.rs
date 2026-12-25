//! Self-service table sync request workflow (申請頁).
//!
//! Any authenticated user (including `viewer`) can submit a [`TableRequest`] asking for an
//! Oracle table to be synced. Requests are stored in `ConfigStore` under
//! [`dse_core::traits::TABLE_REQUEST_KEY_PREFIX`] so writes never bump `config_version`.
//! Operators review requests, optionally run a bounded, cached, rate-limited, single-flight
//! Oracle preflight check, and either reject or atomically convert the request through the
//! existing table create path.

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
use std::collections::{BTreeMap, HashMap, VecDeque};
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
/// Maximum entries kept in the in-memory preflight cache before evicting oldest.
pub const MAX_PREFLIGHT_CACHE_ENTRIES: usize = 1024;
/// Maximum Oracle preflight calls per operator within the rate-limit window.
pub const PREFLIGHT_RATE_LIMIT_MAX: usize = 10;
/// Rate-limit window for preflight calls (60 seconds).
pub const PREFLIGHT_RATE_LIMIT_WINDOW_SECS: u64 = 60;
/// Maximum duration of a single interactive Oracle preflight check.
pub const PREFLIGHT_CALL_TIMEOUT_SECS: u64 = 10;
/// Maximum pooled Oracle connections per source for preflight.
const PREFLIGHT_POOL_LIMIT: usize = 2;

const REQUEST_INDEX_KEY: &str = "table-request:index";
const CAS_MAX_RETRIES: usize = 32;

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
    /// Set atomically via CAS while an operator is converting this request into a sync table;
    /// blocks concurrent withdraw/reject/convert attempts until creation commits or rolls back.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub converting_by: Option<String>,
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
    /// Open (`submitted` | `approved`) request IDs mapped to canonical requester principal.
    /// Enforces total & per-requester bounds atomically inside the CAS loop and gives O(1) `open_count()`.
    #[serde(default)]
    open_by_id: BTreeMap<u64, String>,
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

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct SourceConnKey {
    name: String,
    dsn: String,
    username: String,
    secret_ref: String,
    timezone: String,
}

impl SourceConnKey {
    fn from_source(s: &SourceConfig) -> Self {
        Self {
            name: s.name.clone(),
            dsn: s.dsn.clone(),
            username: s.username.clone(),
            secret_ref: s.secret_ref.clone(),
            timezone: s.timezone.clone(),
        }
    }
}

/// Production [`TablePreflightRunner`] reusing a per-source pooled [`OracleConnector`] (and its
/// shared `CircuitBreaker`), checking out a read-only session with a bounded call timeout
/// (`OracleCheckout::read_only().run_timed(...)`).
pub struct OraclePreflightRunner {
    secrets: Arc<dyn SecretProvider>,
    connectors: Arc<Mutex<HashMap<SourceConnKey, OracleConnector>>>,
    call_timeout: Duration,
}

impl OraclePreflightRunner {
    pub fn new(secrets: Arc<dyn SecretProvider>) -> Self {
        Self {
            secrets,
            connectors: Arc::new(Mutex::new(HashMap::new())),
            call_timeout: Duration::from_secs(PREFLIGHT_CALL_TIMEOUT_SECS),
        }
    }

    async fn connector_for(&self, source: &SourceConfig) -> Result<OracleConnector> {
        let key = SourceConnKey::from_source(source);
        let mut map = self.connectors.lock().await;
        if let Some(existing) = map.get(&key) {
            return Ok(existing.clone());
        }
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
        let connector = OracleConnector::new(oracle_cfg, Arc::clone(&self.secrets))?
            .with_pool(PREFLIGHT_POOL_LIMIT)?;
        map.insert(key, connector.clone());
        Ok(connector)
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
        if !source.kind.eq_ignore_ascii_case("oracle") {
            return Err(Error::InvalidInput(format!(
                "preflight only supports oracle sources (source '{}' has kind '{}')",
                source.name, source.kind
            )));
        }
        let tz: Tz = source.timezone.parse().unwrap_or(chrono_tz::Asia::Taipei);
        let connector = self.connector_for(source).await?;
        let checkout = tokio::time::timeout(self.call_timeout, connector.checkout())
            .await
            .map_err(|_| Error::Backend("Oracle preflight checkout timed out".into()))??;
        let owner_s = owner.to_string();
        let table_s = table.to_string();
        checkout
            .read_only()
            .run_timed(self.call_timeout, move |conn| {
                run_table_preflight(conn, &owner_s, &table_s, tz)
            })
            .await
    }
}

#[derive(Debug, Clone)]
struct CachedPreflight {
    report: TablePreflightReport,
    cached_at: DateTime<Utc>,
}

/// Service managing self-service table sync requests, atomic bounds, atomic conversion claim,
/// audit, single-flight preflight cache, and rate limits.
#[derive(Clone)]
pub struct TableRequestService {
    store: Arc<dyn ConfigStore>,
    config_repo: ConfigRepo,
    audit: Arc<dyn AuditStore>,
    preflight_runner: Arc<dyn TablePreflightRunner>,
    preflight_cache: Arc<Mutex<HashMap<u64, CachedPreflight>>>,
    preflight_inflight: Arc<Mutex<HashMap<u64, Arc<Mutex<()>>>>>,
    preflight_limiter: Arc<Mutex<HashMap<String, VecDeque<Instant>>>>,
    max_open_total: usize,
    max_open_per_requester: usize,
    preflight_cache_ttl: ChronoDuration,
    preflight_rate_limit_max: usize,
    preflight_rate_limit_window: Duration,
    preflight_timeout: Duration,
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
            preflight_inflight: Arc::new(Mutex::new(HashMap::new())),
            preflight_limiter: Arc::new(Mutex::new(HashMap::new())),
            max_open_total: MAX_OPEN_REQUESTS_TOTAL,
            max_open_per_requester: MAX_OPEN_REQUESTS_PER_REQUESTER,
            preflight_cache_ttl: ChronoDuration::seconds(PREFLIGHT_CACHE_TTL_SECS),
            preflight_rate_limit_max: PREFLIGHT_RATE_LIMIT_MAX,
            preflight_rate_limit_window: Duration::from_secs(PREFLIGHT_RATE_LIMIT_WINDOW_SECS),
            preflight_timeout: Duration::from_secs(PREFLIGHT_CALL_TIMEOUT_SECS),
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

    pub fn with_preflight_timeout(mut self, timeout: Duration) -> Self {
        self.preflight_timeout = timeout;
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

    async fn remove_from_open_index(&self, id: u64, remove_id_from_list: bool) {
        for _ in 0..CAS_MAX_RETRIES {
            let Ok((ver, mut idx)) = self.read_index().await else {
                return;
            };
            let removed_open = idx.open_by_id.remove(&id).is_some();
            let mut removed_list = false;
            if remove_id_from_list {
                let before = idx.ids.len();
                idx.ids.retain(|&x| x != id);
                removed_list = idx.ids.len() != before;
            }
            if !removed_open && !removed_list {
                return;
            }
            match self
                .store
                .put(REQUEST_INDEX_KEY, ver, serde_json::to_value(&idx).unwrap())
                .await
            {
                Ok(_) => return,
                Err(Error::Conflict) => continue,
                Err(_) => return,
            }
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

    /// Count open requests in O(1) from the index (for operator navigation badge).
    pub async fn open_count(&self) -> Result<usize> {
        let (_, idx) = self.read_index().await?;
        Ok(idx.open_by_id.len())
    }

    /// Submit a new table sync request. Allowed for any authenticated role (including `viewer`).
    /// Open-request bounds are enforced atomically inside the `REQUEST_INDEX_KEY` CAS loop.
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
        let src_cfg = self
            .config_repo
            .get_source(&source)
            .await?
            .ok_or_else(|| Error::InvalidInput(format!("source '{source}' is not configured")))?
            .item;
        if !src_cfg.kind.eq_ignore_ascii_case("oracle") {
            return Err(Error::InvalidInput(format!(
                "source '{source}' has kind '{}'; table sync requests require an oracle source",
                src_cfg.kind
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

        let actor_canon = canonical_principal(actor);

        // Enforce open-request bounds AND allocate a new ID atomically via CAS on REQUEST_INDEX_KEY.
        let mut allocated_id = None;
        for _ in 0..CAS_MAX_RETRIES {
            let (ver, mut idx) = self.read_index().await?;
            let total_open = idx.open_by_id.len();
            if total_open >= self.max_open_total {
                return Err(Error::InvalidInput(format!(
                    "open request limit reached ({total_open}/{}); wait for existing requests to be reviewed",
                    self.max_open_total
                )));
            }
            let requester_open = idx
                .open_by_id
                .values()
                .filter(|u| u.as_str() == actor_canon.as_str())
                .count();
            if requester_open >= self.max_open_per_requester {
                return Err(Error::InvalidInput(format!(
                    "per-requester open request limit reached ({requester_open}/{}); withdraw or wait for existing requests",
                    self.max_open_per_requester
                )));
            }
            let id = idx.next_id + 1;
            idx.next_id = id;
            idx.ids.push(id);
            idx.open_by_id.insert(id, actor_canon.clone());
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
            converting_by: None,
        };

        if let Err(e) = self
            .store
            .put(
                &request_item_key(id),
                None,
                serde_json::to_value(&record).unwrap(),
            )
            .await
        {
            self.remove_from_open_index(id, true).await;
            return Err(e);
        }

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

    /// Requester withdraws their own request while it is still `submitted` and not being converted.
    pub async fn withdraw(&self, id: u64, actor: &str, role: Role) -> Result<TableRequest> {
        let (ver, current) = self.get_versioned(id).await?.ok_or(Error::NotFound)?;
        if !current.is_owned_by(actor) {
            return Err(Error::InvalidInput(
                "only the requester may withdraw this request".into(),
            ));
        }
        if current.status != TableRequestStatus::Submitted || current.converting_by.is_some() {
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
        self.remove_from_open_index(id, false).await;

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

    /// Operator or admin rejects an open request (not currently being converted) with an optional note.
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
        if current.converting_by.is_some()
            || !current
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
        self.remove_from_open_index(id, false).await;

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

    /// Operator or admin marks a `submitted` request as `approved` (refuses self-approval) and audits it.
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
        if current.converting_by.is_some()
            || !current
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
            "request.approve",
            &format!("table_request:{id}"),
            Some(serde_json::to_value(&current).unwrap_or(Value::Null)),
            Some(serde_json::to_value(&updated).unwrap_or(Value::Null)),
            "ok",
            review_note,
        )
        .await;

        Ok(updated)
    }

    /// Atomically claim request `id` for conversion before calling `put_table`.
    /// Validates role, `review_note`, open status, self-approval, and CAS-sets `converting_by`
    /// so concurrent `convert`, `withdraw`, or `reject` calls fail with `Error::Conflict`.
    pub async fn begin_convert(
        &self,
        id: u64,
        actor: &str,
        role: Role,
        note: Option<&str>,
    ) -> Result<TableRequest> {
        if !role.can_operate() {
            return Err(Error::InvalidInput(
                "operator or admin role required to convert requests".into(),
            ));
        }
        let _ = validate_review_note(note)?;
        let (ver, current) = self.get_versioned(id).await?.ok_or(Error::NotFound)?;
        if current.converting_by.is_some()
            || !current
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

        let mut claimed = current;
        claimed.converting_by = Some(actor.to_string());
        self.store
            .put(
                &request_item_key(id),
                Some(ver),
                serde_json::to_value(&claimed).unwrap(),
            )
            .await?;
        Ok(claimed)
    }

    /// Release an in-flight conversion claim when `put_table` fails before table creation commits.
    pub async fn abort_convert(&self, id: u64, actor: &str) {
        let Ok(Some((ver, mut current))) = self.get_versioned(id).await else {
            return;
        };
        if current.converting_by.as_deref() != Some(actor) {
            return;
        }
        current.converting_by = None;
        let _ = self
            .store
            .put(
                &request_item_key(id),
                Some(ver),
                serde_json::to_value(&current).unwrap(),
            )
            .await;
    }

    /// Validate that `(actor, role)` may convert request `id` (kept for callers/tests).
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
        if current.converting_by.is_some()
            || !current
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
    /// has been created through the standard table create path. Clears any `converting_by` claim
    /// held by `actor` and removes the ID from the open index.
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
        if let Some(ref holder) = current.converting_by
            && holder != actor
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
        updated.converting_by = None;

        self.store
            .put(
                &request_item_key(id),
                Some(ver),
                serde_json::to_value(&updated).unwrap(),
            )
            .await?;
        self.remove_from_open_index(id, false).await;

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

    /// Operator-triggered optional Oracle preflight check (one round per click, single-flight per
    /// request ID, cached 10 min per request with expired-entry eviction, rate limited per
    /// operator, and bounded by `preflight_timeout`).
    pub async fn run_preflight(&self, id: u64, actor: &str, role: Role) -> Result<PreflightResult> {
        if !role.can_operate() {
            return Err(Error::InvalidInput(
                "operator or admin role required to run preflight".into(),
            ));
        }
        let req = self.get(id).await?.ok_or(Error::NotFound)?;

        // Fast-path cache hit before acquiring per-request lock.
        if let Some(hit) = self.cached_preflight(id).await {
            return Ok(hit);
        }

        // Single-flight lock per request ID: concurrent clicks coalesce instead of stampeding Oracle.
        let req_lock = {
            let mut inflight = self.preflight_inflight.lock().await;
            if inflight.len() > MAX_PREFLIGHT_CACHE_ENTRIES {
                inflight.retain(|_, lock| Arc::strong_count(lock) > 1);
            }
            Arc::clone(
                inflight
                    .entry(id)
                    .or_insert_with(|| Arc::new(Mutex::new(()))),
            )
        };
        let _guard = req_lock.lock().await;

        // Re-check cache after acquiring single-flight lock (coalesced waiter hits cache!).
        if let Some(hit) = self.cached_preflight(id).await {
            return Ok(hit);
        }

        // Look up configured Oracle source before consuming rate-limit budget.
        let source = self
            .config_repo
            .get_source(&req.source)
            .await?
            .ok_or_else(|| Error::InvalidInput(format!("source '{}' not found", req.source)))?
            .item;
        if !source.kind.eq_ignore_ascii_case("oracle") {
            return Err(Error::InvalidInput(format!(
                "preflight only supports oracle sources (source '{}' has kind '{}')",
                source.name, source.kind
            )));
        }

        // Enforce per-operator rate limit.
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

        // Execute preflight bounded by timeout.
        let report = tokio::time::timeout(
            self.preflight_timeout,
            self.preflight_runner
                .run_preflight(&source, &req.oracle_owner, &req.oracle_table),
        )
        .await
        .map_err(|_| Error::Backend("Oracle preflight timed out".into()))??;

        let now = Utc::now();
        let cached_until = now + self.preflight_cache_ttl;
        {
            let mut cache = self.preflight_cache.lock().await;
            let ttl = self.preflight_cache_ttl;
            cache.retain(|_, v| now < v.cached_at + ttl);
            if cache.len() >= MAX_PREFLIGHT_CACHE_ENTRIES
                && let Some(&oldest_id) = cache
                    .iter()
                    .min_by_key(|(_, v)| v.cached_at)
                    .map(|(k, _)| k)
            {
                cache.remove(&oldest_id);
            }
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
        delay: Duration,
    }

    impl CountingPreflightRunner {
        fn new() -> Self {
            Self {
                calls: AtomicUsize::new(0),
                delay: Duration::ZERO,
            }
        }

        fn with_delay(delay: Duration) -> Self {
            Self {
                calls: AtomicUsize::new(0),
                delay,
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
            if !self.delay.is_zero() {
                tokio::time::sleep(self.delay).await;
            }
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
        repo.put_source(
            SourceConfig {
                name: "doris_sink".into(),
                kind: "doris".into(),
                source_group: None,
                dsn: "127.0.0.1:9030".into(),
                username: "root".into(),
                secret_ref: "doris/pw".into(),
                timezone: "Asia/Taipei".into(),
                change_probe: false,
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
        assert_eq!(svc.open_count().await.unwrap(), 1);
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
        assert_eq!(svc.open_count().await.unwrap(), 1);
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
        assert_eq!(svc.open_count().await.unwrap(), 0);
        assert!(matches!(
            svc.withdraw(req2.id, "oper1", Role::Operator).await,
            Err(Error::Conflict)
        ));

        // Approve audits request.approve, then convert transitions approved -> created
        let req3 = svc
            .submit("viewer1", Role::Viewer, sample_input())
            .await
            .unwrap();
        let a = svc
            .approve(req3.id, "oper1", Role::Operator, Some("pre-ok"))
            .await
            .unwrap();
        assert_eq!(a.status, TableRequestStatus::Approved);
        assert_eq!(svc.open_count().await.unwrap(), 1);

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
        assert_eq!(svc.open_count().await.unwrap(), 0);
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
        assert!(actions.contains(&"request.approve"));
        assert!(actions.contains(&"request.convert"));
    }

    #[tokio::test]
    async fn concurrent_submits_cannot_exceed_open_bounds() {
        let (svc, _, _, _) = setup().await;
        let svc = svc.with_bounds(5, 3);

        // 15 concurrent submits from the same requester must admit at most 3
        let mut handles = Vec::new();
        for _ in 0..15 {
            let s = svc.clone();
            handles.push(tokio::spawn(async move {
                s.submit("alice", Role::Viewer, sample_input()).await
            }));
        }
        let mut alice_ok = 0usize;
        for h in handles {
            if h.await.unwrap().is_ok() {
                alice_ok += 1;
            }
        }
        assert_eq!(
            alice_ok, 3,
            "per-requester bound must hold under concurrency"
        );
        assert_eq!(svc.open_count().await.unwrap(), 3);

        // 15 concurrent submits across other users must admit at most 2 more (total = 5)
        let mut handles2 = Vec::new();
        for i in 0..15 {
            let s = svc.clone();
            let user = format!("user{i}");
            handles2.push(tokio::spawn(async move {
                s.submit(&user, Role::Viewer, sample_input()).await
            }));
        }
        let mut others_ok = 0usize;
        for h in handles2 {
            if h.await.unwrap().is_ok() {
                others_ok += 1;
            }
        }
        assert_eq!(others_ok, 2, "total bound must hold under concurrency");
        assert_eq!(svc.open_count().await.unwrap(), 5);
    }

    #[tokio::test]
    async fn convert_claim_blocks_races_validates_note_and_rolls_back_on_abort() {
        let (svc, _, _, _) = setup().await;
        let req = svc
            .submit("viewer1", Role::Viewer, sample_input())
            .await
            .unwrap();

        // Oversized review_note is rejected BEFORE claiming
        let long_note = "x".repeat(MAX_REVIEW_NOTE_CHARS + 1);
        assert!(
            svc.begin_convert(req.id, "oper1", Role::Operator, Some(&long_note))
                .await
                .is_err()
        );
        assert!(
            svc.get(req.id)
                .await
                .unwrap()
                .unwrap()
                .converting_by
                .is_none()
        );

        // First operator claims conversion
        svc.begin_convert(req.id, "oper1", Role::Operator, Some("ok"))
            .await
            .unwrap();

        // Second operator convert, requester withdraw, and reject all conflict while claimed
        assert!(matches!(
            svc.begin_convert(req.id, "admin1", Role::Admin, None).await,
            Err(Error::Conflict)
        ));
        assert!(matches!(
            svc.withdraw(req.id, "viewer1", Role::Viewer).await,
            Err(Error::Conflict)
        ));
        assert!(matches!(
            svc.reject(req.id, "admin1", Role::Admin, None).await,
            Err(Error::Conflict)
        ));

        // Aborting the claim restores the request cleanly
        svc.abort_convert(req.id, "oper1").await;
        assert!(
            svc.get(req.id)
                .await
                .unwrap()
                .unwrap()
                .converting_by
                .is_none()
        );
        svc.begin_convert(req.id, "admin1", Role::Admin, Some("ok"))
            .await
            .unwrap();
        let done = svc
            .mark_created(req.id, "admin1", Role::Admin, "mfga_lot_hist", Some("ok"))
            .await
            .unwrap();
        assert_eq!(done.status, TableRequestStatus::Created);
        assert!(done.converting_by.is_none());
    }

    #[tokio::test]
    async fn input_validation_blocks_sql_injection_non_oracle_and_oversized_reason() {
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

        // Non-oracle (doris) source must be rejected on submit
        let mut doris_src = sample_input();
        doris_src.source = "doris_sink".into();
        let err = svc
            .submit("viewer1", Role::Viewer, doris_src)
            .await
            .unwrap_err();
        assert!(err.to_string().contains("oracle source"));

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
    async fn preflight_coalesces_concurrent_clicks_times_out_and_rate_limits() {
        let (svc, _, _, _) = setup().await;
        let slow_runner = Arc::new(CountingPreflightRunner::with_delay(Duration::from_millis(
            40,
        )));
        let svc = svc
            .with_preflight_runner(slow_runner.clone())
            .with_preflight_limits(ChronoDuration::seconds(600), 2, Duration::from_secs(60));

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

        // 5 concurrent clicks on r1 coalesce to 1 runner call!
        let (a, b, c, d, e) = tokio::join!(
            svc.run_preflight(r1.id, "oper1", Role::Operator),
            svc.run_preflight(r1.id, "oper1", Role::Operator),
            svc.run_preflight(r1.id, "oper1", Role::Operator),
            svc.run_preflight(r1.id, "oper1", Role::Operator),
            svc.run_preflight(r1.id, "oper1", Role::Operator),
        );
        let results = [a.unwrap(), b.unwrap(), c.unwrap(), d.unwrap(), e.unwrap()];
        assert_eq!(
            slow_runner.calls(),
            1,
            "concurrent clicks on same request must coalesce"
        );
        assert_eq!(results.iter().filter(|r| !r.cached).count(), 1);
        assert_eq!(results.iter().filter(|r| r.cached).count(), 4);

        // Second distinct request consumes 2nd rate-limit token
        let p2 = svc
            .run_preflight(r2.id, "oper1", Role::Operator)
            .await
            .unwrap();
        assert!(!p2.cached);
        assert_eq!(slow_runner.calls(), 2);

        // Third distinct request within window is rate limited (Error::Busy)
        assert!(matches!(
            svc.run_preflight(r3.id, "oper1", Role::Operator).await,
            Err(Error::Busy)
        ));
        assert_eq!(slow_runner.calls(), 2);

        // Timeout test: runner taking 200ms with 20ms timeout must fail cleanly
        let hanging_runner = Arc::new(CountingPreflightRunner::with_delay(Duration::from_millis(
            200,
        )));
        let svc_timeout = svc
            .with_preflight_runner(hanging_runner)
            .with_preflight_timeout(Duration::from_millis(20));
        let err = svc_timeout
            .run_preflight(r3.id, "admin1", Role::Admin)
            .await
            .unwrap_err();
        assert!(err.to_string().contains("timed out"));
    }
}
