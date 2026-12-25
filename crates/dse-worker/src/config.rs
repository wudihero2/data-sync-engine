//! Worker process configuration: single YAML file + environment variable overrides.
//!
//! Security hygiene:
//! - Only secret *references* (`env:NAME`, `file:/path`, or mounted K8s secret keys) are stored in
//!   config and validated via [`dse_ops::validate_secret_ref`]. Plaintext credentials are rejected.
//! - `serde_yaml` is confined to this module so it can be swapped cleanly in the future.

use dse_core::{Error, Result};
use dse_ops::validate_secret_ref;
use dse_server::NotificationChannelConfig;
use serde::{Deserialize, Serialize};
use std::path::{Path, PathBuf};
use std::time::Duration;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum CoordMode {
    #[default]
    Local,
    Pg,
    K8s,
    S3,
}

impl CoordMode {
    pub fn parse(s: &str) -> Result<Self> {
        match s.trim().to_ascii_lowercase().as_str() {
            "local" => Ok(Self::Local),
            "pg" | "postgres" | "postgresql" => Ok(Self::Pg),
            "s3" => Ok(Self::S3),
            "k8s" | "kubernetes" => Ok(Self::K8s),
            other => Err(Error::InvalidInput(format!(
                "unsupported coordination mode '{other}' (expected local, pg, s3 or k8s)"
            ))),
        }
    }

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Local => "local",
            Self::Pg => "pg",
            Self::K8s => "k8s",
            Self::S3 => "s3",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum StateStoreMode {
    #[default]
    Local,
    Pg,
    Doris,
    S3,
    Sqlite,
}

impl StateStoreMode {
    pub fn parse(s: &str) -> Result<Self> {
        match s.trim().to_ascii_lowercase().as_str() {
            "local" => Ok(Self::Local),
            "pg" | "postgres" | "postgresql" => Ok(Self::Pg),
            "sqlite" => Ok(Self::Sqlite),
            "doris" => Ok(Self::Doris),
            "s3" | "minio" => Ok(Self::S3),
            other => Err(Error::InvalidInput(format!(
                "unsupported state store mode '{other}' (expected local, pg, doris, s3 or sqlite)"
            ))),
        }
    }

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Local => "local",
            Self::Pg => "pg",
            Self::Sqlite => "sqlite",
            Self::Doris => "doris",
            Self::S3 => "s3",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct K8sCoordSettings {
    #[serde(default = "default_k8s_namespace")]
    pub namespace: String,
    #[serde(default = "default_k8s_lease_name")]
    pub lease_name: String,
    #[serde(default = "default_k8s_lease_duration_secs")]
    pub lease_duration_secs: u64,
    #[serde(default = "default_k8s_renew_deadline_secs")]
    pub renew_deadline_secs: u64,
    #[serde(default = "default_k8s_retry_period_secs")]
    pub retry_period_secs: u64,
    #[serde(default = "default_k8s_rpc_bind")]
    pub rpc_bind: String,
    #[serde(default)]
    pub rpc_advertise_addr: Option<String>,
    #[serde(default = "default_k8s_rpc_secret_ref")]
    pub rpc_secret_ref: String,
}

impl Default for K8sCoordSettings {
    fn default() -> Self {
        Self {
            namespace: default_k8s_namespace(),
            lease_name: default_k8s_lease_name(),
            lease_duration_secs: default_k8s_lease_duration_secs(),
            renew_deadline_secs: default_k8s_renew_deadline_secs(),
            retry_period_secs: default_k8s_retry_period_secs(),
            rpc_bind: default_k8s_rpc_bind(),
            rpc_advertise_addr: None,
            rpc_secret_ref: default_k8s_rpc_secret_ref(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CoordinationConfig {
    #[serde(default)]
    pub mode: CoordMode,
    #[serde(default = "default_pg_url_secret_ref")]
    pub pg_url_secret_ref: String,
    #[serde(default)]
    pub pg_schema: Option<String>,
    /// Budget workers × pools per worker × this limit below PG max_connections,
    /// reserving connections for the server, CLI, monitoring and administration.
    #[serde(default = "default_pg_max_connections")]
    pub pg_max_connections: u32,
    #[serde(default)]
    pub k8s: K8sCoordSettings,
}

impl Default for CoordinationConfig {
    fn default() -> Self {
        Self {
            mode: CoordMode::Local,
            pg_url_secret_ref: default_pg_url_secret_ref(),
            pg_schema: None,
            pg_max_connections: default_pg_max_connections(),
            k8s: K8sCoordSettings::default(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DorisStateConfig {
    #[serde(default = "default_doris_host")]
    pub host: String,
    #[serde(default = "default_doris_port")]
    pub port: u16,
    #[serde(default = "default_doris_user")]
    pub user: String,
    #[serde(default)]
    pub password_secret_ref: Option<String>,
    #[serde(default = "default_doris_database")]
    pub database: String,
    #[serde(default = "default_doris_replication_num")]
    pub replication_num: u32,
}

impl Default for DorisStateConfig {
    fn default() -> Self {
        Self {
            host: default_doris_host(),
            port: default_doris_port(),
            user: default_doris_user(),
            password_secret_ref: None,
            database: default_doris_database(),
            replication_num: default_doris_replication_num(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct S3StateConfig {
    #[serde(default)]
    pub endpoint: String,
    #[serde(default = "default_s3_bucket")]
    pub bucket: String,
    #[serde(default = "default_s3_region")]
    pub region: String,
    #[serde(default = "default_true")]
    pub path_style: bool,
    #[serde(default = "default_s3_access_key_ref")]
    pub access_key_secret_ref: String,
    #[serde(default = "default_s3_secret_key_ref")]
    pub secret_key_secret_ref: String,
    #[serde(default = "default_s3_retention")]
    pub retention: usize,
}

impl Default for S3StateConfig {
    fn default() -> Self {
        Self {
            endpoint: String::new(),
            bucket: default_s3_bucket(),
            region: default_s3_region(),
            path_style: true,
            access_key_secret_ref: default_s3_access_key_ref(),
            secret_key_secret_ref: default_s3_secret_key_ref(),
            retention: default_s3_retention(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StateStoreConfig {
    #[serde(default)]
    pub mode: StateStoreMode,
    #[serde(default = "default_pg_url_secret_ref")]
    pub pg_url_secret_ref: String,
    #[serde(default)]
    pub pg_schema: Option<String>,
    #[serde(default)]
    pub doris: DorisStateConfig,
    #[serde(default)]
    pub s3: S3StateConfig,
}

impl Default for StateStoreConfig {
    fn default() -> Self {
        Self {
            mode: StateStoreMode::Local,
            pg_url_secret_ref: default_pg_url_secret_ref(),
            pg_schema: None,
            doris: DorisStateConfig::default(),
            s3: S3StateConfig::default(),
        }
    }
}

/// Optional Doris sink target configuration for real pipeline/DQ/purge execution in `dse-worker`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DorisPipelineConfig {
    pub mysql_host: String,
    #[serde(default = "default_doris_port")]
    pub mysql_port: u16,
    #[serde(default)]
    pub be_host: Option<String>,
    #[serde(default = "default_doris_user")]
    pub user: String,
    #[serde(default)]
    pub password_secret_ref: Option<String>,
    #[serde(default = "default_doris_log_db")]
    pub log_db: String,
    #[serde(default = "default_doris_raw_db")]
    pub raw_db: String,
    #[serde(default = "default_doris_raw_v_db")]
    pub raw_v_db: String,
    #[serde(default = "default_doris_replication_num")]
    pub replication_num: u32,
    /// Default `BUCKETS` for new log/raw tables: `auto` (default when unset) or a count
    /// (`DSE_DORIS_BUCKETS`). Single-BE dev/test setups set `1`.
    #[serde(default)]
    pub buckets: Option<String>,
    /// Per-table overrides, `table=auto|N` comma separated (`DSE_DORIS_TABLE_BUCKETS`).
    #[serde(default)]
    pub table_buckets: Option<String>,
    /// Optional cap on distinct CDC serials read per poll step (`DSE_PIPELINE_MAX_POLL_SERIALS`).
    #[serde(default)]
    pub max_poll_serials: Option<u64>,
    /// Optional default SwitchSource rewind window in seconds (`DSE_PIPELINE_SWITCH_REWIND_SECS`).
    #[serde(default)]
    pub switch_rewind_secs: Option<u64>,
    /// Optional default SwitchSource max transaction duration in seconds (`DSE_PIPELINE_SWITCH_MAX_TXN_SECS`).
    #[serde(default)]
    pub switch_max_txn_secs: Option<u64>,
    /// Optional reconcile bucket size (`DSE_PIPELINE_RECONCILE_BUCKET_SIZE`).
    #[serde(default)]
    pub reconcile_bucket_size: Option<u64>,
    /// Optional CDC idle poll interval in ms (`DSE_PIPELINE_POLL_INTERVAL_MS`).
    #[serde(default)]
    pub poll_interval_ms: Option<u64>,
    /// Optional control-record poll interval in ms (`DSE_PIPELINE_CONTROL_POLL_MS`).
    #[serde(default)]
    pub control_poll_ms: Option<u64>,
    /// Optional checkpoint persist interval in seconds (`DSE_PIPELINE_CHECKPOINT_INTERVAL_SECS`).
    #[serde(default)]
    pub checkpoint_interval_secs: Option<u64>,
    /// Optional max batch wait in ms (`DSE_PIPELINE_MAX_WAIT_MS`).
    #[serde(default)]
    pub max_wait_ms: Option<u64>,
    #[serde(default)]
    pub aimd_floor_retries: Option<u64>,
    #[serde(default)]
    pub aimd_floor_backoff_secs: Option<u64>,
    #[serde(default)]
    pub oom_cooldown_secs: Option<u64>,
    #[serde(default)]
    pub oom_max_pauses: Option<u64>,
    /// Extend small CDC flush intervals under Doris publish pressure.
    #[serde(default = "default_true")]
    pub adaptive_flush: bool,
    /// Snapshot GSS tail cuts and stepped reads (`DSE_PIPELINE_SNAPSHOT_GSS`, design 7.2).
    #[serde(default = "default_true")]
    pub snapshot_gss: bool,
}

impl DorisPipelineConfig {
    /// Bucket policy for new tables (`AUTO` unless configured).
    pub fn bucket_policy(&self) -> Result<dse_sink_doris::ddl::BucketPolicy> {
        dse_sink_doris::ddl::BucketPolicy::parse(
            self.buckets.as_deref(),
            self.table_buckets.as_deref(),
        )
    }
}

/// Complete configuration for one `dse-worker` pod.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkerConfig {
    #[serde(default = "default_worker_id")]
    pub worker_id: String,
    #[serde(default = "default_host")]
    pub host: String,
    #[serde(default = "default_capabilities")]
    pub capabilities: Vec<String>,
    /// HTTP bind address for `/healthz`, `/readyz`, and `/metrics` (default `127.0.0.1:8081`).
    #[serde(default = "default_health_bind")]
    pub health_bind: String,
    /// Maximum seconds to wait for in-flight jobs to drain on graceful shutdown before alerting.
    #[serde(default = "default_shutdown_deadline_secs")]
    pub shutdown_deadline_secs: u64,
    #[serde(default = "default_heartbeat_interval_secs")]
    pub heartbeat_interval_secs: u64,
    #[serde(default = "default_heartbeat_ttl_secs")]
    pub heartbeat_ttl_secs: u64,
    #[serde(default = "default_lease_ttl_secs")]
    pub lease_ttl_secs: u64,
    #[serde(default = "default_lease_renew_interval_secs")]
    pub lease_renew_interval_secs: u64,
    #[serde(default = "default_poll_interval_ms")]
    pub poll_interval_ms: u64,
    #[serde(default = "default_concurrency_limit")]
    pub oracle_concurrency_limit: usize,
    #[serde(default = "default_doris_concurrency_limit")]
    // Also bounds the shared pipeline SQL pool and HTTP requests separately. When Doris
    // stores coordination/state, its additional metadata SQL pool uses the same limit.
    pub doris_concurrency_limit: usize,
    /// Cluster-wide cap on concurrent `DataInit` + `SwitchSource` jobs (`doris:datainit`,
    /// default 2). Every worker must use the same value.
    #[serde(default = "default_datainit_concurrency_limit")]
    pub datainit_concurrency_limit: usize,
    /// Cluster-wide concurrent Doris data writes (log loads, applies, raw loads) over all
    /// workers: the `doris:write` limiter scope (GA-L7). Every worker must use the same value.
    #[serde(default = "default_doris_write_concurrency_limit")]
    pub doris_write_concurrency_limit: usize,
    /// Number of concurrent Reader split loops inside this worker (default 4).
    #[serde(default = "default_reader_concurrency")]
    pub reader_concurrency: usize,
    /// Optional mounted Kubernetes secrets directory for bare `SecretProvider` keys.
    #[serde(default)]
    pub secrets_dir: Option<PathBuf>,
    #[serde(default)]
    pub coordination: CoordinationConfig,
    #[serde(default)]
    pub state_store: StateStoreConfig,
    /// Optional Doris pipeline sink target (when set, `dse-worker` wires real pipeline/DQ/purge).
    #[serde(default)]
    pub doris_pipeline: Option<DorisPipelineConfig>,
    /// Optional static table names to enumerate in addition to tables discovered from `ConfigStore`.
    #[serde(default)]
    pub tables: Vec<String>,
    /// Optional static notification channels (reusing `dse-server`'s `NotificationChannelConfig`).
    #[serde(default)]
    pub notifications: Vec<NotificationChannelConfig>,
    /// metaStore / auditStore selection, shared with `dse-server` (same env names).
    #[serde(default)]
    pub meta_store: MetaStoreConfig,
}

/// metaStore and auditStore selection (`DSE_META_STORE_MODE`, `DSE_AUDIT_STORE_MODE`,
/// `DSE_SQLITE_PATH`, `DSE_S3_META_PREFIX`, `DSE_S3_META_CONDITIONAL_WRITES`). Unset modes keep the coordination default: the
/// coordination store itself with `local` and `pg`, `doris` with `k8s`. The server must use the
/// same values.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct MetaStoreConfig {
    #[serde(default)]
    pub mode: Option<String>,
    #[serde(default)]
    pub audit_mode: Option<String>,
    #[serde(default)]
    pub sqlite_path: Option<String>,
    #[serde(default)]
    pub s3_prefix: Option<String>,
    /// `DSE_S3_META_CONDITIONAL_WRITES`: `false` treats the S3 metaStore as single-writer.
    #[serde(default)]
    pub s3_conditional_writes: Option<bool>,
}

impl Default for WorkerConfig {
    fn default() -> Self {
        Self {
            worker_id: default_worker_id(),
            host: default_host(),
            capabilities: default_capabilities(),
            health_bind: default_health_bind(),
            shutdown_deadline_secs: default_shutdown_deadline_secs(),
            heartbeat_interval_secs: default_heartbeat_interval_secs(),
            heartbeat_ttl_secs: default_heartbeat_ttl_secs(),
            lease_ttl_secs: default_lease_ttl_secs(),
            lease_renew_interval_secs: default_lease_renew_interval_secs(),
            poll_interval_ms: default_poll_interval_ms(),
            oracle_concurrency_limit: default_concurrency_limit(),
            doris_concurrency_limit: default_doris_concurrency_limit(),
            datainit_concurrency_limit: default_datainit_concurrency_limit(),
            doris_write_concurrency_limit: default_doris_write_concurrency_limit(),
            reader_concurrency: default_reader_concurrency(),
            secrets_dir: None,
            coordination: CoordinationConfig::default(),
            state_store: StateStoreConfig::default(),
            doris_pipeline: None,
            tables: Vec::new(),
            notifications: Vec::new(),
            meta_store: MetaStoreConfig::default(),
        }
    }
}

impl WorkerConfig {
    /// Load configuration from an optional YAML file and apply process environment overrides.
    pub fn load(path: Option<&Path>) -> Result<Self> {
        let mut cfg = match path {
            Some(p) => {
                let raw = std::fs::read_to_string(p).map_err(|e| {
                    Error::InvalidInput(format!("failed to read config '{}': {e}", p.display()))
                })?;
                Self::from_yaml_str(&raw)?
            }
            None => Self::default(),
        };
        cfg.apply_env_with(|k| std::env::var(k).ok())?;
        cfg.validate()?;
        Ok(cfg)
    }

    /// Parse a YAML string into [`WorkerConfig`].
    pub fn from_yaml_str(raw: &str) -> Result<Self> {
        serde_yaml::from_str(raw)
            .map_err(|e| Error::InvalidInput(format!("invalid worker YAML config: {e}")))
    }

    /// Apply environment variable overrides using an injectable lookup (safe for concurrent tests).
    pub fn apply_env_with<F>(&mut self, lookup: F) -> Result<()>
    where
        F: Fn(&str) -> Option<String>,
    {
        let get = |k: &str| {
            lookup(k)
                .map(|v| v.trim().to_string())
                .filter(|v| !v.is_empty())
        };

        if let Some(v) = get("DSE_WORKER_ID").or_else(|| get("POD_NAME")) {
            self.worker_id = v;
        }
        if let Some(v) = get("DSE_WORKER_HOST").or_else(|| get("POD_IP")) {
            self.host = v;
        }
        if let Some(v) = get("DSE_WORKER_HEALTH_BIND") {
            self.health_bind = v;
        }
        if let Some(v) = get("DSE_WORKER_SHUTDOWN_DEADLINE_SECS") {
            self.shutdown_deadline_secs = parse_u64("DSE_WORKER_SHUTDOWN_DEADLINE_SECS", &v)?;
        }
        if let Some(v) = get("DSE_WORKER_HEARTBEAT_INTERVAL_SECS") {
            self.heartbeat_interval_secs = parse_u64("DSE_WORKER_HEARTBEAT_INTERVAL_SECS", &v)?;
        }
        if let Some(v) = get("DSE_WORKER_HEARTBEAT_TTL_SECS") {
            self.heartbeat_ttl_secs = parse_u64("DSE_WORKER_HEARTBEAT_TTL_SECS", &v)?;
        }
        if let Some(v) = get("DSE_WORKER_LEASE_TTL_SECS") {
            self.lease_ttl_secs = parse_u64("DSE_WORKER_LEASE_TTL_SECS", &v)?;
        }
        if let Some(v) = get("DSE_WORKER_LEASE_RENEW_INTERVAL_SECS") {
            self.lease_renew_interval_secs = parse_u64("DSE_WORKER_LEASE_RENEW_INTERVAL_SECS", &v)?;
        }
        if let Some(v) = get("DSE_WORKER_POLL_INTERVAL_MS") {
            self.poll_interval_ms = parse_u64("DSE_WORKER_POLL_INTERVAL_MS", &v)?;
        }
        if let Some(v) = get("DSE_WORKER_READER_CONCURRENCY") {
            self.reader_concurrency = parse_u64("DSE_WORKER_READER_CONCURRENCY", &v)? as usize;
        }
        if let Some(v) = get("DSE_WORKER_ORACLE_CONCURRENCY_LIMIT") {
            self.oracle_concurrency_limit =
                parse_u64("DSE_WORKER_ORACLE_CONCURRENCY_LIMIT", &v)? as usize;
        }
        if let Some(v) = get("DSE_WORKER_DORIS_CONCURRENCY_LIMIT") {
            self.doris_concurrency_limit =
                parse_u64("DSE_WORKER_DORIS_CONCURRENCY_LIMIT", &v)? as usize;
        }
        if let Some(v) = get("DSE_WORKER_DATAINIT_CONCURRENCY_LIMIT") {
            self.datainit_concurrency_limit =
                parse_u64("DSE_WORKER_DATAINIT_CONCURRENCY_LIMIT", &v)? as usize;
        }
        if let Some(v) = get("DSE_WORKER_DORIS_WRITE_CONCURRENCY_LIMIT") {
            self.doris_write_concurrency_limit =
                parse_u64("DSE_WORKER_DORIS_WRITE_CONCURRENCY_LIMIT", &v)? as usize;
        }
        if let Some(v) = get("DSE_SECRETS_DIR") {
            self.secrets_dir = Some(PathBuf::from(v));
        }

        // Coordination overrides
        if let Some(v) = get("DSE_COORD_MODE") {
            self.coordination.mode = CoordMode::parse(&v)?;
        }
        if let Some(v) = get("DSE_PG_URL_SECRET_REF") {
            self.coordination.pg_url_secret_ref = v.clone();
            self.state_store.pg_url_secret_ref = v;
        }
        if let Some(v) = get("DSE_PG_SCHEMA") {
            self.coordination.pg_schema = Some(v.clone());
            self.state_store.pg_schema = Some(v);
        }
        if let Some(v) = get("DSE_PG_MAX_CONNECTIONS") {
            self.coordination.pg_max_connections =
                parse_u64("DSE_PG_MAX_CONNECTIONS", &v)?.min(u64::from(u32::MAX)) as u32;
        }
        if let Some(v) = get("DSE_K8S_NAMESPACE").or_else(|| get("POD_NAMESPACE")) {
            self.coordination.k8s.namespace = v;
        }
        if let Some(v) = get("DSE_K8S_LEASE_NAME") {
            self.coordination.k8s.lease_name = v;
        }
        if let Some(v) = get("DSE_K8S_LEASE_DURATION_SECS") {
            self.coordination.k8s.lease_duration_secs =
                parse_u64("DSE_K8S_LEASE_DURATION_SECS", &v)?;
        }
        if let Some(v) = get("DSE_K8S_RENEW_DEADLINE_SECS") {
            self.coordination.k8s.renew_deadline_secs =
                parse_u64("DSE_K8S_RENEW_DEADLINE_SECS", &v)?;
        }
        if let Some(v) = get("DSE_K8S_RETRY_PERIOD_SECS") {
            self.coordination.k8s.retry_period_secs = parse_u64("DSE_K8S_RETRY_PERIOD_SECS", &v)?;
        }
        if let Some(v) = get("DSE_K8S_RPC_BIND") {
            self.coordination.k8s.rpc_bind = v;
        }
        if let Some(v) = get("DSE_K8S_RPC_ADVERTISE_ADDR") {
            self.coordination.k8s.rpc_advertise_addr = Some(v);
        }
        if let Some(v) = get("DSE_K8S_RPC_SECRET_REF") {
            self.coordination.k8s.rpc_secret_ref = v;
        }

        // metaStore / auditStore overrides
        if let Some(v) = get("DSE_META_STORE_MODE") {
            self.meta_store.mode = Some(v);
        }
        if let Some(v) = get("DSE_AUDIT_STORE_MODE") {
            self.meta_store.audit_mode = Some(v);
        }
        if let Some(v) = get("DSE_SQLITE_PATH") {
            self.meta_store.sqlite_path = Some(v);
        }
        if let Some(v) = get("DSE_S3_META_PREFIX") {
            self.meta_store.s3_prefix = Some(v);
        }
        if let Some(v) = get("DSE_S3_META_CONDITIONAL_WRITES") {
            self.meta_store.s3_conditional_writes =
                Some(match v.trim().to_ascii_lowercase().as_str() {
                    "true" | "1" | "yes" => true,
                    "false" | "0" | "no" => false,
                    other => {
                        return Err(Error::InvalidInput(format!(
                            "DSE_S3_META_CONDITIONAL_WRITES must be true or false, got '{other}'"
                        )));
                    }
                });
        }

        // StateStore overrides
        if let Some(v) = get("DSE_STATE_STORE_MODE") {
            self.state_store.mode = StateStoreMode::parse(&v)?;
        }
        if self.coordination.mode == CoordMode::Local
            && self.meta_store.sqlite_path.is_some()
            && self.state_store.mode == StateStoreMode::Local
        {
            self.state_store.mode = StateStoreMode::Sqlite;
        }
        if self.coordination.mode == CoordMode::S3 && self.state_store.mode == StateStoreMode::Local
        {
            self.state_store.mode = StateStoreMode::S3;
        }
        if let Some(v) = get("DSE_DORIS_MYSQL_HOST") {
            self.state_store.doris.host = v;
        }
        if let Some(v) = get("DSE_DORIS_MYSQL_PORT") {
            self.state_store.doris.port = parse_u16("DSE_DORIS_MYSQL_PORT", &v)?;
        }
        if let Some(v) = get("DSE_DORIS_USER") {
            self.state_store.doris.user = v;
        }
        if let Some(v) = get("DSE_DORIS_PASSWORD_SECRET_REF") {
            self.state_store.doris.password_secret_ref = Some(v);
        }
        if let Some(v) = get("DSE_DORIS_META_DB") {
            self.state_store.doris.database = v;
        }
        if let Some(v) = get("DSE_S3_ENDPOINT") {
            self.state_store.s3.endpoint = v;
        }
        if let Some(v) = get("DSE_S3_BUCKET") {
            self.state_store.s3.bucket = v;
        }
        if let Some(v) = get("DSE_S3_REGION") {
            self.state_store.s3.region = v;
        }
        if let Some(v) = get("DSE_S3_PATH_STYLE") {
            self.state_store.s3.path_style =
                matches!(v.to_ascii_lowercase().as_str(), "true" | "1" | "yes" | "on");
        }
        if let Some(v) = get("DSE_S3_ACCESS_KEY_SECRET_REF") {
            self.state_store.s3.access_key_secret_ref = v;
        }
        if let Some(v) = get("DSE_S3_SECRET_KEY_SECRET_REF") {
            self.state_store.s3.secret_key_secret_ref = v;
        }

        // Doris pipeline sink overrides
        if let Some(host) = get("DSE_DORIS_MYSQL_HOST") {
            let entry = self
                .doris_pipeline
                .get_or_insert_with(|| DorisPipelineConfig {
                    mysql_host: host.clone(),
                    mysql_port: default_doris_port(),
                    be_host: None,
                    user: default_doris_user(),
                    password_secret_ref: None,
                    log_db: default_doris_log_db(),
                    raw_db: default_doris_raw_db(),
                    raw_v_db: default_doris_raw_v_db(),
                    replication_num: default_doris_replication_num(),
                    buckets: None,
                    table_buckets: None,
                    max_poll_serials: None,
                    switch_rewind_secs: None,
                    switch_max_txn_secs: None,
                    reconcile_bucket_size: None,
                    poll_interval_ms: None,
                    control_poll_ms: None,
                    checkpoint_interval_secs: None,
                    max_wait_ms: None,
                    aimd_floor_retries: None,
                    aimd_floor_backoff_secs: None,
                    oom_cooldown_secs: None,
                    oom_max_pauses: None,
                    adaptive_flush: true,
                    snapshot_gss: true,
                });
            entry.mysql_host = host;
        }
        if let Some(entry) = self.doris_pipeline.as_mut() {
            if let Some(v) = get("DSE_DORIS_MYSQL_PORT") {
                entry.mysql_port = parse_u16("DSE_DORIS_MYSQL_PORT", &v)?;
            }
            if let Some(v) = get("DSE_DORIS_BE_HOST") {
                entry.be_host = Some(v);
            }
            if let Some(v) = get("DSE_DORIS_USER") {
                entry.user = v;
            }
            if let Some(v) = get("DSE_DORIS_PASSWORD_SECRET_REF") {
                entry.password_secret_ref = Some(v);
            }
            if let Some(v) = get("DSE_DORIS_LOG_DB") {
                entry.log_db = v;
            }
            if let Some(v) = get("DSE_DORIS_RAW_DB") {
                entry.raw_db = v;
            }
            if let Some(v) = get("DSE_DORIS_RAW_V_DB") {
                entry.raw_v_db = v;
            }
            if let Some(v) = get("DSE_DORIS_REPLICATION_NUM") {
                entry.replication_num = parse_u64("DSE_DORIS_REPLICATION_NUM", &v)? as u32;
            }
            if let Some(v) = get("DSE_DORIS_BUCKETS") {
                entry.buckets = Some(v);
            }
            if let Some(v) = get("DSE_DORIS_TABLE_BUCKETS") {
                entry.table_buckets = Some(v);
            }
            if let Some(v) = get("DSE_PIPELINE_MAX_POLL_SERIALS") {
                entry.max_poll_serials = Some(parse_u64("DSE_PIPELINE_MAX_POLL_SERIALS", &v)?);
            }
            if let Some(v) = get("DSE_PIPELINE_SWITCH_REWIND_SECS") {
                entry.switch_rewind_secs = Some(parse_u64("DSE_PIPELINE_SWITCH_REWIND_SECS", &v)?);
            }
            if let Some(v) = get("DSE_PIPELINE_SWITCH_MAX_TXN_SECS") {
                entry.switch_max_txn_secs =
                    Some(parse_u64("DSE_PIPELINE_SWITCH_MAX_TXN_SECS", &v)?);
            }
            if let Some(v) = get("DSE_PIPELINE_RECONCILE_BUCKET_SIZE") {
                entry.reconcile_bucket_size =
                    Some(parse_u64("DSE_PIPELINE_RECONCILE_BUCKET_SIZE", &v)?);
            }
            if let Some(v) = get("DSE_PIPELINE_POLL_INTERVAL_MS") {
                entry.poll_interval_ms = Some(parse_u64("DSE_PIPELINE_POLL_INTERVAL_MS", &v)?);
            }
            if let Some(v) = get("DSE_PIPELINE_CONTROL_POLL_MS") {
                entry.control_poll_ms = Some(parse_u64("DSE_PIPELINE_CONTROL_POLL_MS", &v)?);
            }
            if let Some(v) = get("DSE_PIPELINE_CHECKPOINT_INTERVAL_SECS") {
                entry.checkpoint_interval_secs =
                    Some(parse_u64("DSE_PIPELINE_CHECKPOINT_INTERVAL_SECS", &v)?);
            }
            if let Some(v) = get("DSE_PIPELINE_ADAPTIVE_FLUSH") {
                entry.adaptive_flush = v.parse().map_err(|_| {
                    Error::InvalidInput("DSE_PIPELINE_ADAPTIVE_FLUSH must be true or false".into())
                })?;
            }
            if let Some(v) = get("DSE_PIPELINE_SNAPSHOT_GSS") {
                entry.snapshot_gss = v.parse().map_err(|_| {
                    Error::InvalidInput("DSE_PIPELINE_SNAPSHOT_GSS must be true or false".into())
                })?;
            }
            if let Some(v) = get("DSE_PIPELINE_MAX_WAIT_MS") {
                entry.max_wait_ms = Some(parse_u64("DSE_PIPELINE_MAX_WAIT_MS", &v)?);
            }
            if let Some(v) = get("DSE_PIPELINE_AIMD_FLOOR_RETRIES") {
                entry.aimd_floor_retries = Some(parse_u64("DSE_PIPELINE_AIMD_FLOOR_RETRIES", &v)?);
            }
            if let Some(v) = get("DSE_PIPELINE_AIMD_FLOOR_BACKOFF_SECS") {
                entry.aimd_floor_backoff_secs =
                    Some(parse_u64("DSE_PIPELINE_AIMD_FLOOR_BACKOFF_SECS", &v)?);
            }
            if let Some(v) = get("DSE_PIPELINE_OOM_COOLDOWN_SECS") {
                entry.oom_cooldown_secs = Some(parse_u64("DSE_PIPELINE_OOM_COOLDOWN_SECS", &v)?);
            }
            if let Some(v) = get("DSE_PIPELINE_OOM_MAX_PAUSES") {
                entry.oom_max_pauses = Some(parse_u64("DSE_PIPELINE_OOM_MAX_PAUSES", &v)?);
            }
        }

        Ok(())
    }

    /// Validate all timing invariants, bind addresses, backend settings, and secret references.
    pub fn validate(&self) -> Result<()> {
        if self.worker_id.trim().is_empty() {
            return Err(Error::InvalidInput("worker_id must not be empty".into()));
        }
        if self.health_bind.trim().is_empty() {
            return Err(Error::InvalidInput("health_bind must not be empty".into()));
        }
        if self.shutdown_deadline_secs == 0 {
            return Err(Error::InvalidInput(
                "shutdown_deadline_secs must be positive".into(),
            ));
        }
        if self.heartbeat_interval_secs == 0
            || self.heartbeat_interval_secs >= self.heartbeat_ttl_secs
        {
            return Err(Error::InvalidInput(
                "heartbeat_interval_secs must be > 0 and strictly less than heartbeat_ttl_secs"
                    .into(),
            ));
        }
        if self.lease_renew_interval_secs == 0
            || self.lease_renew_interval_secs >= self.lease_ttl_secs
        {
            return Err(Error::InvalidInput(
                "lease_renew_interval_secs must be > 0 and strictly less than lease_ttl_secs"
                    .into(),
            ));
        }
        if self.poll_interval_ms < MIN_POLL_INTERVAL_MS {
            return Err(Error::InvalidInput(format!(
                "poll_interval_ms must be at least {MIN_POLL_INTERVAL_MS}"
            )));
        }
        if self.oracle_concurrency_limit == 0 || self.doris_concurrency_limit == 0 {
            return Err(Error::InvalidInput(
                "oracle_concurrency_limit and doris_concurrency_limit must be > 0".into(),
            ));
        }
        if self.datainit_concurrency_limit == 0 {
            return Err(Error::InvalidInput(
                "datainit_concurrency_limit must be > 0".into(),
            ));
        }
        if self.doris_write_concurrency_limit == 0 {
            return Err(Error::InvalidInput(
                "doris_write_concurrency_limit must be > 0".into(),
            ));
        }

        match self.coordination.mode {
            CoordMode::Local => {}
            CoordMode::Pg => {
                validate_secret_ref(&self.coordination.pg_url_secret_ref)?;
                if self.coordination.pg_max_connections == 0 {
                    return Err(Error::InvalidInput(
                        "coordination.pg_max_connections must be > 0".into(),
                    ));
                }
            }
            CoordMode::K8s | CoordMode::S3 => {
                let k = &self.coordination.k8s;
                if k.namespace.trim().is_empty() || k.lease_name.trim().is_empty() {
                    return Err(Error::InvalidInput(
                        "coordination.k8s namespace and lease_name are required".into(),
                    ));
                }
                if k.renew_deadline_secs == 0 || k.renew_deadline_secs >= k.lease_duration_secs {
                    return Err(Error::InvalidInput(
                        "coordination.k8s renew_deadline_secs must be > 0 and < lease_duration_secs"
                            .into(),
                    ));
                }
                if k.retry_period_secs == 0 || k.retry_period_secs >= k.renew_deadline_secs {
                    return Err(Error::InvalidInput(
                        "coordination.k8s retry_period_secs must be > 0 and < renew_deadline_secs"
                            .into(),
                    ));
                }
                if k.rpc_bind.trim().is_empty() {
                    return Err(Error::InvalidInput(
                        "coordination.k8s.rpc_bind is required".into(),
                    ));
                }
                validate_secret_ref(&k.rpc_secret_ref)?;
            }
        }

        for m in [&self.meta_store.mode, &self.meta_store.audit_mode]
            .into_iter()
            .flatten()
        {
            if dse_server::store_select::MetaStoreMode::parse(m)?
                == dse_server::store_select::MetaStoreMode::Sqlite
                && self.coordination.mode != CoordMode::Local
            {
                return Err(Error::InvalidInput(
                    "sqlite requires local coordination".into(),
                ));
            }
        }

        match self.state_store.mode {
            StateStoreMode::Local => {}
            StateStoreMode::Sqlite => {
                if self.coordination.mode != CoordMode::Local
                    || self
                        .meta_store
                        .sqlite_path
                        .as_deref()
                        .is_none_or(|p| p.trim().is_empty())
                {
                    return Err(Error::InvalidInput(
                        "sqlite state requires local coordination and DSE_SQLITE_PATH".into(),
                    ));
                }
            }
            StateStoreMode::Pg => {
                validate_secret_ref(&self.state_store.pg_url_secret_ref)?;
            }
            StateStoreMode::Doris => {
                let d = &self.state_store.doris;
                if d.host.trim().is_empty() || d.port == 0 {
                    return Err(Error::InvalidInput(
                        "state_store.doris host and port are required".into(),
                    ));
                }
                if d.database.trim().is_empty() || d.replication_num == 0 {
                    return Err(Error::InvalidInput(
                        "state_store.doris database and positive replication_num are required"
                            .into(),
                    ));
                }
                if let Some(ref sref) = d.password_secret_ref
                    && !sref.trim().is_empty()
                {
                    validate_secret_ref(sref)?;
                }
            }
            StateStoreMode::S3 => {
                let s = &self.state_store.s3;
                if s.endpoint.trim().is_empty() || s.bucket.trim().is_empty() {
                    return Err(Error::InvalidInput(
                        "state_store.s3 endpoint and bucket are required".into(),
                    ));
                }
                if s.retention == 0 {
                    return Err(Error::InvalidInput(
                        "state_store.s3.retention must be > 0".into(),
                    ));
                }
                validate_secret_ref(&s.access_key_secret_ref)?;
                validate_secret_ref(&s.secret_key_secret_ref)?;
            }
        }

        if let Some(d) = self.doris_pipeline.as_ref() {
            d.bucket_policy()?;
        }

        if let Some(ms) = self.doris_pipeline.as_ref().and_then(|d| d.max_wait_ms) {
            dse_core::batching::validate_max_wait_ms(ms)?;
        }

        for ch in &self.notifications {
            ch.validate()?;
        }

        Ok(())
    }

    pub fn shutdown_deadline(&self) -> Duration {
        Duration::from_secs(self.shutdown_deadline_secs)
    }

    pub fn heartbeat_interval(&self) -> Duration {
        Duration::from_secs(self.heartbeat_interval_secs)
    }

    pub fn heartbeat_ttl(&self) -> Duration {
        Duration::from_secs(self.heartbeat_ttl_secs)
    }

    pub fn lease_ttl(&self) -> Duration {
        Duration::from_secs(self.lease_ttl_secs)
    }

    pub fn lease_renew_interval(&self) -> Duration {
        Duration::from_secs(self.lease_renew_interval_secs)
    }

    pub fn poll_interval(&self) -> Duration {
        Duration::from_millis(self.poll_interval_ms)
    }
}

fn parse_u64(name: &str, raw: &str) -> Result<u64> {
    raw.parse::<u64>()
        .map_err(|_| Error::InvalidInput(format!("invalid integer for {name}: '{raw}'")))
}

fn parse_u16(name: &str, raw: &str) -> Result<u16> {
    raw.parse::<u16>()
        .map_err(|_| Error::InvalidInput(format!("invalid port for {name}: '{raw}'")))
}

fn default_worker_id() -> String {
    format!("worker-{}", std::process::id())
}

fn default_host() -> String {
    "127.0.0.1".into()
}

fn default_capabilities() -> Vec<String> {
    vec!["cdc".into(), "batch".into(), "full".into()]
}

fn default_health_bind() -> String {
    "127.0.0.1:8081".into()
}

fn default_shutdown_deadline_secs() -> u64 {
    30
}

fn default_heartbeat_interval_secs() -> u64 {
    5
}

fn default_heartbeat_ttl_secs() -> u64 {
    20
}

fn default_lease_ttl_secs() -> u64 {
    15
}

fn default_lease_renew_interval_secs() -> u64 {
    5
}

/// Floor for `poll_interval_ms`. The idle work-queue poll runs once per interval per worker
/// (`W / interval` coordination requests per second), so a typo such as `1` must not turn into
/// a 1000 QPS poll against PG, SQLite or the k8s/s3 leader. See "Backend load budgets" in
/// `docs/testing.md`.
pub const MIN_POLL_INTERVAL_MS: u64 = 10;

fn default_poll_interval_ms() -> u64 {
    200
}

fn default_datainit_concurrency_limit() -> usize {
    crate::pipeline_executor::DEFAULT_DATAINIT_CONCURRENCY
}

fn default_doris_concurrency_limit() -> usize {
    32
}

fn default_doris_write_concurrency_limit() -> usize {
    crate::doris_write_cap::DEFAULT_DORIS_WRITE_CONCURRENCY
}

fn default_concurrency_limit() -> usize {
    8
}

fn default_reader_concurrency() -> usize {
    4
}

fn default_doris_log_db() -> String {
    "log".into()
}

fn default_doris_raw_db() -> String {
    "raw".into()
}

fn default_doris_raw_v_db() -> String {
    "raw_v".into()
}

fn default_pg_url_secret_ref() -> String {
    "env:DSE_PG_URL".into()
}

fn default_pg_max_connections() -> u32 {
    32
}

fn default_k8s_namespace() -> String {
    "default".into()
}

fn default_k8s_lease_name() -> String {
    "dse-leader".into()
}

fn default_k8s_lease_duration_secs() -> u64 {
    15
}

fn default_k8s_renew_deadline_secs() -> u64 {
    10
}

fn default_k8s_retry_period_secs() -> u64 {
    2
}

fn default_k8s_rpc_bind() -> String {
    "127.0.0.1:18081".into()
}

fn default_k8s_rpc_secret_ref() -> String {
    "env:DSE_K8S_RPC_SECRET".into()
}

fn default_doris_host() -> String {
    "127.0.0.1".into()
}

fn default_doris_port() -> u16 {
    9030
}

fn default_doris_user() -> String {
    "root".into()
}

fn default_doris_database() -> String {
    "dse_meta".into()
}

fn default_doris_replication_num() -> u32 {
    1
}

fn default_s3_bucket() -> String {
    "dse-state".into()
}

fn default_s3_region() -> String {
    "us-east-1".into()
}

fn default_s3_access_key_ref() -> String {
    "env:DSE_S3_ACCESS_KEY".into()
}

fn default_s3_secret_key_ref() -> String {
    "env:DSE_S3_SECRET_KEY".into()
}

fn default_s3_retention() -> usize {
    10
}

fn default_true() -> bool {
    true
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;

    #[test]
    fn sqlite_state_requires_local_coordination_and_a_path() {
        let mut cfg = WorkerConfig::default();
        cfg.apply_env_with(|k| (k == "DSE_SQLITE_PATH").then(|| "dse.db".into()))
            .unwrap();
        assert_eq!(cfg.state_store.mode, StateStoreMode::Sqlite);
        cfg.validate().unwrap();
        cfg.coordination.mode = CoordMode::Pg;
        assert!(cfg.validate().is_err());
        cfg.coordination.mode = CoordMode::Local;
        cfg.meta_store.sqlite_path = None;
        assert!(cfg.validate().is_err());
        assert_eq!(StateStoreMode::parse("sqlite").unwrap().as_str(), "sqlite");
    }

    #[test]
    fn parses_yaml_and_applies_env_overrides() {
        let yaml = r#"
worker_id: worker-yaml
health_bind: "127.0.0.1:18081"
shutdown_deadline_secs: 45
coordination:
  mode: k8s
  k8s:
    namespace: dse-prod
    lease_name: dse-leader
    lease_duration_secs: 20
    renew_deadline_secs: 12
    retry_period_secs: 3
    rpc_bind: "10.0.0.5:18081"
    rpc_secret_ref: "file:/run/secrets/rpc_token"
state_store:
  mode: s3
  s3:
    endpoint: "http://minio.corp.local:9000"
    bucket: dse-state
    region: us-east-1
    path_style: true
    access_key_secret_ref: "env:DSE_S3_ACCESS_KEY"
    secret_key_secret_ref: "env:DSE_S3_SECRET_KEY"
tables:
  - lot_hist
"#;
        let mut cfg = WorkerConfig::from_yaml_str(yaml).unwrap();
        assert_eq!(cfg.worker_id, "worker-yaml");
        assert_eq!(cfg.coordination.mode, CoordMode::K8s);
        assert_eq!(cfg.state_store.mode, StateStoreMode::S3);
        cfg.validate().unwrap();

        let env = HashMap::from([
            ("POD_NAME", "dse-worker-pod-0"),
            ("POD_IP", "10.244.1.9"),
            ("DSE_COORD_MODE", "pg"),
            ("DSE_STATE_STORE_MODE", "pg"),
            ("DSE_WORKER_HEALTH_BIND", "10.244.1.9:8081"),
            ("DSE_WORKER_SHUTDOWN_DEADLINE_SECS", "90"),
            ("DSE_WORKER_ORACLE_CONCURRENCY_LIMIT", "12"),
            ("DSE_WORKER_DORIS_CONCURRENCY_LIMIT", "14"),
            ("DSE_WORKER_DATAINIT_CONCURRENCY_LIMIT", "3"),
            ("DSE_PG_MAX_CONNECTIONS", "16"),
            ("DSE_DORIS_MYSQL_HOST", "127.0.0.1"),
            ("DSE_PIPELINE_POLL_INTERVAL_MS", "2500"),
            ("DSE_PIPELINE_CONTROL_POLL_MS", "3000"),
            ("DSE_PIPELINE_CHECKPOINT_INTERVAL_SECS", "5"),
            ("DSE_PIPELINE_MAX_WAIT_MS", "1500"),
            ("DSE_PIPELINE_AIMD_FLOOR_RETRIES", "5"),
            ("DSE_PIPELINE_AIMD_FLOOR_BACKOFF_SECS", "7"),
            ("DSE_PIPELINE_OOM_COOLDOWN_SECS", "90"),
            ("DSE_PIPELINE_OOM_MAX_PAUSES", "7"),
            ("DSE_PIPELINE_ADAPTIVE_FLUSH", "false"),
            ("DSE_PIPELINE_SNAPSHOT_GSS", "false"),
        ]);
        cfg.apply_env_with(|k| env.get(k).map(|s| (*s).to_string()))
            .unwrap();
        assert_eq!(cfg.worker_id, "dse-worker-pod-0");
        assert_eq!(cfg.host, "10.244.1.9");
        assert_eq!(cfg.coordination.mode, CoordMode::Pg);
        assert_eq!(cfg.state_store.mode, StateStoreMode::Pg);
        assert_eq!(cfg.health_bind, "10.244.1.9:8081");
        assert_eq!(cfg.shutdown_deadline_secs, 90);
        assert_eq!(cfg.oracle_concurrency_limit, 12);
        assert_eq!(cfg.doris_concurrency_limit, 14);
        assert_eq!(cfg.datainit_concurrency_limit, 3);
        assert_eq!(cfg.coordination.pg_max_connections, 16);
        let dp = cfg.doris_pipeline.as_ref().unwrap();
        assert_eq!(dp.poll_interval_ms, Some(2500));
        assert_eq!(dp.control_poll_ms, Some(3000));
        assert_eq!(dp.checkpoint_interval_secs, Some(5));
        assert_eq!(dp.max_wait_ms, Some(1500));
        assert_eq!(dp.aimd_floor_retries, Some(5));
        assert_eq!(dp.aimd_floor_backoff_secs, Some(7));
        assert_eq!(dp.oom_cooldown_secs, Some(90));
        assert_eq!(dp.oom_max_pauses, Some(7));
        assert!(!dp.adaptive_flush);
        assert!(!dp.snapshot_gss);
        cfg.validate().unwrap();
    }

    #[test]
    fn validation_rejects_bad_timings_and_plaintext_secrets() {
        let bad_hb = WorkerConfig {
            heartbeat_interval_secs: 20,
            heartbeat_ttl_secs: 20,
            ..Default::default()
        };
        assert!(bad_hb.validate().is_err());

        let bad_lease = WorkerConfig {
            lease_renew_interval_secs: 15,
            lease_ttl_secs: 15,
            ..Default::default()
        };
        assert!(bad_lease.validate().is_err());

        let mut bad_pg_secret = WorkerConfig::default();
        bad_pg_secret.coordination.mode = CoordMode::Pg;
        bad_pg_secret.coordination.pg_url_secret_ref =
            "postgres://user:password=raw@localhost/db".into();
        assert!(bad_pg_secret.validate().is_err());

        let mut bad_k8s = WorkerConfig::default();
        bad_k8s.coordination.mode = CoordMode::K8s;
        bad_k8s.coordination.k8s.renew_deadline_secs = 20;
        bad_k8s.coordination.k8s.lease_duration_secs = 15;
        assert!(bad_k8s.validate().is_err());

        let mut bad_s3 = WorkerConfig::default();
        bad_s3.state_store.mode = StateStoreMode::S3;
        bad_s3.state_store.s3.endpoint = String::new();
        assert!(bad_s3.validate().is_err());

        // DSE_PIPELINE_MAX_WAIT_MS validation bounds (200..=60_000 ms)
        let mut mw_cfg = WorkerConfig::default();
        mw_cfg
            .apply_env_with(|k| match k {
                "DSE_DORIS_MYSQL_HOST" => Some("127.0.0.1".into()),
                "DSE_PIPELINE_MAX_WAIT_MS" => Some("199".into()),
                _ => None,
            })
            .unwrap();
        assert!(mw_cfg.validate().is_err());

        mw_cfg.doris_pipeline.as_mut().unwrap().max_wait_ms = Some(60_001);
        assert!(mw_cfg.validate().is_err());

        mw_cfg.doris_pipeline.as_mut().unwrap().max_wait_ms = Some(200);
        assert!(mw_cfg.validate().is_ok());

        mw_cfg.doris_pipeline.as_mut().unwrap().max_wait_ms = Some(60_000);
        assert!(mw_cfg.validate().is_ok());
    }
}
