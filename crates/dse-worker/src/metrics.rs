//! Worker Prometheus metrics (`/metrics`).
//!
//! Exposes:
//! - `dse_worker_leases_held{worker}`
//! - `dse_worker_jobs_running{worker}`
//! - `dse_worker_heartbeat_age_seconds{worker}`
//! - `dse_worker_splits_total{worker,outcome}`
//! - `dse_worker_lease_lost_total{worker}` (sticky enumerator leases and fenced work leases of
//!   this worker, plus pipeline CDC streams of this process that lost their table lease)
//! - `dse_worker_shutdown_timeout_total{worker}`
//! - `dse_batch_size_current{table}` (per-table AIMD batch size: set by an executor's
//!   enumerator tick, or reported by the CDC streams of this process through
//!   `dse_engine::ops_metrics`, which also renders `dse_aimd_backoff_total{table}` and
//!   `dse_oom_paused{table}`)
//! - `dse_schedule_overlap_total{outcome}` (`overlap_policy` decisions; see [`OverlapOutcome`])
//! - `dse_source_up{source}` (last connection/probe success per source; 1=up, 0=down)
//! - `dse_job_duration_seconds{kind}` (histogram of worker job execution durations)
//! - `dse_job_last_success_timestamp{kind,table}` (unix timestamp of last successful job)
//! - `dse_cluster_slot_limit{scope,kind}` (`configured` vs `effective` cluster-wide slot count
//!   of a `ConcurrencyLimiter` scope; they differ when workers are configured differently)

use chrono::Utc;
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, Ordering};
use std::sync::{Mutex, RwLock};
use std::time::Duration;

static ORACLE_MAX_CHECKS: AtomicU64 = AtomicU64::new(0);
static ORACLE_MAX_UNCHANGED: AtomicU64 = AtomicU64::new(0);
pub(crate) fn record_oracle_max(unchanged: bool) {
    ORACLE_MAX_CHECKS.fetch_add(1, Ordering::Relaxed);
    if unchanged {
        ORACLE_MAX_UNCHANGED.fetch_add(1, Ordering::Relaxed);
    }
}

static ORACLE_SPLITS: AtomicU64 = AtomicU64::new(0);
static ORACLE_EMPTY_SPLITS: AtomicU64 = AtomicU64::new(0);
static ORACLE_ROWS: AtomicU64 = AtomicU64::new(0);

pub(crate) fn record_oracle_split(rows: u64) {
    ORACLE_SPLITS.fetch_add(1, Ordering::Relaxed);
    ORACLE_ROWS.fetch_add(rows, Ordering::Relaxed);
    if rows == 0 {
        ORACLE_EMPTY_SPLITS.fetch_add(1, Ordering::Relaxed);
    }
}

/// `(configured, effective)` slot count per `ConcurrencyLimiter` scope used by this worker.
static CLUSTER_SLOT_LIMITS: RwLock<BTreeMap<String, (usize, usize)>> = RwLock::new(BTreeMap::new());

pub(crate) fn set_cluster_slot_limit(scope: &str, configured: usize, effective: usize) {
    let unchanged = CLUSTER_SLOT_LIMITS
        .read()
        .ok()
        .is_some_and(|m| m.get(scope) == Some(&(configured, effective)));
    if !unchanged && let Ok(mut m) = CLUSTER_SLOT_LIMITS.write() {
        m.insert(scope.to_string(), (configured, effective));
    }
}

/// `(configured, effective)` slot count of `scope`, if this worker used it.
pub fn cluster_slot_limit(scope: &str) -> Option<(usize, usize)> {
    CLUSTER_SLOT_LIMITS.read().ok()?.get(scope).copied()
}

/// `overlap_policy` decisions by this worker's scheduler, indexed by [`OverlapOutcome`].
static SCHEDULE_OVERLAP: [AtomicU64; 5] = [const { AtomicU64::new(0) }; 5];

/// What the scheduler did with a fire whose previous run was still pending or running.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OverlapOutcome {
    /// `skip`: the fire was dropped.
    Skipped = 0,
    /// `queue` (or a downgraded `cancel_old`): the fire waits for the previous run.
    Queued = 1,
    /// `cancel_old`: the previous run was still pending and was cancelled.
    CancelledPending = 2,
    /// `cancel_old` on a running job: no safe cancel point, so the fire was queued instead.
    CancelDowngraded = 3,
    /// The coordination leader is older and cannot answer the state probe (rolling upgrade):
    /// the fire was decided the pre-`overlap_policy` way (skipped only while the previous run
    /// is leased, otherwise enqueued).
    Fallback = 4,
}

impl OverlapOutcome {
    const ALL: [Self; 5] = [
        Self::Skipped,
        Self::Queued,
        Self::CancelledPending,
        Self::CancelDowngraded,
        Self::Fallback,
    ];
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Skipped => "skipped",
            Self::Queued => "queued",
            Self::CancelledPending => "cancelled_pending",
            Self::CancelDowngraded => "cancel_downgraded",
            Self::Fallback => "fallback",
        }
    }
}

pub(crate) fn record_schedule_overlap(outcome: OverlapOutcome) {
    SCHEDULE_OVERLAP[outcome as usize].fetch_add(1, Ordering::Relaxed);
}

/// Process-wide count of `outcome` (tests and `/metrics`).
pub fn schedule_overlap_total(outcome: OverlapOutcome) -> u64 {
    SCHEDULE_OVERLAP[outcome as usize].load(Ordering::Relaxed)
}

/// Last observed connection/probe health per source (`true` = 1, `false` = 0).
static SOURCE_UP: Mutex<BTreeMap<String, bool>> = Mutex::new(BTreeMap::new());

/// Record whether the latest connection or probe to `source` succeeded.
pub fn record_source_up(source: &str, up: bool) {
    SOURCE_UP
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .insert(source.to_string(), up);
}

/// Last recorded health for `source`, if any probe or connection has occurred.
pub fn source_up(source: &str) -> Option<bool> {
    SOURCE_UP
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .get(source)
        .copied()
}

const JOB_DURATION_BOUNDS: [f64; 9] = [0.1, 0.5, 1.0, 5.0, 15.0, 60.0, 300.0, 900.0, 3600.0];

#[derive(Debug, Default, Clone)]
struct JobDurationHistogram {
    buckets: [u64; 10],
    sum_secs: f64,
    count: u64,
}

impl JobDurationHistogram {
    fn observe(&mut self, secs: f64) {
        let secs = secs.max(0.0);
        let idx = JOB_DURATION_BOUNDS
            .iter()
            .position(|b| secs <= *b)
            .unwrap_or(JOB_DURATION_BOUNDS.len());
        self.buckets[idx] += 1;
        self.sum_secs += secs;
        self.count += 1;
    }
}

#[derive(Debug)]
pub struct WorkerMetrics {
    worker_id: String,
    leases_held: AtomicU64,
    jobs_running: AtomicU64,
    splits_completed: AtomicU64,
    splits_failed: AtomicU64,
    splits_failed_terminal: AtomicU64,
    lease_lost_total: AtomicU64,
    shutdown_timeout_total: AtomicU64,
    last_heartbeat_unix_ms: AtomicI64,
    ready: AtomicBool,
    aimd_batch_sizes: RwLock<BTreeMap<String, u64>>,
    job_durations: RwLock<BTreeMap<String, JobDurationHistogram>>,
    job_last_success_unix: RwLock<BTreeMap<(String, String), i64>>,
}

impl WorkerMetrics {
    pub fn new(worker_id: impl Into<String>) -> Self {
        Self {
            worker_id: worker_id.into(),
            leases_held: AtomicU64::new(0),
            jobs_running: AtomicU64::new(0),
            splits_completed: AtomicU64::new(0),
            splits_failed: AtomicU64::new(0),
            splits_failed_terminal: AtomicU64::new(0),
            lease_lost_total: AtomicU64::new(0),
            shutdown_timeout_total: AtomicU64::new(0),
            last_heartbeat_unix_ms: AtomicI64::new(0),
            ready: AtomicBool::new(false),
            aimd_batch_sizes: RwLock::new(BTreeMap::new()),
            job_durations: RwLock::new(BTreeMap::new()),
            job_last_success_unix: RwLock::new(BTreeMap::new()),
        }
    }

    pub fn set_ready(&self, ready: bool) {
        self.ready.store(ready, Ordering::SeqCst);
    }

    pub fn is_ready(&self) -> bool {
        self.ready.load(Ordering::SeqCst)
    }

    pub fn set_leases_held(&self, n: u64) {
        self.leases_held.store(n, Ordering::Relaxed);
    }

    pub fn leases_held(&self) -> u64 {
        self.leases_held.load(Ordering::Relaxed)
    }

    pub fn inc_jobs_running(&self) {
        self.jobs_running.fetch_add(1, Ordering::Relaxed);
    }

    pub fn dec_jobs_running(&self) {
        self.jobs_running.fetch_sub(1, Ordering::Relaxed);
    }

    pub fn jobs_running(&self) -> u64 {
        self.jobs_running.load(Ordering::Relaxed)
    }

    pub fn inc_splits_completed(&self) {
        self.splits_completed.fetch_add(1, Ordering::Relaxed);
    }

    pub fn inc_splits_failed(&self) {
        self.splits_failed.fetch_add(1, Ordering::Relaxed);
    }

    pub fn inc_splits_failed_terminal(&self) {
        self.splits_failed_terminal.fetch_add(1, Ordering::Relaxed);
    }

    pub fn splits_failed_terminal(&self) -> u64 {
        self.splits_failed_terminal.load(Ordering::Relaxed)
    }

    pub fn inc_lease_lost(&self) {
        self.lease_lost_total.fetch_add(1, Ordering::Relaxed);
    }

    /// Lease losses counted here plus CDC streams of this process that lost their lease.
    pub fn lease_lost_total(&self) -> u64 {
        self.lease_lost_total
            .load(Ordering::Relaxed)
            .saturating_add(dse_engine::ops_metrics::stream_lease_lost_total())
    }

    pub fn inc_shutdown_timeout(&self) {
        self.shutdown_timeout_total.fetch_add(1, Ordering::Relaxed);
    }

    pub fn record_heartbeat(&self) {
        self.last_heartbeat_unix_ms
            .store(Utc::now().timestamp_millis(), Ordering::Relaxed);
    }

    pub fn heartbeat_age_seconds(&self) -> f64 {
        let last = self.last_heartbeat_unix_ms.load(Ordering::Relaxed);
        if last <= 0 {
            return -1.0;
        }
        let now = Utc::now().timestamp_millis();
        (now.saturating_sub(last).max(0) as f64) / 1000.0
    }

    pub fn set_aimd_batch_size(&self, table: &str, size: u64) {
        if let Ok(mut guard) = self.aimd_batch_sizes.write() {
            guard.insert(table.to_string(), size);
        }
    }

    pub fn remove_aimd_batch_size(&self, table: &str) {
        if let Ok(mut guard) = self.aimd_batch_sizes.write() {
            guard.remove(table);
        }
    }

    /// Observe the wall-clock duration of a finished worker job of `kind`.
    pub fn observe_job_duration(&self, kind: &str, duration: Duration) {
        if let Ok(mut guard) = self.job_durations.write() {
            guard
                .entry(kind.to_string())
                .or_default()
                .observe(duration.as_secs_f64());
        }
    }

    /// Record the unix timestamp (seconds) of the last successful worker job for `(kind, table)`.
    pub fn record_job_last_success(&self, kind: &str, table: &str, unix_secs: i64) {
        if let Ok(mut guard) = self.job_last_success_unix.write() {
            guard.insert((kind.to_string(), table.to_string()), unix_secs);
        }
    }

    pub fn render_prometheus(&self) -> String {
        let w = escape_label(&self.worker_id);
        let mut out = String::with_capacity(1024);

        out.push_str("# HELP dse_worker_leases_held Number of sticky Enumerator leases held by this worker.\n");
        out.push_str("# TYPE dse_worker_leases_held gauge\n");
        out.push_str(&format!(
            "dse_worker_leases_held{{worker=\"{w}\"}} {}\n",
            self.leases_held()
        ));

        out.push_str("# HELP dse_worker_jobs_running Number of splits or enumerator ticks currently running.\n");
        out.push_str("# TYPE dse_worker_jobs_running gauge\n");
        out.push_str(&format!(
            "dse_worker_jobs_running{{worker=\"{w}\"}} {}\n",
            self.jobs_running()
        ));

        out.push_str("# HELP dse_worker_heartbeat_age_seconds Seconds elapsed since last successful WorkerRegistry heartbeat.\n");
        out.push_str("# TYPE dse_worker_heartbeat_age_seconds gauge\n");
        out.push_str(&format!(
            "dse_worker_heartbeat_age_seconds{{worker=\"{w}\"}} {:.3}\n",
            self.heartbeat_age_seconds()
        ));

        out.push_str("# HELP dse_worker_splits_total Total Reader splits processed by outcome.\n");
        out.push_str("# TYPE dse_worker_splits_total counter\n");
        out.push_str(&format!(
            "dse_worker_splits_total{{worker=\"{w}\",outcome=\"completed\"}} {}\n",
            self.splits_completed.load(Ordering::Relaxed)
        ));
        out.push_str(&format!(
            "dse_worker_splits_total{{worker=\"{w}\",outcome=\"failed\"}} {}\n",
            self.splits_failed.load(Ordering::Relaxed)
        ));
        out.push_str(&format!(
            "dse_worker_splits_total{{worker=\"{w}\",outcome=\"failed_terminal\"}} {}\n",
            self.splits_failed_terminal.load(Ordering::Relaxed)
        ));
        out.push_str(
            "# HELP dse_worker_work_items_failed_total Total work items transitioned to terminal Failed state.\n",
        );
        out.push_str("# TYPE dse_worker_work_items_failed_total counter\n");
        out.push_str(&format!(
            "dse_worker_work_items_failed_total{{worker=\"{w}\"}} {}\n",
            self.splits_failed_terminal.load(Ordering::Relaxed)
        ));

        out.push_str(
            "# HELP dse_worker_lease_lost_total Total Enumerator leases lost or fenced.\n",
        );
        out.push_str("# TYPE dse_worker_lease_lost_total counter\n");
        out.push_str(&format!(
            "dse_worker_lease_lost_total{{worker=\"{w}\"}} {}\n",
            self.lease_lost_total()
        ));

        out.push_str(
            "# HELP dse_worker_shutdown_timeout_total Total graceful shutdown deadline timeouts.\n",
        );
        out.push_str("# TYPE dse_worker_shutdown_timeout_total counter\n");
        out.push_str(&format!(
            "dse_worker_shutdown_timeout_total{{worker=\"{w}\"}} {}\n",
            self.shutdown_timeout_total.load(Ordering::Relaxed)
        ));

        let mut sizes = self
            .aimd_batch_sizes
            .read()
            .map(|g| g.clone())
            .unwrap_or_default();
        sizes.extend(dse_engine::ops_metrics::aimd_batch_sizes());
        if !sizes.is_empty() {
            out.push_str(
                "# HELP dse_batch_size_current Current AIMD batch size reported per sync table.\n",
            );
            out.push_str("# TYPE dse_batch_size_current gauge\n");
            for (tbl, size) in &sizes {
                out.push_str(&format!(
                    "dse_batch_size_current{{table=\"{}\"}} {size}\n",
                    escape_label(tbl)
                ));
            }
        }

        out.push_str(&format!("# TYPE dse_oracle_splits_total counter\ndse_oracle_splits_total {}\n# TYPE dse_oracle_empty_splits_total counter\ndse_oracle_empty_splits_total {}\n# TYPE dse_oracle_rows_total counter\ndse_oracle_rows_total {}\n", ORACLE_SPLITS.load(Ordering::Relaxed), ORACLE_EMPTY_SPLITS.load(Ordering::Relaxed), ORACLE_ROWS.load(Ordering::Relaxed)));
        out.push_str(&format!("# TYPE dse_oracle_max_checks_total counter\ndse_oracle_max_checks_total {}\n# TYPE dse_oracle_max_unchanged_total counter\ndse_oracle_max_unchanged_total {}\n", ORACLE_MAX_CHECKS.load(Ordering::Relaxed), ORACLE_MAX_UNCHANGED.load(Ordering::Relaxed)));
        out.push_str("# HELP dse_schedule_overlap_total Scheduled fires that met a still pending or running previous run, by overlap_policy outcome.\n");
        out.push_str("# TYPE dse_schedule_overlap_total counter\n");
        for o in OverlapOutcome::ALL {
            out.push_str(&format!(
                "dse_schedule_overlap_total{{outcome=\"{}\"}} {}\n",
                o.as_str(),
                schedule_overlap_total(o)
            ));
        }

        out.push_str(
            "# HELP dse_source_up Whether the last connection or probe to an Oracle source succeeded (1=up, 0=down).\n",
        );
        out.push_str("# TYPE dse_source_up gauge\n");
        let sources: Vec<(String, bool)> = SOURCE_UP
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .iter()
            .map(|(k, v)| (k.clone(), *v))
            .collect();
        for (src, up) in sources {
            out.push_str(&format!(
                "dse_source_up{{source=\"{}\"}} {}\n",
                escape_label(&src),
                if up { 1 } else { 0 }
            ));
        }

        out.push_str(
            "# HELP dse_job_duration_seconds Duration of worker job executions by kind.\n",
        );
        out.push_str("# TYPE dse_job_duration_seconds histogram\n");
        if let Ok(guard) = self.job_durations.read() {
            for (kind, h) in guard.iter() {
                let k = escape_label(kind);
                let mut cumulative = 0u64;
                for (i, count) in h.buckets.iter().enumerate() {
                    cumulative += *count;
                    let le = JOB_DURATION_BOUNDS
                        .get(i)
                        .map_or_else(|| "+Inf".to_string(), |b| b.to_string());
                    out.push_str(&format!(
                        "dse_job_duration_seconds_bucket{{kind=\"{k}\",le=\"{le}\"}} {cumulative}\n"
                    ));
                }
                out.push_str(&format!(
                    "dse_job_duration_seconds_sum{{kind=\"{k}\"}} {:.6}\n",
                    h.sum_secs
                ));
                out.push_str(&format!(
                    "dse_job_duration_seconds_count{{kind=\"{k}\"}} {}\n",
                    h.count
                ));
            }
        }

        out.push_str(
            "# HELP dse_job_last_success_timestamp Unix timestamp of the last successful worker job by kind and table.\n",
        );
        out.push_str("# TYPE dse_job_last_success_timestamp gauge\n");
        if let Ok(guard) = self.job_last_success_unix.read() {
            for ((kind, table), ts) in guard.iter() {
                out.push_str(&format!(
                    "dse_job_last_success_timestamp{{kind=\"{}\",table=\"{}\"}} {ts}\n",
                    escape_label(kind),
                    escape_label(table)
                ));
            }
        }

        if let Ok(limits) = CLUSTER_SLOT_LIMITS.read()
            && !limits.is_empty()
        {
            out.push_str("# HELP dse_cluster_slot_limit Cluster-wide slot count of a concurrency scope: configured on this worker and effective (stored in the coordination store).\n");
            out.push_str("# TYPE dse_cluster_slot_limit gauge\n");
            for (scope, (configured, effective)) in limits.iter() {
                let scope = escape_label(scope);
                out.push_str(&format!(
                    "dse_cluster_slot_limit{{scope=\"{scope}\",kind=\"configured\"}} {configured}\ndse_cluster_slot_limit{{scope=\"{scope}\",kind=\"effective\"}} {effective}\n"
                ));
            }
        }
        out.push_str(&dse_engine::timing::render_prometheus());
        out
    }
}

fn escape_label(s: &str) -> String {
    s.replace('\\', "\\\\")
        .replace('"', "\\\"")
        .replace('\n', "\\n")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn renders_source_up_and_job_metrics() {
        let m = WorkerMetrics::new("w-test");
        record_source_up("ora_mfga_unit", true);
        assert_eq!(source_up("ora_mfga_unit"), Some(true));
        record_source_up("ora_mfgb_unit", false);
        assert_eq!(source_up("ora_mfgb_unit"), Some(false));

        m.observe_job_duration("batch_incr", Duration::from_millis(250));
        m.observe_job_duration("batch_incr", Duration::from_secs(3));
        m.record_job_last_success("batch_incr", "orders", 1_700_000_000);

        let text = m.render_prometheus();
        assert!(text.contains("# TYPE dse_source_up gauge\n"));
        assert!(text.contains("dse_source_up{source=\"ora_mfga_unit\"} 1\n"));
        assert!(text.contains("dse_source_up{source=\"ora_mfgb_unit\"} 0\n"));

        assert!(text.contains("# TYPE dse_job_duration_seconds histogram\n"));
        assert!(
            text.contains("dse_job_duration_seconds_bucket{kind=\"batch_incr\",le=\"0.1\"} 0\n")
        );
        assert!(
            text.contains("dse_job_duration_seconds_bucket{kind=\"batch_incr\",le=\"0.5\"} 1\n")
        );
        assert!(text.contains("dse_job_duration_seconds_bucket{kind=\"batch_incr\",le=\"5\"} 2\n"));
        assert!(
            text.contains("dse_job_duration_seconds_bucket{kind=\"batch_incr\",le=\"+Inf\"} 2\n")
        );
        assert!(text.contains("dse_job_duration_seconds_count{kind=\"batch_incr\"} 2\n"));

        assert!(text.contains("# TYPE dse_job_last_success_timestamp gauge\n"));
        assert!(text.contains(
            "dse_job_last_success_timestamp{kind=\"batch_incr\",table=\"orders\"} 1700000000\n"
        ));
    }
}
