//! Worker Prometheus metrics (`/metrics`).
//!
//! Exposes:
//! - `dse_worker_leases_held{worker}`
//! - `dse_worker_jobs_running{worker}`
//! - `dse_worker_heartbeat_age_seconds{worker}`
//! - `dse_worker_splits_total{worker,outcome}`
//! - `dse_worker_lease_lost_total{worker}`
//! - `dse_worker_shutdown_timeout_total{worker}`
//! - `dse_batch_size_current{table}` (per-table AIMD batch size when available)

use chrono::Utc;
use std::collections::BTreeMap;
use std::sync::RwLock;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, Ordering};

#[derive(Debug)]
pub struct WorkerMetrics {
    worker_id: String,
    leases_held: AtomicU64,
    jobs_running: AtomicU64,
    splits_completed: AtomicU64,
    splits_failed: AtomicU64,
    lease_lost_total: AtomicU64,
    shutdown_timeout_total: AtomicU64,
    last_heartbeat_unix_ms: AtomicI64,
    ready: AtomicBool,
    aimd_batch_sizes: RwLock<BTreeMap<String, u64>>,
}

impl WorkerMetrics {
    pub fn new(worker_id: impl Into<String>) -> Self {
        Self {
            worker_id: worker_id.into(),
            leases_held: AtomicU64::new(0),
            jobs_running: AtomicU64::new(0),
            splits_completed: AtomicU64::new(0),
            splits_failed: AtomicU64::new(0),
            lease_lost_total: AtomicU64::new(0),
            shutdown_timeout_total: AtomicU64::new(0),
            last_heartbeat_unix_ms: AtomicI64::new(0),
            ready: AtomicBool::new(false),
            aimd_batch_sizes: RwLock::new(BTreeMap::new()),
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

    pub fn inc_lease_lost(&self) {
        self.lease_lost_total.fetch_add(1, Ordering::Relaxed);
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

        out.push_str(
            "# HELP dse_worker_lease_lost_total Total Enumerator leases lost or fenced.\n",
        );
        out.push_str("# TYPE dse_worker_lease_lost_total counter\n");
        out.push_str(&format!(
            "dse_worker_lease_lost_total{{worker=\"{w}\"}} {}\n",
            self.lease_lost_total.load(Ordering::Relaxed)
        ));

        out.push_str(
            "# HELP dse_worker_shutdown_timeout_total Total graceful shutdown deadline timeouts.\n",
        );
        out.push_str("# TYPE dse_worker_shutdown_timeout_total counter\n");
        out.push_str(&format!(
            "dse_worker_shutdown_timeout_total{{worker=\"{w}\"}} {}\n",
            self.shutdown_timeout_total.load(Ordering::Relaxed)
        ));

        if let Ok(guard) = self.aimd_batch_sizes.read()
            && !guard.is_empty()
        {
            out.push_str(
                "# HELP dse_batch_size_current Current AIMD batch size reported per sync table.\n",
            );
            out.push_str("# TYPE dse_batch_size_current gauge\n");
            for (tbl, size) in guard.iter() {
                out.push_str(&format!(
                    "dse_batch_size_current{{table=\"{}\"}} {size}\n",
                    escape_label(tbl)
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
