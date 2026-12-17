//! Prometheus text exposition metrics for `dse-server`.

use std::collections::BTreeMap;
use std::sync::RwLock;
use std::sync::atomic::{AtomicU64, Ordering};

#[derive(Default)]
pub struct Metrics {
    http_requests: RwLock<BTreeMap<(String, String, u16), u64>>,
    login_failures: AtomicU64,
    emergency_approvals: AtomicU64,
}

impl Metrics {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn record_http_request(&self, method: &str, path: &str, status: u16) {
        if let Ok(mut guard) = self.http_requests.write() {
            *guard
                .entry((method.to_string(), path.to_string(), status))
                .or_insert(0) += 1;
        }
    }

    pub fn inc_login_failure(&self) {
        self.login_failures.fetch_add(1, Ordering::Relaxed);
    }

    pub fn inc_emergency_approval(&self) {
        self.emergency_approvals.fetch_add(1, Ordering::Relaxed);
    }

    /// Render counters in Prometheus text exposition format 0.0.4.
    pub fn render_prometheus(&self, audit_entries: u64) -> String {
        let mut out = String::new();
        out.push_str("# HELP dse_http_requests_total Total HTTP requests handled by dse-server.\n");
        out.push_str("# TYPE dse_http_requests_total counter\n");
        if let Ok(guard) = self.http_requests.read() {
            for ((method, path, status), count) in guard.iter() {
                out.push_str(&format!(
                    "dse_http_requests_total{{method=\"{}\",path=\"{}\",status=\"{}\"}} {}\n",
                    escape_label(method),
                    escape_label(path),
                    status,
                    count
                ));
            }
        }
        out.push_str("# HELP dse_http_login_failures_total Total failed login attempts.\n");
        out.push_str("# TYPE dse_http_login_failures_total counter\n");
        out.push_str(&format!(
            "dse_http_login_failures_total {}\n",
            self.login_failures.load(Ordering::Relaxed)
        ));
        out.push_str(
            "# HELP dse_approvals_emergency_total Total emergency single-person executions.\n",
        );
        out.push_str("# TYPE dse_approvals_emergency_total counter\n");
        out.push_str(&format!(
            "dse_approvals_emergency_total {}\n",
            self.emergency_approvals.load(Ordering::Relaxed)
        ));
        out.push_str("# HELP dse_audit_entries_total Total append-only audit log entries.\n");
        out.push_str("# TYPE dse_audit_entries_total counter\n");
        out.push_str(&format!("dse_audit_entries_total {audit_entries}\n"));
        out
    }
}

fn escape_label(s: &str) -> String {
    s.replace('\\', "\\\\").replace('"', "\\\"")
}
