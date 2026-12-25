//! Prometheus text exposition metrics for `dse-server`.
//!
//! Exports HTTP/auth/audit counters plus live WorkQueue depth, CDC lag, and hole gauges per table
//! (consumed by Prometheus and KEDA `ScaledObject` worker autoscaling).

use std::collections::BTreeMap;
use std::sync::RwLock;
use std::sync::atomic::{AtomicU64, Ordering};

/// Per-table live sync telemetry scraped by `/metrics`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct TableMetricRow {
    pub table: String,
    pub pending_splits: u64,
    pub leased_splits: u64,
    pub lag_seconds: Option<u64>,
    pub holes: u64,
    pub suspect_holes: u64,
    pub accept_dst_fallback_risk: bool,
    pub accept_tied_order_risk: bool,
    pub accept_late_commit_risk: bool,
}

/// Snapshot of runtime store metrics rendered alongside HTTP counters on `/metrics`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct RuntimeMetricsSnapshot {
    pub audit_entries: u64,
    pub work_queue_pending: u64,
    pub work_queue_leased: u64,
    pub tables: Vec<TableMetricRow>,
}

#[derive(Default)]
pub struct Metrics {
    http_requests: RwLock<BTreeMap<(String, String, u16), u64>>,
    login_failures: AtomicU64,
    emergency_approvals: AtomicU64,
    audit_append_failures: AtomicU64,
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

    pub fn inc_audit_append_failure(&self) {
        self.audit_append_failures.fetch_add(1, Ordering::Relaxed);
    }

    pub fn audit_append_failures(&self) -> u64 {
        self.audit_append_failures.load(Ordering::Relaxed)
    }

    /// Render counters in Prometheus text exposition format 0.0.4.
    pub fn render_prometheus(&self, audit_entries: u64) -> String {
        self.render_prometheus_with_runtime(&RuntimeMetricsSnapshot {
            audit_entries,
            ..Default::default()
        })
    }

    /// Render HTTP/audit counters plus live WorkQueue depth, lag, and hole gauges per table in
    /// Prometheus text exposition format 0.0.4.
    pub fn render_prometheus_with_runtime(&self, snap: &RuntimeMetricsSnapshot) -> String {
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
        out.push_str(
            "# HELP dse_audit_append_failures_total Audit appends that failed (high-impact operations fail closed).\n",
        );
        out.push_str("# TYPE dse_audit_append_failures_total counter\n");
        out.push_str(&format!(
            "dse_audit_append_failures_total {}\n",
            self.audit_append_failures.load(Ordering::Relaxed)
        ));
        out.push_str("# HELP dse_audit_entries_total Total append-only audit log entries.\n");
        out.push_str("# TYPE dse_audit_entries_total counter\n");
        out.push_str(&format!("dse_audit_entries_total {}\n", snap.audit_entries));

        // WorkQueue depth (cluster-wide, used by KEDA ScaledObject)
        out.push_str(
            "# HELP dse_work_queue_depth Current number of splits in WorkQueue by state.\n",
        );
        out.push_str("# TYPE dse_work_queue_depth gauge\n");
        out.push_str(&format!(
            "dse_work_queue_depth{{state=\"pending\"}} {}\n",
            snap.work_queue_pending
        ));
        out.push_str(&format!(
            "dse_work_queue_depth{{state=\"leased\"}} {}\n",
            snap.work_queue_leased
        ));

        out.push_str(
            "# HELP dse_work_queue_backlog Pending splits awaiting worker execution (KEDA scaling target).\n",
        );
        out.push_str("# TYPE dse_work_queue_backlog gauge\n");
        out.push_str(&format!(
            "dse_work_queue_backlog {}\n",
            snap.work_queue_pending
        ));

        // Per-table queue depth
        out.push_str(
            "# HELP dse_table_queue_depth Current WorkQueue splits per table and state.\n",
        );
        out.push_str("# TYPE dse_table_queue_depth gauge\n");
        for row in &snap.tables {
            let tbl = escape_label(&row.table);
            out.push_str(&format!(
                "dse_table_queue_depth{{table=\"{tbl}\",state=\"pending\"}} {}\n",
                row.pending_splits
            ));
            out.push_str(&format!(
                "dse_table_queue_depth{{table=\"{tbl}\",state=\"leased\"}} {}\n",
                row.leased_splits
            ));
        }

        // Per-table CDC lag
        out.push_str(
            "# HELP dse_table_lag_seconds Latest observed sync lag in seconds per table.\n",
        );
        out.push_str("# TYPE dse_table_lag_seconds gauge\n");
        for row in &snap.tables {
            if let Some(lag) = row.lag_seconds {
                let tbl = escape_label(&row.table);
                out.push_str(&format!("dse_table_lag_seconds{{table=\"{tbl}\"}} {lag}\n"));
            }
        }

        // Per-table open & suspect CDC holes
        out.push_str("# HELP dse_table_holes Current open CDC serial holes per table.\n");
        out.push_str("# TYPE dse_table_holes gauge\n");
        for row in &snap.tables {
            let tbl = escape_label(&row.table);
            out.push_str(&format!(
                "dse_table_holes{{table=\"{tbl}\"}} {}\n",
                row.holes
            ));
        }

        out.push_str(
            "# HELP dse_table_suspect_holes Current suspect (aged) CDC serial holes per table.\n",
        );
        out.push_str("# TYPE dse_table_suspect_holes gauge\n");
        for row in &snap.tables {
            let tbl = escape_label(&row.table);
            out.push_str(&format!(
                "dse_table_suspect_holes{{table=\"{tbl}\"}} {}\n",
                row.suspect_holes
            ));
        }

        out.push_str(
            "# HELP dse_table_dst_fallback_risk_accepted 1 when operator accepted autumn DST fall-back ordering risk on TZ-naive time-mode CDC without CDC_SCN.\n",
        );
        out.push_str("# TYPE dse_table_dst_fallback_risk_accepted gauge\n");
        for row in &snap.tables {
            let tbl = escape_label(&row.table);
            let val = u8::from(row.accept_dst_fallback_risk);
            out.push_str(&format!(
                "dse_table_dst_fallback_risk_accepted{{table=\"{tbl}\"}} {val}\n"
            ));
        }

        out.push_str(
            "# HELP dse_table_tied_order_risk_accepted 1 when operator accepted tied __seq order on a time-mode CDC created-at coarser than microseconds without CDC_SCN.\n",
        );
        out.push_str("# TYPE dse_table_tied_order_risk_accepted gauge\n");
        for row in &snap.tables {
            let tbl = escape_label(&row.table);
            let val = u8::from(row.accept_tied_order_risk);
            out.push_str(&format!(
                "dse_table_tied_order_risk_accepted{{table=\"{tbl}\"}} {val}\n"
            ));
        }

        out.push_str(
            "# HELP dse_table_late_commit_risk_accepted 1 when operator accepted BatchIncr on a NUMBER watermark without an overlap (late-committed lower values are missed).\n",
        );
        out.push_str("# TYPE dse_table_late_commit_risk_accepted gauge\n");
        for row in &snap.tables {
            let tbl = escape_label(&row.table);
            let val = u8::from(row.accept_late_commit_risk);
            out.push_str(&format!(
                "dse_table_late_commit_risk_accepted{{table=\"{tbl}\"}} {val}\n"
            ));
        }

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
    fn renders_prometheus_queue_depth_lag_and_holes_per_table() {
        let m = Metrics::new();
        m.record_http_request("GET", "/metrics", 200);
        let text = m.render_prometheus_with_runtime(&RuntimeMetricsSnapshot {
            audit_entries: 4,
            work_queue_pending: 7,
            work_queue_leased: 2,
            tables: vec![TableMetricRow {
                table: "lot_hist".into(),
                pending_splits: 7,
                leased_splits: 2,
                lag_seconds: Some(12),
                holes: 3,
                suspect_holes: 1,
                accept_dst_fallback_risk: true,
                accept_tied_order_risk: true,
                accept_late_commit_risk: true,
            }],
        });

        assert!(text.contains("dse_work_queue_depth{state=\"pending\"} 7\n"));
        assert!(text.contains("dse_work_queue_depth{state=\"leased\"} 2\n"));
        assert!(text.contains("dse_work_queue_backlog 7\n"));
        assert!(text.contains("dse_table_queue_depth{table=\"lot_hist\",state=\"pending\"} 7\n"));
        assert!(text.contains("dse_table_queue_depth{table=\"lot_hist\",state=\"leased\"} 2\n"));
        assert!(text.contains("dse_table_lag_seconds{table=\"lot_hist\"} 12\n"));
        assert!(text.contains("dse_table_holes{table=\"lot_hist\"} 3\n"));
        assert!(text.contains("dse_table_suspect_holes{table=\"lot_hist\"} 1\n"));
        assert!(text.contains("dse_table_dst_fallback_risk_accepted{table=\"lot_hist\"} 1\n"));
        assert!(text.contains("# TYPE dse_table_tied_order_risk_accepted gauge\n"));
        assert!(text.contains("dse_table_tied_order_risk_accepted{table=\"lot_hist\"} 1\n"));
        assert!(text.contains("# TYPE dse_table_late_commit_risk_accepted gauge\n"));
        assert!(text.contains("dse_table_late_commit_risk_accepted{table=\"lot_hist\"} 1\n"));
    }
}
