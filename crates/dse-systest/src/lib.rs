//! End-to-end operator-flow system test helpers for `doris-sync-engine`.
//!
//! The live system test (`tests/operator_flow_it.rs`, gated by `--features it`) builds and runs
//! the real `dse-server`, `dse-worker`, and `dse` CLI binaries against live PostgreSQL, Oracle,
//! and Doris.

/// Extract the first `dse_tok_<hex>` API token rendered in an HTML response from `POST /tokens`.
pub fn extract_api_token_from_html(html: &str) -> Option<String> {
    let prefix = "dse_tok_";
    let start = html.find(prefix)?;
    let rest = &html[start + prefix.len()..];
    let hex_len = rest.bytes().take_while(|b| b.is_ascii_hexdigit()).count();
    if hex_len < 16 {
        return None;
    }
    Some(format!("{prefix}{}", &rest[..hex_len]))
}

/// Extract a named cookie value from an HTTP `Set-Cookie` header value.
pub fn parse_set_cookie_value(header_val: &str, name: &str) -> Option<String> {
    let first_pair = header_val.split(';').next()?.trim();
    let (k, v) = first_pair.split_once('=')?;
    if k.trim() == name {
        Some(v.trim().to_string())
    } else {
        None
    }
}

/// Parse an exact Prometheus sample line `<metric_and_labels> <value>` from text exposition output.
pub fn parse_prometheus_metric(metrics_body: &str, metric_and_labels: &str) -> Option<f64> {
    let needle = format!("{metric_and_labels} ");
    for line in metrics_body.lines() {
        if let Some(rest) = line.strip_prefix(&needle) {
            return rest.trim().parse::<f64>().ok();
        }
    }
    None
}

/// Parse `dse_table_lag_seconds{table="<table_name>"} <value>` from Prometheus text output.
pub fn parse_table_lag_seconds(metrics_body: &str, table_name: &str) -> Option<f64> {
    parse_prometheus_metric(
        metrics_body,
        &format!("dse_table_lag_seconds{{table=\"{table_name}\"}}"),
    )
}

/// Parse the DSE backup marker stamped by `dse-sink-doris` onto `{table}__shadow` after DataInit
/// swap: `dse:backup=true table=<table> swapped_at_ms=<ms> retain_until_ms=<ms>` (canonical), or
/// the legacy `dse:backup of=<table> ...`.
pub fn parse_dse_backup_marker(comment: &str) -> Option<(String, u64, u64)> {
    let rest = comment.trim().strip_prefix("dse:backup")?;
    let mut table = None;
    let mut swapped_at_ms = None;
    let mut retain_until_ms = None;
    for part in rest.split_whitespace() {
        let (k, v) = part.split_once('=')?;
        match k {
            "of" | "table" if !v.is_empty() => table = Some(v.to_string()),
            "swapped_at_ms" => swapped_at_ms = v.parse::<u64>().ok(),
            "retain_until_ms" => retain_until_ms = v.parse::<u64>().ok(),
            _ => {}
        }
    }
    Some((table?, swapped_at_ms?, retain_until_ms?))
}

/// Summary latency statistics (in milliseconds or seconds depending on caller units).
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct LatencySummary {
    pub count: usize,
    pub min: f64,
    pub p50: f64,
    pub p95: f64,
    pub p99: f64,
    pub max: f64,
    pub mean: f64,
}

/// Compute a percentile `p` in `0.0..=100.0` from a pre-sorted non-empty slice using linear
/// interpolation between adjacent ranks.
pub fn percentile_sorted(sorted: &[f64], p: f64) -> Option<f64> {
    if sorted.is_empty() {
        return None;
    }
    let clamped = p.clamp(0.0, 100.0);
    if sorted.len() == 1 {
        return Some(sorted[0]);
    }
    let rank = (clamped / 100.0) * ((sorted.len() - 1) as f64);
    let lo = rank.floor() as usize;
    let hi = rank.ceil() as usize;
    let frac = rank - (lo as f64);
    Some(sorted[lo] + (sorted[hi] - sorted[lo]) * frac)
}

/// Compute min/p50/p95/p99/max/mean over an unsorted slice of latency samples.
pub fn summarize_latencies(samples: &[f64]) -> Option<LatencySummary> {
    if samples.is_empty() {
        return None;
    }
    let mut sorted: Vec<f64> = samples.iter().copied().filter(|v| v.is_finite()).collect();
    if sorted.is_empty() {
        return None;
    }
    sorted.sort_by(|a, b| a.total_cmp(b));
    let sum: f64 = sorted.iter().sum();
    Some(LatencySummary {
        count: sorted.len(),
        min: sorted[0],
        p50: percentile_sorted(&sorted, 50.0)?,
        p95: percentile_sorted(&sorted, 95.0)?,
        p99: percentile_sorted(&sorted, 99.0)?,
        max: *sorted.last()?,
        mean: sum / (sorted.len() as f64),
    })
}

/// Parse `VmRSS:` in KiB from Linux `/proc/<pid>/status`.
pub fn parse_proc_status_rss_kib(status_body: &str) -> Option<u64> {
    for line in status_body.lines() {
        if let Some(rest) = line.strip_prefix("VmRSS:") {
            let num = rest.split_whitespace().next()?;
            return num.parse::<u64>().ok();
        }
    }
    None
}

/// Parse total process CPU ticks (`utime + stime`, fields 14 and 15) from Linux `/proc/<pid>/stat`,
/// safely skipping process names (`comm`) containing spaces or parentheses.
pub fn parse_proc_stat_cpu_ticks(stat_body: &str) -> Option<u64> {
    let rparen = stat_body.rfind(')')?;
    let after = stat_body.get(rparen + 1..)?.trim();
    // Fields after `(comm)` start at field 3 (`state`).
    // Field 14 (`utime`) is index 11; field 15 (`stime`) is index 12.
    let mut fields = after.split_whitespace();
    let utime: u64 = fields.nth(11)?.parse().ok()?;
    let stime: u64 = fields.next()?.parse().ok()?;
    Some(utime.saturating_add(stime))
}

/// Parse `(MemTotal_kib, MemAvailable_kib)` from Linux `/proc/meminfo`.
pub fn parse_proc_meminfo_kib(meminfo_body: &str) -> Option<(u64, u64)> {
    let mut total = None;
    let mut avail = None;
    for line in meminfo_body.lines() {
        if let Some(rest) = line.strip_prefix("MemTotal:") {
            total = rest.split_whitespace().next()?.parse::<u64>().ok();
        } else if let Some(rest) = line.strip_prefix("MemAvailable:") {
            avail = rest.split_whitespace().next()?.parse::<u64>().ok();
        }
    }
    Some((total?, avail?))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_html_token_cookies_metrics_and_backup_marker() {
        let html = "<code>dse_tok_0123456789abcdef0123456789abcdef0123456789abcdef</code>";
        assert_eq!(
            extract_api_token_from_html(html).as_deref(),
            Some("dse_tok_0123456789abcdef0123456789abcdef0123456789abcdef")
        );
        assert_eq!(
            parse_set_cookie_value("dse_csrf=abc123; Path=/; SameSite=Lax", "dse_csrf").as_deref(),
            Some("abc123")
        );
        let prom = "# HELP dse_table_lag_seconds ...\n\
                    dse_table_lag_seconds{table=\"sys_orders\"} 4\n\
                    dse_table_holes{table=\"sys_orders\"} 0\n";
        assert_eq!(parse_table_lag_seconds(prom, "sys_orders"), Some(4.0));
        assert_eq!(
            parse_prometheus_metric(prom, "dse_table_holes{table=\"sys_orders\"}"),
            Some(0.0)
        );
        assert_eq!(parse_table_lag_seconds(prom, "other"), None);

        assert_eq!(
            parse_dse_backup_marker(
                "dse:backup of=sys_orders swapped_at_ms=1700000000000 retain_until_ms=1700259200000"
            ),
            Some(("sys_orders".into(), 1_700_000_000_000, 1_700_259_200_000))
        );
        assert_eq!(parse_dse_backup_marker("plain table comment"), None);
        // Canonical marker written by the sink since the archive retention work.
        assert_eq!(
            parse_dse_backup_marker(
                "dse:backup=true table=sys_orders swapped_at_ms=1797673925627 retain_until_ms=1797933125627"
            ),
            Some(("sys_orders".into(), 1_797_673_925_627, 1_797_933_125_627))
        );
    }

    #[test]
    fn summarizes_latencies_and_parses_proc_stats() {
        let samples = [100.0, 20.0, 40.0, 60.0, 80.0];
        let s = summarize_latencies(&samples).unwrap();
        assert_eq!(s.count, 5);
        assert_eq!(s.min, 20.0);
        assert_eq!(s.p50, 60.0);
        assert!((s.p95 - 96.0).abs() < 1e-9);
        assert!((s.p99 - 99.2).abs() < 1e-9);
        assert_eq!(s.max, 100.0);
        assert_eq!(s.mean, 60.0);
        assert!(summarize_latencies(&[]).is_none());

        let status =
            "Name:\tdse-worker\nState:\tS (sleeping)\nVmSize:\t204800 kB\nVmRSS:\t 42512 kB\n";
        assert_eq!(parse_proc_status_rss_kib(status), Some(42512));

        let stat = "12345 (dse worker (1)) S 1 12345 12345 0 -1 4194304 100 0 0 0 250 75 0 0 20 0 4 0 1000";
        assert_eq!(parse_proc_stat_cpu_ticks(stat), Some(325));

        let meminfo = "MemTotal:       16341336 kB\nMemFree:         2000000 kB\nMemAvailable:    7840156 kB\n";
        assert_eq!(
            parse_proc_meminfo_kib(meminfo),
            Some((16_341_336, 7_840_156))
        );
    }
}
