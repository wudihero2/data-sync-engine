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
/// swap: `dse:backup of=<table> swapped_at_ms=<ms> retain_until_ms=<ms>`.
pub fn parse_dse_backup_marker(comment: &str) -> Option<(String, u64, u64)> {
    let rest = comment.trim().strip_prefix("dse:backup")?;
    let mut table = None;
    let mut swapped_at_ms = None;
    let mut retain_until_ms = None;
    for part in rest.split_whitespace() {
        let (k, v) = part.split_once('=')?;
        match k {
            "of" if !v.is_empty() => table = Some(v.to_string()),
            "swapped_at_ms" => swapped_at_ms = v.parse::<u64>().ok(),
            "retain_until_ms" => retain_until_ms = v.parse::<u64>().ok(),
            _ => {}
        }
    }
    Some((table?, swapped_at_ms?, retain_until_ms?))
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
    }
}
