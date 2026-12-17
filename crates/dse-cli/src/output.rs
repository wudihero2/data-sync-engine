//! Output formatting helpers: aligned ASCII tables, JSON, and YAML config diffs.

use serde::Serialize;
use serde_json::Value;
use std::io::Write;

/// Render a simple column-aligned table to `out`.
pub fn write_table(
    out: &mut dyn Write,
    headers: &[&str],
    rows: &[Vec<String>],
) -> std::io::Result<()> {
    let mut widths: Vec<usize> = headers.iter().map(|h| h.chars().count()).collect();
    for row in rows {
        for (i, cell) in row.iter().enumerate() {
            if let Some(w) = widths.get_mut(i) {
                *w = (*w).max(cell.chars().count());
            }
        }
    }

    write_row(
        out,
        &headers.iter().map(|s| (*s).to_string()).collect::<Vec<_>>(),
        &widths,
    )?;
    let sep: Vec<String> = widths.iter().map(|&w| "-".repeat(w.max(1))).collect();
    write_row(out, &sep, &widths)?;
    for row in rows {
        write_row(out, row, &widths)?;
    }
    Ok(())
}

fn write_row(out: &mut dyn Write, cols: &[String], widths: &[usize]) -> std::io::Result<()> {
    for (i, col) in cols.iter().enumerate() {
        if i > 0 {
            write!(out, "  ")?;
        }
        let w = widths.get(i).copied().unwrap_or(0);
        let pad = w.saturating_sub(col.chars().count());
        write!(out, "{col}")?;
        if i + 1 < cols.len() {
            for _ in 0..pad {
                write!(out, " ")?;
            }
        }
    }
    writeln!(out)
}

/// Render a serializable value as pretty-printed JSON.
pub fn write_json<T: Serialize>(out: &mut dyn Write, value: &T) -> std::io::Result<()> {
    let s = serde_json::to_string_pretty(value)
        .map_err(|e| std::io::Error::other(format!("json encode failed: {e}")))?;
    writeln!(out, "{s}")
}

/// Format a concise field-level summary for an updated config object.
pub fn summarize_json_diff(before: Option<&Value>, after: &Value) -> String {
    let Some(Value::Object(b_map)) = before else {
        return "new".into();
    };
    let Value::Object(a_map) = after else {
        return "changed".into();
    };
    let mut changed = Vec::new();
    for (k, a_val) in a_map {
        if b_map.get(k) != Some(a_val) {
            changed.push(format!(
                "{k}: {} -> {}",
                b_map
                    .get(k)
                    .map(compact_val)
                    .unwrap_or_else(|| "null".into()),
                compact_val(a_val)
            ));
        }
    }
    for k in b_map.keys() {
        if !a_map.contains_key(k) {
            changed.push(format!("{k}: removed"));
        }
    }
    if changed.is_empty() {
        "unchanged".into()
    } else {
        changed.join(", ")
    }
}

fn compact_val(v: &Value) -> String {
    match v {
        Value::String(s) => s.clone(),
        other => other.to_string(),
    }
}
