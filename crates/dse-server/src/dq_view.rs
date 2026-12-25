//! Read side of persisted DQ results and published source health, shared by the API and the
//! console. DQ results are read from the meta config store ([`ConfigStoreDqResultSink`]), so
//! every store backend serves them; every read is bounded (a page of tables, a capped ring).
use crate::web::AppState;
use dse_core::{Result, SourceHealth};
use dse_dq::{ConfigStoreDqResultSink, DQ_RESULTS_PER_TABLE, DqReport, DqResultSink};
use serde::Serialize;

/// Tables per page of the DQ list (default and maximum).
pub const DQ_PAGE_DEFAULT: usize = 50;
pub const DQ_PAGE_MAX: usize = 100;
/// Longest `summary` JSON shown in the console (the stored one is bounded separately).
pub const DQ_SUMMARY_DISPLAY_MAX: usize = 4096;

#[derive(Debug, Serialize)]
pub struct DqPage {
    pub page: usize,
    pub per_page: usize,
    pub total_tables: usize,
    /// Latest result of each check kind of the tables on this page.
    pub items: Vec<DqReport>,
}

pub fn sink(state: &AppState) -> ConfigStoreDqResultSink {
    ConfigStoreDqResultSink::new(state.config_repo.raw_store_arc())
}

/// Validate `page` (1-based) / `per_page`; `None` means out of bounds.
pub fn clamp_page(page: Option<usize>, per_page: Option<usize>) -> Option<(usize, usize)> {
    let page = page.unwrap_or(1);
    let per_page = per_page.unwrap_or(DQ_PAGE_DEFAULT);
    (page >= 1 && (1..=DQ_PAGE_MAX).contains(&per_page)).then_some((page, per_page))
}

/// Latest results for one page of the configured tables (sorted by name).
pub async fn latest_page(state: &AppState, page: usize, per_page: usize) -> Result<DqPage> {
    let mut names: Vec<String> = state
        .config_repo
        .list_tables()
        .await?
        .into_iter()
        .map(|v| v.item.name)
        .collect();
    names.sort();
    let total_tables = names.len();
    let slice: Vec<String> = names
        .into_iter()
        .skip((page - 1).saturating_mul(per_page))
        .take(per_page)
        .collect();
    let mut items = sink(state).latest_for_tables(&slice).await?;
    items.sort_by(|a, b| (&a.table, a.check_kind.as_str()).cmp(&(&b.table, b.check_kind.as_str())));
    Ok(DqPage {
        page,
        per_page,
        total_tables,
        items,
    })
}

/// Recent results of one table (at most the retained ring).
pub async fn table_history(state: &AppState, table: &str, limit: usize) -> Result<Vec<DqReport>> {
    sink(state)
        .list_for_table(table, limit.clamp(1, DQ_RESULTS_PER_TABLE))
        .await
}

/// Published health of one source, if a worker has published it.
pub async fn source_health(state: &AppState, source: &str) -> Option<SourceHealth> {
    let e = state
        .config_repo
        .raw_store()
        .get(&SourceHealth::key(source))
        .await
        .ok()??;
    serde_json::from_value(e.value).ok()
}

/// Pretty `summary` JSON capped at [`DQ_SUMMARY_DISPLAY_MAX`] bytes (on a char boundary).
pub fn summary_display(r: &DqReport) -> String {
    let mut s = serde_json::to_string_pretty(&r.summary).unwrap_or_default();
    if s.len() > DQ_SUMMARY_DISPLAY_MAX {
        let mut end = DQ_SUMMARY_DISPLAY_MAX;
        while !s.is_char_boundary(end) {
            end -= 1;
        }
        s.truncate(end);
        s.push_str(" …");
    }
    s
}
