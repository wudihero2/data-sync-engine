//! What a worker knows about an Oracle source without asking Oracle again: the dictionary level
//! it resolved (`DBA_` / `ALL_` / `USER_`) and `LAST_ANALYZED` of the tables whose metadata it
//! holds. Workers publish it as `source-health:<source>` in the meta config store (no global
//! `config_version` bump) and the console source page shows it.
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

/// Key prefix of published source health entries.
pub const SOURCE_HEALTH_KEY_PREFIX: &str = "source-health:";
/// Tables listed in one entry (the most recently analysed are not favoured; the cut is by name).
pub const SOURCE_HEALTH_MAX_TABLES: usize = 500;
/// Entries older than this are shown as stale by the console.
pub const SOURCE_HEALTH_STALE_SECS: i64 = 600;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TableAnalyzed {
    pub owner: String,
    pub table: String,
    pub last_analyzed: Option<DateTime<Utc>>,
    pub num_rows: Option<u64>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SourceHealth {
    pub published_at: DateTime<Utc>,
    pub worker_id: String,
    /// Summary dictionary level: `DBA`, `ALL` or `USER` (none until a dictionary read happened).
    pub dict_level: Option<String>,
    /// Level per dictionary view (for example `Tables` -> `ALL`).
    pub dict_views: BTreeMap<String, String>,
    pub tables: Vec<TableAnalyzed>,
}

impl SourceHealth {
    pub fn key(source: &str) -> String {
        format!("{SOURCE_HEALTH_KEY_PREFIX}{source}")
    }

    /// Sort by name and cap at [`SOURCE_HEALTH_MAX_TABLES`].
    pub fn bound(mut self) -> Self {
        self.tables
            .sort_by(|a, b| (&a.owner, &a.table).cmp(&(&b.owner, &b.table)));
        self.tables.truncate(SOURCE_HEALTH_MAX_TABLES);
        self
    }

    pub fn is_stale(&self, now: DateTime<Utc>) -> bool {
        (now - self.published_at).num_seconds() > SOURCE_HEALTH_STALE_SECS
    }
}
