//! Dictionary view resolver (`DBA_` -> `ALL_` -> `USER_`) cached per source (design 1.2).

use dse_core::{Error, Result};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashMap};
use std::sync::RwLock;

/// Highest dictionary privilege tier accessible to the Oracle user for a given view.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub enum DictLevel {
    Dba,
    All,
    User,
}

impl DictLevel {
    pub const fn prefix(self) -> &'static str {
        match self {
            Self::Dba => "DBA_",
            Self::All => "ALL_",
            Self::User => "USER_",
        }
    }

    /// True if views at this level expose an `OWNER` column (`DBA_*` and `ALL_*`).
    pub const fn has_owner_column(self) -> bool {
        !matches!(self, Self::User)
    }

    /// Resolution fallback order: `DBA_` -> `ALL_` -> `USER_`.
    pub const fn probe_order() -> [Self; 3] {
        [Self::Dba, Self::All, Self::User]
    }
}

/// Oracle data dictionary views queried by `dse-source-oracle`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub enum DictView {
    Tables,
    Views,
    TabColumns,
    Indexes,
    IndColumns,
    IndExpressions,
    Constraints,
    ConsColumns,
    TabPartitions,
    TabColStatistics,
    TabHistograms,
    Extents,
    Objects,
}

impl DictView {
    pub const fn suffix(self) -> &'static str {
        match self {
            Self::Tables => "TABLES",
            Self::Views => "VIEWS",
            Self::TabColumns => "TAB_COLUMNS",
            Self::Indexes => "INDEXES",
            Self::IndColumns => "IND_COLUMNS",
            Self::IndExpressions => "IND_EXPRESSIONS",
            Self::Constraints => "CONSTRAINTS",
            Self::ConsColumns => "CONS_COLUMNS",
            Self::TabPartitions => "TAB_PARTITIONS",
            Self::TabColStatistics => "TAB_COL_STATISTICS",
            Self::TabHistograms => "TAB_HISTOGRAMS",
            Self::Extents => "EXTENTS",
            Self::Objects => "OBJECTS",
        }
    }

    /// Full view name at the given level (e.g., `ALL_TABLES`, `DBA_EXTENTS`).
    pub fn qualified_name(self, level: DictLevel) -> String {
        format!("{}{}", level.prefix(), self.suffix())
    }

    /// Levels that physically exist in Oracle for this view.
    /// Notably, Oracle has `DBA_EXTENTS` and `USER_EXTENTS`, but no `ALL_EXTENTS`.
    pub const fn candidate_levels(self) -> &'static [DictLevel] {
        match self {
            Self::Extents => &[DictLevel::Dba, DictLevel::User],
            _ => &[DictLevel::Dba, DictLevel::All, DictLevel::User],
        }
    }
}

/// Per-source dictionary level cache.
#[derive(Debug, Default)]
pub struct DictResolver {
    cache: RwLock<HashMap<DictView, DictLevel>>,
}

impl DictResolver {
    pub fn new() -> Self {
        Self::default()
    }

    /// Pre-seed a resolved level (useful for tests or restored state).
    pub fn insert_cached(&self, view: DictView, level: DictLevel) {
        if let Ok(mut guard) = self.cache.write() {
            guard.insert(view, level);
        }
    }

    /// Return cached level without querying Oracle.
    pub fn get_cached(&self, view: DictView) -> Option<DictLevel> {
        self.cache.read().ok().and_then(|g| g.get(&view).copied())
    }

    /// Snapshot all resolved dictionary views and their levels.
    pub fn cached_levels(&self) -> BTreeMap<DictView, DictLevel> {
        self.cache
            .read()
            .map(|g| g.iter().map(|(&k, &v)| (k, v)).collect())
            .unwrap_or_default()
    }

    /// Summary level suitable for displaying on the console Source page (design 1.2).
    /// Prefers `DictView::Tables` if resolved, otherwise the best level across cached views.
    pub fn summary_level(&self) -> Option<DictLevel> {
        let map = self.cached_levels();
        map.get(&DictView::Tables)
            .copied()
            .or_else(|| map.values().copied().min())
    }

    /// Resolve the highest accessible dictionary level for `view`, probing
    /// `DBA_` -> `ALL_` -> `USER_` on cache miss.
    pub fn resolve(&self, conn: &crate::OracleConn<'_>, view: DictView) -> Result<DictLevel> {
        if let Some(level) = self.get_cached(view) {
            return Ok(level);
        }

        let mut last_err = String::new();
        for &level in view.candidate_levels() {
            let name = view.qualified_name(level);
            let probe_sql = format!("SELECT 1 FROM {name} WHERE ROWNUM = 0");
            match conn.query(&probe_sql, &[]) {
                Ok(_) => {
                    self.insert_cached(view, level);
                    return Ok(level);
                }
                Err(e) => {
                    last_err = format!("{name}: {e}");
                }
            }
        }

        Err(Error::Backend(format!(
            "cannot access any dictionary view for {:?} (last error: {last_err})",
            view
        )))
    }

    /// Probe whether `DBA_EXTENTS` (or `USER_EXTENTS` if owned) is accessible.
    pub fn resolve_extents(&self, conn: &crate::OracleConn<'_>) -> Option<DictLevel> {
        self.resolve(conn, DictView::Extents).ok()
    }

    /// Resolve a view using a custom fallible probe function (unit-testable without Oracle).
    pub fn resolve_with<F>(&self, view: DictView, mut probe: F) -> Result<DictLevel>
    where
        F: FnMut(&str) -> bool,
    {
        if let Some(level) = self.get_cached(view) {
            return Ok(level);
        }
        for &level in view.candidate_levels() {
            let name = view.qualified_name(level);
            if probe(&name) {
                self.insert_cached(view, level);
                return Ok(level);
            }
        }
        Err(Error::Backend(format!(
            "no accessible dictionary view for {:?}",
            view
        )))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn falls_back_dba_to_all_to_user_and_caches() {
        let resolver = DictResolver::new();
        let mut calls = 0usize;
        let lvl = resolver
            .resolve_with(DictView::Tables, |name| {
                calls += 1;
                name == "ALL_TABLES"
            })
            .unwrap();
        assert_eq!(lvl, DictLevel::All);
        assert_eq!(calls, 2); // tried DBA_TABLES, succeeded on ALL_TABLES

        // Second call hits cache
        let lvl2 = resolver
            .resolve_with(DictView::Tables, |_| {
                calls += 1;
                true
            })
            .unwrap();
        assert_eq!(lvl2, DictLevel::All);
        assert_eq!(calls, 2);
        assert_eq!(resolver.summary_level(), Some(DictLevel::All));
    }

    #[test]
    fn extents_skips_nonexistent_all_extents() {
        let resolver = DictResolver::new();
        let mut probed = Vec::new();
        let lvl = resolver
            .resolve_with(DictView::Extents, |name| {
                probed.push(name.to_string());
                name == "USER_EXTENTS"
            })
            .unwrap();
        assert_eq!(lvl, DictLevel::User);
        assert_eq!(probed, vec!["DBA_EXTENTS", "USER_EXTENTS"]);
    }
}
