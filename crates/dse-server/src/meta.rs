//! Metadata column naming policies, validation, preview diffing, and revision history storage.
//!
//! Builds on [`dse_core::meta_columns`] (`MetaColumn`, `MetaColumnNames`,
//! `MetaColumnNamesRevision`) without hard-coding physical metadata column names.
//!
//! Creation-only vs renamable policy (empirically verified against Doris 4.1.5):
//! - [`MetaColumn::CdcDate`] is the `log` table's `PARTITION BY RANGE` column; Doris 4.1.5
//!   forbids `ALTER TABLE ... RENAME COLUMN` on partition columns, so it is **creation-only**.
//! - All other 21 [`MetaColumn`] variants (including `Seq`, `SerialId`, `Op`, `IsDeleted`,
//!   `JsonPayload`, etc.) are **renamable** after creation via the two-person approved
//!   `RenameMetaColumns` action executed under the exclusive table write gate.

use crate::models::SyncTableConfig;
use async_trait::async_trait;
use dse_coord_local::Local;
use dse_coord_pg::PgCoord;
use dse_core::meta_columns::{Layer, MetaColumn, MetaColumnNames, MetaColumnNamesRevision};
use dse_core::{Error, Result};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::sync::Arc;

/// Whether a metadata column may be renamed on an existing Doris table after creation.
///
/// Verified against Doris 4.1.5: partition columns (`cdc_date` on `log`) cannot be renamed
/// (`ERROR 1105: Renaming partition columns has problems, forbidden in current Doris version`),
/// whereas all other 21 metadata columns (including `seq`, which automatically updates
/// `function_column.sequence_col`) are renamable via `ALTER TABLE ... RENAME COLUMN`.
pub const fn is_renamable_after_creation(col: MetaColumn) -> bool {
    !matches!(col, MetaColumn::CdcDate)
}

/// Human-readable reason explaining why a column is creation-only, if applicable.
pub const fn creation_only_reason(col: MetaColumn) -> Option<&'static str> {
    match col {
        MetaColumn::CdcDate => {
            Some("log partition column (Doris forbids renaming partition columns)")
        }
        _ => None,
    }
}

/// Display/API row for one logical metadata column.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MetaColumnEntryView {
    pub logical_key: String,
    pub default_name: String,
    pub physical_name: String,
    pub is_overridden: bool,
    pub layers: Vec<String>,
    pub comment_tag: String,
    pub renamable: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub policy_note: Option<String>,
}

/// Build the full 22-column metadata mapping table for UI and JSON API responses.
pub fn build_column_views(effective: &MetaColumnNames) -> Vec<MetaColumnEntryView> {
    MetaColumn::ALL
        .into_iter()
        .map(|col| {
            let physical = effective.name(col).to_string();
            let default = col.default_name().to_string();
            let layers = col
                .layers()
                .iter()
                .map(|l| match l {
                    Layer::Log => "log".to_string(),
                    Layer::Raw => "raw".to_string(),
                })
                .collect();
            MetaColumnEntryView {
                logical_key: col.key().to_string(),
                is_overridden: physical != default,
                default_name: default,
                physical_name: physical,
                layers,
                comment_tag: col.comment_tag(),
                renamable: is_renamable_after_creation(col),
                policy_note: creation_only_reason(col).map(str::to_string),
            }
        })
        .collect()
}

/// One column rename entry inside a preview or approval request.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MetaRenameChange {
    pub logical_key: String,
    pub old_name: String,
    pub new_name: String,
    pub layers: Vec<String>,
    pub comment_tag: String,
}

/// Pre-submission preview of renaming metadata columns on an existing table.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MetaRenamePreview {
    pub table: String,
    pub from_version: u64,
    pub to_version: u64,
    pub reason: String,
    pub changes: Vec<MetaRenameChange>,
    pub next_names: MetaColumnNames,
}

/// Parse `(logical_key, physical_name)` pairs into a validated [`MetaColumnNames`].
/// If `base` is provided, the pairs are overlaid on top of `base` (keeping unspecified overrides).
pub fn apply_override_pairs(
    pairs: &[(String, String)],
    base: Option<&MetaColumnNames>,
) -> Result<MetaColumnNames> {
    let mut map: BTreeMap<MetaColumn, String> =
        base.map(|b| b.overrides().clone()).unwrap_or_default();

    for (raw_key, raw_name) in pairs {
        let key = raw_key.trim();
        let name = raw_name.trim();
        let col = MetaColumn::from_key(key)
            .ok_or_else(|| Error::InvalidInput(format!("unknown metadata column key '{key}'")))?;
        if name.is_empty() || name == col.default_name() {
            map.remove(&col);
        } else {
            map.insert(col, name.to_string());
        }
    }
    MetaColumnNames::with_overrides(map)
}

/// Parse newline- or comma-separated `key=physical_name` override assignments from HTML forms.
/// Blank lines and `#` comments are ignored.
pub fn parse_overrides_text(text: &str, base: Option<&MetaColumnNames>) -> Result<MetaColumnNames> {
    let mut pairs = Vec::new();
    for raw_line in text.lines() {
        let line = raw_line.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        for part in line.split(',') {
            let item = part.trim();
            if item.is_empty() {
                continue;
            }
            let Some((k, v)) = item.split_once('=') else {
                return Err(Error::InvalidInput(format!(
                    "invalid metadata override '{item}': expected 'logical_key=physical_name'"
                )));
            };
            pairs.push((k.trim().to_string(), v.trim().to_string()));
        }
    }
    apply_override_pairs(&pairs, base)
}

/// Validate a proposed metadata column rename against an existing table's source columns and
/// Doris creation-only constraints, returning the exact diff.
pub fn validate_table_rename(
    table: &SyncTableConfig,
    next: &MetaColumnNames,
    reason: &str,
) -> Result<MetaRenamePreview> {
    let clean_reason = reason.trim();
    if clean_reason.is_empty() {
        return Err(Error::InvalidInput("reason is required".into()));
    }
    let src_cols = table.all_source_columns();
    let src_refs: Vec<&str> = src_cols.iter().map(String::as_str).collect();
    next.validate(&src_refs)?;

    let diffs = table.meta_columns.diff(next);
    if diffs.is_empty() {
        return Err(Error::InvalidInput(
            "no metadata column changes requested".into(),
        ));
    }

    let mut changes = Vec::with_capacity(diffs.len());
    for (col, old_name, new_name) in diffs {
        if !is_renamable_after_creation(col) {
            let why = creation_only_reason(col).unwrap_or("creation-only column");
            return Err(Error::InvalidInput(format!(
                "metadata column '{}' ('{}' -> '{}') is creation-only ({why}) and cannot be renamed after table creation",
                col.key(),
                old_name,
                new_name
            )));
        }
        let layers = col
            .layers()
            .iter()
            .map(|l| match l {
                Layer::Log => "log".to_string(),
                Layer::Raw => "raw".to_string(),
            })
            .collect();
        changes.push(MetaRenameChange {
            logical_key: col.key().to_string(),
            old_name,
            new_name,
            layers,
            comment_tag: col.comment_tag(),
        });
    }

    let from_version = table.meta_columns_version.max(1);
    Ok(MetaRenamePreview {
        table: table.name.clone(),
        from_version,
        to_version: from_version.saturating_add(1),
        reason: clean_reason.to_string(),
        changes,
        next_names: next.clone(),
    })
}

/// Format overrides cleanly as `key=physical` lines for HTML form defaults.
pub fn format_overrides_lines(names: &MetaColumnNames) -> String {
    names
        .overrides()
        .iter()
        .map(|(col, phys)| format!("{}={phys}", col.key()))
        .collect::<Vec<_>>()
        .join("\n")
}

/// Append-only persistence contract for [`MetaColumnNamesRevision`] history.
#[async_trait]
pub trait MetaRevisionStore: Send + Sync {
    async fn append(&self, rev: &MetaColumnNamesRevision) -> Result<()>;
    async fn list(&self, table: &str) -> Result<Vec<MetaColumnNamesRevision>>;
}

/// Local in-memory [`MetaRevisionStore`] backed by [`dse_coord_local::Local`].
#[derive(Clone)]
pub struct LocalMetaRevisionStore(pub Arc<Local>);

#[async_trait]
impl MetaRevisionStore for LocalMetaRevisionStore {
    async fn append(&self, rev: &MetaColumnNamesRevision) -> Result<()> {
        self.0.append_meta_revision(rev).await
    }

    async fn list(&self, table: &str) -> Result<Vec<MetaColumnNamesRevision>> {
        self.0.list_meta_revisions(table).await
    }
}

/// PostgreSQL [`MetaRevisionStore`] backed by [`dse_coord_pg::PgCoord`] (`dse_meta_column_revision`).
#[derive(Clone)]
pub struct PgMetaRevisionStore(pub PgCoord);

#[async_trait]
impl MetaRevisionStore for PgMetaRevisionStore {
    async fn append(&self, rev: &MetaColumnNamesRevision) -> Result<()> {
        self.0.append_meta_revision(rev).await
    }

    async fn list(&self, table: &str) -> Result<Vec<MetaColumnNamesRevision>> {
        self.0.list_meta_revisions(table).await
    }
}

/// [`MetaRevisionStore`] on any [`ConfigStore`] (Doris, S3 and SQLite meta stores, and the
/// leader-routed store in k8s mode): one key per table, `meta:column_revisions:<table>`, holding
/// the revisions in order, appended with a compare-and-set retry.
#[derive(Clone)]
pub struct ConfigMetaRevisionStore(pub Arc<dyn dse_core::traits::ConfigStore>);

const META_REVISIONS_PREFIX: &str = "meta:column_revisions:";
const META_REVISION_CAS_RETRIES: usize = 16;

#[async_trait]
impl MetaRevisionStore for ConfigMetaRevisionStore {
    async fn append(&self, rev: &MetaColumnNamesRevision) -> Result<()> {
        let key = format!("{META_REVISIONS_PREFIX}{}", rev.table);
        for _ in 0..META_REVISION_CAS_RETRIES {
            let current = self.0.get(&key).await?;
            let mut revs: Vec<MetaColumnNamesRevision> = match &current {
                Some(e) => serde_json::from_value(e.value.clone())
                    .map_err(|e| Error::Backend(format!("bad stored revisions: {e}")))?,
                None => Vec::new(),
            };
            revs.push(rev.clone());
            let value = serde_json::to_value(&revs)
                .map_err(|e| Error::Backend(format!("encode revisions: {e}")))?;
            match self.0.put(&key, current.map(|e| e.version), value).await {
                Ok(_) => return Ok(()),
                Err(Error::Conflict) => continue,
                Err(e) => return Err(e),
            }
        }
        Err(Error::Conflict)
    }

    async fn list(&self, table: &str) -> Result<Vec<MetaColumnNamesRevision>> {
        match self
            .0
            .get(&format!("{META_REVISIONS_PREFIX}{table}"))
            .await?
        {
            Some(e) => serde_json::from_value(e.value)
                .map_err(|e| Error::Backend(format!("bad stored revisions: {e}"))),
            None => Ok(Vec::new()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample_table() -> SyncTableConfig {
        SyncTableConfig {
            name: "lot_hist".into(),
            source: "ora_mfga".into(),
            mode: "cdc".into(),
            src_table: "MFGA.LOT_HIST".into(),
            cdc_table: Some("MFGA.LOT_HIST_CDC".into()),
            uk_cols: vec!["LOT_ID".into(), "SEQ_NO".into()],
            seq_column: None,
            group_commit: "off".into(),
            two_phase_commit: false,
            paused: false,
            source_columns: vec!["QTY".into(), "STATUS".into()],
            meta_columns: MetaColumnNames::with_overrides([(MetaColumn::Seq, "dse_seq")]).unwrap(),
            meta_columns_version: 1,
            max_wait_ms: None,
            tuning: Default::default(),
            cdc_capture: Default::default(),
            accept_dst_fallback_risk: false,
            accept_tied_order_risk: false,
            accept_late_commit_risk: false,
            layout: Default::default(),
            number_overrides: Default::default(),
            key_reconcile: Default::default(),
        }
    }

    #[test]
    fn validates_rename_blocks_creation_only_and_source_collisions() {
        let tbl = sample_table();

        // Creation-only cdc_date rejected with clear explanation
        let bad_part =
            parse_overrides_text("cdc_date=dse_cdc_date", Some(&tbl.meta_columns)).unwrap();
        let err = validate_table_rename(&tbl, &bad_part, "rename partition col")
            .unwrap_err()
            .to_string();
        assert!(err.contains("creation-only"));
        assert!(err.contains("cdc_date"));

        // Source column collision rejected (case-insensitive)
        let bad_col = parse_overrides_text("op=status", Some(&tbl.meta_columns)).unwrap();
        assert!(validate_table_rename(&tbl, &bad_col, "bad collision").is_err());

        // Empty diff rejected
        assert!(validate_table_rename(&tbl, &tbl.meta_columns, "no change").is_err());

        // Valid renames succeed and return exact diff + version bump
        let good =
            parse_overrides_text("op=dse_op\nis_deleted=is_del", Some(&tbl.meta_columns)).unwrap();
        let pv = validate_table_rename(&tbl, &good, "align corporate naming").unwrap();
        assert_eq!(pv.from_version, 1);
        assert_eq!(pv.to_version, 2);
        assert_eq!(pv.changes.len(), 2);
        assert!(pv.changes.iter().any(|c| c.logical_key == "op"
            && c.old_name == "__op"
            && c.new_name == "dse_op"
            && c.comment_tag == "dse:meta=op"));
    }

    #[test]
    fn column_views_mark_overrides_and_creation_only_policy() {
        let eff = MetaColumnNames::with_overrides([(MetaColumn::Seq, "dse_seq")]).unwrap();
        let views = build_column_views(&eff);
        assert_eq!(views.len(), MetaColumn::ALL.len());
        let seq = views.iter().find(|v| v.logical_key == "seq").unwrap();
        assert!(seq.is_overridden);
        assert!(seq.renamable);
        assert_eq!(seq.physical_name, "dse_seq");
        assert_eq!(seq.comment_tag, "dse:meta=seq");

        let cdc_date = views.iter().find(|v| v.logical_key == "cdc_date").unwrap();
        assert!(!cdc_date.is_overridden);
        assert!(!cdc_date.renamable);
        assert!(cdc_date.policy_note.is_some());
    }
}
