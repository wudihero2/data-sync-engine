//! Engine metadata columns and their user-configurable physical names.
//!
//! Every metadata column has a stable logical identity ([`MetaColumn`]) and a
//! physical column name in Doris. Users may rename any of them. The effective
//! mapping is resolved once per target table, stored in the table binding in
//! ConfigStore with a version, and written into each Doris column COMMENT as
//! `dse:meta=<logical>` so the tables describe themselves.
//!
//! Code must never hard-code a physical name such as `__seq`; it asks
//! [`MetaColumnNames::name`] for the logical column instead.

use std::collections::{BTreeMap, HashMap};

use serde::{Deserialize, Serialize};

use crate::{Error, Result};

/// Logical identity of an engine metadata column.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MetaColumn {
    CdcDate,
    SerialId,
    Op,
    CdcCreatedAt,
    Src,
    Epoch,
    Seq,
    BatchId,
    SplitId,
    JobId,
    Worker,
    Label,
    LogId,
    ExtractedAt,
    IngestedAt,
    JsonPayload,
    Mode,
    IsDeleted,
    DeletedAt,
    WriteId,
    WrittenAt,
    /// `ROWIDTOCHAR(ROWID)` of the Oracle queue-table row (time-capture CDC); NULL in serial mode.
    CdcRowid,
}

/// Which Doris table layer a metadata column appears in.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Layer {
    Log,
    Raw,
}

impl MetaColumn {
    pub const ALL: [MetaColumn; 22] = [
        MetaColumn::CdcDate,
        MetaColumn::SerialId,
        MetaColumn::Op,
        MetaColumn::CdcCreatedAt,
        MetaColumn::Src,
        MetaColumn::Epoch,
        MetaColumn::Seq,
        MetaColumn::BatchId,
        MetaColumn::SplitId,
        MetaColumn::JobId,
        MetaColumn::Worker,
        MetaColumn::Label,
        MetaColumn::LogId,
        MetaColumn::ExtractedAt,
        MetaColumn::IngestedAt,
        MetaColumn::JsonPayload,
        MetaColumn::Mode,
        MetaColumn::IsDeleted,
        MetaColumn::DeletedAt,
        MetaColumn::WriteId,
        MetaColumn::WrittenAt,
        MetaColumn::CdcRowid,
    ];

    /// Logical key used in config files, the API and column comments.
    pub fn key(self) -> &'static str {
        match self {
            MetaColumn::CdcDate => "cdc_date",
            MetaColumn::SerialId => "serial_id",
            MetaColumn::Op => "op",
            MetaColumn::CdcCreatedAt => "cdc_created_at",
            MetaColumn::Src => "src",
            MetaColumn::Epoch => "epoch",
            MetaColumn::Seq => "seq",
            MetaColumn::BatchId => "batch_id",
            MetaColumn::SplitId => "split_id",
            MetaColumn::JobId => "job_id",
            MetaColumn::Worker => "worker",
            MetaColumn::Label => "label",
            MetaColumn::LogId => "log_id",
            MetaColumn::ExtractedAt => "extracted_at",
            MetaColumn::IngestedAt => "ingested_at",
            MetaColumn::JsonPayload => "json_payload",
            MetaColumn::Mode => "mode",
            MetaColumn::IsDeleted => "is_deleted",
            MetaColumn::DeletedAt => "deleted_at",
            MetaColumn::WriteId => "write_id",
            MetaColumn::WrittenAt => "written_at",
            MetaColumn::CdcRowid => "cdc_rowid",
        }
    }

    /// Default physical name (docs/schema.md).
    pub fn default_name(self) -> &'static str {
        match self {
            MetaColumn::JsonPayload => "json_payload",
            MetaColumn::CdcDate => "__cdc_date",
            MetaColumn::SerialId => "__serial_id",
            MetaColumn::Op => "__op",
            MetaColumn::CdcCreatedAt => "__cdc_created_at",
            MetaColumn::Src => "__src",
            MetaColumn::Epoch => "__epoch",
            MetaColumn::Seq => "__seq",
            MetaColumn::BatchId => "__batch_id",
            MetaColumn::SplitId => "__split_id",
            MetaColumn::JobId => "__job_id",
            MetaColumn::Worker => "__worker",
            MetaColumn::Label => "__label",
            MetaColumn::LogId => "__log_id",
            MetaColumn::ExtractedAt => "__extracted_at",
            MetaColumn::IngestedAt => "__ingested_at",
            MetaColumn::Mode => "__mode",
            MetaColumn::IsDeleted => "__is_deleted",
            MetaColumn::DeletedAt => "__deleted_at",
            MetaColumn::WriteId => "__write_id",
            MetaColumn::WrittenAt => "__written_at",
            MetaColumn::CdcRowid => "__cdc_rowid",
        }
    }

    pub fn from_key(key: &str) -> Option<MetaColumn> {
        MetaColumn::ALL.into_iter().find(|c| c.key() == key)
    }

    /// Layers the column is created in (docs/schema.md).
    pub fn layers(self) -> &'static [Layer] {
        use MetaColumn::*;
        match self {
            CdcDate | Label | JsonPayload | CdcRowid => &[Layer::Log],
            Mode | IsDeleted | DeletedAt | WriteId | WrittenAt => &[Layer::Raw],
            _ => &[Layer::Log, Layer::Raw],
        }
    }

    /// Text written into the Doris column COMMENT so a table can be mapped back.
    pub fn comment_tag(self) -> String {
        format!("dse:meta={}", self.key())
    }
}

/// Maximum physical name length we accept (well under the Doris limit).
pub const MAX_NAME_LEN: usize = 64;

/// Effective physical names for all metadata columns of one target table.
///
/// Serialized as a map of logical key to physical name containing only the
/// overrides; missing keys use [`MetaColumn::default_name`].
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(transparent)]
pub struct MetaColumnNames {
    overrides: BTreeMap<MetaColumn, String>,
}

impl MetaColumnNames {
    /// All defaults.
    pub fn defaults() -> Self {
        Self::default()
    }

    /// Build from overrides; validates names but not source-column collisions.
    pub fn with_overrides<I, S>(overrides: I) -> Result<Self>
    where
        I: IntoIterator<Item = (MetaColumn, S)>,
        S: Into<String>,
    {
        let mut out = Self::default();
        for (col, name) in overrides {
            out.set(col, name)?;
        }
        out.validate(&[])?;
        Ok(out)
    }

    /// Layer a per-table override set on top of a global profile.
    pub fn overlay(&self, table: &MetaColumnNames) -> Result<Self> {
        let mut out = self.clone();
        for (col, name) in &table.overrides {
            out.set(*col, name.clone())?;
        }
        out.validate(&[])?;
        Ok(out)
    }

    fn set(&mut self, col: MetaColumn, name: impl Into<String>) -> Result<()> {
        let name = name.into();
        validate_identifier(&name)?;
        if name == col.default_name() {
            self.overrides.remove(&col);
        } else {
            self.overrides.insert(col, name);
        }
        Ok(())
    }

    /// Physical name of a metadata column.
    pub fn name(&self, col: MetaColumn) -> &str {
        self.overrides
            .get(&col)
            .map(String::as_str)
            .unwrap_or_else(|| col.default_name())
    }

    /// Only the columns that differ from the defaults.
    pub fn overrides(&self) -> &BTreeMap<MetaColumn, String> {
        &self.overrides
    }

    /// Logical column for a physical name, if it is a metadata column.
    /// Doris column names are case-insensitive, so this is too.
    pub fn lookup(&self, physical: &str) -> Option<MetaColumn> {
        MetaColumn::ALL
            .into_iter()
            .find(|c| self.name(*c).eq_ignore_ascii_case(physical))
    }

    /// Whether a physical column is an engine metadata column (hidden in raw_v).
    pub fn is_meta(&self, physical: &str) -> bool {
        self.lookup(physical).is_some()
    }

    /// Full validation: identifiers, uniqueness among metadata columns, and no
    /// collision with the target's source column names (case-insensitive).
    pub fn validate(&self, source_columns: &[&str]) -> Result<()> {
        let mut seen: HashMap<String, MetaColumn> = HashMap::new();
        for col in MetaColumn::ALL {
            let name = self.name(col);
            validate_identifier(name)?;
            if let Some(other) = seen.insert(name.to_ascii_lowercase(), col) {
                return Err(Error::InvalidInput(format!(
                    "metadata columns {} and {} both map to {name}",
                    other.key(),
                    col.key()
                )));
            }
        }
        for src in source_columns {
            if let Some(col) = seen.get(&src.to_ascii_lowercase()) {
                return Err(Error::InvalidInput(format!(
                    "metadata column {} name {} collides with source column {src}",
                    col.key(),
                    self.name(*col)
                )));
            }
        }
        Ok(())
    }

    /// Changes from `self` to `next`, as (column, old name, new name).
    pub fn diff(&self, next: &MetaColumnNames) -> Vec<(MetaColumn, String, String)> {
        MetaColumn::ALL
            .into_iter()
            .filter(|c| self.name(*c) != next.name(*c))
            .map(|c| (c, self.name(c).to_string(), next.name(c).to_string()))
            .collect()
    }
}

/// Conservative identifier rule: ASCII letter or underscore first, then
/// letters, digits or underscores; at most [`MAX_NAME_LEN`]; Doris forbids the
/// `__doris_` prefix.
pub fn validate_identifier(name: &str) -> Result<()> {
    let bad = |why: &str| {
        Err(Error::InvalidInput(format!(
            "invalid column name {name:?}: {why}"
        )))
    };
    if name.is_empty() {
        return bad("empty");
    }
    if name.len() > MAX_NAME_LEN {
        return bad("too long");
    }
    let mut chars = name.chars();
    let first = chars.next().unwrap_or('0');
    if !(first.is_ascii_alphabetic() || first == '_') {
        return bad("must start with a letter or underscore");
    }
    if !name.chars().all(|c| c.is_ascii_alphanumeric() || c == '_') {
        return bad("only ASCII letters, digits and underscores are allowed");
    }
    if name.to_ascii_lowercase().starts_with("__doris_") {
        return bad("Doris reserves the __doris_ prefix");
    }
    Ok(())
}

/// One recorded change of a table's metadata column names.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MetaColumnNamesRevision {
    /// Target table, e.g. `raw.mfg__mfg_lot_hist`.
    pub table: String,
    /// Starts at 1 when the table is created, +1 per rename.
    pub version: u64,
    pub names: MetaColumnNames,
    pub changed_by: String,
    pub changed_at_ms: i64,
    pub reason: Option<String>,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn defaults_match_schema_doc_and_keys_round_trip() {
        let n = MetaColumnNames::defaults();
        assert_eq!(n.name(MetaColumn::Seq), "__seq");
        assert_eq!(n.name(MetaColumn::WrittenAt), "__written_at");
        for c in MetaColumn::ALL {
            assert_eq!(MetaColumn::from_key(c.key()), Some(c));
        }
        n.validate(&["LOT_ID", "QTY"]).unwrap();
    }

    #[test]
    fn overrides_rename_and_lookup_is_case_insensitive() {
        let n = MetaColumnNames::with_overrides([
            (MetaColumn::Seq, "dse_seq"),
            (MetaColumn::IsDeleted, "is_del"),
        ])
        .unwrap();
        assert_eq!(n.name(MetaColumn::Seq), "dse_seq");
        assert_eq!(n.lookup("DSE_SEQ"), Some(MetaColumn::Seq));
        assert!(n.is_meta("__op"));
        assert!(!n.is_meta("__seq"));
        assert_eq!(n.overrides().len(), 2);
    }

    #[test]
    fn setting_default_name_removes_override() {
        let n = MetaColumnNames::with_overrides([(MetaColumn::Seq, "__seq")]).unwrap();
        assert!(n.overrides().is_empty());
    }

    #[test]
    fn rejects_bad_identifiers() {
        for bad in ["", "1abc", "a-b", "a b", "__doris_x", "__DORIS_x", "名"] {
            assert!(
                MetaColumnNames::with_overrides([(MetaColumn::Op, bad)]).is_err(),
                "{bad}"
            );
        }
        assert!(MetaColumnNames::with_overrides([(MetaColumn::Op, "x".repeat(65))]).is_err());
    }

    #[test]
    fn rejects_duplicate_metadata_names() {
        let err = MetaColumnNames::with_overrides([(MetaColumn::Op, "__SRC")]);
        assert!(err.is_err());
    }

    #[test]
    fn rejects_collision_with_source_column() {
        let n = MetaColumnNames::with_overrides([(MetaColumn::Src, "SOURCE")]).unwrap();
        assert!(n.validate(&["source"]).is_err());
        assert!(MetaColumnNames::defaults().validate(&["__SEQ"]).is_err());
    }

    #[test]
    fn overlay_and_diff() {
        let global = MetaColumnNames::with_overrides([(MetaColumn::Seq, "g_seq")]).unwrap();
        let table = MetaColumnNames::with_overrides([(MetaColumn::Op, "t_op")]).unwrap();
        let eff = global.overlay(&table).unwrap();
        assert_eq!(eff.name(MetaColumn::Seq), "g_seq");
        assert_eq!(eff.name(MetaColumn::Op), "t_op");
        let d = MetaColumnNames::defaults().diff(&eff);
        assert_eq!(d.len(), 2);
        assert!(d.contains(&(MetaColumn::Op, "__op".into(), "t_op".into())));
    }

    #[test]
    fn serde_stores_only_overrides_by_key() {
        let n = MetaColumnNames::with_overrides([(MetaColumn::BatchId, "bid")]).unwrap();
        let j = serde_json::to_string(&n).unwrap();
        assert_eq!(j, r#"{"batch_id":"bid"}"#);
        let back: MetaColumnNames = serde_json::from_str(&j).unwrap();
        assert_eq!(back, n);
    }

    #[test]
    fn layers_cover_schema_doc() {
        assert_eq!(MetaColumn::Label.layers(), &[Layer::Log]);
        assert_eq!(MetaColumn::WriteId.layers(), &[Layer::Raw]);
        assert_eq!(MetaColumn::Seq.layers(), &[Layer::Log, Layer::Raw]);
        assert_eq!(MetaColumn::Seq.comment_tag(), "dse:meta=seq");
        // cdc_rowid is a log-only, renamable column (raw keeps one row per key, not per queue row).
        assert_eq!(MetaColumn::CdcRowid.layers(), &[Layer::Log]);
        assert_eq!(MetaColumn::CdcRowid.key(), "cdc_rowid");
        assert_eq!(MetaColumn::CdcRowid.default_name(), "__cdc_rowid");
        assert_eq!(MetaColumn::CdcRowid.comment_tag(), "dse:meta=cdc_rowid");
    }

    #[test]
    fn cdc_rowid_is_renamable_validated_and_hidden_from_raw_v() {
        let n = MetaColumnNames::with_overrides([(MetaColumn::CdcRowid, "q_rowid")]).unwrap();
        assert_eq!(n.name(MetaColumn::CdcRowid), "q_rowid");
        assert_eq!(n.lookup("Q_ROWID"), Some(MetaColumn::CdcRowid));
        assert!(n.is_meta("q_rowid") && !n.is_meta("__cdc_rowid"));
        assert!(n.validate(&["q_rowid"]).is_err());
        assert!(
            MetaColumnNames::defaults()
                .validate(&["__CDC_ROWID"])
                .is_err()
        );
        assert!(MetaColumnNames::with_overrides([(MetaColumn::CdcRowid, "__op")]).is_err());
        let j = serde_json::to_string(&n).unwrap();
        assert_eq!(j, r#"{"cdc_rowid":"q_rowid"}"#);
        assert_eq!(serde_json::from_str::<MetaColumnNames>(&j).unwrap(), n);
    }
}
