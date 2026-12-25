//! Per-table physical layout chosen when the table is created (docs/schema.md 3):
//!
//! * `raw_partition`: the `raw` table (and its shadow) is created with
//!   `AUTO PARTITION BY RANGE (date_trunc(<column>, 'day'|'month'))`, so raw retention can drop
//!   partitions. Doris requires the partition column of a UNIQUE KEY table to be a key column,
//!   so it must be one of the table's unique key columns, of a date or datetime type.
//! * `log_retention_days`: creating the table also creates its log purge schedule
//!   (`drop_partition` below `now - days`), idempotently.
//!
//! Both are identity-level settings (two-person approval). An existing raw table is never
//! altered: a changed `raw_partition` takes effect at the next DataInit, whose shadow is
//! created with the new layout before the swap.
use crate::{Error, Result};
use serde::{Deserialize, Serialize};

/// Longest log retention accepted (10 years).
pub const MAX_LOG_RETENTION_DAYS: u32 = 3650;

/// Structured validation failure for [`TableLayout`] so both the API and the console (i18n)
/// reuse the exact same rules without duplicating validation logic.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LayoutValidationError {
    InvalidColumnName(String),
    ColumnNotInUniqueKey {
        column: String,
        unique_key: Vec<String>,
    },
    InvalidGranularity(String),
    LogRetentionOutOfRange {
        got: u32,
        max: u32,
    },
}

impl std::fmt::Display for LayoutValidationError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::InvalidColumnName(col) => {
                write!(f, "raw_partition.column '{col}' is not a valid column name")
            }
            Self::ColumnNotInUniqueKey { column, unique_key } => write!(
                f,
                "raw_partition.column '{column}' must be one of the unique key columns ({}): \
                 Doris partitions a UNIQUE KEY table only by key columns",
                unique_key.join(", ")
            ),
            Self::InvalidGranularity(raw) => write!(
                f,
                "raw_partition.granularity '{raw}' must be 'day' or 'month'"
            ),
            Self::LogRetentionOutOfRange { got, max } => {
                write!(f, "log_retention_days must be 1..={max} (got {got})")
            }
        }
    }
}

impl std::error::Error for LayoutValidationError {}

/// `date_trunc` unit of a raw partition.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PartitionGranularity {
    #[default]
    Day,
    Month,
}

impl PartitionGranularity {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Day => "day",
            Self::Month => "month",
        }
    }

    pub fn parse(raw: &str) -> std::result::Result<Self, LayoutValidationError> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "day" => Ok(Self::Day),
            "month" => Ok(Self::Month),
            _ => Err(LayoutValidationError::InvalidGranularity(raw.to_string())),
        }
    }
}

/// Raw partitioning of one table.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RawPartition {
    /// Source column (one of the unique key columns, DATE or DATETIME).
    pub column: String,
    #[serde(default)]
    pub granularity: PartitionGranularity,
}

impl RawPartition {
    pub fn new(column: impl Into<String>, granularity: PartitionGranularity) -> Self {
        Self {
            column: column.into(),
            granularity,
        }
    }

    /// Structured validation of the partition column against `unique_key` (case-insensitive).
    pub fn validate_partition(
        &self,
        unique_key: &[String],
    ) -> std::result::Result<(), LayoutValidationError> {
        let c = self.column.trim();
        if c.is_empty()
            || c.len() > 128
            || !c
                .chars()
                .all(|ch| ch.is_alphanumeric() || ch == '_' || ch == '$' || ch == '#')
        {
            return Err(LayoutValidationError::InvalidColumnName(
                self.column.clone(),
            ));
        }
        if !unique_key.iter().any(|k| k.trim().eq_ignore_ascii_case(c)) {
            return Err(LayoutValidationError::ColumnNotInUniqueKey {
                column: c.to_string(),
                unique_key: unique_key.to_vec(),
            });
        }
        Ok(())
    }

    /// The column must be one of `unique_key` (case-insensitive) and a plain identifier.
    pub fn validate(&self, unique_key: &[String]) -> Result<()> {
        self.validate_partition(unique_key)
            .map_err(|e| Error::InvalidInput(e.to_string()))
    }
}

/// Layout options of one table, fixed at creation (see the module docs).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TableLayout {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub raw_partition: Option<RawPartition>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub log_retention_days: Option<u32>,
}

impl TableLayout {
    pub fn is_default(&self) -> bool {
        *self == Self::default()
    }

    pub fn validate_layout(
        &self,
        unique_key: &[String],
    ) -> std::result::Result<(), LayoutValidationError> {
        if let Some(p) = &self.raw_partition {
            p.validate_partition(unique_key)?;
        }
        if let Some(d) = self.log_retention_days
            && !(1..=MAX_LOG_RETENTION_DAYS).contains(&d)
        {
            return Err(LayoutValidationError::LogRetentionOutOfRange {
                got: d,
                max: MAX_LOG_RETENTION_DAYS,
            });
        }
        Ok(())
    }

    pub fn validate(&self, unique_key: &[String]) -> Result<()> {
        self.validate_layout(unique_key)
            .map_err(|e| Error::InvalidInput(e.to_string()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn uk() -> Vec<String> {
        vec!["LOT_ID".into(), "TX_TIME".into()]
    }

    #[test]
    fn partition_column_must_be_a_key_column() {
        RawPartition::new("tx_time", PartitionGranularity::Day)
            .validate(&uk())
            .unwrap();
        let e = RawPartition::new("QTY", PartitionGranularity::Day)
            .validate(&uk())
            .unwrap_err();
        assert!(e.to_string().contains("unique key"), "{e}");
        assert!(
            RawPartition::new("TX_TIME`; DROP", PartitionGranularity::Day)
                .validate(&uk())
                .is_err()
        );
    }

    #[test]
    fn retention_bounds_and_serde_shape() {
        let mut l = TableLayout {
            raw_partition: Some(RawPartition::new("TX_TIME", PartitionGranularity::Month)),
            log_retention_days: Some(30),
        };
        l.validate(&uk()).unwrap();
        assert_eq!(
            serde_json::to_value(&l).unwrap(),
            serde_json::json!({"raw_partition": {"column": "TX_TIME", "granularity": "month"},
                "log_retention_days": 30})
        );
        let parsed: TableLayout =
            serde_json::from_value(serde_json::json!({"raw_partition": {"column": "TX_TIME"}}))
                .unwrap();
        assert_eq!(
            parsed.raw_partition.unwrap().granularity,
            PartitionGranularity::Day
        );
        for bad in [0, MAX_LOG_RETENTION_DAYS + 1] {
            l.log_retention_days = Some(bad);
            assert!(l.validate(&uk()).is_err());
        }
        assert!(TableLayout::default().is_default());
        assert!(
            serde_json::from_value::<TableLayout>(serde_json::json!({"retention": 3})).is_err()
        );
    }
}
