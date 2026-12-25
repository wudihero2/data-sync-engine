use serde::{Deserialize, Serialize};

pub type FencingToken = u64;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum JobKind {
    CdcStream,
    Apply,
    BatchIncr,
    Full,
    FullChunk,
    FullFinalize,
    DataInit,
    SwitchSource,
    Replay,
    Reconcile,
    Dq,
    Purge,
}

/// Bounds are inclusive at the lower end and exclusive at the upper end.
/// `None` denotes an unbounded end, not a SQL NULL key.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum SplitPayload {
    RowId {
        lower: Option<String>,
        upper: Option<String>,
    },
    Index {
        column: String,
        lower: Option<serde_json::Value>,
        upper: Option<serde_json::Value>,
    },
    Null {
        column: String,
    },
    Serial {
        lower: Option<u64>,
        upper: Option<u64>,
    },
    Holes(Vec<u64>),
    Watermark {
        lower: Option<serde_json::Value>,
        upper: Option<serde_json::Value>,
    },
}

/// Suffix of snapshot progress keys in the `StateStore` (a `.` never appears in a table name).
pub const SNAPSHOT_PROGRESS_SUFFIX: &str = ".snapshot-progress";

/// `StateStore` key of `table`'s snapshot progress record (resume of a Full or DataInit
/// snapshot), kept apart from the table's checkpoint record.
pub fn snapshot_progress_key(table: &str) -> String {
    format!("{table}{SNAPSHOT_PROGRESS_SUFFIX}")
}

/// Whether a `StateStore` key is a snapshot progress record, not a table checkpoint.
pub fn is_snapshot_progress_key(key: &str) -> bool {
    key.ends_with(SNAPSHOT_PROGRESS_SUFFIX)
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Split {
    pub id: u64,
    pub job_id: u64,
    pub table: String,
    pub partition: Option<String>,
    pub payload: SplitPayload,
    pub estimated_rows: Option<u64>,
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn split_round_trip_preserves_null_and_unbounded_distinction() {
        for payload in [
            SplitPayload::Null {
                column: "key".into(),
            },
            SplitPayload::Index {
                column: "key".into(),
                lower: None,
                upper: None,
            },
        ] {
            let encoded = serde_json::to_string(&payload).unwrap();
            assert_eq!(
                serde_json::from_str::<SplitPayload>(&encoded).unwrap(),
                payload
            );
        }
    }
}
