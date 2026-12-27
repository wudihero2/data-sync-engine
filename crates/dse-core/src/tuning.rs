//! Per-table tuning knobs (design: rewind window, flush size, poll interval, chunking, batch
//! incremental overlap). Every field is optional; `None` keeps the worker default, so a table
//! configured before these existed behaves as before. All fields are single-operator settings
//! (they change cost and latency, not what is captured) and are validated with sane bounds.
use crate::{Error, Result};
use serde::{Deserialize, Serialize};
use std::time::Duration;

pub const MIN_REWIND_WINDOW_SECS: u64 = 60;
pub const MAX_REWIND_WINDOW_SECS: u64 = 7 * 24 * 3600;
pub const MIN_MAX_ROWS: u64 = 100;
pub const MAX_MAX_ROWS: u64 = 500_000;
pub const MIN_MAX_BYTES: u64 = 1024 * 1024;
pub const MAX_MAX_BYTES: u64 = 256 * 1024 * 1024;
/// Floor of a stream's poll interval (every step queries the source at least once).
pub const MIN_POLL_INTERVAL_MS: u64 = 200;
pub const MAX_POLL_INTERVAL_MS: u64 = 60_000;
/// Default ceiling of the idle backoff of a quiet stream.
pub const DEFAULT_POLL_MAX_MS: u64 = 5_000;
pub const MAX_POLL_MAX_MS: u64 = 300_000;
pub const MAX_INCR_OVERLAP_SECS: u64 = 7 * 24 * 3600;
pub const MAX_INCR_SAFETY_SECS: u64 = 3600;
/// Largest numeric-watermark overlap (positions are below 10^18 in magnitude).
pub const MAX_INCR_OVERLAP_UNITS: u64 = 999_999_999_999_999_999;
pub const MIN_HOLE_SUSPECT_AFTER_SECS: u64 = 60;
pub const MAX_HOLE_SUSPECT_AFTER_SECS: u64 = 7 * 24 * 3600;
/// Bounds for per-table CDC checkpoint persistence interval (1 s ..= 1 h).
pub const MIN_CHECKPOINT_INTERVAL_SECS: u64 = 1;
pub const MAX_CHECKPOINT_INTERVAL_SECS: u64 = 3600;

/// Snapshot chunk-boundary method of a table (design 7.3).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ChunkMethodSetting {
    SampleBlock,
    Extents,
    Histogram,
    IndexFfs,
}

impl ChunkMethodSetting {
    pub fn parse(s: &str) -> Result<Self> {
        match s.trim().to_ascii_lowercase().as_str() {
            "sample_block" => Ok(Self::SampleBlock),
            "extents" => Ok(Self::Extents),
            "histogram" => Ok(Self::Histogram),
            "index_ffs" => Ok(Self::IndexFfs),
            other => Err(Error::InvalidInput(format!(
                "chunk_method must be sample_block, extents, histogram or index_ffs (got '{other}')"
            ))),
        }
    }
}

/// Optional per-table overrides of worker defaults.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct TableTuning {
    /// DataInit rewind before the snapshot (default 30 min).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rewind_window_secs: Option<u64>,
    /// CDC flush row limit (default: the worker batch size).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_rows: Option<u64>,
    /// CDC flush byte limit (default 64 MiB).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_bytes: Option<u64>,
    /// Minimum (base) CDC poll interval; applied by a running stream without a restart.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub poll_interval_ms: Option<u64>,
    /// Ceiling of the idle backoff of a quiet stream (default 5 s).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub poll_max_ms: Option<u64>,
    /// Snapshot chunk method; the default order is used as fallback when it fails.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub chunk_method: Option<ChunkMethodSetting>,
    /// Column to chunk the snapshot on (IOT, view, or a poorly sampled table).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub chunk_column: Option<String>,
    /// Batch-incremental overlap re-read before the watermark (default: worker value, 5 min).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub incr_overlap_secs: Option<u64>,
    /// Batch-incremental safety buffer behind "now" (default: worker value, 5 s).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub incr_safety_secs: Option<u64>,
    /// Batch-incremental overlap of an exact-NUMBER watermark, in units of its last digit
    /// (the value times `10^scale`). No default: a numeric-watermark table must set it (> 0)
    /// larger than the largest value gap that can commit late (the next round reads
    /// `(W - overlap, ..]`; e.g. sessions x sequence cache for sequence-fed IDs), or carry
    /// `accept_late_commit_risk` (design 6).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub incr_overlap_units: Option<u64>,
    /// Periodic CDC checkpoint persistence interval in seconds (`1..=3600`; `None` inherits
    /// the worker default `DSE_PIPELINE_CHECKPOINT_INTERVAL_SECS` / 5 s). Applied by a
    /// running stream without a restart.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub checkpoint_interval_secs: Option<u64>,
}

fn range(name: &str, v: Option<u64>, lo: u64, hi: u64) -> Result<()> {
    match v {
        Some(v) if !(lo..=hi).contains(&v) => Err(Error::InvalidInput(format!(
            "{name} must be between {lo} and {hi} (got {v})"
        ))),
        _ => Ok(()),
    }
}

impl TableTuning {
    pub fn is_default(&self) -> bool {
        *self == Self::default()
    }

    pub fn validate(&self) -> Result<()> {
        range(
            "rewind_window_secs",
            self.rewind_window_secs,
            MIN_REWIND_WINDOW_SECS,
            MAX_REWIND_WINDOW_SECS,
        )?;
        range("max_rows", self.max_rows, MIN_MAX_ROWS, MAX_MAX_ROWS)?;
        range("max_bytes", self.max_bytes, MIN_MAX_BYTES, MAX_MAX_BYTES)?;
        range(
            "poll_interval_ms",
            self.poll_interval_ms,
            MIN_POLL_INTERVAL_MS,
            MAX_POLL_INTERVAL_MS,
        )?;
        range(
            "poll_max_ms",
            self.poll_max_ms,
            MIN_POLL_INTERVAL_MS,
            MAX_POLL_MAX_MS,
        )?;
        if let (Some(min), Some(max)) = (self.poll_interval_ms, self.poll_max_ms)
            && max < min
        {
            return Err(Error::InvalidInput(format!(
                "poll_max_ms ({max}) must be >= poll_interval_ms ({min})"
            )));
        }
        range(
            "incr_overlap_secs",
            self.incr_overlap_secs,
            0,
            MAX_INCR_OVERLAP_SECS,
        )?;
        range(
            "incr_safety_secs",
            self.incr_safety_secs,
            0,
            MAX_INCR_SAFETY_SECS,
        )?;
        range(
            "incr_overlap_units",
            self.incr_overlap_units,
            1,
            MAX_INCR_OVERLAP_UNITS,
        )?;
        range(
            "checkpoint_interval_secs",
            self.checkpoint_interval_secs,
            MIN_CHECKPOINT_INTERVAL_SECS,
            MAX_CHECKPOINT_INTERVAL_SECS,
        )?;
        if let Some(c) = &self.chunk_column {
            let ok = !c.is_empty()
                && c.len() <= 128
                && c.chars()
                    .all(|ch| ch.is_ascii_alphanumeric() || matches!(ch, '_' | '$' | '#'));
            if !ok {
                return Err(Error::InvalidInput(format!(
                    "chunk_column must be a plain Oracle column name (got '{c}')"
                )));
            }
        }
        if self.chunk_column.is_some() && self.chunk_method == Some(ChunkMethodSetting::Extents) {
            return Err(Error::InvalidInput(
                "chunk_method 'extents' chunks by ROWID and cannot be combined with chunk_column"
                    .into(),
            ));
        }
        Ok(())
    }

    pub fn rewind_window(&self) -> Option<Duration> {
        self.rewind_window_secs.map(Duration::from_secs)
    }
    pub fn incr_overlap(&self) -> Option<Duration> {
        self.incr_overlap_secs.map(Duration::from_secs)
    }
    pub fn incr_safety_buffer(&self) -> Option<Duration> {
        self.incr_safety_secs.map(Duration::from_secs)
    }
    pub fn checkpoint_interval(&self) -> Option<Duration> {
        self.checkpoint_interval_secs.map(Duration::from_secs)
    }
}

/// Validate a source's `hole_suspect_after_secs` (1 minute to 7 days).
pub fn validate_hole_suspect_after_secs(secs: u64) -> Result<Duration> {
    range(
        "hole_suspect_after_secs",
        Some(secs),
        MIN_HOLE_SUSPECT_AFTER_SECS,
        MAX_HOLE_SUSPECT_AFTER_SECS,
    )?;
    Ok(Duration::from_secs(secs))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn default_is_valid_and_serializes_empty() {
        let t = TableTuning::default();
        t.validate().unwrap();
        assert!(t.is_default());
        assert_eq!(serde_json::to_string(&t).unwrap(), "{}");
        let back: TableTuning = serde_json::from_str("{}").unwrap();
        assert!(back.is_default());
    }

    #[test]
    fn bounds_are_enforced() {
        let bad = [
            TableTuning {
                rewind_window_secs: Some(59),
                ..Default::default()
            },
            TableTuning {
                rewind_window_secs: Some(MAX_REWIND_WINDOW_SECS + 1),
                ..Default::default()
            },
            TableTuning {
                max_rows: Some(99),
                ..Default::default()
            },
            TableTuning {
                max_rows: Some(MAX_MAX_ROWS + 1),
                ..Default::default()
            },
            TableTuning {
                max_bytes: Some(1),
                ..Default::default()
            },
            TableTuning {
                max_bytes: Some(MAX_MAX_BYTES + 1),
                ..Default::default()
            },
            TableTuning {
                poll_interval_ms: Some(199),
                ..Default::default()
            },
            TableTuning {
                poll_interval_ms: Some(60_001),
                ..Default::default()
            },
            TableTuning {
                poll_max_ms: Some(300_001),
                ..Default::default()
            },
            TableTuning {
                poll_interval_ms: Some(2000),
                poll_max_ms: Some(1000),
                ..Default::default()
            },
            TableTuning {
                incr_overlap_secs: Some(MAX_INCR_OVERLAP_SECS + 1),
                ..Default::default()
            },
            TableTuning {
                incr_safety_secs: Some(3601),
                ..Default::default()
            },
            TableTuning {
                incr_overlap_units: Some(0),
                ..Default::default()
            },
            TableTuning {
                incr_overlap_units: Some(MAX_INCR_OVERLAP_UNITS + 1),
                ..Default::default()
            },
            TableTuning {
                chunk_column: Some("a b".into()),
                ..Default::default()
            },
            TableTuning {
                chunk_column: Some("x\"; DROP".into()),
                ..Default::default()
            },
            TableTuning {
                chunk_method: Some(ChunkMethodSetting::Extents),
                chunk_column: Some("ID".into()),
                ..Default::default()
            },
            TableTuning {
                checkpoint_interval_secs: Some(0),
                ..Default::default()
            },
            TableTuning {
                checkpoint_interval_secs: Some(MAX_CHECKPOINT_INTERVAL_SECS + 1),
                ..Default::default()
            },
        ];
        for t in bad {
            assert!(t.validate().is_err(), "{t:?} should be rejected");
        }
        let ok = TableTuning {
            rewind_window_secs: Some(60),
            max_rows: Some(MAX_MAX_ROWS),
            max_bytes: Some(MIN_MAX_BYTES),
            poll_interval_ms: Some(200),
            poll_max_ms: Some(200),
            chunk_method: Some(ChunkMethodSetting::IndexFfs),
            chunk_column: Some("LOT_ID".into()),
            incr_overlap_secs: Some(0),
            incr_safety_secs: Some(0),
            incr_overlap_units: Some(1),
            checkpoint_interval_secs: Some(1),
        };
        ok.validate().unwrap();
        assert_eq!(ok.rewind_window(), Some(Duration::from_secs(60)));
        assert_eq!(ok.checkpoint_interval(), Some(Duration::from_secs(1)));
        let max_cp = TableTuning {
            checkpoint_interval_secs: Some(MAX_CHECKPOINT_INTERVAL_SECS),
            ..Default::default()
        };
        max_cp.validate().unwrap();
        assert_eq!(
            max_cp.checkpoint_interval(),
            Some(Duration::from_secs(3600))
        );
    }

    #[test]
    fn chunk_method_parses_names() {
        assert_eq!(
            ChunkMethodSetting::parse("index_ffs").unwrap(),
            ChunkMethodSetting::IndexFfs
        );
        assert!(ChunkMethodSetting::parse("nope").is_err());
    }

    #[test]
    fn hole_suspect_after_bounds() {
        assert!(validate_hole_suspect_after_secs(59).is_err());
        assert!(validate_hole_suspect_after_secs(MAX_HOLE_SUSPECT_AFTER_SECS + 1).is_err());
        assert_eq!(
            validate_hole_suspect_after_secs(3600).unwrap(),
            Duration::from_secs(3600)
        );
    }
}
