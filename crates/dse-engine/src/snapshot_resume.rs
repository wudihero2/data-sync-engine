//! Durable snapshot progress: a Full or BatchIncr DataInit snapshot that dies part way resumes
//! on retry (same `job_id`) by reading only the ranges no finished piece covered.
//!
//! - One [`StateStore`] record per table under [`dse_core::snapshot_progress_key`], separate
//!   from the table's checkpoint record (no contention with checkpoint writes, no
//!   `config_version` bump). It holds the job id, the job's split plan and, per planned split,
//!   the merged ranges finished pieces read.
//! - A piece's range is upserted only after every Stream Load of the piece was acknowledged
//!   ([`ProgressLog::record`] runs after the piece's last write returned).
//! - Bounded: at most [`MAX_PLAN_SPLITS`] planned splits, [`MAX_DONE_RANGES`] merged ranges
//!   and [`MAX_RECORD_BYTES`] serialized bytes. Over a bound the update is not stored (the
//!   retry then re-reads more, never less).
//! - The record is overwritten by the next snapshot job of the table (a different job id: the
//!   old job was abandoned) and replaced by a small `finished` tombstone when the job swaps.
//! - Losing progress is always safe: it only means re-reading ranges whose rows are already in
//!   the shadow, which the unique-key raw table merges (same key, same snapshot sequence).

use crate::gss::GssDone;
use dse_core::rowid::cmp_rowid_text;
use dse_core::traits::{Checkpoint, StateStore};
use dse_core::{Error, FencingToken, Result, Split, SplitPayload};
use serde::{Deserialize, Serialize};
use std::cmp::Ordering;
use std::collections::BTreeMap;
use std::sync::Arc;

/// Planned splits a progress record may hold; a bigger plan is not resumable.
pub const MAX_PLAN_SPLITS: usize = 512;
/// Merged finished ranges a progress record may hold.
pub const MAX_DONE_RANGES: usize = 1024;
/// Serialized size bound of one progress record.
pub const MAX_RECORD_BYTES: usize = 256 * 1024;

/// Where a snapshot job keeps its progress, and the token it writes with.
#[derive(Clone)]
pub struct SnapshotResume {
    pub store: Arc<dyn StateStore>,
    /// The table maintenance lease token.
    pub token: FencingToken,
}

impl std::fmt::Debug for SnapshotResume {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SnapshotResume")
            .field("token", &self.token)
            .finish_non_exhaustive()
    }
}

/// The stored progress of one snapshot job.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct SnapshotProgress {
    pub job_id: u64,
    /// Generation id of the shadow these ranges were loaded into (its tag also carries it). A
    /// shadow recreated later gets a new generation, so it never pairs with this record.
    #[serde(default)]
    pub shadow: Option<String>,
    /// The job swapped: nothing to resume.
    #[serde(default)]
    pub finished: bool,
    /// The job's split plan (a resumed job reads its unread ranges, never a new plan).
    #[serde(default)]
    pub plan: Vec<Split>,
    /// Merged ranges finished pieces read, per planned split id.
    #[serde(default)]
    pub done: BTreeMap<u64, Vec<SplitPayload>>,
    /// Rows the finished pieces wrote (the finalize row-count check includes them).
    #[serde(default)]
    pub rows: u64,
    /// BatchIncr DataInit: the watermark captured before the first attempt's snapshot (the
    /// catch-up must start there, not at a later capture).
    #[serde(default)]
    pub captured_watermark_ms: Option<i64>,
}

impl SnapshotProgress {
    pub fn done_ranges(&self) -> usize {
        self.done.values().map(Vec::len).sum()
    }

    /// Unread pieces of the plan as `(planned split id, piece)`. The first piece of a split
    /// keeps the split's id, further ones get ids above every planned id.
    pub fn unread(&self) -> Vec<(u64, Split)> {
        let mut next = self.plan.iter().map(|s| s.id).max().unwrap_or(0) + 1;
        let mut out = Vec::new();
        for split in &self.plan {
            let done = self.done.get(&split.id).map(Vec::as_slice).unwrap_or(&[]);
            for (i, payload) in remaining(&split.payload, done).into_iter().enumerate() {
                let mut piece = split.clone();
                if i > 0 {
                    piece.id = next;
                    next += 1;
                }
                if payload != split.payload {
                    piece.estimated_rows = None;
                }
                piece.payload = payload;
                out.push((split.id, piece));
            }
        }
        out
    }

    /// Add a finished piece's range (merged with its neighbours).
    pub fn add(&mut self, done: &GssDone, rows: u64) {
        let ranges = self.done.entry(done.root).or_default();
        merge_into(ranges, done.payload.clone());
        self.rows = self.rows.saturating_add(rows);
    }

    fn within_bounds(&self) -> bool {
        self.plan.len() <= MAX_PLAN_SPLITS && self.done_ranges() <= MAX_DONE_RANGES
    }
}

#[derive(Debug, Clone, PartialEq)]
enum Key {
    RowId(String),
    Int(i64),
}

/// A range end: `Neg` / `Pos` are the open ends (`None` bounds).
#[derive(Debug, Clone, PartialEq)]
enum Edge {
    Neg,
    At(Key),
    Pos,
}

fn cmp_edge(a: &Edge, b: &Edge) -> Option<Ordering> {
    Some(match (a, b) {
        (Edge::Neg, Edge::Neg) | (Edge::Pos, Edge::Pos) => Ordering::Equal,
        (Edge::Neg, _) | (_, Edge::Pos) => Ordering::Less,
        (_, Edge::Neg) | (Edge::Pos, _) => Ordering::Greater,
        (Edge::At(Key::RowId(x)), Edge::At(Key::RowId(y))) => cmp_rowid_text(x, y),
        (Edge::At(Key::Int(x)), Edge::At(Key::Int(y))) => x.cmp(y),
        _ => return None,
    })
}

#[derive(Debug, Clone)]
struct Range {
    lo: Edge,
    hi: Edge,
}

/// The range of a ROWID or integer-key payload; `None` for every other payload (those are
/// only ever finished whole).
fn range_of(p: &SplitPayload) -> Option<Range> {
    match p {
        SplitPayload::RowId { lower, upper } => Some(Range {
            lo: lower.clone().map_or(Edge::Neg, |s| Edge::At(Key::RowId(s))),
            hi: upper.clone().map_or(Edge::Pos, |s| Edge::At(Key::RowId(s))),
        }),
        SplitPayload::Index { lower, upper, .. } => {
            let end = |v: &Option<serde_json::Value>, open: Edge| match v {
                None => Some(open),
                Some(v) => v.as_i64().map(|i| Edge::At(Key::Int(i))),
            };
            Some(Range {
                lo: end(lower, Edge::Neg)?,
                hi: end(upper, Edge::Pos)?,
            })
        }
        _ => None,
    }
}

/// `template` with its bounds replaced by `r`.
fn payload_of(template: &SplitPayload, r: &Range) -> SplitPayload {
    let rowid = |e: &Edge| match e {
        Edge::At(Key::RowId(s)) => Some(s.clone()),
        _ => None,
    };
    let int = |e: &Edge| match e {
        Edge::At(Key::Int(i)) => Some(serde_json::Value::from(*i)),
        _ => None,
    };
    match template {
        SplitPayload::Index { column, .. } => SplitPayload::Index {
            column: column.clone(),
            lower: int(&r.lo),
            upper: int(&r.hi),
        },
        _ => SplitPayload::RowId {
            lower: rowid(&r.lo),
            upper: rowid(&r.hi),
        },
    }
}

/// Sorted, merged (overlapping or touching) ranges; `None` if two are not comparable.
fn merged(mut ranges: Vec<Range>) -> Option<Vec<Range>> {
    let mut bad = false;
    ranges.sort_by(|a, b| {
        cmp_edge(&a.lo, &b.lo).unwrap_or_else(|| {
            bad = true;
            Ordering::Equal
        })
    });
    if bad {
        return None;
    }
    let mut out: Vec<Range> = Vec::with_capacity(ranges.len());
    for r in ranges {
        if let Some(last) = out.last_mut()
            && cmp_edge(&r.lo, &last.hi)? != Ordering::Greater
        {
            if cmp_edge(&r.hi, &last.hi)? == Ordering::Greater {
                last.hi = r.hi;
            }
            continue;
        }
        out.push(r);
    }
    Some(out)
}

fn merge_into(done: &mut Vec<SplitPayload>, add: SplitPayload) {
    if done.contains(&add) {
        return;
    }
    done.push(add);
    let template = done[0].clone();
    let ranges: Option<Vec<Range>> = done.iter().map(range_of).collect();
    if let Some(m) = ranges.and_then(merged) {
        *done = m.iter().map(|r| payload_of(&template, r)).collect();
    }
}

/// The parts of `split` that `done` does not cover, in order. A payload that is not a ROWID
/// or integer-key range is either finished whole or read whole again.
fn remaining(split: &SplitPayload, done: &[SplitPayload]) -> Vec<SplitPayload> {
    if done.is_empty() {
        return vec![split.clone()];
    }
    if done.contains(split) {
        return Vec::new();
    }
    let Some(full) = range_of(split) else {
        return vec![split.clone()];
    };
    let Some(ranges) = done
        .iter()
        .map(range_of)
        .collect::<Option<Vec<_>>>()
        .and_then(merged)
    else {
        return vec![split.clone()];
    };
    let mut out = Vec::new();
    let mut cursor = full.lo.clone();
    for r in ranges {
        let (Some(lo_vs_cursor), Some(hi_vs_cursor)) =
            (cmp_edge(&r.lo, &cursor), cmp_edge(&r.hi, &cursor))
        else {
            return vec![split.clone()];
        };
        if lo_vs_cursor == Ordering::Greater {
            // A gap below this range, clipped to the split.
            let hi = match cmp_edge(&r.lo, &full.hi) {
                Some(Ordering::Less) => r.lo.clone(),
                Some(_) => full.hi.clone(),
                None => return vec![split.clone()],
            };
            if cmp_edge(&cursor, &hi) == Some(Ordering::Less) {
                out.push(payload_of(
                    split,
                    &Range {
                        lo: cursor.clone(),
                        hi,
                    },
                ));
            }
        }
        if hi_vs_cursor == Ordering::Greater {
            cursor = r.hi;
        }
    }
    if cmp_edge(&cursor, &full.hi) == Some(Ordering::Less) {
        out.push(payload_of(
            split,
            &Range {
                lo: cursor,
                hi: full.hi,
            },
        ));
    }
    out
}

/// Load the unfinished progress of `job_id` on `table`, if any. A read error or a record of
/// another job means: start from scratch.
pub async fn load(resume: &SnapshotResume, table: &str, job_id: u64) -> Option<Stored> {
    let key = dse_core::snapshot_progress_key(table);
    let cp = match resume.store.load(&key).await {
        Ok(cp) => cp?,
        Err(e) => {
            tracing::warn!(table, job_id, error = %e, "snapshot progress unreadable; reading the whole snapshot");
            return None;
        }
    };
    let progress: SnapshotProgress = match serde_json::from_value(cp.state.clone()) {
        Ok(p) => p,
        Err(e) => {
            tracing::warn!(table, job_id, error = %e, "snapshot progress unparsable; reading the whole snapshot");
            return None;
        }
    };
    Some(Stored {
        token: cp.token,
        progress,
    })
}

/// A stored record and its token.
#[derive(Debug, Clone)]
pub struct Stored {
    pub token: FencingToken,
    pub progress: SnapshotProgress,
}

impl Stored {
    /// Whether this is an unfinished record of `job_id` with a plan to resume.
    pub fn resumable(&self, job_id: u64) -> bool {
        let p = &self.progress;
        p.job_id == job_id
            && !p.finished
            && p.shadow.is_some()
            && !p.plan.is_empty()
            && p.within_bounds()
    }
}

/// The progress of a running snapshot job; writes are serialized.
pub struct ProgressLog {
    store: Arc<dyn StateStore>,
    key: String,
    token: FencingToken,
    state: tokio::sync::Mutex<(SnapshotProgress, bool)>,
}

impl ProgressLog {
    /// `token` is the writer's maintenance lease token, used as is: a record stored with a
    /// higher token means another worker took over, and every write then fails.
    pub fn new(
        store: Arc<dyn StateStore>,
        table: &str,
        token: FencingToken,
        progress: SnapshotProgress,
    ) -> Self {
        let enabled = progress.plan.len() <= MAX_PLAN_SPLITS;
        if !enabled {
            tracing::warn!(
                table,
                job_id = progress.job_id,
                splits = progress.plan.len(),
                max = MAX_PLAN_SPLITS,
                "snapshot plan too large to record; a retry reads the whole snapshot"
            );
        }
        Self {
            store,
            key: dse_core::snapshot_progress_key(table),
            token,
            state: tokio::sync::Mutex::new((progress, enabled)),
        }
    }

    pub async fn progress(&self) -> SnapshotProgress {
        self.state.lock().await.0.clone()
    }

    /// Store the current progress (a new job's plan replaces an older job's record).
    /// `Err(StaleToken)`: this worker is fenced and must stop; other failures only cost a
    /// retry re-reads.
    pub async fn save(&self) -> Result<()> {
        let g = self.state.lock().await;
        if g.1 {
            self.write(&g.0).await?;
        }
        Ok(())
    }

    /// Piece `done` (`rows` rows) is loaded and acknowledged: record its range. Errors as
    /// [`Self::save`].
    pub async fn record(&self, done: &GssDone, rows: u64) -> Result<()> {
        let mut g = self.state.lock().await;
        g.0.add(done, rows);
        if g.1 {
            self.write(&g.0).await?;
        }
        Ok(())
    }

    /// The job swapped: replace the record with a small tombstone (best effort: the swap is
    /// done and a retry finds the swap receipt first).
    pub async fn finish(&self) {
        let mut g = self.state.lock().await;
        g.0 = SnapshotProgress {
            job_id: g.0.job_id,
            finished: true,
            ..SnapshotProgress::default()
        };
        if let Err(e) = self.write(&g.0).await {
            tracing::warn!(key = %self.key, error = %e, "snapshot progress tombstone not saved");
        }
    }

    async fn write(&self, p: &SnapshotProgress) -> Result<()> {
        match self.try_write(p).await {
            Err(Error::StaleToken) => {
                tracing::error!(key = %self.key, job_id = p.job_id, token = self.token, "snapshot progress write fenced: another worker holds this table; stopping");
                Err(Error::StaleToken)
            }
            Err(e) => {
                tracing::warn!(key = %self.key, job_id = p.job_id, error = %e, "snapshot progress not saved; a retry re-reads more");
                Ok(())
            }
            Ok(()) => Ok(()),
        }
    }

    async fn try_write(&self, p: &SnapshotProgress) -> Result<()> {
        if !p.within_bounds() {
            return Err(Error::InvalidInput(format!(
                "{} ranges over {} splits exceed the record bounds",
                p.done_ranges(),
                p.plan.len()
            )));
        }
        let state =
            serde_json::to_value(p).map_err(|e| Error::Backend(format!("progress json: {e}")))?;
        let bytes = state.to_string().len();
        if bytes > MAX_RECORD_BYTES {
            return Err(Error::InvalidInput(format!(
                "progress record of {bytes} bytes exceeds {MAX_RECORD_BYTES}"
            )));
        }
        self.store
            .save_batch(&[Checkpoint {
                table: self.key.clone(),
                token: self.token,
                state,
            }])
            .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use dse_core::rowid::RowIdCoord;
    use proptest::prelude::*;

    fn rid(linear: u64) -> String {
        RowIdCoord::block_start(5_001, linear).encode()
    }

    fn rows(lo: Option<u64>, hi: Option<u64>) -> SplitPayload {
        SplitPayload::RowId {
            lower: lo.map(rid),
            upper: hi.map(rid),
        }
    }

    fn ints(lo: i64, hi: i64) -> SplitPayload {
        SplitPayload::Index {
            column: "ID".into(),
            lower: Some(lo.into()),
            upper: Some(hi.into()),
        }
    }

    #[test]
    fn remaining_is_the_complement_and_merges_touching_ranges() {
        let split = rows(Some(0), Some(100));
        let mut done = Vec::new();
        merge_into(&mut done, rows(Some(10), Some(20)));
        merge_into(&mut done, rows(Some(20), Some(30)));
        merge_into(&mut done, rows(Some(50), Some(100)));
        assert_eq!(
            done,
            vec![rows(Some(10), Some(30)), rows(Some(50), Some(100))]
        );
        assert_eq!(
            remaining(&split, &done),
            vec![rows(Some(0), Some(10)), rows(Some(30), Some(50))]
        );
        merge_into(&mut done, rows(Some(0), Some(10)));
        merge_into(&mut done, rows(Some(30), Some(50)));
        assert_eq!(done, vec![split.clone()]);
        assert!(remaining(&split, &done).is_empty());
    }

    #[test]
    fn open_ends_and_opaque_payloads() {
        let open = rows(None, None);
        assert_eq!(
            remaining(&open, &[rows(Some(5), Some(9))]),
            vec![rows(None, Some(5)), rows(Some(9), None)]
        );
        let null = SplitPayload::Null {
            column: "ID".into(),
        };
        assert_eq!(remaining(&null, &[]), vec![null.clone()]);
        assert!(remaining(&null, std::slice::from_ref(&null)).is_empty());
        assert_eq!(remaining(&ints(0, 10), &[ints(0, 4)]), vec![ints(4, 10)]);
    }

    #[test]
    fn unread_keeps_the_split_id_first_and_numbers_extra_pieces_above_the_plan() {
        let plan = vec![
            Split {
                id: 7,
                job_id: 1,
                table: "t".into(),
                partition: None,
                payload: rows(Some(0), Some(100)),
                estimated_rows: Some(100),
            },
            Split {
                id: 9,
                job_id: 1,
                table: "t".into(),
                partition: None,
                payload: rows(Some(100), Some(200)),
                estimated_rows: Some(100),
            },
        ];
        let mut p = SnapshotProgress {
            job_id: 1,
            plan,
            ..Default::default()
        };
        let d = |root, payload| GssDone {
            root,
            piece: 0,
            payload,
        };
        p.add(&d(7, rows(Some(20), Some(40))), 20);
        p.add(&d(9, rows(Some(100), Some(200))), 100);
        let unread = p.unread();
        let ids: Vec<(u64, u64)> = unread.iter().map(|(r, s)| (*r, s.id)).collect();
        assert_eq!(ids, vec![(7, 7), (7, 10)]);
        assert_eq!(unread[0].1.payload, rows(Some(0), Some(20)));
        assert_eq!(unread[1].1.payload, rows(Some(40), Some(100)));
        assert_eq!(p.rows, 120);
    }

    proptest! {
        #![proptest_config(ProptestConfig { cases: 200, ..ProptestConfig::default() })]
        /// Random finished pieces of a split (disjoint, as the scheduler makes them): the
        /// remaining ranges and the finished ones tile the split exactly.
        #[test]
        fn finished_and_remaining_tile_the_split(cuts in proptest::collection::btree_set(1u64..99, 0..12), mask in any::<u16>()) {
            let mut edges = vec![0u64];
            edges.extend(cuts);
            edges.push(100);
            let mut done = Vec::new();
            let mut finished = vec![false; 100];
            for (i, w) in edges.windows(2).enumerate() {
                if mask & (1 << (i % 16)) != 0 {
                    merge_into(&mut done, rows(Some(w[0]), Some(w[1])));
                    for b in w[0]..w[1] { finished[b as usize] = true; }
                }
            }
            prop_assert!(done.len() <= edges.len());
            let rest = remaining(&rows(Some(0), Some(100)), &done);
            let mut seen = finished.clone();
            for p in &rest {
                let SplitPayload::RowId { lower: Some(l), upper: Some(h) } = p else { panic!("{p:?}") };
                let (l, h) = (RowIdCoord::parse(l).unwrap().linear().unwrap(), RowIdCoord::parse(h).unwrap().linear().unwrap());
                prop_assert!(l < h);
                for b in l..h {
                    prop_assert!(!seen[b as usize], "block {} read twice", b);
                    seen[b as usize] = true;
                }
            }
            prop_assert!(seen.iter().all(|s| *s), "a block is neither finished nor unread");
        }
    }
}
