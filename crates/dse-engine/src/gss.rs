//! Guided self-scheduling of snapshot splits (design 7.2): big pieces first, and a reader
//! that runs out of work takes the unread second half of the largest piece still being read.
//!
//! The scheduler runs inside the process that reads the snapshot (DataInit's writer tasks), so
//! every hand-over is one critical section under one mutex; nothing is persisted. A crash
//! restarts the whole snapshot (the shadow table is prepared afresh), as before.
//!
//! **Stepped reads.** A steppable piece (a ROWID range of one data object, or an integer key
//! range, both ends bounded) is not read with one statement. The reader asks
//! [`GssScheduler::next_step`] for consecutive half-open steps `[cur, cur + step)` and reads
//! each to its end; the steps of a piece tile it exactly. A cut moves the piece's upper end to
//! a step boundary at or after the end of the step in flight, so the reader of the piece never
//! needs rows of one statement to arrive in any order: a ROWID range scan returns rows in
//! extent-map order, which need not be ROWID order, so stopping a single statement at a ROWID
//! could lose rows. Every row of `[lower, cut)` is read by the original reader, every row of
//! `[cut, upper)` by the thief, and no step crosses the cut.
//!
//! **Bounds.** A cut needs an empty pending queue, leaves the thief at least
//! [`GssConfig::min_piece_rows`] estimated rows, stays below [`GssConfig::max_depth`] cuts per
//! lineage and [`GssConfig::max_subdivisions`] per snapshot. Each piece issues at most
//! [`GssConfig::steps_per_piece`] steps (fewer for small pieces, [`GssConfig::min_step_rows`];
//! plus one after a restart's re-read), so the statements
//! of one snapshot are at most `(splits + max_subdivisions) * steps_per_piece` per attempt,
//! all with the existing bound-only snapshot SQL shapes.
//!
//! Splits that cannot be stepped (open ends, string or date keys, `IS NULL` chunks, ROWIDs of
//! two data objects) are read with one statement as before and are leased first, since nothing
//! can take work off them later.

use dse_core::rowid::RowIdCoord;
use dse_core::{Split, SplitPayload};
use serde_json::Value;
use std::collections::BTreeMap;
use std::sync::Mutex;

/// Which payloads a source lets the scheduler cut (see [`crate::EngineSource::split_cuts`]).
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub enum SplitCuts {
    /// Split bounds are opaque: every split is read with one statement.
    #[default]
    None,
    /// `RowId` bounds are Oracle extended ROWIDs ([`dse_core::rowid`]).
    RowId,
    /// ROWID cuts plus `Index` splits with integer bounds on `column` (the leading primary-key
    /// column of an index-organized table, whose key range scan is cheap per step). `Index`
    /// splits on any other column stay one statement.
    RowIdAndIntIndex { column: String },
}

/// Tunables; [`GssConfig::for_readers`] gives the defaults.
#[derive(Debug, Clone)]
pub struct GssConfig {
    /// Stepped reads and tail cuts. Off: one statement per split, leased big first.
    pub cuts: bool,
    /// Steps a piece is read in (its step size is its span divided by this).
    pub steps_per_piece: u32,
    /// Cuts along one lineage (a split, its thief pieces and theirs): at most `2^max_depth`
    /// pieces come from one split.
    pub max_depth: u32,
    /// Cuts per snapshot.
    pub max_subdivisions: usize,
    /// Smallest estimated row count a thief may take.
    pub min_piece_rows: u64,
    /// Smallest estimated rows per step: a piece is read in `min(steps_per_piece,
    /// est / min_step_rows)` steps (at least one), so small pieces stay one statement. Each
    /// ROWID range statement costs a few buffer gets of its own (segment header and extent
    /// map, about 7 measured), which tiny steps would multiply.
    pub min_step_rows: u64,
}

impl GssConfig {
    /// Defaults for `readers` parallel readers fetching `fetch_rows` rows per batch: 8 steps per
    /// piece, depth 3, `4 * readers` cuts, thief pieces of at least two fetch batches.
    pub fn for_readers(readers: usize, fetch_rows: u64) -> Self {
        Self {
            cuts: true,
            steps_per_piece: 8,
            max_depth: 3,
            max_subdivisions: readers.max(1).saturating_mul(4),
            min_piece_rows: fetch_rows.saturating_mul(2).max(1),
            min_step_rows: fetch_rows.saturating_mul(2).max(1),
        }
    }

    /// Steps for a piece of `est` estimated rows (unknown: `steps_per_piece`).
    fn steps_for(&self, est: Option<u64>) -> u32 {
        let max = self.steps_per_piece.max(1);
        est.map_or(max, |rows| {
            u32::try_from(rows / self.min_step_rows.max(1))
                .unwrap_or(max)
                .clamp(1, max)
        })
    }
}

/// A finished piece: the planned split it belongs to and the exact range it read.
#[derive(Debug, Clone, PartialEq)]
pub struct GssDone {
    pub root: u64,
    pub piece: u64,
    pub payload: SplitPayload,
}

/// One cut, for logs and tests.
#[derive(Debug, Clone, PartialEq)]
pub struct Subdivision {
    pub victim: u64,
    pub thief: u64,
    /// The thief's range: `[cut, old upper)`; the victim keeps `[.., cut)`.
    pub thief_payload: SplitPayload,
}

/// A piece handed to a reader by [`GssScheduler::acquire`].
#[derive(Debug, Clone)]
pub struct GssLease {
    /// The piece's id; its steps carry it as `Split::id`.
    pub id: u64,
    /// The piece's range when leased (its upper end may shrink later).
    pub split: Split,
    /// The cut that made this piece, when it was taken from a running one.
    pub stolen: Option<Subdivision>,
}

/// Counters of one scheduler.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct GssStats {
    pub pieces: usize,
    pub subdivisions: usize,
    pub steps: usize,
}

#[derive(Debug, Clone, PartialEq)]
enum Axis {
    RowId { obj: u64 },
    Int { column: String },
}

impl Axis {
    fn value(&self, pos: i128) -> Bound {
        match self {
            Self::RowId { obj } => Bound::RowId(
                RowIdCoord::block_start(*obj, u64::try_from(pos).unwrap_or(0)).encode(),
            ),
            Self::Int { .. } => Bound::Int(i64::try_from(pos).unwrap_or(i64::MAX)),
        }
    }

    fn payload(&self, lower: &Bound, upper: &Bound) -> SplitPayload {
        match (self, lower, upper) {
            (Self::RowId { .. }, Bound::RowId(lo), Bound::RowId(hi)) => SplitPayload::RowId {
                lower: Some(lo.clone()),
                upper: Some(hi.clone()),
            },
            (Self::Int { column }, Bound::Int(lo), Bound::Int(hi)) => SplitPayload::Index {
                column: column.clone(),
                lower: Some(Value::from(*lo)),
                upper: Some(Value::from(*hi)),
            },
            _ => unreachable!("bounds always follow their axis"),
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
enum Bound {
    RowId(String),
    Int(i64),
}

/// Cut state of a steppable piece. Positions are linear block numbers (ROWID) or key values.
#[derive(Debug, Clone)]
struct Steps {
    axis: Axis,
    origin: (Bound, i128),
    upper: (Bound, i128),
    cursor: (Bound, i128),
    /// The cursor is still the piece's lower bound, which may sit inside a block, so a cut
    /// there must be strictly above it.
    at_origin: bool,
    /// End position of the step handed out last; the cursor moves there on the next request.
    in_flight: Option<i128>,
    step: i128,
    /// Rows per position unit, from the planner's estimate.
    density: Option<f64>,
    depth: u32,
}

impl Steps {
    fn of(split: &Split, cuts: &SplitCuts) -> Option<Self> {
        let (axis, lo, lo_pos, hi, hi_pos) = match (&split.payload, cuts) {
            (
                SplitPayload::RowId {
                    lower: Some(lo),
                    upper: Some(hi),
                },
                SplitCuts::RowId | SplitCuts::RowIdAndIntIndex { .. },
            ) => {
                let (a, b) = (RowIdCoord::parse(lo)?, RowIdCoord::parse(hi)?);
                if a.obj != b.obj {
                    return None;
                }
                (
                    Axis::RowId { obj: a.obj },
                    Bound::RowId(lo.clone()),
                    i128::from(a.linear()?),
                    Bound::RowId(hi.clone()),
                    i128::from(b.linear()?),
                )
            }
            (
                SplitPayload::Index {
                    column,
                    lower: Some(lo),
                    upper: Some(hi),
                },
                SplitCuts::RowIdAndIntIndex { column: allowed },
            ) if column.eq_ignore_ascii_case(allowed) => {
                let (a, b) = (lo.as_i64()?, hi.as_i64()?);
                (
                    Axis::Int {
                        column: column.clone(),
                    },
                    Bound::Int(a),
                    i128::from(a),
                    Bound::Int(b),
                    i128::from(b),
                )
            }
            _ => return None,
        };
        // A piece needs a position strictly between its ends to be worth stepping.
        if hi_pos - lo_pos < 2 {
            return None;
        }
        Some(Self {
            axis,
            origin: (lo.clone(), lo_pos),
            upper: (hi, hi_pos),
            cursor: (lo, lo_pos),
            at_origin: true,
            in_flight: None,
            step: 1,
            density: split
                .estimated_rows
                .map(|r| r as f64 / (hi_pos - lo_pos) as f64),
            depth: 0,
        })
    }

    fn set_step(&mut self, steps: u32) {
        let span = self.upper.1 - self.origin.1;
        let n = i128::from(steps.max(1));
        self.step = ((span + n - 1) / n).max(1);
    }

    /// Lowest position a cut may take now.
    fn min_cut(&self) -> i128 {
        match self.in_flight {
            Some(end) => end,
            None if self.at_origin => self.cursor.1 + 1,
            None => self.cursor.1,
        }
    }

    fn estimate(&self, units: i128) -> Option<u64> {
        self.density.map(|d| (d * units as f64).ceil() as u64)
    }
}

#[derive(Debug, Clone)]
struct Piece {
    /// The planned split this piece is part of (a thief inherits its victim's).
    root: u64,
    split: Split,
    steps: Option<Steps>,
    /// Unsteppable pieces: the single statement was handed out.
    issued: bool,
}

impl Piece {
    fn new(root: u64, split: Split, cuts: &SplitCuts, cfg: &GssConfig) -> Self {
        let steps = cfg
            .cuts
            .then(|| Steps::of(&split, cuts))
            .flatten()
            .map(|mut s| {
                s.set_step(cfg.steps_for(split.estimated_rows));
                s
            });
        Self {
            root,
            split,
            steps,
            issued: false,
        }
    }

    /// Lease order: unsteppable first, then larger estimates, then wider spans.
    fn order_key(&self) -> (bool, std::cmp::Reverse<u64>, std::cmp::Reverse<i128>, u64) {
        let span = self.steps.as_ref().map_or(0, |s| s.upper.1 - s.origin.1);
        (
            self.steps.is_some(),
            std::cmp::Reverse(self.split.estimated_rows.unwrap_or(0)),
            std::cmp::Reverse(span),
            self.split.id,
        )
    }

    fn current_split(&self) -> Split {
        let mut s = self.split.clone();
        if let Some(st) = &self.steps {
            s.payload = st.axis.payload(&st.origin.0, &st.upper.0);
        }
        s
    }
}

#[derive(Debug, Default)]
struct State {
    pending: Vec<Piece>,
    active: BTreeMap<u64, Piece>,
    next_id: u64,
    stats: GssStats,
}

/// Snapshot split scheduler; see the module docs.
#[derive(Debug)]
pub struct GssScheduler {
    cfg: GssConfig,
    table: String,
    state: Mutex<State>,
}

impl GssScheduler {
    /// Schedule `splits` (one snapshot). `cuts` is what the source allows to cut. Thief pieces
    /// get ids above every planned id.
    pub fn new(splits: Vec<Split>, cuts: SplitCuts, cfg: GssConfig) -> Self {
        Self::with_roots(splits.into_iter().map(|s| (s.id, s)).collect(), cuts, cfg)
    }

    /// Schedule `(root, piece)` pairs: pieces of planned splits (a resumed snapshot schedules
    /// only the unread ranges of its plan). Piece ids must be unique; [`GssDone::root`] names
    /// the planned split a finished piece belongs to.
    pub fn with_roots(pieces: Vec<(u64, Split)>, cuts: SplitCuts, cfg: GssConfig) -> Self {
        let table = pieces
            .first()
            .map(|(_, s)| s.table.clone())
            .unwrap_or_default();
        let next_id = pieces
            .iter()
            .map(|(r, s)| s.id.max(*r))
            .max()
            .map_or(1, |m| m + 1);
        let mut pending: Vec<Piece> = pieces
            .into_iter()
            .map(|(root, s)| Piece::new(root, s, &cuts, &cfg))
            .collect();
        pending.sort_by_key(Piece::order_key);
        pending.reverse(); // pop() from the back takes the first in lease order
        let pieces = pending.len();
        Self {
            cfg,
            table,
            state: Mutex::new(State {
                pending,
                active: BTreeMap::new(),
                next_id,
                stats: GssStats {
                    pieces,
                    ..GssStats::default()
                },
            }),
        }
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, State> {
        // A panic inside the critical section leaves no half-made cut: every mutation below
        // happens after all checks. Recover the guard rather than poison the snapshot.
        self.state.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// The next piece for an idle reader: a pending one (lease order), else the second half of
    /// the running piece with the most estimated rows left. `None`: nothing left to give.
    pub fn acquire(&self) -> Option<GssLease> {
        let mut st = self.lock();
        if let Some(piece) = st.pending.pop() {
            let lease = GssLease {
                id: piece.split.id,
                split: piece.current_split(),
                stolen: None,
            };
            st.active.insert(piece.split.id, piece);
            crate::ops_metrics::add_gss_pieces_in_flight(1);
            return Some(lease);
        }
        self.steal(&mut st)
    }

    fn steal(&self, st: &mut State) -> Option<GssLease> {
        if st.stats.subdivisions >= self.cfg.max_subdivisions {
            return None;
        }
        // (thief rows or units, victim id, cut position)
        let mut best: Option<(u64, u64, i128)> = None;
        for (id, piece) in &st.active {
            let Some(s) = &piece.steps else { continue };
            if s.depth >= self.cfg.max_depth {
                continue;
            }
            let hi = s.upper.1;
            let cut = s.min_cut().max(s.cursor.1 + (hi - s.cursor.1) / 2);
            if cut >= hi {
                continue;
            }
            let units = hi - cut;
            let worth = match s.estimate(units) {
                Some(rows) if rows >= self.cfg.min_piece_rows => rows,
                Some(_) => continue,
                None => u64::try_from(units).unwrap_or(u64::MAX),
            };
            if best.is_none_or(|(w, _, _)| worth > w) {
                best = Some((worth, *id, cut));
            }
        }
        let (_, victim_id, cut) = best?;
        let thief_id = st.next_id;
        st.next_id += 1;
        let victim = st.active.get_mut(&victim_id)?;
        let s = victim.steps.as_mut()?;
        let cut_bound = s.axis.value(cut);
        let old_upper = std::mem::replace(&mut s.upper, (cut_bound.clone(), cut));
        let thief_units = old_upper.1 - cut;
        s.depth += 1;
        let mut thief_steps = Steps {
            axis: s.axis.clone(),
            origin: (cut_bound.clone(), cut),
            upper: old_upper.clone(),
            cursor: (cut_bound.clone(), cut),
            // Nothing read yet: a cut must leave the thief at least one unit (a cut at its
            // lower end would hand the whole piece to the next thief and do no work).
            at_origin: true,
            in_flight: None,
            step: 1,
            density: s.density,
            depth: s.depth,
        };
        let est_thief = s.estimate(thief_units);
        thief_steps.set_step(self.cfg.steps_for(est_thief));
        if let (Some(total), Some(t)) = (victim.split.estimated_rows, est_thief) {
            victim.split.estimated_rows = Some(total.saturating_sub(t).max(1));
        }
        let thief_payload = s.axis.payload(&cut_bound, &old_upper.0);
        let mut split = victim.split.clone();
        split.id = thief_id;
        split.payload = thief_payload.clone();
        split.estimated_rows = est_thief;
        let thief = Piece {
            root: victim.root,
            split: split.clone(),
            steps: Some(thief_steps),
            issued: false,
        };
        st.active.insert(thief_id, thief);
        st.stats.subdivisions += 1;
        st.stats.pieces += 1;
        crate::ops_metrics::record_gss_subdivision();
        crate::ops_metrics::add_gss_pieces_in_flight(1);
        let sub = Subdivision {
            victim: victim_id,
            thief: thief_id,
            thief_payload,
        };
        tracing::info!(
            table = %self.table,
            victim = victim_id,
            thief = thief_id,
            est_rows = est_thief,
            subdivisions = st.stats.subdivisions,
            "GSS: an idle reader took the unread tail of a running snapshot piece"
        );
        Some(GssLease {
            id: thief_id,
            split,
            stolen: Some(sub),
        })
    }

    /// The next statement of piece `id`: a step of a steppable piece, the whole split of an
    /// unsteppable one. Calling it again means the previous step was read to its end. `None`:
    /// nothing left to read; the caller then calls [`Self::finish`] (or [`Self::restart`]).
    pub fn next_step(&self, id: u64) -> Option<Split> {
        let mut st = self.lock();
        let piece = st.active.get_mut(&id)?;
        let out = match piece.steps.as_mut() {
            None => (!std::mem::replace(&mut piece.issued, true)).then(|| piece.split.clone()),
            Some(s) => {
                if let Some(end) = s.in_flight.take() {
                    s.cursor = if end >= s.upper.1 {
                        (s.upper.0.clone(), s.upper.1)
                    } else {
                        (s.axis.value(end), end)
                    };
                    s.at_origin = false;
                }
                if s.cursor.1 >= s.upper.1 {
                    None
                } else {
                    let end = s.cursor.1 + s.step;
                    let (upper, end) = if end >= s.upper.1 {
                        (s.upper.0.clone(), s.upper.1)
                    } else {
                        (s.axis.value(end), end)
                    };
                    s.in_flight = Some(end);
                    let mut split = piece.split.clone();
                    split.payload = s.axis.payload(&s.cursor.0, &upper);
                    Some(split)
                }
            }
        };
        if out.is_some() {
            st.stats.steps += 1;
            crate::ops_metrics::record_gss_step();
        }
        out
    }

    /// Piece `id` is read and loaded: release it and return the range it covered (cuts
    /// applied). Until then a failed final load can still [`Self::restart`] it.
    pub fn finish(&self, id: u64) -> Option<GssDone> {
        let piece = self.lock().active.remove(&id)?;
        crate::ops_metrics::add_gss_pieces_in_flight(-1);
        Some(GssDone {
            root: piece.root,
            piece: id,
            payload: piece.current_split().payload,
        })
    }

    /// A failed attempt of piece `id` re-reads it from its lower end (rows it already loaded
    /// are rewritten with the same key and sequence). Cuts made meanwhile stand.
    pub fn restart(&self, id: u64) {
        let mut st = self.lock();
        if let Some(piece) = st.active.get_mut(&id) {
            piece.issued = false;
            if let Some(s) = piece.steps.as_mut() {
                s.cursor = s.origin.clone();
                s.at_origin = true;
                s.in_flight = None;
            }
        }
    }

    /// Drop piece `id` without finishing it (the snapshot is failing).
    pub fn release(&self, id: u64) {
        if self.lock().active.remove(&id).is_some() {
            crate::ops_metrics::add_gss_pieces_in_flight(-1);
        }
    }

    /// Nothing pending and no piece being read: every planned split has been read.
    pub fn is_drained(&self) -> bool {
        let st = self.lock();
        st.pending.is_empty() && st.active.is_empty()
    }

    pub fn stats(&self) -> GssStats {
        self.lock().stats
    }
}

impl Drop for GssScheduler {
    fn drop(&mut self) {
        let n = self.lock().active.len();
        if n > 0 {
            crate::ops_metrics::add_gss_pieces_in_flight(-(n as i64));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use dse_core::rowid::cmp_rowid_text;
    use proptest::prelude::*;
    use std::cmp::Ordering;

    const OBJ: u64 = 77_146;

    fn rid(linear: u64, row: u64) -> String {
        let mut c = RowIdCoord::block_start(OBJ, linear);
        c.row = row;
        c.encode()
    }

    fn rowid_split(id: u64, lo: (u64, u64), hi: (u64, u64), est: u64) -> Split {
        Split {
            id,
            job_id: 1,
            table: "T".into(),
            partition: None,
            payload: SplitPayload::RowId {
                lower: Some(rid(lo.0, lo.1)),
                upper: Some(rid(hi.0, hi.1)),
            },
            estimated_rows: Some(est),
        }
    }

    fn cfg() -> GssConfig {
        GssConfig {
            min_piece_rows: 1,
            ..GssConfig::for_readers(4, 1)
        }
    }

    fn in_range(payload: &SplitPayload, r: &str) -> bool {
        let SplitPayload::RowId { lower, upper } = payload else {
            panic!("rowid payload expected")
        };
        lower
            .as_deref()
            .is_none_or(|l| cmp_rowid_text(r, l) != Ordering::Less)
            && upper
                .as_deref()
                .is_none_or(|h| cmp_rowid_text(r, h) == Ordering::Less)
    }

    #[test]
    fn unsteppable_splits_first_then_big_first() {
        let mut open = rowid_split(1, (0, 0), (10, 0), 100);
        open.payload = SplitPayload::RowId {
            lower: None,
            upper: Some(rid(10, 0)),
        };
        let small = rowid_split(2, (10, 0), (20, 0), 100);
        let big = rowid_split(3, (20, 0), (100, 0), 100);
        let est = rowid_split(4, (100, 0), (110, 0), 1000);
        let s = GssScheduler::new(vec![small, big, open, est], SplitCuts::RowId, cfg());
        let order: Vec<u64> = std::iter::from_fn(|| s.acquire().filter(|l| l.stolen.is_none()))
            .take(4)
            .map(|l| l.id)
            .collect();
        assert_eq!(order, [1, 4, 3, 2]);
    }

    #[test]
    fn opaque_sources_read_each_split_once() {
        let s = GssScheduler::new(
            vec![rowid_split(1, (0, 0), (100, 0), 10)],
            SplitCuts::None,
            cfg(),
        );
        let l = s.acquire().unwrap();
        assert_eq!(s.next_step(l.id).unwrap().payload, l.split.payload);
        assert!(s.acquire().is_none(), "nothing to cut");
        assert!(s.next_step(l.id).is_none());
        assert_eq!(s.stats().steps, 1);
    }

    #[test]
    fn steps_tile_the_split_and_a_cut_lands_after_the_step_in_flight() {
        let s = GssScheduler::new(
            vec![rowid_split(7, (0, 5), (80, 3), 800)],
            SplitCuts::RowId,
            cfg(),
        );
        let l = s.acquire().unwrap();
        let first = s.next_step(l.id).unwrap();
        assert_eq!(
            first.payload,
            SplitPayload::RowId {
                lower: Some(rid(0, 5)),
                upper: Some(rid(10, 0)),
            }
        );
        // An idle reader takes the second half of the remaining [0, 80).
        let thief = s.acquire().unwrap();
        let sub = thief.stolen.clone().unwrap();
        assert_eq!((sub.victim, sub.thief), (7, 8));
        assert_eq!(
            sub.thief_payload,
            SplitPayload::RowId {
                lower: Some(rid(40, 0)),
                upper: Some(rid(80, 3)),
            }
        );
        let mut victim_steps = vec![first];
        while let Some(st) = s.next_step(l.id) {
            victim_steps.push(st);
        }
        let last = victim_steps.last().unwrap();
        assert!(
            matches!(&last.payload, SplitPayload::RowId { upper: Some(u), .. } if *u == rid(40, 0))
        );
        assert_eq!(victim_steps.len(), 4);
        assert_eq!(s.stats().subdivisions, 1);
    }

    #[test]
    fn small_pieces_stay_one_statement_big_ones_step() {
        // Two fetch batches of 100 rows per step at least.
        let c = GssConfig::for_readers(4, 100);
        let s = GssScheduler::new(
            vec![
                rowid_split(1, (0, 0), (64, 0), 150),
                rowid_split(2, (64, 0), (128, 0), 1000),
                rowid_split(3, (128, 0), (192, 0), 100_000),
            ],
            SplitCuts::RowId,
            c,
        );
        let mut steps = BTreeMap::new();
        for _ in 0..3 {
            let l = s.acquire().unwrap();
            let mut n = 0;
            while s.next_step(l.id).is_some() {
                n += 1;
            }
            s.finish(l.id);
            steps.insert(l.id, n);
        }
        assert_eq!(steps, BTreeMap::from([(1, 1), (2, 5), (3, 8)]));
    }

    #[test]
    fn bounds_stop_cuts() {
        // Thief share below min_piece_rows: no cut.
        let mut c = cfg();
        c.min_piece_rows = 1_000;
        let s = GssScheduler::new(
            vec![rowid_split(1, (0, 0), (64, 0), 1000)],
            SplitCuts::RowId,
            c,
        );
        let l = s.acquire().unwrap();
        s.next_step(l.id).unwrap();
        assert!(s.acquire().is_none());
        // Depth and per-snapshot caps.
        let mut c = cfg();
        c.max_depth = 1;
        let s = GssScheduler::new(
            vec![rowid_split(1, (0, 0), (1 << 20, 0), 1 << 20)],
            SplitCuts::RowId,
            c,
        );
        let l = s.acquire().unwrap();
        s.next_step(l.id).unwrap();
        assert!(s.acquire().is_some());
        assert!(s.acquire().is_none(), "both halves are at depth 1");
        let mut c = cfg();
        c.max_subdivisions = 2;
        let s = GssScheduler::new(
            vec![rowid_split(1, (0, 0), (1 << 20, 0), 1 << 20)],
            SplitCuts::RowId,
            c,
        );
        s.acquire().unwrap();
        assert!(s.acquire().is_some() && s.acquire().is_some());
        assert!(s.acquire().is_none());
        assert_eq!(s.stats().subdivisions, 2);
        // A step that already reaches the upper end leaves nothing to cut.
        let mut c = cfg();
        c.steps_per_piece = 1;
        let s = GssScheduler::new(
            vec![rowid_split(1, (0, 0), (64, 0), 64)],
            SplitCuts::RowId,
            c,
        );
        let l = s.acquire().unwrap();
        s.next_step(l.id).unwrap();
        assert!(s.acquire().is_none());
    }

    #[test]
    fn int_index_cuts_at_key_values_only_when_allowed() {
        let split = Split {
            id: 1,
            job_id: 1,
            table: "T".into(),
            partition: None,
            payload: SplitPayload::Index {
                column: "ID".into(),
                lower: Some(Value::from(100)),
                upper: Some(Value::from(1700)),
            },
            estimated_rows: Some(1600),
        };
        let s = GssScheduler::new(vec![split.clone()], SplitCuts::RowId, cfg());
        let l = s.acquire().unwrap();
        assert_eq!(s.next_step(l.id).unwrap().payload, split.payload);
        let other = SplitCuts::RowIdAndIntIndex {
            column: "OTHER".into(),
        };
        let s = GssScheduler::new(vec![split.clone()], other, cfg());
        let l = s.acquire().unwrap();
        assert_eq!(s.next_step(l.id).unwrap().payload, split.payload);
        let pk = SplitCuts::RowIdAndIntIndex {
            column: "id".into(),
        };
        let s = GssScheduler::new(vec![split], pk, cfg());
        let l = s.acquire().unwrap();
        s.next_step(l.id).unwrap(); // [100, 300)
        let t = s.acquire().unwrap();
        // Duplicate keys stay on one side: the cut is a key value, `k < 900` vs `k >= 900`.
        assert_eq!(
            t.split.payload,
            SplitPayload::Index {
                column: "ID".into(),
                lower: Some(Value::from(900)),
                upper: Some(Value::from(1700)),
            }
        );
    }

    /// Review rv-gss #3: a thief piece nobody has started reading cannot be stolen whole.
    #[test]
    fn an_unstarted_thief_piece_keeps_at_least_one_unit() {
        let s = GssScheduler::new(
            vec![rowid_split(1, (0, 0), (2, 0), 4)],
            SplitCuts::RowId,
            cfg(),
        );
        let l = s.acquire().unwrap();
        s.next_step(l.id).unwrap(); // [0, 1) in flight
        let t = s.acquire().unwrap();
        assert_eq!(t.stolen.as_ref().map(|x| x.thief), Some(t.id));
        // The thief [1, 2) is one unit and unstarted: nothing to give away.
        assert!(s.acquire().is_none(), "a 100 % steal of an unstarted piece");
        assert_eq!(s.stats().subdivisions, 1);
        assert!(s.next_step(t.id).is_some(), "the thief keeps its unit");
    }

    #[test]
    fn restart_rereads_from_the_lower_end_but_keeps_the_cut() {
        let s = GssScheduler::new(
            vec![rowid_split(1, (3, 1), (83, 0), 80)],
            SplitCuts::RowId,
            cfg(),
        );
        let l = s.acquire().unwrap();
        s.next_step(l.id).unwrap();
        s.next_step(l.id).unwrap();
        let t = s.acquire().unwrap();
        s.restart(l.id);
        let again = s.next_step(l.id).unwrap();
        assert!(
            matches!(&again.payload, SplitPayload::RowId { lower: Some(lo), .. } if *lo == rid(3, 1))
        );
        let mut last = again;
        while let Some(st) = s.next_step(l.id) {
            last = st;
        }
        let SplitPayload::RowId {
            lower: Some(cut), ..
        } = &t.split.payload
        else {
            panic!()
        };
        assert!(matches!(&last.payload, SplitPayload::RowId { upper: Some(u), .. } if u == cut));
    }

    /// Random reads, steals and restarts over random splits: every row is read exactly once
    /// by the pieces' final attempts, statements stay within the documented bound, and every
    /// step's bounds are ordered by Oracle's ROWID order.
    fn simulate(
        bounds: Vec<(u64, u64)>,
        rows: &[(u64, u64)],
        ops: &[u8],
        steps_per_piece: u32,
    ) -> std::result::Result<(), TestCaseError> {
        let splits: Vec<Split> = bounds
            .iter()
            .enumerate()
            .map(|(i, (lo, hi))| rowid_split(i as u64 + 1, (*lo, 0), (*hi, 0), hi - lo))
            .collect();
        let n_splits = splits.len();
        let mut c = cfg();
        c.steps_per_piece = steps_per_piece;
        let max_sub = c.max_subdivisions;
        let s = GssScheduler::new(splits, SplitCuts::RowId, c);
        // piece id -> rows read by its current attempt
        let mut reading: BTreeMap<u64, Vec<String>> = BTreeMap::new();
        let mut done: Vec<String> = Vec::new();
        let mut statements = 0usize;
        let mut restarts = 0usize;
        let rows: Vec<String> = rows.iter().map(|(b, r)| rid(*b, *r)).collect();
        let read = |payload: &SplitPayload| -> Vec<String> {
            rows.iter()
                .filter(|r| in_range(payload, r))
                .cloned()
                .collect()
        };
        let mut i = 0usize;
        loop {
            let op = ops.get(i).copied().unwrap_or(0);
            i += 1;
            let ids: Vec<u64> = reading.keys().copied().collect();
            match op % 4 {
                // A reader steps (or finishes) a piece.
                0 | 1 if !ids.is_empty() => {
                    let id = ids[(op as usize / 4) % ids.len()];
                    match s.next_step(id) {
                        Some(step) => {
                            statements += 1;
                            if let SplitPayload::RowId {
                                lower: Some(lo),
                                upper: Some(hi),
                            } = &step.payload
                            {
                                prop_assert_eq!(cmp_rowid_text(lo, hi), Ordering::Less);
                            }
                            reading.get_mut(&id).unwrap().extend(read(&step.payload));
                        }
                        None => {
                            done.extend(reading.remove(&id).unwrap());
                            s.finish(id);
                        }
                    }
                }
                // An attempt fails: its rows are discarded and it starts over.
                3 if !ids.is_empty() && restarts < 8 => {
                    let id = ids[(op as usize / 4) % ids.len()];
                    s.restart(id);
                    reading.get_mut(&id).unwrap().clear();
                    restarts += 1;
                }
                // An idle reader asks for work.
                _ => match s.acquire() {
                    Some(l) => {
                        prop_assert!(reading.insert(l.id, Vec::new()).is_none());
                    }
                    None if ids.is_empty() => break,
                    None => {}
                },
            }
        }
        let mut want = rows.clone();
        want.sort();
        done.sort();
        prop_assert_eq!(done, want, "every row exactly once");
        let stats = s.stats();
        prop_assert!(stats.subdivisions <= max_sub);
        prop_assert!(
            statements
                <= (n_splits + stats.subdivisions) * steps_per_piece as usize
                    + restarts * steps_per_piece as usize,
            "statements {} over the bound",
            statements
        );
        Ok(())
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(160))]

        #[test]
        fn cuts_never_lose_or_repeat_rows(
            cuts in proptest::collection::btree_set(0u64..4000, 2..8),
            rows in proptest::collection::btree_set((0u64..4000, 0u64..4), 0..300),
            ops in proptest::collection::vec(any::<u8>(), 0..400),
            steps in 1u32..10,
        ) {
            let cuts: Vec<u64> = cuts.into_iter().collect();
            let bounds: Vec<(u64, u64)> = cuts.windows(2).map(|w| (w[0], w[1])).collect();
            let (lo, hi) = (cuts[0], *cuts.last().unwrap());
            let rows: Vec<(u64, u64)> = rows.into_iter().filter(|(b, _)| *b >= lo && *b < hi).collect();
            simulate(bounds, &rows, &ops, steps)?;
        }
    }
}
