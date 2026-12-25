//! Apply observations only after the complete batch is durably written.
use crate::{Error, Result};
use std::{collections::BTreeMap, time::Duration};
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Hole {
    pub first_seen: Duration,
    pub end: u64,
}
pub struct Tracker {
    hw: u64,
    holes: BTreeMap<u64, Hole>,
    /// Step-start time of the last source read of each hole (keyed like `holes`). Missing
    /// means "not read since it was created or restored": due at once and not yet covered.
    /// In memory only (one entry per hole, at most); never decides whether a hole exists.
    read_at: BTreeMap<u64, Duration>,
}

/// How often a hole is re-read from the source, by its age (`now - first_seen`).
/// Holes are **never** dropped or closed because of age (only SwitchSource switch holes
/// close, Q56); this only spaces out the re-reads of old holes. A hole whose age reaches
/// `suspect_after` is re-read every 15 minutes (it is also reported as suspect).
pub fn hole_reread_interval(age: Duration, suspect_after: Duration) -> Duration {
    if age >= suspect_after {
        Duration::from_secs(15 * 60)
    } else if age < Duration::from_secs(5) {
        Duration::ZERO
    } else if age < Duration::from_secs(60) {
        Duration::from_secs(2)
    } else if age < Duration::from_secs(600) {
        Duration::from_secs(15)
    } else {
        Duration::from_secs(60)
    }
}

/// Bounds both IN parameters and BETWEEN predicates for the sorted, disjoint `spans`. If
/// ranges exceed the budget, merge their query spans (including already-seen IDs); callers
/// filter results against the hole tracker. No span is omitted.
pub fn plan_spans(spans: &[(u64, u64)], in_limit: usize, range_limit: usize) -> Result<QueryPlan> {
    if range_limit == 0 {
        return Err(Error::InvalidInput("range limit must be positive".into()));
    }
    let count: u128 = spans
        .iter()
        .map(|&(s, e)| u128::from(e) - u128::from(s) + 1)
        .sum();
    if count <= in_limit as u128 {
        return Ok(QueryPlan::In(
            spans.iter().flat_map(|&(s, e)| s..=e).collect(),
        ));
    }
    let mut ranges: Vec<(u64, u64)> = Vec::new();
    for &(start, end) in spans {
        if ranges.len() < range_limit {
            ranges.push((start, end));
        } else {
            ranges.last_mut().unwrap().1 = end;
        }
    }
    Ok(QueryPlan::Between(ranges))
}
#[derive(Debug, PartialEq, Eq)]
pub enum QueryPlan {
    In(Vec<u64>),
    Between(Vec<(u64, u64)>),
}
impl Tracker {
    /// Bounds both IN parameters and BETWEEN predicates. If ranges exceed the
    /// budget, merge their query spans (including already-seen IDs); callers
    /// filter results against the hole tracker. No hole is omitted or forgotten.
    pub fn query_plan(&self, in_limit: usize, range_limit: usize) -> Result<QueryPlan> {
        let spans: Vec<(u64, u64)> = self.holes.iter().map(|(&s, h)| (s, h.end)).collect();
        plan_spans(&spans, in_limit, range_limit)
    }
    /// Holes due for a re-read at `now` under [`hole_reread_interval`], as `(start, end)`.
    /// A hole never read since it was created or restored is always due.
    pub fn due_spans(&self, now: Duration, suspect_after: Duration) -> Vec<(u64, u64)> {
        self.holes
            .iter()
            .filter(|&(start, h)| match self.read_at.get(start) {
                None => true,
                Some(&at) => {
                    let interval =
                        hole_reread_interval(now.saturating_sub(h.first_seen), suspect_after);
                    now.saturating_sub(at) >= interval
                }
            })
            .map(|(&s, h)| (s, h.end))
            .collect()
    }
    /// Time until the next hole re-read is due at `now` (`ZERO` when one is due already),
    /// `None` without holes. An idle stream sleeping longer than this would skip the schedule
    /// of [`hole_reread_interval`].
    pub fn next_hole_due_in(&self, now: Duration, suspect_after: Duration) -> Option<Duration> {
        self.holes
            .iter()
            .map(|(start, h)| match self.read_at.get(start) {
                None => Duration::ZERO,
                Some(&at) => {
                    let interval =
                        hole_reread_interval(now.saturating_sub(h.first_seen), suspect_after);
                    interval.saturating_sub(now.saturating_sub(at))
                }
            })
            .min()
    }
    /// Record that the holes starting at the given spans were read by a step that started
    /// at `step_start` (call before observing that step's rows).
    pub fn mark_read(&mut self, spans: &[(u64, u64)], step_start: Duration) {
        for &(start, _) in spans {
            if self.holes.contains_key(&start) {
                self.read_at.insert(start, step_start);
            }
        }
    }
    /// The step-start time since which every open hole has been read: `Some(Duration::MAX)`
    /// with no holes, `None` while some hole was never read. Every change committed before
    /// it into a hole serial was returned by a hole read.
    pub fn holes_read_since(&self) -> Option<Duration> {
        let mut oldest = Duration::MAX;
        for start in self.holes.keys() {
            oldest = oldest.min(*self.read_at.get(start)?);
        }
        Some(oldest)
    }
    /// [`Self::holes_read_since`] over the holes open less than `suspect_after` only. Suspect
    /// holes (usually permanent rollback gaps) are re-read every 15 minutes and would hold it
    /// back that long; this is the coverage of the live tail, used for lag alerts only.
    pub fn fresh_holes_read_since(
        &self,
        now: Duration,
        suspect_after: Duration,
    ) -> Option<Duration> {
        let mut oldest = Duration::MAX;
        for (start, h) in &self.holes {
            if now.saturating_sub(h.first_seen) >= suspect_after {
                continue;
            }
            oldest = oldest.min(*self.read_at.get(start)?);
        }
        Some(oldest)
    }
    /// Merge holes whose spans touch (`end + 1 == next start`) into one entry. The set of
    /// missing serials is unchanged; the merged hole keeps the older `first_seen` and the
    /// older read time (or none).
    fn compact(&mut self) {
        let mut merged: BTreeMap<u64, Hole> = BTreeMap::new();
        let mut read_at: BTreeMap<u64, Duration> = BTreeMap::new();
        let mut cur: Option<(u64, Hole, Option<Duration>)> = None;
        for (&start, hole) in &self.holes {
            let at = self.read_at.get(&start).copied();
            match cur.as_mut() {
                Some((_, h, a)) if h.end.checked_add(1) == Some(start) => {
                    h.end = hole.end;
                    h.first_seen = h.first_seen.min(hole.first_seen);
                    *a = match (*a, at) {
                        (Some(x), Some(y)) => Some(x.min(y)),
                        _ => None,
                    };
                }
                _ => {
                    if let Some((s, h, a)) = cur.take() {
                        merged.insert(s, h);
                        if let Some(a) = a {
                            read_at.insert(s, a);
                        }
                    }
                    cur = Some((start, hole.clone(), at));
                }
            }
        }
        if let Some((s, h, a)) = cur {
            merged.insert(s, h);
            if let Some(a) = a {
                read_at.insert(s, a);
            }
        }
        self.holes = merged;
        self.read_at = read_at;
    }
    /// Reconstruct a tracker directly from persisted `(hw, holes)` in O(#holes) time.
    /// Validates that every hole satisfies `1 <= start <= end <= hw` and holes do not overlap.
    pub fn from_parts(hw: u64, holes: BTreeMap<u64, Hole>) -> Result<Self> {
        let mut prev_end: Option<u64> = None;
        for (&start, hole) in &holes {
            if start == 0 || start > hole.end || hole.end > hw {
                return Err(Error::InvalidInput(format!(
                    "invalid hole span ({start}..={}) for hw={hw}",
                    hole.end
                )));
            }
            if let Some(pe) = prev_end
                && start <= pe
            {
                return Err(Error::InvalidInput(format!(
                    "overlapping holes at start={start} after prev_end={pe}"
                )));
            }
            prev_end = Some(hole.end);
        }
        let mut t = Self {
            hw,
            holes,
            read_at: BTreeMap::new(),
        };
        t.compact();
        Ok(t)
    }
    /// The initial watermark is a known completed prefix; serial zero is reserved.
    pub fn new(hw: u64) -> Self {
        Self {
            hw,
            holes: BTreeMap::new(),
            read_at: BTreeMap::new(),
        }
    }
    pub fn high_watermark(&self) -> u64 {
        self.hw
    }
    pub fn holes(&self) -> &BTreeMap<u64, Hole> {
        &self.holes
    }
    pub fn low_watermark(&self) -> u64 {
        self.holes
            .first_key_value()
            .map_or(self.hw, |(id, _)| id - 1)
    }
    pub fn suspect(&self, now: Duration, age: Duration) -> Vec<(u64, u64)> {
        self.holes
            .iter()
            .filter(|(_, h)| now.saturating_sub(h.first_seen) >= age)
            .map(|(id, h)| (*id, h.end))
            .collect()
    }
    /// Apply serial IDs durably written to `log`. Holes it creates count as never read
    /// (due at once). Use [`Self::observe_read`] when a tail read that started at a known
    /// time covered every serial from `hw + 1` up to the largest of `ids`.
    pub fn observe(&mut self, ids: &[u64], now: Duration) {
        self.observe_inner(ids, now, None);
    }
    /// [`Self::observe`] for rows returned by a tail read that started at `tail_read_at`
    /// and read every serial from `hw + 1` up to the largest of `ids`: the serials it skips
    /// were not committed then, so the new hole counts as read at `tail_read_at`.
    pub fn observe_read(&mut self, ids: &[u64], now: Duration, tail_read_at: Duration) {
        self.observe_inner(ids, now, Some(tail_read_at));
    }
    fn observe_inner(&mut self, ids: &[u64], now: Duration, tail_read_at: Option<Duration>) {
        let maximum = ids.iter().copied().max().unwrap_or(self.hw).max(self.hw);
        if maximum > self.hw {
            self.holes.insert(
                self.hw + 1,
                Hole {
                    first_seen: now,
                    end: maximum,
                },
            );
            match tail_read_at {
                Some(at) => self.read_at.insert(self.hw + 1, at),
                None => self.read_at.remove(&(self.hw + 1)),
            };
            // Only a restored hole can end at `hw`; keep touching spans as one entry.
            if self
                .holes
                .range(..=self.hw)
                .next_back()
                .is_some_and(|(_, h)| h.end == self.hw)
            {
                self.compact();
            }
        }
        for id in ids {
            if let Some((&start, hole)) = self.holes.range(..=id).next_back() {
                let hole = hole.clone();
                if *id <= hole.end {
                    self.holes.remove(&start);
                    // Both pieces were read whenever the whole hole was.
                    let at = self.read_at.remove(&start);
                    if start < *id {
                        self.holes.insert(
                            start,
                            Hole {
                                end: id - 1,
                                ..hole.clone()
                            },
                        );
                        if let Some(at) = at {
                            self.read_at.insert(start, at);
                        }
                    }
                    if *id < hole.end {
                        self.holes.insert(id + 1, hole);
                        if let Some(at) = at {
                            self.read_at.insert(id + 1, at);
                        }
                    }
                }
            }
        }
        self.hw = maximum;
    }
}
/// End indices for a fully materialized sorted input. Row targets are soft:
/// a complete SERIAL_ID group always stays together, even above the target.
/// A streaming caller must buffer the final group until the next ID or EOF.
pub fn batch_ends(ids: &[u64], target_rows: usize) -> Result<Vec<usize>> {
    if target_rows == 0 || ids.windows(2).any(|w| w[0] > w[1]) {
        return Err(Error::InvalidInput(
            "positive target and sorted serial IDs required".into(),
        ));
    }
    let mut ends = Vec::new();
    let mut start = 0;
    for end in 1..=ids.len() {
        if (end == ids.len() || ids[end - 1] != ids[end])
            && (end - start >= target_rows || end == ids.len())
        {
            ends.push(end);
            start = end;
        }
    }
    Ok(ends)
}
#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;
    #[test]
    fn huge_jump_and_bounded_plan() {
        let mut t = Tracker::new(0);
        t.observe(&[u64::MAX], Duration::ZERO);
        assert_eq!(t.holes().len(), 1);
        t.observe(&[50], Duration::from_secs(1));
        assert_eq!(t.holes().len(), 2);
        assert_eq!(
            t.query_plan(10, 1).unwrap(),
            QueryPlan::Between(vec![(1, u64::MAX - 1)])
        );
        assert_eq!(t.holes()[&51].first_seen, Duration::ZERO);
        let mut small = Tracker::new(0);
        small.observe(&[3], Duration::ZERO);
        assert_eq!(small.query_plan(2, 1).unwrap(), QueryPlan::In(vec![1, 2]));
        assert!(small.query_plan(2, 0).is_err());
    }
    #[test]
    fn from_parts_restores_huge_gaps_and_rejects_invalid_spans() {
        let mut holes = BTreeMap::new();
        holes.insert(
            1,
            Hole {
                first_seen: Duration::from_secs(5),
                end: 100_000_000,
            },
        );
        holes.insert(
            100_000_002,
            Hole {
                first_seen: Duration::from_secs(9),
                end: u64::MAX - 1,
            },
        );
        let restored = Tracker::from_parts(u64::MAX, holes.clone()).unwrap();
        assert_eq!(restored.high_watermark(), u64::MAX);
        assert_eq!(restored.low_watermark(), 0);
        assert_eq!(restored.holes(), &holes);

        // Reject start == 0, start > end, end > hw, and overlapping holes
        let mut bad_zero = BTreeMap::new();
        bad_zero.insert(
            0,
            Hole {
                first_seen: Duration::ZERO,
                end: 1,
            },
        );
        assert!(Tracker::from_parts(10, bad_zero).is_err());

        let mut bad_rev = BTreeMap::new();
        bad_rev.insert(
            5,
            Hole {
                first_seen: Duration::ZERO,
                end: 4,
            },
        );
        assert!(Tracker::from_parts(10, bad_rev).is_err());

        let mut bad_hw = BTreeMap::new();
        bad_hw.insert(
            5,
            Hole {
                first_seen: Duration::ZERO,
                end: 11,
            },
        );
        assert!(Tracker::from_parts(10, bad_hw).is_err());

        let mut bad_overlap = BTreeMap::new();
        bad_overlap.insert(
            2,
            Hole {
                first_seen: Duration::ZERO,
                end: 5,
            },
        );
        bad_overlap.insert(
            5,
            Hole {
                first_seen: Duration::ZERO,
                end: 7,
            },
        );
        assert!(Tracker::from_parts(10, bad_overlap).is_err());
    }
    #[test]
    fn late_and_permanent_gaps() {
        let mut t = Tracker::new(0);
        t.observe(&[3], Duration::ZERO);
        assert_eq!(t.low_watermark(), 0);
        assert_eq!(
            t.suspect(Duration::from_secs(10), Duration::from_secs(10)),
            vec![(1, 2)]
        );
        t.observe(&[1], Duration::from_secs(20));
        assert_eq!(t.low_watermark(), 1);
        assert_eq!(t.holes()[&2].first_seen, Duration::ZERO);
        t.observe(&[], Duration::from_secs(100));
        assert!(t.holes().contains_key(&2));
        t.observe(&[2], Duration::from_secs(101));
        assert_eq!(t.low_watermark(), 3);
    }
    /// Re-reads one permanent hole (a rolled-back serial) on a 1 s step for 2 hours. Load
    /// guard: re-reads back off by age (about 125, not 7,200). Invariant: the hole is never
    /// dropped, only reported as suspect.
    #[test]
    fn permanent_hole_rereads_back_off_and_the_hole_stays_tracked() {
        let suspect_after = Duration::from_secs(3600);
        let mut t = Tracker::new(0);
        t.observe(&[2], Duration::ZERO);
        let mut reads = 0u32;
        let mut now = Duration::ZERO;
        while now <= Duration::from_secs(2 * 3600) {
            let due = t.due_spans(now, suspect_after);
            if !due.is_empty() {
                assert_eq!(due, vec![(1, 1)]);
                reads += 1;
                t.mark_read(&due, now);
            }
            t.observe(&[], now);
            now += Duration::from_secs(1);
        }
        // 5 (< 5 s) + 28 (2 s) + 36 (15 s) + 50 (60 s) + 5 (15 min) = 124.
        assert!((100..=130).contains(&reads), "{reads} hole re-reads in 2 h");
        assert_eq!(t.holes().len(), 1);
        assert_eq!(t.holes()[&1].end, 1);
        assert_eq!(t.low_watermark(), 0);
        assert_eq!(t.suspect(now, suspect_after), vec![(1, 1)]);
        // A late commit is still applied whenever it comes.
        t.observe(&[1], now);
        assert!(t.holes().is_empty());
        assert_eq!(t.low_watermark(), 2);
    }

    #[test]
    fn reread_tiers_by_age() {
        let s = Duration::from_secs(3600);
        let iv = |secs| hole_reread_interval(Duration::from_secs(secs), s).as_secs();
        assert_eq!(
            [
                iv(0),
                iv(4),
                iv(5),
                iv(59),
                iv(60),
                iv(599),
                iv(600),
                iv(3599),
                iv(3600)
            ],
            [0, 0, 2, 2, 15, 15, 60, 60, 900]
        );
    }

    #[test]
    fn coverage_counts_only_read_holes_and_splits_keep_the_read_time() {
        let mut t = Tracker::new(0);
        assert_eq!(t.holes_read_since(), Some(Duration::MAX));
        t.observe(&[5], Duration::from_secs(1));
        // Created by a flush with no known tail read: never read yet.
        assert_eq!(t.holes_read_since(), None);
        t.mark_read(
            &t.due_spans(Duration::from_secs(2), Duration::MAX),
            Duration::from_secs(2),
        );
        assert_eq!(t.holes_read_since(), Some(Duration::from_secs(2)));
        // Filling the middle splits the hole; both pieces keep the read time.
        t.observe(&[2], Duration::from_secs(3));
        assert_eq!(t.holes().len(), 2);
        assert_eq!(t.holes_read_since(), Some(Duration::from_secs(2)));
        // A tail read that started at 4 s covered 6..=9.
        t.observe_read(&[9], Duration::from_secs(5), Duration::from_secs(4));
        assert_eq!(t.holes_read_since(), Some(Duration::from_secs(2)));
        assert_eq!(t.due_spans(Duration::from_secs(5), Duration::MAX).len(), 3);
    }

    /// The idle stream of the grouped probe must wake for the next hole re-read: `None` without
    /// holes, `ZERO` for an unread or due hole, else the time left of the age-based interval.
    #[test]
    fn next_hole_due_in_follows_the_reread_schedule() {
        let s = Duration::MAX;
        let mut t = Tracker::new(0);
        assert_eq!(t.next_hole_due_in(Duration::from_secs(1), s), None);
        t.observe(&[5], Duration::from_secs(10));
        // Never read: due now.
        assert_eq!(
            t.next_hole_due_in(Duration::from_secs(10), s),
            Some(Duration::ZERO)
        );
        t.mark_read(
            &t.due_spans(Duration::from_secs(10), s),
            Duration::from_secs(10),
        );
        // Younger than 5 s: re-read every step.
        assert_eq!(
            t.next_hole_due_in(Duration::from_secs(12), s),
            Some(Duration::ZERO)
        );
        // 5 s to 1 min old: every 2 s, read at 16 s, so due at 18 s.
        t.mark_read(
            &t.due_spans(Duration::from_secs(16), s),
            Duration::from_secs(16),
        );
        assert_eq!(
            t.next_hole_due_in(Duration::from_secs(17), s),
            Some(Duration::from_secs(1))
        );
        // The soonest of several holes wins; a due hole is `due_spans` of the same instant.
        let due_now = t.next_hole_due_in(Duration::from_secs(18), s) == Some(Duration::ZERO);
        assert_eq!(due_now, !t.due_spans(Duration::from_secs(18), s).is_empty());
    }

    #[test]
    fn touching_holes_are_compacted_without_losing_serials() {
        let mut holes = BTreeMap::new();
        for (start, end, secs) in [(1, 2, 7), (3, 3, 5), (4, 6, 9), (9, 9, 1)] {
            holes.insert(
                start,
                Hole {
                    first_seen: Duration::from_secs(secs),
                    end,
                },
            );
        }
        let mut t = Tracker::from_parts(9, holes).unwrap();
        assert_eq!(t.holes().len(), 2);
        assert_eq!(
            t.holes()[&1],
            Hole {
                first_seen: Duration::from_secs(5),
                end: 6
            }
        );
        // A restored hole ending at hw touches the next new hole.
        t.observe(&[12], Duration::from_secs(20));
        let spans: Vec<_> = t.holes().iter().map(|(s, h)| (*s, h.end)).collect();
        assert_eq!(spans, vec![(1, 6), (9, 11)]);
        assert_eq!(t.holes()[&9].first_seen, Duration::from_secs(1));
    }

    #[test]
    fn preserves_pairs() {
        assert_eq!(batch_ends(&[1, 2, 2, 3, 4, 4], 2).unwrap(), vec![3, 6]);
        assert!(batch_ends(&[2, 1], 1).is_err());
        assert!(batch_ends(&[], 0).is_err());
        assert!(batch_ends(&[], 1).unwrap().is_empty());
    }
    proptest! {
        #[test] fn reference_random_commits(commits in proptest::collection::vec(1u64..100,0..300)) {
            let mut t=Tracker::new(0); let mut seen=std::collections::BTreeSet::new();
            for (time,id) in commits.into_iter().enumerate() {
                seen.insert(id); t.observe(&[id],Duration::from_secs(time as u64));
                let hw=*seen.last().unwrap();
                let missing:Vec<_>=(1..=hw).filter(|x|!seen.contains(x)).collect();
                prop_assert_eq!(t.high_watermark(),hw);
                prop_assert_eq!(t.holes().iter().flat_map(|(start,h)| *start..=h.end).collect::<Vec<_>>(),missing.clone());
                prop_assert_eq!(t.low_watermark(),missing.first().map_or(hw,|x|x-1));
            }
        }
        /// Re-read scheduling and compaction never change the set of missing serials, and
        /// every hole is due again within 15 minutes.
        #[test] fn reread_schedule_never_loses_holes(commits in proptest::collection::vec((1u64..60, 0u64..40),0..200)) {
            let mut t=Tracker::new(0); let mut seen=std::collections::BTreeSet::new();
            let mut now=Duration::ZERO; let suspect=Duration::from_secs(600);
            for (id,dt) in commits {
                now+=Duration::from_secs(dt*7);
                let due=t.due_spans(now,suspect); t.mark_read(&due,now);
                seen.insert(id); if id%3==0 { t.observe(&[id],now); } else { t.observe_read(&[id],now,now); }
                let hw=*seen.last().unwrap();
                let missing:Vec<_>=(1..=hw).filter(|x|!seen.contains(x)).collect();
                prop_assert_eq!(t.holes().iter().flat_map(|(start,h)| *start..=h.end).collect::<Vec<_>>(),missing);
                let later=now+Duration::from_secs(15*60);
                prop_assert_eq!(t.due_spans(later,suspect).len(),t.holes().len());
            }
        }
        #[test] fn never_split_groups(mut ids in proptest::collection::vec(0u64..30,0..200),target in 1usize..50) {
            ids.sort_unstable(); let ends=batch_ends(&ids,target).unwrap();
            for end in &ends { prop_assert!(*end==ids.len() || ids[end-1]!=ids[*end]); }
            prop_assert_eq!(ends.last().copied().unwrap_or(0),ids.len());
        }
    }
}
