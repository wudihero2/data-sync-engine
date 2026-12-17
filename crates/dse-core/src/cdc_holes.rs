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
        if range_limit == 0 {
            return Err(Error::InvalidInput("range limit must be positive".into()));
        }
        let count: u128 = self
            .holes
            .iter()
            .map(|(s, h)| u128::from(h.end) - u128::from(*s) + 1)
            .sum();
        if count <= in_limit as u128 {
            return Ok(QueryPlan::In(
                self.holes.iter().flat_map(|(s, h)| *s..=h.end).collect(),
            ));
        }
        let mut ranges: Vec<(u64, u64)> = Vec::new();
        for (start, hole) in &self.holes {
            if ranges.len() < range_limit {
                ranges.push((*start, hole.end));
            } else {
                ranges.last_mut().unwrap().1 = hole.end;
            }
        }
        Ok(QueryPlan::Between(ranges))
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
        Ok(Self { hw, holes })
    }
    /// The initial watermark is a known completed prefix; serial zero is reserved.
    pub fn new(hw: u64) -> Self {
        Self {
            hw,
            holes: BTreeMap::new(),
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
    pub fn observe(&mut self, ids: &[u64], now: Duration) {
        let maximum = ids.iter().copied().max().unwrap_or(self.hw).max(self.hw);
        if maximum > self.hw {
            self.holes.insert(
                self.hw + 1,
                Hole {
                    first_seen: now,
                    end: maximum,
                },
            );
        }
        for id in ids {
            if let Some((&start, hole)) = self.holes.range(..=id).next_back() {
                let hole = hole.clone();
                if *id <= hole.end {
                    self.holes.remove(&start);
                    if start < *id {
                        self.holes.insert(
                            start,
                            Hole {
                                end: id - 1,
                                ..hole.clone()
                            },
                        );
                    }
                    if *id < hole.end {
                        self.holes.insert(id + 1, hole);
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
        #[test] fn never_split_groups(mut ids in proptest::collection::vec(0u64..30,0..200),target in 1usize..50) {
            ids.sort_unstable(); let ends=batch_ends(&ids,target).unwrap();
            for end in &ends { prop_assert!(*end==ids.len() || ids[end-1]!=ids[*end]); }
            prop_assert_eq!(ends.last().copied().unwrap_or(0),ids.len());
        }
    }
}
