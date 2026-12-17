//! Apply observations only after the complete batch is durably written.
use crate::{Error, Result};
use std::{collections::BTreeMap, time::Duration};
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Hole {
    pub first_seen: Duration,
}
pub struct Tracker {
    hw: u64,
    holes: BTreeMap<u64, Hole>,
}
impl Tracker {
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
    pub fn suspect(&self, now: Duration, age: Duration) -> Vec<u64> {
        self.holes
            .iter()
            .filter(|(_, h)| now.saturating_sub(h.first_seen) >= age)
            .map(|(id, _)| *id)
            .collect()
    }
    pub fn observe(&mut self, ids: &[u64], now: Duration) {
        let maximum = ids.iter().copied().max().unwrap_or(self.hw).max(self.hw);
        if maximum > self.hw {
            for id in self.hw + 1..=maximum {
                self.holes.insert(id, Hole { first_seen: now });
            }
        }
        for id in ids {
            self.holes.remove(id);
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
    fn late_and_permanent_gaps() {
        let mut t = Tracker::new(0);
        t.observe(&[3], Duration::ZERO);
        assert_eq!(t.low_watermark(), 0);
        assert_eq!(
            t.suspect(Duration::from_secs(10), Duration::from_secs(10)),
            vec![1, 2]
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
                prop_assert_eq!(t.holes().keys().copied().collect::<Vec<_>>(),missing.clone());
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
