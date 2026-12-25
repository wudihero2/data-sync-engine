//! Bounded `log -> raw` applies (design 2.5, review GA-L2).
//!
//! A step used to apply `applied_batch_id + 1 ..= last_batch_id` in one `INSERT .. SELECT`, so
//! after a restart or a long apply outage one statement could cover hours of log. Each apply
//! now covers at most `apply_max_batches` batches and `apply_max_rows` logged rows
//! ([`DEFAULT_APPLY_MAX_BATCHES`], [`DEFAULT_APPLY_MAX_ROWS`]; `docs/load-safety.md`, Doris
//! budget). A `MEM_LIMIT_EXCEEDED` from the apply halves both caps; they double again after
//! [`APPLY_CAP_GROW_AFTER`] clean applies. A step keeps applying chunks until the stream is
//! caught up (at most [`MAX_APPLY_CHUNKS_PER_STEP`] statements per step; the next step
//! continues).
//!
//! Batch ids are snowflake ids, not consecutive numbers, so the stream remembers the id and
//! row count of every batch it logged and has not applied yet, and saves that list in the
//! checkpoint (`apply_backlog`), so a restarted owner splits the backlog at real batch ids
//! with no query against `log`. The list is bounded by merging adjacent entries: at most
//! [`MAX_TRACKED_APPLY_ENTRIES`] in memory and [`MAX_PERSISTED_APPLY_ENTRIES`] in the
//! checkpoint. A merged entry is never split, so one apply covers at most
//! `max(cap, backlog / MAX_PERSISTED_APPLY_ENTRIES)` rows after a restart (500,000 rows per
//! statement up to a backlog of 128 million rows).
//!
//! Two applies are not capped:
//!
//! - the first apply after a SwitchSource rewind barrier clears: the whole rewind window must
//!   land in one statement or raw would show older values in between (see `crate::switch`);
//! - a backlog restored from a checkpoint written before this list existed (one apply, as
//!   before; the next checkpoint carries the list).

use std::collections::VecDeque;

/// Default batches per apply statement.
pub const DEFAULT_APPLY_MAX_BATCHES: u64 = 32;
/// Default logged rows per apply statement (10 log batches at the default AIMD ceiling).
pub const DEFAULT_APPLY_MAX_ROWS: u64 = 500_000;
/// Clean applies before a halved cap doubles again.
pub const APPLY_CAP_GROW_AFTER: u32 = 8;
/// Most halvings.
pub const APPLY_CAP_MAX_LEVEL: u32 = 20;
/// Most apply statements in one step.
pub const MAX_APPLY_CHUNKS_PER_STEP: usize = 16;
/// Most unapplied-batch entries kept in memory before adjacent ones merge.
pub const MAX_TRACKED_APPLY_ENTRIES: usize = 65_536;
/// Most unapplied-batch entries saved in a checkpoint (about 10 KB of JSON, only while a
/// backlog exists).
pub const MAX_PERSISTED_APPLY_ENTRIES: usize = 256;

/// Logged-but-unapplied batches and the current apply cap.
#[derive(Debug, Default)]
pub(crate) struct ApplyBacklog {
    /// `(batch_id, rows)` ascending; each entry covers the batches after the previous entry
    /// (or after `applied_batch_id`) up to `batch_id`.
    tracked: VecDeque<(u64, u64)>,
    /// A backlog up to here came from a checkpoint without a list.
    legacy_through: u64,
    /// Caps are `max >> level`.
    level: u32,
    clean_applies: u32,
}

/// Merge adjacent entries pairwise until at most `max` remain (row counts add up, the last
/// id of each merged pair is kept, so every batch stays covered).
fn compact(entries: &mut VecDeque<(u64, u64)>, max: usize) {
    while entries.len() > max.max(1) {
        let mut it = std::mem::take(entries).into_iter();
        while let Some((id1, r1)) = it.next() {
            match it.next() {
                Some((id2, r2)) => entries.push_back((id2, r1.saturating_add(r2))),
                None => entries.push_back((id1, r1)),
            }
        }
    }
}

impl ApplyBacklog {
    /// State of a stream that starts from a checkpoint.
    pub fn restored(applied: u64, last: u64, saved: &[(u64, u64)]) -> Self {
        let tracked: VecDeque<(u64, u64)> = saved
            .iter()
            .copied()
            .filter(|&(id, _)| id > applied && id <= last)
            .collect();
        let covered = tracked.back().map_or(applied, |&(id, _)| id);
        Self {
            tracked,
            legacy_through: if last > covered { last } else { 0 },
            ..Self::default()
        }
    }

    /// Remember a batch just written to `log`.
    pub fn logged(&mut self, batch_id: u64, rows: u64) {
        self.tracked.push_back((batch_id, rows));
        compact(&mut self.tracked, MAX_TRACKED_APPLY_ENTRIES);
    }

    /// The list to save in the checkpoint.
    pub fn persisted(&self, applied: u64) -> Vec<(u64, u64)> {
        let mut out: VecDeque<(u64, u64)> = self
            .tracked
            .iter()
            .copied()
            .filter(|&(id, _)| id > applied)
            .collect();
        compact(&mut out, MAX_PERSISTED_APPLY_ENTRIES);
        out.into()
    }

    pub fn level(&self) -> u32 {
        self.level
    }

    /// The end of the next apply after `applied`, at most `last`, and whether it is a single
    /// entry (which no halving can split).
    pub fn next_chunk(
        &mut self,
        applied: u64,
        last: u64,
        max_batches: u64,
        max_rows: u64,
    ) -> (u64, bool) {
        while self.tracked.front().is_some_and(|&(id, _)| id <= applied) {
            self.tracked.pop_front();
        }
        if self.legacy_through > applied || self.tracked.front().is_none_or(|&(id, _)| id > last) {
            // No list for this part of the backlog: one apply, as before.
            return (last, true);
        }
        let cap_batches = (max_batches.max(1) >> self.level).max(1);
        let cap_rows = (max_rows.max(1) >> self.level).max(1);
        let (mut end, mut rows, mut n) = (applied, 0u64, 0u64);
        for &(id, r) in &self.tracked {
            if id > last || n >= cap_batches || (n > 0 && rows.saturating_add(r) > cap_rows) {
                break;
            }
            n += 1;
            rows = rows.saturating_add(r);
            end = id;
        }
        (end, n == 1)
    }

    /// The apply through `to_batch` committed.
    pub fn applied(&mut self, to_batch: u64) {
        while self.tracked.front().is_some_and(|&(id, _)| id <= to_batch) {
            self.tracked.pop_front();
        }
        if self.legacy_through <= to_batch {
            self.legacy_through = 0;
        }
        if self.level > 0 {
            self.clean_applies += 1;
            if self.clean_applies >= APPLY_CAP_GROW_AFTER {
                self.level -= 1;
                self.clean_applies = 0;
            }
        }
    }

    /// The apply hit Doris `MEM_LIMIT_EXCEEDED`: halve the caps. `false` when the chunk was a
    /// single entry already (nothing smaller to try) and the error must surface.
    pub fn shrink(&mut self, single_entry: bool) -> bool {
        self.clean_applies = 0;
        if single_entry || self.level >= APPLY_CAP_MAX_LEVEL {
            return false;
        }
        self.level += 1;
        true
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn chunks_respect_batch_and_row_caps() {
        let mut b = ApplyBacklog::restored(0, 0, &[]);
        for i in 1..=10 {
            b.logged(1_000 + i, 100);
        }
        assert_eq!(b.next_chunk(1_000, 1_010, 4, 1_000_000), (1_004, false));
        assert_eq!(b.next_chunk(1_004, 1_010, 100, 250), (1_006, false));
        // A single batch larger than the row cap still goes alone.
        let mut big = ApplyBacklog::restored(0, 0, &[]);
        big.logged(5, 10_000);
        assert_eq!(big.next_chunk(0, 5, 4, 10), (5, true));
    }

    #[test]
    fn compaction_keeps_rows_and_the_last_id() {
        let mut e: VecDeque<(u64, u64)> = (1..=9).map(|i| (i, 10)).collect();
        compact(&mut e, 4);
        assert!(e.len() <= 4, "{e:?}");
        assert_eq!(e.back().unwrap().0, 9);
        assert_eq!(e.iter().map(|x| x.1).sum::<u64>(), 90);
        assert!(e.iter().zip(e.iter().skip(1)).all(|(a, b)| a.0 < b.0));
    }

    #[test]
    fn checkpoint_list_round_trips_and_legacy_backlog_applies_whole() {
        let mut b = ApplyBacklog::restored(0, 0, &[]);
        for i in 1..=1_000u64 {
            b.logged(i, 7);
        }
        let saved = b.persisted(100);
        assert!(saved.len() <= MAX_PERSISTED_APPLY_ENTRIES);
        assert_eq!(saved.last().unwrap().0, 1_000);
        assert!(saved.first().unwrap().0 > 100);
        let mut r = ApplyBacklog::restored(100, 1_000, &saved);
        let (to, _) = r.next_chunk(100, 1_000, 4, 1_000_000);
        assert!(to > 100 && to < 1_000);
        let mut legacy = ApplyBacklog::restored(100, 1_000, &[]);
        assert_eq!(legacy.next_chunk(100, 1_000, 4, 1_000_000), (1_000, true));
        legacy.applied(1_000);
        assert_eq!(legacy.legacy_through, 0);
    }

    #[test]
    fn oom_halves_and_clean_applies_grow_back() {
        let mut b = ApplyBacklog::restored(0, 0, &[]);
        for i in 1..=64 {
            b.logged(i, 1);
        }
        assert_eq!(b.next_chunk(0, 64, 32, 1_000).0, 32);
        assert!(b.shrink(false));
        assert_eq!(b.next_chunk(0, 64, 32, 1_000).0, 16);
        assert!(b.shrink(false));
        assert_eq!(b.next_chunk(0, 64, 32, 1_000).0, 8);
        assert!(!b.shrink(true), "one entry cannot shrink");
        for k in 0..APPLY_CAP_GROW_AFTER {
            b.applied(u64::from(k) + 1);
        }
        assert_eq!(b.level(), 1);
    }

    #[test]
    fn tracking_is_bounded() {
        let mut b = ApplyBacklog::restored(0, 0, &[]);
        for i in 1..=(MAX_TRACKED_APPLY_ENTRIES as u64 + 10) {
            b.logged(i, 1);
        }
        assert!(b.tracked.len() <= MAX_TRACKED_APPLY_ENTRIES);
        assert_eq!(
            b.tracked.iter().map(|x| x.1).sum::<u64>(),
            MAX_TRACKED_APPLY_ENTRIES as u64 + 10
        );
    }
}
