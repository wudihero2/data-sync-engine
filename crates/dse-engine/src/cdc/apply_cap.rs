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
//! Some ranges cannot be split by batch id:
//!
//! - the SwitchSource rewind window after its barrier is reached. The new epoch's `seq` is
//!   higher than anything the old epoch wrote, so applying the window in batch-id chunks would
//!   let an early chunk overwrite a key's current value with an older one from the window until
//!   a later chunk lands (a transient regression readers can see; see `crate::switch`);
//! - one entry larger than the row cap (a merged checkpoint entry, whose inner batch ids are
//!   not known any more, or one huge batch).
//!
//! These are applied as a **key bucket sweep** ([`Sweep`]): `buckets` statements over the same
//! batch range, statement `i` covering only unique keys whose hash falls in bucket `i`
//! (`ApplyRequest::key_bucket`). Each key sees the whole range in one statement, so it moves
//! from its old value straight to its final one, and a statement covers about
//! `rows / buckets` rows. `buckets = ceil(3 x rows / row cap)` ([`KEY_BUCKET_HEADROOM`]: a
//! bucket can take three times its average share and still fit the cap; one hot key's rows always
//! share one bucket, so the bound assumes no key holds more than a third of a cap of changes;
//! it is a hash-based bound, not a hard one, and `MEM_LIMIT_EXCEEDED` doubling is the backstop), at most
//! [`MAX_APPLY_KEY_BUCKETS`]; a `MEM_LIMIT_EXCEEDED` doubles it and restarts the sweep (a
//! re-applied key gets the same value). The rewind barrier is cleared only after the last
//! bucket commits. Every bucket reads the whole range from `log` again, so a sweep reads
//! `buckets x rows` log rows; the bound is on each statement's memory, not on the total scan.
//!
//! One apply is still unbounded: a backlog restored from a checkpoint written before this
//! list existed (its row count is unknown; one apply, as before; the next checkpoint carries
//! the list).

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
/// Key buckets per row cap: `buckets = ceil(HEADROOM x rows / row cap)`, so a bucket with
/// three times its average share of rows still fits the cap (rows clump per key, which makes
/// bucket sizes vary more than a plain hash of rows would).
pub const KEY_BUCKET_HEADROOM: u64 = 3;
/// Most key buckets of one sweep (a sweep reads its range this many times at most).
pub const MAX_APPLY_KEY_BUCKETS: u32 = 256;
/// Most unapplied-batch entries kept in memory before adjacent ones merge.
pub const MAX_TRACKED_APPLY_ENTRIES: usize = 65_536;
/// Most unapplied-batch entries saved in a checkpoint (about 10 KB of JSON, only while a
/// backlog exists).
pub const MAX_PERSISTED_APPLY_ENTRIES: usize = 256;

/// One apply range: `applied + 1 ..= to`, split into `buckets` key buckets (1: no split),
/// of which `next` is applied next.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Sweep {
    pub to: u64,
    pub buckets: u32,
    pub next: u32,
    /// The range is one entry (or the rewind window): halving can only add key buckets.
    pub single: bool,
}

impl Sweep {
    /// A plain range of several entries, applied in one statement.
    pub fn plain(to: u64) -> Self {
        Self {
            to,
            buckets: 1,
            next: 0,
            single: false,
        }
    }
}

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
    /// The key bucket sweep in progress, if any.
    sweep: Option<Sweep>,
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

    /// Rows per apply statement at the current halving level.
    pub fn row_cap(&self, max_rows: u64) -> u64 {
        (max_rows.max(1) >> self.level).max(1)
    }

    /// Logged rows in `applied + 1 ..= to`, `None` when part of it has no list (legacy).
    pub fn rows_through(&self, applied: u64, to: u64) -> Option<u64> {
        if self.legacy_through > applied {
            return None;
        }
        let covered = self.tracked.back().map_or(applied, |&(id, _)| id);
        if to > covered {
            return None;
        }
        Some(
            self.tracked
                .iter()
                .filter(|&&(id, _)| id > applied && id <= to)
                .map(|&(_, r)| r)
                .fold(0u64, u64::saturating_add),
        )
    }

    /// The key bucket sweep in progress.
    pub fn sweep(&self) -> Option<Sweep> {
        self.sweep
    }

    /// Start a key bucket sweep over `applied + 1 ..= to` with `ceil(rows / row_cap)` buckets
    /// (1 when the row count is unknown).
    pub fn start_sweep(&mut self, applied: u64, to: u64, row_cap: u64) -> Sweep {
        let buckets = self
            .rows_through(applied, to)
            .map_or(1, |rows| {
                rows.saturating_mul(KEY_BUCKET_HEADROOM)
                    .div_ceil(row_cap.max(1))
            })
            .clamp(1, u64::from(MAX_APPLY_KEY_BUCKETS)) as u32;
        let sw = Sweep {
            to,
            buckets,
            next: 0,
            single: true,
        };
        self.sweep = (buckets > 1).then_some(sw);
        sw
    }

    /// Bucket `sw.next` committed; `true` when the whole range is applied.
    pub fn bucket_done(&mut self, sw: Sweep) -> bool {
        if sw.next + 1 >= sw.buckets {
            self.sweep = None;
            return true;
        }
        self.sweep = Some(Sweep {
            next: sw.next + 1,
            ..sw
        });
        false
    }

    /// The end of the next apply after `applied`, at most `last`, whether it is a single
    /// entry (which only a key bucket sweep can split) and its logged rows (`None`: unknown).
    pub fn next_chunk(
        &mut self,
        applied: u64,
        last: u64,
        max_batches: u64,
        max_rows: u64,
    ) -> (u64, bool, Option<u64>) {
        while self.tracked.front().is_some_and(|&(id, _)| id <= applied) {
            self.tracked.pop_front();
        }
        if self.legacy_through > applied || self.tracked.front().is_none_or(|&(id, _)| id > last) {
            // No list for this part of the backlog: one apply, as before.
            return (last, true, None);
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
        (end, n == 1, Some(rows))
    }

    /// The apply through `to_batch` committed.
    pub fn applied(&mut self, to_batch: u64) {
        while self.tracked.front().is_some_and(|&(id, _)| id <= to_batch) {
            self.tracked.pop_front();
        }
        if self.sweep.is_some_and(|sw| sw.to <= to_batch) {
            self.sweep = None;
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

    /// The apply of `sw` hit Doris `MEM_LIMIT_EXCEEDED`. A range of several entries halves
    /// the caps; a single entry or a sweep doubles its key buckets and restarts. `false` when
    /// nothing smaller is left to try and the error must surface.
    pub fn shrink(&mut self, sw: Sweep) -> bool {
        self.clean_applies = 0;
        if sw.single || sw.buckets > 1 {
            if sw.buckets >= MAX_APPLY_KEY_BUCKETS {
                return false;
            }
            self.sweep = Some(Sweep {
                buckets: (sw.buckets * 2).min(MAX_APPLY_KEY_BUCKETS),
                next: 0,
                single: true,
                ..sw
            });
            return true;
        }
        if self.level >= APPLY_CAP_MAX_LEVEL {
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
        assert_eq!(
            b.next_chunk(1_000, 1_010, 4, 1_000_000),
            (1_004, false, Some(400))
        );
        assert_eq!(
            b.next_chunk(1_004, 1_010, 100, 250),
            (1_006, false, Some(200))
        );
        // A single batch larger than the row cap still goes alone.
        let mut big = ApplyBacklog::restored(0, 0, &[]);
        big.logged(5, 10_000);
        assert_eq!(big.next_chunk(0, 5, 4, 10), (5, true, Some(10_000)));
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
        let (to, _, _) = r.next_chunk(100, 1_000, 4, 1_000_000);
        assert!(to > 100 && to < 1_000);
        let mut legacy = ApplyBacklog::restored(100, 1_000, &[]);
        assert_eq!(
            legacy.next_chunk(100, 1_000, 4, 1_000_000),
            (1_000, true, None)
        );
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
        assert!(b.shrink(Sweep::plain(32)));
        assert_eq!(b.next_chunk(0, 64, 32, 1_000).0, 16);
        assert!(b.shrink(Sweep::plain(16)));
        assert_eq!(b.next_chunk(0, 64, 32, 1_000).0, 8);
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

    #[test]
    fn oversized_single_entry_and_rewind_split_into_key_buckets() {
        // A merged checkpoint entry of 10,000 rows with a 1,000-row cap: 30 buckets.
        let mut b = ApplyBacklog::restored(0, 50, &[(50, 10_000)]);
        let (to, single, rows) = b.next_chunk(0, 50, 32, 1_000);
        assert_eq!((to, single, rows), (50, true, Some(10_000)));
        let sw = b.start_sweep(0, to, b.row_cap(1_000));
        assert_eq!((sw.buckets, sw.next), (30, 0));
        assert!(!b.bucket_done(sw));
        let sw = b.sweep().unwrap();
        assert_eq!(sw.next, 1);
        // OOM: twice the buckets, from the start.
        assert!(b.shrink(sw));
        let sw = b.sweep().unwrap();
        assert_eq!((sw.buckets, sw.next), (60, 0));
        let mut sw = sw;
        for _ in 0..59 {
            assert!(!b.bucket_done(sw));
            sw = b.sweep().unwrap();
        }
        assert!(b.bucket_done(sw));
        assert!(b.sweep().is_none());
        // Bounded number of buckets; at the bound OOM surfaces.
        let mut huge = ApplyBacklog::restored(0, 9, &[(9, u64::MAX / 2)]);
        let sw = huge.start_sweep(0, 9, 1);
        assert_eq!(sw.buckets, MAX_APPLY_KEY_BUCKETS);
        assert!(!huge.shrink(sw));
        // Unknown row count (legacy): one statement.
        let mut legacy = ApplyBacklog::restored(0, 9, &[]);
        assert_eq!(legacy.start_sweep(0, 9, 1).buckets, 1);
    }
}
