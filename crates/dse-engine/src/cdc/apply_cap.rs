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

use crate::traits::{ApplyReceipt, ApplyRequest, RawApplier, is_oom_error};
use dse_core::Result;
use std::collections::VecDeque;
use std::future::Future;

/// Key buckets for a one-off apply of `rows` log rows under `row_cap` (1 when it fits or the
/// count is unknown).
pub fn buckets_for(rows: Option<u64>, row_cap: u64) -> u32 {
    match rows {
        Some(r) if r > row_cap.max(1) => {
            r.saturating_mul(KEY_BUCKET_HEADROOM)
                .div_ceil(row_cap.max(1))
                .clamp(1, u64::from(MAX_APPLY_KEY_BUCKETS)) as u32
        }
        _ => 1,
    }
}

/// Apply `req`'s whole range with no statement above `row_cap` log rows: one statement when
/// it fits (or the applier cannot count), else a key bucket sweep (see the module docs). A
/// `MEM_LIMIT_EXCEEDED` doubles the buckets and restarts the sweep (re-applied keys get the
/// same value). `before_each` runs before every statement (lease renewal, write guard check).
/// For one-off applies over an arbitrary range: restore replay and operator `doris_log`
/// Replay. Returns the rows applied by the last complete pass.
pub async fn apply_range_capped<F, Fut>(
    applier: &dyn RawApplier,
    req: &ApplyRequest,
    row_cap: u64,
    mut before_each: F,
) -> Result<ApplyReceipt>
where
    F: FnMut() -> Fut,
    Fut: Future<Output = Result<()>>,
{
    let mut whole = req.clone();
    whole.key_bucket = None;
    let mut buckets = buckets_for(applier.count_log_rows(&whole).await?, row_cap);
    loop {
        match sweep_once(applier, &whole, buckets, &mut before_each).await {
            Ok(rows) => return Ok(ApplyReceipt { rows_applied: rows }),
            Err(e) if is_oom_error(&e) && buckets < MAX_APPLY_KEY_BUCKETS => {
                buckets = (buckets * 2).min(MAX_APPLY_KEY_BUCKETS);
                tracing::warn!(
                    table = %req.table,
                    buckets,
                    "apply hit Doris memory limit; retrying with more key buckets"
                );
            }
            Err(e) => return Err(e),
        }
    }
}

/// One pass of [`apply_range_capped`] over `buckets` key buckets (whole range when 1).
async fn sweep_once<F, Fut>(
    applier: &dyn RawApplier,
    whole: &ApplyRequest,
    buckets: u32,
    before_each: &mut F,
) -> Result<u64>
where
    F: FnMut() -> Fut,
    Fut: Future<Output = Result<()>>,
{
    let mut rows = 0u64;
    for bucket in 0..buckets {
        before_each().await?;
        let mut r = whole.clone();
        r.key_bucket = (buckets > 1).then_some((bucket, buckets));
        rows = rows.saturating_add(applier.apply_log_to_raw(&r).await?.rows_applied);
    }
    Ok(rows)
}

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
                if rows <= row_cap {
                    // Fits one statement whatever the key skew (review rv-dload #4).
                    1
                } else {
                    rows.saturating_mul(KEY_BUCKET_HEADROOM)
                        .div_ceil(row_cap.max(1))
                }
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

    /// Counts `rows` log rows spread evenly over key buckets; fails a statement reading more
    /// than `oom_above` rows with `MEM_LIMIT_EXCEEDED`; records every apply request.
    struct Counted {
        rows: Option<u64>,
        oom_above: u64,
        seen: std::sync::Mutex<Vec<Option<(u32, u32)>>>,
    }

    impl Counted {
        fn rows_of(&self, req: &ApplyRequest) -> u64 {
            let rows = self.rows.unwrap_or(0);
            match req.key_bucket {
                None => rows,
                Some((_, n)) => rows.div_ceil(u64::from(n)),
            }
        }
    }

    #[async_trait::async_trait]
    impl RawApplier for Counted {
        async fn apply_log_to_raw(&self, req: &ApplyRequest) -> Result<ApplyReceipt> {
            self.seen.lock().unwrap().push(req.key_bucket);
            let rows = self.rows_of(req);
            if rows > self.oom_above {
                return Err(dse_core::Error::Backend(format!(
                    "{}: {rows} rows",
                    crate::traits::OOM_ERROR_TAG
                )));
            }
            Ok(ApplyReceipt { rows_applied: rows })
        }

        async fn count_log_rows(&self, req: &ApplyRequest) -> Result<Option<u64>> {
            Ok(self.rows.map(|_| self.rows_of(req)))
        }
    }

    fn whole_range() -> ApplyRequest {
        ApplyRequest {
            table: "T".into(),
            target: crate::traits::RawTarget::Live,
            batch_id_from: 1,
            batch_id_to: 9,
            epoch_filter: None,
            min_serial_exclusive: None,
            job_id: 1,
            key_bucket: None,
        }
    }

    async fn run(a: &Counted, cap: u64) -> (Result<ApplyReceipt>, Vec<Option<(u32, u32)>>, u32) {
        let checks = std::sync::atomic::AtomicU32::new(0);
        let r = apply_range_capped(a, &whole_range(), cap, || async {
            checks.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            Ok(())
        })
        .await;
        let seen = a.seen.lock().unwrap().clone();
        (r, seen, checks.into_inner())
    }

    fn counted(rows: Option<u64>, oom_above: u64) -> Counted {
        Counted {
            rows,
            oom_above,
            seen: std::sync::Mutex::new(Vec::new()),
        }
    }

    #[tokio::test]
    async fn range_within_the_cap_is_one_statement() {
        let a = counted(Some(1_000), u64::MAX);
        let (r, seen, checks) = run(&a, 1_000).await;
        assert_eq!(r.unwrap().rows_applied, 1_000);
        assert_eq!(seen, vec![None]);
        assert_eq!(checks, 1);
        // An applier that cannot count keeps the single statement.
        let a = counted(None, u64::MAX);
        assert_eq!(run(&a, 1).await.1, vec![None]);
    }

    #[tokio::test]
    async fn long_range_is_split_into_key_buckets_under_the_cap() {
        // rv-dload: restore replay and operator doris_log Replay applied the whole range in
        // one statement. 10k rows under a 1k cap -> ceil(3 * 10k / 1k) = 30 buckets.
        let a = counted(Some(10_000), 1_000);
        let (r, seen, checks) = run(&a, 1_000).await;
        assert!(r.is_ok());
        assert_eq!(seen.len(), 30);
        assert_eq!(checks, 30, "the guard runs before every statement");
        for (i, kb) in seen.iter().enumerate() {
            assert_eq!(*kb, Some((i as u32, 30)));
            assert!(
                a.rows_of(&ApplyRequest {
                    key_bucket: *kb,
                    ..whole_range()
                }) <= 1_000
            );
        }
        // Bounded: never more than MAX_APPLY_KEY_BUCKETS statements per pass.
        assert_eq!(buckets_for(Some(u64::MAX), 1), MAX_APPLY_KEY_BUCKETS);
    }

    #[tokio::test]
    async fn oom_doubles_the_buckets_and_restarts() {
        // 6k rows under a 5k cap: 4 buckets of 1.5k fail the 1.3k limit, 8 of 750 succeed.
        let a = counted(Some(6_000), 1_300);
        let r = apply_range_capped(&a, &whole_range(), 5_000, || async { Ok(()) }).await;
        assert!(r.is_ok());
        let seen = a.seen.lock().unwrap().clone();
        assert_eq!(seen[0], Some((0, 4)));
        assert_eq!(seen[1], Some((0, 8)));
        assert_eq!(seen.len(), 1 + 8);
        // A statement still over the limit at MAX_APPLY_KEY_BUCKETS gives up with the error.
        let a = counted(Some(u64::MAX / 4), 1);
        let r = apply_range_capped(&a, &whole_range(), 1, || async { Ok(()) }).await;
        assert!(crate::traits::is_oom_error(&r.unwrap_err()));
    }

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
        // A range within the cap is never split, even above a third of it.
        let mut fits = ApplyBacklog::restored(0, 9, &[(9, 1_000)]);
        assert_eq!(fits.start_sweep(0, 9, 1_000).buckets, 1);
        assert_eq!(fits.start_sweep(0, 9, 999).buckets, 4);
        // Unknown row count (legacy): one statement.
        let mut legacy = ApplyBacklog::restored(0, 9, &[]);
        assert_eq!(legacy.start_sweep(0, 9, 1).buckets, 1);
    }
}
