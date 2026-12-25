//! Bucket comparison and recursive narrowing.

use crate::{
    BucketDigest, Key, KeySide, Probe, RangeCount, ReconcileReport, ReconcileRequest, SerialRange,
    merge_ranges,
};
use dse_core::Result;
use std::collections::{BTreeMap, BTreeSet};

/// Serials the CDC reader has not had yet: above the applied high watermark or in an open hole.
struct Pending {
    spans: Vec<SerialRange>,
}

#[derive(Debug, PartialEq, Eq)]
enum Cover {
    Outside,
    Inside,
    Partial,
}

impl Pending {
    fn new(hw: u64, holes: &[(u64, u64)]) -> Self {
        let mut spans: Vec<SerialRange> = holes
            .iter()
            .map(|(s, e)| SerialRange::new(*s, e.saturating_add(1)))
            .collect();
        spans.push(SerialRange::new(hw.saturating_add(1), u64::MAX));
        Self {
            spans: merge_ranges(spans),
        }
    }

    fn key(&self, serial: u64) -> bool {
        let i = self.spans.partition_point(|s| s.end <= serial);
        self.spans.get(i).is_some_and(|s| s.contains(serial))
    }

    fn cover(&self, r: SerialRange) -> Cover {
        let covered: u64 = self
            .spans
            .iter()
            .map(|s| s.end.min(r.end).saturating_sub(s.start.max(r.start)))
            .sum();
        if covered == 0 {
            Cover::Outside
        } else if covered >= r.len() {
            Cover::Inside
        } else {
            Cover::Partial
        }
    }

    fn lowest(&self) -> u64 {
        self.spans.first().map_or(u64::MAX, |s| s.start)
    }
}

/// A bucket whose two sides differ: (distinct count, checksum) for Oracle and the log.
#[derive(Debug, Clone, Copy)]
struct Diff {
    range: SerialRange,
    oracle: (u64, u64),
    log: (u64, u64),
}

impl Diff {
    fn counts(&self) -> RangeCount {
        RangeCount {
            range: self.range,
            oracle_keys: self.oracle.0,
            log_keys: self.log.0,
        }
    }
}

enum Batch {
    Leaves(Vec<Diff>),
    Narrow(Vec<Diff>),
}

impl Batch {
    fn first_start(&self) -> u64 {
        match self {
            Batch::Leaves(d) | Batch::Narrow(d) => d.first().map_or(0, |d| d.range.start),
        }
    }
    fn into_diffs(self) -> Vec<Diff> {
        match self {
            Batch::Leaves(d) | Batch::Narrow(d) => d,
        }
    }
}

struct Run<'a> {
    oracle: &'a dyn KeySide,
    log: &'a dyn KeySide,
    req: &'a ReconcileRequest,
    pending: Pending,
    rep: ReconcileReport,
}

/// Compare `req.range` of the Oracle CDC table with the Doris log.
pub async fn reconcile(
    oracle: &dyn KeySide,
    log: &dyn KeySide,
    req: &ReconcileRequest,
) -> Result<ReconcileReport> {
    req.validate()?;
    let SerialRange {
        start: from,
        end: to,
    } = req.range;
    let start = req.purge_bound.map_or(from, |pb| pb.clamp(from, to));
    let compared = SerialRange::new(start, to);
    let mut run = Run {
        oracle,
        log,
        req,
        pending: Pending::new(req.applied_high_watermark, &req.open_holes),
        rep: ReconcileReport {
            requested: req.range,
            compared,
            skipped_purged: (start > from).then_some(SerialRange::new(from, start)),
            bucket_size: req.bucket_size,
            ..ReconcileReport::default()
        },
    };
    if !compared.is_empty() {
        let top = Probe {
            range: compared,
            width: req.bucket_size,
        };
        // Safe point: before the first digest round (read-only).
        dse_core::check_cancelled("reconcile before its first round")?;
        let diffs = run.digest(&[top]).await?;
        run.rep.buckets = top.buckets();
        run.rep.matched_buckets = top.buckets() - diffs.len() as u64;
        run.rep.matched = complement(compared, diffs.iter().map(|d| d.range));
        let mut work = diffs;
        while !work.is_empty() {
            // Safe point: between rounds (read-only; nothing is saved before the end).
            dse_core::check_cancelled("reconcile between rounds")?;
            work = run.round(work).await?;
        }
    }
    Ok(run.finish())
}

impl Run<'_> {
    fn remaining(&self) -> u32 {
        self.req
            .limits
            .max_queries
            .saturating_sub(self.rep.oracle_queries + self.rep.log_queries)
    }

    fn digest_cost(&self, probe_count: usize) -> (u32, u32) {
        if probe_count == 0 {
            return (0, 0);
        }
        let o = u32::try_from(probe_count.div_ceil(self.oracle.max_probes_per_sql().max(1)))
            .unwrap_or(u32::MAX);
        let l = u32::try_from(probe_count.div_ceil(self.log.max_probes_per_sql().max(1)))
            .unwrap_or(u32::MAX);
        (o, l)
    }

    fn key_cost(&self, range_count: usize) -> (u32, u32) {
        if range_count == 0 {
            return (0, 0);
        }
        let o = u32::try_from(range_count.div_ceil(self.oracle.max_ranges_per_sql().max(1)))
            .unwrap_or(u32::MAX);
        let l = u32::try_from(range_count.div_ceil(self.log.max_ranges_per_sql().max(1)))
            .unwrap_or(u32::MAX);
        (o, l)
    }

    async fn digest(&mut self, probes: &[Probe]) -> Result<Vec<Diff>> {
        let (o, l) = tokio::join!(self.oracle.digests(probes), self.log.digests(probes));
        let (o_cost, l_cost) = self.digest_cost(probes.len());
        self.rep.oracle_queries += o_cost;
        self.rep.log_queries += l_cost;
        let index = |v: Vec<BucketDigest>| -> BTreeMap<(usize, u64), (u64, u64)> {
            let mut m = BTreeMap::new();
            for d in v {
                let e: &mut (u64, u64) = m.entry((d.probe, d.bucket)).or_default();
                e.0 += d.count;
                e.1 = e.1.wrapping_add(d.checksum);
            }
            m
        };
        let (o, l) = (index(o?), index(l?));
        let keys: BTreeSet<(usize, u64)> = o.keys().chain(l.keys()).copied().collect();
        let mut out = Vec::new();
        for k in keys {
            let (ov, lv) = (
                o.get(&k).copied().unwrap_or_default(),
                l.get(&k).copied().unwrap_or_default(),
            );
            if ov != lv {
                let Some(p) = probes.get(k.0) else { continue };
                out.push(Diff {
                    range: p.bucket_range(k.1),
                    oracle: ov,
                    log: lv,
                });
            }
        }
        out.sort_by_key(|d| d.range.start);
        Ok(out)
    }

    /// Settle what can be settled from counts, then run one query pair per batch.
    async fn round(&mut self, work: Vec<Diff>) -> Result<Vec<Diff>> {
        let lim = self.req.limits;
        let mut leaves = Vec::new();
        let mut narrow = Vec::new();
        for d in work {
            if d.oracle.0 == 0 {
                self.rep.extra_ranges.push(d.counts());
                continue;
            }
            if d.log.0 == 0 {
                match self.pending.cover(d.range) {
                    Cover::Outside => {
                        self.rep.missing_ranges.push(d.counts());
                        continue;
                    }
                    Cover::Inside => {
                        self.rep.pending_ranges.push(d.counts());
                        continue;
                    }
                    Cover::Partial => {}
                }
            }
            if d.range.len() <= lim.leaf_width {
                leaves.push(d);
            } else {
                narrow.push(d);
            }
        }
        let max_ranges = self
            .oracle
            .max_ranges_per_sql()
            .min(self.log.max_ranges_per_sql())
            .max(1);
        let max_probes = lim
            .max_probes_per_query
            .min(self.oracle.max_probes_per_sql())
            .min(self.log.max_probes_per_sql())
            .max(1);
        let mut batches = Vec::new();
        let mut cur: Vec<Diff> = Vec::new();
        let mut width = 0;
        for d in leaves {
            if !cur.is_empty()
                && (width + d.range.len() > lim.max_leaf_width_per_query || cur.len() >= max_ranges)
            {
                batches.push(Batch::Leaves(std::mem::take(&mut cur)));
                width = 0;
            }
            width += d.range.len();
            cur.push(d);
        }
        if !cur.is_empty() {
            batches.push(Batch::Leaves(cur));
        }
        for chunk in narrow.chunks(max_probes) {
            batches.push(Batch::Narrow(chunk.to_vec()));
        }
        // Lowest ranges first so the reconciled point moves as far as the budget allows.
        batches.sort_by_key(Batch::first_start);

        let mut next = Vec::new();
        for b in batches {
            let (o_cost, l_cost) = match &b {
                Batch::Leaves(ds) => self.key_cost(ds.len()),
                Batch::Narrow(ds) => self.digest_cost(ds.len()),
            };
            if self.remaining() < o_cost.saturating_add(l_cost) {
                self.rep.budget_exhausted = true;
                self.rep
                    .unresolved
                    .extend(b.into_diffs().iter().map(Diff::counts));
                continue;
            }
            match b {
                Batch::Leaves(ds) => self.leaves(&ds).await?,
                Batch::Narrow(ds) => {
                    let probes: Vec<Probe> = ds
                        .iter()
                        .map(|d| Probe {
                            range: d.range,
                            width: d.range.len().div_ceil(lim.fanout).max(1),
                        })
                        .collect();
                    next.extend(self.digest(&probes).await?);
                }
            }
        }
        Ok(next)
    }

    async fn leaves(&mut self, ds: &[Diff]) -> Result<()> {
        let ranges: Vec<SerialRange> = ds.iter().map(|d| d.range).collect();
        let (o, l) = tokio::join!(self.oracle.keys(&ranges), self.log.keys(&ranges));
        let (o_cost, l_cost) = self.key_cost(ranges.len());
        self.rep.oracle_queries += o_cost;
        self.rep.log_queries += l_cost;
        let inside = |k: &Key| ranges.iter().any(|r| r.contains(k.serial));
        let o: BTreeSet<Key> = o?.into_iter().filter(inside).collect();
        let l: BTreeSet<Key> = l?.into_iter().filter(inside).collect();
        for k in o.difference(&l) {
            if self.pending.key(k.serial) {
                self.rep.pending_keys.push(*k);
            } else {
                self.rep.missing_keys.push(*k);
            }
        }
        self.rep.extra_keys.extend(l.difference(&o));
        Ok(())
    }

    fn finish(mut self) -> ReconcileReport {
        let rep = &mut self.rep;
        rep.missing_keys.sort();
        rep.pending_keys.sort();
        rep.extra_keys.sort();
        for v in [
            &mut rep.missing_ranges,
            &mut rep.pending_ranges,
            &mut rep.extra_ranges,
            &mut rep.unresolved,
        ] {
            v.sort_by_key(|r| r.range);
        }
        rep.repull = merge_ranges(
            rep.missing_keys
                .iter()
                .map(|k| SerialRange::new(k.serial, k.serial + 1))
                .chain(rep.missing_ranges.iter().map(|r| r.range))
                .chain(rep.unresolved.iter().map(|r| r.range))
                .collect(),
        );
        let blockers = [
            rep.compared.end,
            self.pending.lowest(),
            rep.missing_keys.first().map_or(u64::MAX, |k| k.serial),
            rep.pending_keys.first().map_or(u64::MAX, |k| k.serial),
            first_start(&rep.missing_ranges),
            first_start(&rep.pending_ranges),
            first_start(&rep.unresolved),
        ];
        let low = blockers.into_iter().min().unwrap_or(rep.compared.end);
        rep.reconciled_through = low.max(rep.compared.start);
        self.rep
    }
}

fn first_start(v: &[RangeCount]) -> u64 {
    v.iter().map(|r| r.range.start).min().unwrap_or(u64::MAX)
}

/// `whole` minus `holes`, merged.
fn complement(whole: SerialRange, holes: impl Iterator<Item = SerialRange>) -> Vec<SerialRange> {
    let mut out = Vec::new();
    let mut at = whole.start;
    for h in merge_ranges(holes.collect()) {
        if h.start > at {
            out.push(SerialRange::new(at, h.start));
        }
        at = at.max(h.end);
    }
    if at < whole.end {
        out.push(SerialRange::new(at, whole.end));
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pending_cover() {
        let p = Pending::new(100, &[(10, 19), (40, 40)]);
        assert!(p.key(10) && p.key(19) && p.key(40) && p.key(101));
        assert!(!p.key(9) && !p.key(20) && !p.key(100));
        assert_eq!(p.cover(SerialRange::new(10, 20)), Cover::Inside);
        assert_eq!(p.cover(SerialRange::new(0, 10)), Cover::Outside);
        assert_eq!(p.cover(SerialRange::new(15, 25)), Cover::Partial);
        assert_eq!(p.cover(SerialRange::new(101, 500)), Cover::Inside);
        assert_eq!(p.cover(SerialRange::new(90, 110)), Cover::Partial);
        assert_eq!(p.lowest(), 10);
    }

    #[test]
    fn complement_of_holes() {
        let c = complement(
            SerialRange::new(0, 100),
            [SerialRange::new(10, 20), SerialRange::new(90, 100)].into_iter(),
        );
        assert_eq!(c, vec![SerialRange::new(0, 10), SerialRange::new(20, 90)]);
    }
}
