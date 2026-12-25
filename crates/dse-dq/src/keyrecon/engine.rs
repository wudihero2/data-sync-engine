//! The key reconcile run (see the module docs of [`super`]).

use super::{
    DeleteStamp, FANOUT, GUARD_MIN_CANDIDATES, GuardTrip, KeyRange, KeyRawSide, KeyReconCursor,
    KeyReconLimits, KeyReconReport, KeyReconSpec, KeySourceSide, KeyVal, LEAF_KEYS, MAX_DEPTH,
    MAX_LEAVES, MAX_RANGES_PER_LEVEL, MISSING_SAMPLE, MissingRange, RangeFp, RawKey,
    SOFT_DELETE_BATCH, UnresolvedRange,
};
use dse_core::{Error, Result};
use dse_engine::WriteGate;
use std::collections::{BTreeMap, HashSet};

/// Keys re-confirmed in Oracle per lookup round (the largest bind bucket); each round is
/// written right after its lookup under the same write-gate permit.
const CONFIRM_ROUND: usize = 256;

/// Cut values for `range` padded to `FANOUT - 1` by repeating the last one (empty: no split).
fn padded_bounds(range: &KeyRange, mut b: Vec<KeyVal>) -> Vec<KeyVal> {
    b.retain(|v| range.lo.as_ref().is_none_or(|lo| v > lo) && range.contains(v));
    b.sort();
    b.dedup();
    b.truncate(FANOUT - 1);
    if let Some(last) = b.last().cloned() {
        b.resize(FANOUT - 1, last);
    }
    b
}

fn expect_len(side: &str, fps: Vec<RangeFp>, n: usize) -> Result<Vec<RangeFp>> {
    if fps.len() != n {
        return Err(Error::Backend(format!(
            "{side} key fingerprint returned {} sub-ranges, expected {n}",
            fps.len()
        )));
    }
    Ok(fps)
}

/// Mass-delete guard: `Some(reason)` when `candidates` is too many for a slice of
/// `slice_keys` live keys.
pub fn guard_reason(candidates: u64, slice_keys: u64, limits: &KeyReconLimits) -> Option<String> {
    if candidates > limits.mass_delete_max {
        return Some(format!(
            "{candidates} delete candidates exceed mass_delete_max {}",
            limits.mass_delete_max
        ));
    }
    if candidates > GUARD_MIN_CANDIDATES
        && candidates as f64 > limits.mass_delete_fraction * slice_keys as f64
    {
        return Some(format!(
            "{candidates} delete candidates exceed {:.2}% of the slice's {slice_keys} keys",
            limits.mass_delete_fraction * 100.0
        ));
    }
    None
}

/// The guard after the leaf diffs. Trips on:
///
/// * the exact candidates against the slice ([`guard_reason`]);
/// * when the drill-down budget left `unresolved_raw` raw keys undiffed: the candidate rate of
///   the `leaf_raw_keys` fully diffed keys applied to them (a wrong source with equal counts
///   per range makes every fetched key a candidate while most of the slice stays unresolved);
/// * raw and Oracle disagreeing in both directions in the fetched leaves (candidates and
///   Oracle-only keys each above the floor and the fraction of the leaf keys): a wrong source.
pub fn guard_trip(
    candidates: u64,
    leaf_raw_keys: u64,
    leaf_missing: u64,
    unresolved_raw: u64,
    slice_keys: u64,
    limits: &KeyReconLimits,
) -> Option<GuardTrip> {
    if let Some(reason) = guard_reason(candidates, slice_keys, limits) {
        return Some(GuardTrip {
            candidates,
            slice_keys,
            reason,
        });
    }
    if candidates > 0 && unresolved_raw > 0 && leaf_raw_keys > 0 {
        let projected = candidates.saturating_add(
            (u128::from(candidates) * u128::from(unresolved_raw))
                .div_ceil(u128::from(leaf_raw_keys))
                .min(u128::from(u64::MAX)) as u64,
        );
        if let Some(reason) = guard_reason(projected, slice_keys, limits) {
            return Some(GuardTrip {
                candidates: projected,
                slice_keys,
                reason: format!(
                    "{reason} (projected: {candidates} of {leaf_raw_keys} fetched leaf keys are \
                     candidates and {unresolved_raw} keys stayed unresolved; nothing deleted)"
                ),
            });
        }
    }
    let floor =
        (limits.mass_delete_fraction * leaf_raw_keys as f64).max(GUARD_MIN_CANDIDATES as f64);
    if candidates as f64 > floor && leaf_missing as f64 > floor {
        return Some(GuardTrip {
            candidates,
            slice_keys,
            reason: format!(
                "raw and Oracle disagree in both directions in the fetched leaves ({candidates} \
                 raw-only and {leaf_missing} Oracle-only of {leaf_raw_keys} keys): wrong source?"
            ),
        });
    }
    None
}

/// Run one key reconcile slice: compare, drill down, re-confirm, soft-delete.
///
/// Returns the report and the cursor to persist (advanced by one slice unless the guard
/// tripped; a [`KeyReconLimits::preview`] returns `cursor` unchanged). Writes go through
/// `gate` with shared permits owned by `stamp.worker`.
pub async fn run_key_reconcile(
    spec: &KeyReconSpec,
    source: &dyn KeySourceSide,
    raw: &dyn KeyRawSide,
    gate: &WriteGate,
    stamp: &DeleteStamp,
    limits: &KeyReconLimits,
    cursor: &KeyReconCursor,
) -> Result<(KeyReconReport, KeyReconCursor)> {
    if limits.preview && !limits.dry_run {
        return Err(Error::InvalidInput(
            "a key reconcile preview is a dry run".into(),
        ));
    }
    let (rep, next) = run_slice(spec, source, raw, gate, stamp, limits, cursor).await?;
    Ok((rep, if limits.preview { cursor.clone() } else { next }))
}

async fn run_slice(
    spec: &KeyReconSpec,
    source: &dyn KeySourceSide,
    raw: &dyn KeyRawSide,
    gate: &WriteGate,
    stamp: &DeleteStamp,
    limits: &KeyReconLimits,
    cursor: &KeyReconCursor,
) -> Result<(KeyReconReport, KeyReconCursor)> {
    limits.validate()?;
    let mut rep = KeyReconReport {
        table: spec.table_name.clone(),
        dry_run: limits.dry_run,
        ..Default::default()
    };

    // 1. Rolling slice: boundaries once per cycle.
    let mut cursor = cursor.clone();
    if cursor.needs_new_cycle(spec, limits.slices) {
        let total = raw.live_count().await?;
        rep.doris_statements += 1;
        let bounds = if limits.slices > 1 && total > 0 {
            let cuts = raw
                .boundaries(&KeyRange::ALL, limits.slices as usize, Some(total))
                .await?;
            rep.doris_statements += cuts.statements;
            let mut b = cuts.values;
            b.sort();
            b.dedup();
            b.truncate(limits.slices as usize - 1);
            b
        } else {
            Vec::new()
        };
        cursor = KeyReconCursor {
            cycle: cursor.cycle + 1,
            slices: bounds.len() as u32 + 1,
            boundaries: bounds,
            next_slice: 0,
            kinds: spec.kinds.clone(),
            configured_slices: limits.slices,
            live_rows: total,
        };
    }
    let slice_idx = cursor.next_slice;
    let slice = cursor.slice_range(slice_idx);
    rep.cycle = cursor.cycle;
    rep.slice = slice_idx;
    rep.slices = cursor.slices;
    rep.slice_range = slice.clone();

    // 2-3. Level-by-level fingerprints.
    let slice_est = cursor.live_rows / u64::from(cursor.slices.max(1));
    let mut level: Vec<(KeyRange, Option<u64>)> = vec![(slice, Some(slice_est))];
    let mut leaves: Vec<(KeyRange, RangeFp, RangeFp)> = Vec::new();
    let mut est_extra_top = 0u64;
    for depth in 0..MAX_DEPTH {
        if level.is_empty() {
            break;
        }
        rep.depth_reached = depth + 1;
        let mut next = Vec::new();
        for (i, (range, est)) in level.into_iter().enumerate() {
            if i >= MAX_RANGES_PER_LEVEL {
                rep.unresolved.push(UnresolvedRange {
                    range,
                    oracle_keys: 0,
                    raw_keys: est.unwrap_or(0),
                    reason: format!(
                        "more than {MAX_RANGES_PER_LEVEL} differing ranges at level {depth}"
                    ),
                });
                continue;
            }
            let cuts = raw.boundaries(&range, FANOUT, est).await?;
            rep.doris_statements += cuts.statements;
            let bounds = padded_bounds(&range, cuts.values);
            let subs = range.split(&bounds);
            rep.oracle_statements += 1;
            let ofp = expect_len(
                "oracle",
                source.fingerprints(&range, &bounds).await?,
                subs.len(),
            )?;
            rep.oracle_rows += ofp.iter().filter(|f| f.count > 0).count() as u64;
            rep.doris_statements += 1;
            let rfp = expect_len(
                "doris",
                raw.fingerprints(&range, &bounds).await?,
                subs.len(),
            )?;
            if depth == 0 {
                rep.slice_keys = rfp.iter().map(|f| f.count).sum();
            }
            for ((sub, o), r) in subs.into_iter().zip(ofp).zip(rfp) {
                if o == r {
                    rep.keys_checked += r.count;
                    if r.count > 0 {
                        rep.ranges_matched += 1;
                    }
                    continue;
                }
                rep.ranges_differing += 1;
                if depth == 0 {
                    est_extra_top += r.count.saturating_sub(o.count);
                }
                if r.count == 0 {
                    // Nothing live in raw here: all of Oracle's keys are missing, none deletable.
                    rep.missing_in_raw += o.count;
                    rep.repull_ranges.push(MissingRange {
                        range: sub,
                        oracle_keys: o.count,
                        missing: o.count,
                    });
                } else if o.count.max(r.count) <= LEAF_KEYS as u64 {
                    leaves.push((sub, o, r));
                } else if bounds.is_empty() {
                    rep.unresolved.push(UnresolvedRange {
                        range: sub,
                        oracle_keys: o.count,
                        raw_keys: r.count,
                        reason: format!(
                            "one leading key value holds more than {LEAF_KEYS} keys; cannot split further"
                        ),
                    });
                } else {
                    next.push((sub, Some(r.count)));
                }
            }
        }
        if depth == 0
            && let Some(reason) = guard_reason(est_extra_top, rep.slice_keys, limits)
        {
            rep.guard = Some(GuardTrip {
                candidates: est_extra_top,
                slice_keys: rep.slice_keys,
                reason: format!("{reason} (estimated from the slice fingerprints)"),
            });
            return Ok((rep, cursor));
        }
        level = next;
    }
    for (range, est) in level {
        rep.unresolved.push(UnresolvedRange {
            range,
            oracle_keys: 0,
            raw_keys: est.unwrap_or(0),
            reason: format!("drill-down depth {MAX_DEPTH} reached"),
        });
    }

    // 4. Leaf diffs.
    let mut candidates: Vec<RawKey> = Vec::new();
    // Raw keys and Oracle-only keys of the leaves that were fully diffed (the sample the
    // guard extrapolates from when the drill-down budget left ranges unresolved).
    let mut leaf_raw_keys = 0u64;
    let mut leaf_missing = 0u64;
    for (i, (range, o, r)) in leaves.into_iter().enumerate() {
        if i >= MAX_LEAVES {
            rep.unresolved.push(UnresolvedRange {
                range,
                oracle_keys: o.count,
                raw_keys: r.count,
                reason: format!("more than {MAX_LEAVES} leaf ranges"),
            });
            continue;
        }
        rep.oracle_statements += 1;
        let okeys = source.keys(&range, LEAF_KEYS).await?;
        rep.oracle_rows += okeys.len() as u64;
        rep.doris_statements += 1;
        let rkeys = raw.keys(&range, LEAF_KEYS).await?;
        if okeys.len() > LEAF_KEYS || rkeys.len() > LEAF_KEYS {
            rep.unresolved.push(UnresolvedRange {
                range,
                oracle_keys: okeys.len() as u64,
                raw_keys: rkeys.len() as u64,
                reason: format!("more than {LEAF_KEYS} keys at the fetch"),
            });
            continue;
        }
        let oset: HashSet<&super::Key> = okeys.iter().collect();
        let rset: HashSet<&super::Key> = rkeys.iter().map(|k| &k.key).collect();
        let mut missing = 0u64;
        for k in &okeys {
            if !rset.contains(k) {
                missing += 1;
                if rep.missing_sample.len() < MISSING_SAMPLE {
                    rep.missing_sample.push(k.clone());
                }
            }
        }
        leaf_raw_keys += rkeys.len() as u64;
        leaf_missing += missing;
        let mut matched = 0u64;
        for rk in &rkeys {
            if oset.contains(&rk.key) {
                matched += 1;
            } else {
                candidates.push(rk.clone());
            }
        }
        rep.keys_checked += matched;
        if missing > 0 {
            rep.missing_in_raw += missing;
            rep.repull_ranges.push(MissingRange {
                range,
                oracle_keys: okeys.len() as u64,
                missing,
            });
        }
    }
    // One row per key: a duplicate live key in raw cannot happen (unique key model).
    let mut by_key: BTreeMap<super::Key, RawKey> = BTreeMap::new();
    for c in candidates {
        by_key.entry(c.key.clone()).or_insert(c);
    }
    let candidates: Vec<RawKey> = by_key.into_values().collect();
    rep.candidates = candidates.len() as u64;

    // 5. Guard: the exact candidates, and when ranges stayed unresolved, the candidate rate of
    //    the fetched leaves applied to them, and the wrong-source signal.
    let unresolved_raw: u64 = rep.unresolved.iter().map(|u| u.raw_keys).sum();
    if let Some(trip) = guard_trip(
        rep.candidates,
        leaf_raw_keys,
        leaf_missing,
        unresolved_raw,
        rep.slice_keys,
        limits,
    ) {
        rep.guard = Some(trip);
        return Ok((rep, cursor));
    }

    // 6. Fresh confirmation, then soft deletes, under one shared permit per round.
    if !limits.dry_run {
        for round in candidates.chunks(CONFIRM_ROUND) {
            let permit = gate.acquire_shared(&spec.table_name, &stamp.worker).await?;
            let res = confirm_and_delete(source, raw, round, stamp, &permit, &mut rep).await;
            let _ = permit.release().await;
            res?;
        }
    }

    cursor.next_slice = slice_idx + 1;
    rep.cycle_complete = cursor.next_slice >= cursor.slices;
    Ok((rep, cursor))
}

async fn confirm_and_delete(
    source: &dyn KeySourceSide,
    raw: &dyn KeyRawSide,
    round: &[RawKey],
    stamp: &DeleteStamp,
    permit: &dse_engine::SharedWritePermit,
    rep: &mut KeyReconReport,
) -> Result<()> {
    let keys: Vec<super::Key> = round.iter().map(|r| r.key.clone()).collect();
    rep.oracle_statements += 1;
    let present = source.existing(&keys).await?;
    rep.oracle_rows += present.len() as u64;
    let confirmed: Vec<RawKey> = round
        .iter()
        .filter(|r| !present.contains(&r.key))
        .cloned()
        .collect();
    rep.reappeared += (round.len() - confirmed.len()) as u64;
    for batch in confirmed.chunks(SOFT_DELETE_BATCH) {
        rep.doris_statements += 1;
        let n = raw.soft_delete(batch, stamp, permit.guard()).await?;
        let n = n.min(batch.len() as u64);
        rep.deleted += n;
        rep.skipped_changed += batch.len() as u64 - n;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn guard_trips_on_the_cap_and_on_the_fraction_above_the_floor() {
        let l = KeyReconLimits {
            mass_delete_fraction: 0.05,
            mass_delete_max: 1_000,
            ..Default::default()
        };
        assert!(guard_reason(1_001, 1_000_000, &l).is_some(), "absolute cap");
        assert!(guard_reason(1_000, 1_000_000, &l).is_none());
        // 5 % of 10,000 is 500.
        assert!(guard_reason(501, 10_000, &l).is_some(), "fraction");
        assert!(guard_reason(500, 10_000, &l).is_none());
        // A small table: 60 of 100 rows deleted stays below the floor of 100 candidates.
        assert!(guard_reason(60, 100, &l).is_none());
        assert!(guard_reason(GUARD_MIN_CANDIDATES + 1, 200, &l).is_some());
    }

    #[test]
    fn truncated_runs_project_the_leaf_rate_and_spot_a_wrong_source() {
        let l = KeyReconLimits::default();
        // rv-delrep #1: every fetched leaf key is a candidate, most of the slice unresolved.
        let t = guard_trip(2_344, 2_344, 2_344, 597_000, 600_000, &l).expect("projected");
        assert!(t.candidates > l.mass_delete_max, "{t:?}");
        // Scattered deletes: 16 of 2,336 fetched keys, the projection stays under the cap.
        assert!(guard_trip(16, 2_336, 0, 597_000, 600_000, &l).is_none());
        // Nothing unresolved: only the exact guard applies.
        assert!(guard_trip(2_344, 2_344, 0, 0, 600_000, &l).is_none());
        // Wrong source without truncation: both directions above the floor.
        let t = guard_trip(500, 1_000, 480, 0, 100_000, &l).expect("both directions");
        assert!(t.reason.contains("wrong source"), "{t:?}");
        // A local purge (raw-only keys only) is not the wrong-source signal.
        assert!(guard_trip(500, 1_000, 0, 0, 100_000, &l).is_none());
    }

    #[test]
    fn bounds_are_padded_inside_the_range() {
        let int = KeyVal::Int;
        let r = KeyRange::new(Some(int(10)), Some(int(100)));
        let b = padded_bounds(
            &r,
            vec![int(50), int(5), int(10), int(20), int(200), int(20)],
        );
        assert_eq!(b.len(), FANOUT - 1);
        assert_eq!(&b[..3], &[int(20), int(50), int(50)]);
        assert!(
            padded_bounds(&r, vec![int(10)]).is_empty(),
            "lo is not a cut"
        );
    }
}
