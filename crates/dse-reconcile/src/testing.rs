//! In-memory [`KeySide`] for tests: a list of keys, duplicates allowed.

use crate::{BucketDigest, Key, KeySide, Probe, SerialRange, key_checksum};
use async_trait::async_trait;
use dse_core::Result;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicU32, Ordering};

#[derive(Debug, Default)]
pub struct MemSide {
    keys: BTreeSet<Key>,
    queries: AtomicU32,
}

impl MemSide {
    /// Duplicates are kept out by the set, which is what `DISTINCT` does on the real sides.
    pub fn new(keys: impl IntoIterator<Item = Key>) -> Self {
        Self {
            keys: keys.into_iter().collect(),
            queries: AtomicU32::new(0),
        }
    }

    pub fn keys_in(&self, r: SerialRange) -> impl Iterator<Item = &Key> {
        self.keys
            .range(
                Key {
                    serial: r.start,
                    op: '\0',
                }..,
            )
            .take_while(move |k| k.serial < r.end)
    }

    pub fn queries(&self) -> u32 {
        self.queries.load(Ordering::Relaxed)
    }
}

#[async_trait]
impl KeySide for MemSide {
    async fn digests(&self, probes: &[Probe]) -> Result<Vec<BucketDigest>> {
        self.queries.fetch_add(1, Ordering::Relaxed);
        let mut out = Vec::new();
        for (i, p) in probes.iter().enumerate() {
            let mut m: BTreeMap<u64, (u64, u64)> = BTreeMap::new();
            for k in self.keys_in(p.range) {
                let e = m.entry((k.serial - p.range.start) / p.width).or_default();
                e.0 += 1;
                e.1 += key_checksum(*k);
            }
            out.extend(
                m.into_iter()
                    .map(|(bucket, (count, checksum))| BucketDigest {
                        probe: i,
                        bucket,
                        count,
                        checksum,
                    }),
            );
        }
        Ok(out)
    }

    async fn keys(&self, ranges: &[SerialRange]) -> Result<Vec<Key>> {
        self.queries.fetch_add(1, Ordering::Relaxed);
        Ok(ranges
            .iter()
            .flat_map(|r| self.keys_in(*r).copied())
            .collect())
    }

    async fn keys_limited(
        &self,
        ranges: &[SerialRange],
        max_keys: Option<usize>,
    ) -> Result<(Vec<Key>, bool)> {
        let Some(limit) = max_keys else {
            return Ok((self.keys(ranges).await?, false));
        };
        self.queries.fetch_add(1, Ordering::Relaxed);
        let mut seen = BTreeSet::new();
        let mut truncated = false;
        'outer: for r in ranges {
            for k in self.keys_in(*r) {
                seen.insert(*k);
                if seen.len() > limit {
                    truncated = true;
                    break 'outer;
                }
            }
        }
        Ok((seen.into_iter().take(limit).collect(), truncated))
    }
}
