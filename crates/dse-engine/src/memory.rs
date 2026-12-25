//! Engine memory pressure (design 2.5, review GA-L3): when this process uses more than
//! [`DEFAULT_MEMORY_HIGH_WATER`] of its memory limit, CDC streams halve their AIMD batch size
//! before the next log write, the same way they do on a Doris `MEM_LIMIT_EXCEEDED`.
//!
//! Only cheap, portable sources are read:
//!
//! - resident set size: `VmRSS` in `/proc/self/status` (Linux; kB units, so no page-size guess);
//! - limit: cgroup v2 `/sys/fs/cgroup/memory.max`, else cgroup v1
//!   `/sys/fs/cgroup/memory/memory.limit_in_bytes` (a Kubernetes container limit lands in one
//!   of the two). An unlimited cgroup (`max`, or the v1 "no limit" sentinel) means no limit.
//!
//! On other platforms, or without a limit, [`system_memory_probe`] returns `None` and nothing
//! changes. A probe reads the two small files at most once per [`PROBE_MIN_INTERVAL`] and
//! answers from its cache in between, so a step costs no file I/O most of the time.

use std::fmt::Debug;
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};

/// Fraction of the memory limit above which a stream halves its batch size.
pub const DEFAULT_MEMORY_HIGH_WATER: f64 = 0.80;

/// Minimum time between two reads of `/proc` and the cgroup files.
pub const PROBE_MIN_INTERVAL: Duration = Duration::from_secs(1);

/// cgroup v1 reports "no limit" as a huge page-aligned number; anything above this is no limit.
const CGROUP_V1_UNLIMITED: u64 = 1 << 60;

/// Where the engine reads its own memory use.
pub trait MemoryProbe: Send + Sync + Debug {
    /// Used fraction of the memory limit (`rss / limit`), or `None` when unknown.
    fn used_fraction(&self) -> Option<f64>;

    /// Whether use is above the high-water mark (`false` when unknown).
    fn over_high_water(&self) -> bool {
        self.used_fraction()
            .is_some_and(|f| f >= DEFAULT_MEMORY_HIGH_WATER)
    }
}

/// `VmRSS` of `/proc/self/status` text, in bytes.
pub fn parse_vm_rss(status: &str) -> Option<u64> {
    let line = status.lines().find(|l| l.starts_with("VmRSS:"))?;
    let mut parts = line["VmRSS:".len()..].split_whitespace();
    let value: u64 = parts.next()?.parse().ok()?;
    match parts.next() {
        Some(unit) if unit.eq_ignore_ascii_case("kb") => value.checked_mul(1024),
        _ => None,
    }
}

/// A cgroup memory limit file (`memory.max` or `memory.limit_in_bytes`), in bytes.
pub fn parse_cgroup_limit(text: &str) -> Option<u64> {
    let t = text.trim();
    if t == "max" {
        return None;
    }
    let v: u64 = t.parse().ok()?;
    (v > 0 && v < CGROUP_V1_UNLIMITED).then_some(v)
}

/// Linux `/proc` + cgroup probe with a short cache.
#[derive(Debug)]
pub struct ProcMemoryProbe {
    limit_bytes: u64,
    cache: Mutex<Option<(Instant, Option<f64>)>>,
}

impl ProcMemoryProbe {
    /// The probe for this process, or `None` when the platform has no `/proc/self/status` or
    /// no memory limit is set.
    pub fn detect() -> Option<Self> {
        let limit = [
            "/sys/fs/cgroup/memory.max",
            "/sys/fs/cgroup/memory/memory.limit_in_bytes",
        ]
        .iter()
        .find_map(|p| {
            std::fs::read_to_string(p)
                .ok()
                .and_then(|t| parse_cgroup_limit(&t))
        })?;
        read_rss()?;
        Some(Self::with_limit(limit))
    }

    pub fn with_limit(limit_bytes: u64) -> Self {
        Self {
            limit_bytes: limit_bytes.max(1),
            cache: Mutex::new(None),
        }
    }
}

fn read_rss() -> Option<u64> {
    parse_vm_rss(&std::fs::read_to_string("/proc/self/status").ok()?)
}

impl MemoryProbe for ProcMemoryProbe {
    fn used_fraction(&self) -> Option<f64> {
        let mut cache = self.cache.lock().ok()?;
        if let Some((at, v)) = *cache
            && at.elapsed() < PROBE_MIN_INTERVAL
        {
            return v;
        }
        let v = read_rss().map(|rss| rss as f64 / self.limit_bytes as f64);
        *cache = Some((Instant::now(), v));
        v
    }
}

/// The process-wide probe (detected once), `None` where it is not available.
pub fn system_memory_probe() -> Option<Arc<dyn MemoryProbe>> {
    static PROBE: OnceLock<Option<Arc<dyn MemoryProbe>>> = OnceLock::new();
    PROBE
        .get_or_init(|| ProcMemoryProbe::detect().map(|p| Arc::new(p) as Arc<dyn MemoryProbe>))
        .clone()
}

/// A probe that reports a value set by the test.
#[derive(Debug, Default)]
pub struct FixedMemoryProbe(Mutex<Option<f64>>);

impl FixedMemoryProbe {
    pub fn set(&self, fraction: Option<f64>) {
        *self.0.lock().unwrap() = fraction;
    }
}

impl MemoryProbe for FixedMemoryProbe {
    fn used_fraction(&self) -> Option<f64> {
        *self.0.lock().unwrap()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_proc_status_and_cgroup_limits() {
        let status = "Name:\tdse-worker\nVmPeak:\t  900 kB\nVmRSS:\t  2048 kB\nThreads:\t8\n";
        assert_eq!(parse_vm_rss(status), Some(2048 * 1024));
        assert_eq!(parse_vm_rss("VmRSS:\t12\n"), None, "unit required");
        assert_eq!(parse_vm_rss("Name: x\n"), None);
        assert_eq!(parse_cgroup_limit("max\n"), None);
        assert_eq!(parse_cgroup_limit("1073741824\n"), Some(1 << 30));
        assert_eq!(
            parse_cgroup_limit("9223372036854771712\n"),
            None,
            "v1 no limit"
        );
        assert_eq!(parse_cgroup_limit("garbage"), None);
    }

    #[test]
    fn high_water_needs_a_reading() {
        let p = FixedMemoryProbe::default();
        assert!(!p.over_high_water());
        p.set(Some(0.5));
        assert!(!p.over_high_water());
        p.set(Some(0.85));
        assert!(p.over_high_water());
    }

    #[test]
    fn system_probe_is_absent_without_proc_or_limit() {
        // On macOS (no /proc) there is never a probe; on Linux it exists only with a limit.
        if !std::path::Path::new("/proc/self/status").exists() {
            assert!(system_memory_probe().is_none());
        }
    }
}
