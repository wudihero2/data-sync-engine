//! Process-wide stage timings. Relaxed atomics keep observation off the critical path.
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Instant;
const BOUNDS: [f64; 8] = [0.001, 0.01, 0.1, 0.5, 1.0, 5.0, 30.0, 60.0];
const NAMES: [&str; 9] = [
    "oracle_permit_wait",
    "oracle_read",
    "doris_gate_wait",
    "stream_load",
    "commit_2pc",
    "wait_visible",
    "apply_sql",
    "checkpoint_write",
    "control_read",
];
struct Histogram {
    buckets: [AtomicU64; 9],
    micros: AtomicU64,
}
static HISTOGRAMS: [Histogram; 9] = [const {
    Histogram {
        buckets: [const { AtomicU64::new(0) }; 9],
        micros: AtomicU64::new(0),
    }
}; 9];
/// Stable stage labels shared by adapters and the worker exporter.
#[derive(Clone, Copy)]
pub enum Stage {
    OraclePermitWait,
    OracleRead,
    DorisGateWait,
    StreamLoad,
    Commit2pc,
    WaitVisible,
    ApplySql,
    CheckpointWrite,
    ControlRead,
}
/// A scope timer records successes, errors and cancelled operations alike.
pub struct Timer {
    stage: usize,
    start: Instant,
}
impl Timer {
    pub fn start(stage: Stage) -> Self {
        Self {
            stage: stage as usize,
            start: Instant::now(),
        }
    }
}
impl Drop for Timer {
    fn drop(&mut self) {
        let elapsed = self.start.elapsed();
        let h = &HISTOGRAMS[self.stage];
        let bucket = BOUNDS
            .iter()
            .position(|b| elapsed.as_secs_f64() <= *b)
            .unwrap_or(8);
        h.buckets[bucket].fetch_add(1, Ordering::Relaxed);
        h.micros.fetch_add(
            elapsed.as_micros().min(u64::MAX as u128) as u64,
            Ordering::Relaxed,
        );
    }
}
/// Prometheus snapshot; concurrent observations may straddle the snapshot.
pub fn render_prometheus() -> String {
    let mut out = String::from("# TYPE dse_stage_seconds histogram\n");
    for (name, h) in NAMES.iter().zip(HISTOGRAMS.iter()) {
        let mut count = 0;
        for (i, bucket) in h.buckets.iter().enumerate() {
            count += bucket.load(Ordering::Relaxed);
            let bound = BOUNDS
                .get(i)
                .map_or_else(|| "+Inf".to_string(), |b| b.to_string());
            out.push_str(&format!(
                "dse_stage_seconds_bucket{{stage=\"{name}\",le=\"{bound}\"}} {count}\n"
            ));
        }
        out.push_str(&format!("dse_stage_seconds_count{{stage=\"{name}\"}} {count}\ndse_stage_seconds_sum{{stage=\"{name}\"}} {}\n", h.micros.load(Ordering::Relaxed) as f64 / 1e6));
    }
    out.push_str(&crate::ops_metrics::render_prometheus());
    out
}
