//! Per-source grouped change probe for idle CDC streams.
//!
//! An idle stream used to poll its own queue table (`MAX(SERIAL_ID)` or the time probe) every
//! few seconds, so N idle tables cost N statements per tick. Now an idle stream registers
//! where it stands ([`ProbePosition`]) and sleeps; one task per source asks Oracle for the
//! newest value of every registered table in grouped `UNION ALL` statements (at most
//! [`MAX_PROBE_GROUP`] tables per statement, serial and time tables in separate statements) and
//! wakes only the streams whose table moved past their position.
//!
//! Nothing here can stall a table:
//! - a stream sleeps at most [`MAX_IDLE_INTERVAL`] (and never past a due hole re-read, buffered
//!   flush or time-capture sweep, see `CdcStreamJob::idle_wake_delay`) and then steps on its own,
//!   so a missed wake costs one interval;
//! - a failed probe wakes every stream of that group (they poll individually, as before);
//! - a table missing from the answer counts as changed;
//! - the stream compares against its own position, so a change that lands between its last step
//!   and its registration is still seen by the next tick.

use dse_engine::{EngineSource, MAX_PROBE_GROUP, ProbePosition, ProbeRequest};
use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::Notify;

/// Time between grouped probes of one source.
pub const PROBE_TICK: Duration = Duration::from_secs(5);

/// The longest an idle stream sleeps before it polls on its own (the safety net).
pub const MAX_IDLE_INTERVAL: Duration = Duration::from_secs(30);

struct Entry {
    id: u64,
    position: ProbePosition,
    wake: Arc<Notify>,
}

struct SourceProbe {
    source: Mutex<Arc<dyn EngineSource>>,
    entries: Mutex<BTreeMap<String, Entry>>,
    running: AtomicBool,
}

/// Grouped probes of every source of one pipeline context.
#[derive(Clone, Default)]
pub struct ProbeCoordinator {
    sources: Arc<Mutex<HashMap<String, Arc<SourceProbe>>>>,
    next_id: Arc<AtomicU64>,
}

/// An idle stream's registration; dropping it removes the stream from the probe.
pub struct Registration {
    probe: Arc<SourceProbe>,
    table: String,
    id: u64,
}

impl Drop for Registration {
    fn drop(&mut self) {
        if let Ok(mut g) = self.probe.entries.lock()
            && g.get(&self.table).is_some_and(|e| e.id == self.id)
        {
            g.remove(&self.table);
        }
    }
}

impl ProbeCoordinator {
    /// Register `table` of `source` at `position`; `wake` is notified when the source holds
    /// something newer. The probe task of the source starts with its first registration.
    pub fn register(
        &self,
        source: &Arc<dyn EngineSource>,
        table: &str,
        position: ProbePosition,
        wake: Arc<Notify>,
    ) -> Registration {
        let probe = {
            let mut g = self.sources.lock().unwrap_or_else(|e| e.into_inner());
            Arc::clone(
                g.entry(source.source_name().to_string())
                    .or_insert_with(|| {
                        Arc::new(SourceProbe {
                            source: Mutex::new(Arc::clone(source)),
                            entries: Mutex::default(),
                            running: AtomicBool::new(false),
                        })
                    }),
            )
        };
        *probe.source.lock().unwrap_or_else(|e| e.into_inner()) = Arc::clone(source);
        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        probe
            .entries
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(table.to_string(), Entry { id, position, wake });
        if !probe.running.swap(true, Ordering::AcqRel) {
            // The shared probe serves many tables: its sessions report ACTION 'cdc_probe'.
            let label = dse_source_oracle::current_session_label().with_action("cdc_probe");
            tokio::spawn(dse_source_oracle::with_session_label(
                label,
                run_ticks(Arc::clone(&probe)),
            ));
        }
        Registration {
            probe,
            table: table.to_string(),
            id,
        }
    }

    /// Number of streams currently waiting on `source` (diagnostics and tests).
    pub fn registered(&self, source: &str) -> usize {
        self.sources
            .lock()
            .ok()
            .and_then(|g| g.get(source).cloned())
            .and_then(|p| p.entries.lock().ok().map(|e| e.len()))
            .unwrap_or(0)
    }
}

async fn run_ticks(probe: Arc<SourceProbe>) {
    loop {
        tokio::time::sleep(PROBE_TICK).await;
        let snapshot: Vec<(String, ProbePosition, Arc<Notify>)> = {
            let g = probe.entries.lock().unwrap_or_else(|e| e.into_inner());
            if g.is_empty() {
                // `running` is cleared under the entries lock: a registration that inserts
                // after this check sees it cleared and starts a new task.
                probe.running.store(false, Ordering::Release);
                return;
            }
            g.iter()
                .map(|(t, e)| (t.clone(), e.position, Arc::clone(&e.wake)))
                .collect()
        };
        let source = Arc::clone(&probe.source.lock().unwrap_or_else(|e| e.into_inner()));
        probe_once(source.as_ref(), &snapshot).await;
    }
}

/// One grouped probe of `entries`: serial and time tables separately, at most
/// [`MAX_PROBE_GROUP`] per statement. Wakes the streams that are behind (or whose group
/// failed).
pub(crate) async fn probe_once(
    source: &dyn EngineSource,
    entries: &[(String, ProbePosition, Arc<Notify>)],
) {
    for time_mode in [false, true] {
        let group: Vec<_> = entries
            .iter()
            .filter(|(_, p, _)| matches!(p, ProbePosition::Time { .. }) == time_mode)
            .collect();
        for chunk in group.chunks(MAX_PROBE_GROUP) {
            let reqs: Vec<ProbeRequest> = chunk
                .iter()
                .map(|(t, _, _)| ProbeRequest {
                    table: t.clone(),
                    time_mode,
                })
                .collect();
            match source.probe_changes(&reqs).await {
                Ok(max) => {
                    for (table, position, wake) in chunk {
                        let behind = max.get(table).is_none_or(|m| position.is_behind(*m));
                        if behind {
                            wake.notify_one();
                        }
                    }
                }
                Err(e) => {
                    tracing::warn!(
                        source = source.source_name(),
                        tables = chunk.len(),
                        error = %e,
                        "grouped change probe failed; waking its streams to poll on their own"
                    );
                    for (_, _, wake) in chunk {
                        wake.notify_one();
                    }
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use async_trait::async_trait;
    use dse_core::{Error, Result, Split};
    use dse_engine::ProbeMax;
    use std::sync::atomic::AtomicUsize;

    /// Source answering grouped probes from fixed maxima, counting statements per call shape.
    struct Stub {
        maxima: BTreeMap<String, ProbeMax>,
        fail: bool,
        shapes: Mutex<Vec<(bool, usize)>>,
        calls: AtomicUsize,
    }

    #[async_trait]
    impl EngineSource for Stub {
        fn source_name(&self) -> &str {
            "STUB"
        }
        fn open_reader(&self) -> Box<dyn dse_core::traits::Source> {
            unimplemented!()
        }
        async fn max_serial_id(&self, _: &str) -> Result<Option<u64>> {
            unimplemented!()
        }
        async fn binary_search_serial_by_time(&self, _: &str, _: i64) -> Result<Option<u64>> {
            unimplemented!()
        }
        async fn max_watermark(&self, _: &str) -> Result<Option<i64>> {
            unimplemented!()
        }
        async fn plan_snapshot_splits(&self, _: u64, _: &str, _: usize) -> Result<Vec<Split>> {
            unimplemented!()
        }
        async fn reconcile_cdc_distinct_count(&self, _: &str, _: u64, _: u64) -> Result<u64> {
            unimplemented!()
        }
        fn current_time_ms(&self) -> i64 {
            0
        }
        fn supports_grouped_probe(&self) -> bool {
            true
        }
        async fn probe_changes(
            &self,
            tables: &[ProbeRequest],
        ) -> Result<BTreeMap<String, ProbeMax>> {
            self.calls.fetch_add(1, Ordering::Relaxed);
            self.shapes
                .lock()
                .unwrap()
                .push((tables[0].time_mode, tables.len()));
            if self.fail {
                return Err(Error::Backend("probe down".into()));
            }
            Ok(tables
                .iter()
                .filter_map(|t| self.maxima.get(&t.table).map(|m| (t.table.clone(), *m)))
                .collect())
        }
    }

    fn stub(fail: bool) -> Stub {
        Stub {
            maxima: BTreeMap::new(),
            fail,
            shapes: Mutex::default(),
            calls: AtomicUsize::new(0),
        }
    }

    fn entries(serial: usize, time: usize) -> Vec<(String, ProbePosition, Arc<Notify>)> {
        let mut v = Vec::new();
        for i in 0..serial {
            v.push((
                format!("s{i:03}"),
                ProbePosition::Serial { hw: 10 },
                Arc::new(Notify::new()),
            ));
        }
        for i in 0..time {
            v.push((
                format!("t{i:03}"),
                ProbePosition::Time { hw_ts_micros: 1000 },
                Arc::new(Notify::new()),
            ));
        }
        v
    }

    /// True when `n` holds a wake permit.
    async fn woken(n: &Notify) -> bool {
        tokio::time::timeout(Duration::from_millis(1), n.notified())
            .await
            .is_ok()
    }

    /// 70 serial + 40 time tables: five statements, serial and time never mixed, none above
    /// the 32-branch cap.
    #[tokio::test]
    async fn statements_are_chunked_by_kind_and_capped() {
        let src = stub(false);
        probe_once(&src, &entries(70, 40)).await;
        let shapes = src.shapes.lock().unwrap().clone();
        assert_eq!(
            shapes,
            vec![(false, 32), (false, 32), (false, 6), (true, 32), (true, 8)]
        );
        assert!(shapes.iter().all(|&(_, n)| n <= MAX_PROBE_GROUP));
    }

    /// Only tables whose newest value passed their position wake; unchanged ones and empty
    /// tables stay asleep, a table missing from the answer wakes (fail open).
    #[tokio::test]
    async fn only_changed_tables_wake_and_missing_answers_fail_open() {
        let mut src = stub(false);
        let e = entries(4, 3);
        src.maxima.insert("s000".into(), ProbeMax::Serial(Some(11))); // moved
        src.maxima.insert("s001".into(), ProbeMax::Serial(Some(10))); // same
        src.maxima.insert("s002".into(), ProbeMax::Serial(None)); // empty
        // s003: missing
        src.maxima.insert("t000".into(), ProbeMax::Time(Some(1001))); // moved
        src.maxima.insert("t001".into(), ProbeMax::Time(Some(1000))); // same
        // t002: wrong kind of answer -> fail open
        src.maxima.insert("t002".into(), ProbeMax::Serial(Some(1)));
        probe_once(&src, &e).await;
        let got: Vec<bool> = {
            let mut v = Vec::new();
            for (_, _, n) in &e {
                v.push(woken(n).await);
            }
            v
        };
        assert_eq!(got, vec![true, false, false, true, true, false, true]);
    }

    /// A failing probe wakes every stream of its group so each polls on its own: no wake can be
    /// lost to a probe error.
    #[tokio::test]
    async fn probe_errors_wake_everyone() {
        let src = stub(true);
        let e = entries(40, 5);
        probe_once(&src, &e).await;
        assert_eq!(src.calls.load(Ordering::Relaxed), 3);
        for (t, _, n) in &e {
            assert!(woken(n).await, "{t} was not woken after a failed probe");
        }
    }

    /// Registrations are removed on drop and the tick task ends with the last one.
    #[tokio::test(start_paused = true)]
    async fn registration_lifecycle() {
        let coord = ProbeCoordinator::default();
        let src: Arc<dyn EngineSource> = Arc::new(stub(false));
        let a = coord.register(
            &src,
            "a",
            ProbePosition::Serial { hw: 1 },
            Arc::new(Notify::new()),
        );
        let b = coord.register(
            &src,
            "b",
            ProbePosition::Serial { hw: 1 },
            Arc::new(Notify::new()),
        );
        assert_eq!(coord.registered("STUB"), 2);
        drop(a);
        assert_eq!(coord.registered("STUB"), 1);
        drop(b);
        assert_eq!(coord.registered("STUB"), 0);
        tokio::time::sleep(PROBE_TICK * 2).await;
        // A new registration after the task ended starts a new one.
        let n = Arc::new(Notify::new());
        let _c = coord.register(&src, "c", ProbePosition::Serial { hw: 1 }, Arc::clone(&n));
        tokio::time::sleep(PROBE_TICK + Duration::from_millis(10)).await;
        assert!(woken(&n).await, "the restarted probe task never ran");
    }
}
