//! Publishing of `source-health:<source>` (see [`dse_core::SourceHealth`]) with a write rate
//! bounded by the number of sources, not workers.
//!
//! - One publisher per source: the holder of the lease `source-health:<source>` (TTL =
//!   [`SOURCE_HEALTH_HEARTBEAT`]). Others read the entry once per heartbeat and only try the
//!   lease when the entry is older than a heartbeat (the holder died).
//! - The holder writes when the content changed (dictionary level, a `LAST_ANALYZED` or row
//!   count) and at most once per heartbeat otherwise.
//!
//! Bound per source and hour: `3600 / heartbeat` heartbeats + the content changes + one lease
//! acquire per heartbeat, independent of the number of workers `W`; non-holders add at most
//! `W` reads per heartbeat. Nothing is written for a source that has not read the dictionary.
use chrono::{DateTime, Utc};
use dse_core::traits::{ConfigStore, Lease, LeaseStore};
use dse_core::{Error, Result, SourceHealth};
use std::collections::HashMap;
use std::time::Duration;
use tokio::sync::Mutex;

/// Longest time between two writes of a source's entry, and the lease TTL.
pub const SOURCE_HEALTH_HEARTBEAT: Duration = Duration::from_secs(600);
/// Retry delay of a worker that lost the lease race while the entry looked stale.
const LOST_RACE_RETRY: Duration = Duration::from_secs(60);

#[derive(Default)]
struct SourceState {
    lease: Option<Lease>,
    held_until: Option<DateTime<Utc>>,
    last_fingerprint: Option<String>,
    last_write: Option<DateTime<Utc>>,
    next_check: Option<DateTime<Utc>>,
}

/// Per-worker publisher state (one per process).
pub struct SourceHealthPublisher {
    worker_id: String,
    state: Mutex<HashMap<String, SourceState>>,
}

fn fingerprint(h: &SourceHealth) -> String {
    serde_json::json!([h.dict_level, h.dict_views, h.tables]).to_string()
}

fn chrono_dur(d: Duration) -> chrono::Duration {
    chrono::Duration::from_std(d).unwrap_or(chrono::Duration::MAX)
}

impl SourceHealthPublisher {
    pub fn new(worker_id: impl Into<String>) -> Self {
        Self {
            worker_id: worker_id.into(),
            state: Mutex::new(HashMap::new()),
        }
    }

    /// One pass over the current snapshots; returns how many entries were written.
    pub async fn tick(
        &self,
        snapshots: Vec<(String, SourceHealth)>,
        store: &dyn ConfigStore,
        leases: &dyn LeaseStore,
        now: DateTime<Utc>,
    ) -> Result<usize> {
        let heartbeat = chrono_dur(SOURCE_HEALTH_HEARTBEAT);
        let mut written = 0;
        let mut states = self.state.lock().await;
        for (name, health) in snapshots {
            if health.dict_level.is_none() && health.tables.is_empty() {
                continue;
            }
            let st = states.entry(name.clone()).or_default();
            let key = SourceHealth::key(&name);
            let fp = fingerprint(&health);
            let holding = st.held_until.is_some_and(|u| u > now);
            if holding {
                let due = st.last_write.is_none_or(|w| now - w >= heartbeat);
                if st.last_fingerprint.as_deref() != Some(&fp) || due {
                    self.write(store, &key, &health, st, fp, now).await?;
                    written += 1;
                }
                continue;
            }
            st.lease = None;
            st.held_until = None;
            if st.next_check.is_some_and(|t| t > now) {
                continue;
            }
            let current = store.get(&key).await?;
            let published = current
                .as_ref()
                .and_then(|e| serde_json::from_value::<SourceHealth>(e.value.clone()).ok())
                .map(|h| h.published_at);
            if let Some(p) = published
                && now - p < heartbeat
            {
                // Someone publishes: look again when the entry would be a heartbeat old.
                st.next_check = Some(p + heartbeat);
                continue;
            }
            match leases
                .acquire(&key, &self.worker_id, SOURCE_HEALTH_HEARTBEAT)
                .await?
            {
                Some(lease) => {
                    st.lease = Some(lease);
                    st.held_until = Some(now + heartbeat);
                    st.next_check = None;
                    st.last_write = None;
                    self.write_cas(
                        store,
                        &key,
                        &health,
                        st,
                        fp,
                        now,
                        current.map(|e| e.version),
                    )
                    .await?;
                    written += 1;
                }
                None => st.next_check = Some(now + chrono_dur(LOST_RACE_RETRY)),
            }
        }
        Ok(written)
    }

    async fn write(
        &self,
        store: &dyn ConfigStore,
        key: &str,
        health: &SourceHealth,
        st: &mut SourceState,
        fp: String,
        now: DateTime<Utc>,
    ) -> Result<()> {
        let version = store.get(key).await?.map(|e| e.version);
        self.write_cas(store, key, health, st, fp, now, version)
            .await
    }

    #[allow(clippy::too_many_arguments)]
    async fn write_cas(
        &self,
        store: &dyn ConfigStore,
        key: &str,
        health: &SourceHealth,
        st: &mut SourceState,
        fp: String,
        now: DateTime<Utc>,
        version: Option<u64>,
    ) -> Result<()> {
        let mut h = health.clone();
        h.published_at = now;
        let value = serde_json::to_value(&h)
            .map_err(|e| Error::Backend(format!("encode source health: {e}")))?;
        match store.put(key, version, value).await {
            Ok(_) => {
                st.last_fingerprint = Some(fp);
                st.last_write = Some(now);
                Ok(())
            }
            // One CAS attempt per tick; the next tick re-reads (never a retry loop).
            Err(Error::Conflict) => Ok(()),
            Err(e) => Err(e),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use async_trait::async_trait;
    use dse_core::FencingToken;
    use dse_core::traits::ConfigEntry;
    use serde_json::Value;
    use std::collections::BTreeMap;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    /// Shared fake time for leases (the real stores use their own clocks).
    #[derive(Default)]
    struct FakeLeases {
        now: std::sync::Mutex<Option<DateTime<Utc>>>,
        held: std::sync::Mutex<HashMap<String, (String, DateTime<Utc>)>>,
        acquires: AtomicUsize,
    }

    #[async_trait]
    impl LeaseStore for FakeLeases {
        async fn acquire(&self, key: &str, owner: &str, ttl: Duration) -> Result<Option<Lease>> {
            self.acquires.fetch_add(1, Ordering::SeqCst);
            let now = self.now.lock().unwrap().unwrap();
            let mut held = self.held.lock().unwrap();
            if held.get(key).is_some_and(|(_, until)| *until > now) {
                return Ok(None);
            }
            held.insert(key.into(), (owner.into(), now + chrono_dur(ttl)));
            Ok(Some(Lease {
                key: key.into(),
                owner: owner.into(),
                token: FencingToken::default(),
            }))
        }
        async fn renew(&self, _: &Lease, _: Duration) -> Result<()> {
            unreachable!("the publisher never renews")
        }
        async fn release(&self, _: &Lease) -> Result<()> {
            Ok(())
        }
    }

    /// Counts reads and writes of an in-memory entry map.
    #[derive(Default)]
    struct CountingStore {
        map: std::sync::Mutex<HashMap<String, ConfigEntry>>,
        gets: AtomicUsize,
        puts: AtomicUsize,
        global: AtomicUsize,
    }

    #[async_trait]
    impl ConfigStore for CountingStore {
        async fn get(&self, key: &str) -> Result<Option<ConfigEntry>> {
            self.gets.fetch_add(1, Ordering::SeqCst);
            Ok(self.map.lock().unwrap().get(key).cloned())
        }
        async fn put(&self, key: &str, expected: Option<u64>, value: Value) -> Result<ConfigEntry> {
            let mut m = self.map.lock().unwrap();
            let cur = m.get(key).map(|e| e.version);
            if cur != expected {
                return Err(Error::Conflict);
            }
            self.puts.fetch_add(1, Ordering::SeqCst);
            let e = ConfigEntry {
                version: cur.unwrap_or(0) + 1,
                value,
            };
            m.insert(key.into(), e.clone());
            Ok(e)
        }
        async fn config_version(&self) -> Result<u64> {
            Ok(self.global.load(Ordering::SeqCst) as u64)
        }
    }

    fn health(level: &str, analyzed_day: u32) -> SourceHealth {
        SourceHealth {
            published_at: Utc::now(),
            worker_id: "x".into(),
            dict_level: Some(level.into()),
            dict_views: BTreeMap::new(),
            tables: vec![dse_core::TableAnalyzed {
                owner: "O".into(),
                table: "T".into(),
                last_analyzed: chrono::TimeZone::with_ymd_and_hms(
                    &Utc,
                    2026,
                    12,
                    analyzed_day,
                    0,
                    0,
                    0,
                )
                .single(),
                num_rows: Some(1),
            }],
        }
    }

    /// 20 workers x 3 sources over a simulated hour (60 s ticks), one dictionary level change
    /// and one `LAST_ANALYZED` change: writes stay bounded by the sources, not the workers.
    #[tokio::test]
    async fn writes_are_bounded_by_sources_not_workers() {
        const WORKERS: usize = 20;
        const SOURCES: usize = 3;
        let store = Arc::new(CountingStore::default());
        let leases = Arc::new(FakeLeases::default());
        let start = Utc::now();
        let pubs: Vec<_> = (0..WORKERS)
            .map(|i| SourceHealthPublisher::new(format!("w{i}")))
            .collect();
        let mut written = 0;
        for minute in 0..60 {
            let now = start + chrono::Duration::minutes(minute);
            *leases.now.lock().unwrap() = Some(now);
            let level = if minute < 20 { "ALL" } else { "DBA" };
            let day = if minute < 40 { 1 } else { 2 };
            for p in &pubs {
                let snaps = (0..SOURCES)
                    .map(|s| (format!("SRC{s}"), health(level, day)))
                    .collect();
                written += p.tick(snaps, &*store, &*leases, now).await.unwrap();
            }
        }
        let heartbeats = 3600 / SOURCE_HEALTH_HEARTBEAT.as_secs() as usize;
        let changes = 2;
        let bound = SOURCES * (heartbeats + changes + 1);
        assert_eq!(written, store.puts.load(Ordering::SeqCst));
        assert!(
            written <= bound,
            "{written} writes over a simulated hour exceed the bound {bound} (old: {})",
            WORKERS * SOURCES * 60
        );
        assert!(
            leases.acquires.load(Ordering::SeqCst) <= SOURCES * (heartbeats + 2),
            "lease acquires {}",
            leases.acquires.load(Ordering::SeqCst)
        );
        // The content changes did reach the store.
        let e = store
            .map
            .lock()
            .unwrap()
            .get("source-health:SRC0")
            .cloned()
            .unwrap();
        let h: SourceHealth = serde_json::from_value(e.value).unwrap();
        assert_eq!(h.dict_level.as_deref(), Some("DBA"));
        assert_eq!(
            h.tables[0].last_analyzed.unwrap().format("%d").to_string(),
            "02"
        );
        assert_eq!(store.global.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn quiet_or_unread_sources_write_nothing_and_a_dead_holder_is_replaced() {
        let store = CountingStore::default();
        let leases = FakeLeases::default();
        let start = Utc::now();
        *leases.now.lock().unwrap() = Some(start);
        let a = SourceHealthPublisher::new("a");
        let b = SourceHealthPublisher::new("b");
        let empty = SourceHealth {
            dict_level: None,
            tables: vec![],
            ..health("ALL", 1)
        };
        assert_eq!(
            a.tick(vec![("S".into(), empty)], &store, &leases, start)
                .await
                .unwrap(),
            0
        );
        assert_eq!(store.gets.load(Ordering::SeqCst), 0);

        assert_eq!(
            a.tick(vec![("S".into(), health("ALL", 1))], &store, &leases, start)
                .await
                .unwrap(),
            1
        );
        // b sees a fresh entry and stays quiet; a, unchanged, writes nothing.
        let t1 = start + chrono::Duration::minutes(1);
        *leases.now.lock().unwrap() = Some(t1);
        assert_eq!(
            b.tick(vec![("S".into(), health("ALL", 1))], &store, &leases, t1)
                .await
                .unwrap(),
            0
        );
        assert_eq!(
            a.tick(vec![("S".into(), health("ALL", 1))], &store, &leases, t1)
                .await
                .unwrap(),
            0
        );
        // a dies: after a heartbeat b takes over.
        let t2 = start + chrono::Duration::minutes(11);
        *leases.now.lock().unwrap() = Some(t2);
        assert_eq!(
            b.tick(vec![("S".into(), health("ALL", 1))], &store, &leases, t2)
                .await
                .unwrap(),
            1
        );
    }
}
