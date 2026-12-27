//! Leader takeover must not lose the work queue (docs/open-questions.md, discussion 8,
//! "一個 pod 掛掉"): the new leader loads the latest snapshot, holds dispatch while workers
//! resubmit what they hold, then reconciles `cdc_stream` items against the ConfigStore.

use async_trait::async_trait;
use chrono::Utc;
use dse_coord_k8s::mock_k8s::FakeK8sLeaseServer;
use dse_coord_k8s::takeover::QUEUE_RETENTION;
use dse_coord_k8s::{
    ConfigSnapshotStore, ElectionStep, InspectorTableLister, K8sCoordConfig, K8sCoordNode,
    K8sSecretProvider, LeaderSnapshot, LeaderSnapshotStore, ManualClock, NodeHandle,
    QueueReconciler, TakeoverSettings,
};
use dse_coord_local::Local;
use dse_core::traits::{
    ConfigStore, RuntimeInspector, SecretProvider, TriggerDedup, WorkItemState, WorkQueue,
};
use dse_core::{Error, Result, Split, SplitPayload};
use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

const SECRET_REF: &str = "k8s:default/dse-rpc-secret/token";
const GRACE: Duration = Duration::from_secs(4);
const WORK_TTL: Duration = Duration::from_secs(15);

fn cdc_split(id: u64, table: &str) -> Split {
    Split {
        id,
        job_id: id,
        table: table.into(),
        partition: None,
        payload: SplitPayload::Serial {
            lower: None,
            upper: None,
        },
        estimated_rows: None,
    }
}

/// Every table in `tables` is an enabled CDC table; every split is a `cdc_stream` item.
struct TablesReconciler {
    tables: Vec<String>,
}

#[async_trait]
impl QueueReconciler for TablesReconciler {
    fn slot(&self, split: &Split) -> Option<String> {
        Some(split.table.clone())
    }

    async fn desired(&self, term: u64) -> Result<Vec<(String, Split)>> {
        Ok(self
            .tables
            .iter()
            .enumerate()
            .map(|(i, t)| (t.clone(), cdc_split(9_000 + term * 100 + i as u64, t)))
            .collect())
    }
}

struct Cluster {
    clock: Arc<ManualClock>,
    meta: Arc<Local>,
    nodes: Vec<K8sCoordNode>,
    handles: Vec<Option<NodeHandle>>,
    fail_save: Arc<AtomicBool>,
    fail_load: Arc<AtomicBool>,
}

struct TestSnapshots {
    inner: ConfigSnapshotStore,
    fail_save: Arc<AtomicBool>,
    fail_load: Arc<AtomicBool>,
}

#[async_trait]
impl LeaderSnapshotStore for TestSnapshots {
    async fn load(&self) -> Result<Option<LeaderSnapshot>> {
        if self.fail_load.load(Ordering::SeqCst) {
            return Err(Error::Backend("injected snapshot read failure".into()));
        }
        self.inner.load().await
    }

    async fn save(&self, snapshot: &LeaderSnapshot) -> Result<()> {
        if self.fail_save.load(Ordering::SeqCst) {
            return Err(Error::Conflict);
        }
        self.inner.save(snapshot).await
    }

    async fn archive_finished(&self, term: u64, ids: &[u64]) -> Result<bool> {
        self.inner.archive_finished(term, ids).await
    }

    async fn is_archived(&self, id: u64) -> Result<bool> {
        self.inner.is_archived(id).await
    }
}

impl Cluster {
    async fn start(lease_name: &str, tables: &[&str]) -> Self {
        Self::start_with_election(lease_name, tables, false).await
    }

    async fn start_with_election(lease_name: &str, tables: &[&str], s3: bool) -> Self {
        let k8s = FakeK8sLeaseServer::new();
        k8s.put_secret(
            "default",
            "dse-rpc-secret",
            "token",
            "takeover-secret-0123456789abcdef",
        )
        .await;
        let clock = Arc::new(ManualClock::new(Utc::now()));
        let state_store = Arc::new(Local::new(clock.clone()));
        // Stands in for the leader-routed Doris meta store.
        let meta = Arc::new(Local::new(clock.clone()));
        let lister = Arc::new(InspectorTableLister(Arc::clone(&state_store) as _));
        let reconciler = Arc::new(TablesReconciler {
            tables: tables.iter().map(|t| t.to_string()).collect(),
        });
        let mut nodes = Vec::new();
        let mut handles = Vec::new();
        let fail_save = Arc::new(AtomicBool::new(false));
        let fail_load = Arc::new(AtomicBool::new(false));
        let s3 = s3.then(|| opendal::Operator::new(opendal::services::Memory::default()).unwrap());
        for i in 1..=3 {
            let pod = format!("pod-{i}");
            let mut cfg = K8sCoordConfig::for_local_test(&pod, lease_name, SECRET_REF);
            cfg.lease.retry_period = Duration::from_millis(50);
            let client = k8s.client_for_pod(&pod, &cfg.lease.namespace);
            let secrets: Arc<dyn SecretProvider> =
                Arc::new(K8sSecretProvider::new(client.clone(), "default"));
            let (node, handle) = if let Some(op) = &s3 {
                K8sCoordNode::start_s3_with_clock(
                    cfg,
                    op.clone(),
                    state_store.clone(),
                    lister.clone(),
                    secrets,
                    clock.clone(),
                )
                .await
            } else {
                K8sCoordNode::start_with_clock(
                    cfg,
                    client,
                    state_store.clone(),
                    lister.clone(),
                    secrets,
                    clock.clone(),
                )
                .await
            }
            .unwrap();
            let snapshots = Arc::new(TestSnapshots {
                inner: ConfigSnapshotStore::new(meta.clone()),
                fail_save: fail_save.clone(),
                fail_load: fail_load.clone(),
            });
            node.configure_takeover(
                TakeoverSettings::new(snapshots, GRACE)
                    .with_reconciler(Arc::clone(&reconciler) as _)
                    .with_snapshot_interval(Duration::from_secs(1)),
            )
            .await;
            nodes.push(node);
            handles.push(Some(handle));
        }
        Self {
            clock,
            meta,
            nodes,
            handles,
            fail_save,
            fail_load,
        }
    }

    /// Step every live node once; returns the index of the leader.
    async fn step_all(&self) -> Option<usize> {
        let mut leader = None;
        for (i, n) in self.nodes.iter().enumerate() {
            if self.handles[i].is_none() {
                continue;
            }
            if let Ok(ElectionStep::Leader { .. }) = n.step_election().await {
                leader = Some(i);
            }
        }
        leader
    }

    /// Advance the clock in 1 s steps (stepping every node each time).
    async fn run_for(&self, d: Duration) {
        let mut left = d;
        while !left.is_zero() {
            let s = left.min(Duration::from_secs(1));
            self.clock.advance(s);
            self.step_all().await;
            left -= s;
        }
    }

    async fn crash(&mut self, i: usize) {
        if let Some(h) = self.handles[i].take() {
            h.crash_without_resign().await;
        }
    }

    async fn shutdown(mut self) {
        for h in self.handles.iter_mut() {
            if let Some(h) = h.take() {
                h.shutdown().await;
            }
        }
    }
}

/// Not-done items per table, seen through `node`'s inspector.
async fn live_items(
    node: &K8sCoordNode,
) -> BTreeMap<String, Vec<(u64, WorkItemState, Option<String>)>> {
    let mut out: BTreeMap<String, Vec<_>> = BTreeMap::new();
    for it in node.list_work_items(0).await.unwrap() {
        if it.state != WorkItemState::Done {
            out.entry(it.split.table.clone()).or_default().push((
                it.split.id,
                it.state,
                it.owner.clone(),
            ));
        }
    }
    out
}

#[tokio::test]
async fn leader_crash_keeps_every_cdc_stream_item_exactly_once() {
    let tables = ["t0", "t1", "t2", "t3", "t4"];
    let mut c = Cluster::start("takeover-crash", &tables).await;
    assert_eq!(c.step_all().await, Some(0));
    // Past the first leader's own (empty) grace window.
    c.run_for(GRACE + Duration::from_secs(1)).await;

    let pod2 = c.nodes[1].clone();
    let pod3 = c.nodes[2].clone();
    for (i, t) in tables.iter().take(4).enumerate() {
        pod2.enqueue(cdc_split(100 + i as u64, t)).await.unwrap();
    }
    let held_before = pod3.lease("worker-3", 2, WORK_TTL).await.unwrap();
    assert_eq!(held_before.len(), 2);
    // Snapshot happens here (interval 1 s).
    c.run_for(Duration::from_secs(2)).await;
    assert!(
        c.meta
            .get(dse_coord_k8s::LEADER_SNAPSHOT_KEY)
            .await
            .unwrap()
            .is_some()
    );

    // After the last periodic snapshot, the enqueue is durable before it returns. The
    // subsequent lease still relies on holder resubmission.
    pod2.enqueue(cdc_split(104, "t4")).await.unwrap();
    let held_after = pod3.lease("worker-3", 1, WORK_TTL).await.unwrap();
    assert_eq!(held_after.len(), 1);
    let held: Vec<_> = held_before
        .iter()
        .chain(held_after.iter())
        .cloned()
        .collect();

    c.crash(0).await;
    // Lease expiry (15 s); worker-3 keeps renewing its items every few seconds.
    for _ in 0..16 {
        c.clock.advance(Duration::from_secs(1));
        c.step_all().await;
        for h in &held {
            let _ = WorkQueue::renew(&pod3, &h.lease, WORK_TTL).await;
        }
    }
    let leader = c.step_all().await.expect("a new leader");
    assert_ne!(leader, 0);
    let new_leader = c.nodes[leader].clone();

    // Grace window: nothing is dispatched, the holder resubmits.
    assert!(
        pod2.lease("worker-2", 10, WORK_TTL)
            .await
            .unwrap()
            .is_empty()
    );
    for h in &held {
        WorkQueue::renew(&pod3, &h.lease, WORK_TTL).await.unwrap();
    }
    c.run_for(GRACE + Duration::from_secs(1)).await;
    for h in &held {
        WorkQueue::renew(&pod3, &h.lease, WORK_TTL).await.unwrap();
    }

    let items = live_items(&new_leader).await;
    for t in tables {
        let v = items.get(t).cloned().unwrap_or_default();
        assert_eq!(
            v.len(),
            1,
            "table {t} must have exactly one cdc_stream item: {v:?}"
        );
    }
    for h in &held {
        let v = &items[&h.split.table];
        assert_eq!(v[0].0, h.split.id, "held item keeps its id");
        assert_eq!(
            v[0].2.as_deref(),
            Some("worker-3"),
            "held item keeps its owner"
        );
    }

    // Everything not held is dispatchable again, and nothing held is handed out twice.
    let got = pod2.lease("worker-2", 10, WORK_TTL).await.unwrap();
    let got_tables: Vec<_> = got.iter().map(|g| g.split.table.clone()).collect();
    assert_eq!(got.len(), 2, "{got_tables:?}");
    for h in &held {
        assert!(!got_tables.contains(&h.split.table));
    }
    // A second cdc_stream item for a table that has one is refused (the scheduler treats
    // Conflict as already enqueued).
    assert!(matches!(
        pod2.enqueue(cdc_split(555, "t0")).await,
        Err(Error::Conflict)
    ));
    assert_eq!(
        live_items(&new_leader)
            .await
            .values()
            .map(Vec::len)
            .sum::<usize>(),
        5
    );
    c.shutdown().await;
}

async fn acknowledged_changes_survive_crash(s3: bool) {
    let mut c = Cluster::start_with_election("acknowledged", &[], s3).await;
    assert_eq!(c.step_all().await, Some(0));
    c.run_for(GRACE + Duration::from_secs(1)).await;
    let client = c.nodes[1].clone();
    let holder = c.nodes[2].clone();
    client.enqueue(cdc_split(100, "completed")).await.unwrap();
    let work = holder
        .lease("worker-3", 1, WORK_TTL)
        .await
        .unwrap()
        .remove(0);
    // Complete from a different node so holder still has a delayed resubmission.
    client.complete(&work.lease).await.unwrap();
    client.enqueue(cdc_split(101, "pending")).await.unwrap();
    let fire_at = Utc::now();
    assert!(client.claim("one-shot", fire_at).await.unwrap());

    // No clock advance or election step between these acknowledgements and the crash.
    c.crash(0).await;
    c.run_for(Duration::from_secs(16)).await;
    assert!(matches!(
        WorkQueue::renew(&holder, &work.lease, WORK_TTL).await,
        Err(Error::StaleToken)
    ));
    c.run_for(GRACE + Duration::from_secs(1)).await;
    assert!(!client.claim("one-shot", fire_at).await.unwrap());
    assert!(matches!(
        client.enqueue(cdc_split(100, "completed")).await,
        Err(Error::Conflict)
    ));
    let leased = client.lease("worker-2", 10, WORK_TTL).await.unwrap();
    assert_eq!(
        leased.iter().map(|work| work.split.id).collect::<Vec<_>>(),
        [101]
    );
    c.shutdown().await;
}

#[tokio::test]
async fn k8s_acknowledged_changes_survive_crash_before_periodic_snapshot() {
    acknowledged_changes_survive_crash(false).await;
}

#[tokio::test]
async fn s3_acknowledged_changes_survive_crash_before_periodic_snapshot() {
    acknowledged_changes_survive_crash(true).await;
}

#[tokio::test]
async fn retention_compacts_finished_jobs_and_fires_without_reopening_them() {
    let mut c = Cluster::start("queue-retention", &[]).await;
    assert_eq!(c.step_all().await, Some(0));
    c.run_for(GRACE + Duration::from_secs(1)).await;
    let origin = c.nodes[1].clone();
    let holder = c.nodes[2].clone();
    let fire_at = Utc::now();
    let cron_id = dse_jobs::scheduled_job_id("cron", fire_at);
    let cron = dse_jobs::JobSpec::new("cron-table", dse_jobs::JobAction::Dq(Default::default()))
        .with_schedule("cron", Some(fire_at))
        .into_split(cron_id, cron_id)
        .unwrap();
    let manual = cdc_split(7, "manual");
    for split in [cron.clone(), manual.clone()] {
        origin.enqueue(split).await.unwrap();
    }
    assert!(origin.claim("cron", fire_at).await.unwrap());
    let held = holder.lease("holder", 2, WORK_TTL).await.unwrap();
    assert_eq!(held.len(), 2);
    for item in &held {
        origin.complete(&item.lease).await.unwrap();
    }
    origin.enqueue(cdc_split(8, "pending")).await.unwrap();

    c.crash(0).await;
    c.clock.advance(QUEUE_RETENTION + Duration::from_secs(1));
    assert!(c.step_all().await.is_some());
    let store = ConfigSnapshotStore::new(c.meta.clone());
    let compacted = store.load().await.unwrap().unwrap();
    assert!(compacted.retired_through.unwrap() >= fire_at);
    assert!(compacted.fires.is_empty());
    assert_eq!(
        compacted
            .work
            .iter()
            .map(|item| item.split.id)
            .collect::<Vec<_>>(),
        [8]
    );
    assert!(store.is_archived(7).await.unwrap());
    assert!(!store.is_archived(cron_id).await.unwrap());
    assert!(!origin.claim("cron", fire_at).await.unwrap());
    for split in [cron, manual] {
        assert!(matches!(origin.enqueue(split).await, Err(Error::Conflict)));
    }
    for item in held {
        assert!(matches!(
            holder.renew(&item.lease, WORK_TTL).await,
            Err(Error::StaleToken)
        ));
    }
    c.run_for(GRACE + Duration::from_secs(1)).await;
    assert_eq!(
        origin.lease("next", 10, WORK_TTL).await.unwrap()[0]
            .split
            .id,
        8
    );
    c.shutdown().await;
}

#[tokio::test]
async fn snapshot_failure_is_not_an_ack_or_a_duplicate_conflict() {
    let mut c = Cluster::start("failed-admission", &[]).await;
    assert_eq!(c.step_all().await, Some(0));
    c.run_for(GRACE + Duration::from_secs(1)).await;
    c.fail_save.store(true, Ordering::SeqCst);
    let client = c.nodes[1].clone();
    let split = cdc_split(100, "never-admitted");
    assert!(matches!(
        client.enqueue(split.clone()).await,
        Err(Error::Backend(_))
    ));
    assert!(!c.nodes[0].is_leader().await);
    c.crash(0).await;
    c.fail_save.store(false, Ordering::SeqCst);
    c.run_for(Duration::from_secs(16) + GRACE + Duration::from_secs(1))
        .await;
    client.enqueue(split).await.unwrap();
    assert_eq!(client.lease("worker", 10, WORK_TTL).await.unwrap().len(), 1);
    c.shutdown().await;
}

#[tokio::test]
async fn loading_snapshot_blocks_named_leases_and_slots() {
    use dse_core::traits::{ConcurrencyLimiter, LeaseStore};
    let c = Cluster::start("loading-resource-acquisitions", &[]).await;
    c.fail_load.store(true, Ordering::SeqCst);
    assert_eq!(c.step_all().await, Some(0));
    let leader = &c.nodes[0];
    assert!(matches!(
        leader.takeover_phase().await,
        Some(dse_coord_k8s::TakeoverPhase::Loading { .. })
    ));
    assert!(matches!(
        LeaseStore::acquire(leader, "maintenance", "worker", WORK_TTL).await,
        Err(Error::Backend(_))
    ));
    assert!(matches!(
        ConcurrencyLimiter::acquire(leader, "load", "worker", 1, WORK_TTL).await,
        Err(Error::Backend(_))
    ));
    c.fail_load.store(false, Ordering::SeqCst);
    leader.step_election().await.unwrap();
    assert!(
        LeaseStore::acquire(leader, "maintenance", "worker", WORK_TTL)
            .await
            .unwrap()
            .is_some()
    );
    assert!(
        ConcurrencyLimiter::acquire(leader, "load", "worker", 1, WORK_TTL)
            .await
            .unwrap()
            .is_some()
    );
    c.shutdown().await;
}

#[tokio::test]
async fn unreadable_snapshot_keeps_admission_and_dispatch_closed() {
    let mut c = Cluster::start("failed-restore", &[]).await;
    assert_eq!(c.step_all().await, Some(0));
    c.run_for(GRACE + Duration::from_secs(1)).await;
    let client = c.nodes[1].clone();
    client.enqueue(cdc_split(100, "admitted")).await.unwrap();
    c.crash(0).await;
    c.fail_load.store(true, Ordering::SeqCst);
    c.run_for(Duration::from_secs(16) + GRACE + Duration::from_secs(1))
        .await;
    assert!(matches!(
        client.enqueue(cdc_split(101, "new")).await,
        Err(Error::Backend(_))
    ));
    assert!(
        client
            .lease("worker", 10, WORK_TTL)
            .await
            .unwrap()
            .is_empty()
    );
    c.fail_load.store(false, Ordering::SeqCst);
    c.run_for(GRACE + Duration::from_secs(2)).await;
    assert_eq!(
        client.lease("worker", 10, WORK_TTL).await.unwrap()[0]
            .split
            .id,
        100
    );
    c.shutdown().await;
}

#[tokio::test]
async fn worker_keeps_its_item_across_a_handover_and_can_complete_it() {
    let mut c = Cluster::start("takeover-keep", &["orders"]).await;
    assert_eq!(c.step_all().await, Some(0));
    c.run_for(GRACE + Duration::from_secs(1)).await;
    let pod2 = c.nodes[1].clone();
    let pod3 = c.nodes[2].clone();
    pod2.enqueue(cdc_split(7, "orders")).await.unwrap();
    let mine = pod3.lease("worker-3", 1, WORK_TTL).await.unwrap().remove(0);
    // No snapshot taken yet with this lease: only resubmission can save it.
    c.crash(0).await;
    for _ in 0..16 {
        c.clock.advance(Duration::from_secs(1));
        c.step_all().await;
    }
    WorkQueue::renew(&pod3, &mine.lease, WORK_TTL)
        .await
        .unwrap();
    c.run_for(GRACE + Duration::from_secs(2)).await;
    WorkQueue::renew(&pod3, &mine.lease, WORK_TTL)
        .await
        .unwrap();

    assert!(
        pod2.lease("worker-2", 10, WORK_TTL)
            .await
            .unwrap()
            .is_empty()
    );
    let items = live_items(&pod2).await;
    assert_eq!(items["orders"].len(), 1);
    assert_eq!(items["orders"][0].2.as_deref(), Some("worker-3"));
    WorkQueue::complete(&pod3, &mine.lease).await.unwrap();
    c.shutdown().await;
}

#[tokio::test]
async fn stale_term_snapshot_write_is_refused() {
    let meta: Arc<dyn ConfigStore> = Arc::new(Local::default());
    let store = ConfigSnapshotStore::new(meta);
    let snap = |term| LeaderSnapshot {
        term,
        ..LeaderSnapshot::empty(term, Utc::now())
    };
    store.save(&snap(3)).await.unwrap();
    store.save(&snap(3)).await.unwrap();
    assert!(matches!(store.save(&snap(2)).await, Err(Error::StaleToken)));
    store.save(&snap(4)).await.unwrap();
    assert_eq!(store.load().await.unwrap().unwrap().term, 4);
}
