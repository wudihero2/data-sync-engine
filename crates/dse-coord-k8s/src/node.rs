//! [`K8sCoordNode`] — Pod-level leader-memory coordinator combining:
//! - Kubernetes `Lease` leader election ([`K8sLeaseElection`])
//! - Leader-side in-memory coordination ([`LeaderMemoryState`] reusing `dse-coord-local`)
//! - Authenticated, term-fenced internal HTTP server & follower RPC client ([`crate::rpc`])
//! - Automatic state rebuild & fencing-token bump from [`StateStore`] on leader failover.

use crate::clock::{SystemWallClock, WallClock};
use crate::config_route::{ConfigTargetSlot, ConfigWriteTarget, LeaderRoutedConfigStore};
use crate::console_route::{
    ConsoleBackends, ConsoleTargetSlot, ConsoleWriteTarget, RoutedConsoleStores,
};
use crate::leader_state::{CheckpointTableLister, LeaderMemoryState, LeaderOpError};
use crate::lease::{K8sLeaseConfig, K8sLeaseElection, LeaderRecord};
use crate::rpc::{
    LeaseAcquireReq, LeaseOnlyReq, LeaseRenewReq, LimitAcquireReq, RpcClient, RpcServerState,
    TriggerClaimReq, TriggerClaimResp, WireLease, WireLeaseInfo, WireLeasedSplit, WireWorkItemInfo,
    WireWorkerRecord, WorkCancelPendingReq, WorkCancelPendingResp, WorkEnqueueReq, WorkFailReq,
    WorkItemStateReq, WorkItemStateResp, WorkLeaseReq, WorkRerunReq, WorkResubmitReq,
    WorkerDeregisterReq, WorkerHeartbeatReq, WorkerRegisterReq, build_internal_router,
};
use crate::secret::SharedSecret;
use crate::takeover::TakeoverSettings;
use async_trait::async_trait;
use chrono::{DateTime, Utc};
use dse_core::traits::{
    Checkpoint, ConcurrencyLimiter, ConfigStore, LeaderElection, Lease, LeaseInfo, LeaseStore,
    LeasedSplit, RuntimeInspector, SecretProvider, StateStore, TriggerDedup, WorkItemInfo,
    WorkItemState, WorkQueue, WorkerInfo, WorkerRecord, WorkerRegistry,
};
use dse_core::{Error, FencingToken, Result, Split};
use kube::Client;
use std::collections::{BTreeMap, HashMap};
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;
use tokio::net::TcpListener;
use tokio::sync::{RwLock, oneshot};
use tracing::{debug, warn};

/// `mode` label of the leader gauge published by this crate.
pub const LEADER_METRIC_MODE: &str = "k8s";

/// Configuration for a [`K8sCoordNode`] pod instance.
#[derive(Debug, Clone)]
pub struct K8sCoordConfig {
    /// Unique pod identity (e.g. `POD_NAME` from the Kubernetes Downward API).
    pub pod_id: String,
    /// Socket address to bind the internal pod-to-pod HTTP RPC server.
    ///
    /// Configure explicitly to the pod's IP (e.g. `$(POD_IP):18081` via the Kubernetes Downward
    /// API) or `127.0.0.1:0` in local tests, and enforce a Kubernetes `NetworkPolicy` limiting
    /// this port to `dse` pods only.
    pub bind_addr: String,
    /// Optional externally reachable URL to advertise in the K8s Lease annotation
    /// `dse.io/leader-addr`. Defaults to `http://<actual_bound_addr>`.
    pub advertise_addr: Option<String>,
    /// Secret reference passed to [`SecretProvider::resolve`] to obtain the shared Bearer secret
    /// authenticating internal leader RPC traffic (e.g. `k8s:dse/dse-rpc-secret/token`).
    pub rpc_secret_ref: String,
    /// Kubernetes `Lease` election settings (`lease_duration`, `renew_deadline`, `retry_period`).
    pub lease: K8sLeaseConfig,
}

impl K8sCoordConfig {
    /// Convenience constructor for local/in-process tests binding to loopback `127.0.0.1:0`.
    pub fn for_local_test(
        pod_id: impl Into<String>,
        lease_name: impl Into<String>,
        rpc_secret_ref: impl Into<String>,
    ) -> Self {
        Self {
            pod_id: pod_id.into(),
            bind_addr: "127.0.0.1:0".into(),
            advertise_addr: None,
            rpc_secret_ref: rpc_secret_ref.into(),
            lease: K8sLeaseConfig {
                namespace: "default".into(),
                lease_name: lease_name.into(),
                leader_addr: None,
                lease_duration: Duration::from_secs(15),
                renew_deadline: Duration::from_secs(10),
                retry_period: Duration::from_secs(2),
            },
        }
    }
}

/// Outcome of a single [`K8sCoordNode::step_election`] call.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ElectionStep {
    /// This pod is the active leader with the given K8s lease token and sub-lease `token_offset`.
    Leader {
        token: FencingToken,
        token_offset: FencingToken,
    },
    /// Another pod is the active leader; this pod forwards RPCs to `leader_addr`.
    Follower {
        leader_id: String,
        leader_addr: Option<String>,
        token: FencingToken,
    },
    /// No active leader is currently elected.
    NoLeader,
}

/// Minimum gap between leader-record reads (a Kubernetes `GET Lease`, or an S3 read of the
/// election object) made to route coordination calls. Without it, every routed call during a
/// leader handover read the record, so the API load grew with tables × renewals. The
/// election loop's own reads (one per `retry_period`) are separate and refresh the cache.
pub const LEADER_REFRESH_FLOOR: Duration = Duration::from_millis(500);

#[derive(Debug, Clone)]
struct CachedLeader {
    addr: String,
    term: u64,
}

#[async_trait]
pub trait Election: LeaderElection {
    fn config(&self) -> &K8sLeaseConfig;
    async fn inspect_leader(&self) -> Result<Option<LeaderRecord>>;
}
#[async_trait]
impl Election for K8sLeaseElection {
    fn config(&self) -> &K8sLeaseConfig {
        self.config()
    }
    async fn inspect_leader(&self) -> Result<Option<LeaderRecord>> {
        self.inspect_leader().await
    }
}
#[async_trait]
impl Election for crate::s3::S3Election {
    fn config(&self) -> &K8sLeaseConfig {
        self.config()
    }
    async fn inspect_leader(&self) -> Result<Option<LeaderRecord>> {
        self.inspect_leader().await
    }
}
enum Backend {
    Kube(Client),
    S3(opendal::Operator),
}

struct NodeInner {
    pod_id: String,
    listen_addr: String,
    election: Arc<dyn Election>,
    election_step: tokio::sync::Mutex<()>,
    mode: &'static str,
    state_store: Arc<dyn StateStore>,
    table_lister: Arc<dyn CheckpointTableLister>,
    clock: Arc<dyn WallClock>,
    leader_state: Arc<RwLock<Option<Arc<LeaderMemoryState>>>>,
    cached_leader: RwLock<Option<CachedLeader>>,
    /// Single-flight guard and wall-clock time of the last routing refresh
    /// ([`LEADER_REFRESH_FLOOR`]), on the same clock as lease expiry.
    leader_refresh: tokio::sync::Mutex<Option<chrono::DateTime<chrono::Utc>>>,
    min_observed_term: AtomicU64,
    rpc: RpcClient,
    config_target: ConfigTargetSlot,
    console_target: ConsoleTargetSlot,
    takeover: RwLock<Option<TakeoverSettings>>,
    /// Work items this pod's worker holds, by lease key, so they can be resubmitted to a new
    /// leader.
    held: std::sync::Mutex<HashMap<String, HeldWork>>,
}

#[derive(Clone)]
struct HeldWork {
    split: Split,
    /// Term whose leader last accepted a resubmission of this item (0 = never).
    resubmitted_term: u64,
}

fn token_term(token: FencingToken) -> u64 {
    token >> 32
}

/// Cloneable handle to a running leader-memory coordination pod.
///
/// Implements [`LeaderElection`], [`LeaseStore`], [`WorkQueue`], [`TriggerDedup`],
/// [`ConcurrencyLimiter`], [`WorkerRegistry`], and [`RuntimeInspector`]. Calls executed on the
/// leader run directly in memory; calls on followers transparently forward over the authenticated,
/// term-fenced internal HTTP API to the current leader's advertised pod URL.
#[derive(Clone)]
pub struct K8sCoordNode {
    inner: Arc<NodeInner>,
}

/// Lifecycle handle for the node's internal HTTP server and optional background election loop.
pub struct NodeHandle {
    node: K8sCoordNode,
    bound_addr: SocketAddr,
    http_shutdown: Option<oneshot::Sender<()>>,
    http_task: tokio::task::JoinHandle<()>,
    loop_shutdown: Option<oneshot::Sender<()>>,
    loop_task: Option<tokio::task::JoinHandle<()>>,
}

impl NodeHandle {
    pub fn bound_addr(&self) -> SocketAddr {
        self.bound_addr
    }

    pub fn node(&self) -> &K8sCoordNode {
        &self.node
    }

    /// Spawn the background leader-election & renewal loop running every `lease.retry_period`.
    pub fn start_election_loop(&mut self) {
        if self.loop_task.is_some() {
            return;
        }
        let node = self.node.clone();
        let period = node.inner.election.config().retry_period;
        let (tx, mut rx) = oneshot::channel::<()>();
        let task = tokio::spawn(async move {
            let mut ticker = tokio::time::interval(period);
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            loop {
                tokio::select! {
                    _ = &mut rx => break,
                    _ = ticker.tick() => {
                        if let Err(e) = node.step_election().await {
                            warn!(pod_id = %node.pod_id(), error = %e, "k8s leader election step failed");
                        }
                    }
                }
            }
        });
        self.loop_shutdown = Some(tx);
        self.loop_task = Some(task);
    }

    /// Gracefully stop the election loop, resign leadership if held, and shut down the internal
    /// HTTP RPC server.
    pub async fn shutdown(mut self) {
        if let Some(tx) = self.loop_shutdown.take() {
            let _ = tx.send(());
        }
        if let Some(task) = self.loop_task.take() {
            let _ = task.await;
        }
        let _ = self.node.resign_leadership().await;
        dse_engine::ops_metrics::clear_leader(self.node.inner.mode, self.node.pod_id());
        if let Some(tx) = self.http_shutdown.take() {
            let _ = tx.send(());
        }
        let _ = self.http_task.await;
    }

    /// Abruptly stop the node's HTTP server & election loop WITHOUT resigning the Kubernetes
    /// `Lease` — useful in tests to simulate a pod crash or hard partition.
    pub async fn crash_without_resign(mut self) {
        if let Some(tx) = self.loop_shutdown.take() {
            let _ = tx.send(());
        }
        if let Some(task) = self.loop_task.take() {
            let _ = task.await;
        }
        if let Some(st) = self.node.inner.leader_state.write().await.take() {
            st.mark_stepped_down();
        }
        dse_engine::ops_metrics::clear_leader(self.node.inner.mode, self.node.pod_id());
        if let Some(tx) = self.http_shutdown.take() {
            let _ = tx.send(());
        }
        let _ = self.http_task.await;
    }
}

impl K8sCoordNode {
    /// Start a pod node using the real system wall clock, resolving the internal RPC shared
    /// secret from `secrets`.
    pub async fn start(
        cfg: K8sCoordConfig,
        client: Client,
        state_store: Arc<dyn StateStore>,
        table_lister: Arc<dyn CheckpointTableLister>,
        secrets: Arc<dyn SecretProvider>,
    ) -> Result<(Self, NodeHandle)> {
        Self::start_with_clock(
            cfg,
            client,
            state_store,
            table_lister,
            secrets,
            Arc::new(SystemWallClock::new()),
        )
        .await
    }

    /// Start a pod node with an injectable [`WallClock`] for deterministic tests, resolving the
    /// internal RPC shared secret from `secrets`.
    pub async fn start_with_clock(
        cfg: K8sCoordConfig,
        client: Client,
        state_store: Arc<dyn StateStore>,
        table_lister: Arc<dyn CheckpointTableLister>,
        secrets: Arc<dyn SecretProvider>,
        clock: Arc<dyn WallClock>,
    ) -> Result<(Self, NodeHandle)> {
        Self::start_backend(
            cfg,
            Backend::Kube(client),
            state_store,
            table_lister,
            secrets,
            clock,
        )
        .await
    }

    pub async fn start_s3(
        cfg: K8sCoordConfig,
        op: opendal::Operator,
        state_store: Arc<dyn StateStore>,
        table_lister: Arc<dyn CheckpointTableLister>,
        secrets: Arc<dyn SecretProvider>,
    ) -> Result<(Self, NodeHandle)> {
        Self::start_s3_with_clock(
            cfg,
            op,
            state_store,
            table_lister,
            secrets,
            Arc::new(SystemWallClock::new()),
        )
        .await
    }

    /// Start with S3 election and an injected clock for deterministic takeover tests.
    pub async fn start_s3_with_clock(
        cfg: K8sCoordConfig,
        op: opendal::Operator,
        state_store: Arc<dyn StateStore>,
        table_lister: Arc<dyn CheckpointTableLister>,
        secrets: Arc<dyn SecretProvider>,
        clock: Arc<dyn WallClock>,
    ) -> Result<(Self, NodeHandle)> {
        Self::start_backend(
            cfg,
            Backend::S3(op),
            state_store,
            table_lister,
            secrets,
            clock,
        )
        .await
    }

    async fn start_backend(
        mut cfg: K8sCoordConfig,
        backend: Backend,
        state_store: Arc<dyn StateStore>,
        table_lister: Arc<dyn CheckpointTableLister>,
        secrets: Arc<dyn SecretProvider>,
        clock: Arc<dyn WallClock>,
    ) -> Result<(Self, NodeHandle)> {
        if cfg.pod_id.trim().is_empty() {
            return Err(Error::InvalidInput("pod_id must not be empty".into()));
        }
        if cfg.bind_addr.trim().is_empty() {
            return Err(Error::InvalidInput("bind_addr must not be empty".into()));
        }
        if cfg.rpc_secret_ref.trim().is_empty() {
            return Err(Error::InvalidInput(
                "rpc_secret_ref must not be empty".into(),
            ));
        }

        // Resolve shared secret from SecretProvider before binding or accepting traffic;
        // never log the returned value.
        let raw_secret = secrets.resolve(&cfg.rpc_secret_ref).await?;
        let shared_secret = SharedSecret::new(raw_secret)?;

        let listener = TcpListener::bind(&cfg.bind_addr)
            .await
            .map_err(|e| Error::Backend(format!("bind internal RPC {}: {e}", cfg.bind_addr)))?;
        let bound_addr = listener
            .local_addr()
            .map_err(|e| Error::Backend(format!("read bound local_addr: {e}")))?;
        let listen_addr = cfg
            .advertise_addr
            .clone()
            .unwrap_or_else(|| format!("http://{bound_addr}"));
        cfg.lease.leader_addr = Some(listen_addr.clone());

        let mode = if matches!(&backend, Backend::S3(_)) {
            "s3"
        } else {
            LEADER_METRIC_MODE
        };
        let election: Arc<dyn Election> = match backend {
            Backend::Kube(client) => Arc::new(K8sLeaseElection::with_clock(
                client,
                cfg.lease.clone(),
                clock.clone(),
            )?),
            Backend::S3(op) => {
                Arc::new(crate::s3::S3Election::new(op, cfg.lease.clone(), clock.clone()).await?)
            }
        };
        let leader_state = Arc::new(RwLock::new(None));
        let config_target: ConfigTargetSlot = Arc::new(RwLock::new(None));
        let console_target: ConsoleTargetSlot = Arc::new(RwLock::new(None));

        let rpc_router = build_internal_router(RpcServerState {
            pod_id: cfg.pod_id.clone(),
            shared_secret: shared_secret.clone(),
            leader_state: Arc::clone(&leader_state),
            config_target: Arc::clone(&config_target),
            console_target: Arc::clone(&console_target),
        });
        let (http_tx, http_rx) = oneshot::channel::<()>();
        let http_task = tokio::spawn(async move {
            let _ = axum::serve(listener, rpc_router)
                .with_graceful_shutdown(async {
                    let _ = http_rx.await;
                })
                .await;
        });

        let node = Self {
            inner: Arc::new(NodeInner {
                pod_id: cfg.pod_id,
                listen_addr,
                election,
                election_step: tokio::sync::Mutex::new(()),
                mode,
                state_store,
                table_lister,
                clock,
                leader_state,
                cached_leader: RwLock::new(None),
                leader_refresh: tokio::sync::Mutex::new(None),
                min_observed_term: AtomicU64::new(0),
                rpc: RpcClient::new(shared_secret),
                config_target,
                console_target,
                takeover: RwLock::new(None),
                held: std::sync::Mutex::new(HashMap::new()),
            }),
        };

        let handle = NodeHandle {
            node: node.clone(),
            bound_addr,
            http_shutdown: Some(http_tx),
            http_task,
            loop_shutdown: None,
            loop_task: None,
        };
        Ok((node, handle))
    }

    pub fn pod_id(&self) -> &str {
        &self.inner.pod_id
    }

    /// Wrap this pod's `ConfigStore` backend so writes are routed through the leader.
    ///
    /// Reads go to `backend` directly. `put` runs on the active leader, which applies it to
    /// its own backend under one process-wide mutex (re-checking under the mutex that it is
    /// still the leader for the same term); followers forward it over the authenticated,
    /// term-fenced internal RPC. A write that cannot find a leader fails with `Busy`.
    /// The backend given here is also the one this pod applies routed writes to while it leads.
    pub async fn leader_routed_config_store(
        &self,
        backend: Arc<dyn ConfigStore>,
    ) -> LeaderRoutedConfigStore {
        *self.inner.config_target.write().await =
            Some(Arc::new(ConfigWriteTarget::new(Arc::clone(&backend))));
        LeaderRoutedConfigStore::new(self.clone(), backend)
    }

    /// Leader-routed console stores (audit, sessions, API tokens, approvals) over `backends`:
    /// reads stay local, writes are applied by the active leader to its own backends. Every
    /// pod that may lead must register its backends this way, like the config store.
    pub async fn leader_routed_console_stores(
        &self,
        backends: ConsoleBackends,
    ) -> RoutedConsoleStores {
        *self.inner.console_target.write().await =
            Some(Arc::new(ConsoleWriteTarget::new(backends.clone())));
        RoutedConsoleStores::new(self.clone(), backends)
    }

    pub(crate) async fn console_target(&self) -> Option<Arc<ConsoleWriteTarget>> {
        self.inner.console_target.read().await.clone()
    }

    /// The write target registered by [`Self::leader_routed_config_store`].
    pub(crate) async fn config_target(&self) -> Option<Arc<ConfigWriteTarget>> {
        self.inner.config_target.read().await.clone()
    }

    pub fn listen_addr(&self) -> &str {
        &self.inner.listen_addr
    }

    pub fn election(&self) -> &dyn Election {
        self.inner.election.as_ref()
    }

    /// Highest Kubernetes `Lease` transition number observed by this node.
    pub fn observed_term(&self) -> u64 {
        self.inner.min_observed_term.load(Ordering::Acquire)
    }

    fn record_term(&self, term: u64) {
        self.inner
            .min_observed_term
            .fetch_max(term, Ordering::AcqRel);
    }

    /// True if this pod currently considers itself the active leader.
    pub async fn is_leader(&self) -> bool {
        self.active_local_leader().await.is_some()
    }

    /// Return the active leader's current fencing token offset (if this pod is leader).
    pub async fn leader_token_offset(&self) -> Option<FencingToken> {
        self.active_local_leader().await.map(|s| s.token_offset())
    }

    /// Current checkpoints of the tracked tables, read from [`StateStore`] on demand when
    /// this pod is leader (the leader no longer keeps the ones it saw at takeover).
    pub async fn recovered_checkpoints(&self) -> Option<BTreeMap<String, Checkpoint>> {
        let leader = self.active_local_leader().await?;
        leader.recovered_checkpoints().await.ok()
    }

    async fn active_local_leader(&self) -> Option<Arc<LeaderMemoryState>> {
        let current = self.inner.leader_state.read().await.clone()?;
        if current.is_active().await {
            Some(current)
        } else {
            current.mark_stepped_down();
            *self.inner.leader_state.write().await = None;
            None
        }
    }

    async fn step_down_local(&self) {
        if let Some(old) = self.inner.leader_state.write().await.take() {
            old.mark_stepped_down();
        }
    }

    /// Execute one leadership campaign/renewal step, then publish `dse_leader{mode="k8s"}` and
    /// `dse_leader_term{mode="k8s"}` for this pod (an error counts as "not leader" unless the
    /// pod still holds an active leadership).
    pub async fn step_election(&self) -> Result<ElectionStep> {
        let mut res = self.step_election_inner().await;
        if matches!(res, Ok(ElectionStep::Leader { .. })) {
            self.publish_leader_metric(true).await;
            if let Err(e) = self.drive_takeover().await {
                res = Err(e);
            }
        }
        let leader = match &res {
            Ok(ElectionStep::Leader { .. }) | Err(_) => self.is_leader().await,
            Ok(_) => false,
        };
        self.publish_leader_metric(leader).await;
        res
    }

    async fn publish_leader_metric(&self, is_leader: bool) {
        let snapshot_loading = is_leader
            && matches!(
                self.takeover_phase().await,
                Some(crate::leader_state::TakeoverPhase::Loading { .. })
            );
        dse_engine::ops_metrics::set_leader_with_snapshot_loading(
            self.inner.mode,
            &self.inner.pod_id,
            is_leader,
            self.observed_term(),
            snapshot_loading,
        );
    }

    async fn step_election_inner(&self) -> Result<ElectionStep> {
        let _step = self.inner.election_step.lock().await;
        let cfg = self.inner.election.config().clone();
        // Do not extend local authority beyond the lease because an object
        // store response or rebuilding checkpoint state was delayed.
        let started = self.inner.clock.now_utc();
        let too_late = || {
            self.inner.clock.now_utc() - started
                >= chrono::Duration::from_std(cfg.lease_duration - cfg.renew_deadline)
                    .unwrap_or_default()
        };

        let current = self.inner.leader_state.read().await.clone();
        if let Some(current) = current {
            if !current.is_active().await {
                debug!(pod_id = %self.inner.pod_id, "leader renew_deadline exceeded; stepping down");
                self.step_down_local().await;
                return self.inspect_as_follower().await;
            }
            match self
                .inner
                .election
                .renew(current.leader_lease(), cfg.lease_duration)
                .await
            {
                Ok(()) if too_late() => {
                    self.step_down_local().await;
                    return self.inspect_as_follower().await;
                }
                Ok(()) => {
                    current
                        .record_renewal(cfg.renew_deadline, cfg.lease_duration)
                        .await;
                    return Ok(ElectionStep::Leader {
                        token: current.leader_lease().token,
                        token_offset: current.token_offset(),
                    });
                }
                Err(Error::StaleToken) => {
                    warn!(pod_id = %self.inner.pod_id, "lost K8s lease token on renew; stepping down");
                    self.step_down_local().await;
                    return self.inspect_as_follower().await;
                }
                Err(e) => {
                    if !current.is_active().await {
                        warn!(pod_id = %self.inner.pod_id, error = %e, "renew failed past deadline; stepping down");
                        self.step_down_local().await;
                    }
                    return Err(e);
                }
            }
        }

        // Currently follower: campaign for the K8s Lease
        if let Some(lease) = self
            .inner
            .election
            .campaign(&self.inner.pod_id, cfg.lease_duration)
            .await?
        {
            let rebuilt = match LeaderMemoryState::rebuild(
                lease.clone(),
                self.inner.clock.clone(),
                Arc::clone(&self.inner.state_store),
                Arc::clone(&self.inner.table_lister),
                cfg.renew_deadline,
                cfg.lease_duration,
            )
            .await
            {
                Ok(state) => state.with_election(self.inner.election.clone()),
                Err(e) => {
                    warn!(
                        pod_id = %self.inner.pod_id,
                        token = lease.token,
                        error = %e,
                        "takeover initialization failed; resigning acquired election lease"
                    );
                    if let Err(resign_err) = self.inner.election.resign(&lease).await {
                        warn!(
                            pod_id = %self.inner.pod_id,
                            token = lease.token,
                            error = %resign_err,
                            "resigning election lease after takeover initialization failure failed"
                        );
                    }
                    return Err(e);
                }
            };
            if too_late() {
                warn!(
                    pod_id = %self.inner.pod_id,
                    token = lease.token,
                    "takeover initialization exceeded campaign budget; resigning acquired election lease"
                );
                if let Err(resign_err) = self.inner.election.resign(&lease).await {
                    warn!(
                        pod_id = %self.inner.pod_id,
                        token = lease.token,
                        error = %resign_err,
                        "resigning election lease after campaign budget exceeded failed"
                    );
                }
                return self.inspect_as_follower().await;
            }
            if self.inner.takeover.read().await.is_some() {
                rebuilt.hold_for_takeover().await;
            }
            let term = rebuilt.leader_term();
            let token_offset = rebuilt.token_offset();
            self.record_term(term);
            *self.inner.leader_state.write().await = Some(Arc::new(rebuilt));
            *self.inner.cached_leader.write().await = Some(CachedLeader {
                addr: self.inner.listen_addr.clone(),
                term,
            });
            return Ok(ElectionStep::Leader {
                token: lease.token,
                token_offset,
            });
        }

        self.inspect_as_follower().await
    }

    /// Configure durable queue admission and takeover before starting the election loop.
    /// A node without these settings provides only process-local coordination.
    pub async fn configure_takeover(&self, settings: TakeoverSettings) {
        *self.inner.takeover.write().await = Some(settings);
        let _ = self.drive_takeover().await;
    }

    /// Current takeover phase of this pod's leadership, if it leads.
    pub async fn takeover_phase(&self) -> Option<crate::leader_state::TakeoverPhase> {
        let st = self.inner.leader_state.read().await.clone()?;
        Some(st.phase().await)
    }

    async fn drive_takeover(&self) -> Result<()> {
        let Some(settings) = self.inner.takeover.read().await.clone() else {
            return Ok(());
        };
        let Some(st) = self.inner.leader_state.read().await.clone() else {
            return Ok(());
        };
        if let Err(e) = st.drive_takeover(&settings).await {
            self.step_down_local().await;
            *self.inner.cached_leader.write().await = None;
            return Err(e);
        }
        Ok(())
    }

    fn held_work(&self, key: &str) -> Option<HeldWork> {
        self.inner.held.lock().ok()?.get(key).cloned()
    }

    fn forget_work(&self, key: &str) {
        if let Ok(mut h) = self.inner.held.lock() {
            h.remove(key);
        }
    }

    /// Report a held item to the current leader (see [`LeaderMemoryState::work_resubmit`]).
    async fn resubmit_work(&self, held: HeldWork, lease: &Lease, ttl: Duration) -> Result<()> {
        let ms = ttl_ms(ttl)?;
        let l = lease.clone();
        let split = held.split.clone();
        self.route_op(
            |st| {
                let l = l.clone();
                let split = split.clone();
                async move { st.work_resubmit(split, &l, ttl).await }
            },
            |rpc, addr, term| {
                let l = l.clone();
                let split = split.clone();
                async move {
                    let resp_term = rpc
                        .post_void(
                            &addr,
                            "/internal/v1/work/resubmit",
                            term,
                            &WorkResubmitReq {
                                split,
                                lease: l.into(),
                                ttl_ms: ms,
                            },
                        )
                        .await?;
                    Ok(((), resp_term))
                }
            },
        )
        .await?;
        let term = self.observed_term();
        if let Ok(mut h) = self.inner.held.lock()
            && let Some(w) = h.get_mut(&lease.key)
        {
            w.resubmitted_term = term;
        }
        debug!(pod_id = %self.inner.pod_id, key = %lease.key, term, "resubmitted held work item");
        Ok(())
    }

    /// Explicitly resign leadership (used during graceful shutdown or controlled handover).
    pub async fn resign_leadership(&self) -> Result<()> {
        let _step = self.inner.election_step.lock().await;
        // Clean step-down: leave a snapshot for the next leader.
        let settings = self.inner.takeover.read().await.clone();
        let current = self.inner.leader_state.read().await.clone();
        if let (Some(settings), Some(current)) = (settings, current)
            && current.is_active().await
            && let Err(e) = current.save_snapshot(&settings).await
        {
            warn!(pod_id = %self.inner.pod_id, error = %e, "leader snapshot on step-down failed");
        }
        let Some(current) = self.inner.leader_state.write().await.take() else {
            return Ok(());
        };
        current.mark_stepped_down();
        let _config = current.config_write.lock().await;
        let _console = current.console_write.lock().await;
        self.publish_leader_metric(false).await;
        *self.inner.cached_leader.write().await = None;
        self.inner.election.resign(current.leader_lease()).await
    }

    async fn inspect_as_follower(&self) -> Result<ElectionStep> {
        let Some(rec) = self.inner.election.inspect_leader().await? else {
            *self.inner.cached_leader.write().await = None;
            return Ok(ElectionStep::NoLeader);
        };
        if !rec.active {
            *self.inner.cached_leader.write().await = None;
            return Ok(ElectionStep::NoLeader);
        }
        self.record_term(rec.lease_transitions);
        *self.inner.cached_leader.write().await =
            rec.leader_addr.as_ref().map(|addr| CachedLeader {
                addr: addr.clone(),
                term: rec.lease_transitions,
            });
        Ok(ElectionStep::Follower {
            leader_id: rec.holder_identity,
            leader_addr: rec.leader_addr,
            token: rec.token,
        })
    }

    /// Re-read the leader record for routing, at most once per [`LEADER_REFRESH_FLOOR`] per
    /// pod. Concurrent callers wait for one read and share its result; callers inside the
    /// floor with no usable cached leader fail fast with a retryable backend error.
    async fn refresh_leader(&self) -> Result<CachedLeader> {
        let mut last = self.inner.leader_refresh.lock().await;
        let now = self.inner.clock.now_utc();
        // A clock that stepped backwards counts as elapsed.
        let recent = last.is_some_and(|at| {
            now >= at && (now - at).to_std().is_ok_and(|d| d < LEADER_REFRESH_FLOOR)
        });
        if recent {
            if let Some(cached) = self.inner.cached_leader.read().await.clone()
                && cached.addr != self.inner.listen_addr
                && cached.term >= self.observed_term()
            {
                // Another caller refreshed while this one waited.
                return Ok(cached);
            }
            return Err(Error::Backend(
                "no active leader available (leader record re-read recently)".into(),
            ));
        }
        *last = Some(now);
        self.read_leader_record().await
    }

    async fn read_leader_record(&self) -> Result<CachedLeader> {
        let rec = self
            .inner
            .election
            .inspect_leader()
            .await?
            .filter(|r| r.active);
        let Some(LeaderRecord {
            leader_addr: Some(addr),
            lease_transitions,
            ..
        }) = rec
        else {
            *self.inner.cached_leader.write().await = None;
            return Err(Error::Backend(
                "no active leader with advertised address".into(),
            ));
        };
        let min_term = self.observed_term();
        if lease_transitions < min_term {
            *self.inner.cached_leader.write().await = None;
            return Err(Error::StaleToken);
        }
        self.record_term(lease_transitions);
        let target = CachedLeader {
            addr,
            term: lease_transitions,
        };
        *self.inner.cached_leader.write().await = Some(target.clone());
        Ok(target)
    }

    async fn resolve_leader(&self) -> Result<CachedLeader> {
        if let Some(cached) = self.inner.cached_leader.read().await.clone()
            && cached.addr != self.inner.listen_addr
            && cached.term >= self.observed_term()
        {
            return Ok(cached);
        }
        self.refresh_leader().await
    }

    /// Execute a coordination operation locally if this pod is the active leader, or forward over
    /// the authenticated, term-fenced internal HTTP API (with one automatic leader-rediscovery
    /// retry on `503 NotLeader` or `StaleTerm`).
    pub(crate) async fn route_op<T, LocalF, LocalFut, RemoteF, RemoteFut>(
        &self,
        local_op: LocalF,
        remote_op: RemoteF,
    ) -> Result<T>
    where
        LocalF: Fn(Arc<LeaderMemoryState>) -> LocalFut,
        LocalFut: std::future::Future<Output = std::result::Result<T, LeaderOpError>>,
        RemoteF: Fn(RpcClient, String, u64) -> RemoteFut,
        RemoteFut: std::future::Future<Output = std::result::Result<(T, u64), LeaderOpError>>,
    {
        if let Some(st) = self.active_local_leader().await {
            match local_op(st).await {
                Ok(v) => return Ok(v),
                Err(LeaderOpError::Core(e)) => return Err(e),
                Err(LeaderOpError::Unauthorized) => {
                    return Err(Error::Backend("internal RPC authentication failed".into()));
                }
                Err(LeaderOpError::StaleTerm { .. }) => return Err(Error::StaleToken),
                Err(LeaderOpError::NotLeader) => {
                    self.step_down_local().await;
                }
            }
        }

        let mut last_stale_term = false;
        for attempt in 0..2 {
            let target = if attempt == 0 {
                self.resolve_leader().await?
            } else {
                self.refresh_leader().await?
            };

            if target.addr == self.inner.listen_addr {
                if let Some(st) = self.active_local_leader().await {
                    match local_op(st).await {
                        Ok(v) => return Ok(v),
                        Err(LeaderOpError::Core(e)) => return Err(e),
                        Err(LeaderOpError::Unauthorized) => {
                            return Err(Error::Backend(
                                "internal RPC authentication failed".into(),
                            ));
                        }
                        Err(LeaderOpError::StaleTerm { .. }) => return Err(Error::StaleToken),
                        Err(LeaderOpError::NotLeader) => {
                            self.step_down_local().await;
                            continue;
                        }
                    }
                }
                *self.inner.cached_leader.write().await = None;
                continue;
            }

            let expected_term = target.term.max(self.observed_term());
            match remote_op(self.inner.rpc.clone(), target.addr, expected_term).await {
                Ok((v, resp_term)) => {
                    self.record_term(resp_term);
                    return Ok(v);
                }
                Err(LeaderOpError::Core(e)) => return Err(e),
                Err(LeaderOpError::Unauthorized) => {
                    return Err(Error::Backend("internal RPC authentication failed".into()));
                }
                Err(LeaderOpError::StaleTerm { observed, .. }) => {
                    if observed > expected_term {
                        self.record_term(observed);
                    }
                    last_stale_term = true;
                    *self.inner.cached_leader.write().await = None;
                }
                Err(LeaderOpError::NotLeader) => {
                    *self.inner.cached_leader.write().await = None;
                }
            }
        }

        if last_stale_term {
            Err(Error::StaleToken)
        } else {
            Err(Error::Backend(
                "no active leader available for coordination RPC".into(),
            ))
        }
    }
}

fn ttl_ms(ttl: Duration) -> Result<u64> {
    if ttl.is_zero() {
        return Err(Error::InvalidInput("TTL must be positive".into()));
    }
    u64::try_from(ttl.as_millis().max(1)).map_err(|_| Error::Overflow)
}

#[async_trait]
impl LeaderElection for K8sCoordNode {
    async fn campaign(&self, owner: &str, ttl: Duration) -> Result<Option<Lease>> {
        self.inner.election.campaign(owner, ttl).await
    }

    async fn renew(&self, lease: &Lease, ttl: Duration) -> Result<()> {
        self.inner.election.renew(lease, ttl).await
    }

    async fn resign(&self, lease: &Lease) -> Result<()> {
        self.inner.election.resign(lease).await
    }
}

#[async_trait]
impl LeaseStore for K8sCoordNode {
    async fn acquire(&self, key: &str, owner: &str, ttl: Duration) -> Result<Option<Lease>> {
        let ms = ttl_ms(ttl)?;
        let key_s = key.to_string();
        let owner_s = owner.to_string();
        self.route_op(
            |st| {
                let k = key_s.clone();
                let o = owner_s.clone();
                async move { st.lease_acquire(&k, &o, ttl).await }
            },
            |rpc, addr, term| {
                let k = key_s.clone();
                let o = owner_s.clone();
                async move {
                    let (res, resp_term): (Option<WireLease>, u64) = rpc
                        .post_json(
                            &addr,
                            "/internal/v1/lease/acquire",
                            term,
                            &LeaseAcquireReq {
                                key: k,
                                owner: o,
                                ttl_ms: ms,
                            },
                        )
                        .await?;
                    Ok((res.map(Lease::from), resp_term))
                }
            },
        )
        .await
    }

    async fn renew(&self, lease: &Lease, ttl: Duration) -> Result<()> {
        let ms = ttl_ms(ttl)?;
        let l = lease.clone();
        self.route_op(
            |st| {
                let l = l.clone();
                async move { st.lease_renew(&l, ttl).await }
            },
            |rpc, addr, term| {
                let l = l.clone();
                async move {
                    let resp_term = rpc
                        .post_void(
                            &addr,
                            "/internal/v1/lease/renew",
                            term,
                            &LeaseRenewReq {
                                lease: l.into(),
                                ttl_ms: ms,
                            },
                        )
                        .await?;
                    Ok(((), resp_term))
                }
            },
        )
        .await
    }

    async fn release(&self, lease: &Lease) -> Result<()> {
        let l = lease.clone();
        self.route_op(
            |st| {
                let l = l.clone();
                async move { st.lease_release(&l).await }
            },
            |rpc, addr, term| {
                let l = l.clone();
                async move {
                    let resp_term = rpc
                        .post_void(
                            &addr,
                            "/internal/v1/lease/release",
                            term,
                            &LeaseOnlyReq { lease: l.into() },
                        )
                        .await?;
                    Ok(((), resp_term))
                }
            },
        )
        .await
    }
}

#[async_trait]
impl WorkQueue for K8sCoordNode {
    async fn enqueue(&self, split: Split) -> Result<()> {
        self.route_op(
            |st| {
                let s = split.clone();
                async move { st.work_enqueue(s).await }
            },
            |rpc, addr, term| {
                let s = split.clone();
                async move {
                    let resp_term = rpc
                        .post_void(
                            &addr,
                            "/internal/v1/work/enqueue",
                            term,
                            &WorkEnqueueReq { split: s },
                        )
                        .await?;
                    Ok(((), resp_term))
                }
            },
        )
        .await
    }

    async fn lease(&self, worker: &str, n: usize, ttl: Duration) -> Result<Vec<LeasedSplit>> {
        let ms = ttl_ms(ttl)?;
        let w = worker.to_string();
        self.route_op(
            |st| {
                let w = w.clone();
                async move { st.work_lease(&w, n, ttl).await }
            },
            |rpc, addr, term| {
                let w = w.clone();
                async move {
                    let (res, resp_term): (Vec<WireLeasedSplit>, u64) = rpc
                        .post_json(
                            &addr,
                            "/internal/v1/work/lease",
                            term,
                            &WorkLeaseReq {
                                worker: w,
                                n,
                                ttl_ms: ms,
                            },
                        )
                        .await?;
                    Ok((res.into_iter().map(LeasedSplit::from).collect(), resp_term))
                }
            },
        )
        .await
        .inspect(|items: &Vec<LeasedSplit>| {
            if let Ok(mut h) = self.inner.held.lock() {
                for it in items {
                    h.insert(
                        it.lease.key.clone(),
                        HeldWork {
                            split: it.split.clone(),
                            resubmitted_term: 0,
                        },
                    );
                }
            }
        })
    }

    async fn renew(&self, lease: &Lease, ttl: Duration) -> Result<()> {
        // A lease from an older leader is resubmitted to the current one, which adopts it.
        let held = self.held_work(&lease.key);
        let lease_term = token_term(lease.token);
        if let Some(h) = &held
            && lease_term < self.observed_term()
            && h.resubmitted_term < self.observed_term()
        {
            return self.resubmit_work(h.clone(), lease, ttl).await;
        }
        match self.renew_work_plain(lease, ttl).await {
            Err(Error::StaleToken) if held.is_some() && lease_term < self.observed_term() => {
                self.resubmit_work(held.expect("checked"), lease, ttl).await
            }
            r => r,
        }
    }

    async fn complete(&self, lease: &Lease) -> Result<()> {
        let r = self.complete_work(lease).await;
        self.forget_work(&lease.key);
        r
    }

    async fn fail(&self, lease: &Lease, retryable: bool) -> Result<()> {
        let r = self.fail_work(lease, retryable, None).await;
        self.forget_work(&lease.key);
        r
    }

    async fn fail_with_reason(
        &self,
        lease: &Lease,
        retryable: bool,
        reason: Option<&str>,
    ) -> Result<()> {
        let r = self.fail_work(lease, retryable, reason).await;
        self.forget_work(&lease.key);
        r
    }

    async fn rerun(&self, split_id: u64) -> Result<()> {
        self.route_op(
            |st| async move { st.work_rerun(split_id).await },
            |rpc, addr, term| async move {
                let resp_term = rpc
                    .post_void(
                        &addr,
                        "/internal/v1/work/rerun",
                        term,
                        &WorkRerunReq { split_id },
                    )
                    .await?;
                Ok(((), resp_term))
            },
        )
        .await
    }

    async fn item_state(&self, split_id: u64) -> Result<Option<WorkItemState>> {
        self.route_op(
            |st| async move { st.work_item_state(split_id).await },
            |rpc, addr, term| async move {
                let (res, resp_term): (WorkItemStateResp, u64) = rpc
                    .post_json(
                        &addr,
                        "/internal/v1/work/state",
                        term,
                        &WorkItemStateReq { split_id },
                    )
                    .await?;
                Ok((res.state, resp_term))
            },
        )
        .await
    }

    async fn cancel_pending(&self, split_id: u64, reason: &str) -> Result<bool> {
        let reason = reason.to_string();
        self.route_op(
            |st| {
                let reason = reason.clone();
                async move { st.work_cancel_pending(split_id, &reason).await }
            },
            |rpc, addr, term| {
                let reason = reason.clone();
                async move {
                    let (res, resp_term): (WorkCancelPendingResp, u64) = rpc
                        .post_json(
                            &addr,
                            "/internal/v1/work/cancel-pending",
                            term,
                            &WorkCancelPendingReq { split_id, reason },
                        )
                        .await?;
                    Ok((res.cancelled, resp_term))
                }
            },
        )
        .await
    }
}

impl K8sCoordNode {
    async fn renew_work_plain(&self, lease: &Lease, ttl: Duration) -> Result<()> {
        let ms = ttl_ms(ttl)?;
        let l = lease.clone();
        self.route_op(
            |st| {
                let l = l.clone();
                async move { st.work_renew(&l, ttl).await }
            },
            |rpc, addr, term| {
                let l = l.clone();
                async move {
                    let resp_term = rpc
                        .post_void(
                            &addr,
                            "/internal/v1/work/renew",
                            term,
                            &LeaseRenewReq {
                                lease: l.into(),
                                ttl_ms: ms,
                            },
                        )
                        .await?;
                    Ok(((), resp_term))
                }
            },
        )
        .await
    }

    async fn complete_work(&self, lease: &Lease) -> Result<()> {
        let l = lease.clone();
        self.route_op(
            |st| {
                let l = l.clone();
                async move { st.work_complete(&l).await }
            },
            |rpc, addr, term| {
                let l = l.clone();
                async move {
                    let resp_term = rpc
                        .post_void(
                            &addr,
                            "/internal/v1/work/complete",
                            term,
                            &LeaseOnlyReq { lease: l.into() },
                        )
                        .await?;
                    Ok(((), resp_term))
                }
            },
        )
        .await
    }

    async fn fail_work(&self, lease: &Lease, retryable: bool, reason: Option<&str>) -> Result<()> {
        let l = lease.clone();
        let reason_owned = reason.map(str::to_string);
        self.route_op(
            |st| {
                let l = l.clone();
                let reason_owned = reason_owned.clone();
                async move {
                    st.work_fail_with_reason(&l, retryable, reason_owned.as_deref())
                        .await
                }
            },
            |rpc, addr, term| {
                let l = l.clone();
                let reason_owned = reason_owned.clone();
                async move {
                    let resp_term = rpc
                        .post_void(
                            &addr,
                            "/internal/v1/work/fail",
                            term,
                            &WorkFailReq {
                                lease: l.into(),
                                retryable,
                                reason: reason_owned,
                            },
                        )
                        .await?;
                    Ok(((), resp_term))
                }
            },
        )
        .await
    }
}

#[async_trait]
impl TriggerDedup for K8sCoordNode {
    async fn claim(&self, schedule: &str, fire_at: DateTime<Utc>) -> Result<bool> {
        let sched = schedule.to_string();
        self.route_op(
            |st| {
                let s = sched.clone();
                async move { st.trigger_claim(&s, fire_at).await }
            },
            |rpc, addr, term| {
                let s = sched.clone();
                async move {
                    let (resp, resp_term): (TriggerClaimResp, u64) = rpc
                        .post_json(
                            &addr,
                            "/internal/v1/trigger/claim",
                            term,
                            &TriggerClaimReq {
                                schedule: s,
                                fire_at,
                            },
                        )
                        .await?;
                    Ok((resp.claimed, resp_term))
                }
            },
        )
        .await
    }
}

#[async_trait]
impl ConcurrencyLimiter for K8sCoordNode {
    async fn acquire(
        &self,
        scope: &str,
        owner: &str,
        limit: usize,
        ttl: Duration,
    ) -> Result<Option<Lease>> {
        let ms = ttl_ms(ttl)?;
        let sc = scope.to_string();
        let ow = owner.to_string();
        self.route_op(
            |st| {
                let sc = sc.clone();
                let ow = ow.clone();
                async move { st.limit_acquire(&sc, &ow, limit, ttl).await }
            },
            |rpc, addr, term| {
                let sc = sc.clone();
                let ow = ow.clone();
                async move {
                    let (res, resp_term): (Option<WireLease>, u64) = rpc
                        .post_json(
                            &addr,
                            "/internal/v1/limit/acquire",
                            term,
                            &LimitAcquireReq {
                                scope: sc,
                                owner: ow,
                                limit,
                                ttl_ms: ms,
                            },
                        )
                        .await?;
                    Ok((res.map(Lease::from), resp_term))
                }
            },
        )
        .await
    }

    async fn renew(&self, lease: &Lease, ttl: Duration) -> Result<()> {
        let ms = ttl_ms(ttl)?;
        let l = lease.clone();
        self.route_op(
            |st| {
                let l = l.clone();
                async move { st.limit_renew(&l, ttl).await }
            },
            |rpc, addr, term| {
                let l = l.clone();
                async move {
                    let resp_term = rpc
                        .post_void(
                            &addr,
                            "/internal/v1/limit/renew",
                            term,
                            &LeaseRenewReq {
                                lease: l.into(),
                                ttl_ms: ms,
                            },
                        )
                        .await?;
                    Ok(((), resp_term))
                }
            },
        )
        .await
    }

    async fn release(&self, lease: &Lease) -> Result<()> {
        let l = lease.clone();
        self.route_op(
            |st| {
                let l = l.clone();
                async move { st.limit_release(&l).await }
            },
            |rpc, addr, term| {
                let l = l.clone();
                async move {
                    let resp_term = rpc
                        .post_void(
                            &addr,
                            "/internal/v1/limit/release",
                            term,
                            &LeaseOnlyReq { lease: l.into() },
                        )
                        .await?;
                    Ok(((), resp_term))
                }
            },
        )
        .await
    }
}

#[async_trait]
impl WorkerRegistry for K8sCoordNode {
    async fn register(&self, info: &WorkerInfo, ttl: Duration) -> Result<()> {
        let ms = ttl_ms(ttl)?;
        let inf = info.clone();
        self.route_op(
            |st| {
                let inf = inf.clone();
                async move { st.worker_register(&inf, ttl).await }
            },
            |rpc, addr, term| {
                let inf = inf.clone();
                async move {
                    let resp_term = rpc
                        .post_void(
                            &addr,
                            "/internal/v1/workers/register",
                            term,
                            &WorkerRegisterReq {
                                info: inf,
                                ttl_ms: ms,
                            },
                        )
                        .await?;
                    Ok(((), resp_term))
                }
            },
        )
        .await
    }

    async fn heartbeat(&self, worker_id: &str, ttl: Duration) -> Result<()> {
        let ms = ttl_ms(ttl)?;
        let wid = worker_id.to_string();
        self.route_op(
            |st| {
                let wid = wid.clone();
                async move { st.worker_heartbeat(&wid, ttl).await }
            },
            |rpc, addr, term| {
                let wid = wid.clone();
                async move {
                    let resp_term = rpc
                        .post_void(
                            &addr,
                            "/internal/v1/workers/heartbeat",
                            term,
                            &WorkerHeartbeatReq {
                                worker_id: wid,
                                ttl_ms: ms,
                            },
                        )
                        .await?;
                    Ok(((), resp_term))
                }
            },
        )
        .await
    }

    async fn deregister(&self, worker_id: &str) -> Result<()> {
        let wid = worker_id.to_string();
        self.route_op(
            |st| {
                let wid = wid.clone();
                async move { st.worker_deregister(&wid).await }
            },
            |rpc, addr, term| {
                let wid = wid.clone();
                async move {
                    let resp_term = rpc
                        .post_void(
                            &addr,
                            "/internal/v1/workers/deregister",
                            term,
                            &WorkerDeregisterReq { worker_id: wid },
                        )
                        .await?;
                    Ok(((), resp_term))
                }
            },
        )
        .await
    }

    async fn list_workers(&self) -> Result<Vec<WorkerRecord>> {
        self.route_op(
            |st| async move { st.worker_list().await },
            |rpc, addr, term| async move {
                let (res, resp_term): (Vec<WireWorkerRecord>, u64) =
                    rpc.get_json(&addr, "/internal/v1/workers", term).await?;
                Ok((res.into_iter().map(WorkerRecord::from).collect(), resp_term))
            },
        )
        .await
    }
}

#[async_trait]
impl RuntimeInspector for K8sCoordNode {
    async fn list_work_items(&self, limit: usize) -> Result<Vec<WorkItemInfo>> {
        self.route_op(
            |st| async move { st.inspect_work_items(limit).await },
            |rpc, addr, term| async move {
                let (res, resp_term): (Vec<WireWorkItemInfo>, u64) = rpc
                    .get_json(
                        &addr,
                        &format!("/internal/v1/inspect/work?limit={limit}"),
                        term,
                    )
                    .await?;
                Ok((res.into_iter().map(WorkItemInfo::from).collect(), resp_term))
            },
        )
        .await
    }

    async fn list_active_work_items(&self, limit: usize) -> Result<Vec<WorkItemInfo>> {
        let items = self
            .route_op(
                |st| async move { st.inspect_active_work_items(limit).await },
                |rpc, addr, term| async move {
                    let (res, resp_term): (Vec<WireWorkItemInfo>, u64) = rpc
                        .get_json(
                            &addr,
                            &format!("/internal/v1/inspect/work?limit={limit}&active=true"),
                            term,
                        )
                        .await?;
                    Ok((res.into_iter().map(WorkItemInfo::from).collect(), resp_term))
                },
            )
            .await?;
        // An older leader ignores `active` and returns finished items too.
        Ok(items
            .into_iter()
            .filter(|w| !w.state.is_terminal())
            .collect())
    }

    async fn list_leases(&self, limit: usize) -> Result<Vec<LeaseInfo>> {
        self.route_op(
            |st| async move { st.inspect_leases(limit).await },
            |rpc, addr, term| async move {
                let (res, resp_term): (Vec<WireLeaseInfo>, u64) = rpc
                    .get_json(
                        &addr,
                        &format!("/internal/v1/inspect/leases?limit={limit}"),
                        term,
                    )
                    .await?;
                Ok((res.into_iter().map(LeaseInfo::from).collect(), resp_term))
            },
        )
        .await
    }

    async fn current_leader(&self) -> Result<Option<LeaseInfo>> {
        let rec = self.inner.election.inspect_leader().await?;
        Ok(rec.filter(|r| r.active).map(|r| r.to_lease_info()))
    }

    async fn list_workers(&self) -> Result<Vec<WorkerRecord>> {
        <Self as WorkerRegistry>::list_workers(self).await
    }

    async fn list_checkpoint_tables(&self) -> Result<Vec<String>> {
        self.route_op(
            |st| async move { st.inspect_checkpoint_tables().await },
            |rpc, addr, term| async move {
                rpc.get_json(&addr, "/internal/v1/inspect/checkpoints", term)
                    .await
            },
        )
        .await
    }
}
