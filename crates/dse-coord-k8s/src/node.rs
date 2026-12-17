//! [`K8sCoordNode`] — Pod-level leader-memory coordinator combining:
//! - Kubernetes `Lease` leader election ([`K8sLeaseElection`])
//! - Leader-side in-memory coordination ([`LeaderMemoryState`] reusing `dse-coord-local`)
//! - Internal pod-network HTTP server & follower RPC client ([`crate::rpc`])
//! - Automatic state rebuild & fencing-token bump from [`StateStore`] on leader failover.

use crate::clock::{SystemWallClock, WallClock};
use crate::leader_state::{CheckpointTableLister, LeaderMemoryState, LeaderOpError};
use crate::lease::{K8sLeaseConfig, K8sLeaseElection, LeaderRecord};
use crate::rpc::{
    LeaseAcquireReq, LeaseOnlyReq, LeaseRenewReq, LimitAcquireReq, RpcClient, RpcServerState,
    TriggerClaimReq, TriggerClaimResp, WireLease, WireLeaseInfo, WireLeasedSplit, WireWorkItemInfo,
    WireWorkerRecord, WorkEnqueueReq, WorkFailReq, WorkLeaseReq, WorkerDeregisterReq,
    WorkerHeartbeatReq, WorkerRegisterReq, build_internal_router,
};
use async_trait::async_trait;
use chrono::{DateTime, Utc};
use dse_core::traits::{
    Checkpoint, ConcurrencyLimiter, LeaderElection, Lease, LeaseInfo, LeaseStore, LeasedSplit,
    RuntimeInspector, StateStore, TriggerDedup, WorkItemInfo, WorkQueue, WorkerInfo, WorkerRecord,
    WorkerRegistry,
};
use dse_core::{Error, FencingToken, Result, Split};
use kube::Client;
use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;
use tokio::net::TcpListener;
use tokio::sync::{RwLock, oneshot};
use tracing::{debug, warn};

/// Configuration for a [`K8sCoordNode`] pod instance.
#[derive(Debug, Clone)]
pub struct K8sCoordConfig {
    /// Unique pod identity (e.g. `POD_NAME` from the Kubernetes Downward API).
    pub pod_id: String,
    /// Socket address to bind the internal pod-to-pod HTTP RPC server (use `127.0.0.1:0` in tests).
    pub bind_addr: String,
    /// Optional externally reachable URL to advertise in the K8s Lease annotation
    /// `dse.io/leader-addr`. Defaults to `http://<actual_bound_addr>`.
    pub advertise_addr: Option<String>,
    /// Kubernetes `Lease` election settings (`lease_duration`, `renew_deadline`, `retry_period`).
    pub lease: K8sLeaseConfig,
}

impl K8sCoordConfig {
    pub fn for_local_test(pod_id: impl Into<String>, lease_name: impl Into<String>) -> Self {
        Self {
            pod_id: pod_id.into(),
            bind_addr: "127.0.0.1:0".into(),
            advertise_addr: None,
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

struct NodeInner {
    pod_id: String,
    listen_addr: String,
    election: K8sLeaseElection,
    state_store: Arc<dyn StateStore>,
    table_lister: Arc<dyn CheckpointTableLister>,
    clock: Arc<dyn WallClock>,
    leader_state: Arc<RwLock<Option<Arc<LeaderMemoryState>>>>,
    cached_leader_addr: RwLock<Option<String>>,
    rpc: RpcClient,
}

/// Cloneable handle to a running leader-memory coordination pod.
///
/// Implements [`LeaderElection`], [`LeaseStore`], [`WorkQueue`], [`TriggerDedup`],
/// [`ConcurrencyLimiter`], [`WorkerRegistry`], and [`RuntimeInspector`]. Calls executed on the
/// leader run directly in memory; calls on followers transparently forward over the internal HTTP
/// API to the current leader's advertised pod URL.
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
        if let Some(tx) = self.http_shutdown.take() {
            let _ = tx.send(());
        }
        let _ = self.http_task.await;
    }
}

impl K8sCoordNode {
    /// Start a pod node using the real system wall clock.
    pub async fn start(
        cfg: K8sCoordConfig,
        client: Client,
        state_store: Arc<dyn StateStore>,
        table_lister: Arc<dyn CheckpointTableLister>,
    ) -> Result<(Self, NodeHandle)> {
        Self::start_with_clock(
            cfg,
            client,
            state_store,
            table_lister,
            Arc::new(SystemWallClock::new()),
        )
        .await
    }

    /// Start a pod node with an injectable [`WallClock`] for deterministic tests.
    pub async fn start_with_clock(
        mut cfg: K8sCoordConfig,
        client: Client,
        state_store: Arc<dyn StateStore>,
        table_lister: Arc<dyn CheckpointTableLister>,
        clock: Arc<dyn WallClock>,
    ) -> Result<(Self, NodeHandle)> {
        if cfg.pod_id.trim().is_empty() {
            return Err(Error::InvalidInput("pod_id must not be empty".into()));
        }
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

        let election = K8sLeaseElection::with_clock(client, cfg.lease.clone(), clock.clone())?;
        let leader_state = Arc::new(RwLock::new(None));

        let rpc_router = build_internal_router(RpcServerState {
            pod_id: cfg.pod_id.clone(),
            leader_state: Arc::clone(&leader_state),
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
                state_store,
                table_lister,
                clock,
                leader_state,
                cached_leader_addr: RwLock::new(None),
                rpc: RpcClient::new(),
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

    pub fn listen_addr(&self) -> &str {
        &self.inner.listen_addr
    }

    pub fn election(&self) -> &K8sLeaseElection {
        &self.inner.election
    }

    /// True if this pod currently considers itself the active leader.
    pub async fn is_leader(&self) -> bool {
        self.active_local_leader().await.is_some()
    }

    /// Return the active leader's current fencing token offset (if this pod is leader).
    pub async fn leader_token_offset(&self) -> Option<FencingToken> {
        self.active_local_leader().await.map(|s| s.token_offset())
    }

    /// Return the checkpoints recovered from [`StateStore`] when this pod became leader.
    pub async fn recovered_checkpoints(&self) -> Option<BTreeMap<String, Checkpoint>> {
        self.active_local_leader()
            .await
            .map(|s| s.recovered_checkpoints().clone())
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

    /// Execute one leadership campaign/renewal step.
    ///
    /// - If currently leader: attempts to renew the Kubernetes `Lease`. On `StaleToken`, or if a
    ///   network/API error persists past `renew_deadline`, immediately steps down so this pod
    ///   stops serving leader RPCs before `lease_duration` expires.
    /// - If follower: campaigns for the Kubernetes `Lease`. If won, rebuilds
    ///   [`LeaderMemoryState`] from [`StateStore`] checkpoints and bumps fencing tokens above
    ///   both the K8s Lease token and every persisted checkpoint token.
    pub async fn step_election(&self) -> Result<ElectionStep> {
        let cfg = self.inner.election.config().clone();

        if let Some(current) = self.inner.leader_state.read().await.clone() {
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
            let rebuilt = LeaderMemoryState::rebuild(
                lease.clone(),
                self.inner.clock.clone(),
                Arc::clone(&self.inner.state_store),
                Arc::clone(&self.inner.table_lister),
                cfg.renew_deadline,
                cfg.lease_duration,
            )
            .await?;
            let token_offset = rebuilt.token_offset();
            *self.inner.leader_state.write().await = Some(Arc::new(rebuilt));
            *self.inner.cached_leader_addr.write().await = Some(self.inner.listen_addr.clone());
            return Ok(ElectionStep::Leader {
                token: lease.token,
                token_offset,
            });
        }

        self.inspect_as_follower().await
    }

    /// Explicitly resign leadership (used during graceful shutdown or controlled handover).
    pub async fn resign_leadership(&self) -> Result<()> {
        let Some(current) = self.inner.leader_state.write().await.take() else {
            return Ok(());
        };
        current.mark_stepped_down();
        *self.inner.cached_leader_addr.write().await = None;
        self.inner.election.resign(current.leader_lease()).await
    }

    async fn inspect_as_follower(&self) -> Result<ElectionStep> {
        let Some(rec) = self.inner.election.inspect_leader().await? else {
            *self.inner.cached_leader_addr.write().await = None;
            return Ok(ElectionStep::NoLeader);
        };
        if !rec.active {
            *self.inner.cached_leader_addr.write().await = None;
            return Ok(ElectionStep::NoLeader);
        }
        *self.inner.cached_leader_addr.write().await = rec.leader_addr.clone();
        Ok(ElectionStep::Follower {
            leader_id: rec.holder_identity,
            leader_addr: rec.leader_addr,
            token: rec.token,
        })
    }

    async fn refresh_leader_addr(&self) -> Result<String> {
        let rec = self
            .inner
            .election
            .inspect_leader()
            .await?
            .filter(|r| r.active);
        let Some(LeaderRecord {
            leader_addr: Some(addr),
            ..
        }) = rec
        else {
            *self.inner.cached_leader_addr.write().await = None;
            return Err(Error::Backend(
                "no active leader with advertised address".into(),
            ));
        };
        *self.inner.cached_leader_addr.write().await = Some(addr.clone());
        Ok(addr)
    }

    async fn resolve_leader_addr(&self) -> Result<String> {
        if let Some(addr) = self.inner.cached_leader_addr.read().await.clone()
            && addr != self.inner.listen_addr
        {
            return Ok(addr);
        }
        self.refresh_leader_addr().await
    }

    /// Execute a coordination operation locally if this pod is the active leader, or forward over
    /// internal HTTP to the current leader pod (with one automatic leader-rediscovery retry on
    /// `503 NotLeader` or transport failure).
    async fn route_op<T, LocalF, LocalFut, RemoteF, RemoteFut>(
        &self,
        local_op: LocalF,
        remote_op: RemoteF,
    ) -> Result<T>
    where
        LocalF: Fn(Arc<LeaderMemoryState>) -> LocalFut,
        LocalFut: std::future::Future<Output = std::result::Result<T, LeaderOpError>>,
        RemoteF: Fn(RpcClient, String) -> RemoteFut,
        RemoteFut: std::future::Future<Output = std::result::Result<T, LeaderOpError>>,
    {
        if let Some(st) = self.active_local_leader().await {
            match local_op(st).await {
                Ok(v) => return Ok(v),
                Err(LeaderOpError::Core(e)) => return Err(e),
                Err(LeaderOpError::NotLeader) => {
                    self.step_down_local().await;
                }
            }
        }

        for attempt in 0..2 {
            let addr = if attempt == 0 {
                self.resolve_leader_addr().await?
            } else {
                self.refresh_leader_addr().await?
            };

            // If rediscovery says WE are the leader, check local state directly.
            if addr == self.inner.listen_addr {
                if let Some(st) = self.active_local_leader().await {
                    match local_op(st).await {
                        Ok(v) => return Ok(v),
                        Err(LeaderOpError::Core(e)) => return Err(e),
                        Err(LeaderOpError::NotLeader) => {
                            self.step_down_local().await;
                            continue;
                        }
                    }
                }
                *self.inner.cached_leader_addr.write().await = None;
                continue;
            }

            match remote_op(self.inner.rpc.clone(), addr).await {
                Ok(v) => return Ok(v),
                Err(LeaderOpError::Core(e)) => return Err(e),
                Err(LeaderOpError::NotLeader) => {
                    *self.inner.cached_leader_addr.write().await = None;
                }
            }
        }

        Err(Error::Backend(
            "no active leader available for coordination RPC".into(),
        ))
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
            |rpc, addr| {
                let k = key_s.clone();
                let o = owner_s.clone();
                async move {
                    let res: Option<WireLease> = rpc
                        .post_json(
                            &addr,
                            "/internal/v1/lease/acquire",
                            &LeaseAcquireReq {
                                key: k,
                                owner: o,
                                ttl_ms: ms,
                            },
                        )
                        .await?;
                    Ok(res.map(Lease::from))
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
            |rpc, addr| {
                let l = l.clone();
                async move {
                    rpc.post_void(
                        &addr,
                        "/internal/v1/lease/renew",
                        &LeaseRenewReq {
                            lease: l.into(),
                            ttl_ms: ms,
                        },
                    )
                    .await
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
            |rpc, addr| {
                let l = l.clone();
                async move {
                    rpc.post_void(
                        &addr,
                        "/internal/v1/lease/release",
                        &LeaseOnlyReq { lease: l.into() },
                    )
                    .await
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
            |rpc, addr| {
                let s = split.clone();
                async move {
                    rpc.post_void(
                        &addr,
                        "/internal/v1/work/enqueue",
                        &WorkEnqueueReq { split: s },
                    )
                    .await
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
            |rpc, addr| {
                let w = w.clone();
                async move {
                    let res: Vec<WireLeasedSplit> = rpc
                        .post_json(
                            &addr,
                            "/internal/v1/work/lease",
                            &WorkLeaseReq {
                                worker: w,
                                n,
                                ttl_ms: ms,
                            },
                        )
                        .await?;
                    Ok(res.into_iter().map(LeasedSplit::from).collect())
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
                async move { st.work_renew(&l, ttl).await }
            },
            |rpc, addr| {
                let l = l.clone();
                async move {
                    rpc.post_void(
                        &addr,
                        "/internal/v1/work/renew",
                        &LeaseRenewReq {
                            lease: l.into(),
                            ttl_ms: ms,
                        },
                    )
                    .await
                }
            },
        )
        .await
    }

    async fn complete(&self, lease: &Lease) -> Result<()> {
        let l = lease.clone();
        self.route_op(
            |st| {
                let l = l.clone();
                async move { st.work_complete(&l).await }
            },
            |rpc, addr| {
                let l = l.clone();
                async move {
                    rpc.post_void(
                        &addr,
                        "/internal/v1/work/complete",
                        &LeaseOnlyReq { lease: l.into() },
                    )
                    .await
                }
            },
        )
        .await
    }

    async fn fail(&self, lease: &Lease, retryable: bool) -> Result<()> {
        let l = lease.clone();
        self.route_op(
            |st| {
                let l = l.clone();
                async move { st.work_fail(&l, retryable).await }
            },
            |rpc, addr| {
                let l = l.clone();
                async move {
                    rpc.post_void(
                        &addr,
                        "/internal/v1/work/fail",
                        &WorkFailReq {
                            lease: l.into(),
                            retryable,
                        },
                    )
                    .await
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
            |rpc, addr| {
                let s = sched.clone();
                async move {
                    let resp: TriggerClaimResp = rpc
                        .post_json(
                            &addr,
                            "/internal/v1/trigger/claim",
                            &TriggerClaimReq {
                                schedule: s,
                                fire_at,
                            },
                        )
                        .await?;
                    Ok(resp.claimed)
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
            |rpc, addr| {
                let sc = sc.clone();
                let ow = ow.clone();
                async move {
                    let res: Option<WireLease> = rpc
                        .post_json(
                            &addr,
                            "/internal/v1/limit/acquire",
                            &LimitAcquireReq {
                                scope: sc,
                                owner: ow,
                                limit,
                                ttl_ms: ms,
                            },
                        )
                        .await?;
                    Ok(res.map(Lease::from))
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
            |rpc, addr| {
                let l = l.clone();
                async move {
                    rpc.post_void(
                        &addr,
                        "/internal/v1/limit/renew",
                        &LeaseRenewReq {
                            lease: l.into(),
                            ttl_ms: ms,
                        },
                    )
                    .await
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
            |rpc, addr| {
                let l = l.clone();
                async move {
                    rpc.post_void(
                        &addr,
                        "/internal/v1/limit/release",
                        &LeaseOnlyReq { lease: l.into() },
                    )
                    .await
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
            |rpc, addr| {
                let inf = inf.clone();
                async move {
                    rpc.post_void(
                        &addr,
                        "/internal/v1/workers/register",
                        &WorkerRegisterReq {
                            info: inf,
                            ttl_ms: ms,
                        },
                    )
                    .await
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
            |rpc, addr| {
                let wid = wid.clone();
                async move {
                    rpc.post_void(
                        &addr,
                        "/internal/v1/workers/heartbeat",
                        &WorkerHeartbeatReq {
                            worker_id: wid,
                            ttl_ms: ms,
                        },
                    )
                    .await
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
            |rpc, addr| {
                let wid = wid.clone();
                async move {
                    rpc.post_void(
                        &addr,
                        "/internal/v1/workers/deregister",
                        &WorkerDeregisterReq { worker_id: wid },
                    )
                    .await
                }
            },
        )
        .await
    }

    async fn list_workers(&self) -> Result<Vec<WorkerRecord>> {
        self.route_op(
            |st| async move { st.worker_list().await },
            |rpc, addr| async move {
                let res: Vec<WireWorkerRecord> =
                    rpc.get_json(&addr, "/internal/v1/workers").await?;
                Ok(res.into_iter().map(WorkerRecord::from).collect())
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
            |rpc, addr| async move {
                let res: Vec<WireWorkItemInfo> = rpc
                    .get_json(&addr, &format!("/internal/v1/inspect/work?limit={limit}"))
                    .await?;
                Ok(res.into_iter().map(WorkItemInfo::from).collect())
            },
        )
        .await
    }

    async fn list_leases(&self, limit: usize) -> Result<Vec<LeaseInfo>> {
        self.route_op(
            |st| async move { st.inspect_leases(limit).await },
            |rpc, addr| async move {
                let res: Vec<WireLeaseInfo> = rpc
                    .get_json(&addr, &format!("/internal/v1/inspect/leases?limit={limit}"))
                    .await?;
                Ok(res.into_iter().map(LeaseInfo::from).collect())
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
            |rpc, addr| async move {
                rpc.get_json(&addr, "/internal/v1/inspect/checkpoints")
                    .await
            },
        )
        .await
    }
}
