//! Kubernetes `coordination.k8s.io/v1 Lease`-backed [`LeaderElection`].
//!
//! Uses `kube-rs` (`kube::Api<Lease>`) with `resourceVersion` optimistic CAS so at most one pod
//! can win or renew leadership at a time. Fencing tokens combine `leaseTransitions` (upper bits,
//! strictly increasing on every acquisition) with a deterministic tag derived from
//! `holderIdentity` (middle bits), reserving the lower 16 bits for leader-local lease allocation
//! or ensuring strict monotonicity across transitions.

use crate::clock::{SystemWallClock, WallClock};
use async_trait::async_trait;
use chrono::{DateTime, Utc};
use dse_core::traits::{LeaderElection, Lease, LeaseInfo};
use dse_core::{Error, FencingToken, Result};
use k8s_openapi::api::coordination::v1::{Lease as K8sLease, LeaseSpec};
use k8s_openapi::apimachinery::pkg::apis::meta::v1::{MicroTime, ObjectMeta};
use k8s_openapi::jiff::Timestamp;
use kube::api::PostParams;
use kube::{Api, Client};
use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

/// Annotation storing the active leader's internal HTTP URL on the pod network.
pub const ANNOTATION_LEADER_ADDR: &str = "dse.io/leader-addr";
/// Annotation recording exact TTL in milliseconds (supplements K8s integer `leaseDurationSeconds`).
pub const ANNOTATION_TTL_MS: &str = "dse.io/ttl-ms";
/// Annotation recording the fencing token derived from `(leaseTransitions, holderIdentity)`.
pub const ANNOTATION_FENCING_TOKEN: &str = "dse.io/fencing-token";

/// Configuration for Kubernetes `Lease`-based leader election.
#[derive(Debug, Clone)]
pub struct K8sLeaseConfig {
    /// Kubernetes namespace containing the `Lease` object.
    pub namespace: String,
    /// Name of the `coordination.k8s.io/v1 Lease` object.
    pub lease_name: String,
    /// Optional internal pod-network HTTP base URL advertised by this pod when it becomes leader
    /// (e.g. `http://10.244.1.12:18081` or `http://127.0.0.1:<port>` in tests).
    pub leader_addr: Option<String>,
    /// Total duration a non-renewed lease stays valid before another pod may take over.
    pub lease_duration: Duration,
    /// Maximum duration a leader may go without a successful renewal before it MUST self-fence
    /// and step down. Must be strictly less than `lease_duration`.
    pub renew_deadline: Duration,
    /// Interval between renewal / campaign attempts in the background loop.
    pub retry_period: Duration,
}

impl Default for K8sLeaseConfig {
    fn default() -> Self {
        Self {
            namespace: "default".into(),
            lease_name: "dse-leader".into(),
            leader_addr: None,
            lease_duration: Duration::from_secs(15),
            renew_deadline: Duration::from_secs(10),
            retry_period: Duration::from_secs(2),
        }
    }
}

impl K8sLeaseConfig {
    pub fn validate(&self) -> Result<()> {
        if self.namespace.trim().is_empty() {
            return Err(Error::InvalidInput("namespace must not be empty".into()));
        }
        if self.lease_name.trim().is_empty() {
            return Err(Error::InvalidInput("lease_name must not be empty".into()));
        }
        if self.lease_duration.is_zero() {
            return Err(Error::InvalidInput(
                "lease_duration must be positive".into(),
            ));
        }
        if self.renew_deadline.is_zero() || self.renew_deadline >= self.lease_duration {
            return Err(Error::InvalidInput(
                "renew_deadline must be positive and strictly less than lease_duration".into(),
            ));
        }
        if self.retry_period.is_zero() {
            return Err(Error::InvalidInput("retry_period must be positive".into()));
        }
        Ok(())
    }
}

/// Snapshot of the current Kubernetes `Lease` state used by followers and [`RuntimeInspector`].
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct LeaderRecord {
    pub holder_identity: String,
    pub leader_addr: Option<String>,
    pub lease_transitions: u64,
    pub token: FencingToken,
    pub acquire_time: DateTime<Utc>,
    pub renew_time: DateTime<Utc>,
    pub expires_at: DateTime<Utc>,
    pub active: bool,
}

impl LeaderRecord {
    pub fn to_lease_info(&self) -> LeaseInfo {
        LeaseInfo {
            key: "leader".into(),
            owner: self.holder_identity.clone(),
            token: self.token,
            expires_at: self.expires_at,
            active: self.active,
        }
    }
}

/// Compute a deterministic 16-bit tag from `holder_identity` using FNV-1a.
pub fn holder_identity_tag(holder_identity: &str) -> u16 {
    let mut hash: u32 = 0x811c_9dc5;
    for b in holder_identity.as_bytes() {
        hash ^= u32::from(*b);
        hash = hash.wrapping_mul(0x0100_0193);
    }
    ((hash >> 16) ^ (hash & 0xffff)) as u16
}

/// Derive a strictly monotonic [`FencingToken`] from `(lease_transitions, holder_identity)`.
///
/// Bit layout:
/// - Bits `32..64`: `lease_transitions` (strictly increasing on every lease acquisition; up to 4B transitions)
/// - Bits `16..32`: 16-bit FNV-1a tag of `holder_identity`
/// - Bits `0..16`: reserved zero for the leader token itself so leader-memory sub-leases can
///   allocate monotonically above `leader_token` without colliding with the next transition.
///
/// Because `lease_transitions` occupies the most-significant bits, ANY acquisition at transition
/// `T + 1` is strictly greater than EVERY token from transition `T` (including sub-lease tokens
/// up to `2^32 - 2^16` per leader term).
pub fn leader_fencing_token(lease_transitions: u64, holder_identity: &str) -> Result<FencingToken> {
    if lease_transitions == 0 || lease_transitions > u64::from(u32::MAX) {
        return Err(Error::Overflow);
    }
    let tag = u64::from(holder_identity_tag(holder_identity));
    Ok((lease_transitions << 32) | (tag << 16))
}

fn utc_to_micro_time(dt: DateTime<Utc>) -> MicroTime {
    let secs = dt.timestamp();
    let nanos = dt.timestamp_subsec_nanos() as i32;
    let ts = Timestamp::new(secs, nanos).unwrap_or(Timestamp::UNIX_EPOCH);
    MicroTime(ts)
}

fn micro_time_to_utc(mt: &MicroTime) -> DateTime<Utc> {
    let secs = mt.0.as_second();
    let nanos = mt.0.subsec_nanosecond().max(0) as u32;
    DateTime::<Utc>::from_timestamp(secs, nanos).unwrap_or(DateTime::UNIX_EPOCH)
}

fn ttl_to_lease_seconds(ttl: Duration) -> Result<i32> {
    if ttl.is_zero() {
        return Err(Error::InvalidInput("TTL must be positive".into()));
    }
    let secs = ttl.as_secs();
    let rounded = if ttl.subsec_nanos() > 0 {
        secs.saturating_add(1)
    } else {
        secs
    }
    .max(1);
    i32::try_from(rounded).map_err(|_| Error::Overflow)
}

fn effective_ttl(lease: &K8sLease) -> Duration {
    if let Some(ms) = lease
        .metadata
        .annotations
        .as_ref()
        .and_then(|a| a.get(ANNOTATION_TTL_MS))
        .and_then(|v| v.parse::<u64>().ok())
        && ms > 0
    {
        return Duration::from_millis(ms);
    }
    let secs = lease
        .spec
        .as_ref()
        .and_then(|s| s.lease_duration_seconds)
        .unwrap_or(15)
        .max(1) as u64;
    Duration::from_secs(secs)
}

fn parse_leader_record(lease: &K8sLease, now: DateTime<Utc>) -> Option<LeaderRecord> {
    let spec = lease.spec.as_ref()?;
    let holder = spec.holder_identity.as_ref()?.trim();
    if holder.is_empty() {
        return None;
    }
    let transitions = spec.lease_transitions.unwrap_or(0);
    if transitions <= 0 {
        return None;
    }
    let transitions_u64 = transitions as u64;
    let token = leader_fencing_token(transitions_u64, holder).ok()?;
    let renew_time = spec
        .renew_time
        .as_ref()
        .map(micro_time_to_utc)
        .unwrap_or(DateTime::UNIX_EPOCH);
    let acquire_time = spec
        .acquire_time
        .as_ref()
        .map(micro_time_to_utc)
        .unwrap_or(renew_time);
    let ttl = effective_ttl(lease);
    let expires_at =
        renew_time + chrono::Duration::from_std(ttl).unwrap_or_else(|_| chrono::Duration::zero());
    let leader_addr = lease
        .metadata
        .annotations
        .as_ref()
        .and_then(|a| a.get(ANNOTATION_LEADER_ADDR))
        .cloned();
    Some(LeaderRecord {
        holder_identity: holder.to_string(),
        leader_addr,
        lease_transitions: transitions_u64,
        token,
        acquire_time,
        renew_time,
        expires_at,
        active: expires_at > now,
    })
}

fn is_conflict(err: &kube::Error) -> bool {
    matches!(err, kube::Error::Api(resp) if resp.code == 409)
}

fn is_not_found(err: &kube::Error) -> bool {
    matches!(err, kube::Error::Api(resp) if resp.code == 404)
}

fn map_kube_err(err: kube::Error) -> Error {
    Error::Backend(format!("kubernetes lease API error: {err}"))
}

/// Kubernetes `coordination.k8s.io/v1 Lease` implementation of [`LeaderElection`].
#[derive(Clone)]
pub struct K8sLeaseElection {
    api: Api<K8sLease>,
    cfg: K8sLeaseConfig,
    clock: Arc<dyn WallClock>,
}

impl K8sLeaseElection {
    /// Construct using the real system wall clock.
    pub fn new(client: Client, cfg: K8sLeaseConfig) -> Result<Self> {
        Self::with_clock(client, cfg, Arc::new(SystemWallClock::new()))
    }

    /// Construct with an injectable [`WallClock`] for deterministic tests.
    pub fn with_clock(
        client: Client,
        cfg: K8sLeaseConfig,
        clock: Arc<dyn WallClock>,
    ) -> Result<Self> {
        cfg.validate()?;
        let api = Api::<K8sLease>::namespaced(client, &cfg.namespace);
        Ok(Self { api, cfg, clock })
    }

    pub fn config(&self) -> &K8sLeaseConfig {
        &self.cfg
    }

    pub fn clock(&self) -> &Arc<dyn WallClock> {
        &self.clock
    }

    /// Inspect the current `Lease` object in Kubernetes, returning `None` if no lease exists or
    /// it currently has no holder.
    pub async fn inspect_leader(&self) -> Result<Option<LeaderRecord>> {
        let Some(existing) = self
            .api
            .get_opt(&self.cfg.lease_name)
            .await
            .map_err(map_kube_err)?
        else {
            return Ok(None);
        };
        Ok(parse_leader_record(&existing, self.clock.now_utc()))
    }

    fn build_annotations(
        &self,
        existing: Option<&BTreeMap<String, String>>,
        ttl: Duration,
        token: FencingToken,
    ) -> BTreeMap<String, String> {
        let mut map = existing.cloned().unwrap_or_default();
        if let Some(addr) = &self.cfg.leader_addr {
            map.insert(ANNOTATION_LEADER_ADDR.into(), addr.clone());
        } else {
            map.remove(ANNOTATION_LEADER_ADDR);
        }
        map.insert(ANNOTATION_TTL_MS.into(), ttl.as_millis().to_string());
        map.insert(ANNOTATION_FENCING_TOKEN.into(), token.to_string());
        map
    }
}

#[async_trait]
impl LeaderElection for K8sLeaseElection {
    async fn campaign(&self, owner: &str, ttl: Duration) -> Result<Option<Lease>> {
        if owner.trim().is_empty() {
            return Err(Error::InvalidInput("owner must not be empty".into()));
        }
        let secs = ttl_to_lease_seconds(ttl)?;
        let now = self.clock.now_utc();
        let now_mt = utc_to_micro_time(now);

        match self
            .api
            .get_opt(&self.cfg.lease_name)
            .await
            .map_err(map_kube_err)?
        {
            None => {
                let transitions = 1u64;
                let token = leader_fencing_token(transitions, owner)?;
                let annotations = self.build_annotations(None, ttl, token);
                let new_lease = K8sLease {
                    metadata: ObjectMeta {
                        name: Some(self.cfg.lease_name.clone()),
                        namespace: Some(self.cfg.namespace.clone()),
                        annotations: Some(annotations),
                        ..Default::default()
                    },
                    spec: Some(LeaseSpec {
                        holder_identity: Some(owner.to_string()),
                        acquire_time: Some(now_mt.clone()),
                        renew_time: Some(now_mt),
                        lease_duration_seconds: Some(secs),
                        lease_transitions: Some(transitions as i32),
                        ..Default::default()
                    }),
                };
                match self.api.create(&PostParams::default(), &new_lease).await {
                    Ok(_) => Ok(Some(Lease {
                        key: "leader".into(),
                        owner: owner.to_string(),
                        token,
                    })),
                    Err(e) if is_conflict(&e) => Ok(None),
                    Err(e) => Err(map_kube_err(e)),
                }
            }
            Some(mut existing) => {
                if let Some(rec) = parse_leader_record(&existing, now)
                    && rec.active
                {
                    return Ok(None);
                }

                let prev_transitions = existing
                    .spec
                    .as_ref()
                    .and_then(|s| s.lease_transitions)
                    .unwrap_or(0)
                    .max(0) as u64;
                let next_transitions = prev_transitions.checked_add(1).ok_or(Error::Overflow)?;
                let token = leader_fencing_token(next_transitions, owner)?;
                let annotations =
                    self.build_annotations(existing.metadata.annotations.as_ref(), ttl, token);
                existing.metadata.annotations = Some(annotations);
                existing.spec = Some(LeaseSpec {
                    holder_identity: Some(owner.to_string()),
                    acquire_time: Some(now_mt.clone()),
                    renew_time: Some(now_mt),
                    lease_duration_seconds: Some(secs),
                    lease_transitions: Some(
                        i32::try_from(next_transitions).map_err(|_| Error::Overflow)?,
                    ),
                    ..Default::default()
                });

                match self
                    .api
                    .replace(&self.cfg.lease_name, &PostParams::default(), &existing)
                    .await
                {
                    Ok(_) => Ok(Some(Lease {
                        key: "leader".into(),
                        owner: owner.to_string(),
                        token,
                    })),
                    Err(e) if is_conflict(&e) => Ok(None),
                    Err(e) => Err(map_kube_err(e)),
                }
            }
        }
    }

    async fn renew(&self, lease: &Lease, ttl: Duration) -> Result<()> {
        let secs = ttl_to_lease_seconds(ttl)?;
        let now = self.clock.now_utc();
        let Some(mut existing) = self
            .api
            .get_opt(&self.cfg.lease_name)
            .await
            .map_err(map_kube_err)?
        else {
            return Err(Error::StaleToken);
        };
        let Some(rec) = parse_leader_record(&existing, now) else {
            return Err(Error::StaleToken);
        };
        if !rec.active || rec.holder_identity != lease.owner || rec.token != lease.token {
            return Err(Error::StaleToken);
        }

        let annotations =
            self.build_annotations(existing.metadata.annotations.as_ref(), ttl, lease.token);
        existing.metadata.annotations = Some(annotations);
        if let Some(spec) = existing.spec.as_mut() {
            spec.renew_time = Some(utc_to_micro_time(now));
            spec.lease_duration_seconds = Some(secs);
        }

        match self
            .api
            .replace(&self.cfg.lease_name, &PostParams::default(), &existing)
            .await
        {
            Ok(_) => Ok(()),
            Err(e) if is_conflict(&e) || is_not_found(&e) => Err(Error::StaleToken),
            Err(e) => Err(map_kube_err(e)),
        }
    }

    async fn resign(&self, lease: &Lease) -> Result<()> {
        let now = self.clock.now_utc();
        let Some(mut existing) = self
            .api
            .get_opt(&self.cfg.lease_name)
            .await
            .map_err(map_kube_err)?
        else {
            return Err(Error::StaleToken);
        };
        let Some(rec) = parse_leader_record(&existing, now) else {
            return Err(Error::StaleToken);
        };
        if !rec.active || rec.holder_identity != lease.owner || rec.token != lease.token {
            return Err(Error::StaleToken);
        }

        if let Some(annotations) = existing.metadata.annotations.as_mut() {
            annotations.remove(ANNOTATION_LEADER_ADDR);
        }
        if let Some(spec) = existing.spec.as_mut() {
            // Clear holderIdentity and mark renew_time expired while preserving lease_transitions
            // so the next campaign strictly increments lease_transitions.
            spec.holder_identity = None;
            spec.renew_time = Some(utc_to_micro_time(now - chrono::Duration::seconds(1)));
        }

        match self
            .api
            .replace(&self.cfg.lease_name, &PostParams::default(), &existing)
            .await
        {
            Ok(_) => Ok(()),
            Err(e) if is_conflict(&e) || is_not_found(&e) => Err(Error::StaleToken),
            Err(e) => Err(map_kube_err(e)),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn lease_config_validation_enforces_renew_deadline_below_lease_duration() {
        let mut cfg = K8sLeaseConfig::default();
        assert!(cfg.validate().is_ok());

        cfg.renew_deadline = cfg.lease_duration;
        assert!(cfg.validate().is_err());

        cfg.renew_deadline = Duration::ZERO;
        assert!(cfg.validate().is_err());

        cfg = K8sLeaseConfig {
            namespace: " ".into(),
            ..Default::default()
        };
        assert!(cfg.validate().is_err());
    }

    #[test]
    fn leader_fencing_token_encodes_transitions_and_holder_and_is_strictly_monotonic() {
        let t1_a = leader_fencing_token(1, "pod-a").unwrap();
        let t1_b = leader_fencing_token(1, "pod-b").unwrap();
        let t2_a = leader_fencing_token(2, "pod-a").unwrap();
        let t2_b = leader_fencing_token(2, "pod-b").unwrap();

        assert_ne!(t1_a, t1_b);
        assert!(t2_a > t1_a);
        assert!(t2_a > t1_b);
        assert!(t2_b > t1_a);
        assert!(t2_b > t1_b);
        assert!(matches!(
            leader_fencing_token(0, "pod-a"),
            Err(Error::Overflow)
        ));
        assert!(matches!(
            leader_fencing_token(u64::from(u32::MAX) + 1, "pod-a"),
            Err(Error::Overflow)
        ));
    }
}
