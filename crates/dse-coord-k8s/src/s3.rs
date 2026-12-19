//! Conditional leader election. Never unconditionally overwrite the election key.
use crate::{K8sLeaseConfig, LeaderRecord, WallClock, leader_fencing_token};
use async_trait::async_trait;
use dse_core::{
    Error, Result,
    traits::{LeaderElection, Lease},
};
use opendal::{ErrorKind, Operator};
use std::{sync::Arc, time::Duration};
use tokio::task::JoinSet;

fn backend(e: impl std::fmt::Display) -> Error {
    Error::Backend(format!("S3 election: {e}"))
}
fn rejected(e: &opendal::Error) -> bool {
    matches!(
        e.kind(),
        ErrorKind::ConditionNotMatch | ErrorKind::AlreadyExists
    )
}

async fn put(
    op: &Operator,
    path: &str,
    body: Vec<u8>,
    etag: Option<&str>,
) -> opendal::Result<bool> {
    let write = op.write_with(path, body);
    let result = match etag {
        Some(e) => write.if_match(e).await,
        None => write.if_not_exists(true).await,
    };
    match result {
        Ok(_) => Ok(true),
        Err(e) if rejected(&e) => Ok(false),
        Err(e) => Err(e),
    }
}

// Mirror scripts/s3-cas-check.sh, including a same-version race and content checks.
async fn probe(op: &Operator, key: &str, update: bool) -> Result<bool> {
    let tag = if update {
        op.write(key, "one").await.map_err(backend)?;
        let old = etag(op, key).await?;
        if !put(op, key, b"two".to_vec(), Some(&old))
            .await
            .map_err(backend)?
        {
            return Ok(false);
        }
        for bad in [&old, "\"bogus\""] {
            if put(op, key, b"bad".to_vec(), Some(bad))
                .await
                .map_err(backend)?
            {
                return Ok(false);
            }
        }
        if op.read(key).await.map_err(backend)?.to_vec() != b"two" {
            return Ok(false);
        }
        Some(etag(op, key).await?)
    } else {
        None
    };
    let mut tasks = JoinSet::new();
    let barrier = Arc::new(tokio::sync::Barrier::new(20));
    for n in 0..20 {
        let (op, key, tag, barrier) = (op.clone(), key.to_owned(), tag.clone(), barrier.clone());
        tasks.spawn(async move {
            barrier.wait().await;
            let body = format!("race-{n}").into_bytes();
            put(&op, &key, body.clone(), tag.as_deref())
                .await
                .map(|ok| ok.then_some(body))
        });
    }
    let mut wins = Vec::new();
    let mut errors = false;
    while let Some(r) = tasks.join_next().await {
        match r.map_err(backend)? {
            Ok(Some(w)) => wins.push(w),
            Ok(None) => {}
            Err(_) => errors = true,
        }
    }
    if errors || wins.len() != 1 {
        return Ok(false);
    }
    if !update && put(op, key, b"bad".to_vec(), None).await.map_err(backend)? {
        return Ok(false);
    }
    Ok(op.read(key).await.map_err(backend)?.to_vec() == wins[0])
}
async fn etag(op: &Operator, key: &str) -> Result<String> {
    op.stat(key)
        .await
        .map_err(backend)?
        .etag()
        .map(str::to_owned)
        .ok_or_else(|| backend("no ETag"))
}
#[derive(Clone)]
pub struct S3Election {
    op: Operator,
    cfg: K8sLeaseConfig,
    clock: Arc<dyn WallClock>,
    cas: bool,
}
#[derive(serde::Serialize, serde::Deserialize)]
struct Version {
    seq: u64,
    record: LeaderRecord,
}
const TAIL: u64 = 16;
const HEAD: &str = "leader.json";
impl S3Election {
    /// The operator must be rooted at a dedicated, shared election prefix.
    pub async fn new(op: Operator, cfg: K8sLeaseConfig, clock: Arc<dyn WallClock>) -> Result<Self> {
        cfg.validate()?;
        tracing::warn!(
            "Some S3-compatible stores ignore conditional writes. Run scripts/s3-cas-check.sh before deployment. Checking now."
        );
        let mut supported = [false; 2];
        for (i, update) in [true, false].into_iter().enumerate() {
            let key = format!("probe-{}-{i}", uuid::Uuid::new_v4());
            let result = probe(&op, &key, update).await;
            op.delete(&key).await.map_err(backend)?;
            supported[i] = result.unwrap_or(false);
        }
        Self::open_checked(op, cfg, clock, supported).await
    }

    async fn open_checked(
        op: Operator,
        cfg: K8sLeaseConfig,
        clock: Arc<dyn WallClock>,
        supported: [bool; 2],
    ) -> Result<Self> {
        let [cas, create] = supported;
        if !cas && !create {
            return Err(backend(
                "conditional writes failed self-check (If-Match and If-None-Match); use pg or k8s",
            ));
        }
        // Pin the protocol across restarts. If-Match alone cannot safely create a missing key.
        if create {
            put(
                &op,
                HEAD,
                if cas {
                    b"null".to_vec()
                } else {
                    b"journal".to_vec()
                },
                None,
            )
            .await
            .map_err(backend)?;
        }
        let head = op
            .read(HEAD)
            .await
            .map_err(|e| {
                backend(format!(
                    "cannot open leader.json (pre-create null for If-Match only): {e}"
                ))
            })?
            .to_vec();
        let journal = head == b"journal";
        if (journal && !create) || (!journal && !cas) {
            return Err(backend("stored election protocol failed self-check"));
        }
        let this = Self {
            op,
            cfg,
            clock,
            cas: !journal,
        };
        this.read().await?;
        if journal {
            this.journal_tip(true).await?;
        }
        Ok(this)
    }
    pub fn uses_if_match(&self) -> bool {
        self.cas
    }
    async fn read(&self) -> Result<(Option<Version>, Option<String>)> {
        if self.cas {
            for _ in 0..5 {
                let tag = etag(&self.op, HEAD).await?;
                let data = self.op.read(HEAD).await.map_err(backend)?;
                if tag == etag(&self.op, HEAD).await? {
                    return Ok((
                        serde_json::from_slice(&data.to_vec()).map_err(backend)?,
                        Some(tag),
                    ));
                }
            }
            return Err(Error::Conflict);
        }
        for _ in 0..5 {
            let Some(seq) = self.journal_tip(false).await? else {
                return Ok((None, None));
            };
            let data = match self.op.read(&format!("terms/{seq:020}.json")).await {
                Ok(data) => data,
                // More than a tail of writes elapsed between LIST and GET.
                Err(e) if e.kind() == ErrorKind::NotFound => continue,
                Err(e) => return Err(backend(e)),
            };
            let v: Version = serde_json::from_slice(&data.to_vec()).map_err(backend)?;
            if v.seq != seq {
                return Err(backend("invalid election sequence"));
            }
            return Ok((Some(v), None));
        }
        Err(Error::Conflict)
    }

    // Strong LIST supplies a durable high-water mark: the highest immutable
    // slot is itself the marker. No mutable pointer can regress and no search
    // depends on a contiguous prefix. Publish first, then delete only slots
    // well behind that observed tip. Concurrent cleanups commute, and a crash
    // anywhere in the batch leaves the same tip for the next opener.
    async fn journal_tip(&self, prune: bool) -> Result<Option<u64>> {
        let mut slots = Vec::new();
        for entry in self.op.list("terms/").await.map_err(backend)? {
            if entry.metadata().is_dir() {
                continue;
            }
            let path = entry.path();
            let seq = path
                .strip_prefix("terms/")
                .and_then(|s| s.strip_suffix(".json"))
                .and_then(|s| s.parse::<u64>().ok())
                .filter(|&n| n != 0 && path == format!("terms/{n:020}.json"))
                .ok_or_else(|| backend("invalid election slot name"))?;
            slots.push(seq);
        }
        let tip = slots.iter().copied().max();
        if let Some(high) = tip
            && prune
            && slots.iter().any(|&n| high - n >= 2 * TAIL)
        {
            let old = slots
                .into_iter()
                .filter(|&n| high - n >= TAIL)
                .map(|n| format!("terms/{n:020}.json"));
            if let Err(e) = self.op.delete_iter(old).await {
                // The election write is already committed. Retry cleanup on
                // the next write or restart without forfeiting this lease.
                tracing::warn!(error = %e, "S3 election journal cleanup failed");
            }
        }
        Ok(tip)
    }
    async fn write(&self, v: Version, tag: Option<String>) -> Result<bool> {
        // In create-only mode a takeover and a renewal must race for the SAME
        // successor slot. A new term gets a new object, as does each heartbeat.
        let key = if self.cas {
            HEAD.to_owned()
        } else {
            format!("terms/{:020}.json", v.seq)
        };
        let won = put(
            &self.op,
            &key,
            serde_json::to_vec(&v).map_err(backend)?,
            tag.as_deref(),
        )
        .await
        .map_err(backend)?;
        // A delayed contender can recreate a deleted slot. Conditional
        // creation alone no longer proves that this writer won the election.
        Ok(won && (self.cas || self.journal_tip(true).await? == Some(v.seq)))
    }
    pub async fn inspect_leader(&self) -> Result<Option<LeaderRecord>> {
        let Some(v) = self.read().await?.0 else {
            return Ok(None);
        };
        let mut r = v.record;
        if !r.active {
            return Ok(None);
        }
        r.active = self.clock.now_utc() < r.expires_at;
        Ok(Some(r))
    }
    pub fn config(&self) -> &K8sLeaseConfig {
        &self.cfg
    }
    async fn change(&self, lease: &Lease, ttl: Option<Duration>) -> Result<()> {
        let (v, tag) = self.read().await?;
        let mut v = v.ok_or(Error::StaleToken)?;
        let now = self.clock.now_utc();
        let r = &mut v.record;
        if lease.key != "leader"
            || r.token != lease.token
            || r.holder_identity != lease.owner
            || !r.active
            || now >= r.expires_at
        {
            return Err(Error::StaleToken);
        }
        v.seq = v.seq.checked_add(1).ok_or(Error::Overflow)?;
        r.active = ttl.is_some();
        r.renew_time = now;
        r.expires_at =
            now + chrono::Duration::from_std(ttl.unwrap_or_default()).map_err(backend)?;
        if !self.write(v, tag).await? {
            return Err(Error::StaleToken);
        }
        Ok(())
    }
}
#[async_trait]
impl LeaderElection for S3Election {
    async fn campaign(&self, owner: &str, ttl: Duration) -> Result<Option<Lease>> {
        if owner.trim().is_empty() || ttl.is_zero() {
            return Err(Error::InvalidInput("missing leader identity or TTL".into()));
        }
        let (v, tag) = self.read().await?;
        let now = self.clock.now_utc();
        if v.as_ref()
            .is_some_and(|v| v.record.active && now < v.record.expires_at)
        {
            return Ok(None);
        }
        let term = v
            .as_ref()
            .map_or(0, |v| v.record.lease_transitions)
            .checked_add(1)
            .ok_or(Error::Overflow)?;
        let seq = v
            .map_or(0, |v| v.seq)
            .checked_add(1)
            .ok_or(Error::Overflow)?;
        let token = leader_fencing_token(term, owner)?;
        let record = LeaderRecord {
            holder_identity: owner.into(),
            leader_addr: self.cfg.leader_addr.clone(),
            lease_transitions: term,
            token,
            acquire_time: now,
            renew_time: now,
            expires_at: now + chrono::Duration::from_std(ttl).map_err(backend)?,
            active: true,
        };
        if !self.write(Version { seq, record }, tag).await? {
            return Ok(None);
        }
        Ok(Some(Lease {
            key: "leader".into(),
            owner: owner.into(),
            token,
        }))
    }
    async fn renew(&self, l: &Lease, ttl: Duration) -> Result<()> {
        self.change(l, Some(ttl)).await
    }
    async fn resign(&self, l: &Lease) -> Result<()> {
        self.change(l, None).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ManualClock;

    #[tokio::test]
    async fn refuses_unsafe_bootstrap_and_protocol_changes() {
        let op = Operator::new(opendal::services::Memory::default()).unwrap();
        let open = |checks| {
            S3Election::open_checked(
                op.clone(),
                Default::default(),
                Arc::new(ManualClock::default()),
                checks,
            )
        };
        assert!(open([false, false]).await.is_err());
        assert!(open([true, false]).await.is_err());
        assert!(!op.exists(HEAD).await.unwrap());
        op.write(HEAD, "null").await.unwrap();
        assert!(open([false, true]).await.is_err());
        assert_eq!(op.read(HEAD).await.unwrap().to_vec(), b"null");
    }

    #[tokio::test]
    async fn create_only_restart_finds_latest_heartbeat() {
        let op = Operator::new(opendal::services::Memory::default()).unwrap();
        let clock = Arc::new(ManualClock::default());
        let start = || S3Election::new(op.clone(), Default::default(), clock.clone());
        let a = start().await.unwrap();
        assert!(!a.uses_if_match());
        let ttl = Duration::from_secs(15);
        let lease = a.campaign("first", ttl).await.unwrap().unwrap();
        // A contender read slot one and then paused before creating slot two.
        let mut delayed = a.read().await.unwrap().0.unwrap();
        delayed.seq = 2;
        for _ in 0..(4 * TAIL) {
            clock.advance(Duration::from_secs(1));
            a.renew(&lease, ttl).await.unwrap();
        }
        assert!(!op.exists("terms/00000000000000000001.json").await.unwrap());
        assert!(op.list("terms/").await.unwrap().len() <= 2 * TAIL as usize);
        assert!(!a.write(delayed, None).await.unwrap());
        let b = start().await.unwrap();
        assert_eq!(
            b.inspect_leader().await.unwrap().unwrap().token,
            lease.token
        );
        assert!(b.campaign("other", ttl).await.unwrap().is_none());
        clock.advance(ttl);
        let next = b.campaign("other", ttl).await.unwrap().unwrap();
        assert!(next.token > lease.token);
        assert!(matches!(a.renew(&lease, ttl).await, Err(Error::StaleToken)));
    }

    #[tokio::test]
    async fn restart_after_interrupted_cleanup() {
        let op = Operator::new(opendal::services::Memory::default()).unwrap();
        let clock = Arc::new(ManualClock::default());
        let start = || {
            S3Election::open_checked(op.clone(), Default::default(), clock.clone(), [false, true])
        };
        let a = start().await.unwrap();
        let ttl = Duration::from_secs(15);
        let stale = a.campaign("old", ttl).await.unwrap().unwrap();
        clock.advance(ttl);
        let current = a.campaign("current", ttl).await.unwrap().unwrap();
        let mut tip = a.read().await.unwrap().0.unwrap();
        // Commit a tail without any deletes, then simulate a second crash
        // partway through an unordered batch of deletes.
        for seq in 3..=3 * TAIL {
            tip.seq = seq;
            op.write(
                &format!("terms/{seq:020}.json"),
                serde_json::to_vec(&tip).unwrap(),
            )
            .await
            .unwrap();
        }
        drop(a);
        for seq in [1, 3, 6] {
            op.delete(&format!("terms/{seq:020}.json")).await.unwrap();
        }
        let b = start().await.unwrap();
        assert_eq!(op.list("terms/").await.unwrap().len(), TAIL as usize);
        assert_eq!(
            b.inspect_leader().await.unwrap().unwrap().token,
            current.token
        );
        assert!(matches!(b.renew(&stale, ttl).await, Err(Error::StaleToken)));
        b.renew(&current, ttl).await.unwrap();
    }
}
