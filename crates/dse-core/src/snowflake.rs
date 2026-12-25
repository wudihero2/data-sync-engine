//! Positive BIGINT IDs: 41 millisecond bits, 10 worker bits, 12 sequence bits.
//! Supply milliseconds since a deployment epoch. Rollback and sequence exhaustion
//! advance logical time; worker numbers must be unique across generators.
//!
//! Uniqueness is provided in two layers:
//! - inside a process, [`shared`] hands out ONE generator per worker number, so every id source
//!   (CDC streams, DataInit, direct raw writes, the raw applier's reserved ranges) draws from the
//!   same sequence;
//! - across the cluster, [`acquire_worker_no`] allocates the number through a lease
//!   (`dse:snowflake:worker_no:<n>`), so no two live processes hold the same number. When a
//!   process cannot renew in time, [`set_id_deadline_ms`] stops it from issuing ids.
use crate::traits::{Lease, LeaseStore};
use crate::{Error, Result};
use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

/// Number of distinct worker numbers (10 bits).
pub const WORKER_NO_COUNT: u16 = 1024;
pub struct Snowflake {
    worker: u16,
    last: Option<(u64, u16)>,
}
impl Snowflake {
    pub fn new(worker: u16) -> Result<Self> {
        if worker >= 1024 {
            return Err(Error::Overflow);
        }
        Ok(Self { worker, last: None })
    }
    /// Reserve `ms_count` whole milliseconds (each with all 4096 sequence values) that this
    /// generator will never hand out; returns the first reserved millisecond. External id
    /// builders compute `(ms << 22) | (worker << 12) | n` inside the range.
    pub fn reserve_ms(&mut self, now_ms: u64, ms_count: u64) -> Result<u64> {
        let ms_count = ms_count.max(1);
        let floor = match self.last {
            Some((last, _)) => last.checked_add(1).ok_or(Error::Overflow)?,
            None => 0,
        };
        let start = now_ms.max(floor);
        let end = start.checked_add(ms_count - 1).ok_or(Error::Overflow)?;
        if end >= 1 << 41 {
            return Err(Error::Overflow);
        }
        self.last = Some((end, 4095));
        Ok(start)
    }
    pub fn next(&mut self, now_ms: u64) -> Result<u64> {
        let (time, sequence) = match self.last {
            Some((last, sequence)) if now_ms <= last => {
                if sequence == 4095 {
                    (last.checked_add(1).ok_or(Error::Overflow)?, 0)
                } else {
                    (last, sequence + 1)
                }
            }
            _ => (now_ms, 0),
        };
        if time >= 1 << 41 {
            return Err(Error::Overflow);
        }
        self.last = Some((time, sequence));
        Ok((time << 22) | (u64::from(self.worker) << 12) | u64::from(sequence))
    }
}
/// Cloneable handle on one process-wide generator for a worker number.
#[derive(Clone)]
pub struct SharedSnowflake {
    inner: Arc<Mutex<Snowflake>>,
}

impl SharedSnowflake {
    fn guard(&self) -> Result<std::sync::MutexGuard<'_, Snowflake>> {
        self.inner
            .lock()
            .map_err(|_| Error::Backend("snowflake generator poisoned".into()))
    }

    pub fn next(&self, now_ms: u64) -> Result<u64> {
        check_deadline()?;
        self.guard()?.next(now_ms)
    }

    /// Next id strictly greater than `floor_id`, still from THIS generator (own worker bits).
    /// Never use `floor_id + 1` instead: that value belongs to the worker number that issued
    /// `floor_id` (e.g. a crashed predecessor), whose generator may already have handed it out.
    pub fn next_above(&self, now_ms: u64, floor_id: u64) -> Result<u64> {
        let floor_ms = (floor_id >> 22).checked_add(1).ok_or(Error::Overflow)?;
        let id = self.next(now_ms.max(floor_ms))?;
        debug_assert!(id > floor_id);
        Ok(id)
    }

    pub fn next_n(&self, now_ms: u64, n: usize) -> Result<Vec<u64>> {
        check_deadline()?;
        let mut g = self.guard()?;
        (0..n).map(|_| g.next(now_ms)).collect()
    }

    /// See [`Snowflake::reserve_ms`].
    pub fn reserve_ms(&self, now_ms: u64, ms_count: u64) -> Result<u64> {
        check_deadline()?;
        self.guard()?.reserve_ms(now_ms, ms_count)
    }
}

/// The one generator of this process for `worker_no`.
pub fn shared(worker_no: u16) -> Result<SharedSnowflake> {
    static GENS: OnceLock<Mutex<HashMap<u16, SharedSnowflake>>> = OnceLock::new();
    let mut gens = GENS
        .get_or_init(Default::default)
        .lock()
        .map_err(|_| Error::Backend("snowflake registry poisoned".into()))?;
    if let Some(g) = gens.get(&worker_no) {
        return Ok(g.clone());
    }
    let g = SharedSnowflake {
        inner: Arc::new(Mutex::new(Snowflake::new(worker_no)?)),
    };
    gens.insert(worker_no, g.clone());
    Ok(g)
}

/// FNV-1a worker number (0..1024) of a worker id; the unleased fallback and the allocation hint.
pub fn hashed_worker_no(worker_id: &str) -> u16 {
    let mut h: u32 = 0x811c_9dc5;
    for b in worker_id.bytes() {
        h ^= u32::from(b);
        h = h.wrapping_mul(0x0100_0193);
    }
    (h % u32::from(WORKER_NO_COUNT)) as u16
}

const NO_NUMBER: u64 = u64::MAX;
static PROCESS_NO: AtomicU64 = AtomicU64::new(NO_NUMBER);
static ID_DEADLINE_MS: AtomicU64 = AtomicU64::new(0);

/// Record the lease-allocated worker number of this process (once; the same number again is fine).
pub fn set_process_worker_no(no: u16) -> Result<()> {
    if no >= WORKER_NO_COUNT {
        return Err(Error::Overflow);
    }
    match PROCESS_NO.compare_exchange(NO_NUMBER, u64::from(no), Ordering::SeqCst, Ordering::SeqCst)
    {
        Ok(_) => Ok(()),
        Err(cur) if cur == u64::from(no) => Ok(()),
        Err(cur) => Err(Error::InvalidInput(format!(
            "process worker number already set to {cur}, refusing {no}"
        ))),
    }
}

/// The worker number this process must use: the leased one when set, else the hash of `worker_id`.
pub fn process_worker_no(worker_id: &str) -> u16 {
    match PROCESS_NO.load(Ordering::SeqCst) {
        NO_NUMBER => hashed_worker_no(worker_id),
        n => n as u16,
    }
}

fn unix_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

/// Unix ms after which this process must not issue ids (the lease validity); `0` = no limit.
pub fn set_id_deadline_ms(deadline_unix_ms: u64) {
    ID_DEADLINE_MS.store(deadline_unix_ms, Ordering::SeqCst);
}

fn deadline_passed(deadline: u64, now: u64) -> bool {
    deadline != 0 && now >= deadline
}

fn check_deadline() -> Result<()> {
    if deadline_passed(ID_DEADLINE_MS.load(Ordering::Relaxed), unix_ms()) {
        return Err(Error::Backend(
            "snowflake worker-number lease expired; refusing to issue ids".into(),
        ));
    }
    Ok(())
}

fn lease_key(no: u16) -> String {
    format!("dse:snowflake:worker_no:{no}")
}

/// A leased worker number.
#[derive(Debug, Clone)]
pub struct WorkerNoLease {
    pub no: u16,
    pub lease: Lease,
}

/// Take a free worker number: probe from the hash of `owner` (stable across restarts) through
/// all 1024 numbers; the lease store guarantees at most one live owner per key.
pub async fn acquire_worker_no(
    leases: &dyn LeaseStore,
    owner: &str,
    ttl: Duration,
) -> Result<WorkerNoLease> {
    let start = hashed_worker_no(owner);
    for i in 0..WORKER_NO_COUNT {
        let no = (start + i) % WORKER_NO_COUNT;
        if let Some(lease) = leases.acquire(&lease_key(no), owner, ttl).await? {
            return Ok(WorkerNoLease { no, lease });
        }
    }
    Err(Error::Backend(
        "all 1024 snowflake worker numbers are leased".into(),
    ))
}

/// Install a freshly acquired number for this process and bound id issuing by the lease ttl.
pub fn install_worker_no(l: &WorkerNoLease, ttl: Duration) -> Result<()> {
    set_process_worker_no(l.no)?;
    set_id_deadline_ms(unix_ms() + ttl.as_millis() as u64);
    Ok(())
}

/// Renew `lease` once and move the id deadline forward; call every `ttl / 3`.
pub async fn renew_worker_no(
    leases: &dyn LeaseStore,
    l: &WorkerNoLease,
    ttl: Duration,
) -> Result<()> {
    let before = unix_ms();
    leases.renew(&l.lease, ttl).await?;
    set_id_deadline_ms(before + ttl.as_millis() as u64);
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;
    #[test]
    fn exhaustion_and_rollback() {
        let mut g = Snowflake::new(7).unwrap();
        let mut last = g.next(10).unwrap();
        for _ in 0..9000 {
            let next = g.next(0).unwrap();
            assert!(next > last);
            last = next;
        }
        assert!(Snowflake::new(1024).is_err());
        assert!(g.next(1 << 41).is_err());
    }
    proptest! { #[test] fn monotonic(times in proptest::collection::vec(0u64..100000,1..1000), worker in 0u16..1024) {
        let mut g=Snowflake::new(worker).unwrap(); let ids: Vec<_>=times.into_iter().map(|t|g.next(t).unwrap()).collect();
        prop_assert!(ids.windows(2).all(|w|w[0]<w[1]));
    } }

    use std::collections::HashSet;

    #[test]
    fn shared_generator_is_one_per_number_so_ids_never_collide() {
        let a = shared(901).unwrap();
        let b = shared(901).unwrap();
        let mut seen = HashSet::new();
        for i in 0..20_000u64 {
            let g = if i % 2 == 0 { &a } else { &b };
            assert!(seen.insert(g.next(1_000).unwrap()), "duplicate id");
        }
        // Two independent generators with the same number DO collide (the old bug).
        let mut x = Snowflake::new(5).unwrap();
        let mut y = Snowflake::new(5).unwrap();
        assert_eq!(x.next(10).unwrap(), y.next(10).unwrap());
    }

    #[test]
    fn next_above_stays_in_own_worker_space_and_above_floor() {
        // A predecessor (worker 1000) ran ahead; this generator (worker 902) lags behind it.
        let mut pred = Snowflake::new(1000).unwrap();
        let floor = pred.next(5_000_000).unwrap();
        let pred_next = pred.next(5_000_000).unwrap(); // == floor + 1
        let g = shared(902).unwrap();
        let mut last = 0;
        for _ in 0..10_000 {
            let id = g.next_above(1_000, floor).unwrap();
            assert!(id > floor && id > last && id != pred_next);
            assert_eq!((id >> 12) & 0x3ff, 902);
            last = id;
        }
        assert!(g.next_above(0, (((1u64 << 41) - 1) << 22) | 4095).is_err());
    }

    #[test]
    fn reserved_range_never_overlaps_generated_ids() {
        let mut g = Snowflake::new(3).unwrap();
        let first = g.next(100).unwrap();
        let start = g.reserve_ms(100, 2).unwrap();
        assert_eq!(start, 101);
        let after = g.next(100).unwrap();
        assert!(first >> 22 == 100 && after >> 22 == 103, "{}", after >> 22);
        // Range ids (ms 101..=102, any sequence) are all below the next generated id.
        assert!(((102u64 << 22) | (3 << 12) | 4095) < after);
        let mut fresh = Snowflake::new(3).unwrap();
        assert_eq!(fresh.reserve_ms(50, 1).unwrap(), 50);
        assert!(fresh.next(50).unwrap() >> 22 == 51);
    }

    #[derive(Default)]
    struct FakeLeases {
        held: Mutex<HashMap<String, String>>,
    }

    #[async_trait::async_trait]
    impl LeaseStore for FakeLeases {
        async fn acquire(&self, key: &str, owner: &str, _ttl: Duration) -> Result<Option<Lease>> {
            let mut h = self.held.lock().unwrap();
            if h.contains_key(key) {
                return Ok(None);
            }
            h.insert(key.into(), owner.into());
            Ok(Some(Lease {
                key: key.into(),
                owner: owner.into(),
                token: Default::default(),
            }))
        }
        async fn renew(&self, _l: &Lease, _ttl: Duration) -> Result<()> {
            Ok(())
        }
        async fn release(&self, l: &Lease) -> Result<()> {
            self.held.lock().unwrap().remove(&l.key);
            Ok(())
        }
    }

    #[tokio::test]
    async fn leased_numbers_are_unique_even_when_hashes_collide() {
        let leases = FakeLeases::default();
        let ttl = Duration::from_secs(30);
        // 1024 owners take 1024 distinct numbers; the next one finds none.
        let mut seen = HashSet::new();
        for i in 0..1024 {
            let l = acquire_worker_no(&leases, &format!("pod-{i}"), ttl)
                .await
                .unwrap();
            assert!(seen.insert(l.no), "number {} leased twice", l.no);
        }
        assert!(acquire_worker_no(&leases, "pod-extra", ttl).await.is_err());
        // Same owner id hashes to the same start: second pod with an identical hash moves on.
        let leases = FakeLeases::default();
        let a = acquire_worker_no(&leases, "w", ttl).await.unwrap();
        let b = acquire_worker_no(&leases, "w", ttl).await.unwrap();
        assert_ne!(a.no, b.no);
        // Releasing frees the number for reuse.
        leases.release(&a.lease).await.unwrap();
        assert_eq!(acquire_worker_no(&leases, "w", ttl).await.unwrap().no, a.no);
    }

    #[test]
    fn expired_lease_deadline_blocks_ids() {
        assert!(!deadline_passed(0, u64::MAX)); // 0 = no lease, never blocks
        assert!(!deadline_passed(1_000, 999));
        assert!(deadline_passed(1_000, 1_000));
    }
}
