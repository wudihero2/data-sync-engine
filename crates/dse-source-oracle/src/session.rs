//! Oracle session lifecycle, circuit breaker, adaptive fetch sizing and the
//! single-flight `TableMeta` cache.
//!
//! Everything here is independent of the `oracle` crate so the load-safety
//! guard tests can drive it with counting fakes and Tokio virtual time.
//!
//! Load-safety rules implemented here (see `docs/load-safety.md`):
//! - session NLS/timezone init runs once per *physical* session (pool tag),
//!   not on every checkout; read-only operations skip `rollback()`;
//! - a per-source circuit breaker stops `ORA-00018`/`ORA-00020`/`ORA-125xx`/
//!   timeout retry storms; callers get a fast `Backend` error and keep their
//!   CDC high-water mark (nothing is acknowledged, so nothing is lost);
//! - only connection-fatal errors drop a pooled session;
//! - the fetch array is sized so one fetch buffer stays within 16 MiB;
//! - dictionary metadata lookups are TTL-cached and single-flight.

use crate::metadata::TableMeta;
use crate::types::OracleColumnType;
use dse_core::{Error, Result};
use std::collections::HashMap;
use std::collections::hash_map::RandomState;
use std::future::Future;
use std::hash::{BuildHasher, Hasher};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::time::Instant;

// ---------------------------------------------------------------------------
// Error classification
// ---------------------------------------------------------------------------

fn has_code(msg: &str, codes: &[&str]) -> bool {
    codes.iter().any(|c| msg.contains(c))
}

/// Listener-level "no handler right now" errors that are safe to retry a few times.
pub fn is_transient_listener_msg(msg: &str) -> bool {
    has_code(msg, &["ORA-12516", "ORA-12519", "ORA-12520"])
}

/// Errors meaning the database/listener is out of sessions, processes or time.
/// They feed the circuit breaker: more attempts only make the overload worse.
pub fn is_breaker_error(msg: &str) -> bool {
    has_code(
        msg,
        &[
            "ORA-00018", // maximum number of sessions exceeded
            "ORA-00020", // maximum number of processes exceeded
            "ORA-12516",
            "ORA-12519",
            "ORA-12520",
            "ORA-24459", // pool wait timeout
            "ORA-12170", // connect timeout
            "ORA-12541", // no listener
        ],
    ) || is_timeout_msg(msg)
}

fn is_timeout_msg(msg: &str) -> bool {
    let l = msg.to_ascii_lowercase();
    has_code(msg, &["DPI-1067", "ORA-03156", "ORA-01013"])
        || l.contains("timed out")
        || l.contains("deadline exceeded")
}

/// Errors meaning the table definition changed under cached metadata.
pub fn is_stale_schema_error(msg: &str) -> bool {
    has_code(msg, &["ORA-00904", "ORA-00942", "ORA-01007"])
}

/// Errors after which the physical session must not be returned to the pool.
/// Ordinary SQL errors (`ORA-01555`, `ORA-00942`, ...) are *not* in this list.
pub fn is_connection_fatal(msg: &str) -> bool {
    has_code(
        msg,
        &[
            "ORA-03113", // end-of-file on communication channel
            "ORA-03114", // not connected
            "ORA-03135", // connection lost contact
            "ORA-03106",
            "ORA-12537",
            "ORA-12571",
            "ORA-00028", // session killed
            "ORA-00031",
            "ORA-01012", // not logged on
            "DPI-1010",  // not connected
            "DPI-1080",  // connection was closed
        ],
    ) || is_timeout_msg(msg)
        || msg.to_ascii_lowercase().contains("cancel")
}

// ---------------------------------------------------------------------------
// Jitter
// ---------------------------------------------------------------------------

static JITTER_SEQ: AtomicU64 = AtomicU64::new(0);

/// Process-wide cheap random `u64` (std `RandomState`, no extra dependency).
pub fn random_u64() -> u64 {
    let mut h = RandomState::new().build_hasher();
    h.write_u64(JITTER_SEQ.fetch_add(1, Ordering::Relaxed));
    h.finish()
}

/// Full jitter: uniform in `[0, cap]`, with a small floor so retries never spin.
pub fn full_jitter(cap: Duration) -> Duration {
    let cap_ms = u64::try_from(cap.as_millis()).unwrap_or(u64::MAX).max(1);
    Duration::from_millis(10 + random_u64() % cap_ms)
}

/// Exponential cap `base * 2^attempt`, clamped to `max`.
pub fn backoff_cap(base: Duration, attempt: u32, max: Duration) -> Duration {
    base.saturating_mul(1u32 << attempt.min(16)).min(max)
}

// ---------------------------------------------------------------------------
// Circuit breaker
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Copy)]
enum Phase {
    Closed,
    Open { until: Instant },
    HalfOpen,
}

#[derive(Debug)]
struct BreakerState {
    phase: Phase,
    failures: u32,
    trips: u32,
}

/// Per-source breaker. Opens after `threshold` consecutive breaker-class
/// failures, stays open for an exponentially growing jittered cooldown, then
/// admits exactly one half-open probe at a time.
#[derive(Debug)]
pub struct CircuitBreaker {
    state: Mutex<BreakerState>,
    threshold: u32,
    base: Duration,
    max: Duration,
}

impl CircuitBreaker {
    pub fn new(threshold: u32, base: Duration, max: Duration) -> Arc<Self> {
        Arc::new(Self {
            state: Mutex::new(BreakerState {
                phase: Phase::Closed,
                failures: 0,
                trips: 0,
            }),
            threshold: threshold.max(1),
            base,
            max,
        })
    }

    /// Production defaults: open after 3 failures, cooldown 1 s → 60 s.
    pub fn standard() -> Arc<Self> {
        Self::new(3, Duration::from_secs(1), Duration::from_secs(60))
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, BreakerState> {
        self.state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// Ask permission for one attempt. `Err(wait)` is a fast failure: do not
    /// touch Oracle, retry after `wait`.
    pub fn admit(self: &Arc<Self>) -> std::result::Result<Permit, Duration> {
        let mut s = self.lock();
        let now = Instant::now();
        match s.phase {
            Phase::Closed => Ok(Permit::new(self, false)),
            Phase::Open { until } if now >= until => {
                s.phase = Phase::HalfOpen;
                Ok(Permit::new(self, true))
            }
            Phase::Open { until } => Err(until - now),
            // A probe is in flight; everyone else waits for its verdict.
            Phase::HalfOpen => Err(self.base),
        }
    }

    fn open(&self, s: &mut BreakerState) {
        s.trips = s.trips.saturating_add(1);
        let cap = backoff_cap(self.base, s.trips - 1, self.max);
        // Equal jitter: half the cap is guaranteed so probes never cluster.
        let cooldown = cap / 2 + full_jitter(cap / 2);
        s.phase = Phase::Open {
            until: Instant::now() + cooldown,
        };
    }

    /// Current state name, for logs and tests.
    pub fn is_open(&self) -> bool {
        !matches!(self.lock().phase, Phase::Closed)
    }
}

/// One admitted attempt. Dropping it unresolved (cancelled future) re-opens a
/// half-open breaker immediately so a lost probe cannot wedge it.
pub struct Permit {
    breaker: Arc<CircuitBreaker>,
    probe: bool,
    done: bool,
}

impl Permit {
    fn new(b: &Arc<CircuitBreaker>, probe: bool) -> Self {
        Self {
            breaker: Arc::clone(b),
            probe,
            done: false,
        }
    }

    pub fn success(mut self) {
        self.done = true;
        let mut s = self.breaker.lock();
        s.failures = 0;
        s.trips = 0;
        s.phase = Phase::Closed;
    }

    /// `trip == true` for breaker-class errors; other errors prove the server
    /// answered, so they close a half-open breaker without counting.
    pub fn failure(mut self, trip: bool) {
        self.done = true;
        let mut s = self.breaker.lock();
        if !trip {
            s.failures = 0;
            if self.probe {
                s.phase = Phase::Closed;
            }
            return;
        }
        s.failures = s.failures.saturating_add(1);
        if self.probe || s.failures >= self.breaker.threshold {
            self.breaker.open(&mut s);
        }
    }
}

impl Drop for Permit {
    fn drop(&mut self) {
        if !self.done && self.probe {
            let mut s = self.breaker.lock();
            s.phase = Phase::Open {
                until: Instant::now(),
            };
        }
    }
}

/// Run `attempt` under the breaker. Listener-busy errors are retried up to
/// `max_retries` times with exponential full-jitter backoff; every attempt
/// goes through the breaker so a storm cannot form. Session-limit errors
/// (`ORA-00018`/`00020`) are never retried here.
pub async fn acquire_with_retry<T, Fut>(
    breaker: &Arc<CircuitBreaker>,
    what: &str,
    max_retries: u32,
    mut attempt: impl FnMut() -> Fut,
) -> Result<T>
where
    Fut: Future<Output = std::result::Result<T, String>>,
{
    let mut n = 0u32;
    loop {
        let permit = breaker.admit().map_err(|wait| {
            Error::Backend(format!(
                "Oracle circuit breaker open for {what}; failing fast, retry in {} ms",
                wait.as_millis()
            ))
        })?;
        match attempt().await {
            Ok(v) => {
                permit.success();
                return Ok(v);
            }
            Err(msg) => {
                permit.failure(is_breaker_error(&msg));
                if n < max_retries && is_transient_listener_msg(&msg) {
                    let cap = backoff_cap(Duration::from_millis(200), n, Duration::from_secs(5));
                    n += 1;
                    tracing::warn!(attempt = n, error = %msg, "Oracle listener busy; retrying {what}");
                    tokio::time::sleep(full_jitter(cap)).await;
                    continue;
                }
                return Err(Error::Backend(format!("Oracle {what} failed: {msg}")));
            }
        }
    }
}

// ---------------------------------------------------------------------------
// Session lifecycle
// ---------------------------------------------------------------------------

/// Side effects of a physical Oracle session, abstracted for counting fakes.
pub trait SessionIo {
    /// Run the one-statement NLS/timezone init.
    fn init(&self) -> Result<()>;
    fn rollback(&self) -> bool;
    /// Local (no round trip) reset of the per-call timeout.
    fn reset_call_timeout(&self) -> bool;
}

/// Called after a pool `get`: initialise only sessions the pool did not
/// already hand back with our tag.
pub fn on_acquire(tag_found: bool, io: &impl SessionIo) -> Result<()> {
    if tag_found { Ok(()) } else { io.init() }
}

/// Decide whether the session may return to the pool. `op_error` is the
/// operation's error text, if any.
///
/// - connection-fatal error → discard;
/// - read-only operation (SELECT only, declared by the caller) → no rollback
///   and no re-init, just a local call-timeout reset;
/// - any other operation may have left a transaction or altered session state,
///   so it rolls back and re-applies the init block (as before WP-01); a
///   failure of either discards the session.
pub fn on_release(io: &impl SessionIo, op_error: Option<&str>, read_only: bool) -> bool {
    if op_error.is_some_and(is_connection_fatal) {
        return false;
    }
    if !read_only {
        let cleaned = io.rollback() && io.init().is_ok();
        if !cleaned {
            return false;
        }
    }
    io.reset_call_timeout()
}

// ---------------------------------------------------------------------------
// Fetch sizing
// ---------------------------------------------------------------------------

/// Target upper bound for one fetch buffer.
pub const FETCH_BUFFER_TARGET_BYTES: u64 = 16 * 1024 * 1024;
/// Never go below this many rows per round trip (unless configured lower).
pub const MIN_FETCH_ARRAY_SIZE: u32 = 100;

/// Rough client-side buffer bytes per row for one column.
pub fn column_buffer_bytes(t: &OracleColumnType) -> u64 {
    match t {
        OracleColumnType::Number { .. } | OracleColumnType::Float { .. } => 22,
        OracleColumnType::BinaryFloat => 4,
        OracleColumnType::BinaryDouble | OracleColumnType::Date => 8,
        OracleColumnType::Timestamp { .. } => 12,
        OracleColumnType::TimestampTz { .. } | OracleColumnType::TimestampLtz { .. } => 14,
        OracleColumnType::Varchar2 { byte_len }
        | OracleColumnType::Char { byte_len }
        | OracleColumnType::Raw { byte_len } => u64::from(*byte_len).clamp(1, 32_767),
        OracleColumnType::NVarchar2 { char_len } | OracleColumnType::NChar { char_len } => {
            (u64::from(*char_len) * 4).clamp(1, 32_767)
        }
        OracleColumnType::Unsupported(_) => 4000,
    }
}

/// Width-aware fetch array size: `configured` for narrow rows, shrunk so one
/// fetch buffer stays within [`FETCH_BUFFER_TARGET_BYTES`], never below
/// `min(MIN_FETCH_ARRAY_SIZE, configured)`.
pub fn effective_fetch_array_size<'a>(
    configured: u32,
    columns: impl IntoIterator<Item = &'a OracleColumnType>,
) -> u32 {
    let row_bytes: u64 = columns
        .into_iter()
        .map(|c| column_buffer_bytes(c) + 8)
        .sum::<u64>()
        .max(1);
    let by_budget = u32::try_from(FETCH_BUFFER_TARGET_BYTES / row_bytes).unwrap_or(u32::MAX);
    let floor = MIN_FETCH_ARRAY_SIZE.min(configured);
    by_budget.clamp(floor, configured.max(floor))
}

// ---------------------------------------------------------------------------
// TableMeta cache
// ---------------------------------------------------------------------------

pub const TABLE_META_TTL: Duration = Duration::from_secs(15 * 60);

struct Slot<V> {
    value: Option<(Instant, V)>,
    failure: Option<(u64, String)>,
}

struct Entry<V> {
    generation: AtomicU64,
    slot: tokio::sync::Mutex<Slot<V>>,
}

/// TTL-bounded, single-flight cache. Concurrent callers for one key share one
/// fetch; if that fetch fails, the callers that were waiting for it share the
/// error instead of each re-hitting a struggling database. Errors are never
/// cached for later callers.
pub struct MetaCache<V> {
    ttl: Duration,
    map: Mutex<HashMap<String, Arc<Entry<V>>>>,
}

impl<V: Clone> MetaCache<V> {
    pub fn new(ttl: Duration) -> Self {
        Self {
            ttl,
            map: Mutex::new(HashMap::new()),
        }
    }

    fn entry(&self, key: &str) -> Arc<Entry<V>> {
        let mut m = self
            .map
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        Arc::clone(m.entry(key.to_string()).or_insert_with(|| {
            Arc::new(Entry {
                generation: AtomicU64::new(0),
                slot: tokio::sync::Mutex::new(Slot {
                    value: None,
                    failure: None,
                }),
            })
        }))
    }

    pub async fn get_or_fetch<Fut>(&self, key: &str, fetch: impl FnOnce() -> Fut) -> Result<V>
    where
        Fut: Future<Output = Result<V>>,
    {
        self.get_inner(key, false, fetch).await
    }

    /// Bypass the TTL (e.g. right after DDL) and store the fresh value.
    pub async fn refresh<Fut>(&self, key: &str, fetch: impl FnOnce() -> Fut) -> Result<V>
    where
        Fut: Future<Output = Result<V>>,
    {
        self.get_inner(key, true, fetch).await
    }

    async fn get_inner<Fut>(&self, key: &str, force: bool, fetch: impl FnOnce() -> Fut) -> Result<V>
    where
        Fut: Future<Output = Result<V>>,
    {
        let entry = self.entry(key);
        let seen = entry.generation.load(Ordering::Acquire);
        let mut slot = entry.slot.lock().await;
        let gen_now = entry.generation.load(Ordering::Acquire);
        if gen_now != seen {
            // A flight finished while we queued: share its outcome.
            if let Some((t, v)) = &slot.value
                && slot.failure.as_ref().is_none_or(|(g, _)| *g < gen_now)
                && t.elapsed() < self.ttl
            {
                return Ok(v.clone());
            }
            if let Some((g, msg)) = &slot.failure
                && *g == gen_now
            {
                return Err(Error::Backend(msg.clone()));
            }
        }
        if !force
            && let Some((t, v)) = &slot.value
            && t.elapsed() < self.ttl
        {
            return Ok(v.clone());
        }
        match fetch().await {
            Ok(v) => {
                slot.value = Some((Instant::now(), v.clone()));
                slot.failure = None;
                entry.generation.fetch_add(1, Ordering::AcqRel);
                Ok(v)
            }
            Err(e) => {
                let g = entry.generation.fetch_add(1, Ordering::AcqRel) + 1;
                slot.failure = Some((g, e.to_string()));
                Err(e)
            }
        }
    }

    /// Values currently cached (any age), without fetching; entries being fetched are skipped.
    pub fn peek_all(&self) -> Vec<V> {
        let entries: Vec<Arc<Entry<V>>> = self
            .map
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .values()
            .cloned()
            .collect();
        entries
            .iter()
            .filter_map(|e| {
                e.slot
                    .try_lock()
                    .ok()
                    .and_then(|s| s.value.as_ref().map(|(_, v)| v.clone()))
            })
            .collect()
    }

    pub fn invalidate(&self, key: &str) {
        self.map
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .remove(key);
    }

    pub fn invalidate_all(&self) {
        self.map
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clear();
    }
}

/// Cache key for a table.
pub fn table_meta_key(owner: &str, table: &str) -> String {
    format!(
        "{}.{}",
        owner.to_ascii_uppercase(),
        table.to_ascii_uppercase()
    )
}

pub type TableMetaCache = MetaCache<TableMeta>;

// ---------------------------------------------------------------------------
// Guard tests (counting fakes, virtual time, < 2 s)
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::AtomicUsize;

    #[derive(Default)]
    struct FakeSession {
        tagged: std::sync::atomic::AtomicBool,
    }
    #[derive(Default)]
    struct Counters {
        init: AtomicUsize,
        rollback: AtomicUsize,
        reset: AtomicUsize,
    }
    struct Io<'a>(&'a Counters);
    impl SessionIo for Io<'_> {
        fn init(&self) -> Result<()> {
            self.0.init.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }
        fn rollback(&self) -> bool {
            self.0.rollback.fetch_add(1, Ordering::SeqCst);
            true
        }
        fn reset_call_timeout(&self) -> bool {
            self.0.reset.fetch_add(1, Ordering::SeqCst);
            true
        }
    }

    #[test]
    fn pooled_checkout_inits_session_once_and_skips_read_rollback() {
        let pool_limit = 4usize;
        let sessions: Vec<FakeSession> = (0..pool_limit).map(|_| FakeSession::default()).collect();
        let c = Counters::default();
        for i in 0..100 {
            let s = &sessions[i % pool_limit];
            on_acquire(s.tagged.load(Ordering::SeqCst), &Io(&c)).unwrap();
            s.tagged.store(true, Ordering::SeqCst); // Retag on release.
            // Ordinary SQL error must not discard the session.
            let err = (i % 10 == 0).then_some("execute query: ORA-01555: snapshot too old");
            assert!(on_release(&Io(&c), err, true));
        }
        assert!(c.init.load(Ordering::SeqCst) <= pool_limit);
        assert_eq!(c.rollback.load(Ordering::SeqCst), 0);
        // Operations not declared read-only still roll back and re-init.
        let init_before = c.init.load(Ordering::SeqCst);
        assert!(on_release(&Io(&c), None, false));
        assert_eq!(c.rollback.load(Ordering::SeqCst), 1);
        assert_eq!(c.init.load(Ordering::SeqCst), init_before + 1);
    }

    /// A tagged pooled session must never carry caller-changed state or an open
    /// transaction to the next checkout: anything not declared read-only is
    /// rolled back and re-initialised (even after an ordinary SQL error), and a
    /// failed cleanup discards the session.
    #[test]
    fn non_read_only_release_always_rolls_back_and_reinitialises() {
        let c = Counters::default();
        for err in [None, Some("ORA-01555: snapshot too old")] {
            assert!(on_release(&Io(&c), err, false));
        }
        assert_eq!(c.rollback.load(Ordering::SeqCst), 2);
        assert_eq!(c.init.load(Ordering::SeqCst), 2);

        struct Failing(bool, bool);
        impl SessionIo for Failing {
            fn init(&self) -> Result<()> {
                if self.1 {
                    Err(Error::Backend("init".into()))
                } else {
                    Ok(())
                }
            }
            fn rollback(&self) -> bool {
                !self.0
            }
            fn reset_call_timeout(&self) -> bool {
                true
            }
        }
        assert!(
            !on_release(&Failing(true, false), None, false),
            "rollback failed"
        );
        assert!(
            !on_release(&Failing(false, true), None, false),
            "re-init failed"
        );
        assert!(on_release(&Failing(false, false), None, false));
    }

    #[test]
    fn only_connection_fatal_errors_drop_the_session() {
        let c = Counters::default();
        for ok in [
            "ORA-01555: snapshot too old",
            "ORA-00942: table or view does not exist",
        ] {
            assert!(on_release(&Io(&c), Some(ok), true), "{ok}");
        }
        for bad in [
            "ORA-03113: end-of-file on communication channel",
            "ORA-03114: not connected",
            "ORA-03135: connection lost contact",
            "DPI-1067: call timeout of 5000 ms exceeded",
            "snapshot planning deadline exceeded",
        ] {
            assert!(!on_release(&Io(&c), Some(bad), true), "{bad}");
        }
    }

    #[tokio::test(start_paused = true)]
    async fn oracle_circuit_breaker_prevents_00018_retry_storm() {
        let breaker = CircuitBreaker::standard();
        let attempts = Arc::new(Mutex::new(Vec::<Instant>::new()));
        let start = Instant::now();
        let mut tasks = Vec::new();
        for _ in 0..200 {
            let (b, a) = (Arc::clone(&breaker), Arc::clone(&attempts));
            tasks.push(tokio::spawn(async move {
                while start.elapsed() < Duration::from_secs(120) {
                    let a2 = Arc::clone(&a);
                    let r: Result<()> = acquire_with_retry(&b, "connect", 5, || {
                        let a3 = Arc::clone(&a2);
                        async move {
                            a3.lock().unwrap().push(Instant::now());
                            Err("ORA-00018: maximum number of sessions exceeded".to_string())
                        }
                    })
                    .await;
                    assert!(r.is_err());
                    tokio::time::sleep(Duration::from_millis(500)).await;
                }
            }));
        }
        for t in tasks {
            t.await.unwrap();
        }
        let at = attempts.lock().unwrap().clone();
        // 3 closed-state failures to open it, then half-open probes only.
        assert!(at.len() <= 20, "attempts {}", at.len());
        assert!(at.len() >= 4, "breaker must still probe: {}", at.len());
        // Probe gaps are jittered, not a fixed cadence.
        let gaps: Vec<_> = at.windows(2).map(|w| w[1] - w[0]).collect();
        let distinct: std::collections::HashSet<_> = gaps.iter().map(|g| g.as_millis()).collect();
        assert!(distinct.len() > 3, "gaps not jittered: {gaps:?}");
    }

    #[tokio::test(start_paused = true)]
    async fn breaker_closes_after_successful_probe_and_listener_retry_is_bounded() {
        let breaker = CircuitBreaker::new(2, Duration::from_secs(1), Duration::from_secs(8));
        let calls = Arc::new(AtomicUsize::new(0));
        // Listener-busy retried at most max_retries (+1 first try) times.
        let c = Arc::clone(&calls);
        let r: Result<()> = acquire_with_retry(&breaker, "connect", 3, move || {
            let c = Arc::clone(&c);
            async move {
                c.fetch_add(1, Ordering::SeqCst);
                Err("ORA-12516: TNS:listener could not find available handler".to_string())
            }
        })
        .await;
        assert!(r.is_err());
        assert!(calls.load(Ordering::SeqCst) <= 4);
        assert!(breaker.is_open());
        // Fast failure while open: no attempt is made.
        let before = calls.load(Ordering::SeqCst);
        let c = Arc::clone(&calls);
        let r: Result<()> = acquire_with_retry(&breaker, "connect", 3, move || {
            let c = Arc::clone(&c);
            async move {
                c.fetch_add(1, Ordering::SeqCst);
                Ok(())
            }
        })
        .await;
        assert!(r.unwrap_err().to_string().contains("circuit breaker open"));
        assert_eq!(calls.load(Ordering::SeqCst), before);
        // After the cooldown a probe succeeds and closes it.
        tokio::time::sleep(Duration::from_secs(9)).await;
        let r: Result<u8> = acquire_with_retry(&breaker, "connect", 3, || async { Ok(7u8) }).await;
        assert_eq!(r.unwrap(), 7);
        assert!(!breaker.is_open());
    }

    #[test]
    fn cancelled_probe_does_not_wedge_breaker() {
        let breaker = CircuitBreaker::new(1, Duration::from_millis(1), Duration::from_millis(2));
        breaker.admit().ok().unwrap().failure(true);
        std::thread::sleep(Duration::from_millis(60));
        // Probe admitted, then dropped without verdict (cancelled future).
        drop(breaker.admit().ok().unwrap());
        assert!(breaker.admit().is_ok());
    }

    #[tokio::test(start_paused = true)]
    async fn table_meta_cache_deduplicates_concurrent_lookups() {
        let cache = Arc::new(MetaCache::<u32>::new(TABLE_META_TTL));
        let fetches = Arc::new(AtomicUsize::new(0));
        let mut tasks = Vec::new();
        for _ in 0..50 {
            let (c, f) = (Arc::clone(&cache), Arc::clone(&fetches));
            tasks.push(tokio::spawn(async move {
                c.get_or_fetch("A.T", || async move {
                    f.fetch_add(1, Ordering::SeqCst);
                    tokio::time::sleep(Duration::from_millis(50)).await;
                    Ok(42)
                })
                .await
                .unwrap()
            }));
        }
        for t in tasks {
            assert_eq!(t.await.unwrap(), 42);
        }
        assert_eq!(fetches.load(Ordering::SeqCst), 1);
        // Within TTL: still cached. After TTL: refetched. Invalidate: refetched.
        let f = Arc::clone(&fetches);
        cache
            .get_or_fetch("A.T", || async move {
                f.fetch_add(1, Ordering::SeqCst);
                Ok(1)
            })
            .await
            .unwrap();
        assert_eq!(fetches.load(Ordering::SeqCst), 1);
        tokio::time::sleep(TABLE_META_TTL + Duration::from_secs(1)).await;
        let f = Arc::clone(&fetches);
        let v = cache
            .get_or_fetch("A.T", || async move {
                f.fetch_add(1, Ordering::SeqCst);
                Ok(2)
            })
            .await
            .unwrap();
        assert_eq!((v, fetches.load(Ordering::SeqCst)), (2, 2));
        cache.invalidate("A.T");
        let f = Arc::clone(&fetches);
        cache
            .get_or_fetch("A.T", || async move {
                f.fetch_add(1, Ordering::SeqCst);
                Ok(3)
            })
            .await
            .unwrap();
        assert_eq!(fetches.load(Ordering::SeqCst), 3);
    }

    #[tokio::test(start_paused = true)]
    async fn table_meta_cache_shares_failure_among_waiters_and_never_caches_it() {
        let cache = Arc::new(MetaCache::<u32>::new(TABLE_META_TTL));
        let fetches = Arc::new(AtomicUsize::new(0));
        let mut tasks = Vec::new();
        for _ in 0..20 {
            let (c, f) = (Arc::clone(&cache), Arc::clone(&fetches));
            tasks.push(tokio::spawn(async move {
                c.get_or_fetch("A.T", || async move {
                    f.fetch_add(1, Ordering::SeqCst);
                    tokio::time::sleep(Duration::from_millis(50)).await;
                    Err(Error::Backend("ORA-00018".into()))
                })
                .await
            }));
        }
        for t in tasks {
            assert!(t.await.unwrap().is_err());
        }
        assert_eq!(fetches.load(Ordering::SeqCst), 1);
        let v = cache.get_or_fetch("A.T", || async { Ok(9) }).await.unwrap();
        assert_eq!(v, 9);
    }

    #[test]
    fn effective_fetch_array_size_clamps_wide_rows() {
        let wide = vec![OracleColumnType::Varchar2 { byte_len: 4000 }; 100];
        let n = effective_fetch_array_size(5000, &wide);
        assert_eq!(n, 100, "wide rows clamp to the floor");
        let narrow = vec![
            OracleColumnType::Number {
                precision: Some(19),
                scale: Some(0),
            },
            OracleColumnType::Date,
            OracleColumnType::Varchar2 { byte_len: 64 },
        ];
        assert_eq!(effective_fetch_array_size(5000, &narrow), 5000);
        // A mid-width row is shrunk but stays within the 16 MiB budget.
        let mid = vec![OracleColumnType::Varchar2 { byte_len: 4000 }; 4];
        let n = effective_fetch_array_size(5000, &mid);
        assert!((100..5000).contains(&n));
        assert!(u64::from(n) * 4 * 4008 <= FETCH_BUFFER_TARGET_BYTES);
        // Configured value below the floor is honoured.
        assert_eq!(effective_fetch_array_size(50, &wide), 50);
    }
}
