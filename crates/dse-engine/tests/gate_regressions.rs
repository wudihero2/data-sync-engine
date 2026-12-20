use async_trait::async_trait;
use dse_coord_local::{Local, SystemClock};
use dse_core::{
    Error, Result,
    traits::{ConcurrencyLimiter, Lease},
};
use dse_engine::{MemoryNotifier, WriteGate};
use std::{
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

struct FailSecond {
    local: Arc<Local>,
    calls: AtomicUsize,
}
#[async_trait]
impl ConcurrencyLimiter for FailSecond {
    async fn acquire(
        &self,
        scope: &str,
        owner: &str,
        limit: usize,
        ttl: Duration,
    ) -> Result<Option<Lease>> {
        if self.calls.fetch_add(1, Ordering::SeqCst) == 1 {
            return Err(Error::Backend("injected".into()));
        }
        self.local.acquire(scope, owner, limit, ttl).await
    }
    async fn renew(&self, lease: &Lease, ttl: Duration) -> Result<()> {
        self.local.renew(lease, ttl).await
    }
    async fn release(&self, lease: &Lease) -> Result<()> {
        self.local.release(lease).await
    }
}

#[tokio::test]
async fn drain_error_reopens_gate() {
    let clock = Arc::new(SystemClock::default());
    let local = Arc::new(Local::new(clock.clone()));
    let limiter = Arc::new(FailSecond {
        local: local.clone(),
        calls: AtomicUsize::new(0),
    });
    let gate = WriteGate::new(
        limiter,
        local,
        Arc::new(MemoryNotifier::new()),
        clock,
        2,
        Duration::from_secs(10),
    );
    assert!(
        gate.acquire_exclusive("t", "swap", Duration::ZERO, Duration::ZERO)
            .await
            .is_err()
    );
    let a = gate.acquire_shared("t", "a").await.unwrap();
    let b = gate.acquire_shared("t", "b").await.unwrap();
    a.release().await.unwrap();
    b.release().await.unwrap();
    gate.acquire_exclusive("t", "swap2", Duration::ZERO, Duration::ZERO)
        .await
        .unwrap()
        .release()
        .await
        .unwrap();
}

#[tokio::test]
async fn long_writer_keeps_slot() {
    let clock = Arc::new(SystemClock::default());
    let local = Arc::new(Local::new(clock.clone()));
    let gate = WriteGate::new(
        local.clone(),
        local,
        Arc::new(MemoryNotifier::new()),
        clock,
        1,
        Duration::from_millis(90),
    );
    let writer = gate.acquire_shared("t", "writer").await.unwrap();
    tokio::time::sleep(Duration::from_millis(240)).await;
    assert!(
        gate.acquire_exclusive("t", "swap", Duration::ZERO, Duration::ZERO)
            .await
            .is_err()
    );
    writer.release().await.unwrap();
}

#[tokio::test]
async fn exclusive_renews_slots_and_swap_lease_and_drop_stops_renewal() {
    let clock = Arc::new(SystemClock::default());
    let local = Arc::new(Local::new(clock.clone()));
    let gate = WriteGate::new(
        local.clone(),
        local.clone(),
        Arc::new(MemoryNotifier::new()),
        clock,
        1,
        Duration::from_millis(90),
    );
    let permit = gate
        .acquire_exclusive("t", "swap", Duration::ZERO, Duration::ZERO)
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(240)).await;
    assert!(!permit.is_lost());
    assert!(
        local
            .acquire("table:t:write", "writer", 1, Duration::from_secs(1))
            .await
            .unwrap()
            .is_none()
    );
    assert!(
        dse_core::traits::LeaseStore::acquire(
            local.as_ref(),
            "table:t:write:swap",
            "swap2",
            Duration::from_secs(1)
        )
        .await
        .unwrap()
        .is_none()
    );
    drop(permit);
    tokio::time::sleep(Duration::from_millis(150)).await;
    assert!(
        local
            .acquire("table:t:write", "writer", 1, Duration::from_secs(1))
            .await
            .unwrap()
            .is_some()
    );
}

#[tokio::test]
async fn lost_lease_is_reported_by_guard() {
    let clock = Arc::new(dse_engine::ManualClock::new(0));
    let local = Arc::new(Local::new(clock.clone()));
    let gate = WriteGate::new(
        local.clone(),
        local,
        Arc::new(MemoryNotifier::new()),
        clock.clone(),
        1,
        Duration::from_millis(90),
    );
    let permit = gate.acquire_shared("t", "writer").await.unwrap();
    clock.advance(Duration::from_secs(1));
    tokio::time::sleep(Duration::from_millis(60)).await;
    assert!(permit.is_lost());
    assert!(matches!(permit.guard().check(), Err(Error::StaleToken)));
}

#[tokio::test]
async fn cancelled_drain_does_not_leave_local_gate_closed() {
    let clock = Arc::new(SystemClock::default());
    let local = Arc::new(Local::new(clock.clone()));
    let gate = WriteGate::new(
        local.clone(),
        local,
        Arc::new(MemoryNotifier::new()),
        clock,
        1,
        Duration::from_millis(90),
    );
    let writer = gate.acquire_shared("t", "writer").await.unwrap();
    // The only slot remains occupied. Cancel after the drain starts waiting.
    let result = tokio::time::timeout(
        Duration::from_millis(20),
        gate.acquire_exclusive("t", "swap", Duration::from_secs(5), Duration::from_secs(1)),
    )
    .await;
    assert!(result.is_err());
    writer.release().await.unwrap();
    tokio::time::sleep(Duration::from_millis(150)).await;
    gate.acquire_shared("t", "next")
        .await
        .unwrap()
        .release()
        .await
        .unwrap();
}

// Each RPC takes one second of virtual time. Concurrent calls share that second.
struct SlowSlots {
    local: Arc<Local>,
    clock: Arc<dse_engine::ManualClock>,
    origin: tokio::time::Instant,
}

#[async_trait]
impl ConcurrencyLimiter for SlowSlots {
    async fn acquire(
        &self,
        scope: &str,
        owner: &str,
        limit: usize,
        ttl: Duration,
    ) -> Result<Option<Lease>> {
        tokio::time::sleep(Duration::from_secs(1)).await;
        self.clock.advance(
            self.origin
                .elapsed()
                .saturating_sub(Duration::from_millis(self.clock.now_ms())),
        );
        self.local.acquire(scope, owner, limit, ttl).await
    }
    async fn renew(&self, lease: &Lease, ttl: Duration) -> Result<()> {
        self.local.renew(lease, ttl).await
    }
    async fn release(&self, lease: &Lease) -> Result<()> {
        self.local.release(lease).await
    }
}

#[tokio::test(start_paused = true)]
async fn drain_32_slots_waits_for_holders_together() {
    let clock = Arc::new(dse_engine::ManualClock::new(0));
    let local = Arc::new(Local::new(clock.clone()));
    let ttl = Duration::from_secs(120);
    let scope = "table:t:write";
    let mut writers = Vec::new();
    for _ in 0..8 {
        writers.push(
            local
                .acquire(scope, "writer", 32, ttl)
                .await
                .unwrap()
                .unwrap(),
        );
    }
    let limiter = Arc::new(SlowSlots {
        local: local.clone(),
        clock: clock.clone(),
        origin: tokio::time::Instant::now(),
    });
    let gate = WriteGate::new(
        limiter,
        local.clone(),
        Arc::new(MemoryNotifier::new()),
        clock.clone(),
        32,
        ttl,
    );
    let drain = gate.acquire_exclusive(
        "t",
        "swap",
        Duration::from_secs(30),
        Duration::from_millis(20),
    );
    let release = async {
        tokio::time::sleep(Duration::from_millis(1500)).await;
        for writer in writers {
            local.release(&writer).await.unwrap();
        }
    };
    let (permit, ()) = tokio::join!(drain, release);
    let permit = permit.unwrap();
    assert!(
        (2000..3000).contains(&clock.now_ms()),
        "drain took {}ms",
        clock.now_ms()
    );
    assert!(
        local
            .acquire(scope, "remote", 32, ttl)
            .await
            .unwrap()
            .is_none()
    );
    permit.release().await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn drain_deadline_cancels_slow_round_and_releases_partial_grants() {
    let clock = Arc::new(dse_engine::ManualClock::new(0));
    let local = Arc::new(Local::new(clock.clone()));
    let ttl = Duration::from_secs(120);
    let scope = "table:t:write";
    let writer = local
        .acquire(scope, "writer", 32, ttl)
        .await
        .unwrap()
        .unwrap();
    let start = tokio::time::Instant::now();
    let limiter = Arc::new(SlowSlots {
        local: local.clone(),
        clock: clock.clone(),
        origin: start,
    });
    let alerts = Arc::new(MemoryNotifier::new());
    let gate = WriteGate::new(limiter, local.clone(), alerts.clone(), clock, 32, ttl);
    // Round one grants 31 slots. The remaining request is still in flight
    // when the same deadline expires halfway through round two.
    let budget = Duration::from_millis(1500);
    assert!(matches!(
        gate.acquire_exclusive("t", "swap", budget, Duration::from_millis(20))
            .await,
        Err(Error::Busy)
    ));
    assert_eq!(start.elapsed(), budget);
    assert_eq!(alerts.alerts().len(), 1);
    local.release(&writer).await.unwrap();
    let permit = gate
        .acquire_exclusive("t", "retry", Duration::from_secs(2), Duration::ZERO)
        .await
        .unwrap();
    permit.release().await.unwrap();
}
