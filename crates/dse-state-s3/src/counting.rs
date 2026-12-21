//! Request accounting for object-store load budgets (see "Backend load budgets" in
//! `docs/testing.md`).
//!
//! [`CountingLayer`] wraps an OpenDAL operator and counts every backend request by kind (`GET`,
//! `PUT`, `LIST`, `HEAD`, `DELETE`), including failed attempts and attempts retried by an outer
//! `RetryLayer`. [`CountingLayer::fail`] makes every request fail with a temporary error,
//! simulating an S3 or MinIO outage. Failures are injected at the I/O call, not when the reader,
//! writer or lister is created, so the outer `RetryLayer` takes its async (timer-driven) path
//! and Tokio virtual time controls the backoff.
//!
//! Place the layer on the raw operator before handing it to a store, so the store's own retry
//! layer sits above it:
//!
//! ```
//! use dse_state_s3::counting::{CountingLayer, ObjectOp};
//! let counts = CountingLayer::default();
//! let op = opendal::Operator::new(opendal::services::Memory::default())
//!     .unwrap()
//!     .layer(counts.clone());
//! let _store = dse_state_s3::S3StateStore::new(op);
//! assert_eq!(counts.get(ObjectOp::List), 0);
//! ```
use opendal_core::raw::*;
use opendal_core::*;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

/// Billable object-store request kinds.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum ObjectOp {
    Get,
    Put,
    List,
    Head,
    Delete,
    Other,
}

const KINDS: [ObjectOp; 6] = [
    ObjectOp::Get,
    ObjectOp::Put,
    ObjectOp::List,
    ObjectOp::Head,
    ObjectOp::Delete,
    ObjectOp::Other,
];

impl ObjectOp {
    fn index(self) -> usize {
        self as usize
    }
}

#[derive(Debug, Default)]
struct Shared {
    counts: [AtomicU64; 6],
    failing: AtomicBool,
    attempts: Mutex<Vec<(ObjectOp, tokio::time::Instant)>>,
}

/// Counts requests by [`ObjectOp`] and optionally fails all of them. Clones share counters.
#[derive(Debug, Clone, Default)]
pub struct CountingLayer {
    shared: Arc<Shared>,
}

impl CountingLayer {
    /// Requests of `kind` so far, failed attempts included.
    pub fn get(&self, kind: ObjectOp) -> u64 {
        self.shared.counts[kind.index()].load(Ordering::Relaxed)
    }

    /// All requests so far.
    pub fn total(&self) -> u64 {
        KINDS.iter().map(|k| self.get(*k)).sum()
    }

    /// `(kind, count)` for every kind with at least one request.
    pub fn snapshot(&self) -> Vec<(ObjectOp, u64)> {
        KINDS
            .iter()
            .map(|k| (*k, self.get(*k)))
            .filter(|(_, n)| *n > 0)
            .collect()
    }

    /// Reset all counters and the attempt log.
    pub fn reset(&self) {
        for c in &self.shared.counts {
            c.store(0, Ordering::Relaxed);
        }
        self.attempts_log().clear();
    }

    /// While `true`, every request fails with a temporary `Unexpected` error.
    pub fn fail(&self, failing: bool) {
        self.shared.failing.store(failing, Ordering::SeqCst);
    }

    /// Tokio instants of every request so far (virtual time under `start_paused`).
    pub fn attempts(&self) -> Vec<(ObjectOp, tokio::time::Instant)> {
        self.attempts_log().clone()
    }

    fn attempts_log(&self) -> std::sync::MutexGuard<'_, Vec<(ObjectOp, tokio::time::Instant)>> {
        self.shared
            .attempts
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    fn record(&self, kind: ObjectOp) -> Result<()> {
        self.shared.counts[kind.index()].fetch_add(1, Ordering::Relaxed);
        self.attempts_log()
            .push((kind, tokio::time::Instant::now()));
        if self.shared.failing.load(Ordering::SeqCst) {
            return Err(
                Error::new(ErrorKind::Unexpected, "injected object store outage").set_temporary(),
            );
        }
        Ok(())
    }
}

impl Layer for CountingLayer {
    fn apply_service(&self, inner: Servicer) -> Servicer {
        Arc::new(CountingService {
            inner,
            layer: self.clone(),
        })
    }
}

#[derive(Debug)]
struct CountingService {
    inner: Servicer,
    layer: CountingLayer,
}

/// Wraps a reader, writer, lister or deleter and counts its I/O calls.
struct Counted<R> {
    inner: R,
    layer: CountingLayer,
    listed: bool,
}

impl<R> Counted<R> {
    fn new(inner: R, layer: &CountingLayer) -> Self {
        Self {
            inner,
            layer: layer.clone(),
            listed: false,
        }
    }
}

impl Service for CountingService {
    type Reader = Counted<oio::Reader>;
    type Writer = Counted<oio::Writer>;
    type Lister = Counted<oio::Lister>;
    type Deleter = Counted<oio::Deleter>;
    type Copier = oio::Copier;
    type Composer = oio::Composer;

    fn info(&self) -> ServiceInfo {
        self.inner.info()
    }

    fn capability(&self) -> Capability {
        self.inner.capability()
    }

    fn hints(&self) -> Hints {
        self.inner.hints()
    }

    async fn create_dir(
        &self,
        ctx: &OperationContext,
        path: &str,
        args: OpCreateDir,
    ) -> Result<RpCreateDir> {
        self.layer.record(ObjectOp::Put)?;
        self.inner.create_dir(ctx, path, args).await
    }

    async fn stat(&self, ctx: &OperationContext, path: &str, args: OpStat) -> Result<RpStat> {
        self.layer.record(ObjectOp::Head)?;
        self.inner.stat(ctx, path, args).await
    }

    fn read(&self, ctx: &OperationContext, path: &str, args: OpRead) -> Result<Self::Reader> {
        self.inner
            .read(ctx, path, args)
            .map(|r| Counted::new(r, &self.layer))
    }

    fn write(&self, ctx: &OperationContext, path: &str, args: OpWrite) -> Result<Self::Writer> {
        self.inner
            .write(ctx, path, args)
            .map(|w| Counted::new(w, &self.layer))
    }

    fn delete(&self, ctx: &OperationContext) -> Result<Self::Deleter> {
        self.inner.delete(ctx).map(|d| Counted::new(d, &self.layer))
    }

    fn list(&self, ctx: &OperationContext, path: &str, args: OpList) -> Result<Self::Lister> {
        self.inner
            .list(ctx, path, args)
            .map(|l| Counted::new(l, &self.layer))
    }

    fn copy(
        &self,
        ctx: &OperationContext,
        from: &str,
        to: &str,
        args: OpCopy,
    ) -> Result<Self::Copier> {
        self.layer.record(ObjectOp::Other)?;
        self.inner.copy(ctx, from, to, args)
    }

    fn compose(&self, ctx: &OperationContext, to: &str, args: OpCompose) -> Result<Self::Composer> {
        self.layer.record(ObjectOp::Other)?;
        self.inner.compose(ctx, to, args)
    }

    async fn rename(
        &self,
        ctx: &OperationContext,
        from: &str,
        to: &str,
        args: OpRename,
    ) -> Result<RpRename> {
        self.layer.record(ObjectOp::Other)?;
        self.inner.rename(ctx, from, to, args).await
    }

    async fn restore(
        &self,
        ctx: &OperationContext,
        path: &str,
        args: OpRestore,
    ) -> Result<RpRestore> {
        self.layer.record(ObjectOp::Other)?;
        self.inner.restore(ctx, path, args).await
    }

    async fn presign(
        &self,
        ctx: &OperationContext,
        path: &str,
        args: OpPresign,
    ) -> Result<RpPresign> {
        self.inner.presign(ctx, path, args).await
    }
}

impl<R: oio::Read> oio::Read for Counted<R> {
    fn check_range(&self, range: BytesRange) -> Result<()> {
        self.inner.check_range(range)
    }

    async fn open(&self, range: BytesRange) -> Result<(RpRead, Box<dyn oio::ReadStreamDyn>)> {
        self.layer.record(ObjectOp::Get)?;
        self.inner.open(range).await
    }

    async fn read(&self, range: BytesRange) -> Result<(RpRead, Buffer)> {
        self.layer.record(ObjectOp::Get)?;
        self.inner.read(range).await
    }
}

impl<W: oio::Write> oio::Write for Counted<W> {
    async fn write(&mut self, bs: Buffer) -> Result<()> {
        self.inner.write(bs).await
    }

    async fn copy_from(&mut self, path: &str, args: OpRead, range: BytesRange) -> Result<()> {
        self.inner.copy_from(path, args, range).await
    }

    /// The single-part PUT happens when the writer closes.
    async fn close(&mut self) -> Result<Metadata> {
        self.layer.record(ObjectOp::Put)?;
        self.inner.close().await
    }

    async fn abort(&mut self) -> Result<()> {
        self.inner.abort().await
    }
}

impl<L: oio::List> oio::List for Counted<L> {
    /// One LIST request per listing (the test backends return a single page). Failed first
    /// pages are counted on every attempt.
    async fn next(&mut self) -> Result<Option<oio::Entry>> {
        if !self.listed {
            self.layer.record(ObjectOp::List)?;
            self.listed = true;
        }
        self.inner.next().await
    }
}

impl<D: oio::Delete> oio::Delete for Counted<D> {
    async fn delete(&mut self, path: &str, args: OpDelete) -> Result<()> {
        self.layer.record(ObjectOp::Delete)?;
        self.inner.delete(path, args).await
    }

    async fn close(&mut self) -> Result<()> {
        self.inner.close().await
    }
}
