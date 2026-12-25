//! Cooperative job cancellation.
//!
//! A [`CancelToken`] is set by the worker when an operator asks to cancel a running job (see
//! `dse_jobs::cancel`). Job loops call [`CancelToken::check`] only at **safe points**: between
//! splits, between batches, before a swap. Never in the middle of a write or a swap. A
//! cancelled job ends with [`Error::Cancelled`] and is not retried.
//!
//! The worker runs each job inside [`CancelToken::scope`], so code deep in a job reaches the
//! token with [`CancelToken::current`] without threading it through every signature. A task
//! spawned by the job does not inherit the scope: capture `current()` before spawning and
//! pass it in (or `scope` the spawned future again).

use crate::{Error, Result};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

tokio::task_local! {
    static CURRENT: CancelToken;
}

#[derive(Debug, Default)]
struct Inner {
    cancelled: AtomicBool,
    reason: Mutex<Option<String>>,
}

/// Cheap, cloneable cancel flag. The default token is never cancelled.
#[derive(Debug, Clone, Default)]
pub struct CancelToken(Option<Arc<Inner>>);

impl CancelToken {
    /// A token that can be cancelled.
    pub fn new() -> Self {
        Self(Some(Arc::default()))
    }

    /// A token that is never cancelled (same as `default()`).
    pub fn none() -> Self {
        Self(None)
    }

    /// Request cancellation. Idempotent; the first reason is kept.
    pub fn cancel(&self, reason: impl Into<String>) {
        if let Some(i) = &self.0 {
            if let Ok(mut r) = i.reason.lock()
                && r.is_none()
            {
                *r = Some(reason.into());
            }
            i.cancelled.store(true, Ordering::SeqCst);
        }
    }

    pub fn is_cancelled(&self) -> bool {
        self.0
            .as_ref()
            .is_some_and(|i| i.cancelled.load(Ordering::SeqCst))
    }

    /// The reason given to [`Self::cancel`], if cancelled.
    pub fn reason(&self) -> Option<String> {
        self.0
            .as_ref()
            .filter(|i| i.cancelled.load(Ordering::SeqCst))
            .and_then(|i| i.reason.lock().ok().and_then(|r| r.clone()))
    }

    /// Safe point: `Err(Error::Cancelled)` naming `at` if cancellation was requested.
    pub fn check(&self, at: &str) -> Result<()> {
        if self.is_cancelled() {
            let why = self.reason().unwrap_or_else(|| "cancel requested".into());
            return Err(Error::Cancelled(format!("{why}; stopped {at}")));
        }
        Ok(())
    }

    /// The token of the job running in this task, or a never-cancelled one outside a job.
    pub fn current() -> Self {
        CURRENT.try_with(Clone::clone).unwrap_or_default()
    }

    /// Run `fut` with `self` as [`Self::current`].
    pub async fn scope<F: std::future::Future>(self, fut: F) -> F::Output {
        CURRENT.scope(self, fut).await
    }
}

/// Safe point on the current job's token ([`CancelToken::current`]).
pub fn check_cancelled(at: &str) -> Result<()> {
    CancelToken::current().check(at)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn scoped_token_is_current_and_reports_reason() {
        assert!(check_cancelled("outside").is_ok());
        let t = CancelToken::new();
        let t2 = t.clone();
        t.clone()
            .scope(async move {
                assert!(check_cancelled("before").is_ok());
                t2.cancel("operator alice");
                t2.cancel("second reason ignored");
                let err = check_cancelled("between splits").unwrap_err();
                assert!(matches!(err, Error::Cancelled(_)));
                assert_eq!(
                    err.to_string(),
                    "cancelled: operator alice; stopped between splits"
                );
            })
            .await;
        assert!(t.is_cancelled());
        assert!(!CancelToken::none().is_cancelled());
        CancelToken::none().cancel("no-op");
        assert!(CancelToken::none().check("x").is_ok());
    }
}
