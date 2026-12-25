//! Cooperative cancel: reconcile stops between rounds (read-only; nothing saved).

use async_trait::async_trait;
use dse_core::{CancelToken, Error, Result};
use dse_reconcile::testing::MemSide;
use dse_reconcile::{BucketDigest, Key, KeySide, Probe, ReconcileRequest, SerialRange, reconcile};
use std::sync::atomic::{AtomicU32, Ordering};

/// Oracle side that cancels `token` after its first query; `digests` counts every query.
struct CancelAfterFirstDigest {
    inner: MemSide,
    token: Option<CancelToken>,
    digests: AtomicU32,
}

#[async_trait]
impl KeySide for CancelAfterFirstDigest {
    async fn digests(&self, probes: &[Probe]) -> Result<Vec<BucketDigest>> {
        let r = self.inner.digests(probes).await;
        if self.digests.fetch_add(1, Ordering::SeqCst) == 0
            && let Some(t) = &self.token
        {
            t.cancel("test cancel");
        }
        r
    }
    async fn keys(&self, ranges: &[SerialRange]) -> Result<Vec<Key>> {
        self.digests.fetch_add(1, Ordering::SeqCst);
        self.inner.keys(ranges).await
    }
}

fn sides(token: Option<CancelToken>) -> (CancelAfterFirstDigest, MemSide, ReconcileRequest) {
    let keys: Vec<Key> = (1..5_000).map(|serial| Key { serial, op: 'I' }).collect();
    // The log misses one key: the top-level digest finds a differing bucket to refine.
    let log = MemSide::new(keys.iter().filter(|k| k.serial != 2_345).copied());
    let oracle = CancelAfterFirstDigest {
        inner: MemSide::new(keys),
        token,
        digests: AtomicU32::new(0),
    };
    (
        oracle,
        log,
        ReconcileRequest::new(SerialRange::new(1, 5_000), 1_000, 4_999),
    )
}

#[tokio::test]
async fn reconcile_stops_between_rounds_when_cancelled() {
    let token = CancelToken::new();
    let (oracle, log, req) = sides(Some(token.clone()));
    let err = token
        .clone()
        .scope(reconcile(&oracle, &log, &req))
        .await
        .unwrap_err();
    assert!(matches!(err, Error::Cancelled(_)), "{err}");
    assert!(
        err.to_string().contains("reconcile between rounds"),
        "{err}"
    );
    // Only the top-level digest ran; no refinement round (digest or key query) started.
    assert_eq!(oracle.digests.load(Ordering::SeqCst), 1);

    // Control: without a cancel the same comparison refines and finds the missing key.
    let (oracle, log, req) = sides(None);
    let rep = reconcile(&oracle, &log, &req).await.unwrap();
    assert!(oracle.digests.load(Ordering::SeqCst) > 1);
    assert_eq!(rep.missing_keys.len(), 1);
}
