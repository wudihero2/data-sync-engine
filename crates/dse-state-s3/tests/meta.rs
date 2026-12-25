//! The S3 metadata stores pass the shared conformance suites on the in-memory operator and,
//! with `--features it`, on live S3 (a random prefix that is deleted afterwards).
use dse_core::conformance;
use dse_state_s3::S3MetaStore;
use opendal::{Operator, services};

fn memory() -> S3MetaStore {
    S3MetaStore::new(Operator::new(services::Memory::default()).unwrap())
}

#[tokio::test]
async fn memory_meta_stores_conform() {
    conformance::config_store(|| memory().config_store()).await;
    conformance::audit_store(|| memory().audit_store()).await;
    conformance::session_store(|| memory().session_store()).await;
    conformance::api_token_store(|| memory().api_token_store()).await;
    conformance::approval_store(|| memory().approval_store()).await;
}

#[tokio::test]
async fn audit_listing_uses_the_head_hint_and_survives_a_missing_one() {
    use dse_core::console::{AuditEntry, AuditStore, Role};
    let op = Operator::new(services::Memory::default()).unwrap();
    let store = S3MetaStore::new(op.clone()).audit_store();
    let entry = |n: u64| AuditEntry {
        id: 0,
        timestamp: chrono::Utc::now(),
        actor: format!("a{n}"),
        role: Role::Admin,
        action: "x".into(),
        target: "t".into(),
        before: None,
        after: None,
        result: "ok".into(),
        emergency: false,
        reason: None,
    };
    for n in 1..=12 {
        assert_eq!(store.append(entry(n)).await.unwrap(), n);
    }
    let ids = |v: Vec<AuditEntry>| v.into_iter().map(|e| e.id).collect::<Vec<_>>();
    assert_eq!(ids(store.list(3).await.unwrap()), vec![12, 11, 10]);
    op.delete("audit/head.json").await.unwrap();
    assert_eq!(ids(store.list(3).await.unwrap()), vec![12, 11, 10]);
    assert_eq!(store.count().await.unwrap(), 12);
    // A second store instance (another process) continues the sequence.
    let other = S3MetaStore::new(op).audit_store();
    assert_eq!(other.append(entry(13)).await.unwrap(), 13);
    assert_eq!(store.append(entry(14)).await.unwrap(), 14);
}

#[cfg(feature = "it")]
mod live {
    use super::*;
    use dse_core::Error;
    use dse_core::console::{ApprovalStatus, ApprovalStore};
    use dse_core::traits::ConfigStore;
    use serde_json::json;
    use std::sync::atomic::{AtomicU32, Ordering};

    static SEQ: AtomicU32 = AtomicU32::new(0);

    fn base() -> Option<(Vec<String>, String)> {
        let names = [
            "DSE_S3_ENDPOINT",
            "DSE_S3_BUCKET",
            "DSE_S3_ACCESS_KEY",
            "DSE_S3_SECRET_KEY",
        ];
        let v: Option<Vec<String>> = names
            .iter()
            .map(|n| std::env::var(n).ok().filter(|v| !v.is_empty()))
            .collect();
        let Some(v) = v else {
            assert!(
                std::env::var("DSE_IT_REQUIRED").as_deref() != Ok("1"),
                "all four DSE_S3 variables are required"
            );
            return None;
        };
        let unique = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let root = format!("dse_it_meta_{}_{unique}/", std::process::id());
        dse_state_s3::install_rustls_crypto_provider();
        Some((v, root))
    }

    fn op_at(v: &[String], root: &str) -> Operator {
        let s = services::S3::default()
            .endpoint(&v[0])
            .bucket(&v[1])
            .access_key_id(&v[2])
            .secret_access_key(&v[3])
            .region("us-east-1")
            .root(root);
        Operator::new(s).unwrap()
    }

    /// Delete everything under the test's own random prefix.
    async fn cleanup(s: &[String], root: &str) {
        let op = op_at(s, root);
        for e in op.list_with("").recursive(true).await.unwrap() {
            if !e.path().ends_with('/') {
                op.delete(e.path()).await.unwrap();
            }
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn live_s3_meta_stores_conform() {
        let Some((s, root)) = base() else { return };
        let fresh = || {
            let r = format!("{root}{}/", SEQ.fetch_add(1, Ordering::Relaxed));
            S3MetaStore::new(op_at(&s, &r))
        };
        assert!(fresh().supports_conditional_writes());
        conformance::config_store(|| fresh().config_store()).await;
        conformance::audit_store(|| fresh().audit_store()).await;
        conformance::session_store(|| fresh().session_store()).await;
        conformance::api_token_store(|| fresh().api_token_store()).await;
        conformance::approval_store(|| fresh().approval_store()).await;
        cleanup(&s, &root).await;
    }

    /// Separate store instances (separate in-process locks, as in two processes) rely on the
    /// backend's conditional writes alone: no lost config update, one approval winner.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn live_s3_conditional_writes_protect_several_writers() {
        let Some((s, root)) = base() else { return };
        let stores: Vec<_> = (0..4).map(|_| S3MetaStore::new(op_at(&s, &root))).collect();
        let mut tasks = tokio::task::JoinSet::new();
        for st in &stores {
            let cfg = st.config_store();
            tasks.spawn(async move {
                for _ in 0..5 {
                    loop {
                        let cur = cfg.get("counter").await.unwrap();
                        let (exp, n) = match &cur {
                            Some(e) => (Some(e.version), e.value.as_u64().unwrap() + 1),
                            None => (None, 1),
                        };
                        match cfg.put("counter", exp, json!(n)).await {
                            Ok(_) => break,
                            Err(Error::Conflict) => continue,
                            Err(e) => panic!("{e}"),
                        }
                    }
                }
            });
        }
        while let Some(r) = tasks.join_next().await {
            r.unwrap();
        }
        let cfg = stores[0].config_store();
        let e = cfg.get("counter").await.unwrap().unwrap();
        assert_eq!((e.version, e.value), (20, json!(20)));
        assert_eq!(cfg.config_version().await.unwrap(), 20);

        let req = dse_core::console::ApprovalRequest {
            id: 0,
            action: dse_core::console::DangerousAction::Replay,
            target_table: "S.T".into(),
            params: json!({}),
            reason: "r".into(),
            requested_by: "alice".into(),
            requested_at: chrono::Utc::now(),
            status: ApprovalStatus::Pending,
            decided_by: None,
            decided_at: None,
            decision_note: None,
            emergency: false,
            execution_stub: None,
        };
        let created = stores[0].approval_store().insert(req).await.unwrap();
        let mut tasks = tokio::task::JoinSet::new();
        for (n, st) in stores.iter().enumerate() {
            let ap = st.approval_store();
            let upd = dse_core::console::ApprovalRequest {
                status: ApprovalStatus::Rejected,
                decided_by: Some(format!("b{n}")),
                ..created.clone()
            };
            tasks.spawn(async move { ap.transition(upd.id, ApprovalStatus::Pending, upd).await });
        }
        let mut ok = 0;
        while let Some(r) = tasks.join_next().await {
            match r.unwrap() {
                Ok(_) => ok += 1,
                Err(Error::Conflict) => {}
                Err(e) => panic!("{e}"),
            }
        }
        assert_eq!(ok, 1, "exactly one approver wins across writers");
        // Ids allocated by different instances never collide.
        let mut ids = std::collections::BTreeSet::new();
        let mut tasks = tokio::task::JoinSet::new();
        for st in &stores {
            let ap = st.approval_store();
            let r = created.clone();
            tasks.spawn(async move { ap.insert(r).await.unwrap().id });
        }
        while let Some(id) = tasks.join_next().await {
            assert!(ids.insert(id.unwrap()));
        }
        assert_eq!(ids.len(), 4);
        cleanup(&s, &root).await;
    }
}

/// DQ results persist in the S3 meta store (bounded ring per table, no config bump).
#[tokio::test]
async fn memory_meta_store_keeps_dq_results() {
    dse_dq::sink::conformance(std::sync::Arc::new(memory().config_store())).await;
}
