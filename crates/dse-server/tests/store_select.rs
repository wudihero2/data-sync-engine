//! Independent store selection: SQLite single-node wiring, and fail-closed startup errors that
//! name the role and mode of an unreachable or misconfigured store.
use async_trait::async_trait;
use dse_core::traits::{Checkpoint, SecretProvider};
use dse_server::store_select::{BuildDeps, MetaStoreMode};
use dse_server::{
    AuditEntry, AuditStore, Role, StateStoreMode, StoreBundle, StoreConfig, StoreMode,
};
use serde_json::json;
use std::sync::Arc;

struct FakeSecrets;
#[async_trait]
impl SecretProvider for FakeSecrets {
    async fn resolve(&self, _reference: &str) -> dse_core::Result<String> {
        Ok("fake".into())
    }
}

fn deps() -> BuildDeps {
    BuildDeps {
        secrets: Some(Arc::new(FakeSecrets)),
        kube_client: None,
    }
}

fn audit_entry() -> AuditEntry {
    AuditEntry {
        id: 0,
        timestamp: chrono::Utc::now(),
        actor: "admin".into(),
        role: Role::Admin,
        action: "x".into(),
        target: "t".into(),
        before: None,
        after: None,
        result: "ok".into(),
        emergency: false,
        reason: None,
    }
}

#[tokio::test]
async fn local_coordination_with_sqlite_meta_audit_and_state_share_one_file() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("dse.sqlite");
    let mut cfg = StoreConfig::default();
    cfg.meta.meta = Some(MetaStoreMode::Sqlite);
    cfg.meta.sqlite_path = Some(path.display().to_string());
    cfg.state.mode = StateStoreMode::Sqlite;
    let b = StoreBundle::from_config_with(&cfg, deps()).await.unwrap();
    assert_eq!(b.mode, StoreMode::Local);
    b.config_store.put("k", None, json!(1)).await.unwrap();
    b.audit_store.append(audit_entry()).await.unwrap();
    b.state_store
        .save_batch(&[Checkpoint {
            table: "t".into(),
            token: 3,
            state: json!({"hw": 1}),
        }])
        .await
        .unwrap();
    // A second process (here: a second bundle) on the same file sees everything.
    let b2 = StoreBundle::from_config_with(&cfg, deps()).await.unwrap();
    assert_eq!(
        b2.config_store.get("k").await.unwrap().unwrap().value,
        json!(1)
    );
    assert_eq!(b2.audit_store.count().await.unwrap(), 1);
    assert_eq!(b2.state_store.load("t").await.unwrap().unwrap().token, 3);
    // Meta-column revisions go through the config store on backends without a native table.
    let rev = |version| dse_core::meta_columns::MetaColumnNamesRevision {
        table: "raw.t".into(),
        version,
        names: Default::default(),
        changed_by: "admin".into(),
        changed_at_ms: 1,
        reason: None,
    };
    b.meta_revision_store.append(&rev(1)).await.unwrap();
    b2.meta_revision_store.append(&rev(2)).await.unwrap();
    let got = b.meta_revision_store.list("raw.t").await.unwrap();
    assert_eq!(
        got.iter().map(|r| r.version).collect::<Vec<_>>(),
        vec![1, 2]
    );
}

#[tokio::test]
async fn audit_can_live_in_a_different_store_than_meta() {
    let dir = tempfile::tempdir().unwrap();
    let mut cfg = StoreConfig::default();
    cfg.meta.meta = Some(MetaStoreMode::Local);
    cfg.meta.audit = Some(MetaStoreMode::Sqlite);
    cfg.meta.sqlite_path = Some(dir.path().join("audit.sqlite").display().to_string());
    let b = StoreBundle::from_config_with(&cfg, deps()).await.unwrap();
    b.audit_store.append(audit_entry()).await.unwrap();
    // The metaStore stayed in memory; the audit row is in the SQLite file.
    let db = dse_store_sqlite::SqliteDb::open(dir.path().join("audit.sqlite"))
        .await
        .unwrap();
    assert_eq!(db.audit_store().count().await.unwrap(), 1);
}

async fn start_err(cfg: StoreConfig) -> String {
    StoreBundle::from_config_with(&cfg, deps())
        .await
        .err()
        .expect("startup must fail")
        .to_string()
}

#[tokio::test]
async fn unreachable_or_misconfigured_stores_stop_startup_with_the_role_and_mode() {
    // Doris metaStore on a closed port.
    let mut cfg = StoreConfig {
        mode: StoreMode::Pg,
        ..StoreConfig::default()
    };
    cfg.meta.meta = Some(MetaStoreMode::Doris);
    cfg.state.mode = StateStoreMode::Doris;
    cfg.state.doris.host = "127.0.0.1".into();
    cfg.state.doris.port = 1;
    cfg.pg_url = None;
    let e = start_err(cfg).await;
    assert!(e.contains("metaStore 'doris' is unreachable"), "{e}");

    // S3 metaStore on a closed port.
    let mut cfg = StoreConfig::default();
    cfg.meta.meta = None;
    cfg.meta.audit = Some(MetaStoreMode::S3);
    cfg.state.s3.endpoint = "http://127.0.0.1:1".into();
    let e = start_err(cfg).await;
    assert!(e.contains("auditStore 's3' is unreachable"), "{e}");

    // A pg role without DSE_PG_URL.
    let mut cfg = StoreConfig::default();
    cfg.meta.audit = Some(MetaStoreMode::Pg);
    let e = start_err(cfg).await;
    assert!(
        e.contains("auditStore 'pg'") && e.contains("DSE_PG_URL"),
        "{e}"
    );

    // sqlite without a path.
    let mut cfg = StoreConfig::default();
    cfg.state.mode = StateStoreMode::Sqlite;
    let e = start_err(cfg).await;
    assert!(
        e.contains("stateStore 'sqlite'") && e.contains("DSE_SQLITE_PATH"),
        "{e}"
    );

    // Impossible combinations are refused before connecting.
    let mut cfg = StoreConfig {
        mode: StoreMode::K8s,
        ..StoreConfig::default()
    };
    cfg.meta.meta = Some(MetaStoreMode::Sqlite);
    let e = start_err(cfg).await;
    assert!(e.contains("single-node"), "{e}");
}
