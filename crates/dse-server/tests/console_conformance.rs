//! The in-memory console stores pass the shared dse-core conformance suites.
use dse_core::conformance;
use dse_server::{
    InMemoryApiTokenStore, InMemoryApprovalStore, InMemoryAuditStore, InMemorySessionStore,
};

#[tokio::test]
async fn in_memory_audit_store_conforms() {
    conformance::audit_store(InMemoryAuditStore::new).await;
}

#[tokio::test]
async fn in_memory_session_store_conforms() {
    conformance::session_store(InMemorySessionStore::new).await;
}

#[tokio::test]
async fn in_memory_api_token_store_conforms() {
    conformance::api_token_store(InMemoryApiTokenStore::new).await;
}

#[tokio::test]
async fn in_memory_approval_store_conforms() {
    conformance::approval_store(InMemoryApprovalStore::new).await;
}
