//! In-process fake Kubernetes `coordination.k8s.io/v1 Lease` API server for cluster-free tests.
//!
//! Implements real `GET`, `POST`, and `PUT` endpoints with atomic `resourceVersion` CAS (`409
//! Conflict` on concurrent/stale updates) and authentic Kubernetes `Status` error payloads.
//! Supports:
//! - Direct `tower::service_fn` injection into [`kube::Client::new`] with per-pod network
//!   partition toggles (`partition_pod` / `heal_pod`), AND
//! - Binding a real loopback TCP listener (`127.0.0.1:0`) for testing standard
//!   `kube::Client::try_from(kube::Config::new(uri))`.

use axum::Json;
use axum::Router;
use axum::body::Body as AxumBody;
use axum::extract::{Path, State};
use axum::http::{Request, Response, StatusCode};
use axum::response::IntoResponse;
use axum::routing::{get, post};
use http_body_util::BodyExt;
use k8s_openapi::ByteString;
use k8s_openapi::api::coordination::v1::Lease as K8sLease;
use k8s_openapi::api::core::v1::Secret as K8sSecret;
use k8s_openapi::apimachinery::pkg::apis::meta::v1::ObjectMeta;
use kube::Client;
use kube::client::Body as KubeBody;
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet};
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use tokio::net::TcpListener;
use tokio::sync::{RwLock, oneshot};
use tower::{ServiceExt, service_fn};

#[derive(Default)]
struct LeaseStoreInner {
    leases: RwLock<BTreeMap<(String, String), K8sLease>>,
    secrets: RwLock<BTreeMap<(String, String), K8sSecret>>,
    rv_seq: AtomicU64,
    partitioned_pods: RwLock<BTreeSet<String>>,
    counts: RequestCounters,
}

/// Per-method request counters for load-budget tests ("Backend load budgets" in
/// `docs/testing.md`).
#[derive(Default)]
struct RequestCounters {
    get: AtomicU64,
    put: AtomicU64,
    post: AtomicU64,
    other: AtomicU64,
    partitioned: AtomicU64,
}

/// Requests the fake API server received, by HTTP method. `partitioned` counts attempts from
/// partitioned pods, which never reach the server and are not in the other fields.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct K8sRequestCounts {
    pub get: u64,
    pub put: u64,
    pub post: u64,
    pub other: u64,
    pub partitioned: u64,
}

impl K8sRequestCounts {
    /// Requests that reached the API server.
    pub fn served(&self) -> u64 {
        self.get + self.put + self.post + self.other
    }
}

/// Fake Kubernetes `coordination.k8s.io/v1 Lease` API server with `resourceVersion` CAS and
/// per-pod network partition simulation.
#[derive(Clone, Default)]
pub struct FakeK8sLeaseServer {
    inner: Arc<LeaseStoreInner>,
}

/// Handle for a fake K8s Lease server bound on loopback TCP (`127.0.0.1:0`).
pub struct BoundFakeK8sServer {
    pub addr: SocketAddr,
    shutdown_tx: Option<oneshot::Sender<()>>,
    task: tokio::task::JoinHandle<()>,
}

impl BoundFakeK8sServer {
    pub fn uri(&self) -> String {
        format!("http://{}", self.addr)
    }

    pub async fn shutdown(mut self) {
        if let Some(tx) = self.shutdown_tx.take() {
            let _ = tx.send(());
        }
        let _ = self.task.await;
    }
}

impl FakeK8sLeaseServer {
    pub fn new() -> Self {
        Self::default()
    }

    /// Requests received so far from clients built by [`Self::client_for_pod`].
    pub fn request_counts(&self) -> K8sRequestCounts {
        let c = &self.inner.counts;
        K8sRequestCounts {
            get: c.get.load(Ordering::Relaxed),
            put: c.put.load(Ordering::Relaxed),
            post: c.post.load(Ordering::Relaxed),
            other: c.other.load(Ordering::Relaxed),
            partitioned: c.partitioned.load(Ordering::Relaxed),
        }
    }

    /// Reset the request counters.
    pub fn reset_request_counts(&self) {
        let c = &self.inner.counts;
        for n in [&c.get, &c.put, &c.post, &c.other, &c.partitioned] {
            n.store(0, Ordering::Relaxed);
        }
    }

    /// Isolate `pod_id` from the Kubernetes API server (all API calls from that pod's client
    /// fail with a transport error until [`Self::heal_pod`] is called).
    pub async fn partition_pod(&self, pod_id: &str) {
        self.inner
            .partitioned_pods
            .write()
            .await
            .insert(pod_id.to_string());
    }

    /// Restore Kubernetes API connectivity for `pod_id`.
    pub async fn heal_pod(&self, pod_id: &str) {
        self.inner.partitioned_pods.write().await.remove(pod_id);
    }

    /// Seed or update a Kubernetes `core/v1 Secret` key in the fake API server so pods can
    /// resolve it through [`crate::K8sSecretProvider`].
    pub async fn put_secret(&self, ns: &str, name: &str, key: &str, value: &str) {
        let mut guard = self.inner.secrets.write().await;
        let entry = guard
            .entry((ns.to_string(), name.to_string()))
            .or_insert_with(|| K8sSecret {
                metadata: ObjectMeta {
                    name: Some(name.to_string()),
                    namespace: Some(ns.to_string()),
                    ..Default::default()
                },
                data: Some(BTreeMap::new()),
                ..Default::default()
            });
        entry
            .data
            .get_or_insert_with(BTreeMap::new)
            .insert(key.to_string(), ByteString(value.as_bytes().to_vec()));
    }

    /// Build a real [`kube::Client`] backed by this fake API server via `tower::service_fn`,
    /// tagged with `pod_id` so network partitions can be toggled per pod.
    pub fn client_for_pod(&self, pod_id: impl Into<String>, default_namespace: &str) -> Client {
        crate::install_rustls_crypto_provider();
        let router = self.router();
        let inner = Arc::clone(&self.inner);
        let pod = pod_id.into();

        let svc = service_fn(move |req: Request<KubeBody>| {
            let router = router.clone();
            let inner = Arc::clone(&inner);
            let pod = pod.clone();
            async move {
                if inner.partitioned_pods.read().await.contains(&pod) {
                    inner.counts.partitioned.fetch_add(1, Ordering::Relaxed);
                    return Err::<Response<AxumBody>, std::io::Error>(std::io::Error::new(
                        std::io::ErrorKind::ConnectionReset,
                        format!("simulated network partition: pod '{pod}' cannot reach K8s API"),
                    ));
                }
                let counter = match *req.method() {
                    http::Method::GET => &inner.counts.get,
                    http::Method::PUT => &inner.counts.put,
                    http::Method::POST => &inner.counts.post,
                    _ => &inner.counts.other,
                };
                counter.fetch_add(1, Ordering::Relaxed);
                let (parts, body) = req.into_parts();
                let bytes = body
                    .collect()
                    .await
                    .map_err(|e| std::io::Error::other(e.to_string()))?
                    .to_bytes();
                let axum_req = Request::from_parts(parts, AxumBody::from(bytes));
                let resp = router
                    .oneshot(axum_req)
                    .await
                    .map_err(|e| std::io::Error::other(e.to_string()))?;
                Ok(resp)
            }
        });

        Client::new(svc, default_namespace)
    }

    /// Bind this fake Kubernetes API server on `127.0.0.1:0` so callers can connect with a
    /// standard TCP [`kube::Client::try_from(kube::Config::new(uri))`].
    pub async fn bind_loopback(&self) -> BoundFakeK8sServer {
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind fake K8s server");
        let addr = listener.local_addr().unwrap();
        let router = self.router();
        let (tx, rx) = oneshot::channel::<()>();
        let task = tokio::spawn(async move {
            let _ = axum::serve(listener, router)
                .with_graceful_shutdown(async {
                    let _ = rx.await;
                })
                .await;
        });
        BoundFakeK8sServer {
            addr,
            shutdown_tx: Some(tx),
            task,
        }
    }

    pub fn router(&self) -> Router {
        Router::new()
            .route(
                "/apis/coordination.k8s.io/v1/namespaces/{ns}/leases",
                post(handle_create_lease),
            )
            .route(
                "/apis/coordination.k8s.io/v1/namespaces/{ns}/leases/{name}",
                get(handle_get_lease).put(handle_replace_lease),
            )
            .route(
                "/api/v1/namespaces/{ns}/secrets/{name}",
                get(handle_get_secret),
            )
            .with_state(Arc::clone(&self.inner))
    }
}

fn k8s_status(code: StatusCode, reason: &str, message: impl Into<String>) -> Response<AxumBody> {
    (
        code,
        Json(json!({
            "kind": "Status",
            "apiVersion": "v1",
            "metadata": {},
            "status": "Failure",
            "message": message.into(),
            "reason": reason,
            "code": code.as_u16()
        })),
    )
        .into_response()
}

fn lease_response(code: StatusCode, lease: &K8sLease) -> Response<AxumBody> {
    let mut val: Value = serde_json::to_value(lease).unwrap_or(Value::Null);
    if let Some(obj) = val.as_object_mut() {
        obj.insert("apiVersion".into(), json!("coordination.k8s.io/v1"));
        obj.insert("kind".into(), json!("Lease"));
    }
    (code, Json(val)).into_response()
}

async fn handle_get_lease(
    State(inner): State<Arc<LeaseStoreInner>>,
    Path((ns, name)): Path<(String, String)>,
) -> Response<AxumBody> {
    let guard = inner.leases.read().await;
    match guard.get(&(ns.clone(), name.clone())) {
        Some(lease) => lease_response(StatusCode::OK, lease),
        None => k8s_status(
            StatusCode::NOT_FOUND,
            "NotFound",
            format!("leases.coordination.k8s.io \"{name}\" not found in namespace \"{ns}\""),
        ),
    }
}

async fn handle_create_lease(
    State(inner): State<Arc<LeaseStoreInner>>,
    Path(ns): Path<String>,
    Json(mut lease): Json<K8sLease>,
) -> Response<AxumBody> {
    let Some(name) = lease.metadata.name.clone().filter(|s| !s.is_empty()) else {
        return k8s_status(
            StatusCode::UNPROCESSABLE_ENTITY,
            "Invalid",
            "metadata.name is required",
        );
    };
    let mut guard = inner.leases.write().await;
    if guard.contains_key(&(ns.clone(), name.clone())) {
        return k8s_status(
            StatusCode::CONFLICT,
            "AlreadyExists",
            format!("leases.coordination.k8s.io \"{name}\" already exists"),
        );
    }
    let rv = inner.rv_seq.fetch_add(1, Ordering::SeqCst) + 1;
    lease.metadata.namespace = Some(ns.clone());
    lease.metadata.resource_version = Some(rv.to_string());
    guard.insert((ns, name), lease.clone());
    lease_response(StatusCode::CREATED, &lease)
}

async fn handle_replace_lease(
    State(inner): State<Arc<LeaseStoreInner>>,
    Path((ns, name)): Path<(String, String)>,
    Json(mut lease): Json<K8sLease>,
) -> Response<AxumBody> {
    let mut guard = inner.leases.write().await;
    let Some(existing) = guard.get(&(ns.clone(), name.clone())) else {
        return k8s_status(
            StatusCode::NOT_FOUND,
            "NotFound",
            format!("leases.coordination.k8s.io \"{name}\" not found"),
        );
    };
    if lease.metadata.resource_version != existing.metadata.resource_version {
        return k8s_status(
            StatusCode::CONFLICT,
            "Conflict",
            format!(
                "Operation cannot be fulfilled on leases.coordination.k8s.io \"{name}\": the object has been modified"
            ),
        );
    }
    let rv = inner.rv_seq.fetch_add(1, Ordering::SeqCst) + 1;
    lease.metadata.name = Some(name.clone());
    lease.metadata.namespace = Some(ns.clone());
    lease.metadata.resource_version = Some(rv.to_string());
    guard.insert((ns, name), lease.clone());
    lease_response(StatusCode::OK, &lease)
}

async fn handle_get_secret(
    State(inner): State<Arc<LeaseStoreInner>>,
    Path((ns, name)): Path<(String, String)>,
) -> Response<AxumBody> {
    let guard = inner.secrets.read().await;
    match guard.get(&(ns.clone(), name.clone())) {
        Some(secret) => {
            let mut val: Value = serde_json::to_value(secret).unwrap_or(Value::Null);
            if let Some(obj) = val.as_object_mut() {
                obj.insert("apiVersion".into(), json!("v1"));
                obj.insert("kind".into(), json!("Secret"));
            }
            (StatusCode::OK, Json(val)).into_response()
        }
        None => k8s_status(
            StatusCode::NOT_FOUND,
            "NotFound",
            format!("secrets \"{name}\" not found in namespace \"{ns}\""),
        ),
    }
}
