//! Worker HTTP endpoints (`/healthz`, `/readyz`, `/metrics`) bound to `health_bind`.

use crate::metrics::WorkerMetrics;
use crate::stores::WorkerStores;
use axum::Router;
use axum::extract::State;
use axum::http::{HeaderValue, StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use dse_core::{Error, Result};
use dse_engine::ShutdownSignal;
use std::net::SocketAddr;
use std::sync::Arc;
use tokio::net::TcpListener;
use tokio::sync::oneshot;
use tokio::task::JoinHandle;

#[derive(Clone)]
struct HttpState {
    stores: Arc<WorkerStores>,
    metrics: Arc<WorkerMetrics>,
    shutdown: ShutdownSignal,
}

async fn healthz() -> impl IntoResponse {
    (StatusCode::OK, "ok")
}

async fn readyz(State(st): State<HttpState>) -> Response {
    if st.shutdown.is_shutdown() || !st.metrics.is_ready() {
        return (StatusCode::SERVICE_UNAVAILABLE, "not ready: shutting down").into_response();
    }
    match st.stores.check_ready().await {
        Ok(()) => (StatusCode::OK, "ready").into_response(),
        Err(e) => (StatusCode::SERVICE_UNAVAILABLE, format!("not ready: {e}")).into_response(),
    }
}

async fn metrics(State(st): State<HttpState>) -> Response {
    let body = st.metrics.render_prometheus();
    let mut resp = (StatusCode::OK, body).into_response();
    resp.headers_mut().insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("text/plain; version=0.0.4; charset=utf-8"),
    );
    resp
}

pub struct WorkerHttpHandle {
    bound_addr: SocketAddr,
    shutdown_tx: Option<oneshot::Sender<()>>,
    task: JoinHandle<()>,
}

impl WorkerHttpHandle {
    pub fn bound_addr(&self) -> SocketAddr {
        self.bound_addr
    }

    pub async fn shutdown(mut self) {
        if let Some(tx) = self.shutdown_tx.take() {
            let _ = tx.send(());
        }
        let _ = self.task.await;
    }
}

pub async fn start_http_server(
    bind_addr: &str,
    stores: Arc<WorkerStores>,
    metrics_ref: Arc<WorkerMetrics>,
    shutdown: ShutdownSignal,
) -> Result<WorkerHttpHandle> {
    let listener = TcpListener::bind(bind_addr).await.map_err(|e| {
        Error::Backend(format!(
            "failed to bind worker HTTP server on '{bind_addr}': {e}"
        ))
    })?;
    let bound_addr = listener
        .local_addr()
        .map_err(|e| Error::Backend(format!("failed to read bound HTTP addr: {e}")))?;

    let state = HttpState {
        stores,
        metrics: metrics_ref,
        shutdown,
    };
    let app = Router::new()
        .route("/healthz", get(healthz))
        .route("/readyz", get(readyz))
        .route("/metrics", get(metrics))
        .with_state(state);

    let (tx, rx) = oneshot::channel::<()>();
    let task = tokio::spawn(async move {
        let _ = axum::serve(listener, app)
            .with_graceful_shutdown(async move {
                let _ = rx.await;
            })
            .await;
    });

    Ok(WorkerHttpHandle {
        bound_addr,
        shutdown_tx: Some(tx),
        task,
    })
}
