//! Leader-routed [`ConfigStore`] writes for k8s coordination mode.
//!
//! A `ConfigStore` whose CAS is only safe inside one process (such as
//! `dse_state_doris::DorisConfigStore`, a read-check-write under a process-local mutex) breaks
//! when every pod writes to the shared table on its own: two pods can both "win" version N+1.
//! [`LeaderRoutedConfigStore`] keeps reads local and sends every `put` to the active leader,
//! which applies it to its own backend under one mutex. The leader re-checks, under that mutex,
//! that it is still active and on the term the request was authorised for, so a deposed leader
//! never applies a write. Followers forward over the internal RPC, which refuses requests from
//! a lower term (`stale_term`). When no leader can be found, writes fail with
//! [`Error::Busy`].

use crate::leader_state::{LeaderMemoryState, LeaderOpError};
use crate::node::K8sCoordNode;
use crate::rpc::{ConfigPutReq, WireConfigEntry};
use async_trait::async_trait;
use dse_core::traits::{ConfigEntry, ConfigStore};
use dse_core::{Error, Result};
use serde_json::Value;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{Mutex, RwLock};

/// Prefix marking errors from the backend the leader applied the write to (as opposed to
/// routing failures, which become `Busy`).
const BACKEND_ERROR_PREFIX: &str = "config backend: ";

/// The backend a leader applies routed writes to, with the mutex that serialises them.
pub struct ConfigWriteTarget {
    backend: Arc<dyn ConfigStore>,
    lock: Mutex<()>,
}

impl ConfigWriteTarget {
    pub(crate) fn new(backend: Arc<dyn ConfigStore>) -> Self {
        Self {
            backend,
            lock: Mutex::new(()),
        }
    }
}

/// Shared slot holding the pod's [`ConfigWriteTarget`] (read by the RPC server).
pub type ConfigTargetSlot = Arc<RwLock<Option<Arc<ConfigWriteTarget>>>>;

/// Apply a put as the leader of `term`: under the target mutex, refuse unless `leader` is still
/// active and still on `term`, then run the backend CAS.
pub(crate) async fn apply_put_as_leader(
    target: &ConfigWriteTarget,
    leader: &LeaderMemoryState,
    term: u64,
    key: &str,
    expected: Option<u64>,
    value: Value,
) -> std::result::Result<ConfigEntry, LeaderOpError> {
    let _serialised = target.lock.lock().await;
    if !leader.is_active().await {
        leader.mark_stepped_down();
        return Err(LeaderOpError::NotLeader);
    }
    if leader.leader_term() != term {
        return Err(LeaderOpError::StaleTerm {
            observed: term,
            expected: leader.leader_term(),
        });
    }
    target.backend.put(key, expected, value).await.map_err(|e| {
        LeaderOpError::Core(match e {
            Error::Backend(m) => Error::Backend(format!("{BACKEND_ERROR_PREFIX}{m}")),
            other => other,
        })
    })
}

/// [`ConfigStore`] for one pod in k8s mode: local reads, leader-routed writes.
#[derive(Clone)]
pub struct LeaderRoutedConfigStore {
    node: K8sCoordNode,
    backend: Arc<dyn ConfigStore>,
}

impl LeaderRoutedConfigStore {
    pub(crate) fn new(node: K8sCoordNode, backend: Arc<dyn ConfigStore>) -> Self {
        Self { node, backend }
    }
}

#[async_trait]
impl ConfigStore for LeaderRoutedConfigStore {
    async fn get(&self, key: &str) -> Result<Option<ConfigEntry>> {
        self.backend.get(key).await
    }

    async fn get_many(&self, keys: &[String]) -> Result<Vec<Option<ConfigEntry>>> {
        self.backend.get_many(keys).await
    }

    async fn put(&self, key: &str, expected: Option<u64>, value: Value) -> Result<ConfigEntry> {
        let node = self.node.clone();
        let res = self
            .node
            .route_op(
                |st| {
                    let node = node.clone();
                    let key = key.to_string();
                    let value = value.clone();
                    async move {
                        let Some(target) = node.config_target().await else {
                            return Err(LeaderOpError::Core(Error::Backend(format!(
                                "{BACKEND_ERROR_PREFIX}this pod has no routed ConfigStore backend"
                            ))));
                        };
                        let term = st.leader_term();
                        apply_put_as_leader(&target, &st, term, &key, expected, value).await
                    }
                },
                |rpc, addr, term| {
                    let req = ConfigPutReq {
                        key: key.to_string(),
                        expected,
                        value: value.clone(),
                    };
                    async move {
                        let (e, resp_term): (WireConfigEntry, u64) = rpc
                            .post_json(&addr, "/internal/v1/config/put", term, &req)
                            .await?;
                        Ok((
                            ConfigEntry {
                                version: e.version,
                                value: e.value,
                            },
                            resp_term,
                        ))
                    }
                },
            )
            .await;
        match res {
            // Routing could not reach a leader (none elected, API server unreachable, leader
            // changed twice): the write was not applied anywhere.
            Err(Error::Backend(m)) if !m.starts_with(BACKEND_ERROR_PREFIX) => Err(Error::Busy),
            other => other,
        }
    }

    async fn config_version(&self) -> Result<u64> {
        self.backend.config_version().await
    }

    async fn watch(&self, after: u64, poll_interval: Duration) -> Result<u64> {
        self.backend.watch(after, poll_interval).await
    }
}
