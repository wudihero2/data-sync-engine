//! K8s leader state changes independently of configuration. Use a reserved
//! non-SQL identifier on the metadata backend and fence by election term.
use async_trait::async_trait;
use dse_coord_k8s::{ConfigSnapshotStore, LeaderSnapshot, LeaderSnapshotStore};
use dse_core::traits::{Checkpoint, ConfigStore, StateStore};
use dse_core::{Error, Result};
use std::sync::Arc;

const KEY: &str = ".dse-meta-leader-snapshot";
const OLD_KEY: &str = ".dse-leader-snapshot";

fn finished_key(id: u64) -> String {
    format!(".dse-meta-finished-work-{id}")
}

pub(crate) struct StateSnapshots {
    state: Arc<dyn StateStore>,
    old_state: Arc<dyn StateStore>,
    legacy: ConfigSnapshotStore,
}

impl StateSnapshots {
    pub(crate) fn new(
        state: Arc<dyn StateStore>,
        old_state: Arc<dyn StateStore>,
        config: Arc<dyn ConfigStore>,
    ) -> Self {
        Self {
            state,
            old_state,
            legacy: ConfigSnapshotStore::new(config),
        }
    }
}

#[async_trait]
impl LeaderSnapshotStore for StateSnapshots {
    async fn load(&self) -> Result<Option<LeaderSnapshot>> {
        let cp = match self.state.load(KEY).await? {
            Some(cp) => cp,
            None => match self.old_state.load(OLD_KEY).await? {
                Some(cp) => cp,
                None => return self.legacy.load().await,
            },
        };
        let snapshot: LeaderSnapshot = serde_json::from_value(cp.state)
            .map_err(|e| Error::Backend(format!("decode leader snapshot: {e}")))?;
        if snapshot.term != cp.token {
            return Err(Error::Backend("leader snapshot term mismatch".into()));
        }
        Ok(Some(snapshot))
    }

    async fn save(&self, snapshot: &LeaderSnapshot) -> Result<()> {
        let term = snapshot.term;
        if self.load().await?.is_some_and(|s| s.term > term) {
            return Err(Error::StaleToken);
        }
        let state = serde_json::to_value(snapshot)
            .map_err(|e| Error::Backend(format!("encode leader snapshot: {e}")))?;
        // `StateStore` takes a JSON value; keep one tree, not a second clone for the check.
        let record = [Checkpoint {
            table: KEY.into(),
            token: term,
            state,
        }];
        self.state.save_batch(&record).await?;
        let state = &record[0].state;
        // Read-fenced stores can acknowledge an invisible stale write.
        if !self.state.guarantees().reject_stale_writes {
            match self.state.load(KEY).await? {
                Some(cp) if cp.token > term => return Err(Error::StaleToken),
                Some(cp) if cp.token == term && cp.state == *state => {}
                _ => {
                    return Err(Error::Backend(
                        "saved leader snapshot is not readable".into(),
                    ));
                }
            }
        }
        Ok(())
    }

    async fn archive_finished(&self, term: u64, ids: &[u64]) -> Result<bool> {
        let records: Vec<_> = ids
            .iter()
            .map(|&id| Checkpoint {
                table: finished_key(id),
                token: term,
                state: serde_json::Value::Bool(true),
            })
            .collect();
        self.state.save_batch(&records).await?;
        Ok(true)
    }

    async fn is_archived(&self, id: u64) -> Result<bool> {
        Ok(self.state.load(&finished_key(id)).await?.is_some())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[tokio::test]
    async fn migrates_without_invalidating_config_and_rejects_old_leader() {
        let db = Arc::new(dse_coord_local::Local::default());
        let previous = Arc::new(dse_coord_local::Local::default());
        let store = StateSnapshots::new(db.clone(), previous.clone(), db.clone());
        let old = LeaderSnapshot::empty(2, chrono::Utc::now());
        store.legacy.save(&old).await.unwrap();
        assert_eq!(store.load().await.unwrap(), Some(old.clone()));
        let prior = LeaderSnapshot::empty(3, chrono::Utc::now());
        previous
            .save_batch(&[Checkpoint {
                table: OLD_KEY.into(),
                token: prior.term,
                state: serde_json::to_value(&prior).unwrap(),
            }])
            .await
            .unwrap();
        assert_eq!(store.load().await.unwrap(), Some(prior));
        let version = db.config_version().await.unwrap();
        let new = LeaderSnapshot::empty(4, chrono::Utc::now());
        store.save(&new).await.unwrap();
        assert!(matches!(store.save(&old).await, Err(Error::StaleToken)));
        assert_eq!(store.load().await.unwrap(), Some(new));
        assert_eq!(db.config_version().await.unwrap(), version);
    }
}
