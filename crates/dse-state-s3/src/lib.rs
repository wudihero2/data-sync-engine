//! Append-only object checkpoints. A holder must have an exclusive fencing
//! token per table; concurrent instances using the same token are unsupported
//! on backends without conditional creation. Listing must be strongly consistent.
use async_trait::async_trait;
use dse_core::{Error, Result, traits::*};
use opendal::{
    Operator,
    layers::{RetryLayer, TimeoutLayer},
};
use std::{collections::BTreeMap, sync::Arc, time::Duration};
use tokio::sync::Mutex;

/// Idempotently install the workspace `rustls` `ring` CryptoProvider before building an OpenDAL
/// S3 [`Operator`] with `http-transport-reqwest-rustls-no-provider`.
pub fn install_rustls_crypto_provider() {
    #[allow(deprecated)]
    let _ = rustls::crypto::ring::default_provider().install_default();
}

#[derive(Clone)]
pub struct S3StateStore {
    op: Operator,
    sequences: Arc<Mutex<BTreeMap<(String, u64), u64>>>,
    keep: usize,
}
fn backend(e: impl std::fmt::Display) -> Error {
    Error::Backend(e.to_string())
}
fn prefix(table: &str) -> Result<String> {
    if table.is_empty()
        || !table
            .bytes()
            .all(|c| c.is_ascii_alphanumeric() || b"_-.".contains(&c))
        || table == "."
        || table == ".."
    {
        return Err(Error::InvalidInput(
            "table must be a nonempty safe path component".into(),
        ));
    }
    Ok(format!("checkpoints/{table}/"))
}
impl S3StateStore {
    /// Retain ten objects by default. GC is explicit so callers can schedule it.
    pub fn new(op: Operator) -> Self {
        Self {
            op: op
                .layer(TimeoutLayer::new().with_timeout(Duration::from_secs(30)))
                .layer(RetryLayer::new()),
            sequences: Arc::new(Mutex::new(BTreeMap::new())),
            keep: 10,
        }
    }
    pub fn with_retention(mut self, keep: usize) -> Result<Self> {
        if keep == 0 {
            return Err(Error::InvalidInput("retention must be positive".into()));
        }
        self.keep = keep;
        Ok(self)
    }
    async fn objects(&self, table: &str) -> Result<Vec<(u64, u64, String)>> {
        let p = prefix(table)?;
        let mut objects = Vec::new();
        for entry in self.op.list(&p).await.map_err(backend)? {
            let Some(name) = entry
                .path()
                .strip_prefix(&p)
                .and_then(|n| n.strip_suffix(".json"))
            else {
                continue;
            };
            if name.len() != 41 || !name.is_ascii() || name.as_bytes()[20] != b'-' {
                continue;
            }
            if let (Ok(token), Ok(seq)) = (name[..20].parse::<u64>(), name[21..].parse::<u64>()) {
                objects.push((token, seq, entry.path().into()));
            }
        }
        objects.sort();
        Ok(objects)
    }
    async fn save_one(&self, c: &Checkpoint) -> Result<()> {
        let p = prefix(&c.table)?;
        let mut sequences = self.sequences.lock().await;
        let disk = self
            .objects(&c.table)
            .await?
            .into_iter()
            .filter(|(t, _, _)| *t == c.token)
            .map(|(_, s, _)| s)
            .max()
            .unwrap_or(0);
        let seq = sequences
            .get(&(c.table.clone(), c.token))
            .copied()
            .unwrap_or(0)
            .max(disk)
            .checked_add(1)
            .ok_or(Error::Overflow)?;
        sequences.insert((c.table.clone(), c.token), seq);
        let path = format!("{p}{:020}-{seq:020}.json", c.token);
        let bytes = serde_json::to_vec(
            &serde_json::json!({"table":c.table,"token":c.token,"state":c.state}),
        )
        .map_err(backend)?;
        if self.op.info().capability().write_with_if_not_exists() {
            self.op
                .write_with(&path, bytes)
                .if_not_exists(true)
                .await
                .map_err(backend)?;
        } else {
            self.op.write(&path, bytes).await.map_err(backend)?;
        }
        Ok(())
    }
    /// Delete only objects below the retained suffix of this listing snapshot.
    /// Concurrent writers add greater keys; this collector never deletes its
    /// snapshot maximum. Multiple collectors are safe because deletes are idempotent.
    pub async fn gc(&self, table: &str) -> Result<usize> {
        let objects = self.objects(table).await?;
        let count = objects.len().saturating_sub(self.keep);
        for (_, _, path) in objects.into_iter().take(count) {
            self.op.delete(&path).await.map_err(backend)?;
        }
        Ok(count)
    }
}
#[async_trait]
impl StateStore for S3StateStore {
    fn guarantees(&self) -> StateStoreGuarantees {
        StateStoreGuarantees {
            reject_stale_writes: false,
            atomic_batch: false,
        }
    }
    async fn load(&self, table: &str) -> Result<Option<Checkpoint>> {
        // A concurrent GC can remove a listed candidate only when a newer one
        // exists. Re-list on NotFound rather than returning an older checkpoint.
        for _ in 0..8 {
            let Some((token, _, path)) = self.objects(table).await?.pop() else {
                return Ok(None);
            };
            match self.op.read(&path).await {
                Ok(bytes) => {
                    let v: serde_json::Value =
                        serde_json::from_slice(&bytes.to_vec()).map_err(backend)?;
                    if v["table"] != table || v["token"].as_u64() != Some(token) {
                        return Err(Error::Backend("checkpoint metadata mismatch".into()));
                    }
                    return Ok(Some(Checkpoint {
                        table: table.into(),
                        token,
                        state: v["state"].clone(),
                    }));
                }
                Err(e) if e.kind() == opendal::ErrorKind::NotFound => continue,
                Err(e) => return Err(backend(e)),
            }
        }
        Err(Error::Backend(
            "checkpoint changed repeatedly during load".into(),
        ))
    }
    async fn save_batch(&self, updates: &[Checkpoint]) -> Result<()> {
        let report = self.save_batch_report(updates).await;
        for item in report {
            item.result?;
        }
        Ok(())
    }
    async fn save_batch_report(&self, updates: &[Checkpoint]) -> Vec<TableSaveResult> {
        let mut results = Vec::new();
        for c in updates {
            results.push(TableSaveResult {
                table: c.table.clone(),
                result: self.save_one(c).await,
            });
        }
        results
    }
}
