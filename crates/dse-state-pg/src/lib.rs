//! Transactional PostgreSQL checkpoints. Pool search_path selects the schema.
//!
//! A save wins when `(token, write_seq)` is not lower than the stored pair. `write_seq` is a
//! per-holder sequence: strictly increasing within the store for a `(table, token)` and at least
//! the wall clock in microseconds, so it also grows across restarts. A higher token always wins,
//! and a delayed write of the same holder (equal token, older sequence) is refused with
//! `StaleToken` instead of regressing the checkpoint. Migration `002.sql` adds the column to
//! existing tables (old rows read as sequence 0). Save transactions carry an idle timeout
//! ([`CHECKPOINT_TX_IDLE_TIMEOUT`]) so a frozen holder cannot keep the checkpoint row locked.
use async_trait::async_trait;
use dse_core::{Error, Result, traits::*};
use sqlx::{PgPool, Postgres, Row, Transaction};
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

/// Longest a checkpoint save transaction may sit idle between statements before PostgreSQL ends
/// it (`idle_in_transaction_session_timeout`).
pub const CHECKPOINT_TX_IDLE_TIMEOUT: Duration = Duration::from_secs(5);
struct Pending {
    update: (Checkpoint, i64),
    reply: tokio::sync::oneshot::Sender<Result<()>>,
}

#[derive(Clone)]
pub struct PgStateStore {
    pool: PgPool,
    pending: Arc<Mutex<Vec<Pending>>>,
    /// Last `(token, write_seq)` used per table; overwriting on higher token prevents
    /// unbounded map growth across lease handovers.
    write_seqs: Arc<Mutex<BTreeMap<String, (u64, i64)>>>,
}
fn err(e: sqlx::Error) -> Error {
    Error::Backend(e.to_string())
}

fn next_seq_in_map(
    seqs: &mut BTreeMap<String, (u64, i64)>,
    table: &str,
    token: u64,
    now: i64,
) -> i64 {
    match seqs.get_mut(table) {
        Some((prev_token, prev_seq)) if token == *prev_token => {
            *prev_seq = prev_seq.saturating_add(1).max(now);
            *prev_seq
        }
        Some((prev_token, prev_seq)) if token > *prev_token => {
            let next = now.max(1);
            *prev_token = token;
            *prev_seq = next;
            next
        }
        Some(_) => {
            // Stale token: do not overwrite the newer holder's tracked `(token, write_seq)`.
            now.max(1)
        }
        None => {
            let next = now.max(1);
            seqs.insert(table.to_string(), (token, next));
            next
        }
    }
}
impl PgStateStore {
    pub async fn new(pool: PgPool) -> Result<Self> {
        let mut tx = pool.begin().await.map_err(err)?;
        sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended(current_schema() || $1, 0))")
            .bind("dse-state-pg-migration")
            .execute(&mut *tx)
            .await
            .map_err(err)?;
        for migration in [
            include_str!("../migrations/001.sql"),
            include_str!("../migrations/002.sql"),
        ] {
            sqlx::raw_sql(migration)
                .execute(&mut *tx)
                .await
                .map_err(err)?;
        }
        tx.commit().await.map_err(err)?;
        Ok(Self {
            pool,
            pending: Arc::default(),
            write_seqs: Arc::new(Mutex::new(BTreeMap::new())),
        })
    }

    /// Next write sequence for `(table, token)`: above any earlier one of this store and at
    /// least the current wall clock in microseconds.
    #[doc(hidden)]
    pub fn next_write_seq(&self, table: &str, token: u64) -> i64 {
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| i64::try_from(d.as_micros()).unwrap_or(i64::MAX))
            .unwrap_or(0);
        let mut seqs = self.write_seqs.lock().unwrap_or_else(|e| e.into_inner());
        next_seq_in_map(&mut seqs, table, token, now)
    }

    /// Begin a checkpoint save transaction. PostgreSQL ends it once it sits idle for
    /// [`CHECKPOINT_TX_IDLE_TIMEOUT`]: a holder frozen between its upsert and the commit (SIGSTOP,
    /// VM pause, long GC) would otherwise keep the row lock, and the next lease holder's save
    /// would block until the frozen process resumes. Exposed for the frozen-holder test.
    #[doc(hidden)]
    pub async fn begin_checkpoint_tx(&self) -> Result<Transaction<'static, Postgres>> {
        let mut tx = self.pool.begin().await.map_err(err)?;
        sqlx::query(&format!(
            "SET LOCAL idle_in_transaction_session_timeout = {}",
            CHECKPOINT_TX_IDLE_TIMEOUT.as_millis()
        ))
        .execute(&mut *tx)
        .await
        .map_err(err)?;
        Ok(tx)
    }

    /// Save `updates` in one transaction with the given write sequences (one per update).
    /// Exposed for integration tests that replay a delayed write; use [`StateStore::save_batch`].
    #[doc(hidden)]
    pub async fn save_batch_with_seqs(&self, updates: &[(Checkpoint, i64)]) -> Result<()> {
        let mut tx = self.begin_checkpoint_tx().await?;
        // Consistent lock order avoids deadlocks across overlapping batches.
        let mut ordered: Vec<_> = updates.iter().collect();
        ordered.sort_by(|a, b| a.0.table.cmp(&b.0.table));
        // PostgreSQL cannot update a row twice in one INSERT. Preserve input
        // order for repeated tables and bound the number of bind parameters.
        while !ordered.is_empty() {
            let n = ordered[..ordered.len().min(1024)]
                .windows(2)
                .position(|w| w[0].0.table == w[1].0.table)
                .map_or(ordered.len().min(1024), |i| i + 1);
            let mut query = sqlx::QueryBuilder::<Postgres>::new(
                "INSERT INTO dse_checkpoint(table_name,token,write_seq,state) ",
            );
            query.push_values(&ordered[..n], |mut row, (c, seq)| {
                row.push_bind(&c.table)
                    .push_bind(c.token.to_string())
                    .push_unseparated("::text::numeric")
                    .push_bind(*seq)
                    .push_bind(&c.state);
            });
            query.push(
                " ON CONFLICT(table_name) DO UPDATE \
                 SET token=EXCLUDED.token,write_seq=EXCLUDED.write_seq,state=EXCLUDED.state \
                 WHERE (dse_checkpoint.token,dse_checkpoint.write_seq) \
                    <= (EXCLUDED.token,EXCLUDED.write_seq)",
            );
            let result = query.build().execute(&mut *tx).await.map_err(err)?;
            if result.rows_affected() != n as u64 {
                return Err(Error::StaleToken);
            }
            ordered.drain(..n);
        }
        tx.commit().await.map_err(err)
    }

    // Independent stream ticks arrive asynchronously. The first save opens
    // a short collection window. The flush survives cancellation of that caller.
    async fn enqueue(&self, update: (Checkpoint, i64)) -> Result<()> {
        let (reply, wait) = tokio::sync::oneshot::channel();
        let first = {
            let mut pending = self.pending.lock().expect("checkpoint queue poisoned");
            pending.push(Pending { update, reply });
            pending.len() == 1
        };
        if first {
            let store = self.clone();
            tokio::spawn(async move {
                tokio::time::sleep(Duration::from_millis(5)).await;
                let pending =
                    std::mem::take(&mut *store.pending.lock().expect("checkpoint queue poisoned"));
                let (updates, replies): (Vec<_>, Vec<_>) =
                    pending.into_iter().map(|p| (p.update, p.reply)).unzip();
                match store.save_batch_with_seqs(&updates).await {
                    Ok(()) => {
                        for reply in replies {
                            let _ = reply.send(Ok(()));
                        }
                    }
                    Err(Error::StaleToken) if updates.len() > 1 => {
                        // The transaction rolled back. Isolate the stale writer
                        // without assigning newer sequences to delayed saves.
                        for (update, reply) in updates.iter().zip(replies) {
                            let _ = reply.send(
                                store
                                    .save_batch_with_seqs(std::slice::from_ref(update))
                                    .await,
                            );
                        }
                    }
                    Err(Error::StaleToken) => {
                        for reply in replies {
                            let _ = reply.send(Err(Error::StaleToken));
                        }
                    }
                    Err(e) => {
                        for reply in replies {
                            let _ = reply.send(Err(Error::Backend(e.to_string())));
                        }
                    }
                }
            });
        }
        wait.await
            .map_err(|_| Error::Backend("checkpoint flush stopped".into()))?
    }

    /// Read-only helper listing all tables with a persisted checkpoint, sorted ascending.
    pub async fn list_checkpoint_tables(&self) -> Result<Vec<String>> {
        sqlx::query_scalar("SELECT table_name FROM dse_checkpoint ORDER BY table_name ASC")
            .fetch_all(&self.pool)
            .await
            .map_err(err)
    }
}
#[async_trait]
impl StateStore for PgStateStore {
    async fn load(&self, table: &str) -> Result<Option<Checkpoint>> {
        sqlx::query("SELECT token::text AS token,state FROM dse_checkpoint WHERE table_name=$1")
            .bind(table)
            .fetch_optional(&self.pool)
            .await
            .map_err(err)?
            .map(|r| {
                Ok(Checkpoint {
                    table: table.into(),
                    token: r
                        .get::<String, _>("token")
                        .parse()
                        .map_err(|_| Error::Overflow)?,
                    state: r.get("state"),
                })
            })
            .transpose()
    }
    async fn save_batch(&self, updates: &[Checkpoint]) -> Result<()> {
        if let [cp] = updates {
            return self
                .enqueue((cp.clone(), self.next_write_seq(&cp.table, cp.token)))
                .await;
        }
        let stamped: Vec<(Checkpoint, i64)> = updates
            .iter()
            .map(|c| (c.clone(), self.next_write_seq(&c.table, c.token)))
            .collect();
        self.save_batch_with_seqs(&stamped).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pg_state_store_write_seqs_bounded_across_token_turnover() {
        let mut seqs = BTreeMap::new();
        for token in 1..=1_000u64 {
            let s1 = next_seq_in_map(&mut seqs, "lot", token, 100);
            let s2 = next_seq_in_map(&mut seqs, "lot", token, 100);
            assert!(
                s2 > s1,
                "same-token write_seq must be strictly increasing ({s1} -> {s2})"
            );
        }
        assert_eq!(
            seqs.len(),
            1,
            "write_seqs must hold at most one entry per table across 1,000 token handovers"
        );
        assert_eq!(seqs.get("lot").map(|(t, _)| *t), Some(1_000));

        // A delayed call from an older token must not overwrite the newer holder's entry.
        let before = seqs["lot"];
        let _ = next_seq_in_map(&mut seqs, "lot", 500, 200);
        assert_eq!(seqs["lot"], before);
        assert_eq!(seqs.len(), 1);
    }
}
