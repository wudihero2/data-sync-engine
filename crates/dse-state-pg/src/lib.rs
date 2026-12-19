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
#[derive(Clone)]
pub struct PgStateStore {
    pool: PgPool,
    /// Last write sequence used per `(table, token)`.
    write_seqs: Arc<Mutex<BTreeMap<(String, u64), i64>>>,
}
fn err(e: sqlx::Error) -> Error {
    Error::Backend(e.to_string())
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
        let last = seqs.entry((table.to_string(), token)).or_insert(0);
        *last = last.saturating_add(1).max(now);
        *last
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
        for (c, seq) in ordered {
            let result = sqlx::query(
                "INSERT INTO dse_checkpoint(table_name,token,write_seq,state) \
                 VALUES($1,$2::text::numeric,$3,$4) \
                 ON CONFLICT(table_name) DO UPDATE \
                 SET token=EXCLUDED.token,write_seq=EXCLUDED.write_seq,state=EXCLUDED.state \
                 WHERE (dse_checkpoint.token,dse_checkpoint.write_seq) \
                    <= (EXCLUDED.token,EXCLUDED.write_seq)",
            )
            .bind(&c.table)
            .bind(c.token.to_string())
            .bind(seq)
            .bind(&c.state)
            .execute(&mut *tx)
            .await
            .map_err(err)?;
            if result.rows_affected() == 0 {
                return Err(Error::StaleToken);
            }
        }
        tx.commit().await.map_err(err)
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
        let stamped: Vec<(Checkpoint, i64)> = updates
            .iter()
            .map(|c| (c.clone(), self.next_write_seq(&c.table, c.token)))
            .collect();
        self.save_batch_with_seqs(&stamped).await
    }
}
