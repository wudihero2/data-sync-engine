//! Transactional PostgreSQL checkpoints. Pool search_path selects the schema.
use async_trait::async_trait;
use dse_core::{Error, Result, traits::*};
use sqlx::{PgPool, Row};
#[derive(Clone)]
pub struct PgStateStore {
    pool: PgPool,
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
        sqlx::raw_sql(include_str!("../migrations/001.sql"))
            .execute(&mut *tx)
            .await
            .map_err(err)?;
        tx.commit().await.map_err(err)?;
        Ok(Self { pool })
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
        let mut tx = self.pool.begin().await.map_err(err)?;
        // Consistent lock order avoids deadlocks across overlapping batches.
        let mut ordered: Vec<_> = updates.iter().collect();
        ordered.sort_by(|a, b| a.table.cmp(&b.table));
        for c in ordered {
            let result=sqlx::query("INSERT INTO dse_checkpoint(table_name,token,state) VALUES($1,$2::text::numeric,$3) ON CONFLICT(table_name) DO UPDATE SET token=EXCLUDED.token,state=EXCLUDED.state WHERE dse_checkpoint.token<=EXCLUDED.token")
                .bind(&c.table).bind(c.token.to_string()).bind(&c.state).execute(&mut *tx).await.map_err(err)?;
            if result.rows_affected() == 0 {
                return Err(Error::StaleToken);
            }
        }
        tx.commit().await.map_err(err)
    }
}
