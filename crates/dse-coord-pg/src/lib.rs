//! PostgreSQL coordination with server-clock leases and transactional updates.
use async_trait::async_trait;
use chrono::{DateTime, Utc};
use dse_core::{Error, Result, Split, traits::*};
use serde_json::Value;
use sqlx::{PgPool, Postgres, Row, Transaction};
use std::time::Duration;
#[derive(Clone)]
pub struct PgCoord {
    pool: PgPool,
}
fn err(e: sqlx::Error) -> Error {
    if e.as_database_error()
        .is_some_and(|e| e.is_unique_violation())
    {
        Error::Conflict
    } else {
        Error::Backend(e.to_string())
    }
}
fn ttl(d: Duration) -> Result<f64> {
    if d.is_zero() || d.as_secs() > i32::MAX as u64 {
        Err(Error::InvalidInput("TTL out of range".into()))
    } else {
        Ok(d.as_secs_f64())
    }
}
fn key(kind: &str, value: &str) -> String {
    format!("{kind}:{value}")
}
impl PgCoord {
    /// Use an already migrated schema (for example another pool in the same service).
    pub fn from_pool(pool: PgPool) -> Self {
        Self { pool }
    }
    pub async fn new(pool: PgPool) -> Result<Self> {
        let mut tx = pool.begin().await.map_err(err)?;
        sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended(current_schema() || $1, 0))")
            .bind("dse-coord-pg-migration")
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
    async fn take(
        tx: &mut Transaction<'_, Postgres>,
        key: &str,
        owner: &str,
        d: Duration,
    ) -> Result<Option<Lease>> {
        let row=sqlx::query("INSERT INTO dse_lease(key,owner,token,expires) VALUES($1,$2,nextval('dse_fence'),now()+$3*interval '1 second') ON CONFLICT(key) DO UPDATE SET owner=EXCLUDED.owner,token=nextval('dse_fence'),expires=EXCLUDED.expires WHERE dse_lease.expires<=now() RETURNING token")
            .bind(key).bind(owner).bind(ttl(d)?).fetch_optional(&mut **tx).await.map_err(err)?;
        Ok(row.map(|r| Lease {
            key: key.into(),
            owner: owner.into(),
            token: r.get::<i64, _>("token") as u64,
        }))
    }
    async fn acquire_key(&self, key: &str, owner: &str, d: Duration) -> Result<Option<Lease>> {
        let mut tx = self.pool.begin().await.map_err(err)?;
        let l = Self::take(&mut tx, key, owner, d).await?;
        tx.commit().await.map_err(err)?;
        Ok(l)
    }
    async fn renew_key(&self, l: &Lease, d: Duration) -> Result<()> {
        let n=sqlx::query("UPDATE dse_lease SET expires=now()+$4*interval '1 second' WHERE key=$1 AND owner=$2 AND token=$3 AND expires>now()")
            .bind(&l.key).bind(&l.owner).bind(i64::try_from(l.token).map_err(|_|Error::StaleToken)?).bind(ttl(d)?).execute(&self.pool).await.map_err(err)?.rows_affected();
        if n == 1 {
            Ok(())
        } else {
            Err(Error::StaleToken)
        }
    }
    async fn release_key(&self, l: &Lease) -> Result<()> {
        let n=sqlx::query("UPDATE dse_lease SET expires=now() WHERE key=$1 AND owner=$2 AND token=$3 AND expires>now()")
            .bind(&l.key).bind(&l.owner).bind(i64::try_from(l.token).map_err(|_|Error::StaleToken)?).execute(&self.pool).await.map_err(err)?.rows_affected();
        if n == 1 {
            Ok(())
        } else {
            Err(Error::StaleToken)
        }
    }
    async fn finish(&self, l: &Lease, retry: bool) -> Result<()> {
        let id = l.key.strip_prefix("work:").ok_or(Error::StaleToken)?;
        let mut tx = self.pool.begin().await.map_err(err)?;
        sqlx::query("SELECT id FROM dse_work WHERE id=$1 FOR UPDATE")
            .bind(id)
            .fetch_optional(&mut *tx)
            .await
            .map_err(err)?;
        let n=sqlx::query("UPDATE dse_lease SET expires=now() WHERE key=$1 AND owner=$2 AND token=$3 AND expires>now()")
            .bind(&l.key).bind(&l.owner).bind(i64::try_from(l.token).map_err(|_|Error::StaleToken)?).execute(&mut *tx).await.map_err(err)?.rows_affected();
        if n == 0 {
            return Err(Error::StaleToken);
        }
        sqlx::query("UPDATE dse_work SET done=$2 WHERE id=$1")
            .bind(id)
            .bind(!retry)
            .execute(&mut *tx)
            .await
            .map_err(err)?;
        tx.commit().await.map_err(err)
    }
}
#[async_trait]
impl LeaseStore for PgCoord {
    async fn acquire(&self, k: &str, o: &str, d: Duration) -> Result<Option<Lease>> {
        self.acquire_key(&key("lease", k), o, d).await
    }
    async fn renew(&self, l: &Lease, d: Duration) -> Result<()> {
        self.renew_key(l, d).await
    }
    async fn release(&self, l: &Lease) -> Result<()> {
        self.release_key(l).await
    }
}
#[async_trait]
impl LeaderElection for PgCoord {
    async fn campaign(&self, o: &str, d: Duration) -> Result<Option<Lease>> {
        self.acquire_key("leader", o, d).await
    }
    async fn renew(&self, l: &Lease, d: Duration) -> Result<()> {
        self.renew_key(l, d).await
    }
    async fn resign(&self, l: &Lease) -> Result<()> {
        self.release_key(l).await
    }
}
#[async_trait]
impl WorkQueue for PgCoord {
    async fn enqueue(&self, s: Split) -> Result<()> {
        sqlx::query("INSERT INTO dse_work(id,split,est_rows) VALUES($1,$2,$3::text::numeric)")
            .bind(s.id.to_string())
            .bind(serde_json::to_value(&s).map_err(|e| Error::Backend(e.to_string()))?)
            .bind(s.estimated_rows.unwrap_or(0).to_string())
            .execute(&self.pool)
            .await
            .map_err(err)?;
        Ok(())
    }
    async fn lease(&self, o: &str, n: usize, d: Duration) -> Result<Vec<LeasedSplit>> {
        ttl(d)?;
        let mut tx = self.pool.begin().await.map_err(err)?;
        let mut out = Vec::new();
        while out.len() < n {
            let rows=sqlx::query("SELECT w.id,w.split FROM dse_work w WHERE NOT done AND NOT EXISTS(SELECT 1 FROM dse_lease l WHERE l.key='work:'||w.id AND l.expires>now()) ORDER BY est_rows DESC,id LIMIT $1 FOR UPDATE OF w SKIP LOCKED")
            .bind(i64::try_from(n - out.len()).map_err(|_|Error::Overflow)?).fetch_all(&mut *tx).await.map_err(err)?;
            if rows.is_empty() {
                break;
            }
            for r in rows {
                let split: Split = serde_json::from_value(r.get("split"))
                    .map_err(|e| Error::Backend(e.to_string()))?;
                if let Some(lease) =
                    Self::take(&mut tx, &key("work", &split.id.to_string()), o, d).await?
                {
                    out.push(LeasedSplit { split, lease });
                }
            }
        }
        tx.commit().await.map_err(err)?;
        Ok(out)
    }
    async fn renew(&self, l: &Lease, d: Duration) -> Result<()> {
        self.renew_key(l, d).await
    }
    async fn complete(&self, l: &Lease) -> Result<()> {
        self.finish(l, false).await
    }
    async fn fail(&self, l: &Lease, retryable: bool) -> Result<()> {
        self.finish(l, retryable).await
    }
}
#[async_trait]
impl TriggerDedup for PgCoord {
    async fn claim(&self, s: &str, t: DateTime<Utc>) -> Result<bool> {
        Ok(
            sqlx::query("INSERT INTO dse_fire VALUES($1,$2) ON CONFLICT DO NOTHING")
                .bind(s)
                .bind(t)
                .execute(&self.pool)
                .await
                .map_err(err)?
                .rows_affected()
                == 1,
        )
    }
}
#[async_trait]
impl ConcurrencyLimiter for PgCoord {
    async fn acquire(&self, s: &str, o: &str, n: usize, d: Duration) -> Result<Option<Lease>> {
        ttl(d)?;
        let n = i64::try_from(n).map_err(|_| Error::Overflow)?;
        let mut tx = self.pool.begin().await.map_err(err)?;
        sqlx::query("INSERT INTO dse_scope VALUES($1,$2) ON CONFLICT DO NOTHING")
            .bind(s)
            .bind(n)
            .execute(&mut *tx)
            .await
            .map_err(err)?;
        let old: i64 = sqlx::query_scalar("SELECT slots FROM dse_scope WHERE scope=$1 FOR UPDATE")
            .bind(s)
            .fetch_one(&mut *tx)
            .await
            .map_err(err)?;
        if old != n {
            return Err(Error::Conflict);
        }
        let mut found = None;
        for slot in 0..n {
            if let Some(l) =
                Self::take(&mut tx, &format!("slot:{}:{s}:{slot}", s.len()), o, d).await?
            {
                found = Some(l);
                break;
            }
        }
        tx.commit().await.map_err(err)?;
        Ok(found)
    }
    async fn renew(&self, l: &Lease, d: Duration) -> Result<()> {
        self.renew_key(l, d).await
    }
    async fn release(&self, l: &Lease) -> Result<()> {
        self.release_key(l).await
    }
}
#[async_trait]
impl ConfigStore for PgCoord {
    async fn get(&self, k: &str) -> Result<Option<ConfigEntry>> {
        Ok(
            sqlx::query("SELECT version,value FROM dse_config WHERE key=$1")
                .bind(k)
                .fetch_optional(&self.pool)
                .await
                .map_err(err)?
                .map(|r| ConfigEntry {
                    version: r.get::<i64, _>("version") as u64,
                    value: r.get("value"),
                }),
        )
    }
    async fn put(&self, k: &str, expected: Option<u64>, v: Value) -> Result<ConfigEntry> {
        let mut tx = self.pool.begin().await.map_err(err)?;
        let row = if let Some(version) = expected {
            sqlx::query("UPDATE dse_config SET version=version+1,value=$3 WHERE key=$1 AND version=$2 RETURNING version")
                .bind(k).bind(i64::try_from(version).map_err(|_|Error::Conflict)?).bind(&v).fetch_optional(&mut *tx).await.map_err(err)?
        } else {
            sqlx::query(
                "INSERT INTO dse_config VALUES($1,1,$2) ON CONFLICT DO NOTHING RETURNING version",
            )
            .bind(k)
            .bind(&v)
            .fetch_optional(&mut *tx)
            .await
            .map_err(err)?
        };
        let row = row.ok_or(Error::Conflict)?;
        sqlx::query("UPDATE dse_config_version SET version=version+1")
            .execute(&mut *tx)
            .await
            .map_err(err)?;
        tx.commit().await.map_err(err)?;
        Ok(ConfigEntry {
            version: row.get::<i64, _>("version") as u64,
            value: v,
        })
    }
    async fn config_version(&self) -> Result<u64> {
        Ok(
            sqlx::query_scalar::<_, i64>("SELECT version FROM dse_config_version")
                .fetch_one(&self.pool)
                .await
                .map_err(err)? as u64,
        )
    }
}
