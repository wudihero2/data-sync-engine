//! PostgreSQL coordination with server-clock leases and transactional updates.
use async_trait::async_trait;
use chrono::{DateTime, Utc};
use dse_core::meta_columns::{MetaColumnNames, MetaColumnNamesRevision};
use dse_core::{Error, Result, Split, traits::*};
use serde_json::Value;
use sqlx::{PgPool, Postgres, Row, Transaction};
use std::time::Duration;

/// Longest a coordination transaction may sit idle between statements before PostgreSQL ends it
/// (`idle_in_transaction_session_timeout`).
pub const COORD_TX_IDLE_TIMEOUT: Duration = Duration::from_secs(5);
/// The idle work-queue poll; the partial index `dse_work_pending` serves it, so finished and
/// failed history is never read (tested). Uses `clock_timestamp()` rather than transaction-start
/// `now()` so expiry checks stay fresh after row-lock waits.
#[doc(hidden)]
pub const LEASE_POLL_SQL: &str = "SELECT w.id,w.split FROM dse_work w WHERE NOT w.done AND NOT w.failed AND NOT EXISTS(SELECT 1 FROM dse_lease l WHERE l.key='work:'||w.id AND l.expires>clock_timestamp()) ORDER BY est_rows DESC,id LIMIT $1 FOR UPDATE OF w SKIP LOCKED";
/// One keyed row: the scheduler's `overlap_policy` probe (primary key lookups only).
pub const ITEM_STATE_SQL: &str = "SELECT w.done,w.failed,EXISTS(SELECT 1 FROM dse_lease l WHERE l.key='work:'||w.id AND l.expires>now()) AS leased FROM dse_work w WHERE w.id=$1";
/// Cancels at most one row, and only while it is pending (not leased, not terminal).
/// Evaluated after acquiring the `dse_work ... FOR UPDATE` row lock, so `clock_timestamp()` is
/// used instead of transaction-start `now()`.
pub const CANCEL_PENDING_SQL: &str = "UPDATE dse_work w SET failed=true,failure_reason=$1 WHERE w.id=$2 AND NOT w.done AND NOT w.failed AND NOT EXISTS(SELECT 1 FROM dse_lease l WHERE l.key='work:'||w.id AND l.expires>clock_timestamp())";
/// Acquires or replaces an expired lease using `clock_timestamp()` so granted deadlines and
/// expiry predicates reflect the post-lock wall clock rather than transaction-start `now()`.
const TAKE_LEASE_SQL: &str = "INSERT INTO dse_lease(key,owner,token,expires) VALUES($1,$2,nextval('dse_fence'),clock_timestamp()+$3*interval '1 second') ON CONFLICT(key) DO UPDATE SET owner=EXCLUDED.owner,token=nextval('dse_fence'),expires=clock_timestamp()+$3*interval '1 second' WHERE dse_lease.expires<=clock_timestamp() RETURNING token";
/// Expires a live lease on work completion, failure, or release after acquiring any row locks,
/// using `clock_timestamp()` so a lease that expired while waiting on a lock is rejected.
const EXPIRE_LEASE_SQL: &str = "UPDATE dse_lease SET expires=clock_timestamp() WHERE key=$1 AND owner=$2 AND token=$3 AND expires>clock_timestamp()";
/// Renews a single live lease using `clock_timestamp()` for both predicate and new deadline.
const RENEW_LEASE_SQL: &str = "UPDATE dse_lease SET expires=clock_timestamp()+$4*interval '1 second' WHERE key=$1 AND owner=$2 AND token=$3 AND expires>clock_timestamp()";
/// Renews a batch of live leases using `clock_timestamp()` for both predicate and new deadline.
const RENEW_LEASES_BATCH_SQL: &str = "UPDATE dse_lease l SET expires=clock_timestamp()+$1*interval '1 second' \
 FROM unnest($2::text[],$3::text[],$4::bigint[]) AS v(key,owner,token) \
 WHERE l.key=v.key AND l.owner=v.owner AND l.token=v.token AND l.expires>clock_timestamp() \
 RETURNING l.key,l.owner,l.token";
/// Most leases renewed by one statement; 3,000 leases take 12 statements.
pub const RENEW_BATCH: usize = 256;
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
        Ok(Self { pool })
    }
    /// Begin a coordination transaction. PostgreSQL ends it once it sits idle for
    /// [`COORD_TX_IDLE_TIMEOUT`]: a worker frozen inside one (SIGSTOP, VM pause, long GC) would
    /// otherwise keep its row locks (`dse_scope ... FOR UPDATE`, lease and work rows) and block
    /// every other worker on them until it resumes. Exposed for the frozen-holder test.
    #[doc(hidden)]
    pub async fn begin_tx(&self) -> Result<Transaction<'static, Postgres>> {
        let mut tx = self.pool.begin().await.map_err(err)?;
        sqlx::query(&format!(
            "SET LOCAL idle_in_transaction_session_timeout = {}",
            COORD_TX_IDLE_TIMEOUT.as_millis()
        ))
        .execute(&mut *tx)
        .await
        .map_err(err)?;
        Ok(tx)
    }
    async fn lock_scope(&self, s: &str, n: usize) -> Result<Transaction<'static, Postgres>> {
        let n = i64::try_from(n).map_err(|_| Error::Overflow)?;
        let mut tx = self.begin_tx().await?;
        // Lock the existing row first; the upsert only runs for a scope's first ever use, so a
        // busy scope does not write `dse_scope` on every acquire.
        let mut locked: Option<i64> =
            sqlx::query_scalar("SELECT slots FROM dse_scope WHERE scope=$1 FOR UPDATE")
                .bind(s)
                .fetch_optional(&mut *tx)
                .await
                .map_err(err)?;
        if locked.is_none() {
            sqlx::query("INSERT INTO dse_scope VALUES($1,$2) ON CONFLICT DO NOTHING")
                .bind(s)
                .bind(n)
                .execute(&mut *tx)
                .await
                .map_err(err)?;
            locked = Some(
                sqlx::query_scalar("SELECT slots FROM dse_scope WHERE scope=$1 FOR UPDATE")
                    .bind(s)
                    .fetch_one(&mut *tx)
                    .await
                    .map_err(err)?,
            );
        }
        let old = locked.unwrap_or(n);
        if old != n {
            return Err(Error::Conflict);
        }
        Ok(tx)
    }
    async fn take(
        tx: &mut Transaction<'_, Postgres>,
        key: &str,
        owner: &str,
        d: Duration,
    ) -> Result<Option<Lease>> {
        let row = sqlx::query(TAKE_LEASE_SQL)
            .bind(key)
            .bind(owner)
            .bind(ttl(d)?)
            .fetch_optional(&mut **tx)
            .await
            .map_err(err)?;
        Ok(row.map(|r| Lease {
            key: key.into(),
            owner: owner.into(),
            token: r.get::<i64, _>("token") as u64,
        }))
    }
    async fn acquire_key(&self, key: &str, owner: &str, d: Duration) -> Result<Option<Lease>> {
        let mut tx = self.begin_tx().await?;
        let l = Self::take(&mut tx, key, owner, d).await?;
        tx.commit().await.map_err(err)?;
        Ok(l)
    }
    async fn renew_key(&self, l: &Lease, d: Duration) -> Result<()> {
        let n = sqlx::query(RENEW_LEASE_SQL)
            .bind(&l.key)
            .bind(&l.owner)
            .bind(i64::try_from(l.token).map_err(|_| Error::StaleToken)?)
            .bind(ttl(d)?)
            .execute(&self.pool)
            .await
            .map_err(err)?
            .rows_affected();
        if n == 1 {
            Ok(())
        } else {
            Err(Error::StaleToken)
        }
    }
    /// Renew many leases with one `UPDATE ... FROM unnest(...)` per [`RENEW_BATCH`] keys. The
    /// fencing predicate is the same as [`Self::renew_key`] (key, owner, token, not expired), so
    /// a lease that no longer matches is simply absent from `RETURNING` and reported
    /// `StaleToken`. Keys are sorted inside a statement so concurrent batches lock rows in one
    /// order. A failed statement reports its error for its own chunk only.
    async fn renew_keys(&self, leases: &[Lease], d: Duration) -> Vec<Result<()>> {
        let secs = match ttl(d) {
            Ok(s) => s,
            Err(e) => {
                let msg = e.to_string();
                return leases
                    .iter()
                    .map(|_| Err(Error::InvalidInput(msg.clone())))
                    .collect();
            }
        };
        let mut out: Vec<Result<()>> = leases.iter().map(|_| Err(Error::StaleToken)).collect();
        let mut order: Vec<usize> = (0..leases.len()).collect();
        order.sort_by(|a, b| leases[*a].key.cmp(&leases[*b].key));
        for chunk in order.chunks(RENEW_BATCH) {
            let mut keys = Vec::with_capacity(chunk.len());
            let mut owners = Vec::with_capacity(chunk.len());
            let mut tokens = Vec::with_capacity(chunk.len());
            let mut valid = Vec::with_capacity(chunk.len());
            for &i in chunk {
                // A token that does not fit bigint can never match, as in `renew_key`.
                if let Ok(t) = i64::try_from(leases[i].token) {
                    keys.push(leases[i].key.clone());
                    owners.push(leases[i].owner.clone());
                    tokens.push(t);
                    valid.push(i);
                }
            }
            if valid.is_empty() {
                continue;
            }
            let rows = sqlx::query(RENEW_LEASES_BATCH_SQL)
                .bind(secs)
                .bind(&keys)
                .bind(&owners)
                .bind(&tokens)
                .fetch_all(&self.pool)
                .await;
            match rows {
                Ok(rows) => {
                    let renewed: std::collections::HashSet<(String, String, i64)> = rows
                        .iter()
                        .map(|r| (r.get("key"), r.get("owner"), r.get("token")))
                        .collect();
                    for (n, &i) in valid.iter().enumerate() {
                        if renewed.contains(&(keys[n].clone(), owners[n].clone(), tokens[n])) {
                            out[i] = Ok(());
                        }
                    }
                }
                Err(e) => {
                    let msg = err(e).to_string();
                    for &i in &valid {
                        out[i] = Err(Error::Backend(msg.clone()));
                    }
                }
            }
        }
        out
    }
    async fn release_key(&self, l: &Lease) -> Result<()> {
        let n = sqlx::query(EXPIRE_LEASE_SQL)
            .bind(&l.key)
            .bind(&l.owner)
            .bind(i64::try_from(l.token).map_err(|_| Error::StaleToken)?)
            .execute(&self.pool)
            .await
            .map_err(err)?
            .rows_affected();
        if n == 1 {
            Ok(())
        } else {
            Err(Error::StaleToken)
        }
    }
    async fn complete_inner(&self, l: &Lease) -> Result<()> {
        let id = l.key.strip_prefix("work:").ok_or(Error::StaleToken)?;
        let mut tx = self.begin_tx().await?;
        sqlx::query("SELECT id FROM dse_work WHERE id=$1 FOR UPDATE")
            .bind(id)
            .fetch_optional(&mut *tx)
            .await
            .map_err(err)?;
        let n = sqlx::query(EXPIRE_LEASE_SQL)
            .bind(&l.key)
            .bind(&l.owner)
            .bind(i64::try_from(l.token).map_err(|_| Error::StaleToken)?)
            .execute(&mut *tx)
            .await
            .map_err(err)?
            .rows_affected();
        if n == 0 {
            return Err(Error::StaleToken);
        }
        sqlx::query("UPDATE dse_work SET done=true, failed=false, failure_reason=NULL WHERE id=$1")
            .bind(id)
            .execute(&mut *tx)
            .await
            .map_err(err)?;
        tx.commit().await.map_err(err)
    }
    async fn fail_inner(&self, l: &Lease, retryable: bool, reason: Option<&str>) -> Result<()> {
        let id = l.key.strip_prefix("work:").ok_or(Error::StaleToken)?;
        let mut tx = self.begin_tx().await?;
        sqlx::query("SELECT id FROM dse_work WHERE id=$1 FOR UPDATE")
            .bind(id)
            .fetch_optional(&mut *tx)
            .await
            .map_err(err)?;
        let n = sqlx::query(EXPIRE_LEASE_SQL)
            .bind(&l.key)
            .bind(&l.owner)
            .bind(i64::try_from(l.token).map_err(|_| Error::StaleToken)?)
            .execute(&mut *tx)
            .await
            .map_err(err)?
            .rows_affected();
        if n == 0 {
            return Err(Error::StaleToken);
        }
        if retryable {
            sqlx::query(
                "UPDATE dse_work SET done=false, failed=false, failure_reason=NULL WHERE id=$1",
            )
            .bind(id)
            .execute(&mut *tx)
            .await
            .map_err(err)?;
        } else {
            sqlx::query(
                "UPDATE dse_work SET done=false, failed=true, failure_reason=$2 WHERE id=$1",
            )
            .bind(id)
            .bind(reason)
            .execute(&mut *tx)
            .await
            .map_err(err)?;
        }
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
        let mut tx = self.begin_tx().await?;
        let mut out = Vec::new();
        while out.len() < n {
            let rows = sqlx::query(LEASE_POLL_SQL)
                .bind(i64::try_from(n - out.len()).map_err(|_| Error::Overflow)?)
                .fetch_all(&mut *tx)
                .await
                .map_err(err)?;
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
    async fn renew_many(&self, leases: &[Lease], d: Duration) -> Vec<Result<()>> {
        self.renew_keys(leases, d).await
    }
    async fn complete(&self, l: &Lease) -> Result<()> {
        self.complete_inner(l).await
    }
    async fn fail(&self, l: &Lease, retryable: bool) -> Result<()> {
        self.fail_inner(l, retryable, None).await
    }
    async fn fail_with_reason(
        &self,
        l: &Lease,
        retryable: bool,
        reason: Option<&str>,
    ) -> Result<()> {
        self.fail_inner(l, retryable, reason).await
    }
    async fn rerun(&self, split_id: u64) -> Result<()> {
        let id = split_id.to_string();
        let mut tx = self.begin_tx().await?;
        let row = sqlx::query("SELECT failed FROM dse_work WHERE id=$1 FOR UPDATE")
            .bind(&id)
            .fetch_optional(&mut *tx)
            .await
            .map_err(err)?
            .ok_or(Error::NotFound)?;
        let failed: bool = row.get("failed");
        if !failed {
            return Err(Error::Conflict);
        }
        sqlx::query(
            "UPDATE dse_work SET failed=false, done=false, failure_reason=NULL WHERE id=$1",
        )
        .bind(&id)
        .execute(&mut *tx)
        .await
        .map_err(err)?;
        tx.commit().await.map_err(err)
    }
    async fn item_state(&self, split_id: u64) -> Result<Option<WorkItemState>> {
        let row = sqlx::query(ITEM_STATE_SQL)
            .bind(split_id.to_string())
            .fetch_optional(&self.pool)
            .await
            .map_err(err)?;
        Ok(row.map(|r| {
            let (done, failed, leased): (bool, bool, bool) =
                (r.get("done"), r.get("failed"), r.get("leased"));
            if done {
                WorkItemState::Done
            } else if failed {
                WorkItemState::Failed
            } else if leased {
                WorkItemState::Leased
            } else {
                WorkItemState::Pending
            }
        }))
    }
    async fn cancel_pending(&self, split_id: u64, reason: &str) -> Result<bool> {
        let id = split_id.to_string();
        let mut tx = self.begin_tx().await?;
        // Lock the row first: a concurrent `lease` holds it `FOR UPDATE` until its lease row
        // commits, so the next statement (a fresh snapshot) sees that lease.
        let locked = sqlx::query("SELECT 1 FROM dse_work WHERE id=$1 FOR UPDATE")
            .bind(&id)
            .fetch_optional(&mut *tx)
            .await
            .map_err(err)?;
        if locked.is_none() {
            return Ok(false);
        }
        let n = sqlx::query(CANCEL_PENDING_SQL)
            .bind(reason)
            .bind(&id)
            .execute(&mut *tx)
            .await
            .map_err(err)?
            .rows_affected();
        tx.commit().await.map_err(err)?;
        Ok(n == 1)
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
        let mut tx = self.lock_scope(s, n).await?;
        // One statement takes the lowest free (never held, or expired) slot, instead of one
        // upsert per slot while the scope lock is held.
        let row = sqlx::query(
            "INSERT INTO dse_lease(key, owner, token, expires)
             SELECT $1 || i::text, $2, nextval('dse_fence'),
                    statement_timestamp() + $3 * interval '1 second'
             FROM generate_series(0::bigint, $4::bigint - 1) AS slots(i)
             WHERE NOT EXISTS (SELECT 1 FROM dse_lease
                               WHERE key = $1 || i::text AND expires > statement_timestamp())
             ORDER BY i LIMIT 1
             ON CONFLICT(key) DO UPDATE SET owner = EXCLUDED.owner,
                 token = EXCLUDED.token, expires = EXCLUDED.expires
             WHERE dse_lease.expires <= statement_timestamp()
             RETURNING key, token",
        )
        .bind(format!("slot:{}:{s}:", s.len()))
        .bind(o)
        .bind(ttl(d)?)
        .bind(i64::try_from(n).map_err(|_| Error::Overflow)?)
        .fetch_optional(&mut *tx)
        .await
        .map_err(err)?;
        tx.commit().await.map_err(err)?;
        Ok(row.map(|r| Lease {
            key: r.get("key"),
            owner: o.into(),
            token: r.get::<i64, _>("token") as u64,
        }))
    }
    async fn acquire_available(
        &self,
        scope: &str,
        owner: &str,
        limit: usize,
        duration: Duration,
        remaining: usize,
        grant: &mut (dyn FnMut(Lease) + Send),
    ) -> Result<()> {
        let seconds = ttl(duration)?;
        let mut tx = self.lock_scope(scope, limit).await?;
        // Same key space and scope lock as ordinary writers. Start the TTL
        // after the scope lock wait. Never replace an unexpired holder.
        let rows = sqlx::query(
            "INSERT INTO dse_lease(key, owner, token, expires)
             SELECT $1 || i::text, $2, nextval('dse_fence'),
                    statement_timestamp() + $3 * interval '1 second'
             FROM generate_series(0::bigint, $4::bigint - 1) AS slots(i)
             WHERE NOT EXISTS (SELECT 1 FROM dse_lease
                               WHERE key = $1 || i::text AND expires > statement_timestamp())
             ON CONFLICT(key) DO UPDATE SET owner = EXCLUDED.owner,
                 token = EXCLUDED.token, expires = EXCLUDED.expires
             WHERE dse_lease.expires <= statement_timestamp()
             RETURNING key, token",
        )
        .bind(format!("slot:{}:{scope}:", scope.len()))
        .bind(owner)
        .bind(seconds)
        .bind(i64::try_from(limit).map_err(|_| Error::Overflow)?)
        .fetch_all(&mut *tx)
        .await
        .map_err(err)?;
        if rows.len() > remaining {
            return Err(Error::StaleToken);
        }
        tx.commit().await.map_err(err)?;
        for row in rows {
            grant(Lease {
                key: row.get("key"),
                owner: owner.into(),
                token: row.get::<i64, _>("token") as u64,
            });
        }
        Ok(())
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
    async fn get_many(&self, keys: &[String]) -> Result<Vec<Option<ConfigEntry>>> {
        let rows = sqlx::query("SELECT key,version,value FROM dse_config WHERE key = ANY($1)")
            .bind(keys)
            .fetch_all(&self.pool)
            .await
            .map_err(err)?;
        let entries: std::collections::HashMap<String, ConfigEntry> = rows
            .into_iter()
            .map(|r| {
                (
                    r.get("key"),
                    ConfigEntry {
                        version: r.get::<i64, _>("version") as u64,
                        value: r.get("value"),
                    },
                )
            })
            .collect();
        Ok(keys.iter().map(|key| entries.get(key).cloned()).collect())
    }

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
        let mut tx = self.begin_tx().await?;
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
        if dse_core::traits::bumps_config_version(k) {
            sqlx::query("UPDATE dse_config_version SET version=version+1")
                .execute(&mut *tx)
                .await
                .map_err(err)?;
        }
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
#[async_trait]
impl WorkerRegistry for PgCoord {
    async fn register(&self, info: &WorkerInfo, d: Duration) -> Result<()> {
        if info.id.trim().is_empty() {
            return Err(Error::InvalidInput("worker id must not be empty".into()));
        }
        let caps =
            serde_json::to_value(&info.capabilities).map_err(|e| Error::Backend(e.to_string()))?;
        sqlx::query(
            "INSERT INTO dse_worker(id,host,version,capabilities,started_at,heartbeat_at,expires_at) \
             VALUES($1,$2,$3,$4,now(),now(),now()+$5*interval '1 second') \
             ON CONFLICT(id) DO UPDATE SET \
               host=EXCLUDED.host, \
               version=EXCLUDED.version, \
               capabilities=EXCLUDED.capabilities, \
               started_at=CASE WHEN dse_worker.expires_at<=now() THEN now() ELSE dse_worker.started_at END, \
               heartbeat_at=now(), \
               expires_at=EXCLUDED.expires_at",
        )
        .bind(&info.id)
        .bind(&info.host)
        .bind(&info.version)
        .bind(caps)
        .bind(ttl(d)?)
        .execute(&self.pool)
        .await
        .map_err(err)?;
        Ok(())
    }
    async fn heartbeat(&self, worker_id: &str, d: Duration) -> Result<()> {
        let n = sqlx::query(
            "UPDATE dse_worker SET heartbeat_at=now(), expires_at=now()+$2*interval '1 second' \
             WHERE id=$1 AND expires_at>now()",
        )
        .bind(worker_id)
        .bind(ttl(d)?)
        .execute(&self.pool)
        .await
        .map_err(err)?
        .rows_affected();
        if n == 1 { Ok(()) } else { Err(Error::NotFound) }
    }
    async fn deregister(&self, worker_id: &str) -> Result<()> {
        sqlx::query("DELETE FROM dse_worker WHERE id=$1")
            .bind(worker_id)
            .execute(&self.pool)
            .await
            .map_err(err)?;
        Ok(())
    }
    async fn list_workers(&self) -> Result<Vec<WorkerRecord>> {
        let rows = sqlx::query(
            "SELECT id,host,version,capabilities,started_at,heartbeat_at,expires_at \
             FROM dse_worker WHERE expires_at>now() ORDER BY id ASC",
        )
        .fetch_all(&self.pool)
        .await
        .map_err(err)?;
        let mut out = Vec::with_capacity(rows.len());
        for r in rows {
            let caps_val: Value = r.get("capabilities");
            let capabilities: Vec<String> =
                serde_json::from_value(caps_val).map_err(|e| Error::Backend(e.to_string()))?;
            out.push(WorkerRecord {
                info: WorkerInfo {
                    id: r.get("id"),
                    host: r.get("host"),
                    version: r.get("version"),
                    capabilities,
                },
                started_at: r.get("started_at"),
                heartbeat_at: r.get("heartbeat_at"),
                expires_at: r.get("expires_at"),
            });
        }
        Ok(out)
    }
}
impl PgCoord {
    async fn query_work_items(&self, limit: usize, active_only: bool) -> Result<Vec<WorkItemInfo>> {
        // `limit == 0`: the console default is 1000, but the active view (rebalance) is all.
        let lim: Option<i64> = if limit == 0 {
            (!active_only).then_some(1000)
        } else {
            Some(i64::try_from(limit).map_err(|_| Error::Overflow)?)
        };
        let sql = if active_only {
            "SELECT w.split, w.done, w.failed, w.failure_reason, l.owner, l.token, l.expires, (l.expires > now()) AS lease_active \
             FROM dse_work w \
             LEFT JOIN dse_lease l ON l.key = 'work:' || w.id \
             WHERE NOT w.done AND NOT w.failed \
             ORDER BY w.est_rows DESC, w.id ASC \
             LIMIT $1"
        } else {
            "SELECT w.split, w.done, w.failed, w.failure_reason, l.owner, l.token, l.expires, (l.expires > now()) AS lease_active \
             FROM dse_work w \
             LEFT JOIN dse_lease l ON l.key = 'work:' || w.id \
             ORDER BY (w.done OR w.failed) ASC, w.done ASC, w.est_rows DESC, w.id ASC \
             LIMIT $1"
        };
        let rows = sqlx::query(sql)
            .bind(lim)
            .fetch_all(&self.pool)
            .await
            .map_err(err)?;
        let mut out = Vec::with_capacity(rows.len());
        for r in rows {
            let split: Split = serde_json::from_value(r.get("split"))
                .map_err(|e| Error::Backend(e.to_string()))?;
            let done: bool = r.get("done");
            let failed: bool = r.get("failed");
            let failure_reason: Option<String> = r.get("failure_reason");
            let lease_active: Option<bool> = r.get("lease_active");
            let is_leased = !done && !failed && lease_active.unwrap_or(false);
            let state = if done {
                WorkItemState::Done
            } else if failed {
                WorkItemState::Failed
            } else if is_leased {
                WorkItemState::Leased
            } else {
                WorkItemState::Pending
            };
            let (owner, token, expires_at) = if is_leased {
                let owner: Option<String> = r.get("owner");
                let token: Option<i64> = r.get("token");
                let expires: Option<DateTime<Utc>> = r.get("expires");
                (owner, token.and_then(|t| u64::try_from(t).ok()), expires)
            } else {
                (None, None, None)
            };
            out.push(WorkItemInfo {
                split,
                state,
                owner,
                token,
                expires_at,
                failure_reason: failed.then_some(failure_reason).flatten(),
            });
        }
        Ok(out)
    }
}
#[async_trait]
impl RuntimeInspector for PgCoord {
    async fn list_work_items(&self, limit: usize) -> Result<Vec<WorkItemInfo>> {
        self.query_work_items(limit, false).await
    }
    async fn list_active_work_items(&self, limit: usize) -> Result<Vec<WorkItemInfo>> {
        self.query_work_items(limit, true).await
    }
    async fn list_leases(&self, limit: usize) -> Result<Vec<LeaseInfo>> {
        let lim = if limit == 0 {
            1000i64
        } else {
            i64::try_from(limit).map_err(|_| Error::Overflow)?
        };
        let rows = sqlx::query(
            "SELECT key, owner, token, expires, (expires > now()) AS active \
             FROM dse_lease \
             ORDER BY active DESC, key ASC \
             LIMIT $1",
        )
        .bind(lim)
        .fetch_all(&self.pool)
        .await
        .map_err(err)?;
        let mut out = Vec::with_capacity(rows.len());
        for r in rows {
            let token = u64::try_from(r.get::<i64, _>("token")).map_err(|_| Error::Overflow)?;
            out.push(LeaseInfo {
                key: r.get("key"),
                owner: r.get("owner"),
                token,
                expires_at: r.get("expires"),
                active: r.get("active"),
            });
        }
        Ok(out)
    }
    async fn current_leader(&self) -> Result<Option<LeaseInfo>> {
        let row = sqlx::query(
            "SELECT key, owner, token, expires \
             FROM dse_lease \
             WHERE key = 'leader' AND expires > now()",
        )
        .fetch_optional(&self.pool)
        .await
        .map_err(err)?;
        row.map(|r| {
            let token = u64::try_from(r.get::<i64, _>("token")).map_err(|_| Error::Overflow)?;
            Ok(LeaseInfo {
                key: r.get("key"),
                owner: r.get("owner"),
                token,
                expires_at: r.get("expires"),
                active: true,
            })
        })
        .transpose()
    }
    async fn list_workers(&self) -> Result<Vec<WorkerRecord>> {
        <Self as WorkerRegistry>::list_workers(self).await
    }
    async fn list_checkpoint_tables(&self) -> Result<Vec<String>> {
        let exists: bool = sqlx::query_scalar(
            "SELECT to_regclass(format('%I.dse_checkpoint', current_schema())) IS NOT NULL",
        )
        .fetch_one(&self.pool)
        .await
        .map_err(err)?;
        if !exists {
            return Ok(Vec::new());
        }
        sqlx::query_scalar("SELECT table_name FROM dse_checkpoint ORDER BY table_name ASC")
            .fetch_all(&self.pool)
            .await
            .map_err(err)
    }
}

impl PgCoord {
    /// Append one immutable [`MetaColumnNamesRevision`] row for a target table.
    /// Returns [`Error::Conflict`] if `(table, version)` already exists or `version == 0`.
    pub async fn append_meta_revision(&self, rev: &MetaColumnNamesRevision) -> Result<()> {
        if rev.table.trim().is_empty() || rev.version == 0 {
            return Err(Error::InvalidInput(
                "meta column revision requires non-empty table and version >= 1".into(),
            ));
        }
        let ver = i64::try_from(rev.version).map_err(|_| Error::Overflow)?;
        let names = serde_json::to_value(&rev.names).map_err(|e| Error::Backend(e.to_string()))?;
        sqlx::query(
            "INSERT INTO dse_meta_column_revision \
             (table_name, version, names, changed_by, changed_at_ms, reason) \
             VALUES ($1, $2, $3, $4, $5, $6)",
        )
        .bind(&rev.table)
        .bind(ver)
        .bind(names)
        .bind(&rev.changed_by)
        .bind(rev.changed_at_ms)
        .bind(&rev.reason)
        .execute(&self.pool)
        .await
        .map_err(err)?;
        Ok(())
    }

    /// List all [`MetaColumnNamesRevision`] rows for `table` ordered ascending by version.
    pub async fn list_meta_revisions(&self, table: &str) -> Result<Vec<MetaColumnNamesRevision>> {
        let rows = sqlx::query(
            "SELECT table_name, version, names, changed_by, changed_at_ms, reason \
             FROM dse_meta_column_revision \
             WHERE table_name = $1 \
             ORDER BY version ASC",
        )
        .bind(table)
        .fetch_all(&self.pool)
        .await
        .map_err(err)?;
        let mut out = Vec::with_capacity(rows.len());
        for r in rows {
            let version = u64::try_from(r.get::<i64, _>("version")).map_err(|_| Error::Overflow)?;
            let names: MetaColumnNames = serde_json::from_value(r.get("names"))
                .map_err(|e| Error::Backend(e.to_string()))?;
            out.push(MetaColumnNamesRevision {
                table: r.get("table_name"),
                version,
                names,
                changed_by: r.get("changed_by"),
                changed_at_ms: r.get("changed_at_ms"),
                reason: r.get("reason"),
            });
        }
        Ok(out)
    }

    /// Return the latest [`MetaColumnNamesRevision`] for `table`, if any.
    pub async fn latest_meta_revision(
        &self,
        table: &str,
    ) -> Result<Option<MetaColumnNamesRevision>> {
        Ok(self.list_meta_revisions(table).await?.pop())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Audit #2 M2: Work claim, completion, failure, renewal, and cancellation SQL predicates
    /// and granted deadlines must evaluate `clock_timestamp()` (after acquiring row locks)
    /// rather than transaction-start `now()`.
    #[test]
    fn work_lease_sql_uses_clock_timestamp_instead_of_tx_start_now() {
        for (name, sql) in [
            ("LEASE_POLL_SQL", LEASE_POLL_SQL),
            ("CANCEL_PENDING_SQL", CANCEL_PENDING_SQL),
            ("TAKE_LEASE_SQL", TAKE_LEASE_SQL),
            ("EXPIRE_LEASE_SQL", EXPIRE_LEASE_SQL),
            ("RENEW_LEASE_SQL", RENEW_LEASE_SQL),
            ("RENEW_LEASES_BATCH_SQL", RENEW_LEASES_BATCH_SQL),
        ] {
            assert!(
                sql.contains("clock_timestamp()"),
                "{name} must use clock_timestamp(): {sql}"
            );
            assert!(
                !sql.contains("now()"),
                "{name} must not use transaction-start now(): {sql}"
            );
        }
        // Claim path must evaluate clock_timestamp() for both the INSERT deadline, the
        // ON CONFLICT UPDATE deadline, and the expiry cutoff predicate.
        assert_eq!(
            TAKE_LEASE_SQL.matches("clock_timestamp()").count(),
            3,
            "TAKE_LEASE_SQL must use clock_timestamp() for INSERT deadline, UPDATE deadline, and expiry predicate"
        );
        // Completion/failure/release path must evaluate clock_timestamp() for both SET and WHERE.
        assert_eq!(
            EXPIRE_LEASE_SQL.matches("clock_timestamp()").count(),
            2,
            "EXPIRE_LEASE_SQL must use clock_timestamp() for both SET expires and WHERE expires>"
        );
    }
}
