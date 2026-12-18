//! Fault injection: a write-gate permit whose renewal fails while a guarded raw write is
//! loading must abort the two-phase Stream Load instead of committing it.
//!
//! The guard is healthy when `write_raw_guarded` starts (its first check passes), the limiter
//! double fails the first renewal about 1 ms later (while the load is in flight), and the check
//! after the load and before the commit sees the lost guard. The transaction must end
//! `ABORTED` and no row may be visible. A second write with a healthy guard commits, so the
//! setup itself is known to work.
#![cfg(feature = "it")]
mod support;

use async_trait::async_trait;
use dse_coord_local::{Local, SystemClock};
use dse_core::traits::{ConcurrencyLimiter, Lease};
use dse_core::{Error, Result};
use dse_engine::traits::{RawTarget, RawWriter};
use dse_engine::write_gate::WriteGuard;
use dse_engine::{
    MemoryNotifier, WriteGate,
    testkit::{lot_raw_batch, lot_schema},
};
use dse_sink_doris::{Doris, apply::Bindings, raw_writer::DorisRawWriter};
use mysql_async::prelude::Queryable;
use std::{sync::Arc, time::Duration};
use support::*;

/// Grants slots like `Local` but every renewal fails (the slot was lost to the gate).
struct RenewFails(Arc<Local>);

#[async_trait]
impl ConcurrencyLimiter for RenewFails {
    async fn acquire(
        &self,
        scope: &str,
        owner: &str,
        limit: usize,
        ttl: Duration,
    ) -> Result<Option<Lease>> {
        ConcurrencyLimiter::acquire(self.0.as_ref(), scope, owner, limit, ttl).await
    }
    async fn renew(&self, _lease: &Lease, _ttl: Duration) -> Result<()> {
        Err(Error::StaleToken)
    }
    async fn release(&self, lease: &Lease) -> Result<()> {
        ConcurrencyLimiter::release(self.0.as_ref(), lease).await
    }
}

async fn query_rows(doris: &Doris, sql: &str) -> Vec<mysql_async::Row> {
    let mut conn = doris.sql.get_conn().await.unwrap();
    conn.query(sql).await.unwrap()
}

async fn row_count(doris: &Doris, db: &str, table: &str) -> u64 {
    let rows = query_rows(doris, &format!("SELECT COUNT(*) FROM `{db}`.`{table}`")).await;
    rows[0].get::<u64, _>(0).unwrap()
}

/// `(TransactionId, Label, TransactionStatus)` of the finished transactions of `db`.
async fn finished_transactions(doris: &Doris, db: &str) -> Vec<(u64, String, String)> {
    let dbs = query_rows(doris, "SHOW PROC '/transactions'").await;
    let db_id: u64 = dbs
        .iter()
        .find(|r| r.get::<String, _>("DbName").is_some_and(|n| n == db))
        .and_then(|r| r.get::<String, _>("DbId"))
        .expect("database listed in /transactions")
        .parse()
        .unwrap();
    query_rows(
        doris,
        &format!("SHOW PROC '/transactions/{db_id}/finished'"),
    )
    .await
    .iter()
    .map(|r| {
        (
            r.get::<String, _>("TransactionId")
                .unwrap()
                .parse()
                .unwrap(),
            r.get::<String, _>("Label").unwrap(),
            r.get::<String, _>("TransactionStatus").unwrap(),
        )
    })
    .collect()
}

#[tokio::test(flavor = "multi_thread")]
async fn lost_guard_after_load_aborts_the_two_phase_commit() {
    with_db(|doris, db| async move {
        let table = "lot_guard";
        let schema = lot_schema(table);
        let b = binding(schema.clone(), &db);
        create_tables(&doris, &b).await;
        let bindings = Bindings::default();
        bindings.insert(b.clone()).unwrap();
        let writer = DorisRawWriter::new(doris.clone(), bindings);
        let ts = base_us() / 1000;
        let batch = lot_raw_batch(
            &schema,
            RawTarget::Live,
            "guard",
            &[("G1", 1, ts, 1), ("G2", 2, ts, 1)],
            1,
            1,
            "MFGA",
        )
        .unwrap();

        // A shared permit whose first renewal (after ttl / 3, about 1 ms) fails.
        let clock = Arc::new(SystemClock::default());
        let local = Arc::new(Local::new(clock.clone()));
        let gate = WriteGate::new(
            Arc::new(RenewFails(Arc::clone(&local))),
            local,
            Arc::new(MemoryNotifier::new()),
            clock,
            2,
            Duration::from_millis(3),
        );
        let permit = gate.acquire_shared(table, "writer").await.unwrap();
        assert!(
            !permit.is_lost(),
            "the guard must be healthy when the write starts"
        );
        let res = writer.write_raw_guarded(&batch, permit.guard()).await;
        assert!(permit.is_lost());
        assert!(matches!(res, Err(Error::StaleToken)), "{res:?}");
        let _ = permit.release().await;

        // The load happened (a transaction exists) and was aborted, not committed.
        let txns = finished_transactions(&doris, &db).await;
        assert_eq!(txns.len(), 1, "{txns:?}");
        let (txn, label, status) = &txns[0];
        assert!(label.starts_with(table), "{label}");
        assert_eq!(status, "ABORTED", "{txns:?}");
        let show = query_rows(
            &doris,
            &format!("SHOW TRANSACTION FROM `{db}` WHERE ID = {txn}"),
        )
        .await;
        assert_eq!(
            show[0].get::<String, _>("TransactionStatus").as_deref(),
            Some("ABORTED")
        );
        assert_eq!(
            row_count(&doris, &db, table).await,
            0,
            "aborted rows visible"
        );

        // Control: the same write under a healthy guard commits.
        assert_eq!(
            writer
                .write_raw_guarded(&batch, &WriteGuard::default())
                .await
                .unwrap(),
            2
        );
        assert_eq!(row_count(&doris, &db, table).await, 2);
    })
    .await;
}
