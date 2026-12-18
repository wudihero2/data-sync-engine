#![cfg(feature = "it")]
//! Live Doris integration test for the server-side purge preview at submit and approval.
//!
//! Uses a random `dse_it_purge_preview_*` database that is always dropped at the end. Honors
//! `DSE_DORIS_MYSQL_HOST` (default `127.0.0.1` when `DSE_IT_REQUIRED=1`), `DSE_DORIS_MYSQL_PORT`
//! (9030), `DSE_DORIS_USER` (root) and `DSE_DORIS_PASSWORD` (empty). Without a host and without
//! `DSE_IT_REQUIRED=1` the test is skipped.

use dse_coord_local::Local;
use dse_core::Error;
use dse_core::traits::{Checkpoint, ConfigStore, StateStore, WorkQueue};
use dse_jobs::{JobAction, JobSpec};
use dse_purge_doris::{DorisPurgeClient, PurgeCutoff, doris_pool_opts};
use dse_server::approval::InMemoryApprovalStore;
use dse_server::purge_preview::stored_preview;
use dse_server::{
    ApprovalService, ApprovalStatus, ConfigRepo, DangerousAction, DorisPreviewer,
    InMemoryAuditStore, Metrics, PurgePreviewService, Role,
};
use mysql_async::Pool;
use mysql_async::prelude::Queryable;
use serde_json::{Value, json};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

fn doris_pool() -> Option<Pool> {
    let required = std::env::var("DSE_IT_REQUIRED").ok().as_deref() == Some("1");
    let host = std::env::var("DSE_DORIS_MYSQL_HOST")
        .ok()
        .filter(|v| !v.is_empty())
        .or_else(|| required.then(|| "127.0.0.1".to_string()))?;
    let port: u16 = std::env::var("DSE_DORIS_MYSQL_PORT")
        .ok()
        .filter(|v| !v.is_empty())
        .map(|s| s.parse().expect("valid DSE_DORIS_MYSQL_PORT"))
        .unwrap_or(9030);
    let user = std::env::var("DSE_DORIS_USER")
        .ok()
        .filter(|v| !v.is_empty())
        .unwrap_or_else(|| "root".to_string());
    let password = std::env::var("DSE_DORIS_PASSWORD")
        .ok()
        .filter(|v| !v.is_empty());
    Some(Pool::new(doris_pool_opts(host, port, user, password)))
}

async fn checkpoint(local: &Local, applied_batch_id: u64) {
    local
        .save_batch(&[Checkpoint {
            table: "t".into(),
            token: 1,
            state: json!({
                "source_name": "mes", "epoch": 1, "hw": 5,
                "applied_batch_id": applied_batch_id, "holes": []
            }),
        }])
        .await
        .unwrap();
}

async fn submit(svc: &ApprovalService, params: Value) -> dse_core::Result<u64> {
    svc.request(
        "oper1",
        Role::Operator,
        DangerousAction::Purge,
        "t",
        params,
        "free space",
    )
    .await
    .map(|r| r.id)
}

async fn approve(svc: &ApprovalService, id: u64) -> dse_core::Result<dse_server::ApprovalRequest> {
    svc.approve_and_execute("appr1", Role::Approver, id, None)
        .await
}

#[tokio::test]
async fn live_doris_purge_preview_at_submit_and_approval() {
    let Some(pool) = doris_pool() else {
        return;
    };
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let db = format!(
        "dse_it_purge_preview_{}_{}",
        std::process::id(),
        nanos % 1_000_000_000
    );
    let mut conn = pool.get_conn().await.expect("connect Doris FE");
    conn.query_drop("SET time_zone = '+00:00'").await.unwrap();
    conn.query_drop(format!("CREATE DATABASE `{db}`"))
        .await
        .expect("create random test DB");

    let outcome = async {
        // The logical table `t` is the physical log table, in the same random database.
        conn.query_drop(format!(
            "CREATE TABLE `{db}`.`t` ( \
                `__cdc_date` DATE NOT NULL, `__serial_id` BIGINT NOT NULL, \
                `__cdc_created_at` DATETIME(6) NOT NULL, `__batch_id` BIGINT NOT NULL, \
                `__epoch` INT NOT NULL ) \
             DUPLICATE KEY (`__cdc_date`, `__serial_id`) \
             AUTO PARTITION BY RANGE (date_trunc(`__cdc_date`, 'day')) () \
             DISTRIBUTED BY HASH (`__serial_id`) BUCKETS 1 \
             PROPERTIES ('replication_num' = '1')"
        ))
        .await
        .expect("create AUTO PARTITION log table");
        conn.query_drop(format!(
            "INSERT INTO `{db}`.`t` VALUES \
             ('2026-01-01', 1, '2026-01-01 01:00:00', 1, 1), \
             ('2026-01-01', 2, '2026-01-01 02:00:00', 1, 1), \
             ('2026-01-02', 3, '2026-01-02 03:00:00', 2, 1), \
             ('2026-01-03', 4, '2026-01-03 04:00:00', 3, 1), \
             ('2026-01-03', 5, '2026-01-03 05:00:00', 3, 1)"
        ))
        .await
        .unwrap();

        let local = Arc::new(Local::default());
        let previewer = PurgePreviewService::new(
            Arc::new(DorisPreviewer::new(DorisPurgeClient::new(pool.clone()))),
            ConfigRepo::new(Arc::clone(&local) as Arc<dyn ConfigStore>),
            Arc::clone(&local) as Arc<dyn StateStore>,
            db.clone(),
            db.clone(),
        );
        let svc = ApprovalService::new(
            Arc::new(InMemoryApprovalStore::new()),
            Arc::new(InMemoryAuditStore::new()),
            Arc::new(Metrics::new()),
        )
        .with_work_queue(Arc::clone(&local) as _)
        .with_config_store(Arc::clone(&local) as _)
        .with_state_store(Arc::clone(&local) as _)
        .with_purge_preview(previewer);

        // No checkpoint: the applied high watermark is unknown, so the request is refused.
        let err = submit(&svc, json!({"target": "log", "before_time": "2026-01-04T00:00:00Z"}))
            .await
            .unwrap_err();
        assert!(err.to_string().contains("applied high watermark"), "{err}");

        // Batch 2 (serial 3) is not applied yet: the cutoff is clamped to its time, so only the
        // 2026-01-01 partition may go.
        checkpoint(&local, 1).await;
        let clamped_id = submit(
            &svc,
            json!({"target": "log", "method": "drop_partition", "before_time": "2026-01-04T00:00:00Z"}),
        )
        .await
        .expect("submit with live preview");
        let req = svc.list().await.unwrap().into_iter().find(|r| r.id == clamped_id).unwrap();
        let pv = stored_preview(&req.params).expect("server preview");
        assert_eq!(pv.partitions.len(), 1, "{}", pv.summary);
        assert_eq!(
            pv.effective_cutoff,
            Some(PurgeCutoff::BeforeTime("2026-01-02T03:00:00Z".parse().unwrap()))
        );
        let clamp = pv.clamp.clone().expect("clamp info");
        assert!(clamp.clamped);
        assert_eq!((clamp.epoch, clamp.high_watermark, clamp.lowest_open_hole), (1, 5, None));

        // Batch 2 gets applied before approval: the same purge would now also drop the 01-02
        // and 01-03 partitions, so the approval is refused and the request stays pending.
        checkpoint(&local, 3).await;
        let Error::InvalidInput(msg) = approve(&svc, clamped_id).await.unwrap_err() else {
            panic!("expected a refusal");
        };
        assert!(msg.contains("resubmit"), "{msg}");
        let still = svc.list().await.unwrap().into_iter().find(|r| r.id == clamped_id).unwrap();
        assert_eq!(still.status, ApprovalStatus::Pending);
        assert!(
            local.lease("w", 1, Duration::from_secs(30)).await.unwrap().is_empty(),
            "a refused approval enqueues nothing"
        );

        // Resubmitted with the new coverage, the full set is shown and approval passes.
        let id = submit(
            &svc,
            json!({"target": "log", "method": "drop_partition", "before_time": "2026-01-04T00:00:00Z"}),
        )
        .await
        .unwrap();
        let shown = svc.list().await.unwrap().into_iter().find(|r| r.id == id).unwrap();
        let shown = stored_preview(&shown.params).unwrap();
        assert_eq!(shown.partitions.len(), 3, "{}", shown.summary);
        assert!(!shown.clamp.as_ref().unwrap().clamped);
        let done = approve(&svc, id).await.expect("unchanged set is approved");
        let approved = stored_preview(&done.params).unwrap();
        assert_eq!(approved.partitions, shown.partitions);
        let leased = local.lease("w", 1, Duration::from_secs(30)).await.unwrap().pop().unwrap();
        let spec = JobSpec::from_split(&leased.split).unwrap().unwrap();
        let JobAction::Purge(pp) = spec.action else { panic!() };
        assert_eq!(pp.preview.unwrap().partitions, shown.partitions);

        // A serial lightweight delete: clamped to the first unapplied serial (3 while batch 2
        // is unapplied) and scoped to the current epoch.
        checkpoint(&local, 1).await;
        let id = submit(
            &svc,
            json!({"target": "log", "method": "lightweight_delete", "before_serial": 100}),
        )
        .await
        .unwrap();
        let req = svc.list().await.unwrap().into_iter().find(|r| r.id == id).unwrap();
        let pv = stored_preview(&req.params).unwrap();
        assert_eq!(pv.cutoff, Some(PurgeCutoff::BeforeSerial(100)));
        assert_eq!(pv.effective_cutoff, Some(PurgeCutoff::BeforeSerial(3)));
        assert_eq!(pv.estimated_rows, Some(2), "{}", pv.summary);
        assert_eq!(pv.epoch_scope.as_ref().map(|e| e.epoch), Some(1));
    }
    .await;
    let _ = conn
        .query_drop(format!("DROP DATABASE IF EXISTS `{db}` FORCE"))
        .await;
    outcome
}
