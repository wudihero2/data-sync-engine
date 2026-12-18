#![cfg(feature = "it")]
//! Live integration tests for `dse-purge-doris` against Apache Doris (`test_doris_pipeline`).
//!
//! Uses random `dse_it_purge_*` databases that are unconditionally dropped at the end of each test.
//! Set `DSE_DORIS_MYSQL_HOST` (default `127.0.0.1`), `DSE_DORIS_MYSQL_PORT` (default `9030`),
//! `DSE_DORIS_USER` (default `root`), `DSE_DORIS_PASSWORD` (default empty), and `DSE_IT_REQUIRED=1`.

use chrono::{DateTime, NaiveDate, Utc};
use dse_coord_local::Local;
use dse_core::meta_columns::MetaColumnNames;
use dse_purge_doris::{
    DorisPurgeClient, DorisPurgeLayer, DorisPurgeMethod, DorisPurgeRequest, DynamicPartitionConfig,
    GuardCheckRequest, LogApplyCoverage, PartitionDecision, PartitionPurgeOp, PurgeCutoff,
    doris_pool_opts, ensure_replay_or_reconcile_allowed, format_backup_comment, load_purge_guard,
};
use mysql_async::prelude::Queryable;
use mysql_async::{Pool, Row};
use std::time::{SystemTime, UNIX_EPOCH};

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

fn random_db_name(tag: &str) -> String {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    format!(
        "dse_it_purge_{tag}_{}_{}",
        std::process::id(),
        nanos % 1_000_000_000
    )
}

async fn drop_db_best_effort(pool: &Pool, db: &str) {
    if let Ok(mut conn) = pool.get_conn().await {
        let _ = conn
            .query_drop(format!("DROP DATABASE IF EXISTS `{db}` FORCE"))
            .await;
    }
}

#[tokio::test]
async fn live_doris_all_purge_methods_replay_guard_and_backup_retention() {
    let Some(pool) = doris_pool() else {
        return;
    };
    let db = random_db_name("all");
    let mut conn = pool.get_conn().await.expect("connect Doris FE");
    conn.query_drop("SET time_zone = '+00:00'").await.unwrap();
    conn.query_drop(format!("CREATE DATABASE `{db}`"))
        .await
        .expect("create random test DB");

    let client = DorisPurgeClient::new(pool.clone());
    let coord = Local::default();

    let test_res = async {
        // =========================================================================
        // 1. Dynamic Partition TTL (forbidden on log, allowed on partitioned raw only)
        // =========================================================================
        conn.query_drop(format!(
            "CREATE TABLE `{db}`.`raw_dyn` ( \
                `EVENT_DATE` DATE NOT NULL, \
                `ID` BIGINT NOT NULL \
            ) UNIQUE KEY (`EVENT_DATE`, `ID`) \
            PARTITION BY RANGE (`EVENT_DATE`) () \
            DISTRIBUTED BY HASH (`ID`) BUCKETS 1 \
            PROPERTIES ( \
                'replication_num' = '1', \
                'enable_unique_key_merge_on_write' = 'true', \
                'dynamic_partition.enable' = 'true', \
                'dynamic_partition.time_unit' = 'DAY', \
                'dynamic_partition.start' = '-30', \
                'dynamic_partition.end' = '2', \
                'dynamic_partition.prefix' = 'p', \
                'dynamic_partition.buckets' = '1' \
            )"
        ))
        .await
        .expect("create dynamic partition raw table");

        // DynamicPartitionTtl MUST be refused on log tables (log uses AUTO PARTITION)
        let log_dyn_denied = DorisPurgeRequest {
            logical_table: "mfg__dyn_orders".into(),
            database: db.clone(),
            table: "raw_dyn".into(),
            layer: DorisPurgeLayer::Log,
            allow_raw_purge: false,
            meta_columns: MetaColumnNames::defaults(),
            method: DorisPurgeMethod::DynamicPartitionTtl(DynamicPartitionConfig::days(14)),
            apply_coverage: None,
            approved_partitions: None,
        };
        assert!(
            client.preview(&log_dyn_denied).await.is_err(),
            "dynamic_partition_ttl must be refused on log tables"
        );

        // DynamicPartitionTtl succeeds on a partitioned raw table with explicit allow_raw_purge
        let dyn_req = DorisPurgeRequest {
            logical_table: "mfg__dyn_orders".into(),
            database: db.clone(),
            table: "raw_dyn".into(),
            layer: DorisPurgeLayer::Raw,
            allow_raw_purge: true,
            meta_columns: MetaColumnNames::defaults(),
            method: DorisPurgeMethod::DynamicPartitionTtl(DynamicPartitionConfig {
                retain_units: 14,
                end: Some(3),
                prefix: Some("p".into()),
                ..DynamicPartitionConfig::days(14)
            }),
            apply_coverage: None,
            approved_partitions: None,
        };
        let dyn_preview = client.preview(&dyn_req).await.expect("preview dynamic TTL");
        let dp = dyn_preview.dynamic_partition.as_ref().expect("dynamic plan");
        assert_eq!(
            dp.current_properties
                .get("dynamic_partition.start")
                .map(String::as_str),
            Some("-30")
        );
        assert_eq!(
            dp.desired_properties
                .get("dynamic_partition.start")
                .map(String::as_str),
            Some("-14")
        );

        let dyn_rep = client
            .execute_and_record_guard(&dyn_preview, &coord)
            .await
            .expect("execute dynamic TTL");
        assert!(dyn_rep.replay_guard_recorded);

        // Verify SHOW CREATE TABLE reflects updated dynamic_partition.start = "-14"
        let create_row: Row = conn
            .query_first(format!("SHOW CREATE TABLE `{db}`.`raw_dyn`"))
            .await
            .unwrap()
            .unwrap();
        let ddl: String = create_row.get(1).unwrap();
        assert!(
            ddl.contains("\"dynamic_partition.start\" = \"-14\""),
            "expected updated start=-14 in DDL: {ddl}"
        );
        assert!(
            ddl.contains("\"dynamic_partition.end\" = \"3\""),
            "expected updated end=3 in DDL: {ddl}"
        );

        // An approved TTL purge may not expire a partition the approval did not show: the
        // refusal happens in the preview, before any ALTER.
        conn.query_drop(format!(
            "CREATE TABLE `{db}`.`raw_ttl_old` ( \
                `EVENT_DATE` DATE NOT NULL, \
                `ID` BIGINT NOT NULL \
            ) UNIQUE KEY (`EVENT_DATE`, `ID`) \
            PARTITION BY RANGE (`EVENT_DATE`) ( \
                PARTITION p20200101 VALUES LESS THAN ('2020-01-02'), \
                PARTITION pfuture VALUES LESS THAN ('2099-01-01') \
            ) \
            DISTRIBUTED BY HASH (`ID`) BUCKETS 1 \
            PROPERTIES ('replication_num' = '1', 'enable_unique_key_merge_on_write' = 'true')"
        ))
        .await
        .expect("create range raw table with an old partition");
        let mut ttl_req = dyn_req.clone();
        ttl_req.table = "raw_ttl_old".into();
        ttl_req.approved_partitions = Some(Vec::new());
        let err = client.preview(&ttl_req).await.unwrap_err();
        assert!(err.to_string().contains("did not cover"), "{err}");
        ttl_req.approved_partitions = Some(vec!["p20200101".into()]);
        let ttl_preview = client
            .preview(&ttl_req)
            .await
            .expect("TTL preview within the approved partitions");
        assert_eq!(
            ttl_preview.targeted_partition_names(),
            vec!["p20200101".to_string()]
        );

        // =========================================================================
        // 2. Drop Partition on AUTO PARTITION log table + Replay Guard
        // =========================================================================
        conn.query_drop(format!(
            "CREATE TABLE `{db}`.`log_part` ( \
                `__cdc_date` DATE NOT NULL, \
                `__serial_id` BIGINT NOT NULL, \
                `__cdc_created_at` DATETIME(6) NOT NULL, \
                `__batch_id` BIGINT NOT NULL, \
                `__epoch` INT NOT NULL \
            ) DUPLICATE KEY (`__cdc_date`, `__serial_id`) \
            AUTO PARTITION BY RANGE (date_trunc(`__cdc_date`, 'day')) () \
            DISTRIBUTED BY HASH (`__serial_id`) BUCKETS 1 \
            PROPERTIES ('replication_num' = '1')"
        ))
        .await
        .expect("create AUTO PARTITION log table");
        conn.query_drop(format!(
            "INSERT INTO `{db}`.`log_part` VALUES \
             ('2026-01-01', 1, '2026-01-01 01:00:00', 1, 1), \
             ('2026-01-01', 2, '2026-01-01 02:00:00', 1, 1), \
             ('2026-01-02', 3, '2026-01-02 03:00:00', 2, 1), \
             ('2026-01-03', 4, '2026-01-03 04:00:00', 3, 1), \
             ('2026-01-03', 5, '2026-01-03 05:00:00', 3, 1)"
        ))
        .await
        .unwrap();

        let drop_cutoff = PurgeCutoff::BeforeDate(NaiveDate::from_ymd_opt(2026, 1, 3).unwrap());
        let drop_req = DorisPurgeRequest {
            logical_table: "mfg__orders".into(),
            database: db.clone(),
            table: "log_part".into(),
            layer: DorisPurgeLayer::Log,
            allow_raw_purge: false,
            meta_columns: MetaColumnNames::defaults(),
            method: DorisPurgeMethod::DropOrTruncatePartition {
                op: PartitionPurgeOp::Drop,
                cutoff: drop_cutoff,
            },
            apply_coverage: None,
            approved_partitions: None,
        };
        // Without apply coverage (no checkpoint) a log purge is refused.
        let err = client.preview(&drop_req).await.unwrap_err();
        assert!(err.to_string().contains("applied high watermark"), "{err}");

        // Batch 2 (the 2026-01-02 row) is not applied to raw yet: the cutoff is clamped to it,
        // so only the 2026-01-01 partition may go.
        let mut drop_req = drop_req;
        drop_req.apply_coverage = Some(LogApplyCoverage {
            source: "mes".into(),
            epoch: 1,
            applied_batch_id: 1,
            hw: 5,
            lowest_open_hole: None,
        });
        let clamped = client.preview(&drop_req).await.expect("preview clamped drop");
        assert_eq!(clamped.targeted_partition_names().len(), 1, "{}", clamped.summary);
        assert_eq!(
            clamped.effective_cutoff,
            Some(PurgeCutoff::BeforeTime(
                "2026-01-02T03:00:00Z".parse().unwrap()
            ))
        );
        // An approval that covered no partition refuses the drop.
        let mut unapproved = drop_req.clone();
        unapproved.approved_partitions = Some(Vec::new());
        let err = client.preview(&unapproved).await.unwrap_err();
        assert!(err.to_string().contains("did not cover"), "{err}");

        // Once batch 2 is applied the full cutoff is used.
        drop_req.apply_coverage = Some(LogApplyCoverage {
            applied_batch_id: 3,
            ..drop_req.apply_coverage.clone().unwrap()
        });
        let drop_preview = client.preview(&drop_req).await.expect("preview drop partition");
        assert_eq!(drop_preview.targeted_partition_names().len(), 2);
        assert_eq!(
            drop_preview
                .partitions
                .iter()
                .filter(|p| matches!(p.decision, PartitionDecision::Skip { .. }))
                .count(),
            1
        );

        let drop_rep = client
            .execute_and_record_guard(&drop_preview, &coord)
            .await
            .expect("execute drop partition");
        assert_eq!(drop_rep.dropped_partitions.len(), 2);
        assert!(drop_rep.replay_guard_recorded);

        let remaining_log: u64 = conn
            .query_first(format!("SELECT COUNT(*) FROM `{db}`.`log_part`"))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(remaining_log, 2);

        // Verify Replay & Reconcile guard refuses before 2026-01-03T00:00:00Z and allows at/after
        let before_t: DateTime<Utc> = "2026-01-02T12:00:00Z".parse().unwrap();
        let at_t: DateTime<Utc> = "2026-01-03T00:00:00Z".parse().unwrap();
        assert!(
            ensure_replay_or_reconcile_allowed(
                &coord,
                "mfg__orders",
                &GuardCheckRequest::replay(Some(before_t), None),
            )
            .await
            .is_err()
        );
        assert!(
            ensure_replay_or_reconcile_allowed(
                &coord,
                "mfg__orders",
                &GuardCheckRequest::reconcile(Some(before_t), None),
            )
            .await
            .is_err()
        );
        ensure_replay_or_reconcile_allowed(
            &coord,
            "mfg__orders",
            &GuardCheckRequest::replay(Some(at_t), None),
        )
        .await
        .unwrap();

        // =========================================================================
        // 3. Truncate Partition on Raw table (default-off refused, opt-in succeeds)
        // =========================================================================
        conn.query_drop(format!(
            "CREATE TABLE `{db}`.`raw_part` ( \
                `EVENT_DATE` DATE NOT NULL, \
                `ID` BIGINT NOT NULL, \
                `VAL` VARCHAR(32) NULL \
            ) UNIQUE KEY (`EVENT_DATE`, `ID`) \
            PARTITION BY RANGE (`EVENT_DATE`) ( \
                PARTITION `p20260101` VALUES LESS THAN ('2026-01-02'), \
                PARTITION `p20260102` VALUES LESS THAN ('2026-01-03') \
            ) \
            DISTRIBUTED BY HASH (`ID`) BUCKETS 1 \
            PROPERTIES ('replication_num' = '1', 'enable_unique_key_merge_on_write' = 'true')"
        ))
        .await
        .expect("create partitioned raw table");
        conn.query_drop(format!(
            "INSERT INTO `{db}`.`raw_part` VALUES \
             ('2026-01-01', 1, 'old1'), ('2026-01-01', 2, 'old2'), \
             ('2026-01-02', 3, 'keep3')"
        ))
        .await
        .unwrap();

        // Raw purge defaults to off -> MUST refuse
        let raw_denied = DorisPurgeRequest {
            logical_table: "mfg__orders".into(),
            database: db.clone(),
            table: "raw_part".into(),
            layer: DorisPurgeLayer::Raw,
            allow_raw_purge: false,
            meta_columns: MetaColumnNames::defaults(),
            method: DorisPurgeMethod::DropOrTruncatePartition {
                op: PartitionPurgeOp::Truncate,
                cutoff: PurgeCutoff::BeforeDate(NaiveDate::from_ymd_opt(2026, 1, 2).unwrap()),
            },
            apply_coverage: None,
            approved_partitions: None,
        };
        assert!(
            client.preview(&raw_denied).await.is_err(),
            "raw purge without explicit allow_raw_purge=true must fail"
        );

        let mut raw_allowed = raw_denied;
        raw_allowed.allow_raw_purge = true;
        let trunc_preview = client
            .preview(&raw_allowed)
            .await
            .expect("preview raw truncate");
        assert_eq!(trunc_preview.targeted_partition_names(), vec!["p20260101"]);
        let trunc_rep = client
            .execute_and_record_guard(&trunc_preview, &coord)
            .await
            .expect("execute raw truncate");
        assert_eq!(trunc_rep.truncated_partitions, vec!["p20260101"]);

        // Partition p20260101 still exists (truncated, not dropped) and only 1 row remains
        let remaining_raw: u64 = conn
            .query_first(format!("SELECT COUNT(*) FROM `{db}`.`raw_part`"))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(remaining_raw, 1);
        let guard = load_purge_guard(&coord, "mfg__orders").await.unwrap().unwrap();
        assert!(guard.raw.as_ref().unwrap().drops_sequence_tombstones);

        // =========================================================================
        // 4. Lightweight DELETE in bounded batches (serial on log + time on raw)
        // =========================================================================
        conn.query_drop(format!(
            "CREATE TABLE `{db}`.`log_del` ( \
                `__cdc_date` DATE NOT NULL, \
                `__serial_id` BIGINT NOT NULL, \
                `__cdc_created_at` DATETIME(6) NOT NULL, \
                `__batch_id` BIGINT NOT NULL DEFAULT '1', \
                `__epoch` INT NOT NULL DEFAULT '1' \
            ) DUPLICATE KEY (`__cdc_date`, `__serial_id`) \
            DISTRIBUTED BY HASH (`__serial_id`) BUCKETS 1 \
            PROPERTIES ('replication_num' = '1')"
        ))
        .await
        .expect("create log_del table");
        conn.query_drop(format!(
            "INSERT INTO `{db}`.`log_del` (`__cdc_date`, `__serial_id`, `__cdc_created_at`) VALUES \
             ('2026-01-01', 10, '2026-01-01 01:00:00'), \
             ('2026-01-01', 20, '2026-01-01 02:00:00'), \
             ('2026-01-01', 20, '2026-01-01 02:00:00'), \
             ('2026-01-01', 30, '2026-01-01 03:00:00'), \
             ('2026-01-01', 40, '2026-01-01 04:00:00'), \
             ('2026-01-01', 50, '2026-01-01 05:00:00'), \
             ('2026-01-01', 100, '2026-01-01 10:00:00'), \
             ('2026-01-01', 110, '2026-01-01 11:00:00')"
        ))
        .await
        .unwrap();
        // A row of epoch 2 (another source, lower serials): a serial cutoff of epoch 1 must not
        // touch it.
        conn.query_drop(format!(
            "INSERT INTO `{db}`.`log_del` (`__cdc_date`, `__serial_id`, `__cdc_created_at`, `__epoch`) \
             VALUES ('2026-01-02', 5, '2026-01-02 00:00:00', 2)"
        ))
        .await
        .unwrap();
        let epoch1 = LogApplyCoverage {
            source: "mes".into(),
            epoch: 1,
            applied_batch_id: 1,
            hw: 200,
            lowest_open_hole: None,
        };

        // An open hole at serial 30 in epoch 1 clamps the serial cutoff to 30.
        let holed = DorisPurgeRequest {
            logical_table: "mfg__serial_tbl".into(),
            database: db.clone(),
            table: "log_del".into(),
            layer: DorisPurgeLayer::Log,
            allow_raw_purge: false,
            meta_columns: MetaColumnNames::defaults(),
            method: DorisPurgeMethod::LightweightDelete {
                cutoff: PurgeCutoff::BeforeSerial(100),
                column: None,
                batch_rows: 2,
                max_batches: None,
            },
            apply_coverage: Some(LogApplyCoverage {
                lowest_open_hole: Some(30),
                ..epoch1.clone()
            }),
            approved_partitions: None,
        };
        let ph = client.preview(&holed).await.expect("preview holed delete");
        assert_eq!(ph.effective_cutoff, Some(PurgeCutoff::BeforeSerial(30)));
        assert_eq!(ph.estimated_rows, 3, "{}", ph.summary);

        // First run capped at max_batches=1, batch_rows=2 -> deletes first chunk only
        let del_log_req = DorisPurgeRequest {
            logical_table: "mfg__serial_tbl".into(),
            database: db.clone(),
            table: "log_del".into(),
            layer: DorisPurgeLayer::Log,
            allow_raw_purge: false,
            meta_columns: MetaColumnNames::defaults(),
            method: DorisPurgeMethod::LightweightDelete {
                cutoff: PurgeCutoff::BeforeSerial(100),
                column: None, // defaults to meta_columns.serial_id (`__serial_id`)
                batch_rows: 2,
                max_batches: Some(1),
            },
            apply_coverage: Some(epoch1.clone()),
            approved_partitions: None,
        };
        let p1 = client.preview(&del_log_req).await.expect("preview log delete 1");
        assert_eq!(p1.estimated_rows, 6);
        assert_eq!(p1.estimated_batches, 3);
        let r1 = client.execute(&p1).await.expect("execute bounded batch 1");
        assert_eq!(r1.batches, 1);
        assert!(r1.rows_purged >= 2 && r1.rows_purged < 6);

        // Second run unbounded batches drains the remaining rows < 100 and records Replay Guard
        let mut del_log_rest = del_log_req;
        del_log_rest.method = DorisPurgeMethod::LightweightDelete {
            cutoff: PurgeCutoff::BeforeSerial(100),
            column: None,
            batch_rows: 2,
            max_batches: None,
        };
        let p2 = client.preview(&del_log_rest).await.unwrap();
        let r2 = client.execute_and_record_guard(&p2, &coord).await.unwrap();
        assert_eq!(r1.rows_purged + r2.rows_purged, 6);
        assert!(r2.replay_guard_recorded);
        let rem_del_log: u64 = conn
            .query_first(format!("SELECT COUNT(*) FROM `{db}`.`log_del`"))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(rem_del_log, 3, "two epoch-1 rows >= 100 and the epoch-2 row remain");
        let epoch2_left: u64 = conn
            .query_first(format!(
                "SELECT COUNT(*) FROM `{db}`.`log_del` WHERE `__epoch` = 2"
            ))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(epoch2_left, 1);
        // The guard records the serial bound under epoch 1 only.
        ensure_replay_or_reconcile_allowed(
            &coord,
            "mfg__serial_tbl",
            &GuardCheckRequest::reconcile(None, Some(5)).with_serial_epoch(2),
        )
        .await
        .unwrap();
        assert!(
            ensure_replay_or_reconcile_allowed(
                &coord,
                "mfg__serial_tbl",
                &GuardCheckRequest::reconcile(None, Some(99)).with_serial_epoch(1),
            )
            .await
            .is_err()
        );

        // Replay/Reconcile guard blocks serial < 100 and allows >= 100
        assert!(
            ensure_replay_or_reconcile_allowed(
                &coord,
                "mfg__serial_tbl",
                &GuardCheckRequest::reconcile(None, Some(99)),
            )
            .await
            .is_err()
        );
        ensure_replay_or_reconcile_allowed(
            &coord,
            "mfg__serial_tbl",
            &GuardCheckRequest::reconcile(None, Some(100)),
        )
        .await
        .unwrap();

        // Lightweight DELETE by time bound on raw UNIQUE KEY MOW table
        conn.query_drop(format!(
            "CREATE TABLE `{db}`.`raw_del` ( \
                `ID` BIGINT NOT NULL, \
                `UPDATED_AT` DATETIME(6) NOT NULL \
            ) UNIQUE KEY (`ID`) \
            DISTRIBUTED BY HASH (`ID`) BUCKETS 1 \
            PROPERTIES ('replication_num' = '1', 'enable_unique_key_merge_on_write' = 'true')"
        ))
        .await
        .expect("create raw_del");
        conn.query_drop(format!(
            "INSERT INTO `{db}`.`raw_del` VALUES \
             (1, '2026-01-01 00:00:00'), \
             (2, '2026-01-02 00:00:00'), \
             (3, '2026-01-03 00:00:00'), \
             (4, '2026-02-01 00:00:00')"
        ))
        .await
        .unwrap();

        let raw_time_cutoff: DateTime<Utc> = "2026-01-15T00:00:00Z".parse().unwrap();
        let raw_del_req = DorisPurgeRequest {
            logical_table: "mfg__raw_del".into(),
            database: db.clone(),
            table: "raw_del".into(),
            layer: DorisPurgeLayer::Raw,
            allow_raw_purge: true,
            meta_columns: MetaColumnNames::defaults(),
            method: DorisPurgeMethod::LightweightDelete {
                cutoff: PurgeCutoff::BeforeTime(raw_time_cutoff),
                column: Some("UPDATED_AT".into()),
                batch_rows: 2,
                max_batches: None,
            },
            apply_coverage: None,
            approved_partitions: None,
        };
        let rp = client.preview(&raw_del_req).await.expect("preview raw delete");
        assert_eq!(rp.estimated_rows, 3);
        let rr = client
            .execute_and_record_guard(&rp, &coord)
            .await
            .expect("execute raw delete");
        assert_eq!(rr.rows_purged, 3);
        assert_eq!(rr.batches, 2);
        let rem_raw_del: u64 = conn
            .query_first(format!("SELECT COUNT(*) FROM `{db}`.`raw_del`"))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(rem_raw_del, 1);

        // =========================================================================
        // 5. DataInit Backup Retention (never drops unmarked, live, unexpired, or views)
        // =========================================================================
        let now: DateTime<Utc> = "2026-06-15T12:00:00Z".parse().unwrap();
        let past: DateTime<Utc> = "2026-06-15T10:00:00Z".parse().unwrap();
        let future: DateTime<Utc> = "2026-06-16T12:00:00Z".parse().unwrap();

        for tbl in [
            "orders",
            "orders__shadow",
            "active_tbl__shadow",
            "unmarked__shadow",
        ] {
            conn.query_drop(format!(
                "CREATE TABLE `{db}`.`{tbl}` (`ID` BIGINT NOT NULL) \
                 UNIQUE KEY (`ID`) DISTRIBUTED BY HASH (`ID`) BUCKETS 1 \
                 PROPERTIES ('replication_num' = '1')"
            ))
            .await
            .unwrap();
        }
        // View with __shadow name must also never be dropped
        conn.query_drop(format!(
            "CREATE VIEW `{db}`.`view_tbl__shadow` AS SELECT `ID` FROM `{db}`.`orders`"
        ))
        .await
        .unwrap();

        // Stamp expired marker on orders__shadow (should DROP)
        client
            .mark_backup_table(&db, "orders__shadow", "orders", past)
            .await
            .expect("mark expired backup");
        // Stamp active/unexpired marker on active_tbl__shadow (should KEEP)
        client
            .mark_backup_table(&db, "active_tbl__shadow", "active_tbl", future)
            .await
            .expect("mark active backup");
        // Put backup-looking comment on LIVE table `orders` (MUST KEEP!)
        conn.query_drop(format!(
            "ALTER TABLE `{db}`.`orders` MODIFY COMMENT '{}'",
            format_backup_comment("orders", past)
        ))
        .await
        .unwrap();
        // Put non-marker comment on unmarked__shadow (MUST KEEP!)
        conn.query_drop(format!(
            "ALTER TABLE `{db}`.`unmarked__shadow` MODIFY COMMENT 'manual user table'"
        ))
        .await
        .unwrap();

        let bk_plan = client
            .preview_backup_cleanup(&db, now)
            .await
            .expect("preview backup cleanup");
        assert_eq!(bk_plan.drop_candidates, vec!["orders__shadow".to_string()]);

        let bk_report = client
            .drop_expired_backups(&db, now)
            .await
            .expect("drop expired backups");
        assert_eq!(bk_report.dropped, vec!["orders__shadow".to_string()]);

        // Verify orders__shadow is gone while all 4 protected objects still exist!
        let remaining_objs: Vec<String> = conn
            .query(format!(
                "SELECT TABLE_NAME FROM information_schema.tables \
                 WHERE TABLE_SCHEMA = '{db}' \
                 AND TABLE_NAME IN ('orders', 'orders__shadow', 'active_tbl__shadow', 'unmarked__shadow', 'view_tbl__shadow') \
                 ORDER BY TABLE_NAME"
            ))
            .await
            .unwrap();
        assert_eq!(
            remaining_objs,
            vec![
                "active_tbl__shadow".to_string(),
                "orders".to_string(),
                "unmarked__shadow".to_string(),
                "view_tbl__shadow".to_string(),
            ]
        );

        Ok::<(), String>(())
    }
    .await;

    // Unconditional cleanup of random test DB
    drop_db_best_effort(&pool, &db).await;
    test_res.unwrap();
}
