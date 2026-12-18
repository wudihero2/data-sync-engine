//! The one place a Doris purge request is built from purge parameters.
//!
//! The server's approval preview (`dse-server` `purge_preview`) and the worker's execution
//! (`dse-worker` `purge_executor`) both call [`build_doris_purge_request`], so what the approver
//! sees and what the worker runs come from the same method parsing, cutoff requirement and
//! partition bound. Each caller still decides the cutoff itself (approval pins it; a scheduled run
//! derives it from its fire time) and where the table, metadata names and apply coverage come
//! from.

use crate::types::{
    DEFAULT_DELETE_BATCH_ROWS, DorisPurgeLayer, DorisPurgeMethod, DorisPurgeRequest,
    DynamicPartitionConfig, LogApplyCoverage, PartitionPurgeOp, PurgeCutoff,
};
use dse_core::meta_columns::MetaColumnNames;
use dse_core::{Error, Result};
use serde_json::Value;

/// Inputs to [`build_doris_purge_request`].
#[derive(Debug, Clone)]
pub struct DorisPurgeRequestInput {
    pub logical_table: String,
    pub database: String,
    pub table: String,
    pub layer: DorisPurgeLayer,
    /// Method name as requested (`drop_partition`, `truncate_partition`, `lightweight_delete`,
    /// `dynamic_partition_ttl` and their short aliases); `None` means `drop_partition`.
    pub method: Option<String>,
    /// The cutoff the caller resolved (fixed at approval, or derived for a scheduled run).
    pub cutoff: Option<PurgeCutoff>,
    /// Retention for `dynamic_partition_ttl` (required by it).
    pub retention_days: Option<u32>,
    /// Extra parameters: `dynamic_partition_end` (u32) and `dynamic_partition_prefix` (string).
    pub extra: Value,
    pub allow_raw_purge: bool,
    /// Filter column for `lightweight_delete`.
    pub delete_column: Option<String>,
    pub batch_rows: Option<u64>,
    pub max_batches: Option<u32>,
    pub meta_columns: MetaColumnNames,
    pub apply_coverage: Option<LogApplyCoverage>,
    /// Partition names the approval showed (`params.preview.partitions`). Kept for every
    /// partition method, `dynamic_partition_ttl` included, so the purge refuses any other
    /// partition; dropped for `lightweight_delete`, which works on rows.
    pub approved_partitions: Option<Vec<String>>,
}

/// Normalized method name: trimmed, lower case, `drop_partition` when absent.
pub fn normalized_purge_method(method: Option<&str>) -> String {
    method
        .unwrap_or("drop_partition")
        .trim()
        .to_ascii_lowercase()
}

/// Whether `method` (as given in purge parameters) is `dynamic_partition_ttl` or an alias.
pub fn is_dynamic_partition_ttl(method: Option<&str>) -> bool {
    matches!(
        normalized_purge_method(method).as_str(),
        "dynamic_partition_ttl" | "dynamic_partition" | "ttl"
    )
}

/// Build and validate the Doris purge request for `input`.
pub fn build_doris_purge_request(input: DorisPurgeRequestInput) -> Result<DorisPurgeRequest> {
    let method_str = normalized_purge_method(input.method.as_deref());
    let need = |what: &str| {
        input.cutoff.ok_or_else(|| {
            Error::InvalidInput(format!(
                "{what} requires before_time, before_serial, or retention_days"
            ))
        })
    };
    let method = match method_str.as_str() {
        "dynamic_partition_ttl" | "dynamic_partition" | "ttl" => {
            let retain_days = input.retention_days.ok_or_else(|| {
                Error::InvalidInput("dynamic_partition_ttl requires retention_days > 0".into())
            })?;
            let mut cfg = DynamicPartitionConfig::days(retain_days);
            if let Some(end) = input.extra.get("dynamic_partition_end") {
                let end = end
                    .as_u64()
                    .and_then(|e| u32::try_from(e).ok())
                    .ok_or_else(|| {
                        Error::InvalidInput(format!(
                            "dynamic_partition_end must be a non-negative 32-bit integer, got {end}"
                        ))
                    })?;
                cfg.end = Some(end);
            }
            if let Some(prefix) = input
                .extra
                .get("dynamic_partition_prefix")
                .and_then(Value::as_str)
            {
                cfg.prefix = Some(prefix.to_string());
            }
            DorisPurgeMethod::DynamicPartitionTtl(cfg)
        }
        "drop_partition" | "drop" => DorisPurgeMethod::DropOrTruncatePartition {
            op: PartitionPurgeOp::Drop,
            cutoff: need("drop_partition")?,
        },
        "truncate_partition" | "truncate" => DorisPurgeMethod::DropOrTruncatePartition {
            op: PartitionPurgeOp::Truncate,
            cutoff: need("truncate_partition")?,
        },
        "lightweight_delete" | "delete" => DorisPurgeMethod::LightweightDelete {
            cutoff: need("lightweight_delete")?,
            column: input.delete_column.clone(),
            batch_rows: input.batch_rows.unwrap_or(DEFAULT_DELETE_BATCH_ROWS),
            max_batches: input.max_batches,
        },
        other => {
            return Err(Error::InvalidInput(format!(
                "unsupported Doris purge method '{other}'"
            )));
        }
    };
    let approved_partitions = match method {
        DorisPurgeMethod::LightweightDelete { .. } => None,
        DorisPurgeMethod::DropOrTruncatePartition { .. }
        | DorisPurgeMethod::DynamicPartitionTtl(_) => input.approved_partitions,
    };
    let req = DorisPurgeRequest {
        logical_table: input.logical_table,
        database: input.database,
        table: input.table,
        layer: input.layer,
        allow_raw_purge: input.allow_raw_purge,
        meta_columns: input.meta_columns,
        method,
        apply_coverage: match input.layer {
            DorisPurgeLayer::Log => input.apply_coverage,
            DorisPurgeLayer::Raw => None,
        },
        approved_partitions,
    };
    req.validate()?;
    Ok(req)
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::{DateTime, Utc};

    fn input(layer: DorisPurgeLayer, method: &str) -> DorisPurgeRequestInput {
        DorisPurgeRequestInput {
            logical_table: "t".into(),
            database: "db".into(),
            table: "t".into(),
            layer,
            method: Some(method.into()),
            cutoff: None,
            retention_days: None,
            extra: Value::Null,
            allow_raw_purge: layer == DorisPurgeLayer::Raw,
            delete_column: None,
            batch_rows: None,
            max_batches: None,
            meta_columns: MetaColumnNames::defaults(),
            apply_coverage: None,
            approved_partitions: Some(vec!["p1".into()]),
        }
    }

    #[test]
    fn ttl_keeps_the_approved_partitions_and_reads_extra() {
        let mut i = input(DorisPurgeLayer::Raw, " TTL ");
        i.retention_days = Some(30);
        i.extra = serde_json::json!({"dynamic_partition_end": 3, "dynamic_partition_prefix": "d"});
        let req = build_doris_purge_request(i).unwrap();
        let DorisPurgeMethod::DynamicPartitionTtl(cfg) = &req.method else {
            panic!("{:?}", req.method)
        };
        assert_eq!(cfg.end, Some(3));
        assert_eq!(cfg.prefix.as_deref(), Some("d"));
        assert_eq!(req.approved_partitions, Some(vec!["p1".to_string()]));
    }

    #[test]
    fn ttl_rejects_an_out_of_range_end_and_needs_retention() {
        let mut i = input(DorisPurgeLayer::Raw, "dynamic_partition_ttl");
        assert!(build_doris_purge_request(i.clone()).is_err());
        i.retention_days = Some(30);
        i.extra = serde_json::json!({"dynamic_partition_end": 1u64 << 33});
        let err = build_doris_purge_request(i).unwrap_err();
        assert!(err.to_string().contains("dynamic_partition_end"), "{err}");
    }

    #[test]
    fn partition_methods_need_a_cutoff_and_delete_drops_the_partition_bound() {
        let before: DateTime<Utc> = "2026-06-01T00:00:00Z".parse().unwrap();
        let err = build_doris_purge_request(input(DorisPurgeLayer::Raw, "drop")).unwrap_err();
        assert!(err.to_string().contains("drop_partition requires"), "{err}");

        let mut i = input(DorisPurgeLayer::Raw, "truncate_partition");
        i.cutoff = Some(PurgeCutoff::BeforeTime(before));
        let req = build_doris_purge_request(i).unwrap();
        assert_eq!(
            req.method,
            DorisPurgeMethod::DropOrTruncatePartition {
                op: PartitionPurgeOp::Truncate,
                cutoff: PurgeCutoff::BeforeTime(before)
            }
        );
        assert_eq!(req.approved_partitions, Some(vec!["p1".to_string()]));

        let mut i = input(DorisPurgeLayer::Raw, "lightweight_delete");
        i.cutoff = Some(PurgeCutoff::BeforeTime(before));
        i.delete_column = Some("UPDATED_AT".into());
        let req = build_doris_purge_request(i).unwrap();
        assert_eq!(req.approved_partitions, None);
        assert!(matches!(
            req.method,
            DorisPurgeMethod::LightweightDelete {
                batch_rows: DEFAULT_DELETE_BATCH_ROWS,
                ..
            }
        ));
    }

    #[test]
    fn default_method_is_drop_and_unknown_methods_and_raw_without_opt_in_are_refused() {
        let mut i = input(DorisPurgeLayer::Raw, "drop");
        i.method = None;
        i.cutoff = Some(PurgeCutoff::BeforeSerial(10));
        assert!(matches!(
            build_doris_purge_request(i.clone()).unwrap().method,
            DorisPurgeMethod::DropOrTruncatePartition {
                op: PartitionPurgeOp::Drop,
                ..
            }
        ));
        i.method = Some("vacuum".into());
        assert!(build_doris_purge_request(i.clone()).is_err());
        i.method = None;
        i.allow_raw_purge = false;
        assert!(build_doris_purge_request(i).is_err());
    }

    #[test]
    fn raw_requests_never_carry_apply_coverage() {
        let mut i = input(DorisPurgeLayer::Raw, "drop");
        i.cutoff = Some(PurgeCutoff::BeforeSerial(10));
        i.apply_coverage = Some(LogApplyCoverage {
            source: "s".into(),
            epoch: 1,
            applied_batch_id: 1,
            hw: 1,
            lowest_open_hole: None,
        });
        assert_eq!(build_doris_purge_request(i).unwrap().apply_coverage, None);
    }

    #[test]
    fn ttl_alias_detection() {
        assert!(is_dynamic_partition_ttl(Some(" Dynamic_Partition ")));
        assert!(!is_dynamic_partition_ttl(None));
        assert!(!is_dynamic_partition_ttl(Some("drop")));
    }
}
