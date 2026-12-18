//! Replay and Reconcile guard persisted per logical table in [`ConfigStore`].
//!
//! ## Storage choice (`ConfigStore` vs `StateStore`)
//!
//! Purge bounds are stored in `ConfigStore` under `purge_guard:{logical_table}` rather than
//! `StateStore` for three reasons:
//! 1. **No fencing-token conflict**: `StateStore` entries are owned by the table's active
//!    Enumerator/Reader fencing token. A purge worker runs independently of the streaming lease
//!    and needs lock-free monotonic updates via `ConfigStore`'s per-key optimistic CAS
//!    (`expected: Option<u64>`).
//! 2. **Uniform visibility across control plane and engines**: `dse-server` (for pre-submission
//!    Replay approval checks), `dse-worker`, `dse-engine`, and `dse-reconcile` all share
//!    `ConfigStore` in `Local`, `PgCoord`, and `K8s` (`DorisConfigStore`) modes.
//! 3. **Low write frequency**: Purges are infrequent operational jobs, so bumping `config_version`
//!    on completion adds negligible overhead and promptly notifies watchers.

use crate::types::DorisPurgeLayer;
use chrono::{DateTime, Utc};
use dse_core::traits::ConfigStore;
use dse_core::{Error, Result};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

/// Key prefix inside [`ConfigStore`] for per-table purge bounds.
pub const PURGE_GUARD_KEY_PREFIX: &str = "purge_guard:";

const MAX_CAS_ATTEMPTS: usize = 16;

/// Canonical [`ConfigStore`] key for a logical sync table's purge guard.
pub fn purge_guard_key(table: &str) -> String {
    format!("{PURGE_GUARD_KEY_PREFIX}{}", table.trim())
}

/// Operation checked against recorded purge bounds before starting.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum GuardedOperation {
    Replay,
    Reconcile,
}

impl GuardedOperation {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Replay => "Replay",
            Self::Reconcile => "Reconcile",
        }
    }
}

/// Monotonically non-decreasing purged bound recorded for one layer (`log` or `raw`).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct LayerPurgeBound {
    /// Rows strictly older than this UTC instant have been purged.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub purged_before_time: Option<DateTime<Utc>>,
    /// Rows with `serial_id` strictly below this value have been purged.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub purged_before_serial: Option<u64>,
    /// Last purge method that advanced this bound.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_method: Option<String>,
    /// Whether any purge on this layer dropped/truncated partitions (removing `__seq` tombstones).
    #[serde(default)]
    pub drops_sequence_tombstones: bool,
    /// UTC timestamp when this bound was last updated.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub updated_at: Option<DateTime<Utc>>,
}

impl LayerPurgeBound {
    /// Merge `incoming` monotonically so purged bounds never move backward.
    pub fn merge(&mut self, incoming: &Self) {
        if let Some(t) = incoming.purged_before_time {
            self.purged_before_time = Some(match self.purged_before_time {
                Some(prev) => prev.max(t),
                None => t,
            });
        }
        if let Some(s) = incoming.purged_before_serial {
            self.purged_before_serial = Some(match self.purged_before_serial {
                Some(prev) => prev.max(s),
                None => s,
            });
        }
        if incoming.last_method.is_some() {
            self.last_method = incoming.last_method.clone();
        }
        self.drops_sequence_tombstones |= incoming.drops_sequence_tombstones;
        self.updated_at = incoming.updated_at.or_else(|| Some(Utc::now()));
    }
}

/// Persisted purge bounds for one logical sync table.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct TablePurgeGuard {
    pub table: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub log: Option<LayerPurgeBound>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub raw: Option<LayerPurgeBound>,
    /// Log serial bounds per epoch: a serial purge of the log removes rows of one epoch only
    /// (serial spaces of different sources are not comparable). `log.purged_before_serial`
    /// stays the maximum over all epochs for callers that do not know the epoch.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub log_serial_by_epoch: BTreeMap<u32, u64>,
    /// Log serial bound recorded without an epoch (older purges), which applies to every epoch.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub log_serial_unscoped: Option<u64>,
}

impl TablePurgeGuard {
    /// The log serial bound a start in `epoch` must respect (`None` epoch: every epoch's).
    pub fn log_serial_bound(&self, epoch: Option<u32>) -> Option<u64> {
        let log = self.log.as_ref()?;
        let Some(epoch) = epoch else {
            return log.purged_before_serial;
        };
        if self.log_serial_by_epoch.is_empty() {
            // Only bounds recorded before epochs were tracked: they apply to every epoch.
            return log.purged_before_serial;
        }
        match (
            self.log_serial_by_epoch.get(&epoch).copied(),
            self.log_serial_unscoped,
        ) {
            (Some(a), Some(b)) => Some(a.max(b)),
            (a, b) => a.or(b),
        }
    }
}

/// Requested starting point for a Replay or Reconcile run.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct GuardCheckRequest {
    pub operation: GuardedOperation,
    /// Inclusive starting UTC timestamp of the Replay or Reconcile window.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub from_time: Option<DateTime<Utc>>,
    /// Inclusive starting CDC `serial_id` of the Replay or Reconcile window.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub from_serial: Option<u64>,
    /// Epoch `from_serial` belongs to. `None` compares it with every epoch's log bound
    /// (conservative); `Some(e)` compares like with like.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub serial_epoch: Option<u32>,
}

impl GuardCheckRequest {
    pub fn replay(from_time: Option<DateTime<Utc>>, from_serial: Option<u64>) -> Self {
        Self {
            operation: GuardedOperation::Replay,
            from_time,
            from_serial,
            serial_epoch: None,
        }
    }

    pub fn reconcile(from_time: Option<DateTime<Utc>>, from_serial: Option<u64>) -> Self {
        Self {
            operation: GuardedOperation::Reconcile,
            from_time,
            from_serial,
            serial_epoch: None,
        }
    }

    /// Name the epoch `from_serial` belongs to.
    pub fn with_serial_epoch(mut self, epoch: u32) -> Self {
        self.serial_epoch = Some(epoch);
        self
    }
}

/// Load the recorded purge guard for `table` from [`ConfigStore`], if any.
pub async fn load_purge_guard(
    store: &dyn ConfigStore,
    table: &str,
) -> Result<Option<TablePurgeGuard>> {
    let key = purge_guard_key(table);
    let Some(entry) = store.get(&key).await? else {
        return Ok(None);
    };
    let guard: TablePurgeGuard = serde_json::from_value(entry.value).map_err(|e| {
        Error::Backend(format!("failed to deserialize purge guard at '{key}': {e}"))
    })?;
    Ok(Some(guard))
}

/// Atomically record (and monotonically advance) the purged bound for `table` and `layer`.
pub async fn record_purge_bound(
    store: &dyn ConfigStore,
    table: &str,
    layer: DorisPurgeLayer,
    incoming: LayerPurgeBound,
) -> Result<TablePurgeGuard> {
    record_purge_bound_in_epoch(store, table, layer, incoming, None).await
}

/// [`record_purge_bound`] where a log serial bound belongs to `serial_epoch` (a serial purge of
/// the log scoped to that epoch's rows).
pub async fn record_purge_bound_in_epoch(
    store: &dyn ConfigStore,
    table: &str,
    layer: DorisPurgeLayer,
    incoming: LayerPurgeBound,
    serial_epoch: Option<u32>,
) -> Result<TablePurgeGuard> {
    let table_clean = table.trim();
    if table_clean.is_empty() {
        return Err(Error::InvalidInput("table must not be empty".into()));
    }
    if incoming.purged_before_time.is_none() && incoming.purged_before_serial.is_none() {
        return Err(Error::InvalidInput(
            "purge bound must include at least one of purged_before_time or purged_before_serial"
                .into(),
        ));
    }

    let key = purge_guard_key(table_clean);
    for _ in 0..MAX_CAS_ATTEMPTS {
        let existing = store.get(&key).await?;
        let (expected_version, mut guard) = match existing {
            Some(entry) => {
                let parsed: TablePurgeGuard = serde_json::from_value(entry.value)
                    .map_err(|e| Error::Backend(format!("corrupt purge guard '{key}': {e}")))?;
                (Some(entry.version), parsed)
            }
            None => (
                None,
                TablePurgeGuard {
                    table: table_clean.to_string(),
                    ..TablePurgeGuard::default()
                },
            ),
        };

        if layer == DorisPurgeLayer::Log
            && let Some(serial) = incoming.purged_before_serial
        {
            // Before the first epoch-scoped entry, keep older (unscoped) bounds applying to
            // every epoch.
            let legacy = guard
                .log
                .as_ref()
                .and_then(|b| b.purged_before_serial)
                .filter(|_| guard.log_serial_by_epoch.is_empty());
            let unscoped_now = match serial_epoch {
                Some(_) => legacy,
                None => Some(serial).max(legacy),
            };
            guard.log_serial_unscoped = guard.log_serial_unscoped.max(unscoped_now);
            if let Some(epoch) = serial_epoch {
                let slot = guard.log_serial_by_epoch.entry(epoch).or_insert(serial);
                *slot = (*slot).max(serial);
            }
        }

        let slot = match layer {
            DorisPurgeLayer::Log => guard.log.get_or_insert_with(LayerPurgeBound::default),
            DorisPurgeLayer::Raw => guard.raw.get_or_insert_with(LayerPurgeBound::default),
        };
        slot.merge(&incoming);

        let value = serde_json::to_value(&guard)
            .map_err(|e| Error::Backend(format!("failed to serialize purge guard: {e}")))?;
        match store.put(&key, expected_version, value).await {
            Ok(_) => return Ok(guard),
            Err(Error::Conflict) => continue,
            Err(e) => return Err(e),
        }
    }

    Err(Error::Conflict)
}

/// Pure check verifying that a Replay or Reconcile starting point does not precede any
/// recorded `log` or `raw` purge bound.
///
/// Designed to be called directly by `dse-engine`, `dse-reconcile`, `dse-server`, and `dse-worker`.
pub fn check_replay_or_reconcile_allowed(
    guard: Option<&TablePurgeGuard>,
    req: &GuardCheckRequest,
) -> Result<()> {
    let Some(guard) = guard else {
        return Ok(());
    };

    let layers: [(&str, Option<&LayerPurgeBound>); 2] =
        [("log", guard.log.as_ref()), ("raw", guard.raw.as_ref())];

    for (layer_name, maybe_bound) in layers {
        let Some(bound) = maybe_bound else {
            continue;
        };

        // Fail closed when the start cannot be compared with the recorded bound: no start at
        // all means "replay everything still there", which silently skips the purged range.
        let serial_bound = if layer_name == "log" {
            guard.log_serial_bound(req.serial_epoch)
        } else {
            bound.purged_before_serial
        };
        let time_comparable = req.from_time.is_some() && bound.purged_before_time.is_some();
        let serial_comparable = req.from_serial.is_some() && serial_bound.is_some();
        let has_bound = bound.purged_before_time.is_some() || serial_bound.is_some();
        if has_bound && !time_comparable && !serial_comparable {
            let needed = match (bound.purged_before_time, serial_bound) {
                (Some(_), Some(_)) => "from_time or from_serial",
                (Some(_), None) => "from_time",
                _ => "from_serial",
            };
            let what = if req.from_time.is_none() && req.from_serial.is_none() {
                "no start was given"
            } else {
                "the start cannot be compared with it"
            };
            return Err(Error::InvalidInput(format!(
                "{} refused for table '{}': {layer_name} was purged ({}) and {what}; give {needed} at or after the purge bound",
                req.operation.as_str(),
                guard.table,
                describe_bound(bound),
            )));
        }

        if let (Some(req_time), Some(purged_before)) = (req.from_time, bound.purged_before_time)
            && req_time < purged_before
        {
            let extra = if layer_name == "raw" && bound.drops_sequence_tombstones {
                " (partition purge removed __seq tombstones; replaying earlier data could resurrect deleted rows)"
            } else {
                ""
            };
            return Err(Error::InvalidInput(format!(
                "{} refused for table '{}': requested start time {} is earlier than {} purge bound {}{extra}",
                req.operation.as_str(),
                guard.table,
                req_time.to_rfc3339(),
                layer_name,
                purged_before.to_rfc3339(),
            )));
        }

        if let (Some(req_serial), Some(purged_before)) = (req.from_serial, serial_bound)
            && req_serial < purged_before
        {
            let extra = if layer_name == "raw" && bound.drops_sequence_tombstones {
                " (partition purge removed __seq tombstones; replaying earlier data could resurrect deleted rows)"
            } else {
                ""
            };
            return Err(Error::InvalidInput(format!(
                "{} refused for table '{}': requested start serial {} is earlier than {} purge bound {}{extra}",
                req.operation.as_str(),
                guard.table,
                req_serial,
                layer_name,
                purged_before,
            )));
        }
    }

    Ok(())
}

fn describe_bound(b: &LayerPurgeBound) -> String {
    let mut parts = Vec::new();
    if let Some(t) = b.purged_before_time {
        parts.push(format!("before {}", t.to_rfc3339()));
    }
    if let Some(s) = b.purged_before_serial {
        parts.push(format!("below serial {s}"));
    }
    parts.join(", ")
}

/// Load the purge guard for `table` from [`ConfigStore`] and verify that a Replay or Reconcile
/// starting at `req` is allowed.
///
/// Entry point for `dse-engine`, `dse-reconcile`, `dse-server`, and `dse-worker`.
pub async fn ensure_replay_or_reconcile_allowed(
    store: &dyn ConfigStore,
    table: &str,
    req: &GuardCheckRequest,
) -> Result<()> {
    let guard = load_purge_guard(store, table).await?;
    check_replay_or_reconcile_allowed(guard.as_ref(), req)
}

#[cfg(test)]
mod tests {
    use super::*;
    use dse_coord_local::Local;

    fn time_guard(t: DateTime<Utc>) -> TablePurgeGuard {
        TablePurgeGuard {
            table: "lot_hist".into(),
            log: Some(LayerPurgeBound {
                purged_before_time: Some(t),
                ..LayerPurgeBound::default()
            }),
            ..TablePurgeGuard::default()
        }
    }

    /// A Replay with no start replays everything still in `log`; after a purge that silently
    /// skips the purged range (and, after a partition drop on raw, can resurrect deleted rows).
    #[test]
    fn unbounded_replay_is_refused_after_a_purge() {
        let t: DateTime<Utc> = "2026-06-01T00:00:00Z".parse().unwrap();
        let g = time_guard(t);
        for req in [
            GuardCheckRequest::replay(None, None),
            GuardCheckRequest::reconcile(None, None),
        ] {
            let err = check_replay_or_reconcile_allowed(Some(&g), &req).unwrap_err();
            assert!(err.to_string().contains("no start was given"), "{err}");
        }
        // Without any recorded purge an unbounded run is fine.
        check_replay_or_reconcile_allowed(None, &GuardCheckRequest::replay(None, None)).unwrap();
    }

    /// A start in a dimension the guard does not record cannot be checked against it.
    #[test]
    fn start_that_cannot_be_compared_with_the_bound_is_refused() {
        let t: DateTime<Utc> = "2026-06-01T00:00:00Z".parse().unwrap();
        let g = time_guard(t);
        let err =
            check_replay_or_reconcile_allowed(Some(&g), &GuardCheckRequest::replay(None, Some(5)))
                .unwrap_err();
        assert!(err.to_string().contains("from_time"), "{err}");
        // A comparable start at or after the bound is allowed.
        check_replay_or_reconcile_allowed(Some(&g), &GuardCheckRequest::replay(Some(t), Some(5)))
            .unwrap();
    }

    /// Serial spaces of different epochs (sources) are not comparable: a serial purge of epoch 1
    /// below 1000 says nothing about epoch 2's serial 50, while an unknown epoch stays
    /// conservative and older unscoped bounds keep applying to every epoch.
    #[tokio::test]
    async fn log_serial_bounds_are_compared_within_their_epoch() {
        let store = Local::default();
        let serial_bound = |s: u64| LayerPurgeBound {
            purged_before_serial: Some(s),
            last_method: Some("lightweight_delete".into()),
            ..LayerPurgeBound::default()
        };
        record_purge_bound_in_epoch(
            &store,
            "t",
            DorisPurgeLayer::Log,
            serial_bound(1000),
            Some(1),
        )
        .await
        .unwrap();
        let replay = |s: u64| GuardCheckRequest::replay(None, Some(s));
        // Same epoch: compared.
        let err =
            ensure_replay_or_reconcile_allowed(&store, "t", &replay(999).with_serial_epoch(1))
                .await
                .unwrap_err();
        assert!(err.to_string().contains("start serial 999"), "{err}");
        // Other epoch: its serials were not purged.
        ensure_replay_or_reconcile_allowed(&store, "t", &replay(50).with_serial_epoch(2))
            .await
            .unwrap();
        // Unknown epoch: conservative.
        ensure_replay_or_reconcile_allowed(&store, "t", &replay(50))
            .await
            .unwrap_err();

        // An unscoped (older) bound applies to every epoch.
        let legacy = Local::default();
        record_purge_bound(&legacy, "t", DorisPurgeLayer::Log, serial_bound(300))
            .await
            .unwrap();
        record_purge_bound_in_epoch(
            &legacy,
            "t",
            DorisPurgeLayer::Log,
            serial_bound(100),
            Some(2),
        )
        .await
        .unwrap();
        let g = load_purge_guard(&legacy, "t").await.unwrap().unwrap();
        assert_eq!(g.log_serial_bound(Some(2)), Some(300));
        assert_eq!(g.log_serial_bound(Some(5)), Some(300));
        assert_eq!(g.log_serial_bound(None), Some(300));
    }

    #[tokio::test]
    async fn guard_persists_monotonically_and_blocks_replay_and_reconcile_before_bound() {
        let store = Local::default();
        let t1: DateTime<Utc> = "2026-06-01T00:00:00Z".parse().unwrap();
        let t2: DateTime<Utc> = "2026-06-15T00:00:00Z".parse().unwrap();
        let t0: DateTime<Utc> = "2026-05-15T00:00:00Z".parse().unwrap();

        // No guard yet -> allowed
        ensure_replay_or_reconcile_allowed(
            &store,
            "lot_hist",
            &GuardCheckRequest::replay(Some(t0), Some(1)),
        )
        .await
        .unwrap();

        // Record log purge bound at t2 / serial 500
        record_purge_bound(
            &store,
            "lot_hist",
            DorisPurgeLayer::Log,
            LayerPurgeBound {
                purged_before_time: Some(t2),
                purged_before_serial: Some(500),
                last_method: Some("drop_partition".into()),
                drops_sequence_tombstones: true,
                updated_at: Some(t2),
            },
        )
        .await
        .unwrap();

        // Attempt to regress bound to earlier t1 / serial 100 -> stays at t2 / 500
        let merged = record_purge_bound(
            &store,
            "lot_hist",
            DorisPurgeLayer::Log,
            LayerPurgeBound {
                purged_before_time: Some(t1),
                purged_before_serial: Some(100),
                last_method: Some("lightweight_delete".into()),
                drops_sequence_tombstones: false,
                updated_at: Some(t2),
            },
        )
        .await
        .unwrap();
        let log_b = merged.log.as_ref().unwrap();
        assert_eq!(log_b.purged_before_time, Some(t2));
        assert_eq!(log_b.purged_before_serial, Some(500));
        assert!(log_b.drops_sequence_tombstones);

        // Replay before time bound -> refused
        let err = ensure_replay_or_reconcile_allowed(
            &store,
            "lot_hist",
            &GuardCheckRequest::replay(Some(t1), None),
        )
        .await
        .unwrap_err();
        assert!(err.to_string().contains("Replay refused"));

        // Reconcile before serial bound -> refused
        let err = ensure_replay_or_reconcile_allowed(
            &store,
            "lot_hist",
            &GuardCheckRequest::reconcile(None, Some(499)),
        )
        .await
        .unwrap_err();
        assert!(err.to_string().contains("Reconcile refused"));

        // Exact boundary or later -> allowed
        ensure_replay_or_reconcile_allowed(
            &store,
            "lot_hist",
            &GuardCheckRequest::replay(Some(t2), Some(500)),
        )
        .await
        .unwrap();
        ensure_replay_or_reconcile_allowed(
            &store,
            "lot_hist",
            &GuardCheckRequest::reconcile(Some(t2), Some(500)),
        )
        .await
        .unwrap();

        // Record raw partition purge at later time -> raw message warns about __seq tombstones
        let t3: DateTime<Utc> = "2026-07-01T00:00:00Z".parse().unwrap();
        record_purge_bound(
            &store,
            "lot_hist",
            DorisPurgeLayer::Raw,
            LayerPurgeBound {
                purged_before_time: Some(t3),
                purged_before_serial: None,
                last_method: Some("drop_partition".into()),
                drops_sequence_tombstones: true,
                updated_at: Some(t3),
            },
        )
        .await
        .unwrap();
        let err = ensure_replay_or_reconcile_allowed(
            &store,
            "lot_hist",
            &GuardCheckRequest::replay(Some(t2), None),
        )
        .await
        .unwrap_err();
        let msg = err.to_string();
        assert!(
            msg.contains("raw purge bound") && msg.contains("__seq"),
            "{msg}"
        );
    }
}
