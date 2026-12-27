//! Per-table control record shared by every worker (`ConfigStore`, optimistic versions).
//!
//! The record is how runners in different processes coordinate on one table without sharing
//! memory:
//!
//! - **Persisted facts** the in-memory registry is rebuilt from after a crash or on another
//!   pod: the first serial of each epoch ([`EpochStart`]), the metadata column names and their
//!   revision, and the old stream's coverage point used by SwitchSource ([`Coverage`]).
//!   The current epoch, high watermark, holes and source stay in the engine's `StateStore`
//!   checkpoint; an epoch start is looked up by the checkpoint's epoch, so a crash between
//!   writing this record and the checkpoint never pairs a start with the wrong epoch.
//! - **Directives** the stream owner (the worker holding the table's enumerator lease) polls
//!   between CDC steps: queued operations ([`ControlOp`]: SwitchSource, rewind, re-read serials,
//!   rename) that need the
//!   stream stopped or restarted. With no stream owner, the requester takes the enumerator
//!   lease and executes the operation itself.

use dse_core::batching::OomPauseState;
use dse_core::identity::{REINIT_FIELD, ReinitRequired};
use dse_core::meta_columns::MetaColumnNames;
use dse_core::traits::{ConfigEntry, ConfigStore};
use dse_core::{Error, Result};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

#[derive(Default)]
struct PollCache {
    checked: Option<(tokio::time::Instant, u64)>,
    /// Active single-flight `config_version()` refresh watcher, if one is in flight.
    refreshing: Option<tokio::sync::watch::Receiver<bool>>,
    tables: BTreeMap<String, Arc<tokio::sync::OnceCell<PolledControl>>>,
}

#[derive(Clone)]
pub(crate) struct PolledControl {
    pub(crate) control: TableControl,
    pub(crate) paused: Option<bool>,
    pub(crate) oom_pause: Option<OomPauseState>,
    /// Re-initialization marker of an approved identity change (see [`dse_core::identity`]).
    pub(crate) reinit: Option<ReinitRequired>,
}

#[derive(Default)]
pub(crate) struct PendingOomPause {
    attempted_version: Option<u64>,
    attempted_pause: Option<OomPauseState>,
    after_success: bool,
}

impl PendingOomPause {
    pub(crate) fn new(after_success: bool) -> Self {
        Self {
            after_success,
            ..Self::default()
        }
    }
}

#[derive(Debug, Clone, Copy)]
pub struct OomRecovery {
    pub cooldown: Duration,
    /// The pause at this count stays paused until an operator resumes it.
    pub max_pauses: u64,
}

impl Default for OomRecovery {
    fn default() -> Self {
        Self {
            cooldown: Duration::from_secs(600),
            max_pauses: 4,
        }
    }
}

impl OomRecovery {
    fn pause(self, previous_count: u64, now_ms: u64) -> OomPauseState {
        let count = previous_count.saturating_add(1);
        let base = u64::try_from(self.cooldown.as_millis()).unwrap_or(u64::MAX);
        let factor = 1u64
            .checked_shl((count - 1).min(64) as u32)
            .unwrap_or(u64::MAX);
        OomPauseState {
            count,
            resume_at_ms: (count < self.max_pauses)
                .then(|| now_ms.saturating_add(base.saturating_mul(factor))),
        }
    }
}

pub const OOM_PAUSE_FIELD: &str = "oom_pause";

/// Key of the table configuration edited by the server and read by its CDC owner.
pub fn sync_table_config_key(table: &str) -> String {
    format!("sync_table:{table}")
}

/// `ConfigStore` key prefix of the control records.
pub const CONTROL_KEY_PREFIX: &str = "dse-pipeline:table:";

/// Done or failed operations kept for their requesters to read.
const KEEP_FINISHED_OPS: usize = 32;

/// Where an epoch starts.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct EpochStart {
    pub source: String,
    /// First serial of the epoch on `source` (Reconcile starts here by default).
    pub start_serial: u64,
    /// Operation that created the epoch (makes a re-run SwitchSource idempotent).
    #[serde(default)]
    pub op: Option<String>,
}

/// Every source row whose transaction started before `poll_ms - max_transaction_duration` is
/// in the log of `epoch` (see [`crate::switch`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct Coverage {
    pub epoch: u32,
    /// Wall-clock milliseconds of a poll after which the stream had read everything committed
    /// before it (no buffered rows, high watermark at or past that poll's `MAX(SERIAL_ID)`).
    pub poll_ms: i64,
}

/// Legacy rebuild directive retained for compatibility with saved control records.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct DualApplyDirective {
    pub epoch: u32,
    pub min_serial_exclusive: u64,
    pub job_id: u64,
}

/// An operation on a table that needs its CDC stream stopped, edited or restarted.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum OpRequest {
    /// Light SwitchSource to `target`.
    Switch {
        target: String,
        /// Explicit rewind (milliseconds); the source group's rewind otherwise.
        #[serde(default)]
        rewind_ms: Option<u64>,
        /// Explicit rewind start (epoch milliseconds), for a table whose coverage is unknown.
        #[serde(default)]
        start_time_ms: Option<i64>,
    },
    /// Re-read the stream from `start` (Replay from Oracle CDC).
    Rewind {
        start: u64,
        #[serde(default)]
        epoch: Option<u32>,
        #[serde(default)]
        from_time: Option<chrono::DateTime<chrono::Utc>>,
    },
    /// Re-read single serials through the hole re-read (Reconcile).
    AddHoles {
        serials: Vec<u64>,
        #[serde(default)]
        epoch: Option<u32>,
        #[serde(default)]
        from_time: Option<chrono::DateTime<chrono::Utc>>,
    },
    /// Re-fetch settled time-capture queue rows missing from the log, by ROWID (time-mode
    /// Reconcile; at most `MAX_TIME_REPAIR_ROWS`).
    RepairTimeRows {
        id: u64,
        rowids: Vec<String>,
        #[serde(default)]
        epoch: Option<u32>,
        #[serde(default)]
        from_time: Option<chrono::DateTime<chrono::Utc>>,
    },
    /// Re-initialization after an approved identity change (GC-02): reload the table from its
    /// configuration, then start a new epoch on `source` at serial 0 (the new queue table is
    /// read from its start; nothing of the old position is kept).
    Reinit { source: String },
    /// Rename the metadata columns under the exclusive write gate.
    Rename {
        next: MetaColumnNames,
        #[serde(default)]
        from_version: Option<u64>,
        #[serde(default)]
        to_version: Option<u64>,
    },
    /// Manually adjust a table's checkpoint position under the enumerator lease.
    AdjustCheckpoint {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        high_watermark: Option<u64>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        time_coverage_ms: Option<i64>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        incr_watermark_ms: Option<i64>,
        #[serde(default)]
        clear_paused: bool,
    },
}

impl OpRequest {
    pub fn name(&self) -> &'static str {
        match self {
            Self::Switch { .. } => "switch",
            Self::Rewind { .. } => "rewind",
            Self::AddHoles { .. } => "add_holes",
            Self::RepairTimeRows { .. } => "repair_time_rows",
            Self::Reinit { .. } => "reinit",
            Self::Rename { .. } => "rename",
            Self::AdjustCheckpoint { .. } => "adjust_checkpoint",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OpState {
    Pending,
    Running,
    Done,
    Failed,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ControlOp {
    pub id: String,
    pub request: OpRequest,
    pub state: OpState,
    /// Worker running (or that ran) the operation.
    #[serde(default)]
    pub by: Option<String>,
    /// When the operation was claimed (wall-clock ms).
    #[serde(default)]
    pub claimed_ms: Option<i64>,
    #[serde(default)]
    pub result: Option<Value>,
    #[serde(default)]
    pub error: Option<String>,
}

impl ControlOp {
    /// Pending, or running under a claim older than `stale_before_ms` (its runner is gone).
    pub fn is_runnable(&self, stale_before_ms: i64) -> bool {
        match self.state {
            OpState::Pending => true,
            OpState::Running => self.claimed_ms.is_none_or(|t| t < stale_before_ms),
            _ => false,
        }
    }
}

impl ControlOp {
    pub fn is_finished(&self) -> bool {
        matches!(self.state, OpState::Done | OpState::Failed)
    }
}

/// The control record of one table.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct TableControl {
    #[serde(default)]
    pub epochs: BTreeMap<u32, EpochStart>,
    #[serde(default)]
    pub meta_version: Option<u64>,
    #[serde(default)]
    pub meta_names: Option<MetaColumnNames>,
    #[serde(default)]
    pub coverage: Option<Coverage>,
    #[serde(default)]
    pub dual_apply: Option<DualApplyDirective>,
    #[serde(default)]
    pub ops: Vec<ControlOp>,
}

impl TableControl {
    pub fn op(&self, id: &str) -> Option<&ControlOp> {
        self.ops.iter().find(|o| o.id == id)
    }

    pub fn op_mut(&mut self, id: &str) -> Option<&mut ControlOp> {
        self.ops.iter_mut().find(|o| o.id == id)
    }

    /// The oldest operation that is pending, or running but claimed before `stale_before_ms`
    /// (its runner died: the claim outlived the enumerator lease).
    pub fn next_runnable(&self, stale_before_ms: i64) -> Option<&ControlOp> {
        self.ops.iter().find(|o| o.is_runnable(stale_before_ms))
    }

    /// Record a coverage point; never moves backwards within an epoch.
    pub fn cover(&mut self, c: Coverage) {
        match &mut self.coverage {
            Some(old) if old.epoch == c.epoch && old.poll_ms >= c.poll_ms => {}
            slot => *slot = Some(c),
        }
    }

    fn prune(&mut self) {
        let finished = self.ops.iter().filter(|o| o.is_finished()).count();
        let mut drop = finished.saturating_sub(KEEP_FINISHED_OPS);
        self.ops.retain(|o| {
            if drop > 0 && o.is_finished() {
                drop -= 1;
                false
            } else {
                true
            }
        });
    }
}

/// Typed access to the control records in a `ConfigStore`.
#[derive(Clone)]
pub struct ControlStore {
    config: Arc<dyn ConfigStore>,
    polls: Arc<std::sync::Mutex<PollCache>>,
}

impl ControlStore {
    pub fn new(config: Arc<dyn ConfigStore>) -> Self {
        Self {
            config,
            polls: Arc::default(),
        }
    }

    pub fn config(&self) -> &Arc<dyn ConfigStore> {
        &self.config
    }

    fn key(table: &str) -> String {
        format!("{CONTROL_KEY_PREFIX}{table}")
    }

    async fn load_versioned(&self, table: &str) -> Result<(Option<u64>, TableControl)> {
        decode_control(table, self.config.get(&Self::key(table)).await?)
    }

    pub async fn load(&self, table: &str) -> Result<TableControl> {
        let _timer = dse_engine::timing::Timer::start(dse_engine::timing::Stage::ControlRead);
        Ok(self.load_versioned(table).await?.1)
    }

    /// One version probe per worker poll interval. Only background polls may
    /// reuse values. Claims, forced reads and CAS updates always read directly.
    ///
    /// Never holds the `PollCache` lock across `.await`: concurrent callers coalesce onto a
    /// single in-flight `config_version()` probe while `invalidate_poll`, pause/resume, and
    /// epoch updates proceed without blocking or reordering.
    pub(crate) async fn poll(&self, table: &str, interval: Duration) -> Result<PolledControl> {
        let _timer = dse_engine::timing::Timer::start(dse_engine::timing::Stage::ControlRead);
        enum PollAction {
            Fresh(Arc<tokio::sync::OnceCell<PolledControl>>),
            Wait(tokio::sync::watch::Receiver<bool>),
            Refresh(tokio::sync::watch::Sender<bool>),
        }

        let cell = loop {
            let action = {
                let mut cache = self.polls.lock().unwrap_or_else(|e| e.into_inner());
                let stale = cache.checked.is_none_or(|(at, _)| at.elapsed() >= interval);
                if !stale {
                    PollAction::Fresh(cache.tables.entry(table.to_owned()).or_default().clone())
                } else if let Some(rx) = &cache.refreshing {
                    PollAction::Wait(rx.clone())
                } else {
                    let (tx, rx) = tokio::sync::watch::channel(false);
                    cache.refreshing = Some(rx);
                    PollAction::Refresh(tx)
                }
            };

            match action {
                PollAction::Fresh(cell) => break cell,
                PollAction::Wait(mut rx) => {
                    // Single-flight follower: wakes when the leader finishes or is cancelled.
                    let _ = rx.wait_for(|done| *done).await;
                }
                PollAction::Refresh(tx) => {
                    // Clears `refreshing` and wakes all followers even if this task is cancelled
                    // mid-`.await`.
                    struct RefreshGuard<'a> {
                        polls: &'a std::sync::Mutex<PollCache>,
                        tx: tokio::sync::watch::Sender<bool>,
                    }
                    impl Drop for RefreshGuard<'_> {
                        fn drop(&mut self) {
                            let mut cache = self.polls.lock().unwrap_or_else(|e| e.into_inner());
                            cache.refreshing = None;
                            let _ = self.tx.send(true);
                        }
                    }
                    let _guard = RefreshGuard {
                        polls: &self.polls,
                        tx,
                    };
                    let now = tokio::time::Instant::now();
                    let version = self.config.config_version().await?;
                    let cell = {
                        let mut cache = self.polls.lock().unwrap_or_else(|e| e.into_inner());
                        // Monotonic guard: never let an older in-flight probe overwrite a newer
                        // observed version.
                        if cache.checked.is_none_or(|(_, old)| version >= old) {
                            if cache.checked.is_none_or(|(_, old)| old != version) {
                                cache.tables.clear();
                            }
                            cache.checked = Some((now, version));
                        }
                        cache.tables.entry(table.to_owned()).or_default().clone()
                    };
                    break cell;
                }
            }
        };
        // Independent cold reads can use the whole pool.
        cell.get_or_try_init(|| async {
            let mut entries = self
                .config
                .get_many(&[Self::key(table), sync_table_config_key(table)])
                .await?
                .into_iter();
            let (_, control) = decode_control(table, entries.next().flatten())?;
            let entry = entries.next().flatten();
            let (paused, oom_pause, reinit) = match entry {
                Some(entry) => (
                    Some(decode_paused(table, &entry.value)?),
                    decode_oom_pause(&entry.value)?,
                    decode_reinit(&entry.value)?,
                ),
                None => (None, None, None),
            };
            Ok(PolledControl {
                control,
                paused,
                oom_pause,
                reinit,
            })
        })
        .await
        .cloned()
    }

    pub(crate) async fn invalidate_poll(&self, table: &str) {
        self.polls
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .tables
            .remove(table);
    }

    /// Persist the same pause flag the console edits. Preserve all other table fields and use
    /// the version of the record read for each attempt. Unregistered standalone tables use
    /// their local PauseController.
    pub(crate) async fn pause_after_oom(
        &self,
        table: &str,
        pending: &mut PendingOomPause,
        policy: OomRecovery,
        now_ms: u64,
    ) -> Result<Option<OomPauseState>> {
        let key = sync_table_config_key(table);
        for _ in 0..8 {
            let Some(mut entry) = self.config.get(&key).await? else {
                return Ok(Some(OomPauseState {
                    count: 1,
                    resume_at_ms: None,
                }));
            };
            // A write that returned a backend error may already have committed. If a later
            // edit has advanced the version, let it stand rather than re-pausing after resume.
            let superseded = pending
                .attempted_version
                .is_some_and(|v| v != entry.version);
            let old = decode_oom_pause(&entry.value)?;
            let paused = decode_paused(table, &entry.value)?;
            if paused || superseded {
                self.invalidate_poll(table).await;
                return Ok(old.filter(|state| paused && Some(*state) == pending.attempted_pause));
            }
            let previous_count = old
                .filter(|_| !pending.after_success)
                .map_or(0, |old| old.count);
            let next = pending
                .attempted_pause
                .unwrap_or_else(|| policy.pause(previous_count, now_ms));
            entry.value["paused"] = Value::Bool(true);
            entry.value[OOM_PAUSE_FIELD] = serde_json::json!(next);
            let is_retry = pending.attempted_version.is_some();
            pending.attempted_version = Some(entry.version);
            pending.attempted_pause = Some(next);
            match self
                .config
                .put(&key, Some(entry.version), entry.value)
                .await
            {
                Ok(_) => {
                    self.invalidate_poll(table).await;
                    return Ok(Some(next));
                }
                Err(Error::Conflict) => {
                    if !is_retry {
                        pending.attempted_version = None;
                        pending.attempted_pause = None;
                    }
                }
                Err(err) => return Err(err),
            }
        }
        Err(Error::Conflict)
    }

    /// Recheck the current config under CAS before clearing a due OOM pause. A console pause
    /// clears the deadline and therefore wins even if our cached poll still shows it.
    pub(crate) async fn resume_after_oom(&self, table: &str, now_ms: u64) -> Result<bool> {
        self.update_oom_config(table, |value, paused, oom| {
            if !paused
                || oom
                    .and_then(|state| state.resume_at_ms)
                    .is_none_or(|at| now_ms < at)
            {
                return false;
            }
            value["paused"] = Value::Bool(false);
            value[OOM_PAUSE_FIELD]["resume_at_ms"] = Value::Null;
            true
        })
        .await
    }

    pub(crate) async fn reset_oom_count(&self, table: &str) -> Result<()> {
        self.update_oom_config(table, |value, _, oom| {
            oom.is_some_and(|state| state.resume_at_ms.is_none())
                && value
                    .as_object_mut()
                    .is_some_and(|fields| fields.remove(OOM_PAUSE_FIELD).is_some())
        })
        .await
        .map(|_| ())
    }

    /// The table's configured pause flag, read directly (never from the poll cache); `None`
    /// when the table has no configuration record.
    pub async fn load_paused(&self, table: &str) -> Result<Option<bool>> {
        match self.config.get(&sync_table_config_key(table)).await? {
            Some(entry) => decode_paused(table, &entry.value).map(Some),
            None => Ok(None),
        }
    }

    /// The table's re-initialization marker, read directly (never from the poll cache).
    pub async fn load_reinit(&self, table: &str) -> Result<Option<ReinitRequired>> {
        match self.config.get(&sync_table_config_key(table)).await? {
            Some(entry) => decode_reinit(&entry.value),
            None => Ok(None),
        }
    }

    /// Compare-and-set the table's re-initialization marker: `f` gets the current marker and
    /// returns the new one (`None` clears it); an error aborts without writing. Other fields of
    /// the table configuration are preserved. Returns the marker now stored (`None` also when
    /// the table has no configuration record).
    pub async fn update_reinit(
        &self,
        table: &str,
        f: impl Fn(Option<ReinitRequired>) -> Result<Option<ReinitRequired>>,
    ) -> Result<Option<ReinitRequired>> {
        let key = sync_table_config_key(table);
        for _ in 0..8 {
            let Some(mut entry) = self.config.get(&key).await? else {
                return Ok(None);
            };
            let current = decode_reinit(&entry.value)?;
            let next = f(current.clone())?;
            if next == current {
                return Ok(next);
            }
            let Some(fields) = entry.value.as_object_mut() else {
                return Err(Error::Backend(format!(
                    "table configuration of {table} is not an object"
                )));
            };
            match &next {
                Some(m) => {
                    fields.insert(
                        REINIT_FIELD.to_string(),
                        serde_json::to_value(m).map_err(|e| Error::Backend(e.to_string()))?,
                    );
                }
                None => {
                    fields.remove(REINIT_FIELD);
                }
            }
            match self
                .config
                .put(&key, Some(entry.version), entry.value)
                .await
            {
                Ok(_) => {
                    self.invalidate_poll(table).await;
                    return Ok(next);
                }
                Err(Error::Conflict) => continue,
                Err(e) => return Err(e),
            }
        }
        Err(Error::Conflict)
    }

    async fn update_oom_config(
        &self,
        table: &str,
        mutate: impl Fn(&mut Value, bool, Option<OomPauseState>) -> bool,
    ) -> Result<bool> {
        let key = sync_table_config_key(table);
        for _ in 0..8 {
            let Some(mut entry) = self.config.get(&key).await? else {
                return Ok(false);
            };
            let paused = decode_paused(table, &entry.value)?;
            let oom = decode_oom_pause(&entry.value)?;
            if !mutate(&mut entry.value, paused, oom) {
                return Ok(false);
            }
            match self
                .config
                .put(&key, Some(entry.version), entry.value)
                .await
            {
                Ok(_) => {
                    self.invalidate_poll(table).await;
                    return Ok(true);
                }
                Err(Error::Conflict) => continue,
                Err(e) => return Err(e),
            }
        }
        Err(Error::Conflict)
    }

    /// Read-modify-write with optimistic retries. `f` may run several times; returning an
    /// error aborts without writing. Nothing is written when `f` leaves the record unchanged.
    pub async fn update<R>(
        &self,
        table: &str,
        mut f: impl FnMut(&mut TableControl) -> Result<R>,
    ) -> Result<(R, TableControl)> {
        for _ in 0..100 {
            let (version, mut c) = self.load_versioned(table).await?;
            let before = c.clone();
            let r = f(&mut c)?;
            if c == before {
                return Ok((r, c));
            }
            c.prune();
            let value = serde_json::to_value(&c)
                .map_err(|e| Error::Backend(format!("serialize control record: {e}")))?;
            match self.config.put(&Self::key(table), version, value).await {
                Ok(_) => {
                    self.invalidate_poll(table).await;
                    return Ok((r, c));
                }
                Err(Error::Conflict) => {
                    tokio::task::yield_now().await;
                }
                Err(e) => return Err(e),
            }
        }
        Err(Error::Backend(format!(
            "control record of {table}: too many concurrent updates"
        )))
    }
}

fn decode_control(table: &str, entry: Option<ConfigEntry>) -> Result<(Option<u64>, TableControl)> {
    match entry {
        Some(e) => {
            let control = serde_json::from_value(e.value).map_err(|err| {
                Error::Backend(format!("invalid control record of {table}: {err}"))
            })?;
            Ok((Some(e.version), control))
        }
        None => Ok((None, TableControl::default())),
    }
}

fn decode_paused(table: &str, value: &Value) -> Result<bool> {
    value.get("paused").and_then(Value::as_bool).ok_or_else(|| {
        Error::Backend(format!(
            "invalid paused flag in table configuration of {table}"
        ))
    })
}

/// The re-initialization marker of a table configuration record (`None`: absent).
pub fn decode_reinit(value: &Value) -> Result<Option<ReinitRequired>> {
    match value.get(REINIT_FIELD) {
        None | Some(Value::Null) => Ok(None),
        Some(m) => serde_json::from_value(m.clone())
            .map(Some)
            .map_err(|err| Error::Backend(format!("invalid re-initialization marker: {err}"))),
    }
}

fn decode_oom_pause(value: &Value) -> Result<Option<OomPauseState>> {
    match value.get(OOM_PAUSE_FIELD) {
        None | Some(Value::Null) => Ok(None),
        Some(state) => serde_json::from_value(state.clone())
            .map(Some)
            .map_err(|err| Error::Backend(format!("invalid OOM pause state: {err}"))),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use dse_coord_local::Local;
    use std::sync::atomic::{AtomicBool, Ordering};

    #[derive(Default)]
    struct LostConfigWriteResponse {
        inner: Local,
        fail: AtomicBool,
    }

    #[async_trait::async_trait]
    impl ConfigStore for LostConfigWriteResponse {
        async fn get(&self, key: &str) -> Result<Option<ConfigEntry>> {
            self.inner.get(key).await
        }

        async fn put(&self, key: &str, expected: Option<u64>, value: Value) -> Result<ConfigEntry> {
            let stored = self.inner.put(key, expected, value).await?;
            if self.fail.swap(false, Ordering::SeqCst) {
                return Err(Error::Backend("injected loss of write response".into()));
            }
            Ok(stored)
        }

        async fn config_version(&self) -> Result<u64> {
            self.inner.config_version().await
        }
    }

    #[tokio::test]
    async fn retry_of_oom_pause_respects_a_later_resume() {
        let config = Arc::new(LostConfigWriteResponse::default());
        let key = sync_table_config_key("t");
        config
            .put(&key, None, serde_json::json!({"paused": false}))
            .await
            .unwrap();
        let control = ControlStore::new(config.clone());
        let mut pending = PendingOomPause::default();
        config.fail.store(true, Ordering::SeqCst);
        assert!(matches!(
            control
                .pause_after_oom("t", &mut pending, OomRecovery::default(), 0)
                .await,
            Err(Error::Backend(_))
        ));
        let paused = config.get(&key).await.unwrap().unwrap();
        assert_eq!(paused.value["paused"], true);
        let resumed = config
            .put(
                &key,
                Some(paused.version),
                serde_json::json!({"paused": false}),
            )
            .await
            .unwrap();
        control
            .pause_after_oom("t", &mut pending, OomRecovery::default(), 0)
            .await
            .unwrap();
        assert_eq!(
            config.get(&key).await.unwrap().unwrap().version,
            resumed.version
        );
        assert_eq!(
            control.poll("t", Duration::ZERO).await.unwrap().paused,
            Some(false)
        );
    }

    #[tokio::test]
    async fn cooldown_doubles_and_stops_at_the_cap_until_success() {
        let config = Arc::new(Local::default());
        let key = sync_table_config_key("t");
        config
            .put(&key, None, serde_json::json!({"paused": false}))
            .await
            .unwrap();
        let policy = OomRecovery::default();
        let owner = ControlStore::new(config.clone());
        for (i, delay) in [600_000, 1_200_000, 2_400_000].into_iter().enumerate() {
            let state = owner
                .pause_after_oom("t", &mut PendingOomPause::default(), policy, 100)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(state.count, i as u64 + 1);
            assert_eq!(state.resume_at_ms, Some(100 + delay));
            assert!(!owner.resume_after_oom("t", 99 + delay).await.unwrap());
            assert!(owner.resume_after_oom("t", 100 + delay).await.unwrap());
        }
        let capped = owner
            .pause_after_oom("t", &mut PendingOomPause::default(), policy, 100)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            capped,
            OomPauseState {
                count: 4,
                resume_at_ms: None
            }
        );
        assert!(!owner.resume_after_oom("t", u64::MAX).await.unwrap());
        let mut entry = config.get(&key).await.unwrap().unwrap();
        entry.value["paused"] = Value::Bool(false);
        config
            .put(&key, Some(entry.version), entry.value)
            .await
            .unwrap();
        owner.reset_oom_count("t").await.unwrap();
        let state = owner
            .pause_after_oom("t", &mut PendingOomPause::default(), policy, 100)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(state.count, 1);
        let mut entry = config.get(&key).await.unwrap().unwrap();
        entry.value[OOM_PAUSE_FIELD]["resume_at_ms"] = Value::Null;
        config
            .put(&key, Some(entry.version), entry.value)
            .await
            .unwrap();
        assert!(!owner.resume_after_oom("t", u64::MAX).await.unwrap());
        assert_eq!(
            owner.poll("t", Duration::ZERO).await.unwrap().paused,
            Some(true)
        );
    }

    #[tokio::test]
    async fn update_is_optimistic_and_skips_noops() {
        let store = ControlStore::new(Arc::new(Local::default()));
        let (_, c) = store
            .update("t", |c| {
                c.meta_version = Some(3);
                Ok(())
            })
            .await
            .unwrap();
        assert_eq!(c.meta_version, Some(3));
        let v1 = store.config.config_version().await.unwrap();
        store.update("t", |_| Ok(())).await.unwrap();
        assert_eq!(store.config.config_version().await.unwrap(), v1);

        // Concurrent writers all land.
        let mut tasks = Vec::new();
        for i in 0..20u32 {
            let s = store.clone();
            tasks.push(tokio::spawn(async move {
                s.update("t", |c| {
                    c.epochs.insert(
                        i,
                        EpochStart {
                            source: "A".into(),
                            start_serial: u64::from(i),
                            op: None,
                        },
                    );
                    Ok(())
                })
                .await
                .unwrap();
            }));
        }
        for t in tasks {
            t.await.unwrap();
        }
        assert_eq!(store.load("t").await.unwrap().epochs.len(), 20);
    }

    #[tokio::test]
    async fn polls_share_a_version_and_refresh_after_remote_changes() {
        let config = Arc::new(Local::default());
        let reader = ControlStore::new(config.clone());
        let writer = ControlStore::new(config);
        let tick = Duration::from_secs(30);
        assert_eq!(
            reader.poll("t", tick).await.unwrap().control.meta_version,
            None
        );
        writer
            .update("t", |c| {
                c.meta_version = Some(42);
                Ok(())
            })
            .await
            .unwrap();
        assert_eq!(
            reader.poll("t", tick).await.unwrap().control.meta_version,
            None
        );
        assert_eq!(reader.load("t").await.unwrap().meta_version, Some(42));
        assert_eq!(
            reader
                .poll("t", Duration::ZERO)
                .await
                .unwrap()
                .control
                .meta_version,
            Some(42)
        );
    }

    #[test]
    fn coverage_never_moves_back_within_an_epoch() {
        let mut c = TableControl::default();
        c.cover(Coverage {
            epoch: 0,
            poll_ms: 10,
        });
        c.cover(Coverage {
            epoch: 0,
            poll_ms: 5,
        });
        assert_eq!(c.coverage.unwrap().poll_ms, 10);
        c.cover(Coverage {
            epoch: 1,
            poll_ms: 5,
        });
        assert_eq!(
            c.coverage,
            Some(Coverage {
                epoch: 1,
                poll_ms: 5
            })
        );
    }

    #[test]
    fn finished_ops_are_pruned_and_stale_claims_rerun() {
        let mut c = TableControl::default();
        for i in 0..40 {
            c.ops.push(ControlOp {
                id: format!("{i}"),
                request: OpRequest::AddHoles {
                    serials: vec![],
                    epoch: None,
                    from_time: None,
                },
                state: OpState::Done,
                by: None,
                claimed_ms: None,
                result: None,
                error: None,
            });
        }
        c.ops.push(ControlOp {
            id: "run".into(),
            request: OpRequest::Rewind {
                start: 1,
                epoch: None,
                from_time: None,
            },
            state: OpState::Running,
            by: Some("w".into()),
            claimed_ms: Some(100),
            result: None,
            error: None,
        });
        c.prune();
        assert_eq!(c.ops.len(), KEEP_FINISHED_OPS + 1);
        assert!(c.next_runnable(50).is_none());
        assert_eq!(c.next_runnable(101).unwrap().id, "run");
    }

    #[test]
    fn a_freshly_claimed_running_op_is_not_runnable() {
        let op = |state, claimed_ms| ControlOp {
            id: "x".into(),
            request: OpRequest::Rewind {
                start: 1,
                epoch: None,
                from_time: None,
            },
            state,
            by: None,
            claimed_ms,
            result: None,
            error: None,
        };
        assert!(op(OpState::Pending, None).is_runnable(100));
        assert!(!op(OpState::Running, Some(150)).is_runnable(100));
        assert!(op(OpState::Running, Some(50)).is_runnable(100));
        assert!(!op(OpState::Done, None).is_runnable(100));
    }

    #[tokio::test(start_paused = true)]
    async fn control_poll_single_flight_does_not_block_invalidation_or_reorder_updates() {
        use std::sync::atomic::AtomicUsize;

        struct GatedConfig {
            inner: Local,
            version_calls: AtomicUsize,
            entered: tokio::sync::Notify,
            release: tokio::sync::Notify,
            gate_open: AtomicBool,
        }

        #[async_trait::async_trait]
        impl ConfigStore for GatedConfig {
            async fn get(&self, key: &str) -> Result<Option<ConfigEntry>> {
                self.inner.get(key).await
            }
            async fn put(
                &self,
                key: &str,
                expected: Option<u64>,
                value: Value,
            ) -> Result<ConfigEntry> {
                self.inner.put(key, expected, value).await
            }
            async fn config_version(&self) -> Result<u64> {
                self.version_calls.fetch_add(1, Ordering::SeqCst);
                let v = self.inner.config_version().await?;
                if !self.gate_open.load(Ordering::SeqCst) {
                    self.entered.notify_waiters();
                    self.release.notified().await;
                }
                Ok(v)
            }
        }

        let cfg = Arc::new(GatedConfig {
            inner: Local::default(),
            version_calls: AtomicUsize::new(0),
            entered: tokio::sync::Notify::new(),
            release: tokio::sync::Notify::new(),
            gate_open: AtomicBool::new(false),
        });
        cfg.put(
            &sync_table_config_key("t0"),
            None,
            serde_json::json!({"paused": false}),
        )
        .await
        .unwrap();

        let store = ControlStore::new(cfg.clone());
        let entered = cfg.entered.notified();
        let mut tasks = Vec::new();
        for i in 0..50usize {
            let s = store.clone();
            tasks.push(tokio::spawn(async move {
                s.poll(&format!("t{i}"), Duration::from_secs(30)).await
            }));
        }
        entered.await;

        // While `config_version().await` is blocked, epoch and pause updates must complete
        // immediately without blocking on `PollCache` (would deadlock under the old async mutex).
        tokio::time::timeout(Duration::from_secs(1), async {
            store
                .update("t0", |c| {
                    c.epochs.insert(
                        1,
                        EpochStart {
                            source: "MFGB".into(),
                            start_serial: 42,
                            op: Some("sw1".into()),
                        },
                    );
                    Ok(())
                })
                .await
                .unwrap();
            store
                .pause_after_oom(
                    "t0",
                    &mut PendingOomPause::default(),
                    OomRecovery::default(),
                    10,
                )
                .await
                .unwrap();
        })
        .await
        .expect("update/pause must not block on in-flight config_version()");

        // Release the blocked `config_version()` probe.
        cfg.gate_open.store(true, Ordering::SeqCst);
        cfg.release.notify_waiters();
        for t in tasks {
            t.await.unwrap().unwrap();
        }

        assert_eq!(
            cfg.version_calls.load(Ordering::SeqCst),
            1,
            "50 concurrent pollers must coalesce onto a single config_version() call"
        );
        let polled = store.poll("t0", Duration::from_secs(30)).await.unwrap();
        assert_eq!(polled.paused, Some(true));
        assert_eq!(
            polled.control.epochs.get(&1).map(|e| e.start_serial),
            Some(42)
        );
    }
}
