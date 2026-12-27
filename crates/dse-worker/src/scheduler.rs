//! Leaderless multi-worker cron scheduler backed by `dse-core::schedule` (cron + IANA timezone)
//! and `dse-core::traits::TriggerDedup`.
//!
//! Each worker can enqueue a fire by its deterministic [`dse_jobs::scheduled_job_id`].
//! The queue rejects duplicate IDs. Record the dedup claim only after enqueue, then advance
//! the durable evaluation cursor. An interrupted enqueue can be retried with the same ID.
//!
//! The durable cursor (`schedule-progress:{name}`) is written only when a tick had due fires,
//! and then only up to the last of them; ticks with nothing due advance the cursor in memory
//! only. Progress keys do not bump the global config version (see
//! [`dse_core::traits::PROGRESS_KEY_PREFIX`]), so a write per fire never makes a worker reload
//! its config caches; they stay normal CAS entries at the same key as before, so stored
//! progress needs no migration. A write per tick per schedule is still avoided (store load).
//!
//! Losing the in-memory part on a restart is safe. The window between the durable cursor and
//! the lost in-memory cursor held no due fire (a due fire would have been persisted), so
//! re-evaluating it finds nothing new. A fire that is found again (an enqueue that was
//! interrupted before the cursor write) is enqueued under the same deterministic
//! [`dse_jobs::scheduled_job_id`], which the queue rejects as a duplicate, and its
//! `TriggerDedup` claim succeeds only once.
//!
//! `overlap_policy` (what to do when a fire comes while the previous run of the same schedule
//! is still pending or running) is decided from shared state, not process memory: the progress
//! key also records `last_fire` (the newest fire that was enqueued) and `queued` (at most one
//! deferred fire). Whether the previous run is still active is one keyed
//! [`WorkQueue::item_state`] lookup of its deterministic job id. Concurrent workers may decide
//! the same fire differently only if the previous run finished in between; the progress merge
//! keeps the newest `last_fire`, so the cluster still agrees on one active run.
//! - `skip` (default): the fire is dropped.
//! - `queue`: the fire is recorded as `queued` (a newer fire replaces it, so nothing piles up)
//!   and enqueued once the previous run is done; workers recheck every [`QUEUE_RECHECK`].
//! - `cancel_old`: a previous run that is still pending is cancelled
//!   ([`WorkQueue::cancel_pending`]) and the fire starts. A previous run that is already
//!   running has no safe cancel point, so the fire is queued instead (logged and counted as
//!   `dse_schedule_overlap_total{outcome="cancel_downgraded"}`).

use crate::metrics::{OverlapOutcome, record_schedule_overlap};
use chrono::{DateTime, Duration as ChronoDuration, Utc};
use dse_core::schedule::{Action, MisfirePolicy, OverlapPolicy, next_fire};
use dse_core::traits::{
    RuntimeInspector, TriggerDedup, WorkItemState, WorkQueue, is_unsupported_operation,
};
use dse_core::{Error, Result};
use dse_jobs::scheduled_job_id;
use dse_server::ConfigRepo;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::Mutex;
use tracing::{info, warn};

const MAX_FIRES_PER_EVAL: usize = 10_000;
/// How often a worker checks whether a `queued` fire can start (one progress read and one
/// keyed queue lookup per queued schedule).
pub const QUEUE_RECHECK: Duration = Duration::from_secs(5);
// Keep a full hour between the widest scheduler scan and the leader's durable
// retirement fence, including retries and normal inter-node clock skew.
const MAX_LOOKBACK: Duration =
    dse_coord_k8s::takeover::QUEUE_RETENTION.saturating_sub(Duration::from_secs(3600));

/// Configuration for [`LeaderlessScheduler`].
#[derive(Debug, Clone)]
pub struct SchedulerConfig {
    /// Evaluation tick cadence (default 1s).
    pub tick_interval: Duration,
    /// Fires within `[now - misfire_grace, now]` are treated as on-time; older fires are
    /// governed by the schedule's `misfire_policy` (`run_once` or `skip`).
    pub misfire_grace: Duration,
    /// Maximum historical window scanned on cold start or huge forward clock jumps.
    pub lookback_window: Duration,
    /// Fallback misfire policy when a schedule does not specify one.
    pub default_misfire_policy: MisfirePolicy,
}

impl Default for SchedulerConfig {
    fn default() -> Self {
        Self {
            tick_interval: Duration::from_secs(1),
            misfire_grace: Duration::from_secs(5),
            lookback_window: Duration::from_secs(3600),
            default_misfire_policy: MisfirePolicy::RunOnce,
        }
    }
}

/// Summary of one [`LeaderlessScheduler::evaluate_at`] pass.
#[derive(Debug, Default, Clone)]
pub struct SchedulerTickReport {
    pub evaluated_schedules: usize,
    pub claimed_fires: Vec<(String, DateTime<Utc>, u64)>,
    pub skipped_paused: usize,
    pub skipped_misfires: usize,
    /// Fires this worker did not start because the previous run was still active, by outcome.
    pub overlaps: Vec<(String, DateTime<Utc>, OverlapOutcome)>,
    /// Schedules whose evaluation failed during this tick (isolated so other schedules still run).
    pub failed_schedules: Vec<(String, String)>,
}

type ScheduleSnapshot = (
    u64,
    Arc<Vec<dse_server::Versioned<dse_server::ScheduleConfig>>>,
);

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
struct ScheduleProgress {
    schedule_version: u64,
    through: DateTime<Utc>,
    /// Newest fire that was enqueued (its job id is `scheduled_job_id(name, last_fire)`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    last_fire: Option<DateTime<Utc>>,
    /// At most one fire deferred by `overlap_policy` until the `last_fire` run is done.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    queued: Option<DateTime<Utc>>,
}

impl ScheduleProgress {
    /// Fire whose run the next fire may overlap: `last_fire`, or `through` when `last_fire`
    /// is missing. Old and new workers both persist `through` as the last due fire, so this
    /// still finds the previous run after an older worker rewrote the progress without the
    /// `overlap_policy` fields (rolling upgrade). A `through` that is not a fire has no job
    /// and reads as idle.
    fn previous_fire(&self) -> Option<DateTime<Utc>> {
        self.last_fire.or(Some(self.through))
    }

    fn new(schedule_version: u64, through: DateTime<Utc>) -> Self {
        Self {
            schedule_version,
            through,
            last_fire: None,
            queued: None,
        }
    }

    /// Commutative, monotonic merge of two workers' views. A newer schedule version starts a
    /// new window (its `through` and `queued` win), but the newest enqueued fire always
    /// survives, because that run may still be active. A queued fire at or before `last_fire`
    /// has been superseded.
    fn merge(self, other: Self) -> Self {
        let (mut out, other) = match self.schedule_version.cmp(&other.schedule_version) {
            std::cmp::Ordering::Less => (other, self),
            std::cmp::Ordering::Greater => (self, other),
            std::cmp::Ordering::Equal => {
                let mut out = self;
                out.through = self.through.max(other.through);
                out.queued = self.queued.max(other.queued);
                (out, other)
            }
        };
        out.last_fire = out.last_fire.max(other.last_fire);
        if out.queued.is_some() && out.queued <= out.last_fire {
            out.queued = None;
        }
        out
    }
}

fn progress_key(schedule: &str) -> String {
    format!("{}{schedule}", dse_core::traits::PROGRESS_KEY_PREFIX)
}

/// Leaderless scheduler running inside every worker pod.
#[derive(Clone)]
pub struct LeaderlessScheduler {
    config_repo: ConfigRepo,
    trigger_dedup: Arc<dyn TriggerDedup>,
    work_queue: Arc<dyn WorkQueue>,
    cfg: SchedulerConfig,
    schedules: Arc<Mutex<Option<ScheduleSnapshot>>>,
    cursors: Arc<Mutex<HashMap<String, ScheduleProgress>>>,
    queue_checks: Arc<Mutex<HashMap<String, DateTime<Utc>>>>,
    /// Used only when the work queue cannot answer [`WorkQueue::item_state`] (an older
    /// Kubernetes/S3 leader during a rolling upgrade): the pre-`overlap_policy` lease check.
    inspector: Option<Arc<dyn RuntimeInspector>>,
}

/// What the scheduler knows about the previous run of a schedule.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PreviousRun {
    /// None, or finished (done or failed).
    Idle,
    /// Pending or leased.
    Active,
    /// The queue cannot report item state (older leader). `leased` comes from the active
    /// work listing that older leaders do serve.
    Unknown { leased: bool },
}

impl LeaderlessScheduler {
    pub fn new(
        config_repo: ConfigRepo,
        trigger_dedup: Arc<dyn TriggerDedup>,
        work_queue: Arc<dyn WorkQueue>,
        cfg: SchedulerConfig,
    ) -> Self {
        Self {
            config_repo,
            trigger_dedup,
            work_queue,
            cfg,
            schedules: Arc::default(),
            cursors: Arc::new(Mutex::new(HashMap::new())),
            queue_checks: Arc::default(),
            inspector: None,
        }
    }

    /// Runtime inspector for the rolling-upgrade fallback (see [`PreviousRun::Unknown`]).
    /// Without one, a fire whose state cannot be probed is enqueued, as before `overlap_policy`.
    pub fn with_inspector(mut self, inspector: Arc<dyn RuntimeInspector>) -> Self {
        self.inspector = Some(inspector);
        self
    }

    pub fn config(&self) -> &SchedulerConfig {
        &self.cfg
    }

    /// Explicitly seed the evaluation cursor for a schedule (useful for deterministic tests
    /// simulating restarts, clock jumps, and DST transitions).
    pub async fn seed_cursor(&self, schedule_name: &str, cursor: DateTime<Utc>) {
        self.cursors
            .lock()
            .await
            .insert(schedule_name.to_string(), ScheduleProgress::new(0, cursor));
    }

    /// Merge `progress` into the stored progress. Returns the merged value and whether this
    /// call wrote it (`false` when the store already held everything in `progress`).
    async fn save_progress(
        &self,
        schedule: &str,
        progress: ScheduleProgress,
    ) -> Result<(ScheduleProgress, bool)> {
        let key = progress_key(schedule);
        let store = self.config_repo.raw_store();
        for _ in 0..8 {
            let previous = store.get(&key).await?;
            let (merged, expected) = match previous {
                Some(row) => {
                    let saved = decode_progress(row.value)?;
                    let merged = saved.merge(progress);
                    if merged == saved {
                        return Ok((saved, false));
                    }
                    (merged, Some(row.version))
                }
                None => (progress, None),
            };
            let value = serde_json::to_value(merged).map_err(|e| Error::Backend(e.to_string()))?;
            match store.put(&key, expected, value).await {
                Ok(_) => return Ok((merged, true)),
                Err(Error::Conflict) => continue,
                Err(err) => return Err(err),
            }
        }
        Err(Error::Conflict)
    }

    async fn load_progress(&self, schedule: &str) -> Result<Option<ScheduleProgress>> {
        self.config_repo
            .raw_store()
            .get(&progress_key(schedule))
            .await?
            .map(|row| decode_progress(row.value))
            .transpose()
    }

    /// State of the run enqueued for `fire`: one keyed [`WorkQueue::item_state`] lookup. When
    /// the queue does not implement it (an older leader), falls back to the active work listing
    /// to tell whether that run is leased.
    async fn previous_run(
        &self,
        schedule: &str,
        fire: Option<DateTime<Utc>>,
    ) -> Result<PreviousRun> {
        let Some(fire) = fire else {
            return Ok(PreviousRun::Idle);
        };
        let job_id = scheduled_job_id(schedule, fire);
        match self.work_queue.item_state(job_id).await {
            Ok(Some(WorkItemState::Pending | WorkItemState::Leased)) => Ok(PreviousRun::Active),
            Ok(_) => Ok(PreviousRun::Idle),
            Err(e) if is_unsupported_operation(&e) => {
                let leased = match &self.inspector {
                    Some(inspector) => inspector
                        .list_active_work_items(0)
                        .await?
                        .iter()
                        .any(|w| w.split.id == job_id && w.state == WorkItemState::Leased),
                    None => false,
                };
                Ok(PreviousRun::Unknown { leased })
            }
            Err(e) => Err(e),
        }
    }

    /// Enqueue `fire` under its deterministic job id and claim it (both idempotent).
    async fn start_fire(
        &self,
        sch: &dse_server::ScheduleConfig,
        target_table: &str,
        fire_at: DateTime<Utc>,
        report: &mut SchedulerTickReport,
    ) -> Result<()> {
        let spec = sch.build_job_spec(target_table, Some(fire_at))?;
        let job_id = scheduled_job_id(&sch.name, fire_at);
        let split = spec.into_split(job_id, job_id)?;
        match self.work_queue.enqueue(split).await {
            Ok(()) | Err(Error::Conflict) => {}
            Err(e) => return Err(e),
        }
        if self.trigger_dedup.claim(&sch.name, fire_at).await? {
            info!(
                schedule = %sch.name,
                table = %target_table,
                job_kind = spec.kind_name(),
                job_id,
                fire_at = %fire_at,
                "scheduled job enqueued"
            );
            report
                .claimed_fires
                .push((sch.name.clone(), fire_at, job_id));
        }
        Ok(())
    }

    /// Apply `overlap_policy` to `fires` (ascending; empty = only try the queued fire) against
    /// the shared progress. Returns the new state (its `through` is the caller's) and the
    /// outcomes to count once the state is saved. `None`: the stored progress belongs to a
    /// newer schedule version than this worker's snapshot; retry on the next tick.
    async fn apply_overlap(
        &self,
        sch: &dse_server::ScheduleConfig,
        target_table: &str,
        mut st: ScheduleProgress,
        fires: &[DateTime<Utc>],
        report: &mut SchedulerTickReport,
    ) -> Result<Option<(ScheduleProgress, Vec<(DateTime<Utc>, OverlapOutcome)>)>> {
        let policy = parse_overlap_policy(&sch.overlap_policy);
        let mut decided_through = None;
        if let Some(fresh) = self.load_progress(&sch.name).await? {
            if fresh.schedule_version > st.schedule_version {
                return Ok(None);
            }
            if fresh.schedule_version == st.schedule_version {
                decided_through = Some(fresh.through);
            }
            st = st.merge(fresh);
        }
        let mut outcomes = Vec::new();
        if fires.is_empty() {
            if let Some(q) = st.queued
                && !matches!(
                    self.previous_run(&sch.name, st.previous_fire()).await?,
                    PreviousRun::Active | PreviousRun::Unknown { leased: true }
                )
            {
                self.start_fire(sch, target_table, q, report).await?;
                st.last_fire = Some(q);
                st.queued = None;
            }
            return Ok(Some((st, outcomes)));
        }
        for &fire_at in fires {
            // Another worker already decided this fire (and recorded its outcome).
            if decided_through.is_some_and(|t| fire_at <= t) || st.last_fire >= Some(fire_at) {
                continue;
            }
            let previous = self.previous_run(&sch.name, st.previous_fire()).await?;
            if let PreviousRun::Unknown { leased } = previous {
                // Rolling upgrade: decide as before `overlap_policy` existed.
                warn!(schedule = %sch.name, fire_at = %fire_at, previous_fire = ?st.previous_fire(),
                    previous_leased = leased,
                    "coordination leader cannot report work item state (older release); \
                     overlap_policy falls back to skipping only while the previous run is leased");
                outcomes.push((fire_at, OverlapOutcome::Fallback));
                if leased {
                    continue;
                }
                self.start_fire(sch, target_table, fire_at, report).await?;
                st.last_fire = Some(fire_at);
                if st.queued <= st.last_fire {
                    st.queued = None;
                }
                continue;
            }
            let running = previous == PreviousRun::Active;
            let mut action = policy.action(running);
            // An enqueue that was interrupted before its progress write: the fire already
            // has a job, so it is the newest run whatever the previous one is doing.
            if action != Action::Start
                && self
                    .work_queue
                    .item_state(scheduled_job_id(&sch.name, fire_at))
                    .await?
                    .is_some()
            {
                action = Action::Start;
            }
            if action == Action::CancelOldThenStart {
                let prev = st.previous_fire().expect("running implies a previous fire");
                let prev_job = scheduled_job_id(&sch.name, prev);
                let reason = format!(
                    "cancelled by overlap_policy=cancel_old: schedule {} fired again at {fire_at}",
                    sch.name
                );
                if self.work_queue.cancel_pending(prev_job, &reason).await? {
                    warn!(schedule = %sch.name, cancelled_job_id = prev_job, previous_fire = %prev,
                        fire_at = %fire_at, "overlap_policy=cancel_old cancelled the pending previous run");
                    outcomes.push((fire_at, OverlapOutcome::CancelledPending));
                    action = Action::Start;
                } else if self.previous_run(&sch.name, st.previous_fire()).await?
                    != PreviousRun::Active
                {
                    action = Action::Start;
                } else {
                    warn!(schedule = %sch.name, running_job_id = prev_job, previous_fire = %prev,
                        fire_at = %fire_at,
                        "overlap_policy=cancel_old: previous run is already running and cannot be \
                         cancelled safely; this fire is queued until it finishes");
                    outcomes.push((fire_at, OverlapOutcome::CancelDowngraded));
                    st.queued = st.queued.max(Some(fire_at));
                    continue;
                }
            }
            match action {
                Action::Start => {
                    self.start_fire(sch, target_table, fire_at, report).await?;
                    st.last_fire = Some(fire_at);
                    if st.queued <= st.last_fire {
                        st.queued = None;
                    }
                }
                Action::Skip => {
                    info!(schedule = %sch.name, fire_at = %fire_at, previous_fire = ?st.last_fire,
                        "previous run still active; fire skipped (overlap_policy=skip)");
                    outcomes.push((fire_at, OverlapOutcome::Skipped));
                }
                Action::Queue => {
                    info!(schedule = %sch.name, fire_at = %fire_at, previous_fire = ?st.last_fire,
                        "previous run still active; fire queued (overlap_policy=queue)");
                    outcomes.push((fire_at, OverlapOutcome::Queued));
                    st.queued = st.queued.max(Some(fire_at));
                }
                Action::CancelOldThenStart => unreachable!("resolved above"),
            }
        }
        Ok(Some((st, outcomes)))
    }

    async fn cursor(
        &self,
        schedule: &str,
        version: u64,
        now: DateTime<Utc>,
        init_step: ChronoDuration,
    ) -> Result<ScheduleProgress> {
        if let Some(progress) = self.cursors.lock().await.get(schedule).copied()
            && (progress.schedule_version == version || progress.schedule_version == 0)
        {
            return Ok(ScheduleProgress {
                schedule_version: version,
                ..progress
            });
        }
        let saved = self.load_progress(schedule).await?;
        match saved {
            Some(progress) if progress.schedule_version >= version => Ok(progress),
            // A configuration revision starts a new evaluation window. This also excludes
            // the paused interval when the scheduler was down during pause and resume.
            // `last_fire` carries over (that run may still be active); `queued` does not.
            Some(old) => Ok(self
                .save_progress(
                    schedule,
                    ScheduleProgress {
                        last_fire: old.last_fire,
                        ..ScheduleProgress::new(version, now)
                    },
                )
                .await?
                .0),
            None => Ok(self
                .save_progress(schedule, ScheduleProgress::new(version, now - init_step))
                .await?
                .0),
        }
    }

    /// Evaluate every schedule in `ConfigStore` at wall-clock instant `now`.
    ///
    /// Guarantees:
    /// - Paused schedules are never fired and advance their cursor to `now` so resuming does not
    ///   replay backlog accumulated while paused.
    /// - Backward clock jumps (`now < cursor`) never rewind the cursor or re-fire past instants.
    /// - Forward clock jumps honour `misfire_policy` (`skip` drops missed fires older than
    ///   `misfire_grace`; `run_once` coalesces missed fires into a single catch-up fire).
    /// - Every retry uses the same queue ID, with `TriggerDedup` recording one claimed fire.
    pub async fn evaluate_at(&self, now: DateTime<Utc>) -> Result<SchedulerTickReport> {
        let schedules = {
            let mut snapshot = self.schedules.lock().await;
            let version = self.config_repo.config_version().await?;
            match snapshot.as_ref() {
                Some((old, rows)) if *old == version => Arc::clone(rows),
                _ => {
                    let rows = Arc::new(self.config_repo.list_schedules().await?);
                    *snapshot = Some((version, Arc::clone(&rows)));
                    rows
                }
            }
        };
        let mut report = SchedulerTickReport {
            evaluated_schedules: schedules.len(),
            ..SchedulerTickReport::default()
        };

        let grace = ChronoDuration::from_std(self.cfg.misfire_grace)
            .unwrap_or_else(|_| ChronoDuration::seconds(5));
        let lookback = ChronoDuration::from_std(self.cfg.lookback_window.min(MAX_LOOKBACK))
            .unwrap_or_else(|_| ChronoDuration::hours(1));
        let init_step = ChronoDuration::from_std(self.cfg.tick_interval)
            .unwrap_or_else(|_| ChronoDuration::seconds(1));
        let recheck_step = ChronoDuration::from_std(QUEUE_RECHECK.max(self.cfg.tick_interval))
            .unwrap_or_else(|_| ChronoDuration::seconds(5));

        for entry in schedules.iter() {
            if let Err(e) = self
                .evaluate_schedule(
                    entry,
                    now,
                    grace,
                    lookback,
                    init_step,
                    recheck_step,
                    &mut report,
                )
                .await
            {
                match e {
                    Error::InvalidInput(_) => {
                        warn!(
                            schedule = %entry.item.name,
                            job_kind = %entry.item.job_kind,
                            error = %e,
                            "malformed schedule definition; skipping schedule for this tick"
                        );
                        report
                            .failed_schedules
                            .push((entry.item.name.clone(), e.to_string()));
                    }
                    other => return Err(other),
                }
            }
        }

        Ok(report)
    }

    #[allow(clippy::too_many_arguments)]
    async fn evaluate_schedule(
        &self,
        entry: &dse_server::Versioned<dse_server::ScheduleConfig>,
        now: DateTime<Utc>,
        grace: ChronoDuration,
        lookback: ChronoDuration,
        init_step: ChronoDuration,
        recheck_step: ChronoDuration,
        report: &mut SchedulerTickReport,
    ) -> Result<()> {
        let sch = &entry.item;

        let progress = self
            .cursor(&sch.name, entry.version, now, init_step)
            .await?;
        if progress.schedule_version != entry.version {
            return Ok(());
        }
        let prev_cursor = progress.through;

        if sch.paused {
            report.skipped_paused += 1;
            self.cursors.lock().await.insert(sch.name.clone(), progress);
            return Ok(());
        }

        // Backward clock jump protection: never rewind cursor or re-evaluate already-passed window
        if now <= prev_cursor {
            return Ok(());
        }

        let min_cursor = now - lookback;
        let mut probe = prev_cursor.max(min_cursor);
        let mut due_fires = Vec::new();
        for _ in 0..MAX_FIRES_PER_EVAL {
            match next_fire(&sch.cron, &sch.timezone, probe) {
                Ok(fire_at) if fire_at <= now => {
                    due_fires.push(fire_at);
                    probe = fire_at;
                }
                Ok(_) => break,
                Err(e) => {
                    warn!(
                        schedule = %sch.name,
                        cron = %sch.cron,
                        tz = %sch.timezone,
                        error = %e,
                        "invalid schedule cron/timezone; skipping"
                    );
                    break;
                }
            }
        }

        let advanced = ScheduleProgress {
            through: now,
            ..progress
        };

        if due_fires.is_empty() {
            let recheck = progress.queued.is_some() && {
                let mut checks = self.queue_checks.lock().await;
                let due = checks.get(&sch.name).is_none_or(|at| now >= *at);
                if due {
                    checks.insert(sch.name.clone(), now + recheck_step);
                }
                due
            };
            if !recheck {
                self.cursors.lock().await.insert(sch.name.clone(), advanced);
                return Ok(());
            }
            let target_table = sch.sync_table.clone().unwrap_or_else(|| sch.name.clone());
            let Some((state, _)) = self
                .apply_overlap(sch, &target_table, progress, &[], report)
                .await?
            else {
                return Ok(());
            };
            let (saved, _) = self.save_progress(&sch.name, state).await?;
            self.cursors.lock().await.insert(
                sch.name.clone(),
                ScheduleProgress {
                    through: saved.through.max(now),
                    ..saved
                },
            );
            return Ok(());
        }

        let last_due = due_fires[due_fires.len() - 1];
        let misfire_cutoff = now - grace;
        let mut misfired = Vec::new();
        let mut on_time = Vec::new();
        for fire_at in due_fires {
            if fire_at < misfire_cutoff {
                misfired.push(fire_at);
            } else {
                on_time.push(fire_at);
            }
        }

        let policy = parse_misfire_policy(&sch.misfire_policy, self.cfg.default_misfire_policy);
        let mut selected = Vec::new();
        match policy {
            MisfirePolicy::Skip => {
                if let Some(last) = misfired.last() {
                    // Otherwise invisible: a tick slower than `misfire_grace` (e.g. config
                    // reads from a recovering Doris) silently drops a one-shot schedule.
                    warn!(
                        schedule = %sch.name,
                        skipped = misfired.len(),
                        last_fire_at = %last,
                        evaluated_at = %now,
                        "schedule fire missed the misfire grace; skipped (misfire_policy=skip)"
                    );
                }
                report.skipped_misfires += misfired.len();
                selected.extend(on_time);
            }
            MisfirePolicy::RunOnce => {
                if !on_time.is_empty() {
                    // Coalesce missed fires into the on-time tick
                    report.skipped_misfires += misfired.len();
                    selected.extend(on_time);
                } else if let Some(latest_missed) = misfired.pop() {
                    report.skipped_misfires += misfired.len();
                    selected.push(latest_missed);
                }
            }
        }

        let target_table = sch.sync_table.clone().unwrap_or_else(|| sch.name.clone());
        let Some((state, outcomes)) = self
            .apply_overlap(sch, &target_table, progress, &selected, report)
            .await?
        else {
            return Ok(());
        };
        // Persist only through the last due fire, not `now`: every worker that handled the
        // same fires writes the same value, so after the first write the others see an
        // equal cursor and skip theirs (one write per fire cluster-wide, not per worker).
        let durable = ScheduleProgress {
            through: last_due,
            ..state
        };
        let (saved, wrote) = self.save_progress(&sch.name, durable).await?;
        // Count each decision once per cluster: only the worker whose write recorded it.
        for (fire_at, outcome) in outcomes {
            if wrote {
                record_schedule_overlap(outcome);
            }
            report.overlaps.push((sch.name.clone(), fire_at, outcome));
        }
        let cursor = if saved.schedule_version == advanced.schedule_version {
            ScheduleProgress {
                through: saved.through.max(advanced.through),
                ..saved
            }
        } else {
            saved
        };
        self.cursors.lock().await.insert(sch.name.clone(), cursor);
        Ok(())
    }
}

fn decode_progress(value: serde_json::Value) -> Result<ScheduleProgress> {
    serde_json::from_value(value)
        .map_err(|e| Error::Backend(format!("invalid schedule progress: {e}")))
}

fn parse_overlap_policy(raw: &str) -> OverlapPolicy {
    match raw.trim().to_ascii_lowercase().as_str() {
        "queue" => OverlapPolicy::Queue,
        "cancel_old" => OverlapPolicy::CancelOld,
        // `skip` is the documented default; validation rejects anything else.
        _ => OverlapPolicy::Skip,
    }
}

fn parse_misfire_policy(raw: &str, default_policy: MisfirePolicy) -> MisfirePolicy {
    match raw.trim().to_ascii_lowercase().as_str() {
        "skip" => MisfirePolicy::Skip,
        "run_once" | "catch_up_once" => MisfirePolicy::RunOnce,
        _ => default_policy,
    }
}
