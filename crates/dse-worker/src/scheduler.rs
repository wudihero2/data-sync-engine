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

use chrono::{DateTime, Duration as ChronoDuration, Utc};
use dse_core::schedule::{MisfirePolicy, next_fire};
use dse_core::traits::{TriggerDedup, WorkQueue};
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
}

type ScheduleSnapshot = (
    u64,
    Arc<Vec<dse_server::Versioned<dse_server::ScheduleConfig>>>,
);

#[derive(Clone, Copy, Serialize, Deserialize)]
struct ScheduleProgress {
    schedule_version: u64,
    through: DateTime<Utc>,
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
        }
    }

    pub fn config(&self) -> &SchedulerConfig {
        &self.cfg
    }

    /// Explicitly seed the evaluation cursor for a schedule (useful for deterministic tests
    /// simulating restarts, clock jumps, and DST transitions).
    pub async fn seed_cursor(&self, schedule_name: &str, cursor: DateTime<Utc>) {
        self.cursors.lock().await.insert(
            schedule_name.to_string(),
            ScheduleProgress {
                schedule_version: 0,
                through: cursor,
            },
        );
    }

    async fn save_progress(
        &self,
        schedule: &str,
        progress: ScheduleProgress,
    ) -> Result<ScheduleProgress> {
        let key = format!("{}{schedule}", dse_core::traits::PROGRESS_KEY_PREFIX);
        let store = self.config_repo.raw_store();
        let value = serde_json::to_value(progress).map_err(|e| Error::Backend(e.to_string()))?;
        for _ in 0..8 {
            let previous = store.get(&key).await?;
            if let Some(ref row) = previous {
                let saved = decode_progress(row.value.clone())?;
                if (saved.schedule_version, saved.through)
                    >= (progress.schedule_version, progress.through)
                {
                    return Ok(saved);
                }
            }
            match store
                .put(&key, previous.map(|row| row.version), value.clone())
                .await
            {
                Ok(_) => return Ok(progress),
                Err(Error::Conflict) => continue,
                Err(err) => return Err(err),
            }
        }
        Err(Error::Conflict)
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
        let key = format!("{}{schedule}", dse_core::traits::PROGRESS_KEY_PREFIX);
        let saved = self
            .config_repo
            .raw_store()
            .get(&key)
            .await?
            .map(|row| decode_progress(row.value))
            .transpose()?;
        match saved {
            Some(progress) if progress.schedule_version >= version => Ok(progress),
            // A configuration revision starts a new evaluation window. This also excludes
            // the paused interval when the scheduler was down during pause and resume.
            Some(_) => {
                self.save_progress(
                    schedule,
                    ScheduleProgress {
                        schedule_version: version,
                        through: now,
                    },
                )
                .await
            }
            None => {
                self.save_progress(
                    schedule,
                    ScheduleProgress {
                        schedule_version: version,
                        through: now - init_step,
                    },
                )
                .await
            }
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

        for entry in schedules.iter() {
            let sch = &entry.item;

            let progress = self
                .cursor(&sch.name, entry.version, now, init_step)
                .await?;
            if progress.schedule_version != entry.version {
                continue;
            }
            let prev_cursor = progress.through;

            if sch.paused {
                report.skipped_paused += 1;
                self.cursors.lock().await.insert(sch.name.clone(), progress);
                continue;
            }

            // Backward clock jump protection: never rewind cursor or re-evaluate already-passed window
            if now <= prev_cursor {
                continue;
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
                self.cursors.lock().await.insert(sch.name.clone(), advanced);
                continue;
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

            for fire_at in selected {
                let spec = sch.build_job_spec(&target_table, Some(fire_at))?;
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
            }
            // Persist only through the last due fire, not `now`: every worker that handled the
            // same fires writes the same value, so after the first write the others see an
            // equal cursor and skip theirs (one write per fire cluster-wide, not per worker).
            let durable = ScheduleProgress {
                through: last_due,
                ..progress
            };
            let saved = self.save_progress(&sch.name, durable).await?;
            let cursor = if saved.schedule_version == advanced.schedule_version
                && saved.through < advanced.through
            {
                advanced
            } else {
                saved
            };
            self.cursors.lock().await.insert(sch.name.clone(), cursor);
        }

        Ok(report)
    }
}

fn decode_progress(value: serde_json::Value) -> Result<ScheduleProgress> {
    serde_json::from_value(value)
        .map_err(|e| Error::Backend(format!("invalid schedule progress: {e}")))
}

fn parse_misfire_policy(raw: &str, default_policy: MisfirePolicy) -> MisfirePolicy {
    match raw.trim().to_ascii_lowercase().as_str() {
        "skip" => MisfirePolicy::Skip,
        "run_once" | "catch_up_once" => MisfirePolicy::RunOnce,
        _ => default_policy,
    }
}
