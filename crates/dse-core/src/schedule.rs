//! Pure scheduling decisions. Persist scheduled UTC instants for trigger dedup.
use crate::{Error, Result};
use chrono::{DateTime, Utc};
use chrono_tz::Tz;
use croner::Cron;

pub fn next_fire(expression: &str, timezone: &str, after: DateTime<Utc>) -> Result<DateTime<Utc>> {
    let cron: Cron = expression
        .parse()
        .map_err(|e| Error::InvalidInput(format!("{e}")))?;
    let tz: Tz = timezone
        .parse()
        .map_err(|e| Error::InvalidInput(format!("{e}")))?;
    let mut cursor = after.with_timezone(&tz);
    loop {
        let next = cron
            .find_next_occurrence(&cursor, false)
            .map_err(|e| Error::InvalidInput(format!("{e}")))?;
        if next <= cursor {
            return Err(Error::InvalidInput("cron did not advance".into()));
        }
        if cron
            .is_time_matching(&next)
            .map_err(|e| Error::InvalidInput(format!("{e}")))?
        {
            return Ok(next.with_timezone(&Utc));
        }
        cursor = next;
    }
}
#[derive(Debug, Clone, Copy)]
pub enum MisfirePolicy {
    RunOnce,
    Skip,
}
impl MisfirePolicy {
    /// A late trigger is coalesced into one run; the caller advances its next
    /// scheduled time past `now`, rather than replaying each missed occurrence.
    pub fn should_run(self, due: DateTime<Utc>, now: DateTime<Utc>) -> bool {
        due == now || (due < now && matches!(self, Self::RunOnce))
    }
}
#[derive(Debug, Clone, Copy)]
pub enum OverlapPolicy {
    Skip,
    Queue,
    CancelOld,
}
#[derive(Debug, PartialEq, Eq)]
pub enum Action {
    Start,
    Skip,
    Queue,
    CancelOldThenStart,
}
impl OverlapPolicy {
    pub fn action(self, running: bool) -> Action {
        if !running {
            return Action::Start;
        }
        match self {
            Self::Skip => Action::Skip,
            Self::Queue => Action::Queue,
            Self::CancelOld => Action::CancelOldThenStart,
        }
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    fn utc(s: &str) -> DateTime<Utc> {
        s.parse().unwrap()
    }
    #[test]
    fn spring_gap() {
        assert_eq!(
            next_fire(
                "30 2 * * *",
                "America/Los_Angeles",
                utc("2026-03-08T08:00:00Z")
            )
            .unwrap(),
            utc("2026-03-09T09:30:00Z")
        );
    }
    #[test]
    fn fall_repeat() {
        let first = next_fire(
            "30 1 * * *",
            "America/Los_Angeles",
            utc("2026-11-01T07:00:00Z"),
        )
        .unwrap();
        assert_eq!(first, utc("2026-11-01T08:30:00Z"));
        let second = next_fire("30 1 * * *", "America/Los_Angeles", first).unwrap();
        assert!(second > first);
        assert_eq!(second, utc("2026-11-02T09:30:00Z"));
    }
    #[test]
    fn policies_and_invalid_inputs() {
        let now = utc("2026-01-01T00:00:00Z");
        let due = now - chrono::Duration::seconds(1);
        assert!(MisfirePolicy::RunOnce.should_run(due, now));
        assert!(!MisfirePolicy::Skip.should_run(due, now));
        assert!(MisfirePolicy::Skip.should_run(now, now));
        assert!(!MisfirePolicy::RunOnce.should_run(now, due));
        assert_eq!(OverlapPolicy::Skip.action(true), Action::Skip);
        assert_eq!(OverlapPolicy::Queue.action(true), Action::Queue);
        assert_eq!(
            OverlapPolicy::CancelOld.action(true),
            Action::CancelOldThenStart
        );
        assert_eq!(OverlapPolicy::Skip.action(false), Action::Start);
        assert!(next_fire("invalid", "UTC", now).is_err());
        assert!(next_fire("* * * * *", "invalid", now).is_err());
    }
}
