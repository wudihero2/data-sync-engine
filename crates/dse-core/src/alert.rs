//! Structured alert kinds the engine and pipeline raise through [`crate::traits::Notifier`].
//!
//! Each kind has one fixed `DSE-0xx` code (the catalogue in `dse-ops` and `docs/runbook.md`
//! section 3). Receivers route on the kind, never on the subject text: the subject is free text
//! for people.

/// What an engine or pipeline alert is about.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum EngineAlert {
    /// `DSE-001`: rows are missing on the target and were not repaired (a time-mode reconcile
    /// found more missing rows than its repair limit, so the table needs DataInit).
    DataMismatch,
    /// `DSE-002`: a CDC serial hole stayed open past `hole_suspect_after`.
    SuspectHole,
    /// `DSE-003`: the stream's coverage point fell behind by more than the lag threshold.
    LagOverThreshold,
    /// `DSE-004`: the write gate could not drain for an exclusive operation.
    WriteGateDrainTimeout,
    /// `DSE-005`: Doris write overload: OOM pause at the AIMD floor, or `-235` too many
    /// versions (the stream backs off).
    DorisOverload,
    /// `DSE-006`: a stream lost its table lease (fenced or renewal failed).
    LeaseLost,
    /// `DSE-007`: a DataInit step failed.
    DataInitFailure,
    /// `DSE-008`: a SwitchSource finished (or its hole closed).
    SwitchSourceDone,
    /// `DSE-012`: a CDC step failed (the stream retries it with backoff).
    StepFailed,
    /// `DSE-013`: time capture found queue rows deleted inside the settle window.
    TimeCaptureRowsDeleted,
    /// `DSE-014`: the database clock is far below the time-capture high watermark.
    TimeCaptureClockStep,
    /// `DSE-015`: two changes of one key share a `__seq`.
    TimeCaptureSeqTie,
    /// `DSE-016`: an approved identity change voided the checkpoint; the stream is paused
    /// until the table is re-initialized.
    ReinitRequired,
    /// `DSE-017`: key reconcile of a `batch_incr` table found too many raw keys Oracle no
    /// longer has (or a wrong-source signal) and stopped without deleting.
    KeyReconcileMassDelete,
}

impl EngineAlert {
    /// Every kind, in code order.
    pub const ALL: [EngineAlert; 14] = [
        Self::DataMismatch,
        Self::SuspectHole,
        Self::LagOverThreshold,
        Self::WriteGateDrainTimeout,
        Self::DorisOverload,
        Self::LeaseLost,
        Self::DataInitFailure,
        Self::SwitchSourceDone,
        Self::StepFailed,
        Self::TimeCaptureRowsDeleted,
        Self::TimeCaptureClockStep,
        Self::TimeCaptureSeqTie,
        Self::ReinitRequired,
        Self::KeyReconcileMassDelete,
    ];

    /// The stable `DSE-0xx` code (`dse_ops::AlertKind::code`).
    pub const fn code(self) -> &'static str {
        match self {
            Self::DataMismatch => "DSE-001",
            Self::SuspectHole => "DSE-002",
            Self::LagOverThreshold => "DSE-003",
            Self::WriteGateDrainTimeout => "DSE-004",
            Self::DorisOverload => "DSE-005",
            Self::LeaseLost => "DSE-006",
            Self::DataInitFailure => "DSE-007",
            Self::SwitchSourceDone => "DSE-008",
            Self::StepFailed => "DSE-012",
            Self::TimeCaptureRowsDeleted => "DSE-013",
            Self::TimeCaptureClockStep => "DSE-014",
            Self::TimeCaptureSeqTie => "DSE-015",
            Self::ReinitRequired => crate::identity::REINIT_ALERT_CODE,
            Self::KeyReconcileMassDelete => "DSE-017",
        }
    }

    /// The kind of a subject that starts with exactly `[DSE-0xx] ` (legacy text alerts).
    /// Anything else, including a code elsewhere in the subject, is `None`.
    pub fn from_subject_prefix(subject: &str) -> Option<Self> {
        let code = subject_code_prefix(subject)?;
        Self::ALL.into_iter().find(|k| k.code() == code)
    }
}

/// The code of a subject that starts with exactly `[DSE-nnn] ` (or is just `[DSE-nnn]`), for
/// any code, engine or not. Anything else is `None`.
pub fn subject_code_prefix(subject: &str) -> Option<&str> {
    let rest = subject.strip_prefix('[')?;
    let (code, tail) = rest.split_once(']')?;
    if !tail.starts_with(' ') && !tail.is_empty() {
        return None;
    }
    let digits = code.strip_prefix("DSE-")?;
    (digits.len() == 3 && digits.bytes().all(|b| b.is_ascii_digit())).then_some(code)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn codes_are_unique_and_prefix_parsing_is_strict() {
        let mut codes: Vec<_> = EngineAlert::ALL.iter().map(|k| k.code()).collect();
        codes.sort_unstable();
        codes.dedup();
        assert_eq!(codes.len(), EngineAlert::ALL.len());
        for k in EngineAlert::ALL {
            let s = format!("[{}] something on t", k.code());
            assert_eq!(EngineAlert::from_subject_prefix(&s), Some(k));
        }
        for s in [
            "time capture DSE-014 stepped",
            " [DSE-014] x",
            "[dse-014] x",
            "[DSE-014]x",
            "[DSE-099] x",
            "CDC error: t",
        ] {
            assert_eq!(EngineAlert::from_subject_prefix(s), None, "{s}");
        }
        assert_eq!(subject_code_prefix("[DSE-009] purge done"), Some("DSE-009"));
        assert_eq!(
            EngineAlert::from_subject_prefix("[DSE-009] purge done"),
            None
        );
        for s in ["[DSE-9] x", "[DSE-0099] x", "[DSE-01a] x", "[XYZ-001] x"] {
            assert_eq!(subject_code_prefix(s), None, "{s}");
        }
    }
}
