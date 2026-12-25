//! Oracle end-to-end session attributes: `MODULE`, `ACTION` and `CLIENT_IDENTIFIER`.
//!
//! Every DSE Oracle session reports `MODULE = 'dse'`, `ACTION = <job kind>` and
//! `CLIENT_IDENTIFIER = <worker id>` so DBAs find DSE load in `V$SESSION`, ASH and AWR
//! (`docs/deploy.md`, "Finding DSE in AWR/ASH") and the load profile harness can attribute
//! statements (`scripts/oracle-load-profile.sh`).
//!
//! The values are OCI end-to-end attributes (`dpiConn_setModule` and friends), the client-side
//! equivalent of `DBMS_APPLICATION_INFO.SET_MODULE`/`DBMS_SESSION.SET_IDENTIFIER`: they are not
//! SQL, carry no literal, and travel piggybacked on the next call the session makes anyway, so
//! labelling adds no round trip and no statement to `V$SQL`. They are set once per checkout
//! (the start of an operation), never per statement.
//!
//! The job context is a Tokio task-local set by the worker around each job
//! ([`with_session_label`]). Tasks a job spawns inherit it only through [`inherit`].

use std::future::Future;

/// `V$SESSION.MODULE` of every DSE session (`OCI_ATTR_MODULE`, at most 48 bytes).
pub const DSE_MODULE: &str = "dse";
/// `ACTION` outside any job scope (tests, CLI, server bootstrap without a label).
pub const DEFAULT_ACTION: &str = "default";
/// Oracle limits: `ACTION` 32 bytes, `CLIENT_IDENTIFIER` 64 bytes.
pub const MAX_ACTION_BYTES: usize = 32;
pub const MAX_CLIENT_ID_BYTES: usize = 64;

/// What a session reports while it runs work for one job.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SessionLabel {
    action: String,
    client_id: String,
}

impl SessionLabel {
    /// `action` is the job kind (`cdc_stream`, `full`, `dq`, ...), `client_id` the worker id.
    /// Both are truncated to Oracle's attribute limits at a character boundary.
    pub fn new(action: &str, client_id: &str) -> Self {
        Self {
            action: truncate(action, MAX_ACTION_BYTES).to_string(),
            client_id: truncate(client_id, MAX_CLIENT_ID_BYTES).to_string(),
        }
    }

    pub fn action(&self) -> &str {
        &self.action
    }

    pub fn client_id(&self) -> &str {
        &self.client_id
    }

    /// Same worker, another action (for example a probe task inside a job).
    #[must_use]
    pub fn with_action(&self, action: &str) -> Self {
        Self::new(action, &self.client_id)
    }
}

impl Default for SessionLabel {
    fn default() -> Self {
        Self::new(DEFAULT_ACTION, "")
    }
}

fn truncate(s: &str, max: usize) -> &str {
    if s.len() <= max {
        return s;
    }
    let mut end = max;
    while !s.is_char_boundary(end) {
        end -= 1;
    }
    &s[..end]
}

tokio::task_local! {
    static LABEL: SessionLabel;
}

/// Run `fut` with `label` as the session label of every Oracle checkout it makes.
pub async fn with_session_label<F: Future>(label: SessionLabel, fut: F) -> F::Output {
    LABEL.scope(label, fut).await
}

/// The label of the current task, or the default one.
pub fn current_session_label() -> SessionLabel {
    LABEL.try_with(Clone::clone).unwrap_or_default()
}

/// Wrap a future that will be `tokio::spawn`ed so it keeps the caller's label
/// (task-locals do not cross `spawn`).
pub fn inherit<F: Future>(fut: F) -> impl Future<Output = F::Output> {
    let label = current_session_label();
    LABEL.scope(label, fut)
}

/// Client-side setter of the three attributes; implemented for the ODPI-C connection in
/// `config.rs` (the only module that names it) and by counting fakes in tests.
pub trait LabelSink {
    fn set_module(&self, module: &str) -> bool;
    fn set_action(&self, action: &str) -> bool;
    fn set_client_identifier(&self, id: &str) -> bool;
}

/// Apply `label` (and the fixed module). Failures are ignored: labelling is diagnostics
/// and must never fail a data operation. Returns whether every setter succeeded.
pub fn apply_label(sink: &impl LabelSink, label: &SessionLabel) -> bool {
    let m = sink.set_module(DSE_MODULE);
    let a = sink.set_action(label.action());
    let c = sink.set_client_identifier(label.client_id());
    m && a && c
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Mutex;

    #[derive(Default)]
    struct Sink(Mutex<Vec<(String, String)>>);
    impl LabelSink for Sink {
        fn set_module(&self, v: &str) -> bool {
            self.0.lock().unwrap().push(("module".into(), v.into()));
            true
        }
        fn set_action(&self, v: &str) -> bool {
            self.0.lock().unwrap().push(("action".into(), v.into()));
            true
        }
        fn set_client_identifier(&self, v: &str) -> bool {
            self.0.lock().unwrap().push(("client_id".into(), v.into()));
            true
        }
    }

    #[test]
    fn label_truncates_to_oracle_limits_at_char_boundaries() {
        let l = SessionLabel::new(&"a".repeat(40), &"é".repeat(40));
        assert_eq!(l.action().len(), 32);
        assert!(l.client_id().len() <= 64);
        assert!(l.client_id().chars().all(|c| c == 'é'));
        assert_eq!(SessionLabel::default().action(), DEFAULT_ACTION);
        assert_eq!(SessionLabel::default().client_id(), "");
    }

    #[test]
    fn apply_sets_module_action_and_client_id_once() {
        let s = Sink::default();
        assert!(apply_label(&s, &SessionLabel::new("full", "worker-1")));
        let got = s.0.lock().unwrap().clone();
        assert_eq!(
            got,
            vec![
                ("module".to_string(), "dse".to_string()),
                ("action".to_string(), "full".to_string()),
                ("client_id".to_string(), "worker-1".to_string()),
            ]
        );
    }

    #[tokio::test]
    async fn task_local_scope_and_inherit_across_spawn() {
        assert_eq!(current_session_label(), SessionLabel::default());
        let l = SessionLabel::new("data_init", "w7");
        let (inside, spawned_plain, spawned_inherit) = with_session_label(l.clone(), async {
            let inside = current_session_label();
            let plain = tokio::spawn(async { current_session_label() })
                .await
                .unwrap();
            let inh = tokio::spawn(inherit(async { current_session_label() }))
                .await
                .unwrap();
            (inside, plain, inh)
        })
        .await;
        assert_eq!(inside, l);
        assert_eq!(spawned_plain, SessionLabel::default());
        assert_eq!(spawned_inherit, l);
        assert_eq!(l.with_action("cdc_probe").client_id(), "w7");
    }
}
