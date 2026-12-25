//! One log line when a runner's session calls start failing, and one when they recover.
//!
//! Callers such as the worker status sweep keep their own failure clocks and may not log
//! each failed read. Without a line at the transport, a session whose reads fail for an
//! hour leaves no trace of why. This logs the error kind (the module error code or the
//! transport failure class, never the message text) on the first failure after a
//! success, and nothing for the repeats.

use prefrontal_core::MODULE_ID as PREFRONTAL_MODULE_ID;
use std::collections::BTreeSet;
use std::sync::Mutex;

use prefrontal_core::manager::store::{ManagerTaskStore, TaskCasOutcome, TaskStateUpdate};
use prefrontal_core_store::AlfonsoCoreStore;
use serde_json::{json, Value};
use subc_client_rs::CallError;

impl super::LlmRunnerConsumer {
    pub fn session_runner_name(&self, session: &str) -> String {
        self.worker_store
            .as_ref()
            .and_then(|store| {
                let row = store
                    .live_session_scope_for_bound_session(super::unwrap_broca_session(session))
                    .ok()??;
                crate::scope_owner::worker_runner_module(store, &row)
                    .ok()
                    .flatten()
            })
            .unwrap_or_else(|| self.runner_name())
    }
}

/// Retain each launch failure code before logging it. Recovery and a restarted
/// core share this claim, so a retry cannot flood the log or erase the first cause.
pub fn initial_prompt_failure(
    store: &AlfonsoCoreStore,
    task_id: &str,
    code: &str,
    permanent: bool,
    payload_bytes: usize,
    message: &str,
) -> bool {
    let class = if permanent { "permanent" } else { "transient" };
    let message = crate::fetch_plan::preflight::bounded_diagnostic(message);
    for _ in 0..3 {
        let Ok(Some(task)) = store.get_task(task_id) else {
            return false;
        };
        let mut progress = task
            .progress_json
            .as_deref()
            .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
            .filter(Value::is_object)
            .unwrap_or_else(|| json!({}));
        if progress["initialPromptSendFailures"].get(code).is_some() {
            return false;
        }
        if !progress["initialPromptSendFailures"].is_object() {
            progress["initialPromptSendFailures"] = json!({});
        }
        progress["initialPromptSendFailures"][code] =
            json!({"class": class, "payloadBytes": payload_bytes, "message": message});
        match store.update_task_state(
            task_id,
            &TaskStateUpdate {
                progress_json: Some(progress.to_string()),
                ..Default::default()
            },
            task.row_version,
            super::now_ms(),
        ) {
            Ok(TaskCasOutcome::Applied { .. }) => {
                eprintln!("[{PREFRONTAL_MODULE_ID}] initial-prompt send failed: task={task_id} code={code} class={class} payload_bytes={payload_bytes}; {message}");
                return true;
            }
            Ok(TaskCasOutcome::Lost) => continue,
            Err(_) => return false,
        }
    }
    false
}

#[derive(Default)]
pub struct CallFailureLog {
    failing: Mutex<BTreeSet<String>>,
}

/// What the log does for one call result.
#[derive(Debug, PartialEq, Eq)]
pub enum CallFailureEdge {
    /// The session's calls were succeeding and this one failed.
    StartedFailing(String),
    /// The session's calls were failing and this one succeeded.
    Recovered,
    /// Nothing changed: still succeeding, or still failing.
    Unchanged,
}

impl CallFailureLog {
    /// Record one call result for `session` and log the edge, if any.
    pub fn observe<T>(
        &self,
        runner: impl FnOnce() -> String,
        session: &str,
        method: &str,
        result: &Result<T, CallError>,
    ) -> CallFailureEdge {
        let edge = self.edge(session, result);
        if let Some(line) = edge.line(runner, session, method) {
            eprintln!("{line}");
        }
        edge
    }

    fn edge<T>(&self, session: &str, result: &Result<T, CallError>) -> CallFailureEdge {
        let Ok(mut failing) = self.failing.lock() else {
            return CallFailureEdge::Unchanged;
        };
        match result {
            Ok(_) if failing.remove(session) => CallFailureEdge::Recovered,
            Ok(_) => CallFailureEdge::Unchanged,
            // The runner answers that this session ended long ago. That is no
            // fault, and nothing succeeds on it again to take it off the list.
            Err(error) if error.code() == Some(cortexkit_role_llm_runner::errors::EXPIRED) => {
                failing.remove(session);
                CallFailureEdge::Unchanged
            }
            Err(error) if failing.insert(session.to_owned()) => {
                CallFailureEdge::StartedFailing(call_error_kind(error))
            }
            Err(_) => CallFailureEdge::Unchanged,
        }
    }
}

impl CallFailureEdge {
    fn line(&self, runner: impl FnOnce() -> String, session: &str, method: &str) -> Option<String> {
        match self {
            Self::StartedFailing(kind) => Some(format!(
                "[{}] calls for session {session} started failing: {method} returned {kind} (logged once until a call succeeds)", runner()
            )),
            Self::Recovered => Some(format!("[{}] calls for session {session} succeed again ({method})", runner())),
            Self::Unchanged => None,
        }
    }
}

/// A short, stable name for why a call failed: the module's error code, the daemon's
/// route-open refusal code, or the transport failure class.
pub fn call_error_kind(error: &CallError) -> String {
    match error {
        CallError::Module(body) => format!("module error {}", body.code),
        CallError::RouteDead(body) => format!("route died, error {}", body.code),
        CallError::NotSent(_) => match crate::route_open::refusal_body(error) {
            Some(body) => format!("route.open refusal {}", body.code),
            None => "not_sent".to_owned(),
        },
        CallError::OutcomeUnknown(_) => match error.outcome_cause() {
            Some(cause) => format!("outcome_unknown ({cause:?})"),
            None => "outcome_unknown".to_owned(),
        },
        CallError::StaleRouteHandle(_) => "stale_route_handle".to_owned(),
        CallError::SubscriptionBackpressure(_) => "subscription_backpressure".to_owned(),
        _ => "other".to_owned(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn module_error(code: &str) -> Result<(), CallError> {
        Err(CallError::Module(subc_protocol::ErrorBody::new(
            code,
            "the message text is not logged",
        )))
    }

    #[test]
    fn call_failure_log_reports_the_first_failure_once_and_the_recovery_once() {
        let log = CallFailureLog::default();
        let runner = || "thalamus-harness".to_owned();
        assert_eq!(
            log.observe(
                runner,
                "ses_a",
                "run.status",
                &module_error("module_reloading")
            ),
            CallFailureEdge::StartedFailing("module error module_reloading".into())
        );
        assert_eq!(
            log.observe(
                runner,
                "ses_a",
                "run.status",
                &Err::<(), _>(CallError::RouteDead(Box::new(
                    subc_protocol::ErrorBody::new(
                        "unknown_channel",
                        "the message text is not logged"
                    ),
                )))
            ),
            CallFailureEdge::Unchanged,
            "repeat failures stay silent"
        );
        assert_eq!(
            log.observe(
                runner,
                "ses_b",
                "run.status",
                &module_error("module_reloading")
            ),
            CallFailureEdge::StartedFailing("module error module_reloading".into()),
            "each session has its own edge"
        );
        assert_eq!(
            log.observe(runner, "ses_a", "run.status", &Ok::<(), CallError>(())),
            CallFailureEdge::Recovered
        );
        assert_eq!(
            log.observe(runner, "ses_a", "run.status", &Ok::<(), CallError>(())),
            CallFailureEdge::Unchanged
        );
        assert_eq!(
            log.observe(
                runner,
                "ses_a",
                "session.read",
                &Err::<(), _>(CallError::NotSent("connection lost".into()))
            ),
            CallFailureEdge::StartedFailing("not_sent".into()),
            "a session that recovered logs its next failure again"
        );
    }

    #[test]
    fn a_session_that_ended_is_neither_logged_nor_kept_as_failing() {
        let log = CallFailureLog::default();
        let runner = || "broca".to_owned();
        let observe = |result| log.observe(runner, "ses_old", "session.head", &result);
        assert_eq!(observe(module_error("expired")), CallFailureEdge::Unchanged);
        assert!(log.failing.lock().unwrap().is_empty());
        observe(module_error("module_reloading"));
        assert_eq!(observe(module_error("expired")), CallFailureEdge::Unchanged);
        assert!(log.failing.lock().unwrap().is_empty());
    }

    #[test]
    fn runner_label_follows_the_session_runner_on_failure_and_recovery() {
        for edge in [
            CallFailureEdge::StartedFailing("module error invalid_params".into()),
            CallFailureEdge::Recovered,
        ] {
            let line = edge
                .line(|| "thalamus-harness".into(), "sidekick-1", "session.send")
                .unwrap();
            assert!(
                line.starts_with("[thalamus-harness] calls for session sidekick-1"),
                "{line}"
            );
        }
    }
}
