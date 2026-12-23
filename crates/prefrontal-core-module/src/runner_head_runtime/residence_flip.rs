use super::{
    activity_reconcile::head_busy, movable_session, ErrorBody, ManagerRuntime, RunnerHeadPort,
};
use crate::residence::{ActiveRun, ResidenceError, RUNNER_SESSION_MISSING};
use cortexkit_role_llm_runner::{ops::SESSION_HEAD, read::HeadMeta};
use prefrontal_core_store::agent_registry::{AgentResidence, ResidenceState};
use serde_json::{json, Value};

impl ManagerRuntime {
    pub(crate) async fn runner_residence_source_activity(
        &self,
        agent: &str,
        source: &AgentResidence,
    ) -> Result<Option<ActiveRun>, ResidenceError> {
        let (harness, session) =
            movable_session(agent, source).map_err(|e| unreachable(&e.code))?;
        let current = self
            .store
            .get_agent_row(agent)
            .map_err(|_| unreachable("runner_source_residence_unreadable"))?
            .filter(|row| row.terminal.is_none())
            .and_then(|row| row.residence)
            .filter(|current| current.state == ResidenceState::ForcedFlipPending);
        if !current.is_some_and(|mut current| {
            current.state = source.state;
            current == *source
        }) {
            return Err(unreachable("runner_source_residence_changed"));
        }
        let binding = self
            .store
            .runner_head_binding(agent)
            .map_err(|_| unreachable("runner_source_binding_unreadable"))?
            .filter(|binding| binding.harness == harness && binding.native_session == session)
            .ok_or_else(|| unreachable("runner_source_binding_unavailable"))?;
        // The normal head route requires a live residence, which would reject
        // this prepared flip. Read only the pinned source's installed scope;
        // the staged port checks the bound session and scope epoch at send time.
        let (port, _) = self
            .staged_runner_port(&binding, true)
            .await
            .map_err(|_| unreachable("runner_source_scope_unavailable"))?;
        source_activity(
            port.call(SESSION_HEAD, json!({})).await,
            crate::clock::now_ms(),
        )
    }
}

fn unreachable(reason: &str) -> ResidenceError {
    ResidenceError::health_unreachable(reason)
}

fn source_activity(
    reply: Result<Value, ErrorBody>,
    observed_at_ms: i64,
) -> Result<Option<ActiveRun>, ResidenceError> {
    let head = reply.map_err(|error| {
        if error.code == "unknown_session" {
            unreachable(RUNNER_SESSION_MISSING)
        } else {
            unreachable(&error.code)
        }
    })?;
    let head: HeadMeta =
        serde_json::from_value(head).map_err(|_| unreachable("runner_source_status_unreadable"))?;
    match (head_busy(&head), head.last_run_state) {
        (Some(true), Some(run)) if !run.run_id.is_empty() => Ok(Some(ActiveRun {
            kind: run.state,
            since_ms: observed_at_ms,
        })),
        (Some(false), None) => Ok(None),
        (Some(false), Some(run)) if !run.run_id.is_empty() => Ok(None),
        _ => Err(unreachable("runner_source_status_unreadable")),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn runner_source_requires_a_definitive_activity_reply() {
        let head = |state: &str| {
            Ok(json!({
                "history_version": 0,
                "incarnation": "runner-one",
                "last_run_state": { "run_id": "run-1", "state": state }
            }))
        };
        for state in ["active", "paused"] {
            assert_eq!(
                source_activity(head(state), 101)
                    .unwrap_or_else(|error| panic!("{state}: {error:?}")),
                Some(ActiveRun {
                    kind: state.to_owned(),
                    since_ms: 101,
                })
            );
        }
        assert_eq!(source_activity(head("completed"), 101).unwrap(), None);
        assert_eq!(
            source_activity(
                Ok(json!({"history_version": 0, "incarnation": "runner-one"})),
                101
            )
            .unwrap(),
            None
        );
        assert!(source_activity(head("unrecognized_state"), 101).is_err());
        assert!(source_activity(Ok(json!({"history_version": "invalid"})), 101).is_err());
        let failed_probe =
            |code| source_activity(Err(ErrorBody::new(code, "fixture")), 101).unwrap_err();
        assert!(failed_probe("unknown_session").is_session_missing());
        assert!(!failed_probe("runner_head_not_sent").is_session_missing());
    }
}
