use crate::manager_runtime::tests::runtime_with_cooldown_recorder;
use crate::runtime_tests::consult_worktree::consult::FakeRouteCooldownRecorder;
use prefrontal_core_store::agent_registry::{
    AgentResidence, AgentRole, CreateAgentRow, ResidenceHarness, ResidenceState,
};
use serde_json::json;
use std::sync::Arc;

#[tokio::test]
async fn attribution_oneshot_uses_the_opening_heads_project() {
    let recorder = Arc::new(FakeRouteCooldownRecorder::default());
    *recorder.select_result.lock().unwrap() =
        Some(Ok(crate::routing_cooldown::RouteSelectResult {
            decision_surface: crate::routing_cooldown::DecisionSurface::Legacy,
            decision_id: "dec-attributed-wake".into(),
            selected: crate::routing_cooldown::SelectedRoute {
                model: json!({"provider":"openai","model":"gpt-5.4"}),
                route_key: "openai/gpt-5.4".into(),
                capacity_key: "openai".into(),
                prompt_params: json!({}),
            },
        }));
    let rt = runtime_with_cooldown_recorder(recorder);
    let binding = rt.store.ensure_local_machine_binding().unwrap();
    let head = rt
        .store
        .create_agent_row(&CreateAgentRow {
            name: "Wake caller".into(),
            tag: "wake-caller".into(),
            role: AgentRole::Head,
            project_id: Some("pj-wake-head".into()),
            workspace_id: None,
            persona_ref: None,
            residence: AgentResidence {
                machine_id: binding.machine_id,
                harness: ResidenceHarness::OpenCode,
                address_json: json!({"server":"wake-server","session":"ses_wake_head","version":1})
                    .to_string(),
                epoch: 0,
                state: ResidenceState::Live,
            },
            created_at_ms: 1,
        })
        .unwrap();
    assert_eq!(head.project_id.as_deref(), Some("pj-wake-head"));

    // The test has no runner; admission still records the one-shot before send.
    let _ = rt
        .dispatch(
            "wake.author",
            json!({
                "prose": "Remind me to check the build every morning",
                "callerHarness": "opencode",
                "callerSession": "ses_wake_head",
                "callerProjectID": "not-the-caller"
            }),
        )
        .await;
    let facts = rt.store.attribution_read(0, 100).unwrap().facts;
    let fact = facts
        .iter()
        .find(|fact| fact.workload == "oneshot")
        .expect("wake.author opened a one-shot");
    assert_eq!(fact.project_id.as_deref(), Some("pj-wake-head"));
    let observation = rt
        .store
        .list_observe_runs(None, 1, Some("oneshot"))
        .unwrap()
        .pop()
        .unwrap();
    rt.store
        .record_attribution_run_for_session(
            &observation.session_id,
            "wake-run",
            observation.started_at_ms + 1,
        )
        .unwrap();
    let facts = rt.store.attribution_read(fact.seq, 100).unwrap().facts;
    let run = facts.iter().find(|fact| matches!(&fact.subject, prefrontal_core_store::attribution::Subject::Run { run_id, .. } if run_id == "wake-run")).unwrap();
    assert_eq!(run.project_id.as_deref(), Some("pj-wake-head"));
}
