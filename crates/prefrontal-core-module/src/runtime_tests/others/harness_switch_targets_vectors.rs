//! Real-handler samples of `agent.switch_targets` for Desktop and the phone
//! (`test-vectors/harness-switch-targets-v2`). The first set,
//! `test-vectors/harness-switch-targets-v1`, has the same replies without the
//! members that say how the history moves.

use super::*;
use crate::harness_switch_app::{
    targets,
    tests::{
        owner_catalog,
        sealed::{commit_sealed_switch, Sealing},
    },
    TARGETS,
};

/// Owner reads with every owner module the moves need, the Fonso where the
/// sample puts it, and Thalamus's `role.describe` answer. Nothing seals here.
struct TargetReads(AgentWhere, Value, Value);

#[subc_client_rs::async_trait]
impl StartReads for TargetReads {
    async fn agent_where(&self, _: &str) -> Result<AgentWhere, String> {
        Ok(self.0)
    }

    async fn head_choices(&self, _: Harness, _: &Model) -> Result<bool, String> {
        panic!("the target list must not ask routing for models")
    }

    async fn catalog(&self) -> Result<CatalogList, String> {
        Ok(CatalogList {
            generation: 1,
            modules: serde_json::from_value(self.1["modules"].clone()).unwrap(),
            subc_ops: Vec::new(),
        })
    }

    async fn runner_describe(
        &self,
        _: &prefrontal_core_store::runner_head::RunnerHeadBinding,
    ) -> Result<Value, String> {
        Ok(self.2.clone())
    }

    async fn destination_describe(&self, harness: Harness) -> Result<Value, String> {
        Ok(compatible_destination_describe(harness))
    }

    async fn history(
        &self,
        _: &prefrontal_core_store::runner_head::RunnerHeadBinding,
        _: Harness,
    ) -> Result<Result<SwitchHistory, HistoryRefusal>, String> {
        Ok(Err(HistoryRefusal::SourceCannotSeal))
    }
}

#[tokio::test]
async fn harness_switch_targets_real_handler_samples() {
    let mut without_model_runner = owner_catalog();
    without_model_runner["modules"]
        .as_array_mut()
        .unwrap()
        .retain(|module| module["module_id"] != "broca");
    let mut samples = Samples::default();
    let mut without_history = Samples::default();
    // Thalamus before it declares its moves: OpenCode 2 and Claude Code only.
    let undeclared = json!({});
    let declares_antigravity = json!({"harness_move": {
        "format": "harness-move/v1", "exports": [], "imports": [], "within": [
            {"from": "opencode2", "to": "claude-code"},
            {"from": "claude-code", "to": "opencode2"},
            {"from": "opencode2", "to": "antigravity"},
            {"from": "claude-code", "to": "antigravity"},
        ],
    }});
    for (case, source, location, catalog, describe, offered) in [
        (
            "targets-thalamus-opencode2",
            "opencode2",
            AgentWhere::Ready,
            owner_catalog(),
            undeclared.clone(),
            [false; 4],
        ),
        (
            "targets-antigravity-offered",
            "opencode2",
            AgentWhere::Ready,
            owner_catalog(),
            declares_antigravity,
            [false; 4],
        ),
        (
            "targets-model-runner",
            "broca",
            AgentWhere::Ready,
            owner_catalog(),
            undeclared.clone(),
            [false; 4],
        ),
        (
            "targets-agent-moving",
            "opencode2",
            AgentWhere::Moving,
            owner_catalog(),
            undeclared.clone(),
            [false; 4],
        ),
        (
            "targets-move-unavailable",
            "opencode2",
            AgentWhere::Ready,
            without_model_runner.clone(),
            undeclared.clone(),
            [false; 4],
        ),
    ] {
        let (handler, _) = initialized_handler_at();
        let state = handler.state().unwrap();
        seed_source(&state.store, source);
        let reply = targets(
            &state.store,
            agent_params(),
            &TargetReads(location, catalog, describe),
        )
        .await
        .unwrap();
        let entries = reply["targets"].as_array().unwrap();
        assert_eq!(
            entries
                .iter()
                .map(|entry| entry["offered"].as_bool().unwrap())
                .collect::<Vec<_>>(),
            offered,
            "{case}"
        );
        let mut before = reply.clone();
        for entry in before["targets"].as_array_mut().unwrap() {
            entry.as_object_mut().unwrap().remove("history");
        }
        without_history.add(case, TARGETS, agent_params(), vec![before]);
        samples.add(case, TARGETS, agent_params(), vec![reply]);
    }
    without_history.check_older_set("harness-switch-targets-v1", &[]);

    for (case, source, switched_before, reads) in [
        ("targets-sealed-first", "opencode2", false, Sealing::new()),
        ("targets-sealed-again", "opencode2", true, Sealing::new()),
        ("targets-sealed-from-pi", "pi", false, Sealing::new()),
        (
            "targets-sealed-from-model-runner",
            "broca",
            false,
            Sealing::new(),
        ),
        (
            "targets-sealed-parts-unreadable",
            "opencode2",
            true,
            Sealing {
                history: Err(HistoryRefusal::DestinationCannotReadParts),
                ..Sealing::new()
            },
        ),
        (
            "targets-sealed-needs-summary",
            "opencode2",
            false,
            Sealing {
                history: Err(HistoryRefusal::NeedsSummary),
                ..Sealing::new()
            },
        ),
        (
            "targets-sealed-damaged",
            "opencode2",
            false,
            Sealing {
                history: Err(HistoryRefusal::Damaged),
                ..Sealing::new()
            },
        ),
        (
            "targets-sealed-blocked",
            "opencode2",
            false,
            Sealing {
                history: Err(HistoryRefusal::Blocked),
                ..Sealing::new()
            },
        ),
    ] {
        let (handler, _) = initialized_handler_at();
        let store = &handler.state().unwrap().store;
        seed_source(store, source);
        if switched_before {
            commit_sealed_switch(store);
        }
        let reply = targets(store, agent_params(), &reads).await.unwrap();
        samples.add(case, TARGETS, agent_params(), vec![reply]);
    }
    samples.check_or_record(
        "harness-switch-targets-v2",
        "RECORD_HARNESS_SWITCH_TARGETS_SAMPLES",
    );
}
