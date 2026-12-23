use crate::fetch_plan::plan::build_plan;
use crate::fetch_plan::plan::head_persona_item;
use crate::fetch_plan::plan::worker_role_item;
use crate::fetch_plan::plan::FetchPlan;
use crate::fetch_plan::plan::RunnerCapabilities;
use crate::fetch_plan::plan::SessionKind;
use crate::runtime_tests::others::fetch_plan::opus;
use crate::runtime_tests::others::fetch_plan_compaction::context_modules;
use crate::runtime_tests::others::fetch_plan_compaction::replacement_context_preflighter;
use serde_json::json;
use serde_json::Value;
use std::path::Path;

async fn compose_app_catalog(
    modules: &[Value],
    kind: SessionKind,
    state: crate::fetch_plan::app_server::State,
) -> FetchPlan {
    let (preflighter, _) = replacement_context_preflighter();
    let preflighter = preflighter.with_app_server_state(state);
    let spec = crate::fetch_plan::production::compose_session_with_worker_params(
        "broca",
        &preflighter,
        modules,
        Path::new("/project"),
        kind,
        if kind == SessionKind::Head {
            head_persona_item(&opus())
        } else {
            worker_role_item("mason")
        },
        RunnerCapabilities {
            declares_delivery_order: true,
            declares_app_readers: true,
            declares_sender_succession: true,
            ..Default::default()
        },
        false,
        None,
        true,
        None,
    )
    .await
    .unwrap();
    build_plan(&spec).unwrap()
}

fn app_modules() -> Vec<Value> {
    let mut modules = context_modules(&["replacement-context"]);
    modules.push(json!({"module_id":"occipital", "capabilities":{"provides":["app-server/v1"]}}));
    modules
}

fn assert_app(plan: &FetchPlan, module: &str, expected: bool) {
    assert_eq!(
        plan.value["readers"]
            .as_array()
            .unwrap()
            .iter()
            .any(|reader| reader == module),
        expected
    );
    assert_eq!(
        plan.value["senders"]
            .as_array()
            .unwrap()
            .iter()
            .any(|sender| sender["module"] == module),
        expected
    );
}

#[tokio::test]
async fn worker_first_send_persists_app_server_evidence_off_wire() {
    use crate::llm_runner_consumer::{
        prepare_task_worker_send, LlmRunnerRunState, SendDelivery, SEND_PLAN_KEY,
    };
    let first = compose_app_catalog(&app_modules(), SessionKind::Worker, Default::default()).await;
    let task = prefrontal_core::manager::task_record::ManagerTaskRecord {
        background_task_id: "worker".into(),
        agent: Some("mason".into()),
        substrate: Some("broca".into()),
        model_json: Some(json!({"providerID":"mock", "modelID":"m-test"}).to_string()),
        initial_prompt_json: Some(json!({"workload":"mason"}).to_string()),
        ..Default::default()
    };
    let payload = json!({"parts":[{"type":"text", "text":"work"}], "workload":"mason",
        SEND_PLAN_KEY: {"plan":first.value, "identity":first.identity,
            "composition_digest":first.composition_digest, "app_server_state":first.app_server_state}});
    let mut state = LlmRunnerRunState::default();
    let request = prepare_task_worker_send(
        &task,
        "worker",
        "initial",
        payload,
        SendDelivery::Queue,
        &mut state,
    )
    .unwrap();
    assert_eq!(
        state.plan_app_server_state.as_ref(),
        Some(&first.app_server_state)
    );
    assert!(request.get(SEND_PLAN_KEY).is_none());
    assert!(request["plan"].get("app_server_state").is_none());
    let restored: LlmRunnerRunState = serde_json::from_value(json!(state)).unwrap();
    let kept = compose_app_catalog(
        &context_modules(&["replacement-context"]),
        SessionKind::Worker,
        restored.plan_app_server_state.unwrap(),
    )
    .await;
    assert_app(&kept, "occipital", true);
}

#[tokio::test]
async fn worker_first_send_persists_session_notice_grace_off_wire() {
    use crate::llm_runner_consumer::{
        prepare_task_worker_send, LlmRunnerRunState, SendDelivery, SEND_PLAN_KEY,
    };
    let mut modules = app_modules();
    let repository = modules
        .iter_mut()
        .find(|module| module["module_id"] == "aft")
        .unwrap();
    repository["capabilities"]["provides"]
        .as_array_mut()
        .unwrap()
        .push(json!("session-notices/v1"));
    let first = compose_app_catalog(&modules, SessionKind::Worker, Default::default()).await;
    assert!(first.value["senders"]
        .as_array()
        .unwrap()
        .iter()
        .any(|sender| *sender == json!({"module":"aft"})));
    let task = prefrontal_core::manager::task_record::ManagerTaskRecord {
        background_task_id: "worker".into(),
        agent: Some("mason".into()),
        substrate: Some("broca".into()),
        model_json: Some(json!({"providerID":"mock", "modelID":"m-test"}).to_string()),
        initial_prompt_json: Some(json!({"workload":"mason"}).to_string()),
        ..Default::default()
    };
    let payload = json!({"parts":[{"type":"text", "text":"Sample worker workload"}],
        "workload":"mason", SEND_PLAN_KEY: {"plan":first.value, "identity":first.identity,
            "composition_digest":first.composition_digest, "app_server_state":first.app_server_state}});
    let mut state = LlmRunnerRunState::default();
    let request = prepare_task_worker_send(
        &task,
        "worker",
        "initial",
        payload,
        SendDelivery::Queue,
        &mut state,
    )
    .unwrap();
    assert!(request.get(SEND_PLAN_KEY).is_none());
    assert!(request["plan"].get("app_server_state").is_none());
    let restored: LlmRunnerRunState = serde_json::from_value(json!(state)).unwrap();
    assert_eq!(
        restored.plan_app_server_state,
        Some(first.app_server_state.clone())
    );
    assert!(
        json!(first.app_server_state)["session_notices"]["providers"]
            .get("aft")
            .is_some()
    );
}

#[tokio::test]
async fn absent_app_server_keeps_readers_senders_and_exact_grants_for_head_and_worker() {
    for kind in [SessionKind::Head, SessionKind::Worker] {
        let first = compose_app_catalog(&app_modules(), kind, Default::default()).await;
        let absent = context_modules(&["replacement-context"]);
        let kept = compose_app_catalog(&absent, kind, first.app_server_state.clone()).await;
        assert_app(&kept, "occipital", true);
        assert_eq!(kept.value["readers"], first.value["readers"], "{kind:?}");
        assert_eq!(kept.value["senders"], first.value["senders"], "{kind:?}");
        assert_app(&kept, "thalamus-harness", false);
        assert_eq!(kept.value["senders"][0]["module"], "occipital");
        assert_eq!(kept.value["senders"][0]["succeeds"], "thalamus-harness");
        let again = compose_app_catalog(&absent, kind, kept.app_server_state.clone()).await;
        assert_eq!(again.app_server_state, kept.app_server_state);
        // An unrelated session has no declaration to borrow.
        let other = compose_app_catalog(&absent, kind, Default::default()).await;
        assert_app(&other, "occipital", false);
    }
}

#[tokio::test]
async fn absent_app_server_is_dropped_when_the_original_grace_window_expires() {
    for kind in [SessionKind::Head, SessionKind::Worker] {
        let first = compose_app_catalog(&app_modules(), kind, Default::default()).await;
        let absent = context_modules(&["replacement-context"]);
        let kept = compose_app_catalog(&absent, kind, first.app_server_state).await;
        assert_app(&kept, "occipital", true);
        let mut state = json!(kept.app_server_state);
        state["absent_since_ms"] = json!(crate::clock::now_ms() - 120_000);
        let expired =
            compose_app_catalog(&absent, kind, serde_json::from_value(state).unwrap()).await;
        assert_app(&expired, "occipital", false);
        let still_absent = compose_app_catalog(&absent, kind, expired.app_server_state).await;
        assert_app(&still_absent, "occipital", false);
    }
}

#[tokio::test]
async fn present_app_server_without_capability_is_dropped_immediately() {
    for kind in [SessionKind::Head, SessionKind::Worker] {
        let first = compose_app_catalog(&app_modules(), kind, Default::default()).await;
        let mut absent = context_modules(&["replacement-context"]);
        let kept = compose_app_catalog(&absent, kind, first.app_server_state).await;
        assert_app(&kept, "occipital", true);
        absent.push(json!({"module_id":"occipital", "capabilities":{"provides":[]}}));
        let withdrawn = compose_app_catalog(&absent, kind, kept.app_server_state).await;
        assert_app(&withdrawn, "occipital", false);
        absent.pop();
        let gone_again = compose_app_catalog(&absent, kind, withdrawn.app_server_state).await;
        assert_app(&gone_again, "occipital", false);
    }
}

#[tokio::test]
async fn replacement_or_ambiguous_app_server_revokes_the_old_declaration() {
    for kind in [SessionKind::Head, SessionKind::Worker] {
        let first = compose_app_catalog(&app_modules(), kind, Default::default()).await;
        let mut replacement = context_modules(&["replacement-context"]);
        replacement
            .push(json!({"module_id":"other-app", "capabilities":{"provides":["app-server/v1"]}}));
        let changed = compose_app_catalog(&replacement, kind, first.app_server_state.clone()).await;
        assert_app(&changed, "occipital", false);
        assert_app(&changed, "other-app", true);
        replacement.push(app_modules().pop().unwrap());
        let conflict = compose_app_catalog(&replacement, kind, first.app_server_state).await;
        assert_app(&conflict, "occipital", false);
        assert_app(&conflict, "other-app", false);
        let gone = compose_app_catalog(
            &context_modules(&["replacement-context"]),
            kind,
            conflict.app_server_state,
        )
        .await;
        assert_app(&gone, "occipital", false);
    }
}
