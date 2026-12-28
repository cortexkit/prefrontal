//! Panels of a consult: their members, plans and stored snapshots.

use std::cell::RefCell;
use std::sync::Arc;

use prefrontal_base::clock::now_ms;
use prefrontal_base::fetch_plan::capability::ProviderCatalog;
use prefrontal_base::routing_cooldown::PanelMember;
use prefrontal_core::consult::store::ConsultStore;
use prefrontal_core::consult::types::{
    ConsultKind, ConsultPhase, ConsultRole, ConsultSnapshot, LlmAttemptRecord,
};
use serde_json::{json, Value};

use crate::manager_runtime::ManagerRuntime;
use crate::test_runtime::specs::create_test_campaign;

thread_local! {
    // Both runtimes in a restart test discover the providers available on the test's thread.
    pub static PROVIDERS: RefCell<Option<Vec<ProviderCatalog>>> = const { RefCell::new(None) };
}

pub fn fixture_providers() -> Option<Vec<ProviderCatalog>> {
    PROVIDERS.with(|providers| providers.borrow().clone())
}

pub fn fixture_provider_catalog(module: &str, request: &Value) -> Option<Value> {
    let provider = fixture_providers()?
        .into_iter()
        .find(|provider| provider.module == module)?;
    assert_eq!(request["preset"].as_str(), provider.preset.as_deref());
    let exclude = request["params"]["exclude"].as_array();
    let tools: Vec<_> = provider
        .manifest
        .catalog_tools
        .into_iter()
        .filter(|tool| !exclude.is_some_and(|exclude| exclude.contains(&tool["name"])))
        .collect();
    Some(json!({"tools": tools}))
}

pub fn install_paused_panel_run(
    rt: &ManagerRuntime,
    attempt: &LlmAttemptRecord,
    now: i64,
) -> (LlmAttemptRecord, i64, Arc<std::sync::Mutex<Vec<String>>>) {
    use prefrontal_base::test_support::runner::ScriptedBroca;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Mutex;

    const RUN: &str = "paused-panel-run";
    let sample: Value = serde_json::from_str(include_str!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../test-vectors/broca-capacity-refusal-1125b/continuation-paused.run.status.json"
    )))
    .unwrap();
    let mut paused = sample["result"].clone();
    let reset = paused["awaits"]["next_ms"].as_i64().unwrap();
    let since = paused["awaits"]["since_ms"].as_i64().unwrap();
    let wake = now + reset - since;
    paused["awaits"]["since_ms"] = json!(now);
    paused["awaits"]["next_ms"] = json!(wake);
    paused["resume_not_before_ms"] = json!(wake);
    let cancels = Arc::new(Mutex::new(Vec::new()));
    let broca = ScriptedBroca::new(Arc::new({
        let cancels = cancels.clone();
        let reads = Arc::new(AtomicUsize::new(0));
        move |_, request| {
            let cancels = cancels.clone();
            let reads = reads.clone();
            let paused = paused.clone();
            Box::pin(async move {
                assert_eq!(request["params"]["run_id"], RUN);
                match request["method"].as_str().unwrap() {
                    "run.status" => Ok(if reads.fetch_add(1, Ordering::SeqCst) == 0 {
                        paused
                    } else {
                        json!({"state":"active"})
                    }),
                    "run.cancel" => {
                        cancels.lock().unwrap().push(RUN.into());
                        Ok(json!("ack"))
                    }
                    other => panic!("unexpected call while following a paused seat: {other}"),
                }
            })
        }
    }));
    *broca.description.lock().unwrap() = json!({"majors":[{"version":"llm-runner/v1"}]});
    *rt.campaign.consult_probe_script.lock().unwrap() = None;
    rt.work.set_llm_runner_consumer_for_test(broca.consumer());
    rt.store
        .record_attempt_broca_receipt(
            &attempt.attempt_id,
            &attempt.send_id,
            &json!({"state":"active","run_id":RUN}).to_string(),
            None,
        )
        .unwrap();
    rt.store
        .transition_llm_attempt(
            &attempt.attempt_id,
            prefrontal_core::consult::AttemptTrigger::SendAcknowledged,
            now,
        )
        .unwrap();
    (
        rt.store
            .get_llm_attempt(&attempt.attempt_id)
            .unwrap()
            .unwrap(),
        wake,
        cancels,
    )
}

pub fn panel_test_fact() -> crate::routing_test_fixtures::ModelFact {
    serde_json::from_value(json!({
        "providerID": "fixture",
        "modelID": "panel-model",
        "scores": {"elo": 1900.0, "eq": 1900.0, "speed": 100.0},
        "contextWindow": 1_000_000.0,
        "maxOutputTokens": 64_000,
        "costPerMTokOut": 1.0,
        "inputRate": 0.5,
        "cacheReadRate": 0.1,
        "cacheWriteRate": 0.5,
        "supportsVision": true,
        "supportsToolUse": true,
        "confidence": "curated"
    }))
    .expect("explicit panel test fact")
}

/// One seat with a 200k window: a package ceiling of (200_000 - 64_000 -
/// 16_000) / 2 = 60_000 tokens, of which mentioned files may use half.
pub const MID_ROSTER: [(&str, Option<u64>); 1] = [("mid/seat", Some(200_000))];

pub fn executable_panel_envelope(class: &str, size: usize) -> String {
    let plan = json!({
        "schema": 1,
        "class": class,
        "evidence_mode": "shared",
        "execution_mode": "vocabulary-restricted",
        "panel_spec": {
            "size": size,
            "iq_floor": 0,
            "diversity": "family",
            "class": class,
        },
        "gather": false,
    });
    json!({
        "requestedPlan": plan,
        "executedPlan": plan,
        "requestedPanelOfOne": size == 1,
        "clamps": [],
    })
    .to_string()
}

pub fn selected_panel(
    member_count: usize,
    shortfall: Option<Value>,
) -> crate::routing_cooldown::RouteSelectPanelResult {
    crate::routing_cooldown::RouteSelectPanelResult {
        members: (0..member_count)
            .map(|slot| PanelMember {
                seat_variant: None,
                context_window: None,
                route_key: format!("mock/member-{slot}"),
                prompt_params: json!({}),
                family: Some(format!("family-{slot}")),
                temperature: None,
                max_output_tokens: None,
            })
            .collect(),
        runner_up: Vec::new(),
        shortfall,
        policy: None,
        decision_id: "panel-decision".to_string(),
    }
}

pub fn qualification_snapshot(
    plan: Value,
    effective_config_json: Option<String>,
) -> ConsultSnapshot {
    let plan_json = plan.to_string();
    let plan_view = prefrontal_core::consult::ConsultPlanView::from_standalone_sources(
        ConsultRole::Standalone,
        Some(&plan_json),
        Some(&plan_json),
        false,
    )
    .unwrap();
    ConsultSnapshot {
        consult: prefrontal_core::consult::ConsultRecord {
            consult_id: "ct-qualification".into(),
            kind: ConsultKind::Verdict,
            role: ConsultRole::Standalone,
            parent_consult_id: None,
            partition_id: None,
            partition_generation: None,
            caller_kind: "primary".into(),
            caller_session: Some("parent".into()),
            caller_harness: None,
            caller_directory: "/repo".into(),
            prompt_json: "{\"prompt\":\"explain\"}".into(),
            panel_context: None,
            resolved_scope_json: "{}".into(),
            roster_json: "[]".into(),
            selection_mode: "n_pick".into(),
            effective_config_json,
            available_models_json: "[\"test-provider/test-model\"]".into(),
            exclude_route_keys_json: "[]".into(),
            subscription_keys_json: "[]".into(),
            caller_provider_id: "provider".into(),
            phase: ConsultPhase::Classify.into(),
            phase_epoch: 0,
            round: -1,
            gather_done_at: None,
            gatherer_failed: false,
            evidence_head_sha: None,
            evidence_ref: None,
            evidence_includes_json: "[]".into(),
            evidence_mixed_snapshot: None,
            fanout_started_at: None,
            next_unit_seq: 1,
            created_at: 1,
            updated_at: 1,
            terminal_reason: None,
        },
        plan_view,
        panel_round: None,
        attempts: Vec::new(),
        member_verdicts: Vec::new(),
        synthesis_result: None,
    }
}

pub fn seed_spec_panel_snapshot(
    runtime: &ManagerRuntime,
    id: &str,
    class: &str,
    size: usize,
) -> ConsultSnapshot {
    let campaign = create_test_campaign(runtime, id, now_ms());
    let conn = rusqlite::Connection::open(&runtime.core_ctx.sqlite_path).unwrap();
    conn.execute(
        "UPDATE consult SET consult_kind='spec', phase='gather', phase_epoch=1, classified_plan_json=?1 WHERE consult_id=?2",
        rusqlite::params![executable_panel_envelope(class, size), campaign.campaign_id],
    )
    .unwrap();
    conn.execute(
        "UPDATE campaign SET phase='gather', phase_epoch=1 WHERE campaign_id=?1",
        rusqlite::params![campaign.campaign_id],
    )
    .unwrap();
    drop(conn);
    runtime
        .store
        .get_consult_snapshot(&campaign.campaign_id)
        .unwrap()
        .unwrap()
}
