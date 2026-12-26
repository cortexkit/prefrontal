//! Campaigns, spec drafts and the merges between their rounds.

use std::collections::BTreeMap;
use std::path::Path;
use std::sync::Arc;

use prefrontal_base::llm_runner_consumer::{
    LlmRunnerLineageRunState, LlmRunnerLineageState, LlmRunnerReadSnapshot,
};
use prefrontal_base::routing_cooldown::PanelMember;
use prefrontal_campaign::consult::runtime::consult_attempt_id;
use prefrontal_campaign::spec::runtime::AGGREGATOR_FOLD_BYTES_CONTEXT_KEY;
use prefrontal_core::campaign::types::CampaignRecord;
use prefrontal_core::campaign::{ConvergenceAssessment, Verdict, SPEC_AGGREGATOR_REPLY_SCHEMA_V1};
use prefrontal_core::consult::payload_digest;
use prefrontal_core::consult::store::ConsultStore;
use prefrontal_core::consult::types::{
    ConsultKind, ConsultPhase, LlmAttemptRecord, PrepareLlmAttemptInput,
};
use prefrontal_core::manager::canonical::{CanonicalMessage, CanonicalPart};
use prefrontal_core_store::work_graph_fixtures::spec_test::SeedSpecCampaign;
use serde_json::{json, Value};

use crate::manager_runtime::ManagerRuntime;
use crate::spec::emit_section_tool_budget;

pub fn spec_consult_params(runtime: &ManagerRuntime, draft_path: &Path) -> Value {
    crate::test_runtime::git::ensure_git_repo(&runtime.core_ctx.project_root);
    json!({
        "prompt": format!("draft: {}", draft_path.display()),
        "requestedKind": "spec",
        "callerKind": "primary",
        "callerSession": "parent",
        "callerProviderId": "provider",
        "callerDirectory": runtime.core_ctx.project_root,
        "availableModels": ["mock/classifier", "mock/member"],
        "subscriptionKeys": []
    })
}

pub fn valid_spec_draft() -> &'static str {
    "---\ntitle: Valid draft\n---\n\n## intent\n\nShip the bounded change.\n\n## constraints\n\nPreserve the public contract.\n\n## acceptance sketch\n\nThe focused tests pass.\n\n## non-goals\n\nNo unrelated work.\n\n## open_questions\n\n- None.\n"
}

pub fn three_phase_invalid_spec_draft() -> &'static str {
    "title: Missing delimiters\n\n## intent\n\n## acceptance sketch\n\nThe focused tests pass.\n\n## non-goals\n\nNo unrelated work.\n\n## open_questions\n\n- None.\n"
}

pub fn authorize_test_spec_mint(runtime: &ManagerRuntime, campaign_id: &str, now: i64) {
    let connection = rusqlite::Connection::open(&runtime.core_ctx.sqlite_path).unwrap();
    connection
        .execute(
            "INSERT INTO spec_decision
             (campaign_id,round_index,seq,kind,verdict,trigger,trajectory_json,
              novelty_rate,chair_supply_ids_json,payload_text,actor,created_at_ms,edition)
             SELECT ?1,0,COALESCE(MAX(seq)+1,0),'owner_answer','FOLD_AND_MINT',
                    'test_fixture','[]',NULL,'[]',
                    '{\"decision\":\"fold_and_mint\",\"unresolved_cluster_ids\":[]}',
                    'owner',?2,'test-edition-ans'
             FROM spec_decision WHERE campaign_id=?1 AND round_index=0",
            rusqlite::params![campaign_id, now],
        )
        .unwrap();
}

pub fn create_test_campaign(
    runtime: &ManagerRuntime,
    campaign_id: &str,
    now: i64,
) -> CampaignRecord {
    let campaign = runtime
        .store
        .seed_spec_campaign(
            &prefrontal_core_store::work_graph_fixtures::spec_test::SpecCampaignFixture {
                campaign_id: campaign_id.to_owned(),
                caller_kind: "primary".to_owned(),
                caller_session: Some("parent".to_owned()),
                caller_directory: runtime.core_ctx.project_root.to_string_lossy().into_owned(),
                prompt_json: json!({"prompt": "test campaign"}).to_string(),
                resolved_scope_json: "{}".to_owned(),
                roster_json: "[]".to_owned(),
                selection_mode: "roster".to_owned(),
                effective_config_json: Some(
                    json!({
                        "maxPanelSize": 5,
                        "iqFloor": {
                            "audit": 70,
                            "designReview": 70,
                            "diagnose": 80,
                            "spec": 80,
                            "evaluate": 60,
                            "explain": 50
                        },
                        "proMemberMaxPackageTokens": 12_000,
                        "gather": {"maxPackageTokens": 40_000, "maxSteps": 80},
                        "spec": {"ownerLoop": false}
                    })
                    .to_string(),
                ),
                available_models_json: "[\"test-provider/test-model\"]".to_owned(),
                exclude_route_keys_json: "[]".to_owned(),
                subscription_keys_json: "[]".to_owned(),
                caller_provider_id: "provider".to_owned(),
                panel_context: None,
                caller_harness: None,
                caller_identity: Some(prefrontal_core_store::ProjectIdentitySnapshot {
                    origin_dir: runtime.core_ctx.project_root.to_string_lossy().into_owned(),
                    project_id: "pj-single-fixture".into(),
                    provisional: false,
                    provisional_since: None,
                }),
            },
            now,
        )
        .unwrap();
    crate::campaign::role_pin_map::mint_spec_campaign_role_pins(
        &*runtime.store,
        campaign_id,
        &runtime.core_ctx.project_root,
        Some("parent"),
        &crate::persona::manifest::ToolCatalog::default(),
    )
    .expect("mint test campaign role pins");
    campaign
}

pub fn seed_spec_aggregator_merge(
    runtime: &ManagerRuntime,
    campaign_id: &str,
    now: i64,
) -> LlmAttemptRecord {
    create_test_campaign(runtime, campaign_id, now);
    let panel_json = serde_json::to_string(&vec![Some(PanelMember {
        seat_variant: None,
        context_window: None,
        route_key: "test-provider/test-model".to_string(),
        prompt_params: json!({}),
        family: None,
        temperature: None,
        max_output_tokens: None,
    })])
    .unwrap();
    let attempt_id = consult_attempt_id(campaign_id, ConsultPhase::Merge, 0, "spec-aggregator", 1);
    let conn = rusqlite::Connection::open(&runtime.core_ctx.sqlite_path).unwrap();
    conn.execute(
            "UPDATE consult SET consult_kind='spec',phase='merge',round=0,phase_epoch=3 WHERE consult_id=?1",
            rusqlite::params![campaign_id],
        )
        .unwrap();
    conn.execute(
            "UPDATE campaign SET phase='merge',round_cursor=0,phase_epoch=3,spec_rounds_used=1,spec_round_cap=1,spec_document_json=?2 WHERE campaign_id=?1",
            rusqlite::params![
                campaign_id,
                json!({"schema": 1, "sections": {"base": "base bytes"}}).to_string()
            ],
        )
        .unwrap();
    conn.execute(
            "INSERT INTO panel_round
             (consult_id,round,panel_json,runner_up_json,admission_snapshot_ref,evidence_watermark,shortfall_json,selection_meta_json,created_at)
             VALUES (?1,0,?2,'[]','test-admission',0,NULL,'{}',?3)",
            rusqlite::params![campaign_id, panel_json, now],
        )
        .unwrap();
    conn.execute(
        "INSERT INTO llm_attempt
             (attempt_id,consult_id,consult_kind,phase,round,subject_key,attempt_n,
              phase_epoch,payload_digest,session_id,send_id,state,next_action_at,created_at,sent_at)
              VALUES (?1,?2,'spec','merge',0,'spec-aggregator',1,3,'d',?3,?4,'sent',?5,?6,?6)",
        rusqlite::params![
            attempt_id,
            campaign_id,
            format!("session-{campaign_id}-merge"),
            format!("send-{campaign_id}-merge"),
            now + 60_000,
            now,
        ],
    )
    .unwrap();
    conn.execute(
        "INSERT INTO llm_attempt_body VALUES (?1,'{}')",
        [&attempt_id],
    )
    .unwrap();
    drop(conn);
    runtime.store.get_llm_attempt(&attempt_id).unwrap().unwrap()
}

/// Seed the durable shape of a spec consult in merge (consult kind/phase,
/// campaign follower, panel round) without any attempt row, so each test can
/// prepare its own attempt through the real store path and fence.
pub fn seed_spec_merge_shape(runtime: &ManagerRuntime, spec_id: &str, now: i64) {
    create_test_campaign(runtime, spec_id, now);
    let panel_json = serde_json::to_string(&vec![Some(PanelMember {
        seat_variant: None,
        context_window: None,
        route_key: "test-provider/test-model".to_string(),
        prompt_params: json!({}),
        family: None,
        temperature: None,
        max_output_tokens: None,
    })])
    .unwrap();
    let conn = rusqlite::Connection::open(&runtime.core_ctx.sqlite_path).unwrap();
    conn.execute(
        "UPDATE consult SET consult_kind='spec',phase='merge',round=0,phase_epoch=3 WHERE consult_id=?1",
        rusqlite::params![spec_id],
    )
    .unwrap();
    conn.execute(
        "UPDATE campaign SET phase='merge',round_cursor=0,phase_epoch=3,spec_rounds_used=1,spec_round_cap=1,spec_document_json=?2 WHERE campaign_id=?1",
        rusqlite::params![
            spec_id,
            json!({"schema": 1, "sections": {"base": "base bytes"}}).to_string()
        ],
    )
    .unwrap();
    conn.execute(
        "INSERT INTO panel_round
         (consult_id,round,panel_json,runner_up_json,admission_snapshot_ref,evidence_watermark,shortfall_json,selection_meta_json,created_at)
         VALUES (?1,0,?2,'[]','test-admission',0,NULL,'{}',?3)",
        rusqlite::params![spec_id, panel_json, now],
    )
    .unwrap();
}

pub fn prepare_spec_aggregator_attempt(
    runtime: &ManagerRuntime,
    spec_id: &str,
    next_action_at: i64,
    now: i64,
) -> LlmAttemptRecord {
    let attempt_id = consult_attempt_id(spec_id, ConsultPhase::Merge, 0, "spec-aggregator", 1);
    let send_payload_json = json!({"prompt": "aggregate the member replies"}).to_string();
    runtime
        .store
        .prepare_llm_attempt(
            &PrepareLlmAttemptInput {
                attempt_id: attempt_id.clone(),
                consult_id: spec_id.to_owned(),
                phase: ConsultPhase::Merge,
                round: 0,
                subject_key: "spec-aggregator".to_owned(),
                attempt_n: 1,
                input_evidence_watermark: 0,
                payload_digest: payload_digest(&send_payload_json).unwrap(),
                send_payload_json,
                registry_context_json: Some(
                    json!({(AGGREGATOR_FOLD_BYTES_CONTEXT_KEY): 96_000}).to_string(),
                ),
                session_id: format!("session-{spec_id}-merge"),
                send_id: format!("send-{spec_id}-merge"),
                next_action_at,
            },
            now,
        )
        .unwrap();
    runtime.store.get_llm_attempt(&attempt_id).unwrap().unwrap()
}

pub fn aggregator_reply_read_snapshot(reply_text: &str, now: i64) -> LlmRunnerReadSnapshot {
    LlmRunnerReadSnapshot {
        messages: vec![CanonicalMessage {
            notice: false,
            message_id: None,
            role: "assistant".to_string(),
            parts: vec![CanonicalPart::Text {
                text: reply_text.to_string(),
            }],
            created_at: now,
            completed_at: Some(now),
            seq: None,
            is_compaction: false,
            error: None,
        }],
        lineage_state: LlmRunnerLineageState {
            last_run_id: Some("run-spec-merge".to_string()),
            pause_reason: None,
            state: Some(LlmRunnerLineageRunState::Completed),
            reason: Some("Completed".to_string()),
            error: None,
            usage: None,
        },
    }
}

pub fn empty_aggregator_read_snapshot(state: LlmRunnerLineageRunState) -> LlmRunnerReadSnapshot {
    LlmRunnerReadSnapshot {
        messages: Vec::new(),
        lineage_state: LlmRunnerLineageState {
            last_run_id: Some("run-spec-merge-empty".to_string()),
            pause_reason: None,
            state: Some(state),
            reason: Some(format!("{state:?}")),
            error: None,
            usage: None,
        },
    }
}

pub fn successful_mason_route() -> crate::routing_cooldown::RouteSelectResult {
    crate::routing_cooldown::RouteSelectResult {
        decision_surface: crate::routing_cooldown::DecisionSurface::Legacy,
        selected: crate::routing_cooldown::SelectedRoute {
            model: json!({}),
            route_key: "mock/model".to_string(),
            capacity_key: String::new(),
            prompt_params: json!({"providerID": "mock", "modelID": "model"}),
        },
        decision_id: "spec-dispatch-test-decision".to_string(),
    }
}

pub fn diversity_shortfall() -> Value {
    json!({
        "code": "diversity_unmeetable",
        "detail": "only 1 distinct labeled family can fill the requested slots",
        "causes": [
            {"model": "mock/duplicate-a", "reason": "family_duplicate"},
            {"model": "mock/duplicate-b", "reason": "family_duplicate"},
        ],
    })
}

/// A sent round-merge attempt whose frozen send carries tools and a system prompt,
/// with one section already emitted when `emit` is true.
pub fn seed_continuation_merge(
    rt: &ManagerRuntime,
    spec_id: &str,
    now: i64,
    emit: bool,
) -> LlmAttemptRecord {
    let attempt = seed_spec_aggregator_merge(rt, spec_id, now);
    let frozen = json!({
        "prompt": "merge the round",
        "send_id": attempt.send_id,
        "system": "aggregator system prompt",
        "tools": [{"name": "emit_section", "description": "emit", "input_schema": {}}],
        "model": {"provider": "test-provider", "model": "test-model"},
        "generation": {"max_output_tokens": 128_000},
        "conversation_key": "frozen-aggregator-affinity",
    });
    rusqlite::Connection::open(&rt.core_ctx.sqlite_path)
        .unwrap()
        .execute(
            "UPDATE llm_attempt_body SET send_payload_json=?2 WHERE attempt_id=?1",
            rusqlite::params![attempt.attempt_id, frozen.to_string()],
        )
        .unwrap();
    rt.store
        .authorize_spec_merge_attempt(
            &attempt.attempt_id,
            &["base".to_string()],
            emit_section_tool_budget(1),
        )
        .unwrap();
    if emit {
        rt.campaign
            .emit_spec_section_for_tool_call(
                rt.campaign_ports(),
                &attempt.session_id,
                Some("tool-base"),
                "base",
                "Emitted base body.",
            )
            .unwrap();
    }
    rt.store
        .get_llm_attempt(&attempt.attempt_id)
        .unwrap()
        .unwrap()
}

pub fn continuation_valid_reply() -> String {
    json!({
        "schema": SPEC_AGGREGATOR_REPLY_SCHEMA_V1,
        "findings": [],
        "revised_sections": ["base"],
        "unrevised_sections": {},
        "slice_plan": null,
        "convergence_assessment": round_zero_continue_assessment(),
        "summary": "Folded."
    })
    .to_string()
}

/// The owner-loop assessment every spec fold reply carries: a first round
/// has no trajectory history, and CONTINUE asks for one more round.
pub fn round_zero_continue_assessment() -> Value {
    serde_json::to_value(ConvergenceAssessment {
        trajectory: vec![],
        novelty_rate: 0.5,
        chair_supply: None,
        verdict: Verdict::Continue,
        continue_rounds: Some(1),
        read: "The fold is accepted; another round reviews it.".to_string(),
        unknown_fields: BTreeMap::new(),
    })
    .unwrap()
}

pub async fn promote_gathered_mint_refire(rt: &ManagerRuntime, id: &str) {
    for _ in 0..2 {
        let snapshot = rt.store.get_consult_snapshot(id).unwrap().unwrap();
        if snapshot.consult.kind == ConsultKind::Spec {
            break;
        }
        rt.campaign
            .consult_runtime_drive_consult_classify(
                Arc::new(rt.clone()).owned_campaign_ports(),
                &snapshot,
            )
            .await
            .unwrap();
    }
    assert_eq!(
        rt.store.get_consult(id).unwrap().unwrap().kind,
        ConsultKind::Spec
    );
}
