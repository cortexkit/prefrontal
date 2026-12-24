use crate::clock::now_ms;
use crate::llm_runner_consumer::{
    LlmRunnerLineageRunState, LlmRunnerLineageState, LlmRunnerReadSnapshot, LlmRunnerStatusSnapshot,
};
use crate::manager_runtime::tests::{runtime, runtime_with_cooldown_recorder};
use crate::manager_runtime::ManagerRuntime;
use crate::routing_cooldown::PanelMember;
use crate::runtime_tests::consult_worktree::consult::{
    create_runtime_consult, seed_canceling_attempt_for_sweep, verdict_classification_reply,
    FakeRouteCooldownRecorder,
};
use crate::runtime_tests::spec_campaign::gather_evidence::init_git_repo;
use prefrontal_campaign::campaign::scaffolding::resolve_git_commit_oid;
use prefrontal_campaign::campaign::CampaignService;
use prefrontal_campaign::consult::runtime::{
    consult_attempt_id, effective_athena_config_from_paths, AthenaConsultParams,
    CONSULT_CANCEL_GRACE_MS,
};
use prefrontal_campaign::consult::service_items::ConsultProbeScript;
use prefrontal_campaign::gather_evidence::runtime::aft_tool_catalog_from_modules;
use prefrontal_campaign::spec::runtime::{
    validate_spec_draft_shape, SpecRefireDraft, CANCELING_ORPHAN_GRACE_MS,
};
use prefrontal_core::campaign::store::CampaignStore;
use prefrontal_core::consult::store::ConsultStore;
use prefrontal_core::consult::types::{
    ConsultPhase, CreateConsultInput, LlmAttemptState, PanelRoundInput, PrepareLlmAttemptInput,
    ProbeDisposition, SpecDraftSnapshot,
};
use prefrontal_core::consult::{payload_digest, LifecyclePhase};
use prefrontal_core::evidence::types::EvidenceUnitDraft;
use prefrontal_core::manager::canonical::{CanonicalMessage, CanonicalPart};
use prefrontal_process::Command;
use serde_json::{json, Value};
use std::collections::BTreeSet;
use std::path::{Path, PathBuf};
use std::sync::Arc;

#[path = "consult_run_watch_tests.rs"]
mod consult_run_watch_tests;

macro_rules! campaign_scaffolding_manager_tests_helpers {
    () => {
pub(crate) fn spec_consult_params(runtime: &ManagerRuntime, draft_path: &Path) -> Value {
        crate::runtime_tests::spec_campaign::gather_evidence::ensure_git_repo(&runtime.core_ctx.project_root);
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

pub(crate) fn valid_spec_draft() -> &'static str {
        "---\ntitle: Valid draft\n---\n\n## intent\n\nShip the bounded change.\n\n## constraints\n\nPreserve the public contract.\n\n## acceptance sketch\n\nThe focused tests pass.\n\n## non-goals\n\nNo unrelated work.\n\n## open_questions\n\n- None.\n"
    }

async fn seed_committed_spec_fire(rt: &Arc<ManagerRuntime>, id: &str, path: &Path) -> prefrontal_core::consult::ConsultRecord {


    let params: AthenaConsultParams = serde_json::from_value(spec_consult_params(rt, path)).unwrap();
    let draft = validate_spec_draft_shape(&rt.core_ctx.project_root.to_string_lossy(), &path.to_string_lossy(), None).unwrap();
    let evidence = rt.campaign.prepare_athena_evidence(rt.campaign_ports(), &params, Some(&draft.path)).await.unwrap();
    let input = CreateConsultInput {
        consult_id:id.into(), caller_kind:params.caller_kind, caller_session:params.caller_session,
        caller_directory:params.caller_directory.clone(),
        prompt_json:json!({"prompt":params.prompt,"panelSpecOverride":params.panel_spec_override,"campaignDeclared":false,"requestedKind":params.requested_kind,"refiredFrom":params.refired_from,"evidenceReusedFrom":params.evidence_reused_from,"specRefireMode":params.mode}).to_string(),
        panel_context:None, resolved_scope_json:json!({"root":params.caller_directory}).to_string(),
        roster_json:"[]".into(), selection_mode:"class_policy".into(), effective_config_json:Some(serde_json::to_string(&effective_athena_config_from_paths(&crate::core_config::global_config_path(), &rt.core_ctx.project_root.join(".cortexkit/prefrontal.jsonc")).unwrap()).unwrap()),
        available_models_json:serde_json::to_string(&params.available_models).unwrap(),
        exclude_route_keys_json:serde_json::to_string(&params.exclude_route_keys).unwrap(),
        subscription_keys_json:"[]".into(), caller_provider_id:params.caller_provider_id,
        evidence_head_sha:evidence.head_sha, evidence_ref:evidence.revision,
        evidence_includes_json:serde_json::to_string(&evidence.includes.iter().map(|include| &include.record).collect::<Vec<_>>()).unwrap(),
        spec_draft_snapshot:Some(SpecDraftSnapshot {draft_path:draft.path,draft_digest:draft.digest,draft_bytes:draft.bytes}),
    };
    let stamp = rt.stamp_provider_identity(&input.caller_directory).await.unwrap();
    let caller = prefrontal_campaign::campaign::scaffolding::provider_snapshot_from_stamp(&input.caller_directory, stamp, now_ms()).unwrap();
    let pins = crate::campaign::role_pin_map::capture_spec_campaign_role_pins(&rt.store, id, &rt.core_ctx.project_root, input.caller_session.as_deref(), &crate::persona::ToolCatalog::default(), &input.available_models_json).unwrap();
    let completion = json!({"pins":pins,"evidence_head":input.evidence_head_sha,"publication":null});
    rt.store.create_consult_fire(&input,&caller,Some((&CampaignService::spec_fire_identity(&input),&completion)),now_ms()).unwrap()
}

pub(crate) fn three_phase_invalid_spec_draft() -> &'static str {
        "title: Missing delimiters\n\n## intent\n\n## acceptance sketch\n\nThe focused tests pass.\n\n## non-goals\n\nNo unrelated work.\n\n## open_questions\n\n- None.\n"
    }

pub(crate) fn allowed_source_tools(tools: &[&str]) -> BTreeSet<String> {
        tools.iter().map(|tool| (*tool).to_string()).collect()
    }

pub(crate) fn draft(kind_json: serde_json::Value) -> EvidenceUnitDraft {
        serde_json::from_value(kind_json).expect("draft")
    }

pub(crate) fn install_cancel_probe_script(
        runtime: &ManagerRuntime,
        state: Option<LlmRunnerLineageRunState>,
        reply: Option<&str>,
        now: i64,
    ) {
        let messages = reply
            .map(|text| {
                vec![CanonicalMessage { notice: false, message_id: None,
                    role: "assistant".to_string(),
                    parts: vec![CanonicalPart::Text {
                        text: text.to_string(),
                    }],
                    created_at: now,
                    completed_at: Some(now),
                    seq: None,
                    is_compaction: false,
                    error: None,
                }]
            })
            .unwrap_or_default();
        *runtime.campaign.consult_probe_script.lock().unwrap() = Some(ConsultProbeScript {
            send_acknowledged: false,
            status: LlmRunnerStatusSnapshot {
                state,
                reason: state.map(|state| format!("{state:?}")),
                error: None,
                usage: None,
                ..Default::default()
            },
            read: LlmRunnerReadSnapshot {
                messages,
                lineage_state: LlmRunnerLineageState {
                    last_run_id: Some("run-cancel-grace-test".to_string()),
                    pause_reason: None,
                    state,
                    reason: state.map(|state| format!("{state:?}")),
                    error: None,
                    usage: None,
                },
            },
        });
    }

pub(super) fn campaign_plan_test_repository(name: &str) -> (PathBuf, String) {
        let root = prefrontal_test_support::scratch_root().join(format!(
            "alfonso-plan-{name}-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&root).unwrap();
        for args in [
            vec!["init"],
            vec!["config", "user.email", "tests@example.invalid"],
            vec!["config", "user.name", "Alfonso Tests"],
        ] {
            assert!(Command::new("git")
                .arg("-C")
                .arg(&root)
                .args(args)
                .status()
                .unwrap()
                .success());
        }
        std::fs::write(root.join("harness.sh"), "#!/bin/sh\necho '{\"score\":1}'\n").unwrap();
        assert!(Command::new("git")
            .arg("-C")
            .arg(&root)
            .args(["add", "harness.sh"])
            .status()
            .unwrap()
            .success());
        assert!(Command::new("git")
            .arg("-C")
            .arg(&root)
            .args(["commit", "-m", "initial"])
            .status()
            .unwrap()
            .success());
        let head = resolve_git_commit_oid(&root, "HEAD").unwrap();
        (root, head)
    }

    };
}

campaign_scaffolding_manager_tests_helpers!();

macro_rules! campaign_scaffolding_manager_tests_items {
    () => {
    #[tokio::test]
    async fn compensation_scope_is_typed_and_legacy_scope_uses_consult() {
        let rt = runtime();
        rt.store.register_inbox_test_heads_for_parents().unwrap();
        let path = rt.core_ctx.project_root.join("scope.md");
        std::fs::write(&path, valid_spec_draft()).unwrap();
        let row = seed_committed_spec_fire(&rt, "ct-scope", &path).await;
        let conn = rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap();
        conn.execute("UPDATE consult SET fire_completion_json='{}' WHERE consult_id=?1", [&row.consult_id]).unwrap();
        rt.campaign.run_consult_recovery(rt.owned_campaign_ports()).await;
        // The compensation notice is an inbox item for the caller's head, carrying the
        // consult's typed scope among its facts and the recovery instructions in its body.
        let (item, payload) = crate::inbox::family_a::notice_for_tests(
            &rt.store, "consult_completion", "consult_id", &row.consult_id).unwrap();
        let scope: prefrontal_core_store::ConsultNotifyScope = serde_json::from_value(payload["scope"].clone()).unwrap();
        assert_eq!(Some(scope.clone()), rt.store.consult_notify_scope(&row.consult_id).unwrap());
        assert_eq!(scope.directory, row.caller_directory);
        assert!(!scope.project_id.is_empty());
        assert_eq!(payload["target_session_id"].as_str(), row.caller_session.as_deref());
        assert!(matches!(item.target, prefrontal_core_store::inbox::InboxTarget::Head(_)));
        assert!(payload.to_string().contains("draft="));
        assert!(rt.store.get_consult(&row.consult_id).unwrap().unwrap().terminal_reason.unwrap().contains(&format!("draft=\"{}\"", path.canonicalize().unwrap().display())));
    }

    #[tokio::test]
    async fn partial_legacy_fire_must_not_route_without_full_pin_set() {
        let recorder = Arc::new(FakeRouteCooldownRecorder::default());
        let rt = runtime_with_cooldown_recorder(recorder.clone());
        let path = rt.core_ctx.project_root.join("partial-legacy.md");
        std::fs::write(&path, valid_spec_draft()).unwrap();
        let row = seed_committed_spec_fire(&rt, "ct-partial-legacy", &path).await;
        let retained: Value = serde_json::from_str(&rt.store.consult_fire_completion(&row.consult_id).unwrap().unwrap()).unwrap();
        let pins: Vec<prefrontal_core::campaign::CampaignRolePinRecord> = serde_json::from_value(retained["pins"].clone()).unwrap();
        rt.store.persist_campaign_role_pin(&pins[0]).unwrap();
        let conn = rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap();
        // Give the row the shape older stores carry for a fire admitted before
        // durable fire completion: ready to drive, with no identity or completion.
        conn.execute("UPDATE consult SET fire_state='ready', fire_identity_json=NULL, fire_completion_json=NULL WHERE consult_id=?1", [&row.consult_id]).unwrap();
        *rt.live_tool_catalog.lock().unwrap() = Some(crate::persona::ToolCatalog::default());
        rt.campaign.run_consult_recovery(rt.owned_campaign_ports()).await;
        let count = rt.store.list_campaign_role_pins(&row.consult_id).unwrap().len();
        let selects = recorder.select_calls.lock().unwrap().len();
        eprintln!("partial legacy: ready={}, pins={count}, route selections={selects}", rt.store.consult_fire_ready(&row.consult_id).unwrap());
        assert!(selects == 0 || count == 3, "migration allowed incomplete legacy pin publication to route");
    }

    #[tokio::test]
    async fn boot_recovery_completes_committed_fire() {
        let rt = runtime();
        let path = rt.core_ctx.project_root.join("boot-fire.md");
        std::fs::write(&path, valid_spec_draft()).unwrap();
        let row = seed_committed_spec_fire(&rt, "ct-boot-fire", &path).await;
        *rt.live_tool_catalog.lock().unwrap() = None;
        let (_, processed) = rt.campaign.run_consult_recovery(rt.owned_campaign_ports()).await;
        let ready = rt.store.consult_fire_ready(&row.consult_id).unwrap();
        let pins = rt.store.list_campaign_role_pins(&row.consult_id).unwrap();
        eprintln!("processed={processed}; ready={ready}; pins={}", pins.len());
        assert!(ready, "boot recovery skipped retained completion and left the fire committed");
        assert_eq!(pins.len(), 3);
    }

    #[tokio::test]
    async fn recovery_compensates_unrecoverable_inputs_without_snapshot() {
        let rt = runtime();
        rt.store.register_inbox_test_heads_for_parents().unwrap();
        let path = rt.core_ctx.project_root.join("lost-inputs.md");
        std::fs::write(&path, valid_spec_draft()).unwrap();
        let row = seed_committed_spec_fire(&rt, "ct-lost-inputs", &path).await;
        let conn = rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap();
        conn.execute("UPDATE consult SET fire_completion_json='{}' WHERE consult_id=?1", [&row.consult_id]).unwrap();
        conn.execute("DELETE FROM spec_draft_snapshot WHERE consult_id=?1", [&row.consult_id]).unwrap();
        *rt.live_tool_catalog.lock().unwrap() = None;
        rt.campaign.run_consult_recovery(rt.owned_campaign_ports()).await;
        assert_eq!(rt.store.get_consult(&row.consult_id).unwrap().unwrap().phase, LifecyclePhase::Failed);
        let intent = crate::inbox::family_a::legacy_notice_payload_for_tests(&rt.store, &format!("notify-consult-{}", row.consult_id)).unwrap();
        assert!(intent.payload_json.contains("draft=\\\"<original draft path>\\\""));
    }

    #[tokio::test]
    async fn legacy_incomplete_fire_is_not_driven_ready() {
        let recorder = Arc::new(FakeRouteCooldownRecorder::default());
        let rt = runtime_with_cooldown_recorder(recorder.clone());
        rt.store.register_inbox_test_heads_for_parents().unwrap();
        let path = rt.core_ctx.project_root.join("legacy-incomplete.md");
        std::fs::write(&path, valid_spec_draft()).unwrap();
        let row = seed_committed_spec_fire(&rt, "ct-legacy-incomplete", &path).await;
        let conn = rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap();
        // Give the row the shape older stores carry for a spec fire admitted
        // before pin capture: committed, marked legacy-incomplete, no identity.
        conn.execute("UPDATE consult SET fire_state='committed', fire_identity_json=NULL, fire_completion_json='{\"legacy_incomplete\":true}' WHERE consult_id=?1", [&row.consult_id]).unwrap();
        *rt.live_tool_catalog.lock().unwrap() = Some(crate::persona::ToolCatalog::default());
        rt.campaign.run_consult_recovery(rt.owned_campaign_ports()).await;
        let pins = rt.store.list_campaign_role_pins(&row.consult_id).unwrap();
        let selects = recorder.select_calls.lock().unwrap().len();
        eprintln!("legacy={}; ready={}; pins={}; route selections={selects}", row.consult_id, rt.store.consult_fire_ready(&row.consult_id).unwrap(), pins.len());
        assert!(selects == 0 || pins.len() == 3, "migration let recovery route an incomplete legacy fire without its pins");
        let failed = rt.store.get_consult(&row.consult_id).unwrap().unwrap();
        assert_eq!(failed.phase, LifecyclePhase::Failed);
        assert_eq!(failed.terminal_reason.as_deref(), Some(format!("fire_incomplete: legacy row predates pin capture. Original completion inputs cannot be recovered. Write the draft Markdown, then fire work(action=\"spec\", draft=\"{}\"). Campaign {} cannot be refired.", path.canonicalize().unwrap().display(), row.consult_id).as_str()));
        let intent = crate::inbox::family_a::legacy_notice_payload_for_tests(&rt.store, &format!("notify-consult-{}", row.consult_id)).unwrap();
        assert!(intent.payload_json.contains("draft="));
    }
    #[tokio::test]
    async fn adoption_must_complete_unfinished_role_mint() {
        let rt = runtime();
        let path = rt.core_ctx.project_root.join("unfinished-fire.md");
        std::fs::write(&path, valid_spec_draft()).unwrap();
        let row = seed_committed_spec_fire(&rt, "ct-unfinished-fire", &path).await;
        assert!(!rt.store.consult_fire_ready(&row.consult_id).unwrap());
        let conn = rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap();
        rt.campaign.consult_runtime_drive_consult(rt.owned_campaign_ports(), &row.consult_id).await;
        assert_eq!(conn.query_row("SELECT count(*) FROM llm_attempt WHERE consult_id=?1", [&row.consult_id], |r| r.get::<_,i64>(0)).unwrap(), 0);
        // Recovery cannot depend on a catalog or re-resolve mutable persona files.
        *rt.live_tool_catalog.lock().unwrap() = None;
        let receipt = rt.campaign.start_athena_request(rt.owned_campaign_ports(), serde_json::from_value(spec_consult_params(&rt, &path)).unwrap(), "athena.consult").await.unwrap();
        let pins: i64 = conn.query_row("SELECT count(*) FROM campaign_role_pin WHERE campaign_id=?1", [&row.consult_id], |r| r.get(0)).unwrap();
        assert_eq!(pins, 3, "adopted a committed but unminted fire and kicked it without completing its pins");
        assert_eq!(receipt["consultId"],row.consult_id);
        assert_eq!(receipt["adopted"],true);
        assert!(rt.store.consult_fire_ready(&row.consult_id).unwrap());
        assert!(!rt.store.refuse_incomplete_consult_fire(&row.consult_id,"fire_incomplete: late completer refusal",now_ms()).unwrap());
        assert_eq!(rt.store.get_consult(&row.consult_id).unwrap().unwrap().phase,LifecyclePhase::Classify);
        let retained:Value = conn.query_row("SELECT fire_completion_json FROM consult WHERE consult_id=?1", [&row.consult_id], |r| r.get::<_,String>(0)).map(|text| serde_json::from_str(&text).unwrap()).unwrap();
        let actual = rt.store.list_campaign_role_pins(&row.consult_id).unwrap();
        let captures: Vec<crate::persona::ops::CapturedCampaignRoleMaterial> = serde_json::from_value(retained["pins"].clone()).unwrap();
        assert_eq!(actual.len(), captures.len());
        for capture in captures {
            assert!(actual.contains(&capture.pin), "durable pin differs from its retained capture");
            let good = capture.good_revision.expect("fixture retains good source history");
            assert_eq!(good.role_id, capture.pin.role_id);
            assert_eq!(good.source_revision_hash, capture.pin.source_revision_hash);
        }
    }

    #[tokio::test]
    async fn partial_pin_publication_reuses_exact_original_records() {
        let rt = runtime();
        let path = rt.core_ctx.project_root.join("partial-fire.md");
        std::fs::write(&path, valid_spec_draft()).unwrap();
        let row = seed_committed_spec_fire(&rt,"ct-partial-fire",&path).await;
        let retained: Value = serde_json::from_str(&rt.store.consult_fire_completion(&row.consult_id).unwrap().unwrap()).unwrap();
        let pins:Vec<prefrontal_core::campaign::CampaignRolePinRecord> = serde_json::from_value(retained["pins"].clone()).unwrap();
        rt.store.persist_campaign_role_pin(&pins[0]).unwrap();
        *rt.live_tool_catalog.lock().unwrap() = None;
        let receipt = rt.campaign.start_athena_request(rt.owned_campaign_ports(), serde_json::from_value(spec_consult_params(&rt,&path)).unwrap(),"athena.consult").await.unwrap();
        assert_eq!(receipt["consultId"],row.consult_id);
        for pin in pins { assert_eq!(rt.store.get_campaign_role_pin(&row.consult_id,&pin.role_id).unwrap(),Some(pin)); }
    }

    #[tokio::test]
    async fn failed_committed_adoption_compensates_and_fires_fresh() {
        let rt = runtime();
        let path = rt.core_ctx.project_root.join("incomplete.md");
        std::fs::write(&path, valid_spec_draft()).unwrap();
        let row = seed_committed_spec_fire(&rt,"ct-broken-completion",&path).await;
        let conn = rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap();
        conn.execute("UPDATE consult SET fire_completion_json='{}' WHERE consult_id=?1", [&row.consult_id]).unwrap();
        *rt.live_tool_catalog.lock().unwrap() = Some(crate::persona::ToolCatalog::default());
        let receipt = rt.campaign.start_athena_request(rt.owned_campaign_ports(), serde_json::from_value(spec_consult_params(&rt,&path)).unwrap(),"athena.consult").await.unwrap();
        assert_ne!(receipt["consultId"],row.consult_id);
        let old = rt.store.get_consult(&row.consult_id).unwrap().unwrap();
        assert_eq!(old.phase,LifecyclePhase::Failed);
        assert!(old.terminal_reason.unwrap().starts_with("fire_incomplete:"));
        assert!(rt.store.consult_fire_ready(receipt["consultId"].as_str().unwrap()).unwrap());
    }

    #[tokio::test]
    async fn identical_live_spec_fire_adopts_without_minting_again() {
        let rt = runtime();
        *rt.live_tool_catalog.lock().unwrap() = Some(crate::persona::ToolCatalog::default());
        let conn = rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap();


        let path = rt.core_ctx.project_root.join("adopt.md");
        std::fs::write(&path, valid_spec_draft()).unwrap();
        let params = spec_consult_params(&rt, &path);
        let first = rt.campaign.start_athena_request(rt.owned_campaign_ports(), serde_json::from_value(params.clone()).unwrap(), "athena.consult").await.unwrap();
        // Adoption must use durable identity, not require another role mint.
        *rt.live_tool_catalog.lock().unwrap() = None;
        let retry = rt.campaign.start_athena_request(rt.owned_campaign_ports(), serde_json::from_value(params).unwrap(), "athena.consult").await.unwrap();
        assert_eq!(retry["consultId"], first["consultId"]);
        assert_eq!(retry["adopted"], true);
        assert_eq!(conn.query_row("SELECT count(*) FROM consult", [], |r| r.get::<_, i64>(0)).unwrap(), 1);
        assert_eq!(conn.query_row("SELECT count(*) FROM campaign_role_pin", [], |r| r.get::<_, i64>(0)).unwrap(), 3);
    }

    #[tokio::test]
    async fn spec_fire_persists_fence_units_and_validates_the_campaign_breadth() {
        use prefrontal_core::campaign::{
            mint_slice_plan_from_fold_output_with_execution_and_append_only_files,
            MintSlicePlanOutcome, SpecDocument, SpecSlicePlanExecution,
        };

        for (name, front, expected_units) in [("raised", "fence_units: 12\n", 12), ("default", "", 4)] {
            let rt = runtime();
            *rt.live_tool_catalog.lock().unwrap() = Some(crate::persona::ToolCatalog::default());
            init_git_repo(&rt.core_ctx.project_root);
            let drafts = rt.core_ctx.project_root.join(".cortexkit");
            std::fs::create_dir_all(&drafts).unwrap();
            let path = drafts.join(format!("fence-{name}.md"));
            std::fs::write(&path, valid_spec_draft().replacen("---\n", &format!("---\nintegration_ref: main\n{front}"), 1)).unwrap();
            let receipt = rt.campaign.start_athena_request(rt.owned_campaign_ports(), serde_json::from_value(spec_consult_params(&rt, &path)).unwrap(), "athena.consult").await.unwrap();
            let id = receipt["consultId"].as_str().unwrap();
            for _ in 0..2 {
                let snapshot = rt.store.get_consult_snapshot(id).unwrap().unwrap();
                if snapshot.consult.kind == prefrontal_core::consult::types::ConsultKind::Spec {
                    break;
                }
                rt.campaign.consult_runtime_drive_consult_classify(rt.owned_campaign_ports(), &snapshot).await.unwrap();
            }
            let campaign = rt.store.get_campaign(id).unwrap().expect("fired spec campaign");
            let document: SpecDocument = serde_json::from_str(&campaign.spec_document_json).unwrap();
            assert_eq!(document.fence_units, (!front.is_empty()).then_some(expected_units));

            let admitted_units = if expected_units == 12 { 10 } else { 4 };
            for (unit_count, should_admit) in [(admitted_units, true), (expected_units + 1, false)] {
                let fences = (0..unit_count).map(|unit| format!("crates/crate-{unit}/src/lib.rs")).collect::<Vec<_>>();
                let fold = json!({"slice_plan": {
                    "schema": 1,
                    "declared_slice_count": 1,
                    "slices": [{"id": "update", "acceptance_criteria": ["Tests pass."], "dependencies": [], "file_fence": fences}]
                }});
                let outcome = mint_slice_plan_from_fold_output_with_execution_and_append_only_files(
                    &fold, "test-plan", 0, document.plan_caps(), SpecSlicePlanExecution::Unserialized, &[],
                );
                match (should_admit, outcome) {
                    (true, MintSlicePlanOutcome::Present(_)) => {}
                    (false, MintSlicePlanOutcome::Rejected { rejection, .. }) => {
                        assert!(rejection.detail.contains(&format!("cap is {expected_units}")), "{}", rejection.detail);
                    }
                    (_, other) => panic!("{unit_count} units at cap {expected_units}: {other:?}"),
                }
            }
        }
    }

    #[tokio::test]
    async fn spec_fire_refuses_invalid_fence_units_with_draft_invalid() {
        let rt = runtime();
        let path = rt.core_ctx.project_root.join("invalid-fence-units.md");
        for value in ["0", "33", "-1", "1.5", "'12'"] {
            let draft = valid_spec_draft().replacen("---\n", &format!("---\nfence_units: {value}\n"), 1);
            std::fs::write(&path, draft).unwrap();
            let error = rt.campaign.start_athena_request(rt.owned_campaign_ports(), serde_json::from_value(spec_consult_params(&rt, &path)).unwrap(), "athena.consult").await.unwrap_err();
            assert_eq!(error.code, "draft_invalid", "{value}: {}", error.message);
            assert!(error.message.contains("fence_units must be an integer from 1 to 32"), "{}", error.message);
        }
    }

    /// An owner answered "park", then fired a fresh root from the same draft
    /// instead of refiring. The parked campaign has a pre-seated panel and
    /// nothing in flight. A fresh root on that draft closes it as superseded
    /// and says so in the fire reply.
    #[tokio::test]
    async fn fresh_fire_on_a_parked_campaigns_draft_supersedes_it_and_says_so() {
        let rt = runtime();
        *rt.live_tool_catalog.lock().unwrap() = Some(crate::persona::ToolCatalog::default());
        let conn = rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap();


        let path = rt.core_ctx.project_root.join("parked-draft.md");
        std::fs::write(&path, valid_spec_draft()).unwrap();
        let draft = validate_spec_draft_shape(&rt.core_ctx.project_root.to_string_lossy(), &path.to_string_lossy(), None).unwrap();
        let parked_id = "ct_parked_on_same_draft";
        let unrelated_id = "ct_parked_on_other_draft";
        for (id, draft_path) in [(parked_id, draft.path.clone()), (unrelated_id, "/elsewhere/other.md".to_string())] {
            crate::runtime_tests::spec_campaign::campaign_scaffolding::runtime_behavior_tests::create_test_campaign(&rt, id, now_ms());
            conn.execute(
                "UPDATE consult SET consult_kind='spec',phase='fanout',round=1 WHERE consult_id=?1",
                rusqlite::params![id],
            )
            .unwrap();
            conn.execute(
                "UPDATE campaign SET phase='fanout',round_cursor=1,holding_reason='escalation_parked',
                   spec_draft_path=?2 WHERE campaign_id=?1",
                rusqlite::params![id, draft_path],
            )
            .unwrap();
        }

        let reply = rt
            .campaign.start_athena_request(rt.owned_campaign_ports(), serde_json::from_value(spec_consult_params(&rt, &path)).unwrap(), "athena.consult")
            .await
            .unwrap();
        let fresh_id = reply["consultId"].as_str().unwrap().to_string();
        assert_eq!(reply["supersededParked"], json!([parked_id]), "{reply}");
        let notice = reply["notice"].as_str().unwrap_or_default();
        assert!(notice.contains(parked_id) && notice.contains(&fresh_id), "{reply}");
        let (phase, outcome): (String, String) = conn
            .query_row(
                "SELECT phase,COALESCE(terminal_outcome,'') FROM campaign WHERE campaign_id=?1",
                rusqlite::params![parked_id],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .unwrap();
        assert_eq!(phase, "superseded");
        assert_eq!(outcome, format!("superseded by {fresh_id}"));
        let unrelated: String = conn
            .query_row(
                "SELECT phase FROM campaign WHERE campaign_id=?1",
                rusqlite::params![unrelated_id],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(unrelated, "fanout", "a campaign parked on another draft is left alone");
    }

    /// A draft declaring `integration_ref: <branch>` names the base every slice of
    /// the campaign will be cut from, and the campaign row carries it from the fire
    /// onward. The fire therefore proves the ref resolves in the firing directory:
    /// checking it only at mint spends the panel rounds first, and names neither
    /// the ref nor the directory it was looked for in.
    #[tokio::test]
    async fn spec_fire_proves_the_draft_integration_ref_resolves_in_the_caller_directory() {
        let rt = runtime();
        *rt.live_tool_catalog.lock().unwrap() = Some(crate::persona::ToolCatalog::default());
        let conn = rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap();


        drop(conn);
        let repo = rt.core_ctx.project_root.join("integration-ref-fire-repo");
        init_git_repo(&repo);
        let draft_with = |name: &str, reference: &str| {
            let path = repo.join(name);
            let body = valid_spec_draft().replacen(
                "---\ntitle:",
                &format!("---\nintegration_ref: {reference}\ntitle:"),
                1,
            );
            std::fs::write(&path, body).unwrap();
            path
        };
        let missing = draft_with("missing-ref.md", "campaign/never-created");
        let live = draft_with("live-ref.md", "main");
        let stale = draft_with("stale-ref.md", "campaign/stale");
        // An evidence-bearing fire refuses a dirty repository, so the drafts are
        // committed before any fire runs.
        for args in [
            vec!["add", "missing-ref.md", "live-ref.md", "stale-ref.md"],
            vec!["commit", "-m", "drafts"],
        ] {
            assert!(std::process::Command::new("git").arg("-C").arg(&repo).args(&args).status().unwrap().success());
        }
        let repo_git = |args: &[&str]| {
            let output = std::process::Command::new("git")
                .arg("-C")
                .arg(&repo)
                .args(args)
                .output()
                .unwrap();
            assert!(output.status.success(), "git {args:?}: {}", String::from_utf8_lossy(&output.stderr));
            String::from_utf8(output.stdout).unwrap().trim().to_string()
        };
        repo_git(&["branch", "campaign/stale"]);
        repo_git(&["checkout", "-b", "campaign/stale-upstream"]);
        repo_git(&["commit", "--allow-empty", "-m", "remote tracking commit"]);
        let upstream_sha = repo_git(&["rev-parse", "HEAD"]);
        repo_git(&["checkout", "main"]);
        repo_git(&["remote", "add", "origin", "."]);
        repo_git(&["fetch", "origin", "+refs/heads/campaign/stale-upstream:refs/remotes/origin/campaign/stale-upstream"]);
        repo_git(&[
            "branch",
            "--set-upstream-to=origin/campaign/stale-upstream",
            "campaign/stale",
        ]);
        let params = |path: &Path| {
            let mut params = spec_consult_params(&rt, path);
            params["callerDirectory"] = json!(repo.to_string_lossy());
            serde_json::from_value::<AthenaConsultParams>(params).unwrap()
        };

        let error = rt
            .campaign.start_athena_request(rt.owned_campaign_ports(), params(&missing), "athena.consult")
            .await
            .expect_err("a draft naming a ref that does not resolve must refuse at fire");
        assert_eq!(error.code, "integration_ref_not_found");
        assert!(error.message.contains("campaign/never-created"), "{}", error.message);
        assert!(error.message.contains(&*repo.to_string_lossy()), "the refusal must name where the ref was looked for: {}", error.message);

        let stale_local_sha = repo_git(&["rev-parse", "campaign/stale"]);
        let receipt = rt
            .campaign.start_athena_request(rt.owned_campaign_ports(), params(&stale), "athena.consult")
            .await
            .expect("fire fast-forwards an ancestor integration branch");
        let notice = receipt["notice"].as_str().unwrap();
        assert!(notice.contains("Fast-forwarded integration_ref campaign/stale"), "{receipt}");
        assert!(notice.contains(&format!("from {stale_local_sha} to {upstream_sha}")), "{receipt}");
        assert_eq!(repo_git(&["rev-parse", "campaign/stale"]), upstream_sha);

        let receipt = rt
            .campaign.start_athena_request(rt.owned_campaign_ports(), params(&live), "athena.consult")
            .await
            .expect("a draft naming a live ref fires");
        let consult_id = receipt["consultId"].as_str().unwrap().to_string();
        rt.campaign.consult_runtime_drive_consult(rt.owned_campaign_ports(), &consult_id).await;
        let campaign = rt
            .store
            .get_campaign(&consult_id)
            .unwrap()
            .expect("the mechanical spec intake promotes a campaign row");
        assert_eq!(
            campaign.integration_ref.as_deref(),
            Some("main"),
            "the parsed front-matter ref must reach the campaign row"
        );
    }

    #[tokio::test]
    async fn audit_refire_draft_write_refusal_must_not_leave_live_consults() {
        let rt = runtime();
        *rt.live_tool_catalog.lock().unwrap() = Some(crate::persona::ToolCatalog::default());


        let path = rt.core_ctx.project_root.join("occupied-refire.md");
        std::fs::create_dir(&path).unwrap();
        for _ in 0..2 {
            let params: AthenaConsultParams = serde_json::from_value(spec_consult_params(&rt, &path)).unwrap();
            let draft = SpecRefireDraft { directory:rt.core_ctx.project_root.clone(), stem:"occupied".into(), lineage_depth:1, body:valid_spec_draft().into() };
            let error = rt.campaign.start_athena_request_with_post_commit(rt.owned_campaign_ports(), params, "athena.consult", Some((draft, path.clone()))).await.unwrap_err();
            assert!(error.message.contains("draft") && error.message.contains("occupied"), "must reach the draft publication failure, not an earlier gate: {error:?}");
        }
        let conn = rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap();
        let live: i64 = conn.query_row("SELECT count(*) FROM consult WHERE phase NOT IN ('done','failed','superseded')", [], |r| r.get(0)).unwrap();
        let listing = rt.campaign.consult_runtime_consult_list_query_seam(rt.campaign_ports(), json!({"limit":10})).unwrap();
        let rows = listing["consults"].as_array().unwrap();
        let pins: i64 = conn.query_row("SELECT count(*) FROM campaign_role_pin", [], |r| r.get(0)).unwrap();
        eprintln!("orphan evidence: live={live}, pins={pins}, views={:?}", rows.iter().map(|r| (&r["kind"], &r["phase"])).collect::<Vec<_>>());
        assert_eq!(live, 0, "two identical refused refire publications left live orphan consults");
        assert!(rows.iter().all(|row| row["phase"] != "classify"));
    }

#[test]
    fn aft_catalog_accepts_unprefixed_tool_names() {
        let modules = serde_json::json!([{
            "module_id": "aft",
            "roles": [{
                "role": "tool_provider",
                "tools": [
                    {"name": "read", "description": "", "schema": {}},
                    {"name": "search", "description": "", "schema": {}},
                    {"name": "outline", "description": "", "schema": {}},
                    {"name": "zoom", "description": "", "schema": {}},
                    {"name": "callgraph", "description": "", "schema": {}},
                    {"name": "bash", "description": "", "schema": {}},
                    {"name": "write", "description": "", "schema": {}}
                ]
            }]
        }]);
        let catalog = aft_tool_catalog_from_modules(modules.as_array().unwrap(), Path::new("/tmp"));
        let names: Vec<&str> = catalog
            .tools
            .iter()
            .filter_map(|t| t.get("name").and_then(Value::as_str))
            .collect();
        assert!(names.contains(&"search"), "{names:?}");
        assert!(names.contains(&"outline"), "{names:?}");
        assert!(names.contains(&"zoom"), "{names:?}");
        assert!(names.contains(&"callgraph"), "{names:?}");
        assert!(
            !names.contains(&"bash"),
            "mutating tools must stay excluded: {names:?}"
        );
        assert!(
            !names.contains(&"write"),
            "mutating tools must stay excluded: {names:?}"
        );
    }

#[tokio::test]
    async fn specimen_sequence_replay_drives_banked_merge_without_consult_terminalization() {
        let runtime = runtime();
        let consult_id = "ct-successor-specimen-replay";
        let consult = create_runtime_consult(&runtime, consult_id, &[]);
        let plan = json!({
            "schema": 1,
            "class": "AUDIT",
            "evidence_mode": "shared",
            "execution_mode": "vocabulary-restricted",
            "panel_spec": {"size": 4, "diversity": "none"},
            "gather": false,
        });
        runtime
            .store
            .record_executable_plan(consult_id, consult.phase_epoch, &plan.to_string(), 2)
            .unwrap();
        let members = (0..4)
            .map(|slot| {
                json!({
                    "routeKey": format!("mock/member-{slot}"),
                    "promptParams": {}
                })
            })
            .collect::<Vec<_>>();
        let connection = rusqlite::Connection::open(&runtime.core_ctx.sqlite_path).unwrap();
        connection
            .execute(
                "UPDATE consult SET phase='fanout',round=3,phase_epoch=8,fanout_started_at=3,updated_at=3 WHERE consult_id=?1",
                [consult_id],
            )
            .unwrap();
        connection
            .execute(
                "INSERT INTO panel_round (consult_id,round,panel_json,runner_up_json,admission_snapshot_ref,evidence_watermark,created_at) VALUES (?1,3,?2,'[]','successor-specimen',0,3)",
                rusqlite::params![consult_id, serde_json::to_string(&members).unwrap()],
            )
            .unwrap();
        drop(connection);

        let mut attempts = Vec::new();
        for slot in 0..4 {
            let subject = format!("slot{slot}:mock/member-{slot}");
            let input = PrepareLlmAttemptInput {
                attempt_id: format!("specimen-r3-slot{slot}-a1"),
                consult_id: consult_id.to_owned(),
                phase: ConsultPhase::Fanout,
                round: 3,
                subject_key: subject.clone(),
                attempt_n: 1,
                input_evidence_watermark: 0,
                payload_digest: payload_digest("{}").unwrap(),
                send_payload_json: "{}".to_owned(),
                registry_context_json: Some(
                    json!({"slot": slot, "member": members[slot]}).to_string(),
                ),
                session_id: format!("session-specimen-slot{slot}-a1"),
                send_id: format!("send-specimen-slot{slot}-a1"),
                next_action_at: 4,
            };
            runtime.store.prepare_llm_attempt(&input, 4).unwrap();
            runtime
                .store
                .transition_llm_attempt(
                    &input.attempt_id,
                    prefrontal_core::consult::AttemptTrigger::SendAcknowledged,
                    4,
                )
                .unwrap();
            attempts.push(input);
        }
        runtime
            .store
            .transition_llm_attempt(
                &attempts[0].attempt_id,
                prefrontal_core::consult::AttemptTrigger::ReplyRejected,
                5,
            )
            .unwrap();
        for input in attempts.iter().skip(1) {
            runtime
                .store
                .record_member_verdict(
                    &input.attempt_id,
                    &input.subject_key,
                    &json!({
                        "verdict_status": "final",
                        "based_on": "P3",
                        "claims": [],
                        "residual_gaps": [],
                        "narrative": "banked specimen reply"
                    })
                    .to_string(),
                    "{}",
                    5,
                )
                .unwrap();
        }

        let successor = PrepareLlmAttemptInput {
            attempt_id: "specimen-r3-slot0-a2".to_owned(),
            attempt_n: 2,
            session_id: "session-specimen-slot0-a2".to_owned(),
            send_id: "send-specimen-slot0-a2".to_owned(),
            ..attempts[0].clone()
        };
        runtime
            .store
            .create_successor(&attempts[0].attempt_id, &successor, false, 6)
            .unwrap()
            .expect("the first drive mints a2");
        runtime
            .store
            .create_successor(&attempts[0].attempt_id, &successor, false, 6)
            .unwrap()
            .expect("the concurrent stale drive replays a2 after a1 is superseded");
        rusqlite::Connection::open(&runtime.core_ctx.sqlite_path)
            .unwrap()
            .execute(
                "UPDATE llm_attempt SET state='canceled',settled_at=7,next_action_at=7,error_json='{\"code\":\"parent_terminal\"}' WHERE attempt_id=?1",
                [&successor.attempt_id],
            )
            .unwrap();

        let banked = runtime
            .store
            .get_consult_snapshot(consult_id)
            .unwrap()
            .unwrap();
        runtime
            .campaign.escalate_repeated_drive_failure(
                runtime.owned_campaign_ports(),
                consult_id,
                &banked,
                "store_invariant",
                "consult store: successor requires terminal predecessor",
            )
            .await;
        assert_eq!(
            runtime
                .store
                .get_consult(consult_id)
                .unwrap()
                .unwrap()
                .phase,
            LifecyclePhase::Fanout,
            "a bookkeeping refusal must park instead of destroying banked replies"
        );

        let banked = runtime
            .store
            .get_consult_snapshot(consult_id)
            .unwrap()
            .unwrap();
        assert!(runtime.campaign.drive_consult_fanout(runtime.owned_campaign_ports(), &banked).await.unwrap());
        let advanced = runtime.store.get_consult(consult_id).unwrap().unwrap();
        assert_eq!(advanced.phase, LifecyclePhase::Synthesize);
        assert_ne!(advanced.phase, LifecyclePhase::Failed);
        assert_eq!(banked.member_verdicts.len(), 3);
    }

#[tokio::test]
    async fn dead_member_uses_each_healthy_runner_up_without_discarding_survivors() {
        let recorder = Arc::new(FakeRouteCooldownRecorder::default());
        recorder
            .cooled_routes
            .lock()
            .unwrap()
            .insert("mock/cooled".to_owned());
        let runtime = runtime_with_cooldown_recorder(recorder);
        let consult = create_runtime_consult(&runtime, "ct-dead-runner-ups", &[]);
        let plan = json!({
            "schema": 1,
            "class": "AUDIT",
            "evidence_mode": "shared",
            "execution_mode": "vocabulary-restricted",
            "panel_spec": {"size": 2, "diversity": "none"},
            "gather": false,
        });
        runtime
            .store
            .record_executable_plan(
                &consult.consult_id,
                consult.phase_epoch,
                &plan.to_string(),
                now_ms(),
            )
            .unwrap();
        let members = json!([
            {"routeKey": "mock/dead", "promptParams": {}},
            {"routeKey": "mock/survivor", "promptParams": {}}
        ]);
        runtime
            .store
            .enter_fanout(
                ConsultPhase::Classify,
                consult.phase_epoch,
                &PanelRoundInput {
                    consult_id: consult.consult_id.clone(),
                    round: 0,
                    panel_json: members.to_string(),
                    runner_up_json: json!([
                        {"routeKey": "mock/cooled", "promptParams": {}},
                        {"routeKey": "mock/spare-1", "promptParams": {}},
                        {"routeKey": "mock/spare-2", "promptParams": {}}
                    ])
                    .to_string(),
                    admission_snapshot_ref: "test".to_owned(),
                    shortfall_json: None,
                    selection_meta_json: None,
                },
                now_ms(),
            )
            .unwrap();
        for (slot, route) in [(0, "mock/dead"), (1, "mock/survivor")] {
            let input = PrepareLlmAttemptInput {
                attempt_id: format!("attempt-slot-{slot}"),
                consult_id: consult.consult_id.clone(),
                phase: ConsultPhase::Fanout,
                round: 0,
                subject_key: format!("slot{slot}:{route}"),
                attempt_n: 1,
                input_evidence_watermark: 0,
                payload_digest: payload_digest("{}").unwrap(),
                send_payload_json: "{}".to_owned(),
                registry_context_json: Some(
                    json!({"slot": slot, "member": {"routeKey": route, "promptParams": {}}})
                        .to_string(),
                ),
                session_id: format!("session-slot-{slot}"),
                send_id: format!("send-slot-{slot}"),
                next_action_at: now_ms(),
            };
            runtime.store.prepare_llm_attempt(&input, now_ms()).unwrap();
            runtime
                .store
                .transition_llm_attempt(
                    &input.attempt_id,
                    prefrontal_core::consult::AttemptTrigger::SendAcknowledged,
                    now_ms(),
                )
                .unwrap();
        }
        runtime
            .store
            .begin_canceling(&runtime.store.get_llm_attempt("attempt-slot-0").unwrap().unwrap(), now_ms())
            .unwrap();
        runtime
            .store
            .mark_cancel_attempted("attempt-slot-0", now_ms(), now_ms(), now_ms())
            .unwrap();
        runtime
            .store
            .settle_canceling("attempt-slot-0", ProbeDisposition::Unknown, now_ms())
            .unwrap();
        runtime
            .store
            .record_member_verdict(
                "attempt-slot-1",
                "slot1:mock/survivor",
                &json!({"dead_member": false, "verdict_status": "final"}).to_string(),
                "{}",
                now_ms(),
            )
            .unwrap();

        let snapshot = runtime
            .store
            .get_consult_snapshot(&consult.consult_id)
            .unwrap()
            .unwrap();
        runtime.campaign.drive_consult_fanout(runtime.owned_campaign_ports(), &snapshot).await.unwrap();
        let first_spare = runtime
            .store
            .get_llm_attempt(&consult_attempt_id(
                "ct-dead-runner-ups",
                ConsultPhase::Fanout,
                0,
                "slot0:mock/spare-1",
                1,
            ))
            .unwrap()
            .unwrap();
        assert_eq!(first_spare.state, LlmAttemptState::Prepared);
        runtime
            .store
            .begin_canceling(&first_spare, now_ms())
            .unwrap();
        runtime
            .store
            .mark_cancel_attempted(&first_spare.attempt_id, now_ms(), now_ms(), now_ms())
            .unwrap();
        runtime
            .store
            .settle_canceling(&first_spare.attempt_id, ProbeDisposition::Unknown, now_ms())
            .unwrap();

        let snapshot = runtime
            .store
            .get_consult_snapshot(&consult.consult_id)
            .unwrap()
            .unwrap();
        runtime.campaign.drive_consult_fanout(runtime.owned_campaign_ports(), &snapshot).await.unwrap();
        assert!(runtime
            .store
            .get_llm_attempt(&consult_attempt_id(
                "ct-dead-runner-ups",
                ConsultPhase::Fanout,
                0,
                "slot0:mock/spare-2",
                1,
            ))
            .unwrap()
            .is_some());
        let live = runtime
            .store
            .get_consult(&consult.consult_id)
            .unwrap()
            .unwrap();
        assert_eq!(live.phase, LifecyclePhase::Fanout);
    }

#[tokio::test]
    async fn canceling_past_grace_with_completed_substrate_run_resolves_and_mints_successor_in_one_drive_pass(
    ) {
        let runtime = runtime();
        let now = now_ms();
        seed_canceling_attempt_for_sweep(
            &runtime,
            "ct-cancel-grace-completed",
            "attempt-cancel-grace-completed",
            now - CONSULT_CANCEL_GRACE_MS - 1_000,
            Some(now - 1),
            true,
            2,
            now,
        );
        install_cancel_probe_script(
            &runtime,
            Some(LlmRunnerLineageRunState::Completed),
            None,
            now,
        );

        runtime.campaign.drive_consult(runtime.owned_campaign_ports(), "ct-cancel-grace-completed").await;

        let snapshot = runtime
            .store
            .get_consult_snapshot("ct-cancel-grace-completed")
            .unwrap()
            .unwrap();
        let predecessor = snapshot
            .attempts
            .iter()
            .find(|attempt| attempt.attempt_id == "attempt-cancel-grace-completed")
            .unwrap();
        assert_eq!(predecessor.state, LlmAttemptState::Superseded);
        let error: Value =
            serde_json::from_str(predecessor.error_json.as_deref().unwrap()).unwrap();
        assert_eq!(
            error["code"],
            "cancel_grace_terminal_without_result_superseded"
        );
        assert!(snapshot.attempts.iter().any(|attempt| {
            attempt.attempt_id != predecessor.attempt_id
                && attempt.attempt_n == predecessor.attempt_n
                && attempt.state == LlmAttemptState::Prepared
        }));
    }

/// A grace replacement re-sends the FROZEN payload; when the provider has already
    /// refused that payload as `permanent` (a 400 on the request shape), replaying
    /// it can only produce the same refusal and postpone recovery. A permanent
    /// refusal must fail the attempt into the phase ladder (which reroutes or
    /// terminalizes) instead of minting a same-strike replacement.
    #[tokio::test]
    async fn canceling_past_grace_with_permanent_provider_refusal_fails_instead_of_replaying() {
        let runtime = runtime();
        let now = now_ms();
        seed_canceling_attempt_for_sweep(
            &runtime,
            "ct-cancel-grace-permanent",
            "attempt-cancel-grace-permanent",
            now - CONSULT_CANCEL_GRACE_MS - 1_000,
            Some(now - 1),
            true,
            2,
            now,
        );
        // The harvest recorded the provider's own verdict on the attempt before the cancel.
        runtime
            .store
            .record_attempt_error(
                "attempt-cancel-grace-permanent",
                &json!({
                    "code": "confirmed_terminal_no_output",
                    "provider": {
                        "class": "permanent",
                        "message": "400: max_tokens: 131072 > 128000, which is the maximum allowed"
                    }
                })
                .to_string(),
                now,
            )
            .unwrap();
        install_cancel_probe_script(
            &runtime,
            Some(LlmRunnerLineageRunState::Completed),
            None,
            now,
        );

        runtime.campaign.drive_consult(runtime.owned_campaign_ports(), "ct-cancel-grace-permanent").await;

        let snapshot = runtime
            .store
            .get_consult_snapshot("ct-cancel-grace-permanent")
            .unwrap()
            .unwrap();
        let predecessor = snapshot
            .attempts
            .iter()
            .find(|attempt| attempt.attempt_id == "attempt-cancel-grace-permanent")
            .unwrap();
        assert_eq!(
            predecessor.state,
            LlmAttemptState::Failed,
            "a permanent provider refusal fails the attempt; it is never superseded by a same-payload replacement"
        );
        assert!(
            !snapshot
                .attempts
                .iter()
                .any(|attempt| attempt.attempt_id.ends_with("-grace-replacement-1")),
            "no grace replacement may be minted from a payload the provider already refused"
        );
    }

/// A replacement created under a terminal-without-result expiry must re-enter
    /// the phase ladder if the same frozen payload finishes without a result again.
    #[tokio::test]
    async fn second_terminal_grace_expiry_on_the_same_payload_reenters_the_ladder() {
        let runtime = runtime();
        let now = now_ms();
        seed_canceling_attempt_for_sweep(
            &runtime,
            "ct-cancel-grace-replay",
            "attempt-cancel-grace-replay",
            now - CONSULT_CANCEL_GRACE_MS - 1_000,
            Some(now - 1),
            true,
            2,
            now,
        );
        install_cancel_probe_script(
            &runtime,
            Some(LlmRunnerLineageRunState::Completed),
            None,
            now,
        );

        let snapshot = runtime.store.get_consult_snapshot("ct-cancel-grace-replay").unwrap().unwrap();
        let replacement = runtime.campaign.resolve_canceling_after_grace(
            runtime.campaign_ports(),
            &snapshot.consult, &snapshot.attempts[0],
            r#"{"code":"cancel_grace_terminal_without_result_superseded"}"#,
            now - CONSULT_CANCEL_GRACE_MS - 500,
        ).unwrap().unwrap();
        runtime.store.begin_canceling(&runtime.store.get_llm_attempt(&replacement.attempt_id).unwrap().unwrap(), now - CONSULT_CANCEL_GRACE_MS - 100).unwrap();
        runtime.store.mark_cancel_attempted(&replacement.attempt_id, now - 1, now - 1, now).unwrap();
        runtime.campaign.drive_consult(runtime.owned_campaign_ports(), "ct-cancel-grace-replay").await;

        let snapshot = runtime
            .store
            .get_consult_snapshot("ct-cancel-grace-replay")
            .unwrap()
            .unwrap();
        let predecessor = snapshot
            .attempts
            .iter()
            .find(|attempt| attempt.attempt_id == "attempt-cancel-grace-replay-grace-replacement-1")
            .unwrap();
        assert_eq!(
            predecessor.state,
            LlmAttemptState::Failed,
            "the second terminal-without-result expiry fails into the ladder"
        );
        assert!(
            !snapshot
                .attempts
                .iter()
                .any(|attempt| attempt.attempt_id.ends_with("-grace-replacement-2")),
            "no third replay of the same frozen payload"
        );
    }

#[tokio::test]
    async fn canceling_attempt_within_grace_is_untouched() {
        let runtime = runtime();
        let now = now_ms();
        let grace_at = now + CONSULT_CANCEL_GRACE_MS;
        seed_canceling_attempt_for_sweep(
            &runtime,
            "ct-cancel-within-grace",
            "attempt-cancel-within-grace",
            now - 1_000,
            Some(grace_at),
            true,
            1,
            now,
        );
        runtime
            .store
            .reschedule_llm_attempt("attempt-cancel-within-grace", now, now)
            .unwrap();
        install_cancel_probe_script(
            &runtime,
            Some(LlmRunnerLineageRunState::Completed),
            None,
            now,
        );

        runtime.campaign.drive_consult(runtime.owned_campaign_ports(), "ct-cancel-within-grace").await;

        let snapshot = runtime
            .store
            .get_consult_snapshot("ct-cancel-within-grace")
            .unwrap()
            .unwrap();
        assert_eq!(snapshot.attempts.len(), 1);
        assert_eq!(snapshot.attempts[0].state, LlmAttemptState::Canceling);
        assert_eq!(snapshot.attempts[0].cancel_grace_at, Some(grace_at));
        assert!(snapshot.attempts[0].settled_at.is_none());
        assert!(snapshot.attempts[0].error_json.is_none());
    }

#[tokio::test]
    async fn mutation_proof_cadence_supersedes_unstamped_canceling_orphan_without_a_strike() {
        let recorder = Arc::new(FakeRouteCooldownRecorder::default());
        *recorder
            .select_result
            .lock()
            .expect("select result poisoned") =
            Some(Ok(crate::routing_cooldown::RouteSelectResult { decision_surface: crate::routing_cooldown::DecisionSurface::Legacy,
                selected: crate::routing_cooldown::SelectedRoute {
                    model: json!({}),
                    route_key: "mock/successor".to_string(),
                    capacity_key: String::new(),
                    prompt_params: json!({}),
                },
                decision_id: "canceling-orphan-test".to_string(),
            }));
        let runtime = runtime_with_cooldown_recorder(recorder);
        let now = now_ms();
        seed_canceling_attempt_for_sweep(
            &runtime,
            "ct-canceling-orphan",
            "attempt-canceling-orphan",
            now - CANCELING_ORPHAN_GRACE_MS - 1_000,
            None,
            false,
            3,
            now,
        );
        seed_canceling_attempt_for_sweep(
            &runtime,
            "ct-canceling-sent",
            "attempt-canceling-sent",
            now - 1_000,
            Some(now + CONSULT_CANCEL_GRACE_MS),
            true,
            1,
            now,
        );
        // The substrate answers "no indexed run" for the orphan (an unreachable
        // substrate is no longer read as absence: the sweep defers on it) and
        // does not acknowledge sends, so the replacement stays prepared.
        *runtime.campaign.consult_probe_script.lock().unwrap() = Some(ConsultProbeScript {
            send_acknowledged: false,
            status: LlmRunnerStatusSnapshot {
                state: None,
                reason: None,
                error: None,
                usage: None,
                ..Default::default()
            },
            read: LlmRunnerReadSnapshot {
                messages: Vec::new(),
                lineage_state: LlmRunnerLineageState {
                    last_run_id: None,
                    pause_reason: None,
                    state: None,
                    reason: None,
                    error: None,
                    usage: None,
                },
            },
        });
        assert!(runtime.campaign.run_consult_recovery(runtime.owned_campaign_ports()).await.1 >= 1);

        let orphan = runtime
            .store
            .get_llm_attempt("attempt-canceling-orphan")
            .unwrap()
            .unwrap();
        assert_eq!(orphan.state, LlmAttemptState::Superseded);
        assert_eq!(
            orphan.attempt_n, 3,
            "the final model strike remains unspent"
        );
        let error: Value = serde_json::from_str(orphan.error_json.as_deref().unwrap()).unwrap();
        assert_eq!(
            error.get("code").and_then(Value::as_str),
            Some("canceling_orphan_reaped")
        );
        let message = error.get("message").and_then(Value::as_str).unwrap();
        let age_seconds = message
            .strip_prefix("canceling attempt superseded after ")
            .and_then(|rest| rest.split_once('s'))
            .and_then(|(age, _)| age.parse::<i64>().ok())
            .unwrap();
        assert!(age_seconds >= 300, "{message}");
        assert!(message.contains("no send stamp recorded"), "{message}");
        let snapshot = runtime
            .store
            .get_consult_snapshot("ct-canceling-orphan")
            .unwrap()
            .unwrap();
        assert!(snapshot.attempts.iter().any(|attempt| {
            attempt.attempt_id != orphan.attempt_id
                && attempt.attempt_n == orphan.attempt_n
                && attempt.state == LlmAttemptState::Prepared
                && attempt.sent_at.is_none()
        }));
        assert!(!snapshot.attempts.iter().any(|attempt| matches!(
            attempt.state,
            LlmAttemptState::Failed | LlmAttemptState::Dead
        )));

        let sent = runtime
            .store
            .get_llm_attempt("attempt-canceling-sent")
            .unwrap()
            .unwrap();
        assert_eq!(sent.state, LlmAttemptState::Canceling);
        assert!(sent.sent_at.is_some());
    }

#[tokio::test]
    async fn canceling_orphan_sweep_defers_when_the_substrate_cannot_be_read() {
        // No consumer is reachable in this fixture. The sweep used to read that
        // as "no live run" and supersede the orphan; an unreadable substrate is
        // uncertainty, so the orphan keeps its state for the next pass.
        let runtime = runtime();
        let now = now_ms();
        seed_canceling_attempt_for_sweep(
            &runtime,
            "ct-canceling-orphan-unread",
            "attempt-canceling-orphan-unread",
            now - CANCELING_ORPHAN_GRACE_MS - 1_000,
            None,
            false,
            3,
            now,
        );
        runtime.campaign.run_consult_recovery(runtime.owned_campaign_ports()).await;
        let orphan = runtime
            .store
            .get_llm_attempt("attempt-canceling-orphan-unread")
            .unwrap()
            .unwrap();
        assert_eq!(orphan.state, LlmAttemptState::Canceling);
        let snapshot = runtime
            .store
            .get_consult_snapshot("ct-canceling-orphan-unread")
            .unwrap()
            .unwrap();
        assert_eq!(snapshot.attempts.len(), 1, "no replacement is minted on uncertainty");
    }

#[tokio::test]
    async fn cancel_grace_resolution_is_supersede_not_fail_and_does_not_advance_strike() {
        let runtime = runtime();
        let now = now_ms();
        seed_canceling_attempt_for_sweep(
            &runtime,
            "ct-cancel-grace-doctrine",
            "attempt-cancel-grace-doctrine",
            now - CONSULT_CANCEL_GRACE_MS - 1_000,
            Some(now - 1),
            true,
            3,
            now,
        );
        install_cancel_probe_script(&runtime, None, None, now);

        runtime.campaign.drive_consult(runtime.owned_campaign_ports(), "ct-cancel-grace-doctrine").await;

        let snapshot = runtime
            .store
            .get_consult_snapshot("ct-cancel-grace-doctrine")
            .unwrap()
            .unwrap();
        let predecessor = snapshot
            .attempts
            .iter()
            .find(|attempt| attempt.attempt_id == "attempt-cancel-grace-doctrine")
            .unwrap();
        assert_eq!(predecessor.state, LlmAttemptState::Superseded);
        assert_eq!(predecessor.attempt_n, 3);
        assert!(snapshot.attempts.iter().any(|attempt| {
            attempt.attempt_id != predecessor.attempt_id && attempt.attempt_n == 3
        }));
        assert!(!snapshot.attempts.iter().any(|attempt| {
            attempt.attempt_n > 3
                || matches!(
                    attempt.state,
                    LlmAttemptState::Failed | LlmAttemptState::Dead
                )
        }));
    }

#[tokio::test]
    async fn consult_classify_advances_after_cancel_grace_remint() {
        let recorder = Arc::new(FakeRouteCooldownRecorder::default());
        *recorder.panel_select_result.lock().unwrap() =
            Some(Ok(crate::routing_cooldown::RouteSelectPanelResult {
                members: vec![PanelMember {
                    seat_variant: None,
                    context_window: None,
                    route_key: "mock/member-0".to_string(),
                    prompt_params: json!({}),
                    family: Some("family-0".to_string()),
                    temperature: None,
                    max_output_tokens: None,
                }],
                runner_up: Vec::new(),
                shortfall: None,
                policy: None,
                decision_id: "cancel-grace-panel".to_string(),
            }));
        let runtime = runtime_with_cooldown_recorder(recorder);
        let now = now_ms();
        seed_canceling_attempt_for_sweep(
            &runtime,
            "ct-cancel-grace-advance",
            "attempt-cancel-grace-advance",
            now - CONSULT_CANCEL_GRACE_MS - 1_000,
            Some(now - 1),
            true,
            1,
            now,
        );
        install_cancel_probe_script(
            &runtime,
            Some(LlmRunnerLineageRunState::Completed),
            None,
            now,
        );
        runtime.campaign.drive_consult(runtime.owned_campaign_ports(), "ct-cancel-grace-advance").await;
        let replacement = runtime
            .store
            .get_consult_snapshot("ct-cancel-grace-advance")
            .unwrap()
            .unwrap()
            .attempts
            .into_iter()
            .find(|attempt| attempt.attempt_id != "attempt-cancel-grace-advance")
            .expect("grace resolution must mint the classify successor atomically");
        runtime
            .store
            .transition_llm_attempt(
                &replacement.attempt_id,
                prefrontal_core::consult::AttemptTrigger::SendAcknowledged,
                now + 1,
            )
            .unwrap();
        runtime
            .store
            .record_classify_result(
                &replacement.attempt_id,
                Some(&verdict_classification_reply()),
                None,
                false,
                now + 2,
            )
            .unwrap();
        *runtime.campaign.consult_probe_script.lock().unwrap() = None;

        runtime.campaign.drive_consult(runtime.owned_campaign_ports(), "ct-cancel-grace-advance").await;

        assert_eq!(
            runtime
                .store
                .get_consult("ct-cancel-grace-advance")
                .unwrap()
                .unwrap()
                .phase,
            LifecyclePhase::Fanout
        );
    }

#[tokio::test]
    async fn canceling_past_grace_adopts_completed_substrate_result_when_valid() {
        let runtime = runtime();
        let now = now_ms();
        seed_canceling_attempt_for_sweep(
            &runtime,
            "ct-cancel-grace-late-result",
            "attempt-cancel-grace-late-result",
            now - CONSULT_CANCEL_GRACE_MS - 1_000,
            Some(now - 1),
            true,
            1,
            now,
        );
        install_cancel_probe_script(
            &runtime,
            Some(LlmRunnerLineageRunState::Completed),
            Some(&verdict_classification_reply()),
            now,
        );
        let attempt = runtime
            .store
            .get_llm_attempt("attempt-cancel-grace-late-result")
            .unwrap()
            .unwrap();

        assert!(runtime.campaign.drive_canceling_consult_attempt(runtime.owned_campaign_ports(), &attempt, now).await);

        let snapshot = runtime
            .store
            .get_consult_snapshot("ct-cancel-grace-late-result")
            .unwrap()
            .unwrap();
        assert_eq!(snapshot.attempts.len(), 1);
        assert_eq!(snapshot.attempts[0].state, LlmAttemptState::Replied);
    }

#[test]
    fn aggregator_prompt_requires_detail_even_when_producer_has_no_prose() {
        assert!(crate::spec::campaign::embedded_role_prefix("spec.aggregator")
            .contains("detail is required even when there is nothing to add"));
        let cache_key =
            crate::persona::role::cache_identity::current_aggregator_campaign_cache_key();
        assert!(cache_key.contains(&crate::persona::role::contract::contract_hash(
            "spec.aggregator"
        )));
    }

    };
}

campaign_scaffolding_manager_tests_items!();

macro_rules! campaign_scaffolding_top_test_modules {
    () => {

#[cfg(test)]
pub(crate) mod runtime_behavior_tests {
    use std::collections::{BTreeMap, BTreeSet};
    use std::path::{Path, PathBuf};
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;
    use crate::work_view_render;
    use crate::clock::now_ms;
    use crate::consult::reply_contracts::{
        ClassifiedPlan, parse_consult_json, validate_classified_plan, validate_member_verdict,
    };
    use crate::core_config::global_config_path as global_prefrontal_config_path;
    use crate::gather_evidence::ConsultGatherRegistryContext;
    use crate::llm_runner_consumer::{
        LlmRunnerLineageRunState, LlmRunnerLineageState, LlmRunnerReadSnapshot,
        LlmRunnerStatusSnapshot,
    };
        use crate::llm_runner_consumer::provider_message::spec_merge_last_attempt_error;
use crate::manager_runtime::{HealthStoreSnapshot, ManagerRuntime, route_metadata_json, routing_select_input, SPEC_DRAFT_MAX_BYTES, SPEC_REFIRE_RULINGS_SECTION};
    use prefrontal_campaign::campaign::scaffolding::{campaign_lease_owner, DriveFailureClass, sha256_bytes, spec_slice_plan_execution};
    use prefrontal_campaign::consult::query_items::attempt_error_code;
    use prefrontal_campaign::consult::runtime::{ATHENA_EVIDENCE_INCLUDE_LIMIT, AthenaConsultParams, AthenaEvidenceParams, attempt_reply_repair_marker, attempt_runner_continuation_marker, canonical_panel_attempts, capture_consult_scripted_sends_for_test, classify_drive_failure, classify_drive_failure_for_kind, ClassifyHarvest, consult_attempt_id, consult_attempt_row, consult_cache_value_for_attempt, CONSULT_EVENT_BACKSTOP_MS, consult_list_row, consult_notify_digest, consult_output_directory, consult_panel_refusal_notice, consult_result_json, consult_review_delivery, consult_review_shortfall, consult_route_outcome_for_terminal, consult_scripted_send_tripwire_for_test, consult_synthesizer_pin, consult_terminal_label, ConsultReviewDelivery, decoded_member_verdicts, delivered_verdict_seat_count, earliest_panel_reset, freeze_evidence_includes, freeze_foreign_evidence, frozen_panel_of_one, frozen_synthesizer_pin, gather_provenance_view, get_consult_cache_value_for_kind, member_request_inputs, minimum_surviving_breadth, missing_model_review_reason, panel_notice_reset, panel_seating_from_plan_and_round, panel_seating_from_snapshot_round, panel_seating_summary, panel_seating_summary_with_delivery, panel_selection_review_reason, panel_shortfall_text, PanelSeatingSummary, partition_has_material, partition_parent_report_header, partition_parent_terminal_outcome, partition_review_shortfall, permanent_attempt_error_label, provider_error_is_permanent, published_consult_output_path, qualify_executable_plan, recorded_include_token_estimate, render_consult_markdown, repair_frozen_route_dependent_payload, ReplyRepairKind, ReplyRepairRefusal, seat_phase, seed_frozen_include_evidence, seeded_envelope_from_plan_view, SelectedSuccessorRoute, successful_member_retry_reasons, take_consult_scripted_sends_for_test, take_failed_attempt_writes_for_test, write_consult_output};
    use prefrontal_campaign::consult::service_items::{consult_attempt_session_bind, ConsultProbeScript, EvidenceIncludeRecord, PreparedEvidenceSnapshot};
    use prefrontal_campaign::gather_evidence::runtime::{consult_gather_context_json, estimate_tokens, evidence_drift_context, git_head_for_directory, render_consult_evidence_package, spec_starved_gather_attempts};
    use prefrontal_campaign::spec::runtime::{aggregator_finding_restated_member_id, AGGREGATOR_FOLD_BYTES_CONTEXT_KEY, append_request_notes_with_budget, assemble_spec_refire_draft, campaign_normative_rulings, EMPTY_AVAILABLE_MODELS_REASON, ensure_spec_refire_required_sections, evidence_reused_from_prompt, fence_overlaps_read_only_path, FOLD_OVER_BUDGET, fold_over_budget_error_json, fold_over_budget_instruction, fold_refire_ruling_sources, fold_spec_refire_open_questions, frozen_attempt_route_key, frozen_attempt_route_key_from_payload, GATHER_NONE_SUCCEEDED_TRIGGER, hold_fold_without_gather, inventory_prose_slice_count, mint_citation_park_ask_id, mint_fence_citation_overlap_refusal, mint_fence_citation_overlap_refusal_with_read_only, open_question_item_is_live, owner_loop_answer_outcome, OwnerLoopBoundaryAction, OwnerLoopParkDrive, parse_spec_ruling_file_parts, partition_fence_claim_citations, phase_attempts, prose_slice_plan_divergence_finding, publish_folded_spec, read_spec_ruling_file_parts, recover_spec_aggregator_details, render_spec_evidence_snapshot, render_spec_findings, render_spec_lost_detail_report, request_rejection_notes, slice_plan_absent_ask_id, slice_plan_reask_attempts, slice_plan_rejection_ask_id, SliceWorkerRouteInput, SliceWorkerRouting, spec_aggregator_prompt, spec_aggregator_prompt_messages, spec_aggregator_reply_field_list, spec_aggregator_reply_field_list_section, spec_aggregator_send_prompt, SPEC_AGGREGATOR_VOLATILE_BOUNDARY, SPEC_CHAIR_SUPPLY_CORRECTION_INVALID_CODE, spec_chair_supply_only_correction, SPEC_CHAIR_SUPPLY_REASK_CODE, spec_counted_body_bytes, SPEC_DISPATCH_CHECK_AFTER_CURRENT_READ, spec_dispatch_intent_has_retry, spec_document_from_draft, spec_document_sections_from_draft, spec_failure_notify_digest, spec_fold_budget_action, spec_fold_shrink_suppression_log_line, spec_fold_suppression_log_line, spec_indicted_unrevised_sections, spec_is_mint_only_refire, spec_member_failure_is_retryable, spec_member_prompt, spec_member_slot, spec_merge_chair_supply_correction, spec_merge_exhausted_park_ask_id, spec_merge_reply_continuation_claimed, SPEC_MERGE_REPLY_CONTINUATION_HEADER, SPEC_MERGE_REPLY_CONTINUATION_KEY, spec_merge_reply_continuation_payload, spec_merge_request_is_permanently_refused, spec_mint_only_aggregator_prompt, SPEC_MINT_ONLY_AGGREGATOR_SUBJECT, spec_mint_only_variant_from_source, spec_mint_only_owner_decision, spec_missing_detail_ask_id, spec_normative_rulings_prompt_block, spec_owner_loop_ask_id, spec_refire_copies_source_evidence, spec_refire_live_open_questions, spec_refire_rulings, spec_refire_source_document, spec_refire_source_is_eligible, SPEC_RULING_APPLICATION_MARKER, spec_ruling_application_move_check, spec_ruling_application_park_ask_id, SPEC_RULING_APPLICATION_PENDING_STATUS, spec_ruling_application_report_path, spec_ruling_application_rulings, spec_ruling_application_sections_for_plan, spec_ruling_demands_change, spec_ruling_items, spec_ruling_plan, spec_ruling_reconciliation_report, SPEC_RULING_SLICE_PLAN_ONLY_DISPOSITION, spec_ruling_targets_only_slice_plan, SPEC_RULING_WITHDRAWAL_TRIGGER, spec_section_references, spec_sections_changed_since_round_one, spec_shrink_recovery_prompt, spec_slice_plan_execution_and_composition_prompt, spec_slice_plan_reask_prompt, SPEC_SLICE_PLAN_REASK_SUBJECT, spec_slice_plan_rejected_reask_prompt, spec_slice_plan_rejection_recovery_prompt, spec_unapplied_ruling_ticketed_sections, SpecChairRulingCounts, SpecFoldBudgetAction, SpecRefireMode, stored_spec_document, take_spec_merge_reply_continuation_sends_for_test, take_spec_ruling_accept_refusals_for_test, validate_spec_draft, validate_spec_draft_snapshot_for_fire, write_spec_refire_draft};
    use crate::manager_runtime::tests::{runtime, runtime_with_cooldown_recorder, runtime_with_seated_panel};
    use crate::manager_runtime::work_delivery_items::environment_fault_reason;
    use crate::manager_runtime::work_prompt_items::model_key_from_json;
    use crate::op_error::ManagerOpError;
    use crate::runtime_tests::lifecycle::task_lifecycle::script_broca_masons;
    use crate::routing_cooldown::{
        CompletionKind, PanelMember, RouteCooldownRecorder, RouteCooldownUpdate,
        RouteModelFact, RouteSelectInput,
    };
    use crate::routing_wire::RouteOutcome;
    use crate::runtime_tests::consult_worktree::consult::{
        create_runtime_consult, FakeRouteCooldownRecorder,
    };
    use crate::runtime_tests::lifecycle::task_lifecycle::record_bound_manager_task;
    use crate::runtime_tests::spec_campaign::campaign_scaffolding::campaign_plan_test_repository;
    use crate::runtime_tests::spec_campaign::gather_evidence::init_git_repo;
    use crate::spec::emit_section_tool_budget;
    use crate::spec::panel_carry::member_slot_index as member_slot;
    use crate::spec::slice_evidence::spec_section_key;
    use crate::system_reminder::system_reminder;
    use crate::text_bounds::truncate_utf8_bytes;
    use crate::worktree::task_checkout::parse_worktree;
    use prefrontal_core::MODULE_ID as PREFRONTAL_MODULE_ID;
    use prefrontal_core::ask::store::AskStore;
    use prefrontal_core::ask::types::{
        AskAnswerKind, AskRecipientKind, AskSilencePolicy, PersistAnswerResult, RecordAskInput,
        SilencePolicyMode,
    };
    use prefrontal_core::campaign::{
        cluster_blocking_findings, ConvergenceAssessment, normative_ruling_ticketed_sections,
        SLICE_PLAN_ABSENT, SlicePlanAbsent, SlicePlanRejected, SlicePlanRejectionClass,
        SPEC_AGGREGATOR_REPLY_SCHEMA_V1, SPEC_DRAFT_REQUIRED_SECTIONS,
        SPEC_MEMBER_REPLY_SCHEMA_V1, SpecAggregatorReply, SpecDocument, SpecFinding,
        SpecFindingCategory, SpecMemberReply, SpecMintPolicy, SpecNormativeRuling,
        SpecPlanCaps, SpecShrinkSuppression, SpecSlicePlan,
        validate_slice_plan_with_execution_and_append_only_files, Verdict,
    };
    use prefrontal_core::campaign::store::CampaignStore;
    use prefrontal_core::campaign::types::{
        CampaignPhase, CampaignRecord, MutationOutcome, ParkSpecMintPendingInput,
        SpecHoldingReason, SpecRoundRecord,
    };
    use prefrontal_core::consult::{
        assess_synthesis, evidence_record_to_unit, LifecyclePhase, lower_requests,
        PartitionPlanningDecision, payload_digest,
    };
    use prefrontal_core::consult::store::{ConsultStore, SpecValidationStore};
    use prefrontal_core::consult::types::{
        CONSERVATIVE_REQUESTED_PLAN_JSON, ConsultCasOutcome, ConsultClass, ConsultKind,
        ConsultPhase, ConsultRole, ConsultSnapshot, CreatePartitionChildInput,
        EvidenceRequestType, FenceOutcome, LlmAttemptRecord, LlmAttemptState, LoweringContext,
        MemberVerdict, MergeRoundInput, PanelRoundInput, PanelRoundRecord,
        PartitionCreateOutcome, PrepareLlmAttemptInput, PromotionOutcome,
        RequestExecutionInput, RequestKind, ResolvedRequest, ResolvedRequestKind,
        SpecDraftSnapshot,
    };
    use prefrontal_core::effects::store::EffectStore;
    use prefrontal_core::effects::types::EffectStatus;
    use prefrontal_core::evidence::types::{EvidencePayload, EvidenceUnit};
    use prefrontal_core::manager::WorkerSubstrate;
    use prefrontal_core::manager::canonical::{CanonicalMessage, CanonicalPart};
    use prefrontal_core::manager::store::{
    ManagerTaskStore, TaskCasOutcome, TaskStateUpdate,
    };
    use prefrontal_core::manager::task_record::RecordTaskInput;
    use prefrontal_core::work_graph::store::WorkGraphStore;
    use prefrontal_core::work_graph::types::{
        ClaimDispatchInput, ClaimDispatchSuccessorInput, dispatch_intent_id, dispatch_task_id,
        DispatchIntentState, ENVIRONMENT_FAULT_REPROBE_MS, MAX_DISPATCH_ATTEMPTS,
        MintGraphInput, MintSliceInput, RigorLevel, WorkDispatchIntent, WorkItemStatus,
    };
    use prefrontal_core_store::{
        dev_descriptor, InsertSpecDecisionInput, SPEC_RULING_APPLICATION_SUBJECT,
        SpecDecisionKind, SpecDecisionVerdict, SpecRulingApplicationSettle,
    };
    use prefrontal_core_store::work_graph_fixtures::spec_test::SeedSpecCampaign;
    use prefrontal_process::Command;
    use serde_json::{json, Value};
    use sha2::Digest;

    crate::runtime_tests::consult_worktree::consult_manager_runtime_behavior_tests_items!();

    fn runtime_for_health() -> Arc<ManagerRuntime> {
        let scratch = prefrontal_test_support::ScratchDir::new("alfonso-health-snap");
        let dir = scratch.path().to_path_buf();
        let desc = dev_descriptor(
            "alfonso-health-snap-test",
            dir.join("store.db").to_string_lossy().to_string(),
        );
        let store = Arc::new(
            prefrontal_core_store::open_migrated_for_tests(&desc)
                .expect("open store")
                .with_test_scratch(scratch),
        );
        Arc::new(ManagerRuntime::new_for_tests(
            store,
            dir.join("conn.json"),
            dir.join("store.db"),
            dir,
        ))
    }

    fn seeded_spec_status_row(id: &str, display_name: Option<&str>) -> Value {
        let runtime = runtime();
        let consult = create_runtime_consult(&runtime, id, &[]);
        if let Some(name) = display_name {
            use prefrontal_core_store::agent_registry::{AgentResidence, AgentRole, CreateAgentRow, ResidenceHarness, ResidenceState};
            let machine = runtime.store.ensure_local_machine_binding().unwrap();
            runtime.store.create_agent_row(&CreateAgentRow {
                name: name.into(), tag: "spec caller".into(), role: AgentRole::Head,
                project_id: Some("spec-caller-project".into()), workspace_id: None, persona_ref: None,
                residence: AgentResidence {
                    machine_id: machine.machine_id, harness: ResidenceHarness::OpenCode,
                    address_json: json!({"version":1,"server":"test","session":"parent"}).to_string(),
                    epoch: 1, state: ResidenceState::Live,
                },
                created_at_ms: 1,
            }).unwrap();
        }
        let conn = rusqlite::Connection::open(&runtime.core_ctx.sqlite_path).unwrap();
        conn.execute(
            "UPDATE consult SET consult_kind = 'spec', caller_harness = 'opencode', phase = 'dispatch' WHERE consult_id = ?1",
            rusqlite::params![consult.consult_id],
        )
        .unwrap();
        runtime
            .campaign.spec
            .status(runtime.as_ref(), json!({ "consultId": id }))
            .unwrap()["consults"][0]
            .clone()
    }

    crate::runtime_tests::spec_campaign::spec::spec_manager_runtime_behavior_tests_items!();

    fn seed_spec_synthesize_with_null_plan(
        runtime: &ManagerRuntime,
        campaign_id: &str,
        now: i64,
        fold_findings: &str,
        fold_document: &str,
    ) {
        create_test_campaign(runtime, campaign_id, now);
        let aggregator_id = format!("{campaign_id}:merge:0:spec-aggregator:1");
        let conn = rusqlite::Connection::open(&runtime.core_ctx.sqlite_path).unwrap();
        conn.execute(
            "UPDATE consult SET consult_kind='spec',phase='synthesize',round=-1,phase_epoch=4 WHERE consult_id=?1",
            rusqlite::params![campaign_id],
        )
        .unwrap();
        conn.execute(
            "UPDATE campaign SET phase='synthesize',round_cursor=-1,phase_epoch=4,spec_rounds_used=7,spec_document_json=?2 WHERE campaign_id=?1",
            rusqlite::params![campaign_id, fold_document],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO spec_round (campaign_id,round,finding_counts_json,findings_json,accepted_sections_json,validation_json,aggregator_json,created_at) VALUES (?1,0,'{}',?2,?3,'{}',?4,?5)",
            rusqlite::params![
                campaign_id,
                fold_findings,
                json!({"intent": "folded intent bytes"}).to_string(),
                json!({"slice_plan": null, "summary": "owner mint"}).to_string(),
                now,
            ],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO synthesis_result (consult_id,attempt_id,result_json,mechanical,created_at) VALUES (?1,?2,?3,0,?4)",
            rusqlite::params![
                campaign_id,
                aggregator_id,
                json!({"slice_plan": null, "summary": "owner mint"}).to_string(),
                now,
            ],
        )
        .unwrap();
        drop(conn);
    }

    pub(crate) fn authorize_test_spec_mint(runtime: &ManagerRuntime, campaign_id: &str, now: i64) {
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

    pub(crate) fn create_test_campaign(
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
                    caller_identity: Some(prefrontal_core_store::ProjectIdentitySnapshot { origin_dir: runtime.core_ctx.project_root.to_string_lossy().into_owned(), project_id: "fixture-project".into(), provisional: false, provisional_since: None }),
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

    #[tokio::test]
    async fn campaign_owner_renews_lease_without_consult_recovery() {
        let rt = runtime_for_health();
        let id = "ct_campaign_maintenance";
        create_test_campaign(&rt, id, now_ms());
        assert!(rt.store.get_campaign(id).unwrap().unwrap().lease_owner_id.is_none());
        rt.campaign.run_campaign_side_maintenance_at(rt.campaign_ports(), now_ms()).await.unwrap();
        let campaign = rt.store.get_campaign(id).unwrap().unwrap();
        assert_eq!(campaign.lease_owner_id.as_deref(), Some(campaign_lease_owner().as_str()));
        assert!(campaign.lease_expires_at.unwrap() > now_ms());
    }

    #[tokio::test]
    async fn campaign_owner_renews_every_held_lease_in_the_pass_one_comes_due() {
        use prefrontal_campaign::campaign::scaffolding::CAMPAIGN_LEASE_MS;
        use prefrontal_core_store::campaign_decode_count_for_test;
        let rt = runtime_for_health();
        let now = now_ms();
        for id in ["ct_lease_due", "ct_lease_fresh"] {
            create_test_campaign(&rt, id, now);
        }
        rt.campaign.run_campaign_side_maintenance_at(rt.campaign_ports(), now).await.unwrap();
        // One lease inside the renewal window, the other well outside it.
        let conn = rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap();
        let document = json!({"sections": ["x".repeat(67_000)]}).to_string();
        let plan = json!(vec!["y".repeat(1_000); 8]).to_string();
        for (id, expires) in [("ct_lease_due", now + 10_000), ("ct_lease_fresh", now + 80_000)] {
            conn.execute(
                "UPDATE campaign SET lease_expires_at=?2,spec_document_json=?3,slice_plan_json=?4 WHERE campaign_id=?1",
                rusqlite::params![id, expires, document, plan],
            )
            .unwrap();
            assert_eq!(rt.store.get_campaign(id).unwrap().unwrap().lease_expires_at, Some(expires));
        }
        let later = now + 1_000;
        let owner = prefrontal_core_store::background_pass::PassOwner::CampaignMaintenance;
        let before = rt.store.background_pass_checkpoint(owner).unwrap().revision;
        let decodes = campaign_decode_count_for_test();
        let next = rt.campaign.run_campaign_side_maintenance_at(rt.campaign_ports(), later).await.unwrap();
        assert_eq!(campaign_decode_count_for_test(), decodes, "renewals must not materialize campaign records");
        assert_eq!(next, Some(later + prefrontal_campaign::campaign::SLOW_SWEEP_MS as i64));
        assert_eq!(
            rt.store.background_pass_checkpoint(owner).unwrap().revision,
            before,
            "the pass's own lease writes do not wake it again"
        );
        for id in ["ct_lease_due", "ct_lease_fresh"] {
            let campaign = rt.store.get_campaign(id).unwrap().unwrap();
            assert_eq!(
                campaign.lease_expires_at,
                Some(later + CAMPAIGN_LEASE_MS),
                "{id}: held leases are renewed together, so they come due together"
            );
            assert_eq!(campaign.lease_owner_id.as_deref(), Some(campaign_lease_owner().as_str()));
            assert_eq!(campaign.lease_generation, 1);
            assert_eq!(campaign.spec_document_json, document);
            assert_eq!(campaign.slice_plan_json.as_deref(), Some(plan.as_str()));
        }
        assert_eq!(
            rt.store
                .campaign_maintenance_next_action_at(&campaign_lease_owner(), later, CAMPAIGN_LEASE_MS / 2)
                .unwrap(),
            Some(later + CAMPAIGN_LEASE_MS / 2)
        );
        let due_again = later + CAMPAIGN_LEASE_MS / 2;
        let renewed = rt.campaign.ensure_campaign_lease(rt.campaign_ports(), "ct_lease_due", due_again).unwrap();
        assert_eq!(renewed.lease_expires_at, Some(due_again + CAMPAIGN_LEASE_MS));
        assert_eq!(renewed.spec_document_json, document);
    }

    #[tokio::test]
    async fn campaign_lease_maintenance_preserves_takeover_and_live_owner_guards() {
        use prefrontal_campaign::campaign::scaffolding::CAMPAIGN_LEASE_MS;
        use prefrontal_core_store::campaign_decode_count_for_test;

        let rt = runtime_for_health();
        let now = now_ms();
        let conn = rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap();
        let live_foreign_owner = format!("{}:{}", prefrontal_core::MODULE_ID, std::process::id());
        for (id, expires) in [("ct_lease_expired", now - 1), ("ct_lease_foreign_live", now + 75_000)] {
            create_test_campaign(&rt, id, now);
            conn.execute(
                "UPDATE campaign SET lease_owner_id=?2,lease_generation=7,lease_expires_at=?3 WHERE campaign_id=?1",
                rusqlite::params![id, live_foreign_owner, expires],
            ).unwrap();
        }

        let decodes = campaign_decode_count_for_test();
        rt.campaign.run_campaign_side_maintenance_at(rt.campaign_ports(), now).await.unwrap();
        assert_eq!(campaign_decode_count_for_test(), decodes);
        let taken = rt.store.get_campaign("ct_lease_expired").unwrap().unwrap();
        assert_eq!(taken.lease_owner_id.as_deref(), Some(campaign_lease_owner().as_str()));
        assert_eq!(taken.lease_generation, 8);
        assert_eq!(taken.lease_expires_at, Some(now + CAMPAIGN_LEASE_MS));
        let held = rt.store.get_campaign("ct_lease_foreign_live").unwrap().unwrap();
        assert_eq!(held.lease_owner_id.as_deref(), Some(live_foreign_owner.as_str()));
        assert_eq!(held.lease_generation, 7);
        assert_eq!(held.lease_expires_at, Some(now + 75_000));
    }

    #[tokio::test]
    async fn campaign_lease_maintenance_skips_archived_follower_and_renews_healthy_lease() {
        use prefrontal_campaign::campaign::scaffolding::CAMPAIGN_LEASE_MS;
        use prefrontal_core_store::campaign_decode_count_for_test;

        let rt = runtime_for_health();
        let now = now_ms();
        let conn = rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap();
        let archived_id = "ct_lease_archived";
        let archived = create_test_campaign(&rt, archived_id, now);
        let healthy_id = "ct_lease_healthy";
        create_test_campaign(&rt, healthy_id, now);
        conn.execute(
            "UPDATE campaign SET archived_at=?2,archive_reason='test' WHERE campaign_id=?1",
            rusqlite::params![archived_id, now],
        )
        .unwrap();

        let decodes = campaign_decode_count_for_test();
        let next = rt
            .campaign
            .run_campaign_side_maintenance_at(rt.campaign_ports(), now)
            .await
            .expect("an archived follower must not fail the maintenance pass");
        assert_eq!(campaign_decode_count_for_test(), decodes);
        assert!(
            next.is_some_and(|at| at > now),
            "an archived follower must not make maintenance due again immediately"
        );

        let healthy = rt.store.get_campaign(healthy_id).unwrap().unwrap();
        assert_eq!(
            healthy.lease_owner_id.as_deref(),
            Some(campaign_lease_owner().as_str())
        );
        assert_eq!(healthy.lease_expires_at, Some(now + CAMPAIGN_LEASE_MS));
        let (owner, generation, expiry) = conn.query_row(
            "SELECT lease_owner_id,lease_generation,lease_expires_at FROM campaign WHERE campaign_id=?1",
            [archived_id],
            |row| Ok((row.get::<_, Option<String>>(0)?, row.get::<_, i64>(1)?, row.get::<_, Option<i64>>(2)?)),
        ).unwrap();
        assert_eq!((owner, generation, expiry), (archived.lease_owner_id, archived.lease_generation, archived.lease_expires_at));
    }

    pub(crate) fn seed_spec_aggregator_merge(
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
        let attempt_id =
            consult_attempt_id(campaign_id, ConsultPhase::Merge, 0, "spec-aggregator", 1);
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
        conn.execute("INSERT INTO llm_attempt_body VALUES (?1,'{}')", [&attempt_id])
            .unwrap();
        drop(conn);
        runtime.store.get_llm_attempt(&attempt_id).unwrap().unwrap()
    }

    /// Seed the durable shape of a spec consult in merge (consult kind/phase,
    /// campaign follower, panel round) without any attempt row, so each test can
    /// prepare its own attempt through the real store path and fence.
    pub(super) fn seed_spec_merge_shape(runtime: &ManagerRuntime, spec_id: &str, now: i64) {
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

    pub(super) fn prepare_spec_aggregator_attempt(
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

    #[tokio::test]
    async fn vault_wait_spec_merge_follows_existing_non_delivery_ladder() {
        let rt = runtime();
        let now = now_ms();
        let id = "ct-vault-wait-merge";
        seed_spec_merge_shape(&rt, id, now);
        let attempt = prepare_spec_aggregator_attempt(&rt, id, now, now);
        crate::runtime_tests::consult_worktree::consult::assert_vault_wait_follows_non_delivery_ladder(&rt, attempt, now).await;
    }

    fn aggregator_reply_read_snapshot(reply_text: &str, now: i64) -> LlmRunnerReadSnapshot {
        LlmRunnerReadSnapshot {
            messages: vec![CanonicalMessage { notice: false, message_id: None,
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

    fn completed_probe_script(read: LlmRunnerReadSnapshot) -> ConsultProbeScript {
        ConsultProbeScript {
            send_acknowledged: true,
            status: LlmRunnerStatusSnapshot {
                state: Some(LlmRunnerLineageRunState::Completed),
                reason: Some("Completed".to_string()),
                error: None,
                usage: None,
                ..Default::default()
            },
            read,
        }
    }

    fn set_probe_run_id(script: &mut ConsultProbeScript, run_id: &str) {
        // The canned transcript and status describe the same turn.
        script.read.lineage_state.last_run_id = Some(run_id.into());
        script.status.run_id = Some(run_id.into());
    }

    fn empty_aggregator_read_snapshot(state: LlmRunnerLineageRunState) -> LlmRunnerReadSnapshot {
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

    // One consult's long drive must not block every other consult's attempt
    // probe. A run that finishes while another consult's drive is still running
    // must be harvested on the next recovery pass rather than waiting for that
    // drive to return.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_finished_run_is_harvested_while_another_consults_drive_is_still_running() {
        let rt = runtime();
        let now = now_ms();
        let stalled_id = "ct_harvest_window_a_long_drive";
        let waiting_id = "ct_harvest_window_b_sent";
        seed_spec_merge_shape(&rt, stalled_id, now);
        seed_spec_merge_shape(&rt, waiting_id, now);
        let attempt = prepare_spec_aggregator_attempt(&rt, waiting_id, now, now);
        let sent = match rt
            .store
            .transition_llm_attempt(
                &attempt.attempt_id,
                prefrontal_core::consult::AttemptTrigger::SendAcknowledged,
                now,
            )
            .unwrap()
        {
            FenceOutcome::Applied(attempt) => attempt,
            FenceOutcome::Lost => panic!("send acknowledgement lost the fence"),
        };
        let stall = crate::campaign::ConsultDriveStall {
            consult_id: stalled_id.to_string(),
            entered: Arc::new(AtomicUsize::new(0)),
            release: Arc::new(tokio::sync::Notify::new()),
            inline_wait: std::time::Duration::from_millis(200),
        };
        *rt.campaign.consult_drive_stall.lock().unwrap() = Some(stall.clone());
        // Broca still runs the attempt during the first pass.
        *rt.campaign.consult_probe_script.lock().unwrap() = Some(ConsultProbeScript {
            send_acknowledged: true,
            status: LlmRunnerStatusSnapshot {
                state: Some(LlmRunnerLineageRunState::Active),
                ..Default::default()
            },
            read: empty_aggregator_read_snapshot(LlmRunnerLineageRunState::Active),
        });

        let first = tokio::time::timeout(
            std::time::Duration::from_secs(10),
            rt.campaign.run_consult_recovery(rt.owned_campaign_ports()),
        )
        .await;
        assert_eq!(
            stall.entered.load(Ordering::SeqCst),
            1,
            "the long drive started inside the recovery pass"
        );
        assert!(
            first.is_ok(),
            "the recovery pass must not wait out another consult's long drive"
        );
        assert_eq!(
            rt.store.get_llm_attempt(&sent.attempt_id).unwrap().unwrap().state,
            LlmAttemptState::Sent
        );

        // Broca finishes the run while the other consult's drive is still going. The
        // probe it is due for (one second after the active read) is made due now.
        *rt.campaign.consult_probe_script.lock().unwrap() = Some(completed_probe_script(
            empty_aggregator_read_snapshot(LlmRunnerLineageRunState::Completed),
        ));
        rusqlite::Connection::open(&rt.core_ctx.sqlite_path)
            .unwrap()
            .execute(
                "UPDATE llm_attempt SET next_action_at=?2 WHERE attempt_id=?1",
                rusqlite::params![sent.attempt_id, now_ms()],
            )
            .unwrap();
        tokio::time::timeout(std::time::Duration::from_secs(10), rt.campaign.run_consult_recovery(rt.owned_campaign_ports()))
            .await
            .expect("the second pass runs while the long drive still holds its consult");
        assert_eq!(stall.entered.load(Ordering::SeqCst), 1, "the long drive is not started twice");
        let harvested = rt.store.get_llm_attempt(&sent.attempt_id).unwrap().unwrap();
        let error: Value =
            serde_json::from_str(harvested.error_json.as_deref().expect("harvest recorded")).unwrap();
        assert_eq!(
            error["code"],
            json!("aggregator_reply_empty"),
            "the harvest read Broca's finished run"
        );
        assert_ne!(harvested.state, LlmAttemptState::Sent);

        assert!(
            rt.campaign.consult.claim_drive(stalled_id).is_none(),
            "the long drive still holds its consult"
        );
        *rt.campaign.consult_drive_stall.lock().unwrap() = None;
        stall.release.notify_one();
    }

    fn seed_spec_dispatch_intent(
        runtime: &ManagerRuntime,
        campaign_id: &str,
    ) -> (ConsultSnapshot, WorkDispatchIntent) {
        let slice_id = seed_spec_dispatch_campaign(runtime, campaign_id, &runtime.core_ctx.project_root, 1)
            .into_iter()
            .next()
            .expect("one minted slice");
        let intent_id = dispatch_intent_id(&slice_id, 1, 1);
        let intent = runtime
            .store
            .claim_dispatch(&ClaimDispatchInput {
                item_id: slice_id,
                revision: 1,
                launch_payload_json: json!({
                    "backgroundTaskId": dispatch_task_id(&intent_id),
                    "providerId": "provider",
                    "parentSessionId": "parent",
                    "agent": "mason",
                    "directory": runtime.core_ctx.project_root.to_string_lossy().to_string(),
                    "description": "dispatch recovery specimen",
                    "model": "mock/model",
                })
                .to_string(),
            })
            .unwrap();
        let snapshot = runtime
            .store
            .get_consult_snapshot(campaign_id)
            .unwrap()
            .expect("dispatch snapshot");
        (snapshot, intent)
    }

    fn seed_launched_terminal_dispatch(
        runtime: &ManagerRuntime,
        campaign_id: &str,
        last_error: &str,
        with_delivery: bool,
    ) -> (ConsultSnapshot, WorkDispatchIntent) {
        let (snapshot, intent) = seed_spec_dispatch_intent(runtime, campaign_id);
        runtime
            .store
            .record_task(
                &RecordTaskInput {
                    background_task_id: intent.bg_task_id.clone(),
                    parent_session_id: Some("parent".to_string()),
                    parent_directory: Some(runtime.core_ctx.project_root.to_string_lossy().into_owned()),
                    agent: Some("mason".to_string()),
                    status_snapshot: "error".to_string(),
                    task_state: Some("error".to_string()),
                    owner_provider_id: Some("provider".to_string()),
                    model_json: Some("mock/model".to_string()),
                    ..Default::default()
                },
                now_ms(),
            )
            .unwrap();
        let conn = rusqlite::Connection::open(&runtime.core_ctx.sqlite_path).unwrap();
        conn.execute(
            "UPDATE manager_task SET terminal_reason='create_failed',last_error=?2,recovery_state='terminal' WHERE background_task_id=?1",
            rusqlite::params![intent.bg_task_id, last_error],
        )
        .unwrap();
        drop(conn);
        runtime
            .store
            .link_execution(&intent.item_id, &intent.bg_task_id)
            .unwrap();
        runtime
            .store
            .mark_dispatch_launched(&intent.intent_id)
            .unwrap();
        if with_delivery {
            assert!(runtime
                .store
                .record_terminal_delivery_result(
                    &intent.bg_task_id,
                    "worker produced a reviewable delivery before failing",
                    "worker-session",
                    now_ms(),
                )
                .unwrap());
        }
        let launched = runtime
            .store
            .get_dispatch_intent(&intent.intent_id)
            .unwrap()
            .expect("launched dispatch intent");
        (snapshot, launched)
    }

    pub(crate) fn successful_mason_route() -> crate::routing_cooldown::RouteSelectResult {
        crate::routing_cooldown::RouteSelectResult { decision_surface: crate::routing_cooldown::DecisionSurface::Legacy,
            selected: crate::routing_cooldown::SelectedRoute {
                model: json!({}),
                route_key: "mock/model".to_string(),
                capacity_key: String::new(),
                prompt_params: json!({"providerID": "mock", "modelID": "model"}),
            },
            decision_id: "spec-dispatch-test-decision".to_string(),
        }
    }

    /// Mint `count` dependency-free (all-ready) spec slices at revision 1 and
    /// return their work-item ids, filtered exactly as the dispatch claim loop
    /// filters (slice prefix, no validation items).
    fn seed_spec_dispatch_slices_with_rigor(
        runtime: &ManagerRuntime, campaign_id: &str, count: usize, rigor: RigorLevel,
    ) -> Vec<String> {
        authorize_test_spec_mint(runtime, campaign_id, now_ms());
        let slices: Vec<MintSliceInput> = (1..=count)
            .map(|index| MintSliceInput {
                title: format!("slice {index}"),
                acceptance_criteria: vec![format!("slice {index} lands its piece")],
                dependencies: Vec::new(),
                file_fence: vec![format!("src/s{index}/**")],
                description: None,
            })
            .collect();
        runtime
            .store
            .mint_graph(&MintGraphInput {
                campaign_id: campaign_id.to_string(),
                revision: 1,
                rigor,
                epic_title: "greenfield gate coverage".to_string(),
                spec_document_ref: format!("test://{campaign_id}"),
                slices,
            })
            .unwrap();
        let prefix = format!("wi:{campaign_id}:1:s");
        runtime
            .store
            .list_campaign_items(campaign_id)
            .unwrap()
            .into_iter()
            .filter(|item| item.item.id.starts_with(&prefix) && !item.item.id.ends_with('v'))
            .map(|item| item.item.id)
            .collect()
    }

    /// Seed a spec campaign parked in the dispatch phase whose execution
    /// directory is `caller_directory`, with `slice_count` ready slices.
    fn seed_spec_dispatch_campaign(
        runtime: &ManagerRuntime,
        campaign_id: &str,
        caller_directory: &std::path::Path,
        slice_count: usize,
    ) -> Vec<String> {
        seed_spec_dispatch_campaign_with_rigor(runtime, campaign_id, caller_directory, slice_count, RigorLevel::R1)
    }

    fn seed_spec_dispatch_campaign_with_rigor(
        runtime: &ManagerRuntime,
        campaign_id: &str,
        caller_directory: &std::path::Path,
        slice_count: usize,
        rigor: RigorLevel,
    ) -> Vec<String> {
        let now = now_ms();
        runtime.store.register_inbox_test_heads_for_parents().unwrap();
        create_test_campaign(runtime, campaign_id, now);
        let conn = rusqlite::Connection::open(&runtime.core_ctx.sqlite_path).unwrap();
        conn.execute(
            "UPDATE consult SET consult_kind='spec', phase='dispatch', phase_epoch=1, caller_directory=?1 WHERE consult_id=?2",
            rusqlite::params![caller_directory.to_string_lossy().to_string(), campaign_id],
        )
        .unwrap();
        conn.execute(
            "UPDATE campaign SET phase='dispatch', phase_epoch=1, spec_rounds_used=1 WHERE campaign_id=?1",
            rusqlite::params![campaign_id],
        )
        .unwrap();
        drop(conn);
        seed_test_folded_spec_document(runtime, campaign_id);
        seed_spec_dispatch_slices_with_rigor(runtime, campaign_id, slice_count, rigor)
    }

    /// Store a non-empty folded spec document on a dispatch-phase test
    /// campaign. Dispatch publishes this document for slice workers and refuses
    /// when there is nothing to publish.
    pub(super) fn seed_test_folded_spec_document(runtime: &ManagerRuntime, campaign_id: &str) {
        // Dispatch validates instructions against a committed worker base, so even
        // scheduler-only fixtures need a repository with a resolvable HEAD.
        let snapshot = runtime.store.get_consult_snapshot(campaign_id).unwrap().unwrap();
        let root = snapshot.consult.repository_root();
        let path = std::path::Path::new(&root);
        if !path.join(".git").exists() {
            std::fs::create_dir_all(path).unwrap();
            for args in [
                vec!["-c", "core.autocrlf=false", "init", "-q"],
                vec!["config", "--local", "core.autocrlf", "false"],
                // A manifest the test wrote makes this an existing project, whose
                // slices don't wait for a first one.
                vec!["add", "--ignore-errors", "--", "*Cargo.toml"],
                vec!["-c", "user.name=test", "-c", "user.email=test@example.com", "commit", "--allow-empty", "-m", "dispatch base"],
            ] {
                if args[0] == "add" && !path.join("Cargo.toml").exists() {
                    continue;
                }
                assert!(std::process::Command::new("git").arg("-C").arg(path).args(args).output().unwrap().status.success());
            }
        }
        let document = json!({
            "schema": 1,
            "sections": {
                "intent": "Test campaign intent.",
                "acceptance": "Every slice lands its piece.",
            },
        });
        let conn = rusqlite::Connection::open(&runtime.core_ctx.sqlite_path).unwrap();
        conn.execute(
            "UPDATE campaign SET spec_document_json=?2 WHERE campaign_id=?1",
            rusqlite::params![campaign_id, document.to_string()],
        )
        .unwrap();
    }

    fn claimed_slice_ids(runtime: &ManagerRuntime, slice_ids: &[String]) -> Vec<String> {
        slice_ids
            .iter()
            .filter(|id| {
                !runtime
                    .store
                    .list_dispatch_attempts(id, 1)
                    .unwrap()
                    .is_empty()
            })
            .cloned()
            .collect()
    }

    #[tokio::test]
    async fn campaign_dispatch_recovers_three_settled_slices_and_open_epic_as_success() {
        let rt = runtime();
        let id = "ct_three_settled_slices";
        let slices = seed_spec_dispatch_campaign(&rt, id, &rt.core_ctx.project_root, 3);
        let conn = rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap();
        for slice in slices {
            conn.execute("UPDATE work_items SET status='done' WHERE id=?1", [slice]).unwrap();
        }
        drop(conn);
        let snapshot = rt.store.get_consult_snapshot(id).unwrap().unwrap();
        assert_eq!(rt.store.get_item(&format!("wi:{id}:1:e")).unwrap().unwrap().status,
            prefrontal_core::work_graph::types::WorkItemStatus::Open);
        assert!(rt.campaign.spec_drive_dispatch_seam(rt.owned_campaign_ports(), &snapshot).await.unwrap());
        assert_eq!(rt.store.get_consult(id).unwrap().unwrap().phase, LifecyclePhase::Done);
        assert_eq!(rt.store.get_campaign(id).unwrap().unwrap().phase, CampaignPhase::Done);
        assert_eq!(rt.store.get_item(&format!("wi:{id}:1:e")).unwrap().unwrap().status,
            prefrontal_core::work_graph::types::WorkItemStatus::Done);
        assert_eq!(rt.campaign.reap_dead_spec_dispatch_rows(rt.campaign_ports(), 8).await, 0, "success is not a dead-graph failure");
    }

    /// The recovery sweep that runs after every boot closes a dispatch campaign
    /// whose last live slice the owner cancelled more than a day ago: nothing
    /// else would ever drive it again.
    #[tokio::test]
    async fn spec_recovery_closes_a_campaign_whose_last_live_slice_was_owner_cancelled_long_ago() {
        let rt = runtime();
        let id = "ct_recovery_partial_close";
        let slices = seed_spec_dispatch_campaign(&rt, id, &rt.core_ctx.project_root, 3);
        let conn = rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap();
        for slice in &slices[..2] {
            conn.execute("UPDATE work_items SET status='done' WHERE id=?1", [slice]).unwrap();
        }
        drop(conn);
        rt.store.cancel_campaign_item(&slices[2]).unwrap();
        assert_eq!(rt.campaign.settle_closable_spec_graph_rows(rt.campaign_ports(), 8), 0, "a fresh owner cancel can still be re-armed");
        assert_eq!(rt.store.get_consult(id).unwrap().unwrap().phase, LifecyclePhase::Dispatch);
        let day_ago = now_ms() - prefrontal_core_store::SPEC_PARTIAL_CLOSE_GRACE_MS - 1;
        rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap()
            .execute("UPDATE work_items SET updated_at=?2 WHERE campaign_id=?1", rusqlite::params![id, day_ago]).unwrap();
        assert_eq!(rt.campaign.settle_closable_spec_graph_rows(rt.campaign_ports(), 8), 1);
        let consult = rt.store.get_consult(id).unwrap().unwrap();
        assert_eq!((consult.phase, consult.terminal_reason.as_deref()), (LifecyclePhase::Done, Some("partial")));
        assert_eq!(rt.store.get_campaign(id).unwrap().unwrap().terminal_outcome.as_deref(), Some("partial"));
        assert_eq!(rt.store.get_item(&format!("wi:{id}:1:e")).unwrap().unwrap().status,
            prefrontal_core::work_graph::types::WorkItemStatus::Done);
        assert_eq!(rt.campaign.settle_closable_spec_graph_rows(rt.campaign_ports(), 8), 0);
    }

    /// Collecting cancelled slices' saved work costs several Git calls per
    /// execution, and only a closable graph's partial-close notice reads it.
    /// A dispatch pass over a graph with runnable slices must not collect it;
    /// a pass over a closable graph must, and closes the graph with it.
    #[tokio::test]
    async fn spec_dispatch_pass_collects_saved_work_only_for_a_closable_graph() {
        use crate::delivery_review::saved_campaign_work_ref_scans;

        let rt = runtime();
        let open = "ct_dispatch_saved_work_open";
        let slices = seed_spec_dispatch_campaign(&rt, open, &rt.core_ctx.project_root, 3);
        rt.store.cancel_campaign_item(&slices[2]).unwrap();
        let snapshot = rt.store.get_consult_snapshot(open).unwrap().unwrap();
        let _ = rt.campaign.spec_drive_dispatch_seam(rt.owned_campaign_ports(), &snapshot).await;
        assert_eq!(
            saved_campaign_work_ref_scans::count(open),
            0,
            "a graph with runnable slices needs no saved-work refs"
        );

        let closable = "ct_dispatch_saved_work_closable";
        let slices = seed_spec_dispatch_campaign(&rt, closable, &rt.core_ctx.project_root, 3);
        let conn = rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap();
        for slice in &slices[..2] {
            conn.execute("UPDATE work_items SET status='done' WHERE id=?1", [slice]).unwrap();
        }
        rt.store.cancel_campaign_item(&slices[2]).unwrap();
        conn.execute(
            "UPDATE work_items SET updated_at=?2 WHERE campaign_id=?1",
            rusqlite::params![closable, now_ms() - prefrontal_core_store::SPEC_PARTIAL_CLOSE_GRACE_MS - 1],
        )
        .unwrap();
        drop(conn);
        let snapshot = rt.store.get_consult_snapshot(closable).unwrap().unwrap();
        assert!(rt.campaign.spec_drive_dispatch_seam(rt.owned_campaign_ports(), &snapshot).await.unwrap());
        assert_eq!(saved_campaign_work_ref_scans::count(closable), 1);
        let consult = rt.store.get_consult(closable).unwrap().unwrap();
        assert_eq!(
            (consult.phase, consult.terminal_reason.as_deref()),
            (LifecyclePhase::Done, Some("partial"))
        );
    }

    #[tokio::test]
    async fn spec_dispatch_projects_pending_graph_state_once_without_verification_details() {
        let rt = runtime();
        let id = "ct_pending_spec_projection";
        let slices = seed_spec_dispatch_campaign_with_rigor(&rt, id, &rt.core_ctx.project_root, 12, RigorLevel::R2);
        let conn = rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap();
        for slice in slices {
            conn.execute("UPDATE work_items SET status='in_progress' WHERE id=?1", [slice]).unwrap();
        }
        drop(conn);
        let projection = rt.store.spec_graph_projection(id, 1).unwrap().unwrap();
        assert_eq!(projection.state, prefrontal_core_store::SpecGraphState::DispatchPending);
        assert_eq!(projection.verify_leaves.len(), 12);
        let snapshot = rt.store.get_consult_snapshot(id).unwrap().unwrap();
        let before = rt.store.spec_graph_projection_counts_for_test();
        assert!(!rt.campaign.spec_drive_dispatch_seam(rt.owned_campaign_ports(), &snapshot).await.unwrap());
        let after = rt.store.spec_graph_projection_counts_for_test();
        assert_eq!((after.0 - before.0, after.1 - before.1), (1, 0));
    }

    #[tokio::test]
    async fn spec_recovery_does_not_collect_saved_refs_during_partial_close_grace() {
        use crate::delivery_review::saved_campaign_work_ref_scans;
        use prefrontal_core::manager::store::ManagerTaskStore;
        use prefrontal_core::manager::task_record::RecordTaskInput;

        let rt = runtime();
        let (repo, base) = campaign_plan_test_repository("grace-held-saved-refs");
        let id = "ct_recovery_grace_held_saved_refs";
        let slices = seed_spec_dispatch_campaign(&rt, id, &repo, 3);
        let task = "bg_cancelled_grace_held";
        rt.store
            .record_task(
                &RecordTaskInput {
                    background_task_id: task.into(),
                    task_state: Some("cancelled".into()),
                    status_snapshot: "cancelled".into(),
                    worktree_json: Some(
                        json!({
                            "path": repo.join("removed-worktree"), "repoRoot": repo,
                            "branch": "grace-held-work", "baseSha": base,
                        })
                        .to_string(),
                    ),
                    ..Default::default()
                },
                now_ms(),
            )
            .unwrap();
        rt.store.link_execution(&slices[2], task).unwrap();
        let conn = rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap();
        for slice in &slices[..2] {
            conn.execute("UPDATE work_items SET status='done' WHERE id=?1", [slice])
                .unwrap();
        }
        rt.store.cancel_campaign_item(&slices[2]).unwrap();
        let repo = repo.to_str().unwrap();
        let git_ref_checks = || {
            ["show-ref", "rev-parse"]
                .into_iter()
                .map(|command| crate::worktree::git_command_count_for_test(repo, command))
                .sum::<u64>()
        };
        let before_git = git_ref_checks();
        let before_scans = saved_campaign_work_ref_scans::count(id);
        for _ in 0..3 {
            assert_eq!(
                rt.campaign.settle_closable_spec_graph_rows(rt.campaign_ports(), 8),
                0
            );
        }
        assert_eq!(
            rt.store.get_consult(id).unwrap().unwrap().phase,
            LifecyclePhase::Dispatch
        );
        let scans = saved_campaign_work_ref_scans::count(id) - before_scans;
        let git = git_ref_checks() - before_git;
        assert_eq!(
            (scans, git),
            (0, 0),
            "three grace-held recovery passes: (saved-ref scans, Git ref checks)"
        );
        let snapshot = rt.store.get_consult_snapshot(id).unwrap().unwrap();
        assert!(!rt.campaign.spec_drive_dispatch_seam(rt.owned_campaign_ports(), &snapshot).await.unwrap());
        assert_eq!(saved_campaign_work_ref_scans::count(id) - before_scans, 0);
        assert_eq!(git_ref_checks() - before_git, 0);
    }

    #[tokio::test]
    async fn spec_partial_close_saved_refs_are_advisory_for_a_fresh_rearm() {
        use prefrontal_core::manager::store::ManagerTaskStore;
        use prefrontal_core::manager::task_record::RecordTaskInput;

        let rt = runtime();
        let (repo, base) = campaign_plan_test_repository("partial-rearm-refs");
        let id = "ct_partial_rearm_saved_refs";
        let slices = seed_spec_dispatch_campaign(&rt, id, &repo, 3);
        let task_id = "bg_partial_cancelled";
        let branch = "refs/heads/cancelled-work";
        let reclaimed = crate::worktree::reclaimed_delivery_ref(task_id);
        let git = |args: &[&str]| {
            assert!(Command::new("git").arg("-C").arg(&repo).args(args).status().unwrap().success());
        };
        git(&["update-ref", branch, &base]);
        git(&["update-ref", &reclaimed, &base]);
        rt.store.record_task(&RecordTaskInput {
            background_task_id: task_id.into(), task_state: Some("cancelled".into()),
            status_snapshot: "cancelled".into(),
            worktree_json: Some(json!({
                "path": repo.join("removed-worktree"), "repoRoot": repo,
                "branch": "cancelled-work", "baseSha": base,
            }).to_string()),
            ..Default::default()
        }, now_ms()).unwrap();
        rt.store.link_execution(&slices[2], task_id).unwrap();
        assert!(crate::delivery_review::saved_slice_work_refs(&rt.store, &slices[2]).is_empty());
        git(&["commit", "--allow-empty", "-m", "saved cancelled work"]);
        git(&["update-ref", branch, "HEAD"]);
        git(&["update-ref", &reclaimed, "HEAD"]);
        let expected = vec![reclaimed.clone()];
        assert_eq!(crate::delivery_review::saved_slice_work_refs(&rt.store, &slices[2]), expected);

        let conn = rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap();
        for slice in &slices[..2] {
            conn.execute("UPDATE work_items SET status='done' WHERE id=?1", [slice]).unwrap();
        }
        rt.store.cancel_campaign_item(&slices[2]).unwrap();
        conn.execute("UPDATE work_items SET updated_at=?2 WHERE campaign_id=?1",
            rusqlite::params![id, now_ms() - prefrontal_core_store::SPEC_PARTIAL_CLOSE_GRACE_MS - 1]).unwrap();
        assert_eq!(rt.campaign.settle_closable_spec_graph_rows(rt.campaign_ports(), 8), 1);
        let raw: String = conn.query_row(
            "SELECT json_extract(source_json,'$.payload') FROM inbox_item WHERE family='spec_caller_notice' AND json_extract(source_json,'$.key') LIKE 'notify-spec-closed-partial-' || ?1 || '%'",
            [id], |row| row.get(0)
        ).unwrap();
        let payload: Value = serde_json::from_str(&raw).unwrap();
        let text = payload["parts"][0]["text"].as_str().unwrap();
        assert!(text.contains(&reclaimed), "{text}");
        assert!(!text.contains(branch), "{text}");
        assert!(text.contains("re-arm starts fresh"), "{text}");
        assert!(text.contains("tell the fresh worker in a prompt"), "{text}");
        let rearmed = rt.store.rearm_slice(&prefrontal_core::work_graph::types::RearmSliceInput {
            item_id: slices[2].clone(), caller_session_id: Some("parent".into()),
            idempotency_key: "saved-refs-rearm".into(),
        }).unwrap();
        assert_eq!(crate::delivery_review::saved_slice_work_refs(&rt.store, &slices[2]), expected);
        assert!(rearmed.continue_bg_task_id.is_none());
        assert_eq!(rt.store.get_consult(id).unwrap().unwrap().phase, LifecyclePhase::Dispatch);
        for slice in &slices[..2] {
            assert_eq!(rt.store.get_item(slice).unwrap().unwrap().status,
                prefrontal_core::work_graph::types::WorkItemStatus::Done);
        }
        git(&["update-ref", "-d", branch]);
        assert_eq!(crate::delivery_review::saved_slice_work_refs(&rt.store, &slices[2]), vec![reclaimed]);
        std::fs::remove_dir_all(repo).unwrap();
    }

    #[test]
    fn campaign_owner_verification_is_named_in_settle_list_and_consult_activity() {
        let rt = runtime();
        let id = "ct_named_owner_verification";
        create_test_campaign(&rt, id, now_ms());
        let conn = rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap();
        conn.execute("UPDATE consult SET consult_kind='spec',phase='dispatch' WHERE consult_id=?1", [id]).unwrap();
        conn.execute("UPDATE campaign SET phase='dispatch',spec_rounds_used=1 WHERE campaign_id=?1", [id]).unwrap();
        let slices = seed_spec_dispatch_slices_with_rigor(&rt, id, 3, RigorLevel::R2);
        conn.execute("UPDATE work_items SET status='done' WHERE campaign_id=?1 AND requires_merged_ref=0 AND type='task'", [id]).unwrap();
        conn.execute("UPDATE work_items SET merged_ref=?2 WHERE campaign_id=?1 AND requires_merged_ref=1",
            rusqlite::params![id,"a".repeat(40)]).unwrap();
        drop(conn);
        let mut reply = json!({});
        rt.work.attach_settlement_next_action(&slices[0], &mut reply).unwrap();
        let expected = format!("verify leaf wi:{id}:1:s1v needs work(action=\"stamp\", id=\"wi:{id}:1:s1v\", merged_ref=\"{}\")", "a".repeat(40));
        assert!(reply["nextAction"].as_str().unwrap().contains(&expected), "{reply}");
        let list = rt.work_surface_op("work.list_scoped", json!({"campaignID":id,"callerDirectory":rt.core_ctx.project_root})).unwrap();
        // Lists are compact: open Verify entries identify owner waits, while campaign show
        // carries the stamp instructions (covered by its dispatch test).
        assert_eq!(list["schema_version"], 2);
        let entries = list["entries"].as_array().unwrap();
        for index in 1..=3 {
            let verifier_id = format!("wi:{id}:1:s{index}v");
            let verifier = entries.iter().find(|entry| entry["id"] == verifier_id).unwrap();
            assert_eq!(verifier["status"], "open");
            assert_eq!(verifier["type"], "task");
            assert_eq!(verifier["title"], format!("Verify slice {index}"));
        }
        let text = work_view_render::dispatch("work.render_scoped_list", &json!({"value":list,"now_ms":now_ms()})).unwrap();
        for index in 1..=3 {
            assert!(text["rendered_text"].as_str().unwrap().contains(
                &format!("wi:{id}:1:s{index}v · open · task · Verify slice {index}")), "{text}");
        }
        let activity = rt.store.non_terminal_consults_for_caller("parent", i64::MAX).unwrap();
        let campaign = activity.stale.iter().find(|row| row.consult_id == id).unwrap();
        assert!(campaign.waiting_on.as_deref().is_some_and(|text| text.contains(&expected)));
    }

    // Red-proof for ladder failure honesty: when the spec merge retry ladder is
    // exhausted, the terminal reason (and the failure report body) must carry the
    // LAST recorded attempt error - here the store refusal the harvest named on
    // the attempt row (aggregator_round_write_failed plus the CHECK detail) -
    // instead of only the generic "exhausted its retry ladder" line,
    // which would leave the real cause visible only in the store.

    fn serde_required_keys<T>(prefix: &str, samples: &[(&str, Value)]) -> BTreeSet<String>
    where
        T: serde::de::DeserializeOwned,
    {
        let mut object = serde_json::Map::new();
        let mut required = BTreeSet::new();
        loop {
            match serde_json::from_value::<T>(Value::Object(object.clone())) {
                Ok(_) => return required,
                Err(error) => {
                    let message = error.to_string();
                    let key = message
                        .strip_prefix("missing field `")
                        .and_then(|tail| tail.split_once('`').map(|(key, _)| key))
                        .unwrap_or_else(|| {
                            panic!("required-key probe needs a typed sample: {message}")
                        });
                    let sample = samples
                        .iter()
                        .find_map(|(candidate, value)| (*candidate == key).then(|| value.clone()))
                        .unwrap_or_else(|| {
                            panic!(
                                "required-key probe has no sample for newly required field {key}"
                            )
                        });
                    required.insert(format!("{prefix}{key}"));
                    object.insert(key.to_string(), sample);
                }
            }
        }
    }

    fn aggregator_required_keys() -> BTreeSet<String> {
        [
            serde_required_keys::<SpecAggregatorReply>(
                "",
                &[
                    ("schema", json!(SPEC_AGGREGATOR_REPLY_SCHEMA_V1)),
                    ("summary", json!("summary")),
                ],
            ),
            serde_required_keys::<SpecFinding>("findings[].", &[("category", json!("coherence"))]),
            serde_required_keys::<SpecSlicePlan>(
                "slice_plan.",
                &[("schema", json!(1)), ("slices", json!([]))],
            ),
            serde_required_keys::<prefrontal_core::campaign::SpecSlice>(
                "slice_plan.slices[].",
                &[("id", json!("slice-1")), ("acceptance_criteria", json!([]))],
            ),
        ]
        .into_iter()
        .flatten()
        .collect()
    }

    fn prompt_field_names(prompt: &str) -> BTreeSet<String> {
        spec_aggregator_reply_field_list_section(prompt)
            .expect("prompt must carry the delimited reply field-list section")
            .lines()
            .filter_map(|line| {
                line.trim()
                    .strip_prefix("- ")?
                    .split_once(':')
                    .map(|(field, _)| field.trim().to_string())
            })
            .collect()
    }

    fn aggregator_required_keys_missing_from_prompt(prompt: &str) -> Vec<String> {
        let named = prompt_field_names(prompt);
        aggregator_required_keys()
            .difference(&named)
            .cloned()
            .collect()
    }

    crate::runtime_tests::spec_campaign::gather_evidence::gather_evidence_manager_runtime_behavior_tests_items!();

    fn seed_spec_panel_snapshot(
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

    fn diversity_shortfall() -> Value {
        json!({
            "code": "diversity_unmeetable",
            "detail": "only 1 distinct labeled family can fill the requested slots",
            "causes": [
                {"model": "mock/duplicate-a", "reason": "family_duplicate"},
                {"model": "mock/duplicate-b", "reason": "family_duplicate"},
            ],
        })
    }

    #[test]
    fn health_check_reads_memory_only_and_boot_is_ok() {
        let rt = runtime_for_health();
        // BOOT: no snapshot pass has run. Health must be Ok (async boot recovery by design) and
        // must not have touched the store (age stays null in metrics: no pass, no age).
        let report = rt.domain_health();
        assert!(matches!(report.status, subc_client_rs::HealthStatus::Ok));
        let metrics = report.metrics.unwrap();
        assert_eq!(metrics["storeCountersAgeMs"], serde_json::json!(null));

        // After a refresh the snapshot carries real (zero) counters, and the surface renders
        // the snapshot's AGE, not a timestamp (a timestamp requires arithmetic the reader
        // will not do).
        let now = now_ms();
        rt.refresh_health_store_snapshot(now - 240_000);
        let report = rt.domain_health_at(now);
        assert!(matches!(report.status, subc_client_rs::HealthStatus::Ok));
        let metrics = report.metrics.unwrap();
        assert_eq!(metrics["storeCountersAgeMs"], serde_json::json!(240_000));
        assert_eq!(metrics["storeCountersAge"], serde_json::json!("4m"));
        assert_eq!(metrics["sentPendingIntents"], serde_json::json!(0));
    }

    #[test]
    fn health_floor_ignores_young_intents_but_renders_them_and_flips_on_old_ones() {
        use prefrontal_core::effects::store::EffectStore;
        use prefrontal_core::effects::types::RecordIntentInput;
        use subc_client_rs::HealthStatus;

        let rt = runtime_for_health();
        let now = now_ms();
        // A YOUNG unsettled critical intent (normal flight is tens of seconds): the gauge
        // must stay Ok, else ordinary churn reads permanently degraded.
        rt.store
            .record_intent(
                &RecordIntentInput {
                    effect_id: "health-young".into(),
                    task_id: None,
                    effect_type: "notify_parent".into(),
                    target_session: Some("ses_x".into()),
                    owner_provider: "prov_x".into(),
                    transport: Some("in_process".into()),
                    payload_json: "{}".into(),
                    intent_epoch: 0,
                    reconcile_deadline: None,
                },
                now - 30_000,
            )
            .unwrap();
        rt.refresh_health_store_snapshot(now);
        let young = rt.domain_health_at(now);
        assert_eq!(young.status, HealthStatus::Ok);
        assert!(young.detail.is_none());
        // The sub-floor intent still RENDERS: counters and per-intent rows stay visible so
        // "nothing there" and "floor suppressed it" remain distinguishable.
        let young_metrics = young.metrics.unwrap();
        assert_eq!(young_metrics["sentPendingCritical"], json!(1));
        assert_eq!(young_metrics["criticalUnsettledPastFloor"], json!(0));
        assert_eq!(
            young_metrics["criticalUnsettledIntents"]
                .as_array()
                .unwrap()
                .len(),
            1
        );

        // Add an intent past the 120s floor: the verdict flips, and the detail renders BOTH
        // intents (the floor decides the verdict, not what the reader gets to see).
        rt.store
            .record_intent(
                &RecordIntentInput {
                    effect_id: "health-old".into(),
                    task_id: None,
                    effect_type: "notify_parent".into(),
                    target_session: Some("ses_x".into()),
                    owner_provider: "prov_x".into(),
                    transport: Some("in_process".into()),
                    payload_json: "{}".into(),
                    intent_epoch: 0,
                    reconcile_deadline: None,
                },
                now - 300_000,
            )
            .unwrap();
        rt.refresh_health_store_snapshot(now);
        let mixed = rt.domain_health_at(now);
        assert_eq!(mixed.status, HealthStatus::Degraded);
        let detail = mixed.detail.unwrap();
        assert!(detail.contains("1 critical unsettled intents past the 120s floor"));
        // The headline's status addends count aged delivery backlog, not the
        // total inventory. The young row remains visible in the diagnostics.
        assert!(detail.contains("1 sent_pending + 0 outcome_unknown"));
        assert!(detail.contains("health-old") && detail.contains("health-young"));
        assert_eq!(
            mixed.metrics.unwrap()["criticalUnsettledPastFloor"],
            json!(1)
        );
    }

    #[test]
    fn health_check_marks_a_stale_snapshot_with_its_age() {
        let rt = runtime_for_health();
        let now = now_ms();
        // Force the snapshot age high: the WHOLE detail must carry the loud marker,
        // even when every other gauge is clean.
        *rt.health_store_snapshot.lock().unwrap() = HealthStoreSnapshot {
            computed_at: now - 38 * 60_000,
            ..Default::default()
        };
        let report = rt.domain_health_at(now);
        assert!(matches!(
            report.status,
            subc_client_rs::HealthStatus::Degraded
        ));
        let detail = report.detail.unwrap();
        assert!(
            detail.starts_with("STALE-SNAPSHOT(38m):"),
            "stale marker missing: {detail}"
        );

        // A fresh snapshot carries no marker.
        *rt.health_store_snapshot.lock().unwrap() = HealthStoreSnapshot {
            computed_at: now - 30_000,
            ..Default::default()
        };
        let fresh = rt.domain_health_at(now);
        assert!(matches!(fresh.status, subc_client_rs::HealthStatus::Ok));
        assert!(fresh.detail.is_none());
    }

    #[test]
    fn health_check_renders_addends_separately_with_per_intent_id_and_age() {
        use prefrontal_core::effects::store::EffectStore;
        use prefrontal_core::effects::types::RecordIntentInput;

        let rt = runtime_for_health();
        let now = now_ms();
        // Two sent_pending + one outcome_unknown critical intent; one is synthesized OLD
        // (5 minutes) so its rendered age must clear the 120s floor by a wide margin.
        for (i, effect_type) in [
            (0, "notify_parent"),
            (1, "notify_parent"),
            (2, "abort_session"),
        ] {
            rt.store
                .record_intent(
                    &RecordIntentInput {
                        effect_id: format!("health-intent-{i}"),
                        task_id: None,
                        effect_type: effect_type.into(),
                        target_session: Some("ses_x".into()),
                        owner_provider: "prov_x".into(),
                        transport: Some("in_process".into()),
                        payload_json: "{}".into(),
                        intent_epoch: 0,
                        reconcile_deadline: None,
                    },
                    now - 300_000,
                )
                .unwrap();
        }
        rt.refresh_health_store_snapshot(now);
        let report = rt.domain_health_at(now);
        assert!(matches!(
            report.status,
            subc_client_rs::HealthStatus::Degraded
        ));
        let detail = report.detail.unwrap();
        // The addends render separately: a bare sum of different-semantics counters cannot
        // be thresholded.
        assert!(
            detail.contains("3 sent_pending") && detail.contains("+ 0 outcome_unknown")
                || detail.contains("2 sent_pending") && detail.contains("+ 1 outcome_unknown"),
            "addends not rendered separately: {detail}"
        );
        // Every counted intent carries its id and its age against created_at (300s here).
        for i in 0..3 {
            assert!(
                detail.contains(&format!("health-intent-{i}")),
                "missing intent id in: {detail}"
            );
        }
        assert!(detail.contains("300s"), "missing 300s age in: {detail}");

        // The metrics carry the same per-intent rows with ages computed against created_at,
        // never against the snapshot time.
        let metrics = report.metrics.unwrap();
        let rows = metrics["criticalUnsettledIntents"].as_array().unwrap();
        assert_eq!(rows.len(), 3);
        for row in rows {
            assert_eq!(row["ageSeconds"], serde_json::json!(300));
        }
    }

    #[test]
    fn health_check_pairs_the_critical_gauge_with_settled_throughput() {
        use prefrontal_core::effects::store::{EffectStore, SettleOutcome};
        use prefrontal_core::effects::types::{IntentOutcome, RecordIntentInput};

        let rt = runtime_for_health();
        let now = now_ms();
        // Record then settle two intents inside the window; a third settles outside it.
        for i in 0..3 {
            rt.store
                .record_intent(
                    &RecordIntentInput {
                        effect_id: format!("health-settled-{i}"),
                        task_id: None,
                        effect_type: "notify_parent".into(),
                        target_session: Some("ses_x".into()),
                        owner_provider: "prov_x".into(),
                        transport: Some("in_process".into()),
                        payload_json: "{}".into(),
                        intent_epoch: 0,
                        reconcile_deadline: None,
                    },
                    now - 9 * 60_000,
                )
                .unwrap();
        }
        for i in 0..2 {
            assert!(matches!(
                rt.store
                    .settle_intent(
                        &format!("health-settled-{i}"),
                        0,
                        &IntentOutcome::Completed {
                            result_json: "{}".into()
                        },
                        now - 60_000
                    )
                    .unwrap(),
                SettleOutcome::Applied
            ));
        }
        assert!(matches!(
            rt.store
                .settle_intent(
                    "health-settled-2",
                    0,
                    &IntentOutcome::Completed {
                        result_json: "{}".into()
                    },
                    now - 30 * 60_000
                )
                .unwrap(),
            SettleOutcome::Applied
        ));
        rt.refresh_health_store_snapshot(now);
        let metrics = rt.domain_health_at(now).metrics.unwrap();
        // The gauge designed to read zero (critical unsettled) has a neighbour that does not:
        // "0 critical" and "counter never wired" no longer render identically.
        assert_eq!(metrics["sentPendingCritical"], serde_json::json!(0));
        assert_eq!(metrics["outcomeUnknownCritical"], serde_json::json!(0));
        assert_eq!(metrics["settledIntentsLast10m"], serde_json::json!(2));
    }


    #[test]
    fn health_check_degrades_from_snapshot_not_live_reads() {
        let rt = runtime_for_health();
        // Seed a critical backlog, but DO NOT refresh: the probe must still report Ok because it
        // reads the stale (empty) snapshot: proving no live store read happens.
        use prefrontal_core::effects::store::EffectStore;
        use prefrontal_core::effects::types::RecordIntentInput;
        for i in 0..51 {
            rt.store
                .record_intent(
                    &RecordIntentInput {
                        effect_id: format!("health-e{i}"),
                        task_id: None,
                        effect_type: "notify_parent".into(),
                        target_session: Some("ses_x".into()),
                        owner_provider: "prov_x".into(),
                        transport: Some("in_process".into()),
                        payload_json: "{}".into(),
                        intent_epoch: 0,
                        reconcile_deadline: None,
                    },
                    1_000,
                )
                .unwrap();
        }
        let now = 2_000_000;
        let before = rt.domain_health_at(now);
        assert!(
            matches!(before.status, subc_client_rs::HealthStatus::Ok),
            "stale snapshot: no live read"
        );

        assert_eq!(before.summary.as_deref(), Some(crate::health_report::HEALTHY_SUMMARY));
        rt.refresh_health_store_snapshot(now);
        let after = rt.domain_health_at(now);
        assert!(matches!(
            after.status,
            subc_client_rs::HealthStatus::Degraded
        ));
        assert!(after.detail.unwrap().contains("critical unsettled intents"));
        assert!(after.summary.as_ref().is_some_and(|s| !s.is_empty()));
        assert_ne!(after.summary, before.summary);
    }

    #[test]
    fn request_notes_include_schema_and_lowering_rejections() {
        let notes = request_rejection_notes(&json!({
            "rejections": [{"code": "outside_scope"}],
            "schema_rejections": [{"reason": "missing priority"}]
        }));
        assert_eq!(notes.len(), 2);
        assert!(notes.iter().any(|note| note.contains("outside_scope")));
        assert!(notes.iter().any(|note| note.contains("missing priority")));
    }

    #[test]
    fn request_notes_drop_oldest_entries_to_fit_the_member_view_budget() {
        let package = "evidence";
        let digest = "digest";
        let notes = vec![
            "oldest note that should be omitted".to_string(),
            "middle note that should be omitted".to_string(),
            "newest note retained".to_string(),
        ];
        let one_note = append_request_notes_with_budget(package, digest, &notes[2..], usize::MAX);
        let marker_bytes = "- …2 earlier notes omitted\n".len();
        let budget = (package.len() + one_note.len() + marker_bytes).div_ceil(3);

        let rendered = append_request_notes_with_budget(package, digest, &notes, budget);
        assert!(!rendered.contains("oldest note"));
        assert!(!rendered.contains("middle note"));
        assert!(rendered.contains("…2 earlier notes omitted"));
        assert!(rendered.contains("newest note retained"));
        assert!((package.len() + rendered.len()).div_ceil(3) <= budget);
    }

    #[test]
    fn prompt_symbol_targets_lower_to_paths_and_symbols() {
        let repo = prefrontal_test_support::ScratchDir::new("symbol-targets");
        let lib = repo.path().join("src/lib.rs");
        let other = repo.path().join("src/other.rs");
        let verdict = prefrontal_core::consult::MemberVerdictRecord {
            round: 0,
            member_key: "slot0:model".into(),
            attempt_id: "member-a1".into(),
            verdict_json: json!({
                "requests": [
                    {
                        "type": "follow_symbol",
                        "target": "src/lib.rs:Thing",
                        "scope": "src/other.rs",
                        "priority": "useful"
                    },
                    {
                        "type": "callgraph",
                        "target": "src/lib.rs:Thing",
                        "priority": "blocking"
                    },
                    {
                        "type": "follow_symbol",
                        "target": "Thing",
                        "scope": "src/other.rs",
                        "priority": "useful"
                    }
                ]
            })
            .to_string(),
            based_on: 0,
            ingest_flags_json: "{}".into(),
        };
        let (inputs, schema_rejections) = member_request_inputs(&[&verdict]);
        assert!(schema_rejections.is_empty());
        let lowered = lower_requests(
            &inputs,
            &LoweringContext {
                repository_root: repo.path().to_string_lossy().into_owned(),
                resolved_scope: repo.path().join("src").to_string_lossy().into_owned(),
            },
        );
        assert!(lowered.rejections.is_empty());
        assert_eq!(lowered.requests.len(), 3);
        assert!(
            lowered.requests.iter().any(|request| matches!(
                &request.kind,
                ResolvedRequestKind::Symbol {
                    operation: EvidenceRequestType::FollowSymbol,
                    symbol,
                    path,
                } if symbol == "Thing" && prefrontal_process::paths_equal(Path::new(path), &lib)
            )),
            "an explicit target path must not be widened by scope"
        );
        assert!(
            lowered.requests.iter().any(|request| matches!(
                &request.kind,
                ResolvedRequestKind::Symbol {
                    operation: EvidenceRequestType::FollowSymbol,
                    symbol,
                    path,
                } if symbol == "Thing" && prefrontal_process::paths_equal(Path::new(path), &other)
            )),
            "a bare symbol should resolve using the supplied scope path"
        );
        assert!(lowered.requests.iter().any(|request| matches!(
            &request.kind,
            ResolvedRequestKind::Callgraph { op, symbol, depth }
                if op == "callers" && *depth == 1 && symbol.strip_suffix("#Thing").is_some_and(|path|
                    prefrontal_process::paths_equal(Path::new(path), &lib))
        )));
    }

    pub(crate) fn qualification_config(max_panel_size: usize, spec_iq_floor: f64) -> Value {
        json!({
            "maxPanelSize": max_panel_size,
            "iqFloor": {
                "audit": 70.0,
                "designReview": 70.0,
                "diagnose": 80.0,
                "spec": spec_iq_floor,
                "evaluate": 60.0,
                "explain": 50.0
            },
            "proMemberMaxPackageTokens": 12000,
            "gather": {
                "maxPackageTokens": {
                    "audit": 48000,
                    "designReview": 40000,
                    "diagnose": 32000,
                    "evaluate": 24000,
                    "explain": 12000
                },
                "maxSteps": 80
            }
        })
    }

    #[test]
    fn terminal_label_names_phase_and_reason() {
        let label = consult_terminal_label(
            "ct-terminal",
            ConsultPhase::Failed,
            "package_budget_unmeetable",
        );
        assert!(label.contains("failed"));
        assert!(label.contains("package_budget_unmeetable"));
        assert!(!label.ends_with("finished"));
    }

    #[test]
    fn notification_truncation_preserves_utf8_boundaries() {
        let text = format!("{}é", "a".repeat(11_999));
        let truncated = truncate_utf8_bytes(&text, 12_000);
        assert_eq!(truncated.len(), 11_999);
        assert!(truncated.is_char_boundary(truncated.len()));
    }

    #[test]
    fn board_idle_busy_sample_persists_the_canonical_busy_time() {
        let rt = runtime();
        let session_id = "ses_board_busy_sample";
        rt.store
            .observe_board_idle(session_id, true, 1_000)
            .unwrap();
        let turn_anchor = 60_000;
        rt.core_ctx.session_activity_states
            .lock()
            .unwrap()
            .insert(session_id.to_string(), ("busy", turn_anchor));

        // The status sweep sees the busy turn late. The canonical active transition is the real
        // start of the turn, so the durable busy clock must carry it, not the later poll time.
        let sampled_busy_at = 120_000;
        let observed_busy_at = rt.board_idle_observation_at(session_id, false, sampled_busy_at);
        assert_eq!(observed_busy_at, turn_anchor);
        rt.store
            .observe_board_idle(session_id, false, observed_busy_at)
            .unwrap();
        let transition = rt
            .store
            .observe_board_idle(session_id, true, turn_anchor + 4 * 60_000)
            .unwrap()
            .unwrap();

        assert_eq!(transition.previous_idle_at, Some(turn_anchor));
    }

    /// A run Broca reports as ended in error, with no messages. `provider_error`
    /// is what the status read carried; None models a status read that reports the
    /// Error state without the provider's error text.
    fn errored_run_probe_script(provider_error: Option<Value>) -> ConsultProbeScript {
        ConsultProbeScript {
            send_acknowledged: true,
            status: LlmRunnerStatusSnapshot {
                spend_limit: None,
                auth: None,
                auth_selection: None,
                state: Some(LlmRunnerLineageRunState::Error),
                awaits: None,
                send_wait: None,
                step: None,
                reason: Some("error".to_string()),
                run_id: None,
                error: provider_error,
                budget_exhausted: None,
                context_ceiling: None,
                deadline_ms: None,
                resume_not_before_ms: None,
                held_calls: Vec::new(),
                usage: None,
                indeterminate_tool_calls: None,
                pause_reason: None,
                undelivered_steers: None,
                final_step_finish_reason: None,
                structured_output: None,
            },
            read: empty_aggregator_read_snapshot(LlmRunnerLineageRunState::Error),
        }
    }

    fn attempt_error(rt: &ManagerRuntime, attempt_id: &str) -> (LlmAttemptState, Value) {
        let attempt = rt.store.get_llm_attempt(attempt_id).unwrap().unwrap();
        let error = attempt
            .error_json
            .as_deref()
            .map(|raw| serde_json::from_str(raw).unwrap())
            .unwrap_or(Value::Null);
        (attempt.state, error)
    }

    /// A verdict consult in CLASSIFY with one sent classifier attempt at `attempt_n`.
    fn seed_sent_classify_attempt(
        rt: &ManagerRuntime,
        consult_id: &str,
        attempt_n: i64,
        now: i64,
    ) -> LlmAttemptRecord {
        let consult = create_runtime_consult(rt, consult_id, &[]);
        let attempt_id =
            consult_attempt_id(consult_id, ConsultPhase::Classify, -1, "classifier", attempt_n);
        let send_payload_json = json!({"prompt": "classify the request"}).to_string();
        rt.store
            .prepare_llm_attempt(
                &PrepareLlmAttemptInput {
                    attempt_id: attempt_id.clone(),
                    consult_id: consult.consult_id,
                    phase: ConsultPhase::Classify,
                    round: -1,
                    subject_key: "classifier".to_owned(),
                    attempt_n,
                    input_evidence_watermark: 0,
                    payload_digest: payload_digest(&send_payload_json).unwrap(),
                    send_payload_json,
                    registry_context_json: None,
                    session_id: format!("session-{attempt_id}"),
                    send_id: format!("send-{attempt_id}"),
                    next_action_at: now,
                },
                now,
            )
            .unwrap();
        match rt
            .store
            .transition_llm_attempt(
                &attempt_id,
                prefrontal_core::consult::AttemptTrigger::SendAcknowledged,
                now,
            )
            .unwrap()
        {
            FenceOutcome::Applied(attempt) => attempt,
            FenceOutcome::Lost => panic!("classifier send acknowledgement lost the fence"),
        }
    }

    fn banked_classify_failure(rt: &ManagerRuntime, consult_id: &str) -> Option<(Value, bool)> {
        use rusqlite::OptionalExtension;
        rusqlite::Connection::open(&rt.core_ctx.sqlite_path)
            .unwrap()
            .query_row(
                "SELECT failure_json,applied_default FROM classify_attempt WHERE consult_id=?1",
                [consult_id],
                |row| {
                    Ok((
                        row.get::<_, Option<String>>(0)?
                            .map(|raw| serde_json::from_str(&raw).unwrap())
                            .unwrap_or(Value::Null),
                        row.get::<_, i64>(1)? != 0,
                    ))
                },
            )
            .optional()
            .unwrap()
    }

    #[tokio::test]
    async fn errored_classify_below_the_final_strike_settles_nothing() {
        let rt = runtime();
        let now = now_ms();
        let consult_id = "ct-classify-errored-early";
        let sent = seed_sent_classify_attempt(&rt, consult_id, 1, now);
        *rt.campaign.consult_probe_script.lock().unwrap() = Some(errored_run_probe_script(None));
        let root = rt.core_ctx.project_root.clone();

        assert!(
            !rt.campaign.harvest_terminal_consult_attempt(rt.owned_campaign_ports(), &sent, &root, None, now + 1)
                .await
        );
        let (state, _) = attempt_error(&rt, &sent.attempt_id);
        assert_eq!(state, LlmAttemptState::Sent, "the cancel ladder owns an early errored classify");
        assert!(
            banked_classify_failure(&rt, consult_id).is_none(),
            "banking a default early would block a later valid classification"
        );
    }

    #[tokio::test]
    async fn errored_classify_on_the_final_strike_banks_the_default_and_the_consult_moves_on() {
        let (rt, _routing) = runtime_with_seated_panel(&[("mock/a", Some(1_000_000)), ("mock/b", Some(1_000_000)), ("mock/c", Some(1_000_000))]);
        let now = now_ms();
        let consult_id = "ct-classify-errored-final";
        let sent = seed_sent_classify_attempt(&rt, consult_id, 3, now);
        let provider_error = json!({"class": "provider", "message": "401 invalid x-api-key"});
        *rt.campaign.consult_probe_script.lock().unwrap() =
            Some(errored_run_probe_script(Some(provider_error.clone())));
        let root = rt.core_ctx.project_root.clone();

        assert!(
            rt.campaign.harvest_terminal_consult_attempt(rt.owned_campaign_ports(), &sent, &root, None, now + 1)
                .await,
            "the final strike must settle so the consult can leave classify"
        );
        let (state, error) = attempt_error(&rt, &sent.attempt_id);
        assert_eq!(state, LlmAttemptState::Replied);
        assert_eq!(error["provider"], provider_error, "the provider error stays on the row");
        let (failure, applied_default) =
            banked_classify_failure(&rt, consult_id).expect("the default must be banked");
        assert!(applied_default);
        assert_eq!(failure["code"], json!("classifier_provider_failed"));
        assert_eq!(failure["attempt_error"]["provider"], provider_error);

        *rt.campaign.consult_probe_script.lock().unwrap() = None;
        rt.campaign.drive_consult(rt.owned_campaign_ports(), consult_id).await;
        let consult = rt.store.get_consult(consult_id).unwrap().unwrap();
        assert!(
            !matches!(consult.phase, LifecyclePhase::Classify | LifecyclePhase::Failed),
            "the banked default must carry the consult out of classify into its run, got {:?} ({:?})",
            consult.phase,
            consult.terminal_reason
        );
    }
}

#[cfg(test)]
mod athena_v2_driver_tests {
    use std::collections::BTreeMap;
    use std::path::Path;
    use std::sync::Arc;
    use std::time::Duration;
    use crate::aft_direct::AftDirectError;
    use crate::ask_reminder::{format_full_ask_reminder, work_prompt_target};
    use crate::clock::now_ms;
    use crate::consult::reply_contracts::{validate_classified_plan, validate_member_verdict};
    use crate::gather_evidence::snippet::{
        read_snippet_from_root, read_snippet_from_root_with_metadata, snippet_token_ceiling,
    };
    use crate::manager_runtime::{ManagerRuntime, RETENTION_CHUNK, RetentionAgingConfig, SPEC_DRAFT_MAX_BYTES, THIRTY_DAYS_MS};
    use prefrontal_campaign::consult::runtime::{classify_consult_prompt, CLASSIFY_CONSULT_SYSTEM_PROMPT_V3, consult_attempt_id, consult_notify_digest, consult_request_prose, get_consult_cache_value_for_kind, member_consult_prompt, merge_aggregator_narrative, normalized_panel_class, parse_stored_member_verdict, provider_error_is_permanent, render_mechanical_assessment};
    use prefrontal_campaign::gather_evidence::runtime::{delta_gather_prompt, evidence_draft, gather_consult_prompt, git_fact_draft, git_head_for_directory, rebase_deterministic_request_kind, relation_drafts_from_reply, signature_drafts_from_reply};
    use prefrontal_campaign::spec::runtime::{evidence_reused_from_prompt, prompt_lineage_id, request_resolution, slice_plan_absent_ask_id, spec_indicted_sections, spec_is_mint_only_refire, spec_refire_source_document, spec_refire_source_is_eligible, SpecRefireMode, validate_spec_draft_shape, write_spec_mint_review_output};
    use crate::manager_runtime::tests::runtime;
    use crate::manager_runtime::work_delivery_items::{
        environment_fault_reason, first_unsatisfied_blocker,
    };
    use crate::manager_runtime::work_prompt_items::SessionLivenessMetadata;
    use crate::projects_consumer::{ProjectsRegistryConfig, SessionLivenessState};
    use crate::runtime_tests::consult_worktree::consult::create_runtime_consult;
    use crate::runtime_tests::spec_campaign::campaign_scaffolding::valid_spec_draft;
    use crate::runtime_tests::spec_campaign::campaign_scaffolding::runtime_behavior_tests::create_test_campaign;
    use crate::runtime_tests::spec_campaign::gather_evidence::init_git_repo;
    use crate::spec::panel_carry::member_slot_index as member_slot;
    use prefrontal_core::ask::store::AskStore;
    use prefrontal_core::ask::types::AskRequest;
    use prefrontal_core::campaign::{
        SLICE_PLAN_ABSENT, SlicePlanAbsent, SPEC_MEMBER_REPLY_SCHEMA_V1, SpecDocument,
        SpecFinding, SpecFindingCategory, SpecMintPolicy,
    };
    use prefrontal_core::campaign::store::CampaignStore;
    use prefrontal_core::campaign::types::CampaignPhase;
    use prefrontal_core::consult::store::{ConsultStore, SpecValidationStore};
    use prefrontal_core::consult::types::{
        BasedOnToken, ConsultKind, ConsultPhase, EvidenceRequest, EvidenceRequestType,
        RequestContribution, RequestPriority, RequestResolution, ResolvedRequest,
        ResolvedRequestKind, SpecDraftSnapshot,
    };
    use prefrontal_core::evidence::types::{EvidencePayload, SnippetEvidence};
    use prefrontal_core::manager::store::ManagerTaskStore;
    use prefrontal_core::manager::task_record::RecordTaskInput;
    use prefrontal_core::rooms::types::RoomIdentity;
    use prefrontal_core::work_graph::types::WorkItemStatus;
    use prefrontal_core_store::agent_registry::{AgentRole, ResidenceHarness};
    use prefrontal_core_store::wake_delivery::CreateWakeFireInput;
    use prefrontal_core_store::wake_policy::{UrgencyAction, WakeSourceKind};
    use serde_json::{json, Value};

    crate::runtime_tests::consult_worktree::consult_manager_athena_v2_driver_tests_items!();

    #[test]
    fn member_system_prompt_carries_schema_and_user_prompt_carries_only_dynamic_payload() {
        // The system prompt is byte-stable and carries the full verdict schema vocabulary;
        // the user message carries only the per-round dynamic payload.
        let material = crate::persona::role::fixture_material("athena.panel_member");
        let fixed_prefix = material.fixed_prefix();
        assert!(fixed_prefix.contains("verdict_status"));
        assert!(fixed_prefix.contains("based_on"));
        assert!(fixed_prefix.contains("claims"));
        assert!(fixed_prefix.contains("requests"));
        assert!(fixed_prefix.contains("evidence_refs"));
        // The role prefix must not carry any per-consult dynamic content.
        assert!(!fixed_prefix.contains("REQUEST\n"));
        assert!(!fixed_prefix.contains("EVIDENCE PACKAGE\n"));
        assert!(!fixed_prefix.contains("CORRECTION DIGEST\n"));
        assert!(!fixed_prefix.contains("forced-final round"));
    }

    crate::runtime_tests::spec_campaign::gather_evidence::gather_evidence_manager_athena_v2_driver_tests_items!();

    #[test]
    fn conversion_table_rejects_malformed_replies_and_reads_signature_text_from_disk() {
        let repo = crate::runtime_tests::spec_campaign::gather_evidence::evidence_fixture_repository(&["Cargo.toml"]);
        let root = repo.path();
        // Point the reply at wherever `[workspace]` sits today, so editing the
        // manifest's leading comments doesn't break a test about reply shapes.
        let workspace_line = std::fs::read_to_string(root.join("Cargo.toml"))
            .unwrap()
            .lines()
            .position(|line| line == "[workspace]")
            .expect("the workspace manifest has a [workspace] table")
            + 1;
        let malformed = json!({"structuredContent": {"symbol": "x"}});
        assert!(signature_drafts_from_reply(
            &root,
            "workspace",
            "Cargo.toml",
            "zoom",
            json!({"filePath":"Cargo.toml","symbols":"workspace"}),
            &malformed,
        )
        .is_err());

        let reply = json!({
            "structuredContent": {
                "path": "Cargo.toml",
                "symbol": "workspace",
                "kind": "table",
                "startLine": workspace_line,
                "endLine": workspace_line + 10,
                "text": "tampered model-like bytes"
            }
        });
        let drafts = signature_drafts_from_reply(
            &root,
            "workspace",
            "Cargo.toml",
            "zoom",
            json!({"filePath":"Cargo.toml","symbols":"workspace"}),
            &reply,
        )
        .unwrap();
        let value: Value = serde_json::from_str(&drafts[0].unit_json).unwrap();
        assert!(value["text"].as_str().unwrap().contains("[workspace]"));
        assert_ne!(value["text"], "tampered model-like bytes");
        assert_eq!(value["source"]["tool"], "zoom");
    }

    #[test]
    fn member_prompt_spells_out_typed_evidence_addresses_not_colon_targets() {
        let material = crate::persona::role::fixture_material("athena.panel_member");
        let prefix = material.fixed_prefix();
        assert!(prefix.contains("Use a typed `address` object in each request"));
        assert!(prefix.contains(r#""address": { }"#));
        assert!(prefix.contains(
            r#"{"type":"git","address":{"fact":"diff","git_ref":"HEAD~1..HEAD","path":null}"#
        ));
        assert!(!prefix.contains("fact:ref:path"));
        assert!(!prefix.contains("commit:HEAD:crates/prefrontal-core/src/consult/requests.rs"));
    }

    #[test]
    fn aggregator_can_recommend_only_stored_namespaced_claims() {
        let frozen = json!({
            "matrix": {"evidence_overlap": [{"left":"a","right":"b","jaccard":0.5}]},
            "sentinels": ["evidence_insufficient"],
            "verdict_refs": ["attempt-a", "attempt-b"],
            "verdicts": [{
                "member_id": "member-a",
                "claims": [{"id":"claim-1", "statement":"Use the bounded parser"}]
            }]
        });
        let merged = merge_aggregator_narrative(
            &frozen,
            &json!({"narrative":"summary", "recommendation":["member-a::claim-1"]}),
        )
        .unwrap();
        assert_eq!(merged["matrix"], frozen["matrix"]);
        assert_eq!(merged["sentinels"], frozen["sentinels"]);
        assert_eq!(merged["narrative_authority"], "non_authoritative");
        assert_eq!(
            merged["recommendation"],
            json!([{"claim_id":"member-a::claim-1", "statement":"Use the bounded parser"}])
        );
        assert!(merge_aggregator_narrative(
            &frozen,
            &json!({"narrative":"summary", "recommendation":{"claim":"invented"}}),
        )
        .is_err());
        assert!(merge_aggregator_narrative(
            &frozen,
            &json!({"narrative":"summary", "recommendation":["member-a::invented"]}),
        )
        .is_err());
    }

    #[test]
    fn aggregator_alias_recommendations_expand_before_validation() {
        let frozen = json!({
            "verdicts": [{
                "member_id": "slot0:provider/model",
                "claims": [{"id": "claim-1", "statement": "Use the bounded parser"}]
            }]
        });
        let merged = merge_aggregator_narrative(
            &frozen,
            &json!({"narrative":"summary", "recommendation":["m0.claim-1"]}),
        )
        .unwrap();
        assert_eq!(
            merged["recommendation"],
            json!([{"claim_id":"slot0:provider/model::claim-1", "statement":"Use the bounded parser"}])
        );
    }

    /// VERDICT REFS attempt ids define a claim namespace, so a recommendation of
    /// `<attempt id>.c1` resolves through the round and slot encoded in that id
    /// instead of being refused.
    #[test]
    fn aggregator_verdict_ref_recommendations_resolve_through_round_and_slot() {
        let frozen = json!({
            "verdict_refs": [
                "ct_x-fanout-r0-slot1-kimi-for-coding-k3-00000001-a1",
                "ct_x-fanout-r1-slot1-kimi-for-coding-k3-00000001-a1",
                "ct_x-fanout-r1-slot2-google-antigravity-gemini-3-8-flash-00000002-a1"
            ],
            "verdicts": [
                {"member_id": "slot1:kimi-for-coding/k3", "round": "1",
                 "claims": [{"id": "c1", "statement": "Freeze is sound"}]},
                {"member_id": "slot2:google/antigravity-gemini-3.8-flash", "round": 1,
                 "claims": [{"id": "c1", "statement": "Byte identity holds"}]}
            ]
        });
        let merged = merge_aggregator_narrative(
            &frozen,
            &json!({"narrative": "summary", "recommendation": [
                "ct_x-fanout-r1-slot1-kimi-for-coding-k3-00000001-a1.c1",
                "ct_x-fanout-r1-slot2-google-antigravity-gemini-3-8-flash-00000002-a1.c1"
            ]}),
        )
        .unwrap();
        assert_eq!(
            merged["recommendation"],
            json!([
                {"claim_id": "slot1:kimi-for-coding/k3::c1", "statement": "Freeze is sound"},
                {"claim_id": "slot2:google/antigravity-gemini-3.8-flash::c1", "statement": "Byte identity holds"}
            ])
        );
        // `<member id>.c1`, with a dot in place of `::` and a member id that itself
        // carries dots, must split at the claim suffix rather than the first dot.
        let merged = merge_aggregator_narrative(
            &frozen,
            &json!({"narrative": "summary", "recommendation": [
                "slot1:kimi-for-coding/k3.c1",
                "slot2:google/antigravity-gemini-3.8-flash.c1"
            ]}),
        )
        .unwrap();
        assert_eq!(
            merged["recommendation"],
            json!([
                {"claim_id": "slot1:kimi-for-coding/k3::c1", "statement": "Freeze is sound"},
                {"claim_id": "slot2:google/antigravity-gemini-3.8-flash::c1", "statement": "Byte identity holds"}
            ])
        );
        // An attempt id that names no verdict (round 0 has none stored) is still refused.
        assert!(merge_aggregator_narrative(
            &frozen,
            &json!({"narrative": "summary", "recommendation": [
                "ct_x-fanout-r0-slot1-kimi-for-coding-k3-00000001-a1.c1"
            ]}),
        )
        .is_err());
    }

    /// A decoder refusal recorded by this module carries a top-level permanent
    /// class; the cancel-grace resolver must treat it like a provider 400 and
    /// re-enter the ladder rather than replay the frozen payload.
    #[test]
    fn module_recorded_permanent_class_counts_as_permanent() {
        assert!(provider_error_is_permanent(Some(
            r#"{"code":"synthesizer_output_invalid","class":"permanent","message":"x"}"#
        )));
        assert!(provider_error_is_permanent(Some(
            r#"{"code":"send_failed","provider":{"class":"permanent"}}"#
        )));
        assert!(!provider_error_is_permanent(Some(
            r#"{"code":"cancel_grace_terminal_without_result_superseded"}"#
        )));
        assert!(!provider_error_is_permanent(Some(
            r#"{"code":"send_failed","provider":{"class":"transient"}}"#
        )));
    }

    #[test]
    fn slot_subject_parser_keeps_replacement_provenance_grouped_per_slot() {
        assert_eq!(member_slot("slot0:anthropic/opus"), Some(0));
        assert_eq!(member_slot("slot2:openai/gpt"), Some(2));
        assert_eq!(member_slot("anthropic/opus"), None);
        let metadata = json!({
            "slot": 2,
            "member": {"routeKey":"openai/gpt"},
            "replaces_subject": "slot2:anthropic/opus"
        });
        assert_eq!(metadata["slot"], 2);
        assert_eq!(metadata["replaces_subject"], "slot2:anthropic/opus");
    }

    crate::runtime_tests::spec_campaign::spec::spec_manager_athena_v2_driver_tests_items!();

    #[test]
    fn worker_worktrees_are_not_projects() {
        // A registered session inside a worker checkout does not make it a project.
        for worktree in [
            "/Users/example/data/cortexkit/alfonso/worktrees/project/pool-59",
            "/Users/example/data/cortexkit/alfonso/worktrees/project/bg_000000a1",
            "/Users/example/data/cortexkit/alfonso/worktrees/other/bg_dispatch_000000a1b2c3d4e5f6000001",
        ] {
            assert!(
                ManagerRuntime::is_worker_worktree_dir(worktree),
                "{worktree} is a checkout of a project, not a project"
            );
        }
        for project in [
            "/Users/example/projects/alfonso",
            "/Users/example/projects/cerebellum",
        ] {
            assert!(
                !ManagerRuntime::is_worker_worktree_dir(project),
                "{project} is a real project root"
            );
        }
    }

    #[test]
    fn environment_faults_are_named_and_worker_failures_are_not() {
        // A Magic Context schema fence stops a worker before it reads a single
        // instruction.
        let mc =
            "session_error: Magic Context cannot operate: shared database schema v70 is newer \
                  than this build supports (max v69). A newer OpenCode/Pi instance upgraded the \
                  database; this build fail-closed so it cannot corrupt the cache.";
        assert_eq!(
            environment_fault_reason(Some(mc)),
            Some("magic-context schema fence"),
            "a dead harness must be named, not retried"
        );
        assert_eq!(
            environment_fault_reason(Some(
                "session_error: store schema v9 is newer than this build supports"
            )),
            Some("shared-database schema skew"),
            "the generic skew shape is caught even without the MC banner"
        );

        // Worker-specific failures keep the redispatch ladder: these are exactly
        // the flaky-worker cases three attempts exist for.
        for worker_failure in [
            "session_error: provider returned 503",
            "provider_unreadable: the session's provider was continuously unreadable past the deadline",
            "parent_dirty: uncommitted changes in the parent repository",
        ] {
            assert_eq!(
                environment_fault_reason(Some(worker_failure)),
                None,
                "{worker_failure} is worker-specific and must still redispatch"
            );
        }
        assert_eq!(environment_fault_reason(None), None);
    }

    #[test]
    fn waiting_on_you_names_only_unsatisfied_blockers() {
        // A settled blocker must never be reported as blocking: doing so would park
        // an otherwise ready verify leaf forever in every list view and hide real
        // blockers behind stale rows. The ready_verify SQL already excludes
        // satisfied blockers; this proves the show projection agrees with it.
        let done = |id: &str| (id.to_string(), WorkItemStatus::Done);
        let open = |id: &str| (id.to_string(), WorkItemStatus::Open);

        let all_settled = vec![done("s1"), done("s2")];
        assert!(
            first_unsatisfied_blocker(&all_settled).is_none(),
            "every blocker done: the leaf is actionable, not blocked"
        );

        let one_open = vec![done("s1"), open("s2")];
        assert_eq!(
            first_unsatisfied_blocker(&one_open).as_deref(),
            Some("s2"),
            "the still-open blocker is the one reported"
        );
    }

    // ---------------------------------------------------------------------------
    // ck-projects consumer wiring tests: resolve stamps the project ID,
    // registration is fire-and-forget, and disabled or unreachable configurations
    // fail open (never block a launch, pool fill, or boot).
    // ---------------------------------------------------------------------------

    use crate::manager_runtime::tests::{runtime_with_projects_consumer, FakeProjectsConsumer};
    use crate::projects_consumer::ProjectsResolveResult;
    use prefrontal_core::rooms::types::{BoardPostInput, BoardWriteLane};

    fn seed_liveness_residence(rt: &ManagerRuntime, session_id: &str, harness: prefrontal_core_store::agent_registry::ResidenceHarness) {
        use prefrontal_core_store::agent_registry::{AgentResidence, AgentRole, CreateAgentRow, ResidenceState};
        let machine = rt.store.ensure_local_machine_binding().unwrap();
        rt.store.create_agent_row(&CreateAgentRow {
            name: format!("{harness:?} test head"), tag: "head".into(), role: AgentRole::Head,
            project_id: Some("project-liveness".into()), workspace_id: None, persona_ref: None,
            residence: AgentResidence {
                machine_id: machine.machine_id, harness,
                address_json: if harness == prefrontal_core_store::agent_registry::ResidenceHarness::Pi {
                    json!({"v":1,"route":"pi_plugin","session":session_id,"registration_id":"test-registration","project_root":"/repo","project_id":"project-liveness","connection_epoch":1,"generation":0}).to_string()
                } else {
                    json!({"server":"test","session":session_id,"version":1}).to_string()
                },
                epoch: 0, state: ResidenceState::Live,
            },
            created_at_ms: 1,
        }).unwrap();
    }

    async fn liveness_sessions(
        rt: &ManagerRuntime,
    ) -> Vec<crate::projects_consumer::SessionLivenessEntry> {
        rt.session_liveness_emitter().snapshot_sessions().await
    }

    #[tokio::test]
    async fn board_primary_without_task_emits_liveness_from_candidate_metadata() {
        let consumer = Arc::new(FakeProjectsConsumer::default());
        let rt = runtime_with_projects_consumer(consumer.clone());
        let session_id = "ses-primary-liveness";
        let directory = rt.core_ctx.project_root.to_str().unwrap();
        let owner = RoomIdentity::new("opencode", session_id);
        seed_liveness_residence(&rt, session_id, prefrontal_core_store::agent_registry::ResidenceHarness::OpenCode);
        rt.store
            .board_owner_post(
                &owner,
                &BoardPostInput {
                    lane: BoardWriteLane::Status,
                    block_type: Some("status".to_string()),
                    rev: None,
                    props: Some(json!({ "text": "Working" })),
                    text: None,
                    block_id: Some("status.main".to_string()),
                    send_id: "primary-liveness-board".to_string(),
                    now: Some(10_000),
                },
            )
            .unwrap();
        assert!(rt.work.note_primary_session_evidence(session_id, directory, 10_000));
        assert!(rt.store.get_task_by_session(session_id).unwrap().is_none());

        rt.run_board_liveness_pass(20_000).await;
        let sessions = liveness_sessions(&rt).await;
        assert_eq!(sessions.len(), 1);
        let entry = &sessions[0];
        assert_eq!(entry.session_id, session_id);
        assert_eq!(entry.canonical_root, directory);
        assert_eq!(entry.harness, "opencode");
        assert_eq!(entry.project_id_hint, None);
        assert_eq!(entry.state, SessionLivenessState::Active);
        // The session's recorded activity, not the pass time: a later pass with
        // nothing new publishes the same entry, so the KV writer rewrites nothing.
        assert_eq!(entry.last_activity_ms, 10_000);
        rt.run_board_liveness_pass(21_000).await;
        assert_eq!(liveness_sessions(&rt).await, sessions);
    }

    #[tokio::test]
    async fn runner_head_metadata_reads_skip_model_and_plan() {
        use prefrontal_core_store::runner_head::{RunnerHeadBinding, RunnerHeadObservation};
        let consumer = Arc::new(FakeProjectsConsumer::default());
        let rt = runtime_with_projects_consumer(consumer.clone());

        let session = "ses-metadata-only";
        seed_liveness_residence(&rt, session, prefrontal_core_store::agent_registry::ResidenceHarness::OpenCode);
        let agent_id = rt.store.find_live_agent_id_by_residence_session("opencode", session).unwrap().unwrap();
        let binding = RunnerHeadBinding {
            agent_id, runner_module: "thalamus-harness".into(), harness: "opencode".into(),
            native_session: session.into(), project_root: rt.core_ctx.project_root.to_string_lossy().into_owned(),
            model: json!({}), plan: json!({}), plan_identity: "metadata-plan".into(),
            host_started_at_ms: None, adopted_at_ms: None,
        };
        rt.store.record_runner_head_plan(&binding, 1).unwrap();
        rt.store.mark_runner_head_adopted(&binding.agent_id, &binding.plan_identity, 2).unwrap();
        let binding = rt.store.runner_head_binding(&binding.agent_id).unwrap().unwrap();
        rt.store.record_runner_head_observation(&binding, &RunnerHeadObservation {
            busy: Some(true), observed_at_ms: Some(11_000), ..Default::default()
        }).unwrap();
        let head = rt.store.typed_runner_head_for(&binding).unwrap().unwrap();
        let mut next = head.state.clone();
        next.details = serde_json::from_value(json!({
            "pending_failure":{"generation":1,"reason":"restart failed"},
            "fixed_member_changes":{"interactive":{"since_ms":3,"confirmed_at_ms":3,"old_value":true,"new_value":false}}
        })).unwrap();
        assert!(rt.store.record_typed_runner_head_state(&binding, &head.state, &next, None, 3).unwrap());
        // These consumers need identity and measured state, not the potentially
        // large model or frozen plan. Invalid JSON detects accidental decoding.
        rt.store.with_agent_identity_read(|conn, _| conn.execute(
            "UPDATE runner_head_binding SET model_json='invalid',plan_json='invalid'", []
        ).map(|_| ())).unwrap();
        assert_eq!(crate::runner_head_refresh::pending_failure_samples(&rt.store).unwrap()[0]["agent_id"], binding.agent_id);
        assert_eq!(crate::runner_head_refresh::fixed_member_samples(&rt.store).unwrap()[0]["member"], "interactive");
        rt.run_board_liveness_pass(12_000).await;
        assert_eq!(liveness_sessions(&rt).await[0].state, SessionLivenessState::Active);
    }

    #[tokio::test]
    async fn runner_head_liveness_uses_bindings_without_primary_session_evidences() {
        use prefrontal_core_store::runner_head::{RunnerHeadBinding, RunnerHeadObservation};
        let consumer = Arc::new(FakeProjectsConsumer::default());
        let rt = runtime_with_projects_consumer(consumer.clone());

        let session = "ses-runner-liveness";
        seed_liveness_residence(&rt, session, prefrontal_core_store::agent_registry::ResidenceHarness::OpenCode);
        let agent_id = rt.store.find_live_agent_id_by_residence_session("opencode", session).unwrap().unwrap();
        let binding = RunnerHeadBinding {
            agent_id, runner_module: "thalamus-harness".into(), harness: "opencode".into(),
            native_session: session.into(), project_root: rt.core_ctx.project_root.to_string_lossy().into_owned(),
            model: json!({"provider":"p", "model":"m"}), plan: json!({}), plan_identity: "liveness-plan".into(),
            host_started_at_ms: None, adopted_at_ms: None,
        };
        rt.store.record_runner_head_plan(&binding, 1).unwrap();
        rt.store.mark_runner_head_adopted(&binding.agent_id, &binding.plan_identity, 2).unwrap();
        let binding = rt.store.runner_head_binding(&binding.agent_id).unwrap().unwrap();
        assert!(rt.store.list_primary_session_evidence().unwrap().is_empty());
        rt.run_board_liveness_pass(10_000).await;
        assert!(liveness_sessions(&rt).await.is_empty(), "no measurement is unknown");

        let mut reading = RunnerHeadObservation { busy: Some(true), observed_at_ms: Some(11_000), ..Default::default() };
        assert!(rt.store.record_runner_head_observation(&binding, &reading).unwrap());
        rt.run_board_liveness_pass(12_000).await;
        let call = liveness_sessions(&rt).await[0].clone();
        assert_eq!(call.session_id, session);
        assert_eq!(call.state, SessionLivenessState::Active);
        assert_eq!(call.canonical_root, binding.project_root);
        assert_eq!(call.harness, "opencode");
        assert_eq!(call.last_activity_ms, 11_000, "the head's activity clock, not the pass time");
        rt.run_board_liveness_pass(13_000).await;
        assert_eq!(liveness_sessions(&rt).await[0], call);

        reading.busy = Some(false);
        reading.observed_at_ms = Some(17_000);
        assert!(rt.store.record_runner_head_observation(&binding, &reading).unwrap());
        rt.run_drains().await;
        let idle = liveness_sessions(&rt).await[0].clone();
        assert_eq!(idle.state, SessionLivenessState::Idle);
        assert_eq!(idle.last_activity_ms, 17_000);
        assert!(rt.store.list_primary_session_evidence().unwrap().is_empty());
    }

    #[tokio::test]
    async fn runner_head_liveness_unknown_does_not_fall_back_to_an_old_plugin_candidate() {
        let consumer = Arc::new(FakeProjectsConsumer::default());
        let rt = runtime_with_projects_consumer(consumer.clone());
        let session = "ses-runner-no-reading";
        seed_liveness_residence(&rt, session, prefrontal_core_store::agent_registry::ResidenceHarness::OpenCode);
        let agent_id = rt.store.find_live_agent_id_by_residence_session("opencode", session).unwrap().unwrap();
        assert!(rt.work.note_primary_session_evidence(session, rt.core_ctx.project_root.to_str().unwrap(), 1));
        rt.store.record_runner_head_plan(&prefrontal_core_store::runner_head::RunnerHeadBinding {
            agent_id: agent_id.clone(), runner_module: "thalamus-harness".into(), harness: "opencode".into(),
            native_session: session.into(), project_root: rt.core_ctx.project_root.to_string_lossy().into_owned(),
            model: json!({}), plan: json!({}), plan_identity: "p".into(), host_started_at_ms: None, adopted_at_ms: None,
        }, 1).unwrap();
        rt.store.mark_runner_head_adopted(&agent_id, "p", 2).unwrap();
        rt.run_board_liveness_pass(20_000).await;
        assert!(liveness_sessions(&rt).await.is_empty());
    }

    #[tokio::test]
    async fn board_pi_head_emits_liveness_with_pi_harness() {
        let consumer = Arc::new(FakeProjectsConsumer::default());
        let rt = runtime_with_projects_consumer(consumer.clone());
        let session_id = "ses-pi-liveness";
        let directory = rt.core_ctx.project_root.to_str().unwrap();
        let owner = RoomIdentity::new("pi", session_id);
        seed_liveness_residence(&rt, session_id, prefrontal_core_store::agent_registry::ResidenceHarness::Pi);
        rt.store.board_owner_post(&owner, &BoardPostInput {
            lane: BoardWriteLane::Status, block_type: Some("status".into()), rev: None,
            props: Some(json!({"text":"Working"})), text: None, block_id: Some("status.main".into()),
            send_id: "pi-liveness-board".into(), now: Some(10_000),
        }).unwrap();
        assert!(rt.work.note_primary_session_evidence(session_id, directory, 10_000));
        rt.run_board_liveness_pass(20_000).await;
        assert_eq!(liveness_sessions(&rt).await[0].harness, "pi");
    }


    #[tokio::test]
    async fn unregistered_liveness_candidate_emits_nothing() {
        let consumer = Arc::new(FakeProjectsConsumer::default());
        let rt = runtime_with_projects_consumer(consumer.clone());
        let session_id = "ses-unknown-liveness";
        assert!(rt.work.note_primary_session_evidence(session_id, rt.core_ctx.project_root.to_str().unwrap(), 10_000));
        rt.run_board_liveness_pass(20_000).await;
        tokio::time::sleep(Duration::from_millis(10)).await;
        assert!(liveness_sessions(&rt).await.is_empty());
    }

    #[tokio::test]
    async fn managed_task_liveness_keeps_task_derived_metadata() {
        let consumer = Arc::new(FakeProjectsConsumer::default());
        let rt = runtime_with_projects_consumer(consumer.clone());
        let session_id = "ses-managed-liveness";
        let recorded = rt
            .store
            .record_task(
                &RecordTaskInput {
                    background_task_id: "bg-managed-liveness".to_string(),
                    parent_session_id: Some("ses-parent".to_string()),
                    parent_directory: Some("/repo/parent".to_string()),
                    agent: Some("mason".to_string()),
                    status_snapshot: "running".to_string(),
                    task_state: Some("running".to_string()),
                    owner_provider_id: Some("prov-worker".to_string()),
                    worktree_json: Some(
                        r#"{"path":"/repo/managed-worktree","branch":"task","baseSha":"base","repoRoot":"/repo","projectIdHint":"proj-managed"}"#
                            .to_string(),
                    ),
                    ..Default::default()
                },
                10_000,
            )
            .unwrap();
        rt.store
            .set_task_session(
                "bg-managed-liveness",
                session_id,
                recorded.row_version,
                10_001,
            )
            .unwrap();

        rt.work.emit_session_liveness_transition(rt.work_context().ports,
            session_id,
            SessionLivenessState::Idle,
            20_000,
            SessionLivenessMetadata::ManagedTask,
        );
        let sessions = liveness_sessions(&rt).await;
        assert_eq!(sessions.len(), 1);
        let entry = &sessions[0];
        assert_eq!(entry.session_id, session_id);
        assert_eq!(entry.canonical_root, "/repo/managed-worktree");
        assert_eq!(entry.harness, "mason");
        assert_eq!(entry.project_id_hint.as_deref(), Some("proj-managed"));
        assert_eq!(entry.state, SessionLivenessState::Idle);
    }

    /// A resolve hit stamps project_id_hint into the worktree record. The stamp
    /// is observability only: nothing branches on it yet.
    #[tokio::test]
    async fn resolve_hit_stamps_project_id_hint() {
        let consumer = Arc::new(FakeProjectsConsumer::default());
        *consumer.resolve_result.lock().unwrap() = Some(ProjectsResolveResult {
            project_id: "proj-42".to_string(),
            workspace_id: Some("ws-1".to_string()),
            via: None,
            generation: None,
            workspace_root: None,
            implicit: None,
        });
        let rt = runtime_with_projects_consumer(consumer.clone());

        // Plan a worktree via the public path (uses the fake consumer's resolve).
        let cfg = crate::worktree::WorktreesConfig {
            root: rt.core_ctx.worktrees.lock().unwrap().root.clone(),
            ..Default::default()
        };
        let dir = prefrontal_test_support::scratch_root().join(format!(
            "w1-resolve-hit-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        // Init a git repo so plan_task_worktree can rev-parse.
        std::process::Command::new("git")
            .args(["init"])
            .current_dir(&dir)
            .output()
            .unwrap();
        std::fs::write(dir.join("README.md"), "init\n").unwrap();
        std::process::Command::new("git")
            .args(["add", "."])
            .current_dir(&dir)
            .output()
            .unwrap();
        // Explicit identity: CI runners have no global git config, and a failed
        // init commit surfaces later as "ambiguous argument 'HEAD'" at plan time.
        std::process::Command::new("git")
            .args([
                "-c",
                "user.email=t@t",
                "-c",
                "user.name=t",
                "commit",
                "-m",
                "init",
            ])
            .current_dir(&dir)
            .output()
            .unwrap();

        let wt = crate::worktree::plan_task_worktree(
            &cfg,
            "bg_w1_hit",
            "test",
            dir.to_string_lossy().as_ref(),
        )
        .unwrap()
        .unwrap();
        assert!(
            wt.project_id_hint.is_none(),
            "plan_task_worktree itself must not stamp the hint (it has no consumer)"
        );

        // The resolve happens in the launch path, not in plan_task_worktree.
        // Simulate the resolve call the launch path makes.
        let resolved = rt
            .projects_consumer()
            .resolve(dir.to_string_lossy().as_ref())
            .await;
        assert_eq!(resolved.as_ref().unwrap().project_id, "proj-42");
        assert_eq!(consumer.resolve_calls.lock().unwrap().len(), 1);
    }

    /// A resolve that times out or is disabled leaves project_id_hint absent (no key, never null).
    /// The launch path proceeds without it.
    #[tokio::test]
    async fn resolve_timeout_leaves_hint_absent() {
        let consumer = Arc::new(FakeProjectsConsumer::default());
        // Hang the resolve so the 3s timeout fires.
        consumer
            .hang_resolve
            .store(true, std::sync::atomic::Ordering::Relaxed);
        let rt = runtime_with_projects_consumer(consumer.clone());

        let dir = prefrontal_test_support::scratch_root().join(format!(
            "w1-resolve-timeout-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();

        // The launch path wraps resolve in a 3s timeout. Simulate that here.
        let resolved = tokio::time::timeout(
            Duration::from_secs(3),
            rt.projects_consumer()
                .resolve(dir.to_string_lossy().as_ref()),
        )
        .await;
        // Timeout → Err(Elapsed) → hint stays None.
        assert!(resolved.is_err());

        // The consumer was called (the hang started), but no result came back.
        assert_eq!(consumer.resolve_calls.lock().unwrap().len(), 1);
    }

    /// A disabled registry (default) returns None from resolve and never blocks.
    #[tokio::test]
    async fn disabled_registry_returns_none() {
        let consumer: Arc<dyn crate::projects_consumer::ProjectsConsumer> =
            Arc::new(crate::projects_consumer::DisabledProjectsConsumer);
        let result = consumer.resolve("/any/repo").await;
        assert!(result.is_none());
        assert!(!consumer.is_connected());
    }

    /// Config: projects_registry disabled by default. Enabling without a reachable
    /// daemon must leave launches/pool/boot fully functional (red-proof: the
    /// disabled consumer returns None instantly, never hanging).
    #[tokio::test]
    async fn config_disabled_default_red_proof() {
        // Default config → disabled consumer → resolve returns None instantly.
        let config = crate::projects_consumer::ProjectsRegistryConfig::default();
        assert!(!config.enabled);
        let consumer =
            crate::projects_consumer::build_projects_consumer(&config, Path::new("/repo"));
        assert!(!consumer.is_connected());

        // Enabling without a connection path → still disabled (fail open).
        let config_enabled_no_conn = crate::projects_consumer::ProjectsRegistryConfig {
            enabled: true,
            connection: None,
        };
        let consumer2 = crate::projects_consumer::build_projects_consumer(
            &config_enabled_no_conn,
            Path::new("/repo"),
        );
        assert!(!consumer2.is_connected());

        // Enabling with a nonexistent connection file → still disabled (fail open).
        let config_enabled_bad_path = crate::projects_consumer::ProjectsRegistryConfig {
            enabled: true,
            connection: Some("/nonexistent/conn.json".to_string()),
        };
        let consumer3 = crate::projects_consumer::build_projects_consumer(
            &config_enabled_bad_path,
            Path::new("/repo"),
        );
        assert!(!consumer3.is_connected());

        // All disabled consumers resolve instantly (no hang, under 4s).
        let start = std::time::Instant::now();
        let _ = consumer.resolve("/repo").await;
        let _ = consumer2.resolve("/repo").await;
        let _ = consumer3.resolve("/repo").await;
        let elapsed = start.elapsed();
        assert!(
            elapsed < Duration::from_secs(4),
            "disabled consumers must resolve instantly, took {elapsed:?}"
        );
    }

    #[test]
    fn full_ask_reminder_targets_a_workers_question_by_its_id_and_others_by_task_or_campaign() {
        for (task, asker, target) in [
            (Some("bg_worker"), "ses_worker", Some("bg_worker")),
            (Some("wi_item"), "ses_worker", Some("wi_item")),
            (Some("wi:ct_campaign:0:s2"), "ct_campaign", Some("wi:ct_campaign:0:s2")),
            (None, "ct_campaign", Some("ct_campaign")),
            (None, "ses_unknown", None),
        ] {
            let ask: AskRequest = serde_json::from_value(json!({
                "requestID": "ask_question", "purpose": "general", "recipientKind": "parent_session",
                "askerSessionID": asker, "taskID": task, "question": "Which route?",
                "answerKind": "free_form", "urgency": "normal", "blocking": true, "askedAt": 0
            })).unwrap();
            assert_eq!(work_prompt_target(&ask), target);
            let text = format_full_ask_reminder(&ask.request_id, &ask.question, work_prompt_target(&ask));
            // Text to a worker's own id is a message to it, not an answer.
            let answer = if target == Some("bg_worker") { Some("ask_question") } else { target };
            let instruction = match answer {
                Some(id) => format!("Answer with: work(action=\"prompt\", id=\"{id}\", prompt=\"<your answer>\")"),
                None => "Find the item or campaign with work(action=\"list\"), then answer with work(action=\"prompt\", id=\"<item or campaign id>\", prompt=\"<your answer>\")".to_string(),
            };
            assert_eq!(text, format!("- Ask id: ask_question\n  Question: Which route?\n  {instruction}"));
        }
    }


    #[test]
    fn a_stored_retention_row_from_the_removed_settings_is_ignored_on_restart() {
        // Retention used to be a settings block saved for restart. Its values
        // are fixed now, so a row an older version saved must not override them.
        let rt = runtime();
        rt.store
            .save_module_config(
                "retention",
                &json!({"retention": {"enabled": false, "task_blob_days": 0}}).to_string(),
                0,
            )
            .unwrap();
        rt.rehydrate_module_config();
        assert_eq!(
            *rt.aging_retention_config.lock().unwrap(),
            RetentionAgingConfig::default()
        );
    }

    /// Startup mode wins over stored rows in both directions and stays fixed
    /// even when the operator stages a new config for the next restart.
    #[test]
    fn projects_registry_startup_mode_cannot_be_flipped_by_stored_config() {
        for enabled in [true, false] {
            let rt = runtime();
            rt.store.save_module_config("projects_registry", &json!({ "enabled": !enabled }).to_string(), 0).unwrap();
            let startup = ProjectsRegistryConfig {
                enabled,
                connection: enabled.then(|| rt.core_ctx.connection_file.to_string_lossy().into_owned()),
            };
            rt.rehydrate_module_config_with_projects_registry(startup.clone());
            assert_eq!(*rt.projects_registry_config.lock().unwrap(), startup);
            let before = rt.core_ctx.projects_consumer.load();
            // Stage a new stored config directly: the row is only read back at
            // boot, so the frozen process config cannot move.
            rt.store
                .save_module_config("projects_registry", &json!({ "enabled": !enabled }).to_string(), 0)
                .unwrap();
            assert!(Arc::ptr_eq(&before, &rt.core_ctx.projects_consumer.load()));
            rt.rehydrate_module_config();
            assert_eq!(*rt.projects_registry_config.lock().unwrap(), startup);
        }
    }

    /// The e2e harness switches the registry off with its own variable, in
    /// diagnostics-on and diagnostics-off rigs alike (the latter prove diagnostic
    /// ops refuse, and still have no registry to reach). Only the exact value
    /// switches it; anything else leaves the production default in place.
    #[test]
    fn projects_registry_disable_seam_is_the_exact_registry_variable() {
        // The body sets PREFRONTAL_CORE_PROJECTS_REGISTRY and
        // PREFRONTAL_CORE_DIAGNOSTICS, which are process-wide. Setting them in
        // the test process leaked into tests running on other threads under a
        // plain parallel `cargo test`: the default-connection test above then
        // read `disabled` and failed. So the parent re-runs just this test in a
        // child process that owns its environment, and the body runs there.
        const CHILD: &str = "PREFRONTAL_PROJECTS_REGISTRY_SEAM_CHILD";
        if std::env::var_os(CHILD).is_none() {
            let name = format!(
                "{}::projects_registry_disable_seam_is_the_exact_registry_variable",
                module_path!()
                    .split_once("::")
                    .expect("module path has a crate prefix")
                    .1
            );
            let output = std::process::Command::new(prefrontal_test_support::current_test_exe().unwrap())
                .args(["--exact", &name, "--test-threads", "1", "--nocapture"])
                .env(CHILD, "1")
                .env_remove("PREFRONTAL_CORE_PROJECTS_REGISTRY")
                .env_remove("PREFRONTAL_CORE_DIAGNOSTICS")
                .output()
                .unwrap();
            let stdout = String::from_utf8_lossy(&output.stdout);
            assert!(
                output.status.success(),
                "seam child failed: {stdout}\n{}",
                String::from_utf8_lossy(&output.stderr)
            );
            // A filter that matched nothing would also exit 0.
            assert!(
                stdout.contains("1 passed"),
                "seam child ran no test: {stdout}"
            );
            return;
        }
        std::env::remove_var("PREFRONTAL_CORE_DIAGNOSTICS");
        std::env::set_var("PREFRONTAL_CORE_PROJECTS_REGISTRY", "off");
        let rt = runtime();
        rt.rehydrate_module_config();
        let other_value = rt.projects_registry_config.lock().unwrap().clone();
        std::env::set_var("PREFRONTAL_CORE_PROJECTS_REGISTRY", "disabled");
        let rt = runtime();
        rt.rehydrate_module_config();
        let without_diagnostics = rt.projects_registry_config.lock().unwrap().clone();
        std::env::set_var("PREFRONTAL_CORE_DIAGNOSTICS", "1");
        let rt = runtime();
        rt.rehydrate_module_config();
        let with_diagnostics = rt.projects_registry_config.lock().unwrap().clone();
        assert!(
            other_value.enabled,
            "only the exact value switches the registry off: {other_value:?}"
        );
        assert!(
            !without_diagnostics.enabled,
            "the switch stands without the diagnostics seam: {without_diagnostics:?}"
        );
        assert!(!with_diagnostics.enabled, "and with it: {with_diagnostics:?}");
        assert_eq!(without_diagnostics.connection, None);
    }

    #[test]
    fn agent_details_retention_cadence_preserves_open_and_recent_rows() {
        let rt = runtime();
        let now = 100 * 24 * 60 * 60 * 1_000;
        let cutoff = now - THIRTY_DAYS_MS;
        rt.aging_retention_config.lock().unwrap().enabled = false;
        for i in 0..=RETENTION_CHUNK {
            let id = format!("expired-{i:03}");
            rt.store.record_agent_sidekick_work(&id, "details-agent", &id, 1).unwrap();
            rt.store.finish_agent_sidekick_work(&id, "answered", cutoff - 1).unwrap();
            rt.store.record_agent_work_session(&id, cutoff - 1).unwrap();
        }
        for (id, ended) in [("open", None), ("recent", Some(now - 1)), ("boundary", Some(cutoff))] {
            rt.store.record_agent_sidekick_work(id, "details-agent", id, 1).unwrap();
            if let Some(ended) = ended { rt.store.finish_agent_sidekick_work(id, "answered", ended).unwrap(); }
        }
        rt.store.record_agent_work_session("recent", now - 1).unwrap();
        rt.store.record_agent_work_session("boundary", cutoff).unwrap();
        rt.run_retention_maintenance(now);
        let work = rt.store.agent_details_work("details-agent", None, RETENTION_CHUNK + 4).unwrap();
        assert_eq!(work.len(), 4, "the cadence deletes at most one chunk per table");
        assert_eq!(work.iter().filter(|r| r.id.starts_with("expired-")).count(), 1);
        for i in 0..=RETENTION_CHUNK {
            assert_eq!(rt.store.agent_work_session_registered(&format!("expired-{i:03}")).unwrap(), i == RETENTION_CHUNK);
        }
        rt.run_retention_maintenance(now);
        let mut ids = rt.store.agent_details_work("details-agent", None, 10).unwrap().into_iter().map(|r| r.id).collect::<Vec<_>>();
        ids.sort();
        assert_eq!(ids, ["boundary", "open", "recent"]);
        assert!(!rt.store.agent_work_session_registered(&format!("expired-{RETENTION_CHUNK:03}")).unwrap());
        assert!(rt.store.agent_work_session_registered("recent").unwrap());
        assert!(rt.store.agent_work_session_registered("boundary").unwrap());
    }

    #[test]
    fn retention_cadence_prunes_delivered_wake_history_and_keeps_undelivered_fires() {
        use prefrontal_core_store::agent_registry::{
            AgentResidence, CreateAgentRow, ResidenceState,
        };

        const DAY_MS: i64 = 24 * 60 * 60 * 1_000;
        let rt = runtime();
        let now = 100 * DAY_MS;
        let machine = rt.store.ensure_local_machine_binding().unwrap();
        let agent_id = rt
            .store
            .create_agent_row(&CreateAgentRow {
                name: "Retention Head".to_owned(),
                tag: "retention-head".to_owned(),
                role: AgentRole::Head,
                project_id: Some("retention-project".to_owned()),
                workspace_id: None,
                persona_ref: None,
                residence: AgentResidence {
                    machine_id: machine.machine_id,
                    harness: ResidenceHarness::OpenCode,
                    address_json: r#"{"server":"server","session":"session","version":1}"#
                        .to_owned(),
                    epoch: 0,
                    state: ResidenceState::Live,
                },
                created_at_ms: 1,
            })
            .unwrap()
            .agent_id;
        let enqueue = |key: &str, created_at: i64| {
            rt.store
                .enqueue_wake_fire(&CreateWakeFireInput {
                    episode_key: None,
                origin_flow_id: None,
                    origin_flow_version: None,
                    claimed_kind: None,
                    requested_action: None,
                    action_cap: None,
                    agent_id: agent_id.clone(),
                    source_kind: WakeSourceKind::ExternalEvent,
                    source_key: "retention-source".to_owned(),
                    input_key: key.to_owned(),
                    user_prose: "Retention event".to_owned(),
                    machine_value: json!({"key": key}),
                    delivery_directory: Some("/tmp/project".to_owned()),
                    delivery_action: UrgencyAction::Piggyback,
                    due_at: created_at,
                    created_at,
                })
                .unwrap()
        };
        let delivered = enqueue("cadence-delivered", now - 31 * DAY_MS);
        let pending = enqueue("cadence-undelivered", now - 90 * DAY_MS);
        rt.store
            .mark_wake_fires_delivered(
                std::slice::from_ref(&delivered.fire_id),
                "cadence-effect",
                &"c".repeat(64),
                now - 31 * DAY_MS,
            )
            .unwrap();

        rt.run_retention_maintenance(now);

        assert!(rt
            .store
            .get_wake_fire_by_input(
                &agent_id,
                WakeSourceKind::ExternalEvent,
                "cadence-delivered",
            )
            .unwrap()
            .is_none());
        assert_eq!(
            rt.store
                .get_wake_fire_by_input(
                    &agent_id,
                    WakeSourceKind::ExternalEvent,
                    "cadence-undelivered",
                )
                .unwrap()
                .unwrap()
                .fire_id,
            pending.fire_id,
            "an undelivered wake remains an outstanding source obligation"
        );
    }

    #[test]
    fn retention_cadence_leaves_room_event_bytes_untouched() {
        const DAY_MS: i64 = 24 * 60 * 60 * 1000;
        let rt = runtime();
        let conn = rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap();
        conn.execute(
            "INSERT INTO rooms (room_id,mode,join_policy,title,created_by_harness,created_by_session_id,state,min_quorum,start_deadline_at,entry_grace_ms,stage_timeout_ms,adjourn_deadline_ms,max_meeting_lifetime_ms,start_policy,created_at,updated_at,state_changed_at) VALUES ('room_retention_pin','meeting','invite_only','r','opencode','chair','adjourned',1,1,1,1,1,1,'cancel',1,1,1)",
            [],
        )
        .unwrap();
        conn.execute_batch("INSERT INTO room_events (room_id,seq,kind,author_kind,body_json,created_at) VALUES ('room_retention_pin',1,'post','system','{\\\"body\\\":1}',1),('room_retention_pin',2,'adjourn','system','{\\\"body\\\":2}',2)").unwrap();
        let before: String = conn
            .query_row(
                "SELECT group_concat(seq || ':' || body_json, '|') FROM room_events WHERE room_id='room_retention_pin' ORDER BY seq",
                [],
                |row| row.get(0),
            )
            .unwrap();
        rt.run_retention_maintenance(100 * DAY_MS);
        let after: String = conn
            .query_row(
                "SELECT group_concat(seq || ':' || body_json, '|') FROM room_events WHERE room_id='room_retention_pin' ORDER BY seq",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(
            after, before,
            "room history is product data, never retention overhead"
        );
    }

    /// An inbox receipt is kept seven days after its item ends
    /// (`INBOX_RECEIPT_RETENTION_MS`), and a phone message's replay row is kept
    /// only while its item's receipt exists. One retention pass deletes both once
    /// that window has passed. A room-post receipt stays as long as its item,
    /// thirty days after its end: rebuilding a shared room replays its old
    /// posts, and the receipt is what keeps them from arriving again.
    #[test]
    fn retention_cadence_prunes_old_inbox_receipts_and_their_phone_messages() {
        const DAY_MS: i64 = 24 * 60 * 60 * 1000;
        let rt = runtime();
        // The fixture does not spawn the post-startup index builder.
        rt.store.prepare_inbox_delivery_retention_indexes().unwrap();
        let conn = rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap();
        conn.execute_batch(
            r#"INSERT INTO inbox_item(item_id,principal,delegated_source,target_kind,target_id,family,
                 source_json,idempotency_key,notice_json,attention,deliver_after_ms,state,landing_kind,
                 notice_state,created_at_ms,terminal_at_ms)
               VALUES('r7-item','user','user_message','head','r7-head','user_message',
                 '{"key":"r7-effect","session":"r7-session","client_message_id":"r7-uuid"}',
                 'r7-key','{}','wake',0,'landed','body','named',100,100),
                 ('r7-room-item','core','room_post','head','r7-head','room_post','{}',
                 'room_fold:r7-room:r7-head:1','{}','wake',0,'landed','body','named',100,100);
               INSERT INTO inbox_receipt(principal,delegated_source,target_kind,target_id,
                 idempotency_key,equality_hash,item_id,result_json)
               VALUES('user','user_message','head','r7-head','r7-key','r7-hash','r7-item','{}'),
                 ('core','room_post','head','r7-head','room_fold:r7-room:r7-head:1','r7-hash',
                 'r7-room-item','{}');
               INSERT INTO phone_message(session,client_message_id,content_digest,effect_id,
                 outcome_json,created_at)
               VALUES('r7-session','r7-uuid','r7-digest','r7-effect','{}',100);"#,
        )
        .unwrap();
        let count = |sql: &str| conn.query_row(sql, [], |row| row.get::<_, i64>(0)).unwrap();
        // Thirty days after the items landed: past the receipt's seven days and
        // the phone message's 48 hours.
        rt.run_retention_maintenance(100 + 30 * DAY_MS);
        assert_eq!(
            count("SELECT count(*) FROM inbox_receipt WHERE item_id='r7-item'"),
            0,
            "a receipt whose item landed 30 days ago is past its seven-day retention"
        );
        assert_eq!(
            count("SELECT count(*) FROM phone_message WHERE effect_id='r7-effect'"),
            0,
            "a phone message 30 days old outlives its 48-hour retention only while its receipt stays"
        );
        assert_eq!(
            count("SELECT count(*) FROM inbox_receipt WHERE item_id='r7-room-item'"),
            1,
            "a room-post receipt is kept for its item's thirty days"
        );
        rt.run_retention_maintenance(101 + 30 * DAY_MS);
        assert_eq!(
            count("SELECT count(*) FROM inbox_receipt") + count("SELECT count(*) FROM inbox_item"),
            0,
            "then both go"
        );
    }

    /// A shared-room write receipt is kept seven days after the write's
    /// outcome; one retention pass deletes it once that window has passed. A
    /// write still sending keeps its receipt.
    #[test]
    fn retention_cadence_prunes_finished_shared_room_write_receipts() {
        const DAY_MS: i64 = 24 * 60 * 60 * 1000;
        let rt = runtime();
        let conn = rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap();
        conn.execute_batch(
            "INSERT INTO room_hub_request(room_id,caller_key,send_id,event_id,fingerprint,outcome,finished_at)
             VALUES('r14-room','r14-key','r14-finished','r14-ev-1','fp','committed',100),
                   ('r14-room','r14-key','r14-sending','r14-ev-2','fp','sending',NULL);",
        )
        .unwrap();
        let count = |sql: &str| conn.query_row(sql, [], |row| row.get::<_, i64>(0)).unwrap();
        rt.run_retention_maintenance(100 + 6 * DAY_MS);
        assert_eq!(
            count("SELECT count(*) FROM room_hub_request WHERE send_id='r14-finished'"),
            1,
            "inside its seven days the receipt stays"
        );
        rt.run_retention_maintenance(100 + 30 * DAY_MS);
        assert_eq!(
            count("SELECT count(*) FROM room_hub_request WHERE send_id='r14-finished'"),
            0,
            "a receipt whose write finished 30 days ago is past its seven-day retention"
        );
        assert_eq!(
            count("SELECT count(*) FROM room_hub_request WHERE send_id='r14-sending'"),
            1,
            "a write still sending keeps its receipt"
        );
    }
    #[test]
    fn scheduled_retention_prunes_awaited_work_in_bounded_passes() {
        use prefrontal_core_store::awaited_work::{DELIVERED_RETENTION_MS, ITEM_RETENTION_MS};

        let rt = runtime();
        rt.set_retention_config_op(json!({ "retention": { "enabled": false } }))
            .unwrap();
        let conn = rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap();
        let now = ITEM_RETENTION_MS + 2 * DELIVERED_RETENTION_MS;
        let rows_per_kind = crate::manager_runtime::RETENTION_CHUNK as i64 + 2;
        conn.execute(
            "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM n WHERE i<?1)
             INSERT INTO awaited_work (module_id, work_key, owner_kind, owner_id, label, state,
                   instance, opened_at_ms, ended_at_ms, delivered_at_ms, summary)
             SELECT 'test', 'old-'||i, 'head', 'scope', 'work', 'cancelled', 'test', 1, 1, NULL, NULL FROM n
             UNION ALL
             SELECT 'test', 'landed-'||i, 'head', 'scope', 'work', 'done', 'test', 1, ?2, ?2, 'result' FROM n
             UNION ALL
             SELECT 'test', 'pending', 'head', 'scope', 'work', 'done', 'test', 1, 1, NULL, 'pending result'",
            rusqlite::params![rows_per_kind, now - 2 * DELIVERED_RETENTION_MS],
        )
        .unwrap();
        let retained = || {
            conn.query_row(
                "SELECT count(*) FILTER (WHERE state='cancelled'),
                        count(*) FILTER (WHERE delivered_at_ms IS NOT NULL AND summary IS NOT NULL),
                        count(*) FILTER (WHERE delivered_at_ms IS NOT NULL),
                        count(*) FILTER (WHERE work_key='pending' AND summary='pending result')
                 FROM awaited_work WHERE module_id='test'",
                [],
                |row| Ok((row.get::<_, i64>(0)?, row.get::<_, i64>(1)?, row.get::<_, i64>(2)?, row.get::<_, i64>(3)?)),
            )
            .unwrap()
        };

        assert_eq!(retained(), (rows_per_kind, rows_per_kind, rows_per_kind, 1));
        rt.run_retention_maintenance(now);
        assert_eq!(retained(), (2, 2, rows_per_kind, 1));
        rt.run_retention_maintenance(now + 30_000);
        assert_eq!(retained(), (0, 0, rows_per_kind, 1));
    }

    #[test]
    fn retention_aging_runs_eagerly_then_once_per_ten_minutes() {
        const DAY_MS: i64 = 24 * 60 * 60 * 1000;
        const TICK_MS: i64 = 30_000;
        const AGING_INTERVAL_MS: i64 = 10 * 60_000;
        let rt = runtime();
        let now = 100 * DAY_MS;
        let old = now - 31 * DAY_MS;
        let conn = rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap();
        let insert_due_rows = |suffix: &str| {
            let consult_id = format!("ct_aging_cadence_{suffix}");
            let attempt_id = format!("at_aging_cadence_{suffix}");
            let task_id = format!("bg_aging_cadence_{suffix}");
            conn.execute(
                "INSERT INTO consult
                 (consult_id, consult_kind, caller_kind, caller_directory, prompt_json, resolved_scope_json, phase, round, phase_epoch, created_at, updated_at, caller_origin_dir, caller_project_id, caller_project_id_provisional, caller_project_id_provisional_since, effective_config_json)
                 VALUES (?1, 'spec', 'primary', '/tmp', '{}', '{}', 'fanout', -1, 0, ?2, ?2, '/tmp', 'fixture-project', 0, NULL, json_object('maxPanelSize',5,'iqFloor',json_object('audit',70.0,'designReview',70.0,'diagnose',80.0,'evaluate',60.0,'explain',50.0),'gather',json_object('maxPackageTokens',json_object('audit',48000,'designReview',40000,'diagnose',32000,'evaluate',24000,'explain',12000),'maxSteps',80)))",
                rusqlite::params![consult_id, old],
            )
            .unwrap();
            conn.execute(
                "INSERT INTO llm_attempt
                 (attempt_id,consult_id,consult_kind,phase,round,subject_key,attempt_n,replacement_n,
                  phase_epoch,input_evidence_watermark,payload_digest,session_id,
                  send_id,state,next_action_at,created_at)
                 VALUES (?1,?2,'spec','classify',-1,?1,1,0,0,0,'digest','session',?1,
                         'replied',0,?3)",
                rusqlite::params![attempt_id, consult_id, old],
            )
            .unwrap();
            conn.execute("INSERT INTO llm_attempt_body VALUES (?1,'{}')", [&attempt_id]).unwrap();
            conn.execute(
                "INSERT INTO manager_task
                 (background_task_id,prompt,system_content,parent_tools_json,fallback_chain_json,
                  task_state,status_snapshot,completed_at,time_created,time_updated)
                 VALUES (?1,'prompt','system','{}','{}','completed','completed',?2,1,?2)",
                rusqlite::params![task_id, old],
            )
            .unwrap();
        };
        let payload = |suffix: &str| -> Option<String> {
            conn.query_row(
                "SELECT b.send_payload_json FROM llm_attempt a LEFT JOIN llm_attempt_body b USING (attempt_id) WHERE a.attempt_id=?1",
                rusqlite::params![format!("at_aging_cadence_{suffix}")],
                |row| row.get(0),
            )
            .unwrap()
        };
        let prompt = |suffix: &str| -> Option<String> {
            conn.query_row(
                "SELECT prompt FROM manager_task WHERE background_task_id=?1",
                rusqlite::params![format!("bg_aging_cadence_{suffix}")],
                |row| row.get(0),
            )
            .unwrap()
        };

        insert_due_rows("first");
        rt.run_retention_maintenance(now);
        assert_eq!(payload("first"), None, "the first post-boot tick is eager");
        assert_eq!(prompt("first"), None, "both aging classes run on boot");

        insert_due_rows("second");
        rt.run_retention_maintenance(now + TICK_MS);
        assert_eq!(payload("second").as_deref(), Some("{}"));
        assert_eq!(prompt("second").as_deref(), Some("prompt"));

        rt.run_retention_maintenance(now + AGING_INTERVAL_MS + 1);
        assert_eq!(payload("second"), None, "the payload pass is due after ten minutes");
        assert_eq!(prompt("second"), None, "the task-blob pass is due after ten minutes");
    }

    #[test]
    fn retention_disabled_leaves_both_aging_classes_untouched() {
        const DAY_MS: i64 = 24 * 60 * 60 * 1000;
        let rt = runtime();
        let now = 100 * DAY_MS;
        let old = now - 31 * DAY_MS;
        let conn = rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap();
        conn.execute(
            "INSERT INTO consult (consult_id, consult_kind, caller_kind, caller_directory, prompt_json, resolved_scope_json, phase, round, phase_epoch, created_at, updated_at, caller_origin_dir, caller_project_id, caller_project_id_provisional, caller_project_id_provisional_since, effective_config_json) VALUES ('ct_retention_disabled', 'spec', 'primary', '/tmp', '{}', '{}', 'fanout', -1, 0, 1, 1, '/tmp', 'fixture-project', 0, NULL, json_object('maxPanelSize',5,'iqFloor',json_object('audit',70.0,'designReview',70.0,'diagnose',80.0,'evaluate',60.0,'explain',50.0),'gather',json_object('maxPackageTokens',json_object('audit',48000,'designReview',40000,'diagnose',32000,'evaluate',24000,'explain',12000),'maxSteps',80)))",
            [],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO llm_attempt (attempt_id,consult_id,consult_kind,phase,round,subject_key,attempt_n,replacement_n,phase_epoch,input_evidence_watermark,payload_digest,session_id,send_id,state,next_action_at,created_at) VALUES ('at_retention_disabled','ct_retention_disabled','spec','classify',-1,'subject',1,0,0,0,'digest','session','send-disabled','replied',0,?1)",
            rusqlite::params![old],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO manager_task (background_task_id,prompt,system_content,parent_tools_json,fallback_chain_json,task_state,status_snapshot,completed_at,time_created,time_updated) VALUES ('bg_retention_disabled','prompt','system','{}','{}','completed','completed',?1,1,?1)",
            rusqlite::params![old],
        )
        .unwrap();
        conn.execute("INSERT INTO llm_attempt_body VALUES ('at_retention_disabled','{}')", []).unwrap();
        rt.set_retention_config_op(json!({ "retention": { "enabled": false } }))
            .unwrap();
        rt.run_retention_maintenance(now);
        let payload: Option<String> = conn
            .query_row(
                "SELECT send_payload_json FROM llm_attempt_body WHERE attempt_id='at_retention_disabled'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        let prompt: Option<String> = conn
            .query_row(
                "SELECT prompt FROM manager_task WHERE background_task_id='bg_retention_disabled'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(payload.as_deref(), Some("{}"));
        assert_eq!(prompt.as_deref(), Some("prompt"));
    }


    #[test]
    fn retention_per_class_disable_leaves_attempts_and_ages_task_blobs() {
        const DAY_MS: i64 = 24 * 60 * 60 * 1000;
        let rt = runtime();
        let now = 100 * DAY_MS;
        let old = now - 31 * DAY_MS;
        let conn = rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap();
        conn.execute(
            "INSERT INTO consult (consult_id, consult_kind, caller_kind, caller_directory, prompt_json, resolved_scope_json, phase, round, phase_epoch, created_at, updated_at, caller_origin_dir, caller_project_id, caller_project_id_provisional, caller_project_id_provisional_since, effective_config_json) VALUES ('ct_retention_class', 'spec', 'primary', '/tmp', '{}', '{}', 'fanout', -1, 0, 1, 1, '/tmp', 'fixture-project', 0, NULL, json_object('maxPanelSize',5,'iqFloor',json_object('audit',70.0,'designReview',70.0,'diagnose',80.0,'evaluate',60.0,'explain',50.0),'gather',json_object('maxPackageTokens',json_object('audit',48000,'designReview',40000,'diagnose',32000,'evaluate',24000,'explain',12000),'maxSteps',80)))",
            [],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO llm_attempt (attempt_id,consult_id,consult_kind,phase,round,subject_key,attempt_n,replacement_n,phase_epoch,input_evidence_watermark,payload_digest,session_id,send_id,state,next_action_at,created_at) VALUES ('at_retention_class','ct_retention_class','spec','classify',-1,'subject',1,0,0,0,'digest','session','send-class','replied',0,?1)",
            rusqlite::params![old],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO manager_task (background_task_id,prompt,system_content,parent_tools_json,fallback_chain_json,task_state,status_snapshot,completed_at,time_created,time_updated) VALUES ('bg_retention_class','prompt','system','{}','{}','completed','completed',?1,1,?1)",
            rusqlite::params![old],
        )
        .unwrap();
        conn.execute("INSERT INTO llm_attempt_body VALUES ('at_retention_class','{}')", []).unwrap();
        rt.set_retention_config_op(json!({
            "retention": { "llm_attempt_payload_days": 0, "task_blob_days": 30 }
        }))
        .unwrap();
        rt.run_retention_maintenance(now);
        let payload: Option<String> = conn
            .query_row(
                "SELECT send_payload_json FROM llm_attempt_body WHERE attempt_id='at_retention_class'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        let prompt: Option<String> = conn
            .query_row(
                "SELECT prompt FROM manager_task WHERE background_task_id='bg_retention_class'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(payload.as_deref(), Some("{}"));
        assert_eq!(prompt, None);
    }

    /// A source that pinned its evidence SHA but never completed a gather has nothing to
    /// hand a refire; reusing its empty store closes the refire's gather on the first
    /// pass and terminalizes evidence_starved with zero attempts.
    #[test]
    fn refire_reuses_evidence_only_from_a_completed_gather() {
        let rt = runtime();
        let now = 1_700_000_000_000;
        let campaign = create_test_campaign(&rt, "campaign-reuse-source", now);
        rt.store
            .pin_evidence_head_sha(&campaign.campaign_id, "0123456789abcdef", now)
            .unwrap();
        assert_eq!(
            rt.campaign.spec_refire_evidence_reuse_source(rt.campaign_ports(), &campaign, "/tmp")
                .unwrap(),
            None,
            "a pinned SHA without a completed gather is not reusable evidence"
        );
    }


    fn deny_module_config_writes(runtime: &ManagerRuntime) {
        runtime
            .store
            .with_agent_identity_read(|connection, _| {
                connection.execute_batch(
                    "CREATE TRIGGER refuse_module_config_insert
                       BEFORE INSERT ON module_config
                       BEGIN SELECT RAISE(ABORT, 'injected module config persistence failure'); END;
                     CREATE TRIGGER refuse_module_config_update
                       BEFORE UPDATE ON module_config
                       BEGIN SELECT RAISE(ABORT, 'injected module config persistence failure'); END;",
                )
            })
            .unwrap();
    }

    #[test]
    fn config_setters_report_persistence_failures() {
        let rt = runtime();
        deny_module_config_writes(&rt);
        let attempts = [(
            "attachments",
            rt.set_attachments_config_op(json!({ "attachments": { "max_bytes": 2 } })),
        )];
        let failures = attempts
            .into_iter()
            .filter_map(|(setting, result)| match result {
                Err(error)
                    if error.code == "store_error"
                        && error
                            .message
                            .contains("injected module config persistence failure") =>
                {
                    None
                }
                Err(error) => Some(format!("{setting} returned {}: {}", error.code, error.message)),
                Ok(_) => Some(format!("{setting} reported success after persistence failed")),
            })
            .collect::<Vec<_>>();
        assert!(failures.is_empty(), "unexpected config results: {failures:?}");
    }
}
    };
}

campaign_scaffolding_top_test_modules!();
