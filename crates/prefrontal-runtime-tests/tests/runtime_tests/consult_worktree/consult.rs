//! Consult domain-local structural tests.

#[path = "consult_partial.rs"]
mod consult_partial;

use crate::aft_direct::AftDirectError;
use crate::clock::now_ms;
use crate::consult::reply_contracts::{validate_classified_plan, ClassifiedPlan, ClassifiedRoute};
use crate::gather_evidence::snippet::read_snippet_from_root_with_metadata;
use crate::gather_evidence::ConsultGatherRegistryContext;
use crate::llm_runner_consumer::LlmRunnerLineageState;
use crate::llm_runner_consumer::{
    BrocaUsage, LlmRunnerLineageRunState, LlmRunnerReadSnapshot, LlmRunnerStatusSnapshot,
};
use crate::manager_runtime::tests::completed_undeclared_task_fixture;
use crate::manager_runtime::tests::{
    runtime, runtime_with_cooldown_recorder, runtime_with_seated_panel,
    spawn_fake_aft_catalog_daemon, usage_attempt,
};
use crate::manager_runtime::work_prompt_items::CompletionFreshness;
use crate::manager_runtime::{
    latest_assistant_reply, route_metadata_json, routing_select_input, selected_model_json,
    SPEC_DRAFT_MAX_BYTES,
};
use crate::manager_runtime::{repository_session, ManagerRuntime};
use crate::op_error::ManagerOpError;
use crate::routing_cooldown::{
    PanelMember, RouteCooldownRecorder, RouteCooldownUpdate, SelectedRoute,
};
use crate::routing_wire::RouteOutcome;
use crate::runtime_tests::lifecycle::task_lifecycle::record_answered_parent_ask;
use crate::runtime_tests::spec_campaign::campaign_scaffolding::{
    install_cancel_probe_script, spec_consult_params, three_phase_invalid_spec_draft,
    valid_spec_draft,
};
use crate::runtime_tests::spec_campaign::gather_evidence::{init_git_repo, snippet_draft};
use crate::spec::panel_carry::member_slot_index as member_slot;
pub(crate) use crate::test_runtime::consults::{
    artifact_child, assert_vault_wait_follows_non_delivery_ladder, create_runtime_consult,
    merge_round_with_slug_identical_subjects_fixture, pause_consult_routing_clock,
    repository_scope_broca, repository_scope_fixture, seed_canceling_attempt_for_sweep,
};
pub(crate) use crate::test_runtime::evidence::{evidence_test_params, prepare_evidence_test_repo};
pub(crate) use crate::test_runtime::panels::{
    install_paused_panel_run, panel_test_fact, MID_ROSTER,
};
pub(crate) use crate::test_runtime::route_cooldowns::{test_pin_runner, FakeRouteCooldownRecorder};
use prefrontal_campaign::campaign::scaffolding::{
    sha256_bytes, CancelGraceResolution, DriveFailureClass,
};
use prefrontal_campaign::campaign::CampaignService;
use prefrontal_campaign::consult::query_items::attempt_error_code;
#[cfg(not(windows))]
use prefrontal_campaign::consult::runtime::requested_include_matches;
use prefrontal_campaign::consult::runtime::{
    blind_seats_from, cancel_consult_attempt_run, cancel_grace_probe_disposition,
    cancel_grace_resolution, capture_consult_scripted_sends_for_test, classify_drive_failure,
    classify_drive_failure_for_kind, comparison_unit_tokens, consult_attempt_id,
    consult_attempt_row, consult_class, consult_generation_config, consult_named_paths,
    consult_notify_digest, consult_output_directory, consult_send_purpose, continued_session_probe,
    delivering_members, drive_failure_is_environment_wait, effective_athena_config_from_paths,
    evidence_prompt_path, evidence_prompt_tokens, evidence_range_path, executed_plan,
    freeze_evidence_includes, freeze_evidence_includes_at, freeze_foreign_evidence,
    gather_provenance_view, included_evidence_line, late_verdict_read_from_error,
    late_verdict_read_from_state, member_consult_prompt, named_path_gather_pointers,
    named_path_placements, next_replacement_attempt_id, output_exhaustion_allows_step_down,
    panel_seating_summary, parse_evidence_includes, render_consult_markdown,
    render_consult_member_view, render_evidence_manifest, render_mechanical_assessment,
    render_unpublished_consult_result, seed_frozen_include_evidence,
    seeded_envelope_from_plan_view, set_partition_planning_hook_for_test, sighted_verdicts,
    stored_package_ceiling_estimates, synthesizer_pin_from_config, synthesizer_pinned_route,
    take_consult_scripted_sends_for_test, take_unknown_consult_reads_for_test,
    tracked_include_kind, validated_member_request_inputs, write_consult_output, write_late_answer,
    AdmittedSynthesizerPin, AthenaConsultParams, AthenaEvidenceParams, ClassifyHarvest,
    ContinuedSessionProbe, EffectiveAthenaConfig, EffectiveSynthesizerConfig, LateVerdictRead,
    SelectedSuccessorRoute, ATHENA_EVIDENCE_INCLUDE_LIMIT, CONSULT_CANCEL_GRACE_MS,
    CONSULT_DRIVE_CAP_COOLDOWN_AFTER_PASSES, CONSULT_DRIVE_CAP_COOLDOWN_MS,
    CONSULT_EVENT_BACKSTOP_MS, LADDER_ATTEMPT_KINDS, LATE_VERDICT_RETRY_CAP,
    LATE_VERDICT_RETRY_STEP_MS, PARTITION_CHILD_SKIP_CYCLE_CAP,
};
use prefrontal_campaign::consult::service_items::{
    consult_attempt_session_bind, ConsultProbeScript, EvidenceIncludeRecord,
    PreparedEvidenceSnapshot,
};
use prefrontal_campaign::gather_evidence::runtime::{
    gather_consult_prompt_for, git_dirty_for_directory, git_head_for_directory,
    mention_resolution_notes, prepare_consult_evidence_drafts, render_consult_evidence_package,
};
use prefrontal_campaign::spec::runtime::{
    frozen_attempt_route_key, phase_attempts, terminal_failure_reason,
    terminal_failure_result_json, SPEC_MERGE_REPLY_CONTINUATION_KEY,
    SPEC_MINT_ONLY_AGGREGATOR_SUBJECT,
};
use prefrontal_campaign::spec::spec_open_attempt_rows;
use prefrontal_core::campaign::store::CampaignStore;
use prefrontal_core::campaign::SpecDocument;
use prefrontal_core::consult::store::ConsultStore;
use prefrontal_core::consult::types::{
    ConsultCasOutcome, ConsultClass, ConsultKind, ConsultPhase, ConsultRecord, ConsultRole,
    ConsultSnapshot, CreatePartitionChildInput, EvidenceRequestType, FenceOutcome,
    LlmAttemptRecord, LlmAttemptState, MergeRoundInput, PanelRoundInput, PartitionCreateOutcome,
    PrepareLlmAttemptInput, ProbeDisposition, PromotionOutcome, RequestContribution,
    RequestExecutionInput, RequestKind, RequestPriority, RequestState, ResolvedRequest,
    ResolvedRequestKind, SpecDraftSnapshot, WriteOnceOutcome,
};
use prefrontal_core::consult::{
    assess_synthesis, evidence_record_to_unit, evidence_source_fingerprint, payload_digest,
    process_verdicts, LifecyclePhase, PartitionPlanningDecision,
};
use prefrontal_core::evidence::types::{
    EvidencePayload, EvidenceSource, EvidenceUnit, EvidenceUnitDraft,
};
use prefrontal_core::manager::rate_limit::ProviderWallClass;
use prefrontal_core::manager::store::{ManagerTaskStore, TaskCasOutcome, TaskStateUpdate};
use prefrontal_core::manager::task_record::RecordTaskInput;
use prefrontal_core::work_graph::store::WorkGraphStore;
use prefrontal_core::work_graph::types::WorkItemType;
use prefrontal_core_store::SPEC_RULING_APPLICATION_SUBJECT;
use prefrontal_process::Command;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

#[cfg(test)]
mod tests {
    #[test]
    fn athena_and_spec_seat_titles_use_human_titles_and_fixed_roles() {
        let athena = prefrontal_campaign::consult::runtime::consult_send_title(
            prefrontal_core::consult::ConsultKind::Verdict,
            r#"{"title":"Login review","prompt":"private brief text"}"#,
            prefrontal_core::consult::ConsultPhase::Fanout,
            "slot0:mock/member",
        );
        assert_eq!(athena, "Login review — reviewer");
        assert!(!athena.contains("private brief text"));

        let spec = prefrontal_campaign::consult::runtime::consult_send_title(
            prefrontal_core::consult::ConsultKind::Spec,
            r#"{"draftTitle":"Session safety","prompt":"private spec brief"}"#,
            prefrontal_core::consult::ConsultPhase::Fanout,
            "slot1:mock/reviewer",
        );
        assert_eq!(spec, "Session safety — reviewer");
        assert!(!spec.contains("private spec brief"));
    }
}

#[test]
fn broca_send_ids_consult_transcript_harvest() {
    use crate::broca_send_ids_samples as samples;
    for name in samples::READS {
        let mut messages = Vec::new();
        for version in ["before", "after"] {
            let snapshot = crate::llm_runner_consumer::read_snapshot_from_wire_value(
                samples::body(version, name),
            )
            .unwrap();
            let reply = latest_assistant_reply(&snapshot.messages).unwrap();
            assert_eq!(reply.text, "synthetic answer", "{version}/{name}");
            assert!(!reply.reasoning_only);
            let has_lineage = name.contains("session.read");
            assert_eq!(
                snapshot.lineage_state.last_run_id.as_deref(),
                has_lineage.then_some("unkeyed-direct-run")
            );
            assert_eq!(
                snapshot.lineage_state.state,
                has_lineage.then_some(LlmRunnerLineageRunState::Completed)
            );
            assert_eq!(
                snapshot.messages.last().unwrap().message_id.as_deref(),
                Some("m14")
            );
            messages.push(snapshot.messages);
        }
        assert_eq!(messages[0], messages[1], "{name}");
    }
}

#[test]
fn consult_attempt_wire_payload_carries_its_title_and_phase_role() {
    let rt = runtime();
    rt.set_substrate_config_op(json!({
        "substrates": {"workloads": {"athena": "broca"}}
    }))
    .unwrap();
    for (id, kind_token, kind, title_field, title, expected_title, request_marker) in [
        (
            "ct-athena-title-send",
            "verdict",
            prefrontal_core::consult::ConsultKind::Verdict,
            "title",
            "Login review",
            "Login review — reviewer",
            "ATHENA_REQUEST_NEEDLE",
        ),
        (
            "ct-spec-title-send",
            "spec",
            prefrontal_core::consult::ConsultKind::Spec,
            "draftTitle",
            "Identity contract",
            "Identity contract — reviewer",
            "SPEC_REQUEST_NEEDLE",
        ),
    ] {
        let mut consult = create_runtime_consult(&rt, id, &[]);
        consult.kind = kind;
        let mut prompt_json = json!({ "prompt": request_marker });
        prompt_json[title_field] = json!(title);
        consult.prompt_json = prompt_json.to_string();
        let connection = rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap();
        connection.execute(
                "INSERT INTO panel_round (consult_id,round,panel_json,runner_up_json,admission_snapshot_ref,evidence_watermark,created_at) VALUES (?1,0,?2,'[]','title-test',0,?3)",
                rusqlite::params![id, json!([{"routeKey":"mock/member","promptParams":{}}]).to_string(), now_ms()],
            ).unwrap();
        connection.execute(
                "UPDATE consult SET consult_kind=?1,prompt_json=?2,phase='fanout',round=0 WHERE consult_id=?3",
                rusqlite::params![kind_token, consult.prompt_json, id],
            ).unwrap();
        drop(connection);
        let attempt = rt
            .campaign
            .prepare_consult_attempt(
                rt.owned_campaign_ports(),
                &consult,
                ConsultPhase::Fanout,
                0,
                "slot0:mock/member",
                1,
                "mock/member",
                json!({}),
                format!("seat prompt {request_marker}"),
                None,
                json!([]),
                None,
                None,
            )
            .unwrap();
        let payload: Value = serde_json::from_str(&attempt.send_payload_json).unwrap();
        assert_eq!(payload["title"], expected_title);
        assert_eq!(
            payload["session_class"],
            if matches!(kind, prefrontal_core::consult::ConsultKind::Spec) {
                "spec"
            } else {
                "consult"
            }
        );
        assert!(!payload["title"].as_str().unwrap().contains(request_marker));
        assert!(payload["prompt"].as_str().unwrap().contains(request_marker));
    }
}

#[test]
fn audit_first_terminal_after_unknown_grace_must_replay_once() {
    let rt = runtime();
    let now = now_ms();
    seed_canceling_attempt_for_sweep(
        &rt,
        "ct-audit-mixed-grace",
        "audit-mixed-grace",
        now - 1_000,
        Some(now - 1),
        true,
        1,
        now,
    );
    let snapshot = rt
        .store
        .get_consult_snapshot("ct-audit-mixed-grace")
        .unwrap()
        .unwrap();
    let replacement = rt
        .campaign
        .resolve_canceling_after_grace(
            rt.campaign_ports(),
            &snapshot.consult,
            &snapshot.attempts[0],
            r#"{"code":"cancel_grace_unqueryable_run_superseded"}"#,
            now,
        )
        .unwrap()
        .unwrap();
    assert_eq!(replacement.state, LlmAttemptState::Prepared);
    rt.store
        .begin_canceling(
            &rt.store
                .get_llm_attempt(&replacement.attempt_id)
                .unwrap()
                .unwrap(),
            now + 1,
        )
        .unwrap();
    let snapshot = rt
        .store
        .get_consult_snapshot("ct-audit-mixed-grace")
        .unwrap()
        .unwrap();
    let predecessor = snapshot
        .attempts
        .iter()
        .find(|a| a.attempt_id == replacement.attempt_id)
        .unwrap();
    rt.campaign
        .resolve_canceling_after_grace(
            rt.campaign_ports(),
            &snapshot.consult,
            predecessor,
            r#"{"code":"cancel_grace_terminal_without_result_superseded"}"#,
            now + 2,
        )
        .unwrap();
    let snapshot = rt
        .store
        .get_consult_snapshot("ct-audit-mixed-grace")
        .unwrap()
        .unwrap();
    assert!(snapshot.attempts.iter().any(|a| a.attempt_id.ends_with("-grace-replacement-2") && a.state == LlmAttemptState::Prepared), "first terminal expiry after an unqueryable expiry exhausted the ladder; no retry was prepared");
}

#[tokio::test]
async fn audit_two_identical_known_transients_must_not_terminalize() {
    let rt = runtime();
    let consult = create_runtime_consult(&rt, "ct-audit-two-locks", &[]);
    let snapshot = rt
        .store
        .get_consult_snapshot(&consult.consult_id)
        .unwrap()
        .unwrap();
    assert_eq!(
        classify_drive_failure("store_error", "database is locked"),
        DriveFailureClass::Transient
    );
    for _ in 0..2 {
        rt.campaign
            .escalate_repeated_drive_failure(
                rt.owned_campaign_ports(),
                &consult.consult_id,
                &snapshot,
                "store_error",
                "database is locked",
            )
            .await;
    }
    let row = rt.store.get_consult(&consult.consult_id).unwrap().unwrap();
    assert_ne!(
        row.phase,
        LifecyclePhase::Failed,
        "two identical transient lock errors must not prove input determinism: {:?}",
        row.terminal_reason
    );
}

#[tokio::test]
async fn two_identical_deterministic_drive_failures_still_terminalize() {
    let rt = runtime();
    let consult = create_runtime_consult(&rt, "ct-two-deterministic-failures", &[]);
    let snapshot = rt
        .store
        .get_consult_snapshot(&consult.consult_id)
        .unwrap()
        .unwrap();
    for _ in 0..2 {
        rt.campaign
            .escalate_repeated_drive_failure(
                rt.owned_campaign_ports(),
                &consult.consult_id,
                &snapshot,
                "draft_invalid",
                "invalid draft shape",
            )
            .await;
        assert_eq!(
            rt.store
                .get_consult(&consult.consult_id)
                .unwrap()
                .unwrap()
                .phase,
            LifecyclePhase::Failed
        );
    }
}

// If shape validation moves below create_consult, this test fails because an
// invalid draft leaves a durable consult row behind.
#[tokio::test]
async fn shape_invalid_draft_refuses_synchronously_without_a_consult_row() {
    let runtime = runtime();
    let draft_path = runtime.core_ctx.project_root.join("invalid-spec.md");
    std::fs::write(&draft_path, three_phase_invalid_spec_draft()).unwrap();

    let error = runtime
        .campaign
        .athena_consult_op(
            runtime.owned_campaign_ports(),
            spec_consult_params(&runtime, &draft_path),
        )
        .await
        .expect_err("invalid draft must refuse the creation call");
    assert_eq!(error.code, "draft_invalid");
    let connection = rusqlite::Connection::open(&runtime.core_ctx.sqlite_path).unwrap();
    let consult_count: i64 = connection
        .query_row("SELECT COUNT(*) FROM consult", [], |row| row.get(0))
        .unwrap();
    assert_eq!(consult_count, 0, "refusal must precede the consult commit");
    let attempt_count: i64 = connection
        .query_row("SELECT COUNT(*) FROM llm_attempt", [], |row| row.get(0))
        .unwrap();
    let wake_count: i64 = connection
        .query_row("SELECT COUNT(*) FROM effect_intent", [], |row| row.get(0))
        .unwrap();
    assert_eq!(attempt_count, 0, "refusal must not classify");
    assert_eq!(wake_count, 0, "refusal must not enqueue a wake");
}

#[tokio::test]
async fn live_open_question_refuses_at_intake_and_names_the_section_rule() {
    let runtime = runtime();
    let draft_path = runtime.core_ctx.project_root.join("live-question-spec.md");
    let draft = valid_spec_draft().replace(
        "- None.",
        "- Which deployment boundary should own the migration?",
    );
    std::fs::write(&draft_path, draft).unwrap();

    let error = runtime
        .campaign
        .athena_consult_op(
            runtime.owned_campaign_ports(),
            spec_consult_params(&runtime, &draft_path),
        )
        .await
        .expect_err("live questions must refuse before consult creation");

    assert_eq!(error.code, "draft_invalid");
    assert!(error.message.contains("open_questions"));
    assert!(error.message.contains("contains 1 live question item(s)"));
    assert!(error.message.contains(
            "Which deployment boundary should own the migration?: needs a nonempty, resolved answer: or ruling: line"
        ));
    assert!(error
        .message
        .contains("## Open questions\n- Should X do Y?\n  answer: Yes, because Z."));
    assert!(error
        .message
        .contains("resolve questions with your user first, then fire"));
    let connection = rusqlite::Connection::open(&runtime.core_ctx.sqlite_path).unwrap();
    assert_eq!(
        connection
            .query_row("SELECT COUNT(*) FROM consult", [], |row| row
                .get::<_, i64>(0))
            .unwrap(),
        0
    );
}

#[tokio::test]
async fn draft_at_budget_passes_to_classify() {
    let runtime = runtime();
    let draft_path = runtime.core_ctx.project_root.join("at-budget-spec.md");
    let mut draft = valid_spec_draft().to_string();
    let padding = SPEC_DRAFT_MAX_BYTES - draft.len();
    draft = draft.replace(
        "Preserve the public contract.",
        &format!("Preserve the public contract.{}", "x".repeat(padding)),
    );
    assert_eq!(draft.len(), SPEC_DRAFT_MAX_BYTES);
    std::fs::write(&draft_path, draft).unwrap();

    let connection = rusqlite::Connection::open(&runtime.core_ctx.sqlite_path).unwrap();
    connection
        .execute_batch(
            "
                 
                 
                 ",
        )
        .unwrap();
    drop(connection);

    let ack = runtime
        .campaign
        .athena_consult_op(
            runtime.owned_campaign_ports(),
            spec_consult_params(&runtime, &draft_path),
        )
        .await
        .expect("a draft at the byte budget must enter classify");
    let consult_id = ack["consultId"].as_str().expect("consult id");
    let consult = runtime.store.get_consult(consult_id).unwrap().unwrap();
    assert_eq!(consult.phase, LifecyclePhase::Classify);
}

// If minting awaits classify preparation, unavailable routing makes this test fail
// instead of returning the valid-draft acknowledgment immediately.
#[tokio::test]
async fn valid_draft_ack_does_not_wait_for_classify_routing() {
    let recorder = Arc::new(FakeRouteCooldownRecorder::default());
    let runtime = runtime_with_cooldown_recorder(recorder.clone());
    let draft_path = runtime.core_ctx.project_root.join("valid-spec.md");
    std::fs::write(&draft_path, valid_spec_draft()).unwrap();
    let connection = rusqlite::Connection::open(&runtime.core_ctx.sqlite_path).unwrap();
    // The lightweight unit-test database lacks the production identity columns;
    // add them so this test reaches the post-validation mint path.
    connection
        .execute_batch(
            "
                 
                 
                 ",
        )
        .unwrap();
    drop(connection);

    let ack = runtime
        .campaign
        .athena_consult_op(
            runtime.owned_campaign_ports(),
            spec_consult_params(&runtime, &draft_path),
        )
        .await
        .expect("valid draft must ack before unavailable routing runs");
    assert_eq!(ack["state"], "running");
    assert!(ack["consultId"].as_str().is_some());
    assert!(
        recorder.select_calls.lock().unwrap().is_empty(),
        "classification routing must remain pump-owned"
    );
}

pub(crate) fn assert_no_model_attempts(runtime: &ManagerRuntime) {
    let connection = rusqlite::Connection::open(&runtime.core_ctx.sqlite_path).unwrap();
    let attempts: i64 = connection
        .query_row("SELECT count(*) FROM llm_attempt", [], |row| row.get(0))
        .unwrap();
    assert_eq!(attempts, 0, "refusal must precede all model work");
}

pub(crate) fn evidence_git(repo: &Path, args: &[&str]) -> String {
    let output = prefrontal_process::Command::git()
        .args([
            "-c",
            "user.email=evidence@example.invalid",
            "-c",
            "user.name=Evidence Test",
        ])
        .args(args)
        .current_dir(repo)
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "git {args:?}: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8_lossy(&output.stdout).trim().to_string()
}

pub(crate) struct IncludeOriginAft {
    pub(crate) root: PathBuf,
    pub(crate) symbol_path: PathBuf,
    pub(crate) calls: std::sync::Mutex<Vec<String>>,
}

impl crate::consult::follow_up::AftFollowUpClient for IncludeOriginAft {
    fn call<'a>(
        &'a self,
        root: &'a Path,
        _: &'a str,
        tool: &'a str,
        arguments: Value,
    ) -> std::pin::Pin<
        Box<dyn std::future::Future<Output = Result<Value, AftDirectError>> + Send + 'a>,
    > {
        Box::pin(async move {
            assert_eq!(
                root, self.root,
                "AFT must be bound to the approved include origin"
            );
            assert!(root.is_absolute());
            self.calls.lock().unwrap().push(tool.into());
            assert!(Path::new(arguments["filePath"].as_str().unwrap()).starts_with(root));
            Ok(json!({
                "structuredContent": {"text": "provider reply", "symbols": [{
                    "path": self.symbol_path, "name": "helper", "kind": "function",
                    "range": {"startLine": 1, "endLine": 1}
                }]},
                "content": [{"type": "text", "text": "provider reply"}]
            }))
        })
    }
}

async fn include_follow_up_fixture() -> (Arc<ManagerRuntime>, ConsultSnapshot, PathBuf, PathBuf) {
    let runtime = drivable_evidence_runtime();
    let repo = prepare_evidence_test_repo(&runtime, "include-origin")
        .canonicalize()
        .unwrap();
    std::fs::write(repo.join(".gitignore"), "private/\n").unwrap();
    evidence_git(&repo, &["add", ".gitignore"]);
    evidence_git(&repo, &["commit", "-qm", "ignore evidence"]);
    let origin = repo.join("private/src");
    std::fs::create_dir_all(&origin).unwrap();
    std::fs::write(
        origin.join("entry.ts"),
        "export { helper } from './accounts';\n",
    )
    .unwrap();
    std::fs::write(
        origin.join("accounts.ts"),
        "export function helper() { return 4; }\n",
    )
    .unwrap();
    let mut params = evidence_test_params(&runtime, &repo, "Read private/src/entry.ts");
    params["evidence"] = json!({"include": ["private/src/entry.ts"]});
    let ack = runtime
        .campaign
        .athena_consult_op(runtime.owned_campaign_ports(), params)
        .await
        .unwrap();
    let snapshot = runtime
        .store
        .get_consult_snapshot(ack["consultId"].as_str().unwrap())
        .unwrap()
        .unwrap();
    let frozen_root = runtime
        .campaign
        .evidence_read_root(runtime.campaign_ports(), &snapshot.consult)
        .await
        .unwrap();
    assert!(!frozen_root.join("private/src/accounts.ts").exists());
    (runtime, snapshot, origin, frozen_root)
}

pub(crate) fn include_request(kind: ResolvedRequestKind) -> ResolvedRequest {
    ResolvedRequest {
        key: "include-follow-up".into(),
        kind,
        contributions: Vec::new(),
    }
}

#[tokio::test]
async fn pinned_follow_up_read_search_and_listing_use_git_objects_not_the_working_tree() {
    let runtime = drivable_evidence_runtime();
    let repo = prepare_evidence_test_repo(&runtime, "pinned-follow-up")
        .canonicalize()
        .unwrap();
    std::fs::create_dir_all(repo.join("src")).unwrap();
    std::fs::write(
        repo.join("src/lib.rs"),
        "// pinned file\npub fn pinned_symbol() {}\n// final pinned line\n",
    )
    .unwrap();
    std::fs::write(repo.join("src/only-at-ref.rs"), "pub fn ref_only() {}\n").unwrap();
    evidence_git(&repo, &["add", "src"]);
    evidence_git(&repo, &["commit", "-qm", "pinned source"]);
    let sha = evidence_git(&repo, &["rev-parse", "HEAD"]);
    std::fs::write(repo.join("src/lib.rs"), "// short live file\n").unwrap();
    std::fs::remove_file(repo.join("src/only-at-ref.rs")).unwrap();
    let mut params = evidence_test_params(&runtime, &repo, "Review the supplied evidence");
    params["evidence"] = json!({"ref": sha, "include": ["src/lib.rs"]});
    let ack = runtime
        .campaign
        .athena_consult_op(runtime.owned_campaign_ports(), params)
        .await
        .unwrap();
    let id = ack["consultId"].as_str().unwrap();
    let snapshot = runtime.store.get_consult_snapshot(id).unwrap().unwrap();
    let root = runtime
        .campaign
        .evidence_read_root(runtime.campaign_ports(), &snapshot.consult)
        .await
        .unwrap();
    // Deliberately untrustworthy provider: its root is the live origin, not the ref.
    let client = IncludeOriginAft {
        root: repo.join("src"),
        symbol_path: repo.join("src/lib.rs"),
        calls: Default::default(),
    };
    let read = include_request(ResolvedRequestKind::Read {
        path: repo.join("src/lib.rs").to_string_lossy().into_owned(),
        start_line: 2,
        end_line: 3,
    });
    let drafts = runtime
        .campaign
        .execute_deterministic_request_with_client(
            runtime.campaign_ports(),
            &snapshot,
            &read,
            &root,
            &client,
        )
        .await
        .unwrap();
    let unit: Value = serde_json::from_str(&drafts[0].unit_json).unwrap();
    assert_eq!(unit["gatheredAtGitHead"], sha);
    assert_eq!(unit["source"]["args"]["ref"], sha);
    assert_eq!(unit["fileTotalLines"], 3);
    assert!(unit["text"].as_str().unwrap().contains("pinned_symbol"));
    assert!(!unit["text"].as_str().unwrap().contains("short live"));
    let listing = include_request(ResolvedRequestKind::Symbol {
        operation: EvidenceRequestType::Outline,
        symbol: String::new(),
        path: "src".into(),
    });
    let drafts = runtime
        .campaign
        .execute_deterministic_request_with_client(
            runtime.campaign_ports(),
            &snapshot,
            &listing,
            &root,
            &client,
        )
        .await
        .unwrap();
    assert!(drafts[0].unit_json.contains("only-at-ref.rs"));
    assert!(
        client.calls.lock().unwrap().is_empty(),
        "pinned evidence must never ask the checkout provider"
    );

    let search = ResolvedRequest {
        key: "search:lexical:pinned_symbol".into(),
        kind: ResolvedRequestKind::Search {
            path_filter: None,
            offset: 0,
            lane: "lexical".into(),
            query: "pinned_symbol".into(),
        },
        contributions: vec![],
    };
    let panel = PanelRoundInput {
        consult_id: id.into(),
        round: 0,
        panel_json: "[]".into(),
        runner_up_json: "[]".into(),
        admission_snapshot_ref: "pinned-test".into(),
        shortfall_json: None,
        selection_meta_json: None,
    };
    let ConsultCasOutcome::Applied { phase_epoch } = runtime
        .store
        .enter_fanout(
            ConsultPhase::Classify,
            snapshot.consult.phase_epoch,
            &panel,
            now_ms(),
        )
        .unwrap()
    else {
        panic!("enter fanout");
    };
    let merge = MergeRoundInput {
        consult_id: id.into(),
        round: 0,
        resolved_requests_json: json!([search.clone()]).to_string(),
        budget_json: "{}".into(),
        requests: vec![RequestExecutionInput {
            request_key: search.key.clone(),
            kind: RequestKind::Interpretive,
        }],
    };
    assert!(matches!(
        runtime
            .store
            .enter_merge(ConsultPhase::Fanout, phase_epoch, &merge, now_ms())
            .unwrap(),
        ConsultCasOutcome::Applied { .. }
    ));
    let snapshot = runtime.store.get_consult_snapshot(id).unwrap().unwrap();
    assert!(runtime
        .campaign
        .drive_consult_merge(runtime.owned_campaign_ports(), &snapshot)
        .await
        .unwrap());
    let units = runtime.store.list_consult_evidence(id, None).unwrap();
    let trace = units
        .iter()
        .find(|unit| unit.kind == "search_trace")
        .expect("pinned search must publish a git search result, not start a gatherer");
    let unit: Value = serde_json::from_str(&trace.unit_json).unwrap();
    assert_eq!(unit["gatheredAtGitHead"], sha);
    assert_eq!(unit["hitCount"], 1);
    assert!(unit["laneStatus"]
        .as_str()
        .unwrap()
        .contains("pub fn pinned_symbol() {}"));
    assert!(runtime
        .store
        .get_consult_snapshot(id)
        .unwrap()
        .unwrap()
        .attempts
        .iter()
        .all(|attempt| attempt.phase != ConsultPhase::Merge));
    for kind in [
        ResolvedRequestKind::Search {
            path_filter: None,
            offset: 0,
            lane: "semantic".into(),
            query: "pinned_symbol".into(),
        },
        ResolvedRequestKind::Read {
            path: "../outside.rs".into(),
            start_line: 1,
            end_line: 1,
        },
    ] {
        let error = runtime
            .campaign
            .execute_deterministic_request_with_client(
                runtime.campaign_ports(),
                &snapshot,
                &include_request(kind),
                &root,
                &client,
            )
            .await
            .unwrap_err()
            .to_string();
        assert!(error.contains("pinned_follow_up_refused"), "{error}");
        assert!(error.contains(&sha), "{error}");
    }
}

#[tokio::test]
async fn pinned_consult_record_range_and_symbol_are_served_as_text_at_pin() {
    let runtime = drivable_evidence_runtime();
    let repo = prepare_evidence_test_repo(&runtime, "pinned-range-symbol")
        .canonicalize()
        .unwrap();
    let base = evidence_git(&repo, &["rev-parse", "HEAD"]);
    let path = "Example/Menu/RecipeClient.swift";
    std::fs::create_dir_all(repo.join("Example/Menu")).unwrap();
    std::fs::write(repo.join(path), "// reference before definition\nensureRecipe()\nfunc ensureRecipe() { savedPage() }\nfunc ensureRecipeExtra() {}\n").unwrap();
    evidence_git(&repo, &["add", "."]);
    evidence_git(&repo, &["commit", "-qm", "recipe client"]);
    let pin = evidence_git(&repo, &["rev-parse", "HEAD"]);
    // The request names two abbreviated commit IDs. Tags give this fixture's
    // own commits those names.
    evidence_git(&repo, &["tag", "1111111", &base]);
    evidence_git(&repo, &["tag", "2222222", &pin]);
    std::fs::write(repo.join(path), "func ensureRecipe() { LIVE_ONLY() }\n").unwrap();
    evidence_git(&repo, &["add", "."]);
    evidence_git(&repo, &["commit", "-qm", "newer live tree"]);
    let future = evidence_git(&repo, &["rev-parse", "HEAD"]);
    let mut params = evidence_test_params(
        &runtime,
        &repo,
        "Correctness review (/repo/example, range 1111111..2222222)",
    );
    params["evidence"] = json!({"ref": pin});
    let ack = runtime
        .campaign
        .athena_consult_op(runtime.owned_campaign_ports(), params)
        .await
        .unwrap();
    let snapshot = runtime
        .store
        .get_consult_snapshot(ack["consultId"].as_str().unwrap())
        .unwrap()
        .unwrap();
    let root = runtime
        .campaign
        .evidence_read_root(runtime.campaign_ports(), &snapshot.consult)
        .await
        .unwrap();
    let client = IncludeOriginAft {
        root: repo.clone(),
        symbol_path: repo.join(path),
        calls: Default::default(),
    };
    let diff = include_request(ResolvedRequestKind::Git {
        fact: "diff".into(),
        git_ref: "1111111..2222222".into(),
        path: Some(repo.to_string_lossy().into_owned()),
        hunks: None,
    });
    let drafts = runtime
        .campaign
        .execute_deterministic_request_with_client(
            runtime.campaign_ports(),
            &snapshot,
            &diff,
            &root,
            &client,
        )
        .await
        .unwrap();
    let unit: Value = serde_json::from_str(&drafts[0].unit_json).unwrap();
    assert_eq!(unit["source"]["tool"], "git_diff");
    assert_eq!(unit["gatheredAtGitHead"], pin);
    assert!(unit["text"]
        .as_str()
        .unwrap()
        .contains("+func ensureRecipe() { savedPage() }"));
    assert!(!unit["text"].as_str().unwrap().contains("LIVE_ONLY"));
    let symbol = include_request(ResolvedRequestKind::Symbol {
        operation: EvidenceRequestType::FollowSymbol,
        symbol: "ensureRecipe".into(),
        path: repo.join(path).to_string_lossy().into_owned(),
    });
    let drafts = runtime
        .campaign
        .execute_deterministic_request_with_client(
            runtime.campaign_ports(),
            &snapshot,
            &symbol,
            &root,
            &client,
        )
        .await
        .unwrap();
    let unit: Value = serde_json::from_str(&drafts[0].unit_json).unwrap();
    assert_eq!(unit["source"]["args"]["textBased"], true);
    assert_eq!(unit["hitCount"], 2);
    let text = unit["laneStatus"].as_str().unwrap();
    assert!(text.contains("Text-based symbol lookup"));
    assert!(text.find("func ensureRecipe()").unwrap() < text.find(":2:ensureRecipe()").unwrap());
    assert!(!text.contains("ensureRecipeExtra"));
    assert!(!text.contains("LIVE_ONLY"));
    let semantic = include_request(ResolvedRequestKind::Search {
        path_filter: None,
        offset: 0,
        lane: "semantic".into(),
        query: "WanMaterial".into(),
    });
    let error = runtime
        .campaign
        .execute_deterministic_request_with_client(
            runtime.campaign_ports(),
            &snapshot,
            &semantic,
            &root,
            &client,
        )
        .await
        .unwrap_err()
        .to_string();
    assert!(error.contains("lane=regex") && error.contains(&pin));
    let reachable = include_request(ResolvedRequestKind::Git {
        fact: "diff".into(),
        git_ref: format!("{base}..{pin}"),
        path: None,
        hunks: None,
    });
    assert!(runtime
        .campaign
        .execute_deterministic_request_with_client(
            runtime.campaign_ports(),
            &snapshot,
            &reachable,
            &root,
            &client
        )
        .await
        .is_ok());
    let newer = include_request(ResolvedRequestKind::Git {
        fact: "diff".into(),
        git_ref: format!("{pin}..{future}"),
        path: None,
        hunks: None,
    });
    assert!(runtime
        .campaign
        .execute_deterministic_request_with_client(
            runtime.campaign_ports(),
            &snapshot,
            &newer,
            &root,
            &client
        )
        .await
        .unwrap_err()
        .to_string()
        .contains("not reachable"));
    let mut named = snapshot.clone();
    named.consult.prompt_json =
        json!({"prompt": format!("Review range {pin}..{future}")}).to_string();
    assert!(
        runtime
            .campaign
            .execute_deterministic_request_with_client(
                runtime.campaign_ports(),
                &named,
                &newer,
                &root,
                &client
            )
            .await
            .is_ok(),
        "the consult's explicit range is also authorized"
    );
    assert!(client.calls.lock().unwrap().is_empty());
}

#[tokio::test]
async fn consult_include_origin_resolves_read_and_follow_symbol_and_freezes_sha256() {
    let (runtime, snapshot, origin, frozen_root) = include_follow_up_fixture().await;
    let client = IncludeOriginAft {
        root: origin.clone(),
        symbol_path: origin.join("accounts.ts"),
        calls: Default::default(),
    };
    let read = include_request(ResolvedRequestKind::Read {
        path: "private/src/accounts.ts".into(),
        start_line: 1,
        end_line: 1,
    });
    let symbol = include_request(ResolvedRequestKind::Symbol {
        operation: EvidenceRequestType::FollowSymbol,
        symbol: "helper".into(),
        path: origin.join("entry.ts").to_string_lossy().into_owned(),
    });
    let mut drafts = runtime
        .campaign
        .execute_deterministic_request_with_client(
            runtime.campaign_ports(),
            &snapshot,
            &read,
            &frozen_root,
            &client,
        )
        .await
        .unwrap();
    drafts.extend(
        runtime
            .campaign
            .execute_deterministic_request_with_client(
                runtime.campaign_ports(),
                &snapshot,
                &symbol,
                &frozen_root,
                &client,
            )
            .await
            .unwrap(),
    );
    assert_eq!(*client.calls.lock().unwrap(), ["read", "zoom"]);
    let expected = b"export function helper() { return 4; }\n";
    assert!(drafts.iter().any(|draft| {
        let unit: Value = serde_json::from_str(&draft.unit_json).unwrap();
        draft.kind == "include"
            && unit["path"] == "private/src/accounts.ts"
            && unit["text"] == std::str::from_utf8(expected).unwrap()
            && unit["sha256"] == format!("{:x}", Sha256::digest(expected))
    }));
    assert!(drafts
        .iter()
        .any(|draft| draft.kind == "signature" && draft.unit_json.contains("return 4")));
    let id = &snapshot.consult.consult_id;
    let panel = PanelRoundInput {
        consult_id: id.clone(),
        round: 0,
        panel_json: "[]".into(),
        runner_up_json: "[]".into(),
        admission_snapshot_ref: "include-follow-up".into(),
        shortfall_json: None,
        selection_meta_json: None,
    };
    let ConsultCasOutcome::Applied { phase_epoch } = runtime
        .store
        .enter_fanout(
            ConsultPhase::Classify,
            snapshot.consult.phase_epoch,
            &panel,
            now_ms(),
        )
        .unwrap()
    else {
        panic!("fixture must enter fanout");
    };
    let merge = MergeRoundInput {
        consult_id: id.clone(),
        round: 0,
        resolved_requests_json: json!([read.clone()]).to_string(),
        budget_json: "{}".into(),
        requests: vec![RequestExecutionInput {
            request_key: read.key.clone(),
            kind: RequestKind::Deterministic,
        }],
    };
    assert!(matches!(
        runtime
            .store
            .enter_merge(ConsultPhase::Fanout, phase_epoch, &merge, now_ms())
            .unwrap(),
        ConsultCasOutcome::Applied { .. }
    ));
    assert!(matches!(
        runtime
            .store
            .settle_deterministic_request(id, 0, &read.key, &drafts, now_ms())
            .unwrap(),
        PromotionOutcome::Published(_)
    ));
    let stored = runtime.store.list_consult_evidence(id, None).unwrap();
    assert!(stored
        .iter()
        .any(|record| record.kind == "include"
            && record.unit_json.contains("private/src/accounts.ts")));
    std::fs::remove_file(origin.join("accounts.ts")).unwrap();
    let frozen_client = IncludeOriginAft {
        root: frozen_root.clone(),
        symbol_path: frozen_root.join("private/src/accounts.ts"),
        calls: Default::default(),
    };
    let replay = runtime
        .campaign
        .execute_deterministic_request_with_client(
            runtime.campaign_ports(),
            &snapshot,
            &read,
            &frozen_root,
            &frozen_client,
        )
        .await
        .unwrap();
    assert!(replay
        .iter()
        .any(|draft| draft.kind == "snippet" && draft.unit_json.contains("return 4")));
}

#[tokio::test]
async fn large_checkout_follow_ups_keep_ranges_and_symbols_within_budget() {
    struct CheckoutAft(std::sync::Mutex<Vec<PathBuf>>);
    impl crate::consult::follow_up::AftFollowUpClient for CheckoutAft {
        fn call<'a>(
            &'a self,
            root: &'a Path,
            _: &'a str,
            _: &'a str,
            arguments: Value,
        ) -> std::pin::Pin<
            Box<dyn std::future::Future<Output = Result<Value, AftDirectError>> + Send + 'a>,
        > {
            Box::pin(async move {
                self.0.lock().unwrap().push(root.to_path_buf());
                Ok(
                    json!({"structuredContent":{"symbols":[{"path":arguments["filePath"],"name":"privileged_gate_check","kind":"function","range":{"startLine":17001,"endLine":17003}}]}}),
                )
            })
        }
    }
    let runtime = drivable_evidence_runtime();
    let repo = prepare_evidence_test_repo(&runtime, "large-checkout-follow-up")
        .canonicalize()
        .unwrap();
    std::fs::create_dir_all(repo.join("src")).unwrap();
    let source = format!(
        "{}pub fn privileged_gate_check() {{\n    authorize_operator();\n}}\n{}",
        "// large source padding with no relevant identifiers\n".repeat(17000),
        "// tail padding\n".repeat(1000)
    );
    std::fs::write(repo.join("src/large.rs"), &source).unwrap();
    std::fs::write(repo.join("src/anchor.rs"), "pub fn anchor() {}\n").unwrap();
    evidence_git(&repo, &["add", "src"]);
    evidence_git(&repo, &["commit", "-qm", "large source"]);
    let mut params = evidence_test_params(&runtime, &repo, "Review supplied source");
    params["evidence"] = json!({"include":["src/anchor.rs"]});
    let ack = runtime
        .campaign
        .athena_consult_op(runtime.owned_campaign_ports(), params)
        .await
        .unwrap();
    let id = ack["consultId"].as_str().unwrap();
    let snapshot = runtime.store.get_consult_snapshot(id).unwrap().unwrap();
    let root = runtime
        .campaign
        .evidence_read_root(runtime.campaign_ports(), &snapshot.consult)
        .await
        .unwrap();
    let panel = PanelRoundInput {
        consult_id: id.into(),
        round: 0,
        panel_json: json!([{"routeKey":"mock/small","contextWindow":24000,"maxOutputTokens":32}])
            .to_string(),
        runner_up_json: "[]".into(),
        admission_snapshot_ref: "bounded-follow-up".into(),
        shortfall_json: None,
        selection_meta_json: None,
    };
    assert!(matches!(
        runtime
            .store
            .enter_fanout(
                ConsultPhase::Classify,
                snapshot.consult.phase_epoch,
                &panel,
                now_ms()
            )
            .unwrap(),
        ConsultCasOutcome::Applied { .. }
    ));
    let snapshot = runtime.store.get_consult_snapshot(id).unwrap().unwrap();
    let client = CheckoutAft(Default::default());
    for kind in [
        ResolvedRequestKind::Read {
            path: repo.join("src/large.rs").to_string_lossy().into_owned(),
            start_line: 17001,
            end_line: 17003,
        },
        ResolvedRequestKind::Symbol {
            operation: EvidenceRequestType::FollowSymbol,
            symbol: "privileged_gate_check".into(),
            path: repo.join("src/large.rs").to_string_lossy().into_owned(),
        },
    ] {
        let drafts = runtime
            .campaign
            .execute_deterministic_request_with_client(
                runtime.campaign_ports(),
                &snapshot,
                &include_request(kind),
                &root,
                &client,
            )
            .await
            .unwrap();
        assert!(drafts.iter().all(|draft| draft.kind != "include"));
        assert!(drafts
            .iter()
            .any(|draft| draft.unit_json.contains("authorize_operator()")));
        assert!(
            drafts
                .iter()
                .map(|draft| draft.unit_json.len())
                .sum::<usize>()
                < 8000
        );
    }
    assert_eq!(*client.0.lock().unwrap(), vec![root.clone(), root]);
}

#[tokio::test]
async fn consult_include_origin_missing_and_outside_targets_have_named_refusals() {
    let (runtime, snapshot, origin, frozen_root) = include_follow_up_fixture().await;
    std::fs::write(origin.parent().unwrap().join("outside.ts"), "outside\n").unwrap();
    let client = IncludeOriginAft {
        root: origin,
        symbol_path: PathBuf::new(),
        calls: Default::default(),
    };
    for path in ["private/src/missing.ts", "private/src/../outside.ts"] {
        let request = include_request(ResolvedRequestKind::Read {
            path: path.into(),
            start_line: 1,
            end_line: 1,
        });
        let error = runtime
            .campaign
            .execute_deterministic_request_with_client(
                runtime.campaign_ports(),
                &snapshot,
                &request,
                &frozen_root,
                &client,
            )
            .await
            .unwrap_err();
        assert_eq!(
            error,
            AftDirectError::InvalidReply(format!(
                "not in frozen evidence or include origin {path}"
            ))
        );
    }
    assert!(client.calls.lock().unwrap().is_empty());
}

#[tokio::test]
async fn consult_include_origin_secret_and_oversize_reads_use_include_admission() {
    let (runtime, snapshot, origin, frozen_root) = include_follow_up_fixture().await;
    let client = IncludeOriginAft {
        root: origin.clone(),
        symbol_path: PathBuf::new(),
        calls: Default::default(),
    };
    for (file, bytes, message) in [
        (".env", b"TOKEN=private\n".to_vec(), "environment file"),
        (
            "oversize.ts",
            vec![b'x'; ATHENA_EVIDENCE_INCLUDE_LIMIT as usize + 1],
            "limit",
        ),
    ] {
        std::fs::write(origin.join(file), bytes).unwrap();
        let request = include_request(ResolvedRequestKind::Read {
            path: origin.join(file).to_string_lossy().into_owned(),
            start_line: 1,
            end_line: 1,
        });
        let error = runtime
            .campaign
            .execute_deterministic_request_with_client(
                runtime.campaign_ports(),
                &snapshot,
                &request,
                &frozen_root,
                &client,
            )
            .await
            .unwrap_err();
        assert!(error.to_string().contains(message), "{error}");
        assert!(error.to_string().contains(file), "{error}");
    }
    assert!(client.calls.lock().unwrap().is_empty());
}

#[tokio::test]
async fn consult_include_origin_package_ceiling_refuses_unfrozen_excerpt() {
    let (runtime, snapshot, origin, frozen_root) = include_follow_up_fixture().await;
    let panel = PanelRoundInput {
        consult_id: snapshot.consult.consult_id.clone(),
        round: 0,
        panel_json:
            json!([{"routeKey": "mock/tiny", "contextWindow": 16198, "maxOutputTokens": 32}])
                .to_string(),
        runner_up_json: "[]".into(),
        admission_snapshot_ref: "tiny-include-panel".into(),
        shortfall_json: None,
        selection_meta_json: None,
    };
    assert!(matches!(
        runtime
            .store
            .enter_fanout(
                ConsultPhase::Classify,
                snapshot.consult.phase_epoch,
                &panel,
                now_ms()
            )
            .unwrap(),
        ConsultCasOutcome::Applied { .. }
    ));
    let snapshot = runtime
        .store
        .get_consult_snapshot(&snapshot.consult.consult_id)
        .unwrap()
        .unwrap();
    let client = IncludeOriginAft {
        root: origin.clone(),
        symbol_path: origin.join("accounts.ts"),
        calls: Default::default(),
    };
    let read = include_request(ResolvedRequestKind::Read {
        path: "private/src/accounts.ts".into(),
        start_line: 1,
        end_line: 1,
    });
    let error = runtime
        .campaign
        .execute_deterministic_request_with_client(
            runtime.campaign_ports(),
            &snapshot,
            &read,
            &frozen_root,
            &client,
        )
        .await
        .unwrap_err();
    assert!(
        error
            .to_string()
            .contains("evidence_include_exceeds_budget"),
        "{error}"
    );
    assert_eq!(*client.calls.lock().unwrap(), ["read"]);
    assert_eq!(
        runtime
            .store
            .list_consult_evidence(&snapshot.consult.consult_id, None)
            .unwrap()
            .len(),
        1
    );
}

#[tokio::test]
async fn consult_included_path_evidence_line_never_claims_absence() {
    let (_, mut snapshot, _, _) = include_follow_up_fixture().await;
    let mut envelope: Value = serde_json::from_str(&snapshot.consult.prompt_json).unwrap();
    envelope["namedPaths"] = json!([
        {"path": "private/src/entry.ts", "bytes": 0, "mode": "not_in_repository"},
        {"path": "private/src", "bytes": 0, "mode": "not_in_repository"}
    ]);
    snapshot.consult.prompt_json = envelope.to_string();
    let notes = mention_resolution_notes(&snapshot.consult);
    assert!(notes.contains("included evidence frozen"), "{notes}");
    assert!(
        notes.contains("1 included files frozen under this path"),
        "{notes}"
    );
    assert!(
        !notes.contains("not_in_repository") && !notes.contains("absent"),
        "{notes}"
    );
    let prompt = gather_consult_prompt_for(&snapshot.consult);
    assert!(
        prompt.contains("INCLUDED EVIDENCE: private/src/entry.ts is attached"),
        "{prompt}"
    );
    assert!(
        !included_evidence_line(&parse_evidence_includes(&snapshot.consult).unwrap()[0])
            .contains("absent")
    );
    assert!(named_path_placements(&snapshot.consult, &[])
        .iter()
        .all(|named| named["mode"] != "not_in_repository"));
}

#[tokio::test]
async fn consult_malformed_include_record_errors_with_record_name() {
    let (runtime, mut snapshot, origin, frozen_root) = include_follow_up_fixture().await;
    snapshot.consult.evidence_includes_json =
        json!([{"path": "private/src/broken.ts", "bytes": 5}]).to_string();
    let client = IncludeOriginAft {
        root: origin,
        symbol_path: PathBuf::new(),
        calls: Default::default(),
    };
    let request = include_request(ResolvedRequestKind::Read {
        path: "README.md".into(),
        start_line: 1,
        end_line: 1,
    });
    let error = runtime
        .campaign
        .execute_deterministic_request_with_client(
            runtime.campaign_ports(),
            &snapshot,
            &request,
            &frozen_root,
            &client,
        )
        .await
        .unwrap_err();
    assert!(
        error
            .to_string()
            .contains("record 0 (private/src/broken.ts)"),
        "{error}"
    );
    assert!(consult_named_paths(&snapshot.consult)
        .unwrap_err()
        .message
        .contains("private/src/broken.ts"));
    assert!(runtime
        .campaign
        .evidence_read_root(runtime.campaign_ports(), &snapshot.consult)
        .await
        .unwrap_err()
        .message
        .contains("private/src/broken.ts"));
    assert!(client.calls.lock().unwrap().is_empty());
}

#[tokio::test]
async fn evidence_ref_materializes_the_named_branch_and_report_names_its_provenance() {
    let runtime = runtime();
    let repo = prepare_evidence_test_repo(&runtime, "evidence-ref");
    evidence_git(&repo, &["checkout", "-q", "-b", "feature/evidence"]);
    std::fs::create_dir_all(repo.join("evidence")).unwrap();
    std::fs::write(repo.join("evidence/branch-only.txt"), "branch bytes\n").unwrap();
    evidence_git(&repo, &["add", "evidence/branch-only.txt"]);
    evidence_git(&repo, &["commit", "-q", "-m", "branch evidence"]);
    let branch_sha = evidence_git(&repo, &["rev-parse", "HEAD"]);
    evidence_git(&repo, &["checkout", "-q", "main"]);

    let mut params = evidence_test_params(
        &runtime,
        &repo,
        "Review evidence/branch-only.txt on branch feature/evidence",
    );
    params["evidence"] = json!({ "ref": "feature/evidence" });
    let ack = runtime
        .campaign
        .athena_consult_op(runtime.owned_campaign_ports(), params)
        .await
        .unwrap();
    let consult = runtime
        .store
        .get_consult(ack["consultId"].as_str().unwrap())
        .unwrap()
        .unwrap();
    assert_eq!(
        consult.evidence_head_sha.as_deref(),
        Some(branch_sha.as_str())
    );
    assert_eq!(consult.evidence_ref.as_deref(), Some("feature/evidence"));
    let root = runtime
        .campaign
        .evidence_read_root(runtime.campaign_ports(), &consult)
        .await
        .unwrap();
    assert_eq!(
        std::fs::read_to_string(root.join("evidence/branch-only.txt")).unwrap(),
        "branch bytes\n"
    );

    let output = write_consult_output(
        &consult,
        &json!({ "body": "reviewed" }),
        ConsultPhase::Done,
        "completed",
    )
    .unwrap();
    let report = std::fs::read_to_string(output).unwrap();
    // The file the prompt names at the pinned ref goes to the panel whole, read
    // byte for byte from that ref, exactly like an explicit include.
    assert!(report.contains(&format!(
        "evidence: ref feature/evidence @ {} (+1 included files)",
        &branch_sha[..8]
    )));
    let records: Vec<EvidenceIncludeRecord> =
        serde_json::from_str(&consult.evidence_includes_json).unwrap();
    assert_eq!(records.len(), 1);
    assert_eq!(records[0].path, "evidence/branch-only.txt");
    assert_eq!(records[0].bytes, b"branch bytes\n".len() as u64);
    let evidence = runtime
        .store
        .list_consult_evidence(&consult.consult_id, None)
        .unwrap();
    assert_eq!(evidence.len(), 1);
    let unit = evidence_record_to_unit(&evidence[0]).unwrap();
    let EvidencePayload::Include(include) = &unit.payload else {
        panic!("expected the prompt-named file as whole include evidence");
    };
    assert_eq!(include.text, "branch bytes\n");
    assert!(!include.truncated);
}

#[tokio::test]
async fn pinned_spec_fire_with_dirty_worktree_is_admitted() {
    let pinned_runtime = runtime();
    let repo = prepare_evidence_test_repo(&pinned_runtime, "pinned-spec-fire-dirty");
    let draft_path = repo.join("spec.md");
    let draft = valid_spec_draft().replacen(
        "---\ntitle:",
        "---\nintegration_ref: feature/pinned-spec\ntitle:",
        1,
    );
    std::fs::write(&draft_path, draft).unwrap();
    evidence_git(&repo, &["add", "spec.md"]);
    evidence_git(&repo, &["commit", "-q", "-m", "spec draft with pinned ref"]);
    evidence_git(&repo, &["branch", "feature/pinned-spec"]);
    std::fs::write(repo.join("rows.rs"), "uncommitted owner edit\n").unwrap();

    let mut params = evidence_test_params(
        &pinned_runtime,
        &repo,
        &format!("draft: {}", draft_path.display()),
    );
    params["requestedKind"] = json!("spec");
    let ack = pinned_runtime
        .campaign
        .athena_consult_op(pinned_runtime.owned_campaign_ports(), params)
        .await
        .unwrap();
    let consult = pinned_runtime
        .store
        .get_consult(ack["consultId"].as_str().unwrap())
        .unwrap()
        .unwrap();

    assert_eq!(consult.evidence_ref.as_deref(), Some("feature/pinned-spec"));
    assert_eq!(ack["state"], "running");

    let control_runtime = runtime();
    let control_repo = prepare_evidence_test_repo(&control_runtime, "unpinned-spec-fire-dirty");
    let control_draft_path = control_repo.join("spec.md");
    // Only a draft that is never built reads the checkout itself. Every other one is
    // pinned at a branch, named or not.
    let validation_only =
        valid_spec_draft().replacen("---\ntitle:", "---\nvalidation_only: true\ntitle:", 1);
    std::fs::write(&control_draft_path, validation_only).unwrap();
    evidence_git(&control_repo, &["add", "spec.md"]);
    evidence_git(
        &control_repo,
        &["commit", "-q", "-m", "unpinned spec draft"],
    );
    std::fs::write(control_repo.join("rows.rs"), "uncommitted owner edit\n").unwrap();
    let mut control_params = evidence_test_params(
        &control_runtime,
        &control_repo,
        &format!("draft: {}", control_draft_path.display()),
    );
    control_params["requestedKind"] = json!("spec");
    let refusal = control_runtime
        .campaign
        .athena_consult_op(control_runtime.owned_campaign_ports(), control_params)
        .await
        .unwrap_err();
    assert_eq!(refusal.code, "parent_dirty");
    assert!(refusal.message.contains("rows.rs"), "{}", refusal.message);
}

#[tokio::test]
async fn pinned_ref_bypasses_fire_cleanliness_but_unpinned_refuses_dirty_tree() {
    let runtime = drivable_evidence_runtime();
    let repo = prepare_evidence_test_repo(&runtime, "pinned-fire-dirty");
    std::fs::write(repo.join("rows.rs"), "working tree edit\n").unwrap();

    let unpinned: AthenaConsultParams = serde_json::from_value(evidence_test_params(
        &runtime,
        &repo,
        "Review the repository",
    ))
    .unwrap();
    let refusal = runtime
        .campaign
        .start_evidence_job(runtime.owned_campaign_ports(), unpinned, None, false, true)
        .await
        .unwrap()
        .unwrap_err();
    assert_eq!(refusal.code, "parent_dirty");
    assert!(refusal.message.contains("rows.rs"), "{}", refusal.message);

    let mut pinned = evidence_test_params(&runtime, &repo, "Review the repository");
    pinned["evidence"] = json!({ "ref": "main" });
    let pinned: AthenaConsultParams = serde_json::from_value(pinned).unwrap();
    let prepared = runtime
        .campaign
        .start_evidence_job(runtime.owned_campaign_ports(), pinned, None, false, true)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(prepared.revision.as_deref(), Some("main"));
}

#[tokio::test]
async fn pinned_ref_with_dirty_worktree_fires_and_reaches_gather() {
    let (runtime, _routing) = runtime_with_seated_panel(&[("mock/member", Some(200_000))]);
    let repo = prepare_evidence_test_repo(&runtime, "pinned-gather-dirty");
    evidence_git(&repo, &["checkout", "-q", "-b", "feature/pinned-review"]);
    std::fs::write(repo.join("pinned-only.md"), "reviewed ref bytes\n").unwrap();
    evidence_git(&repo, &["add", "pinned-only.md"]);
    evidence_git(&repo, &["commit", "-q", "-m", "pinned review evidence"]);
    let pinned_sha = evidence_git(&repo, &["rev-parse", "HEAD"]);
    evidence_git(&repo, &["checkout", "-q", "main"]);
    std::fs::write(repo.join("rows.rs"), "uncommitted owner edit\n").unwrap();
    std::fs::write(
        repo.join("included-from-disk.md"),
        "frozen working-tree bytes\n",
    )
    .unwrap();

    let mut params = evidence_test_params(&runtime, &repo, "Review pinned-only.md");
    params["evidence"] = json!({
        "ref": "feature/pinned-review",
        "include": ["included-from-disk.md"]
    });
    let ack = runtime
        .campaign
        .athena_consult_op(runtime.owned_campaign_ports(), params)
        .await
        .unwrap();
    let consult_id = ack["consultId"].as_str().unwrap();
    std::fs::write(repo.join("included-from-disk.md"), "edited after fire\n").unwrap();

    classify_and_drive(&runtime, consult_id, "AUDIT").await;

    let snapshot = runtime
        .store
        .get_consult_snapshot(consult_id)
        .unwrap()
        .unwrap();
    assert_eq!(snapshot.consult.phase, ConsultPhase::Gather.into());
    assert_eq!(
        snapshot.consult.evidence_ref.as_deref(),
        Some("feature/pinned-review")
    );
    assert_eq!(
        snapshot.consult.evidence_head_sha.as_deref(),
        Some(pinned_sha.as_str())
    );
    let checkout = runtime
        .campaign
        .evidence_read_root(runtime.campaign_ports(), &snapshot.consult)
        .await
        .unwrap();
    assert_eq!(
        std::fs::read_to_string(checkout.join("pinned-only.md")).unwrap(),
        "reviewed ref bytes\n"
    );
    assert_eq!(
        std::fs::read_to_string(checkout.join("included-from-disk.md")).unwrap(),
        "frozen working-tree bytes\n"
    );
    assert!(!checkout.join("rows.rs").exists());
}

#[tokio::test]
async fn pinned_consult_does_not_fail_when_worktree_gets_dirty_during_gather() {
    let (runtime, _routing) = runtime_with_seated_panel(&[("mock/member", Some(200_000))]);
    let repo = prepare_evidence_test_repo(&runtime, "pinned-gather-midflight");
    let mut params = evidence_test_params(&runtime, &repo, "Review the pinned repository");
    params["evidence"] = json!({ "ref": "main" });
    let ack = runtime
        .campaign
        .athena_consult_op(runtime.owned_campaign_ports(), params)
        .await
        .unwrap();
    let consult_id = ack["consultId"].as_str().unwrap();
    classify_and_drive(&runtime, consult_id, "AUDIT").await;

    let gathering = runtime.store.get_consult(consult_id).unwrap().unwrap();
    assert_eq!(gathering.phase, ConsultPhase::Gather.into());
    std::fs::write(repo.join("rows.rs"), "edit during gather\n").unwrap();
    runtime
        .campaign
        .drive_consult(runtime.owned_campaign_ports(), consult_id)
        .await;

    let consult = runtime.store.get_consult(consult_id).unwrap().unwrap();
    assert_ne!(consult.phase, LifecyclePhase::Failed);
    assert!(!consult
        .terminal_reason
        .as_deref()
        .unwrap_or_default()
        .contains("dirty_repository"));
}

#[tokio::test]
async fn pinned_consult_gather_covers_citations_in_source_coordinates() {
    let (runtime, _) = runtime_with_seated_panel(&MID_ROSTER);
    runtime.campaign.consult.use_manual_drives_for_test();
    let repo = prepare_evidence_test_repo(&runtime, "pinned-excerpt-gather-citation");
    let path = "rows.rs";
    let source: String = (1..=250)
        .map(|line| format!("// pinned row {line}\n"))
        .collect();
    std::fs::write(repo.join(path), &source).unwrap();
    evidence_git(&repo, &["add", path]);
    evidence_git(&repo, &["commit", "-qm", "pinned 250-line file"]);
    let pin = evidence_git(&repo, &["rev-parse", "HEAD"]);
    std::fs::write(repo.join(path), "// checkout HEAD row\n").unwrap();
    evidence_git(&repo, &["commit", "-qam", "shorter file after the pin"]);

    let mut params = mid_roster_params(&runtime, &repo, "Review the supplied lines");
    params["evidence"] = json!({"ref": pin, "include": [format!("{path}:143-225")]});
    let ports = runtime.owned_campaign_ports();
    let ack = runtime
        .campaign
        .athena_consult_op(ports.clone(), params)
        .await
        .unwrap();
    let id = ack["consultId"].as_str().unwrap();
    let consult = runtime.store.get_consult(id).unwrap().unwrap();
    runtime
        .store
        .transition_consult(
            id,
            ConsultPhase::Classify,
            consult.phase_epoch,
            ConsultPhase::Gather,
            -1,
            now_ms(),
        )
        .unwrap();
    let consult = runtime.store.get_consult(id).unwrap().unwrap();
    let root = runtime
        .campaign
        .evidence_read_root(runtime.campaign_ports(), &consult)
        .await
        .unwrap();
    assert_eq!(
        std::fs::read_to_string(root.join(path))
            .unwrap()
            .lines()
            .count(),
        83
    );
    let context = ConsultGatherRegistryContext {
        excluded_prefixes: Vec::new(),
        git_head: consult.evidence_head_sha.clone(),
        gather_root: Some(root.clone()),
        allowed_source_tools: Some(
            prefrontal_campaign::gather_evidence::runtime::gather_allowed_source_tools(&[]),
        ),
        max_package_tokens: None,
        frozen_excerpts: serde_json::from_str(&consult.evidence_includes_json).unwrap(),
    };
    let attempt = runtime
        .campaign
        .prepare_consult_attempt(
            ports,
            &consult,
            ConsultPhase::Gather,
            -1,
            "",
            1,
            "mock/model",
            json!({}),
            "gather".into(),
            None,
            json!([]),
            None,
            Some(serde_json::to_string(&context).unwrap()),
        )
        .unwrap();
    runtime
        .store
        .transition_llm_attempt(
            &attempt.attempt_id,
            prefrontal_core::consult::AttemptTrigger::SendAcknowledged,
            now_ms(),
        )
        .unwrap();
    let sent = runtime
        .store
        .get_llm_attempt(&attempt.attempt_id)
        .unwrap()
        .unwrap();
    let reply = json!({
        "interpretation": "Review the supplied lines",
        "snippets": [
            {"id": "inside", "path": path, "startLine": 163, "endLine": 182},
            {"id": "outside", "path": path, "startLine": 230, "endLine": 240},
        ],
        "omissions": [],
    });
    assert!(runtime.campaign.harvest_consult_gather_final_json(
        runtime.campaign_ports(),
        &sent,
        &reply.to_string(),
        now_ms(),
    ));
    let units = named_path_units(&runtime, id);
    let package = render_consult_evidence_package(&consult, &units, &root);
    assert!(!package.contains("unresolvable snippet"), "{package}");
    assert!(
        package.contains("outside the frozen excerpt rows.rs:230-240"),
        "{package}"
    );
    let (unit, snippet) = units
        .iter()
        .find_map(|unit| match &unit.payload {
            EvidencePayload::Snippet(snippet) => Some((unit, snippet)),
            _ => None,
        })
        .expect("in-range citation should become a snippet");
    assert_eq!(unit.gathered_at_git_head, pin);
    assert_eq!(
        (
            snippet.start_line,
            snippet.end_line,
            snippet.file_total_lines
        ),
        (163, 182, 250),
    );
    let expected: String = source
        .lines()
        .skip(162)
        .take(20)
        .map(|line| format!("{line}\n"))
        .collect();
    assert_eq!(snippet.text, expected);
}

// The files are stored with the consult, so nothing is left that could still write
// them later: a consult without them ends, and doesn't wait.
#[tokio::test]
async fn first_classify_ends_without_its_include_rows_and_checks_without_reading_bodies() {
    let rt = runtime();
    rt.campaign.consult.use_manual_drives_for_test();
    let repo = prepare_evidence_test_repo(&rt, "include-count-classify");
    std::fs::write(repo.join("first.md"), "first frozen bytes\n").unwrap();
    std::fs::write(repo.join("second.md"), "second frozen bytes\n").unwrap();
    let mut params = evidence_test_params(&rt, &repo, "Review the attached files");
    params["evidence"] = json!({"include": ["first.md", "second.md"]});
    let ack = rt
        .campaign
        .athena_consult_op(rt.owned_campaign_ports(), params)
        .await
        .unwrap();
    let id = ack["consultId"].as_str().unwrap();
    let consult = rt.store.get_consult(id).unwrap().unwrap();
    let missing = |consult: &ConsultRecord| {
        rt.campaign
            .missing_include_evidence(rt.campaign_ports(), consult)
            .map(|error| error.message)
    };
    let baseline = rt.store.verdict_basis_reads_for_test()[2];
    for manifest in ["[]", "not JSON"] {
        let mut consult = consult.clone();
        consult.evidence_includes_json = manifest.into();
        assert_eq!(missing(&consult), None);
    }
    assert_eq!(missing(&consult), None);

    let conn = rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap();
    conn.execute("UPDATE consult_evidence SET superseded_by=(SELECT unit_id FROM consult_evidence WHERE consult_id=?1 AND unit_seq=2) WHERE consult_id=?1 AND unit_seq=1", [id]).unwrap();
    assert_eq!(
        missing(&consult),
        None,
        "the superseded include still counts as stored"
    );
    assert_eq!(
        rt.store.verdict_basis_reads_for_test()[2],
        baseline,
        "the gate did not load evidence bodies"
    );

    conn.execute("UPDATE consult_evidence SET unit_json=replace(unit_json,'second frozen bytes','forged frozen bytes') WHERE consult_id=?1 AND unit_seq=2", [id]).unwrap();
    rt.campaign
        .drive_consult(rt.owned_campaign_ports(), id)
        .await;
    let failed = rt.store.get_consult_snapshot(id).unwrap().unwrap();
    assert!(failed.attempts.is_empty());
    assert_eq!(failed.consult.phase, LifecyclePhase::Failed);
    let reason = failed.consult.terminal_reason.unwrap();
    assert!(reason.contains("drifted from recorded sha256"), "{reason}");

    // An older version could stop before it stored a consult's files. README.md is
    // in the pinned commit, so only the missing evidence can tell this apart from a
    // sound consult.
    let mut params = evidence_test_params(&rt, &repo, "Review the attached readme");
    params["evidence"] = json!({"include": ["README.md"]});
    let ack = rt
        .campaign
        .athena_consult_op(rt.owned_campaign_ports(), params)
        .await
        .unwrap();
    let id = ack["consultId"].as_str().unwrap();
    conn.execute("DELETE FROM consult_evidence WHERE consult_id=?1", [id])
        .unwrap();
    rt.campaign
        .drive_consult(rt.owned_campaign_ports(), id)
        .await;
    let failed = rt.store.get_consult_snapshot(id).unwrap().unwrap();
    assert!(failed.attempts.is_empty());
    assert_eq!(failed.consult.phase, LifecyclePhase::Failed);
    let reason = failed.consult.terminal_reason.unwrap();
    assert!(
        reason.starts_with(
            "evidence_checkout_failed: frozen evidence include README.md cannot be read: "
        ),
        "{reason}"
    );
}

// A stop between the consult and its files must leave neither. The refused insert
// stands for that stop.
#[tokio::test]
async fn a_consult_is_never_stored_without_its_include_evidence() {
    let rt = runtime();
    rt.campaign.consult.use_manual_drives_for_test();
    let repo = prepare_evidence_test_repo(&rt, "include-atomic-create");
    std::fs::write(repo.join("notes.md"), "untracked notes\n").unwrap();
    let mut params = evidence_test_params(&rt, &repo, "Review the attached notes");
    params["evidence"] = json!({"include": ["notes.md"]});
    let conn = rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap();
    conn.execute_batch(
        "CREATE TRIGGER stop_before_evidence BEFORE INSERT ON consult_evidence
         BEGIN SELECT RAISE(ABORT, 'stopped before the evidence'); END;",
    )
    .unwrap();
    let consults = || -> i64 {
        conn.query_row("SELECT COUNT(*) FROM consult", [], |row| row.get(0))
            .unwrap()
    };
    let before = consults();
    let error = rt
        .campaign
        .athena_consult_op(rt.owned_campaign_ports(), params.clone())
        .await
        .unwrap_err();
    assert!(
        error.message.contains("stopped before the evidence"),
        "{}",
        error.message
    );
    assert_eq!(consults(), before);

    conn.execute_batch("DROP TRIGGER stop_before_evidence")
        .unwrap();
    let ack = rt
        .campaign
        .athena_consult_op(rt.owned_campaign_ports(), params)
        .await
        .unwrap();
    assert_eq!(
        rt.store
            .count_consult_include_evidence(ack["consultId"].as_str().unwrap())
            .unwrap(),
        1
    );
}

#[tokio::test]
async fn evidence_checkout_resumes_interrupted_include_freeze() {
    let rt = runtime();
    // The background consult drive would add its own reads to the store counter.
    rt.campaign.consult.use_manual_drives_for_test();
    let repo = prepare_evidence_test_repo(&rt, "interrupted-evidence-freeze");
    let include = "notes.md";
    let frozen = "notes captured at fire\n";
    std::fs::write(repo.join(include), frozen).unwrap();
    let mut params = evidence_test_params(&rt, &repo, "Review the included notes");
    params["evidence"] = json!({"include": [include]});
    let ack = rt
        .campaign
        .athena_consult_op(rt.owned_campaign_ports(), params)
        .await
        .unwrap();
    let id = ack["consultId"].as_str().unwrap();
    let consult = rt.store.get_consult(id).unwrap().unwrap();
    assert_eq!(rt.store.list_consult_evidence(id, None).unwrap().len(), 1);

    let cfg = rt.core_ctx.worktrees.lock().unwrap().clone();
    let checkout = crate::worktree::materialize_evidence_worktree(
        &cfg,
        id,
        &consult.repository_root(),
        consult.evidence_head_sha.as_deref().unwrap(),
    )
    .unwrap();
    // The process stopped after adding the checkout but before writing the overlay.
    assert!(!Path::new(&checkout.path).join(include).exists());
    std::fs::write(repo.join(include), "notes edited after the fire\n").unwrap();

    let root = rt
        .campaign
        .evidence_read_root(rt.campaign_ports(), &consult)
        .await
        .expect("an unfinished checkout should recover its include from durable evidence");
    assert_eq!(std::fs::read_to_string(root.join(include)).unwrap(), frozen);

    let includes = serde_json::from_str::<Vec<_>>(&consult.evidence_includes_json).unwrap();
    let reads = rt.store.connection_access_call_count();
    let parent = consult.repository_root();
    let resolution_children = || {
        let count = crate::worktree::git_command_count_for_test(&checkout.repo_root, "rev-parse");
        count
            + if parent != checkout.repo_root {
                crate::worktree::git_command_count_for_test(&parent, "rev-parse")
            } else {
                0
            }
    };
    let validation_children =
        || crate::worktree::git_command_count_for_test(&checkout.path, "rev-parse");
    let registration_children =
        || crate::worktree::git_command_count_for_test(&checkout.repo_root, "worktree list");
    let (resolved, validated, registered) = (
        resolution_children(),
        validation_children(),
        registration_children(),
    );
    let marked = rt
        .campaign
        .materialize_evidence_checkout(
            rt.campaign_ports(),
            &consult,
            consult.evidence_head_sha.as_deref().unwrap(),
            &includes,
        )
        .await
        .unwrap();
    assert_eq!(
        resolution_children() - resolved,
        2,
        "resolve the repository and pin once per reopen"
    );
    assert_eq!(
        validation_children() - validated,
        3,
        "check worktree, HEAD, and the overlay's Git directory"
    );
    assert_eq!(
        registration_children() - registered,
        0,
        "a linked checkout's registration is read directly"
    );
    assert_eq!(
        rt.store.connection_access_call_count() - reads,
        0,
        "an intact marker needs no persisted evidence read"
    );
    assert_eq!(
        std::fs::read_to_string(marked.join(include)).unwrap(),
        frozen
    );

    std::fs::write(root.join(include), "x".repeat(frozen.len())).unwrap();
    let error = rt
        .campaign
        .evidence_read_root(rt.campaign_ports(), &consult)
        .await
        .expect_err("a completed overlay should not be rewritten to hide drift");
    assert!(error.message.contains("drifted from recorded sha256"));

    evidence_git(
        &root,
        &["commit", "--allow-empty", "-m", "change evidence HEAD"],
    );
    let changed_head = evidence_git(&root, &["rev-parse", "HEAD"]);
    let error = rt
        .campaign
        .evidence_read_root(rt.campaign_ports(), &consult)
        .await
        .expect_err("reopening must still check the pinned HEAD");
    assert!(
        error.message.contains(&format!(
            "is at {changed_head}, expected {}",
            checkout.head_sha
        )),
        "{error:?}"
    );

    evidence_git(&repo, &["worktree", "remove", "--force", &checkout.path]);
    evidence_git(
        &repo,
        &[
            "clone",
            "--no-hardlinks",
            &checkout.repo_root,
            &checkout.path,
        ],
    );
    evidence_git(&root, &["checkout", "--detach", &checkout.head_sha]);
    let error = rt
        .campaign
        .evidence_read_root(rt.campaign_ports(), &consult)
        .await
        .expect_err("a different repository at the same path and SHA is not the linked checkout");
    assert!(
        error.message.contains("not registered as a worktree"),
        "{error:?}"
    );
}

#[tokio::test]
async fn untracked_included_file_allows_consult_to_proceed() {
    let runtime = drivable_evidence_runtime();
    let repo = prepare_evidence_test_repo(&runtime, "untracked-directory-include");
    std::fs::create_dir_all(repo.join("docs")).unwrap();
    let expected = b"new untracked evidence\\n";
    std::fs::write(repo.join("docs/new.md"), expected).unwrap();
    let mut params = evidence_test_params(&runtime, &repo, "Review included documentation");
    params["evidence"] = json!({ "include": ["docs/new.md"] });
    let ack = runtime
        .campaign
        .athena_consult_op(runtime.owned_campaign_ports(), params)
        .await
        .unwrap();
    let consult_id = ack["consultId"].as_str().unwrap();

    classify_and_drive(&runtime, consult_id, "AUDIT").await;

    let consult = runtime.store.get_consult(consult_id).unwrap().unwrap();
    assert_ne!(consult.phase, LifecyclePhase::Failed);
    assert!(!consult
        .terminal_reason
        .as_deref()
        .unwrap_or_default()
        .contains("dirty_repository"));
    let checkout = runtime
        .campaign
        .evidence_read_root(runtime.campaign_ports(), &consult)
        .await
        .unwrap();
    assert_eq!(
        std::fs::read(checkout.join("docs/new.md")).unwrap(),
        expected
    );
}

/// An untracked file inside a directory the commit tracks does not ride along
/// when the directory is included: a tracked directory expands through the
/// pinned tree only. (A directory the commit does not track at all is read
/// from disk instead; see the ignored-directory include test.)
#[tokio::test]
async fn untracked_file_under_included_directory_is_not_attached() {
    let runtime = runtime();
    let repo = prepare_evidence_test_repo(&runtime, "directory-include");
    std::fs::create_dir_all(repo.join("docs")).unwrap();
    std::fs::write(repo.join("docs/tracked.md"), "tracked\n").unwrap();
    evidence_git(&repo, &["add", "docs/tracked.md"]);
    evidence_git(&repo, &["commit", "-q", "-m", "tracked docs"]);
    let expected = b"directory evidence\\n";
    std::fs::write(repo.join("docs/new.md"), expected).unwrap();
    let mut params = evidence_test_params(&runtime, &repo, "Review included documentation");
    params["evidence"] = json!({ "include": ["docs"] });
    let ack = runtime
        .campaign
        .athena_consult_op(runtime.owned_campaign_ports(), params)
        .await
        .unwrap();
    let consult_id = ack["consultId"].as_str().unwrap();

    let consult = runtime.store.get_consult(consult_id).unwrap().unwrap();
    assert_eq!(ack["state"], "running");
    let records: Vec<EvidenceIncludeRecord> =
        serde_json::from_str(&consult.evidence_includes_json).unwrap();
    assert_eq!(
        records
            .iter()
            .map(|record| record.path.as_str())
            .collect::<Vec<_>>(),
        vec!["docs/tracked.md"]
    );
    let checkout = runtime
        .campaign
        .evidence_read_root(runtime.campaign_ports(), &consult)
        .await
        .unwrap();
    assert!(!checkout.join("docs/new.md").exists());
}

#[tokio::test]
async fn modified_tracked_include_proceeds_with_working_tree_bytes_frozen() {
    let runtime = drivable_evidence_runtime();
    let repo = prepare_evidence_test_repo(&runtime, "modified-tracked-include");
    let path = repo.join("tracked.md");
    std::fs::write(&path, "HEAD bytes\\n").unwrap();
    evidence_git(&repo, &["add", "tracked.md"]);
    evidence_git(&repo, &["commit", "-q", "-m", "tracked evidence"]);
    let expected = b"working-tree bytes\\n";
    std::fs::write(&path, expected).unwrap();
    let mut params = evidence_test_params(&runtime, &repo, "Review the tracked evidence");
    params["evidence"] = json!({ "include": ["tracked.md"] });
    let ack = runtime
        .campaign
        .athena_consult_op(runtime.owned_campaign_ports(), params)
        .await
        .unwrap();
    let consult_id = ack["consultId"].as_str().unwrap();

    classify_and_drive(&runtime, consult_id, "AUDIT").await;

    let consult = runtime.store.get_consult(consult_id).unwrap().unwrap();
    assert_ne!(consult.phase, LifecyclePhase::Failed);
    assert!(!consult
        .terminal_reason
        .as_deref()
        .unwrap_or_default()
        .contains("dirty_repository"));
    let checkout = runtime
        .campaign
        .evidence_read_root(runtime.campaign_ports(), &consult)
        .await
        .unwrap();
    assert_eq!(
        std::fs::read(checkout.join("tracked.md")).unwrap(),
        expected
    );
    assert_ne!(
        std::fs::read(checkout.join("tracked.md")).unwrap(),
        b"HEAD bytes\\n"
    );
}

#[tokio::test]
async fn dirty_file_outside_includes_refuses_and_lists_only_that_file() {
    let runtime = drivable_evidence_runtime();
    let repo = prepare_evidence_test_repo(&runtime, "outside-include-dirty");
    std::fs::write(repo.join("included.md"), "included bytes\\n").unwrap();
    std::fs::write(repo.join("outside.md"), "outside bytes\\n").unwrap();
    let mut params = evidence_test_params(&runtime, &repo, "Review included evidence");
    params["evidence"] = json!({ "include": ["included.md"] });
    let ack = runtime
        .campaign
        .athena_consult_op(runtime.owned_campaign_ports(), params)
        .await
        .unwrap();
    let consult_id = ack["consultId"].as_str().unwrap();

    classify_and_drive(&runtime, consult_id, "AUDIT").await;

    let consult = runtime.store.get_consult(consult_id).unwrap().unwrap();
    assert_eq!(consult.phase, LifecyclePhase::Failed);
    let reason = consult.terminal_reason.unwrap_or_default();
    assert!(reason.contains("outside.md"), "{reason}");
    assert!(!reason.contains("included.md"), "{reason}");
}

#[tokio::test]
async fn dirty_repository_refusal_lists_whole_paths_and_publishes_the_complete_list() {
    let runtime = drivable_evidence_runtime();
    let repo = prepare_evidence_test_repo(&runtime, "many-outside-include-dirty");
    std::fs::write(repo.join("included.md"), "included evidence\n").unwrap();

    // Keep a path longer than the generic failure-detail limit in the displayed set.
    let long_path = format!(
        "a-long/{}/{}/{}/{}/source.rs",
        "segment-".to_string() + &"x".repeat(150),
        "segment-".to_string() + &"y".repeat(150),
        "segment-".to_string() + &"z".repeat(150),
        "segment-".to_string() + &"w".repeat(150),
    );
    let mut dirty_paths = vec![long_path.clone()];
    for index in 0..29 {
        dirty_paths.push(format!("dirty-{index:02}.md"));
    }
    for path in &dirty_paths {
        let absolute = repo.join(path);
        std::fs::create_dir_all(absolute.parent().unwrap()).unwrap();
        std::fs::write(absolute, "uncommitted\n").unwrap();
    }

    let mut params = evidence_test_params(&runtime, &repo, "Review included evidence");
    params["evidence"] = json!({ "include": ["included.md"] });
    let ack = runtime
        .campaign
        .athena_consult_op(runtime.owned_campaign_ports(), params)
        .await
        .unwrap();
    let consult_id = ack["consultId"].as_str().unwrap();
    classify_and_drive(&runtime, consult_id, "AUDIT").await;

    let consult = runtime.store.get_consult(consult_id).unwrap().unwrap();
    assert_eq!(consult.phase, LifecyclePhase::Failed);
    let reason = consult.terminal_reason.unwrap_or_default();
    assert!(reason.contains("Uncovered dirty paths:"), "{reason}");
    assert!(reason.contains(&format!("- {long_path}")), "{reason}");
    assert!(!reason.contains("included.md"), "{reason}");
    assert!(reason.contains("and 10 more"), "{reason}");
    assert!(
        reason.contains("add the paths to `evidence.include`"),
        "{reason}"
    );
    assert!(
        reason
            .contains("pin `evidence.ref` to a commit (pinned consults skip the dirtiness check)"),
        "{reason}"
    );

    let listing = reason
        .split_once("Uncovered dirty paths:\n")
        .unwrap()
        .1
        .split_once("\nTo proceed,")
        .unwrap()
        .0;
    let listed_paths = listing
        .lines()
        .filter_map(|line| line.strip_prefix("- "))
        .collect::<Vec<_>>();
    assert_eq!(listed_paths.len(), 20, "{listing}");
    assert!(listed_paths.contains(&long_path.as_str()), "{listing}");
    assert_eq!(listing.lines().last(), Some("and 10 more"), "{listing}");

    let report_path = repo.join(format!(
        ".cortexkit/prefrontal/reports/consult-dirty-{consult_id}.txt"
    ));
    let full_list = std::fs::read_to_string(&report_path).unwrap();
    assert_eq!(full_list.lines().count(), 30, "{full_list}");
    for path in &dirty_paths {
        assert!(full_list.lines().any(|line| line == path), "missing {path}");
    }

    let markdown_path = consult_output_directory(&consult.caller_directory, consult_id)
        .join(format!("consult-{consult_id}.md"));
    let markdown = std::fs::read_to_string(markdown_path).unwrap();
    assert!(markdown.contains(&reason), "{markdown}");
}

#[tokio::test]
async fn evidence_include_freezes_ignored_bytes_and_records_sha256() {
    let runtime = runtime();
    let repo = prepare_evidence_test_repo(&runtime, "evidence-include");
    std::fs::write(repo.join(".gitignore"), "private/\n").unwrap();
    evidence_git(&repo, &["add", ".gitignore"]);
    evidence_git(&repo, &["commit", "-q", "-m", "ignore evidence"]);
    std::fs::create_dir_all(repo.join("private")).unwrap();
    let expected = b"ignored evidence bytes\n";
    std::fs::write(repo.join("private/review.md"), expected).unwrap();

    let mut params = evidence_test_params(&runtime, &repo, "Review private/review.md");
    params["evidence"] = json!({ "include": ["private/review.md"] });
    let ack = runtime
        .campaign
        .athena_consult_op(runtime.owned_campaign_ports(), params)
        .await
        .unwrap();
    let consult = runtime
        .store
        .get_consult(ack["consultId"].as_str().unwrap())
        .unwrap()
        .unwrap();
    let records: Vec<EvidenceIncludeRecord> =
        serde_json::from_str(&consult.evidence_includes_json).unwrap();
    assert_eq!(records.len(), 1);
    assert_eq!(records[0].path, "private/review.md");
    assert_eq!(records[0].sha256, format!("{:x}", Sha256::digest(expected)));
    assert_eq!(records[0].bytes, expected.len() as u64);
    assert_eq!(records[0].placed_bytes, Some(expected.len() as u64));
    let root = runtime
        .campaign
        .evidence_read_root(runtime.campaign_ports(), &consult)
        .await
        .unwrap();
    assert_eq!(
        std::fs::read(root.join("private/review.md")).unwrap(),
        expected
    );
    let evidence = runtime
        .store
        .list_consult_evidence(&consult.consult_id, None)
        .unwrap();
    assert_eq!(
        evidence.len(),
        1,
        "one include must mint one durable evidence unit"
    );
    assert_eq!(evidence[0].kind, "include");
    let unit = evidence_record_to_unit(&evidence[0]).unwrap();
    let EvidencePayload::Include(include) = &unit.payload else {
        panic!("expected include evidence payload");
    };
    assert_eq!(include.text.as_bytes(), expected);
    assert_eq!(include.path, "private/review.md");
    assert_eq!(include.sha256, format!("{:x}", Sha256::digest(expected)));
    assert_eq!(include.bytes, expected.len() as u64);
    let package = render_consult_evidence_package(&consult, &[unit], &root);
    assert!(package.contains("include `private/review.md`"), "{package}");
    assert!(package.contains("placed: whole"), "{package}");
    assert!(package.contains("ignored evidence bytes"), "{package}");

    // The report header lists every included file with its frozen digest so a
    // seat's citation can be matched to the exact bytes reviewed.
    let output = write_consult_output(
        &consult,
        &json!({ "body": "reviewed" }),
        ConsultPhase::Done,
        "completed",
    )
    .unwrap();
    let report = std::fs::read_to_string(output).unwrap();
    assert!(
        report.contains("(+1 included files)\n  included: private/review.md sha256 ")
            && report.contains(&format!("{:x}", Sha256::digest(expected)))
            && report.contains(&format!("bytes: {} placed: whole", expected.len())),
        "header must name the included path and its sha256: {report}"
    );
}

#[tokio::test]
async fn spec_draft_named_file_freezes_and_folder_reaches_the_gather() {
    let (runtime, _routing) = runtime_with_seated_panel(&[("policy/spec-seat", Some(128_000))]);
    let repo = prepare_evidence_test_repo(&runtime, "spec-draft-evidence-paths");
    let files = [
        ("crates/mc-module/src/x.rs", "// current\n"),
        ("crates_old/mc-module/src/x.rs", "// archived\n"),
    ];
    for (path, text) in files {
        let file = repo.join(path);
        std::fs::create_dir_all(file.parent().unwrap()).unwrap();
        std::fs::write(file, text).unwrap();
    }
    let draft_path = repo.join("spec.md");
    let draft = valid_spec_draft()
            .replacen("---\ntitle:", "---\nevidence:\n  exclude:\n    - crates_old/\ntitle:", 1)
            .replace("Preserve the public contract.", "Read `crates/mc-module/src/x.rs:1` under `crates/mc-module/`. `crates/mc-module/src/missing.rs` is a future path. `crates_old/mc-module/src/x.rs` is out of scope.");
    std::fs::write(&draft_path, draft).unwrap();
    evidence_git(&repo, &["add", "crates", "crates_old", "spec.md"]);
    evidence_git(&repo, &["commit", "-qm", "spec draft evidence fixture"]);
    let mut params =
        evidence_test_params(&runtime, &repo, &format!("draft: {}", draft_path.display()));
    params["requestedKind"] = json!("spec");
    let reply = runtime
        .campaign
        .athena_consult_op(runtime.owned_campaign_ports(), params)
        .await
        .unwrap();
    let id = reply["consultId"].as_str().unwrap();
    let mut consult = runtime.store.get_consult(id).unwrap().unwrap();
    let units = runtime.store.list_consult_evidence(id, None).unwrap();
    let [record] = units.as_slice() else {
        panic!("expected one frozen include, got {units:?}")
    };
    let unit = evidence_record_to_unit(record).unwrap();
    let EvidencePayload::Include(include) = unit.payload else {
        panic!("expected frozen include")
    };
    assert_eq!(include.path, files[0].0);
    assert_eq!(include.text, files[0].1);

    // The classifier promotes the fired consult to Spec before gather.
    consult.kind = prefrontal_core::consult::types::ConsultKind::Spec;
    let prompt = runtime
        .campaign
        .initial_gather_prompt(runtime.campaign_ports(), &consult)
        .unwrap();
    let scope: Value = serde_json::from_str(
        prompt
            .lines()
            .find(|line| line.starts_with("{\"draftEvidencePaths\":"))
            .expect("gather gets a data block beside the draft"),
    )
    .unwrap();
    assert_eq!(
        scope["draftEvidencePaths"]["namedFiles"],
        json!([files[0].0])
    );
    assert_eq!(
        scope["draftEvidencePaths"]["namedFolders"],
        json!(["crates/mc-module"])
    );
    assert_eq!(
        scope["draftEvidencePaths"]["missingPaths"],
        json!(["crates/mc-module/src/missing.rs"])
    );
    assert_eq!(
        scope["draftEvidencePaths"]["excludedPrefixes"],
        json!(["crates_old"])
    );
}

#[tokio::test]
async fn spec_front_matter_includes_freeze_into_the_gather_package_and_missing_paths_refuse() {
    let primary_runtime = runtime();
    let repo = prepare_evidence_test_repo(&primary_runtime, "inc");
    std::fs::create_dir_all(repo.join("docs")).unwrap();
    std::fs::write(
        repo.join("docs/rulings.md"),
        "R1 Preserve the complete ruling.\n",
    )
    .unwrap();
    let draft_path = repo.join("spec.md");
    let draft = valid_spec_draft().replacen(
        "---\ntitle:",
        "---\nincludes:\n  - docs/rulings.md\ntitle:",
        1,
    );
    std::fs::write(&draft_path, draft).unwrap();
    evidence_git(&repo, &["add", "docs/rulings.md", "spec.md"]);
    evidence_git(&repo, &["commit", "-q", "-m", "spec include fixture"]);
    let mut params = evidence_test_params(
        &primary_runtime,
        &repo,
        &format!("draft: {}", draft_path.display()),
    );
    params["requestedKind"] = json!("spec");

    let ack = primary_runtime
        .campaign
        .athena_consult_op(primary_runtime.owned_campaign_ports(), params)
        .await
        .unwrap();
    let consult_id = ack["consultId"].as_str().unwrap();
    let consult = primary_runtime
        .store
        .get_consult(consult_id)
        .unwrap()
        .unwrap();
    let records = primary_runtime
        .store
        .list_consult_evidence(consult_id, None)
        .unwrap();
    assert_eq!(records.len(), 1);
    let include = evidence_record_to_unit(&records[0]).unwrap();
    let EvidencePayload::Include(payload) = &include.payload else {
        panic!("spec front matter must produce an include unit");
    };
    assert_eq!(payload.path, "docs/rulings.md");
    assert_eq!(payload.text, "R1 Preserve the complete ruling.\n");
    let root = primary_runtime
        .campaign
        .evidence_read_root(primary_runtime.campaign_ports(), &consult)
        .await
        .unwrap();
    let package = render_consult_evidence_package(&consult, &[include], &root);
    assert!(package.contains("include `docs/rulings.md`"), "{package}");
    assert!(
        package.contains("R1 Preserve the complete ruling."),
        "{package}"
    );

    let missing_runtime = runtime();
    let missing_repo = prepare_evidence_test_repo(&missing_runtime, "spec-missing-include");
    let missing_draft_path = missing_repo.join("spec.md");
    let missing_draft = valid_spec_draft().replacen(
        "---\ntitle:",
        "---\nincludes:\n  - docs/missing-rulings.md\ntitle:",
        1,
    );
    std::fs::write(&missing_draft_path, missing_draft).unwrap();
    evidence_git(&missing_repo, &["add", "spec.md"]);
    evidence_git(
        &missing_repo,
        &["commit", "-q", "-m", "missing include fixture"],
    );
    let mut missing_params = evidence_test_params(
        &missing_runtime,
        &missing_repo,
        &format!("draft: {}", missing_draft_path.display()),
    );
    missing_params["requestedKind"] = json!("spec");
    let error = missing_runtime
        .campaign
        .athena_consult_op(missing_runtime.owned_campaign_ports(), missing_params)
        .await
        .unwrap_err();
    assert_eq!(error.code, "evidence_path_unresolved");
    assert!(
        prefrontal_process::git_relative_key(&error.message).contains("docs/missing-rulings.md"),
        "{}",
        error.message
    );
    let connection = rusqlite::Connection::open(&missing_runtime.core_ctx.sqlite_path).unwrap();
    assert_eq!(
        connection
            .query_row("SELECT COUNT(*) FROM consult", [], |row| row
                .get::<_, i64>(0))
            .unwrap(),
        0
    );
}

/// The spec class policy supplies the capacity to admit a named include.
#[tokio::test]
async fn spec_creation_uses_class_policy_to_admit_its_evidence() {
    let (runtime, _routing) = runtime_with_seated_panel(&[("policy/spec-seat", Some(128_000))]);
    let repo = prepare_evidence_test_repo(&runtime, "spec-include-budget");
    std::fs::create_dir_all(repo.join("docs")).unwrap();
    let include = "a complete spec include\n";
    std::fs::write(repo.join("docs/design.md"), include).unwrap();
    let draft_path = repo.join("spec.md");
    let draft = valid_spec_draft().replacen(
        "---\ntitle:",
        "---\nincludes:\n  - docs/design.md\ntitle:",
        1,
    );
    std::fs::write(&draft_path, draft).unwrap();
    evidence_git(&repo, &["add", "docs/design.md", "spec.md"]);
    evidence_git(&repo, &["commit", "-q", "-m", "spec budget fixture"]);
    let mut params =
        evidence_test_params(&runtime, &repo, &format!("draft: {}", draft_path.display()));
    params["requestedKind"] = json!("spec");

    let ack = runtime
        .campaign
        .athena_consult_op(runtime.owned_campaign_ports(), params)
        .await
        .unwrap();
    let consult_id = ack["consultId"].as_str().unwrap();
    let consult = runtime.store.get_consult(consult_id).unwrap().unwrap();
    assert_eq!(consult.selection_mode, "class_policy");
    assert_eq!(consult.roster_json, "[]");
    let config: Value =
        serde_json::from_str(consult.effective_config_json.as_deref().unwrap()).unwrap();
    assert_eq!(config, json!({"rigor":{"userCeiling":"r2"}}));
    let includes = runtime
        .store
        .list_consult_evidence(consult_id, None)
        .unwrap()
        .iter()
        .filter_map(
            |record| match evidence_record_to_unit(record).unwrap().payload {
                EvidencePayload::Include(payload) => Some((payload.path, payload.text)),
                _ => None,
            },
        )
        .collect::<Vec<_>>();
    assert_eq!(
        includes,
        vec![("docs/design.md".to_string(), include.to_string())]
    );
    let connection = rusqlite::Connection::open(&runtime.core_ctx.sqlite_path).unwrap();
    assert_eq!(
        connection
            .query_row("SELECT COUNT(*) FROM consult", [], |row| row
                .get::<_, i64>(0))
            .unwrap(),
        1
    );
}

// Hold the blocking intake until both replies are checked so the test proves
// their ordering without relying on wall-clock latency.
#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn consult_slow_freeze_replies_quickly_and_other_ops_remain_responsive() {
    let runtime = runtime();
    let repo = prepare_evidence_test_repo(&runtime, "slow-submit");
    let prompt = "slow-freeze-fixture review";
    let (intake_entered, release_intake) =
        crate::manager_runtime::CampaignService::hold_slow_evidence_intake_for_test(prompt);
    let params = evidence_test_params(&runtime, &repo, prompt);
    let submit_runtime = runtime.clone();
    let submit = tokio::spawn(async move {
        submit_runtime
            .campaign
            .athena_consult_op(submit_runtime.owned_campaign_ports(), params)
            .await
    });
    intake_entered.await.unwrap();

    let list_runtime = runtime.clone();
    let list_consults =
        tokio::spawn(async move { list_runtime.athena_list_consults_op(json!({})) });
    let list_replied_while_intake_was_held =
        task_finishes_during_cooperative_turns(&list_consults).await;

    // The timeout intentionally remains production-owned at two seconds. The
    // paused clock advances it immediately while leaving the test gate closed.
    tokio::time::advance(std::time::Duration::from_secs(2)).await;
    let reply_arrived_before_release = task_finishes_during_cooperative_turns(&submit).await;
    let _ = release_intake.send(());

    let ack = submit.await.unwrap().unwrap();
    list_consults.await.unwrap().unwrap();
    assert!(
        list_replied_while_intake_was_held,
        "athena.list_consults did not reply while evidence intake was held"
    );
    assert!(
        reply_arrived_before_release,
        "consult reply waited for the held evidence intake to finish"
    );
    let row = runtime
        .store
        .get_consult(ack["consultId"].as_str().unwrap())
        .unwrap()
        .unwrap();
    assert!(row.prompt_json.contains("pendingEvidence"));
    assert!(runtime
        .campaign
        .finish_pending_evidence(runtime.owned_campaign_ports(), &row)
        .await
        .unwrap());
    let ready = runtime.store.get_consult(&row.consult_id).unwrap().unwrap();
    assert!(!ready.prompt_json.contains("pendingEvidence"));
    assert!(ready.evidence_head_sha.is_some());
}

async fn task_finishes_during_cooperative_turns<T>(task: &tokio::task::JoinHandle<T>) -> bool {
    // Run due timers and continuations without waiting on elapsed time.
    for _ in 0..256 {
        if task.is_finished() {
            return true;
        }
        tokio::task::yield_now().await;
    }
    task.is_finished()
}

#[tokio::test(start_paused = true)]
async fn consult_deferred_refused_include_fails_by_name() {
    let runtime = runtime();
    let repo = prepare_evidence_test_repo(&runtime, "slow-refused-submit");
    let prompt = "slow-freeze-fixture refused review";
    let (intake_entered, release_intake) =
        crate::manager_runtime::CampaignService::hold_slow_evidence_intake_for_test(prompt);
    let mut params = evidence_test_params(&runtime, &repo, prompt);
    params["evidence"] = json!({ "include": ["/etc/hosts"] });
    let submit_runtime = runtime.clone();
    let submit = tokio::spawn(async move {
        submit_runtime
            .campaign
            .athena_consult_op(submit_runtime.owned_campaign_ports(), params)
            .await
    });
    intake_entered.await.unwrap();
    tokio::time::advance(std::time::Duration::from_secs(2)).await;
    let ack = submit.await.unwrap().unwrap();
    assert!(release_intake.send(()).is_ok());
    let id = ack["consultId"].as_str().unwrap();
    runtime
        .campaign
        .consult_runtime_drive_consult(runtime.owned_campaign_ports(), id)
        .await;
    let failed = runtime.store.get_consult(id).unwrap().unwrap();
    assert_eq!(failed.phase, LifecyclePhase::Failed);
    assert!(failed
        .terminal_reason
        .as_deref()
        .unwrap()
        .contains("/etc/hosts"));
    let view = runtime
        .athena_get_consult_op(json!({ "consultId": id }))
        .await
        .unwrap();
    assert!(view.to_string().contains("/etc/hosts"));
}

#[tokio::test]
async fn refire_evidence_inherits_the_source_sha_and_included_bytes() {
    let runtime = runtime();
    let repo = prepare_evidence_test_repo(&runtime, "evidence-refire");
    std::fs::write(repo.join(".gitignore"), "private/\n").unwrap();
    evidence_git(&repo, &["add", ".gitignore"]);
    evidence_git(&repo, &["commit", "-q", "-m", "ignore evidence"]);
    let source_sha = evidence_git(&repo, &["rev-parse", "HEAD"]);
    std::fs::create_dir_all(repo.join("private")).unwrap();
    std::fs::write(repo.join("private/refire.md"), "source bytes\n").unwrap();
    let mut source_params = evidence_test_params(&runtime, &repo, "Review private/refire.md");
    source_params["evidence"] = json!({ "include": ["private/refire.md"] });
    let source_ack = runtime
        .campaign
        .athena_consult_op(runtime.owned_campaign_ports(), source_params)
        .await
        .unwrap();
    let source_id = source_ack["consultId"].as_str().unwrap().to_string();

    std::fs::write(repo.join("private/refire.md"), "changed live bytes\n").unwrap();
    std::fs::write(repo.join("README.md"), "new head\n").unwrap();
    evidence_git(&repo, &["add", "README.md"]);
    evidence_git(&repo, &["commit", "-q", "-m", "advance head"]);
    let mut params: AthenaConsultParams = serde_json::from_value(evidence_test_params(
        &runtime,
        &repo,
        "Review private/refire.md",
    ))
    .unwrap();
    params.evidence_reused_from = Some(source_id);
    let inherited = runtime
        .campaign
        .prepare_athena_evidence(runtime.campaign_ports(), &params, None)
        .await
        .unwrap();
    assert_eq!(inherited.head_sha, source_sha);
    assert_eq!(inherited.includes.len(), 1);
    assert_eq!(inherited.includes[0].bytes, b"source bytes\n");
}

#[tokio::test]
async fn refire_explicit_local_includes_refresh_ignored_files_at_the_source_pin() {
    let runtime = runtime();
    let repo = prepare_evidence_test_repo(&runtime, "evidence-refire-refresh");
    std::fs::write(repo.join(".gitignore"), "private/\n").unwrap();
    evidence_git(&repo, &["add", ".gitignore"]);
    evidence_git(&repo, &["commit", "-q", "-m", "ignore evidence"]);
    let source_sha = evidence_git(&repo, &["rev-parse", "HEAD"]);
    let tracked_bytes = std::fs::read(repo.join("README.md")).unwrap();
    std::fs::create_dir_all(repo.join("private")).unwrap();
    std::fs::write(repo.join("private/refire.md"), "source bytes\n").unwrap();
    let mut source_params = evidence_test_params(&runtime, &repo, "Review attached evidence");
    source_params["evidence"] = json!({ "include": ["private/refire.md", "README.md"] });
    let source_ack = runtime
        .campaign
        .athena_consult_op(runtime.owned_campaign_ports(), source_params)
        .await
        .unwrap();
    let source_id = source_ack["consultId"].as_str().unwrap().to_string();

    std::fs::write(repo.join("private/refire.md"), "current ignored bytes\n").unwrap();
    std::fs::write(repo.join("README.md"), "later committed bytes\n").unwrap();
    evidence_git(&repo, &["commit", "-q", "-a", "-m", "advance head"]);
    std::fs::write(repo.join("README.md"), "dirty checkout bytes\n").unwrap();
    let mut params: AthenaConsultParams = serde_json::from_value(evidence_test_params(
        &runtime,
        &repo,
        "Review attached evidence",
    ))
    .unwrap();
    params.evidence_reused_from = Some(source_id);
    params.evidence_include_replaced = true;
    params.evidence = Some(AthenaEvidenceParams {
        include: vec!["private/refire.md".into(), "README.md".into()],
        revision: None,
    });
    let refreshed = runtime
        .campaign
        .prepare_athena_evidence(runtime.campaign_ports(), &params, None)
        .await
        .unwrap();
    assert_eq!(refreshed.head_sha, source_sha);
    assert_eq!(refreshed.includes.len(), 2);
    let ignored = refreshed
        .includes
        .iter()
        .find(|include| include.record.path == "private/refire.md")
        .unwrap();
    assert_eq!(ignored.bytes, b"current ignored bytes\n");
    let tracked = refreshed
        .includes
        .iter()
        .find(|include| include.record.path == "README.md")
        .unwrap();
    assert_eq!(
        tracked.bytes, tracked_bytes,
        "tracked includes read the source pin, not current HEAD or dirty bytes"
    );
}

/// A runtime whose routing is a fake and whose worktrees stay inside the fixture,
/// so a consult can be driven through its first phase in a test.
pub(crate) fn drivable_evidence_runtime() -> Arc<ManagerRuntime> {
    let runtime = runtime_with_cooldown_recorder(Arc::new(FakeRouteCooldownRecorder::default()));
    let root = runtime.core_ctx.project_root.join("worktrees");
    std::fs::create_dir_all(&root).unwrap();
    runtime.core_ctx.worktrees.lock().unwrap().root = Some(root.to_string_lossy().into_owned());
    runtime
}

// `git worktree add` held the athena.consult reply past the caller's 10 s
// deadline on large repositories. The fire must commit the consult and reply
// without creating the pinned checkout; the pump creates it in the consult's
// first phase, with the frozen bytes of an untracked include written into it.
#[tokio::test]
async fn fire_replies_before_the_pinned_checkout_exists_and_the_pump_creates_it() {
    let runtime = drivable_evidence_runtime();
    let repo = prepare_evidence_test_repo(&runtime, "deferred-checkout");
    std::fs::write(repo.join("notes.md"), "untracked notes\n").unwrap();
    let mut params = evidence_test_params(&runtime, &repo, "Review the attached notes");
    params["evidence"] = json!({ "include": ["notes.md"] });

    let ack = runtime
        .campaign
        .athena_consult_op(runtime.owned_campaign_ports(), params)
        .await
        .unwrap();
    let consult_id = ack["consultId"].as_str().unwrap().to_string();
    let consult = runtime.store.get_consult(&consult_id).unwrap().unwrap();
    let head = consult
        .evidence_head_sha
        .clone()
        .expect("the fire pins the evidence commit before replying");
    let config = runtime.core_ctx.worktrees.lock().unwrap().clone();
    let checkout = PathBuf::from(
        crate::worktree::evidence_worktree_path(
            &config,
            &consult_id,
            &consult.caller_directory,
            &head,
        )
        .unwrap(),
    );
    assert!(
        !checkout.exists(),
        "the fire replied only after creating {}",
        checkout.display()
    );
    // The include is frozen at the call, not when the pump runs.
    std::fs::write(repo.join("notes.md"), "edited after the fire\n").unwrap();

    runtime
        .campaign
        .drive_consult(runtime.owned_campaign_ports(), &consult_id)
        .await;

    assert_eq!(
        std::fs::read_to_string(checkout.join("notes.md")).unwrap(),
        "untracked notes\n",
        "the pump must place the bytes frozen at the call"
    );
    assert_eq!(git_head_for_directory(&checkout).unwrap(), head);
}

// The checkout used to be created inside the fire, which refused on failure.
// Now the pump creates it, so a failure must end the consult with a reason the
// caller sees in the consult detail instead of leaving it to retry.
#[tokio::test]
async fn deferred_checkout_failure_ends_the_consult_with_its_reason() {
    let runtime = drivable_evidence_runtime();
    let repo = prepare_evidence_test_repo(&runtime, "deferred-checkout-failure");
    let ack = runtime
        .campaign
        .athena_consult_op(
            runtime.owned_campaign_ports(),
            evidence_test_params(&runtime, &repo, "Explain the base commit"),
        )
        .await
        .unwrap();
    let consult_id = ack["consultId"].as_str().unwrap().to_string();

    crate::worktree::set_evidence_worktree_failure_for_test(
        Some(&consult_id),
        Some("injected checkout failure"),
    );
    runtime
        .campaign
        .drive_consult(runtime.owned_campaign_ports(), &consult_id)
        .await;
    crate::worktree::set_evidence_worktree_failure_for_test(None, None);

    let consult = runtime.store.get_consult(&consult_id).unwrap().unwrap();
    assert_eq!(consult.phase, LifecyclePhase::Failed);
    let reason = consult.terminal_reason.unwrap_or_default();
    assert!(reason.starts_with("evidence_checkout_failed: "), "{reason}");
    assert!(reason.contains("injected checkout failure"), "{reason}");
}

// A caller whose reply never arrived may ask again. While the first consult is
// live, the identical request adopts it instead of starting a second panel; a
// different prompt or session, or a request after the first consult ended,
// starts a new consult.
#[tokio::test]
async fn identical_prompt_reask_adopts_the_live_consult_until_it_is_terminal() {
    let runtime = runtime();
    let repo = prepare_evidence_test_repo(&runtime, "reask");
    let params = evidence_test_params(&runtime, &repo, "Explain the base commit");
    let count = || {
        rusqlite::Connection::open(&runtime.core_ctx.sqlite_path)
            .unwrap()
            .query_row("SELECT COUNT(*) FROM consult", [], |row| {
                row.get::<_, i64>(0)
            })
            .unwrap()
    };

    let first = runtime
        .campaign
        .athena_consult_op(runtime.owned_campaign_ports(), params.clone())
        .await
        .unwrap();
    assert!(first.get("adopted").is_none(), "{first}");
    let again = runtime
        .campaign
        .athena_consult_op(runtime.owned_campaign_ports(), params.clone())
        .await
        .unwrap();
    assert_eq!(again["consultId"], first["consultId"]);
    assert_eq!(again["adopted"], true);
    assert_eq!(count(), 1);

    let other_prompt = runtime
        .campaign
        .athena_consult_op(
            runtime.owned_campaign_ports(),
            evidence_test_params(&runtime, &repo, "Explain the base commit's parent"),
        )
        .await
        .unwrap();
    assert_ne!(other_prompt["consultId"], first["consultId"]);
    assert!(other_prompt.get("adopted").is_none(), "{other_prompt}");
    let mut other_session = params.clone();
    other_session["callerSession"] = json!("another-parent");
    let other_session = runtime
        .campaign
        .athena_consult_op(runtime.owned_campaign_ports(), other_session)
        .await
        .unwrap();
    assert_ne!(other_session["consultId"], first["consultId"]);
    assert_eq!(count(), 3);

    let first_id = first["consultId"].as_str().unwrap();
    let snapshot = runtime
        .store
        .get_consult_snapshot(first_id)
        .unwrap()
        .unwrap();
    let outcome = runtime
        .campaign
        .terminalize_consult(
            runtime.owned_campaign_ports(),
            &snapshot,
            ConsultPhase::Failed,
            "canceled",
            None,
        )
        .await
        .unwrap();
    assert!(matches!(outcome, ConsultCasOutcome::Applied { .. }));
    let fresh = runtime
        .campaign
        .athena_consult_op(runtime.owned_campaign_ports(), params)
        .await
        .unwrap();
    assert_ne!(fresh["consultId"], first["consultId"]);
    assert!(fresh.get("adopted").is_none(), "{fresh}");
    assert_eq!(count(), 4);
}

#[tokio::test]
async fn evidence_include_fences_refuse_before_classification() {
    for (name, bytes, expected_code) in [
        ("binary.bin", vec![b'a', 0, b'b'], "evidence_include_binary"),
        (
            "oversize.txt",
            vec![b'x'; ATHENA_EVIDENCE_INCLUDE_LIMIT as usize + 1],
            "evidence_include_too_large",
        ),
    ] {
        let runtime = runtime();
        let repo = prepare_evidence_test_repo(&runtime, name);
        std::fs::write(repo.join(name), bytes).unwrap();
        let mut params = evidence_test_params(&runtime, &repo, "Inspect supplied evidence");
        params["evidence"] = json!({ "include": [name] });
        assert_evidence_intake_refused(&runtime, params, expected_code, name).await;
    }

    let runtime = runtime();
    let repo = prepare_evidence_test_repo(&runtime, "outside-fence");
    let outside = runtime.core_ctx.project_root.join("outside-evidence.md");
    std::fs::write(&outside, "outside\n").unwrap();
    let mut params = evidence_test_params(&runtime, &repo, "Inspect supplied evidence");
    params["evidence"] = json!({ "include": [outside] });
    assert_evidence_intake_refused(
        &runtime,
        params,
        "evidence_path_refused",
        outside.to_str().unwrap(),
    )
    .await;
}

async fn ready_evidence_consult(runtime: &Arc<ManagerRuntime>, id: &str) -> ConsultRecord {
    let row = runtime.store.get_consult(id).unwrap().unwrap();
    runtime
        .campaign
        .finish_pending_evidence(runtime.owned_campaign_ports(), &row)
        .await
        .unwrap();
    runtime.store.get_consult(id).unwrap().unwrap()
}

// Slow content checks may commit a consult, but refused evidence must never
// reach a classifier or gatherer. Fast refusals still leave no consult row.
async fn assert_evidence_intake_refused(
    runtime: &Arc<ManagerRuntime>,
    params: Value,
    code: &str,
    path: &str,
) {
    match runtime
        .campaign
        .athena_consult_op(runtime.owned_campaign_ports(), params)
        .await
    {
        Err(error) => {
            assert_eq!(error.code, code);
            assert!(error.message.contains(path), "{}", error.message);
            let connection = rusqlite::Connection::open(&runtime.core_ctx.sqlite_path).unwrap();
            assert_eq!(
                connection
                    .query_row("SELECT COUNT(*) FROM consult", [], |row| row
                        .get::<_, i64>(0))
                    .unwrap(),
                0
            );
        }
        Ok(ack) => {
            let id = ack["consultId"].as_str().unwrap();
            runtime
                .campaign
                .consult_runtime_drive_consult(runtime.owned_campaign_ports(), id)
                .await;
            let snapshot = runtime.store.get_consult_snapshot(id).unwrap().unwrap();
            assert_eq!(snapshot.consult.phase, LifecyclePhase::Failed);
            let reason = snapshot.consult.terminal_reason.as_deref().unwrap();
            assert!(reason.contains(code) && reason.contains(path), "{reason}");
            assert!(snapshot.attempts.is_empty());
        }
    }
}

/// Explicit evidence must fit the class policies before paying for classification.
#[tokio::test]
async fn evidence_include_ceiling_refuses_before_classification() {
    let (runtime, _) =
        runtime_with_seated_panel(&[("big/seat", Some(1_000_000)), ("tiny/seat", Some(80_010))]);
    let repo = prepare_evidence_test_repo(&runtime, "evidence-budget");
    commit_named_files(&repo, &[("first.md", 24), ("second.md", 30)]);
    let mut params = evidence_test_params(&runtime, &repo, "Inspect supplied evidence");
    params["evidence"] = json!({"include":["first.md","second.md"]});
    let error = runtime
        .campaign
        .athena_consult_op(runtime.owned_campaign_ports(), params)
        .await
        .unwrap_err();
    let reason = &error.message;
    for expected in [
        "first.md (24 bytes",
        "second.md (30 bytes",
        "5 tokens, set by tiny/seat",
    ] {
        assert!(reason.contains(expected), "{reason}");
    }
    assert_no_model_attempts(&runtime);
}

/// A size refusal over many files stays short: the total against the limit,
/// the ten largest files with sizes and a count of the rest, and the path of a
/// file in the caller's report directory listing every file. This holds for
/// both the panel-ceiling refusal and the include byte limit.
#[tokio::test]
async fn evidence_size_refusal_names_the_ten_largest_and_writes_the_full_list() {
    let (runtime, _routing) = runtime_with_seated_panel(&[("tiny/seat", Some(80_010))]);
    let repo = prepare_evidence_test_repo(&runtime, "evidence-budget-many");
    std::fs::create_dir_all(repo.join("listed")).unwrap();
    for index in 0..15 {
        std::fs::write(
            repo.join(format!("listed/f-{index:02}.md")),
            "x".repeat((index + 1) * 10),
        )
        .unwrap();
    }
    evidence_git(&repo, &["add", "listed"]);
    evidence_git(&repo, &["commit", "-q", "-m", "many small files"]);
    let full_list = |message: &str| -> String {
        assert!(
            !message.contains('\u{1e}'),
            "the list separator never reaches the caller: {message}"
        );
        let path = message
            .rsplit_once("full list: ")
            .map(|(_, path)| path.trim())
            .unwrap_or_else(|| panic!("no full list path: {message}"));
        assert!(
            Path::new(path).starts_with(repo.join(".cortexkit/prefrontal/task-outputs")),
            "{path}"
        );
        std::fs::read_to_string(path).unwrap_or_else(|error| panic!("{path}: {error}"))
    };

    let mut params = evidence_test_params(&runtime, &repo, "Inspect many files");
    params["evidence"] = json!({ "include": ["listed"] });

    let error = runtime
        .campaign
        .athena_consult_op(runtime.owned_campaign_ports(), params)
        .await
        .unwrap_err()
        .message;
    assert_no_model_attempts(&runtime);
    let named = (0..15)
        .filter(|index| error.contains(&format!("listed/f-{index:02}.md (")))
        .collect::<Vec<_>>();
    assert_eq!(
        named,
        (5..15).collect::<Vec<_>>(),
        "the ten largest are named: {error}"
    );
    assert!(
        error.contains("listed/f-14.md (150 bytes, ~50 tokens)"),
        "{error}"
    );
    assert!(error.contains("and 5 smaller files"), "{error}");
    assert!(error.contains("together 1200 bytes"), "{error}");
    let list = full_list(&error);
    for index in 0..15 {
        assert!(
            list.contains(&format!("listed/f-{index:02}.md | {} |", (index + 1) * 10)),
            "{list}"
        );
    }

    // The include byte limit: eleven files of 800 KB pass 8 MiB together.
    std::fs::create_dir_all(repo.join("huge")).unwrap();
    for index in 0..11 {
        std::fs::write(
            repo.join(format!("huge/h-{index:02}.md")),
            "y".repeat(800_000 + index),
        )
        .unwrap();
    }
    evidence_git(&repo, &["add", "huge"]);
    evidence_git(&repo, &["commit", "-q", "-m", "huge files"]);
    let mut params = evidence_test_params(&runtime, &repo, "Inspect huge files");
    params["evidence"] = json!({ "include": ["huge"] });
    let error = runtime
        .campaign
        .athena_consult_op(runtime.owned_campaign_ports(), params)
        .await
        .unwrap_err();
    assert_eq!(
        error.code, "evidence_include_too_large",
        "{}",
        error.message
    );
    assert!(
        error
            .message
            .contains(&format!("(limit {ATHENA_EVIDENCE_INCLUDE_LIMIT} bytes)")),
        "{}",
        error.message
    );
    let prefix = format!("huge{}h-", std::path::MAIN_SEPARATOR);
    assert_eq!(
        error.message.matches(&prefix).count(),
        10,
        "{}",
        error.message
    );
    assert!(
        !error.message.contains(&format!("{prefix}00.md (")),
        "the smallest is only counted: {}",
        error.message
    );
    assert!(
        error.message.contains("and 1 smaller files"),
        "{}",
        error.message
    );
    assert_eq!(full_list(&error.message).matches(&prefix).count(), 11);
}

/// The mentioned paths a consult recorded in its prompt envelope, as
/// (path, mode token, notes).
fn recorded_mentions(runtime: &ManagerRuntime, ack: &Value) -> Vec<(String, String, Vec<String>)> {
    let consult = runtime
        .store
        .get_consult(ack["consultId"].as_str().unwrap())
        .unwrap()
        .unwrap();
    consult_named_paths(&consult)
        .unwrap()
        .into_iter()
        .map(|named| (named.path, named.mode.token().to_string(), named.notes))
        .collect()
}

#[tokio::test]
async fn evidence_intake_scanner_records_absent_mentions_and_requires_refs_to_be_pinned() {
    let runtime = runtime();
    let repo = prepare_evidence_test_repo(&runtime, "evidence-scanner");
    // A path the prompt only mentions is not a requirement: one that names no
    // file at the pinned commit is recorded as not in the repository and the
    // consult proceeds.
    let ack = runtime
        .campaign
        .athena_consult_op(
            runtime.owned_campaign_ports(),
            evidence_test_params(&runtime, &repo, "Review docs/missing.md"),
        )
        .await
        .unwrap_or_else(|error| panic!("an absent mention refused: {}", error.message));
    assert_eq!(
        recorded_mentions(&runtime, &ack),
        vec![(
            "docs/missing.md".to_string(),
            "not_in_repository".to_string(),
            Vec::new()
        )]
    );
    let mut unresolved = evidence_test_params(&runtime, &repo, "Review the requested revision");
    unresolved["evidence"] = json!({ "ref": "missing/ref" });
    let error = runtime
        .campaign
        .athena_consult_op(runtime.owned_campaign_ports(), unresolved)
        .await
        .unwrap_err();
    assert_eq!(error.code, "evidence_ref_unresolved");
    // Only the consult with the absent mention was created; the unresolved ref was not.
    let connection = rusqlite::Connection::open(&runtime.core_ctx.sqlite_path).unwrap();
    assert_eq!(
        connection
            .query_row("SELECT COUNT(*) FROM consult", [], |row| row
                .get::<_, i64>(0))
            .unwrap(),
        1
    );
    drop(connection);

    std::fs::create_dir_all(repo.join("docs")).unwrap();
    std::fs::write(repo.join("docs/missing.md"), "included\n").unwrap();
    // Uncommitted and not included, the file still is not in the pinned tree;
    // the record tells the caller how to send it.
    let ack = runtime
        .campaign
        .athena_consult_op(
            runtime.owned_campaign_ports(),
            evidence_test_params(&runtime, &repo, "Review docs/missing.md again"),
        )
        .await
        .unwrap();
    let mentions = recorded_mentions(&runtime, &ack);
    assert_eq!(mentions.len(), 1, "{mentions:?}");
    assert_eq!(mentions[0].1, "not_in_repository");
    assert!(
        mentions[0]
            .2
            .iter()
            .any(|note| note.contains("exists in the working tree")
                && note.contains("evidence.include")),
        "{mentions:?}"
    );
    let mut included = evidence_test_params(&runtime, &repo, "Review docs/missing.md as included");
    included["evidence"] = json!({ "include": ["docs/missing.md"] });
    let ack = runtime
        .campaign
        .athena_consult_op(runtime.owned_campaign_ports(), included)
        .await
        .unwrap();
    assert!(
        recorded_mentions(&runtime, &ack).is_empty(),
        "the include satisfies the mention"
    );

    // `path:line` is the citation form rendered as a clickable target and
    // emitted by every seat for a local file. The scanner peels the suffix
    // instead of treating the whole citation as a nonexistent filename.
    for cited in [
        "Review README.md:12 please",
        "Review README.md:401-418 please",
    ] {
        runtime
            .campaign
            .athena_consult_op(
                runtime.owned_campaign_ports(),
                evidence_test_params(&runtime, &repo, cited),
            )
            .await
            .unwrap_or_else(|error| panic!("{cited} refused: {}", error.message));
    }
    // A cited path that is absent is recorded by its peeled path, not the citation.
    let ack = runtime
        .campaign
        .athena_consult_op(
            runtime.owned_campaign_ports(),
            evidence_test_params(&runtime, &repo, "Review docs/absent.md:12 please"),
        )
        .await
        .unwrap();
    assert_eq!(
        recorded_mentions(&runtime, &ack),
        vec![(
            "docs/absent.md".to_string(),
            "not_in_repository".to_string(),
            Vec::new()
        )]
    );

    // Shell brace shorthand names a set, not a path. Such tokens are not scanned
    // at all, so this fires no refusal even though nothing matches.
    runtime
        .campaign
        .athena_consult_op(
            runtime.owned_campaign_ports(),
            evidence_test_params(
                &runtime,
                &repo,
                "Review src/hooks/{emergency-drop.ts, compactor.ts} and docs/{a.md,b.md}",
            ),
        )
        .await
        .unwrap();

    evidence_git(&repo, &["checkout", "-q", "-b", "feature/scanner"]);
    std::fs::write(repo.join("README.md"), "branch\n").unwrap();
    evidence_git(&repo, &["add", "README.md"]);
    evidence_git(&repo, &["commit", "-q", "-m", "scanner branch"]);
    evidence_git(&repo, &["checkout", "-q", "main"]);
    let error = runtime
        .campaign
        .athena_consult_op(
            runtime.owned_campaign_ports(),
            evidence_test_params(&runtime, &repo, "Review branch feature/scanner"),
        )
        .await
        .unwrap_err();
    assert_eq!(error.code, "evidence_ref_not_pinned");
    assert!(
        error
            .message
            .contains("The word \"branch\" before feature/scanner marks it as a ref")
            && error.message.contains("reword the prompt"),
        "the refusal names the rule that fired and how to avoid it: {}",
        error.message
    );
    let mut pinned = evidence_test_params(&runtime, &repo, "Review branch feature/scanner");
    pinned["evidence"] = json!({ "ref": "feature/scanner" });
    runtime
        .campaign
        .athena_consult_op(runtime.owned_campaign_ports(), pinned)
        .await
        .unwrap();
}

/// Prompt shapes the evidence scanner must not mistake for required repository
/// files: a package@version spec, a path inside an installed package, the
/// repository root as an absolute path, and URLs. Each proceeds and records what
/// it named.
#[tokio::test]
async fn prompt_mentions_that_are_not_repository_files_never_refuse() {
    let runtime = runtime();
    let repo = prepare_evidence_test_repo(&runtime, "lantern-mentions");

    // A package@version token is a package spec, not a path: nothing is recorded.
    let ack = runtime
            .campaign.athena_consult_op(runtime.owned_campaign_ports(), evidence_test_params(
                &runtime,
                &repo,
                "Stream parsing uses the AI SDK OpenAI provider (@ai-sdk/openai@3.0.88) on the stock runtime.",
            ))
            .await
            .unwrap_or_else(|error| panic!("package@version refused: {}", error.message));
    assert!(
        recorded_mentions(&runtime, &ack).is_empty(),
        "{:?}",
        recorded_mentions(&runtime, &ack)
    );

    // A path inside an installed package reads like a repository path; it is
    // recorded as not in the repository and the consult detail shows it with the other
    // named-path modes. The gatherer is not pointed at it.
    let ack = runtime
            .campaign.athena_consult_op(runtime.owned_campaign_ports(), evidence_test_params(
                &runtime,
                &repo,
                "Read its compiled responses stream transform in the package's file dist/index.mjs from npm pack.",
            ))
            .await
            .unwrap_or_else(|error| panic!("a path inside a package refused: {}", error.message));
    assert_eq!(
        recorded_mentions(&runtime, &ack),
        vec![(
            "dist/index.mjs".to_string(),
            "not_in_repository".to_string(),
            Vec::new()
        )]
    );
    let consult_id = ack["consultId"].as_str().unwrap();
    let consult = runtime.store.get_consult(consult_id).unwrap().unwrap();
    let placements = named_path_placements(&consult, &[]);
    assert_eq!(named_path_gather_pointers(&placements), "");
    let detail = runtime
        .campaign
        .consult_runtime_consult_get_query_seam(
            runtime.campaign_ports(),
            json!({ "consultId": consult_id }),
        )
        .unwrap();
    let rendered = crate::athena_render::render_view(
        &json!({ "operation": "detail", "reply": detail, "nowMs": now_ms() }),
    )
    .unwrap();
    assert!(
        rendered.contains(
            "files named in the prompt:\n- dist/index.mjs: mentioned, not in the repository"
        ),
        "{rendered}"
    );

    // The repository root itself, spelled as an absolute path, used to reach git
    // as the empty path and refuse with "empty string is not a valid pathspec".
    // URLs are never paths either.
    let root = repo.canonicalize().unwrap();
    let ack = runtime
            .campaign.athena_consult_op(runtime.owned_campaign_ports(), evidence_test_params(
                &runtime,
                &repo,
                &format!(
                    "The checkout at `{root}{sep}` (also `{root}`) has the host; see `https://github.com/vercel/ai/blob/main/packages/openai/src/index.ts` and `git@github.com:vercel/ai.git`.",
                    root = root.display(),
                    sep = std::path::MAIN_SEPARATOR,
                ),
            ))
            .await
            .unwrap_or_else(|error| panic!("the repository root refused: {}", error.message));
    assert!(
        recorded_mentions(&runtime, &ack).is_empty(),
        "{:?}",
        recorded_mentions(&runtime, &ack)
    );
}

/// An `evidence.include` of an ignored file satisfies the prompt's mention of
/// it, pinned or not. bun installs a package under `packages/<app>/node_modules`
/// as a symlink into `node_modules/.bun`; the include must satisfy the mention
/// even when its resolved path differs from the spelling in the prompt.
#[tokio::test]
async fn an_included_ignored_file_satisfies_its_mention_with_and_without_ref() {
    let runtime = runtime();
    let repo = prepare_evidence_test_repo(&runtime, "lantern-include");
    std::fs::write(repo.join(".gitignore"), "node_modules/\nscratch/\n").unwrap();
    evidence_git(&repo, &["add", ".gitignore"]);
    evidence_git(&repo, &["commit", "-q", "-m", "ignore installs"]);
    // Bun's relative directory symlink exercises resolution through an ignored tree.
    #[cfg(unix)]
    let linked_cases = {
        let head = evidence_git(&repo, &["rev-parse", "HEAD"]);
        let store = repo
            .join("node_modules/.bun/@ai-sdk+openai@3.0.88+d6123d32/node_modules/@ai-sdk/openai");
        std::fs::create_dir_all(store.join("dist")).unwrap();
        std::fs::write(store.join("dist/index.mjs"), "export const provider = 1;\n").unwrap();
        std::fs::create_dir_all(repo.join("packages/opencode/node_modules/@ai-sdk")).unwrap();
        std::os::unix::fs::symlink(
                "../../../../node_modules/.bun/@ai-sdk+openai@3.0.88+d6123d32/node_modules/@ai-sdk/openai",
                repo.join("packages/opencode/node_modules/@ai-sdk/openai"),
            )
            .unwrap();
        let linked = "packages/opencode/node_modules/@ai-sdk/openai/dist/index.mjs";
        [
            json!({ "ref": head, "include": [linked] }),
            json!({ "include": [linked] }),
        ]
    };
    std::fs::create_dir_all(repo.join("scratch")).unwrap();
    std::fs::write(repo.join("scratch/notes.md"), "plain ignored file\n").unwrap();

    for evidence in [
        #[cfg(unix)]
        linked_cases[0].clone(),
        #[cfg(unix)]
        linked_cases[1].clone(),
        json!({ "include": ["scratch/notes.md"] }),
    ] {
        let mentioned = evidence["include"][0].as_str().unwrap();
        let mut params = evidence_test_params(
            &runtime,
            &repo,
            &format!("Read the compiled stream transform in `{mentioned}`."),
        );
        params["evidence"] = evidence.clone();
        let ack = runtime
            .campaign
            .athena_consult_op(runtime.owned_campaign_ports(), params)
            .await
            .unwrap_or_else(|error| panic!("{evidence} refused: {}", error.message));
        assert!(
            recorded_mentions(&runtime, &ack).is_empty(),
            "{evidence}: an included file is present, not a missing mention: {:?}",
            recorded_mentions(&runtime, &ack)
        );
        let consult = runtime
            .store
            .get_consult(ack["consultId"].as_str().unwrap())
            .unwrap()
            .unwrap();
        let records: Vec<EvidenceIncludeRecord> =
            serde_json::from_str(&consult.evidence_includes_json).unwrap();
        assert_eq!(records.len(), 1, "{evidence}: {records:?}");
        assert!(!records[0].prompt_named, "{records:?}");
    }
}

#[test]
fn tokens_that_cannot_be_repository_paths_are_not_taken_as_paths() {
    use prefrontal_test_support::test_absolute_path;

    let root = Path::new(test_absolute_path!("/work/repo"));
    for token in [
        "@ai-sdk/openai@3.0.88",
        "npm:@ai-sdk/openai@3.0.88",
        "https://github.com/vercel/ai/blob/main/packages/openai/src/index.ts",
        "git@github.com:vercel/ai.git",
        "@scope/name.js",
        test_absolute_path!("/work/repo"),
        test_absolute_path!("/work/repo/"),
        test_absolute_path!("/work/repo/."),
    ] {
        assert_eq!(evidence_prompt_path(token, root), None, "{token}");
    }
    assert_eq!(
        evidence_prompt_path("dist/index.mjs", root).as_deref(),
        Some("dist/index.mjs")
    );
    assert_eq!(
        evidence_prompt_path(test_absolute_path!("/work/repo/src/a.rs:12"), root).as_deref(),
        Some("src/a.rs")
    );
    assert_eq!(
        evidence_prompt_path("assets/icon@2x.png", root).as_deref(),
        Some("assets/icon@2x.png")
    );
}

#[test]
fn prompt_paths_lose_wrapping_backticks_before_trailing_punctuation() {
    // A period after a closing backtick must not make the scanner retain that
    // backtick; otherwise an existing file is looked up with punctuation in its name.
    let tokens = evidence_prompt_tokens(
        "Read `crates/mc-store/src/single_store_domain.rs`. Also (`src/a.rs`), and \"docs/b.md\";",
    );
    assert!(
        tokens.contains(&"crates/mc-store/src/single_store_domain.rs".to_string()),
        "{tokens:?}"
    );
    assert!(tokens.contains(&"src/a.rs".to_string()), "{tokens:?}");
    assert!(tokens.contains(&"docs/b.md".to_string()), "{tokens:?}");
    assert!(
        tokens.iter().all(|token| !token.contains('`')),
        "{tokens:?}"
    );
}

#[tokio::test]
async fn verdict_consult_still_prepares_the_llm_classify_arm() {
    let recorder = Arc::new(FakeRouteCooldownRecorder::default());
    *recorder.select_result.lock().unwrap() =
            Some(Ok(crate::runtime_tests::spec_campaign::campaign_scaffolding::runtime_behavior_tests::successful_mason_route()));
    let runtime = runtime_with_cooldown_recorder(recorder.clone());
    let consult = create_runtime_consult(&runtime, "ct-verdict-classify-regression", &[]);
    let snapshot = runtime
        .store
        .get_consult_snapshot(&consult.consult_id)
        .unwrap()
        .unwrap();

    assert!(!runtime
        .campaign
        .drive_consult_classify(runtime.owned_campaign_ports(), &snapshot)
        .await
        .unwrap());
    assert_eq!(recorder.select_calls.lock().unwrap().len(), 1);
    let connection = rusqlite::Connection::open(&runtime.core_ctx.sqlite_path).unwrap();
    assert_eq!(
        connection
            .query_row(
                "SELECT COUNT(*) FROM llm_attempt WHERE consult_id=?1 AND phase='classify'",
                [&consult.consult_id],
                |row| row.get::<_, i64>(0),
            )
            .unwrap(),
        1
    );
    assert_eq!(
        connection
            .query_row(
                "SELECT COUNT(*) FROM classify_attempt WHERE consult_id=?1",
                [&consult.consult_id],
                |row| row.get::<_, i64>(0),
            )
            .unwrap(),
        0
    );
}

#[tokio::test]
async fn refire_inherits_predecessor_plan_facts_without_a_classify_llm_leg() {
    let runtime = runtime();
    let source_id = "ct-mechanical-refire-source";
    crate::runtime_tests::spec_campaign::campaign_scaffolding::runtime_behavior_tests::create_test_campaign(&runtime, source_id, now_ms());
    let predecessor_plan = json!({
        "schema": 1,
        "route": "spec",
        "class": "SPEC",
        "evidence_mode": "hybrid",
        "execution_mode": "full-session",
        "panel_spec": {
            "size": 2,
            "iq_floor": 88.0,
            "diversity": "family",
            "class": "SPEC"
        },
        "gather": false,
        "spec": {
            "draft_path": "predecessor.md",
            "complexity_estimate": "large",
            "rigor_assessed": "r3"
        }
    });
    let connection = rusqlite::Connection::open(&runtime.core_ctx.sqlite_path).unwrap();
    connection
            .execute(
                "INSERT INTO classify_attempt
                 (consult_id,plan_json,failure_json,applied_default,attempt_id,created_at,mechanical)
                 VALUES (?1,?2,NULL,0,?3,?4,1)",
                rusqlite::params![
                    source_id,
                    predecessor_plan.to_string(),
                    format!("mechanical-{source_id}-classify"),
                    now_ms(),
                ],
            )
            .unwrap();
    connection
            .execute(
                "UPDATE campaign
                 SET spec_complexity_estimate='large',spec_rigor_assessed='r3',spec_rigor_user_ceiling='r3'
                 WHERE campaign_id=?1",
                [source_id],
            )
            .unwrap();
    drop(connection);

    let target = create_runtime_consult(&runtime, "ct-mechanical-refire-target", &[]);
    let draft_path = runtime.core_ctx.project_root.join("refire-target.md");
    let draft_bytes = valid_spec_draft().as_bytes().to_vec();
    std::fs::write(&draft_path, &draft_bytes).unwrap();
    let canonical_path = std::fs::canonicalize(&draft_path).unwrap();
    runtime
        .store
        .backfill_spec_draft_snapshot(
            &target.consult_id,
            &SpecDraftSnapshot {
                draft_path: canonical_path.to_string_lossy().into_owned(),
                draft_digest: sha256_bytes(&draft_bytes),
                draft_bytes,
            },
            now_ms(),
        )
        .unwrap();
    let connection = rusqlite::Connection::open(&runtime.core_ctx.sqlite_path).unwrap();
    connection
        .execute(
            "UPDATE consult SET prompt_json=?1 WHERE consult_id=?2",
            rusqlite::params![
                json!({
                    "prompt": format!("draft: {}", canonical_path.display()),
                    "requestedKind": "spec",
                    "refiredFrom": source_id,
                    "specRefireMode": "mint_only"
                })
                .to_string(),
                target.consult_id,
            ],
        )
        .unwrap();
    drop(connection);

    let snapshot = runtime
        .store
        .get_consult_snapshot(&target.consult_id)
        .unwrap()
        .unwrap();
    assert!(runtime
        .campaign
        .drive_consult_classify(runtime.owned_campaign_ports(), &snapshot)
        .await
        .unwrap());
    let classified = runtime
        .store
        .get_consult_snapshot(&target.consult_id)
        .unwrap()
        .unwrap();
    let inherited = classified.plan_view.as_ref().unwrap().requested_plan();
    assert_eq!(inherited["route"], predecessor_plan["route"]);
    assert_eq!(inherited["class"], predecessor_plan["class"]);
    assert_eq!(
        inherited["evidence_mode"],
        predecessor_plan["evidence_mode"]
    );
    assert_eq!(
        inherited["execution_mode"],
        predecessor_plan["execution_mode"]
    );
    for field in ["size", "iq_floor", "diversity", "class"] {
        assert_eq!(
            inherited["panel_spec"][field],
            predecessor_plan["panel_spec"][field]
        );
    }
    assert_eq!(inherited["gather"], predecessor_plan["gather"]);
    assert_eq!(inherited["spec"]["complexity_estimate"], "large");
    assert_eq!(inherited["spec"]["rigor_assessed"], "r3");
    assert_eq!(
        inherited["spec"]["draft_path"],
        canonical_path.to_string_lossy().as_ref()
    );
    let connection = rusqlite::Connection::open(&runtime.core_ctx.sqlite_path).unwrap();
    assert_eq!(
        connection
            .query_row(
                "SELECT COUNT(*) FROM llm_attempt WHERE consult_id=?1 AND phase='classify'",
                [&target.consult_id],
                |row| row.get::<_, i64>(0),
            )
            .unwrap(),
        0
    );
    // Promotion writes the mint-only fire as the new campaign's own owner
    // answer, with the firing session; the source's answer is not copied.
    // Promotion requires a finished spec source for the lineage.
    connection
        .execute(
            "UPDATE consult SET consult_kind='spec',phase='failed' WHERE consult_id=?1",
            [source_id],
        )
        .unwrap();
    connection
        .execute(
            "UPDATE campaign SET phase='failed' WHERE campaign_id=?1",
            [source_id],
        )
        .unwrap();
    drop(connection);
    assert!(runtime
        .campaign
        .drive_consult_classify(runtime.owned_campaign_ports(), &classified)
        .await
        .unwrap());
    assert!(runtime
        .store
        .get_campaign(&target.consult_id)
        .unwrap()
        .is_some());
    let own_answers = runtime
        .store
        .list_spec_decisions(&target.consult_id)
        .unwrap()
        .into_iter()
        .filter(|decision| decision.kind == prefrontal_core_store::SpecDecisionKind::OwnerAnswer)
        .collect::<Vec<_>>();
    assert_eq!(own_answers.len(), 1, "{own_answers:?}");
    assert_eq!(
        own_answers[0].verdict,
        Some(prefrontal_core_store::SpecDecisionVerdict::FoldAndMint)
    );
    assert_eq!(
        own_answers[0].trigger.as_deref(),
        Some(format!("mint_only_fire:{source_id}").as_str())
    );
    let fire: Value = serde_json::from_str(&own_answers[0].payload_text).unwrap();
    assert_eq!(fire["decision"], "fold_and_mint");
    assert_eq!(
        fire["firing_session"],
        json!(classified.consult.caller_session)
    );
}

#[test]
fn draft_invalid_reasons_produce_failure_shaped_results_with_the_detail() {
    // draft_invalid is a terminal failure: it must take the failure-result
    // arm (which drives the caller wake digest), never a verdict-shaped
    // artifact. Reverting terminal_failure_reason's prefix arm reddens
    // this by name.
    assert!(terminal_failure_reason(
        "draft_invalid: missing front matter"
    ));
    assert!(terminal_failure_reason("draft_invalid"));
    assert!(!terminal_failure_reason("some_other_reason"));

    let runtime = runtime_with_cooldown_recorder(Arc::new(FakeRouteCooldownRecorder::default()));
    let consult = create_runtime_consult(&runtime, "draft-invalid-shape", &[]);
    let snapshot = runtime
        .store
        .get_consult_snapshot(&consult.consult_id)
        .unwrap()
        .unwrap();
    let result =
        terminal_failure_result_json(&snapshot, "draft_invalid: draft front matter is missing");
    assert_eq!(result["failure"]["code"], "draft_invalid");
    let what_failed = result["failure"]["what_failed"].as_str().unwrap();
    assert!(
        what_failed.contains("draft front matter is missing"),
        "detail must survive into the wake digest: {what_failed}"
    );
    assert!(result["failure"]["how_to_refire"]
        .as_str()
        .unwrap()
        .contains("work(action=\"spec\""));
}

// If deterministic validation creates a successor, this test fails because the
// terminal snapshot contains more than one attempt.
#[tokio::test]
async fn deterministic_draft_validation_failure_after_creation_terminalizes_one_attempt() {
    let runtime = runtime();
    let consult = create_runtime_consult(&runtime, "ct-spec-mutated-shape", &[]);
    let draft_path = runtime.core_ctx.project_root.join("mutated-shape.md");
    std::fs::write(&draft_path, valid_spec_draft()).unwrap();
    let conn = rusqlite::Connection::open(&runtime.core_ctx.sqlite_path).unwrap();
    conn.execute(
        "UPDATE consult SET prompt_json=?1 WHERE consult_id=?2",
        rusqlite::params![
            json!({
                "prompt": format!("Review draft: {}", draft_path.display()),
                "requestedKind": "spec"
            })
            .to_string(),
            consult.consult_id,
        ],
    )
    .unwrap();
    drop(conn);

    let attempt = runtime
        .campaign
        .prepare_consult_attempt(
            runtime.owned_campaign_ports(),
            &consult,
            ConsultPhase::Classify,
            -1,
            "",
            1,
            "mock/classifier",
            json!({}),
            "classify".into(),
            None,
            Value::Array(Vec::new()),
            None,
            None,
        )
        .unwrap();
    runtime
        .store
        .transition_llm_attempt(
            &attempt.attempt_id,
            prefrontal_core::consult::AttemptTrigger::SendAcknowledged,
            now_ms(),
        )
        .unwrap();
    let reply = json!({
        "schema": 1,
        "route": "spec",
        "class": "SPEC",
        "evidence_mode": "shared",
        "execution_mode": "vocabulary-restricted",
        "panel_spec": { "class": "SPEC", "size": 1 },
        "gather": false,
        "spec": {
            "draft_path": draft_path.to_string_lossy(),
            "complexity_estimate": "medium",
            "rigor_assessed": "r2"
        }
    });
    runtime
        .store
        .record_classify_result(
            &attempt.attempt_id,
            Some(&reply.to_string()),
            None,
            false,
            now_ms(),
        )
        .unwrap();
    std::fs::write(&draft_path, three_phase_invalid_spec_draft()).unwrap();

    let snapshot = runtime
        .store
        .get_consult_snapshot(&consult.consult_id)
        .unwrap()
        .unwrap();
    assert!(runtime
        .campaign
        .drive_consult_classify(runtime.owned_campaign_ports(), &snapshot)
        .await
        .unwrap());

    let terminal = runtime
        .store
        .get_consult_snapshot(&consult.consult_id)
        .unwrap()
        .unwrap();
    let reason = terminal
        .consult
        .terminal_reason
        .as_deref()
        .expect("mutated draft must terminalize");
    assert!(reason.starts_with("draft_invalid:"));
    assert!(reason.contains("front matter must start with ---"));
    assert!(reason.contains("intent must be non-empty"));
    assert!(reason.contains("## constraints"));
    assert!(!reason.contains("attempts_exhausted"));
    assert_eq!(
        terminal.attempts.len(),
        1,
        "deterministic validation must not create a retry attempt"
    );
    assert!(runtime
        .store
        .get_campaign(&consult.consult_id)
        .unwrap()
        .is_none());
}

#[tokio::test]
async fn required_draft_without_glossary_promotes_and_records_nonblocking_note() {
    let runtime = runtime();
    let consult = create_runtime_consult(&runtime, "ct-spec-advisory-note", &[]);
    let draft_path = runtime.core_ctx.project_root.join("advisory-note.md");
    std::fs::write(
            &draft_path,
            "---\nintent: Ship the bounded change\n---\n\n## INTENT\n\nShip the bounded change.\n\n## constraints\n\nKeep scope bounded.\n\n## Acceptance Sketch\n\nAn observable result exists.\n\n## NON-GOALS\n\nNo unrelated work.\n\n## open questions\n\n- None.\n",
        )
        .unwrap();
    let conn = rusqlite::Connection::open(&runtime.core_ctx.sqlite_path).unwrap();
    conn.execute(
        "UPDATE consult SET prompt_json=?1 WHERE consult_id=?2",
        rusqlite::params![
            json!({
                "prompt": format!("Review draft: {}", draft_path.display()),
                "requestedKind": "spec"
            })
            .to_string(),
            consult.consult_id,
        ],
    )
    .unwrap();
    drop(conn);

    let attempt = runtime
        .campaign
        .prepare_consult_attempt(
            runtime.owned_campaign_ports(),
            &consult,
            ConsultPhase::Classify,
            -1,
            "",
            1,
            "mock/classifier",
            json!({}),
            "classify".into(),
            None,
            Value::Array(Vec::new()),
            None,
            None,
        )
        .unwrap();
    runtime
        .store
        .transition_llm_attempt(
            &attempt.attempt_id,
            prefrontal_core::consult::AttemptTrigger::SendAcknowledged,
            now_ms(),
        )
        .unwrap();
    let reply = json!({
        "schema": 1,
        "route": "spec",
        "class": "SPEC",
        "evidence_mode": "shared",
        "execution_mode": "vocabulary-restricted",
        "panel_spec": { "class": "SPEC", "size": 1 },
        "gather": false,
        "spec": {
            "draft_path": draft_path.to_string_lossy(),
            "complexity_estimate": "medium",
            "rigor_assessed": "r2"
        }
    });
    runtime
        .store
        .record_classify_result(
            &attempt.attempt_id,
            Some(&reply.to_string()),
            None,
            false,
            now_ms(),
        )
        .unwrap();

    let snapshot = runtime
        .store
        .get_consult_snapshot(&consult.consult_id)
        .unwrap()
        .unwrap();
    assert!(runtime
        .campaign
        .drive_consult_classify(runtime.owned_campaign_ports(), &snapshot)
        .await
        .unwrap());

    let campaign = runtime
        .store
        .get_campaign(&consult.consult_id)
        .unwrap()
        .expect("all required sections must promote");
    let document: SpecDocument = serde_json::from_str(&campaign.spec_document_json).unwrap();
    assert!(document.has_required_sections());
    assert_eq!(document.validation_notes.len(), 1);
    assert!(document.validation_notes[0].contains("glossary"));
    assert!(document.validation_notes[0].contains("design"));
    let promoted_snapshot = runtime
        .store
        .get_consult_snapshot(&consult.consult_id)
        .unwrap()
        .unwrap();
    let stored_plan = promoted_snapshot
        .plan_view
        .as_ref()
        .and_then(|view| view.executed_plan())
        .expect("classified plan is persisted");
    assert!(
        stored_plan["spec"]["validation_notes"].as_array().unwrap()[0]
            .as_str()
            .unwrap()
            .contains("glossary")
    );
    assert_eq!(
        runtime
            .store
            .get_consult(&consult.consult_id)
            .unwrap()
            .unwrap()
            .phase,
        ConsultPhase::Gather.into()
    );
    std::fs::remove_file(draft_path).ok();
}

#[test]
fn effective_athena_config_ignores_old_gather_step_limits() {
    let post: EffectiveAthenaConfig = serde_json::from_value(json!({})).unwrap();
    assert!(post.max_panel_size.is_none());
    assert!(post.iq_floor.is_none());
    let pre: EffectiveAthenaConfig = serde_json::from_value(json!({
        "maxPanelSize": 3,
        "iqFloor": {"audit":70,"designReview":70,"diagnose":80,"evaluate":60,"explain":50},
        "gather":{"maxSteps":40}
    }))
    .unwrap();
    assert_eq!(pre.max_panel_size, Some(3));
    assert_eq!(pre.iq_floor.as_ref().unwrap().audit, 70.0);
    assert!(serde_json::to_value(pre).unwrap().get("gather").is_none());
}

#[tokio::test]
async fn athena_consult_refuses_removed_inputs_without_minting() {
    let runtime = runtime();
    let mut valid =
        evidence_test_params(&runtime, &runtime.core_ctx.project_root, "Review creation");
    valid["unrelatedUnknownField"] = json!(true);
    for (key, value) in [
        ("roster", json!([{"model":"old/pin"}])),
        ("rosterByClass", json!({"audit":[{"model":"old/pin"}]})),
        ("selectionMode", json!("n_pick")),
        ("selectionMode", Value::Null),
        ("effectiveConfig", json!({"gather":{"maxSteps":1}})),
        ("effectiveConfig", Value::Null),
    ] {
        let mut params = valid.clone();
        params[key] = value;
        let error = runtime.athena_consult_op(params).await.expect_err(key);
        assert_eq!(error.code, "invalid_request", "{key}");
        assert!(error.message.contains(key), "{key}: {error:?}");
    }
    let connection = rusqlite::Connection::open(&runtime.core_ctx.sqlite_path).unwrap();
    let rows = connection
        .query_row("SELECT count(*) FROM consult", [], |row| {
            row.get::<_, i64>(0)
        })
        .unwrap();
    assert_eq!(rows, 0);

    let control_ack = runtime.athena_consult_op(valid).await.unwrap();
    let control_id = control_ack["consultId"].as_str().unwrap();
    let control = runtime.store.get_consult(control_id).unwrap().unwrap();
    assert_eq!(control.selection_mode, "class_policy");
    assert_eq!(control.roster_json, "[]");
    assert!(control.effective_config_json.is_some());
}

#[test]
fn core_config_snapshot_ignores_legacy_step_limits_and_validates_rigor() {
    let root = prefrontal_test_support::ScratchDir::new("athena-config-snapshot");
    let global = root.path().join("global.jsonc");
    let project = root.path().join("project.jsonc");
    std::fs::write(
        &global,
        r#"{// core-owned defaults
        "athena":{"gather":{"max_steps":41},"rigor":{"user_ceiling":"r3"},
        "max_panel_size":1,
        "iq_floor":{"audit":99},"synthesizer":{"model":"old/pin"}}
    }"#,
    )
    .unwrap();
    std::fs::write(&project, r#"{"athena":{"gather":{"maxSteps":0}}}"#).unwrap();
    let config = effective_athena_config_from_paths(&global, &project).unwrap();
    assert_eq!(
        serde_json::to_value(config).unwrap(),
        json!({
            "rigor":{"userCeiling":"r3"}
        })
    );
    std::fs::write(&project, r#"{"athena":{"rigor":{"user_ceiling":"r4"}}}"#).unwrap();
    assert!(effective_athena_config_from_paths(&global, &project)
        .unwrap_err()
        .message
        .contains("rigor.user_ceiling"));
}

#[tokio::test]
async fn class_policy_and_pre_cut_rosters_gather_estimate_and_seat_by_class() {
    for mode in ["class_policy", "roster_by_class", "roster"] {
        let (runtime, routing) = runtime_with_seated_panel(&MID_ROSTER);
        *routing.select_result.lock().unwrap() =
            Some(Ok(crate::routing_cooldown::RouteSelectResult {
                decision_surface: crate::routing_cooldown::DecisionSurface::Legacy,
                selected: crate::routing_cooldown::SelectedRoute {
                    model: Value::Null,
                    route_key: "mock/classifier".into(),
                    capacity_key: "mock".into(),
                    prompt_params: json!({}),
                },
                decision_id: "gather-route".into(),
            }));
        let repo = prepare_evidence_test_repo(&runtime, mode);
        let params = evidence_test_params(&runtime, &repo, "Explain the repository");
        let ack = runtime
            .campaign
            .athena_consult_op(runtime.owned_campaign_ports(), params)
            .await
            .unwrap();
        let id = ack["consultId"].as_str().unwrap();
        let created = runtime.store.get_consult(id).unwrap().unwrap();
        assert_eq!(created.selection_mode, "class_policy");
        assert_eq!(created.roster_json, "[]");
        let config: Value =
            serde_json::from_str(created.effective_config_json.as_deref().unwrap()).unwrap();
        assert_eq!(config, json!({"rigor":{"userCeiling":"r2"}}));
        if mode != "class_policy" {
            let connection = rusqlite::Connection::open(&runtime.core_ctx.sqlite_path).unwrap();
            let roster = if mode == "roster" {
                json!([{"model":"old/not-available"}])
            } else {
                json!({"explain":[{"model":"old/not-available"}]})
            };
            connection
                .execute(
                    "UPDATE consult SET selection_mode=?1,roster_json=?2 WHERE consult_id=?3",
                    rusqlite::params![mode, roster.to_string(), id],
                )
                .unwrap();
        }
        let plan = json!({"schema":1,"class":"EXPLAIN","evidence_mode":"shared",
            "execution_mode":"vocabulary-restricted","panel_spec":{"size":1},"gather":true});
        let mut unseated = runtime.store.get_consult_snapshot(id).unwrap().unwrap();
        unseated.plan_view = prefrontal_core::consult::ConsultPlanView::from_standalone_sources(
            ConsultRole::Standalone,
            Some(&plan.to_string()),
            Some(&plan.to_string()),
            false,
        )
        .unwrap();
        let estimate = runtime
            .campaign
            .consult_package_ceiling(runtime.campaign_ports(), &unseated)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(estimate.route_key, "mid/seat");
        assert_eq!(
            runtime
                .campaign
                .consult_package_ceiling(runtime.campaign_ports(), &unseated)
                .await
                .unwrap(),
            Some(estimate.clone()),
            "an older snapshot must see the newly persisted estimate"
        );
        assert_eq!(routing.panel_select_calls.lock().unwrap().len(), 1);
        classify_and_drive(&runtime, id, "EXPLAIN").await;
        let snapshot = runtime.store.get_consult_snapshot(id).unwrap().unwrap();
        assert_eq!(
            snapshot.consult.phase,
            ConsultPhase::Gather.into(),
            "{mode}: {:?}",
            snapshot.consult.terminal_reason
        );
        let connection = rusqlite::Connection::open(&runtime.core_ctx.sqlite_path).unwrap();
        connection.execute("UPDATE consult SET prompt_json=json_set(prompt_json,'$.packageCeilingEstimates.EXPLAIN.ceiling.tokens',1) WHERE consult_id=?1", [id]).unwrap();
        let ceiling = runtime
            .campaign
            .consult_package_ceiling(runtime.campaign_ports(), &snapshot)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(ceiling.route_key, "mid/seat");
        assert_eq!(
            ceiling.tokens, 60_000,
            "the frozen panel wins over a different stored estimate"
        );
        let gather = runtime
            .campaign
            .prepare_consult_attempt(
                runtime.owned_campaign_ports(),
                &snapshot.consult,
                ConsultPhase::Gather,
                -1,
                "",
                1,
                "mock/classifier",
                json!({}),
                "Gather evidence".into(),
                None,
                json!([]),
                None,
                None,
            )
            .unwrap();
        assert_eq!(gather.phase, ConsultPhase::Gather);
        let calls = routing.panel_select_calls.lock().unwrap();
        assert!(!calls.is_empty());
        assert!(calls
            .iter()
            .all(|input| input.panel_spec["class"] == "EXPLAIN"));
        let request = runtime
            .campaign
            .round_zero_select_input(&snapshot, &executed_plan(&snapshot).unwrap())
            .unwrap()
            .0;
        assert_eq!(request.panel_spec["class"], "EXPLAIN");
        assert_eq!(runtime.store.list_panel_rounds(id).unwrap().len(), 1);
    }
}

#[tokio::test]
async fn concurrency_full_capacity_estimate_waits_instead_of_caching_a_ceiling() {
    use crate::routing_cooldown::concurrency_full_tests as sample;
    let (runtime, routing) = runtime_with_seated_panel(&MID_ROSTER);
    // The captured all-full shortfall with only its resets (each cause's
    // reset_at_ms and its nested detail.reset_at_ms) moved an hour ahead of the
    // test's clock, so the reset is ahead whatever the calendar says.
    let now = now_ms();
    let reset = now + 3_600_000;
    let shortfall = sample::panel_reply_shortfall_resetting_at("panel-all-full", reset);
    {
        let mut result = routing.panel_select_result.lock().unwrap();
        let panel = result.as_mut().unwrap().as_mut().unwrap();
        panel.policy = Some(json!({"width":3}));
        panel.members.clear();
        panel.shortfall = Some(shortfall.clone());
    }
    let id = "ct-concurrency-estimate";
    create_runtime_consult(&runtime, id, &[]);
    let mut snapshot = runtime.store.get_consult_snapshot(id).unwrap().unwrap();
    let plan: Value = serde_json::from_str(&crate::runtime_tests::spec_campaign::campaign_scaffolding::runtime_behavior_tests::executable_panel_envelope("AUDIT", 3)).unwrap();
    snapshot.plan_view = prefrontal_core::consult::ConsultPlanView::from_standalone_sources(
        ConsultRole::Standalone,
        Some(&plan["executedPlan"].to_string()),
        Some(&plan.to_string()),
        false,
    )
    .unwrap();
    let error = runtime
        .campaign
        .consult_package_ceiling(runtime.campaign_ports(), &snapshot)
        .await
        .unwrap_err();
    assert_ne!(error.code, "evidence_include_exceeds_budget");
    let wait =
        crate::routing_wait::RoutingWait::select(&error.message, now, now + 7_200_000).unwrap();
    assert_eq!(wait.reason, "concurrency_full");
    assert_eq!(wait.retry_at, reset);
    let consult = runtime.store.get_consult(id).unwrap().unwrap();
    assert!(
        stored_package_ceiling_estimates(&consult.prompt_json)
            .unwrap()
            .get("AUDIT")
            .is_none(),
        "a busy panel's estimate is not cached"
    );
    assert_eq!(routing.panel_select_calls.lock().unwrap().len(), 1);
    assert!(routing.outcome_calls.lock().unwrap().is_empty());
}

#[tokio::test]
async fn capacity_estimate_persists_shortfall_candidate_limits_without_decision_calls() {
    let (runtime, routing) = runtime_with_seated_panel(&MID_ROSTER);
    let sample: Value = serde_json::from_str(include_str!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../test-vectors/route-select-panel-estimate-v1/shortfall.json"
    )))
    .unwrap();
    let shortfall = sample["reply"]["result"]["shortfall"].clone();
    {
        let mut result = routing.panel_select_result.lock().unwrap();
        let panel = result.as_mut().unwrap().as_mut().unwrap();
        panel.policy = Some(json!({"width":3,"size":3,"topK":2,"extras":1}));
        panel.shortfall = Some(shortfall.clone());
        panel.members[0].prompt_params["decision_id"] = json!("must-not-cancel");
    }
    let id = "ct-capacity-shortfall";
    create_runtime_consult(&runtime, id, &[]);
    let mut snapshot = runtime.store.get_consult_snapshot(id).unwrap().unwrap();
    let plan: Value = serde_json::from_str(&crate::runtime_tests::spec_campaign::campaign_scaffolding::runtime_behavior_tests::executable_panel_envelope("AUDIT", 3)).unwrap();
    snapshot.plan_view = prefrontal_core::consult::ConsultPlanView::from_standalone_sources(
        ConsultRole::Standalone,
        Some(&plan["executedPlan"].to_string()),
        Some(&plan.to_string()),
        false,
    )
    .unwrap();
    for _ in 0..2 {
        assert_eq!(
            runtime
                .campaign
                .consult_package_ceiling(runtime.campaign_ports(), &snapshot)
                .await
                .unwrap_err()
                .code,
            "evidence_include_exceeds_budget"
        );
        let consult = runtime.store.get_consult(id).unwrap().unwrap();
        let stored = stored_package_ceiling_estimates(&consult.prompt_json).unwrap();
        assert_eq!(stored["AUDIT"].panel_width, 3);
        assert_eq!(
            stored["AUDIT"].shortfall,
            Some(shortfall.clone()),
            "retain every rejected candidate's package-fit limits"
        );
    }
    assert_eq!(
        routing.panel_select_calls.lock().unwrap().len(),
        1,
        "the refusal estimate is cached too"
    );
    assert!(
        routing.outcome_calls.lock().unwrap().is_empty(),
        "estimation never cancels or reports a decision"
    );
}

#[tokio::test]
async fn intake_capacity_is_persisted_once_per_class_and_reused_after_classification() {
    let (runtime, routing) = runtime_with_seated_panel(&MID_ROSTER);
    {
        let mut result = routing.panel_select_result.lock().unwrap();
        let panel = result.as_mut().unwrap().as_mut().unwrap();
        panel.policy = Some(json!({"width":4}));
        panel.members[0].prompt_params["decision_id"] = json!("intake-probe");
    }
    let repo = prepare_evidence_test_repo(&runtime, "intake-capacity-cache");
    let mut params = evidence_test_params(&runtime, &repo, "Review the repository");
    params["evidence"] = json!({"include":["README.md"]});
    let ack = runtime
        .campaign
        .athena_consult_op(runtime.owned_campaign_ports(), params)
        .await
        .unwrap();
    let id = ack["consultId"].as_str().unwrap();
    let mut snapshot = runtime.store.get_consult_snapshot(id).unwrap().unwrap();
    let estimates = stored_package_ceiling_estimates(&snapshot.consult.prompt_json).unwrap();
    assert_eq!(estimates.len(), 5);
    for class in ["AUDIT", "DESIGN_REVIEW", "DIAGNOSE", "EVALUATE", "EXPLAIN"] {
        assert_eq!(estimates[class].class, class);
        assert_eq!(
            estimates[class].panel_width, 4,
            "retain routing's measured policy width"
        );
        for requested_size in [1, 4] {
            let mut plan: Value = serde_json::from_str(&crate::runtime_tests::spec_campaign::campaign_scaffolding::runtime_behavior_tests::executable_panel_envelope(class, requested_size)).unwrap();
            plan["executedPlan"]["gather"] = json!(true);
            snapshot.plan_view =
                prefrontal_core::consult::ConsultPlanView::from_standalone_sources(
                    ConsultRole::Standalone,
                    Some(&plan["executedPlan"].to_string()),
                    Some(&plan.to_string()),
                    false,
                )
                .unwrap();
            assert_eq!(
                runtime
                    .campaign
                    .consult_package_ceiling(runtime.campaign_ports(), &snapshot)
                    .await
                    .unwrap()
                    .unwrap()
                    .tokens,
                60_000
            );
        }
    }
    assert_eq!(
        routing.panel_select_calls.lock().unwrap().len(),
        5,
        "one intake probe per class, none after classification"
    );
    assert!(
        routing.outcome_calls.lock().unwrap().is_empty(),
        "capacity estimates never report or cancel decisions"
    );
}

#[tokio::test]
async fn four_partition_gather_selects_one_capacity_probe_and_four_real_panels() {
    let (runtime, routing) = runtime_with_seated_panel(&MID_ROSTER);
    *routing.select_result.lock().unwrap() = Some(Ok(crate::routing_cooldown::RouteSelectResult {
        decision_surface: crate::routing_cooldown::DecisionSurface::Legacy,
        selected: crate::routing_cooldown::SelectedRoute {
            model: Value::Null,
            route_key: "mock/gather".into(),
            capacity_key: "mock".into(),
            prompt_params: json!({}),
        },
        decision_id: "gather-route".into(),
    }));
    routing
        .panel_select_result
        .lock()
        .unwrap()
        .as_mut()
        .unwrap()
        .as_mut()
        .unwrap()
        .members[0]
        .prompt_params["decision_id"] = json!("capacity-seat");
    init_git_repo(&runtime.core_ctx.project_root);
    let base = evidence_git(&runtime.core_ctx.project_root, &["rev-parse", "HEAD"]);
    for index in 0..4 {
        let path = runtime
            .core_ctx
            .project_root
            .join(format!("pkg{index}/mod.rs"));
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, "x".repeat(144_000)).unwrap();
    }
    evidence_git(
        &runtime.core_ctx.project_root,
        &["add", "pkg0", "pkg1", "pkg2", "pkg3"],
    );
    evidence_git(
        &runtime.core_ctx.project_root,
        &["commit", "-qm", "four independent packages"],
    );
    let head = evidence_git(&runtime.core_ctx.project_root, &["rev-parse", "HEAD"]);
    let id = "ct-four-partition-capacity";
    create_runtime_consult(&runtime, id, &[]);
    let mut frozen = PreparedEvidenceSnapshot {
        head_sha: head.clone(),
        revision: None,
        includes: freeze_evidence_includes(
            &runtime.core_ctx.project_root,
            &[
                "pkg0/mod.rs".into(),
                "pkg1/mod.rs".into(),
                "README.md".into(),
            ],
        )
        .unwrap(),
        named_paths: Vec::new(),
        draft_evidence_paths: None,
        comparison: None,
        package_ceiling_estimates: BTreeMap::new(),
    };
    for include in &mut frozen.includes {
        include.record.prompt_named = include.record.path == "README.md";
    }
    seed_frozen_include_evidence(runtime.store.as_ref(), id, &frozen).unwrap();
    let mut include_manifest = frozen
        .includes
        .iter()
        .map(|include| json!(include.record))
        .collect::<Vec<_>>();
    include_manifest.push(
        json!({"path":"skipped.bin", "bytes":0, "sha256":"", "skipReason":"skipped (binary)"}),
    );
    let prompt = json!({
        "prompt":format!("Audit the HEAD commit {head} of this repository (base {base}) for partition feasibility."),
        "namedPaths":[{"path":"pkg2/mod.rs", "bytes":144_000, "mode":"pointer"}]
    });
    let mut envelope: Value = serde_json::from_str(&crate::runtime_tests::spec_campaign::campaign_scaffolding::runtime_behavior_tests::executable_panel_envelope("AUDIT", 1)).unwrap();
    envelope["requestedPlan"]["gather"] = json!(true);
    envelope["executedPlan"]["gather"] = json!(true);
    let conn = rusqlite::Connection::open(&runtime.core_ctx.sqlite_path).unwrap();
    conn.execute("UPDATE consult SET prompt_json=?2,evidence_head_sha=?3,classified_plan_json=?4,evidence_includes_json=?5 WHERE consult_id=?1",
        rusqlite::params![id, prompt.to_string(), head, envelope.to_string(), json!(include_manifest).to_string()]).unwrap();
    conn.execute("INSERT INTO classify_attempt (consult_id,plan_json,failure_json,applied_default,attempt_id,created_at) VALUES (?1,?2,NULL,0,?3,?4)",
        rusqlite::params![id, envelope["executedPlan"].to_string(), format!("classify-{id}"), now_ms()]).unwrap();
    let parent = runtime.store.get_consult_snapshot(id).unwrap().unwrap();
    assert_eq!(
        runtime
            .campaign
            .maybe_promote_partition_parent(runtime.campaign_ports(), &parent)
            .await
            .unwrap(),
        Some(true)
    );
    let parent = runtime.store.get_consult_snapshot(id).unwrap().unwrap();
    assert!(runtime
        .campaign
        .drive_partition_parent_plan(runtime.owned_campaign_ports(), &parent)
        .await
        .unwrap());
    let children = runtime.store.list_partition_children(id).unwrap();
    assert_eq!(children.len(), 4);
    // This test drives the children by hand. Their parent has already woken a background
    // drive for each, which would select a second panel beside the one counted below.
    let _drives: Vec<_> = children
        .iter()
        .map(|child| {
            runtime
                .campaign
                .consult
                .claim_drive(&child.consult.consult_id)
                .expect("no drive of a child has started yet")
        })
        .collect();
    assert_eq!(
        routing.panel_select_calls.lock().unwrap().len(),
        1,
        "only the parent's feasibility probe"
    );
    spawn_fake_aft_catalog_daemon(&runtime).await;
    for child in &children {
        let child_id = &child.consult.consult_id;
        let fence: Vec<String> = serde_json::from_str(&child.fence_json).unwrap();
        let mut expected = vec!["README.md"];
        for path in ["pkg0/mod.rs", "pkg1/mod.rs"] {
            if fence.iter().any(|fenced| fenced == path) {
                expected.push(path);
            }
        }
        let units = runtime.store.list_consult_evidence(child_id, None).unwrap();
        let mut copied = units
            .iter()
            .map(|row| {
                let prefrontal_core::evidence::types::EvidencePayload::Include(include) =
                    evidence_record_to_unit(row).unwrap().payload
                else {
                    panic!("expected a frozen attachment")
                };
                include.path
            })
            .collect::<Vec<_>>();
        copied.sort();
        assert_eq!(copied, expected, "frozen evidence for {fence:?}");
        let manifest: Vec<Value> =
            serde_json::from_str(&child.consult.evidence_includes_json).unwrap();
        let mut manifest_paths = manifest
            .iter()
            .map(|file| file["path"].as_str().unwrap())
            .collect::<Vec<_>>();
        manifest_paths.sort_unstable();
        expected.push("skipped.bin");
        assert_eq!(manifest_paths, expected, "manifest for {fence:?}");
        let child_prompt: Value = serde_json::from_str(&child.consult.prompt_json).unwrap();
        assert_eq!(
            child_prompt["namedPaths"].as_array().unwrap().len(),
            usize::from(fence == ["pkg2/mod.rs"])
        );
        assert_eq!(
            child.estimated_input_tokens, 36_001,
            "background must be reserved by each part"
        );
        let snapshot = runtime
            .store
            .get_consult_snapshot(child_id)
            .unwrap()
            .unwrap();
        assert!(executed_plan(&snapshot).unwrap().gather);
        assert_eq!(
            stored_package_ceiling_estimates(&snapshot.consult.prompt_json).unwrap()["AUDIT"]
                .ceiling
                .as_ref()
                .unwrap()
                .tokens,
            60_000
        );
        assert!(!runtime
            .campaign
            .drive_consult_gather(runtime.owned_campaign_ports(), &snapshot)
            .await
            .unwrap());
        let snapshot = runtime
            .store
            .get_consult_snapshot(child_id)
            .unwrap()
            .unwrap();
        assert_eq!(phase_attempts(&snapshot, ConsultPhase::Gather).len(), 1);
        assert!(runtime
            .store
            .list_panel_rounds(child_id)
            .unwrap()
            .is_empty());
    }
    assert_eq!(
        routing.panel_select_calls.lock().unwrap().len(),
        1,
        "both gather reads in every child inherit the estimate"
    );
    for child in &children {
        let child_id = &child.consult.consult_id;
        // Model completion is not under test; publish the gather's completion
        // marker and let the ordinary gather driver perform real fanout seating.
        conn.execute(
            "UPDATE consult SET gather_done_at=?2 WHERE consult_id=?1",
            rusqlite::params![child_id, now_ms()],
        )
        .unwrap();
        let snapshot = runtime
            .store
            .get_consult_snapshot(child_id)
            .unwrap()
            .unwrap();
        assert!(runtime
            .campaign
            .drive_consult_gather(runtime.owned_campaign_ports(), &snapshot)
            .await
            .unwrap());
        assert_eq!(runtime.store.list_panel_rounds(child_id).unwrap().len(), 1);
    }
    let calls = routing.panel_select_calls.lock().unwrap();
    assert_eq!(
        calls.len(),
        5,
        "one estimate plus four retained real panels, not nine estimates plus four panels: {calls:#?}"
    );
    assert_eq!(calls.iter().filter(|call| call.task_id == id).count(), 1);
    for child in &children {
        assert_eq!(
            calls
                .iter()
                .filter(|call| call.task_id == child.consult.consult_id)
                .count(),
            1
        );
    }
    assert_eq!(routing.chair_select_calls.lock().unwrap().len(), 4);
    let outcomes = routing.outcome_calls.lock().unwrap();
    assert_eq!(
        outcomes.len(),
        4,
        "only the four chair choices need cancellation before dispatch-time admission"
    );
    assert!(
        outcomes.iter().all(
            |(decision, outcome, _)| decision.starts_with("chair-selection:")
                && *outcome == RouteOutcome::Cancelled
        ),
        "neither read-only estimates nor retained real panels cancel seats"
    );
}

/// The published report may be open in somebody's editor. A late answer leaves it
/// alone, and one that was saved already is found again instead of saved twice.
#[test]
fn a_late_answer_gets_one_file_of_its_own_beside_the_report() {
    let scratch = prefrontal_test_support::ScratchDir::new("late-answer");
    let report = scratch.path().join("consult-ct_late.md");
    std::fs::write(&report, "# Failed consult\n\nMy own note.\n").unwrap();
    let mut attempt = usage_attempt(
        "late-attempt",
        None,
        json!({ "provider": "fable", "model": "weekly" }),
        None,
    );
    attempt.consult_id = "ct_late".into();
    attempt.subject_key = "slot0:fable/weekly".into();
    attempt.round = 1;
    let verdict = json!({
        "based_on": "P1",
        "verdict_status": "final",
        "claims": [],
        "residual_gaps": [],
        "narrative": "recovered"
    });

    let first = write_late_answer(scratch.path(), &attempt, &verdict).unwrap();
    assert_eq!(
        write_late_answer(scratch.path(), &attempt, &verdict).unwrap(),
        first
    );
    attempt.attempt_id = "later-attempt".into();
    let second = write_late_answer(scratch.path(), &attempt, &verdict).unwrap();
    assert_eq!(
        [&first, &second],
        [
            &scratch
                .path()
                .join("consult-ct_late-late-slot0-fable-weekly.md"),
            &scratch
                .path()
                .join("consult-ct_late-late-slot0-fable-weekly-2.md"),
        ]
    );
    assert!(std::fs::read_to_string(first)
        .unwrap()
        .contains("attempt: late-attempt"));
    assert_eq!(
        std::fs::read_to_string(report).unwrap(),
        "# Failed consult\n\nMy own note.\n"
    );
    assert_eq!(
        std::fs::read_dir(scratch.path()).unwrap().count(),
        3,
        "no staged file stays behind"
    );
}

#[test]
fn athena_get_consult_includes_token_usage_for_seeded_attempts() {
    let runtime = runtime();
    let consult = create_runtime_consult(&runtime, "consult-token-usage-view", &[]);
    let send_payload_json = json!({
        "model": { "provider": "openai", "model": "gpt-test" }
    })
    .to_string();
    let input = PrepareLlmAttemptInput {
        attempt_id: "consult-token-usage-view-a1".to_string(),
        consult_id: consult.consult_id.clone(),
        phase: ConsultPhase::Classify,
        round: -1,
        subject_key: String::new(),
        attempt_n: 1,
        input_evidence_watermark: 0,
        payload_digest: payload_digest(&send_payload_json).unwrap(),
        send_payload_json,
        registry_context_json: None,
        session_id: "consult-token-usage-view-session".to_string(),
        send_id: "consult-token-usage-view-send".to_string(),
        next_action_at: 1,
    };
    runtime.store.prepare_llm_attempt(&input, 1).unwrap();
    runtime
        .store
        .record_attempt_usage(
            &input.attempt_id,
            Some(
                &json!({
                    "input_tokens": 11,
                    "cached_input_tokens": 4,
                    "cache_write_tokens": 0,
                    "output_tokens": 9,
                    "reasoning_tokens": 2,
                })
                .to_string(),
            ),
            2,
        )
        .unwrap();

    let reply = runtime
        .campaign
        .consult
        .get_query(runtime.as_ref(), json!({ "consultId": consult.consult_id }))
        .unwrap();
    assert_eq!(reply["tokenUsage"]["total"]["calls"], json!(1));
    assert_eq!(reply["tokenUsage"]["total"]["unmeasured"], json!(0));
    assert_eq!(reply["tokenUsage"]["total"]["input"], json!(11));
    // The detail view renders per-attempt usage; keys are camelCase on the
    // wire and each row carries the single run's numbers, not a rollup.
    let attempt_row = reply["attempts"]
        .as_array()
        .and_then(|rows| {
            rows.iter()
                .find(|row| row["attemptId"] == json!("consult-token-usage-view-a1"))
        })
        .expect("seeded attempt is in the detail view");
    assert_eq!(attempt_row["usage"]["inputTokens"], json!(11));
    assert_eq!(attempt_row["usage"]["cachedInputTokens"], json!(4));
    assert_eq!(attempt_row["usage"]["outputTokens"], json!(9));
    assert_eq!(attempt_row["usage"]["reasoningTokens"], json!(2));
    assert_eq!(attempt_row["usage"]["retriesUsed"], json!(0));
}

/// A consult's delivered caller wake is pruned after the settled-row retention. The
/// athena view must then say the row is no longer retained, not that the wake was never
/// created: reporting `not_created` for a delivered wake points a reader at a delivery
/// failure that did not happen.
#[test]
fn athena_get_consult_reports_a_pruned_delivered_notify_as_no_longer_retained() {
    use prefrontal_core::effects::store::EffectStore;
    use prefrontal_core::effects::types::{IntentOutcome, RecordIntentInput};
    let runtime = runtime();
    let consult = create_runtime_consult(&runtime, "consult-notify-pruned-view", &[]);
    let view = |runtime: &Arc<ManagerRuntime>| {
        runtime
            .campaign
            .consult
            .get_query(runtime.as_ref(), json!({ "consultId": consult.consult_id }))
            .unwrap()["notify"]["status"]
            .clone()
    };
    assert_eq!(
        view(&runtime),
        json!("on completion"),
        "a running consult creates its wake at completion"
    );

    let effect_id = format!("notify-consult-{}", consult.consult_id);
    runtime
        .store
        .record_intent(
            &RecordIntentInput {
                effect_id: effect_id.clone(),
                task_id: Some(consult.consult_id.clone()),
                effect_type: "notify_parent".into(),
                target_session: Some("ses_caller".into()),
                owner_provider: "prov_caller".into(),
                intent_epoch: 0,
                transport: Some("in_process".into()),
                payload_json: "{}".into(),
                reconcile_deadline: None,
            },
            1_000,
        )
        .unwrap();
    runtime
        .store
        .settle_intent(
            &effect_id,
            0,
            &IntentOutcome::Completed {
                result_json: "{}".into(),
            },
            2_000,
        )
        .unwrap();
    assert_eq!(view(&runtime), json!("completed"));

    runtime.store.prune_settled_intents(9_000_000).unwrap();
    assert!(
        runtime.store.get_intent(&effect_id).unwrap().is_none(),
        "a delivered wake prunes after retention"
    );
    assert_eq!(
        view(&runtime),
        json!(prefrontal_core_store::NOTIFY_STATUS_NO_LONGER_RETAINED),
        "a pruned row is no longer retained, never `not_created`"
    );
}

#[test]
fn consult_output_renders_narratives_as_markdown_not_json() {
    // The output file's first consumer reads a verdict; multi-paragraph
    // narratives must not be buried inside escaped JSON strings.
    let result = json!({
        "header": {"selectionMeta": {"seatedVariants": [{"routeKey": "openai/gpt-5.6-sol"}]}},
        "narrative": "The plan is sound.\n\nOne caveat applies.",
        "recommendation": ["Ship it", "Watch the cache"],
        "sentinels": ["agreement_unmeasurable"],
        "verdicts": [{
            "member_id": "slot0:anthropic/claude-fable-5",
            "round": "0",
            "verdict_status": "final",
            "narrative": "Verdict: architecturally sound.",
            // member_verdict.verdict_json carries VerdictClaim
            // (statement, stance, confidence, evidence_refs), so claims stay structured.
            "claims": [{"id": "Q1", "statement": "The guard is correct", "stance": "support", "confidence": 0.9, "evidence_refs": ["ev-1"], "contra_evidence_refs": []}],
            "residual_gaps": ["serializer path untraced"],
        }],
        "matrix": {"cells": []},
    });
    let (rendered, diagnostics) = render_consult_markdown(&result);
    assert!(rendered.contains("## Synthesis"));
    assert!(rendered.contains("The plan is sound."));
    assert!(rendered.contains("### slot0:anthropic/claude-fable-5 (round 0, final)"));
    assert!(rendered.contains("- The guard is correct (0.90) [ev-1]"));
    assert!(rendered.contains("- Ship it"));

    // Recommendation entries that arrive as claim objects (or stringified
    // claim objects) must render as their statement text, never raw JSON.
    let with_objects = json!({
        "header": {},
        "narrative": "n",
        "recommendation": [
            {"claim_id": "slot0:openai/gpt-5.6-sol::F1", "statement": "BLOCKER: fix the retention window"},
            "{\"claim_id\":\"slot0::F2\",\"statement\":\"MAJOR: close the rescue hole\"}",
            "Plain prose entry",
        ],
        "verdicts": [],
        "matrix": {"cells": []},
    });
    let (obj_rendered, _) = render_consult_markdown(&with_objects);
    assert!(obj_rendered.contains("- BLOCKER: fix the retention window"));
    assert!(obj_rendered.contains("- MAJOR: close the rescue hole"));
    assert!(obj_rendered.contains("- Plain prose entry"));
    assert!(!obj_rendered.contains("claim_id"));
    // The mechanical appendix returns separately (the caller writes it to a
    // sibling file); the markdown body must NOT embed the JSON dump, and the
    // prose fields must not leak into the appendix.
    assert!(!rendered.contains("## Diagnostics"));
    let appendix = diagnostics.expect("shaped results carry an appendix");
    assert!(appendix.get("matrix").is_some());
    assert!(appendix.get("narrative").is_none());
    assert!(appendix.get("verdicts").is_none());

    // Shapeless results (recovery skeletons) keep the raw dump, no appendix.
    let skeleton = json!({"degraded": true, "terminal_reason": "phase_state_lost"});
    let (raw, none) = render_consult_markdown(&skeleton);
    assert!(raw.starts_with("```json"));
    assert!(none.is_none());
}

#[tokio::test]
async fn consult_gather_attempt_leaves_model_limits_to_routing_and_the_runner() {
    let runtime = runtime();
    let consult = create_runtime_consult(&runtime, "ct-gather-ceiling", &[]);
    runtime
        .store
        .transition_consult(
            &consult.consult_id,
            ConsultPhase::Classify,
            consult.phase_epoch,
            ConsultPhase::Gather,
            -1,
            2,
        )
        .unwrap();
    let consult = runtime
        .store
        .get_consult(&consult.consult_id)
        .unwrap()
        .unwrap();
    let attempt = runtime
        .campaign
        .prepare_consult_attempt(
            runtime.owned_campaign_ports(),
            &consult,
            ConsultPhase::Gather,
            -1,
            "",
            1,
            "anthropic/claude-opus-5",
            json!({}),
            "prompt".to_string(),
            None,
            Value::Array(Vec::new()),
            None,
            None,
        )
        .unwrap();
    let payload: Value = serde_json::from_str(&attempt.send_payload_json).unwrap();
    assert!(payload.get("context_limit").is_none(), "{payload}");
    assert!(
        payload["generation"].get("max_output_tokens").is_none(),
        "{payload}"
    );
}

#[tokio::test]
async fn consult_attempt_payload_carries_the_roster_variant() {
    // Variant must ride the send's model object: broca maps it to effort on the
    // codex path. Dropping it silently runs pinned members at default effort.
    let runtime = runtime();
    let consult = create_runtime_consult(&runtime, "ct-variant-threading", &[]);
    // Panel seats retain roster effort; classifiers now have a separate
    // deadline policy. Inspect the fanout input without advancing the ledger.
    let attempt = runtime
        .campaign
        .consult_attempt_input(
            runtime.campaign_ports(),
            &consult,
            ConsultPhase::Fanout,
            1,
            "member",
            1,
            "openai/gpt-5.6-sol",
            &json!({"variant": "max"}),
            "prompt".to_string(),
            None,
            None,
            Value::Array(Vec::new()),
            None,
            None,
        )
        .unwrap();
    let payload: Value = serde_json::from_str(&attempt.send_payload_json).unwrap();
    assert_eq!(payload["model"]["variant"], json!("max"));
}

// Broca refuses a send whose conversation_key is longer than 256 bytes or
// not printable ASCII. Gather subjects are free-text search requests, so a
// long non-ASCII one must still produce an admissible, subject-specific key.
#[tokio::test]
async fn consult_conversation_key_is_admissible_for_free_text_subjects() {
    let runtime = runtime();
    let consult = create_runtime_consult(&runtime, "ct-key-bounds", &[]);
    let long_subject = format!("search:semantic:{}", "Ünïcode request · ".repeat(40));
    let mut keys = Vec::new();
    for subject in [long_subject.as_str(), "search:semantic:short"] {
        let attempt = runtime
            .campaign
            .consult_attempt_input(
                runtime.campaign_ports(),
                &consult,
                ConsultPhase::Fanout,
                0,
                subject,
                1,
                "anthropic/claude-test",
                &json!({"runner": {"provider": "anthropic", "model": "test"}}),
                "prompt".into(),
                None,
                None,
                json!([]),
                None,
                None,
            )
            .unwrap();
        let body: Value = serde_json::from_str(&attempt.send_payload_json).unwrap();
        let key = body["conversation_key"].as_str().unwrap().to_string();
        assert!(key.len() <= 256, "{key}");
        assert!(
            key.bytes().all(|byte| (0x20..=0x7e).contains(&byte)),
            "{key}"
        );
        keys.push(key);
    }
    assert_ne!(keys[0], keys[1]);
}

#[tokio::test]
async fn consult_panel_send_cache_and_affinity_survive_every_round() {
    let runtime = runtime();
    let consult = create_runtime_consult(&runtime, "ct-cache-affinity", &[]);
    for kind in [ConsultKind::Verdict, ConsultKind::Spec] {
        let mut consult = consult.clone();
        consult.kind = kind;
        for phase in [ConsultPhase::Fanout, ConsultPhase::Merge] {
            for (route, native) in [
                ("anthropic/claude-test", "anthropic"),
                ("openai/gpt-test", "openai"),
                ("google/antigravity-claude-test", "google"),
                ("anthropic/claude-test", "bedrock"),
            ] {
                for role in [
                    None,
                    Some(crate::persona::role::fixture_material("spec.member")),
                ] {
                    let mut previous: Option<Value> = None;
                    for round in [0, 1] {
                        let attempt = runtime
                            .campaign
                            .consult_attempt_input(
                                runtime.campaign_ports(),
                                &consult,
                                phase,
                                round,
                                "seat-0",
                                1,
                                route,
                                &json!({"runner": {"provider": native, "model": "test"}}),
                                "prompt".into(),
                                None,
                                role.clone(),
                                json!([]),
                                None,
                                None,
                            )
                            .unwrap();
                        let body: Value = serde_json::from_str(&attempt.send_payload_json).unwrap();
                        assert_eq!(
                            body.get("keep_warm"),
                            None,
                            "{kind:?}/{phase:?}/round {round}: {body}"
                        );
                        // 0d723a5e4f1199f4 is the first 16 hex digits of
                        // `printf 'seat-0' | shasum -a 256`.
                        assert_eq!(
                            body["conversation_key"],
                            format!(
                                "consult:ct-cache-affinity:0d723a5e4f1199f4:{}",
                                phase.token()
                            )
                        );
                        assert_eq!(
                            body["cache"].get("ttl"),
                            (native == "anthropic").then_some(&json!("1h")),
                            "round {round}: {body}"
                        );
                        for field in ["tail", "mode", "role"] {
                            assert!(body["cache"].get(field).is_none(), "{body}");
                        }
                        assert!(body.get("prefer_prompt_cache").is_none());
                        if let Some(previous) = previous {
                            assert_eq!(body["cache"], previous["cache"]);
                            assert_eq!(body["conversation_key"], previous["conversation_key"]);
                        }
                        previous = Some(body);
                    }
                }
            }
        }
    }
}

/// API-key routes use Anthropic's native provider and keep their frozen TTL.
#[tokio::test]
async fn platform_key_seat_keeps_the_ttl_it_was_frozen_with() {
    let runtime = runtime();
    let consult = create_runtime_consult(&runtime, "ct-platform-ttl", &[]);
    let route = "anthropic-platform/claude-test";
    let runner = json!({"runner": {"provider": "anthropic", "model": "claude-test",
            "pool": "anthropic-platform", "auth": {"method": "apikey", "account": "work"}}});
    let mut stripped = Vec::new();
    for kind in [ConsultKind::Verdict, ConsultKind::Spec] {
        let mut consult = consult.clone();
        consult.kind = kind;
        for phase in [
            ConsultPhase::Fanout,
            ConsultPhase::Merge,
            ConsultPhase::Discuss,
        ] {
            let attempt = runtime
                .campaign
                .consult_attempt_input(
                    runtime.campaign_ports(),
                    &consult,
                    phase,
                    1,
                    "seat-0",
                    1,
                    route,
                    &runner,
                    "prompt".into(),
                    None,
                    None,
                    json!([]),
                    None,
                    None,
                )
                .unwrap();
            let mut body: Value = serde_json::from_str(&attempt.send_payload_json).unwrap();
            assert_eq!(
                body["cache"]["ttl"],
                json!("1h"),
                "{kind:?}/{phase:?} freeze: {body}"
            );
            let frozen = body.clone();
            let repaired =
                prefrontal_campaign::consult::runtime::repair_frozen_route_dependent_payload(
                    &mut body, kind, phase, "seat-0", route,
                );
            if repaired || body != frozen {
                stripped.push(format!(
                    "{kind:?}/{phase:?}: {} -> {}",
                    frozen["cache"], body["cache"]
                ));
            }
        }
    }
    assert!(
        stripped.is_empty(),
        "send-time repair rewrote fitting payloads:\n{}",
        stripped.join("\n")
    );

    let attempt = runtime
        .campaign
        .consult_attempt_input(
            runtime.campaign_ports(),
            &consult,
            ConsultPhase::Gather,
            1,
            "gather",
            1,
            route,
            &runner,
            "prompt".into(),
            None,
            None,
            json!([]),
            None,
            None,
        )
        .unwrap();
    let mut gather: Value = serde_json::from_str(&attempt.send_payload_json).unwrap();
    assert_eq!(gather["cache"]["ttl"], "5m");
    assert_eq!(gather["cache"]["role"], "primary");
    let frozen = gather.clone();
    assert!(
        !prefrontal_campaign::consult::runtime::repair_frozen_route_dependent_payload(
            &mut gather,
            consult.kind,
            ConsultPhase::Gather,
            "gather",
            route,
        )
    );
    assert_eq!(gather, frozen);
    prefrontal_campaign::consult::runtime::apply_route_dependent_payload_members(
        &mut gather,
        consult.kind,
        ConsultPhase::Gather,
        "gather",
        route,
    );
    assert_eq!(gather["cache"], frozen["cache"]);
}

#[tokio::test]
async fn short_consult_attempts_override_route_effort_and_keep_fallback_metadata() {
    let runtime = runtime();
    let consult = create_runtime_consult(&runtime, "ct-short-effort", &[]);
    for (phase, expected, lane, role) in [(ConsultPhase::Classify, "low", "athena.classify", None)]
    {
        let attempt = runtime
            .campaign
            .consult_attempt_input(
                runtime.campaign_ports(),
                &consult,
                phase,
                -1,
                "",
                1,
                "openai/gpt-6-luna",
                &json!({"variant":"xhigh"}),
                "prompt".into(),
                None,
                role,
                json!([]),
                None,
                None,
            )
            .unwrap();
        let payload: Value = serde_json::from_str(&attempt.send_payload_json).unwrap();
        assert_eq!(payload["model"]["variant"], expected);
        assert_eq!(payload[crate::short_model_calls::FROZEN_LANE_KEY], lane);
        assert_eq!(payload["cache"], json!({"mode": "none"}));
        assert!(payload.get("prefer_prompt_cache").is_none());
        assert_eq!(
            attempt.payload_digest,
            payload_digest(&attempt.send_payload_json).unwrap()
        );
    }
}

fn routed_panel_seat_fixture(
    runtime: &ManagerRuntime,
    id: &str,
    member: &PanelMember,
    submit_tool: bool,
) -> LlmAttemptRecord {
    create_runtime_consult(runtime, id, &[]);
    let conn = rusqlite::Connection::open(&runtime.core_ctx.sqlite_path).unwrap();
    conn.execute(
            "INSERT INTO panel_round (consult_id,round,panel_json,runner_up_json,admission_snapshot_ref,evidence_watermark,created_at) VALUES (?1,0,?2,'[]','panel-routing-decision',0,?3)",
            rusqlite::params![id, serde_json::to_string(&vec![Some(member)]).unwrap(), now_ms()],
        ).unwrap();
    conn.execute(
        "UPDATE consult SET consult_kind='verdict',phase='fanout',round=0 WHERE consult_id=?1",
        [id],
    )
    .unwrap();
    let mut snapshot = runtime.store.get_consult_snapshot(id).unwrap().unwrap();
    snapshot.plan_view = prefrontal_core::consult::ConsultPlanView::from_standalone_sources(
        snapshot.consult.role,
        None,
        Some(prefrontal_core::consult::CONSERVATIVE_REQUESTED_PLAN_JSON),
        false,
    )
    .unwrap();
    futures_util::FutureExt::now_or_never(runtime.campaign.prepare_member_attempt(
        Arc::new(runtime.clone()).owned_campaign_ports(),
        &snapshot,
        0,
        member,
        None,
        1,
        submit_tool,
    ))
    .expect("fixture catalog is ready")
    .unwrap()
}

#[test]
fn panel_seat_key_pool_route_uses_runner_and_auth_pin() {
    let runtime = runtime();
    let member = PanelMember {
        route_key: "anthropic-platform/claude-opus-5-5".into(),
        prompt_params: json!({"variant":"high", "runner":test_pin_runner("anthropic-platform/claude-opus-5-5")}),
        family: None,
        temperature: None,
        max_output_tokens: Some(64_000),
        context_window: None,
        seat_variant: None,
    };
    let attempt = routed_panel_seat_fixture(&runtime, "ct-panel-key-pool", &member, true);
    let payload: Value = serde_json::from_str(&attempt.send_payload_json).unwrap();
    assert_eq!(
        payload["model"],
        json!({"provider":"anthropic", "model":"claude-opus-5-5", "variant":"high"})
    );
    assert_eq!(
        payload["auth"],
        json!({"method":"apikey", "account":"paid"})
    );
    runtime
        .store
        .fail_llm_attempt_send(&attempt.attempt_id, r#"{"code":"transient"}"#, now_ms())
        .unwrap();
    let failed = runtime
        .store
        .get_llm_attempt(&attempt.attempt_id)
        .unwrap()
        .unwrap();
    let consult = runtime
        .store
        .get_consult(&attempt.consult_id)
        .unwrap()
        .unwrap();
    let retry = runtime
        .campaign
        .create_consult_successor(runtime.campaign_ports(), &consult, &failed)
        .unwrap()
        .unwrap();
    let retry_payload: Value = serde_json::from_str(&retry.send_payload_json).unwrap();
    assert_eq!(retry_payload["model"], payload["model"]);
    assert_eq!(retry_payload["auth"], payload["auth"]);
    runtime
        .store
        .fail_llm_attempt_send(&retry.attempt_id, r#"{"code":"transient"}"#, now_ms())
        .unwrap();
    let retry = runtime
        .store
        .get_llm_attempt(&retry.attempt_id)
        .unwrap()
        .unwrap();
    let subscription = json!({"runner":test_pin_runner("anthropic/claude-opus-5-5")});
    let rerouted = runtime
        .campaign
        .create_consult_successor_on_route(
            runtime.campaign_ports(),
            &consult,
            &retry,
            Some(SelectedSuccessorRoute {
                route_key: "anthropic/claude-opus-5-5",
                prompt_params: &subscription,
                capacity_key: Some("anthropic"),
                decision_id: "subscription-decision",
                decision_surface: crate::routing_cooldown::DecisionSurface::Legacy,
            }),
        )
        .unwrap()
        .unwrap();
    let rerouted: Value = serde_json::from_str(&rerouted.send_payload_json).unwrap();
    assert!(
        rerouted.get("auth").is_none(),
        "a new route must not reuse the API key: {rerouted}"
    );
}

/// A second attempt with its predecessor's send marker counted as sent, so it went out
/// without a session scope and its cost named nobody.
#[test]
fn a_repeated_attempt_starts_without_its_predecessors_sends() {
    let runtime = runtime();
    let member = PanelMember {
        route_key: "anthropic/claude-opus-5-5".into(),
        prompt_params: json!({"variant":"high", "runner":test_pin_runner("anthropic/claude-opus-5-5")}),
        family: None,
        temperature: None,
        max_output_tokens: Some(64_000),
        context_window: None,
        seat_variant: None,
    };
    let attempt = routed_panel_seat_fixture(&runtime, "ct-repeated-sends", &member, true);
    let consult = runtime
        .store
        .get_consult(&attempt.consult_id)
        .unwrap()
        .unwrap();
    let sent_and_failed = |id: &str| {
        rusqlite::Connection::open(&runtime.core_ctx.sqlite_path)
            .unwrap()
            .execute(
                "UPDATE llm_attempt SET registry_context_json=json_patch(
                     COALESCE(registry_context_json,'{}'),
                     '{\"sessionScope\":true,\"brocaSend\":{\"sendId\":\"send-before\"},
                       \"replyRepair\":{\"attemptId\":\"before\"},
                       \"routingObservedRun\":{\"runId\":\"run-before\"}}')
                 WHERE attempt_id=?1",
                [id],
            )
            .unwrap();
        runtime
            .store
            .fail_llm_attempt_send(id, r#"{"code":"transient"}"#, now_ms())
            .unwrap();
        runtime.store.get_llm_attempt(id).unwrap().unwrap()
    };
    let starts_afresh = |next: &LlmAttemptRecord| {
        let context: Value =
            serde_json::from_str(next.registry_context_json.as_deref().unwrap()).unwrap();
        for member in [
            "brocaSend",
            "replyRepair",
            "routingObservedRun",
            "sessionScope",
        ] {
            assert!(context.get(member).is_none(), "{member}: {context}");
        }
        assert!(
            runtime
                .store
                .mark_attempt_for_session_scope(&next.attempt_id, false)
                .unwrap()
                .is_some(),
            "its first send can still get a session scope"
        );
    };
    let same_route = runtime
        .campaign
        .create_consult_successor(
            runtime.campaign_ports(),
            &consult,
            &sent_and_failed(&attempt.attempt_id),
        )
        .unwrap()
        .unwrap();
    starts_afresh(&same_route);

    let params = json!({"runner":test_pin_runner("anthropic/claude-sonnet-5-6")});
    let next_model = runtime
        .campaign
        .create_consult_successor_on_route(
            runtime.campaign_ports(),
            &consult,
            &sent_and_failed(&same_route.attempt_id),
            Some(SelectedSuccessorRoute {
                route_key: "anthropic/claude-sonnet-5-6",
                prompt_params: &params,
                capacity_key: Some("anthropic"),
                decision_id: "second-decision",
                decision_surface: crate::routing_cooldown::DecisionSurface::V1,
            }),
        )
        .unwrap()
        .unwrap();
    starts_afresh(&next_model);
    let payload: Value = serde_json::from_str(&next_model.send_payload_json).unwrap();
    assert_eq!(payload["route_decision_id"], "second-decision");
}

#[tokio::test]
async fn panel_runner_up_acquires_its_own_routing_runner() {
    let recorder = Arc::new(FakeRouteCooldownRecorder::default());
    let runtime = runtime_with_cooldown_recorder(recorder.clone());
    let consult = create_runtime_consult(&runtime, "ct-panel-spare-key-pool", &[]);
    let candidate = PanelMember {
        route_key: "anthropic-platform/claude-opus-5-5".into(),
        prompt_params: json!({"variant":"high"}),
        family: None,
        temperature: None,
        max_output_tokens: Some(64_000),
        context_window: None,
        seat_variant: None,
    };
    let mut rejected = candidate.clone();
    rejected.route_key = "anthropic-platform/unavailable".into();
    recorder
        .rejected_pins
        .lock()
        .unwrap()
        .insert(rejected.route_key.clone(), "quota_exhausted".into());
    let member = runtime
        .campaign
        .first_uncooled_runner_up(&consult, 1, &[rejected, candidate], |_| true)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(member.prompt_params["runner"]["provider"], "anthropic");
    assert_eq!(
        member.prompt_params["runner"]["auth"],
        json!({"method":"apikey", "account":"paid"})
    );
    let attempt = routed_panel_seat_fixture(&runtime, "ct-promoted-panel-key-pool", &member, true);
    let payload: Value = serde_json::from_str(&attempt.send_payload_json).unwrap();
    assert_eq!(payload["model"]["provider"], "anthropic");
    assert_eq!(
        payload["auth"],
        json!({"method":"apikey", "account":"paid"})
    );
    let context: Value =
        serde_json::from_str(attempt.registry_context_json.as_deref().unwrap()).unwrap();
    assert_eq!(
        context["decisionId"],
        "pin-decision:anthropic-platform/claude-opus-5-5"
    );
    let calls = recorder.pin_select_calls.lock().unwrap();
    assert_eq!(calls.len(), 2);
    assert!(calls
        .iter()
        .all(|call| call.consumer.as_deref() == Some(prefrontal_core::module_name!(".athena"))));
    assert_eq!(calls[0].pin_fallback, None);
    assert_eq!(
        calls[0].task_id.as_deref(),
        Some("ct-panel-spare-key-pool#seat1")
    );
    assert_eq!(
        calls[0].task_ref.as_deref(),
        Some("ct-panel-spare-key-pool")
    );
}

#[tokio::test]
async fn stored_spares_pin_each_candidate_once_and_report_only_the_admitted_decision() {
    use crate::routing_cooldown::{
        PinOnlySelection, PinRejection, RouteSelectInput, RouteSelectResult,
    };
    #[derive(Default)]
    struct Admissions {
        selects: std::sync::Mutex<Vec<RouteSelectInput>>,
        reports: std::sync::Mutex<Vec<(Option<String>, String)>>,
    }
    #[derive(Clone)]
    struct Recorder {
        state: Arc<Admissions>,
        project: Option<String>,
    }
    impl RouteCooldownRecorder for Recorder {
        fn for_project(&self, project: &str) -> Option<Arc<dyn RouteCooldownRecorder>> {
            Some(Arc::new(Self {
                project: Some(project.into()),
                ..self.clone()
            }))
        }
        fn record_cooldown<'a>(
            &'a self,
            _: RouteCooldownUpdate,
        ) -> crate::peer_presence::BoxFuture<'a, Result<(), String>> {
            panic!("no cooldown write")
        }
        fn select_route<'a>(
            &'a self,
            _: RouteSelectInput,
        ) -> crate::peer_presence::BoxFuture<'a, Result<RouteSelectResult, String>> {
            panic!("spares use exact pins")
        }
        fn route_is_cooled<'a>(
            &'a self,
            _: &'a str,
            _: &'a str,
            _: i64,
        ) -> crate::peer_presence::BoxFuture<'a, Result<bool, String>> {
            panic!("a candidate must not be probed before its own admission select")
        }
        fn cancel_route_decision<'a>(
            &'a self,
            _: &'a str,
        ) -> crate::peer_presence::BoxFuture<'a, Result<(), String>> {
            panic!("a refused candidate has no admitted decision to cancel")
        }
        fn select_route_pin_only<'a>(
            &'a self,
            input: RouteSelectInput,
        ) -> crate::peer_presence::BoxFuture<'a, Result<PinOnlySelection, String>> {
            assert!(input.pin_fallback.is_none());
            let route = input.pin.as_ref().unwrap()["model"]
                .as_str()
                .unwrap()
                .to_owned();
            let index = {
                let mut calls = self.state.selects.lock().unwrap();
                calls.push(input);
                calls.len() - 1
            };
            Box::pin(async move {
                if index == 0 {
                    assert_eq!(route, "test/first");
                    return Ok(PinOnlySelection::Rejected(PinRejection {
                        cause: "cooldown".into(),
                        until_ms: Some(4_000_000_000_000),
                    }));
                }
                assert_eq!(index, 1);
                assert_eq!(route, "test/second");
                Ok(PinOnlySelection::Admitted(RouteSelectResult {
                    selected: SelectedRoute {
                        model: json!({"providerID":"test","modelID":"second"}),
                        route_key: route.clone(),
                        capacity_key: route,
                        prompt_params: json!({"runner":{"provider":"test","model":"second"},"project_id":"project-B"}),
                    },
                    decision_id: "admitted-second".into(),
                    decision_surface: crate::routing_cooldown::DecisionSurface::V1,
                }))
            })
        }
        fn set_decision_outcome<'a>(
            &'a self,
            decision: &'a str,
            outcome: RouteOutcome,
            _: Option<String>,
        ) -> crate::peer_presence::BoxFuture<'a, Result<(), String>> {
            assert_eq!(outcome, RouteOutcome::Completed);
            self.state
                .reports
                .lock()
                .unwrap()
                .push((self.project.clone(), decision.into()));
            Box::pin(async { Ok(()) })
        }
    }
    let state = Arc::new(Admissions::default());
    let runtime = runtime_with_cooldown_recorder(Arc::new(Recorder {
        state: state.clone(),
        project: None,
    }));
    let consult = create_runtime_consult(&runtime, "ct-two-spare-admissions", &[]);
    let spares: Vec<_> = ["test/first", "test/second"]
        .into_iter()
        .map(|route| PanelMember {
            route_key: route.into(),
            prompt_params: json!({}),
            family: None,
            temperature: None,
            max_output_tokens: Some(32_000),
            context_window: Some(128_000),
            seat_variant: None,
        })
        .collect();
    let admitted = runtime
        .campaign
        .first_uncooled_runner_up(&consult, 1, &spares, |_| true)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(admitted.route_key, "test/second");
    assert_eq!(state.selects.lock().unwrap().len(), 2);
    assert!(state.reports.lock().unwrap().is_empty());
    let attempt = routed_panel_seat_fixture(&runtime, "ct-admitted-spare-report", &admitted, true);
    let context: Value =
        serde_json::from_str(attempt.registry_context_json.as_deref().unwrap()).unwrap();
    assert_eq!(context["decisionId"], "admitted-second");
    assert_eq!(context["decisionSurface"], "v1");
    assert_eq!(context["project_id"], "project-B");
    let now = now_ms();
    rusqlite::Connection::open(&runtime.core_ctx.sqlite_path)
        .unwrap()
        .execute(
            "UPDATE llm_attempt SET state='replied', settled_at=?2 WHERE attempt_id=?1",
            rusqlite::params![attempt.attempt_id, now],
        )
        .unwrap();
    assert_eq!(
        runtime
            .campaign
            .report_consult_route_outcomes(runtime.campaign_ports(), now)
            .await,
        1
    );
    assert_eq!(
        *state.reports.lock().unwrap(),
        vec![(Some("project-B".into()), "admitted-second".into())]
    );
}

#[tokio::test]
async fn admission_reports_consult_journals_holder_before_send_and_retains_it_after_receipt() {
    for (runner_chose, declared) in [(false, true), (true, false), (true, true)] {
        let recorder = Arc::new(FakeRouteCooldownRecorder::default());
        let rt = runtime_with_cooldown_recorder(recorder.clone());
        let member = PanelMember {
            route_key: "pool-provider/model".into(),
            prompt_params: json!({"replacementDecisionID":"pool-decision","decisionSurface":"v1",
                    "runner":{"provider":"pool-vendor","model":"model","auth":{"method":"apikey","account":"work"}}}),
            family: None,
            temperature: None,
            max_output_tokens: Some(32_000),
            context_window: Some(128_000),
            seat_variant: None,
        };
        let attempt = routed_panel_seat_fixture(&rt, "ct-admission-holder", &member, true);
        let store = rt.store.clone();
        let session = attempt.session_id.clone();
        let broca =
            crate::runtime_tests::runner::llm_runner_consumer_ephemeral_route::ScriptedBroca::new(
                Arc::new({
                    let store = store.clone();
                    move |_, request: Value| {
                        let store = store.clone();
                        let session = session.clone();
                        Box::pin(async move {
                            match request["method"].as_str().unwrap() {
                                "session.baseline" => Ok(json!({"state":"not_yet"})),
                                "session.send" => {
                                    let pending = store
                                        .pending_attempt_broca_request(
                                            &session,
                                            request["params"]["send_id"].as_str().unwrap(),
                                        )
                                        .unwrap()
                                        .unwrap();
                                    let saved: crate::llm_runner_consumer::AdmissionSend =
                                        serde_json::from_str(&pending).unwrap();
                                    assert_eq!(*saved.recorded.request, request["params"]);
                                    assert_eq!(
                                        saved.reports_admissions(),
                                        runner_chose && declared
                                    );
                                    Ok(json!({"state":"active","run_id":"run-holder"}))
                                }
                                other => panic!("unexpected runner call {other}"),
                            }
                        })
                    }
                }),
            );
        let mut description = json!({"capabilities":["routed_accounts"], "routed_accounts":if runner_chose {vec!["apikey"]} else {vec![]}});
        if declared {
            description["capabilities"]
                .as_array_mut()
                .unwrap()
                .push(json!("admission_reports"));
        }
        *broca.description.lock().unwrap() = description;
        let consumer = broca.consumer_with_store(store);
        let response = consumer
            .send_frozen(
                &rt.core_ctx.project_root,
                &attempt.session_id,
                &attempt.send_payload_json,
            )
            .await
            .unwrap();
        rt.campaign
            .record_consult_send_receipt(
                rt.campaign_ports(),
                &rt.core_ctx.project_root,
                &consumer,
                &attempt,
                &response,
            )
            .await
            .unwrap();
        *broca.description.lock().unwrap() =
            json!({"capabilities": if declared {vec![]} else {vec!["admission_reports"]}});
        rt.work.set_llm_runner_consumer_for_test(broca.consumer());
        let stored = rt
            .store
            .get_llm_attempt(&attempt.attempt_id)
            .unwrap()
            .unwrap();
        assert!(
            rt.store
                .pending_attempt_broca_request(&attempt.session_id, &attempt.send_id)
                .unwrap()
                .is_none(),
            "resolved receipts keep the holder without a replay body"
        );
        let context: Value =
            serde_json::from_str(stored.registry_context_json.as_deref().unwrap()).unwrap();
        assert_eq!(
            context["brocaSend"]["admissionHolder"],
            json!({"reportsAdmissions": runner_chose && declared})
        );
        assert_eq!(
            rt.campaign
                .consult_reports_admissions(rt.campaign_ports(), &stored),
            runner_chose && declared
        );
        let signal = rt.campaign.capture_consult_cooldown_sources(rt.campaign_ports(), &stored,
                Some(&json!({"class":"transient", "status":429, "provider_code":"rate_limited", "retry_after_secs":18})), 1_000).await;
        assert_eq!(signal.is_none(), runner_chose && declared);
        assert_eq!(
            recorder.calls.lock().unwrap().len(),
            usize::from(!(runner_chose && declared))
        );
    }
}

#[tokio::test]
async fn scoped_frozen_account_route_keeps_first_wire_body_after_restart_and_advertisement_change()
{
    let runtime = runtime();
    let member = PanelMember {
        route_key: "pool-provider/model".into(),
        prompt_params: json!({"replacementDecisionID":"pool-decision","decisionSurface":"v1",
                "runner":{"provider":"pool-vendor","model":"model","pool":"pool-provider","auth":{"method":"apikey","account":"work"}}}),
        family: None,
        temperature: None,
        max_output_tokens: Some(32_000),
        context_window: Some(128_000),
        seat_variant: None,
    };
    // Broca requires per-call tool presets from a fetch plan on scoped sends.
    // Use the text-reply seat because this test sends without a plan.
    let attempt = routed_panel_seat_fixture(&runtime, "ct-frozen-account-route", &member, false);
    let frozen = runtime
        .store
        .get_llm_attempt_payload(&attempt.attempt_id)
        .unwrap()
        .unwrap();
    let advertised =
        json!({"capabilities":["routed_accounts","account_route"],"routed_accounts":["apikey"]});
    let seen = Arc::new(Mutex::new(Vec::<Value>::new()));
    let store = runtime.store.clone();
    let attempt_session = attempt.session_id.clone();
    let endpoint =
        crate::runtime_tests::runner::llm_runner_consumer_ephemeral_route::ScriptedBroca::new(
            Arc::new({
                let seen = seen.clone();
                let store = store.clone();
                let attempt_session = attempt_session.clone();
                move |session, request: Value| {
                    let seen = seen.clone();
                    let store = store.clone();
                    let attempt_session = attempt_session.clone();
                    Box::pin(async move {
                        match request["method"].as_str().unwrap() {
                            "session.baseline" => Ok(json!({"state":"not_yet"})),
                            "session.send" => {
                                let sent = request["params"].clone();
                                assert!(session.ends_with(&attempt_session));
                                let pending = store
                                    .pending_attempt_broca_request(
                                        &attempt_session,
                                        sent["send_id"].as_str().unwrap(),
                                    )
                                    .unwrap()
                                    .expect("wire body is durable before dispatch");
                                let pending: Value = serde_json::from_str(&pending).unwrap();
                                assert_eq!(pending["request"], sent);
                                seen.lock().unwrap().push(sent);
                                Ok(json!({"state":"active","run_id":"run"}))
                            }
                            other => panic!("unexpected runner call {other}"),
                        }
                    })
                }
            }),
        );
    *endpoint.description.lock().unwrap() = advertised;
    let selector = crate::outbound_scope::core_scope_selector(
        &"a".repeat(32),
        1,
        &subc_protocol::scope::ScopeAttributes::default(),
        crate::llm_runner_consumer::MODULE_ID,
    )
    .unwrap();
    let first = endpoint.consumer_with_store(store.clone());
    first
        .send_frozen_in(
            &runtime.core_ctx.project_root,
            &attempt.session_id,
            &frozen,
            Some(&selector),
        )
        .await
        .unwrap();
    drop(first);
    *endpoint.description.lock().unwrap() = json!({"capabilities":[]});
    let restarted = endpoint.consumer_with_store(store);
    restarted
        .send_frozen_in(
            &runtime.core_ctx.project_root,
            &attempt.session_id,
            &frozen,
            Some(&selector),
        )
        .await
        .unwrap();
    let seen = seen.lock().unwrap();
    assert_eq!(seen.len(), 2);
    assert_eq!(seen[0], seen[1]);
    assert_eq!(
        seen[0]["account_route"],
        json!({"provider":"pool-provider","model":"model"})
    );
    assert_eq!(seen[0]["model"]["provider"], "pool-vendor");
    assert_eq!(seen[0]["auth"], json!({"method":"apikey"}));
    assert_eq!(seen[0]["route_decision_id"], "pool-decision");
}

#[tokio::test]
async fn panel_seat_sends_use_provider_defaults_and_omit_model_limits() {
    let runtime = runtime();
    let member = PanelMember {
        route_key: "kimi-code-plan-global/k3-256k".into(),
        prompt_params: json!({"temperature":0.2}),
        family: None,
        temperature: Some(0.5),
        max_output_tokens: Some(64_000),
        context_window: Some(262_144),
        seat_variant: None,
    };
    let mut attempt =
        routed_panel_seat_fixture(&runtime, "ct-panel-default-temperature", &member, true);
    let mut payload: Value = serde_json::from_str(&attempt.send_payload_json).unwrap();
    assert!(
        payload["generation"].get("temperature").is_none(),
        "{payload}"
    );
    assert!(
        payload["generation"].get("max_output_tokens").is_none(),
        "{payload}"
    );
    let generation = consult_generation_config(&member.prompt_params);
    assert!(generation.get("temperature").is_none());
    assert!(generation.get("max_output_tokens").is_none());
    for cap in [None, Some(64_000)] {
        payload["generation"] = json!({"temperature":0.5});
        if let Some(cap) = cap {
            payload["generation"]["max_output_tokens"] = json!(cap);
        }
        attempt.send_payload_json = payload.to_string();
        let sent = runtime
            .campaign
            .consult_send_payload_for_dispatch(&attempt)
            .unwrap();
        let sent: Value = serde_json::from_str(&sent).unwrap();
        assert!(
            sent["generation"].get("temperature").is_none(),
            "legacy frozen send: {sent}"
        );
        assert!(
            sent["generation"].get("max_output_tokens").is_none(),
            "legacy frozen send: {sent}"
        );
    }
}

/// Exercise the fanout driver's stored-session continuation, not just the
/// builder for a new session. Round 2 is EVALUATE's forced-final round.
fn continued_seat_send(round_to_check: i64, inherited_key: Option<&str>) {
    let runtime = runtime();
    let id = "ct_continued_seat_affinity";
    create_runtime_consult(&runtime, id, &[]);
    let member = PanelMember {
        seat_variant: None,
        route_key: "anthropic/claude-test".into(),
        prompt_params: json!({}),
        family: None,
        temperature: None,
        context_window: None,
        max_output_tokens: None,
    };
    let conn = rusqlite::Connection::open(&runtime.core_ctx.sqlite_path).unwrap();
    let mut first: Option<LlmAttemptRecord> = None;
    let mut first_key = Value::Null;
    for round in 0..=round_to_check {
        conn.execute(
                "INSERT INTO panel_round (consult_id,round,panel_json,runner_up_json,admission_snapshot_ref,evidence_watermark,created_at) VALUES (?1,?2,?3,'[]','test-admission',0,?4)",
                rusqlite::params![id, round, serde_json::to_string(&vec![Some(member.clone())]).unwrap(), now_ms()],
            ).unwrap();
        conn.execute(
            "UPDATE consult SET consult_kind='verdict',phase='fanout',round=?2 WHERE consult_id=?1",
            rusqlite::params![id, round],
        )
        .unwrap();
        let mut snapshot = runtime.store.get_consult_snapshot(id).unwrap().unwrap();
        snapshot.plan_view = prefrontal_core::consult::ConsultPlanView::from_standalone_sources(
            snapshot.consult.role,
            None,
            Some(prefrontal_core::consult::CONSERVATIVE_REQUESTED_PLAN_JSON),
            false,
        )
        .unwrap();
        let attempt =
            futures_util::FutureExt::now_or_never(runtime.campaign.prepare_member_attempt(
                runtime.owned_campaign_ports(),
                &snapshot,
                0,
                &member,
                None,
                1,
                true,
            ))
            .expect("fixture catalog is ready")
            .unwrap();
        let mut payload: Value = serde_json::from_str(&attempt.send_payload_json).unwrap();
        assert!(
            payload.get("keep_warm").is_none(),
            "round {round}: {payload}"
        );
        if round == 0 {
            assert!(payload["conversation_key"]
                .as_str()
                .is_some_and(|key| key.starts_with("consult:")));
            if let Some(key) = inherited_key {
                // A session opened by an earlier key policy must keep its
                // persisted identity even if today's fresh builder differs.
                payload["conversation_key"] = json!(key);
                conn.execute(
                    "UPDATE llm_attempt_body SET send_payload_json=?2 WHERE attempt_id=?1",
                    rusqlite::params![attempt.attempt_id, payload.to_string()],
                )
                .unwrap();
            }
            first_key = payload["conversation_key"].clone();
            first = Some(attempt.clone());
        } else {
            assert_eq!(attempt.session_id, first.as_ref().unwrap().session_id);
            assert_ne!(attempt.send_id, first.as_ref().unwrap().send_id);
            assert!(payload.get("system").is_none() && payload.get("tools").is_none());
            if round == round_to_check || inherited_key.is_some() {
                assert_eq!(
                    payload["conversation_key"], first_key,
                    "round {round} must use its session's first key"
                );
            }
        }
        if round == 2 {
            assert!(
                payload["prompt"]
                    .as_str()
                    .unwrap()
                    .contains("forced-final round"),
                "{payload}"
            );
        }
        conn.execute(
            "UPDATE llm_attempt SET state='replied',sent_at=?2,settled_at=?2 WHERE attempt_id=?1",
            rusqlite::params![attempt.attempt_id, now_ms()],
        )
        .unwrap();
        if round == 1 && inherited_key.is_some() {
            // Recovery must find the original key even when the previous
            // round's stored send omitted it before this code was deployed.
            payload.as_object_mut().unwrap().remove("conversation_key");
            conn.execute(
                "UPDATE llm_attempt_body SET send_payload_json=?2 WHERE attempt_id=?1",
                rusqlite::params![attempt.attempt_id, payload.to_string()],
            )
            .unwrap();
        }
    }
}

#[test]
fn consult_round_two_send_keeps_the_first_session_conversation_key() {
    continued_seat_send(1, None);
}

#[test]
fn consult_forced_final_send_keeps_the_first_session_conversation_key() {
    continued_seat_send(2, None);
}

#[tokio::test]
async fn consult_send_purposes_never_ask_seats_to_be_warmed() {
    let runtime = runtime();
    let consult = create_runtime_consult(&runtime, "ct-keep-warm-purpose", &[]);
    for (kind, phase, subject, expected_purpose) in [
        (
            ConsultKind::Verdict,
            ConsultPhase::Classify,
            "",
            "athena.classify",
        ),
        (
            ConsultKind::Verdict,
            ConsultPhase::Gather,
            "",
            "sidekick.gather",
        ),
        (
            ConsultKind::Verdict,
            ConsultPhase::Synthesize,
            "",
            "athena.synthesizer",
        ),
        (
            ConsultKind::Verdict,
            ConsultPhase::Fanout,
            "seat-0",
            "athena.panel_member",
        ),
        (
            ConsultKind::Verdict,
            ConsultPhase::Merge,
            "search",
            "sidekick.gather",
        ),
        (
            ConsultKind::Spec,
            ConsultPhase::Fanout,
            "seat-0",
            "spec.reviewer",
        ),
        (ConsultKind::Spec, ConsultPhase::Discuss, "", "spec.discuss"),
        (ConsultKind::Spec, ConsultPhase::Merge, "", "spec.merge"),
        (
            ConsultKind::Spec,
            ConsultPhase::Fanout,
            SPEC_RULING_APPLICATION_SUBJECT,
            "spec.merge",
        ),
        (
            ConsultKind::Spec,
            ConsultPhase::Fanout,
            crate::spec::SPEC_EVIDENCE_REGATHER_SUBJECT,
            "sidekick.gather",
        ),
        (
            ConsultKind::Spec,
            ConsultPhase::Fanout,
            SPEC_MINT_ONLY_AGGREGATOR_SUBJECT,
            "reviewer",
        ),
        (ConsultKind::Spec, ConsultPhase::Done, "", ""),
    ] {
        assert_eq!(consult_send_purpose(kind, phase, subject), expected_purpose);
        let mut consult = consult.clone();
        consult.kind = kind;
        for round in [0, 1, 2] {
            let attempt = runtime
                .campaign
                .consult_attempt_input(
                    runtime.campaign_ports(),
                    &consult,
                    phase,
                    round,
                    subject,
                    1,
                    "anthropic/claude-test",
                    &json!({}),
                    "prompt".into(),
                    None,
                    None,
                    json!([]),
                    None,
                    None,
                )
                .unwrap();
            let body: Value = serde_json::from_str(&attempt.send_payload_json).unwrap();
            assert!(
                body.get("keep_warm").is_none(),
                "{kind:?}/{phase:?}/{subject}/round {round}: {body}"
            );
        }
    }
}

#[test]
fn consult_continuation_inherits_the_persisted_key_instead_of_rederiving_it() {
    continued_seat_send(2, Some("previous-key-policy"));
}

#[test]
fn observe_wire_enum_sets_are_closed_and_lowercase() {
    let phases = [
        "classify",
        "gather",
        "fanout",
        "merge",
        "synthesize",
        "done",
        "failed",
    ];
    assert!(phases
        .iter()
        .all(|phase| ConsultPhase::parse(phase).is_some()));
    assert!(ConsultPhase::parse("paused").is_none());
    let attempt_states = [
        "prepared",
        "sent",
        "canceling",
        "replied",
        "failed",
        "superseded",
        "dead",
    ];
    assert!(attempt_states
        .iter()
        .all(|state| LlmAttemptState::parse(state).is_some()));
    assert!(LlmAttemptState::parse("ok").is_none());
    for class in ["AUDIT", "DESIGN_REVIEW", "EVALUATE", "DIAGNOSE", "EXPLAIN"] {
        let plan = json!({ "executedPlan": { "class": class } }).to_string();
        assert!(matches!(
            consult_class(Some(&plan), None).as_str(),
            "audit" | "design_review" | "evaluate" | "diagnose" | "explain"
        ));
    }
    assert_eq!(
        consult_class(Some(r#"{"executedPlan":{"class":"future"}}"#), None),
        "evaluate"
    );
    assert_eq!(
        consult_class(None, Some(r#"{"class":"DIAGNOSE"}"#)),
        "diagnose"
    );
}

#[tokio::test]
async fn recovery_terminalizes_merge_with_missing_plan() {
    let runtime = runtime();
    let consult = create_runtime_consult(&runtime, "ct_merge_plan_lost", &[]);
    let panel = PanelRoundInput {
        consult_id: consult.consult_id.clone(),
        round: 0,
        panel_json: json!([{"routeKey": "mock/member", "promptParams": {}}]).to_string(),
        runner_up_json: "[]".to_owned(),
        admission_snapshot_ref: "test".to_owned(),
        shortfall_json: None,
        selection_meta_json: None,
    };
    runtime
        .store
        .enter_fanout(
            ConsultPhase::Classify,
            consult.phase_epoch,
            &panel,
            now_ms(),
        )
        .unwrap();
    runtime
        .store
        .enter_merge(
            ConsultPhase::Fanout,
            consult.phase_epoch + 1,
            &MergeRoundInput {
                consult_id: consult.consult_id.clone(),
                round: 0,
                resolved_requests_json: "[]".to_owned(),
                budget_json: "{}".to_owned(),
                requests: vec![],
            },
            now_ms(),
        )
        .unwrap();
    rusqlite::Connection::open(runtime.core_ctx.project_root.join("store.db"))
        .unwrap()
        .execute(
            "DELETE FROM merge_round WHERE consult_id=?1 AND round=0",
            rusqlite::params![consult.consult_id],
        )
        .unwrap();

    runtime
        .campaign
        .run_consult_recovery(runtime.owned_campaign_ports())
        .await;

    let repaired = runtime
        .store
        .get_consult("ct_merge_plan_lost")
        .unwrap()
        .unwrap();
    assert_eq!(repaired.phase, LifecyclePhase::Failed);
    assert_eq!(
        repaired.terminal_reason.as_deref(),
        Some("phase_state_lost")
    );
}

#[tokio::test]
async fn recovery_forces_final_synthesis_when_merge_has_no_survivors() {
    let runtime = runtime();
    runtime
        .store
        .register_inbox_test_heads_for_parents()
        .unwrap();
    let consult = create_runtime_consult(&runtime, "ct_merge_no_survivors", &[]);
    let panel_zero = PanelRoundInput {
        consult_id: consult.consult_id.clone(),
        round: 0,
        panel_json: json!([{"routeKey": "mock/member", "promptParams": {}}]).to_string(),
        runner_up_json: "[]".to_owned(),
        admission_snapshot_ref: "test-0".to_owned(),
        shortfall_json: None,
        selection_meta_json: None,
    };
    runtime
        .store
        .enter_fanout(
            ConsultPhase::Classify,
            consult.phase_epoch,
            &panel_zero,
            now_ms(),
        )
        .unwrap();
    let prior = PrepareLlmAttemptInput {
        attempt_id: "attempt-prior-survivor".to_owned(),
        consult_id: consult.consult_id.clone(),
        phase: ConsultPhase::Fanout,
        round: 0,
        subject_key: "slot0:mock/member".to_owned(),
        attempt_n: 1,
        input_evidence_watermark: 0,
        payload_digest: payload_digest("{}").unwrap(),
        send_payload_json: "{}".to_owned(),
        registry_context_json: None,
        session_id: "session-prior-survivor".to_owned(),
        send_id: "send-prior-survivor".to_owned(),
        next_action_at: now_ms(),
    };
    runtime.store.prepare_llm_attempt(&prior, now_ms()).unwrap();
    runtime
        .store
        .transition_llm_attempt(
            &prior.attempt_id,
            prefrontal_core::consult::AttemptTrigger::SendAcknowledged,
            now_ms(),
        )
        .unwrap();
    runtime
        .store
        .record_member_verdict(
            &prior.attempt_id,
            &prior.subject_key,
            &json!({"dead_member": false, "verdict_status": "final"}).to_string(),
            "{}",
            now_ms(),
        )
        .unwrap();
    runtime
        .store
        .enter_merge(
            ConsultPhase::Fanout,
            consult.phase_epoch + 1,
            &MergeRoundInput {
                consult_id: consult.consult_id.clone(),
                round: 0,
                resolved_requests_json: "[]".to_owned(),
                budget_json: "{}".to_owned(),
                requests: vec![],
            },
            now_ms(),
        )
        .unwrap();
    let panel_one = PanelRoundInput {
        consult_id: consult.consult_id.clone(),
        round: 1,
        panel_json: json!([{"routeKey": "mock/dead", "promptParams": {}}]).to_string(),
        runner_up_json: "[]".to_owned(),
        admission_snapshot_ref: "test-1".to_owned(),
        shortfall_json: None,
        selection_meta_json: None,
    };
    runtime
        .store
        .enter_fanout(
            ConsultPhase::Merge,
            consult.phase_epoch + 2,
            &panel_one,
            now_ms(),
        )
        .unwrap();
    runtime
        .store
        .enter_merge(
            ConsultPhase::Fanout,
            consult.phase_epoch + 3,
            &MergeRoundInput {
                consult_id: consult.consult_id.clone(),
                round: 1,
                resolved_requests_json: "[]".to_owned(),
                budget_json: "{}".to_owned(),
                requests: vec![],
            },
            now_ms(),
        )
        .unwrap();

    runtime
        .campaign
        .run_consult_recovery(runtime.owned_campaign_ports())
        .await;

    let repaired = runtime
        .store
        .get_consult("ct_merge_no_survivors")
        .unwrap()
        .unwrap();
    assert_eq!(repaired.phase, LifecyclePhase::Done);
    assert_eq!(repaired.terminal_reason.as_deref(), Some("completed"));
    let snapshot = runtime
        .store
        .get_consult_snapshot("ct_merge_no_survivors")
        .unwrap()
        .unwrap();
    let synthesis = snapshot.synthesis_result.unwrap();
    assert!(synthesis.mechanical);
    assert!(synthesis.result_json.contains("no_surviving_panel_members"));
    assert!(crate::inbox::family_a::legacy_notice_payload_for_tests(
        &runtime.store,
        "notify-consult-ct_merge_no_survivors"
    )
    .is_some());
}

fn fanout_with_surviving_member(runtime: &ManagerRuntime, id: &str) -> ConsultRecord {
    let consult = create_runtime_consult(runtime, id, &[]);
    let member = json!({"routeKey": "mock/member", "promptParams": {}});
    let panel = PanelRoundInput {
        consult_id: consult.consult_id.clone(),
        round: 0,
        panel_json: json!([member.clone()]).to_string(),
        runner_up_json: "[]".to_owned(),
        admission_snapshot_ref: "test".to_owned(),
        shortfall_json: None,
        selection_meta_json: None,
    };
    runtime
        .store
        .enter_fanout(
            ConsultPhase::Classify,
            consult.phase_epoch,
            &panel,
            now_ms(),
        )
        .unwrap();
    let attempt = PrepareLlmAttemptInput {
        attempt_id: format!("attempt-{id}"),
        consult_id: consult.consult_id.clone(),
        phase: ConsultPhase::Fanout,
        round: 0,
        subject_key: "slot0:mock/member".to_owned(),
        attempt_n: 1,
        input_evidence_watermark: 0,
        payload_digest: payload_digest("{}").unwrap(),
        send_payload_json: "{}".to_owned(),
        registry_context_json: Some(json!({"member": member}).to_string()),
        session_id: format!("session-{id}"),
        send_id: format!("send-{id}"),
        next_action_at: now_ms(),
    };
    runtime
        .store
        .prepare_llm_attempt(&attempt, now_ms())
        .unwrap();
    runtime
        .store
        .transition_llm_attempt(
            &attempt.attempt_id,
            prefrontal_core::consult::AttemptTrigger::SendAcknowledged,
            now_ms(),
        )
        .unwrap();
    runtime
        .store
        .record_member_verdict(
            &attempt.attempt_id,
            &attempt.subject_key,
            &json!({"dead_member": false, "verdict_status": "final"}).to_string(),
            "{}",
            now_ms(),
        )
        .unwrap();
    runtime.store.get_consult(id).unwrap().unwrap()
}

#[tokio::test]
async fn recovery_drives_committed_merge_work_before_considering_forced_final() {
    let runtime = runtime();
    let consult = fanout_with_surviving_member(&runtime, "ct_merge_committed_work");
    let request = ResolvedRequest {
        key: "git-status".to_owned(),
        kind: ResolvedRequestKind::Git {
            fact: "status".to_owned(),
            git_ref: "HEAD".to_owned(),
            path: None,
            hunks: None,
        },
        contributions: vec![],
    };
    runtime
        .store
        .enter_merge(
            ConsultPhase::Fanout,
            consult.phase_epoch,
            &MergeRoundInput {
                consult_id: consult.consult_id.clone(),
                round: 0,
                resolved_requests_json: serde_json::to_string(&vec![request]).unwrap(),
                budget_json: "{}".to_owned(),
                requests: vec![RequestExecutionInput {
                    request_key: "git-status".to_owned(),
                    kind: RequestKind::Deterministic,
                }],
            },
            now_ms(),
        )
        .unwrap();

    runtime
        .campaign
        .run_consult_recovery(runtime.owned_campaign_ports())
        .await;

    let repaired = runtime
        .store
        .get_consult("ct_merge_committed_work")
        .unwrap()
        .unwrap();
    assert_eq!(repaired.phase, LifecyclePhase::Fanout);
    assert_eq!(repaired.round, 1);
    assert!(runtime
        .store
        .get_consult_snapshot("ct_merge_committed_work")
        .unwrap()
        .unwrap()
        .synthesis_result
        .is_none());
}

#[tokio::test]
async fn verdict_merge_drives_only_the_next_pending_request_then_enters_fanout() {
    let runtime = runtime();
    let id = "ct_merge_lean_drive";
    let consult = fanout_with_surviving_member(&runtime, id);
    let input_order = ["d-later", "c-failed", "b-active", "a-executed"];
    let resolved: Vec<_> = input_order
        .iter()
        .map(|&key| ResolvedRequest {
            key: key.into(),
            kind: if key == "b-active" {
                ResolvedRequestKind::Search {
                    lane: "semantic".into(),
                    query: "active request".into(),
                    path_filter: None,
                    offset: 0,
                }
            } else {
                ResolvedRequestKind::Git {
                    fact: "status".into(),
                    git_ref: "HEAD".into(),
                    path: None,
                    hunks: None,
                }
            },
            contributions: vec![],
        })
        .collect();
    assert!(matches!(
        runtime
            .store
            .enter_merge(
                ConsultPhase::Fanout,
                consult.phase_epoch,
                &MergeRoundInput {
                    consult_id: id.into(),
                    round: 0,
                    resolved_requests_json: serde_json::to_string(&resolved).unwrap(),
                    budget_json:
                        json!({"evidence_supply_exhausted": true, "retained": "x".repeat(300_000)})
                            .to_string(),
                    requests: input_order
                        .into_iter()
                        .map(|key| RequestExecutionInput {
                            request_key: key.into(),
                            kind: if key == "b-active" {
                                RequestKind::Interpretive
                            } else {
                                RequestKind::Deterministic
                            },
                        })
                        .collect(),
                },
                now_ms(),
            )
            .unwrap(),
        ConsultCasOutcome::Applied { .. }
    ));
    runtime
        .store
        .settle_deterministic_request(id, 0, "a-executed", &[], now_ms())
        .unwrap();
    runtime
        .store
        .fail_request_execution(id, 0, "c-failed", "{}", now_ms())
        .unwrap();
    let active = PrepareLlmAttemptInput {
        attempt_id: "attempt-lean-merge-active".into(),
        consult_id: id.into(),
        phase: ConsultPhase::Merge,
        round: 0,
        subject_key: "b-active".into(),
        attempt_n: 1,
        input_evidence_watermark: 0,
        payload_digest: payload_digest("{}").unwrap(),
        send_payload_json: "{}".into(),
        registry_context_json: None,
        session_id: "session-lean-merge-active".into(),
        send_id: "send-lean-merge-active".into(),
        next_action_at: now_ms(),
    };
    runtime
        .store
        .prepare_llm_attempt(&active, now_ms())
        .unwrap();
    runtime
        .store
        .transition_llm_attempt(
            &active.attempt_id,
            prefrontal_core::consult::AttemptTrigger::SendAcknowledged,
            now_ms(),
        )
        .unwrap();

    let snapshot = || runtime.store.get_consult_snapshot(id).unwrap().unwrap();
    let states = || {
        runtime
            .store
            .list_request_executions(id, 0)
            .unwrap()
            .into_iter()
            .map(|row| row.state)
            .collect::<Vec<_>>()
    };
    for _ in 0..2 {
        let before = snapshot();
        let writers = runtime.store.writer_access_call_count();
        assert!(!runtime
            .campaign
            .drive_consult_merge(runtime.owned_campaign_ports(), &before)
            .await
            .unwrap());
        assert_eq!(
            runtime.store.writer_access_call_count(),
            writers,
            "active-request discovery must not enter the writer"
        );
        assert_eq!(
            states(),
            [
                RequestState::Executed,
                RequestState::Pending,
                RequestState::Failed,
                RequestState::Pending
            ]
        );
        let after = snapshot();
        assert_eq!(after.attempts.len(), before.attempts.len());
        assert!(after
            .attempts
            .iter()
            .any(|attempt| attempt.attempt_id == active.attempt_id
                && attempt.state == LlmAttemptState::Sent));
    }
    assert!(matches!(
        runtime
            .store
            .promote_evidence(&active.attempt_id, "b-active", now_ms())
            .unwrap(),
        PromotionOutcome::Published(_)
    ));
    assert!(runtime
        .campaign
        .drive_consult_merge(runtime.owned_campaign_ports(), &snapshot())
        .await
        .unwrap());
    assert_ne!(states()[3], RequestState::Pending);
    assert_eq!(snapshot().consult.phase, LifecyclePhase::Merge);
    assert!(runtime
        .campaign
        .drive_consult_merge(runtime.owned_campaign_ports(), &snapshot())
        .await
        .unwrap());
    let after = snapshot();
    assert_eq!(
        (after.consult.phase, after.consult.round),
        (LifecyclePhase::Fanout, 1)
    );
}

#[tokio::test]
async fn verdict_merge_with_empty_exhausted_plan_enters_synthesize() {
    let runtime = runtime();
    let id = "ct_merge_drained_exhausted";
    enter_empty_merge_round_zero(&runtime, id);
    rusqlite::Connection::open(&runtime.core_ctx.sqlite_path)
        .unwrap()
        .execute(
            "UPDATE merge_round SET budget_json=?1 WHERE consult_id=?2 AND round=0",
            [r#"{"evidence_supply_exhausted":true}"#, id],
        )
        .unwrap();
    let snapshot = runtime.store.get_consult_snapshot(id).unwrap().unwrap();
    assert!(runtime
        .campaign
        .drive_consult_merge(runtime.owned_campaign_ports(), &snapshot)
        .await
        .unwrap());
    let consult = runtime.store.get_consult(id).unwrap().unwrap();
    assert_eq!(consult.phase, LifecyclePhase::Synthesize);
}

/// Moves a consult into MERGE round 0 with an empty committed plan, the shape the
/// recovery pass inspects for a lost merge plan.
fn enter_empty_merge_round_zero(runtime: &ManagerRuntime, id: &str) {
    let consult = create_runtime_consult(runtime, id, &[]);
    let panel = PanelRoundInput {
        consult_id: consult.consult_id.clone(),
        round: 0,
        panel_json: json!([{"routeKey": "mock/member", "promptParams": {}}]).to_string(),
        runner_up_json: "[]".to_owned(),
        admission_snapshot_ref: "test".to_owned(),
        shortfall_json: None,
        selection_meta_json: None,
    };
    runtime
        .store
        .enter_fanout(
            ConsultPhase::Classify,
            consult.phase_epoch,
            &panel,
            now_ms(),
        )
        .unwrap();
    runtime
        .store
        .enter_merge(
            ConsultPhase::Fanout,
            consult.phase_epoch + 1,
            &MergeRoundInput {
                consult_id: consult.consult_id.clone(),
                round: 0,
                resolved_requests_json: "[]".to_owned(),
                budget_json: "{}".to_owned(),
                requests: vec![],
            },
            now_ms(),
        )
        .unwrap();
}

// A merge plan that exists but cannot be read is not a lost plan. Recovery used to
// fold the read error into "no plan" and fail the consult as phase_state_lost.
#[tokio::test]
async fn recovery_keeps_merge_live_when_its_plan_read_fails() {
    let runtime = runtime();
    let id = "ct_merge_plan_unreadable";
    enter_empty_merge_round_zero(&runtime, id);
    // Keep the plan row but make the table lookup itself fail. The merge-plan
    // existence check no longer reads payload fields or watermarks.
    rusqlite::Connection::open(runtime.core_ctx.project_root.join("store.db"))
        .unwrap()
        .execute(
            "ALTER TABLE merge_round RENAME TO unreadable_merge_round",
            [],
        )
        .unwrap();
    assert!(
        runtime.store.has_merge_plan(id, 0).is_err(),
        "the injected fault must make the plan read fail"
    );
    take_unknown_consult_reads_for_test();

    runtime
        .campaign
        .run_consult_recovery(runtime.owned_campaign_ports())
        .await;

    let consult = runtime.store.get_consult(id).unwrap().unwrap();
    assert_eq!(
        consult.phase,
        LifecyclePhase::Merge,
        "{:?}",
        consult.terminal_reason
    );
    assert_eq!(consult.terminal_reason, None);
    assert!(
        take_unknown_consult_reads_for_test().contains(&("merge plan".to_owned(), id.to_owned())),
        "the failed plan read must be reported"
    );
}

// A failed pending-request check is not an empty round. Recovery used to treat the read
// error as "no pending request work" and force final synthesis over live work.
#[tokio::test]
async fn recovery_does_not_force_final_synthesis_when_request_executions_are_unreadable() {
    let runtime = runtime();
    let id = "ct_merge_requests_unreadable";
    let consult = create_runtime_consult(&runtime, id, &[]);
    let panel_zero = PanelRoundInput {
        consult_id: consult.consult_id.clone(),
        round: 0,
        panel_json: json!([{"routeKey": "mock/member", "promptParams": {}}]).to_string(),
        runner_up_json: "[]".to_owned(),
        admission_snapshot_ref: "test-0".to_owned(),
        shortfall_json: None,
        selection_meta_json: None,
    };
    runtime
        .store
        .enter_fanout(
            ConsultPhase::Classify,
            consult.phase_epoch,
            &panel_zero,
            now_ms(),
        )
        .unwrap();
    // A banked round-0 verdict lets force_final_synthesis apply, so the only thing
    // standing between this consult and a forced final is the pending request below.
    let prior = PrepareLlmAttemptInput {
        attempt_id: "attempt-unreadable-requests-prior".to_owned(),
        consult_id: consult.consult_id.clone(),
        phase: ConsultPhase::Fanout,
        round: 0,
        subject_key: "slot0:mock/member".to_owned(),
        attempt_n: 1,
        input_evidence_watermark: 0,
        payload_digest: payload_digest("{}").unwrap(),
        send_payload_json: "{}".to_owned(),
        registry_context_json: None,
        session_id: "session-unreadable-requests-prior".to_owned(),
        send_id: "send-unreadable-requests-prior".to_owned(),
        next_action_at: now_ms(),
    };
    runtime.store.prepare_llm_attempt(&prior, now_ms()).unwrap();
    runtime
        .store
        .transition_llm_attempt(
            &prior.attempt_id,
            prefrontal_core::consult::AttemptTrigger::SendAcknowledged,
            now_ms(),
        )
        .unwrap();
    runtime
        .store
        .record_member_verdict(
            &prior.attempt_id,
            &prior.subject_key,
            &json!({"dead_member": false, "verdict_status": "final"}).to_string(),
            "{}",
            now_ms(),
        )
        .unwrap();
    runtime
        .store
        .enter_merge(
            ConsultPhase::Fanout,
            consult.phase_epoch + 1,
            &MergeRoundInput {
                consult_id: consult.consult_id.clone(),
                round: 0,
                resolved_requests_json: "[]".to_owned(),
                budget_json: "{}".to_owned(),
                requests: vec![],
            },
            now_ms(),
        )
        .unwrap();
    let panel_one = PanelRoundInput {
        consult_id: consult.consult_id.clone(),
        round: 1,
        panel_json: json!([{"routeKey": "mock/dead", "promptParams": {}}]).to_string(),
        runner_up_json: "[]".to_owned(),
        admission_snapshot_ref: "test-1".to_owned(),
        shortfall_json: None,
        selection_meta_json: None,
    };
    runtime
        .store
        .enter_fanout(
            ConsultPhase::Merge,
            consult.phase_epoch + 2,
            &panel_one,
            now_ms(),
        )
        .unwrap();
    let request = ResolvedRequest {
        key: "git-status".to_owned(),
        kind: ResolvedRequestKind::Git {
            fact: "status".to_owned(),
            git_ref: "HEAD".to_owned(),
            path: None,
            hunks: None,
        },
        contributions: vec![],
    };
    runtime
        .store
        .enter_merge(
            ConsultPhase::Fanout,
            consult.phase_epoch + 3,
            &MergeRoundInput {
                consult_id: consult.consult_id.clone(),
                round: 1,
                resolved_requests_json: serde_json::to_string(&vec![request]).unwrap(),
                budget_json: "{}".to_owned(),
                requests: vec![RequestExecutionInput {
                    request_key: "git-status".to_owned(),
                    kind: RequestKind::Deterministic,
                }],
            },
            now_ms(),
        )
        .unwrap();
    // Keep the pending row but make the existence query fail.
    rusqlite::Connection::open(runtime.core_ctx.project_root.join("store.db"))
        .unwrap()
        .execute(
            "ALTER TABLE request_execution RENAME TO unreadable_request_execution",
            [],
        )
        .unwrap();
    assert!(
        runtime.store.has_pending_merge_request(id, 1).is_err(),
        "the injected fault must make the pending-request read fail"
    );
    take_unknown_consult_reads_for_test();

    runtime
        .campaign
        .run_consult_recovery(runtime.owned_campaign_ports())
        .await;

    let consult = runtime.store.get_consult(id).unwrap().unwrap();
    assert_eq!(
        consult.phase,
        LifecyclePhase::Merge,
        "{:?}",
        consult.terminal_reason
    );
    assert!(runtime
        .store
        .get_consult_snapshot(id)
        .unwrap()
        .unwrap()
        .synthesis_result
        .is_none());
    assert!(
        take_unknown_consult_reads_for_test()
            .contains(&("request executions".to_owned(), id.to_owned())),
        "the failed pending-request read must be reported"
    );
}

// A late-verdict candidate whose consult cannot be read stays unclaimed so a later
// pass retries it. Recovery used to claim it first and then finish it as
// write_failed, after which it is never listed again.
#[tokio::test]
async fn late_verdict_recovery_retries_when_the_consult_read_fails() {
    let runtime = runtime();
    let id = "ct_late_verdict_unreadable";
    let consult = create_runtime_consult(&runtime, id, &[]);
    let panel = PanelRoundInput {
        consult_id: consult.consult_id.clone(),
        round: 0,
        panel_json: json!([{"routeKey": "mock/member", "promptParams": {}}]).to_string(),
        runner_up_json: "[]".to_owned(),
        admission_snapshot_ref: "test".to_owned(),
        shortfall_json: None,
        selection_meta_json: None,
    };
    runtime
        .store
        .enter_fanout(
            ConsultPhase::Classify,
            consult.phase_epoch,
            &panel,
            now_ms(),
        )
        .unwrap();
    let attempt = PrepareLlmAttemptInput {
        attempt_id: "attempt-late-verdict-unreadable".to_owned(),
        consult_id: consult.consult_id.clone(),
        phase: ConsultPhase::Fanout,
        round: 0,
        subject_key: "slot0:mock/member".to_owned(),
        attempt_n: 1,
        input_evidence_watermark: 0,
        payload_digest: payload_digest("{}").unwrap(),
        send_payload_json: "{}".to_owned(),
        registry_context_json: None,
        session_id: "session-late-verdict-unreadable".to_owned(),
        send_id: "send-late-verdict-unreadable".to_owned(),
        next_action_at: now_ms(),
    };
    runtime
        .store
        .prepare_llm_attempt(&attempt, now_ms())
        .unwrap();
    let connection =
        rusqlite::Connection::open(runtime.core_ctx.project_root.join("store.db")).unwrap();
    // Shape a late-verdict candidate: a dead seat whose outcome was unknown on a
    // recently terminal consult.
    connection
            .execute(
                "UPDATE llm_attempt SET state='dead', error_json='{\"code\":\"member_outcome_unknown\"}' WHERE attempt_id=?1",
                rusqlite::params![attempt.attempt_id],
            )
            .unwrap();
    connection
            .execute(
                "UPDATE consult SET phase='failed', terminal_reason='canceled', updated_at=?2 WHERE consult_id=?1",
                rusqlite::params![id, now_ms()],
            )
            .unwrap();
    // A non-integer flag makes every full read of the consult row fail while the
    // candidate listing, which never decodes that column, still finds it.
    connection
        .execute_batch("PRAGMA ignore_check_constraints = ON")
        .unwrap();
    connection
        .execute(
            "UPDATE consult SET gatherer_failed='unreadable' WHERE consult_id=?1",
            rusqlite::params![id],
        )
        .unwrap();
    assert!(
        runtime.store.get_consult(id).is_err(),
        "the injected fault must make the consult read fail"
    );
    assert_eq!(
        runtime
            .store
            .list_late_verdict_recovery_candidates(now_ms(), 4)
            .unwrap()
            .len(),
        1
    );
    runtime.work.set_llm_runner_consumer_for_test(Arc::new(
        crate::runtime_tests::runner::llm_runner_consumer::plan_consumer_for_test(false),
    ));
    let late_status = || -> Option<String> {
        connection
            .query_row(
                "SELECT late_recovery_status FROM llm_attempt WHERE attempt_id=?1",
                rusqlite::params![attempt.attempt_id],
                |row| row.get(0),
            )
            .unwrap()
    };
    take_unknown_consult_reads_for_test();

    runtime
        .campaign
        .recover_late_verdicts(runtime.campaign_ports(), now_ms())
        .await;

    assert_eq!(
        late_status(),
        None,
        "an unreadable consult must leave the candidate unclaimed"
    );
    assert!(
        take_unknown_consult_reads_for_test().contains(&("consult row".to_owned(), id.to_owned())),
        "the failed consult read must be reported"
    );

    // The next pass still lists the same candidate, so it is retried rather than lost.
    let candidates = runtime
        .store
        .list_late_verdict_recovery_candidates(now_ms(), 4)
        .unwrap();
    assert_eq!(
        candidates
            .iter()
            .map(|candidate| candidate.attempt_id.as_str())
            .collect::<Vec<_>>(),
        vec![attempt.attempt_id.as_str()]
    );
}

/// Shapes a late-verdict candidate: a panel member that died with an unknown outcome
/// on a consult that ended moments ago. Returns the candidate's attempt id.
fn late_verdict_candidate(runtime: &ManagerRuntime, id: &str) -> String {
    let consult = create_runtime_consult(runtime, id, &[]);
    let panel = PanelRoundInput {
        consult_id: consult.consult_id.clone(),
        round: 0,
        panel_json: json!([{"routeKey": "mock/member", "promptParams": {}}]).to_string(),
        runner_up_json: "[]".to_owned(),
        admission_snapshot_ref: "test".to_owned(),
        shortfall_json: None,
        selection_meta_json: None,
    };
    runtime
        .store
        .enter_fanout(
            ConsultPhase::Classify,
            consult.phase_epoch,
            &panel,
            now_ms(),
        )
        .unwrap();
    let attempt_id = format!("attempt-{id}");
    runtime
        .store
        .prepare_llm_attempt(
            &PrepareLlmAttemptInput {
                attempt_id: attempt_id.clone(),
                consult_id: consult.consult_id.clone(),
                phase: ConsultPhase::Fanout,
                round: 0,
                subject_key: "slot0:mock/member".to_owned(),
                attempt_n: 1,
                input_evidence_watermark: 0,
                payload_digest: payload_digest("{}").unwrap(),
                send_payload_json: "{}".to_owned(),
                registry_context_json: None,
                session_id: format!("session-{id}"),
                send_id: format!("send-{id}"),
                next_action_at: now_ms(),
            },
            now_ms(),
        )
        .unwrap();
    let connection =
        rusqlite::Connection::open(runtime.core_ctx.project_root.join("store.db")).unwrap();
    connection
            .execute(
                "UPDATE llm_attempt SET state='dead', error_json='{\"code\":\"member_outcome_unknown\"}' WHERE attempt_id=?1",
                rusqlite::params![attempt_id],
            )
            .unwrap();
    connection
            .execute(
                "UPDATE consult SET phase='failed', terminal_reason='canceled', updated_at=?2 WHERE consult_id=?1",
                rusqlite::params![id, now_ms()],
            )
            .unwrap();
    attempt_id
}

fn late_recovery_state(runtime: &ManagerRuntime, attempt_id: &str) -> (Option<String>, i64) {
    rusqlite::Connection::open(runtime.core_ctx.project_root.join("store.db"))
            .unwrap()
            .query_row(
                "SELECT late_recovery_status, late_recovery_retries FROM llm_attempt WHERE attempt_id=?1",
                rusqlite::params![attempt_id],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .unwrap()
}

/// Runs late-verdict recovery until the candidate has been released for retry
/// `LATE_VERDICT_RETRY_CAP` times, checking after each release that it stays
/// unfinished and is not probed again before its retry time. Returns the time of the
/// last pass.
async fn run_late_verdict_retries(runtime: &ManagerRuntime, attempt_id: &str) -> i64 {
    let mut now = now_ms();
    for retries in 1..LATE_VERDICT_RETRY_CAP {
        runtime
            .campaign
            .recover_late_verdicts(runtime.campaign_ports(), now)
            .await;
        assert_eq!(
            late_recovery_state(runtime, attempt_id),
            (None, retries),
            "release {retries} must leave the candidate unfinished"
        );
        // Just before its retry time the candidate is not probed again.
        let retry_at = now + LATE_VERDICT_RETRY_STEP_MS * retries;
        runtime
            .campaign
            .recover_late_verdicts(runtime.campaign_ports(), retry_at - 1)
            .await;
        assert_eq!(late_recovery_state(runtime, attempt_id), (None, retries));
        now = retry_at;
    }
    runtime
        .campaign
        .recover_late_verdicts(runtime.campaign_ports(), now)
        .await;
    now
}

// A Broca session read that fails says nothing about the member's answer, so the
// candidate is retried on later passes instead of being finished as no_verdict.
// A read that keeps failing stops after the retry cap with its own outcome.
#[tokio::test]
async fn late_verdict_recovery_retries_an_unreadable_result_up_to_the_cap() {
    let runtime = runtime();
    let id = "ct_late_verdict_result_unreadable";
    let attempt_id = late_verdict_candidate(&runtime, id);
    // `messages` must be a list, so every session read fails to decode.
    runtime.work.set_llm_runner_consumer_for_test(Arc::new(
            crate::runtime_tests::runner::llm_runner_consumer::transcript_claim_consumer_for_test(Arc::new(|_| {
                json!({"history_version":1,"incarnation":"late-verdict-record","messages": "unreadable", "lineage_state": {"state": "completed"}})
            })),
        ));
    take_unknown_consult_reads_for_test();

    let last = run_late_verdict_retries(&runtime, &attempt_id).await;

    assert_eq!(
        late_recovery_state(&runtime, &attempt_id),
        (
            Some("verdict_unreadable".to_owned()),
            LATE_VERDICT_RETRY_CAP
        )
    );
    assert_eq!(
        take_unknown_consult_reads_for_test()
            .iter()
            .filter(|read| **read == ("late verdict result".to_owned(), id.to_owned()))
            .count(),
        LATE_VERDICT_RETRY_CAP as usize,
        "every failed result read must be reported"
    );
    assert!(runtime
        .store
        .list_late_verdict_recovery_candidates(last + 3_600_000, 4)
        .unwrap()
        .is_empty());
}

// A run Broca still reports as running has not produced its verdict yet, so the
// candidate is looked at again on later passes. A run that never finishes stops
// after the retry cap as verdict_never_finished.
#[tokio::test]
async fn late_verdict_recovery_waits_for_a_run_that_is_still_running() {
    let runtime = runtime();
    let id = "ct_late_verdict_run_active";
    let attempt_id = late_verdict_candidate(&runtime, id);
    runtime.work.set_llm_runner_consumer_for_test(Arc::new(
            crate::runtime_tests::runner::llm_runner_consumer::transcript_claim_consumer_for_test(Arc::new(|_| {
                json!({"history_version":1,"incarnation":"late-verdict-record","messages": [], "lineage_state": {"state": "active", "last_run_id": "run-active"}})
            })),
        ));

    run_late_verdict_retries(&runtime, &attempt_id).await;

    assert_eq!(
        late_recovery_state(&runtime, &attempt_id),
        (
            Some("verdict_never_finished".to_owned()),
            LATE_VERDICT_RETRY_CAP
        )
    );
}

// Back off so an unavailable runner does not block newer candidates, but keep
// its retry budget intact until a runner can actually read the result.
#[tokio::test]
async fn late_verdict_recovery_defers_an_unplaceable_runner_without_spending_retries() {
    let runtime = runtime();
    let id = "ct_late_verdict_runner_unplaceable";
    let attempt_id = late_verdict_candidate(&runtime, id);
    runtime
        .work
        .llm_runner_substrate_overrides
        .lock()
        .unwrap()
        .insert(
            prefrontal_core::manager::substrate::WorkerSubstrate::Broca
                .as_db_str()
                .into(),
            (0, Err("scripted runner unavailable".into())),
        );

    let first = now_ms();
    for probe in 0..=LATE_VERDICT_RETRY_CAP {
        let now = first + probe * LATE_VERDICT_RETRY_STEP_MS + 1_000;
        runtime
            .campaign
            .recover_late_verdicts(runtime.campaign_ports(), now)
            .await;
        assert_eq!(late_recovery_state(&runtime, &attempt_id), (None, 0));
        assert!(runtime
            .store
            .list_late_verdict_recovery_candidates(now, 4)
            .unwrap()
            .is_empty());
    }
    assert_eq!(
        runtime
            .store
            .list_late_verdict_recovery_candidates(first + 23 * 3_600_000, 4)
            .unwrap()
            .len(),
        1
    );
    assert!(runtime
        .store
        .list_late_verdict_recovery_candidates(first + 24 * 3_600_000 + 1, 4)
        .unwrap()
        .is_empty());
}

// A run that ended without completing is an observed outcome, so it still finishes
// as no_verdict on the first pass.
#[tokio::test]
async fn late_verdict_recovery_finishes_a_run_that_ended_without_completing() {
    let runtime = runtime();
    let id = "ct_late_verdict_run_errored";
    let attempt_id = late_verdict_candidate(&runtime, id);
    runtime.work.set_llm_runner_consumer_for_test(Arc::new(
            crate::runtime_tests::runner::llm_runner_consumer::transcript_claim_consumer_for_test(Arc::new(|_| {
                json!({"history_version":1,"incarnation":"late-verdict-record","messages": [], "lineage_state": {"state": "error", "last_run_id": "run-errored"}})
            })),
        ));

    runtime
        .campaign
        .recover_late_verdicts(runtime.campaign_ports(), now_ms())
        .await;

    assert_eq!(
        late_recovery_state(&runtime, &attempt_id),
        (Some("no_verdict".to_owned()), 0)
    );
}

// Stopping a pass during the runner read leaves its claim behind. A later
// pass must be able to reclaim the attempt once that claim expires.
#[tokio::test]
async fn late_verdict_probe_stopped_mid_read_is_probed_again() {
    struct SilentBroca;
    impl crate::llm_runner_consumer::RawCallTransport for SilentBroca {
        fn call<'a>(
            &'a self,
            _: subc_protocol::RouteTarget,
            _: subc_protocol::BindIdentity,
            body: Vec<u8>,
            _: subc_client_rs::CallOptions,
        ) -> std::pin::Pin<
            Box<
                dyn std::future::Future<Output = Result<Vec<u8>, subc_client_rs::CallError>>
                    + Send
                    + 'a,
            >,
        > {
            Box::pin(async move {
                let request: serde_json::Value = serde_json::from_slice(&body).unwrap();
                if request["method"] == "role.describe" {
                    return Ok(
                        prefrontal_base::test_support::runner::NO_DISPLAY_FACTS_DESCRIBE.to_vec(),
                    );
                }
                std::future::pending().await
            })
        }
    }
    let runtime = runtime();
    let id = "ct_late_verdict_stopped_mid_read";
    let attempt_id = late_verdict_candidate(&runtime, id);
    runtime.work.set_llm_runner_consumer_for_test(Arc::new(
        prefrontal_base::test_support::runner::consumer_with_raw_call_transport(Arc::new(
            SilentBroca,
        )),
    ));
    let now = now_ms();
    // Stop the pass while its Broca read is outstanding.
    let stopped = tokio::time::timeout(
        std::time::Duration::from_millis(500),
        runtime
            .campaign
            .recover_late_verdicts(runtime.campaign_ports(), now),
    )
    .await;
    assert!(
        stopped.is_err(),
        "the read never answers, so the pass stops mid-read"
    );
    assert_eq!(
        late_recovery_state(&runtime, &attempt_id),
        (Some("probing".to_owned()), 0),
        "the stopped pass left its claim"
    );

    // After the restart Broca answers: the member's run ended without a verdict.
    runtime.work.set_llm_runner_consumer_for_test(Arc::new(
            crate::runtime_tests::runner::llm_runner_consumer::transcript_claim_consumer_for_test(Arc::new(|_| {
                json!({"history_version":1,"incarnation":"late-verdict-record","messages": [], "lineage_state": {"state": "error", "last_run_id": "run-errored"}})
            })),
        ));
    let later = now + 60 * 60_000;
    let listed = runtime
        .store
        .list_late_verdict_recovery_candidates(later, 4)
        .unwrap()
        .len();
    runtime
        .campaign
        .recover_late_verdicts(runtime.campaign_ports(), later)
        .await;
    assert_eq!(
        late_recovery_state(&runtime, &attempt_id),
        (Some("no_verdict".to_owned()), 0),
        "an hour later the stopped probe must have run again (candidates listed: {listed})"
    );
}

/// Stands in for Broca calls. The first `group` calls each wait until `group`
/// calls have arrived, then all answer at once; any later call answers at once.
/// It also records the most calls that were ever in flight at once. Work done
/// one call at a time never fills the group, so its first call waits alone
/// until the wait gives up and the test fails. No assertion depends on elapsed time.
struct BrocaCallBarrier {
    group: usize,
    in_flight: AtomicUsize,
    peak: AtomicUsize,
    arrived: AtomicUsize,
    arrival: tokio::sync::Notify,
}

impl BrocaCallBarrier {
    fn new(group: usize) -> Self {
        Self {
            group,
            in_flight: AtomicUsize::new(0),
            peak: AtomicUsize::new(0),
            arrived: AtomicUsize::new(0),
            arrival: tokio::sync::Notify::new(),
        }
    }

    async fn call(&self) {
        let in_flight = self.in_flight.fetch_add(1, Ordering::SeqCst) + 1;
        self.peak.fetch_max(in_flight, Ordering::SeqCst);
        // Counted separately from in_flight, which drops as calls answer, so a
        // call that arrives after the group was filled is not held back.
        self.arrived.fetch_add(1, Ordering::SeqCst);
        self.arrival.notify_waiters();
        let group_filled = tokio::time::timeout(std::time::Duration::from_secs(30), async {
            loop {
                // Created before the check, so an arrival between the check
                // and the await still wakes this call.
                let next_arrival = self.arrival.notified();
                if self.arrived.load(Ordering::SeqCst) >= self.group {
                    break;
                }
                next_arrival.await;
            }
        })
        .await;
        self.in_flight.fetch_sub(1, Ordering::SeqCst);
        group_filled.unwrap_or_else(|_| {
            panic!(
                "{} Broca calls were never in flight at the same time",
                self.group
            )
        });
    }

    fn peak(&self) -> usize {
        self.peak.load(Ordering::SeqCst)
    }
}

// Each late-verdict probe can wait seconds on Broca. Probed one after another,
// four candidates held the recovery pass for four probe times; now all four are
// in flight together, and each still settles as it did alone.
#[tokio::test]
async fn late_verdict_recovery_probes_its_candidates_side_by_side() {
    let runtime = runtime();
    let attempt_ids = (0..4)
        .map(|n| late_verdict_candidate(&runtime, &format!("ct_late_verdict_side_by_side_{n}")))
        .collect::<Vec<_>>();
    let reads = Arc::new(BrocaCallBarrier::new(4));
    let broca =
        crate::runtime_tests::runner::llm_runner_consumer_ephemeral_route::ScriptedBroca::new(
            Arc::new({
                let reads = reads.clone();
                move |_, request| {
                    let reads = reads.clone();
                    Box::pin(async move {
                        if request["method"] != "session.read" {
                            return Err(
                                json!({"code": "internal", "message": format!("unexpected {}", request["method"])}),
                            );
                        }
                        reads.call().await;
                        Ok(
                            json!({"history_version":1,"incarnation":"late-verdict-record","messages": [], "lineage_state": {"state": "error", "last_run_id": "run-errored"}}),
                        )
                    })
                }
            }),
        );
    runtime
        .work
        .set_llm_runner_consumer_for_test(broca.consumer());

    runtime
        .campaign
        .recover_late_verdicts(runtime.campaign_ports(), now_ms())
        .await;

    for attempt_id in &attempt_ids {
        assert_eq!(
            late_recovery_state(&runtime, attempt_id),
            (Some("no_verdict".to_owned()), 0),
            "{attempt_id} must settle on this pass"
        );
    }
    assert_eq!(
        reads.peak(),
        4,
        "all four candidates must be probed at once"
    );
}

// Each due-attempt drive can wait seconds on a Broca send. Driven one after
// another, four due attempts of four consults held the recovery pass for four
// send times; the due lane now has all four sends in flight together.
#[tokio::test]
async fn recovery_due_lane_sends_due_attempts_of_different_consults_side_by_side() {
    let rt = runtime();
    rt.store
        .register_inbox_test_head("consult-owner", "opencode", "parent")
        .unwrap();
    // Eight decoys sort first and fill the recovery page, so only the due lane
    // works the attempts below.
    for n in 0..8 {
        create_runtime_consult(&rt, &format!("ct-a-decoy-{n}"), &[]);
    }
    let attempt_ids = (0..4)
            .map(|n| {
                let attempt_id = format!("attempt-side-by-side-{n}");
                consult_with_due_classify_attempt(&rt, &format!("ct-z-side-by-side-{n}"), &attempt_id);
                let attempt = rt.store.get_llm_attempt(&attempt_id).unwrap().unwrap();
                let frozen = json!({"send_id": attempt.send_id, "prompt": "classify", "model": {"provider": "anthropic", "model": "claude-opus-5-5"}}).to_string();
                rusqlite::Connection::open(&rt.core_ctx.sqlite_path)
                    .unwrap()
                    .execute(
                        "UPDATE llm_attempt_body SET send_payload_json=?2 WHERE attempt_id=?1",
                        rusqlite::params![attempt_id, frozen],
                    )
                    .unwrap();
                attempt_id
            })
            .collect::<Vec<_>>();
    // A live (scripted) Broca rather than the probe script, so each send can
    // wait for the others.
    *rt.campaign.consult_probe_script.lock().unwrap() = None;
    let sends = Arc::new(BrocaCallBarrier::new(4));
    let broca =
        crate::runtime_tests::runner::llm_runner_consumer_ephemeral_route::ScriptedBroca::new(
            Arc::new({
                let sends = sends.clone();
                move |session, request| {
                    let sends = sends.clone();
                    Box::pin(async move {
                        if request["method"] != "session.send" {
                            return Err(
                                json!({"code": "internal", "message": format!("unexpected {}", request["method"])}),
                            );
                        }
                        sends.call().await;
                        Ok(json!({"state": "active", "run_id": format!("run-{session}")}))
                    })
                }
            }),
        );
    *broca.description.lock().unwrap() = json!({"majors": [{"version": "llm-runner/v1", "ops":["session.baseline"]}], "capabilities": ["plans", "send_status"]});
    rt.work
        .set_llm_runner_consumer_for_test(broca.consumer_with_store(rt.store.clone()));

    rt.campaign
        .run_consult_recovery(rt.owned_campaign_ports())
        .await;

    for attempt_id in &attempt_ids {
        assert_eq!(
            rt.store.get_llm_attempt(attempt_id).unwrap().unwrap().state,
            LlmAttemptState::Sent,
            "{attempt_id} must be sent on this pass"
        );
    }
    assert_eq!(sends.peak(), 4, "the four sends must be in flight at once");
}

// A verdict that was read but whose artifact path could not be read is not written
// to the default location: where the artifact lives is unknown, so the probe is
// released for a later pass.
#[tokio::test]
async fn late_verdict_recovery_retries_when_the_artifact_path_read_fails() {
    let runtime = runtime();
    let id = "ct_late_verdict_path_unreadable";
    let attempt_id = late_verdict_candidate(&runtime, id);
    let verdict = json!({
        "based_on": "P0",
        "verdict_status": "final",
        "claims": [],
        "residual_gaps": [],
        "narrative": "late answer"
    })
    .to_string();
    runtime.work.set_llm_runner_consumer_for_test(Arc::new(
            crate::runtime_tests::runner::llm_runner_consumer::transcript_claim_consumer_for_test(Arc::new(move |_| {
                json!({
                    "messages": [{
                        "ordinal": 1,"mid":"verdict-mid",
                        "message": {"role": "assistant", "content": [{"type": "text", "text": verdict}]}
                    }],
                    "history_version":1,"incarnation":"late-verdict-record",
                    "lineage_state": {"state": "completed", "last_run_id": "run-done"}
                })
            })),
        ));
    // The artifact path is read from the consult's notify intent; hiding that table
    // makes the path read fail.
    rusqlite::Connection::open(runtime.core_ctx.project_root.join("store.db"))
        .unwrap()
        .execute_batch("ALTER TABLE effect_intent RENAME TO effect_intent_hidden")
        .unwrap();
    assert!(runtime
        .campaign
        .consult_output_path(runtime.campaign_ports(), id)
        .is_err());
    let default_artifact = runtime
        .core_ctx
        .project_root
        .join(".cortexkit/prefrontal/task-outputs")
        .join(format!("consult-{id}.md"));
    take_unknown_consult_reads_for_test();

    runtime
        .campaign
        .recover_late_verdicts(runtime.campaign_ports(), now_ms())
        .await;

    assert_eq!(late_recovery_state(&runtime, &attempt_id), (None, 1));
    assert!(
        !default_artifact.exists(),
        "the verdict must not fall back to the default artifact path"
    );
    assert!(
        take_unknown_consult_reads_for_test()
            .contains(&("artifact path".to_owned(), id.to_owned())),
        "the failed path read must be reported"
    );
}

/// A late answer whose folder can't be written waits for a later pass. Once
/// saved, it leaves the published report alone and the caller hears where it is.
#[tokio::test]
async fn a_late_answer_waits_for_its_folder_and_is_announced() {
    let rt = runtime();
    rt.store.register_inbox_test_heads_for_parents().unwrap();
    let id = "ct_r18_late_verdict";
    let attempt_id = late_verdict_candidate(&rt, id);
    let attempt = rt.store.get_llm_attempt(&attempt_id).unwrap().unwrap();
    let consult = rt.store.get_consult(id).unwrap().unwrap();
    let folder = rt
        .core_ctx
        .project_root
        .join(".cortexkit/prefrontal/task-outputs");
    let read = || {
        LateVerdictRead::Completed(Some(
            json!({
                "based_on": "P0",
                "verdict_status": "final",
                "claims": [],
                "residual_gaps": [],
                "narrative": "late answer"
            })
            .to_string(),
        ))
    };
    let now = now_ms();
    assert!(rt
        .store
        .claim_late_verdict_recovery(&attempt_id, now)
        .unwrap());
    std::fs::create_dir_all(folder.parent().unwrap()).unwrap();
    std::fs::write(&folder, "not a directory").unwrap();
    assert!(
        !rt.campaign
            .settle_late_verdict(rt.campaign_ports(), &consult, &attempt, read(), now)
            .await
    );

    std::fs::remove_file(&folder).unwrap();
    std::fs::create_dir(&folder).unwrap();
    let report = folder.join(format!("consult-{id}.md"));
    std::fs::write(&report, "# Consult report\n").unwrap();
    let retry_at = now + LATE_VERDICT_RETRY_STEP_MS;
    assert!(
        rt.store
            .claim_late_verdict_recovery(&attempt_id, retry_at)
            .unwrap(),
        "temporary artifact unavailability must leave the verdict retryable; observed {:?}",
        late_recovery_state(&rt, &attempt_id)
    );
    assert!(
        rt.campaign
            .settle_late_verdict(rt.campaign_ports(), &consult, &attempt, read(), retry_at)
            .await
    );
    assert_eq!(
        std::fs::read_to_string(&report).unwrap(),
        "# Consult report\n"
    );
    let late = folder.join(format!("consult-{id}-late-slot0-mock-member.md"));
    assert!(std::fs::read_to_string(&late)
        .unwrap()
        .contains("late answer"));
    let (_, payload) =
        crate::inbox::family_a::notice_for_tests(&rt.store, "consult_completion", "consult_id", id)
            .expect("the caller is told");
    let told = format!(
        "A late answer from slot0:mock/member is in {}.",
        late.display()
    );
    assert!(
        payload["parts"][0]["text"]
            .as_str()
            .unwrap()
            .contains(&told),
        "{payload}"
    );
}

/// Broca's `session.read` refusal for a session whose history it can no longer
/// reach, pinned to the error body shape Broca sends. Broca 0.3.236 adds this code
/// with the golden `crates/broca-wire/tests/golden/session_read.history_unreachable.json`
/// in the Broca repository; until then Broca 0.3.235 sends `open_failed` below.
const BROCA_HISTORY_UNREACHABLE_REFUSAL: &str = r#"{"code":"history_unreachable","message":"session history is unreachable","detail":{"class":"permanent"}}"#;
/// Broca 0.3.235's refusal of a read whose history exists but whose log is missing;
/// other permanent open failures share the same shape.
const BROCA_OPEN_FAILED_PERMANENT_REFUSAL: &str =
    r#"{"code":"open_failed","message":"session log is missing","detail":{"class":"permanent"}}"#;

fn session_read_refusal(body: &str) -> crate::llm_runner_consumer::LlmRunnerConsumerError {
    let body: subc_protocol::ErrorBody = serde_json::from_str(body).unwrap();
    crate::llm_runner_consumer::LlmRunnerConsumerError::Module {
        method: "session.read".into(),
        code: body.code,
        message: body.message,
        detail: body.detail,
    }
}

// A failed result read is classified by Broca's typed refusal code and detail only:
// `history_unreachable` is an observed absence, a permanent `open_failed` finishes
// without retrying, and everything else is retried. Message text is never parsed.
#[test]
fn late_verdict_read_errors_follow_broca_typed_refusals() {
    use crate::llm_runner_consumer::LlmRunnerConsumerError;
    let refusal =
        |code: &str, message: &str, detail: Option<Value>| LlmRunnerConsumerError::Module {
            method: "session.read".into(),
            code: code.into(),
            message: message.into(),
            detail,
        };
    assert_eq!(
        late_verdict_read_from_error(session_read_refusal(BROCA_HISTORY_UNREACHABLE_REFUSAL)),
        LateVerdictRead::EndedWithoutVerdict
    );
    assert!(matches!(
        late_verdict_read_from_error(session_read_refusal(BROCA_OPEN_FAILED_PERMANENT_REFUSAL)),
        LateVerdictRead::PermanentlyUnreadable(_)
    ));
    // An open failure that is not permanent may clear, so it is retried.
    assert!(matches!(
        late_verdict_read_from_error(refusal(
            "open_failed",
            "session log is busy",
            Some(json!({"class": "transient"}))
        )),
        LateVerdictRead::Unreadable(_)
    ));
    assert!(matches!(
        late_verdict_read_from_error(refusal("open_failed", "session log is missing", None)),
        LateVerdictRead::Unreadable(_)
    ));
    // Other refusal codes, even ones naming a missing run, are retried.
    assert!(matches!(
        late_verdict_read_from_error(refusal("unknown_run", "no run run-1", None)),
        LateVerdictRead::Unreadable(_)
    ));
    // Message text naming a code is never read as that code.
    assert!(matches!(
        late_verdict_read_from_error(refusal(
            "transient",
            "history_unreachable",
            Some(json!({"class": "permanent"}))
        )),
        LateVerdictRead::Unreadable(_)
    ));
    assert!(matches!(
        late_verdict_read_from_error(LlmRunnerConsumerError::Message(
            "history_unreachable".into()
        )),
        LateVerdictRead::Unreadable(_)
    ));
    // A paused run may still answer; any other non-completed state has ended.
    assert_eq!(
        late_verdict_read_from_state(Some(LlmRunnerLineageRunState::Paused)),
        LateVerdictRead::StillRunning
    );
    assert_eq!(
        late_verdict_read_from_state(Some(LlmRunnerLineageRunState::Cancelled)),
        LateVerdictRead::EndedWithoutVerdict
    );
}

// A result read the runner refuses as permanently failing finishes at once with its
// own outcome instead of spending the retries; an unreachable history is an
// observed absence and finishes as no_verdict.
#[tokio::test]
async fn late_verdict_recovery_settles_broca_refusals_without_retrying() {
    let runtime = runtime();
    for (id, body, outcome) in [
        (
            "ct_late_verdict_open_failed",
            BROCA_OPEN_FAILED_PERMANENT_REFUSAL,
            "verdict_unreadable_permanent",
        ),
        (
            "ct_late_verdict_history_gone",
            BROCA_HISTORY_UNREACHABLE_REFUSAL,
            "no_verdict",
        ),
    ] {
        let attempt_id = late_verdict_candidate(&runtime, id);
        let attempt = runtime.store.get_llm_attempt(&attempt_id).unwrap().unwrap();
        assert!(runtime
            .store
            .claim_late_verdict_recovery(&attempt_id, now_ms())
            .unwrap());
        let read = late_verdict_read_from_error(session_read_refusal(body));

        let consult = runtime.store.get_consult(id).unwrap().unwrap();
        assert!(
            !runtime
                .campaign
                .settle_late_verdict(runtime.campaign_ports(), &consult, &attempt, read, now_ms())
                .await
        );

        assert_eq!(
            late_recovery_state(&runtime, &attempt_id),
            (Some(outcome.to_owned()), 0),
            "{body}"
        );
    }
}

// Whether a seat's previous session is gone, and whether a canceling attempt's run is
// missing, are both read from Broca's typed session refusal through the shared
// classifier. Message text never decides: a transport failure mentioning 404, or
// an error whose text says "unknown session", may clear and is probed again.
#[test]
fn run_status_probes_read_session_gone_from_broca_typed_refusals_only() {
    use crate::llm_runner_consumer::LlmRunnerConsumerError;
    assert!(matches!(
        late_verdict_read_from_state(Some(LlmRunnerLineageRunState::Unrecognized)),
        LateVerdictRead::StillRunning
    ));
    let status = |state| LlmRunnerStatusSnapshot {
        state: Some(state),
        ..Default::default()
    };
    let refusal = |code: &str, message: &str, detail: Option<Value>| {
        Err(LlmRunnerConsumerError::Module {
            method: "run.status".into(),
            code: code.into(),
            message: message.into(),
            detail,
        })
    };
    let cases: Vec<(
        &str,
        Result<LlmRunnerStatusSnapshot, LlmRunnerConsumerError>,
        ContinuedSessionProbe,
        ProbeDisposition,
    )> = vec![
        (
            "live run",
            Ok(status(LlmRunnerLineageRunState::Active)),
            ContinuedSessionProbe::Present,
            ProbeDisposition::Active,
        ),
        (
            "future run state",
            Ok(status(LlmRunnerLineageRunState::Unrecognized)),
            ContinuedSessionProbe::Present,
            ProbeDisposition::Unknown,
        ),
        (
            "paused run",
            Ok(status(LlmRunnerLineageRunState::Paused)),
            ContinuedSessionProbe::Present,
            ProbeDisposition::Unknown,
        ),
        (
            "finished run",
            Ok(status(LlmRunnerLineageRunState::Completed)),
            ContinuedSessionProbe::Present,
            ProbeDisposition::ConfirmedTerminal,
        ),
        // Broca answers an unknown run id with the `unknown` state, not an error.
        (
            "unknown run",
            Ok(status(LlmRunnerLineageRunState::Unknown)),
            ContinuedSessionProbe::Gone,
            ProbeDisposition::ConfirmedTerminal,
        ),
        (
            "expired session",
            refusal(
                "expired",
                "session expired",
                Some(json!({"expired_at_ms": 123})),
            ),
            ContinuedSessionProbe::Gone,
            ProbeDisposition::NoMatchingRun,
        ),
        (
            "history unreachable",
            Err(session_read_refusal(BROCA_HISTORY_UNREACHABLE_REFUSAL)),
            ContinuedSessionProbe::Gone,
            ProbeDisposition::NoMatchingRun,
        ),
        (
            "permanent open failure",
            Err(session_read_refusal(BROCA_OPEN_FAILED_PERMANENT_REFUSAL)),
            ContinuedSessionProbe::Gone,
            ProbeDisposition::NoMatchingRun,
        ),
        // `open_failed` is final by its code; a transient class does not make it heal.
        (
            "open failure classed transient",
            refusal(
                "open_failed",
                "session log is busy",
                Some(json!({"class": "transient"})),
            ),
            ContinuedSessionProbe::Gone,
            ProbeDisposition::NoMatchingRun,
        ),
        (
            "404 in transport text",
            Err(LlmRunnerConsumerError::Message(
                "run.status: upstream answered 404 Not Found".into(),
            )),
            ContinuedSessionProbe::Unknown,
            ProbeDisposition::Unknown,
        ),
        (
            "unknown session in message",
            refusal("transient", "unknown session ses-1", None),
            ContinuedSessionProbe::Unknown,
            ProbeDisposition::Unknown,
        ),
        (
            "unknown_run code",
            refusal("unknown_run", "the session has no run 'run-1'", None),
            ContinuedSessionProbe::Unknown,
            ProbeDisposition::Unknown,
        ),
        (
            "timeout",
            Err(LlmRunnerConsumerError::Message(
                "run.status timed out".into(),
            )),
            ContinuedSessionProbe::Unknown,
            ProbeDisposition::Unknown,
        ),
    ];
    for (label, probe, continued, canceling) in cases {
        assert_eq!(
            continued_session_probe(&probe),
            continued,
            "{label}: continued seat round"
        );
        assert_eq!(
            cancel_grace_probe_disposition(&probe, now_ms()),
            canceling,
            "{label}: canceling attempt"
        );
    }
}

#[test]
fn account_limit_pause_seat_probes_accept_paused_and_resumed_samples() {
    use crate::llm_runner_consumer::account_limit_tests::{PAUSED, RESUMED};
    for (bytes, disposition) in [
        (PAUSED, ProbeDisposition::Unknown),
        (RESUMED, ProbeDisposition::Active),
    ] {
        let snapshot = crate::llm_runner_consumer::decode_run_status_reply_for_test(
            serde_json::from_slice(bytes).unwrap(),
        );
        let probe = Ok(snapshot);
        assert_eq!(
            continued_session_probe(&probe),
            ContinuedSessionProbe::Present
        );
        assert_eq!(cancel_grace_probe_disposition(&probe, 1000), disposition);
    }
}

/// Make every write to one attempt's row fail, as a store outage would, while reads
/// of the row still succeed.
fn fail_attempt_row_writes(runtime: &ManagerRuntime, attempt_id: &str) {
    rusqlite::Connection::open(&runtime.core_ctx.sqlite_path)
        .unwrap()
        .execute_batch(&format!(
            "CREATE TRIGGER fault_attempt_row_writes BEFORE UPDATE ON llm_attempt \
                 WHEN OLD.attempt_id = '{attempt_id}' \
                 BEGIN SELECT RAISE(ABORT, 'injected attempt write fault'); END;"
        ))
        .unwrap();
}

#[tokio::test]
async fn worker_placement_athena_seat_sends_on_selected_harness() {
    use prefrontal_core::manager::substrate::WorkerPlacement;
    assert_athena_seat_placement(json!({"module":"thalamus-harness","harness":"opencode2","provider":"mock","model":"model"}), WorkerPlacement::new("thalamus-harness", Some("opencode2"))).await;
}

#[tokio::test]
async fn worker_placement_athena_seat_uses_broca_for_uncapped_route() {
    let selection = crate::routing_cooldown::declared_select_tests::selection(
        "broca-uncapped",
        prefrontal_core::module_name!(".athena"),
    )
    .await;
    assert_athena_seat_placement(
        selection.selected.prompt_params["runner"].clone(),
        prefrontal_core::manager::substrate::WorkerPlacement::default(),
    )
    .await;
}

async fn assert_athena_seat_placement(
    selected_runner: Value,
    placement: prefrontal_core::manager::substrate::WorkerPlacement,
) {
    let (rt, attempt, mut payload) =
        repository_scope_fixture(ConsultKind::Verdict, ConsultPhase::Gather, "");
    let runner = repository_scope_broca(false);
    runner.description.lock().unwrap()["capabilities"] = json!(["plans", "structured_output"]);
    rt.work
        .set_worker_runner_for_test(runner.placed_consumer(rt.store.clone(), placement.clone()));
    let member = PanelMember {
        route_key: format!(
            "{}/{}",
            selected_runner["provider"].as_str().unwrap(),
            selected_runner["model"].as_str().unwrap()
        ),
        prompt_params: json!({"runner":selected_runner}),
        family: None,
        temperature: None,
        max_output_tokens: None,
        context_window: None,
        seat_variant: None,
    };
    assert!(rt.campaign.panel_runner_supports_submit(&member).await);
    payload["model"]["runner"] = selected_runner.clone();
    assert!(rt
        .store
        .set_prepared_attempt_route_admission(
            &attempt.attempt_id,
            "test-placement-decision",
            "v1",
            None,
            Some(&payload.to_string())
        )
        .unwrap());
    let saved = rt
        .store
        .get_llm_attempt(&attempt.attempt_id)
        .unwrap()
        .unwrap();
    assert_eq!(CampaignService::consult_worker_placement(&saved), placement);
    rt.campaign
        .drive_due_consult_attempt(rt.owned_campaign_ports(), &saved, now_ms())
        .await;
    let (target, bind, call) = runner
        .calls
        .lock()
        .unwrap()
        .iter()
        .find(|(_, _, call)| call["method"] == "session.send")
        .cloned()
        .expect("seat send");
    assert!(
        matches!(target, subc_protocol::RouteTarget::ManagementSurface { module_id } if module_id == placement.module)
    );
    assert_eq!(bind.harness, placement.harness);
    assert_eq!(
        call["params"]["model"],
        json!({"provider":selected_runner["provider"],"model":selected_runner["model"]})
    );
    let scope = rt
        .store
        .session_scope_for_attempt_session(&attempt.session_id)
        .unwrap()
        .unwrap();
    assert_eq!(scope.harness.as_str(), placement.harness);
    let session = format!("alfonso:{}", attempt.session_id);
    let subject = json!({"kind":"session", "runner":placement.module, "harness":placement.harness, "session":session});
    let facts = rt.store.attribution_read(0, 500).unwrap().facts;
    let session_subjects: Vec<_> = facts
        .iter()
        .map(|fact| json!(fact.subject))
        .filter(|fact| fact["session"] == session)
        .collect();
    assert_eq!(session_subjects, [subject.clone()]);
    assert!(
        facts.iter().any(|fact| json!(fact.parent) == subject
            && json!(fact.subject)
                == json!({"kind":"run", "harness":placement.harness, "run_id":"repository-run"})),
        "{facts:?}"
    );
}

async fn assert_repository_session_scope(kind: ConsultKind, phase: ConsultPhase, subject: &str) {
    let (rt, attempt, inline) = repository_scope_fixture(kind, phase, subject);
    let broca = repository_scope_broca(false);
    rt.work
        .set_llm_runner_consumer_for_test(broca.consumer_with_store(rt.store.clone()));
    let body_reads = prefrontal_core_store::AlfonsoCoreStore::attempt_body_reads_for_test;
    let before = body_reads();
    let now = now_ms();
    let page = rt
        .store
        .consult_recovery_page_for_ids(now, &[attempt.consult_id.clone()])
        .unwrap();
    assert_eq!(page.due_attempts.len(), 1);
    rt.campaign
        .drive_due_consult_attempt(rt.owned_campaign_ports(), &page.due_attempts[0], now)
        .await;
    assert_eq!(
        body_reads() - before,
        1,
        "the prepared send reads the frozen body only once, including plan setup"
    );
    let sent = rt
        .store
        .get_llm_attempt(&attempt.attempt_id)
        .unwrap()
        .unwrap();
    assert_eq!(sent.state, LlmAttemptState::Sent, "{:?}", sent.error_json);
    let calls = broca.scoped_calls.lock().unwrap();
    let (_, send, scope) = calls
        .iter()
        .find(|(_, request, _)| request["method"] == "session.send")
        .expect("repository send must carry a daemon scope");
    let row = rt
        .store
        .session_scope_for_ref(&scope.scope_ref)
        .unwrap()
        .unwrap();
    assert_eq!(row.scope_epoch, scope.scope_epoch);
    assert_eq!(
        row.kind,
        prefrontal_core_store::session_scope::SessionScopeKind::Worker
    );
    let head = rt
        .store
        .session_scope_for_agent("repository-owner")
        .unwrap()
        .unwrap();
    assert_eq!(row.parent.as_ref().unwrap().scope_ref, head.scope_ref);
    assert_eq!(row.parent.as_ref().unwrap().scope_epoch, head.scope_epoch);
    assert_eq!(
        rt.store
            .session_scope_workdir(&row.scope_ref)
            .unwrap()
            .unwrap(),
        rt.core_ctx.project_root.to_string_lossy()
    );
    let payload = &send["params"];
    assert!(payload.get("tools").is_none() && payload.get("system").is_none());
    assert_eq!(payload["prompt"], inline["prompt"]);
    let plan = &payload["plan"];
    let repository = plan["tool_items"]
        .as_array()
        .unwrap()
        .iter()
        .find(|item| item["provider"] == "aft")
        .unwrap();
    assert_eq!(repository["preset"], "reader");
    assert_eq!(repository["params"], json!({}));
    let fixture: Value = serde_json::from_str(include_str!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../prefrontal-core-module/tests/fixtures/repository-reader-catalog.json"
    )))
    .unwrap();
    let names: std::collections::BTreeSet<_> = fixture["tools"]
        .as_array()
        .unwrap()
        .iter()
        .map(|tool| tool["name"].as_str().unwrap())
        .collect();
    let composed = plan["composition"]["providers"]
        .as_array()
        .unwrap()
        .iter()
        .find(|item| item["provider"] == "aft")
        .unwrap();
    assert_eq!(
        composed["tools"]
            .as_array()
            .unwrap()
            .iter()
            .map(|tool| tool["name"].as_str().unwrap())
            .collect::<std::collections::BTreeSet<_>>(),
        names
    );
    assert!(!names.contains("edit") && !names.contains("bash"));
    let mut stamp = crate::outbound_scope::test_stamp(None);
    stamp.scope_ref = row.scope_ref.clone();
    stamp.scope_epoch = row.scope_epoch;
    let text = rt.repository_session_catalog(&attempt.session_id, Some(&stamp), &json!({"params":{},"system_text":{"preset":"reader","params":{"role":attempt.session_id}},"composition":plan["composition"]})).unwrap().unwrap();
    assert_eq!(text["system_text"]["text"], inline["system"]);
    if let Some(core) = plan["tool_items"]
        .as_array()
        .unwrap()
        .iter()
        .find(|item| item["provider"] == prefrontal_core::MODULE_ID)
    {
        let catalog = rt
            .repository_session_catalog(
                &attempt.session_id,
                Some(&stamp),
                &json!({"preset":"reader","params":core["params"]}),
            )
            .unwrap()
            .unwrap();
        for expected in inline["tools"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|tool| tool["module"] == prefrontal_core::MODULE_ID)
        {
            let actual = catalog["tools"]
                .as_array()
                .unwrap()
                .iter()
                .find(|tool| tool["name"] == expected["name"])
                .unwrap();
            assert_eq!(actual["description"], expected["description"]);
            assert_eq!(actual["input_schema"], expected["input_schema"]);
            if expected["name"] == "emit_section" {
                assert_eq!(actual["version"], "1.0.0");
            }
        }
    }
}

#[tokio::test]
async fn repository_scope_missing_reader_preset_never_falls_back_to_worker_or_head() {
    struct NoReader;
    impl crate::fetch_plan::preflight::PreflightPort for NoReader {
        fn catalog<'a>(
            &'a self,
            _: &'a str,
            _: &'a Path,
            request: Value,
        ) -> futures_util::future::BoxFuture<
            'a,
            Result<Value, crate::fetch_plan::preflight::PreflightError>,
        > {
            Box::pin(async move {
                assert_eq!(
                    request,
                    json!({"params":{}}),
                    "no wider preset may be fetched"
                );
                Ok(json!({"presets":["head","worker"]}))
            })
        }
        fn describe<'a>(
            &'a self,
            _: &'a str,
            _: &'a Path,
        ) -> futures_util::future::BoxFuture<
            'a,
            Result<Value, crate::fetch_plan::preflight::PreflightError>,
        > {
            Box::pin(async { unreachable!() })
        }
    }
    let error = repository_session::repository_item(&NoReader, "aft", Path::new("/checkout"))
        .await
        .unwrap_err();
    assert_eq!(error, "repository_reader_preset_unavailable");
}

#[tokio::test]
async fn repository_scope_gather_send_is_parented_to_owner_head() {
    assert_repository_session_scope(ConsultKind::Verdict, ConsultPhase::Gather, "").await;
    assert_repository_session_scope(ConsultKind::Verdict, ConsultPhase::Merge, "delta").await;
    assert_repository_session_scope(
        ConsultKind::Spec,
        ConsultPhase::Fanout,
        crate::spec::regather::SPEC_EVIDENCE_REGATHER_SUBJECT,
    )
    .await;
}

#[tokio::test]
async fn repository_scope_partition_readers_inherit_parent_owner() {
    for (phase, subject) in [(ConsultPhase::Gather, ""), (ConsultPhase::Merge, "delta")] {
        let (rt, _, inline) = repository_scope_fixture(ConsultKind::Verdict, phase, subject);
        let child = artifact_child(&rt, "ct-partition-parent").consult;
        assert!(child.caller_session.is_none());
        let conn = rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap();
        let round = if phase == ConsultPhase::Merge { 0 } else { -1 };
        conn.execute(
            "UPDATE consult SET phase=?2,round=?3 WHERE consult_id=?1",
            rusqlite::params![child.consult_id, phase.token(), round],
        )
        .unwrap();
        if phase == ConsultPhase::Merge {
            conn.execute("INSERT INTO merge_round(consult_id,round,resolved_requests_json,budget_json,input_evidence_watermark,created_at) VALUES(?1,0,'[]','{}',0,1)", [&child.consult_id]).unwrap();
            conn.execute("INSERT INTO request_execution(consult_id,round,request_key,kind,state,input_evidence_watermark,created_at) VALUES(?1,0,?2,'interpretive','pending',0,1)", rusqlite::params![child.consult_id,subject]).unwrap();
        }
        let child = rt.store.get_consult(&child.consult_id).unwrap().unwrap();
        let input = rt
            .campaign
            .consult_attempt_input(
                rt.campaign_ports(),
                &child,
                phase,
                round,
                subject,
                1,
                "mock/model",
                &json!({}),
                "existing prompt".into(),
                Some("existing system".into()),
                None,
                inline["tools"].clone(),
                None,
                None,
            )
            .unwrap();
        rt.store
            .prepare_llm_attempt(&input, input.next_action_at)
            .unwrap();
        let attempt = rt
            .store
            .get_llm_attempt(&input.attempt_id)
            .unwrap()
            .unwrap();
        let broca = repository_scope_broca(false);
        rt.work
            .set_llm_runner_consumer_for_test(broca.consumer_with_store(rt.store.clone()));
        rt.campaign
            .drive_due_consult_attempt(rt.owned_campaign_ports(), &attempt, now_ms())
            .await;
        let sent = rt
            .store
            .get_llm_attempt(&attempt.attempt_id)
            .unwrap()
            .unwrap();
        assert_eq!(sent.state, LlmAttemptState::Sent, "{:?}", sent.error_json);
        let scope = rt
            .store
            .session_scope_for_attempt_session(&attempt.session_id)
            .unwrap()
            .unwrap();
        let head = rt
            .store
            .session_scope_for_agent("repository-owner")
            .unwrap()
            .unwrap();
        assert_eq!(scope.parent.unwrap().scope_ref, head.scope_ref);
        assert!(broca
            .scoped_calls
            .lock()
            .unwrap()
            .iter()
            .any(|(_, request, _)| request["method"] == "session.send"));
    }
}

#[tokio::test]
async fn repository_scope_spec_merge_send_is_parented_to_owner_head() {
    assert_repository_session_scope(ConsultKind::Spec, ConsultPhase::Merge, "aggregator").await;
}

#[tokio::test]
async fn repository_scope_gather_restart_reuses_ref_and_epoch() {
    let (rt, attempt, _) = repository_scope_fixture(ConsultKind::Verdict, ConsultPhase::Gather, "");
    let broca = repository_scope_broca(true);
    rt.work
        .set_llm_runner_consumer_for_test(broca.consumer_with_store(rt.store.clone()));
    rt.campaign
        .drive_due_consult_attempt(rt.owned_campaign_ports(), &attempt, now_ms())
        .await;
    let before = rt
        .store
        .session_scope_for_attempt_session(&attempt.session_id)
        .unwrap()
        .unwrap();
    let (db, root) = (
        rt.core_ctx.sqlite_path.clone(),
        rt.core_ctx.project_root.clone(),
    );
    let reopen =
        prefrontal_test_support::prepare_store_restart(rt.store.as_ref(), "alfonso-mgr-test", &db);
    drop(rt);
    let store = Arc::new(reopen());
    let restarted = Arc::new(ManagerRuntime::new_with_cooldown_for_tests(
        store.clone(),
        root.join("conn.json"),
        db,
        root.clone(),
        Arc::new(FakeRouteCooldownRecorder::default()),
    ));
    let resumed = store
        .get_llm_attempt_lean(&attempt.attempt_id)
        .unwrap()
        .unwrap();
    let body_reads = prefrontal_core_store::AlfonsoCoreStore::attempt_body_reads_for_test;
    let before_reads = body_reads();
    restarted
        .campaign
        .follow_consult_attempt(
            restarted.campaign_ports(),
            &root,
            &broca.consumer_with_store(store.clone()),
            &resumed,
        )
        .await
        .unwrap();
    assert_eq!(
        body_reads() - before_reads,
        0,
        "a pending send with a request journal replays the recorded wire body"
    );
    let after = store
        .session_scope_for_attempt_session(&attempt.session_id)
        .unwrap()
        .unwrap();
    assert_eq!(
        (before.scope_ref.clone(), before.scope_epoch),
        (after.scope_ref, after.scope_epoch)
    );
    let calls = broca.scoped_calls.lock().unwrap();
    let sends: Vec<_> = calls
        .iter()
        .filter(|(_, request, _)| request["method"] == "session.send")
        .collect();
    assert_eq!(sends.len(), 2);
    assert_eq!(sends[0].1["params"], sends[1].1["params"]);
    assert!(sends
        .iter()
        .all(|(_, _, scope)| scope.scope_ref == before.scope_ref
            && scope.scope_epoch == before.scope_epoch));
    store
        .transition_llm_attempt(
            &attempt.attempt_id,
            prefrontal_core::consult::AttemptTrigger::ReplyRejected,
            now_ms(),
        )
        .unwrap();
    store
        .reconcile_session_scopes(now_ms(), 43_200_000)
        .unwrap();
    assert!(store
        .session_scope_for_attempt_session(&attempt.session_id)
        .unwrap()
        .unwrap()
        .removed_at
        .is_some());
}

#[tokio::test]
async fn repository_scope_missing_owner_waits_then_fails_by_name_without_sending() {
    let (rt, attempt, _) = repository_scope_fixture(ConsultKind::Verdict, ConsultPhase::Gather, "");
    rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap().execute("UPDATE agent SET residence_machine_id=NULL,residence_harness=NULL,residence_address_json=NULL,residence_epoch=NULL,residence_state=NULL WHERE agent_id='repository-owner'", []).unwrap();
    let broca = repository_scope_broca(false);
    rt.work
        .set_llm_runner_consumer_for_test(broca.consumer_with_store(rt.store.clone()));
    rt.campaign
        .drive_due_consult_attempt(rt.owned_campaign_ports(), &attempt, now_ms())
        .await;
    let waiting = rt
        .store
        .get_llm_attempt(&attempt.attempt_id)
        .unwrap()
        .unwrap();
    assert_eq!(waiting.state, LlmAttemptState::Prepared);
    assert!(waiting.next_action_at > attempt.next_action_at);
    rt.campaign
        .drive_due_consult_attempt(
            rt.owned_campaign_ports(),
            &waiting,
            waiting.created_at
                + prefrontal_campaign::consult::runtime::REPOSITORY_SCOPE_SETUP_WAIT_MS,
        )
        .await;
    let failed = rt
        .store
        .get_llm_attempt(&attempt.attempt_id)
        .unwrap()
        .unwrap();
    assert_eq!(failed.state, LlmAttemptState::Failed);
    assert_eq!(
        serde_json::from_str::<Value>(failed.error_json.as_deref().unwrap()).unwrap()["code"],
        "send_scope_unavailable"
    );
    assert!(!broca
        .calls
        .lock()
        .unwrap()
        .iter()
        .any(|(_, _, request)| request["method"] == "session.send"));
}

/// A repeated send is created before its wait. The time its scope gets to register
/// starts when the wait ends, not when the row was created.
#[tokio::test]
async fn repository_scope_setup_time_of_a_repeated_send_starts_after_its_wait() {
    let (rt, attempt, _) =
        repository_scope_fixture(ConsultKind::Verdict, ConsultPhase::Merge, "delta");
    let due = attempt.created_at + 60_000;
    let conn = rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap();
    conn.execute("UPDATE agent SET residence_machine_id=NULL,residence_harness=NULL,residence_address_json=NULL,residence_epoch=NULL,residence_state=NULL WHERE agent_id='repository-owner'", []).unwrap();
    conn.execute(
            "UPDATE llm_attempt SET next_action_at=?2,registry_context_json=json_set(registry_context_json,'$.askAgain',json(?3)) WHERE attempt_id=?1",
            rusqlite::params![attempt.attempt_id, due, json!({"attemptId": attempt.attempt_id, "dueAt": due}).to_string()],
        ).unwrap();
    let broca = repository_scope_broca(false);
    rt.work
        .set_llm_runner_consumer_for_test(broca.consumer_with_store(rt.store.clone()));
    let current = || {
        rt.store
            .get_llm_attempt(&attempt.attempt_id)
            .unwrap()
            .unwrap()
    };
    rt.campaign
        .drive_due_consult_attempt(rt.owned_campaign_ports(), &current(), due)
        .await;
    assert_eq!(
        current().state,
        LlmAttemptState::Prepared,
        "{:?}",
        current().error_json
    );
    rt.campaign
        .drive_due_consult_attempt(rt.owned_campaign_ports(), &current(), due + 30_000)
        .await;
    assert_eq!(current().state, LlmAttemptState::Failed);
    assert_eq!(
        attempt_error_code(&current()).as_deref(),
        Some("send_scope_unavailable")
    );
}

#[tokio::test]
async fn repository_scope_merge_setup_has_its_own_bound_and_failure_cause() {
    let (rt, attempt, _) =
        repository_scope_fixture(ConsultKind::Verdict, ConsultPhase::Merge, "delta");
    rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap().execute("UPDATE agent SET residence_machine_id=NULL,residence_harness=NULL,residence_address_json=NULL,residence_epoch=NULL,residence_state=NULL WHERE agent_id='repository-owner'", []).unwrap();
    let broca = repository_scope_broca(false);
    rt.work
        .set_llm_runner_consumer_for_test(broca.consumer_with_store(rt.store.clone()));
    rt.campaign
        .drive_due_consult_attempt(rt.owned_campaign_ports(), &attempt, attempt.created_at)
        .await;
    let waiting = rt
        .store
        .get_llm_attempt(&attempt.attempt_id)
        .unwrap()
        .unwrap();
    assert_eq!(waiting.state, LlmAttemptState::Prepared);
    let setup_end = attempt.created_at + 30_000;
    rt.campaign
        .drive_due_consult_attempt(rt.owned_campaign_ports(), &waiting, setup_end)
        .await;
    let failed = rt
        .store
        .get_llm_attempt(&attempt.attempt_id)
        .unwrap()
        .unwrap();
    assert_eq!(failed.state, LlmAttemptState::Failed);
    let error: Value = serde_json::from_str(failed.error_json.as_deref().unwrap()).unwrap();
    assert_eq!(error["code"], "send_scope_unavailable");
    assert_eq!(error["detail"], "send_scope_owner_unavailable");
    assert!(failed.sent_at.is_none());
    assert_eq!(failed.settled_at, Some(setup_end));
    assert!(!broca
        .calls
        .lock()
        .unwrap()
        .iter()
        .any(|(_, _, request)| request["method"] == "session.send"));

    let recorder = Arc::new(FakeRouteCooldownRecorder::default());
    *recorder.select_result.lock().unwrap() =
        Some(Ok(crate::routing_cooldown::RouteSelectResult {
            selected: crate::routing_cooldown::SelectedRoute {
                model: Value::Null,
                route_key: "mock/next".into(),
                capacity_key: "mock/next".into(),
                prompt_params: json!({}),
            },
            decision_id: "scope-retry".into(),
            decision_surface: crate::routing_cooldown::DecisionSurface::Legacy,
        }));
    let retry_rt = ManagerRuntime::new_with_cooldown_for_tests(
        rt.store.clone(),
        rt.core_ctx.project_root.join("conn.json"),
        rt.core_ctx.sqlite_path.clone(),
        rt.core_ctx.project_root.clone(),
        recorder.clone(),
    );
    let snapshot = rt
        .store
        .get_consult_snapshot(&attempt.consult_id)
        .unwrap()
        .unwrap();
    let next = retry_rt
        .campaign
        .create_rerouted_sidekick_successor(retry_rt.campaign_ports(), &snapshot, &failed)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(next.attempt_n, 2);
    assert_eq!(
        frozen_attempt_route_key(&next).as_deref(),
        Some("mock/next")
    );
    assert!(recorder.select_calls.lock().unwrap()[0]
        .exclude_route_keys
        .contains(&"mock/model".to_string()));
}

#[tokio::test]
async fn repository_scope_gather_provenance_exposes_attempt_cause() {
    let (rt, attempt, _) = repository_scope_fixture(ConsultKind::Verdict, ConsultPhase::Gather, "");
    let error = json!({"code":"send_scope_unavailable","detail":"send_scope_owner_unavailable"});
    rt.store
        .fail_llm_attempt_send(
            &attempt.attempt_id,
            &error.to_string(),
            attempt.created_at + 30_000,
        )
        .unwrap();
    let failed = rt
        .store
        .get_llm_attempt(&attempt.attempt_id)
        .unwrap()
        .unwrap();
    let view = gather_provenance_view(Some(true), true, true, &[&failed], 0, 0);
    assert_eq!(view["status"], "none_succeeded");
    assert_eq!(view["failures"][0]["attemptId"], attempt.attempt_id);
    assert_eq!(view["failures"][0]["error"], error);
    assert!(view["text"]
        .as_str()
        .unwrap()
        .contains("send_scope_owner_unavailable"));
}

#[tokio::test(start_paused = true)]
async fn repository_scope_prepared_send_waits_for_a_restarting_runner() {
    for elapsed in [0, 20 * 60_000] {
        let (rt, attempt, _) =
            repository_scope_fixture(ConsultKind::Verdict, ConsultPhase::Gather, "");
        let broca = repository_scope_broca(false);
        // The first capability read succeeds; the restart then refuses the read that
        // building the seat's tool plan makes.
        let description = broca.description.lock().unwrap().clone();
        broca
            .describe_replies
            .lock()
            .unwrap()
            .push_back(serde_json::to_vec(&json!({"result": description})).unwrap());
        *broca.describe_error.lock().unwrap() = Some(json!({
            "code": "target_unavailable",
            "message": "Broca is restarting",
        }));
        rt.work
            .set_llm_runner_consumer_for_test(broca.consumer_with_store(rt.store.clone()));

        let send_count = || {
            broca
                .calls
                .lock()
                .unwrap()
                .iter()
                .filter(|(_, _, request)| request["method"] == "session.send")
                .count()
        };
        let now = attempt.next_action_at + elapsed;
        rt.campaign
            .drive_due_consult_attempt(rt.owned_campaign_ports(), &attempt, now)
            .await;
        let waiting = rt
            .store
            .get_llm_attempt(&attempt.attempt_id)
            .unwrap()
            .unwrap();
        assert_eq!(
            waiting.state,
            LlmAttemptState::Prepared,
            "{:?}",
            waiting.error_json
        );
        assert_eq!(waiting.next_action_at, now + 5_000);
        assert_eq!(send_count(), 0);

        *broca.describe_error.lock().unwrap() = None;
        rt.campaign
            .drive_due_consult_attempt(rt.owned_campaign_ports(), &waiting, waiting.next_action_at)
            .await;
        let sent = rt
            .store
            .get_llm_attempt(&attempt.attempt_id)
            .unwrap()
            .unwrap();
        assert_eq!(sent.state, LlmAttemptState::Sent, "{:?}", sent.error_json);
        assert_eq!(send_count(), 1);
    }
}

/// A ready verdict consult in classify holding one due classify attempt, with the
/// probe script standing in for Broca: sends are acknowledged, the run is active.
pub(crate) fn consult_with_due_classify_attempt(
    runtime: &ManagerRuntime,
    id: &str,
    attempt_id: &str,
) -> String {
    let consult = create_runtime_consult(runtime, id, &[]);
    rusqlite::Connection::open(&runtime.core_ctx.sqlite_path)
        .unwrap()
        .execute(
            "UPDATE consult SET fire_state='ready' WHERE consult_id=?1",
            [&consult.consult_id],
        )
        .unwrap();
    let now = now_ms();
    runtime
        .store
        .prepare_llm_attempt(
            &PrepareLlmAttemptInput {
                attempt_id: attempt_id.to_owned(),
                consult_id: consult.consult_id.clone(),
                phase: ConsultPhase::Classify,
                round: -1,
                subject_key: "classifier".to_owned(),
                attempt_n: 1,
                input_evidence_watermark: 0,
                payload_digest: payload_digest("{}").unwrap(),
                send_payload_json: "{}".to_owned(),
                registry_context_json: None,
                session_id: format!("session-{attempt_id}"),
                send_id: format!("send-{attempt_id}"),
                next_action_at: now,
            },
            now,
        )
        .unwrap();
    *runtime.campaign.consult_probe_script.lock().unwrap() = Some(ConsultProbeScript {
        send_acknowledged: true,
        status: LlmRunnerStatusSnapshot {
            state: Some(LlmRunnerLineageRunState::Active),
            ..Default::default()
        },
        read: LlmRunnerReadSnapshot {
            messages: Vec::new(),
            lineage_state: LlmRunnerLineageState {
                last_run_id: None,
                state: None,
                reason: None,
                pause_reason: None,
                error: None,
                usage: None,
            },
        },
    });
    consult.consult_id
}

#[tokio::test]
async fn runner_054_held_consult_remains_sent_even_after_a_day() {
    let rt = runtime();
    let id = "held-classify";
    consult_with_due_classify_attempt(&rt, "ct-held-classify", id);
    let now = now_ms();
    rt.store
        .transition_llm_attempt(
            id,
            prefrontal_core::consult::AttemptTrigger::SendAcknowledged,
            now,
        )
        .unwrap();
    rt.campaign
        .consult_probe_script
        .lock()
        .unwrap()
        .as_mut()
        .unwrap()
        .status = crate::llm_runner_consumer::decode_run_status_with_held_calls_for_test(
        json!({
            "state":"paused", "held_calls":[{"call_key":"c","tool":"read","provider":"p","reason":"future_wait","held_at_ms":1}]
        }),
        true,
    );
    let attempt = rt.store.get_llm_attempt(id).unwrap().unwrap();
    for at in [now, now + 30 * 60_000, now + 86_400_000] {
        rt.campaign
            .drive_due_consult_attempt(rt.owned_campaign_ports(), &attempt, at)
            .await;
        let stored = rt.store.get_llm_attempt(id).unwrap().unwrap();
        assert_eq!(stored.state, LlmAttemptState::Sent);
        assert!(stored.cancel_requested_at.is_none());
        assert_eq!(stored.next_action_at, at + 60_000);
    }
}

// Neither limit pause needs a status read each second while the limit is in force.
#[tokio::test]
async fn runner_wait_seat_is_not_reprobed_every_second() {
    let spend: Value = serde_json::from_str(
        cortexkit_role_llm_runner::vectors::file("spend-limit-pause.json").unwrap(),
    )
    .unwrap();
    let now = now_ms();
    let mut account: Value =
        serde_json::from_slice(crate::llm_runner_consumer::account_limit_tests::PAUSED).unwrap();
    account["resume_not_before_ms"] = json!(now + 3 * 3_600_000);
    account["error"]["resets_at_ms"] = json!(now + 3 * 3_600_000);
    let mut gaps = Vec::new();
    for (label, reply) in [
        ("spend_limit", spend["status"].clone()),
        ("account_limit", account),
    ] {
        let rt = runtime();
        let id = format!("r90-wait-{label}");
        consult_with_due_classify_attempt(&rt, &format!("ct-r90-wait-{label}"), &id);
        rt.store
            .transition_llm_attempt(
                &id,
                prefrontal_core::consult::AttemptTrigger::SendAcknowledged,
                now,
            )
            .unwrap();
        let status = crate::llm_runner_consumer::decode_run_status_reply_for_test(reply);
        assert!(status.runner_wait_at(now), "{label} is a runner wait");
        rt.campaign
            .consult_probe_script
            .lock()
            .unwrap()
            .as_mut()
            .unwrap()
            .status = status;
        let attempt = rt.store.get_llm_attempt(&id).unwrap().unwrap();
        rt.campaign
            .drive_due_consult_attempt(rt.owned_campaign_ports(), &attempt, now)
            .await;
        let stored = rt.store.get_llm_attempt(&id).unwrap().unwrap();
        assert_eq!(stored.state, LlmAttemptState::Sent, "{label}");
        gaps.push((label, stored.next_action_at - now));
    }
    assert!(
        gaps.iter().all(|(_, gap)| *gap >= 60_000),
        "runner waits are re-probed this many ms later: {gaps:?}"
    );
}

#[tokio::test]
async fn runner_wait_seat_checks_a_near_account_resume_before_backoff() {
    let rt = runtime();
    let id = "classify-resume-soon";
    consult_with_due_classify_attempt(&rt, "ct-classify-resume-soon", id);
    let now = now_ms();
    let resume = now + 5_000;
    rt.store
        .transition_llm_attempt(
            id,
            prefrontal_core::consult::AttemptTrigger::SendAcknowledged,
            now,
        )
        .unwrap();
    let mut sample: Value =
        serde_json::from_slice(crate::llm_runner_consumer::account_limit_tests::PAUSED).unwrap();
    sample["resume_not_before_ms"] = json!(resume);
    sample["error"]["resets_at_ms"] = json!(resume);
    rt.campaign
        .consult_probe_script
        .lock()
        .unwrap()
        .as_mut()
        .unwrap()
        .status = crate::llm_runner_consumer::decode_run_status_reply_for_test(sample);
    let attempt = rt.store.get_llm_attempt(id).unwrap().unwrap();
    rt.campaign
        .drive_due_consult_attempt(rt.owned_campaign_ports(), &attempt, now)
        .await;
    let due = rt.store.get_llm_attempt(id).unwrap().unwrap();
    assert_eq!(due.next_action_at, resume);
    rt.campaign
        .drive_due_consult_attempt(rt.owned_campaign_ports(), &due, resume)
        .await;
    assert_eq!(
        rt.store
            .get_llm_attempt(id)
            .unwrap()
            .unwrap()
            .next_action_at,
        resume + 60_000
    );
}

// A send Broca accepted but whose acknowledgement could not be written leaves the
// attempt prepared and due. The drive pass used to pick it again at once and resend
// the same payload until the 32-iteration cap; it now ends the pass after one send.
#[tokio::test]
async fn a_send_whose_acknowledgement_cannot_be_written_is_sent_once_per_drive_pass() {
    let runtime = runtime();
    let attempt_id = "attempt-ack-write-fault";
    let consult_id = consult_with_due_classify_attempt(&runtime, "ct-ack-write-fault", attempt_id);
    fail_attempt_row_writes(&runtime, attempt_id);
    capture_consult_scripted_sends_for_test();

    runtime
        .campaign
        .drive_consult(runtime.owned_campaign_ports(), &consult_id)
        .await;

    assert_eq!(
        take_consult_scripted_sends_for_test().len(),
        1,
        "the unacknowledged send must not be replayed in the same pass"
    );
    assert!(
        !runtime.campaign.consult.has_drive_cap(&consult_id),
        "the pass ends below the iteration cap"
    );
    let stored = runtime.store.get_llm_attempt(attempt_id).unwrap().unwrap();
    assert_eq!(stored.state, LlmAttemptState::Prepared);
}

#[tokio::test]
async fn expired_consult_retract_checkpoints_settled_in_one_pass() {
    let rt = runtime();
    let attempt_id = "attempt-expired-stop";
    consult_with_due_classify_attempt(&rt, "ct-expired-stop", attempt_id);
    let attempt = rt.store.get_llm_attempt(attempt_id).unwrap().unwrap();
    rt.store
        .record_attempt_broca_receipt(
            attempt_id,
            &attempt.send_id,
            &json!({"state":"pending", "submission_id":"expired-submission"}).to_string(),
            None,
        )
        .unwrap();
    let broca =
        crate::runtime_tests::runner::llm_runner_consumer_ephemeral_route::ScriptedBroca::new(
            Arc::new(|_, request| {
                Box::pin(async move {
                    assert_eq!(request["method"], "session.retract");
                    assert_eq!(request["params"]["submission_id"], "expired-submission");
                    Err(
                        json!({"code":"expired", "message":"session expired", "detail":{"expired_at_ms": 123}}),
                    )
                })
            }),
        );
    *broca.description.lock().unwrap() =
        json!({"majors":[{"version":"llm-runner/v1"}], "capabilities":["retract"]});
    let consumer = broca.consumer();
    let root = &rt.core_ctx.project_root;

    cancel_consult_attempt_run(&consumer, rt.store.as_ref(), root, &attempt)
        .await
        .unwrap();
    let stored = rt.store.get_llm_attempt_lean(attempt_id).unwrap().unwrap();
    let context: Value =
        serde_json::from_str(stored.registry_context_json.as_deref().unwrap()).unwrap();
    assert_eq!(
        context["sendStop"],
        json!({"sendId": attempt.send_id, "target":"settled"})
    );
    cancel_consult_attempt_run(&consumer, rt.store.as_ref(), root, &attempt)
        .await
        .unwrap();
    assert_eq!(
        broca
            .calls
            .lock()
            .unwrap()
            .iter()
            .filter(|(_, _, call)| call["method"] == "session.retract")
            .count(),
        1
    );
}

#[tokio::test]
async fn final_unknown_send_gather_applies_the_dead_seat_fallback_without_reseating() {
    assert_final_unknown_review_seat(ConsultPhase::Gather, "", false).await;
}

#[tokio::test(start_paused = true)]
async fn final_unknown_send_panel_records_a_dead_seat_without_polling_it_again() {
    assert_final_unknown_review_seat(ConsultPhase::Fanout, "slot0:mock/model", true).await;
}

async fn assert_final_unknown_review_seat(phase: ConsultPhase, subject: &str, from_status: bool) {
    use crate::llm_runner_consumer::first_send_probe::test_broca::FINAL_UNKNOWN_SEND_ERROR;
    let (rt, attempt, payload) = repository_scope_fixture(ConsultKind::Verdict, phase, subject);
    if phase == ConsultPhase::Fanout {
        rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap().execute(
            "INSERT INTO panel_round(consult_id,round,panel_json,runner_up_json,admission_snapshot_ref,evidence_watermark,created_at)
             VALUES(?1,0,'[{\"routeKey\":\"mock/model\",\"promptParams\":{}}]','[]','fixture',0,1)",
            [&attempt.consult_id],
        ).unwrap();
    }
    let broca =
        crate::runtime_tests::runner::llm_runner_consumer_ephemeral_route::ScriptedBroca::new(
            Arc::new(move |_, request| {
                Box::pin(async move {
                    match request["method"].as_str().unwrap() {
                        "session.send" if from_status => std::future::pending().await,
                        "session.send" | "session.send_status" => {
                            Err(serde_json::from_str(FINAL_UNKNOWN_SEND_ERROR).unwrap())
                        }
                        "session.baseline" => Ok(json!({"state":"not_yet"})),
                        method => panic!("unexpected call {method}"),
                    }
                })
            }),
        );
    *broca.description.lock().unwrap() = json!({"majors":[{"version":"llm-runner/v1","ops":["session.send","session.send_status","session.baseline"]}],"capabilities":["plans","send_status"]});
    let consumer = broca.consumer_with_store(rt.store.clone());
    rt.work.set_llm_runner_consumer_for_test(consumer.clone());
    let read = || {
        rt.store
            .get_llm_attempt(&attempt.attempt_id)
            .unwrap()
            .unwrap()
    };
    let root = &rt.core_ctx.project_root;
    if from_status {
        // Start with the frozen request already going out. This test is about
        // the recovered send's status, not recomposing a fresh panelist plan.
        let recorded = crate::llm_runner_consumer::RecordedSend {
            send_id: attempt.send_id.clone(),
            project_root: Some(root.clone()),
            request: payload.into(),
            scope: None,
        };
        assert!(tokio::time::timeout(
            std::time::Duration::from_secs(1),
            consumer.send_recorded(root, &attempt.session_id, &recorded),
        )
        .await
        .is_err());
        rt.store
            .record_attempt_unknown_send(&attempt.attempt_id)
            .unwrap();
        rt.store
            .transition_llm_attempt(
                &attempt.attempt_id,
                prefrontal_core::consult::AttemptTrigger::SendAcknowledged,
                now_ms(),
            )
            .unwrap();
        let error = rt
            .campaign
            .consult_send_status(rt.campaign_ports(), root, Some(&consumer), None, &read())
            .await
            .unwrap_err();
        assert!(error.is_final_send_unknown());
    } else {
        rt.campaign
            .drive_due_consult_attempt(rt.owned_campaign_ports(), &attempt, attempt.next_action_at)
            .await;
    }
    let dead = read();
    assert_eq!(dead.state, LlmAttemptState::Dead, "{:?}", dead.error_json);
    if from_status {
        let state = rt
            .store
            .get_consult_snapshot(&dead.consult_id)
            .unwrap()
            .unwrap();
        assert!(state
            .member_verdicts
            .iter()
            .any(|row| row.attempt_id == dead.attempt_id));
        assert_eq!(state.attempts.len(), 1);
    } else {
        assert!(
            rt.store
                .get_consult(&dead.consult_id)
                .unwrap()
                .unwrap()
                .gatherer_failed
        );
    }
    rt.campaign
        .consult_send_status(rt.campaign_ports(), root, Some(&consumer), None, &dead)
        .await
        .unwrap();
    let calls = broca.calls.lock().unwrap();
    assert_eq!(
        calls
            .iter()
            .filter(|(_, _, req)| req["method"] == "session.send")
            .count(),
        1
    );
    assert_eq!(
        calls
            .iter()
            .filter(|(_, _, req)| req["method"] == "session.send_status")
            .count(),
        usize::from(from_status)
    );
}

#[tokio::test]
async fn consult_unknown_delivery_with_run_is_persisted_and_not_resent() {
    let rt = runtime();
    let attempt_id = "attempt-unknown-delivery";
    let consult_id = consult_with_due_classify_attempt(&rt, "ct-unknown-delivery", attempt_id);
    *rt.campaign.consult_probe_script.lock().unwrap() = None;
    let send = json!({"send_id":"send-unknown-delivery", "prompt":"classify"}).to_string();
    let conn = rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap();
    conn.execute(
        "UPDATE llm_attempt_body SET send_payload_json=?2 WHERE attempt_id=?1",
        rusqlite::params![attempt_id, send],
    )
    .unwrap();
    conn.execute(
        "UPDATE llm_attempt SET error_json=?2 WHERE attempt_id=?1",
        rusqlite::params![
            attempt_id,
            json!({"code":"earlier_provider_error", "routingWait":{"reason":"account_hold"}})
                .to_string()
        ],
    )
    .unwrap();
    let sends = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let broca =
        crate::runtime_tests::runner::llm_runner_consumer_ephemeral_route::ScriptedBroca::new(
            Arc::new({
                let sends = sends.clone();
                move |_, request| {
                    let sends = sends.clone();
                    Box::pin(async move {
                        assert_eq!(request["method"], "session.send");
                        sends.fetch_add(1, Ordering::SeqCst);
                        Ok(
                            json!({"state":"active","run_id":"run-context-only","delivered":{"as":"unknown"}}),
                        )
                    })
                }
            }),
        );
    let attempt = rt.store.get_llm_attempt(attempt_id).unwrap().unwrap();
    let consult = rt.store.get_consult(&consult_id).unwrap().unwrap();
    let root = consult_attempt_session_bind(&attempt, &consult.caller_directory);
    let status = rt
        .campaign
        .consult_send_status(
            rt.campaign_ports(),
            &root,
            Some(broca.consumer().as_ref()),
            None,
            &attempt,
        )
        .await
        .unwrap();
    assert!(status.state.is_none() && status.run_id.is_none());
    rt.store
        .transition_llm_attempt(
            attempt_id,
            prefrontal_core::consult::AttemptTrigger::SendAcknowledged,
            now_ms(),
        )
        .unwrap();
    let current = rt.store.get_llm_attempt(attempt_id).unwrap().unwrap();
    let error: Value = serde_json::from_str(current.error_json.as_deref().unwrap()).unwrap();
    assert!(error.get("routingWait").is_none(), "admission wait is over");
    assert_eq!(error["send_outcome"], "unknown");
    assert_eq!(
        error["code"], "earlier_provider_error",
        "delivery uncertainty must preserve earlier diagnostics"
    );
    let status = rt
        .campaign
        .consult_send_status(
            rt.campaign_ports(),
            &root,
            Some(broca.consumer().as_ref()),
            None,
            &current,
        )
        .await
        .unwrap();
    assert!(status.state.is_none());
    assert!(
        cancel_consult_attempt_run(
            broca.consumer().as_ref(),
            rt.store.as_ref(),
            &root,
            &current
        )
        .await
        .is_err(),
        "a runner without send status cannot resolve the cancellation obligation"
    );
    assert_eq!(
        sends.load(Ordering::SeqCst),
        1,
        "new consumers and cancellation must honor the durable unknown outcome"
    );
}

#[tokio::test]
async fn spec_merge_continuation_uses_durable_receipts_after_consumer_restart() {
    for unknown in [false, true] {
        let rt = runtime();
        let attempt_id = "attempt-continuation-receipt";
        consult_with_due_classify_attempt(&rt, "ct-continuation-receipt", attempt_id);
        let attempt = rt.store.get_llm_attempt(attempt_id).unwrap().unwrap();
        let send = crate::llm_runner_consumer::RecordedSend {
            send_id: "continuation-send".into(),
            project_root: Some(rt.core_ctx.project_root.clone()),
            scope: None,
            request: json!({"send_id":"continuation-send", "prompt":"finish"}).into(),
        };
        let context = json!({SPEC_MERGE_REPLY_CONTINUATION_KEY:{"attemptId":attempt_id, "sendId":send.send_id, "request":send}});
        rusqlite::Connection::open(&rt.core_ctx.sqlite_path)
            .unwrap()
            .execute(
                "UPDATE llm_attempt SET registry_context_json=?2 WHERE attempt_id=?1",
                rusqlite::params![attempt_id, context.to_string()],
            )
            .unwrap();
        let sends = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let broca =
            crate::runtime_tests::runner::llm_runner_consumer_ephemeral_route::ScriptedBroca::new(
                Arc::new({
                    let sends = sends.clone();
                    move |_, request| {
                        let sends = sends.clone();
                        Box::pin(async move {
                            assert_eq!(request["method"], "session.send");
                            assert_eq!(request["params"]["send_id"], "continuation-send");
                            sends.fetch_add(1, Ordering::SeqCst);
                            Ok(if unknown {
                                json!({"state":"active","run_id":"context-only","delivered":{"as":"unknown"}})
                            } else {
                                json!({"state":"active","run_id":"actual-continuation-run"})
                            })
                        })
                    }
                }),
            );
        let expected = (!unknown).then(|| "actual-continuation-run".to_owned());
        assert_eq!(
            rt.campaign
                .follow_consult_attempt(
                    rt.campaign_ports(),
                    &rt.core_ctx.project_root,
                    broca.consumer().as_ref(),
                    &attempt
                )
                .await
                .unwrap()
                .run_id()
                .map(str::to_owned),
            expected
        );
        assert_eq!(
            rt.campaign
                .follow_consult_attempt(
                    rt.campaign_ports(),
                    &rt.core_ctx.project_root,
                    broca.consumer().as_ref(),
                    &attempt
                )
                .await
                .unwrap()
                .run_id()
                .map(str::to_owned),
            expected
        );
        assert_eq!(
            sends.load(Ordering::SeqCst),
            1,
            "the receipt, not a consumer cache, owns subsequent follow-up"
        );
    }
}

#[tokio::test]
async fn consult_resolved_run_receipt_survives_consumer_restart_without_resend() {
    let rt = runtime();
    let attempt_id = "attempt-known-receipt";
    consult_with_due_classify_attempt(&rt, "ct-known-receipt", attempt_id);
    let attempt = rt.store.get_llm_attempt(attempt_id).unwrap().unwrap();
    let frozen = json!({"send_id":attempt.send_id, "prompt":"classify"}).to_string();
    rusqlite::Connection::open(&rt.core_ctx.sqlite_path)
        .unwrap()
        .execute(
            "UPDATE llm_attempt_body SET send_payload_json=?2 WHERE attempt_id=?1",
            rusqlite::params![attempt_id, frozen],
        )
        .unwrap();
    let sends = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let broca =
        crate::runtime_tests::runner::llm_runner_consumer_ephemeral_route::ScriptedBroca::new(
            Arc::new({
                let sends = sends.clone();
                move |_, request| {
                    let sends = sends.clone();
                    Box::pin(async move {
                        match request["method"].as_str().unwrap() {
                            "session.send" => {
                                sends.fetch_add(1, Ordering::SeqCst);
                                Ok(json!({"state":"active","run_id":"receipt-run"}))
                            }
                            "run.status" => {
                                assert_eq!(request["params"]["run_id"], "receipt-run");
                                Ok(json!({"state":"active","run_id":"receipt-run"}))
                            }
                            other => panic!("unexpected call {other}"),
                        }
                    })
                }
            }),
        );
    let body_reads = prefrontal_core_store::AlfonsoCoreStore::attempt_body_reads_for_test;
    let before = body_reads();
    let status = rt
        .campaign
        .consult_send_status(
            rt.campaign_ports(),
            &rt.core_ctx.project_root,
            Some(broca.consumer().as_ref()),
            None,
            &attempt,
        )
        .await
        .unwrap();
    assert_eq!(
        body_reads() - before,
        1,
        "without a receipt or request journal recovery needs the frozen body"
    );
    assert_eq!(status.run_id.as_deref(), Some("receipt-run"));

    let now = now_ms();
    rt.store
        .transition_llm_attempt(
            attempt_id,
            prefrontal_core::consult::AttemptTrigger::SendAcknowledged,
            now,
        )
        .unwrap();
    let before = body_reads();
    let page = rt
        .store
        .consult_recovery_page_for_ids(now, &[attempt.consult_id.clone()])
        .unwrap();
    assert_eq!(page.due_attempts.len(), 1);
    let status = rt
        .campaign
        .consult_send_status(
            rt.campaign_ports(),
            &rt.core_ctx.project_root,
            Some(broca.consumer().as_ref()),
            None,
            &page.due_attempts[0],
        )
        .await
        .unwrap();
    assert_eq!(status.run_id.as_deref(), Some("receipt-run"));
    assert_eq!(
        body_reads() - before,
        0,
        "a saved receipt needs no frozen body, including recovery paging"
    );
    assert_eq!(sends.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn refused_spec_continuation_receipt_is_not_followed_after_restart() {
    for reason in [
        "account_selection_refused",
        "host_unavailable",
        "future_host_maintenance",
    ] {
        let rt = runtime();
        let id = "attempt-refused-continuation";
        consult_with_due_classify_attempt(&rt, "ct-refused-continuation", id);
        let context = json!({SPEC_MERGE_REPLY_CONTINUATION_KEY:{"attemptId":id,"sendId":"refused-continuation",
            "receipt":{"state":"not_delivered","reason":reason}}});
        rusqlite::Connection::open(&rt.core_ctx.sqlite_path)
            .unwrap()
            .execute(
                "UPDATE llm_attempt SET registry_context_json=?2 WHERE attempt_id=?1",
                rusqlite::params![id, context.to_string()],
            )
            .unwrap();
        let broca =
            crate::runtime_tests::runner::llm_runner_consumer_ephemeral_route::ScriptedBroca::new(
                Arc::new(|_, request| {
                    Box::pin(async move {
                        panic!("a refused continuation must not be followed: {request}")
                    })
                }),
            );
        let attempt = rt.store.get_llm_attempt(id).unwrap().unwrap();
        assert_eq!(
            rt.campaign
                .follow_consult_attempt(
                    rt.campaign_ports(),
                    &rt.core_ctx.project_root,
                    &broca.consumer(),
                    &attempt
                )
                .await
                .unwrap(),
            crate::llm_runner_consumer::LlmRunnerSendResponse::NotDelivered {
                reason: reason.into()
            }
        );
    }
}

#[tokio::test]
async fn send_awaits_consult_keeps_the_seat_unstarted_until_result_or_deadline() {
    use crate::llm_runner_consumer::{
        first_send_probe::test_broca::{Answer, FirstSendBroca},
        LlmRunnerSendResponse,
    };
    for starts in [true, false] {
        let rt = runtime();
        let id = "attempt-runner-send-wait";
        consult_with_due_classify_attempt(&rt, "ct-runner-send-wait", id);
        *rt.campaign.consult_probe_script.lock().unwrap() = None;
        let attempt = rt.store.get_llm_attempt(id).unwrap().unwrap();
        let now = now_ms();
        let sample = |bytes| {
            let mut reply = serde_json::from_str::<Value>(bytes).unwrap()["result"].clone();
            if let Some(wait) = reply.get_mut("send_awaits") {
                wait["since_ms"] = json!(now);
                wait["deadline_ms"] = json!(now + 200_000);
            }
            reply
        };
        let initial = sample(include_str!(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../prefrontal-core-module/tests/fixtures/send-awaits-v1/after/drain-send.json"
        )));
        let held = sample(include_str!(concat!(env!("CARGO_MANIFEST_DIR"), "/../prefrontal-core-module/tests/fixtures/send-awaits-v1/after/recovered-send-status.json")));
        let next = if starts {
            sample(include_str!(concat!(env!("CARGO_MANIFEST_DIR"), "/../prefrontal-core-module/tests/fixtures/send-awaits-v1/after/started-send-status.json")))
        } else {
            held.clone()
        };
        let plain_pending = sample(include_str!(concat!(env!("CARGO_MANIFEST_DIR"), "/../prefrontal-core-module/tests/fixtures/send-awaits-v1/before/drain-send-status.json")));
        let broca = FirstSendBroca::new(
            [],
            [Answer::Reply(plain_pending), Answer::Reply(next)],
            None,
        );
        let consumer = broca.consumer();
        rt.work.set_llm_runner_consumer_for_test(consumer.clone());
        let receipt: LlmRunnerSendResponse = serde_json::from_value(initial).unwrap();
        rt.campaign
            .record_consult_send_receipt(
                rt.campaign_ports(),
                &rt.core_ctx.project_root,
                &consumer,
                &attempt,
                &receipt,
            )
            .await
            .unwrap();
        let held = rt.store.get_llm_attempt(id).unwrap().unwrap();
        rt.campaign
            .drive_due_consult_attempt(rt.owned_campaign_ports(), &held, now + 190_000)
            .await;
        let held = rt.store.get_llm_attempt(id).unwrap().unwrap();
        assert_eq!(held.state, LlmAttemptState::Prepared);
        assert!(held.sent_at.is_none());
        assert_eq!(held.next_action_at, now + 202_000);
        rt.campaign
            .drive_due_consult_attempt(rt.owned_campaign_ports(), &held, held.next_action_at)
            .await;
        let after = rt.store.get_llm_attempt(id).unwrap().unwrap();
        if starts {
            assert_eq!(after.state, LlmAttemptState::Sent);
            assert_eq!(after.sent_at, Some(held.next_action_at));
        } else {
            assert_eq!(after.state, LlmAttemptState::Failed);
            assert!(after.sent_at.is_none());
            let error: Value = serde_json::from_str(after.error_json.as_deref().unwrap()).unwrap();
            assert_eq!(error["code"], "runner_unavailable");
            assert_eq!(error["send_outcome"], "not_started");
        }
        assert!(
            broca.send_params().is_empty(),
            "the runner already stored the send"
        );
    }
}

#[tokio::test]
async fn vault_wait_consult_seat_follows_existing_non_delivery_ladder() {
    let rt = runtime();
    let now = now_ms();
    consult_with_due_classify_attempt(&rt, "ct-vault-wait", "attempt-vault-wait");
    let attempt = rt
        .store
        .get_llm_attempt("attempt-vault-wait")
        .unwrap()
        .unwrap();
    assert_vault_wait_follows_non_delivery_ladder(&rt, attempt, now).await;
}

#[tokio::test]
async fn host_unavailable_consult_receipt_is_terminal_after_restart() {
    use crate::llm_runner_consumer::{decode_send_reply_envelope, LlmRunnerSendResponse};
    for body in crate::llm_runner_consumer::send_terminal_0853_tests::not_delivered_samples() {
        let rt = runtime();
        let id = "attempt-host-unavailable";
        consult_with_due_classify_attempt(&rt, "ct-host-unavailable", id);
        let attempt = rt.store.get_llm_attempt(id).unwrap().unwrap();
        let response = decode_send_reply_envelope(
            "session.send_status",
            &serde_json::to_vec(&json!({"result":body})).unwrap(),
        )
        .unwrap()
        .response;
        let broca =
            crate::runtime_tests::runner::llm_runner_consumer_ephemeral_route::ScriptedBroca::new(
                Arc::new(|_, request| {
                    Box::pin(
                        async move { panic!("a terminal receipt must not be followed: {request}") },
                    )
                }),
            );
        rt.campaign
            .record_consult_send_receipt(
                rt.campaign_ports(),
                &rt.core_ctx.project_root,
                &broca.consumer(),
                &attempt,
                &response,
            )
            .await
            .unwrap();
        for _ in 0..2 {
            let followed = rt
                .campaign
                .follow_consult_attempt(
                    rt.campaign_ports(),
                    &rt.core_ctx.project_root,
                    &broca.consumer(),
                    &attempt,
                )
                .await
                .unwrap();
            assert_eq!(followed, response);
            assert!(matches!(
                followed,
                LlmRunnerSendResponse::NotDelivered { .. }
            ));
            assert!(!followed.queued());
            assert!(followed.run_id().is_none());
        }
        let status = rt
            .campaign
            .consult_send_status(
                rt.campaign_ports(),
                &rt.core_ctx.project_root,
                Some(&broca.consumer()),
                None,
                &attempt,
            )
            .await
            .unwrap();
        assert_eq!(status.state, Some(LlmRunnerLineageRunState::Unknown));
        assert!(status.run_id.is_none());
        assert!(!status.runner_wait_at(crate::clock::now_ms()));
        assert!(rt
            .store
            .pending_attempt_broca_request(&attempt.session_id, &attempt.send_id)
            .unwrap()
            .is_none());
    }
}

#[tokio::test]
async fn consult_lost_admission_receipt_replays_the_durable_wire_request_after_restart() {
    let rt = runtime();
    let attempt_id = "attempt-lost-wire-receipt";
    consult_with_due_classify_attempt(&rt, "ct-lost-wire-receipt", attempt_id);
    let attempt = rt.store.get_llm_attempt(attempt_id).unwrap().unwrap();
    let frozen = json!({"send_id":attempt.send_id, "prompt":"classify"}).to_string();
    let sends = Arc::new(Mutex::new(Vec::<Value>::new()));
    let broca =
        crate::runtime_tests::runner::llm_runner_consumer_ephemeral_route::ScriptedBroca::new(
            Arc::new({
                let sends = sends.clone();
                move |_, request| {
                    let sends = sends.clone();
                    Box::pin(async move {
                        match request["method"].as_str().unwrap() {
                            "session.baseline" => Ok(if sends.lock().unwrap().is_empty() {
                                json!({"state":"not_yet"})
                            } else {
                                json!({"state":"ready", "baseline":{"items":[],"tool_names":[]}})
                            }),
                            "session.send" => {
                                let mut sends = sends.lock().unwrap();
                                sends.push(request["params"].clone());
                                Ok(if sends.len() == 1 {
                                    json!({"state":"pending","submission_id":"opaque-admission"})
                                } else {
                                    json!({"state":"active","run_id":"actual-admitted-run"})
                                })
                            }
                            other => panic!("unexpected call {other}"),
                        }
                    })
                }
            }),
        );
    *broca.description.lock().unwrap() =
        json!({"majors":[{"version":"llm-runner/v1"}],"capabilities":["delivery_order"]});
    let consumer = broca.consumer_with_store(rt.store.clone());
    assert!(consumer
        .send_frozen(&rt.core_ctx.project_root, &attempt.session_id, &frozen)
        .await
        .unwrap()
        .queued());
    // No admission receipt was written by the caller before it restarted.
    assert!(rt
        .store
        .pending_attempt_broca_request(&attempt.session_id, &attempt.send_id)
        .unwrap()
        .is_some());
    drop(consumer);
    let restarted = broca.consumer_with_store(rt.store.clone());
    let response = restarted
        .send_frozen(&rt.core_ctx.project_root, &attempt.session_id, &frozen)
        .await
        .unwrap();
    rt.campaign
        .record_consult_send_receipt(
            rt.campaign_ports(),
            &rt.core_ctx.project_root,
            restarted.as_ref(),
            &attempt,
            &response,
        )
        .await
        .unwrap();
    let sends = sends.lock().unwrap();
    assert_eq!(sends.len(), 2);
    assert_eq!(
        sends[0], sends[1],
        "delivery projection must not change after the session acquired a baseline"
    );
    assert!(sends[0].get("delivery").is_none());
    assert!(
        rt.store
            .pending_attempt_broca_request(&attempt.session_id, &attempt.send_id)
            .unwrap()
            .is_none(),
        "resolved receipt releases the durable replay body"
    );
}

#[tokio::test]
async fn consult_prepared_attempt_with_durable_receipt_does_not_resend() {
    let rt = runtime();
    let attempt_id = "attempt-prepared-with-receipt";
    consult_with_due_classify_attempt(&rt, "ct-prepared-with-receipt", attempt_id);
    *rt.campaign.consult_probe_script.lock().unwrap() = None;
    let attempt = rt.store.get_llm_attempt(attempt_id).unwrap().unwrap();
    rt.store
        .record_attempt_broca_receipt(
            attempt_id,
            &attempt.send_id,
            &json!({"state":"active","run_id":"already-admitted-run"}).to_string(),
            None,
        )
        .unwrap();
    assert!(!rt
        .store
        .set_prepared_attempt_report_decision(attempt_id, "not-the-admitting-decision", "v1", None)
        .unwrap());
    let broca =
        crate::runtime_tests::runner::llm_runner_consumer_ephemeral_route::ScriptedBroca::new(
            Arc::new(|_, request| {
                Box::pin(async move {
                    panic!(
                        "a saved receipt must settle the prepared attempt without I/O: {request}"
                    );
                })
            }),
        );
    rt.work.set_llm_runner_consumer_for_test(broca.consumer());
    rt.campaign
        .drive_due_consult_attempt(rt.owned_campaign_ports(), &attempt, now_ms())
        .await;
    assert_eq!(
        rt.store.get_llm_attempt(attempt_id).unwrap().unwrap().state,
        LlmAttemptState::Sent
    );
    assert!(broca.calls.lock().unwrap().is_empty());
}

#[tokio::test]
async fn host_refused_consult_attempt_fails_permanently_without_successor_or_resend() {
    let rt = runtime();
    let id = "attempt-host-refused";
    let consult_id = consult_with_due_classify_attempt(&rt, "ct-host-refused", id);
    *rt.campaign.consult_probe_script.lock().unwrap() = None;
    let attempt = rt.store.get_llm_attempt(id).unwrap().unwrap();
    let sample =
        crate::llm_runner_consumer::send_terminal_0853_tests::host_refused_samples().remove(0);
    rt.store
        .record_attempt_broca_receipt(id, &attempt.send_id, &sample.to_string(), None)
        .unwrap();
    let broca =
        crate::runtime_tests::runner::llm_runner_consumer_ephemeral_route::ScriptedBroca::new(
            Arc::new(|_, request| {
                Box::pin(async move {
                    panic!("host refusal must not send or read another run: {request}");
                })
            }),
        );
    rt.work.set_llm_runner_consumer_for_test(broca.consumer());
    rt.campaign
        .drive_due_consult_attempt(rt.owned_campaign_ports(), &attempt, now_ms())
        .await;
    let failed = rt.store.get_llm_attempt(id).unwrap().unwrap();
    assert_eq!(failed.state, LlmAttemptState::Failed);
    assert!(crate::consult::panel_seating::permanent_member_failure(
        &failed
    ));
    assert!(crate::consult::panel_seating::host_refused(&failed));
    let consult = rt.store.get_consult(&consult_id).unwrap().unwrap();
    assert!(rt
        .campaign
        .create_consult_successor(rt.campaign_ports(), &consult, &failed)
        .unwrap()
        .is_none());
    let count: i64 = rusqlite::Connection::open(&rt.core_ctx.sqlite_path)
        .unwrap()
        .query_row(
            "SELECT COUNT(*) FROM llm_attempt WHERE consult_id=?1",
            [&consult_id],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(count, 1);
}

#[tokio::test]
async fn refused_consult_send_waits_without_grace_or_replacement_and_retries_at_hint() {
    let rt = runtime();
    rt.store
        .register_inbox_test_head("consult-owner", "opencode", "parent")
        .unwrap();
    let id = "attempt-refused-wait";
    let consult_id = consult_with_due_classify_attempt(&rt, "ct-refused-wait", id);
    *rt.campaign.consult_probe_script.lock().unwrap() = None;
    let now = now_ms();
    let attempt = rt.store.get_llm_attempt(id).unwrap().unwrap();
    let frozen = json!({"send_id":attempt.send_id,"prompt":"synthesize", "model":{"provider":"anthropic","model":"claude-opus-5-5"}}).to_string();
    rusqlite::Connection::open(&rt.core_ctx.sqlite_path)
        .unwrap()
        .execute(
            "UPDATE llm_attempt_body SET send_payload_json=?2 WHERE attempt_id=?1",
            rusqlite::params![id, frozen],
        )
        .unwrap();
    let sends = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let statuses = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let broca =
        crate::runtime_tests::runner::llm_runner_consumer_ephemeral_route::ScriptedBroca::new(
            Arc::new({
                let sends = sends.clone();
                let statuses = statuses.clone();
                let store = rt.store.clone();
                move |_, request| {
                    let sends = sends.clone();
                    let statuses = statuses.clone();
                    let store = store.clone();
                    Box::pin(async move {
                        match request["method"].as_str().unwrap() {
                            "session.send" => {
                                if sends.fetch_add(1, Ordering::SeqCst) == 0 {
                                    // Broca returns `account_selection_refused` and preserves
                                    // routing's original code in `detail.routing_code`.
                                    Err(
                                        json!({"code":"account_selection_refused","message":"reserve limited; retry after 5090 s",
                            "detail":{"class":"transient","routing_code":"account_pool_reserve_limited","retry_after_s":5090}}),
                                    )
                                } else {
                                    assert!(
                                        store
                                            .attempt_broca_refusal(
                                                "session-attempt-refused-wait",
                                                request["params"]["send_id"].as_str().unwrap()
                                            )
                                            .unwrap()
                                            .is_none(),
                                        "a retry must clear the stored refusal before dispatch"
                                    );
                                    Ok(json!({"state":"active","run_id":"retry-run"}))
                                }
                            }
                            "send.status" => {
                                statuses.fetch_add(1, Ordering::SeqCst);
                                Err(json!({"code":"unknown_send","message":"never admitted"}))
                            }
                            "session.retract" => Ok(json!({"retracted":true})),
                            other => panic!("unexpected {other}"),
                        }
                    })
                }
            }),
        );
    *broca.description.lock().unwrap() = json!({"majors":[{"version":"llm-runner/v1", "ops":["session.baseline"]}],"capabilities":["plans", "send_status"]});
    rt.work
        .set_llm_runner_consumer_for_test(broca.consumer_with_store(rt.store.clone()));
    rt.campaign
        .drive_due_consult_attempt(
            rt.owned_campaign_ports(),
            &rt.store.get_llm_attempt(id).unwrap().unwrap(),
            now,
        )
        .await;
    let waiting = rt.store.get_llm_attempt(id).unwrap().unwrap();
    assert_eq!(waiting.state, LlmAttemptState::Prepared);
    let wait = crate::routing_wait::RoutingWait::from_error_json(waiting.error_json.as_deref())
        .expect("typed routing wait");
    assert!(
        (now + crate::routing_wait::ACCOUNT_WAIT_RECHECK_MS
            ..=now_ms() + crate::routing_wait::ACCOUNT_WAIT_RECHECK_MS)
            .contains(&wait.retry_at),
        "a consult attempt asks routing again within 15 minutes, not at the 5,090 s hint"
    );
    assert_eq!(waiting.next_action_at, wait.retry_at);
    let restarted = broca.consumer_with_store(rt.store.clone());
    let response = rt
        .campaign
        .follow_consult_attempt(
            rt.campaign_ports(),
            &rt.core_ctx.project_root,
            &restarted,
            &waiting,
        )
        .await
        .unwrap();
    assert!(
        matches!(response, crate::llm_runner_consumer::LlmRunnerSendResponse::NotDelivered { ref reason } if reason == "account_selection_refused")
    );
    let row = consult_attempt_row(&waiting, "/test");
    // The row names which account wait it is: routing's code from the detail.
    assert_eq!(row["refusalCode"], "account_pool_reserve_limited");
    assert_eq!(row["retryAtMs"], wait.retry_at);
    assert!(row["routingWait"].as_str().unwrap().contains("again at"));
    let work_rows = spec_open_attempt_rows(std::slice::from_ref(&waiting));
    assert_eq!(work_rows[0]["routingWait"], row["routingWait"]);
    assert_eq!(work_rows[0]["retryAtMs"], wait.retry_at);
    rt.work.set_llm_runner_consumer_for_test(restarted);
    for probe_at in [now + CONSULT_CANCEL_GRACE_MS + 1, wait.retry_at - 1] {
        rt.campaign
            .drive_due_consult_attempt(rt.owned_campaign_ports(), &waiting, probe_at)
            .await;
        rt.campaign
            .run_cancel_grace_sweep(rt.owned_campaign_ports(), probe_at)
            .await;
    }
    let snapshot = rt.store.get_consult_snapshot(&consult_id).unwrap().unwrap();
    assert_eq!(
        snapshot.attempts.len(),
        1,
        "a refusal must not mint grace replacements"
    );
    assert_eq!(snapshot.attempts[0].cancel_grace_at, None);
    assert_eq!(sends.load(Ordering::SeqCst), 1);
    assert_eq!(
        statuses.load(Ordering::SeqCst),
        0,
        "a refused send needs no liveness probe"
    );
    rt.campaign
        .drive_due_consult_attempt(rt.owned_campaign_ports(), &waiting, wait.retry_at)
        .await;
    assert_eq!(sends.load(Ordering::SeqCst), 2);
    assert_eq!(
        rt.store.get_llm_attempt(id).unwrap().unwrap().state,
        LlmAttemptState::Sent
    );
}

#[tokio::test]
async fn refused_pinned_route_past_admission_budget_fails_with_model_and_time() {
    let rt = runtime();
    let id = "attempt-refused-deadline";
    consult_with_due_classify_attempt(&rt, "ct-refused-deadline", id);
    let mut attempt = rt.store.get_llm_attempt(id).unwrap().unwrap();
    let now = now_ms();
    attempt.send_payload_json =
        json!({"model":{"provider":"anthropic","model":"claude-opus-5-5"}}).to_string();
    attempt.error_json = Some(
        json!({"routingWait":{"reason":"account_hold","retry_at":now,"deadline":now}}).to_string(),
    );
    let error = crate::llm_runner_consumer::LlmRunnerConsumerError::Module {
        method: "session.send".into(),
        code: "account_selection_refused".into(),
        message: "reserve limited".into(),
        detail: Some(json!({"class":"transient","retry_after_s":5090})),
    };
    rt.campaign
        .settle_failed_consult_send(rt.owned_campaign_ports(), &attempt, &attempt, error, now)
        .await;
    let failed = rt.store.get_llm_attempt(id).unwrap().unwrap();
    assert_eq!(failed.state, LlmAttemptState::Failed);
    let error: Value = serde_json::from_str(failed.error_json.as_deref().unwrap()).unwrap();
    assert_eq!(error["code"], "route_unavailable_until");
    assert_eq!(error["model"], "anthropic/claude-opus-5-5");
    assert_eq!(error["retry_at"], now + 5_090_000);
    assert!(error["message"]
        .as_str()
        .unwrap()
        .contains("within this seat's routing wait"));
}

#[test]
fn grace_replacement_ids_use_base_and_ordinal_even_after_legacy_chains() {
    let mut id = "attempt-grace-replacement-grace-replacement".to_owned();
    assert_eq!(
        next_replacement_attempt_id(&id),
        "attempt-grace-replacement-3"
    );
    for ordinal in 3..1000 {
        id = next_replacement_attempt_id(&id);
        assert_eq!(id, format!("attempt-grace-replacement-{ordinal}"));
        assert!(id.len() < 40);
    }
}

// A canceling attempt whose cancel stamp cannot be written stays due with no grace.
// The drive pass used to probe and cancel it again at once, up to the iteration cap;
// it now ends the pass after one try.
#[tokio::test]
async fn a_cancel_stamp_that_cannot_be_written_is_tried_once_per_drive_pass() {
    let runtime = runtime();
    let attempt_id = "attempt-cancel-stamp-write-fault";
    let consult_id =
        consult_with_due_classify_attempt(&runtime, "ct-cancel-stamp-write-fault", attempt_id);
    let now = now_ms();
    runtime
        .store
        .transition_llm_attempt(
            attempt_id,
            prefrontal_core::consult::AttemptTrigger::SendAcknowledged,
            now,
        )
        .unwrap();
    runtime
        .store
        .begin_canceling(
            &runtime.store.get_llm_attempt(attempt_id).unwrap().unwrap(),
            now,
        )
        .unwrap();
    fail_attempt_row_writes(&runtime, attempt_id);
    runtime
        .campaign
        .consult_run_status_probes
        .lock()
        .unwrap()
        .clear();

    runtime
        .campaign
        .drive_consult(runtime.owned_campaign_ports(), &consult_id)
        .await;

    assert_eq!(
        runtime
            .campaign
            .consult_run_status_probes
            .lock()
            .unwrap()
            .len(),
        1,
        "the canceling attempt must not be re-driven in the same pass"
    );
    assert!(
        !runtime.campaign.consult.has_drive_cap(&consult_id),
        "the pass ends below the iteration cap"
    );
    let stored = runtime.store.get_llm_attempt(attempt_id).unwrap().unwrap();
    assert_eq!(
        (stored.state, stored.cancel_grace_at),
        (LlmAttemptState::Canceling, None)
    );
}

// A candidate whose consult row is really gone records that fact, not a failed
// artifact write.
#[tokio::test]
async fn late_verdict_recovery_records_a_missing_consult() {
    let runtime = runtime();
    let id = "ct_late_verdict_consult_gone";
    let attempt_id = late_verdict_candidate(&runtime, id);
    let attempt = runtime.store.get_llm_attempt(&attempt_id).unwrap().unwrap();
    // The candidate page joins the consult, so a vanished consult can only meet a
    // listed candidate in a race; probe the listed record after removing the
    // consult underneath it. Foreign keys are switched off on this connection so
    // the attempt row survives the delete.
    let connection =
        rusqlite::Connection::open(runtime.core_ctx.project_root.join("store.db")).unwrap();
    connection
        .execute_batch("PRAGMA foreign_keys = OFF")
        .unwrap();
    connection
        .execute(
            "DELETE FROM consult WHERE consult_id=?1",
            rusqlite::params![id],
        )
        .unwrap();
    assert!(runtime.store.get_consult(id).unwrap().is_none());
    let consumer = crate::runtime_tests::runner::llm_runner_consumer::plan_consumer_for_test(false);

    assert!(
        !runtime
            .campaign
            .recover_late_verdict(runtime.campaign_ports(), &consumer, &attempt, now_ms())
            .await
    );

    assert_eq!(
        late_recovery_state(&runtime, &attempt_id),
        (Some("consult_missing".to_owned()), 0)
    );
}

// Unreadable fire readiness is neither "ready" nor "incomplete". Every place that
// gates a drive on it reports the failure instead of skipping silently, and the
// recovery page no longer runs fire completion on a consult it could not read.
#[tokio::test]
async fn fire_readiness_read_failures_are_reported_before_skipping() {
    let runtime = runtime();
    let id = "ct_fire_readiness_unreadable";
    let consult = create_runtime_consult(&runtime, id, &[]);
    let panel = PanelRoundInput {
        consult_id: consult.consult_id.clone(),
        round: 0,
        panel_json: json!([{"routeKey": "mock/member", "promptParams": {}}]).to_string(),
        runner_up_json: "[]".to_owned(),
        admission_snapshot_ref: "test".to_owned(),
        shortfall_json: None,
        selection_meta_json: None,
    };
    runtime
        .store
        .enter_fanout(
            ConsultPhase::Classify,
            consult.phase_epoch,
            &panel,
            now_ms(),
        )
        .unwrap();
    // A due attempt puts the consult on the due lane as well as the consult page.
    runtime
        .store
        .prepare_llm_attempt(
            &PrepareLlmAttemptInput {
                attempt_id: "attempt-fire-readiness-unreadable".to_owned(),
                consult_id: consult.consult_id.clone(),
                phase: ConsultPhase::Fanout,
                round: 0,
                subject_key: "slot0:mock/member".to_owned(),
                attempt_n: 1,
                input_evidence_watermark: 0,
                payload_digest: payload_digest("{}").unwrap(),
                send_payload_json: "{}".to_owned(),
                registry_context_json: None,
                session_id: "session-fire-readiness-unreadable".to_owned(),
                send_id: "send-fire-readiness-unreadable".to_owned(),
                next_action_at: now_ms(),
            },
            now_ms(),
        )
        .unwrap();
    // Readiness and fire completion both consult the draft snapshot table; hiding
    // it makes both fail while the consult row itself stays readable.
    rusqlite::Connection::open(runtime.core_ctx.project_root.join("store.db"))
        .unwrap()
        .execute_batch("ALTER TABLE spec_draft_snapshot RENAME TO spec_draft_snapshot_hidden")
        .unwrap();
    assert!(runtime.store.consult_fire_ready(id).is_err());
    assert!(runtime.store.get_consult(id).unwrap().is_some());
    take_unknown_consult_reads_for_test();

    runtime
        .campaign
        .run_consult_recovery(runtime.owned_campaign_ports())
        .await;

    let reads = take_unknown_consult_reads_for_test();
    assert!(
        reads.contains(&("fire creation".to_owned(), id.to_owned())),
        "the due lane must report its failed fire check: {reads:?}"
    );
    assert!(
        reads.contains(&("fire readiness".to_owned(), id.to_owned())),
        "the consult page must report its failed readiness read: {reads:?}"
    );

    runtime
        .campaign
        .drive_consult(runtime.owned_campaign_ports(), id)
        .await;

    assert_eq!(
        take_unknown_consult_reads_for_test(),
        vec![("fire readiness".to_owned(), id.to_owned())],
        "the drive gate must report its failed readiness read"
    );
    assert_eq!(
        runtime.store.get_consult(id).unwrap().unwrap().phase,
        LifecyclePhase::Fanout,
        "an unreadable readiness must not let the drive run"
    );
}

#[test]
fn malformed_need_more_context_requests_are_schema_rejections() {
    let verdicts = [
        prefrontal_core::consult::MemberVerdictRecord {
            round: 0,
            member_key: "missing-container".to_owned(),
            attempt_id: "a".to_owned(),
            verdict_json: json!({
                "verdict_status": "need_more_context",
                "requests": {}
            })
            .to_string(),
            based_on: 0,
            ingest_flags_json: "{}".to_owned(),
        },
        prefrontal_core::consult::MemberVerdictRecord {
            round: 0,
            member_key: "bad-range".to_owned(),
            attempt_id: "b".to_owned(),
            verdict_json: json!({
                "verdict_status": "need_more_context",
                "requests": [{
                    "type": "read",
                    "target": "src/lib.rs:not-a-range",
                    "priority": "useful"
                }]
            })
            .to_string(),
            based_on: 0,
            ingest_flags_json: "{}".to_owned(),
        },
    ];
    let refs = verdicts.iter().collect::<Vec<_>>();

    let (requests, rejections) = validated_member_request_inputs(&refs);

    assert!(requests.is_empty());
    assert!(rejections.iter().any(|rejection| {
        rejection["member"] == "missing-container"
            && rejection["reason"]
                .as_str()
                .is_some_and(|reason| reason.contains("non-empty requests array"))
    }));
    assert!(rejections.iter().any(|rejection| {
        rejection["member"] == "bad-range"
            && rejection["reason"]
                .as_str()
                .is_some_and(|reason| reason.contains("start line"))
    }));
}

#[tokio::test]
async fn malformed_need_more_context_does_not_enter_an_empty_merge() {
    let runtime = runtime();
    let consult = create_runtime_consult(&runtime, "ct-empty-merge", &[]);
    let plan = json!({
        "schema": 1,
        "class": "EVALUATE",
        "evidence_mode": "shared",
        "execution_mode": "vocabulary-restricted",
        "panel_spec": {"size": 1, "diversity": "none"},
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
    let member = json!({"routeKey": "mock/member", "promptParams": {}});
    runtime
        .store
        .enter_fanout(
            ConsultPhase::Classify,
            consult.phase_epoch,
            &PanelRoundInput {
                consult_id: consult.consult_id.clone(),
                round: 0,
                panel_json: json!([member.clone()]).to_string(),
                runner_up_json: "[]".to_owned(),
                admission_snapshot_ref: "test".to_owned(),
                shortfall_json: None,
                selection_meta_json: None,
            },
            now_ms(),
        )
        .unwrap();
    let attempt = PrepareLlmAttemptInput {
        attempt_id: "attempt-empty-merge".to_owned(),
        consult_id: consult.consult_id.clone(),
        phase: ConsultPhase::Fanout,
        round: 0,
        subject_key: "slot0:mock/member".to_owned(),
        attempt_n: 1,
        input_evidence_watermark: 0,
        payload_digest: payload_digest("{}").unwrap(),
        send_payload_json: "{}".to_owned(),
        registry_context_json: Some(json!({"slot": 0, "member": member}).to_string()),
        session_id: "session-empty-merge".to_owned(),
        send_id: "send-empty-merge".to_owned(),
        next_action_at: now_ms(),
    };
    runtime
        .store
        .prepare_llm_attempt(&attempt, now_ms())
        .unwrap();
    runtime
        .store
        .transition_llm_attempt(
            &attempt.attempt_id,
            prefrontal_core::consult::AttemptTrigger::SendAcknowledged,
            now_ms(),
        )
        .unwrap();
    runtime
        .store
        .record_member_verdict(
            &attempt.attempt_id,
            &attempt.subject_key,
            &json!({
                "member_id": "mock/member",
                "round": 0,
                "verdict_status": "need_more_context",
                "based_on": "P0",
                "basis_watermark": 0,
                "claims": [],
                "residual_gaps": [],
                "narrative": "Need a valid request.",
                "requests": {}
            })
            .to_string(),
            "{}",
            now_ms(),
        )
        .unwrap();
    let snapshot = runtime
        .store
        .get_consult_snapshot(&consult.consult_id)
        .unwrap()
        .unwrap();

    assert!(runtime
        .campaign
        .drive_consult_fanout(runtime.owned_campaign_ports(), &snapshot)
        .await
        .unwrap());

    let stored = runtime
        .store
        .get_consult(&consult.consult_id)
        .unwrap()
        .unwrap();
    assert_eq!(stored.phase, LifecyclePhase::Synthesize);
    assert!(runtime
        .store
        .get_merge_round(&consult.consult_id, 0)
        .unwrap()
        .is_none());
}

#[tokio::test]
async fn partition_members_receive_parent_panel_context_in_every_prompt() {
    use prefrontal_core::consult::splitter::{
        split_partition_scope_with_background, PartitionBackground, PartitionFileInput,
        PartitionFileStatus, PartitionScope, PartitionTunables, SplitterDecision, SplitterInput,
    };
    let runtime = runtime();
    let id = "ct-partition-caller-context";
    create_runtime_consult(&runtime, id, &[]);
    let context = "First review findings:\nD1: skipped notice-owed read loses a change.\nD2: old floor misplaces the boundary.\nD3: older reads overtake newer reads.\nD4: version set after awaits.\nD5: returning loses a change.";
    let connection = rusqlite::Connection::open(&runtime.core_ctx.sqlite_path).unwrap();
    let plan = json!({"schema": 1, "class": "AUDIT", "evidence_mode": "shared",
            "execution_mode": "vocabulary-restricted", "gather": false,
            "panel_spec": {"size": 2, "iq_floor": 0, "diversity": "family", "class": "AUDIT"}});
    let qualified = json!({"requestedPlan": plan, "executedPlan": plan,
            "requestedPanelOfOne": false, "clamps": []})
    .to_string();
    connection
        .execute(
            "UPDATE consult SET panel_context=?2,classified_plan_json=?3 WHERE consult_id=?1",
            rusqlite::params![id, context, qualified],
        )
        .unwrap();
    let qualified: Value = serde_json::from_str(&qualified).unwrap();
    connection.execute("INSERT INTO classify_attempt (consult_id,plan_json,failure_json,applied_default,attempt_id,created_at) VALUES (?1,?2,NULL,0,?3,?4)",
            rusqlite::params![id, qualified["executedPlan"].to_string(), format!("classify-{id}"), now_ms()]).unwrap();
    let paths = vec!["src/one.swift".to_string(), "src/two.swift".to_string()];
    let SplitterDecision::Promoted(plan) = split_partition_scope_with_background(
        &SplitterInput {
            scope: PartitionScope::FileList {
                paths: paths.clone(),
            },
            files: paths
                .iter()
                .map(|path| PartitionFileInput {
                    path: path.clone(),
                    status: PartitionFileStatus::Modified,
                    estimated_input_tokens: 80,
                    content_identity: format!("blob:{path}"),
                })
                .collect(),
            changed_file_edges: Vec::new(),
            path_families: Vec::new(),
            must_links: Vec::new(),
            smallest_usable_capacity_tokens: 100,
            tunables: PartitionTunables {
                partition_threshold: 0.5,
                max_partitions: 2,
                max_files_per_partition: 1,
                max_estimated_input_tokens: 100,
            },
        },
        Some(PartitionBackground {
            files: vec!["appendix.md".into()],
            estimated_input_tokens: 10,
        }),
    )
    .unwrap() else {
        panic!("fixture must promote")
    };
    assert_eq!(plan.partitions.len(), 2);
    runtime
        .store
        .record_partition_planning_decision(
            id,
            &PartitionPlanningDecision::Promoted { plan: plan.clone() },
            now_ms(),
        )
        .unwrap();
    runtime
        .store
        .promote_to_partition_parent(id, 0, now_ms())
        .unwrap();
    let parent = runtime.store.get_consult_snapshot(id).unwrap().unwrap();
    let envelope =
        seeded_envelope_from_plan_view(parent.plan_view.as_ref().unwrap(), &plan.plan_digest)
            .unwrap();
    let members: Vec<Option<PanelMember>> = serde_json::from_value(json!([
        {"routeKey": "mock/member", "promptParams": {}},
        {"routeKey": "mock/alternate", "promptParams": {}},
    ]))
    .unwrap();
    let mut prompts_checked = 0;
    for partition in &plan.partitions {
        let PartitionCreateOutcome::Created(child) = runtime
            .store
            .create_partition_child(
                &CreatePartitionChildInput {
                    parent_consult_id: id.into(),
                    partition_id: partition.partition_id,
                    generation: partition.generation,
                    envelope: envelope.clone(),
                },
                now_ms(),
            )
            .unwrap()
        else {
            panic!("fixture child must be new")
        };
        let panel = PanelRoundInput {
            consult_id: child.consult.consult_id.clone(),
            round: 0,
            panel_json: serde_json::to_string(&members).unwrap(),
            runner_up_json: "[]".into(),
            admission_snapshot_ref: "context-test".into(),
            shortfall_json: None,
            selection_meta_json: None,
        };
        assert!(matches!(
            runtime
                .store
                .enter_fanout(
                    ConsultPhase::Gather,
                    child.consult.phase_epoch,
                    &panel,
                    now_ms()
                )
                .unwrap(),
            ConsultCasOutcome::Applied { .. }
        ));
        let snapshot = runtime
            .store
            .get_consult_snapshot(&child.consult.consult_id)
            .unwrap()
            .unwrap();
        for (slot, member) in members.iter().enumerate() {
            let attempt = runtime
                .campaign
                .prepare_member_attempt(
                    runtime.owned_campaign_ports(),
                    &snapshot,
                    slot,
                    member.as_ref().unwrap(),
                    None,
                    1,
                    true,
                )
                .await
                .unwrap();
            let payload: Value = serde_json::from_str(&attempt.send_payload_json).unwrap();
            let prompt = payload["prompt"].as_str().unwrap();
            let part = prompt.split("\n\n").next().unwrap();
            assert!(part.contains(&format!(
                "split into 2 parts, each with its own reviewers. You have part {}.",
                partition.partition_id
            )));
            assert!(part.contains(&partition.file_fence[0]));
            assert!(part.contains("appendix.md"));
            assert!(paths
                .iter()
                .filter(|path| !partition.file_fence.contains(path))
                .all(|path| !part.contains(path)));
            assert!(
                prompt.contains(context),
                "partition {} seat {slot} is missing caller context",
                partition.partition_id
            );
            prompts_checked += 1;
        }
    }
    assert_eq!(prompts_checked, 4);
}

/// Partition planning resolves the prompt's commits and sizes its range
/// with blocking Git, so it must not hold the async worker that drives the
/// consult. On a single-worker runtime, the planner waits for a task that can
/// only run while that worker is free; planning inline on the worker would
/// starve the task and the handshake would never complete.
#[tokio::test(flavor = "current_thread")]
async fn partition_planning_leaves_the_async_worker_free() {
    let recorder = Arc::new(FakeRouteCooldownRecorder::default());
    *recorder.panel_select_result.lock().unwrap() =
        Some(Ok(crate::routing_cooldown::RouteSelectPanelResult {
            members: vec![PanelMember {
                seat_variant: None,
                route_key: "mock/member".into(),
                prompt_params: json!({}),
                family: None,
                temperature: None,
                max_output_tokens: Some(32_000),
                context_window: Some(128_000),
            }],
            runner_up: Vec::new(),
            shortfall: None,
            policy: None,
            decision_id: "partition-planning-panel".into(),
        }));
    let runtime = runtime_with_cooldown_recorder(recorder as Arc<dyn RouteCooldownRecorder>);
    let id = "ct-partition-planning-off-worker";
    create_runtime_consult(&runtime, id, &[]);
    let plan = json!({"schema": 1, "class": "AUDIT", "evidence_mode": "shared",
            "execution_mode": "vocabulary-restricted", "gather": false,
            "panel_spec": {"size": 2, "iq_floor": 0, "diversity": "family", "class": "AUDIT"}});
    let qualified = json!({"requestedPlan": plan, "executedPlan": plan,
            "requestedPanelOfOne": false, "clamps": []})
    .to_string();
    let connection = rusqlite::Connection::open(&runtime.core_ctx.sqlite_path).unwrap();
    connection
        .execute(
            "UPDATE consult SET classified_plan_json=?2 WHERE consult_id=?1",
            rusqlite::params![id, qualified],
        )
        .unwrap();
    let qualified: Value = serde_json::from_str(&qualified).unwrap();
    connection.execute("INSERT INTO classify_attempt (consult_id,plan_json,failure_json,applied_default,attempt_id,created_at) VALUES (?1,?2,NULL,0,?3,?4)",
            rusqlite::params![id, qualified["executedPlan"].to_string(), format!("classify-{id}"), now_ms()]).unwrap();

    let (entered_tx, entered_rx) = tokio::sync::oneshot::channel::<()>();
    let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
    let released = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let planner_released = Arc::clone(&released);
    set_partition_planning_hook_for_test(
        id,
        Box::new(move || {
            let _ = entered_tx.send(());
            // The bound only ends a starved run; the assertion below is about
            // whether the release arrived, not how long it took.
            let arrived = release_rx
                .recv_timeout(std::time::Duration::from_secs(30))
                .is_ok();
            planner_released.store(arrived, std::sync::atomic::Ordering::SeqCst);
        }),
    );
    let responder = tokio::spawn(async move {
        if entered_rx.await.is_ok() {
            let _ = release_tx.send(());
        }
    });

    let snapshot = runtime.store.get_consult_snapshot(id).unwrap().unwrap();
    let outcome = runtime
        .campaign
        .maybe_promote_partition_parent(runtime.campaign_ports(), &snapshot)
        .await
        .unwrap();
    responder.await.unwrap();

    assert!(
        released.load(std::sync::atomic::Ordering::SeqCst),
        "partition planning blocked the async worker, so the task releasing it never ran"
    );
    // The unscoped prompt still plans and records a whole-consult decision.
    assert_eq!(outcome, None);
    assert!(matches!(
        runtime
            .store
            .get_partition_planning_decision(id)
            .unwrap()
            .map(|record| record.decision),
        Some(PartitionPlanningDecision::Monolithic { .. })
    ));
}

fn artifact_synthesis(snapshot: &mut ConsultSnapshot, marker: &str) {
    snapshot.synthesis_result = Some(prefrontal_core::consult::SynthesisResultRecord {
        attempt_id: format!("synthesis-{marker}"),
        result_json: json!({"narrative": marker, "header": {"marker": marker}}).to_string(),
        mechanical: true,
    });
}

/// The report path is a fact of the consult. A consult whose caller has no
/// inbox target posts no notice, and get_consult still reports where its
/// report was published.
#[tokio::test]
async fn a_finished_consult_without_an_inbox_notice_still_reports_its_output_path() {
    let runtime = runtime();
    let consult = create_runtime_consult(&runtime, "ct-path-without-notice", &[]);
    let mut snapshot = runtime
        .store
        .get_consult_snapshot(&consult.consult_id)
        .unwrap()
        .unwrap();
    artifact_synthesis(&mut snapshot, "published report");
    assert!(matches!(
        runtime
            .campaign
            .terminalize_consult(
                runtime.owned_campaign_ports(),
                &snapshot,
                ConsultPhase::Failed,
                "finished",
                None
            )
            .await
            .unwrap(),
        ConsultCasOutcome::Applied { .. }
    ));
    assert!(
        crate::inbox::family_a::notice_for_tests(
            &runtime.store,
            "consult_completion",
            "consult_id",
            &consult.consult_id
        )
        .is_none(),
        "the fixture caller has no inbox target, so no notice was posted"
    );
    let report = consult_output_directory(&snapshot.consult.caller_directory, &consult.consult_id)
        .join(format!("consult-{}.md", consult.consult_id));
    let detail = runtime
        .campaign
        .consult_runtime_consult_get_query_seam(
            runtime.campaign_ports(),
            json!({"consultId": consult.consult_id}),
        )
        .unwrap();
    assert_eq!(detail["outputPath"].as_str(), report.to_str(), "{detail}");
    assert!(std::fs::read_to_string(&report)
        .unwrap()
        .contains("published report"));
}

#[tokio::test]
async fn terminalization_loser_preserves_winning_report_and_diagnostics() {
    let runtime = runtime();
    runtime
        .store
        .register_inbox_test_heads_for_parents()
        .unwrap();
    let consult = create_runtime_consult(&runtime, "ct-artifact-race", &[]);
    let mut snapshot = runtime
        .store
        .get_consult_snapshot(&consult.consult_id)
        .unwrap()
        .unwrap();
    artifact_synthesis(&mut snapshot, "winning report");
    assert!(matches!(
        runtime
            .campaign
            .terminalize_consult(
                runtime.owned_campaign_ports(),
                &snapshot,
                ConsultPhase::Failed,
                "winner",
                None
            )
            .await
            .unwrap(),
        ConsultCasOutcome::Applied { .. }
    ));
    let directory =
        consult_output_directory(&snapshot.consult.caller_directory, &consult.consult_id);
    let report = directory.join(format!("consult-{}.md", consult.consult_id));
    let diagnostics = report.with_extension("diagnostics.json");
    let winning_report = std::fs::read(&report).unwrap();
    let winning_diagnostics = std::fs::read(&diagnostics).unwrap();
    assert!(String::from_utf8_lossy(&winning_report).contains("winning report"));
    assert!(String::from_utf8_lossy(&winning_diagnostics).contains("winning report"));
    let intent_id = format!("notify-consult-{}", consult.consult_id);
    let winning_intent =
        crate::inbox::family_a::legacy_notice_payload_for_tests(&runtime.store, &intent_id)
            .unwrap()
            .payload_json;
    let payload: Value = serde_json::from_str(&winning_intent).unwrap();
    assert_eq!(payload["path"].as_str(), report.to_str());

    // A retained snapshot models the loser resuming after another terminalizer committed.
    artifact_synthesis(&mut snapshot, "losing report");
    assert_eq!(
        runtime
            .campaign
            .terminalize_consult(
                runtime.owned_campaign_ports(),
                &snapshot,
                ConsultPhase::Failed,
                "loser",
                None
            )
            .await
            .unwrap(),
        ConsultCasOutcome::Lost
    );
    assert_eq!(std::fs::read(report).unwrap(), winning_report);
    assert_eq!(std::fs::read(diagnostics).unwrap(), winning_diagnostics);
    assert_eq!(
        crate::inbox::family_a::legacy_notice_payload_for_tests(&runtime.store, &intent_id)
            .unwrap()
            .payload_json,
        winning_intent
    );
    assert_eq!(
        std::fs::read_dir(directory).unwrap().count(),
        2,
        "staging directories must be cleaned up"
    );
}

#[tokio::test]
async fn partition_child_terminalization_loser_preserves_winning_artifact() {
    let runtime = runtime();
    let mut snapshot = artifact_child(&runtime, "ct-child-artifact-race");
    artifact_synthesis(&mut snapshot, "winning child report");
    assert!(matches!(
        runtime
            .campaign
            .terminalize_consult(
                runtime.owned_campaign_ports(),
                &snapshot,
                ConsultPhase::Failed,
                "winner",
                None
            )
            .await
            .unwrap(),
        ConsultCasOutcome::Applied { .. }
    ));
    let directory = consult_output_directory(
        &snapshot.consult.caller_directory,
        &snapshot.consult.consult_id,
    );
    let report = directory.join(format!("consult-{}.md", snapshot.consult.consult_id));
    let diagnostics = report.with_extension("diagnostics.json");
    let winning_report = std::fs::read(&report).unwrap();
    let winning_diagnostics = std::fs::read(&diagnostics).unwrap();

    artifact_synthesis(&mut snapshot, "losing child report");
    assert_eq!(
        runtime
            .campaign
            .terminalize_consult(
                runtime.owned_campaign_ports(),
                &snapshot,
                ConsultPhase::Failed,
                "loser",
                None
            )
            .await
            .unwrap(),
        ConsultCasOutcome::Lost
    );
    // The cascade uses this same silent terminalizer with its cancellation result.
    assert_eq!(
        runtime
            .campaign
            .terminalize_partition_child(
                runtime.campaign_ports(),
                &snapshot,
                ConsultPhase::Failed,
                "canceled",
                &json!({"parent_canceled": true}),
                now_ms()
            )
            .await
            .unwrap(),
        ConsultCasOutcome::Lost
    );
    assert_eq!(std::fs::read(report).unwrap(), winning_report);
    assert_eq!(std::fs::read(diagnostics).unwrap(), winning_diagnostics);
    assert!(crate::inbox::family_a::legacy_notice_payload_for_tests(
        &runtime.store,
        &format!("notify-consult-{}", snapshot.consult.consult_id)
    )
    .is_none());
}

#[tokio::test]
async fn partition_child_artifact_failures_are_logged_without_notifying() {
    struct ArtifactLog(Arc<std::sync::Mutex<Vec<String>>>);
    impl tracing::Subscriber for ArtifactLog {
        fn enabled(&self, _: &tracing::Metadata<'_>) -> bool {
            true
        }
        fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id {
            tracing::span::Id::from_u64(1)
        }
        fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}
        fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}
        fn enter(&self, _: &tracing::span::Id) {}
        fn exit(&self, _: &tracing::span::Id) {}
        fn event(&self, event: &tracing::Event<'_>) {
            if event.metadata().name() != "consult_artifact_write_failed" {
                return;
            }
            struct Fields(String);
            impl tracing::field::Visit for Fields {
                fn record_debug(
                    &mut self,
                    field: &tracing::field::Field,
                    value: &dyn std::fmt::Debug,
                ) {
                    use std::fmt::Write;
                    write!(self.0, " {}={value:?}", field.name()).unwrap();
                }
            }
            let mut fields = Fields(String::new());
            event.record(&mut fields);
            self.0.lock().unwrap().push(fields.0);
        }
    }
    for cascade in [false, true] {
        let runtime = runtime();
        let snapshot = artifact_child(&runtime, "ct-child-artifact-error");
        let blocked = runtime
            .core_ctx
            .project_root
            .join(".cortexkit/prefrontal/task-outputs");
        std::fs::create_dir_all(blocked.parent().unwrap()).unwrap();
        std::fs::write(&blocked, "not a directory").unwrap();
        let events = Arc::new(std::sync::Mutex::new(Vec::new()));
        let _capture = tracing::subscriber::set_default(ArtifactLog(events.clone()));
        if cascade {
            runtime
                .campaign
                .cascade_cancel_partition_children(
                    runtime.campaign_ports(),
                    "ct-child-artifact-error",
                )
                .await;
        } else {
            assert!(matches!(
                runtime
                    .campaign
                    .terminalize_consult(
                        runtime.owned_campaign_ports(),
                        &snapshot,
                        ConsultPhase::Failed,
                        "test_failure",
                        None
                    )
                    .await
                    .unwrap(),
                ConsultCasOutcome::Applied { .. }
            ));
        }
        let terminal = runtime
            .store
            .get_consult(&snapshot.consult.consult_id)
            .unwrap()
            .unwrap();
        assert_eq!(terminal.phase, LifecyclePhase::Failed);
        assert!(crate::inbox::family_a::legacy_notice_payload_for_tests(
            &runtime.store,
            &format!("notify-consult-{}", snapshot.consult.consult_id)
        )
        .is_none());
        let events = events.lock().unwrap();
        assert_eq!(
            events.len(),
            1,
            "a silent child must log its lost artifact (cascade={cascade})"
        );
        assert!(
            events[0].contains(&snapshot.consult.consult_id),
            "{}",
            events[0]
        );
        assert!(
            events[0].contains("create consult output directory"),
            "{}",
            events[0]
        );
    }
}

#[tokio::test]
async fn terminalization_wake_stands_in_for_an_unwritten_artifact_in_plain_text() {
    let runtime = runtime();
    runtime
        .store
        .register_inbox_test_heads_for_parents()
        .unwrap();
    let consult = create_runtime_consult(&runtime, "ct-inline-terminal", &[]);
    let plan = json!({
        "schema": 1,
        "class": "EVALUATE",
        "evidence_mode": "shared",
        "execution_mode": "vocabulary-restricted",
        "panel_spec": {"size": 1, "diversity": "none"},
        "gather": false,
    });
    let classify = PrepareLlmAttemptInput {
        attempt_id: "attempt-inline-terminal-classify".to_owned(),
        consult_id: consult.consult_id.clone(),
        phase: ConsultPhase::Classify,
        round: -1,
        subject_key: "classifier".to_owned(),
        attempt_n: 1,
        input_evidence_watermark: 0,
        payload_digest: payload_digest("{}").unwrap(),
        send_payload_json: "{}".to_owned(),
        registry_context_json: None,
        session_id: "session-inline-terminal-classify".to_owned(),
        send_id: "send-inline-terminal-classify".to_owned(),
        next_action_at: now_ms(),
    };
    runtime
        .store
        .prepare_llm_attempt(&classify, now_ms())
        .unwrap();
    runtime
        .store
        .transition_llm_attempt(
            &classify.attempt_id,
            prefrontal_core::consult::AttemptTrigger::SendAcknowledged,
            now_ms(),
        )
        .unwrap();
    runtime
        .store
        .record_classify_result(
            &classify.attempt_id,
            Some(&plan.to_string()),
            None,
            false,
            now_ms(),
        )
        .unwrap();
    runtime
        .store
        .record_executable_plan(
            &consult.consult_id,
            consult.phase_epoch,
            &plan.to_string(),
            now_ms(),
        )
        .unwrap();
    let blocked = runtime
        .core_ctx
        .project_root
        .join(".cortexkit/prefrontal/task-outputs");
    std::fs::create_dir_all(blocked.parent().unwrap()).unwrap();
    std::fs::write(&blocked, "not a directory").unwrap();
    let snapshot = runtime
        .store
        .get_consult_snapshot(&consult.consult_id)
        .unwrap()
        .unwrap();

    runtime
        .campaign
        .terminalize_consult(
            runtime.owned_campaign_ports(),
            &snapshot,
            ConsultPhase::Failed,
            "test_failure",
            None,
        )
        .await
        .unwrap();

    let terminal = runtime
        .store
        .get_consult(&consult.consult_id)
        .unwrap()
        .unwrap();
    assert_eq!(terminal.phase, LifecyclePhase::Failed);
    let intent = crate::inbox::family_a::legacy_notice_payload_for_tests(
        &runtime.store,
        "notify-consult-ct-inline-terminal",
    )
    .unwrap();
    let payload: Value = serde_json::from_str(&intent.payload_json).unwrap();
    assert!(payload["artifact_write_error"]
        .as_str()
        .is_some_and(|error| error.contains("create consult output directory")));
    // With no artifact file the wake is the only copy of the result, so it
    // says the file is missing and why, gives what a head acts on as plain
    // lines, and names what was not kept. It never inlines the serialized
    // result: an agent reads this text. The happy path (artifact written)
    // carries only the short digest, which the companion test below pins.
    let text = payload["parts"][0]["text"].as_str().unwrap_or_default();
    assert!(
        text.contains("The output file could not be written (create consult output directory"),
        "the wake names the missing file and the write error: {text}"
    );
    assert!(
        text.contains("Not kept anywhere: the diagnostics appendix"),
        "the wake names what was lost: {text}"
    );
    assert!(
        text.contains("ended in phase failed (test_failure)"),
        "the wake keeps the phase and terminal reason: {text}"
    );
    assert!(
        !text.contains("{\""),
        "no serialized JSON in the wake: {text}"
    );
    assert!(
        !text.contains("\"header\""),
        "no result header in the wake: {text}"
    );
}

// The unwritten-artifact fallback gives what a head acts on as lines: a
// failure's what-failed and what-to-fix, or a verdict's prose, and names
// what was not kept. No shape is written as serialized JSON.
#[test]
fn unpublished_consult_result_renders_failures_and_verdicts_as_lines() {
    let failure = render_unpublished_consult_result(
        &json!({
            "failure": {
                "code": "evidence_starved",
                "what_failed": "Round-zero gathering produced zero evidence units.",
                "what_to_fix": "Repair the gatherer error.",
                "how_to_refire": "Refire the consult.",
                "provider_error": { "code": "gather_completed_empty" }
            }
        }),
        Some("create consult output directory: Not a directory"),
    );
    assert_eq!(
            failure,
            [
                "The output file could not be written (create consult output directory: Not a directory), so this wake is the only copy of the result.",
                "What failed: Round-zero gathering produced zero evidence units.",
                "What to fix: Repair the gatherer error.",
                "Not kept anywhere: the diagnostics appendix (panel matrix, evidence references, attempt records). athena(action=\"show\") shows the consult's recorded progress.",
            ]
            .join("\n")
        );

    let verdict = render_unpublished_consult_result(
        &json!({
            "header": { "selectionMeta": { "seatedVariants": [{ "routeKey": "a/b" }] } },
            "narrative": "The driver is sound.",
            "verdicts": [],
            "matrix": { "rows": [1, 2, 3] }
        }),
        None,
    );
    assert!(
        verdict.contains("## Synthesis\n\nThe driver is sound."),
        "{verdict}"
    );
    assert!(verdict.contains("Panel: a/b"), "{verdict}");
    assert!(!verdict.contains("{\""), "no serialized JSON: {verdict}");
    assert!(!verdict.contains("rows"), "diagnostics stay out: {verdict}");

    let degraded = render_unpublished_consult_result(
        &json!({ "degraded": true, "terminal_reason": "x", "recovery_error": "store gone" }),
        None,
    );
    assert!(
        degraded.contains("Recovery error: store gone"),
        "{degraded}"
    );
    assert!(!degraded.contains("{\""), "no serialized JSON: {degraded}");
}

#[tokio::test]
async fn consult_completion_wake_carries_digest_not_the_result_header() {
    let runtime = runtime();
    runtime
        .store
        .register_inbox_test_heads_for_parents()
        .unwrap();
    let consult = create_runtime_consult(&runtime, "ct-digest-wake", &[]);
    let plan = json!({
        "schema": 1, "class": "EVALUATE", "evidence_mode": "shared",
        "execution_mode": "vocabulary-restricted",
        "panel_spec": { "size": 1, "iq_floor": 30, "diversity": "none", "class": "mixed" },
        "gather": false
    });
    // The terminal result builder reads the requested plan from the classify
    // outcome, so terminalizing needs a settled classify attempt on record.
    let classify = PrepareLlmAttemptInput {
        attempt_id: "attempt-digest-wake-classify".to_owned(),
        consult_id: consult.consult_id.clone(),
        phase: ConsultPhase::Classify,
        round: -1,
        subject_key: "classifier".to_owned(),
        attempt_n: 1,
        input_evidence_watermark: 0,
        payload_digest: payload_digest("{}").unwrap(),
        send_payload_json: "{}".to_owned(),
        registry_context_json: None,
        session_id: "session-digest-wake-classify".to_owned(),
        send_id: "send-digest-wake-classify".to_owned(),
        next_action_at: now_ms(),
    };
    runtime
        .store
        .prepare_llm_attempt(&classify, now_ms())
        .unwrap();
    runtime
        .store
        .transition_llm_attempt(
            &classify.attempt_id,
            prefrontal_core::consult::AttemptTrigger::SendAcknowledged,
            now_ms(),
        )
        .unwrap();
    runtime
        .store
        .record_classify_result(
            &classify.attempt_id,
            Some(&plan.to_string()),
            None,
            false,
            now_ms(),
        )
        .unwrap();
    runtime
        .store
        .record_executable_plan(
            &consult.consult_id,
            consult.phase_epoch,
            &plan.to_string(),
            now_ms(),
        )
        .unwrap();
    let snapshot = runtime
        .store
        .get_consult_snapshot(&consult.consult_id)
        .unwrap()
        .unwrap();

    runtime
        .campaign
        .terminalize_consult(
            runtime.owned_campaign_ports(),
            &snapshot,
            ConsultPhase::Failed,
            "test_failure",
            None,
        )
        .await
        .unwrap();

    let (_, payload) = crate::inbox::family_a::notice_for_tests(
        &runtime.store,
        "consult_completion",
        "consult_id",
        "ct-digest-wake",
    )
    .unwrap();
    let text = payload["parts"][0]["text"].as_str().unwrap_or_default();
    assert!(text.contains("ended in phase failed"), "{text}");
    assert!(text.contains("Verdict: none banked"), "{text}");
    assert!(text.contains("Output: "), "{text}");
    // The raw header JSON must NOT ride in the wake: it lives in the output
    // file and the consult detail. Its signature keys are the tripwire.
    assert!(!text.contains("selectionMeta"), "{text}");
    assert!(!text.contains("requestedPlan"), "{text}");
    assert!(payload.get("inline_body").is_none());
}

#[tokio::test]
async fn consult_rate_limit_banner_records_cooldown_and_disables_same_route_retry() {
    let recorder = Arc::new(FakeRouteCooldownRecorder::default());
    let runtime = runtime_with_cooldown_recorder(recorder.clone());
    let consult = create_runtime_consult(&runtime, "ct-rate-limit-banner", &[]);
    let member = json!({"routeKey": "openai/gpt-5.6-sol", "promptParams": {}});
    runtime
        .store
        .enter_fanout(
            ConsultPhase::Classify,
            consult.phase_epoch,
            &PanelRoundInput {
                consult_id: consult.consult_id.clone(),
                round: 0,
                panel_json: json!([member.clone()]).to_string(),
                runner_up_json: "[]".to_owned(),
                admission_snapshot_ref: "test".to_owned(),
                shortfall_json: None,
                selection_meta_json: None,
            },
            now_ms(),
        )
        .unwrap();
    let attempt = PrepareLlmAttemptInput {
        attempt_id: "attempt-rate-limit-banner".to_owned(),
        consult_id: consult.consult_id,
        phase: ConsultPhase::Fanout,
        round: 0,
        subject_key: "slot0:openai/gpt-5.6-sol".to_owned(),
        attempt_n: 1,
        input_evidence_watermark: 0,
        payload_digest: payload_digest("{}").unwrap(),
        send_payload_json: "{}".to_owned(),
        registry_context_json: Some(json!({"member": member}).to_string()),
        session_id: "session-rate-limit-banner".to_owned(),
        send_id: "send-rate-limit-banner".to_owned(),
        next_action_at: now_ms(),
    };
    runtime
        .store
        .prepare_llm_attempt(&attempt, now_ms())
        .unwrap();
    runtime
        .store
        .transition_llm_attempt(
            &attempt.attempt_id,
            prefrontal_core::consult::AttemptTrigger::SendAcknowledged,
            now_ms(),
        )
        .unwrap();
    let stored = runtime
        .store
        .get_llm_attempt(&attempt.attempt_id)
        .unwrap()
        .unwrap();

    assert!(
        runtime
            .campaign
            .record_consult_cooldown(
                runtime.campaign_ports(),
                &stored,
                &json!({"provider_code": "provider_quota_error", "retry_after_secs": 7200}),
                now_ms()
            )
            .await
    );
    assert!(runtime.campaign.settle_rate_limited_consult_attempt(
        runtime.owned_campaign_ports(),
        &stored,
        now_ms()
    ));

    let calls = recorder.calls.lock().unwrap();
    assert_eq!(calls.len(), 1);
    assert_eq!(calls[0].route_key, "openai/gpt-5.6-sol");
    assert_eq!(calls[0].capacity_key, "openai/gpt-5.6-sol");
    assert!(!calls[0].provider_wide);
    drop(calls);
    assert_eq!(
        runtime
            .store
            .get_llm_attempt(&attempt.attempt_id)
            .unwrap()
            .unwrap()
            .state,
        LlmAttemptState::Dead
    );
}

mod output_ceiling_recovery {
    use crate::runtime_tests::consult_worktree::consult::{
        create_runtime_consult, evidence_source_fingerprint, json, now_ms,
        runtime_with_cooldown_recorder, Arc, ConsultPhase, ConsultSnapshot, EvidencePayload,
        EvidenceSource, EvidenceUnitDraft, FakeRouteCooldownRecorder, FenceOutcome, LifecyclePhase,
        LlmAttemptRecord, LlmAttemptState, LlmRunnerLineageRunState, LlmRunnerReadSnapshot,
        LlmRunnerStatusSnapshot, ManagerRuntime, PanelMember, PanelRoundInput, PathBuf,
        RouteCooldownRecorder, Value,
    };
    use prefrontal_campaign::consult::service_items::{
        consult_attempt_session_bind, ConsultProbeScript,
    };
    use prefrontal_core::consult::store::ConsultStore;

    fn fixture(id: &str, variant: &str, spares: Value) -> (Arc<ManagerRuntime>, LlmAttemptRecord) {
        fixture_with_delivery(id, variant, spares, true)
    }

    fn fixture_with_delivery(
        id: &str,
        variant: &str,
        spares: Value,
        deliver_survivor: bool,
    ) -> (Arc<ManagerRuntime>, LlmAttemptRecord) {
        let (rt, attempt, _) = fixture_with_recorder(id, variant, spares, deliver_survivor);
        (rt, attempt)
    }

    fn fixture_with_recorder(
        id: &str,
        variant: &str,
        spares: Value,
        deliver_survivor: bool,
    ) -> (
        Arc<ManagerRuntime>,
        LlmAttemptRecord,
        Arc<FakeRouteCooldownRecorder>,
    ) {
        fixture_with_drive_mode(id, variant, spares, deliver_survivor, false)
    }

    fn fixture_with_drive_mode(
        id: &str,
        variant: &str,
        spares: Value,
        deliver_survivor: bool,
        manual: bool,
    ) -> (
        Arc<ManagerRuntime>,
        LlmAttemptRecord,
        Arc<FakeRouteCooldownRecorder>,
    ) {
        let recorder = Arc::new(FakeRouteCooldownRecorder::default());
        let facts = ["medium", "high", "xhigh"]
            .into_iter()
            .map(|variant| {
                let mut fact = crate::runtime_tests::consult_worktree::consult::panel_test_fact();
                fact.provider_id = "anthropic".into();
                fact.model_id = "claude-opus-5-5".into();
                fact.variant = Some(variant.into());
                fact
            })
            .collect();
        *recorder.live_panel_facts.lock().unwrap() = Some(facts);
        recorder
            .cooled_routes
            .lock()
            .unwrap()
            .insert("mock/cooled".into());
        let rt =
            runtime_with_cooldown_recorder(Arc::clone(&recorder) as Arc<dyn RouteCooldownRecorder>);
        if manual {
            rt.campaign.consult.use_manual_drives_for_test();
        }
        let consult = create_runtime_consult(&rt, id, &[]);
        let evidence = EvidenceUnitDraft {
            payload: EvidencePayload::Include(prefrontal_core::evidence::types::IncludeEvidence {
                path: "ceiling-evidence.rs".into(),
                sha256: "frozen-source".into(),
                bytes: 32,
                text: "frozen evidence for ceiling retry".into(),
                truncated: false,
                placed_bytes: None,
            }),
            source: EvidenceSource {
                tool: "evidence.include".into(),
                args: json!({"path":"ceiling-evidence.rs"}),
            },
            gathered_at_git_head: String::new(),
            supersedes: vec![],
        };
        let unit_json = serde_json::to_string(&evidence).unwrap();
        rt.store
            .seed_include_evidence(
                id,
                &[prefrontal_core::consult::EvidenceDraft {
                    kind: "include".into(),
                    source_fingerprint: evidence_source_fingerprint(
                        &serde_json::from_str(&unit_json).unwrap(),
                    )
                    .unwrap(),
                    unit_json,
                }],
                now_ms(),
            )
            .unwrap();
        rt.store
            .record_executable_plan(
                id,
                consult.phase_epoch,
                &json!({
                    "schema":1, "class":"AUDIT", "evidence_mode":"shared",
                    "execution_mode":"vocabulary-restricted", "gather":false,
                    "panel_spec":{"size":2, "iq_floor":70, "diversity":"family", "class":"AUDIT"}
                })
                .to_string(),
                now_ms(),
            )
            .unwrap();
        let members: Vec<PanelMember> = serde_json::from_value(json!([
            {"routeKey":"anthropic/claude-opus-5-5", "family":"claude",
             "promptParams":{"variant":variant}, "contextWindow":1000000, "maxOutputTokens":128000},
            {"routeKey":"mock/member", "family":"survivor", "promptParams":{}}
        ]))
        .unwrap();
        rt.store
            .enter_fanout(
                ConsultPhase::Classify,
                consult.phase_epoch,
                &PanelRoundInput {
                    consult_id: id.into(),
                    round: 0,
                    panel_json: serde_json::to_string(&members).unwrap(),
                    runner_up_json: spares.to_string(),
                    admission_snapshot_ref: "ceiling-panel".into(),
                    shortfall_json: None,
                    selection_meta_json: None,
                },
                now_ms(),
            )
            .unwrap();
        let snapshot = rt.store.get_consult_snapshot(id).unwrap().unwrap();
        let attempt = futures_util::FutureExt::now_or_never(rt.campaign.prepare_member_attempt(
            rt.owned_campaign_ports(),
            &snapshot,
            0,
            &members[0],
            None,
            1,
            true,
        ))
        .expect("fixture catalog is ready")
        .unwrap();
        let survivor = futures_util::FutureExt::now_or_never(rt.campaign.prepare_member_attempt(
            rt.owned_campaign_ports(),
            &snapshot,
            1,
            &members[1],
            None,
            1,
            true,
        ))
        .expect("fixture catalog is ready")
        .unwrap();
        if deliver_survivor {
            reply(&rt, &survivor);
        } else {
            hit_ceiling(&rt, &survivor);
        }
        (rt, attempt, recorder)
    }

    /// Script the seat's own run as Broca reported the Gemini 4 Argon seat that
    /// spent its whole budget thinking: `run.result` carries the run's usage and an
    /// empty final message, while `run.status` carries the `length` finish reason
    /// and no usage at all.
    fn script_reasoning_only_exhaustion(rt: &ManagerRuntime, attempt: &LlmAttemptRecord) -> String {
        rt.store
            .transition_llm_attempt(
                &attempt.attempt_id,
                prefrontal_core::consult::AttemptTrigger::SendAcknowledged,
                now_ms(),
            )
            .unwrap();
        let caller = rt
            .store
            .get_consult(&attempt.consult_id)
            .unwrap()
            .unwrap()
            .caller_directory;
        let root = consult_attempt_session_bind(attempt, &caller);
        let run = crate::llm_runner_consumer::deterministic_run_id_for_send(
            Some(&root),
            &attempt.session_id,
            &attempt.send_id,
        );
        rt.campaign.consult_run_results_script.lock().unwrap().insert(run.clone(), crate::llm_runner_consumer::LlmRunnerRunResult {
                spend_limit: None,
                run_id: run.clone(), state: LlmRunnerLineageRunState::Completed, detail: None, context_ceiling: None,
                reason: None, error: None,
                final_message: Some(crate::llm_runner_consumer::LlmRunnerFinalMessage { ordinal: 2, mid: "m2".into(), text: String::new() }),
                structured_output: None,
                finish_member: None,
                usage: Some(json!({"steps": 1, "unreported_steps": 0, "input_tokens": 152650,
                    "output_tokens": 32768, "reasoning_tokens": 32765,
                    "by_model": [{"provider": "anthropic", "model": "claude-opus-5-5", "steps": 1, "unreported_steps": 0,
                        "input_tokens": 152650, "output_tokens": 32768, "reasoning_tokens": 32765}]})),
            });
        *rt.campaign.consult_probe_script.lock().unwrap() = Some(ConsultProbeScript {
            send_acknowledged: true,
            status: LlmRunnerStatusSnapshot {
                run_id: Some(run.clone()),
                state: Some(LlmRunnerLineageRunState::Completed),
                final_step_finish_reason: Some("length".into()),
                usage: None,
                ..Default::default()
            },
            read: LlmRunnerReadSnapshot {
                messages: Vec::new(),
                lineage_state: crate::llm_runner_consumer::LlmRunnerLineageState {
                    last_run_id: Some(run.clone()),
                    state: Some(LlmRunnerLineageRunState::Completed),
                    reason: None,
                    pause_reason: None,
                    error: None,
                    usage: None,
                },
            },
        });
        run
    }

    /// Broca serves the output limit in two places: `run.status` carries
    /// `final_step_finish_reason`, and `run.result` (llm-runner 0.7.48 and later)
    /// carries a `finish` member with the same meaning. A phase other than the
    /// fanout judges a reply too, so a cut reply must fail with the cut's own
    /// code there as well, in whichever place the runner reported it.
    fn cut_seat_reply(
        rt: &ManagerRuntime,
        attempt: &LlmAttemptRecord,
        in_status: bool,
        in_result: bool,
    ) -> String {
        rt.store
            .transition_llm_attempt(
                &attempt.attempt_id,
                prefrontal_core::consult::AttemptTrigger::SendAcknowledged,
                now_ms(),
            )
            .unwrap();
        let caller = rt
            .store
            .get_consult(&attempt.consult_id)
            .unwrap()
            .unwrap()
            .caller_directory;
        let root = consult_attempt_session_bind(attempt, &caller);
        let run = crate::llm_runner_consumer::deterministic_run_id_for_send(
            Some(&root),
            &attempt.session_id,
            &attempt.send_id,
        );
        rt.campaign
            .consult_run_results_script
            .lock()
            .unwrap()
            .insert(
                run.clone(),
                crate::llm_runner_consumer::LlmRunnerRunResult {
                    spend_limit: None,
                    run_id: run.clone(),
                    state: LlmRunnerLineageRunState::Completed,
                    detail: None,
                    context_ceiling: None,
                    reason: None,
                    error: None,
                    final_message: Some(crate::llm_runner_consumer::LlmRunnerFinalMessage {
                        ordinal: 2,
                        mid: "m2".into(),
                        text: String::new(),
                    }),
                    structured_output: None,
                    usage: Some(
                        json!({"steps": 1, "unreported_steps": 0, "input_tokens": 900,
                    "output_tokens": 64000, "reasoning_tokens": 63990}),
                    ),
                    finish_member: in_result.then(|| json!("length")),
                },
            );
        *rt.campaign.consult_probe_script.lock().unwrap() = Some(ConsultProbeScript {
            send_acknowledged: true,
            status: LlmRunnerStatusSnapshot {
                run_id: Some(run.clone()),
                state: Some(LlmRunnerLineageRunState::Completed),
                final_step_finish_reason: in_status.then(|| "length".into()),
                usage: None,
                ..Default::default()
            },
            read: LlmRunnerReadSnapshot {
                messages: Vec::new(),
                lineage_state: crate::llm_runner_consumer::LlmRunnerLineageState {
                    last_run_id: Some(run.clone()),
                    state: Some(LlmRunnerLineageRunState::Completed),
                    reason: None,
                    pause_reason: None,
                    error: None,
                    usage: None,
                },
            },
        });
        run
    }

    /// A fanout seat whose runner reports a cut at the output limit with nothing
    /// left to read is judged as such in both places a runner can say it:
    /// `run.status.final_step_finish_reason` and `run.result.finish`. The attempt
    /// is driven the way a live one reaches its harvest.
    #[tokio::test]
    async fn a_cut_seat_reply_settles_through_the_driver_with_its_own_usage() {
        for (in_status, in_result) in [(true, true), (true, false), (false, true)] {
            let id = format!("ct-cut-seat-{in_status}-{in_result}");
            let (rt, original) = fixture(&id, "high", json!([]));
            let run = cut_seat_reply(&rt, &original, in_status, in_result);
            let sent = rt
                .store
                .get_llm_attempt(&original.attempt_id)
                .unwrap()
                .unwrap();
            rt.campaign
                .drive_due_consult_attempt(rt.owned_campaign_ports(), &sent, sent.created_at + 1)
                .await;
            let settled = rt
                .store
                .get_llm_attempt(&original.attempt_id)
                .unwrap()
                .unwrap();
            assert_ne!(
                settled.state,
                LlmAttemptState::Sent,
                "the cut reply settles the attempt"
            );
            // The run still spent its tokens; the row records them beside the cause.
            let usage: Value = serde_json::from_str(
                settled
                    .usage_json
                    .as_deref()
                    .expect("a failed seat records its usage"),
            )
            .unwrap();
            assert_eq!(usage["output_tokens"], 64000);
            if let Some(error_json) = settled.error_json.as_deref() {
                let error: Value = serde_json::from_str(error_json).unwrap();
                let code = error["code"].as_str().unwrap_or_default();
                assert_ne!(
                    code, "member_reply_unparseable",
                    "the cut is not a malformed answer: {error}"
                );
                assert_ne!(code, "member_reply_schema", "{error}");
                assert_eq!(error["run_id"], json!(run), "{error}");
            }
        }
    }

    #[tokio::test]
    async fn a_failed_seat_records_its_usage_and_steps_down_to_the_lower_published_variant() {
        let id = "ct-reasoning-only-exhaustion";
        let (rt, original) = fixture(id, "high", json!([]));
        let run = script_reasoning_only_exhaustion(&rt, &original);
        let sent = rt
            .store
            .get_llm_attempt(&original.attempt_id)
            .unwrap()
            .unwrap();
        assert!(
            rt.campaign
                .harvest_terminal_consult_attempt(
                    rt.owned_campaign_ports(),
                    &sent,
                    &rt.core_ctx.project_root,
                    None,
                    now_ms()
                )
                .await
        );
        let failed = rt
            .store
            .get_llm_attempt(&original.attempt_id)
            .unwrap()
            .unwrap();
        assert_eq!(failed.state, LlmAttemptState::Failed);
        // The failed seat's usage is recorded from run.result, beside its cause.
        let usage: Value = serde_json::from_str(
            failed
                .usage_json
                .as_deref()
                .expect("a failed seat records its usage"),
        )
        .unwrap();
        assert_eq!(usage["input_tokens"], 152650);
        assert_eq!(usage["output_tokens"], 32768);
        assert_eq!(usage["reasoning_tokens"], 32765);
        assert_eq!(
            usage["cached_input_tokens"], 0,
            "a total the run did not report reads as zero"
        );
        let error: Value = serde_json::from_str(failed.error_json.as_deref().unwrap()).unwrap();
        assert_eq!(error["code"], "output_exhausted_without_answer");
        assert_eq!(error["run_id"], run);
        assert_eq!(error["output_tokens"], 32768);
        assert_eq!(error["reasoning_tokens"], 32765);
        assert_eq!(error["recovery"]["action"], "reasoning_step_down");
        assert_eq!(error["recovery"]["to_variant"], "medium");
        let snapshot = drive(&rt, id).await;
        let retry = snapshot
            .attempts
            .iter()
            .find(|attempt| attempt.subject_key == original.subject_key && attempt.attempt_n == 2)
            .expect("the exhausted seat retries once at the next lower variant");
        let payload: Value = serde_json::from_str(
            &rt.store
                .get_llm_attempt_payload(&retry.attempt_id)
                .unwrap()
                .unwrap(),
        )
        .unwrap();
        assert_eq!(payload["model"]["variant"], "medium");
    }

    #[tokio::test(start_paused = true)]
    async fn concurrency_full_output_reseat_tries_alternatives_then_waits_for_the_earliest_reset() {
        use crate::routing_cooldown::concurrency_full_tests as sample;
        for shape in ["spares", "v1-refusal", "v1-shortfall"] {
            let id = format!("ct-output-capacity-{shape}");
            let spares = if shape == "spares" {
                json!([
                    {"routeKey":"mock/pin-first", "family":"first", "promptParams":{}},
                    {"routeKey":"mock/pin-second", "family":"second", "promptParams":{}}
                ])
            } else {
                json!([])
            };
            let (mut rt, original, recorder) =
                fixture_with_drive_mode(&id, "high", spares, true, true);
            let (now, clock) = super::pause_consult_routing_clock(&mut rt);
            let reset = now + 75_000;
            *recorder.live_panel_facts.lock().unwrap() = None;
            hit_ceiling(&rt, &original);
            let conn = rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap();
            conn.execute(
                "UPDATE consult SET fire_state='ready' WHERE consult_id=?1",
                [&id],
            )
            .unwrap();
            let panel = rt.store.list_panel_rounds(&id).unwrap().pop().unwrap();
            let mut members: Value = serde_json::from_str(&panel.panel_json).unwrap();
            members[0]["promptParams"]["panel_record"] = json!({"history":[]});
            conn.execute(
                "UPDATE panel_round SET panel_json=?2 WHERE consult_id=?1",
                rusqlite::params![id, members.to_string()],
            )
            .unwrap();
            drop(conn);
            let available = PanelMember {
                seat_variant: None,
                route_key: "mock/clear".into(),
                prompt_params: json!({"runner":super::test_pin_runner("mock/clear")}),
                family: Some("clear".into()),
                temperature: None,
                max_output_tokens: None,
                context_window: None,
            };
            match shape {
                "spares" => {
                    let mut refused = recorder.timed_pin_rejections.lock().unwrap();
                    refused.insert(
                        "mock/pin-first".into(),
                        ("concurrency_full".into(), reset + 60_000),
                    );
                    refused.insert("mock/pin-second".into(), ("concurrency_full".into(), reset));
                    *recorder.panel_replace_result.lock().unwrap() =
                        Some(Err(sample::selection_error_resetting_at(reset + 120_000)));
                }
                "v1-refusal" => {
                    *recorder.panel_replace_result.lock().unwrap() =
                        Some(Err(sample::selection_error_resetting_at(reset)))
                }
                "v1-shortfall" => {
                    let mut reply = sample::panel_reply("replace-all-full");
                    // Shift only the authoritative cause-level date; the nested
                    // diagnostic date stays as captured.
                    let cause = reply["result"]["detail"]["causes"]
                        .as_array_mut()
                        .unwrap()
                        .iter_mut()
                        .find(|cause| cause["detail"]["detail"]["reason"] == "concurrency_full")
                        .unwrap();
                    cause["reset_at_ms"] = json!(reset);
                    *recorder.panel_replace_result.lock().unwrap() =
                        Some(Ok((None, json!({"history":[reply["result"]]}))));
                }
                _ => unreachable!(),
            }
            rt.campaign
                .drive_consult(rt.owned_campaign_ports(), &id)
                .await;
            let wait = crate::routing_wait::RoutingWait::from_error_json(
                rt.store.consult_routing_wait(&id).unwrap().as_deref(),
            )
            .expect(shape);
            assert_eq!(wait.reason, "concurrency_full", "{shape}");
            assert_eq!(wait.retry_at, reset, "{shape}");
            assert_eq!(
                rt.store.get_consult(&id).unwrap().unwrap().phase,
                LifecyclePhase::Fanout
            );
            let call_count = || recorder.panel_replace_calls.lock().unwrap().len();
            assert_eq!(call_count(), 1);
            if shape == "spares" {
                assert_eq!(
                    recorder.pin_select_calls.lock().unwrap().len(),
                    2,
                    "a busy spare must not hide another spare"
                );
            }
            clock.store(reset - 1, std::sync::atomic::Ordering::SeqCst);
            rt.campaign
                .drive_consult(rt.owned_campaign_ports(), &id)
                .await;
            assert_eq!(call_count(), 1);
            *recorder.panel_replace_result.lock().unwrap() = Some(Ok((Some(available), json!({}))));
            clock.store(reset, std::sync::atomic::Ordering::SeqCst);
            rt.campaign
                .drive_consult(rt.owned_campaign_ports(), &id)
                .await;
            assert_eq!(call_count(), 2);
            assert!(
                rt.store
                    .get_consult_snapshot(&id)
                    .unwrap()
                    .unwrap()
                    .attempts
                    .iter()
                    .any(|attempt| attempt.subject_key == "slot0:mock/clear"),
                "{shape}"
            );
        }
    }

    #[tokio::test]
    async fn athena_panel_request_refusal_on_replacement_ends_the_drive() {
        use cortexkit_role_routing::errors::{Refusal, RefusalCode};
        let id = "ct-output-replacement-refusal";
        let (rt, original, recorder) = fixture_with_drive_mode(id, "high", json!([]), true, true);
        *recorder.live_panel_facts.lock().unwrap() = None;
        hit_ceiling(&rt, &original);
        rt.store.register_inbox_test_heads_for_parents().unwrap();
        let panel = rt.store.list_panel_rounds(id).unwrap().pop().unwrap();
        let mut members: Value = serde_json::from_str(&panel.panel_json).unwrap();
        members[0]["promptParams"]["panel_record"] = json!({"history":[]});
        let conn = rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap();
        conn.execute(
            "UPDATE panel_round SET panel_json=?2 WHERE consult_id=?1",
            rusqlite::params![id, members.to_string()],
        )
        .unwrap();
        conn.execute(
            "UPDATE consult SET fire_state='ready' WHERE consult_id=?1",
            [id],
        )
        .unwrap();
        drop(conn);
        let message = "The evidence package does not fit the replacement seat.";
        let refusal = Refusal::new(RefusalCode::parse("panel_rule_violation"), message);
        *recorder.panel_replace_result.lock().unwrap() = Some(Err(
            crate::routing_cooldown::v1_select_refusal_error(&refusal),
        ));

        rt.campaign
            .drive_consult(rt.owned_campaign_ports(), id)
            .await;

        assert_eq!(recorder.panel_replace_calls.lock().unwrap().len(), 1);
        let consult = rt.store.get_consult(id).unwrap().unwrap();
        assert_eq!(consult.phase, LifecyclePhase::Failed);
        assert_eq!(consult.terminal_reason.as_deref(), Some(message));
    }

    #[tokio::test(start_paused = true)]
    async fn concurrency_full_terminal_campaign_run_waits_before_admitting_a_new_send() {
        use std::time::Duration;
        let (rt, original, recorder) =
            fixture_with_drive_mode("ct-terminal-capacity", "high", json!([]), true, true);
        let now = original.next_action_at;
        let start = tokio::time::Instant::now();
        let reset = now + 15_000;
        rt.store
            .transition_llm_attempt(
                &original.attempt_id,
                prefrontal_core::consult::AttemptTrigger::SendAcknowledged,
                now,
            )
            .unwrap();
        let sent = rt
            .store
            .get_llm_attempt(&original.attempt_id)
            .unwrap()
            .unwrap();
        let error = json!({"provider_code":"concurrency_full", "class":"transient", "resets_at_ms":reset, "retry_after_secs":0.001, "message":"fixture: full account"});
        let state = LlmRunnerLineageRunState::Error;
        *rt.campaign.consult_probe_script.lock().unwrap() = Some(ConsultProbeScript {
            send_acknowledged: true,
            status: LlmRunnerStatusSnapshot {
                run_id: Some("finished-run".into()),
                state: Some(state),
                error: Some(error.clone()),
                ..Default::default()
            },
            read: LlmRunnerReadSnapshot {
                messages: vec![],
                lineage_state: crate::llm_runner_consumer::LlmRunnerLineageState {
                    last_run_id: Some("finished-run".into()),
                    state: Some(state),
                    reason: None,
                    pause_reason: None,
                    error: Some(serde_json::from_value(error).unwrap()),
                    usage: None,
                },
            },
        });
        rt.campaign
            .drive_due_consult_attempt(rt.owned_campaign_ports(), &sent, now)
            .await;
        let snapshot = rt
            .store
            .get_consult_snapshot(&sent.consult_id)
            .unwrap()
            .unwrap();
        let retry = snapshot
            .attempts
            .iter()
            .find(|attempt| attempt.state == LlmAttemptState::Prepared)
            .expect("terminal capacity creates a deferred episode");
        assert_eq!(retry.attempt_n, sent.attempt_n);
        assert_ne!(retry.send_id, sent.send_id);
        assert_eq!(retry.next_action_at, reset);
        let wait =
            crate::routing_wait::RoutingWait::from_error_json(retry.error_json.as_deref()).unwrap();
        assert_eq!(wait.reason, "concurrency_full");
        assert_eq!(wait.provider_resets_at_ms, Some(reset));
        let mut retry = rt
            .store
            .get_llm_attempt(&retry.attempt_id)
            .unwrap()
            .unwrap();
        tokio::time::advance(Duration::from_millis(14_999)).await;
        rt.campaign
            .drive_due_consult_attempt(
                rt.owned_campaign_ports(),
                &retry,
                now + start.elapsed().as_millis() as i64,
            )
            .await;
        assert!(recorder.pin_select_calls.lock().unwrap().is_empty());
        assert_eq!(
            rt.store
                .get_llm_attempt(&retry.attempt_id)
                .unwrap()
                .unwrap()
                .state,
            LlmAttemptState::Prepared
        );
        tokio::time::advance(Duration::from_millis(1)).await;
        let due = now + start.elapsed().as_millis() as i64;
        let consult = rt.store.get_consult(&sent.consult_id).unwrap().unwrap();
        // The scripted sender skips routing admission, so the test performs
        // that step explicitly before sending.
        assert!(
            rt.campaign
                .admit_frozen_consult_attempt(rt.owned_campaign_ports(), &consult, &mut retry, due)
                .await
        );
        assert_eq!(recorder.pin_select_calls.lock().unwrap().len(), 1);
        rt.campaign
            .drive_due_consult_attempt(rt.owned_campaign_ports(), &retry, due)
            .await;
        assert_eq!(
            rt.store
                .get_llm_attempt(&retry.attempt_id)
                .unwrap()
                .unwrap()
                .state,
            LlmAttemptState::Sent
        );
    }

    #[tokio::test(start_paused = true)]
    async fn account_capacity_pause_rechecks_and_resumes_the_same_athena_run() {
        let (rt, original, recorder) =
            fixture_with_drive_mode("ct-athena-capacity-pause", "high", json!([]), true, true);
        let now = original.next_action_at;
        let (sent, wake, cancels) = super::install_paused_panel_run(&rt, &original, now);
        rt.campaign
            .drive_due_consult_attempt(rt.owned_campaign_ports(), &sent, now)
            .await;
        let waiting = rt
            .store
            .get_llm_attempt(&original.attempt_id)
            .unwrap()
            .unwrap();
        assert_eq!(waiting.state, LlmAttemptState::Sent);
        assert_eq!(waiting.next_action_at, wake);
        tokio::time::advance(std::time::Duration::from_millis((wake - now) as u64)).await;
        rt.campaign
            .drive_due_consult_attempt(rt.owned_campaign_ports(), &waiting, wake)
            .await;
        let resumed = rt
            .store
            .get_llm_attempt(&original.attempt_id)
            .unwrap()
            .unwrap();
        assert_eq!(resumed.state, LlmAttemptState::Sent);
        assert_eq!(resumed.send_id, waiting.send_id);
        assert_eq!(resumed.next_action_at, wake + 1_000);
        assert!(cancels.lock().unwrap().is_empty());
        assert!(recorder.panel_select_calls.lock().unwrap().is_empty());
    }

    #[tokio::test(start_paused = true)]
    async fn account_capacity_pause_does_not_cancel_or_reseat_athena_run() {
        let id = "ct-athena-long-capacity-pause";
        let (rt, original, recorder) = fixture_with_drive_mode(id, "high", json!([]), true, true);
        let now = original.next_action_at;
        let (sent, wake, cancels) = super::install_paused_panel_run(&rt, &original, now);
        rt.campaign
            .drive_due_consult_attempt(rt.owned_campaign_ports(), &sent, now)
            .await;
        let waiting = rt.store.get_llm_attempt(&sent.attempt_id).unwrap().unwrap();
        assert_eq!(waiting.state, LlmAttemptState::Sent);
        assert_eq!(waiting.next_action_at, wake);
        assert!(cancels.lock().unwrap().is_empty());
        assert!(recorder.panel_select_calls.lock().unwrap().is_empty());
    }

    fn reply(rt: &ManagerRuntime, attempt: &LlmAttemptRecord) {
        rt.store
            .transition_llm_attempt(
                &attempt.attempt_id,
                prefrontal_core::consult::AttemptTrigger::SendAcknowledged,
                now_ms(),
            )
            .unwrap();
        rt.store.record_member_verdict(&attempt.attempt_id, &attempt.subject_key, &json!({
                "member_id":attempt.subject_key, "round":0, "based_on":format!("P{}", attempt.input_evidence_watermark),
                "basis_watermark":attempt.input_evidence_watermark,
                "verdict_status":"final", "claims":[], "residual_gaps":[], "narrative":"complete verdict"
            }).to_string(), "[]", now_ms()).unwrap();
    }

    fn hit_ceiling(rt: &ManagerRuntime, attempt: &LlmAttemptRecord) {
        let outcome = rt.store.fail_llm_attempt_send(&attempt.attempt_id, &json!({
                "code":"confirmed_terminal_no_output",
                "provider":{"class":"permanent", "provider_code":"output_ceiling",
                    "message":"output ceiling reached mid tool call: finish=length, max_output_tokens=64000 (tool submit_result, 40 argument bytes received; provider stop reason max_tokens, output_tokens=64000)"}
            }).to_string(), now_ms()).unwrap();
        assert!(
            matches!(outcome, FenceOutcome::Applied(_)),
            "ceiling failure must settle the prepared attempt"
        );
    }

    async fn drive(rt: &ManagerRuntime, id: &str) -> ConsultSnapshot {
        let snapshot = rt.store.get_consult_snapshot(id).unwrap().unwrap();
        rt.campaign
            .consult_runtime_drive_consult_fanout(
                Arc::new(rt.clone()).owned_campaign_ports(),
                &snapshot,
            )
            .await
            .unwrap();
        rt.store.get_consult_snapshot(id).unwrap().unwrap()
    }

    async fn header(rt: &ManagerRuntime, snapshot: &ConsultSnapshot) -> Value {
        assert_eq!(snapshot.consult.phase, LifecyclePhase::Synthesize);
        rt.campaign
            .consult_runtime_drive_consult_synthesize(
                Arc::new(rt.clone()).owned_campaign_ports(),
                snapshot,
            )
            .await
            .unwrap();
        let snapshot = rt
            .store
            .get_consult_snapshot(&snapshot.consult.consult_id)
            .unwrap()
            .unwrap();
        let synthesis = snapshot
            .attempts
            .iter()
            .find(|attempt| attempt.phase == ConsultPhase::Synthesize)
            .unwrap();
        let frozen: Value =
            serde_json::from_str(synthesis.registry_context_json.as_deref().unwrap()).unwrap();
        frozen["header"].clone()
    }

    #[tokio::test]
    async fn typed_output_ceiling_recovers_an_audit_seat_before_dropping_it() {
        let id = "ct-typed-ceiling-retry";
        let (rt, original) = fixture(id, "xhigh", json!([]));
        hit_ceiling(&rt, &original);
        let snapshot = drive(&rt, id).await;
        let retry = snapshot
            .attempts
            .iter()
            .find(|attempt| attempt.subject_key == original.subject_key && attempt.attempt_n == 2)
            .expect("typed ceiling must retry the same seat at lower effort");
        let old: Value = serde_json::from_str(&original.send_payload_json).unwrap();
        let new: Value = serde_json::from_str(
            &rt.store
                .get_llm_attempt_payload(&retry.attempt_id)
                .unwrap()
                .unwrap(),
        )
        .unwrap();
        assert_eq!(old["model"]["variant"], "xhigh");
        assert_eq!(new["model"]["variant"], "high");
        assert!(old.get("stop_when").is_none(), "original seat: {old}");
        assert!(new.get("stop_when").is_none(), "retried seat: {new}");
        assert!(old["prompt"]
            .as_str()
            .unwrap()
            .contains("frozen evidence for ceiling retry"));
        for key in ["prompt", "system", "tools", "generation"] {
            assert_eq!(new[key], old[key], "retry preserves {key}");
        }
        assert!(
            new["generation"].get("max_output_tokens").is_none(),
            "{new}"
        );
        assert_eq!(
            retry.input_evidence_watermark,
            original.input_evidence_watermark
        );
        assert_eq!(retry.input_evidence_watermark, 1);
        assert_ne!(retry.session_id, original.session_id);
        let context: Value =
            serde_json::from_str(retry.registry_context_json.as_deref().unwrap()).unwrap();
        assert_eq!(
            context["outputExhaustionRecovery"]["action"],
            "reasoning_step_down"
        );
        reply(&rt, retry);
        let snapshot = drive(&rt, id).await;
        assert_eq!(
            snapshot.member_verdicts.len(),
            2,
            "the retry's verdict counts"
        );
        assert_eq!(snapshot.attempts.len(), 3);
        let header = header(&rt, &snapshot).await;
        assert_eq!(header["surviving_members"], 2);
        assert_eq!(
            header["outputCeilingRecovery"][0]["action"],
            "reasoning_step_down"
        );
        assert_eq!(header["outputCeilingRecovery"][0]["to_variant"], "high");
        assert_eq!(header["deaths"], json!([]));
    }

    #[tokio::test]
    async fn ceiling_recovery_uses_phase_spare_or_explains_no_spare() {
        for use_spare in [true, false] {
            let id = if use_spare {
                "ct-ceiling-spare"
            } else {
                "ct-ceiling-no-spare"
            };
            let spares = json!([
                {"routeKey":"mock/same-family", "family":"survivor", "promptParams":{}},
                {"routeKey":"mock/cooled", "family":"cooled", "promptParams":{}},
                {"routeKey":"mock/spare", "family":"spare", "promptParams":{}},
                {"routeKey":"mock/wrong-phase", "family":"other", "promptParams":{}, "phase":"extra"}
            ]);
            let spares = if use_spare {
                spares
            } else {
                json!([spares[3]])
            };
            let (rt, original) = fixture(id, "xhigh", spares);
            hit_ceiling(&rt, &original);
            let snapshot = drive(&rt, id).await;
            let retry = snapshot
                .attempts
                .iter()
                .find(|attempt| {
                    attempt.subject_key == original.subject_key && attempt.attempt_n == 2
                })
                .expect("first ceiling gets one step-down");
            hit_ceiling(&rt, retry);
            let snapshot = drive(&rt, id).await;
            assert!(
                !snapshot
                    .attempts
                    .iter()
                    .any(|attempt| attempt.subject_key == original.subject_key
                        && attempt.attempt_n > 2),
                "even though medium is available, there must not be a second step-down"
            );
            if use_spare {
                let spare = snapshot
                    .attempts
                    .iter()
                    .find(|attempt| attempt.subject_key == "slot0:mock/spare")
                    .expect("second ceiling takes eligible stored phase spare");
                reply(&rt, spare);
            }
            let snapshot = if use_spare {
                drive(&rt, id).await
            } else {
                snapshot
            };
            assert_eq!(snapshot.attempts.len(), if use_spare { 4 } else { 3 });
            let header = header(&rt, &snapshot).await;
            let events = header["outputCeilingRecovery"].as_array().unwrap();
            assert_eq!(events.len(), 2);
            assert_eq!(events[0]["action"], "reasoning_step_down");
            assert_eq!(
                events[1]["action"],
                if use_spare { "reseat" } else { "died" }
            );
            if use_spare {
                assert_eq!(header["replacements"][0]["to"], "slot0:mock/spare");
                assert_eq!(events[1]["to_subject"], "slot0:mock/spare");
                assert_eq!(header["surviving_members"], 2);
                assert_eq!(
                    header["deaths"],
                    json!([]),
                    "a replaced member is not an unrecovered death"
                );
            } else {
                assert_eq!(events[1]["reason"], "no_eligible_phase_spare");
                assert_eq!(header["surviving_members"], 1);
                assert_eq!(header["deaths"].as_array().unwrap().len(), 1);
            }
        }
    }

    #[tokio::test]
    async fn typed_output_ceiling_without_a_lower_variant_never_replays_identically() {
        for use_spare in [false, true] {
            let id = if use_spare {
                "ct-ceiling-no-lower-spare"
            } else {
                "ct-ceiling-no-lower"
            };
            let spares = if use_spare {
                json!([{"routeKey":"mock/spare", "family":"spare", "promptParams":{}}])
            } else {
                json!([])
            };
            let (rt, original) = fixture(id, "medium", spares);
            hit_ceiling(&rt, &original);
            let snapshot = drive(&rt, id).await;
            assert_eq!(
                snapshot
                    .attempts
                    .iter()
                    .filter(|attempt| attempt.subject_key == original.subject_key)
                    .count(),
                1,
                "no lower offered effort: no identical retry"
            );
            if use_spare {
                reply(
                    &rt,
                    snapshot
                        .attempts
                        .iter()
                        .find(|attempt| attempt.subject_key == "slot0:mock/spare")
                        .unwrap(),
                );
            }
            let snapshot = if use_spare {
                drive(&rt, id).await
            } else {
                snapshot
            };
            let header = header(&rt, &snapshot).await;
            assert_eq!(
                header["outputCeilingRecovery"][0]["action"],
                if use_spare { "reseat" } else { "died" }
            );
        }
    }

    #[tokio::test]
    async fn ceiling_recovery_exhausts_used_spares_without_revisiting_a_route() {
        let id = "ct-ceiling-exhausted-spares";
        let (rt, original) = fixture(
            id,
            "xhigh",
            json!([
                {"routeKey":"anthropic/claude-opus-5-5", "family":"claude", "promptParams":{"variant":"medium"}},
                {"routeKey":"mock/spare", "family":"spare", "promptParams":{}}
            ]),
        );
        hit_ceiling(&rt, &original);
        let snapshot = drive(&rt, id).await;
        let retry = snapshot
            .attempts
            .iter()
            .find(|attempt| attempt.subject_key == original.subject_key && attempt.attempt_n == 2)
            .unwrap();
        hit_ceiling(&rt, retry);
        let snapshot = drive(&rt, id).await;
        let spare = snapshot
            .attempts
            .iter()
            .find(|attempt| attempt.subject_key == "slot0:mock/spare")
            .unwrap();
        hit_ceiling(&rt, spare);
        let snapshot = drive(&rt, id).await;
        assert_eq!(
            snapshot.attempts.len(),
            4,
            "used routes cannot refill the exhausted slot"
        );
        let header = header(&rt, &snapshot).await;
        assert_eq!(header["outputCeilingRecovery"].as_array().unwrap().len(), 3);
        assert_eq!(header["outputCeilingRecovery"][2]["action"], "died");
        assert_eq!(header["surviving_members"], 1);
    }

    #[tokio::test]
    async fn ceiling_recovery_records_deaths_when_the_entire_panel_is_exhausted() {
        let id = "ct-ceiling-all-died";
        let (rt, original) = fixture_with_delivery(id, "medium", json!([]), false);
        rt.store.register_inbox_test_heads_for_parents().unwrap();
        hit_ceiling(&rt, &original);
        let snapshot = drive(&rt, id).await;
        assert_eq!(snapshot.consult.phase, LifecyclePhase::Failed);
        assert_eq!(snapshot.attempts.len(), 2);
        let path = PathBuf::from(
            rt.campaign
                .consult_output_path(rt.campaign_ports(), id)
                .unwrap()
                .unwrap(),
        );
        let report = std::fs::read_to_string(path).unwrap();
        let raw = report
            .split_once("```json\n")
            .unwrap()
            .1
            .split_once("\n```")
            .unwrap()
            .0;
        let diagnostics: Value = serde_json::from_str(raw).unwrap();
        let events = diagnostics["header"]["outputCeilingRecovery"]
            .as_array()
            .unwrap();
        assert_eq!(events.len(), 2);
        assert!(events.iter().all(|event| event["action"] == "died"));
    }
}

#[tokio::test]
async fn athena_audit_replaces_a_permanent_death_in_the_following_round() {
    let recorder = Arc::new(FakeRouteCooldownRecorder::default());
    let rt = runtime_with_cooldown_recorder(recorder.clone());
    let id = "ct_athena_permanent_member";
    let consult = create_runtime_consult(&rt, id, &["mock/excluded"]);
    let members = json!([
        {"routeKey":"mock/member","promptParams":{},"family":"survivor"},
        {"routeKey":"mock/dead","promptParams":{},"family":"dead"}
    ]);
    let conn = rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap();
    conn.execute("UPDATE consult SET classified_plan_json=?2 WHERE consult_id=?1",rusqlite::params![id,
            json!({"schema":1,"class":"AUDIT","evidence_mode":"independent","execution_mode":"vocabulary-restricted","panel_spec":{"size":2,"iq_floor":70,"diversity":"family","class":"AUDIT"},"gather":false}).to_string()]).unwrap();
    rt.store
        .enter_fanout(
            ConsultPhase::Classify,
            consult.phase_epoch,
            &PanelRoundInput {
                // A same-family spare is not permitted to replace a different
                // family's dead seat while that family is still represented.
                consult_id: id.into(),
                round: 0,
                panel_json: members.to_string(),
                runner_up_json: json!([
                    {"routeKey":"mock/same-family","promptParams":{},"family":"survivor"},
                    {"routeKey":"mock/spare","promptParams":{},"family":"spare"},
                ])
                .to_string(),
                admission_snapshot_ref: "admission".into(),
                shortfall_json: None,
                selection_meta_json: None,
            },
            now_ms(),
        )
        .unwrap();
    for (slot, route) in ["mock/member", "mock/dead"].iter().enumerate() {
        rt.store
            .prepare_llm_attempt(
                &PrepareLlmAttemptInput {
                    attempt_id: format!("{id}-{slot}"),
                    consult_id: id.into(),
                    phase: ConsultPhase::Fanout,
                    round: 0,
                    subject_key: format!("slot{slot}:{route}"),
                    attempt_n: 1,
                    input_evidence_watermark: 0,
                    send_payload_json: "{}".into(),
                    payload_digest: payload_digest("{}").unwrap(),
                    registry_context_json: Some(
                        json!({"member":members[slot],"slot":slot}).to_string(),
                    ),
                    session_id: format!("session-{id}-{slot}"),
                    send_id: format!("send-{id}-{slot}"),
                    next_action_at: now_ms(),
                },
                now_ms(),
            )
            .unwrap();
    }
    conn.execute(
        "UPDATE llm_attempt SET state='replied' WHERE attempt_id=?1",
        [format!("{id}-0")],
    )
    .unwrap();
    conn.execute("UPDATE llm_attempt SET state='failed',error_json=?2 WHERE attempt_id=?1",rusqlite::params![format!("{id}-1"),json!({"code":"confirmed_terminal_no_output","provider":{"class":"permanent","status":403}}).to_string()]).unwrap();
    rt.store
        .enter_merge(
            ConsultPhase::Fanout,
            consult.phase_epoch + 1,
            &MergeRoundInput {
                consult_id: id.into(),
                round: 0,
                resolved_requests_json: "[]".into(),
                budget_json: "{}".into(),
                requests: vec![],
            },
            now_ms(),
        )
        .unwrap();
    let snapshot = rt.store.get_consult_snapshot(id).unwrap().unwrap();
    assert!(rt
        .campaign
        .enter_next_fanout(rt.campaign_ports(), &snapshot)
        .unwrap());
    let snapshot = rt.store.get_consult_snapshot(id).unwrap().unwrap();
    rt.campaign
        .consult_runtime_drive_consult_fanout(rt.owned_campaign_ports(), &snapshot)
        .await
        .unwrap();
    let snapshot = rt.store.get_consult_snapshot(id).unwrap().unwrap();
    assert!(snapshot
        .attempts
        .iter()
        .any(|attempt| attempt.round == 1 && attempt.subject_key == "slot1:mock/spare"));
    assert!(!snapshot
        .attempts
        .iter()
        .any(|attempt| attempt.round == 1 && attempt.subject_key == "slot1:mock/dead"));
    let panel = snapshot.panel_round.unwrap();
    assert!(panel.shortfall_json.unwrap().contains("member_died"));
    let n:i64 = conn.query_row("SELECT replacement_n FROM llm_attempt WHERE consult_id=?1 AND round=1 AND subject_key='slot1:mock/spare'",[id],|row|row.get(0)).unwrap();
    assert_eq!(n, 1);
    // The spare still comes from the stored panel, but its exact route is
    // admitted again to obtain its launch target and any credential lease.
    assert!(recorder.panel_select_calls.lock().unwrap().is_empty());
    let pins = recorder.pin_select_calls.lock().unwrap();
    assert_eq!(pins.len(), 1);
    assert_eq!(pins[0].pin.as_ref().unwrap()["model"], "mock/spare");
    assert_eq!(pins[0].pin_origin, None);
    let request = crate::routing_cooldown::v1_select_request(&pins[0], true).unwrap();
    assert!(serde_json::to_value(request)
        .unwrap()
        .get("pin_origin")
        .is_none());
    assert_eq!(pins[0].pin_fallback, None);
    assert_eq!(pins[0].exclude_route_keys, ["mock/excluded"]);
    assert_eq!(panel.admission_snapshot_ref, "admission");
    let meta: Value = serde_json::from_str(panel.selection_meta_json.as_deref().unwrap()).unwrap();
    assert_eq!(meta["replacements"][0]["replacementRouteKey"], "mock/spare");
    assert_eq!(
        meta["replacements"][0]["decisionId"],
        "pin-decision:mock/spare"
    );
}

fn seed_later_round_account_failure(
    rt: &ManagerRuntime,
    id: &str,
    needs_context: bool,
) -> LlmAttemptRecord {
    let consult = create_runtime_consult(rt, id, &[]);
    rt.store
        .record_executable_plan(
            id,
            consult.phase_epoch,
            &json!({
                "schema": 1, "class": "AUDIT", "evidence_mode": "shared",
                "execution_mode": "vocabulary-restricted", "gather": false,
                "panel_spec": {"size": 4, "diversity": "family", "class": "AUDIT"}
            })
            .to_string(),
            now_ms(),
        )
        .unwrap();
    let members = json!([
        {"routeKey": "mock/member", "promptParams": {}, "family": "first"},
        {"routeKey": "mock/second", "promptParams": {}, "family": "second"},
        {"routeKey": "mock/third", "promptParams": {}, "family": "third"},
        {"routeKey": "kimi-code-plan-global/k3", "promptParams": {}, "family": "kimi"}
    ]);
    for round in 0..=1 {
        let before = rt.store.get_consult(id).unwrap().unwrap();
        rt.store
            .enter_fanout(
                if round == 0 {
                    ConsultPhase::Classify
                } else {
                    ConsultPhase::Merge
                },
                before.phase_epoch,
                &PanelRoundInput {
                    consult_id: id.into(),
                    round,
                    panel_json: members.to_string(),
                    runner_up_json: "[]".into(),
                    admission_snapshot_ref: "test-panel".into(),
                    shortfall_json: None,
                    selection_meta_json: None,
                },
                now_ms(),
            )
            .unwrap();
        for slot in 0..4 {
            let route = members[slot]["routeKey"].as_str().unwrap();
            let attempt_id = format!("{id}-r{round}-slot{slot}");
            let input = PrepareLlmAttemptInput {
                attempt_id: attempt_id.clone(),
                consult_id: id.into(),
                phase: ConsultPhase::Fanout,
                round,
                subject_key: format!("slot{slot}:{route}"),
                attempt_n: 1,
                input_evidence_watermark: 0,
                send_payload_json: "{}".into(),
                payload_digest: payload_digest("{}").unwrap(),
                registry_context_json: Some(
                    json!({"slot": slot, "member": members[slot]}).to_string(),
                ),
                session_id: format!("session-{attempt_id}"),
                send_id: format!("send-{attempt_id}"),
                next_action_at: now_ms(),
            };
            rt.store.prepare_llm_attempt(&input, now_ms()).unwrap();
            let mut attempt = rt.store.get_llm_attempt(&attempt_id).unwrap().unwrap();
            if slot == 3 {
                if round == 1 {
                    let wait = crate::routing_wait::RoutingWait {
                        reason: "account_limit_exhausted".into(),
                        refused_probes: 0,
                        retry_at: now_ms() + 60_000,
                        deadline: now_ms() - 1,
                        provider_gave_no_reset: true,
                        reading_resets_at_ms: None,
                        provider_resets_at_ms: None,
                        pinned_route: None,
                        review_hold: None,
                    };
                    rt.store
                        .defer_routing_attempt(&attempt_id, &wait.error_json(), wait.retry_at)
                        .unwrap();
                    return rt.store.get_llm_attempt(&attempt_id).unwrap().unwrap();
                }
                // Round zero lost its first run, then replayed the same seat successfully.
                rt.store
                    .fail_llm_attempt_send(
                        &attempt_id,
                        &json!({
                            "code": "cancel_grace_terminal_without_result_superseded"
                        })
                        .to_string(),
                        now_ms(),
                    )
                    .unwrap();
                attempt = rt.store.get_llm_attempt(&attempt_id).unwrap().unwrap();
                let current = rt.store.get_consult(id).unwrap().unwrap();
                attempt = rt
                    .campaign
                    .create_consult_successor(rt.campaign_ports(), &current, &attempt)
                    .unwrap()
                    .unwrap();
                assert_eq!(attempt.attempt_n, 2);
            }
            rt.store
                .transition_llm_attempt(
                    &attempt.attempt_id,
                    prefrontal_core::consult::AttemptTrigger::SendAcknowledged,
                    now_ms(),
                )
                .unwrap();
            rt.store.record_member_verdict(&attempt.attempt_id, &attempt.subject_key, &json!({
                    "member_id": route, "round": round, "based_on": "P0", "basis_watermark": 0,
                    "verdict_status": if round == 1 && slot == 0 && needs_context { "need_more_context" } else { "final" },
                    "claims": [], "residual_gaps": [], "narrative": "Reviewed the available evidence.",
                    "requests": if round == 1 && slot == 0 && needs_context {
                        json!([{"type": "search", "target": "semantic: remaining risk", "priority": "useful"}])
                    } else { json!([]) },
                }).to_string(), "{}", now_ms()).unwrap();
        }
        // Seed the completed round-zero merge to exercise the later round independently.
        let before = rt.store.get_consult(id).unwrap().unwrap();
        rt.store
            .enter_merge(
                ConsultPhase::Fanout,
                before.phase_epoch,
                &MergeRoundInput {
                    consult_id: id.into(),
                    round,
                    resolved_requests_json: "[]".into(),
                    budget_json: "{}".into(),
                    requests: vec![],
                },
                now_ms(),
            )
            .unwrap();
    }
    unreachable!("round one returns its account-limited seat")
}

// Keep the failed seat eligible for the retry arm, where its account refusal produces no work.
fn assert_consult_account_failure_has_no_successor(rt: &ManagerRuntime, attempt_id: &str) {
    let failed = rt.store.get_llm_attempt(attempt_id).unwrap().unwrap();
    assert_eq!(failed.state, LlmAttemptState::Failed);
    assert_eq!(failed.round, 1);
    assert_eq!(failed.attempt_n, 1);
    assert_eq!(
        attempt_error_code(&failed).as_deref(),
        Some("account_limit_exhausted")
    );
    assert!(output_exhaustion_allows_step_down(&failed));
    assert!(!crate::consult::panel_seating::permanent_member_failure(
        &failed
    ));
    assert!(!crate::worker_liveness::attempt_error_is_provider_refused(
        failed.error_json.as_deref()
    ));
    let consult = rt.store.get_consult(&failed.consult_id).unwrap().unwrap();
    assert_eq!(consult.phase, LifecyclePhase::Fanout);
    assert!(rt
        .campaign
        .create_consult_successor(rt.campaign_ports(), &consult, &failed)
        .unwrap()
        .is_none());
}

#[tokio::test]
async fn consult_later_round_account_failure_wakes_synthesis_with_three_final_verdicts() {
    let rt = runtime();
    let id = "ct-later-quota-final";
    let attempt = seed_later_round_account_failure(&rt, id, false);
    let guard = rt.campaign.consult.claim_drive(id).unwrap();
    // This failure is the last event: no reply or recovery pass may supply the wake.
    rt.campaign
        .drive_due_consult_attempt(rt.owned_campaign_ports(), &attempt, now_ms())
        .await;
    assert_consult_account_failure_has_no_successor(&rt, &attempt.attempt_id);
    drop(guard);
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if rt.store.get_consult(id).unwrap().unwrap().phase != LifecyclePhase::Fanout {
                if let Some(guard) = rt.campaign.consult.claim_drive(id) {
                    drop(guard);
                    break;
                }
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("the member failure must wake the phase driver promptly");
    let snapshot = rt.store.get_consult_snapshot(id).unwrap().unwrap();
    assert_eq!(snapshot.consult.phase, LifecyclePhase::Synthesize);
    assert_eq!(
        snapshot
            .member_verdicts
            .iter()
            .filter(|v| v.round == 1)
            .count(),
        3
    );
    let failed = rt
        .store
        .get_llm_attempt(&attempt.attempt_id)
        .unwrap()
        .unwrap();
    assert_eq!(failed.state, LlmAttemptState::Failed);
    assert!(failed
        .error_json
        .as_deref()
        .unwrap()
        .contains("account_limit_exhausted"));
    assert_eq!(
        snapshot
            .attempts
            .iter()
            .filter(|a| a.round == 1 && member_slot(&a.subject_key) == Some(3))
            .count(),
        1
    );
    let rounds = rt.store.list_panel_rounds(id).unwrap();
    let causes: Value =
        serde_json::from_str(rounds.last().unwrap().shortfall_json.as_deref().unwrap()).unwrap();
    assert!(causes["causes"]
        .as_array()
        .unwrap()
        .iter()
        .any(|cause| cause["attemptId"] == attempt.attempt_id
            && cause["detail"] == "account_limit_exhausted"));
    assert!(rt.store.get_merge_round(id, 1).unwrap().is_none());
}

#[tokio::test]
async fn consult_later_round_account_failure_enters_merge_with_three_surviving_verdicts() {
    let rt = runtime();
    let id = "ct-later-quota-merge";
    let attempt = seed_later_round_account_failure(&rt, id, true);
    let wait =
        crate::routing_wait::RoutingWait::from_error_json(attempt.error_json.as_deref()).unwrap();
    rt.store
        .fail_llm_attempt_send(&attempt.attempt_id, &wait.expired_json(), now_ms())
        .unwrap();
    assert_consult_account_failure_has_no_successor(&rt, &attempt.attempt_id);
    let snapshot = rt.store.get_consult_snapshot(id).unwrap().unwrap();
    assert!(rt
        .campaign
        .drive_consult_fanout(rt.owned_campaign_ports(), &snapshot)
        .await
        .unwrap());
    let snapshot = rt.store.get_consult_snapshot(id).unwrap().unwrap();
    assert_eq!(snapshot.consult.phase, LifecyclePhase::Merge);
    assert_eq!(snapshot.consult.round, 1);
    assert_eq!(
        snapshot
            .member_verdicts
            .iter()
            .filter(|v| v.round == 1)
            .count(),
        3
    );
    assert!(rt.store.get_merge_round(id, 1).unwrap().is_some());
    assert_eq!(rt.store.list_request_executions(id, 1).unwrap().len(), 1);
}

#[tokio::test]
async fn consult_later_round_account_failure_recovers_without_a_pending_attempt() {
    let rt = runtime();
    let id = "ct-later-quota-recovery";
    let attempt = seed_later_round_account_failure(&rt, id, false);
    let wait =
        crate::routing_wait::RoutingWait::from_error_json(attempt.error_json.as_deref()).unwrap();
    rt.store
        .fail_llm_attempt_send(&attempt.attempt_id, &wait.expired_json(), now_ms())
        .unwrap();
    assert_consult_account_failure_has_no_successor(&rt, &attempt.attempt_id);
    // Recreate the process-local runtime: only the persisted fanout row can drive recovery.
    let restarted = Arc::new(ManagerRuntime::new_with_cooldown_for_tests(
        Arc::clone(&rt.store),
        rt.core_ctx.project_root.join("conn.json"),
        rt.core_ctx.sqlite_path.clone(),
        rt.core_ctx.project_root.clone(),
        Arc::new(FakeRouteCooldownRecorder::default()),
    ));
    restarted
        .campaign
        .run_consult_recovery(restarted.owned_campaign_ports())
        .await;
    assert_eq!(
        restarted.store.get_consult(id).unwrap().unwrap().phase,
        LifecyclePhase::Synthesize
    );
}

/// Drives one canceling attempt through the grace sweep after the substrate
/// reports a permanent entitlement refusal. `pre_recorded` seeds the same error
/// on the row before the sweep; without it the harvest records the error and
/// the resolver read the pre-harvest row.
async fn grace_sweep_after_entitlement_refusal(pre_recorded: bool) {
    let rt = runtime();
    let now = now_ms();
    let consult_id = "ct-r96-entitlement";
    let attempt_id = "r96-entitlement";
    seed_canceling_attempt_for_sweep(
        &rt,
        consult_id,
        attempt_id,
        now - 1000,
        Some(now - 1),
        true,
        1,
        now,
    );
    let provider_error = json!({
        "class": "permanent",
        "message": "403: {\"error\":{\"message\":\"Access to model denied.\",\"type\":\"AccessDenied.Unpurchased\",\"code\":\"AccessDenied.Unpurchased\"}}",
        "provider_code": "AccessDenied.Unpurchased",
        "status": 403
    });
    if pre_recorded {
        rt.store
            .record_attempt_error(
                attempt_id,
                &json!({"code":"confirmed_terminal_no_output", "provider": provider_error})
                    .to_string(),
                now - 1,
            )
            .unwrap();
    }
    let input = rt.store.get_llm_attempt(attempt_id).unwrap().unwrap();
    assert_eq!(input.error_json.is_some(), pre_recorded);
    *rt.campaign.consult_probe_script.lock().unwrap() = Some(ConsultProbeScript {
        send_acknowledged: true,
        status: LlmRunnerStatusSnapshot {
            state: Some(LlmRunnerLineageRunState::Error),
            reason: Some("error".to_string()),
            error: Some(provider_error),
            usage: None,
            ..Default::default()
        },
        read: LlmRunnerReadSnapshot {
            messages: Vec::new(),
            lineage_state: LlmRunnerLineageState {
                last_run_id: Some("run-r96".to_string()),
                pause_reason: None,
                state: Some(LlmRunnerLineageRunState::Error),
                reason: Some("error".to_string()),
                error: None,
                usage: None,
            },
        },
    });
    assert!(
        rt.campaign
            .drive_canceling_consult_attempt(rt.owned_campaign_ports(), &input, now)
            .await
    );
    let snapshot = rt.store.get_consult_snapshot(consult_id).unwrap().unwrap();
    let original = snapshot
        .attempts
        .iter()
        .find(|a| a.attempt_id == attempt_id)
        .unwrap();
    assert_eq!(
        snapshot.attempts.len(),
        1,
        "a permanent entitlement refusal must not create a frozen-payload replay"
    );
    assert_eq!(original.state, LlmAttemptState::Failed);
    assert!(
        original
            .error_json
            .as_deref()
            .unwrap()
            .contains("AccessDenied.Unpurchased"),
        "the operator-fixable cause stays on the attempt"
    );
}

#[tokio::test]
async fn grace_sweep_keeps_a_pre_recorded_entitlement_refusal() {
    grace_sweep_after_entitlement_refusal(true).await;
}

#[tokio::test]
async fn queued_refusal_consult_harvest_keeps_routing_error_without_permanent_replay() {
    use crate::broca_queued_refusal_samples::sample;
    for permanent in [false, true] {
        let rt = runtime();
        let now = now_ms();
        seed_canceling_attempt_for_sweep(
            &rt,
            "ct-queued-refusal",
            "queued-refusal",
            now - 1000,
            Some(now - 1),
            true,
            1,
            now,
        );
        let mut reply = sample("after.run.status.json");
        if permanent {
            reply["error"]["class"] = json!("permanent");
            reply["error"]["provider_code"] = json!("account_selection_refused");
        }
        let expected_error = reply["error"].clone();
        *rt.campaign.consult_probe_script.lock().unwrap() = Some(ConsultProbeScript {
            send_acknowledged: true,
            status: crate::llm_runner_consumer::decode_run_status_reply_for_test(reply),
            read: LlmRunnerReadSnapshot {
                messages: Vec::new(),
                lineage_state: LlmRunnerLineageState {
                    last_run_id: Some("run-queued-refusal".into()),
                    state: Some(LlmRunnerLineageRunState::Error),
                    ..Default::default()
                },
            },
        });
        let input = rt.store.get_llm_attempt("queued-refusal").unwrap().unwrap();
        rt.campaign
            .harvest_terminal_consult_attempt_with_status(
                rt.owned_campaign_ports(),
                &input,
                &rt.core_ctx.project_root,
                None,
                None,
                now,
            )
            .await;
        let original = rt.store.get_llm_attempt("queued-refusal").unwrap().unwrap();
        let error: Value = serde_json::from_str(original.error_json.as_deref().unwrap()).unwrap();
        assert_eq!(error["provider"], expected_error, "{error}");
        if permanent {
            rt.campaign
                .drive_canceling_consult_attempt(rt.owned_campaign_ports(), &original, now)
                .await;
            let snapshot = rt
                .store
                .get_consult_snapshot("ct-queued-refusal")
                .unwrap()
                .unwrap();
            assert_eq!(
                snapshot.attempts.len(),
                1,
                "a permanent routing refusal must never replay"
            );
            assert_eq!(snapshot.attempts[0].state, LlmAttemptState::Failed);
        }
    }
}

#[tokio::test]
async fn reader_0854_athena_handover_error_keeps_cause_and_earns_one_new_attempt() {
    for error in crate::llm_runner_consumer::reader_0854_tests::handover_errors() {
        let rt = runtime();
        let now = now_ms();
        seed_canceling_fanout_attempt_for_sweep(
            &rt,
            "ct-handover",
            "handover-seat",
            now - 1000,
            now - 1,
            now,
        );
        let status = crate::llm_runner_consumer::decode_run_status_reply_for_test(
            json!({"run_id":"sample", "state":"error", "error":error}),
        );
        *rt.campaign.consult_probe_script.lock().unwrap() = Some(ConsultProbeScript {
            send_acknowledged: true,
            status,
            read: LlmRunnerReadSnapshot {
                messages: Vec::new(),
                lineage_state: LlmRunnerLineageState {
                    last_run_id: Some("sample".into()),
                    state: Some(LlmRunnerLineageRunState::Error),
                    ..Default::default()
                },
            },
        });
        let input = rt.store.get_llm_attempt("handover-seat").unwrap().unwrap();
        rt.campaign
            .harvest_terminal_consult_attempt_with_status(
                rt.owned_campaign_ports(),
                &input,
                &rt.core_ctx.project_root,
                None,
                None,
                now,
            )
            .await;
        let failed = rt.store.get_llm_attempt("handover-seat").unwrap().unwrap();
        let stored_error: Value =
            serde_json::from_str(failed.error_json.as_deref().unwrap()).unwrap();
        assert_eq!(stored_error["provider"], error);
        assert!(!crate::consult::panel_seating::permanent_member_failure(
            &failed
        ));
        rt.campaign
            .drive_canceling_consult_attempt(rt.owned_campaign_ports(), &failed, now)
            .await;
        let snapshot = rt
            .store
            .get_consult_snapshot("ct-handover")
            .unwrap()
            .unwrap();
        assert_eq!(
            snapshot
                .attempts
                .iter()
                .find(|attempt| attempt.attempt_id == "handover-seat")
                .unwrap()
                .state,
            LlmAttemptState::Failed
        );
        rt.campaign
            .consult_runtime_drive_consult_fanout(rt.owned_campaign_ports(), &snapshot)
            .await
            .unwrap();
        let snapshot = rt
            .store
            .get_consult_snapshot("ct-handover")
            .unwrap()
            .unwrap();
        assert!(snapshot
            .attempts
            .iter()
            .any(|attempt| attempt.attempt_n == 2));
        assert_eq!(snapshot.attempts.len(), 2);
    }
}

include!("consult/broca_runaway_loop_tests.rs");

#[tokio::test]
async fn signed_reasoning_cause_consult_attempt_reader() {
    for &(name, bytes) in crate::broca_run_error_cause_samples::STATUS {
        let rt = runtime();
        let now = now_ms();
        seed_canceling_attempt_for_sweep(
            &rt,
            "ct-signed-reasoning",
            "signed-reasoning",
            now - 1000,
            Some(now - 1),
            true,
            1,
            now,
        );
        let status = crate::llm_runner_consumer::run_error_cause_tests::status(bytes);
        let expected_error = status.error.clone().unwrap();
        assert_eq!(
            continued_session_probe(&Ok(status.clone())),
            ContinuedSessionProbe::Present,
            "{name}"
        );
        assert_eq!(
            cancel_grace_probe_disposition(&Ok(status.clone()), now),
            ProbeDisposition::ConfirmedTerminal,
            "{name}"
        );
        *rt.campaign.consult_probe_script.lock().unwrap() = Some(ConsultProbeScript {
            send_acknowledged: true,
            status,
            read: LlmRunnerReadSnapshot {
                messages: Vec::new(),
                lineage_state: LlmRunnerLineageState {
                    last_run_id: Some("sample".into()),
                    state: Some(LlmRunnerLineageRunState::Error),
                    ..Default::default()
                },
            },
        });
        let input = rt
            .store
            .get_llm_attempt("signed-reasoning")
            .unwrap()
            .unwrap();
        rt.campaign
            .harvest_terminal_consult_attempt_with_status(
                rt.owned_campaign_ports(),
                &input,
                &rt.core_ctx.project_root,
                None,
                None,
                now,
            )
            .await;
        let original = rt
            .store
            .get_llm_attempt("signed-reasoning")
            .unwrap()
            .unwrap();
        let error: Value = serde_json::from_str(original.error_json.as_deref().unwrap()).unwrap();
        assert_eq!(error["provider"], expected_error, "{name}");
        rt.campaign
            .drive_canceling_consult_attempt(rt.owned_campaign_ports(), &original, now)
            .await;
        let snapshot = rt
            .store
            .get_consult_snapshot("ct-signed-reasoning")
            .unwrap()
            .unwrap();
        assert_eq!(snapshot.attempts.len(), 1, "no permanent replay: {name}");
        assert_eq!(
            snapshot.attempts[0].state,
            LlmAttemptState::Failed,
            "{name}"
        );
        assert!(
            crate::routing_wait::RoutingWait::from_error_json(
                snapshot.attempts[0].error_json.as_deref()
            )
            .is_none(),
            "{name}"
        );
        let row = consult_attempt_row(&snapshot.attempts[0], "/test");
        assert_eq!(
            row["errorJson"]["provider"]["providerCode"], "request_invalid",
            "{name}"
        );
    }
}

#[tokio::test]
async fn grace_sweep_reads_the_refusal_its_own_harvest_just_recorded() {
    grace_sweep_after_entitlement_refusal(false).await;
}

/// While Broca's run events are live, a sent attempt whose run is working is
/// probed once and then followed by its run's events: the next status probe is
/// scheduled at the slow backstop, and the run's end makes the attempt due at once.
#[tokio::test]
async fn sent_attempt_follows_run_events_with_a_slow_status_backstop() {
    use crate::bus::broca_run_events::{RunEventKind, RunEventNotice};
    let rt = runtime();
    let broca = crate::runtime_tests::runner::llm_runner_consumer_ephemeral_route::EventBroca::new(
        Duration::from_secs(1),
        Duration::from_secs(1),
        "unused",
    );
    let consumer = broca.consumer();
    rt.work.set_llm_runner_consumer_for_test(consumer.clone());
    broca.serve(&rt);
    let now = now_ms();
    let consult = create_runtime_consult(&rt, "ct_event_follow", &[]);
    let attempt_id = "att_event_follow";
    let send_payload =
        json!({"send_id": format!("send-{attempt_id}"), "prompt": "classify"}).to_string();
    rt.store
        .prepare_llm_attempt(
            &PrepareLlmAttemptInput {
                attempt_id: attempt_id.to_owned(),
                consult_id: consult.consult_id.clone(),
                phase: ConsultPhase::Classify,
                round: -1,
                subject_key: "classifier".to_owned(),
                attempt_n: 1,
                input_evidence_watermark: 0,
                payload_digest: payload_digest(&send_payload).unwrap(),
                send_payload_json: send_payload.clone(),
                registry_context_json: None,
                session_id: format!("session-{attempt_id}"),
                send_id: format!("send-{attempt_id}"),
                next_action_at: now,
            },
            now,
        )
        .unwrap();
    let FenceOutcome::Applied(sent) = rt
        .store
        .transition_llm_attempt(
            attempt_id,
            prefrontal_core::consult::AttemptTrigger::SendAcknowledged,
            now,
        )
        .unwrap()
    else {
        panic!("the attempt should become sent");
    };
    let root = consult_attempt_session_bind(&sent, &consult.caller_directory);
    let receipt = consumer
        .send_frozen(&root, &sent.session_id, &send_payload)
        .await
        .unwrap();
    let run_id = receipt
        .run_id()
        .expect("the mock admitted a run")
        .to_owned();
    rt.campaign
        .drive_due_consult_attempt(rt.owned_campaign_ports(), &sent, now)
        .await;
    assert_eq!(broca.count("run.status"), 1);
    let stored = rt.store.get_llm_attempt(attempt_id).unwrap().unwrap();
    assert_eq!(
        stored.next_action_at,
        now + CONSULT_EVENT_BACKSTOP_MS,
        "the next probe waits for the backstop, not one second"
    );
    // The run ends: its event makes the attempt due and drives the consult, which
    // probes once more.
    assert!(rt.core_ctx.broca_run_events.apply(&RunEventNotice {
        kind: RunEventKind::Ended,
        run_id,
        session_ref: crate::bus::broca_run_events::session_ref_for(&root, &sent.session_id),
        epoch: "lineage-1".into(),
        seq: 9,
        event_key: format!("{:064x}", 9),
    }));
    tokio::time::timeout(Duration::from_secs(10), async {
        while broca.count("run.status") < 2 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("the run's end event re-probes the attempt");
    assert_eq!(broca.count("run.status"), 2);
}

#[tokio::test]
async fn classifier_run_event_harvests_a_result_only_validated_submission() {
    let rt = runtime();
    let broca = crate::runtime_tests::runner::llm_runner_consumer_ephemeral_route::EventBroca::new(
        Duration::ZERO,
        Duration::from_secs(1),
        "I classified the request as a design review.",
    );
    let plan = json!({"schema": 1, "route": "verdict", "class": "DESIGN_REVIEW",
            "evidence_mode": "shared", "execution_mode": "full-session",
            "panel_spec": {"size": 3, "class": null, "diversity": null,
                "iq_floor": null, "temperature_spread": null},
            "gather": true, "spec": null});
    // The validated value is available only on run.result, not on status.
    *broca.result_structured_output.lock().unwrap() = Some(json!({
        "mode": "final_text", "enforcement": "enforced", "validation": "passed",
        "value": plan, "skipped_siblings": [],
    }));
    let consumer = broca.consumer();
    rt.work.set_llm_runner_consumer_for_test(consumer.clone());
    broca.serve(&rt);
    let now = now_ms();
    let consult = create_runtime_consult(&rt, "ct_classifier_result_event", &[]);
    let attempt_id = "att_classifier_result_event";
    let mut payload = json!({"send_id": "send-classifier-result-event", "prompt": "classify"});
    crate::structured_output::attach_to_send(
        &crate::consult::reply_contracts::ATHENA_CLASSIFY_CONTRACT,
        &mut payload,
    )
    .unwrap();
    let payload = payload.to_string();
    rt.store
        .prepare_llm_attempt(
            &PrepareLlmAttemptInput {
                attempt_id: attempt_id.into(),
                consult_id: consult.consult_id.clone(),
                phase: ConsultPhase::Classify,
                round: -1,
                subject_key: "classifier".into(),
                attempt_n: 1,
                input_evidence_watermark: 0,
                payload_digest: payload_digest(&payload).unwrap(),
                send_payload_json: payload.clone(),
                registry_context_json: None,
                session_id: "session-classifier-result-event".into(),
                send_id: "send-classifier-result-event".into(),
                next_action_at: now,
            },
            now,
        )
        .unwrap();
    let FenceOutcome::Applied(sent) = rt
        .store
        .transition_llm_attempt(
            attempt_id,
            prefrontal_core::consult::AttemptTrigger::SendAcknowledged,
            now,
        )
        .unwrap()
    else {
        panic!("the attempt becomes sent")
    };
    let root = consult_attempt_session_bind(&sent, &consult.caller_directory);
    let receipt = consumer
        .send_frozen(&root, &sent.session_id, &payload)
        .await
        .unwrap();
    let run = receipt.run_id().unwrap().to_owned();
    rt.campaign
        .drive_due_consult_attempt(rt.owned_campaign_ports(), &sent, now)
        .await;
    assert_eq!(
        rt.store
            .get_llm_attempt(attempt_id)
            .unwrap()
            .unwrap()
            .next_action_at,
        now + CONSULT_EVENT_BACKSTOP_MS
    );
    tokio::time::timeout(Duration::from_secs(10), async {
        while rt.store.get_llm_attempt(attempt_id).unwrap().unwrap().state == LlmAttemptState::Sent
        {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("the completion event settles the classifier before the backstop");
    let settled = rt.store.get_llm_attempt(attempt_id).unwrap().unwrap();
    assert_eq!(settled.state, LlmAttemptState::Replied, "{settled:?}");
    let observations = rt
        .store
        .list_observe_runs(None, 50, Some("oneshot"))
        .unwrap();
    let observations = observations
        .iter()
        .filter(|row| row.run_key == run)
        .collect::<Vec<_>>();
    assert_eq!(observations.len(), 1);
    let detail: Value = serde_json::from_str(&observations[0].detail_json).unwrap();
    assert_eq!(
        detail["structuredOutput"]["harvestedFrom"],
        "structured_output"
    );
    assert_eq!(detail["structuredOutput"]["validation"], "passed");
    assert_eq!(broca.count("run.result"), 1);
}

pub(crate) fn seed_canceling_fanout_attempt_for_sweep(
    runtime: &ManagerRuntime,
    consult_id: &str,
    attempt_id: &str,
    cancel_requested_at: i64,
    cancel_grace_at: i64,
    now: i64,
) {
    let consult = create_runtime_consult(runtime, consult_id, &[]);
    let plan = json!({
        "schema": 1,
        "class": "EVALUATE",
        "evidence_mode": "shared",
        "execution_mode": "vocabulary-restricted",
        "panel_spec": {"size": 1, "iq_floor": 0, "diversity": "none"},
        "gather": false,
    });
    runtime
        .store
        .record_executable_plan(
            &consult.consult_id,
            consult.phase_epoch,
            &plan.to_string(),
            now,
        )
        .unwrap();
    let member = json!({"routeKey": "mock/fanout-member", "promptParams": {}});
    runtime
        .store
        .enter_fanout(
            ConsultPhase::Classify,
            consult.phase_epoch,
            &PanelRoundInput {
                consult_id: consult.consult_id.clone(),
                round: 0,
                panel_json: json!([member.clone()]).to_string(),
                runner_up_json: "[]".to_owned(),
                admission_snapshot_ref: "cancel-grace-test".to_owned(),
                shortfall_json: None,
                selection_meta_json: None,
            },
            now,
        )
        .unwrap();
    let input = PrepareLlmAttemptInput {
        attempt_id: attempt_id.to_owned(),
        consult_id: consult.consult_id,
        phase: ConsultPhase::Fanout,
        round: 0,
        subject_key: "slot0:mock/fanout-member".to_owned(),
        attempt_n: 1,
        input_evidence_watermark: 0,
        payload_digest: payload_digest("{}").unwrap(),
        send_payload_json: "{}".to_owned(),
        registry_context_json: Some(json!({"slot": 0, "member": member}).to_string()),
        session_id: format!("session-{attempt_id}"),
        send_id: format!("send-{attempt_id}"),
        next_action_at: now,
    };
    runtime
        .store
        .prepare_llm_attempt(&input, cancel_requested_at)
        .unwrap();
    runtime
        .store
        .transition_llm_attempt(
            attempt_id,
            prefrontal_core::consult::AttemptTrigger::SendAcknowledged,
            cancel_requested_at,
        )
        .unwrap();
    runtime
        .store
        .begin_canceling(
            &runtime.store.get_llm_attempt(attempt_id).unwrap().unwrap(),
            cancel_requested_at,
        )
        .unwrap();
    runtime
        .store
        .mark_cancel_attempted(attempt_id, cancel_grace_at, cancel_grace_at, now)
        .unwrap();
}

#[tokio::test]
async fn runner_054_held_consult_survives_cancel_grace_and_unstamped_orphan_sweep() {
    for unstamped in [false, true] {
        let rt = runtime();
        let now = now_ms();
        let id = "held-grace";
        seed_canceling_fanout_attempt_for_sweep(
            &rt,
            "ct-held-grace",
            id,
            now - 600_000,
            now - 1,
            now,
        );
        install_cancel_probe_script(&rt, Some(LlmRunnerLineageRunState::Paused), None, now);
        rt.campaign
            .consult_probe_script
            .lock()
            .unwrap()
            .as_mut()
            .unwrap()
            .status = crate::llm_runner_consumer::decode_run_status_with_held_calls_for_test(
            json!({
                "state":"paused", "held_calls":[{"call_key":"c","tool":"read","provider":"p","reason":"future_wait","held_at_ms":1}]
            }),
            true,
        );
        if unstamped {
            rusqlite::Connection::open(&rt.core_ctx.sqlite_path)
                .unwrap()
                .execute(
                    "UPDATE llm_attempt SET sent_at=NULL WHERE attempt_id=?1",
                    [id],
                )
                .unwrap();
        }
        assert_eq!(
            rt.campaign
                .run_cancel_grace_sweep(rt.owned_campaign_ports(), now)
                .await,
            0
        );
        assert_eq!(
            rt.store.get_llm_attempt(id).unwrap().unwrap().state,
            LlmAttemptState::Canceling
        );
        assert_eq!(
            rt.store
                .get_consult_snapshot("ct-held-grace")
                .unwrap()
                .unwrap()
                .attempts
                .len(),
            1
        );
    }
}

pub(super) fn valid_fanout_verdict_reply() -> String {
    json!({
        "based_on": "P0",
        "verdict_status": "final",
        "claims": [],
        "residual_gaps": [],
        "narrative": "The completed fanout member returned a valid critique."
    })
    .to_string()
}

#[tokio::test]
async fn mutation_proof_fanout_canceling_past_grace_resolves_and_rearms_its_slot_in_one_sweep_pass()
{
    let runtime = runtime();
    let now = now_ms();
    seed_canceling_fanout_attempt_for_sweep(
        &runtime,
        "ct-cancel-grace-fanout-rearm",
        "attempt-cancel-grace-fanout-rearm",
        now - CONSULT_CANCEL_GRACE_MS - 1_000,
        now - 1,
        now,
    );
    install_cancel_probe_script(
        &runtime,
        Some(LlmRunnerLineageRunState::Completed),
        None,
        now,
    );

    assert_eq!(
        runtime
            .campaign
            .run_cancel_grace_sweep(runtime.owned_campaign_ports(), now)
            .await,
        1
    );

    let snapshot = runtime
        .store
        .get_consult_snapshot("ct-cancel-grace-fanout-rearm")
        .unwrap()
        .unwrap();
    let predecessor = snapshot
        .attempts
        .iter()
        .find(|attempt| attempt.attempt_id == "attempt-cancel-grace-fanout-rearm")
        .expect("the canceled fanout attempt remains in history");
    assert_eq!(predecessor.state, LlmAttemptState::Superseded);
    assert!(snapshot.attempts.iter().any(|attempt| {
        attempt.phase == ConsultPhase::Fanout
            && attempt.subject_key == "slot0:mock/fanout-member"
            && attempt.attempt_n == 2
            && matches!(
                attempt.state,
                LlmAttemptState::Prepared | LlmAttemptState::Sent
            )
    }));
}

#[tokio::test]
async fn a_run_that_ended_on_its_own_keeps_the_no_result_label() {
    let runtime = runtime();
    let now = now_ms();
    let attempt_id = "attempt-no-result-label";
    seed_canceling_fanout_attempt_for_sweep(
        &runtime,
        "ct-no-result-label",
        attempt_id,
        now - CONSULT_CANCEL_GRACE_MS - 1_000,
        now - 1,
        now,
    );
    install_cancel_probe_script(
        &runtime,
        Some(LlmRunnerLineageRunState::Cancelled),
        None,
        now,
    );
    assert_eq!(
        runtime
            .campaign
            .run_cancel_grace_sweep(runtime.owned_campaign_ports(), now)
            .await,
        1
    );
    let predecessor = runtime.store.get_llm_attempt(attempt_id).unwrap().unwrap();
    let error: Value = serde_json::from_str(predecessor.error_json.as_deref().unwrap()).unwrap();
    assert_eq!(
        error["message"],
        "cancel grace expired after a terminal substrate run produced no usable result"
    );
    assert!(error.get("cause").is_none());
}

#[tokio::test(start_paused = true)]
async fn a_review_seat_still_streaming_after_thirty_minutes_is_not_cancelled() {
    let runtime = runtime();
    let created_at = now_ms();
    let clock = tokio::time::Instant::now();
    let attempt_id = "attempt-long-streaming-seat";
    seed_canceling_fanout_attempt_for_sweep(
        &runtime,
        "ct-long-streaming-seat",
        attempt_id,
        created_at,
        created_at,
        created_at,
    );
    rusqlite::Connection::open(&runtime.core_ctx.sqlite_path).unwrap().execute(
            "UPDATE llm_attempt SET state='sent', cancel_requested_at=NULL, cancel_grace_at=NULL WHERE attempt_id=?1",
            [attempt_id],
        ).unwrap();
    let streaming = |last_content_at_ms: i64| ConsultProbeScript {
        send_acknowledged: true,
        status: LlmRunnerStatusSnapshot {
            run_id: Some("run-streaming".into()),
            state: Some(LlmRunnerLineageRunState::Active),
            step: Some(crate::llm_runner_consumer::LlmRunnerStepStatus {
                attempt: 1,
                attempt_started_at_ms: created_at,
                last_content_at_ms: Some(last_content_at_ms),
                max_content_gap_ms: Some(10_700),
                max_content_gap_ended_at_ms: None,
                started_at_ms: created_at,
                step_id: 1,
            }),
            ..Default::default()
        },
        read: LlmRunnerReadSnapshot {
            messages: Vec::new(),
            lineage_state: crate::llm_runner_consumer::LlmRunnerLineageState {
                last_run_id: Some("run-streaming".into()),
                state: Some(LlmRunnerLineageRunState::Active),
                reason: None,
                pause_reason: None,
                error: None,
                usage: None,
            },
        },
    };
    let sent = runtime.store.get_llm_attempt(attempt_id).unwrap().unwrap();

    *runtime.campaign.consult_probe_script.lock().unwrap() = Some(streaming(created_at));
    runtime
        .campaign
        .drive_due_consult_attempt(runtime.owned_campaign_ports(), &sent, created_at)
        .await;
    tokio::time::advance(Duration::from_secs(30 * 60)).await;
    let now = created_at + clock.elapsed().as_millis() as i64;
    *runtime.campaign.consult_probe_script.lock().unwrap() = Some(streaming(now - 1_000));
    let sent = runtime.store.get_llm_attempt(attempt_id).unwrap().unwrap();
    runtime
        .campaign
        .drive_due_consult_attempt(runtime.owned_campaign_ports(), &sent, now)
        .await;
    let still_running = runtime.store.get_llm_attempt(attempt_id).unwrap().unwrap();
    assert_eq!(still_running.state, LlmAttemptState::Sent);
    assert_eq!(still_running.cancel_requested_at, None);
    assert!(still_running.next_action_at > now);
}

#[tokio::test]
async fn a_sent_attempt_settled_by_its_terminal_parent_gets_its_broca_run_cancelled_once() {
    let runtime = runtime();
    let now = now_ms();
    let consult_id = "ct-parent-terminal-run-cancel";
    let attempt_id = "attempt-parent-terminal-run-cancel";
    // Seed a sent attempt, begin cancelling it without the canceling driver ever
    // running (no run cancel sent), and let the terminal-parent reap settle it:
    // the same shape a terminalizing transaction leaves.
    seed_canceling_fanout_attempt_for_sweep(
        &runtime,
        consult_id,
        attempt_id,
        now - 1_000,
        now,
        now,
    );
    rusqlite::Connection::open(&runtime.core_ctx.sqlite_path)
        .unwrap()
        .execute(
            "UPDATE llm_attempt SET cancel_grace_at=NULL WHERE attempt_id=?1",
            [attempt_id],
        )
        .unwrap();
    rusqlite::Connection::open(&runtime.core_ctx.sqlite_path)
        .unwrap()
        .execute(
            "UPDATE consult SET phase='failed' WHERE consult_id=?1",
            [consult_id],
        )
        .unwrap();
    runtime
        .store
        .settle_canceling_attempts_on_terminal_consults(now)
        .unwrap();
    let settled = runtime.store.get_llm_attempt(attempt_id).unwrap().unwrap();
    assert_eq!(settled.state, LlmAttemptState::Canceled);
    assert!(
        settled.cancel_grace_at.is_none(),
        "no run cancel was ever sent"
    );
    install_cancel_probe_script(&runtime, Some(LlmRunnerLineageRunState::Active), None, now);

    // The periodic consult recovery pass runs the sweep.
    runtime
        .campaign
        .run_consult_recovery(runtime.owned_campaign_ports())
        .await;
    let stamped = runtime.store.get_llm_attempt(attempt_id).unwrap().unwrap();
    assert!(
        stamped.cancel_grace_at.is_some(),
        "the sweep records the cancel it sent"
    );
    assert_eq!(stamped.state, LlmAttemptState::Canceled);
    assert_eq!(
        runtime
            .campaign
            .cancel_parent_terminal_runs(runtime.campaign_ports(), now + 2)
            .await,
        0,
        "each run is cancelled once"
    );
}

#[tokio::test]
async fn fanout_canceling_within_grace_is_untouched_by_the_sweep() {
    let runtime = runtime();
    let now = now_ms();
    let grace_at = now + CONSULT_CANCEL_GRACE_MS;
    seed_canceling_fanout_attempt_for_sweep(
        &runtime,
        "ct-cancel-grace-fanout-within-grace",
        "attempt-cancel-grace-fanout-within-grace",
        now - 1_000,
        grace_at,
        now,
    );

    assert_eq!(
        runtime
            .campaign
            .run_cancel_grace_sweep(runtime.owned_campaign_ports(), now)
            .await,
        0
    );

    let snapshot = runtime
        .store
        .get_consult_snapshot("ct-cancel-grace-fanout-within-grace")
        .unwrap()
        .unwrap();
    assert_eq!(snapshot.attempts.len(), 1);
    assert_eq!(snapshot.attempts[0].state, LlmAttemptState::Canceling);
    assert_eq!(snapshot.attempts[0].cancel_grace_at, Some(grace_at));
}

#[tokio::test]
async fn fanout_canceling_past_grace_adopts_a_completed_valid_member_verdict() {
    let runtime = runtime();
    let now = now_ms();
    seed_canceling_fanout_attempt_for_sweep(
        &runtime,
        "ct-cancel-grace-fanout-adopt",
        "attempt-cancel-grace-fanout-adopt",
        now - CONSULT_CANCEL_GRACE_MS - 1_000,
        now - 1,
        now,
    );
    install_cancel_probe_script(
        &runtime,
        Some(LlmRunnerLineageRunState::Completed),
        Some(&valid_fanout_verdict_reply()),
        now,
    );

    assert_eq!(
        runtime
            .campaign
            .run_cancel_grace_sweep(runtime.owned_campaign_ports(), now)
            .await,
        1
    );

    let snapshot = runtime
        .store
        .get_consult_snapshot("ct-cancel-grace-fanout-adopt")
        .unwrap()
        .unwrap();
    assert_eq!(snapshot.attempts.len(), 1);
    assert_eq!(snapshot.attempts[0].state, LlmAttemptState::Replied);
    assert_eq!(snapshot.member_verdicts.len(), 1);
    assert_eq!(
        snapshot.member_verdicts[0].attempt_id,
        "attempt-cancel-grace-fanout-adopt"
    );
}

#[test]
fn cancel_grace_sweep_covers_every_ladder_attempt_kind() {
    let uncovered = LADDER_ATTEMPT_KINDS
        .into_iter()
        .filter(|phase| cancel_grace_resolution(*phase).is_none())
        .collect::<Vec<_>>();
    assert!(
        uncovered.is_empty(),
        "every attempt kind that can mint a retry must have cancel-grace coverage: {uncovered:?}"
    );
    assert_eq!(
        cancel_grace_resolution(ConsultPhase::Fanout),
        Some(CancelGraceResolution::ReenterPhaseLadder)
    );
    assert_eq!(
        cancel_grace_resolution(ConsultPhase::Classify),
        Some(CancelGraceResolution::ReplaceAtSameStrike)
    );
    assert_eq!(
        cancel_grace_resolution(ConsultPhase::Gather),
        Some(CancelGraceResolution::ReplaceAtSameStrike)
    );
}

#[tokio::test]
async fn drive_cap_cooldown_skips_the_hot_consult_and_clears_after_a_healthy_pass() {
    let runtime = runtime();
    let hot = create_runtime_consult(&runtime, "ct-drive-cap-hot", &[]);
    let sibling = create_runtime_consult(&runtime, "ct-drive-cap-sibling", &[]);
    let now = now_ms();
    for _ in 0..CONSULT_DRIVE_CAP_COOLDOWN_AFTER_PASSES {
        runtime
            .campaign
            .note_consult_drive_cap(&hot.consult_id, now);
    }

    runtime
        .campaign
        .drive_consult(runtime.owned_campaign_ports(), &hot.consult_id)
        .await;
    assert!(
        runtime.campaign.consult.has_drive_cap(&hot.consult_id),
        "the fourth pass must skip a consult cooled after three iteration-cap passes"
    );
    runtime
        .campaign
        .note_consult_drive_cap(&sibling.consult_id, now);
    runtime
        .store
        .prepare_llm_attempt(
            &PrepareLlmAttemptInput {
                attempt_id: "attempt-drive-cap-sibling".to_owned(),
                consult_id: sibling.consult_id.clone(),
                phase: ConsultPhase::Classify,
                round: -1,
                subject_key: "classifier".to_owned(),
                attempt_n: 1,
                input_evidence_watermark: 0,
                payload_digest: payload_digest("{}").unwrap(),
                send_payload_json: "{}".to_owned(),
                registry_context_json: None,
                session_id: "session-drive-cap-sibling".to_owned(),
                send_id: "send-drive-cap-sibling".to_owned(),
                next_action_at: now.saturating_add(60_000),
            },
            now,
        )
        .unwrap();
    runtime
        .campaign
        .drive_consult(runtime.owned_campaign_ports(), &sibling.consult_id)
        .await;
    assert!(
        !runtime.campaign.consult.has_drive_cap(&sibling.consult_id),
        "a cooled sibling must not prevent another consult from driving"
    );

    runtime
        .campaign
        .consult
        .set_drive_cap_cooldown(&hot.consult_id, now - 1);
    runtime
        .store
        .prepare_llm_attempt(
            &PrepareLlmAttemptInput {
                attempt_id: "attempt-drive-cap-hot".to_owned(),
                consult_id: hot.consult_id.clone(),
                phase: ConsultPhase::Classify,
                round: -1,
                subject_key: "classifier".to_owned(),
                attempt_n: 1,
                input_evidence_watermark: 0,
                payload_digest: payload_digest("{}").unwrap(),
                send_payload_json: "{}".to_owned(),
                registry_context_json: None,
                session_id: "session-drive-cap-hot".to_owned(),
                send_id: "send-drive-cap-hot".to_owned(),
                next_action_at: now.saturating_add(60_000),
            },
            now,
        )
        .unwrap();
    runtime
        .campaign
        .drive_consult(runtime.owned_campaign_ports(), &hot.consult_id)
        .await;
    assert!(
        !runtime.campaign.consult.has_drive_cap(&hot.consult_id),
        "a pass that finishes below the iteration cap clears its cooldown history"
    );
}

#[tokio::test]
async fn await_children_terminalizes_after_ten_cooled_child_cycles_and_wakes_the_caller() {
    let runtime = runtime();
    runtime
        .store
        .register_inbox_test_heads_for_parents()
        .unwrap();
    let parent = create_runtime_consult(&runtime, "ct-parent-cooled-child", &[]);
    let child = create_runtime_consult(&runtime, "ct-child-terminal-refusing", &[]);
    let digest = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";
    let envelope = json!({
        "requested_plan": {},
        "executed_plan": {},
        "clamps": [],
        "requested_panel_of_one": false,
        "parent_plan_digest": digest,
    })
    .to_string();
    let conn = rusqlite::Connection::open(&runtime.core_ctx.sqlite_path).unwrap();
    conn.execute("DROP TRIGGER consult_role_transition_guard", [])
        .unwrap();
    conn.execute(
            "UPDATE consult SET consult_role='partition_parent',phase='await_children',phase_epoch=1 WHERE consult_id=?1",
            rusqlite::params![parent.consult_id],
        )
        .unwrap();
    conn.execute(
            "UPDATE consult SET consult_role='partition_child',parent_consult_id=?2,partition_id=1,partition_generation=0,phase='gather',phase_epoch=0 WHERE consult_id=?1",
            rusqlite::params![child.consult_id, parent.consult_id],
        )
        .unwrap();
    conn.execute(
            "INSERT INTO consult_partition (parent_consult_id,partition_id,generation,fence_json,fence_digest,estimated_input_tokens,what_changed_json,splitter_basis,graph_coverage_basis_points,plan_digest,active,child_consult_id,lineage_json,created_at) VALUES (?1,1,0,'[]',?2,0,'[]','path_family_fallback',0,?2,1,?3,'[]',?4)",
            rusqlite::params![parent.consult_id, digest, child.consult_id, now_ms()],
        )
        .unwrap();
    conn.execute(
            "INSERT INTO seeded_plan_envelope (child_consult_id,parent_consult_id,partition_id,generation,envelope_json,envelope_digest,created_at) VALUES (?1,?2,1,0,?3,?4,?5)",
            rusqlite::params![child.consult_id, parent.consult_id, envelope, digest, now_ms()],
        )
        .unwrap();
    drop(conn);
    runtime.campaign.consult.set_drive_cap(
        child.consult_id.clone(),
        CONSULT_DRIVE_CAP_COOLDOWN_AFTER_PASSES,
        now_ms().saturating_add(CONSULT_DRIVE_CAP_COOLDOWN_MS),
    );
    let snapshot = runtime
        .store
        .get_consult_drive_snapshot(&parent.consult_id)
        .unwrap()
        .unwrap();
    for _ in 0..PARTITION_CHILD_SKIP_CYCLE_CAP {
        assert!(!runtime
            .campaign
            .drive_partition_parent_await_children(runtime.owned_campaign_ports(), &snapshot)
            .await
            .unwrap());
    }

    let terminal = runtime
        .store
        .get_consult(&parent.consult_id)
        .unwrap()
        .unwrap();
    assert_eq!(terminal.phase, LifecyclePhase::Failed);
    assert_eq!(
        terminal.terminal_reason.as_deref(),
        Some("partition_child_drive_cap_exhausted")
    );
    assert!(crate::inbox::family_a::legacy_notice_payload_for_tests(
        &runtime.store,
        &format!("notify-consult-{}", parent.consult_id)
    )
    .is_some());
}

#[tokio::test]
async fn invariant_store_error_terminalizes_after_one_drive_failure_with_its_verbatim_message() {
    let runtime = runtime();
    let consult = create_runtime_consult(&runtime, "ct-invariant-drive-failure", &[]);
    let plan = json!({
        "schema": 1,
        "class": "AUDIT",
        "evidence_mode": "shared",
        "execution_mode": "vocabulary-restricted",
        "panel_spec": {"size": 1, "diversity": "none"},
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
    let snapshot = runtime
        .store
        .get_consult_snapshot(&consult.consult_id)
        .unwrap()
        .unwrap();
    let error = ManagerOpError::store(prefrontal_core::consult::ConsultStoreError::invariant(
        "partition assessment digest is invalid",
    ));
    assert_eq!(error.code, "store_invariant");

    runtime
        .campaign
        .escalate_repeated_drive_failure(
            runtime.owned_campaign_ports(),
            &consult.consult_id,
            &snapshot,
            error.code,
            &error.message,
        )
        .await;

    let terminal = runtime
        .store
        .get_consult(&consult.consult_id)
        .unwrap()
        .unwrap();
    assert_eq!(terminal.phase, LifecyclePhase::Failed);
    assert_eq!(
        terminal.terminal_reason.as_deref(),
        Some("consult store: partition assessment digest is invalid")
    );
    assert!(
        runtime
            .campaign
            .consult
            .drive_failure_strikes(&consult.consult_id)
            .is_none(),
        "an invariant error must not consume retry strikes"
    );
}

#[tokio::test]
async fn transient_different_messages_still_ladder_to_the_drive_failure_cap() {
    let runtime = runtime();
    let consult = create_runtime_consult(&runtime, "ct-transient-drive-failure", &[]);
    let plan = json!({
        "schema": 1,
        "class": "AUDIT",
        "evidence_mode": "shared",
        "execution_mode": "vocabulary-restricted",
        "panel_spec": {"size": 1, "diversity": "none"},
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
    let snapshot = runtime
        .store
        .get_consult_snapshot(&consult.consult_id)
        .unwrap()
        .unwrap();
    // Store-busy failures are transient and two different messages do not prove a
    // deterministic loop, so they still ride the existing consecutive-failure cap.
    let error = ManagerOpError {
        code: "store_error",
        message: "database is locked".to_string(),
    };
    assert_eq!(
        classify_drive_failure(error.code, &error.message),
        DriveFailureClass::Transient
    );

    const CAP: u32 = 20;
    for strike in 1..CAP {
        let message = format!("database is locked transient-{strike}");
        runtime
            .campaign
            .escalate_repeated_drive_failure(
                runtime.owned_campaign_ports(),
                &consult.consult_id,
                &snapshot,
                error.code,
                &message,
            )
            .await;
        let live = runtime
            .store
            .get_consult(&consult.consult_id)
            .unwrap()
            .unwrap();
        assert_ne!(
            live.phase,
            LifecyclePhase::Failed,
            "a transient failure must not terminalize before the cap (strike {strike})"
        );
    }
    assert_eq!(
        runtime
            .campaign
            .consult
            .drive_failure_strikes(&consult.consult_id)
            .unwrap(),
        CAP - 1,
        "transient failures must accumulate retry strikes"
    );

    // The failure at the consecutive-failure cap terminalizes the consult, preserving the
    // existing retry policy for transient failures.
    runtime
        .campaign
        .escalate_repeated_drive_failure(
            runtime.owned_campaign_ports(),
            &consult.consult_id,
            &snapshot,
            error.code,
            "database is locked transient-20",
        )
        .await;
    let terminal = runtime
        .store
        .get_consult(&consult.consult_id)
        .unwrap()
        .unwrap();
    assert_eq!(terminal.phase, LifecyclePhase::Failed);
    assert!(
        terminal
            .terminal_reason
            .as_deref()
            .is_some_and(|reason| reason.contains("drive_failure_exhausted")),
        "a transient failure must still terminalize with the generic exhausted line at the cap"
    );
}

#[tokio::test]
async fn raw_constraint_failures_use_the_repeat_backstop_only_for_spec() {
    let runtime = runtime();
    let consult = create_runtime_consult(&runtime, "ct-check-constraint-drive-failure", &[]);
    let plan = json!({
        "schema": 1,
        "class": "AUDIT",
        "evidence_mode": "shared",
        "execution_mode": "vocabulary-restricted",
        "panel_spec": {"size": 1, "diversity": "none"},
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
    let snapshot = runtime
        .store
        .get_consult_snapshot(&consult.consult_id)
        .unwrap()
        .unwrap();
    // A raw CHECK refusal needs an identical repeat in a spec drive.
    // Verdict drives still treat it as transient.
    let error = ManagerOpError {
            code: "store_error",
            message: "record_spec_round: CHECK constraint failed: round>=-1 AND (consult_kind='campaign' OR round<=8)".to_string(),
        };
    assert_eq!(
        classify_drive_failure_for_kind(ConsultKind::Spec, error.code, &error.message),
        DriveFailureClass::DeterministicShape,
        "a spec CHECK refusal must get a retry before terminalizing"
    );
    for non_spec in [ConsultKind::Verdict] {
        assert_eq!(
            classify_drive_failure_for_kind(non_spec, error.code, &error.message),
            DriveFailureClass::Transient,
            "a {non_spec:?} CHECK refusal must stay transient (billing park/freeze regression)"
        );
    }
    let unique = "ask store: prefrontal store: storage backend: UNIQUE constraint failed: ask_requests.task_id";
    assert_eq!(
        classify_drive_failure_for_kind(ConsultKind::Spec, "store_error", unique),
        DriveFailureClass::DeterministicShape,
        "a spec UNIQUE refusal must get a retry before terminalizing"
    );
    assert_eq!(
        classify_drive_failure_for_kind(ConsultKind::Verdict, "store_error", unique),
        DriveFailureClass::Transient,
    );

    // Flow half of the same scope rule: this consult is VERDICT kind, so the CHECK
    // failure must NOT terminalize it first-pass - it counts a strike and the consult
    // stays alive.
    runtime
        .campaign
        .escalate_repeated_drive_failure(
            runtime.owned_campaign_ports(),
            &consult.consult_id,
            &snapshot,
            error.code,
            &error.message,
        )
        .await;

    let alive = runtime
        .store
        .get_consult(&consult.consult_id)
        .unwrap()
        .unwrap();
    assert_ne!(
        alive.phase,
        LifecyclePhase::Failed,
        "a non-spec CHECK failure must not terminalize on first detection"
    );
    assert_eq!(
        runtime
            .campaign
            .consult
            .drive_failure_strikes(&consult.consult_id),
        Some(1),
        "a non-spec CHECK failure consumes a strike like any transient"
    );

    let transient = create_runtime_consult(&runtime, "ct-check-constraint-transient-sibling", &[]);
    runtime
        .store
        .record_executable_plan(
            &transient.consult_id,
            transient.phase_epoch,
            &plan.to_string(),
            now_ms(),
        )
        .unwrap();
    let transient_snapshot = runtime
        .store
        .get_consult_snapshot(&transient.consult_id)
        .unwrap()
        .unwrap();
    let transient_error = ManagerOpError {
        code: "store_error",
        message: "database is locked".to_string(),
    };
    assert_eq!(
        classify_drive_failure(transient_error.code, &transient_error.message),
        DriveFailureClass::Transient
    );
    runtime
        .campaign
        .escalate_repeated_drive_failure(
            runtime.owned_campaign_ports(),
            &transient.consult_id,
            &transient_snapshot,
            transient_error.code,
            &transient_error.message,
        )
        .await;
    let live = runtime
        .store
        .get_consult(&transient.consult_id)
        .unwrap()
        .unwrap();
    assert_ne!(
        live.phase,
        LifecyclePhase::Failed,
        "a transient failure must still retry instead of terminalizing on first detection"
    );
    assert_eq!(
        runtime
            .campaign
            .consult
            .drive_failure_strikes(&transient.consult_id)
            .unwrap(),
        1,
        "a transient failure must accumulate a retry strike"
    );
}

#[test]
fn classify_drive_failure_marks_deterministic_classes() {
    // Draft drift by message shape, even under an otherwise transient-looking code.
    assert_eq!(
        classify_drive_failure("store_error", "draft bytes changed since classification"),
        DriveFailureClass::Deterministic
    );
    assert_eq!(
        classify_drive_failure(
            "executor_error",
            "draft_drifted: draft bytes changed since classification"
        ),
        DriveFailureClass::Deterministic
    );
    assert_eq!(
        classify_drive_failure("draft_invalid", "spec draft shape validation failed"),
        DriveFailureClass::Deterministic
    );
    // A corrupt/unparseable persisted value, by code.
    assert_eq!(
        classify_drive_failure("corrupt_data", "clarifications record: expected value"),
        DriveFailureClass::Deterministic
    );
    // A store CHECK-constraint / schema violation, by code.
    assert_eq!(
        classify_drive_failure("store_invariant", "consult store: CHECK constraint failed"),
        DriveFailureClass::Deterministic
    );
    let successor_error = ManagerOpError::from(prefrontal_core::campaign::CampaignStoreError(
        "spec_refire_live_successor_exists: winner ct_successor".to_string(),
    ));
    assert_eq!(successor_error.code, "spec_refire_live_successor_exists");
    assert!(successor_error.message.contains("ct_successor"));
    assert_eq!(
        classify_drive_failure(successor_error.code, &successor_error.message),
        DriveFailureClass::Deterministic
    );
    // A raw SQLite CHECK refusal lacks the typed invariant classification.
    assert_eq!(
            classify_drive_failure_for_kind(
                ConsultKind::Spec,
                "store_error",
                "record_spec_round: CHECK constraint failed: round>=-1 AND (consult_kind='campaign' OR round<=8)"
            ),
            DriveFailureClass::DeterministicShape
        );
    // This models the post-retry case: the continuation mechanism has already used
    // its single retry, so a repeated reply-schema error is deterministic.
    assert_eq!(
        classify_drive_failure("aggregator_reply_schema", "invalid type: sequence"),
        DriveFailureClass::Deterministic
    );
}

/// The missing-catalog window after every core restart is an environment wait, never a
/// strike: two identical occurrences would otherwise trip the exact-repeat backstop and
/// terminalize every live consult seconds after a deploy.
#[test]
fn drive_failure_without_tool_catalog_is_an_environment_wait() {
    assert!(drive_failure_is_environment_wait(
        crate::persona::wire::codes::TOOL_CATALOG_UNAVAILABLE,
        ""
    ));
    assert!(!drive_failure_is_environment_wait(
        "store_error",
        "disk full"
    ));
    assert!(!drive_failure_is_environment_wait("corrupt_data", ""));
    // A held campaign lease frees on its own TTL and must not spend a strike.
    assert!(drive_failure_is_environment_wait(
        "store_error",
        crate::campaign::CAMPAIGN_LEASE_HELD_MESSAGE
    ));
}

/// Durable expiry dispositions distinguish a terminal replay from an outage retry.
#[test]
fn grace_replay_is_bounded_to_two_terminal_expiries() {
    let terminal = r#"{"code":"cancel_grace_terminal_without_result_superseded"}"#;
    let rt = runtime();
    let now = now_ms();
    for (i, code) in [
        "cancel_grace_terminal_without_result_superseded",
        "cancel_grace_missing_run_superseded",
        "cancel_grace_unqueryable_run_superseded",
        "cancel_grace_active_run_superseded",
    ]
    .iter()
    .enumerate()
    {
        let consult_id = format!("ct-grace-disposition-{i}");
        let attempt_id = format!("grace-disposition-{i}-grace-replacement");
        seed_canceling_attempt_for_sweep(
            &rt,
            &consult_id,
            &attempt_id,
            now - 1000,
            Some(now - 1),
            true,
            1,
            now,
        );
        assert!(
            !rt.campaign
                .grace_replay_is_exhausted(rt.campaign_ports(), &attempt_id, terminal)
                .unwrap(),
            "a name alone is not lineage"
        );
        let snapshot = rt.store.get_consult_snapshot(&consult_id).unwrap().unwrap();
        let replacement = rt
            .campaign
            .resolve_canceling_after_grace(
                rt.campaign_ports(),
                &snapshot.consult,
                &snapshot.attempts[0],
                &json!({"code":code}).to_string(),
                now,
            )
            .unwrap()
            .unwrap();
        assert_eq!(
            rt.campaign
                .grace_replay_is_exhausted(rt.campaign_ports(), &replacement.attempt_id, terminal)
                .unwrap(),
            i == 0
        );
        assert!(!rt
            .campaign
            .grace_replay_is_exhausted(
                rt.campaign_ports(),
                &replacement.attempt_id,
                r#"{"code":"cancel_grace_missing_run_superseded"}"#
            )
            .unwrap());
    }
}

#[test]
fn classify_drive_failure_marks_transient_classes() {
    assert_eq!(
        classify_drive_failure("store_error", "database is locked"),
        DriveFailureClass::Transient
    );
    assert_eq!(
        classify_drive_failure("executor_error", "provider unavailable"),
        DriveFailureClass::Transient
    );
    assert_eq!(
        classify_drive_failure("store_error", "timeout waiting for outcome"),
        DriveFailureClass::Transient
    );
    // The two corrupt_data conditions the consult-recovery pass repairs stay transient so
    // recovery can land its fix before the consult is terminalized.
    assert_eq!(
        classify_drive_failure("corrupt_data", "merge has no surviving panel members"),
        DriveFailureClass::Transient
    );
    assert_eq!(
        classify_drive_failure(
            "corrupt_data",
            "settled consult classification has no executable plan"
        ),
        DriveFailureClass::Transient
    );
}

#[test]
fn consult_generation_lifts_only_non_limit_broca_controls() {
    assert_eq!(
        consult_generation_config(&json!({
            "maxOutputTokens": 8192,
            "temperature": 0.2,
            "topP": 0.9,
            "stopSequences": ["END"],
            "reasoningEffort": "high"
        })),
        json!({
            "top_p": 0.9,
            "stop_sequences": ["END"]
        })
    );
}

#[test]
fn consult_prepare_corrects_pasted_trailing_newline_total() {
    let runtime = runtime();
    let root = runtime
        .core_ctx
        .project_root
        .join("consult-pasted-total-repo");
    std::fs::create_dir_all(root.join("src")).unwrap();
    let content: String = (1..=41).map(|line| format!("line {line}\n")).collect();
    assert_eq!(content.lines().count(), 41, "fixture ends with a newline");
    std::fs::write(root.join("src/lib.rs"), &content).unwrap();
    let context = ConsultGatherRegistryContext {
        excluded_prefixes: Vec::new(),
        frozen_excerpts: Vec::new(),
        git_head: Some("head-consult-pasted-total".to_string()),
        gather_root: Some(root),
        allowed_source_tools: Some(BTreeSet::from(["read".to_string()])),
        max_package_tokens: None,
    };
    let mut draft = snippet_draft("read", "model-head", &content);
    if let EvidencePayload::Snippet(snippet) = &mut draft.payload {
        snippet.end_line = 41;
        snippet.file_total_lines = 42;
        snippet.complete = Some(false);
    }

    let prepared = prepare_consult_evidence_drafts(&context, draft).expect("prepare snippet");
    let EvidencePayload::Snippet(snippet) = &prepared[0].0.payload else {
        panic!("expected snippet payload");
    };
    assert_eq!(snippet.file_total_lines, 41);
    assert_eq!(
        snippet.complete,
        Some(false),
        "mechanical totals do not erase a model-declared incomplete extent"
    );
}

#[test]
fn pointed_oversize_tool_call_staging_splits_and_deduplicates_on_replay() {
    let runtime = runtime();
    let root = runtime.core_ctx.project_root.join("oversize-staging-repo");
    std::fs::create_dir_all(root.join("src")).unwrap();
    let content: String = (1..=190)
        .map(|line| format!("line-{line:04}: {}\n", "y".repeat(90)))
        .collect();
    std::fs::write(root.join("src/lib.rs"), content).unwrap();

    let consult = create_runtime_consult(&runtime, "ct-oversize-staging", &[]);
    runtime
        .store
        .transition_consult(
            &consult.consult_id,
            ConsultPhase::Classify,
            consult.phase_epoch,
            ConsultPhase::Gather,
            -1,
            2,
        )
        .unwrap();
    let gather_consult = runtime
        .store
        .get_consult(&consult.consult_id)
        .unwrap()
        .unwrap();
    let attempt = runtime
        .campaign
        .prepare_consult_attempt(
            runtime.owned_campaign_ports(),
            &gather_consult,
            ConsultPhase::Gather,
            -1,
            "",
            1,
            "mock/model",
            json!({}),
            "gather".into(),
            None,
            Value::Array(Vec::new()),
            None,
            Some(
                serde_json::to_string(&ConsultGatherRegistryContext {
                    excluded_prefixes: Vec::new(),
                    frozen_excerpts: Vec::new(),
                    git_head: None,
                    gather_root: Some(root.clone()),
                    allowed_source_tools: Some(BTreeSet::from(["read".to_string()])),
                    max_package_tokens: None,
                })
                .unwrap(),
            ),
        )
        .unwrap();
    runtime
        .store
        .transition_llm_attempt(
            &attempt.attempt_id,
            prefrontal_core::consult::AttemptTrigger::SendAcknowledged,
            3,
        )
        .unwrap();

    let context =
        prefrontal_campaign::gather_evidence::runtime::consult_gather_registry_context(&attempt)
            .unwrap();
    let pointed = serde_json::from_value::<EvidenceUnitDraft>(serde_json::json!({
        "kind": "snippet",
        "path": "src/lib.rs",
        "startLine": 1,
        "endLine": 190,
        "source": { "tool": "read", "args": { "filePath": "src/lib.rs" } },
    }))
    .unwrap();
    let first = runtime
        .campaign
        .stage_consult_evidence_draft(
            runtime.campaign_ports(),
            &attempt.attempt_id,
            "tc-oversize",
            &context,
            pointed.clone(),
            4,
        )
        .expect("staged pointed snippet is split");
    let replay = runtime
        .campaign
        .stage_consult_evidence_draft(
            runtime.campaign_ports(),
            &attempt.attempt_id,
            "tc-oversize",
            &context,
            pointed,
            5,
        )
        .expect("replay is idempotent");
    assert_eq!(first, replay);
    let staged = runtime
        .store
        .list_evidence_staging(&attempt.attempt_id)
        .unwrap();
    assert_eq!(
        staged.len(),
        2,
        "split units are staged without duplication"
    );
    assert_eq!(staged[0].tool_call_key, "tc-oversize");
    assert_eq!(staged[1].tool_call_key, "tc-oversize:split-1");
}

/// Write `files` (path, exact byte size) with distinctive text into the evidence
/// repo and commit them, so the tree stays clean for the gather. Returns each
/// path with its full content.
fn commit_named_files(repo: &Path, files: &[(&str, usize)]) -> Vec<(String, String)> {
    let mut written = Vec::new();
    for (path, size) in files {
        let mut text = String::new();
        let mut line = 0usize;
        while text.len() < *size {
            text.push_str(&format!("{path} line {line}\n"));
            line += 1;
        }
        text.truncate(*size);
        let full = repo.join(path);
        if let Some(parent) = full.parent() {
            std::fs::create_dir_all(parent).unwrap();
        }
        std::fs::write(&full, &text).unwrap();
        evidence_git(repo, &["add", path]);
        written.push((path.to_string(), text));
    }
    evidence_git(repo, &["commit", "-q", "-m", "named files"]);
    written
}

/// Record a classification of `class` with a gather for a fired consult, then
/// drive it: classification, round-0 panel selection, and the move to gather.
async fn classify_and_drive(runtime: &Arc<ManagerRuntime>, consult_id: &str, class: &str) {
    let consult = runtime.store.get_consult(consult_id).unwrap().unwrap();
    let plan = json!({
        "schema": 1,
        "class": class,
        "evidence_mode": "shared",
        "execution_mode": "vocabulary-restricted",
        "panel_spec": { "size": 1, "iq_floor": 0, "diversity": "none", "class": class },
        "gather": true
    });
    let classify = runtime
        .campaign
        .prepare_consult_attempt(
            runtime.owned_campaign_ports(),
            &consult,
            ConsultPhase::Classify,
            -1,
            "",
            1,
            "mock/classifier",
            json!({}),
            "classify".into(),
            None,
            Value::Array(Vec::new()),
            None,
            None,
        )
        .unwrap();
    runtime
        .store
        .transition_llm_attempt(
            &classify.attempt_id,
            prefrontal_core::consult::AttemptTrigger::SendAcknowledged,
            now_ms(),
        )
        .unwrap();
    runtime
        .store
        .record_classify_result(
            &classify.attempt_id,
            Some(&plan.to_string()),
            None,
            false,
            now_ms(),
        )
        .unwrap();
    runtime
        .campaign
        .drive_consult(runtime.owned_campaign_ports(), consult_id)
        .await;
}

/// A roster whose smallest context window is 500k tokens exercises deriving the
/// package ceiling from the seated models rather than using one fixed class ceiling.
const SPECIMEN_ROSTER: [(&str, Option<u64>); 6] = [
    ("xai/grok-4.7", Some(500_000)),
    ("openai/gpt-6-astra", Some(572_000)),
    ("anthropic/claude-opus-5-5", Some(1_000_000)),
    ("anthropic/claude-fable-5-1", Some(1_000_000)),
    ("antigravity/gemini-3.8-flash", Some(1_048_576)),
    ("moonshot/k3", Some(1_048_576)),
];

/// A DESIGN_REVIEW naming ~285 KB (~95k tokens) of files, eight in the prompt
/// at the pinned tree and one through evidence.include, must seat when the
/// roster's smallest window is 500k. Deriving the ceiling from the seats keeps
/// every named file whole instead of applying a fixed 40k excerpt ceiling.
#[tokio::test]
async fn specimen_design_review_seats_with_every_named_file_whole_for_every_seat() {
    let (runtime, routing) = runtime_with_seated_panel(&SPECIMEN_ROSTER);
    let repo = prepare_evidence_test_repo(&runtime, "specimen-design-review");
    let files = commit_named_files(
        &repo,
        &[
            ("docs/design.md", 59_000),
            ("docs/brief.md", 8_000),
            ("docs/rulings.md", 30_000),
            ("docs/kickoff.md", 10_000),
            ("docs/survey.md", 50_000),
            ("docs/report-a.md", 30_000),
            ("docs/report-b.md", 30_000),
            ("docs/ARCHITECTURE.md", 40_000),
            ("docs/spec.md", 28_000),
        ],
    );
    let prompt_named = files
        .iter()
        .filter(|(path, _)| path != "docs/spec.md")
        .map(|(path, _)| path.as_str())
        .collect::<Vec<_>>()
        .join(" ");
    let mut params = evidence_test_params(
        &runtime,
        &repo,
        &format!("Design review of the extension design. Read {prompt_named} and check it"),
    );

    params["evidence"] = json!({ "include": ["docs/spec.md"] });
    let ack = runtime
        .campaign
        .athena_consult_op(runtime.owned_campaign_ports(), params)
        .await
        .unwrap();
    let consult_id = ack["consultId"].as_str().unwrap().to_string();

    classify_and_drive(&runtime, &consult_id, "DESIGN_REVIEW").await;
    let consult = runtime.store.get_consult(&consult_id).unwrap().unwrap();
    assert_eq!(
        consult.phase,
        ConsultPhase::Gather.into(),
        "{:?}",
        consult.terminal_reason
    );
    let named = named_path_units(&runtime, &consult_id)
        .into_iter()
        .filter_map(|unit| match unit.payload {
            EvidencePayload::Include(include) => Some(include),
            _ => None,
        })
        .collect::<Vec<_>>();
    assert_eq!(named.len(), files.len(), "every named file is frozen whole");
    let named_tokens: u64 = named.iter().map(|file| file.bytes.div_ceil(3)).sum();
    assert!(
        named_tokens > 90_000,
        "the specimen is ~95k tokens: {named_tokens}"
    );

    let calls_before_fanout = routing.panel_select_calls.lock().unwrap().len();
    assert!(
        calls_before_fanout > 0,
        "seating and ceiling estimation use routing"
    );
    // Simulate the gather landing more context after the panel was selected, then
    // enter fanout: the seats must read everything gathered, not the selection-time
    // evidence watermark.
    let selection_watermark =
        runtime.store.list_panel_rounds(&consult_id).unwrap()[0].evidence_watermark;
    let conn = rusqlite::Connection::open(&runtime.core_ctx.sqlite_path).unwrap();
    conn.execute(
        "UPDATE consult SET gather_done_at=?1, next_unit_seq=next_unit_seq+2 WHERE consult_id=?2",
        rusqlite::params![now_ms(), consult_id],
    )
    .unwrap();
    drop(conn);
    runtime.expire_consult_drive_retry_for_tests(&consult_id);
    runtime
        .campaign
        .drive_consult(runtime.owned_campaign_ports(), &consult_id)
        .await;
    let snapshot = runtime
        .store
        .get_consult_snapshot(&consult_id)
        .unwrap()
        .unwrap();
    assert_eq!(
        snapshot
            .panel_round
            .as_ref()
            .map(|round| round.evidence_watermark),
        Some(selection_watermark + 2),
        "entering fanout moves the preselected panel's watermark past the gathered units"
    );
    assert_eq!(snapshot.consult.phase, ConsultPhase::Fanout.into());
    let panel_round = snapshot.panel_round.clone().expect("round 0 is seated");
    assert_eq!(
        panel_round.evidence_watermark,
        snapshot.consult.next_unit_seq - 1
    );
    let members: Vec<Option<PanelMember>> = serde_json::from_str(&panel_round.panel_json).unwrap();
    assert_eq!(members.iter().flatten().count(), SPECIMEN_ROSTER.len());
    assert_eq!(
        routing.panel_select_calls.lock().unwrap().len(),
        calls_before_fanout,
        "fanout replays the frozen panel without a new selection or estimate"
    );

    for (slot, member) in members.iter().enumerate() {
        let member = member.as_ref().unwrap();
        let attempt = runtime
            .campaign
            .prepare_member_attempt(
                runtime.owned_campaign_ports(),
                &snapshot,
                slot,
                member,
                None,
                1,
                true,
            )
            .await
            .unwrap();
        let payload: Value = serde_json::from_str(&attempt.send_payload_json).unwrap();
        let prompt = payload["prompt"].as_str().unwrap();
        for (path, text) in &files {
            assert!(
                prompt.contains(text.as_str()),
                "seat {} is missing part of {path}",
                member.route_key
            );
        }
    }
}

/// Capacity preflight must not pay a classifier or gatherer to discover that
/// required source cannot fit the available seats.
#[tokio::test]
async fn explicit_files_over_the_available_ceiling_refuse_before_any_model() {
    let (runtime, routing) =
        runtime_with_seated_panel(&[("big/seat", Some(1_000_000)), ("tiny/seat", Some(80_010))]);
    let repo = prepare_evidence_test_repo(&runtime, "seated-refusal");
    commit_named_files(&repo, &[("notes.md", 60)]);
    let mut params = evidence_test_params(&runtime, &repo, "Evaluate notes.md for us");
    params["evidence"] = json!({ "include": ["notes.md"] });

    let error = runtime
        .campaign
        .athena_consult_op(runtime.owned_campaign_ports(), params)
        .await
        .unwrap_err();
    assert_eq!(error.code, "evidence_include_exceeds_budget");
    let reason = &error.message;
    assert!(
        reason.contains("notes.md (60 bytes, ~20 tokens)"),
        "{reason}"
    );
    assert!(
        reason.contains("5 tokens, set by tiny/seat (context window 80010 tokens)"),
        "{reason}"
    );
    assert_no_model_attempts(&runtime);
    assert!(
        routing.select_calls.lock().unwrap().is_empty(),
        "no gatherer route was even selected"
    );
}

/// Includes at the selected panel's evidence-size limit are accepted; one
/// token over is refused before classification.
#[tokio::test]
async fn class_policy_seating_checks_the_include_ceiling_boundary() {
    for (bytes, admitted) in [(15usize, true), (16usize, false)] {
        let (runtime, _) = runtime_with_seated_panel(&[
            ("big/seat", Some(1_000_000)),
            ("tiny/seat", Some(80_010)),
        ]);
        let repo = prepare_evidence_test_repo(&runtime, &format!("agreement-{bytes}"));
        commit_named_files(&repo, &[("named.md", bytes)]);
        let mut params = evidence_test_params(&runtime, &repo, "Evaluate the supplied file");
        params["evidence"] = json!({"include":["named.md"]});
        let fired = runtime
            .campaign
            .athena_consult_op(runtime.owned_campaign_ports(), params)
            .await;
        if admitted {
            let fired = fired.unwrap();
            let id = fired["consultId"].as_str().unwrap();
            classify_and_drive(&runtime, id, "EVALUATE").await;
            let consult = runtime.store.get_consult(id).unwrap().unwrap();
            assert_eq!(
                consult.phase,
                ConsultPhase::Gather.into(),
                "{:?}",
                consult.terminal_reason
            );
            let rounds = runtime.store.list_panel_rounds(id).unwrap();
            let seated = prefrontal_core::consult::panel_rows_package_ceiling(
                rounds.iter().map(|round| round.panel_json.as_str()),
            )
            .unwrap();
            assert_eq!(seated.tokens, 5);
            assert_eq!(seated.route_key, "tiny/seat");
        } else {
            let error = fired.unwrap_err();
            let reason = &error.message;
            assert!(reason.contains("5 tokens, set by tiny/seat"), "{reason}");
            assert_no_model_attempts(&runtime);
        }
    }
}

#[tokio::test]
async fn package_size_reaches_routing_and_automatic_seating_is_frozen_and_visible() {
    let (runtime, routing) =
        runtime_with_seated_panel(&[("p/small", Some(500_000)), ("p/kept", Some(1_000_000))]);
    let seed = crate::runtime_tests::consult_worktree::consult::panel_test_fact();
    *routing.live_panel_facts.lock().unwrap() = Some(
        [
            ("small", "a", 500_000.0, 1900.0),
            ("kept", "b", 1_000_000.0, 1800.0),
            ("replacement", "c", 1_000_000.0, 1700.0),
            ("extra", "d", 1_000_000.0, 1600.0),
        ]
        .into_iter()
        .map(|(model, family, window, elo)| {
            let mut fact = seed.clone();
            fact.provider_id = "p".to_string();
            fact.model_id = model.to_string();
            fact.variant = None;
            fact.prompt_defaults = None;
            fact.family = Some(family.to_string());
            fact.context_window = Some(window);
            fact.max_output_tokens = Some(64_000);
            fact.scores.elo = elo;
            fact
        })
        .collect(),
    );
    let repo = prepare_evidence_test_repo(&runtime, "package-seating");
    let files = commit_named_files(&repo, &[("evidence.md", 681_000)]);
    let mut params = evidence_test_params(&runtime, &repo, "Evaluate the supplied evidence");
    params["evidence"] = json!({"include": ["evidence.md"]});
    // Keep every preflight class at the EVALUATE breadth exercised below;
    // the fixture has three adequate seats after replacing its small seat.
    *routing.live_panel_policy.lock().unwrap() = Some(
        crate::routing_test_fixtures::ClassPanelPolicy::default_for_class(
            serde_json::from_value(json!("EVALUATE")).unwrap(),
        ),
    );

    let fired = runtime
        .campaign
        .athena_consult_op(runtime.owned_campaign_ports(), params)
        .await
        .expect("legacy roster must not refuse intake");
    let id = fired["consultId"].as_str().unwrap();
    classify_and_drive(&runtime, id, "EVALUATE").await;
    let rounds = runtime.store.list_panel_rounds(id).unwrap();
    let panel = &rounds[0];
    let members: Vec<Option<PanelMember>> = serde_json::from_str(&panel.panel_json).unwrap();
    assert_eq!(members[0].as_ref().unwrap().route_key, "p/kept");
    assert_eq!(members[1].as_ref().unwrap().route_key, "p/replacement");
    assert_eq!(members[2].as_ref().unwrap().route_key, "p/extra");
    assert!(panel.shortfall_json.is_none());
    let meta: Value = serde_json::from_str(panel.selection_meta_json.as_deref().unwrap()).unwrap();
    assert_eq!(
        routing
            .panel_select_calls
            .lock()
            .unwrap()
            .last()
            .unwrap()
            .package_tokens,
        Some(227_000)
    );
    let seating = panel_seating_summary(Some(3), Some(3), None);
    assert_eq!(seating.summary, "panel=3 seated");
    assert!(seating.shortfall_code.is_none());
    assert!(seating.shortfall_text.is_none());

    let view = runtime
        .campaign
        .consult_runtime_consult_get_query_seam(runtime.campaign_ports(), json!({"consultId": id}))
        .unwrap();
    assert_eq!(view["selectionMeta"], meta);
    assert_eq!(view["panelSeating"]["summary"], "panel=3 seated");
    let rendered = render_consult_markdown(
        &json!({"header": {"panelSeating": view["panelSeating"]}, "verdicts": []}),
    )
    .0;
    assert!(rendered.contains("panel=3 seated"));
    let selections = routing.panel_select_calls.lock().unwrap().len();
    let conn = rusqlite::Connection::open(&runtime.core_ctx.sqlite_path).unwrap();
    conn.execute(
        "UPDATE consult SET gather_done_at=?1 WHERE consult_id=?2",
        rusqlite::params![now_ms(), id],
    )
    .unwrap();
    drop(conn);
    runtime.expire_consult_drive_retry_for_tests(id);
    runtime
        .campaign
        .drive_consult(runtime.owned_campaign_ports(), id)
        .await;
    let snapshot = runtime.store.get_consult_snapshot(id).unwrap().unwrap();
    assert_eq!(
        snapshot.panel_round.as_ref().unwrap().panel_json,
        panel.panel_json
    );
    assert_eq!(
        routing.panel_select_calls.lock().unwrap().len(),
        selections,
        "frozen seats replay rather than reselect"
    );
    let attempt = runtime
        .campaign
        .prepare_member_attempt(
            runtime.owned_campaign_ports(),
            &snapshot,
            0,
            members[0].as_ref().unwrap(),
            None,
            1,
            true,
        )
        .await
        .unwrap();
    let payload: Value = serde_json::from_str(&attempt.send_payload_json).unwrap();
    assert!(
        payload["prompt"].as_str().unwrap().contains(&files[0].1),
        "the evidence is sent whole"
    );
}

fn set_adequate_size_test_models(routing: &FakeRouteCooldownRecorder, window: f64) {
    let mut fact = crate::runtime_tests::consult_worktree::consult::panel_test_fact();
    fact.provider_id = "p".into();
    fact.model_id = "largest".into();
    fact.variant = None;
    fact.prompt_defaults = None;
    fact.family = Some("size-test".into());
    fact.context_window = Some(window);
    fact.max_output_tokens = Some(64_000);
    fact.scores.elo = 1900.0;
    *routing.live_panel_facts.lock().unwrap() = Some(vec![fact]);
}

#[tokio::test]
async fn oversized_frozen_package_refuses_at_intake_with_largest_ceiling_and_files() {
    let (runtime, routing) = runtime_with_seated_panel(&[("p/largest", Some(1_050_000))]);
    set_adequate_size_test_models(&routing, 1_050_000.0);
    let repo = prepare_evidence_test_repo(&runtime, "oversized-at-seating");
    commit_named_files(&repo, &[("lib.rs", 1_470_000), ("worker.rs", 30_000)]);
    let mut params = evidence_test_params(&runtime, &repo, "Review supplied evidence");
    params["availableModels"] = json!(["p/largest"]);
    params["evidence"] = json!({"include":["lib.rs","worker.rs"]});
    let error = runtime
        .campaign
        .athena_consult_op(runtime.owned_campaign_ports(), params)
        .await
        .unwrap_err();
    let reason = &error.message;
    for expected in ["The evidence package is 500,000 tokens; none of the 3 panel seats can read that much.", "p/largest can read up to 485,000 tokens.", "Largest files: lib.rs (1,470,000 bytes, ~490,000 tokens), worker.rs (30,000 bytes, ~10,000 tokens)", "line ranges or fewer includes", "Nothing was sent to a model and no evidence was cut."] {
        assert!(reason.contains(expected), "missing {expected}: {reason}");
    }
    assert_no_model_attempts(&runtime);
}

async fn seed_oversized_post_gather_package(
) -> (Arc<ManagerRuntime>, Arc<FakeRouteCooldownRecorder>, String) {
    let (runtime, routing) = runtime_with_seated_panel(&[("p/largest", Some(200_000))]);
    runtime.campaign.consult.use_manual_drives_for_test();
    set_adequate_size_test_models(&routing, 200_000.0);
    let repo = prepare_evidence_test_repo(&runtime, "large")
        .canonicalize()
        .unwrap();
    commit_named_files(&repo, &[("initial.md", 90)]);
    let mut params = evidence_test_params(&runtime, &repo, "Evaluate supplied evidence");

    params["availableModels"] = json!(["p/largest"]);
    params["evidence"] = json!({"include": ["initial.md"]});
    let ack = runtime
        .campaign
        .athena_consult_op(runtime.owned_campaign_ports(), params)
        .await
        .unwrap();
    let id = ack["consultId"].as_str().unwrap();
    // Explain requests one member; a wider policy would fail panel admission
    // with this single-model fixture before reaching the package-size check.
    classify_and_drive(&runtime, id, "EXPLAIN").await;
    let consult = runtime.store.get_consult(id).unwrap().unwrap();
    assert_eq!(consult.phase, ConsultPhase::Gather.into());
    // Retained gather output may have been written by an older core version
    // without the current store-side budget fence.
    std::fs::write(repo.join("gathered.md"), "x".repeat(270_000)).unwrap();
    let frozen = PreparedEvidenceSnapshot {
        draft_evidence_paths: None,
        package_ceiling_estimates: BTreeMap::new(),
        head_sha: consult.evidence_head_sha.clone().unwrap(),
        revision: None,
        includes: freeze_evidence_includes(&repo, &["gathered.md".into()]).unwrap(),
        named_paths: vec![],
        comparison: None,
    };
    seed_frozen_include_evidence(runtime.store.as_ref(), id, &frozen).unwrap();
    let rows = runtime.store.list_consult_evidence(id, None).unwrap();
    assert!(
        rows.iter().any(|row| matches!(
            evidence_record_to_unit(row).unwrap().payload,
            prefrontal_core::evidence::types::EvidencePayload::Include(include)
                if include.path == "gathered.md" && include.text.len() == 270_000
        )),
        "the retained package must contain the oversized gathered text"
    );
    let connection = rusqlite::Connection::open(&runtime.core_ctx.sqlite_path).unwrap();
    connection
        .execute(
            "UPDATE consult SET gather_done_at=?1 WHERE consult_id=?2",
            rusqlite::params![now_ms(), id],
        )
        .unwrap();
    drop(connection);
    runtime.expire_consult_drive_retry_for_tests(id);
    (runtime, routing, id.to_owned())
}

#[tokio::test]
async fn oversized_post_gather_package_refuses_before_fanout_on_the_first_drive() {
    let (runtime, routing, id) = seed_oversized_post_gather_package().await;
    let id = id.as_str();
    runtime
        .campaign
        .drive_consult(runtime.owned_campaign_ports(), id)
        .await;
    let snapshot = runtime.store.get_consult_snapshot(id).unwrap().unwrap();
    assert_eq!(snapshot.consult.phase, ConsultPhase::Failed.into());
    let reason = snapshot.consult.terminal_reason.unwrap();
    let calls = routing.panel_select_calls.lock().unwrap();
    let tokens = calls
        .last()
        .unwrap()
        .package_tokens
        .expect("post-gather seating measures the package");
    assert!(
        tokens > 60_000,
        "measured package must exceed the seat's limit: {tokens} tokens, refusal: {reason}, routing calls: {calls:?}"
    );
    drop(calls);
    assert!(reason.contains(&format!("The evidence package is {},{:03} tokens; none of the 1 panel seats can read that much.", tokens / 1_000, tokens % 1_000)), "{reason}");
    for expected in ["p/largest can read up to 60,000 tokens.", "Largest files: gathered.md (270,000 bytes, ~90,000 tokens), initial.md (90 bytes, ~30 tokens)", "line ranges or fewer includes", "Nothing was sent to a model and no evidence was cut."] {
            assert!(reason.contains(expected), "missing {expected}: {reason}");
        }
    assert!(!reason.contains("drive_failure_exhausted"), "{reason}");
    assert!(snapshot
        .attempts
        .iter()
        .all(|attempt| attempt.phase != ConsultPhase::Fanout));
    assert!(snapshot.consult.fanout_started_at.is_none());
}

#[tokio::test]
async fn athena_panel_request_refusal_on_frozen_replay_ends_before_fanout() {
    use cortexkit_role_routing::errors::{Refusal, RefusalCode};
    let (runtime, routing, id) = seed_oversized_post_gather_package().await;
    assert_eq!(runtime.store.list_panel_rounds(&id).unwrap().len(), 1);
    let selections = routing.panel_select_calls.lock().unwrap().len();
    *routing.live_panel_facts.lock().unwrap() = None;
    let message = "The evidence package is 90030 tokens, but seat 0 (p/largest) can take at most 60000 tokens.";
    let refusal = Refusal::new(RefusalCode::parse("panel_rule_violation"), message);
    *routing.panel_select_result.lock().unwrap() = Some(Err(
        crate::routing_cooldown::v1_select_refusal_error(&refusal),
    ));

    runtime
        .campaign
        .drive_consult(runtime.owned_campaign_ports(), &id)
        .await;

    let calls = routing.panel_select_calls.lock().unwrap();
    assert_eq!(
        calls.len(),
        selections + 1,
        "replayed calls: {:?}",
        &calls[selections..]
    );
    drop(calls);
    let snapshot = runtime.store.get_consult_snapshot(&id).unwrap().unwrap();
    assert_eq!(snapshot.consult.phase, LifecyclePhase::Failed);
    assert_eq!(snapshot.consult.terminal_reason.as_deref(), Some(message));
    assert!(snapshot.consult.fanout_started_at.is_none());
}

#[tokio::test]
async fn package_capacity_error_is_not_retried_as_a_transient_drive_failure() {
    let runtime = runtime();
    let consult = create_runtime_consult(&runtime, "ct-package-capacity", &[]);
    let snapshot = runtime
        .store
        .get_consult_snapshot(&consult.consult_id)
        .unwrap()
        .unwrap();
    runtime
        .campaign
        .escalate_repeated_drive_failure(
            runtime.owned_campaign_ports(),
            &consult.consult_id,
            &snapshot,
            "evidence_include_exceeds_budget",
            "package 496629 tokens; largest available adequate ceiling 485000 tokens",
        )
        .await;
    let failed = runtime
        .store
        .get_consult(&consult.consult_id)
        .unwrap()
        .unwrap();
    assert_eq!(failed.phase, ConsultPhase::Failed.into());
    assert_eq!(
        failed.terminal_reason.as_deref(),
        Some("package 496629 tokens; largest available adequate ceiling 485000 tokens")
    );
}

/// A 200 KB source file (~67k tokens: over the 60k-token ceiling, and so over
/// the 30k the mentions may use) whose first three lines are
/// `handle_route_open`.
fn commit_oversized_control_file(repo: &Path) -> String {
    let mut text = "pub fn handle_route_open(request: Request) -> Reply {\n    admit(request)\n}\n"
        .to_string();
    let mut line = 0usize;
    while text.len() < 200_000 {
        text.push_str(&format!("// unrelated routing code line {line}\n"));
        line += 1;
    }
    text.truncate(200_000);
    std::fs::create_dir_all(repo.join("crates/d/src")).unwrap();
    std::fs::write(repo.join("crates/d/src/control.rs"), &text).unwrap();
    evidence_git(repo, &["add", "crates/d/src/control.rs"]);
    evidence_git(repo, &["commit", "-q", "-m", "control"]);
    text
}

fn mid_roster_params(runtime: &ManagerRuntime, repo: &Path, prompt: &str) -> Value {
    evidence_test_params(runtime, repo, prompt)
}

fn named_path_units(runtime: &ManagerRuntime, consult_id: &str) -> Vec<EvidenceUnit> {
    runtime
        .store
        .list_consult_evidence(consult_id, None)
        .unwrap()
        .iter()
        .map(|record| evidence_record_to_unit(record).unwrap())
        .collect()
}

#[tokio::test]
async fn comparison_consult_preserves_oversized_explicit_files_beside_diff() {
    let (runtime, _routing) = runtime_with_seated_panel(&SPECIMEN_ROSTER);
    let repo = prepare_evidence_test_repo(&runtime, "comparison-priority");
    let original = commit_oversized_control_file(&repo);
    commit_named_files(&repo, &[("small.md", 90)]);
    let base = evidence_git(&repo, &["rev-parse", "HEAD"]);
    std::fs::write(
        repo.join("crates/d/src/control.rs"),
        original.replacen("admit(request)", "validate(request)", 1),
    )
    .unwrap();
    std::fs::write(repo.join("README.md"), "out-of-scope-change\n").unwrap();
    evidence_git(&repo, &["add", "."]);
    evidence_git(&repo, &["commit", "-qm", "change admission"]);
    let head = evidence_git(&repo, &["rev-parse", "HEAD"]);
    let mut params = mid_roster_params(
        &runtime,
        &repo,
        &format!("Audit changes since commit {base}"),
    );
    params["evidence"] = json!({"ref": head, "include": ["crates/d/src/control.rs", "small.md"]});
    let ack = runtime
        .campaign
        .athena_consult_op(runtime.owned_campaign_ports(), params)
        .await
        .expect("explicit context must be frozen beside the diff");
    let id = ack["consultId"].as_str().unwrap();
    let units = named_path_units(&runtime, id);
    let EvidencePayload::GitFact(diff) = &units[0].payload else {
        panic!("diff must precede whole files: {units:?}");
    };
    assert_eq!(diff.ref_, format!("{base}..{head}"));
    assert!(diff.text.contains("-    admit(request)"), "{}", diff.text);
    assert!(
        diff.text.contains("+    validate(request)"),
        "{}",
        diff.text
    );
    assert!(!diff.text.contains("out-of-scope-change"));
    assert!(!diff.text.contains("COMPARISON DIFF TRUNCATED"));
    assert!(units.iter().any(
        |unit| matches!(&unit.payload, EvidencePayload::Include(file) if file.path == "small.md")
    ));
    assert!(units.iter().any(|unit| matches!(&unit.payload, EvidencePayload::Include(file) if file.path == "crates/d/src/control.rs")));
    let snapshot = runtime.store.get_consult_snapshot(id).unwrap().unwrap();
    let package = render_consult_evidence_package(&snapshot.consult, &units, &repo);
    assert!(package.contains("+    validate(request)"), "{package}");
    let member = render_consult_member_view(&snapshot.consult, &units, 0, &repo);
    assert!(member
        .package
        .contains(&original.replacen("admit(request)", "validate(request)", 1)));
    assert!(!member.package.contains("so it was not sent whole"));
}

#[tokio::test]
async fn comparison_specimen_keeps_all_explicit_files_and_large_file_ranges_at_ref() {
    let (runtime, _) = runtime_with_seated_panel(&SPECIMEN_ROSTER);
    let repo = prepare_evidence_test_repo(&runtime, "comparison-explicit-specimen");
    let files = commit_named_files(
        &repo,
        &[
            ("Example/Menu/RecipeListModel.swift", 56000),
            ("Example/Menu/TimerQueue.swift", 3000),
            ("Example/Menu/RecipeChanges.swift", 16000),
            ("Example/Garden/WateringLoop.swift", 12000),
            ("Example/Menu/PhotoAlbumCheck.swift", 13000),
            ("Example/Menu/PhotoAlbumStore.swift", 23000),
            ("Example/Menu/SampleKitchen.swift", 38000),
            ("ExampleTests/RecipeListTests.swift", 30000),
            ("ExampleTests/TimerQueueTests.swift", 8000),
            ("docs/menu.md", 43000),
            ("samples/matched.json", 600),
            ("samples/diverged.json", 800),
            ("samples/cursor-expired.json", 1000),
            ("samples/cursor-expired-trimmed.json", 196000),
            ("samples/cursor-expired-no-page.json", 200),
        ],
    );
    let controller_path = "Example/Garden/GardenPageView.swift";
    let controller = (1..=6343)
        .map(|line| format!("// controller line {line}: garden page watering row\n"))
        .collect::<String>();
    std::fs::create_dir_all(repo.join("Example/Garden")).unwrap();
    std::fs::write(repo.join(controller_path), &controller).unwrap();
    evidence_git(&repo, &["add", controller_path]);
    evidence_git(&repo, &["commit", "-qm", "controller at base"]);
    let base = evidence_git(&repo, &["rev-parse", "HEAD"]);
    std::fs::write(repo.join("README.md"), "reviewed change\n").unwrap();
    evidence_git(&repo, &["add", "README.md"]);
    evidence_git(&repo, &["commit", "-qm", "reviewed change"]);
    evidence_git(&repo, &["tag", "review-pin"]);
    let pin = evidence_git(&repo, &["rev-parse", "review-pin"]);
    // Neither the current branch nor its controller can satisfy this request.
    for (path, _) in &files {
        std::fs::write(repo.join(path), "newer branch content\n").unwrap();
    }
    std::fs::remove_file(repo.join(controller_path)).unwrap();
    evidence_git(&repo, &["add", "."]);
    evidence_git(&repo, &["commit", "-qm", "move away from reviewed ref"]);
    let ranges = [
        (340, 460),
        (590, 630),
        (690, 745),
        (850, 1430),
        (2790, 2830),
    ];
    let mut includes = files
        .iter()
        .map(|(path, _)| path.clone())
        .collect::<Vec<_>>();
    includes.extend(
        ranges
            .iter()
            .map(|(start, end)| format!("{controller_path}:{start}-{end}")),
    );
    assert_eq!(includes.len(), 20);
    let mut params = evidence_test_params(&runtime, &repo, &format!("Audit changes {base}..{pin}"));
    params["evidence"] = json!({"ref": "review-pin", "include": includes});
    let ack = runtime
        .campaign
        .athena_consult_op(runtime.owned_campaign_ports(), params)
        .await
        .unwrap();
    let id = ack["consultId"].as_str().unwrap();
    // Intake that outlasts the two-second reply window finishes after the
    // reply, so wait for it before reading the frozen includes.
    let consult = ready_evidence_consult(&runtime, id).await;
    let records = parse_evidence_includes(&consult).unwrap();
    assert_eq!(
        records.len(),
        16,
        "all fifteen whole files and the five merged ranges must be placed"
    );
    assert!(records.iter().all(|record| !record.prompt_named));
    let selected = records
        .iter()
        .find(|record| record.path == controller_path)
        .unwrap();
    let selection = selected
        .selection
        .as_ref()
        .expect("range metadata must survive comparison preparation");
    assert!(selection.excerpt);
    assert_eq!(selection.ranges, ranges);
    assert_eq!(selection.total_lines, 6343);
    assert!(selected.bytes < controller.len() as u64);
    let units = named_path_units(&runtime, id);
    assert!(units
        .iter()
        .any(|unit| unit.source.tool == crate::consult::comparison::SOURCE_TOOL));
    for (path, text) in &files {
        let include = units
            .iter()
            .find_map(|unit| match &unit.payload {
                EvidencePayload::Include(include) if &include.path == path => Some(include),
                _ => None,
            })
            .unwrap_or_else(|| panic!("missing explicit include {path}"));
        assert_eq!(&include.text, text, "{path} must come from the fixed ref");
        assert!(!include.truncated);
    }
    let excerpt = units
        .iter()
        .find_map(|unit| match &unit.payload {
            EvidencePayload::Include(include) if include.path == controller_path => {
                Some(&include.text)
            }
            _ => None,
        })
        .unwrap();
    for (start, end) in ranges {
        for line in start..=end {
            assert!(
                excerpt.contains(&format!("controller line {line}:")),
                "missing requested line {line}"
            );
        }
    }
    for line in [1, 339, 461, 589, 631, 689, 746, 849, 1431, 2789, 2831, 6343] {
        assert!(
            !excerpt.contains(&format!("controller line {line}:")),
            "unrequested line {line}"
        );
    }
    let package = render_consult_evidence_package(&consult, &units, &repo);
    let prompt = member_consult_prompt(&consult.prompt_json, None, &package, "", 0, false);
    for (path, text) in &files {
        assert!(prompt.contains(text), "member prompt is missing {path}");
    }
    assert!(
        prompt.contains(excerpt),
        "member prompt must contain the selected ranges, not the whole controller"
    );
    assert!(!prompt.contains("controller line 1431:"));
    assert!(
        consult_named_paths(&consult).unwrap().is_empty(),
        "explicit includes must never become optional mentions"
    );
}

#[tokio::test]
async fn explicit_include_refusal_names_every_unplaceable_input_before_attempts() {
    let runtime = runtime();
    let repo = prepare_evidence_test_repo(&runtime, "include-refusal-all");
    std::fs::write(repo.join("binary.dat"), b"\0binary").unwrap();
    evidence_git(&repo, &["add", "binary.dat"]);
    evidence_git(&repo, &["commit", "-qm", "binary"]);
    let mut params = evidence_test_params(&runtime, &repo, "Review the supplied sources");
    params["evidence"] = json!({"include": ["absent.swift", "absent.md", "binary.dat"]});
    let error = runtime
        .campaign
        .athena_consult_op(runtime.owned_campaign_ports(), params)
        .await
        .unwrap_err();
    for path in ["absent.swift", "absent.md", "binary.dat"] {
        assert!(error.message.contains(path), "{}", error.message);
    }
    assert!(error.message.contains("binary"), "{}", error.message);
    let connection = rusqlite::Connection::open(&runtime.core_ctx.sqlite_path).unwrap();
    let consults: i64 = connection
        .query_row("SELECT count(*) FROM consult", [], |row| row.get(0))
        .unwrap();
    assert_eq!(consults, 0);
    let attempts: i64 = connection
        .query_row("SELECT count(*) FROM llm_attempt", [], |row| row.get(0))
        .unwrap();
    assert_eq!(attempts, 0, "refusal precedes all model work");
}

#[tokio::test]
async fn explicit_include_budget_refuses_before_classification_spend() {
    let (runtime, _) = runtime_with_seated_panel(&[("tiny/seat", Some(128_000))]);
    let repo = prepare_evidence_test_repo(&runtime, "include-budget-before-spend");
    commit_named_files(
        &repo,
        &[("first.swift", 100_000), ("second.swift", 100_000)],
    );
    let mut params = evidence_test_params(&runtime, &repo, "Review the supplied sources");
    params["evidence"] = json!({"include": ["first.swift", "second.swift"]});
    let error = runtime
        .campaign
        .athena_consult_op(runtime.owned_campaign_ports(), params)
        .await
        .expect_err("unseatable explicit evidence must refuse before classification");
    assert_eq!(error.code, "evidence_include_exceeds_budget");
    for path in ["first.swift", "second.swift"] {
        assert!(error.message.contains(path), "{}", error.message);
    }
    let connection = rusqlite::Connection::open(&runtime.core_ctx.sqlite_path).unwrap();
    let attempts: i64 = connection
        .query_row("SELECT count(*) FROM llm_attempt", [], |row| row.get(0))
        .unwrap();
    assert_eq!(attempts, 0, "budget refusal precedes all model work");
}

#[tokio::test]
async fn comparison_include_budget_counts_diff_before_any_model() {
    let (runtime, _) = runtime_with_seated_panel(&[("small/seat", Some(120_000))]);
    let repo = prepare_evidence_test_repo(&runtime, "comparison-budget-before-spend");
    commit_named_files(&repo, &[("source.swift", 40_000)]);
    let base = evidence_git(&repo, &["rev-parse", "HEAD"]);
    std::fs::write(
        repo.join("source.swift"),
        "changed source line\n".repeat(2105),
    )
    .unwrap();
    evidence_git(&repo, &["add", "source.swift"]);
    evidence_git(&repo, &["commit", "-qm", "replace reviewed source"]);
    let head = evidence_git(&repo, &["rev-parse", "HEAD"]);
    let mut params =
        evidence_test_params(&runtime, &repo, &format!("Audit changes {base}..{head}"));
    params["evidence"] = json!({"ref": head, "include": ["source.swift"]});
    let error = runtime
        .campaign
        .athena_consult_op(runtime.owned_campaign_ports(), params)
        .await
        .expect_err("source alone fits, but the required source plus diff does not");
    assert_eq!(error.code, "evidence_include_exceeds_budget");
    assert!(error.message.contains("source.swift"), "{}", error.message);
    assert!(error.message.contains("comparison ~"), "{}", error.message);
    assert_no_model_attempts(&runtime);
}

#[tokio::test]
async fn comparison_diff_reservation_limits_deferred_named_path_context() {
    let (runtime, _routing) = runtime_with_seated_panel(&[("mid/seat", Some(89_600))]);
    let repo = prepare_evidence_test_repo(&runtime, "comparison-deferred-budget");
    let files = commit_named_files(&repo, &[("src/context.rs", 6_000)]);
    let base = evidence_git(&repo, &["rev-parse", "HEAD"]);
    std::fs::write(
        repo.join("src/context.rs"),
        files[0].1.replace("context.rs line", "changed.rs line"),
    )
    .unwrap();
    evidence_git(&repo, &["add", "src/context.rs"]);
    evidence_git(&repo, &["commit", "-qm", "replace named context"]);
    let head = evidence_git(&repo, &["rev-parse", "HEAD"]);
    let mut params = mid_roster_params(
        &runtime,
        &repo,
        &format!("Audit {base}..{head} with src/context.rs for context"),
    );
    params["evidence"] = json!({"ref": head});
    let ceiling =
        prefrontal_core::consult::seat_package_ceiling("mid/seat", Some(89_600), Some(64_000));
    let ack = runtime
        .campaign
        .athena_consult_op(runtime.owned_campaign_ports(), params)
        .await
        .unwrap();
    let id = ack["consultId"].as_str().unwrap();
    // Seed an older consult that deferred src/context.rs until panel selection.
    // New requests may send this small file whole before classification using
    // the default context-window budget, which would not exercise deferral.
    let connection = rusqlite::Connection::open(&runtime.core_ctx.sqlite_path).unwrap();
    let mut prompt: Value =
        serde_json::from_str(&runtime.store.get_consult(id).unwrap().unwrap().prompt_json).unwrap();
    for named in prompt["namedPaths"].as_array_mut().unwrap() {
        if named["path"] == "src/context.rs" {
            named["mode"] = json!("deferred");
        }
    }
    connection
        .execute(
            "UPDATE consult SET prompt_json=?1,evidence_includes_json='[]' WHERE consult_id=?2",
            rusqlite::params![prompt.to_string(), id],
        )
        .unwrap();
    connection
        .execute(
            "DELETE FROM consult_evidence WHERE consult_id=?1 AND kind='include'",
            [id],
        )
        .unwrap();
    let snapshot = runtime.store.get_consult_snapshot(id).unwrap().unwrap();
    let named = consult_named_paths(&snapshot.consult).unwrap();
    let context = named
        .iter()
        .find(|named| named.path == "src/context.rs")
        .expect("the requested file must be tracked as named context");
    assert_eq!(
        context.mode,
        crate::consult::named_paths::NamedPathMode::Deferred
    );
    assert_eq!(context.bytes, 6_000);
    let before = named_path_units(&runtime, id);
    let comparison = before
        .iter()
        .find(|unit| unit.source.tool == crate::consult::comparison::SOURCE_TOOL)
        .unwrap();
    let frozen_diff = serde_json::to_value(&comparison.payload).unwrap();
    let reserved = comparison_unit_tokens(&before);
    // Without reserving the diff, the file fits the named-path share.
    // Adding that whole file to the reserved diff would overflow the package.
    assert!(2_000 <= ceiling.tokens / 2, "{}", ceiling.describe());
    assert!(
        reserved < ceiling.tokens && reserved + 2_000 > ceiling.tokens,
        "reserved {reserved}; {}",
        ceiling.describe()
    );

    runtime
        .campaign
        .place_deferred_named_paths(runtime.campaign_ports(), &snapshot, Some(&ceiling))
        .await
        .unwrap();
    let units = named_path_units(&runtime, id);
    let comparison = units
        .iter()
        .find(|unit| unit.source.tool == crate::consult::comparison::SOURCE_TOOL)
        .unwrap();
    assert_eq!(
        serde_json::to_value(&comparison.payload).unwrap(),
        frozen_diff
    );
    assert!(!units.iter().any(|unit| matches!(&unit.payload, EvidencePayload::Include(include) if include.path == "src/context.rs")), "the deferred file must shrink to leave room for the reserved diff");
    let placement = units
        .iter()
        .find(|unit| unit.source.tool == crate::consult::named_paths::NAMED_PATH_SOURCE_TOOL)
        .unwrap();
    assert_eq!(placement.source.args["mode"], "pointer");
    let member = render_consult_member_view(&snapshot.consult, &units, 0, &repo);
    assert!(
        member.package.contains("+src/changed.rs line 0"),
        "{}",
        member.package
    );
    assert!(
        !member.package.contains("COMPARISON DIFF TRUNCATED"),
        "{}",
        member.package
    );
    assert!(
        member
            .package
            .contains("the request names src/context.rs (6000 bytes"),
        "{}",
        member.package
    );
    assert!(
        member.package.contains("so it was not sent whole"),
        "{}",
        member.package
    );
    assert!(
        member.package.len().div_ceil(3) <= ceiling.tokens,
        "{} bytes; {}",
        member.package.len(),
        ceiling.describe()
    );
}

#[tokio::test]
async fn comparison_consult_freezes_ignored_explicit_include_from_working_tree() {
    let (runtime, _routing) = runtime_with_seated_panel(&MID_ROSTER);
    let repo = prepare_evidence_test_repo(&runtime, "comparison-ignored-include");
    std::fs::write(repo.join(".gitignore"), ".cortexkit/\n").unwrap();
    evidence_git(&repo, &["add", ".gitignore"]);
    evidence_git(&repo, &["commit", "-qm", "ignore local evidence"]);
    let base = evidence_git(&repo, &["rev-parse", "HEAD"]);
    std::fs::write(repo.join("README.md"), "changed repository evidence\n").unwrap();
    evidence_git(&repo, &["add", "README.md"]);
    evidence_git(&repo, &["commit", "-qm", "reviewed change"]);
    let head = evidence_git(&repo, &["rev-parse", "HEAD"]);
    let report_path = ".cortexkit/prefrontal/evidence/report.md";
    let report = "Ignored report frozen from the working tree, not a Git blob.\n";
    std::fs::create_dir_all(repo.join(report_path).parent().unwrap()).unwrap();
    std::fs::write(repo.join(report_path), report).unwrap();
    evidence_git(&repo, &["check-ignore", report_path]);
    assert!(tracked_include_kind(&repo, &head, Path::new(report_path))
        .unwrap()
        .is_none());
    let mut params = mid_roster_params(&runtime, &repo, &format!("Audit changes since {base}"));
    params["evidence"] = json!({"ref": head, "include": ["README.md", report_path]});
    let ack = runtime
        .campaign
        .athena_consult_op(runtime.owned_campaign_ports(), params)
        .await
        .unwrap();
    let id = ack["consultId"].as_str().unwrap();
    std::fs::write(
        repo.join(report_path),
        "report changed after the consult fired\n",
    )
    .unwrap();
    classify_and_drive(&runtime, id, "AUDIT").await;
    let snapshot = runtime.store.get_consult_snapshot(id).unwrap().unwrap();
    let units = named_path_units(&runtime, id);
    assert!(
        matches!(&units[0].payload, EvidencePayload::GitFact(diff) if diff.text.contains("+changed repository evidence"))
    );
    let frozen = units
        .iter()
        .find_map(|unit| match &unit.payload {
            EvidencePayload::Include(include) if include.path == report_path => Some(include),
            _ => None,
        })
        .expect("an ignored explicit include must not disappear from comparison evidence");
    assert_eq!(frozen.text, report);
    assert_eq!(frozen.bytes, report.len() as u64);
    let member = render_consult_member_view(&snapshot.consult, &units, 0, &repo);
    assert!(member.package.contains(report_path), "{}", member.package);
    assert!(member.package.contains(report.trim()), "{}", member.package);
    assert!(
        !member
            .package
            .contains("report changed after the consult fired"),
        "{}",
        member.package
    );
}

#[tokio::test]
async fn comparison_consult_bounds_large_diff_and_names_cut_files() {
    let (runtime, _routing) = runtime_with_seated_panel(&[("big/seat", Some(1_000_000))]);
    let repo = prepare_evidence_test_repo(&runtime, "comparison-bounded");
    let original = "original_line();\n".repeat(12_000);
    for path in ["large.rs", "remaining.rs"] {
        std::fs::write(repo.join(path), &original).unwrap();
    }
    evidence_git(&repo, &["add", "."]);
    evidence_git(&repo, &["commit", "-qm", "large context"]);
    let base = evidence_git(&repo, &["rev-parse", "HEAD"]);
    for path in ["large.rs", "remaining.rs"] {
        std::fs::write(
            repo.join(path),
            format!(
                "changed_line();\n{original}{}",
                "added_line();\n".repeat(12_000)
            ),
        )
        .unwrap();
    }
    evidence_git(&repo, &["add", "."]);
    evidence_git(&repo, &["commit", "-qm", "large change"]);
    let head = evidence_git(&repo, &["rev-parse", "HEAD"]);
    let mut params = mid_roster_params(&runtime, &repo, &format!("Audit {head} versus {base}"));
    params["evidence"] = json!({"ref": head, "include": ["large.rs", "remaining.rs"]});
    let ack = runtime
        .campaign
        .athena_consult_op(runtime.owned_campaign_ports(), params)
        .await
        .unwrap();
    let units = named_path_units(&runtime, ack["consultId"].as_str().unwrap());
    let EvidencePayload::GitFact(diff) = &units[0].payload else {
        panic!("missing reserved diff");
    };
    assert!(
        diff.text.contains("COMPARISON DIFF TRUNCATED"),
        "{}",
        diff.text
    );
    assert!(diff.text.contains("@@"));
    assert!(diff.text.contains("+changed_line();"), "{}", diff.text);
    assert!(diff.text.contains("12001\t0\tlarge.rs"), "{}", diff.text);
    assert!(
        diff.text.contains("12001\t0\tremaining.rs"),
        "{}",
        diff.text
    );
    assert!(comparison_unit_tokens(&units) <= 8_000);
    for path in ["large.rs", "remaining.rs"] {
        let include = units
            .iter()
            .find_map(|unit| match &unit.payload {
                EvidencePayload::Include(include) if include.path == path => Some(include),
                _ => None,
            })
            .expect("a bounded diff must not discard explicitly included source");
        assert_eq!(
            include.text,
            format!(
                "changed_line();\n{original}{}",
                "added_line();\n".repeat(12_000)
            )
        );
        assert!(!include.truncated);
    }
}

#[tokio::test]
async fn non_comparison_consult_keeps_whole_file_evidence_unchanged() {
    let (runtime, _routing) = runtime_with_seated_panel(&MID_ROSTER);
    let repo = prepare_evidence_test_repo(&runtime, "non-comparison-evidence");
    let files = commit_named_files(&repo, &[("small.rs", 90)]);
    let mut params = mid_roster_params(&runtime, &repo, "Review small.rs");
    params["evidence"] = json!({"include": ["small.rs"]});
    let ack = runtime
        .campaign
        .athena_consult_op(runtime.owned_campaign_ports(), params)
        .await
        .unwrap();
    let units = named_path_units(&runtime, ack["consultId"].as_str().unwrap());
    assert_eq!(units.len(), 1);
    let EvidencePayload::Include(file) = &units[0].payload else {
        panic!("expected original include");
    };
    assert_eq!(file.text, files[0].1);
    assert_eq!(units[0].source.tool, "evidence.include");
}

#[test]
fn comparison_recognizes_ranges_since_and_versus_and_includes_deleted_files() {
    let runtime = runtime();
    let repo = prepare_evidence_test_repo(&runtime, "comparison-recognition");
    let base = evidence_git(&repo, &["rev-parse", "HEAD"]);
    evidence_git(&repo, &["rm", "README.md"]);
    std::fs::write(repo.join("new.rs"), "added();\n").unwrap();
    evidence_git(&repo, &["add", "."]);
    evidence_git(&repo, &["commit", "-qm", "replace file"]);
    let head = evidence_git(&repo, &["rev-parse", "HEAD"]);
    for prompt in [
        format!("Audit {base}..{head}"),
        format!("Audit {head} versus {base}"),
        format!("Review changes since {base}"),
    ] {
        let draft = crate::consult::comparison::prepare(&repo, &prompt, &head, &[], 8_000)
            .unwrap()
            .unwrap();
        let EvidencePayload::GitFact(diff) = &draft.payload else {
            panic!("expected diff");
        };
        assert_eq!(diff.ref_, format!("{base}..{head}"));
        assert!(diff.text.contains("-base"));
        assert!(diff.text.contains("+added();"));
    }
    let missing =
        freeze_evidence_includes_at(&repo, &["README.md".to_string()], &head).unwrap_err();
    assert!(missing.message.contains("README.md"), "{}", missing.message);
    assert!(crate::consult::comparison::prepare(
        &repo,
        "Explain changes since yesterday",
        &head,
        &[],
        8_000
    )
    .unwrap()
    .is_none());
}

#[tokio::test]
async fn comparison_consult_resolves_head_against_evidence_ref() {
    let (runtime, _) = runtime_with_seated_panel(&MID_ROSTER);
    let repo = prepare_evidence_test_repo(&runtime, "comparison-head-alias");
    let base = evidence_git(&repo, &["rev-parse", "HEAD"]);
    std::fs::write(repo.join("README.md"), "pinned comparison text\n").unwrap();
    evidence_git(&repo, &["commit", "-qam", "comparison at the pin"]);
    let pin = evidence_git(&repo, &["rev-parse", "HEAD"]);
    std::fs::write(repo.join("README.md"), "live-only comparison text\n").unwrap();
    evidence_git(&repo, &["commit", "-qam", "comparison after the pin"]);

    for prompt in [
        format!("Audit {base}..HEAD"),
        format!("Audit {base}...HEAD"),
        "Audit HEAD^..HEAD".into(),
        "Audit HEAD versus HEAD~1".into(),
        format!("Audit since {base}"),
    ] {
        let mut params = mid_roster_params(&runtime, &repo, &prompt);
        params["evidence"] = json!({"ref": pin, "include": ["README.md"]});
        let ack = runtime
            .campaign
            .athena_consult_op(runtime.owned_campaign_ports(), params)
            .await
            .unwrap();
        let units = named_path_units(&runtime, ack["consultId"].as_str().unwrap());
        let EvidencePayload::GitFact(diff) = &units[0].payload else {
            panic!("{prompt}: missing reserved diff");
        };
        assert_eq!(diff.ref_, format!("{base}..{pin}"), "{prompt}");
        assert_eq!(units[0].source.args["head"], pin, "{prompt}");
        assert!(
            diff.text.contains("+pinned comparison text"),
            "{prompt}: {}",
            diff.text
        );
        assert!(
            !diff.text.contains("live-only comparison text"),
            "{prompt}: {}",
            diff.text
        );
    }
}

#[tokio::test]
async fn oversized_named_file_gets_search_selected_source_before_gather() {
    let (runtime, _routing) = runtime_with_seated_panel(&MID_ROSTER);
    let repo = prepare_evidence_test_repo(&runtime, "search-selected-named-file");
    let path = "crates/d/src/supervise.rs";
    std::fs::create_dir_all(repo.join("crates/d/src")).unwrap();
    let source = format!(
        "{}pub fn privileged_gate_check() {{\n    authorize_operator();\n}}\n",
        "// unrelated large file padding\n".repeat(17000)
    );
    std::fs::write(repo.join(path), source).unwrap();
    evidence_git(&repo, &["add", "."]);
    evidence_git(&repo, &["commit", "-qm", "large named source"]);
    let ack = runtime
        .campaign
        .athena_consult_op(
            runtime.owned_campaign_ports(),
            mid_roster_params(
                &runtime,
                &repo,
                "Review crates/d/src/supervise.rs for privileged_gate_check.",
            ),
        )
        .await
        .unwrap();
    let id = ack["consultId"].as_str().unwrap();
    classify_and_drive(&runtime, id, "DESIGN_REVIEW").await;
    let units = named_path_units(&runtime, id);
    let trace = units
        .iter()
        .find(|unit| matches!(unit.payload, EvidencePayload::SearchTrace(_)))
        .expect("oversized source needs search evidence before the gatherer sends");
    assert_eq!(trace.source.tool, "git_grep");
    assert_eq!(trace.source.args["path_filter"], path);
    let snippet = units
        .iter()
        .find_map(|unit| match &unit.payload {
            EvidencePayload::Snippet(snippet) => Some(snippet),
            _ => None,
        })
        .expect("search locations must be accompanied by source, not just a budget notice");
    assert_eq!(snippet.path, path);
    assert_eq!(snippet.start_line, 17001);
    assert!(snippet.text.contains("authorize_operator()"));
    assert!(units
        .iter()
        .all(|unit| !matches!(unit.payload, EvidencePayload::Include(_))));
    let bytes: usize = units
        .iter()
        .map(|unit| serde_json::to_string(unit).unwrap().len())
        .sum();
    assert!(
        bytes < 29_000 * 3,
        "selected package must fit its share: {bytes}"
    );
}

/// A prompt that names a file too large for the panel "for context" must not fail
/// the whole consult with named_files_exceed_panel_context. A mention is not a
/// requirement: the consult proceeds, the small file it names still goes whole,
/// and the oversized one is handed to the gatherer as a pointer, which the
/// consult's evidence and detail both record.
#[tokio::test]
async fn oversized_file_mentioned_for_context_proceeds_as_a_pointer() {
    let (runtime, _routing) = runtime_with_seated_panel(&MID_ROSTER);
    let repo = prepare_evidence_test_repo(&runtime, "mention-for-context");
    let files = commit_named_files(&repo, &[("docs/design.md", 3_000)]);
    commit_oversized_control_file(&repo);
    let ack = runtime
            .campaign.athena_consult_op(runtime.owned_campaign_ports(), mid_roster_params(
                &runtime,
                &repo,
                "Design review of docs/design.md. Check it against the route admission in crates/d/src/control.rs for context.",
            ))
            .await
            .expect("a mentioned file never refuses the fire");
    let consult_id = ack["consultId"].as_str().unwrap().to_string();

    // The small mention is frozen whole at the fire, like before.
    let consult = runtime.store.get_consult(&consult_id).unwrap().unwrap();
    let records: Vec<EvidenceIncludeRecord> =
        serde_json::from_str(&consult.evidence_includes_json).unwrap();
    assert_eq!(records.len(), 1, "{records:?}");
    assert_eq!(records[0].path, "docs/design.md");
    assert!(records[0].prompt_named);

    classify_and_drive(&runtime, &consult_id, "DESIGN_REVIEW").await;
    let consult = runtime.store.get_consult(&consult_id).unwrap().unwrap();
    assert_eq!(
        consult.phase,
        ConsultPhase::Gather.into(),
        "{:?}",
        consult.terminal_reason
    );

    let units = named_path_units(&runtime, &consult_id);
    let whole = units
        .iter()
        .find_map(|unit| match &unit.payload {
            EvidencePayload::Include(include) if include.path == "docs/design.md" => Some(include),
            _ => None,
        })
        .expect("the small mention is in the package whole");
    assert_eq!(whole.text, files[0].1);
    assert!(
        !units.iter().any(|unit| matches!(
            &unit.payload,
            EvidencePayload::Include(include) if include.path == "crates/d/src/control.rs"
        )),
        "the oversized mention must not be sent whole"
    );
    let pointer = units
        .iter()
        .find(|unit| {
            unit.source.tool == crate::consult::named_paths::NAMED_PATH_SOURCE_TOOL
                && unit.source.args["path"] == "crates/d/src/control.rs"
        })
        .expect("the placement of the oversized mention is recorded");
    assert_eq!(pointer.source.args["mode"], "pointer");
    assert_eq!(pointer.source.args["bytes"], 200_000);
    assert_eq!(pointer.source.args["shareTokens"], 29_000);

    let placements = named_path_placements(&consult, &units);
    let gather_pointers = named_path_gather_pointers(&placements);
    assert!(
        gather_pointers.contains("- crates/d/src/control.rs (200000 bytes, ~66667 tokens)\n"),
        "{gather_pointers}"
    );
    assert!(
        !gather_pointers.contains("docs/design.md"),
        "{gather_pointers}"
    );

    let detail = runtime
        .campaign
        .consult_runtime_consult_get_query_seam(
            runtime.campaign_ports(),
            json!({ "consultId": consult_id }),
        )
        .unwrap();
    let rendered = crate::athena_render::render_view(
        &json!({ "operation": "detail", "reply": detail, "nowMs": now_ms() }),
    )
    .unwrap();
    assert!(
        rendered.contains("files named in the prompt:"),
        "{rendered}"
    );
    assert!(
        rendered.contains(
            "- crates/d/src/control.rs: pointer (200000 bytes, ~66667 tokens; share 29000 tokens)"
        ),
        "{rendered}"
    );
    assert!(
        rendered.contains("- docs/design.md: whole (3000 bytes, ~1000 tokens)"),
        "{rendered}"
    );
}

/// When the prompt names only a symbol in the oversized file, the consult
/// proceeds and the panel gets that symbol's full source, retrieved through
/// the same symbol-level source lookup a seat uses, instead of the whole file.
#[tokio::test]
async fn oversized_file_named_with_a_symbol_proceeds_with_that_symbol_in_full() {
    let (runtime, _routing) = runtime_with_seated_panel(&MID_ROSTER);
    let repo = prepare_evidence_test_repo(&runtime, "mention-with-symbol");
    commit_oversized_control_file(&repo);
    let ack = runtime
            .campaign.athena_consult_op(runtime.owned_campaign_ports(), mid_roster_params(
                &runtime,
                &repo,
                "Adversarial design review of route admission.\nFrom the shipped daemon, read only these symbols, not whole files:\n- crates/d/src/control.rs: `handle_route_open` (admission), and the bind commit path it calls.",
            ))
            .await
            .expect("a mentioned file never refuses the fire");
    let consult_id = ack["consultId"].as_str().unwrap().to_string();
    let consult = runtime.store.get_consult(&consult_id).unwrap().unwrap();
    assert_eq!(consult.evidence_includes_json, "[]");
    let named = consult_named_paths(&consult).unwrap();
    assert_eq!(named.len(), 1);
    assert_eq!(named[0].symbols, vec!["handle_route_open".to_string()]);
    assert_eq!(
        named[0].mode,
        crate::consult::named_paths::NamedPathMode::Deferred
    );

    crate::consult::named_paths::set_named_symbol_zoom_for_test(Some(
        [(
            (
                "crates/d/src/control.rs".to_string(),
                "handle_route_open".to_string(),
            ),
            json!({
                "structuredContent": {
                    "path": "crates/d/src/control.rs",
                    "symbol": "handle_route_open",
                    "kind": "function",
                    "startLine": 1,
                    "endLine": 3,
                    "text": "not what the module reads"
                },
                "content": []
            }),
        )]
        .into_iter()
        .collect(),
    ));
    classify_and_drive(&runtime, &consult_id, "DESIGN_REVIEW").await;
    crate::consult::named_paths::set_named_symbol_zoom_for_test(None);

    let consult = runtime.store.get_consult(&consult_id).unwrap().unwrap();
    assert_eq!(
        consult.phase,
        ConsultPhase::Gather.into(),
        "{:?}",
        consult.terminal_reason
    );
    let units = named_path_units(&runtime, &consult_id);
    let signature = units
        .iter()
        .find_map(|unit| match &unit.payload {
            EvidencePayload::Signature(signature) => Some(signature),
            _ => None,
        })
        .expect("the named symbol's source is in the package");
    assert_eq!(signature.symbol, "handle_route_open");
    assert!(
        signature
            .text
            .contains("pub fn handle_route_open(request: Request) -> Reply {")
            && signature.text.contains("admit(request)"),
        "{}",
        signature.text
    );
    assert!(
        !units.iter().any(|unit| unit.kind() == "include"),
        "the file is not sent whole"
    );
    let placement = units
        .iter()
        .find(|unit| unit.source.tool == crate::consult::named_paths::NAMED_PATH_SOURCE_TOOL)
        .expect("the placement is recorded");
    assert_eq!(placement.source.args["mode"], "symbols");
    assert_eq!(
        placement.source.args["symbols"],
        json!(["handle_route_open"])
    );
}

/// A mandatory include is never excerpted to fit a selected seat.
#[tokio::test]
async fn oversized_evidence_include_refuses_at_intake_naming_its_size() {
    let (runtime, _) = runtime_with_seated_panel(&MID_ROSTER);
    let repo = prepare_evidence_test_repo(&runtime, "include-oversized");
    commit_oversized_control_file(&repo);
    let mut params = mid_roster_params(&runtime, &repo, "Review the route admission");
    params["evidence"] = json!({"include":["crates/d/src/control.rs"]});
    let error = runtime
        .campaign
        .athena_consult_op(runtime.owned_campaign_ports(), params)
        .await
        .unwrap_err();
    let reason = &error.message;
    assert!(
        reason.contains("crates/d/src/control.rs (200,000 bytes, ~66,667 tokens)"),
        "{reason}"
    );
    assert!(
        reason.contains("60000 tokens, set by mid/seat (context window 200000 tokens)"),
        "{reason}"
    );
    assert_no_model_attempts(&runtime);
}

fn blind_test_verdict_record(
    member: &str,
    round: i64,
    status: &str,
) -> prefrontal_core::consult::MemberVerdictRecord {
    prefrontal_core::consult::MemberVerdictRecord {
        round,
        member_key: member.to_string(),
        attempt_id: format!("{member}-r{round}"),
        verdict_json: json!({ "verdict_status": status }).to_string(),
        based_on: 0,
        ingest_flags_json: "[]".to_string(),
    }
}

fn blind_test_request(key: &str, member: &str) -> ResolvedRequest {
    ResolvedRequest {
        key: key.to_string(),
        kind: prefrontal_core::consult::ResolvedRequestKind::Read {
            path: "/repo/brief.md".to_string(),
            start_line: 1,
            end_line: 40,
        },
        contributions: vec![prefrontal_core::consult::RequestContribution {
            member_id: member.to_string(),
            ordinal: 0,
            priority: prefrontal_core::consult::RequestPriority::Blocking,
            expected_discriminant: None,
            max_tokens: None,
        }],
    }
}

fn blind_test_execution(
    round: i64,
    key: &str,
    state: RequestState,
    error: Option<Value>,
) -> prefrontal_core::consult::RequestExecutionRecord {
    prefrontal_core::consult::RequestExecutionRecord {
        round,
        request_key: key.to_string(),
        kind: prefrontal_core::consult::RequestKind::Deterministic,
        state,
        input_evidence_watermark: 0,
        unit_ids_json: (state == RequestState::Executed).then(|| "[\"ev-1\"]".into()),
        error_json: error.map(|error| error.to_string()),
    }
}

#[test]
fn pinned_consult_partial_refusal_is_not_blind_when_evidence_was_served() {
    let member = "slot0:openai/gpt-6-astra";
    let failed = "git:diff:1111111..2222222:/repo/example";
    let served = "read:/repo/example/ExampleTests/Fixtures/recipes-v1/recipe.json:1-400";
    let rounds = vec![(
        0,
        vec![
            blind_test_request(failed, member),
            blind_test_request(served, member),
        ],
        vec![
            blind_test_execution(
                0,
                failed,
                RequestState::Failed,
                Some(json!({"code": "pinned_follow_up_refused"})),
            ),
            blind_test_execution(0, served, RequestState::Executed, None),
        ],
    )];
    let mut record = blind_test_verdict_record(member, 1, "need_more_context");
    assert!(blind_seats_from(&rounds, &[&record]).is_empty());
    record.based_on = 34;
    assert!(
        blind_seats_from(&[], &[&record]).is_empty(),
        "shared package evidence also prevents blindness"
    );
    record.based_on = 0;
    assert_eq!(blind_seats_from(&[], &[&record]).len(), 1);
    let mut empty = rounds.clone();
    empty[0].2[1].unit_ids_json = Some("[]".into());
    assert_eq!(
        blind_seats_from(&empty, &[&record]).len(),
        1,
        "a successful request with no evidence is not sight"
    );
}

#[test]
fn pinned_consult_surviving_members_counts_delivering_seats_across_rounds() {
    let records = (0..3)
        .map(|round| {
            blind_test_verdict_record(
                "slot0:openai/gpt-6-astra",
                round,
                if round == 2 {
                    "final"
                } else {
                    "need_more_context"
                },
            )
        })
        .collect::<Vec<_>>();
    assert_eq!(delivering_members(&records.iter().collect::<Vec<_>>()), 1);
    let earlier = blind_test_verdict_record("slot1:kimi-code-plan-global/k3", 0, "final");
    let mut refs = records.iter().collect::<Vec<_>>();
    refs.push(&earlier);
    assert_eq!(
        delivering_members(&refs),
        2,
        "a later death does not erase a delivered verdict"
    );
    assert_eq!(delivering_members(&[]), 0);
}

#[tokio::test]
async fn pinned_consult_synthesis_header_counts_one_delivery_in_three_rounds() {
    let runtime = runtime();
    let consult = create_runtime_consult(&runtime, "ct-recorded-three-rounds", &[]);
    let conn = rusqlite::Connection::open(&runtime.core_ctx.sqlite_path).unwrap();
    let plan = json!({"schema": 1, "class": "AUDIT", "evidence_mode": "shared", "execution_mode": "vocabulary-restricted",
            "panel_spec": {"size": 4, "iq_floor": 0, "diversity": "family", "class": "AUDIT"}, "gather": false});
    conn.execute("UPDATE consult SET classified_plan_json=?1 WHERE consult_id=?2",
            rusqlite::params![json!({"requestedPlan": plan, "executedPlan": plan, "requestedPanelOfOne": false, "clamps": []}).to_string(), consult.consult_id]).unwrap();
    let member = "slot0:openai/gpt-6-astra";
    let mut epoch = consult.phase_epoch;
    for round in 0..3 {
        let panel = PanelRoundInput {
            consult_id: consult.consult_id.clone(),
            round,
            panel_json: json!([{"routeKey": "openai/gpt-6-astra", "promptParams": {}}]).to_string(),
            runner_up_json: "[]".into(),
            admission_snapshot_ref: "recorded-panel".into(),
            shortfall_json: Some(json!({"code": "size_reduced", "seated": 1}).to_string()),
            selection_meta_json: None,
        };
        let phase = if round == 0 {
            ConsultPhase::Classify
        } else {
            ConsultPhase::Merge
        };
        let ConsultCasOutcome::Applied { phase_epoch } = runtime
            .store
            .enter_fanout(phase, epoch, &panel, now_ms())
            .unwrap()
        else {
            panic!("fanout");
        };
        epoch = phase_epoch;
        let attempt = PrepareLlmAttemptInput {
            attempt_id: format!("recorded-verdict-r{round}"),
            consult_id: consult.consult_id.clone(),
            phase: ConsultPhase::Fanout,
            round,
            subject_key: member.into(),
            attempt_n: 1,
            input_evidence_watermark: 0,
            payload_digest: payload_digest("{}").unwrap(),
            send_payload_json: "{}".into(),
            registry_context_json: None,
            session_id: format!("recorded-session-r{round}"),
            send_id: format!("recorded-send-r{round}"),
            next_action_at: now_ms(),
        };
        runtime
            .store
            .prepare_llm_attempt(&attempt, now_ms())
            .unwrap();
        runtime
            .store
            .transition_llm_attempt(
                &attempt.attempt_id,
                prefrontal_core::consult::AttemptTrigger::SendAcknowledged,
                now_ms(),
            )
            .unwrap();
        let verdict = json!({"member_id": member, "round": round, "based_on": format!("P{round}"), "basis_watermark": 0,
                "verdict_status": if round == 2 { "final" } else { "need_more_context" }, "claims": [], "residual_gaps": [], "narrative": "needs ensureRecipe"});
        runtime
            .store
            .record_member_verdict(
                &attempt.attempt_id,
                member,
                &verdict.to_string(),
                "[]",
                now_ms(),
            )
            .unwrap();
        if round < 2 {
            let merge = MergeRoundInput {
                consult_id: consult.consult_id.clone(),
                round,
                resolved_requests_json: "[]".into(),
                budget_json: "{}".into(),
                requests: vec![],
            };
            let ConsultCasOutcome::Applied { phase_epoch } = runtime
                .store
                .enter_merge(ConsultPhase::Fanout, epoch, &merge, now_ms())
                .unwrap()
            else {
                panic!("merge");
            };
            epoch = phase_epoch;
        }
    }
    conn.execute("UPDATE consult SET phase='synthesize',round=-1,phase_epoch=phase_epoch+1 WHERE consult_id=?1", [&consult.consult_id]).unwrap();
    let snapshot = runtime
        .store
        .get_consult_snapshot(&consult.consult_id)
        .unwrap()
        .unwrap();
    runtime
        .campaign
        .drive_consult_synthesize(runtime.owned_campaign_ports(), &snapshot)
        .await
        .unwrap();
    let snapshot = runtime
        .store
        .get_consult_snapshot(&consult.consult_id)
        .unwrap()
        .unwrap();
    let frozen: Value = serde_json::from_str(
        snapshot
            .attempts
            .iter()
            .find(|attempt| attempt.phase == ConsultPhase::Synthesize)
            .unwrap()
            .registry_context_json
            .as_deref()
            .unwrap(),
    )
    .unwrap();
    assert_eq!(frozen["header"]["surviving_members"], 1);
    assert_eq!(frozen["header"]["rounds_executed"], json!([0, 1, 2]));
}

#[tokio::test]
async fn admission_and_death_counts_remain_distinct() {
    let runtime = runtime();
    let id = "ct-admission-and-death-counts";
    let consult = create_runtime_consult(&runtime, id, &[]);
    let conn = rusqlite::Connection::open(&runtime.core_ctx.sqlite_path).unwrap();
    let plan = json!({"schema": 1, "class": "AUDIT", "evidence_mode": "shared", "execution_mode": "vocabulary-restricted",
            "panel_spec": {"size": 3, "iq_floor": 80, "diversity": "family", "class": "AUDIT"}, "gather": false});
    conn.execute("UPDATE consult SET classified_plan_json=?1 WHERE consult_id=?2",
            rusqlite::params![json!({"requestedPlan": plan, "executedPlan": plan, "requestedPanelOfOne": false, "clamps": []}).to_string(), id]).unwrap();
    let members = json!([
        {"routeKey": "anthropic/claude-opus-5-5", "family": "claude", "promptParams": {}},
        {"routeKey": "openai/gpt-6-astra", "family": "gpt", "promptParams": {}}
    ]);
    let funnel = json!({"catalog": 758, "reachable": 8, "operatorAdmitted": 8, "packageFit": 4,
            "quotaEligible": 4, "adequacyEligible": 4, "distinctFamilies": 2, "initiallyAdmitted": 2});
    let mut panel = PanelRoundInput {
        consult_id: id.into(),
        round: 0,
        panel_json: members.to_string(),
        runner_up_json: "[]".into(),
        admission_snapshot_ref: "recorded-panel".into(),
        shortfall_json: Some(
            json!({"code": "diversity_unmeetable", "seated": 2, "funnel": funnel,
                "causes": [{"model": "third/walled", "reason": "quota_exhausted"}]})
            .to_string(),
        ),
        selection_meta_json: Some(json!({"width": 3, "funnel": funnel}).to_string()),
    };
    runtime
        .store
        .enter_fanout(
            ConsultPhase::Classify,
            consult.phase_epoch,
            &panel,
            now_ms(),
        )
        .unwrap();
    for slot in 0..2 {
        let member = format!("slot{slot}:{}", members[slot]["routeKey"].as_str().unwrap());
        let attempt = PrepareLlmAttemptInput {
            attempt_id: format!("{id}-{slot}"),
            consult_id: id.into(),
            phase: ConsultPhase::Fanout,
            round: 0,
            subject_key: member.clone(),
            attempt_n: 1,
            input_evidence_watermark: 0,
            payload_digest: payload_digest("{}").unwrap(),
            send_payload_json: "{}".into(),
            registry_context_json: None,
            session_id: format!("{id}-session-{slot}"),
            send_id: format!("{id}-send-{slot}"),
            next_action_at: now_ms(),
        };
        runtime
            .store
            .prepare_llm_attempt(&attempt, now_ms())
            .unwrap();
        runtime
            .store
            .transition_llm_attempt(
                &attempt.attempt_id,
                prefrontal_core::consult::AttemptTrigger::SendAcknowledged,
                now_ms(),
            )
            .unwrap();
        if slot == 0 {
            conn.execute("UPDATE llm_attempt SET state='failed', error_json=?1 WHERE attempt_id=?2", rusqlite::params![
                    json!({"code": "confirmed_terminal_no_output", "provider": {"class": "permanent", "provider_code": "output_ceiling"}}).to_string(), attempt.attempt_id]).unwrap();
            let failed = runtime
                .store
                .get_llm_attempt(&attempt.attempt_id)
                .unwrap()
                .unwrap();
            crate::consult::panel_seating::record_death(&mut panel, &failed).unwrap();
        } else {
            let verdict = json!({"member_id": member, "round": 0, "based_on": "P0", "basis_watermark": 0,
                    "verdict_status": "final", "claims": [], "residual_gaps": [], "narrative": "review complete"});
            runtime
                .store
                .record_member_verdict(
                    &attempt.attempt_id,
                    &member,
                    &verdict.to_string(),
                    "[]",
                    now_ms(),
                )
                .unwrap();
        }
    }
    conn.execute(
        "UPDATE panel_round SET shortfall_json=?1 WHERE consult_id=?2",
        rusqlite::params![panel.shortfall_json, id],
    )
    .unwrap();
    conn.execute("UPDATE consult SET phase='synthesize',round=-1,phase_epoch=phase_epoch+1 WHERE consult_id=?1", [id]).unwrap();
    let snapshot = runtime.store.get_consult_snapshot(id).unwrap().unwrap();
    runtime
        .campaign
        .drive_consult_synthesize(runtime.owned_campaign_ports(), &snapshot)
        .await
        .unwrap();
    let snapshot = runtime.store.get_consult_snapshot(id).unwrap().unwrap();
    let frozen: Value = serde_json::from_str(
        snapshot
            .attempts
            .iter()
            .find(|attempt| attempt.phase == ConsultPhase::Synthesize)
            .unwrap()
            .registry_context_json
            .as_deref()
            .unwrap(),
    )
    .unwrap();
    let header = &frozen["header"];
    assert_eq!(header["panelSeating"]["initiallyAdmitted"], 2);
    assert_eq!(header["panelSeating"]["seated"], 1);
    assert_eq!(header["surviving_members"], 1);
    assert_eq!(header["initially_admitted"], 2);
    assert_eq!(header["candidateFunnel"]["initiallyAdmitted"], 2);
    assert_eq!(header["candidateFunnel"]["surviving"], 1);
    assert_eq!(header["candidateFunnel"]["replaced"], 0);
    assert_eq!(header["executionOutcomes"][0]["detail"], "output_ceiling");
    assert_eq!(
        header["executionOutcomes"][0]["outerCode"],
        "confirmed_terminal_no_output"
    );
    let text = header["panelSeating"]["shortfallText"].as_str().unwrap();
    assert!(text.contains("seated 2"), "{text}");
    assert!(text.contains("replied 1"), "{text}");
    let seating_text = text.split("; execution outcomes:").next().unwrap();
    assert!(!seating_text.contains("member_died"), "{text}");
    assert_eq!(header["shortfall"]["causes"].as_array().unwrap().len(), 2);
    assert_eq!(header["deaths"].as_array().unwrap().len(), 1);
}

/// Without initial or follow-up evidence, a seat cannot contribute agreement.
/// Serving a later follow-up restores sight even if another request is refused.
#[test]
fn a_seat_refused_what_it_asked_for_is_named_and_excluded_from_agreement() {
    let refused = json!({ "code": "package_budget_unmeetable" });
    let rounds = vec![
        (
            0,
            vec![
                blind_test_request("read:/repo/brief.md:1-40", "slot1:openai/gpt-6-astra"),
                blind_test_request("read:/repo/design.md:1-40", "slot0:xai/grok-4.7"),
            ],
            vec![
                blind_test_execution(
                    0,
                    "read:/repo/brief.md:1-40",
                    RequestState::Failed,
                    Some(refused.clone()),
                ),
                blind_test_execution(
                    0,
                    "read:/repo/design.md:1-40",
                    RequestState::Failed,
                    Some(refused.clone()),
                ),
            ],
        ),
        (
            1,
            vec![blind_test_request(
                "read:/repo/design.md:1-40",
                "slot0:xai/grok-4.7",
            )],
            vec![blind_test_execution(
                1,
                "read:/repo/design.md:1-40",
                RequestState::Executed,
                None,
            )],
        ),
    ];
    let records = [
        blind_test_verdict_record("slot0:xai/grok-4.7", 1, "final"),
        blind_test_verdict_record("slot1:openai/gpt-6-astra", 1, "final"),
        blind_test_verdict_record("slot2:moonshot/k3", 1, "need_more_context"),
    ];
    let record_refs = records.iter().collect::<Vec<_>>();
    let blind = blind_seats_from(&rounds, &record_refs);
    let members = blind
        .iter()
        .map(|seat| seat.member.as_str())
        .collect::<Vec<_>>();
    assert_eq!(members, ["slot1:openai/gpt-6-astra", "slot2:moonshot/k3"]);
    assert_eq!(blind[0].lacked[0]["requestKey"], "read:/repo/brief.md:1-40");
    assert_eq!(blind[0].lacked[0]["error"], refused);

    // slot1 rejects slot0's claim from a later round: a measurable disagreement,
    // until the blind seat is excluded.
    let claim = |id: &str, stance: prefrontal_core::consult::ClaimStance, target: Option<&str>| {
        prefrontal_core::consult::VerdictClaim {
            id: id.to_string(),
            statement: format!("statement {id}"),
            stance,
            target_claim_id: target.map(str::to_string),
            confidence: 0.8,
            evidence_refs: Vec::new(),
            contra_evidence_refs: Vec::new(),
        }
    };
    let verdict = |member: &str, round: u32, claims| prefrontal_core::consult::MemberVerdict {
        member_id: member.to_string(),
        round,
        verdict_status: prefrontal_core::consult::VerdictStatus::Final,
        based_on: prefrontal_core::consult::BasedOnToken::PackageRound(round),
        basis_watermark: 0,
        claims,
        residual_gaps: Vec::new(),
        narrative: format!("narrative {member}"),
    };
    let processed = process_verdicts(
        &[
            verdict(
                "slot0:xai/grok-4.7",
                0,
                vec![claim(
                    "c1",
                    prefrontal_core::consult::ClaimStance::Support,
                    None,
                )],
            ),
            verdict(
                "slot1:openai/gpt-6-astra",
                1,
                vec![claim(
                    "c2",
                    prefrontal_core::consult::ClaimStance::Reject,
                    Some("c1"),
                )],
            ),
        ],
        &[],
    );
    let everyone = assess_synthesis(ConsultClass::DesignReview, &processed, false, 2, false);
    assert_eq!(
        everyone.disagreement_ratio, 1.0,
        "the blind seat's rejection would count"
    );
    let sighted = sighted_verdicts(&processed, &blind);
    assert_eq!(sighted.len(), 1);
    let assessment = assess_synthesis(ConsultClass::DesignReview, &sighted, false, 1, false);
    assert_eq!(assessment.disagreement_ratio, 0.0);
    assert!(assessment.matrix.stance_edges.is_empty());

    // The synthesis names each blind seat and what it lacked.
    let mechanical = json!({
        "header": { "blindSeats": blind },
        "matrix": assessment.matrix,
        "sentinels": assessment.sentinels,
        "disagreement_ratio": assessment.disagreement_ratio,
        "verdict_refs": [],
        "verdicts": [],
    });
    let rendered = render_mechanical_assessment(&mechanical);
    let blind_section = rendered
        .split("BLIND SEATS")
        .nth(1)
        .expect("blind seats section");
    assert!(blind_section.contains("slot1:openai/gpt-6-astra"));
    assert!(blind_section.contains("read:/repo/brief.md:1-40"));
    assert!(blind_section.contains("slot2:moonshot/k3"));
    let digest =
        consult_notify_digest(&json!({ "header": { "blindSeats": blind }, "narrative": "x" }));
    assert!(digest.contains("blind seats"), "{digest}");
    assert!(digest.contains("slot1:openai/gpt-6-astra"), "{digest}");
}

#[tokio::test]
async fn decisionless_pins_bind_once_before_send_and_keep_the_true_report_run() {
    for origin in ["roster", "operator", "frozen"] {
        let recorder = Arc::new(FakeRouteCooldownRecorder::default());
        *recorder.pin_surface.lock().unwrap() = crate::routing_cooldown::DecisionSurface::V1;
        let runtime = runtime_with_cooldown_recorder(recorder.clone());
        let consult = create_runtime_consult(&runtime, &format!("ct-report-{origin}"), &[]);
        let route = "mock/pinned-model";
        let context = route_metadata_json(
            Some(json!({"origin":origin}).to_string()),
            route,
            Some(route),
            None,
            crate::routing_cooldown::DecisionSurface::Legacy,
            None,
        );
        let mut attempt = runtime
            .campaign
            .prepare_consult_attempt(
                runtime.owned_campaign_ports(),
                &consult,
                ConsultPhase::Classify,
                -1,
                "",
                1,
                route,
                json!({"variant":"high","runner":test_pin_runner(route)}),
                "prompt".into(),
                None,
                json!([]),
                None,
                context,
            )
            .unwrap();
        runtime
            .campaign
            .ensure_frozen_attempt_report_decision(
                runtime.campaign_ports(),
                &consult,
                &mut attempt,
                1_000,
            )
            .await
            .unwrap();
        runtime
            .campaign
            .ensure_frozen_attempt_report_decision(
                runtime.campaign_ports(),
                &consult,
                &mut attempt,
                1_001,
            )
            .await
            .unwrap();
        let calls = recorder.pin_select_calls.lock().unwrap();
        assert_eq!(calls.len(), 1, "{origin}");
        assert_eq!(calls[0].pin_fallback, None);
        assert_eq!(
            calls[0].pin.as_ref().unwrap(),
            &json!({"model":route,"variant":"low"})
        );
        drop(calls);
        let payload: Value = serde_json::from_str(
            &runtime
                .campaign
                .consult_send_payload_for_dispatch(&attempt)
                .unwrap(),
        )
        .unwrap();
        let decision = format!("pin-decision:{route}");
        assert_eq!(payload["route_decision_id"], decision);
        let context: Value =
            serde_json::from_str(attempt.registry_context_json.as_deref().unwrap()).unwrap();
        assert_eq!(context["decisionSurface"], "v1");
        assert!(!runtime
            .store
            .set_prepared_attempt_report_decision(
                &attempt.attempt_id,
                "second-decision",
                "v1",
                None
            )
            .unwrap());
        let usage = BrocaUsage {
            input_tokens: 3,
            output_tokens: 8,
            ..Default::default()
        };
        crate::routing_report::record_attempt_usage(
            &runtime.store,
            &attempt,
            "actual-broca-run",
            &usage,
            1_002,
        )
        .unwrap();
        crate::routing_report::record_attempt_end(
            &runtime.store,
            &attempt,
            "actual-broca-run",
            RouteOutcome::Completed,
            1_002,
        )
        .unwrap();
        crate::routing_report::sweep(
            &runtime.store,
            &runtime.core_ctx.route_cooldown_recorder,
            1_002,
        )
        .await
        .unwrap();
        let rows = runtime.store.routing_report_due(i64::MAX, 128).unwrap();
        assert_eq!(rows.len(), 1);
        let body: Value = serde_json::from_str(&rows[0].body_json).unwrap();
        assert_eq!(body["decision_id"], decision);
        assert_eq!(body["usage"]["run_id"], "actual-broca-run");
        assert_eq!(body["usage"]["output_tokens"], 8);
        assert!(recorder.outcome_calls.lock().unwrap().is_empty());
    }
}

#[tokio::test]
async fn a_frozen_pin_tier_mismatch_is_cancelled_and_a_refusal_never_falls_back() {
    for mismatch in [false, true] {
        let recorder = Arc::new(FakeRouteCooldownRecorder::default());
        *recorder.pin_surface.lock().unwrap() = crate::routing_cooldown::DecisionSurface::V1;
        let runtime = runtime_with_cooldown_recorder(recorder.clone());
        let consult = create_runtime_consult(&runtime, "ct-report-pin-refused", &[]);
        let route = "mock/pinned-model";
        if !mismatch {
            recorder
                .rejected_pins
                .lock()
                .unwrap()
                .insert(route.into(), "pin_unavailable".into());
        }
        let context = route_metadata_json(
            None,
            route,
            Some(route),
            None,
            crate::routing_cooldown::DecisionSurface::Legacy,
            None,
        );
        let mut attempt = runtime
            .campaign
            .prepare_consult_attempt(
                runtime.owned_campaign_ports(),
                &consult,
                ConsultPhase::Classify,
                -1,
                "",
                1,
                route,
                json!({"runner":test_pin_runner(route)}),
                "prompt".into(),
                None,
                json!([]),
                None,
                context,
            )
            .unwrap();
        if mismatch {
            let mut payload: Value = serde_json::from_str(&attempt.send_payload_json).unwrap();
            payload["model"]["service_tier_chosen"] = json!("fast");
            attempt.send_payload_json = payload.to_string();
        }
        let error = runtime
            .campaign
            .ensure_frozen_attempt_report_decision(
                runtime.campaign_ports(),
                &consult,
                &mut attempt,
                1_000,
            )
            .await
            .unwrap_err();
        assert!(
            error.message.contains("pinned") || error.message.contains("pin_unavailable"),
            "{}",
            error.message
        );
        assert_eq!(recorder.pin_select_calls.lock().unwrap().len(), 1);
        assert!(recorder.select_calls.lock().unwrap().is_empty());
        let current = runtime
            .store
            .get_llm_attempt(&attempt.attempt_id)
            .unwrap()
            .unwrap();
        assert!(crate::routing_report::attempt_decision(&current).is_none());
        crate::routing_report::sweep(
            &runtime.store,
            &runtime.core_ctx.route_cooldown_recorder,
            1_000,
        )
        .await
        .unwrap();
        let rows = runtime.store.routing_report_due(i64::MAX, 128).unwrap();
        if mismatch {
            assert_eq!(rows.len(), 1);
            assert_eq!(
                serde_json::from_str::<Value>(&rows[0].body_json).unwrap(),
                json!({"decision_id":format!("pin-decision:{route}"),"outcome":"cancelled"})
            );
        } else {
            assert!(rows.is_empty());
        }
    }
}

#[tokio::test]
async fn the_pin_recorder_keeps_public_route_identity_separate_from_the_native_runner() {
    for (route, public_provider, native_provider) in [
        ("mock/model", "mock", "mock"),
        (
            "anthropic-platform/model",
            "anthropic-platform",
            "anthropic",
        ),
    ] {
        let recorder = FakeRouteCooldownRecorder::default();
        let mut input = routing_select_input(
            &json!({"consumer":"mason","requirements":{"iq":0,"eq":0}}),
            None,
            None,
            None,
            None,
        )
        .unwrap();
        input.pin = Some(json!({"model":route,"variant":"high"}));
        let admitted = match recorder.select_route_pin_only(input).await.unwrap() {
            crate::routing_cooldown::PinOnlySelection::Admitted(admitted) => admitted,
            crate::routing_cooldown::PinOnlySelection::Rejected(refusal) => {
                panic!("pin refused: {refusal}")
            }
        };
        let chosen: Value = serde_json::from_str(&selected_model_json(&admitted.selected)).unwrap();
        assert_eq!(chosen["providerID"], public_provider);
        assert_eq!(chosen["modelID"], "model");
        assert_eq!(chosen["runner"]["provider"], native_provider);
        assert_eq!(chosen["variant"], "high");
        assert!(crate::routing_report::frozen_model_matches(
            &json!(route),
            &chosen
        ));
        let mut substituted = chosen.clone();
        substituted["providerID"] = json!("different-public-provider");
        assert!(!crate::routing_report::frozen_model_matches(
            &json!(route),
            &substituted
        ));
    }
}

#[tokio::test]
async fn classify_send_typed_quota_error_records_capacity_cooldown() {
    let recorder = Arc::new(FakeRouteCooldownRecorder::default());
    let rt = runtime_with_cooldown_recorder(recorder.clone());
    let mut attempt = usage_attempt(
        "classify-send-quota",
        Some(json!({
            "routeKey": "fable/weekly/high",
            "capacityKey": "fable/weekly"
        })),
        json!({ "provider": "fable", "model": "weekly" }),
        None,
    );
    attempt.phase = ConsultPhase::Classify;
    let error = json!({"provider_code": "provider_quota_error", "retry_after_secs": 11520});

    assert!(
        rt.campaign
            .record_consult_cooldown(rt.campaign_ports(), &attempt, &error, 1_000)
            .await
    );
    let calls = recorder.calls.lock().expect("calls poisoned");
    assert_eq!(calls.len(), 1);
    assert_eq!(calls[0].route_key, "fable/weekly/high");
    assert_eq!(calls[0].capacity_key, "fable/weekly");
    assert_eq!(calls[0].cooldown_until, Some(11_521_000.0));
    assert_eq!(calls[0].quota_exhausted_until, Some(11_521_000.0));
    assert!(!calls[0].provider_wide);
    assert!(calls[0].increment_quota_error);
}

/// The cooldown writer installs no route or capacity wall for an exhausted account that
/// Broca names, by `account_ref` or by its window and reset time. A typed
/// account limit without identity also stays neutral; genuine provider-wide
/// quota remains model/capacity evidence.
#[tokio::test]
async fn only_provider_wide_quota_writes_a_route_wall_not_typed_account_limits() {
    let now = 1_000;
    // An account-limit error carries optional account and window fields so the
    // tests can prove that either identity form stays neutral.
    let account_limit = |account_ref: Option<&str>, window: Option<&str>| {
        let mut error = json!({
            "class": "transient", "message": "429: account limit", "status": 429,
            "retry_after_secs": 403_183.0, "provider_code": "account_limit_exhausted",
        });
        if let Some(window) = window {
            error["limit_window"] = json!(window);
            error["resets_at_ms"] = json!(now + 403_183_000);
        }
        if let Some(account_ref) = account_ref {
            error["account_ref"] = json!(account_ref);
        }
        error
    };
    // `insufficient_quota` used to stand for a provider-wide quota here; it now means
    // an account out of credit (a billing wall, checked below), so the provider-wide
    // quota row uses a quota code.
    let provider_wide = json!({
        "class": "transient",
        "status": 429,
        "provider_code": "quota_exhausted",
        "retry_after_secs": 3_600,
        "message": "You exceeded your current quota",
    });
    for (label, error, walls) in [
        (
            "account_ref",
            account_limit(Some("d4bc9dbc"), Some("seven_day")),
            false,
        ),
        (
            "account_ref alone",
            account_limit(Some("d4bc9dbc"), None),
            false,
        ),
        (
            "window and reset",
            account_limit(None, Some("seven_day")),
            false,
        ),
        ("no account named", account_limit(None, None), false),
        ("provider-wide quota", provider_wide, true),
    ] {
        let recorder = Arc::new(FakeRouteCooldownRecorder::default());
        let rt = runtime_with_cooldown_recorder(recorder.clone());
        let attempt = usage_attempt(
            "account-scope",
            Some(
                json!({ "routeKey": "anthropic/claude-opus-5-5", "capacityKey": "anthropic/claude-opus-5-5" }),
            ),
            json!({ "provider": "anthropic", "model": "claude-opus-5-5" }),
            None,
        );

        assert_eq!(
            rt.campaign
                .record_consult_cooldown(rt.campaign_ports(), &attempt, &error, now)
                .await,
            walls,
            "{label}"
        );
        let calls = recorder.calls.lock().expect("calls poisoned");
        if walls {
            assert_eq!(calls.len(), 1, "{label}");
            assert_eq!(
                calls[0].wall_class,
                Some(ProviderWallClass::Quota),
                "{label}"
            );
            assert!(calls[0].quota_exhausted_until.is_some(), "{label}");
        } else {
            assert!(
                calls.is_empty(),
                "{label}: an exhausted named account walls no route: {calls:?}"
            );
        }
    }
}

/// A consult or spec seat whose provider is out of credit is classified like a quota
/// wall (the seat settles as rate-limited and the panel goes on without it), and
/// routing hears a provider-wide billing wall for the bounded re-probe horizon, not a
/// reset: for Broca's `billing_exhausted` and the legacy `insufficient_quota`, even
/// when a retry hint rides along.
#[tokio::test]
async fn a_billing_wall_seat_settles_like_a_quota_wall_and_walls_the_provider_for_the_reprobe() {
    let now = 1_000;
    let mut hinted = crate::llm_runner_consumer::legacy_insufficient_quota_error();
    hinted["retry_after_secs"] = json!(3_600);
    for (label, error) in [
        (
            "billing_exhausted",
            crate::llm_runner_consumer::billing_exhausted_xai_no_account_error(),
        ),
        (
            "legacy insufficient_quota",
            crate::llm_runner_consumer::legacy_insufficient_quota_error(),
        ),
        (
            "legacy insufficient_quota with a retry hint",
            hinted.clone(),
        ),
    ] {
        let recorder = Arc::new(FakeRouteCooldownRecorder::default());
        let rt = runtime_with_cooldown_recorder(recorder.clone());
        let attempt = usage_attempt(
            "billing-seat",
            Some(json!({ "routeKey": "xai/grok-4.7", "capacityKey": "xai/grok-4.7" })),
            json!({ "provider": "xai", "model": "grok-4.7" }),
            None,
        );
        assert_eq!(
            rt.campaign
                .capture_consult_cooldown_sources(rt.campaign_ports(), &attempt, Some(&error), now)
                .await,
            Some(prefrontal_core::manager::rate_limit::RateLimitKind::QuotaExhausted),
            "{label}"
        );
        let calls = recorder.calls.lock().expect("calls poisoned");
        assert_eq!(calls.len(), 1, "{label}");
        assert_eq!(
            calls[0].wall_class,
            Some(ProviderWallClass::Billing),
            "{label}"
        );
        assert!(calls[0].provider_wide, "{label}");
        let until = (now + prefrontal_core::manager::rate_limit::BILLING_WALL_REPROBE_MS) as f64;
        assert_eq!(calls[0].quota_exhausted_until, Some(until), "{label}");
        assert_eq!(calls[0].cooldown_until, Some(until), "{label}");
    }
    // One credential out of credit is not the provider out of credit: a billing wall
    // that names its credential records no wall and takes the normal retry path, as an
    // exhausted named account does. Driven by Broca's named-credential xAI capture and
    // by the legacy OpenAI shape with an `account_ref` added.
    let mut openai = crate::llm_runner_consumer::legacy_insufficient_quota_error();
    openai["account_ref"] = json!("chatgpt-credential-a");
    for (route, provider, model, named) in [
        (
            "xai/grok-4.7",
            "xai",
            "grok-4.7",
            crate::llm_runner_consumer::billing_exhausted_xai_account_error(),
        ),
        ("openai/gpt-6.1-sol", "openai", "gpt-6.1-sol", openai),
    ] {
        let recorder = Arc::new(FakeRouteCooldownRecorder::default());
        let rt = runtime_with_cooldown_recorder(recorder.clone());
        let attempt = usage_attempt(
            "billing-seat-named",
            Some(json!({ "routeKey": route, "capacityKey": route })),
            json!({ "provider": provider, "model": model }),
            None,
        );
        assert_eq!(
            rt.campaign
                .capture_consult_cooldown_sources(rt.campaign_ports(), &attempt, Some(&named), now)
                .await,
            None,
            "{route}"
        );
        assert!(
            recorder.calls.lock().expect("calls poisoned").is_empty(),
            "{route}: a named credential walls no route"
        );
    }
}

#[test]
fn synthesizer_pin_reads_from_effective_config() {
    let base = |synthesizer: Value| {
        json!({
                "maxPanelSize": 5,
                "iqFloor": {"audit": 70, "designReview": 70, "diagnose": 80, "evaluate": 60, "explain": 50},
                "proMemberMaxPackageTokens": 12000,
                "gather": {"maxPackageTokens": {"audit": 48000, "designReview": 40000, "diagnose": 32000, "evaluate": 24000, "explain": 12000}, "maxSteps": 80},
                "synthesizer": synthesizer
            })
            .to_string()
    };
    assert!(synthesizer_pin_from_config(None).is_none(), "absent config");
    let pinned = base(json!({"model": "anthropic/claude-opus-4-8", "variant": "xhigh"}));
    let pin = synthesizer_pin_from_config(Some(&pinned)).expect("pin parses");
    assert_eq!(pin.model, "anthropic/claude-opus-4-8");
    assert_eq!(pin.variant.as_deref(), Some("xhigh"));
    // A blank model never pins, and configs written before the field parse clean.
    let blank = base(json!({"model": "  "}));
    assert!(synthesizer_pin_from_config(Some(&blank)).is_none());
    let absent = base(Value::Null);
    assert!(synthesizer_pin_from_config(Some(&absent)).is_none());
}

#[test]
fn synthesizer_pin_overrides_inherited_aggregator_route() {
    // Both aggregator seats (verdict Synthesize AND spec merge) resolve through this
    // helper: the pin outranks slot-0 inheritance, absence keeps the inherited route and
    // params byte-identical. One shared helper keeps either seat from running unpinned.
    let inherited_params = json!({"variant": "max", "other": 1});
    let pin = AdmittedSynthesizerPin {
        pin: EffectiveSynthesizerConfig {
            model: "anthropic/claude-opus-5".to_string(),
            variant: Some("high".to_string()),
        },
        prompt_params: json!({}),
        capacity_key: "anthropic/claude-opus-5".into(),
        decision_id: "pin-decision".into(),
        decision_surface: crate::routing_cooldown::DecisionSurface::Legacy,
        credit_reselected_from: None,
        review_reselected_from: None,
    };
    let (route, params) =
        synthesizer_pinned_route(Some(&pin), "openai/gpt-5.6-sol", &inherited_params);
    assert_eq!(route, "anthropic/claude-opus-5");
    assert_eq!(
        params,
        json!({"variant": "high"}),
        "pin params carry only the pinned variant"
    );

    let bare_pin = AdmittedSynthesizerPin {
        pin: EffectiveSynthesizerConfig {
            model: "anthropic/claude-opus-5".to_string(),
            variant: None,
        },
        prompt_params: json!({}),
        capacity_key: "anthropic/claude-opus-5".into(),
        decision_id: "pin-decision".into(),
        decision_surface: crate::routing_cooldown::DecisionSurface::Legacy,
        credit_reselected_from: None,
        review_reselected_from: None,
    };
    let (_, bare_params) =
        synthesizer_pinned_route(Some(&bare_pin), "openai/gpt-5.6-sol", &inherited_params);
    assert_eq!(
        bare_params,
        json!({}),
        "variant-less pin sends no stale inherited variant"
    );

    let (fallback_route, fallback_params) =
        synthesizer_pinned_route(None, "openai/gpt-5.6-sol", &inherited_params);
    assert_eq!(fallback_route, "openai/gpt-5.6-sol");
    assert_eq!(
        fallback_params, inherited_params,
        "absent pin inherits untouched"
    );
}

#[test]
fn legacy_classifier_route_defaults_to_verdict() {
    let legacy: ClassifiedPlan = serde_json::from_value(json!({
        "schema": 1,
        "class": "EVALUATE",
        "evidence_mode": "shared",
        "execution_mode": "vocabulary-restricted",
        "panel_spec": {"size": 1, "iq_floor": 30, "diversity": "none", "class": "mixed"},
        "gather": true
    }))
    .unwrap();
    assert_eq!(legacy.route, ClassifiedRoute::Verdict);
    let mut removed_route = serde_json::to_value(&legacy).unwrap();
    removed_route["route"] = json!("campaign");
    assert!(serde_json::from_value::<ClassifiedPlan>(removed_route).is_err());
}

#[tokio::test]
async fn removed_experiment_request_is_refused_before_creation() {
    let rt = runtime();
    let error = rt
        .campaign
        .athena_consult_op(
            rt.owned_campaign_ports(),
            json!({
                "prompt": "Measure an optimization experiment",
                "requestedKind": "campaign",
                "callerKind": "primary",
                "callerProviderId": "provider",
                "callerDirectory": rt.core_ctx.project_root,
            }),
        )
        .await
        .unwrap_err();
    assert_eq!(error.message, "Athena runs verdict consults only; experiment mode was removed. Send the request without requestedKind campaign.");
    assert!(rt.store.consult_recovery_cycle_ids().unwrap().is_empty());
}

#[tokio::test]
async fn verdict_without_a_council_intent_retries_instead_of_advancing() {
    let runtime = runtime();
    let consult = create_runtime_consult(&runtime, "ct-unresolvable-verdict", &[]);
    let attempt = runtime
        .campaign
        .prepare_consult_attempt(
            runtime.owned_campaign_ports(),
            &consult,
            ConsultPhase::Classify,
            -1,
            "",
            1,
            "mock/classifier",
            json!({}),
            "classify".into(),
            None,
            Value::Array(Vec::new()),
            None,
            None,
        )
        .unwrap();
    runtime
        .store
        .transition_llm_attempt(
            &attempt.attempt_id,
            prefrontal_core::consult::AttemptTrigger::SendAcknowledged,
            10,
        )
        .unwrap();
    let unresolvable_verdict = json!({
        "schema": 1,
        "route": "verdict",
        "class": "UNRESOLVABLE_COUNCIL_INTENT",
        "evidence_mode": "shared",
        "execution_mode": "vocabulary-restricted",
        "panel_spec": { "size": 3, "iq_floor": 70, "diversity": "family", "class": "AUDIT" },
        "gather": true,
    });

    assert!(
        !validate_classified_plan(&unresolvable_verdict),
        "a Verdict must map to a council intent"
    );
    assert!(matches!(
        runtime
            .campaign
            .harvest_classify_reply(
                runtime.campaign_ports(),
                &attempt,
                Some(&unresolvable_verdict.to_string()),
                true,
                11,
            )
            .await,
        ClassifyHarvest::Settled(true)
    ));
    assert_eq!(
        runtime
            .store
            .get_llm_attempt(&attempt.attempt_id)
            .unwrap()
            .unwrap()
            .state,
        LlmAttemptState::Failed,
        "an unresolvable Verdict must settle failed so the classify ladder can retry"
    );
    assert!(
        runtime
            .store
            .get_consult_snapshot(&consult.consult_id)
            .unwrap()
            .unwrap()
            .plan_view
            .is_none(),
        "an unresolvable Verdict must remain on the retry ladder"
    );
}

#[tokio::test]
async fn renudge_keeps_consult_owned_clarification_and_cancels_dead_background_child() {
    use prefrontal_core::ask::store::AskStore;
    use prefrontal_core::ask::types::{AskRecipientKind, RecordAskInput};

    let rt = runtime();
    let asked_at = 1_000;
    let record = |request_id: &str, task_id: &str, owner: Option<&str>| RecordAskInput {
        request_id: Some(request_id.to_string()),
        recipient_kind: AskRecipientKind::ParentSession,
        asker_session_id: task_id.to_string(),
        task_id: Some(task_id.to_string()),
        parent_session_id: Some("ses_parent".to_string()),
        owner_instance_id: owner.map(str::to_string),
        question: "Which behavior should continue?".to_string(),
        context: None,
        why_it_matters: None,
        reversibility: None,
        scope: None,
        material_damage: None,
        refs: None,
        default_decision: None,
        silence_policy: None,
        options: None,
        answer_kind: None,
        urgency: None,
        blocking: Some(true),
        asked_at: Some(asked_at),
    };
    AskStore::record(
        rt.store.as_ref(),
        &record("clarify-ct-owned", "ct_clarify_owned", Some("broca")),
    )
    .unwrap();
    AskStore::record(
        rt.store.as_ref(),
        &record("ask-bg-dead", "bg_dead_child", None),
    )
    .unwrap();

    // Before this exemption, both absent task ids were classified as dead. The ct_ ask has no
    // host task by design, while the bg_ ask proves the dead-child cleanup still runs.
    rt.work
        .run_parent_renudge(rt.work_context().ports, asked_at + 1)
        .await;

    let clarification = AskStore::get(rt.store.as_ref(), "clarify-ct-owned")
        .unwrap()
        .unwrap();
    assert!(clarification.canceled_at.is_none());
    let dead_child = AskStore::get(rt.store.as_ref(), "ask-bg-dead")
        .unwrap()
        .unwrap();
    assert_eq!(dead_child.canceled_at, Some(asked_at + 1));
}

#[tokio::test]
async fn consult_owned_answer_is_never_claimed_by_the_reviver() {
    use prefrontal_core::ask::store::AskStore;
    let rt = runtime();
    let now = now_ms();
    // Owner-loop escalation shape: task_id is a CONSULT id (no manager task
    // row exists), owner_instance is the consult-drive marker. If the reviver
    // claimed this answer, the consult drive could never consume it.
    record_answered_parent_ask(&rt, "ask_owner_loop", "ct_no_such_task", Some("broca"));

    rt.work
        .revive_dead_owner_parent_answers(rt.owned_work_ports(), now)
        .await;

    let ask = AskStore::get(rt.store.as_ref(), "ask_owner_loop")
        .unwrap()
        .unwrap();
    assert!(
        ask.consumed_at.is_none(),
        "consult-owned answers stay unconsumed for the consult drive"
    );
    assert_eq!(
        ask.owner_instance_id.as_deref(),
        Some("broca"),
        "the reviver never re-homes a consult-owned ask"
    );
}

#[tokio::test]
async fn worker_declared_completion_keeps_worker_report_without_synthesized_marker() {
    let task_id = "bg_worker_declared_delivery";
    let (rt, repo) = completed_undeclared_task_fixture(task_id);
    let task = rt.store.get_task(task_id).unwrap().unwrap();
    assert!(
        rt.work
            .claim_completion(
                rt.work_context().ports,
                &task,
                now_ms(),
                CompletionFreshness::ConfirmedGone
            )
            .await
    );
    let claimed = rt.store.get_task(task_id).unwrap().unwrap();
    assert!(rt
        .work
        .finalize_completed_task(
            rt.work_context().ports,
            &claimed,
            "ses_worker_declared_delivery",
            "prov",
            Some("worker-declared report text".into()),
        )
        .await
        .unwrap());
    let delivery = rt
        .store
        .get_result(task_id)
        .unwrap()
        .expect("worker delivery");
    assert_eq!(
        delivery.result_text.as_deref(),
        Some("worker-declared report text")
    );
    assert_ne!(
        delivery.source_session_id,
        "system_synthesized_from_commit_evidence"
    );
    assert!(
        !delivery
            .result_text
            .as_deref()
            .unwrap_or_default()
            .contains("system_synthesized_from_commit_evidence"),
        "worker-declared delivery must remain distinguishable from synthesized evidence"
    );
    let _ = std::fs::remove_dir_all(repo);
}

#[tokio::test]
async fn synthesized_delivery_settles_after_branch_reap() {
    let rt = runtime();
    let task_id = "bg_synthesized_delivery_settlement";
    let repo = rt
        .core_ctx
        .project_root
        .join("synthesized-delivery-settlement-repo");
    init_git_repo(&repo);
    let mut config = crate::worktree::WorktreesConfig::default();
    config.root = Some(
        rt.core_ctx
            .project_root
            .join("synthesized-delivery-settlement-worktrees")
            .to_string_lossy()
            .into_owned(),
    );
    config.hydrate_enabled = false;
    let worktree = crate::worktree::create_task_worktree(
        &config,
        task_id,
        "settlement fixture",
        repo.to_string_lossy().as_ref(),
    )
    .unwrap()
    .unwrap();
    std::fs::write(
        std::path::Path::new(&worktree.path).join("delivery.txt"),
        "detector commit\n",
    )
    .unwrap();
    let status = Command::new("git")
        .arg("-C")
        .arg(&worktree.path)
        .args(["add", "delivery.txt"])
        .status()
        .unwrap();
    assert!(status.success());
    let status = Command::new("git")
        .arg("-C")
        .arg(&worktree.path)
        .args(["commit", "-m", "mason: detector delivery"])
        .status()
        .unwrap();
    assert!(status.success());
    let item = rt
        .store
        .create_item(
            &prefrontal_core::work_graph::types::CreateWorkItemInput::new(
                WorkItemType::Task,
                "settle synthesized detector delivery",
            ),
        )
        .unwrap();
    let task = rt
        .store
        .record_task(
            &RecordTaskInput {
                background_task_id: task_id.into(),
                parent_directory: Some(repo.to_string_lossy().into_owned()),
                status_snapshot: "running".into(),
                task_state: Some("running".into()),
                owner_provider_id: Some("prov".into()),
                worktree_json: Some(serde_json::to_string(&worktree).unwrap()),
                ..Default::default()
            },
            1,
        )
        .unwrap();
    assert!(matches!(
        rt.store.update_task_state(
            task_id,
            &TaskStateUpdate {
                started_at: Some(1),
                ..Default::default()
            },
            task.row_version,
            1,
        ),
        Ok(TaskCasOutcome::Applied { .. })
    ));
    let task = rt.store.get_task(task_id).unwrap().unwrap();
    assert!(matches!(
        rt.store
            .set_task_session(task_id, "ses_synthesized_settlement", task.row_version, 1),
        Ok(TaskCasOutcome::Applied { .. })
    ));
    rt.store.link_execution(&item.id, task_id).unwrap();
    let task = rt.store.get_task(task_id).unwrap().unwrap();
    assert!(
        rt.work
            .claim_completion(
                rt.work_context().ports,
                &task,
                now_ms(),
                CompletionFreshness::ConfirmedGone
            )
            .await
    );
    let claimed = rt.store.get_task(task_id).unwrap().unwrap();
    assert!(rt
        .work
        .finalize_completed_task(
            rt.work_context().ports,
            &claimed,
            "ses_synthesized_settlement",
            "prov",
            None,
        )
        .await
        .unwrap());
    let delivery = rt.store.get_result(task_id).unwrap().unwrap();
    let tip = crate::delivery::work_surface_delivery_header(delivery.result_text.as_deref())["sha"]
        .as_str()
        .unwrap()
        .to_string();
    assert!(delivery
        .result_text
        .as_deref()
        .unwrap_or_default()
        .contains("system_synthesized_from_commit_evidence"));
    let status = Command::new("git")
        .arg("-C")
        .arg(&repo)
        .args(["merge", "--ff-only", &tip])
        .status()
        .unwrap();
    assert!(status.success());
    let status = Command::new("git")
        .arg("-C")
        .arg(&repo)
        .args(["worktree", "remove", "--force", &worktree.path])
        .status()
        .unwrap();
    assert!(status.success());
    let status = Command::new("git")
        .arg("-C")
        .arg(&repo)
        .args(["branch", "-D", &worktree.branch])
        .status()
        .unwrap();
    assert!(status.success(), "the fixture branch is gone");
    let settled = rt
            .work_settle_op(json!({
                "id": item.id,
                "idempotency_key": "settle-synthesized-detector-delivery",
                "merged_ref": tip,
                "expected_integration_head": crate::worktree::current_repo_head(repo.to_str().unwrap()).unwrap(),
                "git_effect_policy": "verify_only",
                "work_quality": 91,
            }))
            .await
            .expect("captured synthesized sha settles after branch reap");
    assert_eq!(settled["outcome"], "settled");
    assert_eq!(settled["provenanceRef"], tip);
    let _ = std::fs::remove_dir_all(repo);
}

#[tokio::test]
async fn mutation_proof_merge_round_filters_prior_attempt_by_round() {
    const CONSULT_ID: &str = "ct_00000000-0000-4000-8000-000000000115";
    const PRIOR_ROUND: i64 = 2;
    const CURRENT_ROUND: i64 = PRIOR_ROUND + 1;
    let runtime = runtime();
    let mut now = 1_000;
    let subject_key = "search:merge-round-regression";
    let request = ResolvedRequest {
        key: subject_key.to_string(),
        kind: ResolvedRequestKind::Search {
            path_filter: None,
            offset: 0,
            lane: "semantic".to_string(),
            query: "same subject requested again".to_string(),
        },
        contributions: vec![RequestContribution {
            member_id: "slot0".to_string(),
            ordinal: 1,
            priority: RequestPriority::Blocking,
            expected_discriminant: None,
            max_tokens: None,
        }],
    };
    let resolved_requests_json = serde_json::to_string(&[request.clone()]).unwrap();

    let created = create_runtime_consult(&runtime, CONSULT_ID, &[]);
    let panel = PanelRoundInput {
        consult_id: CONSULT_ID.to_string(),
        round: 0,
        panel_json: "[]".to_string(),
        runner_up_json: "[]".to_string(),
        admission_snapshot_ref: "merge-round-regression".to_string(),
        shortfall_json: None,
        selection_meta_json: None,
    };
    let mut phase_epoch = match runtime
        .store
        .enter_fanout(ConsultPhase::Classify, created.phase_epoch, &panel, now)
        .unwrap()
    {
        ConsultCasOutcome::Applied { phase_epoch } => phase_epoch,
        ConsultCasOutcome::Lost => panic!("fixture must enter fanout round zero"),
    };
    now += 1;

    // Build the round-3 state only through lifecycle and merge-plan store APIs.
    // The generic transition models a recovered phase commit before record_merge_round restores
    // its plan, so the current request_execution row is a real pending store row.
    for round in 0..PRIOR_ROUND {
        phase_epoch = match runtime
            .store
            .transition_consult(
                CONSULT_ID,
                ConsultPhase::Fanout,
                phase_epoch,
                ConsultPhase::Merge,
                round,
                now,
            )
            .unwrap()
        {
            ConsultCasOutcome::Applied { phase_epoch } => phase_epoch,
            ConsultCasOutcome::Lost => panic!("fixture must enter merge round {round}"),
        };
        now += 1;
        assert!(runtime
            .store
            .record_merge_round(
                &MergeRoundInput {
                    consult_id: CONSULT_ID.to_string(),
                    round,
                    resolved_requests_json: "[]".to_string(),
                    budget_json: "{}".to_string(),
                    requests: Vec::new(),
                },
                now,
            )
            .unwrap());
        now += 1;
        phase_epoch = match runtime
            .store
            .transition_consult(
                CONSULT_ID,
                ConsultPhase::Merge,
                phase_epoch,
                ConsultPhase::Fanout,
                round + 1,
                now,
            )
            .unwrap()
        {
            ConsultCasOutcome::Applied { phase_epoch } => phase_epoch,
            ConsultCasOutcome::Lost => {
                panic!("fixture must return to fanout round {}", round + 1)
            }
        };
        now += 1;
    }

    phase_epoch = match runtime
        .store
        .transition_consult(
            CONSULT_ID,
            ConsultPhase::Fanout,
            phase_epoch,
            ConsultPhase::Merge,
            PRIOR_ROUND,
            now,
        )
        .unwrap()
    {
        ConsultCasOutcome::Applied { phase_epoch } => phase_epoch,
        ConsultCasOutcome::Lost => panic!("fixture must enter prior merge round"),
    };
    now += 1;
    assert!(runtime
        .store
        .record_merge_round(
            &MergeRoundInput {
                consult_id: CONSULT_ID.to_string(),
                round: PRIOR_ROUND,
                resolved_requests_json: resolved_requests_json.clone(),
                budget_json: "{}".to_string(),
                requests: vec![RequestExecutionInput {
                    request_key: subject_key.to_string(),
                    kind: RequestKind::Interpretive,
                }],
            },
            now,
        )
        .unwrap());
    now += 1;

    let prior_attempt_id =
        consult_attempt_id(CONSULT_ID, ConsultPhase::Merge, PRIOR_ROUND, subject_key, 1);
    let prior_payload = json!({"round": PRIOR_ROUND, "subject": subject_key}).to_string();
    assert!(matches!(
        runtime
            .store
            .prepare_llm_attempt(
                &PrepareLlmAttemptInput {
                    attempt_id: prior_attempt_id.clone(),
                    consult_id: CONSULT_ID.to_string(),
                    phase: ConsultPhase::Merge,
                    round: PRIOR_ROUND,
                    subject_key: subject_key.to_string(),
                    attempt_n: 1,
                    input_evidence_watermark: 0,
                    payload_digest: payload_digest(&prior_payload).unwrap(),
                    send_payload_json: prior_payload,
                    registry_context_json: None,
                    session_id: "prior-merge-session".to_string(),
                    send_id: "prior-merge-send".to_string(),
                    next_action_at: now,
                },
                now,
            )
            .unwrap(),
        WriteOnceOutcome::Inserted(_)
    ));
    now += 1;
    assert!(matches!(
        runtime
            .store
            .transition_llm_attempt(
                &prior_attempt_id,
                prefrontal_core::consult::AttemptTrigger::SendAcknowledged,
                now,
            )
            .unwrap(),
        FenceOutcome::Applied(_)
    ));
    now += 1;
    assert!(matches!(
        runtime
            .store
            .promote_evidence(&prior_attempt_id, subject_key, now)
            .unwrap(),
        PromotionOutcome::Published(_)
    ));
    now += 1;

    phase_epoch = match runtime
        .store
        .transition_consult(
            CONSULT_ID,
            ConsultPhase::Merge,
            phase_epoch,
            ConsultPhase::Fanout,
            CURRENT_ROUND,
            now,
        )
        .unwrap()
    {
        ConsultCasOutcome::Applied { phase_epoch } => phase_epoch,
        ConsultCasOutcome::Lost => panic!("fixture must enter current fanout round"),
    };
    now += 1;
    let _current_merge_epoch = match runtime
        .store
        .transition_consult(
            CONSULT_ID,
            ConsultPhase::Fanout,
            phase_epoch,
            ConsultPhase::Merge,
            CURRENT_ROUND,
            now,
        )
        .unwrap()
    {
        ConsultCasOutcome::Applied { phase_epoch } => phase_epoch,
        ConsultCasOutcome::Lost => panic!("fixture must enter current merge round"),
    };
    now += 1;
    assert!(runtime
        .store
        .record_merge_round(
            &MergeRoundInput {
                consult_id: CONSULT_ID.to_string(),
                round: CURRENT_ROUND,
                resolved_requests_json,
                budget_json: "{}".to_string(),
                requests: vec![RequestExecutionInput {
                    request_key: subject_key.to_string(),
                    kind: RequestKind::Interpretive,
                }],
            },
            now,
        )
        .unwrap());

    let before = (
        runtime
            .store
            .get_consult_snapshot(CONSULT_ID)
            .unwrap()
            .unwrap(),
        runtime
            .store
            .list_request_executions(CONSULT_ID, CURRENT_ROUND)
            .unwrap(),
    );
    assert!(before.1.iter().any(|execution| {
        execution.request_key == subject_key
            && execution.kind == RequestKind::Interpretive
            && execution.state == RequestState::Pending
    }));
    assert!(before.0.attempts.iter().any(|attempt| {
        attempt.subject_key == subject_key
            && attempt.round == PRIOR_ROUND
            && attempt.state == LlmAttemptState::Replied
    }));

    // NOT-THE-SPIN proof: the isolated runtime has no routing or AFT providers, so a fresh
    // round-N preparation may fail loudly. That Err, or a prepared round-N attempt, is valid;
    // two unchanged Ok(true) drives are the silent prior-round-match livelock this rejects.
    let first = runtime
        .campaign
        .drive_consult_merge(runtime.owned_campaign_ports(), &before.0)
        .await;
    let after_first = (
        runtime
            .store
            .get_consult_snapshot(CONSULT_ID)
            .unwrap()
            .unwrap(),
        runtime
            .store
            .list_request_executions(CONSULT_ID, CURRENT_ROUND)
            .unwrap(),
    );
    let second = runtime
        .campaign
        .drive_consult_merge(runtime.owned_campaign_ports(), &after_first.0)
        .await;
    let after_second = (
        runtime
            .store
            .get_consult_snapshot(CONSULT_ID)
            .unwrap()
            .unwrap(),
        runtime
            .store
            .list_request_executions(CONSULT_ID, CURRENT_ROUND)
            .unwrap(),
    );
    let spin = matches!(first.as_ref(), Ok(true))
        && matches!(second.as_ref(), Ok(true))
        && before == after_first
        && after_first == after_second;
    assert!(
        !spin,
        "same-subject prior-round reply must not cause two unchanged successful merge drives"
    );
    let prepared_current_round = after_second.0.attempts.iter().any(|attempt| {
        attempt.phase == ConsultPhase::Merge
            && attempt.round == CURRENT_ROUND
            && attempt.subject_key == subject_key
    });
    assert!(
            first.is_err() || second.is_err() || prepared_current_round,
            "driving merge must prepare the current round or fail loudly, never silently reuse r{PRIOR_ROUND}"
        );
}

#[tokio::test]
async fn mutation_proof_merge_round_with_slug_identical_subjects_reaches_all_terminal() {
    // Drive-level regression for the slug-collision stall: a merge round
    // carrying 'architecture contract' and 'architecture-contract' must give
    // EACH request its own attempt and settle both executions. Before the
    // fingerprint suffix, the second request's prepare collided onto the
    // first request's attempt id, the first-write guard preserved the
    // original, and the drive reported Ok(false) every pass while the round
    // never completed. Reuses the merge-round livelock fixture shape.
    const CONSULT_ID: &str = "ct_00000000-0000-4000-8000-000000000111";
    const ROUND: i64 = 0;
    let spaced = "search:semantic:architecture contract";
    let hyphenated = "search:semantic:architecture-contract";
    let recorder = Arc::new(FakeRouteCooldownRecorder::default());
    *recorder
        .select_result
        .lock()
        .expect("select result poisoned") = Some(Ok(crate::routing_cooldown::RouteSelectResult {
        decision_surface: crate::routing_cooldown::DecisionSurface::Legacy,
        selected: crate::routing_cooldown::SelectedRoute {
            model: json!({}),
            route_key: "mock/gather".to_string(),
            capacity_key: String::new(),
            prompt_params: json!({}),
        },
        decision_id: "test-decision".to_string(),
    }));
    let runtime = runtime_with_cooldown_recorder(recorder);
    spawn_fake_aft_catalog_daemon(&runtime).await;
    let mut now = merge_round_with_slug_identical_subjects_fixture(
        &runtime,
        CONSULT_ID,
        ROUND,
        [spaced, hyphenated],
        1_000,
    );

    // Each drive pass prepares at most one attempt, and the rig has no live
    // runner, so the script advances each prepared attempt to replied the way
    // a send acknowledgement plus evidence promotion would. A colliding mint
    // would spin the drive forever; the iteration cap turns that stall into a
    // loud assertion failure instead of a hang. The mint also kicks a
    // background drive worker; the store's first-write fences make concurrent
    // prepares idempotent, and only this loop transitions attempts, so the
    // final state assertions stay deterministic either way.
    for _ in 0..10 {
        let executions = runtime
            .store
            .list_request_executions(CONSULT_ID, ROUND)
            .unwrap();
        if executions
            .iter()
            .all(|execution| execution.state != RequestState::Pending)
        {
            break;
        }
        let snapshot = runtime
            .store
            .get_consult_snapshot(CONSULT_ID)
            .unwrap()
            .unwrap();
        let prepared = snapshot
            .attempts
            .iter()
            .find(|attempt| {
                attempt.phase == ConsultPhase::Merge
                    && attempt.round == ROUND
                    && attempt.state == LlmAttemptState::Prepared
            })
            .map(|attempt| (attempt.attempt_id.clone(), attempt.subject_key.clone()));
        if let Some((attempt_id, subject_key)) = prepared {
            assert!(matches!(
                runtime
                    .store
                    .transition_llm_attempt(
                        &attempt_id,
                        prefrontal_core::consult::AttemptTrigger::SendAcknowledged,
                        now,
                    )
                    .unwrap(),
                FenceOutcome::Applied(_)
            ));
            now += 1;
            assert!(matches!(
                runtime
                    .store
                    .promote_evidence(&attempt_id, &subject_key, now)
                    .unwrap(),
                PromotionOutcome::Published(_)
            ));
            now += 1;
            continue;
        }
        let advanced = runtime
            .campaign
            .drive_consult_merge(runtime.owned_campaign_ports(), &snapshot)
            .await;
        assert!(
            !matches!(advanced, Ok(true)),
            "merge drive claimed an advancing pass while executions are still pending"
        );
    }

    let executions = runtime
        .store
        .list_request_executions(CONSULT_ID, ROUND)
        .unwrap();
    assert!(
        executions
            .iter()
            .all(|execution| execution.state == RequestState::Executed),
        "both slug-identical requests must reach executed, got {executions:?}"
    );
    let snapshot = runtime
        .store
        .get_consult_snapshot(CONSULT_ID)
        .unwrap()
        .unwrap();
    let merge_attempts: Vec<&LlmAttemptRecord> = snapshot
        .attempts
        .iter()
        .filter(|attempt| attempt.phase == ConsultPhase::Merge && attempt.round == ROUND)
        .collect();
    assert!(
        merge_attempts
            .iter()
            .any(|attempt| attempt.subject_key == spaced),
        "the spaced spelling must own a merge attempt"
    );
    assert!(
        merge_attempts
            .iter()
            .any(|attempt| attempt.subject_key == hyphenated),
        "the hyphenated spelling must own a merge attempt, not reuse the spaced one"
    );
}
struct EvidenceProjects {
    roots: Vec<(PathBuf, String)>,
}

impl crate::projects_consumer::ProjectsConsumer for EvidenceProjects {
    fn is_connected(&self) -> bool {
        true
    }

    fn resolve<'a>(
        &'a self,
        _: &'a str,
    ) -> std::pin::Pin<
        Box<
            dyn std::future::Future<
                    Output = Option<crate::projects_consumer::ProjectsResolveResult>,
                > + Send
                + 'a,
        >,
    > {
        Box::pin(async { None })
    }
    fn resolve_admission<'a>(
        &'a self,
        query: &'a str,
        _: Option<&'a crate::projects_consumer::ExecutionBinding>,
    ) -> std::pin::Pin<
        Box<
            dyn std::future::Future<Output = crate::projects_consumer::ProjectAdmission>
                + Send
                + 'a,
        >,
    > {
        use crate::projects_consumer::*;
        Box::pin(async move {
            let Some((root, workspace)) =
                self.roots.iter().find(|(root, _)| root == Path::new(query))
            else {
                return ProjectAdmission::NotAProject { gone: None };
            };
            let root = root.to_string_lossy().into_owned();
            ProjectAdmission::Resolved {
                project_id: root.clone(),
                via: ProjectResolveVia::Registered,
                gone: Some(false),
                workspace_root: Some(workspace.clone()),
                scope: ProjectScope {
                    matched_root: Some(root.clone()),
                    roots: vec![root.clone()],
                    root_records: Some(vec![ProjectRootRecord {
                        root,
                        replaced_roots: Vec::new(),
                        remotes: vec![],
                        identity: Some(RootIdentity::Bound),
                        incarnation: Some(RootIncarnation {
                            kind: "token".into(),
                            value: "a".repeat(64),
                        }),
                        registration_epoch: Some("epoch".into()),
                        approval: Some(RootApproval {
                            state: "approved".into(),
                            journal_seq: Some(1),
                        }),
                    }]),
                    ..Default::default()
                },
            }
        })
    }
}

fn sibling_evidence_repo(runtime: &ManagerRuntime, name: &str) -> PathBuf {
    let repo = runtime.core_ctx.project_root.join(name);
    std::fs::create_dir_all(&repo).unwrap();
    evidence_git(&repo, &["init", "-q", "-b", "main"]);
    evidence_git(&repo, &["config", "user.email", "evidence@example.invalid"]);
    evidence_git(&repo, &["config", "user.name", "Evidence Test"]);
    std::fs::write(repo.join("contract.md"), "sibling contract before fire\n").unwrap();
    std::fs::write(repo.join(".gitignore"), "ignored.md\n").unwrap();
    evidence_git(&repo, &["add", "."]);
    evidence_git(&repo, &["commit", "-q", "-m", "sibling evidence"]);
    std::fs::write(repo.join(".git/cortexkit-root-incarnation"), "a".repeat(64)).unwrap();
    repo.canonicalize().unwrap()
}

#[tokio::test]
async fn evidence_registered_sibling_prompt_and_absolute_include_are_frozen_and_gathered() {
    for attached in [false, true] {
        let runtime = runtime();
        let a = prepare_evidence_test_repo(&runtime, "caller")
            .canonicalize()
            .unwrap();
        let b = sibling_evidence_repo(&runtime, "sibling");
        runtime
            .core_ctx
            .projects_consumer
            .store(Arc::new(EvidenceProjects {
                roots: vec![
                    (a.clone(), "workspace".into()),
                    (b.clone(), "workspace".into()),
                ],
            }));
        let source = b.join("contract.md");
        let head = evidence_git(&b, &["rev-parse", "HEAD"]);
        let prompt = if attached {
            "Review attached contract".into()
        } else {
            format!("Review {}:1", source.display())
        };
        let mut params = evidence_test_params(&runtime, &a, &prompt);
        if attached {
            params["evidence"] = json!({ "include": [source] });
        }
        let ack = runtime
            .campaign
            .athena_consult_op(runtime.owned_campaign_ports(), params)
            .await
            .unwrap();
        let consult = runtime
            .store
            .get_consult(ack["consultId"].as_str().unwrap())
            .unwrap()
            .unwrap();
        let includes: Vec<EvidenceIncludeRecord> =
            serde_json::from_str(&consult.evidence_includes_json).unwrap();
        assert_eq!(includes.len(), 1);
        let foreign = includes[0].foreign.as_ref().unwrap();
        assert_eq!(foreign.repository, b.to_string_lossy());
        assert_eq!(foreign.head_sha, head);
        assert_eq!(foreign.freeze, "commit");
        assert_eq!(foreign.original_path, source.to_string_lossy());
        std::fs::write(&source, "changed after fire\n").unwrap();
        let root = runtime
            .campaign
            .evidence_read_root(runtime.campaign_ports(), &consult)
            .await
            .unwrap();
        assert_eq!(
            std::fs::read_to_string(root.join(&includes[0].path)).unwrap(),
            "sibling contract before fire\n"
        );
        assert_eq!(
            std::fs::read_to_string(&source).unwrap(),
            "changed after fire\n"
        );
        let units = runtime
            .store
            .list_consult_evidence(&consult.consult_id, None)
            .unwrap();
        let unit = evidence_record_to_unit(&units[0]).unwrap();
        let EvidencePayload::Include(include) = unit.payload else {
            panic!("missing gathered attachment")
        };
        assert_eq!(include.text, "sibling contract before fire\n");
        let gathered =
            read_snippet_from_root_with_metadata(&root, &includes[0].path, 1, 1, None).unwrap();
        assert_eq!(gathered.text, "sibling contract before fire\n");
        assert!(gather_consult_prompt_for(&consult).contains(&format!("HEAD {head}")));
        let view = runtime
            .campaign
            .consult_runtime_consult_get_query_seam(
                runtime.campaign_ports(),
                json!({"consultId": consult.consult_id}),
            )
            .unwrap();
        let rendered = crate::athena_render::render_view(
            &json!({"operation": "detail", "reply": view, "now_ms": now_ms()}),
        )
        .unwrap();
        assert!(rendered.contains(&head), "{rendered}");
        assert!(rendered.contains(&foreign.repository), "{rendered}");
        std::fs::remove_file(&source).unwrap();
        let mut refire: AthenaConsultParams = serde_json::from_value(evidence_test_params(
            &runtime,
            &a,
            &format!("Review {}", source.display()),
        ))
        .unwrap();
        refire.evidence_reused_from = Some(consult.consult_id.clone());
        if attached {
            refire.evidence = Some(AthenaEvidenceParams {
                include: vec![source.to_string_lossy().into_owned()],
                revision: None,
            });
        }
        let inherited = runtime
            .campaign
            .prepare_athena_evidence(runtime.campaign_ports(), &refire, None)
            .await
            .unwrap();
        assert_eq!(
            inherited.includes[0].bytes,
            b"sibling contract before fire\n"
        );
        assert_eq!(
            inherited.includes[0]
                .record
                .foreign
                .as_ref()
                .unwrap()
                .head_sha,
            head
        );
    }
}

#[tokio::test]
async fn evidence_foreign_worktrees_freeze_their_own_contents_and_provenance() {
    let runtime = runtime();
    let caller = prepare_evidence_test_repo(&runtime, "caller")
        .canonicalize()
        .unwrap();
    let primary = sibling_evidence_repo(&runtime, "sibling");
    register_foreign_evidence_roots(&runtime, &caller, Some(&primary));
    let first = linked_evidence_checkout(&primary, "first");
    let second = linked_evidence_checkout(&primary, "second");
    std::fs::create_dir(first.join("branch-docs")).unwrap();
    std::fs::write(first.join("branch-docs/only.md"), "only on the branch\n").unwrap();
    for (checkout, text) in [
        (&first, "first committed\n"),
        (&second, "second committed\n"),
    ] {
        std::fs::write(checkout.join("contract.md"), text).unwrap();
        evidence_git(checkout, &["add", "."]);
        evidence_git(checkout, &["commit", "-qm", "worktree evidence"]);
    }
    std::fs::write(first.join("contract.md"), "first edited\n").unwrap();
    let caller_pin = evidence_git(&caller, &["rev-parse", "HEAD"]);
    std::fs::write(caller.join("README.md"), "new caller head\n").unwrap();
    evidence_git(&caller, &["add", "README.md"]);
    evidence_git(
        &caller,
        &[
            "-c",
            "user.name=Evidence Test",
            "-c",
            "user.email=test@example.invalid",
            "commit",
            "-qm",
            "move caller head",
        ],
    );

    let mut params = evidence_test_params(&runtime, &caller, "Review the attachments");
    params["evidence"] = json!({"ref": caller_pin, "include": [
        primary.join("contract.md"), first.join("contract.md"), second.join("contract.md"),
        first.join("branch-docs"),
    ]});
    let params = serde_json::from_value(params).unwrap();
    let snapshot = runtime
        .campaign
        .prepare_athena_evidence(runtime.campaign_ports(), &params, None)
        .await
        .unwrap();
    assert_eq!(snapshot.head_sha, caller_pin);
    assert_eq!(snapshot.includes.len(), 4);
    assert_eq!(
        snapshot
            .includes
            .iter()
            .map(|file| &file.record.path)
            .collect::<std::collections::BTreeSet<_>>()
            .len(),
        4
    );
    for (checkout, name, text, freeze) in [
        (
            &primary,
            "contract.md",
            "sibling contract before fire\n",
            "commit",
        ),
        (&first, "contract.md", "first edited\n", "bytes"),
        (&second, "contract.md", "second committed\n", "commit"),
        (
            &first,
            "branch-docs/only.md",
            "only on the branch\n",
            "commit",
        ),
    ] {
        let path = checkout.join(name);
        let (file, source) = snapshot
            .includes
            .iter()
            .find_map(|file| {
                let source = file.record.foreign.as_ref()?;
                (Path::new(&source.original_path) == path).then_some((file, source))
            })
            .unwrap();
        assert_eq!(file.bytes, text.as_bytes());
        assert_eq!(source.repository, checkout.to_str().unwrap());
        assert_eq!(
            source.head_sha,
            evidence_git(checkout, &["rev-parse", "HEAD"])
        );
        assert_eq!(source.freeze, freeze);
    }
}

fn linked_evidence_checkout(primary: &Path, name: &str) -> PathBuf {
    let checkout = primary.parent().unwrap().join(name);
    evidence_git(
        primary,
        &["worktree", "add", "-qb", name, checkout.to_str().unwrap()],
    );
    checkout.canonicalize().unwrap()
}

fn register_foreign_evidence_roots(
    runtime: &ManagerRuntime,
    caller: &Path,
    foreign: Option<&Path>,
) {
    let roots = std::iter::once(caller)
        .chain(foreign)
        .map(|path| (path.to_path_buf(), "workspace".into()))
        .collect();
    runtime
        .core_ctx
        .projects_consumer
        .store(Arc::new(EvidenceProjects { roots }));
}

async fn assert_foreign_evidence_refused(
    runtime: &ManagerRuntime,
    caller: &Path,
    path: &Path,
) -> String {
    let mut params = evidence_test_params(runtime, caller, "Review the attachment");
    params["evidence"] = json!({"include": [path]});
    let params = serde_json::from_value(params).unwrap();
    let error = runtime
        .campaign
        .prepare_athena_evidence(runtime.campaign_ports(), &params, None)
        .await
        .unwrap_err();
    assert_eq!(error.code, "evidence_path_refused");
    assert!(error.message.contains(path.to_str().unwrap()), "{error:?}");
    error.message
}

#[tokio::test]
async fn evidence_foreign_worktree_rejects_a_copied_git_pointer() {
    let runtime = runtime();
    let caller = prepare_evidence_test_repo(&runtime, "caller")
        .canonicalize()
        .unwrap();
    let primary = sibling_evidence_repo(&runtime, "sibling");
    register_foreign_evidence_roots(&runtime, &caller, Some(&primary));
    let legitimate = linked_evidence_checkout(&primary, "legitimate");
    let impostor = primary.parent().unwrap().join("impostor");
    std::fs::create_dir(&impostor).unwrap();
    std::fs::copy(legitimate.join(".git"), impostor.join(".git")).unwrap();
    std::fs::write(impostor.join("contract.md"), "not an approved checkout\n").unwrap();
    assert_eq!(
        evidence_git(&impostor, &["rev-parse", "--git-common-dir"]),
        evidence_git(&legitimate, &["rev-parse", "--git-common-dir"])
    );

    assert_foreign_evidence_refused(&runtime, &caller, &impostor.join("contract.md")).await;
}

#[tokio::test]
async fn evidence_foreign_worktree_requires_its_primary_registration_and_identity() {
    let runtime = runtime();
    let caller = prepare_evidence_test_repo(&runtime, "caller")
        .canonicalize()
        .unwrap();
    let primary = sibling_evidence_repo(&runtime, "sibling");
    let checkout = linked_evidence_checkout(&primary, "linked");
    let source = checkout.join("contract.md");
    register_foreign_evidence_roots(&runtime, &caller, None);
    let reason = assert_foreign_evidence_refused(&runtime, &caller, &source).await;
    assert!(
        reason.contains("not in an Entorhinal-registered project"),
        "{reason}"
    );

    register_foreign_evidence_roots(&runtime, &caller, Some(&primary));
    std::fs::write(
        primary.join(".git/cortexkit-root-incarnation"),
        "b".repeat(64),
    )
    .unwrap();
    let reason = assert_foreign_evidence_refused(&runtime, &caller, &source).await;
    assert!(reason.contains("root_replaced"), "{reason}");
}

#[tokio::test]
async fn evidence_foreign_worktree_accepts_a_live_lock_but_refuses_a_missing_checkout() {
    let runtime = runtime();
    let caller = prepare_evidence_test_repo(&runtime, "caller")
        .canonicalize()
        .unwrap();
    let primary = sibling_evidence_repo(&runtime, "sibling");
    register_foreign_evidence_roots(&runtime, &caller, Some(&primary));
    let checkout = linked_evidence_checkout(&primary, "locked");
    evidence_git(&primary, &["worktree", "lock", checkout.to_str().unwrap()]);
    let source = checkout.join("contract.md");
    let mut params = evidence_test_params(&runtime, &caller, "Review the attachment");
    params["evidence"] = json!({"include": [source]});
    let ack = runtime
        .campaign
        .athena_consult_op(runtime.owned_campaign_ports(), params.clone())
        .await
        .unwrap();
    let mut refire: AthenaConsultParams = serde_json::from_value(params).unwrap();
    refire.evidence_reused_from = Some(ack["consultId"].as_str().unwrap().to_string());
    refire.evidence_include_inherited = vec![source.to_string_lossy().into_owned()];

    std::fs::remove_file(&source).unwrap();
    let kept = runtime
        .campaign
        .prepare_athena_evidence(runtime.campaign_ports(), &refire, None)
        .await
        .unwrap();
    assert_eq!(kept.includes[0].bytes, b"sibling contract before fire\n");

    std::fs::remove_dir_all(&checkout).unwrap();
    let error = runtime
        .campaign
        .prepare_athena_evidence(runtime.campaign_ports(), &refire, None)
        .await
        .unwrap_err();
    assert_eq!(error.code, "evidence_path_refused");
    assert!(
        error.message.contains(checkout.to_str().unwrap()),
        "{error:?}"
    );
}

#[tokio::test]
async fn evidence_foreign_submodule_cannot_use_its_superproject_approval() {
    let runtime = runtime();
    let caller = prepare_evidence_test_repo(&runtime, "caller")
        .canonicalize()
        .unwrap();
    let primary = sibling_evidence_repo(&runtime, "sibling");
    let origin = sibling_evidence_repo(&runtime, "module-origin");
    register_foreign_evidence_roots(&runtime, &caller, Some(&primary));
    evidence_git(
        &primary,
        &[
            "-c",
            "protocol.file.allow=always",
            "submodule",
            "add",
            "--",
            origin.to_str().unwrap(),
            "module",
        ],
    );
    evidence_git(&primary, &["commit", "-qm", "tracked submodule"]);

    assert_foreign_evidence_refused(&runtime, &caller, &primary.join("module/contract.md")).await;
}

#[tokio::test]
async fn evidence_foreign_dirty_repo_freezes_only_named_clean_files_from_head() {
    let runtime = runtime();
    let a = prepare_evidence_test_repo(&runtime, "caller")
        .canonicalize()
        .unwrap();
    let b = sibling_evidence_repo(&runtime, "sibling");
    std::fs::write(b.join("second.md"), "second committed file\n").unwrap();
    std::fs::write(b.join("unrelated.md"), "unrelated committed file\n").unwrap();
    std::fs::write(b.join(".gitignore"), "ignored.md\n.DS_Store\ndraft.md\n").unwrap();
    evidence_git(&b, &["add", "."]);
    evidence_git(&b, &["commit", "-q", "-m", "additional evidence"]);
    std::fs::write(b.join("unrelated.md"), "dirty unrelated file\n").unwrap();
    std::fs::write(b.join("untracked.md"), "untracked unrelated file\n").unwrap();
    std::fs::write(b.join(".DS_Store"), b"ignored\0binary").unwrap();
    std::fs::write(b.join("draft.md"), "private ignored draft\n").unwrap();
    // A foreign checkout must not execute its configured filesystem monitor.
    let marker = b.join("monitor-ran");
    let monitor = b.join("monitor.sh");
    std::fs::write(
        &monitor,
        format!("#!/bin/sh\ntouch '{}'\n", marker.display()),
    )
    .unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&monitor, std::fs::Permissions::from_mode(0o755)).unwrap();
    }
    evidence_git(&b, &["config", "core.fsmonitor", monitor.to_str().unwrap()]);
    runtime
        .core_ctx
        .projects_consumer
        .store(Arc::new(EvidenceProjects {
            roots: vec![
                (a.clone(), "workspace".into()),
                (b.clone(), "workspace".into()),
            ],
        }));
    let mut params = evidence_test_params(&runtime, &a, "Review the attached files");
    params["evidence"] = json!({"include": [b.join("contract.md"), b.join("second.md")]});
    let ack = runtime
        .campaign
        .athena_consult_op(runtime.owned_campaign_ports(), params)
        .await
        .unwrap();
    let consult = runtime
        .store
        .get_consult(ack["consultId"].as_str().unwrap())
        .unwrap()
        .unwrap();
    let records: Vec<EvidenceIncludeRecord> =
        serde_json::from_str(&consult.evidence_includes_json).unwrap();
    assert_eq!(records.len(), 2);
    for record in &records {
        assert_eq!(record.foreign.as_ref().unwrap().freeze, "commit");
    }
    assert!(
        !marker.exists(),
        "foreign Git executed the checkout's fsmonitor"
    );
    std::fs::write(b.join("contract.md"), "changed after submission\n").unwrap();
    let root = runtime
        .campaign
        .evidence_read_root(runtime.campaign_ports(), &consult)
        .await
        .unwrap();
    assert_eq!(
        std::fs::read_to_string(root.join(&records[0].path)).unwrap(),
        "sibling contract before fire\n"
    );
    assert_eq!(
        std::fs::read_to_string(root.join(&records[1].path)).unwrap(),
        "second committed file\n"
    );
    let namespace = root.join(&records[0].path).parent().unwrap().to_path_buf();
    assert_eq!(std::fs::read_dir(namespace).unwrap().count(), 2);
    let view = runtime
        .campaign
        .consult_runtime_consult_get_query_seam(
            runtime.campaign_ports(),
            json!({"consultId": consult.consult_id}),
        )
        .unwrap();
    let rendered = crate::athena_render::render_view(
        &json!({"operation": "detail", "reply": view, "now_ms": now_ms()}),
    )
    .unwrap();
    for excluded in [
        ".DS_Store",
        "draft.md",
        "private ignored draft",
        "untracked.md",
        "unrelated.md",
    ] {
        assert!(!consult.evidence_includes_json.contains(excluded));
        assert!(!rendered.contains(excluded), "{rendered}");
    }
    assert!(rendered.contains("HEAD commit frozen"), "{rendered}");
}

#[test]
fn evidence_foreign_directory_expands_only_head_tracked_files() {
    let runtime = runtime();
    let b = sibling_evidence_repo(&runtime, "sibling");
    std::fs::write(b.join("contract.md"), "modified tracked bytes\n").unwrap();
    std::fs::write(b.join("ignored.md"), b"ignored\0binary").unwrap();
    std::fs::write(b.join("untracked.md"), "not directory evidence\n").unwrap();
    let head = evidence_git(&b, &["rev-parse", "HEAD"]);
    let frozen = freeze_foreign_evidence(&b, &b, &head, &[]).unwrap();
    assert_eq!(frozen.len(), 2);
    let contract = frozen
        .iter()
        .find(|include| include.record.path.ends_with("/contract.md"))
        .unwrap();
    assert_eq!(contract.bytes, b"modified tracked bytes\n");
    assert_eq!(contract.record.foreign.as_ref().unwrap().freeze, "bytes");
    let ignore = frozen
        .iter()
        .find(|include| include.record.path.ends_with("/.gitignore"))
        .unwrap();
    assert_eq!(ignore.record.foreign.as_ref().unwrap().freeze, "commit");
}

#[tokio::test]
async fn evidence_foreign_untracked_directory_refuses_nested_repository() {
    let runtime = runtime();
    let caller = prepare_evidence_test_repo(&runtime, "caller")
        .canonicalize()
        .unwrap();
    let sibling = sibling_evidence_repo(&runtime, "sibling");
    let directory = sibling.join("drafts");
    let nested = sibling_evidence_repo(&runtime, "sibling/drafts/nested");
    runtime
        .core_ctx
        .projects_consumer
        .store(Arc::new(EvidenceProjects {
            roots: vec![
                (caller.clone(), "workspace".into()),
                (sibling, "workspace".into()),
            ],
        }));
    let mut params = evidence_test_params(&runtime, &caller, "Review the attachment");
    params["evidence"] = json!({"include": [directory]});

    let error = runtime
        .campaign
        .athena_consult_op(runtime.owned_campaign_ports(), params)
        .await
        .unwrap_err();
    assert_eq!(error.code, "evidence_path_refused");
    assert!(
        error.message.contains(nested.to_str().unwrap()),
        "{error:?}"
    );
}

#[tokio::test]
async fn evidence_foreign_named_binary_refuses_by_name() {
    let runtime = runtime();
    let a = prepare_evidence_test_repo(&runtime, "caller")
        .canonicalize()
        .unwrap();
    let b = sibling_evidence_repo(&runtime, "sibling");
    runtime
        .core_ctx
        .projects_consumer
        .store(Arc::new(EvidenceProjects {
            roots: vec![
                (a.clone(), "workspace".into()),
                (b.clone(), "workspace".into()),
            ],
        }));
    let source = b.join("ignored.md");
    std::fs::write(&source, b"named\0binary").unwrap();
    let mut params = evidence_test_params(&runtime, &a, "Review the attached file");
    params["evidence"] = json!({"include": [source]});
    let error = runtime
        .campaign
        .athena_consult_op(runtime.owned_campaign_ports(), params)
        .await
        .unwrap_err();
    assert_eq!(error.code, "evidence_path_refused");
    assert!(
        error.message.contains(source.to_str().unwrap()),
        "{}",
        error.message
    );
    assert!(error.message.contains("is binary"), "{}", error.message);
}

#[tokio::test]
async fn evidence_foreign_dirty_and_ignored_files_freeze_bytes() {
    let runtime = runtime();
    let a = prepare_evidence_test_repo(&runtime, "caller")
        .canonicalize()
        .unwrap();
    let b = sibling_evidence_repo(&runtime, "sibling");
    runtime
        .core_ctx
        .projects_consumer
        .store(Arc::new(EvidenceProjects {
            roots: vec![
                (a.clone(), "workspace".into()),
                (b.clone(), "workspace".into()),
            ],
        }));
    for (name, dirty) in [("ignored.md", false), ("contract.md", true)] {
        let source = b.join(name);
        std::fs::write(&source, "frozen working bytes\n").unwrap();
        assert_eq!(git_dirty_for_directory(&b).unwrap(), dirty);
        let ack = runtime
            .campaign
            .athena_consult_op(
                runtime.owned_campaign_ports(),
                evidence_test_params(&runtime, &a, &format!("Review {}", source.display())),
            )
            .await
            .unwrap();
        let consult = runtime
            .store
            .get_consult(ack["consultId"].as_str().unwrap())
            .unwrap()
            .unwrap();
        let records: Vec<EvidenceIncludeRecord> =
            serde_json::from_str(&consult.evidence_includes_json).unwrap();
        assert_eq!(records[0].foreign.as_ref().unwrap().freeze, "bytes");
        let view = runtime
            .campaign
            .consult_runtime_consult_get_query_seam(
                runtime.campaign_ports(),
                json!({"consultId": consult.consult_id}),
            )
            .unwrap();
        let rendered = crate::athena_render::render_view(
            &json!({"operation": "detail", "reply": view, "now_ms": now_ms()}),
        )
        .unwrap();
        assert!(rendered.contains("working-tree bytes frozen"), "{rendered}");
        std::fs::write(&source, "later bytes\n").unwrap();
        let root = runtime
            .campaign
            .evidence_read_root(runtime.campaign_ports(), &consult)
            .await
            .unwrap();
        assert_eq!(
            std::fs::read_to_string(root.join(&records[0].path)).unwrap(),
            "frozen working bytes\n"
        );
    }
}

#[tokio::test]
async fn evidence_foreign_unregistered_and_other_workspace_only_explicit_includes_refuse() {
    for attached in [false, true] {
        let runtime = runtime();
        let a = prepare_evidence_test_repo(&runtime, "caller")
            .canonicalize()
            .unwrap();
        let unregistered = sibling_evidence_repo(&runtime, "unregistered").join("contract.md");
        let other = sibling_evidence_repo(&runtime, "other-workspace");
        runtime
            .core_ctx
            .projects_consumer
            .store(Arc::new(EvidenceProjects {
                roots: vec![
                    (a.clone(), "workspace".into()),
                    (other.clone(), "elsewhere".into()),
                ],
            }));
        let other = other.join("contract.md");
        let prompt = if attached {
            "Review attachments".into()
        } else {
            format!("Review {} and {}", unregistered.display(), other.display())
        };
        let mut params = evidence_test_params(&runtime, &a, &prompt);
        if attached {
            params["evidence"] = json!({"include": [unregistered, other]});
        }
        if !attached {
            let ack = runtime
                .campaign
                .athena_consult_op(runtime.owned_campaign_ports(), params)
                .await
                .unwrap();
            let consult = runtime
                .store
                .get_consult(ack["consultId"].as_str().unwrap())
                .unwrap()
                .unwrap();
            assert_eq!(consult.evidence_includes_json, "[]");
            assert!(mention_resolution_notes(&consult).contains("not attached"));
            continue;
        }
        let error = runtime
            .campaign
            .athena_consult_op(runtime.owned_campaign_ports(), params)
            .await
            .unwrap_err();
        assert_eq!(error.code, "evidence_path_refused");
        assert!(
            error.message.contains(unregistered.to_str().unwrap()),
            "{}",
            error.message
        );
        assert!(
            error
                .message
                .contains("not in an Entorhinal-registered project"),
            "{}",
            error.message
        );
        assert!(
            error.message.contains(other.to_str().unwrap()),
            "{}",
            error.message
        );
        assert!(
            error.message.contains("another workspace"),
            "{}",
            error.message
        );
        let connection = rusqlite::Connection::open(&runtime.core_ctx.sqlite_path).unwrap();
        let count: i64 = connection
            .query_row("SELECT count(*) FROM consult", [], |row| row.get(0))
            .unwrap();
        assert_eq!(count, 0, "refused evidence must not launch a panel");
    }
}

#[tokio::test]
async fn evidence_foreign_root_mention_does_not_expand_attachments() {
    let runtime = runtime();
    let a = prepare_evidence_test_repo(&runtime, "caller")
        .canonicalize()
        .unwrap();
    let b = sibling_evidence_repo(&runtime, "sibling");
    std::fs::write(b.join("second.md"), "second committed file\n").unwrap();
    std::fs::write(b.join("tracked.bin"), b"tracked\0binary").unwrap();
    evidence_git(&b, &["add", "."]);
    evidence_git(&b, &["commit", "-q", "-m", "tracked evidence"]);
    runtime
        .core_ctx
        .projects_consumer
        .store(Arc::new(EvidenceProjects {
            roots: vec![
                (a.clone(), "workspace".into()),
                (b.clone(), "workspace".into()),
            ],
        }));
    let mut params = evidence_test_params(
        &runtime,
        &a,
        &format!("Review {} and ./contract.md", b.display()),
    );
    params["evidence"] = json!({"include": [b.join("contract.md"), b.join("second.md")]});
    let ack = runtime
        .campaign
        .athena_consult_op(runtime.owned_campaign_ports(), params)
        .await
        .unwrap();
    let consult = ready_evidence_consult(&runtime, ack["consultId"].as_str().unwrap()).await;
    let records: Vec<EvidenceIncludeRecord> =
        serde_json::from_str(&consult.evidence_includes_json).unwrap();
    assert_eq!(records.len(), 2);
    assert!(records
        .iter()
        .all(|record| record.foreign.as_ref().unwrap().freeze == "commit"));
    assert!(!consult.evidence_includes_json.contains("tracked.bin"));
    let notes = mention_resolution_notes(&consult);
    assert!(notes.contains("mentioned, not attached"), "{notes}");
    assert!(notes.contains("contract.md: attached foreign"), "{notes}");
    assert!(!notes.contains("tracked.bin"));
    let view = runtime
        .campaign
        .consult_runtime_consult_get_query_seam(
            runtime.campaign_ports(),
            json!({"consultId": consult.consult_id}),
        )
        .unwrap();
    let rendered = crate::athena_render::render_view(
        &json!({"operation": "detail", "reply": view, "now_ms": now_ms()}),
    )
    .unwrap();
    assert!(rendered.contains("attached from"), "{rendered}");
    assert!(
        !rendered.contains("contract.md: mentioned, not in the repository"),
        "{rendered}"
    );
    assert!(rendered.contains("notify: on completion"), "{rendered}");
    assert!(gather_consult_prompt_for(&consult).contains("contract.md: attached foreign"));
    let root = runtime
        .campaign
        .evidence_read_root(runtime.campaign_ports(), &consult)
        .await
        .unwrap();
    assert!(render_consult_evidence_package(&consult, &[], &root)
        .contains("contract.md: attached foreign"));
    assert!(render_consult_member_view(&consult, &[], 0, &root)
        .package
        .contains("contract.md: attached foreign"));
    let mut legacy = consult.clone();
    let mut envelope: Value = serde_json::from_str(&legacy.prompt_json).unwrap();
    for named in envelope["namedPaths"].as_array_mut().unwrap() {
        if named["path"] == "contract.md" {
            named["mode"] = json!("not_in_repository");
            named["notes"] = json!([]);
        }
    }
    legacy.prompt_json = envelope.to_string();
    assert!(named_path_placements(&legacy, &[])
        .iter()
        .any(|named| named["path"] == "contract.md" && named["mode"] == "attached foreign"));
    assert!(gather_consult_prompt_for(&legacy).contains("contract.md: attached foreign"));
    assert!(render_consult_member_view(&legacy, &[], 0, &root)
        .package
        .contains("contract.md: attached foreign"));
}

#[tokio::test]
async fn evidence_foreign_relative_mention_lists_ambiguous_candidates() {
    let runtime = runtime();
    let a = prepare_evidence_test_repo(&runtime, "caller")
        .canonicalize()
        .unwrap();
    let b = sibling_evidence_repo(&runtime, "first-sibling");
    let c = sibling_evidence_repo(&runtime, "second-sibling");
    runtime
        .core_ctx
        .projects_consumer
        .store(Arc::new(EvidenceProjects {
            roots: vec![
                (a.clone(), "workspace".into()),
                (b.clone(), "workspace".into()),
                (c.clone(), "workspace".into()),
            ],
        }));
    let mut params = evidence_test_params(&runtime, &a, "Review ./contract.md");
    params["evidence"] = json!({"include": [b.join("contract.md"), c.join("contract.md")]});
    let params: AthenaConsultParams = serde_json::from_value(params).unwrap();
    let snapshot = runtime
        .campaign
        .prepare_athena_evidence(runtime.campaign_ports(), &params, None)
        .await
        .unwrap();
    let named = snapshot
        .named_paths
        .iter()
        .find(|candidate| candidate.named.path == "contract.md")
        .unwrap();
    assert_eq!(
        named.named.mode,
        crate::consult::named_paths::NamedPathMode::NotInRepository
    );
    assert_eq!(
        named
            .named
            .notes
            .iter()
            .filter(|note| note.starts_with("candidate:"))
            .count(),
        2
    );
}

#[tokio::test]
async fn evidence_foreign_missing_and_binary_mentions_are_optional() {
    let runtime = runtime();
    let a = prepare_evidence_test_repo(&runtime, "caller")
        .canonicalize()
        .unwrap();
    let b = sibling_evidence_repo(&runtime, "sibling");
    std::fs::write(b.join("binary.bin"), b"binary\0bytes").unwrap();
    runtime
        .core_ctx
        .projects_consumer
        .store(Arc::new(EvidenceProjects {
            roots: vec![
                (a.clone(), "workspace".into()),
                (b.clone(), "workspace".into()),
            ],
        }));
    let params: AthenaConsultParams = serde_json::from_value(evidence_test_params(
        &runtime,
        &a,
        &format!(
            "Review {} {} {}",
            b.join("missing.md").display(),
            b.join("binary.bin").display(),
            b.join("contract.md").display()
        ),
    ))
    .unwrap();
    let snapshot = runtime
        .campaign
        .prepare_athena_evidence(runtime.campaign_ports(), &params, None)
        .await
        .unwrap();
    assert_eq!(snapshot.includes.len(), 1);
    assert!(snapshot.includes[0].record.prompt_named);
    assert_eq!(
        snapshot
            .named_paths
            .iter()
            .filter(|candidate| candidate.named.mode
                == crate::consult::named_paths::NamedPathMode::NotAttached)
            .count(),
        2
    );
    assert!(snapshot.named_paths.iter().any(|candidate| candidate
        .named
        .notes
        .iter()
        .any(|note| note.contains("prompt-mentioned"))));
}

// Covers directory scans with Unix relative, dangling, and outward symlinks.
#[cfg(unix)]
#[tokio::test]
async fn evidence_directory_symlink_skips_are_recorded_for_local_and_foreign() {
    let runtime = runtime();
    let a = prepare_evidence_test_repo(&runtime, "symlink-caller")
        .canonicalize()
        .unwrap();
    let b = sibling_evidence_repo(&runtime, "symlink-sibling");
    let outside = runtime
        .core_ctx
        .project_root
        .join("outside-symlink-target.md");
    std::fs::write(&outside, "outside content must not be attached\n").unwrap();
    for repo in [&a, &b] {
        std::fs::create_dir_all(repo.join("docs")).unwrap();
        std::fs::write(repo.join("docs/clean.md"), "clean\n").unwrap();
        std::fs::write(repo.join("target.md"), "explicit target\n").unwrap();
        std::os::unix::fs::symlink("../target.md", repo.join("docs/link.md")).unwrap();
        std::os::unix::fs::symlink("missing.md", repo.join("docs/dangling.md")).unwrap();
        std::os::unix::fs::symlink(".", repo.join("docs/link-dir")).unwrap();
        std::os::unix::fs::symlink(&outside, repo.join("docs/outside.md")).unwrap();
        evidence_git(repo, &["add", "."]);
        evidence_git(repo, &["commit", "-q", "-m", "tracked directory symlinks"]);
    }
    runtime
        .core_ctx
        .projects_consumer
        .store(Arc::new(EvidenceProjects {
            roots: vec![
                (a.clone(), "workspace".into()),
                (b.clone(), "workspace".into()),
            ],
        }));
    let mut params = evidence_test_params(&runtime, &a, "Review attached directories");
    params["evidence"] = json!({"include": [a.join("docs"), b.join("docs")]});
    let ack = runtime
        .campaign
        .athena_consult_op(runtime.owned_campaign_ports(), params)
        .await
        .unwrap();
    let consult = runtime
        .store
        .get_consult(ack["consultId"].as_str().unwrap())
        .unwrap()
        .unwrap();
    let records: Vec<EvidenceIncludeRecord> =
        serde_json::from_str(&consult.evidence_includes_json).unwrap();
    assert_eq!(records.len(), 2);
    assert!(records
        .iter()
        .all(|record| record.path.ends_with("docs/clean.md")));
    let skips = consult_named_paths(&consult).unwrap();
    assert_eq!(skips.len(), 8);
    assert!(skips.iter().all(|skip| skip.mode
        == crate::consult::named_paths::NamedPathMode::SkippedSymlink
        && skip.notes == ["skipped (symlink)"]));
    let root = runtime
        .campaign
        .evidence_read_root(runtime.campaign_ports(), &consult)
        .await
        .unwrap();
    let units = runtime
        .store
        .list_consult_evidence(&consult.consult_id, None)
        .unwrap()
        .iter()
        .map(|unit| evidence_record_to_unit(unit).unwrap())
        .collect::<Vec<_>>();
    let package = render_consult_evidence_package(&consult, &units, &root);
    assert_eq!(
        package.matches("skipped (symlink) (").count(),
        8,
        "{package}"
    );
    assert!(
        !package.contains("outside content must not be attached"),
        "{package}"
    );
    assert!(!package.contains("explicit target"), "{package}");
    let view = runtime
        .campaign
        .consult_runtime_consult_get_query_seam(
            runtime.campaign_ports(),
            json!({"consultId": consult.consult_id}),
        )
        .unwrap();
    let rendered = crate::athena_render::render_view(
        &json!({"operation": "detail", "reply": view, "now_ms": now_ms()}),
    )
    .unwrap();
    for path in [
        "docs/link.md",
        "docs/dangling.md",
        "docs/link-dir",
        "docs/outside.md",
    ] {
        assert!(
            rendered.contains(&format!("{path}: skipped (symlink)")),
            "{rendered}"
        );
    }
}

// Spec intake keeps a record for an image it skipped. That record froze no bytes,
// so the report must not list it as included, its mention must say it was
// skipped, and the dirty-repository check must not count it as covered.
#[tokio::test]
async fn spec_intake_skipped_image_reads_as_a_skipped_mention_not_included_evidence() {
    let runtime = runtime();
    let root = runtime.core_ctx.project_root.clone();
    evidence_git(&root, &["init", "-q", "-b", "main"]);
    std::fs::create_dir(root.join("context")).unwrap();
    let mut png = b"\x89PNG\r\n\x1a\n".to_vec();
    png.resize(9 * 1024 * 1024, 0);
    std::fs::write(root.join("context/big.png"), &png).unwrap();
    // The runtime's database and the draft are not repository evidence.
    std::fs::write(root.join(".gitignore"), "/*\n!/context/\n!/.gitignore\n").unwrap();
    evidence_git(&root, &["add", "context", ".gitignore"]);
    evidence_git(&root, &["commit", "-q", "-m", "image fixture"]);
    let draft_path = root.join("draft.md");
    let draft = valid_spec_draft()
        .replacen(
            "---\ntitle:",
            "---\nevidence: { include: [context/big.png] }\ntitle:",
            1,
        )
        .replacen(
            "Preserve the public contract.",
            "Preserve the public contract. Match the mockup `context/big.png`.",
            1,
        );
    std::fs::write(&draft_path, draft).unwrap();
    let params = spec_consult_params(&runtime, &draft_path);

    let ack = runtime
        .campaign
        .athena_consult_op(runtime.owned_campaign_ports(), params)
        .await
        .unwrap();
    let consult = runtime
        .store
        .get_consult(ack["consultId"].as_str().unwrap())
        .unwrap()
        .unwrap();
    let records: Vec<EvidenceIncludeRecord> =
        serde_json::from_str(&consult.evidence_includes_json).unwrap();
    assert!(
        records.iter().any(|record| record.path == "context/big.png"
            && record.skip_reason.as_deref() == Some("skipped (too large)")),
        "spec intake keeps the skipped record: {records:?}"
    );

    let report = std::fs::read_to_string(
        write_consult_output(&consult, &json!({}), ConsultPhase::Synthesize, "test").unwrap(),
    )
    .unwrap();
    assert!(!report.contains("included: context/big.png"), "{report}");
    assert!(report.contains("(+0 included files)"), "{report}");

    let mentions = consult_named_paths(&consult).unwrap();
    let image = mentions
        .iter()
        .filter(|named| named.path == "context/big.png")
        .collect::<Vec<_>>();
    assert_eq!(image.len(), 1, "{mentions:?}");
    assert_eq!(
        image[0].mode,
        crate::consult::named_paths::NamedPathMode::SkippedBinary
    );
    assert_eq!(image[0].notes, ["skipped (too large)"]);

    let covered =
        prefrontal_campaign::consult::runtime::consult_dirty_check_covered_paths(&consult).unwrap();
    assert!(
        !covered.iter().any(|path| path == "context/big.png"),
        "{covered:?}"
    );
    std::fs::write(root.join("context/big.png"), b"\x89PNG\r\n\x1a\nchanged").unwrap();
    let dirty = prefrontal_campaign::consult::runtime::consult_uncovered_dirty_paths(
        &consult.repository_root(),
        &covered,
        false,
    )
    .unwrap();
    assert!(
        dirty.iter().any(|path| path == "context/big.png"),
        "{dirty:?}"
    );
}

// An explicitly named Unix file symlink resolves to its in-repository target.
#[cfg(unix)]
#[tokio::test]
async fn evidence_explicit_symlink_files_still_attach_canonical_targets() {
    let runtime = runtime();
    let a = prepare_evidence_test_repo(&runtime, "explicit-symlink-caller")
        .canonicalize()
        .unwrap();
    let b = sibling_evidence_repo(&runtime, "explicit-symlink-sibling");
    for repo in [&a, &b] {
        std::fs::write(repo.join("target.md"), "explicit target\n").unwrap();
        std::os::unix::fs::symlink("target.md", repo.join("link.md")).unwrap();
        evidence_git(repo, &["add", "."]);
        evidence_git(repo, &["commit", "-q", "-m", "explicit symlink target"]);
    }
    runtime
        .core_ctx
        .projects_consumer
        .store(Arc::new(EvidenceProjects {
            roots: vec![
                (a.clone(), "workspace".into()),
                (b.clone(), "workspace".into()),
            ],
        }));
    let mut params = evidence_test_params(&runtime, &a, "Review explicit symlink files");
    params["evidence"] = json!({"include": ["link.md", b.join("link.md").to_string_lossy()]});
    let ack = runtime
        .campaign
        .athena_consult_op(runtime.owned_campaign_ports(), params)
        .await
        .unwrap();
    let consult = ready_evidence_consult(&runtime, ack["consultId"].as_str().unwrap()).await;
    let records: Vec<EvidenceIncludeRecord> =
        serde_json::from_str(&consult.evidence_includes_json).unwrap();
    assert_eq!(records.len(), 2);
    let root = runtime
        .campaign
        .evidence_read_root(runtime.campaign_ports(), &consult)
        .await
        .unwrap();
    for record in &records {
        assert!(record.path.ends_with("target.md"));
        assert_eq!(
            std::fs::read_to_string(root.join(&record.path)).unwrap(),
            "explicit target\n"
        );
    }
    assert!(!mention_resolution_notes(&consult).contains("skipped (symlink)"));
}

#[tokio::test]
async fn evidence_directory_binary_skips_are_recorded_for_local_and_foreign() {
    let runtime = runtime();
    let a = prepare_evidence_test_repo(&runtime, "caller")
        .canonicalize()
        .unwrap();
    let b = sibling_evidence_repo(&runtime, "sibling");
    for repo in [&a, &b] {
        std::fs::create_dir_all(repo.join("docs")).unwrap();
        std::fs::write(repo.join("docs/clean.md"), "clean\n").unwrap();
        std::fs::write(repo.join("docs/binary.bin"), b"binary\0bytes").unwrap();
        std::fs::write(repo.join(".gitignore"), "docs/ignored.md\n").unwrap();
        evidence_git(repo, &["add", "."]);
        evidence_git(repo, &["commit", "-q", "-m", "directory evidence"]);
        std::fs::write(repo.join("docs/ignored.md"), "ignored\n").unwrap();
        std::fs::write(repo.join("docs/untracked.md"), "untracked\n").unwrap();
    }
    runtime
        .core_ctx
        .projects_consumer
        .store(Arc::new(EvidenceProjects {
            roots: vec![
                (a.clone(), "workspace".into()),
                (b.clone(), "workspace".into()),
            ],
        }));
    let mut params = evidence_test_params(&runtime, &a, "Review attached directories");
    params["evidence"] = json!({"include": [a.join("docs"), b.join("docs")]});
    let ack = runtime
        .campaign
        .athena_consult_op(runtime.owned_campaign_ports(), params)
        .await
        .unwrap();
    let consult = runtime
        .store
        .get_consult(ack["consultId"].as_str().unwrap())
        .unwrap()
        .unwrap();
    let records: Vec<EvidenceIncludeRecord> =
        serde_json::from_str(&consult.evidence_includes_json).unwrap();
    assert_eq!(records.len(), 2);
    assert!(records
        .iter()
        .all(|record| record.path.ends_with("clean.md")));
    let notes = mention_resolution_notes(&consult);
    assert_eq!(notes.matches("skipped (binary) (").count(), 2);
    let view = runtime
        .campaign
        .consult_runtime_consult_get_query_seam(
            runtime.campaign_ports(),
            json!({"consultId": consult.consult_id}),
        )
        .unwrap();
    let rendered = crate::athena_render::render_view(
        &json!({"operation": "detail", "reply": view, "now_ms": now_ms()}),
    )
    .unwrap();
    assert!(rendered.contains("skipped (binary)"), "{rendered}");
}

#[tokio::test]
async fn evidence_range_original_line_numbers_and_panel_notice() {
    let runtime = drivable_evidence_runtime();
    let repo = prepare_evidence_test_repo(&runtime, "range-evidence")
        .canonicalize()
        .unwrap();
    let content = (1..=12)
        .map(|n| format!("source line {n}\n"))
        .collect::<String>();
    std::fs::write(repo.join("ranges.rs"), &content).unwrap();
    evidence_git(&repo, &["add", "ranges.rs"]);
    evidence_git(&repo, &["commit", "-q", "-m", "range source"]);
    let blob = evidence_git(&repo, &["rev-parse", "HEAD:ranges.rs"]);
    let mut params = evidence_test_params(&runtime, &repo, "Review attached excerpts");
    params["evidence"] = json!({"include": ["ranges.rs:2-3", "ranges.rs:8-9"]});
    let ack = runtime
        .campaign
        .athena_consult_op(runtime.owned_campaign_ports(), params)
        .await
        .unwrap();
    let consult = runtime
        .store
        .get_consult(ack["consultId"].as_str().unwrap())
        .unwrap()
        .unwrap();
    let records: Vec<EvidenceIncludeRecord> =
        serde_json::from_str(&consult.evidence_includes_json).unwrap();
    assert_eq!(records.len(), 1);
    let selection = records[0].selection.as_ref().unwrap();
    assert_eq!(selection.ranges, vec![(2, 3), (8, 9)]);
    assert_eq!(selection.total_lines, 12);
    assert_eq!(selection.blob_id.as_deref(), Some(blob.as_str()));
    let root = runtime
        .campaign
        .evidence_read_root(runtime.campaign_ports(), &consult)
        .await
        .unwrap();
    let expected = "2: source line 2\n3: source line 3\n... lines 4-7 omitted ...\n8: source line 8\n9: source line 9\n";
    assert_eq!(
        std::fs::read_to_string(root.join("ranges.rs")).unwrap(),
        expected
    );
    let excerpt_sha256 = format!("{:x}", Sha256::digest(expected.as_bytes()));
    let file_sha256 = format!("{:x}", Sha256::digest(content.as_bytes()));
    assert_eq!(records[0].sha256, excerpt_sha256);
    assert_eq!(records[0].bytes, expected.len() as u64);
    assert_eq!(
        records[0].file_sha256.as_deref(),
        Some(file_sha256.as_str())
    );
    assert_eq!(records[0].file_bytes, Some(content.len() as u64));
    let units = runtime
        .store
        .list_consult_evidence(&consult.consult_id, None)
        .unwrap()
        .iter()
        .map(|unit| evidence_record_to_unit(unit).unwrap())
        .collect::<Vec<_>>();
    let package = render_consult_evidence_package(&consult, &units, &root);
    assert!(
        package.contains("placed: excerpt (lines 2-3, 8-9 of 12)"),
        "{package}"
    );
    assert!(
        package.contains(&format!(
            "file sha256 `{file_sha256}` | file bytes: {}",
            content.len()
        )),
        "{package}"
    );
    assert!(
        package.contains(&format!(
            "excerpt sha256 `{excerpt_sha256}` | excerpt bytes: {}",
            expected.len()
        )),
        "{package}"
    );
    assert_eq!(
        package
            .matches("For excerpts, file sha256 and bytes identify the full frozen file")
            .count(),
        1,
        "{package}"
    );
    assert!(gather_consult_prompt_for(&consult).contains("excerpt sha256"));
    let manifest = render_evidence_manifest(&consult, &records);
    assert!(manifest.contains("file bytes | file sha256"), "{manifest}");
    assert!(
        manifest.contains(&format!("excerpt bytes: {}", expected.len())),
        "{manifest}"
    );
    assert!(
        manifest.contains(&format!("excerpt sha256: {excerpt_sha256}")),
        "{manifest}"
    );
    assert!(
        manifest.contains(&format!("| {} | {} |", content.len(), file_sha256)),
        "{manifest}"
    );
    assert_eq!(
        manifest
            .matches("For excerpts, file bytes and sha256 identify the full frozen file")
            .count(),
        1,
        "{manifest}"
    );

    let report_path =
        write_consult_output(&consult, &json!({}), ConsultPhase::Synthesize, "test").unwrap();
    let report = std::fs::read_to_string(report_path).unwrap();
    assert!(
        report.contains(&format!(
            "file sha256 {file_sha256} file bytes: {}",
            content.len()
        )),
        "{report}"
    );
    assert!(
        report.contains("placed: excerpt (lines 2-3, 8-9)"),
        "{report}"
    );
    assert!(
        report.contains(&format!(
            "excerpt sha256 {excerpt_sha256} excerpt bytes: {}",
            expected.len()
        )),
        "{report}"
    );

    let snapshot = runtime
        .store
        .get_consult_snapshot(&consult.consult_id)
        .unwrap()
        .unwrap();
    let full_read = include_request(ResolvedRequestKind::Read {
        path: "ranges.rs".into(),
        start_line: 1,
        end_line: 12,
    });
    // Tracked follow-ups need the evidence-head source, not the attached excerpt overlay.
    std::fs::write(
        repo.join("ranges.rs"),
        "changed after evidence was frozen\n",
    )
    .unwrap();
    let client = TrackedFollowUpAft::default();
    let later_drafts = runtime
        .campaign
        .execute_deterministic_request_with_client(
            runtime.campaign_ports(),
            &snapshot,
            &full_read,
            &root,
            &client,
        )
        .await
        .unwrap();
    assert_eq!(
        later_drafts.len(),
        1,
        "tracked reads must not add another include"
    );
    assert_eq!(later_drafts[0].kind, "snippet");
    let later_snippet =
        serde_json::from_str::<prefrontal_core::evidence::types::EvidenceUnitDraft>(
            &later_drafts[0].unit_json,
        )
        .unwrap();
    let EvidencePayload::Snippet(snippet) = &later_snippet.payload else {
        panic!("expected snippet");
    };
    assert_eq!(snippet.path, "ranges.rs");
    assert_eq!(snippet.source_sha256.as_deref(), Some(file_sha256.as_str()));
    assert_eq!(snippet.text.as_bytes(), content.as_bytes());
    assert_eq!(
        (
            snippet.start_line,
            snippet.end_line,
            snippet.file_total_lines
        ),
        (1, 12, 12)
    );
    assert_eq!(snippet.complete, Some(true));
    assert!(!snippet.truncated);
    assert!(snippet.omitted_line_ranges.is_empty());
    assert_eq!(
        later_snippet.gathered_at_git_head,
        consult.evidence_head_sha.as_deref().unwrap()
    );
    let calls = client.calls.lock().unwrap();
    assert_eq!(calls.len(), 1);
    let (later_root, tool) = &calls[0];
    assert_eq!(tool, "read");
    assert_ne!(later_root, &root);
    assert_ne!(later_root, &repo);
    assert_eq!(
        std::fs::read(later_root.join("ranges.rs")).unwrap(),
        content.as_bytes()
    );
    assert_eq!(
        evidence_git(later_root, &["rev-parse", "HEAD"]),
        consult.evidence_head_sha.as_deref().unwrap()
    );
    assert_eq!(
        later_snippet.source.args["filePath"],
        later_root.join("ranges.rs").to_str().unwrap()
    );
    let mut later_units = units.clone();
    later_units.push(EvidenceUnit::from_draft("ev-1000", later_snippet));
    let later_package = render_consult_evidence_package(&consult, &later_units, &root);
    assert!(
        later_package.contains(&format!(
            "#### ev-1000 lines 1-12 | file sha256 `{file_sha256}`"
        )),
        "{later_package}"
    );
    assert!(
        later_package.contains(&format!(
            "file sha256 `{file_sha256}` | file bytes: {}",
            content.len()
        )),
        "{later_package}"
    );
    assert!(
        later_package.contains("placed: excerpt (lines 2-3, 8-9 of 12)"),
        "{later_package}"
    );
    assert_eq!(
        std::fs::read_to_string(root.join("ranges.rs")).unwrap(),
        expected
    );
    let view = runtime
        .campaign
        .consult_runtime_consult_get_query_seam(
            runtime.campaign_ports(),
            json!({"consultId": consult.consult_id}),
        )
        .unwrap();
    let rendered = crate::athena_render::render_view(
        &json!({"operation": "detail", "reply": view, "now_ms": now_ms()}),
    )
    .unwrap();
    assert!(
        rendered.contains(&format!(
            "ranges.rs (excerpt: lines 2-3, 8-9 of 12 lines, blob {blob})"
        )),
        "{rendered}"
    );
    std::fs::remove_file(repo.join("ranges.rs")).unwrap();
    let mut refire: AthenaConsultParams = serde_json::from_value(evidence_test_params(
        &runtime,
        &repo,
        "Review frozen excerpts",
    ))
    .unwrap();
    refire.evidence_reused_from = Some(consult.consult_id.clone());
    refire.evidence = Some(AthenaEvidenceParams {
        include: vec!["ranges.rs:2-3".into(), "ranges.rs:8-9".into()],
        revision: None,
    });
    refire.evidence_include_replaced = true;
    let inherited = runtime
        .campaign
        .prepare_athena_evidence(runtime.campaign_ports(), &refire, None)
        .await
        .unwrap();
    assert_eq!(inherited.includes[0].bytes, expected.as_bytes());
    assert_eq!(inherited.includes[0].record.selection, records[0].selection);
}

#[derive(Default)]
struct TrackedFollowUpAft {
    calls: std::sync::Mutex<Vec<(PathBuf, String)>>,
}

impl crate::consult::follow_up::AftFollowUpClient for TrackedFollowUpAft {
    fn call<'a>(
        &'a self,
        root: &'a Path,
        _: &'a str,
        tool: &'a str,
        arguments: Value,
    ) -> std::pin::Pin<
        Box<dyn std::future::Future<Output = Result<Value, AftDirectError>> + Send + 'a>,
    > {
        Box::pin(async move {
            self.calls
                .lock()
                .unwrap()
                .push((root.to_path_buf(), tool.into()));
            let path = Path::new(
                arguments["filePath"]
                    .as_str()
                    .or_else(|| arguments["target"].as_str())
                    .unwrap(),
            );
            assert!(root.is_absolute());
            assert!(path.starts_with(root));
            let text = std::fs::read_to_string(path).unwrap();
            // Derive locations from the file AFT sees, so an excerpt overlay shifts the result.
            let symbols = text
                .lines()
                .enumerate()
                .filter_map(|(index, line)| {
                    line.contains("fn helper").then(|| {
                        json!({
                            "path": path, "name": "helper", "kind": "function",
                            "range": {"startLine": index + 1, "endLine": index + 3},
                        })
                    })
                })
                .collect::<Vec<_>>();
            Ok(json!({"structuredContent": {"symbols": symbols}}))
        })
    }
}

#[tokio::test]
async fn evidence_range_tracked_symbol_follow_up_uses_full_source_locations() {
    let runtime = drivable_evidence_runtime();
    let repo = prepare_evidence_test_repo(&runtime, "range-symbol-evidence")
        .canonicalize()
        .unwrap();
    let content = format!(
        "{}pub fn helper() {{\n    let value = 1;\n}}\n",
        (1..=9)
            .map(|line| format!("// source line {line}\n"))
            .collect::<String>()
    );
    std::fs::write(repo.join("ranges.rs"), &content).unwrap();
    evidence_git(&repo, &["add", "ranges.rs"]);
    evidence_git(&repo, &["commit", "-q", "-m", "range symbol source"]);
    let mut params = evidence_test_params(&runtime, &repo, "Review attached excerpts");
    params["evidence"] = json!({"include": ["ranges.rs:2-3", "ranges.rs:10-12"]});
    let ack = runtime
        .campaign
        .athena_consult_op(runtime.owned_campaign_ports(), params)
        .await
        .unwrap();
    let snapshot = runtime
        .store
        .get_consult_snapshot(ack["consultId"].as_str().unwrap())
        .unwrap()
        .unwrap();
    let root = runtime
        .campaign
        .evidence_read_root(runtime.campaign_ports(), &snapshot.consult)
        .await
        .unwrap();
    let excerpt = std::fs::read_to_string(root.join("ranges.rs")).unwrap();
    assert_ne!(excerpt, content);
    std::fs::write(repo.join("ranges.rs"), "pub fn helper() {}\n").unwrap();
    evidence_git(
        &repo,
        &["commit", "-qam", "move HEAD beyond the consult snapshot"],
    );
    let client = TrackedFollowUpAft::default();
    for operation in [
        EvidenceRequestType::FollowSymbol,
        EvidenceRequestType::Outline,
    ] {
        let request = include_request(ResolvedRequestKind::Symbol {
            operation,
            symbol: "helper".into(),
            path: "ranges.rs".into(),
        });
        let drafts = runtime
            .campaign
            .execute_deterministic_request_with_client(
                runtime.campaign_ports(),
                &snapshot,
                &request,
                &root,
                &client,
            )
            .await
            .unwrap();
        assert_eq!(
            drafts.len(),
            1,
            "tracked symbols must not add another include"
        );
        let draft: prefrontal_core::evidence::types::EvidenceUnitDraft =
            serde_json::from_str(&drafts[0].unit_json).unwrap();
        let EvidencePayload::Signature(signature) = &draft.payload else {
            panic!("expected signature: {draft:?}");
        };
        assert_eq!((signature.start_line, signature.end_line), (10, 12));
        assert_eq!(signature.path, "ranges.rs");
        assert_eq!(signature.text, "pub fn helper() {\n    let value = 1;\n}\n");
        assert_eq!(
            draft.gathered_at_git_head,
            snapshot.consult.evidence_head_sha.as_deref().unwrap()
        );
    }
    let request = include_request(ResolvedRequestKind::Read {
        path: repo.join("ranges.rs").to_string_lossy().into_owned(),
        start_line: 7,
        end_line: 8,
    });
    let drafts = runtime
        .campaign
        .execute_deterministic_request_with_client(
            runtime.campaign_ports(),
            &snapshot,
            &request,
            &root,
            &client,
        )
        .await
        .unwrap();
    let draft: prefrontal_core::evidence::types::EvidenceUnitDraft =
        serde_json::from_str(&drafts[0].unit_json).unwrap();
    let EvidencePayload::Snippet(snippet) = &draft.payload else {
        panic!("expected snippet: {draft:?}");
    };
    assert_eq!(
        (
            snippet.path.as_str(),
            snippet.start_line,
            snippet.end_line,
            snippet.file_total_lines
        ),
        ("ranges.rs", 7, 8, 12)
    );
    assert_eq!(snippet.text, "// source line 7\n// source line 8\n");
    assert_eq!(
        draft.gathered_at_git_head,
        snapshot.consult.evidence_head_sha.as_deref().unwrap()
    );
    let calls = client.calls.lock().unwrap();
    assert_eq!(
        calls
            .iter()
            .map(|(_, tool)| tool.as_str())
            .collect::<Vec<_>>(),
        ["zoom", "outline", "read"]
    );
    assert!(calls.iter().all(|(path, _)| path == &calls[0].0));
    assert_ne!(calls[0].0, root);
    assert_ne!(calls[0].0, repo);
    assert_eq!(
        std::fs::read_to_string(calls[0].0.join("ranges.rs")).unwrap(),
        content
    );
    let source_root = calls[0].0.clone();
    drop(calls);
    assert_eq!(
        std::fs::read_to_string(root.join("ranges.rs")).unwrap(),
        excerpt
    );
    let units = runtime
        .store
        .list_consult_evidence(&snapshot.consult.consult_id, None)
        .unwrap()
        .iter()
        .map(|unit| evidence_record_to_unit(unit).unwrap())
        .collect::<Vec<_>>();
    let package = render_consult_evidence_package(&snapshot.consult, &units, &root);
    assert!(
        package.contains("placed: excerpt (lines 2-3, 10-12 of 12)"),
        "{package}"
    );
    let consult = runtime
        .store
        .get_consult(&snapshot.consult.consult_id)
        .unwrap()
        .unwrap();
    let now = now_ms();
    assert!(matches!(
        runtime
            .store
            .fail_consult(
                &consult.consult_id,
                ConsultPhase::parse(consult.phase.token()).unwrap(),
                consult.phase_epoch,
                "terminal before eager cleanup",
                now
            )
            .unwrap(),
        prefrontal_core::consult::types::ConsultCasOutcome::Applied { .. }
    ));
    let config = runtime.core_ctx.worktrees.lock().unwrap().clone();
    let container = config.root.as_deref().unwrap();
    let candidates = prefrontal_base::checkouts::reclaim::enumerate_reclaim_sweep(
        Some(container),
        PathBuf::from(container),
        &[],
        now,
    )
    .evidence_candidates;
    assert_eq!(
        runtime
            .worktree_runtime_sweep_evidence_candidates(candidates, now)
            .await,
        1
    );
    assert!(
        !source_root.exists(),
        "clean source checkout must be reclaimed"
    );
    let repo = consult.repository_root();
    let git_checks = || crate::worktree::git_command_count_for_test(&repo, "rev-parse");
    let before = git_checks();
    runtime
        .campaign
        .reclaim_consult_evidence_worktree(&consult)
        .await;
    assert_eq!(
        git_checks() - before,
        2,
        "resolve the repository and pin once for both paths"
    );
    assert_eq!(
        std::fs::read_to_string(root.join("ranges.rs")).unwrap(),
        excerpt
    );
}

#[test]
fn evidence_range_dirty_clamp_overlap_whole_and_binary_selection() {
    let runtime = runtime();
    let repo = prepare_evidence_test_repo(&runtime, "range-rules")
        .canonicalize()
        .unwrap();
    std::fs::write(repo.join("dirty.rs"), "committed version\n").unwrap();
    evidence_git(&repo, &["add", "dirty.rs"]);
    evidence_git(&repo, &["commit", "-q", "-m", "tracked range source"]);
    std::fs::write(repo.join("dirty.rs"), "one\ntwo\nthree\nfour\nfive\n").unwrap();
    let frozen =
        freeze_evidence_includes(&repo, &["dirty.rs:2-4".into(), "dirty.rs:3-99".into()]).unwrap();
    let selection = frozen[0].record.selection.as_ref().unwrap();
    assert_eq!(selection.freeze, "bytes");
    assert_eq!(selection.blob_id, None);
    assert_eq!(selection.ranges, vec![(2, 5)]);
    assert!(selection.notes[0].contains("clamped"));
    assert_eq!(frozen[0].bytes, b"2: two\n3: three\n4: four\n5: five\n");
    let whole =
        freeze_evidence_includes(&repo, &["dirty.rs:2-3".into(), "dirty.rs".into()]).unwrap();
    assert_eq!(whole[0].bytes, b"one\ntwo\nthree\nfour\nfive\n");
    assert!(whole[0].record.selection.as_ref().unwrap().notes[0].contains("whole-file"));
    // A literal colon is not a filename character on Windows.
    #[cfg(not(windows))]
    {
        std::fs::write(repo.join("literal:1-2"), "literal filename\n").unwrap();
        let literal = freeze_evidence_includes(&repo, &["literal:1-2".into()]).unwrap();
        assert_eq!(literal[0].bytes, b"literal filename\n");
        assert!(requested_include_matches(
            &literal[0].record,
            &["literal:1-2".into()],
            &repo
        ));
    }
    assert_eq!(
        freeze_evidence_includes(&repo, &["dirty.rs:2-999999999999999999999999".into()]).unwrap()
            [0]
        .record
        .selection
        .as_ref()
        .unwrap()
        .ranges,
        vec![(2, 5)]
    );
    for suffix in [
        "0-2",
        "3-2",
        "1-two",
        "999999999999999999999-999999999999999999998",
    ] {
        assert_eq!(
            evidence_range_path(&repo.join(format!("dirty.rs:{suffix}")))
                .unwrap()
                .1,
            None
        );
    }
    std::fs::create_dir(repo.join("directory")).unwrap();
    let error = freeze_evidence_includes(&repo, &["directory:1-2".into()]).unwrap_err();
    assert!(error.message.contains("range on directory") && error.message.contains("directory"));
    std::fs::write(repo.join("binary.dat"), b"safe\n\xff\0\n").unwrap();
    assert_eq!(
        freeze_evidence_includes(&repo, &["binary.dat:1-1".into()]).unwrap()[0].bytes,
        b"1: safe\n"
    );
    assert_eq!(
        freeze_evidence_includes(&repo, &["binary.dat:2-2".into()])
            .unwrap_err()
            .code,
        "evidence_include_binary"
    );
}

#[test]
fn evidence_range_size_limit_counts_excerpt() {
    let runtime = runtime();
    let repo = prepare_evidence_test_repo(&runtime, "range-limit")
        .canonicalize()
        .unwrap();
    let mut bytes = b"small first line\n".to_vec();
    bytes.extend(vec![b'x'; ATHENA_EVIDENCE_INCLUDE_LIMIT as usize + 1]);
    std::fs::write(repo.join("large.txt"), bytes).unwrap();
    let frozen = freeze_evidence_includes(&repo, &["large.txt:1-1".into()]).unwrap();
    assert_eq!(frozen[0].bytes, b"1: small first line\n");
    assert_eq!(frozen[0].record.bytes, 20);
    assert_eq!(
        freeze_evidence_includes(&repo, &["large.txt".into()])
            .unwrap_err()
            .code,
        "evidence_include_too_large"
    );
}

/// A repository whose `work/pinned` branch tracks `pinned/only.rs` and the
/// directory `pinned/dir/` while the checked-out main line has neither, as a
/// checkout on main with evidence pinned at an integration branch has. Returns
/// the repository and the branch's commit.
fn pinned_only_include_repo(runtime: &ManagerRuntime, name: &str) -> (PathBuf, String) {
    let repo = prepare_evidence_test_repo(runtime, name)
        .canonicalize()
        .unwrap();
    evidence_git(&repo, &["checkout", "-q", "-b", "work/pinned"]);
    std::fs::create_dir_all(repo.join("pinned/dir")).unwrap();
    std::fs::write(repo.join("pinned/only.rs"), "one\ntwo\nthree\n").unwrap();
    std::fs::write(repo.join("pinned/dir/a.rs"), "// a\n").unwrap();
    std::fs::write(repo.join("pinned/dir/b.rs"), "// b\n").unwrap();
    evidence_git(&repo, &["add", "pinned"]);
    evidence_git(&repo, &["commit", "-q", "-m", "pinned-only files"]);
    let commit = evidence_git(&repo, &["rev-parse", "HEAD"]);
    evidence_git(&repo, &["checkout", "-q", "main"]);
    assert!(
        !repo.join("pinned").exists(),
        "the checkout must lack the pinned-only files"
    );
    (repo, commit)
}

#[test]
fn evidence_include_present_only_at_the_pinned_commit_freezes_from_its_blob() {
    let runtime = runtime();
    let (repo, commit) = pinned_only_include_repo(&runtime, "pinned-only-file");
    let frozen = freeze_evidence_includes_at(&repo, &["pinned/only.rs".into()], &commit).unwrap();
    assert_eq!(frozen.len(), 1);
    assert_eq!(frozen[0].record.path, "pinned/only.rs");
    assert_eq!(frozen[0].bytes, b"one\ntwo\nthree\n");
    assert_eq!(
        frozen[0].record.selection.as_ref().unwrap().freeze,
        "commit"
    );
    // The same file spelled absolutely, and a line range of it, also resolve.
    let absolute = repo.join("pinned/only.rs").to_string_lossy().into_owned();
    assert_eq!(
        freeze_evidence_includes_at(&repo, &[absolute], &commit).unwrap()[0].bytes,
        b"one\ntwo\nthree\n"
    );
    let ranged =
        freeze_evidence_includes_at(&repo, &["pinned/only.rs:2-2".into()], &commit).unwrap();
    assert_eq!(ranged[0].bytes, b"2: two\n");
}

#[test]
fn evidence_directory_include_present_only_at_the_pinned_commit_lists_its_tree() {
    let runtime = runtime();
    let (repo, commit) = pinned_only_include_repo(&runtime, "pinned-only-directory");
    let frozen = freeze_evidence_includes_at(&repo, &["pinned/dir".into()], &commit).unwrap();
    let paths = frozen
        .iter()
        .map(|include| include.record.path.as_str())
        .collect::<Vec<_>>();
    assert_eq!(paths, vec!["pinned/dir/a.rs", "pinned/dir/b.rs"]);
    assert_eq!(frozen[1].bytes, b"// b\n");
    let error =
        freeze_evidence_includes_at(&repo, &["pinned/dir:1-2".into()], &commit).unwrap_err();
    assert!(
        error.message.contains("range on directory"),
        "{}",
        error.message
    );
}

#[test]
fn evidence_include_present_nowhere_or_escaping_the_repository_refuses_by_name() {
    let runtime = runtime();
    let (repo, commit) = pinned_only_include_repo(&runtime, "pinned-include-refusals");
    let error =
        freeze_evidence_includes_at(&repo, &["pinned/absent.rs".into()], &commit).unwrap_err();
    assert_eq!(error.code, "evidence_path_unresolved", "{}", error.message);
    assert!(
        prefrontal_process::git_relative_key(&error.message).contains("pinned/absent.rs"),
        "{}",
        error.message
    );

    // A file next to the repository, reached by climbing out with `../`, is
    // refused whether or not it exists.
    let outside = repo.parent().unwrap().join("pinned-include-outside.txt");
    std::fs::write(&outside, "outside\n").unwrap();
    for spelling in [
        "../pinned-include-outside.txt",
        "../pinned-include-missing.txt",
        "pinned/../../pinned-include-outside.txt",
    ] {
        let error = freeze_evidence_includes_at(&repo, &[spelling.into()], &commit).unwrap_err();
        assert_eq!(
            error.code, "evidence_include_outside_repo",
            "{spelling}: {}",
            error.message
        );
    }

    // An on-disk symlink leading out of the repository is not followed.
    #[cfg(unix)]
    {
        std::os::unix::fs::symlink(&outside, repo.join("escape-link.txt")).unwrap();
        let error =
            freeze_evidence_includes_at(&repo, &["escape-link.txt".into()], &commit).unwrap_err();
        assert_eq!(
            error.code, "evidence_include_outside_repo",
            "{}",
            error.message
        );
    }

    // An ignored file the commit does not track is still read from disk.
    std::fs::write(repo.join("plan.md"), "untracked plan\n").unwrap();
    let frozen = freeze_evidence_includes_at(&repo, &["plan.md".into()], &commit).unwrap();
    assert_eq!(frozen[0].bytes, b"untracked plan\n");
}

/// A consult pinned at a branch that includes a file only that branch has must
/// fire. The include used to be refused as unresolvable because the checkout,
/// on another branch, did not have the file on disk.
#[tokio::test]
async fn evidence_ref_consult_includes_a_file_only_the_pinned_branch_has() {
    let runtime = runtime();
    let (repo, commit) = pinned_only_include_repo(&runtime, "pinned-include-consult");
    let mut params = evidence_test_params(&runtime, &repo, "Review the pinned-only file");
    params["evidence"] = json!({ "ref": "work/pinned", "include": ["pinned/only.rs"] });
    let ack = runtime
        .campaign
        .athena_consult_op(runtime.owned_campaign_ports(), params)
        .await
        .unwrap();
    let consult = runtime
        .store
        .get_consult(ack["consultId"].as_str().unwrap())
        .unwrap()
        .unwrap();
    assert_eq!(consult.evidence_head_sha.as_deref(), Some(commit.as_str()));
    let records: Vec<EvidenceIncludeRecord> =
        serde_json::from_str(&consult.evidence_includes_json).unwrap();
    assert_eq!(
        records
            .iter()
            .map(|record| record.path.as_str())
            .collect::<Vec<_>>(),
        vec!["pinned/only.rs"]
    );
}

/// A repository whose `.gitignore` hides `snapshot/`, the way an owner keeps a
/// `git archive` snapshot of another project as campaign evidence: present on
/// disk, absent from every commit.
fn ignored_snapshot_repo(runtime: &ManagerRuntime, name: &str) -> PathBuf {
    let repo = prepare_evidence_test_repo(runtime, name)
        .canonicalize()
        .unwrap();
    std::fs::write(repo.join(".gitignore"), "snapshot/\n").unwrap();
    std::fs::create_dir_all(repo.join("docs")).unwrap();
    std::fs::write(repo.join("docs/tracked.md"), "tracked doc\n").unwrap();
    evidence_git(&repo, &["add", ".gitignore", "docs"]);
    evidence_git(&repo, &["commit", "-q", "-m", "ignore the snapshot"]);
    std::fs::create_dir_all(repo.join("snapshot/src")).unwrap();
    std::fs::write(repo.join("snapshot/README.md"), "snapshot readme\n").unwrap();
    std::fs::write(repo.join("snapshot/src/lib.rs"), "pub fn snapshot() {}\n").unwrap();
    std::fs::write(repo.join("snapshot/logo.png"), b"\x89PNG\0binary").unwrap();
    repo
}

/// Naming an ignored directory in `evidence.include` freezes its text files
/// from working-tree bytes, the way naming one of its files would, and skips
/// its binaries with a recorded note. It used to freeze nothing: directories
/// expanded only through the pinned tree, which holds none of them.
#[tokio::test]
async fn evidence_named_ignored_directory_freezes_its_text_files_and_skips_binaries() {
    let runtime = runtime();
    let repo = ignored_snapshot_repo(&runtime, "ignored-directory-include");
    let frozen = freeze_evidence_includes(&repo, &["snapshot/".into()]).unwrap();
    let attached = frozen
        .iter()
        .filter(|include| include.record.is_frozen())
        .collect::<Vec<_>>();
    assert_eq!(
        attached
            .iter()
            .map(|include| include.record.path.as_str())
            .collect::<Vec<_>>(),
        vec!["snapshot/README.md", "snapshot/src/lib.rs"]
    );
    assert_eq!(attached[1].bytes, b"pub fn snapshot() {}\n");
    let selection = attached[0].record.selection.as_ref().unwrap();
    assert_eq!(
        (
            selection.freeze.as_str(),
            selection.blob_id.as_deref(),
            selection.untracked
        ),
        ("bytes", None, true)
    );
    let skipped = frozen
        .iter()
        .filter(|include| include.record.skip_reason.is_some())
        .collect::<Vec<_>>();
    assert_eq!(skipped.len(), 1, "{skipped:?}");
    assert_eq!(
        skipped[0].record.skip_reason.as_deref(),
        Some("skipped (binary)")
    );
    assert_eq!(skipped[0].record.path, "snapshot/logo.png");

    // The fire records the same set and notes the skipped binary.
    let mut params = evidence_test_params(&runtime, &repo, "Review the snapshot");
    params["evidence"] = json!({ "include": ["snapshot/"] });
    let ack = runtime
        .campaign
        .athena_consult_op(runtime.owned_campaign_ports(), params)
        .await
        .unwrap();
    let consult = runtime
        .store
        .get_consult(ack["consultId"].as_str().unwrap())
        .unwrap()
        .unwrap();
    let records: Vec<EvidenceIncludeRecord> =
        serde_json::from_str(&consult.evidence_includes_json).unwrap();
    assert_eq!(
        records
            .iter()
            .map(|record| record.path.as_str())
            .collect::<Vec<_>>(),
        vec!["snapshot/README.md", "snapshot/src/lib.rs"]
    );
    assert_eq!(
        mention_resolution_notes(&consult)
            .matches("skipped (binary) (")
            .count(),
        1
    );
}

/// An include that freezes no file refuses the fire and names the path, so a
/// named source is never silently absent from the panel's evidence: a tracked
/// directory whose every file is a skipped binary, and an empty ignored one.
#[tokio::test]
async fn evidence_named_directory_that_freezes_no_file_refuses_with_its_path() {
    let runtime = runtime();
    let repo = ignored_snapshot_repo(&runtime, "empty-directory-include");
    std::fs::create_dir_all(repo.join("images")).unwrap();
    std::fs::write(repo.join("images/one.png"), b"\0one").unwrap();
    std::fs::write(repo.join("images/two.png"), b"\0two").unwrap();
    evidence_git(&repo, &["add", "images"]);
    evidence_git(&repo, &["commit", "-q", "-m", "binary-only directory"]);
    std::fs::create_dir_all(repo.join("snapshot/empty")).unwrap();
    for (include, reason) in [
        ("images", "all 2 of its files were skipped (binary)"),
        ("snapshot/empty/", "it holds no files"),
    ] {
        let error = freeze_evidence_includes(&repo, &[include.into()]).unwrap_err();
        assert_eq!(
            error.code, "evidence_include_empty",
            "{include}: {}",
            error.message
        );
        let native_include = include
            .trim_end_matches('/')
            .replace('/', std::path::MAIN_SEPARATOR_STR);
        assert!(
            error.message.contains(&native_include),
            "{include}: {}",
            error.message
        );
        assert!(
            error.message.contains(reason),
            "{include}: {}",
            error.message
        );
    }
    let consult_count = || -> i64 {
        rusqlite::Connection::open(&runtime.core_ctx.sqlite_path)
            .unwrap()
            .query_row("SELECT COUNT(*) FROM consult", [], |row| row.get(0))
            .unwrap()
    };
    let before = consult_count();
    let mut params = evidence_test_params(&runtime, &repo, "Review the images");
    params["evidence"] = json!({ "include": ["docs/tracked.md", "images"] });
    let error = runtime
        .campaign
        .athena_consult_op(runtime.owned_campaign_ports(), params)
        .await
        .unwrap_err();
    assert_eq!(error.code, "evidence_include_empty", "{}", error.message);
    assert!(
        error.message.contains(&format!(
            "{}images froze no files",
            std::path::MAIN_SEPARATOR
        )),
        "{}",
        error.message
    );
    assert_eq!(consult_count(), before, "a refused fire records no consult");
}

/// A folder the prompt only mentions is not an `evidence.include`: nothing is
/// frozen from an ignored folder or the files under it.
#[tokio::test]
async fn evidence_folder_only_mentioned_in_prose_freezes_no_ignored_files() {
    let runtime = runtime();
    let repo = ignored_snapshot_repo(&runtime, "mentioned-directory");
    let params: AthenaConsultParams = serde_json::from_value(evidence_test_params(
        &runtime,
        &repo,
        "Compare snapshot/ and snapshot/README.md with docs/ and docs/tracked.md",
    ))
    .unwrap();
    let snapshot = runtime
        .campaign
        .prepare_athena_evidence(runtime.campaign_ports(), &params, None)
        .await
        .unwrap();
    let paths = snapshot
        .includes
        .iter()
        .map(|include| include.record.path.as_str())
        .collect::<Vec<_>>();
    assert!(
        paths.iter().all(|path| !path.starts_with("snapshot/")),
        "{paths:?}"
    );
    assert!(
        snapshot
            .includes
            .iter()
            .all(|include| include.record.prompt_named
                && include
                    .record
                    .selection
                    .as_ref()
                    .is_none_or(|selection| !selection.untracked)),
        "only tracked prompt-named files are sent: {paths:?}"
    );
    // A bare folder spelling is not read as a path at all; a file under the
    // ignored folder is recorded as absent from the pinned commit, with the
    // pointer to evidence.include.
    let mentioned = snapshot
        .named_paths
        .iter()
        .find(|candidate| candidate.named.path == "snapshot/README.md")
        .expect("the mentioned ignored file is recorded");
    assert!(
        mentioned
            .named
            .notes
            .iter()
            .any(|note| note.contains("pass it in evidence.include")),
        "{:?}",
        mentioned.named
    );
}

/// The consult detail lists the first included files; past that, the hidden count
/// names a manifest file beside the consult's report holding every frozen file
/// with its size, digest and source.
#[tokio::test]
async fn evidence_view_names_a_manifest_of_every_frozen_include() {
    let runtime = runtime();
    let repo = ignored_snapshot_repo(&runtime, "evidence-manifest");
    std::fs::create_dir_all(repo.join("many")).unwrap();
    for index in 0..24 {
        std::fs::write(
            repo.join(format!("many/file-{index:02}.md")),
            format!("file {index}\n"),
        )
        .unwrap();
    }
    evidence_git(&repo, &["add", "many"]);
    evidence_git(&repo, &["commit", "-q", "-m", "many tracked files"]);
    std::fs::write(repo.join("many/file-00.md"), "edited in the working tree\n").unwrap();
    let mut params = evidence_test_params(&runtime, &repo, "Review many files");
    params["evidence"] = json!({ "include": ["many", "snapshot/README.md"] });
    let ack = runtime
        .campaign
        .athena_consult_op(runtime.owned_campaign_ports(), params)
        .await
        .unwrap();
    let consult_id = ack["consultId"].as_str().unwrap().to_string();
    let view = runtime
        .campaign
        .consult_runtime_consult_get_query_seam(
            runtime.campaign_ports(),
            json!({ "consultId": consult_id }),
        )
        .unwrap();
    let rendered = crate::athena_render::render_view(
        &json!({ "operation": "detail", "reply": view, "now_ms": now_ms() }),
    )
    .unwrap();
    let manifest = repo
        .join(".cortexkit/prefrontal/task-outputs")
        .join(format!("consult-{consult_id}.evidence-manifest.md"));
    let reported = rendered
        .lines()
        .find_map(|line| line.strip_prefix("- … and 5 more; full manifest: "))
        .unwrap_or_else(|| panic!("missing evidence manifest: {rendered}"));
    assert!(
        prefrontal_process::paths_equal(Path::new(reported), &manifest),
        "{rendered}"
    );
    let body = std::fs::read_to_string(&manifest).unwrap();
    let rows = body
        .lines()
        .filter(|line| line.matches(" | ").count() == 3 && !line.starts_with("path |"))
        .collect::<Vec<_>>();
    assert_eq!(rows.len(), 25, "{body}");
    let digest = |text: &str| format!("{:x}", Sha256::digest(text.as_bytes()));
    for expected in [
        format!(
            "many/file-00.md | 27 | {} | working tree",
            digest("edited in the working tree\n")
        ),
        format!(
            "many/file-23.md | 8 | {} | HEAD (pinned commit)",
            digest("file 23\n")
        ),
        format!(
            "snapshot/README.md | 16 | {} | ignored or untracked (working tree)",
            digest("snapshot readme\n")
        ),
    ] {
        assert!(
            rows.contains(&expected.as_str()),
            "missing {expected}:\n{body}"
        );
    }
    // A list short enough to show whole names no manifest.
    let mut params = evidence_test_params(&runtime, &repo, "Review one file");
    params["evidence"] = json!({ "include": ["docs/tracked.md"] });
    let ack = runtime
        .campaign
        .athena_consult_op(runtime.owned_campaign_ports(), params)
        .await
        .unwrap();
    let view = runtime
        .campaign
        .consult_runtime_consult_get_query_seam(
            runtime.campaign_ports(),
            json!({ "consultId": ack["consultId"] }),
        )
        .unwrap();
    assert!(
        view["evidenceIncludes"].get("manifestPath").is_none(),
        "{view}"
    );
}

#[tokio::test]
async fn evidence_registered_sibling_ranges_record_head_blob() {
    let runtime = runtime();
    let a = prepare_evidence_test_repo(&runtime, "range-caller")
        .canonicalize()
        .unwrap();
    let b = sibling_evidence_repo(&runtime, "range-sibling");
    runtime
        .core_ctx
        .projects_consumer
        .store(Arc::new(EvidenceProjects {
            roots: vec![
                (a.clone(), "workspace".into()),
                (b.clone(), "workspace".into()),
            ],
        }));
    std::fs::write(b.join("contract.md"), "first\nsecond\nthird\nfourth\n").unwrap();
    evidence_git(&b, &["add", "contract.md"]);
    evidence_git(&b, &["commit", "-q", "-m", "range contract"]);
    let blob = evidence_git(&b, &["rev-parse", "HEAD:contract.md"]);
    let mut params = evidence_test_params(&runtime, &a, "Review sibling excerpts");
    params["evidence"] = json!({"include": [format!("{}:2-2", b.join("contract.md").display()), format!("{}:4-4", b.join("contract.md").display())]});
    let ack = runtime
        .campaign
        .athena_consult_op(runtime.owned_campaign_ports(), params)
        .await
        .unwrap();
    let consult = runtime
        .store
        .get_consult(ack["consultId"].as_str().unwrap())
        .unwrap()
        .unwrap();
    let records: Vec<EvidenceIncludeRecord> =
        serde_json::from_str(&consult.evidence_includes_json).unwrap();
    assert_eq!(records.len(), 1);
    assert_eq!(
        records[0].selection.as_ref().unwrap().blob_id.as_deref(),
        Some(blob.as_str())
    );
    assert_eq!(
        records[0].selection.as_ref().unwrap().ranges,
        vec![(2, 2), (4, 4)]
    );
    let root = runtime
        .campaign
        .evidence_read_root(runtime.campaign_ports(), &consult)
        .await
        .unwrap();
    assert_eq!(
        std::fs::read_to_string(root.join(&records[0].path)).unwrap(),
        "2: second\n... lines 3-3 omitted ...\n4: fourth\n"
    );
    std::fs::remove_file(b.join("contract.md")).unwrap();
    let mut refire: AthenaConsultParams = serde_json::from_value(evidence_test_params(
        &runtime,
        &a,
        "Review frozen sibling excerpts",
    ))
    .unwrap();
    refire.evidence_reused_from = Some(consult.consult_id.clone());
    refire.evidence_include_replaced = true;
    refire.evidence = Some(AthenaEvidenceParams {
        include: vec![
            format!("{}:2-2", b.join("contract.md").display()),
            format!("{}:4-4", b.join("contract.md").display()),
        ],
        revision: None,
    });
    let inherited = runtime
        .campaign
        .prepare_athena_evidence(runtime.campaign_ports(), &refire, None)
        .await
        .unwrap();
    assert_eq!(
        inherited.includes[0].bytes,
        b"2: second\n... lines 3-3 omitted ...\n4: fourth\n"
    );
    assert_eq!(inherited.includes[0].record.selection, records[0].selection);
}

mod token_usage_render_contract_tests {
    use prefrontal_campaign::consult::query_items::token_usage_rollup_from_summary;
    use prefrontal_core_store::{ConsultUsageModel, ConsultUsageSummary};
    use serde_json::json;

    #[test]
    fn compact_summary_token_usage_wire_shape_is_pinned() {
        let summary = ConsultUsageSummary {
            consult_id: "render-fixture".into(),
            attempt_count: 3,
            total_elapsed_ms: 42,
            terminal_at: 1_700_000_000_000,
            aggregation_version: "consult-usage-aggregation-v2".into(),
            anomaly_rows: 1,
            models: vec![ConsultUsageModel {
                model_key: "provider/model".into(),
                calls: 3,
                unmeasured: 1,
                input_tokens: Some(10),
                cached_input: Some(2),
                cache_write: Some(3),
                output_tokens: Some(4),
                reasoning_tokens: Some(5),
                retries_used: 1,
            }],
        };
        assert_eq!(
            token_usage_rollup_from_summary(&summary),
            json!({
                "models": [{
                    "model": "provider/model",
                    "calls": 3,
                    "unmeasured": 1,
                    "retriesUsed": 1,
                    "input": 10,
                    "cachedInput": 2,
                    "cacheWrite": 3,
                    "output": 4,
                    "reasoning": 5
                }],
                "total": {
                    "calls": 3,
                    "unmeasured": 1,
                    "retriesUsed": 1,
                    "input": 10,
                    "cachedInput": 2,
                    "cacheWrite": 3,
                    "output": 4,
                    "reasoning": 5
                },
                "anomalyRows": 1,
                "aggregationVersion": "consult-usage-aggregation-v2"
            })
        );
    }
}
