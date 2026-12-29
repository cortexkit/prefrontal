//! Consult tests that share the campaign tests' module path. Their code belongs to this group.

pub use prefrontal_core_module::runtime_tests::spec_campaign::campaign_scaffolding::*;

#[path = "review_spend_tests.rs"]
mod review_spend_tests;

pub mod runtime_behavior_tests {
    pub use prefrontal_core_module::runtime_tests::spec_campaign::campaign_scaffolding::runtime_behavior_tests::*;

    use crate::gather_evidence::ConsultGatherRegistryContext;
    use crate::llm_runner_consumer::{
        LlmRunnerLineageRunState, LlmRunnerLineageState, LlmRunnerReadSnapshot,
        LlmRunnerStatusSnapshot,
    };
    use crate::manager_runtime::tests::{
        runtime, runtime_with_cooldown_recorder, runtime_with_seated_panel,
    };
    use crate::manager_runtime::{route_metadata_json, ManagerRuntime};
    use crate::routing_cooldown::{CompletionKind, PanelMember, RouteCooldownRecorder};
    use crate::routing_wire::RouteOutcome;
    use crate::runtime_tests::consult_worktree::consult::{
        create_runtime_consult, FakeRouteCooldownRecorder,
    };
    use crate::spec::panel_carry::member_slot_index as member_slot;
    use crate::test_runtime::broca::scripted::{completed_probe_script, set_probe_run_id};
    use crate::test_runtime::consults::{
        drive_failed_consult_through_route_retries, record_routing_wait_writes,
        restarted_spare_runtime, routing_wait_writes,
    };
    pub(crate) use crate::test_runtime::panels::executable_panel_envelope;
    use crate::test_runtime::panels::seed_spec_panel_snapshot;
    use crate::test_runtime::panels::{qualification_snapshot, selected_panel};
    use crate::test_runtime::specs::{
        aggregator_reply_read_snapshot, authorize_test_spec_mint, diversity_shortfall,
        empty_aggregator_read_snapshot, prepare_spec_aggregator_attempt,
        promote_gathered_mint_refire, seed_spec_merge_shape,
    };
    use prefrontal_base::clock::now_ms;
    use prefrontal_base::system_reminder::system_reminder;
    use prefrontal_campaign::consult::reply_contracts::{
        parse_consult_json, validate_classified_plan, validate_member_verdict, ClassifiedPlan,
    };
    use prefrontal_campaign::consult::runtime::{
        attempt_reply_repair_marker, canonical_panel_attempts, consult_attempt_id,
        consult_attempt_row, consult_cache_value_for_attempt, consult_list_row,
        consult_notify_digest, consult_panel_refusal_notice, consult_result_json,
        consult_review_delivery, consult_review_shortfall, consult_route_outcome_for_terminal,
        consult_synthesizer_pin, decoded_member_verdicts, delivered_verdict_seat_count,
        earliest_panel_reset, frozen_panel_of_one, frozen_synthesizer_pin, gather_provenance_view,
        get_consult_cache_value_for_kind, minimum_surviving_breadth, missing_model_review_reason,
        panel_notice_reset, panel_seating_from_plan_and_round, panel_seating_from_snapshot_round,
        panel_seating_summary, panel_seating_summary_with_delivery, panel_selection_review_reason,
        panel_shortfall_text, partition_has_material, partition_parent_report_header,
        partition_parent_terminal_outcome, partition_review_shortfall,
        permanent_attempt_error_label, provider_error_is_permanent, published_consult_output_path,
        qualify_executable_plan, render_consult_markdown, repair_frozen_route_dependent_payload,
        seat_phase, seeded_envelope_from_plan_view, successful_member_retry_reasons,
        write_consult_output, ClassifyHarvest, ConsultReviewDelivery, ReplyRepairKind,
        ReplyRepairRefusal, SelectedSuccessorRoute,
    };
    use prefrontal_campaign::consult::service_items::ConsultProbeScript;
    use prefrontal_campaign::spec::runtime::{
        frozen_attempt_route_key, frozen_attempt_route_key_from_payload,
        EMPTY_AVAILABLE_MODELS_REASON, SPEC_CHAIR_SUPPLY_CORRECTION_INVALID_CODE,
        SPEC_CHAIR_SUPPLY_REASK_CODE,
    };
    use prefrontal_core::ask::store::AskStore;
    use prefrontal_core::campaign::store::CampaignStore;
    use prefrontal_core::campaign::SPEC_MEMBER_REPLY_SCHEMA_V1;
    use prefrontal_core::consult::store::ConsultStore;
    use prefrontal_core::consult::types::{
        ConsultCasOutcome, ConsultClass, ConsultKind, ConsultPhase, ConsultRole, ConsultSnapshot,
        CreatePartitionChildInput, FenceOutcome, LlmAttemptRecord, LlmAttemptState, MemberVerdict,
        MergeRoundInput, PanelRoundInput, PanelRoundRecord, PartitionCreateOutcome,
        PrepareLlmAttemptInput, RequestExecutionInput, RequestKind, ResolvedRequest,
        ResolvedRequestKind, CONSERVATIVE_REQUESTED_PLAN_JSON,
    };
    use prefrontal_core::consult::{
        assess_synthesis, payload_digest, LifecyclePhase, PartitionPlanningDecision,
    };
    use prefrontal_core::manager::WorkerSubstrate;
    use prefrontal_core::work_graph::store::WorkGraphStore;
    use prefrontal_core_store::work_graph_fixtures::spec_test::SeedSpecCampaign;
    use serde_json::{json, Value};
    use std::collections::{BTreeMap, BTreeSet};
    use std::path::Path;
    use std::sync::atomic::Ordering;
    use std::sync::Arc;

    #[test]
    fn athena_list_consults_pages_scoped_and_unfiltered_rows_without_writes() {
        let runtime = runtime();
        let now = now_ms();
        let connection = rusqlite::Connection::open(&runtime.core_ctx.sqlite_path).unwrap();
        let fixtures = [
            (
                "ct_synapse_older",
                Some("ses_synapse"),
                "failed",
                "🪶".repeat(205),
            ),
            (
                "ct_synapse_consult",
                Some("ses_synapse"),
                "classify",
                format!("\"🪶\n\0{}", "é".repeat(200)),
            ),
            (
                "ct_foreign_consult",
                Some("ses_foreign"),
                "classify",
                "a different caller".into(),
            ),
            (
                "ct_callerless_consult",
                None,
                "classify",
                "no caller".into(),
            ),
        ];
        for (i, (id, caller, phase, prompt)) in fixtures.into_iter().enumerate() {
            create_test_campaign(&runtime, id, now + i as i64);
            connection.execute(
                "UPDATE consult SET caller_session=?2, phase=?3, prompt_json=?4 WHERE consult_id=?1",
                rusqlite::params![id, caller, phase, json!({"prompt": prompt, "body": "x".repeat(220_000)}).to_string()],
            ).unwrap();
        }
        drop(connection);

        let old_page = |before, limit, caller| {
            let rows = runtime
                .store
                .list_consult_observations_filtered(before, limit + 1, caller)
                .unwrap();
            let mut expected = json!({"consults": rows.iter().take(limit).map(|observation| {
                let mut row = consult_list_row(observation).unwrap();
                row["validationOnly"] = json!(false);
                row
            }).collect::<Vec<_>>()});
            if rows.len() > limit {
                expected["nextCursor"] = json!(format!("consult:{}", rows[limit - 1].ordinal));
            }
            expected
        };
        let list = |params| {
            let writers = runtime.store.writer_access_call_count();
            let reply = runtime
                .campaign
                .consult_list_query_seam(runtime.campaign_ports(), params)
                .unwrap();
            assert_eq!(
                runtime.store.writer_access_call_count(),
                writers,
                "list reads must not enter the writer"
            );
            reply
        };
        let caller = Some("ses_synapse");
        let first = list(json!({"callerSession": caller, "limit": 1}));
        assert_eq!(first.to_string(), old_page(None, 1, caller).to_string());
        assert_eq!(first["consults"][0]["consultId"], "ct_synapse_consult");
        let before = first["consults"][0]["ordinal"].as_i64().unwrap();
        let second =
            list(json!({"callerSession": caller, "limit": 1, "cursor": first["nextCursor"]}));
        assert_eq!(
            second.to_string(),
            old_page(Some(before), 1, caller).to_string()
        );
        assert_eq!(second["consults"][0]["consultId"], "ct_synapse_older");
        assert!(second.get("nextCursor").is_none());

        // The app needs an unfiltered page to include consults without a caller session.
        let absent = list(json!({}));
        assert_eq!(absent.to_string(), old_page(None, 50, None).to_string());
        assert_eq!(absent["consults"][0]["consultId"], "ct_callerless_consult");
    }

    #[tokio::test]
    async fn empty_catalog_creation_refuses_typed_error_without_consult_row() {
        let runtime = runtime();
        let error = runtime
            .athena_consult_op(json!({
                "prompt": "check the empty catalog guard",
                "callerKind": "primary",
                "callerProviderId": "provider",
                "callerDirectory": runtime.core_ctx.project_root,
                        "availableModels": []
            }))
            .await
            .expect_err("an empty model catalog must be refused before minting");
        assert_eq!(error.code, "invalid_request");
        assert!(error.message.contains("availableModels"));
        assert!(error.message.contains("non-empty catalog union"));
        let consult_count: i64 = rusqlite::Connection::open(&runtime.core_ctx.sqlite_path)
            .unwrap()
            .query_row("SELECT COUNT(*) FROM consult", [], |row| row.get(0))
            .unwrap();
        assert_eq!(consult_count, 0, "the refusal must commit no consult row");
    }

    #[tokio::test]
    async fn legacy_empty_catalog_drive_terminalizes_on_its_first_pass() {
        let runtime = runtime();
        let consult_id = "ct_legacy_empty_catalog";
        create_runtime_consult(&runtime, consult_id, &[]);
        let connection = rusqlite::Connection::open(&runtime.core_ctx.sqlite_path).unwrap();
        connection
            .execute(
                "UPDATE consult SET available_models_json='[]' WHERE consult_id=?1",
                [consult_id],
            )
            .unwrap();
        runtime
            .campaign
            .drive_consult(runtime.owned_campaign_ports(), consult_id)
            .await;
        let (phase, reason): (String, Option<String>) = connection
            .query_row(
                "SELECT phase, terminal_reason FROM consult WHERE consult_id=?1",
                [consult_id],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .unwrap();
        assert_eq!(phase, "failed");
        assert_eq!(reason.as_deref(), Some(EMPTY_AVAILABLE_MODELS_REASON));
        assert!(runtime
            .campaign
            .consult
            .drive_failure_strikes(consult_id)
            .is_none());
    }

    // A spec consult whose stored fold does not decode says so in its detail. The view used
    // to show an empty document and the default mint policy as the campaign's own.
    #[test]
    fn spec_detail_reports_an_unreadable_stored_spec_document() {
        let runtime = runtime();
        let id = "ct-spec-detail-unreadable-document";
        create_test_campaign(&runtime, id, now_ms());
        let connection = rusqlite::Connection::open(&runtime.core_ctx.sqlite_path).unwrap();
        connection
            .execute(
                "UPDATE consult SET consult_kind='spec' WHERE consult_id=?1",
                [id],
            )
            .unwrap();
        connection
            .execute(
                "UPDATE campaign SET spec_document_json='{\"schema\":1,\"sections\":[]}' WHERE campaign_id=?1",
                [id],
            )
            .unwrap();
        drop(connection);
        let detail = runtime
            .campaign
            .consult_runtime_consult_get_query_seam(
                runtime.campaign_ports(),
                json!({"consultId": id}),
            )
            .unwrap();
        assert_eq!(detail["specDocument"], Value::Null, "{detail}");
        let error = detail["specDocumentError"]
            .as_str()
            .expect("the read failure is named");
        assert!(error.starts_with("spec document: "), "{error}");
        assert!(
            detail.get("mintInForce").is_none(),
            "no mint policy is claimed: {detail}"
        );
        assert!(
            detail.get("specSizeLine").is_none(),
            "no size is claimed: {detail}"
        );
        let rendered = crate::athena_render::render_view(
            &json!({"operation": "detail", "reply": detail.clone(), "now_ms": now_ms()}),
        )
        .unwrap();
        assert!(
            rendered.contains(error),
            "the rendered view names the failure: {rendered}"
        );
    }

    // A refired spec campaign reads its rulings from the stored document. With an unreadable
    // document the detail still answers: it names the document failure and reports the
    // ruling application as unreadable, not as having no rulings to apply.
    #[test]
    fn refired_spec_detail_with_an_unreadable_document_still_answers_and_names_it() {
        let runtime = runtime();
        let source = "ct-spec-detail-unreadable-source";
        let id = "ct-spec-detail-unreadable-refire";
        create_test_campaign(&runtime, source, now_ms());
        create_test_campaign(&runtime, id, now_ms());
        let connection = rusqlite::Connection::open(&runtime.core_ctx.sqlite_path).unwrap();
        connection
            .execute(
                "UPDATE consult SET consult_kind='spec' WHERE consult_id=?1",
                [id],
            )
            .unwrap();
        connection
            .execute(
                "UPDATE campaign SET refired_from=?2,spec_document_json='{\"schema\":1,\"sections\":[]}' WHERE campaign_id=?1",
                [id, source],
            )
            .unwrap();
        drop(connection);
        let detail = runtime
            .campaign
            .consult_runtime_consult_get_query_seam(
                runtime.campaign_ports(),
                json!({"consultId": id}),
            )
            .unwrap();
        let document_error = detail["specDocumentError"]
            .as_str()
            .expect("the document failure is named");
        assert!(
            document_error.starts_with("spec document: "),
            "{document_error}"
        );
        let application = &detail["rulingApplication"];
        assert_eq!(application["status"], "unreadable", "{detail}");
        assert_eq!(application["error"], document_error, "{detail}");
        let rendered = crate::athena_render::render_view(
            &json!({"operation": "detail", "reply": detail.clone(), "now_ms": now_ms()}),
        )
        .unwrap();
        let line = crate::athena_render::SPEC_DOCUMENT_UNREADABLE_LINE;
        assert!(
            rendered.contains(&format!("ruling application (before round 0, not a round): unreadable; {line} {document_error}")),
            "{rendered}"
        );
        assert!(
            rendered.contains(&format!("{line} {document_error}")),
            "{rendered}"
        );
    }

    #[tokio::test]
    async fn terminal_unparseable_spec_reply_settles_in_one_drive_and_keeps_text() {
        let rt = runtime();
        let now = now_ms();
        let spec_id = "ct-terminal-unparseable";
        seed_spec_merge_shape(&rt, spec_id, now);
        let prepared = prepare_spec_aggregator_attempt(&rt, spec_id, now, now);
        let sent = match rt
            .store
            .transition_llm_attempt(
                &prepared.attempt_id,
                prefrontal_core::consult::AttemptTrigger::SendAcknowledged,
                now,
            )
            .unwrap()
        {
            FenceOutcome::Applied(attempt) => attempt,
            FenceOutcome::Lost => panic!("spec attempt should become sent"),
        };
        // This synthetic fixture is shaped like a terminal Broca merge reply cut off before
        // the outer closing brace. One probe must preserve the bytes and settle without a cancellation grace wait.
        let rejected = include_str!(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../prefrontal-core-module/tests/fixtures/spec/opus-merge-unclosed.json"
        ));
        *rt.campaign.consult_probe_script.lock().unwrap() = Some(completed_probe_script(
            aggregator_reply_read_snapshot(rejected, now),
        ));

        rt.campaign
            .drive_due_consult_attempt(rt.owned_campaign_ports(), &sent, now)
            .await;

        let settled = rt.store.get_llm_attempt(&sent.attempt_id).unwrap().unwrap();
        assert_eq!(settled.state, LlmAttemptState::Failed);
        assert_eq!(settled.rejected_text.as_deref(), Some(rejected));
        assert!(settled
            .error_json
            .as_deref()
            .is_some_and(|error| error.contains("aggregator_reply_unparseable")));
        assert_eq!(settled.cancel_requested_at, None);
    }

    fn submit_recovery_seat() -> (Arc<ManagerRuntime>, LlmAttemptRecord) {
        submit_recovery_seat_kind(ConsultKind::Verdict)
    }

    fn submit_recovery_seat_kind(kind: ConsultKind) -> (Arc<ManagerRuntime>, LlmAttemptRecord) {
        let rt = runtime();
        let now = now_ms();
        let consult = create_runtime_consult(&rt, "ct_submit_recovery", &[]);
        rt.store
            .enter_fanout(
                ConsultPhase::Classify,
                consult.phase_epoch,
                &PanelRoundInput {
                    consult_id: consult.consult_id.clone(),
                    round: 0,
                    panel_json: json!([{"routeKey":"mock/member", "promptParams":{}}]).to_string(),
                    runner_up_json: "[]".into(),
                    admission_snapshot_ref: "test".into(),
                    shortfall_json: None,
                    selection_meta_json: None,
                },
                now,
            )
            .unwrap();
        if kind == ConsultKind::Spec {
            rusqlite::Connection::open(&rt.core_ctx.sqlite_path)
                .unwrap()
                .execute(
                    "UPDATE consult SET consult_kind='spec' WHERE consult_id=?1",
                    [&consult.consult_id],
                )
                .unwrap();
        }
        let mut payload = json!({"send_id":"send-submit-recovery", "prompt":"review", "model":{"providerID":"mock","modelID":"member"}, "tools":[{"name":"read"}]});
        let contract = if kind == ConsultKind::Spec {
            crate::consult::reply_contracts::SPEC_MEMBER_CONTRACT
        } else {
            crate::consult::reply_contracts::ATHENA_PANEL_MEMBER_CONTRACT
        };
        crate::structured_output::attach_to_send(&contract, &mut payload).unwrap();
        let payload = payload.to_string();
        rt.store
            .prepare_llm_attempt(
                &PrepareLlmAttemptInput {
                    attempt_id: "attempt-submit-recovery".into(),
                    consult_id: consult.consult_id.clone(),
                    phase: ConsultPhase::Fanout,
                    round: 0,
                    subject_key: "slot0:mock/member".into(),
                    attempt_n: 1,
                    input_evidence_watermark: 0,
                    payload_digest: payload_digest(&payload).unwrap(),
                    send_payload_json: payload,
                    registry_context_json: None,
                    session_id: "session-submit-recovery".into(),
                    send_id: "send-submit-recovery".into(),
                    next_action_at: now,
                },
                now,
            )
            .unwrap();
        let FenceOutcome::Applied(sent) = rt
            .store
            .transition_llm_attempt(
                "attempt-submit-recovery",
                prefrontal_core::consult::AttemptTrigger::SendAcknowledged,
                now,
            )
            .unwrap()
        else {
            panic!("sent")
        };
        (rt, sent)
    }

    fn script_submit_recovery_run(
        rt: &ManagerRuntime,
        run: &str,
        mode: &str,
        validation: &str,
        text: &str,
        value: Option<Value>,
    ) {
        let mut script = completed_probe_script(aggregator_reply_read_snapshot(text, now_ms()));
        set_probe_run_id(&mut script, run);
        script.status.structured_output = Some(
            serde_json::from_value(
                json!({"mode":mode,"enforcement":"enforced","validation":validation,"value":value}),
            )
            .unwrap(),
        );
        *rt.campaign.consult_probe_script.lock().unwrap() = Some(script);
    }

    fn submit_recovery_verdict() -> String {
        json!({"based_on":"P0", "verdict_status":"final", "claims":[], "residual_gaps":[],
            "narrative":"The recovery verdict found no blocking issues."})
        .to_string()
    }

    async fn probe_late_verdict(
        structured_output: Value,
        final_text: &str,
    ) -> (Option<String>, String) {
        let (rt, sent) = submit_recovery_seat();
        let connection = rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap();
        connection
            .execute(
                "UPDATE llm_attempt SET state='dead', settled_at=?2,
                        error_json='{\"code\":\"member_outcome_unknown\"}',
                        registry_context_json='{\"slot\":0,\"prompt_layout\":{\"mode\":\"rebuilt\"}}'
                  WHERE attempt_id=?1",
                rusqlite::params![sent.attempt_id, now_ms()],
            )
            .unwrap();
        connection
            .execute(
                "UPDATE consult SET phase='failed', terminal_reason='canceled', updated_at=?2 WHERE consult_id=?1",
                rusqlite::params![sent.consult_id, now_ms()],
            )
            .unwrap();
        // The seat's send reached Broca and started this run.
        assert!(rt
            .store
            .record_attempt_broca_receipt(
                &sent.attempt_id,
                &sent.send_id,
                &json!({"state": "active", "run_id": "late-run"}).to_string(),
                None,
            )
            .unwrap());
        let output = rt
            .core_ctx
            .project_root
            .join(".cortexkit/prefrontal/task-outputs")
            .join(format!("consult-{}.md", sent.consult_id));
        std::fs::create_dir_all(output.parent().unwrap()).unwrap();
        std::fs::write(&output, "# Consult report\n").unwrap();
        let run_result = json!({
            "state": "completed", "run_id": "late-run",
            "structured_output": structured_output,
            "final_message": {"ordinal": 0, "mid": "final", "text": final_text}
        });
        let broca =
            crate::runtime_tests::runner::llm_runner_consumer_ephemeral_route::ScriptedBroca::new(
                Arc::new(move |_, request| {
                    let run_result = run_result.clone();
                    Box::pin(async move {
                        match request["method"].as_str().unwrap_or_default() {
                            "run.result" => Ok(run_result),
                            other => Err(json!({"code": "unexpected_method", "message": other})),
                        }
                    })
                }),
            );
        assert_eq!(
            rt.store
                .list_late_verdict_recovery_candidates(now_ms(), 4)
                .unwrap()
                .len(),
            1,
            "the dead seat is a late-verdict candidate"
        );
        let attempt = rt.store.get_llm_attempt(&sent.attempt_id).unwrap().unwrap();

        rt.campaign
            .recover_late_verdict(rt.campaign_ports(), &broca.consumer(), &attempt, now_ms())
            .await;

        let methods: Vec<Value> = broca
            .calls
            .lock()
            .unwrap()
            .iter()
            .map(|(_, _, request)| request["method"].clone())
            .collect();
        assert!(
            methods.contains(&json!("run.result")),
            "the probe reads the seat's own run: {methods:?}"
        );
        let settled = rt.store.get_llm_attempt(&sent.attempt_id).unwrap().unwrap();
        assert_eq!(
            std::fs::read_to_string(&output).unwrap(),
            "# Consult report\n"
        );
        let prefix = format!("consult-{}-late-", sent.consult_id);
        let late = std::fs::read_dir(output.parent().unwrap())
            .unwrap()
            .map(|entry| entry.unwrap())
            .find(|entry| entry.file_name().to_string_lossy().starts_with(&prefix))
            .map(|entry| std::fs::read_to_string(entry.path()).unwrap());
        (settled.late_recovery_status, late.unwrap_or_default())
    }

    #[tokio::test]
    async fn late_verdict_recovery_reads_a_submit_tool_seat_verdict() {
        let (status, report) = probe_late_verdict(
            json!({
                "mode": "submit_tool", "enforcement": "enforced", "validation": "passed",
                "value": serde_json::from_str::<Value>(&submit_recovery_verdict()).unwrap()
            }),
            "I submitted my verdict as final.",
        )
        .await;
        assert_eq!(status.as_deref(), Some("recovered"));
        assert!(report.contains("The recovery verdict found no blocking issues."));
    }

    #[tokio::test]
    async fn late_verdict_recovery_does_not_replace_an_invalid_submission_with_final_text() {
        let (status, report) = probe_late_verdict(
            json!({
                "mode": "submit_tool", "enforcement": "enforced", "validation": "failed",
                "value": {"claims": []}
            }),
            &submit_recovery_verdict(),
        )
        .await;
        assert_eq!(status.as_deref(), Some("no_verdict"));
        assert_eq!(report, "");
    }

    #[tokio::test]
    async fn late_verdict_recovery_uses_final_text_without_a_submission() {
        let verdict = submit_recovery_verdict();
        for structured_output in [
            Value::Null,
            json!({
                "mode": "submit_tool", "enforcement": "enforced", "validation": "absent"
            }),
        ] {
            let (status, report) = probe_late_verdict(structured_output, &verdict).await;
            assert_eq!(status.as_deref(), Some("recovered"));
            assert!(report.contains("The recovery verdict found no blocking issues."));
        }
    }

    #[tokio::test]
    async fn submit_tool_absent_athena_recovers_valid_verdict() {
        let (rt, sent) = submit_recovery_seat();
        script_submit_recovery_run(
            &rt,
            "first",
            "submit_tool",
            "absent",
            "I submitted my verdict as final.",
            None,
        );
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
        let nudged = rt.store.get_llm_attempt(&sent.attempt_id).unwrap().unwrap();
        assert_eq!(nudged.state, LlmAttemptState::Sent);
        let marker = attempt_reply_repair_marker(&nudged).expect("a durable nudge");
        assert_eq!(marker["originalRunId"], "first");
        assert_eq!(
            consult_attempt_row(&nudged, "root")["replyRepair"]["firstRefusal"]["code"],
            "submit_tool_absent"
        );
        let request = &marker["request"]["request"];
        assert_eq!(request["prompt"], "Your turn ended without calling submit_result, so no answer was recorded. Call submit_result now with your answer. Don't repeat your analysis.");
        assert!(
            request.get("tools").is_none(),
            "the existing tool plan is inherited"
        );
        let verdict: Value = serde_json::from_str(&submit_recovery_verdict()).unwrap();
        script_submit_recovery_run(
            &rt,
            "recovery",
            "submit_tool",
            "passed",
            "not JSON",
            Some(verdict.clone()),
        );
        assert!(
            rt.campaign
                .harvest_terminal_consult_attempt(
                    rt.owned_campaign_ports(),
                    &nudged,
                    &rt.core_ctx.project_root,
                    None,
                    now_ms()
                )
                .await
        );
        assert_eq!(
            rt.store
                .get_llm_attempt(&sent.attempt_id)
                .unwrap()
                .unwrap()
                .state,
            LlmAttemptState::Replied
        );
        let snapshot = rt
            .store
            .get_consult_snapshot(&sent.consult_id)
            .unwrap()
            .unwrap();
        assert_eq!(snapshot.member_verdicts.len(), 1);
        let recorded: Value =
            serde_json::from_str(&snapshot.member_verdicts[0].verdict_json).unwrap();
        assert_eq!(
            recorded["narrative"],
            "The recovery verdict found no blocking issues."
        );
        let runs = rt
            .store
            .list_observe_runs(None, 10, Some("oneshot"))
            .unwrap();
        let detail: Value = serde_json::from_str(
            &runs
                .iter()
                .find(|row| row.run_key == "recovery")
                .unwrap()
                .detail_json,
        )
        .unwrap();
        assert_eq!(
            detail["structuredOutput"]["replyRepair"]["sendId"],
            marker["sendId"]
        );
    }

    #[tokio::test]
    async fn submit_tool_absent_twice_falls_back_to_text_once() {
        let (rt, sent) = submit_recovery_seat();
        script_submit_recovery_run(&rt, "first", "submit_tool", "absent", "No tool call.", None);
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
        let nudged = rt.store.get_llm_attempt(&sent.attempt_id).unwrap().unwrap();
        let marker = attempt_reply_repair_marker(&nudged).expect("one nudge");
        script_submit_recovery_run(
            &rt,
            "recovery",
            "submit_tool",
            "absent",
            &submit_recovery_verdict(),
            None,
        );
        assert!(
            rt.campaign
                .harvest_terminal_consult_attempt(
                    rt.owned_campaign_ports(),
                    &nudged,
                    &rt.core_ctx.project_root,
                    None,
                    now_ms()
                )
                .await
        );
        let replied = rt.store.get_llm_attempt(&sent.attempt_id).unwrap().unwrap();
        assert_eq!(replied.state, LlmAttemptState::Replied);
        let final_marker = attempt_reply_repair_marker(&replied).unwrap();
        assert_eq!(final_marker["sendId"], marker["sendId"]);
        assert_eq!(final_marker["secondRefusal"]["code"], "submit_tool_absent");
    }

    #[tokio::test]
    async fn submit_tool_valid_first_submission_does_not_nudge() {
        let (rt, sent) = submit_recovery_seat();
        script_submit_recovery_run(
            &rt,
            "first",
            "submit_tool",
            "passed",
            "not JSON",
            Some(serde_json::from_str(&submit_recovery_verdict()).unwrap()),
        );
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
        let replied = rt.store.get_llm_attempt(&sent.attempt_id).unwrap().unwrap();
        assert_eq!(replied.state, LlmAttemptState::Replied);
        assert!(attempt_reply_repair_marker(&replied).is_none());
    }

    #[tokio::test]
    async fn completed_verdict_seat_reads_only_the_round_watermark_and_evidence_statuses() {
        use prefrontal_campaign::consult::runtime::normalize_member_verdict;
        use prefrontal_campaign::spec::runtime::evidence_statuses;

        let (rt, sent) = submit_recovery_seat();
        let conn = rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap();
        let now = now_ms();
        let body = json!({"text":"e".repeat(256 * 1024)}).to_string();
        for (seq, id) in (1_i64..).zip(["old", "visible", "current", "too-new"]) {
            conn.execute("INSERT INTO consult_evidence(consult_id, unit_id, unit_seq, kind, unit_json, producer_key, source_fingerprint, created_at)
                VALUES (?1,?2,?3,'snippet',?4,'test',?2,?5)", rusqlite::params![sent.consult_id, id, seq, body, now]).unwrap();
        }
        conn.execute("UPDATE consult_evidence SET superseded_by = CASE unit_id WHEN 'old' THEN 'visible' WHEN 'visible' THEN 'too-new' END
            WHERE consult_id=?1 AND unit_id IN ('old','visible')", [&sent.consult_id]).unwrap();
        conn.execute(
            "UPDATE panel_round SET evidence_watermark=3 WHERE consult_id=?1 AND round=0",
            [&sent.consult_id],
        )
        .unwrap();
        conn.execute("INSERT INTO panel_round(consult_id,round,panel_json,runner_up_json,admission_snapshot_ref,evidence_watermark,created_at)
            SELECT consult_id,1,panel_json,runner_up_json,admission_snapshot_ref,4,created_at FROM panel_round WHERE consult_id=?1 AND round=0", [&sent.consult_id]).unwrap();
        let rounds = rt.store.list_panel_rounds(&sent.consult_id).unwrap();
        for round in [0, 1, 2] {
            assert_eq!(
                rt.store
                    .panel_round_evidence_watermark(&sent.consult_id, round)
                    .unwrap(),
                rounds
                    .iter()
                    .find(|row| row.round == round)
                    .map(|row| row.evidence_watermark)
            );
        }
        let statuses = |basis| {
            evidence_statuses(
                &rt.store
                    .list_consult_evidence(&sent.consult_id, Some(basis))
                    .unwrap(),
            )
        };
        assert_eq!(
            rt.store
                .list_consult_evidence_statuses(&sent.consult_id, 3)
                .unwrap(),
            statuses(3)
        );
        assert_eq!(
            rt.store
                .list_consult_evidence_statuses(&sent.consult_id, 4)
                .unwrap(),
            statuses(4)
        );
        let mut reply: Value = serde_json::from_str(&submit_recovery_verdict()).unwrap();
        reply["claims"] = json!([{"id":"claim-a","statement":"An evidence-backed claim","stance":"support",
            "confidence":0.9,"evidence_refs":["old","visible","current","too-new"]}]);
        let (expected_verdict, expected_flags) =
            normalize_member_verdict(reply.clone(), &sent, 3, &statuses(3), false).unwrap();
        assert!(
            expected_flags.contains("old") && expected_flags.contains("too-new"),
            "{expected_flags}"
        );
        script_submit_recovery_run(
            &rt,
            "verdict-basis",
            "final_text",
            "absent",
            &reply.to_string(),
            None,
        );

        let before = rt.store.verdict_basis_reads_for_test();
        let history_before = rt.store.panel_round_history_reads_for_test();
        assert!(
            rt.campaign
                .harvest_terminal_consult_attempt(
                    rt.owned_campaign_ports(),
                    &sent,
                    &rt.core_ctx.project_root,
                    None,
                    now
                )
                .await
        );
        let after = rt.store.verdict_basis_reads_for_test();
        assert_eq!(
            [
                after[0] - before[0],
                after[1] - before[1],
                after[2] - before[2]
            ],
            [2, 2, 0],
            "repair precheck and harvest each use one projected read of the round and package"
        );
        assert_eq!(
            rt.store.panel_round_history_reads_for_test(),
            history_before
        );
        let snapshot = rt
            .store
            .get_consult_snapshot(&sent.consult_id)
            .unwrap()
            .unwrap();
        assert_eq!(snapshot.member_verdicts.len(), 1);
        let recorded = &snapshot.member_verdicts[0];
        assert_eq!(
            serde_json::from_str::<Value>(&recorded.verdict_json).unwrap(),
            expected_verdict
        );
        assert_eq!(recorded.ingest_flags_json, expected_flags);
    }

    #[tokio::test]
    async fn reply_repair_invalid_submission_includes_errors_and_uses_corrected_value() {
        let (rt, sent) = submit_recovery_seat();
        script_submit_recovery_run(
            &rt,
            "first",
            "submit_tool",
            "failed",
            &submit_recovery_verdict(),
            Some(json!({})),
        );
        rt.campaign
            .consult_probe_script
            .lock()
            .unwrap()
            .as_mut()
            .unwrap()
            .status
            .structured_output
            .as_mut()
            .unwrap()
            .errors = Some(vec!["#/narrative: required property is missing".into()]);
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
        let nudged = rt.store.get_llm_attempt(&sent.attempt_id).unwrap().unwrap();
        let marker = attempt_reply_repair_marker(&nudged).unwrap();
        let prompt = marker["request"]["request"]["prompt"].as_str().unwrap();
        assert!(prompt.starts_with("submit_result refused your answer: "));
        assert!(prompt.contains("#/narrative: required property is missing"));
        assert!(prompt.ends_with(
            "Call submit_result again with the corrected answer. Don't repeat your analysis."
        ));
        script_submit_recovery_run(
            &rt,
            "repair",
            "submit_tool",
            "passed",
            "not JSON",
            Some(serde_json::from_str(&submit_recovery_verdict()).unwrap()),
        );
        assert!(
            rt.campaign
                .harvest_terminal_consult_attempt(
                    rt.owned_campaign_ports(),
                    &nudged,
                    &rt.core_ctx.project_root,
                    None,
                    now_ms()
                )
                .await
        );
        assert_eq!(
            rt.store
                .get_llm_attempt(&sent.attempt_id)
                .unwrap()
                .unwrap()
                .state,
            LlmAttemptState::Replied
        );
    }

    #[tokio::test]
    async fn reply_repair_second_invalid_submission_falls_through_with_both_refusals() {
        let (rt, sent) = submit_recovery_seat();
        script_submit_recovery_run(
            &rt,
            "first",
            "submit_tool",
            "failed",
            "bad first",
            Some(json!({"first":true})),
        );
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
        let nudged = rt.store.get_llm_attempt(&sent.attempt_id).unwrap().unwrap();
        script_submit_recovery_run(
            &rt,
            "repair",
            "submit_tool",
            "failed",
            "bad second",
            Some(json!({"second":true})),
        );
        rt.campaign
            .harvest_terminal_consult_attempt(
                rt.owned_campaign_ports(),
                &nudged,
                &rt.core_ctx.project_root,
                None,
                now_ms(),
            )
            .await;
        let failed = rt.store.get_llm_attempt(&sent.attempt_id).unwrap().unwrap();
        assert_eq!(failed.state, LlmAttemptState::Failed);
        let error: Value = serde_json::from_str(failed.error_json.as_deref().unwrap()).unwrap();
        assert_eq!(
            error["replyRepair"]["firstRefusal"]["code"],
            "structured_output_invalid"
        );
        assert_eq!(
            error["replyRepair"]["secondRefusal"]["code"],
            "structured_output_invalid"
        );
        assert_eq!(failed.rejected_text.as_deref(), Some("{\"second\":true}"));
        assert_eq!(
            attempt_reply_repair_marker(&failed).unwrap()["sendId"],
            attempt_reply_repair_marker(&nudged).unwrap()["sendId"]
        );
    }

    #[tokio::test]
    async fn reply_repair_member_text_refusals_use_corrected_verdict_and_spec_reply() {
        for kind in [ConsultKind::Verdict, ConsultKind::Spec] {
            let (rt, sent) = submit_recovery_seat_kind(kind);
            script_submit_recovery_run(&rt, "first", "final_text", "absent", "{}", None);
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
            let nudged = rt.store.get_llm_attempt(&sent.attempt_id).unwrap().unwrap();
            assert_eq!(nudged.state, LlmAttemptState::Sent);
            assert!(
                attempt_reply_repair_marker(&nudged).unwrap()["request"]["request"]["prompt"]
                    .as_str()
                    .unwrap()
                    .starts_with("Your answer couldn't be used: ")
            );
            let corrected = if kind == ConsultKind::Spec {
                json!({"schema":SPEC_MEMBER_REPLY_SCHEMA_V1,"findings":[],"summary":"Repaired spec review."}).to_string()
            } else {
                submit_recovery_verdict()
            };
            script_submit_recovery_run(&rt, "repair", "final_text", "absent", &corrected, None);
            assert!(
                rt.campaign
                    .harvest_terminal_consult_attempt(
                        rt.owned_campaign_ports(),
                        &nudged,
                        &rt.core_ctx.project_root,
                        None,
                        now_ms()
                    )
                    .await
            );
            assert_eq!(
                rt.store
                    .get_llm_attempt(&sent.attempt_id)
                    .unwrap()
                    .unwrap()
                    .state,
                LlmAttemptState::Replied
            );
            if kind == ConsultKind::Spec {
                let snapshot = rt
                    .store
                    .get_consult_snapshot(&sent.consult_id)
                    .unwrap()
                    .unwrap();
                assert_eq!(
                    serde_json::from_str::<Value>(&snapshot.member_verdicts[0].verdict_json)
                        .unwrap()["summary"],
                    "Repaired spec review."
                );
            }
        }
    }

    #[tokio::test]
    async fn reply_repair_athena_synthesizer_uses_corrected_narrative() {
        let rt = runtime();
        let mut consult = create_runtime_consult(&rt, "ct_synthesis_repair", &[]);
        rusqlite::Connection::open(&rt.core_ctx.sqlite_path)
            .unwrap()
            .execute(
                "UPDATE consult SET phase='synthesize',phase_epoch=4 WHERE consult_id=?1",
                [&consult.consult_id],
            )
            .unwrap();
        consult.phase = ConsultPhase::Synthesize.into();
        consult.phase_epoch = 4;
        let prepared = rt
            .campaign
            .prepare_consult_attempt(
                rt.owned_campaign_ports(),
                &consult,
                ConsultPhase::Synthesize,
                -1,
                "aggregator",
                1,
                "mock/model",
                json!({}),
                "synthesize".into(),
                None,
                json!([]),
                None,
                Some("{}".into()),
            )
            .unwrap();
        let FenceOutcome::Applied(sent) = rt
            .store
            .transition_llm_attempt(
                &prepared.attempt_id,
                prefrontal_core::consult::AttemptTrigger::SendAcknowledged,
                now_ms(),
            )
            .unwrap()
        else {
            panic!("sent")
        };
        script_submit_recovery_run(
            &rt,
            "first",
            "final_text",
            "absent",
            "I finished my synthesis.",
            None,
        );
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
        let nudged = rt.store.get_llm_attempt(&sent.attempt_id).unwrap().unwrap();
        assert_eq!(nudged.state, LlmAttemptState::Sent);
        script_submit_recovery_run(
            &rt,
            "repair",
            "final_text",
            "absent",
            r#"{"narrative":"The corrected synthesis.","recommendation":[]}"#,
            None,
        );
        assert!(
            rt.campaign
                .harvest_terminal_consult_attempt(
                    rt.owned_campaign_ports(),
                    &nudged,
                    &rt.core_ctx.project_root,
                    None,
                    now_ms()
                )
                .await
        );
        let result = rt
            .store
            .get_consult_snapshot(&sent.consult_id)
            .unwrap()
            .unwrap()
            .synthesis_result
            .unwrap();
        assert_eq!(
            serde_json::from_str::<Value>(&result.result_json).unwrap()["narrative"],
            "The corrected synthesis."
        );
    }

    #[tokio::test]
    async fn reply_repair_gather_and_merge_evidence_publish_corrected_output() {
        for phase in [ConsultPhase::Gather, ConsultPhase::Merge] {
            let rt = runtime();
            let mut consult = create_runtime_consult(&rt, "ct_evidence_repair", &[]);
            let now = now_ms();
            let (round, subject) = if phase == ConsultPhase::Merge {
                rt.store
                    .enter_fanout(
                        ConsultPhase::Classify,
                        consult.phase_epoch,
                        &PanelRoundInput {
                            consult_id: consult.consult_id.clone(),
                            round: 0,
                            panel_json: "[]".into(),
                            runner_up_json: "[]".into(),
                            admission_snapshot_ref: "test".into(),
                            shortfall_json: None,
                            selection_meta_json: None,
                        },
                        now,
                    )
                    .unwrap();
                let request = ResolvedRequest {
                    key: "repair-evidence".into(),
                    kind: ResolvedRequestKind::Search {
                        path_filter: None,
                        offset: 0,
                        lane: "code".into(),
                        query: "evidence".into(),
                    },
                    contributions: vec![],
                };
                rt.store
                    .enter_merge(
                        ConsultPhase::Fanout,
                        consult.phase_epoch + 1,
                        &MergeRoundInput {
                            consult_id: consult.consult_id.clone(),
                            round: 0,
                            resolved_requests_json: serde_json::to_string(&vec![request]).unwrap(),
                            budget_json: "{}".into(),
                            requests: vec![RequestExecutionInput {
                                request_key: "repair-evidence".into(),
                                kind: RequestKind::Interpretive,
                            }],
                        },
                        now,
                    )
                    .unwrap();
                consult = rt.store.get_consult(&consult.consult_id).unwrap().unwrap();
                (0, "repair-evidence")
            } else {
                rusqlite::Connection::open(&rt.core_ctx.sqlite_path)
                    .unwrap()
                    .execute(
                        "UPDATE consult SET phase='gather',phase_epoch=1 WHERE consult_id=?1",
                        [&consult.consult_id],
                    )
                    .unwrap();
                consult.phase = ConsultPhase::Gather.into();
                consult.phase_epoch = 1;
                (-1, "gather")
            };
            let context = serde_json::to_string(&ConsultGatherRegistryContext {
                excluded_prefixes: Vec::new(),
                frozen_excerpts: Vec::new(),
                git_head: Some("repair-head".into()),
                gather_root: Some(rt.core_ctx.project_root.clone()),
                allowed_source_tools: None,
                max_package_tokens: None,
            })
            .unwrap();
            let prepared = rt
                .campaign
                .prepare_consult_attempt(
                    rt.owned_campaign_ports(),
                    &consult,
                    phase,
                    round,
                    subject,
                    1,
                    "mock/model",
                    json!({}),
                    "gather".into(),
                    None,
                    json!([]),
                    None,
                    Some(context),
                )
                .unwrap();
            let FenceOutcome::Applied(sent) = rt
                .store
                .transition_llm_attempt(
                    &prepared.attempt_id,
                    prefrontal_core::consult::AttemptTrigger::SendAcknowledged,
                    now,
                )
                .unwrap()
            else {
                panic!("sent")
            };
            script_submit_recovery_run(
                &rt,
                "first",
                "final_text",
                "absent",
                "I finished reading the repository.",
                None,
            );
            assert!(
                rt.campaign
                    .harvest_terminal_consult_attempt(
                        rt.owned_campaign_ports(),
                        &sent,
                        &rt.core_ctx.project_root,
                        None,
                        now
                    )
                    .await
            );
            let nudged = rt.store.get_llm_attempt(&sent.attempt_id).unwrap().unwrap();
            assert_eq!(nudged.state, LlmAttemptState::Sent);
            assert!(attempt_reply_repair_marker(&nudged).is_some());
            script_submit_recovery_run(
                &rt,
                "repair",
                "final_text",
                "absent",
                r#"{"interpretation":"The corrected evidence interpretation.","snippets":[],"omissions":[{"id":"repair-omission","what":"Unread evidence","why":"budget","detail":"The corrected evidence omission."}]}"#,
                None,
            );
            assert!(
                rt.campaign
                    .harvest_terminal_consult_attempt(
                        rt.owned_campaign_ports(),
                        &nudged,
                        &rt.core_ctx.project_root,
                        None,
                        now + 1
                    )
                    .await
            );
            assert_eq!(
                rt.store
                    .get_llm_attempt(&sent.attempt_id)
                    .unwrap()
                    .unwrap()
                    .state,
                LlmAttemptState::Replied
            );
            let evidence = rt
                .store
                .list_consult_evidence(&sent.consult_id, None)
                .unwrap();
            assert!(evidence
                .iter()
                .any(|row| row.unit_json.contains("The corrected evidence omission.")));
        }
    }

    #[tokio::test]
    async fn reply_repair_gather_reads_repair_run_result_not_original_transcript() {
        let rt = runtime();
        let now = now_ms();
        let consult = create_runtime_consult(&rt, "ct_bound_gather_repair", &[]);
        rt.store
            .transition_consult(
                &consult.consult_id,
                ConsultPhase::Classify,
                consult.phase_epoch,
                ConsultPhase::Gather,
                -1,
                now,
            )
            .unwrap();
        let consult = rt.store.get_consult(&consult.consult_id).unwrap().unwrap();
        let context = serde_json::to_string(&ConsultGatherRegistryContext {
            excluded_prefixes: Vec::new(),
            frozen_excerpts: Vec::new(),
            git_head: Some("head".into()),
            gather_root: Some(rt.core_ctx.project_root.clone()),
            allowed_source_tools: None,
            max_package_tokens: None,
        })
        .unwrap();
        let prepared = rt
            .campaign
            .prepare_consult_attempt(
                rt.owned_campaign_ports(),
                &consult,
                ConsultPhase::Gather,
                -1,
                "gather",
                1,
                "mock/model",
                json!({}),
                "gather".into(),
                None,
                json!([]),
                None,
                Some(context),
            )
            .unwrap();
        let FenceOutcome::Applied(sent) = rt
            .store
            .transition_llm_attempt(
                &prepared.attempt_id,
                prefrontal_core::consult::AttemptTrigger::SendAcknowledged,
                now,
            )
            .unwrap()
        else {
            panic!("sent")
        };
        script_submit_recovery_run(
            &rt,
            "first",
            "final_text",
            "absent",
            "I finished gathering.",
            None,
        );
        assert!(
            rt.campaign
                .harvest_terminal_consult_attempt(
                    rt.owned_campaign_ports(),
                    &sent,
                    &rt.core_ctx.project_root,
                    None,
                    now
                )
                .await
        );
        let broca =
            crate::runtime_tests::runner::llm_runner_consumer_ephemeral_route::ScriptedBroca::new(
                Arc::new(|_, request| {
                    Box::pin(async move {
                        match request["method"].as_str().unwrap() {
                "session.send"=>Ok(json!({"state":"active","run_id":"repair-gather-run"})),
                "run.status"=>Ok(json!({"state":"completed","run_id":"repair-gather-run"})),
                "run.result"=>{
                    assert_eq!(request["params"]["run_id"],"repair-gather-run");
                    Ok(json!({"state":"completed","run_id":"repair-gather-run","final_message":{"ordinal":0,"mid":"repair-final","text":r#"{"interpretation":"The bound repair result.","snippets":[]}"#}}))
                }
                other=>panic!("a repair must read its own run, not the earlier transcript: {other}"),
            }
                    })
                }),
            );
        let (restarted, _) = restarted_spare_runtime(&rt);
        assert!(
            restarted
                .campaign
                .harvest_terminal_consult_attempt(
                    restarted.owned_campaign_ports(),
                    &sent,
                    &rt.core_ctx.project_root,
                    Some(&broca.consumer()),
                    now + 1
                )
                .await
        );
        assert_eq!(
            rt.store
                .get_llm_attempt(&sent.attempt_id)
                .unwrap()
                .unwrap()
                .state,
            LlmAttemptState::Replied
        );
        assert!(rt
            .store
            .list_consult_evidence(&sent.consult_id, None)
            .unwrap()
            .iter()
            .any(|row| row.unit_json.contains("The bound repair result.")));
    }

    #[tokio::test]
    async fn reply_repair_preserves_provider_refusal_and_output_limit_paths() {
        for reason in ["content_filter", "length"] {
            let (rt, sent) = submit_recovery_seat();
            script_submit_recovery_run(&rt, "first", "submit_tool", "absent", "No answer.", None);
            rt.campaign
                .consult_probe_script
                .lock()
                .unwrap()
                .as_mut()
                .unwrap()
                .status
                .final_step_finish_reason = Some(reason.into());
            rt.campaign
                .harvest_terminal_consult_attempt(
                    rt.owned_campaign_ports(),
                    &sent,
                    &rt.core_ctx.project_root,
                    None,
                    now_ms(),
                )
                .await;
            assert!(attempt_reply_repair_marker(
                &rt.store.get_llm_attempt(&sent.attempt_id).unwrap().unwrap()
            )
            .is_none());
        }
    }

    #[test]
    fn reply_repair_prompts_bound_decoder_errors_without_cutting_utf8() {
        let detail = "é".repeat(2000);
        let refusal = ReplyRepairRefusal {
            kind: ReplyRepairKind::InvalidSubmission,
            code: "invalid",
            detail,
        };
        let prompt = refusal.prompt();
        assert_eq!(prompt.matches('é').count(), 960);
        assert!(prompt.ends_with("Don't repeat your analysis."));
    }

    #[tokio::test]
    async fn reply_repair_unknown_send_dispatches_once_and_harvests_after_restart() {
        for kind in [ConsultKind::Verdict, ConsultKind::Spec] {
            for (restart_before_dispatch, lose_receipt) in
                [(false, false), (true, false), (false, true)]
            {
                let (rt, sent) = submit_recovery_seat_kind(kind);
                let repair_id = format!("{}-reply-repair", sent.send_id);
                let corrected = if kind == ConsultKind::Spec {
                    json!({"schema":SPEC_MEMBER_REPLY_SCHEMA_V1,"findings":[],"summary":"Repaired spec review."})
                } else {
                    serde_json::from_str::<Value>(&submit_recovery_verdict()).unwrap()
                };
                let admitted = Arc::new(std::sync::atomic::AtomicBool::new(false));
                let ready_to_start = Arc::new(std::sync::atomic::AtomicBool::new(false));
                let probes = Arc::new(std::sync::atomic::AtomicUsize::new(0));
                let broca = crate::runtime_tests::runner::llm_runner_consumer_ephemeral_route::ScriptedBroca::new(Arc::new({
                    let admitted = admitted.clone(); let probes = probes.clone();
                    let ready_to_start = ready_to_start.clone();
                    let repair_id = repair_id.clone(); let corrected = corrected.clone();
                    let session_id = sent.session_id.clone();
                    move |session, request| {
                        let admitted = admitted.clone(); let probes = probes.clone();
                        let ready_to_start = ready_to_start.clone();
                        let repair_id = repair_id.clone(); let corrected = corrected.clone();
                        let session_id = session_id.clone();
                        Box::pin(async move {
                            assert_eq!(session, format!("alfonso:{session_id}"), "repair stays in the original session");
                            let params = &request["params"];
                            match request["method"].as_str().unwrap() {
                                "session.baseline" => Ok(json!({"state":"ready","baseline":{}})),
                                cortexkit_role_llm_runner::ops::SESSION_SEND_STATUS => {
                                    assert_eq!(params["send_id"], repair_id);
                                    if !admitted.load(Ordering::SeqCst) {
                                        Err(json!({"code":"unknown_send","message":"send_id is not known"}))
                                    } else if !ready_to_start.load(Ordering::SeqCst) {
                                        Ok(json!({"state":"pending","submission_id":"sub-repair-run"}))
                                    } else {
                                        Ok(json!({"state":"active","run_id":"repair-run","delivered":{"as":"turn","ref":"repair-run"}}))
                                    }
                                }
                                "session.send" => {
                                    assert_eq!(params["send_id"], repair_id);
                                    assert!(!admitted.swap(true, Ordering::SeqCst), "one repair dispatch only");
                                    for key in ["plan", "tools", "system"] {
                                        assert!(params.get(key).is_none(), "inherit the same plan: {key}");
                                    }
                                    if !restart_before_dispatch {
                                        assert_eq!(params["delivery"], json!(["idle_start"]));
                                    }
                                    Ok(json!({"state":"pending","submission_id":"sub-repair-run"}))
                                }
                                "run.status" => {
                                    let active = params["run_id"] == "repair-run" && probes.fetch_add(1, Ordering::SeqCst) == 0;
                                    Ok(json!({"state":if active {"active"} else {"completed"},"run_id":params["run_id"],"finish":{"reason":"stop"}}))
                                }
                                "run.result" => {
                                    let original = params["run_id"] == "original-run";
                                    assert!(original || params["run_id"] == "repair-run");
                                    let report = if original {
                                        json!({"mode":"submit_tool","enforcement":"enforced","validation":"absent"})
                                    } else {
                                        json!({"mode":"submit_tool","enforcement":"enforced","validation":"passed","value":corrected})
                                    };
                                    Ok(json!({"state":"completed","run_id":params["run_id"],"structured_output":report,
                                        "final_message":{"ordinal":0,"mid":"final","text":"not a usable member answer"}}))
                                }
                                other => panic!("repair must not retract, cancel, or replace: {other}: {request}"),
                            }
                        })
                    }
                }));
                *broca.description.lock().unwrap() = json!({"majors":[{"version":"llm-runner/v1"}],"capabilities":["send_status","delivery_order"]});
                rt.store
                    .record_attempt_broca_receipt(
                        &sent.attempt_id,
                        &sent.send_id,
                        &json!({"state":"active","run_id":"original-run"}).to_string(),
                        None,
                    )
                    .unwrap();
                if restart_before_dispatch {
                    // Persist the claim with no consumer, then discard all runtime state.
                    script_submit_recovery_run(
                        &rt,
                        "original-run",
                        "submit_tool",
                        "absent",
                        "No tool call.",
                        None,
                    );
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
                } else {
                    *rt.campaign.consult_probe_script.lock().unwrap() = None;
                    assert!(
                        rt.campaign
                            .harvest_terminal_consult_attempt(
                                rt.owned_campaign_ports(),
                                &sent,
                                &rt.core_ctx.project_root,
                                Some(&broca.consumer()),
                                now_ms()
                            )
                            .await
                    );
                }
                let claimed = rt.store.get_llm_attempt(&sent.attempt_id).unwrap().unwrap();
                assert_eq!(claimed.state, LlmAttemptState::Sent);
                let marker = attempt_reply_repair_marker(&claimed).unwrap();
                assert_eq!(marker["sendId"], repair_id);
                assert_eq!(admitted.load(Ordering::SeqCst), !restart_before_dispatch);
                let saved_request = marker["request"]["request"].clone();
                if lose_receipt {
                    // Model a crash after Broca admitted the send but before core saved its receipt.
                    rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap().execute(
                        "UPDATE llm_attempt SET registry_context_json=json_remove(registry_context_json,'$.replyRepair.receipt') WHERE attempt_id=?1",
                        [&sent.attempt_id],
                    ).unwrap();
                }
                let claimed = rt.store.get_llm_attempt(&sent.attempt_id).unwrap().unwrap();
                let (restarted, _) = restarted_spare_runtime(&rt);
                restarted
                    .work
                    .set_llm_runner_consumer_for_test(broca.consumer());
                restarted
                    .campaign
                    .drive_due_consult_attempt(restarted.owned_campaign_ports(), &claimed, now_ms())
                    .await;
                let running = rt.store.get_llm_attempt(&sent.attempt_id).unwrap().unwrap();
                assert_eq!(running.state, LlmAttemptState::Sent);
                assert_eq!(running.cancel_requested_at, None);
                assert_eq!(
                    attempt_reply_repair_marker(&running).unwrap()["receipt"]["state"],
                    "pending"
                );
                ready_to_start.store(true, Ordering::SeqCst);
                restarted
                    .campaign
                    .drive_due_consult_attempt(restarted.owned_campaign_ports(), &running, now_ms())
                    .await;
                let running = rt.store.get_llm_attempt(&sent.attempt_id).unwrap().unwrap();
                assert_eq!(running.state, LlmAttemptState::Sent);
                assert_eq!(
                    attempt_reply_repair_marker(&running).unwrap()["receipt"]["run_id"],
                    "repair-run"
                );
                restarted
                    .campaign
                    .drive_due_consult_attempt(restarted.owned_campaign_ports(), &running, now_ms())
                    .await;
                let replied = rt.store.get_llm_attempt(&sent.attempt_id).unwrap().unwrap();
                assert_eq!(replied.state, LlmAttemptState::Replied);
                assert_eq!(replied.cancel_requested_at, None);
                let snapshot = rt
                    .store
                    .get_consult_snapshot(&sent.consult_id)
                    .unwrap()
                    .unwrap();
                assert_eq!(snapshot.attempts.len(), 1, "no replacement attempt");
                assert_eq!(snapshot.member_verdicts.len(), 1);
                let harvested: Value =
                    serde_json::from_str(&snapshot.member_verdicts[0].verdict_json).unwrap();
                for (key, value) in corrected.as_object().unwrap() {
                    assert_eq!(&harvested[key], value, "harvested repair field {key}");
                }
                assert!(!restarted
                    .campaign
                    .repair_consult_reply(
                        restarted.campaign_ports(),
                        &replied,
                        &rt.core_ctx.project_root,
                        Some(&broca.consumer()),
                        "repair-run",
                        None,
                        &ReplyRepairRefusal::text("invalid", "No second repair"),
                        now_ms()
                    )
                    .await
                    .unwrap());
                let calls = broca.calls.lock().unwrap();
                let sends: Vec<_> = calls
                    .iter()
                    .filter(|(_, _, r)| r["method"] == "session.send")
                    .collect();
                assert_eq!(sends.len(), 1);
                assert_eq!(
                    sends[0].2["params"], saved_request,
                    "restart dispatches the immutable request"
                );
                assert!(calls.iter().any(|(_, _, r)| r["method"] == "run.status"
                    && r["params"]["run_id"] == "repair-run"));
                assert!(calls.iter().any(|(_, _, r)| r["method"] == "run.result"
                    && r["params"]["run_id"] == "repair-run"));
            }
        }
    }

    #[tokio::test]
    async fn reply_repair_unknown_delivery_is_not_replayed() {
        let (rt, sent) = submit_recovery_seat();
        script_submit_recovery_run(
            &rt,
            "original-run",
            "submit_tool",
            "absent",
            "No tool call.",
            None,
        );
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
        let broca =
            crate::runtime_tests::runner::llm_runner_consumer_ephemeral_route::ScriptedBroca::new(
                Arc::new(|_, request| {
                    Box::pin(async move {
                        assert_eq!(
                            request["method"],
                            cortexkit_role_llm_runner::ops::SESSION_SEND_STATUS
                        );
                        assert_eq!(
                            request["params"]["send_id"],
                            "send-submit-recovery-reply-repair"
                        );
                        Ok(
                            json!({"state":"active","run_id":"unconfirmed-run","delivered":{"as":"unknown"}}),
                        )
                    })
                }),
            );
        *broca.description.lock().unwrap() =
            json!({"majors":[{"version":"llm-runner/v1"}],"capabilities":["send_status"]});
        let (restarted, _) = restarted_spare_runtime(&rt);
        let response = restarted
            .campaign
            .follow_consult_attempt(
                restarted.campaign_ports(),
                &rt.core_ctx.project_root,
                &broca.consumer(),
                &sent,
            )
            .await
            .unwrap();
        assert!(matches!(
            response,
            crate::llm_runner_consumer::LlmRunnerSendResponse::Unknown
        ));
        let (restarted, _) = restarted_spare_runtime(&rt);
        let response = restarted
            .campaign
            .follow_consult_attempt(
                restarted.campaign_ports(),
                &rt.core_ctx.project_root,
                &broca.consumer(),
                &sent,
            )
            .await
            .unwrap();
        assert!(matches!(
            response,
            crate::llm_runner_consumer::LlmRunnerSendResponse::Unknown
        ));
        assert_eq!(
            broca
                .calls
                .lock()
                .unwrap()
                .iter()
                .filter(
                    |(_, _, r)| r["method"] == cortexkit_role_llm_runner::ops::SESSION_SEND_STATUS
                )
                .count(),
            2,
            "each start asks once what became of the send"
        );
    }

    #[tokio::test]
    async fn submit_tool_recovery_harvests_its_own_run_after_restart() {
        let (rt, sent) = submit_recovery_seat();
        let calls = Arc::new(std::sync::Mutex::new(Vec::<String>::new()));
        let broca =
            crate::runtime_tests::runner::llm_runner_consumer_ephemeral_route::ScriptedBroca::new(
                Arc::new({
                    let calls = calls.clone();
                    move |_, request| {
                        let calls = calls.clone();
                        Box::pin(async move {
                            let method = request["method"].as_str().unwrap();
                            let params = &request["params"];
                            match method {
                                "session.send" => {
                                    calls
                                        .lock()
                                        .unwrap()
                                        .push(params["send_id"].as_str().unwrap().into());
                                    assert!(params.get("tools").is_none());
                                    Ok(json!({"state":"active", "run_id":"recovery-run"}))
                                }
                                "run.status" => Ok(
                                    json!({"state":"completed", "run_id":params["run_id"], "finish":{"reason":"stop"}}),
                                ),
                                "run.result" => {
                                    let original = params["run_id"] == "original-run";
                                    let report = if original {
                                        json!({"mode":"submit_tool", "enforcement":"enforced", "validation":"absent"})
                                    } else {
                                        json!({"mode":"submit_tool", "enforcement":"enforced", "validation":"passed", "value":serde_json::from_str::<Value>(&submit_recovery_verdict()).unwrap()})
                                    };
                                    Ok(
                                        json!({"state":"completed", "run_id":params["run_id"], "structured_output":report,
                                "final_message":{"ordinal":0,"mid":"final", "text":"I submitted my verdict as final."},
                                "usage":{"input_tokens":if original {100} else {20}, "output_tokens":if original {50} else {10}}}),
                                    )
                                }
                                other => panic!("unexpected {other}: {request}"),
                            }
                        })
                    }
                }),
            );
        rt.store
            .record_attempt_broca_receipt(
                &sent.attempt_id,
                &sent.send_id,
                &json!({"state":"active", "run_id":"original-run"}).to_string(),
                None,
            )
            .unwrap();
        assert!(
            rt.campaign
                .harvest_terminal_consult_attempt(
                    rt.owned_campaign_ports(),
                    &sent,
                    &rt.core_ctx.project_root,
                    Some(&broca.consumer()),
                    now_ms()
                )
                .await
        );
        let nudged = rt.store.get_llm_attempt(&sent.attempt_id).unwrap().unwrap();
        assert_eq!(nudged.state, LlmAttemptState::Sent);
        let (restarted, _) = restarted_spare_runtime(&rt);
        assert!(
            restarted
                .campaign
                .harvest_terminal_consult_attempt(
                    restarted.owned_campaign_ports(),
                    &sent,
                    &rt.core_ctx.project_root,
                    Some(&broca.consumer()),
                    now_ms()
                )
                .await
        );
        let replied = rt.store.get_llm_attempt(&sent.attempt_id).unwrap().unwrap();
        assert_eq!(replied.state, LlmAttemptState::Replied);
        assert_eq!(
            *calls.lock().unwrap(),
            vec!["send-submit-recovery-reply-repair"]
        );
        let usage: Value = serde_json::from_str(replied.usage_json.as_deref().unwrap()).unwrap();
        assert_eq!(usage["input_tokens"], 120);
        assert_eq!(usage["output_tokens"], 60);
    }

    #[tokio::test]
    async fn submit_tool_recovery_restart_follows_saved_request_and_receipt() {
        let (rt, sent) = submit_recovery_seat();
        script_submit_recovery_run(&rt, "first", "submit_tool", "absent", "No tool call.", None);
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
        let nudged = rt.store.get_llm_attempt(&sent.attempt_id).unwrap().unwrap();
        let send_id = attempt_reply_repair_marker(&nudged).unwrap()["sendId"]
            .as_str()
            .unwrap()
            .to_owned();
        *rt.campaign.consult_probe_script.lock().unwrap() = None;
        let broca =
            crate::runtime_tests::runner::llm_runner_consumer_ephemeral_route::ScriptedBroca::new(
                Arc::new(move |_, request| {
                    let send_id = send_id.clone();
                    Box::pin(async move {
                        assert_eq!(request["method"], "session.send");
                        assert_eq!(request["params"]["send_id"], send_id);
                        Ok(json!({"state":"active", "run_id":"nudged-run"}))
                    })
                }),
            );
        let first = rt
            .campaign
            .follow_consult_attempt(
                rt.campaign_ports(),
                &rt.core_ctx.project_root,
                &broca.consumer(),
                &sent,
            )
            .await
            .unwrap();
        assert_eq!(first.run_id(), Some("nudged-run"));
        // Following the attempt after restart must not depend on state retained
        // by the previous runtime or Broca consumer.
        let (restarted, _) = restarted_spare_runtime(&rt);
        let second = restarted
            .campaign
            .follow_consult_attempt(
                restarted.campaign_ports(),
                &rt.core_ctx.project_root,
                &broca.consumer(),
                &sent,
            )
            .await
            .unwrap();
        assert_eq!(second.run_id(), Some("nudged-run"));
        assert_eq!(
            broca
                .calls
                .lock()
                .unwrap()
                .iter()
                .filter(|(_, _, r)| r["method"] == "session.send")
                .count(),
            1
        );
    }

    /// A verdict member reply that is JSON but not a member verdict must fail the
    /// attempt WITH the reason and the bytes recorded. A silent refusal here would end the
    /// consult with `panel_exhausted` and leave no trace of why, although Broca
    /// holds the complete replies.
    #[tokio::test]
    async fn verdict_member_reply_refusal_records_code_and_text() {
        let rt = runtime();
        let now = now_ms();
        let consult = create_runtime_consult(&rt, "ct_verdict_member_refusal", &[]);
        rt.store
            .enter_fanout(
                ConsultPhase::Classify,
                consult.phase_epoch,
                &PanelRoundInput {
                    consult_id: consult.consult_id.clone(),
                    round: 0,
                    panel_json: json!([{"routeKey": "mock/member", "promptParams": {}}])
                        .to_string(),
                    runner_up_json: "[]".to_owned(),
                    admission_snapshot_ref: "test-0".to_owned(),
                    shortfall_json: None,
                    selection_meta_json: None,
                },
                now,
            )
            .unwrap();
        let prepared = PrepareLlmAttemptInput {
            attempt_id: "attempt-verdict-member-refusal".to_owned(),
            consult_id: consult.consult_id.clone(),
            phase: ConsultPhase::Fanout,
            round: 0,
            subject_key: "slot0:mock/member".to_owned(),
            attempt_n: 1,
            input_evidence_watermark: 0,
            payload_digest: payload_digest("{}").unwrap(),
            send_payload_json: "{}".to_owned(),
            registry_context_json: None,
            session_id: "session-verdict-member-refusal".to_owned(),
            send_id: "send-verdict-member-refusal".to_owned(),
            next_action_at: now,
        };
        rt.store.prepare_llm_attempt(&prepared, now).unwrap();
        let sent = match rt
            .store
            .transition_llm_attempt(
                &prepared.attempt_id,
                prefrontal_core::consult::AttemptTrigger::SendAcknowledged,
                now,
            )
            .unwrap()
        {
            FenceOutcome::Applied(attempt) => attempt,
            FenceOutcome::Lost => panic!("fanout attempt should become sent"),
        };
        // JSON, complete, and not a member verdict: the shape that used to be read
        // and dropped without a word.
        let reply = r#"{"summary": "I reviewed the package and found nothing blocking."}"#;
        *rt.campaign.consult_probe_script.lock().unwrap() = Some(completed_probe_script(
            aggregator_reply_read_snapshot(reply, now),
        ));

        rt.campaign
            .drive_due_consult_attempt(rt.owned_campaign_ports(), &sent, now)
            .await;

        let settled = rt.store.get_llm_attempt(&sent.attempt_id).unwrap().unwrap();
        assert_eq!(settled.state, LlmAttemptState::Failed);
        assert_eq!(settled.rejected_text.as_deref(), Some(reply));
        assert!(
            settled
                .error_json
                .as_deref()
                .is_some_and(|error| error.contains("member_verdict_invalid_shape")),
            "{:?}",
            settled.error_json
        );
    }

    #[tokio::test]
    async fn spec_retry_after_settles_failed_run_and_delays_same_strike_retry() {
        let rt = runtime();
        let now = now_ms();
        let spec_id = "ct_provider_retry_after";
        seed_spec_merge_shape(&rt, spec_id, now);
        rt.campaign.consult.use_manual_drives_for_test();
        let other_ask = "already-open-campaign-ask";
        let input: prefrontal_core::ask::RecordAskInput = serde_json::from_value(json!({
            "requestID":other_ask, "recipientKind":"parent_session", "askerSessionID":spec_id,
            "taskID":spec_id, "parentSessionID":"parent", "question":"Other campaign decision?",
            "blocking":true, "askedAt":now - 1,
        }))
        .unwrap();
        AskStore::record(rt.store.as_ref(), &input).unwrap();
        let mut duplicate = input;
        duplicate.request_id = Some("other-ordinary-prose-ask".into());
        assert!(AskStore::record(rt.store.as_ref(), &duplicate).is_err());
        let prepared = prepare_spec_aggregator_attempt(&rt, spec_id, now, now);
        let mut sent = match rt
            .store
            .transition_llm_attempt(
                &prepared.attempt_id,
                prefrontal_core::consult::AttemptTrigger::SendAcknowledged,
                now,
            )
            .unwrap()
        {
            FenceOutcome::Applied(attempt) => attempt,
            FenceOutcome::Lost => panic!("spec attempt should become sent"),
        };
        sent.registry_context_json = route_metadata_json(
            sent.registry_context_json.clone(),
            "test-provider/test-model",
            Some("test-provider/account-1"),
            None,
            crate::routing_cooldown::DecisionSurface::Legacy,
            None,
        );
        // Harvest reloads the durable attempt, including route identity. Seed the
        // stored metadata as dispatch does, not only the caller's local copy.
        rusqlite::Connection::open(&rt.core_ctx.sqlite_path)
            .unwrap()
            .execute(
                "UPDATE llm_attempt SET registry_context_json=?2 WHERE attempt_id=?1",
                rusqlite::params![sent.attempt_id, sent.registry_context_json],
            )
            .unwrap();
        sent.send_payload_json.clear();
        let provider_error = json!({
            "class": "provider",
            "message": "rate limit",
            "status": 429,
            "retry_after_secs": 16_067.0,
            "provider_code": "rate_limit_error"
        });
        *rt.campaign.consult_probe_script.lock().unwrap() = Some(ConsultProbeScript {
            send_acknowledged: true,
            status: LlmRunnerStatusSnapshot {
                state: Some(LlmRunnerLineageRunState::Error),
                reason: Some("error".to_string()),
                error: Some(provider_error),
                usage: None,
                ..Default::default()
            },
            read: empty_aggregator_read_snapshot(LlmRunnerLineageRunState::Error),
        });

        for _ in 0..3 {
            rt.campaign
                .drive_due_consult_attempt(rt.owned_campaign_ports(), &sent, now)
                .await;
        }

        let snapshot = rt.store.get_consult_snapshot(spec_id).unwrap().unwrap();
        assert_eq!(snapshot.attempts.len(), 2);
        let failed = snapshot
            .attempts
            .iter()
            .find(|attempt| attempt.attempt_id == sent.attempt_id)
            .unwrap();
        assert_eq!(failed.state, LlmAttemptState::Failed);
        assert_eq!(failed.settled_at, Some(now));
        assert!(failed
            .error_json
            .as_deref()
            .unwrap()
            .contains("rate_limit_error"));
        assert!(
            attempt_reply_repair_marker(failed).is_none(),
            "a provider failure is not a content repair"
        );
        let retry = snapshot
            .attempts
            .iter()
            .find(|attempt| attempt.attempt_id != sent.attempt_id)
            .unwrap();
        assert_eq!(retry.attempt_n, 1);
        assert_eq!(retry.state, LlmAttemptState::Prepared);
        assert_eq!(retry.next_action_at, now + 16_067_000);
        let provider_error = rt
            .campaign
            .consult_probe_script
            .lock()
            .unwrap()
            .as_ref()
            .unwrap()
            .status
            .error
            .clone();
        assert!(
            rt.campaign
                .park_spec_provider_retry_after(
                    rt.owned_campaign_ports(),
                    failed,
                    provider_error.as_ref(),
                    now
                )
                .await
        );
        assert_eq!(
            rt.store
                .get_consult_snapshot(spec_id)
                .unwrap()
                .unwrap()
                .attempts
                .len(),
            2
        );
        let stored_failure = rt
            .store
            .get_llm_attempt(&failed.attempt_id)
            .unwrap()
            .unwrap();
        assert_eq!(stored_failure.settled_at, failed.settled_at);
        assert_eq!(stored_failure.error_json, failed.error_json);
        let ask = AskStore::get(&*rt.store, &format!("owner-loop-wall-{}", sent.attempt_id))
            .unwrap()
            .expect("provider wall ask must be durable");
        assert!(ask.question.contains("SPEC! provider provider_retry_after"));
        assert!(ask.question.contains("test-provider/test-model"));
        assert!(ask.question.contains("switch the synthesizer pin"));
        let other = AskStore::get(rt.store.as_ref(), other_ask)
            .unwrap()
            .unwrap();
        assert!(other.answer.is_none() && other.canceled_at.is_none());
        assert!(ask.answer.is_none() && ask.canceled_at.is_none());

        rt.campaign
            .drive_due_consult_attempt(rt.owned_campaign_ports(), retry, retry.next_action_at)
            .await;
        let closed = AskStore::get(rt.store.as_ref(), &ask.request_id)
            .unwrap()
            .unwrap();
        assert_eq!(
            closed.auto_proceeded_at,
            Some(retry.next_action_at),
            "a prepared retry also inherits and closes the wall ask",
        );
        let active = AskStore::get_active_for_task(rt.store.as_ref(), spec_id)
            .unwrap()
            .unwrap();
        assert_eq!(active.request_id, other_ask);
    }

    async fn start_answerable_provider_wall(
        rt: &Arc<ManagerRuntime>,
        id: &str,
        now: i64,
    ) -> (LlmAttemptRecord, Value, prefrontal_core::ask::AskRequest) {
        rt.campaign.consult.use_manual_drives_for_test();
        seed_spec_merge_shape(rt, id, now);
        let prepared = prepare_spec_aggregator_attempt(rt, id, now, now);
        let FenceOutcome::Applied(mut sent) = rt
            .store
            .transition_llm_attempt(
                &prepared.attempt_id,
                prefrontal_core::consult::AttemptTrigger::SendAcknowledged,
                now,
            )
            .unwrap()
        else {
            panic!("expected a sent attempt")
        };
        sent.registry_context_json = route_metadata_json(
            sent.registry_context_json.clone(),
            "test-provider/test-model",
            None,
            None,
            crate::routing_cooldown::DecisionSurface::Legacy,
            None,
        );
        rusqlite::Connection::open(&rt.core_ctx.sqlite_path)
            .unwrap()
            .execute(
                "UPDATE llm_attempt SET registry_context_json=?2 WHERE attempt_id=?1",
                rusqlite::params![sent.attempt_id, sent.registry_context_json],
            )
            .unwrap();
        let error = json!({"class":"provider", "status":429,"retry_after_secs":60});
        assert!(
            rt.campaign
                .park_spec_provider_retry_after(rt.owned_campaign_ports(), &sent, Some(&error), now)
                .await
        );
        let ask = AskStore::get(
            rt.store.as_ref(),
            &format!("owner-loop-wall-{}", sent.attempt_id),
        )
        .unwrap()
        .unwrap();
        (sent, error, ask)
    }

    #[tokio::test]
    async fn spec_provider_wall_unanswered_deadline_clears_campaign_holding_status() {
        let rt = runtime();
        let id = "ct_silent_provider_wall_status";
        let (sent, error, ask) = start_answerable_provider_wall(&rt, id, now_ms()).await;
        let until = ask.silence_policy.as_ref().unwrap().wait_until.unwrap();
        let status = || {
            rt.campaign
                .spec
                .status(rt.as_ref(), json!({"consultId": id}))
                .unwrap()["consults"][0]
                .clone()
        };
        let drive = |at| {
            rt.campaign.park_spec_provider_retry_after(
                rt.owned_campaign_ports(),
                &sent,
                Some(&error),
                at,
            )
        };

        assert!(drive(until - 1).await);
        assert_eq!(status()["holding"], ask.question);
        assert_eq!(
            status()["statusToken"],
            ask.question.lines().next().unwrap()
        );

        assert!(drive(until).await);
        rt.store
            .withdraw_obsolete_spec_park_asks(id, until)
            .unwrap();
        let status = status();
        assert!(status.get("holding").is_none(), "{status}");
        assert!(status.get("statusToken").is_none(), "{status}");
        assert!(AskStore::get_active_for_task(rt.store.as_ref(), id)
            .unwrap()
            .is_none());
        let closed = AskStore::get(rt.store.as_ref(), &ask.request_id)
            .unwrap()
            .unwrap();
        assert_eq!(closed.auto_proceeded_at, Some(until));
        assert_eq!(closed.answered_at, None);
        assert_eq!(closed.canceled_at, None);
        assert_eq!(
            AskStore::latest_resolved_ask_at(rt.store.as_ref(), id).unwrap(),
            Some(until),
        );
        let snapshot = rt.store.get_consult_snapshot(id).unwrap().unwrap();
        let retry = snapshot
            .attempts
            .iter()
            .find(|attempt| attempt.state == LlmAttemptState::Prepared)
            .unwrap();
        assert_eq!(retry.next_action_at, until);
        assert_eq!(retry.attempt_n, sent.attempt_n);
    }

    #[tokio::test]
    async fn a_provider_wall_that_passed_during_a_pause_ends_with_the_pause() {
        let rt = runtime();
        let id = "ct_paused_provider_wall";
        let start = now_ms() - 3 * 60 * 60 * 1000;
        let (sent, error, ask) = start_answerable_provider_wall(&rt, id, start).await;
        let until = ask.silence_policy.as_ref().unwrap().wait_until.unwrap();
        // The run has failed, so its retry is prepared and waits for the same time.
        let walled = rt.store.get_llm_attempt(&sent.attempt_id).unwrap().unwrap();
        rt.store.begin_canceling(&walled, start).unwrap();
        let failed = rt
            .store
            .settle_canceling(
                &sent.attempt_id,
                prefrontal_core::consult::ProbeDisposition::ConfirmedTerminal,
                start,
            )
            .unwrap();
        assert!(
            rt.campaign
                .park_spec_provider_retry_after(
                    rt.owned_campaign_ports(),
                    &failed,
                    Some(&error),
                    start,
                )
                .await
        );
        let retry = || {
            rt.store
                .get_consult_snapshot(id)
                .unwrap()
                .unwrap()
                .attempts
                .into_iter()
                .find(|attempt| attempt.attempt_id != sent.attempt_id)
                .unwrap()
        };
        assert_eq!(retry().state, LlmAttemptState::Prepared);
        assert_eq!(retry().next_action_at, until);

        let pause = "pause-provider-wall";
        assert!(rt
            .store
            .record_consult_pause(id, pause, "parent", "Hold the merge", start + 10_000)
            .unwrap());
        assert!(until > start + 10_000, "the pause begins before the reset");
        let now = now_ms();
        assert!(rt.store.complete_consult_resume(pause, &[], now).unwrap());

        let due = retry();
        assert_eq!(
            due.next_action_at, until,
            "the provider's clock went on during the pause"
        );
        *rt.campaign.consult_probe_script.lock().unwrap() = Some(ConsultProbeScript {
            send_acknowledged: true,
            status: LlmRunnerStatusSnapshot {
                state: Some(LlmRunnerLineageRunState::Active),
                ..Default::default()
            },
            read: empty_aggregator_read_snapshot(LlmRunnerLineageRunState::Active),
        });
        rt.campaign
            .drive_due_consult_attempt(rt.owned_campaign_ports(), &due, now)
            .await;
        let closed = AskStore::get(rt.store.as_ref(), &ask.request_id)
            .unwrap()
            .unwrap();
        assert_eq!(closed.auto_proceeded_at, Some(now));
        assert_eq!(closed.answered_at, None);
    }

    #[tokio::test]
    async fn spec_provider_wall_unanswered_deadline_removes_ask_from_parent_reminders() {
        let rt = runtime();
        let id = "ct_silent_provider_wall_reminder";
        let (sent, error, ask) = start_answerable_provider_wall(&rt, id, now_ms()).await;
        let until = ask.silence_policy.as_ref().unwrap().wait_until.unwrap();
        let is_reminder_candidate = || {
            AskStore::list_pending_for_parent(rt.store.as_ref(), None)
                .unwrap()
                .iter()
                .any(|pending| pending.request_id == ask.request_id)
        };
        assert!(is_reminder_candidate());

        assert!(
            rt.campaign
                .park_spec_provider_retry_after(
                    rt.owned_campaign_ports(),
                    &sent,
                    Some(&error),
                    until
                )
                .await
        );
        rt.store
            .withdraw_obsolete_spec_park_asks(id, until)
            .unwrap();
        assert!(
            !is_reminder_candidate(),
            "the reminder sweep still sees the passed wall as a pending question",
        );
    }

    #[tokio::test]
    async fn spec_provider_wall_wait_answer_holds_the_live_attempt_until_the_deadline() {
        let rt = runtime();
        let now = now_ms();
        let id = "ct_wait_on_provider_wall";
        let (sent, error, ask) = start_answerable_provider_wall(&rt, id, now).await;
        let wait_until = ask.silence_policy.unwrap().wait_until.unwrap();
        AskStore::persist_answer(
            rt.store.as_ref(),
            &ask.request_id,
            ask.default_decision.as_deref().unwrap(),
            now + 1,
        )
        .unwrap();
        let drive = |at| {
            rt.campaign.park_spec_provider_retry_after(
                rt.owned_campaign_ports(),
                &sent,
                Some(&error),
                at,
            )
        };
        assert!(drive(wait_until - 1).await);
        let snapshot = rt.store.get_consult_snapshot(id).unwrap().unwrap();
        assert_eq!(snapshot.attempts.len(), 1);
        assert_eq!(snapshot.attempts[0].state, LlmAttemptState::Sent);
        assert_eq!(snapshot.attempts[0].next_action_at, wait_until);

        assert!(drive(wait_until).await);
        let attempt = rt.store.get_llm_attempt(&sent.attempt_id).unwrap().unwrap();
        assert!(!matches!(
            attempt.state,
            LlmAttemptState::Sent | LlmAttemptState::Canceling
        ));
        assert_eq!(attempt.settled_at, Some(wait_until));
        let snapshot = rt.store.get_consult_snapshot(id).unwrap().unwrap();
        let retry = snapshot
            .attempts
            .iter()
            .find(|attempt| attempt.state == LlmAttemptState::Prepared)
            .unwrap();
        assert_eq!(retry.next_action_at, wait_until);
        assert_eq!(retry.attempt_n, sent.attempt_n);
        let answered = AskStore::get(rt.store.as_ref(), &ask.request_id)
            .unwrap()
            .unwrap();
        assert_eq!(answered.answered_at, Some(now + 1));
        assert_eq!(answered.auto_proceeded_at, None);
    }

    #[tokio::test]
    async fn spec_provider_wall_keeps_holding_if_the_answer_cannot_move_the_synthesizer() {
        let recorder = Arc::new(FakeRouteCooldownRecorder::default());
        *recorder.chair_select_result.lock().unwrap() =
            Some(Err("no adequate alternate route".into()));
        let rt = runtime_with_cooldown_recorder(recorder);
        for (id, label) in [
            ("ct_switch_unavailable", "switch the synthesizer pin"),
            (
                "ct_legacy_merge_continue",
                "continue with the seats available",
            ),
        ] {
            let now = now_ms();
            let (sent, error, ask) = start_answerable_provider_wall(&rt, id, now).await;
            // Older merge questions offered both options even though there is no seat to release.
            rusqlite::Connection::open(&rt.core_ctx.sqlite_path)
                .unwrap()
                .execute(
                    "UPDATE ask_requests SET options_json=?2 WHERE request_id=?1",
                    rusqlite::params![ask.request_id, json!([{"label":label}]).to_string()],
                )
                .unwrap();
            AskStore::persist_answer(rt.store.as_ref(), &ask.request_id, label, now + 1).unwrap();
            assert!(
                rt.campaign
                    .park_spec_provider_retry_after(
                        rt.owned_campaign_ports(),
                        &sent,
                        Some(&error),
                        now + 2
                    )
                    .await
            );
            let snapshot = rt.store.get_consult_snapshot(id).unwrap().unwrap();
            assert_eq!(
                snapshot.attempts.len(),
                1,
                "{label}: never make the same pin due before the wall ends"
            );
            assert_eq!(snapshot.attempts[0].state, LlmAttemptState::Sent);
            assert_eq!(snapshot.attempts[0].next_action_at, now + 60_000);
        }
    }

    #[tokio::test]
    async fn spec_provider_wall_switch_freezes_an_alternate_before_the_deadline() {
        let recorder = Arc::new(FakeRouteCooldownRecorder::default());
        let rt = runtime_with_cooldown_recorder(recorder.clone());
        let now = now_ms();
        let alternate = "mock/other-model";
        *recorder.chair_select_result.lock().unwrap() = Some(Ok(
            crate::routing_cooldown::RouteSelectResult {
                selected: crate::routing_cooldown::SelectedRoute {
                    model: json!(alternate),
                    route_key: alternate.into(),
                    capacity_key: alternate.into(),
                    prompt_params: json!({"runner":crate::runtime_tests::consult_worktree::consult::test_pin_runner(alternate),"variant":"medium"}),
                },
                decision_id: "wall-switch".into(),
                decision_surface: crate::routing_cooldown::DecisionSurface::V1,
            },
        ));
        for already_failed in [false, true] {
            let id = if already_failed {
                "ct_switch_failed_provider_wall"
            } else {
                "ct_switch_sent_provider_wall"
            };
            let (sent, error, ask) = start_answerable_provider_wall(&rt, id, now).await;
            let until = ask.silence_policy.as_ref().unwrap().wait_until.unwrap();
            let active = if already_failed {
                assert!(matches!(
                    rt.store.begin_canceling(&sent, now).unwrap(),
                    FenceOutcome::Applied(_)
                ));
                rt.store
                    .settle_canceling(
                        &sent.attempt_id,
                        prefrontal_core::consult::ProbeDisposition::ConfirmedTerminal,
                        now,
                    )
                    .unwrap();
                let failed = rt.store.get_llm_attempt(&sent.attempt_id).unwrap().unwrap();
                assert!(
                    rt.campaign
                        .park_spec_provider_retry_after(
                            rt.owned_campaign_ports(),
                            &failed,
                            Some(&error),
                            now
                        )
                        .await
                );
                let snapshot = rt.store.get_consult_snapshot(id).unwrap().unwrap();
                let retry = snapshot
                    .attempts
                    .into_iter()
                    .find(|attempt| attempt.state == LlmAttemptState::Prepared)
                    .unwrap();
                assert_eq!(retry.next_action_at, until);
                retry
            } else {
                rt.store.get_llm_attempt(&sent.attempt_id).unwrap().unwrap()
            };
            AskStore::persist_answer(
                rt.store.as_ref(),
                &ask.request_id,
                "switch the synthesizer pin",
                now + 1,
            )
            .unwrap();
            assert!(rt
                .campaign
                .wake_consult_answer(rt.owned_campaign_ports(), &ask));
            rt.campaign
                .drive_due_consult_attempt(rt.owned_campaign_ports(), &active, now + 2)
                .await;

            let snapshot = rt.store.get_consult_snapshot(id).unwrap().unwrap();
            assert_eq!(snapshot.attempts.len(), 2);
            let retry = snapshot
                .attempts
                .iter()
                .find(|attempt| attempt.state == LlmAttemptState::Prepared)
                .unwrap();
            let raw = rt
                .store
                .get_llm_attempt_payload(&retry.attempt_id)
                .unwrap()
                .unwrap();
            let payload: Value = serde_json::from_str(&raw).unwrap();
            assert_eq!(
                payload["model"]["model"], "other-model",
                "a request due during the wall must not use the walled route"
            );
            assert_eq!(payload["route_decision_id"], "wall-switch");
            assert_eq!(retry.next_action_at, now + 2);
            assert_eq!(retry.attempt_n, sent.attempt_n);
            assert_eq!(
                prefrontal_campaign::consult::runtime::consult_synthesizer_pin(
                    &snapshot.consult,
                    snapshot.panel_round.as_ref()
                )
                .unwrap()
                .model,
                alternate
            );
        }
        let calls = recorder.chair_select_calls.lock().unwrap();
        assert_eq!(calls.len(), 2);
        assert!(calls.iter().all(|call| call
            .exclude_route_keys
            .iter()
            .any(|key| key == "test-provider/test-model")
            && call.requirements["iq"] == 90));
    }

    #[tokio::test]
    async fn spec_provider_wall_refire_reasks_or_seats_from_the_named_roster() {
        let (rt, routing) =
            runtime_with_seated_panel(&[("mock/a", Some(1_000_000)), ("mock/b", Some(1_000_000))]);
        let id = "ct_refire_provider_wall";
        let (sent, _, ask) = start_answerable_provider_wall(&rt, id, now_ms()).await;
        assert!(!rt.store.spec_resume_reminder_source_is_parked(id).unwrap());
        let mut facts = routing.model_facts_by_route.lock().unwrap();
        let other_fact = facts["mock/a"].clone();
        facts.insert("mock/other".into(), other_fact);
        drop(facts);
        crate::runtime_tests::spec_campaign::gather_evidence::ensure_git_repo(
            &rt.core_ctx.project_root,
        );
        let draft = rt.core_ctx.project_root.join("provider-wall.md");
        std::fs::write(
            &draft,
            crate::runtime_tests::spec_campaign::campaign_scaffolding::valid_spec_draft(),
        )
        .unwrap();
        let conn = rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap();
        let sections = json!({"intent":"Ship the bounded change.", "constraints":"Preserve the public contract.", "acceptance_sketch":"The focused tests pass.", "non_goals":"No unrelated work.", "open_questions":"- None."});
        conn.execute("UPDATE campaign SET spec_draft_path=?2,spec_document_json=?3,
            spec_complexity_estimate='small',spec_rigor_assessed='r1',spec_rigor_user_ceiling='r1' WHERE campaign_id=?1",
            rusqlite::params![id, draft.to_string_lossy(), json!({"schema":1,"sections":sections}).to_string()]).unwrap();
        let plan = json!({"schema":1,"route":"spec","class":"spec","evidence_mode":"hybrid","execution_mode":"full-session","panel_spec":{"size":2},"gather":false});
        conn.execute(
            "UPDATE consult SET classified_plan_json=?2 WHERE consult_id=?1",
            rusqlite::params![id, plan.to_string()],
        )
        .unwrap();
        drop(conn);

        let answer = |text| {
            rt.campaign.refire_spec_parked_answer(
                rt.owned_campaign_ports(),
                json!({
                    "askId":ask.request_id,"answer":text,"callerSession":"parent","revision":1
                }),
            )
        };
        let unknown = answer("refire with roster a and mystery; Keep the examples.")
            .await
            .unwrap_err();
        assert!(unknown.message.contains("mystery"));
        let original_panel = routing.panel_select_result.lock().unwrap().clone();
        let mut short_panel = original_panel.as_ref().unwrap().as_ref().unwrap().clone();
        short_panel
            .members
            .retain(|member| member.route_key != "mock/b");
        short_panel.shortfall = Some(json!({"code":"cooldown_active"}));
        *routing.panel_select_result.lock().unwrap() = Some(Ok(short_panel));
        let short = answer("refire with roster a and b").await.unwrap_err();
        assert!(
            short.message.contains("b") && short.message.contains("cooldown_active"),
            "{short:?}"
        );
        assert!(AskStore::get(rt.store.as_ref(), &ask.request_id)
            .unwrap()
            .unwrap()
            .answer
            .is_none());
        assert!(rt.store.live_spec_refire_successor(id).unwrap().is_none());
        assert_eq!(
            rt.store
                .get_llm_attempt(&sent.attempt_id)
                .unwrap()
                .unwrap()
                .state,
            LlmAttemptState::Sent
        );

        *routing.panel_select_result.lock().unwrap() = original_panel;
        let receipt = answer("refire with roster a and mock/b; R1. Keep the examples.")
            .await
            .unwrap();
        let successor = receipt["specStart"]["consultId"].as_str().unwrap();
        promote_gathered_mint_refire(&rt, successor).await;
        assert_eq!(
            rt.store.get_consult(id).unwrap().unwrap().phase.token(),
            "superseded"
        );
        assert_eq!(
            rt.store
                .get_llm_attempt(&sent.attempt_id)
                .unwrap()
                .unwrap()
                .state,
            LlmAttemptState::Canceled
        );
        let snapshot = rt.store.get_consult_snapshot(successor).unwrap().unwrap();
        let executed = prefrontal_campaign::consult::runtime::executed_plan(&snapshot).unwrap();
        let (input, _) = rt
            .campaign
            .round_zero_select_input(&snapshot, &executed)
            .unwrap();
        assert_eq!(input.exclude_route_keys, vec!["mock/other"]);
        assert!(routing
            .panel_select_calls
            .lock()
            .unwrap()
            .iter()
            .any(|call| call.exclude_route_keys == ["mock/other"]));
        let draft = rt
            .store
            .get_campaign(successor)
            .unwrap()
            .unwrap()
            .spec_draft_path
            .unwrap();
        let text = std::fs::read_to_string(draft).unwrap();
        assert!(text.contains("Keep the examples."), "{text}");
        assert!(!text.contains("a and mock/b"), "{text}");
    }

    #[tokio::test]
    async fn consult_provider_retry_after_elapsed_is_terminal_and_records_error() {
        let rt = runtime();
        let now = now_ms();
        let spec_id = "ct_terminal_retry_after_elapsed";
        seed_spec_merge_shape(&rt, spec_id, now);
        let prepared = prepare_spec_aggregator_attempt(&rt, spec_id, now, now);
        let sent = match rt
            .store
            .transition_llm_attempt(
                &prepared.attempt_id,
                prefrontal_core::consult::AttemptTrigger::SendAcknowledged,
                now,
            )
            .unwrap()
        {
            FenceOutcome::Applied(attempt) => attempt,
            FenceOutcome::Lost => panic!("spec attempt should become sent"),
        };
        let provider_error = json!({
            "code": "provider_retry_after_elapsed",
            "message": "provider retry window ended",
        });
        *rt.campaign.consult_probe_script.lock().unwrap() = Some(ConsultProbeScript {
            send_acknowledged: true,
            status: crate::llm_runner_consumer::decode_run_status_reply_for_test(json!({
                "state": "error",
                "error": provider_error,
            })),
            read: empty_aggregator_read_snapshot(LlmRunnerLineageRunState::Error),
        });

        rt.campaign
            .drive_due_consult_attempt(rt.owned_campaign_ports(), &sent, now + 1_000)
            .await;

        let failed = rt.store.get_llm_attempt(&sent.attempt_id).unwrap().unwrap();
        assert_eq!(failed.state, LlmAttemptState::Failed);
        assert_eq!(failed.settled_at, Some(now + 1_000));
        assert_eq!(failed.cancel_grace_at, None);
        let error: Value = serde_json::from_str(failed.error_json.as_deref().unwrap()).unwrap();
        assert_eq!(error["code"], "provider_retry_after_elapsed");
        assert_eq!(error["provider"], provider_error);
    }

    /// A dated wall with a permanent class on a roster seat is not worth waiting
    /// on: the seat falls to the ordinary ladder so a replacement can be seated.
    /// The pinned merge leg still parks because it has no replacement.
    #[tokio::test]
    async fn spec_permanent_retry_after_parks_only_the_pinned_merge_leg() {
        let rt = runtime();
        let now = now_ms();
        let spec_id = "ct_provider_retry_after_permanent";
        seed_spec_merge_shape(&rt, spec_id, now);
        let prepared = prepare_spec_aggregator_attempt(&rt, spec_id, now, now);
        let mut sent = match rt
            .store
            .transition_llm_attempt(
                &prepared.attempt_id,
                prefrontal_core::consult::AttemptTrigger::SendAcknowledged,
                now,
            )
            .unwrap()
        {
            FenceOutcome::Applied(attempt) => attempt,
            FenceOutcome::Lost => panic!("spec attempt should become sent"),
        };
        sent.registry_context_json = route_metadata_json(
            sent.registry_context_json.clone(),
            "test-provider/test-model",
            Some("test-provider/account-1"),
            None,
            crate::routing_cooldown::DecisionSurface::Legacy,
            None,
        );
        let permanent_error = json!({
            "class": "permanent",
            "message": "weekly cap reached",
            "status": 429,
            "retry_after_secs": 3_600.0,
            "provider_code": "rate_limit_error"
        });
        // The merge leg is the pinned synthesizer: it parks even on a permanent class.
        assert!(
            rt.campaign
                .park_spec_provider_retry_after(
                    rt.owned_campaign_ports(),
                    &sent,
                    Some(&permanent_error),
                    now
                )
                .await
        );
        // A roster seat with the same error is refused the park and takes the ladder.
        // Use a separate fixture for the roster seat.
        let seat_id = "ct_provider_retry_after_permanent_seat";
        seed_spec_merge_shape(&rt, seat_id, now);
        let seat = prepare_spec_aggregator_attempt(&rt, seat_id, now, now);
        let mut fanout = match rt
            .store
            .transition_llm_attempt(
                &seat.attempt_id,
                prefrontal_core::consult::AttemptTrigger::SendAcknowledged,
                now,
            )
            .unwrap()
        {
            FenceOutcome::Applied(attempt) => attempt,
            FenceOutcome::Lost => panic!("spec attempt should become sent"),
        };
        fanout.registry_context_json = route_metadata_json(
            fanout.registry_context_json.clone(),
            "test-provider/test-model",
            Some("test-provider/account-1"),
            None,
            crate::routing_cooldown::DecisionSurface::Legacy,
            None,
        );
        fanout.phase = ConsultPhase::Fanout;
        assert!(
            !rt.campaign
                .park_spec_provider_retry_after(
                    rt.owned_campaign_ports(),
                    &fanout,
                    Some(&permanent_error),
                    now
                )
                .await
        );
        assert!(
            AskStore::get(
                &*rt.store,
                &format!("owner-loop-wall-{}", fanout.attempt_id)
            )
            .unwrap()
            .is_none(),
            "a permanent seat wall records no park ask"
        );
        let transient_error = json!({
            "class": "transient",
            "message": "429: {\"error\":{\"message\":\"The seat is temporarily blocked by <policy>.\"}}",
            "status": 429,
            "retry_after_secs": 3_600.0,
        });
        // The same seat shape with a transient class parks (the arm is the class, not the phase).
        let other_id = "ct_provider_retry_after_transient_seat";
        seed_spec_merge_shape(&rt, other_id, now);
        let other = prepare_spec_aggregator_attempt(&rt, other_id, now, now);
        let mut fanout_transient = match rt
            .store
            .transition_llm_attempt(
                &other.attempt_id,
                prefrontal_core::consult::AttemptTrigger::SendAcknowledged,
                now,
            )
            .unwrap()
        {
            FenceOutcome::Applied(attempt) => attempt,
            FenceOutcome::Lost => panic!("spec attempt should become sent"),
        };
        fanout_transient.registry_context_json = route_metadata_json(
            fanout_transient.registry_context_json.clone(),
            "test-provider/test-model",
            Some("test-provider/account-1"),
            None,
            crate::routing_cooldown::DecisionSurface::Legacy,
            None,
        );
        fanout_transient.phase = ConsultPhase::Fanout;
        assert!(
            rt.campaign
                .park_spec_provider_retry_after(
                    rt.owned_campaign_ports(),
                    &fanout_transient,
                    Some(&transient_error),
                    now
                )
                .await
        );
        let ask = AskStore::get(
            &*rt.store,
            &format!("owner-loop-wall-{}", fanout_transient.attempt_id),
        )
        .unwrap()
        .expect("the roster-seat wall is parked for its owner");
        assert!(
            ask.question
                .contains("The seat is temporarily blocked by ‹policy›."),
            "{}",
            ask.question
        );
        assert!(!ask.question.contains("{\"error\""), "{}", ask.question);
    }

    #[tokio::test]
    async fn a_later_run_keeps_future_reset_and_credential_refusal_evidence_after_a_reported_decision(
    ) {
        for permanent in [false, true] {
            let recorder = Arc::new(FakeRouteCooldownRecorder::default());
            let rt = runtime_with_cooldown_recorder(recorder.clone());
            let now = now_ms();
            let decision = "two-runs-one-decision";
            rt.store
                .routing_report_register_decision(decision, None, now)
                .unwrap();
            let first = prepare_routed_gather_attempt_with_payload(
                &rt,
                "ct-report-first",
                Some(decision),
                now,
                json!({"prompt":"p".repeat(256 * 1024)}),
            );
            rt.store
                .record_attempt_broca_receipt(
                    &first.attempt_id,
                    &first.send_id,
                    r#"{"state":"finished","run_id":"R1","reason":"completed"}"#,
                    None,
                )
                .unwrap();
            rt.store
                .record_attempt_usage(
                    &first.attempt_id,
                    Some(r#"{"input_tokens":3,"output_tokens":8}"#),
                    now,
                )
                .unwrap();
            settle_gather_replied(&rt, &first.attempt_id, now);
            assert_single_consult_route_report(&rt, now, 1).await;
            assert!(rt
                .store
                .routing_report_due(i64::MAX, 128)
                .unwrap()
                .is_empty());
            // Consult records report inputs; the independent recovery sweep
            // freezes queued reports and attempts their delivery.
            crate::routing_report::sweep(&rt.store, &rt.core_ctx.route_cooldown_recorder, now)
                .await
                .unwrap();
            let first_rows = rt.store.routing_report_due(i64::MAX, 128).unwrap();
            assert_eq!(first_rows.len(), 1);
            let first_body: Value = serde_json::from_str(&first_rows[0].body_json).unwrap();
            assert_eq!(first_body["outcome"], "completed");
            assert_eq!(first_body["usage"]["run_id"], "R1");
            rt.store
                .routing_report_finish(&first_rows[0], None, now)
                .unwrap();
            assert!(recorder.outcome_calls.lock().unwrap().is_empty());

            let second =
                prepare_routed_gather_attempt(&rt, "ct-report-second", Some(decision), now + 1);
            rt.store
                .record_attempt_broca_receipt(
                    &second.attempt_id,
                    &second.send_id,
                    r#"{"state":"finished","run_id":"R2","reason":"error"}"#,
                    None,
                )
                .unwrap();
            rt.store
                .record_attempt_usage(
                    &second.attempt_id,
                    Some(r#"{"input_tokens":5,"output_tokens":13}"#),
                    now + 1,
                )
                .unwrap();
            let provider = if permanent {
                json!({"class":"permanent","provider_code":"ENTITLEMENT_ERROR","credential_id":"credential","message":"the credential has no plan"})
            } else {
                json!({"class":"transient","provider_code":"account_limit_exhausted","credential_id":"credential","account_ref":"account","resets_at_ms":now+60_000,"message":"account limit exhausted"})
            };
            rt.store
                .record_attempt_error(
                    &second.attempt_id,
                    &json!({"code":"provider_error","provider":provider}).to_string(),
                    now + 1,
                )
                .unwrap();
            settle_attempt_failed(&rt, &second.attempt_id, now + 1);
            assert_eq!(
                rt.campaign
                    .report_consult_route_outcomes(rt.campaign_ports(), now + 1)
                    .await,
                1
            );
            crate::routing_report::sweep(&rt.store, &rt.core_ctx.route_cooldown_recorder, now + 1)
                .await
                .unwrap();
            let evidence = recorder.provider_outcome_calls.lock().unwrap();
            assert_eq!(evidence.len(), 1);
            assert_eq!(evidence[0].0, decision);
            assert_eq!(evidence[0].1.credential_id.as_deref(), Some("credential"));
            if permanent {
                assert!(evidence[0].1.credential_refusal.is_some());
            } else {
                assert_eq!(evidence[0].1.resets_at_ms, Some(now + 60_000));
            }
            let rows = rt.store.routing_report_due(i64::MAX, 128).unwrap();
            assert_eq!(rows.len(), 1);
            let body: Value = serde_json::from_str(&rows[0].body_json).unwrap();
            assert_eq!(body["decision_id"], decision);
            assert_eq!(body["outcome"], "interrupted");
            assert_eq!(body["usage"]["run_id"], "R2");
            assert_eq!(body["usage"]["output_tokens"], 13);
            assert!(body.get("reset_at_ms").is_none());
            assert!(body.get("refusal_class").is_none());
        }
    }

    async fn harvest_routing_run(
        rt: &Arc<ManagerRuntime>,
        attempt: &LlmAttemptRecord,
        run: &str,
        state: LlmRunnerLineageRunState,
        output_tokens: u64,
        now: i64,
    ) -> bool {
        *rt.campaign.consult_probe_script.lock().unwrap() = Some(ConsultProbeScript {
            send_acknowledged: true,
            status: LlmRunnerStatusSnapshot {
                run_id: Some(run.into()),
                state: Some(state),
                ..Default::default()
            },
            read: LlmRunnerReadSnapshot {
                messages: Vec::new(),
                lineage_state: LlmRunnerLineageState {
                    last_run_id: Some(run.into()),
                    state: Some(state),
                    reason: None,
                    pause_reason: None,
                    error: None,
                    usage: Some(json!({"input_tokens": 9, "output_tokens": output_tokens})),
                },
            },
        });
        rt.campaign
            .harvest_terminal_consult_attempt(
                rt.owned_campaign_ports(),
                attempt,
                &rt.core_ctx.project_root,
                None,
                now,
            )
            .await
    }

    #[tokio::test]
    async fn consult_routing_delivers_outcome_and_usage_for_the_observed_run_not_the_receipt() {
        let recorder = Arc::new(FakeRouteCooldownRecorder::default());
        *recorder.reports.lock().unwrap() = Some(Vec::new());
        let rt = runtime_with_cooldown_recorder(recorder.clone());
        let now = now_ms();
        let decision = "consult-observed-run";
        rt.store
            .routing_report_register_decision(decision, None, now)
            .unwrap();
        let attempt = prepare_routed_gather_attempt(&rt, "ct-observed-run", Some(decision), now);
        rt.store
            .record_attempt_broca_receipt(
                &attempt.attempt_id,
                &attempt.send_id,
                r#"{"state":"active","run_id":"receipt-run"}"#,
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
        rt.store.record_attempt_error(&attempt.attempt_id, &json!({"code":"provider_error","provider":{
            "class":"transient","provider_code":"account_limit_exhausted","credential_id":"wrong-credential",
            "account_ref":"wrong-account","resets_at_ms":now+60_000,
        }}).to_string(), now).unwrap();

        assert!(
            !harvest_routing_run(
                &rt,
                &attempt,
                "observed-run",
                LlmRunnerLineageRunState::Error,
                13,
                now
            )
            .await
        );
        assert_eq!(
            rt.store
                .routing_report_run_decision(&attempt.attempt_id, "observed-run")
                .unwrap()
                .as_deref(),
            Some(decision)
        );
        assert!(rt
            .store
            .routing_report_freezable(now, 128)
            .unwrap()
            .is_empty());
        rt.store
            .transition_llm_attempt(
                &attempt.attempt_id,
                prefrontal_core::consult::AttemptTrigger::ReplyRejected,
                now,
            )
            .unwrap();
        assert_eq!(
            rt.campaign
                .report_consult_route_outcomes(rt.campaign_ports(), now)
                .await,
            1
        );

        let rows = rt.store.routing_report_freezable(now, 128).unwrap();
        assert_eq!(
            rows.len(),
            1,
            "the end must immediately arm the existing usage row"
        );
        assert_eq!(rows[0].run_id, "observed-run");
        assert!(rows[0].end_json.is_some() && rows[0].usage_json.is_some());
        assert!(recorder.provider_outcome_calls.lock().unwrap().is_empty());
        assert!(recorder.calls.lock().unwrap().is_empty());
        crate::routing_report::sweep(&rt.store, &rt.core_ctx.route_cooldown_recorder, now)
            .await
            .unwrap();
        assert!(rt
            .store
            .routing_report_due(i64::MAX, 128)
            .unwrap()
            .is_empty());
        assert!(rt
            .store
            .routing_report_freezable(i64::MAX, 128)
            .unwrap()
            .is_empty());
        assert!(rt
            .store
            .routing_report_run_decision(&attempt.attempt_id, "receipt-run")
            .unwrap()
            .is_none());
        let reports = recorder.reports.lock().unwrap();
        let reports = reports.as_ref().unwrap();
        assert_eq!(reports.len(), 1);
        assert_eq!(reports[0]["outcome"], "session_error");
        assert_eq!(reports[0]["usage"]["run_id"], "observed-run");
        assert_eq!(reports[0]["usage"]["output_tokens"], 13);
        assert!(reports[0].get("credential_id").is_none());
    }

    #[tokio::test]
    async fn consult_routing_keeps_the_unstarted_outcome_without_usage() {
        let recorder = Arc::new(FakeRouteCooldownRecorder::default());
        *recorder.reports.lock().unwrap() = Some(Vec::new());
        let rt = runtime_with_cooldown_recorder(recorder.clone());
        let now = now_ms();
        let decision = "consult-unstarted";
        rt.store
            .routing_report_register_decision(decision, None, now)
            .unwrap();
        let attempt = prepare_routed_gather_attempt(&rt, "ct-unstarted", Some(decision), now);
        assert!(matches!(
            rt.store
                .fail_llm_attempt_send(
                    &attempt.attempt_id,
                    r#"{"permanent_open_refusal":"request_invalid"}"#,
                    now
                )
                .unwrap(),
            FenceOutcome::Applied(_)
        ));

        assert_eq!(
            rt.campaign
                .report_consult_route_outcomes(rt.campaign_ports(), now)
                .await,
            1
        );
        let rows = rt.store.routing_report_freezable(now, 128).unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].run_id, format!("unstarted:{}", attempt.attempt_id));
        assert!(rows[0].usage_json.is_none());
        crate::routing_report::sweep(&rt.store, &rt.core_ctx.route_cooldown_recorder, now)
            .await
            .unwrap();
        let reports = recorder.reports.lock().unwrap();
        let reports = reports.as_ref().unwrap();
        assert_eq!(reports.len(), 1);
        assert_eq!(reports[0]["outcome"], "launch_failed");
        assert!(reports[0].get("usage").is_none());
    }

    #[tokio::test]
    async fn consult_routing_delivers_interrupted_and_continued_runs_with_their_own_counters() {
        let recorder = Arc::new(FakeRouteCooldownRecorder::default());
        *recorder.reports.lock().unwrap() = Some(Vec::new());
        let rt = runtime_with_cooldown_recorder(recorder.clone());
        let now = now_ms();
        let decision = "consult-continued";
        rt.store
            .routing_report_register_decision(decision, None, now)
            .unwrap();
        let attempt = prepare_routed_gather_attempt_with_payload(
            &rt,
            "ct-continued",
            Some(decision),
            now,
            json!({"prompt":"gather the cited sources","model":{"provider":"mock","model":"model"}}),
        );
        rt.store
            .record_attempt_broca_receipt(
                &attempt.attempt_id,
                &attempt.send_id,
                r#"{"state":"active","run_id":"original-receipt"}"#,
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

        assert!(
            harvest_routing_run(
                &rt,
                &attempt,
                "interrupted-run",
                LlmRunnerLineageRunState::Interrupted,
                20,
                now
            )
            .await
        );
        let continued = rt
            .store
            .get_llm_attempt(&attempt.attempt_id)
            .unwrap()
            .unwrap();
        let context: Value =
            serde_json::from_str(continued.registry_context_json.as_deref().unwrap()).unwrap();
        assert!(context["runnerContinuation"]["sendId"].is_string());
        crate::routing_report::sweep(&rt.store, &rt.core_ctx.route_cooldown_recorder, now)
            .await
            .unwrap();

        let now = now + 1;
        assert!(
            !harvest_routing_run(
                &rt,
                &continued,
                "continued-run",
                LlmRunnerLineageRunState::Error,
                5,
                now
            )
            .await
        );
        rt.store
            .transition_llm_attempt(
                &attempt.attempt_id,
                prefrontal_core::consult::AttemptTrigger::ReplyRejected,
                now,
            )
            .unwrap();
        let settled = rt
            .store
            .get_llm_attempt(&attempt.attempt_id)
            .unwrap()
            .unwrap();
        let usage: Value = serde_json::from_str(settled.usage_json.as_deref().unwrap()).unwrap();
        assert_eq!(
            usage["output_tokens"], 25,
            "attempt accounting keeps the sum"
        );
        assert_single_consult_route_report(&rt, now, 1).await;
        crate::routing_report::sweep(&rt.store, &rt.core_ctx.route_cooldown_recorder, now)
            .await
            .unwrap();

        let reports = recorder.reports.lock().unwrap();
        let reports = reports.as_ref().unwrap();
        assert_eq!(reports.len(), 2);
        assert_eq!(reports[0]["outcome"], "interrupted");
        assert_eq!(reports[0]["usage"]["run_id"], "interrupted-run");
        assert_eq!(reports[0]["usage"]["output_tokens"], 20);
        assert_eq!(reports[1]["outcome"], "session_error");
        assert_eq!(reports[1]["usage"]["run_id"], "continued-run");
        assert_eq!(reports[1]["usage"]["output_tokens"], 5);
    }

    async fn assert_single_consult_route_report(
        rt: &ManagerRuntime,
        now: i64,
        context_decodes: usize,
    ) {
        let body_reads = prefrontal_core_store::AlfonsoCoreStore::attempt_body_reads_for_test;
        let decodes = crate::routing_cooldown::routing_context_decodes_for_test;
        let before = (body_reads(), decodes());
        assert_eq!(
            rt.campaign
                .report_consult_route_outcomes(rt.campaign_ports(), now)
                .await,
            1
        );
        assert_eq!(
            body_reads() - before.0,
            0,
            "terminal reporting never opens the frozen send"
        );
        assert_eq!(
            decodes() - before.1,
            context_decodes,
            "decode each attempt context version once"
        );
    }

    #[tokio::test]
    async fn consult_routing_reuses_context_with_legacy_admission_and_refreshes_when_it_changes() {
        for changed in [false, true] {
            let recorder = Arc::new(FakeRouteCooldownRecorder::default());
            *recorder.reports.lock().unwrap() = Some(Vec::new());
            let rt = runtime_with_cooldown_recorder(recorder.clone());
            let now = now_ms();
            let decision = "consult-admission-legacy";
            rt.store
                .routing_report_register_decision(decision, None, now)
                .unwrap();
            let attempt = prepare_routed_gather_attempt_with_payload(
                &rt,
                "ct-admission-legacy",
                Some(decision),
                now,
                json!({"prompt":"p".repeat(256 * 1024)}),
            );
            rt.store
                .record_attempt_broca_receipt(
                    &attempt.attempt_id,
                    &attempt.send_id,
                    r#"{"state":"finished","run_id":"original-run","reason":"error"}"#,
                    None,
                )
                .unwrap();
            rt.store
                .record_attempt_usage(
                    &attempt.attempt_id,
                    Some(r#"{"input_tokens":5,"output_tokens":13}"#),
                    now,
                )
                .unwrap();
            rt.store
                .record_attempt_error(
                    &attempt.attempt_id,
                    &json!({"code":"provider_error","provider":{
                        "class":"transient","provider_code":"rate_limited","retry_after_secs":30,
                    }})
                    .to_string(),
                    now,
                )
                .unwrap();
            settle_attempt_failed(&rt, &attempt.attempt_id, now);

            let path = rt.core_ctx.sqlite_path.clone();
            let conn = rusqlite::Connection::open(&path).unwrap();
            let legacy_request = json!({
                "send_id": attempt.send_id, "request": {"auth":{"method":"apikey"}},
                "ownership": {"runner_module":"broca","routed_accounts":["apikey"],
                    "follows_account_choice":true,"admission_reports":!changed},
            });
            conn.execute("UPDATE llm_attempt SET registry_context_json=json_remove(registry_context_json, '$.brocaSend.admissionHolder') WHERE attempt_id=?1", [&attempt.attempt_id]).unwrap();
            conn.execute("INSERT OR REPLACE INTO llm_attempt_send_journal(session_id,send_id,request_json) VALUES (?1,?2,?3)",
                rusqlite::params![attempt.session_id, attempt.send_id, legacy_request.to_string()]).unwrap();
            if changed {
                let id = attempt.attempt_id.clone();
                *recorder.on_restore_decision.lock().unwrap() = Some(Box::new(move || {
                    let marker = json!({"attemptId":id,"sendId":"continued-send","continuationSeq":1,
                        "receipt":{"run_id":"continued-run"},"admissionHolder":{"reportsAdmissions":true}});
                    rusqlite::Connection::open(path).unwrap().execute(
                        "UPDATE llm_attempt SET registry_context_json=json_set(registry_context_json, '$.runnerContinuation', json(?2)) WHERE attempt_id=?1",
                        rusqlite::params![id, marker.to_string()],
                    ).unwrap();
                }));
            }
            assert_single_consult_route_report(&rt, now, if changed { 2 } else { 1 }).await;
            crate::routing_report::sweep(&rt.store, &rt.core_ctx.route_cooldown_recorder, now)
                .await
                .unwrap();
            let reports = recorder.reports.lock().unwrap();
            let reports = reports.as_ref().unwrap();
            assert_eq!(reports.len(), 1);
            assert_eq!(reports[0]["decision_id"], decision);
            assert_eq!(
                reports[0]["outcome"], "interrupted",
                "the admission holder owns quota reporting"
            );
            assert_eq!(reports[0]["usage"]["run_id"], "original-run");
            assert_eq!(reports[0]["usage"]["output_tokens"], 13);
            assert!(recorder.provider_outcome_calls.lock().unwrap().is_empty());
        }
    }

    /// Prepare a gather attempt through the real store whose frozen route metadata
    /// carries `decision_id`: the shape routing stamps when it selects a route, and
    /// the only shape the outcome reporter considers.
    fn prepare_routed_gather_attempt(
        rt: &ManagerRuntime,
        consult_id: &str,
        decision_id: Option<&str>,
        now: i64,
    ) -> LlmAttemptRecord {
        prepare_routed_gather_attempt_with_payload(
            rt,
            consult_id,
            decision_id,
            now,
            json!({"prompt": "gather the cited sources"}),
        )
    }

    fn prepare_routed_gather_attempt_with_payload(
        rt: &ManagerRuntime,
        consult_id: &str,
        decision_id: Option<&str>,
        now: i64,
        payload: Value,
    ) -> LlmAttemptRecord {
        let consult = create_runtime_consult(rt, consult_id, &[]);
        rt.store
            .transition_consult(
                &consult.consult_id,
                ConsultPhase::Classify,
                consult.phase_epoch,
                ConsultPhase::Gather,
                -1,
                now,
            )
            .unwrap();
        let attempt_id = consult_attempt_id(consult_id, ConsultPhase::Gather, -1, "", 1);
        let send_payload_json = payload.to_string();
        rt.store
            .prepare_llm_attempt(
                &PrepareLlmAttemptInput {
                    attempt_id: attempt_id.clone(),
                    consult_id: consult_id.to_owned(),
                    phase: ConsultPhase::Gather,
                    round: -1,
                    subject_key: String::new(),
                    attempt_n: 1,
                    input_evidence_watermark: 0,
                    payload_digest: payload_digest(&send_payload_json).unwrap(),
                    send_payload_json,
                    registry_context_json: route_metadata_json(
                        None,
                        "mock/model",
                        Some("mock/model"),
                        decision_id,
                        crate::routing_cooldown::DecisionSurface::Legacy,
                        None,
                    ),
                    session_id: format!("session-{consult_id}-gather"),
                    send_id: format!("send-{consult_id}-gather"),
                    next_action_at: now,
                },
                now,
            )
            .unwrap();
        rt.store.get_llm_attempt(&attempt_id).unwrap().unwrap()
    }

    /// Acknowledge the send, then settle the gather attempt as replied. Promotion is
    /// the store's atomic settlement API for a gather leg and the only path that
    /// reaches `replied`; an empty promotion is a gather that published nothing new.
    fn settle_gather_replied(rt: &ManagerRuntime, attempt_id: &str, now: i64) {
        rt.store
            .transition_llm_attempt(
                attempt_id,
                prefrontal_core::consult::AttemptTrigger::SendAcknowledged,
                now,
            )
            .unwrap();
        rt.store
            .promote_evidence(attempt_id, "gather", now)
            .unwrap();
    }

    /// Acknowledge the send, then settle the attempt as failed.
    fn settle_attempt_failed(rt: &ManagerRuntime, attempt_id: &str, now: i64) {
        rt.store
            .transition_llm_attempt(
                attempt_id,
                prefrontal_core::consult::AttemptTrigger::SendAcknowledged,
                now,
            )
            .unwrap();
        rt.store
            .transition_llm_attempt(
                attempt_id,
                prefrontal_core::consult::AttemptTrigger::ReplyRejected,
                now,
            )
            .unwrap();
    }

    fn reported_decision_id(attempt: &LlmAttemptRecord) -> Option<String> {
        attempt
            .registry_context_json
            .as_deref()
            .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
            .and_then(|context| {
                context
                    .get("decisionId")
                    .and_then(Value::as_str)
                    .map(str::to_owned)
            })
    }

    /// A gather that replied settles the decision routing recorded for it, exactly
    /// once. The durable mark is what makes "once" true across passes: without it the
    /// same completed attempt would report again on every recovery tick.
    #[tokio::test]
    async fn a_replied_consult_attempt_reports_completed_once() {
        let recorder = Arc::new(FakeRouteCooldownRecorder::default());
        let rt =
            runtime_with_cooldown_recorder(Arc::clone(&recorder) as Arc<dyn RouteCooldownRecorder>);
        let now = now_ms();
        let attempt =
            prepare_routed_gather_attempt(&rt, "ct-route-outcome-done", Some("dec-gather-1"), now);
        settle_gather_replied(&rt, &attempt.attempt_id, now);

        assert_eq!(
            rt.campaign
                .report_consult_route_outcomes(rt.campaign_ports(), now)
                .await,
            1
        );

        assert_eq!(
            *recorder.outcome_calls.lock().unwrap(),
            vec![("dec-gather-1".to_string(), RouteOutcome::Completed, None)]
        );
        assert!(
            rt.store
                .list_unreported_route_outcomes()
                .unwrap()
                .is_empty(),
            "a reported attempt is marked and leaves the reporter's page"
        );

        assert_eq!(
            rt.campaign
                .report_consult_route_outcomes(rt.campaign_ports(), now)
                .await,
            0
        );
        assert_eq!(
            recorder.outcome_calls.lock().unwrap().len(),
            1,
            "a second pass must not report the same decision again"
        );
    }

    /// A report routing fails to take leaves the row unmarked, so the outcome is not
    /// lost: the first pass after its backoff reports it again. This is why the mark
    /// is written after the report and never before.
    #[tokio::test]
    async fn a_refused_report_leaves_the_attempt_for_the_next_pass() {
        let recorder = Arc::new(FakeRouteCooldownRecorder::default());
        let rt =
            runtime_with_cooldown_recorder(Arc::clone(&recorder) as Arc<dyn RouteCooldownRecorder>);
        let now = now_ms();
        *recorder.outcome_error.lock().unwrap() = Some("routing module unavailable".to_string());
        let attempt = prepare_routed_gather_attempt(
            &rt,
            "ct-route-outcome-refused-report",
            Some("dec-gather-6"),
            now,
        );
        settle_gather_replied(&rt, &attempt.attempt_id, now);

        assert_eq!(
            rt.campaign
                .report_consult_route_outcomes(rt.campaign_ports(), now)
                .await,
            0
        );
        assert_eq!(
            rt.store.list_unreported_route_outcomes().unwrap().len(),
            1,
            "a refused report must leave the attempt unmarked"
        );

        *recorder.outcome_error.lock().unwrap() = None;
        assert_eq!(
            rt.campaign
                .report_consult_route_outcomes(rt.campaign_ports(), now)
                .await,
            0,
            "a failed report waits out its backoff"
        );
        assert_eq!(
            rt.campaign
                .report_consult_route_outcomes(rt.campaign_ports(), now + 30_000)
                .await,
            1
        );
        assert!(rt
            .store
            .list_unreported_route_outcomes()
            .unwrap()
            .is_empty());
        let calls = recorder.outcome_calls.lock().unwrap();
        assert_eq!(calls.len(), 2, "the refused attempt and its retry");
        assert!(calls
            .iter()
            .all(|(decision_id, outcome, _)| decision_id == "dec-gather-6"
                && *outcome == RouteOutcome::Completed));
    }

    /// A reply the gather decoder refused is output-quality evidence, not an
    /// availability failure. Routing still records the decoder's refusal code.
    #[tokio::test]
    async fn a_decoder_refusal_reports_a_contract_error_naming_its_code() {
        let recorder = Arc::new(FakeRouteCooldownRecorder::default());
        let rt =
            runtime_with_cooldown_recorder(Arc::clone(&recorder) as Arc<dyn RouteCooldownRecorder>);
        let now = now_ms();
        let attempt = prepare_routed_gather_attempt(
            &rt,
            "ct-route-outcome-refused",
            Some("dec-gather-2"),
            now,
        );
        rt.store
            .record_attempt_error(
                &attempt.attempt_id,
                &json!({
                    "code": "gather_output_invalid",
                    "class": "permanent",
                    "message": "final JSON was not the gather output shape",
                })
                .to_string(),
                now,
            )
            .unwrap();
        settle_attempt_failed(&rt, &attempt.attempt_id, now);

        assert_eq!(
            rt.campaign
                .report_consult_route_outcomes(rt.campaign_ports(), now)
                .await,
            1
        );

        assert_eq!(
            *recorder.outcome_calls.lock().unwrap(),
            vec![(
                "dec-gather-2".to_string(),
                RouteOutcome::ContractError,
                Some("gather_output_invalid".to_string())
            )]
        );
    }

    #[tokio::test]
    async fn structured_output_and_aggregator_contract_failures_do_not_charge_route_health() {
        for code in [
            "classifier_output_invalid",
            "campaign_plan_schema_rejected",
            "proposal_schema_rejected",
            "discussion_repost",
            "member_reply_unparseable",
            "member_reply_schema",
            "member_reply_invalid",
            "member_verdict_not_normalizable",
            "member_verdict_invalid_shape",
            "aggregator_reply_unparseable",
            "aggregator_reply_schema",
            "aggregator_reply_invalid",
            "aggregator_assessment_reask",
            SPEC_CHAIR_SUPPLY_REASK_CODE,
            SPEC_CHAIR_SUPPLY_CORRECTION_INVALID_CODE,
            "aggregator_emission_postcondition",
            "structured_output_validation_failed",
            "replace_section_format",
            "ruling_application_refused",
            "owner_replacement_protected",
            "ruling_unrevised_sections",
            "ruling_fold_guard",
            "ruling_move_guard",
            "fold_over_budget",
            "merge_output_unparseable",
            "synthesizer_output_unparseable",
            "synthesizer_output_invalid",
            "gather_output_invalid",
            "future_phase_contract",
        ] {
            let error = json!({
                "code": code,
                "structured_output": {"validation": "failed"},
            })
            .to_string();
            let (outcome, label) =
                consult_route_outcome_for_terminal(LlmAttemptState::Failed, Some(&error), 1_000)
                    .unwrap();
            assert_eq!(outcome, RouteOutcome::ContractError, "{code}");
            assert_eq!(label.as_deref(), Some(code));
            crate::routing_fixture_bodies::assert_request(
                "contract_backoff",
                json!({"requests":crate::routing_fixture_bodies::outcome_requests("fixture-contract",outcome,label.clone()).await}),
            );
            if code != "future_phase_contract" {
                let error = json!({"code": code}).to_string();
                assert_eq!(
                    consult_route_outcome_for_terminal(
                        LlmAttemptState::Failed,
                        Some(&error),
                        1_000
                    )
                    .unwrap()
                    .0,
                    RouteOutcome::ContractError,
                    "{code}"
                );
            }
        }
        for error in [
            json!({"code": "confirmed_terminal_no_output", "provider": {"class": "permanent", "status": 400}}),
            json!({"code": "send_failed", "provider": {"status": 503}}),
        ] {
            let (outcome, label) = consult_route_outcome_for_terminal(
                LlmAttemptState::Failed,
                Some(&error.to_string()),
                1_000,
            )
            .unwrap();
            assert!(matches!(
                outcome,
                RouteOutcome::Error | RouteOutcome::SessionError
            ));
            crate::routing_fixture_bodies::assert_request(
                "provider_backoff",
                json!({"requests":crate::routing_fixture_bodies::outcome_requests("fixture-provider",outcome,label.clone()).await}),
            );
        }
    }

    #[tokio::test]
    async fn a_transient_attempt_reports_typed_provider_evidence_separately_from_its_label() {
        let recorder = Arc::new(FakeRouteCooldownRecorder::default());
        let rt = runtime_with_cooldown_recorder(recorder.clone());
        let now = now_ms();
        let attempt = prepare_routed_gather_attempt(
            &rt,
            "typed-transient-attempt",
            Some("typed-transient-attempt"),
            now,
        );
        rt.store
            .record_attempt_error(
                &attempt.attempt_id,
                &json!({
                    "code":"confirmed_terminal_no_output", "provider":{
                        "class":"transient", "provider_code":"server_is_overloaded", "status":503,
                        "message":"opaque provider diagnostic"
                    }
                })
                .to_string(),
                now,
            )
            .unwrap();
        settle_attempt_failed(&rt, &attempt.attempt_id, now);
        assert_eq!(
            rt.campaign
                .report_consult_route_outcomes(rt.campaign_ports(), now)
                .await,
            1
        );
        let calls = recorder.provider_outcome_calls.lock().unwrap();
        assert_eq!(calls.len(), 1);
        assert_eq!(calls[0].1.error_class.as_deref(), Some("transient"));
        assert_eq!(
            calls[0].1.provider_code.as_deref(),
            Some("server_is_overloaded")
        );
        assert_eq!(
            recorder.outcome_calls.lock().unwrap()[0].2.as_deref(),
            Some("confirmed_terminal_no_output")
        );
    }

    /// A provider rate-limit refusal reports the horizon the provider stated, so
    /// routing installs the same wall a cooldown write would have installed instead
    /// of merely counting one more failure.
    #[tokio::test]
    async fn a_rate_limited_attempt_reports_the_quota_horizon_it_was_given() {
        let recorder = Arc::new(FakeRouteCooldownRecorder::default());
        let rt =
            runtime_with_cooldown_recorder(Arc::clone(&recorder) as Arc<dyn RouteCooldownRecorder>);
        let now = now_ms();
        let attempt =
            prepare_routed_gather_attempt(&rt, "ct-route-outcome-quota", Some("dec-gather-3"), now);
        rt.store
            .record_attempt_error(
                &attempt.attempt_id,
                &json!({
                    "code": "confirmed_terminal_no_output",
                    "provider": {
                        "class": "provider",
                        "status": 429,
                        "retry_after_secs": 300.0,
                        "message": "rate limit reached for this model",
                    },
                })
                .to_string(),
                now,
            )
            .unwrap();
        settle_attempt_failed(&rt, &attempt.attempt_id, now);

        assert_eq!(
            rt.campaign
                .report_consult_route_outcomes(rt.campaign_ports(), now)
                .await,
            1
        );

        assert_eq!(
            *recorder.outcome_calls.lock().unwrap(),
            vec![(
                "dec-gather-3".to_string(),
                RouteOutcome::QuotaExhausted {
                    retry_after_secs: 300
                },
                Some("confirmed_terminal_no_output".to_string())
            )]
        );
    }

    /// Routing accepts `quota_exhausted` only with a positive `retryAfterSecs` and
    /// refuses any other value as `invalid_request: unknown outcome`. A provider 429
    /// whose retry hint is under one second (`retry_after_ms: 800`) used to round
    /// down to zero, so its report could never be accepted.
    #[tokio::test]
    async fn a_sub_second_rate_limit_hint_reports_a_quota_outcome_routing_accepts() {
        let recorder = Arc::new(FakeRouteCooldownRecorder::default());
        let rt =
            runtime_with_cooldown_recorder(Arc::clone(&recorder) as Arc<dyn RouteCooldownRecorder>);
        let now = now_ms();
        let attempt = prepare_routed_gather_attempt(
            &rt,
            "ct-route-outcome-subsecond",
            Some("dec-gather-subsecond"),
            now,
        );
        rt.store
            .record_attempt_error(
                &attempt.attempt_id,
                &json!({
                    "code": "confirmed_terminal_no_output",
                    "provider": {
                        "class": "provider",
                        "status": 429,
                        "retry_after_ms": 800,
                        "message": "rate limit reached for this model",
                    },
                })
                .to_string(),
                now,
            )
            .unwrap();
        settle_attempt_failed(&rt, &attempt.attempt_id, now);
        rt.campaign
            .report_consult_route_outcomes(rt.campaign_ports(), now)
            .await;
        assert_eq!(
            *recorder.outcome_calls.lock().unwrap(),
            vec![(
                "dec-gather-subsecond".to_string(),
                RouteOutcome::QuotaExhausted {
                    retry_after_secs: 1
                },
                Some("confirmed_terminal_no_output".to_string())
            )]
        );
    }

    /// A report routing refuses for good (`invalid_request` here, the answer routing
    /// gives a body it can't accept) is dropped after one try: asking again can't
    /// succeed. It used to stay listed, be sent on every pass, and hold the consult
    /// owner at a 30 s cadence instead of its ten-minute idle sweep.
    #[tokio::test]
    async fn a_report_routing_refuses_for_good_is_dropped_and_holds_no_owner_wake() {
        let recorder = Arc::new(FakeRouteCooldownRecorder::default());
        let rt =
            runtime_with_cooldown_recorder(Arc::clone(&recorder) as Arc<dyn RouteCooldownRecorder>);
        let now = now_ms();
        let id = "ct-route-outcome-refused-for-good";
        let attempt = prepare_routed_gather_attempt(&rt, id, Some("dec-gather-invalid"), now);
        settle_gather_replied(&rt, &attempt.attempt_id, now);
        *recorder.outcome_error.lock().unwrap() = Some(
            "route.set_decision_outcome handler error invalid_request: unknown outcome 'quota_exhausted'"
                .to_string(),
        );
        // Hold the consult's drive claim so the owner pass does only its sweeps.
        let _claim = rt.campaign.consult.claim_drive(id).unwrap();
        let mut holds = Vec::new();
        for _ in 0..5 {
            rt.campaign
                .run_consult_owner_pass(rt.owned_campaign_ports())
                .await
                .unwrap();
            holds.push(rt.campaign.consult.recovery_deadline(now_ms()));
            rt.campaign.consult.consume_recovery_deadlines(i64::MAX - 1);
        }
        assert_eq!(
            recorder.outcome_calls.lock().unwrap().len(),
            1,
            "routing is asked once"
        );
        assert!(rt
            .store
            .list_unreported_route_outcomes()
            .unwrap()
            .is_empty());
        assert_eq!(holds, vec![None; 5], "no owner wake is held for it");
    }

    /// A report routing fails to take for a reason a later try may get past (routing
    /// unreachable) is tried again on its own backoff, 30 s then 60 s, rather than on
    /// every pass; the consult owner's wake follows that backoff, and no wake is held
    /// once the report lands.
    #[tokio::test]
    async fn a_report_routing_fails_to_take_backs_off_until_it_lands() {
        let recorder = Arc::new(FakeRouteCooldownRecorder::default());
        let rt =
            runtime_with_cooldown_recorder(Arc::clone(&recorder) as Arc<dyn RouteCooldownRecorder>);
        let now = now_ms();
        let attempt = prepare_routed_gather_attempt(
            &rt,
            "ct-route-outcome-backoff",
            Some("dec-gather-backoff"),
            now,
        );
        settle_gather_replied(&rt, &attempt.attempt_id, now);
        *recorder.outcome_error.lock().unwrap() = Some("routing module unavailable".to_string());
        let calls = || recorder.outcome_calls.lock().unwrap().len();
        let ports = rt.campaign_ports();

        assert_eq!(
            rt.campaign.report_consult_route_outcomes(ports, now).await,
            0
        );
        assert_eq!(calls(), 1);
        assert_eq!(
            rt.campaign.consult.recovery_deadline(now),
            Some(now + 30_000)
        );
        assert_eq!(
            rt.campaign
                .report_consult_route_outcomes(ports, now + 10_000)
                .await,
            0
        );
        assert_eq!(calls(), 1, "not asked again before its backoff");
        assert_eq!(
            rt.campaign
                .report_consult_route_outcomes(ports, now + 30_000)
                .await,
            0
        );
        assert_eq!(calls(), 2);
        assert_eq!(
            rt.campaign.consult.recovery_deadline(now + 30_000),
            Some(now + 90_000),
            "the backoff doubles"
        );

        *recorder.outcome_error.lock().unwrap() = None;
        assert_eq!(
            rt.campaign
                .report_consult_route_outcomes(ports, now + 90_000)
                .await,
            1
        );
        assert!(rt
            .store
            .list_unreported_route_outcomes()
            .unwrap()
            .is_empty());
        assert_eq!(rt.campaign.consult.recovery_deadline(now + 90_000), None);
    }

    #[tokio::test]
    async fn broca_request_invalid_consult_outcome_is_neutral_and_keeps_both_codes() {
        let wire: Value = serde_json::from_slice(
            crate::runtime_tests::runner::llm_runner_consumer::BROCA_REQUEST_INVALID_GOLDEN,
        )
        .unwrap();
        let now = now_ms();
        let recorder = Arc::new(FakeRouteCooldownRecorder::default());
        let rt = runtime_with_cooldown_recorder(recorder.clone());
        let attempt = prepare_routed_gather_attempt(
            &rt,
            "dec-request-invalid",
            Some("dec-request-invalid"),
            now,
        );
        rt.store
            .record_attempt_error(
                &attempt.attempt_id,
                &json!({"code": "confirmed_terminal_no_output", "provider": wire["error"]})
                    .to_string(),
                now,
            )
            .unwrap();
        settle_attempt_failed(&rt, &attempt.attempt_id, now);
        assert_eq!(
            rt.campaign
                .report_consult_route_outcomes(rt.campaign_ports(), now)
                .await,
            1
        );
        let calls = recorder.outcome_calls.lock().unwrap();
        assert_eq!(calls.len(), 1);
        assert_eq!(calls[0].1, RouteOutcome::Interrupted);
        let label = calls[0].2.as_ref().unwrap();
        assert!(
            label.contains("provider code request_invalid; provider subcode invalid_json_schema;"),
            "{label}"
        );
    }

    /// An account-limit error for a pinned account whose window was spent. Account
    /// and window fields are optional so each test can drop the ones it is about.
    fn account_limit_error(now: i64, account_ref: Option<&str>, window: Option<&str>) -> Value {
        let mut error = json!({
            "class": "transient",
            "message": "429: account limit",
            "status": 429,
            "retry_after_secs": 403_183.0,
            "provider_code": "account_limit_exhausted",
        });
        if let Some(window) = window {
            error["limit_window"] = json!(window);
            error["resets_at_ms"] = json!(now + 403_183_000);
            error["resets_at_source"] = json!("header");
        }
        if let Some(account_ref) = account_ref {
            error["account_ref"] = json!(account_ref);
        }
        error
    }

    /// One exhausted account is not evidence about the model route: the attempt's outcome
    /// is the neutral `interrupted`, with no quota horizon and no failure-streak strike,
    /// Missing identity also stays neutral under the typed account-limit policy;
    /// it cannot authorize a horizon against the model's other accounts.
    #[tokio::test]
    async fn typed_account_limit_outcomes_are_neutral_with_named_window_only_or_unknown_identity() {
        let now = now_ms();
        for (decision, error, expected) in [
            (
                "dec-account-named",
                account_limit_error(now, Some("d4bc9dbc"), Some("seven_day")),
                RouteOutcome::Interrupted,
            ),
            (
                "dec-account-window-only",
                account_limit_error(now, None, Some("seven_day")),
                RouteOutcome::Interrupted,
            ),
            (
                "dec-account-unnamed",
                account_limit_error(now, None, None),
                RouteOutcome::Interrupted,
            ),
        ] {
            let recorder = Arc::new(FakeRouteCooldownRecorder::default());
            let rt = runtime_with_cooldown_recorder(
                Arc::clone(&recorder) as Arc<dyn RouteCooldownRecorder>
            );
            let attempt = prepare_routed_gather_attempt(&rt, decision, Some(decision), now);
            rt.store
                .record_attempt_error(
                    &attempt.attempt_id,
                    &json!({ "code": "confirmed_terminal_no_output", "provider": error })
                        .to_string(),
                    now,
                )
                .unwrap();
            settle_attempt_failed(&rt, &attempt.attempt_id, now);

            assert_eq!(
                rt.campaign
                    .report_consult_route_outcomes(rt.campaign_ports(), now)
                    .await,
                1
            );
            assert_eq!(
                *recorder.outcome_calls.lock().unwrap(),
                vec![(
                    decision.to_string(),
                    expected,
                    Some("confirmed_terminal_no_output".to_string())
                )],
                "{decision}"
            );
        }
    }

    /// A replacement that replays its predecessor's frozen route inherits that
    /// route's decision id, so it inherits the report receipt with it. Without that
    /// inheritance one decision would be reported once per ladder strike.
    #[tokio::test]
    async fn a_same_route_replacement_does_not_report_its_predecessors_decision() {
        let recorder = Arc::new(FakeRouteCooldownRecorder::default());
        let rt =
            runtime_with_cooldown_recorder(Arc::clone(&recorder) as Arc<dyn RouteCooldownRecorder>);
        let now = now_ms();
        let attempt = prepare_routed_gather_attempt(
            &rt,
            "ct-route-outcome-replay",
            Some("dec-gather-4"),
            now,
        );
        rt.store
            .record_attempt_error(
                &attempt.attempt_id,
                &json!({"code": "gather_output_invalid", "class": "permanent"}).to_string(),
                now,
            )
            .unwrap();
        settle_attempt_failed(&rt, &attempt.attempt_id, now);
        assert_eq!(
            rt.campaign
                .report_consult_route_outcomes(rt.campaign_ports(), now)
                .await,
            1
        );
        let predecessor = rt
            .store
            .get_llm_attempt(&attempt.attempt_id)
            .unwrap()
            .unwrap();
        let consult = rt.store.get_consult(&attempt.consult_id).unwrap().unwrap();

        let successor = rt
            .campaign
            .create_consult_successor(rt.campaign_ports(), &consult, &predecessor)
            .unwrap()
            .expect("a same-route successor is created");
        assert_eq!(
            reported_decision_id(&successor),
            Some("dec-gather-4".to_string()),
            "a replay carries the decision that chose the route it replays"
        );
        settle_gather_replied(&rt, &successor.attempt_id, now);

        assert_eq!(
            rt.campaign
                .report_consult_route_outcomes(rt.campaign_ports(), now)
                .await,
            0
        );
        assert_eq!(
            recorder.outcome_calls.lock().unwrap().len(),
            1,
            "the predecessor's report is the only one the shared decision gets"
        );
    }

    /// A reroute selected a NEW route, which is a new decision, and the successor
    /// must report that one. Keeping the predecessor's id would credit the abandoned
    /// route with the replacement's result.
    #[tokio::test]
    async fn a_rerouted_successor_reports_the_decision_that_chose_its_route() {
        let recorder = Arc::new(FakeRouteCooldownRecorder::default());
        let rt =
            runtime_with_cooldown_recorder(Arc::clone(&recorder) as Arc<dyn RouteCooldownRecorder>);
        let now = now_ms();
        let attempt = prepare_routed_gather_attempt(
            &rt,
            "ct-route-outcome-reroute",
            Some("dec-gather-5"),
            now,
        );
        settle_attempt_failed(&rt, &attempt.attempt_id, now);
        let predecessor = rt
            .store
            .get_llm_attempt(&attempt.attempt_id)
            .unwrap()
            .unwrap();
        let consult = rt.store.get_consult(&attempt.consult_id).unwrap().unwrap();

        let prompt_params = json!({});
        let successor = rt
            .campaign
            .create_consult_successor_on_route(
                rt.campaign_ports(),
                &consult,
                &predecessor,
                Some(SelectedSuccessorRoute {
                    route_key: "mock/other",
                    prompt_params: &prompt_params,
                    capacity_key: Some("mock/other"),
                    decision_id: "dec-reroute-5",
                    decision_surface: crate::routing_cooldown::DecisionSurface::Legacy,
                }),
            )
            .unwrap()
            .expect("a rerouted successor is created");
        assert_eq!(
            reported_decision_id(&successor),
            Some("dec-reroute-5".to_string())
        );
        settle_gather_replied(&rt, &successor.attempt_id, now);

        assert_eq!(
            rt.campaign
                .report_consult_route_outcomes(rt.campaign_ports(), now)
                .await,
            1
        );

        assert_eq!(
            *recorder.outcome_calls.lock().unwrap(),
            vec![("dec-reroute-5".to_string(), RouteOutcome::Completed, None)],
            "the new decision is reported; the superseded predecessor's is not"
        );
    }

    /// A gather rerouted from anthropic to openai must not copy the first route's cache
    /// request (`role: primary`, `ttl: 5m`) or lose the gather output ceiling. Broca
    /// refuses an explicit TTL on openai at admission, so such a successor never starts a
    /// run. The successor must carry the cache request and ceiling a first attempt on its
    /// own route would carry.
    #[tokio::test]
    async fn service_tier_consult_successor_uses_the_new_routes_tier() {
        for tier in [Some("fast"), Some("standard"), None] {
            let rt = runtime();
            let now = now_ms();
            let attempt = prepare_routed_gather_attempt_with_payload(
                &rt,
                "ct-tier-successor",
                Some("old-decision"),
                now,
                json!({"prompt":"gather sources","model":{"provider":"openai","model":"old"},"service_tier":"ultrafast"}),
            );
            settle_attempt_failed(&rt, &attempt.attempt_id, now);
            let predecessor = rt
                .store
                .get_llm_attempt(&attempt.attempt_id)
                .unwrap()
                .unwrap();
            let consult = rt.store.get_consult(&attempt.consult_id).unwrap().unwrap();
            let mut params = json!({});
            if let Some(tier) = tier {
                params["service_tier_chosen"] = json!(tier);
            }
            let successor = rt
                .campaign
                .create_consult_successor_on_route(
                    rt.campaign_ports(),
                    &consult,
                    &predecessor,
                    Some(SelectedSuccessorRoute {
                        route_key: "openai/test",
                        prompt_params: &params,
                        capacity_key: Some("openai/test"),
                        decision_id: "new-decision",
                        decision_surface: crate::routing_cooldown::DecisionSurface::Legacy,
                    }),
                )
                .unwrap()
                .unwrap();
            let payload: Value = serde_json::from_str(
                &rt.store
                    .get_llm_attempt_payload(&successor.attempt_id)
                    .unwrap()
                    .unwrap(),
            )
            .unwrap();
            assert_eq!(
                payload.get("service_tier").and_then(Value::as_str),
                tier.filter(|tier| *tier != "standard")
            );
        }
    }

    #[tokio::test]
    async fn a_gather_rerouted_off_anthropic_takes_its_new_routes_cache_and_omits_prefrontal_limits(
    ) {
        let rt = runtime();
        let now = now_ms();
        let attempt = prepare_routed_gather_attempt_with_payload(
            &rt,
            "ct-reroute-cache",
            Some("dec-opus"),
            now,
            json!({
                "prompt": "gather the cited sources",
                "model": {"provider": "anthropic", "model": "claude-opus-5-5", "variant": "high"},
                "generation": {"max_output_tokens": 32000},
                "cache": {"key": "alfonso-gather-old", "role": "primary", "ttl": "5m"},
            }),
        );
        settle_attempt_failed(&rt, &attempt.attempt_id, now);
        let predecessor = rt
            .store
            .get_llm_attempt(&attempt.attempt_id)
            .unwrap()
            .unwrap();
        let consult = rt.store.get_consult(&attempt.consult_id).unwrap().unwrap();
        let prompt_params = json!({"variant": "xhigh"});
        let successor = rt
            .campaign
            .create_consult_successor_on_route(
                rt.campaign_ports(),
                &consult,
                &predecessor,
                Some(SelectedSuccessorRoute {
                    route_key: "openai/gpt-6-luna",
                    prompt_params: &prompt_params,
                    capacity_key: Some("openai/gpt-6-luna"),
                    decision_id: "dec-luna",
                    decision_surface: crate::routing_cooldown::DecisionSurface::Legacy,
                }),
            )
            .unwrap()
            .expect("a rerouted successor is created");
        let payload: Value = serde_json::from_str(
            &rt.store
                .get_llm_attempt_payload(&successor.attempt_id)
                .unwrap()
                .unwrap(),
        )
        .unwrap();
        assert_eq!(
            payload.get("cache"),
            consult_cache_value_for_attempt(
                consult.kind,
                ConsultPhase::Gather,
                "",
                "openai/gpt-6-luna",
                Some("openai")
            )
            .as_ref(),
            "{payload}"
        );
        assert!(payload["cache"].get("ttl").is_none(), "{payload}");
        assert!(payload["cache"].get("role").is_none(), "{payload}");
        assert!(
            payload["generation"].get("max_output_tokens").is_none(),
            "{payload}"
        );
    }

    /// Rows frozen before the successor rebuilt its route members are repaired before
    /// sending; a payload that already fits its route is left byte-identical so a retried
    /// send keeps its identity.
    #[test]
    fn a_frozen_payload_carrying_another_routes_cache_is_repaired_before_sending() {
        let kind = ConsultKind::Spec;
        let mut frozen = json!({
            "model": {"provider": "openai", "model": "gpt-6.1-sol", "variant": "xhigh"},
            "generation": {},
            "cache": {"key": "alfonso-gather-old", "role": "primary", "ttl": "5m"},
        });
        assert!(repair_frozen_route_dependent_payload(
            &mut frozen,
            kind,
            ConsultPhase::Gather,
            "",
            "openai/gpt-6.1-sol",
        ));
        assert_eq!(
            frozen.get("cache"),
            consult_cache_value_for_attempt(
                kind,
                ConsultPhase::Gather,
                "",
                "openai/gpt-6.1-sol",
                Some("openai")
            )
            .as_ref()
        );
        assert!(frozen["generation"].get("max_output_tokens").is_none());
        let repaired = frozen.clone();
        assert!(
            !repair_frozen_route_dependent_payload(
                &mut frozen,
                kind,
                ConsultPhase::Gather,
                "",
                "openai/gpt-6.1-sol",
            ),
            "a repaired payload is stable"
        );
        assert_eq!(frozen, repaired);

        let mut fitting = json!({
            "model": {"provider": "anthropic", "model": "claude-opus-5-5"},
            "generation": {},
            "cache": consult_cache_value_for_attempt(kind, ConsultPhase::Gather, "", "anthropic/claude-opus-5-5", Some("anthropic")),
        });
        let before = fitting.to_string();
        assert!(!repair_frozen_route_dependent_payload(
            &mut fitting,
            kind,
            ConsultPhase::Gather,
            "",
            "anthropic/claude-opus-5-5",
        ));
        assert_eq!(fitting.to_string(), before);

        let mut bedrock = json!({
            "model": {"provider": "bedrock", "model": "claude"},
            "cache": {"key": "aggregator"},
        });
        let before = bedrock.clone();
        assert!(!repair_frozen_route_dependent_payload(
            &mut bedrock,
            ConsultKind::Spec,
            ConsultPhase::Merge,
            "seat-0",
            "anthropic/claude"
        ));
        assert_eq!(bedrock, before);
    }

    /// Broca states its admission verdict in the error detail (`open_failed` with
    /// `class: permanent` for a refused cache TTL). That verdict, not message text,
    /// decides that the send fails now instead of rescheduling to its deadline.
    #[test]
    fn a_send_broca_refused_permanently_at_admission_is_not_retried() {
        use crate::llm_runner_consumer::LlmRunnerConsumerError;
        let refusal = |code: &str, detail: Option<Value>| {
            LlmRunnerConsumerError::Module {
            method: "session.send".into(),
            code: code.into(),
            message: "open failed: run resolution failed: provider 'openai' uses prompt-cache hints and does not support explicit cache ttl '5m'".into(),
            detail,
        }
        };
        let permanent = refusal("open_failed", Some(json!({"class": "permanent"})));
        assert!(crate::llm_runner_consumer::is_permanent_send_refusal(
            &permanent
        ));
        // `open_failed` is final by its code: the class absent, opposite or unknown
        // reads the same.
        for detail in [
            Some(json!({"class": "transient"})),
            Some(json!({"class": "sideways"})),
            None,
        ] {
            assert!(crate::llm_runner_consumer::is_permanent_send_refusal(
                &refusal("open_failed", detail)
            ));
        }
        assert!(!crate::llm_runner_consumer::is_permanent_send_refusal(
            &LlmRunnerConsumerError::Message("connection reset by peer".into())
        ));
    }

    /// A reply the decoder could not read and a provider refusing the request are both
    /// recorded `permanent`, but the cancel-grace log must not call the first a provider
    /// refusal: that label points the reader at the wrong side.
    #[test]
    fn a_decoder_refusal_is_not_labelled_a_provider_refusal() {
        let decoder = json!({
            "code": "gather_output_invalid",
            "class": "permanent",
            "message": "unknown field `path_note`, expected one of `id`, `what`, `why`, `detail`",
        })
        .to_string();
        let label = permanent_attempt_error_label(Some(&decoder)).unwrap();
        assert!(!label.contains("provider"), "{label}");
        assert!(label.contains("undecodable"), "{label}");
        assert!(
            label.contains("gather_output_invalid: unknown field `path_note`"),
            "{label}"
        );

        let provider = json!({
            "code": "invalid_request_error",
            "provider": {"class": "permanent", "message": "400"},
        })
        .to_string();
        assert_eq!(
            permanent_attempt_error_label(Some(&provider)).as_deref(),
            Some("permanent provider refusal")
        );
        assert_eq!(
            permanent_attempt_error_label(Some(r#"{"code":"x","class":"transient"}"#)),
            None
        );

        let owner_mismatch = json!({
            "code": "scope_owner_mismatch",
            "class": "permanent",
            "message": "presented_principal=reserved:other, owner=reserved:prefrontal-core",
        })
        .to_string();
        assert!(provider_error_is_permanent(Some(&owner_mismatch)));
        let owner_label = permanent_attempt_error_label(Some(&owner_mismatch)).unwrap();
        assert!(!owner_label.contains("provider refusal"), "{owner_label}");
        assert!(
            owner_label.contains("scope_owner_mismatch"),
            "{owner_label}"
        );
    }

    /// When every gather attempt failed, the consult falls back and its panel
    /// reviews whatever the package already holds. The consult detail must say so in
    /// words, so a head can tell such a review from one backed by a gather.
    #[tokio::test]
    async fn the_consult_detail_names_a_gather_that_never_succeeded() {
        let rt = runtime();
        let now = now_ms();
        let attempt = prepare_routed_gather_attempt(&rt, "ct-gather-provenance", None, now);
        settle_attempt_failed(&rt, &attempt.attempt_id, now);
        rt.store
            .apply_attempt_fallback(&attempt.attempt_id, now)
            .unwrap();
        let detail = rt
            .campaign
            .consult_runtime_consult_get_query_seam(
                rt.campaign_ports(),
                json!({"consultId": "ct-gather-provenance"}),
            )
            .unwrap();
        let provenance = &detail["gatherProvenance"];
        assert_eq!(provenance["status"], "none_succeeded", "{detail}");
        assert_eq!(
            provenance["text"],
            "gather: none succeeded (1 attempt); review runs on no evidence units"
        );
    }

    #[test]
    fn gather_provenance_text_names_the_included_files_basis() {
        assert_eq!(
            gather_provenance_view(Some(true), true, true, &[], 43, 0)["text"],
            "gather: none succeeded (0 attempts); review runs on 43 included files only"
        );
        assert_eq!(
            gather_provenance_view(Some(false), false, false, &[], 3, 0)["status"],
            "skipped_by_plan"
        );
        assert_eq!(
            gather_provenance_view(Some(true), true, false, &[], 43, 35)["text"],
            "gather: performed; review runs on 43 included files and 35 other evidence units"
        );
        assert_eq!(
            gather_provenance_view(Some(true), false, false, &[], 43, 0)["status"],
            "not_finished"
        );
    }

    #[tokio::test]
    async fn recovery_due_lane_claims_a_starved_prepared_attempt_in_one_pass() {
        // Recovery pages consults by a rotating cursor (CONSULT_BUDGET per tick).
        // With more live consults than fit one page, a prepared merge aggregator
        // leg can wait for the rotation even though the scan query matches its row.
        // The global due lane must claim the attempt within ONE recovery pass
        // regardless of rotation position.
        let rt = runtime();
        let now = now_ms();
        // Twelve decoy consults push the target out of the 8-consult page.
        for n in 0..12 {
            create_runtime_consult(&rt, &format!("ct-decoy-{n:02}"), &[]);
        }
        // Sorts after every decoy, so the rotation page never reaches it.
        let spec_id = "ct-z-starved";
        seed_spec_merge_shape(&rt, spec_id, now);
        let attempt = prepare_spec_aggregator_attempt(&rt, spec_id, now - 700_000, now);
        *rt.campaign.consult_probe_script.lock().unwrap() = Some(completed_probe_script(
            aggregator_reply_read_snapshot("{}", now),
        ));

        rt.campaign
            .run_consult_recovery(rt.owned_campaign_ports())
            .await;

        let stored = rt
            .store
            .get_llm_attempt(&attempt.attempt_id)
            .unwrap()
            .unwrap();
        assert_eq!(
            stored.state,
            LlmAttemptState::Sent,
            "the due lane must dispatch the starved prepared attempt in one pass"
        );
        assert!(stored.sent_at.is_some());
    }

    #[tokio::test]
    async fn preparing_a_merge_attempt_kicks_the_consult_into_immediate_send() {
        // The 30-second prepare quantum: the drive pass that prepares an attempt
        // exits on the phase driver's Ok(false) without re-checking due attempts,
        // so the send used to wait for the next recovery tick. The prepare-site
        // kick must dispatch the send immediately.
        let rt = runtime();
        let spec_id = "ct_spec_kick_send";
        let now = now_ms();
        seed_spec_merge_shape(&rt, spec_id, now);
        // Scripted engine: the send is acknowledged, and run.status stays Active
        // afterwards so the probe arm leaves the attempt parked in 'sent' (a
        // completed status would let the same pass harvest it, racing the poll).
        *rt.campaign.consult_probe_script.lock().unwrap() = Some(ConsultProbeScript {
            send_acknowledged: true,
            status: LlmRunnerStatusSnapshot {
                state: Some(LlmRunnerLineageRunState::Active),
                reason: None,
                error: None,
                usage: None,
                ..Default::default()
            },
            read: aggregator_reply_read_snapshot("", now),
        });

        // The pass prepares the aggregator attempt and exits; the prepare-site
        // kick re-drives the consult and dispatches the send.
        rt.campaign
            .drive_consult(rt.owned_campaign_ports(), spec_id)
            .await;

        let attempt_id = consult_attempt_id(spec_id, ConsultPhase::Merge, 0, "spec-aggregator", 1);
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(5);
        let sent = loop {
            if let Some(attempt) = rt.store.get_llm_attempt(&attempt_id).unwrap() {
                if attempt.state == LlmAttemptState::Sent {
                    break attempt;
                }
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "the prepare-site kick never dispatched the send"
            );
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        };
        assert!(sent.sent_at.is_some());
        assert!(sent.cancel_requested_at.is_none());
    }

    #[test]
    fn oneshot_sends_stay_cache_marker_free_for_anthropic() {
        for phase in [
            ConsultPhase::Classify,
            ConsultPhase::Plan,
            ConsultPhase::Synthesize,
        ] {
            assert_eq!(
                get_consult_cache_value_for_kind(
                    ConsultKind::Verdict,
                    phase,
                    "anthropic/claude-sonnet",
                    Some("anthropic")
                ),
                Some(json!({"mode": "none"}))
            );
        }
    }

    pub(super) fn seed_panel_snapshot(
        runtime: &ManagerRuntime,
        id: &str,
        class: &str,
        size: usize,
    ) -> ConsultSnapshot {
        let consult = create_runtime_consult(runtime, id, &[]);
        let conn = rusqlite::Connection::open(&runtime.core_ctx.sqlite_path).unwrap();
        conn.execute(
            "UPDATE consult SET phase='gather', phase_epoch=1, selection_mode='n_pick', classified_plan_json=?1 WHERE consult_id=?2",
            rusqlite::params![executable_panel_envelope(class, size), consult.consult_id],
        )
        .unwrap();
        drop(conn);
        runtime
            .store
            .get_consult_snapshot(&consult.consult_id)
            .unwrap()
            .unwrap()
    }

    async fn consult_review_outputs(
        id: &str,
        planned: usize,
        failures: &[(usize, Value)],
        admitted: usize,
    ) -> (String, String) {
        let recorder = Arc::new(FakeRouteCooldownRecorder::default());
        *recorder.panel_select_result.lock().unwrap() = Some(Ok(selected_panel(admitted, None)));
        let runtime = runtime_with_cooldown_recorder(recorder);
        let snapshot = seed_panel_snapshot(&runtime, id, "EVALUATE", planned);
        assert!(runtime
            .campaign
            .select_and_enter_fanout(runtime.owned_campaign_ports(), &snapshot)
            .await
            .unwrap());
        let snapshot = runtime.store.get_consult_snapshot(id).unwrap().unwrap();
        assert!(!runtime
            .campaign
            .drive_consult_fanout(runtime.owned_campaign_ports(), &snapshot)
            .await
            .unwrap());
        let snapshot = runtime.store.get_consult_snapshot(id).unwrap().unwrap();
        let conn = rusqlite::Connection::open(&runtime.core_ctx.sqlite_path).unwrap();
        for attempt in snapshot
            .attempts
            .iter()
            .filter(|attempt| attempt.phase == ConsultPhase::Fanout)
        {
            let slot = member_slot(&attempt.subject_key).unwrap();
            if let Some((_, error)) = failures
                .iter()
                .find(|(failed_slot, _)| *failed_slot == slot)
            {
                conn.execute(
                    "UPDATE llm_attempt SET state='failed',error_json=?2 WHERE attempt_id=?1",
                    rusqlite::params![attempt.attempt_id, error.to_string()],
                )
                .unwrap();
            } else {
                runtime
                    .store
                    .transition_llm_attempt(
                        &attempt.attempt_id,
                        prefrontal_core::consult::AttemptTrigger::SendAcknowledged,
                        now_ms(),
                    )
                    .unwrap();
                runtime.store.record_member_verdict(&attempt.attempt_id, &attempt.subject_key, &json!({
                    "member_id": attempt.subject_key, "round": 0, "verdict_status": "final",
                    "based_on": "P0", "basis_watermark": 0, "claims": [], "residual_gaps": [], "narrative": "Review delivered.",
                }).to_string(), "[]", now_ms()).unwrap();
            }
        }
        drop(conn);
        let snapshot = runtime.store.get_consult_snapshot(id).unwrap().unwrap();
        runtime
            .store
            .transition_consult(
                id,
                ConsultPhase::Fanout,
                snapshot.consult.phase_epoch,
                ConsultPhase::Synthesize,
                -1,
                now_ms(),
            )
            .unwrap();
        let snapshot = runtime.store.get_consult_snapshot(id).unwrap().unwrap();
        runtime
            .store
            .register_inbox_test_heads_for_parents()
            .unwrap();
        runtime
            .campaign
            .terminalize_consult(
                runtime.owned_campaign_ports(),
                &snapshot,
                ConsultPhase::Done,
                "completed",
                None,
            )
            .await
            .unwrap();
        let report = std::fs::read_to_string(runtime.core_ctx.project_root.join(format!(
            ".cortexkit/prefrontal/task-outputs/consult-{id}.md"
        )))
        .unwrap();
        let notice: Value = serde_json::from_str(
            &crate::inbox::family_a::legacy_notice_payload_for_tests(
                &runtime.store,
                &format!("notify-consult-{id}"),
            )
            .unwrap()
            .payload_json,
        )
        .unwrap();
        crate::effect_dispatch::require_notify_parent_envelopes("notify_parent", &notice).unwrap();
        (
            report,
            notice["parts"][0]["text"].as_str().unwrap().to_string(),
        )
    }

    fn consult_review_notice_body(notice: &str) -> &str {
        let body = notice
            .strip_prefix("<system-reminder>\n")
            .and_then(|body| body.strip_suffix("\n</system-reminder>"))
            .unwrap_or_else(|| panic!("consult notice must be fully wrapped: {notice}"));
        assert_eq!(notice, system_reminder(body));
        body
    }

    #[tokio::test]
    async fn consult_review_one_of_four_pins_both_first_lines_in_seat_order() {
        let (report, notice) = consult_review_outputs("ct-review-one", 4, &[
            (3, json!({"code":"confirmed_terminal_no_output", "provider":{"provider_code":"access_terminated_error"}})),
            (1, json!({"code":"provider_refused", "detail":"safety policy"})),
            (2, json!({"code":"send_refused", "provider":{"provider_code":"account_limit_exhausted"}})),
        ], 4).await;
        let expected = "Reviewed by 1 of 4 planned models. mock/member-1 refused the request. mock/member-2 was out of quota. mock/member-3 was unavailable. This is one model's view, not a panel's.";
        assert_eq!(report.lines().next(), Some(expected));
        assert_eq!(
            consult_review_notice_body(&notice).lines().next(),
            Some(expected)
        );
        assert_eq!(report.matches("Reviewed by ").count(), 1);
        assert_eq!(notice.matches("Reviewed by ").count(), 1);
    }

    #[tokio::test]
    async fn consult_review_two_of_three_pins_stored_failure_code() {
        let (report, notice) = consult_review_outputs(
            "ct-review-two",
            3,
            &[(
                0,
                json!({"code":"member_verdict_decode_refused", "class":"permanent"}),
            )],
            3,
        )
        .await;
        let expected = "Reviewed by 2 of 3 planned models. mock/member-0 failed: member_verdict_decode_refused.";
        assert_eq!(report.lines().next(), Some(expected));
        assert_eq!(
            consult_review_notice_body(&notice).lines().next(),
            Some(expected)
        );
        assert!(!report.contains("This is one model's view"));
        assert!(!notice.contains("This is one model's view"));
    }

    #[tokio::test]
    async fn consult_review_full_panel_pins_unchanged_first_lines() {
        let (report, notice) = consult_review_outputs("ct-review-full", 3, &[], 3).await;
        assert_eq!(
            report.lines().next(),
            Some("# Athena consult ct-review-full ended in phase done (completed)")
        );
        assert_eq!(
            consult_review_notice_body(&notice).lines().next(),
            Some("Athena consult ct-review-full ended in phase done (completed).")
        );
        assert!(!report.contains("Reviewed by "));
        assert!(!notice.contains("Reviewed by "));
    }

    #[tokio::test]
    async fn consult_review_unfilled_positions_do_not_invent_models() {
        let (report, notice) = consult_review_outputs("ct-review-unfilled", 4, &[], 2).await;
        let expected = "Reviewed by 2 of 4 planned models. 2 planned seats could not be filled with an available model.";
        assert_eq!(report.lines().next(), Some(expected));
        assert_eq!(
            consult_review_notice_body(&notice).lines().next(),
            Some(expected)
        );
        let (report, notice) = consult_review_outputs("ct-review-unfilled-one", 3, &[], 2).await;
        let expected = "Reviewed by 2 of 3 planned models. 1 planned seat could not be filled with an available model.";
        assert_eq!(report.lines().next(), Some(expected));
        assert_eq!(
            consult_review_notice_body(&notice).lines().next(),
            Some(expected)
        );
    }

    #[test]
    fn consult_review_failure_kinds_pin_exact_sentences() {
        assert_eq!(
            missing_model_review_reason("mock/model", "provider_refused"),
            "mock/model refused the request."
        );
        for code in [
            "account_limit_exhausted",
            "quota_exhausted",
            "provider_quota_error",
            "billing_exhausted",
            "insufficient_quota",
        ] {
            assert_eq!(
                missing_model_review_reason("mock/model", code),
                "mock/model was out of quota."
            );
        }
        for code in [
            "unavailable",
            "not_available",
            "excluded",
            "excluded_by_operator",
            "deprecated_upstream",
            "missing_fact",
            "routing_refused",
            "no_replacement_available",
            "route_unavailable_until",
            "access_terminated_error",
        ] {
            assert_eq!(
                missing_model_review_reason("mock/model", code),
                "mock/model was unavailable."
            );
        }
        assert_eq!(
            missing_model_review_reason("mock/model", "rate_limited"),
            "mock/model failed: rate_limited."
        );
        assert_eq!(
            missing_model_review_reason("mock/model", "member_verdict_decode_refused"),
            "mock/model failed: member_verdict_decode_refused."
        );
    }

    fn panel_selection_refusal_specimen() -> Value {
        serde_json::from_str(include_str!(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../../test-vectors/consult-panel-selection-refusals.json"
        )))
        .unwrap()
    }

    fn seed_selection_refusal_snapshot(
        runtime: &ManagerRuntime,
        id: &str,
        shortfall: &Value,
    ) -> ConsultSnapshot {
        let specimen = panel_selection_refusal_specimen();
        let attempt_id = format!("classify-{id}");
        create_runtime_consult(runtime, id, &[]);
        runtime
            .store
            .prepare_llm_attempt(
                &PrepareLlmAttemptInput {
                    attempt_id: attempt_id.clone(),
                    consult_id: id.into(),
                    phase: ConsultPhase::Classify,
                    round: -1,
                    subject_key: "classifier".into(),
                    attempt_n: 1,
                    input_evidence_watermark: 0,
                    payload_digest: payload_digest("{}").unwrap(),
                    send_payload_json: "{}".into(),
                    registry_context_json: None,
                    session_id: format!("session-{id}"),
                    send_id: format!("send-{id}"),
                    next_action_at: now_ms(),
                },
                now_ms(),
            )
            .unwrap();
        let conn = rusqlite::Connection::open(&runtime.core_ctx.sqlite_path).unwrap();
        conn.execute(
            "UPDATE llm_attempt SET state='replied',sent_at=1,settled_at=2 WHERE attempt_id=?1",
            [&attempt_id],
        )
        .unwrap();
        conn.execute("UPDATE consult SET phase='gather',phase_epoch=1,selection_mode='n_pick',classified_plan_json=?2 WHERE consult_id=?1",
            rusqlite::params![id, executable_panel_envelope("AUDIT", specimen["requested"].as_u64().unwrap() as usize)]).unwrap();
        drop(conn);
        let panel = PanelRoundInput {
            consult_id: id.into(),
            round: 0,
            panel_json: specimen["panel"].to_string(),
            runner_up_json: "[]".into(),
            admission_snapshot_ref: "selection-refusal".into(),
            shortfall_json: Some(shortfall.to_string()),
            selection_meta_json: None,
        };
        runtime
            .store
            .record_panel_selection(ConsultPhase::Gather, 1, &panel, now_ms())
            .unwrap();
        let snapshot = runtime.store.get_consult_snapshot(id).unwrap().unwrap();
        assert_eq!(snapshot.attempts.len(), 1);
        assert_eq!(snapshot.attempts[0].phase, ConsultPhase::Classify);
        assert_eq!(snapshot.attempts[0].state, LlmAttemptState::Replied);
        assert!(snapshot.member_verdicts.is_empty());
        snapshot
    }

    #[tokio::test]
    async fn consult_review_selection_refusal_snapshot() {
        let specimen = panel_selection_refusal_specimen();
        for case in specimen["cases"].as_array().unwrap() {
            let runtime = runtime();
            let id = format!("ct-selection-refusal-{}", case["name"].as_str().unwrap());
            let snapshot = seed_selection_refusal_snapshot(&runtime, &id, &case["shortfall"]);
            let round_zero = runtime
                .campaign
                .consult_round_zero(runtime.campaign_ports(), &id)
                .unwrap()
                .unwrap();
            let expected = case["reviewShortfall"].as_str().unwrap();
            assert_eq!(
                consult_review_shortfall(&snapshot, Some(&round_zero), "panel_unavailable")
                    .as_deref(),
                Some(expected)
            );
            let delivery =
                consult_review_delivery(&snapshot, Some(&round_zero), "panel_unavailable").unwrap();
            assert_eq!(
                partition_review_shortfall(&[delivery]).as_deref(),
                case["partitionReviewShortfall"].as_str()
            );
            let seating =
                panel_seating_from_snapshot_round(&snapshot, Some(&round_zero), Some(&[])).unwrap();
            let result = json!({"header":{"panelSeating":seating,"shortfall":case["shortfall"]}});
            assert_eq!(
                consult_panel_refusal_notice(&result, "panel_unavailable", 1000)
                    .unwrap()
                    .1,
                case["refusalNotice"].as_str().unwrap()
            );
            runtime
                .store
                .register_inbox_test_heads_for_parents()
                .unwrap();
            runtime
                .campaign
                .terminalize_consult(
                    runtime.owned_campaign_ports(),
                    &snapshot,
                    ConsultPhase::Failed,
                    "panel_unavailable",
                    None,
                )
                .await
                .unwrap();
            let report = std::fs::read_to_string(runtime.core_ctx.project_root.join(format!(
                ".cortexkit/prefrontal/task-outputs/consult-{id}.md"
            )))
            .unwrap();
            let notice = partition_parent_notice(&runtime, &id);
            assert_eq!(report.lines().next(), Some(expected));
            assert_eq!(
                consult_review_notice_body(&notice).lines().next(),
                Some(expected)
            );
            assert!(
                notice.contains(case["refusalNotice"].as_str().unwrap()),
                "{notice}"
            );
        }
    }

    #[test]
    fn consult_review_selection_causes_preserve_all_recorded_codes_and_counts() {
        let runtime = runtime();
        let snapshot = seed_selection_refusal_snapshot(
            &runtime,
            "ct-selection-codes",
            &json!({"code":"diversity_unmeetable"}),
        );
        let mut round = runtime
            .campaign
            .consult_round_zero(runtime.campaign_ports(), &snapshot.consult.consult_id)
            .unwrap()
            .unwrap();
        // Each code the routing contract defines gets its own sentence, and an
        // unfamiliar code is named as recorded rather than replaced with a guess.
        let expected = |code: &str, seated: usize, requested: usize| {
            match code {
            "diversity_unmeetable" => format!("No model ran: routing found only {seated} of the {requested} planned models from different model families, so it refused the panel."),
            "package_unmeetable" => format!("No model ran: only {seated} of the {requested} planned models can hold this consult's evidence, so routing refused the panel. Send less evidence or narrower line ranges."),
            "floor_unmeetable" => format!("No model ran: only {seated} of the {requested} planned models meet this panel's quality floor right now, so routing refused the panel. Waiting helps only if walled models return; a model below the floor stays below it."),
            "size_reduced" => format!("No model ran: routing could seat only {seated} of the {requested} planned models, fewer than this panel needs."),
            other => format!("No model ran: routing refused the panel ({other}) after seating {seated} of the {requested} planned models."),
        }
        };
        for code in [
            "diversity_unmeetable",
            "package_unmeetable",
            "floor_unmeetable",
            "size_reduced",
            "future_shortfall",
        ] {
            round.shortfall_json = Some(json!({"code":code}).to_string());
            assert_eq!(
                panel_selection_review_reason(Some(&round), 5),
                Some(expected(code, 2, 5))
            );
            round.shortfall_json = Some(json!({"code":code,"requested":7,"seated":1}).to_string());
            assert_eq!(
                panel_selection_review_reason(Some(&round), 5),
                Some(expected(code, 1, 7))
            );
        }
        round.shortfall_json = Some(json!({"code":"size_reduced"}).to_string());
        round.panel_json = "not a panel".into();
        assert_eq!(
            panel_selection_review_reason(Some(&round), 5).as_deref(),
            Some("No model ran: routing refused the panel (size_reduced).")
        );
    }

    #[test]
    fn consult_review_attempted_panel_keeps_failure_summary_and_unstarted_seat_is_not_run() {
        let runtime = runtime();
        let mut snapshot = seed_selection_refusal_snapshot(
            &runtime,
            "ct-selection-partly-run",
            &json!({"code":"size_reduced"}),
        );
        let round = runtime
            .campaign
            .consult_round_zero(runtime.campaign_ports(), &snapshot.consult.consult_id)
            .unwrap()
            .unwrap();
        let mut attempt = snapshot.attempts[0].clone();
        attempt.phase = ConsultPhase::Fanout;
        attempt.round = 0;
        attempt.subject_key = "slot0:anthropic/claude-opus-5-5".into();
        attempt.state = LlmAttemptState::Failed;
        attempt.error_json = Some(json!({"code":"provider_refused"}).to_string());
        snapshot.attempts.push(attempt);
        assert_eq!(consult_review_shortfall(&snapshot, Some(&round), "panel_unavailable").as_deref(), Some(
            "Reviewed by 0 of 5 planned models. anthropic/claude-opus-5-5 refused the request. openai/gpt-6-astra was chosen but never ran. 3 planned seats could not be filled with an available model."));
    }

    #[test]
    fn consult_review_partition_selection_reset_diagnostics_pin_quota_and_nonreset_causes() {
        let specimen = panel_selection_refusal_specimen();
        let diversity = &specimen["cases"][0]["shortfall"];
        let quota = &specimen["cases"][1]["shortfall"];
        let partition = |id: usize, shortfall: &Value| {
            json!({
                "partitionId":id,"terminalReason":"panel_unavailable",
                "panelRefusal":{"requested":5,"seated":2,"shortfall":shortfall},
            })
        };
        let reason = "all_partitions_failed: 0/2";
        let result = json!({"partitions":[partition(1, diversity),partition(2, diversity)]});
        assert_eq!(consult_panel_refusal_notice(&result, reason, 1000).unwrap().1,
            "Failure: all_partitions_failed: 0/2\nPartition 1 panel: 2/5 seats filled\nPartition 2 panel: 2/5 seats filled\nVerdict: none banked");
        let result = json!({"partitions":[partition(1, diversity),partition(2, quota)]});
        assert_eq!(consult_panel_refusal_notice(&result, reason, 1000).unwrap().1,
            "Failure: all_partitions_failed: 0/2\nPartition 1 panel: 2/5 seats filled\nPartition 2 panel: 2/5 seats filled\nRouting checks walled models again: unknown (they may still be walled then)\nWalled models:\n- xai/grok: quota_exhausted (reset unknown)\nVerdict: none banked");
        let mut quota = quota.clone();
        quota["causes"][0]["reset_at_ms"] = json!(61000);
        let result = json!({"partitions":[partition(1, &quota)]});
        assert_eq!(consult_panel_refusal_notice(&result, "all_partitions_failed: 0/1", 1000).unwrap().1,
            "Failure: all_partitions_failed: 0/1\nPartition 1 panel: 2/5 seats filled\nRouting checks walled models again: 1970-01-01 00:01:01 UTC (in 1m 0s) (they may still be walled then)\nWalled models:\n- xai/grok: quota_exhausted (reset 1970-01-01 00:01:01 UTC (in 1m 0s))\nVerdict: none banked");
        let result = json!({"header":{"panelSeating":{"requested":5,"seated":0},"shortfall":{"code":"package_unmeetable"}}});
        assert_eq!(
            consult_panel_refusal_notice(&result, "panel_unavailable", 1000)
                .unwrap()
                .1,
            "Failure: panel_unavailable\nPanel: 0/5 seats filled\nVerdict: none banked"
        );
    }

    fn partition_refusal_specimen() -> Value {
        serde_json::from_str(include_str!(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../prefrontal-core-module/tests/fixtures/partition-panel-unavailable.json"
        )))
        .unwrap()
    }

    async fn seed_terminal_partition_parent(id: &str, survivors: usize) -> Arc<ManagerRuntime> {
        seed_terminal_partition_parent_with_specimen(id, survivors, partition_refusal_specimen())
            .await
    }

    async fn seed_terminal_partition_parent_with_specimen(
        id: &str,
        survivors: usize,
        specimen: Value,
    ) -> Arc<ManagerRuntime> {
        let runtime = seed_partition_parent_awaiting_children(id, survivors, specimen, &[]);
        let snapshot = runtime.store.get_consult_snapshot(id).unwrap().unwrap();
        assert!(runtime
            .campaign
            .drive_partition_parent_await_children(runtime.owned_campaign_ports(), &snapshot)
            .await
            .unwrap());
        runtime
    }

    fn seed_partition_parent_awaiting_children(
        id: &str,
        survivors: usize,
        specimen: Value,
        live_partitions: &[u32],
    ) -> Arc<ManagerRuntime> {
        use prefrontal_core::consult::splitter::{
            split_partition_scope, PartitionFileInput, PartitionFileStatus, PartitionScope,
            PartitionTunables, SplitterDecision, SplitterInput,
        };
        let runtime = runtime();
        // The parent consult's notice is an inbox item for its caller's head.
        runtime
            .store
            .register_inbox_test_heads_for_parents()
            .unwrap();
        create_runtime_consult(&runtime, id, &[]);
        let paths = specimen["legacyParentResult"]["partitions"]
            .as_array()
            .unwrap()
            .iter()
            .map(|partition| partition["fileFence"][0].as_str().unwrap().to_string())
            .collect::<Vec<_>>();
        let input = SplitterInput {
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
                max_partitions: 4,
                max_files_per_partition: 1,
                max_estimated_input_tokens: 100,
            },
        };
        let SplitterDecision::Promoted(plan) = split_partition_scope(&input).unwrap() else {
            panic!("fixture must promote");
        };
        assert_eq!(plan.partitions.len(), 4);
        let conn = rusqlite::Connection::open(&runtime.core_ctx.sqlite_path).unwrap();
        conn.execute(
            "UPDATE consult SET classified_plan_json=?2 WHERE consult_id=?1",
            rusqlite::params![id, executable_panel_envelope("AUDIT", 4)],
        )
        .unwrap();
        let qualified: Value =
            serde_json::from_str(&executable_panel_envelope("AUDIT", 4)).unwrap();
        conn.execute("INSERT INTO classify_attempt (consult_id,plan_json,failure_json,applied_default,attempt_id,created_at) VALUES (?1,?2,NULL,0,?3,?4)",
            rusqlite::params![id, qualified["executedPlan"].to_string(), format!("classify-{id}"), now_ms()]).unwrap();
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
        let snapshot = runtime.store.get_consult_snapshot(id).unwrap().unwrap();
        let envelope =
            seeded_envelope_from_plan_view(snapshot.plan_view.as_ref().unwrap(), &plan.plan_digest)
                .unwrap();
        for partition in &plan.partitions {
            let child = match runtime
                .store
                .create_partition_child(
                    &CreatePartitionChildInput {
                        parent_consult_id: id.to_string(),
                        partition_id: partition.partition_id,
                        generation: partition.generation,
                        envelope: envelope.clone(),
                    },
                    now_ms(),
                )
                .unwrap()
            {
                PartitionCreateOutcome::Created(child) => child,
                _ => panic!("fixture child must be new"),
            };
            if live_partitions.contains(&partition.partition_id) {
                continue;
            }
            if partition.partition_id as usize > survivors {
                let panel = PanelRoundInput {
                    consult_id: child.consult.consult_id.clone(),
                    round: 0,
                    panel_json: specimen["panel"].to_string(),
                    runner_up_json: "[]".into(),
                    admission_snapshot_ref: format!("refused-panel-{}", partition.partition_id),
                    shortfall_json: Some(specimen["shortfall"].to_string()),
                    selection_meta_json: None,
                };
                runtime
                    .store
                    .record_panel_selection(ConsultPhase::Gather, 0, &panel, now_ms())
                    .unwrap();
                runtime
                    .store
                    .terminalize_consult_silent(
                        &child.consult.consult_id,
                        ConsultPhase::Gather,
                        0,
                        ConsultPhase::Failed,
                        "panel_unavailable",
                        now_ms(),
                    )
                    .unwrap();
            } else {
                // Successful rows have banked review prose, unlike the refusal's
                // empty verdicts and diagnostic child_failed sentinel.
                conn.execute("UPDATE consult SET phase='done', terminal_reason='completed' WHERE consult_id=?1",
                    [&child.consult.consult_id]).unwrap();
                conn.execute("INSERT INTO synthesis_result (consult_id,attempt_id,result_json,mechanical,created_at) VALUES (?1,?2,?3,1,?4)",
                    rusqlite::params![child.consult.consult_id, format!("synthesis-{}", child.consult.consult_id),
                        json!({"narrative":format!("Reviewed partition {}: no release blockers.", partition.partition_id)}).to_string(), now_ms()]).unwrap();
            }
        }
        drop(conn);
        runtime
            .store
            .transition_consult(
                id,
                ConsultPhase::Plan,
                snapshot.consult.phase_epoch,
                ConsultPhase::AwaitChildren,
                -1,
                now_ms(),
            )
            .unwrap();
        runtime
    }

    async fn finish_partition_parent(runtime: &ManagerRuntime, id: &str) -> ConsultSnapshot {
        let snapshot = runtime.store.get_consult_snapshot(id).unwrap().unwrap();
        assert!(runtime
            .campaign
            .drive_partition_parent_synthesize(
                Arc::new(runtime.clone()).owned_campaign_ports(),
                &snapshot
            )
            .await
            .unwrap());
        let snapshot = runtime.store.get_consult_snapshot(id).unwrap().unwrap();
        assert!(!runtime
            .campaign
            .drive_partition_parent_synthesize(
                Arc::new(runtime.clone()).owned_campaign_ports(),
                &snapshot
            )
            .await
            .unwrap());
        runtime.store.get_consult_snapshot(id).unwrap().unwrap()
    }

    fn partition_parent_notice(runtime: &ManagerRuntime, id: &str) -> String {
        let (_, payload) = crate::inbox::family_a::notice_for_tests(
            &runtime.store,
            "consult_completion",
            "consult_id",
            id,
        )
        .unwrap();
        payload["parts"][0]["text"].as_str().unwrap().to_string()
    }

    #[tokio::test]
    async fn await_children_survives_retry_backoff_until_the_child_exhausts_its_retries() {
        let id = "ct-partition-child-retry";
        let runtime =
            seed_partition_parent_awaiting_children(id, 0, partition_refusal_specimen(), &[1]);
        let child_id = format!("{id}-p1-g0");
        let parent = runtime.store.get_consult_snapshot(id).unwrap().unwrap();
        let child = runtime
            .store
            .get_consult_snapshot(&child_id)
            .unwrap()
            .unwrap();
        let ports = runtime.owned_campaign_ports();
        let fail_child_drive = || {
            runtime.campaign.escalate_repeated_drive_failure(
                ports.clone(),
                &child_id,
                &child,
                "store_error",
                "database is locked",
            )
        };

        fail_child_drive().await;
        let now = now_ms();
        runtime.campaign.consult.defer_drive_retry(
            &child_id,
            child.consult.phase_epoch,
            now + 30_000,
        );
        assert!(runtime
            .campaign
            .consult_is_drive_cooled(ports.as_ref(), &child_id, now));
        assert!(!runtime.campaign.consult.has_drive_cap(&child_id));

        for _ in 0..11 {
            assert!(!runtime
                .campaign
                .drive_partition_parent_await_children(ports.clone(), &parent)
                .await
                .unwrap());
        }
        assert_eq!(
            runtime.store.get_consult(id).unwrap().unwrap().phase,
            LifecyclePhase::AwaitChildren
        );
        assert_eq!(
            runtime.store.get_consult(&child_id).unwrap().unwrap().phase,
            LifecyclePhase::Gather
        );

        runtime.campaign.consult.clear_drive_retry(&child_id);
        for _ in 2..20 {
            fail_child_drive().await;
        }
        assert_eq!(
            runtime.store.get_consult(&child_id).unwrap().unwrap().phase,
            LifecyclePhase::Gather
        );
        fail_child_drive().await;
        let failed_child = runtime.store.get_consult(&child_id).unwrap().unwrap();
        assert_eq!(failed_child.phase, LifecyclePhase::Failed);
        assert_eq!(failed_child.terminal_reason.as_deref(), Some(
            "drive_failure_exhausted after 20 consecutive failed drive passes: database is locked",
        ));

        assert!(runtime
            .campaign
            .drive_partition_parent_await_children(ports, &parent)
            .await
            .unwrap());
        let finished = finish_partition_parent(&runtime, id).await;
        assert_eq!(finished.consult.phase, LifecyclePhase::Failed);
        let reason = finished.consult.terminal_reason.as_deref().unwrap();
        assert!(
            reason.starts_with("all_partitions_failed: 0/4 partitions have review material"),
            "{reason}"
        );
        let result: Value =
            serde_json::from_str(&finished.synthesis_result.unwrap().result_json).unwrap();
        assert_eq!(
            result["partitions"][0]["terminalReason"],
            json!(failed_child.terminal_reason)
        );
        assert!(partition_parent_notice(&runtime, id).contains("all_partitions_failed:"));
    }

    #[tokio::test]
    async fn partition_wait_checks_existence_and_synthesis_loads_each_assessment_once() {
        use prefrontal_core::consult::assessment::{
            build_partition_assessment_from_rows, PartitionAssessmentRowsInput,
        };

        let id = "ct-partition-assessment-reads";
        let runtime =
            seed_partition_parent_awaiting_children(id, 4, partition_refusal_specimen(), &[4]);
        let ports = runtime.owned_campaign_ports();
        let store = &runtime.store;
        let children = store.list_partition_children(id).unwrap();
        let first = &children[0];
        let assessment = build_partition_assessment_from_rows(PartitionAssessmentRowsInput {
            partition_id: first.consult.partition_id.unwrap(),
            generation: first.consult.partition_generation.unwrap(),
            fence_digest: first.fence_digest.clone(),
            verdict_rows: Vec::new(),
            evidence_statuses: Vec::new(),
            consult_class: ConsultClass::Audit,
            gatherer_failed: false,
            surviving_members: 1,
            panel_of_one: true,
            sentinels: Vec::new(),
            residual_gaps: (0..32)
                .map(|i| format!("{i}: {}", "x".repeat(2048)))
                .collect(),
        })
        .unwrap();
        assert!(assessment.canonical_json.len() > 64 * 1024);
        store
            .record_partition_assessment(&first.consult.consult_id, &assessment, now_ms())
            .unwrap();

        let parent = store.get_consult_snapshot(id).unwrap().unwrap();
        assert!(!runtime
            .campaign
            .drive_partition_parent_await_children(ports.clone(), &parent)
            .await
            .unwrap());
        let bodies = store.partition_assessment_body_read_count();
        let writer = store.writer_access_call_count();
        for _ in 0..2 {
            assert!(!runtime
                .campaign
                .drive_partition_parent_await_children(ports.clone(), &parent)
                .await
                .unwrap());
        }
        assert_eq!(store.partition_assessment_body_read_count() - bodies, 0);
        assert_eq!(
            store.writer_access_call_count() - writer,
            2,
            "one child-list writer entry per visit"
        );

        let last = &children[3].consult;
        store
            .terminalize_consult_silent(
                &last.consult_id,
                ConsultPhase::Gather,
                last.phase_epoch,
                ConsultPhase::Failed,
                "canceled",
                now_ms(),
            )
            .unwrap();
        assert!(runtime
            .campaign
            .drive_partition_parent_await_children(ports.clone(), &parent)
            .await
            .unwrap());
        let parent = store.get_consult_snapshot(id).unwrap().unwrap();
        let bodies = store.partition_assessment_body_read_count();
        assert!(runtime
            .campaign
            .drive_partition_parent_synthesize(ports, &parent)
            .await
            .unwrap());
        assert_eq!(store.partition_assessment_body_read_count() - bodies, 4);
        let parent = store.get_consult_snapshot(id).unwrap().unwrap();
        let result: Value =
            serde_json::from_str(&parent.synthesis_result.unwrap().result_json).unwrap();
        assert_eq!(
            result["partitions"][0]["assessment"],
            json!(assessment.assessment)
        );
        assert_eq!(result["partitions"].as_array().unwrap().len(), 4);
    }

    async fn seed_partition_review_rows(
        id: &str,
        delivered: usize,
        admitted: usize,
    ) -> Arc<ManagerRuntime> {
        let runtime = seed_terminal_partition_parent(id, 4).await;
        let conn = rusqlite::Connection::open(&runtime.core_ctx.sqlite_path).unwrap();
        // Four 4-seat child plans share three model routes; an optional fourth
        // route exercises full delivery. Unequal round counts ensure that repeat
        // verdicts cannot inflate either the model count or the delivered seats.
        let routes = [
            "anthropic-platform/claude-opus-5-5",
            "openai/gpt-6-astra",
            "kimi-code-plan-global/k3.1-pro",
            "mock/fourth",
        ];
        for (part, rounds) in [2, 3, 3, 5].into_iter().enumerate() {
            let child_id = format!("{id}-p{}-g0", part + 1);
            let mut panel = selected_panel(admitted, None).members;
            for (member, route) in panel.iter_mut().zip(routes) {
                member.route_key = route.to_string();
            }
            for round in 0..rounds {
                conn.execute("INSERT INTO panel_round (consult_id,round,panel_json,runner_up_json,admission_snapshot_ref,evidence_watermark,created_at) VALUES (?1,?2,?3,'[]','review-panel',0,?4)",
                    rusqlite::params![child_id, round, serde_json::to_string(&panel).unwrap(), now_ms()]).unwrap();
                for (slot, route) in routes.iter().take(delivered).enumerate() {
                    let key = format!("slot{slot}:{route}");
                    conn.execute("INSERT INTO member_verdict (consult_id,round,member_key,attempt_id,verdict_json,based_on,ingest_flags_json,created_at) VALUES (?1,?2,?3,?4,?5,0,'[]',?6)",
                        rusqlite::params![child_id, round, key, format!("{child_id}-{round}-{slot}"), json!({
                            "member_id":key,"round":round,"verdict_status":"final","based_on":"P0","basis_watermark":0,
                            "claims":[],"residual_gaps":[],"narrative":"Review delivered."
                        }).to_string(), now_ms()]).unwrap();
                }
            }
        }
        drop(conn);
        runtime
    }

    #[tokio::test]
    async fn partition_review_delivered_child_seats_pin_both_first_lines() {
        let id = "ct-partition-review-delivery";
        let runtime = seed_partition_review_rows(id, 3, 3).await;
        let parent = runtime.store.get_consult_snapshot(id).unwrap().unwrap();
        assert!(parent.member_verdicts.is_empty());
        finish_partition_parent(&runtime, id).await;
        let expected = "Reviewed in 4 of 4 parts by 3 models. 12 of 16 planned seats gave a verdict. 1 planned seat could not be filled with an available model (4 parts).";
        let report = std::fs::read_to_string(runtime.core_ctx.project_root.join(format!(
            ".cortexkit/prefrontal/task-outputs/consult-{id}.md"
        )))
        .unwrap();
        let notice = partition_parent_notice(&runtime, id);
        assert_eq!(report.lines().next(), Some(expected));
        assert_eq!(
            consult_review_notice_body(&notice).lines().next(),
            Some(expected)
        );
        assert_eq!(report.matches("Reviewed in ").count(), 1);
        assert_eq!(notice.matches("Reviewed in ").count(), 1);
    }

    #[tokio::test]
    async fn partition_review_full_delivery_omits_shortfall() {
        let id = "ct-partition-review-full";
        let runtime = seed_partition_review_rows(id, 4, 4).await;
        finish_partition_parent(&runtime, id).await;
        let report = std::fs::read_to_string(runtime.core_ctx.project_root.join(format!(
            ".cortexkit/prefrontal/task-outputs/consult-{id}.md"
        )))
        .unwrap();
        assert_eq!(
            report.lines().next(),
            Some("# Athena consult ct-partition-review-full ended in phase done (completed)")
        );
        assert!(!partition_parent_notice(&runtime, id).contains("Reviewed in "));
    }

    #[tokio::test]
    async fn partition_review_uncreated_part_keeps_its_planned_seats() {
        let id = "ct-partition-review-uncreated";
        let runtime = seed_partition_review_rows(id, 4, 4).await;
        let conn = rusqlite::Connection::open(&runtime.core_ctx.sqlite_path).unwrap();
        conn.execute(
            "DELETE FROM consult WHERE consult_id=?1",
            [format!("{id}-p4-g0")],
        )
        .unwrap();
        drop(conn);
        let snapshot = runtime.store.get_consult_snapshot(id).unwrap().unwrap();
        assert_eq!(runtime.campaign.partition_parent_review_shortfall(runtime.campaign_ports(), &snapshot).unwrap().as_deref(), Some("Reviewed in 3 of 4 parts by 4 models. 12 of 16 planned seats gave a verdict. 4 planned seats could not be filled with an available model."));
    }

    #[test]
    fn partition_review_reasons_deduplicate_by_part_and_order_models_first() {
        let parts = (0..4)
            .map(|_| ConsultReviewDelivery {
                planned: 4,
                seats: BTreeSet::from([0]),
                models: BTreeSet::from(["mock/a".to_string()]),
                model_reasons: vec![missing_model_review_reason("mock/x", "quota_exhausted"); 2],
                unfilled: 1,
            })
            .collect::<Vec<_>>();
        assert_eq!(partition_review_shortfall(&parts).as_deref(), Some("Reviewed in 4 of 4 parts by 1 model. 4 of 16 planned seats gave a verdict. mock/x was out of quota (4 parts). 1 planned seat could not be filled with an available model (4 parts). This is one model's view, not a panel's."));
        let empty = ConsultReviewDelivery {
            planned: 4,
            seats: BTreeSet::new(),
            models: BTreeSet::new(),
            model_reasons: vec![],
            unfilled: 4,
        };
        assert_eq!(partition_review_shortfall(&[empty]).as_deref(), Some("Reviewed in 0 of 1 part. No planned seat gave a verdict. 4 planned seats could not be filled with an available model."));
    }

    #[tokio::test]
    async fn partition_parent_detail_counts_all_rounds_without_child_snapshots() {
        let id = "ct-partition-detail-counts";
        let rt = seed_terminal_partition_parent(id, 1).await;
        let conn = rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap();
        let first = format!("{id}-p1-g0");
        let successor = format!("{id}-p1-g1");
        // Keep the original child as inactive history and bind a new generation.
        let envelope = rt
            .store
            .list_partition_children(id)
            .unwrap()
            .into_iter()
            .find(|child| child.consult.consult_id == first)
            .unwrap()
            .envelope;
        conn.execute(
            "UPDATE consult_partition SET active=0 WHERE child_consult_id=?1",
            [&first],
        )
        .unwrap();
        let seed_partition = |partition, generation| {
            conn.execute("INSERT INTO consult_partition (parent_consult_id,partition_id,generation,
                fence_json,fence_digest,estimated_input_tokens,what_changed_json,splitter_basis,
                graph_coverage_basis_points,plan_digest,child_consult_id,created_at)
                SELECT parent_consult_id,?2,?3,fence_json,fence_digest,estimated_input_tokens,what_changed_json,
                splitter_basis,graph_coverage_basis_points,plan_digest,NULL,created_at
                FROM consult_partition WHERE child_consult_id=?1",
                rusqlite::params![first, partition, generation]).expect("seed partition generation");
        };
        seed_partition(1, 1);
        assert!(matches!(
            rt.store
                .create_partition_child(
                    &CreatePartitionChildInput {
                        parent_consult_id: id.into(),
                        partition_id: 1,
                        generation: 1,
                        envelope,
                    },
                    now_ms()
                )
                .unwrap(),
            PartitionCreateOutcome::Created(_)
        ));
        rt.store
            .terminalize_consult_silent(
                &successor,
                ConsultPhase::Gather,
                0,
                ConsultPhase::Failed,
                "no_verdicts",
                now_ms(),
            )
            .unwrap();
        let terminal = finish_partition_parent(&rt, id).await;
        assert!(terminal.consult.phase.is_terminal());
        seed_partition(5, 0);
        let body = json!({"narrative":"x".repeat(128 * 1024)}).to_string();
        conn.execute(
            "UPDATE consult SET prompt_json=?2 WHERE consult_id=?1",
            rusqlite::params![first, body],
        )
        .expect("widen historical prompt");
        conn.execute(
            "UPDATE synthesis_result SET result_json=?2 WHERE consult_id=?1",
            rusqlite::params![first, body],
        )
        .expect("widen historical synthesis");
        for (round, count) in [(0, 1), (2, 2)] {
            conn.execute("INSERT INTO panel_round (consult_id,round,panel_json,runner_up_json,admission_snapshot_ref,evidence_watermark,created_at)
                VALUES (?1,?2,'[]','[]','detail-fixture',0,1000)", rusqlite::params![first, round]).expect("seed historical panel round");
            for slot in 0..count {
                conn.execute("INSERT INTO member_verdict (consult_id,round,member_key,attempt_id,verdict_json,based_on,ingest_flags_json,created_at)
                    VALUES (?1,?2,?3,?4,?5,0,'[]',1000)", rusqlite::params![first, round, format!("slot{slot}:mock/model"), format!("{first}-{round}-{slot}"), body]).expect("seed historical verdict");
            }
        }
        let expected = [(1, 0, 3), (1, 1, 0), (2, 0, 0), (3, 0, 0), (4, 0, 0)].map(|(partition, generation, count)| {
            let child = rt.store.get_consult(&format!("{id}-p{partition}-g{generation}")).unwrap().unwrap();
            json!({"consultId":child.consult_id,"partitionId":partition,"phase":child.phase.token(),"round":child.round,
                "updatedAtMs":child.updated_at,"verdictCount":count,"terminalReason":child.terminal_reason})
        });
        let legacy_reads = rt.store.full_campaign_and_snapshot_reads_for_test()[1];
        let legacy_writers = rt.store.writer_access_call_count();
        let legacy_counts = rt
            .store
            .list_partition_children(id)
            .unwrap()
            .iter()
            .map(|child| {
                rt.store
                    .get_consult_snapshot(&child.consult.consult_id)
                    .unwrap()
                    .unwrap()
                    .member_verdicts
                    .len()
            })
            .collect::<Vec<_>>();
        assert_eq!(legacy_counts, [3, 0, 0, 0, 0]);
        assert_eq!(
            rt.store.full_campaign_and_snapshot_reads_for_test()[1] - legacy_reads,
            5
        );
        assert_eq!(rt.store.writer_access_call_count() - legacy_writers, 1);

        let writers = rt.store.writer_access_call_count();
        assert_eq!(
            rt.store.partition_children_for_display(id).unwrap().len(),
            5
        );
        assert_eq!(
            rt.store.writer_access_call_count() - writers,
            0,
            "child display must stay on the reader"
        );
        let full_reads = rt.store.full_campaign_and_snapshot_reads_for_test()[1];
        let value = rt
            .athena_get_consult_op(json!({"consultId":id}))
            .await
            .unwrap();
        assert_eq!(value["partitionChildren"], json!(expected));
        assert_eq!(
            rt.store.full_campaign_and_snapshot_reads_for_test()[1] - full_reads,
            1,
            "only the parent snapshot may be loaded"
        );
        conn.execute(
            "DELETE FROM seeded_plan_envelope WHERE child_consult_id=?1",
            [&successor],
        )
        .expect("simulate incomplete child binding");
        let value = rt
            .athena_get_consult_op(json!({"consultId":id}))
            .await
            .unwrap();
        assert!(
            value.get("partitionChildren").is_none(),
            "a broken binding must not produce a partial child list"
        );
    }

    #[tokio::test]
    async fn partition_parent_all_panel_unavailable_fails_with_rollup_and_failed_notice() {
        let id = "ct-all-partitions-unavailable";
        let runtime = seed_terminal_partition_parent(id, 0).await;
        let snapshot = finish_partition_parent(&runtime, id).await;
        assert_eq!(snapshot.consult.phase, LifecyclePhase::Failed);
        let reason = snapshot.consult.terminal_reason.as_deref().unwrap();
        assert!(
            reason.starts_with(
                "all_partitions_failed: 0/4 partitions have review material (minimum 1)"
            ),
            "{reason}"
        );
        for partition in 1..=4 {
            assert!(reason.contains(&format!("partition {partition}: panel_unavailable (1/4 seats; routing's earliest next check at 1700200000000)")), "{reason}");
        }
        for cause in [
            "kimi-code-plan-global/k3: quota_exhausted",
            "xai/grok-4.7: quota_exhausted",
            "weekly headroom is reserved for heads",
        ] {
            assert!(reason.contains(cause), "{reason}");
        }
        let result: Value =
            serde_json::from_str(&snapshot.synthesis_result.unwrap().result_json).unwrap();
        assert_eq!(result["narrative"], "");
        assert_eq!(result["childSyntheses"], json!([]));
        assert_eq!(result["degradedPartitions"].as_array().unwrap().len(), 4);
        for partition in result["partitions"].as_array().unwrap() {
            assert_eq!(
                partition["assessment"]["sentinels"],
                partition_refusal_specimen()["assessment"]["sentinels"]
            );
            assert_eq!(partition["assessment"]["verdicts"], json!([]));
        }
        let notice = partition_parent_notice(&runtime, id);
        assert!(
            notice.contains("ended in phase failed (all_partitions_failed:"),
            "{notice}"
        );
        assert!(
            notice.contains(
                "Failure: all_partitions_failed: 0/4 partitions have review material (minimum 1)"
            ),
            "{notice}"
        );
        assert!(!notice.contains(reason), "{notice}");
        assert!(notice.contains("Verdict: none banked"), "{notice}");
        assert!(!notice.contains("Verdict: present"), "{notice}");
        let output = std::fs::read_to_string(runtime.core_ctx.project_root.join(format!(
            ".cortexkit/prefrontal/task-outputs/consult-{id}.md"
        )))
        .unwrap();
        assert!(output.contains("phase failed"));
        assert!(!output.contains("Verdict: present"));
        let tombstone = runtime
            .store
            .get_consult_terminal_tombstone(id)
            .unwrap()
            .unwrap();
        assert_eq!(tombstone.terminal_reason, reason);

        let legacy_id = "ct-legacy-all-partitions-unavailable";
        let legacy_runtime = seed_terminal_partition_parent(legacy_id, 0).await;
        let mut legacy_result = partition_refusal_specimen()["legacyParentResult"].clone();
        for partition in legacy_result["partitions"].as_array_mut().unwrap() {
            partition["childConsultId"] =
                json!(format!("{legacy_id}-p{}-g0", partition["partitionId"]));
        }
        let legacy_snapshot = legacy_runtime
            .store
            .get_consult_snapshot(legacy_id)
            .unwrap()
            .unwrap();
        legacy_runtime
            .store
            .bank_partition_parent_synthesis(
                legacy_id,
                legacy_snapshot.consult.phase_epoch,
                &legacy_result.to_string(),
                now_ms(),
            )
            .unwrap();
        let legacy_snapshot = legacy_runtime
            .store
            .get_consult_snapshot(legacy_id)
            .unwrap()
            .unwrap();
        assert!(!legacy_runtime
            .campaign
            .drive_partition_parent_synthesize(
                legacy_runtime.owned_campaign_ports(),
                &legacy_snapshot
            )
            .await
            .unwrap());
        let terminal = legacy_runtime
            .store
            .get_consult(legacy_id)
            .unwrap()
            .unwrap();
        assert_eq!(terminal.phase, LifecyclePhase::Failed);
        assert!(terminal
            .terminal_reason
            .unwrap()
            .contains("1/4 seats; routing's earliest next check at 1700200000000"));
        let notice = partition_parent_notice(&legacy_runtime, legacy_id);
        assert!(
            notice.contains("phase failed (all_partitions_failed:"),
            "{notice}"
        );
        assert!(
            notice.contains("Routing checks walled models again:") && notice.contains("UTC"),
            "{notice}"
        );
        assert!(!notice.contains("1700200000000"), "{notice}");
        assert!(!notice.contains("Verdict: present"), "{notice}");
    }

    fn crowded_panel_refusal_specimen() -> Value {
        let mut specimen = partition_refusal_specimen();
        let causes = specimen["shortfall"]["causes"].as_array_mut().unwrap();
        for cause in causes.iter_mut() {
            cause["reset_at_ms"] = json!(1_893_542_400_000_i64);
        }
        causes.insert(
            0,
            json!({"model":"unreachable/generic-model","reason":"unavailable"}),
        );
        for (index, reason) in [
            "account_pool_exhausted",
            "credential_billing_exhausted",
            "account_hold",
            "cooldown_active",
            "backoff_active",
            "quota_exhausted",
            "quota_exhausted",
        ]
        .iter()
        .enumerate()
        {
            causes.push(
                json!({"model":format!("walled/model-{index}"), "reason":reason,
                "reset_at_ms":1_893_546_000_000_i64}),
            );
        }
        for reason in [
            "excluded_by_operator",
            "deprecated_upstream",
            "unscored_awaiting_placement",
        ] {
            for index in 0..100 {
                causes.push(json!({"model":format!("excluded/{reason}-{index}"), "reason":reason}));
            }
        }
        causes.push(
            json!({"reasons":{"excluded_by_operator":400,"deprecated_upstream":10,
            "unscored_awaiting_placement":50},"truncated":460}),
        );
        specimen
    }

    #[tokio::test]
    async fn consult_panel_unavailable_notice_summarizes_large_routing_refusal() {
        let id = "ct-crowded-panel-refusal";
        let specimen = crowded_panel_refusal_specimen();
        let runtime = seed_terminal_partition_parent_with_specimen(id, 0, specimen.clone()).await;
        let snapshot = finish_partition_parent(&runtime, id).await;
        let notice = partition_parent_notice(&runtime, id);
        let (item, _) = crate::inbox::family_a::notice_for_tests(
            &runtime.store,
            "consult_completion",
            "consult_id",
            id,
        )
        .unwrap();
        assert!(
            serde_json::to_vec(&item.notice).unwrap().len()
                <= cortexkit_role_agent_inbox::post::MAX_NOTICE_BYTES
        );
        assert!(notice.len() < 4_000, "{} bytes: {notice}", notice.len());
        assert!(!notice.contains("cut to fit"), "{notice}");
        for partition in 1..=4 {
            assert!(
                notice.contains(&format!("Partition {partition} panel: 1/4 seats filled")),
                "{notice}"
            );
        }
        assert!(
            notice.contains("Routing checks walled models again: 2030-01-02 00:00:00 UTC (in "),
            "{notice}"
        );
        for model in [
            "kimi-code-plan-global/k3",
            "xai/grok-4.7",
            "anthropic/claude-opus-5-5",
        ] {
            assert!(
                notice.contains(&format!(
                    "{model}: quota_exhausted (reset 2030-01-02 00:00:00 UTC (in "
                )),
                "{notice}"
            );
        }
        for (index, reason) in [
            "account_pool_exhausted",
            "credential_billing_exhausted",
            "account_hold",
            "cooldown_active",
            "backoff_active",
        ]
        .iter()
        .enumerate()
        {
            assert!(
                notice.contains(&format!(
                    "walled/model-{index}: {reason} (reset 2030-01-02 01:00:00 UTC (in "
                )),
                "{notice}"
            );
        }
        assert!(notice.contains("+3 more"), "{notice}");
        assert!(!notice.contains("unreachable/generic-model"), "{notice}");
        assert!(!notice.contains("walled/model-5"), "{notice}");
        assert!(notice.contains("Other rejections (across 4 panel selections): deprecated_upstream=440, excluded_by_operator=2000, unscored_awaiting_placement=600"), "{notice}");
        assert!(!notice.contains("excluded/"), "{notice}");
        assert!(
            !notice.contains("1893542400000") && !notice.contains("until_ms="),
            "{notice}"
        );
        assert!(
            notice.contains("Full routing rejection list is in the consult output file."),
            "{notice}"
        );
        let output_path = runtime.core_ctx.project_root.join(format!(
            ".cortexkit/prefrontal/task-outputs/consult-{id}.md"
        ));
        assert!(
            notice
                .lines()
                .filter_map(|line| line.strip_prefix("Output: "))
                .any(|path| prefrontal_process::paths_equal(Path::new(path), &output_path)),
            "{notice}"
        );
        let output = std::fs::read_to_string(&output_path).unwrap();
        assert!(output.contains("excluded/excluded_by_operator-99"));
        let result: Value =
            serde_json::from_str(&snapshot.synthesis_result.unwrap().result_json).unwrap();
        for partition in result["partitions"].as_array().unwrap() {
            assert_eq!(
                partition["panelRefusal"]["shortfall"],
                specimen["shortfall"]
            );
        }
    }

    #[test]
    fn consult_panel_unavailable_notice_formats_direct_refusal_and_reset_distance() {
        let result = json!({"header":{"panelSeating":{"requested":3,"seated":1}, "shortfall":{
            "causes":[{"model":"xai/grok-4.7","reason":"quota_exhausted","resetAtMs":1_704_070_800_000.0},
                {"model":"fenced/model","reason":"credential_unentitled"},
                {"model":"fenced/generic-model","reason":"unavailable"},
                {"model":"held/model","reason":"unavailable","retryAtMs":1_704_074_400_000_i64},
                {"model":"excluded/private-model","reason":"excluded_by_operator"}]}}});
        let (_, notice) =
            consult_panel_refusal_notice(&result, "panel_unavailable", 1_704_067_200_000).unwrap();
        assert!(notice.contains("Panel: 1/3 seats filled"), "{notice}");
        assert!(
            notice
                .contains("Routing checks walled models again: 2024-01-01 01:00:00 UTC (in 1h 0m)"),
            "{notice}"
        );
        assert!(
            notice.contains(
                "xai/grok-4.7: quota_exhausted (reset 2024-01-01 01:00:00 UTC (in 1h 0m))"
            ),
            "{notice}"
        );
        assert!(
            notice.contains("fenced/model: credential_unentitled (reset unknown)"),
            "{notice}"
        );
        assert!(
            notice.contains("fenced/generic-model: unavailable (reset unknown)"),
            "{notice}"
        );
        assert!(
            notice.contains("held/model: unavailable (reset 2024-01-01 02:00:00 UTC (in 2h 0m))"),
            "{notice}"
        );
        assert!(
            notice.contains("excluded_by_operator=1") && !notice.contains("excluded/private-model"),
            "{notice}"
        );
        assert_eq!(
            panel_notice_reset(Some(1_704_067_200_000), 1_704_067_260_000),
            "2024-01-01 00:00:00 UTC (1m 0s ago)"
        );
        assert_eq!(panel_notice_reset(None, 1_704_067_200_000), "unknown");
    }

    #[tokio::test]
    async fn partition_parent_three_of_four_completes_with_unreviewed_fence_and_notice() {
        let id = "ct-three-partitions-reviewed";
        let runtime = seed_terminal_partition_parent(id, 3).await;
        let snapshot = finish_partition_parent(&runtime, id).await;
        assert_eq!(snapshot.consult.phase, LifecyclePhase::Done);
        assert_eq!(
            snapshot.consult.terminal_reason.as_deref(),
            Some("completed")
        );
        let result: Value =
            serde_json::from_str(&snapshot.synthesis_result.unwrap().result_json).unwrap();
        let failed = &result["partitions"][3];
        let fence = failed["fileFence"][0].as_str().unwrap();
        let notice = partition_parent_notice(&runtime, id);
        assert!(
            notice.contains("ended in phase done (completed)"),
            "{notice}"
        );
        assert!(notice.contains("Verdict: present"), "{notice}");
        assert!(notice.contains("Unreviewed partition 4: panel_unavailable (1/4 seats; routing's earliest next check at 1700200000000)"), "{notice}");
        assert!(
            notice.contains(&format!("Its files need another round: {fence}")),
            "{notice}"
        );
        let (markdown, _) = render_consult_markdown(&result);
        let header = markdown.split("## Synthesis").next().unwrap();
        assert!(header.starts_with("Verdict: present"), "{header}");
        assert!(
            header.contains("Unreviewed partition 4: panel_unavailable"),
            "{header}"
        );
        assert!(header.contains(fence), "{header}");
        assert!(!result["narrative"]
            .as_str()
            .unwrap()
            .contains("Partition 4 failed"));
    }

    #[tokio::test]
    async fn partition_parent_one_of_four_banks_the_finished_partition() {
        let id = "ct-insufficient-partition-material";
        let runtime = seed_terminal_partition_parent(id, 1).await;
        let snapshot = finish_partition_parent(&runtime, id).await;
        assert_eq!(snapshot.consult.phase, LifecyclePhase::Done);
        assert_eq!(
            snapshot.consult.terminal_reason.as_deref(),
            Some("completed")
        );
        let notice = partition_parent_notice(&runtime, id);
        assert!(notice.contains("Partition 1 verdict banked"));
        for partition in 2..=4 {
            assert!(notice.contains(&format!(
                "Unreviewed partition {partition}: panel_unavailable"
            )));
        }
    }

    #[test]
    fn partition_member_decode_skips_the_stored_dead_member_marker() {
        // The strict decoder refuses this stored marker, so readers must
        // recognize it before decoding.
        let stored = r#"{"dead_member":true}"#;
        assert_eq!(
            serde_json::from_str::<MemberVerdict>(stored)
                .unwrap_err()
                .to_string(),
            "missing field `member_id` at line 1 column 20"
        );
        let row = prefrontal_core::consult::MemberVerdictRecord {
            round: 3,
            member_key: "slot2:openai/gpt-6-astra".into(),
            attempt_id: "ct-stored-dead-member-p4-g0-fanout-r3-slot2".into(),
            verdict_json: stored.into(),
            based_on: 62,
            ingest_flags_json: "{}".into(),
        };
        let (rows, verdicts, failures) = decoded_member_verdicts([&row]);
        assert!(rows.is_empty() && verdicts.is_empty());
        // The death is already on the attempt; it is not a decode failure.
        assert!(failures.is_empty());

        let malformed = prefrontal_core::consult::MemberVerdictRecord {
            verdict_json: r#"{"verdict_status":"final"}"#.into(),
            ..row
        };
        let (rows, verdicts, failures) = decoded_member_verdicts([&malformed]);
        assert!(rows.is_empty() && verdicts.is_empty());
        assert_eq!(failures.len(), 1);
        assert_eq!(failures[0]["attemptId"], malformed.attempt_id);
        assert_eq!(failures[0]["reason"], "member_died");
        assert!(failures[0]["error"]["message"]
            .as_str()
            .unwrap()
            .contains("missing field `member_id`"));
    }

    #[tokio::test]
    async fn partition_member_decode_failure_drops_one_member_and_still_synthesizes() {
        let id = "ct-member-decode-contained";
        let runtime = seed_terminal_partition_parent(id, 4).await;
        let child_id = format!("{id}-p4-g0");
        let conn = rusqlite::Connection::open(&runtime.core_ctx.sqlite_path).unwrap();
        conn.execute(
            "DELETE FROM partition_assessment WHERE child_consult_id=?1",
            [&child_id],
        )
        .unwrap();
        conn.execute(
            "DELETE FROM synthesis_result WHERE consult_id=?1",
            [&child_id],
        )
        .unwrap();
        conn.execute("UPDATE consult SET phase='fanout',round=0,phase_epoch=0,terminal_reason=NULL WHERE consult_id=?1", [&child_id]).unwrap();
        let members = selected_panel(3, None).members;
        conn.execute("INSERT INTO panel_round (consult_id,round,panel_json,runner_up_json,admission_snapshot_ref,evidence_watermark,created_at,selection_meta_json) VALUES (?1,0,?2,'[]','decode-panel',0,?3,?4)",
            rusqlite::params![child_id, serde_json::to_string(&members).unwrap(), now_ms(), json!({"width":3}).to_string()]).unwrap();
        drop(conn);
        let snapshot = runtime
            .store
            .get_consult_snapshot(&child_id)
            .unwrap()
            .unwrap();
        for (slot, member) in members.iter().enumerate() {
            let attempt = runtime
                .campaign
                .prepare_member_attempt(
                    runtime.owned_campaign_ports(),
                    &snapshot,
                    slot,
                    member,
                    None,
                    1,
                    false,
                )
                .await
                .unwrap();
            runtime
                .store
                .transition_llm_attempt(
                    &attempt.attempt_id,
                    prefrontal_core::consult::AttemptTrigger::SendAcknowledged,
                    now_ms(),
                )
                .unwrap();
            let verdict = if slot == 0 {
                json!({"verdict_status":"final","round":0})
            } else {
                json!({
                    "member_id":attempt.subject_key,"round":0,"verdict_status":"final",
                    "based_on":"P0","basis_watermark":0,"claims":[],"residual_gaps":[],
                    "narrative":format!("Review from member {slot}."),
                })
            };
            runtime
                .store
                .record_member_verdict(
                    &attempt.attempt_id,
                    &attempt.subject_key,
                    &verdict.to_string(),
                    "[]",
                    now_ms(),
                )
                .unwrap();
        }
        let snapshot = runtime
            .store
            .get_consult_snapshot(&child_id)
            .unwrap()
            .unwrap();
        assert!(runtime
            .campaign
            .drive_consult_fanout(runtime.owned_campaign_ports(), &snapshot)
            .await
            .unwrap());
        let snapshot = runtime
            .store
            .get_consult_snapshot(&child_id)
            .unwrap()
            .unwrap();
        assert_eq!(snapshot.consult.phase, LifecyclePhase::Synthesize);
        assert!(!runtime
            .campaign
            .drive_consult_synthesize(runtime.owned_campaign_ports(), &snapshot)
            .await
            .unwrap());
        let snapshot = runtime
            .store
            .get_consult_snapshot(&child_id)
            .unwrap()
            .unwrap();
        let aggregator = snapshot
            .attempts
            .iter()
            .find(|attempt| attempt.phase == ConsultPhase::Synthesize)
            .unwrap();
        assert_eq!(synthesis_route(&runtime, aggregator).0, "mock/member-1");
        let mechanical: Value =
            serde_json::from_str(aggregator.registry_context_json.as_deref().unwrap()).unwrap();
        assert_eq!(mechanical["verdicts"].as_array().unwrap().len(), 2);
        assert_eq!(mechanical["verdict_refs"].as_array().unwrap().len(), 2);
        assert_eq!(mechanical["header"]["surviving_members"], 2);
        let failure = &mechanical["header"]["executionOutcomes"][0];
        assert_eq!(failure["reason"], "member_died");
        assert_eq!(failure["detail"], "member_verdict_decode_failed");
        assert!(failure["error"]["message"]
            .as_str()
            .unwrap()
            .contains("missing field `member_id`"));
        let failed = runtime
            .store
            .get_llm_attempt(failure["attemptId"].as_str().unwrap())
            .unwrap()
            .unwrap();
        assert!(failed
            .error_json
            .unwrap()
            .contains("member_verdict_decode_failed"));
        runtime
            .store
            .fail_llm_attempt_send(
                &aggregator.attempt_id,
                r#"{"code":"test_failure"}"#,
                now_ms(),
            )
            .unwrap();
        runtime
            .store
            .apply_attempt_fallback(&aggregator.attempt_id, now_ms())
            .unwrap();
        let snapshot = runtime
            .store
            .get_consult_snapshot(&child_id)
            .unwrap()
            .unwrap();
        assert!(!runtime
            .campaign
            .drive_consult_synthesize(runtime.owned_campaign_ports(), &snapshot)
            .await
            .unwrap());
        assert_eq!(
            runtime.store.get_consult(&child_id).unwrap().unwrap().phase,
            LifecyclePhase::Done
        );
        let child = runtime
            .store
            .list_partition_children(id)
            .unwrap()
            .into_iter()
            .find(|child| child.consult.consult_id == child_id)
            .unwrap();
        runtime
            .campaign
            .ensure_partition_child_assessment(runtime.campaign_ports(), &child)
            .await
            .unwrap();
        let assessment = runtime
            .store
            .get_partition_assessment(&child_id)
            .unwrap()
            .unwrap();
        assert_eq!(assessment.assessment.verdicts.len(), 2);
        let parent = finish_partition_parent(&runtime, id).await;
        assert_eq!(parent.consult.phase, LifecyclePhase::Done);
        let result: Value =
            serde_json::from_str(&parent.synthesis_result.unwrap().result_json).unwrap();
        assert_eq!(
            result["partitions"][3]["memberFailures"]
                .as_array()
                .unwrap()
                .len(),
            1
        );
        assert_eq!(result["partitions"][3]["hasMaterial"], true);
    }

    #[test]
    fn partition_parent_legacy_failure_prose_is_not_material() {
        let result = partition_refusal_specimen()["legacyParentResult"].clone();
        assert_eq!(
            partition_parent_terminal_outcome(&result).0,
            ConsultPhase::Failed
        );
        assert!(!consult_notify_digest(&result).contains("Verdict: present"));
        let mut no_material = result.clone();
        for partition in no_material["partitions"].as_array_mut().unwrap() {
            partition["phase"] = json!("done");
            partition["terminalReason"] = json!("completed");
            partition["narrative"] = json!("   ");
        }
        assert!(partition_parent_terminal_outcome(&no_material)
            .1
            .starts_with("partition_material_below_minimum: 0/4"));
        assert_eq!(minimum_surviving_breadth(2), 2);
        assert_eq!(minimum_surviving_breadth(4), 2);
        assert_eq!(minimum_surviving_breadth(5), 3);
    }

    #[tokio::test]
    async fn partition_parent_cancel_banks_three_done_verdicts_and_names_the_lost_partition() {
        let id = "ct-three-done-one-canceled";
        let runtime = seed_terminal_partition_parent(id, 4).await;
        let conn = rusqlite::Connection::open(&runtime.core_ctx.sqlite_path).unwrap();
        conn.execute(
            "UPDATE consult SET phase='failed',terminal_reason='canceled' WHERE consult_id=?1",
            [format!("{id}-p2-g0")],
        )
        .unwrap();
        conn.execute(
            "DELETE FROM partition_assessment WHERE child_consult_id=?1",
            [format!("{id}-p2-g0")],
        )
        .unwrap();
        // End directly from awaiting children, rather than relying on the usual
        // synthesis drive to have already stored the parent synthesis result.
        conn.execute(
            "UPDATE consult SET phase='await_children' WHERE consult_id=?1",
            [id],
        )
        .unwrap();
        for partition in [1, 3, 4] {
            let child_id = format!("{id}-p{partition}-g0");
            let result = json!({
                "narrative":format!("Synthesis for partition {partition}."),
                "recommendation":[format!("Recommendation for partition {partition}.")],
            });
            conn.execute(
                "UPDATE synthesis_result SET result_json=?2 WHERE consult_id=?1",
                rusqlite::params![child_id, result.to_string()],
            )
            .unwrap();
            let child = runtime.store.get_consult(&child_id).unwrap().unwrap();
            write_consult_output(&child, &result, ConsultPhase::Done, "completed").unwrap();
        }
        let lost = runtime
            .store
            .get_consult(&format!("{id}-p2-g0"))
            .unwrap()
            .unwrap();
        write_consult_output(
            &lost,
            &json!({"terminal_reason":"canceled"}),
            ConsultPhase::Failed,
            "canceled",
        )
        .unwrap();
        drop(conn);
        let reply = runtime
            .campaign
            .athena_cancel_op(runtime.owned_campaign_ports(), json!({"consultId":id}))
            .await
            .unwrap();
        let parent = runtime.store.get_consult_snapshot(id).unwrap().unwrap();
        assert_eq!(parent.consult.phase, LifecyclePhase::Done);
        // Finished partitions make a usable review, so the reply names the ending
        // that was stored and not a failure.
        assert_eq!(
            reply,
            json!({
                "state": "canceled",
                "phase": "done",
                "terminalReason": parent.consult.terminal_reason,
            })
        );
        let result: Value =
            serde_json::from_str(&parent.synthesis_result.unwrap().result_json).unwrap();
        assert_eq!(
            result["partitions"]
                .as_array()
                .unwrap()
                .iter()
                .filter(|partition| partition_has_material(partition))
                .count(),
            3
        );
        assert_eq!(result["degradedPartitions"][0]["partitionId"], 2);
        assert_eq!(
            result["degradedPartitions"][0]["terminalReason"],
            "canceled"
        );
        let notice = partition_parent_notice(&runtime, id);
        let output = std::fs::read_to_string(published_consult_output_path(
            &parent.consult.caller_directory,
            id,
        ))
        .unwrap();
        let detail = runtime
            .campaign
            .consult_runtime_consult_get_query_seam(
                runtime.campaign_ports(),
                json!({"consultId":id}),
            )
            .unwrap();
        assert_eq!(detail["verdictCount"], 3);
        assert_eq!(detail["partitionVerdicts"].as_array().unwrap().len(), 3);
        assert_eq!(detail["lostPartitions"][0]["partitionId"], 2);
        let view = crate::athena_render::render_view(&json!({
            "operation":"detail", "reply":detail, "nowMs":now_ms(),
        }))
        .unwrap();
        assert!(view.contains("verdicts: 3"), "{view}");
        assert!(
            notice.contains("Unreviewed partition 2: canceled"),
            "{notice}"
        );
        assert!(
            output.contains("Unreviewed partition 2: canceled"),
            "{output}"
        );
        assert!(view.contains("Unreviewed partition 2: canceled"), "{view}");
        for partition in [1, 3, 4] {
            let path = format!("consult-{id}-p{partition}-g0.md");
            for text in [&notice, &output, &view] {
                assert!(text.contains(&path), "missing {path}: {text}");
                assert!(
                    text.contains(&format!("Partition {partition} verdict banked")),
                    "{text}"
                );
            }
            // The output file holds each synthesis; the detail view stays short
            // and lists only the recommendations.
            assert!(
                output.contains(&format!("Synthesis for partition {partition}.")),
                "{output}"
            );
            assert!(
                !view.contains(&format!("Synthesis for partition {partition}.")),
                "{view}"
            );
            for text in [&output, &view] {
                assert!(
                    text.contains(&format!("Recommendation for partition {partition}.")),
                    "{text}"
                );
            }
        }
        let observation = runtime
            .store
            .list_consult_observations_filtered(None, 10, None)
            .unwrap()
            .into_iter()
            .find(|row| row.consult.consult_id == id)
            .unwrap();
        let mut expected = consult_list_row(&observation).unwrap();
        assert_eq!(expected["verdictCount"], 3);
        expected["outputPath"] = json!(published_consult_output_path(
            &observation.consult.caller_directory,
            id
        ));
        let list = runtime
            .campaign
            .consult_list_query_seam(runtime.campaign_ports(), json!({}))
            .unwrap();
        let listed = list["consults"]
            .as_array()
            .unwrap()
            .iter()
            .find(|row| row["consultId"] == id)
            .unwrap();
        assert_eq!(listed.to_string(), expected.to_string());
    }

    #[tokio::test]
    async fn partition_parent_empty_banked_children_do_not_count_as_review_material() {
        let id = "ct-empty-partition-material";
        let runtime = seed_terminal_partition_parent(id, 4).await;
        let conn = rusqlite::Connection::open(&runtime.core_ctx.sqlite_path).unwrap();
        conn.execute("UPDATE synthesis_result SET result_json='{}' WHERE consult_id IN (SELECT consult_id FROM consult WHERE parent_consult_id=?1)", [id]).unwrap();
        drop(conn);
        let snapshot = finish_partition_parent(&runtime, id).await;
        assert_eq!(snapshot.consult.phase, LifecyclePhase::Failed);
        let reason = snapshot.consult.terminal_reason.as_deref().unwrap();
        assert!(
            reason.starts_with("partition_material_below_minimum: 0/4"),
            "{reason}"
        );
        assert!(
            reason.contains("partition 1: no_partition_material"),
            "{reason}"
        );
        assert!(!partition_parent_notice(&runtime, id).contains("Verdict: present"));
    }

    #[test]
    fn partition_parent_needs_only_one_finished_partition() {
        let mut result = partition_refusal_specimen()["legacyParentResult"].clone();
        for partition in result["partitions"]
            .as_array_mut()
            .unwrap()
            .iter_mut()
            .take(2)
        {
            partition["phase"] = json!("done");
            partition["terminalReason"] = json!("completed");
            partition["narrative"] = json!("Review completed; no release blockers.");
        }
        assert_eq!(
            partition_parent_terminal_outcome(&result),
            (ConsultPhase::Done, "completed".into())
        );
        // A finished partition is useful on its own, so one is enough.
        result["partitions"][1]["phase"] = json!("failed");
        assert_eq!(
            partition_parent_terminal_outcome(&result).0,
            ConsultPhase::Done
        );
        result["partitions"][0]["phase"] = json!("failed");
        assert_eq!(
            partition_parent_terminal_outcome(&result).0,
            ConsultPhase::Failed
        );
    }

    #[tokio::test]
    async fn permanent_panel_shortfall_refuses_one_of_four_before_any_send() {
        let shortfall = json!({"code": "diversity_unmeetable", "seated": 1, "detail": "only 1 of 4 requested panel slots can be served", "causes": [
            {"model": "kimi-code-plan-global/k3", "reason": "quota_exhausted", "reset_at_ms": 1700360000000i64, "detail": "quota exhausted until next window"},
            {"model": "xai/grok-4.7", "reason": "quota_exhausted", "reset_at_ms": 1700350000000i64, "detail": "quota exhausted until next window"},
            {"model": "anthropic/claude-opus-5-5", "reason": "quota_exhausted", "detail": "weekly headroom is reserved for heads"}
        ]});
        let recorder = Arc::new(FakeRouteCooldownRecorder::default());
        *recorder.panel_select_result.lock().unwrap() =
            Some(Ok(selected_panel(1, Some(shortfall))));
        let runtime = runtime_with_cooldown_recorder(recorder);
        let snapshot = seed_panel_snapshot(&runtime, "ct-pinned-record-panel", "AUDIT", 4);
        assert!(!runtime
            .campaign
            .select_and_enter_fanout(runtime.owned_campaign_ports(), &snapshot)
            .await
            .unwrap());
        let snapshot = runtime
            .store
            .get_consult_snapshot("ct-pinned-record-panel")
            .unwrap()
            .unwrap();
        assert_eq!(
            snapshot.consult.terminal_reason.as_deref(),
            Some("panel_unavailable")
        );
        assert!(
            snapshot.attempts.is_empty(),
            "refusal must precede gatherer/member sends"
        );
        let output = std::fs::read_to_string(
            runtime
                .core_ctx
                .project_root
                .join(".cortexkit/prefrontal/task-outputs/consult-ct-pinned-record-panel.md"),
        )
        .unwrap();
        for expected in [
            "kimi-code-plan-global/k3",
            "xai/grok-4.7",
            "anthropic/claude-opus-5-5",
            "weekly headroom is reserved for heads",
            "1700350000000",
        ] {
            assert!(output.contains(expected), "missing {expected}: {output}");
        }
        let recorder = Arc::new(FakeRouteCooldownRecorder::default());
        *recorder.panel_select_result.lock().unwrap() = Some(Ok(selected_panel(1, None)));
        let focused = runtime_with_cooldown_recorder(recorder);
        let snapshot = seed_panel_snapshot(&focused, "ct-focused-single-model", "AUDIT", 1);
        assert!(focused
            .campaign
            .select_and_enter_fanout(focused.owned_campaign_ports(), &snapshot)
            .await
            .unwrap());
    }

    async fn assert_panel_admission_boundary(planned: usize, seated: usize, should_run: bool) {
        let recorder = Arc::new(FakeRouteCooldownRecorder::default());
        let shortfall = (seated < planned).then(|| {
            json!({
                "code": "size_reduced", "seated": seated,
                "causes": (seated..planned).map(|slot| json!({
                    "model": format!("mock/member-{slot}"), "reason": "below_iq_floor",
                })).collect::<Vec<_>>()
            })
        });
        *recorder.panel_select_result.lock().unwrap() = Some(Ok(selected_panel(seated, shortfall)));
        let runtime = runtime_with_cooldown_recorder(recorder);
        let id = format!("ct-panel-boundary-{planned}-{seated}");
        let snapshot = seed_panel_snapshot(&runtime, &id, "AUDIT", planned);
        assert_eq!(
            runtime
                .campaign
                .select_and_enter_fanout(runtime.owned_campaign_ports(), &snapshot)
                .await
                .unwrap(),
            should_run,
            "planned {planned}, seated {seated}"
        );
        let snapshot = runtime.store.get_consult_snapshot(&id).unwrap().unwrap();
        if should_run {
            assert_eq!(snapshot.consult.phase, LifecyclePhase::Fanout);
            assert!(snapshot.consult.terminal_reason.is_none());
        } else {
            assert_eq!(snapshot.consult.phase, LifecyclePhase::Failed);
            assert_eq!(
                snapshot.consult.terminal_reason.as_deref(),
                Some("panel_unavailable")
            );
            assert!(
                snapshot.attempts.is_empty(),
                "refusal must precede member sends"
            );
        }
    }

    #[tokio::test]
    async fn panel_admission_planned_two_seated_one_refuses_panel_unavailable() {
        assert_panel_admission_boundary(2, 1, false).await;
    }

    #[tokio::test]
    async fn panel_admission_planned_three_seated_one_refuses_panel_unavailable() {
        assert_panel_admission_boundary(3, 1, false).await;
    }

    #[tokio::test]
    async fn panel_admission_planned_three_seated_two_runs() {
        assert_panel_admission_boundary(3, 2, true).await;
    }

    #[tokio::test]
    async fn panel_admission_planned_one_seated_one_runs() {
        assert_panel_admission_boundary(1, 1, true).await;
    }

    #[tokio::test]
    async fn explain_class_policy_one_of_one_completes_through_synthesis() {
        let recorder = Arc::new(FakeRouteCooldownRecorder::default());
        let mut selection = selected_panel(1, None);
        selection.policy = Some(json!({"selection": "class_policy", "width": 1, "floor": 50}));
        *recorder.panel_select_result.lock().unwrap() = Some(Ok(selection));
        let runtime = runtime_with_cooldown_recorder(recorder.clone());
        let id = "ct-explain-class-policy";
        let snapshot = seed_panel_snapshot(&runtime, id, "EXPLAIN", 3);
        let conn = rusqlite::Connection::open(&runtime.core_ctx.sqlite_path).unwrap();
        let mut envelope: Value =
            serde_json::from_str(&executable_panel_envelope("EXPLAIN", 3)).unwrap();
        envelope["requestedPlan"]["panel_spec"]["iq_floor"] = json!(70);
        envelope["executedPlan"]["panel_spec"]["iq_floor"] = json!(70);
        conn.execute(
            "UPDATE consult SET classified_plan_json=?2 WHERE consult_id=?1",
            rusqlite::params![id, envelope.to_string()],
        )
        .unwrap();
        assert!(runtime
            .campaign
            .select_and_enter_fanout(runtime.owned_campaign_ports(), &snapshot)
            .await
            .unwrap());
        let snapshot = runtime.store.get_consult_snapshot(id).unwrap().unwrap();
        assert_eq!(snapshot.consult.phase, LifecyclePhase::Fanout);
        assert!(!runtime
            .campaign
            .drive_consult_fanout(runtime.owned_campaign_ports(), &snapshot)
            .await
            .unwrap());
        let snapshot = runtime.store.get_consult_snapshot(id).unwrap().unwrap();
        let attempt = snapshot
            .attempts
            .iter()
            .find(|attempt| attempt.phase == ConsultPhase::Fanout)
            .unwrap();
        runtime
            .store
            .transition_llm_attempt(
                &attempt.attempt_id,
                prefrontal_core::consult::AttemptTrigger::SendAcknowledged,
                now_ms(),
            )
            .unwrap();
        let narrative = "The single policy member explains the requested behavior.";
        runtime.store.record_member_verdict(&attempt.attempt_id, &attempt.subject_key, &json!({
            "member_id": attempt.subject_key, "round": 0, "verdict_status": "final",
            "based_on": "P0", "basis_watermark": 0, "claims": [], "residual_gaps": [], "narrative": narrative,
        }).to_string(), "[]", now_ms()).unwrap();
        let snapshot = runtime.store.get_consult_snapshot(id).unwrap().unwrap();
        assert!(runtime
            .campaign
            .drive_consult_fanout(runtime.owned_campaign_ports(), &snapshot)
            .await
            .unwrap());
        let snapshot = runtime.store.get_consult_snapshot(id).unwrap().unwrap();
        assert_eq!(snapshot.consult.phase, LifecyclePhase::Synthesize);
        assert!(runtime
            .campaign
            .drive_consult_synthesize(runtime.owned_campaign_ports(), &snapshot)
            .await
            .unwrap());
        let snapshot = runtime.store.get_consult_snapshot(id).unwrap().unwrap();
        let result: Value =
            serde_json::from_str(&snapshot.synthesis_result.as_ref().unwrap().result_json).unwrap();
        assert_eq!(result["label"], "panel_of_1");
        assert_eq!(result["narrative"], narrative);
        assert_eq!(result["header"]["panelSeating"]["requested"], 1);
        assert_eq!(result["header"]["panelSeating"]["seated"], 1);
        assert_eq!(result["header"]["shortfall"], Value::Null);
        assert_eq!(
            result["header"]["executedPlan"]["panel_spec"]["iq_floor"],
            50.0
        );
        runtime
            .campaign
            .drive_consult(runtime.owned_campaign_ports(), id)
            .await;
        let snapshot = runtime.store.get_consult_snapshot(id).unwrap().unwrap();
        assert_eq!(snapshot.consult.phase, LifecyclePhase::Done);
        assert_eq!(
            snapshot.consult.terminal_reason.as_deref(),
            Some("completed")
        );
        assert!(
            !snapshot
                .attempts
                .iter()
                .any(|attempt| attempt.phase == ConsultPhase::Synthesize),
            "single-member synthesis must use the member narrative"
        );
        let detail = runtime
            .campaign
            .consult_runtime_consult_get_query_seam(
                runtime.campaign_ports(),
                json!({"consultId": id}),
            )
            .unwrap();
        assert_eq!(detail["panelSeating"]["summary"], "panel=1 seated");
        assert_eq!(detail["requestedPlan"]["panelSpec"]["iqFloor"], 50.0);
        assert_eq!(detail["executedPlan"]["panelSpec"]["size"], 1);
        let observations = runtime
            .store
            .list_consult_observations_filtered(None, 10, None)
            .unwrap();
        let observation = observations
            .iter()
            .find(|row| row.consult.consult_id == id)
            .unwrap();
        assert_eq!(
            consult_list_row(observation).unwrap()["panelSeating"]["requested"],
            1
        );
        let output = std::fs::read_to_string(runtime.core_ctx.project_root.join(format!(
            ".cortexkit/prefrontal/task-outputs/consult-{id}.md"
        )))
        .unwrap();
        assert!(!output.contains("size_reduced"), "{output}");
        assert!(!output.contains("70.0"), "{output}");
        let calls = recorder.panel_select_calls.lock().unwrap();
        assert!(calls[0].panel_spec.get("size").is_none());
        assert!(calls[0].panel_spec.get("iqFloor").is_none());
    }

    /// Round-zero seats run the variant routing chose per seat in
    /// `policy.seatedVariants`, over the member's `promptParams`. A seat whose
    /// entry carries no `reasoningVariant` (an older routing module) keeps its
    /// `promptParams` variant. The stored panel names each seat's variant and
    /// the rule that chose it.
    #[tokio::test]
    async fn round_zero_seats_run_and_record_routings_per_seat_variant() {
        let recorder = Arc::new(FakeRouteCooldownRecorder::default());
        let mut selection = selected_panel(2, None);
        selection.members[0].prompt_params = json!({"variant": "max"});
        selection.members[1].prompt_params = json!({"variant": "high"});
        selection.policy = Some(
            json!({"selection": "class_policy", "width": 2, "floor": 50, "seatedVariants": [
                {"slot": 0, "routeKey": "mock/member-0", "variant": "base", "reasoningVariant": "xhigh", "reasoningVariantSource": "consumer"},
                {"slot": 1, "routeKey": "mock/member-1", "variant": "base"},
            ]}),
        );
        *recorder.panel_select_result.lock().unwrap() = Some(Ok(selection));
        let runtime = runtime_with_cooldown_recorder(recorder);
        let id = "ct-routed-seat-variants";
        let snapshot = seed_panel_snapshot(&runtime, id, "EVALUATE", 2);
        assert!(runtime
            .campaign
            .select_and_enter_fanout(runtime.owned_campaign_ports(), &snapshot)
            .await
            .unwrap());
        let snapshot = runtime.store.get_consult_snapshot(id).unwrap().unwrap();
        let seats: Vec<Option<PanelMember>> =
            serde_json::from_str(&snapshot.panel_round.as_ref().unwrap().panel_json).unwrap();
        let recorded = seats
            .iter()
            .map(|seat| seat.as_ref().unwrap().seat_variant.clone().unwrap())
            .map(|seat| (seat.variant, seat.source))
            .collect::<Vec<_>>();
        assert_eq!(
            recorded,
            [
                (Some("xhigh".to_string()), "consumer".to_string()),
                (Some("high".to_string()), "prompt_params".to_string()),
            ]
        );
        assert!(!runtime
            .campaign
            .drive_consult_fanout(runtime.owned_campaign_ports(), &snapshot)
            .await
            .unwrap());
        let snapshot = runtime.store.get_consult_snapshot(id).unwrap().unwrap();
        let sent = |slot: usize| {
            let attempt = snapshot
                .attempts
                .iter()
                .find(|attempt| {
                    attempt.phase == ConsultPhase::Fanout
                        && attempt.subject_key == format!("slot{slot}:mock/member-{slot}")
                })
                .unwrap();
            let payload = runtime
                .store
                .get_llm_attempt_payload(&attempt.attempt_id)
                .unwrap()
                .unwrap();
            serde_json::from_str::<Value>(&payload).unwrap()["model"]["variant"].clone()
        };
        assert_eq!((sent(0), sent(1)), (json!("xhigh"), json!("high")));
    }

    #[tokio::test]
    async fn audit_class_policy_two_of_three_keeps_shortfall_causes() {
        let recorder = Arc::new(FakeRouteCooldownRecorder::default());
        let mut selection = selected_panel(
            2,
            Some(json!({
                "code": "size_reduced", "seated": 2,
                "causes": [{"model": "mock/quota-wall", "reason": "quota_exhausted", "detail": "quota exhausted until next window"}],
            })),
        );
        selection.policy = Some(json!({"selection": "class_policy", "width": 3, "floor": 80}));
        *recorder.panel_select_result.lock().unwrap() = Some(Ok(selection));
        let runtime = runtime_with_cooldown_recorder(recorder);
        let id = "ct-audit-class-policy-shortfall";
        let snapshot = seed_panel_snapshot(&runtime, id, "AUDIT", 5);
        assert!(runtime
            .campaign
            .select_and_enter_fanout(runtime.owned_campaign_ports(), &snapshot)
            .await
            .unwrap());
        let detail = runtime
            .campaign
            .consult_runtime_consult_get_query_seam(
                runtime.campaign_ports(),
                json!({"consultId": id}),
            )
            .unwrap();
        assert_eq!(detail["panelSeating"]["requested"], 3);
        assert_eq!(detail["panelSeating"]["seated"], 2);
        assert_eq!(detail["panelSeating"]["shortfallCode"], "size_reduced");
        let text = detail["panelSeating"]["shortfallText"].as_str().unwrap();
        assert!(text.contains("1 quota_exhausted"), "{text}");
        assert!(text.contains("mock/quota-wall: quota_exhausted"), "{text}");
        assert_eq!(detail["executedPlan"]["panelSpec"]["iqFloor"], 80.0);
    }

    #[tokio::test]
    async fn audit_class_policy_two_of_three_ignores_six_seat_classifier_hint() {
        let recorder = Arc::new(FakeRouteCooldownRecorder::default());
        let mut causes = vec![
            json!({"model": "anthropic/claude-opus-5-5", "reason": "quota_exhausted", "detail": "weekly headroom is reserved for heads"}),
        ];
        for (reason, count) in [
            ("family_duplicate", 2),
            ("excluded_by_operator", 52),
            ("excluded", 11),
            ("unavailable", 697),
        ] {
            causes.extend(
                (0..count).map(
                    |slot| json!({"model": format!("mock/{reason}-{slot}"), "reason": reason}),
                ),
            );
        }
        let mut selection = selected_panel(
            2,
            Some(json!({"code": "diversity_unmeetable", "seated": 2, "causes": causes})),
        );
        selection.policy = Some(json!({"selection": "class_policy", "width": 3, "floor": 80}));
        *recorder.panel_select_result.lock().unwrap() = Some(Ok(selection));
        let runtime = runtime_with_cooldown_recorder(recorder);
        let id = "ct-audit-six-seat-hint";
        seed_panel_snapshot(&runtime, id, "AUDIT", 6);
        // Neither an eight-member legacy roster nor the classifier's six-seat
        // hint may override routing's three-seat policy.
        let roster = json!({"audit": (0..8).map(|slot| json!({"model": format!("legacy/{slot}")})).collect::<Vec<_>>()});
        let conn = rusqlite::Connection::open(&runtime.core_ctx.sqlite_path).unwrap();
        conn.execute("UPDATE consult SET selection_mode='roster_by_class',roster_json=?2 WHERE consult_id=?1",
            rusqlite::params![id, roster.to_string()]).unwrap();
        let snapshot = runtime.store.get_consult_snapshot(id).unwrap().unwrap();
        assert!(runtime
            .campaign
            .select_and_enter_fanout(runtime.owned_campaign_ports(), &snapshot)
            .await
            .unwrap());
        let snapshot = runtime.store.get_consult_snapshot(id).unwrap().unwrap();
        assert_eq!(snapshot.consult.phase, LifecyclePhase::Fanout);
        assert!(snapshot.consult.terminal_reason.is_none());
        let detail = runtime
            .campaign
            .consult_runtime_consult_get_query_seam(
                runtime.campaign_ports(),
                json!({"consultId": id}),
            )
            .unwrap();
        assert_eq!(detail["panelSeating"]["requested"], 3);
        assert_eq!(detail["panelSeating"]["seated"], 2);
        assert_eq!(
            detail["panelSeating"]["summary"],
            "panel=3 requested, 2 seated: diversity_unmeetable"
        );
        let text = detail["panelSeating"]["shortfallText"].as_str().unwrap();
        for expected in [
            "1 quota_exhausted",
            "2 family_duplicate",
            "52 excluded_by_operator",
            "11 excluded",
            "697 unavailable",
        ] {
            assert!(text.contains(expected), "missing {expected}: {text}");
        }
        assert!(!text.contains("mock/excluded_by_operator-"), "{text}");
        assert!(!text.contains("mock/unavailable-"), "{text}");
        assert!(
            text.contains("weekly headroom is reserved for heads"),
            "{text}"
        );
        let stored_shortfall: Value = serde_json::from_str(
            runtime.store.list_panel_rounds(id).unwrap()[0]
                .shortfall_json
                .as_deref()
                .unwrap(),
        )
        .unwrap();
        assert_eq!(
            stored_shortfall["causes"].as_array().unwrap().len(),
            1 + 2 + 52 + 11 + 697
        );
        assert!(stored_shortfall["causes"]
            .as_array()
            .unwrap()
            .iter()
            .any(|cause| {
                cause["model"] == "mock/excluded_by_operator-0"
                    && cause["reason"] == "excluded_by_operator"
            }));
        assert!(stored_shortfall["causes"]
            .as_array()
            .unwrap()
            .iter()
            .any(|cause| {
                cause["model"] == "mock/unavailable-0" && cause["reason"] == "unavailable"
            }));
        assert!(stored_shortfall["causes"]
            .as_array()
            .unwrap()
            .iter()
            .any(|cause| {
                cause["model"] == "anthropic/claude-opus-5-5"
                    && cause["detail"] == "weekly headroom is reserved for heads"
            }));
        assert_eq!(detail["executedPlan"]["panelSpec"]["size"], 3);
        let conn = rusqlite::Connection::open(&runtime.core_ctx.sqlite_path).unwrap();
        conn.execute("UPDATE consult SET prompt_json=?2 WHERE consult_id=?1", rusqlite::params![id,
            json!({"prompt": "Audit the supplied change", "panelSpecOverride": {"size": 6, "iq_floor": 70}}).to_string()]).unwrap();
        let detail = runtime
            .campaign
            .consult_runtime_consult_get_query_seam(
                runtime.campaign_ports(),
                json!({"consultId": id}),
            )
            .unwrap();
        assert_eq!(detail["requestedPlan"]["panelSpec"]["size"], 3);
        assert_eq!(detail["requestedPlan"]["panelSpec"]["iqFloor"], 80.0);
    }

    #[test]
    fn partition_parent_wake_reports_unreadable_panel_seating_as_unknown() {
        let result = json!({
            "partitionCount": 1,
            "partitions": [{
                "partitionId": 1,
                "phase": "failed",
                "terminalReason": "panel_unavailable",
                "panelRefusal": {
                    "requested": 4,
                    "seated": null,
                    "earliestResetAtMs": null,
                    "shortfall": {"causes": []}
                },
                "fileFence": []
            }]
        });
        let wake = partition_parent_report_header(&result);
        assert!(wake.contains("unknown/4 seats"), "{wake}");
        assert!(!wake.contains("0/4 seats"), "{wake}");
    }

    #[test]
    fn panel_shortfall_without_causes_does_not_claim_a_cause_histogram() {
        let text = panel_shortfall_text(
            Some(3),
            Some(1),
            &json!({"code": "panel_unavailable", "causes": []}),
        )
        .unwrap();
        assert_eq!(
            text,
            "requested 3, seated 1: panel_unavailable; no cause histogram recorded"
        );
    }

    #[test]
    fn panel_shortfall_funnel_keeps_catalog_inventory_out_of_seating_histogram() {
        let mut shortfall = json!({"code": "diversity_unmeetable", "funnel": {
            "catalog": 3, "reachable": 3, "operatorAdmitted": 3, "packageFit": 2,
            "quotaEligible": 2, "adequacyEligible": 2, "distinctFamilies": 2, "initiallyAdmitted": 2
        }, "causes": [{"model": "third/walled", "reason": "quota_exhausted"}]});
        let baseline = panel_shortfall_text(Some(3), Some(2), &shortfall).unwrap();
        shortfall["funnel"]["catalog"] = json!(503);
        shortfall["funnel"]["operatorAdmitted"] = json!(253);
        shortfall["funnel"]["reachable"] = json!(253);
        shortfall["funnel"]["quotaEligible"] = json!(252);
        shortfall["funnel"]["packageFit"] = json!(252);
        shortfall["causes"]
            .as_array_mut()
            .unwrap()
            .extend((0..500).map(|index| {
            json!({
                "model": format!("irrelevant/catalog-{index}"),
                "reason": if index < 250 { "unscored_awaiting_placement" } else { "below_iq_floor" }
            })
        }));
        let text = panel_shortfall_text(Some(3), Some(2), &shortfall).unwrap();
        assert_eq!(
            text.replace("catalog=503", "catalog=3")
                .replace("operatorAdmitted=253", "operatorAdmitted=3")
                .replace("reachable=253", "reachable=3")
                .replace("quotaEligible=252", "quotaEligible=2")
                .replace("packageFit=252", "packageFit=2"),
            baseline
        );
        assert!(
            text.contains("distinctFamilies=2 -> initiallyAdmitted=2"),
            "{text}"
        );
        assert!(
            !text.contains("causes:")
                && !text.contains("below_iq_floor")
                && !text.contains("unscored_awaiting_placement"),
            "{text}"
        );
        assert_eq!(shortfall["causes"].as_array().unwrap().len(), 501);
    }

    fn retry_header_attempt(
        route: &str,
        attempt_id: &str,
        attempt_n: i64,
        state: LlmAttemptState,
        error_code: Option<&str>,
    ) -> LlmAttemptRecord {
        LlmAttemptRecord {
            attempt_id: attempt_id.to_owned(),
            consult_id: "ct-argon-retry-header".to_owned(),
            phase: ConsultPhase::Fanout,
            round: 0,
            subject_key: format!("slot2:{route}"),
            attempt_n,
            phase_epoch: 1,
            input_evidence_watermark: 1,
            send_payload_json: "{}".to_owned(),
            payload_digest: format!("digest-{attempt_n}"),
            registry_context_json: None,
            usage_json: None,
            session_id: "session-argon".to_owned(),
            send_id: format!("send-argon-{attempt_n}"),
            state,
            next_action_at: 10,
            probe_attempts: 0,
            cancel_requested_at: None,
            cancel_grace_at: None,
            result_ref: (state == LlmAttemptState::Replied).then(|| "member_verdict".to_owned()),
            rejected_text: error_code.map(|_| "invalid verdict".to_owned()),
            error_json: error_code.map(|code| json!({"code": code}).to_string()),
            late_recovery_status: None,
            created_at: attempt_n,
            sent_at: Some(attempt_n),
            settled_at: Some(attempt_n + 1),
        }
    }

    fn retry_header_verdicts(
        route: &str,
        recovered_attempt_id: Option<&str>,
    ) -> Vec<prefrontal_core::consult::MemberVerdictRecord> {
        let mut verdicts = Vec::new();
        if let Some(attempt_id) = recovered_attempt_id {
            verdicts.push(prefrontal_core::consult::MemberVerdictRecord {
                round: 0,
                member_key: format!("slot2:{route}"),
                attempt_id: attempt_id.to_owned(),
                verdict_json: r#"{"verdict_status":"final"}"#.to_owned(),
                based_on: 1,
                ingest_flags_json: "[]".to_owned(),
            });
        }
        for slot in [0, 1] {
            verdicts.push(prefrontal_core::consult::MemberVerdictRecord {
                round: 0,
                member_key: format!("slot{slot}:mock/member-{slot}"),
                attempt_id: format!("attempt-member-{slot}"),
                verdict_json: r#"{"verdict_status":"final"}"#.to_owned(),
                based_on: 1,
                ingest_flags_json: "[]".to_owned(),
            });
        }
        verdicts
    }

    fn retry_panel_header(
        attempts: &[LlmAttemptRecord],
        verdicts: &[prefrontal_core::consult::MemberVerdictRecord],
        cause_attempt_ids: &[&str],
    ) -> String {
        let route = "google/antigravity-gemini-4-argon";
        let shortfall = json!({
            "code": "size_reduced",
            "seated": 3,
            "causes": cause_attempt_ids.iter().map(|attempt_id| json!({
                "model": route,
                "slot": "slot2",
                "reason": "member_died",
                "detail": "member_verdict_invalid_shape",
                "attemptId": attempt_id,
                "round": 0
            })).collect::<Vec<_>>()
        });
        let successful_retries = successful_member_retry_reasons(attempts, verdicts);
        let seating = panel_seating_summary_with_delivery(
            Some(3),
            Some(3),
            Some(&shortfall),
            Some(delivered_verdict_seat_count(verdicts)),
            &successful_retries,
        );
        consult_notify_digest(&json!({
            "header": {"panelSeating": seating},
            "narrative": "Synthesis used the panel verdicts."
        }))
    }

    #[test]
    fn successful_member_retry_from_superseded_attempts_reports_the_retry_count_without_a_false_size_reduction(
    ) {
        let route = "google/antigravity-gemini-4-argon";
        for (attempt_count, retried) in [(2, "retried once"), (3, "retried 2 times")] {
            let mut attempts: Vec<_> = (1..attempt_count)
                .map(|attempt_n| {
                    retry_header_attempt(
                        route,
                        &format!("attempt-argon-superseded-{attempt_n}"),
                        attempt_n,
                        LlmAttemptState::Superseded,
                        Some("member_verdict_invalid_shape"),
                    )
                })
                .collect();
            let replied = retry_header_attempt(
                route,
                "attempt-argon-replied",
                attempt_count,
                LlmAttemptState::Replied,
                None,
            );
            let verdicts = retry_header_verdicts(route, Some(&replied.attempt_id));
            attempts.push(replied);
            let first = attempts[0].attempt_id.clone();
            let header = retry_panel_header(&attempts, &verdicts, &[first.as_str()]);

            assert_eq!(
            header,
            format!("Panel: requested 3, seated 3; no cause histogram recorded; execution outcomes: 1 {retried}; execution details: google/antigravity-gemini-4-argon: {retried} (member_verdict_invalid_shape)\nVerdict: present (read the output file)")
        );
        }
    }

    #[test]
    fn all_member_attempts_failed_keep_member_death_and_size_reduction() {
        let route = "google/antigravity-gemini-4-argon";
        let attempts = [1, 2, 3].map(|attempt_n| {
            retry_header_attempt(
                route,
                &format!("attempt-argon-{attempt_n}"),
                attempt_n,
                LlmAttemptState::Failed,
                Some("member_verdict_invalid_shape"),
            )
        });
        let verdicts = retry_header_verdicts(route, None);
        let header = retry_panel_header(&attempts, &verdicts, &["attempt-argon-3"]);

        assert_eq!(
        header,
        "Panel: requested 3, seated 3, replied 2: size_reduced; no cause histogram recorded; execution outcomes: 1 member_died; execution details: google/antigravity-gemini-4-argon: member_died (member_verdict_invalid_shape)\nVerdict: present (read the output file)"
    );
    }

    #[test]
    fn unreadable_panel_seating_is_unknown_in_consult_wakes() {
        let seating = panel_seating_from_plan_and_round(
            &json!({"panelSpec": {"size": 4}}),
            Some("not json"),
            Some(r#"{"code":"panel_unavailable","seated":1,"causes":[]}"#),
        )
        .unwrap();
        assert_eq!(seating.requested, Some(4));
        assert_eq!(seating.seated, None);
        assert_eq!(
            seating.shortfall_text.as_deref(),
            Some("requested 4, seated unknown: panel_unavailable; no cause histogram recorded")
        );

        let successful_wake = consult_notify_digest(&json!({
            "header": {"panelSeating": seating}
        }));
        assert!(successful_wake.contains("Panel: requested 4, seated unknown"));

        let failure_wake = consult_notify_digest(&json!({
            "failure": {"code": "panel_unavailable"},
            "header": {"panelSeating": seating}
        }));
        assert!(failure_wake.contains("Panel: requested 4, seated unknown"));
    }

    #[tokio::test]
    async fn audit_class_policy_one_of_three_refuses_with_policy_floor_and_missing_causes() {
        let recorder = Arc::new(FakeRouteCooldownRecorder::default());
        let mut selection = selected_panel(1, None);
        selection.policy = Some(json!({"selection": "class_policy", "width": 3, "floor": 80}));
        *recorder.panel_select_result.lock().unwrap() = Some(Ok(selection));
        let runtime = runtime_with_cooldown_recorder(recorder);
        let id = "ct-audit-policy-unavailable";
        let snapshot = seed_panel_snapshot(&runtime, id, "AUDIT", 5);
        assert!(!runtime
            .campaign
            .select_and_enter_fanout(runtime.owned_campaign_ports(), &snapshot)
            .await
            .unwrap());
        let snapshot = runtime.store.get_consult_snapshot(id).unwrap().unwrap();
        assert_eq!(
            snapshot.consult.terminal_reason.as_deref(),
            Some("panel_unavailable")
        );
        assert!(snapshot.attempts.is_empty());
        let output = std::fs::read_to_string(runtime.core_ctx.project_root.join(format!(
            ".cortexkit/prefrontal/task-outputs/consult-{id}.md"
        )))
        .unwrap();
        assert!(
            output
                .contains("requested 3, seated 1: panel_unavailable; no cause histogram recorded"),
            "{output}"
        );
        assert!(output.contains("80.0"), "{output}");
        assert!(!output.contains("per-model cause histogram"), "{output}");
    }

    #[test]
    fn panel_reset_uses_structured_timestamps_not_display_detail() {
        let shortfall = json!({"causes": [
            {"reset_at_ms": 1700360000000i64, "detail": "reworded quota explanation"},
            {"resetAtMs": 1700350000000i64},
            {"retryAtMs": 1700355000000i64},
            {"detail": "until_ms=1"},
            {"reset_at_ms": -1},
            {"reset_at_ms": "not a timestamp"}
        ]});
        assert_eq!(earliest_panel_reset(Some(&shortfall)), Some(1700350000000));
        assert_eq!(
            earliest_panel_reset(Some(
                &json!({"causes": [{"detail": "until_ms=1700350000000"}]})
            )),
            None
        );
        assert_eq!(earliest_panel_reset(None), None);
    }

    #[test]
    fn panel_shortfall_compacts_many_route_causes_and_pins_rendered_bytes() {
        let mut causes = Vec::new();
        causes.extend((0..200).map(|slot| {
            json!({"model": format!("mock/excluded-{slot}"), "reason": "excluded_by_operator"})
        }));
        causes.extend((0..300).map(
            |slot| json!({"model": format!("mock/unavailable-{slot}"), "reason": "unavailable"}),
        ));
        causes.extend((0..59).map(|slot| {
            json!({"model": format!("mock/deprecated-{slot}"), "reason": "deprecated_upstream"})
        }));
        causes.extend([
            json!({"model": "mock/actionable-quota", "reason": "quota_exhausted"}),
            json!({"model": "mock/actionable-iq", "reason": "below_iq_floor"}),
            json!({"model": "mock/actionable-duplicate", "reason": "family_duplicate"}),
            json!({"model": "mock/actionable-package", "reason": "package_exceeds_ceiling"}),
            json!({"model": "mock/actionable-cooldown", "reason": "cooldown_active"}),
        ]);
        let shortfall = json!({"code": "diversity_unmeetable", "causes": causes});
        let text = panel_shortfall_text(Some(8), Some(3), &shortfall).unwrap();
        // Reasons that could clear and fill a seat lead, catalog noise trails.
        let expected = "requested 8, seated 3: diversity_unmeetable; causes: 1 quota_exhausted, 1 below_iq_floor, 1 cooldown_active, 1 family_duplicate, 1 package_exceeds_ceiling, 59 deprecated_upstream, 200 excluded_by_operator, 300 unavailable; near-misses: mock/actionable-quota: quota_exhausted, mock/actionable-iq: below_iq_floor, mock/actionable-duplicate: family_duplicate; +2 more; full list in the consult record";
        assert_eq!(text.as_bytes(), expected.as_bytes());
        assert!(!text.contains("mock/excluded-"), "{text}");
        assert!(!text.contains("mock/unavailable-"), "{text}");
        assert!(!text.contains("mock/deprecated-"), "{text}");
        assert!(
            !text.contains("causes: 0 ") && !text.contains(", 0 "),
            "zero-count causes must be omitted: {text}"
        );
        let fitting = panel_seating_summary(Some(4), Some(4), None);
        assert_eq!(fitting.summary, "panel=4 seated");
        assert!(fitting.shortfall_text.is_none());
    }

    /// Routing's `floor_unmeetable` answer as stored for a consult: routing's contract
    /// puts the causes and the message under `detail` (`PanelShortfallDetail {message,
    /// package_tokens?, causes}`), not at the top level where core's own shortfalls keep
    /// them.
    fn routing_floor_unmeetable_shortfall() -> Value {
        let mut causes = vec![
            json!({"model": "synthetic/quota-a", "reason": "quota_exhausted", "detail": "weekly quota used", "reset_at_ms": 1_796_400_000_000_i64}),
            json!({"model": "synthetic/quota-b", "reason": "quota_exhausted", "reset_at_ms": 1_796_311_147_000_i64}),
            json!({"model": "synthetic/quota-c", "reason": "quota_exhausted", "reset_at_ms": 1_796_311_147_000_i64}),
            json!({"model": "synthetic/low-iq-a", "reason": "below_iq_floor"}),
            json!({"model": "synthetic/low-iq-b", "reason": "below_iq_floor"}),
            json!({"model": "synthetic/embedder", "reason": "not_chat_model:embedding"}),
            json!({"model": "synthetic/painter", "reason": "not_chat_model:image"}),
            json!({"model": "synthetic/retired", "reason": "deprecated_upstream"}),
        ];
        causes.extend((0..3).map(|index| json!({"model": format!("synthetic/excluded-{index}"), "reason": "excluded_by_operator"})));
        causes.extend((0..2).map(|index| json!({"model": format!("synthetic/unplaced-{index}"), "reason": "unscored_awaiting_placement"})));
        causes.extend((0..2).map(
            |index| json!({"model": format!("synthetic/offline-{index}"), "reason": "unavailable"}),
        ));
        json!({
            "code": "floor_unmeetable",
            "seated": 2,
            "detail": {
                "message": "only 2 of 3 requested panel slots can be filled with demand bar 2024.54 Final admission seated 2 of 3 requested slots.",
                "package_tokens": 41_000,
                "causes": causes
            }
        })
    }

    #[test]
    fn routing_floor_unmeetable_shortfall_counts_causes_under_detail_with_the_earliest_quota_reset()
    {
        let shortfall = routing_floor_unmeetable_shortfall();
        let text = panel_shortfall_text(Some(3), Some(2), &shortfall).unwrap();
        let expected = "requested 3, seated 2: floor_unmeetable; causes: 3 quota_exhausted (earliest reset 2026-12-03 15:19:07 UTC), 2 below_iq_floor, 1 deprecated_upstream, 3 excluded_by_operator, 2 not_chat_model:*, 2 unavailable, 2 unscored_awaiting_placement; near-misses: synthetic/quota-a: quota_exhausted (weekly quota used), synthetic/quota-b: quota_exhausted, synthetic/quota-c: quota_exhausted; +2 more; full list in the consult record";
        assert_eq!(text, expected);
        assert!(!text.contains("no cause histogram recorded"), "{text}");
        assert!(
            !text.contains("synthetic/excluded-") && !text.contains("synthetic/embedder"),
            "{text}"
        );

        // Core's ledger copies routing's causes to the top level and adds one
        // entry per missing seat; each routing cause still counts once.
        let mut recorded = shortfall.clone();
        let mut top_level = shortfall["detail"]["causes"].as_array().unwrap().clone();
        top_level.push(json!({"slot": "slot2", "reason": "floor_unmeetable", "source": "routing_shortfall", "detail": shortfall["detail"].clone()}));
        recorded["causes"] = Value::Array(top_level);
        assert_eq!(
            panel_shortfall_text(Some(3), Some(2), &recorded).unwrap(),
            expected
        );

        // With a candidate funnel the cause list stays out, and routing's message
        // is read from `detail.message`.
        let mut funnel = shortfall;
        funnel["funnel"] = json!({"catalog": 20, "initiallyAdmitted": 2});
        let text = panel_shortfall_text(Some(3), Some(2), &funnel).unwrap();
        assert_eq!(text, "requested 3, seated 2: floor_unmeetable; only 2 of 3 requested panel slots can be filled with demand bar 2024.54 Final admission seated 2 of 3 requested slots.; candidate funnel: catalog=20 -> initiallyAdmitted=2");
    }

    #[tokio::test]
    async fn panel_shortfalls_refuse_unavailable_breadth_and_surface_honestly() {
        let shortfall = diversity_shortfall();
        let mut audit_shortfall = shortfall.clone();
        audit_shortfall["causes"]
            .as_array_mut()
            .unwrap()
            .push(json!({
                "model":"xai/grok-4.7", "reason":"quota_exhausted", "resetAtMs":1_893_542_400_000.0
            }));
        let shortfall_text = "requested 3, seated 1: diversity_unmeetable; causes: 1 quota_exhausted (earliest reset 2030-01-02 00:00:00 UTC), 2 family_duplicate; near-misses: mock/duplicate-a: family_duplicate, mock/duplicate-b: family_duplicate, xai/grok-4.7: quota_exhausted";

        let audit_recorder = Arc::new(FakeRouteCooldownRecorder::default());
        *audit_recorder.panel_select_result.lock().unwrap() =
            Some(Ok(selected_panel(1, Some(audit_shortfall))));
        let audit_runtime = runtime_with_cooldown_recorder(audit_recorder);
        audit_runtime
            .store
            .register_inbox_test_heads_for_parents()
            .unwrap();
        let audit_snapshot = seed_panel_snapshot(&audit_runtime, "ct-audit-refuse", "AUDIT", 3);
        assert!(!audit_runtime
            .campaign
            .select_and_enter_fanout(audit_runtime.owned_campaign_ports(), &audit_snapshot)
            .await
            .unwrap());
        let audit = audit_runtime
            .store
            .get_consult("ct-audit-refuse")
            .unwrap()
            .unwrap();
        assert_eq!(audit.phase, LifecyclePhase::Failed);
        assert_eq!(audit.terminal_reason.as_deref(), Some("panel_unavailable"));
        let audit_output = audit_runtime
            .core_ctx
            .project_root
            .join(".cortexkit/prefrontal/task-outputs/consult-ct-audit-refuse.md");
        assert!(std::fs::read_to_string(&audit_output)
            .unwrap()
            .contains(shortfall_text));
        let audit_wake: Value = serde_json::from_str(
            &crate::inbox::family_a::legacy_notice_payload_for_tests(
                &audit_runtime.store,
                "notify-consult-ct-audit-refuse",
            )
            .unwrap()
            .payload_json,
        )
        .unwrap();
        let wake_text = audit_wake["parts"][0]["text"].as_str().unwrap();
        assert!(
            wake_text.contains("Failure: panel_unavailable"),
            "{wake_text}"
        );
        assert_eq!(
            wake_text.matches("Panel: 1/3 seats filled").count(),
            1,
            "{wake_text}"
        );
        assert!(
            wake_text.contains("Routing checks walled models again: 2030-01-02 00:00:00 UTC (in "),
            "{wake_text}"
        );
        assert!(
            wake_text.contains("xai/grok-4.7: quota_exhausted (reset 2030-01-02 00:00:00 UTC (in "),
            "{wake_text}"
        );
        assert!(
            wake_text.contains("Other rejections (across 1 panel selections): family_duplicate=2"),
            "{wake_text}"
        );
        assert!(!wake_text.contains("1893542400000"), "{wake_text}");
        assert!(!wake_text.contains(shortfall_text), "{wake_text}");
        assert!(
            wake_text.contains("Full routing rejection list is in the consult output file."),
            "{wake_text}"
        );
        assert!(
            wake_text
                .lines()
                .filter_map(|line| line.strip_prefix("Output: "))
                .any(|path| prefrontal_process::paths_equal(Path::new(path), &audit_output)),
            "{wake_text}"
        );
        assert!(
            !wake_text.contains("panel shortfall: diversity_unmeetable"),
            "{wake_text}"
        );

        let spec_recorder = Arc::new(FakeRouteCooldownRecorder::default());
        *spec_recorder.panel_select_result.lock().unwrap() =
            Some(Ok(selected_panel(1, Some(shortfall.clone()))));
        let spec_runtime = runtime_with_cooldown_recorder(spec_recorder);
        let spec_snapshot = seed_spec_panel_snapshot(&spec_runtime, "ct-spec-refuse", "AUDIT", 3);
        assert!(!spec_runtime
            .campaign
            .select_and_enter_fanout(spec_runtime.owned_campaign_ports(), &spec_snapshot)
            .await
            .unwrap());
        let spec = spec_runtime
            .store
            .get_consult("ct-spec-refuse")
            .unwrap()
            .unwrap();
        assert!(!spec.phase.is_terminal());
        let ask = AskStore::get(
            &*spec_runtime.store,
            "owner-loop-wall-ct-spec-refuse-seating",
        )
        .unwrap()
        .expect("a one-seat spec panel must park with an owner ask");
        assert!(ask.question.contains("SPEC! ct-spec- seating_shortfall"));
        assert!(ask.question.contains("diversity_unmeetable"));
        assert!(ask.question.contains("family_duplicate"));
        assert!(ask.question.contains("continue with the seats available"));
        assert!(
            ask.question.contains(
                "requested 3, seated 1: diversity_unmeetable; causes: 2 family_duplicate"
            ),
            "{}",
            ask.question
        );
        assert!(!ask.question.contains("\"causes\""), "{ask:?}");
        let spec_status = spec_runtime
            .campaign
            .spec
            .status(
                spec_runtime.as_ref(),
                json!({"consultId": "ct-spec-refuse"}),
            )
            .unwrap();
        assert_eq!(
            spec_status["consults"][0]["panelSeating"]["summary"],
            json!("panel=3 requested, 1 seated: diversity_unmeetable")
        );
        assert_eq!(
            spec_status["consults"][0]["statusToken"],
            json!("SPEC! ct-spec- seating_shortfall")
        );
        assert_eq!(spec_status["consults"][0]["holding"], ask.question);

        let evaluate_recorder = Arc::new(FakeRouteCooldownRecorder::default());
        *evaluate_recorder.panel_select_result.lock().unwrap() =
            Some(Ok(selected_panel(1, Some(shortfall.clone()))));
        let evaluate_runtime = runtime_with_cooldown_recorder(evaluate_recorder);
        let evaluate_snapshot =
            seed_panel_snapshot(&evaluate_runtime, "ct-evaluate-degraded", "EVALUATE", 3);
        assert!(!evaluate_runtime
            .campaign
            .select_and_enter_fanout(evaluate_runtime.owned_campaign_ports(), &evaluate_snapshot)
            .await
            .unwrap());
        let evaluate = evaluate_runtime
            .store
            .get_consult("ct-evaluate-degraded")
            .unwrap()
            .unwrap();
        assert_eq!(evaluate.phase, LifecyclePhase::Failed);
        assert_eq!(
            evaluate.terminal_reason.as_deref(),
            Some("panel_unavailable")
        );
        let shortfall_json = shortfall.to_string();
        assert_eq!(
            evaluate_runtime
                .store
                .list_panel_rounds("ct-evaluate-degraded")
                .unwrap()[0]
                .shortfall_json
                .as_deref(),
            Some(shortfall_json.as_str())
        );
        assert!(
            assess_synthesis(ConsultClass::Evaluate, &[], false, 1, false)
                .sentinels
                .contains(&prefrontal_core::consult::SynthesisSentinel::PanelBelowBreadth)
        );

        let one_recorder = Arc::new(FakeRouteCooldownRecorder::default());
        *one_recorder.panel_select_result.lock().unwrap() = Some(Ok(selected_panel(1, None)));
        let one_runtime = runtime_with_cooldown_recorder(one_recorder);
        let one_snapshot = seed_panel_snapshot(&one_runtime, "ct-audit-one-seat", "AUDIT", 1);
        assert!(one_runtime
            .campaign
            .select_and_enter_fanout(one_runtime.owned_campaign_ports(), &one_snapshot)
            .await
            .unwrap());
        assert_eq!(
            one_runtime
                .store
                .get_consult("ct-audit-one-seat")
                .unwrap()
                .unwrap()
                .phase,
            LifecyclePhase::Fanout
        );

        let partial_recorder = Arc::new(FakeRouteCooldownRecorder::default());
        *partial_recorder.panel_select_result.lock().unwrap() =
            Some(Ok(selected_panel(2, Some(shortfall.clone()))));
        let partial_runtime = runtime_with_cooldown_recorder(partial_recorder);
        let partial_snapshot =
            seed_panel_snapshot(&partial_runtime, "ct-audit-partial", "AUDIT", 4);
        assert!(partial_runtime
            .campaign
            .select_and_enter_fanout(partial_runtime.owned_campaign_ports(), &partial_snapshot)
            .await
            .unwrap());
        let projection = partial_runtime
            .campaign
            .consult
            .get_query(
                partial_runtime.as_ref(),
                json!({"consultId": "ct-audit-partial"}),
            )
            .unwrap();
        assert_eq!(
            projection["panelSeating"]["summary"],
            json!("panel=4 requested, 2 seated: diversity_unmeetable")
        );
        let listed = partial_runtime
            .campaign
            .consult
            .list_query(partial_runtime.as_ref(), json!({"callerSession": "parent"}))
            .unwrap();
        assert!(listed["consults"]
            .as_array()
            .is_some_and(|rows| rows.iter().any(|row| {
                row["consultId"] == json!("ct-audit-partial")
                    && row["panelSeating"]["summary"]
                        == json!("panel=4 requested, 2 seated: diversity_unmeetable")
            })));

        let replay_recorder = Arc::new(FakeRouteCooldownRecorder::default());
        *replay_recorder.panel_select_result.lock().unwrap() =
            Some(Ok(selected_panel(1, Some(shortfall))));
        let replay_runtime = runtime_with_cooldown_recorder(replay_recorder.clone());
        let replay_snapshot = seed_panel_snapshot(&replay_runtime, "ct-frozen-seat", "AUDIT", 3);
        let frozen_panel = PanelRoundInput {
            consult_id: "ct-frozen-seat".to_string(),
            round: 0,
            panel_json: json!([{"routeKey": "mock/frozen"}]).to_string(),
            runner_up_json: "[]".to_string(),
            admission_snapshot_ref: "frozen-panel".to_string(),
            shortfall_json: Some(diversity_shortfall().to_string()),
            selection_meta_json: None,
        };
        assert_eq!(
            replay_runtime
                .store
                .record_panel_selection(ConsultPhase::Gather, 1, &frozen_panel, now_ms())
                .unwrap(),
            FenceOutcome::Applied(true)
        );
        assert!(replay_runtime
            .campaign
            .select_and_enter_fanout(replay_runtime.owned_campaign_ports(), &replay_snapshot)
            .await
            .unwrap());
        let replay = replay_runtime
            .store
            .get_consult("ct-frozen-seat")
            .unwrap()
            .unwrap();
        assert_eq!(replay.phase, LifecyclePhase::Fanout);
        assert!(replay.terminal_reason.is_none());
        assert!(replay_recorder
            .panel_select_calls
            .lock()
            .unwrap()
            .is_empty());
    }

    #[tokio::test]
    async fn a_full_panel_with_a_package_replacement_does_not_refuse_cross_validation() {
        let recorder = Arc::new(FakeRouteCooldownRecorder::default());
        let mut selection = selected_panel(3, None);
        selection.members[0].route_key = "mock/replacement".to_string();
        selection.policy = Some(json!({
            "replacements": [{
                "slot": 0,
                "replacedRouteKey": "mock/member-0",
                "replacementRouteKey": "mock/replacement",
                "reason": "package 227000 tokens exceeds mock/member-0 ceiling 210000 tokens"
            }]
        }));
        *recorder.panel_select_result.lock().unwrap() = Some(Ok(selection));
        let runtime = runtime_with_cooldown_recorder(recorder);
        let snapshot =
            seed_panel_snapshot(&runtime, "ct-audit-full-package-replacement", "AUDIT", 3);

        assert!(runtime
            .campaign
            .select_and_enter_fanout(runtime.owned_campaign_ports(), &snapshot)
            .await
            .unwrap());
        let consult = runtime
            .store
            .get_consult("ct-audit-full-package-replacement")
            .unwrap()
            .unwrap();
        assert_eq!(consult.phase, LifecyclePhase::Fanout);
        let panel = runtime
            .store
            .list_panel_rounds("ct-audit-full-package-replacement")
            .unwrap();
        assert!(panel[0].shortfall_json.is_none());
        let selection_meta: Value =
            serde_json::from_str(panel[0].selection_meta_json.as_deref().unwrap()).unwrap();
        assert_eq!(
            selection_meta["replacements"][0]["replacedRouteKey"],
            "mock/member-0"
        );
    }

    #[tokio::test]
    async fn dead_graph_dispatch_consult_terminalizes_in_one_pass_and_live_graph_survives() {
        use prefrontal_core::work_graph::types::{MintGraphInput, MintSliceInput, RigorLevel};

        let rt = runtime();
        let now = now_ms();
        // Two spec consults parked in dispatch, each with a minted graph at the campaign's
        // current revision.
        for campaign_id in ["ct_reap_dead_graph", "ct_reap_live_graph"] {
            rt.store
                .seed_spec_campaign(
                    &prefrontal_core_store::work_graph_fixtures::spec_test::SpecCampaignFixture {
                        campaign_id: campaign_id.to_string(),
                        caller_kind: "primary".to_string(),
                        caller_session: Some("parent".to_string()),
                        caller_directory: rt.core_ctx.project_root.to_string_lossy().into_owned(),
                        prompt_json: json!({"prompt": "dead graph reap"}).to_string(),
                        resolved_scope_json: "{}".to_string(),
                        roster_json: "[]".to_string(),
                        selection_mode: "roster".to_string(),
                        effective_config_json: Some(serde_json::json!({"maxPanelSize":5,"iqFloor":{"audit":70.0,"designReview":70.0,"diagnose":80.0,"evaluate":60.0,"explain":50.0},"proMemberMaxPackageTokens":12000,"gather":{"maxPackageTokens":{"audit":48000,"designReview":40000,"diagnose":32000,"evaluate":24000,"explain":12000},"maxSteps":80}}).to_string()),
                        available_models_json: "[\"test-provider/test-model\"]".to_string(),
                        exclude_route_keys_json: "[]".to_string(),
                        subscription_keys_json: "[]".to_string(),
                        caller_provider_id: "provider".to_string(),
                        panel_context: None,
                        caller_harness: None,
                        caller_identity: Some(prefrontal_core_store::ProjectIdentitySnapshot { origin_dir: rt.core_ctx.project_root.to_string_lossy().into_owned(), project_id: "fixture-project".into(), provisional: false, provisional_since: None }),
                    },
                    now,
                )
                .unwrap();
            let conn = rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap();
            conn.execute(
                "UPDATE consult SET consult_kind='spec', phase='dispatch', phase_epoch=7 WHERE consult_id=?1",
                rusqlite::params![campaign_id],
            )
            .unwrap();
            conn.execute(
                "UPDATE campaign SET phase='dispatch', phase_epoch=7 WHERE campaign_id=?1",
                rusqlite::params![campaign_id],
            )
            .unwrap();
            drop(conn);
            authorize_test_spec_mint(&rt, campaign_id, now);
            rt.store
                .mint_graph(&MintGraphInput {
                    campaign_id: campaign_id.to_string(),
                    revision: 0,
                    rigor: RigorLevel::R1,
                    epic_title: "reap graph".to_string(),
                    spec_document_ref: "draft.md".to_string(),
                    slices: vec![MintSliceInput {
                        title: "only slice".to_string(),
                        acceptance_criteria: vec!["slice is complete".to_string()],
                        dependencies: vec![],
                        file_fence: vec!["src/lib.rs".to_string()],
                        description: None,
                    }],
                })
                .unwrap();
        }
        // Kill the first graph: cancelling the epic cascades to every open slice, leaving
        // nothing dispatchable. The second graph keeps its open slice (legitimately pending).
        let dead_epic = rt
            .store
            .list_campaign_items("ct_reap_dead_graph")
            .unwrap()
            .into_iter()
            .find(|item| {
                item.item.item_type == prefrontal_core::work_graph::types::WorkItemType::Epic
            })
            .unwrap()
            .item
            .id;
        rt.store.cancel_campaign_item(&dead_epic).unwrap();

        // Red-proof both directions on ONE pass: dead graph terminalizes, live graph survives.
        assert_eq!(
            rt.campaign
                .reap_dead_spec_dispatch_rows(rt.campaign_ports(), 8)
                .await,
            1
        );
        let dead = rt.store.get_consult("ct_reap_dead_graph").unwrap().unwrap();
        assert_eq!(dead.phase, LifecyclePhase::Failed);
        assert_eq!(
            dead.terminal_reason.as_deref(),
            Some("dispatch_graph_terminal")
        );
        let live = rt.store.get_consult("ct_reap_live_graph").unwrap().unwrap();
        assert_eq!(live.phase, LifecyclePhase::Dispatch);

        // Idempotent: the terminalized consult never reappears in the candidate list.
        assert_eq!(
            rt.campaign
                .reap_dead_spec_dispatch_rows(rt.campaign_ports(), 8)
                .await,
            0
        );
    }

    #[tokio::test]
    async fn dead_graph_reap_counts_only_applied_reaps_against_its_budget() {
        use prefrontal_core::work_graph::types::{MintGraphInput, MintSliceInput, RigorLevel};

        let rt = runtime();
        let now = now_ms();
        // Eight dead graphs whose drives are already held, ordered ahead of one
        // reapable dead graph. The old `.take(limit)` pass spent its whole
        // budget on the held claims and never reached the reapable graph.
        let mut ids: Vec<String> = (0..8).map(|i| format!("ct_reap_skip_{i:02}")).collect();
        ids.push("ct_reap_target".to_string());
        for campaign_id in &ids {
            rt.store
                .seed_spec_campaign(
                    &prefrontal_core_store::work_graph_fixtures::spec_test::SpecCampaignFixture {
                        campaign_id: campaign_id.to_string(),
                        caller_kind: "primary".to_string(),
                        caller_session: Some("parent".to_string()),
                        caller_directory: rt.core_ctx.project_root.to_string_lossy().into_owned(),
                        prompt_json: json!({"prompt": "dead graph reap budget"}).to_string(),
                        resolved_scope_json: "{}".to_string(),
                        roster_json: "[]".to_string(),
                        selection_mode: "roster".to_string(),
                        effective_config_json: Some(serde_json::json!({"maxPanelSize":5,"iqFloor":{"audit":70.0,"designReview":70.0,"diagnose":80.0,"evaluate":60.0,"explain":50.0},"proMemberMaxPackageTokens":12000,"gather":{"maxPackageTokens":{"audit":48000,"designReview":40000,"diagnose":32000,"evaluate":24000,"explain":12000},"maxSteps":80}}).to_string()),
                        available_models_json: "[\"test-provider/test-model\"]".to_string(),
                        exclude_route_keys_json: "[]".to_string(),
                        subscription_keys_json: "[]".to_string(),
                        caller_provider_id: "provider".to_string(),
                        panel_context: None,
                        caller_harness: None,
                        caller_identity: Some(prefrontal_core_store::ProjectIdentitySnapshot { origin_dir: rt.core_ctx.project_root.to_string_lossy().into_owned(), project_id: "fixture-project".into(), provisional: false, provisional_since: None }),
                    },
                    now,
                )
                .unwrap();
            let conn = rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap();
            conn.execute(
                "UPDATE consult SET consult_kind='spec', phase='dispatch', phase_epoch=7 WHERE consult_id=?1",
                rusqlite::params![campaign_id.as_str()],
            )
            .unwrap();
            conn.execute(
                "UPDATE campaign SET phase='dispatch', phase_epoch=7 WHERE campaign_id=?1",
                rusqlite::params![campaign_id.as_str()],
            )
            .unwrap();
            drop(conn);
            authorize_test_spec_mint(&rt, campaign_id, now);
            rt.store
                .mint_graph(&MintGraphInput {
                    campaign_id: campaign_id.to_string(),
                    revision: 0,
                    rigor: RigorLevel::R1,
                    epic_title: "reap graph".to_string(),
                    spec_document_ref: "draft.md".to_string(),
                    slices: vec![MintSliceInput {
                        title: "only slice".to_string(),
                        acceptance_criteria: vec!["slice is complete".to_string()],
                        dependencies: vec![],
                        file_fence: vec!["src/lib.rs".to_string()],
                        description: None,
                    }],
                })
                .unwrap();
            // Kill the graph: cancelling the epic cascades to every open slice,
            // leaving nothing dispatchable.
            let epic = rt
                .store
                .list_campaign_items(campaign_id.as_str())
                .unwrap()
                .into_iter()
                .find(|item| {
                    item.item.item_type == prefrontal_core::work_graph::types::WorkItemType::Epic
                })
                .unwrap()
                .item
                .id;
            rt.store.cancel_campaign_item(&epic).unwrap();
        }
        // Hold every skip drive so the reap pass cannot claim them: they stay
        // listed but consume no budget.
        let _held: Vec<_> = ids[..8]
            .iter()
            .map(|id| rt.campaign.consult.claim_drive(id.as_str()).unwrap())
            .collect();
        assert_eq!(
            rt.campaign
                .reap_dead_spec_dispatch_rows(rt.campaign_ports(), 8)
                .await,
            1
        );
        let target = rt.store.get_consult("ct_reap_target").unwrap().unwrap();
        assert_eq!(target.phase, LifecyclePhase::Failed);
        assert_eq!(
            target.terminal_reason.as_deref(),
            Some("dispatch_graph_terminal")
        );
        for skip in &ids[..8] {
            let consult = rt.store.get_consult(skip.as_str()).unwrap().unwrap();
            assert_eq!(consult.phase, LifecyclePhase::Dispatch, "{skip}");
        }
    }

    // A declared kind is what the caller sends when the route is not the
    // classifier's to draw; the classifier keeps every other parameter. Without
    // that declaration, byte-identical prompts need not receive the same class.

    #[test]
    fn synthesis_keeps_one_canonical_leaf_for_each_panel_round() {
        let panel_rounds = vec![
            PanelRoundRecord {
                round: 0,
                panel_json: json!([{"route": "first"}]).to_string(),
                runner_up_json: "[]".into(),
                admission_snapshot_ref: "admission".into(),
                evidence_watermark: 0,
                shortfall_json: None,
                selection_meta_json: None,
            },
            PanelRoundRecord {
                round: 1,
                panel_json: json!([{"route": "first"}]).to_string(),
                runner_up_json: "[]".into(),
                admission_snapshot_ref: "admission".into(),
                evidence_watermark: 1,
                shortfall_json: None,
                selection_meta_json: None,
            },
        ];
        let attempt = |attempt_id: &str, round: i64| LlmAttemptRecord {
            attempt_id: attempt_id.into(),
            consult_id: "ct-rounds".into(),
            phase: ConsultPhase::Fanout,
            round,
            subject_key: "slot0:model".into(),
            attempt_n: 1,
            phase_epoch: round + 1,
            input_evidence_watermark: round,
            send_payload_json: "{}".into(),
            payload_digest: "digest".into(),
            registry_context_json: None,
            usage_json: None,
            session_id: format!("session-{round}"),
            send_id: format!("send-{round}"),
            state: LlmAttemptState::Replied,
            next_action_at: 100,
            probe_attempts: 0,
            cancel_requested_at: None,
            cancel_grace_at: None,
            result_ref: Some("member_verdict".into()),
            rejected_text: None,
            error_json: None,
            late_recovery_status: None,
            created_at: 1,
            sent_at: Some(2),
            settled_at: Some(3),
        };
        let attempts = vec![attempt("round-0", 0), attempt("round-1", 1)];
        let canonical = canonical_panel_attempts(&panel_rounds, &attempts, &[]).unwrap();
        assert_eq!(
            canonical
                .iter()
                .map(|(round, _, attempt)| (*round, attempt.attempt_id.as_str()))
                .collect::<Vec<_>>(),
            vec![(0, "round-0"), (1, "round-1")]
        );
    }

    #[test]
    fn explain_omitted_size_qualifies_to_a_frozen_panel_of_one() {
        let plan = json!({
            "schema": 1,
            "class": "EXPLAIN",
            "evidence_mode": "shared",
            "execution_mode": "vocabulary-restricted",
            "panel_spec": { "class": "EXPLAIN" },
            "gather": false,
        });
        let config = json!({
            "maxPanelSize": 5,
            "iqFloor": {
                "audit": 70.0,
                "designReview": 70.0,
                "diagnose": 80.0,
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
        });
        let snapshot = qualification_snapshot(plan, Some(config.to_string()));
        let qualified = qualify_executable_plan(&snapshot).unwrap();
        let envelope: Value = serde_json::from_str(&qualified).unwrap();
        assert_eq!(envelope["requestedPanelOfOne"], true);
        assert_eq!(envelope["requestedPlan"]["panel_spec"]["size"], 1);
        assert_eq!(envelope["executedPlan"]["panel_spec"]["iq_floor"], 0.0);
        assert_eq!(envelope["executedPlan"]["panel_spec"]["diversity"], "none");
    }

    #[test]
    fn qualification_ignores_legacy_roster_width_and_config_budgets() {
        for (size, floor, expected_size, expected_floor) in [
            (Some(1), Some(73.0), 1, 73.0),
            (Some(50), None, 8, 0.0),
            (Some(0), None, 1, 0.0),
            (None, None, 5, 0.0),
        ] {
            let plan = json!({
                "schema":1, "class":"AUDIT", "evidence_mode":"shared",
                "execution_mode":"vocabulary-restricted", "gather":false,
                "panel_spec":{"size":size, "iq_floor":floor}
            });
            let mut snapshot = qualification_snapshot(plan, Some(json!({
            "maxPanelSize":2,
            "iqFloor":{"audit":99,"designReview":99,"diagnose":99,"evaluate":99,"explain":99},
            "gather":{"maxSteps":80}
        }).to_string()));
            snapshot.consult.roster_json =
                json!([{"model":"old/one"},{"model":"old/two"},{"model":"old/three"}]).to_string();
            snapshot.consult.selection_mode = "roster".into();
            let envelope: Value =
                serde_json::from_str(&qualify_executable_plan(&snapshot).unwrap()).unwrap();
            assert_eq!(
                envelope["executedPlan"]["panel_spec"]["size"],
                expected_size
            );
            assert_eq!(
                envelope["executedPlan"]["panel_spec"]["iq_floor"],
                expected_floor
            );
            assert_eq!(envelope["requestedPanelOfOne"], expected_size == 1);
        }
    }

    #[test]
    fn honesty_header_is_complete() {
        let requested =
            serde_json::from_str::<ClassifiedPlan>(CONSERVATIVE_REQUESTED_PLAN_JSON).unwrap();
        let qualified = serde_json::json!({
            "requestedPlan": serde_json::from_str::<Value>(CONSERVATIVE_REQUESTED_PLAN_JSON).unwrap(),
            "executedPlan": {"schema":1,"class":"EVALUATE","evidence_mode":"shared","execution_mode":"vocabulary-restricted","panel_spec":{"size":1,"iq_floor":60,"diversity":"none","class":"EVALUATE"},"gather":true},
            "clamps": ["panel_size:3->1", "evidence_mode:independent->shared"],
            "requestedPanelOfOne": false
        }).to_string();
        let plan_view = prefrontal_core::consult::ConsultPlanView::from_standalone_sources(
            ConsultRole::Standalone,
            None,
            Some(&qualified),
            true,
        )
        .unwrap();
        let snapshot = ConsultSnapshot {
            consult: prefrontal_core::consult::ConsultRecord {
                consult_id: "ct-honesty".into(),
                kind: ConsultKind::Verdict,
                role: ConsultRole::Standalone,
                parent_consult_id: None,
                partition_id: None,
                partition_generation: None,
                caller_kind: "primary".into(),
                caller_session: Some("parent".into()),
                caller_harness: None,
                caller_directory: "/repo".into(),
                prompt_json: "{\"prompt\":\"audit\"}".into(),
                panel_context: None,
                resolved_scope_json: "{}".into(),
                roster_json: "[]".into(),
                selection_mode: "roster".into(),
                effective_config_json: Some(serde_json::json!({"maxPanelSize":5,"iqFloor":{"audit":70.0,"designReview":70.0,"diagnose":80.0,"evaluate":60.0,"explain":50.0},"proMemberMaxPackageTokens":12000,"gather":{"maxPackageTokens":{"audit":48000,"designReview":40000,"diagnose":32000,"evaluate":24000,"explain":12000},"maxSteps":80}}).to_string()),
                available_models_json: "[\"test-provider/test-model\"]".into(),
                exclude_route_keys_json: "[]".into(),
                subscription_keys_json: "[]".into(),
                caller_provider_id: "provider".into(),
                phase: ConsultPhase::Synthesize.into(),
                phase_epoch: 4,
                round: -1,
                gather_done_at: None,
                gatherer_failed: true,
                evidence_head_sha: None,
                evidence_ref: None,
                evidence_includes_json: "[]".into(),
                evidence_mixed_snapshot: None,
                fanout_started_at: Some(3),
                next_unit_seq: 1,
                created_at: 1,
                updated_at: 4,
                terminal_reason: None,
            },
            plan_view,
            panel_round: None,
            attempts: Vec::new(),
            member_verdicts: vec![prefrontal_core::consult::MemberVerdictRecord {
                round: 0,
                member_key: "slot0:openai/model".into(),
                attempt_id: "member".into(),
                verdict_json: "{\"verdict_status\":\"final\",\"claims\":[],\"narrative\":\"ok\"}"
                    .into(),
                based_on: 0,
                ingest_flags_json: "{}".into(),
            }],
            synthesis_result: None,
        };
        let result = consult_result_json(
            &snapshot,
            &snapshot.member_verdicts[0].verdict_json,
            None,
            None,
            false,
        )
        .unwrap();
        assert_eq!(result["header"]["requestedPlan"]["panel_spec"]["size"], 3);
        assert_eq!(result["header"]["executedPlan"]["panel_spec"]["size"], 1);
        assert_eq!(result["header"]["executedPlan"]["evidence_mode"], "shared");
        // Corroboration follows the panel-of-one decision, not the requested size.
        assert_eq!(result["header"]["panel_of_1"], false);
        assert_eq!(result["header"]["not_corroborated"], true);
        assert_eq!(result["header"]["classifier_default_applied"], true);
        assert_eq!(result["header"]["evidence"], "degraded(gatherer_failed)");
        assert_eq!(requested.panel_spec.size, Some(3));
        let single = consult_result_json(
            &snapshot,
            &snapshot.member_verdicts[0].verdict_json,
            None,
            None,
            true,
        )
        .unwrap();
        assert_eq!(single["header"]["panel_of_1"], true);
        assert_eq!(single["header"]["not_corroborated"], false);
    }

    /// A verdict Merge reply that is not the final-output shape records a permanent
    /// error on the attempt row before the cancel-grace ladder sees it. The bare
    /// `false` it used to return sent the attempt into cancellation with nothing
    /// recorded, and the resolver minted a same-strike replacement of the same
    /// payload. The drive through cancel-grace stays in the test so
    /// the shape the resolver reads is documented, not assumed.
    #[tokio::test]
    async fn merge_reply_that_is_not_final_output_records_a_permanent_error() {
        let rt = runtime();
        let now = now_ms();
        let consult = create_runtime_consult(&rt, "ct-r72-merge", &[]);
        rt.store
            .enter_fanout(
                ConsultPhase::Classify,
                consult.phase_epoch,
                &PanelRoundInput {
                    consult_id: consult.consult_id.clone(),
                    round: 0,
                    panel_json: json!([{"routeKey": "mock/member", "promptParams": {}}])
                        .to_string(),
                    runner_up_json: "[]".into(),
                    admission_snapshot_ref: "test".into(),
                    shortfall_json: None,
                    selection_meta_json: None,
                },
                now,
            )
            .unwrap();
        rt.store
            .enter_merge(
                ConsultPhase::Fanout,
                consult.phase_epoch + 1,
                &MergeRoundInput {
                    consult_id: consult.consult_id.clone(),
                    round: 0,
                    resolved_requests_json: serde_json::to_string(&vec![ResolvedRequest {
                        key: "request-r72".into(),
                        kind: prefrontal_core::consult::ResolvedRequestKind::Search {
                            path_filter: None,
                            offset: 0,
                            lane: "code".into(),
                            query: "evidence".into(),
                        },
                        contributions: vec![],
                    }])
                    .unwrap(),
                    budget_json: "{}".into(),
                    requests: vec![prefrontal_core::consult::RequestExecutionInput {
                        request_key: "request-r72".into(),
                        kind: prefrontal_core::consult::RequestKind::Interpretive,
                    }],
                },
                now,
            )
            .unwrap();
        let prepared = PrepareLlmAttemptInput {
            attempt_id: "attempt-r72-merge".into(),
            consult_id: consult.consult_id.clone(),
            phase: ConsultPhase::Merge,
            round: 0,
            subject_key: "request-r72".into(),
            attempt_n: 1,
            input_evidence_watermark: 0,
            payload_digest: payload_digest("{}").unwrap(),
            send_payload_json: "{}".into(),
            registry_context_json: Some(
                serde_json::to_string(&ConsultGatherRegistryContext {
                    excluded_prefixes: Vec::new(),
                    frozen_excerpts: Vec::new(),
                    git_head: Some("r72-head".into()),
                    gather_root: Some(rt.core_ctx.project_root.clone()),
                    allowed_source_tools: None,
                    max_package_tokens: None,
                })
                .unwrap(),
            ),
            session_id: "session-r72-merge".into(),
            send_id: "send-r72-merge".into(),
            next_action_at: now,
        };
        rt.store.prepare_llm_attempt(&prepared, now).unwrap();
        let sent = match rt
            .store
            .transition_llm_attempt(
                &prepared.attempt_id,
                prefrontal_core::consult::AttemptTrigger::SendAcknowledged,
                now,
            )
            .unwrap()
        {
            FenceOutcome::Applied(attempt) => attempt,
            FenceOutcome::Lost => panic!("attempt should become sent"),
        };
        *rt.campaign.consult_probe_script.lock().unwrap() = Some(completed_probe_script(
            aggregator_reply_read_snapshot("I could not produce the requested evidence JSON.", now),
        ));
        rt.campaign
            .drive_due_consult_attempt(rt.owned_campaign_ports(), &sent, now)
            .await;

        let first = rt.store.get_llm_attempt(&sent.attempt_id).unwrap().unwrap();
        let error: Value = serde_json::from_str(first.error_json.as_deref().expect(
            "a merge reply that is not the final-output shape must record its refusal before cancellation",
        ))
        .unwrap();
        assert_eq!(error["code"], "merge_output_unparseable");
        assert_eq!(error["class"], "permanent");
        assert!(error["message"]
            .as_str()
            .unwrap()
            .contains("requested evidence JSON"));
        assert_eq!(first.state, LlmAttemptState::Canceling);
    }

    /// A synthesize reply that is not JSON is recorded like a decoder refusal (a
    /// permanent-class error on the attempt row), so the cancel-grace resolver
    /// re-enters the phase ladder instead of replaying the frozen payload at the
    /// same strike. A bare `false` with nothing recorded is what let a live
    /// synthesize replay in silence.
    #[tokio::test]
    async fn synthesize_reply_that_is_not_json_records_a_permanent_error() {
        let runtime = runtime();
        let mut consult = create_runtime_consult(&runtime, "ct-synth-not-json", &[]);
        let connection = rusqlite::Connection::open(&runtime.core_ctx.sqlite_path).unwrap();
        connection
            .execute(
                "UPDATE consult SET phase='synthesize',phase_epoch=4 WHERE consult_id=?1",
                rusqlite::params![consult.consult_id],
            )
            .unwrap();
        drop(connection);
        consult.phase = ConsultPhase::Synthesize.into();
        consult.phase_epoch = 4;
        let attempt = runtime
            .campaign
            .prepare_consult_attempt(
                runtime.owned_campaign_ports(),
                &consult,
                ConsultPhase::Synthesize,
                -1,
                "",
                1,
                "mock/model",
                json!({}),
                "synthesize".into(),
                None,
                Value::Array(Vec::new()),
                None,
                None,
            )
            .unwrap();
        let now = now_ms();
        let harvested = runtime.campaign.harvest_consult_synthesis(
            runtime.campaign_ports(),
            &attempt,
            "I could not produce the synthesis in the requested shape.",
            now,
        );
        assert!(!harvested);
        let stored = runtime
            .store
            .get_consult_snapshot(&consult.consult_id)
            .unwrap()
            .unwrap()
            .attempts
            .into_iter()
            .find(|row| row.attempt_id == attempt.attempt_id)
            .unwrap();
        let error: Value = serde_json::from_str(
            stored
                .error_json
                .as_deref()
                .expect("a non-JSON synthesize reply must record an error, never fail silently"),
        )
        .unwrap();
        assert_eq!(error["code"], "synthesizer_output_unparseable");
        assert_eq!(error["class"], "permanent");
        assert!(error["message"]
            .as_str()
            .unwrap()
            .contains("requested shape"));
    }

    #[tokio::test]
    async fn classify_cas_loss_drives_the_stored_executed_plan() {
        let (runtime, _routing) = runtime_with_seated_panel(&[
            ("mock/a", Some(1_000_000)),
            ("mock/b", Some(1_000_000)),
            ("mock/c", Some(1_000_000)),
        ]);
        let consult = create_runtime_consult(&runtime, "ct-classify-cas", &[]);
        let attempt = runtime
            .campaign
            .prepare_consult_attempt(
                runtime.owned_campaign_ports(),
                &consult,
                ConsultPhase::Classify,
                -1,
                "",
                1,
                "mock/model",
                json!({}),
                "classify".into(),
                None,
                Value::Array(Vec::new()),
                None,
                None,
            )
            .unwrap();
        let mut local_plan: Value = serde_json::from_str(CONSERVATIVE_REQUESTED_PLAN_JSON).unwrap();
        local_plan["gather"] = json!(false);
        let now = now_ms();
        runtime
            .store
            .transition_llm_attempt(
                &attempt.attempt_id,
                prefrontal_core::consult::AttemptTrigger::SendAcknowledged,
                now,
            )
            .unwrap();
        runtime
            .store
            .record_classify_result(
                &attempt.attempt_id,
                Some(&local_plan.to_string()),
                None,
                false,
                now + 1,
            )
            .unwrap();
        let stale = runtime
            .store
            .get_consult_snapshot(&consult.consult_id)
            .unwrap()
            .unwrap();
        let mut stored_envelope: Value =
            serde_json::from_str(&qualify_executable_plan(&stale).unwrap()).unwrap();
        stored_envelope["requestedPlan"]["gather"] = json!(true);
        stored_envelope["executedPlan"]["gather"] = json!(true);
        runtime
            .store
            .record_executable_plan(
                &consult.consult_id,
                stale.consult.phase_epoch,
                &stored_envelope.to_string(),
                now + 2,
            )
            .unwrap();

        runtime
            .campaign
            .drive_consult_classify(runtime.owned_campaign_ports(), &stale)
            .await
            .unwrap();
        assert_eq!(
            runtime
                .store
                .get_consult(&consult.consult_id)
                .unwrap()
                .unwrap()
                .phase,
            ConsultPhase::Gather.into()
        );
    }

    #[test]
    fn consult_classify_and_gather_sends_have_no_step_or_prefrontal_model_limit() {
        let runtime = runtime();
        let consult = create_runtime_consult(&runtime, "ct-step-budget", &[]);
        let classify = runtime
            .campaign
            .prepare_consult_attempt(
                runtime.owned_campaign_ports(),
                &consult,
                ConsultPhase::Classify,
                -1,
                "",
                1,
                "mock/model",
                json!({}),
                "classify".into(),
                None,
                Value::Array(Vec::new()),
                None,
                None,
            )
            .unwrap();
        let classify_payload: Value = serde_json::from_str(&classify.send_payload_json).unwrap();
        assert!(classify_payload.get("stop_when").is_none());
        assert!(classify_payload.get("budget").is_none());
        assert!(classify_payload["generation"]
            .get("max_output_tokens")
            .is_none());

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
        let mut gather_consult = runtime
            .store
            .get_consult(&consult.consult_id)
            .unwrap()
            .unwrap();
        gather_consult.effective_config_json = Some(
            json!({
                "maxPanelSize": 5,
                "iqFloor": {
                    "audit": 70,
                    "designReview": 70,
                    "diagnose": 80,
                    "evaluate": 60,
                    "explain": 50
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
            .to_string(),
        );
        let gather = runtime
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
                        gather_root: Some(runtime.core_ctx.project_root.clone()),
                        allowed_source_tools: None,
                        max_package_tokens: None,
                    })
                    .unwrap(),
                ),
            )
            .unwrap();
        let gather_payload: Value = serde_json::from_str(&gather.send_payload_json).unwrap();
        assert!(gather_payload.get("stop_when").is_none());
        assert!(gather_payload.get("budget").is_none());
        assert!(gather_payload["generation"]
            .get("max_output_tokens")
            .is_none());
    }

    #[tokio::test]
    async fn classify_selection_uses_broca_availability_on_the_wire() {
        let recorder = Arc::new(FakeRouteCooldownRecorder::default());
        let runtime = runtime_with_cooldown_recorder(recorder.clone());
        let consult = create_runtime_consult(&runtime, "ct-classify-broca", &[]);
        assert!(runtime
            .campaign
            .prepare_classify_attempt(runtime.owned_campaign_ports(), &consult)
            .await
            .is_err());
        let calls = recorder.select_calls.lock().unwrap();
        assert_eq!(calls.len(), 1);
        let params = crate::routing_cooldown::public_select_body(calls[0].clone());
        assert!(params.get("runners").is_none());
    }

    #[tokio::test]
    async fn gather_selection_uses_broca_availability_on_the_wire() {
        let recorder = Arc::new(FakeRouteCooldownRecorder::default());
        let runtime = runtime_with_cooldown_recorder(recorder.clone());
        let consult = create_runtime_consult(&runtime, "ct-gather-broca", &[]);
        let snapshot = runtime
            .store
            .get_consult_snapshot(&consult.consult_id)
            .unwrap()
            .unwrap();
        assert!(runtime
            .campaign
            .prepare_gather_attempt(runtime.owned_campaign_ports(), &snapshot)
            .await
            .is_err());
        let calls = recorder.select_calls.lock().unwrap();
        assert_eq!(calls.len(), 1);
        let params = crate::routing_cooldown::public_select_body(calls[0].clone());
        assert_eq!(
            params["consumer"],
            prefrontal_core::module_name!(".athena.gather")
        );
        assert!(params.get("runners").is_none());
    }

    #[tokio::test]
    async fn spec_gather_selection_uses_athena_gather_consumer() {
        let recorder = Arc::new(FakeRouteCooldownRecorder::default());
        let runtime = runtime_with_cooldown_recorder(recorder.clone());
        let consult = create_runtime_consult(&runtime, "ct-spec-gather-consumer", &[]);
        let mut snapshot = runtime
            .store
            .get_consult_snapshot(&consult.consult_id)
            .unwrap()
            .unwrap();
        snapshot.consult.kind = ConsultKind::Spec;
        assert!(runtime
            .campaign
            .prepare_gather_attempt(runtime.owned_campaign_ports(), &snapshot)
            .await
            .is_err());
        let calls = recorder.select_calls.lock().unwrap();
        assert_eq!(calls.len(), 1);
        let params = crate::routing_cooldown::public_select_body(calls[0].clone());
        assert_eq!(
            params["consumer"],
            prefrontal_core::module_name!(".athena.gather")
        );
        assert_eq!(params["requirements"]["iq"], 30);
        assert!(params.get("runners").is_none());
    }

    #[tokio::test]
    async fn gather_retry_consumer_is_limited_to_consult_and_spec_gather() {
        for (kind, phase, expected) in [
            (
                ConsultKind::Verdict,
                ConsultPhase::Gather,
                prefrontal_core::module_name!(".athena.gather"),
            ),
            (
                ConsultKind::Spec,
                ConsultPhase::Gather,
                prefrontal_core::module_name!(".athena.gather"),
            ),
            (
                ConsultKind::Verdict,
                ConsultPhase::Classify,
                prefrontal_core::module_name!(".lab"),
            ),
            (
                ConsultKind::Spec,
                ConsultPhase::Classify,
                prefrontal_core::module_name!(".lab"),
            ),
            (
                ConsultKind::Verdict,
                ConsultPhase::Merge,
                prefrontal_core::module_name!(".lab"),
            ),
            (
                ConsultKind::Spec,
                ConsultPhase::Merge,
                prefrontal_core::module_name!(".lab"),
            ),
        ] {
            let recorder = Arc::new(FakeRouteCooldownRecorder::default());
            let runtime = runtime_with_cooldown_recorder(recorder.clone());
            let mut attempt = prepare_routed_gather_attempt(
                &runtime,
                "ct-gather-retry-consumer",
                Some("old"),
                now_ms(),
            );
            let mut snapshot = runtime
                .store
                .get_consult_snapshot(&attempt.consult_id)
                .unwrap()
                .unwrap();
            snapshot.consult.kind = kind;
            attempt.phase = phase;
            assert!(runtime
                .campaign
                .create_rerouted_sidekick_successor(runtime.campaign_ports(), &snapshot, &attempt)
                .await
                .is_err());
            let calls = recorder.select_calls.lock().unwrap();
            assert_eq!(calls.len(), 1);
            let params = crate::routing_cooldown::public_select_body(calls[0].clone());
            assert_eq!(params["consumer"], expected, "{kind:?} {phase:?}");
        }
    }

    #[tokio::test]
    async fn declared_select_consult_spec_campaign_successors_preserve_runner() {
        use crate::routing_cooldown::declared_select_tests as fixture;
        for kind in [ConsultKind::Verdict, ConsultKind::Spec] {
            let mut requests = Vec::new();
            for name in fixture::BROCA_CASES {
                let runtime = runtime_with_cooldown_recorder(fixture::recorder(name));
                let predecessor = prepare_routed_gather_attempt_with_payload(
                    &runtime,
                    "ct-declared-retry",
                    Some("old-decision"),
                    now_ms(),
                    json!({"prompt":"gather", "model":{"provider":"mock", "model":"model"}}),
                );
                runtime
                    .store
                    .transition_llm_attempt(
                        &predecessor.attempt_id,
                        prefrontal_core::consult::AttemptTrigger::SendRejected,
                        now_ms(),
                    )
                    .unwrap();
                let predecessor = runtime
                    .store
                    .get_llm_attempt(&predecessor.attempt_id)
                    .unwrap()
                    .unwrap();
                let mut snapshot = runtime
                    .store
                    .get_consult_snapshot(&predecessor.consult_id)
                    .unwrap()
                    .unwrap();
                snapshot.consult.kind = kind;
                let next = runtime
                    .campaign
                    .create_rerouted_sidekick_successor(
                        runtime.campaign_ports(),
                        &snapshot,
                        &predecessor,
                    )
                    .await
                    .unwrap()
                    .unwrap();
                assert_eq!(next.attempt_n, 2);
                assert_eq!(
                    frozen_attempt_route_key(&next).as_deref(),
                    Some(fixture::ROUTE)
                );
                let context: Value =
                    serde_json::from_str(next.registry_context_json.as_deref().unwrap()).unwrap();
                assert_eq!(context["decisionId"], fixture::DECISION);
                assert_eq!(context["decisionSurface"], "v1");
                let send: Value = serde_json::from_str(
                    &runtime
                        .store
                        .get_llm_attempt_payload(&next.attempt_id)
                        .unwrap()
                        .unwrap(),
                )
                .unwrap();
                assert_eq!(send["model"], json!(fixture::runner_for_case(name)));
                assert!(send.get("harness").is_none());
                assert!(send.get("auth").is_none());
                requests.push(send);
            }
            assert_eq!(requests[0], requests[1]);
            fixture::assert_only_harness_differs(&requests[0], &requests[2]);
        }
    }

    #[tokio::test]
    async fn merge_gather_selection_uses_broca_availability_on_the_wire() {
        let recorder = Arc::new(FakeRouteCooldownRecorder::default());
        let runtime = runtime_with_cooldown_recorder(recorder.clone());
        let consult = create_runtime_consult(&runtime, "ct-merge-broca", &[]);
        let snapshot = runtime
            .store
            .get_consult_snapshot(&consult.consult_id)
            .unwrap()
            .unwrap();
        let request = ResolvedRequest {
            key: "merge-broca".into(),
            contributions: Vec::new(),
            kind: ResolvedRequestKind::Search {
                path_filter: None,
                offset: 0,
                lane: "lexical".into(),
                query: "symbol".into(),
            },
        };
        assert!(runtime
            .campaign
            .prepare_merge_gather_attempt(runtime.owned_campaign_ports(), &snapshot, &request)
            .await
            .is_err());
        let calls = recorder.select_calls.lock().unwrap();
        assert_eq!(calls.len(), 1);
        let params = crate::routing_cooldown::public_select_body(calls[0].clone());
        assert_eq!(
            params["consumer"],
            prefrontal_core::module_name!(".athena.gather")
        );
        assert!(params.get("runners").is_none());
    }

    #[tokio::test]
    async fn rerouted_sidekick_selection_uses_broca_availability_on_the_wire() {
        let recorder = Arc::new(FakeRouteCooldownRecorder::default());
        let runtime = runtime_with_cooldown_recorder(recorder.clone());
        let attempt =
            prepare_routed_gather_attempt(&runtime, "ct-reroute-broca", Some("old"), now_ms());
        let snapshot = runtime
            .store
            .get_consult_snapshot(&attempt.consult_id)
            .unwrap()
            .unwrap();
        assert!(runtime
            .campaign
            .create_rerouted_sidekick_successor(runtime.campaign_ports(), &snapshot, &attempt)
            .await
            .is_err());
        let calls = recorder.select_calls.lock().unwrap();
        assert_eq!(calls.len(), 1);
        let params = crate::routing_cooldown::public_select_body(calls[0].clone());
        assert_eq!(
            params["consumer"],
            prefrontal_core::module_name!(".athena.gather")
        );
        assert!(params.get("runners").is_none());
    }

    #[test]
    fn spec_regather_selection_uses_broca_availability_on_the_wire() {
        let runtime = runtime();
        let consult = create_runtime_consult(&runtime, "ct-regather-broca", &[]);
        let snapshot = runtime
            .store
            .get_consult_snapshot(&consult.consult_id)
            .unwrap()
            .unwrap();
        let input = runtime
            .campaign
            .spec_evidence_regather_route_input(&snapshot)
            .unwrap();
        let params = crate::routing_cooldown::public_select_body(input);
        assert_eq!(
            params["consumer"],
            prefrontal_core::module_name!(".athena.gather")
        );
        assert!(params.get("runners").is_none());
        assert!(params.get("workload").is_none());
    }

    /// The consult classify attempt's selection is unpinned and Broca-only, so
    /// it goes out as a routing/v1 `route.select`.
    #[tokio::test]
    async fn classify_selection_goes_out_as_v1() {
        let recorder = Arc::new(FakeRouteCooldownRecorder::default());
        let runtime = runtime_with_cooldown_recorder(recorder.clone());
        let consult = create_runtime_consult(&runtime, "ct-classify-v1", &[]);
        assert!(runtime
            .campaign
            .prepare_classify_attempt(runtime.owned_campaign_ports(), &consult)
            .await
            .is_err());
        let calls = recorder.select_calls.lock().unwrap();
        assert_eq!(calls.len(), 1);
        assert_eq!(
            calls[0].task_ref.as_deref(),
            Some("ct-classify-v1-classify-a1")
        );
        crate::routing_cooldown::assert_goes_out_as_v1(
            &calls[0],
            prefrontal_core::module_name!(".athena.classifier"),
        );
    }

    /// Both gather legs preserve their prompt-cache preference on the public request.
    #[tokio::test]
    async fn gather_selections_preserve_their_prompt_cache_preference() {
        let recorder = Arc::new(FakeRouteCooldownRecorder::default());
        let runtime = runtime_with_cooldown_recorder(recorder.clone());
        let consult = create_runtime_consult(&runtime, "ct-gather-v1", &[]);
        let snapshot = runtime
            .store
            .get_consult_snapshot(&consult.consult_id)
            .unwrap()
            .unwrap();
        assert!(runtime
            .campaign
            .prepare_gather_attempt(runtime.owned_campaign_ports(), &snapshot)
            .await
            .is_err());
        let request = ResolvedRequest {
            key: "merge-v1".into(),
            contributions: Vec::new(),
            kind: ResolvedRequestKind::Search {
                path_filter: None,
                offset: 0,
                lane: "lexical".into(),
                query: "symbol".into(),
            },
        };
        assert!(runtime
            .campaign
            .prepare_merge_gather_attempt(runtime.owned_campaign_ports(), &snapshot, &request)
            .await
            .is_err());
        let calls = recorder.select_calls.lock().unwrap();
        assert_eq!(calls.len(), 2);
        for input in calls.iter() {
            crate::routing_cooldown::assert_routes_with_prompt_cache(input);
        }
    }

    #[tokio::test]
    async fn rerouted_sidekick_selection_goes_out_as_v1() {
        let recorder = Arc::new(FakeRouteCooldownRecorder::default());
        let runtime = runtime_with_cooldown_recorder(recorder.clone());
        let attempt =
            prepare_routed_gather_attempt(&runtime, "ct-reroute-v1", Some("old"), now_ms());
        let snapshot = runtime
            .store
            .get_consult_snapshot(&attempt.consult_id)
            .unwrap()
            .unwrap();
        assert!(runtime
            .campaign
            .create_rerouted_sidekick_successor(runtime.campaign_ports(), &snapshot, &attempt)
            .await
            .is_err());
        let calls = recorder.select_calls.lock().unwrap();
        assert_eq!(calls.len(), 1);
        crate::routing_cooldown::assert_goes_out_as_v1(
            &calls[0],
            prefrontal_core::module_name!(".athena.gather"),
        );
    }

    /// Spec regather preserves its prompt-cache preference on the public request.
    #[test]
    fn spec_regather_selection_preserves_its_prompt_cache_preference() {
        let runtime = runtime();
        let consult = create_runtime_consult(&runtime, "ct-regather-v1", &[]);
        let snapshot = runtime
            .store
            .get_consult_snapshot(&consult.consult_id)
            .unwrap()
            .unwrap();
        let input = runtime
            .campaign
            .spec_evidence_regather_route_input(&snapshot)
            .unwrap();
        crate::routing_cooldown::assert_routes_with_prompt_cache(&input);
    }

    /// A v1 selection's decision is stored on the attempt with the surface that
    /// made it, so its outcome can go back to routing/v1 later.
    #[tokio::test]
    async fn a_v1_classify_decision_is_stored_with_its_surface() {
        let recorder = Arc::new(FakeRouteCooldownRecorder::default());
        *recorder.select_result.lock().unwrap() =
            Some(Ok(crate::routing_cooldown::RouteSelectResult {
                selected: crate::routing_cooldown::SelectedRoute {
                    model: Value::Null,
                    route_key: "mock/model".into(),
                    capacity_key: "mock/model".into(),
                    prompt_params: json!({}),
                },
                decision_id: "dec_v1_classify".into(),
                decision_surface: crate::routing_cooldown::DecisionSurface::V1,
            }));
        let runtime = runtime_with_cooldown_recorder(recorder.clone());
        let consult = create_runtime_consult(&runtime, "ct-classify-v1-surface", &[]);
        let attempt = runtime
            .campaign
            .prepare_classify_attempt(runtime.owned_campaign_ports(), &consult)
            .await
            .unwrap();
        let context: Value =
            serde_json::from_str(attempt.registry_context_json.as_deref().unwrap()).unwrap();
        assert_eq!(context["decisionId"], "dec_v1_classify");
        assert_eq!(context["decisionSurface"], "v1");
    }

    #[tokio::test]
    async fn declared_select_consult_classify_preserves_the_frozen_send() {
        use crate::routing_cooldown::declared_select_tests as fixture;
        let mut requests = Vec::new();
        for name in fixture::BROCA_CASES {
            let runtime = runtime_with_cooldown_recorder(fixture::recorder(name));
            let consult = create_runtime_consult(&runtime, "ct-declared-select", &[]);
            let attempt = runtime
                .campaign
                .prepare_classify_attempt(runtime.owned_campaign_ports(), &consult)
                .await
                .unwrap();
            let context: Value =
                serde_json::from_str(attempt.registry_context_json.as_deref().unwrap()).unwrap();
            assert_eq!(context["routeKey"], fixture::ROUTE);
            assert_eq!(context["decisionId"], fixture::DECISION);
            assert_eq!(context["decisionSurface"], "v1");
            let send: Value = serde_json::from_str(
                &runtime
                    .store
                    .get_llm_attempt_payload(&attempt.attempt_id)
                    .unwrap()
                    .unwrap(),
            )
            .unwrap();
            fixture::assert_send_with_variant(name, &send, Some("low"));
            requests.push(send);
        }
        assert_eq!(requests[0], requests[1]);
        fixture::assert_only_harness_differs(&requests[0], &requests[2]);
    }

    #[tokio::test]
    async fn declared_select_consult_pinned_launch_preserves_decoded_runner() {
        use crate::routing_cooldown::declared_select_tests as fixture;
        let runtime = runtime_with_cooldown_recorder(fixture::recorder("pinned"));
        let consult = create_runtime_consult(&runtime, "ct-declared-pin", &[]);
        let pinned = runtime
            .campaign
            .admit_consult_route_pin(&consult, fixture::ROUTE, None, CompletionKind::FinalText)
            .await
            .unwrap();
        assert_eq!(pinned.route_key, fixture::ROUTE);
        assert_eq!(pinned.capacity_key, fixture::ROUTE);
        assert_eq!(pinned.decision_id, fixture::DECISION);
        let model: Value = serde_json::from_str(&pinned.model_json).unwrap();
        let send = crate::llm_runner_consumer::inherited_send_request(
            "pinned-seat",
            "pin-send",
            json!({"prompt":"synthesize", "model":model, "route_decision_id":pinned.decision_id}),
        )
        .unwrap();
        fixture::assert_send("pinned", &send);
    }

    #[tokio::test]
    async fn consult_route_selections_reuse_the_frozen_exclude_policy() {
        let recorder = Arc::new(FakeRouteCooldownRecorder::default());
        *recorder.select_result.lock().unwrap() =
            Some(Ok(crate::routing_cooldown::RouteSelectResult {
                decision_surface: crate::routing_cooldown::DecisionSurface::Legacy,
                selected: crate::routing_cooldown::SelectedRoute {
                    model: Value::Null,
                    route_key: "mock/model".into(),
                    capacity_key: "mock".into(),
                    prompt_params: json!({}),
                },
                decision_id: "route-decision".into(),
            }));
        *recorder.panel_select_result.lock().unwrap() =
            Some(Ok(crate::routing_cooldown::RouteSelectPanelResult {
                members: vec![PanelMember {
                    seat_variant: None,
                    context_window: None,
                    route_key: "mock/member".into(),
                    prompt_params: json!({}),
                    family: None,
                    temperature: None,
                    max_output_tokens: None,
                }],
                runner_up: Vec::new(),
                shortfall: None,
                policy: None,
                decision_id: "panel-decision".into(),
            }));
        let runtime = runtime_with_cooldown_recorder(recorder.clone());
        let consult = create_runtime_consult(
            &runtime,
            "ct-excluded-routes",
            &["anthropic", "-anthropic/allowed"],
        );
        runtime
            .campaign
            .prepare_classify_attempt(runtime.owned_campaign_ports(), &consult)
            .await
            .unwrap();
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
        let snapshot = ConsultSnapshot {
            consult: gather_consult.clone(),
            plan_view: None,
            panel_round: None,
            attempts: Vec::new(),
            member_verdicts: Vec::new(),
            synthesis_result: None,
        };
        assert!(runtime
            .campaign
            .prepare_gather_attempt(runtime.owned_campaign_ports(), &snapshot)
            .await
            .is_err());
        let route_calls = recorder.select_calls.lock().unwrap();
        assert_eq!(route_calls.len(), 2);
        assert!(route_calls
            .iter()
            .all(|call| { call.exclude_route_keys == ["anthropic", "-anthropic/allowed"] }));
        for (call, (consumer, workload)) in route_calls.iter().zip([
            (
                prefrontal_core::module_name!(".athena.classifier"),
                "athena",
            ),
            (
                prefrontal_core::module_name!(".athena.gather"),
                "sidekick.gather",
            ),
        ]) {
            let params = crate::routing_cooldown::public_select_body(call.clone());
            assert_eq!(params["consumer"], consumer);
            assert!(params.get("runners").is_none());
            assert_eq!(call.workload.as_deref(), Some(workload));
            assert!(params.get("workload").is_none());
        }
        drop(route_calls);

        let panel_plan_view = prefrontal_core::consult::ConsultPlanView::from_standalone_sources(
            ConsultRole::Standalone,
            Some(CONSERVATIVE_REQUESTED_PLAN_JSON),
            Some(CONSERVATIVE_REQUESTED_PLAN_JSON),
            false,
        )
        .unwrap();
        let panel_snapshot = ConsultSnapshot {
            consult: gather_consult,
            plan_view: panel_plan_view,
            panel_round: None,
            attempts: Vec::new(),
            member_verdicts: Vec::new(),
            synthesis_result: None,
        };
        // The mock seats only one member of a wider plan. Admission now refuses
        // that shortfall, but routing must still receive the frozen exclusions.
        assert!(!runtime
            .campaign
            .select_and_enter_fanout(runtime.owned_campaign_ports(), &panel_snapshot)
            .await
            .unwrap());
        assert_eq!(
            recorder.panel_select_calls.lock().unwrap()[0].exclude_route_keys,
            ["anthropic", "-anthropic/allowed"]
        );
        assert_eq!(
            recorder.panel_select_calls.lock().unwrap()[0].substrate,
            WorkerSubstrate::Broca
        );
    }

    #[tokio::test]
    async fn deterministic_send_rejection_fails_without_reschedule_and_reroutes() {
        let recorder = Arc::new(FakeRouteCooldownRecorder::default());
        *recorder.select_result.lock().unwrap() =
            Some(Ok(crate::routing_cooldown::RouteSelectResult {
                decision_surface: crate::routing_cooldown::DecisionSurface::Legacy,
                selected: crate::routing_cooldown::SelectedRoute {
                    model: Value::Null,
                    route_key: "mock/second".into(),
                    capacity_key: "mock".into(),
                    prompt_params: json!({}),
                },
                decision_id: "second-route".into(),
            }));
        let runtime = runtime_with_cooldown_recorder(recorder.clone());
        let consult = create_runtime_consult(&runtime, "ct-fast-reject", &[]);
        let first = runtime
            .campaign
            .prepare_consult_attempt(
                runtime.owned_campaign_ports(),
                &consult,
                ConsultPhase::Classify,
                -1,
                "",
                1,
                "mock/first",
                json!({}),
                "classify".into(),
                None,
                Value::Array(Vec::new()),
                None,
                None,
            )
            .unwrap();
        let message =
            "open failed: run resolution failed: catalog has no served model 'mock/first'";
        runtime
            .store
            .fail_llm_attempt_send(
                &first.attempt_id,
                &json!({"code":"deterministic_send_rejection","detail":message}).to_string(),
                10,
            )
            .unwrap();
        let failed = runtime
            .store
            .get_llm_attempt(&first.attempt_id)
            .unwrap()
            .unwrap();
        assert_eq!(failed.state, LlmAttemptState::Failed);
        assert_eq!(failed.probe_attempts, 0);
        assert!(failed.cancel_requested_at.is_none());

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
        let attempts = runtime
            .store
            .get_consult_snapshot(&consult.consult_id)
            .unwrap()
            .unwrap()
            .attempts;
        assert_eq!(attempts.len(), 2);
        assert_eq!(attempts[1].attempt_n, 2);
        assert_eq!(
            frozen_attempt_route_key(&attempts[1]).as_deref(),
            Some("mock/second")
        );
        assert!(recorder.select_calls.lock().unwrap()[0]
            .exclude_route_keys
            .contains(&"mock/first".to_string()));
    }

    #[tokio::test]
    async fn consult_send_error_without_a_code_remains_retryable_despite_credential_wording() {
        let runtime = runtime();
        let consult = create_runtime_consult(&runtime, "ct-transient-send", &[]);
        let attempt = runtime
            .campaign
            .prepare_consult_attempt(
                runtime.owned_campaign_ports(),
                &consult,
                ConsultPhase::Classify,
                -1,
                "",
                1,
                "mock/model",
                json!({}),
                "classify".into(),
                None,
                Value::Array(Vec::new()),
                None,
                None,
            )
            .unwrap();
        let now = attempt.next_action_at;
        runtime
            .campaign
            .settle_failed_consult_send(
                runtime.owned_campaign_ports(),
                &attempt,
                &attempt,
                crate::llm_runner_consumer::LlmRunnerConsumerError::Message(
                    "run resolution failed: no apikey credential for provider 'opencode'".into(),
                ),
                now,
            )
            .await;
        let stored = runtime
            .store
            .get_llm_attempt(&attempt.attempt_id)
            .unwrap()
            .unwrap();
        assert_eq!(stored.state, LlmAttemptState::Prepared);
        assert_eq!(stored.probe_attempts, 1);
        assert!(stored.next_action_at > now);
    }

    /// Frozen payload cache markers can be invalid for the replacement provider.
    /// A refusal Broca classes permanent must fail the attempt at once, with the
    /// refusal recorded, so the phase ladder replaces it instead of rescheduling
    /// the same bytes until the deadline; a transient refusal still backs off.
    #[tokio::test]
    async fn a_permanent_send_refusal_fails_at_once_and_a_transient_one_backs_off() {
        use crate::llm_runner_consumer::LlmRunnerConsumerError;
        // A permanent admission refusal is `open_failed` with `detail.class:
        // permanent` (broca-module-serve serve.rs `send_serve_error`), carrying the
        // `RunError::Config` text from cache_routing.rs `unsupported_cache_message`.
        let live_refusal = || {
            LlmRunnerConsumerError::Module {
            method: "session.send".into(),
            code: "open_failed".into(),
            message: "open failed: run resolution failed: provider 'ollama-cloud' with wire family OpenAiChat does not support broca cache preferences".into(),
            detail: Some(json!({"class": "permanent"})),
        }
        };
        let transient = crate::llm_runner_consumer::mapped_module_error(
            "session.send",
            serde_json::from_str(include_str!("../../../../../test-vectors/broca-refusal-class-v1/core-plan-send/credentials_unavailable.after.json")).unwrap(),
        );
        for (label, error, permanent) in [
            ("live cache refusal", live_refusal(), true),
            ("credentials unavailable", transient, false),
        ] {
            let runtime = runtime();
            let consult =
                create_runtime_consult(&runtime, &format!("ct-send-refusal-{permanent}"), &[]);
            let attempt = runtime
                .campaign
                .prepare_consult_attempt(
                    runtime.owned_campaign_ports(),
                    &consult,
                    ConsultPhase::Classify,
                    -1,
                    "",
                    1,
                    "ollama-cloud/glm-5.3-flash",
                    json!({}),
                    "classify".into(),
                    None,
                    Value::Array(Vec::new()),
                    None,
                    None,
                )
                .unwrap();
            let now = attempt.next_action_at;
            runtime
                .campaign
                .settle_failed_consult_send(
                    runtime.owned_campaign_ports(),
                    &attempt,
                    &attempt,
                    error,
                    now,
                )
                .await;

            let stored = runtime
                .store
                .get_llm_attempt(&attempt.attempt_id)
                .unwrap()
                .unwrap();
            if permanent {
                assert_eq!(stored.state, LlmAttemptState::Failed, "{label}");
                assert_eq!(stored.probe_attempts, 0, "{label}: never rescheduled");
                let error: Value =
                    serde_json::from_str(stored.error_json.as_deref().unwrap()).unwrap();
                assert_eq!(error["code"], "deterministic_send_rejection", "{label}");
                assert_eq!(error["broca_code"], "open_failed", "{label}");
                assert!(
                    error["detail"]
                        .as_str()
                        .unwrap()
                        .contains("does not support broca cache preferences"),
                    "{label}: the refusal is recorded: {error}"
                );
            } else {
                assert_eq!(stored.state, LlmAttemptState::Prepared, "{label}");
                assert_eq!(
                    stored.probe_attempts, 1,
                    "{label}: rescheduled with backoff"
                );
                assert!(stored.next_action_at > now, "{label}");
            }
        }
    }

    #[tokio::test]
    async fn consult_permanent_open_refusal_reports_launch_failed_without_usage_wait() {
        let rt = runtime();
        let now = now_ms();
        let attempt = prepare_routed_gather_attempt(&rt, "ct-open-report", Some("D"), now);
        rt.store
            .routing_report_register_decision("D", None, now)
            .unwrap();
        rt.campaign
            .settle_failed_consult_send(
                rt.owned_campaign_ports(),
                &attempt,
                &attempt,
                crate::llm_runner_consumer::LlmRunnerConsumerError::Module {
                    method: "session.send".into(),
                    code: "open_failed".into(),
                    message: "Sample invalid runner configuration".into(),
                    detail: Some(json!({"class":"permanent"})),
                },
                now,
            )
            .await;
        assert_eq!(
            rt.campaign
                .report_consult_route_outcomes(rt.campaign_ports(), now)
                .await,
            1
        );
        assert_eq!(
            rt.campaign
                .report_consult_route_outcomes(rt.campaign_ports(), now)
                .await,
            0
        );
        let conn = rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap();
        let (end, wait, usage_expected): (String, Option<i64>, bool) = conn.query_row("SELECT end_json,freeze_at_ms-ended_at_ms,usage_expected FROM routing_report_run WHERE decision_id='D'", [], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?))).unwrap();
        assert_eq!(
            serde_json::from_str::<Value>(&end).unwrap()["report"],
            json!({"decision_id":"D", "outcome":"launch_failed", "runner_code":"open_failed"})
        );
        if let Some(wait) = wait {
            assert_eq!(wait, 0);
        } else {
            assert_eq!(
                conn.query_row(
                    "SELECT count(*) FROM routing_report_delivery WHERE decision_id='D'",
                    [],
                    |r| r.get::<_, i64>(0)
                )
                .unwrap(),
                1
            );
        }
        assert!(!usage_expected);
        assert_eq!(
            conn.query_row(
                "SELECT count(*) FROM routing_report_run WHERE decision_id='D'",
                [],
                |r| r.get::<_, i64>(0)
            )
            .unwrap(),
            1
        );
    }

    /// The route report saved for decision `D`, if any.
    fn consult_route_report(rt: &ManagerRuntime) -> Option<Value> {
        use rusqlite::OptionalExtension;
        let conn = rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap();
        conn.query_row(
            "SELECT end_json FROM routing_report_run WHERE decision_id='D'",
            [],
            |r| r.get::<_, Option<String>>(0),
        )
        .optional()
        .unwrap()
        .flatten()
        .map(|end| serde_json::from_str::<Value>(&end).unwrap()["report"].clone())
    }

    /// Broca's exact resolution refusals on a consult seat, each also with its
    /// `detail.class` absent, flipped and unknown: a final code fails the attempt by that
    /// code and reports the route's launch failure with the runner's code; a retryable one
    /// keeps the same prepared send on the backoff and reports no launch failure for the route.
    #[tokio::test]
    async fn consult_seat_send_refusal_samples_decide_by_code_alone() {
        use crate::broca_refusal_class_samples::{cases, module_error, FINAL, RETRYABLE};
        let extra_final =
            json!({"code":"future_refusal","message":"later","detail":{"class":"transient"}});
        let extra_retry =
            json!({"code":"session_released","message":"released","detail":{"class":"permanent"}});
        let finals = cases(FINAL)
            .into_iter()
            .chain([("unknown code".to_string(), extra_final)]);
        for (index, (label, body)) in finals.enumerate() {
            let rt = runtime();
            let now = now_ms();
            let attempt = prepare_routed_gather_attempt(
                &rt,
                &format!("ct-sample-final-{index}"),
                Some("D"),
                now,
            );
            rt.store
                .routing_report_register_decision("D", None, now)
                .unwrap();
            rt.campaign
                .settle_failed_consult_send(
                    rt.owned_campaign_ports(),
                    &attempt,
                    &attempt,
                    module_error(&body),
                    now,
                )
                .await;
            let stored = rt
                .store
                .get_llm_attempt(&attempt.attempt_id)
                .unwrap()
                .unwrap();
            assert_eq!(stored.state, LlmAttemptState::Failed, "{label}");
            assert_eq!(stored.probe_attempts, 0, "{label}: never rescheduled");
            let error: Value = serde_json::from_str(stored.error_json.as_deref().unwrap()).unwrap();
            assert_eq!(error["broca_code"], body["code"], "{label}");
            let launch = matches!(
                body["code"].as_str(),
                Some("open_failed" | "variant_unsupported")
            );
            rt.campaign
                .report_consult_route_outcomes(rt.campaign_ports(), now)
                .await;
            let report = consult_route_report(&rt);
            if launch {
                assert_eq!(
                    report,
                    Some(
                        json!({"decision_id":"D", "outcome":"launch_failed", "runner_code":body["code"]})
                    ),
                    "{label}"
                );
            } else {
                assert_ne!(
                    report.map(|report| report["outcome"].clone()),
                    Some(json!("launch_failed")),
                    "{label}"
                );
            }
        }
        let retries = cases(RETRYABLE)
            .into_iter()
            .chain([("session_released".to_string(), extra_retry)]);
        for (index, (label, body)) in retries.enumerate() {
            let rt = runtime();
            let now = now_ms();
            let attempt = prepare_routed_gather_attempt(
                &rt,
                &format!("ct-sample-retry-{index}"),
                Some("D"),
                now,
            );
            rt.store
                .routing_report_register_decision("D", None, now)
                .unwrap();
            rt.campaign
                .settle_failed_consult_send(
                    rt.owned_campaign_ports(),
                    &attempt,
                    &attempt,
                    module_error(&body),
                    now,
                )
                .await;
            let stored = rt
                .store
                .get_llm_attempt(&attempt.attempt_id)
                .unwrap()
                .unwrap();
            assert_eq!(stored.state, LlmAttemptState::Prepared, "{label}");
            assert_eq!(
                stored.probe_attempts, 1,
                "{label}: rescheduled with backoff"
            );
            assert_eq!(stored.send_id, attempt.send_id, "{label}: the same send");
            assert_eq!(
                rt.store
                    .get_llm_attempt_payload(&attempt.attempt_id)
                    .unwrap()
                    .unwrap(),
                attempt.send_payload_json,
                "{label}"
            );
            rt.campaign
                .report_consult_route_outcomes(rt.campaign_ports(), now)
                .await;
            assert_eq!(
                consult_route_report(&rt),
                None,
                "{label}: no launch failure"
            );
        }
    }

    #[tokio::test]
    async fn thalamus_session_retention_consult_send_retries_once_at_deletion() {
        use crate::broca_refusal_class_samples::module_error;
        let rt = runtime();
        let start = now_ms();
        let delete_after = start + 60_000;
        let attempt =
            prepare_routed_gather_attempt(&rt, "ct-session-release-deadline", None, start);
        let mut body: Value = serde_json::from_slice(include_bytes!(
            "../../../../../test-vectors/thalamus-session-retention-v1/session-released.json"
        ))
        .unwrap();
        body["detail"]["delete_after_ms"] = json!(delete_after);
        rt.campaign
            .settle_failed_consult_send(
                rt.owned_campaign_ports(),
                &attempt,
                &attempt,
                module_error(&body),
                start,
            )
            .await;
        let stored = rt
            .store
            .get_llm_attempt(&attempt.attempt_id)
            .unwrap()
            .unwrap();
        assert_eq!(stored.state, LlmAttemptState::Prepared);
        assert_eq!(stored.next_action_at, delete_after);
        assert_eq!(stored.send_id, attempt.send_id);
        assert_eq!(stored.probe_attempts, 1);
        rt.campaign
            .consult_runtime_drive_due_consult_attempt(
                rt.owned_campaign_ports(),
                &stored,
                delete_after - 1,
            )
            .await;
        let before_due = rt
            .store
            .get_llm_attempt(&attempt.attempt_id)
            .unwrap()
            .unwrap();
        assert_eq!(before_due.probe_attempts, 1);
        assert_eq!(before_due.next_action_at, delete_after);

        rt.campaign
            .settle_failed_consult_send(
                rt.owned_campaign_ports(),
                &stored,
                &stored,
                module_error(&body),
                delete_after,
            )
            .await;
        let failed = rt
            .store
            .get_llm_attempt(&attempt.attempt_id)
            .unwrap()
            .unwrap();
        assert_eq!(failed.state, LlmAttemptState::Failed);
        assert_eq!(failed.probe_attempts, 1);
        let error: Value = serde_json::from_str(failed.error_json.as_deref().unwrap()).unwrap();
        assert_eq!(error["broca_code"], "session_released");
    }

    #[tokio::test]
    async fn open_transient_1113_consult_seat_send() {
        use crate::broca_open_transient_samples::{value, SEND};
        for pair in SEND {
            for (bytes, retryable) in pair.bodies() {
                let rt = runtime();
                let now = now_ms();
                let attempt =
                    prepare_routed_gather_attempt(&rt, "ct-open-transient", Some("D"), now);
                rt.store
                    .routing_report_register_decision("D", None, now)
                    .unwrap();
                rt.campaign
                    .settle_failed_consult_send(
                        rt.owned_campaign_ports(),
                        &attempt,
                        &attempt,
                        crate::broca_refusal_class_samples::module_error(&value(bytes)),
                        now,
                    )
                    .await;
                let stored = rt
                    .store
                    .get_llm_attempt(&attempt.attempt_id)
                    .unwrap()
                    .unwrap();
                rt.campaign
                    .report_consult_route_outcomes(rt.campaign_ports(), now)
                    .await;
                if retryable {
                    assert_eq!(stored.state, LlmAttemptState::Prepared, "{}", pair.name);
                    assert_eq!(stored.probe_attempts, 1);
                    assert!(stored.next_action_at > now);
                    assert_eq!(stored.send_id, attempt.send_id);
                    assert_eq!(
                        rt.store
                            .get_llm_attempt_payload(&attempt.attempt_id)
                            .unwrap()
                            .unwrap(),
                        attempt.send_payload_json
                    );
                    assert_eq!(consult_route_report(&rt), None);
                } else {
                    assert_eq!(stored.state, LlmAttemptState::Failed, "{}", pair.name);
                    assert_eq!(stored.probe_attempts, 0);
                    let error: Value =
                        serde_json::from_str(stored.error_json.as_deref().unwrap()).unwrap();
                    assert_eq!(error["broca_code"], "open_failed");
                    assert_eq!(
                        consult_route_report(&rt),
                        Some(
                            json!({"decision_id":"D", "outcome":"launch_failed", "runner_code":"open_failed"})
                        )
                    );
                }
            }
        }
    }

    #[tokio::test]
    async fn broca_samples_consult_and_spec_seat_sends() {
        use crate::routing_wait::RoutingWait;
        for kind in [ConsultKind::Verdict, ConsultKind::Spec] {
            for sample in crate::broca_refusal_samples::CONVERTING
                .iter()
                .chain(std::iter::once(&crate::broca_refusal_samples::CONCURRENCY))
            {
                let rt = runtime();
                let now = 1_794_700_000_000;
                let consult = create_runtime_consult(&rt, "ct-broca-sample", &[]);
                rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap().execute(
                    "UPDATE consult SET consult_kind=?2,phase='fanout',round=0,fire_state='committed' WHERE consult_id=?1",
                    rusqlite::params![consult.consult_id, if kind == ConsultKind::Spec { "spec" } else { "verdict" }]).unwrap();
                let consult = rt.store.get_consult(&consult.consult_id).unwrap().unwrap();
                let attempt = rt
                    .campaign
                    .prepare_consult_attempt(
                        rt.owned_campaign_ports(),
                        &consult,
                        ConsultPhase::Fanout,
                        0,
                        "seat-0",
                        1,
                        "mock/member",
                        json!({}),
                        "review".into(),
                        None,
                        json!([]),
                        None,
                        None,
                    )
                    .unwrap();
                rt.campaign
                    .settle_failed_consult_send(
                        rt.owned_campaign_ports(),
                        &attempt,
                        &attempt,
                        crate::llm_runner_consumer::mapped_module_error_for_tests(
                            "session.send",
                            serde_json::from_slice(sample.bytes).unwrap(),
                        ),
                        now,
                    )
                    .await;
                let stored = rt
                    .store
                    .get_llm_attempt(&attempt.attempt_id)
                    .unwrap()
                    .unwrap();
                assert_eq!(
                    stored.state,
                    if sample.retryable {
                        LlmAttemptState::Prepared
                    } else {
                        LlmAttemptState::Failed
                    },
                    "{} {kind:?}",
                    sample.name
                );
                assert_eq!(stored.probe_attempts, i64::from(sample.retryable));
                assert_eq!(stored.send_id, attempt.send_id);
                if sample.name == "concurrency-full-0441.json" {
                    let wait = RoutingWait::from_error_json(stored.error_json.as_deref()).unwrap();
                    assert_eq!(wait.retry_at, 1_794_700_030_000);
                    assert_eq!(stored.next_action_at, wait.retry_at);
                    rt.campaign
                        .drive_due_consult_attempt(
                            rt.owned_campaign_ports(),
                            &stored,
                            wait.retry_at - 1,
                        )
                        .await;
                    assert_eq!(
                        rt.store
                            .get_llm_attempt(&attempt.attempt_id)
                            .unwrap()
                            .unwrap()
                            .probe_attempts,
                        1
                    );
                }
            }
        }
    }

    async fn routing_seat_wait_survives_restart(kind: ConsultKind) {
        use crate::llm_runner_consumer::LlmRunnerConsumerError;
        use crate::routing_wait::RoutingWait;
        let scratch = prefrontal_test_support::ScratchDir::new("routing-seat-wait");
        let root = scratch.path();
        let descriptor = prefrontal_core_store::dev_descriptor(
            "routing-seat-wait",
            root.join("store.db").to_string_lossy(),
        );
        let make_runtime = || {
            Arc::new(ManagerRuntime::new_for_tests(
                Arc::new(prefrontal_core_store::open_migrated_for_tests(&descriptor).unwrap()),
                root.join("conn.json"),
                root.join("store.db"),
                root.to_path_buf(),
            ))
        };
        let runtime = make_runtime();
        let consult = create_runtime_consult(&runtime, "ct-routing-seat", &[]);
        rusqlite::Connection::open(root.join("store.db")).unwrap().execute("UPDATE consult SET consult_kind=?2,phase='fanout',round=0,fire_state='committed' WHERE consult_id=?1", rusqlite::params![consult.consult_id, if kind == ConsultKind::Spec { "spec" } else { "verdict" }]).unwrap();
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
                ConsultPhase::Fanout,
                0,
                "seat-0",
                1,
                "mock/member",
                json!({}),
                "review".into(),
                None,
                json!([]),
                None,
                None,
            )
            .unwrap();
        // Broca refuses the seat's send with `account_selection_refused` and
        // places the original routing hold code in `detail.routing_code`.
        let mut wire = crate::routing_wait::refusal_fixture("account_hold");
        wire["detail"]["routing_code"] = json!("account_hold");
        wire["detail"]["class"] = json!("transient");
        let refusal = || LlmRunnerConsumerError::Module {
            method: "session.send".into(),
            code: "account_selection_refused".into(),
            message: wire["message"].as_str().unwrap().into(),
            detail: Some(wire["detail"].clone()),
        };
        let now = attempt.next_action_at;
        runtime
            .campaign
            .settle_failed_consult_send(
                runtime.owned_campaign_ports(),
                &attempt,
                &attempt,
                refusal(),
                now,
            )
            .await;
        let id = attempt.attempt_id.clone();
        let stored = runtime.store.get_llm_attempt(&id).unwrap().unwrap();
        assert_eq!(stored.state, LlmAttemptState::Prepared);
        assert_eq!(
            stored.next_action_at,
            now + 120_000,
            "the allocator's 120 seconds, not the normal one-second backoff"
        );
        let wait = RoutingWait::from_error_json(stored.error_json.as_deref()).unwrap();
        // Let the coalesced prepare kick finish on the not-yet-fired fixture
        // before releasing its runtime, so no test-owned Arc retains the lease.
        tokio::task::yield_now().await;
        drop(runtime);
        let runtime = make_runtime();
        let stored = runtime.store.get_llm_attempt(&id).unwrap().unwrap();
        assert_eq!(stored.next_action_at, now + 120_000);
        assert_eq!(
            RoutingWait::from_error_json(stored.error_json.as_deref()).unwrap(),
            wait
        );
        assert_eq!(stored.send_id, attempt.send_id);
        assert_eq!(
            runtime.store.get_llm_attempt_payload(&id).unwrap().unwrap(),
            attempt.send_payload_json
        );
        runtime
            .campaign
            .drive_due_consult_attempt(runtime.owned_campaign_ports(), &stored, now + 119_999)
            .await;
        assert_eq!(
            runtime
                .store
                .get_llm_attempt(&id)
                .unwrap()
                .unwrap()
                .probe_attempts,
            1,
            "no send or backoff before the persisted clock"
        );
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
        runtime
            .campaign
            .drive_due_consult_attempt(
                runtime.owned_campaign_ports(),
                &stored,
                stored.next_action_at,
            )
            .await;
        let sent = runtime.store.get_llm_attempt(&id).unwrap().unwrap();
        assert_eq!(
            sent.state,
            LlmAttemptState::Sent,
            "the same prepared attempt sends when due"
        );
        assert!(
            RoutingWait::from_error_json(sent.error_json.as_deref()).is_none(),
            "an admitted send no longer has an account wait"
        );

        let capped = runtime
            .campaign
            .prepare_consult_attempt(
                runtime.owned_campaign_ports(),
                &consult,
                ConsultPhase::Fanout,
                0,
                "seat-1",
                1,
                "mock/member",
                json!({}),
                "review".into(),
                None,
                json!([]),
                None,
                None,
            )
            .unwrap();
        runtime
            .campaign
            .settle_failed_consult_send(
                runtime.owned_campaign_ports(),
                &capped,
                &capped,
                refusal(),
                now,
            )
            .await;
        let capped = runtime
            .store
            .get_llm_attempt(&capped.attempt_id)
            .unwrap()
            .unwrap();
        let cap = RoutingWait::from_error_json(capped.error_json.as_deref())
            .unwrap()
            .deadline;
        assert_eq!(cap, now + crate::routing_wait::MAX_ROUTING_WAIT_MS);
        runtime
            .campaign
            .drive_due_consult_attempt(runtime.owned_campaign_ports(), &capped, cap)
            .await;
        let failed = runtime
            .store
            .get_llm_attempt(&capped.attempt_id)
            .unwrap()
            .unwrap();
        assert_eq!(failed.state, LlmAttemptState::Failed);
        assert!(failed
            .error_json
            .as_deref()
            .unwrap()
            .contains("account_hold: routing wait cap reached"));
        assert_eq!(
            consult_route_outcome_for_terminal(failed.state, failed.error_json.as_deref(), cap)
                .unwrap()
                .0,
            RouteOutcome::Interrupted,
            "no account hold walls the model"
        );
        assert!(
            runtime
                .campaign
                .create_consult_successor(runtime.campaign_ports(), &consult, &failed)
                .unwrap()
                .is_none(),
            "no alternate route dodges the hold"
        );
    }

    #[tokio::test]
    async fn athena_seat_account_wait_retries_when_due_survives_restart_and_names_cap() {
        routing_seat_wait_survives_restart(ConsultKind::Verdict).await;
    }

    #[tokio::test]
    async fn consult_account_wait_far_reset_bounds_prepared_attempt_rechecks() {
        for kind in [ConsultKind::Verdict, ConsultKind::Spec] {
            let rt = runtime();
            let mut consult = create_runtime_consult(&rt, "ct-account-far-attempt", &[]);
            rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap().execute(
                "UPDATE consult SET consult_kind=?2,phase='fanout',round=0,fire_state='committed' WHERE consult_id=?1",
                rusqlite::params![consult.consult_id, kind.token()]).unwrap();
            consult = rt.store.get_consult(&consult.consult_id).unwrap().unwrap();
            let attempt = rt
                .campaign
                .prepare_consult_attempt(
                    rt.owned_campaign_ports(),
                    &consult,
                    ConsultPhase::Fanout,
                    0,
                    "seat-0",
                    1,
                    "mock/member",
                    json!({}),
                    "review".into(),
                    None,
                    json!([]),
                    None,
                    None,
                )
                .unwrap();
            let now = attempt.next_action_at;
            let reset = now + 31 * 3_600_000;
            let refusal = || crate::llm_runner_consumer::LlmRunnerConsumerError::Module {
                method: "session.send".into(),
                code: "account_limit_exhausted".into(),
                message: "fixture".into(),
                detail: Some(json!({"resets_at_ms":reset})),
            };
            rt.campaign
                .settle_failed_consult_send(
                    rt.owned_campaign_ports(),
                    &attempt,
                    &attempt,
                    refusal(),
                    now,
                )
                .await;
            let stored = rt
                .store
                .get_llm_attempt(&attempt.attempt_id)
                .unwrap()
                .unwrap();
            assert_eq!(stored.state, LlmAttemptState::Prepared);
            assert_eq!(stored.next_action_at, now + 15 * 60_000);
            let wait =
                crate::routing_wait::RoutingWait::from_error_json(stored.error_json.as_deref())
                    .unwrap();
            assert_eq!(wait.provider_resets_at_ms, Some(reset));
            assert_eq!(stored.send_id, attempt.send_id);
            rt.campaign
                .settle_failed_consult_send(
                    rt.owned_campaign_ports(),
                    &stored,
                    &stored,
                    refusal(),
                    now + 15 * 60_000,
                )
                .await;
            let repeated = rt
                .store
                .get_llm_attempt(&attempt.attempt_id)
                .unwrap()
                .unwrap();
            assert_eq!(repeated.next_action_at, wait.deadline);
            assert_eq!(repeated.send_id, attempt.send_id);
        }
    }

    #[tokio::test]
    async fn spec_seat_account_wait_retries_when_due_survives_restart_and_names_cap() {
        routing_seat_wait_survives_restart(ConsultKind::Spec).await;
    }

    #[tokio::test]
    async fn route_select_dated_wall_keeps_a_review_across_restart_and_eight_days() {
        use crate::routing_cooldown::SelectedRoute;
        use crate::routing_wait::{RoutingWait, ACCOUNT_WAIT_RECHECK_MS};
        use crate::runtime_tests::consult_worktree::consult::test_pin_runner;
        use std::sync::atomic::AtomicI64;
        let recorder = Arc::new(FakeRouteCooldownRecorder::default());
        let scratch = prefrontal_test_support::ScratchDir::new("routing-selection-wait");
        let root = scratch.path();
        let start = now_ms();
        let clock = Arc::new(AtomicI64::new(start));
        let descriptor = prefrontal_core_store::dev_descriptor(
            "routing-selection-wait",
            root.join("store.db").to_string_lossy(),
        );
        let make_runtime = || {
            let mut runtime = ManagerRuntime::new_with_cooldown_for_tests(
                Arc::new(prefrontal_core_store::open_migrated_for_tests(&descriptor).unwrap()),
                root.join("conn.json"),
                root.join("store.db"),
                root.to_path_buf(),
                recorder.clone(),
            );
            let clock = clock.clone();
            runtime.set_consult_recovery_clock_for_tests(Arc::new(move || {
                clock.load(Ordering::SeqCst)
            }));
            runtime.campaign.consult.use_manual_drives_for_test();
            Arc::new(runtime)
        };
        let runtime = make_runtime();
        let consult = create_runtime_consult(&runtime, "ct-routing-selection", &[]);
        let id = &consult.consult_id;
        runtime
            .store
            .register_inbox_test_heads_for_parents()
            .unwrap();
        rusqlite::Connection::open(root.join("store.db"))
            .unwrap()
            .execute(
                "UPDATE consult SET fire_state='ready' WHERE consult_id=?1",
                [id],
            )
            .unwrap();
        let until = start + 6 * 86_400_000;
        use cortexkit_role_routing::errors::{Refusal, RefusalCode};
        let refusal = |hint| {
            Err(crate::routing_cooldown::v1_select_refusal_error(
                &Refusal::with(
                    RefusalCode::NoRoute,
                    "",
                    &json!({
                        "reason":"quota_or_cooldown", "reset_at_ms":hint,
                        "blockingCauses":[{"reason":"quota_exhausted","adequateRoutes":[{"routeKey":"mock/old-classifier", "resetAtMs":until}]}],
                    }),
                ),
            ))
        };
        *recorder.select_result.lock().unwrap() = Some(refusal(start + ACCOUNT_WAIT_RECHECK_MS));
        runtime
            .campaign
            .drive_consult(runtime.owned_campaign_ports(), id)
            .await;
        let raw = runtime.store.consult_routing_wait(id).unwrap().unwrap();
        let wait = RoutingWait::from_error_json(Some(&raw)).unwrap();
        assert_eq!(wait.retry_at, start + ACCOUNT_WAIT_RECHECK_MS);
        assert_eq!(wait.deadline, i64::MAX);
        let hold = wait.review_hold.unwrap();
        assert_eq!(hold.started_at_ms, start);
        assert_eq!(hold.routing_expected_at_ms, Some(until));
        assert!(hold.owner_notified);
        let effect = format!("notify-consult-review-model-wait-{id}-{start}");
        let notice = runtime
            .store
            .inbox_core_item_by_key("consult_completion", &effect)
            .unwrap()
            .unwrap();
        let time = chrono::DateTime::from_timestamp_millis(until)
            .unwrap()
            .to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
        let text = format!("Athena consult {id} is waiting: no suitable model has quota left right now. Prefrontal asks again at least every 15 minutes and continues by itself with any suitable model, also one from a newly added account. Routing expects the first one at {time}. The work done so far is kept, so don't start it again. To stop waiting, cancel it with athena(action=\"cancel\", consult_id=\"{id}\").");
        let detail = runtime
            .campaign
            .consult_runtime_consult_get_query_seam(
                runtime.campaign_ports(),
                json!({"consultId":id}),
            )
            .unwrap();
        assert_eq!(detail["routingWaitMessage"], text);
        assert_eq!(recorder.select_calls.lock().unwrap().len(), 1);
        drop(runtime);
        let runtime = make_runtime();
        clock.store(wait.retry_at - 1, Ordering::SeqCst);
        runtime
            .campaign
            .drive_consult(runtime.owned_campaign_ports(), id)
            .await;
        assert_eq!(
            recorder.select_calls.lock().unwrap().len(),
            1,
            "no immediate reselection after restart"
        );
        assert_eq!(
            runtime.store.consult_routing_wait(id).unwrap().as_deref(),
            Some(raw.as_str())
        );
        *recorder.select_result.lock().unwrap() =
            Some(refusal(start + 2 * ACCOUNT_WAIT_RECHECK_MS));
        clock.store(wait.retry_at, Ordering::SeqCst);
        runtime
            .campaign
            .drive_consult(runtime.owned_campaign_ports(), id)
            .await;
        assert_eq!(
            recorder.select_calls.lock().unwrap().len(),
            2,
            "selection repeats when due"
        );
        let continued = RoutingWait::from_error_json(
            runtime.store.consult_routing_wait(id).unwrap().as_deref(),
        )
        .unwrap();
        assert_eq!(continued.review_hold, Some(hold));
        assert_eq!(continued.retry_at, start + 2 * ACCOUNT_WAIT_RECHECK_MS);
        let replay = runtime
            .store
            .inbox_core_item_by_key("consult_completion", &effect)
            .unwrap()
            .unwrap();
        assert_eq!(replay.item_id, notice.item_id);
        assert_eq!(rusqlite::Connection::open(root.join("store.db")).unwrap().query_row(
            "SELECT COUNT(*) FROM inbox_item WHERE family='consult_completion' AND json_extract(source_json,'$.consult_id')=?1", [id], |r| r.get::<_, i64>(0),
        ).unwrap(), 1);

        let aged = start + 8 * 86_400_000;
        clock.store(aged, Ordering::SeqCst);
        runtime
            .campaign
            .consult
            .run_retention_maintenance(runtime.as_ref(), aged);
        runtime.run_retention_maintenance(aged);
        runtime
            .campaign
            .run_campaign_side_maintenance_at(runtime.campaign_ports(), aged)
            .await
            .unwrap();
        assert_eq!(runtime.store.scan_owned_execution_stalls(aged).unwrap(), 0);
        assert!(runtime
            .store
            .stalled_consults(aged, aged - 6 * 3_600_000, 10)
            .unwrap()
            .is_empty());
        assert_eq!(
            runtime.store.get_consult(id).unwrap().unwrap().phase,
            LifecyclePhase::Classify
        );
        assert!(runtime.store.consult_routing_wait(id).unwrap().is_some());

        let route = "mock/new-classifier";
        *recorder.select_result.lock().unwrap() =
            Some(Ok(crate::routing_cooldown::RouteSelectResult {
                selected: SelectedRoute {
                    model: json!(route),
                    route_key: route.into(),
                    capacity_key: route.into(),
                    prompt_params: json!({"runner":test_pin_runner(route)}),
                },
                decision_id: "third-selection".into(),
                decision_surface: crate::routing_cooldown::DecisionSurface::V1,
            }));
        runtime
            .campaign
            .drive_consult(runtime.owned_campaign_ports(), id)
            .await;
        assert_eq!(recorder.select_calls.lock().unwrap().len(), 3);
        assert!(runtime.store.consult_routing_wait(id).unwrap().is_none());
        let snapshot = runtime.store.get_consult_snapshot(id).unwrap().unwrap();
        assert_eq!(snapshot.attempts.len(), 1);
        assert_eq!(
            frozen_attempt_route_key(&snapshot.attempts[0]).as_deref(),
            Some(route)
        );
    }

    #[tokio::test]
    async fn terminal_seat_account_limit_without_reset_keeps_admission_budget_and_new_send_id() {
        let recorder = Arc::new(FakeRouteCooldownRecorder::default());
        let runtime = runtime_with_cooldown_recorder(recorder.clone());
        let consult = create_runtime_consult(&runtime, "ct-limit-reprobe", &[]);
        let conn = rusqlite::Connection::open(&runtime.core_ctx.sqlite_path).unwrap();
        conn.execute(
            "UPDATE consult SET phase='fanout',round=0,fire_state='committed' WHERE consult_id=?1",
            [&consult.consult_id],
        )
        .unwrap();
        let consult = runtime
            .store
            .get_consult(&consult.consult_id)
            .unwrap()
            .unwrap();
        let route = "kimi-for-coding/k2";
        let mut context: Value = serde_json::from_str(
            &route_metadata_json(
                None,
                route,
                Some(route),
                Some("original-decision"),
                crate::routing_cooldown::DecisionSurface::Legacy,
                Some("original-project"),
            )
            .unwrap(),
        )
        .unwrap();
        context["decisionID"] = json!("original-decision");
        context["brocaSend"] =
            json!({"sendId":"predecessor-send", "receipt":{"run_id":"predecessor-run"}});
        let prepared = runtime
            .campaign
            .prepare_consult_attempt(
                runtime.owned_campaign_ports(),
                &consult,
                ConsultPhase::Fanout,
                0,
                "seat-0",
                1,
                route,
                json!({}),
                "review".into(),
                None,
                json!([]),
                None,
                Some(context.to_string()),
            )
            .unwrap();
        let now = prepared.next_action_at;
        runtime
            .store
            .transition_llm_attempt(
                &prepared.attempt_id,
                prefrontal_core::consult::AttemptTrigger::SendAcknowledged,
                now,
            )
            .unwrap();
        let sent = runtime
            .store
            .get_llm_attempt(&prepared.attempt_id)
            .unwrap()
            .unwrap();
        let error = json!({"class":"transient","status":403,"provider_code":"account_limit_exhausted","account_ref":"kimi-account","limit_window":"seven_day","message":"weekly usage limit exhausted"});
        assert!(
            runtime
                .campaign
                .schedule_account_limited_consult_episode(
                    runtime.owned_campaign_ports(),
                    &sent,
                    &error,
                    now
                )
                .await
        );
        let snapshot = runtime
            .store
            .get_consult_snapshot(&consult.consult_id)
            .unwrap()
            .unwrap();
        let retry = snapshot
            .attempts
            .iter()
            .find(|row| row.state == LlmAttemptState::Prepared)
            .unwrap();
        let mut retry = runtime
            .store
            .get_llm_attempt(&retry.attempt_id)
            .unwrap()
            .unwrap();
        assert_ne!(retry.send_id, sent.send_id);
        assert_eq!(retry.attempt_n, sent.attempt_n);
        assert_eq!(
            retry.next_action_at, now,
            "a named account allows a sibling admission immediately"
        );
        let deadline =
            crate::routing_wait::RoutingWait::from_error_json(retry.error_json.as_deref())
                .unwrap()
                .deadline;
        assert_eq!(deadline, now + crate::routing_wait::MAX_ROUTING_WAIT_MS);
        let payload: Value = serde_json::from_str(
            &runtime
                .store
                .get_llm_attempt_payload(&retry.attempt_id)
                .unwrap()
                .unwrap(),
        )
        .unwrap();
        assert_eq!(
            payload["model"],
            serde_json::from_str::<Value>(&prepared.send_payload_json).unwrap()["model"]
        );
        assert!(
            crate::routing_wait::RoutingWait::from_error_json(retry.error_json.as_deref())
                .unwrap()
                .provider_gave_no_reset
        );
        let context: Value =
            serde_json::from_str(retry.registry_context_json.as_deref().unwrap()).unwrap();
        for key in [
            "decisionId",
            "decisionID",
            "decisionSurface",
            "project_id",
            "brocaSend",
        ] {
            assert!(
                context.get(key).is_none(),
                "a new account episode cannot inherit {key}"
            );
        }
        assert!(
            runtime
                .campaign
                .admit_frozen_consult_attempt(
                    runtime.owned_campaign_ports(),
                    &consult,
                    &mut retry,
                    now
                )
                .await
        );
        let admitted: Value =
            serde_json::from_str(retry.registry_context_json.as_deref().unwrap()).unwrap();
        assert_eq!(admitted["decisionId"], "pin-decision:kimi-for-coding/k2");
        assert_ne!(admitted["decisionId"], "original-decision");
        let pins = recorder.pin_select_calls.lock().unwrap().clone();
        assert_eq!(pins.len(), 1);
        assert_eq!(pins[0].pin, Some(json!({"model":route})));
        assert_eq!(pins[0].pin_fallback, None);
        let original = runtime
            .store
            .get_llm_attempt(&sent.attempt_id)
            .unwrap()
            .unwrap();
        assert_eq!(
            serde_json::from_str::<Value>(original.registry_context_json.as_deref().unwrap())
                .unwrap()["decisionId"],
            "original-decision"
        );
        runtime
            .campaign
            .drive_due_consult_attempt(runtime.owned_campaign_ports(), &retry, deadline)
            .await;
        let failed = runtime
            .store
            .get_llm_attempt(&retry.attempt_id)
            .unwrap()
            .unwrap();
        assert_eq!(failed.state, LlmAttemptState::Failed);
        assert!(failed
            .error_json
            .as_deref()
            .unwrap()
            .contains("provider gave no reset"));
        assert!(recorder.calls.lock().unwrap().is_empty());
        assert!(recorder.select_calls.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn account_episode_refused_admission_rechecks_before_reset_then_stops_at_budget() {
        let recorder = Arc::new(FakeRouteCooldownRecorder::default());
        let runtime = runtime_with_cooldown_recorder(recorder.clone());
        let consult = create_runtime_consult(&runtime, "ct-limit-readmission-wait", &[]);
        let conn = rusqlite::Connection::open(&runtime.core_ctx.sqlite_path).unwrap();
        conn.execute(
            "UPDATE consult SET phase='fanout',round=0,fire_state='committed' WHERE consult_id=?1",
            [&consult.consult_id],
        )
        .unwrap();
        let consult = runtime
            .store
            .get_consult(&consult.consult_id)
            .unwrap()
            .unwrap();
        let route = "kimi-for-coding/k2";
        let prepared = runtime
            .campaign
            .prepare_consult_attempt(
                runtime.owned_campaign_ports(),
                &consult,
                ConsultPhase::Fanout,
                0,
                "seat-0",
                1,
                route,
                json!({}),
                "review".into(),
                None,
                json!([]),
                None,
                route_metadata_json(
                    None,
                    route,
                    Some(route),
                    Some("exhausted-decision"),
                    crate::routing_cooldown::DecisionSurface::Legacy,
                    None,
                ),
            )
            .unwrap();
        let now = prepared.next_action_at;
        runtime
            .store
            .transition_llm_attempt(
                &prepared.attempt_id,
                prefrontal_core::consult::AttemptTrigger::SendAcknowledged,
                now,
            )
            .unwrap();
        let sent = runtime
            .store
            .get_llm_attempt(&prepared.attempt_id)
            .unwrap()
            .unwrap();
        assert!(runtime.campaign.schedule_account_limited_consult_episode(runtime.owned_campaign_ports(), &sent, &json!({"provider_code":"account_limit_exhausted","account_ref":"walled-account"}), now).await);
        recorder
            .rejected_pins
            .lock()
            .unwrap()
            .insert(route.into(), "account_limit_exhausted".into());
        *recorder.account_reset_reading.lock().unwrap() = Some(now + 60_000);
        let snapshot = runtime
            .store
            .get_consult_snapshot(&consult.consult_id)
            .unwrap()
            .unwrap();
        let retry = snapshot
            .attempts
            .iter()
            .find(|row| row.state == LlmAttemptState::Prepared)
            .unwrap();
        let mut retry = runtime
            .store
            .get_llm_attempt(&retry.attempt_id)
            .unwrap()
            .unwrap();
        assert!(
            !runtime
                .campaign
                .admit_frozen_consult_attempt(
                    runtime.owned_campaign_ports(),
                    &consult,
                    &mut retry,
                    now
                )
                .await,
            "a refused admission cannot reach the send"
        );
        let waiting = runtime
            .store
            .get_llm_attempt(&retry.attempt_id)
            .unwrap()
            .unwrap();
        assert_eq!(waiting.state, LlmAttemptState::Prepared);
        assert_eq!(waiting.next_action_at, now + 60_000);
        let wait = crate::routing_wait::RoutingWait::from_error_json(waiting.error_json.as_deref())
            .unwrap();
        assert_eq!(wait.reading_resets_at_ms, Some(now + 60_000));
        assert!(wait.provider_gave_no_reset);
        assert_eq!(
            *recorder.account_reset_calls.lock().unwrap(),
            vec![("kimi-for-coding".into(), "walled-account".into())]
        );
        let context: Value =
            serde_json::from_str(waiting.registry_context_json.as_deref().unwrap()).unwrap();
        assert!(context.get("decisionId").is_none());
        assert!(context.get("brocaSend").is_none());
        let pins = recorder.pin_select_calls.lock().unwrap().clone();
        assert_eq!(pins.len(), 1);
        assert_eq!(pins[0].pin, Some(json!({"model":route})));
        assert_eq!(pins[0].pin_fallback, None);

        let mut retry = waiting;
        assert_eq!(
            wait.deadline,
            now + crate::routing_wait::MAX_ROUTING_WAIT_MS
        );
        *recorder.account_reset_reading.lock().unwrap() = Some(wait.deadline + 1);
        assert!(
            !runtime
                .campaign
                .admit_frozen_consult_attempt(
                    runtime.owned_campaign_ports(),
                    &consult,
                    &mut retry,
                    now + 60_000
                )
                .await
        );
        let mut retry = runtime
            .store
            .get_llm_attempt(&retry.attempt_id)
            .unwrap()
            .unwrap();
        assert_eq!(retry.state, LlmAttemptState::Prepared);
        assert_eq!(retry.next_action_at, now + 16 * 60_000);
        let deadline = wait.deadline;
        assert!(
            !runtime
                .campaign
                .admit_frozen_consult_attempt(
                    runtime.owned_campaign_ports(),
                    &consult,
                    &mut retry,
                    deadline
                )
                .await
        );
        let failed = runtime
            .store
            .get_llm_attempt(&retry.attempt_id)
            .unwrap()
            .unwrap();
        assert_eq!(failed.state, LlmAttemptState::Failed);
        assert!(failed
            .error_json
            .as_deref()
            .unwrap()
            .contains("routing wait cap reached"));
        assert!(
            runtime
                .campaign
                .create_consult_successor(runtime.campaign_ports(), &consult, &failed)
                .unwrap()
                .is_none(),
            "the panel must replace or drop the seat instead of replaying it"
        );
        assert_eq!(
            runtime
                .store
                .get_consult_snapshot(&consult.consult_id)
                .unwrap()
                .unwrap()
                .attempts
                .len(),
            2
        );
        assert!(recorder.calls.lock().unwrap().is_empty());
        assert!(recorder.select_calls.lock().unwrap().is_empty());
    }

    async fn elapsed_reset_pinned_admission_backs_off(kind: ConsultKind) {
        use crate::routing_wait::RoutingWait;
        use tokio::time::{Duration, Instant};
        let recorder = Arc::new(FakeRouteCooldownRecorder::default());
        let runtime = runtime_with_cooldown_recorder(recorder.clone());
        let consult = create_runtime_consult(&runtime, "ct-elapsed-reset", &[]);
        let conn = rusqlite::Connection::open(&runtime.core_ctx.sqlite_path).unwrap();
        conn.execute("UPDATE consult SET consult_kind=?2,phase='fanout',round=0,fire_state='committed' WHERE consult_id=?1", rusqlite::params![consult.consult_id, if kind == ConsultKind::Spec { "spec" } else { "verdict" }]).unwrap();
        let consult = runtime
            .store
            .get_consult(&consult.consult_id)
            .unwrap()
            .unwrap();
        let route = "google/gemini-4-carbon";
        let attempt = runtime
            .campaign
            .prepare_consult_attempt(
                runtime.owned_campaign_ports(),
                &consult,
                ConsultPhase::Fanout,
                0,
                "seat-0",
                1,
                route,
                json!({}),
                "review".into(),
                None,
                json!([]),
                None,
                None,
            )
            .unwrap();
        let start = Instant::now();
        let now = attempt.next_action_at;
        let reset = now - 9 * 60_000;
        let deadline = now + 30 * 60_000;
        // A prepared seat may have provider evidence but no prior RoutingWait.
        // Routing still refuses the pin after the provider's named reset.
        runtime.store.record_attempt_error(&attempt.attempt_id, &json!({"provider":{"provider_code":"account_limit_exhausted","resets_at_ms":reset}}).to_string(), now).unwrap();
        recorder
            .rejected_pins
            .lock()
            .unwrap()
            .insert(route.into(), "account_limit_exhausted".into());
        let mut call_times = Vec::new();
        let mut rechecks = Vec::new();
        for second in 0..=600 {
            let now = now + start.elapsed().as_millis() as i64;
            let mut due = runtime
                .store
                .get_llm_attempt(&attempt.attempt_id)
                .unwrap()
                .unwrap();
            if due.next_action_at <= now {
                due.send_payload_json = runtime
                    .store
                    .get_llm_attempt_payload(&attempt.attempt_id)
                    .unwrap()
                    .unwrap();
                assert!(
                    !runtime
                        .campaign
                        .admit_frozen_consult_attempt(
                            runtime.owned_campaign_ports(),
                            &consult,
                            &mut due,
                            now
                        )
                        .await
                );
                call_times.push(second);
                let stored = runtime
                    .store
                    .get_llm_attempt(&attempt.attempt_id)
                    .unwrap()
                    .unwrap();
                let wait = RoutingWait::from_error_json(stored.error_json.as_deref()).unwrap();
                assert_eq!(
                    stored.next_action_at, wait.retry_at,
                    "the stored until time is the real recheck"
                );
                assert_eq!(wait.deadline, deadline);
                assert_eq!(wait.provider_resets_at_ms, Some(reset));
                assert_eq!(stored.probe_attempts, call_times.len() as i64);
                rechecks.push(wait.retry_at - now);
            }
            if second < 600 {
                tokio::time::advance(Duration::from_secs(1)).await;
            }
        }
        assert_eq!(call_times, [0, 15, 45, 105, 225, 465]);
        assert_eq!(
            rechecks,
            [15_000, 30_000, 60_000, 120_000, 240_000, 300_000]
        );
        assert_eq!(recorder.pin_select_calls.lock().unwrap().len(), 6);
        assert!(recorder.select_calls.lock().unwrap().is_empty());
    }

    #[tokio::test(start_paused = true)]
    async fn consult_elapsed_reset_pinned_admission_avoids_one_second_reprobes() {
        elapsed_reset_pinned_admission_backs_off(ConsultKind::Verdict).await;
    }

    #[tokio::test(start_paused = true)]
    async fn spec_seat_elapsed_reset_pinned_admission_avoids_one_second_reprobes() {
        elapsed_reset_pinned_admission_backs_off(ConsultKind::Spec).await;
    }

    #[tokio::test]
    async fn account_episode_refreshes_runner_auth_before_sending_without_cancelling() {
        let recorder = Arc::new(FakeRouteCooldownRecorder::default());
        *recorder.pin_surface.lock().unwrap() = crate::routing_cooldown::DecisionSurface::V1;
        let runtime = runtime_with_cooldown_recorder(recorder.clone());
        let consult = create_runtime_consult(&runtime, "ct-limit-new-credential", &[]);
        let conn = rusqlite::Connection::open(&runtime.core_ctx.sqlite_path).unwrap();
        conn.execute(
            "UPDATE consult SET phase='fanout',round=0,fire_state='committed' WHERE consult_id=?1",
            [&consult.consult_id],
        )
        .unwrap();
        let consult = runtime
            .store
            .get_consult(&consult.consult_id)
            .unwrap()
            .unwrap();
        let route = "anthropic-platform/claude-opus-5-5";
        let runner = json!({"provider":"anthropic","model":"claude-opus-5-5","pool":"anthropic-platform",
            "auth":{"method":"apikey", "account":"account-A", "credential_id":"credential-A"}});
        let prepared = runtime
            .campaign
            .prepare_consult_attempt(
                runtime.owned_campaign_ports(),
                &consult,
                ConsultPhase::Fanout,
                0,
                "seat-0",
                1,
                route,
                json!({"runner":runner}),
                "review".into(),
                None,
                json!([]),
                None,
                route_metadata_json(
                    None,
                    route,
                    Some(route),
                    Some("account-A-decision"),
                    crate::routing_cooldown::DecisionSurface::Legacy,
                    None,
                ),
            )
            .unwrap();
        let now = prepared.next_action_at;
        runtime
            .store
            .transition_llm_attempt(
                &prepared.attempt_id,
                prefrontal_core::consult::AttemptTrigger::SendAcknowledged,
                now,
            )
            .unwrap();
        let sent = runtime
            .store
            .get_llm_attempt(&prepared.attempt_id)
            .unwrap()
            .unwrap();
        assert!(
            runtime
                .campaign
                .schedule_account_limited_consult_episode(
                    runtime.owned_campaign_ports(),
                    &sent,
                    &json!({"provider_code":"account_limit_exhausted","account_ref":"account-A"}),
                    now
                )
                .await
        );
        let mut retry = runtime
            .store
            .get_llm_attempt(&format!("{}-grace-replacement-1", sent.attempt_id))
            .unwrap()
            .unwrap();
        let mut stale = retry.clone();
        assert!(
            runtime
                .campaign
                .admit_frozen_consult_attempt(
                    runtime.owned_campaign_ports(),
                    &consult,
                    &mut retry,
                    now
                )
                .await
        );
        let admitted = runtime
            .store
            .get_llm_attempt(&retry.attempt_id)
            .unwrap()
            .unwrap();
        assert_eq!(retry.send_payload_json, admitted.send_payload_json);
        assert_eq!(retry.payload_digest, admitted.payload_digest);
        let payload: Value = serde_json::from_str(&admitted.send_payload_json).unwrap();
        assert_eq!(
            payload["model"]["runner"]["auth"],
            json!({"method":"apikey","account":"paid"})
        );
        assert_eq!(payload["auth"], json!({"method":"apikey","account":"paid"}));
        assert_ne!(admitted.payload_digest, sent.payload_digest);
        assert_eq!(
            admitted.payload_digest,
            payload_digest(&admitted.send_payload_json).unwrap()
        );
        let request = crate::llm_runner_consumer::inherited_send_request(
            &admitted.session_id,
            &admitted.send_id,
            payload,
        )
        .unwrap();
        assert_eq!(request["auth"], json!({"method":"apikey","account":"paid"}));
        assert_eq!(request["model"]["provider"], "anthropic");
        assert_eq!(request["model"]["model"], "claude-opus-5-5");
        assert_eq!(
            serde_json::from_str::<Value>(&sent.send_payload_json).unwrap()["auth"]["account"],
            "account-A"
        );

        // Recovery must use the admitted account even if its in-memory snapshot
        // predates admission, without asking routing for another decision.
        let old_payload = stale.send_payload_json.clone();
        assert_ne!(stale.payload_digest, admitted.payload_digest);
        runtime
            .campaign
            .ensure_frozen_attempt_report_decision(
                runtime.campaign_ports(),
                &consult,
                &mut stale,
                now + 1,
            )
            .await
            .unwrap();
        assert_eq!(stale.send_payload_json, admitted.send_payload_json);
        assert_eq!(stale.payload_digest, admitted.payload_digest);
        assert_eq!(recorder.pin_select_calls.lock().unwrap().len(), 1);
        assert!(!runtime
            .store
            .set_prepared_attempt_route_admission(
                &retry.attempt_id,
                "other-decision",
                "v1",
                None,
                Some(&old_payload)
            )
            .unwrap());
        assert_eq!(
            runtime
                .store
                .get_llm_attempt_payload(&retry.attempt_id)
                .unwrap()
                .unwrap(),
            admitted.send_payload_json
        );
        assert!(runtime
            .store
            .routing_report_due(i64::MAX, 128)
            .unwrap()
            .is_empty());
        let cancelled: i64 = conn.query_row("SELECT count(*) FROM routing_report_run WHERE json_extract(end_json,'$.outcome')='cancelled'", [], |row| row.get(0)).unwrap();
        assert_eq!(cancelled, 0);
        assert!(recorder.outcome_calls.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn kimi_limit_athena_samples_retry_with_new_send_and_report_the_frozen_credential() {
        use crate::llm_runner_consumer::kimi_limit_tests::{error, status, CREDENTIAL, PAIRS};
        for (before, after) in PAIRS {
            assert!(provider_error_is_permanent(Some(
                &json!({"provider":error(before)}).to_string()
            )));
            let recorder = Arc::new(FakeRouteCooldownRecorder::default());
            let runtime = runtime_with_cooldown_recorder(recorder.clone());
            let consult = create_runtime_consult(&runtime, "ct-kimi-limit", &[]);
            let conn = rusqlite::Connection::open(&runtime.core_ctx.sqlite_path).unwrap();
            conn.execute("UPDATE consult SET phase='fanout',round=0,fire_state='committed' WHERE consult_id=?1", [&consult.consult_id]).unwrap();
            let consult = runtime
                .store
                .get_consult(&consult.consult_id)
                .unwrap()
                .unwrap();
            let route = "kimi-for-coding/k3";
            let prepared = runtime
                .campaign
                .prepare_consult_attempt(
                    runtime.owned_campaign_ports(),
                    &consult,
                    ConsultPhase::Fanout,
                    0,
                    "seat-0",
                    1,
                    route,
                    json!({}),
                    "review".into(),
                    None,
                    json!([]),
                    None,
                    route_metadata_json(
                        None,
                        route,
                        Some(route),
                        Some("kimi-decision"),
                        crate::routing_cooldown::DecisionSurface::Legacy,
                        None,
                    ),
                )
                .unwrap();
            let now = prepared.next_action_at;
            runtime
                .store
                .transition_llm_attempt(
                    &prepared.attempt_id,
                    prefrontal_core::consult::AttemptTrigger::SendAcknowledged,
                    now,
                )
                .unwrap();
            let sent = runtime
                .store
                .get_llm_attempt(&prepared.attempt_id)
                .unwrap()
                .unwrap();
            let decoded = status(after);
            assert!(
                runtime
                    .campaign
                    .schedule_account_limited_consult_episode(
                        runtime.owned_campaign_ports(),
                        &sent,
                        decoded.error.as_ref().unwrap(),
                        now
                    )
                    .await
            );
            let snapshot = runtime
                .store
                .get_consult_snapshot(&consult.consult_id)
                .unwrap()
                .unwrap();
            let retry = snapshot
                .attempts
                .iter()
                .find(|row| row.state == LlmAttemptState::Prepared)
                .expect("credential-only limit admits a sibling immediately");
            assert_eq!(retry.next_action_at, now);
            assert_eq!(retry.attempt_n, sent.attempt_n);
            assert_ne!(retry.send_id, sent.send_id);
            let failed = runtime
                .store
                .get_llm_attempt(&sent.attempt_id)
                .unwrap()
                .unwrap();
            assert_eq!(
                consult_route_outcome_for_terminal(failed.state, failed.error_json.as_deref(), now)
                    .unwrap()
                    .0,
                RouteOutcome::Interrupted
            );
            assert_eq!(
                runtime
                    .campaign
                    .report_consult_route_outcomes(runtime.campaign_ports(), now)
                    .await,
                1
            );
            let providers = recorder.provider_outcome_calls.lock().unwrap();
            assert_eq!(providers.len(), 1);
            assert_eq!(providers[0].1.account_ref, CREDENTIAL);
            assert_eq!(providers[0].1.credential_id.as_deref(), Some(CREDENTIAL));
            assert_eq!(providers[0].1.resets_at_ms, None);
            assert!(providers[0].1.credential_refusal.is_none());
            assert!(recorder.calls.lock().unwrap().is_empty());
            assert!(recorder.select_calls.lock().unwrap().is_empty());
        }
    }

    #[tokio::test]
    async fn account_continue_consult_samples_keep_harvested_provider_error() {
        use crate::broca_account_continue_samples as samples;
        for sample in samples::SAMPLES {
            for bytes in [sample.status, sample.result] {
                let recorder = Arc::new(FakeRouteCooldownRecorder::default());
                let runtime = runtime_with_cooldown_recorder(recorder.clone());
                let consult = create_runtime_consult(&runtime, "ct-account-continue", &[]);
                let conn = rusqlite::Connection::open(&runtime.core_ctx.sqlite_path).unwrap();
                conn.execute("UPDATE consult SET phase='fanout',round=0,fire_state='committed' WHERE consult_id=?1", [&consult.consult_id]).unwrap();
                let consult = runtime
                    .store
                    .get_consult(&consult.consult_id)
                    .unwrap()
                    .unwrap();
                let route = "anthropic/claude-opus-5-5";
                let prepared = runtime
                    .campaign
                    .prepare_consult_attempt(
                        runtime.owned_campaign_ports(),
                        &consult,
                        ConsultPhase::Fanout,
                        0,
                        "seat-0",
                        1,
                        route,
                        json!({}),
                        "review".into(),
                        None,
                        json!([]),
                        None,
                        route_metadata_json(
                            None,
                            route,
                            Some(route),
                            Some("continue-decision"),
                            crate::routing_cooldown::DecisionSurface::Legacy,
                            None,
                        ),
                    )
                    .unwrap();
                let now = prepared.next_action_at;
                runtime
                    .store
                    .transition_llm_attempt(
                        &prepared.attempt_id,
                        prefrontal_core::consult::AttemptTrigger::SendAcknowledged,
                        now,
                    )
                    .unwrap();
                let sent = runtime
                    .store
                    .get_llm_attempt(&prepared.attempt_id)
                    .unwrap()
                    .unwrap();
                let error = samples::body(bytes)["error"].clone();
                assert_eq!(error, sample.expected_error());
                assert!(
                    runtime
                        .campaign
                        .schedule_account_limited_consult_episode(
                            runtime.owned_campaign_ports(),
                            &sent,
                            &error,
                            now
                        )
                        .await
                );
                let failed = runtime
                    .store
                    .get_llm_attempt(&sent.attempt_id)
                    .unwrap()
                    .unwrap();
                assert_eq!(failed.state, LlmAttemptState::Failed);
                let stored: Value =
                    serde_json::from_str(failed.error_json.as_deref().unwrap()).unwrap();
                assert_eq!(stored["provider"], sample.expected_error());
                assert_eq!(
                    consult_route_outcome_for_terminal(
                        failed.state,
                        failed.error_json.as_deref(),
                        now
                    )
                    .unwrap()
                    .0,
                    RouteOutcome::Interrupted
                );
                assert!(recorder.calls.lock().unwrap().is_empty());
                assert!(recorder.select_calls.lock().unwrap().is_empty());
            }
        }
    }

    /// An Athena seat on `anthropic-platform`, a provider whose API keys form a pool,
    /// ends on Broca's captured `billing_exhausted` ("Your credit balance is too low")
    /// for key `apikey:anthropic:example`. The seat's report carries that one key as a
    /// credential refusal on the seat's provider, so routing fences only that key.
    #[tokio::test]
    async fn panel_seat_low_credit_reports_its_one_refused_pool_key() {
        let recorder = Arc::new(FakeRouteCooldownRecorder::default());
        let runtime = runtime_with_cooldown_recorder(recorder.clone());
        let consult = create_runtime_consult(&runtime, "ct-panel-seat-low-credit", &[]);
        let conn = rusqlite::Connection::open(&runtime.core_ctx.sqlite_path).unwrap();
        conn.execute(
            "UPDATE consult SET phase='fanout',round=0,fire_state='committed' WHERE consult_id=?1",
            [&consult.consult_id],
        )
        .unwrap();
        let consult = runtime
            .store
            .get_consult(&consult.consult_id)
            .unwrap()
            .unwrap();
        let route = "anthropic-platform/claude-opus-5-5";
        let now = now_ms();
        let metadata = json!({"slot": 1, "member": {"routeKey": route, "family": "claude"}});
        let prepared = runtime
            .campaign
            .prepare_consult_attempt(
                runtime.owned_campaign_ports(),
                &consult,
                ConsultPhase::Fanout,
                0,
                &format!("slot1:{route}"),
                1,
                route,
                json!({}),
                "review".into(),
                None,
                json!([]),
                None,
                route_metadata_json(
                    Some(metadata.to_string()),
                    route,
                    Some(route),
                    Some("panel-decision-low-credit"),
                    crate::routing_cooldown::DecisionSurface::Legacy,
                    None,
                ),
            )
            .unwrap();
        let error = json!({
            "code": "confirmed_terminal_no_output",
            "provider": crate::llm_runner_consumer::credential_refusal::low_credit_fixture_error(),
        });
        runtime
            .store
            .fail_llm_attempt_send(&prepared.attempt_id, &error.to_string(), now)
            .unwrap();

        assert_eq!(
            runtime
                .campaign
                .report_consult_route_outcomes(runtime.campaign_ports(), now)
                .await,
            1
        );
        let refusals: Vec<_> = recorder
            .provider_outcome_calls
            .lock()
            .unwrap()
            .iter()
            .map(|(decision, provider)| (decision.clone(), provider.credential_refusal.clone()))
            .collect();
        assert_eq!(
            refusals,
            vec![(
                "panel-decision-low-credit".to_string(),
                Some(crate::routing_wire::CredentialRefusal {
                    provider_id: "anthropic-platform".into(),
                    credential_id: "apikey:anthropic:example".into(),
                    code: "billing_exhausted".into(),
                })
            )]
        );
    }

    /// When a panel seat ends `account_limit_exhausted` with a dated provider reset
    /// on its second episode, the run's evidence is the expired routing wait. It
    /// names the reset but neither the account nor Broca's error, and the shared
    /// panel decision names no route. The report must carry the account's reset and
    /// name the seat's own route and variant, or routing hears only `interrupted`
    /// and later panels keep seating the exhausted route.
    #[tokio::test]
    async fn panel_seat_account_limit_reports_its_reset_and_its_own_route() {
        let recorder = Arc::new(FakeRouteCooldownRecorder::default());
        let runtime = runtime_with_cooldown_recorder(recorder.clone());
        let consult = create_runtime_consult(&runtime, "ct-panel-seat-reset", &[]);
        let conn = rusqlite::Connection::open(&runtime.core_ctx.sqlite_path).unwrap();
        conn.execute(
            "UPDATE consult SET phase='fanout',round=0,fire_state='committed' WHERE consult_id=?1",
            [&consult.consult_id],
        )
        .unwrap();
        let consult = runtime
            .store
            .get_consult(&consult.consult_id)
            .unwrap()
            .unwrap();
        let route = "meta/muse-wonder-full-1.0";
        let now = now_ms();
        // The seat is on its second episode: the first one's wait budget rides
        // along. The provider's reset is days away, but a consult seat asks
        // routing again within 15 minutes and keeps the reset as evidence.
        let prior = crate::routing_wait::RoutingWait {
            reason: "account_limit_exhausted".into(),
            refused_probes: 0,
            retry_at: now,
            deadline: now + 30 * 60_000,
            provider_gave_no_reset: false,
            reading_resets_at_ms: None,
            provider_resets_at_ms: None,
            pinned_route: None,
            review_hold: None,
        };
        let metadata = json!({
            "slot": 2,
            "member": {"routeKey": route, "promptParams": {"variant": "high"}, "family": "muse"},
            "routingWaitBudget": prior,
        });
        let prepared = runtime
            .campaign
            .prepare_consult_attempt(
                runtime.owned_campaign_ports(),
                &consult,
                ConsultPhase::Fanout,
                0,
                &format!("slot2:{route}"),
                1,
                route,
                json!({"variant": "high"}),
                "review".into(),
                None,
                json!([]),
                None,
                route_metadata_json(
                    Some(metadata.to_string()),
                    route,
                    Some(route),
                    Some("panel-decision-audit"),
                    crate::routing_cooldown::DecisionSurface::Legacy,
                    None,
                ),
            )
            .unwrap();
        runtime
            .store
            .transition_llm_attempt(
                &prepared.attempt_id,
                prefrontal_core::consult::AttemptTrigger::SendAcknowledged,
                now,
            )
            .unwrap();
        let sent = runtime
            .store
            .get_llm_attempt(&prepared.attempt_id)
            .unwrap()
            .unwrap();
        let reset = now + 3 * 24 * 60 * 60_000;
        let error = json!({"class":"transient","status":429,"provider_code":"account_limit_exhausted",
            "account_ref":"meta-account","resets_at_ms":reset,"message":"subscription usage limit reached"});
        assert!(
            runtime
                .campaign
                .schedule_account_limited_consult_episode(
                    runtime.owned_campaign_ports(),
                    &sent,
                    &error,
                    now
                )
                .await
        );

        let settled = runtime
            .store
            .get_llm_attempt(&sent.attempt_id)
            .unwrap()
            .unwrap();
        let recorded: Value = serde_json::from_str(settled.error_json.as_deref().unwrap()).unwrap();
        assert_eq!(recorded["code"], "account_limit_exhausted", "{recorded}");
        assert_eq!(
            recorded["routingWait"]["provider_resets_at_ms"], reset,
            "the provider's reset stays as evidence: {recorded}"
        );
        assert!(
            recorded["routingWait"]["retry_at"].as_i64().unwrap()
                <= now + crate::routing_wait::ACCOUNT_WAIT_RECHECK_MS,
            "the next check comes within 15 minutes, not at the reset: {recorded}"
        );

        assert_eq!(
            runtime
                .campaign
                .report_consult_route_outcomes(runtime.campaign_ports(), now)
                .await,
            1
        );
        assert_eq!(
            *recorder.outcome_calls.lock().unwrap(),
            vec![(
                "panel-decision-audit".to_string(),
                RouteOutcome::Interrupted,
                Some("account_limit_exhausted".to_string())
            )],
            "an exhausted account stays neutral for model health"
        );
        assert_eq!(
            *recorder.provider_outcome_calls.lock().unwrap(),
            vec![(
                "panel-decision-audit".to_string(),
                crate::routing_wire::ProviderOutcome {
                    account_ref: "meta-account".into(),
                    credential_id: None,
                    resets_at_ms: Some(reset),
                    credential_refusal: None,
                    ..Default::default()
                }
            )],
            "the report carries the account and the provider's reset"
        );
        assert_eq!(
            *recorder.seat_outcome_calls.lock().unwrap(),
            vec![(
                "panel-decision-audit".to_string(),
                crate::routing_cooldown::SeatRoute {
                    route_key: route.into(),
                    variant: Some("high".into()),
                }
            )],
            "the report names the seat's own route on the shared panel decision"
        );
    }

    // The account-limit path settles the run and prepares its new episode in separate
    // writes. When the run cannot be settled, the path must not claim it: it used to
    // answer `true` anyway, so the harvest stopped and the run stayed unsettled with no
    // replacement. It now answers `false` and the ordinary terminal handling runs.
    #[tokio::test]
    async fn account_limit_episode_does_not_claim_a_run_it_could_not_settle() {
        let recorder = Arc::new(FakeRouteCooldownRecorder::default());
        let runtime = runtime_with_cooldown_recorder(recorder.clone());
        let consult = create_runtime_consult(&runtime, "ct-limit-settle-fault", &[]);
        let conn = rusqlite::Connection::open(&runtime.core_ctx.sqlite_path).unwrap();
        conn.execute(
            "UPDATE consult SET phase='fanout',round=0,fire_state='committed' WHERE consult_id=?1",
            [&consult.consult_id],
        )
        .unwrap();
        let consult = runtime
            .store
            .get_consult(&consult.consult_id)
            .unwrap()
            .unwrap();
        let prepared = runtime
            .campaign
            .prepare_consult_attempt(
                runtime.owned_campaign_ports(),
                &consult,
                ConsultPhase::Fanout,
                0,
                "seat-0",
                1,
                "kimi-for-coding/k2",
                json!({}),
                "review".into(),
                None,
                json!([]),
                None,
                None,
            )
            .unwrap();
        let now = prepared.next_action_at;
        runtime
            .store
            .transition_llm_attempt(
                &prepared.attempt_id,
                prefrontal_core::consult::AttemptTrigger::SendAcknowledged,
                now,
            )
            .unwrap();
        let sent = runtime
            .store
            .get_llm_attempt(&prepared.attempt_id)
            .unwrap()
            .unwrap();
        // Entering cancellation is the second of the settling writes; the first, which
        // records the account-limit evidence, still lands.
        conn.execute_batch(&format!(
            "CREATE TRIGGER fault_begin_canceling BEFORE UPDATE OF state ON llm_attempt \
             WHEN OLD.attempt_id = '{}' AND NEW.state = 'canceling' \
             BEGIN SELECT RAISE(ABORT, 'injected begin_canceling fault'); END;",
            sent.attempt_id
        ))
        .unwrap();
        let error = json!({"class":"transient","status":403,"provider_code":"account_limit_exhausted","account_ref":"kimi-account","limit_window":"seven_day","message":"weekly usage limit exhausted"});

        assert!(
            !runtime
                .campaign
                .schedule_account_limited_consult_episode(
                    runtime.owned_campaign_ports(),
                    &sent,
                    &error,
                    now
                )
                .await,
            "an unsettled run is not taken"
        );

        let replacement_id = format!("{}-grace-replacement-1", sent.attempt_id);
        assert_eq!(
            runtime.store.get_llm_attempt(&replacement_id).unwrap(),
            None,
            "no replacement episode without a settled predecessor"
        );
        let stored = runtime
            .store
            .get_llm_attempt(&sent.attempt_id)
            .unwrap()
            .unwrap();
        assert_eq!(
            stored.state,
            LlmAttemptState::Sent,
            "the run is left for the ordinary terminal handling"
        );
    }

    /// A runner refusal is permanent by its code alone: every code the runner contract does
    /// not list as retryable, including a bare `open_failed` and codes this build does not
    /// know, and none of the retryable or account-wait codes. Errors that are not runner
    /// refusals keep the backoff.
    #[test]
    fn only_permanent_admission_refusals_skip_the_send_backoff() {
        use crate::llm_runner_consumer::{is_permanent_send_refusal, LlmRunnerConsumerError};
        let module = |code: &str, message: &str| LlmRunnerConsumerError::Module {
            method: "session.send".into(),
            code: code.into(),
            message: message.into(),
            detail: None,
        };
        for (code, message, permanent) in [
            (
                "variant_unsupported",
                "open failed: run resolution failed: variant 'max' is not defined",
                true,
            ),
            ("invalid_params", "unknown field `auth`", true),
            ("config", "model is required", true),
            (
                "send_id_reuse",
                "send id reused with a different request",
                true,
            ),
            (
                "open_failed",
                "open failed: replay failed: wal read error",
                true,
            ),
            ("session_held", "session 's' held by a live writer", true),
            ("budget_denied", "budget denied", true),
            (
                "credentials_unavailable",
                "the vault credential listing has not loaded yet",
                true,
            ),
            ("transient", "vault transport unavailable", false),
            ("session_released", "session released", false),
            ("fetch_unavailable", "fetch unavailable", false),
            ("account_selection_refused", "no account", false),
            ("module_reloading", "module endpoint is reloading", false),
        ] {
            assert_eq!(
                is_permanent_send_refusal(&module(code, message)),
                permanent,
                "{code}: {message}"
            );
        }
        // A daemon route refusal is the transport's, whatever its code.
        assert!(!is_permanent_send_refusal(
            &LlmRunnerConsumerError::Module {
                method: "route.open".into(),
                code: "open_failed".into(),
                message: "route refused".into(),
                detail: None,
            }
        ));
        assert!(!is_permanent_send_refusal(
            &LlmRunnerConsumerError::Message("session.send timed out".into())
        ));
    }

    #[tokio::test]
    async fn invalid_classify_reply_retries_and_a_valid_retry_lands_the_real_class() {
        let recorder = Arc::new(FakeRouteCooldownRecorder::default());
        let runtime = runtime_with_cooldown_recorder(recorder.clone());
        let consult = create_runtime_consult(&runtime, "ct-classify-retry", &[]);
        let first = runtime
            .campaign
            .prepare_consult_attempt(
                runtime.owned_campaign_ports(),
                &consult,
                ConsultPhase::Classify,
                -1,
                "",
                1,
                "mock/one",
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
                &first.attempt_id,
                prefrontal_core::consult::AttemptTrigger::SendAcknowledged,
                10,
            )
            .unwrap();
        // A realistic failure shape: the model correctly detects a campaign but
        // invents vocabulary (class outside the enum, iq_floor on a 0-120 scale,
        // prose diversity), so the plan fails validation.
        let invalid = json!({
            "schema": 1,
            "route": "campaign",
            "class": "systems_performance_optimization",
            "evidence_mode": "shared",
            "execution_mode": "vocabulary-restricted",
            "panel_spec": { "size": 5, "iq_floor": 120, "diversity": ["prose"], "class": "x" },
            "gather": ["not", "a", "bool"]
        })
        .to_string();
        let harvested = runtime
            .campaign
            .harvest_classify_reply(
                runtime.campaign_ports(),
                &first,
                Some(invalid.as_str()),
                true,
                11,
            )
            .await;
        assert!(matches!(harvested, ClassifyHarvest::Settled(true)));
        // Invalid harvest itself must settle the attempt failed. Banking a default
        // here would permanently block the retry below, because classify_attempt is
        // first-write-wins per consult.
        let first_settled = runtime
            .store
            .get_llm_attempt(&first.attempt_id)
            .unwrap()
            .unwrap();
        assert_eq!(first_settled.state, LlmAttemptState::Failed);
        let snapshot = runtime
            .store
            .get_consult_snapshot(&consult.consult_id)
            .unwrap()
            .unwrap();
        assert!(snapshot.plan_view.is_none());

        // A VALID reply on the rerouted attempt 2 must land the real classification.
        *recorder.select_result.lock().unwrap() =
            Some(Ok(crate::routing_cooldown::RouteSelectResult {
                decision_surface: crate::routing_cooldown::DecisionSurface::Legacy,
                selected: crate::routing_cooldown::SelectedRoute {
                    model: Value::Null,
                    route_key: "mock/two".into(),
                    capacity_key: "mock".into(),
                    prompt_params: json!({}),
                },
                decision_id: "route-2".into(),
            }));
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
        let second = runtime
            .store
            .get_consult_snapshot(&consult.consult_id)
            .unwrap()
            .unwrap()
            .attempts
            .into_iter()
            .find(|attempt| attempt.phase == ConsultPhase::Classify && attempt.attempt_n == 2)
            .unwrap();
        assert_ne!(second.attempt_id, first.attempt_id);
        assert_eq!(
            frozen_attempt_route_key(&second).as_deref(),
            Some("mock/two"),
            "attempt 2 must reroute rather than reuse the invalid attempt's route"
        );
        runtime
            .store
            .transition_llm_attempt(
                &second.attempt_id,
                prefrontal_core::consult::AttemptTrigger::SendAcknowledged,
                13,
            )
            .unwrap();
        let valid = json!({
            "schema": 1,
            "route": "verdict",
            "class": "AUDIT",
            "evidence_mode": "shared",
            "execution_mode": "vocabulary-restricted",
            "panel_spec": { "size": 3, "iq_floor": 70, "diversity": "family", "class": "AUDIT" },
            "gather": true
        })
        .to_string();
        let harvested = runtime
            .campaign
            .harvest_classify_reply(
                runtime.campaign_ports(),
                &second,
                Some(valid.as_str()),
                true,
                14,
            )
            .await;
        assert!(matches!(harvested, ClassifyHarvest::Settled(true)));
        let outcome = runtime
            .store
            .get_consult_snapshot(&consult.consult_id)
            .unwrap()
            .unwrap()
            .plan_view
            .unwrap();
        assert!(!outcome.classifier_default_applied());
        assert!(serde_json::to_string(outcome.requested_plan())
            .as_deref()
            .unwrap_or_default()
            .contains("\"AUDIT\""));
    }

    #[tokio::test]
    async fn classifier_harvest_normalizes_class_before_qualification_and_roster_lookup() {
        use prefrontal_campaign::consult::runtime::normalized_panel_class;
        let rt = runtime();
        let consult = create_runtime_consult(&rt, "ct-classify-padded-audit", &[]);
        let attempt = rt
            .campaign
            .prepare_consult_attempt(
                rt.owned_campaign_ports(),
                &consult,
                ConsultPhase::Classify,
                -1,
                "",
                1,
                "mock/one",
                json!({}),
                "classify".into(),
                None,
                json!([]),
                None,
                None,
            )
            .unwrap();
        rt.store
            .transition_llm_attempt(
                &attempt.attempt_id,
                prefrontal_core::consult::AttemptTrigger::SendAcknowledged,
                10,
            )
            .unwrap();
        let reply = json!({
            "schema": 1,
            "route": "verdict",
            "class": " audit ",
            "evidence_mode": "shared",
            "execution_mode": "vocabulary-restricted",
            "panel_spec": {},
            "gather": true,
        })
        .to_string();
        let harvest = rt
            .campaign
            .harvest_classify_reply(rt.campaign_ports(), &attempt, Some(&reply), true, 11)
            .await;
        assert!(matches!(harvest, ClassifyHarvest::Settled(true)));
        let snapshot = rt
            .store
            .get_consult_snapshot(&consult.consult_id)
            .unwrap()
            .unwrap();
        let view = snapshot.plan_view.as_ref().unwrap();
        assert_eq!(view.requested_plan()["class"], "AUDIT");
        assert_eq!(view.consult_class(), ConsultClass::Audit);
        let envelope: Value =
            serde_json::from_str(&qualify_executable_plan(&snapshot).unwrap()).unwrap();
        let executed = &envelope["executedPlan"];
        let class = executed["class"].as_str().unwrap();
        assert_eq!(ConsultClass::parse_alias(class), Some(ConsultClass::Audit));
        assert_eq!(normalized_panel_class(class), "AUDIT");
        assert_eq!(executed["panel_spec"]["class"], "AUDIT");
        assert_eq!(executed["panel_spec"]["size"], 5);
    }

    #[tokio::test]
    async fn classify_exhaustion_applies_conservative_default_after_three_attempts() {
        let (runtime, recorder) = runtime_with_seated_panel(&[
            ("mock/a", Some(1_000_000)),
            ("mock/b", Some(1_000_000)),
            ("mock/c", Some(1_000_000)),
        ]);
        let consult = create_runtime_consult(&runtime, "ct-classify-exhaust", &[]);
        let current = drive_failed_consult_through_route_retries(
            &runtime,
            &recorder,
            &consult.consult_id,
            ConsultPhase::Classify,
            runtime
                .campaign
                .prepare_consult_attempt(
                    runtime.owned_campaign_ports(),
                    &consult,
                    ConsultPhase::Classify,
                    -1,
                    "",
                    1,
                    "mock/one",
                    json!({}),
                    "classify".into(),
                    None,
                    Value::Array(Vec::new()),
                    None,
                    None,
                )
                .unwrap(),
        )
        .await;
        runtime
            .store
            .fail_llm_attempt_send(&current.attempt_id, "{}", 20)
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
        let snapshot = runtime
            .store
            .get_consult_snapshot(&consult.consult_id)
            .unwrap()
            .unwrap();
        assert!(snapshot.plan_view.unwrap().classifier_default_applied());
        assert_eq!(snapshot.consult.phase, LifecyclePhase::Gather);
    }

    #[test]
    fn terminal_harvesters_accept_output() {
        let plan = parse_consult_json(CONSERVATIVE_REQUESTED_PLAN_JSON).unwrap();
        assert!(validate_classified_plan(&plan));
        let verdict = parse_consult_json(
            "```json\n{\"verdict_status\":\"final\",\"based_on\":0,\"claims\":[],\"residual_gaps\":[],\"narrative\":\"ok\"}\n```",
        )
        .unwrap();
        assert!(validate_member_verdict(&verdict));
        assert!(!validate_member_verdict(&json!({"claims": []})));
    }

    // Policy width and panel of one. These tests seat panels through routing's
    // real class-policy selector: the fake recorder runs
    // `crate::routing_wire::select_panel` over the facts below with each
    // class's built-in policy. Core asks for automatic selection
    // (`selection: "n_pick"`) without a size, and the fake fills in size 1 the
    // way routing's request adapter does. If routing ignored the class policy
    // and used that requested size and its older IQ-then-cost ordering, every
    // panel here would get one seat, and explain would seat the highest-IQ
    // model instead of the cheapest one that clears its bar, so these tests
    // would fail.

    /// A permanent provider error that is neither a provider refusal nor an
    /// output exhaustion. Fanout reseats a slot that dies this way only when
    /// the class always replaces dead members (audit, diagnose) or the consult
    /// is a panel of one.
    const POLICY_WIDTH_PERMANENT_DEATH: &str =
        r#"{"code":"confirmed_terminal_no_output","provider":{"class":"permanent","status":403}}"#;

    /// One model per family, all within a few ELO points so each clears an
    /// 80-floor demand bar. The top-ELO model `pw/m0` is also the most
    /// expensive, so a cost-ranked seat and an IQ-ranked seat differ.
    fn policy_width_facts(families: usize) -> Vec<crate::routing_test_fixtures::ModelFact> {
        let seed = crate::runtime_tests::consult_worktree::consult::panel_test_fact();
        (0..families)
            .map(|index| {
                let mut fact = seed.clone();
                fact.provider_id = "pw".into();
                fact.model_id = format!("m{index}");
                fact.variant = None;
                fact.prompt_defaults = None;
                fact.family = Some(format!("family-{index}"));
                fact.context_window = Some(1_000_000.0);
                fact.max_output_tokens = Some(64_000);
                fact.scores.elo = 1900.0 - index as f64;
                fact.cost_per_m_tok_out = Some(if index == 0 { 30.0 } else { index as f64 });
                fact
            })
            .collect()
    }

    /// Seat round 0 of a consult whose classifier asked for `classifier_size`
    /// seats, over `families` eligible single-model families. Returns whether
    /// the consult entered fanout.
    async fn seat_policy_width_consult(
        id: &str,
        class: &str,
        classifier_size: usize,
        families: usize,
    ) -> (Arc<ManagerRuntime>, Arc<FakeRouteCooldownRecorder>, bool) {
        let recorder = Arc::new(FakeRouteCooldownRecorder::default());
        *recorder.live_panel_facts.lock().unwrap() = Some(policy_width_facts(families));
        let runtime = runtime_with_cooldown_recorder(recorder.clone());
        runtime.campaign.consult.use_manual_drives_for_test();
        let snapshot = seed_panel_snapshot(&runtime, id, class, classifier_size);
        let entered = runtime
            .campaign
            .select_and_enter_fanout(runtime.owned_campaign_ports(), &snapshot)
            .await
            .unwrap();
        (runtime, recorder, entered)
    }

    fn policy_width_round_zero(runtime: &ManagerRuntime, id: &str) -> PanelRoundRecord {
        runtime
            .store
            .list_panel_rounds(id)
            .unwrap()
            .into_iter()
            .find(|round| round.round == 0)
            .unwrap()
    }

    fn policy_width_seats(runtime: &ManagerRuntime, id: &str) -> Vec<String> {
        serde_json::from_str::<Vec<Option<PanelMember>>>(
            &policy_width_round_zero(runtime, id).panel_json,
        )
        .unwrap()
        .into_iter()
        .flatten()
        .map(|member| member.route_key)
        .collect()
    }

    fn policy_width_meta(runtime: &ManagerRuntime, id: &str) -> Value {
        serde_json::from_str(
            policy_width_round_zero(runtime, id)
                .selection_meta_json
                .as_deref()
                .unwrap(),
        )
        .unwrap()
    }

    fn policy_width_live_fanout(snapshot: &ConsultSnapshot) -> Vec<LlmAttemptRecord> {
        snapshot
            .attempts
            .iter()
            .filter(|attempt| attempt.phase == ConsultPhase::Fanout)
            .filter(|attempt| {
                matches!(
                    attempt.state,
                    LlmAttemptState::Prepared | LlmAttemptState::Sent
                )
            })
            .cloned()
            .collect()
    }

    fn policy_width_replacements(snapshot: &ConsultSnapshot) -> Vec<Value> {
        snapshot
            .attempts
            .iter()
            .filter(|attempt| attempt.phase == ConsultPhase::Fanout)
            .filter_map(|attempt| attempt.registry_context_json.as_deref())
            .filter_map(|raw| serde_json::from_str::<Value>(raw).ok())
            .filter(|context| context["replaces_subject"].is_string())
            .collect()
    }

    /// Prepare every seat's first send if none exists yet, kill the live send
    /// of each slot in `slots` with [`POLICY_WIDTH_PERMANENT_DEATH`], and drive
    /// fanout once so it reacts to the deaths.
    async fn kill_policy_width_slots(runtime: &ManagerRuntime, id: &str, slots: &[usize]) {
        let snapshot = runtime.store.get_consult_snapshot(id).unwrap().unwrap();
        if !snapshot
            .attempts
            .iter()
            .any(|attempt| attempt.phase == ConsultPhase::Fanout)
        {
            let reads = runtime.store.panel_round_history_reads_for_test();
            assert!(!runtime
                .campaign
                .drive_consult_fanout(Arc::new(runtime.clone()).owned_campaign_ports(), &snapshot)
                .await
                .unwrap());
            assert_eq!(
                runtime.store.panel_round_history_reads_for_test() - reads,
                1,
                "round zero reads the panel history only once"
            );
        }
        let snapshot = runtime.store.get_consult_snapshot(id).unwrap().unwrap();
        let live = policy_width_live_fanout(&snapshot);
        let conn = rusqlite::Connection::open(&runtime.core_ctx.sqlite_path).unwrap();
        for slot in slots {
            let attempt = live
                .iter()
                .find(|attempt| attempt.subject_key.starts_with(&format!("slot{slot}:")))
                .unwrap_or_else(|| panic!("slot {slot} has no live send: {live:?}"));
            conn.execute(
                "UPDATE llm_attempt SET state='failed',error_json=?2 WHERE attempt_id=?1",
                rusqlite::params![attempt.attempt_id, POLICY_WIDTH_PERMANENT_DEATH],
            )
            .unwrap();
        }
        drop(conn);
        let snapshot = runtime.store.get_consult_snapshot(id).unwrap().unwrap();
        runtime
            .campaign
            .drive_consult_fanout(Arc::new(runtime.clone()).owned_campaign_ports(), &snapshot)
            .await
            .unwrap();
    }

    fn reply_policy_width_seat(runtime: &ManagerRuntime, attempt: &LlmAttemptRecord) {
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
                    "member_id": attempt.subject_key, "round": 0, "verdict_status": "final",
                    "based_on": "P0", "basis_watermark": 0, "claims": [], "residual_gaps": [],
                    "narrative": format!("{} reviewed the request.", attempt.subject_key),
                })
                .to_string(),
                "[]",
                now_ms(),
            )
            .unwrap();
    }

    /// The result header of a consult terminalized without a synthesis. The
    /// output file carries that result as its raw JSON dump.
    fn policy_width_terminal_header(runtime: &ManagerRuntime, id: &str) -> Value {
        let output = std::fs::read_to_string(runtime.core_ctx.project_root.join(format!(
            ".cortexkit/prefrontal/task-outputs/consult-{id}.md"
        )))
        .unwrap();
        let start = output
            .find("```json\n")
            .unwrap_or_else(|| panic!("no JSON result: {output}"))
            + "```json\n".len();
        let end = start + output[start..].find("\n```").unwrap();
        serde_json::from_str::<Value>(&output[start..end]).unwrap()["header"].clone()
    }

    #[tokio::test]
    async fn policy_width_three_over_classifier_one_does_not_replace_as_a_panel_of_one() {
        let id = "ct-width-three-classifier-one";
        let (runtime, recorder, entered) =
            seat_policy_width_consult(id, "DESIGN_REVIEW", 1, 4).await;
        assert!(entered);
        assert_eq!(policy_width_seats(&runtime, id).len(), 3);
        let meta = policy_width_meta(&runtime, id);
        assert_eq!(
            (meta["class"].clone(), meta["width"].clone()),
            (json!("design_review"), json!(3))
        );
        let snapshot = runtime.store.get_consult_snapshot(id).unwrap().unwrap();
        assert!(
            snapshot.plan_view.as_ref().unwrap().frozen_panel_of_one(),
            "the stored request still asks for one seat"
        );
        assert!(
            !frozen_panel_of_one(&snapshot, Some(&policy_width_round_zero(&runtime, id))).unwrap()
        );

        // design_review reseats a slot after a permanent provider error only
        // when the consult is a panel of one.
        kill_policy_width_slots(&runtime, id, &[0]).await;
        let snapshot = runtime.store.get_consult_snapshot(id).unwrap().unwrap();
        assert_eq!(policy_width_replacements(&snapshot), Vec::<Value>::new());
        assert_eq!(policy_width_live_fanout(&snapshot).len(), 2);

        kill_policy_width_slots(&runtime, id, &[1, 2]).await;
        let snapshot = runtime.store.get_consult_snapshot(id).unwrap().unwrap();
        assert_eq!(
            snapshot.consult.terminal_reason.as_deref(),
            Some("panel_exhausted")
        );
        let header = policy_width_terminal_header(&runtime, id);
        assert_eq!(header["panel_of_1"], false, "{header}");
        assert_eq!(header["not_corroborated"], true, "{header}");
        assert_eq!(recorder.panel_select_calls.lock().unwrap().len(), 1);
    }

    #[tokio::test]
    async fn policy_width_three_over_classifier_one_synthesizes_as_a_panel_of_three() {
        let id = "ct-width-three-synthesis";
        let (runtime, _, entered) = seat_policy_width_consult(id, "DESIGN_REVIEW", 1, 4).await;
        assert!(entered);
        let snapshot = runtime.store.get_consult_snapshot(id).unwrap().unwrap();
        assert!(!runtime
            .campaign
            .drive_consult_fanout(runtime.owned_campaign_ports(), &snapshot)
            .await
            .unwrap());
        let snapshot = runtime.store.get_consult_snapshot(id).unwrap().unwrap();
        let live = policy_width_live_fanout(&snapshot);
        assert_eq!(live.len(), 3);
        for attempt in &live {
            reply_policy_width_seat(&runtime, attempt);
        }
        let snapshot = runtime.store.get_consult_snapshot(id).unwrap().unwrap();
        assert!(runtime
            .campaign
            .drive_consult_fanout(runtime.owned_campaign_ports(), &snapshot)
            .await
            .unwrap());
        let snapshot = runtime.store.get_consult_snapshot(id).unwrap().unwrap();
        assert_eq!(snapshot.consult.phase, LifecyclePhase::Synthesize);
        // A panel of three is synthesized by an aggregator model; a panel of
        // one would instead bank its single member's narrative as the result.
        assert!(!runtime
            .campaign
            .drive_consult_synthesize(runtime.owned_campaign_ports(), &snapshot)
            .await
            .unwrap());
        let snapshot = runtime.store.get_consult_snapshot(id).unwrap().unwrap();
        assert!(snapshot.synthesis_result.is_none());
        let aggregator = snapshot
            .attempts
            .iter()
            .find(|attempt| attempt.phase == ConsultPhase::Synthesize)
            .unwrap();
        let mechanical: Value =
            serde_json::from_str(aggregator.registry_context_json.as_deref().unwrap()).unwrap();
        assert_eq!(mechanical["header"]["panel_of_1"], false);
    }

    #[tokio::test]
    async fn policy_width_one_over_classifier_five_replaces_and_passes_through_as_a_panel_of_one() {
        let id = "ct-width-one-classifier-five";
        let (runtime, _, entered) = seat_policy_width_consult(id, "EXPLAIN", 5, 3).await;
        assert!(entered);
        // Explain's policy is the single cheapest model that clears its bar.
        assert_eq!(policy_width_seats(&runtime, id), ["pw/m1"]);
        let meta = policy_width_meta(&runtime, id);
        assert_eq!(
            (meta["class"].clone(), meta["width"].clone()),
            (json!("explain"), json!(1))
        );
        let snapshot = runtime.store.get_consult_snapshot(id).unwrap().unwrap();
        assert!(
            !snapshot.plan_view.as_ref().unwrap().frozen_panel_of_one(),
            "the stored request still asks for five seats"
        );
        assert!(
            frozen_panel_of_one(&snapshot, Some(&policy_width_round_zero(&runtime, id))).unwrap()
        );

        kill_policy_width_slots(&runtime, id, &[0]).await;
        let snapshot = runtime.store.get_consult_snapshot(id).unwrap().unwrap();
        let replacements = policy_width_replacements(&snapshot);
        assert_eq!(
            replacements.len(),
            1,
            "a panel of one reseats its dead member"
        );
        assert_eq!(replacements[0]["replaces_subject"], "slot0:pw/m1");
        let live = policy_width_live_fanout(&snapshot);
        assert_eq!(live.len(), 1);
        reply_policy_width_seat(&runtime, &live[0]);
        let snapshot = runtime.store.get_consult_snapshot(id).unwrap().unwrap();
        assert!(runtime
            .campaign
            .drive_consult_fanout(runtime.owned_campaign_ports(), &snapshot)
            .await
            .unwrap());
        let snapshot = runtime.store.get_consult_snapshot(id).unwrap().unwrap();
        assert_eq!(snapshot.consult.phase, LifecyclePhase::Synthesize);
        assert!(runtime
            .campaign
            .drive_consult_synthesize(runtime.owned_campaign_ports(), &snapshot)
            .await
            .unwrap());
        let snapshot = runtime.store.get_consult_snapshot(id).unwrap().unwrap();
        let result: Value =
            serde_json::from_str(&snapshot.synthesis_result.as_ref().unwrap().result_json).unwrap();
        assert_eq!(result["label"], "panel_of_1");
        assert_eq!(result["header"]["panel_of_1"], true);
        assert!(!snapshot
            .attempts
            .iter()
            .any(|attempt| attempt.phase == ConsultPhase::Synthesize));
    }

    #[tokio::test]
    async fn policy_width_later_round_reuses_history_for_replacement_and_exclusions() {
        for (width, requested, expected) in [
            (Some(1), 5, "mock/fresh"),
            (Some(3), 1, "mock/dead"),
            (None, 1, "mock/fresh"),
        ] {
            let rt = runtime_with_cooldown_recorder(Arc::new(FakeRouteCooldownRecorder::default()));
            rt.campaign.consult.use_manual_drives_for_test();
            let id = "ct-policy-width-later-round";
            let consult = create_runtime_consult(&rt, id, &[]);
            rt.store
                .record_executable_plan(
                    id,
                    consult.phase_epoch,
                    &json!({
                        "schema":1,"class":"EXPLAIN","evidence_mode":"independent",
                        "execution_mode":"vocabulary-restricted","gather":false,
                        "panel_spec":{"size":requested,"diversity":"family","class":"EXPLAIN"}
                    })
                    .to_string(),
                    now_ms(),
                )
                .unwrap();
            let dead = json!({"routeKey":"mock/dead","family":"dead","promptParams":{}});
            let consumed = json!({"routeKey":"mock/consumed","family":"used","promptParams":{}});
            let fresh = json!({"routeKey":"mock/fresh","family":"fresh","promptParams":{}});
            let panel = PanelRoundInput {
                consult_id: id.into(),
                round: 0,
                panel_json: json!([dead, consumed]).to_string(),
                runner_up_json: json!([consumed, fresh]).to_string(),
                admission_snapshot_ref: "test-panel".into(),
                shortfall_json: None,
                selection_meta_json: width.map(|width| json!({"width":width}).to_string()),
            };
            rt.store
                .enter_fanout(
                    ConsultPhase::Classify,
                    consult.phase_epoch,
                    &panel,
                    now_ms(),
                )
                .unwrap();
            rt.store
                .prepare_llm_attempt(
                    &PrepareLlmAttemptInput {
                        attempt_id: format!("{id}-dead"),
                        consult_id: id.into(),
                        phase: ConsultPhase::Fanout,
                        round: 0,
                        subject_key: "slot0:mock/dead".into(),
                        attempt_n: 1,
                        input_evidence_watermark: 0,
                        send_payload_json: "{}".into(),
                        payload_digest: payload_digest("{}").unwrap(),
                        registry_context_json: Some(json!({"slot":0,"member":dead}).to_string()),
                        session_id: format!("{id}-session"),
                        send_id: format!("{id}-send"),
                        next_action_at: now_ms(),
                    },
                    now_ms(),
                )
                .unwrap();
            let conn = rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap();
            conn.execute(
                "UPDATE llm_attempt SET state='failed',error_json=?2 WHERE attempt_id=?1",
                rusqlite::params![format!("{id}-dead"), POLICY_WIDTH_PERMANENT_DEATH],
            )
            .unwrap();
            let round_zero = rt.store.get_consult(id).unwrap().unwrap();
            rt.store
                .enter_merge(
                    ConsultPhase::Fanout,
                    round_zero.phase_epoch,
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
            let merge = rt.store.get_consult(id).unwrap().unwrap();
            rt.store
                .enter_fanout(
                    ConsultPhase::Merge,
                    merge.phase_epoch,
                    &PanelRoundInput {
                        round: 1,
                        panel_json: json!([dead]).to_string(),
                        selection_meta_json: None,
                        ..panel
                    },
                    now_ms(),
                )
                .unwrap();

            let snapshot = rt.store.get_consult_snapshot(id).unwrap().unwrap();
            let reads = rt.store.panel_round_history_reads_for_test();
            rt.campaign
                .consult_runtime_drive_consult_fanout(rt.owned_campaign_ports(), &snapshot)
                .await
                .unwrap();
            assert_eq!(
                rt.store.panel_round_history_reads_for_test() - reads,
                1,
                "width {width:?}"
            );
            let snapshot = rt.store.get_consult_snapshot(id).unwrap().unwrap();
            let route = format!("slot0:{expected}");
            assert!(
                snapshot
                    .attempts
                    .iter()
                    .any(|attempt| attempt.round == 1 && attempt.subject_key == route),
                "width {width:?}: {:?}",
                snapshot.attempts
            );
            assert!(!snapshot
                .attempts
                .iter()
                .any(|attempt| attempt.subject_key == "slot0:mock/consumed"));
        }
    }

    #[tokio::test]
    async fn policy_width_one_over_classifier_five_reports_an_uncontested_panel_of_one() {
        let id = "ct-width-one-header";
        let (runtime, _, entered) = seat_policy_width_consult(id, "EXPLAIN", 5, 1).await;
        assert!(entered);
        kill_policy_width_slots(&runtime, id, &[0]).await;
        let snapshot = runtime.store.get_consult_snapshot(id).unwrap().unwrap();
        assert_eq!(
            snapshot.consult.terminal_reason.as_deref(),
            Some("member_died")
        );
        let header = policy_width_terminal_header(&runtime, id);
        assert_eq!(header["panel_of_1"], true, "{header}");
        assert_eq!(header["not_corroborated"], false, "{header}");
    }

    #[tokio::test]
    async fn audit_width_three_over_classifier_five_proceeds_on_three_families() {
        let id = "ct-audit-width-three";
        let (runtime, recorder, entered) = seat_policy_width_consult(id, "AUDIT", 5, 4).await;
        assert!(entered);
        let snapshot = runtime.store.get_consult_snapshot(id).unwrap().unwrap();
        assert_eq!(snapshot.consult.phase, LifecyclePhase::Fanout);
        assert!(snapshot.consult.terminal_reason.is_none());
        assert_eq!(policy_width_seats(&runtime, id).len(), 3);
        assert!(policy_width_round_zero(&runtime, id)
            .shortfall_json
            .is_none());
        assert_eq!(policy_width_meta(&runtime, id)["width"], 3);
        // Core sends no classifier size: routing's policy alone sets the width.
        assert!(recorder.panel_select_calls.lock().unwrap()[0]
            .panel_spec
            .get("size")
            .is_none());
    }

    #[tokio::test]
    async fn audit_width_three_with_one_eligible_family_refuses_panel_unavailable() {
        let id = "ct-audit-width-three-one-family";
        let (runtime, _, entered) = seat_policy_width_consult(id, "AUDIT", 1, 1).await;
        assert!(!entered);
        let snapshot = runtime.store.get_consult_snapshot(id).unwrap().unwrap();
        assert_eq!(
            snapshot.consult.terminal_reason.as_deref(),
            Some("panel_unavailable")
        );
        assert!(snapshot.attempts.is_empty());
        let round_zero = policy_width_round_zero(&runtime, id);
        let shortfall: Value =
            serde_json::from_str(round_zero.shortfall_json.as_deref().unwrap()).unwrap();
        assert_eq!(shortfall["code"], "diversity_unmeetable");
        assert_eq!(policy_width_meta(&runtime, id)["width"], 3);
        let output = std::fs::read_to_string(runtime.core_ctx.project_root.join(format!(
            ".cortexkit/prefrontal/task-outputs/consult-{id}.md"
        )))
        .unwrap();
        assert!(
            output.contains("requested 3, seated 1: diversity_unmeetable"),
            "{output}"
        );
    }

    #[tokio::test]
    async fn stored_width_three_round_zero_replays_over_classifier_one_without_routing() {
        // No panel result is configured: any route.select_panel call errors.
        let recorder = Arc::new(FakeRouteCooldownRecorder::default());
        let runtime = runtime_with_cooldown_recorder(recorder.clone());
        let id = "ct-width-three-replay";
        seed_panel_snapshot(&runtime, id, "AUDIT", 1);
        let seats = (0..3)
            .map(|slot| json!({"routeKey": format!("pw/m{slot}"), "promptParams": {}, "family": format!("family-{slot}")}))
            .collect::<Vec<_>>();
        let panel = PanelRoundInput {
            consult_id: id.into(), round: 0, panel_json: json!(seats).to_string(), runner_up_json: "[]".into(),
            admission_snapshot_ref: "stored-width-three".into(), shortfall_json: None,
            selection_meta_json: Some(json!({"selection": "class_policy", "class": "audit", "topK": 2, "extra": 1, "width": 3}).to_string()),
        };
        assert!(matches!(
            runtime
                .store
                .record_panel_selection(ConsultPhase::Gather, 1, &panel, now_ms())
                .unwrap(),
            FenceOutcome::Applied(_)
        ));
        let snapshot = runtime.store.get_consult_snapshot(id).unwrap().unwrap();
        assert!(runtime
            .campaign
            .select_and_enter_fanout(runtime.owned_campaign_ports(), &snapshot)
            .await
            .unwrap());
        let snapshot = runtime.store.get_consult_snapshot(id).unwrap().unwrap();
        assert_eq!(snapshot.consult.phase, LifecyclePhase::Fanout);
        assert!(snapshot.consult.terminal_reason.is_none());
        assert_eq!(
            policy_width_seats(&runtime, id),
            ["pw/m0", "pw/m1", "pw/m2"]
        );
        assert!(
            recorder.panel_select_calls.lock().unwrap().is_empty(),
            "a frozen round replays without reselecting"
        );
        assert!(
            !frozen_panel_of_one(&snapshot, Some(&policy_width_round_zero(&runtime, id))).unwrap()
        );
    }

    #[tokio::test]
    async fn requested_single_seat_plan_seated_at_width_three_is_not_a_panel_of_one() {
        let id = "ct-downgraded-width-three";
        let recorder = Arc::new(FakeRouteCooldownRecorder::default());
        *recorder.live_panel_facts.lock().unwrap() = Some(policy_width_facts(4));
        let runtime = runtime_with_cooldown_recorder(recorder.clone());
        seed_panel_snapshot(&runtime, id, "EVALUATE", 1);
        // The requested and executed plans can differ. The frozen policy width,
        // not the requested single seat, decides whether replacement is allowed.
        let requested_plan = json!({
            "schema": 1, "route": "verdict", "class": "DIAGNOSE", "evidence_mode": "shared",
            "execution_mode": "vocabulary-restricted", "gather": false,
            "panel_spec": {"size": 1, "iq_floor": 100, "diversity": "family", "class": "DIAGNOSE"},
        });
        let verdict_plan: Value =
            serde_json::from_str::<Value>(&executable_panel_envelope("EVALUATE", 1)).unwrap()
                ["executedPlan"]
                .clone();
        let envelope = json!({"requestedPlan": requested_plan, "executedPlan": verdict_plan, "requestedPanelOfOne": true});
        let conn = rusqlite::Connection::open(&runtime.core_ctx.sqlite_path).unwrap();
        conn.execute(
            "UPDATE consult SET classified_plan_json=?2 WHERE consult_id=?1",
            rusqlite::params![id, envelope.to_string()],
        )
        .unwrap();
        drop(conn);
        let snapshot = runtime.store.get_consult_snapshot(id).unwrap().unwrap();
        assert!(snapshot.plan_view.as_ref().unwrap().frozen_panel_of_one());
        assert!(runtime
            .campaign
            .select_and_enter_fanout(runtime.owned_campaign_ports(), &snapshot)
            .await
            .unwrap());
        assert_eq!(policy_width_seats(&runtime, id).len(), 3);
        assert_eq!(policy_width_meta(&runtime, id)["class"], "evaluate");
        assert_eq!(policy_width_meta(&runtime, id)["width"], 3);

        // Evaluate does not reseat a slot after a permanent provider error;
        // only a panel of one would.
        kill_policy_width_slots(&runtime, id, &[0]).await;
        let snapshot = runtime.store.get_consult_snapshot(id).unwrap().unwrap();
        assert_eq!(policy_width_replacements(&snapshot), Vec::<Value>::new());
        kill_policy_width_slots(&runtime, id, &[1, 2]).await;
        let snapshot = runtime.store.get_consult_snapshot(id).unwrap().unwrap();
        assert_eq!(
            snapshot.consult.terminal_reason.as_deref(),
            Some("panel_exhausted")
        );
        let header = policy_width_terminal_header(&runtime, id);
        assert_eq!(header["panel_of_1"], false, "{header}");
        assert_eq!(header["not_corroborated"], true, "{header}");
    }

    #[tokio::test]
    async fn pre_cut_round_zero_without_width_keeps_the_envelope_panel_of_one() {
        let runtime = runtime();
        for (size, expected) in [(1, true), (3, false)] {
            let id = format!("ct-pre-cut-width-{size}");
            let snapshot = seed_panel_snapshot(&runtime, &id, "EVALUATE", size);
            let round = |selection_meta_json: Option<Value>| PanelRoundRecord {
                round: 0,
                panel_json: "[]".into(),
                runner_up_json: "[]".into(),
                admission_snapshot_ref: "pre-cut".into(),
                evidence_watermark: 0,
                shortfall_json: None,
                selection_meta_json: selection_meta_json.map(|value| value.to_string()),
            };
            // A pre-cut policy object (`mixed`, no width), no policy object at
            // all, and no seated round all fall back to the request's flag.
            for record in [
                Some(round(Some(
                    json!({"selection": "mixed", "packageTokens": 10}),
                ))),
                Some(round(None)),
                None,
            ] {
                assert_eq!(
                    frozen_panel_of_one(&snapshot, record.as_ref()).unwrap(),
                    expected,
                    "size {size}"
                );
            }
            // A record with a width decides whatever the request asked for.
            for (width, panel_of_one) in [(1, true), (3, false)] {
                let record = round(Some(json!({"selection": "class_policy", "width": width})));
                assert_eq!(
                    frozen_panel_of_one(&snapshot, Some(&record)).unwrap(),
                    panel_of_one
                );
            }
            let corrupt = round(Some(json!({"selection": "class_policy", "width": 0})));
            assert!(frozen_panel_of_one(&snapshot, Some(&corrupt)).is_err());
        }
    }

    /// A partition parent whose seeded envelope asks for `parent_size` seats,
    /// with one completed child per entry of `child_policies`. Each child seated
    /// one member under its own round-zero policy object (`None` stores no
    /// policy) and banked one verdict.
    async fn seed_policy_width_partition(
        id: &str,
        parent_size: usize,
        child_policies: &[Option<Value>],
    ) -> Arc<ManagerRuntime> {
        use prefrontal_core::consult::splitter::{
            split_partition_scope, PartitionFileInput, PartitionFileStatus, PartitionScope,
            PartitionTunables, SplitterDecision, SplitterInput,
        };
        let runtime = runtime();
        create_runtime_consult(&runtime, id, &[]);
        let paths = (0..child_policies.len())
            .map(|index| format!("src/part{index}.rs"))
            .collect::<Vec<_>>();
        let input = SplitterInput {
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
                max_partitions: child_policies.len(),
                max_files_per_partition: 1,
                max_estimated_input_tokens: 100,
            },
        };
        let SplitterDecision::Promoted(plan) = split_partition_scope(&input).unwrap() else {
            panic!("fixture must promote");
        };
        assert_eq!(plan.partitions.len(), child_policies.len());
        let conn = rusqlite::Connection::open(&runtime.core_ctx.sqlite_path).unwrap();
        let qualified = executable_panel_envelope("AUDIT", parent_size);
        conn.execute(
            "UPDATE consult SET classified_plan_json=?2 WHERE consult_id=?1",
            rusqlite::params![id, qualified],
        )
        .unwrap();
        let qualified: Value = serde_json::from_str(&qualified).unwrap();
        conn.execute("INSERT INTO classify_attempt (consult_id,plan_json,failure_json,applied_default,attempt_id,created_at) VALUES (?1,?2,NULL,0,?3,?4)",
            rusqlite::params![id, qualified["executedPlan"].to_string(), format!("classify-{id}"), now_ms()]).unwrap();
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
        let snapshot = runtime.store.get_consult_snapshot(id).unwrap().unwrap();
        let envelope =
            seeded_envelope_from_plan_view(snapshot.plan_view.as_ref().unwrap(), &plan.plan_digest)
                .unwrap();
        assert_eq!(envelope.requested_panel_of_one, parent_size == 1);
        for (partition, policy) in plan.partitions.iter().zip(child_policies) {
            let child = match runtime
                .store
                .create_partition_child(
                    &CreatePartitionChildInput {
                        parent_consult_id: id.to_string(),
                        partition_id: partition.partition_id,
                        generation: partition.generation,
                        envelope: envelope.clone(),
                    },
                    now_ms(),
                )
                .unwrap()
            {
                PartitionCreateOutcome::Created(child) => child,
                _ => panic!("fixture child must be new"),
            };
            let child_id = child.consult.consult_id.clone();
            let subject = "slot0:pw/m0";
            conn.execute("INSERT INTO panel_round (consult_id,round,panel_json,runner_up_json,admission_snapshot_ref,evidence_watermark,shortfall_json,selection_meta_json,created_at) VALUES (?1,0,?2,'[]','child-seats',0,NULL,?3,?4)",
                rusqlite::params![child_id, json!([{"routeKey": "pw/m0", "promptParams": {}, "family": "family-0"}]).to_string(),
                    policy.as_ref().map(Value::to_string), now_ms()]).unwrap();
            conn.execute("INSERT INTO llm_attempt (attempt_id,consult_id,consult_kind,phase,round,subject_key,attempt_n,phase_epoch,input_evidence_watermark,payload_digest,session_id,send_id,state,next_action_at,created_at,sent_at,settled_at) VALUES (?1,?2,'verdict','fanout',0,?3,1,0,0,'digest',?4,?5,'replied',1,1,1,1)",
                rusqlite::params![format!("{child_id}-member"), child_id, subject, format!("session-{child_id}"), format!("send-{child_id}")]).unwrap();
            conn.execute("INSERT INTO member_verdict (consult_id,round,member_key,attempt_id,verdict_json,based_on,ingest_flags_json,created_at) VALUES (?1,0,?2,?3,?4,0,'{}',1)",
                rusqlite::params![child_id, subject, format!("{child_id}-member"), json!({
                    "member_id": subject, "round": 0, "verdict_status": "final", "based_on": "P0",
                    "basis_watermark": 0, "claims": [], "residual_gaps": [], "narrative": "Reviewed the partition.",
                }).to_string()]).unwrap();
            conn.execute(
                "UPDATE consult SET phase='done', terminal_reason='completed' WHERE consult_id=?1",
                [&child_id],
            )
            .unwrap();
        }
        runtime
    }

    /// Assess each child of `id` and report whether its durable assessment
    /// carries the `PanelBelowBreadth` synthesis sentinel. Each child banked one
    /// verdict, below audit's three-member breadth floor, so the sentinel
    /// appears exactly when the child is judged a panel wider than one.
    async fn policy_width_child_breadth_sentinels(runtime: &ManagerRuntime, id: &str) -> Vec<bool> {
        let mut children = runtime.store.list_partition_children(id).unwrap();
        children.sort_by_key(|child| child.consult.partition_id);
        let mut below_breadth = Vec::new();
        for child in &children {
            runtime
                .campaign
                .ensure_partition_child_assessment(runtime.campaign_ports(), child)
                .await
                .unwrap();
            let assessment = runtime
                .store
                .get_partition_assessment(&child.consult.consult_id)
                .unwrap()
                .unwrap();
            below_breadth.push(
                assessment
                    .assessment
                    .matrix
                    .synthesis_sentinels
                    .contains(&prefrontal_core::consult::SynthesisSentinel::PanelBelowBreadth),
            );
        }
        below_breadth
    }

    #[tokio::test]
    async fn partition_child_assessment_follows_its_own_round_zero_width() {
        // The parent's envelope asks for one seat; the first child was seated
        // under a width-3 policy, the second is a pre-cut record without width.
        let runtime = seed_policy_width_partition(
            "ct-partition-width-one-envelope",
            1,
            &[
                Some(json!({"selection": "class_policy", "class": "audit", "width": 3})),
                Some(json!({"selection": "mixed"})),
            ],
        )
        .await;
        assert_eq!(
            policy_width_child_breadth_sentinels(&runtime, "ct-partition-width-one-envelope").await,
            [true, false]
        );

        // The parent's envelope asks for five seats; the first child was seated
        // under a width-1 policy, the second has no stored policy at all.
        let runtime = seed_policy_width_partition(
            "ct-partition-width-five-envelope",
            5,
            &[
                Some(json!({"selection": "class_policy", "class": "explain", "width": 1})),
                None,
            ],
        )
        .await;
        assert_eq!(
            policy_width_child_breadth_sentinels(&runtime, "ct-partition-width-five-envelope")
                .await,
            [false, true]
        );
    }

    // Replacement spares. Routing returns each unseated candidate with the
    // class-policy phase it belongs to (`topK` or `extra`) and core stores them
    // with round 0. A vacated seat takes the first stored spare of its own
    // phase whose route this consult has not used and whose family is not
    // seated. These tests seat panels through routing's real class-policy
    // selector (see the policy-width tests above).

    /// A provider refusal. Every consult class replaces a seat that dies this
    /// way, including evaluate and design_review, which otherwise do not.
    const SPARE_PROVIDER_REFUSAL: &str = r#"{"code":"provider_refused"}"#;

    /// One model per family, `pw/m{index}` in family `family-{index}`, with the
    /// given IQ (ELO) and EQ scores.
    fn spare_facts(scores: &[(f64, f64)]) -> Vec<crate::routing_test_fixtures::ModelFact> {
        let mut facts = policy_width_facts(scores.len());
        for (fact, (elo, eq)) in facts.iter_mut().zip(scores) {
            fact.scores.elo = *elo;
            fact.scores.eq = *eq;
        }
        facts
    }

    /// Seat round 0 of consult `id` through the live class-policy selector,
    /// using `policy` in place of the class's built-in policy when given.
    async fn seat_spare_consult(
        id: &str,
        class: &str,
        facts: Vec<crate::routing_test_fixtures::ModelFact>,
        policy: Option<crate::routing_test_fixtures::ClassPanelPolicy>,
    ) -> (Arc<ManagerRuntime>, Arc<FakeRouteCooldownRecorder>) {
        let recorder = Arc::new(FakeRouteCooldownRecorder::default());
        *recorder.live_panel_facts.lock().unwrap() = Some(facts);
        *recorder.live_panel_policy.lock().unwrap() = policy;
        let runtime = runtime_with_cooldown_recorder(recorder.clone());
        let snapshot = seed_panel_snapshot(&runtime, id, class, 1);
        assert!(runtime
            .campaign
            .select_and_enter_fanout(runtime.owned_campaign_ports(), &snapshot)
            .await
            .unwrap());
        (runtime, recorder)
    }

    /// Fail the live send of each slot in `slots` with `error` and drive fanout
    /// once so it reacts. Prepares every seat's first send if none exists yet.
    async fn kill_spare_slots(runtime: &ManagerRuntime, id: &str, slots: &[usize], error: &str) {
        let snapshot = runtime.store.get_consult_snapshot(id).unwrap().unwrap();
        if !snapshot
            .attempts
            .iter()
            .any(|attempt| attempt.phase == ConsultPhase::Fanout)
        {
            assert!(!runtime
                .campaign
                .drive_consult_fanout(Arc::new(runtime.clone()).owned_campaign_ports(), &snapshot)
                .await
                .unwrap());
        }
        let snapshot = runtime.store.get_consult_snapshot(id).unwrap().unwrap();
        let live = policy_width_live_fanout(&snapshot);
        let conn = rusqlite::Connection::open(&runtime.core_ctx.sqlite_path).unwrap();
        for slot in slots {
            let attempt = live
                .iter()
                .find(|attempt| attempt.subject_key.starts_with(&format!("slot{slot}:")))
                .unwrap_or_else(|| panic!("slot {slot} has no live send: {live:?}"));
            conn.execute(
                "UPDATE llm_attempt SET state='failed',error_json=?2 WHERE attempt_id=?1",
                rusqlite::params![attempt.attempt_id, error],
            )
            .unwrap();
        }
        drop(conn);
        let snapshot = runtime.store.get_consult_snapshot(id).unwrap().unwrap();
        runtime
            .campaign
            .drive_consult_fanout(Arc::new(runtime.clone()).owned_campaign_ports(), &snapshot)
            .await
            .unwrap();
    }

    /// The live route of each slot that has one.
    fn live_slot_routes(runtime: &ManagerRuntime, id: &str) -> BTreeMap<usize, String> {
        let snapshot = runtime.store.get_consult_snapshot(id).unwrap().unwrap();
        policy_width_live_fanout(&snapshot)
            .into_iter()
            .filter_map(|attempt| {
                let (slot, route) = attempt.subject_key.split_once(':')?;
                Some((slot.strip_prefix("slot")?.parse().ok()?, route.to_string()))
            })
            .collect()
    }

    /// Every replacement send as (slot, replacement route), sorted by slot and
    /// then route so the result does not depend on attempt timestamps.
    fn spare_replacements(runtime: &ManagerRuntime, id: &str) -> Vec<(usize, String)> {
        let snapshot = runtime.store.get_consult_snapshot(id).unwrap().unwrap();
        let mut replacements = snapshot
            .attempts
            .iter()
            .filter(|attempt| attempt.phase == ConsultPhase::Fanout)
            .filter(|attempt| {
                attempt
                    .registry_context_json
                    .as_deref()
                    .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
                    .is_some_and(|context| context["replaces_subject"].is_string())
            })
            .map(|attempt| {
                let (slot, route) = attempt.subject_key.split_once(':').unwrap();
                (
                    slot.strip_prefix("slot").unwrap().parse().unwrap(),
                    route.to_string(),
                )
            })
            .collect::<Vec<_>>();
        replacements.sort();
        replacements
    }

    #[tokio::test]
    async fn review_spend_batch_with_no_confirmed_model_retries_every_original_seat() {
        let id = "ct-spend-seat-batch";
        let recorder = Arc::new(FakeRouteCooldownRecorder::default());
        *recorder.panel_select_result.lock().unwrap() = Some(Ok(selected_panel(3, None)));
        let runtime = runtime_with_cooldown_recorder(recorder.clone());
        let snapshot = seed_panel_snapshot(&runtime, id, "EVALUATE", 3);
        assert!(runtime
            .campaign
            .select_and_enter_fanout(runtime.owned_campaign_ports(), &snapshot)
            .await
            .unwrap());
        let snapshot = runtime.store.get_consult_snapshot(id).unwrap().unwrap();
        assert!(!runtime
            .campaign
            .drive_consult_fanout(runtime.owned_campaign_ports(), &snapshot)
            .await
            .unwrap());
        let originals = live_slot_routes(&runtime, id);
        assert!(originals.len() > 1);
        let snapshot = runtime.store.get_consult_snapshot(id).unwrap().unwrap();
        for attempt in policy_width_live_fanout(&snapshot) {
            let payload = runtime
                .store
                .get_llm_attempt_payload(&attempt.attempt_id)
                .unwrap()
                .unwrap();
            let payload: Value = serde_json::from_str(&payload).unwrap();
            // This routing fixture has no spend declaration, so the first sends stay unchanged.
            assert!(payload.get("on_spend_limit").is_none());
        }
        let vector = cortexkit_role_llm_runner::vectors::file("other-key-at-limit.json").unwrap();
        let vector: Value = serde_json::from_str(vector).unwrap();
        let refusal = json!({"code":"spend_limit_reached", "consultSpendLimit": {
            "detail":vector["refusal"]["detail"], "delivered":false,
        }});
        recorder.panel_select_calls.lock().unwrap().clear();
        // Seed the durable refusal rows, as a restart sees them after receipt handling.
        kill_spare_slots(
            &runtime,
            id,
            &originals.keys().copied().collect::<Vec<_>>(),
            &refusal.to_string(),
        )
        .await;
        let calls = recorder.panel_select_calls.lock().unwrap();
        assert_eq!(calls.len(), 1);
        assert_eq!(
            serde_json::to_value(calls[0].cost).unwrap(),
            "nothing_extra"
        );
        for route in originals.values() {
            assert!(
                calls[0].exclude_route_keys.contains(route),
                "missing exclusion {route}"
            );
        }
        drop(calls);
        assert_eq!(live_slot_routes(&runtime, id), originals);
        let snapshot = runtime.store.get_consult_snapshot(id).unwrap().unwrap();
        for attempt in policy_width_live_fanout(&snapshot) {
            assert_eq!(attempt.attempt_n, 2);
            let body = runtime
                .store
                .get_llm_attempt_payload(&attempt.attempt_id)
                .unwrap()
                .unwrap();
            assert!(serde_json::from_str::<Value>(&body)
                .unwrap()
                .get("on_spend_limit")
                .is_none());
        }
    }

    /// The stored spares as (phase, route), in stored order.
    fn stored_spares(runtime: &ManagerRuntime, id: &str) -> Vec<(String, String)> {
        serde_json::from_str::<Vec<Value>>(&policy_width_round_zero(runtime, id).runner_up_json)
            .unwrap()
            .into_iter()
            .map(|spare| {
                (
                    spare["phase"].as_str().unwrap_or("").to_string(),
                    spare["routeKey"].as_str().unwrap().to_string(),
                )
            })
            .collect()
    }

    /// Evaluate seats two topK seats by IQ and one extra by EQ. Over these
    /// facts it seats pw/m0 and pw/m1 (top IQ) and pw/m3 (top EQ of the rest);
    /// the topK spares in IQ order are pw/m2 then pw/m4, the extra spares in EQ
    /// order are pw/m4 then pw/m2.
    fn evaluate_spare_facts() -> Vec<crate::routing_test_fixtures::ModelFact> {
        spare_facts(&[
            (1900.0, 10.0),
            (1899.0, 20.0),
            (1898.0, 30.0),
            (1897.0, 90.0),
            (1896.0, 80.0),
        ])
    }

    #[tokio::test]
    async fn evaluate_top_k_death_takes_the_next_iq_spare_and_extra_death_the_next_eq_spare() {
        let id = "ct-spare-evaluate-top-k";
        let (runtime, recorder) =
            seat_spare_consult(id, "EVALUATE", evaluate_spare_facts(), None).await;
        assert_eq!(
            policy_width_seats(&runtime, id),
            ["pw/m0", "pw/m1", "pw/m3"]
        );
        assert_eq!(
            stored_spares(&runtime, id),
            [
                ("topK".to_string(), "pw/m2".to_string()),
                ("topK".into(), "pw/m4".into()),
                ("extra".into(), "pw/m4".into()),
                ("extra".into(), "pw/m2".into()),
            ]
        );
        kill_spare_slots(&runtime, id, &[0], SPARE_PROVIDER_REFUSAL).await;
        assert_eq!(spare_replacements(&runtime, id), [(0, "pw/m2".to_string())]);

        let id = "ct-spare-evaluate-extra";
        let (runtime, _) = seat_spare_consult(id, "EVALUATE", evaluate_spare_facts(), None).await;
        kill_spare_slots(&runtime, id, &[2], SPARE_PROVIDER_REFUSAL).await;
        assert_eq!(spare_replacements(&runtime, id), [(2, "pw/m4".to_string())]);
        // Replacement reads the stored spares: the only route.select_panel
        // call is the one that seated round 0.
        assert_eq!(recorder.panel_select_calls.lock().unwrap().len(), 1);
    }

    #[tokio::test]
    async fn a_spare_first_in_both_phases_is_seated_once_and_then_skipped_by_the_other_phase() {
        // pw/m2 is the first topK spare (third by IQ) and the first extra
        // spare (best EQ after the seated extra pw/m3).
        let facts = || {
            spare_facts(&[
                (1900.0, 10.0),
                (1899.0, 20.0),
                (1898.0, 50.0),
                (1897.0, 90.0),
                (1896.0, 40.0),
            ])
        };
        let id = "ct-spare-both-top-k-first";
        let (runtime, _) = seat_spare_consult(id, "EVALUATE", facts(), None).await;
        assert_eq!(
            stored_spares(&runtime, id),
            [
                ("topK".to_string(), "pw/m2".to_string()),
                ("topK".into(), "pw/m4".into()),
                ("extra".into(), "pw/m2".into()),
                ("extra".into(), "pw/m4".into()),
            ]
        );
        kill_spare_slots(&runtime, id, &[0], SPARE_PROVIDER_REFUSAL).await;
        kill_spare_slots(&runtime, id, &[2], SPARE_PROVIDER_REFUSAL).await;
        assert_eq!(
            spare_replacements(&runtime, id),
            [(0, "pw/m2".to_string()), (2, "pw/m4".to_string())]
        );

        let id = "ct-spare-both-extra-first";
        let (runtime, _) = seat_spare_consult(id, "EVALUATE", facts(), None).await;
        kill_spare_slots(&runtime, id, &[2], SPARE_PROVIDER_REFUSAL).await;
        kill_spare_slots(&runtime, id, &[0], SPARE_PROVIDER_REFUSAL).await;
        assert_eq!(
            spare_replacements(&runtime, id),
            [(0, "pw/m4".to_string()), (2, "pw/m2".to_string())]
        );
    }

    #[tokio::test]
    async fn a_dead_top_ranked_model_is_not_reseated_even_when_a_spare_names_it() {
        let id = "ct-spare-dead-top";
        let (runtime, _) = seat_spare_consult(id, "DIAGNOSE", policy_width_facts(5), None).await;
        assert_eq!(
            policy_width_seats(&runtime, id),
            ["pw/m0", "pw/m1", "pw/m2"]
        );
        // A stored spare list that still names the top model ahead of the real
        // spares (written before phases existed, so it is a topK spare).
        let conn = rusqlite::Connection::open(&runtime.core_ctx.sqlite_path).unwrap();
        conn.execute(
            "UPDATE panel_round SET runner_up_json=?2 WHERE consult_id=?1",
            rusqlite::params![
                id,
                json!([
                    {"routeKey": "pw/m0", "promptParams": {}, "family": "family-0"},
                    {"routeKey": "pw/m3", "promptParams": {}, "family": "family-3"},
                    {"routeKey": "pw/m4", "promptParams": {}, "family": "family-4"},
                ])
                .to_string()
            ],
        )
        .unwrap();
        drop(conn);
        kill_spare_slots(&runtime, id, &[0], POLICY_WIDTH_PERMANENT_DEATH).await;
        kill_spare_slots(&runtime, id, &[0], POLICY_WIDTH_PERMANENT_DEATH).await;
        assert_eq!(
            spare_replacements(&runtime, id),
            [(0, "pw/m3".to_string()), (0, "pw/m4".to_string())]
        );
    }

    #[tokio::test]
    async fn a_pre_cut_spare_without_a_phase_fills_only_a_top_k_seat() {
        let id = "ct-spare-pre-cut";
        let (runtime, _) = seat_spare_consult(id, "EVALUATE", evaluate_spare_facts(), None).await;
        let conn = rusqlite::Connection::open(&runtime.core_ctx.sqlite_path).unwrap();
        conn.execute(
            "UPDATE panel_round SET runner_up_json=?2 WHERE consult_id=?1",
            rusqlite::params![
                id,
                json!([{"routeKey": "pre/cut", "promptParams": {}, "family": "family-pre"}])
                    .to_string()
            ],
        )
        .unwrap();
        drop(conn);
        kill_spare_slots(&runtime, id, &[2], SPARE_PROVIDER_REFUSAL).await;
        assert_eq!(
            spare_replacements(&runtime, id),
            Vec::<(usize, String)>::new(),
            "the extra seat has no extra spare"
        );
        kill_spare_slots(&runtime, id, &[0], SPARE_PROVIDER_REFUSAL).await;
        assert_eq!(
            spare_replacements(&runtime, id),
            [(0, "pre/cut".to_string())]
        );
    }

    #[tokio::test]
    async fn an_extra_seat_stays_empty_when_its_only_spare_is_below_the_bar() {
        // Audit seats two topK seats by IQ and one random extra above its
        // floor-80 bar. pw/m3 sits far below that bar: it is a topK spare but
        // never an extra one.
        let id = "ct-spare-extra-below-bar";
        let facts = spare_facts(&[(1900.0, 0.0), (1899.0, 0.0), (1898.0, 0.0), (1000.0, 0.0)]);
        let (runtime, _) = seat_spare_consult(id, "AUDIT", facts, None).await;
        assert_eq!(
            policy_width_seats(&runtime, id),
            ["pw/m0", "pw/m1", "pw/m2"]
        );
        assert_eq!(
            stored_spares(&runtime, id),
            [("topK".to_string(), "pw/m3".to_string())]
        );
        kill_spare_slots(&runtime, id, &[2], POLICY_WIDTH_PERMANENT_DEATH).await;
        assert_eq!(
            spare_replacements(&runtime, id),
            Vec::<(usize, String)>::new()
        );
        assert!(
            !live_slot_routes(&runtime, id).contains_key(&2),
            "the extra seat stays empty"
        );
        kill_spare_slots(&runtime, id, &[0], POLICY_WIDTH_PERMANENT_DEATH).await;
        assert_eq!(spare_replacements(&runtime, id), [(0, "pw/m3".to_string())]);
    }

    /// One IQ-ranked topK seat and two random extras.
    fn random_extra_policy() -> crate::routing_test_fixtures::ClassPanelPolicy {
        crate::routing_test_fixtures::ClassPanelPolicy {
            top_k: 1,
            by: crate::routing_test_fixtures::PanelOrder::Iq,
            extra: 2,
            extra_by: Some(crate::routing_test_fixtures::PanelExtraOrder::Random),
            floor: None,
        }
    }

    /// The draw order routing's random extra uses, computed here from its
    /// published rule rather than read back from routing: the pool is sorted by
    /// route key, draw `i` takes index `u64_be(SHA-256(seed + "\n" + i)[0..8])
    /// mod pool_len`, and the winner's family leaves the pool (each route here
    /// is its own family). Draws 0..extra are seats; the rest are the spares.
    fn golden_random_draws(seed: &str, mut pool: Vec<&str>) -> Vec<String> {
        use sha2::Digest as _;
        pool.sort();
        let mut draws = Vec::new();
        while !pool.is_empty() {
            let digest = sha2::Sha256::digest(format!("{seed}\n{}", draws.len()).as_bytes());
            let value = u64::from_be_bytes(digest[..8].try_into().unwrap());
            draws.push(
                pool.remove((value % pool.len() as u64) as usize)
                    .to_string(),
            );
        }
        draws
    }

    #[tokio::test]
    async fn with_two_random_extras_the_first_extra_replacement_is_draw_two() {
        let id = "ct-random-extra-draws";
        let (runtime, _) = seat_spare_consult(
            id,
            "AUDIT",
            policy_width_facts(6),
            Some(random_extra_policy()),
        )
        .await;
        let draws = golden_random_draws(id, vec!["pw/m1", "pw/m2", "pw/m3", "pw/m4", "pw/m5"]);
        assert_eq!(
            policy_width_seats(&runtime, id),
            ["pw/m0".to_string(), draws[0].clone(), draws[1].clone()]
        );
        assert_eq!(
            policy_width_meta(&runtime, id)["seed"],
            id,
            "a consult draws from its own id"
        );
        let extra_spares = stored_spares(&runtime, id)
            .into_iter()
            .filter(|(phase, _)| phase == "extra")
            .map(|(_, route)| route)
            .collect::<Vec<_>>();
        assert_eq!(extra_spares, draws[2..]);
        kill_spare_slots(&runtime, id, &[1], POLICY_WIDTH_PERMANENT_DEATH).await;
        assert_eq!(spare_replacements(&runtime, id), [(1, draws[2].clone())]);
    }

    #[tokio::test]
    async fn a_restart_between_two_random_extra_replacements_seats_what_an_uninterrupted_run_seats()
    {
        let id = "ct-random-extra-restart";
        let (uninterrupted, _) = seat_spare_consult(
            id,
            "AUDIT",
            policy_width_facts(6),
            Some(random_extra_policy()),
        )
        .await;
        kill_spare_slots(&uninterrupted, id, &[1], POLICY_WIDTH_PERMANENT_DEATH).await;
        kill_spare_slots(&uninterrupted, id, &[1], POLICY_WIDTH_PERMANENT_DEATH).await;
        let expected = spare_replacements(&uninterrupted, id);
        let draws = golden_random_draws(id, vec!["pw/m1", "pw/m2", "pw/m3", "pw/m4", "pw/m5"]);
        assert_eq!(
            expected,
            [(1, draws[2].clone()), (1, draws[3].clone())]
                .into_iter()
                .collect::<BTreeSet<_>>()
                .into_iter()
                .collect::<Vec<_>>()
        );

        let (before, _) = seat_spare_consult(
            id,
            "AUDIT",
            policy_width_facts(6),
            Some(random_extra_policy()),
        )
        .await;
        kill_spare_slots(&before, id, &[1], POLICY_WIDTH_PERMANENT_DEATH).await;
        let (after, routing) = restarted_spare_runtime(&before);
        kill_spare_slots(&after, id, &[1], POLICY_WIDTH_PERMANENT_DEATH).await;
        assert_eq!(spare_replacements(&after, id), expected);
        assert!(
            routing.panel_select_calls.lock().unwrap().is_empty(),
            "the restarted core asks routing for nothing"
        );
    }

    #[tokio::test]
    async fn a_short_seated_width_three_design_review_is_not_reseated_as_a_panel_of_one() {
        // A stored round 0 that seated one member of a width-3 design_review
        // (routing reported `size_reduced`). It is a short panel of three, not
        // a panel of one, so design_review does not reseat a permanent death
        // even though a spare is stored.
        let recorder = Arc::new(FakeRouteCooldownRecorder::default());
        let runtime = runtime_with_cooldown_recorder(recorder.clone());
        let id = "ct-short-seated-design-review";
        seed_panel_snapshot(&runtime, id, "DESIGN_REVIEW", 1);
        let panel = PanelRoundInput {
            consult_id: id.into(), round: 0,
            panel_json: json!([{"routeKey": "pw/m0", "promptParams": {}, "family": "family-0"}]).to_string(),
            runner_up_json: json!([{"routeKey": "pw/m1", "promptParams": {}, "family": "family-1", "phase": "topK"}]).to_string(),
            admission_snapshot_ref: "short-seated".into(),
            shortfall_json: Some(json!({"code": "size_reduced", "detail": "only 1 of 3 requested panel slots can be served", "causes": []}).to_string()),
            selection_meta_json: Some(json!({"selection": "class_policy", "class": "design_review", "topK": 3, "by": "eq", "extra": 0, "width": 3}).to_string()),
        };
        assert!(matches!(
            runtime
                .store
                .record_panel_selection(ConsultPhase::Gather, 1, &panel, now_ms())
                .unwrap(),
            FenceOutcome::Applied(_)
        ));
        let snapshot = runtime.store.get_consult_snapshot(id).unwrap().unwrap();
        assert!(runtime
            .campaign
            .select_and_enter_fanout(runtime.owned_campaign_ports(), &snapshot)
            .await
            .unwrap());
        let snapshot = runtime.store.get_consult_snapshot(id).unwrap().unwrap();
        assert!(
            snapshot.plan_view.as_ref().unwrap().frozen_panel_of_one(),
            "the request asked for one seat"
        );
        assert!(
            !frozen_panel_of_one(&snapshot, Some(&policy_width_round_zero(&runtime, id))).unwrap()
        );
        kill_spare_slots(&runtime, id, &[0], POLICY_WIDTH_PERMANENT_DEATH).await;
        assert_eq!(
            spare_replacements(&runtime, id),
            Vec::<(usize, String)>::new()
        );
        let snapshot = runtime.store.get_consult_snapshot(id).unwrap().unwrap();
        assert_eq!(
            snapshot.consult.terminal_reason.as_deref(),
            Some("panel_exhausted")
        );
        assert!(recorder.panel_select_calls.lock().unwrap().is_empty());
    }

    // Routing selects the chair independently; seating freezes its route and
    // variant, and synthesis asks routing to admit that exact pin before dispatch.

    fn synthesizer_pin(
        model: &str,
        variant: Option<&str>,
    ) -> crate::routing_test_fixtures::PanelSynthesizerPin {
        crate::routing_test_fixtures::PanelSynthesizerPin {
            model: model.to_string(),
            variant: variant.map(str::to_string),
        }
    }

    /// Seat a width-3 design_review over four families with `pin` configured
    /// in routing at seating time.
    async fn seat_pinned_consult(
        id: &str,
        pin: Option<crate::routing_test_fixtures::PanelSynthesizerPin>,
    ) -> (Arc<ManagerRuntime>, Arc<FakeRouteCooldownRecorder>) {
        seat_pinned_consult_with_drive_mode(id, pin, false).await
    }

    async fn seat_pinned_consult_with_drive_mode(
        id: &str,
        pin: Option<crate::routing_test_fixtures::PanelSynthesizerPin>,
        manual: bool,
    ) -> (Arc<ManagerRuntime>, Arc<FakeRouteCooldownRecorder>) {
        let recorder = Arc::new(FakeRouteCooldownRecorder::default());
        *recorder.live_panel_facts.lock().unwrap() = Some(policy_width_facts(4));
        *recorder.live_synthesizer_pin.lock().unwrap() = pin;
        let runtime = runtime_with_cooldown_recorder(recorder.clone());
        if manual {
            runtime.campaign.consult.use_manual_drives_for_test();
        }
        let snapshot = seed_panel_snapshot(&runtime, id, "DESIGN_REVIEW", 3);
        assert!(runtime
            .campaign
            .select_and_enter_fanout(runtime.owned_campaign_ports(), &snapshot)
            .await
            .unwrap());
        (runtime, recorder)
    }

    /// Answer every seat, move to Synthesize, and return the aggregator attempt
    /// synthesis prepares.
    async fn spare_synthesis_attempt(runtime: &ManagerRuntime, id: &str) -> LlmAttemptRecord {
        let snapshot = runtime.store.get_consult_snapshot(id).unwrap().unwrap();
        assert!(!runtime
            .campaign
            .drive_consult_fanout(Arc::new(runtime.clone()).owned_campaign_ports(), &snapshot)
            .await
            .unwrap());
        let snapshot = runtime.store.get_consult_snapshot(id).unwrap().unwrap();
        for attempt in &policy_width_live_fanout(&snapshot) {
            reply_policy_width_seat(runtime, attempt);
        }
        let snapshot = runtime.store.get_consult_snapshot(id).unwrap().unwrap();
        assert!(runtime
            .campaign
            .drive_consult_fanout(Arc::new(runtime.clone()).owned_campaign_ports(), &snapshot)
            .await
            .unwrap());
        let snapshot = runtime.store.get_consult_snapshot(id).unwrap().unwrap();
        assert_eq!(snapshot.consult.phase, LifecyclePhase::Synthesize);
        assert!(!runtime
            .campaign
            .drive_consult_synthesize(Arc::new(runtime.clone()).owned_campaign_ports(), &snapshot)
            .await
            .unwrap());
        let snapshot = runtime.store.get_consult_snapshot(id).unwrap().unwrap();
        snapshot
            .attempts
            .into_iter()
            .find(|attempt| attempt.phase == ConsultPhase::Synthesize)
            .unwrap()
    }

    /// The route and reasoning variant a synthesis attempt's frozen send names.
    fn synthesis_route(
        runtime: &ManagerRuntime,
        attempt: &LlmAttemptRecord,
    ) -> (String, Option<String>) {
        let raw = runtime
            .store
            .get_llm_attempt_payload(&attempt.attempt_id)
            .unwrap()
            .expect("frozen send payload");
        let payload: Value = serde_json::from_str(&raw).unwrap();
        (
            frozen_attempt_route_key_from_payload(&raw).unwrap(),
            payload["model"]["variant"].as_str().map(str::to_string),
        )
    }

    #[tokio::test]
    async fn real_consumer_pin_replies_freeze_the_selected_chair_at_round_zero() {
        use crate::routing_cooldown::consumer_pin_tests;

        for (name, expected) in [
            (
                "pinned-chair",
                json!({"model": "anthropic/claude-opus-5-5", "variant": "medium"}),
            ),
            ("unpinned", json!({"model": "anthropic/claude-fable-5-2"})),
        ] {
            let recorder = Arc::new(FakeRouteCooldownRecorder::default());
            *recorder.chair_select_result.lock().unwrap() =
                Some(Ok(consumer_pin_tests::selection(name).expect(name)));
            *recorder.panel_select_result.lock().unwrap() = Some(Ok(selected_panel(3, None)));
            let runtime = runtime_with_cooldown_recorder(recorder.clone());
            let id = format!("ct-real-chair-{name}");
            let snapshot = seed_panel_snapshot(&runtime, &id, "DESIGN_REVIEW", 3);
            assert_eq!(
                runtime
                    .campaign
                    .preselect_panel_before_gather(runtime.owned_campaign_ports(), &snapshot)
                    .await
                    .unwrap(),
                None
            );

            assert_eq!(
                policy_width_meta(&runtime, &id)["pins"]["synthesizer"],
                expected,
                "{name}"
            );
            assert_ne!(
                policy_width_seats(&runtime, &id)[0],
                expected["model"].as_str().unwrap()
            );
            let calls = recorder.chair_select_calls.lock().unwrap().clone();
            assert_eq!(calls.len(), 1);
            consumer_pin_tests::assert_chair_request(name, &calls[0]);
            assert!(recorder.pin_select_calls.lock().unwrap().is_empty());

            // Replaying seating must retain the frozen answer even if routing changes.
            *recorder.chair_select_result.lock().unwrap() = Some(Err("routing changed".into()));
            let snapshot = runtime.store.get_consult_snapshot(&id).unwrap().unwrap();
            assert!(runtime
                .campaign
                .select_and_enter_fanout(runtime.owned_campaign_ports(), &snapshot)
                .await
                .unwrap());
            assert_eq!(
                policy_width_meta(&runtime, &id)["pins"]["synthesizer"],
                expected
            );
            assert_eq!(recorder.chair_select_calls.lock().unwrap().len(), 1);
        }
    }

    #[tokio::test]
    async fn concurrency_full_athena_chair_selection_can_be_persisted_as_a_timed_wait() {
        use crate::routing_cooldown::concurrency_full_tests as sample;
        let recorder = Arc::new(FakeRouteCooldownRecorder::default());
        *recorder.chair_select_result.lock().unwrap() = Some(Err(sample::selection_error()));
        *recorder.panel_select_result.lock().unwrap() = Some(Ok(selected_panel(3, None)));
        let runtime = runtime_with_cooldown_recorder(recorder.clone());
        let id = "ct-concurrency-chair";
        let snapshot = seed_panel_snapshot(&runtime, id, "DESIGN_REVIEW", 3);
        let error = runtime
            .campaign
            .select_and_enter_fanout(runtime.owned_campaign_ports(), &snapshot)
            .await
            .unwrap_err();
        let mut wait = crate::routing_wait::RoutingWait::select(
            &error.message,
            sample::NOW,
            sample::NOW + 1_800_000,
        )
        .unwrap();
        assert_eq!(wait.retry_at, sample::RESET);
        runtime.campaign.persist_consult_routing_wait(
            runtime.campaign_ports(),
            &snapshot.consult,
            None,
            &mut wait,
            sample::NOW,
            None,
        );
        let stored = runtime.store.consult_routing_wait(id).unwrap().unwrap();
        assert_eq!(
            crate::routing_wait::RoutingWait::from_error_json(Some(&stored)),
            Some(wait)
        );
        assert_ne!(
            runtime.store.get_consult(id).unwrap().unwrap().phase,
            LifecyclePhase::Failed
        );
        assert!(runtime.store.list_panel_rounds(id).unwrap().is_empty());
        assert_eq!(recorder.chair_select_calls.lock().unwrap().len(), 1);
    }

    #[tokio::test]
    async fn concurrency_full_athena_panel_shortfall_waits_for_the_reset_instead_of_failing() {
        use crate::routing_cooldown::concurrency_full_tests as sample;
        for (seated, name) in [(0, "panel-all-full"), (1, "panel-partial")] {
            let recorder = Arc::new(FakeRouteCooldownRecorder::default());
            // The captured panel shortfall with only its resets (each cause's
            // reset_at_ms and its nested detail.reset_at_ms) moved an hour ahead
            // of the test's clock, so the reset is ahead whatever the calendar says.
            let now = now_ms();
            let reset = now + 3_600_000;
            let shortfall = sample::panel_reply_shortfall_resetting_at(name, reset);
            *recorder.panel_select_result.lock().unwrap() =
                Some(Ok(selected_panel(seated, Some(shortfall.clone()))));
            let runtime = runtime_with_cooldown_recorder(recorder.clone());
            let id = format!("ct-concurrency-{name}");
            let snapshot = seed_panel_snapshot(&runtime, &id, "AUDIT", 3);
            // The typed refusal reaches the drive loop, which holds the consult
            // until routing's reset and selects the panel again.
            let error = runtime
                .campaign
                .select_and_enter_fanout(runtime.owned_campaign_ports(), &snapshot)
                .await
                .unwrap_err();
            let mut wait =
                crate::routing_wait::RoutingWait::select(&error.message, now, now + 7_200_000)
                    .unwrap();
            assert_eq!(wait.reason, "concurrency_full", "{name}");
            assert_eq!(wait.retry_at, reset, "{name}");
            runtime.campaign.persist_consult_routing_wait(
                runtime.campaign_ports(),
                &snapshot.consult,
                None,
                &mut wait,
                now,
                None,
            );
            let consult = runtime.store.get_consult(&id).unwrap().unwrap();
            assert_ne!(consult.phase, LifecyclePhase::Failed, "{name}");
            assert!(consult.terminal_reason.is_none(), "{name}");
            assert!(
                runtime.store.list_panel_rounds(&id).unwrap().is_empty(),
                "{name}: nothing of the short answer is recorded"
            );
            assert!(
                recorder.chair_select_calls.lock().unwrap().is_empty(),
                "{name}"
            );
            assert_eq!(
                earliest_panel_reset(Some(&shortfall)),
                Some(reset),
                "{name}"
            );
        }
    }

    include!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/runtime_tests/consult_worktree/consult_model_wait_cases.rs"
    ));

    include!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/runtime_tests/consult_worktree/panel_record_cases.rs"
    ));

    #[tokio::test(start_paused = true)]
    async fn concurrency_full_athena_stale_panel_shortfall_uses_the_bounded_recheck() {
        use crate::routing_cooldown::concurrency_full_tests as sample;
        let recorder = Arc::new(FakeRouteCooldownRecorder::default());
        let mut runtime = runtime_with_cooldown_recorder(recorder.clone());
        let (now, clock) =
            crate::runtime_tests::consult_worktree::consult::pause_consult_routing_clock(
                &mut runtime,
            );
        runtime.campaign.consult.use_manual_drives_for_test();
        let id = "ct-stale-concurrency-panel";
        let snapshot = seed_panel_snapshot(&runtime, id, "AUDIT", 3);
        *recorder.panel_select_result.lock().unwrap() = Some(Ok(selected_panel(
            0,
            Some(sample::panel_reply_shortfall_resetting_at(
                "panel-all-full",
                now - 30_000,
            )),
        )));
        // Both entry points share the same round-zero selection. Neither may
        // record the stalled answer, including when it runs ahead of gather.
        let error = runtime
            .campaign
            .preselect_panel_before_gather(runtime.owned_campaign_ports(), &snapshot)
            .await
            .unwrap_err();
        assert_eq!(
            crate::routing_wait::concurrency_full_error_reset(&error.message),
            Some(now - 30_000)
        );
        rusqlite::Connection::open(&runtime.core_ctx.sqlite_path)
            .unwrap()
            .execute(
                "UPDATE consult SET fire_state='ready' WHERE consult_id=?1",
                [id],
            )
            .unwrap();
        runtime
            .campaign
            .drive_consult(runtime.owned_campaign_ports(), id)
            .await;
        let wait = crate::routing_wait::RoutingWait::from_error_json(
            runtime.store.consult_routing_wait(id).unwrap().as_deref(),
        )
        .unwrap();
        assert_eq!(wait.reason, "concurrency_full");
        assert_eq!(wait.retry_at, now + 15_000);
        assert!(runtime.store.list_panel_rounds(id).unwrap().is_empty());
        let calls = recorder.panel_select_calls.lock().unwrap().len();
        assert_eq!(calls, 2);
        *recorder.panel_select_result.lock().unwrap() = Some(Ok(selected_panel(3, None)));
        clock.store(wait.retry_at - 1, Ordering::SeqCst);
        runtime
            .campaign
            .drive_consult(runtime.owned_campaign_ports(), id)
            .await;
        assert_eq!(recorder.panel_select_calls.lock().unwrap().len(), calls);
        clock.store(wait.retry_at, Ordering::SeqCst);
        runtime
            .campaign
            .drive_consult(runtime.owned_campaign_ports(), id)
            .await;
        assert_eq!(recorder.panel_select_calls.lock().unwrap().len(), calls + 1);
        assert!(!runtime.store.list_panel_rounds(id).unwrap().is_empty());
    }

    #[tokio::test]
    async fn athena_panel_request_refusal_ends_on_first_drive_with_routing_message() {
        use cortexkit_role_routing::errors::{Refusal, RefusalCode};
        let cases = [
            ("panel_rule_violation", None, "The evidence package is 413882 tokens, but seat 0 (openai/gpt-6.3-astra) can take at most 396000 tokens."),
            ("invalid_request", None, "The panel request is invalid."),
            ("invalid_requirements", None, "The panel requires an unsupported capability."),
            ("unknown_consumer", None, "The consumer is not registered."),
            ("consumer_not_owned", None, "The caller does not own this consumer."),
            ("no_route", Some("context_too_small"), "No seat can fit the requested context."),
        ];
        for (code, detail_reason, message) in cases {
            let recorder = Arc::new(FakeRouteCooldownRecorder::default());
            let runtime = runtime_with_cooldown_recorder(recorder.clone());
            runtime.campaign.consult.use_manual_drives_for_test();
            let id = format!("ct-panel-refused-{code}");
            seed_panel_snapshot(&runtime, &id, "AUDIT", 3);
            runtime
                .store
                .register_inbox_test_heads_for_parents()
                .unwrap();
            rusqlite::Connection::open(&runtime.core_ctx.sqlite_path)
                .unwrap()
                .execute(
                    "UPDATE consult SET fire_state='ready' WHERE consult_id=?1",
                    [&id],
                )
                .unwrap();
            let mut refusal = Refusal::new(RefusalCode::parse(code), message);
            if let Some(reason) = detail_reason {
                refusal.detail.insert("reason".into(), json!(reason));
            }
            *recorder.panel_select_result.lock().unwrap() = Some(Err(
                crate::routing_cooldown::v1_select_refusal_error(&refusal),
            ));

            runtime
                .campaign
                .drive_consult(runtime.owned_campaign_ports(), &id)
                .await;

            assert_eq!(
                recorder.panel_select_calls.lock().unwrap().len(),
                1,
                "{code}"
            );
            let snapshot = runtime.store.get_consult_snapshot(&id).unwrap().unwrap();
            assert_eq!(snapshot.consult.phase, LifecyclePhase::Failed, "{code}");
            assert_eq!(snapshot.consult.terminal_reason.as_deref(), Some(message));
            assert!(snapshot.attempts.is_empty());
            assert!(runtime.store.list_panel_rounds(&id).unwrap().is_empty());
            let notice = crate::inbox::family_a::legacy_notice_payload_for_tests(
                &runtime.store,
                &format!("notify-consult-{id}"),
            )
            .unwrap();
            let payload: Value = serde_json::from_str(&notice.payload_json).unwrap();
            let text = payload["parts"][0]["text"].as_str().unwrap();
            assert!(text.contains(message), "{text}");
            assert!(!text.contains("Reviewed by 0 of 3"), "{text}");
        }
    }

    #[tokio::test(start_paused = true)]
    async fn athena_panel_request_refusal_retries_when_capacity_frees() {
        use crate::routing_cooldown::concurrency_full_tests as sample;
        use crate::runtime_tests::consult_worktree::consult::pause_consult_routing_clock;
        use std::sync::atomic::Ordering;

        let recorder = Arc::new(FakeRouteCooldownRecorder::default());
        let mut runtime = runtime_with_cooldown_recorder(recorder.clone());
        let (now, clock) = pause_consult_routing_clock(&mut runtime);
        runtime.campaign.consult.use_manual_drives_for_test();
        let id = "ct-panel-capacity-refusal";
        seed_panel_snapshot(&runtime, id, "AUDIT", 3);
        rusqlite::Connection::open(&runtime.core_ctx.sqlite_path)
            .unwrap()
            .execute(
                "UPDATE consult SET fire_state='ready' WHERE consult_id=?1",
                [id],
            )
            .unwrap();
        let reset = now + 60_000;
        *recorder.panel_select_result.lock().unwrap() =
            Some(Err(sample::selection_error_resetting_at(reset)));

        runtime
            .campaign
            .drive_consult(runtime.owned_campaign_ports(), id)
            .await;
        let stored = runtime.store.get_consult(id).unwrap().unwrap();
        assert_eq!(stored.phase, LifecyclePhase::Gather);
        assert!(stored.terminal_reason.is_none());
        let wait = crate::routing_wait::RoutingWait::from_error_json(
            runtime.store.consult_routing_wait(id).unwrap().as_deref(),
        )
        .unwrap();
        assert_eq!(wait.retry_at, reset);
        assert_eq!(recorder.panel_select_calls.lock().unwrap().len(), 1);

        *recorder.panel_select_result.lock().unwrap() = Some(Ok(selected_panel(3, None)));
        clock.store(reset - 1, Ordering::SeqCst);
        runtime
            .campaign
            .drive_consult(runtime.owned_campaign_ports(), id)
            .await;
        assert_eq!(recorder.panel_select_calls.lock().unwrap().len(), 1);
        clock.store(reset, Ordering::SeqCst);
        runtime
            .campaign
            .drive_consult(runtime.owned_campaign_ports(), id)
            .await;
        assert_eq!(recorder.panel_select_calls.lock().unwrap().len(), 2);
        assert_eq!(runtime.store.list_panel_rounds(id).unwrap().len(), 1);
    }

    #[tokio::test]
    async fn concurrency_free_panel_shortfall_still_fails_breadth() {
        let recorder = Arc::new(FakeRouteCooldownRecorder::default());
        let shortfall = json!({"code":"size_reduced", "causes":[
            {"model":"mock/ineligible", "reason":"no_eligible_account"}
        ]});
        *recorder.panel_select_result.lock().unwrap() =
            Some(Ok(selected_panel(0, Some(shortfall))));
        let runtime = runtime_with_cooldown_recorder(recorder);
        let id = "ct-no-capacity-panel";
        let snapshot = seed_panel_snapshot(&runtime, id, "AUDIT", 3);
        assert!(!runtime
            .campaign
            .select_and_enter_fanout(runtime.owned_campaign_ports(), &snapshot)
            .await
            .unwrap());
        let consult = runtime.store.get_consult(id).unwrap().unwrap();
        assert_eq!(consult.phase, LifecyclePhase::Failed);
        assert_eq!(
            consult.terminal_reason.as_deref(),
            Some("panel_unavailable")
        );
    }

    #[tokio::test]
    async fn real_pin_unavailable_reply_fails_seating_without_a_slot_zero_chair() {
        use crate::routing_cooldown::{consumer_pin_tests, v1_select_refusal};

        let recorder = Arc::new(FakeRouteCooldownRecorder::default());
        let error = consumer_pin_tests::selection("pin-unavailable").unwrap_err();
        let refusal = v1_select_refusal(&error).unwrap();
        assert_eq!(refusal.code.as_str(), "pin_unavailable");
        assert_eq!(refusal.detail["reason"], "unknown_model");
        *recorder.chair_select_result.lock().unwrap() = Some(Err(error.clone()));
        *recorder.panel_select_result.lock().unwrap() = Some(Ok(selected_panel(3, None)));
        let runtime = runtime_with_cooldown_recorder(recorder.clone());
        let id = "ct-real-chair-unavailable";
        let snapshot = seed_panel_snapshot(&runtime, id, "DESIGN_REVIEW", 3);
        assert!(!runtime
            .campaign
            .select_and_enter_fanout(runtime.owned_campaign_ports(), &snapshot)
            .await
            .unwrap());

        let consult = runtime.store.get_consult(id).unwrap().unwrap();
        assert_eq!(consult.phase, LifecyclePhase::Failed);
        assert_eq!(consult.terminal_reason.as_deref(), Some(error.as_str()));
        assert!(
            runtime.store.list_panel_rounds(id).unwrap().is_empty(),
            "no slot zero or chair may be frozen"
        );
        assert!(runtime
            .store
            .get_consult_snapshot(id)
            .unwrap()
            .unwrap()
            .attempts
            .is_empty());
        let calls = recorder.chair_select_calls.lock().unwrap();
        assert_eq!(calls.len(), 1);
        consumer_pin_tests::assert_chair_request("pin-unavailable", &calls[0]);
        assert!(recorder.pin_select_calls.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn round_zero_selects_one_chair_without_a_core_pin_and_freezes_the_answer() {
        for (suffix, settings_pin, expected) in [
            (
                "pinned",
                Some(synthesizer_pin("anthropic/claude-opus-5-5", Some("medium"))),
                ("anthropic/claude-opus-5-5", Some("medium")),
            ),
            ("unpinned", None, ("mock/chair", None)),
        ] {
            let recorder = Arc::new(FakeRouteCooldownRecorder::default());
            *recorder.live_synthesizer_pin.lock().unwrap() = settings_pin;
            *recorder.panel_select_result.lock().unwrap() = Some(Ok(selected_panel(3, None)));
            let runtime = runtime_with_cooldown_recorder(recorder.clone());
            let id = format!("ct-chair-select-{suffix}");
            seed_panel_snapshot(&runtime, &id, "DESIGN_REVIEW", 3);
            rusqlite::Connection::open(&runtime.core_ctx.sqlite_path).unwrap().execute(
                "UPDATE consult SET available_models_json=?2,exclude_route_keys_json=?3,subscription_keys_json=?4 WHERE consult_id=?1",
                rusqlite::params![id, r#"["mock/member-0","mock/chair"]"#, r#"["excluded/model"]"#, r#"["subscription-key"]"#],
            ).unwrap();
            let snapshot = runtime.store.get_consult_snapshot(&id).unwrap().unwrap();
            assert_eq!(
                runtime
                    .campaign
                    .preselect_panel_before_gather(runtime.owned_campaign_ports(), &snapshot)
                    .await
                    .unwrap(),
                None
            );
            let round_zero = policy_width_round_zero(&runtime, &id);
            let frozen = consult_synthesizer_pin(&snapshot.consult, Some(&round_zero)).unwrap();
            assert_eq!((frozen.model.as_str(), frozen.variant.as_deref()), expected);
            let calls = recorder.chair_select_calls.lock().unwrap().clone();
            assert_eq!(calls.len(), 1);
            assert_eq!(
                calls[0].consumer.as_deref(),
                Some(prefrontal_core::module_name!(".athena.synthesizer"))
            );
            assert_eq!(calls[0].pin, None);
            assert_eq!(calls[0].pin_fallback, None);
            assert_eq!(calls[0].requirements, json!({"iq": 90, "eq": 0}));
            assert_eq!(calls[0].available_models, ["mock/member-0", "mock/chair"]);
            assert_eq!(calls[0].exclude_route_keys, ["excluded/model"]);
            assert_eq!(calls[0].subscription_keys, ["subscription-key"]);
            let wire = crate::routing_cooldown::public_select_body(calls[0].clone());
            assert!(wire.get("pin").is_none());
            assert_eq!(
                wire["consumer"],
                prefrontal_core::module_name!(".athena.synthesizer")
            );
            assert!(
                recorder.pin_select_calls.lock().unwrap().is_empty(),
                "seating selects, rather than admitting a core pin"
            );

            *recorder.live_synthesizer_pin.lock().unwrap() =
                Some(synthesizer_pin("settings/changed", Some("max")));
            let snapshot = runtime.store.get_consult_snapshot(&id).unwrap().unwrap();
            assert!(runtime
                .campaign
                .select_and_enter_fanout(runtime.owned_campaign_ports(), &snapshot)
                .await
                .unwrap());
            assert_eq!(
                recorder.chair_select_calls.lock().unwrap().len(),
                1,
                "replaying the seating must not select again"
            );
            let attempt = spare_synthesis_attempt(&runtime, &id).await;
            assert_eq!(
                synthesis_route(&runtime, &attempt),
                (expected.0.into(), expected.1.map(str::to_owned))
            );
            let admissions = recorder.pin_select_calls.lock().unwrap();
            assert_eq!(admissions.len(), 1);
            assert_eq!(admissions[0].pin.as_ref().unwrap()["model"], expected.0);
            assert_eq!(
                admissions[0]
                    .pin
                    .as_ref()
                    .unwrap()
                    .get("variant")
                    .and_then(Value::as_str),
                expected.1
            );
        }
    }

    #[tokio::test]
    async fn routing_preferences_retry_the_required_writer_before_round_zero() {
        use cortexkit_role_routing::errors::{NoRouteReason, Refusal};
        use prefrontal_core_store::background_pass::PassOwner;
        use prefrontal_core_store::inbox::{DndLayerKey, MoveHoldOwner};

        let recorder = Arc::new(FakeRouteCooldownRecorder::default());
        let mut rt = runtime_with_cooldown_recorder(recorder.clone());
        let (now, clock) =
            crate::runtime_tests::consult_worktree::consult::pause_consult_routing_clock(&mut rt);
        rt.campaign.consult.use_manual_drives_for_test();
        let id = "ct-routing-preferences-writer";
        seed_panel_snapshot(&rt, id, "DESIGN_REVIEW", 3);
        rt.store.register_inbox_test_heads_for_parents().unwrap();
        let owner = rt
            .store
            .find_live_agent_id_by_residence_session("opencode", "parent")
            .unwrap()
            .unwrap();
        rusqlite::Connection::open(&rt.core_ctx.sqlite_path)
            .unwrap()
            .execute(
                "UPDATE consult SET fire_state='ready' WHERE consult_id=?1",
                [id],
            )
            .unwrap();
        *recorder.panel_select_result.lock().unwrap() = Some(Ok(selected_panel(3, None)));
        *recorder.chair_select_result.lock().unwrap() = Some(Err(
            crate::routing_cooldown::v1_select_refusal_error(&Refusal::no_route(
                NoRouteReason::NoAvailableModel,
                Some((now + 600_000) as u64),
            )),
        ));
        let read_wait = || {
            crate::routing_wait::RoutingWait::from_error_json(
                rt.store.consult_routing_wait(id).unwrap().as_deref(),
            )
            .unwrap()
        };

        rt.campaign
            .drive_consult(rt.owned_campaign_ports(), id)
            .await;
        let first = read_wait();
        assert_eq!(first.retry_at, now + 600_000);
        assert_eq!(first.refused_probes, 1);
        assert!(rt.store.list_panel_rounds(id).unwrap().is_empty());
        clock.store(now + 1_000, Ordering::SeqCst);
        rt.campaign
            .drive_consult(rt.owned_campaign_ports(), id)
            .await;
        assert_eq!(recorder.chair_select_calls.lock().unwrap().len(), 1);

        let wake = Arc::new(tokio::sync::Notify::new());
        rt.store.background_pass_set_waker(PassOwner::Consult, {
            let wake = wake.clone();
            Arc::new(move || wake.notify_one())
        });
        rt.routing_preferences_changed();
        tokio::time::timeout(std::time::Duration::from_secs(5), wake.notified())
            .await
            .unwrap();
        assert_eq!(read_wait().retry_at, now + 1_000);
        rt.campaign
            .drive_consult(rt.owned_campaign_ports(), id)
            .await;
        let second = read_wait();
        assert_eq!(second.retry_at, first.retry_at);
        assert_eq!(second.deadline, first.deadline);
        assert_eq!(second.refused_probes, 2);
        assert!(rt.store.list_panel_rounds(id).unwrap().is_empty());

        *recorder.chair_select_result.lock().unwrap() = None;
        clock.store(now + 1_040, Ordering::SeqCst);
        rt.campaign
            .drive_consult(rt.owned_campaign_ports(), id)
            .await;
        assert_eq!(recorder.chair_select_calls.lock().unwrap().len(), 2);

        // A coalesced edit from the previous wait does not release the second wait.
        rt.campaign
            .routing_preferences_changed(rt.campaign_ports(), now + 960);
        assert_eq!(read_wait(), second);

        clock.store(now + 2_000, Ordering::SeqCst);
        let sleep = DndLayerKey::MoveHold(owner.clone());
        rt.store
            .inbox_dnd_set_for(
                &sleep,
                Some(now + 2_500),
                now + 2_000,
                MoveHoldOwner::Person,
            )
            .unwrap()
            .unwrap();
        rt.campaign
            .routing_preferences_changed(rt.campaign_ports(), now + 2_000);
        assert_eq!(read_wait(), second);
        clock.store(now + 3_000, Ordering::SeqCst);
        rt.campaign
            .routing_preferences_changed(rt.campaign_ports(), now + 3_000);
        assert_eq!(
            read_wait(),
            second,
            "Sleep still holds until the expiry write commits"
        );
        rt.store.inbox_dnd_commit_expiries(now + 3_000).unwrap();
        rt.store
            .inbox_dnd_set(&DndLayerKey::UserAgent(owner), now + 20_000, now + 3_000)
            .unwrap()
            .unwrap();
        rt.campaign
            .routing_preferences_changed(rt.campaign_ports(), now + 3_000);
        rt.campaign
            .drive_consult(rt.owned_campaign_ports(), id)
            .await;
        assert_eq!(recorder.chair_select_calls.lock().unwrap().len(), 3);
        assert!(rt.store.consult_routing_wait(id).unwrap().is_none());
        assert_eq!(rt.store.list_panel_rounds(id).unwrap().len(), 1);
    }

    #[test]
    fn routing_preferences_leave_expired_cancelled_paused_and_stale_waits_unchanged() {
        let rt = runtime_with_cooldown_recorder(Arc::new(FakeRouteCooldownRecorder::default()));
        rt.store.register_inbox_test_heads_for_parents().unwrap();
        let conn = rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap();
        for id in [
            "cancelled",
            "paused",
            "expired",
            "already-due",
            "newer",
            "old-format",
            "old-epoch",
            "no-owner",
        ] {
            let snapshot = seed_panel_snapshot(&rt, id, "DESIGN_REVIEW", 3);
            conn.execute(
                "UPDATE consult SET fire_state='ready' WHERE consult_id=?1",
                [id],
            )
            .unwrap();
            let (retry_at, deadline) = match id {
                "expired" => (500, 300),
                "already-due" => (300, 600),
                _ => (500, 600),
            };
            let mut evidence = json!({"routingWait": {
                "reason":"no_route", "retry_at":retry_at, "deadline":deadline, "refused_probes":2,
            }});
            if id != "old-format" {
                evidence["routingPreferencesWait"] = json!({
                    "phase_epoch": snapshot.consult.phase_epoch - i64::from(id == "old-epoch"),
                    "since": if id == "newer" { 250 } else { 100 },
                });
            }
            let evidence = if id == "newer" {
                let expected = evidence
                    .as_object_mut()
                    .unwrap()
                    .remove("routingPreferencesWait")
                    .unwrap();
                rt.store
                    .defer_consult_routing_in_epoch(
                        id,
                        snapshot.consult.phase_epoch,
                        Some(&evidence.to_string()),
                        Some(retry_at),
                        || Some(250),
                    )
                    .unwrap();
                let stored = rt.store.consult_routing_wait(id).unwrap().unwrap();
                assert_eq!(
                    serde_json::from_str::<Value>(&stored).unwrap()["routingPreferencesWait"],
                    expected
                );
                stored
            } else {
                let evidence = evidence.to_string();
                rt.store
                    .defer_consult_routing(id, Some(&evidence), Some(retry_at))
                    .unwrap();
                evidence
            };
            if id == "cancelled" {
                conn.execute("UPDATE consult SET phase='failed', terminal_reason='canceled' WHERE consult_id=?1", [id]).unwrap();
            } else if id == "paused" {
                assert!(rt
                    .store
                    .record_consult_pause(id, "pause-no-route", "parent", "test pause", 100)
                    .unwrap());
            } else if id == "no-owner" {
                conn.execute(
                    "UPDATE consult SET caller_session='unknown-session' WHERE consult_id=?1",
                    [id],
                )
                .unwrap();
                conn.execute(
                    "DELETE FROM work_owner WHERE kind='consult' AND id=?1",
                    [id],
                )
                .unwrap();
            }
            assert_eq!(
                rt.store
                    .expedite_consult_selection_retries(200, || 300)
                    .unwrap(),
                0,
                "{id}"
            );
            assert_eq!(
                rt.store.consult_routing_wait(id).unwrap().as_deref(),
                Some(evidence.as_str()),
                "{id}"
            );
        }
    }

    #[tokio::test]
    async fn a_refused_chair_selection_never_seats_slot_zero_as_the_chair() {
        use cortexkit_role_routing::errors::{NoRouteReason, Refusal};
        for timed in [false, true] {
            let recorder = Arc::new(FakeRouteCooldownRecorder::default());
            *recorder.panel_select_result.lock().unwrap() = Some(Ok(selected_panel(3, None)));
            let until = now_ms() + 600_000;
            let refusal = Refusal::no_route(
                NoRouteReason::QuotaOrCooldown,
                timed.then_some(until as u64),
            );
            let message = crate::routing_cooldown::v1_select_refusal_error(&refusal);
            *recorder.chair_select_result.lock().unwrap() = Some(Err(message.clone()));
            let runtime = runtime_with_cooldown_recorder(recorder.clone());
            let id = format!("ct-chair-refused-{timed}");
            let snapshot = seed_panel_snapshot(&runtime, &id, "DESIGN_REVIEW", 3);
            let result = runtime
                .campaign
                .select_and_enter_fanout(runtime.owned_campaign_ports(), &snapshot)
                .await;
            if timed {
                let error = result
                    .err()
                    .expect("a timed selection refusal reaches the drive's wait handling");
                let wait =
                    crate::routing_wait::RoutingWait::select(&error.message, now_ms(), i64::MAX)
                        .unwrap();
                assert_eq!(wait.retry_at, until);
            } else {
                assert!(!result.unwrap());
                let consult = runtime.store.get_consult(&id).unwrap().unwrap();
                assert_eq!(consult.phase, LifecyclePhase::Failed);
                assert_eq!(consult.terminal_reason.as_deref(), Some(message.as_str()));
            }
            assert!(runtime.store.list_panel_rounds(&id).unwrap().is_empty());
            assert!(runtime
                .store
                .get_consult_snapshot(&id)
                .unwrap()
                .unwrap()
                .attempts
                .is_empty());
            assert_eq!(recorder.chair_select_calls.lock().unwrap().len(), 1);
            assert!(recorder.pin_select_calls.lock().unwrap().is_empty());
        }
    }

    #[tokio::test]
    async fn legacy_round_zero_panel_pins_and_slot_zero_inheritance_still_work() {
        for (suffix, meta, expected) in [
            (
                "panel-pin",
                json!({"pins": {"synthesizer": {"model": "old/chair", "variant": "high"}}}),
                ("old/chair", Some("high")),
            ),
            ("no-pin", json!({"width": 3}), ("mock/member-0", None)),
            (
                "null-pin",
                json!({"pins": {"synthesizer": null}}),
                ("mock/member-0", None),
            ),
        ] {
            let recorder = Arc::new(FakeRouteCooldownRecorder::default());
            *recorder.live_synthesizer_pin.lock().unwrap() =
                Some(synthesizer_pin("settings/new", None));
            let runtime = runtime_with_cooldown_recorder(recorder.clone());
            let id = format!("ct-chair-legacy-{suffix}");
            seed_panel_snapshot(&runtime, &id, "DESIGN_REVIEW", 3);
            let panel = PanelRoundInput {
                consult_id: id.clone(),
                round: 0,
                panel_json: serde_json::to_string(&selected_panel(3, None).members).unwrap(),
                runner_up_json: "[]".into(),
                admission_snapshot_ref: "old-panel".into(),
                shortfall_json: None,
                selection_meta_json: Some(meta.to_string()),
            };
            assert!(matches!(
                runtime
                    .store
                    .record_panel_selection(ConsultPhase::Gather, 1, &panel, now_ms())
                    .unwrap(),
                FenceOutcome::Applied(_)
            ));
            let snapshot = runtime.store.get_consult_snapshot(&id).unwrap().unwrap();
            assert!(runtime
                .campaign
                .select_and_enter_fanout(runtime.owned_campaign_ports(), &snapshot)
                .await
                .unwrap());
            let attempt = spare_synthesis_attempt(&runtime, &id).await;
            assert_eq!(
                synthesis_route(&runtime, &attempt),
                (expected.0.into(), expected.1.map(str::to_owned))
            );
            assert!(recorder.chair_select_calls.lock().unwrap().is_empty());
        }
    }

    #[tokio::test]
    async fn a_frozen_synthesizer_pin_is_admitted_by_routing_and_sent_with_its_variant() {
        // Core forwards the pin unchanged from the seated record. Routing
        // decides whether a model in an operator exclude group or on an
        // explicit-only provider may run as a pin; the fake admits this one.
        let id = "ct-pin-admitted";
        let (runtime, recorder) = seat_pinned_consult(
            id,
            Some(synthesizer_pin("explicit-only/excluded-pin", Some("high"))),
        )
        .await;
        assert_eq!(
            policy_width_meta(&runtime, id)["pins"]["synthesizer"],
            json!({"model": "explicit-only/excluded-pin", "variant": "high"})
        );
        *recorder.pin_surface.lock().unwrap() = crate::routing_cooldown::DecisionSurface::V1;
        *recorder.pin_project.lock().unwrap() = Some("project-B".into());
        let attempt = spare_synthesis_attempt(&runtime, id).await;
        assert_eq!(
            synthesis_route(&runtime, &attempt),
            (
                "explicit-only/excluded-pin".to_string(),
                Some("high".to_string())
            )
        );
        let context: Value =
            serde_json::from_str(attempt.registry_context_json.as_deref().unwrap()).unwrap();
        assert_eq!(
            context["decisionId"],
            "pin-decision:explicit-only/excluded-pin"
        );
        assert_eq!(context["decisionSurface"], "v1");
        assert_eq!(context["project_id"], "project-B");
        let calls = recorder.pin_select_calls.lock().unwrap();
        assert_eq!(calls.len(), 1);
        let consult = runtime.store.get_consult(id).unwrap().unwrap();
        let stored = |raw: &str| serde_json::from_str::<Vec<String>>(raw).unwrap();
        assert_eq!(
            calls[0].consumer.as_deref(),
            Some(prefrontal_core::module_name!(".athena.synthesizer"))
        );
        let params = crate::routing_cooldown::public_select_body(calls[0].clone());
        assert!(params.get("runners").is_none());
        assert!(params.get("workload").is_none());
        assert_eq!(calls[0].pin_fallback, None);
        assert_eq!(
            calls[0].pin,
            Some(json!({"model": "explicit-only/excluded-pin", "variant": "high"}))
        );
        assert_eq!(
            calls[0].available_models,
            stored(&consult.available_models_json)
        );
        assert_eq!(
            calls[0].exclude_route_keys,
            stored(&consult.exclude_route_keys_json)
        );
        assert_eq!(
            calls[0].subscription_keys,
            stored(&consult.subscription_keys_json)
        );
        assert_eq!(calls[0].task_id.as_deref(), Some(id));
    }

    #[tokio::test]
    async fn synthesizer_pin_preserves_routing_auth_on_the_frozen_send() {
        for (provider, expected_auth) in [
            (
                "anthropic-platform",
                json!({"method":"apikey", "account":"paid"}),
            ),
            ("anthropic", Value::Null),
        ] {
            let id = format!("ct-synth-auth-{provider}");
            let route = format!("{provider}/claude-opus-5-5");
            let (runtime, _) =
                seat_pinned_consult(&id, Some(synthesizer_pin(&route, Some("high")))).await;
            let attempt = spare_synthesis_attempt(&runtime, &id).await;
            let raw = runtime
                .store
                .get_llm_attempt_payload(&attempt.attempt_id)
                .unwrap()
                .unwrap();
            let send: Value = serde_json::from_str(&raw).unwrap();
            assert_eq!(send["auth"], expected_auth, "{provider}");
            assert_eq!(
                send["model"],
                json!({"provider":"anthropic", "model":"claude-opus-5-5", "variant":"high"})
            );
        }
    }

    #[tokio::test]
    async fn a_cooled_synthesizer_pin_is_not_replaced_by_slot_zero() {
        let id = "ct-pin-cooled";
        let (runtime, recorder) =
            seat_pinned_consult(id, Some(synthesizer_pin("synth/cooled", None))).await;
        set_explicit_verdict_chair_pin(&runtime, id, "synth/cooled");
        recorder
            .cooled_routes
            .lock()
            .unwrap()
            .insert("synth/cooled".to_string());
        let consult = runtime.store.get_consult(id).unwrap().unwrap();
        let round_zero = runtime
            .campaign
            .consult_round_zero(runtime.campaign_ports(), id)
            .unwrap();
        let error = runtime
            .campaign
            .admitted_synthesizer_pin(&consult, round_zero.as_ref())
            .await
            .err()
            .expect("a refused pin cannot fall back");
        assert!(
            error.message.contains("synth/cooled")
                && error.message.contains("no fallback permitted")
        );
        assert_eq!(
            recorder.pin_select_calls.lock().unwrap().len(),
            1,
            "routing was asked and rejected the pin"
        );
    }

    /// Seat a pinned consult, answer every seat and enter Synthesize, so the
    /// next drive asks routing to admit the synthesizer pin.
    async fn pinned_consult_at_synthesis(
        id: &str,
        pin: &str,
    ) -> (Arc<ManagerRuntime>, Arc<FakeRouteCooldownRecorder>) {
        pinned_consult_at_synthesis_with_drive_mode(id, pin, false).await
    }

    async fn pinned_consult_at_synthesis_with_drive_mode(
        id: &str,
        pin: &str,
        manual: bool,
    ) -> (Arc<ManagerRuntime>, Arc<FakeRouteCooldownRecorder>) {
        let (runtime, recorder) =
            seat_pinned_consult_with_drive_mode(id, Some(synthesizer_pin(pin, None)), manual).await;
        let snapshot = runtime.store.get_consult_snapshot(id).unwrap().unwrap();
        assert!(!runtime
            .campaign
            .drive_consult_fanout(runtime.owned_campaign_ports(), &snapshot)
            .await
            .unwrap());
        let snapshot = runtime.store.get_consult_snapshot(id).unwrap().unwrap();
        for attempt in &policy_width_live_fanout(&snapshot) {
            reply_policy_width_seat(&runtime, attempt);
        }
        let snapshot = runtime.store.get_consult_snapshot(id).unwrap().unwrap();
        assert!(runtime
            .campaign
            .drive_consult_fanout(runtime.owned_campaign_ports(), &snapshot)
            .await
            .unwrap());
        let snapshot = runtime.store.get_consult_snapshot(id).unwrap().unwrap();
        assert_eq!(snapshot.consult.phase, LifecyclePhase::Synthesize);
        (runtime, recorder)
    }

    fn set_explicit_verdict_chair_pin(rt: &ManagerRuntime, id: &str, pin: &str) {
        let conn = rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap();
        conn.execute("UPDATE panel_round SET selection_meta_json=json_remove(selection_meta_json, '$.pins') WHERE consult_id=?1 AND round=0", [id]).unwrap();
        conn.execute("UPDATE consult SET effective_config_json=json_set(COALESCE(effective_config_json,'{}'), '$.synthesizer', json(?2)) WHERE consult_id=?1", rusqlite::params![id, json!({"model":pin}).to_string()]).unwrap();
    }

    #[tokio::test]
    async fn consult_synthesizer_credit_refusal_admits_the_same_model_without_a_provider_pin() {
        let id = "ct-pin-held";
        let old = "anthropic-platform/claude-opus-5-5";
        let replacement = "anthropic/claude-opus-5-5";
        let (rt, recorder) = pinned_consult_at_synthesis(id, old).await;
        recorder
            .rejected_pins
            .lock()
            .unwrap()
            .insert(old.into(), "credential_billing_exhausted".into());
        *recorder.chair_select_result.lock().unwrap() = Some(Ok(
            crate::routing_cooldown::RouteSelectResult {
                selected: crate::routing_cooldown::SelectedRoute {
                    model: json!(replacement),
                    route_key: replacement.into(),
                    capacity_key: replacement.into(),
                    prompt_params: json!({"runner": crate::runtime_tests::consult_worktree::consult::test_pin_runner(replacement)}),
                },
                decision_id: "consult-credit-recovery".into(),
                decision_surface: crate::routing_cooldown::DecisionSurface::V1,
            },
        ));

        let snapshot = rt.store.get_consult_snapshot(id).unwrap().unwrap();
        rt.campaign
            .drive_consult_synthesize(rt.owned_campaign_ports(), &snapshot)
            .await
            .unwrap();
        let attempt = synthesis_attempts(&rt, id)
            .pop()
            .expect("the replacement synthesizer runs");
        assert_eq!(synthesis_route(&rt, &attempt), (replacement.into(), None));
        let context: Value =
            serde_json::from_str(attempt.registry_context_json.as_deref().unwrap()).unwrap();
        assert_eq!(context["routeKey"], replacement);
        let detail = rt
            .campaign
            .consult_runtime_consult_get_query_seam(rt.campaign_ports(), json!({"consultId": id}))
            .unwrap();
        let shown = detail["attempts"]
            .as_array()
            .unwrap()
            .iter()
            .find(|row| row["attemptId"] == attempt.attempt_id)
            .unwrap();
        assert_eq!(
            shown["model"],
            json!({"providerID": "anthropic", "modelID": "claude-opus-5-5"})
        );
        let calls = recorder.chair_select_calls.lock().unwrap();
        assert_eq!(
            calls.last().unwrap().pin,
            Some(json!({"model": "claude-opus-5-5"}))
        );
        assert_eq!(calls.last().unwrap().pin_fallback, None);
    }

    #[tokio::test]
    async fn unrelated_consult_recovery_input_does_not_rebuild_a_waiting_verdict_chair() {
        use prefrontal_core_store::background_pass::PassOwner;
        let id = "ct-pin-held";
        let (rt, _) = pinned_consult_at_synthesis(id, "anthropic-platform/claude-opus-5-5").await;
        let conn = rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap();
        let invalid_member = rt
            .store
            .get_consult_snapshot(id)
            .unwrap()
            .unwrap()
            .member_verdicts
            .pop()
            .unwrap()
            .attempt_id;
        conn.execute(
            "UPDATE member_verdict SET verdict_json='{}' WHERE attempt_id=?1",
            [&invalid_member],
        )
        .unwrap();
        let snapshot = rt.store.get_consult_snapshot(id).unwrap().unwrap();
        let history_before = rt.store.panel_round_history_reads_for_test();
        let evidence_before = rt.store.verdict_basis_reads_for_test()[2];
        assert!(!rt
            .campaign
            .drive_consult_synthesize(rt.owned_campaign_ports(), &snapshot)
            .await
            .unwrap());
        assert_eq!(
            rt.store.panel_round_history_reads_for_test() - history_before,
            1
        );
        assert_eq!(
            rt.store.verdict_basis_reads_for_test()[2] - evidence_before,
            1
        );
        assert_eq!(
            serde_json::from_str::<Value>(
                rt.store
                    .get_llm_attempt_lean(&invalid_member)
                    .unwrap()
                    .unwrap()
                    .error_json
                    .as_deref()
                    .unwrap(),
            )
            .unwrap()["code"],
            "member_verdict_decode_failed"
        );
        let chair = synthesis_attempts(&rt, id).pop().unwrap();
        let now = now_ms();
        for attempt in &snapshot.attempts {
            rt.store
                .mark_route_outcome_reported(&attempt.attempt_id, now)
                .unwrap();
        }
        assert!(matches!(
            rt.store
                .transition_llm_attempt(
                    &chair.attempt_id,
                    prefrontal_core::consult::AttemptTrigger::SendAcknowledged,
                    now,
                )
                .unwrap(),
            FenceOutcome::Applied(_)
        ));
        let set_deadline = |deadline| {
            conn.execute(
                "UPDATE llm_attempt SET next_action_at=?2 WHERE attempt_id=?1",
                rusqlite::params![chair.attempt_id, deadline],
            )
            .unwrap();
        };
        let future = now + 3_600_000;
        set_deadline(future);
        let before = rt.store.get_consult_snapshot(id).unwrap().unwrap();
        let mut owner = crate::background_owner::OwnerLoop::new(PassOwner::Consult);
        let pass = || {
            rt.campaign
                .run_consult_owner_pass(rt.owned_campaign_ports())
        };
        // Start from an acknowledged input revision with only the chair deadline armed.
        assert!(owner
            .run_if_due(&rt.store, now, || async { Ok(Some(future)) })
            .await
            .unwrap());
        assert!(!owner
            .run_if_due(&rt.store, now + 30_000, pass)
            .await
            .unwrap());
        let unrelated = "ct-unrelated-wake";
        create_runtime_consult(&rt, unrelated, &[]);
        let _claim = rt.campaign.consult.claim_drive(unrelated).unwrap();

        let evidence_before = rt.store.verdict_basis_reads_for_test();
        let history_before = rt.store.panel_round_history_reads_for_test();
        assert!(owner
            .run_if_due(&rt.store, now + 30_000, || async {
                let writers = rt.store.writer_access_call_count();
                let deadline = pass().await?;
                // Merge and execution history lookups take the store's writer connection.
                assert_eq!(rt.store.writer_access_call_count(), writers);
                Ok(deadline)
            })
            .await
            .unwrap());
        assert_eq!(rt.store.verdict_basis_reads_for_test(), evidence_before);
        assert_eq!(
            rt.store.panel_round_history_reads_for_test(),
            history_before
        );
        assert_eq!(rt.store.get_consult_snapshot(id).unwrap().unwrap(), before);

        let due = now_ms();
        set_deadline(due - 1);
        let reply = r#"{"narrative":"The chair reviewed the panel.","recommendation":[]}"#;
        *rt.campaign.consult_probe_script.lock().unwrap() = Some(completed_probe_script(
            aggregator_reply_read_snapshot(reply, due),
        ));
        rt.campaign
            .run_consult_recovery(rt.owned_campaign_ports())
            .await;
        let replied = rt.store.get_consult_snapshot(id).unwrap().unwrap();
        assert_eq!(
            replied
                .attempts
                .iter()
                .find(|attempt| attempt.attempt_id == chair.attempt_id)
                .unwrap()
                .state,
            LlmAttemptState::Replied
        );
        let result = replied.synthesis_result.unwrap();
        assert!(!result.mechanical);
        let result: Value = serde_json::from_str(&result.result_json).unwrap();
        let frozen: Value =
            serde_json::from_str(chair.registry_context_json.as_deref().unwrap()).unwrap();
        assert_eq!(result["header"], frozen["header"]);
        assert_eq!(result["narrative"], "The chair reviewed the panel.");
        rt.campaign
            .consult_runtime_drive_consult(rt.owned_campaign_ports(), id)
            .await;
        assert_eq!(
            rt.store.get_consult(id).unwrap().unwrap().phase,
            LifecyclePhase::Done
        );
    }

    #[tokio::test]
    async fn permanently_refused_synthesizer_pin_banks_finished_panel_on_the_first_drive() {
        let id = "ct-pin-held";
        let pin = "anthropic-platform/claude-opus-5-5";
        let (runtime, recorder) = pinned_consult_at_synthesis(id, pin).await;
        let before = runtime.store.get_consult_snapshot(id).unwrap().unwrap();
        let expected_refs = before
            .member_verdicts
            .iter()
            .map(|row| row.attempt_id.clone())
            .collect::<BTreeSet<_>>();
        assert!(expected_refs.len() >= 2);
        recorder
            .rejected_pins
            .lock()
            .unwrap()
            .insert(pin.into(), "credential_billing_exhausted".into());

        runtime
            .campaign
            .consult_runtime_drive_consult(runtime.owned_campaign_ports(), id)
            .await;

        let after = runtime.store.get_consult_snapshot(id).unwrap().unwrap();
        assert_eq!(after.consult.phase, LifecyclePhase::Done);
        let verdict = after.synthesis_result.unwrap();
        assert!(verdict.mechanical);
        let result: Value = serde_json::from_str(&verdict.result_json).unwrap();
        assert_eq!(result["degraded"], true);
        assert_eq!(
            serde_json::from_value::<BTreeSet<String>>(result["verdict_refs"].clone()).unwrap(),
            expected_refs
        );
        assert_eq!(
            result["verdicts"].as_array().unwrap().len(),
            expected_refs.len()
        );
        let notice = result["narrative"].as_str().unwrap();
        for term in ["aggregator", pin, "credential_billing_exhausted"] {
            assert!(notice.contains(term), "{notice}");
        }
        assert!(synthesis_attempts(&runtime, id).is_empty());
        assert_eq!(runtime.campaign.consult.drive_failure_strikes(id), None);
        assert_eq!(runtime.store.consult_routing_wait(id).unwrap(), None);
        let calls = recorder.pin_select_calls.lock().unwrap();
        assert_eq!(calls.len(), 1);
        assert_eq!(calls[0].pin_fallback, None);
    }

    /// A verdict chair routing chose whose run is refused for credit reruns once
    /// on the same model through the next account; a second such refusal keeps
    /// the panel's mechanical verdict instead of asking routing again.
    #[tokio::test]
    async fn a_routing_chosen_verdict_chair_refused_for_credit_reruns_once_on_the_same_model() {
        // The panel replies are recorded for this consult id.
        let id = "ct-pin-held";
        let pin = "anthropic-platform/claude-opus-5-5";
        let subscription = "anthropic/claude-opus-5-5";
        let (runtime, recorder) = pinned_consult_at_synthesis(id, pin).await;
        let drive = |runtime: Arc<ManagerRuntime>| async move {
            let snapshot = runtime.store.get_consult_snapshot(id).unwrap().unwrap();
            runtime
                .campaign
                .drive_consult_synthesize(runtime.owned_campaign_ports(), &snapshot)
                .await
                .unwrap()
        };
        let refuse = |runtime: &ManagerRuntime, attempt: &LlmAttemptRecord| {
            let error = json!({"provider": crate::llm_runner_consumer::credential_refusal::low_credit_fixture_error()});
            rusqlite::Connection::open(&runtime.core_ctx.sqlite_path)
                .unwrap()
                .execute(
                    "UPDATE llm_attempt SET state='failed',error_json=?2 WHERE attempt_id=?1",
                    rusqlite::params![attempt.attempt_id, error.to_string()],
                )
                .unwrap();
        };
        assert!(!drive(runtime.clone()).await);
        let first = synthesis_attempts(&runtime, id).pop().unwrap();
        let route_of = |attempt: &LlmAttemptRecord| {
            serde_json::from_str::<Value>(attempt.registry_context_json.as_deref().unwrap())
                .unwrap()["routeKey"]
                .clone()
        };
        assert_eq!(route_of(&first), pin);
        assert_eq!(synthesis_route(&runtime, &first).1, None);
        refuse(&runtime, &first);
        let answer = json!({"runner": crate::runtime_tests::consult_worktree::consult::test_pin_runner(subscription), "variant": "medium"});
        *recorder.chair_select_result.lock().unwrap() =
            Some(Ok(crate::routing_cooldown::RouteSelectResult {
                selected: crate::routing_cooldown::SelectedRoute {
                    model: json!(subscription),
                    route_key: subscription.into(),
                    capacity_key: subscription.into(),
                    prompt_params: answer,
                },
                decision_id: "chair-reselect".into(),
                decision_surface: crate::routing_cooldown::DecisionSurface::V1,
            }));
        let selects_before = recorder.chair_select_calls.lock().unwrap().len();

        assert!(!drive(runtime.clone()).await);

        let attempts = synthesis_attempts(&runtime, id);
        assert_eq!(attempts.len(), 2, "{attempts:?}");
        let rerun = attempts
            .iter()
            .find(|attempt| attempt.attempt_id != first.attempt_id)
            .unwrap();
        assert_eq!(rerun.attempt_n, 2);
        assert_eq!(route_of(rerun), subscription);
        assert_eq!(
            synthesis_route(&runtime, rerun),
            (subscription.to_string(), None),
            "the replacement must not add routing's default variant"
        );
        let context: Value =
            serde_json::from_str(rerun.registry_context_json.as_deref().unwrap()).unwrap();
        assert_eq!(context["decisionId"], "chair-reselect");
        assert_eq!(
            recorder.chair_select_calls.lock().unwrap().len(),
            selects_before + 1
        );
        assert!(runtime
            .store
            .get_consult_snapshot(id)
            .unwrap()
            .unwrap()
            .synthesis_result
            .is_none());

        refuse(&runtime, rerun);
        assert!(drive(runtime.clone()).await);
        assert_eq!(
            synthesis_attempts(&runtime, id).len(),
            2,
            "no third chair run"
        );
        assert_eq!(
            recorder.chair_select_calls.lock().unwrap().len(),
            selects_before + 1,
            "routing is asked once"
        );
        let result = runtime
            .store
            .get_consult_snapshot(id)
            .unwrap()
            .unwrap()
            .synthesis_result
            .unwrap();
        assert!(result.mechanical);
        let result: Value = serde_json::from_str(&result.result_json).unwrap();
        assert_eq!(result["aggregator_failed"], true);
        assert_eq!(result["verdict_refs"], context["verdict_refs"]);
    }

    #[tokio::test]
    async fn pinned_account_wait_far_reset_notifies_once_across_crash_and_fifteen_minute_rechecks()
    {
        // Each test seats the pinned consult in its own fresh store.
        let id = "ct-pin-held";
        let pin = "anthropic-platform/claude-opus-5-5";
        let (mut rt, recorder) = pinned_consult_at_synthesis(id, pin).await;
        set_explicit_verdict_chair_pin(&rt, id, pin);
        let start = now_ms();
        let clock = Arc::new(std::sync::atomic::AtomicI64::new(start));
        let read_clock = clock.clone();
        Arc::get_mut(&mut rt)
            .unwrap()
            .set_consult_recovery_clock_for_tests(Arc::new(move || {
                read_clock.load(Ordering::SeqCst)
            }));
        rt.store.register_inbox_test_heads_for_parents().unwrap();
        let reset = start + 31 * 3_600_000;
        recorder
            .timed_pin_rejections
            .lock()
            .unwrap()
            .insert(pin.into(), ("quota_exhausted".into(), reset));
        rt.campaign
            .consult_runtime_drive_consult(rt.owned_campaign_ports(), id)
            .await;
        let raw = rt.store.consult_routing_wait(id).unwrap().unwrap();
        let mut wait = crate::routing_wait::RoutingWait::from_error_json(Some(&raw)).unwrap();
        let hold = wait.pinned_route.as_ref().unwrap();
        assert_eq!(hold.started_at_ms, start);
        assert!(hold.owner_notified);
        assert_eq!(hold.resets_at_ms, reset);
        assert_eq!(wait.retry_at, start + 15 * 60_000);
        let message: Value = serde_json::from_str(&raw).unwrap();
        assert!(message["message"]
            .as_str()
            .unwrap()
            .contains("is waiting for its pinned model"));
        let effect = format!("notify-consult-pinned-account-wait-{id}-{start}");
        let notice = rt
            .store
            .inbox_core_item_by_key("consult_completion", &effect)
            .unwrap()
            .unwrap();
        let notice_json = serde_json::to_string(&notice.notice).unwrap();
        assert!(notice_json.contains(pin));
        let next = chrono::DateTime::from_timestamp_millis(start + 15 * 60_000)
            .unwrap()
            .to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
        assert!(notice_json.contains(&next));
        rt.campaign
            .consult_runtime_drive_consult(rt.owned_campaign_ports(), id)
            .await;
        assert_eq!(recorder.pin_select_calls.lock().unwrap().len(), 1);

        // Replay the saved pre-acknowledgement metadata as a restart would after
        // the inbox commit succeeded but the wait update did not.
        wait.pinned_route.as_mut().unwrap().owner_notified = false;
        rt.store
            .defer_consult_routing(id, Some(&wait.error_json()), Some(wait.retry_at))
            .unwrap();
        rt.campaign
            .consult_runtime_drive_consult(rt.owned_campaign_ports(), id)
            .await;
        clock.store(start + 15 * 60_000 - 1, Ordering::SeqCst);
        rt.campaign
            .consult_runtime_drive_consult(rt.owned_campaign_ports(), id)
            .await;
        assert_eq!(recorder.pin_select_calls.lock().unwrap().len(), 1);
        clock.store(start + 15 * 60_000, Ordering::SeqCst);
        rt.campaign
            .consult_runtime_drive_consult(rt.owned_campaign_ports(), id)
            .await;
        assert_eq!(
            recorder.pin_select_calls.lock().unwrap().len(),
            2,
            "quota is read again long before the weekly reset"
        );
        let continued = crate::routing_wait::RoutingWait::from_error_json(
            rt.store.consult_routing_wait(id).unwrap().as_deref(),
        )
        .unwrap();
        assert_eq!(
            continued.pinned_route.as_ref().unwrap().started_at_ms,
            start
        );
        assert!(continued.pinned_route.as_ref().unwrap().owner_notified);
        assert_eq!(continued.retry_at, start + 30 * 60_000);
        let detail = rt
            .campaign
            .consult_runtime_consult_get_query_seam(rt.campaign_ports(), json!({"consultId":id}))
            .unwrap();
        assert_eq!(detail["routingWait"]["reason"], "quota_exhausted");
        assert_eq!(
            detail["routingWait"]["pinned_route"]["owner_notified"],
            true
        );
        let replay = rt
            .store
            .inbox_core_item_by_key("consult_completion", &effect)
            .unwrap()
            .unwrap();
        assert_eq!(replay.item_id, notice.item_id);
        let count: i64 = rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap().query_row(
            "SELECT COUNT(*) FROM inbox_item WHERE family='consult_completion' AND json_extract(source_json,'$.consult_id')=?1", [id], |r| r.get(0)).unwrap();
        assert_eq!(count, 1);
        assert!(synthesis_attempts(&rt, id).is_empty());
        assert!(recorder
            .pin_select_calls
            .lock()
            .unwrap()
            .iter()
            .all(|call| call.pin_fallback.is_none()));
    }

    #[tokio::test]
    async fn pinned_account_wait_retries_notice_delivery_for_each_non_spec_kind() {
        for kind in [ConsultKind::Verdict] {
            let rt = runtime();
            let mut consult = create_runtime_consult(&rt, "ct-pin-account-delivery", &[]);
            consult.kind = kind;
            let caller = consult.caller_session.clone();
            consult.caller_session = Some("missing-wait-caller".into());
            let now = now_ms();
            let mut wait = crate::routing_wait::RoutingWait::pinned_route(
                crate::routing_wait::PINNED_ROUTE_WAITING,
                &crate::routing_wait::pinned_route_waiting_message(
                    "synth/pin",
                    "quota_exhausted",
                    now + 31 * 3_600_000,
                ),
                now,
            )
            .unwrap();
            rt.campaign.persist_consult_routing_wait(
                rt.campaign_ports(),
                &consult,
                None,
                &mut wait,
                now,
                None,
            );
            assert!(!wait.pinned_route.as_ref().unwrap().owner_notified);
            let scheduled: i64 = rusqlite::Connection::open(&rt.core_ctx.sqlite_path)
                .unwrap()
                .query_row(
                    "SELECT routing_retry_at FROM consult WHERE consult_id=?1",
                    [&consult.consult_id],
                    |r| r.get(0),
                )
                .unwrap();
            assert_eq!(
                scheduled,
                now + 15 * 60_000,
                "a caller no head lives in waits for the next admission check"
            );
            consult.caller_session = caller;
            rt.store.register_inbox_test_heads_for_parents().unwrap();
            let stored = wait.clone();
            rt.campaign.persist_consult_routing_wait(
                rt.campaign_ports(),
                &consult,
                Some(&stored),
                &mut wait,
                now + 60_000,
                None,
            );
            assert!(wait.pinned_route.as_ref().unwrap().owner_notified);
            assert_eq!(wait.retry_at, now + 15 * 60_000);
        }
    }

    /// After a head moves, its old residence session resolves to no agent, but the
    /// consult's `work_owner` row still names the head, and the consult's
    /// completion notice reaches it through that row. The pinned-account wait
    /// notice reaches the same head.
    #[tokio::test]
    async fn pinned_account_wait_notice_reaches_the_owning_head_after_its_session_moved() {
        let rt = runtime();
        let mut consult = create_runtime_consult(&rt, "ct-pin-account-moved", &[]);
        consult.kind = ConsultKind::Verdict;
        consult.caller_session = Some("session-before-move".into());
        rt.store
            .register_inbox_test_head("head-moved", "opencode", "session-after-move")
            .unwrap();
        let db = rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap();
        db.execute(
            "INSERT OR REPLACE INTO work_owner(kind,id,agent_id,created_at) VALUES('consult',?1,'head-moved',1)",
            [&consult.consult_id],
        )
        .unwrap();
        let start = now_ms();
        let mut wait = crate::routing_wait::RoutingWait::pinned_route(
            crate::routing_wait::PINNED_ROUTE_WAITING,
            &crate::routing_wait::pinned_route_waiting_message(
                "synth/pin",
                "quota_exhausted",
                start + 31 * 3_600_000,
            ),
            start,
        )
        .unwrap();
        rt.campaign.persist_consult_routing_wait(
            rt.campaign_ports(),
            &consult,
            None,
            &mut wait,
            start,
            None,
        );
        let delivered: i64 = db
            .query_row(
                "SELECT COUNT(*) FROM inbox_item WHERE family='consult_completion' AND target_id='head-moved'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(delivered, 1, "the owning head gets the wait notice");
        assert!(wait.pinned_route.as_ref().unwrap().owner_notified);
        let scheduled: i64 = db
            .query_row(
                "SELECT routing_retry_at FROM consult WHERE consult_id=?1",
                [&consult.consult_id],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(scheduled, wait.retry_at);
    }

    /// A consult whose caller session hosts no head and that no head owns gets
    /// one notice attempt per admission check, not one a minute: its next drive
    /// pass is scheduled at the check, not a minute later.
    #[tokio::test]
    async fn pinned_account_wait_notice_with_no_head_waits_for_each_admission_check() {
        let rt = runtime();
        let mut consult = create_runtime_consult(&rt, "ct-pin-account-orphan", &[]);
        consult.kind = ConsultKind::Verdict;
        consult.caller_session = Some("session-nobody-lives-in".into());
        let db = rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap();
        let alarms = || -> i64 {
            db.query_row(
                "SELECT COUNT(*) FROM inbox_alarm WHERE kind LIKE 'consult_completion_%'",
                [],
                |r| r.get(0),
            )
            .unwrap()
        };
        let scheduled = || -> i64 {
            db.query_row(
                "SELECT routing_retry_at FROM consult WHERE consult_id=?1",
                [&consult.consult_id],
                |r| r.get(0),
            )
            .unwrap()
        };
        let start = now_ms();
        let mut wait = crate::routing_wait::RoutingWait::pinned_route(
            crate::routing_wait::PINNED_ROUTE_WAITING,
            &crate::routing_wait::pinned_route_waiting_message(
                "synth/pin",
                "quota_exhausted",
                start + 31 * 3_600_000,
            ),
            start,
        )
        .unwrap();
        rt.campaign.persist_consult_routing_wait(
            rt.campaign_ports(),
            &consult,
            None,
            &mut wait,
            start,
            None,
        );
        assert!(!wait.pinned_route.as_ref().unwrap().owner_notified);
        assert_eq!(alarms(), 1);
        assert_eq!(scheduled(), start + 15 * 60_000);
        assert_eq!(wait.retry_at, start + 15 * 60_000);

        // The next drive pass comes at the admission check, where the notice
        // is tried once more.
        let stored = wait.clone();
        let check = scheduled();
        rt.campaign.persist_consult_routing_wait(
            rt.campaign_ports(),
            &consult,
            Some(&stored),
            &mut wait,
            check,
            None,
        );
        assert_eq!(alarms(), 2);
        assert!(!wait.pinned_route.as_ref().unwrap().owner_notified);
    }

    #[tokio::test]
    async fn pinned_account_wait_near_reset_notifies_after_fifteen_minutes_with_injected_clock() {
        // Each test seats the pinned consult in its own fresh store.
        let id = "ct-pin-held";
        let pin = "anthropic-platform/claude-opus-5-5";
        let (mut rt, recorder) = pinned_consult_at_synthesis(id, pin).await;
        set_explicit_verdict_chair_pin(&rt, id, pin);
        let start = now_ms();
        let clock = Arc::new(std::sync::atomic::AtomicI64::new(start));
        let read_clock = clock.clone();
        Arc::get_mut(&mut rt)
            .unwrap()
            .set_consult_recovery_clock_for_tests(Arc::new(move || {
                read_clock.load(Ordering::SeqCst)
            }));
        rt.store.register_inbox_test_heads_for_parents().unwrap();
        recorder
            .timed_pin_rejections
            .lock()
            .unwrap()
            .insert(pin.into(), ("quota_exhausted".into(), start + 5 * 60_000));
        let effect = format!("notify-consult-pinned-account-wait-{id}-{start}");
        rt.campaign
            .consult_runtime_drive_consult(rt.owned_campaign_ports(), id)
            .await;
        assert!(rt
            .store
            .inbox_core_item_by_key("consult_completion", &effect)
            .unwrap()
            .is_none());
        clock.store(start + 15 * 60_000 - 1, Ordering::SeqCst);
        rt.campaign
            .consult_runtime_drive_consult(rt.owned_campaign_ports(), id)
            .await;
        assert!(rt
            .store
            .inbox_core_item_by_key("consult_completion", &effect)
            .unwrap()
            .is_none());
        clock.store(start + 15 * 60_000, Ordering::SeqCst);
        rt.campaign
            .consult_runtime_drive_consult(rt.owned_campaign_ports(), id)
            .await;
        assert!(rt
            .store
            .inbox_core_item_by_key("consult_completion", &effect)
            .unwrap()
            .is_some());
        let wait = crate::routing_wait::RoutingWait::from_error_json(
            rt.store.consult_routing_wait(id).unwrap().as_deref(),
        )
        .unwrap();
        assert!(wait.pinned_route.as_ref().unwrap().owner_notified);
        assert_eq!(wait.pinned_route.as_ref().unwrap().started_at_ms, start);
    }

    fn synthesis_attempts(runtime: &ManagerRuntime, id: &str) -> Vec<LlmAttemptRecord> {
        let snapshot = runtime.store.get_consult_snapshot(id).unwrap().unwrap();
        snapshot
            .attempts
            .into_iter()
            .filter(|attempt| attempt.phase == ConsultPhase::Synthesize)
            .collect()
    }

    /// A configuration pin means that exact model, so routing refusing it for a
    /// timed wall (here `cooldown_active`, until a time routing names) holds the
    /// consult until that time plus a margin instead of counting a failed drive
    /// pass: twenty such passes used to fail every partition of a consult. While
    /// held, `work show` says what it waits for; once the time passes the pin is
    /// admitted and synthesis runs on it.
    #[tokio::test]
    async fn a_cooldown_refused_synthesizer_pin_holds_until_the_reset_and_then_resumes() {
        let id = "ct-pin-held";
        let pin = "anthropic-platform/claude-opus-5-5";
        let (runtime, recorder) = pinned_consult_at_synthesis(id, pin).await;
        set_explicit_verdict_chair_pin(&runtime, id, pin);
        let reset = now_ms() + 3_600_000;
        recorder
            .timed_pin_rejections
            .lock()
            .unwrap()
            .insert(pin.to_string(), ("cooldown_active".into(), reset));

        for _ in 0..3 {
            runtime
                .campaign
                .consult_runtime_drive_consult(runtime.owned_campaign_ports(), id)
                .await;
        }
        assert_eq!(
            runtime.campaign.consult.drive_failure_strikes(id),
            None,
            "a held pass is not a failed one"
        );
        assert!(
            synthesis_attempts(&runtime, id).is_empty(),
            "the refused pin is not sent"
        );
        assert_eq!(
            runtime.store.get_consult(id).unwrap().unwrap().phase,
            LifecyclePhase::Synthesize
        );
        assert_eq!(
            recorder.pin_select_calls.lock().unwrap().len(),
            1,
            "routing is not asked again before the reset"
        );
        let raw = runtime.store.consult_routing_wait(id).unwrap();
        let wait = crate::routing_wait::RoutingWait::from_error_json(raw.as_deref())
            .expect("a stored hold");
        assert_eq!(
            wait.retry_at,
            reset + crate::routing_wait::PINNED_ROUTE_RETRY_MARGIN_MS
        );
        let next_utc = chrono::DateTime::from_timestamp_millis(wait.retry_at)
            .unwrap()
            .to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
        assert_eq!(
            crate::manager_runtime::pinned_route_hold_message(raw.as_deref()).as_deref(),
            Some(format!(
                "Waiting for {pin}: routing reports it unavailable (cooldown_active). Prefrontal asks routing again at {next_utc} and resumes by itself."
            ).as_str())
        );

        // The reset passes: routing admits the pin and the held retry is due.
        recorder.timed_pin_rejections.lock().unwrap().clear();
        let due = crate::routing_wait::RoutingWait {
            retry_at: now_ms() - 1,
            ..wait
        };
        runtime
            .store
            .defer_consult_routing(id, Some(&due.error_json()), Some(due.retry_at))
            .unwrap();
        runtime
            .campaign
            .consult_runtime_drive_consult(runtime.owned_campaign_ports(), id)
            .await;
        let attempts = synthesis_attempts(&runtime, id);
        assert_eq!(attempts.len(), 1, "synthesis runs once the pin is admitted");
        let context: Value =
            serde_json::from_str(attempts[0].registry_context_json.as_deref().unwrap()).unwrap();
        assert_eq!(
            context["decisionId"],
            format!("pin-decision:{pin}"),
            "synthesis runs on the admitted pin"
        );
        assert_eq!(
            runtime.store.consult_routing_wait(id).unwrap(),
            None,
            "the hold is cleared"
        );
        assert_eq!(
            crate::manager_runtime::pinned_route_hold_message(None),
            None
        );
        assert_eq!(runtime.campaign.consult.drive_failure_strikes(id), None);
    }

    /// An untimed refusal outside the routing contract's known pin reasons
    /// keeps the generic drive-failure path instead of banking a verdict.
    #[tokio::test]
    async fn a_non_account_pin_refusal_with_no_reset_still_counts_a_failed_pass() {
        let id = "ct-pin-excluded";
        let pin = "synth/excluded";
        let (runtime, recorder) = pinned_consult_at_synthesis(id, pin).await;
        recorder
            .rejected_pins
            .lock()
            .unwrap()
            .insert(pin.to_string(), "caller_excluded".into());
        runtime
            .campaign
            .consult_runtime_drive_consult(runtime.owned_campaign_ports(), id)
            .await;
        assert_eq!(runtime.campaign.consult.drive_failure_strikes(id), Some(1));
        assert_eq!(runtime.store.consult_routing_wait(id).unwrap(), None);
        let consult = runtime.store.get_consult(id).unwrap().unwrap();
        let round_zero = runtime
            .campaign
            .consult_round_zero(runtime.campaign_ports(), id)
            .unwrap();
        let error = runtime
            .campaign
            .admitted_synthesizer_pin(&consult, round_zero.as_ref())
            .await
            .err()
            .unwrap();
        assert_ne!(error.code, crate::routing_wait::PINNED_ROUTE_WAITING);
        assert_eq!(
            error.message,
            format!("pinned_route_unavailable: {pin} rejected by routing (caller_excluded); no fallback permitted")
        );
    }

    /// When routing refuses the pinned request itself because its account
    /// allocator cannot choose right now (`account_selection_unavailable`),
    /// the refused pin's message carries that code as routing's cause, and the
    /// drive loop reads it from there: the consult waits and asks again rather
    /// than counting a failed pass.
    #[tokio::test]
    async fn a_pin_refused_while_routing_cannot_choose_an_account_waits_and_asks_again() {
        let id = "ct-pin-allocator-busy";
        let pin = "synth/busy";
        let (runtime, recorder) = pinned_consult_at_synthesis(id, pin).await;
        set_explicit_verdict_chair_pin(&runtime, id, pin);
        recorder
            .rejected_pins
            .lock()
            .unwrap()
            .insert(pin.to_string(), "account_selection_unavailable".into());
        let consult = runtime.store.get_consult(id).unwrap().unwrap();
        let round_zero = runtime
            .campaign
            .consult_round_zero(runtime.campaign_ports(), id)
            .unwrap();
        let error = runtime
            .campaign
            .admitted_synthesizer_pin(&consult, round_zero.as_ref())
            .await
            .err()
            .unwrap();
        assert_eq!(
            error.message,
            format!("pinned_route_unavailable: {pin} rejected by routing (account_selection_unavailable); no fallback permitted"),
            "the refusal reads as before"
        );
        runtime
            .campaign
            .consult_runtime_drive_consult(runtime.owned_campaign_ports(), id)
            .await;
        assert_eq!(runtime.campaign.consult.drive_failure_strikes(id), None);
        let raw = runtime.store.consult_routing_wait(id).unwrap();
        let wait = crate::routing_wait::RoutingWait::from_error_json(raw.as_deref())
            .expect("a stored wait");
        assert_eq!(wait.reason, "account_selection_unavailable");
        assert_eq!(wait.pinned_route.as_ref().unwrap().route, pin);
        assert!(wait.provider_gave_no_reset);
    }

    /// A drive pass that moves a consult with no stored routing wait has nothing
    /// to clear, so it makes no routing-wait write at all.
    #[tokio::test]
    async fn a_drive_pass_with_no_routing_wait_makes_no_clear_write() {
        let id = "ct-no-wait-no-clear";
        let (runtime, _recorder) = pinned_consult_at_synthesis(id, "synth/admitted").await;
        assert_eq!(runtime.store.consult_routing_wait(id).unwrap(), None);
        record_routing_wait_writes(&runtime);
        runtime
            .campaign
            .consult_runtime_drive_consult(runtime.owned_campaign_ports(), id)
            .await;
        assert_eq!(
            synthesis_attempts(&runtime, id).len(),
            1,
            "the synthesis phase driver ran and moved"
        );
        assert_eq!(
            routing_wait_writes(&runtime, id),
            (0, 0),
            "no wait was stored, so none is cleared"
        );
        assert_eq!(runtime.store.consult_routing_wait(id).unwrap(), None);
    }

    #[tokio::test]
    async fn a_drive_pass_held_by_an_unchanged_routing_wait_makes_no_write() {
        let id = "ct-held-wait-no-write";
        let pin = "anthropic/claude-opus-5-5";
        let (runtime, recorder) = pinned_consult_at_synthesis(id, pin).await;
        set_explicit_verdict_chair_pin(&runtime, id, pin);
        // Register the consult caller's head, so the caller's wait notice can
        // deliver instead of retrying every minute.
        runtime
            .store
            .register_inbox_test_heads_for_parents()
            .unwrap();
        recorder.timed_pin_rejections.lock().unwrap().insert(
            pin.to_string(),
            ("account_pool_reserve_limited".into(), now_ms() + 3_600_000),
        );
        runtime
            .campaign
            .consult_runtime_drive_consult(runtime.owned_campaign_ports(), id)
            .await;
        let stored_wait = runtime
            .store
            .consult_routing_wait(id)
            .unwrap()
            .expect("a stored account hold");
        record_routing_wait_writes(&runtime);
        for _ in 0..3 {
            runtime
                .campaign
                .consult_runtime_drive_consult(runtime.owned_campaign_ports(), id)
                .await;
        }
        assert_eq!(
            routing_wait_writes(&runtime, id),
            (0, 0),
            "polling does not rewrite an unchanged hold"
        );
        assert_eq!(
            runtime.store.consult_routing_wait(id).unwrap(),
            Some(stored_wait)
        );
        assert_eq!(recorder.pin_select_calls.lock().unwrap().len(), 1);
    }

    /// A drive pass that moves a consult past a due routing wait still clears
    /// the stored wait, once.
    #[tokio::test]
    async fn a_drive_pass_past_a_due_routing_wait_clears_it() {
        let id = "ct-due-wait-cleared";
        let pin = "synth/held";
        let (runtime, recorder) = pinned_consult_at_synthesis(id, pin).await;
        set_explicit_verdict_chair_pin(&runtime, id, pin);
        recorder.timed_pin_rejections.lock().unwrap().insert(
            pin.to_string(),
            ("cooldown_active".into(), now_ms() + 3_600_000),
        );
        runtime
            .campaign
            .consult_runtime_drive_consult(runtime.owned_campaign_ports(), id)
            .await;
        let raw = runtime.store.consult_routing_wait(id).unwrap();
        let wait = crate::routing_wait::RoutingWait::from_error_json(raw.as_deref())
            .expect("a stored hold");
        recorder.timed_pin_rejections.lock().unwrap().clear();
        let due = crate::routing_wait::RoutingWait {
            retry_at: now_ms() - 1,
            ..wait
        };
        runtime
            .store
            .defer_consult_routing(id, Some(&due.error_json()), Some(due.retry_at))
            .unwrap();
        record_routing_wait_writes(&runtime);
        runtime
            .campaign
            .consult_runtime_drive_consult(runtime.owned_campaign_ports(), id)
            .await;
        assert_eq!(
            synthesis_attempts(&runtime, id).len(),
            1,
            "the synthesis phase driver ran and moved"
        );
        assert_eq!(
            routing_wait_writes(&runtime, id),
            (1, 1),
            "the due wait is cleared once"
        );
        assert_eq!(runtime.store.consult_routing_wait(id).unwrap(), None);
    }

    /// Puts an entry for `id` in every per-consult drive map.
    fn seed_consult_drive_maps(runtime: &ManagerRuntime, id: &str) {
        runtime
            .campaign
            .consult
            .note_drive_failure(id, "transient drive failure");
        runtime
            .campaign
            .consult
            .note_partition_child_skip_cycle(id, true);
        runtime.campaign.consult.note_drive_cap(id, now_ms());
        assert_eq!(runtime.campaign.consult.drive_failure_strikes(id), Some(1));
        assert_eq!(
            runtime.campaign.consult.partition_child_skip_cycles(id),
            Some(1)
        );
        assert!(runtime.campaign.consult.has_drive_cap(id));
    }

    fn assert_no_consult_drive_maps(runtime: &ManagerRuntime, id: &str, path: &str) {
        assert_eq!(
            runtime.campaign.consult.drive_failure_strikes(id),
            None,
            "{path} leaves no failure entry"
        );
        assert_eq!(
            runtime.campaign.consult.partition_child_skip_cycles(id),
            None,
            "{path} leaves no child-skip entry"
        );
        assert!(
            !runtime.campaign.consult.has_drive_cap(id),
            "{path} leaves no drive-cap entry"
        );
    }

    #[tokio::test]
    async fn a_completed_consult_leaves_no_drive_map_entry() {
        let runtime = runtime();
        let id = "ct-maps-completed";
        seed_panel_snapshot(&runtime, id, "EVALUATE", 1);
        rusqlite::Connection::open(&runtime.core_ctx.sqlite_path)
            .unwrap()
            .execute(
                "UPDATE consult SET phase='synthesize' WHERE consult_id=?1",
                [id],
            )
            .unwrap();
        let snapshot = runtime.store.get_consult_snapshot(id).unwrap().unwrap();
        seed_consult_drive_maps(&runtime, id);
        let outcome = runtime
            .campaign
            .terminalize_consult(
                runtime.owned_campaign_ports(),
                &snapshot,
                ConsultPhase::Done,
                "completed",
                None,
            )
            .await
            .unwrap();
        assert!(matches!(outcome, ConsultCasOutcome::Applied { .. }));
        assert_no_consult_drive_maps(&runtime, id, "completion");
    }

    #[tokio::test]
    async fn a_failed_consult_leaves_no_drive_map_entry() {
        let runtime = runtime();
        let snapshot = seed_panel_snapshot(&runtime, "ct-maps-failed", "EVALUATE", 1);
        seed_consult_drive_maps(&runtime, "ct-maps-failed");
        let outcome = runtime
            .campaign
            .terminalize_consult(
                runtime.owned_campaign_ports(),
                &snapshot,
                ConsultPhase::Failed,
                "drive_failure_exhausted after 20 consecutive failed drive passes: x",
                None,
            )
            .await
            .unwrap();
        assert!(matches!(outcome, ConsultCasOutcome::Applied { .. }));
        assert_no_consult_drive_maps(&runtime, "ct-maps-failed", "failure");
    }

    #[tokio::test]
    async fn a_cancelled_consult_leaves_no_drive_map_entry() {
        let runtime = runtime();
        seed_panel_snapshot(&runtime, "ct-maps-cancelled", "EVALUATE", 1);
        seed_consult_drive_maps(&runtime, "ct-maps-cancelled");
        let canceled = runtime
            .campaign
            .athena_cancel_op(
                runtime.owned_campaign_ports(),
                json!({"consultId": "ct-maps-cancelled"}),
            )
            .await
            .unwrap();
        assert_eq!(canceled["state"], "canceled");
        assert_no_consult_drive_maps(&runtime, "ct-maps-cancelled", "cancellation");
    }

    /// A consult ended outside the drive (here by a direct row write, as a
    /// reaper or an abandonment sweep would) is evicted the next time the
    /// drive reads it.
    #[tokio::test]
    async fn a_consult_ended_outside_the_drive_leaves_no_drive_map_entry() {
        let runtime = runtime();
        let id = "ct-maps-abandoned";
        seed_panel_snapshot(&runtime, id, "EVALUATE", 1);
        rusqlite::Connection::open(&runtime.core_ctx.sqlite_path)
            .unwrap()
            .execute("UPDATE consult SET phase='failed', terminal_reason='abandoned', fire_state='ready' WHERE consult_id=?1", [id])
            .unwrap();
        seed_consult_drive_maps(&runtime, id);
        runtime
            .campaign
            .drive_consult(runtime.owned_campaign_ports(), id)
            .await;
        assert_eq!(
            runtime.store.get_consult(id).unwrap().unwrap().phase,
            LifecyclePhase::Failed
        );
        assert_no_consult_drive_maps(&runtime, id, "an outside end");
    }

    /// Paths outside the consult module end consults without evicting them and
    /// never drive them again; the recovery sweep evicts those, and a consult
    /// whose row is gone, while a live consult keeps its entries.
    #[tokio::test]
    async fn the_recovery_sweep_evicts_ended_consults_and_keeps_live_ones() {
        let runtime = runtime();
        seed_panel_snapshot(&runtime, "ct-maps-swept", "EVALUATE", 1);
        seed_panel_snapshot(&runtime, "ct-maps-live", "EVALUATE", 1);
        rusqlite::Connection::open(&runtime.core_ctx.sqlite_path)
            .unwrap()
            .execute("UPDATE consult SET phase='failed', terminal_reason='abandoned' WHERE consult_id='ct-maps-swept'", [])
            .unwrap();
        for id in ["ct-maps-swept", "ct-maps-live", "ct-maps-deleted"] {
            seed_consult_drive_maps(&runtime, id);
        }
        runtime
            .campaign
            .evict_ended_consult_drive_state(runtime.campaign_ports());
        assert_no_consult_drive_maps(&runtime, "ct-maps-swept", "the sweep of an ended consult");
        assert_no_consult_drive_maps(
            &runtime,
            "ct-maps-deleted",
            "the sweep of a missing consult",
        );
        assert_eq!(
            runtime
                .campaign
                .consult
                .drive_failure_strikes("ct-maps-live"),
            Some(1)
        );
        assert_eq!(
            runtime
                .campaign
                .consult
                .partition_child_skip_cycles("ct-maps-live"),
            Some(1)
        );
        assert!(runtime.campaign.consult.has_drive_cap("ct-maps-live"));
    }

    /// A panel seat is not a pin: when the spare that should take a dead seat is
    /// refused by routing for a timed wall, the seat takes the next spare through
    /// the ordinary replacement path, the consult reaches synthesis, and no drive
    /// pass is counted as failed.
    #[tokio::test]
    async fn a_cooldown_refused_seat_route_is_replaced_and_the_consult_reaches_synthesis() {
        let id = "ct-seat-cooled-spare";
        let (runtime, recorder) =
            seat_spare_consult(id, "EVALUATE", evaluate_spare_facts(), None).await;
        assert_eq!(
            policy_width_seats(&runtime, id),
            ["pw/m0", "pw/m1", "pw/m3"]
        );
        recorder.timed_pin_rejections.lock().unwrap().insert(
            "pw/m2".into(),
            ("cooldown_active".into(), now_ms() + 6 * 3_600_000),
        );
        kill_spare_slots(&runtime, id, &[0], SPARE_PROVIDER_REFUSAL).await;
        assert_eq!(
            spare_replacements(&runtime, id),
            [(0, "pw/m4".to_string())],
            "the cooled spare is passed over"
        );
        let snapshot = runtime.store.get_consult_snapshot(id).unwrap().unwrap();
        for attempt in &policy_width_live_fanout(&snapshot) {
            reply_policy_width_seat(&runtime, attempt);
        }
        let snapshot = runtime.store.get_consult_snapshot(id).unwrap().unwrap();
        assert!(runtime
            .campaign
            .drive_consult_fanout(runtime.owned_campaign_ports(), &snapshot)
            .await
            .unwrap());
        let snapshot = runtime.store.get_consult_snapshot(id).unwrap().unwrap();
        assert_eq!(snapshot.consult.phase, LifecyclePhase::Synthesize);
        assert!(!runtime
            .campaign
            .drive_consult_synthesize(runtime.owned_campaign_ports(), &snapshot)
            .await
            .unwrap());
        assert_eq!(synthesis_attempts(&runtime, id).len(), 1);
        assert_eq!(runtime.campaign.consult.drive_failure_strikes(id), None);
        assert_eq!(runtime.store.consult_routing_wait(id).unwrap(), None);
    }

    #[tokio::test]
    async fn editing_the_routing_pin_after_seating_does_not_change_the_seated_consults_pin() {
        let id = "ct-pin-edited";
        let (runtime, recorder) =
            seat_pinned_consult(id, Some(synthesizer_pin("synth/old", Some("high")))).await;
        *recorder.live_synthesizer_pin.lock().unwrap() = Some(synthesizer_pin("synth/new", None));
        let attempt = spare_synthesis_attempt(&runtime, id).await;
        assert_eq!(
            synthesis_route(&runtime, &attempt),
            ("synth/old".to_string(), Some("high".to_string()))
        );
    }

    #[tokio::test]
    async fn a_pre_cut_consult_synthesizes_on_the_pin_in_its_effective_config() {
        let recorder = Arc::new(FakeRouteCooldownRecorder::default());
        *recorder.live_synthesizer_pin.lock().unwrap() =
            Some(synthesizer_pin("synth/routing", None));
        let runtime = runtime_with_cooldown_recorder(recorder.clone());
        let id = "ct-pin-pre-cut";
        seed_panel_snapshot(&runtime, id, "DESIGN_REVIEW", 3);
        let conn = rusqlite::Connection::open(&runtime.core_ctx.sqlite_path).unwrap();
        conn.execute("UPDATE consult SET effective_config_json=?2 WHERE consult_id=?1", rusqlite::params![id,
            json!({"maxPanelSize": 5, "gather": {"maxSteps": 80}, "synthesizer": {"model": "precut/pin", "variant": "max"}}).to_string()]).unwrap();
        drop(conn);
        // A round 0 seated before routing returned pins.
        let seats = (0..3)
            .map(|slot| json!({"routeKey": format!("pw/m{slot}"), "promptParams": {}, "family": format!("family-{slot}")}))
            .collect::<Vec<_>>();
        let panel = PanelRoundInput {
            consult_id: id.into(),
            round: 0,
            panel_json: json!(seats).to_string(),
            runner_up_json: "[]".into(),
            admission_snapshot_ref: "pre-cut-seats".into(),
            shortfall_json: None,
            selection_meta_json: Some(json!({"selection": "mixed"}).to_string()),
        };
        assert!(matches!(
            runtime
                .store
                .record_panel_selection(ConsultPhase::Gather, 1, &panel, now_ms())
                .unwrap(),
            FenceOutcome::Applied(_)
        ));
        let snapshot = runtime.store.get_consult_snapshot(id).unwrap().unwrap();
        assert!(runtime
            .campaign
            .select_and_enter_fanout(runtime.owned_campaign_ports(), &snapshot)
            .await
            .unwrap());
        let attempt = spare_synthesis_attempt(&runtime, id).await;
        assert_eq!(
            synthesis_route(&runtime, &attempt),
            ("precut/pin".to_string(), Some("max".to_string()))
        );
        assert!(recorder.panel_select_calls.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn a_refused_seating_freezes_no_pin_and_a_later_seating_freezes_its_own() {
        // Routing seats one of three with `size_reduced`; core refuses that as
        // panel_unavailable. The stored record keeps routing's policy object,
        // pin included, but nothing is frozen.
        let recorder = Arc::new(FakeRouteCooldownRecorder::default());
        let runtime = runtime_with_cooldown_recorder(recorder.clone());
        let reply = |members: usize, shortfall: Option<Value>, pin: &str| {
            let mut panel = selected_panel(members, shortfall);
            panel.policy = Some(
                json!({"selection": "class_policy", "class": "design_review", "width": 3,
                "pins": {"synthesizer": {"model": pin, "variant": null}}}),
            );
            panel
        };
        *recorder.panel_select_result.lock().unwrap() = Some(Ok(reply(
            1,
            Some(
                json!({"code": "size_reduced", "detail": "only 1 of 3 requested panel slots can be served", "causes": []}),
            ),
            "refused/pin",
        )));
        let refused = "ct-pin-refused";
        let snapshot = seed_panel_snapshot(&runtime, refused, "DESIGN_REVIEW", 3);
        assert!(!runtime
            .campaign
            .select_and_enter_fanout(runtime.owned_campaign_ports(), &snapshot)
            .await
            .unwrap());
        let consult = runtime.store.get_consult(refused).unwrap().unwrap();
        assert_eq!(
            consult.terminal_reason.as_deref(),
            Some("panel_unavailable")
        );
        let round_zero = policy_width_round_zero(&runtime, refused);
        assert_eq!(
            policy_width_meta(&runtime, refused)["pins"]["synthesizer"]["model"],
            "refused/pin"
        );
        assert!(frozen_synthesizer_pin(&consult, Some(&round_zero)).is_none());
        assert!(consult_synthesizer_pin(&consult, Some(&round_zero)).is_none());

        *recorder.panel_select_result.lock().unwrap() = Some(Ok(reply(3, None, "retry/pin")));
        *recorder.live_synthesizer_pin.lock().unwrap() =
            Some(synthesizer_pin("selected/chair", None));
        let retry = "ct-pin-retry";
        let snapshot = seed_panel_snapshot(&runtime, retry, "DESIGN_REVIEW", 3);
        assert!(runtime
            .campaign
            .select_and_enter_fanout(runtime.owned_campaign_ports(), &snapshot)
            .await
            .unwrap());
        let consult = runtime.store.get_consult(retry).unwrap().unwrap();
        let round_zero = policy_width_round_zero(&runtime, retry);
        assert_eq!(
            consult_synthesizer_pin(&consult, Some(&round_zero)).map(|pin| pin.model),
            Some("selected/chair".to_string())
        );
    }

    #[tokio::test]
    async fn a_policy_reload_does_not_reseat_a_seated_round() {
        // Round 0 is seated before the gather; routing's class policy and pin
        // then change. Entering fanout replays the seated round as stored.
        let recorder = Arc::new(FakeRouteCooldownRecorder::default());
        *recorder.live_panel_facts.lock().unwrap() = Some(policy_width_facts(5));
        *recorder.live_synthesizer_pin.lock().unwrap() =
            Some(synthesizer_pin("synth/before", None));
        let runtime = runtime_with_cooldown_recorder(recorder.clone());
        let id = "ct-policy-reload";
        let snapshot = seed_panel_snapshot(&runtime, id, "DIAGNOSE", 3);
        assert_eq!(
            runtime
                .campaign
                .preselect_panel_before_gather(runtime.owned_campaign_ports(), &snapshot)
                .await
                .unwrap(),
            None
        );
        let seated = policy_width_seats(&runtime, id);
        assert_eq!(seated, ["pw/m0", "pw/m1", "pw/m2"]);
        *recorder.live_panel_policy.lock().unwrap() =
            Some(crate::routing_test_fixtures::ClassPanelPolicy {
                top_k: 1,
                by: crate::routing_test_fixtures::PanelOrder::Cost,
                extra: 0,
                extra_by: None,
                floor: None,
            });
        *recorder.live_synthesizer_pin.lock().unwrap() = Some(synthesizer_pin("synth/after", None));
        let snapshot = runtime.store.get_consult_snapshot(id).unwrap().unwrap();
        assert!(runtime
            .campaign
            .select_and_enter_fanout(runtime.owned_campaign_ports(), &snapshot)
            .await
            .unwrap());
        assert_eq!(policy_width_seats(&runtime, id), seated);
        assert_eq!(policy_width_meta(&runtime, id)["width"], 3);
        assert_eq!(recorder.panel_select_calls.lock().unwrap().len(), 1);
        let consult = runtime.store.get_consult(id).unwrap().unwrap();
        assert_eq!(
            consult_synthesizer_pin(&consult, Some(&policy_width_round_zero(&runtime, id)))
                .map(|pin| pin.model),
            Some("synth/before".to_string())
        );
    }

    #[test]
    fn seat_phase_reads_policy_seats_and_defaults_to_top_k() {
        use crate::routing_wire::PanelPhase;
        let meta = json!({"seats": [
            {"slot": 0, "routeKey": "p/a", "reason": "topK", "rank": 1},
            {"slot": 1, "routeKey": "p/b", "reason": "extra", "rank": null},
        ]})
        .to_string();
        assert_eq!(seat_phase(Some(&meta), 0), PanelPhase::TopK);
        assert_eq!(seat_phase(Some(&meta), 1), PanelPhase::Extra);
        assert_eq!(
            seat_phase(Some(&meta), 2),
            PanelPhase::TopK,
            "a slot routing gave no reason for"
        );
        assert_eq!(
            seat_phase(Some(r#"{"selection":"mixed"}"#), 1),
            PanelPhase::TopK,
            "a pre-cut record"
        );
        assert_eq!(seat_phase(None, 0), PanelPhase::TopK);
    }

    #[tokio::test]
    async fn service_tier_consult_plain_and_role_attempts_preserve_route_choice() {
        let rt = runtime();
        rt.set_substrate_config_op(json!({"substrates":{"workloads":{"athena":"broca"}}}))
            .unwrap();
        let consult = create_runtime_consult(&rt, "ct-tier-attempts", &[]);
        let params = json!({"service_tier_chosen":"fast"});
        let plain = rt
            .campaign
            .prepare_consult_attempt(
                rt.owned_campaign_ports(),
                &consult,
                ConsultPhase::Classify,
                -1,
                "plain",
                1,
                "openai/test",
                params.clone(),
                "prompt".into(),
                None,
                json!([]),
                None,
                None,
            )
            .unwrap();
        let material = crate::persona::role::fixture_material("athena.panel_member");
        let role = rt
            .campaign
            .prepare_consult_role_attempt(
                rt.owned_campaign_ports(),
                &consult,
                ConsultPhase::Classify,
                -1,
                "role",
                1,
                "openai/test",
                params,
                "prompt".into(),
                material,
                json!([]),
                None,
                None,
            )
            .unwrap();
        for attempt in [plain, role] {
            let payload: Value = serde_json::from_str(
                &rt.store
                    .get_llm_attempt_payload(&attempt.attempt_id)
                    .unwrap()
                    .unwrap(),
            )
            .unwrap();
            assert_eq!(payload["service_tier"], "fast");
        }
    }
}

mod athena_v2_driver_tests {
    use prefrontal_campaign::consult::reply_contracts::{
        validate_classified_plan, validate_member_verdict,
    };
    use prefrontal_campaign::consult::runtime::{
        classify_consult_prompt, consult_attempt_id, consult_notify_digest, consult_request_prose,
        get_consult_cache_value_for_kind, member_consult_prompt, normalized_panel_class,
        parse_stored_member_verdict, render_mechanical_assessment,
        CLASSIFY_CONSULT_SYSTEM_PROMPT_V3,
    };
    use prefrontal_campaign::gather_evidence::runtime::gather_consult_prompt;
    use prefrontal_core::consult::types::{BasedOnToken, ConsultKind, ConsultPhase};
    use serde_json::{json, Value};

    fn member_output(based_on: Value) -> Value {
        json!({
            "verdict_status": "final",
            "based_on": based_on,
            "claims": [{
                "id": "claim-1",
                "statement": "supported",
                "stance": "support",
                "confidence": 0.8,
                "evidence_refs": ["ev-1"],
                "contra_evidence_refs": []
            }],
            "residual_gaps": [],
            "narrative": "done"
        })
    }

    #[test]
    fn forced_final_round_uses_a_fresh_attempt_identity() {
        let regular = consult_attempt_id("ct", ConsultPhase::Fanout, 3, "slot0:route", 1);
        let forced = consult_attempt_id("ct", ConsultPhase::Fanout, 4, "slot0:route", 1);
        assert_ne!(regular, forced);
        assert!(forced.contains("r4"));
    }

    #[test]
    fn consult_request_prose_unwraps_the_envelope_and_falls_back_to_raw() {
        let envelope =
            r#"{"campaignDeclared":false,"panelSpecOverride":null,"prompt":"Audit the pool plan"}"#;
        assert_eq!(consult_request_prose(envelope), "Audit the pool plan");
        // Non-envelope prompts (raw strings, JSON without a prompt field) pass through.
        assert_eq!(consult_request_prose("plain prose"), "plain prose");
        assert_eq!(consult_request_prose(r#"{"other":1}"#), r#"{"other":1}"#);
    }

    #[test]
    fn classify_and_member_prompts_carry_prose_not_the_request_envelope() {
        let envelope =
            r#"{"campaignDeclared":false,"panelSpecOverride":null,"prompt":"Audit the pool plan"}"#;
        let classify = classify_consult_prompt(envelope);
        assert!(classify.contains("Request: Audit the pool plan"));
        assert!(!classify.contains("campaignDeclared"));
        let member = member_consult_prompt(envelope, None, "PACKAGE", "DIGEST", 0, false);
        assert!(member.contains("REQUEST\nAudit the pool plan"));
        assert!(!member.contains("panelSpecOverride"));
        let gather = gather_consult_prompt(envelope, None);
        assert!(gather.contains("Request: Audit the pool plan"));
        assert!(!gather.contains("campaignDeclared"));
    }

    #[test]
    fn based_on_accepts_package_token_integer_or_citation_lists() {
        assert!(validate_member_verdict(&member_output(json!("P2"))));
        assert!(validate_member_verdict(&member_output(json!(17))));
        assert!(validate_member_verdict(&member_output(json!(["ev-1"]))));
        assert!(!validate_member_verdict(&member_output(json!([17]))));
        // based_on is overwritten at normalization, so any non-empty string passes;
        // an evidence digest must not invalidate the claims that carry it.
        assert!(validate_member_verdict(&member_output(json!(
            "520b244a9ead"
        ))));
        assert!(validate_member_verdict(&member_output(json!("Pbad"))));
        assert!(!validate_member_verdict(&member_output(json!(""))));
        assert!(!validate_member_verdict(&member_output(json!(null))));
    }

    #[test]
    fn claim_confidence_is_admitted_only_in_the_contract_range() {
        // The served contract promises `confidence: <float 0.0..1.0>`; a
        // percentage scale or a negative value used to pass admission and render
        // as an ordinary confidence.
        for (value, admitted) in [
            (json!(0.0), true),
            (json!(1.0), true),
            (json!(0.8), true),
            (json!(42.0), false),
            (json!(-0.1), false),
            (json!(1.001), false),
            (json!("0.8"), false),
            (json!(null), false),
        ] {
            let mut verdict = member_output(json!("P2"));
            verdict["claims"][0]["confidence"] = value.clone();
            assert_eq!(
                validate_member_verdict(&verdict),
                admitted,
                "confidence {value}"
            );
        }
        let mut absent = member_output(json!("P2"));
        absent["claims"][0]
            .as_object_mut()
            .unwrap()
            .remove("confidence");
        assert!(!validate_member_verdict(&absent), "confidence is required");
    }

    #[test]
    fn stored_citation_list_basis_is_normalized_for_synthesis() {
        let mut stored = member_output(json!(["ev-1"]));
        stored["member_id"] = json!("slot0:model");
        stored["round"] = json!(2);
        stored["basis_watermark"] = json!(7);
        let record = prefrontal_core::consult::MemberVerdictRecord {
            round: 2,
            member_key: "slot0:model".to_string(),
            attempt_id: "attempt".to_string(),
            verdict_json: stored.to_string(),
            based_on: 7,
            ingest_flags_json: "[]".to_string(),
        };

        let verdict = parse_stored_member_verdict(&record).expect("citation-list verdict survives");
        assert_eq!(verdict.based_on, BasedOnToken::PackageRound(2));
    }

    #[test]
    fn compact_synthesis_renderer_diets_a_three_member_assessment() {
        let mut verdicts = Vec::new();
        let mut overlaps = Vec::new();
        for member in 0..3 {
            let member_id = format!("slot{member}:provider/model-{member}");
            let claims = (0..20)
                .map(|claim| {
                    json!({
                        "id": format!("claim-{claim}"),
                        "statement": format!("statement {claim} from member {member}"),
                        "stance": "support",
                        "confidence": 0.8,
                        "evidence_refs": [format!("ev-{claim}")],
                        "contra_evidence_refs": []
                    })
                })
                .collect::<Vec<_>>();
            verdicts.push(json!({
                "member_id": member_id,
                "round": 0,
                "verdict_status": "final",
                "based_on": "P0",
                "basis_watermark": 1,
                "claims": claims,
                "residual_gaps": [],
                "narrative": "member narrative"
            }));
        }
        for left_member in 0..3 {
            for left_claim in 0..20 {
                for right_member in (left_member + 1)..3 {
                    for right_claim in 0..20 {
                        overlaps.push(json!({
                            "left_claim_id": format!("slot{left_member}:provider/model-{left_member}::claim-{left_claim}"),
                            "left_member_id": format!("slot{left_member}:provider/model-{left_member}"),
                            "right_claim_id": format!("slot{right_member}:provider/model-{right_member}::claim-{right_claim}"),
                            "right_member_id": format!("slot{right_member}:provider/model-{right_member}"),
                            "jaccard": 0.67
                        }));
                    }
                }
            }
        }
        let mechanical = json!({
            "header": {"rounds_executed": [0], "evidence": "performed"},
            "matrix": {
                "stance_edges": [],
                "evidence_overlap": overlaps,
                "citation_health": [],
                "unresolved_targets": []
            },
            "sentinels": [],
            "disagreement_ratio": 0.1,
            "verdict_refs": ["attempt-a", "attempt-b", "attempt-c"],
            "verdicts": verdicts
        });
        let old_bytes = serde_json::to_vec(&mechanical).unwrap().len();
        let compact = render_mechanical_assessment(&mechanical);
        assert!(
            compact.len() * 5 < old_bytes * 2,
            "{} vs {}",
            compact.len(),
            old_bytes
        );
        let overlap = compact
            .split_once("EVIDENCE OVERLAP (informative pairs only)\n")
            .and_then(|(_, rest)| rest.split_once("\nCITATION HEALTH"))
            .map(|(table, _)| table)
            .expect("overlap table");
        assert!(!overlap.contains("slot0:provider/model-"));
        assert!(!compact.contains("### ev-"));
        assert!(compact.contains("m0 = slot0:provider/model-0"));
    }

    #[test]
    fn classify_system_prompt_carries_vocabulary_and_user_prompt_carries_only_request() {
        // The system prompt is byte-stable and carries the full classify vocabulary,
        // examples, and output-shape contract; the user message carries only the
        // per-consult request payload.
        assert!(CLASSIFY_CONSULT_SYSTEM_PROMPT_V3.contains("schema: the integer 1"));
        // The class vocabulary offers the canonical DESIGN_REVIEW token instead of
        // the older PLAN spelling, which CONSULT_CLASS_ALIASES and the panel-class
        // normalizer both treat as EVALUATE (evaluate budget, panel and iq floor).
        assert!(CLASSIFY_CONSULT_SYSTEM_PROMPT_V3
            .contains("\"AUDIT\" | \"DESIGN_REVIEW\" | \"DIAGNOSE\" | \"EVALUATE\" | \"EXPLAIN\""));
        assert!(!CLASSIFY_CONSULT_SYSTEM_PROMPT_V3.contains("\"PLAN\""));
        assert!(!CLASSIFY_CONSULT_SYSTEM_PROMPT_V3.contains("\"EXPLAIN\" | \"PLAN\""));
        // Every class carries its own definition. A class named without one is
        // unrecoverable for a reading model: an open-ended design request must not
        // fall back to EVALUATE merely because that class has a definition.
        for definition in [
            "* \"AUDIT\": find defects, bugs or risks in existing code or in a specific change",
            "* \"DESIGN_REVIEW\": review, shape or brainstorm a design, architecture or approach before or during implementation, including open-ended design exploration",
            "* \"DIAGNOSE\": explain the cause of an observed failure, error or unexpected behavior",
            "* \"EVALUATE\": compare or measure concrete options against each other",
            "* \"EXPLAIN\": describe how existing code or a system works",
        ] {
            assert!(
                CLASSIFY_CONSULT_SYSTEM_PROMPT_V3.contains(definition),
                "missing class definition: {definition}"
            );
        }
        assert!(CLASSIFY_CONSULT_SYSTEM_PROMPT_V3.contains("panel_spec"));
        assert!(CLASSIFY_CONSULT_SYSTEM_PROMPT_V3.contains("evidence_mode"));
        assert!(!CLASSIFY_CONSULT_SYSTEM_PROMPT_V3.contains("\"route\":\"campaign\""));
        assert!(CLASSIFY_CONSULT_SYSTEM_PROMPT_V3.contains("Example (verdict)"));
        // Every class is decidable from its own line: the campaign definition is
        // stated inside the class description, not only cross-referenced from
        // `route`. A classifier must not need training on that cross-reference to
        // distinguish campaign rows from verdict requests.
        assert!(CLASSIFY_CONSULT_SYSTEM_PROMPT_V3
            .contains("supervised measurable experiment or optimization campaign"));
        assert!(!CLASSIFY_CONSULT_SYSTEM_PROMPT_V3.contains("(for route=campaign use"));
        assert!(!CLASSIFY_CONSULT_SYSTEM_PROMPT_V3.contains("\"SPEC\""));
        assert!(!CLASSIFY_CONSULT_SYSTEM_PROMPT_V3.contains("draft_path"));
        // The system prompt must not carry any per-consult dynamic content.
        assert!(!CLASSIFY_CONSULT_SYSTEM_PROMPT_V3.contains("Request: "));
        let user = classify_consult_prompt(r#"{"prompt":"audit this"}"#);
        assert!(user.contains("Classify the request below per your instructions."));
        // The envelope unwraps to the caller's prose (consult_request_prose).
        assert!(user.contains("Request: audit this"));
        // The user prompt must NOT carry the static schema block.
        assert!(!user.contains("schema: the integer 1"));
        assert!(!user.contains("panel_spec"));
        assert!(!user.contains("Example (verdict)"));
    }

    #[test]
    fn classified_verdict_accepts_design_review_and_legacy_plan() {
        // DESIGN_REVIEW is what the classify prompt now offers, so a verdict
        // carrying it must validate even though it is not a council intent.
        // PLAN stays valid for classifiers trained on the earlier prompt.
        for class in [
            "DESIGN_REVIEW",
            "PLAN",
            "AUDIT",
            "DIAGNOSE",
            "EVALUATE",
            "EXPLAIN",
        ] {
            let plan = json!({
                "schema": 1,
                "route": "verdict",
                "class": class,
                "evidence_mode": "shared",
                "execution_mode": "vocabulary-restricted",
                "panel_spec": { "size": 3, "iq_floor": 70, "diversity": "family", "class": class },
                "gather": true,
            });
            assert!(validate_classified_plan(&plan), "{class} must validate");
        }
        assert_eq!(normalized_panel_class("DESIGN_REVIEW"), "DESIGN_REVIEW");
    }

    #[test]
    fn synthesize_system_prompt_carries_contract_and_user_prompt_carries_only_payload() {
        let material = crate::persona::role::fixture_material("athena.synthesizer");
        let fixed_prefix = material.fixed_prefix();
        assert!(fixed_prefix.contains("narrative"));
        assert!(fixed_prefix.contains("recommendation"));
        assert!(fixed_prefix.contains("namespaced claim IDs"));
        assert!(fixed_prefix.contains("You have no tools"));
        // The role prefix must not carry per-consult dynamic content.
        assert!(!fixed_prefix.contains("EVIDENCE PACKAGE"));
        assert!(!fixed_prefix.contains("MECHANICAL ASSESSMENT"));
    }

    #[test]
    fn consult_notify_digest_reflects_banked_synthesis_result() {
        // A banked aggregator synthesis result carries narrative + recommendation
        // but no top-level "verdict" key: the digest must still report "present".
        let synthesis_result = json!({
            "header": {
                "selectionMeta": {"seatedVariants": [{"routeKey": "anthropic/opus"}]}
            },
            "narrative": "The panel converged on a clear recommendation.",
            "recommendation": [
                {"claim_id": "slot0:claim-1", "statement": "supported"}
            ]
        });
        let digest = consult_notify_digest(&synthesis_result);
        assert!(digest.contains("Verdict: present"), "digest was: {digest}");
    }

    #[test]
    fn consult_notify_digest_reflects_panel_of_one_passthrough_narrative() {
        // A panel-of-1 passthrough result carries narrative but no "verdict" key.
        let passthrough = json!({
            "header": {},
            "label": "panel_of_1",
            "narrative": "single-member verdict"
        });
        let digest = consult_notify_digest(&passthrough);
        assert!(digest.contains("Verdict: present"), "digest was: {digest}");
    }

    #[test]
    fn consult_notify_digest_reflects_verdict_field_from_non_synthesis_path() {
        // The non-synthesis path (consult_result_json) sets result["verdict"].
        let with_verdict = json!({
            "header": {},
            "verdict": {"some": "verdict"}
        });
        let digest = consult_notify_digest(&with_verdict);
        assert!(digest.contains("Verdict: present"), "digest was: {digest}");
    }

    #[test]
    fn consult_notify_digest_reports_none_banked_for_genuinely_verdictless_failure() {
        // A degraded/failed consult with no verdict, narrative, or recommendation.
        let verdictless = json!({
            "header": {"evidence": "degraded(gatherer_failed)"},
            "degraded": true,
            "terminal_reason": "member_died"
        });
        let digest = consult_notify_digest(&verdictless);
        assert!(
            digest.contains("Verdict: none banked"),
            "digest was: {digest}"
        );
        assert!(digest.contains("gatherer failed (evidence degraded)"));
    }

    #[test]
    fn consult_notify_digest_extracts_the_inner_provider_failure_message() {
        let failure = json!({
            "failure": {
                "code": "request_invalid",
                "provider_error": {
                    "class": "permanent",
                    "code": "request_invalid",
                    "message": "400: {\"error\":{\"message\":\"The compiled grammar is too large, which would cause performance issues. Simplify your tool schemas or reduce the number of strict tools.\"}}",
                    "status": 400,
                }
            }
        });
        let digest = consult_notify_digest(&failure);
        assert!(digest.contains("request_invalid"), "{digest}");
        assert!(
            digest.contains(
                "The compiled grammar is too large, which would cause performance issues."
            ),
            "{digest}"
        );
        assert!(
            !digest.contains("{\"error\""),
            "the serialized provider body is not useful to the caller: {digest}"
        );
    }

    #[test]
    fn consult_notify_digest_treats_empty_recommendation_as_not_banked() {
        // An empty recommendation array with no narrative and no verdict is not banked.
        let empty = json!({
            "header": {},
            "recommendation": []
        });
        let digest = consult_notify_digest(&empty);
        assert!(
            digest.contains("Verdict: none banked"),
            "digest was: {digest}"
        );
    }

    #[test]
    fn test_wire_shape_cache_params() {
        for provider in [
            "anthropic/claude-test",
            "anthropic-platform/claude-test",
            "openai/gpt-test",
            "google/antigravity-claude-test",
            "bedrock/claude-test",
        ] {
            let native_provider = provider.split('/').next();
            for phase in [
                ConsultPhase::Classify,
                ConsultPhase::Plan,
                ConsultPhase::Synthesize,
            ] {
                assert_eq!(
                    get_consult_cache_value_for_kind(
                        ConsultKind::Verdict,
                        phase,
                        provider,
                        native_provider
                    ),
                    Some(json!({"mode": "none"}))
                );
            }
            for kind in [ConsultKind::Verdict, ConsultKind::Spec] {
                for phase in [ConsultPhase::Fanout, ConsultPhase::Merge] {
                    let cache =
                        get_consult_cache_value_for_kind(kind, phase, provider, native_provider)
                            .unwrap_or_else(|| json!({}));
                    let had_key = (kind == ConsultKind::Spec && phase == ConsultPhase::Merge)
                        || !crate::llm_runner_consumer::is_anthropic_family(provider);
                    assert_eq!(cache.get("key").is_some(), had_key);
                    assert_eq!(
                        cache.get("ttl"),
                        provider.starts_with("anthropic").then_some(&json!("1h"))
                    );
                    assert!(cache.get("role").is_none());
                    assert!(cache.get("tail").is_none());
                    assert!(cache.get("mode").is_none());
                }
            }
        }
        assert_eq!(
            get_consult_cache_value_for_kind(
                ConsultKind::Verdict,
                ConsultPhase::Gather,
                "anthropic/claude-test",
                Some("anthropic")
            )
            .unwrap()["ttl"],
            "5m"
        );
    }
}
