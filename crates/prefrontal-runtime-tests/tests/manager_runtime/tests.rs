//! Tests of worker liveness and of what the manager does with a runner's answers.

use super::*;
use crate::campaign::SLOW_SWEEP_MS;
use crate::effect_dispatch::EffectDispatchInput;
use crate::gather_evidence::service_items::lineage_usage;
use crate::harness_display::{
    DisplayDeltaIngress, DisplayPartType, DisplayStreamFrame, HarnessV1StreamEvent,
};
pub use crate::library::manager_runtime::tests::*;
use crate::llm_runner_consumer::{
    parse_subscription_event, LlmRunnerDisplayEvent, LlmRunnerLineageRunState,
    LlmRunnerLineageState, LlmRunnerReadPagePart, LlmRunnerReadSnapshot, LlmRunnerRunState,
    LlmRunnerStatusSnapshot,
};
use crate::module_config::{
    ModuleConfig, SUBSTRATE_SCOPE_ORIGIN_PARAM, SUBSTRATE_SCOPE_PROJECT_PARAM,
};
use crate::reconcile_driver::apply_action;
use crate::routing_cooldown::{RouteCooldownRecorder, RouteCooldownUpdate, SelectedRoute};
use crate::routing_wire::RouteOutcome;
use crate::runtime_tests::consult_worktree::consult::{
    create_runtime_consult, FakeRouteCooldownRecorder,
};
use crate::runtime_tests::lifecycle::task_lifecycle::{
    completion_notice, mark_session_error_resume_delivered, mason_plan_spec, operational_notice,
    parent_notices, provider_retry_fixture, rearm_pending_error, record_answered_parent_ask,
    register_parent_heads, seed_admitted_mason_plan, seed_finalize_rejection_campaign,
    seed_running_routed_session, task_with_parent, unconditional_sweep_declaration,
    unconditional_sweep_message, BrocaWorkerTest, ACCESS_DENIED_SESSION_ERROR,
    CAPACITY_SESSION_ERROR, GENERIC_SESSION_ERROR, WEBSOCKET_1006_SESSION_ERROR,
};
use crate::runtime_tests::spec_campaign::gather_evidence::{assistant_message, init_git_repo};
use crate::test_runtime::store_rows::sqlite_total_rows;
use crate::work_run_state::parse_llm_runner_run_state;
use crate::work_view_render;
use crate::worktree::task_checkout::parse_worktree;
use prefrontal_base::clock::now_ms;
use prefrontal_base::llm_runner_consumer::service_items::{
    latest_assistant_reply, latest_assistant_text, record_mason_submission,
    route_identity_for_task, route_outcome_for_terminal, routing_select_input,
    runner_transcript_page, runner_transcript_part, short_call_status_outcome,
    silent_provider_hang_duration_ms, structured_rate_limit_signal, RunnerToolOutcome,
    ShortCallError,
};
use prefrontal_base::task_lifecycle::broca_provider_retry::*;
use prefrontal_base::task_lifecycle::broca_resume::*;
use prefrontal_base::task_lifecycle::work_delivery_items::*;
use prefrontal_base::task_lifecycle::work_launch_items::*;
use prefrontal_base::task_lifecycle::work_prompt_items::*;
use prefrontal_base::task_lifecycle::work_recovery_items::*;
use prefrontal_base::task_lifecycle::work_service::WorkService;
use prefrontal_base::task_lifecycle::work_session_items::*;
use prefrontal_base::task_lifecycle::work_settlement_items::*;
use prefrontal_base::worker_liveness::service_items::{
    committed_idle_finalize_action, committed_idle_finalize_state,
    completed_undeclared_worktree_observation, completed_undeclared_worktree_observation_with,
    newest_assistant_is_open, newest_assistant_message, newest_assistant_recency,
    pending_tool_busy, pending_tool_busy_without_provider_boundary, probe_liveness_concurrently,
    revival_generation_check_state, run_declaration_block, silent_stall_observation_state,
    silent_stall_release_probe_due, task_has_commit_contract, transport_resume_dead_error,
    transport_resume_dead_worktree_trailer, transport_resume_liveness_action,
    undeclared_idle_finalize_action, undeclared_idle_finalize_effect_id,
    undeclared_idle_finalize_prompt, undeclared_idle_finalize_state, undeclared_idle_message_id,
    worker_nudge_payload, worker_post_prompt_activity, worker_post_prompt_needs_host_observation,
    write_committed_idle_finalize_state, write_revival_generation_check_state, AssistantCheckpoint,
    CommittedIdleFinalizeAction, CommittedIdleFinalizeState, MasonReportRetryEvent,
    RevivalGenerationCheckState, SilentStallState, TransportResumeLivenessAction,
    UndeclaredIdleFinalizeAction, UndeclaredIdleFinalizeState, WorkerLivenessObservation,
    COMMITTED_IDLE_FINALIZE_ESCALATION_MS, COMMITTED_IDLE_FINALIZE_PROMPT,
    DEAD_OPEN_CONSECUTIVE_PROBES, DEAD_OPEN_SUSTAINED_MS, FAILURE_DETAIL_STALE_MS,
    LIVENESS_PROBE_CONCURRENCY, OPEN_ASSISTANT_DEFER_MAX_MS, SESSION_ERROR_CONTINUATION_PROMPT,
    SILENT_STALL_RELEASE_COOLDOWN_MS, STALL_TERMINALIZE_AFTER_MS, TRANSPORT_AUTO_RESUME_MAX,
    UNCONDITIONAL_COMPLETION_SWEEP_INTERVAL_MS, UNCONDITIONAL_COMPLETION_SWEEP_LIMIT,
    UNCONDITIONAL_COMPLETION_SWEEP_STALE_MS, WORKER_POST_PROMPT_QUIET_MS,
};
use prefrontal_base::worker_liveness::worker_liveness_service_stalls::update_stall_soft_gate;
use prefrontal_campaign::consult::query_items::token_usage_rollup;
use prefrontal_core::ask::store::AskStore;
use prefrontal_core::consult::payload_digest;
use prefrontal_core::consult::store::ConsultStore;
use prefrontal_core::consult::types::{ConsultPhase, PrepareLlmAttemptInput};
use prefrontal_core::effects::dispatch::DispatchOutcome;
use prefrontal_core::effects::store::{EffectStore, RecordOutcome};
use prefrontal_core::effects::types::{EffectIntent, EffectStatus, RecordIntentInput};
use prefrontal_core::effects::{ReconcileAction, ReconcileBackoff};
use prefrontal_core::harness::HarnessRunObservation;
use prefrontal_core::manager::candidacy::{
    apply_event_to_candidacy, CandidateReason, SessionCandidacy,
};
use prefrontal_core::manager::canonical::{
    CanonicalEvent, CanonicalMessage, CanonicalPart, MessageOrder, StopReason, ToolCallState,
};
use prefrontal_core::manager::completion_gate::CompletionDecision;
use prefrontal_core::manager::rate_limit::{
    capture_rate_limit_signal, ProviderWallClass, RateLimitKind,
};
use prefrontal_core::manager::session_status::{CanonicalStatus, WaitingOn};
use prefrontal_core::manager::store::{
    ManagerTaskStore, TaskCasOutcome, TaskStateUpdate, WorktreeCasOutcome,
};
use prefrontal_core::manager::task_record::{
    ManagerTaskRecord, RecordTaskInput, SnapshotTaskResultInput,
};
use prefrontal_core::manager::task_state::TaskTransitionEvent;
use prefrontal_core::manager::{WorkerSubstrate, BROCA_SUBSTRATE_OWNER};
use prefrontal_core::work_graph::store::WorkGraphStore;
use prefrontal_core::work_graph::types::WorkItemType;
use prefrontal_process::Command;
use serde_json::{json, Value};
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex};
use std::time::Duration;

mod computer_sleep_tests;

#[tokio::test]
async fn internal_transcript_reader_keeps_newest_and_exact_message_fallback() {
    let rt = runtime();
    let session = "oneshot-internal-transcript";
    rt.core_ctx
        .session_activity_states
        .lock()
        .unwrap()
        .insert(session.into(), ("idle", 1));
    let calls = Arc::new(Mutex::new(Vec::new()));
    let observed_calls = Arc::clone(&calls);
    let consumer =
        crate::runtime_tests::runner::llm_runner_consumer::transcript_claim_consumer_for_test(
            Arc::new(move |params| {
                let mut calls = observed_calls.lock().unwrap();
                calls.push(params["from_ordinal"].as_u64());
                let messages = if calls.len() == 2 {
                    json!([])
                } else {
                    json!([{"ordinal": 17, "mid": "m17", "message": {
                        "role": "assistant", "content": [{"type": "text", "text": "kept summary"}]
                    }}])
                };
                json!({"messages": messages, "history_version": 1, "incarnation": "internal-read", "lineage_state": {}})
            }),
        );
    rt.work.set_llm_runner_consumer_for_test(Arc::new(consumer));

    let newest = rt
        .work
        .read_session_transcript(json!({"session": session}))
        .await
        .unwrap();
    assert_eq!(newest["messages"][0]["text"], "kept summary");
    assert!(newest.get("fullContentUnavailable").is_none());

    let exact = rt
        .read_work_transcript(json!({"session": session, "messageOrdinal": 17}))
        .await
        .unwrap();
    assert_eq!(exact["messages"][0]["text"], "kept summary");
    assert_eq!(
        exact["fullContentUnavailable"],
        "source no longer contains message [17]"
    );
    assert_eq!(*calls.lock().unwrap(), [None, Some(17), Some(17)]);
    prefrontal_base::test_support::full_message::assert_unavailable_rendered(exact, 17).await;
}

#[test]
fn cache_write_split_consult_and_spec_usage_summaries_preserve_totals() {
    use crate::broca_cache_write_split_samples::{Sample, PAIRS};
    for pair in PAIRS {
        for (surface, before, after) in pair.bodies() {
            let summary = |bytes| {
                let body = Sample::body(bytes);
                let attempt = usage_attempt(
                    "cache-run",
                    None,
                    json!({"provider":"stub", "model":"claude-sonnet"}),
                    Some(body["usage"].clone()),
                );
                let consult = token_usage_rollup(std::slice::from_ref(&attempt));
                let spec = crate::spec::spend::breakdown(&[attempt]);
                (consult, serde_json::to_value(spec).unwrap())
            };
            let old = summary(before);
            let new = summary(after);
            assert_eq!(new, old, "{} {surface}", pair.name);
            let expected = pair.expected_usage();
            for row in [&new.0["total"], &new.0["models"][0]] {
                assert_eq!(row["calls"], 1);
                assert_eq!(row["unmeasured"], 0);
                assert_eq!(row["input"], expected.input_tokens);
                assert_eq!(row["cacheWrite"], expected.cache_write_tokens);
                assert_eq!(row["output"], expected.output_tokens);
            }
            assert_eq!(new.1.as_array().unwrap().len(), 1);
            assert_eq!(new.1[0]["cache_write_tokens"], expected.cache_write_tokens);
            assert_eq!(new.1[0]["input_tokens"], expected.input_tokens);
            assert_eq!(new.1[0]["output_tokens"], expected.output_tokens);
        }
    }
}

#[test]
fn token_usage_rollup_counts_unmeasured_attempts_and_groups_route_keys() {
    let measured = json!({
        "input_tokens": 10,
        "cached_input_tokens": 2,
        "cache_write_tokens": 3,
        "output_tokens": 4,
        "reasoning_tokens": 5,
        "retries_used": 2,
    });
    let attempts = vec![
        usage_attempt(
            "fallback-measured",
            None,
            json!({ "provider": "openai", "model": "gpt-test" }),
            Some(measured),
        ),
        usage_attempt(
            "fallback-unmeasured",
            None,
            json!({ "provider": "openai", "model": "gpt-test" }),
            None,
        ),
        usage_attempt(
            "fanout-measured",
            Some(json!({ "member": { "routeKey": "anthropic/claude-test" } })),
            json!({ "provider": "ignored", "model": "ignored" }),
            Some(json!({
                "input_tokens": 7,
                "cached_input_tokens": 1,
                "cache_write_tokens": 0,
                "output_tokens": 6,
                "reasoning_tokens": 0,
            })),
        ),
    ];

    let rollup = token_usage_rollup(&attempts);
    assert_eq!(rollup["total"]["calls"], json!(3));
    assert_eq!(rollup["total"]["unmeasured"], json!(1));
    assert_eq!(rollup["total"]["retriesUsed"], json!(2));
    assert_eq!(rollup["total"]["input"], json!(17));
    assert_eq!(rollup["total"]["cachedInput"], json!(3));
    assert_eq!(rollup["total"]["cacheWrite"], json!(3));
    assert_eq!(rollup["total"]["output"], json!(10));
    assert_eq!(rollup["total"]["reasoning"], json!(5));

    let models = rollup["models"].as_array().expect("model rows");
    let fallback = models
        .iter()
        .find(|row| row["model"] == json!({ "provider": "openai", "model": "gpt-test" }))
        .expect("fallback model row");
    // This assertion makes silently dropping NULL usage attempts from calls fail the test.
    assert_eq!(fallback["calls"], json!(2));
    assert_eq!(fallback["unmeasured"], json!(1));
    let fanout = models
        .iter()
        .find(|row| row["model"] == json!("anthropic/claude-test"))
        .expect("fanout route row");
    assert_eq!(fanout["calls"], json!(1));
    assert_eq!(fanout["input"], json!(7));
}

#[test]
fn future_lineage_usage_is_recorded_without_changing_absent_read_behavior() {
    let runtime = runtime();
    let consult = create_runtime_consult(&runtime, "consult-read-usage", &[]);
    let prepare = |attempt_id: &str| {
        let send_payload_json =
            json!({ "model": { "provider": "test", "model": "model" } }).to_string();
        PrepareLlmAttemptInput {
            attempt_id: attempt_id.to_string(),
            consult_id: consult.consult_id.clone(),
            phase: ConsultPhase::Classify,
            round: -1,
            subject_key: attempt_id.to_string(),
            attempt_n: 1,
            input_evidence_watermark: 0,
            payload_digest: payload_digest(&send_payload_json).unwrap(),
            send_payload_json,
            registry_context_json: None,
            session_id: format!("session-{attempt_id}"),
            send_id: format!("send-{attempt_id}"),
            next_action_at: 1,
        }
    };
    let future = prepare("attempt-future-usage");
    let absent = prepare("attempt-absent-usage");
    runtime.store.prepare_llm_attempt(&future, 1).unwrap();
    runtime.store.prepare_llm_attempt(&absent, 1).unwrap();

    let future_read = LlmRunnerReadSnapshot {
        messages: Vec::new(),
        lineage_state: LlmRunnerLineageState {
            usage: Some(json!({
                "inputTokens": 8,
                "cachedInputTokens": 2,
                "cacheWriteTokens": 1,
                "outputTokens": 3,
                "reasoningTokens": 4,
            })),
            ..Default::default()
        },
    };
    let usage = lineage_usage(&future_read).expect("future lineage usage");
    runtime
        .store
        .record_attempt_usage(
            &future.attempt_id,
            Some(&usage.as_json_value().to_string()),
            2,
        )
        .unwrap();
    let absent_read = LlmRunnerReadSnapshot {
        messages: Vec::new(),
        lineage_state: LlmRunnerLineageState::default(),
    };
    assert_eq!(lineage_usage(&absent_read), None);
    assert!(!runtime
        .store
        .record_attempt_usage(&absent.attempt_id, None, 2)
        .unwrap());
    assert_eq!(
        runtime
            .store
            .get_llm_attempt(&future.attempt_id)
            .unwrap()
            .unwrap()
            .usage_json,
        Some(usage.as_json_value().to_string())
    );
    assert_eq!(
        runtime
            .store
            .get_llm_attempt(&absent.attempt_id)
            .unwrap()
            .unwrap()
            .usage_json,
        None
    );
}

#[test]
fn model_key_reduces_the_launch_object_form_to_provider_slash_model() {
    // The launch path stores the whole model params object; the slot key must be
    // "provider/model" so per-provider concurrency limits match. The raw-object
    // fallback used to leak the JSON blob as the key, bucketing every task at the
    // builtin default and ignoring configured provider limits.
    let object_form = r#"{"modelID":"gpt-5.6-sol","providerID":"openai","variant":"xhigh"}"#;
    assert_eq!(model_key_from_json(Some(object_form)), "openai/gpt-5.6-sol");
    // The two pre-existing shapes stay as they were.
    assert_eq!(
        model_key_from_json(Some(r#""openai/gpt-5.6-sol""#)),
        "openai/gpt-5.6-sol"
    );
    assert_eq!(
        model_key_from_json(Some("openai/gpt-5.6-sol")),
        "openai/gpt-5.6-sol"
    );
    assert_eq!(model_key_from_json(None), "");
}

#[test]
fn runner_tool_results_never_ride_as_parts_and_fold_size_and_error_into_the_call() {
    // A result body, error or not, is never served: worker command and file
    // output must not reach the phone. Its size and error flag ride on the
    // call part it answers instead.
    let runaway = "e".repeat(64 * 1024 + 1);
    assert_eq!(
        runner_transcript_part(
            &LlmRunnerReadPagePart::Canonical(CanonicalPart::ToolResult {
                call_id: None,
                content: json!(runaway),
                is_error: true,
            }),
            Some(RunnerToolOutcome {
                output_bytes: 7,
                is_error: true,
            }),
            "assistant",
        ),
        None
    );
    let call = LlmRunnerReadPagePart::Canonical(CanonicalPart::ToolCall {
        name: "bash".to_string(),
        in_flight: None,
        input: json!({ "command": "false" }),
        state: None,
        call_id: None,
        started_at: None,
    });
    assert_eq!(
        runner_transcript_part(
            &call,
            Some(RunnerToolOutcome {
                output_bytes: runaway.len(),
                is_error: true,
            }),
            "assistant",
        ),
        Some(json!({
            "type": "tool",
            "tool": "bash",
            "arguments": r#"{"command":"false"}"#,
            "argumentsTruncated": false,
            "outputBytes": runaway.len(),
            "isError": true,
        }))
    );
    assert_eq!(
        runner_transcript_part(
            &call,
            Some(RunnerToolOutcome {
                output_bytes: 0,
                is_error: false,
            }),
            "assistant",
        )
        .unwrap()
        .get("isError"),
        None,
        "a succeeded call carries no error flag, as in the OpenCode arm"
    );
}

#[test]
fn runner_transcript_parts_shape_is_pinned_module_side() {
    let parts = [
        LlmRunnerReadPagePart::Canonical(CanonicalPart::Text {
            text: "visible".to_string(),
        }),
        LlmRunnerReadPagePart::Canonical(CanonicalPart::ToolCall {
            name: "bash".to_string(),
            in_flight: None,
            input: json!({ "command": "pwd" }),
            state: Some(ToolCallState::Completed),
            call_id: None,
            started_at: None,
        }),
        LlmRunnerReadPagePart::Canonical(CanonicalPart::ToolResult {
            call_id: None,
            content: json!("done"),
            is_error: false,
        }),
        LlmRunnerReadPagePart::Unknown {
            raw_kind: "future_part".to_string(),
            raw: json!({"type": "future_part", "text": "future bytes"}),
        },
    ]
    .iter()
    .filter_map(|part| runner_transcript_part(part, None, "assistant"))
    .collect::<Vec<_>>();

    assert_eq!(
        Value::Array(parts),
        json!([
            { "type": "text", "text": "visible" },
            {
                "type": "tool",
                "tool": "bash",
                "arguments": r#"{"command":"pwd"}"#,
                "argumentsTruncated": false,
            },
        ])
    );
}

#[test]
fn thalamus_host_rows_v2_transcript_and_quoted_reply() {
    use crate::llm_runner_consumer::synthetic_host_codes_0848_tests as samples;

    for (code, entry, _, _) in samples::thalamus_host_rows_v2() {
        let raw = samples::page(entry.clone());
        let page = crate::llm_runner_consumer::read_page_from_wire_value(raw.clone()).unwrap();
        let transcript = runner_transcript_page(page);
        assert_eq!(
            transcript["messages"].as_array().unwrap().len(),
            1,
            "{code}"
        );
        assert_eq!(
            transcript["messages"][0]["parts"],
            json!([{
                "type":"text", "text":entry["message"]["text"], "host":true, "host_code":code
            }]),
            "{code}"
        );
        let canonical = crate::llm_runner_consumer::read_snapshot_from_wire_value(raw).unwrap();
        assert!(
            latest_assistant_reply(&canonical.messages).is_none(),
            "{code}"
        );
        assert!(
            latest_assistant_text(&canonical.messages).is_none(),
            "{code}"
        );
    }
}

#[test]
fn synthetic_host_codes_0848_transcript_retains_read_host_text_and_refuses_system_row() {
    use crate::llm_runner_consumer::synthetic_host_codes_0848_tests as samples;

    let sample = samples::sample();
    for case in [&sample["cases"][0], &sample["invalid_cases"][0]] {
        let raw = samples::page(case["read"].clone());
        let page = crate::llm_runner_consumer::read_page_from_wire_value(raw.clone()).unwrap();
        let transcript = runner_transcript_page(page);
        if case["read"]["role"] == "synthetic" {
            assert_eq!(transcript["messages"][0]["role"], "synthetic");
            assert_eq!(
                transcript["messages"][0]["parts"],
                json!([{
                    "type":"text", "text":case["row"]["text"], "host":true,
                    "host_code":"continued_after_interruption"
                }])
            );
        } else {
            assert_eq!(transcript["messages"], json!([]));
        }
        let canonical = crate::llm_runner_consumer::read_snapshot_from_wire_value(raw).unwrap();
        assert!(latest_assistant_reply(&canonical.messages).is_none());
        assert!(latest_assistant_text(&canonical.messages).is_none());
    }
}

#[test]
fn host_parts_0846_phone_transcript_preserves_host_thinking_marks() {
    use crate::runtime_tests::runner::llm_runner_consumer_host_parts_0846 as samples;

    for index in [4, 5] {
        let page =
            crate::llm_runner_consumer::read_page_from_wire_value(samples::page(index)).unwrap();
        let reply = runner_transcript_page(page);
        let first = &reply["messages"][0]["parts"][0];
        assert_eq!(reply["messages"][0]["role"], "assistant");
        assert_eq!(first["type"], "reasoning");
        assert!(!first["text"]
            .as_str()
            .unwrap()
            .contains(&samples::marker(index)));
        assert!(first["text"].as_str().unwrap().contains('\u{2060}'));
        assert_eq!(first["host"], true);
        assert_eq!(first["host_code"], "server_fallback");
        assert!(reply["messages"][0].get("model_fallback").is_none());
    }
}

#[test]
fn host_parts_0846_reasoning_profile_retains_host_marks_and_has_no_host_only_reply() {
    use crate::runtime_tests::runner::llm_runner_consumer_host_parts_0846 as samples;

    let mixed =
        crate::llm_runner_consumer::read_snapshot_from_wire_value(samples::reasoning_page(4))
            .unwrap();
    assert_eq!(
        latest_assistant_text(&mixed.messages).as_deref(),
        Some("The model's reply.")
    );
    let host_only =
        crate::llm_runner_consumer::read_snapshot_from_wire_value(samples::reasoning_page(5))
            .unwrap();
    assert!(latest_assistant_reply(&host_only.messages).is_none());
    let page =
        crate::llm_runner_consumer::read_page_from_wire_value(samples::reasoning_page(4)).unwrap();
    let phone = runner_transcript_page(page);
    assert_eq!(
        phone["messages"][0]["parts"][0],
        json!({"type":"reasoning","text":"\u{2060}","host":true,"host_code":"server_fallback"})
    );
}

#[test]
fn host_parts_0846_phone_transcript_does_not_quote_unknown_parts() {
    let mut raw = crate::runtime_tests::runner::llm_runner_consumer_host_parts_0846::page(4);
    raw["messages"][0]["message"]["content"] = json!([
        {"type":"future-part", "text":"Not model words"},
        {"type":"text", "text":"Model reply"}
    ]);
    let page = crate::llm_runner_consumer::read_page_from_wire_value(raw).unwrap();
    let reply = runner_transcript_page(page);
    assert_eq!(
        reply["messages"][0]["parts"],
        json!([{"type":"text", "text":"Model reply"}])
    );
}

#[test]
fn host_parts_0846_pass_published_reply_harvest_hides_host_only_and_mixed_thinking() {
    use crate::runtime_tests::runner::llm_runner_consumer_host_parts_0846 as samples;

    assert_eq!(
        latest_assistant_text(&samples::snapshot(4).messages).as_deref(),
        Some("The model's reply.")
    );
    assert!(latest_assistant_reply(&samples::snapshot(5).messages).is_none());
    assert_eq!(
        latest_assistant_text(&samples::snapshot(6).messages).as_deref(),
        Some("A replacement reply.")
    );
}

#[test]
fn latest_assistant_text_skips_trailing_reasoning_only_messages() {
    let mut messages = vec![assistant_message("final answer")];
    messages.push(CanonicalMessage {
        notice: false,
        message_id: None,
        role: "assistant".into(),
        parts: vec![CanonicalPart::Reasoning {
            text: "encrypted reasoning echo".into(),
        }],
        created_at: 0,
        completed_at: None,
        seq: None,
        is_compaction: false,
        error: None,
    });
    assert_eq!(
        latest_assistant_text(&messages).as_deref(),
        Some("final answer")
    );
}

#[test]
fn latest_assistant_reply_orders_same_millisecond_bursts() {
    for last in [10, 100] {
        let messages: Vec<_> = ((last - 2)..=last)
            .rev()
            .map(|ordinal| CanonicalMessage {
                notice: false,
                message_id: None,
                role: "assistant".into(),
                parts: vec![CanonicalPart::Text {
                    text: ordinal.to_string(),
                }],
                created_at: 1_000,
                completed_at: Some(1_000),
                seq: Some(prefrontal_core::manager::canonical::MessageOrder::Ordinal(
                    ordinal,
                )),
                is_compaction: false,
                error: None,
            })
            .collect();
        assert_eq!(latest_assistant_text(&messages), Some(last.to_string()));
    }
}

#[test]
fn latest_assistant_text_ignores_codex_reasoning_parts_in_terminal_shape() {
    let messages = vec![CanonicalMessage {
        notice: false,
        message_id: None,
        role: "assistant".into(),
        parts: vec![
            CanonicalPart::Reasoning {
                text: "sealed-1".into(),
            },
            CanonicalPart::Reasoning {
                text: "sealed-2".into(),
            },
            CanonicalPart::Reasoning {
                text: "sealed-3".into(),
            },
            CanonicalPart::Text {
                text: "{\"proposal\":true}".into(),
            },
        ],
        created_at: 0,
        completed_at: None,
        seq: None,
        is_compaction: false,
        error: None,
    }];
    assert_eq!(
        latest_assistant_text(&messages).as_deref(),
        Some(r#"{"proposal":true}"#)
    );
}

#[test]
fn llm_oneshot_status_outcome_fails_fast_for_paused_runs() {
    let read = LlmRunnerReadSnapshot {
        messages: vec![assistant_message("partial")],
        lineage_state: LlmRunnerLineageState {
            state: Some(LlmRunnerLineageRunState::Active),
            ..Default::default()
        },
    };
    let status = LlmRunnerStatusSnapshot {
        state: Some(LlmRunnerLineageRunState::Paused),
        reason: Some("auth_required".to_string()),
        error: Some(json!({ "message": "credential needs re-auth" })),
        usage: None,
        ..Default::default()
    };

    assert_eq!(
        short_call_status_outcome("openai", &read, &status),
        Some(Err(ShortCallError {
            code: "model_call_paused".to_string(),
            message: "run paused (AuthRequired) on provider openai: credential needs re-auth"
                .to_string(),
        }))
    );
}

#[test]
fn llm_oneshot_restart_and_unknown_pauses_wait_in_status() {
    for reason in ["restart", "future_pause"] {
        let read = LlmRunnerReadSnapshot {
            messages: vec![],
            lineage_state: serde_json::from_value(
                json!({"state": "paused", "pause_reason": reason}),
            )
            .unwrap(),
        };
        let status = crate::llm_runner_consumer::decode_run_status_reply_for_test(
            json!({"state": "paused", "pause_reason": reason}),
        );
        assert_eq!(
            short_call_status_outcome("openai", &read, &status),
            None,
            "{reason}"
        );
    }
}

/// A oneshot whose provider refused the input fails as provider_refused, never as a
/// success carrying the model's reasoning. The read page alone does not settle a
/// completed run, since only the run's status carries the refusal.
#[test]
fn llm_oneshot_provider_refusal_is_a_typed_failure_not_the_reasoning() {
    let read = LlmRunnerReadSnapshot {
        messages: vec![CanonicalMessage {
            notice: false,
            message_id: None,
            role: "assistant".into(),
            parts: vec![CanonicalPart::Reasoning {
                text: "thinking about whether to answer".into(),
            }],
            created_at: 0,
            completed_at: None,
            seq: None,
            is_compaction: false,
            error: None,
        }],
        lineage_state: LlmRunnerLineageState {
            state: Some(LlmRunnerLineageRunState::Completed),
            ..Default::default()
        },
    };
    let status = LlmRunnerStatusSnapshot {
        state: Some(LlmRunnerLineageRunState::Completed),
        final_step_finish_reason: Some("content_filter".to_string()),
        ..Default::default()
    };
    let outcome = short_call_status_outcome("anthropic", &read, &status);
    let Some(Err(error)) = outcome else {
        panic!("a refusal is a failure: {outcome:?}");
    };
    assert_eq!(error.code, "provider_refused");
    assert!(
        error
            .message
            .starts_with("Anthropic refused the input on safety grounds"),
        "{}",
        error.message
    );
    let stopped = LlmRunnerStatusSnapshot {
        final_step_finish_reason: Some("stop".to_string()),
        ..status
    };
    assert!(matches!(
        short_call_status_outcome("anthropic", &read, &stopped),
        Some(Ok(_))
    ));
}

/// A run ends `max_steps` only when its last step asked for another tool call, so
/// the text on the page is an unfinished turn: the short-call reader returns an error instead
/// rather than returning it. The same page under a completed run is the answer.
#[test]
fn llm_oneshot_max_steps_is_refused_even_with_text() {
    let read = LlmRunnerReadSnapshot {
        messages: vec![CanonicalMessage {
            notice: false,
            message_id: None,
            role: "assistant".into(),
            parts: vec![CanonicalPart::Text {
                text: "Let me read one more file first.".into(),
            }],
            created_at: 0,
            completed_at: None,
            seq: None,
            is_compaction: false,
            error: None,
        }],
        lineage_state: LlmRunnerLineageState {
            state: Some(LlmRunnerLineageRunState::MaxSteps),
            ..Default::default()
        },
    };
    let limited = LlmRunnerStatusSnapshot {
        state: Some(LlmRunnerLineageRunState::MaxSteps),
        final_step_finish_reason: Some("tool_calls".to_string()),
        ..Default::default()
    };
    let outcome = short_call_status_outcome("openai", &read, &limited);
    let Some(Err(error)) = outcome else {
        panic!("a max_steps end is never the answer: {outcome:?}");
    };
    assert_eq!(error.code, "max_steps");
    assert_eq!(
            error.message,
            "provider openai: the model call ended at its step limit: the model asked for another tool call instead of answering."
        );
    let completed = LlmRunnerStatusSnapshot {
        state: Some(LlmRunnerLineageRunState::Completed),
        final_step_finish_reason: Some("stop".to_string()),
        ..Default::default()
    };
    assert_eq!(
        short_call_status_outcome("openai", &read, &completed),
        Some(Ok("Let me read one more file first.".to_string()))
    );
}

#[test]
fn broca_request_invalid_golden_is_a_request_error_with_subcode_and_no_route_retry() {
    use sha2::{Digest, Sha256};
    let bytes = crate::runtime_tests::runner::llm_runner_consumer::BROCA_REQUEST_INVALID_GOLDEN;
    assert_eq!(
        format!("{:x}", Sha256::digest(bytes)),
        "cb03a7ce9d9fa35ff201b6efc4ce3824ab1bdd18da3594bd5c130c8878a86f25"
    );
    let wire: Value = serde_json::from_slice(bytes).unwrap();
    let status = crate::llm_runner_consumer::decode_run_status_reply_for_test(wire.clone());
    assert_eq!(status.state, Some(LlmRunnerLineageRunState::Error));
    let error = status.error.as_ref().unwrap();
    assert_eq!(error["class"], "permanent");
    assert_eq!(error["provider_code"], "request_invalid");
    assert_eq!(error["provider_subcode"], "invalid_json_schema");
    let lineage: LlmRunnerLineageState = serde_json::from_value(wire).unwrap();
    let lineage_error = lineage.error.as_ref().unwrap();
    assert_eq!(
        lineage_error.provider_code.as_deref(),
        Some("request_invalid")
    );
    assert_eq!(
        lineage_error.provider_subcode.as_deref(),
        Some("invalid_json_schema")
    );
    let read = LlmRunnerReadSnapshot {
        messages: vec![],
        lineage_state: lineage,
    };
    for outcome in [short_call_status_outcome("openai", &read, &status)] {
        let error = outcome.unwrap().unwrap_err();
        assert_eq!(error.code, "request_invalid");
        assert!(
            error.message.contains("provider code request_invalid;"),
            "{}",
            error.message
        );
        assert!(
            error
                .message
                .contains("provider subcode invalid_json_schema;"),
            "{}",
            error.message
        );
    }
}

#[test]
fn llm_oneshot_status_outcome_names_interrupted_calls_and_never_succeeds_on_unknown() {
    let read = LlmRunnerReadSnapshot {
        messages: vec![assistant_message("partial answer")],
        lineage_state: LlmRunnerLineageState::default(),
    };
    let interrupted = LlmRunnerStatusSnapshot {
        state: Some(LlmRunnerLineageRunState::Interrupted),
        indeterminate_tool_calls: Some(vec!["call-9".to_string()]),
        ..Default::default()
    };
    let outcome = short_call_status_outcome("openai", &read, &interrupted)
        .expect("interrupted is terminal")
        .expect_err("interrupted is not success");
    assert_eq!(outcome.code, "interrupted");
    assert!(outcome.message.contains("call-9"), "{}", outcome.message);

    // Assistant text is present, yet an unknown run state must not be read as success.
    let unknown = LlmRunnerStatusSnapshot {
        state: Some(LlmRunnerLineageRunState::Unknown),
        ..Default::default()
    };
    let outcome = short_call_status_outcome("openai", &read, &unknown)
        .expect("unknown is terminal")
        .expect_err("unknown is not success");
    assert_eq!(outcome.code, "run_state_unknown");

    let cancelled = LlmRunnerStatusSnapshot {
        state: Some(LlmRunnerLineageRunState::Cancelled),
        ..Default::default()
    };
    assert_eq!(
        short_call_status_outcome("openai", &read, &cancelled)
            .unwrap()
            .unwrap_err()
            .code,
        "aborted"
    );
}

#[test]
fn module_config_rows_store_only_supplied_fields_and_rehydrate_them() {
    let rt = runtime();
    let supplied = json!({"remote_exec": {"default_demand": "linux"}});
    rt.set_substrate_config_op(json!({"module_config": supplied}))
        .unwrap();

    let module_config: Value = serde_json::from_str(
        &rt.store
            .load_module_config("module_config")
            .unwrap()
            .unwrap(),
    )
    .unwrap();
    assert_eq!(module_config, supplied);

    *rt.shared_ctx.configuration.lock().unwrap() = ModuleConfig::default();
    rt.rehydrate_module_config();
    let rehydrated = rt.shared_ctx.configuration.lock().unwrap().clone();
    assert_eq!(
        rehydrated
            .remote_exec
            .and_then(|policy| policy.default_demand)
            .as_deref(),
        Some("linux")
    );
}

#[test]
fn module_config_rehydrates_rows_with_retired_keys_without_persisting_them_again() {
    // Rows saved by older versions can hold the plugin's `flows` and the
    // removed session-addressing switch and parked-owner delay.
    let rt = runtime();
    let legacy = json!({
        "flows": {"install": {"self": "ask"}},
        "session_addressing_retired": true,
        "recovery": {"parked_owner_backstop_ms": 120000},
        "remote_exec": {"default_demand": "linux"}
    });
    rt.store
        .save_module_config("module_config", &legacy.to_string(), now_ms())
        .unwrap();

    rt.rehydrate_non_registry_config();
    let rehydrated = rt.shared_ctx.configuration.lock().unwrap().clone();
    assert!(rehydrated.remote_exec.is_some());
    let value = serde_json::to_value(rehydrated).unwrap();
    for key in ["flows", "session_addressing_retired", "recovery"] {
        assert!(value.get(key).is_none(), "{key}");
    }

    rt.set_substrate_config_op(json!({"module_config": legacy}))
        .unwrap();
    let stored = rt
        .store
        .load_module_config("module_config")
        .unwrap()
        .unwrap();
    assert_eq!(
        serde_json::from_str::<Value>(&stored).unwrap(),
        json!({"remote_exec": {"default_demand": "linux"}})
    );
}

#[test]
fn remote_exec_policies_are_origin_scoped_absence_clears_and_refused_load_preserves() {
    let rt = runtime();
    let root = rt.core_ctx.project_root.to_string_lossy().into_owned();
    let push = |policy: Value| json!({"substrates":{}, SUBSTRATE_SCOPE_ORIGIN_PARAM:root, "module_config":{"remote_exec":policy}});
    rt.set_substrate_config_op(push(
        json!({"enabled":true,"default_demand":"linux","commands":["cargo test"]}),
    ))
    .unwrap();
    assert!(
        crate::remote_workspaces::policy_for_repository(&rt.store, &root)
            .unwrap()
            .is_enabled()
    );
    assert_eq!(
        crate::remote_workspaces::policy_for_repository(&rt.store, &root)
            .unwrap()
            .default_demand
            .as_deref(),
        Some("linux")
    );
    assert!(
        crate::remote_workspaces::policy_for_repository(&rt.store, "/another-project").is_none()
    );
    for malformed in [
        json!({"enabled":"true"}),
        json!({"unknown":true}),
        json!({"default_demand":4}),
        json!({"default_demand":""}),
        json!({"enabled":null}),
    ] {
        assert!(rt.set_substrate_config_op(push(malformed)).is_err());
        assert!(
            crate::remote_workspaces::policy_for_repository(&rt.store, &root)
                .unwrap()
                .is_enabled()
        );
    }
    rt.set_substrate_config_op(
        json!({"substrates":{}, SUBSTRATE_SCOPE_ORIGIN_PARAM:root, "module_config":{}}),
    )
    .unwrap();
    assert!(crate::remote_workspaces::policy_for_repository(&rt.store, &root).is_none());
}

#[test]
fn worker_worktree_config_resolves_project_root_and_leaves_no_rows_after_reclaim() {
    let rt = runtime();
    let project = rt.core_ctx.project_root.join("registered-project");
    let worker = rt.core_ctx.project_root.join("workers/task-remote-config");
    std::fs::create_dir_all(&project).unwrap();
    std::fs::create_dir_all(worker.parent().unwrap()).unwrap();
    let git = |directory: &std::path::Path, args: &[&str]| {
        let output = std::process::Command::new("git")
            .arg("-C")
            .arg(directory)
            .args(args)
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "git {args:?} failed: {}",
            String::from_utf8_lossy(&output.stderr)
        );
    };
    git(&project, &["init", "-q"]);
    git(&project, &["config", "user.name", "Test"]);
    git(&project, &["config", "user.email", "test@example.invalid"]);
    std::fs::write(project.join("README.md"), "project\n").unwrap();
    git(&project, &["add", "README.md"]);
    git(&project, &["commit", "-q", "-m", "initial"]);
    git(
        &project,
        &[
            "worktree",
            "add",
            "--quiet",
            "--detach",
            worker.to_str().unwrap(),
            "HEAD",
        ],
    );

    let project_root = project
        .canonicalize()
        .unwrap()
        .to_string_lossy()
        .into_owned();
    let worker_root = worker
        .canonicalize()
        .unwrap()
        .to_string_lossy()
        .into_owned();
    let project_key = crate::remote_workspaces::config_key(&project_root);
    let worker_key = format!("remote_exec:{worker_root}");
    let project_workers_key = format!("workers:{project_key}");
    let worker_workers_key = format!("workers:{worker_key}");
    let project_id = "pj_worker_config_owner";
    rt.set_substrate_config_op(json!({
        "remote_exec_only": true,
        SUBSTRATE_SCOPE_PROJECT_PARAM: project_id,
        SUBSTRATE_SCOPE_ORIGIN_PARAM: worker_root,
        "module_config": {
            "remote_exec": {"enabled": true, "default_demand": "linux"},
            "workers": {"max_running": 3}
        }
    }))
    .unwrap();

    // Worker settings are read from the project's own files at each launch, so
    // the host push stores no `workers:` copy for the project or the worker.
    assert!(rt.store.load_module_config(&project_key).unwrap().is_some());
    assert!(rt
        .store
        .load_module_config(&project_workers_key)
        .unwrap()
        .is_none());
    assert!(rt.store.load_module_config(&worker_key).unwrap().is_none());
    assert!(rt
        .store
        .load_module_config(&worker_workers_key)
        .unwrap()
        .is_none());
    assert!(rt
        .store
        .load_module_config(&format!("project_workers:{project_id}"))
        .unwrap()
        .is_none());
    let policy = crate::remote_workspaces::policy_for_repository(&rt.store, &worker_root)
        .expect("worker checkout inherits its project's policy");
    assert!(policy.is_enabled());
    assert_eq!(policy.default_demand.as_deref(), Some("linux"));

    git(
        &project,
        &["worktree", "remove", "--force", worker.to_str().unwrap()],
    );
    assert!(rt.store.load_module_config(&project_key).unwrap().is_some());
    assert!(rt.store.load_module_config(&worker_key).unwrap().is_none());
    assert!(rt
        .store
        .load_module_config(&worker_workers_key)
        .unwrap()
        .is_none());
}

#[test]
fn remote_exec_only_push_stores_sibling_policy_without_changing_host_layers() {
    let rt = runtime();
    rt.set_substrate_config_op(json!({"substrates":{"default":"broca"}, "module_config":{"remote_exec":{"enabled":true,"default_demand":"linux"}}})).unwrap();
    let before = rt.store.load_module_config("module_config").unwrap();
    let substrates = rt.store.load_module_config("substrates").unwrap();
    let push = |config: Value| json!({"remote_exec_only":true, SUBSTRATE_SCOPE_ORIGIN_PARAM:"/sibling", "module_config":config});
    rt.set_substrate_config_op(push(
        json!({"remote_exec":{"enabled":true,"default_demand":"linux-large"}}),
    ))
    .unwrap();
    assert_eq!(
        crate::remote_workspaces::policy_for_repository(&rt.store, "/sibling")
            .unwrap()
            .default_demand
            .as_deref(),
        Some("linux-large")
    );
    assert_eq!(
        rt.store.load_module_config("module_config").unwrap(),
        before
    );
    assert_eq!(
        rt.store.load_module_config("substrates").unwrap(),
        substrates
    );
    rt.set_substrate_config_op(push(json!({}))).unwrap();
    assert!(crate::remote_workspaces::policy_for_repository(&rt.store, "/sibling").is_none());
    assert!(rt
        .set_substrate_config_op(json!({"remote_exec_only":true}))
        .is_err());
}

#[test]
fn generic_transient_refusal_is_not_rate_limit_evidence() {
    let (input, _) = structured_rate_limit_signal(Some(&json!({"code":"transient"})));
    assert!(capture_rate_limit_signal(&input, 1_000).is_none());
    for error in [json!({"code":"overloaded"}), json!({"status":503})] {
        let (input, _) = structured_rate_limit_signal(Some(&error));
        assert!(capture_rate_limit_signal(&input, 1_000).is_some());
    }
}

#[test]
fn untyped_error_prose_cannot_authorize_a_quota_wall() {
    for error in [
        json!({"message": "quota exceeded; usage limit reached"}),
        json!({"code": "not_a_quota_error", "message": "429 quota"}),
    ] {
        let (input, _) = structured_rate_limit_signal(Some(&error));
        assert!(capture_rate_limit_signal(&input, 1_000).is_none());
    }
}

/// The read page's typed run error keeps Broca's account-limit fields. Core used to drop
/// them when decoding, so a harvested `account_limit_exhausted` named no account and
/// walled the whole model route. The bytes are the ones Broca pins for this error
/// (broca-protocol error.rs, `pre_provenance_error_bytes_remain_unchanged`).
#[test]
fn the_lineage_error_keeps_the_account_broca_named() {
    let bytes = r#"{"class":"transient","message":"account limit","status":429,"retry_after_secs":60.0,"provider_code":"account_limit_exhausted","resets_at_ms":123000,"limit_window":"seven_day","account_ref":"account-a"}"#;
    let decoded: crate::llm_runner_consumer::LlmRunnerLineageError =
        serde_json::from_str(bytes).unwrap();
    let value = serde_json::to_value(&decoded).unwrap();
    assert_eq!(
        crate::llm_runner_consumer::account_scoped_limit(&value),
        Some(crate::llm_runner_consumer::AccountScopedLimit {
            account_ref: Some("account-a".into()),
            limit_window: Some("seven_day".into()),
            resets_at_ms: Some(123_000),
        })
    );
}

/// An exhausted account Broca names is no rate-limit signal, wherever the typed error
/// sits: its 429 status and multi-day retry-after would otherwise wall the model route.
/// Missing account identity does not turn a typed account limit into a model wall.
#[test]
fn a_typed_account_limit_is_no_rate_limit_signal_even_without_identity() {
    let named = json!({
        "class": "transient", "message": "429: account limit", "status": 429,
        "retry_after_secs": 403_183.0, "provider_code": "account_limit_exhausted",
        "resets_at_ms": 1_791_000_000_000_i64, "limit_window": "seven_day", "account_ref": "d4bc9dbc",
    });
    for error in [
        named.clone(),
        json!({ "code": "confirmed_terminal_no_output", "error": named }),
    ] {
        let (input, _) = structured_rate_limit_signal(Some(&error));
        assert!(
            capture_rate_limit_signal(&input, 1_000).is_none(),
            "{error}"
        );
    }
    let unnamed = json!({
        "class": "transient", "status": 429, "retry_after_secs": 403_183.0,
        "provider_code": "account_limit_exhausted",
    });
    let (input, _) = structured_rate_limit_signal(Some(&unnamed));
    assert!(capture_rate_limit_signal(&input, 1_000).is_none());
}

#[tokio::test]
async fn typed_provider_quota_records_only_selected_capacity_cooldown() {
    let recorder = Arc::new(FakeRouteCooldownRecorder::default());
    let rt = runtime_with_cooldown_recorder(recorder.clone());
    let mut attempt = usage_attempt(
        "gather-reply-quota",
        Some(json!({
            "routeKey": "fable/weekly/high",
            "capacityKey": "fable/weekly"
        })),
        json!({ "provider": "fable", "model": "weekly" }),
        None,
    );
    attempt.phase = ConsultPhase::Gather;
    // Genuine provider/model quota still walls capacity; account-limit codes
    // now use the separate bounded admission/re-probe policy.
    let error = json!({"provider_code": "provider_quota_error", "retry_after_secs": 11520, "message": "quota exhausted"});

    assert_eq!(
        rt.campaign
            .capture_consult_cooldown_sources(rt.campaign_ports(), &attempt, Some(&error), 1_000)
            .await,
        Some(RateLimitKind::QuotaExhausted)
    );
    let calls = recorder.calls.lock().expect("calls poisoned");
    assert_eq!(calls.len(), 1);
    assert_eq!(calls[0].route_key, "fable/weekly/high");
    assert_eq!(calls[0].capacity_key, "fable/weekly");
    assert_eq!(calls[0].cooldown_until, Some(11_521_000.0));
    assert_eq!(calls[0].quota_exhausted_until, Some(11_521_000.0));
    assert_eq!(calls[0].wall_class, Some(ProviderWallClass::Quota));
    assert!(!calls[0].provider_wide);
    assert!(calls[0].increment_quota_error);
}

#[tokio::test]
async fn typed_quota_uses_route_metadata_once() {
    let recorder = Arc::new(FakeRouteCooldownRecorder::default());
    let rt = runtime_with_cooldown_recorder(recorder.clone());
    let attempt = usage_attempt(
        "attempt-combined-quota",
        Some(json!({
            "routeKey": "fable/weekly/high",
            "capacityKey": "fable/weekly"
        })),
        json!({ "provider": "wrong", "model": "payload-model" }),
        None,
    );
    let structured = json!({
        "class": "provider",
        "status": 400,
        "provider_code": "provider_quota_error",
        "message": "provider rejected the request",
        "retry_after_secs": 17
    });

    assert_eq!(
        rt.campaign
            .capture_consult_cooldown_sources(
                rt.campaign_ports(),
                &attempt,
                Some(&structured),
                1_000,
            )
            .await,
        Some(RateLimitKind::QuotaExhausted)
    );
    let calls = recorder.calls.lock().expect("calls poisoned");
    assert_eq!(calls.len(), 1);
    assert_eq!(calls[0].route_key, "fable/weekly/high");
    assert_eq!(calls[0].capacity_key, "fable/weekly");
    assert_eq!(calls[0].cooldown_until, Some(18_000.0));
    assert_eq!(calls[0].wall_class, Some(ProviderWallClass::Quota));
    assert!(!calls[0].provider_wide);
    assert!(calls[0].increment_quota_error);
    assert!(calls[0]
        .last_error
        .as_deref()
        .unwrap_or_default()
        .contains("provider_quota_error"));
}

#[tokio::test]
async fn combined_non_quota_rate_limit_keeps_route_scope() {
    let recorder = Arc::new(FakeRouteCooldownRecorder::default());
    let rt = runtime_with_cooldown_recorder(recorder.clone());
    let attempt = usage_attempt(
        "attempt-combined-rate-limit",
        Some(json!({
            "routeKey": "fable/weekly/high",
            "capacityKey": "fable/weekly"
        })),
        json!({ "provider": "wrong", "model": "payload-model" }),
        None,
    );
    let structured = json!({
        "status": 429,
        "provider_code": "rate_limit_error",
        "retry_after_secs": 4
    });

    assert_eq!(
        rt.campaign
            .capture_consult_cooldown_sources(
                rt.campaign_ports(),
                &attempt,
                Some(&structured),
                1_000,
            )
            .await,
        Some(RateLimitKind::RateLimited)
    );
    let calls = recorder.calls.lock().expect("calls poisoned");
    assert_eq!(calls.len(), 1);
    assert_eq!(calls[0].route_key, "fable/weekly/high");
    assert_eq!(calls[0].capacity_key, "fable/weekly");
    // A rate limit is transient: it carries its own class, so it can't
    // inherit an older quota label the route still holds.
    assert_eq!(calls[0].wall_class, Some(ProviderWallClass::Transient));
    assert!(!calls[0].provider_wide);
    assert!(!calls[0].increment_quota_error);
}

#[tokio::test]
async fn rate_limit_error_records_routing_cooldown_with_parsed_reset() {
    let recorder = Arc::new(FakeRouteCooldownRecorder::default());
    let message = "AI_APICallError: 5-hour usage limit reached. Resets in 3hr 12min. To continue using this model now, enable usage from your available balance";
    let task = ManagerTaskRecord {
        background_task_id: "bg_rate".into(),
        routing_json: Some(r#"{"routeKey":"opencode-go/qwen3.7-max/high"}"#.into()),
        model_json: Some(
            r#"{"providerID":"opencode-go","modelID":"qwen3.7-max","variant":"high"}"#.into(),
        ),
        ..Default::default()
    };

    let recorded = crate::manager_runtime::work_service::WorkService::record_rate_limit_signal_for_task_with_recorder(
            recorder.clone(),
            &task,
            Some("AI_APICallError".into()),
            Some(message.into()),
            None,
            None,
            None,
            1_000,
        )
        .await;

    assert!(recorded);
    let calls = recorder.calls.lock().expect("calls poisoned");
    assert_eq!(calls.len(), 1);
    assert_eq!(calls[0].route_key, "opencode-go/qwen3.7-max/high");
    assert_eq!(calls[0].capacity_key, "opencode-go/qwen3.7-max");
    assert_eq!(
        calls[0].cooldown_until,
        Some((1_000 + (3 * 60 + 12) * 60_000) as f64)
    );
    assert_eq!(calls[0].quota_exhausted_until, calls[0].cooldown_until);
    assert_eq!(calls[0].wall_class, Some(ProviderWallClass::Quota));
    assert!(
        calls[0].provider_wide,
        "quota exhaustion should cool the whole provider"
    );
    assert!(calls[0].increment_failure && calls[0].increment_quota_error);
    assert!(calls[0]
        .last_error
        .as_deref()
        .unwrap_or_default()
        .contains("usage limit reached"));
}

#[tokio::test]
async fn admission_reports_consult_transient_walls_follow_stored_holder() {
    for (runner_chose, declared) in [(false, false), (false, true), (true, false), (true, true)] {
        let runner_reports = runner_chose && declared;
        let recorder = Arc::new(FakeRouteCooldownRecorder::default());
        let rt = runtime_with_cooldown_recorder(recorder.clone());
        let (consumer, _) =
            crate::llm_runner_consumer::admission_reports_tests::consumer(!declared);
        rt.work.set_llm_runner_consumer_for_test(consumer);
        let attempt = usage_attempt(
            "admission-consult",
            Some(
                json!({"brocaSend":{"sendId":"send-admission-consult", "admissionHolder":{"reportsAdmissions": runner_reports}}}),
            ),
            json!({"provider":"openai", "model":"test"}),
            None,
        );
        let signal = rt
            .campaign
            .capture_consult_cooldown_sources(
                rt.campaign_ports(),
                &attempt,
                Some(
                    &json!({"class":"transient", "status":429, "provider_code":"rate_limited",
                    "credential_id":"apikey:openai:key", "retry_after_secs":18}),
                ),
                1_000,
            )
            .await;
        assert_eq!(
            signal,
            (!runner_reports).then_some(RateLimitKind::RateLimited)
        );
        let walls = recorder.calls.lock().unwrap();
        assert_eq!(walls.len(), usize::from(!runner_reports));
        if !runner_reports {
            assert_eq!(walls[0].cooldown_until, Some(19_000.0));
        }
        drop(walls);
        let mut continued = attempt.clone();
        let mut context: Value =
            serde_json::from_str(continued.registry_context_json.as_deref().unwrap()).unwrap();
        context["replyRepair"] =
            json!({"attemptId":continued.attempt_id, "sendId":"repair-send", "request":{}});
        continued.registry_context_json = Some(context.to_string());
        assert!(
            !rt.campaign
                .consult_reports_admissions(rt.campaign_ports(), &continued),
            "an unsnapshotted continuation cannot inherit its original run's holder"
        );
        context["replyRepair"]["request"] = json!(
            crate::llm_runner_consumer::admission_reports_tests::admission(
                !runner_chose,
                true,
                "repair-send"
            )
        );
        continued.registry_context_json = Some(context.to_string());
        assert_eq!(
            rt.campaign
                .consult_reports_admissions(rt.campaign_ports(), &continued),
            !runner_chose
        );
    }
}

#[tokio::test]
async fn finished_astra_overload_without_retry_time_records_short_transient_wall() {
    let recorder = Arc::new(FakeRouteCooldownRecorder::default());
    let task = ManagerTaskRecord {
            background_task_id: "bg_fa4e000000000008".into(),
            routing_json: Some(json!({"routeKey":"openai/gpt-6-astra/xhigh"}).to_string()),
            model_json: Some(json!({"providerID":"openai","modelID":"gpt-6-astra","variant":"xhigh",
                "runner":{"provider":"openai","model":"gpt-6-astra","auth":{"method":"chatgpt","account":"gmail"}}}).to_string()),
            ..Default::default()
        };
    let error = json!({"class":"transient", "status":503,
            "provider_code":"server_is_overloaded",
            "message":"Responses websocket attempt failed (HttpError 503); code=server_is_overloaded type=service_unavailable_error"});
    let now = 1_794_331_666_000_i64;
    assert!(crate::manager_runtime::work_service::WorkService::record_rate_limit_signal_for_task_with_recorder(
            recorder.clone(), &task, None, None, None, Some(&error), None, now,
        ).await);
    let calls = recorder.calls.lock().unwrap();
    let update = calls.last().unwrap();
    assert_eq!(
        update.wall_class.map(|class| class.as_str()),
        Some("transient")
    );
    assert_eq!(
        update.credential_id.as_deref(),
        Some("chatgpt:openai:gmail")
    );
    assert!(update.cooldown_until.unwrap() > now as f64);
    assert!(update.cooldown_until.unwrap() <= (now + 120_000) as f64);
    assert_eq!(update.quota_exhausted_until, None);
    assert!(!update.provider_wide);
    assert!(!update.increment_quota_error);
}

#[tokio::test]
async fn broca_provider_retry_session_error_cools_only_for_provider_wait() {
    let recorder = Arc::new(FakeRouteCooldownRecorder::default());
    let task = ManagerTaskRecord {
        background_task_id: "bg_provider_wait".into(),
        routing_json: Some(json!({"routeKey":"openai/gpt-6.1-sol/xhigh"}).to_string()),
        model_json: Some(
            json!({"providerID":"openai","modelID":"gpt-6.1-sol","variant":"xhigh"}).to_string(),
        ),
        ..Default::default()
    };
    for (retry_after, expected_ms) in [(Some(188.0), 188_000), (None, 5_000)] {
        let mut error = json!({
            "class":"Transient", "status":429, "provider_code":"rate_limited",
            "credential_id":"chatgpt:openai:gmail",
            "message":"Responses websocket attempt failed (HttpError 429)",
            "reset_at": 9_000_000_000_000_i64,
        });
        if let Some(seconds) = retry_after {
            error["retry_after_secs"] = json!(seconds);
        }
        assert!(crate::manager_runtime::work_service::WorkService::record_rate_limit_signal_for_task_with_recorder(
                recorder.clone(), &task, Some("RunError".into()),
                Some("Broca run finished with reason error".into()), None, Some(&error), None, 1_000,
            ).await);
        let calls = recorder.calls.lock().unwrap();
        let update = calls.last().unwrap();
        assert_eq!(update.cooldown_until, Some((1_000 + expected_ms) as f64));
        assert!(!update.provider_wide);
        assert!(update
            .last_error
            .as_deref()
            .unwrap()
            .contains("chatgpt:openai:gmail"));
    }
}

#[tokio::test]
async fn broca_terminal_errors_preserve_provider_data_and_only_rate_limits_cool_down() {
    let recorder = Arc::new(FakeRouteCooldownRecorder::default());
    let rt = runtime_with_cooldown_recorder(recorder.clone());
    let attempt = usage_attempt(
        "broca-terminal-429",
        None,
        json!({ "provider": "fable", "model": "weekly" }),
        None,
    );
    assert!(
        rt.record_broca_error_cooldown(
            &attempt,
            &json!({
                "class": "provider",
                "message": "weekly cap",
                "status": 429,
                "retry_after_secs": 443324,
                "provider_code": "rate_limit_error"
            }),
            1_000,
        )
        .await
    );
    let calls = recorder.calls.lock().expect("calls poisoned");
    assert_eq!(calls.len(), 1);
    assert_eq!(calls[0].cooldown_until, Some(443_325_000.0));
    drop(calls);

    let non_rate_limit = Arc::new(FakeRouteCooldownRecorder::default());
    let rt = runtime_with_cooldown_recorder(non_rate_limit.clone());
    assert!(
        !rt.record_broca_error_cooldown(
            &attempt,
            &json!({ "class": "provider", "message": "bad request", "status": 400 }),
            1_000,
        )
        .await
    );
    assert!(non_rate_limit
        .calls
        .lock()
        .expect("calls poisoned")
        .is_empty());
}

#[tokio::test]
async fn broca_terminal_rate_limit_error_records_exact_cooldown() {
    let recorder = Arc::new(FakeRouteCooldownRecorder::default());
    let rt = runtime_with_cooldown_recorder(recorder.clone());
    let attempt = usage_attempt(
        "attempt-broca-429",
        None,
        json!({ "provider": "fable", "model": "weekly" }),
        None,
    );

    assert!(
        rt.record_broca_error_cooldown(
            &attempt,
            &json!({
                "class": "provider",
                "message": "weekly cap",
                "status": 429,
                "retry_after_secs": 443324,
                "provider_code": "rate_limit_error"
            }),
            10_000,
        )
        .await
    );
    let calls = recorder.calls.lock().expect("calls poisoned");
    assert_eq!(calls.len(), 1);
    assert_eq!(calls[0].route_key, "fable/weekly");
    assert_eq!(
        calls[0].cooldown_until,
        Some((10_000 + 443324 * 1000) as f64)
    );
}

#[tokio::test]
async fn mode3_ceiling_refusal_never_charges_route_backoff() {
    let recorder = Arc::new(FakeRouteCooldownRecorder::default());
    let rt = runtime_with_cooldown_recorder(recorder.clone());
    let attempt = usage_attempt(
        "ceiling-refusal",
        None,
        json!({"provider":"fable","model":"weekly"}),
        None,
    );
    // The typed runner refusal must outrank even stale provider diagnostics.
    let refusal = json!({"code":"context_ceiling", "detail":{"window":100,"size":101,"cause":"over_window"}, "status":429,"provider_code":"rate_limit_error","retry_after_secs":60});
    assert!(
        !rt.record_broca_error_cooldown(&attempt, &refusal, 1_000)
            .await
    );
    assert!(recorder.calls.lock().unwrap().is_empty());
}

#[tokio::test]
async fn broca_terminal_server_error_records_only_a_short_transient_wall() {
    let recorder = Arc::new(FakeRouteCooldownRecorder::default());
    let rt = runtime_with_cooldown_recorder(recorder.clone());
    let attempt = usage_attempt(
        "attempt-broca-500",
        None,
        json!({ "provider": "fable", "model": "weekly" }),
        None,
    );

    // A 5xx is transient: it gets a few seconds on the serving account,
    // never a quota wall or a provider-wide block.
    assert!(
        rt.record_broca_error_cooldown(
            &attempt,
            &json!({
                "class": "provider",
                "message": "upstream failed",
                "status": 500,
                "provider_code": "server_error"
            }),
            10_000,
        )
        .await
    );
    let calls = recorder.calls.lock().expect("calls poisoned");
    assert_eq!(calls.len(), 1);
    assert_eq!(calls[0].wall_class, Some(ProviderWallClass::Transient));
    assert_eq!(calls[0].quota_exhausted_until, None);
    assert!(calls[0].cooldown_until.unwrap() <= 10_000.0 + 120_000.0);
    assert!(!calls[0].provider_wide);
}

#[tokio::test]
async fn silent_hang_signature_records_route_specific_cooldown() {
    let recorder = Arc::new(FakeRouteCooldownRecorder::default());
    let messages = vec![CanonicalMessage {
        notice: false,
        message_id: None,
        role: "assistant".into(),
        parts: vec![],
        created_at: 1_000,
        completed_at: Some(412_000),
        is_compaction: false,
        error: None,
        seq: None,
    }];
    assert_eq!(silent_provider_hang_duration_ms(&messages), Some(411_000));
    let task = ManagerTaskRecord {
        background_task_id: "bg_silent".into(),
        routing_json: Some(r#"{"routeKey":"openai/gpt-5.5/high"}"#.into()),
        model_json: Some(r#"{"providerID":"openai","modelID":"gpt-5.5","variant":"high"}"#.into()),
        ..Default::default()
    };

    let recorded = WorkService::record_silent_hang_cooldown_for_task_with_recorder(
        recorder.clone(),
        &task,
        411_000,
        10_000,
    )
    .await;

    assert!(recorded);
    let calls = recorder.calls.lock().expect("calls poisoned");
    assert_eq!(calls.len(), 1);
    assert_eq!(calls[0].route_key, "openai/gpt-5.5/high");
    assert_eq!(calls[0].capacity_key, "openai/gpt-5.5");
    assert_eq!(calls[0].cooldown_until, Some(910_000.0));
    assert_eq!(calls[0].quota_exhausted_until, None);
    assert!(!calls[0].provider_wide);
    assert!(calls[0].increment_failure);
    assert!(!calls[0].increment_quota_error);
    assert!(calls[0]
        .last_error
        .as_deref()
        .unwrap_or_default()
        .contains("zero parts after 411000ms"));
}

#[test]
fn silent_hang_signature_rejects_restart_and_nonempty_turns() {
    let incomplete = vec![CanonicalMessage {
        notice: false,
        message_id: None,
        role: "assistant".into(),
        parts: vec![],
        created_at: 1_000,
        completed_at: None,
        is_compaction: false,
        error: None,
        seq: None,
    }];
    assert_eq!(silent_provider_hang_duration_ms(&incomplete), None);
    let with_parts = vec![CanonicalMessage {
        notice: false,
        message_id: None,
        role: "assistant".into(),
        parts: vec![CanonicalPart::Text {
            text: "hello".into(),
        }],
        created_at: 1_000,
        completed_at: Some(401_000),
        is_compaction: false,
        error: None,
        seq: None,
    }];
    assert_eq!(silent_provider_hang_duration_ms(&with_parts), None);
    let too_short = vec![CanonicalMessage {
        notice: false,
        message_id: None,
        role: "assistant".into(),
        parts: vec![],
        created_at: 1_000,
        completed_at: Some(299_999),
        is_compaction: false,
        error: None,
        seq: None,
    }];
    assert_eq!(silent_provider_hang_duration_ms(&too_short), None);
}

#[tokio::test]
async fn zombie_follow_up_reselect_updates_route_and_prompt_model() {
    let recorder = Arc::new(FakeRouteCooldownRecorder::default());
    *recorder
        .select_result
        .lock()
        .expect("select result poisoned") = Some(Ok(crate::routing_cooldown::RouteSelectResult {
        decision_surface: crate::routing_cooldown::DecisionSurface::Legacy,
        selected: SelectedRoute {
            model: json!({ "providerID": "anthropic", "modelID": "claude-opus-4-8", "variant": "sonnet" }),
            route_key: "anthropic/claude-opus-4-8/sonnet".into(),
            capacity_key: "anthropic/claude-opus-4-8".into(),
            prompt_params: json!({ "providerID": "anthropic", "modelID": "claude-opus-4-8", "variant": "sonnet" }),
        },
        decision_id: "dec_new".into(),
    }));
    let rt = runtime_with_cooldown_recorder(recorder.clone());
    rt.store
        .record_task(
            &RecordTaskInput {
                background_task_id: "bg_reselect".into(),
                parent_session_id: Some("ses_parent".into()),
                agent: Some("mason".into()),
                status_snapshot: "error".into(),
                task_state: Some("error".into()),
                owner_provider_id: Some("prov".into()),
                model_json: Some(r#"{"providerID":"openai","modelID":"gpt-5.5"}"#.into()),
                routing_json: Some(
                    json!({
                        "targetAgent": "mason",
                        "requirements": { "iq": 90, "eq": 10 },
                        "routeKey": "openai/gpt-5.5",
                        "excludedRouteKeys": ["prior/route"],
                        "availableModels": ["openai/gpt-5.5", "anthropic/claude-opus-4-8/sonnet"],
                        "subscriptionKeys": [],
                        "decisionID": "dec_old",
                        "selectionDecisionID": "dec_old_host",
                        "reselectAttempts": 0,
                    })
                    .to_string(),
                ),
                ..Default::default()
            },
            1_000,
        )
        .unwrap();
    rt.store
        .set_task_session("bg_reselect", "ses_worker", 1, 1_100)
        .unwrap();
    let task = rt.store.get_task("bg_reselect").unwrap().unwrap();

    let updated = rt
        .work
        .reselect_zombie_follow_up_route(&task)
        .await
        .unwrap();

    let select_calls = recorder.select_calls.lock().expect("select calls poisoned");
    assert_eq!(select_calls.len(), 1);
    assert_eq!(
        select_calls[0].exclude_route_keys,
        vec!["prior/route".to_string(), "openai/gpt-5.5".to_string()]
    );
    assert_eq!(select_calls[0].target_agent, "mason");
    assert_eq!(
        select_calls[0].consumer.as_deref(),
        Some(prefrontal_core::module_name!(".mason"))
    );
    assert_eq!(select_calls[0].requirements["iq"], json!(90));
    drop(select_calls);

    let routing: Value = serde_json::from_str(updated.routing_json.as_deref().unwrap()).unwrap();
    assert_eq!(routing["routeKey"], "anthropic/claude-opus-4-8/sonnet");
    assert_eq!(routing["decisionID"], "dec_new");
    assert_eq!(routing["selectionDecisionID"], "dec_new");
    assert_eq!(routing["reselectAttempts"], 1);
    assert_eq!(
        routing["excludedRouteKeys"],
        json!(["prior/route", "openai/gpt-5.5"])
    );
    let payload = build_worker_prompt_payload(&updated, "ses_worker", "resume").unwrap();
    assert_eq!(payload["model"]["providerID"], "anthropic");
    assert_eq!(payload["model"]["modelID"], "claude-opus-4-8");
    assert_eq!(payload["model"]["variant"], "sonnet");
}

#[tokio::test]
async fn delegate_consumers_survive_provider_failure_reselect_and_persistence() {
    struct PolicyRecorder {
        excluded_consumer: &'static str,
        calls: std::sync::Mutex<Vec<Value>>,
    }
    impl RouteCooldownRecorder for PolicyRecorder {
        fn record_cooldown<'a>(
            &'a self,
            _update: RouteCooldownUpdate,
        ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<(), String>> + Send + 'a>>
        {
            Box::pin(async { Ok(()) })
        }
        fn select_route<'a>(
            &'a self,
            input: crate::routing_cooldown::RouteSelectInput,
        ) -> std::pin::Pin<
            Box<
                dyn std::future::Future<
                        Output = Result<crate::routing_cooldown::RouteSelectResult, String>,
                    > + Send
                    + 'a,
            >,
        > {
            Box::pin(async move {
                let params = crate::routing_cooldown::public_select_body(input);
                let group_excludes_astra = params["consumer"] == self.excluded_consumer;
                let selected = [
                    "openai/gpt-6-astra",
                    "test/failed",
                    "test/fallback-1",
                    "test/fallback-2",
                ]
                .into_iter()
                .find(|route| {
                    !(group_excludes_astra && *route == "openai/gpt-6-astra")
                        && !params["exclude"]
                            .as_array()
                            .unwrap()
                            .contains(&json!(route))
                })
                .unwrap()
                .to_string();
                self.calls.lock().unwrap().push(params);
                Ok(crate::routing_cooldown::RouteSelectResult {
                    decision_surface: crate::routing_cooldown::DecisionSurface::Legacy,
                    selected: SelectedRoute {
                        model: json!({"providerID": "test", "modelID": selected}),
                        route_key: selected.clone(),
                        capacity_key: selected,
                        prompt_params: json!({}),
                    },
                    decision_id: "retry-decision".into(),
                })
            })
        }
    }
    for excluded_consumer in [
        "mason",
        "sidekick",
        prefrontal_core::module_name!(".mason"),
        prefrontal_core::module_name!(".sidekick"),
    ] {
        for (agent, consumer) in [
            ("mason", "mason"),
            ("explore", "sidekick"),
            ("librarian", "sidekick"),
            ("mason", prefrontal_core::module_name!(".mason")),
            ("explore", prefrontal_core::module_name!(".sidekick")),
            ("librarian", prefrontal_core::module_name!(".sidekick")),
        ] {
            let recorder = Arc::new(PolicyRecorder {
                excluded_consumer,
                calls: Default::default(),
            });
            let rt = runtime_with_cooldown_recorder(recorder.clone());
            rt.store.record_task(&RecordTaskInput {
                    background_task_id: "bg_consumer_retry".into(), agent: Some(agent.into()),
                    substrate: Some("broca".into()),
                    status_snapshot: "error".into(), task_state: Some("error".into()),
                    owner_provider_id: Some("prov".into()),
                    routing_json: Some(json!({
                        "targetAgent": agent, "consumer": consumer,
                        "requirements": {"iq": 70, "eq": 0},
                        "routeKey": "test/failed", "excludedRouteKeys": [],
                        "availableModels": ["openai/gpt-6-astra", "test/failed", "test/fallback-1", "test/fallback-2"],
                        "reselectAttempts": 0,
                    }).to_string()), ..Default::default()
                }, 1_000).unwrap();
            rt.store
                .set_task_session("bg_consumer_retry", "ses_worker", 1, 1_100)
                .unwrap();
            let mut task = rt.store.get_task("bg_consumer_retry").unwrap().unwrap();
            for attempt in 1..=2 {
                task = rt
                    .work
                    .reselect_zombie_follow_up_route(&task)
                    .await
                    .unwrap();
                let routing: Value =
                    serde_json::from_str(task.routing_json.as_deref().unwrap()).unwrap();
                assert_eq!(routing["consumer"], consumer);
                assert_eq!(routing["reselectAttempts"], attempt);
                if consumer == excluded_consumer {
                    assert_eq!(routing["routeKey"], format!("test/fallback-{attempt}"));
                } else if attempt == 1 {
                    assert_eq!(routing["routeKey"], "openai/gpt-6-astra");
                }
            }
            let calls = recorder.calls.lock().unwrap();
            assert_eq!(calls.len(), 2);
            for call in calls.iter() {
                assert_eq!(call["consumer"], consumer, "{agent}");
                assert!(call.get("targetAgent").is_none());
                assert!(call["exclude"]
                    .as_array()
                    .unwrap()
                    .contains(&json!("test/failed")));
            }
        }
    }
}

#[test]
fn retry_consumer_uses_stored_role_then_known_legacy_worker_keys() {
    for (target_agent, expected) in [
        ("mason", Some(prefrontal_core::module_name!(".mason"))),
        ("explore", Some(prefrontal_core::module_name!(".sidekick"))),
        (
            "librarian",
            Some(prefrontal_core::module_name!(".sidekick")),
        ),
        ("oracle", None),
        ("athena", None),
        ("unknown", None),
    ] {
        let mut routing = json!({"targetAgent": target_agent, "requirements": {"iq": 30}});
        let mut input = routing_select_input(&routing, None, None, None, None).unwrap();
        assert_eq!(input.consumer.as_deref(), expected, "{target_agent}");
        input.run_on(WorkerSubstrate::Broca);
        if expected.is_some() {
            let params = crate::routing_cooldown::public_select_body(input);
            assert_eq!(params.get("consumer").and_then(Value::as_str), expected);
        } else {
            assert!(crate::routing_cooldown::v1_select_request(&input, true).is_err());
        }
        routing["consumer"] = json!("core");
        let input = routing_select_input(&routing, None, None, None, None).unwrap();
        assert_eq!(input.consumer.as_deref(), Some("core"), "{target_agent}");
    }
    assert_eq!(
        routing_select_input(&json!({"requirements": {}}), None, None, None, None)
            .unwrap()
            .consumer,
        None
    );
}

#[tokio::test]
async fn pre_cut_librarian_retries_under_sidekick_group() {
    let recorder = Arc::new(FakeRouteCooldownRecorder::default());
    *recorder.select_result.lock().unwrap() =
        Some(Ok(crate::routing_cooldown::RouteSelectResult {
            decision_surface: crate::routing_cooldown::DecisionSurface::Legacy,
            selected: SelectedRoute {
                model: json!({"providerID": "test", "modelID": "new"}),
                route_key: "test/new".into(),
                capacity_key: "test/new".into(),
                prompt_params: json!({}),
            },
            decision_id: "librarian-retry".into(),
        }));
    let rt = runtime_with_cooldown_recorder(recorder.clone());
    rt.store
        .record_task(
            &RecordTaskInput {
                background_task_id: "bg_librarian_retry".into(),
                agent: Some("librarian".into()),
                status_snapshot: "error".into(),
                task_state: Some("error".into()),
                owner_provider_id: Some("prov".into()),
                routing_json: Some(
                    json!({
                        "targetAgent": "librarian", "requirements": {"iq": 50, "eq": 0},
                        "routeKey": "test/old", "availableModels": ["test/old", "test/new"],
                    })
                    .to_string(),
                ),
                ..Default::default()
            },
            1_000,
        )
        .unwrap();
    rt.store
        .set_task_session("bg_librarian_retry", "ses_worker", 1, 1_100)
        .unwrap();
    let task = rt.store.get_task("bg_librarian_retry").unwrap().unwrap();
    let updated = rt
        .work
        .reselect_zombie_follow_up_route(&task)
        .await
        .unwrap();
    let calls = recorder.select_calls.lock().unwrap();
    assert_eq!(calls.len(), 1);
    assert_eq!(calls[0].target_agent, "librarian");
    assert_eq!(
        calls[0].consumer.as_deref(),
        Some(prefrontal_core::module_name!(".sidekick"))
    );
    assert_eq!(calls[0].exclude_route_keys, ["test/old"]);
    let routing: Value = serde_json::from_str(updated.routing_json.as_deref().unwrap()).unwrap();
    assert_eq!(routing["routeKey"], "test/new");
}

#[tokio::test]
async fn mason_launch_account_wait_is_durable_visible_and_caps_with_refusal_name() {
    use crate::routing_wait::RoutingWait;
    let scratch = prefrontal_test_support::ScratchDir::new("routing-launch-wait");
    let root = scratch.path();
    let descriptor = prefrontal_core_store::dev_descriptor(
        "routing-launch-wait",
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
    let rt = make_runtime();
    rt.store
        .record_task(
            &RecordTaskInput {
                background_task_id: "bg_launch_wait".into(),
                task_state: Some("starting".into()),
                status_snapshot: "starting".into(),
                agent: Some("mason".into()),
                substrate: Some("broca".into()),
                owner_provider_id: Some(BROCA_SUBSTRATE_OWNER.into()),
                initial_prompt_json: Some(
                    json!({"workload":"mason","parts":[{"type":"text","text":"work"}]}).to_string(),
                ),
                ..Default::default()
            },
            1000,
        )
        .unwrap();
    rt.store.record_intent(&RecordIntentInput { effect_id: "initial-prompt-bg_launch_wait".into(), task_id: Some("bg_launch_wait".into()), effect_type: "prompt_session".into(), target_session: Some("bg_launch_wait".into()), owner_provider: BROCA_SUBSTRATE_OWNER.into(), intent_epoch: 0, transport: None, payload_json: json!({"target_session_id":"bg_launch_wait","parts":[{"type":"text","text":"work"}]}).to_string(), reconcile_deadline: Some(now_ms() + INITIAL_PROMPT_RECONCILE_DEADLINE_MS) }, now_ms()).unwrap();
    let wire = crate::routing_wait::refusal_fixture("account_hold");
    let now = now_ms();
    let wait = RoutingWait::account(
        "account_hold",
        wire.get("detail"),
        now,
        now + crate::routing_wait::MAX_ROUTING_WAIT_MS,
        0,
    )
    .unwrap();
    rt.store
        .defer_routing_effect(
            "initial-prompt-bg_launch_wait",
            0,
            &wait.reason,
            &wait.error_json(),
            wait.retry_at,
        )
        .unwrap();
    drop(rt);
    let rt = make_runtime();
    rt.work
        .working_set
        .hydrate(&rt.store.list_non_terminal_tasks().unwrap());
    *rt.work.dispatch_outcome_override.lock().unwrap() = Some(DispatchOutcome::OutcomeUnknown);
    *rt.work.broca_worker_test.lock().unwrap() = Some(BrocaWorkerTest {
        allow_paths: vec![],
        compositions: vec![Ok(mason_plan_spec()); 2].into(),
        sends: Default::default(),
    });
    let reply = rt
        .work
        .llm_runner_consumer_runtime_start_task_body(rt.work_context().ports, "bg_launch_wait")
        .await
        .unwrap();
    assert_eq!(reply["state"], "waiting");
    assert_eq!(reply["retryAt"], now + 120_000);
    assert_eq!(reply["note"], wait.message());
    for _ in 0..2 {
        let write_mark = rt.work.working_set.write_mark();
        let durable = rt.store.list_non_terminal_tasks().unwrap();
        let mut pass = rt.work.working_set.begin_detection();
        rt.work
            .working_set
            .reconcile(write_mark, &durable, &mut pass);
        rt.work
            .working_set
            .cross_check_one(&mut pass, |id| rt.store.get_task(id))
            .unwrap();
        assert_eq!(
            rt.work.working_set.divergence_snapshot().total,
            0,
            "a bound launch held starting must agree in memory and store on every pass"
        );
    }
    let task = rt.store.get_task("bg_launch_wait").unwrap().unwrap();
    assert_eq!(task.session_id.as_deref(), Some("bg_launch_wait"));
    assert_eq!(
        task.task_state.as_deref(),
        Some("starting"),
        "a known account refusal is not an ambiguous running launch"
    );
    let shown = rt
        .work
        .task_lifecycle_work_render_show(
            rt.owned_work_ports(),
            json!({"backgroundTaskId":"bg_launch_wait","now_ms":now}),
        )
        .await
        .unwrap();
    assert!(shown["rendered_text"]
        .as_str()
        .unwrap()
        .contains(&wait.message()));
    let intent = rt
        .store
        .get_intent("initial-prompt-bg_launch_wait")
        .unwrap()
        .unwrap();
    rt.reconcile_substrate_intent(&intent, wait.deadline, &ReconcileBackoff::default())
        .await;
    let reply = rt
        .work
        .llm_runner_consumer_runtime_start_task_body(rt.work_context().ports, "bg_launch_wait")
        .await
        .unwrap();
    assert_eq!(reply["state"], "error");
    assert_eq!(reply["reason"], "account_hold");
    assert!(reply["error"]
        .as_str()
        .unwrap()
        .contains("routing wait cap reached"));
}

#[tokio::test]
async fn terminal_named_limit_without_reset_admits_new_same_model_episode_and_survives_restart() {
    use crate::llm_runner_consumer::RecordedSend;
    use crate::routing_wait::RoutingWait;
    let scratch = prefrontal_test_support::ScratchDir::new("kimi-account-reprobe");
    let root = scratch.path();
    let descriptor = prefrontal_core_store::dev_descriptor(
        "kimi-account-reprobe",
        root.join("store.db").to_string_lossy(),
    );
    let recorder = Arc::new(FakeRouteCooldownRecorder::default());
    let make_runtime = || {
        Arc::new(ManagerRuntime::new_with_cooldown_for_tests(
            Arc::new(prefrontal_core_store::open_migrated_for_tests(&descriptor).unwrap()),
            root.join("conn.json"),
            root.join("store.db"),
            root.to_path_buf(),
            recorder.clone(),
        ))
    };
    let rt = make_runtime();
    *rt.work.dispatch_outcome_override.lock().unwrap() = Some(DispatchOutcome::OutcomeUnknown);
    let row = rt
        .store
        .record_task(
            &RecordTaskInput {
                background_task_id: "bg_kimi_reprobe".into(),
                task_state: Some("running".into()),
                status_snapshot: "running".into(),
                agent: Some("mason".into()),
                substrate: Some("broca".into()),
                owner_provider_id: Some(BROCA_SUBSTRATE_OWNER.into()),
                model_json: Some(
                    json!({"providerID":"kimi-for-coding","modelID":"k2"}).to_string(),
                ),
                ..Default::default()
            },
            10_000,
        )
        .unwrap();
    rt.store
        .set_task_session(
            "bg_kimi_reprobe",
            "ses_kimi_reprobe",
            row.row_version,
            10_001,
        )
        .unwrap();
    let request = json!({"send_id":"original-send","prompt":"do the work","model":{"provider":"kimi-for-coding","model":"k2"},"generation":{"max_output_tokens":4096}});
    rt.store
        .set_task_substrate_run_json(
            "bg_kimi_reprobe",
            Some(
                &serde_json::to_string(&LlmRunnerRunState {
                    active_run_id: Some("original-run".into()),
                    last_send: Some(RecordedSend {
                        send_id: "original-send".into(),
                        request: request.clone().into(),
                        project_root: None,
                        scope: None,
                    }),
                    ..Default::default()
                })
                .unwrap(),
            ),
            10_001,
        )
        .unwrap();
    let task = rt.store.get_task("bg_kimi_reprobe").unwrap().unwrap();
    let status = LlmRunnerStatusSnapshot {
        state: Some(LlmRunnerLineageRunState::Error),
        error: Some(
            json!({"class":"transient","status":403,"provider_code":"account_limit_exhausted","account_ref":"kimi-account","limit_window":"seven_day","message":"weekly usage limit exhausted"}),
        ),
        ..Default::default()
    };
    assert!(
        rt.work
            .handle_broca_terminal_status(
                rt.work_context().ports,
                &task,
                "ses_kimi_reprobe",
                BROCA_SUBSTRATE_OWNER,
                &status,
                10_000
            )
            .await
    );
    let id = "account-reprobe-bg_kimi_reprobe-original-run";
    let intent = rt.store.get_intent(id).unwrap().unwrap();
    let wait = RoutingWait::from_budget_context(Some(&intent.payload_json)).unwrap();
    assert_eq!(wait.retry_at, 10_000);
    assert_eq!(wait.deadline, i64::MAX);
    assert!(wait.provider_gave_no_reset);
    let payload: Value = serde_json::from_str(&intent.payload_json).unwrap();
    assert!(payload.get("broca_frozen_request").is_none());
    assert_ne!(
        id,
        request["send_id"].as_str().unwrap(),
        "a terminal receipt is never retried with its old identity"
    );
    assert!(
        recorder.account_reset_calls.lock().unwrap().is_empty(),
        "fresh admission precedes any reading of one account's reset"
    );
    assert!(recorder.select_calls.lock().unwrap().is_empty());
    assert!(recorder.calls.lock().unwrap().is_empty());
    drop(rt);
    let rt = make_runtime();
    let intent = rt.store.get_intent(id).unwrap().unwrap();
    let task = rt.store.get_task("bg_kimi_reprobe").unwrap().unwrap();
    assert!(
        rt.work
            .handle_broca_terminal_status(
                rt.work_context().ports,
                &task,
                "ses_kimi_reprobe",
                BROCA_SUBSTRATE_OWNER,
                &status,
                10_001
            )
            .await
    );
    assert_eq!(
        rt.store.get_intent(id).unwrap().unwrap().payload_json,
        intent.payload_json,
        "stale quota status cannot replace the continuation after restart"
    );
    rt.reconcile_substrate_intent(&intent, 10_000 + 60 * 60_000, &ReconcileBackoff::default())
        .await;
    let task = rt.store.get_task("bg_kimi_reprobe").unwrap().unwrap();
    assert_eq!(task.task_state.as_deref(), Some("running"));
    assert!(
        task.terminal_reason.is_none(),
        "an account outage must not expire after a reader's wait budget"
    );
}

#[tokio::test]
async fn launch_route_repair_dated_selection_wait_restarts_retries_and_caps_without_fallback() {
    use crate::routing_wait::RoutingWait;
    let scratch = prefrontal_test_support::ScratchDir::new("model-repair-wait");
    let root = scratch.path();
    let descriptor = prefrontal_core_store::dev_descriptor(
        "model-repair-wait",
        root.join("store.db").to_string_lossy(),
    );
    let recorder = Arc::new(FakeRouteCooldownRecorder::default());
    let make_runtime = || {
        Arc::new(ManagerRuntime::new_with_cooldown_for_tests(
            Arc::new(prefrontal_core_store::open_migrated_for_tests(&descriptor).unwrap()),
            root.join("conn.json"),
            root.join("store.db"),
            root.to_path_buf(),
            recorder.clone(),
        ))
    };
    let rt = make_runtime();
    let row = rt.store.record_task(&RecordTaskInput { background_task_id:"bg_model_repair".into(), task_state:Some("running".into()), status_snapshot:"running".into(), agent:Some("mason".into()), substrate:Some("broca".into()), owner_provider_id:Some(BROCA_SUBSTRATE_OWNER.into()), model_json:Some(json!({"providerID":"mock","modelID":"old"}).to_string()), routing_json:Some(json!({"routeKey":"mock/old","targetAgent":"mason","requirements":{"iq":90,"eq":0},"availableModels":["mock/old","mock/new"],"excludedRouteKeys":[],"reselectAttempts":0}).to_string()), ..Default::default() }, now_ms()).unwrap();
    rt.store
        .set_task_session(
            "bg_model_repair",
            "ses_model_repair",
            row.row_version,
            now_ms(),
        )
        .unwrap();
    let task = rt.store.get_task("bg_model_repair").unwrap().unwrap();
    let until = now_ms() + 1000;
    *recorder.select_result.lock().unwrap() = Some(Err(format!("route.select handler error quota_or_cooldown_exhausted: no route. Earliest route wall expiry (until_ms={until}).")));
    assert!(
        rt.work
            .switch_launch_route_and_prompt(
                rt.work_context().ports,
                &task,
                "ses_model_repair",
                LaunchRouteRefusal {
                    route_outcome: RouteOutcome::LaunchFailed,
                    routing_summary: "host could not resolve model".into(),
                    continuation_prompt: "continue the same work".into(),
                    switch_reason: "host model resolution failed".into(),
                    failed_run: None,
                    prompt_id_prefix: "model-route-refusal",
                    exclude_provider: None
                },
                now_ms()
            )
            .await
    );
    let id = "route-reselect-bg_model_repair-model-route-refusal-0";
    let intent = rt.store.get_intent(id).unwrap().unwrap();
    assert_eq!(intent.next_reconcile_at, Some(until));
    let wait = RoutingWait::from_error_json(intent.error_json.as_deref()).unwrap();
    assert_eq!(
        rt.store
            .get_task("bg_model_repair")
            .unwrap()
            .unwrap()
            .model_json,
        task.model_json
    );
    drop(rt);
    let rt = make_runtime();
    let intent = rt.store.get_intent(id).unwrap().unwrap();
    rt.work
        .redrive_launch_route_selection(rt.work_context().ports, &intent, until - 1)
        .await;
    assert_eq!(recorder.select_calls.lock().unwrap().len(), 1);
    rt.work
        .redrive_launch_route_selection(rt.work_context().ports, &intent, until)
        .await;
    let calls = recorder.select_calls.lock().unwrap();
    assert_eq!(calls.len(), 2);
    assert_eq!(
        calls[0], calls[1],
        "exactly the same route selection is retried"
    );
    drop(calls);
    let intent = rt.store.get_intent(id).unwrap().unwrap();
    assert_eq!(
        RoutingWait::from_error_json(intent.error_json.as_deref())
            .unwrap()
            .deadline,
        wait.deadline
    );
    rt.work
        .redrive_launch_route_selection(rt.work_context().ports, &intent, wait.deadline)
        .await;
    let task = rt.store.get_task("bg_model_repair").unwrap().unwrap();
    assert_eq!(task.task_state.as_deref(), Some("error"));
    assert_eq!(
        task.terminal_reason.as_deref(),
        Some("quota_or_cooldown_exhausted")
    );
    assert_eq!(recorder.select_calls.lock().unwrap().len(), 2);
}

/// A Broca mason's launch-route repair selects on routing/v1. When routing
/// answers a timed v1 refusal (`no_route` with `reset_at_ms`), the repair is
/// persisted as a durable wait until that time instead of failing the
/// launch, and the same v1 selection is asked again then.
#[tokio::test]
async fn launch_route_repair_persists_a_timed_v1_refusal_as_a_wait() {
    use crate::routing_wait::RoutingWait;
    use cortexkit_role_routing::errors::{NoRouteReason, Refusal};
    let scratch = prefrontal_test_support::ScratchDir::new("model-repair-v1-wait");
    let root = scratch.path();
    let descriptor = prefrontal_core_store::dev_descriptor(
        "model-repair-v1-wait",
        root.join("store.db").to_string_lossy(),
    );
    let recorder = Arc::new(FakeRouteCooldownRecorder::default());
    let rt = Arc::new(ManagerRuntime::new_with_cooldown_for_tests(
        Arc::new(prefrontal_core_store::open_migrated_for_tests(&descriptor).unwrap()),
        root.join("conn.json"),
        root.join("store.db"),
        root.to_path_buf(),
        recorder.clone(),
    ));
    let row = rt.store.record_task(&RecordTaskInput { background_task_id:"bg_model_repair_v1".into(), task_state:Some("running".into()), status_snapshot:"running".into(), agent:Some("mason".into()), substrate:Some("broca".into()), owner_provider_id:Some(BROCA_SUBSTRATE_OWNER.into()), model_json:Some(json!({"providerID":"mock","modelID":"old"}).to_string()), routing_json:Some(json!({"routeKey":"mock/old","targetAgent":"mason","consumer":"mason","requirements":{"iq":90,"eq":0},"excludedRouteKeys":[],"reselectAttempts":0}).to_string()), ..Default::default() }, now_ms()).unwrap();
    rt.store
        .set_task_session(
            "bg_model_repair_v1",
            "ses_model_repair_v1",
            row.row_version,
            now_ms(),
        )
        .unwrap();
    let task = rt.store.get_task("bg_model_repair_v1").unwrap().unwrap();
    let until = now_ms() + 60_000;
    *recorder.select_result.lock().unwrap() =
        Some(Err(crate::routing_cooldown::v1_select_refusal_error(
            &Refusal::no_route(NoRouteReason::QuotaOrCooldown, Some(until as u64)),
        )));
    assert!(
        rt.work
            .switch_launch_route_and_prompt(
                rt.work_context().ports,
                &task,
                "ses_model_repair_v1",
                LaunchRouteRefusal {
                    route_outcome: RouteOutcome::LaunchFailed,
                    routing_summary: "host could not resolve model".into(),
                    continuation_prompt: "continue the same work".into(),
                    switch_reason: "host model resolution failed".into(),
                    failed_run: None,
                    prompt_id_prefix: "model-route-refusal",
                    exclude_provider: None
                },
                now_ms()
            )
            .await
    );
    let selection = recorder.select_calls.lock().unwrap()[0].clone();
    assert!(
        crate::routing_cooldown::v1_select_request(&selection, true).is_ok(),
        "{selection:?}"
    );
    let intent = rt
        .store
        .get_intent("route-reselect-bg_model_repair_v1-model-route-refusal-0")
        .unwrap()
        .unwrap();
    assert_eq!(intent.next_reconcile_at, Some(until));
    let wait = RoutingWait::from_error_json(intent.error_json.as_deref()).unwrap();
    assert_eq!(wait.reason, "no_route");
    assert_eq!(wait.retry_at, until);
    let task = rt.store.get_task("bg_model_repair_v1").unwrap().unwrap();
    assert_eq!(
        task.task_state.as_deref(),
        Some("running"),
        "the launch is not failed"
    );
    rt.work
        .redrive_launch_route_selection(rt.work_context().ports, &intent, until)
        .await;
    let calls = recorder.select_calls.lock().unwrap();
    assert_eq!(calls.len(), 2);
    assert_eq!(
        calls[0], calls[1],
        "the same v1 selection is asked again at routing's reset"
    );
}

#[tokio::test]
async fn zombie_follow_up_reselect_failure_keeps_persisted_model() {
    let recorder = Arc::new(FakeRouteCooldownRecorder::default());
    *recorder
        .select_result
        .lock()
        .expect("select result poisoned") = Some(Err("routing unavailable".into()));
    let rt = runtime_with_cooldown_recorder(recorder.clone());
    rt.store
        .record_task(
            &RecordTaskInput {
                background_task_id: "bg_reselect_fail".into(),
                parent_session_id: Some("ses_parent".into()),
                agent: Some("mason".into()),
                status_snapshot: "error".into(),
                task_state: Some("error".into()),
                owner_provider_id: Some("prov".into()),
                model_json: Some(r#"{"providerID":"openai","modelID":"gpt-5.5"}"#.into()),
                routing_json: Some(
                    json!({
                        "targetAgent": "mason",
                        "requirements": { "iq": 90, "eq": 10 },
                        "routeKey": "openai/gpt-5.5",
                        "excludedRouteKeys": [],
                    })
                    .to_string(),
                ),
                ..Default::default()
            },
            1_000,
        )
        .unwrap();
    rt.store
        .set_task_session("bg_reselect_fail", "ses_worker", 1, 1_100)
        .unwrap();
    let task = rt.store.get_task("bg_reselect_fail").unwrap().unwrap();

    let updated = rt
        .work
        .reselect_zombie_follow_up_route(&task)
        .await
        .unwrap();

    assert_eq!(updated.model_json, task.model_json);
    let payload = build_worker_prompt_payload(&updated, "ses_worker", "resume").unwrap();
    assert_eq!(payload["model"]["providerID"], "openai");
    assert_eq!(payload["model"]["modelID"], "gpt-5.5");
}

#[test]
fn route_identity_prefers_route_key_capacity_when_model_metadata_disagrees() {
    let task = ManagerTaskRecord {
        background_task_id: "bg_route_identity".into(),
        routing_json: Some(r#"{"routeKey":"openai/gpt-5.5/high"}"#.into()),
        model_json: Some(r#"{"providerID":"openai","modelID":"gpt-5.4","variant":"high"}"#.into()),
        ..Default::default()
    };

    let identity = route_identity_for_task(&task).expect("route identity");
    assert_eq!(identity.route_key, "openai/gpt-5.5/high");
    assert_eq!(identity.capacity_key, "openai/gpt-5.5");
}

#[test]
fn route_identity_keeps_a_model_id_that_has_slashes() {
    for route in ["openrouter/team/small", "openrouter/team/small/high"] {
        let task = ManagerTaskRecord {
            background_task_id: "bg_route_identity_slash".into(),
            routing_json: Some(json!({"routeKey": route}).to_string()),
            model_json: Some(
                r#"{"providerID":"openrouter","modelID":"team/small","variant":"high"}"#.into(),
            ),
            ..Default::default()
        };

        let identity = route_identity_for_task(&task).expect("route identity");
        assert_eq!(identity.route_key, route);
        assert_eq!(identity.capacity_key, "openrouter/team/small");
    }
}

#[tokio::test]
async fn runner_activity_populates_shared_session_state() {
    let rt = runtime();
    let session = "ses-runner-activity-state";
    assert!(rt.session_activity_reading(session).is_none());
    rt.clone()
        .ingest_canonical_event(
            CanonicalEvent::SessionActivity {
                session_id: session.into(),
            },
            HarnessIngressSource::LlmRunner,
        )
        .await
        .unwrap();
    assert_eq!(
        rt.session_activity_reading(session).map(|(state, _)| state),
        Some("busy")
    );
}

#[tokio::test]
async fn canonical_status_events_update_shared_session_activity() {
    let rt = runtime();
    let session = "ses-activity-state";
    for (event_state, expected) in [("active", "busy"), ("idle", "idle")] {
        rt.ingest_canonical_event(
            serde_json::from_value(json!({
                "type": "session_status", "sessionID": session, "status": {"state": event_state}
            }))
            .unwrap(),
            HarnessIngressSource::LlmRunner,
        )
        .await
        .unwrap();
        assert_eq!(
            rt.session_activity_reading(session).map(|(state, _)| state),
            Some(expected)
        );
    }
}

#[tokio::test]
async fn llm_runner_parent_answer_commits_a_unit_before_consumption() {
    use cortexkit_role_agent_inbox::read::ItemState;
    use prefrontal_core::ask::store::AskStore;
    use prefrontal_core::effects::store::EffectStore;
    let rt = runtime();
    let now = now_ms();
    let task_id = "bg_llm_answer_crash";
    let id = "ask_llm_answer_crash";
    let task = rt
        .store
        .record_task(
            &RecordTaskInput {
                background_task_id: task_id.into(),
                parent_session_id: Some("ses_parent".into()),
                agent: Some("mason".into()),
                substrate: Some(WorkerSubstrate::Broca.as_db_str().into()),
                status_snapshot: "running".into(),
                task_state: Some("running".into()),
                owner_provider_id: Some(BROCA_SUBSTRATE_OWNER.into()),
                ..Default::default()
            },
            now,
        )
        .unwrap();
    rt.store
        .set_task_session(task_id, "ses_child", task.row_version, now)
        .unwrap();
    record_answered_parent_ask(&rt, id, task_id, Some(BROCA_SUBSTRATE_OWNER));
    let item = rt
        .store
        .inbox_core_item_by_source("parent_answer_to_worker", "key", id)
        .unwrap()
        .expect("the answer transaction commits its durable unit");
    assert_eq!(item.state, ItemState::Pending);
    assert!(item.attempt_id.is_none());
    seed_admitted_mason_plan(&rt, task_id);
    for at in [now, now + 1] {
        rt.work
            .deliver_answered_llm_runner_parent_asks(&rt.work_context(), at)
            .await;
        let retained = rt
            .store
            .inbox_core_item_by_source("parent_answer_to_worker", "key", id)
            .unwrap()
            .unwrap();
        assert_eq!(retained.item_id, item.item_id);
        assert_eq!(retained.state, ItemState::Pending);
        assert!(retained.attempt_id.is_none());
        assert!(
            AskStore::get(rt.store.as_ref(), id)
                .unwrap()
                .unwrap()
                .consumed_at
                .is_none(),
            "arming recovery is not presentation evidence"
        );
        assert!(
            rt.store
                .get_intent(&format!("ask-answer-{id}"))
                .unwrap()
                .is_none(),
            "no legacy sender is armed beside the native unit"
        );
    }
}

#[test]
fn initial_prompt_payload_preserves_opaque_body_and_merges_routing() {
    // The module replays the plugin-assembled body VERBATIM, only merging effect-routing fields
    // (target_session_id / transport / no_reply). It NEVER interprets the body content.
    let body = r#"{"agent":"explore","model":{"providerID":"p","modelID":"m"},"system":"sys","tools":{"read":true},"parts":[{"type":"text","text":"do the work"}]}"#;
    let p = initial_prompt_payload(body, "ses_w").expect("object body → payload");
    // opaque fields preserved byte-for-byte
    assert_eq!(p["agent"], "explore");
    assert_eq!(p["model"]["modelID"], "m");
    assert_eq!(p["system"], "sys");
    assert_eq!(p["tools"]["read"], true);
    assert_eq!(p["parts"][0]["text"], "do the work");
    // routing merged
    assert_eq!(p["target_session_id"], "ses_w");
    assert_eq!(p["transport"], "in_process");
    // no_reply MUST be false so OpenCode runs the generation loop (noReply===true only inserts the
    // user message and returns without generating → zombie_start). The worker's first turn generates.
    assert_eq!(p["no_reply"], false);
    // a body that already sets no_reply is NOT overridden (entry().or_insert)
    let kept = initial_prompt_payload(r#"{"no_reply":true,"parts":[]}"#, "s").unwrap();
    assert_eq!(kept["no_reply"], true);
    // a corrupt (non-object) body → None (nothing safe to send; zombie backstop handles it)
    assert!(initial_prompt_payload("not json", "s").is_none());
    assert!(initial_prompt_payload("[1,2,3]", "s").is_none());
}

#[tokio::test]
async fn capacity_error_writes_short_ttl_route_cooldown() {
    let recorder = Arc::new(FakeRouteCooldownRecorder::default());
    let rt = runtime_with_cooldown_recorder(recorder.clone());
    seed_running_routed_session(&rt, "bg_cap_cool", "ses_cap_cool", CAPACITY_SESSION_ERROR);
    rt.work.drain_pending_errors(rt.work_context().ports).await;

    let calls = recorder.calls.lock().expect("calls poisoned").clone();
    assert_eq!(
        calls.len(),
        1,
        "capacity text must write exactly one cooldown"
    );
    assert_eq!(calls[0].route_key, "xai/grok-4.6");
    assert_eq!(calls[0].capacity_key, "xai/grok-4.6");
    assert!(!calls[0].provider_wide);
    assert!(!calls[0].increment_quota_error);
    let last_error = calls[0].last_error.as_deref().unwrap_or("");
    assert!(
        last_error.starts_with("provider_capacity:"),
        "cooldown reason must be provider_capacity, got {last_error}"
    );
    let until = calls[0].cooldown_until.expect("cooldown_until");
    let ttl = until - now_ms() as f64;
    assert!(
        (ttl - CAPACITY_ROUTE_COOLDOWN_MS as f64).abs() < 5_000.0,
        "capacity cooldown TTL should be 5 minutes, got {ttl}ms"
    );

    seed_running_routed_session(
        &rt,
        "bg_cap_generic",
        "ses_cap_generic",
        GENERIC_SESSION_ERROR,
    );
    rt.work.drain_pending_errors(rt.work_context().ports).await;
    let calls_after = recorder.calls.lock().expect("calls poisoned").len();
    assert_eq!(
        calls_after, 1,
        "generic session-error text must not write a cooldown"
    );
    assert!(
        is_capacity_class_error(CAPACITY_SESSION_ERROR),
        "phrase match is the load-bearing classifier; breaking it must redden this test"
    );
    assert!(!is_capacity_class_error(GENERIC_SESSION_ERROR));
}

#[tokio::test]
async fn control_no_reset_1116_keeps_live_text_until_a_real_display_lane_reset() {
    use crate::llm_runner_consumer::control_no_reset_1116_tests::CAPTURES;
    for index in [5, 6, 13] {
        let (name, before, after) = CAPTURES[index];
        for published in [false, true] {
            for (bytes, resets) in [(before, true), (after, false)] {
                let runtime = runtime();
                let session = "ses_control_no_reset";
                runtime
                    .prepare_harness_subscription(&json!({"session_id": session}))
                    .unwrap();
                let delta = parse_subscription_event(session,
                        br#"{"kind":"display","event":{"type":"text_delta","message_id":"m","delta":"answer so far"}}"#,
                        false).unwrap();
                runtime.ingest_llm_runner_display(session, delta.display.unwrap());
                if published {
                    runtime.flush_display_session(session);
                }
                let control = parse_subscription_event(session, bytes.as_bytes(), false).unwrap();
                if let Some(display) = control.display {
                    runtime.ingest_llm_runner_display(session, display);
                }
                if control.display_flush {
                    runtime.flush_display_session(session);
                }
                runtime.flush_display_session(session);
                let projection = runtime.harness_projection(session).unwrap();
                let expected = if resets {
                    DisplayStreamFrame::DisplayGap
                } else {
                    DisplayStreamFrame::Display {
                        session_id: session.into(),
                        message_id: "m".into(),
                        chunk: "answer so far".into(),
                        part_type: DisplayPartType::Text,
                    }
                };
                assert_eq!(
                    projection.retained_stream_events(),
                    vec![HarnessV1StreamEvent::Display(expected)],
                    "{name}, published={published}, resets={resets}"
                );
                let reset = parse_subscription_event(
                    session,
                    br#"{"kind":"display","event":{"type":"display_reset"}}"#,
                    false,
                )
                .unwrap();
                assert_eq!(reset.display, Some(LlmRunnerDisplayEvent::Reset));
                runtime.ingest_llm_runner_display(session, reset.display.unwrap());
                assert_eq!(
                    projection.retained_stream_events(),
                    vec![HarnessV1StreamEvent::Display(
                        DisplayStreamFrame::DisplayGap
                    )],
                    "{name}: a real display-lane reset still clears live text"
                );
            }
        }
    }
}

#[tokio::test]
async fn broca_native_display_events_coalesce_into_the_harness_subscriber_ring() {
    let runtime = runtime();
    runtime
        .prepare_harness_subscription(&json!({"session_id": "ses_broca_display"}))
        .unwrap();
    for bytes in [
            br#"{"kind":"display","event":{"type":"reasoning_delta","message_id":"msg-broca","delta":"think "}}"#.as_slice(),
            br#"{"kind":"display","event":{"type":"reasoning_delta","message_id":"msg-broca","delta":"once"}}"#.as_slice(),
        ] {
            let parsed = parse_subscription_event("ses_broca_display", bytes, false).unwrap();
            runtime.ingest_llm_runner_display(
                "ses_broca_display",
                parsed.display.expect("native Broca display event"),
            );
        }
    let completed = parse_subscription_event(
            "ses_broca_display",
            br#"{"kind":"control","cursor":{"wal_seq":9,"sub_index":0},"unit":{"type":"assistant_message"}}"#,
            false,
        )
        .unwrap();
    assert!(completed.display_flush);
    runtime.flush_display_session("ses_broca_display");

    assert_eq!(
        runtime
            .harness_projection("ses_broca_display")
            .unwrap()
            .retained_stream_events(),
        vec![HarnessV1StreamEvent::Display(DisplayStreamFrame::Display {
            session_id: "ses_broca_display".into(),
            message_id: "msg-broca".into(),
            chunk: "think once".into(),
            part_type: DisplayPartType::Reasoning,
        })]
    );
}

#[tokio::test]
async fn runner_054_skipped_events_preserve_pending_and_published_phone_display_text() {
    for event in [
        json!({"type":"future_event"}),
        json!({"type":"tool_started","mid":"m","tool_call_id":"c","arguments":"{}"}),
    ] {
        for published in [false, true] {
            let runtime = runtime();
            let session = "ses_skipped_display";
            runtime
                .prepare_harness_subscription(&json!({"session_id":session}))
                .unwrap();
            let delta = parse_subscription_event(session, br#"{"kind":"display","event":{"type":"text_delta","message_id":"m","delta":"earlier text"}}"#, false).unwrap();
            runtime.ingest_llm_runner_display(session, delta.display.unwrap());
            if published {
                runtime.flush_display_session(session);
            }
            for lane in ["display", "control"] {
                let bytes = serde_json::to_vec(&json!({"kind":lane,"event":event})).unwrap();
                let parsed = parse_subscription_event(session, &bytes, false).unwrap();
                if let Some(display) = parsed.display {
                    runtime.ingest_llm_runner_display(session, display);
                }
            }
            runtime.flush_display_session(session);
            assert_eq!(
                runtime
                    .harness_projection(session)
                    .unwrap()
                    .retained_stream_events(),
                vec![HarnessV1StreamEvent::Display(DisplayStreamFrame::Display {
                    session_id: session.into(),
                    message_id: "m".into(),
                    chunk: "earlier text".into(),
                    part_type: DisplayPartType::Text,
                })],
                "event={event}, published={published}"
            );
        }
    }
}

#[tokio::test]
async fn runner_060_tool_events_preserve_optional_times_and_surrounding_display_text() {
    use cortexkit_role_llm_runner::live::LiveEvent;
    for time in [None, Some(1_790_123_456_789_u64)] {
        let runtime = runtime();
        let session = "ses_060_tool_event";
        runtime
            .prepare_harness_subscription(&json!({"session_id":session}))
            .unwrap();
        let before = parse_subscription_event(session, br#"{"kind":"display","event":{"type":"text_delta","message_id":"m","delta":"before "}}"#, false).unwrap();
        runtime.ingest_llm_runner_display(session, before.display.unwrap());
        let mut started = json!({"type":"tool_started", "mid":"m", "tool_call_id":"c", "name":"read", "arguments":"{}"});
        let mut finished = json!({"type":"tool_finished", "mid":"m", "tool_call_id":"c", "outcome":"ok", "output_bytes":5});
        if let Some(time) = time {
            started["started_at"] = json!(time);
            finished["finished_at"] = json!(time);
        }
        let LiveEvent::ToolStarted(decoded) = LiveEvent::decode_strict(&started).unwrap() else {
            panic!("expected tool_started");
        };
        assert_eq!(decoded.started_at, time);
        let encoded = serde_json::to_value(decoded).unwrap();
        assert_eq!(
            encoded.get("started_at"),
            time.map(|time| json!(time)).as_ref()
        );
        let LiveEvent::ToolFinished(decoded) = LiveEvent::decode_strict(&finished).unwrap() else {
            panic!("expected tool_finished");
        };
        assert_eq!(decoded.finished_at, time);
        let encoded = serde_json::to_value(decoded).unwrap();
        assert_eq!(
            encoded.get("finished_at"),
            time.map(|time| json!(time)).as_ref()
        );
        for event in [started, finished] {
            for lane in ["control", "display"] {
                let bytes = serde_json::to_vec(&json!({"kind":lane,"event":event})).unwrap();
                let parsed = parse_subscription_event(session, &bytes, false).unwrap();
                assert!(
                    parsed.display.is_none(),
                    "recognized tool events are not text display frames"
                );
                assert!(parsed.events.is_empty());
            }
        }
        let after = parse_subscription_event(
            session,
            br#"{"kind":"display","event":{"type":"text_delta","message_id":"m","delta":"after"}}"#,
            false,
        )
        .unwrap();
        runtime.ingest_llm_runner_display(session, after.display.unwrap());
        runtime.flush_display_session(session);
        assert_eq!(
            runtime
                .harness_projection(session)
                .unwrap()
                .retained_stream_events(),
            vec![HarnessV1StreamEvent::Display(DisplayStreamFrame::Display {
                session_id: session.into(),
                message_id: "m".into(),
                chunk: "before after".into(),
                part_type: DisplayPartType::Text,
            })]
        );
    }
}

#[test]
fn runner_060_recognized_tool_events_emit_no_skip_warning() {
    let output = std::process::Command::new(prefrontal_test_support::current_test_exe().unwrap())
            .args(["--exact", "manager_runtime::tests::runner_060_tool_events_preserve_optional_times_and_surrounding_display_text", "--nocapture"])
            .output().unwrap();
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(output.status.success(), "{stdout}\n{stderr}");
    assert!(
        stdout.contains("1 passed"),
        "the tool-event probe must execute: {stdout}"
    );
    assert!(
        !stderr.contains("skipping unrecognized live display event"),
        "{stderr}"
    );
}

#[tokio::test]
async fn display_lane_truth_isolation_keeps_candidacy_and_store_rows_identical() {
    let runtime = runtime();
    runtime.work.insert_candidacy(
        runtime.work_context().ports,
        "ses_isolated".into(),
        SessionCandidacy::new(1, "provider".into(), None),
    );
    let candidacy_before = format!(
        "{:?}",
        runtime
            .work
            .candidacy
            .lock()
            .unwrap()
            .get("ses_isolated")
            .unwrap()
    );
    let rows_before = sqlite_total_rows(&runtime.core_ctx.sqlite_path);

    for (part_type, delta) in [("reasoning", "why"), ("text", "answer")] {
        runtime.ingest_display_delta(DisplayDeltaIngress {
            session_id: "ses_isolated".into(),
            message_id: "msg_isolated".into(),
            delta_text: delta.into(),
            part_type: if part_type == "text" {
                DisplayPartType::Text
            } else {
                DisplayPartType::Reasoning
            },
            flush: part_type == "text",
        });
    }

    assert_eq!(
        format!(
            "{:?}",
            runtime
                .work
                .candidacy
                .lock()
                .unwrap()
                .get("ses_isolated")
                .unwrap()
        ),
        candidacy_before,
        "display activity must never become candidacy input"
    );
    assert_eq!(
        sqlite_total_rows(&runtime.core_ctx.sqlite_path),
        rows_before,
        "all display activity must create zero durable rows"
    );
    assert_eq!(
        runtime.core_ctx.observable.lock().unwrap().last_event_seq,
        0
    );
}

fn prompt_or_notice_count(rt: &ManagerRuntime, prefix: &str) -> Result<i64, String> {
    if prefix.starts_with("undeclared-idle-finalize-") || prefix.starts_with("revival-generation-")
    {
        rusqlite::Connection::open(&rt.core_ctx.sqlite_path)
            .map_err(|e| e.to_string())?
            .query_row(
                "SELECT count(*) FROM inbox_item WHERE json_extract(source_json,'$.key') LIKE ?1",
                [format!("{prefix}%")],
                |r| r.get(0),
            )
            .map_err(|e| e.to_string())
    } else {
        rt.store
            .as_ref()
            .count_effect_intents_with_prefix(prefix)
            .map_err(|e| e.to_string())
    }
}
fn idle_mason_fixture() -> (Arc<ManagerRuntime>, String) {
    let rt = runtime();
    register_parent_heads(&rt);
    let row = rt
        .store
        .record_task(
            &RecordTaskInput {
                background_task_id: "bg_idle_notice".into(),
                parent_session_id: Some("ses_parent".into()),
                agent: Some("mason".into()),
                substrate: Some("broca".into()),
                task_state: Some("running".into()),
                status_snapshot: "running".into(),
                owner_provider_id: Some(BROCA_SUBSTRATE_OWNER.into()),
                parent_provider_id: Some("prov-unconditional-sweep".into()),
                ..Default::default()
            },
            1_000,
        )
        .unwrap();
    rt.store
        .set_task_session(
            "bg_idle_notice",
            "broca:idle-notice",
            row.row_version,
            1_000,
        )
        .unwrap();
    let item = rt
        .store
        .create_item(
            &prefrontal_core::work_graph::types::CreateWorkItemInput::new(
                prefrontal_core::work_graph::types::WorkItemType::Task,
                "idle specimen",
            ),
        )
        .unwrap();
    rt.store.link_execution(&item.id, "bg_idle_notice").unwrap();
    // These heuristic tests exercise the fallback for legacy work without a
    // durable owner. Owned work uses the shared movement-based monitor.
    rusqlite::Connection::open(&rt.core_ctx.sqlite_path)
        .unwrap()
        .execute(
            "DELETE FROM work_owner WHERE kind='task' AND id='bg_idle_notice'",
            [],
        )
        .unwrap();
    rt.work
        .unconditional_completion_sweep_transcripts
        .lock()
        .unwrap()
        .insert(
            "broca:idle-notice".into(),
            vec![unconditional_sweep_message(
                "Earlier line\nWaiting for the comment review.",
                1_000,
                false,
            )],
        );
    *rt.work.llm_runner_status_override.lock().unwrap() =
        Some(crate::llm_runner_consumer::LlmRunnerStatusSnapshot {
            state: Some(crate::llm_runner_consumer::LlmRunnerLineageRunState::Idle),
            ..Default::default()
        });
    *rt.work.dispatch_outcome_override.lock().unwrap() = Some(DispatchOutcome::Result {
        result_json: "{}".into(),
    });
    (rt, item.id)
}

fn idle_mason_notices(rt: &ManagerRuntime) -> Vec<String> {
    let conn = rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap();
    let mut statement = conn.prepare("SELECT json_extract(source_json,'$.payload') FROM inbox_item WHERE family='worker_stall_notice' AND json_extract(source_json,'$.key') LIKE 'idle-mason:%' ORDER BY insert_seq").unwrap();
    let notices = statement
        .query_map([], |row| row.get(0))
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    notices
}

pub(crate) fn broca_terminal_backstop_fixture() -> (Arc<ManagerRuntime>, String, String, i64) {
    let rt = runtime();
    let now = now_ms();
    let task_id = "bg_missed_broca_terminal".to_string();
    let session = "broca:missed-terminal".to_string();
    let row = rt
        .store
        .record_task(
            &RecordTaskInput {
                background_task_id: task_id.clone(),
                parent_session_id: Some("ses_parent".into()),
                agent: Some("mason".into()),
                substrate: Some("broca".into()),
                owner_provider_id: Some(BROCA_SUBSTRATE_OWNER.into()),
                parent_provider_id: Some("prov-unconditional-sweep".into()),
                task_state: Some("running".into()),
                status_snapshot: "running".into(),
                ..Default::default()
            },
            now - 600_000,
        )
        .unwrap();
    rt.store
        .set_task_session(&task_id, &session, row.row_version, now - 600_000)
        .unwrap();
    // A recent manager write must not postpone polling a run that has produced no control events.
    // Keep the queued send request and its opaque submission ID so the
    // backstop resolves delivery from Broca's receipt instead of deriving a run ID.
    rt.store
        .set_task_substrate_run_json(
            &task_id,
            Some(
                &json!({
                    "active_run_id":"run-next", "latest_run_id":"run-next",
                    "queued_send_ids":["terminal-send"],
                    "queued_submission_ids":["opaque-terminal-admission"],
                    "send_submissions":{"terminal-send":"opaque-terminal-admission"},
                    "send_requests":{"terminal-send":{
                        "send_id":"terminal-send", "project_root":rt.core_ctx.project_root,
                        "request":{"send_id":"terminal-send", "prompt":"finish the task"}
                    }},
                    "last_control_event_at":now - 300_000
                })
                .to_string(),
            ),
            now,
        )
        .unwrap();
    let broca =
        crate::runtime_tests::runner::llm_runner_consumer_ephemeral_route::ScriptedBroca::new(
            Arc::new(|_, request| {
                Box::pin(async move {
                    // An owner hold forbids the legacy same-id send fallback;
                    // reconciliation must query its receipt without admitting work.
                    assert_eq!(request["method"], "session.send_status");
                    assert_eq!(request["params"]["send_id"], "terminal-send");
                    Ok(json!({"state":"active", "run_id":"run-next"}))
                })
            }),
        );
    *broca.description.lock().unwrap() =
        json!({"majors":[{"version":"llm-runner/v1"}],"capabilities":["send_status"]});
    rt.work.set_llm_runner_consumer_for_test(broca.consumer());
    rt.work
        .unconditional_completion_sweep_transcripts
        .lock()
        .unwrap()
        .insert(
            session.clone(),
            vec![unconditional_sweep_message(
                &unconditional_sweep_declaration(&task_id),
                now - 100,
                false,
            )],
        );
    *rt.work.dispatch_outcome_override.lock().unwrap() = Some(DispatchOutcome::Result {
        result_json: "{}".into(),
    });
    (rt, task_id, session, now)
}

pub(crate) use crate::test_runtime::worker_liveness::{
    completed_undeclared_task_fixture, record_worker_parent_wait_ask, seed_probe_worker,
    seed_unconditional_completion_sweep_task_created_at,
};
use crate::test_runtime::worker_liveness::{
    linked_worker_checkout, owned_runner_stall_fixture, script_stall_watch_broca_step,
    seed_stall_watch_worker, STALL_WATCH_NOW,
};
fn record_worker_permission_wait(
    rt: &ManagerRuntime,
    task_id: &str,
    session_id: &str,
    asked_at: i64,
) {
    let input: prefrontal_core::ask::types::RecordAskInput = serde_json::from_value(json!({
        "requestID":"acc_worker_wait","recipientKind":"parent_session","askerSessionID":session_id,
        "taskID":task_id,"parentSessionID":"ses_parent","question":"glob returned access_pending",
        "blocking":true,"askedAt":asked_at
    }))
    .unwrap();
    let run_state = parse_llm_runner_run_state(&rt.store.get_task(task_id).unwrap().unwrap());
    rt.store
        .record_tool_permission_notice(
            "acc_worker_wait",
            "head_ask",
            "{}",
            Some(&input),
            run_state.active_run_id.as_deref(),
            &[],
            asked_at,
        )
        .unwrap();
}

fn seed_contract_stall_worker(rt: &ManagerRuntime, task_id: &str, session_id: &str) {
    seed_unconditional_completion_sweep_task_created_at(
        rt,
        task_id,
        session_id,
        "running",
        1_000,
        Some("ses_parent"),
        None,
        1_000,
    );
    let mut c = SessionCandidacy::new(1_000, "prov-unconditional-sweep".into(), None);
    c.last_status = CanonicalStatus::Idle;
    c.soft_gate_since = Some(2_000);
    c.soft_gate_reason = Some("contract:missing_contract".into());
    c.contract_nudge_attempts = crate::finalization_contract::CONTRACT_MAX_NUDGE_ATTEMPTS;
    c.contract_last_nudge_ms = Some(3_000);
    rt.work
        .insert_candidacy(rt.work_context().ports, session_id.into(), c);
    *rt.work.dispatch_outcome_override.lock().unwrap() = Some(DispatchOutcome::Result {
        result_json: "{}".into(),
    });
}

async fn drive_missing_contract_turn(rt: &ManagerRuntime, session_id: &str, now: i64) {
    let messages = vec![unconditional_sweep_message(
        "Worker remains open.",
        now,
        true,
    )];
    let ContractCheck::Failed {
        nudge_text,
        refusal,
        ..
    } = rt
        .work
        .check_finalization_contract(rt.work_context().ports, session_id, &messages)
        .await
    else {
        panic!("fixture must reach the missing-delivery contract")
    };
    let (attempts, last_nudge) = {
        let map = rt.work.candidacy.lock().unwrap();
        let c = map.get(session_id).unwrap();
        (c.contract_nudge_attempts, c.contract_last_nudge_ms)
    };
    rt.work
        .drive_contract_stall_action(
            rt.work_context().ports,
            session_id,
            "prov-unconditional-sweep",
            attempts,
            last_nudge,
            Some(&nudge_text),
            Some(&refusal),
            now,
        )
        .await;
}

fn cold_mason_runtime(root: &std::path::Path) -> Arc<ManagerRuntime> {
    let descriptor = prefrontal_core_store::dev_descriptor(
        "mason-terminal-restart",
        root.join("store.db").to_string_lossy(),
    );
    let store = Arc::new(prefrontal_core_store::open_migrated_for_tests(&descriptor).unwrap());
    let rt = Arc::new(ManagerRuntime::new_for_tests(
        store,
        root.join("conn.json"),
        root.join("store.db"),
        root.to_path_buf(),
    ));
    rt.core_ctx.projects_consumer.store(Arc::new(
        crate::task_lifecycle::launch_admission::tests::SingleRootAuthority,
    ));
    rt
}

fn restore_smoke_three() -> (
    prefrontal_test_support::ScratchDir,
    Arc<ManagerRuntime>,
    Value,
    Arc<std::sync::Mutex<Vec<Value>>>,
    Arc<std::sync::atomic::AtomicBool>,
    Arc<std::sync::Mutex<Value>>,
) {
    let fixture: Value = serde_json::from_str(include_str!(
        "../../../../test-vectors/broca-mason-restart-recovery-v1/terminal-without-report.json"
    ))
    .unwrap();
    let scratch = prefrontal_test_support::ScratchDir::new("mason-terminal-restart");
    let before = cold_mason_runtime(scratch.path());
    let t = &fixture["task"];
    let id = t["background_task_id"].as_str().unwrap();
    let created = t["time_created"].as_i64().unwrap();
    let start = t["started_at"].as_i64().unwrap();
    let recorded = before
        .store
        .record_task(
            &RecordTaskInput {
                background_task_id: id.into(),
                agent: Some("mason".into()),
                substrate: Some("broca".into()),
                owner_provider_id: Some("substrate:broca".into()),
                task_state: Some("running".into()),
                status_snapshot: "running".into(),
                parent_directory: Some(scratch.path().to_string_lossy().into_owned()),
                model_json: Some(fixture["model"].to_string()),
                ..Default::default()
            },
            created,
        )
        .unwrap();
    before
        .store
        .set_task_session(id, id, recorded.row_version, start)
        .unwrap();
    let task = before.store.get_task(id).unwrap().unwrap();
    before
        .store
        .update_task_state(
            id,
            &TaskStateUpdate {
                started_at: Some(start),
                ..Default::default()
            },
            task.row_version,
            start,
        )
        .unwrap();
    before
        .store
        .set_task_substrate_run_json(
            id,
            Some(&fixture["state"].to_string()),
            t["time_updated"].as_i64().unwrap(),
        )
        .unwrap();
    let receipt = &fixture["initial_effect_tombstone"];
    let effect_id = receipt["effect_id"].as_str().unwrap();
    let settled = receipt["settled_at"].as_i64().unwrap();
    before
        .store
        .record_intent(
            &RecordIntentInput {
                effect_id: effect_id.into(),
                task_id: Some(id.into()),
                effect_type: "prompt_session".into(),
                target_session: Some(id.into()),
                owner_provider: "substrate:broca".into(),
                intent_epoch: 0,
                transport: Some("in_process".into()),
                payload_json: "{}".into(),
                reconcile_deadline: None,
            },
            start,
        )
        .unwrap();
    before
        .store
        .settle_intent(
            effect_id,
            0,
            &prefrontal_core::effects::types::IntentOutcome::Completed {
                result_json: "{}".into(),
            },
            settled,
        )
        .unwrap();
    assert_eq!(before.store.prune_settled_intents(settled + 1).unwrap(), 1);
    assert!(before.store.get_intent(effect_id).unwrap().is_none());
    assert_eq!(
        before.store.completed_effect_settled_at(effect_id).unwrap(),
        Some(settled)
    );
    drop(before);
    // Reopen the durable store with an entirely new runtime and no candidacy or callback.
    let rt = cold_mason_runtime(scratch.path());
    let calls = Arc::new(std::sync::Mutex::new(Vec::new()));
    let unavailable = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let read = Arc::new(std::sync::Mutex::new(
        json!({"history_version":1,"incarnation":"worker-record","messages":[],"lineage_state":{"state":"completed"}}),
    ));
    rt.work.set_llm_runner_consumer_for_test(Arc::new(
        crate::runtime_tests::runner::llm_runner_consumer::mason_restart_consumer_for_test(
            calls.clone(),
            unavailable.clone(),
            read.clone(),
        ),
    ));
    (scratch, rt, fixture, calls, unavailable, read)
}

#[tokio::test]
async fn agent_runner_structured_output_samples() {
    use crate::finalization_contract::{
        mason_delivery_for_task, mason_result_for_task, mason_submission_report,
    };
    use crate::llm_runner_consumer::decode_run_status_reply_for_test;
    use crate::runtime_tests::runner::llm_runner_consumer::structured_output_sample_consumer_for_test;
    use crate::structured_output::{ContractReply, OneshotContract, RunReport};
    use cortexkit_role_llm_runner::structured_output::Mode;
    use sha2::{Digest, Sha256};

    macro_rules! bytes {
        ($name:literal) => {
            include_bytes!(concat!(
                "../../../../test-vectors/structured-output-v1/",
                $name
            ))
        };
    }
    let samples: &[(&str, &[u8], &str, &str)] = &[
        (
            "submit-passed.json",
            bytes!("submit-passed.json"),
            "submit_tool",
            "passed",
        ),
        (
            "submit-failed.json",
            bytes!("submit-failed.json"),
            "submit_tool",
            "failed",
        ),
        (
            "submit-absent.json",
            bytes!("submit-absent.json"),
            "submit_tool",
            "absent",
        ),
        (
            "submit-skipped.json",
            bytes!("submit-skipped.json"),
            "submit_tool",
            "passed",
        ),
        (
            "submit-truncated.json",
            bytes!("submit-truncated.json"),
            "submit_tool",
            "failed",
        ),
        (
            "final-text-passed.json",
            bytes!("final-text-passed.json"),
            "final_text",
            "passed",
        ),
        (
            "final-text-failed.json",
            bytes!("final-text-failed.json"),
            "final_text",
            "failed",
        ),
    ];
    let sums = bytes!("SHA256SUMS");
    assert_eq!(
        format!("{:x}", Sha256::digest(sums)),
        "c746bd48799d06269979ef52a2bfd61c21ad646351a349b67474d9eca4642605"
    );
    let sums = std::str::from_utf8(sums).unwrap();
    assert_eq!(sums.lines().count(), samples.len() + 1);
    for (name, bytes) in samples
        .iter()
        .map(|&(name, bytes, _, _)| (name, bytes))
        .chain([("README.md", bytes!("README.md").as_slice())])
    {
        let digest = format!("{:x}", Sha256::digest(bytes));
        assert!(
            sums.lines()
                .any(|line| line.split_whitespace().eq([digest.as_str(), name])),
            "checksum: {name}"
        );
    }

    let rt = runtime();
    let final_text = OneshotContract::new(
        "sample",
        "sample",
        || json!({"type":"object","properties":{"n":{"type":"integer"}},"required":["n"]}),
        |text| {
            serde_json::from_str::<Value>(text)
                .ok()
                .and_then(|v| v["n"].as_i64())
                .is_some()
        },
    );
    for &(name, bytes, mode, validation) in samples {
        let session = format!("broca:structured-output-{name}");
        let pair: Value = serde_json::from_slice(bytes).unwrap();
        let run = pair["run_result"]["run_id"].as_str().unwrap().to_owned();
        let snapshot = decode_run_status_reply_for_test(pair["run_status"].clone());
        let report = snapshot.structured_output.expect(name);
        let consumer = Arc::new(structured_output_sample_consumer_for_test(pair));
        rt.work.set_llm_runner_consumer_for_test(consumer.clone());
        let result = consumer
            .run_result(&rt.core_ctx.project_root, &session, &run)
            .await
            .expect(name);
        assert_eq!(result.run_id, run, "{name}");
        assert_eq!(result.state, LlmRunnerLineageRunState::Completed, "{name}");
        assert_eq!(snapshot.state, Some(result.state), "{name}");
        assert_eq!(
            RunReport::from_status_member(result.structured_output.as_ref()).as_ref(),
            Some(&report),
            "{name}"
        );
        assert_eq!(report.mode.as_deref(), Some(mode), "{name}");
        assert_eq!(report.validation, validation, "{name}");
        assert_eq!(report.enforcement, "best_effort", "{name}");
        assert_eq!(report.reason.as_deref(), Some("host_unsupported"), "{name}");
        assert_eq!(report.enforced_validated_reply(), None, "{name}");
        assert!(
            crate::consult::reply_contracts::best_effort_decoded_reply(
                &crate::consult::reply_contracts::SPEC_MEMBER_CONTRACT,
                &report
            )
            .is_none(),
            "{name}"
        );
        assert!(
            crate::consult::reply_contracts::best_effort_decoded_reply(
                &crate::consult::reply_contracts::SPEC_AGGREGATOR_CONTRACT,
                &report
            )
            .is_none(),
            "{name}"
        );

        let id = format!("bg_{name}");
        seed_unconditional_completion_sweep_task_created_at(
            &rt, &id, &session, "running", 101, None, None, 100,
        );
        rt.store
            .set_task_substrate_run_json(
                &id,
                Some(&json!({"mason_run_anchors":{(&run):100}}).to_string()),
                101,
            )
            .unwrap();
        let task = rt.store.get_task(&id).unwrap().unwrap();
        rt.work.capture_pending_mason_reports(&task).await;
        let task = rt.store.get_task(&id).unwrap().unwrap();
        let state = parse_llm_runner_run_state(&task);
        let stored = &state.mason_submissions.get(&run).expect(name).report;
        assert_eq!(stored["validation"], validation, "{name}");
        assert_eq!(stored["enforcement"], "best_effort", "{name}");
        assert_eq!(stored["reason"], "host_unsupported", "{name}");

        assert!(mason_delivery_for_task(&task, &[]).is_none(), "{name}");
        let (_, refusal) = mason_result_for_task(&task, &[]);
        match name {
            "submit-passed.json" | "submit-skipped.json" => {
                assert_eq!(stored["value"], json!({"n":1}), "{name}");
                // The sample schema asks for n, not a Mason delivery declaration.
                assert_eq!(refusal.as_deref(), Some("status is missing"), "{name}");
                if name == "submit-skipped.json" {
                    assert_eq!(
                        stored["skipped_siblings"],
                        json!([{"tool":"read","tool_call_id":"later"}])
                    );
                }
            }
            "submit-absent.json" => {
                assert!(matches!(
                    ContractReply::from_report(Some(&report), Mode::SubmitTool),
                    ContractReply::Absent
                ));
                assert!(report.value.is_none());
                assert!(mason_submission_report(&task).is_none());
                assert_eq!(
                    refusal, None,
                    "missing declaration, not an invalid submission"
                );
            }
            "submit-failed.json" | "submit-truncated.json" => {
                let Some(invalid) = report.invalid_submission(Mode::SubmitTool) else {
                    panic!("{name}: expected invalid submission")
                };
                assert_eq!(refusal.as_deref(), Some(invalid.detail.as_str()), "{name}");
                assert!(
                    invalid
                        .detail
                        .ends_with("; enforcement best_effort (host_unsupported)"),
                    "{name}"
                );
                let errors = report.errors.unwrap();
                if name == "submit-truncated.json" {
                    assert_eq!(errors.len(), 32);
                    assert!(errors.iter().all(|error| error.len() <= 256));
                    assert!(invalid.detail.contains("; and 24 more;"));
                    assert_eq!(stored["value"].as_object().unwrap().len(), 40);
                } else {
                    assert_eq!(errors, [r#"#/n: "wrong" is not of type "integer""#]);
                    assert_eq!(stored["value"], json!({"n":"wrong"}));
                }
            }
            "final-text-passed.json" | "final-text-failed.json" => {
                let text = &result.final_message.expect(name).text;
                let reply = ContractReply::from_report(Some(&report), final_text.mode());
                if name == "final-text-passed.json" {
                    let ContractReply::Submitted(value) = reply else {
                        panic!("{name}: expected validated JSON")
                    };
                    assert_eq!(value, r#"{"n":1}"#);
                    assert_eq!(text, &value);
                    assert!(final_text.reply_parses(text));
                } else {
                    assert!(matches!(reply, ContractReply::Text));
                    assert_eq!(text, r#"{"n":"wrong"}"#);
                    assert!(!final_text.reply_parses(text));
                }
            }
            _ => unreachable!("unexpected sample {name}"),
        }
    }
}

#[tokio::test]
async fn claude_code_structured_output_samples() {
    use crate::finalization_contract::{mason_result_for_task, mason_submission_report};
    use crate::runtime_tests::runner::llm_runner_consumer::structured_output_sample_consumer_for_test;
    use crate::structured_output::{ContractReply, RunReport};
    use cortexkit_role_llm_runner::structured_output::Mode;
    use sha2::{Digest, Sha256};

    macro_rules! bytes {
        ($name:literal) => {
            include_bytes!(concat!(
                "../../../../test-vectors/structured-output-claude-code-v1/",
                $name
            ))
        };
    }
    let samples: &[(&str, &[u8], Option<(&str, &str)>)] = &[
        (
            "submit-passed.json",
            bytes!("submit-passed.json"),
            Some(("submit_tool", "passed")),
        ),
        (
            "submit-failed.json",
            bytes!("submit-failed.json"),
            Some(("submit_tool", "failed")),
        ),
        (
            "submit-absent.json",
            bytes!("submit-absent.json"),
            Some(("submit_tool", "absent")),
        ),
        (
            "submit-skipped.json",
            bytes!("submit-skipped.json"),
            Some(("submit_tool", "passed")),
        ),
        (
            "final-text-passed.json",
            bytes!("final-text-passed.json"),
            Some(("final_text", "passed")),
        ),
        (
            "final-text-failed.json",
            bytes!("final-text-failed.json"),
            Some(("final_text", "failed")),
        ),
        (
            "host-interrupted.json",
            bytes!("host-interrupted.json"),
            None,
        ),
    ];
    let sums = bytes!("SHA256SUMS");
    assert_eq!(
        format!("{:x}", Sha256::digest(sums)),
        "a582d48ef46e2cdb64b66d1893b251dfc34a0a828c27648d962bf942fd8fce65"
    );
    let sums = std::str::from_utf8(sums).unwrap();
    assert_eq!(sums.lines().count(), samples.len() + 1);
    for (name, bytes) in samples
        .iter()
        .map(|&(name, bytes, _)| (name, bytes))
        .chain([("README.md", bytes!("README.md").as_slice())])
    {
        let digest = format!("{:x}", Sha256::digest(bytes));
        assert!(
            sums.lines()
                .any(|line| line.split_whitespace().eq([digest.as_str(), name])),
            "checksum: {name}"
        );
    }

    let rt = runtime();
    for &(name, bytes, expected_report) in samples {
        let session = format!("broca:claude-code-structured-output-{name}");
        let pair: Value = serde_json::from_slice(bytes).unwrap();
        let run = pair["run_result"]["run_id"].as_str().unwrap().to_owned();
        let consumer = Arc::new(structured_output_sample_consumer_for_test(pair));
        let snapshot = consumer
            .status_snapshot(&rt.core_ctx.project_root, &session, Some(&run))
            .await
            .expect(name);
        let result = consumer
            .run_result(&rt.core_ctx.project_root, &session, &run)
            .await
            .expect(name);
        assert_eq!(snapshot.run_id.as_deref(), Some(run.as_str()), "{name}");
        assert_eq!(result.run_id, run, "{name}");
        assert_eq!(snapshot.state, Some(result.state), "{name}");

        let Some((mode, validation)) = expected_report else {
            assert_eq!(result.state, LlmRunnerLineageRunState::Interrupted);
            assert_eq!(snapshot.reason.as_deref(), Some("host_interrupted"));
            assert_eq!(result.reason.as_deref(), Some("host_interrupted"));
            assert!(snapshot.structured_output.is_none());
            assert!(result.structured_output.is_none());
            assert!(result.final_message.is_none());
            continue;
        };
        assert_eq!(result.state, LlmRunnerLineageRunState::Completed, "{name}");
        let report = snapshot.structured_output.expect(name);
        assert_eq!(
            RunReport::from_status_member(result.structured_output.as_ref()).as_ref(),
            Some(&report),
            "{name}"
        );
        assert_eq!(report.mode.as_deref(), Some(mode), "{name}");
        assert_eq!(report.validation, validation, "{name}");
        assert_eq!(report.enforcement, "best_effort", "{name}");
        assert_eq!(report.reason.as_deref(), Some("host_unsupported"), "{name}");
        assert_eq!(report.enforced_validated_reply(), None, "{name}");

        if mode == "submit_tool" {
            rt.work.set_llm_runner_consumer_for_test(consumer);
            let id = format!("bg_claude_code_{name}");
            seed_unconditional_completion_sweep_task_created_at(
                &rt, &id, &session, "running", 101, None, None, 100,
            );
            rt.store
                .set_task_substrate_run_json(
                    &id,
                    Some(&json!({"mason_run_anchors":{(&run):100}}).to_string()),
                    101,
                )
                .unwrap();
            let task = rt.store.get_task(&id).unwrap().unwrap();
            rt.work.capture_pending_mason_reports(&task).await;
            let task = rt.store.get_task(&id).unwrap().unwrap();
            let state = parse_llm_runner_run_state(&task);
            assert_eq!(
                state.mason_submissions.get(&run).expect(name).report["validation"],
                validation,
                "{name}"
            );
            let selected = mason_submission_report(&task);
            let (_, refusal) = mason_result_for_task(&task, &[]);
            match name {
                "submit-passed.json" | "submit-skipped.json" => {
                    assert_eq!(selected.as_ref(), Some(&report), "{name}");
                    // The sample schema asks for `n`; Mason's delivery check still requires `status`.
                    assert_eq!(refusal.as_deref(), Some("status is missing"), "{name}");
                    if name == "submit-skipped.json" {
                        assert_eq!(report.value, Some(json!({"n":2})));
                        assert_eq!(
                            serde_json::to_value(&report.skipped_siblings).unwrap(),
                            json!([
                                {"tool":"echo","tool_call_id":"toolu_siblings_read_only_2"},
                                {"tool":"submit_result","tool_call_id":"toolu_siblings_read_only_3"}
                            ])
                        );
                    } else {
                        assert_eq!(report.value, Some(json!({"n":1})));
                    }
                }
                "submit-failed.json" => {
                    assert_eq!(selected.as_ref(), Some(&report));
                    let ContractReply::Invalid(invalid) =
                        ContractReply::from_report(selected.as_ref(), Mode::SubmitTool)
                    else {
                        panic!("expected invalid submission")
                    };
                    assert_eq!(refusal.as_deref(), Some(invalid.detail.as_str()));
                    assert_eq!(
                        report.errors.unwrap(),
                        [r#"#/n: "wrong" is not of type "integer""#]
                    );
                    assert_eq!(report.value, Some(json!({"n":"wrong"})));
                }
                "submit-absent.json" => {
                    assert!(matches!(
                        ContractReply::from_report(Some(&report), Mode::SubmitTool),
                        ContractReply::Absent
                    ));
                    assert!(report.value.is_none());
                    assert!(report.errors.is_none());
                    assert!(selected.is_none());
                    assert!(refusal.is_none());
                }
                _ => unreachable!("unexpected submit sample {name}"),
            }
        } else {
            let text = result.final_message.expect(name).text;
            let reply = ContractReply::from_report(Some(&report), Mode::FinalText);
            if validation == "passed" {
                let ContractReply::Submitted(value) = reply else {
                    panic!("{name}: expected validated JSON")
                };
                assert_eq!(value, r#"{"n":3}"#);
                assert_eq!(text, value);
            } else {
                assert!(matches!(reply, ContractReply::Text));
                assert_eq!(text, r#"{"n":"no"}"#);
                assert_eq!(report.value, Some(json!({"n":"no"})));
                assert_eq!(
                    report.errors.unwrap(),
                    [r#"#/n: "no" is not of type "integer""#]
                );
            }
        }
    }
}

#[tokio::test]
async fn pi_structured_output_samples() {
    use crate::finalization_contract::{mason_result_for_task, mason_submission_report};
    use crate::runtime_tests::runner::llm_runner_consumer::structured_output_sample_consumer_for_test;
    use crate::structured_output::{ContractReply, RunReport};
    use cortexkit_role_llm_runner::structured_output::Mode;
    use sha2::{Digest, Sha256};

    macro_rules! bytes {
        ($name:literal) => {
            include_bytes!(concat!(
                "../../../../test-vectors/structured-output-pi-v1/",
                $name
            ))
        };
    }
    let samples: &[(&str, &[u8], Mode, &str)] = &[
        (
            "submit-passed.json",
            bytes!("submit-passed.json"),
            Mode::SubmitTool,
            "passed",
        ),
        (
            "submit-failed.json",
            bytes!("submit-failed.json"),
            Mode::SubmitTool,
            "failed",
        ),
        (
            "submit-absent.json",
            bytes!("submit-absent.json"),
            Mode::SubmitTool,
            "absent",
        ),
        (
            "submit-skipped.json",
            bytes!("submit-skipped.json"),
            Mode::SubmitTool,
            "passed",
        ),
        (
            "final-text-passed.json",
            bytes!("final-text-passed.json"),
            Mode::FinalText,
            "passed",
        ),
        (
            "final-text-failed.json",
            bytes!("final-text-failed.json"),
            Mode::FinalText,
            "failed",
        ),
    ];
    let sums = bytes!("SHA256SUMS");
    assert_eq!(
        format!("{:x}", Sha256::digest(sums)),
        "8f355ec57253f67c59f8f7713c430af633a4782eb092d078bde84392ba19f8e2"
    );
    let sums = std::str::from_utf8(sums).unwrap();
    assert_eq!(sums.lines().count(), samples.len() + 1);
    for (name, bytes) in samples
        .iter()
        .map(|&(name, bytes, _, _)| (name, bytes))
        .chain([("README.md", bytes!("README.md").as_slice())])
    {
        let digest = format!("{:x}", Sha256::digest(bytes));
        assert!(
            sums.lines()
                .any(|line| line.split_whitespace().eq([digest.as_str(), name])),
            "checksum: {name}"
        );
    }

    let rt = runtime();
    for &(name, bytes, mode, validation) in samples {
        let pair: Value = serde_json::from_slice(bytes).expect(name);
        let run = pair["run_result"]["run_id"]
            .as_str()
            .expect(name)
            .to_owned();
        let session = format!("broca:pi-structured-output-{name}");
        let consumer = Arc::new(structured_output_sample_consumer_for_test(pair));
        let snapshot = consumer
            .status_snapshot(&rt.core_ctx.project_root, &session, Some(&run))
            .await
            .unwrap_or_else(|err| panic!("{name} run.status: {err:?}"));
        let result = consumer
            .run_result(&rt.core_ctx.project_root, &session, &run)
            .await
            .unwrap_or_else(|err| panic!("{name} run.result: {err:?}"));
        assert_eq!(
            snapshot.run_id.as_deref(),
            Some(run.as_str()),
            "{name} run.status run_id"
        );
        assert_eq!(result.run_id, run, "{name} run.result run_id");
        assert_eq!(
            result.state,
            LlmRunnerLineageRunState::Completed,
            "{name} run.result state"
        );
        assert_eq!(
            snapshot.state,
            Some(result.state),
            "{name} run.status state"
        );
        let report = snapshot
            .structured_output
            .unwrap_or_else(|| panic!("{name} run.status missing structured_output"));
        assert_eq!(
            RunReport::from_status_member(result.structured_output.as_ref()).as_ref(),
            Some(&report),
            "{name} run.result structured_output"
        );
        assert_eq!(report.mode.as_deref(), Some(mode.as_str()), "{name} mode");
        assert_eq!(report.validation, validation, "{name} validation");
        assert_eq!(report.enforcement, "best_effort", "{name} enforcement");
        assert_eq!(
            report.reason.as_deref(),
            Some("host_unsupported"),
            "{name} reason"
        );
        assert_eq!(report.enforced_validated_reply(), None, "{name}");

        if mode == Mode::SubmitTool {
            let expected_skipped = match name {
                "submit-failed.json" => json!([{"tool":"bash","tool_call_id":"after_invalid"}]),
                // The earlier plan tool ran; Pi refused the second listed call before execution.
                "submit-skipped.json" => json!([
                    {"tool":"bash","tool_call_id":"third"},
                    {"tool":"bash","tool_call_id":"ill_typed"}
                ]),
                _ => json!([]),
            };
            assert_eq!(
                serde_json::to_value(&report.skipped_siblings).unwrap(),
                expected_skipped,
                "{name} skipped_siblings"
            );

            rt.work.set_llm_runner_consumer_for_test(consumer);
            let id = format!("bg_pi_{name}");
            seed_unconditional_completion_sweep_task_created_at(
                &rt, &id, &session, "running", 101, None, None, 100,
            );
            rt.store
                .set_task_substrate_run_json(
                    &id,
                    Some(&json!({"mason_run_anchors":{(&run):100}}).to_string()),
                    101,
                )
                .unwrap();
            let task = rt.store.get_task(&id).unwrap().unwrap();
            rt.work.capture_pending_mason_reports(&task).await;
            let task = rt.store.get_task(&id).unwrap().unwrap();
            let state = parse_llm_runner_run_state(&task);
            let stored = &state.mason_submissions.get(&run).expect(name).report;
            assert_eq!(stored["validation"], validation, "{name} stored validation");
            assert_eq!(
                stored["enforcement"], "best_effort",
                "{name} stored enforcement"
            );
            assert_eq!(stored["reason"], "host_unsupported", "{name} stored reason");

            let selected = mason_submission_report(&task);
            let (_, refusal) = mason_result_for_task(&task, &[]);
            match (name, ContractReply::from_report(Some(&report), mode)) {
                ("submit-passed.json" | "submit-skipped.json", ContractReply::Submitted(value)) => {
                    // The corrected value must win over the earlier schema-invalid submit.
                    let answer = if name == "submit-passed.json" {
                        "corrected"
                    } else {
                        "accepted"
                    };
                    assert_eq!(value, json!({"answer": answer}).to_string(), "{name} value");
                    assert!(report.errors.is_none(), "{name} errors");
                    assert_eq!(selected.as_ref(), Some(&report), "{name} selected report");
                    // Pi's sample schema asks for `answer`, not Mason's required `status`.
                    assert_eq!(refusal.as_deref(), Some("status is missing"), "{name}");
                }
                ("submit-failed.json", ContractReply::Invalid(invalid)) => {
                    assert_eq!(selected.as_ref(), Some(&report), "{name} selected report");
                    assert_eq!(report.value, Some(json!({"answer":42})), "{name} value");
                    assert_eq!(
                        report.errors.unwrap(),
                        [r#"#/answer: 42 is not of type "string""#],
                        "{name} errors"
                    );
                    assert_eq!(refusal.as_deref(), Some(invalid.detail.as_str()), "{name}");
                }
                ("submit-absent.json", ContractReply::Absent) => {
                    assert!(report.value.is_none(), "{name} value");
                    assert!(report.errors.is_none(), "{name} errors");
                    assert!(selected.is_none(), "{name} selected report");
                    assert!(refusal.is_none(), "{name} refusal");
                }
                _ => panic!("{name}: unexpected submit-tool reply"),
            }
        } else {
            let text = result.final_message.expect(name).text;
            match (name, ContractReply::from_report(Some(&report), mode)) {
                ("final-text-passed.json", ContractReply::Submitted(value)) => {
                    assert_eq!(value, r#"{"answer":"final"}"#, "{name} value");
                    assert_eq!(text, value, "{name} final text");
                    assert!(report.errors.is_none(), "{name} errors");
                }
                ("final-text-failed.json", ContractReply::Text) => {
                    assert_eq!(text, "ordinary reply", "{name} final text");
                    assert!(report.value.is_none(), "{name} value");
                    assert_eq!(report.errors.unwrap(), ["#: the final text is not a JSON value: expected value at line 1 column 1"], "{name} errors");
                }
                _ => panic!("{name}: unexpected final-text reply"),
            }
        }
    }
}

#[tokio::test]
async fn mason_restart_drains_autonomously_recover_terminal_report_with_creation_anchor() {
    for fresh_progress in [false, true] {
        let (_scratch, rt, fixture, calls, _, _) = restore_smoke_three();
        let id = fixture["task"]["background_task_id"].as_str().unwrap();
        let run = "run-sid-Example0000000000003e8";
        let task = rt.store.get_task(id).unwrap().unwrap();
        let state = parse_llm_runner_run_state(&task);
        assert_eq!(state.active_run_id, None);
        assert_eq!(state.control_terminal_run_id.as_deref(), Some(run));
        assert_eq!(state.mason_run_anchors[run], 1700000000000);
        assert_eq!(task.started_at, Some(1700000002942));
        assert!(state.mason_submissions.is_empty());
        assert!(rt.work.candidacy.lock().unwrap().is_empty());
        if fresh_progress {
            rt.store
                .set_task_substrate_run_json(id, task.substrate_run_json.as_deref(), now_ms())
                .unwrap();
        }
        // This is the production timer entry point, not a direct capture or gate call.
        rt.run_drains().await;
        let task = rt.store.get_task(id).unwrap().unwrap();
        assert_eq!(task.task_state.as_deref(), Some("completed"));
        let state = parse_llm_runner_run_state(&task);
        assert_eq!(state.mason_initial_started_at, Some(1700000002942));
        assert_eq!(state.mason_submissions[run].report["validation"], "passed");
        assert!(state.mason_submissions[run].snapshotted_at >= 1700000002942);
        let results = rt.store.list_task_result_declarations(id).unwrap();
        assert_eq!(results.len(), 1);
        let header =
            crate::delivery::work_surface_delivery_header(results[0].result_text.as_deref());
        assert_eq!(header["declarationSource"], "submit_tool");
        assert_eq!(
            header["sha"],
            fixture["run_status"]["structured_output"]["value"]["commit_sha"]
        );
        assert!(calls
            .lock()
            .unwrap()
            .iter()
            .any(|call| call["method"] == "run.status" && call["params"]["run_id"] == run));
        assert!(!calls
            .lock()
            .unwrap()
            .iter()
            .any(|call| call["method"] == "session.send"));
    }
}

#[tokio::test]
async fn mason_prepare_report_records_only_initial_start_proof_when_already_anchored() {
    use prefrontal_core_store::task_run_heartbeat::run_write_parses_on_this_thread;

    let (_scratch, rt, fixture, _, _, _) = restore_smoke_three();
    let id = fixture["task"]["background_task_id"].as_str().unwrap();
    let task = rt.store.get_task(id).unwrap().unwrap();
    let mut state = parse_llm_runner_run_state(&task);
    let run = "run-sid-Example0000000000003e8";
    assert!(state.mason_initial_started_at.is_none());
    assert!(state.mason_run_anchors.contains_key(run));
    state.mason_initial_send_id = Some(format!("initial-prompt-{id}"));
    state.mason_initial_run_id = Some(run.into());
    rt.store
        .set_task_substrate_run_json(id, Some(&serde_json::to_string(&state).unwrap()), now_ms())
        .unwrap();
    let task = rt.store.get_task(id).unwrap().unwrap();
    let writes = run_write_parses_on_this_thread();
    let prepared = rt.work.prepare_mason_report_state(&task).await.unwrap();
    assert_eq!(
        parse_llm_runner_run_state(&prepared).mason_initial_started_at,
        task.started_at
    );
    assert_eq!(run_write_parses_on_this_thread(), writes);
}

#[tokio::test]
async fn mason_initial_receipt_cannot_reanchor_a_revived_window() {
    let (_scratch, rt, fixture, calls, _, _) = restore_smoke_three();
    let id = fixture["task"]["background_task_id"].as_str().unwrap();
    let task = rt.store.get_task(id).unwrap().unwrap();
    let newer = fixture["initial_effect_tombstone"]["settled_at"]
        .as_i64()
        .unwrap()
        + 60_000;
    rt.store
        .update_task_state(
            id,
            &TaskStateUpdate {
                started_at: Some(newer),
                ..Default::default()
            },
            task.row_version,
            newer,
        )
        .unwrap();
    rt.run_drains().await;
    let task = rt.store.get_task(id).unwrap().unwrap();
    assert_eq!(task.task_state.as_deref(), Some("running"));
    assert!(parse_llm_runner_run_state(&task)
        .mason_submissions
        .is_empty());
    assert!(rt
        .store
        .list_task_result_declarations(id)
        .unwrap()
        .is_empty());
    assert!(!calls
        .lock()
        .unwrap()
        .iter()
        .any(|call| call["method"] == "session.send"));
}

#[tokio::test]
async fn mason_report_recovery_pass_has_payload_independent_wal_bytes() {
    let (_scratch, rt, fixture, calls, unavailable, _) = restore_smoke_three();
    let id = fixture["task"]["background_task_id"].as_str().unwrap();
    let run = "run-sid-Example0000000000003e8";
    unavailable.store(true, std::sync::atomic::Ordering::SeqCst);
    let task = rt.store.get_task(id).unwrap().unwrap();
    let mut state = parse_llm_runner_run_state(&task);
    Arc::make_mut(&mut state.run_sends.get_mut(run).unwrap().request)["prompt"] =
        json!("retained request".repeat(40_000));
    rt.store
        .set_task_substrate_run_json(id, Some(&serde_json::to_string(&state).unwrap()), now_ms())
        .unwrap();
    let task = rt.store.get_task(id).unwrap().unwrap();
    rt.work.repair_mason_inbox_run_anchors(&task).await;
    let task = rt.work.prepare_mason_report_state(&task).await.unwrap();

    let projection = rt.work.mason_report_recovery_tasks().await;
    assert_eq!(
        WorkService::mason_report_recovery_candidates(&projection).len(),
        1
    );
    assert!(projection[0].substrate_run_json.as_ref().unwrap().len() < 4_096);
    assert!(task.substrate_run_json.as_ref().unwrap().len() > 500_000);

    // Reproduce the old Attempt/Failure pair's two wide SQL replacements on
    // the same fixture. Count SQLite page credits, not elapsed time or file size.
    let conn = rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap();
    let page_size = conn
        .pragma_query_value(None, "page_size", |r| {
            Ok(u64::try_from(r.get::<_, i64>(0)?).unwrap())
        })
        .unwrap();
    let page_bytes = || {
        let (mut current, mut high) = (0, 0);
        assert_eq!(
            unsafe {
                rusqlite::ffi::sqlite3_db_status(
                    conn.handle(),
                    rusqlite::ffi::SQLITE_DBSTATUS_CACHE_WRITE,
                    &mut current,
                    &mut high,
                    0,
                )
            },
            rusqlite::ffi::SQLITE_OK
        );
        current as u64 * page_size
    };
    let before = page_bytes();
    let mut legacy: Value =
        serde_json::from_str(task.substrate_run_json.as_deref().unwrap()).unwrap();
    let now = now_ms();
    legacy["mason_report_retries"] = json!({(run): {"started_at": task.started_at.unwrap(), "last_attempt_at":now,"failures":0}});
    conn.execute(
        "UPDATE manager_task SET substrate_run_json=?2,time_updated=?3 WHERE background_task_id=?1",
        rusqlite::params![id, legacy.to_string(), now],
    )
    .unwrap();
    legacy["mason_report_retries"][run]["failures"] = json!(1);
    conn.execute(
        "UPDATE manager_task SET substrate_run_json=?2,time_updated=?3 WHERE background_task_id=?1",
        rusqlite::params![id, legacy.to_string(), now],
    )
    .unwrap();
    let old_bytes = page_bytes() - before;

    let before = rt.store.writer_page_bytes_for_test();
    prefrontal_core::write_ledger::store_labelled(
        "drains:mason_report_recovery",
        rt.work
            .worker_liveness_recover_mason_reports(rt.work_context().ports, now),
    )
    .await;
    let new_bytes = rt.store.writer_page_bytes_for_test() - before;
    eprintln!("store:drains:mason_report_recovery WAL-page bytes/pass: before={old_bytes} after={new_bytes} page_size={page_size}");
    assert!(
        old_bytes > 500_000,
        "the control must actually rewrite retained payload pages"
    );
    assert!(
        new_bytes > 0 && new_bytes <= 8 * page_size,
        "retry-only recovery rewrote wide task pages: {new_bytes}"
    );
    let (_, retry) = rt.store.mason_report_retry(id, run).unwrap().unwrap();
    assert_eq!(retry.failures, 1);
    assert!(retry.failure_reason.is_some());
    let polls = calls
        .lock()
        .unwrap()
        .iter()
        .filter(|call| call["method"] == "run.status")
        .count();
    rt.work
        .worker_liveness_recover_mason_reports(rt.work_context().ports, now + 1)
        .await;
    assert_eq!(
        calls
            .lock()
            .unwrap()
            .iter()
            .filter(|call| call["method"] == "run.status")
            .count(),
        polls,
        "the durable deadline must suppress a second report read"
    );
}

#[tokio::test]
async fn mason_report_active_observation_resets_only_its_run_failure_state() {
    let (_scratch, rt, fixture, _, _, _) = restore_smoke_three();
    let id = fixture["task"]["background_task_id"].as_str().unwrap();
    let task = rt.store.get_task(id).unwrap().unwrap();
    let now = now_ms();
    for run in ["run-a", "run-b"] {
        for offset in 0..5 {
            assert!(
                rt.work
                    .update_mason_report_retry(
                        &task,
                        run,
                        now + offset,
                        MasonReportRetryEvent::Failure("run_status_unreadable")
                    )
                    .await
            );
        }
    }
    assert!(
        rt.work
            .update_mason_report_retry(&task, "run-a", now + 6, MasonReportRetryEvent::Active)
            .await
    );
    let (_, active) = rt.store.mason_report_retry(id, "run-a").unwrap().unwrap();
    assert_eq!(active.failures, 0);
    assert_eq!(active.last_attempt_at, now + 6);
    assert!(
        active.first_failure_at.is_none()
            && active.fallback_at.is_none()
            && active.failure_reason.is_none()
    );
    let (_, failed) = rt.store.mason_report_retry(id, "run-b").unwrap().unwrap();
    assert_eq!(failed.failures, 5);
    assert!(failed.fallback_at.is_some());
    let task = rt.store.get_task(id).unwrap().unwrap();
    assert!(crate::finalization_contract::mason_report_fallback(&task));
}

#[test]
fn mason_report_recovery_candidates_decode_once_per_task() {
    let decodes = prefrontal_base::work_run_state::WORK_RUN_STATE_PARSES.with(std::cell::Cell::get);
    let tasks: Vec<_> = (0..14).rev().map(|i| ManagerTaskRecord {
            background_task_id: format!("bg_candidate_{i}"),
            agent: Some("mason".into()), substrate: Some("broca".into()),
            task_state: Some("running".into()),
            substrate_run_json: Some(json!({
                "latest_run_id": "run", "active_run_id": "run", "mason_submit_tool": true,
                "mason_run_anchors": {"run": 100},
                "mason_report_retries": {"run": {
                    "started_at": 100, "last_attempt_at": 1000 + i / 2, "failures": 0,
                }},
                "send_requests": {"send": {"send_id": "send", "request": {"prompt": "x".repeat(215_000)}}},
            }).to_string()),
            started_at: Some(100), time_created: 100,
            ..Default::default()
        }).collect();
    let selected = WorkService::mason_report_recovery_candidates(&tasks);
    assert_eq!(
        prefrontal_base::work_run_state::WORK_RUN_STATE_PARSES.with(std::cell::Cell::get) - decodes,
        14
    );
    let expected: Vec<_> = (0..7)
        .flat_map(|i| [2 * i + 1, 2 * i])
        .map(|i| format!("bg_candidate_{i}"))
        .collect();
    assert_eq!(
        selected
            .into_iter()
            .map(|t| t.background_task_id)
            .collect::<Vec<_>>(),
        expected
    );
}

#[test]
fn mason_report_recovery_due_gate_preserves_repairs_and_retry_boundary() {
    let mut task = ManagerTaskRecord {
        agent: Some("mason".into()),
        substrate: Some("broca".into()),
        task_state: Some("running".into()),
        started_at: Some(100),
        time_created: 100,
        ..Default::default()
    };
    let mut raw = json!({"_mason_anchor_repair_pending":false,"latest_run_id":"run", "mason_submit_tool":true,
            "mason_run_anchors":{"run":100},"mason_report_retries":{"run":{"started_at":100,"last_attempt_at":1_000,
            "first_failure_at":null,"failures":0,"fallback_at":null,"nudged_at":null}}});
    task.substrate_run_json = Some(raw.to_string());
    assert!(!WorkService::mason_report_recovery_action_due(
        &task, 10_999
    ));
    assert!(WorkService::mason_report_recovery_action_due(&task, 11_000));
    for repair in ["inbox", "queued", "legacy"] {
        let mut pending = raw.clone();
        match repair {
            "inbox" => pending["_mason_anchor_repair_pending"] = json!(true),
            "queued" => pending["queued_send_ids"] = json!(["unresolved-send"]),
            _ => {
                pending
                    .as_object_mut()
                    .unwrap()
                    .remove("_mason_anchor_repair_pending");
            }
        }
        task.substrate_run_json = Some(pending.to_string());
        assert!(
            WorkService::mason_report_recovery_action_due(&task, 1_001),
            "{repair}"
        );
    }
    raw["mason_run_anchors"]["unretried"] = json!(100);
    task.substrate_run_json = Some(raw.to_string());
    assert!(WorkService::mason_report_recovery_action_due(&task, 1_001));
}

#[tokio::test]
async fn mason_report_decision_rows_preserve_captured_verdicts_without_report_values() {
    let rt = runtime();
    let (task_id, session) = ("bg_recovery_report_facts", "broca:report-facts");
    seed_unconditional_completion_sweep_task_created_at(
        &rt, task_id, session, "running", 100, None, None, 100,
    );
    let task = rt.store.get_task(task_id).unwrap().unwrap();
    let reports = [
        json!({"enforcement":"enforced","validation":"passed","value":{"large":"x".repeat(600_000)}}),
        json!({"enforcement":"enforced","validation":"passed","value":null}),
        json!({"enforcement":"enforced","validation":"failed","value":{"large":"x".repeat(600_000)}}),
        json!({"enforcement":"enforced","validation":"absent"}),
        json!({"enforcement":42,"validation":"passed","value":{"large":"x".repeat(600_000)}}),
    ];
    for report in reports {
        let mut state = parse_llm_runner_run_state(&task);
        state.latest_run_id = Some("new".into());
        state.mason_run_anchors.insert("old".into(), 100);
        state.mason_submissions.insert(
            "old".into(),
            crate::finalization_contract::MasonSubmission {
                run_id: "old".into(),
                started_at: 100,
                snapshotted_at: 100,
                report,
            },
        );
        rt.store
            .set_task_substrate_run_json(
                task_id,
                Some(&serde_json::to_string(&state).unwrap()),
                101,
            )
            .unwrap();
        let full = rt.store.get_task(task_id).unwrap().unwrap();
        let projected = rt
            .store
            .list_mason_report_recovery_tasks()
            .unwrap()
            .into_iter()
            .find(|t| t.background_task_id == task_id)
            .unwrap();
        let full_state = parse_llm_runner_run_state(&full);
        let projected_state = parse_llm_runner_run_state(&projected);
        assert_eq!(
            crate::finalization_contract::mason_report_captured(&full, &full_state, "old"),
            crate::finalization_contract::mason_report_captured(
                &projected,
                &projected_state,
                "old"
            )
        );
        assert!(projected.substrate_run_json.as_deref().unwrap().len() < 4_096);
    }
}

#[tokio::test]
async fn mason_report_progress_projection_preserves_retry_decode_failures() {
    let rt = runtime();
    let (id, session) = ("bg_recovery_progress", "broca:recovery-progress");
    seed_unconditional_completion_sweep_task_created_at(
        &rt, id, session, "running", 100, None, None, 100,
    );
    rt.store
        .set_task_substrate_run_json(id, Some(r#"{"latest_run_id":"run"}"#), 100)
        .unwrap();
    let pending = json!({"run_id":"run","error":{},"retry_at":200,"routing_deadline":300,"replay_turn":false,"effect_id":"effect"});
    for (progress, expected) in [
        (
            json!({"brocaProviderRetry":{"attempts":1,"pending":pending.clone()}}),
            true,
        ),
        (
            json!({"brocaProviderRetry":{"attempts":"invalid","pending":pending}}),
            false,
        ),
        (
            json!({"brocaInterruptResume":{"admissionRetry":{"runId":"run","retryAt":200}}}),
            true,
        ),
        (
            json!({"brocaInterruptResume":{"resumedRunIds":42,"admissionRetry":{"runId":"run","retryAt":200}}}),
            false,
        ),
    ] {
        let mut full_progress = progress;
        full_progress["unrelated"] = json!("x".repeat(600_000));
        let conn = rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap();
        conn.execute(
            "UPDATE manager_task SET progress_json=?1 WHERE background_task_id=?2",
            rusqlite::params![full_progress.to_string(), id],
        )
        .unwrap();
        let full = rt.store.get_task(id).unwrap().unwrap();
        let projected = rt
            .store
            .list_mason_report_recovery_tasks()
            .unwrap()
            .into_iter()
            .find(|t| t.background_task_id == id)
            .unwrap();
        assert_eq!(broca_retry_pending(&full), expected);
        assert_eq!(broca_retry_pending(&projected), expected);
        assert!(projected.progress_json.as_deref().unwrap().len() < 1_000);
    }
}

#[tokio::test]
async fn mason_report_recovery_preserves_archived_selection_and_retry_rows() {
    let (_scratch, rt, fixture, calls, unavailable, _) = restore_smoke_three();
    let id = fixture["task"]["background_task_id"].as_str().unwrap();
    let run = "run-sid-Example0000000000003e8";
    unavailable.store(true, std::sync::atomic::Ordering::SeqCst);
    let task = rt.store.get_task(id).unwrap().unwrap();
    let mut state = parse_llm_runner_run_state(&task);
    Arc::make_mut(&mut state.run_sends.get_mut(run).unwrap().request)["prompt"] =
        json!("retained request".repeat(40_000));
    rt.store
        .set_task_substrate_run_json(id, Some(&serde_json::to_string(&state).unwrap()), now_ms())
        .unwrap();
    let task = rt.store.get_task(id).unwrap().unwrap();
    rt.work.repair_mason_inbox_run_anchors(&task).await;
    let task = rt.work.prepare_mason_report_state(&task).await.unwrap();
    let now = now_ms();
    let retry = prefrontal_core_store::mason_report_retry::MasonReportRetry {
        started_at: task.started_at.unwrap(),
        last_attempt_at: now - 30_000,
        first_failure_at: Some(now - 30_000),
        failures: 1,
        failure_reason: Some("run_status_unreadable".into()),
        ..Default::default()
    };
    assert!(rt
        .store
        .set_mason_report_retry(id, run, retry.started_at, &retry, now - 30_000)
        .unwrap());
    let other = prefrontal_core_store::mason_report_retry::MasonReportRetry {
        failures: 3,
        ..retry.clone()
    };
    assert!(rt
        .store
        .set_mason_report_retry(id, "older-run", other.started_at, &other, now - 30_000)
        .unwrap());
    let selection = |tasks: Vec<ManagerTaskRecord>| {
        let selected = tasks
            .into_iter()
            .find(|task| task.background_task_id == id)
            .unwrap();
        let mut value: Value =
            serde_json::from_str(selected.substrate_run_json.as_deref().unwrap()).unwrap();
        value
            .as_object_mut()
            .unwrap()
            .remove("mason_report_retries");
        value
    };
    let before = selection(rt.work.mason_report_recovery_tasks().await);
    let conn = rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap();
    // Make the fixture finalized and quiet for the archive move, then
    // reactivate it so recovery must read its archived state.
    conn.execute(
        "UPDATE manager_task SET finalized_at=?2, time_updated=?2 WHERE background_task_id=?1",
        rusqlite::params![id, now - 60 * 60_000],
    )
    .unwrap();
    let moved =
        prefrontal_core_store::payload_archive::move_batch(&conn, 16, 16 * 1024 * 1024).unwrap();
    assert_eq!(moved.moved, 1);
    conn.execute(
        "UPDATE manager_task SET finalized_at=NULL WHERE background_task_id=?1",
        [id],
    )
    .unwrap();
    let reference: String = conn
        .query_row(
            "SELECT substrate_run_archive_sha256 FROM manager_task WHERE background_task_id=?1",
            [id],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(
        selection(rt.work.mason_report_recovery_tasks().await),
        before
    );
    let projected = rt.work.mason_report_recovery_tasks().await.remove(0);
    assert!(rt
        .store
        .set_task_substrate_run_json(id, projected.substrate_run_json.as_deref(), now)
        .is_err());
    let polls = calls
        .lock()
        .unwrap()
        .iter()
        .filter(|call| call["method"] == "run.status")
        .count();
    rt.work
        .worker_liveness_recover_mason_reports(rt.work_context().ports, now)
        .await;
    assert!(
        calls
            .lock()
            .unwrap()
            .iter()
            .filter(|call| call["method"] == "run.status")
            .count()
            > polls
    );
    let (_, after) = rt.store.mason_report_retry(id, run).unwrap().unwrap();
    assert_eq!(after.failures, 2);
    assert!(after.failure_reason.is_some());
    assert_eq!(
        rt.store
            .mason_report_retry(id, "older-run")
            .unwrap()
            .unwrap()
            .1,
        other
    );
    assert_eq!(
        conn.query_row(
            "SELECT count(*) FROM manager_task_mason_report_retry WHERE background_task_id=?1",
            [id],
            |r| r.get::<_, i64>(0)
        )
        .unwrap(),
        2
    );
    assert_eq!(
        conn.query_row(
            "SELECT substrate_run_archive_sha256 FROM manager_task WHERE background_task_id=?1",
            [id],
            |r| r.get::<_, String>(0)
        )
        .unwrap(),
        reference
    );
    assert_eq!(
        selection(rt.work.mason_report_recovery_tasks().await),
        before
    );
}

fn make_mason_retry_due(rt: &ManagerRuntime, id: &str) {
    let task = rt.store.get_task(id).unwrap().unwrap();
    let mut state = parse_llm_runner_run_state(&task);
    for retry in state.mason_report_retries.values_mut() {
        retry.last_attempt_at = now_ms() - 30_000;
    }
    rt.store
        .set_task_substrate_run_json(id, Some(&serde_json::to_string(&state).unwrap()), now_ms())
        .unwrap();
}

#[tokio::test]
async fn mason_report_failure_budget_survives_restart_and_uses_legacy_text() {
    let (scratch, mut rt, fixture, calls, unavailable, read) = restore_smoke_three();
    let id = fixture["task"]["background_task_id"].as_str().unwrap();
    let run = "run-sid-Example0000000000003e8";
    unavailable.store(true, std::sync::atomic::Ordering::SeqCst);
    for attempt in 1..=5 {
        if attempt == 3 {
            rt.core_ctx
                .subscription_hub
                .stop_subscription_and_wait(id)
                .await;
            drop(rt);
            rt = cold_mason_runtime(scratch.path());
            rt.work.set_llm_runner_consumer_for_test(Arc::new(
                crate::runtime_tests::runner::llm_runner_consumer::mason_restart_consumer_for_test(
                    calls.clone(),
                    unavailable.clone(),
                    read.clone(),
                ),
            ));
        }
        // Advance only the persisted retry deadline, not the failure count or outcome.
        make_mason_retry_due(&rt, id);
        rt.run_unconditional_completion_sweep(now_ms()).await;
        let task = rt.store.get_task(id).unwrap().unwrap();
        let state = parse_llm_runner_run_state(&task);
        assert_eq!(state.mason_report_retries[run].failures, attempt);
        let sends = calls
            .lock()
            .unwrap()
            .iter()
            .filter(|call| call["method"] == "session.send")
            .cloned()
            .collect::<Vec<_>>();
        if attempt < 5 {
            assert!(state.mason_report_retries[run].fallback_at.is_none());
            assert!(sends.is_empty());
        } else {
            assert!(state.mason_report_retries[run].fallback_at.is_some());
            assert!(state.mason_report_retries[run].nudged_at.is_some());
            assert_eq!(sends.len(), 1);
            assert!(sends[0]["params"].get("structured_output").is_none());
            assert!(sends[0]["params"].get("core_legacy_mason_result").is_none());
            assert!(sends[0]["params"]["prompt"].as_str().unwrap().contains("core could not read back the declaration you submitted, and submit_result is no longer offered in this session"));
            assert!(sends[0]["params"]["prompt"]
                .as_str()
                .unwrap()
                .contains("<alfonso_background_result>"));
        }
    }
    let task = rt.store.get_task(id).unwrap().unwrap();
    let fallback_run = parse_llm_runner_run_state(&task).latest_run_id.unwrap();
    let value = fixture["run_status"]["structured_output"]["value"].clone();
    *read.lock().unwrap() = json!({"history_version":1,"incarnation":"worker-record","messages":[{"ordinal":10,"mid":"m10","created_at_ms":now_ms(),"message":{"role":"assistant","content":[
            {"type":"text","text":format!("<alfonso_background_result>{value}</alfonso_background_result>")},
            {"type":"turn_end","stop_reason":"stop"}
        ]}}],"lineage_state":{"state":"completed","last_run_id":fallback_run}});
    let event = crate::llm_runner_consumer::LlmRunnerSubscriptionEvent {
        run_start: false,
        tool_result_id: None,
        session_refresh_failed: None,
        tool_changed: None,
        run_started: None,
        cursor: None,
        events: vec![],
        run_observation: Some(prefrontal_core::harness::HarnessRunObservation::Completed),
        run_outcome: None,
        run_usage: None,
        run_id: Some(fallback_run),
        display: None,
        display_flush: false,
        status_changed: false,
        step_started: false,
    };
    rt.work
        .task_lifecycle_reconcile_broca_run(rt.work_context().ports, id, &event)
        .await;
    make_mason_retry_due(&rt, id);
    rt.run_drains().await;
    assert_eq!(
        rt.store
            .get_task(id)
            .unwrap()
            .unwrap()
            .task_state
            .as_deref(),
        Some("completed")
    );
    let results = rt.store.list_task_result_declarations(id).unwrap();
    assert_eq!(
        crate::delivery::work_surface_delivery_header(results[0].result_text.as_deref())
            ["declarationSource"],
        "text"
    );
}

#[tokio::test]
async fn mason_report_recovery_deadline_falls_back_before_attempt_limit() {
    let (_scratch, rt, fixture, calls, unavailable, _) = restore_smoke_three();
    let id = fixture["task"]["background_task_id"].as_str().unwrap();
    let run = "run-sid-Example0000000000003e8";
    unavailable.store(true, std::sync::atomic::Ordering::SeqCst);
    let task = rt.store.get_task(id).unwrap().unwrap();
    let mut state = parse_llm_runner_run_state(&task);
    state.mason_report_retries.insert(
        run.into(),
        crate::finalization_contract::MasonReportRetry {
            started_at: task.started_at.unwrap(),
            last_attempt_at: now_ms() - 30_000,
            first_failure_at: Some(now_ms() - 120_001),
            failures: 1,
            ..Default::default()
        },
    );
    rt.store
        .set_task_substrate_run_json(id, Some(&serde_json::to_string(&state).unwrap()), now_ms())
        .unwrap();
    rt.run_drains().await;
    let state = parse_llm_runner_run_state(&rt.store.get_task(id).unwrap().unwrap());
    assert_eq!(state.mason_report_retries[run].failures, 2);
    assert!(state.mason_report_retries[run].fallback_at.is_some());
    assert!(calls.lock().unwrap().iter().any(|call| call["method"] == "session.send" && call["params"]["prompt"].as_str().unwrap_or_default().contains("core could not read back the declaration you submitted, and submit_result is no longer offered in this session")));
}

fn seed_unpolled_mason_nudge() -> (
    Arc<ManagerRuntime>,
    ManagerTaskRecord,
    Arc<std::sync::Mutex<Vec<Value>>>,
) {
    let rt = runtime();
    let fixture: Value = serde_json::from_str(include_str!(
        "../../../../test-vectors/broca-mason-submission-smoke-v1/sequence.json"
    ))
    .unwrap();
    let run = fixture["runs"][0]["run_id"].as_str().unwrap();
    let anchor = fixture["started_at"].as_i64().unwrap();
    let provider = prefrontal_core::manager::substrate::BROCA_SUBSTRATE_OWNER;
    let task_id = "bg_unpolled_mason_nudge";
    let model = json!({"providerID":"openai", "modelID":"gpt-6-luna", "variant":"xhigh"});
    let task = rt
        .store
        .record_task(
            &RecordTaskInput {
                background_task_id: task_id.into(),
                agent: Some("mason".into()),
                substrate: Some("broca".into()),
                parent_session_id: Some("ses_unpolled_mason_parent".into()),
                owner_provider_id: Some(provider.into()),
                parent_directory: Some(rt.core_ctx.project_root.to_string_lossy().into_owned()),
                task_state: Some("running".into()),
                status_snapshot: "running".into(),
                model_json: Some(model.to_string()),
                ..Default::default()
            },
            anchor,
        )
        .unwrap();
    rt.store
        .set_task_session(task_id, task_id, task.row_version, anchor)
        .unwrap();
    let request = json!({"model":model, "work_class":"mason", "structured_output":crate::finalization_contract::MASON_RESULT_CONTRACT.send_member()});
    let send = json!({"send_id":fixture["runs"][0]["send_id"], "request":request});
    let state = json!({
        "latest_run_id":run, "mason_run_anchors":{(run):anchor}, "mason_send_anchors":{(run):anchor},
        "last_send":send, "run_sends":{(run):send},
        "session_send_frame":{"repeated":{"model":model,"work_class":"mason","stop_when":[{"type":"loop_finished"}]}},
        "plan":{"identity":fixture["initial_plan"]["identity"],"composition_digest":fixture["initial_plan"]["composition_digest"],
            "send_id":fixture["runs"][0]["send_id"],"baseline":fixture["baseline"]}
    });
    rt.store
        .set_task_substrate_run_json(task_id, Some(&state.to_string()), anchor)
        .unwrap();
    let calls = Arc::new(std::sync::Mutex::new(Vec::new()));
    let read = json!({"history_version":1,"incarnation":"worker-record","messages":[{"ordinal":1,"mid":"m1","created_at_ms":anchor+5000,"message":{"role":"assistant","content":[
            {"type":"text","text":"already submitted"},{"type":"turn_end","stop_reason":"stop"}
        ]}}],"lineage_state":{"state":"completed","last_run_id":run}});
    rt.work.set_llm_runner_consumer_for_test(Arc::new(
        crate::runtime_tests::runner::llm_runner_consumer::mason_smoke_consumer_for_test(
            calls.clone(),
            Some(read),
        ),
    ));
    let mut candidate = SessionCandidacy::new(anchor, provider.into(), None);
    candidate.last_status = CanonicalStatus::Idle;
    candidate.soft_gate_since = Some(anchor);
    candidate.soft_gate_reason = Some("contract:missing_contract".into());
    candidate.contract_nudge_text = Some("no <alfonso_background_result> block was found".into());
    candidate.contract_refusal = Some("missing declaration".into());
    rt.work
        .insert_candidacy(rt.work_context().ports, task_id.into(), candidate);
    let task = rt.store.get_task(task_id).unwrap().unwrap();
    assert!(parse_llm_runner_run_state(&task)
        .mason_submissions
        .is_empty());
    (rt, task, calls)
}

async fn mason_after_inbox_parent_answer(
    submitted: bool,
    finished_receipt: bool,
) -> (Arc<ManagerRuntime>, String, String) {
    mason_after_inbox_wake(submitted, finished_receipt, None, false).await
}

async fn mason_after_inbox_wake(
    submitted: bool,
    finished_receipt: bool,
    family: Option<&str>,
    event_before_receipt: bool,
) -> (Arc<ManagerRuntime>, String, String) {
    let (rt, task, _) = seed_unpolled_mason_nudge();
    let id = task.background_task_id.clone();
    let session = task.session_id.clone().unwrap();
    let start = task.time_created;
    rt.store
        .update_task_state(
            &id,
            &TaskStateUpdate {
                started_at: Some(start),
                ..Default::default()
            },
            task.row_version,
            now_ms(),
        )
        .unwrap();
    let old_run = parse_llm_runner_run_state(&task).latest_run_id.unwrap();
    let calls = Arc::new(std::sync::Mutex::new(Vec::new()));
    let captured = calls.clone();
    let runtime = Arc::downgrade(&rt);
    let event_session = session.clone();
    let fixture: Value = serde_json::from_str(include_str!(
        "../../../../test-vectors/broca-mason-submission-smoke-v1/sequence.json"
    ))
    .unwrap();
    let mut report = fixture["runs"][0]["status"].clone();
    report["run_id"] = json!("run-parent-answer");
    if !submitted {
        report["structured_output"] =
            json!({"mode":"submit_tool", "enforcement":"enforced", "validation":"absent"});
    }
    let broca =
        crate::runtime_tests::runner::llm_runner_consumer_ephemeral_route::ScriptedBroca::new(
            Arc::new(move |_, request| {
                let report = report.clone();
                let old_run = old_run.clone();
                let runtime = runtime.clone();
                let event_session = event_session.clone();
                captured.lock().unwrap().push(request.clone());
                Box::pin(async move {
                    if event_before_receipt && request["method"] == "session.send" {
                        let rt = runtime.upgrade().unwrap();
                        let event = crate::llm_runner_consumer::LlmRunnerSubscriptionEvent {
                        run_start: false,
                        tool_result_id: None,
                        session_refresh_failed: None,
            tool_changed: None,
                        cursor: None, events: vec![], run_started: Some(serde_json::from_value(json!({
                            "run_id":"run-parent-answer", "send_id":request["params"]["send_id"], "sender":prefrontal_core::MODULE_ID
                        })).unwrap()),
                        run_observation: Some(prefrontal_core::harness::HarnessRunObservation::Active),
                        run_outcome: None, run_usage: None, run_id: Some("run-parent-answer".into()), display: None, display_flush: false, status_changed: false, step_started: false,
                    };
                        assert!(
                            rt.work
                                .task_lifecycle_reconcile_broca_run(
                                    rt.work_context().ports,
                                    &event_session,
                                    &event
                                )
                                .await
                        );
                    }
                    Ok(match request["method"].as_str().unwrap() {
                        "session.send" => {
                            let inbox_send = request["params"]["send_id"]
                                .as_str()
                                .unwrap()
                                .starts_with("inbox-send_");
                            assert_eq!(
                                request["params"]["delivery"],
                                if inbox_send {
                                    json!(["steer", "idle_start"])
                                } else {
                                    json!(["idle_start"])
                                }
                            );
                            assert_eq!(
                                request["params"]["structured_output"]["mode"],
                                "submit_tool"
                            );
                            if finished_receipt {
                                json!({"state":"finished", "run_id":old_run, "reason":"completed", "delivered":{"as":"turn","ref":"run-parent-answer"}})
                            } else {
                                json!({"state":"active", "run_id":"run-parent-answer", "delivered":{"as":"turn"}})
                            }
                        }
                        "session.send_status" => {
                            json!({"state":"finished", "run_id":"run-parent-answer", "reason":"completed", "delivered":{"as":"turn"}})
                        }
                        "run.status"
                            if request["params"]["run_id"] == old_run
                                || request["params"]["run_id"] == "run-later-nudge" =>
                        {
                            json!({"state":"completed", "run_id":request["params"]["run_id"], "structured_output":{"mode":"submit_tool", "enforcement":"enforced", "validation":"absent"}})
                        }
                        "run.status" => report,
                        "session.read" => {
                            json!({"history_version":1,"incarnation":"worker-record","messages":[{"ordinal":1,"mid":"m1","created_at_ms":now_ms(),"message":{"role":"assistant","content":[
                        {"type":"text","text":"Finished the work."}, {"type":"turn_end","stop_reason":"stop"}
                    ]}}],"lineage_state":{"state":"completed","last_run_id":"run-parent-answer"}})
                        }
                        method => panic!("unexpected Broca call {method}"),
                    })
                })
            }),
        );
    *broca.description.lock().unwrap() = serde_json::from_slice::<Value>(include_bytes!(
        "../../../../test-vectors/broca-role-describe-v1/role_describe.json"
    ))
    .unwrap();
    broca.description.lock().unwrap()["capabilities"]
        .as_array_mut()
        .unwrap()
        .push(json!("delivery_order"));
    broca.description.lock().unwrap()["capabilities"]
        .as_array_mut()
        .unwrap()
        .push(json!("send_status"));
    rt.work
        .set_llm_runner_consumer_for_test(broca.consumer_with_store(rt.store.clone()));
    rt.store
        .register_inbox_test_worker_scope(&id, "42424242424242424242424242424242", "broca", 1)
        .unwrap();
    rt.observe_inbox_activity_for_tests(&session, false);
    use prefrontal_core_store::awaited_work::{
        delivery::AWAITED_WORK_RESULT,
        sidekick::{FinishParams, Outcome},
    };
    const AWAITED_KEY: &str = "sk_wake_regression";
    let item_id = match family {
        Some(AWAITED_WORK_RESULT) => {
            // The scheduler must admit the result and link it to the durable work.
            let now = now_ms();
            rt.store
                .open_sidekick_item(AWAITED_KEY, &session, None, now)
                .unwrap()
                .unwrap();
            assert!(rt
                .store
                .finish_sidekick_item(
                    &FinishParams::new("prefrontal", AWAITED_KEY, Outcome::Done, "continue"),
                    false,
                    false,
                    now,
                )
                .unwrap()
                .unwrap());
            None
        }
        Some(family) => Some(
            rt.store
                .inbox_insert(
                    &prefrontal_core_store::inbox::InboxContext::core(
                        family,
                        cortexkit_role_agent_inbox::post::Attention::Wake,
                    ),
                    &prefrontal_core_store::inbox::InboxTarget::Worker(id.clone()),
                    &cortexkit_role_agent_inbox::post::Notice::new(
                        "wake-regression",
                        cortexkit_role_agent_inbox::post::Content::text("continue"),
                        cortexkit_role_agent_inbox::post::Attention::Wake,
                    ),
                    &[],
                    now_ms(),
                )
                .unwrap()
                .unwrap()
                .item_id
                .unwrap(),
        ),
        None => {
            record_worker_parent_wait_ask(&rt, &id, &session, "ask_inbox_completion", now_ms());
            assert!(rt.work.is_task_awaiting_parent(&session));
            AskStore::persist_answer(
                rt.store.as_ref(),
                "ask_inbox_completion",
                "yes, deliver",
                now_ms(),
            )
            .unwrap();
            rt.work
                .deliver_answered_llm_runner_parent_asks(&rt.work_context(), now_ms())
                .await;
            Some(
                rt.store
                    .inbox_core_item_by_source(
                        "parent_answer_to_worker",
                        "key",
                        "ask_inbox_completion",
                    )
                    .unwrap()
                    .unwrap()
                    .item_id,
            )
        }
    };
    rt.recover_inbox_on_boot();
    rt.run_inbox_scheduler_pass().await;
    let item_id = item_id.unwrap_or_else(|| {
        rt.store
            .inbox_core_item_by_source(AWAITED_WORK_RESULT, "work_key", AWAITED_KEY)
            .unwrap()
            .expect("the scheduler admitted the awaited-work result")
            .item_id
    });
    let answer = rt.store.inbox_get(&item_id).unwrap().unwrap();
    assert_eq!(
        answer.state,
        cortexkit_role_agent_inbox::read::ItemState::Landed,
        "{family:?}"
    );
    let fresh = rt.store.get_task(&id).unwrap().unwrap();
    assert_eq!(
        fresh.started_at,
        Some(start),
        "an inbox answer is not a task revival"
    );
    let state = parse_llm_runner_run_state(&fresh);
    assert_eq!(state.latest_run_id.as_deref(), Some("run-parent-answer"));
    assert!(
        state.queued_send_ids.is_empty() && state.pending_steers.is_empty(),
        "inbox still owns receipt reconciliation"
    );
    assert_eq!(
        calls
            .lock()
            .unwrap()
            .iter()
            .filter(|call| call["method"] == "session.send")
            .count(),
        1
    );
    (rt, id, session)
}

#[derive(Clone, Copy)]
enum LateResultFollowup {
    Revise,
    Empty,
    Refused,
}

fn late_result_history(
    facts: bool,
    carried: bool,
    run: &str,
    at: i64,
    notice_order: u64,
    notice_run: &str,
    send_id: Option<String>,
    followup_at: Option<i64>,
) -> Value {
    let template = include_str!(
        "../../../../test-vectors/broca-plan-note-writer-1128/before/tool-call/session.read.json"
    );
    let mut response: Value = serde_json::from_str(template).unwrap();
    let body = &mut response["result"];
    let mut declaration = body["messages"][3].clone();
    declaration["ordinal"] = json!(3);
    declaration["written_at"] = json!(at + 10);
    declaration["run"]["run_id"] = json!(run);
    declaration["run"]["episode"] = json!(run);
    declaration["message"]["content"][0]["tool_name"] = json!("submit_result");
    let mut messages = vec![declaration];
    if let Some(send_id) = send_id {
        let sample = match (carried, facts) {
            (true, true) => include_str!(
                "../../../../test-vectors/broca-llm-runner-0811-v1/after/session.read.facts.json"
            ),
            (true, false) => include_str!(
                "../../../../test-vectors/broca-llm-runner-0811-v1/after/session.read.default.json"
            ),
            (false, true) => {
                include_str!("../../../../test-vectors/broca-notice-keep-1122/keep-read.json")
            }
            (false, false) => include_str!(
                "../../../../test-vectors/broca-notice-keep-1122/keep-default-read.json"
            ),
        };
        let captured: Value = serde_json::from_str(sample).unwrap();
        let mut notice = captured["result"]["messages"][if carried { 2 } else { 1 }].clone();
        if facts {
            if carried {
                notice["notices"][0]["send_id"] = json!(send_id);
            } else {
                notice["send_id"] = json!(send_id);
                notice["created_at"] = json!(at);
            }
        }
        notice["ordinal"] = json!(notice_order);
        notice["mid"] = json!("seen");
        notice["written_at"] = json!(if carried { at } else { at + 20 });
        notice["run"]["run_id"] = json!(notice_run);
        notice["run"]["episode"] = json!(notice_run);
        messages.push(notice);
    }
    if let Some(followup_at) = followup_at {
        let mut prompt = body["messages"][2].clone();
        prompt["ordinal"] = json!(5);
        prompt["written_at"] = json!(followup_at);
        prompt["run"]["run_id"] = json!("followup");
        prompt["run"]["episode"] = json!("followup");
        messages.push(prompt);
    }
    messages.sort_by_key(|m| m["ordinal"].as_u64());
    body["messages"] = json!(messages);
    body["lineage_state"]["last_run_id"] = json!(if followup_at.is_some() {
        "followup"
    } else {
        run
    });
    body.take()
}

fn install_late_receipt_runner(
    rt: &ManagerRuntime,
    task: &ManagerTaskRecord,
    sent: Arc<std::sync::Mutex<Option<String>>>,
    at: i64,
    notice_order: u64,
    same_run: bool,
    carried: bool,
    followup: Option<LateResultFollowup>,
    followups: Arc<std::sync::Mutex<Vec<i64>>>,
) {
    let run = parse_llm_runner_run_state(task).latest_run_id.unwrap();
    let fixture: Value = serde_json::from_str(include_str!(
        "../../../../test-vectors/broca-mason-submission-smoke-v1/sequence.json"
    ))
    .unwrap();
    let mut status = fixture["runs"][0]["status"].clone();
    status["run_id"] = json!(run);
    let broca =
        crate::runtime_tests::runner::llm_runner_consumer_ephemeral_route::ScriptedBroca::new(
            Arc::new(move |_, request| {
                let status = status.clone();
                let run = run.clone();
                let sent = sent.clone();
                let followups = followups.clone();
                Box::pin(async move {
                    Ok(match request["method"].as_str().unwrap() {
                        "session.send" => {
                            let key = request["params"]["send_id"].as_str().unwrap().to_owned();
                            if key.starts_with("inbox-send_") {
                                assert!(
                                    sent.lock().unwrap().replace(key).is_none(),
                                    "do not replay the result"
                                );
                                json!({"state":"finished", "run_id":run, "reason":"completed", "delivered":{"as":"step","ref":"seen"}})
                            } else {
                                assert!(key.starts_with("awaited-work-followup-"), "{key}");
                                assert_eq!(request["params"]["delivery"], json!(["idle_start"]));
                                followups.lock().unwrap().push(now_ms() + 1);
                                match followup.expect("no follow-up needed before submit") {
                                    LateResultFollowup::Refused => {
                                        json!({"state":"not_delivered", "reason":"session_not_found"})
                                    }
                                    _ => {
                                        json!({"state":"active", "run_id":"followup", "delivered":{"as":"turn","ref":"followup"}})
                                    }
                                }
                            }
                        }
                        "run.status" if request["params"]["run_id"] == "followup" => {
                            let mut status = status.clone();
                            status["run_id"] = json!("followup");
                            if matches!(followup, Some(LateResultFollowup::Revise)) {
                                status["structured_output"]["value"]["notes"] =
                                    json!(["The late result changed my declaration."]);
                            } else {
                                status["structured_output"] = json!({"mode":"submit_tool", "enforcement":"enforced", "validation":"absent"});
                            }
                            status
                        }
                        "run.status" => status,
                        "session.read" => {
                            let facts = request["params"]["include_display_facts"] == true;
                            let followup_at =
                                if matches!(followup, Some(LateResultFollowup::Refused)) {
                                    None
                                } else {
                                    followups.lock().unwrap().first().copied()
                                };
                            late_result_history(
                                facts,
                                carried,
                                &run,
                                at,
                                notice_order,
                                if same_run { &run } else { "older-run" },
                                sent.lock().unwrap().clone(),
                                followup_at,
                            )
                        }
                        method => panic!("unexpected Broca call {method}"),
                    })
                })
            }),
        );
    *broca.description.lock().unwrap() = serde_json::from_slice::<Value>(include_bytes!(
        "../../../../test-vectors/broca-role-describe-v1/role_describe.json"
    ))
    .unwrap();
    broca.description.lock().unwrap()["capabilities"]
        .as_array_mut()
        .unwrap()
        .extend([json!("delivery_order"), json!("send_status")]);
    rt.work
        .set_llm_runner_consumer_for_test(broca.consumer_with_store(rt.store.clone()));
}

#[tokio::test]
async fn mason_submit_consumes_notice_before_late_receipt() {
    use prefrontal_core_store::awaited_work::{
        delivery::AWAITED_WORK_RESULT,
        sidekick::{FinishParams, Outcome, SidekickRead},
    };
    for (label, notice_order, same_run, carried, followup) in [
        ("notice entry before submit", 2, true, false, None),
        ("notice in tool result before submit", 2, true, true, None),
        (
            "after submit",
            4,
            true,
            false,
            Some(LateResultFollowup::Revise),
        ),
        (
            "different run",
            2,
            false,
            false,
            Some(LateResultFollowup::Empty),
        ),
        (
            "runner missing",
            4,
            true,
            false,
            Some(LateResultFollowup::Refused),
        ),
    ] {
        let (rt, task, _) = seed_unpolled_mason_nudge();
        let id = &task.background_task_id;
        let session = task.session_id.as_deref().unwrap();
        let sent = Arc::new(std::sync::Mutex::new(None::<String>));
        let at = now_ms() - 500;
        let followups = Arc::new(std::sync::Mutex::new(Vec::new()));
        install_late_receipt_runner(
            &rt,
            &task,
            sent,
            at,
            notice_order,
            same_run,
            carried,
            followup,
            followups.clone(),
        );
        rt.store
            .register_inbox_test_worker_scope(id, "42424242424242424242424242424242", "broca", 1)
            .unwrap();
        rt.observe_inbox_activity_for_tests(session, false);
        let key = "sk_receipt_regression";
        rt.store
            .open_sidekick_item(key, session, None, at - 2)
            .unwrap()
            .unwrap();
        assert!(rt
            .store
            .finish_sidekick_item(
                &FinishParams::new("prefrontal", key, Outcome::Done, "the background answer"),
                false,
                false,
                at - 1,
            )
            .unwrap()
            .unwrap());
        rt.recover_inbox_on_boot();
        rt.run_inbox_scheduler_pass().await;
        let notice = rt
            .store
            .inbox_core_item_by_source(AWAITED_WORK_RESULT, "work_key", key)
            .unwrap()
            .unwrap();
        assert_eq!(
            notice.state,
            cortexkit_role_agent_inbox::read::ItemState::Landed,
            "{label}"
        );
        let receipt = || match rt.store.read_sidekick_item(key, session, None).unwrap().0 {
            SidekickRead::Owned(row) => row.delivered_at_ms.unwrap(),
            _ => panic!("no worker result receipt"),
        };
        assert!(
            receipt() > at + 10,
            "the receipt was written after the declaration"
        );
        for _ in 0..3 {
            rt.run_drains().await;
        }
        let mut task = rt.store.get_task(id).unwrap().unwrap();
        if matches!(followup, Some(LateResultFollowup::Refused))
            && task.task_state.as_deref() == Some("running")
        {
            // Recording the send refusal changed the task's stored run state.
            // Re-evaluate the same ended run using that updated state.
            let snapshot = LlmRunnerStatusSnapshot {
                run_id: parse_llm_runner_run_state(&task).latest_run_id,
                state: Some(LlmRunnerLineageRunState::Completed),
                ..Default::default()
            };
            assert!(
                rt.work
                    .worker_liveness_apply_broca_terminal(
                        rt.work_context().ports,
                        &task,
                        &snapshot,
                        now_ms(),
                        false
                    )
                    .await
            );
            task = rt.store.get_task(id).unwrap().unwrap();
        }
        assert_eq!(task.task_state.as_deref(), Some("completed"), "{label}");
        let results = rt.store.list_task_result_declarations(id).unwrap();
        assert_eq!(results.len(), 1, "{label}");
        assert_eq!(
            results[0]
                .result_text
                .as_ref()
                .unwrap()
                .contains("The late result changed my declaration."),
            matches!(followup, Some(LateResultFollowup::Revise)),
            "{label}"
        );
        assert_eq!(
            followups.lock().unwrap().len(),
            usize::from(followup.is_some()),
            "{label}"
        );
        if followup.is_none() {
            assert_eq!(
                receipt(),
                at,
                "record the presentation time, not the polling time"
            );
        }
    }
}

#[tokio::test]
async fn accepted_submit_with_open_sidekick_gets_one_late_result_turn_or_owner_stall() {
    use prefrontal_core_store::awaited_work::{
        delivery::AWAITED_WORK_RESULT,
        sidekick::{FinishParams, Outcome},
    };

    const KEY: &str = "sk_open_at_submit";
    const NEXT_RUN: &str = "run-after-sidekick";
    let fixture: Value = serde_json::from_str(include_str!(
        "../../../../test-vectors/broca-mason-submission-smoke-v1/sequence.json"
    ))
    .unwrap();
    for refused in [false, true] {
        let (rt, task, _) = seed_unpolled_mason_nudge();
        let id = &task.background_task_id;
        let session = task.session_id.as_deref().unwrap();
        let run = parse_llm_runner_run_state(&task).latest_run_id.unwrap();
        let ended_at = now_ms() - 120_000;
        let opened_at = now_ms() - 1_000;
        let mut accepted = fixture["runs"][0]["status"].clone();
        accepted["run_id"] = json!(run);
        accepted["structured_output"]["value"]["commit_sha"] = json!("");
        accepted["structured_output"]["value"]["changed_files"] =
            json!([".cortexkit/internal-docs/research/report.md"]);
        let sends = Arc::new(std::sync::Mutex::new(Vec::new()));
        let captured = sends.clone();
        let broca =
            crate::runtime_tests::runner::llm_runner_consumer_ephemeral_route::ScriptedBroca::new(
                Arc::new(move |_, request| {
                    let reply = match request["method"].as_str().unwrap() {
                        "run.status" if request["params"]["run_id"] == NEXT_RUN => {
                            json!({"state":"completed", "run_id": NEXT_RUN, "structured_output":{
                                "mode":"submit_tool", "enforcement":"enforced", "validation":"absent"
                            }})
                        }
                        "run.status" => accepted.clone(),
                        "session.send" => {
                            let mut sends = captured.lock().unwrap();
                            sends.push(request["params"].clone());
                            assert_eq!(
                                sends.len(),
                                1,
                                "the delivered answer must not start another turn"
                            );
                            if refused {
                                json!({"state":"not_delivered", "reason":"host_refused"})
                            } else {
                                json!({"state":"active", "run_id": NEXT_RUN, "delivered":{"as":"turn", "ref":NEXT_RUN}})
                            }
                        }
                        "session.read" => {
                            let mut history = late_result_history(
                                false,
                                false,
                                &run,
                                ended_at - 20,
                                0,
                                "",
                                None,
                                None,
                            );
                            if !refused && !captured.lock().unwrap().is_empty() {
                                let sample: Value = serde_json::from_str(include_str!("../../../../test-vectors/broca-plan-note-writer-1128/before/tool-call/session.read.json")).unwrap();
                                let entries = history["messages"].as_array_mut().unwrap();
                                let mut prompt = sample["result"]["messages"][0].clone();
                                prompt["ordinal"] = json!(4);
                                prompt["written_at"] = json!(opened_at);
                                prompt["run"] =
                                    json!({"run_id":NEXT_RUN, "episode":NEXT_RUN, "final":false});
                                entries.push(prompt);
                                let mut reply = sample["result"]["messages"][1].clone();
                                reply["ordinal"] = json!(5);
                                reply["written_at"] = json!(opened_at + 1);
                                reply["run"] =
                                    json!({"run_id":NEXT_RUN, "episode":NEXT_RUN, "final":true});
                                reply["message"]["content"][0]["text"] =
                                    json!("The sidekick answer does not change my report.");
                                entries.push(reply);
                                history["lineage_state"]["last_run_id"] = json!(NEXT_RUN);
                            }
                            history
                        }
                        method => panic!("unexpected Broca call {method}"),
                    };
                    Box::pin(async move { Ok(reply) })
                }),
            );
        *broca.description.lock().unwrap() = serde_json::from_slice::<Value>(include_bytes!(
            "../../../../test-vectors/broca-role-describe-v1/role_describe.json"
        ))
        .unwrap();
        rt.work
            .set_llm_runner_consumer_for_test(broca.consumer_with_store(rt.store.clone()));
        rt.store
            .register_inbox_test_worker_scope(id, "42424242424242424242424242424242", "broca", 1)
            .unwrap();
        rt.store.register_inbox_test_heads_for_parents().unwrap();
        assert!(rt.store.task_has_stall_owner(id).unwrap());
        let db = rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap();
        rt.store
            .open_sidekick_item(KEY, session, None, ended_at - 1_000)
            .unwrap()
            .unwrap();
        assert!(
            rt.work
                .capture_mason_run_report(
                    &task,
                    parse_llm_runner_run_state(&task).current_run_id().unwrap()
                )
                .await
        );
        let accepted = rt.store.get_task(id).unwrap().unwrap();
        let snapshot = LlmRunnerStatusSnapshot {
            run_id: parse_llm_runner_run_state(&accepted).latest_run_id,
            state: Some(LlmRunnerLineageRunState::Completed),
            ..Default::default()
        };
        assert!(
            !rt.work
                .worker_liveness_apply_broca_terminal(
                    rt.work_context().ports,
                    &accepted,
                    &snapshot,
                    ended_at,
                    false
                )
                .await
        );
        assert_eq!(
            rt.store
                .get_task(id)
                .unwrap()
                .unwrap()
                .task_state
                .as_deref(),
            Some("running")
        );
        assert!(
            rt.store
                .list_task_result_declarations(id)
                .unwrap()
                .is_empty(),
            "the open sidekick still holds completion"
        );

        assert!(rt
            .store
            .finish_sidekick_item(
                &FinishParams::new(
                    "prefrontal",
                    KEY,
                    Outcome::Done,
                    "The answer finished after submit."
                ),
                false,
                false,
                opened_at - 1,
            )
            .unwrap()
            .unwrap());
        rt.recover_inbox_on_boot();
        rt.observe_inbox_activity_for_tests(session, true);
        rt.run_inbox_scheduler_pass().await;
        let item = rt
            .store
            .inbox_core_item_by_source(AWAITED_WORK_RESULT, "work_key", KEY)
            .unwrap()
            .unwrap();
        assert_eq!(
            sends.lock().unwrap().len(),
            1,
            "an accepted submit must not suppress the idle inbox wake"
        );
        assert!(sends.lock().unwrap()[0]["prompt"]
            .as_str()
            .unwrap()
            .contains("The answer finished after submit."));
        if refused {
            assert_eq!(
                item.state,
                cortexkit_role_agent_inbox::read::ItemState::Pending
            );
            let deadline = ended_at + prefrontal_core_store::owned_execution_stall::ENDED_MS;
            assert_eq!(
                rt.store.scan_owned_execution_stalls(deadline - 1).unwrap(),
                0
            );
            assert_eq!(
                rt.work
                    .run_owned_execution_stalls(rt.work_context().ports, deadline)
                    .await,
                1
            );
            assert_eq!(
                rt.store.scan_owned_execution_stalls(deadline + 1).unwrap(),
                0
            );
            let text: String = db
                .query_row(
                    "SELECT notice_json FROM inbox_item WHERE family='owned_execution_stall'",
                    [],
                    |r| r.get(0),
                )
                .unwrap();
            assert!(
                text.contains(id)
                    && text.contains("submit_result was accepted")
                    && text.contains(KEY),
                "{text}"
            );
        } else {
            assert_eq!(
                item.state,
                cortexkit_role_agent_inbox::read::ItemState::Landed
            );
            let fresh = rt.store.get_task(id).unwrap().unwrap();
            let state = parse_llm_runner_run_state(&fresh);
            assert_eq!(state.current_run_id(), Some(NEXT_RUN));
            assert_eq!(
                state.run_sends[NEXT_RUN].send_id,
                sends.lock().unwrap()[0]["send_id"]
            );
            let snapshot = LlmRunnerStatusSnapshot {
                run_id: Some(NEXT_RUN.into()),
                state: Some(LlmRunnerLineageRunState::Completed),
                ..Default::default()
            };
            let mut completed = rt
                .work
                .worker_liveness_apply_broca_terminal(
                    rt.work_context().ports,
                    &fresh,
                    &snapshot,
                    now_ms(),
                    false,
                )
                .await;
            if !completed {
                // The first terminal check can record that the follow-up run left no
                // report. That record makes the first check retry; it doesn't discard
                // the report the worker submitted earlier.
                let fresh = rt.store.get_task(id).unwrap().unwrap();
                completed = rt
                    .work
                    .worker_liveness_apply_broca_terminal(
                        rt.work_context().ports,
                        &fresh,
                        &snapshot,
                        now_ms() + 60_000,
                        false,
                    )
                    .await;
            }
            let remaining = rt.store.unconsumed_landed_worker_results(id).unwrap();
            let after = rt.store.get_task(id).unwrap().unwrap();
            assert!(completed, "the follow-up already saw the result (opened at {opened_at}; task state: {:?}; unconsumed results: {remaining:?})", after.task_state);
            let delivery = rt.store.list_task_result_declarations(id).unwrap();
            assert_eq!(delivery.len(), 1);
            assert_eq!(
                crate::delivery::work_surface_delivery_header(delivery[0].result_text.as_deref())
                    ["deliverySource"],
                "commitless_report"
            );
        }
    }
}

#[tokio::test]
async fn completion_retry_releases_accepted_submit_after_unconfirmed_result_expires() {
    use cortexkit_role_agent_inbox::read::ItemState;
    use prefrontal_core_store::{
        awaited_work::delivery::AWAITED_WORK_RESULT, inbox::UNCONFIRMED_BOUND_MS,
    };

    let (rt, task, calls) = seed_unpolled_mason_nudge();
    let id = &task.background_task_id;
    let session = task.session_id.as_deref().unwrap();
    let run = parse_llm_runner_run_state(&task).latest_run_id.unwrap();
    let key = "sk_unconfirmed_at_submit";
    let now = now_ms();
    let sent_at = now - UNCONFIRMED_BOUND_MS;
    *rt.work.dispatch_outcome_override.lock().unwrap() = Some(DispatchOutcome::Result {
        result_json: "{}".into(),
    });
    rt.store
        .register_inbox_test_worker_scope(id, "42424242424242424242424242424242", "broca", 1)
        .unwrap();
    rt.store.register_inbox_test_heads_for_parents().unwrap();
    rt.store
        .open_sidekick_item(key, session, None, sent_at - 2)
        .unwrap()
        .unwrap();
    crate::sidekick_test_fixtures::finish_sidekick_item(
        &rt.store,
        key,
        "An unconfirmed answer",
        sent_at - 1,
    );
    assert!(rt.inbox.prepare_worker_work(sent_at).unwrap());
    let item = rt
        .store
        .inbox_core_item_by_source(AWAITED_WORK_RESULT, "work_key", key)
        .unwrap()
        .unwrap();
    let db = rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap();
    db.execute("INSERT INTO inbox_attempt(attempt_id,send_id,target_kind,target_id,trigger,adapter,address_json,
            residence_epoch,delivery_mode,phase,created_at_ms,settled_at_ms)
            VALUES('inbox-expired-answer','inbox-send-expired-answer','worker',?1,'wake','broca','{}',1,'steer_idle_start','settled',?2,?2)",
            rusqlite::params![id, sent_at]).unwrap();
    db.execute("UPDATE inbox_item SET state='unconfirmed',attempt_id='inbox-expired-answer' WHERE item_id=?1", [&item.item_id]).unwrap();

    assert!(rt.work.capture_mason_run_report(&task, &run).await);
    let submitted = rt.store.get_task(id).unwrap().unwrap();
    let snapshot = LlmRunnerStatusSnapshot {
        run_id: Some(run),
        state: Some(LlmRunnerLineageRunState::Completed),
        ..Default::default()
    };
    assert!(
        !rt.work
            .worker_liveness_apply_broca_terminal(
                rt.work_context().ports,
                &submitted,
                &snapshot,
                now,
                false
            )
            .await
    );
    let adapter = rt.inbox.inbox_broca_adapter();
    adapter.tick(now - 1).await.unwrap();
    assert_eq!(
        rt.store.inbox_get(&item.item_id).unwrap().unwrap().state,
        ItemState::Unconfirmed
    );
    let status_reads = || {
        calls
            .lock()
            .unwrap()
            .iter()
            .filter(|call| call["method"] == "run.status")
            .count()
    };
    let reads_before = status_reads();
    let guard = rt
        .work
        .claim_completion_retry_pass()
        .expect("a held submit still needs recovery");
    rt.work
        .run_completion_retries(rt.work_context().ports)
        .await;
    drop(guard);
    assert_eq!(
        status_reads(),
        reads_before,
        "do not probe Broca while the result is still unconfirmed"
    );
    assert_eq!(
        rt.store
            .get_task(id)
            .unwrap()
            .unwrap()
            .task_state
            .as_deref(),
        Some("running")
    );

    assert_eq!(
        rt.store
            .inbox_reconcile_unconfirmed(now)
            .unwrap()
            .undeliverable,
        0
    );
    adapter.tick(now).await.unwrap();
    let retired = rt.store.inbox_get(&item.item_id).unwrap().unwrap();
    assert_eq!(retired.state, ItemState::Retired);
    assert_eq!(retired.retired_reason.as_deref(), Some("undeliverable"));
    let _guard = rt
        .work
        .claim_completion_retry_pass()
        .expect("the held submit is still queued");
    rt.work
        .run_completion_retries(rt.work_context().ports)
        .await;
    assert!(
        status_reads() > reads_before,
        "completion requires fresh Broca proof"
    );
    assert_eq!(
        rt.store
            .get_task(id)
            .unwrap()
            .unwrap()
            .task_state
            .as_deref(),
        Some("completed")
    );
    assert_eq!(rt.store.list_task_result_declarations(id).unwrap().len(), 1);
    assert!(calls
        .lock()
        .unwrap()
        .iter()
        .all(|call| call["method"] != "session.send"));
}

#[tokio::test]
async fn completion_retry_seeds_an_accepted_submit_with_clear_holds_on_boot() {
    let (rt, task, calls) = seed_unpolled_mason_nudge();
    let id = &task.background_task_id;
    let run = parse_llm_runner_run_state(&task).latest_run_id.unwrap();
    *rt.work.dispatch_outcome_override.lock().unwrap() = Some(DispatchOutcome::Result {
        result_json: "{}".into(),
    });
    rt.store.register_inbox_test_heads_for_parents().unwrap();
    assert!(rt.work.capture_mason_run_report(&task, &run).await);
    let submitted = rt.store.get_task(id).unwrap().unwrap();
    assert!(rt.work.claim_completion_retry_pass().is_none());
    let _sweep = rt
        .work
        .claim_unconditional_completion_sweep_due(now_ms())
        .unwrap();
    rt.launch_completion_recovery(Some(&[submitted]));
    let settled = tokio::time::timeout(std::time::Duration::from_secs(30), async {
        while rt
            .store
            .get_task(id)
            .unwrap()
            .unwrap()
            .task_state
            .as_deref()
            != Some("completed")
        {
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    })
    .await;
    let after = rt.store.get_task(id).unwrap().unwrap();
    assert!(
        settled.is_ok(),
        "the first recovery pass should claim the stored submit, got {:?}",
        after.task_state
    );
    assert_eq!(after.task_state.as_deref(), Some("completed"));
    assert!(calls
        .lock()
        .unwrap()
        .iter()
        .all(|call| call["method"] != "session.send"));
}

#[tokio::test]
async fn resumed_broca_report_only_submit_supersedes_stranded_results() {
    use prefrontal_core_store::awaited_work::{
        delivery::AWAITED_WORK_RESULT,
        sidekick::{FinishParams, Outcome},
    };
    let capture: Value = serde_json::from_str(include_str!(
        "../../../../test-vectors/broca-mason-submission-smoke-v1/sequence.json"
    ))
    .unwrap();
    for notice_turn in [false, true] {
        let (rt, task, _) = seed_unpolled_mason_nudge();
        let id = &task.background_task_id;
        let session = task.session_id.as_deref().unwrap();
        let admitted = now_ms() - 10_000;
        let ended = admitted - 11 * 60_000;
        let key = "sk_stranded_before_resume";
        let run = "run-resumed";
        rt.store
            .register_inbox_test_worker_scope(id, "42424242424242424242424242424242", "broca", 1)
            .unwrap();
        rt.store
            .open_sidekick_item(key, session, None, ended - 1)
            .unwrap()
            .unwrap();
        assert!(rt
            .store
            .finish_sidekick_item(
                &FinishParams::new("prefrontal", key, Outcome::Done, "an old background result"),
                false,
                false,
                ended,
            )
            .unwrap()
            .unwrap());
        rt.recover_inbox_on_boot();
        rt.observe_inbox_activity_for_tests(session, true);
        rt.run_inbox_scheduler_pass().await;
        let before = rt
            .store
            .inbox_core_item_by_source(AWAITED_WORK_RESULT, "work_key", key)
            .unwrap()
            .expect("queued stranded result");
        assert_eq!(
            before.state,
            cortexkit_role_agent_inbox::read::ItemState::Pending
        );

        let mut state = parse_llm_runner_run_state(&task);
        state.active_run_id = None;
        state.latest_run_id = Some(run.into());
        state
            .mason_run_anchors
            .insert(run.into(), task.started_at.unwrap_or(task.time_created));
        rt.store
            .set_task_substrate_run_json(
                id,
                Some(&serde_json::to_string(&state).unwrap()),
                now_ms(),
            )
            .unwrap();

        // Reuse the captured run.status and session.read reply shapes. Only
        // the run identity, chronology, and report contents are synthetic.
        let mut status = capture["runs"][0]["status"].clone();
        status["run_id"] = json!(run);
        status["structured_output"]["value"]["commit_sha"] = json!("");
        status["structured_output"]["value"]["changed_files"] =
            json!([".cortexkit/internal-docs/research/report.md"]);
        let sample = if notice_turn {
            include_str!("../../../../test-vectors/broca-notice-keep-1122/keep-read.json")
        } else {
            include_str!("../../../../test-vectors/broca-llm-runner-0811-v1/core-after/session.read.page.1.json")
        };
        let mut response: Value = serde_json::from_str(sample).unwrap();
        let transcript = &mut response["result"];
        transcript["next_from_ordinal"] = Value::Null;
        for entry in transcript["messages"].as_array_mut().unwrap() {
            entry["run"]["run_id"] = json!(run);
            entry["run"]["episode"] = json!(run);
            let at = if entry["message"]["role"] == "assistant" {
                admitted + 1_000
            } else {
                admitted
            };
            entry["written_at"] = json!(at);
            if entry.get("created_at").is_some() {
                entry["created_at"] = json!(at);
            }
        }
        transcript["lineage_state"]["last_run_id"] = json!(run);
        let transcript = transcript.take();
        let old_run = state
            .mason_run_anchors
            .keys()
            .find(|id| id.as_str() != run)
            .unwrap()
            .clone();
        let mut old_status = capture["runs"][usize::from(!notice_turn)]["status"].clone();
        old_status["run_id"] = json!(old_run);
        let expected_old_run = old_run.clone();
        let broca =
            crate::runtime_tests::runner::llm_runner_consumer_ephemeral_route::ScriptedBroca::new(
                Arc::new(move |_, request| {
                    let reply = match request["method"].as_str().unwrap() {
                        "run.status" if request["params"]["run_id"] == expected_old_run => {
                            old_status.clone()
                        }
                        "run.status" => status.clone(),
                        "session.read" => transcript.clone(),
                        method => {
                            panic!("no follow-up should be sent for a superseded result: {method}")
                        }
                    };
                    Box::pin(async move { Ok(reply) })
                }),
            );
        rt.work
            .set_llm_runner_consumer_for_test(broca.consumer_with_store(rt.store.clone()));
        let fresh = rt.store.get_task(id).unwrap().unwrap();
        rt.work.capture_pending_mason_reports(&fresh).await;
        assert!(rt.work.capture_mason_run_report(&fresh, run).await);
        if notice_turn {
            // Restart catch-up can read an older passed report last. The
            // resumed turn's own declaration must still be the one recorded.
            let fresh = rt.store.get_task(id).unwrap().unwrap();
            let mut state = parse_llm_runner_run_state(&fresh);
            let captured = state.mason_submissions[run].snapshotted_at;
            state
                .mason_submissions
                .get_mut(&old_run)
                .unwrap()
                .snapshotted_at = captured + 1;
            rt.store
                .set_task_substrate_run_json(
                    id,
                    Some(&serde_json::to_string(&state).unwrap()),
                    now_ms(),
                )
                .unwrap();
        }
        let fresh = rt.store.get_task(id).unwrap().unwrap();
        let snapshot = LlmRunnerStatusSnapshot {
            run_id: Some(run.into()),
            state: Some(LlmRunnerLineageRunState::Completed),
            ..Default::default()
        };
        assert!(
            rt.work
                .worker_liveness_apply_broca_terminal(
                    rt.work_context().ports,
                    &fresh,
                    &snapshot,
                    now_ms(),
                    false
                )
                .await,
            "notice_turn={notice_turn}"
        );
        let task = rt.store.get_task(id).unwrap().unwrap();
        assert_eq!(task.task_state.as_deref(), Some("completed"));
        let results = rt.store.list_task_result_declarations(id).unwrap();
        assert_eq!(results.len(), 1);
        let header =
            crate::delivery::work_surface_delivery_header(results[0].result_text.as_deref());
        assert_eq!(header["deliverySource"], "commitless_report");
        assert_eq!(header["declarationSource"], "submit_tool");
        assert_eq!(
            rt.store.inbox_get(&before.item_id).unwrap().unwrap().state,
            cortexkit_role_agent_inbox::read::ItemState::Retired
        );
    }
}

#[tokio::test]
async fn mason_inbox_parent_answer_submission_finalizes_once_without_nudge_or_stall() {
    for finished_receipt in [false, true] {
        let (rt, id, session) = mason_after_inbox_parent_answer(true, finished_receipt).await;
        let provider = prefrontal_core::manager::substrate::BROCA_SUBSTRATE_OWNER;
        // Exercise both the first reminder and the exhausted ladder against the
        // cached missing-contract decision from the worker's earlier turn.
        for attempts in [0, crate::finalization_contract::CONTRACT_MAX_NUDGE_ATTEMPTS] {
            rt.work
                .drive_contract_stall_action(
                    rt.work_context().ports,
                    &session,
                    provider,
                    attempts,
                    None,
                    Some("missing declaration"),
                    Some("missing declaration"),
                    now_ms(),
                )
                .await;
        }
        assert_eq!(prompt_or_notice_count(&rt, "contract-nudge-").unwrap(), 0);
        assert!(AskStore::get_active_for_task(rt.store.as_ref(), &id)
            .unwrap()
            .is_none());
        rt.run_drains().await;
        rt.run_drains().await;
        let task = rt.store.get_task(&id).unwrap().unwrap();
        assert_eq!(task.task_state.as_deref(), Some("completed"));
        let state = parse_llm_runner_run_state(&task);
        let submission = &state.mason_submissions["run-parent-answer"];
        assert_eq!(submission.run_id, "run-parent-answer");
        assert_eq!(submission.started_at, task.started_at.unwrap());
        assert!(submission.snapshotted_at >= task.started_at.unwrap());
        assert_eq!(submission.report["validation"], "passed");
        let results = rt.store.list_task_result_declarations(&id).unwrap();
        assert_eq!(results.len(), 1);
        assert_eq!(
            crate::delivery::work_surface_delivery_header(results[0].result_text.as_deref())
                ["declarationSource"],
            "submit_tool"
        );
        assert_eq!(prompt_or_notice_count(&rt, "contract-nudge-").unwrap(), 0);
        assert!(AskStore::get_active_for_task(rt.store.as_ref(), &id)
            .unwrap()
            .is_none());
    }
}

#[tokio::test]
async fn mason_inbox_parent_answer_without_submission_still_gets_nudged() {
    let (rt, id, session) = mason_after_inbox_parent_answer(false, false).await;
    rt.work
        .drive_contract_stall_action(
            rt.work_context().ports,
            &session,
            prefrontal_core::manager::substrate::BROCA_SUBSTRATE_OWNER,
            0,
            None,
            Some("missing declaration"),
            Some("missing declaration"),
            now_ms(),
        )
        .await;
    assert_eq!(prompt_or_notice_count(&rt, "contract-nudge-").unwrap(), 1);
    assert_eq!(
        rt.store
            .get_task(&id)
            .unwrap()
            .unwrap()
            .task_state
            .as_deref(),
        Some("running")
    );
    assert!(rt
        .store
        .list_task_result_declarations(&id)
        .unwrap()
        .is_empty());
}

#[tokio::test]
async fn mason_inbox_wake_submission_survives_run_started_before_receipt_for_every_family() {
    use crate::inbox::manifest::{Residence, Status, Target};
    let families = crate::inbox::manifest::rows()
        .into_iter()
        .filter(|row| {
            row.status == Status::Moved
                && matches!(row.target, Target::Worker | Target::HeadOrWorker)
                && row.attention == cortexkit_role_agent_inbox::post::Attention::Wake
                && row.residences.contains(&Residence::Broca)
        })
        .map(|row| row.family)
        .collect::<Vec<_>>();
    assert!(families.contains(&"parent_answer_to_worker"));
    for family in families {
        let (rt, id, session) = mason_after_inbox_wake(
            true,
            false,
            (family != "parent_answer_to_worker").then_some(family),
            true,
        )
        .await;
        let task = rt.store.get_task(&id).unwrap().unwrap();
        let state = parse_llm_runner_run_state(&task);
        assert!(
            state.mason_run_anchors.contains_key("run-parent-answer"),
            "{family}: run_started beat the receipt"
        );
        let event = crate::llm_runner_consumer::LlmRunnerSubscriptionEvent {
            run_start: false,
            tool_result_id: None,
            session_refresh_failed: None,
            tool_changed: None,
            cursor: None,
            events: vec![],
            run_started: None,
            run_observation: Some(prefrontal_core::harness::HarnessRunObservation::Completed),
            run_outcome: None,
            run_usage: None,
            run_id: Some("run-parent-answer".into()),
            display: None,
            display_flush: false,
            status_changed: false,
            step_started: false,
        };
        assert!(
            rt.work
                .task_lifecycle_reconcile_broca_run(rt.work_context().ports, &session, &event)
                .await,
            "{family}"
        );
        rt.run_drains().await;
        assert_eq!(
            rt.store
                .get_task(&id)
                .unwrap()
                .unwrap()
                .task_state
                .as_deref(),
            Some("completed"),
            "{family}"
        );
        assert_eq!(
            rt.store.list_task_result_declarations(&id).unwrap().len(),
            1,
            "{family}"
        );
        assert_eq!(
            prompt_or_notice_count(&rt, "contract-nudge-").unwrap(),
            0,
            "{family}"
        );
        assert!(
            AskStore::get_active_for_task(rt.store.as_ref(), &id)
                .unwrap()
                .is_none(),
            "{family}"
        );
    }
}

#[tokio::test]
async fn mason_inbox_recovery_repairs_discarded_submission_without_resubmitting() {
    for retained_cause in [false, true] {
        for later_nudge in [false, true] {
            let (rt, id, _) = mason_after_inbox_wake(true, false, None, true).await;
            let task = rt.store.get_task(&id).unwrap().unwrap();
            let mut state = parse_llm_runner_run_state(&task);
            state.mason_run_anchors.remove("run-parent-answer");
            state.mason_send_anchors.clear();
            state.mason_submissions.clear();
            state.run_sends.remove("run-parent-answer");
            if !retained_cause {
                state.run_causes.clear();
            }
            state.active_run_id = None;
            if later_nudge {
                state.latest_run_id = Some("run-later-nudge".into());
                state
                    .mason_run_anchors
                    .insert("run-later-nudge".into(), now_ms());
            }
            state.control_terminal_run_id = state.latest_run_id.clone();
            rt.store
                .set_task_substrate_run_json(
                    &id,
                    Some(&serde_json::to_string(&state).unwrap()),
                    now_ms(),
                )
                .unwrap();
            assert_eq!(
                rt.work
                    .worker_liveness_recover_mason_reports(rt.work_context().ports, now_ms())
                    .await,
                1
            );
            let task = rt.store.get_task(&id).unwrap().unwrap();
            assert_eq!(task.task_state.as_deref(), Some("completed"));
            assert_eq!(
                parse_llm_runner_run_state(&task).mason_submissions["run-parent-answer"].report
                    ["validation"],
                "passed"
            );
            assert_eq!(
                rt.store.list_task_result_declarations(&id).unwrap().len(),
                1
            );
            assert_eq!(prompt_or_notice_count(&rt, "contract-nudge-").unwrap(), 0);
        }
    }
}

#[tokio::test]
async fn mason_inbox_recovery_never_reanchors_a_previous_task_window() {
    let (rt, id, _) = mason_after_inbox_wake(true, false, None, true).await;
    let task = rt.store.get_task(&id).unwrap().unwrap();
    let mut state = parse_llm_runner_run_state(&task);
    state.mason_run_anchors.remove("run-parent-answer");
    state.mason_send_anchors.clear();
    rt.store
        .set_task_substrate_run_json(&id, Some(&serde_json::to_string(&state).unwrap()), now_ms())
        .unwrap();
    rt.store
        .update_task_state(
            &id,
            &TaskStateUpdate {
                started_at: Some(now_ms() + 1),
                ..Default::default()
            },
            task.row_version,
            now_ms(),
        )
        .unwrap();
    let revived = rt.store.get_task(&id).unwrap().unwrap();
    rt.work.repair_mason_inbox_run_anchors(&revived).await;
    assert!(
        !parse_llm_runner_run_state(&rt.store.get_task(&id).unwrap().unwrap())
            .mason_run_anchors
            .contains_key("run-parent-answer")
    );
}

#[tokio::test]
async fn mason_inbox_recovery_advances_cursor_without_writing_the_run() {
    use prefrontal_core_store::task_run_heartbeat::run_write_parses_on_this_thread;

    let (rt, id, _) = mason_after_inbox_wake(true, false, None, true).await;
    rt.store.prepare_mason_anchor_index().unwrap();
    let task = rt.store.get_task(&id).unwrap().unwrap();
    assert_eq!(task.task_state.as_deref(), Some("running"));
    let state = parse_llm_runner_run_state(&task);
    let start = task.started_at.unwrap_or(task.time_created);
    let attempts = rt
        .store
        .inbox_mason_anchor_attempts(&id, start, -1)
        .unwrap();
    let sequence = attempts
        .last()
        .expect("an inbox delivery reached sending")
        .sequence;
    assert!(attempts
        .iter()
        .all(|attempt| state.mason_send_anchors.contains_key(&attempt.send_id)));
    let conn = rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap();
    let retained = || {
        conn.query_row(
            "SELECT substrate_run_json FROM manager_task WHERE background_task_id=?1",
            [&id],
            |r| r.get::<_, String>(0),
        )
        .unwrap()
    };
    let before = retained();
    let writes = run_write_parses_on_this_thread();
    rt.work.repair_mason_inbox_run_anchors(&task).await;
    assert_eq!(run_write_parses_on_this_thread(), writes);
    assert_eq!(retained(), before);
    let cursor: i64 = conn
        .query_row(
            "SELECT run_observation_json ->> '$.mason_anchor_repaired_through.sequence'
            FROM manager_task_run_heartbeat WHERE background_task_id=?1",
            [&id],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(cursor, sequence);
    let recovery = rt
        .store
        .list_mason_report_recovery_tasks()
        .unwrap()
        .into_iter()
        .find(|task| task.background_task_id == id)
        .unwrap();
    let view: Value =
        serde_json::from_str(recovery.substrate_run_json.as_deref().unwrap()).unwrap();
    assert_eq!(view["_mason_anchor_repair_pending"], false);
}

#[tokio::test]
async fn mason_inbox_recovery_anchors_a_late_send_past_the_cursor() {
    use crate::llm_runner_consumer::LlmRunnerRunCause;
    use prefrontal_core_store::task_run_heartbeat::run_write_parses_on_this_thread;

    let (rt, id, session) = mason_after_inbox_wake(true, false, None, true).await;
    rt.store.prepare_mason_anchor_index().unwrap();
    let task = rt.store.get_task(&id).unwrap().unwrap();
    rt.work.repair_mason_inbox_run_anchors(&task).await;

    let task = rt.store.get_task(&id).unwrap().unwrap();
    let mut state = parse_llm_runner_run_state(&task);
    let cursor = state
        .mason_anchor_repaired_through
        .as_ref()
        .unwrap()
        .clone();
    let start = task.started_at.unwrap_or(task.time_created);
    let conn = rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap();
    conn.execute("INSERT INTO inbox_attempt(attempt_id,send_id,target_kind,target_id,trigger,adapter,address_json,
            residence_epoch,delivery_mode,phase,created_at_ms) VALUES
            ('inbox-late','late-send','worker',?1,'wake','broca',?2,1,'automatic','ready',?3)",
            rusqlite::params![id, json!({"session":session}).to_string(), start]).unwrap();
    assert!(rt.store.inbox_mark_sending("inbox-late", start).unwrap());
    assert!(!state.mason_send_anchors.contains_key("late-send"));
    state.run_causes.insert(
        "late-run".into(),
        LlmRunnerRunCause::Core {
            send_id: "late-send".into(),
        },
    );
    rt.store
        .set_task_substrate_run_json(&id, Some(&serde_json::to_string(&state).unwrap()), now_ms())
        .unwrap();
    let task = rt.store.get_task(&id).unwrap().unwrap();
    let writes = run_write_parses_on_this_thread();
    rt.work.repair_mason_inbox_run_anchors(&task).await;
    assert_eq!(run_write_parses_on_this_thread(), writes + 1);

    let task = rt.store.get_task(&id).unwrap().unwrap();
    let state = parse_llm_runner_run_state(&task);
    assert_eq!(state.mason_send_anchors.get("late-send"), Some(&start));
    assert_eq!(state.mason_run_anchors.get("late-run"), Some(&start));
    assert!(state.mason_anchor_repaired_through.unwrap().sequence > cursor.sequence);
}

#[tokio::test]
async fn mason_inbox_step_receipt_stops_anchor_status_reads() {
    use cortexkit_role_agent_inbox::post::{Attention, Content, Notice};
    use prefrontal_core_store::inbox::{InboxContext, InboxTarget};

    for recovered in [false, true] {
        let (rt, task, _) = seed_unpolled_mason_nudge();
        let id = &task.background_task_id;
        let session = task.session_id.as_deref().unwrap();
        let run = parse_llm_runner_run_state(&task).latest_run_id.unwrap();
        let calls = Arc::new(std::sync::Mutex::new(Vec::<Value>::new()));
        let captured = calls.clone();
        let step = json!({"state":"active", "run_id":run, "delivered":{"as":"step"}});
        let active = json!({"state":"active", "run_id":run});
        let statuses = Arc::new(std::sync::Mutex::new(std::collections::VecDeque::from([
            Err(json!({"code":"unknown_send", "message":"not found"})),
            Ok(json!({"state":"pending", "submission_id":"still-queued"})),
            Ok(step.clone()),
        ])));
        let broca =
            crate::runtime_tests::runner::llm_runner_consumer_ephemeral_route::ScriptedBroca::new(
                Arc::new(move |_, request| {
                    captured.lock().unwrap().push(request.clone());
                    let answer = match request["method"].as_str().unwrap() {
                        "session.send" => Ok(step.clone()),
                        "run.status" => Ok(active.clone()),
                        "session.send_status" => statuses
                            .lock()
                            .unwrap()
                            .pop_front()
                            .unwrap_or_else(|| Ok(step.clone())),
                        method => panic!("unexpected Broca call {method}"),
                    };
                    Box::pin(async move { answer })
                }),
            );
        *broca.description.lock().unwrap() = serde_json::from_slice::<Value>(include_bytes!(
            "../../../../test-vectors/broca-role-describe-v1/role_describe.json"
        ))
        .unwrap();
        broca.description.lock().unwrap()["capabilities"]
            .as_array_mut()
            .unwrap()
            .extend([json!("delivery_order"), json!("send_status")]);
        let hub = Arc::clone(&rt.core_ctx.broca_run_events);
        hub.attached();
        let consumer = broca.consumer_with_store(rt.store.clone());
        consumer.set_read_events(&hub);
        rt.work.set_llm_runner_consumer_for_test(consumer);
        rt.store
            .register_inbox_test_worker_scope(id, "42424242424242424242424242424242", "broca", 1)
            .unwrap();
        rt.observe_inbox_activity_for_tests(session, false);
        let mut items = Vec::new();
        for key in ["step-one", "step-two"] {
            items.push(
                rt.store
                    .inbox_insert(
                        &InboxContext::core("parent_answer_to_worker", Attention::Wake),
                        &InboxTarget::Worker(id.clone()),
                        &Notice::new(key, Content::text("continue"), Attention::Wake),
                        &[],
                        now_ms(),
                    )
                    .unwrap()
                    .unwrap()
                    .item_id
                    .unwrap(),
            );
        }
        rt.recover_inbox_on_boot();
        rt.run_inbox_scheduler_pass().await;
        let sent = calls
            .lock()
            .unwrap()
            .iter()
            .filter(|call| call["method"] == "session.send")
            .cloned()
            .collect::<Vec<_>>();
        assert_eq!(sent.len(), 1, "two items share one send");
        let send_id = sent[0]["params"]["send_id"].as_str().unwrap();
        for item in items {
            assert_eq!(
                rt.store.inbox_get(&item).unwrap().unwrap().state,
                cortexkit_role_agent_inbox::read::ItemState::Landed
            );
        }
        if recovered {
            // A fresh consumer has no cached receipt, as after a core restart.
            let consumer = broca.consumer_with_store(rt.store.clone());
            consumer.set_read_events(&hub);
            rt.work.set_llm_runner_consumer_for_test(consumer);
        }
        for _ in 0..4 {
            let fresh = rt.store.get_task(id).unwrap().unwrap();
            rt.work.repair_mason_inbox_run_anchors(&fresh).await;
        }
        let reads = calls
            .lock()
            .unwrap()
            .iter()
            .filter(|call| call["method"] == "session.send_status")
            .cloned()
            .collect::<Vec<_>>();
        assert_eq!(
            reads.len(),
            if recovered { 3 } else { 0 },
            "recovered={recovered}"
        );
        assert!(reads
            .iter()
            .all(|call| call["params"]["send_id"] == send_id));
        if recovered {
            assert_eq!(
                hub.health()["read_calls"]["attached/inbox_anchor_repair/session.send_status"],
                3
            );
        }
        let state = parse_llm_runner_run_state(&rt.store.get_task(id).unwrap().unwrap());
        assert_eq!(state.latest_run_id.as_deref(), Some(run.as_str()));
        assert!(!state.mason_send_anchors.contains_key(send_id));
        assert!(
            state.mason_anchor_repaired_through.is_some(),
            "a proven step advances the cursor"
        );
    }
}

#[tokio::test]
async fn mason_cached_missing_contract_checks_report_before_nudging() {
    for pending in [false, true] {
        for attempts in [0, crate::finalization_contract::CONTRACT_MAX_NUDGE_ATTEMPTS] {
            let (rt, task, calls) = seed_unpolled_mason_nudge();
            let session = task.session_id.as_deref().unwrap();
            if pending {
                *rt.work.llm_runner_status_override.lock().unwrap() = Some(
                    crate::llm_runner_consumer::decode_run_status_reply_for_test(json!({
                        "state":"active", "run_id":"run-sid-Example0000000000003ec"
                    })),
                );
            }
            rt.work
                .drive_contract_stall_action(
                    rt.work_context().ports,
                    session,
                    task.owner_provider_id.as_deref().unwrap(),
                    attempts,
                    None,
                    Some("no <alfonso_background_result> block was found"),
                    Some("missing declaration"),
                    now_ms(),
                )
                .await;
            assert_eq!(prompt_or_notice_count(&rt, "contract-nudge-").unwrap(), 0);
            assert_eq!(
                rt.work.candidacy.lock().unwrap()[session].contract_nudge_attempts,
                0
            );
            assert!(
                AskStore::get_active_for_task(rt.store.as_ref(), &task.background_task_id)
                    .unwrap()
                    .is_none()
            );
            assert!(!calls
                .lock()
                .unwrap()
                .iter()
                .any(|call| call["method"] == "session.send"));
            let fresh = rt
                .store
                .get_task(&task.background_task_id)
                .unwrap()
                .unwrap();
            let state = parse_llm_runner_run_state(&fresh);
            if pending {
                assert!(state.mason_submissions.is_empty());
            } else {
                assert_eq!(
                    state.mason_submissions["run-sid-Example0000000000003ec"].report["validation"],
                    "passed"
                );
                assert!(calls
                    .lock()
                    .unwrap()
                    .iter()
                    .any(|call| call["method"] == "run.status"));
                assert!(rt.work.candidacy.lock().unwrap()[session]
                    .soft_gate_since
                    .is_none());
                assert!(
                    rt.work
                        .run_gate_eval(
                            rt.work_context().ports,
                            session,
                            task.owner_provider_id.as_deref().unwrap(),
                            CandidateReason::Idle
                        )
                        .await
                        .unwrap()
                        .unwrap()
                        .completed
                );
            }
        }
    }
}

/// Effect id of a sidekick answer that core steered into a mason's run 45 minutes
/// before that run ended with a bare-JSON report and no submit_result call.
const ENDED_RUN_SIDEKICK_STEER: &str =
    "sidekick-answer-sk_worker_00000000-0000-4000-8000-000000000116";

/// Leave that sidekick answer pending in `state` under the run that has since ended:
/// in `pending_steers` with that run's id, named by `steer_order`, with a receipt that
/// has waited on the run for 22 hours. The request holds only `conversation_key`,
/// `delivery: "steer"`, `prompt` and `send_id`, and the steer records no send point.
async fn seed_ended_run_sidekick_steer(
    rt: &ManagerRuntime,
    task: &ManagerTaskRecord,
    state: &mut crate::llm_runner_consumer::LlmRunnerRunState,
) {
    let session = task.session_id.as_deref().unwrap();
    let run = state.latest_run_id.clone().unwrap();
    state.control_terminal_run_id = Some(run.clone());
    state.pending_steers.insert(ENDED_RUN_SIDEKICK_STEER.into(), crate::llm_runner_consumer::PendingSteer {
            request: json!({
                "conversation_key":"core-session:ended-run", "delivery":"steer",
                "prompt":"<system-reminder>\n[SIDEKICK ANSWER] ended-run sidekick answer\n</system-reminder>",
                "send_id":ENDED_RUN_SIDEKICK_STEER,
            }),
            run_id: Some(run),
            ..Default::default()
        });
    state.steer_order = vec![ENDED_RUN_SIDEKICK_STEER.into()];
    record_waiting_steer_intent(
        rt,
        &task.background_task_id,
        session,
        ENDED_RUN_SIDEKICK_STEER,
    )
    .await;
    rusqlite::Connection::open(&rt.core_ctx.sqlite_path)
        .unwrap()
        .execute(
            "UPDATE effect_intent SET created_at=?2 WHERE effect_id=?1",
            rusqlite::params![ENDED_RUN_SIDEKICK_STEER, now_ms() - 22 * 60 * 60_000],
        )
        .unwrap();
}

/// A submit-tool mason whose run ended with a bare-JSON report and no submit_result
/// call, while the sidekick answer steered into that run is still pending.
async fn missing_mason_declaration_with_ended_run_steer() -> (
    Arc<ManagerRuntime>,
    ManagerTaskRecord,
    Arc<std::sync::Mutex<Vec<Value>>>,
) {
    let (rt, task, calls) = seed_unpolled_mason_nudge();
    let session = task.session_id.as_deref().unwrap();
    let now = now_ms();
    let mut state = parse_llm_runner_run_state(&task);
    let run = state.latest_run_id.clone().unwrap();
    state.mason_submit_tool = Some(true);
    state.last_control_event_at = Some(now);
    state.mason_submissions.insert(
        run.clone(),
        crate::finalization_contract::MasonSubmission {
            run_id: run.clone(),
            started_at: task.time_created,
            snapshotted_at: now - 60_000,
            report: json!({"mode":"submit_tool", "enforcement":"enforced", "validation":"absent"}),
        },
    );
    seed_ended_run_sidekick_steer(&rt, &task, &mut state).await;
    let raw = r#"{"status":"completed","commit_sha":"71b04322b545593ce84a8333d39a0e5fd0087935"}"#;
    let messages = vec![unconditional_sweep_message(
        raw,
        now - WORKER_POST_PROMPT_QUIET_MS - 1,
        true,
    )];
    rt.work
        .unconditional_completion_sweep_transcripts
        .lock()
        .unwrap()
        .insert(session.into(), messages.clone());
    *rt.work.llm_runner_status_override.lock().unwrap() = Some(
        crate::llm_runner_consumer::decode_run_status_reply_for_test(json!({
            "state":"completed", "run_id":run,
        })),
    );
    rt.store
        .set_task_substrate_run_json(
            &task.background_task_id,
            Some(&serde_json::to_string(&state).unwrap()),
            now - 22 * 60 * 60_000,
        )
        .unwrap();
    let task = rt
        .store
        .get_task(&task.background_task_id)
        .unwrap()
        .unwrap();
    assert!(
        run_declaration_block(&task, &messages).is_none(),
        "bare JSON is not a submit-tool declaration"
    );
    assert!(matches!(
        rt.work
            .check_finalization_contract(rt.work_context().ports, session, &messages)
            .await,
        ContractCheck::Failed {
            kind: "missing_contract",
            ..
        }
    ));
    (rt, task, calls)
}

#[tokio::test]
async fn mason_bare_json_gets_submit_nudge_despite_a_steer_left_in_its_ended_run() {
    // The full stall ladder (fresh gate, then the contract ladder) and its contract step alone.
    for contract_step_only in [false, true] {
        let (rt, task, calls) = missing_mason_declaration_with_ended_run_steer().await;
        let session = task.session_id.as_deref().unwrap();
        let provider = task.owner_provider_id.as_deref().unwrap();
        assert!(
            rt.work.prompt_intent_pending_or_unreadable(session),
            "ordinary prompts retain their admission fence"
        );
        let (status, _) = rt
            .work
            .llm_runner_status_snapshot_for_task(rt.work_context().ports, &task, session)
            .await
            .unwrap()
            .unwrap();
        assert!(
            status.is_idle(),
            "a steer left in an ended run must not make the worker read Active: {status:?}"
        );
        let (rt_ref, session_ref) = (&rt, session);
        let drive = move || async move {
            if contract_step_only {
                rt_ref
                    .work
                    .drive_contract_stall_action(
                        rt_ref.work_context().ports,
                        session_ref,
                        provider,
                        0,
                        None,
                        Some("stale cached reminder"),
                        Some("missing declaration"),
                        now_ms(),
                    )
                    .await;
            } else {
                rt_ref.run_stall_ladder(now_ms()).await;
            }
        };
        drive().await;
        let sends: Vec<_> = calls
            .lock()
            .unwrap()
            .iter()
            .filter(|call| call["method"] == "session.send")
            .cloned()
            .collect();
        assert_eq!(
            sends.len(),
            1,
            "missing declaration must get a reminder: {:?}",
            calls.lock().unwrap()
        );
        assert_eq!(
            sends[0]["params"]["structured_output"],
            crate::finalization_contract::MASON_RESULT_CONTRACT.send_member()
        );
        let prompt = sends[0]["params"]["prompt"].as_str().unwrap();
        assert!(prompt.contains("Call submit_result with your final declaration before you stop."));
        assert!(
            !prompt.contains("SIDEKICK ANSWER"),
            "a steer its run reports delivered is confirmed, never resent: {prompt}"
        );
        // The reminder's own send confirmed the old steer from its ended run's status.
        let settled = rt
            .store
            .get_intent(ENDED_RUN_SIDEKICK_STEER)
            .unwrap()
            .unwrap();
        assert_eq!(settled.status, EffectStatus::Completed);
        assert_eq!(
            settled.result_json.as_deref(),
            Some(r#"{"answer_delivery":"delivered","confirmation":"steer_journal"}"#)
        );
        let state = parse_llm_runner_run_state(
            &rt.store
                .get_task(&task.background_task_id)
                .unwrap()
                .unwrap(),
        );
        assert!(state.pending_steers.is_empty());
        assert_eq!(
            state
                .completed_steers
                .iter()
                .filter(|id| *id == ENDED_RUN_SIDEKICK_STEER)
                .count(),
            1
        );
        // A second pass neither resends the reminder nor settles the steer again.
        drive().await;
        assert_eq!(
            calls
                .lock()
                .unwrap()
                .iter()
                .filter(|call| call["method"] == "session.send")
                .count(),
            1
        );
        assert_eq!(
            rt.store
                .get_intent(ENDED_RUN_SIDEKICK_STEER)
                .unwrap()
                .unwrap()
                .settled_at,
            settled.settled_at
        );
        let state = parse_llm_runner_run_state(
            &rt.store
                .get_task(&task.background_task_id)
                .unwrap()
                .unwrap(),
        );
        assert_eq!(
            state
                .completed_steers
                .iter()
                .filter(|id| *id == ENDED_RUN_SIDEKICK_STEER)
                .count(),
            1
        );
        assert!(rt
            .store
            .list_task_result_declarations(&task.background_task_id)
            .unwrap()
            .is_empty());
        assert_eq!(
            rt.store
                .get_task(&task.background_task_id)
                .unwrap()
                .unwrap()
                .task_state
                .as_deref(),
            Some("running")
        );
    }
}

#[tokio::test]
async fn steer_core_is_still_delivering_keeps_a_completed_worker_active_and_unreminded() {
    // A steer replaying as the next turn, and one whose admission reply was lost, are
    // deliveries core is still making, unlike a steer left in the run that ended.
    for replaying in [true, false] {
        let (rt, task, calls) = missing_mason_declaration_with_ended_run_steer().await;
        let session = task.session_id.as_deref().unwrap();
        let mut state = parse_llm_runner_run_state(&task);
        let steer = state
            .pending_steers
            .get_mut(ENDED_RUN_SIDEKICK_STEER)
            .unwrap();
        if replaying {
            steer.replaying = true;
        } else {
            steer.run_id = None;
        }
        rt.store
            .set_task_substrate_run_json(
                &task.background_task_id,
                Some(&serde_json::to_string(&state).unwrap()),
                task.time_updated,
            )
            .unwrap();
        let task = rt
            .store
            .get_task(&task.background_task_id)
            .unwrap()
            .unwrap();
        let (status, _) = rt
            .work
            .llm_runner_status_snapshot_for_task(rt.work_context().ports, &task, session)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(status, CanonicalStatus::Active, "replaying={replaying}");
        rt.run_stall_ladder(now_ms()).await;
        assert!(
            !calls
                .lock()
                .unwrap()
                .iter()
                .any(|call| call["method"] == "session.send"),
            "replaying={replaying}: {:?}",
            calls.lock().unwrap()
        );
        assert_eq!(
            rt.store
                .get_intent(ENDED_RUN_SIDEKICK_STEER)
                .unwrap()
                .unwrap()
                .status,
            EffectStatus::WaitingOnRun
        );
    }
}

#[tokio::test]
async fn submitted_mason_with_a_steer_left_in_its_ended_run_completes_unreminded() {
    let (rt, task, calls) = seed_unpolled_mason_nudge();
    let mut state = parse_llm_runner_run_state(&task);
    seed_ended_run_sidekick_steer(&rt, &task, &mut state).await;
    rt.store
        .set_task_substrate_run_json(
            &task.background_task_id,
            Some(&serde_json::to_string(&state).unwrap()),
            task.time_updated,
        )
        .unwrap();
    // Broca's own reply for the ended run: completed, with the submitted report.
    let fixture: Value = serde_json::from_str(include_str!(
        "../../../../test-vectors/broca-mason-submission-smoke-v1/sequence.json"
    ))
    .unwrap();
    let mut reply = fixture["runs"][0]["status"].clone();
    reply["run_id"] = fixture["runs"][0]["run_id"].clone();
    *rt.work.llm_runner_status_override.lock().unwrap() =
        Some(crate::llm_runner_consumer::decode_run_status_reply_for_test(reply));
    rt.run_stall_ladder(now_ms()).await;
    rt.run_stall_ladder(now_ms()).await;
    assert!(
        !calls
            .lock()
            .unwrap()
            .iter()
            .any(|call| call["method"] == "session.send"),
        "a submitted declaration gets no reminder: {:?}",
        calls.lock().unwrap()
    );
    // The worker completes with the delivery it submitted, despite the leftover steer.
    rt.run_unconditional_completion_sweep(now_ms()).await;
    let fresh = rt
        .store
        .get_task(&task.background_task_id)
        .unwrap()
        .unwrap();
    assert_eq!(
        fresh.task_state.as_deref(),
        Some("completed"),
        "the submitted mason completes"
    );
    let declarations = rt
        .store
        .list_task_result_declarations(&task.background_task_id)
        .unwrap();
    assert_eq!(declarations.len(), 1, "{declarations:?}");
    let text = declarations[0].result_text.as_deref().unwrap_or_default();
    assert!(
        text.contains("\"declaration_source\":\"submit_tool\""),
        "{text}"
    );
    assert!(
        text.contains("0000000000000000000000000000000000000001"),
        "the declaration is the one submitted through submit_result: {text}"
    );
    assert!(!calls
        .lock()
        .unwrap()
        .iter()
        .any(|call| call["method"] == "session.send"));
    assert_eq!(prompt_or_notice_count(&rt, "contract-nudge-").unwrap(), 0);
    assert_eq!(
        prompt_or_notice_count(&rt, "undeclared-idle-finalize-").unwrap(),
        0
    );
}

#[tokio::test]
async fn missing_declaration_prompt_grace_is_bounded_without_bypassing_live_work() {
    let (rt, task, _) = missing_mason_declaration_with_ended_run_steer().await;
    let session = task.session_id.as_deref().unwrap();
    let created = rt
        .store
        .get_intent(ENDED_RUN_SIDEKICK_STEER)
        .unwrap()
        .unwrap()
        .created_at;
    for status in ["sent_pending", "outcome_unknown", "waiting_on_run"] {
        rusqlite::Connection::open(&rt.core_ctx.sqlite_path)
            .unwrap()
            .execute(
                "UPDATE effect_intent SET status=?1 WHERE effect_id=?2",
                [status, ENDED_RUN_SIDEKICK_STEER],
            )
            .unwrap();
        assert!(
            rt.work.undeclared_idle_prompt_pending_or_unreadable(
                session,
                created + WORKER_POST_PROMPT_QUIET_MS - 1
            ),
            "{status}"
        );
        assert!(
            !rt.work.undeclared_idle_prompt_pending_or_unreadable(
                session,
                created + WORKER_POST_PROMPT_QUIET_MS
            ),
            "{status}"
        );
    }
    // A steer core is replaying as the next turn is live delivery work, not an ended run's.
    let mut state = parse_llm_runner_run_state(&task);
    state
        .pending_steers
        .get_mut(ENDED_RUN_SIDEKICK_STEER)
        .unwrap()
        .replaying = true;
    rt.store
        .set_task_substrate_run_json(
            &task.background_task_id,
            Some(&serde_json::to_string(&state).unwrap()),
            now_ms(),
        )
        .unwrap();
    let fresh = rt
        .store
        .get_task(&task.background_task_id)
        .unwrap()
        .unwrap();
    assert!(matches!(
        rt.work
            .refresh_mason_nudge_contract(rt.work_context().ports, &fresh, session)
            .await,
        Some(ContractCheck::Unknown)
    ));
    let mut state = parse_llm_runner_run_state(&task);
    state.queued_send_ids.push("queued-owner-prompt".into());
    rt.store
        .set_task_substrate_run_json(
            &task.background_task_id,
            Some(&serde_json::to_string(&state).unwrap()),
            now_ms(),
        )
        .unwrap();
    assert!(
        rt.work
            .undeclared_idle_prompt_pending_or_unreadable(session, created + 22 * 60 * 60_000),
        "a durable queue is not an aged effect receipt"
    );
    let fresh = rt
        .store
        .get_task(&task.background_task_id)
        .unwrap()
        .unwrap();
    assert!(matches!(
        rt.work
            .refresh_mason_nudge_contract(rt.work_context().ports, &fresh, session)
            .await,
        Some(ContractCheck::Unknown)
    ));
}

#[tokio::test]
async fn mason_unknown_report_blocks_gate_and_stall_ladder_without_spending_budget() {
    let (rt, task, calls) = seed_unpolled_mason_nudge();
    let session = task.session_id.as_deref().unwrap();
    *rt.work.llm_runner_status_override.lock().unwrap() = Some(
        crate::llm_runner_consumer::decode_run_status_reply_for_test(json!({
            "state":"active", "run_id":"run-sid-Example0000000000003ec"
        })),
    );
    let gate = rt
        .work
        .run_gate_eval(
            rt.work_context().ports,
            session,
            task.owner_provider_id.as_deref().unwrap(),
            CandidateReason::Idle,
        )
        .await
        .unwrap()
        .unwrap();
    assert!(
        gate.blocked && !gate.completed,
        "an uncaptured report is not a fresh contract failure"
    );
    rt.work
        .worker_liveness_run_stall_ladder(rt.work_context().ports, now_ms())
        .await;
    assert_eq!(prompt_or_notice_count(&rt, "contract-nudge-").unwrap(), 0);
    assert_eq!(
        rt.work.candidacy.lock().unwrap()[session].contract_nudge_attempts,
        0
    );
    assert!(!calls
        .lock()
        .unwrap()
        .iter()
        .any(|call| call["method"] == "session.send"));
}

#[tokio::test]
async fn mason_untracked_submit_run_does_not_authorize_a_missing_declaration_nudge() {
    let (rt, task, calls) = seed_unpolled_mason_nudge();
    let session = task.session_id.as_deref().unwrap();
    let mut state = parse_llm_runner_run_state(&task);
    state.mason_run_anchors.clear();
    state.mason_send_anchors.clear();
    rt.store
        .set_task_substrate_run_json(
            &task.background_task_id,
            Some(&serde_json::to_string(&state).unwrap()),
            now_ms(),
        )
        .unwrap();
    let fresh = rt
        .store
        .get_task(&task.background_task_id)
        .unwrap()
        .unwrap();
    assert!(crate::finalization_contract::mason_submit_tool_offered(
        &fresh
    ));
    rt.work
        .drive_contract_stall_action(
            rt.work_context().ports,
            session,
            task.owner_provider_id.as_deref().unwrap(),
            0,
            None,
            Some("stale missing-block reminder"),
            None,
            now_ms(),
        )
        .await;
    assert_eq!(prompt_or_notice_count(&rt, "contract-nudge-").unwrap(), 0);
    assert!(!calls
        .lock()
        .unwrap()
        .iter()
        .any(|call| call["method"] == "session.send"));
}

#[tokio::test]
async fn mason_idle_nudges_refresh_stale_task_before_recording_or_claiming_budget() {
    let (rt, task, calls) = seed_unpolled_mason_nudge();
    let session = task.session_id.as_deref().unwrap();
    let messages = vec![unconditional_sweep_message(
        "already submitted",
        now_ms() - 60_000,
        true,
    )];
    assert!(
        !rt.work
            .maybe_nudge_undeclared_idle(
                rt.work_context().ports,
                &task,
                session,
                &messages,
                now_ms(),
                false
            )
            .await
    );
    assert!(
        !rt.work
            .mint_undeclared_idle_finalize_nudge(
                rt.work_context().ports,
                &task,
                session,
                "stale-turn",
                None
            )
            .await
    );
    assert!(
        !rt.work
            .issue_committed_idle_finalize_nudge(
                rt.work_context().ports,
                &task.background_task_id,
                session,
                task.owner_provider_id.as_deref().unwrap(),
                now_ms(),
                AssistantCheckpoint::baseline(now_ms() - 60_000, None, None)
            )
            .await
    );
    for prefix in ["undeclared-idle-finalize-", "committed-idle-finalize-"] {
        assert_eq!(prompt_or_notice_count(&rt, prefix).unwrap(), 0);
    }
    assert_eq!(
        rt.store
            .get_task(&task.background_task_id)
            .unwrap()
            .unwrap()
            .progress_json,
        task.progress_json
    );
    assert!(!calls
        .lock()
        .unwrap()
        .iter()
        .any(|call| call["method"] == "session.send"));
}

#[tokio::test]
async fn mason_recorded_nudge_catches_up_late_report_instead_of_redriving_prompt() {
    let (rt, task, calls) = seed_unpolled_mason_nudge();
    let session = task.session_id.as_deref().unwrap();
    let outcome = rt
        .store
        .record_intent(
            &RecordIntentInput {
                effect_id: "contract-nudge-already-minted".into(),
                task_id: Some(task.background_task_id.clone()),
                effect_type: "prompt_session".into(),
                target_session: Some(session.into()),
                owner_provider: task.owner_provider_id.clone().unwrap(),
                intent_epoch: 0,
                transport: Some("in_process".into()),
                payload_json: worker_nudge_payload(&task, session, "stale missing-block reminder")
                    .unwrap()
                    .to_string(),
                reconcile_deadline: None,
            },
            now_ms(),
        )
        .unwrap();
    let RecordOutcome::Armed(intent) = outcome else {
        panic!("new reminder must be armed")
    };
    rt.dispatch_recorded_intent_by_owner(&intent).await;
    assert_eq!(
        rt.store
            .get_intent(&intent.effect_id)
            .unwrap()
            .unwrap()
            .status,
        EffectStatus::Superseded
    );
    assert!(!calls
        .lock()
        .unwrap()
        .iter()
        .any(|call| call["method"] == "session.send"));
    assert!(calls
        .lock()
        .unwrap()
        .iter()
        .any(|call| call["method"] == "run.status"));
}

/// Record a contract reminder for the seeded mason as if it had been minted `age_ms` ago.
fn record_aged_contract_nudge(
    rt: &ManagerRuntime,
    task: &ManagerTaskRecord,
    effect_id: &str,
    age_ms: i64,
) -> EffectIntent {
    let session = task.session_id.as_deref().unwrap();
    let outcome = rt
        .store
        .record_intent(
            &RecordIntentInput {
                effect_id: effect_id.into(),
                task_id: Some(task.background_task_id.clone()),
                effect_type: "prompt_session".into(),
                target_session: Some(session.into()),
                owner_provider: task.owner_provider_id.clone().unwrap(),
                intent_epoch: 0,
                transport: Some("in_process".into()),
                payload_json: worker_nudge_payload(task, session, "stale missing-block reminder")
                    .unwrap()
                    .to_string(),
                reconcile_deadline: None,
            },
            now_ms() - age_ms,
        )
        .unwrap();
    let RecordOutcome::Armed(intent) = outcome else {
        panic!("new reminder must be armed")
    };
    intent
}

#[tokio::test]
async fn reconcile_settles_a_contract_nudge_recorded_after_its_worker_finished_without_sending() {
    let (rt, task, calls) = seed_unpolled_mason_nudge();
    // The worker finished first; its terminal transition settled nothing because the
    // reminder did not exist yet. Write the state directly so that settle does not run.
    rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap().execute(
            "UPDATE manager_task SET task_state='completed', status_snapshot='completed' WHERE background_task_id=?1",
            [&task.background_task_id],
        ).unwrap();
    let intent = record_aged_contract_nudge(&rt, &task, "contract-nudge-after-finish", 15 * 60_000);
    assert_eq!(intent.status, EffectStatus::SentPending);
    // Broca still reports a run. Without the finished-task sweep, the reminder hold would
    // read the report as unknown and keep the row open with no send and no attempt spent,
    // so only the sweep can settle it here.
    *rt.work.llm_runner_status_override.lock().unwrap() = Some(
        crate::llm_runner_consumer::decode_run_status_reply_for_test(json!({
            "state":"active", "run_id":"run-sid-Example0000000000003ec"
        })),
    );
    rt.run_reconcile_tick().await;
    let settled = rt.store.get_intent(&intent.effect_id).unwrap().unwrap();
    assert_eq!(settled.status, EffectStatus::Superseded, "{settled:?}");
    assert_eq!(
        settled.terminal_reason.as_deref(),
        Some("task_terminal:completed")
    );
    assert!(settled.settled_at.is_some());
    assert!(
        !calls
            .lock()
            .unwrap()
            .iter()
            .any(|call| call["method"] == "session.send"),
        "{:?}",
        calls.lock().unwrap()
    );
    assert!(rt
        .store
        .list_unsettled_critical_intents()
        .unwrap()
        .iter()
        .all(|row| row.effect_id != intent.effect_id));
}

#[tokio::test]
async fn the_finished_task_sweep_leaves_a_live_workers_reminder_and_its_health_count_alone() {
    let (rt, task, _) = seed_unpolled_mason_nudge();
    let intent = record_aged_contract_nudge(&rt, &task, "contract-nudge-live-worker", 15 * 60_000);
    let now = now_ms();
    assert_eq!(
        rt.store
            .settle_moot_intents_for_terminal_tasks(now, now)
            .unwrap(),
        0
    );
    let open = rt.store.get_intent(&intent.effect_id).unwrap().unwrap();
    assert_eq!(open.status, EffectStatus::SentPending);
    assert_eq!(open.terminal_reason, None);
    assert!(
        rt.store
            .list_unsettled_critical_intents()
            .unwrap()
            .iter()
            .any(|row| row.effect_id == intent.effect_id),
        "a reminder stuck on a live worker still counts toward delivery-backlog health"
    );
}

#[tokio::test]
async fn mason_submission_status_reaches_finalization_delivery_and_work_show_without_text() {
    let rt = runtime();
    let task_id = "bg_mason_submission";
    let session_id = "ses_mason_submission";
    seed_unconditional_completion_sweep_task_created_at(
        &rt, task_id, session_id, "running", 1000, None, None, 1000,
    );
    let submitted = crate::finalization_contract::submitted_mason_task(
        "passed",
        json!({
            "status": "completed", "changed_files": [], "verified": ["one check"], "notes": ["tool delivery"],
        }),
    );
    let mut state = parse_llm_runner_run_state(&submitted);
    let report = state.mason_submissions.remove("run-mason").unwrap().report;
    rt.store
        .set_task_substrate_run_json(task_id, Some(&serde_json::to_string(&state).unwrap()), 1001)
        .unwrap();
    *rt.work.llm_runner_status_override.lock().unwrap() = Some(
        crate::llm_runner_consumer::decode_run_status_reply_for_test(json!({
            "state": "completed", "run_id": "run-mason", "structured_output": report,
        })),
    );
    let task = rt.store.get_task(task_id).unwrap().unwrap();
    rt.work
        .llm_runner_status_snapshot_for_task(rt.work_context().ports, &task, session_id)
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(
        rt.work
            .check_finalization_contract(rt.work_context().ports, session_id, &[])
            .await,
        ContractCheck::Satisfied
    ));
    let fresh = rt.store.get_task(task_id).unwrap().unwrap();
    assert!(run_declaration_block(&fresh, &[]).is_some());
    let delivery = rt
        .work
        .task_completion_result_text(&task, &[], 1000)
        .unwrap();
    let header = crate::delivery::work_surface_delivery_header(Some(&delivery));
    assert_eq!(header["declarationSource"], "submit_tool");
    assert_eq!(header["acceptanceSummary"], json!(["tool delivery"]));
}

fn stored_mason_delivery_fixture(
    later_nudge: bool,
    sweep: bool,
) -> (Arc<ManagerRuntime>, String, String, i64) {
    let rt = runtime();
    let now = now_ms();
    let task_id = "bg_stored_mason_delivery".to_string();
    let session = "broca:stored-mason-delivery".to_string();
    let created = now - 900_000;
    let started = created + 3_000;
    let row = rt
        .store
        .record_task(
            &RecordTaskInput {
                background_task_id: task_id.clone(),
                agent: Some("mason".into()),
                substrate: Some("broca".into()),
                task_state: Some("running".into()),
                status_snapshot: "running".into(),
                owner_provider_id: Some(BROCA_SUBSTRATE_OWNER.into()),
                parent_directory: Some(rt.core_ctx.project_root.to_string_lossy().into_owned()),
                ..Default::default()
            },
            created,
        )
        .unwrap();
    rt.store
        .set_task_session(&task_id, &session, row.row_version, started)
        .unwrap();
    let task = rt.store.get_task(&task_id).unwrap().unwrap();
    rt.store
        .update_task_state(
            &task_id,
            &TaskStateUpdate {
                started_at: Some(started),
                ..Default::default()
            },
            task.row_version,
            started,
        )
        .unwrap();
    let submitted = crate::finalization_contract::submitted_mason_task(
        "passed",
        json!({
            "status":"completed", "changed_files":[], "notes":["original submitted delivery"],
        }),
    );
    let mut state = parse_llm_runner_run_state(&submitted);
    // The first admission can predate started_at; its durable first-start marker
    // proves that the saved report belongs to this attempt, not a revived one.
    state.mason_initial_run_id = Some("run-mason".into());
    state.mason_initial_started_at = Some(started);
    state.mason_submit_tool = Some(true);
    state.mason_run_anchors.insert("run-mason".into(), created);
    let submission = state.mason_submissions.get_mut("run-mason").unwrap();
    submission.started_at = created;
    submission.snapshotted_at = started + 60_000;
    let run = if later_nudge {
        "run-owner-nudge"
    } else {
        "run-mason"
    };
    if later_nudge {
        state.latest_run_id = Some(run.into());
        state
            .mason_run_anchors
            .insert(run.into(), started + 120_000);
        state.mason_submissions.insert(run.into(), crate::finalization_contract::MasonSubmission {
                run_id: run.into(), started_at: started + 120_000, snapshotted_at: started + 180_000,
                report: json!({"mode":"submit_tool", "enforcement":"enforced", "validation":"absent"}),
            });
    }
    state.active_run_id = if sweep { None } else { Some(run.into()) };
    // Isolate the stale-row sweep from report polling and the terminal backstop.
    // Recovery tests instead leave the missing-control-event probe due.
    if sweep {
        state.last_control_event_at = Some(now);
        state.mason_report_retries.insert(
            run.into(),
            crate::finalization_contract::MasonReportRetry {
                started_at: started,
                last_attempt_at: now,
                ..Default::default()
            },
        );
    }
    rt.store
        .set_task_substrate_run_json(
            &task_id,
            Some(&serde_json::to_string(&state).unwrap()),
            now - 600_000,
        )
        .unwrap();
    rt.work
        .unconditional_completion_sweep_transcripts
        .lock()
        .unwrap()
        .insert(session.clone(), vec![]);
    *rt.work.llm_runner_status_override.lock().unwrap() = Some(
        crate::llm_runner_consumer::decode_run_status_reply_for_test(json!({
            "state":"completed", "run_id":run,
        })),
    );
    let broca =
        crate::runtime_tests::runner::llm_runner_consumer_ephemeral_route::ScriptedBroca::new(
            Arc::new(|_, request| {
                Box::pin(async move {
                    panic!("stored submissions must not need another RPC: {request}")
                })
            }),
        );
    rt.work.set_llm_runner_consumer_for_test(broca.consumer());
    *rt.work.dispatch_outcome_override.lock().unwrap() = Some(DispatchOutcome::Result {
        result_json: "{}".into(),
    });
    (rt, task_id, session, now)
}

fn assert_stored_mason_delivery(rt: &ManagerRuntime, task_id: &str) {
    let task = rt.store.get_task(task_id).unwrap().unwrap();
    assert_eq!(task.task_state.as_deref(), Some("completed"));
    let declarations = rt.store.list_task_result_declarations(task_id).unwrap();
    assert_eq!(declarations.len(), 1);
    let header =
        crate::delivery::work_surface_delivery_header(declarations[0].result_text.as_deref());
    assert_eq!(header["declarationSource"], "submit_tool");
    assert_eq!(
        header["acceptanceSummary"],
        json!(["original submitted delivery"])
    );
}

async fn contract_runner_completed_delivery(live_event: bool, wrong_commit: bool) {
    let task_id = "bg_contract_delivery";
    let (rt, repo) = completed_undeclared_task_fixture(task_id);
    register_parent_heads(&rt);
    let session = format!("ses_{task_id}");
    let head = Command::new("git")
        .arg("-C")
        .arg(&repo)
        .args(["rev-parse", "HEAD"])
        .output()
        .unwrap();
    assert!(head.status.success());
    let head = String::from_utf8(head.stdout).unwrap().trim().to_string();
    rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap().execute(
            "UPDATE manager_task SET agent='mason',substrate='thalamus-opencode',owner_provider_id=?2,parent_session_id='ses_parent',parent_provider_id='prov-unconditional-sweep' WHERE background_task_id=?1",
            rusqlite::params![task_id, BROCA_SUBSTRATE_OWNER],
        ).unwrap();
    let submitted = crate::finalization_contract::submitted_mason_task(
        "passed",
        json!({
            "status":"completed", "changed_files":["README.md"],
            "commit_sha":if wrong_commit { "0000000000000000000000000000000000000000" } else { &head },
            "notes":["contract runner delivery"],
        }),
    );
    let mut state = parse_llm_runner_run_state(&submitted);
    let mut report = state.mason_submissions.remove("run-mason").unwrap().report;
    report["enforcement"] = json!("best_effort");
    report["reason"] = json!("host_unsupported");
    state.active_run_id = Some("run-mason".into());
    rt.store
        .set_task_substrate_run_json(task_id, Some(&serde_json::to_string(&state).unwrap()), 1000)
        .unwrap();
    let runner =
        crate::runtime_tests::runner::llm_runner_consumer_ephemeral_route::ScriptedBroca::new(
            Arc::new(move |_, request| {
                let report = report.clone();
                Box::pin(async move {
                    match request["method"].as_str().unwrap() {
                        "run.status" => {
                            assert!(
                                request["params"] == json!({"run_id":"run-mason"})
                                    || request["params"] == json!({})
                            );
                            Ok(
                                json!({"state":"completed", "run_id":"run-mason", "structured_output":report}),
                            )
                        }
                        "session.read" => {
                            assert_eq!(
                                request["params"],
                                json!({"from_ordinal":0,"limit":500,"max_bytes":2097152})
                            );
                            Ok(
                                json!({"history_version":1,"incarnation":"contract-record","messages":[{"ordinal":21,"mid":"post-terminal","role":"assistant","written_at":2000,
                            "message":{"role":"assistant","content":[]}}]}),
                            )
                        }
                        method => {
                            panic!("completion used a non-contract operation: {method}: {request}")
                        }
                    }
                })
            }),
        );
    let description: Value = serde_json::from_slice(include_bytes!("../../../prefrontal-core-module/src/llm_runner_consumer/fixtures/thalamus-role-describe.json")).unwrap();
    let mut description = description["result"].clone();
    description["capabilities"]
        .as_array_mut()
        .unwrap()
        .push(json!("structured_output"));
    *runner.description.lock().unwrap() = description;
    rt.work
        .set_llm_runner_consumer_for_test(runner.consumer_for_runner(
            rt.store.clone(),
            crate::llm_runner_consumer::THALAMUS_MODULE_ID,
        ));
    *rt.work.dispatch_outcome_override.lock().unwrap() = Some(DispatchOutcome::Result {
        result_json: "{}".into(),
    });
    if live_event {
        let event = crate::llm_runner_consumer::parse_subscription_event(
            &session,
            &serde_json::to_vec(&json!({
                "kind":"control", "cursor":{"wal_seq":20,"sub_index":0},
                "event":{"type":"run_finished","run_id":"run-mason","reason":"completed"},
            }))
            .unwrap(),
            false,
        )
        .unwrap();
        assert_eq!(
            event.run_observation,
            Some(prefrontal_core::harness::HarnessRunObservation::Completed)
        );
        crate::subscription_hub::ingest_subscription_control(rt.as_ref(), &session, event).await;
        let open = crate::llm_runner_consumer::parse_subscription_event(
            &session,
            &serde_json::to_vec(&json!({
                "kind":"control", "cursor":{"wal_seq":21,"sub_index":0},
                "event":{"type":"message_started","mid":"post-terminal"},
            }))
            .unwrap(),
            false,
        )
        .unwrap();
        crate::subscription_hub::ingest_subscription_control(rt.as_ref(), &session, open).await;
        assert_eq!(
            parse_llm_runner_run_state(&rt.store.get_task(task_id).unwrap().unwrap())
                .control_terminal_run_id
                .as_deref(),
            Some("run-mason")
        );
    }
    let task = rt.store.get_task(task_id).unwrap().unwrap();
    let completed = if live_event {
        rt.work
            .run_gate_eval(
                rt.work_context().ports,
                &session,
                BROCA_SUBSTRATE_OWNER,
                CandidateReason::Idle,
            )
            .await
            .unwrap()
            .unwrap()
            .completed
    } else {
        rt.work
            .worker_liveness_recover_broca_terminal(
                rt.work_context().ports,
                &task,
                now_ms() + 300_000,
            )
            .await
    };
    assert_eq!(completed, !wrong_commit);
    let task = rt.store.get_task(task_id).unwrap().unwrap();
    assert_eq!(
        task.task_state.as_deref(),
        Some(if wrong_commit { "running" } else { "completed" })
    );
    let declarations = rt.store.list_task_result_declarations(task_id).unwrap();
    assert_eq!(declarations.len(), usize::from(!wrong_commit));
    let (_, notify_id) = run_scoped_finalization_ids(&task);
    assert_eq!(
        completion_notice(&rt, &notify_id).unwrap().is_some(),
        !wrong_commit
    );
    if !wrong_commit {
        let header =
            crate::delivery::work_surface_delivery_header(declarations[0].result_text.as_deref());
        assert_eq!(header["declarationSource"], "submit_tool");
        assert!(
            !rt.work
                .worker_liveness_recover_broca_terminal(
                    rt.work_context().ports,
                    &task,
                    now_ms() + 600_000
                )
                .await
        );
    }
    assert!(runner.calls.lock().unwrap().iter().all(|(target, _, _)| matches!(target,
            subc_protocol::RouteTarget::ManagementSurface { module_id } if module_id == crate::llm_runner_consumer::THALAMUS_MODULE_ID)));
}

#[tokio::test]
async fn contract_runner_completed_submission_finalizes_after_live_run_end() {
    contract_runner_completed_delivery(true, false).await;
}

#[tokio::test]
async fn contract_runner_completed_submission_recovers_a_missed_run_end() {
    contract_runner_completed_delivery(false, false).await;
}

#[tokio::test]
async fn contract_runner_completed_submission_still_checks_the_commit() {
    contract_runner_completed_delivery(false, true).await;
}

#[tokio::test]
async fn task_lifecycle_contract_terminal_boundary_ignores_late_events_until_new_run_starts() {
    let rt = runtime();
    let task_id = "bg_contract_boundary";
    let task = rt
        .store
        .record_task(
            &RecordTaskInput {
                background_task_id: task_id.into(),
                agent: Some("mason".into()),
                substrate: Some("thalamus-opencode".into()),
                task_state: Some("running".into()),
                status_snapshot: "running".into(),
                ..Default::default()
            },
            1000,
        )
        .unwrap();
    rt.store
        .set_task_session(task_id, task_id, task.row_version, 1000)
        .unwrap();
    let mut state =
        parse_llm_runner_run_state(&crate::finalization_contract::submitted_mason_task(
            "passed",
            json!({"status":"completed"}),
        ));
    state.control_terminal_run_id = Some("run-mason".into());
    state.last_control_event_at = Some(1100);
    let before = serde_json::to_string(&state).unwrap();
    rt.store
        .set_task_substrate_run_json(task_id, Some(&before), 1100)
        .unwrap();
    for frame in [
        json!({"kind":"control","event":{"type":"message_started","mid":"post-terminal"}}),
        json!({"kind":"control","unit":{"type":"run_started","run_id":"run-mason"}}),
        json!({"kind":"control","unit":{"type":"error","run_id":"run-mason","state":"error","error":{"message":"late error"}}}),
    ] {
        let event = crate::llm_runner_consumer::parse_subscription_event(
            task_id,
            &serde_json::to_vec(&frame).unwrap(),
            false,
        )
        .unwrap();
        assert!(
            !rt.work
                .task_lifecycle_reconcile_broca_run(rt.work_context().ports, task_id, &event)
                .await
        );
        // The control clock is stored beside the run record and merged back on
        // read, so compare the state, not the key order of its JSON text.
        let stored: Value = serde_json::from_str(
            rt.store
                .get_task(task_id)
                .unwrap()
                .unwrap()
                .substrate_run_json
                .as_deref()
                .unwrap(),
        )
        .unwrap();
        assert_eq!(stored, serde_json::from_str::<Value>(&before).unwrap());
    }
    let started = crate::llm_runner_consumer::parse_subscription_event(
        task_id,
        &serde_json::to_vec(&json!({
            "kind":"control","event":{"type":"run_started","run_id":"run-new"},
        }))
        .unwrap(),
        false,
    )
    .unwrap();
    assert!(
        rt.work
            .task_lifecycle_reconcile_broca_run(rt.work_context().ports, task_id, &started)
            .await
    );
    let state = parse_llm_runner_run_state(&rt.store.get_task(task_id).unwrap().unwrap());
    assert_eq!(state.active_run_id.as_deref(), Some("run-new"));
    assert_eq!(state.control_terminal_run_id, None);
}

#[tokio::test]
async fn mason_stored_submission_missing_control_recovers() {
    let (rt, id, _, now) = stored_mason_delivery_fixture(false, false);
    let task = rt.store.get_task(&id).unwrap().unwrap();
    assert!(
        rt.work
            .worker_liveness_recover_broca_terminal(rt.work_context().ports, &task, now)
            .await
    );
    assert_stored_mason_delivery(&rt, &id);
    assert!(
        !rt.work
            .worker_liveness_recover_broca_terminal(rt.work_context().ports, &task, now + 300_000)
            .await
    );
}

#[tokio::test]
async fn mason_stored_submission_missing_control_sweeps() {
    let (rt, id, _, now) = stored_mason_delivery_fixture(false, true);
    assert_eq!(rt.run_unconditional_completion_sweep(now).await, 1);
    assert_eq!(
        rt.work
            .pause_ingress_probe
            .status_reads
            .load(Ordering::SeqCst),
        0,
        "the stale-row sweep, not a status recovery, must complete"
    );
    assert_stored_mason_delivery(&rt, &id);
    assert_eq!(
        rt.run_unconditional_completion_sweep(now + 300_000).await,
        0
    );
}

#[tokio::test]
async fn stored_mason_submission_gate_decodes_the_run_at_most_twice_before_claim() {
    let (rt, id, session, _) = stored_mason_delivery_fixture(false, true);
    let mut candidate =
        SessionCandidacy::new(now_ms() - 900_000, BROCA_SUBSTRATE_OWNER.into(), None);
    candidate.last_status = CanonicalStatus::Idle;
    rt.work
        .candidacy
        .lock()
        .unwrap()
        .insert(session.clone(), candidate);
    let broca =
        crate::runtime_tests::runner::llm_runner_consumer_ephemeral_route::ScriptedBroca::new(
            Arc::new(|_, request| {
                Box::pin(async move {
                    assert_eq!(request["method"], "session.read");
                    Ok(json!({"history_version": 1, "incarnation": "gate-read", "messages": []}))
                })
            }),
        );
    rt.work.set_llm_runner_consumer_for_test(broca.consumer());
    let decodes = || {
        prefrontal_base::task_lifecycle::RUN_STATE_PARSES.with(std::cell::Cell::get)
            + prefrontal_base::work_run_state::WORK_RUN_STATE_PARSES.with(std::cell::Cell::get)
    };
    let before = decodes();
    // Include the claim's fresh read, but not abort dispatch after terminalization.
    *rt.work.completion_claim_hook.lock().unwrap() = Some(Box::new(move || {
        let gate_decodes = decodes() - before;
        assert!(
            (1..=2).contains(&gate_decodes),
            "the cold gate decoded the run {gate_decodes} times before the claim"
        );
    }));
    let gate = rt
        .work
        .run_gate_eval(
            rt.work_context().ports,
            &session,
            BROCA_SUBSTRATE_OWNER,
            CandidateReason::Idle,
        )
        .await
        .unwrap()
        .unwrap();
    assert!(gate.completed);
    assert!(rt.work.completion_claim_hook.lock().unwrap().is_none());
    assert_stored_mason_delivery(&rt, &id);
}

#[tokio::test]
async fn mason_report_recovery_skips_live_control_then_backs_off_active_status() {
    let rt = runtime();
    let now = now_ms();
    let task_id = "bg_active_mason_report";
    let started = now - 600_000;
    let row = rt
        .store
        .record_task(
            &RecordTaskInput {
                background_task_id: task_id.into(),
                agent: Some("mason".into()),
                substrate: Some("broca".into()),
                task_state: Some("running".into()),
                status_snapshot: "running".into(),
                owner_provider_id: Some(BROCA_SUBSTRATE_OWNER.into()),
                parent_directory: Some(rt.core_ctx.project_root.to_string_lossy().into_owned()),
                ..Default::default()
            },
            started,
        )
        .unwrap();
    rt.store
        .set_task_session(
            task_id,
            "broca:active-mason-report",
            row.row_version,
            started,
        )
        .unwrap();
    let task = rt.store.get_task(task_id).unwrap().unwrap();
    rt.store
        .update_task_state(
            task_id,
            &TaskStateUpdate {
                started_at: Some(started),
                ..Default::default()
            },
            task.row_version,
            started,
        )
        .unwrap();
    let run = "run-live";
    let mut run_state = json!({
        "active_run_id": run, "latest_run_id": run,
        "mason_submit_tool": true, "mason_run_anchors": {"run-live": started}, "last_control_event_at": now,
    });
    rt.store
        .set_task_substrate_run_json(task_id, Some(&run_state.to_string()), started)
        .unwrap();
    let (_, mut retry) = rt.store.mason_report_retry(task_id, run).unwrap().unwrap();
    retry.last_attempt_at = now - 60_000;
    rt.store
        .set_mason_report_retry(task_id, run, started, &retry, retry.last_attempt_at)
        .unwrap();
    *rt.work.llm_runner_status_override.lock().unwrap() = Some(
        crate::llm_runner_consumer::decode_run_status_reply_for_test(
            json!({"state": "active", "run_id": run}),
        ),
    );
    let writes = prefrontal_base::llm_runner_consumer::llm_runner_service::mason_report_snapshot_writes_on_this_thread;
    let reads = prefrontal_base::llm_runner_consumer::llm_runner_service::mason_report_snapshot_reads_on_this_thread;
    let retry_writes = || {
        prefrontal_base::worker_liveness::worker_liveness_service_recovery::MASON_REPORT_RETRY_WRITES.with(std::cell::Cell::get)
    };
    let (before_reads, before_writes, before_retry_writes) = (reads(), writes(), retry_writes());
    let conn = rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap();
    let retry_updated = || {
        conn.query_row("SELECT time_updated FROM manager_task_mason_report_retry WHERE background_task_id=?1 AND run_id=?2", [task_id, run], |r| r.get::<_, i64>(0)).unwrap()
    };
    for i in 0..10 {
        rt.work
            .worker_liveness_recover_mason_reports(rt.work_context().ports, now + i * 30_000)
            .await;
    }
    assert_eq!(
        reads() - before_reads,
        0,
        "fresh control supplies liveness without status polling"
    );
    assert_eq!(retry_updated(), retry.last_attempt_at);
    assert_eq!(retry_writes() - before_retry_writes, 0);

    let silent = now + crate::llm_runner_consumer::TERMINAL_BACKSTOP_SILENCE_MS;
    rt.work
        .worker_liveness_recover_mason_reports(rt.work_context().ports, silent)
        .await;
    assert_eq!(reads() - before_reads, 1, "control silence permits a probe");
    assert_eq!(
        retry_writes() - before_retry_writes,
        1,
        "an active result needs only one retry write"
    );
    assert_eq!(
        writes() - before_writes,
        0,
        "an active run needs no run-document write"
    );
    assert_eq!(retry_updated(), silent);
    rt.work
        .worker_liveness_recover_mason_reports(rt.work_context().ports, silent + 30_000)
        .await;
    assert_eq!(
        reads() - before_reads,
        1,
        "an active status backs off past the next drains pass"
    );
    assert_eq!(retry_updated(), silent);

    // Model the run state just after the terminal control frame, before report capture.
    run_state["active_run_id"] = Value::Null;
    run_state["control_terminal_run_id"] = json!(run);
    run_state["last_control_event_at"] = json!(silent + 31_000);
    rt.store
        .set_task_substrate_run_json(task_id, Some(&run_state.to_string()), silent + 31_000)
        .unwrap();
    *rt.work.llm_runner_status_override.lock().unwrap() = Some(
        crate::llm_runner_consumer::decode_run_status_reply_for_test(json!({
            "state": "completed", "run_id": run,
            "structured_output": {"mode":"submit_tool", "enforcement":"enforced", "validation":"absent"},
        })),
    );
    rt.work
        .worker_liveness_recover_mason_reports(rt.work_context().ports, silent + 60_000)
        .await;
    assert!(
        reads() - before_reads >= 2,
        "terminal control supersedes the active back-off"
    );
    let task = rt.store.get_task(task_id).unwrap().unwrap();
    let state = parse_llm_runner_run_state(&task);
    assert!(crate::finalization_contract::mason_report_captured(
        &task, &state, run
    ));
}

#[tokio::test(start_paused = true)]
async fn control_frames_inside_a_running_step_write_only_the_run_overlay() {
    let rt = runtime();
    let now = now_ms();
    let task_id = "bg_control_overlay";
    let session = "broca:control-overlay";
    let row = rt
        .store
        .record_task(
            &RecordTaskInput {
                background_task_id: task_id.into(),
                substrate: Some("broca".into()),
                task_state: Some("running".into()),
                status_snapshot: "running".into(),
                owner_provider_id: Some(BROCA_SUBSTRATE_OWNER.into()),
                parent_directory: Some(rt.core_ctx.project_root.to_string_lossy().into_owned()),
                ..Default::default()
            },
            now,
        )
        .unwrap();
    rt.store
        .set_task_session(task_id, session, row.row_version, now)
        .unwrap();
    let sends: serde_json::Map<String, Value> = (0..8)
        .map(|i| {
            (
                format!("send-{i}"),
                json!({"send_id": format!("send-{i}"), "request": {"prompt": "p".repeat(4_000)}}),
            )
        })
        .collect();
    rt.store
        .set_task_substrate_run_json(
            task_id,
            Some(
                &json!({
                    "active_run_id": "run-live", "latest_run_id": "run-live",
                    "run_sends": {"run-live": sends["send-0"].clone()}, "send_requests": sends,
                })
                .to_string(),
            ),
            now,
        )
        .unwrap();
    let full = prefrontal_base::task_lifecycle::work_service_session_events::full_run_writes_on_this_thread;
    let before = full();
    for result in 0..5 {
        let event = crate::llm_runner_consumer::LlmRunnerSubscriptionEvent {
            run_start: false,
            tool_result_id: Some(format!("result-{result}")),
            session_refresh_failed: None,
            tool_changed: None,
            cursor: None,
            events: vec![],
            run_started: None,
            run_observation: None,
            run_outcome: None,
            run_usage: None,
            run_id: Some("run-live".into()),
            display: None,
            display_flush: false,
            status_changed: false,
            step_started: false,
        };
        assert!(
            rt.work
                .task_lifecycle_reconcile_broca_run(rt.work_context().ports, session, &event)
                .await
        );
    }
    assert_eq!(
        full() - before,
        0,
        "tool results inside a running step write only the overlay"
    );
    tokio::time::advance(std::time::Duration::from_secs(5)).await;
    tokio::task::yield_now().await;
    let state = parse_llm_runner_run_state(&rt.store.get_task(task_id).unwrap().unwrap());
    assert_eq!(state.control_tool_results.len(), 5, "{state:?}");
    assert_eq!(state.control_tool_run_id.as_deref(), Some("run-live"));
    assert!(state.last_control_event_at.is_some_and(|at| at >= now));
    assert_eq!(
        state.send_requests.len(),
        8,
        "the stored run keeps its sends"
    );
    let started = crate::llm_runner_consumer::parse_subscription_event(
        session,
        &serde_json::to_vec(&json!({
            "kind":"control","event":{"type":"run_started","run_id":"run-new"},
        }))
        .unwrap(),
        false,
    )
    .unwrap();
    assert!(
        rt.work
            .task_lifecycle_reconcile_broca_run(rt.work_context().ports, session, &started)
            .await
    );
    assert_eq!(
        full() - before,
        1,
        "a frame that switches the run writes the whole run"
    );
    let state = parse_llm_runner_run_state(&rt.store.get_task(task_id).unwrap().unwrap());
    assert_eq!(state.active_run_id.as_deref(), Some("run-new"));
    assert!(state.last_account_admission_at.is_some());
}

#[tokio::test]
async fn unconfirmed_first_send_sweep_fails_and_notifies_owner() {
    for unknown in [false, true] {
        let rt = runtime();
        let started = now_ms();
        let task_id = "bg_unconfirmed_first_send";
        let session = "broca:unconfirmed-first-send";
        let send_id = format!("initial-prompt-{task_id}");
        let task = rt
            .store
            .record_task(
                &RecordTaskInput {
                    background_task_id: task_id.into(),
                    parent_session_id: Some("ses_parent".into()),
                    agent: Some("mason".into()),
                    substrate: Some("broca".into()),
                    task_state: Some("running".into()),
                    status_snapshot: "running".into(),
                    owner_provider_id: Some(BROCA_SUBSTRATE_OWNER.into()),
                    parent_provider_id: Some("prov-unconditional-sweep".into()),
                    ..Default::default()
                },
                started,
            )
            .unwrap();
        rt.store
            .set_task_session(task_id, session, task.row_version, started)
            .unwrap();
        // A readiness deferral can precede an ambiguous first-send receipt. Neither
        // a queued send nor an unknown receipt proves Broca loaded the planned tools.
        crate::llm_runner_consumer::call_failure_log::initial_prompt_failure(
            &rt.store,
            task_id,
            "worktree_not_ready",
            false,
            8694,
            "worktree readiness/hydration is in progress",
        );
        let state = json!({
            "plan": {"identity":"plan", "composition_digest":"digest", "send_id":send_id},
            "mason_initial_send_id":send_id, "mason_send_anchors":{send_id.clone():started},
            "queued_send_ids":[send_id], "send_deliveries":{send_id.clone():"queue"},
            "unknown_send_ids":if unknown { vec![send_id.clone()] } else { vec![] },
        });
        // Recent manager writes must not postpone the launch deadline.
        rt.store
            .set_task_substrate_run_json(task_id, Some(&state.to_string()), started + 299_999)
            .unwrap();
        register_parent_heads(&rt);
        *rt.work.dispatch_outcome_override.lock().unwrap() = Some(DispatchOutcome::Result {
            result_json: "{}".into(),
        });
        let broca =
            crate::runtime_tests::runner::llm_runner_consumer_ephemeral_route::ScriptedBroca::new(
                Arc::new(|_, request| {
                    Box::pin(async move {
                        match request["method"].as_str() {
                        Some("session.retract") => Ok(json!("retracted")),
                        _ => panic!("a runless launch must not need a transcript or status RPC: {request}"),
                    }
                    })
                }),
            );
        rt.work.set_llm_runner_consumer_for_test(broca.consumer());
        rt.run_unconditional_completion_sweep(started + 299_999)
            .await;
        let task = rt.store.get_task(task_id).unwrap().unwrap();
        assert_eq!(task.task_state.as_deref(), Some("running"));
        let (abort_id, notify_id) = run_scoped_finalization_ids(&task);
        assert!(completion_notice(&rt, &notify_id).unwrap().is_none());

        rt.run_unconditional_completion_sweep(started + 300_000)
            .await;
        let failed = rt.store.get_task(task_id).unwrap().unwrap();
        assert_eq!(
            failed.task_state.as_deref(),
            Some("error"),
            "unknown={unknown}"
        );
        assert_eq!(
            failed.terminal_reason.as_deref(),
            Some("plan_baseline_unconfirmed")
        );
        assert!(failed
            .last_error
            .as_deref()
            .unwrap()
            .contains("plan_baseline_unconfirmed"));
        assert!(failed
            .progress_json
            .as_deref()
            .unwrap()
            .contains("worktree_not_ready"));
        assert!(
            rt.store.get_intent(&abort_id).unwrap().is_some(),
            "the bound session is stopped"
        );
        let notice = completion_notice(&rt, &notify_id)
            .unwrap()
            .expect("the owner's failure notice");
        assert!(
            notice.payload_json.contains("plan_baseline_unconfirmed"),
            "{}",
            notice.payload_json
        );
        assert_eq!(notice.target_session.as_deref(), Some("ses_parent"));
        rt.run_unconditional_completion_sweep(started + 600_000)
            .await;
        let counts: (i64, i64) = rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap().query_row(
                "SELECT (SELECT COUNT(*) FROM inbox_item WHERE family='worker_completion' AND json_extract(source_json,'$.task_id')=?1),
                        (SELECT COUNT(*) FROM effect_intent WHERE task_id=?1 AND effect_type='notify_parent')",
                [task_id], |row| Ok((row.get(0)?, row.get(1)?)),
            ).unwrap();
        assert_eq!(
            counts,
            (1, 0),
            "the owner gets one inbox failure notice and no legacy duplicate"
        );
    }
}

/// A running Broca Mason whose planned first send went out through the real executor
/// and lost its reply: `session.send` ended with its outcome unknown. Returns the
/// runtime, the launch time, the first send's id and a baseline matching its plan.
async fn unknown_outcome_first_send(
    task_id: &str,
    broca: &Arc<crate::llm_runner_consumer::first_send_probe::test_broca::FirstSendBroca>,
) -> (Arc<ManagerRuntime>, i64, String, Value) {
    let (rt, started, send_id, baseline, outcome) =
        dispatch_first_send_for_probe(task_id, broca).await;
    assert_eq!(outcome, DispatchOutcome::OutcomeUnknown);
    let task = rt.store.get_task(task_id).unwrap().unwrap();
    assert!(
        crate::llm_runner_consumer::mason_plan_wake_refusal(&task, None).is_some(),
        "the plan is unconfirmed"
    );
    assert!(
        task.progress_json
            .as_deref()
            .unwrap()
            .contains("outcome_unknown"),
        "{:?}",
        task.progress_json
    );
    (rt, started, send_id, baseline)
}

async fn dispatch_first_send_for_probe(
    task_id: &str,
    broca: &Arc<crate::llm_runner_consumer::first_send_probe::test_broca::FirstSendBroca>,
) -> (Arc<ManagerRuntime>, i64, String, Value, DispatchOutcome) {
    use crate::effect_dispatch::EffectExecutor;
    use crate::fetch_plan::plan::{build_plan, jcs_digest, PlanSpec};
    let rt = runtime();
    let started = now_ms();
    let session = format!("broca:{task_id}");
    let task = rt
        .store
        .record_task(
            &RecordTaskInput {
                background_task_id: task_id.into(),
                parent_session_id: Some("ses_parent".into()),
                agent: Some("mason".into()),
                substrate: Some("broca".into()),
                task_state: Some("running".into()),
                status_snapshot: "running".into(),
                owner_provider_id: Some(BROCA_SUBSTRATE_OWNER.into()),
                parent_provider_id: Some("prov-unconditional-sweep".into()),
                parent_directory: Some(rt.core_ctx.project_root.to_string_lossy().into_owned()),
                ..Default::default()
            },
            started,
        )
        .unwrap();
    rt.store
        .set_task_session(task_id, &session, task.row_version, started)
        .unwrap();
    register_parent_heads(&rt);
    let consumer = broca.consumer();
    rt.work.set_llm_runner_consumer_for_test(consumer.clone());
    let plan = build_plan(&PlanSpec::default()).unwrap();
    let baseline = json!({"composition_digest": jcs_digest(&plan.value["composition"]).unwrap(),
            "items": [], "tool_names": []});
    let send_id = format!("initial-prompt-{task_id}");
    let mut payload = json!({
        "target_session_id": session,
        "parts": [{"type":"text","text":"implement the brief"}],
        "model": {"providerID":"openai","modelID":"gpt-5"},
    });
    payload[crate::llm_runner_consumer::SEND_PLAN_KEY] = json!({
        "plan": plan.value, "identity": plan.identity, "composition_digest": plan.composition_digest,
    });
    let (outcome, _) = rt
        .work
        .llm_runner_effect_executor(consumer)
        .execute_effect(&send_id, "prompt_session", payload, None)
        .await
        .unwrap();
    (rt, started, send_id, baseline, outcome)
}

fn first_send_calls(
    broca: &crate::llm_runner_consumer::first_send_probe::test_broca::FirstSendBroca,
) -> Vec<(String, String)> {
    // Core repeats a keyed send whose reply was lost before it reports the loss;
    // those repeats of one call count once.
    let mut calls: Vec<(String, String)> = broca
        .calls()
        .into_iter()
        .filter(|(method, _)| method != "run.status")
        .collect();
    calls.dedup();
    calls
}

fn seed_thalamus_group_probe_task(
    rt: &ManagerRuntime,
    task_id: &str,
    substrate: WorkerSubstrate,
    created: i64,
) -> Value {
    use crate::fetch_plan::{
        admission::PlanRecord,
        plan::{build_plan, PlanSpec},
    };
    let task = rt
        .store
        .record_task(
            &RecordTaskInput {
                background_task_id: task_id.into(),
                agent: Some("mason".into()),
                substrate: Some(substrate.as_db_str().into()),
                owner_provider_id: Some(BROCA_SUBSTRATE_OWNER.into()),
                task_state: Some("running".into()),
                status_snapshot: "running".into(),
                parent_directory: Some(rt.core_ctx.project_root.to_string_lossy().into_owned()),
                ..Default::default()
            },
            created,
        )
        .unwrap();
    rt.store
        .set_task_session(task_id, task_id, task.row_version, created)
        .unwrap();
    let plan = build_plan(&PlanSpec::default()).unwrap();
    let send_id = format!("first-{task_id}");
    let mut state = crate::llm_runner_consumer::LlmRunnerRunState::default();
    state.plan = Some(PlanRecord::from_plan(&plan.value, &send_id).unwrap());
    state.last_send = Some(crate::llm_runner_consumer::RecordedSend {
        send_id: send_id.clone(),
        project_root: Some(rt.core_ctx.project_root.clone()),
        scope: None,
        request: json!({"send_id":send_id,"plan":plan.value}).into(),
    });
    state.unknown_send_ids.insert(send_id);
    rt.store
        .set_task_substrate_run_json(
            task_id,
            Some(&serde_json::to_string(&state).unwrap()),
            created,
        )
        .unwrap();
    json!({"composition_digest":plan.composition_digest,"items":[],"tool_names":[]})
}

#[tokio::test]
async fn send_awaits_worker_confirms_after_the_old_start_timeout() {
    check_worker_restart_wait(true).await;
}

#[tokio::test]
async fn send_awaits_worker_deadline_is_runner_unavailability_not_launch_failure() {
    check_worker_restart_wait(false).await;
}

#[tokio::test]
async fn send_awaits_worker_shows_starting_from_the_initial_send_reply() {
    use crate::llm_runner_consumer::first_send_probe::test_broca::{Answer, FirstSendBroca};
    let now = now_ms();
    let deadline = now + 360_000;
    let mut reply = serde_json::from_str::<Value>(include_str!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../prefrontal-core-module/tests/fixtures/send-awaits-v1/after/drain-send.json"
    )))
    .unwrap()["result"]
        .clone();
    reply["send_awaits"]["since_ms"] = json!(now);
    reply["send_awaits"]["deadline_ms"] = json!(deadline);
    let broca = FirstSendBroca::new([Answer::Reply(reply)], [], None);
    let task_id = "bg_initial_send_restart_wait";
    let (rt, started, send_id, baseline, outcome) =
        dispatch_first_send_for_probe(task_id, &broca).await;
    assert_eq!(
        outcome,
        DispatchOutcome::OutcomeUnknown,
        "queue admission is not a started run"
    );
    // A real launch treats an unknown first-send outcome as durable and moves the task to
    // running with started_at set to the launch time, which `work show` counts from.
    let unstamped = rt.store.get_task(task_id).unwrap().unwrap();
    rt.store
        .update_task_state(
            task_id,
            &TaskStateUpdate {
                started_at: Some(started),
                ..Default::default()
            },
            unstamped.row_version,
            started,
        )
        .unwrap();
    let task = rt.store.get_task(task_id).unwrap().unwrap();
    assert!(!WorkService::broca_mason_plan_confirmation_expired(
        &task,
        started + 300_001
    ));
    let item = rt
        .store
        .create_item(
            &prefrontal_core::work_graph::types::CreateWorkItemInput::new(
                prefrontal_core::work_graph::types::WorkItemType::Task,
                "Mason slice",
            ),
        )
        .unwrap();
    rt.store.link_execution(&item.id, task_id).unwrap();
    let value = rt
        .work_surface_op(
            "work.show_composite",
            json!({"id":item.id,"callerDirectory":rt.core_ctx.project_root}),
        )
        .unwrap();
    let rendered = crate::work_view_render::dispatch(
        "work.render_show",
        &json!({"value":value,"now_ms":now_ms()}),
    )
    .unwrap();
    let text = rendered["rendered_text"].as_str().unwrap();
    assert!(text.contains(" · Mason slice · starting for "), "{text}");
    assert!(
        text.contains(&format!(
            "the model runner is restarting; waiting until {}",
            crate::clock::iso(deadline)
        )),
        "{text}"
    );

    let RecordOutcome::Armed(intent) = rt
        .store
        .record_intent(
            &RecordIntentInput {
                effect_id: send_id.clone(),
                task_id: Some(task_id.into()),
                effect_type: "prompt_session".into(),
                target_session: task.session_id.clone(),
                owner_provider: BROCA_SUBSTRATE_OWNER.into(),
                intent_epoch: 0,
                transport: Some("in_process".into()),
                payload_json: "{}".into(),
                reconcile_deadline: Some(started + 300_000),
            },
            started,
        )
        .unwrap()
    else {
        panic!("expected a new first-send effect")
    };
    let after_start_timeout = started + 300_001;
    rt.reconcile_substrate_intent(&intent, after_start_timeout, &ReconcileBackoff::default())
        .await;
    let deferred = rt.store.get_intent(&send_id).unwrap().unwrap();
    assert_eq!(deferred.status, intent.status);
    assert_eq!(deferred.reconcile_attempts, intent.reconcile_attempts);
    assert!(deferred
        .next_reconcile_at
        .is_some_and(|next| next > after_start_timeout));

    let started_reply = serde_json::from_str::<Value>(include_str!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../prefrontal-core-module/tests/fixtures/send-awaits-v1/after/started-send-status.json"
    )))
    .unwrap()["result"]
        .clone();
    broca.then_statuses([Answer::Reply(started_reply)]);
    broca.set_baseline(baseline);
    rt.work
        .worker_liveness_probe_unconfirmed_first_sends(rt.work_context().ports, after_start_timeout)
        .await;
    rt.reconcile_substrate_intent(&deferred, after_start_timeout, &ReconcileBackoff::default())
        .await;
    assert_eq!(
        rt.store.get_intent(&send_id).unwrap().unwrap().status,
        EffectStatus::Completed
    );
    assert_eq!(
        broca.send_params().len(),
        1,
        "redrive must not repeat a stored first send"
    );
}

async fn check_worker_restart_wait(starts: bool) {
    use crate::llm_runner_consumer::first_send_probe::{
        test_broca::{Answer, FirstSendBroca},
        FirstSendProbeOutcome,
    };
    let rt = runtime();
    let now = now_ms();
    let task_id = "bg_first_send_restart_wait";
    let baseline =
        seed_thalamus_group_probe_task(&rt, task_id, WorkerSubstrate::Broca, now - 299_000);
    let sample = |bytes| serde_json::from_str::<Value>(bytes).unwrap()["result"].clone();
    let mut pending = sample(include_str!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../prefrontal-core-module/tests/fixtures/send-awaits-v1/after/drain-send-status.json"
    )));
    pending["send_awaits"]["since_ms"] = json!(now);
    pending["send_awaits"]["deadline_ms"] = json!(now + 150_000);
    let next = if starts {
        sample(include_str!(concat!(env!("CARGO_MANIFEST_DIR"), "/../prefrontal-core-module/tests/fixtures/send-awaits-v1/after/started-send-status.json")))
    } else {
        pending.clone()
    };
    let plain_pending = sample(include_str!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../prefrontal-core-module/tests/fixtures/send-awaits-v1/before/drain-send-status.json"
    )));
    let broca = FirstSendBroca::new(
        [],
        [
            Answer::Reply(pending),
            Answer::Reply(plain_pending),
            Answer::UnknownSend,
            Answer::Reply(next),
        ],
        None,
    );
    let consumer = broca.consumer();
    rt.work.set_llm_runner_consumer_for_test(consumer.clone());
    let executor = rt.work.llm_runner_effect_executor(consumer);
    assert_eq!(
        executor
            .probe_unconfirmed_first_send(task_id, now)
            .await
            .unwrap(),
        FirstSendProbeOutcome::Waiting
    );
    let after_start_timeout = now + 60_000;
    for at in [after_start_timeout - 1, after_start_timeout] {
        assert_eq!(
            executor
                .probe_unconfirmed_first_send(task_id, at)
                .await
                .unwrap(),
            FirstSendProbeOutcome::Waiting
        );
        let state = parse_llm_runner_run_state(&rt.store.get_task(task_id).unwrap().unwrap());
        let wait = state
            .first_send_runner_wait()
            .unwrap()
            .wait
            .as_ref()
            .unwrap();
        assert_eq!(wait.deadline_ms, Some(now + 150_000));
    }
    let task = rt.store.get_task(task_id).unwrap().unwrap();
    assert!(
        !WorkService::broca_mason_plan_confirmation_expired(&task, after_start_timeout),
        "runner wait must not consume the launch deadline"
    );
    broca.set_baseline(baseline.clone());
    if starts {
        assert_eq!(
            rt.work
                .worker_liveness_probe_unconfirmed_first_sends(
                    rt.work_context().ports,
                    after_start_timeout
                )
                .await,
            0
        );
        let state = parse_llm_runner_run_state(&rt.store.get_task(task_id).unwrap().unwrap());
        assert_eq!(state.plan.unwrap().baseline, Some(baseline));
    } else {
        let expired_at = now + 160_000;
        assert_eq!(
            executor
                .probe_unconfirmed_first_send(task_id, expired_at)
                .await
                .unwrap(),
            FirstSendProbeOutcome::RunnerUnavailable
        );
        let (_, remaining) = rt
            .work
            .worker_liveness_completion_sweep_preamble(rt.work_context().ports, expired_at)
            .await;
        remaining.unwrap();
        let task = rt.store.get_task(task_id).unwrap().unwrap();
        assert_eq!(task.task_state.as_deref(), Some("running"));
        assert!(!WorkService::broca_mason_plan_confirmation_expired(
            &task, expired_at
        ));
    }
    assert!(
        broca.send_params().is_empty(),
        "a stored send must not be repeated"
    );
    assert_eq!(
        first_send_calls(&broca)
            .iter()
            .filter(|(method, _)| method == "session.baseline")
            .count(),
        usize::from(starts)
    );
}

fn thalamus_group_probe_runner(
    baseline: Value,
    barrier: Option<Arc<tokio::sync::Barrier>>,
    thalamus: bool,
) -> Arc<crate::runtime_tests::runner::llm_runner_consumer_ephemeral_route::ScriptedBroca> {
    use crate::runtime_tests::runner::llm_runner_consumer_ephemeral_route::ScriptedBroca;
    let runner = ScriptedBroca::new(Arc::new(move |session, request| {
        let baseline = baseline.clone();
        let barrier = barrier.clone();
        Box::pin(async move {
            assert_eq!(
                session.contains("thalamus"),
                thalamus,
                "wrong runner for {session}"
            );
            match request["method"].as_str().unwrap() {
                "session.send_status" => {
                    if let Some(barrier) = barrier {
                        barrier.wait().await;
                    }
                    Ok(json!({"state":"active","run_id":format!("run-{session}")}))
                }
                "session.baseline" => Ok(json!({"state":"ready","baseline":baseline})),
                "run.status" | "run.result" => {
                    Ok(json!({"state":"completed","run_id":request["params"]["run_id"]}))
                }
                method => panic!("unexpected probe op {method}"),
            }
        })
    }));
    let captured: Value = serde_json::from_slice(include_bytes!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../prefrontal-core-module/src/llm_runner_consumer/fixtures/thalamus-role-describe.json"
    )))
    .unwrap();
    *runner.description.lock().unwrap() = captured["result"].clone();
    runner
}

#[tokio::test]
async fn thalamus_send_awaits_drain_worker_probes_past_launch_timeout() {
    use crate::llm_runner_consumer::first_send_probe::FirstSendProbeOutcome;
    use crate::runtime_tests::runner::llm_runner_consumer_ephemeral_route::ScriptedBroca;
    use crate::runtime_tests::runner::thalamus_send_awaits_drain as drain;

    for wait_on_send in [true, false] {
        let rt = runtime();
        let task_id = "bg_thalamus_drain_first_send";
        let send_id = format!("first-{task_id}");
        let baseline = seed_thalamus_group_probe_task(
            &rt,
            task_id,
            WorkerSubstrate::ThalamusOpencode,
            drain::SINCE,
        );
        let fallback = ScriptedBroca::new(Arc::new(move |_, request| {
            let baseline = baseline.clone();
            Box::pin(async move {
                match request["method"].as_str().unwrap() {
                    "session.send_status" => Err(json!({
                        "code":"unknown_send", "message":"Sample no stored send",
                    })),
                    "session.baseline" => Ok(json!({"state":"ready", "baseline":baseline})),
                    method => panic!("unexpected first-send probe operation: {method}"),
                }
            })
        }));
        let runner = drain::DrainTransport::new(fallback, wait_on_send, !wait_on_send);
        let consumer = runner.consumer(rt.store.clone());
        rt.work
            .llm_runner_substrate_overrides
            .lock()
            .unwrap()
            .insert(drain::MODULE.into(), (0, Ok(consumer.clone())));
        let executor = rt.work.llm_runner_effect_executor(consumer);
        let unheld = rt.store.get_task(task_id).unwrap().unwrap();
        assert!(WorkService::broca_mason_plan_confirmation_expired(
            &unheld,
            drain::SINCE + 300_001,
        ));
        // The five minutes count from the send, which can go out long after the launch.
        let mut sent_later = unheld.clone();
        let mut state = parse_llm_runner_run_state(&sent_later);
        state.plan_sent_at_ms = Some(drain::SINCE + 60_000);
        sent_later.substrate_run_json = Some(serde_json::to_string(&state).unwrap());
        assert!(!WorkService::broca_mason_plan_confirmation_expired(
            &sent_later,
            drain::SINCE + 300_001,
        ));
        assert!(WorkService::broca_mason_plan_confirmation_expired(
            &sent_later,
            drain::SINCE + 360_001,
        ));

        // Either learn the wait from the status probe, or from the probe's
        // same-ID send after the runner says it never stored the request.
        assert_eq!(
            executor
                .probe_unconfirmed_first_send(task_id, drain::SINCE)
                .await
                .unwrap(),
            FirstSendProbeOutcome::Waiting,
        );
        let check_wait = || {
            let task = rt.store.get_task(task_id).unwrap().unwrap();
            let state = parse_llm_runner_run_state(&task);
            assert_eq!(
                state.first_send_runner_wait().unwrap().wait,
                Some(drain::expected_wait()),
            );
            assert!(state.plan.unwrap().baseline.is_none());
            assert_eq!(task.task_state.as_deref(), Some("running"));
            task
        };
        check_wait();
        for at in [
            drain::SINCE + 180_001,
            drain::SINCE + 300_001,
            drain::DEADLINE,
        ] {
            assert_eq!(
                rt.work
                    .worker_liveness_probe_unconfirmed_first_sends(rt.work_context().ports, at)
                    .await,
                0,
            );
            let task = check_wait();
            assert!(!WorkService::broca_mason_plan_confirmation_expired(
                &task, at
            ));
        }
        assert_eq!(
            executor
                .probe_unconfirmed_first_send(task_id, drain::DEADLINE + 2_000)
                .await
                .unwrap(),
            FirstSendProbeOutcome::RunnerUnavailable,
        );
        let calls = runner.sends_and_reads.lock().unwrap();
        let count = |op| calls.iter().filter(|call| call["method"] == op).count();
        assert_eq!(count("session.send"), usize::from(wait_on_send));
        assert_eq!(count("session.send_status"), 5);
        assert!(calls
            .iter()
            .all(|call| call["params"]["send_id"] == send_id));
    }
}

#[tokio::test]
async fn thalamus_opencode_first_send_groups_probe_together_with_one_consumer_each() {
    let rt = runtime();
    let now = now_ms();
    let rows = [
        ("bg_broca_group_0", WorkerSubstrate::Broca),
        ("bg_thalamus_group_1", WorkerSubstrate::ThalamusOpencode),
        ("bg_broca_group_2", WorkerSubstrate::Broca),
        ("bg_thalamus_group_3", WorkerSubstrate::ThalamusOpencode),
    ];
    let mut baseline = Value::Null;
    for (index, (id, substrate)) in rows.iter().enumerate() {
        baseline = seed_thalamus_group_probe_task(&rt, id, *substrate, now + index as i64);
    }
    let barrier = Arc::new(tokio::sync::Barrier::new(rows.len()));
    let broca = thalamus_group_probe_runner(baseline.clone(), Some(barrier.clone()), false);
    let thalamus = thalamus_group_probe_runner(baseline.clone(), Some(barrier), true);
    for (substrate, runner, module) in [
        (WorkerSubstrate::Broca, &broca, "broca"),
        (
            WorkerSubstrate::ThalamusOpencode,
            &thalamus,
            "thalamus-harness",
        ),
    ] {
        rt.work
            .llm_runner_substrate_overrides
            .lock()
            .unwrap()
            .insert(
                substrate.as_db_str().into(),
                (0, Ok(runner.consumer_for_runner(rt.store.clone(), module))),
            );
    }
    let failed = tokio::time::timeout(
        Duration::from_secs(5),
        rt.work
            .worker_liveness_probe_unconfirmed_first_sends(rt.work_context().ports, now + 30_000),
    )
    .await
    .expect("both substrate groups and both probes within each group must run together");
    assert_eq!(failed, 0);
    for (id, _) in rows {
        let task = rt.store.get_task(id).unwrap().unwrap();
        assert_eq!(
            parse_llm_runner_run_state(&task).plan.unwrap().baseline,
            Some(baseline.clone())
        );
        assert!(crate::task_lifecycle::runner_wait::for_task(&task).is_none());
    }
    assert!(rt
        .work
        .llm_runner_substrate_overrides
        .lock()
        .unwrap()
        .values()
        .all(|(calls, _)| *calls == 1));
    assert_eq!(
        broca
            .calls
            .lock()
            .unwrap()
            .iter()
            .filter(|(_, _, request)| request["method"] == "session.send_status")
            .count(),
        2
    );
    assert_eq!(
        thalamus
            .calls
            .lock()
            .unwrap()
            .iter()
            .filter(|(_, _, request)| request["method"] == "session.send_status")
            .count(),
        2
    );
}

#[tokio::test]
async fn thalamus_opencode_consumer_failure_marks_only_its_substrate_group() {
    for failed_substrate in [WorkerSubstrate::Broca, WorkerSubstrate::ThalamusOpencode] {
        let rt = runtime();
        let now = now_ms();
        let rows = [
            ("bg_broca_failed_group", WorkerSubstrate::Broca),
            (
                "bg_thalamus_failed_group",
                WorkerSubstrate::ThalamusOpencode,
            ),
        ];
        for (id, substrate) in rows {
            let baseline = seed_thalamus_group_probe_task(&rt, id, substrate, now);
            let consumer = if substrate == failed_substrate {
                Err("scripted runner unavailable".into())
            } else {
                let runner = thalamus_group_probe_runner(
                    baseline,
                    None,
                    substrate == WorkerSubstrate::ThalamusOpencode,
                );
                Ok(runner.consumer_for_runner(
                    rt.store.clone(),
                    if substrate == WorkerSubstrate::Broca {
                        "broca"
                    } else {
                        "thalamus-harness"
                    },
                ))
            };
            rt.work
                .llm_runner_substrate_overrides
                .lock()
                .unwrap()
                .insert(substrate.as_db_str().into(), (0, consumer));
        }
        assert_eq!(
            rt.work
                .worker_liveness_probe_unconfirmed_first_sends(
                    rt.work_context().ports,
                    now + 30_000
                )
                .await,
            0
        );
        for (id, substrate) in rows {
            let task = rt.store.get_task(id).unwrap().unwrap();
            assert_eq!(
                crate::task_lifecycle::runner_wait::for_task(&task).is_some(),
                substrate == failed_substrate
            );
            assert_eq!(
                parse_llm_runner_run_state(&task)
                    .plan
                    .unwrap()
                    .baseline
                    .is_some(),
                substrate != failed_substrate
            );
        }
        assert!(rt
            .work
            .llm_runner_substrate_overrides
            .lock()
            .unwrap()
            .values()
            .all(|(calls, _)| *calls == 1));
    }
}

#[tokio::test]
async fn thalamus_opencode_missed_terminal_probe_selects_the_tasks_substrate() {
    let rt = runtime();
    let now = now_ms();
    for (id, substrate) in [
        ("bg_broca_missed_group", WorkerSubstrate::Broca),
        (
            "bg_thalamus_missed_group",
            WorkerSubstrate::ThalamusOpencode,
        ),
    ] {
        let baseline = seed_thalamus_group_probe_task(&rt, id, substrate, now - 600_000);
        rt.store.set_task_substrate_run_json(id, Some(&json!({"active_run_id":"run-probe", "latest_run_id":"run-probe", "last_control_event_at":now - 600_000}).to_string()), now).unwrap();
        let runner = thalamus_group_probe_runner(
            baseline,
            None,
            substrate == WorkerSubstrate::ThalamusOpencode,
        );
        rt.work
            .llm_runner_substrate_overrides
            .lock()
            .unwrap()
            .insert(
                substrate.as_db_str().into(),
                (
                    0,
                    Ok(runner.consumer_for_runner(
                        rt.store.clone(),
                        if substrate == WorkerSubstrate::Broca {
                            "broca"
                        } else {
                            "thalamus-harness"
                        },
                    )),
                ),
            );
        let task = rt.store.get_task(id).unwrap().unwrap();
        let (fresh, snapshot) = rt
            .work
            .broca_missed_terminal_probe(rt.work_context().ports, &task, now)
            .await
            .expect("the runner's terminal answer");
        assert_eq!(fresh.background_task_id, id);
        assert_eq!(snapshot.state, Some(LlmRunnerLineageRunState::Completed));
        assert_eq!(
            fresh.task_state.as_deref(),
            Some("running"),
            "settlement remains separate from probing"
        );
        assert_eq!(
            rt.work.llm_runner_substrate_overrides.lock().unwrap()[substrate.as_db_str()].0,
            1
        );
    }
}

#[tokio::test(start_paused = true)]
async fn final_unknown_send_worker_launch_never_replays_or_keeps_polling() {
    use crate::llm_runner_consumer::first_send_probe::test_broca::{Answer, FirstSendBroca};
    for from_status in [false, true] {
        let broca = FirstSendBroca::new(
            [if from_status {
                Answer::OutcomeUnknown
            } else {
                Answer::FinalUnknown
            }],
            from_status.then_some(Answer::FinalUnknown),
            None,
        );
        let id = "bg_final_unknown_first_send";
        let (rt, started, send_id, _, outcome) = dispatch_first_send_for_probe(id, &broca).await;
        if from_status {
            assert_eq!(outcome, DispatchOutcome::OutcomeUnknown);
            rt.work
                .worker_liveness_probe_unconfirmed_first_sends(
                    rt.work_context().ports,
                    started + 30_000,
                )
                .await;
            let task = rt.store.get_task(id).unwrap().unwrap();
            assert_ne!(task.task_state.as_deref(), Some("running"));
        } else {
            assert!(
                matches!(outcome, DispatchOutcome::Terminal { error_code: Some(code), .. } if code == "outcome_unknown")
            );
            assert_eq!(broca.send_params().len(), 1);
        }
        let task = rt.store.get_task(id).unwrap().unwrap();
        let state = parse_llm_runner_run_state(&task);
        assert!(state.unknown_send_ids.contains(&send_id));
        let calls = broca.calls();
        if from_status {
            rt.work
                .worker_liveness_probe_unconfirmed_first_sends(
                    rt.work_context().ports,
                    started + 60_000,
                )
                .await;
        }
        let recorded = state.last_send.as_ref().unwrap();
        assert!(rt
            .work
            .llm_runner_effect_executor(broca.consumer())
            .resend_recorded_send(task.session_id.as_deref().unwrap(), recorded)
            .await
            .is_err());
        assert_eq!(broca.calls(), calls);
        assert_eq!(
            first_send_calls(&broca)
                .iter()
                .filter(|(method, _)| method == "session.send")
                .count(),
            1
        );
        assert_eq!(
            calls
                .iter()
                .filter(|(method, _)| method == "session.send_status")
                .count(),
            usize::from(from_status)
        );
    }
}

// Paused time lets core's keyed-send retries after a lost reply run instantly.
#[tokio::test(start_paused = true)]
async fn unknown_outcome_first_send_never_received_is_resent_under_its_id_and_confirms() {
    use crate::llm_runner_consumer::first_send_probe::test_broca::{Answer, FirstSendBroca};
    let broca = FirstSendBroca::new([Answer::OutcomeUnknown], [Answer::UnknownSend], None);
    let (rt, started, send_id, baseline) =
        unknown_outcome_first_send("bg_first_send_resent", &broca).await;
    broca.then_sends([Answer::Reply(
        json!({"state":"active", "run_id":"run-first", "baseline": baseline}),
    )]);
    assert_eq!(
        rt.work
            .worker_liveness_probe_unconfirmed_first_sends(
                rt.work_context().ports,
                started + 30_000
            )
            .await,
        0
    );
    assert_eq!(
        first_send_calls(&broca),
        [
            ("session.send".to_string(), send_id.clone()),
            ("session.send_status".to_string(), send_id.clone()),
            ("session.send".to_string(), send_id.clone()),
        ]
    );
    let sends = broca.send_params();
    assert!(
        sends.len() >= 2 && sends.iter().all(|send| send == &sends[0]),
        "the resend repeats the first request byte for byte"
    );
    let task = rt.store.get_task("bg_first_send_resent").unwrap().unwrap();
    assert!(
        crate::llm_runner_consumer::mason_plan_wake_refusal(&task, None).is_none(),
        "the plan is confirmed"
    );
    assert!(!WorkService::broca_mason_plan_confirmation_expired(
        &task,
        started + 300_000
    ));
    let state = parse_llm_runner_run_state(&task);
    assert_eq!(state.plan.unwrap().baseline, Some(baseline));
    assert_eq!(state.latest_run_id.as_deref(), Some("run-first"));
    assert!(state.queued_send_ids.is_empty() && state.unknown_send_ids.is_empty());
    assert_eq!(task.task_state.as_deref(), Some("running"));
    // Confirmed: later passes leave the worker alone.
    let reads = crate::worker_liveness::completion_sweep_reads::watch(&rt.core_ctx.sqlite_path);
    assert_eq!(
        rt.work
            .worker_liveness_probe_unconfirmed_first_sends(
                rt.work_context().ports,
                started + 60_000
            )
            .await,
        0
    );
    assert_eq!(first_send_calls(&broca).len(), 3);
    assert_eq!(
        reads.counts().0,
        0,
        "confirmed first sends need no full task census"
    );
}

// Paused time lets core's keyed-send retries after a lost reply run instantly.
#[tokio::test(start_paused = true)]
async fn unknown_outcome_first_send_that_landed_confirms_without_a_resend() {
    use crate::llm_runner_consumer::first_send_probe::test_broca::{Answer, FirstSendBroca};
    let broca = FirstSendBroca::new([Answer::OutcomeUnknown], [], None);
    let (rt, started, send_id, baseline) =
        unknown_outcome_first_send("bg_first_send_landed", &broca).await;
    broca.then_statuses([Answer::Reply(
        json!({"state":"active", "run_id":"run-first",
            "delivered":{"as":"turn","ref":"run-first"}}),
    )]);
    broca.set_baseline(baseline.clone());
    assert_eq!(
        rt.work
            .worker_liveness_probe_unconfirmed_first_sends(
                rt.work_context().ports,
                started + 30_000
            )
            .await,
        0
    );
    assert_eq!(
        first_send_calls(&broca),
        [
            ("session.send".to_string(), send_id.clone()),
            ("session.send_status".to_string(), send_id.clone()),
            ("session.baseline".to_string(), String::new()),
        ],
        "a send Broca received is never sent again"
    );
    let task = rt.store.get_task("bg_first_send_landed").unwrap().unwrap();
    assert!(
        crate::llm_runner_consumer::mason_plan_wake_refusal(&task, None).is_none(),
        "the plan is confirmed"
    );
    let state = parse_llm_runner_run_state(&task);
    assert_eq!(state.plan.unwrap().baseline, Some(baseline));
    assert_eq!(state.latest_run_id.as_deref(), Some("run-first"));
    assert!(state.queued_send_ids.is_empty());
}

// Paused time lets core's same-ID retries after a lost reply run instantly.
#[tokio::test(start_paused = true)]
async fn first_send_probe_repairs_missing_plan_only_with_admission_and_matching_baseline() {
    use crate::llm_runner_consumer::first_send_probe::test_broca::{Answer, FirstSendBroca};
    use crate::llm_runner_consumer::{LlmRunnerSendResponse, SendDelivery};
    for scenario in ["loaded", "not_yet", "mismatch", "no_admission"] {
        let broca = FirstSendBroca::new([Answer::OutcomeUnknown], [], None);
        let id = format!("bg_missing_plan_{scenario}");
        let (rt, started, send_id, baseline) = unknown_outcome_first_send(&id, &broca).await;
        let task = rt.store.get_task(&id).unwrap().unwrap();
        let mut state = parse_llm_runner_run_state(&task);
        let original = state.plan.take().unwrap();
        if scenario != "no_admission" {
            state.record_send_reply(
                &send_id,
                SendDelivery::Queue,
                LlmRunnerSendResponse::Active {
                    run_id: "run-first".into(),
                },
            );
            state.unknown_send_ids.remove(&send_id);
            state.mason_initial_send_id = Some(send_id.clone());
            state.mason_initial_run_id = Some("run-first".into());
        }
        rt.store
            .set_task_substrate_run_json(
                &id,
                Some(&serde_json::to_string(&state).unwrap()),
                started,
            )
            .unwrap();
        match scenario {
            "loaded" | "no_admission" => broca.set_baseline(baseline.clone()),
            "mismatch" => broca.set_baseline(json!({"composition_digest":"not-the-sent-plan"})),
            _ => {}
        }
        let calls_before = first_send_calls(&broca).len();
        // These workers can already be hours old when core learns to repair them.
        assert_eq!(
            rt.work
                .worker_liveness_probe_unconfirmed_first_sends(
                    rt.work_context().ports,
                    started + 3 * 60 * 60_000
                )
                .await,
            0
        );
        let task = rt.store.get_task(&id).unwrap().unwrap();
        let state = parse_llm_runner_run_state(&task);
        assert_eq!(task.task_state.as_deref(), Some("running"), "{scenario}");
        if scenario == "loaded" {
            let plan = state.plan.unwrap();
            assert_eq!(plan.identity, original.identity);
            assert_eq!(plan.send_id, original.send_id);
            assert_eq!(plan.baseline, Some(baseline));
            assert!(crate::llm_runner_consumer::mason_plan_wake_refusal(&task, None).is_none());
        } else {
            assert!(
                state.plan.is_none(),
                "{scenario}: unproven repairs leave the refusal intact"
            );
            assert!(crate::llm_runner_consumer::mason_plan_wake_refusal(&task, None).is_some());
        }
        let calls = first_send_calls(&broca);
        assert_eq!(
            calls[calls_before..],
            if scenario == "no_admission" {
                vec![]
            } else {
                vec![("session.baseline".to_owned(), String::new())]
            },
            "an admitted initial send is never resent during repair"
        );
    }
}

// Paused time lets core's keyed-send retries after a lost reply run instantly.
#[tokio::test(start_paused = true)]
async fn unknown_outcome_first_send_with_send_status_unreachable_waits_for_runner() {
    use crate::llm_runner_consumer::first_send_probe::test_broca::{Answer, FirstSendBroca};
    let broca = FirstSendBroca::new(
        [Answer::OutcomeUnknown],
        // The probes and the sweeps both ask, and nobody promises how often.
        (0..16).map(|_| Answer::Unreachable),
        None,
    );
    let (rt, started, send_id, _) =
        unknown_outcome_first_send("bg_first_send_unreachable", &broca).await;
    for at in [30_000, 150_000, 270_000] {
        assert_eq!(
            rt.work
                .worker_liveness_probe_unconfirmed_first_sends(
                    rt.work_context().ports,
                    started + at
                )
                .await,
            0
        );
        let task = rt
            .store
            .get_task("bg_first_send_unreachable")
            .unwrap()
            .unwrap();
        assert_eq!(
            task.task_state.as_deref(),
            Some("running"),
            "an unreachable send.status proves nothing"
        );
    }
    // No reply is evidence about the runner, not permission to fail or resend the worker.
    assert_eq!(
        rt.work
            .worker_liveness_probe_unconfirmed_first_sends(
                rt.work_context().ports,
                started + 300_000
            )
            .await,
        0
    );
    rt.run_unconditional_completion_sweep(started + 300_000)
        .await;
    rt.run_unconditional_completion_sweep(started + 6 * 60 * 60_000)
        .await;
    let waiting = rt
        .store
        .get_task("bg_first_send_unreachable")
        .unwrap()
        .unwrap();
    assert_eq!(waiting.task_state.as_deref(), Some("running"));
    assert!(waiting.terminal_reason.is_none());
    let wait =
        crate::task_lifecycle::runner_wait::for_task(&waiting).expect("runner outage is visible");
    assert_eq!(wait.since, started + 30_000);
    let sends = first_send_calls(&broca)
        .into_iter()
        .filter(|(method, _)| method == "session.send")
        .count();
    assert_eq!(sends, 1, "no send.status answer licenses a resend");
    assert!(first_send_calls(&broca)
        .iter()
        .all(|(_, id)| id == &send_id || id.is_empty()));
}

// Paused time lets core's keyed-send retries after a lost reply run instantly.
#[tokio::test(start_paused = true)]
async fn first_send_that_never_reaches_broca_fails_within_a_minute_by_name() {
    use crate::llm_runner_consumer::first_send_probe::test_broca::{Answer, FirstSendBroca};
    // Broca fails before it records the send, each time: send.status has no record
    // of it, and the resend under the same id is lost the same way.
    let broca = FirstSendBroca::new(
        [Answer::OutcomeUnknown, Answer::OutcomeUnknown],
        // The third answer is for stopping the failed launch, which follows the send to retract it.
        [
            Answer::UnknownSend,
            Answer::UnknownSend,
            Answer::UnknownSend,
        ],
        None,
    );
    let (rt, started, send_id, _) =
        unknown_outcome_first_send("bg_first_send_never_reached", &broca).await;
    assert_eq!(
        rt.work
            .worker_liveness_probe_unconfirmed_first_sends(
                rt.work_context().ports,
                started + 30_000
            )
            .await,
        0
    );
    let task = rt
        .store
        .get_task("bg_first_send_never_reached")
        .unwrap()
        .unwrap();
    assert_eq!(
        task.task_state.as_deref(),
        Some("running"),
        "the resend may still land"
    );
    assert_eq!(
        rt.work
            .worker_liveness_probe_unconfirmed_first_sends(
                rt.work_context().ports,
                started + 60_000
            )
            .await,
        1
    );
    let failed = rt
        .store
        .get_task("bg_first_send_never_reached")
        .unwrap()
        .unwrap();
    assert_eq!(failed.task_state.as_deref(), Some("error"));
    assert_eq!(
        failed.terminal_reason.as_deref(),
        Some("plan_baseline_unconfirmed")
    );
    let error = failed.last_error.clone().unwrap();
    for expected in [
            "plan_baseline_unconfirmed: the first send's outcome stayed unknown (",
            "timed out at its deadline); send.status answered unknown_send twice, before and after a same-id resend (2 checks)",
            "; resend under the same send id failed (outcome_unknown)",
            "; the send never reached the runner, so the launch failed 60s after it started, not at five minutes",
        ] {
            assert!(error.contains(expected), "{expected:?} missing from: {error}");
        }
    let wire: Vec<_> = first_send_calls(&broca)
        .into_iter()
        .filter(|(method, _)| method == "session.send" || method == "session.send_status")
        .collect();
    assert_eq!(
        wire[..4],
        [
            ("session.send".to_string(), send_id.clone()),
            ("session.send_status".to_string(), send_id.clone()),
            ("session.send".to_string(), send_id.clone()),
            ("session.send_status".to_string(), send_id.clone()),
        ],
        "every send keeps the first send's id"
    );
    assert!(
        wire[4..]
            .iter()
            .all(|(method, id)| method == "session.send_status" && id == &send_id),
        "stopping the launch only reads the send: {wire:?}"
    );
    let (_, notify_id) = run_scoped_finalization_ids(&failed);
    let notice = completion_notice(&rt, &notify_id)
        .unwrap()
        .expect("the owner's failure notice");
    // The owner's notice quotes a bounded detail; the conclusion must fit in it.
    assert!(
        notice.payload_json.contains("never reached the runner")
            && !notice.payload_json.contains("detail truncated"),
        "{}",
        notice.payload_json
    );
}
#[tokio::test]
async fn unconfirmed_first_send_sweep_preserves_loaded_and_preparing_workers() {
    for (agent, plan) in [
        (
            "mason",
            json!({"identity":"plan", "composition_digest":"digest", "send_id":"first", "baseline":{}}),
        ),
        ("mason", Value::Null),
        (
            "explore",
            json!({"identity":"plan", "composition_digest":"digest", "send_id":"first"}),
        ),
    ] {
        let rt = runtime();
        let started = now_ms();
        let task = rt
            .store
            .record_task(
                &RecordTaskInput {
                    background_task_id: "bg_plan_control".into(),
                    agent: Some(agent.into()),
                    substrate: Some("broca".into()),
                    task_state: Some("running".into()),
                    status_snapshot: "running".into(),
                    ..Default::default()
                },
                started,
            )
            .unwrap();
        rt.store
            .set_task_substrate_run_json(
                &task.background_task_id,
                Some(&json!({"plan":plan}).to_string()),
                started + 600_000,
            )
            .unwrap();
        rt.run_unconditional_completion_sweep(started + 600_000)
            .await;
        assert_eq!(
            rt.store
                .get_task(&task.background_task_id)
                .unwrap()
                .unwrap()
                .task_state
                .as_deref(),
            Some("running"),
            "{agent}: {plan}"
        );
    }
}

#[tokio::test]
async fn mason_stored_submission_later_nudge_recovers() {
    let (rt, id, session, now) = stored_mason_delivery_fixture(true, false);
    let task = rt.store.get_task(&id).unwrap().unwrap();
    assert!(
        run_declaration_block(&task, &[]).is_none(),
        "an active nudge still owns its turn"
    );
    assert!(matches!(
        rt.work
            .check_finalization_contract(rt.work_context().ports, &session, &[])
            .await,
        ContractCheck::Unknown
    ));
    assert!(
        rt.work
            .worker_liveness_recover_broca_terminal(rt.work_context().ports, &task, now)
            .await
    );
    assert_stored_mason_delivery(&rt, &id);
}

#[tokio::test]
async fn mason_stored_submission_later_nudge_sweeps() {
    let (rt, id, _, now) = stored_mason_delivery_fixture(true, true);
    assert_eq!(rt.run_unconditional_completion_sweep(now).await, 1);
    assert_eq!(
        rt.work
            .pause_ingress_probe
            .status_reads
            .load(Ordering::SeqCst),
        0,
        "the stale-row sweep, not a status recovery, must complete"
    );
    assert_stored_mason_delivery(&rt, &id);
}

#[tokio::test]
async fn mason_completed_refusal_event_is_not_held_for_a_submit_report() {
    let (rt, task, calls) = seed_unpolled_mason_nudge();
    let session = task.session_id.as_deref().unwrap();
    let run = parse_llm_runner_run_state(&task).latest_run_id.unwrap();
    let event = crate::llm_runner_consumer::LlmRunnerSubscriptionEvent {
        run_start: false,
        tool_result_id: None,
        session_refresh_failed: None,
        tool_changed: None,
        cursor: None,
        events: vec![CanonicalEvent::SessionStatus {
            session_id: session.into(),
            status: CanonicalStatus::Terminal {
                kind: prefrontal_core::manager::session_status::TerminalKind::Crashed,
            },
        }],
        run_started: None,
        run_observation: Some(prefrontal_core::harness::HarnessRunObservation::Completed),
        run_outcome: None,
        run_usage: None,
        run_id: Some(run),
        display: None,
        display_flush: false,
        status_changed: false,
        step_started: false,
    };
    assert!(
        rt.work
            .task_lifecycle_reconcile_broca_run(rt.work_context().ports, session, &event)
            .await
    );
    assert!(!calls
        .lock()
        .unwrap()
        .iter()
        .any(|call| call["method"] == "run.status"));
    assert!(parse_llm_runner_run_state(
        &rt.store
            .get_task(&task.background_task_id)
            .unwrap()
            .unwrap()
    )
    .mason_submissions
    .is_empty());
}

#[tokio::test]
async fn mason_failed_submission_status_is_refused_with_broca_errors_and_reask() {
    let rt = runtime();
    let task_id = "bg_mason_failed_submission";
    let session_id = "ses_mason_failed_submission";
    seed_unconditional_completion_sweep_task_created_at(
        &rt, task_id, session_id, "running", 1000, None, None, 1000,
    );
    let submitted =
        crate::finalization_contract::submitted_mason_task("failed", json!({"status":"completed"}));
    let mut state = parse_llm_runner_run_state(&submitted);
    let report = state.mason_submissions.remove("run-mason").unwrap().report;
    rt.store
        .set_task_substrate_run_json(task_id, Some(&serde_json::to_string(&state).unwrap()), 1001)
        .unwrap();
    *rt.work.llm_runner_status_override.lock().unwrap() = Some(
        crate::llm_runner_consumer::decode_run_status_reply_for_test(json!({
            "state": "completed", "run_id": "run-mason", "structured_output": report,
        })),
    );
    let task = rt.store.get_task(task_id).unwrap().unwrap();
    rt.work
        .llm_runner_status_snapshot_for_task(rt.work_context().ports, &task, session_id)
        .await
        .unwrap()
        .unwrap();
    let messages = vec![unconditional_sweep_message("<alfonso_background_result>{\"mutation_evidence\":[],\"confidence\":null,\"least_confident\":[],\"status\":\"completed\"}</alfonso_background_result>", 1100, true)];
    let ContractCheck::Failed {
        nudge_text,
        refusal,
        ..
    } = rt
        .work
        .check_finalization_contract(rt.work_context().ports, session_id, &messages)
        .await
    else {
        panic!("failed validation cannot be replaced by a text declaration");
    };
    assert!(refusal.contains("#/status: must be a string"), "{refusal}");
    assert!(
        nudge_text.contains("Call submit_result with your final declaration before you stop."),
        "{nudge_text}"
    );
    assert!(
        !nudge_text.contains("<alfonso_background_result>"),
        "{nudge_text}"
    );
    assert!(rt
        .work
        .task_completion_result_text(&task, &messages, 1000)
        .is_none());
    let fresh = rt.store.get_task(task_id).unwrap().unwrap();
    assert!(run_declaration_block(&fresh, &messages).is_none());
}

#[test]
fn mason_submission_poll_cannot_reanchor_a_previous_run_after_revival() {
    let mut task =
        crate::finalization_contract::submitted_mason_task("passed", json!({"status":"completed"}));
    let mut state = parse_llm_runner_run_state(&task);
    let report = state.mason_submissions.remove("run-mason").unwrap().report;
    task.started_at = Some(2000);
    let snapshot = crate::llm_runner_consumer::decode_run_status_reply_for_test(json!({
        "state": "completed", "run_id": "run-mason", "structured_output": report,
    }));
    record_mason_submission(&task, &mut state, &snapshot);
    assert!(
        state.mason_submissions.is_empty(),
        "only an admission in the revived task can anchor its declaration"
    );
}

#[tokio::test]
async fn mason_live_five_run_sequence_captures_initial_submission_before_idle_and_retains_it() {
    let fixture: Value = serde_json::from_str(include_str!(
        "../../../../test-vectors/broca-mason-submission-smoke-v1/sequence.json"
    ))
    .unwrap();
    let runs = fixture["runs"].as_array().unwrap();
    for missed_early_terminals in [false, true] {
        let rt = runtime();
        let task_id = fixture["task_id"].as_str().unwrap();
        let provider = prefrontal_core::manager::substrate::BROCA_SUBSTRATE_OWNER;
        let anchor = fixture["started_at"].as_i64().unwrap();
        let task = rt
            .store
            .record_task(
                &RecordTaskInput {
                    background_task_id: task_id.into(),
                    agent: Some("mason".into()),
                    substrate: Some("broca".into()),
                    owner_provider_id: Some(provider.into()),
                    parent_directory: Some(rt.core_ctx.project_root.to_string_lossy().into_owned()),
                    task_state: Some("running".into()),
                    status_snapshot: "running".into(),
                    model_json: Some(
                        json!({"providerID":"openai", "modelID":"gpt-6-luna", "variant":"xhigh"})
                            .to_string(),
                    ),
                    ..Default::default()
                },
                fixture["time_created"].as_i64().unwrap(),
            )
            .unwrap();
        rt.store
            .set_task_session(task_id, task_id, task.row_version, anchor)
            .unwrap();
        let task = rt.store.get_task(task_id).unwrap().unwrap();
        rt.store
            .update_task_state(
                task_id,
                &TaskStateUpdate {
                    started_at: Some(anchor),
                    ..Default::default()
                },
                task.row_version,
                anchor,
            )
            .unwrap();
        let calls = Arc::new(std::sync::Mutex::new(Vec::new()));
        rt.work.set_llm_runner_consumer_for_test(Arc::new(
            crate::runtime_tests::runner::llm_runner_consumer::mason_smoke_consumer_for_test(
                calls.clone(),
                None,
            ),
        ));
        for (index, row) in runs.iter().enumerate() {
            let send_id = row["send_id"]
                .as_str()
                .map(str::to_owned)
                .unwrap_or_else(|| format!("smoke-replay-{index}"));
            let mut payload = json!({"target_session_id":task_id,"no_reply":false,"transport":"in_process", "parts":[{"type":"text","text":"Replay captured mason turn without a text declaration."}]});
            if index == 0 {
                payload[crate::llm_runner_consumer::SEND_PLAN_KEY] =
                    fixture["initial_plan"].clone();
                payload[crate::llm_runner_consumer::SESSION_SEND_FRAME_KEY] = json!(true);
                payload["model"] =
                    json!({"providerID":"openai", "modelID":"gpt-6-luna", "variant":"xhigh"});
                payload["tools"] = json!([]);
                payload["work_class"] = json!("mason");
                payload["stop_when"] = json!([{"type":"loop_finished"}]);
            }
            let outcome = rt
                .dispatch_effect(
                    provider,
                    EffectDispatchInput {
                        effect_id: send_id,
                        task_id: Some(task_id.into()),
                        effect_type: "prompt_session".into(),
                        target_session: Some(task_id.into()),
                        owner_provider: provider.into(),
                        transport: Some("in_process".into()),
                        payload,
                        reconcile_deadline: None,
                    },
                )
                .await
                .unwrap();
            let task = rt.store.get_task(task_id).unwrap().unwrap();
            let state = parse_llm_runner_run_state(&task);
            assert_eq!(state.mason_run_anchors.get(row["run_id"].as_str().unwrap()), Some(&anchor), "initial and subsequent admitted runs must all be anchored: index={index}, outcome={outcome:?}, anchors={:?}, send_anchors={:?}, last_contract={:?}, wire_contracts={:?}", state.mason_run_anchors, state.mason_send_anchors, state.last_send.as_ref().and_then(|send| send.request.get("structured_output")), calls.lock().unwrap().iter().filter(|call| call["method"] == "session.send").map(|call| call["params"].get("structured_output").cloned()).collect::<Vec<_>>());
            if !missed_early_terminals || index == runs.len() - 1 {
                let event = crate::llm_runner_consumer::LlmRunnerSubscriptionEvent {
                    run_start: false,
                    tool_result_id: None,
                    session_refresh_failed: None,
                    tool_changed: None,
                    run_started: None,
                    cursor: None,
                    events: vec![],
                    run_observation: Some(
                        prefrontal_core::harness::HarnessRunObservation::Completed,
                    ),
                    run_outcome: None,
                    run_usage: None,
                    run_id: Some(row["run_id"].as_str().unwrap().into()),
                    display: None,
                    display_flush: false,
                    status_changed: false,
                    step_started: false,
                };
                assert!(
                    rt.work
                        .task_lifecycle_reconcile_broca_run(
                            rt.work_context().ports,
                            task_id,
                            &event
                        )
                        .await
                );
                let task = rt.store.get_task(task_id).unwrap().unwrap();
                assert!(
                    parse_llm_runner_run_state(&task)
                        .mason_submissions
                        .contains_key(row["run_id"].as_str().unwrap()),
                    "capture the terminal's own report before its idle event can run the gate"
                );
            }
        }
        assert!(matches!(
            rt.work
                .check_finalization_contract(rt.work_context().ports, task_id, &[])
                .await,
            ContractCheck::Satisfied
        ));
        let task = rt.store.get_task(task_id).unwrap().unwrap();
        let state = parse_llm_runner_run_state(&task);
        assert_eq!(state.mason_run_anchors.len(), 5);
        assert_eq!(state.mason_submissions.len(), 5);
        assert_eq!(
            state.mason_submissions["run-sid-Example0000000000003ec"].report["validation"],
            "passed"
        );
        assert_eq!(
            state.mason_submissions["run-sid-Example0000000000003e9"].report["validation"],
            "absent"
        );
        let calls = calls.lock().unwrap();
        assert!(calls
            .iter()
            .any(|call| call["method"] == "run.status"
                && call["params"]["run_id"] == runs[0]["run_id"]));
        let sends = calls
            .iter()
            .filter(|call| call["method"] == "session.send")
            .collect::<Vec<_>>();
        assert_eq!(sends.len(), 5);
        assert_eq!(
            sends[0]["params"]["structured_output"]["mode"],
            "submit_tool"
        );
        assert_eq!(
            sends[0]["params"]["structured_output"]["name"],
            "mason_result"
        );
        // The capture ran under the schema that still asked for `artifacts`; its
        // declarations are still accepted, with the worktree taken from the task record.
        assert_ne!(
            crate::finalization_contract::MASON_RESULT_CONTRACT.schema_digest(),
            runs[0]["admission"]["schema_sha256"]
        );
        assert!(runs[0]["status"]["structured_output"]["value"]
            .get("artifacts")
            .is_some());
        drop(calls);
        let delivery = rt
            .work
            .task_completion_result_text(&task, &[], anchor)
            .unwrap();
        let header = crate::delivery::work_surface_delivery_header(Some(&delivery));
        assert_eq!(header["declarationSource"], "submit_tool");
        assert_eq!(header["sha"], "0000000000000000000000000000000000000001");
        let mut revived = task.clone();
        revived.started_at = Some(anchor + 1);
        assert!(
            crate::finalization_contract::mason_result_for_task(&revived, &[])
                .0
                .is_none(),
            "a new task window cannot reuse the previous submission"
        );
        let mut candidate = SessionCandidacy::new(anchor, provider.into(), None);
        candidate.last_status = CanonicalStatus::Idle;
        rt.work
            .insert_candidacy(rt.work_context().ports, task_id.into(), candidate);
        assert!(
            rt.work
                .run_gate_eval(
                    rt.work_context().ports,
                    task_id,
                    provider,
                    CandidateReason::Idle
                )
                .await
                .unwrap()
                .unwrap()
                .completed
        );
    }
}

fn seed_worker_liveness_failure(
    rt: &ManagerRuntime,
    task_id: &str,
    session_id: &str,
    error_at: i64,
    last_error: &str,
    progress: Option<Value>,
) -> ManagerTaskRecord {
    let created_at = error_at.saturating_sub(2);
    rt.store
        .record_task(
            &RecordTaskInput {
                background_task_id: task_id.to_string(),
                parent_session_id: Some(format!("ses_parent_{task_id}")),
                agent: Some("mason".into()),
                status_snapshot: "running".into(),
                task_state: Some("running".into()),
                owner_provider_id: Some("prov-liveness".into()),
                parent_provider_id: Some("prov-liveness".into()),
                worktree_json: Some(
                    json!({
                        "path": format!("/tmp/{task_id}"),
                        "branch": format!("alfonso/task/{task_id}"),
                        "baseSha": "base",
                        "repoRoot": "/tmp",
                    })
                    .to_string(),
                ),
                ..Default::default()
            },
            created_at,
        )
        .unwrap();
    let recorded = rt.store.get_task(task_id).unwrap().unwrap();
    assert!(matches!(
        rt.store
            .set_task_session(
                task_id,
                session_id,
                recorded.row_version,
                error_at.saturating_sub(1),
            )
            .unwrap(),
        TaskCasOutcome::Applied { .. }
    ));
    let bound = rt.store.get_task(task_id).unwrap().unwrap();
    assert!(matches!(
        rt.store
            .update_task_state(
                task_id,
                &TaskStateUpdate {
                    last_error: Some(last_error.to_string()),
                    progress_json: progress.map(|value| value.to_string()),
                    started_at: Some(created_at),
                    ..Default::default()
                },
                bound.row_version,
                error_at,
            )
            .unwrap(),
        TaskCasOutcome::Applied { .. }
    ));
    rt.store.get_task(task_id).unwrap().unwrap()
}

fn seed_unconditional_completion_sweep_task(
    rt: &ManagerRuntime,
    task_id: &str,
    session_id: &str,
    state: &str,
    updated_at: i64,
    parent_session_id: Option<&str>,
    progress: Option<Value>,
) {
    seed_unconditional_completion_sweep_task_created_at(
        rt,
        task_id,
        session_id,
        state,
        updated_at,
        parent_session_id,
        progress,
        updated_at.saturating_sub(2),
    );
}

fn pending_tool_transcript(created_at: i64) -> Vec<CanonicalMessage> {
    vec![CanonicalMessage {
        notice: false,
        message_id: None,
        role: "assistant".into(),
        parts: vec![CanonicalPart::ToolCall {
            name: "bash_watch".into(),
            in_flight: None,
            input: json!({ "taskId": "rust-test-gate" }),
            state: Some(ToolCallState::Running),
            call_id: None,
            started_at: None,
        }],
        created_at,
        completed_at: None,
        is_compaction: false,
        error: None,
        seq: Some("msg_pending_tool".into()),
    }]
}

fn effect_type_count(rt: &ManagerRuntime, task_id: &str, effect_type: &str) -> i64 {
    rusqlite::Connection::open(&rt.core_ctx.sqlite_path)
        .unwrap()
        .query_row(
            "SELECT COUNT(*) FROM effect_intent WHERE task_id=?1 AND effect_type=?2",
            rusqlite::params![task_id, effect_type],
            |row| row.get(0),
        )
        .unwrap()
}

fn seed_reasoning_length_worker(
    rt: &ManagerRuntime,
    task_id: &str,
    session_id: &str,
    decision_id: &str,
    created_at: i64,
) {
    let recorded = rt
        .store
        .record_task(
            &RecordTaskInput {
                background_task_id: task_id.into(),
                parent_session_id: Some(format!("ses-parent-{task_id}")),
                agent: Some("explore".into()),
                status_snapshot: "running".into(),
                task_state: Some("running".into()),
                owner_provider_id: Some(format!("prov-{task_id}")),
                parent_provider_id: Some(format!("prov-{task_id}")),
                model_json: Some(
                    json!({
                        "providerID": "ollama-cloud",
                        "modelID": "deepseek-v4-flash:0731",
                        "maxTokens": 32_000,
                    })
                    .to_string(),
                ),
                routing_json: Some(
                    json!({
                        "decisionID": decision_id,
                        "routeKey": "ollama-cloud/deepseek-v4-flash:0731",
                    })
                    .to_string(),
                ),
                ..Default::default()
            },
            created_at.saturating_sub(2),
        )
        .unwrap();
    rt.store
        .set_task_session(
            task_id,
            session_id,
            recorded.row_version,
            created_at.saturating_sub(1),
        )
        .unwrap();
}

#[tokio::test]
async fn owned_execution_stall_does_not_report_broca_account_refusal_as_output() {
    use prefrontal_core_store::owned_execution_stall::ENDED_MS;
    let (rt, _) = idle_mason_fixture();
    let task = "bg_idle_notice";
    let session = "broca:idle-notice";
    let db = rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap();
    db.execute(
        "INSERT INTO work_owner(kind,id,agent_id,created_at)
            SELECT 'task',?1,agent_id,1000 FROM session_owner WHERE session='ses_parent' LIMIT 1",
        [task],
    )
    .unwrap();
    let opened = now_ms();
    rt.store
        .observe_owned_runner(session, "stopped", "error", None, opened - ENDED_MS - 1)
        .unwrap();
    assert_eq!(rt.store.scan_owned_execution_stalls(opened - 1).unwrap(), 1);

    let events = crate::llm_runner_consumer::map_control_unit_to_canonical_events(
        session,
        &json!({
            "type": "error", "error": {"class": "transient", "provider_code": "account_limit_exhausted"},
        }),
        false,
    );
    assert!(matches!(
        events.as_slice(),
        [CanonicalEvent::SessionActivity { .. }]
    ));
    for event in events {
        rt.ingest_canonical_event(event, HarnessIngressSource::LlmRunner)
            .await
            .unwrap();
    }
    let checked = now_ms();
    // The rejected send has a terminal run ID but did not generate a step or any content.
    rt.store
        .observe_owned_runner(session, "refused", "error", None, checked)
        .unwrap();
    assert_eq!(rt.store.scan_owned_execution_stalls(checked).unwrap(), 0);
    assert_eq!(db.query_row("SELECT count(*) FROM inbox_item WHERE family='owned_execution_stall' AND instr(notice_json,'is moving again')>0", [], |r|r.get::<_,i64>(0)).unwrap(), 0);
}

#[tokio::test]
async fn owned_execution_stall_defers_to_reported_broca_episode_until_resolution() {
    let (rt, _) = idle_mason_fixture();
    let id = "bg_idle_notice";
    let c = rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap();
    c.execute(
        "INSERT INTO work_owner(kind,id,agent_id,created_at)
            SELECT 'task',?1,agent_id,1000 FROM session_owner WHERE session='ses_parent' LIMIT 1",
        [id],
    )
    .unwrap();
    let now = 1_000_000;
    rt.store
        .observe_owned_runner(
            "broca:idle-notice",
            "run-stopped",
            "interrupted",
            None,
            now - 600_000,
        )
        .unwrap();
    let task = rt.store.get_task(id).unwrap().unwrap();
    assert_eq!(rt.work.send_worker_stall_notice(rt.work_context().ports, &task,"legacy-owned-stall".into(),"stalled",&[]).await,
            prefrontal_base::worker_liveness::worker_liveness_service_watch::StallNoticeOutcome::SuppressedOwned);
    rt.work
        .observe_broca_episode(
            rt.work_context().ports,
            &task,
            Some(BrocaStallObservation::held_ended_run("run-stopped")),
            now,
        )
        .await;
    assert!(idle_mason_notices(&rt).is_empty());
    assert_eq!(parent_notices(&rt, "broca-stall-").len(), 1);
    assert_eq!(rt.store.scan_owned_execution_stalls(now).unwrap(), 0);
    assert_eq!(rt.store.scan_owned_execution_stalls(now + 1).unwrap(), 0);
    let task = rt.store.get_task(id).unwrap().unwrap();
    rt.work
        .observe_broca_episode(rt.work_context().ports, &task, None, now + 1)
        .await;
    assert_eq!(
        rt.store.scan_owned_execution_stalls(now + 2).unwrap(),
        0,
        "the settling period still belongs to Broca"
    );
    let task = rt.store.get_task(id).unwrap().unwrap();
    rt.work
        .observe_broca_episode(
            rt.work_context().ports,
            &task,
            None,
            now + BROCA_EPISODE_SETTLE_MS + 2,
        )
        .await;
    assert!(broca_episode_state(
        rt.store
            .get_task(id)
            .unwrap()
            .unwrap()
            .progress_json
            .as_deref()
    )
    .is_none());
    assert_eq!(
        rt.store
            .scan_owned_execution_stalls(now + BROCA_EPISODE_SETTLE_MS + 2)
            .unwrap(),
        1
    );
    assert_eq!(
        rt.store
            .owned_task_stall(id, now + BROCA_EPISODE_SETTLE_MS + 2)
            .unwrap()
            .unwrap()
            .reason,
        "runner_ended_without_new_run"
    );
    assert_eq!(
        rt.store
            .scan_owned_execution_stalls(now + BROCA_EPISODE_SETTLE_MS + 3)
            .unwrap(),
        0
    );
    assert_eq!(
        c.query_row(
            "SELECT count(*) FROM inbox_item WHERE family='owned_execution_stall'",
            [],
            |r| r.get::<_, i64>(0)
        )
        .unwrap(),
        1
    );
}

#[tokio::test]
async fn owned_execution_stall_observes_foreground_tools_through_watchdog() {
    use crate::worker_liveness::stall_watchdog::{ProgressProbe, StallWatchdogConfig};
    for (minutes, expected) in [(20, 0), (36, 1)] {
        let rt = runtime();
        let id = "bg_foreground_tool_fact";
        let now = STALL_WATCH_NOW;
        seed_stall_watch_worker(
            &rt,
            id,
            4 * 3_600_000,
            ProgressProbe {
                worktree_present: true,
                ..Default::default()
            },
            None,
        );
        let c = rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap();
        c.execute(
            "INSERT INTO work_owner(kind,id,agent_id,created_at)
                SELECT 'task',?1,agent_id,?2 FROM session_owner WHERE session=?3 LIMIT 1",
            rusqlite::params![id, now - 4 * 3_600_000, format!("ses_parent_{id}")],
        )
        .unwrap();
        let session = format!("ses_{id}");
        assert_eq!(
            c.query_row(
                "SELECT count(*) FROM worker_tool_call WHERE session_id=?1",
                [&session],
                |r| r.get::<_, i64>(0)
            )
            .unwrap(),
            0
        );
        stall_watch_transcript(
            &rt,
            id,
            Some("foreground-build"),
            Some(now - minutes * 60_000),
            "remote-build --wait",
        );
        let before = rt
            .work
            .pause_ingress_probe
            .transcript_reads
            .load(Ordering::SeqCst);
        let task = rt.store.get_task(id).unwrap().unwrap();
        rt.work
            .observe_worker_stall(
                rt.work_context().ports,
                &task,
                &StallWatchdogConfig::default(),
                now,
            )
            .await;
        assert_eq!(
            rt.work
                .pause_ingress_probe
                .transcript_reads
                .load(Ordering::SeqCst),
            before + 1
        );
        assert_eq!(rt.store.scan_owned_execution_stalls(now).unwrap(), expected);
        if expected == 1 {
            assert_eq!(
                rt.store.owned_task_stall(id, now).unwrap().unwrap().reason,
                "tool_call_running_long"
            );
        }
        // The head has got the notice, so it also hears that the worker goes on.
        c.execute(
            "UPDATE inbox_item SET state='landed',landing_kind='body',terminal_at_ms=created_at_ms
             WHERE family='owned_execution_stall' AND state='pending'",
            [],
        )
        .unwrap();
        let finished = now + 1000;
        {
            let mut transcripts = rt
                .work
                .unconditional_completion_sweep_transcripts
                .lock()
                .unwrap();
            let message = &mut transcripts.get_mut(&session).unwrap()[0];
            message.completed_at = Some(finished);
            let CanonicalPart::ToolCall { state, .. } = &mut message.parts[0] else {
                panic!("tool call fixture");
            };
            *state = Some(ToolCallState::Completed);
        }
        let task = rt.store.get_task(id).unwrap().unwrap();
        rt.work
            .observe_worker_stall(
                rt.work_context().ports,
                &task,
                &StallWatchdogConfig::default(),
                finished,
            )
            .await;
        assert_eq!(
            rt.work
                .pause_ingress_probe
                .transcript_reads
                .load(Ordering::SeqCst),
            before + 2
        );
        assert!(rt.store.owned_task_stall(id, finished).unwrap().is_none());
        assert_eq!(
            rt.store.scan_owned_execution_stalls(finished).unwrap(),
            expected
        );
        assert_eq!(
            rt.store.scan_owned_execution_stalls(finished + 1).unwrap(),
            0
        );
    }
}

#[tokio::test]
async fn broca_status_activity_keeps_owned_tool_wait_in_flight() {
    use crate::worker_liveness::stall_watchdog::{ProgressProbe, StallWatchdogConfig};
    let rt = runtime();
    let id = "bg_broca_status_tool_wait";
    let now = STALL_WATCH_NOW;
    seed_stall_watch_worker(
        &rt,
        id,
        4 * 3_600_000,
        ProgressProbe {
            worktree_present: true,
            ..Default::default()
        },
        None,
    );
    let c = rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap();
    c.execute("INSERT INTO work_owner(kind,id,agent_id,created_at) SELECT 'task',?1,agent_id,?2 FROM session_owner WHERE session=?3 LIMIT 1",
            rusqlite::params![id,now-4*3_600_000,format!("ses_parent_{id}")]).unwrap();
    let session = format!("ses_{id}");
    let page=crate::llm_runner_consumer::read_page_from_wire_value(serde_json::from_str(include_str!(concat!(env!("CARGO_MANIFEST_DIR"),"/../prefrontal-core-module/src/worker_liveness/fixtures/broca-running-bash-synthetic.json"))).unwrap()).unwrap();
    let mut messages = crate::llm_runner_consumer::read_snapshot_from_page(page).messages;
    let start = now - 20 * 60_000;
    let offset = start - 1800000010000;
    for message in &mut messages {
        message.created_at += offset;
        message.completed_at = message.completed_at.map(|at| at + offset);
        for part in &mut message.parts {
            if let CanonicalPart::ToolCall { started_at, .. } = part {
                *started_at = started_at.map(|at| at + offset);
            }
        }
    }
    rt.work
        .unconditional_completion_sweep_transcripts
        .lock()
        .unwrap()
        .insert(session.clone(), messages);
    let mut candidate = SessionCandidacy::new(start - 60_000, "prov-stall-watch".into(), None);
    let call = CanonicalEvent::ToolCall {
        session_id: session.clone(),
        name: "bash".into(),
        input: json!({"command":"cargo check --locked"}),
        message_id: None,
        part_id: Some("call_00000000000000000000000000000001".into()),
    };
    apply_event_to_candidacy(&mut candidate, &call, start + 1);
    rt.work
        .candidacy
        .lock()
        .unwrap()
        .insert(session.clone(), candidate);
    let task = rt.store.get_task(id).unwrap().unwrap();
    rt.work
        .observe_worker_stall(
            rt.work_context().ports,
            &task,
            &StallWatchdogConfig::default(),
            now,
        )
        .await;
    assert_eq!(
        c.query_row(
            "SELECT tool_in_flight_since_ms FROM owned_execution_tool_wait WHERE session_id=?1",
            [&session],
            |r| r.get::<_, i64>(0)
        )
        .unwrap(),
        start
    );
    // A Broca status control unit is activity, not a matching tool result.
    let activity = crate::llm_runner_consumer::map_control_unit_to_canonical_events(
        &session,
        &json!({"type":"status"}),
        false,
    );
    assert_eq!(activity.len(), 1);
    {
        let mut candidates = rt.work.candidacy.lock().unwrap();
        for event in &activity {
            apply_event_to_candidacy(candidates.get_mut(&session).unwrap(), event, now + 1);
        }
    }
    rt.work
        .observe_worker_stall(
            rt.work_context().ports,
            &task,
            &StallWatchdogConfig::default(),
            now + 2,
        )
        .await;
    assert_eq!(
        c.query_row(
            "SELECT tool_in_flight_since_ms FROM owned_execution_tool_wait WHERE session_id=?1",
            [&session],
            |r| r.get::<_, Option<i64>>(0)
        )
        .unwrap(),
        Some(start),
        "status activity must not clear a real tool wait"
    );
    {
        let mut candidates = rt.work.candidacy.lock().unwrap();
        candidates
            .get_mut(&session)
            .unwrap()
            .in_flight_tool
            .as_mut()
            .unwrap()
            .active = false;
    }
    rt.work
        .observe_worker_stall(
            rt.work_context().ports,
            &task,
            &StallWatchdogConfig::default(),
            now + 3,
        )
        .await;
    assert_eq!(
        c.query_row(
            "SELECT tool_in_flight_since_ms FROM owned_execution_tool_wait WHERE session_id=?1",
            [&session],
            |r| r.get::<_, Option<i64>>(0)
        )
        .unwrap(),
        Some(start),
        "an inactive marker without closing evidence cannot overrule the transcript"
    );
    assert_eq!(
        rt.store.scan_owned_execution_stalls(now + 2).unwrap(),
        0,
        "the 15-minute no-tool alert must not fire"
    );
    assert_eq!(
        rt.store
            .scan_owned_execution_stalls(start + 35 * 60_000)
            .unwrap(),
        1
    );
    assert_eq!(
        rt.store
            .owned_task_stall(id, start + 35 * 60_000)
            .unwrap()
            .unwrap()
            .reason,
        "tool_call_running_long"
    );
    let finished = start + 35 * 60_000 + 1;
    apply_event_to_candidacy(
        rt.work.candidacy.lock().unwrap().get_mut(&session).unwrap(),
        &CanonicalEvent::TurnEnded {
            session_id: session.clone(),
            stop_reason: StopReason::Stop,
        },
        finished,
    );
    rt.work
        .observe_worker_stall(
            rt.work_context().ports,
            &task,
            &StallWatchdogConfig::default(),
            finished,
        )
        .await;
    assert_eq!(
        c.query_row(
            "SELECT tool_in_flight_since_ms FROM owned_execution_tool_wait WHERE session_id=?1",
            [&session],
            |r| r.get::<_, Option<i64>>(0)
        )
        .unwrap(),
        None,
        "an explicit turn end still closes the wait"
    );
}

#[tokio::test]
async fn owned_execution_stall_confirms_commits_even_when_a_send_is_refused() {
    use crate::worker_liveness::stall_watchdog::{CommitStamp, ProgressProbe, StallWatchdogConfig};
    let rt = runtime();
    let id = "bg_owned_commit";
    let now = STALL_WATCH_NOW;
    seed_stall_watch_worker(
        &rt,
        id,
        4 * 3_600_000,
        ProgressProbe {
            worktree_present: true,
            last_commit: Some(CommitStamp {
                at: now - 60_000,
                subject: "fixture".into(),
            }),
            ..Default::default()
        },
        None,
    );
    let c = rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap();
    c.execute(
        "INSERT INTO work_owner(kind,id,agent_id,created_at)
            SELECT 'task',?1,agent_id,?2 FROM session_owner WHERE session=?3 LIMIT 1",
        rusqlite::params![id, now - 4 * 3_600_000, format!("ses_parent_{id}")],
    )
    .unwrap();
    let prompt = json!({"text":"brief","effect_id":"refused","queued_at":now,"run_started_at":null,
            "refused_sends":[{"effect_id":"refused","session_id":format!("ses_{id}"),
                "recorded":{"send_id":"refused","request":{},"project_root":null},
                "first_refused_at":now,"retry_at":now,"attempts":1,"refusal":{"code":"account_selection_refused","detail":{"class":"transient"}}}]});
    assert!(rt
        .work
        .persist_progress_key(id, "slot_prompt", Some(prompt), now));
    let task = rt.store.get_task(id).unwrap().unwrap();
    assert!(!slot_prompt(&task).unwrap().refused_sends.is_empty());
    assert!(
        !rt.work
            .observe_worker_stall(
                rt.work_context().ports,
                &task,
                &StallWatchdogConfig::default(),
                now
            )
            .await
    );
    assert_eq!(
        rt.work
            .run_owned_execution_stalls(rt.work_context().ports, now)
            .await,
        0
    );
    assert!(rt.store.owned_task_stall(id, now).unwrap().is_none());
}

#[tokio::test]
async fn host_retry_waits_suppress_worker_and_owner_stall_alerts() {
    use crate::llm_runner_consumer::run_awaits_tests::host_retry_waits::{envelope, CAPTURES};
    use crate::worker_liveness::stall_watchdog::StallWatchdogConfig;

    for capture in &CAPTURES {
        let id = format!("bg_host_retry_{}", capture.host);
        let session = format!("ses_{id}");
        let rt = owned_runner_stall_fixture(&id);
        *rt.work.llm_runner_status_override.lock().unwrap() = None;
        let consumer =
            crate::llm_runner_consumer::broca_generation_tests::consumer(&envelope(capture.status));
        rt.work.set_llm_runner_consumer_for_test(Arc::new(consumer));
        let ports = rt.work_context().ports;
        let task = rt.store.get_task(&id).unwrap().unwrap();
        let at = capture.next_ms - 1;

        assert!(
            rt.work.worker_runner_wait(ports, &task, &session, at).await,
            "{}",
            capture.host
        );
        assert!(
            !rt.work
                .observe_worker_stall(ports, &task, &StallWatchdogConfig::default(), at)
                .await,
            "{}: active retry is not a worker stall",
            capture.host
        );
        assert_eq!(
            rt.work.run_owned_execution_stalls(ports, at).await,
            0,
            "{}",
            capture.host
        );
        assert!(
            rt.store.owned_task_stall(&id, at).unwrap().is_none(),
            "{}",
            capture.host
        );

        let connection = rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap();
        let waits: i64 = connection.query_row("SELECT count(*) FROM owned_execution_movement WHERE kind='wait:task' AND execution_id=?1",
                [&id], |row| row.get(0)).unwrap();
        assert_eq!(
            waits, 1,
            "{}: the due scan must record a live runner wait",
            capture.host
        );
        let task = rt.store.get_task(&id).unwrap().unwrap();
        assert_eq!(
            task.task_state.as_deref(),
            Some("running"),
            "{}",
            capture.host
        );
        assert_eq!(
            crate::llm_runner_consumer::parse_run_state(&task)
                .active_run_id
                .as_deref(),
            Some("run_model_progress"),
            "{}",
            capture.host
        );
    }
}

#[tokio::test]
async fn thalamus_capacity_pause_suppresses_worker_stall() {
    use crate::llm_runner_consumer::run_awaits::LlmRunnerRunAwaits;
    use crate::llm_runner_consumer::LlmRunnerLineageRunState;
    use prefrontal_core_store::owned_execution_stall::QUIET_MS;
    use sha2::{Digest, Sha256};
    let bytes = include_bytes!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../test-vectors/thalamus-routing-capacity-v1/run.status.paused.json"
    ));
    let sums = include_str!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../test-vectors/thalamus-routing-capacity-v1/SHA256SUMS"
    ));
    let digest = format!("{:x}", Sha256::digest(bytes));
    assert_eq!(
        digest,
        "40b324c3564d1ddd9dc1836ce916b04af5def97d1aac543899bd670e3cf9d554"
    );
    assert_eq!(sums, format!("{digest}  run.status.paused.json\n"));

    let reply = [b"{\"result\":".as_slice(), bytes.as_slice(), b"}"].concat();
    let id = "bg_owned_capacity_pause";
    let session = format!("ses_{id}");
    let rt = owned_runner_stall_fixture(id);
    *rt.work.llm_runner_status_override.lock().unwrap() = None;
    let consumer = Arc::new(crate::llm_runner_consumer::broca_generation_tests::consumer(&reply));
    rt.work.set_llm_runner_consumer_for_test(consumer.clone());
    let snapshot = consumer
        .status_snapshot(
            &rt.core_ctx.project_root,
            &session,
            Some("run_model_progress"),
        )
        .await
        .unwrap();
    assert_eq!(snapshot.state, Some(LlmRunnerLineageRunState::Paused));
    assert_eq!(snapshot.reason.as_deref(), Some("concurrency_full"));

    let at = STALL_WATCH_NOW + QUIET_MS;
    assert_eq!(
        rt.work
            .run_owned_execution_stalls(rt.work_context().ports, at)
            .await,
        0,
        "a due worker waiting for runner capacity must not emit a stall"
    );
    let later = STALL_WATCH_NOW + 180 * 60_000;
    assert_eq!(
        rt.work
            .run_owned_execution_stalls(rt.work_context().ports, later)
            .await,
        0,
        "capacity waits are not subject to the held-tool reply bound"
    );
    assert!(rt.store.owned_task_stall(id, later).unwrap().is_none());
    let task = rt.store.get_task(id).unwrap().unwrap();
    assert_eq!(task.task_state.as_deref(), Some("running"));
    assert_eq!(
        crate::llm_runner_consumer::parse_run_state(&task)
            .active_run_id
            .as_deref(),
        Some("run_model_progress")
    );
    let connection = rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap();
    let waits: i64 = connection.query_row("SELECT count(*) FROM owned_execution_movement WHERE kind='wait:task' AND execution_id=?1",
            [id], |row| row.get(0)).unwrap();
    assert_eq!(waits, 1, "the due scan must record a live runner wait");
    assert_eq!(
        snapshot.awaits,
        Some(LlmRunnerRunAwaits {
            party: "runner".into(),
            reason: Some("concurrency_full".into()),
            since_ms: 1_795_342_184_183,
            next_ms: Some(1_795_342_190_183),
            deadline_ms: None,
        })
    );
}

#[tokio::test(start_paused = true)]
async fn restart_samples_are_live_worker_waits_not_owned_stalls() {
    use prefrontal_base::runner_restart_resume_samples as samples;
    for body in [
        samples::RUN_STATUS,
        samples::BROCA_PAUSED_STATUS,
        samples::BROCA_ORPHAN_STATUS,
    ] {
        assert_live_restart_wait(body).await;
    }
}

async fn assert_live_restart_wait(body: &[u8]) {
    use crate::llm_runner_consumer::LlmRunnerPauseReason;
    use prefrontal_core_store::owned_execution_stall::QUIET_MS;
    let reply = [b"{\"result\":".as_slice(), body, b"}"].concat();
    let id = "bg_owned_restart_pause";
    let rt = owned_runner_stall_fixture(id);
    *rt.work.llm_runner_status_override.lock().unwrap() = None;
    let consumer = Arc::new(crate::llm_runner_consumer::broca_generation_tests::consumer(&reply));
    rt.work.set_llm_runner_consumer_for_test(consumer.clone());
    let session = format!("ses_{id}");
    let run = "run_model_progress";
    let snapshot = consumer
        .status_snapshot(&rt.core_ctx.project_root, &session, Some(run))
        .await
        .unwrap();
    assert_eq!(snapshot.pause_reason, Some(LlmRunnerPauseReason::Restart));
    assert!(!snapshot.is_account_limit_pause());
    let awaits = snapshot.awaits.as_ref().unwrap();
    assert_eq!(awaits.party, "runner");
    assert_eq!(awaits.reason.as_deref(), Some("restart"));
    assert!(awaits.next_ms.is_none() && awaits.deadline_ms.is_none());
    let context = rt.work_context();
    let ports = context.ports;
    let at = STALL_WATCH_NOW + QUIET_MS;
    assert!(
        rt.work
            .worker_runner_wait(
                ports,
                &rt.store.get_task(id).unwrap().unwrap(),
                &session,
                at
            )
            .await
    );
    assert_eq!(rt.work.run_owned_execution_stalls(ports, at).await, 0);
    assert!(rt.store.owned_task_stall(id, at).unwrap().is_none());
    let task = rt.store.get_task(id).unwrap().unwrap();
    assert_eq!(task.task_state.as_deref(), Some("running"));
    assert_eq!(
        crate::llm_runner_consumer::parse_run_state(&task)
            .active_run_id
            .as_deref(),
        Some(run)
    );
    let connection = rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap();
    let waits: i64 = connection.query_row("SELECT count(*) FROM owned_execution_movement WHERE kind='wait:task' AND execution_id=?1",
            [id], |row| row.get(0)).unwrap();
    assert_eq!(waits, 1, "the due scan must record a live runner wait");
}

#[tokio::test]
async fn restart_samples_worker_rereads_after_an_unrecorded_end_refusal() {
    use prefrontal_base::runner_restart_resume_samples as samples;
    use prefrontal_base::test_support::runner::ScriptedBroca;
    use std::sync::atomic::{AtomicUsize, Ordering};

    let refusal: Value = serde_json::from_slice(include_bytes!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../test-vectors/broca-restart-resume-v1/05-crash-orphan.stored-read-refusal.json"
    )))
    .unwrap();
    assert_eq!(refusal["serve_error"], "Open");
    // The capture records the serve error, not the RPC envelope for a transient open refusal.
    let rpc_error = json!({"code":"transient", "message":refusal["message"],
            "detail":{"class":refusal["class"]}});
    let paused: Value = serde_json::from_slice(samples::BROCA_ORPHAN_STATUS).unwrap();
    let reads = Arc::new(AtomicUsize::new(0));
    let calls = reads.clone();
    let wire = ScriptedBroca::new(Arc::new(move |_, request| {
        assert_eq!(request["method"], "run.status");
        let reply = if request["params"]["run_id"].is_null() {
            // An idle session does not settle the worker's known run; read that run directly.
            Ok(json!({"state":"idle"}))
        } else {
            assert_eq!(request["params"]["run_id"], samples::BROCA_RUN_ID);
            if calls.fetch_add(1, Ordering::SeqCst) == 0 {
                Err(rpc_error.clone())
            } else {
                Ok(paused.clone())
            }
        };
        Box::pin(async move { reply })
    }));
    let id = "bg_unrecorded_restart_end";
    let rt = owned_runner_stall_fixture(id);
    let session = format!("ses_{id}");
    rt.store
        .set_task_substrate_run_json(
            id,
            Some(
                &json!({"active_run_id":samples::BROCA_RUN_ID,
            "latest_run_id":samples::BROCA_RUN_ID})
                .to_string(),
            ),
            STALL_WATCH_NOW,
        )
        .unwrap();
    *rt.work.llm_runner_status_override.lock().unwrap() = None;
    rt.work.set_llm_runner_consumer_for_test(wire.consumer());
    let context = rt.work_context();
    let task = rt.store.get_task(id).unwrap().unwrap();
    let err = rt
        .work
        .llm_runner_status_snapshot_for_task(context.ports, &task, &session)
        .await
        .unwrap_err();
    assert!(err.message.contains("run_end_unrecorded"), "{err:?}");
    let task = rt.store.get_task(id).unwrap().unwrap();
    assert_eq!(task.task_state.as_deref(), Some("running"));
    assert_eq!(
        crate::llm_runner_consumer::parse_run_state(&task)
            .active_run_id
            .as_deref(),
        Some(samples::BROCA_RUN_ID)
    );
    assert!(
        rt.work
            .worker_runner_wait(context.ports, &task, &session, STALL_WATCH_NOW)
            .await
    );
    assert_eq!(reads.load(Ordering::SeqCst), 2);
}

#[tokio::test(start_paused = true)]
async fn captured_broca_capacity_pause_keeps_the_same_worker_run_through_its_grace() {
    use crate::llm_runner_consumer::LlmRunnerLineageRunState;
    let bytes = include_bytes!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../test-vectors/broca-capacity-refusal-1125b/continuation-paused.run.status.json"
    ));
    let id = "bg_broca_owned_capacity_pause";
    let session = format!("ses_{id}");
    let rt = owned_runner_stall_fixture(id);
    *rt.work.llm_runner_status_override.lock().unwrap() = None;
    let consumer = Arc::new(crate::llm_runner_consumer::broca_generation_tests::consumer(bytes));
    rt.work.set_llm_runner_consumer_for_test(consumer.clone());
    let run = "run_model_progress";
    let snapshot = consumer
        .status_snapshot(&rt.core_ctx.project_root, &session, Some(run))
        .await
        .unwrap();
    assert_eq!(snapshot.state, Some(LlmRunnerLineageRunState::Paused));
    let wake = snapshot.awaits.as_ref().unwrap().next_ms.unwrap() as i64;
    for at in [wake - 1, wake + 599_999] {
        assert!(
            rt.work
                .worker_runner_wait(
                    rt.work_context().ports,
                    &rt.store.get_task(id).unwrap().unwrap(),
                    &session,
                    at
                )
                .await
        );
        assert_eq!(
            rt.work
                .run_owned_execution_stalls(rt.work_context().ports, at)
                .await,
            0
        );
        assert!(rt.store.owned_task_stall(id, at).unwrap().is_none());
    }
    let task = rt.store.get_task(id).unwrap().unwrap();
    assert_eq!(task.task_state.as_deref(), Some("running"));
    assert_eq!(
        crate::llm_runner_consumer::parse_run_state(&task)
            .active_run_id
            .as_deref(),
        Some(run)
    );
    assert!(!snapshot.runner_wait_at(wake + 600_000));
}

#[tokio::test]
async fn owned_execution_stall_alerts_once_for_overdue_held_tool() {
    let id = "bg_overdue_held_tool";
    let rt = owned_runner_stall_fixture(id);
    let now = STALL_WATCH_NOW;
    let scan = |minutes: i64| {
        rt.work
            .run_owned_execution_stalls(rt.work_context().ports, now + minutes * 60_000)
    };
    *rt.work.llm_runner_status_override.lock().unwrap() = Some(
        crate::llm_runner_consumer::decode_run_status_with_held_calls_for_test(
            json!({
                "state":"active", "run_id":"run_model_progress", "reason":"tool_held",
                "awaits":{"party":"runner", "reason":"tool_held", "since_ms":now},
                "held_calls":[{"call_key":"open-call", "tool":"codemode", "provider":"basal",
                    "reason":"running", "held_at_ms":now}]
            }),
            true,
        ),
    );

    assert_eq!(
        scan(50).await,
        0,
        "an unknown reply bound gives the tool one hour"
    );
    assert_eq!(
        scan(60).await,
        1,
        "an overdue tool wait must alert the owner"
    );
    let stall = rt
        .store
        .owned_task_stall(id, now + 60 * 60_000)
        .unwrap()
        .unwrap();
    assert_eq!(stall.since_ms, now + 60 * 60_000);
    assert_eq!(stall.reason, "held_tool_reply_overdue");
    assert_eq!(scan(61).await, 0);
    assert_eq!(
        scan(180).await,
        0,
        "the same open tool call must not alert again"
    );
    let connection = rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap();
    let notices: i64 = connection
        .query_row(
            "SELECT count(*) FROM inbox_item WHERE family='owned_execution_stall'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(notices, 1);
}

#[tokio::test]
async fn owned_execution_stall_uses_the_held_tools_declared_reply_bound() {
    let id = "bg_bounded_held_tool";
    let rt = owned_runner_stall_fixture(id);
    let now = STALL_WATCH_NOW;
    let scan = |minutes: i64| {
        rt.work
            .run_owned_execution_stalls(rt.work_context().ports, now + minutes * 60_000)
    };
    let connection = rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap();
    let plan = json!({"composition":{"providers":[{"provider":"basal", "tools":[
        {"name":"codemode", "reply":{"max_ms":30 * 60_000}}
    ]}]}});
    connection
        .execute(
            "UPDATE manager_task SET substrate_run_json=json_set(substrate_run_json,
            '$.refreshed_plan',json(?2)) WHERE background_task_id=?1",
            rusqlite::params![id, plan.to_string()],
        )
        .unwrap();
    *rt.work.llm_runner_status_override.lock().unwrap() = Some(
        crate::llm_runner_consumer::decode_run_status_with_held_calls_for_test(
            json!({
                "state":"active", "run_id":"run_model_progress",
                "held_calls":[{"call_key":"open-call", "tool":"codemode", "provider":"basal",
                    "reason":"running", "held_at_ms":now}]
            }),
            true,
        ),
    );

    assert_eq!(scan(34).await, 0);
    assert_eq!(
        scan(35).await,
        1,
        "the declared bound gets a five-minute margin"
    );
    assert_eq!(scan(180).await, 0);
}

#[tokio::test]
async fn active_runner_awaits_without_held_calls_suppresses_worker_stall() {
    use crate::llm_runner_consumer::decode_run_status_reply_for_test;
    use prefrontal_core_store::owned_execution_stall::QUIET_MS;
    let id = "bg_active_runner_awaits";
    let rt = owned_runner_stall_fixture(id);
    let snapshot = decode_run_status_reply_for_test(json!({
        "state":"active", "run_id":"run_model_progress",
        "awaits":{"party":"runner", "reason":"provider_retry", "since_ms":STALL_WATCH_NOW}
    }));
    assert!(snapshot.held_calls.is_empty());
    *rt.work.llm_runner_status_override.lock().unwrap() = Some(snapshot);

    let at = STALL_WATCH_NOW + QUIET_MS;
    assert_eq!(
        rt.work
            .run_owned_execution_stalls(rt.work_context().ports, at)
            .await,
        0
    );
    assert!(rt.store.owned_task_stall(id, at).unwrap().is_none());
    let connection = rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap();
    let waits: i64 = connection.query_row("SELECT count(*) FROM owned_execution_movement WHERE kind='wait:task' AND execution_id=?1",
            [id], |row| row.get(0)).unwrap();
    assert_eq!(waits, 1, "the due scan must record the active runner wait");
}

#[tokio::test]
async fn active_runner_awaits_expired_deadline_allows_worker_stall() {
    use crate::llm_runner_consumer::decode_run_status_reply_for_test;
    use prefrontal_core_store::owned_execution_stall::QUIET_MS;
    let id = "bg_expired_runner_awaits";
    let rt = owned_runner_stall_fixture(id);
    let due = STALL_WATCH_NOW + QUIET_MS;
    let deadline = due + 300_000;
    let snapshot = decode_run_status_reply_for_test(json!({
        "state":"active", "run_id":"run_model_progress",
        "awaits":{"party":"runner", "reason":"provider_retry", "since_ms":STALL_WATCH_NOW,
                  "deadline_ms":deadline}
    }));
    assert!(snapshot.held_calls.is_empty());
    *rt.work.llm_runner_status_override.lock().unwrap() = Some(snapshot);

    assert_eq!(
        rt.work
            .run_owned_execution_stalls(rt.work_context().ports, due)
            .await,
        0,
        "the future deadline protects a due worker"
    );
    assert_eq!(
        rt.work
            .run_owned_execution_stalls(rt.work_context().ports, deadline)
            .await,
        0,
        "leaving the wait restarts the quiet clock"
    );
    let at = deadline + QUIET_MS;
    assert_eq!(
        rt.work
            .run_owned_execution_stalls(rt.work_context().ports, at)
            .await,
        1,
        "the expired deadline must no longer hide a quiet worker"
    );
    let stall = rt.store.owned_task_stall(id, at).unwrap().unwrap();
    assert_eq!(stall.since_ms, at);
    assert_eq!(stall.reason, "no_movement");
}

#[tokio::test]
async fn owned_execution_stall_runner_wait_restarts_quiet_clock() {
    use prefrontal_core_store::owned_execution_stall::QUIET_MS;
    for tool_in_flight in [false, true] {
        let id = "bg_owned_runner_wait";
        let rt = owned_runner_stall_fixture(id);
        let session = format!("ses_{id}");
        let now = STALL_WATCH_NOW;
        if tool_in_flight {
            rt.store
                .record_owned_tool_wait(&session, Some("run_model_progress"), Some(now), None)
                .unwrap();
        }
        *rt.work.llm_runner_status_override.lock().unwrap() = Some(
            crate::llm_runner_consumer::decode_run_status_with_held_calls_for_test(
                json!({
                    "state":"paused", "run_id":"run_model_progress",
                    "held_calls":[{"call_key":"build", "tool":"bash", "provider":"aft",
                        "reason":"consent", "held_at_ms":now}]
                }),
                true,
            ),
        );
        for minutes in [0, 15, 35, 50] {
            assert_eq!(
                rt.work
                    .run_owned_execution_stalls(rt.work_context().ports, now + minutes * 60_000)
                    .await,
                0,
                "a consent wait has its first hour ({minutes} minutes, tool={tool_in_flight})"
            );
        }
        let c = rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap();
        assert_eq!(
            c.query_row(
                "SELECT count(*) FROM inbox_item WHERE family='owned_execution_stall'",
                [],
                |r| r.get::<_, i64>(0)
            )
            .unwrap(),
            0
        );
        assert_eq!(c.query_row("SELECT count(*) FROM owned_execution_movement WHERE kind='wait:task' AND execution_id=?1",
                [id], |r| r.get::<_, i64>(0)).unwrap(), 1, "wait tracking must survive a core restart");

        let ended = now + 59 * 60_000;
        *rt.work.llm_runner_status_override.lock().unwrap() = Some(
            crate::llm_runner_consumer::decode_run_status_reply_for_test(json!({
                "state":"active", "run_id":"run_model_progress", "held_calls":[]
            })),
        );
        // The old tool observation can outlive the held status until the
        // ordinary watchdog reads the result. It must not alert on release.
        assert_eq!(
            rt.work
                .run_owned_execution_stalls(rt.work_context().ports, ended)
                .await,
            0
        );
        assert_eq!(c.query_row("SELECT count(*) FROM owned_execution_movement WHERE kind='wait:task' AND execution_id=?1",
                [id], |r| r.get::<_, i64>(0)).unwrap(), 0);
        assert!(rt.store.owned_task_stall(id, ended).unwrap().is_none());
        // Close the stale observation without adding result movement: the
        // wait transition itself must have restarted the quiet clock.
        rt.store
            .record_owned_tool_wait(&session, Some("run_model_progress"), None, None)
            .unwrap();
        assert_eq!(
            rt.work
                .run_owned_execution_stalls(rt.work_context().ports, ended + QUIET_MS - 60_000)
                .await,
            0
        );
        assert!(rt
            .store
            .owned_task_stall(id, ended + QUIET_MS - 1)
            .unwrap()
            .is_none());
        assert_eq!(
            rt.work
                .run_owned_execution_stalls(rt.work_context().ports, ended + QUIET_MS)
                .await,
            1
        );
        let stall = rt
            .store
            .owned_task_stall(id, ended + QUIET_MS)
            .unwrap()
            .unwrap();
        assert_eq!(stall.since_ms, ended + QUIET_MS);
        assert_eq!(stall.reason, "no_movement");
        assert_eq!(
            c.query_row(
                "SELECT count(*) FROM inbox_item WHERE family='owned_execution_stall'",
                [],
                |r| r.get::<_, i64>(0)
            )
            .unwrap(),
            1
        );
    }
}

#[tokio::test]
async fn broca_run_awaits_held_ask_without_a_question_tells_its_owner() {
    for body in crate::broca_run_awaits_samples::pair("held", "run.status") {
        let id = "bg_owned_broca_awaits";
        let rt = owned_runner_stall_fixture(id);
        let mut snapshot =
            crate::llm_runner_consumer::decode_run_status_with_held_calls_for_test(body, true);
        snapshot.run_id = Some("run_model_progress".into());
        // Keep the real before/after status shapes, but exercise a tool that waits on the
        // parent. No question is recorded, so nothing else tells the owner about the call.
        assert_eq!(snapshot.held_calls.len(), 1);
        snapshot.held_calls[0].tool = "ask".into();
        snapshot.held_calls[0].held_at_ms = STALL_WATCH_NOW as u64;
        *rt.work.llm_runner_status_override.lock().unwrap() = Some(snapshot);
        for (minutes, told) in [(0, 0), (15, 0), (59, 0), (60, 1), (419, 0), (420, 1)] {
            let at = STALL_WATCH_NOW + minutes * 60_000;
            assert_eq!(
                rt.work
                    .run_owned_execution_stalls(rt.work_context().ports, at)
                    .await,
                told,
                "{minutes}"
            );
            assert_eq!(
                rt.store.owned_task_stall(id, at).unwrap().is_some(),
                minutes >= 60
            );
        }
        let connection = rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap();
        let notices: i64 = connection
            .query_row(
                "SELECT count(*) FROM inbox_item WHERE family='owned_execution_stall'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(notices, 2);
        let waits: i64 = connection.query_row("SELECT count(*) FROM owned_execution_movement WHERE kind='wait:task' AND execution_id=?1", [id], |row| row.get(0)).unwrap();
        assert_eq!(waits, 1, "the scan must actually record the held wait");
    }
}

#[tokio::test]
async fn owned_execution_stall_quiet_runner_still_alerts_at_fifteen_minutes() {
    use prefrontal_core_store::owned_execution_stall::QUIET_MS;
    let id = "bg_owned_quiet_runner";
    let rt = owned_runner_stall_fixture(id);
    let now = STALL_WATCH_NOW;
    assert_eq!(
        rt.work
            .run_owned_execution_stalls(rt.work_context().ports, now)
            .await,
        0
    );
    assert_eq!(
        rt.work
            .run_owned_execution_stalls(rt.work_context().ports, now + QUIET_MS)
            .await,
        1
    );
    assert_eq!(
        rt.store
            .owned_task_stall(id, now + QUIET_MS)
            .unwrap()
            .unwrap()
            .since_ms,
        now + QUIET_MS
    );
}

#[tokio::test]
async fn owned_execution_stall_pass_with_nothing_due_never_reads_full_tasks() {
    use prefrontal_core_store::owned_execution_stall::QUIET_MS;
    let rt = owned_runner_stall_fixture("bg_owned_not_due");
    let now = STALL_WATCH_NOW;
    for at in [now, now + QUIET_MS - 60_000] {
        assert_eq!(
            rt.work
                .run_owned_execution_stalls(rt.work_context().ports, at)
                .await,
            0
        );
        assert_eq!(
            rt.work.owned_stall_monitor.task_reads(),
            0,
            "neither the scan loop nor worker_runner_wait may read a full task before it is due"
        );
    }
    assert_eq!(
        rt.work
            .pause_ingress_probe
            .status_reads
            .load(Ordering::SeqCst),
        0
    );
    assert_eq!(
        rt.work
            .run_owned_execution_stalls(rt.work_context().ports, now + QUIET_MS)
            .await,
        1
    );
    assert_eq!(
        rt.work.owned_stall_monitor.task_reads(),
        2,
        "the counter must cover both full reads once the task is due"
    );
}

/// The idle-Mason pass reads every non-terminal task. A slow read must not
/// hold the async worker: other futures keep running while it waits.
#[tokio::test]
async fn idle_mason_pass_reads_tasks_off_the_async_worker() {
    let (rt, _item) = idle_mason_fixture();
    let ticks = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let ticker = {
        let ticks = Arc::clone(&ticks);
        tokio::spawn(async move {
            loop {
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
                ticks.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            }
        })
    };
    tokio::task::yield_now().await;
    rt.store.set_next_store_read_delay_for_test(500);
    rt.recover_idle_masons(901_000, None).await;
    let during = ticks.load(std::sync::atomic::Ordering::SeqCst);
    ticker.abort();
    assert!(
        during >= 10,
        "only {during} ticks ran while the idle pass read the store"
    );
}

#[tokio::test]
async fn idle_mason_notifies_once_then_backs_off_and_exposes_idle_status() {
    let (rt, item) = idle_mason_fixture();
    rt.recover_idle_masons(901_000, None).await;
    assert!(idle_mason_notices(&rt).is_empty());
    let first = 901_001;
    rt.recover_idle_masons(first, None).await;
    let notices = idle_mason_notices(&rt);
    assert_eq!(notices.len(), 1);
    assert!(
        notices[0].contains("bg_idle_notice") && notices[0].contains(&item),
        "{}",
        notices[0]
    );
    assert!(
        notices[0].contains("Waiting for the comment review.") && notices[0].contains("15 minutes")
    );
    let task = rt.store.get_task("bg_idle_notice").unwrap().unwrap();
    assert_eq!(
        crate::worker_liveness::idle_wait::display(&task, first).as_deref(),
        Some("idle 15m")
    );
    let mut previous = task;
    let mut previous_count = 1;
    for (elapsed, count) in [
        (1, 1),
        (60_000, 1),
        (1_799_999, 1),
        (1_800_000, 2),
        (5_399_999, 2),
        (5_400_000, 3),
        (12_600_000, 4),
        (27_000_000, 5),
        (41_400_000, 6),
    ] {
        let now = first + elapsed;
        rt.recover_idle_masons(now, None).await;
        assert_eq!(idle_mason_notices(&rt).len(), count, "at elapsed {elapsed}");
        let current = rt.store.get_task("bg_idle_notice").unwrap().unwrap();
        if count == previous_count {
            assert_eq!(
                current.row_version, previous.row_version,
                "no write at elapsed {elapsed}"
            );
            assert_eq!(current.progress_json, previous.progress_json);
        }
        if elapsed == 60_000 {
            assert_eq!(
                crate::worker_liveness::idle_wait::display(&current, now).as_deref(),
                Some("idle 16m")
            );
        }
        previous = current;
        previous_count = count;
    }
}

#[tokio::test]
async fn idle_mason_clears_from_fresh_progress_without_loading_the_run() {
    use prefrontal_core_store::task_run_heartbeat::run_parses_on_this_thread;
    let (rt, _) = idle_mason_fixture();
    let id = "bg_idle_notice";
    let run = json!({"fixturePadding": "x".repeat(250_000)}).to_string();
    rt.store
        .set_task_substrate_run_json(id, Some(&run), 2_000)
        .unwrap();
    record_worker_parent_wait_ask(&rt, id, "broca:idle-notice", "ask_idle", 2_001);
    let before = rt.store.get_task(id).unwrap().unwrap();
    assert!(before
        .substrate_run_json
        .as_ref()
        .is_some_and(|raw| raw.len() >= 250_000));

    // The open ask takes the clear path before status reads. Supply the
    // census so the test measures the clear and not the census load.
    let parses = run_parses_on_this_thread();
    rt.recover_idle_masons_from(3_000_000, std::slice::from_ref(&before))
        .await;
    assert_eq!(
        run_parses_on_this_thread(),
        parses,
        "an absent flag must not load the run"
    );
    assert_eq!(
        rt.store.get_task(id).unwrap().unwrap().row_version,
        before.row_version
    );

    let update = TaskStateUpdate {
        progress_json: Some(json!({"idleWait":{"since":1_000},"other":{"kept":true}}).to_string()),
        ..Default::default()
    };
    assert!(matches!(
        rt.store
            .update_task_state(id, &update, before.row_version, 3_000_001)
            .unwrap(),
        TaskCasOutcome::Applied { .. }
    ));
    // The census predates another writer's update. Clear the current flag
    // and leave the other writer's key intact.
    let parses = run_parses_on_this_thread();
    rt.recover_idle_masons_from(3_000_002, &[before]).await;
    assert_eq!(
        run_parses_on_this_thread(),
        parses,
        "a progress-only clear must not load the run"
    );
    let task = rt.store.get_task(id).unwrap().unwrap();
    let progress: Value = serde_json::from_str(task.progress_json.as_deref().unwrap()).unwrap();
    assert_eq!(progress, json!({"other":{"kept":true}}));
}

#[tokio::test]
async fn idle_mason_paused_or_own_open_ask_does_not_notify() {
    let (paused, _) = idle_mason_fixture();
    // An idle episode of before the pause stays in the row, which a pause freezes.
    paused
        .work
        .edit_running_task_progress("bg_idle_notice", None, 1_999, |progress| {
            progress.insert("idleWait".into(), json!({"since": 1_000}));
            true
        });
    assert!(paused
        .store
        .record_task_pause("bg_idle_notice", "ses_parent", "owner hold", None, 2_000)
        .unwrap());
    paused.recover_idle_masons(3_000_000, None).await;
    assert!(idle_mason_notices(&paused).is_empty());
    let findings = paused.diagnostics_findings_op(json!({})).await.unwrap();
    assert!(!findings.to_string().contains("idle_masons"), "{findings}");
    let (asking, _) = idle_mason_fixture();
    record_worker_parent_wait_ask(
        &asking,
        "bg_idle_notice",
        "broca:idle-notice",
        "ask_idle",
        2_000,
    );
    asking.recover_idle_masons(3_000_000, None).await;
    assert!(idle_mason_notices(&asking).is_empty());
    let (user_asking, _) = idle_mason_fixture();
    let input: prefrontal_core::ask::types::RecordAskInput = serde_json::from_value(json!({
        "requestID":"ask_user_idle", "recipientKind":"user", "askerSessionID":"broca:idle-notice",
        "taskID":"bg_idle_notice", "question":"Proceed?", "askedAt":2_000
    }))
    .unwrap();
    AskStore::record(user_asking.store.as_ref(), &input).unwrap();
    user_asking.recover_idle_masons(3_000_000, None).await;
    assert!(idle_mason_notices(&user_asking).is_empty());
}

#[tokio::test]
async fn idle_mason_whose_prompt_waits_for_an_account_is_not_idle() {
    let (rt, _) = idle_mason_fixture();
    let deadline = 4_000_000;
    rusqlite::Connection::open(&rt.core_ctx.sqlite_path)
        .unwrap()
        .execute(
            "INSERT INTO effect_intent(effect_id,task_id,effect_type,target_session,owner_provider,
                  intent_epoch,payload_json,status,error_json,created_at,next_reconcile_at,hold_reason)
             VALUES('follow-up-bg_idle_notice-r2','bg_idle_notice','prompt_session','broca:idle-notice',
                  'broca',0,'{}','outcome_unknown',?1,1000,3600000,'account_wait')",
            [json!({"routingWait": {
                "reason":"account_limit_exhausted", "retry_at":3_600_000, "deadline":deadline
            }})
            .to_string()],
        )
        .unwrap();
    let idle = |now| {
        let task = rt.store.get_task("bg_idle_notice").unwrap().unwrap();
        crate::worker_liveness::idle_wait::display(&task, now)
    };
    rt.recover_idle_masons(3_000_000, None).await;
    assert_eq!((idle(3_000_000), idle_mason_notices(&rt).len()), (None, 0));
    // The wait has ended, and nothing brings the prompt any more.
    rt.recover_idle_masons(deadline, None).await;
    assert!(idle(deadline).is_some());
    assert_eq!(idle_mason_notices(&rt).len(), 1);
}

#[tokio::test]
async fn idle_mason_own_running_sidekick_suppresses_notice_until_it_finishes() {
    // The mason has been idle for 20 minutes, but its own detached
    // sidekick is still running: a live wait core already knows about.
    let (rt, _) = idle_mason_fixture();
    crate::sidekick_test_fixtures::seed_sidekick_item(
        &rt.store,
        "sk_idle_wait",
        "broca:idle-notice",
        1_100_000,
    );
    rt.recover_idle_masons(1_201_000, None).await;
    assert!(
        idle_mason_notices(&rt).is_empty(),
        "a live sidekick wait suppresses the notice"
    );
    // A finished answer not yet delivered holds the reminder for ten minutes,
    // and the fifteen-minute clock restarts when the answer reaches the worker.
    crate::sidekick_test_fixtures::finish_sidekick_item(
        &rt.store,
        "sk_idle_wait",
        "Review complete",
        1_201_000,
    );
    rt.recover_idle_masons(1_741_000, None).await;
    assert!(
        idle_mason_notices(&rt).is_empty(),
        "an undelivered answer still holds inside its grace"
    );
    assert!(
        rt.store
            .read_sidekick_item("sk_idle_wait", "broca:idle-notice", Some(1_741_000))
            .unwrap()
            .1
    );
    rt.recover_idle_masons(2_641_001, None).await;
    let notices = idle_mason_notices(&rt);
    assert_eq!(
        notices.len(),
        1,
        "the clock restarts from delivery: {notices:?}"
    );
}

#[tokio::test]
async fn idle_mason_ignores_another_mason_but_its_own_late_sidekick_still_holds() {
    // Another mason's running sidekick never exempts this one.
    let (rt, _) = idle_mason_fixture();
    seed_unconditional_completion_sweep_task_created_at(
        &rt,
        "bg_idle_other",
        "broca:other-mason",
        "running",
        1_000,
        None,
        None,
        1_000,
    );
    crate::sidekick_test_fixtures::seed_sidekick_item(
        &rt.store,
        "sk_other_mason",
        "broca:other-mason",
        1_100_000,
    );
    rt.recover_idle_masons(901_001, None).await;
    assert_eq!(
        idle_mason_notices(&rt).len(),
        1,
        "another mason's wait must not suppress"
    );
    // Its own request is a live wait regardless of the request's age.
    let (past, _) = idle_mason_fixture();
    crate::sidekick_test_fixtures::seed_sidekick_item(
        &past.store,
        "sk_idle_past",
        "broca:idle-notice",
        1_000,
    );
    past.recover_idle_masons(2_500_001, None).await;
    assert!(
        idle_mason_notices(&past).is_empty(),
        "a long-running wait still suppresses reminders"
    );
}

#[tokio::test]
async fn idle_mason_notice_names_refused_parent_answer_and_known_remedy() {
    let (rt, item) = idle_mason_fixture();
    use prefrontal_core_store::inbox::{CoreNotice, InboxTarget};
    rt.store
        .inbox_insert_core_notice(
            &InboxTarget::Worker("bg_idle_notice".into()),
            &CoreNotice {
                family: "parent_answer_to_worker",
                idempotency_key: "idle-parent-answer".into(),
                text: "You may continue".into(),
                read_more: "work show".into(),
                source: json!({}),
                template: None,
                slots: Default::default(),
                replace_key: None,
                attention: cortexkit_role_agent_inbox::post::Attention::Wake,
            },
            2_000,
        )
        .unwrap();
    let held = rt
        .store
        .inbox_pending_items(&InboxTarget::Worker("bg_idle_notice".into()))
        .unwrap();
    let conn = rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap();
    conn.execute("INSERT INTO inbox_target_refusal(item_id,reason,created_at_ms) VALUES(?1,'plan_unavailable: original refusal',2000)", [&held[0].item_id]).unwrap();
    rt.recover_idle_masons(902_001, None).await;
    let notices = idle_mason_notices(&rt);
    assert_eq!(notices.len(), 1);
    for expected in [
        &held[0].item_id,
        "parent_answer_to_worker",
        "plan_unavailable: original refusal",
        &item,
    ] {
        assert!(
            notices[0].contains(expected),
            "missing {expected}: {}",
            notices[0]
        );
    }
    let task = rt.store.get_task("bg_idle_notice").unwrap().unwrap();
    let remedy = crate::llm_runner_consumer::mason_plan_wake_refusal(&task, Some(&item)).unwrap();
    let payload: Value = serde_json::from_str(&notices[0]).unwrap();
    assert!(payload["parts"][0]["text"]
        .as_str()
        .unwrap()
        .contains(&remedy));
}

#[tokio::test]
async fn idle_mason_active_run_or_finished_worker_stops_notices() {
    let (rt, _) = idle_mason_fixture();
    rt.recover_idle_masons(901_001, None).await;
    *rt.work.llm_runner_status_override.lock().unwrap() =
        Some(crate::llm_runner_consumer::LlmRunnerStatusSnapshot {
            state: Some(crate::llm_runner_consumer::LlmRunnerLineageRunState::Active),
            ..Default::default()
        });
    rt.recover_idle_masons(3_000_000, None).await;
    assert_eq!(idle_mason_notices(&rt).len(), 1);
    let task = rt.store.get_task("bg_idle_notice").unwrap().unwrap();
    assert!(crate::worker_liveness::idle_wait::display(&task, 3_000_000).is_none());
    rt.store
        .update_task_state(
            "bg_idle_notice",
            &TaskStateUpdate {
                task_state: Some("completed".into()),
                ..Default::default()
            },
            task.row_version,
            3_000_001,
        )
        .unwrap();
    rt.recover_idle_masons(30_000_000, None).await;
    assert_eq!(idle_mason_notices(&rt).len(), 1);

    // A cached Idle status for an earlier run must not keep `idleWait` once the
    // run state names a newer active run: the pass asks the runner instead.
    let (resumed, _) = idle_mason_fixture();
    let old_run = json!({"latest_run_id": "run-1"}).to_string();
    resumed
        .store
        .set_task_substrate_run_json("bg_idle_notice", Some(&old_run), 1_500)
        .unwrap();
    let before = resumed.store.get_task("bg_idle_notice").unwrap().unwrap();
    let idle_snapshot = crate::llm_runner_consumer::LlmRunnerStatusSnapshot {
        state: Some(crate::llm_runner_consumer::LlmRunnerLineageRunState::Idle),
        run_id: Some("run-1".into()),
        ..Default::default()
    };
    resumed.remember_broca_status(&before, &idle_snapshot, 900_000);
    *resumed.work.llm_runner_status_override.lock().unwrap() = Some(idle_snapshot);
    resumed.recover_idle_masons(901_001, None).await;
    let idle_task = resumed.store.get_task("bg_idle_notice").unwrap().unwrap();
    assert!(crate::worker_liveness::idle_wait::display(&idle_task, 901_001).is_some());
    let notice = resumed
        .store
        .inbox_core_item_by_source(
            "worker_stall_notice",
            "key",
            "idle-mason:bg_idle_notice:1000:0",
        )
        .unwrap()
        .unwrap();

    // Run `run-2` is now active in core's run state; the cached Idle status for
    // `run-1` still matches `status_run_id()` (`latest_run_id` is `run-1`), while
    // the runner itself reports `run-2` Active.
    let active_run = json!({"latest_run_id": "run-1", "active_run_id": "run-2"}).to_string();
    resumed
        .store
        .set_task_substrate_run_json("bg_idle_notice", Some(&active_run), 901_500)
        .unwrap();
    *resumed.work.llm_runner_status_override.lock().unwrap() =
        Some(crate::llm_runner_consumer::LlmRunnerStatusSnapshot {
            state: Some(crate::llm_runner_consumer::LlmRunnerLineageRunState::Active),
            run_id: Some("run-2".into()),
            ..Default::default()
        });
    let now = 901_001 + 60_000;
    resumed.recover_idle_masons(now, None).await;
    let task = resumed.store.get_task("bg_idle_notice").unwrap().unwrap();
    assert!(crate::worker_liveness::idle_wait::display(&task, now).is_none());
    let progress: Value = serde_json::from_str(task.progress_json.as_deref().unwrap()).unwrap();
    assert!(progress.get("idleWait").is_none(), "{progress}");
    use prefrontal_core_store::inbox::{ActivityObservation, ClaimReply, ClaimTrigger, InboxClaim};
    let claim_at = notice.created_at_ms + 1_000;
    let residence = resumed
        .store
        .inbox_target_residence(&notice.target)
        .unwrap()
        .unwrap();
    let reply = resumed
        .store
        .inbox_claim(&InboxClaim {
            target: notice.target,
            candidate_ids: vec![notice.item_id.clone()],
            trigger: ClaimTrigger::Wake,
            expected_residence_epoch: residence.epoch,
            observation: ActivityObservation {
                boot_id: "idle-episode-ended".into(),
                sequence: claim_at,
                idle: true,
                capabilities: json!({}),
            },
            ride_only_ids: vec![],
            now_ms: claim_at,
        })
        .unwrap();
    assert!(!matches!(reply, ClaimReply::Claimed(_)), "{reply:?}");
    let retired = resumed
        .store
        .inbox_core_item_by_source(
            "worker_stall_notice",
            "key",
            "idle-mason:bg_idle_notice:1000:0",
        )
        .unwrap()
        .unwrap();
    assert_eq!(retired.retired_reason.as_deref(), Some("obsolete"));
}

#[tokio::test]
async fn recovery_idle_mason_active_cache_hit_reuses_the_run_without_the_writer() {
    let (rt, _) = idle_mason_fixture();
    let id = "bg_idle_notice";
    let now = 901_001;
    let run = json!({"active_run_id":"run-live", "latest_run_id":"run-old"}).to_string();
    rt.store
        .set_task_substrate_run_json(id, Some(&run), now)
        .unwrap();
    let reading = rt.work.worker_reads.by_id(&rt.store, id).unwrap().unwrap();
    rt.remember_broca_status(
        &reading.task,
        &crate::llm_runner_consumer::LlmRunnerStatusSnapshot {
            state: Some(crate::llm_runner_consumer::LlmRunnerLineageRunState::Active),
            run_id: Some("run-live".into()),
            ..Default::default()
        },
        now,
    );
    let writes = rt.store.writer_access_call_count();
    let parses = prefrontal_base::work_run_state::WORK_RUN_STATE_PARSES.with(std::cell::Cell::get);
    rt.recover_idle_masons_from(now + 1, &[reading.task.clone()])
        .await;
    assert_eq!(rt.store.writer_access_call_count(), writes);
    assert_eq!(
        prefrontal_base::work_run_state::WORK_RUN_STATE_PARSES.with(std::cell::Cell::get),
        parses
    );
}

/// The recovery loop lists every live task once, for its store snapshot
/// (`manager_runtime.rs`, `recovery.store_snapshot`), and hands that census to
/// the idle-Mason pass. Replaying that order must read the tasks in full once
/// rather than issuing a second census on every recovery pass.
#[tokio::test]
async fn recovery_idle_mason_pass_reuses_the_store_snapshot_census() {
    let (rt, _) = idle_mason_fixture();
    let census = crate::worker_liveness::completion_sweep_reads::watch(&rt.core_ctx.sqlite_path);
    let tasks = prefrontal_core::write_ledger::store_labelled(
        "recovery.store_snapshot",
        rt.work
            .non_terminal_tasks_off_runtime("recovery.store_snapshot"),
    )
    .await
    .unwrap();
    prefrontal_core::write_ledger::store_labelled(
        "worker_liveness.idle_masons",
        rt.recover_idle_masons_from(901_001, &tasks),
    )
    .await;
    assert_eq!(
        idle_mason_notices(&rt).len(),
        1,
        "the pass still runs over the census it was given"
    );
    let labels = census.full_read_labels();
    assert_eq!(
        labels,
        ["recovery.store_snapshot"],
        "one recovery pass listed every live task in full {} times: {labels:?}",
        labels.len()
    );
}

/// An idle Mason's transcript is read only when a notice is due, and then only its
/// newest page: the clocks core records itself place the idle episode, and an idle
/// session's transcript does not change between notices. Reading the whole history on
/// every 30-second pass would decode megabytes for nothing.
#[tokio::test]
async fn idle_mason_pass_reads_the_transcript_only_for_a_due_notice() {
    let (rt, _) = idle_mason_fixture();
    let reads = || {
        rt.work
            .pause_ingress_probe
            .transcript_reads
            .load(Ordering::SeqCst)
    };
    let before = reads();
    for now in (2_000..=872_000).step_by(30_000) {
        rt.recover_idle_masons(now, None).await;
    }
    assert_eq!(
        reads() - before,
        0,
        "passes inside the 15-minute limit read the transcript"
    );
    let before = reads();
    rt.recover_idle_masons(901_001, None).await;
    assert_eq!(
        reads() - before,
        1,
        "the first notice reads the newest page once"
    );
    let notices = idle_mason_notices(&rt);
    assert_eq!(notices.len(), 1);
    assert!(
        notices[0].contains("Waiting for the comment review."),
        "{}",
        notices[0]
    );
    let before = reads();
    for k in 1..=58_i64 {
        rt.recover_idle_masons(901_001 + k * 30_000, None).await;
    }
    assert_eq!(
        reads() - before,
        0,
        "passes between notices re-read an idle session's transcript"
    );
    assert_eq!(idle_mason_notices(&rt).len(), 1);
}

/// A run end that never reached core as an event can leave the final message newer
/// than every clock core recorded. The check made before a notice uses that message,
/// so the notice still waits the full fifteen minutes from it.
#[tokio::test]
async fn idle_mason_notice_waits_for_a_final_message_newer_than_its_clocks() {
    let (rt, _) = idle_mason_fixture();
    rt.work
        .unconditional_completion_sweep_transcripts
        .lock()
        .unwrap()
        .insert(
            "broca:idle-notice".into(),
            vec![unconditional_sweep_message(
                "Still checking the build.",
                600_000,
                false,
            )],
        );
    rt.recover_idle_masons(901_001, None).await;
    assert!(
        idle_mason_notices(&rt).is_empty(),
        "the final message is only five minutes old"
    );
    rt.recover_idle_masons(1_500_001, None).await;
    let notices = idle_mason_notices(&rt);
    assert_eq!(notices.len(), 1);
    assert!(
        notices[0].contains("Still checking the build.") && notices[0].contains("15 minutes"),
        "{}",
        notices[0]
    );
}

/// A Broca worker that reads `running` with its checkout reclaimed and no
/// active run (a run started for it without recreating the checkout) is
/// ended once as `checkout_reclaimed`, and its owner hears it once.
#[tokio::test]
async fn a_running_worker_whose_checkout_was_reclaimed_is_ended_once() {
    let (rt, _) = idle_mason_fixture();
    let gone = "/nonexistent-prefrontal-checkout/cf59575c7ffe72b4/bg_idle_notice";
    let worktree = json!({"path": gone, "branch": "alfonso/task/bg_idle_notice-specimen",
            "baseSha": "4a00bfc0428d5be2b220915f20908e43a4a79a59", "repoRoot": "/nonexistent-prefrontal-checkout/repo"});
    let conn = rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap();
    conn.execute(
        "UPDATE manager_task SET worktree_json=?2 WHERE background_task_id=?1",
        rusqlite::params!["bg_idle_notice", worktree.to_string()],
    )
    .unwrap();
    // The checkout is only missing, not reclaimed: this pass does not end it.
    rt.recover_idle_masons(1_500, None).await;
    assert_eq!(
        rt.store
            .get_task("bg_idle_notice")
            .unwrap()
            .unwrap()
            .task_state
            .as_deref(),
        Some("running")
    );
    conn.execute(
        "UPDATE manager_task SET worktree_reclaimed_at=1200 WHERE background_task_id=?1",
        ["bg_idle_notice"],
    )
    .unwrap();
    rt.recover_idle_masons(2_000, None).await;
    let ended = rt.store.get_task("bg_idle_notice").unwrap().unwrap();
    assert_eq!(ended.task_state.as_deref(), Some("error"));
    assert_eq!(ended.terminal_reason.as_deref(), Some("checkout_reclaimed"));
    let detail = ended.last_error.clone().unwrap();
    assert!(
        detail.contains(gone) && detail.contains("alfonso/task/bg_idle_notice-specimen"),
        "{detail}"
    );
    assert!(
        !detail.contains(&crate::worktree::reclaimed_delivery_ref("bg_idle_notice")),
        "{detail}"
    );
    rt.recover_idle_masons(3_000, None).await;
    let notices: i64 = conn.query_row(
            "SELECT COUNT(*) FROM inbox_item WHERE family='worker_completion' AND json_extract(source_json,'$.task_id')=?1",
            ["bg_idle_notice"], |row| row.get(0)).unwrap();
    assert_eq!(notices, 1, "the owner hears it once");
    assert!(
        idle_mason_notices(&rt).is_empty(),
        "no idle notice for a worker that cannot run"
    );
}

#[test]
fn mason_report_recovery_futures_fit_inline_budgets() {
    // Infer the generated future types without constructing them, so an oversized
    // future fails an assertion instead of overflowing the test thread's stack.
    fn future_size<F: std::future::Future>(_: impl FnOnce() -> F) -> usize {
        std::mem::size_of::<F>()
    }
    let rt = runtime();
    let task = ManagerTaskRecord::default();
    // Nested poll frames and construction temporaries share the 2 MiB worker
    // stack, so these boundaries must stay much smaller than the stack itself.
    for (name, size, budget) in [
        (
            "recover_mason_reports",
            future_size(|| {
                rt.work
                    .worker_liveness_recover_mason_reports(rt.work_context().ports, 0)
            }),
            24 * 1024,
        ),
        (
            "capture_pending_mason_reports",
            future_size(|| rt.work.capture_pending_mason_reports(&task)),
            8 * 1024,
        ),
        (
            "capture_mason_run_report",
            future_size(|| rt.work.capture_mason_run_report(&task, "run")),
            8 * 1024,
        ),
        (
            "mason_run_report_snapshot",
            future_size(|| rt.work.mason_run_report_snapshot(&task, "run")),
            16 * 1024,
        ),
        (
            "refresh_mason_nudge_contract",
            future_size(|| {
                rt.work
                    .refresh_mason_nudge_contract(rt.work_context().ports, &task, "session")
            }),
            8 * 1024,
        ),
        (
            "check_finalization_contract",
            future_size(|| {
                rt.work
                    .check_finalization_contract(rt.work_context().ports, "session", &[])
            }),
            8 * 1024,
        ),
    ] {
        eprintln!("Mason future bytes: {name}={size} budget={budget}");
        assert!(
            size <= budget,
            "{name} future grew to {size} bytes, above its {budget}-byte inline budget"
        );
    }
}

async fn restart_recorded_broca_delivery(control_event_received: bool, current_run_delivery: bool) {
    let (prior, task_id, session, now) = broca_terminal_backstop_fixture();
    register_parent_heads(&prior);
    let slice = seed_finalize_rejection_campaign(&prior, "ct_00000000-0000-4000-8000-000000000001");
    prior.store.link_execution(&slice, &task_id).unwrap();
    let repo = prior
        .core_ctx
        .project_root
        .join("recorded-idle-restart-repo");
    let base_sha = init_git_repo(&repo);
    let task = prior.store.get_task(&task_id).unwrap().unwrap();
    prior
        .store
        .set_worktree(
            &task_id,
            &json!({
                "path":repo, "repoRoot":repo, "branch":"main", "baseSha":base_sha,
                "projectId":"fixture-project", "projectIdProvisional":false,
                "projectIdProvisionalSince":null
            })
            .to_string(),
            task.worktree_version,
            now,
        )
        .unwrap();
    let task = prior.store.get_task(&task_id).unwrap().unwrap();
    prior
        .store
        .update_task_state(
            &task_id,
            &TaskStateUpdate {
                started_at: Some(now - 200),
                progress_json: Some(
                    json!({"brocaInterruptResume":{
                        "count":0, "resumedRunIds":["run-before-restart"], "pendingResume":null
                    }})
                    .to_string(),
                ),
                ..Default::default()
            },
            task.row_version,
            now,
        )
        .unwrap();
    prior
        .store
        .set_task_substrate_run_json(
            &task_id,
            Some(
                &json!({
                    "latest_run_id":"run-next",
                    "last_control_event_at":now - 300_000,
                    "control_terminal_run_id":control_event_received.then_some("run-next")
                })
                .to_string(),
            ),
            now,
        )
        .unwrap();
    // Declarations are durable before the terminal transition. After restart the
    // in-memory task-candidate set is empty and run.ended may be missing, but the
    // result declaration survives. A follow-up keeps older declarations too.
    let declaration = unconditional_sweep_declaration(&task_id);
    let declaration_at = now - if current_run_delivery { 100 } else { 300 };
    let connection = rusqlite::Connection::open(&prior.core_ctx.sqlite_path).unwrap();
    connection
        .execute(
            "INSERT INTO manager_task_result
             (background_task_id,declaration_ordinal,result_text,snapshotted_at,source_session_id)
             VALUES (?1,1,?2,?3,?4)",
            rusqlite::params![task_id, declaration, declaration_at, session],
        )
        .unwrap();
    drop(connection);
    let (conn, db, root) = (
        prior.core_ctx.connection_file.clone(),
        prior.core_ctx.sqlite_path.clone(),
        prior.core_ctx.project_root.clone(),
    );
    let reopen = prefrontal_test_support::prepare_store_restart(
        prior.store.as_ref(),
        "alfonso-mgr-test",
        &db,
    );
    drop(prior);
    let restarted = Arc::new(ManagerRuntime::new_for_tests(
        Arc::new(reopen()),
        conn,
        db,
        root,
    ));
    assert!(restarted.work.candidacy.lock().unwrap().is_empty());
    restarted
        .work
        .unconditional_completion_sweep_transcripts
        .lock()
        .unwrap()
        .insert(
            session.clone(),
            vec![unconditional_sweep_message(
                &declaration,
                declaration_at,
                false,
            )],
        );
    *restarted.work.llm_runner_status_override.lock().unwrap() = Some(
        crate::llm_runner_consumer::decode_run_status_reply_for_test(
            json!({"state":"completed", "run_id":"run-next", "undelivered_steers":[]}),
        ),
    );
    *restarted.work.dispatch_outcome_override.lock().unwrap() = Some(DispatchOutcome::Result {
        result_json: "{}".into(),
    });

    assert_eq!(
        restarted.run_unconditional_completion_sweep(now).await,
        usize::from(current_run_delivery),
        "a recorded declaration on an idle run must not wait for another run event"
    );
    let task = restarted.store.get_task(&task_id).unwrap().unwrap();
    assert_eq!(
        task.task_state.as_deref(),
        Some(if current_run_delivery {
            "completed"
        } else {
            "running"
        })
    );
    let (_, notify_id) = run_scoped_finalization_ids(&task);
    assert_eq!(
        completion_notice(&restarted, &notify_id).unwrap().is_some(),
        current_run_delivery,
        "only the current run's delivery mints the owner wake"
    );
    assert_eq!(
        restarted
            .store
            .get_delivery_snapshot(&slice, 1)
            .unwrap()
            .is_some(),
        current_run_delivery,
        "only the current run's delivery gets a slice snapshot"
    );
    assert_eq!(
        restarted
            .store
            .get_result(&task_id)
            .unwrap()
            .unwrap()
            .snapshotted_at,
        declaration_at,
        "recovery preserves the recorded declaration"
    );
    assert_eq!(
        restarted
            .run_unconditional_completion_sweep(now + 300_000)
            .await,
        0,
        "recovery is idempotent"
    );
}

#[tokio::test]
async fn worker_liveness_broca_recorded_idle_delivery_survives_missed_run_end_on_restart() {
    restart_recorded_broca_delivery(false, true).await;
}

#[tokio::test]
async fn worker_liveness_broca_recorded_idle_delivery_retries_after_terminal_event_on_restart() {
    restart_recorded_broca_delivery(true, true).await;
}

#[tokio::test]
async fn worker_liveness_broca_recorded_idle_delivery_ignores_prior_run_after_restart() {
    restart_recorded_broca_delivery(true, false).await;
}

/// A Broca worker's run can seal `interrupted` on one ambiguous call to
/// core's own `sidekick`, with its `run.ended` already recorded. From then on
/// only the silent-terminal recovery sweep reads the run.
fn interrupted_on_core_tool_fixture() -> (Arc<ManagerRuntime>, String, String, i64) {
    let (rt, task_id, session, now) = broca_terminal_backstop_fixture();
    register_parent_heads(&rt);
    rt.store.set_task_substrate_run_json(&task_id, Some(&json!({
            "latest_run_id":"run-sid-interrupted",
            "last_control_event_at":now - 300_000,
            "control_terminal_run_id":"run-sid-interrupted",
            // The worker's tools as admitted: `sidekick` is core's own.
            "last_send":{"send_id":"initial-send", "request":{"send_id":"initial-send", "tools":[
                {"name":"sidekick", "module":prefrontal_core::MODULE_ID}, {"name":"bash", "module":"aft"}
            ]}}
        }).to_string()), now).unwrap();
    rt.work
        .unconditional_completion_sweep_transcripts
        .lock()
        .unwrap()
        .insert(
            session.clone(),
            vec![CanonicalMessage {
                notice: false,
                message_id: None,
                role: "assistant".into(),
                parts: vec![CanonicalPart::ToolCall {
                    name: "sidekick".into(),
                    input: json!({"request":"Verify the libproc return unit"}),
                    in_flight: None,
                    state: None,
                    call_id: Some("call_2211".into()),
                    started_at: Some(now - 400_000),
                }],
                created_at: now - 400_000,
                completed_at: Some(now - 400_000),
                seq: Some("436".into()),
                is_compaction: false,
                error: None,
            }],
        );
    *rt.work.llm_runner_status_override.lock().unwrap() = Some(
        crate::llm_runner_consumer::decode_run_status_reply_for_test(json!({
            "state":"interrupted", "run_id":"run-sid-interrupted", "reason":"interrupted",
            "indeterminate_tool_calls":["call_2211"],
        })),
    );
    *rt.work.dispatch_outcome_override.lock().unwrap() = Some(DispatchOutcome::Result {
        result_json: "{}".into(),
    });
    (rt, task_id, session, now)
}

/// (effect id, status, prompt text) of every interrupt-resume prompt, oldest first.
fn interrupt_resume_prompts(rt: &ManagerRuntime) -> Vec<(String, String, String)> {
    let connection = rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap();
    let mut statement = connection
        .prepare(
            "SELECT effect_id, status, payload_json FROM effect_intent
             WHERE effect_id LIKE 'broca-interrupt-resume-%' ORDER BY rowid",
        )
        .unwrap();
    statement
        .query_map([], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, String>(2)?,
            ))
        })
        .unwrap()
        .map(Result::unwrap)
        .map(|(id, status, payload)| {
            let payload: Value = serde_json::from_str(&payload).unwrap();
            (
                id,
                status,
                payload["parts"][0]["text"]
                    .as_str()
                    .unwrap_or_default()
                    .to_string(),
            )
        })
        .collect()
}

fn parent_notice_ids(rt: &ManagerRuntime) -> Vec<String> {
    let connection = rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap();
    let mut statement = connection.prepare(
            "SELECT json_extract(source_json,'$.key') FROM inbox_item WHERE family IN ('broca_worker_notice','worker_stall_notice','launch_refusal_notice','revival_notice') ORDER BY insert_seq").unwrap();
    statement
        .query_map([], |row| row.get::<_, String>(0))
        .unwrap()
        .map(Result::unwrap)
        .collect()
}

/// Store a send that settled terminal under `effect_id`, as a resume refused during
/// core's boot was stored before such refusals became retryable.
fn seed_refused_send(rt: &ManagerRuntime, task_id: &str, session: &str, effect_id: &str) {
    rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap().execute(
            "INSERT INTO effect_intent(effect_id,task_id,effect_type,target_session,owner_provider,intent_epoch,transport,payload_json,status,error_code,error_json,terminal_reason,created_at,settled_at)
             VALUES (?1,?2,'prompt_session',?3,'substrate:broca',0,'in_process','{}','terminal','send_scope_not_synced','{\"message\":\"send_scope_not_synced: no scope sync runs in this process\"}','send_scope_not_synced',1,1)",
            rusqlite::params![effect_id, task_id, session],
        ).unwrap();
}

/// Only the recovery sweep reads the interrupted run. While core is booting the resume
/// cannot be sent; each pass records that and tries again, and once the send goes out
/// the worker gets exactly one resume. No pass re-reads the terminal run and does nothing.
#[tokio::test]
async fn interrupted_run_seen_only_by_the_recovery_sweep_is_resumed_once() {
    let (rt, task_id, _, now) = interrupted_on_core_tool_fixture();
    let pass = |at: i64| {
        let rt = Arc::clone(&rt);
        async move { rt.run_unconditional_completion_sweep(at).await }
    };
    let silence = crate::llm_runner_consumer::TERMINAL_BACKSTOP_SILENCE_MS;

    // Booting: the resume send is refused as not sent.
    *rt.work.dispatch_outcome_override.lock().unwrap() = Some(DispatchOutcome::NotSent);
    pass(now).await;
    let task = rt.store.get_task(&task_id).unwrap().unwrap();
    let resume = broca_interrupt_resume_state(task.progress_json.as_deref());
    assert!(
        resume.resumed_run_ids.is_empty(),
        "a refused send is not a resume"
    );
    let pending = resume
        .pending_resume
        .expect("the pass records the resume it could not send");
    assert_eq!(pending.run_id, "run-sid-interrupted");
    assert_eq!(
        pending.indeterminate_tool_calls.as_deref(),
        Some(["call_2211".to_string()].as_slice())
    );
    assert_eq!(interrupt_resume_prompts(&rt).len(), 1);
    assert_ne!(
        interrupt_resume_prompts(&rt)[0].1,
        "terminal",
        "a boot refusal stays retryable"
    );

    // Scope sync is running: the next pass sends the same resume.
    *rt.work.dispatch_outcome_override.lock().unwrap() = Some(DispatchOutcome::Result {
        result_json: "{}".into(),
    });
    for step in 1..=4 {
        pass(now + step * silence).await;
    }
    let prompts = interrupt_resume_prompts(&rt);
    assert_eq!(prompts.len(), 1, "one resume, under one id: {prompts:?}");
    let (effect_id, status, text) = &prompts[0];
    assert_eq!(
        effect_id,
        &format!("broca-interrupt-resume-{task_id}-run-sid-interrupted")
    );
    assert_eq!(status, "completed");
    assert!(
        text.contains("The runner interrupted your previous run (run-sid-interrupted)"),
        "{text}"
    );
    // Core was down when the sidekick call went out, so it holds no record of it.
    assert!(text.contains("Your sidekick call (call_2211) never reached core before the interruption. Call it again if you still need it."), "{text}");
    assert!(
        !text.contains("Broca has no recorded result"),
        "core accounted for the only call in doubt: {text}"
    );
    let task = rt.store.get_task(&task_id).unwrap().unwrap();
    assert_eq!(task.task_state.as_deref(), Some("running"));
    let resume = broca_interrupt_resume_state(task.progress_json.as_deref());
    assert_eq!(
        resume.resumed_run_ids,
        vec!["run-sid-interrupted".to_string()]
    );
    assert_eq!(
        resume.count, 1,
        "the resume spends one unit of the worker's budget"
    );
}

#[tokio::test]
async fn interrupted_notify_without_a_worker_call_row_stays_uncertain() {
    let (rt, task_id, session, now) = interrupted_on_core_tool_fixture();
    let mut state = parse_llm_runner_run_state(&rt.store.get_task(&task_id).unwrap().unwrap());
    Arc::make_mut(&mut state.last_send.as_mut().unwrap().request)["tools"][0]["name"] =
        json!("notify");
    rt.store
        .set_task_substrate_run_json(&task_id, Some(&serde_json::to_string(&state).unwrap()), now)
        .unwrap();
    let mut transcripts = rt
        .work
        .unconditional_completion_sweep_transcripts
        .lock()
        .unwrap();
    let CanonicalPart::ToolCall { name, .. } =
        &mut transcripts.get_mut(&session).unwrap()[0].parts[0]
    else {
        panic!("expected a tool call");
    };
    *name = "notify".into();
    drop(transcripts);

    rt.run_unconditional_completion_sweep(now).await;

    let prompts = interrupt_resume_prompts(&rt);
    assert_eq!(prompts.len(), 1);
    let text = &prompts[0].2;
    assert!(
        text.contains("has no recorded result for these tool calls"),
        "{text}"
    );
    assert!(text.contains("call_2211"), "{text}");
    assert!(!text.contains("never reached core"), "{text}");
}

#[tokio::test]
async fn held_ended_run_notifies_once_after_ten_minutes_and_keeps_its_idle_clock() {
    for terminal in ["interrupted", "completed", "error"] {
        let (rt, task_id, _, now) = interrupted_on_core_tool_fixture();
        let mut state = parse_llm_runner_run_state(&rt.store.get_task(&task_id).unwrap().unwrap());
        state.queued_send_ids.push("known-next-turn".into());
        rt.store
            .set_task_substrate_run_json(
                &task_id,
                Some(&serde_json::to_string(&state).unwrap()),
                now,
            )
            .unwrap();
        let snapshot = crate::llm_runner_consumer::decode_run_status_reply_for_test(json!({
            "state":terminal, "run_id":"run-sid-interrupted", "reason":terminal
        }));
        for at in [now, now + 600_000] {
            let task = rt.store.get_task(&task_id).unwrap().unwrap();
            assert!(
                !rt.work
                    .worker_liveness_apply_broca_terminal(
                        rt.work_context().ports,
                        &task,
                        &snapshot,
                        at,
                        false
                    )
                    .await
            );
            assert!(
                parent_notice_ids(&rt).is_empty(),
                "{terminal}: not stalled yet"
            );
        }
        for at in [now + 600_001, now + 900_000] {
            let task = rt.store.get_task(&task_id).unwrap().unwrap();
            assert!(
                !rt.work
                    .worker_liveness_apply_broca_terminal(
                        rt.work_context().ports,
                        &task,
                        &snapshot,
                        at,
                        false
                    )
                    .await
            );
            assert_eq!(
                parent_notice_ids(&rt).len(),
                1,
                "{terminal}: one opening wake"
            );
            let task = rt.store.get_task(&task_id).unwrap().unwrap();
            let state = parse_llm_runner_run_state(&task);
            let ended = state.current_ended_run().unwrap();
            assert_eq!(ended.since_ms, now);
            assert_eq!(ended.held_since_ms, Some(now));
            assert_eq!(ended.hold_reason.as_deref(), Some("pending delivery"));
            let episode = broca_episode_state(task.progress_json.as_deref()).unwrap();
            assert_eq!(episode.kind, "ended_delivery_held");
            assert!(episode.notified);
            let observation =
                BrocaStallObservation::from_status(&task, CanonicalStatus::Active, None, at)
                    .expect("queued delivery does not prove the worker became active");
            assert_eq!(observation.kind, "ended_delivery_held");
            rt.work
                .observe_broca_episode(rt.work_context().ports, &task, Some(observation), at)
                .await;
            let task = rt.store.get_task(&task_id).unwrap().unwrap();
            assert!(broca_episode_state(task.progress_json.as_deref())
                .unwrap()
                .resolved_at
                .is_none());
        }
        let task = rt.store.get_task(&task_id).unwrap().unwrap();
        let mut state = parse_llm_runner_run_state(&task);
        state.queued_send_ids.clear();
        rt.store
            .set_task_substrate_run_json(
                &task_id,
                Some(&serde_json::to_string(&state).unwrap()),
                now,
            )
            .unwrap();
        // A later hold is a new interval, even when Broca still names the same run.
        rt.work
            .record_broca_ended_recovery(&task, &snapshot, false, now + 1_000_000)
            .await
            .unwrap();
        let task = rt.store.get_task(&task_id).unwrap().unwrap();
        let updated = rt
            .work
            .record_broca_ended_recovery(&task, &snapshot, true, now + 1_100_000)
            .await
            .unwrap();
        assert_eq!(
            parse_llm_runner_run_state(&updated)
                .current_ended_run()
                .unwrap()
                .held_since_ms,
            Some(now + 1_100_000)
        );
    }
}

#[tokio::test]
async fn failed_ended_run_names_every_steer_that_has_no_continuation() {
    let (rt, task_id, _, now) = interrupted_on_core_tool_fixture();
    seed_ended_run_steers(
        &rt,
        &task_id,
        now,
        &[("sidekick-answer-one", "one"), ("owner-two", "two")],
    );
    let task = rt.store.get_task(&task_id).unwrap().unwrap();
    let notice =
        build_notify_payload(&task, "head", "session_error", false, false, None).to_string();
    // The owner's own instruction is named by its text; a sidekick answer is not,
    // since its result is saved with the request and reaches the owner anyway.
    assert!(
        notice.contains("The task failed before this instruction reached the worker: two"),
        "{notice}"
    );
    assert!(!notice.contains("reached the worker: one"), "{notice}");
}

/// A sidekick call core admitted before the interruption is reported as started, with the
/// request id whose answer reaches the worker on its own.
#[tokio::test]
async fn interrupted_run_resume_names_the_core_sidekick_request_that_started() {
    let (rt, task_id, session, now) = interrupted_on_core_tool_fixture();
    assert!(rt
        .store
        .admit_worker_tool_call(
            &session,
            "lineage:436",
            Some("call_2211"),
            "sidekick",
            "sk_worker_started",
            now - 400_000
        )
        .unwrap()
        .is_none());
    // Its research ran on in the background.
    crate::sidekick_test_fixtures::seed_sidekick_item(
        &rt.store,
        "sk_worker_started",
        &session,
        now - 300_000,
    );
    rt.run_unconditional_completion_sweep(now).await;
    let prompts = interrupt_resume_prompts(&rt);
    assert_eq!(prompts.len(), 1, "{prompts:?}");
    let text = &prompts[0].2;
    assert!(text.contains("Your sidekick call (call_2211) reached core before the interruption and is running as sk_worker_started; its result arrives by itself. Don't call it again."), "{text}");
    assert!(!text.contains("Broca has no recorded result"), "{text}");
    assert_eq!(
        rt.store
            .get_task(&task_id)
            .unwrap()
            .unwrap()
            .task_state
            .as_deref(),
        Some("running")
    );
}

#[tokio::test]
async fn interrupted_run_does_not_promise_cancelled_or_delivered_sidekick_results() {
    let request_id = "sk_worker_ended";
    for delivered in [false, true] {
        let (rt, _, session, now) = interrupted_on_core_tool_fixture();
        rt.store
            .admit_worker_tool_call(
                &session,
                "lineage:436",
                Some("call_2211"),
                "sidekick",
                request_id,
                now - 400_000,
            )
            .unwrap();
        crate::sidekick_test_fixtures::seed_sidekick_item(
            &rt.store,
            request_id,
            &session,
            now - 300_000,
        );
        if delivered {
            rt.store
                .settle_worker_tool_call(
                    &session,
                    "lineage:436",
                    r#"{"kind":"completed","text":"already answered"}"#,
                    now - 200_000,
                )
                .unwrap();
            crate::sidekick_test_fixtures::finish_sidekick_item(
                &rt.store,
                request_id,
                "already answered",
                now - 200_000,
            );
            rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap().execute(
                "UPDATE awaited_work SET delivered_at_ms=?2 WHERE module_id='prefrontal' AND work_key=?1",
                rusqlite::params![request_id, now - 100_000],
            ).unwrap();
        } else {
            assert!(rt
                .store
                .cancel_sidekick_item(request_id, now - 100_000)
                .unwrap());
        }
        rt.run_unconditional_completion_sweep(now).await;
        let prompts = interrupt_resume_prompts(&rt);
        assert_eq!(prompts.len(), 1, "{prompts:?}");
        let text = &prompts[0].2;
        let expected = if delivered {
            format!("already reached you as a message naming {request_id}")
        } else {
            format!("running as {request_id}, was cancelled, so no answer will arrive")
        };
        assert!(text.contains(&expected), "{text}");
        assert!(!text.contains("its result arrives by itself"), "{text}");
        assert!(!text.contains("Call it again"), "{text}");
    }
}

/// A sidekick call that settled in the foreground lost its reply with the interrupted
/// run; the reply is queued as a notice, so it too arrives by itself.
#[tokio::test]
async fn interrupted_run_requeues_a_foreground_sidekick_reply_the_worker_never_saw() {
    let (rt, _task_id, session, now) = interrupted_on_core_tool_fixture();
    assert!(rt
        .store
        .admit_worker_tool_call(
            &session,
            "lineage:436",
            Some("call_2211"),
            "sidekick",
            "sk_worker_answered",
            now - 400_000
        )
        .unwrap()
        .is_none());
    rt.store
        .settle_worker_tool_call(
            &session,
            "lineage:436",
            &crate::manager_runtime::sidekick_tool::SidekickToolReply::Completed(
                "the rusage layout".into(),
            )
            .to_record()
            .to_string(),
            now - 350_000,
        )
        .unwrap();
    rt.run_unconditional_completion_sweep(now).await;
    let text = &interrupt_resume_prompts(&rt)[0].2;
    assert!(
        text.contains("is running as sk_worker_answered; its result arrives by itself"),
        "{text}"
    );
    let queued = crate::sidekick_test_fixtures::owned_sidekick_item(
        &rt.store,
        "sk_worker_answered",
        &session,
    );
    assert!(queued.summary.unwrap().contains("the rusage layout"));
}

/// A resume stored as refused under its run-derived id must not silence the worker: the
/// next pass sends it once more under a second id.
#[tokio::test]
async fn refused_interrupt_resume_is_retried_under_a_fresh_id() {
    let (rt, task_id, session, now) = interrupted_on_core_tool_fixture();
    let base = format!("broca-interrupt-resume-{task_id}-run-sid-interrupted");
    seed_refused_send(&rt, &task_id, &session, &base);
    rt.run_unconditional_completion_sweep(now).await;
    let prompts = interrupt_resume_prompts(&rt);
    assert_eq!(prompts.len(), 2, "{prompts:?}");
    assert_eq!(prompts[1].0, format!("{base}-retry"));
    assert_eq!(prompts[1].1, "completed");
    assert!(prompts[1].2.contains("call_2211"));
    let resume = broca_interrupt_resume_state(
        rt.store
            .get_task(&task_id)
            .unwrap()
            .unwrap()
            .progress_json
            .as_deref(),
    );
    assert_eq!(
        resume.resumed_run_ids,
        vec!["run-sid-interrupted".to_string()]
    );
    assert!(
        parent_notice_ids(&rt).is_empty(),
        "a resume that went out needs no owner notice"
    );
}

/// When the second attempt is refused too, core stops resending and tells the owner, once.
#[tokio::test]
async fn twice_refused_interrupt_resume_tells_the_owner_once() {
    let (rt, task_id, session, now) = interrupted_on_core_tool_fixture();
    let base = format!("broca-interrupt-resume-{task_id}-run-sid-interrupted");
    seed_refused_send(&rt, &task_id, &session, &base);
    seed_refused_send(&rt, &task_id, &session, &format!("{base}-retry"));
    let silence = crate::llm_runner_consumer::TERMINAL_BACKSTOP_SILENCE_MS;
    for step in 0..3 {
        rt.run_unconditional_completion_sweep(now + step * silence)
            .await;
    }
    assert_eq!(
        interrupt_resume_prompts(&rt).len(),
        2,
        "no third resume attempt"
    );
    let notices = parent_notice_ids(&rt);
    assert_eq!(notices.len(), 1, "{notices:?}");
    assert!(
        notices[0].starts_with(&format!("broca-stall-{task_id}-")),
        "{notices:?}"
    );
    let task = rt.store.get_task(&task_id).unwrap().unwrap();
    assert_eq!(
        task.task_state.as_deref(),
        Some("running"),
        "the owner decides what happens next"
    );
}

/// A spent resume budget ends the task with one notice to its owner, however many
/// recovery passes read the interrupted run afterwards.
#[tokio::test]
async fn interrupted_run_with_a_spent_budget_gets_one_owner_notice() {
    let (rt, task_id, _, now) = interrupted_on_core_tool_fixture();
    assert!(rt.work.persist_progress_key(
        &task_id,
        BROCA_INTERRUPT_RESUME_KEY,
        Some(
            BrocaInterruptResume {
                count: BROCA_INTERRUPT_RESUME_MAX,
                ..Default::default()
            }
            .to_value()
        ),
        now
    ));
    let silence = crate::llm_runner_consumer::TERMINAL_BACKSTOP_SILENCE_MS;
    for step in 0..3 {
        rt.run_unconditional_completion_sweep(now + step * silence)
            .await;
    }
    assert!(
        interrupt_resume_prompts(&rt).is_empty(),
        "no resume past the budget"
    );
    let task = rt.store.get_task(&task_id).unwrap().unwrap();
    assert_eq!(
        task.terminal_reason.as_deref(),
        Some("broca_interrupted"),
        "{:?}",
        task.last_error
    );
    let (_, notify_id) = run_scoped_finalization_ids(&task);
    let failure = completion_notice(&rt, &notify_id)
        .unwrap()
        .expect("the owner's failure notice");
    assert!(
        failure.payload_json.contains("broca_interrupted"),
        "{}",
        failure.payload_json
    );
    let notices = parent_notice_ids(&rt);
    assert!(
        notices.iter().all(|id| id == &notify_id),
        "only the failure notice reaches the owner: {notices:?}"
    );
}

#[tokio::test]
async fn completion_retry_reproves_terminal_status_after_lost_claim() {
    let (rt, task_id, _, now) = broca_terminal_backstop_fixture();
    register_parent_heads(&rt);
    let terminal = crate::llm_runner_consumer::decode_run_status_reply_for_test(
        json!({"state":"completed", "run_id":"run-next", "reason":"completed", "undelivered_steers":[]}),
    );
    *rt.work.llm_runner_status_override.lock().unwrap() = Some(terminal.clone());
    let store = rt.store.clone();
    let id = task_id.clone();
    *rt.work.completion_claim_hook.lock().unwrap() = Some(Box::new(move || {
        let current = store.get_task(&id).unwrap().unwrap();
        assert!(matches!(
            store
                .update_task_state(
                    &id,
                    &TaskStateUpdate {
                        progress_json: Some("{}".into()),
                        ..Default::default()
                    },
                    current.row_version,
                    now_ms(),
                )
                .unwrap(),
            prefrontal_core::manager::TaskCasOutcome::Applied { .. }
        ));
    }));
    let task = rt.store.get_task(&task_id).unwrap().unwrap();
    assert!(
        !rt.work
            .worker_liveness_recover_broca_terminal(rt.work_context().ports, &task, now)
            .await
    );
    assert_eq!(
        rt.store
            .get_task(&task_id)
            .unwrap()
            .unwrap()
            .task_state
            .as_deref(),
        Some("running")
    );
    let reads_before = rt
        .work
        .pause_ingress_probe
        .status_reads
        .load(Ordering::SeqCst);

    let _guard = rt
        .work
        .claim_completion_retry_pass()
        .expect("a lost CAS schedules a fresh claim");
    *rt.work.llm_runner_status_override.lock().unwrap() = Some(
        crate::llm_runner_consumer::decode_run_status_reply_for_test(
            json!({"state":"active", "run_id":"run-next"}),
        ),
    );
    rt.work
        .run_completion_retries(rt.work_context().ports)
        .await;
    assert_eq!(
        rt.store
            .get_task(&task_id)
            .unwrap()
            .unwrap()
            .task_state
            .as_deref(),
        Some("running"),
        "an old terminal observation cannot settle a live run"
    );
    assert_eq!(
        rt.work
            .pause_ingress_probe
            .status_reads
            .load(Ordering::SeqCst),
        reads_before + 1
    );

    *rt.work.llm_runner_status_override.lock().unwrap() = Some(terminal);
    rt.work
        .run_completion_retries(rt.work_context().ports)
        .await;
    assert_eq!(
        rt.work
            .pause_ingress_probe
            .status_reads
            .load(Ordering::SeqCst),
        reads_before + 2
    );
    assert_eq!(
        rt.store
            .get_task(&task_id)
            .unwrap()
            .unwrap()
            .task_state
            .as_deref(),
        Some("completed")
    );
}

#[tokio::test]
async fn worker_liveness_broca_terminal_backstop_completes_declared_delivery() {
    let (rt, task_id, session, now) = broca_terminal_backstop_fixture();
    register_parent_heads(&rt);
    *rt.work.llm_runner_status_override.lock().unwrap() = Some(
        crate::llm_runner_consumer::decode_run_status_reply_for_test(
            json!({"state":"completed", "run_id":"run-next", "reason":"completed", "undelivered_steers":[]}),
        ),
    );
    assert_eq!(rt.run_unconditional_completion_sweep(now).await, 1);
    let task = rt.store.get_task(&task_id).unwrap().unwrap();
    assert_eq!(task.task_state.as_deref(), Some("completed"));
    let state = parse_llm_runner_run_state(&task);
    assert!(state.active_run_id.is_none());
    assert!(state.queued_submission_ids.is_empty());
    assert!(state.queued_send_ids.is_empty() && state.send_submissions.is_empty());
    assert_eq!(
        rt.work
            .pause_ingress_probe
            .status_reads
            .load(Ordering::SeqCst),
        1,
        "one named run.status poll"
    );
    let result = rt.store.get_result(&task_id).unwrap().unwrap();
    assert!(
        result.result_text.unwrap().contains(&task_id),
        "the declared delivery is recorded"
    );
    let (_, notify_id) = run_scoped_finalization_ids(&task);
    assert!(
        completion_notice(&rt, &notify_id).unwrap().is_some(),
        "the normal terminal path owns the parent wake"
    );
    assert!(!rt.work.candidacy.lock().unwrap().contains_key(&session));
}

/// A held ask answered while the run was live leaves its result on Broca's feed until
/// Broca acknowledges it. When Broca then reports the run completed, a missing
/// acknowledgement must not hold the finished worker; an unanswered held ask still does.
#[tokio::test]
async fn broca_completed_run_completes_past_an_unacknowledged_answer_but_not_an_unanswered_ask() {
    for (state, completes) in [("published", true), ("held", false)] {
        let (rt, task_id, session, now) = broca_terminal_backstop_fixture();
        register_parent_heads(&rt);
        let conn = rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap();
        let answered = (state == "published").then_some(now - 60_000);
        conn.execute("INSERT INTO ask_requests(request_id,recipient_kind,asker_session_id,task_id,parent_session_id,question,asked_at,answered_at,answer,resolution_at,consumed_at)
                VALUES ('ask-held-terminal','parent_session',?1,?2,'ses_parent','Keep the fixture?',?3,?4,?5,?4,?4)",
                rusqlite::params![session, task_id, now - 120_000, answered, answered.map(|_| "Yes.")]).unwrap();
        conn.execute("INSERT INTO held_worker_ask(carrier,call_key,request_id,task_id,owner,scope_ref,scope_epoch,metadata_json,state)
                VALUES ('reserved:broca','held-terminal:1','ask-held-terminal',?1,'reserved:prefrontal-core','scope-held-terminal',1,'{}',?2)",
                rusqlite::params![task_id, state]).unwrap();
        *rt.work.llm_runner_status_override.lock().unwrap() = Some(
            crate::llm_runner_consumer::decode_run_status_reply_for_test(
                json!({"state":"completed", "run_id":"run-next", "reason":"completed", "undelivered_steers":[]}),
            ),
        );
        rt.run_unconditional_completion_sweep(now).await;
        let task = rt.store.get_task(&task_id).unwrap().unwrap();
        let expected = if completes { "completed" } else { "running" };
        assert_eq!(
            task.task_state.as_deref(),
            Some(expected),
            "held ask in state {state}"
        );
    }
}

#[tokio::test]
async fn worker_liveness_completed_run_finalizes_with_unknown_queued_send_notice() {
    let (rt, task_id, session, now) = broca_terminal_backstop_fixture();
    register_parent_heads(&rt);
    let task = rt.store.get_task(&task_id).unwrap().unwrap();
    let mut state = parse_llm_runner_run_state(&task);
    state.active_run_id = None;
    state.unknown_send_ids.insert("terminal-send".into());
    rt.store
        .set_task_substrate_run_json(&task_id, Some(&serde_json::to_string(&state).unwrap()), now)
        .unwrap();
    let reads = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let captured_reads = reads.clone();
    let broca =
        crate::runtime_tests::runner::llm_runner_consumer_ephemeral_route::ScriptedBroca::new(
            Arc::new(move |_, request| {
                let reads = captured_reads.clone();
                Box::pin(async move {
                    assert_eq!(
                        request["method"], "run.status",
                        "unknown sends must never be resent"
                    );
                    assert_eq!(request["params"]["run_id"], "opaque-terminal-admission");
                    reads.fetch_add(1, Ordering::SeqCst);
                    Ok(json!({"state":"pending", "delivered":{"as":"unknown"}}))
                })
            }),
        );
    rt.work.set_llm_runner_consumer_for_test(broca.consumer());
    *rt.work.llm_runner_status_override.lock().unwrap() = Some(
        crate::llm_runner_consumer::decode_run_status_reply_for_test(
            json!({"state":"completed", "run_id":"run-next", "reason":"completed", "undelivered_steers":["terminal-send"]}),
        ),
    );
    assert_eq!(rt.run_unconditional_completion_sweep(now).await, 1);
    let task = rt.store.get_task(&task_id).unwrap().unwrap();
    assert_eq!(task.task_state.as_deref(), Some("completed"));
    assert!(parse_llm_runner_run_state(&task)
        .unknown_send_ids
        .contains("terminal-send"));
    assert_eq!(reads.load(Ordering::SeqCst), 1);
    assert!(rt.store.get_result(&task_id).unwrap().is_some());
    let (_, notify_id) = run_scoped_finalization_ids(&task);
    let notice = completion_notice(&rt, &notify_id).unwrap().unwrap();
    assert!(notice.payload_json.contains("terminal-send"));
    assert!(notice.payload_json.contains("unknown"));
    assert_eq!(
        rt.run_unconditional_completion_sweep(now + 300_000).await,
        0
    );
    assert!(!rt.work.candidacy.lock().unwrap().contains_key(&session));
}

/// Shape a task row the way a finished worker can be left stranded: no active run,
/// the latest run named, nothing queued or unknown, and steers pinned to that run,
/// sent an hour before, with Broca's admission receipts journaled under their own run
/// ids. Real sends are scoped; these are not, because a scoped route needs this
/// process's launch nonce, which a unit test does not have.
fn seed_ended_run_steers(rt: &ManagerRuntime, task_id: &str, now: i64, steers: &[(&str, &str)]) {
    let request = |id: &str, prompt: &str| {
        json!({
            "conversation_key":"core-session:ended-run", "delivery":"steer",
            "prompt":prompt, "send_id":id, "session_class":"mason"
        })
    };
    let mut pending = serde_json::Map::new();
    let mut run_sends = serde_json::Map::new();
    for (index, (id, prompt)) in steers.iter().enumerate() {
        pending.insert(
            id.to_string(),
            json!({
                "request":request(id, prompt), "run_id":"run-next", "replaying":false,
                "sent_at_ms":now - 3_600_000 + index as i64
            }),
        );
        run_sends.insert(
            format!("run-steer-{index}"),
            json!({
                "send_id":id, "request":request(id, prompt), "project_root":rt.core_ctx.project_root
            }),
        );
    }
    rt.store
        .set_task_substrate_run_json(
            task_id,
            Some(
                &json!({
                    "active_run_id":null, "latest_run_id":"run-next",
                    "last_control_event_at":now - 300_000,
                    "pending_steers":pending, "run_sends":run_sends
                })
                .to_string(),
            ),
            now,
        )
        .unwrap();
}

/// A Broca that answers `send.status` per send id from `replies` (an `Err` is an
/// error body, and a send id missing from `replies` is unknown to it) and records
/// every call it gets. Its `role.describe` advertises `send.status`, and its
/// scripted `run.status` says the latest run completed.
fn ended_steer_broca(
    rt: &ManagerRuntime,
    replies: std::collections::BTreeMap<&'static str, Result<Value, Value>>,
) -> Arc<std::sync::Mutex<Vec<Value>>> {
    let calls = Arc::new(std::sync::Mutex::new(Vec::new()));
    let recorded = calls.clone();
    let replies = Arc::new(replies);
    let broca =
        crate::runtime_tests::runner::llm_runner_consumer_ephemeral_route::ScriptedBroca::new(
            Arc::new(move |_, request| {
                let recorded = recorded.clone();
                let replies = replies.clone();
                Box::pin(async move {
                    recorded.lock().unwrap().push(request.clone());
                    if request["method"] != "session.send_status" {
                        return Err(
                            json!({"code":"unexpected_call", "message":"only send.status is expected"}),
                        );
                    }
                    let send_id = request["params"]["send_id"]
                        .as_str()
                        .unwrap_or_default()
                        .to_string();
                    replies.get(send_id.as_str()).cloned().unwrap_or_else(|| {
                        Err(json!({"code":"unknown_send", "message":"no such send"}))
                    })
                })
            }),
        );
    *broca.description.lock().unwrap() = json!({
        "majors":[{"version":"llm-runner/v1"}], "capabilities":["delivery_order", "send_status"]
    });
    rt.work.set_llm_runner_consumer_for_test(broca.consumer());
    *rt.work.llm_runner_status_override.lock().unwrap() = Some(
        crate::llm_runner_consumer::decode_run_status_reply_for_test(
            json!({"state":"completed", "run_id":"run-next", "reason":"completed"}),
        ),
    );
    calls
}

fn assert_only_send_status(calls: &[Value]) {
    assert!(
        calls
            .iter()
            .all(|call| call["method"] == "session.send_status"),
        "an ended-run steer is followed read-only, never resent: {calls:?}"
    );
}

async fn record_waiting_steer_intent(
    rt: &ManagerRuntime,
    task_id: &str,
    session: &str,
    effect_id: &str,
) {
    rt.work
        .dispatch_scripted_effect(
            EffectDispatchInput {
                effect_id: effect_id.into(),
                task_id: Some(task_id.into()),
                effect_type: "prompt_session".into(),
                target_session: Some(session.into()),
                owner_provider: BROCA_SUBSTRATE_OWNER.into(),
                transport: Some("in_process".into()),
                payload: json!({"prompt":"steer"}),
                reconcile_deadline: None,
            },
            DispatchOutcome::WaitingOnRun {
                run_id: "run-next".into(),
            },
        )
        .await
        .unwrap();
    assert_eq!(
        rt.store.get_intent(effect_id).unwrap().unwrap().status,
        EffectStatus::WaitingOnRun
    );
}

#[tokio::test]
async fn host_unavailable_ended_steer_settles_once_without_resend() {
    let (rt, task_id, session, now) = broca_terminal_backstop_fixture();
    register_parent_heads(&rt);
    let id = "owner-host-unavailable";
    seed_ended_run_steers(&rt, &task_id, now, &[(id, "keep the requested scope")]);
    let calls = ended_steer_broca(
        &rt,
        [(
            id,
            Ok(crate::llm_runner_consumer::send_terminal_0853_tests::host_unavailable_sample()),
        )]
        .into_iter()
        .collect(),
    );
    assert_eq!(rt.run_unconditional_completion_sweep(now).await, 1);
    let task = rt.store.get_task(&task_id).unwrap().unwrap();
    assert_eq!(task.task_state.as_deref(), Some("completed"));
    let state = parse_llm_runner_run_state(&task);
    assert!(!state.pending_steers.contains_key(id));
    assert!(!state
        .completed_steers
        .iter()
        .any(|completed| completed == id));
    assert_eq!(state.undelivered_owner_steers.len(), 1);
    let recorded = calls.lock().unwrap().clone();
    assert_only_send_status(&recorded);
    assert_eq!(recorded.len(), 1);
    assert_eq!(
        rt.run_unconditional_completion_sweep(now + 300_000).await,
        0
    );
    assert_eq!(calls.lock().unwrap().len(), 1);
    assert!(!rt.work.candidacy.lock().unwrap().contains_key(&session));
}

#[tokio::test]
async fn worker_liveness_completed_run_records_delivery_despite_stale_pending_steers() {
    let (rt, task_id, session, now) = broca_terminal_backstop_fixture();
    register_parent_heads(&rt);
    let answer = |id: &str| {
        format!("<system-reminder>\n[SIDEKICK ANSWER] {id}:\nfindings\n</system-reminder>")
    };
    let (landed, refused, unsure) = (
        "sidekick-answer-sk_landed",
        "sidekick-answer-sk_refused",
        "sidekick-answer-sk_unsure",
    );
    let texts = [answer(landed), answer(refused), answer(unsure)];
    seed_ended_run_steers(
        &rt,
        &task_id,
        now,
        &[
            (landed, &texts[0]),
            (refused, &texts[1]),
            (unsure, &texts[2]),
        ],
    );
    let calls = ended_steer_broca(&rt, [
            (landed, Ok(json!({"state":"active", "run_id":"run-steer-0", "delivered":{"as":"step", "ref":"step-9"}}))),
            (refused, Ok(json!({"state":"not_delivered", "reason":"run_ended"}))),
            // Broca cannot say where this one went: it stays pending, and still must
            // not hold the completed run.
            (unsure, Ok(json!({"state":"pending", "submission_id":"sub-1", "delivered":{"as":"unknown"}}))),
        ].into_iter().collect());

    assert_eq!(rt.run_unconditional_completion_sweep(now).await, 1);
    let task = rt.store.get_task(&task_id).unwrap().unwrap();
    assert_eq!(task.task_state.as_deref(), Some("completed"));
    assert!(
        rt.store
            .get_result(&task_id)
            .unwrap()
            .unwrap()
            .result_text
            .unwrap()
            .contains(&task_id),
        "the declared delivery is recorded"
    );
    let state = parse_llm_runner_run_state(&task);
    assert!(state.completed_steers.iter().any(|id| id == landed));
    assert!(
        !state.completed_steers.iter().any(|id| id == unsure),
        "an unsettled answer is not called delivered"
    );
    assert!(
        !state.pending_steers.contains_key(landed) && !state.pending_steers.contains_key(refused)
    );
    assert!(
        state.undelivered_owner_steers.is_empty(),
        "sidekick answers are dropped, not named"
    );
    let (_, notify_id) = run_scoped_finalization_ids(&task);
    let notice = completion_notice(&rt, &notify_id)
        .unwrap()
        .expect("the owner is notified");
    assert!(
        !notice.payload_json.contains("never reached the worker"),
        "{}",
        notice.payload_json
    );
    let calls = calls.lock().unwrap().clone();
    assert_only_send_status(&calls);
    assert_eq!(calls.len(), 3, "one read per steer");
    assert_eq!(
        rt.run_unconditional_completion_sweep(now + 300_000).await,
        0
    );
    assert!(!rt.work.candidacy.lock().unwrap().contains_key(&session));
}

#[tokio::test]
async fn mason_submitted_delivery_survives_ended_run_steer_uncertainty_without_text() {
    let (rt, task_id, session, now) = broca_terminal_backstop_fixture();
    let steer = "sidekick-answer-sk_pending";
    seed_ended_run_steers(&rt, &task_id, now, &[(steer, "findings")]);
    let calls = ended_steer_broca(
        &rt,
        [(
            steer,
            Ok(json!({"state":"pending", "submission_id":"sub-1", "delivered":{"as":"unknown"}})),
        )]
        .into_iter()
        .collect(),
    );
    let task = rt.store.get_task(&task_id).unwrap().unwrap();
    let submitted = crate::finalization_contract::submitted_mason_task(
        "passed",
        json!({
            "status":"completed", "changed_files":[], "notes":["tool delivery"],
        }),
    );
    let mut submission = parse_llm_runner_run_state(&submitted)
        .mason_submissions
        .remove("run-mason")
        .unwrap();
    submission.started_at = task.started_at.unwrap_or(task.time_created);
    submission.snapshotted_at = now;
    let mut state = parse_llm_runner_run_state(&task);
    state
        .mason_submissions
        .insert("run-next".into(), submission);
    rt.store
        .set_task_substrate_run_json(&task_id, Some(&serde_json::to_string(&state).unwrap()), now)
        .unwrap();
    rt.work
        .unconditional_completion_sweep_transcripts
        .lock()
        .unwrap()
        .insert(session.clone(), vec![]);
    let task = rt.store.get_task(&task_id).unwrap().unwrap();
    let snapshot = crate::llm_runner_consumer::decode_run_status_reply_for_test(json!({
        "state":"completed", "run_id":"run-next", "reason":"completed", "undelivered_steers":[steer],
    }));
    assert!(parse_llm_runner_run_state(&task)
        .pending_steers
        .contains_key(steer));
    assert!(
        crate::finalization_contract::mason_result_for_task(&task, &[])
            .0
            .is_some()
    );
    assert!(
        rt.work
            .worker_liveness_apply_broca_terminal(
                rt.work_context().ports,
                &task,
                &snapshot,
                now,
                false
            )
            .await
    );
    let task = rt.store.get_task(&task_id).unwrap().unwrap();
    assert_eq!(task.task_state.as_deref(), Some("completed"));
    let result = rt
        .store
        .get_result(&task_id)
        .unwrap()
        .unwrap()
        .result_text
        .unwrap();
    assert_eq!(
        crate::delivery::work_surface_delivery_header(Some(&result))["declarationSource"],
        "submit_tool"
    );
    assert_only_send_status(&calls.lock().unwrap());
}

#[tokio::test]
async fn worker_liveness_ended_run_steer_broca_reports_delivered_moves_to_completed() {
    let (rt, task_id, session, now) = broca_terminal_backstop_fixture();
    register_parent_heads(&rt);
    let steer = "steer-owner-landed";
    seed_ended_run_steers(
        &rt,
        &task_id,
        now,
        &[(steer, "Also run the census gate before committing.")],
    );
    record_waiting_steer_intent(&rt, &task_id, &session, steer).await;
    let calls = ended_steer_broca(&rt, [
            (steer, Ok(json!({"state":"finished", "run_id":"run-steer-0", "reason":"completed", "delivered":{"as":"turn", "ref":"run-steer-0"}}))),
        ].into_iter().collect());

    assert_eq!(rt.run_unconditional_completion_sweep(now).await, 1);
    let task = rt.store.get_task(&task_id).unwrap().unwrap();
    assert_eq!(task.task_state.as_deref(), Some("completed"));
    let state = parse_llm_runner_run_state(&task);
    assert!(state.pending_steers.is_empty());
    assert_eq!(state.completed_steers, [steer]);
    assert!(state.undelivered_owner_steers.is_empty());
    assert_eq!(
        rt.store.get_intent(steer).unwrap().unwrap().status,
        EffectStatus::Completed,
        "the steer's receipt settles as delivered"
    );
    let (_, notify_id) = run_scoped_finalization_ids(&task);
    let notice = completion_notice(&rt, &notify_id)
        .unwrap()
        .expect("the owner is notified");
    assert!(
        !notice.payload_json.contains("never reached the worker"),
        "{}",
        notice.payload_json
    );
    assert_only_send_status(&calls.lock().unwrap());
}

#[tokio::test]
async fn worker_liveness_ended_run_owner_steer_that_never_landed_is_named_in_notice() {
    let (rt, task_id, session, now) = broca_terminal_backstop_fixture();
    register_parent_heads(&rt);
    let owner = "steer-owner-lost";
    let sidekick = "sidekick-answer-sk_lost";
    let owner_text = format!("Before you finish, rename the helper to follow_ended_run_steers and\nkeep the old name as an alias. {}", "Extra detail. ".repeat(20));
    seed_ended_run_steers(
        &rt,
        &task_id,
        now,
        &[
            (owner, &owner_text),
            (
                sidekick,
                "<system-reminder>\n[SIDEKICK ANSWER] lost research\n</system-reminder>",
            ),
        ],
    );
    record_waiting_steer_intent(&rt, &task_id, &session, owner).await;
    // Neither send id is known to Broca, so both settle as undelivered.
    let calls = ended_steer_broca(&rt, Default::default());

    assert_eq!(rt.run_unconditional_completion_sweep(now).await, 1);
    let task = rt.store.get_task(&task_id).unwrap().unwrap();
    assert_eq!(task.task_state.as_deref(), Some("completed"));
    let state = parse_llm_runner_run_state(&task);
    assert!(state.pending_steers.is_empty());
    assert!(state.completed_steers.is_empty());
    let excerpt: String = owner_text
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
        .chars()
        .take(120)
        .collect();
    assert_eq!(state.undelivered_owner_steers, [excerpt.clone()]);
    let intent = rt.store.get_intent(owner).unwrap().unwrap();
    assert_eq!(intent.status, EffectStatus::Terminal);
    assert_eq!(
        intent.terminal_reason.as_deref(),
        Some("steer_not_delivered")
    );
    let (_, notify_id) = run_scoped_finalization_ids(&task);
    let notice = completion_notice(&rt, &notify_id)
        .unwrap()
        .expect("the owner is notified");
    let payload = serde_json::from_str::<Value>(&notice.payload_json).unwrap();
    let text = payload["parts"][0]["text"]
        .as_str()
        .unwrap_or_default()
        .to_string();
    assert!(
        text.contains(&format!(
            "An earlier instruction never reached the worker: {excerpt}"
        )),
        "{text}"
    );
    assert!(
        !notice.payload_json.contains("lost research"),
        "an undelivered sidekick answer is not named: {text}"
    );
    assert_eq!(
        text.matches("never reached the worker").count(),
        1,
        "{text}"
    );
    assert_only_send_status(&calls.lock().unwrap());
}

/// Broca's run.status keeps naming a steer its ended run never delivered. Once the
/// ended-run follow has settled that steer as not delivered and recorded it for the
/// owner, a later status poll must not revive it as a next turn.
#[tokio::test]
async fn ended_run_steer_reported_undelivered_is_never_revived_by_a_later_poll() {
    let (rt, task_id, session, now) = broca_terminal_backstop_fixture();
    register_parent_heads(&rt);
    let owner = "steer-owner-not-revived";
    seed_ended_run_steers(&rt, &task_id, now, &[(owner, "Also run the census gate.")]);
    // Keep the steer's own send request, as a live admission does: recovery rebuilds the
    // next-turn send from it.
    let task = rt.store.get_task(&task_id).unwrap().unwrap();
    let mut raw: Value = serde_json::from_str(task.substrate_run_json.as_deref().unwrap()).unwrap();
    raw["send_requests"] = json!({owner: {"send_id":owner, "project_root":rt.core_ctx.project_root,
            "request":{"conversation_key":"core-session:ended-run", "delivery":"steer",
                "prompt":"Also run the census gate.", "send_id":owner, "session_class":"mason"}}});
    rt.store
        .set_task_substrate_run_json(&task_id, Some(&raw.to_string()), now)
        .unwrap();
    record_waiting_steer_intent(&rt, &task_id, &session, owner).await;
    // Broca does not know the send id, so the follow settles the steer as undelivered.
    let calls = ended_steer_broca(&rt, Default::default());
    let consumer = rt.work.llm_runner_consumer().await.unwrap();
    assert_eq!(
        rt.work
            .llm_runner_effect_executor(consumer)
            .follow_ended_run_steers(&session)
            .await,
        Ok(1)
    );
    let task = rt.store.get_task(&task_id).unwrap().unwrap();
    assert_eq!(task.task_state.as_deref(), Some("running"));
    let state = parse_llm_runner_run_state(&task);
    assert!(state.pending_steers.is_empty());
    assert_eq!(
        state.undelivered_owner_steers,
        ["Also run the census gate."]
    );
    let intent = rt.store.get_intent(owner).unwrap().unwrap();
    assert_eq!(
        (intent.status, intent.error_code.as_deref()),
        (EffectStatus::Terminal, Some("steer_not_delivered"))
    );

    *rt.work.llm_runner_status_override.lock().unwrap() = Some(
        crate::llm_runner_consumer::decode_run_status_reply_for_test(
            json!({"state":"completed", "run_id":"run-next", "reason":"completed", "undelivered_steers":[owner]}),
        ),
    );
    rt.work
        .poll_one_session(rt.owned_work_ports(), &session, BROCA_SUBSTRATE_OWNER)
        .await;
    assert!(
        rt.store
            .get_intent(&format!("broca-undelivered-steer-{owner}"))
            .unwrap()
            .is_none(),
        "a steer reported to the owner as undelivered never becomes a next turn"
    );
    let state = parse_llm_runner_run_state(&rt.store.get_task(&task_id).unwrap().unwrap());
    assert!(
        state.pending_steers.is_empty(),
        "the settled steer is not pending again: {:?}",
        state.pending_steers
    );
    assert_only_send_status(&calls.lock().unwrap());
}

#[tokio::test]
async fn worker_liveness_ended_event_records_delivery_without_replaying_stale_steer() {
    use crate::bus::broca_run_events::{RunEventKind, RunEventNotice};
    let (rt, task_id, session, now) = broca_terminal_backstop_fixture();
    register_parent_heads(&rt);
    let owner = "steer-owner-ended-event";
    seed_ended_run_steers(&rt, &task_id, now, &[(owner, "Also run the census gate.")]);
    record_waiting_steer_intent(&rt, &task_id, &session, owner).await;
    let calls = ended_steer_broca(&rt, Default::default());
    let task = rt.store.get_task(&task_id).unwrap().unwrap();
    let session_ref = crate::bus::broca_run_events::session_ref_for(
        &task_project_root(&rt.core_ctx.project_root, &task),
        &session,
    );
    let hub = &rt.core_ctx.broca_run_events;
    hub.note_worker(&session_ref, &session, BROCA_SUBSTRATE_OWNER);
    hub.attached();
    hub.take_worker_wakes();
    assert!(hub.worker_status_due(&session_ref, true));
    for (kind, seq) in [(RunEventKind::Started, 1), (RunEventKind::Ended, 2)] {
        assert!(hub.apply(&RunEventNotice {
            kind,
            run_id: "run-next".into(),
            session_ref: session_ref.clone(),
            epoch: "ended-steer".into(),
            seq,
            event_key: format!("{seq:064x}"),
        }));
    }
    assert_eq!(
        hub.take_worker_wakes().0,
        vec![(session.clone(), BROCA_SUBSTRATE_OWNER.into())]
    );
    rt.work
        .poll_one_session(rt.owned_work_ports(), &session, BROCA_SUBSTRATE_OWNER)
        .await;
    let task = rt.store.get_task(&task_id).unwrap().unwrap();
    assert_eq!(task.task_state.as_deref(), Some("completed"));
    assert!(rt
        .store
        .get_result(&task_id)
        .unwrap()
        .unwrap()
        .result_text
        .unwrap()
        .contains(&task_id));
    assert_eq!(
        rt.store.get_intent(owner).unwrap().unwrap().status,
        EffectStatus::Terminal
    );
    let (_, notify_id) = run_scoped_finalization_ids(&task);
    let notice = completion_notice(&rt, &notify_id).unwrap().unwrap();
    assert!(notice.payload_json.contains("never reached the worker"));
    let calls = calls.lock().unwrap();
    assert_only_send_status(&calls);
    assert_eq!(
        calls.len(),
        1,
        "one read-only follow, no replacement session.send"
    );
}

/// An interrupt Broca answered `pending` becomes a run while its worker is quiet. The
/// run's `run.started` names a run core's state does not know, so the next sweep reads
/// the session's status, which follows the queued send and records the new run. Without
/// that read core would learn the run only when it paused or ended, or after the
/// event-silence bound.
#[tokio::test]
async fn broca_run_started_for_an_unknown_run_follows_the_pending_send_on_the_next_sweep() {
    use crate::bus::broca_run_events::{RunEventKind, RunEventNotice};
    let (rt, task_id, session, now) = broca_terminal_backstop_fixture();
    rt.store.set_task_substrate_run_json(&task_id, Some(&json!({
            "active_run_id":null, "latest_run_id":"run-old",
            "queued_send_ids":["interrupt-send"],
            "queued_submission_ids":["sub-interrupt"],
            "send_submissions":{"interrupt-send":"sub-interrupt"},
            "send_requests":{"interrupt-send":{
                "send_id":"interrupt-send", "project_root":rt.core_ctx.project_root,
                "request":{"send_id":"interrupt-send", "prompt":"continue", "delivery":"interrupt"}
            }}
        }).to_string()), now).unwrap();
    // Broca reports the submission pending until it starts, then names its run.
    let started = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let broca_started = started.clone();
    let broca =
        crate::runtime_tests::runner::llm_runner_consumer_ephemeral_route::ScriptedBroca::new(
            Arc::new(move |_, request| {
                let started = broca_started.load(Ordering::SeqCst);
                Box::pin(async move {
                    if request["method"] != "session.send_status" {
                        return Err(
                            json!({"code":"unexpected_call", "message":"only send.status is expected"}),
                        );
                    }
                    assert_eq!(request["params"]["send_id"], "interrupt-send");
                    Ok(if started {
                        json!({"state":"active", "run_id":"run-new"})
                    } else {
                        json!({"state":"pending", "submission_id":"sub-interrupt"})
                    })
                })
            }),
        );
    *broca.description.lock().unwrap() = json!({
        "majors":[{"version":"llm-runner/v1"}], "capabilities":["delivery_order", "send_status"]
    });
    rt.work.set_llm_runner_consumer_for_test(broca.consumer());
    *rt.work.llm_runner_status_override.lock().unwrap() = Some(
        crate::llm_runner_consumer::decode_run_status_reply_for_test(
            json!({"state":"active", "run_id":"run-new"}),
        ),
    );
    let task = rt.store.get_task(&task_id).unwrap().unwrap();
    let session_ref = crate::bus::broca_run_events::session_ref_for(
        &task_project_root(&rt.core_ctx.project_root, &task),
        &session,
    );
    rt.core_ctx.broca_run_events.attached();
    let reads = || {
        rt.work
            .pause_ingress_probe
            .status_reads
            .load(Ordering::SeqCst)
    };
    let queued = || {
        parse_llm_runner_run_state(&rt.store.get_task(&task_id).unwrap().unwrap()).queued_send_ids
    };
    // The first visit reads once; the send is still pending, so it stays queued.
    rt.work
        .poll_one_session(rt.owned_work_ports(), &session, BROCA_SUBSTRATE_OWNER)
        .await;
    assert_eq!(reads(), 1);
    assert_eq!(queued(), ["interrupt-send"]);
    // A quiet worker waits for run events.
    rt.work
        .poll_one_session(rt.owned_work_ports(), &session, BROCA_SUBSTRATE_OWNER)
        .await;
    assert_eq!(reads(), 1, "a quiet worker is not read on every sweep");

    started.store(true, Ordering::SeqCst);
    assert!(rt.core_ctx.broca_run_events.apply(&RunEventNotice {
        kind: RunEventKind::Started,
        run_id: "run-new".into(),
        session_ref: session_ref.clone(),
        epoch: "pending-interrupt".into(),
        seq: 1,
        event_key: format!("{:064x}", 1),
    }));
    rt.work
        .poll_one_session(rt.owned_work_ports(), &session, BROCA_SUBSTRATE_OWNER)
        .await;
    assert_eq!(
        reads(),
        2,
        "the start of a run core does not know is read once"
    );
    let state = parse_llm_runner_run_state(&rt.store.get_task(&task_id).unwrap().unwrap());
    assert_eq!(state.latest_run_id.as_deref(), Some("run-new"), "{state:?}");
    assert!(
        state.queued_send_ids.is_empty(),
        "the pending send resolved to its run"
    );
    rt.work
        .poll_one_session(rt.owned_work_ports(), &session, BROCA_SUBSTRATE_OWNER)
        .await;
    assert_eq!(reads(), 2, "one read, not one per sweep");
}

#[tokio::test]
async fn worker_liveness_broca_terminal_backstop_leaves_long_stream_active_and_throttles() {
    let (rt, task_id, _, now) = broca_terminal_backstop_fixture();
    *rt.work.llm_runner_status_override.lock().unwrap() = Some(
        crate::llm_runner_consumer::decode_run_status_reply_for_test(
            json!({"state":"active", "run_id":"run-next"}),
        ),
    );
    assert_eq!(rt.run_unconditional_completion_sweep(now - 1).await, 0);
    assert_eq!(
        rt.work
            .pause_ingress_probe
            .status_reads
            .load(Ordering::SeqCst),
        0
    );
    for at in [now, now + 60_000, now + 299_999, now + 300_000] {
        assert_eq!(rt.run_unconditional_completion_sweep(at).await, 0);
    }
    assert_eq!(
        rt.work
            .pause_ingress_probe
            .status_reads
            .load(Ordering::SeqCst),
        2
    );
    let task = rt.store.get_task(&task_id).unwrap().unwrap();
    assert_eq!(task.task_state.as_deref(), Some("running"));
    assert_eq!(
        rt.work
            .worker_liveness_for_task(&task, now + 300_000)
            .last_activity_ms,
        now + 300_000
    );
    assert!(rt.store.get_result(&task_id).unwrap().is_none());
}

#[tokio::test]
async fn worker_liveness_broca_runner_wait_guard_reuses_backstop_status_reads() {
    let (rt, task_id, session, now) = broca_terminal_backstop_fixture();
    *rt.work.llm_runner_status_override.lock().unwrap() = Some(
        crate::llm_runner_consumer::decode_run_status_reply_for_test(
            json!({"state":"active", "run_id":"run-next"}),
        ),
    );
    for (at, reads) in [
        (now, 1),
        (now + 60_000, 1),
        (now + 299_999, 1),
        (now + 300_000, 2),
    ] {
        assert_eq!(rt.run_unconditional_completion_sweep(at).await, 0);
        let task = rt.store.get_task(&task_id).unwrap().unwrap();
        assert!(
            !rt.work
                .worker_runner_wait(rt.work_context().ports, &task, &session, at)
                .await
        );
        assert!(rt
            .work
            .refresh_mason_nudge_contract_at(rt.work_context().ports, &task, &session, at)
            .await
            .is_none());
        assert_eq!(
            rt.work
                .pause_ingress_probe
                .status_reads
                .load(Ordering::SeqCst),
            reads,
            "the nudge guards must reuse the backstop observation rather than poll again"
        );
    }
}

#[tokio::test]
async fn queued_refusal_liveness_backstop_and_wait_guard_observe_terminal_routing_error() {
    let (rt, task_id, session, now) = broca_terminal_backstop_fixture();
    let mut status = crate::llm_runner_consumer::decode_run_status_reply_for_test(
        crate::broca_queued_refusal_samples::sample("after.run.status.json"),
    );
    // The per-run RPC fills an omitted run_id from its request, not from the reply.
    status.run_id = Some("run-next".into());
    *rt.work.llm_runner_status_override.lock().unwrap() = Some(status);
    let task = rt.store.get_task(&task_id).unwrap().unwrap();
    let (_, observed) = rt
        .work
        .llm_runner_probe_missed_terminal(rt.work_context().ports, &task, &session, now, true)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        observed.error.as_ref().unwrap()["provider_code"],
        "routing_unavailable"
    );
    assert!(crate::llm_runner_consumer::run_state_has_ended(
        observed.state
    ));
    assert!(
        !rt.work
            .worker_runner_wait(rt.work_context().ports, &task, &session, now)
            .await
    );
    let prompt = rt
        .work
        .llm_runner_session_status_for_prompt(&task, &session)
        .await
        .unwrap();
    assert_eq!(prompt.error, observed.error);
    assert!(!prompt.runner_wait());
}

async fn refused_admission_retry_chain_stays_live(ordinary_poll: bool) {
    use crate::effect_dispatch::EffectExecutor;
    use crate::runtime_tests::runner::llm_runner_consumer_ephemeral_route::ScriptedBroca;
    use prefrontal_base::llm_runner_consumer::refused_send::read_slot_prompt;
    use std::sync::atomic::AtomicI64;
    let (rt, _, _) = provider_retry_fixture("transient", false);
    let (id, session) = ("bg_provider_retry", "ses_provider_retry");
    let interrupted = "run-sid-Example000000000000102";
    let refused = [
        "run-sid-Example000000000000105",
        "run-sid-Example000000000000101",
    ];
    let live = "run-sid-Example000000000000103";
    let now = now_ms();
    let error = json!({"class":"transient", "provider_code":"routing_unavailable",
            "message":"account admission unavailable", "retry_after_secs":0});
    let sends = Arc::new(Mutex::new(Vec::<String>::new()));
    let session_reads = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let held_sends = sends.clone();
    let reads = session_reads.clone();
    let refusal_error = error.clone();
    let broca = ScriptedBroca::new(Arc::new(move |_, request| {
        let sends = held_sends.clone();
        let reads = reads.clone();
        let error = refusal_error.clone();
        Box::pin(async move {
            match request["method"].as_str().unwrap() {
                "session.send" => {
                    let mut sends = sends.lock().unwrap();
                    sends.push(request["params"]["send_id"].as_str().unwrap().into());
                    Ok(match sends.len() {
                        1 | 2 => {
                            json!({"state":"pending", "submission_id":format!("sub-{}", sends.len())})
                        }
                        3 => json!({"state":"active", "run_id":live}),
                        _ => panic!("the retry chain sent an extra turn"),
                    })
                }
                "session.send_status" => {
                    let sends = sends.lock().unwrap();
                    assert_eq!(
                        request["params"]["send_id"].as_str(),
                        sends.last().map(String::as_str)
                    );
                    Ok(
                        json!({"state":"finished", "run_id":refused[sends.len() - 1], "reason":"error"}),
                    )
                }
                "run.status" if request["params"].get("run_id").is_none() => {
                    if sends.lock().unwrap().len() < 3 {
                        Ok(json!({"state":"idle"}))
                    } else {
                        reads.fetch_add(1, Ordering::SeqCst);
                        Ok(json!({"state":"active", "run_id":live}))
                    }
                }
                "run.status" | "run.result" => {
                    let run = request["params"]["run_id"].as_str().unwrap();
                    if run == interrupted {
                        Ok(json!({"state":"interrupted", "run_id":run}))
                    } else if run == live {
                        Ok(json!({"state":"active", "run_id":run}))
                    } else {
                        assert!(refused.contains(&run), "unexpected run {run}");
                        Ok(
                            json!({"state":"error", "run_id":run, "error":error, "final_message":null}),
                        )
                    }
                }
                method => panic!("unexpected Broca method {method}: {request}"),
            }
        })
    }));
    let mut description: Value = serde_json::from_slice(include_bytes!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../test-vectors/broca-role-describe-v1/role_describe.json"
    )))
    .unwrap();
    description["capabilities"]
        .as_array_mut()
        .unwrap()
        .extend([json!("delivery_order"), json!("send_status")]);
    *broca.description.lock().unwrap() = description;
    let consumer = broca.consumer_with_store(rt.store.clone());
    rt.work.set_llm_runner_consumer_for_test(consumer.clone());
    let clock = Arc::new(AtomicI64::new(now));
    let executor = rt
        .work
        .llm_runner_effect_executor(consumer)
        .with_account_retry_clock_for_test(clock.clone());
    let task = rt.store.get_task(id).unwrap().unwrap();
    let mut state = parse_llm_runner_run_state(&task);
    state.latest_run_id = Some(interrupted.into());
    state
        .run_sends
        .insert(interrupted.into(), state.last_send.clone().unwrap());
    rt.store
        .set_task_substrate_run_json(id, Some(&serde_json::to_string(&state).unwrap()), now)
        .unwrap();

    let resume = format!("broca-interrupt-resume-{id}-{interrupted}");
    assert!(
        rt.work
            .send_worker_prompt_with_effect_id(
                rt.work_context().ports,
                session,
                BROCA_SUBSTRATE_OWNER,
                "continue",
                resume.clone()
            )
            .await
    );
    let intent = rt.store.get_intent(&resume).unwrap().unwrap();
    let payload = serde_json::from_str::<Value>(&intent.payload_json).unwrap();
    // A pre-write refusal retries the same logical effect with a fresh wire ID.
    // It must not move the worker's run pointer or start a provider retry.
    for (index, run) in refused.into_iter().enumerate() {
        executor.follow_queued_sends(session).await.unwrap();
        let task = rt.store.get_task(id).unwrap().unwrap();
        assert_eq!(
            parse_llm_runner_run_state(&task).status_run_id(),
            Some(interrupted)
        );
        let queue = read_slot_prompt(&task)
            .unwrap_or_else(|| panic!("refused run {run} did not retain the resume"));
        let [held] = queue.refused_sends.as_slice() else {
            panic!("expected one retained resume");
        };
        assert_eq!(held.effect_id, resume);
        assert_eq!(
            held.recorded.send_id,
            format!("{resume}-account-after-{run}")
        );
        assert_eq!(held.attempts, index as u32);
        clock.store(held.retry_at, Ordering::SeqCst);
        let (outcome, _) = Box::pin(executor.execute_effect(
            &resume,
            "prompt_session",
            payload.clone(),
            intent.transport.as_deref(),
        ))
        .await
        .unwrap();
        if index == 0 {
            assert_eq!(outcome, DispatchOutcome::OutcomeUnknown);
        } else {
            assert!(matches!(outcome, DispatchOutcome::Result { .. }));
        }
    }
    let task = rt.store.get_task(id).unwrap().unwrap();
    let mut state = parse_llm_runner_run_state(&task);
    assert_eq!(
        state.current_run_id(),
        Some(live),
        "the accepted retry advances the worker run"
    );
    assert!(read_slot_prompt(&task).is_none());
    assert_eq!(
        sends.lock().unwrap().as_slice(),
        [
            resume.clone(),
            format!("{resume}-account-after-{}", refused[0]),
            format!("{resume}-account-after-{}", refused[1])
        ]
    );

    // A late refusal receipt can restore the first refused run ID while Broca
    // still reports the admitted retry as active.
    let now = now_ms().max(clock.load(Ordering::SeqCst));
    state.record_finished_send(&sends.lock().unwrap()[0], refused[0].into());
    rt.store
        .set_task_substrate_run_json(id, Some(&serde_json::to_string(&state).unwrap()), now)
        .unwrap();
    if ordinary_poll {
        crate::bus::broca_run_events::read_as(
            "worker_sweep",
            rt.work
                .poll_one_session(rt.owned_work_ports(), session, BROCA_SUBSTRATE_OWNER),
        )
        .await;
        assert!(
            session_reads.load(Ordering::SeqCst) > 0,
            "the ordinary poll checks session ownership"
        );
        rt.work
            .poll_one_session(rt.owned_work_ports(), session, BROCA_SUBSTRATE_OWNER)
            .await;
    } else {
        let task = rt.store.get_task(id).unwrap().unwrap();
        let (fresh, snapshot) = rt
            .work
            .llm_runner_probe_missed_terminal(
                rt.work_context().ports,
                &task,
                session,
                now + 1,
                true,
            )
            .await
            .unwrap()
            .expect("the named refusal remains readable");
        assert_eq!(snapshot.run_id.as_deref(), Some(refused[0]));
        assert!(
            !rt.work
                .worker_liveness_apply_broca_terminal(
                    rt.work_context().ports,
                    &fresh,
                    &snapshot,
                    now + 1,
                    false
                )
                .await
        );
        let task = rt.store.get_task(id).unwrap().unwrap();
        assert!(
            rt.work
                .llm_runner_probe_missed_terminal(
                    rt.work_context().ports,
                    &task,
                    session,
                    now + 2,
                    true
                )
                .await
                .unwrap()
                .is_none(),
            "the next probe reads the live retry, not the stale refusal"
        );
    }
    let task = rt.store.get_task(id).unwrap().unwrap();
    assert_eq!(
        task.task_state.as_deref(),
        Some("running"),
        "a superseded refusal cannot fail the live retry"
    );
    assert!(task.terminal_reason.is_none());
    let state = parse_llm_runner_run_state(&task);
    assert_eq!(state.active_run_id.as_deref(), Some(live));
    assert_eq!(state.latest_run_id.as_deref(), Some(live));
    assert_eq!(
        broca_provider_retry(&task).attempts,
        0,
        "stale recovery spends no provider retry budget"
    );
    assert!(
        session_reads.load(Ordering::SeqCst) > 0,
        "terminal handling checks the live session, not only the refused run"
    );
    assert_eq!(sends.lock().unwrap().len(), 3);
}

#[tokio::test]
async fn worker_liveness_broca_refused_admission_retry_chain_ignores_stale_terminal() {
    refused_admission_retry_chain_stays_live(false).await;
}

#[tokio::test]
async fn worker_liveness_broca_refused_admission_retry_chain_status_poll_keeps_live_run() {
    refused_admission_retry_chain_stays_live(true).await;
}

#[tokio::test]
async fn spend_limit_pause_suppresses_idle_mason_notice_after_reset() {
    let (rt, _) = idle_mason_fixture();
    let sample: Value = serde_json::from_str(
        cortexkit_role_llm_runner::vectors::file("spend-limit-pause.json").unwrap(),
    )
    .unwrap();
    *rt.work.llm_runner_status_override.lock().unwrap() = Some(
        crate::llm_runner_consumer::decode_run_status_reply_for_test(sample["status"].clone()),
    );
    let now = 1_900_000_900_001;
    rt.recover_idle_masons(now, None).await;
    assert!(idle_mason_notices(&rt).is_empty());
    let task = rt.store.get_task("bg_idle_notice").unwrap().unwrap();
    assert_eq!(
        json!(
            crate::task_lifecycle::runner_wait::spend_limit_for_task(&task)
                .unwrap()
                .detail
        ),
        sample["status"]["spend_limit"]
    );
    assert!(crate::worker_liveness::idle_wait::display(&task, now).is_none());
}

// Broca still owns this paused run, even after the account-limit grace expires.
#[tokio::test]
async fn account_limit_pause_suppresses_idle_mason_notice() {
    let (rt, _) = idle_mason_fixture();
    let now = 901_001;
    let mut sample: Value =
        serde_json::from_slice(crate::llm_runner_consumer::account_limit_tests::PAUSED).unwrap();
    sample["resume_not_before_ms"] = json!(now + 3 * 3_600_000);
    sample["error"]["resets_at_ms"] = json!(now + 3 * 3_600_000);
    let status = crate::llm_runner_consumer::decode_run_status_reply_for_test(sample);
    assert!(
        status.is_account_limit_pause() && status.runner_wait_at(now),
        "the sample is a live runner wait"
    );
    *rt.work.llm_runner_status_override.lock().unwrap() = Some(status.clone());
    rt.recover_idle_masons(now, None).await;
    let notices = idle_mason_notices(&rt);
    let task = rt.store.get_task("bg_idle_notice").unwrap().unwrap();
    let shown = crate::worker_liveness::idle_wait::display(&task, now);
    assert!(notices.is_empty() && shown.is_none(),
            "a paused run with a live account-limit wait was reported idle: display={shown:?} notices={notices:?}");
    let expired = now + 3 * 3_600_000 + 10 * 60_000 + 1;
    assert!(!status.runner_wait_at(expired));
    rt.recover_idle_masons(expired, None).await;
    assert!(idle_mason_notices(&rt).is_empty());
    let task = rt.store.get_task("bg_idle_notice").unwrap().unwrap();
    assert!(crate::worker_liveness::idle_wait::display(&task, expired).is_none());
}

#[tokio::test]
async fn auth_required_pause_clears_an_existing_idle_mason_episode() {
    let (rt, _) = idle_mason_fixture();
    let now = 901_001;
    rt.work
        .edit_running_task_progress("bg_idle_notice", None, now - 1, |progress| {
            progress.insert("idleWait".into(), json!({"since":1_000}));
            true
        });
    let status = crate::llm_runner_consumer::decode_run_status_reply_for_test(
        json!({"state":"paused", "run_id":"auth-paused", "pause_reason":"auth_required"}),
    );
    assert_eq!(
        status.state,
        Some(crate::llm_runner_consumer::LlmRunnerLineageRunState::Paused)
    );
    *rt.work.llm_runner_status_override.lock().unwrap() = Some(status);
    rt.recover_idle_masons(now, None).await;
    assert!(idle_mason_notices(&rt).is_empty());
    let task = rt.store.get_task("bg_idle_notice").unwrap().unwrap();
    assert!(crate::worker_liveness::idle_wait::display(&task, now).is_none());
}

// Only the owned-execution monitor can send stall alerts for owned work.
#[tokio::test]
async fn owned_idle_mason_does_not_retry_the_notice_every_pass() {
    let (rt, _) = idle_mason_fixture();
    // The fixture removes the ownership row to exercise the legacy path; put it back.
    rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap().execute(
            "INSERT OR IGNORE INTO work_owner(kind,id,agent_id,created_at) VALUES('task','bg_idle_notice','agent_r90_owner',1000)",
            []).unwrap();
    let first = 901_001;
    rt.recover_idle_masons(first, None).await;
    assert!(
        idle_mason_notices(&rt).is_empty(),
        "owned work is alerted by its own monitor"
    );
    let mut versions = vec![
        rt.store
            .get_task("bg_idle_notice")
            .unwrap()
            .unwrap()
            .row_version,
    ];
    for k in 1..=3 {
        rt.recover_idle_masons(first + k * 30_000, None).await;
        versions.push(
            rt.store
                .get_task("bg_idle_notice")
                .unwrap()
                .unwrap()
                .row_version,
        );
    }
    let task = rt.store.get_task("bg_idle_notice").unwrap().unwrap();
    let progress: Value = serde_json::from_str(task.progress_json.as_deref().unwrap()).unwrap();
    assert_eq!(
        crate::worker_liveness::idle_wait::display(&task, first + 90_000).as_deref(),
        Some("idle 16m")
    );
    assert!(versions.windows(2).all(|pair| pair[0] == pair[1]),
            "each 30 s pass rewrote the owned Mason's progress (row versions {versions:?}); idleWait={}",
            progress["idleWait"]);
    assert_eq!(progress["idleWait"]["nextNoticeAt"], first + 30 * 60_000);
    assert_eq!(progress["idleWait"]["notices"], 0);
    assert_eq!(
        rt.work
            .pause_ingress_probe
            .transcript_reads
            .load(Ordering::SeqCst),
        0
    );
}

#[tokio::test]
async fn account_limit_pause_liveness_guard_expires_without_losing_the_run() {
    let (rt, task_id, session, now) = broca_terminal_backstop_fixture();
    let mut sample: Value =
        serde_json::from_slice(crate::llm_runner_consumer::account_limit_tests::PAUSED).unwrap();
    sample["run_id"] = json!("run-next");
    sample["resume_not_before_ms"] = json!(now + 60_000);
    *rt.work.llm_runner_status_override.lock().unwrap() =
        Some(crate::llm_runner_consumer::decode_run_status_reply_for_test(sample));
    assert_eq!(rt.run_unconditional_completion_sweep(now).await, 0);
    let task = rt.store.get_task(&task_id).unwrap().unwrap();
    for at in [now, now + 60_000, now + 659_999] {
        assert!(
            rt.work
                .worker_runner_wait(rt.work_context().ports, &task, &session, at)
                .await
        );
    }
    assert!(
        !rt.work
            .worker_runner_wait(rt.work_context().ports, &task, &session, now + 660_000)
            .await
    );
    let task = rt.store.get_task(&task_id).unwrap().unwrap();
    assert_eq!(task.task_state.as_deref(), Some("running"));
    assert!(rt.store.get_result(&task_id).unwrap().is_none());
}

#[tokio::test]
async fn worker_liveness_broca_cached_held_status_refreshes_without_an_extra_poll() {
    let (rt, task_id, session, now) = broca_terminal_backstop_fixture();
    *rt.work.llm_runner_status_override.lock().unwrap() = Some(
        crate::llm_runner_consumer::decode_run_status_with_held_calls_for_test(
            json!({
                "state":"paused", "run_id":"run-next",
                "held_calls":[{"call_key":"c","tool":"read","provider":"p","reason":"future_wait","held_at_ms":1}]
            }),
            true,
        ),
    );
    assert_eq!(rt.run_unconditional_completion_sweep(now).await, 0);
    let task = rt.store.get_task(&task_id).unwrap().unwrap();
    assert!(
        rt.work
            .worker_runner_wait(rt.work_context().ports, &task, &session, now)
            .await
    );
    assert!(
        rt.work
            .worker_runner_wait(rt.work_context().ports, &task, &session, now + 299_999)
            .await
    );
    assert_eq!(
        rt.work
            .pause_ingress_probe
            .status_reads
            .load(Ordering::SeqCst),
        1
    );
    *rt.work.llm_runner_status_override.lock().unwrap() = Some(
        crate::llm_runner_consumer::decode_run_status_reply_for_test(
            json!({"state":"paused", "run_id":"run-next", "held_calls":[]}),
        ),
    );
    assert_eq!(
        rt.run_unconditional_completion_sweep(now + 300_000).await,
        0
    );
    assert!(
        !rt.work
            .worker_runner_wait(rt.work_context().ports, &task, &session, now + 300_000)
            .await
    );
    assert_eq!(
        rt.work
            .pause_ingress_probe
            .status_reads
            .load(Ordering::SeqCst),
        2
    );
}

#[tokio::test]
async fn broca_run_awaits_held_pairs_never_finalize_resend_or_alarm() {
    use crate::broca_run_awaits_samples as samples;
    for body in samples::pair("held", "run.status") {
        let (rt, task_id, session, now) = broca_terminal_backstop_fixture();
        let mut snapshot =
            crate::llm_runner_consumer::decode_run_status_with_held_calls_for_test(body, true);
        // The per-run status RPC supplies the requested run ID when Broca omits it.
        snapshot.run_id = Some("run-next".into());
        *rt.work.llm_runner_status_override.lock().unwrap() = Some(snapshot.clone());
        for at in [now, now + 660_000, now + 86_400_000] {
            let task = rt.store.get_task(&task_id).unwrap().unwrap();
            assert!(
                rt.work
                    .worker_runner_wait(rt.work_context().ports, &task, &session, at)
                    .await
            );
            assert!(
                !rt.work
                    .worker_liveness_apply_broca_terminal(
                        rt.work_context().ports,
                        &task,
                        &snapshot,
                        at,
                        false
                    )
                    .await
            );
            assert!(
                rt.work
                    .handle_broca_terminal_status(
                        rt.work_context().ports,
                        &task,
                        &session,
                        BROCA_SUBSTRATE_OWNER,
                        &snapshot,
                        at
                    )
                    .await
            );
            assert_eq!(rt.run_unconditional_completion_sweep(at).await, 0);
            let task = rt.store.get_task(&task_id).unwrap().unwrap();
            assert_eq!(task.task_state.as_deref(), Some("running"));
            assert!(task.terminal_reason.is_none());
            assert!(rt.store.get_result(&task_id).unwrap().is_none());
            assert!(matches!(
                rt.work
                    .refresh_mason_nudge_contract(rt.work_context().ports, &task, &session)
                    .await,
                Some(ContractCheck::Unknown)
            ));
        }
        assert_eq!(
            prompt_or_notice_count(&rt, "broca-interrupt-resume-").unwrap(),
            0
        );
        assert_eq!(
            prompt_or_notice_count(&rt, "broca-provider-retry-").unwrap(),
            0
        );
    }
}

#[tokio::test]
async fn held_calls_status_reconciliation_refetches_holds_and_clears_without_a_pause_notice() {
    use crate::broca_held_calls_status_samples::{frames, SAMPLES};
    for (name, bytes) in SAMPLES {
        let rt = runtime();
        let now = now_ms();
        let task_id = "bg_status_reader";
        let session = "broca:status-reader";
        let row = rt
            .store
            .record_task(
                &RecordTaskInput {
                    background_task_id: task_id.into(),
                    agent: Some("explore".into()),
                    substrate: Some("broca".into()),
                    owner_provider_id: Some(BROCA_SUBSTRATE_OWNER.into()),
                    task_state: Some("running".into()),
                    status_snapshot: "running".into(),
                    ..Default::default()
                },
                now,
            )
            .unwrap();
        rt.store
            .set_task_session(task_id, session, row.row_version, now)
            .unwrap();
        let run_id = frames(bytes)
            .map(|bytes| serde_json::from_slice::<Value>(bytes).unwrap())
            .find(|frame| frame["unit"]["type"] == "run_started")
            .unwrap()["unit"]["run_id"]
            .as_str()
            .unwrap()
            .to_owned();
        rt.store
            .set_task_substrate_run_json(
                task_id,
                Some(&json!({"active_run_id":run_id,"latest_run_id":run_id}).to_string()),
                now,
            )
            .unwrap();
        let task = rt.store.get_task(task_id).unwrap().unwrap();
        let session_ref = crate::bus::broca_run_events::session_ref_for(
            &task_project_root(&rt.core_ctx.project_root, &task),
            session,
        );
        rt.core_ctx.broca_run_events.attached();
        rt.core_ctx
            .broca_run_events
            .note_worker(&session_ref, session, BROCA_SUBSTRATE_OWNER);
        rt.core_ctx
            .broca_run_events
            .note_worker_run(&session_ref, Some(&run_id));
        assert!(rt
            .core_ctx
            .broca_run_events
            .worker_status_due(&session_ref, true));
        let mut snapshot = crate::llm_runner_consumer::decode_run_status_reply_for_test(
            json!({"state":"active","run_id":run_id}),
        );
        rt.remember_broca_status(&task, &snapshot, now);
        let mut holding = false;
        for bytes in frames(bytes) {
            let mut frame: Value = serde_json::from_slice(bytes).unwrap();
            let event = parse_subscription_event(session, bytes, false).unwrap();
            if frame["kind"] != "control" {
                continue;
            }
            assert!(
                rt.work
                    .task_lifecycle_reconcile_broca_run(rt.work_context().ports, session, &event)
                    .await,
                "{name}"
            );
            let task = rt.store.get_task(task_id).unwrap().unwrap();
            if frame["unit"]["type"] == "status" {
                assert!(
                    rt.cached_broca_status(&task, session, now_ms()).is_none(),
                    "{name}: a partial push invalidates the full-status cache"
                );
                assert_eq!(
                    event.run_observation,
                    Some(HarnessRunObservation::Active),
                    "{name}"
                );
                assert!(rt.core_ctx.broca_run_events.worker_status_pending(&session_ref), "{name}: eventless status must request the read previously triggered by a pause notice");
                let (polls, progress) = rt.core_ctx.broca_run_events.take_worker_wakes();
                assert_eq!(
                    polls,
                    vec![(session.to_owned(), BROCA_SUBSTRATE_OWNER.to_owned())],
                    "{name}"
                );
                assert!(progress.is_empty(), "{name}");
                assert!(rt
                    .core_ctx
                    .broca_run_events
                    .worker_status_due(&session_ref, true));
                frame["run_id"] = frame["unit"]["run_id"].clone();
                snapshot = crate::llm_runner_consumer::decode_run_status_with_held_calls_for_test(
                    frame.clone(),
                    true,
                );
                holding = frame.get("held_calls").is_some();
                *rt.work.llm_runner_status_override.lock().unwrap() = Some(snapshot.clone());
                assert_eq!(
                    rt.work
                        .worker_runner_wait(rt.work_context().ports, &task, session, now_ms())
                        .await,
                    holding,
                    "{name}"
                );
                assert_eq!(
                    snapshot.state,
                    Some(crate::llm_runner_consumer::LlmRunnerLineageRunState::Active),
                    "{name}"
                );
            } else if holding {
                assert!(
                    rt.cached_broca_status(&task, session, now_ms())
                        .unwrap()
                        .runner_wait(),
                    "{name}: ordinary frames do not clear the hold"
                );
            }
            if frame["unit"]["type"] == "run_finished" {
                assert_eq!(
                    event.run_observation,
                    Some(HarnessRunObservation::Completed),
                    "{name}"
                );
                assert!(!holding, "{name}");
            }
            assert_eq!(
                rt.store
                    .get_task(task_id)
                    .unwrap()
                    .unwrap()
                    .task_state
                    .as_deref(),
                Some("running"),
                "{name}"
            );
        }
        assert_eq!(
            holding,
            name.starts_with("after/") && name.contains("listed"),
            "{name}"
        );
        assert_eq!(
            rt.core_ctx
                .broca_run_events
                .session_change_count(&session_ref),
            0,
            "subscribe statuses must not masquerade as bus transcript events"
        );
    }
}

#[tokio::test]
async fn held_calls_status_delivery_waits_then_releases_held_messages_without_settling_steers() {
    use crate::broca_held_calls_status_samples::{frames, SAMPLES};
    for (name, bytes) in SAMPLES.iter().filter(|(name, _)| {
        name.starts_with("after/") && name.contains("settled") && !name.contains("ordinary")
    }) {
        let (rt, task_id, session, now) = broca_terminal_backstop_fixture();
        register_parent_heads(&rt);
        rusqlite::Connection::open(&rt.core_ctx.sqlite_path)
            .unwrap()
            .execute(
                "UPDATE manager_task SET agent='explore' WHERE background_task_id=?1",
                [&task_id],
            )
            .unwrap();
        let run_id = frames(bytes)
            .map(|bytes| serde_json::from_slice::<Value>(bytes).unwrap())
            .find(|frame| frame["unit"]["type"] == "run_started")
            .unwrap()["unit"]["run_id"]
            .as_str()
            .unwrap()
            .to_owned();
        let mut state = crate::llm_runner_consumer::LlmRunnerRunState::default();
        state.active_run_id = Some(run_id.clone());
        state.latest_run_id = Some(run_id.clone());
        state.pending_steers.insert(
            "pending-steer".into(),
            crate::llm_runner_consumer::PendingSteer {
                run_id: Some(run_id.clone()),
                request: json!({"send_id":"pending-steer","prompt":"steer"}),
                ..Default::default()
            },
        );
        state.held_sends.push(crate::llm_runner_consumer::HeldSend {
            effect_id: "held-message".into(),
            payload: json!({"prompt":"deliver after the wait"}),
        });
        rt.store
            .set_task_substrate_run_json(
                &task_id,
                Some(&serde_json::to_string(&state).unwrap()),
                now,
            )
            .unwrap();
        *rt.work.dispatch_outcome_override.lock().unwrap() = Some(DispatchOutcome::Result {
            result_json: "{}".into(),
        });
        for bytes in frames(bytes) {
            let mut frame: Value = serde_json::from_slice(bytes).unwrap();
            let event = parse_subscription_event(&session, bytes, false).unwrap();
            if frame["kind"] != "control" {
                continue;
            }
            rt.work
                .task_lifecycle_reconcile_broca_run(rt.work_context().ports, &session, &event)
                .await;
            if frame["unit"]["type"] != "status" {
                continue;
            }
            frame["run_id"] = frame["unit"]["run_id"].clone();
            *rt.work.llm_runner_status_override.lock().unwrap() = Some(
                crate::llm_runner_consumer::decode_run_status_with_held_calls_for_test(
                    frame.clone(),
                    true,
                ),
            );
            rt.work
                .poll_one_session(rt.owned_work_ports(), &session, BROCA_SUBSTRATE_OWNER)
                .await;
            let task = rt.store.get_task(&task_id).unwrap().unwrap();
            let state = parse_llm_runner_run_state(&task);
            if frame.get("held_calls").is_some() {
                assert_eq!(state.held_sends.len(), 1, "{name}");
                assert!(
                    rt.store.get_intent("held-message").unwrap().is_none(),
                    "{name}"
                );
            } else {
                assert!(state.held_sends.is_empty(), "{name}");
                assert_eq!(
                    rt.store.get_intent("held-message").unwrap().unwrap().status,
                    EffectStatus::Completed,
                    "{name}"
                );
            }
            assert!(
                state.pending_steers.contains_key("pending-steer"),
                "{name}: status alone cannot establish steer consumption"
            );
            assert_eq!(
                state.active_run_id.as_deref(),
                Some(run_id.as_str()),
                "{name}"
            );
            assert_eq!(task.task_state.as_deref(), Some("running"), "{name}");
        }
    }
}

#[tokio::test]
async fn worker_liveness_broca_wait_cache_expires_and_rejects_replaced_runs_and_tasks() {
    let (rt, task_id, session, now) = broca_terminal_backstop_fixture();
    let task = rt.store.get_task(&task_id).unwrap().unwrap();
    let held = crate::llm_runner_consumer::decode_run_status_with_held_calls_for_test(
        json!({
            "state":"paused", "run_id":"run-next",
            "held_calls":[{"call_key":"c","tool":"read","provider":"p","reason":"future_wait","held_at_ms":1}]
        }),
        true,
    );
    rt.remember_broca_status(&task, &held, now);
    assert!(rt
        .cached_broca_status(&task, &session, now + 299_999)
        .unwrap()
        .runner_wait_at(now + 299_999));
    assert!(rt
        .cached_broca_status(&task, &session, now + 300_000)
        .is_none());
    let mut successor = task.clone();
    let mut state: Value =
        serde_json::from_str(successor.substrate_run_json.as_deref().unwrap()).unwrap();
    state["active_run_id"] = json!("successor");
    state["latest_run_id"] = json!("successor");
    successor.substrate_run_json = Some(state.to_string());
    let mut restarted = task.clone();
    restarted.started_at = Some(now + 1);
    let mut replacement = task.clone();
    replacement.background_task_id = "replacement-task".into();
    for changed in [successor, restarted, replacement] {
        rt.remember_broca_status(&task, &held, now);
        assert!(rt.cached_broca_status(&changed, &session, now).is_none());
    }
    let mut missing_id = held.clone();
    missing_id.run_id = None;
    rt.remember_broca_status(&task, &missing_id, now);
    assert!(rt.cached_broca_status(&task, &session, now).is_none());
    rt.remember_broca_status(&task, &held, now);
    rt.drop_candidacy(&session);
    assert!(rt.cached_broca_status(&task, &session, now).is_none());
}

#[tokio::test]
async fn worker_liveness_broca_terminal_backstop_reconciles_completed_owner_hold() {
    let (rt, task_id, _, now) = broca_terminal_backstop_fixture();
    rt.store
        .record_task_pause(&task_id, "ses_parent", "hold", Some("run-next"), now - 100)
        .unwrap();
    *rt.work.llm_runner_status_override.lock().unwrap() = Some(
        crate::llm_runner_consumer::decode_run_status_reply_for_test(
            json!({"state":"completed", "run_id":"run-next", "reason":"completed", "undelivered_steers":[]}),
        ),
    );
    assert_eq!(rt.run_unconditional_completion_sweep(now).await, 1);
    assert!(!rt.work.worker_is_paused(&task_id));
    assert_eq!(
        rt.store
            .get_task(&task_id)
            .unwrap()
            .unwrap()
            .task_state
            .as_deref(),
        Some("completed")
    );
}

#[tokio::test]
async fn worker_liveness_broca_terminal_backstop_rejects_wrong_run_and_applies_cancelled() {
    for (run, state, terminal) in [
        ("run-previous", "completed", false),
        ("run-next", "cancelled", true),
        ("run-next", "error", true),
    ] {
        let (rt, task_id, _, now) = broca_terminal_backstop_fixture();
        *rt.work.llm_runner_status_override.lock().unwrap() = Some(
            crate::llm_runner_consumer::decode_run_status_reply_for_test(
                json!({"state":state, "run_id":run, "reason":state, "error": if state == "error" { json!({"class":"permanent", "provider_code":"invalid_request", "message":"bad request", "status":400}) } else { Value::Null }}),
            ),
        );
        rt.run_unconditional_completion_sweep(now).await;
        let task = rt.store.get_task(&task_id).unwrap().unwrap();
        assert_eq!(
            task.recovery_state == "terminal",
            terminal,
            "{run} {state}: {task:?}"
        );
        assert_ne!(task.task_state.as_deref(), Some("completed"));
    }
}

#[tokio::test]
async fn signed_reasoning_cause_worker_liveness_and_mason_task_wait_readers() {
    for &(name, bytes) in crate::broca_run_error_cause_samples::STATUS {
        let (rt, task_id, _, now) = broca_terminal_backstop_fixture();
        let mut snapshot = crate::llm_runner_consumer::run_error_cause_tests::status(bytes);
        // run.status may omit run_id; the consumer fills it from the requested run.
        snapshot.run_id = Some("run-next".into());
        *rt.work.llm_runner_status_override.lock().unwrap() = Some(snapshot);
        rt.run_unconditional_completion_sweep(now).await;
        let task = rt.store.get_task(&task_id).unwrap().unwrap();
        assert_eq!(task.recovery_state, "terminal", "{name}");
        assert_ne!(task.task_state.as_deref(), Some("completed"), "{name}");
        assert!(
            crate::routing_wait::mason_task_wait(&rt.store, &task).is_none(),
            "{name}"
        );
        assert!(
            rt.store.routing_wait_for_task(&task_id).unwrap().is_none(),
            "{name}"
        );
        let progress: Value = task
            .progress_json
            .as_deref()
            .map(|s| serde_json::from_str(s).unwrap())
            .unwrap_or_default();
        let retry = &progress["brocaProviderRetry"];
        assert_eq!(retry["attempts"], 0, "{name}: {progress}");
        assert!(retry["pending"].is_null(), "{name}: {progress}");
        assert_eq!(
            retry["terminal_provider_outcome"]["provider_outcome"]["errorClass"], "permanent",
            "{name}: {progress}"
        );
        assert_eq!(
            prompt_or_notice_count(&rt, "mason-account-resume-").unwrap(),
            0,
            "{name}"
        );
    }
}

const ANTIGRAVITY_QUOTA_FIXTURE: &str = "All 1 account(s) rate-limited for gemini. Quota resets in 28m 26s. Add more accounts with `opencode auth login` or wait and retry.";
const ANTIGRAVITY_QUOTA_NINE_MINUTE_FIXTURE: &str = "All 1 account(s) rate-limited for gemini. Quota resets in 9m 40s. Add more accounts with `opencode auth login` or wait and retry.";
/// A day-long quota wall uses the same reset grammar as a minute-scale wall.
const ANTIGRAVITY_QUOTA_DAY_FIXTURE: &str = "All 1 account(s) rate-limited for gemini. Quota resets in 26h 22m. Add more accounts with `opencode auth login` or wait and retry.";

#[test]
fn host_quota_banner_parses_every_reset_window_shape_the_host_prints() {
    let parsed = crate::worker_liveness::parse_host_rate_limit_text(ANTIGRAVITY_QUOTA_DAY_FIXTURE)
        .expect("hours and minutes");
    assert_eq!(parsed.retry_after_secs, 26 * 3_600 + 22 * 60);
    assert_eq!(parsed.reset_window, "26h 22m");
    let banner = |window: &str| {
        format!("All 1 account(s) rate-limited for gemini. Quota resets in {window}. Add more accounts with `opencode auth login` or wait and retry.")
    };
    assert_eq!(
        crate::worker_liveness::parse_host_rate_limit_text(&banner("3h"))
            .unwrap()
            .retry_after_secs,
        3 * 3_600
    );
    assert_eq!(
        crate::worker_liveness::parse_host_rate_limit_text(&banner("45s"))
            .unwrap()
            .retry_after_secs,
        45
    );
    assert_eq!(
        crate::worker_liveness::parse_host_rate_limit_text(&banner("1h 5m"))
            .unwrap()
            .retry_after_secs,
        3_900
    );
    for malformed in [
        "22m 26h",
        "26h 22m 5s 1s",
        "26x 22m",
        "h 22m",
        "26h 70m",
        "",
    ] {
        assert!(
            crate::worker_liveness::parse_host_rate_limit_text(&banner(malformed)).is_none(),
            "{malformed:?} must not parse"
        );
    }
}

fn provider_quota_message(text: &str, created_at: i64, seq: &str) -> CanonicalMessage {
    CanonicalMessage {
        notice: false,
        message_id: None,
        role: "assistant".into(),
        parts: vec![
            CanonicalPart::Text { text: text.into() },
            CanonicalPart::TurnEnd {
                stop_reason: StopReason::Stop,
            },
        ],
        created_at,
        completed_at: Some(created_at),
        seq: Some(seq.into()),
        is_compaction: false,
        error: None,
    }
}

#[test]
fn host_rate_limit_parser_decodes_exact_reset_and_rejects_quota_prose_mutation_proof() {
    let parsed = crate::worker_liveness::parse_host_rate_limit_text(ANTIGRAVITY_QUOTA_FIXTURE)
        .expect("exact Antigravity host banner");
    assert_eq!(parsed.provider, "gemini");
    assert_eq!(parsed.reset_window, "28m 26s");
    assert_eq!(parsed.retry_after_secs, 28 * 60 + 26);
    assert_eq!(
        parsed.host_text.as_bytes(),
        ANTIGRAVITY_QUOTA_FIXTURE.as_bytes()
    );

    let short =
        crate::worker_liveness::parse_host_rate_limit_text(ANTIGRAVITY_QUOTA_NINE_MINUTE_FIXTURE)
            .expect("nine-minute Antigravity host banner");
    assert_eq!(short.reset_window, "9m 40s");
    assert_eq!(short.retry_after_secs, 9 * 60 + 40);

    assert!(crate::worker_liveness::parse_host_rate_limit_text(
        "The provider quota resets in 9m 40s, so the next dispatch should wait."
    )
    .is_none());
}

#[tokio::test]
async fn host_rate_limit_terminalizes_typed_reports_outcome_and_wakes_with_reset_mutation_proof() {
    let recorder = Arc::new(FakeRouteCooldownRecorder::default());
    let rt = runtime_with_cooldown_recorder(recorder.clone());
    register_parent_heads(&rt);
    let task_id = "bg-host-quota-class";
    let session_id = "ses-host-quota-class";
    let recorded = rt
        .store
        .record_task(
            &RecordTaskInput {
                background_task_id: task_id.into(),
                parent_session_id: Some("ses-host-quota-parent".into()),
                agent: Some("mason".into()),
                status_snapshot: "running".into(),
                task_state: Some("running".into()),
                owner_provider_id: Some("prov-host-quota".into()),
                parent_provider_id: Some("prov-host-quota".into()),
                routing_json: Some(
                    json!({
                        "decisionID": "dec-host-quota",
                        "routeKey": "google/antigravity-gemini-3.8-flash",
                    })
                    .to_string(),
                ),
                ..Default::default()
            },
            1_000,
        )
        .unwrap();
    rt.store
        .set_task_session(task_id, session_id, recorded.row_version, 1_001)
        .unwrap();
    let messages = vec![provider_quota_message(
        ANTIGRAVITY_QUOTA_FIXTURE,
        2_000,
        "msg-host-quota",
    )];

    let (reason, message) = match rt
        .work
        .check_finalization_contract(rt.work_context().ports, session_id, &messages)
        .await
    {
        ContractCheck::ImmediateTerminal { reason, message } => (reason, message),
        ContractCheck::Failed { .. } => (
            crate::finalization_contract::OUTPUT_CONTRACT_MISSING,
            "finished without meeting its finalization contract after repeated nudges".to_string(),
        ),
        _ => panic!("host quota banner must be an immediate typed terminal"),
    };
    assert!(
        rt.work
            .terminalize_session(
                rt.work_context().ports,
                session_id,
                TaskTransitionEvent::SessionError,
                reason,
                Some(message),
            )
            .await
    );

    let terminal = rt.store.get_task(task_id).unwrap().unwrap();
    assert_eq!(
        terminal.terminal_reason.as_deref(),
        Some(crate::worker_liveness::PROVIDER_QUOTA_EXHAUSTED)
    );
    assert_eq!(
        terminal.last_error.as_deref(),
        Some(ANTIGRAVITY_QUOTA_FIXTURE)
    );
    let (_, notify_id) = run_scoped_finalization_ids(&terminal);
    let wake = completion_notice(&rt, &notify_id)
        .unwrap()
        .expect("parent wake");
    assert!(wake
        .payload_json
        .contains("provider gemini was rate-limited"));
    assert!(wake.payload_json.contains("quota resets in 28m 26s"));
    assert!(!wake
        .payload_json
        .contains("finished without meeting its finalization contract"));

    for _ in 0..20 {
        if !recorder.outcome_calls.lock().unwrap().is_empty() {
            break;
        }
        tokio::task::yield_now().await;
    }
    assert_eq!(
        recorder.outcome_calls.lock().unwrap().as_slice(),
        &[(
            "dec-host-quota".to_string(),
            RouteOutcome::QuotaExhausted {
                retry_after_secs: 28 * 60 + 26,
            },
            Some(ANTIGRAVITY_QUOTA_FIXTURE.to_string()),
        )]
    );
}

/// A sidekick has no finalization contract, but a host rate-limit banner is still the
/// whole reply: the parent otherwise receives the banner as research and the route
/// is never cooled.
#[tokio::test]
async fn host_rate_limit_is_terminal_for_sidekicks_too() {
    let recorder = Arc::new(FakeRouteCooldownRecorder::default());
    let rt = runtime_with_cooldown_recorder(recorder.clone());
    let task_id = "bg-host-quota-sidekick";
    let session_id = "ses-host-quota-sidekick";
    let recorded = rt
        .store
        .record_task(
            &RecordTaskInput {
                background_task_id: task_id.into(),
                parent_session_id: Some("ses-host-quota-sidekick-parent".into()),
                agent: Some("explore".into()),
                status_snapshot: "running".into(),
                task_state: Some("running".into()),
                owner_provider_id: Some("prov-host-quota".into()),
                parent_provider_id: Some("prov-host-quota".into()),
                routing_json: Some(
                    json!({
                        "decisionID": "dec-host-quota-sidekick",
                        "routeKey": "google/antigravity-gemini-3.8-flash",
                    })
                    .to_string(),
                ),
                ..Default::default()
            },
            1_000,
        )
        .unwrap();
    rt.store
        .set_task_session(task_id, session_id, recorded.row_version, 1_001)
        .unwrap();
    let messages = vec![provider_quota_message(
        ANTIGRAVITY_QUOTA_FIXTURE,
        2_000,
        "msg-host-quota-sidekick",
    )];
    match rt
        .work
        .check_finalization_contract(rt.work_context().ports, session_id, &messages)
        .await
    {
        ContractCheck::ImmediateTerminal { reason, .. } => {
            assert_eq!(reason, crate::worker_liveness::PROVIDER_QUOTA_EXHAUSTED)
        }
        _ => panic!("a sidekick's quota banner must be an immediate typed terminal"),
    }
}

/// The completion gate hands the worker, and the task record, the specific reason its result
/// block was refused; an unterminated block that is exactly one declaration is accepted.
#[tokio::test]
async fn contract_refusal_reason_reaches_the_nudge_and_the_task_record() {
    let rt = runtime_with_cooldown_recorder(Arc::new(FakeRouteCooldownRecorder::default()));
    let task_id = "bg-contract-refusal-reason";
    let session_id = "ses-contract-refusal-reason";
    let recorded = rt
        .store
        .record_task(
            &RecordTaskInput {
                background_task_id: task_id.into(),
                parent_session_id: Some("ses-contract-refusal-parent".into()),
                agent: Some("mason".into()),
                status_snapshot: "running".into(),
                task_state: Some("running".into()),
                owner_provider_id: Some("prov-contract-refusal".into()),
                ..Default::default()
            },
            1_000,
        )
        .unwrap();
    rt.store
        .set_task_session(task_id, session_id, recorded.row_version, 1_001)
        .unwrap();
    let declaration = r#"{"status":"completed","changed_files":[],"verified":[],"notes":[],"mutation_evidence":[],"confidence":null,"least_confident":[]}"#;

    let trailing = provider_quota_message(
        &format!("<alfonso_background_result>\n{declaration}\nThat is all."),
        2_000,
        "msg-contract-refusal-trailing",
    );
    match rt
        .work
        .check_finalization_contract(rt.work_context().ports, session_id, &[trailing])
        .await
    {
        ContractCheck::Failed {
            kind,
            nudge_text,
            refusal,
            ..
        } => {
            assert_eq!(kind, "missing_contract");
            assert!(
                refusal.starts_with(
                    "missing_contract: the block has no closing </alfonso_background_result> tag"
                ) && refusal.contains("trailing characters at line 2 column 1"),
                "{refusal}"
            );
            let detail = refusal.trim_start_matches("missing_contract: ");
            assert!(
                nudge_text.contains(detail),
                "the worker must read the reason: {nudge_text}"
            );
            assert!(
                crate::finalization_contract::contract_exhausted_error(Some(&refusal))
                    .ends_with(&refusal)
            );
        }
        _ => panic!("an unterminated block with trailing prose must be refused"),
    }

    let unterminated = provider_quota_message(
        &format!("<alfonso_background_result>\n{declaration}\n"),
        2_100,
        "msg-contract-refusal-unterminated",
    );
    assert!(matches!(
        rt.work
            .check_finalization_contract(rt.work_context().ports, session_id, &[unterminated])
            .await,
        ContractCheck::Satisfied
    ));
}

/// Seed a running first-run worker with a routed decision, as the zombie-start backstop finds it.
fn seed_first_run_worker_for_zombie_check(
    rt: &Arc<ManagerRuntime>,
    task_id: &str,
    session_id: &str,
) {
    let recorded = rt
        .store
        .record_task(
            &RecordTaskInput {
                background_task_id: task_id.into(),
                parent_session_id: Some(format!("{session_id}-parent")),
                agent: Some("mason".into()),
                status_snapshot: "running".into(),
                task_state: Some("running".into()),
                owner_provider_id: Some("prov-host-boot".into()),
                parent_provider_id: Some("prov-host-boot".into()),
                routing_json: Some(
                    json!({
                        "decisionID": format!("dec-{task_id}"),
                        "routeKey": "anthropic/claude-opus-5-5",
                    })
                    .to_string(),
                ),
                ..Default::default()
            },
            1_000,
        )
        .unwrap();
    rt.store
        .set_task_session(task_id, session_id, recorded.row_version, 1_001)
        .unwrap();
}

/// If the host instance for the worker's directory never finishes booting, the
/// first prompt stays in flight until its reconcile budget runs out and settles
/// terminal. The session then goes idle with no output. That is a host failure:
/// the task must be failed by that name, and the model route must not be charged
/// (no decision outcome, no silent-hang cooldown).
#[tokio::test]
async fn an_undelivered_first_prompt_fails_by_name_without_charging_the_route() {
    let recorder = Arc::new(FakeRouteCooldownRecorder::default());
    let rt = runtime_with_cooldown_recorder(recorder.clone());
    let task_id = "bg-host-never-booted";
    let session_id = "ses-host-never-booted";
    seed_first_run_worker_for_zombie_check(&rt, task_id, session_id);
    let effect_id = format!("initial-prompt-{task_id}");
    rt.work
        .dispatch_scripted_effect(
            EffectDispatchInput {
                effect_id: effect_id.clone(),
                task_id: Some(task_id.into()),
                effect_type: "prompt_session".into(),
                target_session: Some(session_id.into()),
                owner_provider: "prov-host-boot".into(),
                transport: Some("in_process".into()),
                payload: json!({ "target_session_id": session_id }),
                reconcile_deadline: Some(now_ms() + 300_000),
            },
            DispatchOutcome::OutcomeUnknown,
        )
        .await
        .unwrap();
    let in_flight = rt.store.get_intent(&effect_id).unwrap().unwrap();
    apply_action(
        rt.store.as_ref(),
        &in_flight,
        ReconcileAction::Terminalize {
            reason: prefrontal_core::effects::UNDELIVERED_RECONCILE_EXHAUSTED.into(),
        },
        now_ms(),
    )
    .unwrap();

    rt.work
        .terminalize_zombie(rt.work_context().ports, session_id, Some(60_000))
        .await;

    let terminal = rt.store.get_task(task_id).unwrap().unwrap();
    assert_eq!(terminal.task_state.as_deref(), Some("error"));
    assert_eq!(
        terminal.terminal_reason.as_deref(),
        Some(INITIAL_PROMPT_UNDELIVERED)
    );
    let detail = terminal.last_error.as_deref().expect("failure text");
    assert!(
        detail.contains("prov-host-boot"),
        "names the host provider: {detail}"
    );
    assert!(detail.contains(session_id), "names the session: {detail}");
    assert!(
        detail.contains(prefrontal_core::effects::UNDELIVERED_RECONCILE_EXHAUSTED),
        "{detail}"
    );
    for _ in 0..20 {
        tokio::task::yield_now().await;
    }
    assert!(
        recorder.outcome_calls.lock().unwrap().is_empty(),
        "no route outcome may be recorded for a host that never delivered the prompt"
    );
    assert!(
        recorder.calls.lock().unwrap().is_empty(),
        "no silent-hang cooldown may be charged to the route"
    );
    assert_eq!(
        route_outcome_for_terminal(INITIAL_PROMPT_UNDELIVERED, false),
        None
    );
}

/// Twin: the same idle, output-less session whose first prompt WAS delivered stays a
/// zombie start, and its route is charged as a launch failure. This is what proves the
/// recorder above would have seen a charge.
#[tokio::test]
async fn a_delivered_first_prompt_with_no_output_stays_a_zombie_start() {
    let recorder = Arc::new(FakeRouteCooldownRecorder::default());
    let rt = runtime_with_cooldown_recorder(recorder.clone());
    let task_id = "bg-delivered-no-output";
    let session_id = "ses-delivered-no-output";
    seed_first_run_worker_for_zombie_check(&rt, task_id, session_id);
    rt.work
        .dispatch_scripted_effect(
            EffectDispatchInput {
                effect_id: format!("initial-prompt-{task_id}"),
                task_id: Some(task_id.into()),
                effect_type: "prompt_session".into(),
                target_session: Some(session_id.into()),
                owner_provider: "prov-host-boot".into(),
                transport: Some("in_process".into()),
                payload: json!({ "target_session_id": session_id }),
                reconcile_deadline: Some(now_ms() + 300_000),
            },
            DispatchOutcome::Result {
                result_json: "{}".into(),
            },
        )
        .await
        .unwrap();

    rt.work
        .terminalize_zombie(rt.work_context().ports, session_id, None)
        .await;

    let terminal = rt.store.get_task(task_id).unwrap().unwrap();
    assert_eq!(terminal.terminal_reason.as_deref(), Some("zombie_start"));
    for _ in 0..20 {
        if !recorder.outcome_calls.lock().unwrap().is_empty() {
            break;
        }
        tokio::task::yield_now().await;
    }
    let outcomes = recorder.outcome_calls.lock().unwrap().clone();
    assert_eq!(outcomes.len(), 1, "{outcomes:?}");
    assert_eq!(outcomes[0].1, RouteOutcome::LaunchFailed);
}

#[tokio::test]
async fn recognized_host_rate_limit_sends_zero_finalize_nudges_mutation_proof() {
    let rt = runtime();
    let task_id = "bg-host-quota-no-nudge";
    let session_id = "ses-host-quota-no-nudge";
    seed_probe_worker(&rt, task_id, session_id, "mason", None, 1_000);
    *rt.work.dispatch_outcome_override.lock().unwrap() = Some(DispatchOutcome::Result {
        result_json: "{}".into(),
    });
    let messages = vec![provider_quota_message(
        ANTIGRAVITY_QUOTA_FIXTURE,
        2_000,
        "msg-host-quota-no-nudge",
    )];

    let counted_as_nudge = rt
        .work
        .maybe_nudge_undeclared_idle(
            rt.work_context().ports,
            &rt.store.get_task(task_id).unwrap().unwrap(),
            session_id,
            &messages,
            2_000 + WORKER_POST_PROMPT_QUIET_MS,
            false,
        )
        .await;
    assert_eq!(
        prompt_or_notice_count(&rt, &format!("undeclared-idle-finalize-{task_id}-")).unwrap(),
        0,
        "a recognized host quota terminal must never mint a finalize prompt"
    );
    assert!(!counted_as_nudge);
    assert_eq!(
        rt.store
            .get_task(task_id)
            .unwrap()
            .unwrap()
            .terminal_reason
            .as_deref(),
        Some(crate::worker_liveness::PROVIDER_QUOTA_EXHAUSTED)
    );
}

#[test]
fn resumed_quiet_task_fires_second_resume() {
    let landed_at = 1_000;
    assert_eq!(
        transport_resume_liveness_action(
            true,
            landed_at + WORKER_POST_PROMPT_QUIET_MS,
            Some(landed_at),
            landed_at,
            1,
        ),
        TransportResumeLivenessAction::ScheduleNext,
        "a delivered first resume with no newer real activity must re-enter the same ladder"
    );
}

#[test]
fn transport_resume_dead_trailer_keeps_subject_but_omits_volatile_cleanliness() {
    let repo = prefrontal_test_support::scratch_root().join(format!(
        "transport-resume-trailer-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let base_sha = init_git_repo(&repo);
    std::fs::write(repo.join("README.md"), "preserved work\n").unwrap();
    let status = Command::new("git")
        .arg("-C")
        .arg(&repo)
        .args(["commit", "-am", "mason: preserve work"])
        .status()
        .unwrap();
    assert!(status.success());
    let task = ManagerTaskRecord {
        worktree_json: Some(
            serde_json::json!({
                "path": repo.to_string_lossy(),
                "branch": "main",
                "baseSha": base_sha,
                "repoRoot": repo.to_string_lossy(),
            })
            .to_string(),
        ),
        ..Default::default()
    };

    assert_eq!(
        transport_resume_dead_worktree_trailer(&task),
        "1 commit ahead ('mason: preserve work')"
    );
    let _ = std::fs::remove_dir_all(repo);
}

#[test]
fn budget_exhausted_resumed_quiet_fails_with_count_trailer() {
    let landed_at = 1_000;
    assert_eq!(
        transport_resume_liveness_action(
            true,
            landed_at + WORKER_POST_PROMPT_QUIET_MS,
            Some(landed_at),
            landed_at,
            TRANSPORT_AUTO_RESUME_MAX,
        ),
        TransportResumeLivenessAction::Fail
    );
    let trailer = transport_resume_dead_error(
        TRANSPORT_AUTO_RESUME_MAX,
        "1 commit ahead ('mason: preserve work')",
    );
    assert!(trailer.contains("transport_resume_dead: resumed 2x, session never generated"));
    assert!(trailer.contains("1 commit ahead ('mason: preserve work')"));
}

#[test]
fn transport_resume_liveness_predicate_mutation_proof() {
    let landed_at = 10_000;
    let due = landed_at + WORKER_POST_PROMPT_QUIET_MS;
    assert_eq!(
        transport_resume_liveness_action(true, due, Some(landed_at), landed_at, 1),
        TransportResumeLivenessAction::ScheduleNext
    );
    assert_eq!(
        transport_resume_liveness_action(true, due, Some(landed_at), landed_at + 1, 1),
        TransportResumeLivenessAction::ClearLanded,
        "new candidacy/transcript activity must disarm the quiet-resume reader"
    );
    assert_eq!(
        transport_resume_liveness_action(false, due, Some(landed_at), landed_at, 1),
        TransportResumeLivenessAction::None,
        "a busy deep-thinker is never dead merely because its transcript is quiet"
    );
}

#[test]
fn active_status_without_a_new_message_preserves_the_single_resume_budget() {
    let state = SilentStallState {
        suspect_since: Some(10),
        consecutive_stale_probes: 2,
        resume_sent_at: Some(20),
        last_generated_at: Some(5),
        ..Default::default()
    };
    let quiet_active = silent_stall_observation_state(&state, &(5, None), 30, false);
    assert_eq!(quiet_active.suspect_since, Some(10));
    assert_eq!(quiet_active.resume_sent_at, Some(20));

    let generated = silent_stall_observation_state(&state, &(31, Some("msg-new".into())), 31, true);
    assert_eq!(generated.suspect_since, None);
    assert_eq!(generated.resume_sent_at, None);
    assert_eq!(generated.released_at, Some(31));
    assert_eq!(
        generated.release_reason.as_deref(),
        Some("assistant_generation_advanced")
    );
}

#[test]
fn newest_assistant_message_orders_same_millisecond_bursts() {
    for last in [10, 100] {
        let messages: Vec<_> = ((last - 2)..=last)
            .rev()
            .map(|ordinal| {
                let mut message = pending_tool_transcript(1_000).remove(0);
                message.seq = Some(MessageOrder::Ordinal(ordinal));
                message
            })
            .collect();
        assert_eq!(
            newest_assistant_message(&messages).unwrap().seq,
            Some(MessageOrder::Ordinal(last))
        );
        assert_eq!(
            newest_assistant_recency(&messages),
            (1_000, Some(MessageOrder::Ordinal(last)))
        );
    }
}

#[test]
fn pending_tool_busy_orders_same_millisecond_bursts() {
    for last in [10, 100] {
        let mut old = pending_tool_transcript(1_000).remove(0);
        old.seq = Some(MessageOrder::Ordinal(last - 1));
        let mut latest = old.clone();
        latest.seq = Some(MessageOrder::Ordinal(last));
        latest.parts = vec![CanonicalPart::Text {
            text: "finished".into(),
        }];
        assert_eq!(pending_tool_busy(&[latest, old], 500, 2_000), None);
    }
}

#[test]
fn pending_notify_never_becomes_tool_busy_evidence() {
    let mut messages = pending_tool_transcript(1_000);
    for part in &mut messages[0].parts {
        if let CanonicalPart::ToolCall { state, .. } = part {
            *state = Some(ToolCallState::Running);
        }
    }
    assert!(pending_tool_busy(&messages, 500, 2_000).is_some());
    assert!(pending_tool_busy_without_provider_boundary(&messages, 2_000).is_some());
    for part in &mut messages[0].parts {
        if let CanonicalPart::ToolCall { name, .. } = part {
            *name = "notify".into();
        }
    }
    assert_eq!(pending_tool_busy(&messages, 500, 2_000), None);
    assert_eq!(
        pending_tool_busy_without_provider_boundary(&messages, 2_000),
        None
    );
}

#[test]
fn newest_assistant_message_preserves_opencode_id_order() {
    let mut older = pending_tool_transcript(1_000).remove(0);
    older.seq = Some(MessageOrder::OpenCodeId(
        "msg_Example0000000000000000101".into(),
    ));
    let mut newer = older.clone();
    newer.seq = Some(MessageOrder::OpenCodeId(
        "msg_Example0000000000000000102".into(),
    ));
    let expected = newer.seq.clone();
    assert_eq!(
        newest_assistant_message(&[newer, older]).unwrap().seq,
        expected
    );
}

#[test]
fn newest_assistant_message_uses_timestamps_and_positions_for_mixed_variants() {
    let mut ordinal = pending_tool_transcript(2_000).remove(0);
    ordinal.seq = Some(MessageOrder::Ordinal(1));
    let mut id = ordinal.clone();
    id.seq = Some(MessageOrder::OpenCodeId(
        "msg_Example0000000000000000101".into(),
    ));
    id.created_at = 1_000;
    assert_eq!(
        newest_assistant_message(&[ordinal.clone(), id.clone()])
            .unwrap()
            .seq,
        ordinal.seq
    );
    id.created_at = 2_000;
    let expected = id.seq.clone();
    assert_eq!(
        newest_assistant_message(&[ordinal, id]).unwrap().seq,
        expected
    );
}

#[test]
fn assistant_mid_baseline_retains_order_fallback_across_progress_roundtrip() {
    let committed = CommittedIdleFinalizeState {
        idle_probe_at: Some(2_000),
        baseline_assistant_at: Some(1_000),
        baseline_assistant_seq: Some(MessageOrder::Ordinal(99)),
        baseline_assistant_mid: Some("outside-window".into()),
        ..Default::default()
    };
    let raw = write_committed_idle_finalize_state(None, &committed);
    assert_eq!(committed_idle_finalize_state(Some(&raw)), committed);
    assert_eq!(
        committed_idle_finalize_action(
            true,
            1,
            1_000_000,
            &(1_000, Some(MessageOrder::Ordinal(99))),
            &committed,
            false,
            false,
            false
        ),
        CommittedIdleFinalizeAction::Nudge
    );
    let revival = RevivalGenerationCheckState {
        baseline_assistant_at: committed.baseline_assistant_at,
        baseline_assistant_seq: committed.baseline_assistant_seq.clone(),
        baseline_assistant_mid: committed.baseline_assistant_mid.clone(),
        ..Default::default()
    };
    let raw = write_revival_generation_check_state(None, &revival);
    assert_eq!(revival_generation_check_state(Some(&raw)), revival);
    let baseline = AssistantCheckpoint::baseline(
        1_000,
        revival.baseline_assistant_seq.as_ref(),
        revival.baseline_assistant_mid.as_deref(),
    );
    for (seq, expected) in [
        (100, std::cmp::Ordering::Greater),
        (1, std::cmp::Ordering::Less),
    ] {
        let mut message = assistant_message("current window");
        message.created_at = 1_000;
        message.message_id = Some("current-mid".into());
        message.seq = Some(MessageOrder::Ordinal(seq));
        assert_eq!(
            AssistantCheckpoint::read(&[message]).compare(&baseline),
            expected
        );
    }
    let old_mid_only = r#"{"committedIdleFinalize":{"baselineAssistantAt":1000,"baselineAssistantSeq":{"mid":"outside-window"}}}"#;
    assert_eq!(
        committed_idle_finalize_state(Some(old_mid_only))
            .baseline_assistant_mid
            .as_deref(),
        Some("outside-window")
    );
}

#[test]
fn soft_gate_mid_watermark_ignores_renumbering_and_advances_outside_window() {
    let mut candidacy = SessionCandidacy::new(0, "provider".into(), None);
    let mut message = assistant_message("waiting on a result");
    message.created_at = 1_000;
    message.message_id = Some("stable-mid".into());
    message.seq = Some(MessageOrder::Ordinal(99));
    update_stall_soft_gate(
        &mut candidacy,
        "missing_output",
        &[message.clone()],
        2_000,
        false,
    );
    candidacy.stall_nudge_attempts = 2;
    message.seq = Some(MessageOrder::Ordinal(100));
    update_stall_soft_gate(
        &mut candidacy,
        "missing_output",
        &[message.clone()],
        3_000,
        false,
    );
    assert_eq!(candidacy.soft_gate_since, Some(2_000));
    assert_eq!(candidacy.stall_nudge_attempts, 2);
    assert_eq!(
        candidacy.soft_gate_watermark_mid.as_deref(),
        Some("stable-mid")
    );
    message.role = "tool".into();
    message.created_at = 2_000;
    message.message_id = Some("newer-result-mid".into());
    message.seq = Some(MessageOrder::Ordinal(1));
    update_stall_soft_gate(&mut candidacy, "missing_output", &[message], 4_000, false);
    assert_eq!(candidacy.soft_gate_since, Some(4_000));
    assert_eq!(candidacy.stall_nudge_attempts, 0);
    assert_eq!(
        candidacy.soft_gate_watermark_mid.as_deref(),
        Some("newer-result-mid")
    );
}

#[test]
fn released_suspicion_cycle_reenters_rotation_at_the_cooldown_boundary() {
    let released_at = 100;
    let released = SilentStallState {
        released_at: Some(released_at),
        release_reason: Some("assistant_generation_advanced".into()),
        last_probe_at: Some(released_at),
        ..Default::default()
    };
    assert!(!silent_stall_release_probe_due(
        &released,
        released_at + SILENT_STALL_RELEASE_COOLDOWN_MS - 1,
    ));
    let due = released_at + SILENT_STALL_RELEASE_COOLDOWN_MS;
    assert!(silent_stall_release_probe_due(&released, due));
}

#[tokio::test]
async fn review_backfill_dirty_zero_commit_must_not_invent_completed_delivery() {
    let rt = runtime();
    let repo = rt.core_ctx.project_root.join("review-dirty-backfill");
    let base = init_git_repo(&repo);
    std::fs::write(repo.join("unfinished.rs"), "unfinished implementation\n").unwrap();
    seed_probe_worker(
        &rt,
        "bg_review_dirty",
        "ses_review_dirty",
        "mason",
        Some(
            json!({"path": repo, "repoRoot": repo, "branch": "HEAD", "baseSha": base}).to_string(),
        ),
        1000,
    );
    let row = rt.store.get_task("bg_review_dirty").unwrap().unwrap();
    rt.store
        .update_task_state(
            "bg_review_dirty",
            &TaskStateUpdate {
                task_state: Some("completed".into()),
                status_snapshot: Some("completed".into()),
                ..Default::default()
            },
            row.row_version,
            2000,
        )
        .unwrap();
    let row = rt.store.get_task("bg_review_dirty").unwrap().unwrap();
    rt.work
        .backfill_completed_delivery_from_messages(&row, None);
    let result = rt.store.get_result("bg_review_dirty").unwrap();
    assert!(
        result.is_none(),
        "dirty zero-commit worktree is not committed delivery: {result:?}"
    );
    let row = rt.store.get_task("bg_review_dirty").unwrap().unwrap();
    let progress: Value = serde_json::from_str(row.progress_json.as_deref().unwrap()).unwrap();
    assert_eq!(
        progress["deliveryDisposition"]["disposition"],
        "died_with_uncommitted_work"
    );
    assert_eq!(progress["deliveryDisposition"]["dirtyPathCount"], 1);
    std::fs::remove_file(repo.join("unfinished.rs")).unwrap();
    rt.work
        .backfill_completed_delivery_from_messages(&row, None);
    assert!(rt.store.get_result("bg_review_dirty").unwrap().is_none());
    let row = rt.store.get_task("bg_review_dirty").unwrap().unwrap();
    let progress: Value = serde_json::from_str(row.progress_json.as_deref().unwrap()).unwrap();
    assert_eq!(progress["deliveryDisposition"]["disposition"], "no_commits");
    assert_eq!(progress["deliveryDisposition"]["dirtyPathCount"], 0);
}

#[tokio::test]
async fn failed_finalize_nudge_shared_helper_does_not_consume_durable_once_marker() {
    let task_id = "bg_failed_finalize_nudge_shared_helper";
    let (rt, repo) = completed_undeclared_task_fixture(task_id);
    let task = rt.store.get_task(task_id).unwrap().unwrap();
    let session_id = task.session_id.clone().unwrap();
    let provider_id = task.owner_provider_id.clone().unwrap();

    assert!(
        !rt.work
            .issue_committed_idle_finalize_nudge(
                rt.work_context().ports,
                task_id,
                &session_id,
                &provider_id,
                10_000,
                AssistantCheckpoint::default(),
            )
            .await
    );

    let current = rt.store.get_task(task_id).unwrap().unwrap();
    let marker = committed_idle_finalize_state(current.progress_json.as_deref());
    let effect = rt
        .store
        .get_intent(&format!("committed-idle-finalize-{task_id}"))
        .unwrap();
    assert!(
        marker.nudged_at.is_none(),
        "a failed shared-helper send must leave the once-marker absent"
    );
    assert!(
        effect.is_none(),
        "a failed shared-helper send must not arm an effect"
    );

    let _ = std::fs::remove_dir_all(repo);
}

#[tokio::test]
async fn delivered_finalize_nudge_shared_helper_consumes_once() {
    let task_id = "bg_delivered_finalize_nudge_shared_helper";
    let (rt, repo) = completed_undeclared_task_fixture(task_id);
    *rt.work.dispatch_outcome_override.lock().unwrap() = Some(DispatchOutcome::Result {
        result_json: "{}".into(),
    });
    let task = rt.store.get_task(task_id).unwrap().unwrap();
    let session_id = task.session_id.clone().unwrap();
    let provider_id = task.owner_provider_id.clone().unwrap();

    assert!(
        rt.work
            .issue_committed_idle_finalize_nudge(
                rt.work_context().ports,
                task_id,
                &session_id,
                &provider_id,
                10_000,
                AssistantCheckpoint::default(),
            )
            .await
    );
    let current = rt.store.get_task(task_id).unwrap().unwrap();
    let marker = committed_idle_finalize_state(current.progress_json.as_deref());
    assert!(marker.nudged_at.is_some());
    assert_eq!(
        rt.store
            .count_effect_intents_with_prefix(&format!("committed-idle-finalize-{task_id}"))
            .unwrap(),
        1
    );

    assert!(
        !rt.work
            .issue_committed_idle_finalize_nudge(
                rt.work_context().ports,
                task_id,
                &session_id,
                &provider_id,
                10_001,
                AssistantCheckpoint::default(),
            )
            .await,
        "a second helper pass must not claim the once-marker again"
    );
    assert_eq!(
        rt.store
            .count_effect_intents_with_prefix(&format!("committed-idle-finalize-{task_id}"))
            .unwrap(),
        1,
        "effect-id idempotency must keep a single intent across helper redrive"
    );

    let _ = std::fs::remove_dir_all(repo);
}

#[test]
fn worker_liveness_unconditional_completion_sweep_is_due_after_the_wall_clock_steps_back() {
    let rt = runtime();
    let now = 10 * UNCONDITIONAL_COMPLETION_SWEEP_INTERVAL_MS;
    // The previous claim was stamped by a clock that ran ten minutes ahead.
    rt.work
        .last_unconditional_completion_sweep_at
        .store(now + 10 * 60_000, std::sync::atomic::Ordering::SeqCst);
    let guard = rt.work.claim_unconditional_completion_sweep_due(now);
    assert!(
        guard.is_some(),
        "a backward clock step must not hold the sweep off"
    );
    drop(guard);
    assert!(
        rt.work
            .claim_unconditional_completion_sweep_due(now + 1)
            .is_none(),
        "the claim restamps the clock, so the interval holds again after it"
    );
    assert!(rt
        .work
        .claim_unconditional_completion_sweep_due(now + UNCONDITIONAL_COMPLETION_SWEEP_INTERVAL_MS)
        .is_some());
}

#[tokio::test]
async fn worker_liveness_cancelled_permitted_gate_eval_leaves_the_in_flight_gauge() {
    let rt = runtime();
    let task_id = "bg_gate_eval_cancelled";
    let session = "broca:gate-eval-cancelled";
    let now = now_ms();
    let row = rt
        .store
        .record_task(
            &RecordTaskInput {
                background_task_id: task_id.into(),
                parent_session_id: Some("ses_parent".into()),
                agent: Some("mason".into()),
                substrate: Some("broca".into()),
                owner_provider_id: Some(BROCA_SUBSTRATE_OWNER.into()),
                task_state: Some("running".into()),
                status_snapshot: "running".into(),
                ..Default::default()
            },
            now - 60_000,
        )
        .unwrap();
    rt.store
        .set_task_session(task_id, session, row.row_version, now - 60_000)
        .unwrap();
    rt.work.insert_candidacy(
        rt.work_context().ports,
        session.to_string(),
        SessionCandidacy::new(now - 60_000, BROCA_SUBSTRATE_OWNER.into(), None),
    );
    // The gate's transcript read never answers, so the eval is parked on an await when the
    // caller gives up on it.
    let read_started = Arc::new(tokio::sync::Notify::new());
    let started = Arc::clone(&read_started);
    let broca =
        crate::runtime_tests::runner::llm_runner_consumer_ephemeral_route::ScriptedBroca::new(
            Arc::new(move |_, request| {
                let started = Arc::clone(&started);
                Box::pin(async move {
                    assert_eq!(request["method"], "session.read");
                    started.notify_one();
                    std::future::pending::<Result<serde_json::Value, serde_json::Value>>().await
                })
            }),
        );
    rt.work.set_llm_runner_consumer_for_test(broca.consumer());
    let gauge = |rt: &ManagerRuntime| rt.core_ctx.observable.lock().unwrap().gate_evals_in_flight;

    let mut eval = Box::pin(rt.work.run_gate_eval_permitted(
        rt.work_context().ports,
        session,
        BROCA_SUBSTRATE_OWNER,
        CandidateReason::Idle,
    ));
    tokio::select! {
        result = &mut eval => panic!(
            "the parked read must hold the eval open (returned ok={})",
            result.is_ok()
        ),
        () = read_started.notified() => {}
    }
    assert_eq!(gauge(&rt), 1, "the parked eval is counted while it runs");
    drop(eval);
    assert_eq!(
        gauge(&rt),
        0,
        "a cancelled eval must leave the in-flight gauge"
    );
}

#[tokio::test]
async fn irreparable_delivery_backfill_is_durably_skipped_without_git_mutation_proof() {
    let rt = runtime();
    let now = now_ms();
    let item = rt
        .store
        .create_item(
            &prefrontal_core::work_graph::types::CreateWorkItemInput::new(
                WorkItemType::Task,
                "irreparable delivery fixture",
            ),
        )
        .unwrap();
    let missing_path = rt.core_ctx.project_root.join("missing-delivery-worktree");
    rt.store
        .record_task(
            &RecordTaskInput {
                background_task_id: "bg_irreparable_delivery".into(),
                task_state: Some("completed".into()),
                status_snapshot: "completed".into(),
                worktree_json: Some(
                    json!({
                        "path": missing_path,
                        "branch": "alfonso/task/missing-delivery",
                        "baseSha": "base",
                        "repoRoot": rt.core_ctx.project_root,
                    })
                    .to_string(),
                ),
                ..Default::default()
            },
            now,
        )
        .unwrap();
    rt.store
        .link_execution(&item.id, "bg_irreparable_delivery")
        .unwrap();

    assert_eq!(rt.run_completed_delivery_backfill().await, 0);
    assert!(
        rt.store
            .list_completed_work_missing_delivery(COMPLETED_DELIVERY_BACKFILL_LIMIT)
            .unwrap()
            .is_empty(),
        "removing the negative disposition must reselect this irreparable row"
    );

    let worktree = crate::worktree::TaskWorktree {
        path: missing_path.to_string_lossy().into_owned(),
        branch: "alfonso/task/missing-delivery".into(),
        base_sha: "base".into(),
        repo_root: rt.core_ctx.project_root.to_string_lossy().into_owned(),
        hydrated_paths: Vec::new(),
        hydration_errors: Vec::new(),
        launch_hydration_omissions: Vec::new(),
        hydration_pending: false,
        pending_create: false,
        project_id_hint: None,
        execution_binding: None,
        uncommitted_parent_entries: Vec::new(),
        build_output_removed: None,
        checkout_sha: None,
        git_admin_id: None,
    };
    let mut git_spawn_attempts = 0;
    assert!(
        completed_undeclared_worktree_observation_with(&worktree, |_, _| {
            git_spawn_attempts += 1;
            None
        })
        .is_none()
    );
    assert_eq!(
        git_spawn_attempts, 0,
        "removing the filesystem gate must attempt git for a missing worktree"
    );
}

#[tokio::test]
async fn pruned_owner_absent_worktree_backfill_is_durably_skipped_mutation_proof() {
    let rt = runtime();
    let now = now_ms();
    let item = rt
        .store
        .create_item(
            &prefrontal_core::work_graph::types::CreateWorkItemInput::new(
                WorkItemType::Task,
                "pruned owner delivery fixture",
            ),
        )
        .unwrap();
    let missing_path = rt
        .core_ctx
        .project_root
        .join("missing-pruned-owner-worktree");
    rt.store
        .record_task(
            &RecordTaskInput {
                background_task_id: "bg_pruned_owner_delivery".into(),
                task_state: Some("completed".into()),
                status_snapshot: "completed".into(),
                owner_provider_id: Some("prov_pruned_unregistered".into()),
                worktree_json: Some(
                    json!({
                        "path": missing_path,
                        "branch": "alfonso/task/pruned-owner-delivery",
                        "baseSha": "base",
                        "repoRoot": rt.core_ctx.project_root,
                    })
                    .to_string(),
                ),
                ..Default::default()
            },
            now,
        )
        .unwrap();
    rt.store
        .link_execution(&item.id, "bg_pruned_owner_delivery")
        .unwrap();

    assert_eq!(rt.run_completed_delivery_backfill().await, 0);
    assert_eq!(rt.run_completed_delivery_backfill().await, 0);
    let connection = rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap();
    let owner_pruned_dispositions: i64 = connection
        .query_row(
            "SELECT COUNT(*) FROM manager_completed_delivery_backfill_disposition
                 WHERE background_task_id=?1 AND disposition='owner_pruned_irreparable'",
            ["bg_pruned_owner_delivery"],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(
        owner_pruned_dispositions, 1,
        "authoritative owner absence mints one owner-pruned disposition"
    );
    assert!(
        rt.store
            .list_completed_work_missing_delivery(COMPLETED_DELIVERY_BACKFILL_LIMIT)
            .unwrap()
            .is_empty(),
        "dropping the pruned-owner disposition write must reselect this row"
    );
}

#[tokio::test]
async fn completed_delivery_backfill_reaches_older_repairable_work() {
    use prefrontal_core::work_graph::types::CreateWorkItemInput;

    let task_id = "bg_older_repairable_delivery";
    let (rt, _) = completed_undeclared_task_fixture(task_id);
    let now = now_ms();
    let older_completion = now - 6 * 24 * 60 * 60 * 1000;
    let task = rt.store.get_task(task_id).unwrap().unwrap();
    assert!(matches!(
        rt.store.update_task_state(
            task_id,
            &TaskStateUpdate {
                task_state: Some("completed".into()),
                status_snapshot: Some("completed".into()),
                completed_at: Some(older_completion),
                ..Default::default()
            },
            task.row_version,
            older_completion,
        ),
        Ok(TaskCasOutcome::Applied { .. })
    ));
    let item = rt
        .store
        .create_item(&CreateWorkItemInput::new(
            WorkItemType::Task,
            "older delivery with admissible commit evidence",
        ))
        .unwrap();
    rt.store.link_execution(&item.id, task_id).unwrap();
    let task = rt.store.get_task(task_id).unwrap().unwrap();
    assert!(rt
        .work
        .completed_undeclared_evidence_or_unreadable(&task)
        .unwrap()
        .is_some());

    let unreadable = rt.core_ctx.project_root.join("unreadable-checkout");
    std::fs::create_dir(&unreadable).unwrap();
    std::fs::write(unreadable.join(".git"), "gitdir: missing-admin-directory\n").unwrap();
    for i in 0..COMPLETED_DELIVERY_BACKFILL_LIMIT {
        let id = format!("bg_unreadable_delivery_{i}");
        let item = rt
            .store
            .create_item(&CreateWorkItemInput::new(
                WorkItemType::Task,
                "newer delivery with unreadable checkout",
            ))
            .unwrap();
        rt.store
            .record_task(
                &RecordTaskInput {
                    background_task_id: id.clone(),
                    task_state: Some("completed".into()),
                    status_snapshot: "completed".into(),
                    worktree_json: Some(
                        json!({
                            "path": unreadable,
                            "branch": "work",
                            "baseSha": "base",
                            "repoRoot": rt.core_ctx.project_root,
                        })
                        .to_string(),
                    ),
                    ..Default::default()
                },
                now,
            )
            .unwrap();
        rt.store.link_execution(&item.id, &id).unwrap();
    }

    assert_eq!(rt.run_completed_delivery_backfill().await, 0);
    assert!(rt.store.get_result(task_id).unwrap().is_none());
    assert_eq!(rt.run_completed_delivery_backfill().await, 1);
    assert!(
        rt.store.get_result(task_id).unwrap().is_some(),
        "unreadable newer checkouts must not permanently occupy the whole recovery batch"
    );
}

#[test]
fn missing_candidacy_after_restart_with_stale_transcript_gets_swept_mutation_proof() {
    let prior = runtime();
    prior
        .store
        .record_task(
            &RecordTaskInput {
                background_task_id: "bg_restart_fallback".into(),
                status_snapshot: "running".into(),
                task_state: Some("running".into()),
                owner_provider_id: Some("prov".into()),
                worktree_json: Some(
                    json!({
                        "path": "/tmp/restart-fallback",
                        "branch": "fixture",
                        "baseSha": "base",
                        "repoRoot": "/tmp/restart-fallback",
                    })
                    .to_string(),
                ),
                ..Default::default()
            },
            1_000,
        )
        .unwrap();
    prior
        .store
        .set_task_session("bg_restart_fallback", "ses_restart_fallback", 1, 1_100)
        .unwrap();
    prior.work.insert_candidacy(
        prior.work_context().ports,
        "ses_restart_fallback".into(),
        SessionCandidacy::new(1_000, "prov".into(), None),
    );
    assert!(prior
        .work
        .candidacy
        .lock()
        .unwrap()
        .contains_key("ses_restart_fallback"));

    let (conn, db, root) = (
        prior.core_ctx.connection_file.clone(),
        prior.core_ctx.sqlite_path.clone(),
        prior.core_ctx.project_root.clone(),
    );
    let reopen = prefrontal_test_support::prepare_store_restart(
        prior.store.as_ref(),
        "alfonso-mgr-test",
        &db,
    );
    drop(prior);
    let restarted = Arc::new(ManagerRuntime::new_for_tests(
        Arc::new(reopen()),
        conn,
        db,
        root,
    ));
    let session_id = "ses_restart_fallback";
    let candidacy_activity = restarted
        .work
        .candidacy
        .lock()
        .unwrap()
        .get(session_id)
        .map(|candidate| candidate.last_activity_ms);
    assert_eq!(
        candidacy_activity, None,
        "a fresh runtime must start with no process-local candidacy"
    );
    let task = restarted
        .store
        .get_task("bg_restart_fallback")
        .unwrap()
        .expect("durable running task survives restart");
    let mut assistant = assistant_message("committed work is ready");
    assistant.created_at = 1_000;
    let now = assistant.created_at + WORKER_POST_PROMPT_QUIET_MS;

    assert!(
        worker_post_prompt_needs_host_observation(
            false,
            parse_worktree(&task).is_some(),
            false,
            candidacy_activity,
            now,
        ),
        "boot-empty candidacy must fall through to the host transcript"
    );
    let (newest_real_activity, newest_assistant_message) =
        worker_post_prompt_activity(candidacy_activity, &[assistant]);
    assert_eq!(newest_real_activity, 1_000);
    let newest = (newest_assistant_message, None);
    assert_eq!(
        committed_idle_finalize_action(
            true,
            1,
            now,
            &newest,
            &CommittedIdleFinalizeState::default(),
            false,
            false,
            false,
        ),
        CommittedIdleFinalizeAction::Observe,
        "a stale restart transcript begins durable two-probe idle confirmation"
    );
}

#[tokio::test]
async fn restart_replay_store_seeds_dead_running_worker_and_mints_owner_wake() {
    let prior = runtime();
    register_parent_heads(&prior);
    let error_at = 20_000;
    let task_id = "bg_restart_dead_probe";
    let session_id = "ses_restart_dead_probe";
    let before_restart = seed_worker_liveness_failure(
        &prior,
        task_id,
        session_id,
        error_at,
        "idle timeout waiting for websocket",
        None,
    );
    let (conn, db, root) = (
        prior.core_ctx.connection_file.clone(),
        prior.core_ctx.sqlite_path.clone(),
        prior.core_ctx.project_root.clone(),
    );
    let reopen = prefrontal_test_support::prepare_store_restart(
        prior.store.as_ref(),
        "alfonso-mgr-test",
        &db,
    );
    drop(prior);
    let restarted = Arc::new(ManagerRuntime::new_for_tests(
        Arc::new(reopen()),
        conn,
        db,
        root,
    ));
    assert!(restarted.work.candidacy.lock().unwrap().is_empty());

    restarted.rehydrate_on_boot().expect("boot recovery");
    assert!(
        restarted
            .work
            .candidacy
            .lock()
            .unwrap()
            .contains_key(session_id),
        "removing store-seeded probe membership must redden this restart proof"
    );
    assert!(restarted
        .work
        .working_set
        .status_targets()
        .iter()
        .any(|target| target.task_id == task_id));
    assert_eq!(
        restarted
            .store
            .get_task(task_id)
            .unwrap()
            .unwrap()
            .time_updated,
        before_restart.time_updated,
        "boot must not refresh the stale-error clock"
    );

    let observations = HashMap::from([(
        task_id.to_string(),
        WorkerLivenessObservation {
            assistant_checkpoint: None,
            host_status: HostStatusProbe::Gone,
            newest_assistant: None,
            pending_tool_busy: None,
        },
    )]);
    restarted
        .work
        .run_worker_failure_consumers_with_observations(
            restarted.work_context().ports,
            error_at + FAILURE_DETAIL_STALE_MS,
            Some(&observations),
        )
        .await;

    let terminal = restarted.store.get_task(task_id).unwrap().unwrap();
    assert_eq!(terminal.task_state.as_deref(), Some("error"));
    assert_eq!(
        terminal.terminal_reason.as_deref(),
        Some("worker_unresponsive")
    );
    let (_, notify_id) = run_scoped_finalization_ids(&terminal);
    let wake = completion_notice(&restarted, &notify_id)
        .unwrap()
        .expect("dead restart row mints owner wake");
    assert!(wake
        .payload_json
        .contains("idle timeout waiting for websocket"));
    assert!(wake.payload_json.contains("delivery may exist"));
    assert!(wake
        .payload_json
        .contains("alfonso/task/bg_restart_dead_probe"));
}

#[tokio::test]
async fn finalize_nudge_failure_consumer_skips_grace_and_resumed_transcripts() {
    use crate::worker_liveness::stall_watchdog::ProgressProbe;
    let mut per_case = Vec::new();
    for (case, nudged_ago) in [("grace", 60_000), ("resumed", 7 * 3_600_000)] {
        let rt = runtime();
        let id = format!("bg_finalize_read_{case}");
        seed_stall_watch_worker(
            &rt,
            &id,
            8 * 3_600_000,
            ProgressProbe {
                worktree_present: true,
                last_commit: None,
                last_file_change_at: None,
                unavailable: None,
            },
            None,
        );
        let mut messages: Vec<_> = (0..400)
            .map(|minute| {
                unconditional_sweep_message(
                    &format!("step {minute}\n{}", "x".repeat(400)),
                    STALL_WATCH_NOW - (400 - minute) * 60_000,
                    true,
                )
            })
            .collect();
        messages.push(unconditional_sweep_message(
            "still working",
            STALL_WATCH_NOW - 5_000,
            true,
        ));
        rt.work
            .unconditional_completion_sweep_transcripts
            .lock()
            .unwrap()
            .insert(format!("ses_{id}"), messages);
        let nudged_at = STALL_WATCH_NOW - nudged_ago;
        let progress = json!({"committedIdleFinalize": {
            "nudgedAt": nudged_at, "baselineAssistantAt": nudged_at - 1,
            "baselineAssistantSeq": "msg-before-nudge",
        }})
        .to_string();
        rusqlite::Connection::open(&rt.core_ctx.sqlite_path)
            .unwrap()
            .execute(
                "UPDATE manager_task SET progress_json=?2 WHERE background_task_id=?1",
                rusqlite::params![id, progress],
            )
            .unwrap();
        *rt.work.prompt_status_override.lock().unwrap() = Some(HostStatusProbe::Active);
        let before = rt.store.get_task(&id).unwrap().unwrap();
        let mut per_pass = Vec::new();
        for pass in 0..4 {
            let reads = rt
                .work
                .pause_ingress_probe
                .transcript_reads
                .load(Ordering::SeqCst);
            rt.work
                .run_worker_failure_consumers_with_observations(
                    rt.work_context().ports,
                    STALL_WATCH_NOW + pass * 30_000,
                    None,
                )
                .await;
            per_pass.push(
                rt.work
                    .pause_ingress_probe
                    .transcript_reads
                    .load(Ordering::SeqCst)
                    - reads,
            );
        }
        let after = rt.store.get_task(&id).unwrap().unwrap();
        assert_eq!(after.task_state.as_deref(), Some("running"));
        assert_eq!(
            after.time_updated, before.time_updated,
            "recording the probe must not count as worker activity"
        );
        if case == "grace" {
            assert_eq!(after.row_version, before.row_version);
            assert_eq!(after.progress_json, before.progress_json);
        } else {
            assert_eq!(
                after.row_version,
                before.row_version + 1,
                "remember the resume once"
            );
        }
        per_case.push((case, per_pass));
    }
    assert_eq!(
        per_case,
        [("grace", vec![0; 4]), ("resumed", vec![1, 0, 0, 0])]
    );
}

#[tokio::test]
async fn finalize_nudge_failure_consumer_escalates_at_grace_boundary_without_generation() {
    let rt = runtime();
    register_parent_heads(&rt);
    let task_id = "bg_finalize_read_stuck";
    let session_id = "ses_finalize_read_stuck";
    let nudged_at = STALL_WATCH_NOW - COMMITTED_IDLE_FINALIZE_ESCALATION_MS;
    let before = seed_worker_liveness_failure(
        &rt,
        task_id,
        session_id,
        nudged_at,
        "idle timeout waiting for websocket",
        Some(json!({
            "committedIdleFinalize": {
                "nudgedAt": nudged_at, "baselineAssistantAt": nudged_at - 1,
                "baselineAssistantSeq": format!("msg-{}", nudged_at - 1),
            },
        })),
    );
    rt.work
        .unconditional_completion_sweep_transcripts
        .lock()
        .unwrap()
        .insert(
            session_id.into(),
            vec![unconditional_sweep_message(
                "unchanged",
                nudged_at - 1,
                true,
            )],
        );
    *rt.work.prompt_status_override.lock().unwrap() = Some(HostStatusProbe::Active);

    let reads = || {
        rt.work
            .pause_ingress_probe
            .transcript_reads
            .load(Ordering::SeqCst)
    };
    let start = reads();
    rt.work
        .run_worker_failure_consumers_with_observations(
            rt.work_context().ports,
            STALL_WATCH_NOW - 1,
            None,
        )
        .await;
    let in_grace = rt.store.get_task(task_id).unwrap().unwrap();
    assert_eq!(in_grace.row_version, before.row_version);
    assert_eq!(in_grace.task_state.as_deref(), Some("running"));
    assert_eq!(reads() - start, 0);

    rt.work
        .run_worker_failure_consumers_with_observations(
            rt.work_context().ports,
            STALL_WATCH_NOW,
            None,
        )
        .await;
    let terminal = rt.store.get_task(task_id).unwrap().unwrap();
    assert_eq!(reads() - start, 1);
    assert_eq!(terminal.task_state.as_deref(), Some("error"));
    assert_eq!(
        terminal.terminal_reason.as_deref(),
        Some("worker_unresponsive")
    );
    assert!(terminal
        .last_error
        .as_deref()
        .unwrap()
        .contains("worker unresponsive after finalize nudge"));
    let (_, notice_id) = run_scoped_finalization_ids(&terminal);
    assert!(completion_notice(&rt, &notice_id).unwrap().is_some());
}

#[tokio::test]
async fn finalize_nudge_failure_consumer_rechecks_transcript_when_resumed_host_is_gone() {
    let rt = runtime();
    register_parent_heads(&rt);
    let task_id = "bg_finalize_read_gone";
    let session_id = "ses_finalize_read_gone";
    let nudged_at = STALL_WATCH_NOW - COMMITTED_IDLE_FINALIZE_ESCALATION_MS;
    seed_worker_liveness_failure(
        &rt,
        task_id,
        session_id,
        nudged_at,
        "idle timeout waiting for websocket",
        Some(json!({
            "committedIdleFinalize": {
                "nudgedAt": nudged_at, "baselineAssistantAt": nudged_at - 1, "resumedSessionId": session_id,
            },
        })),
    );
    rt.work
        .unconditional_completion_sweep_transcripts
        .lock()
        .unwrap()
        .insert(
            session_id.into(),
            vec![unconditional_sweep_message("resumed", nudged_at + 1, true)],
        );
    *rt.work.prompt_status_override.lock().unwrap() = Some(HostStatusProbe::Gone);

    let reads = || {
        rt.work
            .pause_ingress_probe
            .transcript_reads
            .load(Ordering::SeqCst)
    };
    let start = reads();
    rt.work
        .run_worker_failure_consumers_with_observations(
            rt.work_context().ports,
            STALL_WATCH_NOW,
            None,
        )
        .await;
    assert_eq!(reads() - start, 1);
    assert_eq!(
        rt.store
            .get_task(task_id)
            .unwrap()
            .unwrap()
            .task_state
            .as_deref(),
        Some("running")
    );

    rt.work
        .unconditional_completion_sweep_transcripts
        .lock()
        .unwrap()
        .remove(session_id);
    rt.work
        .run_worker_failure_consumers_with_observations(
            rt.work_context().ports,
            STALL_WATCH_NOW + 30_000,
            None,
        )
        .await;
    assert_eq!(reads() - start, 2);
    let terminal = rt.store.get_task(task_id).unwrap().unwrap();
    assert_eq!(terminal.task_state.as_deref(), Some("error"));
    assert_eq!(
        terminal.terminal_reason.as_deref(),
        Some("worker_unresponsive")
    );
}

#[tokio::test]
async fn finalize_nudge_failure_consumer_rechecks_resumed_worker_with_durable_suspicion() {
    let rt = runtime();
    register_parent_heads(&rt);
    let task_id = "bg_finalize_read_suspect";
    let session_id = "ses_finalize_read_suspect";
    let nudged_at = STALL_WATCH_NOW - COMMITTED_IDLE_FINALIZE_ESCALATION_MS;
    seed_worker_liveness_failure(
        &rt,
        task_id,
        session_id,
        nudged_at,
        "idle timeout waiting for websocket",
        Some(json!({
            "committedIdleFinalize": {
                "nudgedAt": nudged_at, "baselineAssistantAt": nudged_at - 1, "resumedSessionId": session_id,
            },
            "silentStall": {
                "suspectSince": nudged_at, "lastProbeAt": STALL_WATCH_NOW,
                "consecutiveStaleProbes": 1, "lastGeneratedAt": nudged_at - 1,
            },
        })),
    );
    *rt.work.prompt_status_override.lock().unwrap() = Some(HostStatusProbe::Unconfirmed);

    let reads = || {
        rt.work
            .pause_ingress_probe
            .transcript_reads
            .load(Ordering::SeqCst)
    };
    let start = reads();
    rt.work
        .run_worker_failure_consumers_with_observations(
            rt.work_context().ports,
            STALL_WATCH_NOW,
            None,
        )
        .await;
    assert_eq!(reads() - start, 1);
    let terminal = rt.store.get_task(task_id).unwrap().unwrap();
    assert_eq!(terminal.task_state.as_deref(), Some("error"));
    assert_eq!(
        terminal.terminal_reason.as_deref(),
        Some("worker_unresponsive")
    );
}

#[tokio::test]
async fn nudge_escalation_fails_without_generation_and_disarms_after_generation() {
    let rt = runtime();
    register_parent_heads(&rt);
    let nudged_at = 10_000;
    let baseline = json!({
        "committedIdleFinalize": {
            "nudgedAt": nudged_at,
            "baselineAssistantAt": 9_000,
            "baselineAssistantSeq": "msg-a",
        }
    });
    let failed_id = "bg_finalize_nudge_failed";
    let generated_id = "bg_finalize_nudge_generated";
    seed_worker_liveness_failure(
        &rt,
        failed_id,
        "ses_finalize_nudge_failed",
        nudged_at,
        "idle timeout waiting for websocket",
        Some(baseline.clone()),
    );
    seed_worker_liveness_failure(
        &rt,
        generated_id,
        "ses_finalize_nudge_generated",
        nudged_at,
        "idle timeout waiting for websocket",
        Some(baseline),
    );

    // A completion snapshot can predate messenger failure. Failure terminalization must not
    // remove it: the owner wake directs review of the durable work instead of relaunching.
    let running = rt.store.get_task(failed_id).unwrap().unwrap();
    assert!(matches!(
        rt.store
            .update_task_state(
                failed_id,
                &TaskStateUpdate {
                    task_state: Some("completing".into()),
                    ..Default::default()
                },
                running.row_version,
                nudged_at + 1,
            )
            .unwrap(),
        TaskCasOutcome::Applied { .. }
    ));
    rt.store
        .snapshot_result(&SnapshotTaskResultInput {
            background_task_id: failed_id.into(),
            result_text: Some("committed delivery".into()),
            snapshotted_at: nudged_at + 2,
            source_session_id: "ses_finalize_nudge_failed".into(),
            ..Default::default()
        })
        .unwrap()
        .expect("delivery snapshot");
    let completing = rt.store.get_task(failed_id).unwrap().unwrap();
    assert!(matches!(
        rt.store
            .update_task_state(
                failed_id,
                &TaskStateUpdate {
                    task_state: Some("running".into()),
                    ..Default::default()
                },
                completing.row_version,
                nudged_at + 3,
            )
            .unwrap(),
        TaskCasOutcome::Applied { .. }
    ));

    let observations = HashMap::from([
        (
            failed_id.to_string(),
            WorkerLivenessObservation {
                assistant_checkpoint: None,
                host_status: HostStatusProbe::Active,
                newest_assistant: Some((9_000, Some("msg-a".into()))),
                pending_tool_busy: None,
            },
        ),
        (
            generated_id.to_string(),
            WorkerLivenessObservation {
                assistant_checkpoint: None,
                host_status: HostStatusProbe::Idle,
                newest_assistant: Some((nudged_at + 1, Some("msg-b".into()))),
                pending_tool_busy: None,
            },
        ),
    ]);
    rt.work
        .run_worker_failure_consumers_with_observations(
            rt.work_context().ports,
            nudged_at + COMMITTED_IDLE_FINALIZE_ESCALATION_MS,
            Some(&observations),
        )
        .await;

    let failed = rt.store.get_task(failed_id).unwrap().unwrap();
    assert_eq!(failed.task_state.as_deref(), Some("error"));
    let last_error = failed.last_error.as_deref().unwrap_or_default();
    assert!(last_error.contains("worker unresponsive after finalize nudge"));
    assert!(last_error.contains("idle timeout waiting for websocket"));
    assert!(rt.store.get_result(failed_id).unwrap().is_some());
    let (_, notify_id) = run_scoped_finalization_ids(&failed);
    let wake = completion_notice(&rt, &notify_id).unwrap().unwrap();
    assert!(wake.payload_json.contains("delivery may exist"));
    assert!(wake.payload_json.contains("/tmp/bg_finalize_nudge_failed"));
    assert!(wake
        .payload_json
        .contains("alfonso/task/bg_finalize_nudge_failed"));

    let generated = rt.store.get_task(generated_id).unwrap().unwrap();
    assert_eq!(generated.task_state.as_deref(), Some("running"));
    let (_, generated_notify_id) = run_scoped_finalization_ids(&generated);
    assert!(completion_notice(&rt, &generated_notify_id)
        .unwrap()
        .is_none());
}

#[tokio::test]
async fn specimen_silent_suspect_after_finalize_nudge_terminalizes_on_next_drain_mutation_proof() {
    let rt = runtime();
    register_parent_heads(&rt);
    let nudged_at = 10_000;
    let probe_at = nudged_at + COMMITTED_IDLE_FINALIZE_ESCALATION_MS;
    let task_id = "bg_silent_suspect_finalize_nudge";
    let session_id = "ses_silent_suspect_finalize_nudge";
    seed_worker_liveness_failure(
        &rt,
        task_id,
        session_id,
        nudged_at,
        "WebSocket closed before response.completed (code 1006: socket closed)",
        Some(json!({
            "committedIdleFinalize": {
                "nudgedAt": nudged_at,
            },
            "sessionErrorAutoResume": {
                "capacityAutoResumes": 0,
                "handledError": "WebSocket closed before response.completed (code 1006: socket closed)",
                "transportAutoResumes": 1,
            },
            "silentStall": {
                "suspectSince": nudged_at,
                "lastProbeAt": probe_at,
                "consecutiveStaleProbes": 1,
                "lastGeneratedAt": nudged_at - 1,
                "lastGeneratedSeq": "msg-before-nudge",
            },
        })),
    );

    let observations = HashMap::from([(
        task_id.to_string(),
        WorkerLivenessObservation {
            assistant_checkpoint: None,
            host_status: HostStatusProbe::Unconfirmed,
            newest_assistant: None,
            pending_tool_busy: None,
        },
    )]);
    rt.work
        .run_worker_failure_consumers_with_observations(
            rt.work_context().ports,
            probe_at + SLOW_SWEEP_MS as i64,
            Some(&observations),
        )
        .await;

    let terminal = rt.store.get_task(task_id).unwrap().unwrap();
    assert_eq!(
        terminal.task_state.as_deref(),
        Some("error"),
        "dropping the durable stale-probe handoff must redden this specimen replay"
    );
    assert_eq!(
        terminal.terminal_reason.as_deref(),
        Some("worker_unresponsive")
    );
    let (_, notify_id) = run_scoped_finalization_ids(&terminal);
    let wake = completion_notice(&rt, &notify_id)
        .unwrap()
        .expect("suspect terminalization mints the owner wake");
    assert!(wake.payload_json.contains("delivery may exist"));
    assert!(wake
        .payload_json
        .contains("alfonso/task/bg_silent_suspect_finalize_nudge"));
}

#[tokio::test]
async fn last_error_consumer_terminalizes_stale_error_and_clears_recovered_generation() {
    let rt = runtime();
    register_parent_heads(&rt);
    let error_at = 30_000;
    let stale_id = "bg_last_error_stale";
    let fresh_id = "bg_last_error_fresh_generation";
    seed_worker_liveness_failure(
        &rt,
        stale_id,
        "ses_last_error_stale",
        error_at,
        "idle timeout waiting for websocket",
        None,
    );
    seed_worker_liveness_failure(
        &rt,
        fresh_id,
        "ses_last_error_fresh_generation",
        error_at,
        "idle timeout waiting for websocket",
        None,
    );
    let now = error_at + FAILURE_DETAIL_STALE_MS;
    let observations = HashMap::from([
        (
            stale_id.to_string(),
            WorkerLivenessObservation {
                assistant_checkpoint: None,
                host_status: HostStatusProbe::Idle,
                newest_assistant: Some((error_at - 1, Some("msg-before-error".into()))),
                pending_tool_busy: None,
            },
        ),
        (
            fresh_id.to_string(),
            WorkerLivenessObservation {
                assistant_checkpoint: None,
                host_status: HostStatusProbe::Idle,
                newest_assistant: Some((now - 1, Some("msg-auto-resume".into()))),
                pending_tool_busy: None,
            },
        ),
    ]);
    rt.work
        .run_worker_failure_consumers_with_observations(
            rt.work_context().ports,
            now,
            Some(&observations),
        )
        .await;

    let stale = rt.store.get_task(stale_id).unwrap().unwrap();
    assert_eq!(stale.task_state.as_deref(), Some("error"));
    assert!(stale
        .last_error
        .as_deref()
        .unwrap_or_default()
        .contains("worker unresponsive after recorded failure"));
    let (_, notify_id) = run_scoped_finalization_ids(&stale);
    assert!(completion_notice(&rt, &notify_id).unwrap().is_some());

    let fresh = rt.store.get_task(fresh_id).unwrap().unwrap();
    assert_eq!(
        fresh.task_state.as_deref(),
        Some("running"),
        "inverting the generation-freshness guard must redden this auto-resume proof"
    );
    assert!(
        fresh.last_error.is_none(),
        "a post-error assistant generation must clear the superseded public error"
    );
    assert_eq!(
        rt.work
            .candidacy_activity_overlay("ses_last_error_fresh_generation"),
        Some(now - 1)
    );
}

#[tokio::test]
async fn unconditional_completion_sweep_reuses_snapshot_with_retry_gated_report_candidate() {
    let (rt, id, _, now) = stored_mason_delivery_fixture(false, true);
    let reads = crate::worker_liveness::completion_sweep_reads::watch(&rt.core_ctx.sqlite_path);
    let task = rt.store.get_task(&id).unwrap().unwrap();
    assert_eq!(
        WorkService::mason_report_recovery_candidates(&[task]).len(),
        1
    );

    let (completed, tasks) = rt
        .work
        .worker_liveness_completion_sweep_preamble(rt.work_context().ports, now)
        .await;
    assert_eq!(completed, 0);
    assert!(tasks
        .unwrap()
        .iter()
        .any(|task| task.background_task_id == id));
    assert_eq!(
        reads.counts(),
        (1, 0),
        "candidate presence must not cause another full list or Mason projection read"
    );

    let (completed, tasks) = rt
        .work
        .worker_liveness_completion_sweep_preamble(rt.work_context().ports, now + 1)
        .await;
    assert_eq!(completed, 0);
    assert!(tasks
        .unwrap()
        .iter()
        .any(|task| task.background_task_id == id));
    assert_eq!(
        reads.counts(),
        (1, 0),
        "a later pass refreshes the kept census instead of listing every task again"
    );
}

#[tokio::test]
async fn unconditional_completion_sweep_refreshes_report_mutation_without_full_reload() {
    let (_scratch, rt, fixture, _, _, _) = restore_smoke_three();
    let id = fixture["task"]["background_task_id"].as_str().unwrap();
    let reads = crate::worker_liveness::completion_sweep_reads::watch(&rt.core_ctx.sqlite_path);

    let (completed, tasks) = rt
        .work
        .worker_liveness_completion_sweep_preamble(rt.work_context().ports, now_ms())
        .await;

    assert_eq!(
        completed, 1,
        "the report recovery arm must actually mutate its candidate"
    );
    assert_eq!(
        rt.store
            .get_task(id)
            .unwrap()
            .unwrap()
            .task_state
            .as_deref(),
        Some("completed")
    );
    assert!(
        !tasks
            .unwrap()
            .iter()
            .any(|task| task.background_task_id == id),
        "missed-terminal selection must see the recovery mutation, not the original running row"
    );
    assert_eq!(
        reads.counts(),
        (1, 0),
        "refresh the recovered task, not the full nonterminal set"
    );
}

#[tokio::test]
async fn unconditional_completion_sweep_cold_boot_specimen_completes_with_wake_and_snapshot() {
    let rt = runtime();
    register_parent_heads(&rt);
    let now = 1_000_000;
    let updated_at = now - UNCONDITIONAL_COMPLETION_SWEEP_STALE_MS - 1;
    let task_id = "bg_unconditional_sweep_specimen";
    let session_id = "ses_unconditional_sweep_specimen";
    let item = rt
        .store
        .create_item(
            &prefrontal_core::work_graph::types::CreateWorkItemInput::new(
                WorkItemType::Task,
                "unconditional sweep specimen",
            ),
        )
        .unwrap();
    seed_unconditional_completion_sweep_task(
        &rt,
        task_id,
        session_id,
        "running",
        updated_at,
        Some("ses_unconditional_sweep_parent"),
        None,
    );
    let repo = rt
        .core_ctx
        .project_root
        .join("unconditional-sweep-specimen-repo");
    let base_sha = init_git_repo(&repo);
    let recorded = rt.store.get_task(task_id).unwrap().unwrap();
    rt.store
        .set_worktree(
            task_id,
            &{
                let raw = &json!({
                    "path": repo.to_string_lossy(),
                    "branch": "main",
                    "baseSha": base_sha,
                    "repoRoot": repo.to_string_lossy(),
                })
                .to_string();
                let mut worktree: serde_json::Value = serde_json::from_str(raw).unwrap();
                let object = worktree.as_object_mut().unwrap();
                object
                    .entry("projectId")
                    .or_insert(serde_json::json!("fixture-project"));
                object
                    .entry("projectIdProvisional")
                    .or_insert(serde_json::json!(false));
                object
                    .entry("projectIdProvisionalSince")
                    .or_insert(serde_json::Value::Null);
                worktree.to_string()
            },
            recorded.worktree_version,
            updated_at,
        )
        .unwrap();
    rt.store.link_execution(&item.id, task_id).unwrap();
    rt.work
        .unconditional_completion_sweep_transcripts
        .lock()
        .unwrap()
        .insert(
            session_id.into(),
            vec![unconditional_sweep_message(
                &unconditional_sweep_declaration(task_id),
                updated_at + 10,
                true,
            )],
        );
    assert!(
        rt.work.candidacy.lock().unwrap().is_empty(),
        "the specimen starts with a dead event plane and no candidacy seed"
    );

    assert_eq!(rt.run_unconditional_completion_sweep(now).await, 1);

    let terminal = rt.store.get_task(task_id).unwrap().unwrap();
    assert_eq!(terminal.task_state.as_deref(), Some("completed"));
    assert!(rt.store.get_result(task_id).unwrap().is_some());
    let (_, notify_id) = run_scoped_finalization_ids(&terminal);
    assert!(
        completion_notice(&rt, &notify_id).unwrap().is_some(),
        "normal completion must mint the durable parent wake"
    );
    assert!(
        rt.store
            .get_delivery_snapshot(&item.id, 1)
            .unwrap()
            .is_some(),
        "normal completion must capture the linked delivery snapshot"
    );
}

#[tokio::test]
async fn unconditional_completion_sweep_distinguishes_active_frozen_and_declared_rows() {
    let rt = runtime();
    let now = 2_000_000;
    let updated_at = now - UNCONDITIONAL_COMPLETION_SWEEP_STALE_MS - 1;
    let active_task = "bg_unconditional_sweep_active";
    let active_session = "ses_unconditional_sweep_active";
    seed_unconditional_completion_sweep_task_created_at(
        &rt,
        active_task,
        active_session,
        "running",
        updated_at,
        None,
        None,
        1_000,
    );
    rt.work
        .unconditional_completion_sweep_transcripts
        .lock()
        .unwrap()
        .insert(
            active_session.into(),
            vec![unconditional_sweep_message(
                &unconditional_sweep_declaration(active_task),
                now - 1_000,
                false,
            )],
        );

    let frozen_task = "bg_unconditional_sweep_frozen_without_declaration";
    let frozen_session = "ses_unconditional_sweep_frozen_without_declaration";
    let frozen_message_at = now - DEAD_OPEN_SUSTAINED_MS - 10;
    let frozen_progress = json!({
        "silentStall": {
            "deadOpenSince": now - DEAD_OPEN_SUSTAINED_MS,
            "deadOpenLastProbeAt": now - 1,
            "deadOpenAssistantAt": frozen_message_at,
            "deadOpenAssistantSeq": format!("msg-{frozen_message_at}"),
            "consecutiveDeadOpenProbes": DEAD_OPEN_CONSECUTIVE_PROBES,
        }
    });
    seed_unconditional_completion_sweep_task_created_at(
        &rt,
        frozen_task,
        frozen_session,
        "running",
        updated_at + 1,
        None,
        Some(frozen_progress.clone()),
        1_000,
    );
    rt.work
        .unconditional_completion_sweep_transcripts
        .lock()
        .unwrap()
        .insert(
            frozen_session.into(),
            vec![unconditional_sweep_message(
                "the worker stopped before declaring a result",
                frozen_message_at,
                false,
            )],
        );

    let declared_task = "bg_unconditional_sweep_frozen_declaration";
    let declared_session = "ses_unconditional_sweep_frozen_declaration";
    let declared_message_at = frozen_message_at + 1;
    seed_unconditional_completion_sweep_task_created_at(
        &rt,
        declared_task,
        declared_session,
        "running",
        updated_at,
        None,
        Some(json!({
            "silentStall": {
                "deadOpenSince": now - DEAD_OPEN_SUSTAINED_MS,
                "deadOpenLastProbeAt": now - 1,
                "deadOpenAssistantAt": declared_message_at,
                "deadOpenAssistantSeq": format!("msg-{declared_message_at}"),
                "consecutiveDeadOpenProbes": DEAD_OPEN_CONSECUTIVE_PROBES,
            }
        })),
        1_000,
    );
    rt.work
        .unconditional_completion_sweep_transcripts
        .lock()
        .unwrap()
        .insert(
            declared_session.into(),
            vec![unconditional_sweep_message(
                &unconditional_sweep_declaration(declared_task),
                declared_message_at,
                false,
            )],
        );

    assert_eq!(rt.run_unconditional_completion_sweep(now).await, 1);
    assert_eq!(
        rt.store
            .get_task(active_task)
            .unwrap()
            .unwrap()
            .task_state
            .as_deref(),
        Some("running"),
        "a fresh open assistant message is still generating"
    );
    let frozen = rt.store.get_task(frozen_task).unwrap().unwrap();
    assert_eq!(frozen.task_state.as_deref(), Some("running"));
    assert_eq!(
        frozen.progress_json.as_deref(),
        Some(frozen_progress.to_string().as_str()),
        "this pass must not mutate the stall machinery's declaration-less frozen row"
    );
    assert_eq!(
        rt.store
            .get_task(declared_task)
            .unwrap()
            .unwrap()
            .task_state
            .as_deref(),
        Some("completed"),
        "a repeatedly observed frozen open declaration is quiet enough to harvest"
    );
}

#[tokio::test]
async fn unconditional_completion_sweep_is_bounded_and_completes_oldest_first() {
    let rt = runtime();
    let now = 3_000_000;
    let oldest_update = now - UNCONDITIONAL_COMPLETION_SWEEP_STALE_MS - 1_000;
    for index in 0..(UNCONDITIONAL_COMPLETION_SWEEP_LIMIT + 2) {
        let task_id = format!("bg_unconditional_bounded_{index:02}");
        let session_id = format!("ses_unconditional_bounded_{index:02}");
        seed_unconditional_completion_sweep_task(
            &rt,
            &task_id,
            &session_id,
            if index == 0 { "starting" } else { "running" },
            oldest_update + index as i64,
            None,
            None,
        );
        rt.work
            .unconditional_completion_sweep_transcripts
            .lock()
            .unwrap()
            .insert(
                session_id,
                vec![unconditional_sweep_message(
                    &unconditional_sweep_declaration(&task_id),
                    oldest_update + index as i64,
                    true,
                )],
            );
    }

    assert_eq!(
        rt.run_unconditional_completion_sweep(now).await,
        UNCONDITIONAL_COMPLETION_SWEEP_LIMIT
    );
    for index in 0..(UNCONDITIONAL_COMPLETION_SWEEP_LIMIT + 2) {
        let task_id = format!("bg_unconditional_bounded_{index:02}");
        let state = rt
            .store
            .get_task(&task_id)
            .unwrap()
            .unwrap()
            .task_state
            .unwrap();
        let expected = if index < UNCONDITIONAL_COMPLETION_SWEEP_LIMIT {
            "completed"
        } else {
            "running"
        };
        assert_eq!(state, expected, "unexpected first-pass state for {task_id}");
    }
    assert_eq!(rt.run_unconditional_completion_sweep(now).await, 2);
}

#[tokio::test]
async fn unconditional_completion_sweep_advances_past_a_full_page_of_skips() {
    let rt = runtime();
    let now = 3_000_000;
    let updated_at = now - UNCONDITIONAL_COMPLETION_SWEEP_STALE_MS - 1_000;
    let mut skipped = Vec::new();
    for index in 0..=UNCONDITIONAL_COMPLETION_SWEEP_LIMIT {
        let task = format!("bg_unconditional_skips_{index:02}");
        let session = format!("ses_unconditional_skips_{index:02}");
        seed_unconditional_completion_sweep_task(
            &rt, &task, &session, "running", updated_at, None, None,
        );
        let messages = if index < UNCONDITIONAL_COMPLETION_SWEEP_LIMIT {
            let before = rt.store.get_task(&task).unwrap().unwrap();
            skipped.push((task, before.time_updated));
            Vec::new()
        } else {
            vec![unconditional_sweep_message(
                &unconditional_sweep_declaration(&task),
                updated_at,
                true,
            )]
        };
        rt.work
            .unconditional_completion_sweep_transcripts
            .lock()
            .unwrap()
            .insert(session, messages);
    }

    assert_eq!(rt.run_unconditional_completion_sweep(now).await, 0);
    for (task, time) in skipped {
        let row = rt.store.get_task(&task).unwrap().unwrap();
        assert_eq!(row.task_state.as_deref(), Some("running"));
        assert_eq!(row.time_updated, time, "the skipped row stays eligible");
    }
    assert_eq!(rt.run_unconditional_completion_sweep(now).await, 1);
    let eleventh = format!("bg_unconditional_skips_{UNCONDITIONAL_COMPLETION_SWEEP_LIMIT:02}");
    assert_eq!(
        rt.store
            .get_task(&eleventh)
            .unwrap()
            .unwrap()
            .task_state
            .as_deref(),
        Some("completed")
    );
}

// Registry recovery runs at startup and blocks in place, which needs the
// multi-threaded runtime production uses.
#[tokio::test(flavor = "multi_thread")]
async fn cadence_registers_unconditional_completion_sweep_mutation_proof() {
    let rt = runtime();
    let now = now_ms();
    let task_id = "bg_unconditional_cadence_registration";
    let session_id = "ses_unconditional_cadence_registration";
    seed_unconditional_completion_sweep_task(
        &rt,
        task_id,
        session_id,
        "running",
        now - UNCONDITIONAL_COMPLETION_SWEEP_STALE_MS - 1,
        None,
        None,
    );
    rt.work
        .unconditional_completion_sweep_transcripts
        .lock()
        .unwrap()
        .insert(
            session_id.into(),
            vec![unconditional_sweep_message(
                &unconditional_sweep_declaration(task_id),
                now - 10,
                true,
            )],
        );

    let handles = rt.spawn_cadence();
    tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            if rt
                .store
                .get_task(task_id)
                .unwrap()
                .unwrap()
                .task_state
                .as_deref()
                == Some("completed")
            {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("dropping the sweep registration from cadence must redden this proof");
    handles.0.abort();
    handles.1.abort();
    handles.2.abort();
    handles.3.abort();
}

#[test]
fn open_newest_assistant_message_defers_every_committed_idle_action_mutation_proof() {
    // A finalize nudge can arrive while the worker is mid-stream WRITING its
    // declaration JSON. The host persists parts only at part boundaries, so the
    // snapshot reads as committed+quiet+undeclared even though work is active.
    // An open newest assistant message must defer the nudge (and every other arm)
    // outright; removing the newest_assistant_open gate reddens this by name.
    let message_at = 1_000;
    let long_past_quiet = message_at + WORKER_POST_PROMPT_QUIET_MS * 10;
    let newest = (message_at, Some(MessageOrder::from("msg-final")));
    let observed = CommittedIdleFinalizeState {
        idle_probe_at: Some(message_at + 1),
        baseline_assistant_at: Some(message_at),
        baseline_assistant_seq: Some("msg-final".into()),
        ..Default::default()
    };
    assert_eq!(
        committed_idle_finalize_action(
            true,
            1,
            long_past_quiet,
            &newest,
            &observed,
            false,
            false,
            true,
        ),
        CommittedIdleFinalizeAction::None,
        "an open newest assistant message is busy: no nudge fires mid-stream"
    );
    // A COMPLETE declaration harvests even on an open message: harvest consumes,
    // it does not inject, and the declaration is contractually the final content
    // (this is the conjunction-fix arm - the open gate must not defer it).
    assert_eq!(
        committed_idle_finalize_action(
            true,
            1,
            long_past_quiet,
            &newest,
            &observed,
            true,
            false,
            true,
        ),
        CommittedIdleFinalizeAction::Harvest,
        "open message with a complete declaration still harvests"
    );
    // Same shape with the message CLOSED nudges (the gate is exactly the open flag).
    assert_eq!(
        committed_idle_finalize_action(
            true,
            1,
            long_past_quiet,
            &newest,
            &observed,
            false,
            false,
            false,
        ),
        CommittedIdleFinalizeAction::Nudge,
        "a closed message with commits and no declaration still nudges"
    );
}

#[test]
fn newest_assistant_open_reads_completion_stamp_with_age_bound() {
    let mk = |completed_at: Option<i64>, created_at: i64| {
        prefrontal_core::manager::canonical::CanonicalMessage {
            notice: false,
            message_id: None,
            role: "assistant".to_string(),
            parts: vec![],
            created_at,
            completed_at,
            seq: Some("msg-1".into()),
            is_compaction: false,
            error: None,
        }
    };
    // Open + fresh: streaming, defers.
    assert!(newest_assistant_is_open(&[mk(None, 1_000)], 2_000));
    // Closed: never open.
    assert!(!newest_assistant_is_open(&[mk(Some(1_500), 1_000)], 2_000));
    // Open but ancient: past the defer bound, the dead-open machinery owns it and
    // absent-stamp harnesses still get their nudges (bounded deferral, not never).
    assert!(!newest_assistant_is_open(
        &[mk(None, 1_000)],
        1_000 + OPEN_ASSISTANT_DEFER_MAX_MS
    ));
}

#[test]
fn committed_idle_probe_requires_quiet_and_two_stable_observations_mutation_proof() {
    let message_at = 1_000;
    let fresh = message_at + WORKER_POST_PROMPT_QUIET_MS - 1;
    let newest = (message_at, Some(MessageOrder::from("msg-final")));
    let unobserved = CommittedIdleFinalizeState::default();
    assert_eq!(
        committed_idle_finalize_action(true, 1, fresh, &newest, &unobserved, true, false, false),
        CommittedIdleFinalizeAction::None,
        "a fresh declaration inside the confirmed-idle window must not be harvested"
    );

    let due = message_at + WORKER_POST_PROMPT_QUIET_MS;
    assert_eq!(
        committed_idle_finalize_action(true, 1, due, &newest, &unobserved, true, false, false),
        CommittedIdleFinalizeAction::Observe,
        "the first quiet probe records a watermark instead of completing"
    );
    let observed = CommittedIdleFinalizeState {
        idle_probe_at: Some(due),
        baseline_assistant_at: Some(message_at),
        baseline_assistant_seq: newest.1.clone(),
        ..Default::default()
    };
    assert_eq!(
        committed_idle_finalize_action(
            true,
            1,
            due + SLOW_SWEEP_MS as i64,
            &newest,
            &observed,
            true,
            false,
            false,
        ),
        CommittedIdleFinalizeAction::Harvest,
        "the second quiet probe with no generation advance must harvest the declaration"
    );
    let advanced = (message_at + 1, Some(MessageOrder::from("msg-next")));
    assert_eq!(
        committed_idle_finalize_action(
            true,
            1,
            due + SLOW_SWEEP_MS as i64,
            &advanced,
            &observed,
            true,
            false,
            false,
        ),
        CommittedIdleFinalizeAction::Observe,
        "a generation advance must restart sustained-idle confirmation"
    );
}

#[test]
fn committed_idle_three_way_declaration_first_ordering_pin() {
    let message_at = 1_000;
    let now = message_at + WORKER_POST_PROMPT_QUIET_MS + SLOW_SWEEP_MS as i64;
    let newest = (message_at, Some(MessageOrder::from("msg-final")));
    let observed = CommittedIdleFinalizeState {
        idle_probe_at: Some(now - SLOW_SWEEP_MS as i64),
        baseline_assistant_at: Some(message_at),
        baseline_assistant_seq: newest.1.clone(),
        ..Default::default()
    };
    assert_eq!(
        committed_idle_finalize_action(true, 1, now, &newest, &observed, true, false, false),
        CommittedIdleFinalizeAction::Harvest,
        "sustained idle with a declaration harvests before any nudge"
    );
    assert_eq!(
        committed_idle_finalize_action(true, 1, now, &newest, &observed, false, false, false),
        CommittedIdleFinalizeAction::Nudge,
        "sustained idle without a declaration uses the nudge fallback"
    );
    assert_eq!(
        committed_idle_finalize_action(false, 1, now, &newest, &observed, false, false, false),
        CommittedIdleFinalizeAction::None,
        "an active generation never receives the committed-idle nudge"
    );
    let already_nudged = CommittedIdleFinalizeState {
        nudged_at: Some(now),
        ..observed
    };
    assert_eq!(
        committed_idle_finalize_action(true, 1, now, &newest, &already_nudged, false, false, false),
        CommittedIdleFinalizeAction::None,
        "the durable once-flag prevents a second nudge"
    );
}

#[tokio::test]
async fn access_to_model_denied_does_not_retry_after_transport_resume() {
    let rt = runtime();
    register_parent_heads(&rt);
    seed_running_routed_session(
        &rt,
        "bg_transport_then_denied",
        "ses_transport_then_denied",
        WEBSOCKET_1006_SESSION_ERROR,
    );

    rt.work.drain_pending_errors(rt.work_context().ports).await;
    mark_session_error_resume_delivered(&rt, "bg_transport_then_denied");
    rearm_pending_error(
        &rt,
        "ses_transport_then_denied",
        ACCESS_DENIED_SESSION_ERROR,
    );
    assert_eq!(
        classify_retryable_session_error(ACCESS_DENIED_SESSION_ERROR),
        None,
        "retrying this deterministic refusal must redden the mutation proof"
    );
    rt.work.drain_pending_errors(rt.work_context().ports).await;

    let terminal = rt
        .store
        .get_task("bg_transport_then_denied")
        .unwrap()
        .unwrap();
    assert_eq!(terminal.recovery_state, "terminal");
    assert_eq!(
        terminal.last_error.as_deref(),
        Some(ACCESS_DENIED_SESSION_ERROR)
    );
    let state = session_error_auto_resume_state(terminal.progress_json.as_deref());
    assert_eq!(
        state.transport_auto_resumes, 1,
        "the deterministic refusal must not consume a second transport retry"
    );
    let (_, notify_id) = run_scoped_finalization_ids(&terminal);
    let notify = completion_notice(&rt, &notify_id)
        .unwrap()
        .expect("deterministic refusal wakes parent immediately");
    assert!(notify.payload_json.contains(ACCESS_DENIED_SESSION_ERROR));
    assert!(!notify.payload_json.contains("auto-resumed 2x"));
}

#[test]
fn recovery_cadence_reseeds_a_released_running_row_after_cooldown() {
    let rt = runtime();
    let released_at = 10_000;
    let recorded = rt
        .store
        .record_task(
            &RecordTaskInput {
                background_task_id: "bg_released_reseed".into(),
                status_snapshot: "running".into(),
                task_state: Some("running".into()),
                owner_provider_id: Some("prov-released".into()),
                ..Default::default()
            },
            1_000,
        )
        .unwrap();
    assert!(matches!(
        rt.store
            .set_task_session(
                "bg_released_reseed",
                "ses_released_reseed",
                recorded.row_version,
                1_001,
            )
            .unwrap(),
        TaskCasOutcome::Applied { .. }
    ));
    let bound = rt.store.get_task("bg_released_reseed").unwrap().unwrap();
    assert!(matches!(
        rt.store
            .update_task_state(
                "bg_released_reseed",
                &TaskStateUpdate {
                    progress_json: Some(
                        json!({
                            "silentStall": {
                                "releasedAt": released_at,
                                "releaseReason": "assistant_generation_advanced",
                                "consecutiveStaleProbes": 0,
                            },
                        })
                        .to_string(),
                    ),
                    started_at: Some(1_000),
                    ..Default::default()
                },
                bound.row_version,
                1_002,
            )
            .unwrap(),
        TaskCasOutcome::Applied { .. }
    ));
    let mut candidacy = SessionCandidacy::new(1_000, "prov-released".into(), None);
    apply_event_to_candidacy(
        &mut candidacy,
        &CanonicalEvent::SessionActivity {
            session_id: "ses_released_reseed".into(),
        },
        released_at,
    );
    assert!(candidacy.has_observed_activity);
    rt.work.insert_candidacy(
        rt.work_context().ports,
        "ses_released_reseed".into(),
        candidacy,
    );

    let tasks = rt.store.list_non_terminal_tasks().unwrap();
    assert_eq!(
        rt.work.seed_liveness_probe_population_from(
            rt.work_context().ports,
            &tasks,
            released_at + SILENT_STALL_RELEASE_COOLDOWN_MS,
        ),
        1,
        "an expired release must replace the activity overlay on the recovery cadence"
    );
    let map = rt.work.candidacy.lock().unwrap();
    let rearmed = map.get("ses_released_reseed").unwrap();
    assert!(!rearmed.has_observed_activity);
    assert_eq!(rearmed.last_activity_ms, 1_000);
}

#[test]
fn dirty_worktree_failure_notice_carries_preserved_evidence_mutation_proof() {
    let rt = runtime();
    let (repo, record) = linked_worker_checkout(&rt, "dirty-failure-notice");
    std::fs::write(repo.join("README.md"), "committed delivery\n").unwrap();
    let committed = Command::new("git")
        .arg("-C")
        .arg(&repo)
        .args(["commit", "-am", "mason: preserve delivery"])
        .status()
        .unwrap();
    assert!(committed.success());
    std::fs::write(repo.join("uncommitted.rs"), "fn specimen() {}\n").unwrap();

    let mut task = task_with_parent();
    task.worktree_json = Some(record);
    let payload = build_notify_payload(&task, "ses_p", "zombie_start", false, false, None);
    let text = payload["parts"][0]["text"].as_str().unwrap();
    assert!(
        text.contains("worktree holds 1 changed files / 1 commits ahead of base at"),
        "dirty and committed work must be visible before the parent decides to relaunch: {text}"
    );
    assert!(text.contains(&repo.to_string_lossy().to_string()), "{text}");
    assert!(
        text.contains("committed work is on fixture-worker"),
        "{text}"
    );
    assert!(
        text.contains(&crate::worktree::reclaimed_delivery_ref(
            &task.background_task_id
        )),
        "{text}"
    );
    let _ = std::fs::remove_dir_all(&repo);
}

#[test]
fn clean_or_absent_worktree_failure_notice_has_no_evidence_line_mutation_proof() {
    let rt = runtime();
    let (repo, record) = linked_worker_checkout(&rt, "clean-failure-notice");
    let mut clean = task_with_parent();
    clean.worktree_json = Some(record);
    let clean_text = build_notify_payload(&clean, "ses_p", "session_error", false, false, None)
        ["parts"][0]["text"]
        .as_str()
        .unwrap()
        .to_string();
    assert!(!clean_text.contains("worktree holds"));

    let mut absent = clean;
    absent.worktree_json = Some(
        json!({
            "path": rt.core_ctx.project_root.join("already-reclaimed-worktree"),
            "branch": "main",
            "baseSha": "deadbeef",
            "repoRoot": rt.core_ctx.project_root,
        })
        .to_string(),
    );
    let absent_text = build_notify_payload(&absent, "ses_p", "zombie_start", false, false, None)
        ["parts"][0]["text"]
        .as_str()
        .unwrap()
        .to_string();
    assert!(!absent_text.contains("worktree holds"));
    let _ = std::fs::remove_dir_all(&repo);
}

#[test]
fn broca_tool_routes_1128_results_close_liveness_and_activity_tool_windows() {
    use crate::llm_runner_consumer::{parse_envelope, read_snapshot_from_wire_value};
    use prefrontal_base::task_lifecycle::worker_visibility::visible_running_tool;
    use prefrontal_base::worker_liveness::stall_watchdog::in_flight_tool;

    let complete = include_bytes!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../test-vectors/broca-tool-routes-1128/session_read.reply.json"
    ));
    let interrupted = include_bytes!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../test-vectors/broca-tool-routes-1128/interrupted_session_read.reply.json"
    ));
    let answered_error = include_bytes!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../test-vectors/broca-tool-routes-1128/session_read_answered_error.reply.json"
    ));
    for (bytes, call_id, started_at) in [
        (complete.as_slice(), "model-call-1", 1795937812938),
        (interrupted.as_slice(), "unsent-successor", 1795937813096),
        (answered_error.as_slice(), "answered-error", 1795937813232),
    ] {
        let snapshot =
            read_snapshot_from_wire_value(parse_envelope("session.read", bytes).unwrap()).unwrap();
        let now = snapshot.messages[2].created_at + 1;
        let before_result = &snapshot.messages[..2];
        assert!(pending_tool_busy(before_result, 0, now).is_some());
        let active = in_flight_tool(before_result).unwrap();
        assert_eq!(active.name, "read");
        assert!(before_result[1].parts.iter().any(|part| matches!(
            part, prefrontal_core::manager::canonical::CanonicalPart::ToolCall {
                call_id: Some(id), started_at: Some(at), ..
            } if id == call_id && *at == started_at
        )));
        assert_eq!(
            visible_running_tool(None, Some(before_result)).unwrap().key,
            active.key
        );

        let with_result = &snapshot.messages[..3];
        assert_eq!(pending_tool_busy(with_result, 0, now), None);
        assert!(in_flight_tool(with_result).is_none());
        assert!(visible_running_tool(None, Some(with_result)).is_none());
    }
}

#[test]
fn captured_extended_tool_outage_result_clears_pending_tool_busy() {
    let snapshot = crate::llm_runner_consumer::snapshot_from_inline_fixture(
        crate::broca_tool_outage_samples::read_answer(),
    )
    .expect("the extended tool error leaves the read decodable");
    let call = crate::broca_tool_outage_samples::CALL_ORDINAL as usize;
    let result = crate::broca_tool_outage_samples::RESULT_ORDINAL as usize;
    let now = snapshot.messages[result].created_at + 1;
    assert!(
        pending_tool_busy(&snapshot.messages[..=call], 0, now).is_some(),
        "before its result lands the call keeps the worker busy"
    );
    assert_eq!(
        pending_tool_busy(&snapshot.messages[..=result], 0, now),
        None,
        "the failed outage result lands like any other result"
    );
}

#[test]
fn provider_fallback_worker_liveness() {
    use crate::broca_provider_fallback_samples::{self as samples, as_read_answer, captures};
    for (_, answer) in captures() {
        let snapshot = crate::llm_runner_consumer::snapshot_from_inline_fixture(as_read_answer(
            answer.clone(),
        ))
        .unwrap();
        samples::assert_messages(&snapshot.messages, &answer);
        let now = snapshot.messages[2].created_at + 1;
        assert!(pending_tool_busy(&snapshot.messages[..2], 0, now).is_some());
        assert_eq!(pending_tool_busy(&snapshot.messages[..3], 0, now), None);
        assert_eq!(pending_tool_busy(&snapshot.messages, 0, now), None);
    }
}

#[test]
fn broca_read_role_worker_liveness() {
    use crate::broca_read_role_samples as samples;
    for (name, answer) in samples::reads() {
        let snapshot =
            crate::llm_runner_consumer::read_snapshot_from_wire_value(answer.clone()).unwrap();
        let legacy = crate::llm_runner_consumer::read_snapshot_from_wire_value(
            samples::without_roles(answer),
        )
        .unwrap();
        assert_eq!(snapshot.messages, legacy.messages, "{name}");
        let now = snapshot.messages.last().unwrap().created_at + 1;
        assert_eq!(
            pending_tool_busy(&snapshot.messages, 0, now).is_some(),
            name == "read-page-2",
            "{name}"
        );
        if snapshot.messages.len() == 4 {
            assert!(
                pending_tool_busy(&snapshot.messages[..2], 0, now).is_some(),
                "{name}"
            );
            assert!(
                pending_tool_busy(&snapshot.messages[..3], 0, now).is_none(),
                "{name}"
            );
        }
    }
}

#[test]
fn broca_send_ids_worker_liveness_and_watchdog() {
    use crate::broca_send_ids_samples as samples;
    use crate::worker_liveness::stall_watchdog::in_flight_tool;
    for name in samples::READS {
        let mut messages = Vec::new();
        for version in ["before", "after"] {
            let snapshot = crate::llm_runner_consumer::read_snapshot_from_wire_value(
                samples::body(version, name),
            )
            .unwrap();
            assert_eq!(snapshot.messages.len(), 15);
            assert!(
                pending_tool_busy(&snapshot.messages, 0, 12).is_none(),
                "{version}/{name}"
            );
            assert!(
                in_flight_tool(&snapshot.messages).is_none(),
                "{version}/{name}"
            );
            messages.push(snapshot.messages);
        }
        assert_eq!(messages[0], messages[1], "{name}");
    }
}

#[test]
fn broca_media_worker_liveness() {
    for (_, answer) in crate::broca_media_samples::read_answers() {
        let snapshot = crate::llm_runner_consumer::snapshot_from_inline_fixture(
            crate::broca_provider_fallback_samples::as_read_answer(answer),
        )
        .unwrap();
        let now = snapshot.messages[4].created_at + 1;
        assert!(pending_tool_busy(&snapshot.messages[..4], 0, now).is_some());
        assert_eq!(pending_tool_busy(&snapshot.messages[..5], 0, now), None);
        assert_eq!(pending_tool_busy(&snapshot.messages, 0, now), None);
    }
}

fn broca_generation_runtime(
    bytes: &'static [u8],
) -> (Arc<ManagerRuntime>, ManagerTaskRecord, String, i64) {
    broca_generation_runtime_for_run(bytes, "sample")
}

fn broca_generation_runtime_for_run(
    bytes: &'static [u8],
    run: &str,
) -> (Arc<ManagerRuntime>, ManagerTaskRecord, String, i64) {
    let (rt, task_id, session, now) = broca_terminal_backstop_fixture();
    rt.work.set_llm_runner_consumer_for_test(Arc::new(
        crate::llm_runner_consumer::broca_generation_tests::consumer(bytes),
    ));
    rt.store
        .set_task_substrate_run_json(
            &task_id,
            Some(
                &json!({
                    "active_run_id":run, "latest_run_id":run, "last_control_event_at":now - 300_000
                })
                .to_string(),
            ),
            now,
        )
        .unwrap();
    let task = rt.store.get_task(&task_id).unwrap().unwrap();
    (rt, task, session, now)
}

#[tokio::test]
async fn broca_contract_0748_completion_recovery_and_athena() {
    use crate::broca_contract_0748_fixtures as samples;
    for &(_, result_bytes, status_bytes) in samples::FINISH {
        let run = samples::run_id(result_bytes);
        for bytes in [result_bytes, status_bytes] {
            let (rt, task, session, now) = broca_generation_runtime_for_run(bytes, &run);
            let (status, snapshot) = rt
                .work
                .llm_runner_status_snapshot_with_poll(
                    rt.work_context().ports,
                    &task,
                    &session,
                    Some(now),
                )
                .await
                .unwrap()
                .unwrap();
            assert_eq!(status, CanonicalStatus::Idle);
            samples::assert_status(&snapshot);
            assert!(!snapshot.runner_wait_at(now));
            let (_, snapshot) = rt
                .work
                .llm_runner_probe_missed_terminal(
                    rt.work_context().ports,
                    &task,
                    &session,
                    now,
                    true,
                )
                .await
                .unwrap()
                .unwrap();
            samples::assert_status(&snapshot);
            assert!(
                !rt.work
                    .worker_runner_wait(rt.work_context().ports, &task, &session, now)
                    .await
            );
            samples::assert_status(
                &rt.work
                    .mason_run_report_snapshot(&task, &run)
                    .await
                    .unwrap(),
            );
            samples::assert_status(
                &rt.work
                    .task_lifecycle_work_show_broca_status_snapshot(&task, &session, &run)
                    .await
                    .unwrap(),
            );
            let consumer = crate::llm_runner_consumer::broca_generation_tests::consumer(bytes);
            samples::assert_status(
                &rt.campaign
                    .consult_attempt_run_status(
                        rt.campaign_ports(),
                        &rt.core_ctx.project_root,
                        Some(&consumer),
                        None,
                        &session,
                        Some(&run),
                    )
                    .await
                    .unwrap(),
            );
        }
        let rt = runtime();
        let consumer = crate::llm_runner_consumer::broca_generation_tests::consumer(result_bytes);
        let result = rt
            .campaign
            .consult_attempt_run_result(
                &rt.core_ctx.project_root,
                Some(&consumer),
                false,
                "broca:finish",
                &run,
            )
            .await
            .unwrap()
            .unwrap();
        samples::assert_result(&result);
    }
}

#[tokio::test]
async fn broca_generation_worker_liveness_and_revival_status_keep_existing_fields() {
    use crate::broca_generation_samples as samples;
    for &(name, bytes) in samples::SAMPLES {
        let (rt, task, session, now) = broca_generation_runtime(bytes);
        let (status, snapshot) = rt
            .work
            .llm_runner_status_snapshot_with_poll(
                rt.work_context().ports,
                &task,
                &session,
                Some(now),
            )
            .await
            .unwrap()
            .unwrap();
        assert_eq!(status, CanonicalStatus::Idle, "{name}");
        samples::assert_status(name, &snapshot);
        assert!(!snapshot.runner_wait_at(now), "{name}");
    }
}

#[tokio::test]
async fn broca_generation_terminal_backstop_keeps_completed_run() {
    use crate::broca_generation_samples as samples;
    for &(name, bytes) in samples::SAMPLES {
        let (rt, task, session, now) = broca_generation_runtime(bytes);
        let (_, snapshot) = rt
            .work
            .llm_runner_probe_missed_terminal(rt.work_context().ports, &task, &session, now, true)
            .await
            .unwrap()
            .unwrap();
        samples::assert_status(name, &snapshot);
        assert_eq!(snapshot.run_id.as_deref(), Some("sample"));
    }
}

#[tokio::test]
async fn broca_generation_watchdog_does_not_mistake_completed_run_for_wait() {
    use crate::broca_generation_samples as samples;
    for &(name, bytes) in samples::SAMPLES {
        let (rt, task, session, now) = broca_generation_runtime(bytes);
        assert!(
            !rt.work
                .worker_runner_wait(rt.work_context().ports, &task, &session, now)
                .await,
            "{name}"
        );
        let snapshot = rt.cached_broca_status(&task, &session, now).unwrap();
        samples::assert_status(name, &snapshot);
    }
}

#[tokio::test]
async fn broca_generation_mason_report_status_keeps_existing_fields() {
    use crate::broca_generation_samples as samples;
    for &(name, bytes) in samples::SAMPLES {
        let (rt, task, _, _) = broca_generation_runtime(bytes);
        let snapshot = rt
            .work
            .mason_run_report_snapshot(&task, "sample")
            .await
            .unwrap();
        samples::assert_status(name, &snapshot);
    }
}

#[tokio::test]
async fn broca_generation_work_show_status_keeps_existing_fields() {
    use crate::broca_generation_samples as samples;
    for &(name, bytes) in samples::SAMPLES {
        let (rt, task, session, _) = broca_generation_runtime(bytes);
        let snapshot = rt
            .work
            .task_lifecycle_work_show_broca_status_snapshot(&task, &session, "sample")
            .await
            .unwrap();
        samples::assert_status(name, &snapshot);
    }
}

#[tokio::test]
async fn broca_generation_athena_and_gather_harvest_readers_keep_existing_fields() {
    use crate::broca_generation_samples as samples;
    for &(name, bytes) in samples::SAMPLES {
        let rt = runtime();
        let consumer = crate::llm_runner_consumer::broca_generation_tests::consumer(bytes);
        let status = rt
            .campaign
            .consult_attempt_run_status(
                rt.campaign_ports(),
                &rt.core_ctx.project_root,
                Some(&consumer),
                None,
                "broca:generation",
                Some("sample"),
            )
            .await
            .unwrap();
        samples::assert_status(name, &status);
        if name == "run-status.json" {
            continue;
        }
        let result = rt
            .campaign
            .consult_attempt_run_result(
                &rt.core_ctx.project_root,
                Some(&consumer),
                false,
                "broca:generation",
                "sample",
            )
            .await
            .unwrap()
            .unwrap();
        samples::assert_result(name, &result);
    }
}

#[test]
fn rich_ui_stamp_worker_liveness() {
    use crate::broca_rich_ui_stamp_samples::{self as samples, read_answers};
    for (_, answer) in read_answers() {
        let snapshot = crate::llm_runner_consumer::snapshot_from_inline_fixture(answer).unwrap();
        samples::assert_messages(&snapshot.messages);
        assert_eq!(
            pending_tool_busy(&snapshot.messages, 0, snapshot.messages[1].created_at + 1),
            None
        );
    }
}

#[tokio::test]
async fn cache_write_split_task_observation_and_consult_readers_preserve_usage() {
    use crate::{
        broca_cache_write_split_samples::PAIRS,
        llm_runner_consumer::broca_cache_write_split_tests::consumer,
    };
    for pair in PAIRS {
        let mut observed = Vec::new();
        for sample in [&pair.before, &pair.after] {
            let (rt, task_id, session, now) = broca_terminal_backstop_fixture();
            rt.work
                .set_llm_runner_consumer_for_test(Arc::new(consumer(sample.status)));
            let run = "cache-run";
            rt.store.set_task_substrate_run_json(&task_id, Some(&json!({
                    "active_run_id":run, "latest_run_id":run, "last_control_event_at":now - 300_000
                }).to_string()), now).unwrap();
            let task = rt.store.get_task(&task_id).unwrap().unwrap();
            let (status, snapshot) = rt
                .work
                .llm_runner_status_snapshot_with_poll(
                    rt.work_context().ports,
                    &task,
                    &session,
                    Some(now),
                )
                .await
                .unwrap()
                .unwrap();
            assert_eq!(status, CanonicalStatus::Idle);
            let usage = crate::llm_runner_consumer::broca_usage_from_value(snapshot.usage.as_ref())
                .unwrap();
            assert_eq!(usage, pair.expected_usage());
            rt.record_llm_runner_substrate_usage(&session, Some(run), usage)
                .await;
            let stored = rt.store.get_task(&task_id).unwrap().unwrap();
            assert_eq!(
                parse_llm_runner_run_state(&stored).usage,
                Some(pair.expected_usage())
            );
            for snapshot in [
                rt.work
                    .llm_runner_probe_missed_terminal(
                        rt.work_context().ports,
                        &task,
                        &session,
                        now,
                        true,
                    )
                    .await
                    .unwrap()
                    .unwrap()
                    .1,
                rt.work.mason_run_report_snapshot(&task, run).await.unwrap(),
                rt.work
                    .task_lifecycle_work_show_broca_status_snapshot(&task, &session, run)
                    .await
                    .unwrap(),
                rt.campaign
                    .consult_attempt_run_status(
                        rt.campaign_ports(),
                        &rt.core_ctx.project_root,
                        Some(&consumer(sample.status)),
                        None,
                        &session,
                        Some(run),
                    )
                    .await
                    .unwrap(),
            ] {
                assert_eq!(
                    crate::llm_runner_consumer::broca_usage_from_value(snapshot.usage.as_ref()),
                    Some(pair.expected_usage())
                );
            }
            let result = rt
                .campaign
                .consult_attempt_run_result(
                    &rt.core_ctx.project_root,
                    Some(&consumer(sample.result)),
                    false,
                    &session,
                    run,
                )
                .await
                .unwrap()
                .unwrap();
            assert_eq!(
                crate::llm_runner_consumer::broca_usage_from_value(result.usage.as_ref()),
                Some(pair.expected_usage())
            );
            observed.push((snapshot.usage, result.usage));
        }
        pair.assert_raw_usage(observed[0].0.as_ref(), observed[1].0.as_ref());
        pair.assert_raw_usage(observed[0].1.as_ref(), observed[1].1.as_ref());
    }
}

#[tokio::test]
async fn broca_service_tier_worker_completion_work_show_and_harvest_readers() {
    use crate::broca_service_tier_samples as samples;
    for &(name, bytes) in samples::RUN_SAMPLES {
        let (rt, task_id, session, now) = broca_terminal_backstop_fixture();
        rt.work.set_llm_runner_consumer_for_test(Arc::new(
            crate::llm_runner_consumer::broca_service_tier_tests::consumer(bytes),
        ));
        let run = samples::run_id(name);
        rt.store.set_task_substrate_run_json(&task_id, Some(&json!({
                "active_run_id":run, "latest_run_id":run, "last_control_event_at":now - 300_000
            }).to_string()), now).unwrap();
        let task = rt.store.get_task(&task_id).unwrap().unwrap();
        let (status, snapshot) = rt
            .work
            .llm_runner_status_snapshot_with_poll(
                rt.work_context().ports,
                &task,
                &session,
                Some(now),
            )
            .await
            .unwrap()
            .unwrap();
        assert_eq!(status, CanonicalStatus::Idle, "{name}");
        samples::assert_status(name, &snapshot);
        rt.record_llm_runner_substrate_usage(
            &session,
            Some(run),
            crate::llm_runner_consumer::broca_usage_from_value(snapshot.usage.as_ref())
                .expect("sample has accumulated usage"),
        )
        .await;
        let stored = rt.store.get_task(&task_id).unwrap().unwrap();
        let usage = parse_llm_runner_run_state(&stored)
            .usage
            .expect("terminal usage was stored");
        assert_eq!(
            usage.service_tier_applied.as_deref(),
            Some("fast"),
            "{name}"
        );
        assert_eq!(
            usage.service_tier_served.as_deref(),
            name.contains("-stated").then_some("standard"),
            "{name}"
        );
        let (_, snapshot) = rt
            .work
            .llm_runner_probe_missed_terminal(rt.work_context().ports, &task, &session, now, true)
            .await
            .unwrap()
            .expect("named running task can be probed");
        samples::assert_status(name, &snapshot);
        assert!(
            !rt.work
                .worker_runner_wait(rt.work_context().ports, &task, &session, now)
                .await,
            "{name}"
        );
        samples::assert_status(
            name,
            &rt.work.mason_run_report_snapshot(&task, run).await.unwrap(),
        );
        samples::assert_status(
            name,
            &rt.work
                .task_lifecycle_work_show_broca_status_snapshot(&task, &session, run)
                .await
                .unwrap(),
        );
        let consumer = crate::llm_runner_consumer::broca_service_tier_tests::consumer(bytes);
        samples::assert_status(
            name,
            &rt.campaign
                .consult_attempt_run_status(
                    rt.campaign_ports(),
                    &rt.core_ctx.project_root,
                    Some(&consumer),
                    None,
                    &session,
                    Some(run),
                )
                .await
                .unwrap(),
        );
        if name.starts_with("run.result") {
            samples::assert_result(
                name,
                &rt.campaign
                    .consult_attempt_run_result(
                        &rt.core_ctx.project_root,
                        Some(&consumer),
                        false,
                        &session,
                        run,
                    )
                    .await
                    .unwrap()
                    .unwrap(),
            );
        }
    }
}

#[tokio::test]
async fn account_continue_worker_liveness_and_seat_harvest_readers_keep_error() {
    use crate::broca_account_continue_samples as samples;
    for sample in samples::SAMPLES {
        let (rt, task_id, session, now) = broca_terminal_backstop_fixture();
        let consumer = crate::llm_runner_consumer::broca_service_tier_tests::consumer(
            &samples::response(sample.status),
        );
        rt.work.set_llm_runner_consumer_for_test(Arc::new(consumer));
        rt.store.set_task_substrate_run_json(&task_id, Some(&json!({
                "active_run_id":"r1", "latest_run_id":"r1", "last_control_event_at":now - 300_000
            }).to_string()), now).unwrap();
        let task = rt.store.get_task(&task_id).unwrap().unwrap();
        let (_, snapshot) = rt
            .work
            .llm_runner_status_snapshot_with_poll(
                rt.work_context().ports,
                &task,
                &session,
                Some(now),
            )
            .await
            .unwrap()
            .unwrap();
        sample.assert_status(&snapshot);
        let (_, snapshot) = rt
            .work
            .llm_runner_probe_missed_terminal(rt.work_context().ports, &task, &session, now, true)
            .await
            .unwrap()
            .unwrap();
        sample.assert_status(&snapshot);
        assert!(
            !rt.work
                .worker_runner_wait(rt.work_context().ports, &task, &session, now)
                .await
        );
        sample.assert_status(
            &rt.work
                .mason_run_report_snapshot(&task, "r1")
                .await
                .unwrap(),
        );
        sample.assert_status(
            &rt.work
                .task_lifecycle_work_show_broca_status_snapshot(&task, &session, "r1")
                .await
                .unwrap(),
        );
        let consumer = crate::llm_runner_consumer::broca_service_tier_tests::consumer(
            &samples::response(sample.status),
        );
        sample.assert_status(
            &rt.campaign
                .consult_attempt_run_status(
                    rt.campaign_ports(),
                    &rt.core_ctx.project_root,
                    Some(&consumer),
                    None,
                    &session,
                    Some("r1"),
                )
                .await
                .unwrap(),
        );
        let consumer = crate::llm_runner_consumer::broca_service_tier_tests::consumer(
            &samples::response(sample.result),
        );
        sample.assert_result(
            &rt.campaign
                .consult_attempt_run_result(
                    &rt.core_ctx.project_root,
                    Some(&consumer),
                    false,
                    &session,
                    "r1",
                )
                .await
                .unwrap()
                .unwrap(),
        );
    }
}

#[tokio::test]
async fn run_provider_code_worker_liveness_revival_and_harvest_match() {
    use crate::broca_run_provider_code_samples::{Case, Sample, PAIRS};

    for pair in PAIRS {
        let mut decisions = Vec::new();
        for sample in [&pair.before, &pair.after] {
            let (rt, task_id, session, now) = broca_terminal_backstop_fixture();
            let consumer = crate::llm_runner_consumer::broca_service_tier_tests::consumer(
                &Sample::reply(sample.status),
            );
            rt.work.set_llm_runner_consumer_for_test(Arc::new(consumer));
            rt.store.set_task_substrate_run_json(&task_id, Some(&json!({
                    "active_run_id":"r1", "latest_run_id":"r1", "last_control_event_at":now - 300_000
                }).to_string()), now).unwrap();
            let task = rt.store.get_task(&task_id).unwrap().unwrap();
            let (status, snapshot) = rt
                .work
                .llm_runner_status_snapshot_with_poll(
                    rt.work_context().ports,
                    &task,
                    &session,
                    Some(now),
                )
                .await
                .unwrap()
                .unwrap();
            assert_eq!(snapshot.error, sample.status().error, "{}", pair.name);
            assert!(
                !rt.work
                    .worker_runner_wait(rt.work_context().ports, &task, &session, now)
                    .await,
                "{}",
                pair.name
            );
            assert_eq!(
                rt.work
                    .mason_run_report_snapshot(&task, "r1")
                    .await
                    .unwrap()
                    .error,
                snapshot.error,
                "{}",
                pair.name
            );
            assert_eq!(
                rt.work
                    .task_lifecycle_work_show_broca_status_snapshot(&task, &session, "r1")
                    .await
                    .unwrap()
                    .error,
                snapshot.error,
                "{}",
                pair.name
            );
            if pair.case != Case::Auth {
                let (probed_task, probed) = rt
                    .work
                    .llm_runner_probe_missed_terminal(
                        rt.work_context().ports,
                        &task,
                        &session,
                        now,
                        true,
                    )
                    .await
                    .unwrap()
                    .unwrap();
                assert_eq!(probed_task.background_task_id, task_id, "{}", pair.name);
                assert_eq!(probed.error, snapshot.error, "{}", pair.name);
            }
            let observation =
                BrocaStallObservation::from_status(&task, status, Some(&snapshot), now);
            assert_eq!(
                observation.is_some(),
                pair.case == Case::Auth,
                "{}",
                pair.name
            );
            let consumer = crate::llm_runner_consumer::broca_service_tier_tests::consumer(
                &Sample::reply(sample.result),
            );
            let result = rt
                .campaign
                .consult_attempt_run_result(
                    &rt.core_ctx.project_root,
                    Some(&consumer),
                    false,
                    &session,
                    "r1",
                )
                .await
                .unwrap()
                .unwrap();
            assert_eq!(result, sample.result(), "{}", pair.name);
            assert_eq!(result.final_message, None, "{}", pair.name);
            let consumer = crate::llm_runner_consumer::broca_service_tier_tests::consumer(
                &Sample::reply(sample.status),
            );
            let consult_status = rt
                .campaign
                .consult_attempt_run_status(
                    rt.campaign_ports(),
                    &rt.core_ctx.project_root,
                    Some(&consumer),
                    None,
                    &session,
                    Some("r1"),
                )
                .await
                .unwrap();
            assert_eq!(consult_status.error, snapshot.error, "{}", pair.name);
            decisions.push((
                status,
                observation.map(|observation| {
                    (
                        observation.kind,
                        observation.core_action,
                        observation.parent_action,
                    )
                }),
            ));
        }
        assert_eq!(decisions[0], decisions[1], "{}", pair.name);
    }
}

#[test]
fn in_flight_tool_calls_suspend_stall_soft_gates_until_the_tool_closes() {
    let reason = CompletionDecision::WaitMissingStop
        .stall_reason()
        .expect("wait states have a stall reason");
    let open_tool = vec![CanonicalMessage {
        notice: false,
        message_id: None,
        role: "assistant".into(),
        parts: vec![CanonicalPart::ToolCall {
            name: "bash".into(),
            in_flight: None,
            input: json!({ "cmd": "sleep 1" }),
            state: Some(ToolCallState::Running),
            call_id: None,
            started_at: None,
        }],
        created_at: 2_000,
        completed_at: None,
        is_compaction: false,
        error: None,
        seq: Some("msg_2".into()),
    }];
    let closed_tool = vec![CanonicalMessage {
        notice: false,
        message_id: None,
        role: "assistant".into(),
        parts: vec![CanonicalPart::ToolCall {
            name: "bash".into(),
            in_flight: None,
            input: json!({ "cmd": "sleep 1" }),
            state: Some(ToolCallState::Completed),
            call_id: None,
            started_at: None,
        }],
        created_at: 2_000,
        completed_at: None,
        is_compaction: false,
        error: None,
        seq: Some("msg_2".into()),
    }];

    let mut candidacy = SessionCandidacy::new(1_000, "prov".into(), None);
    update_stall_soft_gate(&mut candidacy, reason, &open_tool, 2_100, true);
    assert!(
            candidacy.soft_gate_since.is_none(),
            "a live tool call must not arm the stall soft gate; pre-fix this assertion failed because WaitMissingStop armed immediately",
        );

    candidacy.soft_gate_since = Some(100);
    candidacy.soft_gate_reason = Some(reason.to_string());
    candidacy.stall_nudge_attempts = 1;
    update_stall_soft_gate(&mut candidacy, reason, &open_tool, 2_100, true);
    assert!(
        candidacy.soft_gate_since.is_none(),
        "a live tool call must clear an already-armed stall gate",
    );
    assert_eq!(
        candidacy.stall_nudge_attempts, 0,
        "clearing the gate resets the stall nudge ladder",
    );

    update_stall_soft_gate(&mut candidacy, reason, &closed_tool, 2_100, false);
    assert_eq!(
        candidacy.soft_gate_since,
        Some(2_100),
        "once the tool call is closed, the same missing-stop transcript arms the stall gate again",
    );
    assert_eq!(candidacy.soft_gate_reason.as_deref(), Some(reason));
}

#[test]
fn undeclared_idle_finalize_action_nudges_once_dedups_and_caps_mutation_proof() {
    let idle = UndeclaredIdleFinalizeState::default();
    assert_eq!(
        undeclared_idle_finalize_action(true, true, false, Some("msg-1"), &idle),
        UndeclaredIdleFinalizeAction::Nudge,
        "dropping the undeclared-idle arm reddens this first-stop nudge"
    );
    let after_first = UndeclaredIdleFinalizeState {
        nudge_count: 1,
        last_message_id: Some("msg-1".into()),
        last_nudged_at: Some(1),
    };
    assert_eq!(
        undeclared_idle_finalize_action(true, true, false, Some("msg-1"), &after_first),
        UndeclaredIdleFinalizeAction::AlreadyNudgedThisStop,
        "the same newest message id must not mint a second intent"
    );
    assert_eq!(
        undeclared_idle_finalize_action(true, true, false, Some("msg-2"), &after_first),
        UndeclaredIdleFinalizeAction::Nudge,
        "a new idle stop after the first nudge may fire once more"
    );
    let after_second = UndeclaredIdleFinalizeState {
        nudge_count: 2,
        last_message_id: Some("msg-2".into()),
        last_nudged_at: Some(2),
    };
    assert_eq!(
        undeclared_idle_finalize_action(true, true, false, Some("msg-3"), &after_second),
        UndeclaredIdleFinalizeAction::CapReached,
        "a third stop must hand off to the stall ladder instead of nudging again"
    );
    assert_eq!(
        undeclared_idle_finalize_action(false, true, false, Some("msg-1"), &idle),
        UndeclaredIdleFinalizeAction::None,
        "a committed declaration is owned by existing harvest arms, not this nudge"
    );
}

#[test]
fn undeclared_idle_nudge_is_mason_only() {
    // Sidekicks answer in prose and never commit; the commit-or-declare nudge must not
    // reach them. Restrict this arm to masons, whose delivery contract includes a commit.
    let mason = ManagerTaskRecord {
        agent: Some("mason".into()),
        ..ManagerTaskRecord::default()
    };
    let explore = ManagerTaskRecord {
        agent: Some("explore".into()),
        ..ManagerTaskRecord::default()
    };
    let librarian = ManagerTaskRecord {
        agent: Some("librarian".into()),
        ..ManagerTaskRecord::default()
    };
    let unknown = ManagerTaskRecord::default();
    assert!(task_has_commit_contract(&mason));
    assert!(
        !task_has_commit_contract(&explore),
        "explore sidekicks have no commit contract"
    );
    assert!(!task_has_commit_contract(&librarian));
    assert!(
        !task_has_commit_contract(&unknown),
        "an agent-less row must not be nudged"
    );
    // The arm's gate consumes this predicate as its first argument.
    let idle = UndeclaredIdleFinalizeState::default();
    assert_eq!(
        undeclared_idle_finalize_action(
            task_has_commit_contract(&explore),
            true,
            false,
            Some("msg-1"),
            &idle
        ),
        UndeclaredIdleFinalizeAction::None
    );
}

#[test]
fn worker_nudge_payload_carries_the_routed_model_and_agent() {
    // The undeclared-idle arm once built its payload inline without `model`; OpenCode then ran
    // the nudged turn on the session default instead of the task's routed model. Every nudge
    // arm goes through the shared builder, and the builder must carry both fields.
    let rt = runtime();
    rt.store
        .record_task(
            &RecordTaskInput {
                background_task_id: "bg_nudge_model".into(),
                agent: Some("mason".into()),
                status_snapshot: "running".into(),
                task_state: Some("running".into()),
                model_json: Some(
                    json!({"providerID": "openai", "modelID": "gpt-5.6-sol"}).to_string(),
                ),
                ..Default::default()
            },
            1_000,
        )
        .expect("record");
    let task = rt
        .store
        .get_task("bg_nudge_model")
        .expect("read")
        .expect("present");
    let prompt = undeclared_idle_finalize_prompt();
    let payload = worker_nudge_payload(&task, "ses_nudge_model", &prompt).unwrap();
    assert_eq!(
        payload["model"]["modelID"],
        json!("gpt-5.6-sol"),
        "nudge must carry the routed model"
    );
    assert_eq!(
        payload["agent"],
        json!("mason"),
        "nudge must carry the task agent"
    );
    assert_eq!(payload["no_reply"], json!(false));
    assert!(payload["parts"][0]["text"]
        .as_str()
        .unwrap()
        .contains("uncommitted"));
}

#[test]
fn worker_nudge_payload_delivers_the_result_tag_with_a_literal_angle_bracket() {
    // The payload wrapper neutralizes only `<system-reminder` delimiters. Every nudge that
    // names the declaration tag must reach the worker as `<alfonso_background_result>`; a
    // `\u{2039}` copy taught by a sanitized nudge would never be accepted by the parser.
    let rt = runtime();
    rt.store
        .record_task(
            &RecordTaskInput {
                background_task_id: "bg_nudge_tag".into(),
                agent: Some("mason".into()),
                status_snapshot: "running".into(),
                task_state: Some("running".into()),
                ..Default::default()
            },
            1_000,
        )
        .expect("record");
    let task = rt
        .store
        .get_task("bg_nudge_tag")
        .expect("read")
        .expect("present");
    let refused = crate::finalization_contract::mason_nudge_text(
        &crate::finalization_contract::MasonContractFailure::MissingContract { refusal: None },
        None,
    );
    for text in [
        refused,
        crate::finalization_contract::mason_completion_nudge(&undeclared_idle_finalize_prompt()),
        crate::finalization_contract::mason_completion_nudge(COMMITTED_IDLE_FINALIZE_PROMPT),
    ] {
        let payload = worker_nudge_payload(&task, "ses_nudge_tag", &text).unwrap();
        let delivered = payload["parts"][0]["text"].as_str().unwrap();
        assert!(delivered.starts_with("<system-reminder>\n"), "{delivered}");
        assert!(
            delivered.contains("<alfonso_background_result>"),
            "{delivered}"
        );
        assert!(!delivered.contains('\u{2039}'), "{delivered}");
        assert!(!delivered.contains("mutation_evidence"), "{delivered}");
    }
}

#[test]
fn broca_stall_resume_sends_queue_even_with_send_delivery_advertised() {
    // A stall resume restarts an idle session; it is new work, not a message for a
    // running turn, so it queues (omits `delivery`) whatever Broca advertises.
    use crate::llm_runner_consumer::{
        prepare_recorded_worker_send, worker_send_delivery, LlmRunnerRunState, SendDelivery,
    };
    let rt = runtime();
    rt.store
        .record_task(
            &RecordTaskInput {
                background_task_id: "bg_broca_stall".into(),
                agent: Some("mason".into()),
                status_snapshot: "running".into(),
                task_state: Some("running".into()),
                substrate: Some("broca".into()),
                model_json: Some(json!({"providerID": "openai", "modelID": "gpt-5"}).to_string()),
                ..Default::default()
            },
            1_000,
        )
        .expect("record");
    let task = rt
        .store
        .get_task("bg_broca_stall")
        .expect("read")
        .expect("present");
    let payload =
        worker_nudge_payload(&task, "ses_broca_stall", SESSION_ERROR_CONTINUATION_PROMPT).unwrap();
    let mut state = LlmRunnerRunState::default();
    let delivery = worker_send_delivery(&state, "stall-resume-1", &payload, true);
    assert_eq!(delivery, SendDelivery::Queue);
    let request = prepare_recorded_worker_send(
        "ses_broca_stall",
        "stall-resume-1",
        payload,
        delivery,
        &mut state,
    )
    .unwrap();
    assert!(request.get("delivery").is_none(), "{request}");
}

#[test]
fn undeclared_idle_finalize_respects_quiet_window_and_pending_tool_both_directions() {
    let idle = UndeclaredIdleFinalizeState::default();
    assert_eq!(
        undeclared_idle_finalize_action(true, false, false, Some("msg-1"), &idle),
        UndeclaredIdleFinalizeAction::None,
        "inside the quiet window nothing fires on an instantaneous finish:stop"
    );
    assert_eq!(
        undeclared_idle_finalize_action(true, true, true, Some("msg-1"), &idle),
        UndeclaredIdleFinalizeAction::None,
        "a pending tool in the current host epoch must suppress the undeclared-idle nudge"
    );
    assert_eq!(
        undeclared_idle_finalize_action(true, false, true, Some("msg-1"), &idle),
        UndeclaredIdleFinalizeAction::None
    );
    assert_eq!(
        undeclared_idle_finalize_action(true, true, false, Some("msg-1"), &idle),
        UndeclaredIdleFinalizeAction::Nudge,
        "past the quiet window with no pending tool is the only fire direction"
    );
}

#[tokio::test]
async fn unconditional_completion_sweep_harvests_declared_commit_with_stray_dirty_mutation_proof() {
    let rt = runtime();
    let now = 4_000_000;
    let updated_at = now - UNCONDITIONAL_COMPLETION_SWEEP_STALE_MS - 1;
    let task_id = "bg_stray_dirty_harvest";
    let session_id = "ses_stray_dirty_harvest";
    seed_unconditional_completion_sweep_task(
        &rt,
        task_id,
        session_id,
        "running",
        updated_at,
        Some("ses_stray_dirty_parent"),
        None,
    );
    let repo = rt.core_ctx.project_root.join("stray-dirty-harvest-repo");
    let base_sha = init_git_repo(&repo);
    std::fs::write(repo.join("work.rs"), "pub fn done() {}\n").unwrap();
    let committed = Command::new("git")
        .arg("-C")
        .arg(&repo)
        .args(["add", "work.rs"])
        .status()
        .unwrap()
        .success()
        && Command::new("git")
            .arg("-C")
            .arg(&repo)
            .args(["commit", "-m", "mason: declared work"])
            .status()
            .unwrap()
            .success();
    assert!(committed);
    let head = String::from_utf8(
        Command::new("git")
            .arg("-C")
            .arg(&repo)
            .args(["rev-parse", "HEAD"])
            .output()
            .unwrap()
            .stdout,
    )
    .unwrap()
    .trim()
    .to_string();
    std::fs::write(repo.join("ARCHITECTURE.md"), "unrelated doc refresh\n").unwrap();
    let recorded = rt.store.get_task(task_id).unwrap().unwrap();
    rt.store
        .set_worktree(
            task_id,
            &{
                let raw = &json!({
                    "path": repo.to_string_lossy(),
                    "branch": "main",
                    "baseSha": base_sha,
                    "repoRoot": repo.to_string_lossy(),
                })
                .to_string();
                let mut worktree: serde_json::Value = serde_json::from_str(raw).unwrap();
                let object = worktree.as_object_mut().unwrap();
                object
                    .entry("projectId")
                    .or_insert(serde_json::json!("fixture-project"));
                object
                    .entry("projectIdProvisional")
                    .or_insert(serde_json::json!(false));
                object
                    .entry("projectIdProvisionalSince")
                    .or_insert(serde_json::Value::Null);
                worktree.to_string()
            },
            recorded.worktree_version,
            updated_at,
        )
        .unwrap();
    let declaration = format!(
            "<alfonso_background_result>{{\"mutation_evidence\":[],\"confidence\":null,\"least_confident\":[],\"status\":\"completed\",\"changed_files\":[\"work.rs\"],\"commit_sha\":\"{head}\",\"verified\":[],\"notes\":[]}}</alfonso_background_result>"
        );
    rt.work
        .unconditional_completion_sweep_transcripts
        .lock()
        .unwrap()
        .insert(
            session_id.into(),
            vec![unconditional_sweep_message(
                &declaration,
                updated_at + 10,
                true,
            )],
        );

    assert_eq!(
            rt.run_unconditional_completion_sweep(now).await,
            1,
            "restoring the whole-tree dirty check reddens this harvest: the sweep would skip instead of complete"
        );
    let terminal = rt.store.get_task(task_id).unwrap().unwrap();
    assert_eq!(terminal.task_state.as_deref(), Some("completed"));
    let delivery = rt.store.get_result(task_id).unwrap().expect("delivery");
    let header = crate::delivery::work_surface_delivery_header(delivery.result_text.as_deref());
    assert_eq!(header["sha"], json!(head));
    assert_eq!(header["strayDirtyPaths"], json!(["ARCHITECTURE.md"]));
    let _ = std::fs::remove_dir_all(repo);
}

#[tokio::test]
async fn unconditional_completion_sweep_refuses_uncommitted_declared_path() {
    let rt = runtime();
    let now = 5_000_000;
    let updated_at = now - UNCONDITIONAL_COMPLETION_SWEEP_STALE_MS - 1;
    let task_id = "bg_declared_dirty_refuse";
    let session_id = "ses_declared_dirty_refuse";
    seed_unconditional_completion_sweep_task(
        &rt, task_id, session_id, "running", updated_at, None, None,
    );
    let repo = rt.core_ctx.project_root.join("declared-dirty-refuse-repo");
    let base_sha = init_git_repo(&repo);
    std::fs::write(repo.join("work.rs"), "pub fn done() {}\n").unwrap();
    assert!(Command::new("git")
        .arg("-C")
        .arg(&repo)
        .args(["add", "work.rs"])
        .status()
        .unwrap()
        .success());
    assert!(Command::new("git")
        .arg("-C")
        .arg(&repo)
        .args(["commit", "-m", "mason: declared work"])
        .status()
        .unwrap()
        .success());
    let head = String::from_utf8(
        Command::new("git")
            .arg("-C")
            .arg(&repo)
            .args(["rev-parse", "HEAD"])
            .output()
            .unwrap()
            .stdout,
    )
    .unwrap()
    .trim()
    .to_string();
    std::fs::write(repo.join("work.rs"), "pub fn done() { /* dirty */ }\n").unwrap();
    let recorded = rt.store.get_task(task_id).unwrap().unwrap();
    rt.store
        .set_worktree(
            task_id,
            &{
                let raw = &json!({
                    "path": repo.to_string_lossy(),
                    "branch": "main",
                    "baseSha": base_sha,
                    "repoRoot": repo.to_string_lossy(),
                })
                .to_string();
                let mut worktree: serde_json::Value = serde_json::from_str(raw).unwrap();
                let object = worktree.as_object_mut().unwrap();
                object
                    .entry("projectId")
                    .or_insert(serde_json::json!("fixture-project"));
                object
                    .entry("projectIdProvisional")
                    .or_insert(serde_json::json!(false));
                object
                    .entry("projectIdProvisionalSince")
                    .or_insert(serde_json::Value::Null);
                worktree.to_string()
            },
            recorded.worktree_version,
            updated_at,
        )
        .unwrap();
    let declaration = format!(
            "<alfonso_background_result>{{\"mutation_evidence\":[],\"confidence\":null,\"least_confident\":[],\"status\":\"completed\",\"changed_files\":[\"work.rs\"],\"commit_sha\":\"{head}\",\"verified\":[],\"notes\":[]}}</alfonso_background_result>"
        );
    rt.work
        .unconditional_completion_sweep_transcripts
        .lock()
        .unwrap()
        .insert(
            session_id.into(),
            vec![unconditional_sweep_message(
                &declaration,
                updated_at + 10,
                true,
            )],
        );

    assert_eq!(
        rt.run_unconditional_completion_sweep(now).await,
        0,
        "a declared path that is still uncommitted must keep refusing"
    );
    assert_eq!(
        rt.store
            .get_task(task_id)
            .unwrap()
            .unwrap()
            .task_state
            .as_deref(),
        Some("running")
    );
    let _ = std::fs::remove_dir_all(repo);
}

#[tokio::test]
async fn runner_054_held_completion_nudges_require_advertised_nonempty_calls() {
    for (advertised, nonempty) in [(true, true), (true, false), (false, true)] {
        let rt = runtime();
        let now = 6_000_000;
        let task_id = "bg_held_completion";
        let session_id = "ses_held_completion";
        seed_unconditional_completion_sweep_task_created_at(
            &rt,
            task_id,
            session_id,
            "running",
            now - UNCONDITIONAL_COMPLETION_SWEEP_STALE_MS - 1,
            None,
            None,
            1_000,
        );
        rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap().execute(
                "UPDATE manager_task SET owner_provider_id='substrate:broca', substrate='broca' WHERE background_task_id=?1", [task_id]).unwrap();
        let calls = if nonempty {
            json!([{"call_key":"c","tool":"read","provider":"p","reason":"future_wait","held_at_ms":1}])
        } else {
            json!([])
        };
        *rt.work.llm_runner_status_override.lock().unwrap() = Some(
            crate::llm_runner_consumer::decode_run_status_with_held_calls_for_test(
                json!({"state":"paused","held_calls":calls}),
                advertised,
            ),
        );
        rt.work
            .unconditional_completion_sweep_transcripts
            .lock()
            .unwrap()
            .insert(
                session_id.into(),
                vec![unconditional_sweep_message(
                    "stopped without declaring",
                    now - WORKER_POST_PROMPT_QUIET_MS,
                    true,
                )],
            );
        assert_eq!(rt.run_unconditional_completion_sweep(now).await, 0);
        let held = advertised && nonempty;
        let task = rt.store.get_task(task_id).unwrap().unwrap();
        assert_eq!(
            undeclared_idle_finalize_state(task.progress_json.as_deref()).nudge_count,
            if held { 0 } else { 1 }
        );
        assert_eq!(
            prompt_or_notice_count(&rt, &format!("undeclared-idle-finalize-{task_id}-")).unwrap(),
            if held { 0 } else { 1 }
        );
        if held {
            assert!(
                !rt.work
                    .issue_committed_idle_finalize_nudge(
                        rt.work_context().ports,
                        task_id,
                        session_id,
                        "substrate:broca",
                        now,
                        AssistantCheckpoint::default()
                    )
                    .await
            );
            assert_eq!(
                prompt_or_notice_count(&rt, "committed-idle-finalize-").unwrap(),
                0
            );
        }
    }
}

#[tokio::test]
async fn unconditional_completion_sweep_nudges_undeclared_idle_once_per_stop_mutation_proof() {
    let rt = runtime();
    let now = 6_000_000;
    let updated_at = now - UNCONDITIONAL_COMPLETION_SWEEP_STALE_MS - 1;
    let task_id = "bg_undeclared_idle_nudge";
    let session_id = "ses_undeclared_idle_nudge";
    seed_unconditional_completion_sweep_task_created_at(
        &rt, task_id, session_id, "running", updated_at, None, None, 1_000,
    );
    let message_at = now - WORKER_POST_PROMPT_QUIET_MS;
    let mut stopped =
        unconditional_sweep_message("stopped on a todo without declaring", message_at, true);
    stopped.message_id = Some("stable-idle-stop".into());
    stopped.seq = Some(MessageOrder::Ordinal(0));
    rt.work
        .unconditional_completion_sweep_transcripts
        .lock()
        .unwrap()
        .insert(session_id.into(), vec![stopped]);

    assert_eq!(rt.run_unconditional_completion_sweep(now).await, 0);
    let prefix = format!("undeclared-idle-finalize-{task_id}-");
    assert_eq!(
        prompt_or_notice_count(&rt, &prefix).unwrap(),
        1,
        "dropping the undeclared-idle arm reddens this proof on zero intents"
    );
    let nudged = rt.store.get_task(task_id).unwrap().unwrap();
    assert_eq!(nudged.task_state.as_deref(), Some("running"));
    let state = undeclared_idle_finalize_state(nudged.progress_json.as_deref());
    assert_eq!(state.nudge_count, 1);
    assert_eq!(state.last_message_id.as_deref(), Some("stable-idle-stop"));
    rt.work
        .unconditional_completion_sweep_transcripts
        .lock()
        .unwrap()
        .get_mut(session_id)
        .unwrap()[0]
        .seq = Some(MessageOrder::Ordinal(1));

    rt.store
        .update_task_state(
            task_id,
            &TaskStateUpdate {
                progress_json: nudged.progress_json.clone(),
                ..Default::default()
            },
            nudged.row_version,
            updated_at,
        )
        .unwrap();
    assert_eq!(rt.run_unconditional_completion_sweep(now).await, 0);
    assert_eq!(
        prompt_or_notice_count(&rt, &prefix).unwrap(),
        1,
        "the same idle stop must not mint a second intent"
    );
}

#[tokio::test]
async fn idle_after_parent_hold_answer_gets_ask_wait_guidance_before_delivery_instructions() {
    let rt = runtime();
    let now = 6_000_000;
    let task_id = "bg_idle_after_hold";
    let session_id = "ses_idle_after_hold";
    seed_unconditional_completion_sweep_task_created_at(
        &rt, task_id, session_id, "running", 1_000, None, None, 1_000,
    );
    record_worker_parent_wait_ask(&rt, task_id, session_id, "ask_hold", 2_000);
    AskStore::persist_answer(
        rt.store.as_ref(),
        "ask_hold",
        "hold the local commit until my gates finish",
        3_000,
    )
    .unwrap();
    assert!(AskStore::get_active_for_task(rt.store.as_ref(), task_id)
        .unwrap()
        .is_none());
    let messages = vec![unconditional_sweep_message(
        "Waiting for my parent's approval.",
        now - WORKER_POST_PROMPT_QUIET_MS,
        true,
    )];
    let task = rt.store.get_task(task_id).unwrap().unwrap();
    assert!(
        rt.work
            .maybe_nudge_undeclared_idle(
                rt.work_context().ports,
                &task,
                session_id,
                &messages,
                now,
                false
            )
            .await
    );
    let message_id = undeclared_idle_message_id(&newest_assistant_recency(&messages)).unwrap();
    let intent = operational_notice(
        &rt,
        &undeclared_idle_finalize_effect_id(task_id, &message_id),
    )
    .unwrap()
    .expect("idle worker must receive a recovery reminder");
    let payload: Value = serde_json::from_str(&intent.payload_json).unwrap();
    let text = payload["parts"][0]["text"].as_str().unwrap();
    assert!(
        text.starts_with("<system-reminder>\nIf your parent told you to hold"),
        "{text}"
    );
    assert!(
        text.contains("do not commit or emit a final declaration"),
        "{text}"
    );
    assert!(text.contains("File an ask to wait for approval"), "{text}");
    assert!(
        text.contains("Otherwise, follow these completion instructions:"),
        "{text}"
    );

    *rt.work.dispatch_outcome_override.lock().unwrap() = Some(DispatchOutcome::Result {
        result_json: "{}".into(),
    });
    assert!(
        rt.work
            .issue_committed_idle_finalize_nudge(
                rt.work_context().ports,
                task_id,
                session_id,
                "prov",
                now,
                AssistantCheckpoint::default()
            )
            .await
    );
    let intent = rt
        .store
        .get_intent(&format!("committed-idle-finalize-{task_id}"))
        .unwrap()
        .expect("committed idle reminder");
    let payload: Value = serde_json::from_str(&intent.payload_json).unwrap();
    let text = payload["parts"][0]["text"].as_str().unwrap();
    assert!(
        text.starts_with("<system-reminder>\nIf your parent told you to hold"),
        "{text}"
    );
    assert!(text.contains("File an ask to wait for approval"), "{text}");
}

#[tokio::test]
async fn idle_without_parent_ask_explains_carried_artifact_commitless_delivery() {
    let rt = runtime();
    let now = 6_000_000;
    let task_id = "bg_idle_no_ask";
    let session_id = "ses_idle_no_ask";
    seed_unconditional_completion_sweep_task_created_at(
        &rt, task_id, session_id, "running", 1_000, None, None, 1_000,
    );
    let messages = vec![unconditional_sweep_message(
        "Stopped without declaring.",
        now - WORKER_POST_PROMPT_QUIET_MS,
        true,
    )];
    let task = rt.store.get_task(task_id).unwrap().unwrap();
    assert!(
        rt.work
            .maybe_nudge_undeclared_idle(
                rt.work_context().ports,
                &task,
                session_id,
                &messages,
                now,
                false
            )
            .await
    );
    let message_id = undeclared_idle_message_id(&newest_assistant_recency(&messages)).unwrap();
    let intent = operational_notice(
        &rt,
        &undeclared_idle_finalize_effect_id(task_id, &message_id),
    )
    .unwrap()
    .expect("no-ask idle worker still gets its completion reminder");
    let payload: Value = serde_json::from_str(&intent.payload_json).unwrap();
    let text = payload["parts"][0]["text"].as_str().unwrap();
    assert!(text.contains("Leave files under"), "{text}");
    assert!(
        text.contains("settlement carries them from the worker checkout"),
        "{text}"
    );
    assert!(
        text.contains("commitless report with commit_sha set to an empty string"),
        "{text}"
    );
    assert!(
        text.contains(crate::internal_docs::CARRIED_ROOTS[0]),
        "{text}"
    );
    assert!(
        text.contains(crate::internal_docs::CARRIED_ROOTS[1]),
        "{text}"
    );
    assert!(!text.contains("Commit your work"), "{text}");
}

#[tokio::test]
async fn open_parent_ask_suppresses_idle_renudge_without_spending_its_budget() {
    let rt = runtime();
    let now = 6_000_000;
    let task_id = "bg_idle_open_ask";
    let session_id = "ses_idle_open_ask";
    seed_unconditional_completion_sweep_task_created_at(
        &rt, task_id, session_id, "running", 1_000, None, None, 1_000,
    );
    record_worker_parent_wait_ask(&rt, task_id, session_id, "ask_wait", 2_000);
    // A completed tool row models a bounded ask call returning before its durable answer.
    let messages = vec![unconditional_sweep_message(
        "The ask is still open; awaiting approval.",
        now - WORKER_POST_PROMPT_QUIET_MS,
        true,
    )];
    rt.work
        .unconditional_completion_sweep_transcripts
        .lock()
        .unwrap()
        .insert(session_id.into(), messages);
    assert_eq!(rt.run_unconditional_completion_sweep(now).await, 0);
    let task = rt.store.get_task(task_id).unwrap().unwrap();
    assert_eq!(
        undeclared_idle_finalize_state(task.progress_json.as_deref()).nudge_count,
        0
    );
    assert_eq!(effect_type_count(&rt, task_id, "prompt_session"), 0);
    assert_eq!(task.task_state.as_deref(), Some("running"));
}

#[tokio::test]
async fn held_worker_ask_protects_liveness_until_ack_not_just_answer() {
    let (rt, _) = idle_mason_fixture();
    let (task_id, session, now) = ("bg_idle_notice", "broca:idle-notice", 6_000_000);
    let mut candidate = SessionCandidacy::new(1_000, BROCA_SUBSTRATE_OWNER.into(), None);
    candidate.last_status = CanonicalStatus::Idle;
    rt.work
        .insert_candidacy(rt.work_context().ports, session.into(), candidate);
    let input: prefrontal_core::ask::types::RecordAskInput = serde_json::from_value(json!({
            "requestID":"ask_held", "recipientKind":"parent_session", "askerSessionID":session,
            "taskID":task_id, "parentSessionID":"ses_parent", "question":"Pick?", "blocking":true, "askedAt":2_000
        })).unwrap();
    rt.store
        .record_held_worker_ask(
            &input,
            &[],
            &[],
            1024,
            &prefrontal_core_store::held_worker_ask::HeldWorkerAsk {
                call_key: "lineage:1",
                scope: cortexkit_role_tool_provider::scope::ScopeIdentity {
                    owner: prefrontal_core::module_name!("reserved:", "").into(),
                    scope_ref: "0123456789abcdef0123456789abcdef".into(),
                    scope_epoch: 1,
                },
            },
        )
        .unwrap();
    let conn = rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap();
    conn.execute("UPDATE ask_requests SET parent_delivered_at=2000,renudge_attempts=80 WHERE request_id='ask_held'",[]).unwrap();
    let after_deadline = now + MAX_PARENT_AWAIT_MS;
    assert!(
        rt.store
            .inbox_ask_clock("ask_held", after_deadline, &[])
            .unwrap()
            .delivered_age_ms
            .unwrap()
            >= MAX_PARENT_AWAIT_MS
    );
    rt.work
        .run_parent_renudge(rt.work_context().ports, after_deadline)
        .await;
    assert!(
        rt.store
            .get("ask_held")
            .unwrap()
            .unwrap()
            .canceled_at
            .is_none(),
        "held asks have no response deadline or reminder-attempt cap"
    );
    let messages = vec![unconditional_sweep_message(
        "Waiting on the parent.",
        now - WORKER_POST_PROMPT_QUIET_MS,
        true,
    )];
    rt.work
        .unconditional_completion_sweep_transcripts
        .lock()
        .unwrap()
        .insert(session.into(), messages.clone());
    let held = rt.store.get_task(task_id).unwrap().unwrap();
    for answered in [false, true] {
        if answered {
            rt.store
                .persist_answer("ask_held", "project route", 3_000)
                .unwrap();
        }
        assert!(rt.work.is_task_awaiting_parent(session));
        assert!(rt.work.is_task_awaiting_parent_for(&held));
        assert!(matches!(
            rt.work.session_awaiting_parent(session),
            AwaitingCheck::Awaiting
        ));
        let task = rt.store.get_task(task_id).unwrap().unwrap();
        assert_eq!(
            rt.work.worker_liveness_for_task(&task, now).running_tool,
            Some(("ask".into(), 2_000))
        );
        assert!(
            !rt.work
                .maybe_nudge_undeclared_idle(
                    rt.work_context().ports,
                    &task,
                    session,
                    &messages,
                    now,
                    false
                )
                .await
        );
        assert_eq!(rt.run_unconditional_completion_sweep(now).await, 0);
        rt.work
            .worker_liveness_run_stall_ladder(rt.work_context().ports, now)
            .await;
        assert_eq!(
            rt.work
                .worker_liveness_run_stall_watchdog(rt.work_context().ports, now)
                .await,
            0
        );
        rt.recover_idle_masons(now, None).await;
        assert_eq!(effect_type_count(&rt, task_id, "prompt_session"), 0);
        assert_eq!(
            rt.store
                .get_task(task_id)
                .unwrap()
                .unwrap()
                .task_state
                .as_deref(),
            Some("running")
        );
    }
    let findings = rt.diagnostics_findings_op(json!({})).await.unwrap();
    assert!(
        !findings["findings"]
            .as_array()
            .unwrap()
            .iter()
            .any(|finding| finding["check"] == "idle_masons"),
        "{findings}"
    );
    let (_, reply) = rt
        .store
        .held_worker_ask_results("inc", 0, 100, now)
        .unwrap();
    rt.store
        .ack_held_worker_ask_results(reply.cursor.seq)
        .unwrap();
    let task = rt.store.get_task(task_id).unwrap().unwrap();
    assert!(rt
        .work
        .worker_liveness_for_task(&task, now)
        .running_tool
        .is_none());
    assert!(!rt.work.is_task_awaiting_parent(session));
    assert!(!rt.work.is_task_awaiting_parent_for(&held));
    assert!(matches!(
        rt.work.session_awaiting_parent(session),
        AwaitingCheck::NotAwaiting
    ));
    // The finding reports what the idle pass records, and that pass also counts
    // from the final message.
    rt.work
        .unconditional_completion_sweep_transcripts
        .lock()
        .unwrap()
        .insert(
            session.into(),
            vec![unconditional_sweep_message("Done.", 3_000, true)],
        );
    rt.recover_idle_masons(now, None).await;
    let findings = rt.diagnostics_findings_op(json!({})).await.unwrap();
    assert!(
        findings["findings"]
            .as_array()
            .unwrap()
            .iter()
            .any(|finding| finding["check"] == "idle_masons"),
        "{findings}"
    );
}

#[tokio::test]
async fn held_worker_ask_protection_ends_when_task_is_terminal_without_ack() {
    let (rt, _) = idle_mason_fixture();
    let task_id = "bg_idle_notice";
    let session = "broca:idle-notice";
    let input: prefrontal_core::ask::types::RecordAskInput=serde_json::from_value(json!({
            "requestID":"held_terminal", "recipientKind":"parent_session", "askerSessionID":session,
            "taskID":task_id,"parentSessionID":"ses_parent","question":"Pick?","blocking":true,"askedAt":2_000
        })).unwrap();
    rt.store
        .record_held_worker_ask(
            &input,
            &[],
            &[],
            1024,
            &prefrontal_core_store::held_worker_ask::HeldWorkerAsk {
                call_key: "lineage:terminal",
                scope: cortexkit_role_tool_provider::scope::ScopeIdentity {
                    owner: prefrontal_core::module_name!("reserved:", "").into(),
                    scope_ref: "0123456789abcdef0123456789abcdef".into(),
                    scope_epoch: 1,
                },
            },
        )
        .unwrap();
    rt.store
        .persist_answer("held_terminal", "answer", 3_000)
        .unwrap();
    let held = rt.store.get_task(task_id).unwrap().unwrap();
    assert!(rt.work.is_task_awaiting_parent(session));
    let conn = rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap();
    conn.execute("UPDATE manager_task SET task_state='cancelled',status_snapshot='cancelled' WHERE background_task_id=?1",[task_id]).unwrap();
    assert!(rt.store.task_has_held_worker_ask(task_id).unwrap());
    assert!(!rt.work.is_task_awaiting_parent(session));
    assert!(!rt.work.is_task_awaiting_parent_for(&held));
    assert!(matches!(
        rt.work.session_awaiting_parent(session),
        AwaitingCheck::NotAwaiting
    ));
}

#[tokio::test]
async fn parked_permission_wait_suppresses_stall_and_undeclared_completion_detectors() {
    let rt = runtime();
    let (task_id, session_id, now) = ("bg_parked_permission", "ses_parked_permission", 6_000_000);
    seed_unconditional_completion_sweep_task_created_at(
        &rt, task_id, session_id, "running", 1_000, None, None, 1_000,
    );
    record_worker_permission_wait(&rt, task_id, session_id, 2_000);
    rt.work
        .unconditional_completion_sweep_transcripts
        .lock()
        .unwrap()
        .insert(
            session_id.into(),
            vec![unconditional_sweep_message(
                "Waiting for mandatory permission acc_worker_wait.",
                now - WORKER_POST_PROMPT_QUIET_MS,
                true,
            )],
        );
    let mut candidate = SessionCandidacy::new(1_000, "prov-unconditional-sweep".into(), None);
    candidate.last_status = CanonicalStatus::Idle;
    candidate.awaiting_parent = true;
    candidate.soft_gate_since = Some(2_000);
    rt.work
        .candidacy
        .lock()
        .unwrap()
        .insert(session_id.into(), candidate);
    assert_eq!(rt.run_unconditional_completion_sweep(now).await, 0);
    rt.work
        .worker_liveness_run_stall_watchdog(rt.work_context().ports, now)
        .await;
    assert!(rt.work.is_task_awaiting_parent(session_id));
    assert_eq!(
        rt.store
            .get_task(task_id)
            .unwrap()
            .unwrap()
            .task_state
            .as_deref(),
        Some("running")
    );
    assert_eq!(effect_type_count(&rt, task_id, "prompt_session"), 0);
    assert_eq!(effect_type_count(&rt, task_id, "notify_parent"), 0);
    assert!(
        AskStore::get(rt.store.as_ref(), "acc_worker_wait")
            .unwrap()
            .unwrap()
            .blocking
    );
    let view = rt
        .work
        .task_with_awaiting(&rt.store.get_task(task_id).unwrap().unwrap());
    assert!(view.get("awaitingParent").is_some());
    let task = rt.store.get_task(task_id).unwrap().unwrap();
    let ask = AskStore::get(rt.store.as_ref(), "acc_worker_wait")
        .unwrap()
        .unwrap();
    assert!(
        !rt.work
            .parent_ask_blocks_display(&task, &ask, Some(CanonicalStatus::Active)),
        "a fresh active status overrides a stale idle candidate"
    );
    rt.work
        .candidacy
        .lock()
        .unwrap()
        .get_mut(session_id)
        .unwrap()
        .last_status = CanonicalStatus::Active;
    let view = rt
        .work
        .task_with_awaiting(&rt.store.get_task(task_id).unwrap().unwrap());
    assert!(
        view.get("awaitingParent").is_none(),
        "an active worker must not render as waiting on permission"
    );
}

#[tokio::test]
async fn tracked_active_broca_run_does_not_display_a_permission_wait_from_stale_candidacy() {
    let rt = runtime();
    let (task_id, session_id) = ("bg_active_permission_view", "ses_active_permission_view");
    seed_unconditional_completion_sweep_task_created_at(
        &rt, task_id, session_id, "running", 1_000, None, None, 1_000,
    );
    rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap().execute(
            "UPDATE manager_task SET substrate='broca',owner_provider_id='substrate:broca' WHERE background_task_id=?1", [task_id]).unwrap();
    rt.store
        .set_task_substrate_run_json(
            task_id,
            Some(r#"{"active_run_id":"run_live","latest_run_id":"run_live"}"#),
            1_001,
        )
        .unwrap();
    record_worker_permission_wait(&rt, task_id, session_id, 2_000);
    let mut candidate = SessionCandidacy::new(1_000, "prov".into(), None);
    candidate.last_status = CanonicalStatus::Idle;
    rt.work
        .candidacy
        .lock()
        .unwrap()
        .insert(session_id.into(), candidate);
    let task = rt.store.get_task(task_id).unwrap().unwrap();
    assert!(rt
        .work
        .task_with_awaiting(&task)
        .get("awaitingParent")
        .is_none());
    rt.store
        .set_task_substrate_run_json(task_id, Some(r#"{"latest_run_id":"run_live"}"#), 2_001)
        .unwrap();
    let ended = rt.store.get_task(task_id).unwrap().unwrap();
    assert!(rt
        .work
        .task_with_awaiting(&ended)
        .get("awaitingParent")
        .is_some());
    assert!(
        AskStore::get(rt.store.as_ref(), "acc_worker_wait")
            .unwrap()
            .unwrap()
            .blocking
    );
}

#[tokio::test]
async fn permission_wait_does_not_hide_declared_committed_completion_or_head_notice() {
    let rt = runtime();
    register_parent_heads(&rt);
    let (task_id, session_id, now) = (
        "bg_permission_delivery",
        "ses_permission_delivery",
        4_000_000,
    );
    let updated_at = now - UNCONDITIONAL_COMPLETION_SWEEP_STALE_MS - 1;
    seed_unconditional_completion_sweep_task(
        &rt,
        task_id,
        session_id,
        "running",
        updated_at,
        Some("ses_parent"),
        None,
    );
    let repo = rt.core_ctx.project_root.join("permission-delivery-repo");
    let base_sha = init_git_repo(&repo);
    std::fs::write(repo.join("work.rs"), "pub fn done() {}\n").unwrap();
    assert!(Command::new("git")
        .arg("-C")
        .arg(&repo)
        .args(["add", "work.rs"])
        .status()
        .unwrap()
        .success());
    assert!(Command::new("git")
        .arg("-C")
        .arg(&repo)
        .args(["commit", "-m", "mason: permission workaround"])
        .status()
        .unwrap()
        .success());
    let head_output = Command::new("git")
        .arg("-C")
        .arg(&repo)
        .args(["rev-parse", "HEAD"])
        .output()
        .unwrap();
    assert!(head_output.status.success());
    let head = String::from_utf8(head_output.stdout)
        .unwrap()
        .trim()
        .to_string();
    let recorded = rt.store.get_task(task_id).unwrap().unwrap();
    rt.store.set_worktree(task_id, &json!({"path":repo,"repoRoot":repo,"branch":"main","baseSha":base_sha,
            "projectId":"fixture-project","projectIdProvisional":false,"projectIdProvisionalSince":null}).to_string(), recorded.worktree_version, updated_at).unwrap();
    let conn = rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap();
    conn.execute("UPDATE manager_task SET substrate='broca',owner_provider_id='substrate:broca',substrate_run_json=?2 WHERE background_task_id=?1",
            rusqlite::params![task_id,json!({"latest_run_id":"continuing-run","plan":{"identity":"fixture","composition_digest":"fixture","send_id":"initial","baseline":{}}}).to_string()]).unwrap();
    record_worker_permission_wait(&rt, task_id, session_id, updated_at + 1);
    let declaration = format!("<alfonso_background_result>{{\"mutation_evidence\":[],\"confidence\":null,\"least_confident\":[],\"status\":\"completed\",\"changed_files\":[\"work.rs\"],\"commit_sha\":\"{head}\",\"verified\":[],\"notes\":[]}}</alfonso_background_result>");
    rt.work
        .unconditional_completion_sweep_transcripts
        .lock()
        .unwrap()
        .insert(
            session_id.into(),
            vec![unconditional_sweep_message(
                &declaration,
                updated_at + 10,
                true,
            )],
        );
    assert_eq!(rt.run_unconditional_completion_sweep(now).await, 1);
    let terminal = rt.store.get_task(task_id).unwrap().unwrap();
    assert_eq!(terminal.task_state.as_deref(), Some("completed"));
    let delivery = rt
        .store
        .get_result(task_id)
        .unwrap()
        .expect("declared delivery");
    assert_eq!(
        crate::delivery::work_surface_delivery_header(delivery.result_text.as_deref())["sha"],
        head
    );
    let (_, notify_id) = run_scoped_finalization_ids(&terminal);
    let notification = completion_notice(&rt, &notify_id)
        .unwrap()
        .expect("durable completion notice for head");
    assert_eq!(notification.target_session.as_deref(), Some("ses_parent"));
    let permission = AskStore::get(rt.store.as_ref(), "acc_worker_wait")
        .unwrap()
        .unwrap();
    assert!(permission.answered_at.is_none() && permission.answer.is_none());
    assert!(rt
        .store
        .tool_permission_notice("acc_worker_wait", "withdrawn")
        .unwrap()
        .is_none());
}

#[test]
fn permission_wait_releases_on_later_commit_but_prose_wait_does_not() {
    let (rt, repo) = completed_undeclared_task_fixture("bg_permission_commit_progress");
    let task_id = "bg_permission_commit_progress";
    let session = "ses_bg_permission_commit_progress";
    record_worker_permission_wait(&rt, task_id, session, 2);
    // A held row without the checkout would keep the permission wait. The
    // current row has the checkout, whose post-ask commit releases it.
    let mut held = rt.store.get_task(task_id).unwrap().unwrap();
    held.worktree_json = None;
    assert!(
        !rt.work.is_task_awaiting_parent_for(&held),
        "a post-ask commit proves the worker continued"
    );
    let permission = AskStore::get(rt.store.as_ref(), "acc_worker_wait")
        .unwrap()
        .unwrap();
    assert!(
        !permission.blocking
            && permission.canceled_at.is_none()
            && permission.answered_at.is_none()
    );
    record_worker_parent_wait_ask(&rt, task_id, session, "ask_still_waiting", 2);
    assert!(
        rt.work.is_task_awaiting_parent(session),
        "commits must not bypass a prose ask"
    );
    let task = rt.store.get_task(task_id).unwrap().unwrap();
    assert!(rt.work.is_task_awaiting_parent_for(&task));
    let _ = std::fs::remove_dir_all(repo);
}

async fn assert_earlier_commit_preserves_parked_permission(task_id: &str, ask_offset_ms: i64) {
    const COMMIT_AT_MS: i64 = 1_700_000_000_000;
    let (rt, repo) = completed_undeclared_task_fixture(task_id);
    let session_id = format!("ses_{task_id}");
    // Pin the repository's real Git timestamp, not a mocked observation of it.
    let timestamp = "@1700000000 +0000";
    assert!(Command::new("git")
        .arg("-C")
        .arg(&repo)
        .args(["commit", "--amend", "--no-edit", "--date", timestamp])
        .env("GIT_AUTHOR_DATE", timestamp)
        .env("GIT_COMMITTER_DATE", timestamp)
        .status()
        .unwrap()
        .success());
    let committed_at = Command::new("git")
        .arg("-C")
        .arg(&repo)
        .args(["log", "-1", "--format=%ct"])
        .output()
        .unwrap();
    assert!(committed_at.status.success());
    assert_eq!(
        String::from_utf8(committed_at.stdout).unwrap().trim(),
        "1700000000"
    );
    let task = rt.store.get_task(task_id).unwrap().unwrap();
    let worktree = parse_worktree(&task).unwrap();
    let observation =
        completed_undeclared_worktree_observation(&worktree).expect("real commit evidence");
    assert_eq!(observation.tip_commit_at_ms, COMMIT_AT_MS);
    assert!(observation.clean && observation.commits_in_range > 0);
    assert_ne!(observation.tip_sha, worktree.base_sha);
    rt.store.set_task_substrate_run_json(task_id, Some(r#"{"active_run_id":"parked-permission-run","latest_run_id":"parked-permission-run"}"#), 1).unwrap();
    let asked_at = COMMIT_AT_MS + ask_offset_ms;
    record_worker_permission_wait(&rt, task_id, &session_id, asked_at);
    let ended_at = asked_at + 10;
    let now = ended_at + COMMITTED_IDLE_FINALIZE_ESCALATION_MS + WORKER_POST_PROMPT_QUIET_MS;
    rt.work
        .unconditional_completion_sweep_transcripts
        .lock()
        .unwrap()
        .insert(
            session_id.clone(),
            vec![unconditional_sweep_message(
                "Committed the earlier edit; now waiting for mandatory permission acc_worker_wait.",
                ended_at,
                true,
            )],
        );
    let mut candidate = SessionCandidacy::new(1, "prov".into(), None);
    candidate.last_status = CanonicalStatus::Idle;
    candidate.awaiting_parent = true;
    candidate.soft_gate_since = Some(ended_at);
    rt.work
        .candidacy
        .lock()
        .unwrap()
        .insert(session_id.clone(), candidate);
    *rt.work.dispatch_outcome_override.lock().unwrap() = Some(DispatchOutcome::Result {
        result_json: "{}".into(),
    });

    assert!(
        rt.work.is_task_awaiting_parent(&session_id),
        "a commit at or before the ask cannot release its wait"
    );
    assert_eq!(rt.run_unconditional_completion_sweep(now).await, 0);
    rt.work
        .worker_liveness_run_stall_watchdog(rt.work_context().ports, now)
        .await;

    let permission = AskStore::get(rt.store.as_ref(), "acc_worker_wait")
        .unwrap()
        .unwrap();
    assert!(
        permission.blocking && permission.answered_at.is_none() && permission.canceled_at.is_none()
    );
    assert_eq!(
        rt.store
            .get_task(task_id)
            .unwrap()
            .unwrap()
            .task_state
            .as_deref(),
        Some("running")
    );
    assert!(rt.store.get_result(task_id).unwrap().is_none());
    assert_eq!(effect_type_count(&rt, task_id, "prompt_session"), 0);
    assert_eq!(effect_type_count(&rt, task_id, "abort_session"), 0);
    assert_eq!(effect_type_count(&rt, task_id, "notify_parent"), 0);
    assert_eq!(rt.work.scripted_dispatch_calls.load(Ordering::SeqCst), 0);
    let current = rt.store.get_task(task_id).unwrap().unwrap();
    assert_eq!(
        committed_idle_finalize_state(current.progress_json.as_deref()).nudged_at,
        None
    );
    assert_eq!(
        undeclared_idle_finalize_state(current.progress_json.as_deref()).nudge_count,
        0
    );
    assert!(rt
        .work
        .task_with_awaiting(&current)
        .get("awaitingParent")
        .is_some());
    assert!(
        rt.work
            .candidacy
            .lock()
            .unwrap()
            .get(&session_id)
            .unwrap()
            .awaiting_parent
    );
    let _ = std::fs::remove_dir_all(repo);
}

#[tokio::test]
async fn permission_wait_after_earlier_commit_keeps_parked_worker_protected() {
    assert_earlier_commit_preserves_parked_permission("bg_permission_earlier_commit", 2_000).await;
}

#[tokio::test]
async fn permission_wait_same_second_commit_keeps_parked_worker_protected() {
    // Git records whole seconds. Neither an equal timestamp nor a request
    // later within that second proves that the commit followed the request.
    for offset in [0, 500, 999] {
        assert_earlier_commit_preserves_parked_permission(
            &format!("bg_permission_same_second_{offset}"),
            offset,
        )
        .await;
    }
}

// A finished run starts a background read of its result (speed samples), which needs
// the async runtime that production's subscription hub always runs in.
#[tokio::test]
async fn permission_wait_newer_run_control_frame_releases_without_an_active_poll() {
    let rt = runtime();
    let (task_id, session_id) = ("bg_permission_control_run", "ses_permission_control_run");
    seed_unconditional_completion_sweep_task_created_at(
        &rt, task_id, session_id, "running", 1_000, None, None, 1_000,
    );
    rt.store.set_task_substrate_run_json(task_id, Some(r#"{"active_run_id":"permission-original-run","latest_run_id":"permission-original-run","run_sends":{"previous-run":{"send_id":"previous-send","request":{}}}}"#), 1_000).unwrap();
    record_worker_permission_wait(&rt, task_id, session_id, 2_000);
    for run_id in [
        "previous-run",
        "permission-original-run",
        "newer-completed-run",
    ] {
        let frame = serde_json::to_vec(
            &json!({"kind":"control","cursor":{"wal_seq":9,"sub_index":0},
                "unit":{"type":"run_finished","run_id":run_id,"reason":"completed"}}),
        )
        .unwrap();
        let event = crate::llm_runner_consumer::parse_subscription_event(session_id, &frame, false)
            .unwrap();
        crate::subscription_hub::observe_subscription_run(rt.as_ref(), session_id, &event);
        assert_eq!(
            AskStore::get(rt.store.as_ref(), "acc_worker_wait")
                .unwrap()
                .unwrap()
                .blocking,
            run_id != "newer-completed-run",
            "{run_id}"
        );
    }
    let ask = AskStore::get(rt.store.as_ref(), "acc_worker_wait")
        .unwrap()
        .unwrap();
    assert!(!ask.blocking && ask.answered_at.is_none() && ask.canceled_at.is_none());
    assert!(!rt.work.is_task_awaiting_parent(session_id));
}

#[tokio::test]
async fn open_parent_ask_suppresses_committed_idle_and_contract_prompt_delivery() {
    let rt = runtime();
    let task_id = "bg_committed_open_ask";
    let session_id = "ses_committed_open_ask";
    seed_unconditional_completion_sweep_task_created_at(
        &rt, task_id, session_id, "running", 1_000, None, None, 1_000,
    );
    record_worker_parent_wait_ask(&rt, task_id, session_id, "ask_commit_wait", 2_000);
    *rt.work.dispatch_outcome_override.lock().unwrap() = Some(DispatchOutcome::Result {
        result_json: "{}".into(),
    });
    assert!(
        !rt.work
            .issue_committed_idle_finalize_nudge(
                rt.work_context().ports,
                task_id,
                session_id,
                "prov",
                6_000_000,
                AssistantCheckpoint::default()
            )
            .await
    );
    assert!(
        !rt.work
            .send_worker_prompt(
                rt.work_context().ports,
                session_id,
                "prov",
                "contract reminder",
                "contract-nudge"
            )
            .await
    );
    assert_eq!(effect_type_count(&rt, task_id, "prompt_session"), 0);
    let task = rt.store.get_task(task_id).unwrap().unwrap();
    assert_eq!(
        committed_idle_finalize_state(task.progress_json.as_deref()).nudged_at,
        None
    );
}

#[tokio::test]
async fn contract_nudge_open_parent_ask_defers_due_ladder_and_shared_dispatch() {
    let rt = runtime();
    let task_id = "bg_due_contract_parent_ask";
    let session_id = "ses_due_contract_parent_ask";
    seed_contract_stall_worker(&rt, task_id, session_id);
    let last_nudge = 3_000;
    let due = last_nudge + crate::finalization_contract::CONTRACT_NUDGE_INTERVAL_MS + 1;
    rt.work
        .candidacy
        .lock()
        .unwrap()
        .get_mut(session_id)
        .unwrap()
        .contract_nudge_attempts = 1;
    record_worker_parent_wait_ask(&rt, task_id, session_id, "ask_due_contract", 4_000);

    drive_missing_contract_turn(&rt, session_id, due).await;
    // The ladder's earlier ask check must not be the shared sender's only defense.
    // Exercise dispatch from a caller carrying an already-selected reminder as well.
    let sent = rt
        .work
        .send_worker_prompt_with_effect_id(
            rt.work_context().ports,
            session_id,
            "prov-unconditional-sweep",
            "contract reminder",
            "contract-nudge-preselected-parent-ask".into(),
        )
        .await;
    let finalized = rt
        .work
        .issue_committed_idle_finalize_nudge(
            rt.work_context().ports,
            task_id,
            session_id,
            "prov-unconditional-sweep",
            due,
            AssistantCheckpoint::baseline(last_nudge, None, None),
        )
        .await;
    assert_eq!(
        effect_type_count(&rt, task_id, "prompt_session"),
        0,
        "an open parent ask must fence even a preselected reminder at shared dispatch"
    );
    assert_eq!(
        rt.work.scripted_dispatch_calls.load(Ordering::SeqCst),
        0,
        "neither the contract nor committed-idle reminder may reach the executor"
    );
    assert!(!sent && !finalized);
    {
        let map = rt.work.candidacy.lock().unwrap();
        let c = map.get(session_id).unwrap();
        assert_eq!(c.contract_nudge_attempts, 1);
        assert_eq!(c.contract_last_nudge_ms, Some(last_nudge));
    }
    let task = rt.store.get_task(task_id).unwrap().unwrap();
    assert_eq!(task.task_state.as_deref(), Some("running"));
    assert_eq!(
        committed_idle_finalize_state(task.progress_json.as_deref()).nudged_at,
        None
    );

    // With only the durable ask resolved, the same due ladder must really send.
    AskStore::persist_answer(
        rt.store.as_ref(),
        "ask_due_contract",
        "Approve continuation",
        due,
    )
    .unwrap();
    drive_missing_contract_turn(&rt, session_id, due + 1).await;
    assert_eq!(effect_type_count(&rt, task_id, "prompt_session"), 1);
    assert_eq!(rt.work.scripted_dispatch_calls.load(Ordering::SeqCst), 1);
    let map = rt.work.candidacy.lock().unwrap();
    let c = map.get(session_id).unwrap();
    assert_eq!(c.contract_nudge_attempts, 2);
    assert_eq!(c.contract_last_nudge_ms, Some(due + 1));
}

#[tokio::test]
async fn contract_nudge_runner_journal_queue_and_held_send_defers_due_ladder() {
    for queue in ["queued_send_ids", "queued_submission_ids", "held_sends"] {
        let rt = runtime();
        let task_id = "bg_due_contract_runner_queue";
        let session_id = "ses_due_contract_runner_queue";
        seed_contract_stall_worker(&rt, task_id, session_id);
        let last_nudge = 3_000;
        let due = last_nudge + crate::finalization_contract::CONTRACT_NUDGE_INTERVAL_MS + 1;
        rt.work
            .candidacy
            .lock()
            .unwrap()
            .get_mut(session_id)
            .unwrap()
            .contract_nudge_attempts = 1;
        let journal = if queue == "held_sends" {
            json!({"held_sends": [{"effect_id": "parent-steer", "payload": {}}]})
        } else {
            json!({(queue): ["parent-steer"]})
        };
        rt.store
            .set_task_substrate_run_json(task_id, Some(&journal.to_string()), 4_000)
            .unwrap();
        assert!(
            !rt.store
                .has_unsettled_intent_for_target(session_id, "prompt_session")
                .unwrap(),
            "the runner journal must independently fence sends after effect settlement"
        );
        assert!(AskStore::get_active_for_task(rt.store.as_ref(), task_id)
            .unwrap()
            .is_none());

        drive_missing_contract_turn(&rt, session_id, due).await;
        assert_eq!(
            effect_type_count(&rt, task_id, "prompt_session"),
            0,
            "{queue}"
        );
        assert_eq!(
            rt.work.scripted_dispatch_calls.load(Ordering::SeqCst),
            0,
            "{queue}"
        );
        assert!(
            rt.work.prompt_intent_pending_or_unreadable(session_id),
            "{queue}"
        );
        {
            let map = rt.work.candidacy.lock().unwrap();
            let c = map.get(session_id).unwrap();
            assert_eq!(c.contract_nudge_attempts, 1, "{queue}");
            assert_eq!(c.contract_last_nudge_ms, Some(last_nudge), "{queue}");
        }

        // Drain only the journal; a due reminder must no longer be suppressed.
        rt.store
            .set_task_substrate_run_json(task_id, Some("{}"), due)
            .unwrap();
        assert!(
            !rt.work.prompt_intent_pending_or_unreadable(session_id),
            "{queue}"
        );
        drive_missing_contract_turn(&rt, session_id, due + 1).await;
        assert_eq!(
            effect_type_count(&rt, task_id, "prompt_session"),
            1,
            "{queue}"
        );
        assert_eq!(
            rt.work.scripted_dispatch_calls.load(Ordering::SeqCst),
            1,
            "{queue}"
        );
        let map = rt.work.candidacy.lock().unwrap();
        let c = map.get(session_id).unwrap();
        assert_eq!(c.contract_nudge_attempts, 2, "{queue}");
        assert_eq!(c.contract_last_nudge_ms, Some(due + 1), "{queue}");
    }
}

#[tokio::test]
async fn exhausted_missing_contract_parks_parent_ask_and_preserves_dirty_work() {
    let rt = runtime();
    let task_id = "bg_contract_park";
    let session_id = "ses_contract_park";
    seed_contract_stall_worker(&rt, task_id, session_id);
    let repo = rt.core_ctx.project_root.join("contract-park-worktree");
    let base_sha = init_git_repo(&repo);
    std::fs::write(repo.join("README.md"), "held uncommitted work\n").unwrap();
    let task = rt.store.get_task(task_id).unwrap().unwrap();
    rt.store
        .set_worktree(
            task_id,
            &{
                let raw = &json!({
                    "path": repo, "branch": "held-branch", "baseSha": base_sha, "repoRoot": repo,
                })
                .to_string();
                let mut worktree: serde_json::Value = serde_json::from_str(raw).unwrap();
                let object = worktree.as_object_mut().unwrap();
                object
                    .entry("projectId")
                    .or_insert(serde_json::json!("fixture-project"));
                object
                    .entry("projectIdProvisional")
                    .or_insert(serde_json::json!(false));
                object
                    .entry("projectIdProvisionalSince")
                    .or_insert(serde_json::Value::Null);
                worktree.to_string()
            },
            task.worktree_version,
            2_000,
        )
        .unwrap();
    for now in [100_000, 200_000, 300_000] {
        drive_missing_contract_turn(&rt, session_id, now).await;
        assert_eq!(
            rt.store
                .get_task(task_id)
                .unwrap()
                .unwrap()
                .task_state
                .as_deref(),
            Some("running")
        );
    }
    let ask = AskStore::get_active_for_task(rt.store.as_ref(), task_id)
        .unwrap()
        .expect("exhaustion must park a durable blocking ask, not cancel");
    assert!(ask.blocking);
    assert!(ask
        .question
        .contains("Completion is stalled after repeated finalization nudges"));
    assert!(ask.context.as_deref().unwrap().contains("missing_contract"));
    assert_eq!(
        AskStore::list_pending_parent_asks_for_task(rt.store.as_ref(), task_id)
            .unwrap()
            .len(),
        1
    );
    assert_eq!(effect_type_count(&rt, task_id, "abort_session"), 0);
    assert_eq!(
        std::fs::read_to_string(repo.join("README.md")).unwrap(),
        "held uncommitted work\n"
    );
    assert!(
        !crate::worktree::read_worktree_dirty_status(repo.to_str().unwrap())
            .unwrap()
            .is_empty()
    );
    // Normal answer delivery can resume this same task; no terminal revival is needed.
    AskStore::persist_answer(
        rt.store.as_ref(),
        &ask.request_id,
        "Approve continuation",
        400_000,
    )
    .unwrap();
    assert!(AskStore::get_active_for_task(rt.store.as_ref(), task_id)
        .unwrap()
        .is_none());
    assert_eq!(
        rt.work
            .candidacy
            .lock()
            .unwrap()
            .get(session_id)
            .unwrap()
            .contract_nudge_attempts,
        0
    );
}

#[tokio::test]
async fn repeated_missing_contract_under_open_parent_hold_never_cancels_or_renudges() {
    let rt = runtime();
    let task_id = "bg_contract_hold_open";
    let session_id = "ses_contract_hold_open";
    seed_contract_stall_worker(&rt, task_id, session_id);
    record_worker_parent_wait_ask(&rt, task_id, session_id, "ask_hold_open", 4_000);
    for now in [100_000, 200_000, 300_000] {
        drive_missing_contract_turn(&rt, session_id, now).await;
    }
    assert_eq!(
        rt.store
            .get_task(task_id)
            .unwrap()
            .unwrap()
            .task_state
            .as_deref(),
        Some("running")
    );
    assert_eq!(
        AskStore::get_active_for_task(rt.store.as_ref(), task_id)
            .unwrap()
            .unwrap()
            .request_id,
        "ask_hold_open"
    );
    assert_eq!(effect_type_count(&rt, task_id, "prompt_session"), 0);
    assert_eq!(effect_type_count(&rt, task_id, "abort_session"), 0);
}

/// Keep an undelivered background research request on the worker's session, the way
/// `end_turn: "background"` leaves it: the answer has not reached the worker yet.
fn hold_undelivered_research_request(rt: &ManagerRuntime, session_id: &str, request_id: &str) {
    crate::sidekick_test_fixtures::seed_sidekick_item(&rt.store, request_id, session_id, now_ms());
    crate::sidekick_test_fixtures::finish_sidekick_item(
        &rt.store,
        request_id,
        "research answer",
        now_ms(),
    );
}

#[tokio::test]
async fn a_worker_waiting_on_its_background_research_is_never_nudged_or_escalated() {
    let rt = runtime();
    let task_id = "bg_contract_research_wait";
    let session_id = "ses_contract_research_wait";
    seed_unconditional_completion_sweep_task_created_at(
        &rt,
        task_id,
        session_id,
        "running",
        1_000,
        Some("ses_parent"),
        None,
        1_000,
    );
    let mut c = SessionCandidacy::new(1_000, "prov-unconditional-sweep".into(), None);
    c.last_status = CanonicalStatus::Idle;
    c.soft_gate_since = Some(2_000);
    c.soft_gate_reason = Some("contract:missing_contract".into());
    // Two of the three nudges are spent; a full budget must not be reached either.
    c.contract_nudge_attempts = 2;
    c.contract_last_nudge_ms = Some(3_000);
    rt.work
        .insert_candidacy(rt.work_context().ports, session_id.into(), c);
    *rt.work.dispatch_outcome_override.lock().unwrap() = Some(DispatchOutcome::Result {
        result_json: "{}".into(),
    });
    hold_undelivered_research_request(&rt, session_id, "sk_worker_waiting");

    for turn in [100_000, 200_000, 300_000, 400_000] {
        drive_missing_contract_turn(&rt, session_id, turn).await;
    }
    assert_eq!(prompt_or_notice_count(&rt, "contract-nudge-").unwrap(), 0);
    assert!(
        AskStore::get_active_for_task(rt.store.as_ref(), task_id)
            .unwrap()
            .is_none(),
        "no stall ask while the worker waits on research its notice will resume"
    );
    {
        let map = rt.work.candidacy.lock().unwrap();
        let c = map.get(session_id).unwrap();
        assert_eq!(
            c.contract_nudge_attempts, 2,
            "the waiting turns spend no nudge budget"
        );
        assert_eq!(c.contract_last_nudge_ms, Some(3_000));
        assert!(!c.awaiting_parent);
    }
    let fresh = rt.store.get_task(task_id).unwrap().unwrap();
    assert_eq!(fresh.task_state.as_deref(), Some("running"));
    assert_eq!(
        undeclared_idle_finalize_state(fresh.progress_json.as_deref()).nudge_count,
        0,
        "the undeclared-idle reminder is held too"
    );
    assert!(
        !rt.work
            .maybe_nudge_undeclared_idle(
                rt.work_context().ports,
                &fresh,
                session_id,
                &[unconditional_sweep_message(
                    "Worker remains open.",
                    400_000,
                    true
                )],
                400_000,
                false,
            )
            .await
    );
    assert_eq!(effect_type_count(&rt, task_id, "prompt_session"), 0);
    assert_eq!(
        undeclared_idle_finalize_state(
            rt.store
                .get_task(task_id)
                .unwrap()
                .unwrap()
                .progress_json
                .as_deref()
        )
        .nudge_count,
        0
    );
}

#[tokio::test]
async fn a_worker_is_nudged_again_once_its_research_notice_is_delivered() {
    let rt = runtime();
    let task_id = "bg_contract_research_delivered";
    let session_id = "ses_contract_research_delivered";
    seed_contract_stall_worker(&rt, task_id, session_id);
    hold_undelivered_research_request(&rt, session_id, "sk_worker_delivered");

    drive_missing_contract_turn(&rt, session_id, 100_000).await;
    assert_eq!(prompt_or_notice_count(&rt, "contract-nudge-").unwrap(), 0);
    assert!(AskStore::get_active_for_task(rt.store.as_ref(), task_id)
        .unwrap()
        .is_none());

    // The notice reaching the worker starts its next turn; if that turn still ends
    // without a declaration, the exhausted ladder escalates as it always has.
    assert!(
        rt.store
            .read_sidekick_item("sk_worker_delivered", session_id, Some(now_ms()))
            .unwrap()
            .1
    );
    drive_missing_contract_turn(&rt, session_id, 200_000).await;
    let ask = AskStore::get_active_for_task(rt.store.as_ref(), task_id)
        .unwrap()
        .expect("a delivered notice no longer stands the escalation down");
    assert!(ask
        .question
        .contains("Completion is stalled after repeated finalization nudges"));
}

#[tokio::test]
async fn pending_parent_steer_precedes_exhausted_missing_contract_escalation() {
    for queue in [
        None,
        Some("queued_send_ids"),
        Some("queued_submission_ids"),
        Some("held_sends"),
    ] {
        let rt = runtime();
        let task_id = "bg_contract_pending_steer";
        let session_id = "ses_contract_pending_steer";
        seed_contract_stall_worker(&rt, task_id, session_id);
        if let Some(queue) = queue {
            // Even an older completed receipt cannot hide an undrained runner queue.
            let queued = if queue == "held_sends" {
                json!({"held_sends": [{"effect_id": "parent-steer", "payload": {}}]})
            } else {
                json!({(queue): ["parent-steer"]})
            };
            rt.store
                .set_task_substrate_run_json(task_id, Some(&queued.to_string()), 4_000)
                .unwrap();
        } else {
            rt.store
                .record_intent(
                    &RecordIntentInput {
                        effect_id: "parent-steer".into(),
                        task_id: Some(task_id.into()),
                        effect_type: "prompt_session".into(),
                        target_session: Some(session_id.into()),
                        owner_provider: "prov-unconditional-sweep".into(),
                        intent_epoch: 0,
                        transport: Some("in_process".into()),
                        payload_json: "{}".into(),
                        reconcile_deadline: None,
                    },
                    4_000,
                )
                .unwrap();
        }
        for now in [100_000, 200_000, 300_000] {
            drive_missing_contract_turn(&rt, session_id, now).await;
        }
        assert_eq!(
            rt.store
                .get_task(task_id)
                .unwrap()
                .unwrap()
                .task_state
                .as_deref(),
            Some("running")
        );
        assert!(AskStore::get_active_for_task(rt.store.as_ref(), task_id)
            .unwrap()
            .is_none());
        assert_eq!(prompt_or_notice_count(&rt, "contract-nudge-").unwrap(), 0);
        assert_eq!(effect_type_count(&rt, task_id, "abort_session"), 0);
    }
}

#[tokio::test]
async fn parent_prompt_after_last_nudge_resets_exhausted_missing_contract_budget() {
    let rt = runtime();
    let task_id = "bg_contract_delivered_steer";
    let session_id = "ses_contract_delivered_steer";
    seed_contract_stall_worker(&rt, task_id, session_id);
    rt.work.arm_revival_generation_check(
        task_id,
        "parent-prompt".into(),
        AssistantCheckpoint::baseline(3_000, None, None),
        4_000,
    );
    drive_missing_contract_turn(&rt, session_id, 100_000).await;
    assert_eq!(
        rt.store
            .get_task(task_id)
            .unwrap()
            .unwrap()
            .task_state
            .as_deref(),
        Some("running")
    );
    assert!(AskStore::get_active_for_task(rt.store.as_ref(), task_id)
        .unwrap()
        .is_none());
    assert_eq!(effect_type_count(&rt, task_id, "prompt_session"), 0);
    let map = rt.work.candidacy.lock().unwrap();
    let c = map.get(session_id).unwrap();
    assert_eq!(c.contract_nudge_attempts, 0);
    assert_eq!(c.contract_last_nudge_ms, Some(4_000));
    drop(map);
    for now in [200_000, 300_000, 400_000, 500_000] {
        drive_missing_contract_turn(&rt, session_id, now).await;
        assert_eq!(
            rt.store
                .get_task(task_id)
                .unwrap()
                .unwrap()
                .task_state
                .as_deref(),
            Some("running")
        );
    }
    assert!(AskStore::get_active_for_task(rt.store.as_ref(), task_id)
        .unwrap()
        .is_some());
    assert_eq!(effect_type_count(&rt, task_id, "abort_session"), 0);
}

#[tokio::test]
async fn prior_run_parent_prompt_does_not_hide_current_missing_contract_stall() {
    let rt = runtime();
    let task_id = "bg_contract_prior_steer";
    let session_id = "ses_contract_prior_steer";
    seed_contract_stall_worker(&rt, task_id, session_id);
    rt.work.arm_revival_generation_check(
        task_id,
        "prior-parent-prompt".into(),
        AssistantCheckpoint::baseline(998, None, None),
        999,
    );
    drive_missing_contract_turn(&rt, session_id, 100_000).await;
    assert!(AskStore::get_active_for_task(rt.store.as_ref(), task_id)
        .unwrap()
        .is_some());
    assert_eq!(
        rt.store
            .get_task(task_id)
            .unwrap()
            .unwrap()
            .task_state
            .as_deref(),
        Some("running")
    );
}

#[tokio::test]
async fn empty_changed_files_refuses_real_tracked_diff_and_names_the_path() {
    let rt = runtime();
    let repo = rt
        .core_ctx
        .project_root
        .join("empty-files-real-diff-worktree");
    let base = init_git_repo(&repo);
    let changed_path = "src/real.rs";
    std::fs::create_dir_all(repo.join("src")).unwrap();
    std::fs::write(repo.join(changed_path), "pub fn real_change() {}\n").unwrap();
    for args in [
        vec!["add", changed_path],
        vec![
            "-c",
            "user.email=t@t.t",
            "-c",
            "user.name=t",
            "commit",
            "-q",
            "-m",
            "tracked source change",
        ],
    ] {
        let output = Command::new("git")
            .arg("-C")
            .arg(&repo)
            .args(&args)
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "git {args:?}: {}",
            String::from_utf8_lossy(&output.stderr)
        );
    }
    let output = Command::new("git")
        .arg("-C")
        .arg(&repo)
        .args(["rev-parse", "HEAD"])
        .output()
        .unwrap();
    assert!(output.status.success());
    let head = String::from_utf8(output.stdout).unwrap().trim().to_string();
    let branch_output = Command::new("git")
        .arg("-C")
        .arg(&repo)
        .args(["branch", "--show-current"])
        .output()
        .unwrap();
    assert!(branch_output.status.success());
    let branch = String::from_utf8(branch_output.stdout)
        .unwrap()
        .trim()
        .to_string();
    seed_probe_worker(
            &rt,
            "bg_empty_files_real_diff",
            "ses_empty_files_real_diff",
            "mason",
            Some(json!({ "path": repo.to_string_lossy(), "branch": branch, "baseSha": base, "repoRoot": repo.to_string_lossy() }).to_string()),
            1_000,
        );
    let declaration = format!(
        r#"<alfonso_background_result>{{"mutation_evidence":[],"confidence":null,"least_confident":[],"status":"completed","commit_sha":"{head}","changed_files":[],"verified":[],"notes":[]}}</alfonso_background_result>"#
    );
    let mut message = assistant_message(&declaration);
    message.parts.push(CanonicalPart::TurnEnd {
        stop_reason: StopReason::Stop,
    });
    message.created_at = 2_000;
    let ContractCheck::Failed {
        kind,
        refusal,
        nudge_text,
        ..
    } = rt
        .work
        .check_finalization_contract(
            rt.work_context().ports,
            "ses_empty_files_real_diff",
            &[message],
        )
        .await
    else {
        panic!("a real tracked tree diff must refuse an empty changed_files declaration");
    };
    assert_eq!(kind, "committed_changes_missing_changed_files");
    assert!(refusal.contains(changed_path), "{refusal}");
    assert!(nudge_text.contains(changed_path), "{nudge_text}");
    let _ = std::fs::remove_dir_all(repo);
}

fn declared_uncommitted_fixture(task_id: &str) -> (Arc<ManagerRuntime>, PathBuf, String) {
    let rt = runtime();
    register_parent_heads(&rt);
    let session = format!("ses_{task_id}");
    let repo = rt
        .core_ctx
        .project_root
        .join("uncommitted-contract-worktree");
    let base_sha = init_git_repo(&repo);
    std::fs::write(repo.join("README.md"), "work awaiting a commit\n").unwrap();
    seed_probe_worker(
        &rt,
        task_id,
        &session,
        "mason",
        Some(
            json!({
                "path": repo, "branch": "main", "baseSha": base_sha, "repoRoot": repo,
            })
            .to_string(),
        ),
        1_000,
    );
    rusqlite::Connection::open(&rt.core_ctx.sqlite_path)
        .unwrap()
        .execute(
            "UPDATE manager_task SET substrate='broca' WHERE background_task_id=?1",
            [task_id],
        )
        .unwrap();
    rt.work
        .candidacy
        .lock()
        .unwrap()
        .get_mut(&session)
        .unwrap()
        .last_status = CanonicalStatus::Idle;
    *rt.work.dispatch_outcome_override.lock().unwrap() = Some(DispatchOutcome::Result {
        result_json: "{}".into(),
    });
    *rt.work.llm_runner_status_override.lock().unwrap() = Some(
        crate::llm_runner_consumer::decode_run_status_reply_for_test(json!({
            "state": "completed", "run_id": "run-uncommitted",
        })),
    );
    set_uncommitted_contract_report(&rt, &session, None);
    let transcripts = rt.work.unconditional_completion_sweep_transcripts.clone();
    let read_session = session.clone();
    let runner =
        crate::runtime_tests::runner::llm_runner_consumer_ephemeral_route::ScriptedBroca::new(
            Arc::new(move |_, request| {
                let transcripts = transcripts.clone();
                let session = read_session.clone();
                Box::pin(async move {
                    assert_eq!(request["method"], "session.read");
                    let message = transcripts.lock().unwrap()[&session][0].clone();
                    let CanonicalPart::Text { text } = &message.parts[0] else {
                        panic!("report must be text")
                    };
                    Ok(
                        json!({"history_version":1,"incarnation":"uncommitted-contract","messages":[{
                    "ordinal":1,"mid":"report","created_at_ms":message.created_at,"message":{"role":"assistant","content":[
                        {"type":"text","text":text},{"type":"turn_end","stop_reason":"stop"}
                    ]}
                }],"lineage_state":{"state":"completed"}}),
                    )
                })
            }),
        );
    rt.work.set_llm_runner_consumer_for_test(runner.consumer());
    (rt, repo, session)
}

fn set_uncommitted_contract_report(rt: &ManagerRuntime, session: &str, sha: Option<&str>) {
    let declaration = json!({
        "status": "completed", "changed_files": ["README.md"], "commit_sha": sha.unwrap_or(""),
        "verified": [], "notes": [], "confidence": null, "least_confident": [], "mutation_evidence": [],
    });
    let text = format!("<alfonso_background_result>{declaration}</alfonso_background_result>");
    let message =
        unconditional_sweep_message(&text, now_ms() - WORKER_POST_PROMPT_QUIET_MS - 1_000, true);
    rt.work
        .unconditional_completion_sweep_transcripts
        .lock()
        .unwrap()
        .insert(session.into(), vec![message]);
}

async fn gate_uncommitted_contract(rt: &Arc<ManagerRuntime>, session: &str) {
    let result = rt
        .work
        .run_gate_eval(
            rt.work_context().ports,
            session,
            "prov-probe",
            CandidateReason::Idle,
        )
        .await
        .unwrap()
        .unwrap();
    assert!(!result.completed && !result.blocked);
    let task = rt.store.get_task_by_session(session).unwrap().unwrap();
    assert_eq!(
        task.task_state.as_deref(),
        Some("running"),
        "a repairable contract refusal must not terminalize: {:?}",
        task.terminal_reason
    );
    let map = rt.work.candidacy.lock().unwrap();
    assert_eq!(
        map[session].soft_gate_reason.as_deref(),
        Some("contract:declared_uncommitted")
    );
}

#[test]
fn empty_commit_contract_git_probe_yields_to_the_blocking_pool() {
    let executor = tokio::runtime::Builder::new_current_thread()
        .max_blocking_threads(1)
        .enable_all()
        .build()
        .unwrap();
    executor.block_on(async {
        let (rt, _repo, session) = declared_uncommitted_fixture("bg_ignore_probe_blocking");
        let task = rt.store.get_task_by_session(&session).unwrap().unwrap();
        let worktree = parse_worktree(&task).unwrap();
        let parsed = crate::finalization_contract::MasonResult {
            status: "completed".into(),
            changed_files: vec!["README.md".into()],
            commit_sha: None,
            mutation_evidence: None,
            confidence: None,
            least_confident: None,
            repair: None,
        };
        let observation = crate::finalization_contract::WorktreeObservation {
            dirty_status: Some(" M README.md".into()),
            head_sha: None,
            tracked_tree_paths: None,
            directory_missing: false,
        };
        let (started, started_rx) = tokio::sync::oneshot::channel();
        let (release, release_rx) = std::sync::mpsc::channel();
        let busy = tokio::task::spawn_blocking(move || {
            started.send(()).unwrap();
            release_rx.recv_timeout(Duration::from_secs(10)).unwrap();
        });
        started_rx.await.unwrap();
        let mut decision = Box::pin(empty_commit_sha_contract_decision(
            Some(&parsed),
            Some(&worktree),
            &observation,
        ));
        // With the only blocking thread occupied, an ignore probe must queue and yield.
        // A synchronous git wait on the executor would finish this poll instead.
        std::future::poll_fn(|cx| {
            assert!(std::future::Future::poll(decision.as_mut(), cx).is_pending());
            std::task::Poll::Ready(())
        })
        .await;
        release.send(()).unwrap();
        busy.await.unwrap();
        assert!(matches!(
            decision.await,
            Some(ContractCheck::Failed {
                kind: crate::finalization_contract::DECLARED_UNCOMMITTED,
                ..
            })
        ));
    });
}

#[tokio::test]
async fn declared_uncommitted_report_nudges_then_committed_report_delivers() {
    let task_id = "bg_uncommitted_retry";
    let (rt, repo, session) = declared_uncommitted_fixture(task_id);
    gate_uncommitted_contract(&rt, &session).await;
    rt.work
        .worker_liveness_run_stall_ladder(rt.work_context().ports, now_ms())
        .await;
    assert_eq!(
        rt.work.candidacy.lock().unwrap()[&session].contract_nudge_attempts,
        1
    );
    let (target, payload): (String, String) = rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap().query_row(
            "SELECT target_session,payload_json FROM effect_intent WHERE task_id=?1 AND effect_id LIKE 'contract-nudge-%'",
            [task_id], |row| Ok((row.get(0)?, row.get(1)?)),
        ).unwrap();
    assert_eq!(target, session);
    assert!(payload.contains("You reported done, but README.md still has uncommitted changes, and a delivery needs a commit. Commit it, then submit your report again."), "{payload}");
    assert!(rt.store.get_result(task_id).unwrap().is_none());
    assert_eq!(
        rt.store
            .get_task(task_id)
            .unwrap()
            .unwrap()
            .task_state
            .as_deref(),
        Some("running")
    );
    assert_eq!(
        std::fs::read_to_string(repo.join("README.md")).unwrap(),
        "work awaiting a commit\n"
    );
    assert_eq!(effect_type_count(&rt, task_id, "abort_session"), 0);

    let git = |args: &[&str]| {
        let out = Command::new("git")
            .arg("-C")
            .arg(&repo)
            .args(args)
            .output()
            .unwrap();
        assert!(
            out.status.success(),
            "git {args:?}: {}",
            String::from_utf8_lossy(&out.stderr)
        );
        String::from_utf8(out.stdout).unwrap().trim().to_string()
    };
    git(&["add", "README.md"]);
    git(&[
        "-c",
        "user.email=t@t.t",
        "-c",
        "user.name=t",
        "commit",
        "-q",
        "-m",
        "commit the work",
    ]);
    let head = git(&["rev-parse", "HEAD"]);
    set_uncommitted_contract_report(&rt, &session, Some(&head));
    let result = rt
        .work
        .run_gate_eval(
            rt.work_context().ports,
            &session,
            "prov-probe",
            CandidateReason::Idle,
        )
        .await
        .unwrap()
        .unwrap();
    assert!(
        result.completed,
        "the repaired report must deliver in the same session"
    );
    let task = rt.store.get_task(task_id).unwrap().unwrap();
    assert_eq!(task.task_state.as_deref(), Some("completed"));
    assert_eq!(task.session_id.as_deref(), Some(session.as_str()));
    let delivery = rt
        .store
        .get_result(task_id)
        .unwrap()
        .expect("committed delivery");
    assert_eq!(
        crate::delivery::work_surface_delivery_header(delivery.result_text.as_deref())["sha"],
        head
    );
}

#[tokio::test]
async fn declared_uncommitted_three_nudges_park_parent_ask_and_preserve_dirty_work() {
    let task_id = "bg_uncommitted_ask";
    let (rt, repo, session) = declared_uncommitted_fixture(task_id);
    gate_uncommitted_contract(&rt, &session).await;
    for attempt in 1..=crate::finalization_contract::CONTRACT_MAX_NUDGE_ATTEMPTS {
        if attempt > 1 {
            rt.work
                .candidacy
                .lock()
                .unwrap()
                .get_mut(&session)
                .unwrap()
                .contract_last_nudge_ms =
                Some(now_ms() - crate::finalization_contract::CONTRACT_NUDGE_INTERVAL_MS - 1);
        }
        rt.work
            .worker_liveness_run_stall_ladder(rt.work_context().ports, now_ms())
            .await;
        assert_eq!(
            rt.work.candidacy.lock().unwrap()[&session].contract_nudge_attempts,
            attempt
        );
        assert!(AskStore::get_active_for_task(rt.store.as_ref(), task_id)
            .unwrap()
            .is_none());
        assert_eq!(
            effect_type_count(&rt, task_id, "prompt_session"),
            i64::from(attempt)
        );
        assert_eq!(
            rt.store
                .get_task(task_id)
                .unwrap()
                .unwrap()
                .task_state
                .as_deref(),
            Some("running")
        );
        assert!(rt.store.get_result(task_id).unwrap().is_none());
        assert_eq!(
            std::fs::read_to_string(repo.join("README.md")).unwrap(),
            "work awaiting a commit\n"
        );
    }
    rt.work
        .worker_liveness_run_stall_ladder(rt.work_context().ports, now_ms())
        .await;
    let ask = AskStore::get_active_for_task(rt.store.as_ref(), task_id)
        .unwrap()
        .expect("three ignored nudges must reach the existing parent ask");
    assert!(ask.blocking);
    assert_eq!(ask.asker_session_id, session);
    assert!(ask
        .context
        .as_deref()
        .unwrap()
        .contains("uncommitted source changes"));
    assert_eq!(
        AskStore::list_pending_parent_asks_for_task(rt.store.as_ref(), task_id)
            .unwrap()
            .len(),
        1
    );
    assert_eq!(effect_type_count(&rt, task_id, "prompt_session"), 3);
    assert_eq!(effect_type_count(&rt, task_id, "abort_session"), 0);
    assert_eq!(
        rt.store
            .get_task(task_id)
            .unwrap()
            .unwrap()
            .task_state
            .as_deref(),
        Some("running")
    );
    assert!(rt.store.get_result(task_id).unwrap().is_none());
    assert_eq!(
        std::fs::read_to_string(repo.join("README.md")).unwrap(),
        "work awaiting a commit\n"
    );
    assert!(
        !crate::worktree::read_worktree_dirty_status(repo.to_str().unwrap())
            .unwrap()
            .is_empty()
    );
}

fn seed_generating_worker(rt: &ManagerRuntime, task_id: &str, session_id: &str, now: i64) {
    seed_reasoning_length_worker(rt, task_id, session_id, &format!("dec-{task_id}"), now);
    let mut candidacy = SessionCandidacy::new(now, format!("prov-{task_id}"), None);
    apply_event_to_candidacy(
        &mut candidacy,
        &CanonicalEvent::SessionActivity {
            session_id: session_id.into(),
        },
        now,
    );
    rt.work
        .insert_candidacy(rt.work_context().ports, session_id.into(), candidacy);
}

fn script_transcript(rt: &ManagerRuntime, session_id: &str, messages: Vec<CanonicalMessage>) {
    rt.work
        .unconditional_completion_sweep_transcripts
        .lock()
        .unwrap()
        .insert(session_id.into(), messages);
}

#[tokio::test]
async fn liveness_probes_run_together_and_come_back_in_list_order() {
    let items = (0..LIVENESS_PROBE_CONCURRENCY).collect::<Vec<_>>();
    let barrier = Arc::new(tokio::sync::Barrier::new(items.len()));
    let probes = probe_liveness_concurrently(&items, |item| {
        let barrier = Arc::clone(&barrier);
        let item = *item;
        async move {
            // Every probe waits until all of them have started, so probing one at a time
            // never gets past the first. Later items then finish first.
            barrier.wait().await;
            for _ in item..LIVENESS_PROBE_CONCURRENCY {
                tokio::task::yield_now().await;
            }
            item * 10
        }
    });
    let results = tokio::time::timeout(std::time::Duration::from_secs(60), probes)
        .await
        .expect("every probe must be in flight at once to pass the barrier");
    assert_eq!(
        results,
        items.iter().map(|item| item * 10).collect::<Vec<_>>()
    );
}

#[tokio::test]
async fn work_show_omits_the_streaming_reasoning_part_and_legacy_tail() {
    let looping = format!("{}Let me issue.", "Let me go. ".repeat(3_600));
    let rt = runtime();
    let now = now_ms();
    let (task_id, session_id) = ("bg-tail-stream", "ses-tail-stream");
    seed_generating_worker(&rt, task_id, session_id, now);
    script_transcript(
        &rt,
        session_id,
        vec![CanonicalMessage {
            notice: false,
            message_id: None,
            role: "assistant".into(),
            parts: vec![CanonicalPart::Reasoning {
                text: looping.clone(),
            }],
            created_at: now,
            completed_at: None,
            is_compaction: false,
            error: None,
            seq: Some("msg_streaming".into()),
        }],
    );

    let mut shown = json!({ "newestExecutionId": task_id, "executions": [
            { "backgroundTaskId": task_id, "sessionId": session_id, "state": "running" },
            { "backgroundTaskId": "bg-unknown", "state": "running" },
        ] });
    rt.work.attach_in_flight_tails(&mut shown).await;
    let tail = &shown["executions"][0]["tail"];
    assert_eq!(tail["kind"], "reasoning");
    assert_eq!(tail["streaming"], true);
    assert_eq!(tail["totalChars"], looping.chars().count());
    assert_eq!(tail["header"], "reasoning, 39,613 chars so far, last 600:");
    let text = tail["text"].as_str().unwrap();
    assert_eq!(text.chars().count(), 600);
    assert!(looping.ends_with(text));
    assert!(
        text.matches("Let me go.").count() >= 10,
        "the loop is visible by looking"
    );

    // Worker liveness still consumes the bounded tail, but the public transcript
    // prints assistant text and never exposes reasoning or the legacy tail block.
    let rendered = work_view_render::render_show_with_transcript(
        &json!({ "value": shown, "now_ms": now, "transcript": 20 }),
        |request| {
            let transcript = json!({"messages": [{"ordinal": 0, "role": "assistant", "parts": [
                {"type": "reasoning", "text": looping},
                {"type": "text", "text": "Still working"}
            ]}]});
            async move {
                assert_eq!(request, json!({"session": session_id, "limit": 20}));
                Ok(transcript)
            }
        },
    )
    .await
    .unwrap();
    let rendered = rendered["rendered_text"].as_str().unwrap();
    assert!(rendered.ends_with("[0] A: Still working"), "{rendered}");
    assert!(
        !rendered.contains("tail ") && !rendered.contains("reasoning"),
        "{rendered}"
    );
    assert!(
        !rendered.contains("Let me issue.") && !rendered.contains("Let me go"),
        "{rendered}"
    );
}

#[tokio::test]
async fn mode3_resource_limits_end_the_task_with_cause_not_model_failure() {
    use crate::worker_liveness::stall_watchdog::ProgressProbe;
    for (state, field, detail, cause) in [
        (
            "budget_exhausted",
            "detail",
            json!({"limit":10,"spent":11,"cause":"limit_reached"}),
            "limit_reached",
        ),
        (
            "context_ceiling",
            "context_ceiling",
            json!({"window":100,"size":101,"cause":"view_timeout"}),
            "view_timeout",
        ),
    ] {
        let rt = runtime();
        let task_id = "bg_resource_end";
        let session_id = format!("ses_{task_id}");
        seed_stall_watch_worker(
            &rt,
            task_id,
            3_600_000,
            ProgressProbe {
                worktree_present: true,
                last_commit: None,
                last_file_change_at: None,
                unavailable: None,
            },
            None,
        );
        let conn = rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap();
        conn.execute("UPDATE manager_task SET owner_provider_id='substrate:broca', substrate='broca' WHERE background_task_id=?1", [task_id]).unwrap();
        let task = rt.store.get_task(task_id).unwrap().unwrap();
        let mut wire = json!({"state":state,"run_id":"limit-run"});
        wire[field] = detail;
        let snapshot = crate::llm_runner_consumer::decode_run_status_reply_for_test(wire);
        assert!(snapshot.resource_limit_report().unwrap().contains(cause));
        assert!(
            rt.work
                .handle_broca_terminal_status(
                    rt.work_context().ports,
                    &task,
                    &session_id,
                    "substrate:broca",
                    &snapshot,
                    STALL_WATCH_NOW
                )
                .await
        );
        let task = rt.store.get_task(task_id).unwrap().unwrap();
        assert_eq!(task.terminal_reason.as_deref(), Some(state));
        assert_eq!(task.recovery_state, "terminal");
        assert_eq!(route_outcome_for_terminal(state, false), None);
    }
}

#[tokio::test]
async fn compaction_ceiling_refusal_is_named_terminal_not_a_stall() {
    use crate::worker_liveness::stall_watchdog::ProgressProbe;
    for cause in ["over_window", "provider_unavailable", "view_timeout"] {
        let rt = runtime();
        let task_id = "bg_compaction_ceiling";
        seed_stall_watch_worker(
            &rt,
            task_id,
            3_600_000,
            ProgressProbe {
                worktree_present: true,
                last_commit: None,
                last_file_change_at: None,
                unavailable: None,
            },
            None,
        );
        let conn = rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap();
        conn.execute("UPDATE manager_task SET owner_provider_id='substrate:broca', substrate='broca' WHERE background_task_id=?1", [task_id]).unwrap();
        let task = rt.store.get_task(task_id).unwrap().unwrap();
        let snapshot = crate::llm_runner_consumer::decode_run_status_reply_for_test(json!({
            "state":"context_ceiling", "run_id":"ceiling-run",
            "context_ceiling":{"window":150000,"size":150001,"cause":cause}
        }));
        assert!(
            !rt.work
                .worker_liveness_apply_broca_terminal(
                    rt.work_context().ports,
                    &task,
                    &snapshot,
                    STALL_WATCH_NOW,
                    false
                )
                .await
        );
        let task = rt.store.get_task(task_id).unwrap().unwrap();
        assert_eq!(task.terminal_reason.as_deref(), Some("context_ceiling"));
        assert_eq!(task.task_state.as_deref(), Some("error"));
        assert_eq!(task.recovery_state, "terminal");
        assert!(task.last_error.as_deref().unwrap().contains("ceiling-run"));
        let progress: Value = serde_json::from_str(task.progress_json.as_deref().unwrap()).unwrap();
        assert_eq!(
            progress["brocaContextCeiling"],
            json!({"window":150000,"size":150001,"cause":cause})
        );
        let notice = build_notify_payload_with_notice(
            &task,
            "parent",
            "context_ceiling",
            false,
            false,
            None,
            None,
            None,
            None,
        );
        let text = notice["parts"][0]["text"].as_str().unwrap();
        assert!(
            text.contains(&context_ceiling_notice(
                task_id,
                &progress["brocaContextCeiling"],
                true
            )),
            "{text}"
        );
        let mut missing_worktree = task.clone();
        missing_worktree.worktree_json = None;
        let fallback = build_notify_payload_with_notice(
            &missing_worktree,
            "parent",
            "context_ceiling",
            false,
            false,
            None,
            None,
            None,
            None,
        );
        assert!(fallback["parts"][0]["text"].as_str().unwrap().contains(&format!("The worker reached the context limit and could not continue ({cause}). Its saved work could not be verified, so a retry may start from the base: check work(action=\"show\", id=\"{task_id}\") before retrying.")));
        assert_eq!(route_outcome_for_terminal("context_ceiling", false), None);
    }
}

#[tokio::test]
async fn runner_052_deadline_suppresses_nudges_with_unknown_reason() {
    use crate::worker_liveness::stall_watchdog::ProgressProbe;
    for state in ["active", "paused"] {
        let rt = runtime();
        let task_id = "bg_ceiling_hold";
        let session_id = format!("ses_{task_id}");
        let now = now_ms();
        seed_stall_watch_worker(
            &rt,
            task_id,
            4 * 3_600_000,
            ProgressProbe {
                worktree_present: true,
                last_commit: None,
                last_file_change_at: Some(now - 3 * 3_600_000),
                unavailable: None,
            },
            None,
        );
        stall_watch_transcript(
            &rt,
            task_id,
            Some("stale_call"),
            Some(now - 71 * 60_000),
            "bun test",
        );
        let conn = rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap();
        conn.execute("UPDATE manager_task SET owner_provider_id='substrate:broca', substrate='broca' WHERE background_task_id=?1", [task_id]).unwrap();
        *rt.work.llm_runner_status_override.lock().unwrap() = Some(
            crate::llm_runner_consumer::decode_run_status_reply_for_test(
                json!({"state":state,"reason":"future_runner_wait","deadline_ms":now+300_000}),
            ),
        );
        let task = rt.store.get_task(task_id).unwrap().unwrap();
        assert_eq!(
            rt.work
                .revival_session_status(
                    rt.work_context().ports,
                    &task,
                    &session_id,
                    "substrate:broca",
                    None
                )
                .await,
            HostStatusProbe::Active
        );
        let held = rt
            .work
            .llm_runner_status_override
            .lock()
            .unwrap()
            .clone()
            .unwrap();
        assert!(!held.runner_wait_at(now + 300_000));
        for at in [now, now + 299_999] {
            assert_eq!(
                rt.work
                    .worker_liveness_run_stall_watchdog(rt.work_context().ports, at)
                    .await,
                0
            );
            assert!(
                !rt.work
                    .observe_substrate_wait(
                        rt.work_context().ports,
                        &task,
                        &session_id,
                        CanonicalStatus::Waiting {
                            on: WaitingOn::Paused
                        },
                        Some(&held),
                        at
                    )
                    .await
            );
        }
        assert_eq!(
            rt.store
                .get_task(task_id)
                .unwrap()
                .unwrap()
                .task_state
                .as_deref(),
            Some("running")
        );
        assert!(stall_notices(&rt, task_id).is_empty());
        let actions: i64 = conn.query_row("SELECT count(*) FROM effect_intent WHERE task_id=?1 AND effect_type IN ('prompt_session','abort_session','notify_parent')", [task_id], |row| row.get(0)).unwrap();
        assert_eq!(actions, 0);
    }
}

#[tokio::test]
async fn runner_054_held_calls_without_deadline_suppress_stall_and_completion_actions() {
    use crate::worker_liveness::stall_watchdog::ProgressProbe;
    let rt = runtime();
    let task_id = "bg_held_calls";
    let session_id = format!("ses_{task_id}");
    let now = now_ms();
    seed_stall_watch_worker(
        &rt,
        task_id,
        4 * 3_600_000,
        ProgressProbe {
            worktree_present: true,
            last_commit: None,
            last_file_change_at: Some(now - 3 * 3_600_000),
            unavailable: None,
        },
        None,
    );
    stall_watch_transcript(
        &rt,
        task_id,
        Some("stale_call"),
        Some(now - 71 * 60_000),
        "bun test",
    );
    let conn = rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap();
    conn.execute("UPDATE manager_task SET owner_provider_id='substrate:broca', substrate='broca' WHERE background_task_id=?1", [task_id]).unwrap();
    let held = crate::llm_runner_consumer::decode_run_status_with_held_calls_for_test(
        json!({
            "state":"paused", "reason":"future_wait",
            "held_calls":[{"call_key":"c","tool":"read","provider":"p","reason":"future_reason","held_at_ms":1}]
        }),
        true,
    );
    assert_eq!(held.deadline_ms, None);
    *rt.work.llm_runner_status_override.lock().unwrap() = Some(held.clone());
    let task = rt.store.get_task(task_id).unwrap().unwrap();
    assert_eq!(
        rt.work
            .revival_session_status(
                rt.work_context().ports,
                &task,
                &session_id,
                "substrate:broca",
                None
            )
            .await,
        HostStatusProbe::Active
    );
    rt.work
        .seed_liveness_probe_population_from(rt.work_context().ports, &[task.clone()], now);
    for at in [now, now + 24 * 3_600_000] {
        assert_eq!(
            rt.work
                .worker_liveness_run_stall_watchdog(rt.work_context().ports, at)
                .await,
            0
        );
        assert!(
            !rt.work
                .observe_substrate_wait(
                    rt.work_context().ports,
                    &task,
                    &session_id,
                    CanonicalStatus::Waiting {
                        on: WaitingOn::Paused
                    },
                    Some(&held),
                    at
                )
                .await
        );
        for reason in ["missing_output", "missing_stop"] {
            {
                let mut map = rt.work.candidacy.lock().unwrap();
                let candidate = map.get_mut(&session_id).unwrap();
                candidate.soft_gate_since = Some(now - STALL_TERMINALIZE_AFTER_MS);
                candidate.soft_gate_reason = Some(reason.into());
            }
            rt.work
                .worker_liveness_run_stall_ladder(rt.work_context().ports, at)
                .await;
            assert_eq!(
                rt.work
                    .candidacy
                    .lock()
                    .unwrap()
                    .get(&session_id)
                    .unwrap()
                    .stall_nudge_attempts,
                0
            );
        }
    }
    assert_eq!(
        rt.store
            .get_task(task_id)
            .unwrap()
            .unwrap()
            .task_state
            .as_deref(),
        Some("running")
    );
    assert!(stall_notices(&rt, task_id).is_empty());
    let actions: i64 = conn.query_row("SELECT count(*) FROM effect_intent WHERE task_id=?1 AND effect_type IN ('prompt_session','abort_session','notify_parent')", [task_id], |row| row.get(0)).unwrap();
    assert_eq!(
        actions, 0,
        "held provider calls must not trigger watchdog nudges or termination"
    );
}

#[tokio::test]
async fn broca_run_awaits_held_pairs_suppress_watchdog_revival_and_stall_ladder() {
    use crate::worker_liveness::stall_watchdog::ProgressProbe;
    for body in crate::broca_run_awaits_samples::pair("held", "run.status") {
        let rt = runtime();
        let id = "bg_broca_awaits_watchdog";
        let session = format!("ses_{id}");
        let now = now_ms();
        seed_stall_watch_worker(
            &rt,
            id,
            4 * 3_600_000,
            ProgressProbe {
                worktree_present: true,
                last_file_change_at: Some(now - 3 * 3_600_000),
                ..Default::default()
            },
            None,
        );
        stall_watch_transcript(
            &rt,
            id,
            Some("stale_call"),
            Some(now - 71 * 60_000),
            "bun test",
        );
        let connection = rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap();
        connection.execute("UPDATE manager_task SET owner_provider_id='substrate:broca', substrate='broca' WHERE background_task_id=?1", [id]).unwrap();
        let snapshot =
            crate::llm_runner_consumer::decode_run_status_with_held_calls_for_test(body, true);
        assert_eq!(snapshot.deadline_ms, None);
        *rt.work.llm_runner_status_override.lock().unwrap() = Some(snapshot.clone());
        let task = rt.store.get_task(id).unwrap().unwrap();
        assert_eq!(
            rt.work
                .revival_session_status(
                    rt.work_context().ports,
                    &task,
                    &session,
                    BROCA_SUBSTRATE_OWNER,
                    None
                )
                .await,
            HostStatusProbe::Active
        );
        rt.work
            .seed_liveness_probe_population_from(rt.work_context().ports, &[task.clone()], now);
        for at in [now, now + 24 * 3_600_000] {
            assert_eq!(
                rt.work
                    .worker_liveness_run_stall_watchdog(rt.work_context().ports, at)
                    .await,
                0
            );
            assert!(
                !rt.work
                    .observe_substrate_wait(
                        rt.work_context().ports,
                        &task,
                        &session,
                        CanonicalStatus::Waiting {
                            on: WaitingOn::Paused
                        },
                        Some(&snapshot),
                        at
                    )
                    .await
            );
            for reason in ["missing_output", "missing_stop"] {
                {
                    let mut map = rt.work.candidacy.lock().unwrap();
                    let candidate = map.get_mut(&session).unwrap();
                    candidate.soft_gate_since = Some(now - STALL_TERMINALIZE_AFTER_MS);
                    candidate.soft_gate_reason = Some(reason.into());
                }
                rt.work
                    .worker_liveness_run_stall_ladder(rt.work_context().ports, at)
                    .await;
                assert_eq!(
                    rt.work
                        .candidacy
                        .lock()
                        .unwrap()
                        .get(&session)
                        .unwrap()
                        .stall_nudge_attempts,
                    0
                );
            }
        }
        assert_eq!(
            rt.store
                .get_task(id)
                .unwrap()
                .unwrap()
                .task_state
                .as_deref(),
            Some("running")
        );
        assert!(stall_notices(&rt, id).is_empty());
        let actions: i64 = connection.query_row("SELECT count(*) FROM effect_intent WHERE task_id=?1 AND effect_type IN ('prompt_session','abort_session','notify_parent')", [id], |row| row.get(0)).unwrap();
        assert_eq!(
            actions, 0,
            "held calls must not nudge, resend, cancel or alarm"
        );
    }
}

#[tokio::test]
async fn held_calls_status_active_waits_suppress_watchdogs_revival_and_finalize() {
    use crate::broca_held_calls_status_samples::{frames, SAMPLES};
    use crate::worker_liveness::stall_watchdog::ProgressProbe;
    for (name, bytes) in SAMPLES
        .iter()
        .filter(|(name, _)| name.starts_with("after/") && !name.contains("ordinary"))
    {
        let rt = runtime();
        let task_id = "bg_active_held_status";
        let session_id = format!("ses_{task_id}");
        let now = now_ms();
        seed_stall_watch_worker(
            &rt,
            task_id,
            4 * 3_600_000,
            ProgressProbe {
                worktree_present: true,
                last_commit: None,
                last_file_change_at: Some(now - 3 * 3_600_000),
                unavailable: None,
            },
            None,
        );
        stall_watch_transcript(
            &rt,
            task_id,
            Some("stale_call"),
            Some(now - 71 * 60_000),
            "bun test",
        );
        let conn = rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap();
        conn.execute("UPDATE manager_task SET owner_provider_id='substrate:broca', substrate='broca' WHERE background_task_id=?1", [task_id]).unwrap();
        for bytes in frames(bytes) {
            let mut frame: Value = serde_json::from_slice(bytes).unwrap();
            if frame["unit"]["type"] != "status" {
                continue;
            }
            frame["run_id"] = frame["unit"]["run_id"].clone();
            rt.store
                .set_task_substrate_run_json(
                    task_id,
                    Some(
                        &json!({"active_run_id":frame["run_id"],"latest_run_id":frame["run_id"]})
                            .to_string(),
                    ),
                    now,
                )
                .unwrap();
            let snapshot = crate::llm_runner_consumer::decode_run_status_with_held_calls_for_test(
                frame.clone(),
                true,
            );
            *rt.work.llm_runner_status_override.lock().unwrap() = Some(snapshot.clone());
            let task = rt.store.get_task(task_id).unwrap().unwrap();
            assert_eq!(
                rt.work
                    .revival_session_status(
                        rt.work_context().ports,
                        &task,
                        &session_id,
                        BROCA_SUBSTRATE_OWNER,
                        None
                    )
                    .await,
                HostStatusProbe::Active,
                "{name}"
            );
            if frame.get("held_calls").is_none() {
                assert!(!snapshot.runner_wait_at(now), "{name}");
                assert_eq!(
                    crate::llm_runner_consumer::map_status_snapshot(&snapshot, false),
                    CanonicalStatus::Active,
                    "{name}"
                );
                continue;
            }
            rt.work.seed_liveness_probe_population_from(
                rt.work_context().ports,
                &[task.clone()],
                now,
            );
            for at in [now, now + 24 * 3_600_000] {
                assert_eq!(
                    rt.work
                        .worker_liveness_run_stall_watchdog(rt.work_context().ports, at)
                        .await,
                    0,
                    "{name}"
                );
                assert!(
                    !rt.work
                        .observe_substrate_wait(
                            rt.work_context().ports,
                            &task,
                            &session_id,
                            CanonicalStatus::Waiting {
                                on: WaitingOn::Paused
                            },
                            Some(&snapshot),
                            at
                        )
                        .await,
                    "{name}"
                );
                for reason in ["missing_output", "missing_stop"] {
                    let mut map = rt.work.candidacy.lock().unwrap();
                    let candidate = map.get_mut(&session_id).unwrap();
                    candidate.soft_gate_since = Some(now - STALL_TERMINALIZE_AFTER_MS);
                    candidate.soft_gate_reason = Some(reason.into());
                    drop(map);
                    rt.work
                        .worker_liveness_run_stall_ladder(rt.work_context().ports, at)
                        .await;
                    assert_eq!(
                        rt.work
                            .candidacy
                            .lock()
                            .unwrap()
                            .get(&session_id)
                            .unwrap()
                            .stall_nudge_attempts,
                        0,
                        "{name}"
                    );
                }
            }
        }
        assert_eq!(
            rt.store
                .get_task(task_id)
                .unwrap()
                .unwrap()
                .task_state
                .as_deref(),
            Some("running"),
            "{name}"
        );
        assert!(stall_notices(&rt, task_id).is_empty(), "{name}");
        let actions: i64 = conn.query_row("SELECT count(*) FROM effect_intent WHERE task_id=?1 AND effect_type IN ('prompt_session','abort_session','notify_parent')", [task_id], |row| row.get(0)).unwrap();
        assert_eq!(
            actions, 0,
            "{name}: no nudge, revive, cancel or finalize while held"
        );
    }
}

#[tokio::test]
async fn broca_restart_paused_is_not_revived_cancelled_or_alerted_within_bound() {
    use crate::worker_liveness::stall_watchdog::ProgressProbe;
    let rt = runtime();
    let task_id = "bg_restart_hold";
    let session_id = format!("ses_{task_id}");
    let now = STALL_WATCH_NOW;
    seed_stall_watch_worker(
        &rt,
        task_id,
        4 * 3_600_000,
        ProgressProbe {
            worktree_present: true,
            last_commit: None,
            last_file_change_at: Some(now - 3 * 3_600_000),
            unavailable: None,
        },
        None,
    );
    stall_watch_transcript(
        &rt,
        task_id,
        Some("stale_call"),
        Some(now - 71 * 60_000),
        "bun test",
    );
    let conn = rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap();
    conn.execute("UPDATE manager_task SET owner_provider_id='substrate:broca', substrate='broca' WHERE background_task_id=?1", [task_id]).unwrap();
    // broca 58a2f4d5.
    let restart: Value = serde_json::from_slice(include_bytes!(
        "../../../prefrontal-core-module/tests/fixtures/run_status.paused_restart.json"
    ))
    .unwrap();
    *rt.work.llm_runner_status_override.lock().unwrap() =
        Some(crate::llm_runner_consumer::decode_run_status_reply_for_test(restart));
    let task = rt.store.get_task(task_id).unwrap().unwrap();
    assert_eq!(
        rt.work
            .revival_session_status(
                rt.work_context().ports,
                &task,
                &session_id,
                "substrate:broca",
                None
            )
            .await,
        HostStatusProbe::Active
    );
    assert_eq!(
        rt.work
            .worker_liveness_run_stall_watchdog(rt.work_context().ports, now)
            .await,
        0
    );
    assert_eq!(
        rt.work
            .worker_liveness_run_stall_watchdog(rt.work_context().ports, now + 119_000)
            .await,
        0
    );
    let task = rt.store.get_task(task_id).unwrap().unwrap();
    assert_eq!(task.task_state.as_deref(), Some("running"));
    assert_eq!(
        substrate_wait_state(task.progress_json.as_deref())
            .unwrap()
            .on,
        WaitingOn::Restart
    );
    assert!(stall_notices(&rt, task_id).is_empty());
    let actions: i64 = conn.query_row("SELECT count(*) FROM effect_intent WHERE task_id=?1 AND effect_type IN ('prompt_session','abort_session','notify_parent')", [task_id], |row| row.get(0)).unwrap();
    assert_eq!(
        actions, 0,
        "no resend, revive, cancel, auth notice or stall alert"
    );
}

fn stall_watch_transcript(
    rt: &ManagerRuntime,
    task_id: &str,
    call_id: Option<&str>,
    started_at: Option<i64>,
    command: &str,
) {
    rt.work
        .unconditional_completion_sweep_transcripts
        .lock()
        .unwrap()
        .insert(
            format!("ses_{task_id}"),
            vec![CanonicalMessage {
                notice: false,
                message_id: None,
                role: "assistant".into(),
                parts: vec![CanonicalPart::ToolCall {
                    name: "bash".into(),
                    in_flight: None,
                    input: json!({ "command": command }),
                    state: Some(ToolCallState::Running),
                    call_id: call_id.map(str::to_string),
                    started_at,
                }],
                created_at: started_at.unwrap_or(STALL_WATCH_NOW - 3 * 3_600_000),
                completed_at: started_at,
                is_compaction: false,
                error: None,
                seq: Some(format!("msg-{}", call_id.unwrap_or("none")).into()),
            }],
        );
}

/// Every stored stall notice for a task, oldest first: source key and body.
fn stall_notices(rt: &ManagerRuntime, task_id: &str) -> Vec<(String, String)> {
    let connection = rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap();
    let mut statement = connection
        .prepare(
            "SELECT json_extract(source_json,'$.key'), item_id FROM inbox_item
                 WHERE family='worker_stall_notice' AND json_extract(source_json,'$.task_id')=?1
                 ORDER BY insert_seq",
        )
        .unwrap();
    statement
        .query_map([task_id], |row| {
            let item_id: String = row.get(1)?;
            let item = rt.store.inbox_get(&item_id).unwrap().unwrap();
            Ok((
                row.get::<_, String>(0)?,
                crate::inbox::render::render_item(
                    &item,
                    None,
                    crate::inbox::render::RenderMode::Idle,
                    &crate::inbox::family_a::CoreTemplates::new(Arc::clone(&rt.store)),
                )
                .unwrap(),
            ))
        })
        .unwrap()
        .map(Result::unwrap)
        .collect()
}

fn stall_watch_of(
    rt: &ManagerRuntime,
    task_id: &str,
) -> crate::worker_liveness::stall_watchdog::StallWatchState {
    crate::worker_liveness::stall_watchdog::stall_watch_state(
        rt.store
            .get_task(task_id)
            .unwrap()
            .unwrap()
            .progress_json
            .as_deref(),
    )
}

#[tokio::test]
async fn stall_watchdog_checks_live_asks_without_rereading_full_rows() {
    use crate::worker_liveness::stall_watchdog::ProgressProbe;
    use prefrontal_core_store::task_read::full_by_session_reads_on_this_thread as reads;
    use prefrontal_core_store::task_read::parent_wait_field_reads_on_this_thread as fields;

    let rt = runtime();
    let task_id = "bg_stall_ask_reads";
    seed_stall_watch_worker(&rt, task_id, 4 * 3_600_000, ProgressProbe::default(), None);
    script_stall_watch_broca_step(&rt, task_id, None);
    let session = format!("ses_{task_id}");
    record_worker_parent_wait_ask(&rt, task_id, &session, "watchdog_ask_reads", 2_000);

    let before = reads();
    assert!(rt.work.is_task_awaiting_parent(&session));
    assert_eq!(
        reads() - before,
        1,
        "the session-only path reads the full record"
    );
    let before = reads();
    let fields_before = fields();
    assert_eq!(
        rt.work
            .worker_liveness_run_stall_watchdog(rt.work_context().ports, STALL_WATCH_NOW)
            .await,
        0
    );
    assert_eq!(
        reads() - before,
        0,
        "watchdog must not reread the full task by session"
    );
    assert_eq!(
        fields() - fields_before,
        1,
        "watchdog reached the parent-wait decision"
    );
}

#[tokio::test]
async fn stall_notice_names_the_workers_open_parent_ask() {
    use crate::worker_liveness::stall_watchdog::{ProgressProbe, StallKind};
    let rt = runtime();
    let task_id = "bg_stall_ask";
    seed_stall_watch_worker(&rt, task_id, 3 * 3_600_000, ProgressProbe::default(), None);
    let input = serde_json::from_value(json!({
        "requestID": "ask_stalled_worker", "recipientKind": "parent_session",
        "askerSessionID": format!("ses_{task_id}"), "taskID": task_id,
        "parentSessionID": format!("ses_parent_{task_id}"),
        "question": "May I continue?", "blocking": true, "askedAt": STALL_WATCH_NOW,
    }))
    .unwrap();
    AskStore::record(rt.store.as_ref(), &input).unwrap();
    let task = rt.store.get_task(task_id).unwrap().unwrap();
    use prefrontal_base::worker_liveness::worker_liveness_service_watch::StallNoticeOutcome;
    assert_eq!(
        rt.work
            .send_worker_stall_notice(
                rt.work_context().ports,
                &task,
                format!("worker-stall-{task_id}-ask"),
                "Worker looks stalled.",
                &[StallKind::NoProgress]
            )
            .await,
        StallNoticeOutcome::Sent
    );
    let notices = stall_notices(&rt, task_id);
    assert_eq!(notices.len(), 1);
    assert!(
        notices[0]
            .1
            .contains("Open parent ask(s): ask_stalled_worker"),
        "{}",
        notices[0].1
    );
    assert!(notices[0].1.contains("waiting for an answer"));
    AskStore::persist_answer(
        rt.store.as_ref(),
        "ask_stalled_worker",
        "Continue",
        STALL_WATCH_NOW + 1,
    )
    .unwrap();
    assert_eq!(
        rt.work
            .send_worker_stall_notice(
                rt.work_context().ports,
                &task,
                format!("worker-stall-{task_id}-answered"),
                "Worker looks stalled.",
                &[StallKind::NoProgress]
            )
            .await,
        StallNoticeOutcome::Sent
    );
    assert!(
        !stall_notices(&rt, task_id)[1]
            .1
            .contains("ask_stalled_worker"),
        "resolved asks are not pending in new alerts"
    );
}

#[tokio::test]
async fn stall_watchdog_probes_only_quiet_workers_once_per_period() {
    use crate::worker_liveness::stall_watchdog::{ProgressProbe, StallWatchdogConfig};
    let rt = runtime();
    let task_id = "bg_probe_budget";
    let now = STALL_WATCH_NOW;
    let probe = seed_stall_watch_worker(
        &rt,
        task_id,
        4 * 3_600_000,
        ProgressProbe {
            worktree_present: true,
            ..Default::default()
        },
        None,
    );
    let config = StallWatchdogConfig {
        renotify_ms: 0,
        ..Default::default()
    };
    stall_watch_transcript(
        &rt,
        task_id,
        Some("long_call"),
        Some(now - 3_600_000),
        "bun test",
    );
    let task = rt.store.get_task(task_id).unwrap().unwrap();
    rt.work
        .observe_worker_stall(rt.work_context().ports, &task, &config, now)
        .await;
    let task = rt.store.get_task(task_id).unwrap().unwrap();
    rt.work
        .observe_worker_stall(rt.work_context().ports, &task, &config, now + 1_500)
        .await;
    assert_eq!(probe.process_calls.load(Ordering::SeqCst), 1);
    let task = rt.store.get_task(task_id).unwrap().unwrap();
    rt.work
        .observe_worker_stall(rt.work_context().ports, &task, &config, now + 60_000)
        .await;
    assert_eq!(
        probe.process_calls.load(Ordering::SeqCst),
        2,
        "real stalls remain observable"
    );
    probe.progress.lock().unwrap().last_commit =
        Some(crate::worker_liveness::stall_watchdog::CommitStamp {
            at: now + 60_000,
            subject: "worker edit".into(),
        });
    let task = rt.store.get_task(task_id).unwrap().unwrap();
    rt.work
        .observe_worker_stall(rt.work_context().ports, &task, &config, now + 120_000)
        .await;
    assert_eq!(
        probe.process_calls.load(Ordering::SeqCst),
        2,
        "a recent commit needs no process scan"
    );
    probe.progress.lock().unwrap().last_commit = None;
    let mut task = rt.store.get_task(task_id).unwrap().unwrap();
    task.progress_json = Some(json!({"lastMessageAt": now + 180_000}).to_string());
    rt.work
        .observe_worker_stall(rt.work_context().ports, &task, &config, now + 180_000)
        .await;
    assert_eq!(
        probe.process_calls.load(Ordering::SeqCst),
        2,
        "a live stream needs no process scan"
    );
}

#[tokio::test]
async fn stall_watchdog_report_only_recent_tool_activity_is_not_stalled() {
    use crate::worker_liveness::stall_watchdog::ProgressProbe;
    let now = STALL_WATCH_NOW;
    for finished in [false, true] {
        let rt = runtime();
        let task_id = "bg_report_only_active";
        seed_stall_watch_worker(
            &rt,
            task_id,
            4 * 3_600_000,
            ProgressProbe {
                worktree_present: true,
                ..Default::default()
            },
            None,
        );
        // The model message itself is old. Only the tool start or its result proves
        // that this read-only measurement is working; there are no commits or edits.
        stall_watch_transcript(
            &rt,
            task_id,
            Some("measurement"),
            Some(now - 3_600_000),
            "ps -axo pid,pcpu",
        );
        let session = format!("ses_{task_id}");
        let mut transcripts = rt
            .work
            .unconditional_completion_sweep_transcripts
            .lock()
            .unwrap();
        let messages = transcripts.get_mut(&session).unwrap();
        if finished {
            messages.push(CanonicalMessage {
                notice: false,
                message_id: None,
                role: "tool".into(),
                parts: vec![CanonicalPart::ToolResult {
                    call_id: None,
                    content: json!("measurement complete"),
                    is_error: false,
                }],
                created_at: now - 1_000,
                completed_at: Some(now - 1_000),
                is_compaction: false,
                error: None,
                seq: Some("result".into()),
            });
        } else if let CanonicalPart::ToolCall { started_at, .. } = &mut messages[0].parts[0] {
            *started_at = Some(now - 1_000);
        }
        drop(transcripts);
        assert_eq!(
            rt.work
                .worker_liveness_run_stall_watchdog(rt.work_context().ports, now)
                .await,
            0
        );
        assert!(stall_notices(&rt, task_id).is_empty());
        assert!(
            stall_watch_of(&rt, task_id).verdict.is_none(),
            "recent tool activity is progress, finished={finished}"
        );
    }
}

#[tokio::test]
async fn stall_watchdog_recent_activity_refreshes_an_existing_verdict() {
    use crate::worker_liveness::stall_watchdog::{
        ProgressProbe, StallWatchdogConfig, VerdictStatus,
    };
    let rt = runtime();
    let task_id = "bg_stall_resumed_activity";
    let now = STALL_WATCH_NOW;
    seed_stall_watch_worker(
        &rt,
        task_id,
        4 * 3_600_000,
        ProgressProbe {
            worktree_present: true,
            ..Default::default()
        },
        None,
    );
    stall_watch_transcript(
        &rt,
        task_id,
        Some("measurement"),
        Some(now - 71 * 60_000),
        "ps -axo pid,pcpu",
    );
    assert_eq!(
        rt.work
            .worker_liveness_run_stall_watchdog(rt.work_context().ports, now)
            .await,
        1
    );
    assert_eq!(
        stall_watch_of(&rt, task_id).verdict.unwrap().status,
        VerdictStatus::PossiblyStalled
    );
    let mut task = rt.store.get_task(task_id).unwrap().unwrap();
    let mut progress: Value = serde_json::from_str(task.progress_json.as_deref().unwrap()).unwrap();
    progress["lastMessageAt"] = json!(now + 60_000);
    task.progress_json = Some(progress.to_string());
    assert!(
        !rt.work
            .observe_worker_stall(
                rt.work_context().ports,
                &task,
                &StallWatchdogConfig::default(),
                now + 60_000
            )
            .await
    );
    assert_eq!(
        stall_watch_of(&rt, task_id).verdict.unwrap().status,
        VerdictStatus::Progressing
    );
    assert_eq!(
        stall_notices(&rt, task_id).len(),
        1,
        "new activity refreshes the verdict without repeating a stall notice"
    );
}

#[tokio::test]
async fn stall_watchdog_report_only_without_activity_still_stalls() {
    use crate::worker_liveness::stall_watchdog::{ProgressProbe, StallKind, VerdictStatus};
    let rt = runtime();
    let task_id = "bg_report_only_quiet";
    seed_stall_watch_worker(
        &rt,
        task_id,
        4 * 3_600_000,
        ProgressProbe {
            worktree_present: true,
            ..Default::default()
        },
        None,
    );
    rt.work
        .unconditional_completion_sweep_transcripts
        .lock()
        .unwrap()
        .insert(format!("ses_{task_id}"), vec![]);
    assert_eq!(
        rt.work
            .worker_liveness_run_stall_watchdog(rt.work_context().ports, STALL_WATCH_NOW)
            .await,
        1
    );
    let verdict = stall_watch_of(&rt, task_id).verdict.unwrap();
    assert_eq!(verdict.status, VerdictStatus::PossiblyStalled);
    assert_eq!(verdict.kinds, vec![StallKind::NoProgress]);
    assert!(stall_notices(&rt, task_id)[0]
        .1
        .contains("No tool or model activity, commit or worktree change for at least 2h"));
}

#[tokio::test]
async fn completed_broca_page_reread_does_not_advance_worker_activity() {
    use crate::worker_liveness::stall_watchdog::{
        ProgressProbe, StallWatchdogConfig, VerdictStatus,
    };
    let now = STALL_WATCH_NOW;
    for created_at in [None, Some(now - 3 * 3_600_000)] {
        let rt = runtime();
        let task_id = "bg_completed_broca_quiet";
        seed_stall_watch_worker(
            &rt,
            task_id,
            4 * 3_600_000,
            ProgressProbe {
                worktree_present: true,
                ..Default::default()
            },
            None,
        );
        let config = StallWatchdogConfig {
            renotify_ms: 0,
            ..Default::default()
        };
        for read_at in [now, now + 10 * 60_000] {
            let page = crate::llm_runner_consumer::read_page_from_wire_value(json!({
                "history_version":1,"incarnation":"worker-record",
                "messages":[{"ordinal":533,"mid":"m533","created_at_ms":created_at,
                    "message":{"role":"assistant","content":[{"type":"text",
                        "text":"Measurement finished without a delivery declaration."}]}}],
                "lineage_state":{"state":"completed","last_run_id":"run-final"}
            }))
            .unwrap();
            let lineage = page.lineage_state.clone();
            let messages =
                crate::llm_runner_consumer::read_page_to_canonical_at(page, &lineage, read_at);
            assert_eq!(
                messages[0].created_at,
                created_at.unwrap_or(read_at),
                "the existing creation-time fallback is unchanged"
            );
            rt.work
                .unconditional_completion_sweep_transcripts
                .lock()
                .unwrap()
                .insert(format!("ses_{task_id}"), messages);
            let task = rt.store.get_task(task_id).unwrap().unwrap();
            rt.work
                .observe_worker_stall(rt.work_context().ports, &task, &config, read_at)
                .await;
            let verdict = stall_watch_of(&rt, task_id)
                .verdict
                .expect("a completed page without a declaration must not hide an idle worker");
            assert_eq!(verdict.observed_at, read_at);
            assert_eq!(verdict.status, VerdictStatus::PossiblyStalled);
            assert_eq!(
                verdict.evidence.last_stream_activity_at,
                Some(created_at.unwrap_or(0))
            );
            assert_eq!(verdict.evidence.last_worker_activity_at, created_at);
        }
    }
}

fn assert_stall_watch_is_report_only(rt: &ManagerRuntime, task_id: &str) {
    let conn = rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap();
    let actions: i64 = conn.query_row("SELECT count(*) FROM effect_intent WHERE task_id=?1 AND effect_type != 'notify_parent'", [task_id], |row| row.get(0)).unwrap();
    assert_eq!(
        actions, 0,
        "the watchdog reports without prompting, cancelling or aborting"
    );
    assert_eq!(
        rt.store
            .get_task(task_id)
            .unwrap()
            .unwrap()
            .task_state
            .as_deref(),
        Some("running")
    );
}

#[tokio::test]
async fn settling_workers_releases_run_and_inbox_observations() {
    use crate::llm_runner_consumer::{LlmRunnerLineageRunState, LlmRunnerStepStatus};
    use prefrontal_core_store::inbox::{InboxResidence, InboxTarget};
    let rt = runtime();
    let adapter = rt.inbox.inbox_broca_adapter();
    let observer = adapter.observer(Arc::new(
        crate::inbox::scheduler::SessionActivityObserver::new(rt.core_ctx.session_activity.clone()),
    ));
    let counts = || {
        (
            rt.broca_run_steps.lock().unwrap().len(),
            rt.broca_model_content_persisted_at.lock().unwrap().len(),
            adapter.worker_activity_count(),
        )
    };
    let baseline = counts();
    for cycle in 0..32 {
        let task = format!("worker-{cycle}");
        let session = format!("session-{cycle}");
        let now = now_ms();
        rt.remember_broca_step(
            &task,
            Some("run"),
            Some(LlmRunnerLineageRunState::Active),
            Some(LlmRunnerStepStatus {
                step_id: 1,
                started_at_ms: now,
                attempt: 0,
                attempt_started_at_ms: now,
                last_content_at_ms: Some(now),
                max_content_gap_ms: None,
                max_content_gap_ended_at_ms: None,
            }),
        );
        assert!(observer
            .observe(
                &InboxTarget::Worker(task.clone()),
                &InboxResidence {
                    epoch: 1,
                    harness: "broca".into(),
                    address: json!({"session":session}),
                }
            )
            .is_some());
        assert_eq!(counts(), (baseline.0 + 1, baseline.1 + 1, baseline.2 + 1));
        let row = rt
            .store
            .record_task(
                &RecordTaskInput {
                    background_task_id: task.clone(),
                    task_state: Some("running".into()),
                    status_snapshot: "running".into(),
                    ..Default::default()
                },
                now,
            )
            .unwrap();
        rt.store
            .set_task_session(&task, &session, row.row_version, now)
            .unwrap();
        rt.work
            .transition_with_intents(
                rt.work_context().ports,
                &task,
                TaskTransitionEvent::SessionError,
                &[],
                None,
                false,
                false,
                None,
                |u| u.terminal_reason = Some("session_error".into()),
            )
            .await
            .unwrap();
        assert_eq!(counts(), baseline);
    }
}

#[tokio::test]
async fn stall_watchdog_resumed_run_does_not_regress_to_an_older_step() {
    use crate::llm_runner_consumer::{LlmRunnerLineageRunState, LlmRunnerStepStatus};
    use crate::worker_liveness::stall_watchdog::ProgressProbe;
    let rt = runtime();
    let task_id = "bg_resumed_current_step";
    let now = STALL_WATCH_NOW;
    seed_stall_watch_worker(
        &rt,
        task_id,
        4 * 3_600_000,
        ProgressProbe {
            worktree_present: true,
            ..Default::default()
        },
        None,
    );
    // A delayed status read still describes the step from before the run
    // resumed. Another reader has already observed its current streaming step.
    script_stall_watch_broca_step(
        &rt,
        task_id,
        Some(json!({
            "step_id": 166, "started_at_ms": now - 31 * 60_000,
            "attempt": 0, "attempt_started_at_ms": now - 31 * 60_000
        })),
    );
    rt.remember_broca_step(
        task_id,
        Some("run_model_progress"),
        Some(LlmRunnerLineageRunState::Active),
        Some(LlmRunnerStepStatus {
            step_id: 167,
            started_at_ms: now - 60_000,
            attempt: 0,
            attempt_started_at_ms: now - 60_000,
            last_content_at_ms: Some(now - 1_000),
            max_content_gap_ms: Some(7614),
            max_content_gap_ended_at_ms: Some(now - 1_000),
        }),
    );
    assert_eq!(
        rt.work
            .worker_liveness_run_stall_watchdog(rt.work_context().ports, now)
            .await,
        0
    );
    assert!(stall_notices(&rt, task_id).is_empty());
    let current = rt
        .broca_step_for_task(task_id, Some("run_model_progress"))
        .unwrap();
    assert_eq!(current.step_id, 167);
    assert_eq!(current.last_content_at_ms, Some(now - 1_000));
    assert_stall_watch_is_report_only(&rt, task_id);
}

#[tokio::test]
async fn stall_watchdog_model_silence_cannot_override_recent_activity() {
    use crate::worker_liveness::stall_watchdog::{CommitStamp, ProgressProbe};
    let now = STALL_WATCH_NOW;
    for signal in ["model", "tool", "commit", "file"] {
        let rt = runtime();
        let task_id = "bg_model_activity_veto";
        let at = now - 15 * 60_000;
        let mut progress = ProgressProbe {
            worktree_present: true,
            ..Default::default()
        };
        if signal == "commit" {
            progress.last_commit = Some(CommitStamp {
                at,
                subject: "worker edit".into(),
            });
        }
        if signal == "file" {
            progress.last_file_change_at = Some(at);
        }
        seed_stall_watch_worker(&rt, task_id, 4 * 3_600_000, progress, None);
        script_stall_watch_broca_step(
            &rt,
            task_id,
            Some(json!({
                "step_id": 166, "started_at_ms": now - 31 * 60_000,
                "attempt": 0, "attempt_started_at_ms": now - 31 * 60_000
            })),
        );
        let mut task = rt.store.get_task(task_id).unwrap().unwrap();
        if signal == "model" {
            task.progress_json = Some(json!({"lastMessageAt":at}).to_string());
        }
        if signal == "tool" {
            task.progress_json = Some(json!({"lastTool":"grep","lastToolAt":at}).to_string());
        }
        assert!(
            !rt.work
                .observe_worker_stall(rt.work_context().ports, &task, &Default::default(), now)
                .await,
            "{signal}"
        );
        assert!(stall_notices(&rt, task_id).is_empty(), "{signal}");
    }
}

#[tokio::test]
async fn stall_model_content_status_reads_within_a_minute_never_enter_store() {
    use crate::worker_liveness::stall_watchdog::ProgressProbe;
    let rt = runtime();
    let task_id = "bg_stall_content_throttle";
    let now = STALL_WATCH_NOW;
    seed_stall_watch_worker(&rt, task_id, 4 * 3_600_000, ProgressProbe::default(), None);
    script_stall_watch_broca_step(
        &rt,
        task_id,
        Some(json!({
            "step_id":167,"started_at_ms":now-60_000,"attempt":0,
            "attempt_started_at_ms":now-60_000,"last_content_at_ms":now-1_000
        })),
    );
    let snapshot = rt
        .work
        .llm_runner_status_override
        .lock()
        .unwrap()
        .clone()
        .unwrap();
    let mut step = snapshot.step.unwrap();
    let original = rt.store.get_task(task_id).unwrap().unwrap();
    let conn = rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap();
    conn.execute_batch("CREATE TRIGGER forbid_model_content_task_update BEFORE UPDATE ON manager_task BEGIN SELECT RAISE(FAIL,'model content rewrote manager_task'); END;").unwrap();
    rt.remember_broca_step(
        task_id,
        Some("run_model_progress"),
        snapshot.state,
        Some(step.clone()),
    );
    let beat = rt.store.task_run_heartbeat(task_id).unwrap().unwrap();
    assert_eq!(
        beat.model_content_run_id.as_deref(),
        Some("run_model_progress")
    );
    assert_eq!(beat.last_model_content_at, Some(now - 1_000));
    let before = rt.store.connection_access_call_count();
    for offset in 1..=20 {
        step.last_content_at_ms = Some(now - 1_000 + offset);
        rt.remember_broca_step(
            task_id,
            Some("run_model_progress"),
            snapshot.state,
            Some(step.clone()),
        );
    }
    assert_eq!(
        rt.store.connection_access_call_count(),
        before,
        "throttled status reads must not even acquire a store connection"
    );
    assert_eq!(
        rt.broca_step_for_task(task_id, Some("run_model_progress"))
            .unwrap()
            .last_content_at_ms,
        Some(now - 980)
    );
    let unchanged = rt.store.get_task(task_id).unwrap().unwrap();
    assert_eq!(unchanged.row_version, original.row_version);
    assert_eq!(unchanged.progress_json, original.progress_json);
    assert_eq!(unchanged.substrate_run_json, original.substrate_run_json);
    assert_eq!(
        rt.store
            .task_run_heartbeat(task_id)
            .unwrap()
            .unwrap()
            .last_model_content_at,
        Some(now - 1_000)
    );
    // Advance only the persistence clock; no real-time sleep is needed to
    // prove the next minute flushes content while the next read is free again.
    rt.broca_model_content_persisted_at
        .lock()
        .unwrap()
        .insert(task_id.into(), now_ms() - 60_000);
    let before = rt.store.connection_access_call_count();
    rt.remember_broca_step(
        task_id,
        Some("run_model_progress"),
        snapshot.state,
        Some(step.clone()),
    );
    assert_eq!(rt.store.connection_access_call_count(), before + 1);
    rt.remember_broca_step(
        task_id,
        Some("run_model_progress"),
        snapshot.state,
        Some(step),
    );
    assert_eq!(rt.store.connection_access_call_count(), before + 1);
    assert_eq!(
        rt.store
            .task_run_heartbeat(task_id)
            .unwrap()
            .unwrap()
            .last_model_content_at,
        Some(now - 980)
    );
}

#[tokio::test]
async fn stall_notice_send_rechecks_current_model_content_after_probes() {
    use crate::worker_liveness::stall_watchdog::{ProgressProbe, StallKind};
    let rt = runtime();
    let task_id = "bg_stall_model_send_race";
    let now = STALL_WATCH_NOW;
    seed_stall_watch_worker(&rt, task_id, 4 * 3_600_000, ProgressProbe::default(), None);
    script_stall_watch_broca_step(
        &rt,
        task_id,
        Some(json!({
            "step_id":167,"started_at_ms":now-60_000,"attempt":0,
            "attempt_started_at_ms":now-60_000,"last_content_at_ms":now-1_000
        })),
    );
    let snapshot = rt
        .work
        .llm_runner_status_override
        .lock()
        .unwrap()
        .clone()
        .unwrap();
    rt.remember_broca_step(
        task_id,
        Some("run_model_progress"),
        snapshot.state,
        snapshot.step,
    );
    let task = rt.store.get_task(task_id).unwrap().unwrap();
    let observation = json!({"quiet_ms":30*60_000,"expected":{},"next":{"verdict":{
        "observedAt":now,"evidence":{"modelSilence":{"attempt":0,"since":now-31*60_000}}
    }}});
    assert_eq!(
        rt.work
            .send_worker_stall_observation(
                rt.work_context().ports,
                &task,
                format!("worker-stall-{task_id}-old"),
                "Worker looks stalled.",
                &[StallKind::NoProgress],
                Some(observation)
            )
            .await,
        prefrontal_base::worker_liveness::worker_liveness_service_watch::StallNoticeOutcome::Failed
    );
    assert!(stall_notices(&rt, task_id).is_empty());
}

#[tokio::test]
async fn stall_notice_store_recheck_drops_notice_after_activity_resumes() {
    use crate::worker_liveness::stall_watchdog::ProgressProbe;
    let rt = runtime();
    let task_id = "bg_stall_durable_activity";
    let now = STALL_WATCH_NOW;
    seed_stall_watch_worker(&rt, task_id, 4 * 3_600_000, ProgressProbe::default(), None);
    script_stall_watch_broca_step(&rt, task_id, None);
    let effect_id = format!("worker-stall-{task_id}-queued");
    let mut input = RecordIntentInput {
            effect_id:effect_id.clone(),task_id:Some(task_id.into()),effect_type:"notify_parent".into(),
            target_session:Some(format!("ses_parent_{task_id}")),owner_provider:"prov-stall-watch".into(),intent_epoch:0,
            transport:None,reconcile_deadline:None,
            payload_json:json!({"worker_stall":["no_progress"],"stall_watch":{"quiet_ms":10*60_000,"next":{"verdict":{"observedAt":now,"evidence":{"modelSilence":{"attempt":0,"since":now-11*60_000}}}}}}).to_string(),
        };
    rt.store.record_intent(&input, now).unwrap();
    assert!(
        rt.store
            .recheck_worker_stall_notice(&effect_id, now)
            .unwrap(),
        "a silent live source is deliverable"
    );
    rt.store
        .record_worker_model_content(task_id, "run_obsolete", now + 1_000)
        .unwrap();
    assert!(
        rt.store
            .recheck_worker_stall_notice(&effect_id, now)
            .unwrap(),
        "another run cannot refresh this worker's activity"
    );
    rt.store
        .record_worker_model_content(task_id, "run_model_progress", now + 1_000)
        .unwrap();
    rt.store
        .record_worker_model_content(task_id, "run_model_progress", now - 60 * 60_000)
        .unwrap();
    assert_eq!(
        rt.store
            .task_run_heartbeat(task_id)
            .unwrap()
            .unwrap()
            .last_model_content_at,
        Some(now + 1_000)
    );
    assert!(rt
        .store
        .get_task(task_id)
        .unwrap()
        .unwrap()
        .progress_json
        .as_deref()
        .is_none_or(|raw| !raw.contains("modelContent")));
    assert!(!rt
        .store
        .recheck_worker_stall_notice(&effect_id, now + 2_000)
        .unwrap());
    let retired = rt.store.get_intent(&effect_id).unwrap().unwrap();
    assert_eq!(retired.status, EffectStatus::Superseded);
    assert!(retired.next_reconcile_at.is_none());
    assert!(
        !rt.store
            .recheck_worker_stall_notice(&effect_id, now + 3_600_000)
            .unwrap(),
        "aging activity must not revive the stale text"
    );
    input.effect_id.push_str("-legacy");
    input.payload_json = json!({"worker_stall":["no_progress"]}).to_string();
    rt.store.record_intent(&input, now).unwrap();
    assert!(
        !rt.store
            .recheck_worker_stall_notice(&input.effect_id, now + 3 * 3_600_000)
            .unwrap(),
        "a legacy notice uses its creation time as the quiet-window anchor"
    );
}

#[tokio::test]
async fn stall_notice_inbox_recheck_drops_queued_notice_after_model_content() {
    use crate::worker_liveness::stall_watchdog::ProgressProbe;
    use prefrontal_core_store::inbox::{ActivityObservation, ClaimReply, ClaimTrigger, InboxClaim};
    let rt = runtime();
    let task_id = "bg_stall_inbox_model_activity";
    let now = STALL_WATCH_NOW;
    seed_stall_watch_worker(
        &rt,
        task_id,
        4 * 3_600_000,
        ProgressProbe {
            worktree_present: true,
            ..Default::default()
        },
        None,
    );
    script_stall_watch_broca_step(
        &rt,
        task_id,
        Some(json!({
            "step_id":166,"started_at_ms":now-31*60_000,"attempt":0,"attempt_started_at_ms":now-31*60_000
        })),
    );
    assert_eq!(
        rt.work
            .worker_liveness_run_stall_watchdog(rt.work_context().ports, now)
            .await,
        1
    );
    let notice = &stall_notices(&rt, task_id)[0].0;
    let item = rt
        .store
        .inbox_core_item_by_source("worker_stall_notice", "key", notice)
        .unwrap()
        .unwrap();
    rt.store
        .record_worker_model_content(task_id, "run_model_progress", now + 1_000)
        .unwrap();
    assert_eq!(
        rt.store
            .task_run_heartbeat(task_id)
            .unwrap()
            .unwrap()
            .last_model_content_at,
        Some(now + 1_000)
    );
    assert!(rt
        .store
        .get_task(task_id)
        .unwrap()
        .unwrap()
        .progress_json
        .as_deref()
        .is_none_or(|raw| !raw.contains("modelContent")));
    let result = rt
        .store
        .inbox_claim(&InboxClaim {
            target: item.target.clone(),
            candidate_ids: vec![item.item_id],
            trigger: ClaimTrigger::Wake,
            expected_residence_epoch: 1,
            observation: ActivityObservation {
                boot_id: "stall-resumed".into(),
                sequence: now + 2_000,
                idle: true,
                capabilities: json!({}),
            },
            ride_only_ids: vec![],
            now_ms: now + 2_000,
        })
        .unwrap();
    assert!(
        !matches!(result, ClaimReply::Claimed(_)),
        "a queued silence notice must not survive new model content: {result:?}"
    );
}

#[tokio::test]
async fn stall_watchdog_broca_advancing_content_is_progress_without_edits() {
    use crate::worker_liveness::stall_watchdog::ProgressProbe;
    let rt = runtime();
    let task_id = "bg_model_content";
    let now = STALL_WATCH_NOW;
    seed_stall_watch_worker(
        &rt,
        task_id,
        4 * 3_600_000,
        ProgressProbe {
            worktree_present: true,
            ..Default::default()
        },
        None,
    );
    for at in [now, now + 11 * 60_000] {
        script_stall_watch_broca_step(
            &rt,
            task_id,
            Some(json!({
                "step_id": 1, "started_at_ms": now - 3 * 3_600_000,
                "attempt": 0, "attempt_started_at_ms": now - 3 * 3_600_000,
                "last_content_at_ms": at - 1_000
            })),
        );
        assert_eq!(
            rt.work
                .worker_liveness_run_stall_watchdog(rt.work_context().ports, at)
                .await,
            0
        );
        assert!(stall_watch_of(&rt, task_id).verdict.is_none());
    }
    assert!(stall_notices(&rt, task_id).is_empty());
    assert_stall_watch_is_report_only(&rt, task_id);
}

/// Status probes retain their backstop cadence. Transcript wire-read sharing is
/// exercised through the shared-view transport tests, not this scripted reader.
#[tokio::test]
async fn stall_watchdog_reads_event_served_broca_status_only_at_the_backstop() {
    use crate::bus::broca_run_events::{RunEventKind, RunEventNotice};
    use crate::worker_liveness::stall_watchdog::ProgressProbe;
    let rt = runtime();
    let task_id = "bg_event_served";
    let session_id = format!("ses_{task_id}");
    let now = STALL_WATCH_NOW;
    seed_stall_watch_worker(
        &rt,
        task_id,
        4 * 3_600_000,
        ProgressProbe {
            worktree_present: true,
            ..Default::default()
        },
        None,
    );
    // The model is streaming: its step's newest content is a second old for the
    // whole test, which stays well inside the ten-minute model-silence bound.
    script_stall_watch_broca_step(
        &rt,
        task_id,
        Some(json!({
            "step_id": 1, "started_at_ms": now - 3_600_000,
            "attempt": 0, "attempt_started_at_ms": now - 3_600_000,
            "last_content_at_ms": now - 1_000
        })),
    );
    // The status sweep has noted the worker and read it once; run events serve it.
    let task = rt.store.get_task(task_id).unwrap().unwrap();
    let session_ref = crate::bus::broca_run_events::session_ref_for(
        &task_project_root(&rt.core_ctx.project_root, &task),
        &session_id,
    );
    let hub = &rt.core_ctx.broca_run_events;
    hub.attached();
    hub.note_worker(&session_ref, &session_id, "substrate:broca");
    // The sweep also notes the run core's state names, which this run's events are for.
    hub.note_worker_run(&session_ref, Some("run_model_progress"));
    assert!(
        hub.worker_status_due(&session_ref, true),
        "the first sweep reads it"
    );
    let progress = |seq| RunEventNotice {
        kind: if seq == 1 {
            RunEventKind::Started
        } else {
            RunEventKind::Progress
        },
        run_id: "run_model_progress".into(),
        session_ref: session_ref.clone(),
        epoch: "lineage-1".into(),
        seq,
        event_key: format!("{seq:064x}"),
    };
    assert!(hub.apply(&progress(1)));
    let reads = |rt: &ManagerRuntime| {
        (
            rt.work
                .pause_ingress_probe
                .status_reads
                .load(Ordering::SeqCst),
            rt.work
                .pause_ingress_probe
                .transcript_reads
                .load(Ordering::SeqCst),
        )
    };
    let mut seen = Vec::new();
    for minute in 0..7 {
        if minute == 3 {
            // A beat alone supplies no transcript or step evidence.
            assert!(hub.apply(&progress(2)));
        }
        assert_eq!(
            rt.work
                .worker_liveness_run_stall_watchdog(rt.work_context().ports, now + minute * 60_000)
                .await,
            0
        );
        seen.push(reads(&rt).0);
    }
    // Status refreshes at minute five, not on the progress beat.
    assert_eq!(seen, [1, 1, 1, 1, 1, 2, 2], "status reads after each pass");
    assert!(stall_notices(&rt, task_id).is_empty());
    assert!(stall_watch_of(&rt, task_id).verdict.is_none());
}

#[tokio::test(start_paused = true)]
async fn flowing_worker_events_bound_status_and_transcript_probes() {
    use crate::bus::broca_run_events::{RunEventKind, RunEventNotice};
    use crate::worker_liveness::stall_watchdog::ProgressProbe;
    const WORKERS: usize = 4;
    const MINUTES: i64 = 20;
    let rt = runtime();
    let now = STALL_WATCH_NOW;
    rt.core_ctx.broca_run_events.attached();
    let mut sessions = Vec::new();
    for worker in 0..WORKERS {
        let task_id = format!("bg_flowing_{worker}");
        seed_stall_watch_worker(
            &rt,
            &task_id,
            60_000,
            ProgressProbe {
                worktree_present: true,
                last_file_change_at: Some(now),
                ..Default::default()
            },
            None,
        );
        // Older Broca replies can omit step telemetry. Its absence must not turn
        // an otherwise healthy event-served worker into a per-minute poll.
        script_stall_watch_broca_step(&rt, &task_id, None);
        let session_id = format!("ses_{task_id}");
        let task = rt.store.get_task(&task_id).unwrap().unwrap();
        let session_ref = crate::bus::broca_run_events::session_ref_for(
            &task_project_root(&rt.core_ctx.project_root, &task),
            &session_id,
        );
        rt.work
            .poll_one_session(rt.owned_work_ports(), &session_id, "substrate:broca")
            .await;
        sessions.push((session_id, session_ref));
    }
    for tick in 0..MINUTES * 2 {
        let elapsed = tick * 30_000;
        for (session_id, session_ref) in &sessions {
            assert!(rt.core_ctx.broca_run_events.apply(&RunEventNotice {
                kind: if tick == 0 {
                    RunEventKind::Started
                } else {
                    RunEventKind::Progress
                },
                run_id: "run_model_progress".into(),
                session_ref: session_ref.clone(),
                epoch: "flowing-epoch".into(),
                seq: tick as u64 + 1,
                event_key: format!("{:064x}", tick + 1),
            }));
            assert!(!rt
                .core_ctx
                .broca_run_events
                .worker_status_due(session_ref, true));
            rt.work
                .poll_one_session(rt.owned_work_ports(), session_id, "substrate:broca")
                .await;
        }
        assert_eq!(
            rt.work
                .worker_liveness_run_stall_watchdog(rt.work_context().ports, now + elapsed)
                .await,
            0
        );
        rt.work
            .worker_liveness_run_worker_post_prompt_liveness(rt.work_context().ports, now + elapsed)
            .await;
        rt.work
            .worker_liveness_run_unconditional_completion_sweep(
                rt.work_context().ports,
                now + elapsed,
            )
            .await;
        tokio::time::advance(std::time::Duration::from_secs(30)).await;
    }
    let status = rt
        .work
        .pause_ingress_probe
        .status_reads
        .load(Ordering::SeqCst);
    let transcript = rt
        .work
        .pause_ingress_probe
        .transcript_reads
        .load(Ordering::SeqCst);
    eprintln!("flowing worker probes over {MINUTES} minutes: {status} status, {transcript} transcript reads for {WORKERS} workers");
    // One registration read plus one initial watchdog observation and one
    // telemetry probe per five minutes. Beats carry no step or tool timestamps.
    let bound = WORKERS * 5;
    assert!(
        status <= bound,
        "{status} status reads exceed {bound} for {WORKERS} workers over {MINUTES} minutes"
    );
    assert!(
        transcript <= bound,
        "{transcript} transcript reads exceed {bound}"
    );
    assert!(
        status > 0 && transcript > 0,
        "the real observation paths must execute"
    );
}

#[tokio::test(start_paused = true)]
async fn worker_skipped_marker_reconciles_once_without_claiming_event_flow() {
    use crate::bus::broca_run_events::{RunEventKind, RunEventNotice, SkippedNotice};
    use crate::worker_liveness::stall_watchdog::ProgressProbe;
    let rt = runtime();
    let task_id = "bg_skipped_worker";
    let session_id = format!("ses_{task_id}");
    seed_stall_watch_worker(&rt, task_id, 60_000, ProgressProbe::default(), None);
    script_stall_watch_broca_step(&rt, task_id, None);
    let task = rt.store.get_task(task_id).unwrap().unwrap();
    let session_ref = crate::bus::broca_run_events::session_ref_for(
        &task_project_root(&rt.core_ctx.project_root, &task),
        &session_id,
    );
    let hub = &rt.core_ctx.broca_run_events;
    hub.attached();
    rt.work
        .poll_one_session(rt.owned_work_ports(), &session_id, "substrate:broca")
        .await;
    assert_eq!(
        rt.work
            .pause_ingress_probe
            .status_reads
            .load(Ordering::SeqCst),
        1
    );
    let run_event = |kind, seq| RunEventNotice {
        kind,
        run_id: "run_model_progress".into(),
        session_ref: session_ref.clone(),
        epoch: "worker-gap".into(),
        seq,
        event_key: format!("{seq:064x}"),
    };
    hub.apply(&run_event(RunEventKind::Started, 1));
    hub.take_worker_wakes();
    assert!(hub.worker_event_served(&session_ref));
    let before_marker = hub.session_change_count(&session_ref);
    let marker = SkippedNotice {
        session_ref: session_ref.clone(),
        epoch: "worker-gap".into(),
        seq: 2,
        event_key: format!("{:064x}", 2),
    };
    assert!(hub.apply_skipped(&marker));
    assert_eq!(
        hub.take_worker_wakes().0,
        vec![(session_id.clone(), "substrate:broca".into())]
    );
    assert!(!hub.worker_event_served(&session_ref));
    assert_eq!(hub.session_change_count(&session_ref), before_marker + 1);
    rt.work
        .poll_one_session(rt.owned_work_ports(), &session_id, "substrate:broca")
        .await;
    rt.work
        .poll_one_session(rt.owned_work_ports(), &session_id, "substrate:broca")
        .await;
    assert_eq!(
        rt.work
            .pause_ingress_probe
            .status_reads
            .load(Ordering::SeqCst),
        2,
        "one reconcile read"
    );
    assert!(
        !hub.worker_event_served(&session_ref),
        "a read cannot turn a gap into a heartbeat"
    );
    assert!(!hub.apply_skipped(&marker));
    assert_eq!(hub.take_worker_wakes(), (vec![], vec![]));
    rt.work
        .poll_one_session(rt.owned_work_ports(), &session_id, "substrate:broca")
        .await;
    assert_eq!(
        rt.work
            .pause_ingress_probe
            .status_reads
            .load(Ordering::SeqCst),
        2
    );
    assert!(!hub.worker_event_served(&session_ref));
    assert!(hub.apply(&run_event(RunEventKind::Progress, 3)));
    assert!(
        hub.worker_event_served(&session_ref),
        "a real progress event restores flow"
    );
    rt.work
        .poll_one_session(rt.owned_work_ports(), &session_id, "substrate:broca")
        .await;
    assert_eq!(
        rt.work
            .pause_ingress_probe
            .status_reads
            .load(Ordering::SeqCst),
        2
    );
}

#[tokio::test]
async fn stall_watchdog_keeps_the_no_progress_rule_during_an_active_model_retry() {
    use crate::worker_liveness::stall_watchdog::ProgressProbe;
    let rt = runtime();
    let task_id = "bg_model_reasoning";
    let now = STALL_WATCH_NOW;
    seed_stall_watch_worker(
        &rt,
        task_id,
        4 * 3_600_000,
        ProgressProbe {
            worktree_present: true,
            ..Default::default()
        },
        None,
    );
    script_stall_watch_broca_step(
        &rt,
        task_id,
        Some(json!({
            "step_id": 1, "started_at_ms": now - 3 * 3_600_000,
            "attempt": 2, "attempt_started_at_ms": now - 22 * 60_000
        })),
    );
    assert_eq!(
        rt.work
            .worker_liveness_run_stall_watchdog(rt.work_context().ports, now)
            .await,
        1
    );
    let notices = stall_notices(&rt, task_id);
    assert_eq!(notices.len(), 1);
    assert!(notices[0]
        .1
        .contains("No tool or model activity, commit or worktree change for at least 2h"));
    assert_stall_watch_is_report_only(&rt, task_id);
}

#[tokio::test(start_paused = true)]
async fn flowing_progress_beats_keep_a_quiet_active_model_step_live() {
    use crate::bus::broca_run_events::{RunEventKind, RunEventNotice};
    use crate::worker_liveness::stall_watchdog::ProgressProbe;
    let rt = runtime();
    let task_id = "bg_heartbeat_stall";
    let session_id = format!("ses_{task_id}");
    let now = STALL_WATCH_NOW;
    seed_stall_watch_worker(
        &rt,
        task_id,
        60_000,
        ProgressProbe {
            worktree_present: true,
            last_file_change_at: Some(now),
            ..Default::default()
        },
        None,
    );
    script_stall_watch_broca_step(
        &rt,
        task_id,
        Some(json!({
            "step_id": 1, "started_at_ms": now - 60_000,
            "attempt": 0, "attempt_started_at_ms": now - 60_000,
            "last_content_at_ms": now - 1_000
        })),
    );
    let task = rt.store.get_task(task_id).unwrap().unwrap();
    let session_ref = crate::bus::broca_run_events::session_ref_for(
        &task_project_root(&rt.core_ctx.project_root, &task),
        &session_id,
    );
    rt.core_ctx.broca_run_events.attached();
    rt.core_ctx
        .broca_run_events
        .note_worker(&session_ref, &session_id, "substrate:broca");
    assert!(rt
        .core_ctx
        .broca_run_events
        .worker_status_due(&session_ref, true));
    for minute in 0..=10 {
        rt.core_ctx.broca_run_events.apply(&RunEventNotice {
            kind: if minute == 0 {
                RunEventKind::Started
            } else {
                RunEventKind::Progress
            },
            run_id: "run_model_progress".into(),
            session_ref: session_ref.clone(),
            epoch: "heartbeat-stall".into(),
            seq: minute + 1,
            event_key: format!("{minute:064x}"),
        });
        let notices = rt
            .work
            .worker_liveness_run_stall_watchdog(
                rt.work_context().ports,
                now + minute as i64 * 60_000,
            )
            .await;
        assert_eq!(notices, 0, "minute {minute}");
        tokio::time::advance(std::time::Duration::from_secs(60)).await;
    }
    assert!(stall_watch_of(&rt, task_id).verdict.is_none());
    assert!(stall_notices(&rt, task_id).is_empty());
    assert_stall_watch_is_report_only(&rt, task_id);
}

#[tokio::test]
async fn stall_watchdog_does_not_report_silence_while_broca_reports_an_active_run() {
    use crate::worker_liveness::stall_watchdog::ProgressProbe;
    let now = STALL_WATCH_NOW;
    for had_content in [false, true] {
        let rt = runtime();
        let task_id = "bg_model_silent";
        seed_stall_watch_worker(
            &rt,
            task_id,
            45 * 60_000,
            ProgressProbe {
                worktree_present: true,
                ..Default::default()
            },
            None,
        );
        let mut step = json!({
            "step_id": 1, "started_at_ms": now - 40 * 60_000,
            "attempt": 3, "attempt_started_at_ms": now - 31 * 60_000
        });
        if had_content {
            step["last_content_at_ms"] = json!(now - 11 * 60_000);
        }
        script_stall_watch_broca_step(&rt, task_id, Some(step));
        assert_eq!(
            rt.work
                .worker_liveness_run_stall_watchdog(rt.work_context().ports, now)
                .await,
            0
        );
        assert!(stall_watch_of(&rt, task_id).verdict.is_none());
        assert!(stall_notices(&rt, task_id).is_empty());
        assert_stall_watch_is_report_only(&rt, task_id);
    }
}

#[tokio::test]
async fn stall_watchdog_broca_absent_step_clears_cached_telemetry_and_falls_back() {
    use crate::worker_liveness::stall_watchdog::ProgressProbe;
    let rt = runtime();
    let task_id = "bg_model_absent";
    let now = STALL_WATCH_NOW;
    seed_stall_watch_worker(
        &rt,
        task_id,
        4 * 3_600_000,
        ProgressProbe {
            worktree_present: true,
            ..Default::default()
        },
        None,
    );
    script_stall_watch_broca_step(
        &rt,
        task_id,
        Some(json!({
            "step_id": 1, "started_at_ms": now - 3 * 3_600_000,
            "attempt": 0, "attempt_started_at_ms": now - 3 * 3_600_000,
            "last_content_at_ms": now - 1_000
        })),
    );
    assert_eq!(
        rt.work
            .worker_liveness_run_stall_watchdog(rt.work_context().ports, now)
            .await,
        0
    );
    script_stall_watch_broca_step(&rt, task_id, None);
    assert_eq!(
        rt.work
            .worker_liveness_run_stall_watchdog(rt.work_context().ports, now + 60_000)
            .await,
        0,
        "missing telemetry does not erase recently observed model activity"
    );
    assert!(rt
        .broca_step_for_task(task_id, Some("run_model_progress"))
        .is_none());
    assert_eq!(
        rt.work
            .worker_liveness_run_stall_watchdog(
                rt.work_context().ports,
                now + 2 * 3_600_000 + 60_000
            )
            .await,
        1
    );
    let notices = stall_notices(&rt, task_id);
    assert_eq!(notices.len(), 1);
    assert!(notices[0]
        .1
        .contains("No tool or model activity, commit or worktree change for at least 2h"));
    assert!(!notices[0].1.contains("model has produced no output"));
    assert_stall_watch_is_report_only(&rt, task_id);
}

#[tokio::test]
async fn stall_watchdog_ignores_broca_step_for_other_substrates_or_runs() {
    use crate::worker_liveness::stall_watchdog::ProgressProbe;
    let rt = runtime();
    let task_id = "bg_model_wrong_owner";
    seed_stall_watch_worker(
        &rt,
        task_id,
        4 * 3_600_000,
        ProgressProbe {
            worktree_present: true,
            ..Default::default()
        },
        None,
    );
    rt.store
        .set_task_substrate_run_json(
            task_id,
            Some("{\"active_run_id\":\"run_model_progress\"}"),
            STALL_WATCH_NOW,
        )
        .unwrap();
    let snapshot = crate::llm_runner_consumer::decode_run_status_reply_for_test(json!({
        "state": "active", "step": {
            "step_id": 1, "started_at_ms": STALL_WATCH_NOW - 3 * 3_600_000,
            "attempt": 0, "attempt_started_at_ms": STALL_WATCH_NOW - 3 * 3_600_000,
            "last_content_at_ms": STALL_WATCH_NOW - 1_000
        }
    }));
    rt.remember_broca_step(
        task_id,
        Some("run_model_progress"),
        snapshot.state,
        snapshot.step.clone(),
    );
    assert_eq!(
        rt.work
            .worker_liveness_run_stall_watchdog(rt.work_context().ports, STALL_WATCH_NOW)
            .await,
        1,
        "OpenCode keeps the activity-based rule even if a Broca reading exists"
    );
    assert!(
        rt.broca_step_for_task(task_id, Some("run_new")).is_none(),
        "another run cannot borrow the old step"
    );
    assert!(
        rt.broca_step_for_task(task_id, Some("run_model_progress"))
            .is_none(),
        "mismatched cache entries are evicted"
    );
    assert_stall_watch_is_report_only(&rt, task_id);
}

#[tokio::test]
async fn stall_watchdog_confirms_unsampled_edits_before_declaring_no_progress() {
    use crate::worker_liveness::stall_watchdog::{ProgressProbe, StallWatchdogConfig};
    let rt = runtime();
    let task_id = "bg_unsampled_edit";
    let probe = seed_stall_watch_worker(
        &rt,
        task_id,
        4 * 3_600_000,
        ProgressProbe {
            worktree_present: true,
            ..Default::default()
        },
        None,
    );
    *probe.confirmed_progress.lock().unwrap() = Some(ProgressProbe {
        worktree_present: true,
        last_file_change_at: Some(STALL_WATCH_NOW - 1_000),
        ..Default::default()
    });
    let task = rt.store.get_task(task_id).unwrap().unwrap();
    assert!(
        !rt.work
            .observe_worker_stall(
                rt.work_context().ports,
                &task,
                &StallWatchdogConfig::default(),
                STALL_WATCH_NOW
            )
            .await
    );
    assert!(stall_notices(&rt, task_id).is_empty());
    assert!(stall_watch_of(&rt, task_id).verdict.is_none());
    assert_eq!(probe.process_calls.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn stall_watchdog_terminal_task_with_recent_cleanup_update_produces_no_notice() {
    use crate::worker_liveness::stall_watchdog::{ProgressProbe, StallWatchdogConfig};
    // Exercise each exclusion independently, including a finalized row whose
    // lifecycle snapshot still says running. Cleanup uses its real writer.
    for (state, recovery, finalized) in [
        ("completed", "live", false),
        ("error", "live", false),
        ("cancelled", "live", false),
        ("interrupt", "live", false),
        ("running", "terminal", false),
        ("running", "live", true),
    ] {
        let rt = runtime();
        let task_id = "bg_terminal_cleanup_stall";
        seed_stall_watch_worker(
            &rt,
            task_id,
            4 * 3_600_000,
            ProgressProbe {
                worktree_present: true,
                last_file_change_at: Some(STALL_WATCH_NOW - 3 * 3_600_000),
                ..Default::default()
            },
            None,
        );
        rusqlite::Connection::open(&rt.core_ctx.sqlite_path)
            .unwrap()
            .execute(
                "UPDATE manager_task SET task_state=?2,status_snapshot=?2,recovery_state=?3,
                 completed_at=?4,finalized_at=?5 WHERE background_task_id=?1",
                rusqlite::params![
                    task_id,
                    state,
                    recovery,
                    STALL_WATCH_NOW - 60_000,
                    finalized.then_some(STALL_WATCH_NOW - 30_000)
                ],
            )
            .unwrap();
        let before = rt.store.get_task(task_id).unwrap().unwrap();
        let mut worktree: Value =
            serde_json::from_str(before.worktree_json.as_deref().unwrap()).unwrap();
        worktree["cleanupFailedAt"] = json!(STALL_WATCH_NOW);
        worktree["cleanupError"] = json!("uncommitted_changes_kept");
        assert!(matches!(
            rt.store
                .set_worktree(
                    task_id,
                    &{
                        let raw = &worktree.to_string();
                        let mut worktree: serde_json::Value = serde_json::from_str(raw).unwrap();
                        let object = worktree.as_object_mut().unwrap();
                        object
                            .entry("projectId")
                            .or_insert(serde_json::json!("fixture-project"));
                        object
                            .entry("projectIdProvisional")
                            .or_insert(serde_json::json!(false));
                        object
                            .entry("projectIdProvisionalSince")
                            .or_insert(serde_json::Value::Null);
                        worktree.to_string()
                    },
                    before.worktree_version,
                    STALL_WATCH_NOW
                )
                .unwrap(),
            WorktreeCasOutcome::Applied { .. }
        ));
        let task = rt.store.get_task(task_id).unwrap().unwrap();
        assert_eq!(task.time_updated, STALL_WATCH_NOW);
        assert_eq!(task.task_state, before.task_state);
        // Call the observation arm too: a pass's population filter must not
        // be the only defense against a stale caller's row snapshot.
        assert!(
            !rt.work
                .observe_worker_stall(
                    rt.work_context().ports,
                    &task,
                    &StallWatchdogConfig::default(),
                    STALL_WATCH_NOW
                )
                .await
        );
        // The pass evicts nonrunning progress-cache entries. Check before
        // that eviction so it cannot conceal an erroneous terminal probe.
        assert!(
            rt.work
                .stall_watchdog
                .cached_progress(task_id, STALL_WATCH_NOW)
                .is_none(),
            "terminal/finalized sources must not be probed: {state}/{recovery}/{finalized}"
        );
        assert_eq!(
            rt.work
                .worker_liveness_run_stall_watchdog(rt.work_context().ports, STALL_WATCH_NOW)
                .await,
            0
        );
        assert!(stall_notices(&rt, task_id).is_empty());
        assert_eq!(
            rt.store.get_task(task_id).unwrap().unwrap().progress_json,
            task.progress_json
        );
    }
}

#[tokio::test]
async fn stall_watchdog_notifies_once_with_evidence_and_a_new_call_resets_the_tool_rule() {
    use crate::worker_liveness::stall_watchdog::{
        CommitStamp, ProcessEvidence, ProgressProbe, StallKind,
    };
    let rt = runtime();
    let task_id = "bg_stall_hung_test";
    let now = STALL_WATCH_NOW;
    let probe = seed_stall_watch_worker(
        &rt,
        task_id,
        4 * 3_600_000,
        ProgressProbe {
            worktree_present: true,
            last_commit: Some(CommitStamp {
                at: now - 3 * 3_600_000,
                subject: "mason: wire the provider check".into(),
            }),
            last_file_change_at: Some(now - 3 * 3_600_000 + 3 * 60_000),
            unavailable: None,
        },
        Some(ProcessEvidence {
            pid: 83924,
            command: "bun test packages/core -t provider-proven".into(),
            cpu_percent: 95.0,
            elapsed_ms: 71 * 60_000,
            has_children: false,
            output_written_at: Some(now - 71 * 60_000),
            waiting_for_compile_slot: false,
            build_slots: None,
        }),
    );
    stall_watch_transcript(
        &rt,
        task_id,
        Some("call_hung"),
        Some(now - 71 * 60_000),
        "bun test packages/core -t provider-proven",
    );

    assert_eq!(
        rt.work
            .worker_liveness_run_stall_watchdog(rt.work_context().ports, now)
            .await,
        1
    );
    let notices = stall_notices(&rt, task_id);
    assert_eq!(notices.len(), 1, "{notices:?}");
    let (effect_id, text) = &notices[0];
    assert_eq!(
        effect_id,
        &format!("worker-stall-{task_id}-call_hung:tool_call.1")
    );
    for expected in [
        "<system-reminder>",
        &format!("Worker {task_id} looks stalled"),
        "in `bash` for 71 min running `bun test packages/core -t provider-proven`",
        "pid 83924",
        "~95% CPU for 71 min with no child processes",
        "no new output for 71 min",
        "last commit",
        "(3h ago, \"mason: wire the provider check\")",
        "last file change",
        "kill pid 83924",
        "work(action=\"cancel\"",
        "Core does not kill processes or cancel tasks on its own.",
    ] {
        assert!(text.contains(expected), "missing {expected:?} in {text}");
    }
    let watch = stall_watch_of(&rt, task_id);
    let verdict = watch.verdict.expect("the finding is recorded on the task");
    // The 71-minute call is long, but its start is newer than the two-hour
    // no-activity threshold even though its last edit and commit are older.
    assert_eq!(verdict.kinds, vec![StallKind::ToolCall]);
    assert_eq!(
        probe.process_calls.load(Ordering::SeqCst),
        1,
        "evidence is gathered once"
    );

    // The next tick sees the same call still stalled and says nothing more.
    assert_eq!(
        rt.work
            .worker_liveness_run_stall_watchdog(rt.work_context().ports, now + 60_000)
            .await,
        0
    );
    assert_eq!(stall_notices(&rt, task_id).len(), 1);
    assert_eq!(
        probe.process_calls.load(Ordering::SeqCst),
        1,
        "no second evidence pass"
    );

    // `work show` carries the finding.
    let task = rt.store.get_task(task_id).unwrap().unwrap();
    let liveness = rt.work.worker_liveness_for_task(&task, now + 60_000);
    let (status, summary) = liveness
        .stall
        .clone()
        .expect("work show projects the finding");
    assert_eq!(status, "possibly_stalled");
    assert!(summary.contains("pid 83924"), "{summary}");
    let mut shown = json!({ "executions": [{ "backgroundTaskId": task_id }] });
    crate::task_lifecycle::worker_visibility::merge_liveness(
        &mut shown["executions"][0],
        &liveness,
    );
    let rendered = work_view_render::dispatch(
        work_view_render::OP_RENDER_SHOW,
        &json!({ "value": shown, "now_ms": now + 60_000 }),
    )
    .unwrap();
    let rendered = rendered["rendered_text"].as_str().unwrap();
    assert!(
        rendered.contains("possibly stalled: long tool call: it has been in `bash`"),
        "{rendered}"
    );

    // A new call starts the tool rule over: no notice while it is young (the task-wide
    // no-progress notice is not repeated for it), one once it too passes 30 minutes.
    stall_watch_transcript(
        &rt,
        task_id,
        Some("call_next"),
        Some(now + 2 * 60_000),
        "bun test packages/core -t other",
    );
    assert_eq!(
        rt.work
            .worker_liveness_run_stall_watchdog(rt.work_context().ports, now + 3 * 60_000)
            .await,
        0
    );
    assert_eq!(stall_notices(&rt, task_id).len(), 1);
    assert_eq!(
        rt.work
            .worker_liveness_run_stall_watchdog(rt.work_context().ports, now + 33 * 60_000)
            .await,
        1
    );
    let notices = stall_notices(&rt, task_id);
    assert_eq!(notices.len(), 2, "{notices:?}");
    assert_eq!(
        notices[1].0,
        format!("worker-stall-{task_id}-call_next:tool_call.1")
    );
    let item = rt
        .store
        .inbox_core_item_by_source("worker_stall_notice", "key", &notices[1].0)
        .unwrap()
        .unwrap();
    let result = rt
        .store
        .inbox_claim(&prefrontal_core_store::inbox::InboxClaim {
            target: item.target.clone(),
            candidate_ids: vec![item.item_id.clone()],
            trigger: prefrontal_core_store::inbox::ClaimTrigger::Wake,
            expected_residence_epoch: 1,
            observation: prefrontal_core_store::inbox::ActivityObservation {
                boot_id: "stall-episode".into(),
                sequence: STALL_WATCH_NOW,
                idle: true,
                capabilities: json!({}),
            },
            ride_only_ids: vec![],
            now_ms: STALL_WATCH_NOW + 1,
        })
        .unwrap();
    assert!(matches!(result,prefrontal_core_store::inbox::ClaimReply::Claimed(_)),"the new tool's notice must not retain the old tool's currentness identity: {result:?}; source={:?}",item.source);
}

#[tokio::test]
async fn stall_watchdog_newer_bash_closes_orphaned_read_for_notice_and_work_show() {
    use crate::worker_liveness::stall_watchdog::ProgressProbe;
    use prefrontal_core::manager::candidacy::{
        apply_event_to_candidacy, InFlightTool as ObservedTool, SessionCandidacy,
    };
    use prefrontal_core::manager::canonical::CanonicalEvent;
    let now = STALL_WATCH_NOW;
    for latest_state in [ToolCallState::Running, ToolCallState::Completed] {
        let rt = runtime();
        let task_id = "bg_orphaned_read";
        seed_stall_watch_worker(
            &rt,
            task_id,
            50 * 60_000,
            ProgressProbe {
                worktree_present: true,
                last_file_change_at: Some(now - 15_000),
                ..Default::default()
            },
            None,
        );
        let session = format!("ses_{task_id}");
        let mut candidacy =
            SessionCandidacy::new(now - 50 * 60_000, "prov-stall-watch".into(), None);
        apply_event_to_candidacy(
            &mut candidacy,
            &CanonicalEvent::ToolCall {
                session_id: session.clone(),
                name: "bash".into(),
                input: json!({"command":"git status"}),
                message_id: Some("step".into()),
                part_id: Some("new_bash".into()),
            },
            now - 15_000,
        );
        // Reproduce a stale active read record alongside fresh lastToolCall evidence.
        candidacy.in_flight_tool = Some(ObservedTool {
            part_id: Some("old_read".into()),
            name: "read".into(),
            first_seen_ms: now - 32 * 60_000,
            active: true,
            closed_at_ms: None,
        });
        rt.work
            .insert_candidacy(rt.work_context().ports, session.clone(), candidacy);
        let messages = vec![
            CanonicalMessage {
                notice: false,
                message_id: None,
                role: "assistant".into(),
                parts: vec![CanonicalPart::ToolCall {
                    in_flight: None,
                    name: "read".into(),
                    input: json!({"path":"src/lib.rs"}),
                    state: Some(ToolCallState::Running),
                    call_id: Some("old_read".into()),
                    started_at: Some(now - 32 * 60_000),
                }],
                created_at: now - 33 * 60_000,
                completed_at: None,
                is_compaction: false,
                error: None,
                seq: Some("old_step".into()),
            },
            CanonicalMessage {
                notice: false,
                message_id: None,
                // A newer assistant step supersedes an orphan; siblings in one batch do not.
                role: "assistant".into(),
                parts: vec![CanonicalPart::ToolCall {
                    in_flight: None,
                    name: "bash".into(),
                    input: json!({"command":"git status"}),
                    state: Some(latest_state),
                    call_id: Some("new_bash".into()),
                    started_at: Some(now - 15_000),
                }],
                created_at: now - 15_000,
                completed_at: None,
                is_compaction: false,
                error: None,
                seq: Some("step".into()),
            },
        ];
        rt.work
            .unconditional_completion_sweep_transcripts
            .lock()
            .unwrap()
            .insert(session, messages);
        assert_eq!(
            rt.work
                .worker_liveness_run_stall_watchdog(rt.work_context().ports, now)
                .await,
            0
        );
        assert!(stall_notices(&rt, task_id).is_empty());
        assert!(stall_watch_of(&rt, task_id).verdict.is_none());
        let task = rt.store.get_task(task_id).unwrap().unwrap();
        // The store snapshot sees only the candidacy, whose stale read record still looks
        // active. The tail read below takes the host transcript and corrects the current call
        // the same way the watchdog does; that corrected value is what `work show` prints.
        let liveness = rt.work.worker_liveness_for_task(&task, now);
        assert_eq!(
            liveness.last_tool.as_ref().map(|(name, _)| name.as_str()),
            Some("bash")
        );
        let mut shown = json!({"executions": [{"backgroundTaskId": task_id}]});
        crate::task_lifecycle::worker_visibility::merge_liveness(
            &mut shown["executions"][0],
            &liveness,
        );
        rt.work.attach_in_flight_tails(&mut shown).await;
        let execution = &shown["executions"][0];
        if latest_state == ToolCallState::Running {
            assert_eq!(execution["runningToolCall"]["name"], "bash");
            assert_eq!(execution["runningToolCall"]["startedAtMs"], now - 15_000);
        } else {
            assert!(execution.get("runningToolCall").is_none());
        }
        let rendered = work_view_render::dispatch(
            work_view_render::OP_RENDER_SHOW,
            &json!({"value":shown, "now_ms":now}),
        )
        .unwrap();
        let text = rendered["rendered_text"].as_str().unwrap();
        assert!(!text.contains("in read for"), "{text}");
        assert!(!text.contains("possibly stalled"), "{text}");
    }
}

#[tokio::test]
async fn stall_watchdog_broca_live_rollover_clears_old_sighting_without_parent_notice() {
    use crate::worker_liveness::stall_watchdog::ProgressProbe;
    let rt = runtime();
    let task_id = "bg_broca_ordinal_rollover";
    let now = STALL_WATCH_NOW;
    let probe = seed_stall_watch_worker(
        &rt,
        task_id,
        63 * 60_000,
        ProgressProbe {
            worktree_present: true,
            last_file_change_at: Some(now - 8 * 60_000),
            ..Default::default()
        },
        None,
    );
    let fixture: Value = serde_json::from_str(include_str!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../prefrontal-core-module/tests/fixtures/stall-watchdog/broca-ordinal-rollover.json"
    )))
    .unwrap();
    let mut messages =
        crate::llm_runner_consumer::snapshot_from_inline_fixture(fixture["response"].clone())
            .unwrap()
            .messages;
    for message in &mut messages {
        message.created_at = now;
    }
    let session = format!("ses_{task_id}");
    rt.work
        .unconditional_completion_sweep_transcripts
        .lock()
        .unwrap()
        .insert(session.clone(), messages[..1].to_vec());
    // See the old call for 31 minutes, exactly as the live core's first-sighting
    // clock did. The next read has its result and the worker's later activity.
    assert_eq!(
        rt.work
            .worker_liveness_run_stall_watchdog(rt.work_context().ports, now - 31 * 60_000)
            .await,
        0
    );
    assert_eq!(
        rt.work
            .worker_liveness_run_stall_watchdog(rt.work_context().ports, now - 25 * 60_000)
            .await,
        0
    );
    assert!(stall_watch_of(&rt, task_id).first_sighting.is_some());
    rt.work
        .unconditional_completion_sweep_transcripts
        .lock()
        .unwrap()
        .insert(session, messages);
    assert_eq!(
        rt.work
            .worker_liveness_run_stall_watchdog(rt.work_context().ports, now)
            .await,
        0
    );
    assert!(stall_notices(&rt, task_id).is_empty());
    assert!(stall_watch_of(&rt, task_id).first_sighting.is_none());
    assert!(stall_watch_of(&rt, task_id).verdict.is_none());
    assert_eq!(
        probe.process_calls.load(Ordering::SeqCst),
        0,
        "a completed call needs no process probe"
    );
}

#[tokio::test]
async fn stall_watchdog_does_not_start_a_tool_clock_for_an_empty_proposal() {
    use crate::worker_liveness::stall_watchdog::ProgressProbe;
    use prefrontal_core::manager::candidacy::{InFlightTool as ObservedTool, SessionCandidacy};
    use prefrontal_core::manager::canonical::ToolCallState;
    let rt = runtime();
    let task_id = "bg_cut_off_edit";
    let now = STALL_WATCH_NOW;
    let probe = seed_stall_watch_worker(&rt, task_id, 29 * 60_000, ProgressProbe::default(), None);
    let session = format!("ses_{task_id}");
    let mut messages: Vec<CanonicalMessage> = serde_json::from_str(include_str!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../prefrontal-core-module/tests/fixtures/stall-watchdog/pending-empty-and-running.json"
    )))
    .unwrap();
    let shift = now - 28 * 60_000 - 1_000;
    messages[0].parts.retain(|part| {
        matches!(
            part,
            CanonicalPart::ToolCall {
                state: Some(ToolCallState::Pending),
                ..
            }
        )
    });
    messages[0].created_at += shift;
    let mut candidacy = SessionCandidacy::new(now - 29 * 60_000, "prov-stall-watch".into(), None);
    candidacy.in_flight_tool = Some(ObservedTool {
        part_id: Some("prt_streamed_edit".into()),
        name: "edit".into(),
        first_seen_ms: now - 28 * 60_000 + 100,
        active: true,
        closed_at_ms: None,
    });
    rt.work
        .insert_candidacy(rt.work_context().ports, session.clone(), candidacy);
    rt.work
        .unconditional_completion_sweep_transcripts
        .lock()
        .unwrap()
        .insert(session.clone(), messages);
    assert_eq!(
        rt.work
            .worker_liveness_run_stall_watchdog(rt.work_context().ports, now)
            .await,
        0
    );
    assert_eq!(
        probe.process_calls.load(Ordering::SeqCst),
        0,
        "there was no executing tool to probe"
    );
    assert!(stall_notices(&rt, task_id).is_empty());
    assert!(stall_watch_of(&rt, task_id).verdict.is_none());
    let task = rt.store.get_task(task_id).unwrap().unwrap();
    // The store snapshot sees only the candidacy's streamed edit. The tail read below
    // takes the host transcript, which shows the edit never received its input, and
    // omits the model proposal because it is not an executing call.
    let liveness = rt.work.worker_liveness_for_task(&task, now);
    let mut shown = json!({"executions": [{"backgroundTaskId":task_id}]});
    crate::task_lifecycle::worker_visibility::merge_liveness(
        &mut shown["executions"][0],
        &liveness,
    );
    rt.work.attach_in_flight_tails(&mut shown).await;
    assert!(shown["executions"][0].get("runningToolCall").is_none());
    let rendered = work_view_render::dispatch(
        work_view_render::OP_RENDER_SHOW,
        &json!({"value":shown, "now_ms":now}),
    )
    .unwrap();
    let text = rendered["rendered_text"].as_str().unwrap();
    assert!(!text.contains("tool call cut off before it ran"), "{text}");
    assert!(!text.contains("in edit for"), "{text}");
}

#[tokio::test]
async fn stall_watchdog_reports_a_call_queued_for_a_compile_slot_as_waiting_not_stalled() {
    use crate::worker_liveness::stall_watchdog::{
        BuildSlotDepth, BuildSlotHealth, BuildSlotHolder, BuildSlotObservation, ProcessEvidence,
        ProgressProbe, VerdictStatus,
    };
    let rt = runtime();
    let task_id = "bg_stall_slot_test";
    let now = STALL_WATCH_NOW;
    let probe = seed_stall_watch_worker(
        &rt,
        task_id,
        50 * 60_000,
        ProgressProbe {
            worktree_present: true,
            last_commit: None,
            last_file_change_at: Some(now - 45 * 60_000),
            unavailable: None,
        },
        Some(ProcessEvidence {
            pid: 4242,
            command: "prefrontal-build-slot rustc --emit=link".into(),
            cpu_percent: 0.0,
            elapsed_ms: 40 * 60_000,
            has_children: false,
            output_written_at: Some(now - 60_000),
            waiting_for_compile_slot: true,
            build_slots: Some(BuildSlotObservation {
                depth: Some(BuildSlotDepth {
                    waiters: 5,
                    holders: 2,
                }),
                holders: vec![BuildSlotHolder {
                    pid: 9000,
                    command: "sccache rustc --emit=link".into(),
                    cpu_time_ms: 100,
                    elapsed_ms: 40 * 60_000,
                }],
                health: BuildSlotHealth::Progressing,
                idle_since: None,
                gap: None,
            }),
        }),
    );
    stall_watch_transcript(
        &rt,
        task_id,
        Some("call_cargo"),
        Some(now - 40 * 60_000),
        "cargo test -p prefrontal-core-module",
    );

    assert_eq!(
        rt.work
            .worker_liveness_run_stall_watchdog(rt.work_context().ports, now)
            .await,
        0,
        "healthy backpressure never wakes the head"
    );
    assert!(stall_notices(&rt, task_id).is_empty());
    assert!(
        stall_watch_of(&rt, task_id).notices.is_empty(),
        "a suppressed wake must not consume the notice budget"
    );
    assert_eq!(
        rt.work
            .worker_liveness_run_stall_watchdog(rt.work_context().ports, now + 60_000)
            .await,
        0
    );
    let verdict = stall_watch_of(&rt, task_id)
        .verdict
        .expect("the wait is recorded");
    assert_eq!(verdict.status, VerdictStatus::WaitingForCompileSlot);
    let task = rt.store.get_task(task_id).unwrap().unwrap();
    let (status, summary) = rt.work.worker_liveness_for_task(&task, now).stall.unwrap();
    assert_eq!(status, "waiting_for_compile_slot");
    assert!(summary.contains("queued for a build slot"), "{summary}");
    assert!(
        summary.contains("queue depth: 5 waiters, 2 slot holders"),
        "{summary}"
    );
    assert!(summary.ends_with("(not a stall)"), "{summary}");
    let recheck = crate::worker_liveness::stall_watchdog::COMPILE_SLOT_RECHECK_MS;
    assert_eq!(
        rt.work
            .worker_liveness_run_stall_watchdog(rt.work_context().ports, now + recheck)
            .await,
        0,
        "healthy rechecks remain quiet"
    );
    assert!(stall_notices(&rt, task_id).is_empty());
    {
        let mut process = probe.process.lock().unwrap();
        process
            .as_mut()
            .unwrap()
            .build_slots
            .as_mut()
            .unwrap()
            .health = BuildSlotHealth::Observing;
    }
    assert_eq!(
        rt.work
            .worker_liveness_run_stall_watchdog(rt.work_context().ports, now + 2 * recheck)
            .await,
        0,
        "an unconfirmed sample is not an actionable finding"
    );
    assert!(stall_notices(&rt, task_id).is_empty());
    assert_eq!(
        stall_watch_of(&rt, task_id).verdict.unwrap().status,
        VerdictStatus::CheckingBuildSlots
    );
    {
        let mut process = probe.process.lock().unwrap();
        let slots = process.as_mut().unwrap().build_slots.as_mut().unwrap();
        slots.health = BuildSlotHealth::Idle;
        slots.idle_since = Some(now);
    }
    let later = now + 3 * recheck;
    assert_eq!(
        rt.work
            .worker_liveness_run_stall_watchdog(rt.work_context().ports, later)
            .await,
        1,
        "idle holders warn without waiting for renotify"
    );
    let notices = stall_notices(&rt, task_id);
    assert_eq!(notices.len(), 1);
    assert!(
        notices[0]
            .1
            .contains("stalled: build slots held by idle processes"),
        "{:?}",
        notices[0]
    );
    assert!(
        notices[0]
            .1
            .contains("holder pid 9000 running `sccache rustc --emit=link`"),
        "{:?}",
        notices[0]
    );
    assert!(notices[0].1.contains("resumable"), "{:?}", notices[0]);
    assert!(notices[0].1.contains("do not cancel"), "{:?}", notices[0]);
    assert!(!notices[0].1.contains("kill pid"), "{:?}", notices[0]);
    assert!(
        !notices[0].1.contains("work(action=\"cancel\""),
        "{:?}",
        notices[0]
    );
    assert_eq!(
        stall_watch_of(&rt, task_id).verdict.unwrap().status,
        VerdictStatus::BuildSlotsIdle
    );
}

#[tokio::test]
async fn stall_watchdog_long_call_of_a_committing_worker_trips_only_the_tool_rule() {
    use crate::worker_liveness::stall_watchdog::{
        CommitStamp, ProcessEvidence, ProgressProbe, StallKind,
    };
    let rt = runtime();
    let task_id = "bg_stall_busy_test";
    let now = STALL_WATCH_NOW;
    seed_stall_watch_worker(
        &rt,
        task_id,
        5 * 3_600_000,
        ProgressProbe {
            worktree_present: true,
            last_commit: Some(CommitStamp {
                at: now - 10 * 60_000,
                subject: "mason: land the parser".into(),
            }),
            last_file_change_at: Some(now - 9 * 60_000),
            unavailable: None,
        },
        Some(ProcessEvidence {
            pid: 777,
            command: "cargo test --workspace".into(),
            cpu_percent: 180.0,
            elapsed_ms: 35 * 60_000,
            has_children: true,
            output_written_at: Some(now - 30_000),
            waiting_for_compile_slot: false,
            build_slots: None,
        }),
    );
    stall_watch_transcript(
        &rt,
        task_id,
        Some("call_suite"),
        Some(now - 35 * 60_000),
        "cargo test --workspace",
    );

    assert_eq!(
        rt.work
            .worker_liveness_run_stall_watchdog(rt.work_context().ports, now)
            .await,
        1
    );
    let notices = stall_notices(&rt, task_id);
    assert_eq!(notices.len(), 1);
    assert_eq!(
        notices[0].0,
        format!("worker-stall-{task_id}-call_suite:tool_call.1")
    );
    let text = &notices[0].1;
    assert!(
        text.contains("has been inside one tool call past the 30 min watch threshold"),
        "{text}"
    );
    assert!(text.contains("its output is still growing"), "{text}");
    assert!(!text.contains("looks stalled"), "{text}");
    assert!(
        !text.contains("No tool or model activity, commit or worktree change"),
        "{text}"
    );
    assert!(!text.contains("kill pid"), "{text}");
    assert_eq!(
        stall_watch_of(&rt, task_id).verdict.unwrap().status,
        crate::worker_liveness::stall_watchdog::VerdictStatus::Progressing
    );
    assert_eq!(
        stall_watch_of(&rt, task_id).verdict.unwrap().kinds,
        vec![StallKind::ToolCall]
    );
}

#[tokio::test]
async fn stall_watchdog_times_a_call_without_a_start_from_its_first_sighting() {
    use crate::worker_liveness::stall_watchdog::{ProgressProbe, FIRST_SIGHTING_PERSIST_AFTER_MS};
    let rt = runtime();
    let task_id = "bg_stall_sighting_test";
    let now = STALL_WATCH_NOW;
    seed_stall_watch_worker(&rt, task_id, 20 * 60_000, ProgressProbe::default(), None);
    // A Broca read without timestamps: the call has an id but no start.
    stall_watch_transcript(&rt, task_id, Some("call_broca"), None, "make check");

    assert_eq!(
        rt.work
            .worker_liveness_run_stall_watchdog(rt.work_context().ports, now)
            .await,
        0
    );
    assert_eq!(
        stall_watch_of(&rt, task_id).first_sighting,
        None,
        "a young sighting stays in memory"
    );
    assert_eq!(
        rt.work
            .worker_liveness_run_stall_watchdog(
                rt.work_context().ports,
                now + FIRST_SIGHTING_PERSIST_AFTER_MS
            )
            .await,
        0
    );
    let sighting = stall_watch_of(&rt, task_id)
        .first_sighting
        .expect("a long call's sighting is durable");
    assert_eq!((sighting.key.as_str(), sighting.at), ("call_broca", now));
    assert_eq!(
        rt.work
            .worker_liveness_run_stall_watchdog(rt.work_context().ports, now + 30 * 60_000)
            .await,
        1
    );
    let text = &stall_notices(&rt, task_id)[0].1;
    assert!(
        text.contains("for 30 min (at least, timed from when core first saw it)"),
        "{text}"
    );
    assert!(
        text.contains("the process running it could not be identified"),
        "{text}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn stall_watchdog_reports_a_hung_probe_as_timed_out_within_its_bound() {
    use crate::worker_liveness::stall_watchdog::{
        CommitStamp, ProcessEvidence, ProgressProbe, StallKind,
    };
    let rt = runtime();
    let task_id = "bg_stall_probe_hang_test";
    let now = STALL_WATCH_NOW;
    let probe = seed_stall_watch_worker(
        &rt,
        task_id,
        4 * 3_600_000,
        ProgressProbe {
            worktree_present: true,
            last_commit: Some(CommitStamp {
                at: now - 10 * 60_000,
                subject: "recent".into(),
            }),
            last_file_change_at: Some(now - 60_000),
            unavailable: None,
        },
        Some(ProcessEvidence {
            pid: 1,
            command: String::new(),
            cpu_percent: 0.0,
            elapsed_ms: 0,
            has_children: false,
            output_written_at: None,
            waiting_for_compile_slot: false,
            build_slots: None,
        }),
    );
    stall_watch_transcript(
        &rt,
        task_id,
        Some("call_hang"),
        Some(now - 45 * 60_000),
        "ps -ax",
    );
    // Both probes hang far past their bound, as a wedged `ps` or git would.
    *probe.process_delay.lock().unwrap() = std::time::Duration::from_secs(20);
    *probe.progress_delay.lock().unwrap() = std::time::Duration::from_secs(20);
    let bound = std::time::Duration::from_millis(300);
    rt.work.stall_watchdog.set_probe_timeouts(bound, bound);

    let started = std::time::Instant::now();
    let sent = tokio::time::timeout(
        std::time::Duration::from_secs(15),
        rt.work
            .worker_liveness_run_stall_watchdog(rt.work_context().ports, now),
    )
    .await
    .expect("the pass must end within its probe bounds, not wait out the hung probes");
    let elapsed = started.elapsed();
    // Each hung probe sleeps 20 s, so any pass that waits one out takes over 20 s. The
    // 300 ms bounds normally finish well under a second, but a loaded build server can
    // take several, so the ceiling leaves wide room for load while staying far below a
    // single hung probe.
    assert!(
        elapsed < std::time::Duration::from_secs(12),
        "two 300 ms probe bounds took {elapsed:?}"
    );
    assert_eq!(sent, 1);
    let verdict = stall_watch_of(&rt, task_id)
        .verdict
        .expect("the stall is recorded");
    assert_eq!(
        verdict.kinds,
        vec![StallKind::ToolCall],
        "a timed-out worktree probe is never read as no progress"
    );
    assert_eq!(
        verdict.evidence.process_probe_unavailable.as_deref(),
        Some("process probe timed out after 300 ms")
    );
    assert_eq!(
        verdict.evidence.worktree_probe_unavailable.as_deref(),
        Some("worktree probe timed out after 300 ms")
    );
    let text = &stall_notices(&rt, task_id)[0].1;
    assert!(
        text.contains("process probe timed out after 300 ms"),
        "{text}"
    );
    assert!(
        text.contains(
            "worktree probe timed out after 300 ms, so its last commit and file change are unknown"
        ),
        "{text}"
    );
    assert!(
        !rt.work.stall_watchdog.pass_running(),
        "the pass guard is released"
    );
}

#[tokio::test]
async fn stall_watchdog_holds_its_notice_during_quiet_hours_and_sends_it_after() {
    use crate::worker_liveness::stall_watchdog::ProgressProbe;
    let rt = runtime();
    let task_id = "bg_stall_quiet_test";
    let now = STALL_WATCH_NOW;
    seed_stall_watch_worker(&rt, task_id, 60 * 60_000, ProgressProbe::default(), None);
    stall_watch_transcript(
        &rt,
        task_id,
        Some("call_quiet"),
        Some(now - 45 * 60_000),
        "sleep 100000",
    );
    *rt.work.stall_watchdog.quiet_hours_override.lock().unwrap() = Some(true);
    assert_eq!(
        rt.work
            .worker_liveness_run_stall_watchdog(rt.work_context().ports, now)
            .await,
        0
    );
    assert!(stall_notices(&rt, task_id).is_empty());
    assert!(
        stall_watch_of(&rt, task_id).verdict.is_some(),
        "the finding is still on record"
    );
    *rt.work.stall_watchdog.quiet_hours_override.lock().unwrap() = Some(false);
    assert_eq!(
        rt.work
            .worker_liveness_run_stall_watchdog(rt.work_context().ports, now + 60_000)
            .await,
        1
    );
    assert_eq!(stall_notices(&rt, task_id).len(), 1);
}

fn owner_pause_loop_fixture(id: &str) -> (Arc<ManagerRuntime>, ManagerTaskRecord) {
    use crate::worker_liveness::stall_watchdog::ProgressProbe;
    let rt = runtime();
    seed_stall_watch_worker(
        &rt,
        id,
        8 * 3_600_000,
        ProgressProbe {
            worktree_present: true,
            last_commit: None,
            last_file_change_at: None,
            unavailable: None,
        },
        None,
    );
    stall_watch_transcript(&rt, id, None, None, "read");
    let old = STALL_WATCH_NOW - 6 * 3_600_000;
    let mut progress = json!({
            "revivalGenerationCheck":{"effectId":"delivered","armedAt":old,"deliveredAt":old,"outcome":"delivered_but_no_generation","outcomeAt":old,"notified":false},
            "silentStall":{"suspectSince":old,"lastProbeAt":old},
            "committedIdleFinalize":{"nudgedAt":old,"effectId":"old-finalize"}
        }).to_string();
    progress = write_session_error_auto_resume_state(
        Some(&progress),
        &SessionErrorAutoResumeState {
            resume_at: Some(old),
            scheduled_class: Some(RetryableSessionErrorClass::TransportTransient),
            handled_error: Some("transport died".into()),
            ..Default::default()
        },
    );
    let conn = rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap();
    conn.execute("UPDATE manager_task SET progress_json=?2,last_error='transport died',time_updated=?3 WHERE background_task_id=?1", rusqlite::params![id,progress,old]).unwrap();
    assert!(rt
        .store
        .record_task_pause(id, &format!("ses_parent_{id}"), "design review", None, old)
        .unwrap());
    let task = rt.store.get_task(id).unwrap().unwrap();
    (rt, task)
}

fn assert_owner_pause_inert(rt: &ManagerRuntime, before: &ManagerTaskRecord) {
    let after = rt
        .store
        .get_task(&before.background_task_id)
        .unwrap()
        .unwrap();
    assert_eq!(
        after.progress_json, before.progress_json,
        "no verdict or retry budget writes"
    );
    assert_eq!(after.last_error, before.last_error);
    assert_eq!(after.task_state, before.task_state);
    assert!(stall_notices(rt, &before.background_task_id).is_empty());
    assert_eq!(
        effect_type_count(rt, &before.background_task_id, "prompt_session"),
        0
    );
    assert_eq!(
        effect_type_count(rt, &before.background_task_id, "notify_parent"),
        0
    );
}

#[tokio::test]
async fn owner_paused_stall_watchdog_skips_probe_and_notice() {
    use crate::worker_liveness::stall_watchdog::StallWatchdogConfig;
    let (rt, task) = owner_pause_loop_fixture("bg_pause_watchdog");
    assert!(parse_worktree(&task).is_some());
    assert!(crate::worker_liveness::stall_watchdog::stall_watch_eligible(&task));
    assert!(!rt
        .work
        .is_task_awaiting_parent(task.session_id.as_deref().unwrap()));
    assert!(
        !rt.work
            .observe_worker_stall(
                rt.work_context().ports,
                &task,
                &StallWatchdogConfig::default(),
                STALL_WATCH_NOW
            )
            .await
    );
    assert!(rt
        .work
        .stall_watchdog
        .cached_progress(&task.background_task_id, STALL_WATCH_NOW)
        .is_none());
    assert_eq!(
        rt.work
            .worker_liveness_run_stall_watchdog(rt.work_context().ports, STALL_WATCH_NOW)
            .await,
        0
    );
    assert_owner_pause_inert(&rt, &task);
}
#[tokio::test]
async fn owner_paused_failure_consumer_leaves_stale_error_and_retry_budget() {
    let (rt, task) = owner_pause_loop_fixture("bg_pause_failure");
    let observed = HashMap::from([(
        task.background_task_id.clone(),
        WorkerLivenessObservation {
            assistant_checkpoint: None,
            host_status: HostStatusProbe::Idle,
            newest_assistant: Some((STALL_WATCH_NOW, None)),
            pending_tool_busy: None,
        },
    )]);
    rt.work
        .run_worker_failure_consumers_with_observations(
            rt.work_context().ports,
            STALL_WATCH_NOW,
            Some(&observed),
        )
        .await;
    assert_owner_pause_inert(&rt, &task);
}
#[tokio::test]
async fn owner_paused_post_prompt_liveness_does_not_reprompt() {
    let (rt, task) = owner_pause_loop_fixture("bg_pause_post_prompt");
    rt.work
        .worker_liveness_run_worker_post_prompt_liveness(rt.work_context().ports, STALL_WATCH_NOW)
        .await;
    assert_owner_pause_inert(&rt, &task);
}
#[tokio::test]
async fn worker_post_prompt_liveness_skips_held_ask_reads_for_queued_tasks() {
    use prefrontal_core::manager::store::ManagerTaskStore;
    use prefrontal_core::manager::task_record::RecordTaskInput;

    let rt = runtime();
    for n in 0..32 {
        rt.store
            .record_task(
                &RecordTaskInput {
                    background_task_id: format!("bg_post_prompt_queue_{n}"),
                    task_state: Some("queued".into()),
                    status_snapshot: "queued".into(),
                    ..Default::default()
                },
                STALL_WATCH_NOW,
            )
            .unwrap();
    }
    let pending = rt.store.list_non_terminal_tasks().unwrap();
    assert_eq!(pending.len(), 32);
    assert!(pending.iter().all(|task| task.session_id.is_none()));
    let before = rt.store.connection_access_call_count();
    for now in [STALL_WATCH_NOW, STALL_WATCH_NOW + 30_000] {
        rt.work
            .worker_liveness_run_worker_post_prompt_liveness(rt.work_context().ports, now)
            .await;
    }
    assert_eq!(
        rt.store.connection_access_call_count() - before,
        2,
        "one list read per post-prompt pass; queued tasks cannot have a delivered prompt"
    );
}

#[tokio::test]
async fn paused_checks_skip_a_minute_of_young_stalls_and_coalesced_gates() {
    let (rt, task) = owner_pause_loop_fixture("bg_pause_quiet");
    let session = task.session_id.as_deref().unwrap();
    rt.work.seed_liveness_probe_population_from(
        rt.work_context().ports,
        &[task.clone()],
        STALL_WATCH_NOW,
    );
    {
        let mut candidates = rt.work.candidacy.lock().unwrap();
        let candidate = candidates.get_mut(session).unwrap();
        candidate.soft_gate_since = Some(STALL_WATCH_NOW);
        candidate.soft_gate_reason = Some("incomplete_todos".into());
        candidate.gate_in_flight = true;
    }
    let reads = rt.store.connection_access_call_count();
    for second in 0..60 {
        let now = STALL_WATCH_NOW + second * 1_000;
        if second % 30 == 0 {
            rt.work
                .worker_liveness_run_stall_ladder(rt.work_context().ports, now)
                .await;
        }
        assert!(rt
            .work
            .run_gate_eval(
                rt.work_context().ports,
                session,
                "broca",
                CandidateReason::Idle
            )
            .await
            .unwrap()
            .is_none());
    }
    assert_eq!(rt.store.connection_access_call_count() - reads, 0);
}

#[tokio::test]
async fn owner_paused_stall_ladder_neither_nudges_nor_terminalizes() {
    let (rt, task) = owner_pause_loop_fixture("bg_pause_ladder");
    let session = task.session_id.as_deref().unwrap();
    rt.work.seed_liveness_probe_population_from(
        rt.work_context().ports,
        &[task.clone()],
        STALL_WATCH_NOW,
    );
    {
        let mut map = rt.work.candidacy.lock().unwrap();
        let candidate = map.get_mut(session).unwrap();
        candidate.soft_gate_since = Some(STALL_WATCH_NOW - 7 * 3_600_000);
        candidate.soft_gate_reason = Some("contract: missing declaration".into());
    }
    rt.work
        .worker_liveness_run_stall_ladder(rt.work_context().ports, STALL_WATCH_NOW)
        .await;
    assert_eq!(
        rt.work
            .candidacy
            .lock()
            .unwrap()
            .get(session)
            .unwrap()
            .stall_nudge_attempts,
        0
    );
    assert_owner_pause_inert(&rt, &task);
}
#[tokio::test]
async fn owner_paused_unconditional_completion_sweep_never_declares_on_quiet() {
    let (rt, task) = owner_pause_loop_fixture("bg_pause_unconditional");
    assert_eq!(
        rt.work
            .worker_liveness_run_unconditional_completion_sweep(
                rt.work_context().ports,
                STALL_WATCH_NOW
            )
            .await,
        0
    );
    assert_owner_pause_inert(&rt, &task);
}
#[tokio::test]
async fn owner_paused_scheduled_session_error_resume_spends_no_retry() {
    let (rt, task) = owner_pause_loop_fixture("bg_pause_auto_resume");
    rt.work
        .drain_session_error_auto_resumes(rt.work_context().ports, STALL_WATCH_NOW)
        .await;
    assert_owner_pause_inert(&rt, &task);
}
#[tokio::test]
async fn owner_paused_revival_delivery_check_cannot_fail_an_undelivered_prompt() {
    let (rt, task) = owner_pause_loop_fixture("bg_pause_delivery_check");
    assert_eq!(
        rt.work
            .task_lifecycle_run_revival_prompt_delivery_checks(
                rt.work_context().ports,
                STALL_WATCH_NOW
            )
            .await,
        0
    );
    assert_owner_pause_inert(&rt, &task);
}
/// Broca refuses `session.read` for a session whose log is gone (`history_unreachable`,
/// or `open_failed`, final by its code) where it used to return an empty transcript.
/// Liveness readers treat an unreadable transcript as "look again later", which for a
/// history that never comes back would hold their decisions open forever, so the
/// refusal must read as the empty transcript it replaced. A refusal under a retryable
/// code may heal and stays unreadable, whatever its class says.
#[tokio::test]
async fn broca_permanent_session_read_refusal_reads_as_an_empty_liveness_transcript() {
    for (code, detail, expected) in [
        (
            "history_unreachable",
            Some(json!({"class": "permanent"})),
            Some(0),
        ),
        ("open_failed", Some(json!({"class": "permanent"})), Some(0)),
        // `open_failed` is final by its code alone: no class, or another class,
        // reads the same as `permanent`.
        ("open_failed", None, Some(0)),
        ("open_failed", Some(json!({"class": "transient"})), Some(0)),
        // A retryable code may heal and stays unreadable.
        ("transient", Some(json!({"class": "permanent"})), None),
    ] {
        let rt = runtime();
        let task_id = format!(
            "bg_history_gone_{code}_{}",
            detail
                .as_ref()
                .map_or("none".to_string(), |d| d["class"].to_string())
        );
        let row = rt
            .store
            .record_task(
                &RecordTaskInput {
                    background_task_id: task_id.clone(),
                    parent_session_id: Some("ses_parent".into()),
                    agent: Some("mason".into()),
                    substrate: Some("broca".into()),
                    owner_provider_id: Some(BROCA_SUBSTRATE_OWNER.into()),
                    task_state: Some("running".into()),
                    status_snapshot: "running".into(),
                    ..Default::default()
                },
                now_ms(),
            )
            .unwrap();
        rt.store
            .set_task_session(&task_id, "broca:history-gone", row.row_version, now_ms())
            .unwrap();
        let mut refusal = json!({"code": code, "message": format!("{code}: scripted refusal")});
        if let Some(detail) = detail.clone() {
            refusal["detail"] = detail;
        }
        rt.work.set_llm_runner_consumer_for_test(
                crate::runtime_tests::runner::llm_runner_consumer::session_read_refusing_consumer_for_test(refusal),
            );
        let task = rt.store.get_task(&task_id).unwrap().unwrap();
        let transcript = rt.work.liveness_transcript(&task).await;
        assert_eq!(
            transcript.as_ref().map(|messages| messages.len()),
            expected,
            "{code} {detail:?}: {transcript:?}"
        );
    }
}

#[tokio::test]
async fn open_transient_1113_liveness_transcript_remains_unknown() {
    use crate::broca_open_transient_samples::{value, READ};
    for (bytes, expected) in [(READ.before, Some(0)), (READ.after, None)] {
        let rt = runtime();
        let row = rt
            .store
            .record_task(
                &RecordTaskInput {
                    background_task_id: "bg_open_transient_read".into(),
                    parent_session_id: Some("ses_parent".into()),
                    agent: Some("mason".into()),
                    substrate: Some("broca".into()),
                    owner_provider_id: Some(BROCA_SUBSTRATE_OWNER.into()),
                    task_state: Some("running".into()),
                    status_snapshot: "running".into(),
                    ..Default::default()
                },
                now_ms(),
            )
            .unwrap();
        rt.store
            .set_task_session(
                &row.background_task_id,
                "ses_open_transient_read",
                row.row_version,
                now_ms(),
            )
            .unwrap();
        rt.work.set_llm_runner_consumer_for_test(
                crate::runtime_tests::runner::llm_runner_consumer::session_read_refusing_consumer_for_test(value(bytes)),
            );
        let task = rt.store.get_task(&row.background_task_id).unwrap().unwrap();
        let transcript = rt.work.liveness_transcript(&task).await;
        assert_eq!(transcript.as_ref().map(|messages| messages.len()), expected);
    }
}
