use crate::harness_display::DisplayPartType;
use crate::llm_runner_consumer::send_delivery::SendDeliveryGateCell;
use crate::llm_runner_consumer::SUBSCRIPTION_EVENT_MATERIALIZATIONS;
use crate::llm_runner_consumer::{
    abort_session_on, abort_target_state, apply_comment_review_cache, apply_keep_warm_for_purpose,
    apply_mason_contract, auth_recovery_payload, bind_identity, broca_mason_stop_when,
    broca_usage_from_value, build_send_payload, call_with_scope_backoff, classify_idle_session_run,
    confirm_terminal_steer_delivery, decode_run_status_reply_for_test, decode_send_reply_envelope,
    decode_send_reply_for_test, describe_advertises_step_boundary_cancel,
    deterministic_run_id_for_send, inherited_send_request, is_anthropic_family,
    is_anthropic_family_from_parts, is_permanent_send_refusal, is_response_deadline,
    map_control_unit_to_canonical_events, map_finish_reason, map_run_status, map_status_snapshot,
    mapped_module_error, mapped_read_call_error, mason_send_title, msg,
    normalize_llm_runner_model_id, now_ms, parse_cancel_reply, parse_envelope, parse_run_state,
    parse_subscription_event, pinned_credential_for_run, plan_fetch_refusal_outcome,
    prepare_recorded_worker_send, prepare_steer_next_turn_request, prepare_task_worker_send,
    prepare_task_worker_send_or_replay, prepare_task_worker_send_with_title,
    provider_refusal_reason, read_complete_transcript, read_complete_transcript_observed,
    read_envelope_to_canonical, read_envelope_to_page, read_page_from_wire_value,
    read_snapshot_from_wire_value, record_run_paused, record_session_open_refusal,
    replay_scope_for_send, request_steer, run_outcome_report, run_state_has_ended,
    run_status_params, runner_read_unavailable, sanitize_session_send_title,
    scope_refusal_earlier_epoch, scope_refusal_reason, send_plan_network, send_refusal_reason,
    send_request, service_tier, session_read_gone, session_read_refusal, status_for_finish,
    status_snapshot_from_envelope, steer_delivered_in_transcript, steer_next_turn_request,
    task_project_root, wire_content_to_page_part, wire_content_to_part, worker_send_delivery,
    worker_send_delivery_for_session, worker_send_request, worker_send_tool_mode, AbortWire,
    BrocaProjectIds, BrocaUsage, CancelReply, ConsumerAbortWire, FinishReasonClass,
    IdleSessionRunCheck, LlmRunnerCancelOrigin, LlmRunnerCancelOutcome, LlmRunnerConsumer,
    LlmRunnerConsumerError, LlmRunnerDisplayEvent, LlmRunnerEffectExecutor,
    LlmRunnerLineageRunState, LlmRunnerLineageState, LlmRunnerPauseReason, LlmRunnerReadEnvelope,
    LlmRunnerReadHostFacts, LlmRunnerReadMessage, LlmRunnerReadPage, LlmRunnerReadPagePart,
    LlmRunnerRetractOutcome, LlmRunnerRunOutcome, LlmRunnerRunResult, LlmRunnerRunState,
    LlmRunnerSendResponse, LlmRunnerStatusSnapshot, LlmRunnerStepStatus, LlmRunnerStreamCursor,
    LlmRunnerSubscriptionEnvelope, LlmRunnerWireMessage, PendingSteer, RawCallTransport,
    RecordedScope, RecordedSend, RunPausedRefusal, RunStatusEnvelope, SendDelivery, SendToolMode,
    SessionReadRefusal, SessionSendFrame, CALL_TIMEOUT, OP_RUN_CANCEL, OP_RUN_RESULT,
    OP_RUN_STATUS, OP_SESSION_READ, OP_SESSION_RETRACT, OP_SESSION_SEND, READ_LIMIT,
    SEND_INPUT_REQUEST_KEY, SEND_PLAN_KEY, SEND_PLAN_REMOTE_RUNS_KEY, SEND_SCOPED_KEY,
    SESSION_READ_MAX_BYTES, SESSION_SEND_FRAME_KEY,
};
use crate::runtime_tests::runner::llm_runner_consumer_ephemeral_route as ephemeral_route_tests;
use prefrontal_core::effects::DispatchOutcome;
use prefrontal_core::harness::HarnessRunObservation;
use prefrontal_core::manager::canonical::StopReason;
use prefrontal_core::manager::session_status::{CanonicalStatus, TerminalKind, WaitingOn};
use prefrontal_core::manager::task_record::ManagerTaskRecord;
use prefrontal_core::manager::ManagerTaskStore;
use serde_json::{json, Value};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;
use subc_client_rs::{CallError, CallOptions};
use subc_protocol::{BindIdentity, RouteTarget};

#[test]
fn renamed_owner_accepts_a_historical_broca_epoch_refusal() {
    let refusal = json!({"code":"scope_owner_mismatch", "detail": {
        "kind":"scoped", "owner":"reserved:prefrontal-core", "ref":"same-scope", "scope_epoch":7,
        "presented_principal":"reserved:prefrontal", "presented_scope":{
            "owner":"reserved:prefrontal", "ref":"same-scope", "scope_epoch":8
        }
    }});
    assert_eq!(scope_refusal_earlier_epoch(&refusal), Some((7, 8)));
    let mut unrelated = refusal;
    unrelated["detail"]["presented_principal"] = json!("reserved:other");
    assert_eq!(scope_refusal_earlier_epoch(&unrelated), None);
}
use crate::test_runtime::broca::consumer::{
    consumer_with_capturing_abort_transport, CapturedAbortCall, CapturingAbortTransport,
};
pub(crate) use crate::test_runtime::broca::consumer::{
    one_shot_runtime_with_transport, BROCA_REQUEST_INVALID_GOLDEN, BROCA_ROLE_DESCRIBE_0_3_214,
};
use prefrontal_core::manager::canonical::{CanonicalEvent, CanonicalPart};

#[test]
fn runner_outage_call_errors_keep_transport_and_session_refusals_distinct() {
    let no_reply =
        mapped_read_call_error("run.status", CallError::NotSent("connection lost".into()));
    assert!(matches!(no_reply, LlmRunnerConsumerError::Unavailable(_)));
    assert!(runner_read_unavailable(&no_reply));
    for (code, down, gone) in [
        ("module_warming", true, false),
        ("module_reloading", true, false),
        ("target_unavailable", true, false),
        ("unknown_session", false, true),
        ("history_unreachable", false, false),
    ] {
        let error = mapped_read_call_error(
            "run.status",
            CallError::Module(
                serde_json::from_value(json!({"code":code,"message":"refused"})).unwrap(),
            ),
        );
        assert_eq!(runner_read_unavailable(&error), down, "{code}");
        assert_eq!(session_read_gone(&error), gone, "{code}");
    }
}

// Producer golden: BROCA crates/broca-wire/tests/golden/run_status.paused_auth_routed.json
// at commit 7cd7c55a, copied verbatim (bare RunStatusResponse, no trailing newline).
// SHA-256: fe8e4750b53136b6959d8e1e505c7214652094bcd9aa7c739d9165e632377917
const PAUSED_AUTH_ROUTED_GOLDEN: &[u8] = include_bytes!(
    "../../../../prefrontal-core-module/tests/fixtures/run_status.paused_auth_routed.json"
);

// Producer golden: broca commit e26e6d3f (first pinned at 9181f7bf; e26e6d3f added
// the top-level auth_selection), crates/broca-wire/tests/golden/run_status.output_ceiling.json,
// copied byte-for-byte.
// SHA-256: 59d6bb3c0b8046b1dc2858199fb14b352a5fedac243a4ccbba885726c36148f4
const OUTPUT_CEILING_GOLDEN: &[u8] = include_bytes!(
    "../../../../prefrontal-core-module/tests/fixtures/run_status.output_ceiling.json"
);

// Producer goldens from broca a969ccf8 crates/broca-wire/tests/golden/, copied verbatim.
const SEND_REQUEST_TITLE_GOLDEN: &[u8] =
    include_bytes!("../../../../prefrontal-core-module/tests/fixtures/send_request.title.json");
const RUN_STATUS_TITLE_GOLDEN: &[u8] = include_bytes!(
    "../../../../prefrontal-core-module/tests/fixtures/run_status.completed_title.json"
);
const SESSION_HEAD_TITLE_GOLDEN: &[u8] =
    include_bytes!("../../../../prefrontal-core-module/tests/fixtures/session_head.title.json");
const INVALID_PARAMS_TITLE_GOLDEN: &[u8] =
    include_bytes!("../../../../prefrontal-core-module/tests/fixtures/invalid_params.title.json");
// Producer golden from Broca commit 44281718, copied byte-for-byte; SHA256SUMS
// beside the fixture pins the live step's content telemetry.
const ACTIVE_WITH_STEP_GOLDEN: &[u8] = include_bytes!(
    "../../../../prefrontal-core-module/tests/fixtures/broca/run_status.active_with_step.json"
);
// Producer goldens from Broca v0.3.214 (commit 639c84ee), copied byte-for-byte; the
// directory's SHA256SUMS pins both files.
const BROCA_RUN_STATUS_STRUCTURED_OUTPUT_SUBMIT: &[u8] = include_bytes!(
    "../../../../../test-vectors/broca-structured-output-v1/run_status.structured_output_submit.json"
);
const BROCA_RUN_STATUS_STRUCTURED_OUTPUT_FAILED: &[u8] = include_bytes!(
    "../../../../../test-vectors/broca-structured-output-v1/run_status.structured_output_failed.json"
);
const BROCA_STRUCTURED_OUTPUT_SHA256SUMS: &str =
    include_str!("../../../../../test-vectors/broca-structured-output-v1/SHA256SUMS");
// The llm-runner 0.2.5 shared send vectors for `structured_output` (commons 39f14753), copied
// byte-for-byte; the same SHA256SUMS pins it.
const LLM_RUNNER_STRUCTURED_OUTPUT_SEND_VECTORS: &[u8] = include_bytes!(
    "../../../../../test-vectors/broca-structured-output-v1/llm-runner-v1.structured-output.json"
);
const BROCA_ROLE_DESCRIBE_0_3_206: &[u8] =
    include_bytes!("../../../../../test-vectors/broca-role-describe-v1/role_describe.0.3.206.json");
const BROCA_RUN_CANCEL_STEP_BOUNDARY_0_3_206: &[u8] = include_bytes!(
    "../../../../../test-vectors/broca-role-describe-v1/run_cancel.step_boundary.0.3.206.json"
);

fn mapped(unit: Value) -> Vec<CanonicalEvent> {
    map_control_unit_to_canonical_events("ses", &unit, false)
}

#[test]
fn crash_orphan_error_and_status_preserve_interrupted_recovery() {
    let golden: Value = serde_json::from_slice(include_bytes!(
        "../../../../prefrontal-core-module/tests/fixtures/broca/run_status.crash_orphan.json"
    ))
    .unwrap();
    let snapshot = decode_run_status_reply_for_test(golden.clone());
    assert_eq!(snapshot.state, Some(LlmRunnerLineageRunState::Interrupted));
    assert_eq!(snapshot.error.as_ref(), Some(&golden["error"]));
    assert_eq!(
        map_status_snapshot(&snapshot, false),
        CanonicalStatus::Terminal {
            kind: TerminalKind::Interrupted
        }
    );
    for kind in ["Error", "error"] {
        assert_eq!(
            mapped(json!({"type":kind, "error":golden["error"]})),
            vec![CanonicalEvent::SessionActivity {
                session_id: "ses".into()
            }]
        );
    }
    let mut unknown = golden;
    unknown["error"]["provider_code"] = json!("unknown_process_ended_code");
    assert!(matches!(
        mapped(json!({"type":"Error", "error":unknown["error"]})).as_slice(),
        [CanonicalEvent::SessionError { .. }]
    ));
    let snapshot = decode_run_status_reply_for_test(unknown);
    assert_eq!(
        map_status_snapshot(&snapshot, false),
        CanonicalStatus::Terminal {
            kind: TerminalKind::Crashed
        }
    );
}

#[test]
fn fresh_broca_keyed_session_resolves_through_transcript_proxy_bind() {
    let identity = bind_identity(Path::new("/tmp/project"), "fresh-session");
    assert_eq!(identity.harness, "broca");
    assert_eq!(identity.session, "alfonso:fresh-session");
}

/// A projects registry that answers every stamp with one fixed outcome and
/// counts how often it was asked.
struct StampingRegistry {
    outcome: crate::projects_consumer::ProjectStampOutcome,
    stamps: std::sync::atomic::AtomicUsize,
}

impl crate::projects_consumer::ProjectsConsumer for StampingRegistry {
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

    fn stamp_project_id<'a>(
        &'a self,
        _: &'a Path,
        _: &'a crate::projects_consumer::ProjectDeadlineContext,
    ) -> std::pin::Pin<
        Box<
            dyn std::future::Future<
                    Output = Result<
                        crate::projects_consumer::ProjectStampOutcome,
                        crate::projects_consumer::ProjectStampError,
                    >,
                > + Send
                + 'a,
        >,
    > {
        self.stamps
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let outcome = self.outcome.clone();
        Box::pin(async move { Ok(outcome) })
    }

    fn is_connected(&self) -> bool {
        true
    }
}

fn broca_project_ids(
    outcome: crate::projects_consumer::ProjectStampOutcome,
) -> (BrocaProjectIds, Arc<StampingRegistry>) {
    let registry = Arc::new(StampingRegistry {
        outcome,
        stamps: std::sync::atomic::AtomicUsize::new(0),
    });
    let shared = crate::projects_consumer::SharedProjectsConsumer::new(registry.clone());
    (BrocaProjectIds::new(shared), registry)
}

#[tokio::test]
async fn registered_project_ids_are_reused_for_local_lookups() {
    let (project_ids, registry) =
        broca_project_ids(crate::projects_consumer::ProjectStampOutcome::Resolved {
            project_id: "pj-registered-root".to_string(),
            via: crate::projects_consumer::ProjectResolveVia::Registered,
        });
    assert_eq!(
        project_ids
            .project_id_for(Path::new("/tmp/project"))
            .await
            .as_deref(),
        Some("pj-registered-root")
    );
    let identity = project_ids
        .bind_identity(Path::new("/tmp/project"), "fresh-session")
        .await;
    let wire = serde_json::to_value(&identity).unwrap();
    assert!(wire.get("project_root").is_none());
    assert!(wire.get("project_id").is_none());
    assert_eq!(identity.harness, "broca");
    assert_eq!(identity.session, "alfonso:fresh-session");

    // Once a root has an id it is reused, never re-resolved per call.
    assert_eq!(
        project_ids
            .project_id_for(Path::new("/tmp/project"))
            .await
            .as_deref(),
        Some("pj-registered-root")
    );
    assert_eq!(
        registry.stamps.load(std::sync::atomic::Ordering::Relaxed),
        1
    );
}

#[tokio::test]
async fn local_project_id_lookup_accepts_an_alias_resolution() {
    let (project_ids, _) =
        broca_project_ids(crate::projects_consumer::ProjectStampOutcome::Resolved {
            project_id: "pj-aliased".to_string(),
            via: crate::projects_consumer::ProjectResolveVia::Alias,
        });
    assert_eq!(
        project_ids
            .project_id_for(Path::new("/tmp/alias"))
            .await
            .as_deref(),
        Some("pj-aliased")
    );
}

/// Fallback ids never become registered project identities in the local cache.
#[tokio::test]
async fn local_project_id_lookup_never_promotes_a_fallback_id() {
    use crate::projects_consumer::{ProjectResolveVia, ProjectStampOutcome, UnavailableCause};
    for outcome in [
        ProjectStampOutcome::Resolved {
            project_id: "pj-implicit1-root".to_string(),
            via: ProjectResolveVia::Implicit,
        },
        ProjectStampOutcome::Disabled {
            project_id: "pj-implicit1-root".to_string(),
        },
        ProjectStampOutcome::RegistryAbsent {
            project_id: "pj-implicit1-root".to_string(),
        },
        ProjectStampOutcome::Unavailable {
            project_id: "pj-implicit1-root".to_string(),
            cause: UnavailableCause::Transport,
        },
    ] {
        let (project_ids, registry) = broca_project_ids(outcome.clone());
        assert_eq!(
            project_ids
                .project_id_for(Path::new("/tmp/unregistered"))
                .await,
            None,
            "{outcome:?}"
        );
        // A root without an id is not re-asked on every call inside the recheck window.
        project_ids
            .project_id_for(Path::new("/tmp/unregistered"))
            .await;
        assert_eq!(
            registry.stamps.load(std::sync::atomic::Ordering::Relaxed),
            1
        );
    }
}

/// The full finish-reason table: every Broca `RunFinishReason` spelling, both with and without this
/// process having issued a cancel. Only a cancel's attribution depends on who issued it.
#[test]
fn finish_reason_mapping_covers_f4_table() {
    let table: [(&str, bool, FinishReasonClass); 16] = [
        ("completed", true, FinishReasonClass::Stop),
        ("completed", false, FinishReasonClass::Stop),
        ("max_steps", true, FinishReasonClass::Length),
        ("max_steps", false, FinishReasonClass::Length),
        (
            "cancelled",
            true,
            FinishReasonClass::Cancelled { by_us: true },
        ),
        (
            "cancelled",
            false,
            FinishReasonClass::Cancelled { by_us: false },
        ),
        ("interrupted", true, FinishReasonClass::Interrupted),
        ("interrupted", false, FinishReasonClass::Interrupted),
        ("error", true, FinishReasonClass::Error),
        ("error", false, FinishReasonClass::Error),
        ("transform_unavailable", true, FinishReasonClass::Transient),
        ("transform_unavailable", false, FinishReasonClass::Transient),
        ("paused", true, FinishReasonClass::Paused),
        ("paused", false, FinishReasonClass::Paused),
        (
            "a_reason_from_a_newer_broca",
            true,
            FinishReasonClass::Unknown,
        ),
        (
            "a_reason_from_a_newer_broca",
            false,
            FinishReasonClass::Unknown,
        ),
    ];
    for (reason, ours, expected) in table {
        assert_eq!(
            map_finish_reason(reason, ours),
            expected,
            "reason {reason} ours={ours}"
        );
    }
    // The PascalCase spellings older producers used map the same way.
    assert_eq!(
        map_finish_reason("Interrupted", false),
        FinishReasonClass::Interrupted
    );
    assert_eq!(
        map_finish_reason("Cancelled", false),
        FinishReasonClass::Cancelled { by_us: false }
    );
    assert_eq!(
        map_finish_reason("Paused", false),
        FinishReasonClass::Paused
    );

    // What each class means as a canonical status: nothing but a clean stop reads idle,
    // and only an error reads crashed.
    let interrupted = CanonicalStatus::Terminal {
        kind: TerminalKind::Interrupted,
    };
    for (class, status) in [
        (FinishReasonClass::Stop, CanonicalStatus::Idle),
        (FinishReasonClass::Length, CanonicalStatus::Idle),
        (FinishReasonClass::Cancelled { by_us: true }, interrupted),
        (FinishReasonClass::Cancelled { by_us: false }, interrupted),
        (FinishReasonClass::Interrupted, interrupted),
        (FinishReasonClass::Unknown, interrupted),
        (
            FinishReasonClass::Error,
            CanonicalStatus::Terminal {
                kind: TerminalKind::Crashed,
            },
        ),
        (
            FinishReasonClass::Transient,
            CanonicalStatus::Waiting {
                on: WaitingOn::TransformUnavailable,
            },
        ),
        (
            FinishReasonClass::Paused,
            CanonicalStatus::Waiting {
                on: WaitingOn::Paused,
            },
        ),
    ] {
        assert_eq!(status_for_finish(class), status, "{class:?}");
    }
}

#[test]
fn normalize_llm_runner_model_id_passes_every_moniker_through() {
    // The engine translates -fast (base slug + service_tier priority) at its
    // resolution boundary; a consumer-side strip would double-normalize and
    // silently drop the priority tier.
    assert_eq!(
        normalize_llm_runner_model_id("openai", "gpt-5.6-sol-fast"),
        None
    );
    assert_eq!(
        normalize_llm_runner_model_id("xai", "grok-composer-2.5-fast"),
        None
    );
    assert_eq!(normalize_llm_runner_model_id("openai", "gpt-5.6-sol"), None);
}

#[test]
fn subscription_mapper_covers_control_units_and_ignores_display_state() {
    assert_eq!(
        mapped(json!({ "type": "run_started", "run_id": "run-1" })),
        vec![CanonicalEvent::SessionActivity {
            session_id: "ses".into()
        }]
    );
    assert_eq!(
        mapped(json!({ "type": "step_started", "step_id": 1 })),
        vec![CanonicalEvent::SessionActivity {
            session_id: "ses".into()
        }]
    );
    assert_eq!(
        mapped(json!({
            "type": "tool_call",
            "call": { "tool_call_id": "tc-1", "tool_name": "ask", "input": { "question": "continue?" } }
        })),
        vec![CanonicalEvent::ToolCall {
            session_id: "ses".into(),
            name: "ask".into(),
            input: json!({ "question": "continue?" }),
            message_id: None,
            part_id: Some("tc-1".into()),
        }]
    );
    assert_eq!(
        mapped(
            json!({ "type": "tool_result", "result": { "tool_call_id": "tc-1", "output": { "kind": "text", "text": "ok" } } })
        ),
        vec![CanonicalEvent::SessionActivity {
            session_id: "ses".into()
        }]
    );
    assert_eq!(
        mapped(json!({ "type": "assistant_message", "message": { "content": [] } })),
        vec![CanonicalEvent::SessionActivity {
            session_id: "ses".into()
        }]
    );
    assert_eq!(
        mapped(
            json!({ "type": "step_finished", "step_id": 1, "finish_reason": "stop", "usage": {} })
        ),
        vec![CanonicalEvent::SessionActivity {
            session_id: "ses".into()
        }]
    );
    assert_eq!(
        mapped(json!({ "type": "paused", "run_id": "run-1", "reason": "auth_required" })),
        vec![CanonicalEvent::SessionActivity {
            session_id: "ses".into()
        }]
    );
    assert_eq!(
        mapped(json!({ "type": "approval_request", "request_id": "auth-1" })),
        vec![CanonicalEvent::SessionActivity {
            session_id: "ses".into()
        }]
    );
    assert_eq!(
        mapped(json!({ "type": "error", "error": { "class": "auth", "message": "expired" } })),
        vec![CanonicalEvent::SessionError {
            session_id: "ses".into(),
            name: "auth".into(),
            message: "expired".into(),
        }]
    );
    assert_eq!(mapped(json!({ "type": "display_reset" })), Vec::new());
    assert_eq!(mapped(json!({ "type": "future_unit" })), Vec::new());
}

/// An exhausted account Broca names is left to the status poll, which reads the whole typed
/// error: as a session error only its message text would survive, and the rate-limit reader
/// turns text like "usage limit has been reached" into a provider-wide wall.
/// Typed account limits without an identity also stay on the bounded account policy.
#[test]
fn subscription_mapper_leaves_typed_account_limits_to_status_poll_with_or_without_identity() {
    let named = json!({
        "class": "transient", "message": "The usage limit has been reached", "status": 429,
        "provider_code": "account_limit_exhausted", "resets_at_ms": 1_791_000_000_000_i64,
        "account_ref": "d4bc9dbc",
    });
    assert_eq!(
        mapped(json!({ "type": "error", "error": named })),
        vec![CanonicalEvent::SessionActivity {
            session_id: "ses".into()
        }]
    );
    let unnamed = json!({
        "class": "transient", "message": "The usage limit has been reached", "status": 429,
        "provider_code": "account_limit_exhausted",
    });
    assert_eq!(
        mapped(json!({ "type": "error", "error": unnamed })),
        vec![CanonicalEvent::SessionActivity {
            session_id: "ses".into(),
        }]
    );
}

#[test]
fn subscription_mapper_maps_run_finished() {
    assert_eq!(
        map_control_unit_to_canonical_events(
            "ses",
            &json!({ "type": "run_finished", "reason": "completed", "usage": {} }),
            false,
        ),
        vec![
            CanonicalEvent::TurnEnded {
                session_id: "ses".into(),
                stop_reason: StopReason::Stop,
            },
            CanonicalEvent::SessionStatus {
                session_id: "ses".into(),
                status: CanonicalStatus::Idle,
            },
        ]
    );
    assert_eq!(
        map_control_unit_to_canonical_events(
            "ses",
            &json!({ "type": "run_finished", "reason": "max_steps", "usage": {} }),
            false,
        ),
        vec![
            CanonicalEvent::TurnEnded {
                session_id: "ses".into(),
                stop_reason: StopReason::Length,
            },
            CanonicalEvent::SessionStatus {
                session_id: "ses".into(),
                status: CanonicalStatus::Idle,
            },
        ]
    );
    assert_eq!(
        map_control_unit_to_canonical_events(
            "ses",
            &json!({ "type": "run_finished", "reason": "cancelled", "usage": {} }),
            true,
        ),
        vec![
            CanonicalEvent::TurnEnded {
                session_id: "ses".into(),
                stop_reason: StopReason::Aborted,
            },
            CanonicalEvent::SessionStatus {
                session_id: "ses".into(),
                status: CanonicalStatus::Idle,
            },
        ]
    );
    assert_eq!(
        map_control_unit_to_canonical_events(
            "ses",
            &json!({ "type": "run_finished", "reason": "transform_unavailable", "usage": {} }),
            false,
        ),
        vec![CanonicalEvent::SessionActivity {
            session_id: "ses".into()
        }]
    );
}

#[test]
fn run_finished_error_without_typed_error_emits_generic_session_error() {
    assert_eq!(
        map_control_unit_to_canonical_events(
            "ses",
            &json!({ "type": "run_finished", "reason": "error", "usage": {} }),
            false,
        ),
        vec![CanonicalEvent::SessionError {
            session_id: "ses".into(),
            name: "LlmRunnerError".into(),
            message: "Broca run finished with reason error".into(),
        }]
    );
}

#[test]
fn run_finished_response_deadline_preserves_the_fixture_error_bytes() {
    let bytes = include_str!(
        "../../../../prefrontal-core-module/tests/fixtures/broca_response_deadline_error.json"
    )
    .trim();
    let error: Value = serde_json::from_str(bytes).unwrap();
    let events = map_control_unit_to_canonical_events(
        "ses",
        &json!({
            "type":"run_finished", "reason":"error", "error":error
        }),
        false,
    );
    let [CanonicalEvent::SessionError { message, .. }] = events.as_slice() else {
        panic!("deadline must reach the error drain: {events:?}");
    };
    assert_eq!(serde_json::from_str::<Value>(message).unwrap(), error);
    assert!(is_response_deadline(
        &serde_json::from_str::<Value>(message).unwrap()
    ));
    let snapshot = decode_run_status_reply_for_test(json!({"state":"error", "error":error}));
    assert_eq!(snapshot.error.as_ref(), Some(&error));
}

#[test]
fn run_status_reason_and_error_override_active_state() {
    assert_eq!(
        map_run_status(
            RunStatusEnvelope {
                spend_limit: None,
                awaits: None,
                deadline_ms: None,
                resume_not_before_ms: None,
                held_calls: None,
                detail: None,
                context_ceiling: None,
                run_id: None,
                auth: None,
                auth_selection: None,
                state: Some(LlmRunnerLineageRunState::Active),
                reason: None,
                pause_reason: None,
                undelivered_steers: None,
                error: Some(json!({ "message": "provider failed" })),
                usage: None,
                metadata: None,
                indeterminate_tool_calls: None,
                final_step_finish_reason: None,
                finish: None,
                step: None,
                structured_output: None,
            },
            false,
        ),
        CanonicalStatus::Terminal {
            kind: TerminalKind::Crashed
        }
    );
    assert_eq!(
        map_run_status(
            RunStatusEnvelope {
                spend_limit: None,
                awaits: None,
                deadline_ms: None,
                resume_not_before_ms: None,
                held_calls: None,
                detail: None,
                context_ceiling: None,
                run_id: None,
                auth: None,
                auth_selection: None,
                state: Some(LlmRunnerLineageRunState::Completed),
                reason: Some("error".into()),
                pause_reason: None,
                undelivered_steers: None,
                error: None,
                usage: None,
                metadata: None,
                indeterminate_tool_calls: None,
                final_step_finish_reason: None,
                finish: None,
                step: None,
                structured_output: None,
            },
            false,
        ),
        CanonicalStatus::Terminal {
            kind: TerminalKind::Crashed
        }
    );
}

#[test]
fn subscription_parser_returns_cursor_and_forwards_native_display_lane() {
    let parsed = parse_subscription_event(
            "ses",
            br#"{"kind":"control","cursor":{"wal_seq":7,"sub_index":2},"unit":{"type":"run_started","run_id":"r"}}"#,
            false,
        )
        .unwrap();
    assert_eq!(
        parsed.cursor,
        Some(LlmRunnerStreamCursor {
            wal_seq: 7,
            sub_index: 2,
            incarnation: None,
            digest: None,
        })
    );
    assert_eq!(parsed.events.len(), 1);
    assert_eq!(parsed.run_observation, Some(HarnessRunObservation::Active));

    let display = parse_subscription_event(
        "ses",
        br#"{"kind":"display","event":{"type":"text_delta","message_id":"msg-1","delta":"hi"}}"#,
        false,
    )
    .unwrap();
    assert_eq!(display.cursor, None);
    assert!(display.events.is_empty());
    assert_eq!(display.run_observation, None);
    assert_eq!(
        display.display,
        Some(LlmRunnerDisplayEvent::Delta {
            message_id: "msg-1".into(),
            delta_text: "hi".into(),
            part_type: DisplayPartType::Text,
        })
    );

    let reasoning = parse_subscription_event(
            "ses",
            br#"{"kind":"display","event":{"type":"reasoning_delta","message_id":"msg-1","delta":"why"}}"#,
            false,
        )
        .unwrap();
    assert_eq!(
        reasoning.display,
        Some(LlmRunnerDisplayEvent::Delta {
            message_id: "msg-1".into(),
            delta_text: "why".into(),
            part_type: DisplayPartType::Reasoning,
        })
    );

    let reset = parse_subscription_event(
            "ses",
            br#"{"kind":"control","cursor":{"wal_seq":8,"sub_index":0},"unit":{"type":"display_reset"}}"#,
            false,
        )
        .unwrap();
    assert_eq!(reset.display, Some(LlmRunnerDisplayEvent::Reset));
    assert_eq!(reset.cursor.unwrap().wal_seq, 8);
}

#[test]
fn lineage_usage_activates_only_when_future_read_shape_is_present() {
    // The broca engine's landed wire shape: snake_case, optional on terminal
    // lineage states, absent = unknown.
    let with_usage: LlmRunnerReadEnvelope = serde_json::from_value(json!({
        "messages": [],
        "lineage_state": {
            "state": "completed",
            "usage": {
                "input_tokens": 11,
                "cached_input_tokens": 2,
                "cache_write_tokens": 3,
                "output_tokens": 5,
                "reasoning_tokens": 1,
                "retries_used": 4
            }
        }
    }))
    .unwrap();
    assert_eq!(
        broca_usage_from_value(with_usage.lineage_state.usage.as_ref()),
        Some(BrocaUsage {
            input_tokens: 11,
            cached_input_tokens: 2,
            cache_write_tokens: 3,
            output_tokens: 5,
            reasoning_tokens: Some(1),
            retries_used: 4,
            service_tier_applied: None,
            service_tier_served: None,
        })
    );
    // camelCase stays accepted as the defensive alias.
    let camel: LlmRunnerReadEnvelope = serde_json::from_value(json!({
        "messages": [],
        "lineage_state": {
            "state": "completed",
            "usage": {
                "inputTokens": 21,
                "cachedInputTokens": 8,
                "cacheWriteTokens": 3,
                "outputTokens": 13,
                "reasoningTokens": 5,
                "retriesUsed": 3
            }
        }
    }))
    .unwrap();
    assert_eq!(
        broca_usage_from_value(camel.lineage_state.usage.as_ref()),
        Some(BrocaUsage {
            input_tokens: 21,
            cached_input_tokens: 8,
            cache_write_tokens: 3,
            output_tokens: 13,
            reasoning_tokens: Some(5),
            retries_used: 3,
            service_tier_applied: None,
            service_tier_served: None,
        })
    );

    let without_usage: LlmRunnerReadEnvelope = serde_json::from_value(json!({
        "messages": [],
        "lineage_state": { "state": "completed" }
    }))
    .unwrap();
    assert_eq!(
        broca_usage_from_value(without_usage.lineage_state.usage.as_ref()),
        None
    );
}

#[test]
fn subscription_mapper_extracts_only_run_finished_usage() {
    let parsed = parse_subscription_event(
        "session",
        &serde_json::to_vec(&json!({
            "kind": "control",
            "unit": {
                "type": "run_finished",
                "reason": "completed",
                "usage": {
                    "input_tokens": 9,
                    "cached_input_tokens": 4,
                    "cache_write_tokens": 2,
                "output_tokens": 6,
                "reasoning_tokens": 1,
                "retries_used": 6
                }
            }
        }))
        .unwrap(),
        false,
    )
    .unwrap();
    assert_eq!(
        parsed.run_usage,
        Some(BrocaUsage {
            input_tokens: 9,
            cached_input_tokens: 4,
            cache_write_tokens: 2,
            output_tokens: 6,
            reasoning_tokens: Some(1),
            retries_used: 6,
            service_tier_applied: None,
            service_tier_served: None,
        })
    );
    let step = parse_subscription_event(
        "session",
        &serde_json::to_vec(&json!({
            "kind": "control",
            "unit": { "type": "step_finished", "usage": { "input_tokens": 99 } }
        }))
        .unwrap(),
        false,
    )
    .unwrap();
    assert_eq!(step.run_usage, None);

    let terminal_metadata = parse_subscription_event(
        "session",
        &serde_json::to_vec(&json!({
            "kind": "control",
            "unit": {
                "type": "run_failed",
                "metadata": {
                    "usage": {
                        "input_tokens": 1,
                        "cached_input_tokens": 0,
                        "cache_write_tokens": 0,
                        "output_tokens": 2,
                        "reasoning_tokens": 0,
                        "retries_used": 7
                    }
                }
            }
        }))
        .unwrap(),
        false,
    )
    .unwrap();
    assert_eq!(terminal_metadata.run_usage.unwrap().retries_used, 7);

    let status: RunStatusEnvelope = serde_json::from_value(json!({
        "state": "completed",
        "metadata": {
            "usage": {
                "input_tokens": 2,
                "cached_input_tokens": 0,
                "cache_write_tokens": 0,
                "output_tokens": 3,
                "reasoning_tokens": 0,
                "retries_used": 8
            }
        }
    }))
    .unwrap();
    assert_eq!(
        broca_usage_from_value(
            status
                .metadata
                .as_ref()
                .and_then(|metadata| metadata.get("usage"))
        )
        .unwrap()
        .retries_used,
        8
    );
}

#[test]
fn run_status_accepts_running_as_active() {
    let status: RunStatusEnvelope = serde_json::from_value(json!({"state": "running"})).unwrap();
    assert_eq!(status.state, Some(LlmRunnerLineageRunState::Active));
}

#[test]
fn read_sets_seq_to_ordinal_and_synthesizes_completed_turn_end() {
    let envelope = LlmRunnerReadEnvelope {
        history_version: 1,
        messages: vec![LlmRunnerReadMessage {
            notice: false,
            tool_times: Vec::new(),
            host_facts: LlmRunnerReadHostFacts::default(),
            ordinal: 7,
            mid: Some("m7".to_string()),
            message: LlmRunnerWireMessage {
                role: "assistant".into(),
                content: vec![json!({ "type": "text", "text": "done" })],
                origin: None,
                created_at_ms: None,
                completed_at_ms: None,
            },
            written_at: None,
            created_at_ms: None,
            completed_at_ms: None,
        }],
        next_from_ordinal: None,
        head: None,
        incarnation: "lineage-1".to_string(),
        lineage_state: LlmRunnerLineageState {
            state: Some(LlmRunnerLineageRunState::Completed),
            reason: Some("Completed".into()),
            ..Default::default()
        },
    };
    let messages = read_envelope_to_canonical(envelope);
    assert_eq!(
        messages[0].seq,
        Some(prefrontal_core::manager::canonical::MessageOrder::Ordinal(
            7
        ))
    );
    assert!(matches!(
        messages[0].parts.last(),
        Some(CanonicalPart::TurnEnd {
            stop_reason: StopReason::Stop
        })
    ));
}

#[test]
fn read_wire_shape_with_explicit_turn_end_counts_as_completed_signal() {
    let envelope: LlmRunnerReadEnvelope = serde_json::from_value(json!({
        "messages": [{
            "ordinal": 1,
            "message": {
                "role": "assistant",
                "content": [
                    { "type": "text", "text": "done" },
                    { "type": "turn_end", "stop_reason": "stop" }
                ]
            }
        }],
        "lineage_state": { "state": "completed", "reason": "Completed" }
    }))
    .unwrap();
    let messages = read_envelope_to_canonical(envelope);
    let (has_output, saw_stop) =
        prefrontal_core::manager::completion_gate::compute_signals(&messages, 0);
    assert!(has_output);
    assert!(saw_stop, "messages: {messages:?}");
}

#[test]
fn substrate_worker_read_tools_are_forwarded_with_ask_and_without_edit_or_bash() {
    let mut payload = json!({
        "prompt": "inspect the repository",
        "model": {"provider": "openai", "model": "gpt-test"},
        "substrate_tool_declarations": [
            {"name": "read", "description": "read", "input_schema": {"type": "object"}},
            {"name": "search", "description": "search", "input_schema": {"type": "object"}}
        ]
    });
    let request = send_request(
        "ses",
        "send-read-tools",
        payload.clone(),
        worker_send_tool_mode(&mut payload),
    )
    .unwrap();
    let names = request["tools"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|tool| tool.get("name").and_then(Value::as_str))
        .collect::<Vec<_>>();
    assert!(names.contains(&"read"));
    assert!(names.contains(&"search"));
    assert!(names.contains(&"ask"));
    assert!(!names.contains(&"edit"));
    assert!(!names.contains(&"bash"));
}

#[test]
fn session_send_builders_disable_oneshot_cache_and_drop_unknown_cache_preference() {
    let payload = json!({
        "prompt": "one turn",
        "model": {"provider": "anthropic", "model": "claude-test"},
        "one_shot": true,
        "cache": {"key": "old", "ttl": "1h", "tail": "volatile"},
        "prefer_prompt_cache": true,
        "keep_warm": "auto",
        "conversation_key": "seat"
    });
    let mut bodies = vec![
        serde_json::from_str::<Value>(
            &build_send_payload("s", "send", payload.clone(), json!([])).unwrap(),
        )
        .unwrap(),
        inherited_send_request("s", "send", payload.clone()).unwrap(),
        worker_send_request(
            "s",
            "send",
            payload.clone(),
            &mut LlmRunnerRunState::default(),
        )
        .unwrap(),
    ];
    for tools in [
        SendToolMode::Worker,
        SendToolMode::Empty,
        SendToolMode::Custom(json!([])),
        SendToolMode::Inherit,
    ] {
        bodies.push(send_request("s", "send", payload.clone(), tools).unwrap());
    }
    let role = crate::provider::role_send::build_role_send_payload(
        "s",
        "send",
        &crate::persona::role::fixture_material("athena.synthesizer"),
        crate::provider::role_send::DynamicMessage::new("one turn"),
        crate::provider::role_send::RoleSendParameters::new("anthropic", "claude-test")
            .with_one_shot(true)
            .with_cache(json!({"ttl": "1h"})),
    )
    .unwrap();
    bodies.push(serde_json::from_str(&role).unwrap());
    for body in bodies {
        assert_eq!(body["cache"], json!({"mode": "none"}), "{body}");
        assert!(body.get("prefer_prompt_cache").is_none(), "{body}");
        assert!(body.get("keep_warm").is_none(), "{body}");
    }
    let mut recurring = payload;
    recurring["one_shot"] = json!(false);
    let body = send_request("s", "send", recurring, SendToolMode::Empty).unwrap();
    assert_eq!(body["cache"]["ttl"], "1h");
    assert_eq!(body["conversation_key"], "seat");
    assert!(body.get("prefer_prompt_cache").is_none());
}

// Exact Broca 0.3.176 broca-wire/tests/golden/send_params.keep_warm_auto.json
// bytes and the digest pinned by broca-wire's send_keep_warm_auto_and_off_match_goldens.
const BROCA_KEEP_WARM_AUTO_GOLDEN: &[u8] = br#"{"keep_warm":"auto","prompt":"hello","system":null,"send_id":null,"tool_choice":{"type":"auto"},"generation":{},"stop_when":[],"cache":null,"append_episode":false}"#;

/// Each worker send records the kind of input it carries when core builds it, so a provider
/// refusal can say whether a plain retry would drop that input. Core-written continuations
/// carry no kind and keep the last recorded one; the marker never reaches the wire.
#[test]
fn policy_refusal_input_kind_is_recorded_when_each_send_is_built() {
    use prefrontal_core::manager::provider_policy::SendInput;
    let mut state = LlmRunnerRunState::default();
    let send = |state: &mut LlmRunnerRunState, id: &str, input: Option<&str>| {
        let mut payload = json!({"prompt": format!("text {id}"),
            "model": {"provider": "anthropic", "model": "claude-test"}});
        if let Some(input) = input {
            payload[SEND_INPUT_REQUEST_KEY] = json!(input);
        }
        let request =
            prepare_recorded_worker_send("seat", id, payload, SendDelivery::Queue, state).unwrap();
        assert!(
            request.get(SEND_INPUT_REQUEST_KEY).is_none(),
            "{id}: the input kind is core's record, not a wire field: {request}"
        );
        assert!(
            state
                .last_send
                .as_ref()
                .unwrap()
                .request
                .get(SEND_INPUT_REQUEST_KEY)
                .is_none(),
            "{id}"
        );
    };
    send(&mut state, "launch", Some("brief"));
    assert_eq!(state.latest_input, Some(SendInput::Brief));
    send(&mut state, "stall-nudge", None);
    assert_eq!(
        state.latest_input,
        Some(SendInput::Brief),
        "a continuation keeps the brief"
    );
    send(&mut state, "owner-steer", Some("owner_prompt"));
    assert_eq!(state.latest_input, Some(SendInput::OwnerPrompt));
    send(&mut state, "account-continuation", None);
    assert_eq!(
        state.latest_input,
        Some(SendInput::OwnerPrompt),
        "a continuation after an owner prompt keeps the owner prompt"
    );
    let reloaded: LlmRunnerRunState =
        serde_json::from_str(&serde_json::to_string(&state).unwrap()).unwrap();
    assert_eq!(reloaded.latest_input, Some(SendInput::OwnerPrompt));
}

#[test]
fn mason_follow_up_session_send_bytes_match_broca_keep_warm_golden() {
    use sha2::{Digest, Sha256};
    assert_eq!(
        format!("{:x}", Sha256::digest(BROCA_KEEP_WARM_AUTO_GOLDEN)),
        "234f9522e4aa8c99aa67cf5baffda9456e3dfd704a8cebf7eb18ae91f11241d9"
    );
    let warm_bytes = br#""keep_warm":"auto""#;
    assert!(BROCA_KEEP_WARM_AUTO_GOLDEN
        .windows(warm_bytes.len())
        .any(|bytes| bytes == warm_bytes));

    let mut state = LlmRunnerRunState::default();
    prepare_recorded_worker_send(
        "seat",
        "initial",
        json!({"prompt": "start", "model": {"provider": "anthropic", "model": "claude-test"},
            "work_class": "mason", "conversation_key": "seat", SESSION_SEND_FRAME_KEY: true}),
        SendDelivery::Queue,
        &mut state,
    )
    .unwrap();
    // Persist and reload the frame: the follow-up has no model, purpose or
    // keep-warm field to inherit from its caller.
    let mut state: LlmRunnerRunState =
        serde_json::from_str(&serde_json::to_string(&state).unwrap()).unwrap();
    let request = prepare_recorded_worker_send(
        "seat",
        "follow-up",
        json!({"parts": [{"text": "hello"}]}),
        SendDelivery::Queue,
        &mut state,
    )
    .unwrap();
    let bytes = serde_json::to_vec(&request).unwrap();
    // The mason-send request bytes remain provisional; Broca has published the status body.
    let golden: Value = serde_json::from_slice(include_bytes!(
        "../../../../prefrontal-core-module/tests/fixtures/broca-restart-reader-provisional.json"
    ))
    .unwrap();
    assert_eq!(bytes, serde_json::to_vec(&golden["mason_send"]).unwrap());
    assert!(bytes
        .windows(warm_bytes.len())
        .any(|bytes| bytes == warm_bytes));
    assert_eq!(
        *state.last_send.unwrap().request,
        request,
        "a resend keeps the exact wire request"
    );
}

#[test]
fn one_shot_session_send_bytes_omit_keep_warm() {
    let bytes = build_send_payload(
        "seat",
        "one-shot",
        json!({"prompt": "hello", "model": {"provider": "anthropic", "model": "claude-test"},
            "session_class": crate::llm_runner_consumer::BrocaSessionClass::Oneshot.as_str(),
            "one_shot": true, "conversation_key": "seat", "keep_warm": "auto", "on_restart": "resume"}),
        json!([]),
    )
    .unwrap();
    assert_eq!(
        bytes,
        r#"{"cache":{"mode":"none"},"conversation_key":"seat","model":{"model":"claude-test","provider":"anthropic"},"one_shot":true,"prompt":"hello","send_id":"one-shot","session_class":"oneshot","tools":[]}"#
    );
    assert!(!bytes.contains("\"keep_warm\""), "{bytes}");
}

#[test]
fn comment_review_session_send_bytes_preserve_shared_prefix_breakpoint() {
    let mut payload = json!({"prompt": "varying block", "model": {"provider": "anthropic", "model": "claude-test"}, "session_class": "oneshot", "one_shot": true, "conversation_key": "seat"});
    apply_comment_review_cache(&mut payload, "shared prefix", "varying block");
    let bytes = build_send_payload("seat", "comment-review", payload.clone(), json!([])).unwrap();
    assert_eq!(
        bytes,
        r#"{"cache":{"key":"comment-review-c67a08a698739782"},"conversation_key":"seat","model":{"model":"claude-test","provider":"anthropic"},"one_shot":true,"prompt_blocks":["shared prefix","varying block"],"send_id":"comment-review","session_class":"oneshot","tools":[]}"#
    );
    let mut sibling = payload.clone();
    apply_comment_review_cache(&mut sibling, "shared prefix", "another block");
    assert_eq!(sibling["cache"], payload["cache"]);
    apply_comment_review_cache(&mut sibling, "changed prefix", "another block");
    assert_ne!(sibling["cache"], payload["cache"]);
    payload["prompt_blocks"] = json!(["shared prefix", 42]);
    assert!(build_send_payload("seat", "comment-review", payload, json!([])).is_err());
}

#[test]
fn comment_review_shared_prefix_cache_matches_broca_golden() {
    use sha2::{Digest, Sha256};

    // The runner's canonical shared-prefix send example requires a key-only
    // cache and ordered prompt blocks. Pin its original bytes as well as those
    // fields so editing the example cannot silently relax the check. Source:
    // Broca 1e9a9068, crates/broca-wire/tests/golden/send_params.cache_shared_prefix.json.
    let fixture =
        include_bytes!("../../../../../test-vectors/broca-send-params-v1/cache_shared_prefix.json");
    assert_eq!(
        format!("{:x}", Sha256::digest(fixture)),
        "88b2dd5ec22e75e42ee37fdbe719976e59514700fa2aacb63c6a26eff2581d66"
    );
    let golden: Value = serde_json::from_slice(fixture).unwrap();
    let blocks = golden["prompt_blocks"].as_array().unwrap();
    let prefix = blocks[0].as_str().unwrap();
    let block = blocks[1].as_str().unwrap();
    let mut expected_cache = golden["cache"].clone();
    // The runner example uses an opaque sample key; core keys the same shape
    // by the actual prefix's SHA-256 (computed independently for this fixture).
    expected_cache["key"] = json!("comment-review-f4e043148d2dc69a");

    for provider in ["anthropic", "openai", "chatgpt", "google"] {
        let mut payload = json!({
            "prompt": block,
            "model": {"provider": provider, "model": "fixture-model"},
            "one_shot": true,
            "session_class": "oneshot"
        });
        apply_comment_review_cache(&mut payload, prefix, block);
        let sent: Value = serde_json::from_str(
            &build_send_payload("fixture-session", "comment-review", payload, json!([])).unwrap(),
        )
        .unwrap();
        assert_eq!(sent["cache"], expected_cache, "{provider}: {sent}");
        assert_eq!(
            sent["prompt_blocks"], golden["prompt_blocks"],
            "{provider}: {sent}"
        );
        assert!(
            sent.get("prompt").is_none(),
            "blocks must not be flattened: {sent}"
        );
    }
}

#[test]
fn comment_review_workload_alone_does_not_enable_shared_prefix_cache() {
    let params = crate::llm_runner_consumer::oneshot::LlmOneshotParams::parse(&json!({
        "prompt":"one turn", "model":{"provider":"openai","model":"gpt-test"},
        "workload":"sidekick.comments", "comment_review_prefix":"not admitted", "cache":{"ttl":"5m"}
    }))
    .unwrap();
    assert!(params.comment_review_prefix.is_none());
}

#[test]
fn mason_sends_warm_each_turn_but_readers_and_unknown_workers_do_not() {
    for (purpose, warm) in [
        ("mason", true),
        ("sidekick.explore", false),
        ("unknown", false),
    ] {
        let mut state = LlmRunnerRunState::default();
        for send_id in [
            "initial",
            "follow-up",
            "ask-answer",
            "resume-nudge",
            "stream-cut-resume",
        ] {
            let mut payload = json!({"prompt": "continue", "keep_warm": "off"});
            if send_id == "initial" {
                payload["model"] = json!({"provider": "anthropic", "model": "claude-test"});
                payload["work_class"] = json!(purpose);
                payload[SESSION_SEND_FRAME_KEY] = json!(true);
            }
            let request = prepare_recorded_worker_send(
                "seat",
                send_id,
                payload,
                SendDelivery::Queue,
                &mut state,
            )
            .unwrap();
            assert_eq!(
                request.get("keep_warm"),
                warm.then_some(&json!("auto")),
                "{purpose}/{send_id}: {request}"
            );
            assert_eq!(
                request.get("on_restart"),
                (purpose == "mason").then_some(&json!("resume")),
                "{purpose}/{send_id}: {request}"
            );
        }
    }
    // A resumed legacy task has no frame; its persisted task workload still
    // selects warming, and the internal workload selector never reaches Broca.
    let request = worker_send_request("seat", "legacy-resume",
        json!({"prompt": "continue", "model": {"provider": "anthropic", "model": "claude-test"}, "workload": "mason"}),
        &mut LlmRunnerRunState::default(),
    ).unwrap();
    assert_eq!(request["keep_warm"], "auto");
    assert_eq!(request["on_restart"], "resume");
    assert!(request.get("workload").is_none());
}

/// The task's model with another variant. A task pin can differ from the first send's frozen
/// frame: rows written by an older core carry a variant it lowered after a response deadline,
/// so every later admission must read the pin rather than the frame. Joins omit it.
fn model_with_variant(task: &ManagerTaskRecord, variant: &str) -> String {
    let mut model: Value = serde_json::from_str(task.model_json.as_deref().unwrap()).unwrap();
    model["variant"] = json!(variant);
    model.to_string()
}

#[test]
fn broca_deadline_revive_queue_uses_task_tier_while_steer_inherits() {
    let original_model = json!({"providerID": "openai", "modelID": "gpt-6.1-sol",
        "variant": "xhigh", "runner": {"provider": "openai", "model": "gpt-6.1-sol", "variant": "xhigh"}});
    for delivery in [SendDelivery::Queue, SendDelivery::Steer] {
        let mut task = ManagerTaskRecord {
            model_json: Some(original_model.to_string()),
            ..Default::default()
        };
        let mut state = LlmRunnerRunState::default();
        let first = prepare_task_worker_send(&task, "seat", "initial",
            json!({"prompt": "start", "model": original_model, "system": "You are Mason",
                "work_class": "mason", "conversation_key": "seat", "stop_when": broca_mason_stop_when(), SESSION_SEND_FRAME_KEY: true}),
            SendDelivery::Queue, &mut state).unwrap();
        assert_eq!(first["model"]["variant"], "xhigh");
        // The task pin changes on disk, but the first-send frame and nested runner identity
        // still carry xhigh when a restarted executor builds the continuation.
        task.model_json = Some(model_with_variant(&task, "high"));
        state = serde_json::from_str(&serde_json::to_string(&state).unwrap()).unwrap();
        assert_eq!(
            state.session_send_frame.as_ref().unwrap().repeated["model"]["variant"],
            "xhigh"
        );

        for send_id in ["revive", "follow-up", "ask-answer", "restart"] {
            // Include both stale durable intents and text-only ask answers. Queues select
            // the current pin; joins omit it, even when the pin differs from the run.
            let payload = if send_id == "ask-answer" {
                json!({"prompt": "hello"})
            } else {
                json!({"prompt": "hello", "model": original_model, "variant": "xhigh"})
            };
            let request =
                prepare_task_worker_send(&task, "seat", send_id, payload, delivery, &mut state)
                    .unwrap();
            let expected = match delivery {
                SendDelivery::Queue => r#"{"conversation_key":"seat","keep_warm":"auto","model":{"model":"gpt-6.1-sol","provider":"openai","variant":"high"},"on_restart":"resume","prompt":"hello","send_id":"@SEND_ID@","session_class":"mason","stop_when":[{"type":"loop_finished"}],"work_class":"mason"}"#,
                SendDelivery::Steer => r#"{"conversation_key":"seat","delivery":"steer","on_restart":"resume","prompt":"hello","send_id":"@SEND_ID@","session_class":"mason"}"#,
                SendDelivery::Interrupt => unreachable!("ordinary retry test only sends queue and steer"),
            }.replace("@SEND_ID@", send_id);
            assert_eq!(
                serde_json::to_string(&request).unwrap(),
                expected,
                "{delivery:?}/{send_id} must distinguish a new admission from a join"
            );
            assert_eq!(*state.last_send.as_ref().unwrap().request, request);
            state = serde_json::from_str(&serde_json::to_string(&state).unwrap()).unwrap();
        }
        // A later pin change must replace high with medium, not cache the first repair.
        task.model_json = Some(model_with_variant(&task, "medium"));
        let request = prepare_task_worker_send(
            &task,
            "seat",
            "revive-medium",
            json!({"prompt": "hello", "model": original_model}),
            delivery,
            &mut state,
        )
        .unwrap();
        if delivery == SendDelivery::Queue {
            assert_eq!(
                serde_json::to_string(&request["model"]).unwrap(),
                r#"{"model":"gpt-6.1-sol","provider":"openai","variant":"medium"}"#
            );
        } else {
            assert!(request.get("model").is_none());
            assert_eq!(
                state.session_send_frame.as_ref().unwrap().repeated["model"]["variant"],
                "xhigh",
                "a join must not refresh the admission frame"
            );
        }
    }
}

// Producer bytes from Broca's crates/broca-wire/tests/golden/ at broca commit
// f06a487a93d6b6a22a0008bea8d3fb4a036158ac:
// send_request.model_variant_queue.json (SHA-256
// 5510a982218491d1c40660c4a4ddb1399906795c32dd7a4a09273a2f7ee616ee) and
// send_request.model_variant_steer.json (SHA-256
// 21c6af3bfbf98e6b32ca6499e0870c3bbdf8a0f351c9e99d8eccaf199ffcb1ba).
// Broca's send_request_model_variant_goldens_convert_into_variant_requests test in
// crates/broca-module-serve/src/wire.rs pins these hashes and parses them through
// into_send_request. The files are compact JSON with no trailing newline.
fn assert_broca_deadline_send_matches_producer_golden(
    delivery: SendDelivery,
    golden_bytes: &[u8],
    golden_hash: &str,
) {
    use sha2::{Digest, Sha256};
    assert_eq!(format!("{:x}", Sha256::digest(golden_bytes)), golden_hash);
    let golden: Value = serde_json::from_slice(golden_bytes).unwrap();
    let mut task = ManagerTaskRecord {
        model_json: Some(
            json!({"providerID": "openai", "modelID": "gpt-6.1-sol", "variant": "xhigh"})
                .to_string(),
        ),
        ..Default::default()
    };
    let mut state = LlmRunnerRunState::default();
    prepare_task_worker_send(
        &task,
        "seat",
        "initial",
        json!({"prompt": "start", "conversation_key": "seat", "work_class": "mason",
            "stop_when": broca_mason_stop_when(), SESSION_SEND_FRAME_KEY: true}),
        SendDelivery::Queue,
        &mut state,
    )
    .unwrap();
    task.model_json = Some(model_with_variant(&task, "high"));
    state = serde_json::from_str(&serde_json::to_string(&state).unwrap()).unwrap();
    assert_eq!(
        state.session_send_frame.as_ref().unwrap().repeated["model"]["variant"],
        "xhigh"
    );
    let request = prepare_task_worker_send(
        &task,
        "seat",
        "s-1",
        json!({"prompt": "continue"}),
        delivery,
        &mut state,
    )
    .unwrap();

    // Compare only fields carried by the producer golden. Core additionally sends the
    // conversation key, stop conditions and workload attribution, which Broca accepts.
    // Compare model as a parsed value because JSON object key order has no wire meaning.
    for (field, expected) in golden.as_object().unwrap() {
        assert_eq!(
            request.get(field),
            Some(expected),
            "{delivery:?}/{field}: {request}"
        );
    }
    if delivery == SendDelivery::Queue {
        assert!(
            request.get("delivery").is_none(),
            "revivals queue: {request}"
        );
    }
    assert_eq!(request["conversation_key"], "seat");
    assert_eq!(request["stop_when"], broca_mason_stop_when());
    // Codex warms hit the session prefix again (Broca 0.3.188), so OpenAI mason
    // revives ask for warming like every other provider.
    assert_eq!(request["keep_warm"], "auto", "{request}");
}

#[test]
fn broca_deadline_queue_revive_matches_producer_model_variant_golden() {
    assert_broca_deadline_send_matches_producer_golden(
        SendDelivery::Queue,
        include_bytes!("../../../../prefrontal-core-module/tests/fixtures/send_request.model_variant_queue.json"),
        "5510a982218491d1c40660c4a4ddb1399906795c32dd7a4a09273a2f7ee616ee",
    );
}

#[test]
fn idle_mason_steer_asks_broca_to_resume_after_restart() {
    let mut state = LlmRunnerRunState {
        session_send_frame: Some(SessionSendFrame::capture(&json!({"work_class":"mason"}))),
        ..Default::default()
    };
    let mut request = prepare_recorded_worker_send(
        "seat",
        "idle-steer",
        json!({"prompt":"continue"}),
        SendDelivery::Steer,
        &mut state,
    )
    .unwrap();
    LlmRunnerConsumer::project_send_capabilities(
        "seat",
        &mut request,
        Some(json!({"majors":[{"version":"llm-runner/v1"}],"capabilities":["delivery_order"]})),
        false,
    )
    .unwrap();
    assert_eq!(request["delivery"], json!(["steer", "idle_start"]));
    assert_eq!(request["on_restart"], "resume");
}

#[test]
fn broca_join_steer_wire_inherits_run_settings_but_carries_restart_for_idle_start() {
    let task = ManagerTaskRecord {
        model_json: Some(
            json!({"providerID":"openai","modelID":"changed-model","variant":"medium"}).to_string(),
        ),
        ..Default::default()
    };
    let settings = json!({"model":{"providerID":"anthropic","modelID":"old-model","variant":"high"},
        "variant":"high", "generation":{"max_output_tokens":8192}, "cache":{"ttl":"1h"},
        "work_class":"mason", "conversation_key":"original-key", "keep_warm":"auto",
        "on_restart":"resume", "system":"original role", "stop_when":broca_mason_stop_when(),
        "tool_choice":{"type":"auto"}, "substrate_tool_declarations":[{"name":"legacy-tool"}]});
    for framed in [false, true] {
        let mut state = LlmRunnerRunState::default();
        if framed {
            state.session_send_frame = Some(SessionSendFrame::capture(&settings));
        }
        let original_frame = state.session_send_frame.clone();
        let mut payload = settings.clone();
        payload["parts"] = json!([{"type":"text","text":"continue"}]);
        request_steer(&mut payload);
        let delivery = worker_send_delivery(&state, "join", &payload, true);
        let request =
            prepare_task_worker_send(&task, "seat", "join", payload, delivery, &mut state).unwrap();
        let bytes = serde_json::to_vec(&request).unwrap();
        let wire: Value = serde_json::from_slice(&bytes).unwrap();
        for field in [
            "model",
            "variant",
            "generation",
            "tools",
            "cache",
            "keep_warm",
        ] {
            assert!(
                wire.get(field).is_none(),
                "join carries {field}: {}",
                String::from_utf8_lossy(&bytes)
            );
        }
        assert_eq!(
            wire,
            json!({"prompt":"continue","send_id":"join","conversation_key":"original-key","delivery":"steer","session_class":"mason","on_restart":"resume"})
        );
        assert_eq!(state.session_send_frame, original_frame);
    }
    // No model is required, even without a task pin or a legacy session frame.
    let request = prepare_task_worker_send(
        &ManagerTaskRecord::default(),
        "seat",
        "text-only",
        json!({"prompt":"answer"}),
        SendDelivery::Steer,
        &mut LlmRunnerRunState::default(),
    )
    .unwrap();
    assert_eq!(request["prompt"], "answer");
    assert!(request.get("model").is_none());
}

#[test]
fn broca_confirmed_idle_send_admits_with_model_and_run_settings() {
    let task = ManagerTaskRecord {
        model_json: Some(
            json!({"providerID":"openai","modelID":"new-model","variant":"medium"}).to_string(),
        ),
        ..Default::default()
    };
    let settings = json!({
        "model":{"providerID":"anthropic","modelID":"old-model","variant":"high"},
        "generation":{"max_output_tokens":8192}, "cache":{"ttl":"1h"},
        "work_class":"mason", "conversation_key":"original-key",
        "stop_when":broca_mason_stop_when(), "tool_choice":{"type":"auto"}
    });
    let mut state = LlmRunnerRunState {
        session_send_frame: Some(SessionSendFrame::capture(&settings)),
        ..Default::default()
    };
    let mut payload = json!({"prompt":"answer the idle worker"});
    request_steer(&mut payload);
    let delivery = worker_send_delivery_for_session(
        &state,
        "idle-answer",
        &payload,
        true,
        Some(LlmRunnerLineageRunState::Idle),
    );
    assert_eq!(delivery, SendDelivery::Queue);
    let request =
        prepare_task_worker_send(&task, "seat", "idle-answer", payload, delivery, &mut state)
            .unwrap();
    assert!(request.get("delivery").is_none(), "{request}");
    assert_eq!(
        request["model"],
        json!({"provider":"openai","model":"new-model","variant":"medium"})
    );
    assert!(request.get("generation").is_none(), "{request}");
    assert_eq!(request["cache"], settings["cache"]);
    assert_eq!(request["stop_when"], settings["stop_when"]);
    assert_eq!(request["keep_warm"], "auto");
    assert_eq!(request["on_restart"], "resume");
    assert_eq!(request["conversation_key"], "original-key");
}

#[test]
fn broca_live_or_unknown_session_keeps_joining_steer_policy() {
    for session_state in [
        None,
        Some(LlmRunnerLineageRunState::Active),
        Some(LlmRunnerLineageRunState::Paused),
        Some(LlmRunnerLineageRunState::Unknown),
        Some(LlmRunnerLineageRunState::Completed),
    ] {
        let mut state = LlmRunnerRunState::default();
        let mut payload = json!({"prompt":"join without changing settings"});
        request_steer(&mut payload);
        let delivery =
            worker_send_delivery_for_session(&state, "join", &payload, true, session_state);
        assert_eq!(delivery, SendDelivery::Steer, "{session_state:?}");
        let request = prepare_task_worker_send(
            &ManagerTaskRecord::default(),
            "seat",
            "join",
            payload,
            delivery,
            &mut state,
        )
        .unwrap();
        assert_eq!(request["delivery"], "steer");
        assert!(request.get("model").is_none(), "{request}");
        assert!(request.get("cache").is_none(), "{request}");
        assert!(request.get("keep_warm").is_none(), "{request}");
    }
}

#[test]
fn broca_idle_session_run_check_keeps_live_runs_and_defers_unknowable_ones() {
    use LlmRunnerLineageRunState as S;
    for state in [S::Active, S::Paused] {
        assert_eq!(
            classify_idle_session_run::<()>(Ok(Some(state))),
            IdleSessionRunCheck::Live(state)
        );
    }
    for state in [
        S::Completed,
        S::Cancelled,
        S::Error,
        S::Interrupted,
        S::Unknown,
        S::Idle,
    ] {
        assert_eq!(
            classify_idle_session_run::<()>(Ok(Some(state))),
            IdleSessionRunCheck::Idle,
            "{state:?}"
        );
    }
    assert_eq!(
        classify_idle_session_run::<()>(Ok(Some(S::Unrecognized))),
        IdleSessionRunCheck::Undetermined
    );
    assert_eq!(
        classify_idle_session_run::<()>(Ok(None)),
        IdleSessionRunCheck::Undetermined
    );
    assert_eq!(
        classify_idle_session_run(Err("module_reloading")),
        IdleSessionRunCheck::Undetermined
    );
}

#[test]
fn broca_idle_session_preserves_journaled_send_modes() {
    for mode in [
        SendDelivery::Queue,
        SendDelivery::Steer,
        SendDelivery::Interrupt,
    ] {
        let mut state = LlmRunnerRunState::default();
        state.send_deliveries.insert("retry".into(), mode);
        let delivery = worker_send_delivery_for_session(
            &state,
            "retry",
            &steer_prompt("retry the same send"),
            true,
            Some(LlmRunnerLineageRunState::Idle),
        );
        assert_eq!(delivery, mode);
    }
}

#[test]
fn broca_accepted_steer_retry_preserves_original_wire_bytes() {
    // This is an accepted request from a settings-bearing older core, not a request
    // built with the new join builder. The keyed runner refuses any byte change.
    let accepted = br#"{"cache":{"ttl":"1h"},"conversation_key":"original-key","delivery":"steer","generation":{"max_output_tokens":8192},"keep_warm":"off","model":{"model":"old-model","provider":"openai","variant":"high"},"on_restart":"interrupt","prompt":"original input","send_id":"accepted-steer","tools":[]}"#;
    let original: Value = serde_json::from_slice(accepted).unwrap();
    let mut writes = Vec::new();
    let mut fake_runner_send = |bytes: Vec<u8>| {
        assert_eq!(
            bytes, accepted,
            "the runner refuses changed bytes for an accepted send id"
        );
        writes.push(bytes);
    };
    fake_runner_send(serde_json::to_vec(&original).unwrap());
    let mut state = LlmRunnerRunState::default();
    state.pending_steers.insert(
        "accepted-steer".into(),
        PendingSteer {
            request: original,
            run_id: None,
            replaying: false,
            sent_at_ms: Some(1000),
            confirmation_error: None,
        },
    );
    state
        .send_deliveries
        .insert("accepted-steer".into(), SendDelivery::Steer);
    let mut state: LlmRunnerRunState =
        serde_json::from_str(&serde_json::to_string(&state).unwrap()).unwrap();
    let task = ManagerTaskRecord {
        agent: Some("mason".into()),
        model_json: Some(
            json!({"providerID":"anthropic","modelID":"new-pin","variant":"medium"}).to_string(),
        ),
        ..Default::default()
    };
    let payload = steer_prompt("a stale intent must not replace accepted input");
    let delivery = worker_send_delivery(&state, "accepted-steer", &payload, false);
    let replay = state.pending_steers["accepted-steer"].request.clone();
    let request = prepare_task_worker_send_or_replay(
        &task,
        Some("new title"),
        "seat",
        "accepted-steer",
        payload,
        delivery,
        Some(&replay),
        &mut state,
    )
    .unwrap();
    fake_runner_send(serde_json::to_vec(&request).unwrap());
    assert_eq!(writes.len(), 2, "the retry must reach the fake runner");
    assert_eq!(
        serde_json::to_vec(state.last_send.unwrap().request.as_ref()).unwrap(),
        accepted
    );
}

#[test]
fn broca_malformed_recorded_replay_without_send_id_returns_a_task_named_error() {
    let task = ManagerTaskRecord {
        background_task_id: "bg_malformed_replay".into(),
        ..Default::default()
    };
    let mut state = LlmRunnerRunState::default();
    state.last_send = Some(RecordedSend {
        send_id: "previous-send".into(),
        request: json!({"send_id":"previous-send","prompt":"previous input"}).into(),
        project_root: None,
        scope: None,
    });
    state.pending_steers.insert(
        "stored-steer".into(),
        PendingSteer {
            request: json!({"prompt":"stored input","delivery":"steer"}),
            ..Default::default()
        },
    );
    let mut state: LlmRunnerRunState =
        serde_json::from_str(&serde_json::to_string(&state).unwrap()).unwrap();
    let previous = state.last_send.clone();
    let replay = state.pending_steers["stored-steer"].request.clone();
    let error = prepare_task_worker_send_or_replay(
        &task,
        None,
        "seat",
        "stored-steer",
        json!({"prompt":"current input"}),
        SendDelivery::Steer,
        Some(&replay),
        &mut state,
    )
    .unwrap_err();
    match error {
        LlmRunnerConsumerError::Message(message) => assert_eq!(
            message,
            "task bg_malformed_replay: recorded replay request has no send_id"
        ),
        other => panic!("expected a typed replay validation error, got {other:?}"),
    }
    assert_eq!(
        state.last_send, previous,
        "an invalid replay must not replace the recorded send"
    );
}

#[test]
fn broca_undelivered_join_builds_a_full_settings_queue_and_freezes_its_retry() {
    let task = ManagerTaskRecord {
        model_json: Some(
            json!({"providerID":"openai","modelID":"current-pin","variant":"medium"}).to_string(),
        ),
        ..Default::default()
    };
    let payload = json!({"prompt":"original input", "model":{"providerID":"openai","modelID":"old-pin","variant":"high"},
        "generation":{"max_output_tokens":8192}, "cache":{"ttl":"1h"}, "conversation_key":"original-key", "work_class":"mason"});
    for framed in [false, true] {
        let mut state = LlmRunnerRunState::default();
        if framed {
            state.session_send_frame = Some(SessionSendFrame::capture(&payload));
        }
        let join = prepare_task_worker_send(
            &task,
            "seat",
            "join",
            payload.clone(),
            SendDelivery::Steer,
            &mut state,
        )
        .unwrap();
        assert!(join.get("model").is_none());
        let request = prepare_steer_next_turn_request(
            &task,
            None,
            "seat",
            "join",
            payload.clone(),
            &join,
            &state,
        )
        .unwrap();
        let bytes = serde_json::to_vec(&request).unwrap();
        let wire: Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(wire["send_id"], "broca-undelivered-steer-join");
        assert!(wire.get("delivery").is_none());
        assert_eq!(
            wire["model"],
            json!({"provider":"openai","model":"current-pin","variant":"medium"})
        );
        assert!(wire.get("generation").is_none(), "{wire}");
        assert_eq!(wire["cache"], payload["cache"]);
        assert_eq!(wire["keep_warm"], "auto");
        assert_eq!(wire["on_restart"], "resume");
        assert_eq!(wire.get("tools").is_none(), framed);
        let retried = prepare_task_worker_send_or_replay(
            &task,
            None,
            "seat",
            "join",
            json!({"prompt":"changed"}),
            SendDelivery::Queue,
            Some(&request),
            &mut state,
        )
        .unwrap();
        assert_eq!(serde_json::to_vec(&retried).unwrap(), bytes);
    }
    // Accepted legacy steers keep their frozen admission settings on the fresh-id queue.
    let legacy = json!({"prompt":"legacy input","send_id":"legacy","delivery":"steer",
        "model":{"provider":"anthropic","model":"frozen-model","variant":"high"},"keep_warm":"off",
        "context_limit": 200_000, "generation":{"max_output_tokens":8192,"top_p":0.5}});
    let mut expected = legacy.clone();
    expected["send_id"] = json!("broca-undelivered-steer-legacy");
    expected["on_restart"] = json!("resume");
    expected.as_object_mut().unwrap().remove("delivery");
    expected.as_object_mut().unwrap().remove("context_limit");
    expected["generation"] = json!({"top_p":0.5});
    let queued = prepare_steer_next_turn_request(
        &task,
        None,
        "seat",
        "legacy",
        payload,
        &legacy,
        &LlmRunnerRunState::default(),
    )
    .unwrap();
    assert_eq!(queued, expected);
}

fn send_tool_names(request: &Value) -> Vec<String> {
    request["tools"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|tool| tool.get("name").and_then(Value::as_str))
        .map(str::to_string)
        .collect()
}

/// Broca reads `tools` absent as "inherit the frozen set" and `tools: []` as a deliberate
/// tool-less run, so the encoder must keep an empty array on the wire and emit no key at all
/// for an inherited surface. An encoder that dropped empty arrays would turn "no tools" into
/// "keep the previous tools" without any error.
#[test]
fn session_send_encoder_keeps_empty_tools_and_omits_inherited_tools() {
    let payload = json!({
        "prompt": "one turn",
        "model": {"provider": "openai", "model": "gpt-test"}
    });
    let empty = build_send_payload("ses", "send-empty", payload.clone(), json!([])).unwrap();
    assert!(empty.contains("\"tools\":[]"), "{empty}");

    let inherited = serde_json::to_string(
        &send_request("ses", "send-inherit", payload, SendToolMode::Inherit).unwrap(),
    )
    .unwrap();
    assert!(!inherited.contains("\"tools\""), "{inherited}");
}

/// A Broca mason's first send carries its tools and role system prompt and records its frame.
/// A later send built from text alone (a nudge) omits tools and system, so Broca inherits the
/// frozen surface and keeps the lineage's leading system message, and carries byte-identical
/// model, tool choice, generation, cache, work class and stop conditions, which Broca does
/// not inherit. A session without a frame keeps the core worker helpers.
#[test]
fn later_worker_send_omits_tools_and_system_and_repeats_the_prefix_fields() {
    let tools = json!([
        {"name": "bash", "description": "bash", "input_schema": {"type": "object"}, "module": "aft"},
        {"name": "edit", "description": "edit", "input_schema": {"type": "object"}, "module": "aft"},
        {"name": "read", "description": "read", "input_schema": {"type": "object"}, "module": "aft"}
    ]);
    let mut state = LlmRunnerRunState::default();
    let first = json!({
        "parts": [{"type": "text", "text": "implement the brief"}],
        "model": {"providerID": "anthropic", "modelID": "claude-test", "variant": "high"},
        "system": "## Role\nYou are Mason",
        "tool_choice": {"type": "auto"},
        "generation": {"thinking": {"type": "enabled", "budget_tokens": 8000}},
        "cache": {"role": "primary", "ttl": "1h"},
        "work_class": "mason",
        "conversation_key": "caller-worker-affinity",
        "stop_when": broca_mason_stop_when(),
        "substrate_tool_declarations": tools,
        SESSION_SEND_FRAME_KEY: true
    });
    let first_request = worker_send_request("ses", "initial", first, &mut state).unwrap();
    assert!(
        first_request.get(SESSION_SEND_FRAME_KEY).is_none(),
        "the flag never reaches Broca"
    );
    assert_eq!(
        send_tool_names(&first_request),
        ["bash", "edit", "read", "ask", "notify", "knowhow", "sidekick"]
    );
    assert_eq!(first_request["system"], json!("## Role\nYou are Mason"));
    assert_eq!(
        first_request["stop_when"],
        json!([{"type": "loop_finished"}])
    );

    // The captured frame survives the durable run-state round trip.
    let mut state: LlmRunnerRunState =
        serde_json::from_str(&serde_json::to_string(&state).unwrap()).unwrap();
    // Shaped like the manager's worker nudge: prompt text and the task's model. It also carries a
    // system prompt, as a follow-up built by a future caller might; Broca refuses a different
    // system prompt on a lineage for good, so the frame must drop it.
    let nudge = json!({
        "parts": [{"type": "text", "text": "finish and declare"}],
        "model": {"providerID": "anthropic", "modelID": "claude-test"},
        "system": "## Role\nYou are a different role",
        "agent": "mason"
    });
    let nudge_request = worker_send_request("ses", "nudge", nudge, &mut state).unwrap();
    assert!(
        nudge_request.get("tools").is_none(),
        "a later send omits tools so Broca inherits the frozen surface: {nudge_request}"
    );
    assert!(
        nudge_request.get("system").is_none(),
        "the system prompt is already the lineage's leading message: {nudge_request}"
    );
    for field in [
        "model",
        "tool_choice",
        "generation",
        "cache",
        "work_class",
        "conversation_key",
        "stop_when",
    ] {
        assert!(
            first_request.get(field).is_some(),
            "first send carries {field}"
        );
        assert_eq!(
            serde_json::to_vec(&nudge_request[field]).unwrap(),
            serde_json::to_vec(&first_request[field]).unwrap(),
            "{field} must repeat byte-for-byte on a later send"
        );
    }

    // A Broca explore session: its first send declares the read tools (plus ask, added by the
    // worker send) and no system prompt of the module's own. A later reask must not replace
    // that frozen surface with `[ask]`, which would take the read tools away mid-session and
    // move the whole cached prefix.
    let mut explore = LlmRunnerRunState::default();
    let explore_first = json!({
        "parts": [{"type": "text", "text": "inspect the repository"}],
        "model": {"providerID": "openai", "modelID": "gpt-test"},
        "substrate_tool_declarations": [
            {"name": "read", "description": "read", "input_schema": {"type": "object"}, "module": "aft"},
            {"name": "search", "description": "search", "input_schema": {"type": "object"}, "module": "aft"}
        ],
        SESSION_SEND_FRAME_KEY: true
    });
    let explore_first_request =
        worker_send_request("ses-explore", "initial", explore_first, &mut explore).unwrap();
    assert_eq!(
        send_tool_names(&explore_first_request),
        ["read", "search", "ask", "notify", "knowhow", "sidekick"]
    );
    let explore_reask = json!({
        "parts": [{"type": "text", "text": "answer the question now"}],
        "model": {"providerID": "openai", "modelID": "gpt-test"},
        "agent": "explore"
    });
    let explore_reask_request =
        worker_send_request("ses-explore", "reask", explore_reask, &mut explore).unwrap();
    assert!(
        explore_reask_request.get("tools").is_none(),
        "an explore reask keeps the frozen read tools instead of replacing them: {explore_reask_request}"
    );
    assert!(explore_reask_request.get("system").is_none());
    assert_eq!(
        serde_json::to_vec(&explore_reask_request["model"]).unwrap(),
        serde_json::to_vec(&explore_first_request["model"]).unwrap()
    );

    // A session whose initial prompt recorded no frame keeps the worker helpers.
    let mut unframed = LlmRunnerRunState::default();
    let legacy_follow_up = json!({
        "parts": [{"type": "text", "text": "continue"}],
        "model": {"provider": "openai", "model": "gpt-test"}
    });
    let request = worker_send_request("ses", "follow", legacy_follow_up, &mut unframed).unwrap();
    assert_eq!(
        send_tool_names(&request),
        ["ask", "notify", "knowhow", "sidekick"]
    );
    assert!(request.get("system").is_none());
    assert!(request.get("stop_when").is_none());
}

#[test]
fn session_conversation_key_is_stable_for_followups_and_resumes() {
    let mut state = LlmRunnerRunState::default();
    let first = prepare_recorded_worker_send(
        "worker-session", "initial",
        json!({"prompt": "start", "model": {"provider": "anthropic", "model": "test"}, SESSION_SEND_FRAME_KEY: true}),
        SendDelivery::Queue, &mut state,
    ).unwrap();
    assert_eq!(first["session_class"], "mason");
    let key = first["conversation_key"]
        .as_str()
        .expect("the first send has caller affinity");
    assert!(key.len() <= 256 && key.bytes().all(|byte| (0x20..=0x7e).contains(&byte)));
    let mut resumed: LlmRunnerRunState =
        serde_json::from_str(&serde_json::to_string(&state).unwrap()).unwrap();
    assert_eq!(
        *resumed.last_send.as_ref().unwrap().request,
        first,
        "a verbatim resume retains the first send's key"
    );
    for prompt in ["nudge", "finalize", "ask answer"] {
        let follow = prepare_recorded_worker_send(
            "worker-session", prompt,
            json!({"prompt": prompt, "model": {"provider": "anthropic", "model": "test"}, "conversation_key": "must-not-replace-first-key"}),
            SendDelivery::Queue, &mut resumed,
        ).unwrap();
        assert_eq!(follow["session_class"], first["session_class"]);
        assert_eq!(
            follow["conversation_key"], key,
            "{prompt} keeps the first key"
        );
    }
    // Reader conclude turns and unframed resumes use the same session-id fallback,
    // independently of their send ids and tool modes.
    let follow = inherited_send_request(
        "worker-session",
        "conclude",
        json!({
            "prompt": "conclude", "model": {"provider": "anthropic", "model": "test"}
        }),
    )
    .unwrap();
    assert_eq!(follow["conversation_key"], key);
    let other = inherited_send_request(
        "other-session",
        "conclude",
        json!({
            "prompt": "conclude", "model": {"provider": "anthropic", "model": "test"}
        }),
    )
    .unwrap();
    assert_ne!(other["conversation_key"], key);

    // A resumed worker whose first send predates frame capture still has that
    // send's routing identity in its durable recorded request.
    let mut unframed = LlmRunnerRunState::default();
    let initial = prepare_recorded_worker_send(
        "old-worker", "initial", json!({"prompt": "start", "model": {"provider": "anthropic", "model": "test"}, "conversation_key": "old-caller-key"}),
        SendDelivery::Queue, &mut unframed,
    ).unwrap();
    let mut unframed: LlmRunnerRunState =
        serde_json::from_str(&serde_json::to_string(&unframed).unwrap()).unwrap();
    let later = prepare_recorded_worker_send(
        "old-worker",
        "resume",
        json!({"prompt": "continue", "model": {"provider": "anthropic", "model": "test"}}),
        SendDelivery::Queue,
        &mut unframed,
    )
    .unwrap();
    assert_eq!(later["conversation_key"], initial["conversation_key"]);
}

/// A Broca worker with a worktree binds its Broca session to the worktree path, never the
/// parent checkout it was launched from. Broca opens every tool route with this bind identity,
/// and the tool provider resolves relative paths and runs commands from its project root, so
/// this is the directory a Broca mason's tool calls run in.
#[test]
fn broca_worker_bind_root_is_the_task_worktree_not_the_parent_checkout() {
    let task = ManagerTaskRecord {
        background_task_id: "bg_worktree_bind".into(),
        session_id: Some("bg_worktree_bind".into()),
        parent_directory: Some("/repo/parent".into()),
        worktree_json: Some(
            json!({
                "path": "/worktrees/bg_worktree_bind",
                "branch": "alfonso/task/bg_worktree_bind",
                "baseSha": "1a2b3c4d",
                "repoRoot": "/repo/parent"
            })
            .to_string(),
        ),
        ..Default::default()
    };
    let root = task_project_root(Path::new("/daemon/root"), &task);
    assert_eq!(root, Path::new("/worktrees/bg_worktree_bind"));
    let identity = bind_identity(&root, "bg_worktree_bind");
    assert!(serde_json::to_value(&identity)
        .unwrap()
        .get("project_root")
        .is_none());
    assert_eq!(identity.session, "alfonso:bg_worktree_bind");
}

/// The mason declaration is harvested from a Broca transcript read the same way as from an
/// OpenCode transcript: the last block in this run's assistant text wins, and a block from an
/// earlier run of the same session is fenced out by its own creation time.
#[test]
fn mason_declaration_is_harvested_from_a_broca_transcript() {
    let declaration = |sha: &str| {
        format!(
            "Done.\n<alfonso_background_result>{{\"mutation_evidence\":[],\"confidence\":null,\"least_confident\":[],\"status\":\"completed\",\"changed_files\":[\"src/lib.rs\"],\"commit_sha\":\"{sha}\",\"verified\":[\"cargo test - passed\"],\"artifacts\":{{}},\"notes\":[]}}</alfonso_background_result>"
        )
    };
    let envelope: LlmRunnerReadEnvelope = serde_json::from_value(json!({
        "messages": [
            {"ordinal": 0, "message": {"role": "user", "content": [{"type": "text", "text": "implement"}]}, "created_at_ms": 900},
            {"ordinal": 1, "message": {"role": "assistant", "content": [{"type": "text", "text": declaration("old-run")}]}, "created_at_ms": 950},
            {"ordinal": 2, "message": {"role": "assistant", "content": [
                {"type": "tool_call", "id": "call-1", "name": "bash", "arguments": {"command": "git commit -m x"}}
            ]}, "created_at_ms": 1_100},
            {"ordinal": 3, "message": {"role": "assistant", "content": [
                {"type": "text", "text": declaration("abc123")},
                {"type": "turn_end", "stop_reason": "stop"}
            ]}, "created_at_ms": 1_200}
        ],
        "lineage_state": {"state": "completed", "reason": "Completed"}
    }))
    .unwrap();
    let messages = read_envelope_to_canonical(envelope);
    let parsed = crate::finalization_contract::latest_mason_result_since(&messages, 1_000)
        .expect("this run's declaration");
    assert_eq!(parsed.commit_sha.as_deref(), Some("abc123"));
    assert_eq!(parsed.changed_files, ["src/lib.rs".to_string()]);
    let block = crate::finalization_contract::latest_mason_result_block_since(&messages, 1_000)
        .expect("the full tagged block for delivery");
    assert!(
        block.contains("\"verified\":[\"cargo test - passed\"]"),
        "{block}"
    );
    assert!(
        crate::finalization_contract::latest_mason_result_since(&messages, 1_300).is_none(),
        "a run that started after every declaration has none"
    );
}

#[test]
fn broca_transcript_rejects_a_non_numeric_ordinal() {
    let value = json!({"messages": [{"ordinal": "not-an-ordinal", "message": {"role": "assistant", "content": []}}], "lineage_state": {"state": "active"}});
    let error = read_snapshot_from_wire_value(value)
        .unwrap_err()
        .to_string();
    assert!(
        error.contains("not-an-ordinal") && error.contains("u64"),
        "{error}"
    );
}

#[test]
fn send_request_preserves_generation_controls() {
    let request = send_request(
        "ses",
        "send-1",
        json!({
            "prompt": "gather evidence",
            "model": {
                "provider": "openai",
                "model": "gpt-5.4-mini-fast",
                "variant": "priority"
            },
            "generation": { "temperature": 0.1 },
        }),
        SendToolMode::Empty,
    )
    .expect("send request with generation");
    assert_eq!(request["generation"]["temperature"], json!(0.1));
    // Monikers ride through verbatim: the engine translates -fast at its own
    // resolution boundary.
    assert_eq!(
        request["model"],
        json!({
            "provider": "openai",
            "model": "gpt-5.4-mini-fast",
            "variant": "priority"
        })
    );
}

#[test]
fn send_request_drops_legacy_step_limit_but_keeps_mason_stop_condition() {
    let request = send_request(
        "ses",
        "send-2",
        json!({
            "prompt": "gather evidence",
            "model": { "provider": "openai", "model": "gpt-5.4-mini" },
            "stop_when": [{ "type": "step_count", "n": 40 }, { "type": "loop_finished" }],
        }),
        SendToolMode::Empty,
    )
    .expect("send request with stop_when");
    assert_eq!(request["stop_when"], json!([{ "type": "loop_finished" }]));
}

#[test]
fn send_request_ignores_legacy_tool_call_budget() {
    let budget = json!({
        "nudges": [
            { "at_tool_calls": 20, "text": "wrap up" },
            { "at_tool_calls": 25, "text": "finish now" }
        ],
        "finalize_at_tool_calls": 30,
        "finalize_text": "return final JSON",
    });
    let request = send_request(
        "ses",
        "send-budget",
        json!({
            "prompt": "gather evidence",
            "model": { "provider": "openai", "model": "gpt-5.4-mini" },
            "budget": budget,
        }),
        SendToolMode::Empty,
    )
    .expect("send request with budget");
    assert!(request.get("budget").is_none());
}

#[test]
fn send_request_omits_stop_when_when_absent() {
    let request = send_request(
        "ses",
        "send-3",
        json!({
            "prompt": "gather evidence",
            "model": { "provider": "openai", "model": "gpt-5.4-mini" },
        }),
        SendToolMode::Empty,
    )
    .expect("send request without stop_when");
    assert!(request.get("stop_when").is_none());
}

#[test]
fn test_is_anthropic_family() {
    assert!(is_anthropic_family("anthropic/claude-3-5-sonnet"));
    assert!(is_anthropic_family("anthropic-platform/claude-opus-4-1"));
    assert!(is_anthropic_family(
        "anthropic-platform-work/claude-opus-4-1"
    ));
    assert!(!is_anthropic_family("anthropic-platformx/claude-opus-4-1"));
    assert!(is_anthropic_family("google/antigravity-claude-3-5-sonnet"));
    assert!(!is_anthropic_family("openai/gpt-4o"));
    assert!(!is_anthropic_family("google/gemini-1.5-pro"));
}

#[test]
fn send_request_preserves_cache_allowlist() {
    let cache = json!({
        "key": "test-key",
        "role": "primary",
        "ttl": "5m"
    });
    let request = send_request(
        "ses",
        "send-cache",
        json!({
            "prompt": "test prompt",
            "model": { "provider": "openai", "model": "gpt-4o" },
            "cache": cache.clone(),
        }),
        SendToolMode::Empty,
    )
    .expect("send request with cache");
    assert_eq!(request["cache"], cache);
}

#[test]
fn wire_content_drops_redacted_and_untyped_metadata_but_names_unknown_parts() {
    assert!(wire_content_to_part(json!({
        "type": "redacted_reasoning",
        "data": "encrypted"
    }))
    .is_none());
    assert!(wire_content_to_part(json!({
        "provider_format": "codex",
        "data": "encrypted"
    }))
    .is_none());
    assert!(matches!(
        wire_content_to_page_part(json!({"type": "provider_trace"})),
        Some(LlmRunnerReadPagePart::Unknown { raw_kind, .. })
            if raw_kind == "provider_trace"
    ));
    assert!(matches!(
        wire_content_to_part(json!({"text": "answer"})),
        Some(CanonicalPart::Text { text }) if text == "answer"
    ));
}

#[test]
fn reasoning_without_text_keeps_no_provider_signature_or_data() {
    let part = wire_content_to_page_part(json!({
        "type": "reasoning",
        "signature": "provider-signed",
        "data": "encrypted",
        "pruned_bytes": 12
    }));
    let Some(LlmRunnerReadPagePart::Unknown { raw_kind, raw }) = part else {
        panic!("a reasoning block without text stays an unknown part: {part:?}");
    };
    assert_eq!(raw_kind, "reasoning");
    assert_eq!(raw, json!({"type": "reasoning", "pruned_bytes": 12}));
}

#[test]
fn test_substrate_worker_send_cache() {
    // substrate worker send on anthropic carries role+ttl and no key
    let mut payload_anthropic = json!({
        "prompt": "test prompt",
        "model": { "provider": "anthropic", "model": "claude-3-5-sonnet" },
    });
    let provider = "anthropic";
    let model = "claude-3-5-sonnet";
    if is_anthropic_family_from_parts(provider, model) {
        payload_anthropic["cache"] = json!({
            "role": "primary",
            "ttl": "5m"
        });
    }
    let request_anthropic =
        send_request("ses", "send-1", payload_anthropic, SendToolMode::Worker).unwrap();
    assert_eq!(request_anthropic["cache"]["role"], "primary");
    assert_eq!(request_anthropic["cache"]["ttl"], "5m");
    assert!(request_anthropic["cache"].get("key").is_none());

    // substrate worker send on openai carries no cache at all
    let mut payload_openai = json!({
        "prompt": "test prompt",
        "model": { "provider": "openai", "model": "gpt-4o" },
    });
    let provider_openai = "openai";
    let model_openai = "gpt-4o";
    if is_anthropic_family_from_parts(provider_openai, model_openai) {
        payload_openai["cache"] = json!({
            "role": "primary",
            "ttl": "5m"
        });
    }
    let request_openai =
        send_request("ses", "send-2", payload_openai, SendToolMode::Worker).unwrap();
    assert!(request_openai.get("cache").is_none());
}

/// Broca's `StatusParams` has one field, `run_id`. Holding a run id must ask for that run;
/// a `session` or `submission_id` key would be ignored by Broca and return session status,
/// which reads `idle` after every terminal.
#[test]
fn run_status_params_carry_only_the_run_id() {
    assert_eq!(
        run_status_params(Some("run-sid-abc")),
        json!({ "run_id": "run-sid-abc" })
    );
    assert_eq!(run_status_params(None), json!({}));
}

/// A completed run whose last step has finish reason content_filter (Anthropic
/// `stop_reason: "refusal"`) maps to ended, not idle. The refusal is read off
/// the status, so no completion check or nudge re-asks the model. A completed
/// run whose last step stopped normally stays idle.
#[test]
fn a_completed_run_whose_last_step_was_refused_maps_to_ended_not_idle() {
    let refused = decode_status(json!({
        "state": "completed",
        "final_step_finish_reason": "content_filter",
        "usage": { "input_tokens": 1, "cached_input_tokens": 0, "cache_write_tokens": 0, "output_tokens": 9, "reasoning_tokens": 9 },
    }));
    assert_eq!(
        refused.final_step_finish_reason.as_deref(),
        Some("content_filter")
    );
    assert!(refused.provider_refused());
    assert_eq!(
        map_status_snapshot(&refused, false),
        CanonicalStatus::Terminal {
            kind: TerminalKind::Crashed
        }
    );
    let stopped =
        decode_status(json!({ "state": "completed", "final_step_finish_reason": "stop" }));
    assert!(!stopped.provider_refused());
    assert_eq!(map_status_snapshot(&stopped, false), CanonicalStatus::Idle);

    let finished = |finish: &str| {
        map_control_unit_to_canonical_events(
            "ses",
            &json!({ "type": "run_finished", "run_id": "run-1", "reason": "completed", "final_step_finish_reason": finish }),
            false,
        )
    };
    assert!(
        finished("content_filter").contains(&CanonicalEvent::SessionStatus {
            session_id: "ses".to_string(),
            status: CanonicalStatus::Terminal {
                kind: TerminalKind::Crashed
            },
        })
    );
    assert!(finished("stop").contains(&CanonicalEvent::SessionStatus {
        session_id: "ses".to_string(),
        status: CanonicalStatus::Idle,
    }));
    assert_eq!(
        provider_refusal_reason("anthropic"),
        "Anthropic refused the input on safety grounds"
    );
}

fn decode_status(result: Value) -> LlmRunnerStatusSnapshot {
    let bytes = serde_json::to_vec(&json!({ "result": result })).unwrap();
    status_snapshot_from_envelope(parse_envelope(OP_RUN_STATUS, &bytes).unwrap())
}

#[test]
fn run_status_output_ceiling_golden_preserves_the_typed_permanent_error() {
    use sha2::{Digest, Sha256};
    assert_eq!(
        format!("{:x}", Sha256::digest(OUTPUT_CEILING_GOLDEN)),
        "59d6bb3c0b8046b1dc2858199fb14b352a5fedac243a4ccbba885726c36148f4"
    );
    let snapshot = decode_status(serde_json::from_slice(OUTPUT_CEILING_GOLDEN).unwrap());
    assert_eq!(snapshot.state, Some(LlmRunnerLineageRunState::Error));
    assert_eq!(snapshot.undelivered_steers, Some(Vec::new()));
    let error = snapshot.error.as_ref().unwrap();
    assert_eq!(error["class"], "permanent");
    assert_eq!(error["provider_code"], "output_ceiling");
    assert_eq!(
        error["message"],
        "output ceiling reached mid tool call: finish=length, max_output_tokens=8192 (tool write_file, 32 argument bytes received; provider stop reason max_tokens, output_tokens=8192)"
    );
    assert_eq!(
        map_status_snapshot(&snapshot, true),
        CanonicalStatus::Terminal {
            kind: TerminalKind::Crashed
        }
    );
}

#[test]
fn run_status_active_with_step_golden_decodes_the_current_model_step() {
    use sha2::{Digest, Sha256};
    assert_eq!(
        format!("{:x}", Sha256::digest(ACTIVE_WITH_STEP_GOLDEN)),
        "f7dba1466d02bc58e09e037b276c09397418abf023a1eb8371567b9a2d7bfae6"
    );
    assert!(!ACTIVE_WITH_STEP_GOLDEN.ends_with(b"\n"));
    let snapshot = decode_status(serde_json::from_slice(ACTIVE_WITH_STEP_GOLDEN).unwrap());
    assert_eq!(snapshot.state, Some(LlmRunnerLineageRunState::Active));
    assert_eq!(
        snapshot.step,
        Some(LlmRunnerStepStatus {
            attempt: 0,
            attempt_started_at_ms: 1_790_000_000_001,
            last_content_at_ms: Some(1_790_000_000_002),
            max_content_gap_ms: Some(1),
            max_content_gap_ended_at_ms: Some(1_790_000_000_002),
            started_at_ms: 1_790_000_000_000,
            step_id: 1,
        })
    );
}

#[test]
fn run_status_step_is_optional_and_tolerates_unknown_or_malformed_metadata() {
    let legacy = decode_status(json!({"state":"active"}));
    assert_eq!(legacy.state, Some(LlmRunnerLineageRunState::Active));
    assert!(legacy.step.is_none());

    let valid = json!({
        "attempt": 2,
        "attempt_started_at_ms": 1_790_000_000_001_i64,
        "started_at_ms": 1_790_000_000_000_i64,
        "step_id": 6,
        "future_field": "ignored"
    });
    let tolerant = decode_status(json!({"state":"active", "step":valid}));
    assert_eq!(tolerant.state, Some(LlmRunnerLineageRunState::Active));
    assert_eq!(
        tolerant.step,
        Some(LlmRunnerStepStatus {
            attempt: 2,
            attempt_started_at_ms: 1_790_000_000_001,
            last_content_at_ms: None,
            max_content_gap_ms: None,
            max_content_gap_ended_at_ms: None,
            started_at_ms: 1_790_000_000_000,
            step_id: 6,
        })
    );

    let malformed_content = decode_status(json!({
        "state":"active",
        "step": {
            "attempt": 2,
            "attempt_started_at_ms": 1_790_000_000_001_i64,
            "last_content_at_ms": "not-a-timestamp",
            "started_at_ms": 1_790_000_000_000_i64,
            "step_id": 6
        }
    }));
    assert_eq!(
        malformed_content.state,
        Some(LlmRunnerLineageRunState::Active)
    );
    assert!(malformed_content.step.is_none());

    let malformed = decode_status(json!({
        "state":"active",
        "step":{"attempt":"two","started_at_ms":1}
    }));
    assert_eq!(malformed.state, Some(LlmRunnerLineageRunState::Active));
    assert!(malformed.step.is_none());
}

#[test]
fn run_status_step_gap_fields_are_optional_but_must_be_numeric_when_present() {
    let golden: Value = serde_json::from_slice(ACTIVE_WITH_STEP_GOLDEN).unwrap();
    for key in [
        "last_content_at_ms",
        "max_content_gap_ms",
        "max_content_gap_ended_at_ms",
    ] {
        for malformed in [Value::Null, json!("not-a-number")] {
            let mut reply = golden.clone();
            reply["step"][key] = malformed;
            let snapshot = decode_status(reply);
            assert_eq!(snapshot.state, Some(LlmRunnerLineageRunState::Active));
            assert!(
                snapshot.step.is_none(),
                "malformed {key} must not reject the status reply"
            );
        }
    }
    let mut retry = golden;
    let step = retry["step"].as_object_mut().unwrap();
    for key in [
        "last_content_at_ms",
        "max_content_gap_ms",
        "max_content_gap_ended_at_ms",
    ] {
        step.remove(key);
    }
    step.insert("attempt".into(), json!(1));
    step.insert("attempt_started_at_ms".into(), json!(1_790_000_100_000_i64));
    step.insert("future_field".into(), json!({"ignored": true}));
    let step = decode_status(retry).step.unwrap();
    assert_eq!(step.attempt, 1);
    assert_eq!(step.attempt_started_at_ms, 1_790_000_100_000);
    assert_eq!(step.last_content_at_ms, None);
    assert_eq!(step.max_content_gap_ms, None);
    assert_eq!(step.max_content_gap_ended_at_ms, None);
}

#[test]
fn run_status_paused_auth_golden_preserves_the_frozen_credential() {
    use sha2::{Digest, Sha256};
    assert_eq!(
        format!("{:x}", Sha256::digest(PAUSED_AUTH_ROUTED_GOLDEN)),
        "fe8e4750b53136b6959d8e1e505c7214652094bcd9aa7c739d9165e632377917"
    );
    assert!(!PAUSED_AUTH_ROUTED_GOLDEN.ends_with(b"\n"));
    // The production decoder consumes the management envelope; the producer
    // golden is the bare result body, so wrap it without changing its values.
    let snapshot = decode_status(serde_json::from_slice(PAUSED_AUTH_ROUTED_GOLDEN).unwrap());
    let auth = snapshot.auth.as_ref().unwrap();
    assert_eq!(auth.credential_id, "oauth:anthropic:example");
    assert_eq!(auth.account_ref.as_deref(), Some("acct-example-0002"));
    assert_eq!(auth.path.as_deref(), Some("routed"));
    assert_eq!(
        map_status_snapshot(&snapshot, true),
        CanonicalStatus::Waiting {
            on: WaitingOn::AuthRequired
        }
    );
}

#[test]
fn run_status_absent_or_partial_auth_stays_unknown_without_losing_the_pause() {
    for auth in [
        Value::Null,
        json!({}),
        json!({"path":"routed", "account_ref":"acct-example-0002"}),
        json!({"credential_id":""}),
        json!({"credential_id":42}),
        json!({"credential_id":"oauth:anthropic:example", "account_ref":42}),
        json!({"credential_id":"oauth:anthropic:example", "path":42}),
    ] {
        let snapshot =
            decode_status(json!({"state":"paused", "reason":"auth_required", "auth":auth}));
        assert!(snapshot.auth.is_none(), "{auth}: {snapshot:?}");
        assert_eq!(
            map_status_snapshot(&snapshot, true),
            CanonicalStatus::Waiting {
                on: WaitingOn::AuthRequired
            }
        );
    }
    assert!(
        decode_status(json!({"state":"paused", "reason":"auth_required"}))
            .auth
            .is_none()
    );
}

#[test]
fn run_status_auth_keeps_optional_and_unseen_paths_open() {
    let auth = decode_status(json!({"state":"paused", "reason":"auth_required", "auth":{"credential_id":"oauth:anthropic:example"}})).auth.unwrap();
    assert!(auth.account_ref.is_none() && auth.path.is_none());
    for path in ["routed", "pinned", "default", "new-producer-fallback"] {
        let snapshot = decode_status(
            json!({"state":"paused", "reason":"restart", "auth":{"credential_id":"oauth:anthropic:example", "path":path}}),
        );
        assert_eq!(snapshot.auth.unwrap().path.as_deref(), Some(path));
    }
}

/// Every known status decodes, while future states stay distinct from a missing run.
#[test]
fn run_status_distinguishes_missing_runs_from_unrecognized_future_states() {
    use LlmRunnerLineageRunState as S;
    for (wire, expected) in [
        ("idle", S::Idle),
        ("active", S::Active),
        ("running", S::Active),
        ("paused", S::Paused),
        ("interrupted", S::Interrupted),
        ("completed", S::Completed),
        ("max_steps", S::MaxSteps),
        ("cancelled", S::Cancelled),
        ("error", S::Error),
        ("transform_unavailable", S::TransformUnavailable),
        ("unknown", S::Unknown),
        ("a_state_from_a_newer_broca", S::Unrecognized),
    ] {
        assert_eq!(
            decode_status(json!({ "state": wire, "retries_used": 0 })).state,
            Some(expected),
            "state {wire}"
        );
    }
}

#[test]
fn per_run_status_keeps_terminals_apart_and_never_reads_them_idle() {
    let interrupted = CanonicalStatus::Terminal {
        kind: TerminalKind::Interrupted,
    };
    let snapshot = decode_status(json!({
        "state": "interrupted",
        "indeterminate_tool_calls": ["call-1", "call-2"],
        "retries_used": 0
    }));
    assert_eq!(
        snapshot.indeterminate_tool_calls,
        Some(vec!["call-1".to_string(), "call-2".to_string()])
    );
    assert_eq!(map_status_snapshot(&snapshot, false), interrupted);
    assert_eq!(map_status_snapshot(&snapshot, true), interrupted);
    // Another caller's cancel is a decision, not a crash.
    assert_eq!(
        map_status_snapshot(&decode_status(json!({ "state": "cancelled" })), false),
        interrupted
    );
    // Broca holds no record of the run: never idle, never completed.
    assert_eq!(
        map_status_snapshot(&decode_status(json!({ "state": "unknown" })), false),
        interrupted
    );
    assert_eq!(
        map_status_snapshot(&decode_status(json!({ "state": "error" })), false),
        CanonicalStatus::Terminal {
            kind: TerminalKind::Crashed
        }
    );
    // A paused run keeps its reason, and the reason is not read as a terminal.
    let paused = decode_status(json!({ "state": "paused", "reason": "auth_required" }));
    assert_eq!(
        paused.pause_reason,
        Some(LlmRunnerPauseReason::AuthRequired)
    );
    // Non-terminal, but not generating either: the lifecycle must see it parked on re-auth,
    // not busy.
    assert_eq!(
        map_status_snapshot(&paused, false),
        CanonicalStatus::Waiting {
            on: WaitingOn::AuthRequired
        }
    );
    assert_eq!(
        map_status_snapshot(
            &decode_status(json!({ "state": "paused", "reason": "quota_hold" })),
            false
        ),
        CanonicalStatus::Waiting {
            on: WaitingOn::Paused
        }
    );
    assert_eq!(
        map_status_snapshot(
            &decode_status(json!({ "state": "transform_unavailable" })),
            false
        ),
        CanonicalStatus::Waiting {
            on: WaitingOn::TransformUnavailable
        }
    );
    assert_eq!(
        map_status_snapshot(&decode_status(json!({ "state": "active" })), false),
        CanonicalStatus::Active
    );
    assert_eq!(
        map_status_snapshot(&decode_status(json!({ "state": "completed" })), false),
        CanonicalStatus::Idle
    );
}

fn control_frame(unit: Value) -> Vec<u8> {
    serde_json::to_vec(&json!({
        "kind": "control",
        "cursor": { "wal_seq": 9, "sub_index": 0 },
        "unit": unit,
    }))
    .unwrap()
}

/// A RunFinished shaped like Broca's wire (`ControlUnit::RunFinished`): the calls in doubt
/// reach the run outcome verbatim, and the run is interrupted whoever else was stopping it.
#[test]
fn interrupted_run_finished_carries_indeterminate_tool_calls_verbatim() {
    let frame = control_frame(json!({
        "type": "run_finished",
        "run_id": "run-sid-Example000000000000014",
        "reason": "interrupted",
        "usage": {
            "input_tokens": 10, "cached_input_tokens": 0, "cache_write_tokens": 0,
            "output_tokens": 2, "reasoning_tokens": 0
        },
        "indeterminate_tool_calls": ["toolu_01A", "call_b-2"],
        "retries_used": 0
    }));
    let foreign = parse_subscription_event("ses", &frame, false).unwrap();
    assert_eq!(
        foreign.run_outcome,
        Some(LlmRunnerRunOutcome {
            spend_limit: None,
            run_id: Some("run-sid-Example000000000000014".into()),
            state: LlmRunnerLineageRunState::Interrupted,
            cancel_origin: None,
            indeterminate_tool_calls: Some(vec!["toolu_01A".into(), "call_b-2".into()]),
            pause_reason: None,
        })
    );
    assert_eq!(
        foreign.run_observation,
        Some(HarnessRunObservation::Interrupted)
    );
    assert_eq!(
        foreign.events,
        vec![
            CanonicalEvent::TurnEnded {
                session_id: "ses".into(),
                stop_reason: StopReason::Aborted,
            },
            CanonicalEvent::SessionStatus {
                session_id: "ses".into(),
                status: CanonicalStatus::Terminal {
                    kind: TerminalKind::Interrupted
                },
            },
        ]
    );
    let report = run_outcome_report(foreign.run_outcome.as_ref().unwrap()).unwrap();
    assert!(report.contains("toolu_01A, call_b-2"), "{report}");

    // Our cancel landing on an ambiguous dispatch is still interrupted, not a clean cancel.
    let ours = parse_subscription_event("ses", &frame, true).unwrap();
    let outcome = ours.run_outcome.unwrap();
    assert_eq!(outcome.state, LlmRunnerLineageRunState::Interrupted);
    assert_eq!(outcome.cancel_origin, Some(LlmRunnerCancelOrigin::Ours));
    assert_eq!(
        outcome.indeterminate_tool_calls,
        Some(vec!["toolu_01A".into(), "call_b-2".into()])
    );
    assert_eq!(
        ours.run_observation,
        Some(HarnessRunObservation::Interrupted)
    );
}

#[test]
fn cancelled_run_finished_records_who_cancelled_and_never_reads_as_a_crash() {
    let frame =
        control_frame(json!({ "type": "run_finished", "run_id": "r", "reason": "cancelled" }));
    let foreign = parse_subscription_event("ses", &frame, false).unwrap();
    let outcome = foreign.run_outcome.unwrap();
    assert_eq!(outcome.state, LlmRunnerLineageRunState::Cancelled);
    assert_eq!(outcome.cancel_origin, Some(LlmRunnerCancelOrigin::Foreign));
    assert!(foreign
        .events
        .iter()
        .all(|event| !matches!(event, CanonicalEvent::SessionError { .. })));
    assert!(foreign.events.contains(&CanonicalEvent::SessionStatus {
        session_id: "ses".into(),
        status: CanonicalStatus::Terminal {
            kind: TerminalKind::Interrupted
        },
    }));
    let ours = parse_subscription_event("ses", &frame, true).unwrap();
    assert_eq!(
        ours.run_outcome.unwrap().cancel_origin,
        Some(LlmRunnerCancelOrigin::Ours)
    );
    assert_eq!(ours.run_observation, Some(HarnessRunObservation::Cancelled));
    assert!(ours.events.contains(&CanonicalEvent::SessionStatus {
        session_id: "ses".into(),
        status: CanonicalStatus::Idle,
    }));
}

#[test]
fn paused_unit_surfaces_its_reason_to_the_operator() {
    let paused = parse_subscription_event(
        "ses",
        &control_frame(json!({ "type": "paused", "run_id": "r", "reason": "auth_required" })),
        false,
    )
    .unwrap();
    let outcome = paused.run_outcome.unwrap();
    assert_eq!(outcome.state, LlmRunnerLineageRunState::Paused);
    assert_eq!(
        outcome.pause_reason,
        Some(LlmRunnerPauseReason::AuthRequired)
    );
    let report = run_outcome_report(&outcome).unwrap();
    assert!(report.contains("re-authentication"), "{report}");
    assert_eq!(paused.run_observation, Some(HarnessRunObservation::Paused));
}

/// Goldens computed by Broca's own functions: `broca-provider/src/hash.rs` (`fnv1a128`,
/// `base62`) compiled verbatim and applied to Broca's `run_id_for_send` seed
/// (`broca-module-serve/src/serve.rs`, `send_id_scope`), broca checkout d7a60877. The seed
/// is `root␟broca␟alfonso:<session>␟<send_id>` because `bind_identity` adds the prefix.
#[test]
fn derived_send_ids_match_brocas_run_id_for_send() {
    assert_eq!(
        deterministic_run_id_for_send(Some(Path::new("/tmp/project-a")), "s1", "logical-send"),
        "run-sid-AwT1xcEOf1gtpOfvabQbk7"
    );
    assert_eq!(
        deterministic_run_id_for_send(Some(Path::new("/work/repo")), "ses_worker", "effect-42"),
        "run-sid-B3MSYYAqLJYvGTqiPHbQv"
    );
}

/// `not_active` only says the id is not the running run. It must not settle a cancel by
/// itself: only a finished run state does.
#[test]
fn cancel_not_active_is_unknown_target_until_the_run_is_proved_ended() {
    assert_eq!(
        parse_cancel_reply(&json!("not_active")).unwrap(),
        CancelReply::NotActive
    );
    let ack = parse_envelope(
        OP_RUN_CANCEL,
        include_bytes!("../../../../../test-vectors/broca-llm-runner-0821-writer-v1/owner-cancel-flow.before.json"),
    )
    .unwrap();
    assert_eq!(parse_cancel_reply(&ack).unwrap(), CancelReply::Ack);
    assert!(parse_cancel_reply(&json!({})).is_err());
    use LlmRunnerLineageRunState as S;
    for state in [
        S::Completed,
        S::MaxSteps,
        S::Cancelled,
        S::Interrupted,
        S::Error,
        S::TransformUnavailable,
    ] {
        assert!(run_state_has_ended(Some(state)), "{state:?}");
    }
    for state in [
        Some(S::Unknown),
        Some(S::Active),
        Some(S::Paused),
        Some(S::Idle),
        None,
    ] {
        assert!(!run_state_has_ended(state), "{state:?}");
    }
}

struct AbortRefusal {
    method: &'static str,
    code: &'static str,
    message: &'static str,
}

impl AbortWire for AbortRefusal {
    async fn call(&self, method: &str, _params: Value) -> Result<Vec<u8>, CallError> {
        assert_eq!(method, self.method);
        Err(CallError::Module(subc_protocol::ErrorBody {
            code: self.code.into(),
            message: self.message.into(),
            detail: None,
        }))
    }

    async fn run_status(
        &self,
        _run_id: &str,
    ) -> Result<LlmRunnerStatusSnapshot, LlmRunnerConsumerError> {
        panic!("a refused cancel does not report an outcome to confirm")
    }
}

#[tokio::test]
async fn abort_refusals_are_failures_regardless_of_message_or_outcome_like_code() {
    for (method, outcome_like_code) in [
        (OP_SESSION_RETRACT, "already_started"),
        (OP_RUN_CANCEL, "not_active"),
    ] {
        let mut state = LlmRunnerRunState::default();
        if method == OP_SESSION_RETRACT {
            state.queued_submission_ids.push("submission".into());
        } else {
            state.active_run_id = Some("run".into());
        }
        for code in ["invalid_params", outcome_like_code] {
            for message in ["The target already finished.", "The request was refused."] {
                let wire = AbortRefusal {
                    method,
                    code,
                    message,
                };
                let error = abort_session_on(&wire, Path::new("/work/repo"), "session", &state)
                    .await
                    .unwrap_err();
                assert!(
                    matches!(error, crate::effect_dispatch::DispatchError::Executor(ref reason)
                    if reason.ends_with(&format!("{code}: {message}"))),
                    "{error:?}"
                );
            }
        }
    }
}

/// A scripted Broca for `abort_session_on`: every `run.cancel` answers `not_active`, and the
/// run's own status is either Broca's `unknown` or a transport failure (no answer at all).
struct NotActiveBroca {
    status_answers: bool,
}

impl AbortWire for NotActiveBroca {
    async fn call(&self, method: &str, _params: Value) -> Result<Vec<u8>, CallError> {
        assert_eq!(
            method, OP_RUN_CANCEL,
            "the fixture holds no queued submissions"
        );
        Ok(br#"{"result":"not_active"}"#.to_vec())
    }

    async fn run_status(
        &self,
        _run_id: &str,
    ) -> Result<LlmRunnerStatusSnapshot, LlmRunnerConsumerError> {
        if self.status_answers {
            let bytes = br#"{"result":{"state":"unknown"}}"#;
            Ok(status_snapshot_from_envelope(
                parse_envelope(OP_RUN_STATUS, bytes).unwrap(),
            ))
        } else {
            Err(msg("run.status: connection closed before a reply"))
        }
    }
}

struct AbortExecutor(NotActiveBroca);

impl crate::effect_dispatch::EffectExecutor for AbortExecutor {
    async fn execute_effect(
        &self,
        _effect_id: &str,
        _effect_type: &str,
        _payload: Value,
        _transport: Option<&str>,
    ) -> Result<(DispatchOutcome, Option<i64>), crate::effect_dispatch::DispatchError> {
        let state = LlmRunnerRunState {
            active_run_id: Some("run-sid-unknown-to-broca".into()),
            abort_initiated: true,
            ..Default::default()
        };
        abort_session_on(&self.0, Path::new("/work/repo"), "ses_worker", &state).await
    }
}

async fn dispatch_abort(status_answers: bool) -> crate::effect_dispatch::DispatchResult {
    use prefrontal_core::effects::EpochMirror;
    let dir = prefrontal_test_support::ScratchDir::new("abort-miss");
    let store =
        prefrontal_core_store::open_migrated_for_tests(&prefrontal_core_store::dev_descriptor(
            "abort-miss-test",
            dir.join("store.db").to_string_lossy().to_string(),
        ))
        .expect("open store");
    let mirror = std::sync::Mutex::new(EpochMirror::new());
    crate::effect_dispatch::dispatch_one(
        &store,
        &AbortExecutor(NotActiveBroca { status_answers }),
        &mirror,
        &crate::effect_dispatch::EffectDispatchInput {
            effect_id: format!("abort-{status_answers}"),
            task_id: Some("t1".into()),
            effect_type: "abort_session".into(),
            target_session: Some("ses_worker".into()),
            owner_provider: "substrate:broca".into(),
            transport: None,
            payload: json!({ "target_session_id": "ses_worker" }),
            reconcile_deadline: Some(1_000_000),
        },
        100,
    )
    .await
    .expect("dispatch")
}

/// A cancel Broca answered `not_active` for an id it does not know is an answered request:
/// the abort settles and names the miss. Its callers turn `executor_errored` into
/// `set_provider_connected(false)`, so a miss must never set it.
#[tokio::test]
async fn abort_miss_settles_with_the_miss_named_and_keeps_the_provider_connected() {
    let settled = dispatch_abort(true).await;
    assert!(!settled.executor_errored, "{settled:?}");
    assert!(settled.settle_applied, "{settled:?}");
    let DispatchOutcome::Result { result_json } = &settled.outcome else {
        panic!("a miss settles the abort: {settled:?}");
    };
    let result: Value = serde_json::from_str(result_json).unwrap();
    let misses = result["misses"].as_array().expect("misses listed");
    assert_eq!(misses.len(), 1, "{result}");
    let miss = misses[0].as_str().unwrap();
    assert!(miss.contains("run-sid-unknown-to-broca"), "{miss}");
    assert!(miss.contains("Unknown"), "{miss}");

    // The twin: the status read that would settle the miss gets no answer at all. That stays
    // an executor failure, which the dispatcher reports as errored for reconciliation.
    let unanswered = dispatch_abort(false).await;
    assert!(unanswered.executor_errored, "{unanswered:?}");
    assert_eq!(unanswered.outcome, DispatchOutcome::OutcomeUnknown);
}

#[test]
fn worker_status_reads_the_latest_acknowledged_run() {
    let legacy = LlmRunnerRunState {
        active_run_id: Some("run-a".into()),
        ..Default::default()
    };
    assert_eq!(legacy.status_run_id(), Some("run-a"));
    let queued_after = LlmRunnerRunState {
        active_run_id: Some("run-a".into()),
        latest_run_id: Some("run-b".into()),
        ..Default::default()
    };
    assert_eq!(queued_after.status_run_id(), Some("run-b"));
}

#[test]
fn a_worker_send_records_the_exact_request_it_sends_for_a_later_resume() {
    let mut state = LlmRunnerRunState::default();
    let payload = json!({
        "parts": [{"type": "text", "text": "do the work"}],
        "model": {"providerID": "openai", "modelID": "gpt-5"},
        "stop_when": [{"type": "loop_finished"}],
    });
    let request = prepare_recorded_worker_send(
        "ses_worker",
        "initial-bg_1",
        payload,
        SendDelivery::Queue,
        &mut state,
    )
    .unwrap();
    let recorded = state.last_send.clone().expect("the send is recorded");
    assert_eq!(recorded.send_id, "initial-bg_1");
    assert_eq!(
        *recorded.request, request,
        "the recorded request is the one sent"
    );
    // The record survives the run-state row round trip unchanged.
    let round_trip: LlmRunnerRunState =
        serde_json::from_str(&serde_json::to_string(&state).unwrap()).unwrap();
    assert_eq!(round_trip.last_send, Some(recorded));
}

#[tokio::test]
async fn account_changed_abort_sends_cancel_for_the_pinned_run() {
    struct CancelWire(std::sync::Mutex<Vec<Value>>);
    impl AbortWire for CancelWire {
        async fn call(&self, method: &str, params: Value) -> Result<Vec<u8>, CallError> {
            assert_eq!(method, OP_RUN_CANCEL);
            self.0.lock().unwrap().push(params);
            Ok(br#"{"result":"ack"}"#.to_vec())
        }
        async fn run_status(
            &self,
            _: &str,
        ) -> Result<LlmRunnerStatusSnapshot, LlmRunnerConsumerError> {
            panic!("ack needs no confirmation")
        }
    }
    let wire = CancelWire(Default::default());
    let state = LlmRunnerRunState {
        latest_run_id: Some("run-sid-paused".into()),
        ..Default::default()
    };
    let state = abort_target_state(&state, &json!({"run_id":"run-sid-paused"}));
    abort_session_on(
        &wire,
        Path::new("/work/repo"),
        "ses_account_changed",
        &state,
    )
    .await
    .unwrap();
    assert_eq!(
        *wire.0.lock().unwrap(),
        vec![json!({"run_id":"run-sid-paused"})]
    );
}

#[derive(Debug, Clone, Copy)]
enum OneShotOwnerMismatchScenario {
    CancelDuringSend,
    CancelActiveRun,
    CancelActiveRunNotActive,
    InitialAccountRefusal,
    ReprobeAccountRefusal,
    CancelDuringReprobe,
}

struct OneShotOwnerMismatchTransport {
    scenario: OneShotOwnerMismatchScenario,
    calls: std::sync::Mutex<Vec<String>>,
    send_calls: std::sync::atomic::AtomicUsize,
    read_started: std::sync::Arc<tokio::sync::Notify>,
}

impl OneShotOwnerMismatchTransport {
    fn new(scenario: OneShotOwnerMismatchScenario) -> Self {
        Self {
            scenario,
            calls: std::sync::Mutex::new(Vec::new()),
            send_calls: std::sync::atomic::AtomicUsize::new(0),
            read_started: std::sync::Arc::new(tokio::sync::Notify::new()),
        }
    }

    fn calls(&self) -> Vec<String> {
        self.calls.lock().unwrap().clone()
    }

    fn owner_mismatch(&self) -> CallError {
        CallError::Module(
            serde_json::from_slice(include_bytes!(
                "../../../../prefrontal-core-module/tests/fixtures/broca/scope_owner_mismatch.cancel.json"
            ))
            .expect("the Broca owner-mismatch fixture is an error body"),
        )
    }
}

impl RawCallTransport for OneShotOwnerMismatchTransport {
    fn call<'a>(
        &'a self,
        _target: RouteTarget,
        _bind: BindIdentity,
        body: Vec<u8>,
        _options: CallOptions,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<Vec<u8>, CallError>> + Send + 'a>>
    {
        Box::pin(async move {
            let request: Value = serde_json::from_slice(&body).expect("valid raw call body");
            let method = request["method"].as_str().expect("method").to_string();
            self.calls.lock().unwrap().push(method.clone());
            let account_refused = || {
                let mut error =
                    subc_protocol::ErrorBody::new("account_limit_exhausted", "account limit");
                error.detail =
                    Some(json!({"resets_at_ms": crate::routing_wait::now_ms() + 3_600_000}));
                Err(CallError::Module(error))
            };
            match method.as_str() {
                "role.describe" => {
                    let mut description: Value =
                        serde_json::from_slice(BROCA_ROLE_DESCRIBE_0_3_214).unwrap();
                    description["capabilities"].as_array_mut().unwrap()
                        .extend([json!("send_status"), json!("retract"), json!("run_cancel")]);
                    description["majors"][0]["ops"].as_array_mut().unwrap()
                        .extend([json!("session.send_status"), json!("send.status")]);
                    Ok(serde_json::to_vec(&json!({"result": description})).unwrap())
                }
                OP_SESSION_SEND => match self.scenario {
                    OneShotOwnerMismatchScenario::CancelDuringSend => {
                        self.read_started.notify_one();
                        tokio::time::sleep(Duration::from_millis(10)).await;
                        Err(CallError::OutcomeUnknown("lost send reply".into()))
                    }
                    OneShotOwnerMismatchScenario::InitialAccountRefusal => account_refused(),
                    OneShotOwnerMismatchScenario::ReprobeAccountRefusal
                    | OneShotOwnerMismatchScenario::CancelDuringReprobe
                        if self.send_calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst)
                            > 0 =>
                    {
                        if matches!(self.scenario, OneShotOwnerMismatchScenario::CancelDuringReprobe) {
                            self.read_started.notify_one();
                            tokio::time::sleep(Duration::from_millis(10)).await;
                            return Err(CallError::OutcomeUnknown("lost reprobe reply".into()));
                        }
                        account_refused()
                    }
                    OneShotOwnerMismatchScenario::ReprobeAccountRefusal
                    | OneShotOwnerMismatchScenario::CancelDuringReprobe => {
                        Ok(br#"{"result":{"state":"finished","run_id":"run-reprobe","reason":"error"}}"#.to_vec())
                    }
                    _ => Ok(br#"{"result":{"state":"active","run_id":"run-owner-mismatch"}}"#.to_vec()),
                },
                OP_SESSION_READ => match self.scenario {
                    OneShotOwnerMismatchScenario::CancelActiveRun
                    | OneShotOwnerMismatchScenario::CancelActiveRunNotActive => {
                        self.read_started.notify_one();
                        std::future::pending().await
                    }
                    OneShotOwnerMismatchScenario::ReprobeAccountRefusal
                    | OneShotOwnerMismatchScenario::CancelDuringReprobe => {
                        Ok(br#"{"result":{"history_version":1,"incarnation":"record-test","messages":[],"lineage_state":{}}}"#.to_vec())
                    }
                    _ => panic!("unexpected {method} for {:?}", self.scenario),
                },
                OP_RUN_STATUS if matches!(self.scenario,
                    OneShotOwnerMismatchScenario::ReprobeAccountRefusal
                    | OneShotOwnerMismatchScenario::CancelDuringReprobe) => {
                    Ok(br#"{"result":{"run_id":"run-reprobe","state":"running","error":{"class":"permanent","provider_code":"billing_exhausted","account_ref":"acct-x","credential_id":"apikey:xai","message":"credits exhausted"}}}"#.to_vec())
                }
                // The one-shot reads its run's status before the page; the run is still
                // working, so the call goes on to the page read these scenarios hold.
                OP_RUN_STATUS if matches!(self.scenario,
                    OneShotOwnerMismatchScenario::CancelActiveRun
                    | OneShotOwnerMismatchScenario::CancelActiveRunNotActive) => {
                    Ok(br#"{"result":{"run_id":"run-owner-mismatch","state":"running"}}"#.to_vec())
                }
                "session.send_status" => Ok(br#"{"result":{"state":"pending","submission_id":"acknowledged-pending"}}"#.to_vec()),
                OP_SESSION_RETRACT => {
                    assert_eq!(request["params"], json!({"submission_id":"acknowledged-pending"}));
                    Err(self.owner_mismatch())
                }
                OP_RUN_CANCEL => match self.scenario {
                    OneShotOwnerMismatchScenario::CancelActiveRun => {
                        self.read_started.notify_one();
                        Err(self.owner_mismatch())
                    },
                    OneShotOwnerMismatchScenario::CancelActiveRunNotActive => {
                        self.read_started.notify_one();
                        Ok(br#"{"result":"not_active"}"#.to_vec())
                    },
                    _ => Ok(br#"{"result":"ack"}"#.to_vec()),
                },
                other => panic!("unexpected fake Broca call {other}"),
            }
        })
    }
}

#[derive(Default)]
struct CapturingSessionReadRequest {
    request_bytes: std::sync::Mutex<Option<Vec<u8>>>,
}

impl RawCallTransport for CapturingSessionReadRequest {
    fn call<'a>(
        &'a self,
        _target: RouteTarget,
        _bind: BindIdentity,
        body: Vec<u8>,
        _options: CallOptions,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<Vec<u8>, CallError>> + Send + 'a>>
    {
        Box::pin(async move {
            *self.request_bytes.lock().unwrap() = Some(body);
            Ok(br#"{"result":{"history_version":1,"incarnation":"record-test","messages":[],"lineage_state":{}}}"#.to_vec())
        })
    }
}

#[tokio::test]
async fn session_read_request_bytes_pin_the_two_mib_page_cap() {
    let transport = std::sync::Arc::new(CapturingSessionReadRequest::default());
    let consumer = consumer_with_raw_call_transport(transport.clone());

    consumer
        .read_page(
            Path::new("/work/repo"),
            "session-vector",
            Some(7),
            READ_LIMIT,
        )
        .await
        .expect("session.read response decodes");

    let sent = transport
        .request_bytes
        .lock()
        .unwrap()
        .clone()
        .expect("Core sent a session.read request");
    let advertised: Value = serde_json::from_slice(BROCA_ROLE_DESCRIBE_0_3_214).unwrap();
    assert_eq!(
        advertised["max_bytes"],
        json!({"default": 3 * 1024 * 1024, "maximum": 3 * 1024 * 1024})
    );
    let sent_request: Value = serde_json::from_slice(&sent).unwrap();
    assert_eq!(sent_request["params"]["max_bytes"], SESSION_READ_MAX_BYTES);
    assert!(SESSION_READ_MAX_BYTES <= advertised["max_bytes"]["maximum"].as_u64().unwrap());
    let expected = include_bytes!(
        "../../../../../test-vectors/session-read-requests-v1/request.session-read-page.json"
    );
    assert!(
        expected.ends_with(b"\n"),
        "request vector is newline-terminated"
    );
    assert_eq!(
        sent.as_slice(),
        &expected[..expected.len() - 1],
        "the complete session.read request bytes are pinned, including max_bytes"
    );
}

#[tokio::test]
async fn broca_send_still_launches_when_entorhinal_registration_is_unavailable() {
    use prefrontal_core_store::{dev_descriptor, open_migrated_for_tests, ScratchDir};
    let scratch = ScratchDir::new("entorhinal-send-unavailable");
    let store = Arc::new(
        open_migrated_for_tests(&dev_descriptor(
            "entorhinal-send-unavailable",
            scratch.path().join("store.sqlite").to_string_lossy(),
        ))
        .unwrap(),
    );
    let transport = Arc::new(OneShotOwnerMismatchTransport::new(
        OneShotOwnerMismatchScenario::CancelActiveRun,
    ));
    let mut consumer = consumer_with_raw_call_transport(transport.clone()).with_worker_store(store);
    consumer.session_registrations = crate::entorhinal_sessions::BrocaRegistrations::new(
        scratch.path().join("missing-entorhinal-connection.json"),
    );
    consumer.set_session_initiator("registered-worker", "worker", Some("agent_00000001".into()));
    let before = crate::entorhinal_sessions::broca_registration_failures();
    let reply = consumer
        .raw_call(
            Path::new("/tmp/project/"),
            "registered-worker",
            OP_SESSION_SEND,
            json!({"send_id":"send-1","prompt":"work"}),
        )
        .await
        .unwrap();
    assert_eq!(
        serde_json::from_slice::<Value>(&reply).unwrap()["result"]["state"],
        "active"
    );
    assert_eq!(transport.calls(), vec!["role.describe", OP_SESSION_SEND]);
    assert!(crate::entorhinal_sessions::broca_registration_failures() > before);
}

fn assert_sdk_owned_identity(call: &CapturedAbortCall, session: &str, method: &str) {
    assert_eq!(call.method, method);
    assert_eq!(call.bind.harness, "broca");
    assert_eq!(call.bind.session, format!("alfonso:{session}"));
    assert!(call.options.consumer_identity.is_none());
    assert_eq!(call.options.timeout, CALL_TIMEOUT);
}

#[tokio::test]
async fn public_cancel_leaves_identity_to_the_sdk() {
    let transport = std::sync::Arc::new(CapturingAbortTransport::default());
    let consumer = consumer_with_capturing_abort_transport(std::sync::Arc::clone(&transport));
    assert!(matches!(
        consumer
            .cancel(Path::new("/work/repo"), "cancel-session", "run-cancel")
            .await
            .unwrap(),
        LlmRunnerCancelOutcome::Stopped
    ));

    let calls = transport.take_calls();
    assert_eq!(calls.len(), 1);
    assert_sdk_owned_identity(&calls[0], "cancel-session", OP_RUN_CANCEL);
    assert_eq!(calls[0].params, json!({"run_id":"run-cancel"}));
}

#[tokio::test]
async fn public_retract_leaves_identity_to_the_sdk() {
    let transport = std::sync::Arc::new(CapturingAbortTransport::default());
    let consumer = consumer_with_capturing_abort_transport(std::sync::Arc::clone(&transport));
    assert!(matches!(
        consumer
            .retract(
                Path::new("/work/repo"),
                "retract-session",
                "sub-run-retract",
                Some("send-retract"),
            )
            .await
            .unwrap(),
        LlmRunnerRetractOutcome::Retracted
    ));

    let calls = transport.take_calls();
    assert_eq!(calls.len(), 1);
    assert_sdk_owned_identity(&calls[0], "retract-session", OP_SESSION_RETRACT);
    assert_eq!(calls[0].params, json!({"submission_id":"sub-run-retract"}));
}

#[tokio::test]
async fn task_abort_wire_leaves_identity_to_the_sdk_for_retract_and_cancel() {
    let transport = std::sync::Arc::new(CapturingAbortTransport::default());
    let consumer = consumer_with_capturing_abort_transport(std::sync::Arc::clone(&transport));
    let project_root = Path::new("/work/repo");
    let session = "task-abort-session";
    let wire = ConsumerAbortWire {
        consumer: &consumer,
        project_root,
        session,
    };
    let state = LlmRunnerRunState {
        active_run_id: Some("run-task-abort".to_string()),
        queued_send_ids: vec!["send-task-abort".to_string()],
        send_submissions: [("send-task-abort".into(), "sub-run-queued".into())].into(),
        ..Default::default()
    };

    abort_session_on(&wire, project_root, session, &state)
        .await
        .unwrap();

    let calls = transport.take_calls();
    assert_eq!(calls.len(), 2);
    assert_sdk_owned_identity(&calls[0], session, OP_SESSION_RETRACT);
    assert_eq!(calls[0].params, json!({"submission_id":"sub-run-queued"}));
    assert_sdk_owned_identity(&calls[1], session, OP_RUN_CANCEL);
    assert_eq!(calls[1].params, json!({"run_id":"run-task-abort"}));
}

#[tokio::test]
async fn broca_cancel_scope_owner_mismatch_is_named_and_not_retried() {
    let transport = std::sync::Arc::new(CapturingAbortTransport::scope_owner_mismatch_for(
        OP_RUN_CANCEL,
    ));
    let consumer = consumer_with_capturing_abort_transport(std::sync::Arc::clone(&transport));
    let error = consumer
        .cancel(Path::new("/work/repo"), "cancel-session", "run-cancel")
        .await
        .expect_err("Broca owner mismatch must not be interpreted as a successful cancel");

    assert!(matches!(
        &error,
        LlmRunnerConsumerError::Module { code, .. } if code == "scope_owner_mismatch"
    ));
    let rendered = error.to_string();
    assert!(rendered.contains("scope_owner_mismatch"));
    assert!(rendered.contains("reserved:broca-e2e-other-carrier"));
    assert!(rendered.contains("reserved:prefrontal-core"));
    let calls = transport.take_calls();
    assert_eq!(calls.len(), 1, "a typed owner refusal must not be retried");
    assert_eq!(calls[0].method, OP_RUN_CANCEL);
}

#[tokio::test]
async fn broca_retract_scope_owner_mismatch_is_named_and_not_retried() {
    let transport = std::sync::Arc::new(CapturingAbortTransport::scope_owner_mismatch_for(
        OP_SESSION_RETRACT,
    ));
    let consumer = consumer_with_capturing_abort_transport(std::sync::Arc::clone(&transport));
    let error = consumer
        .retract(
            Path::new("/work/repo"),
            "retract-session",
            "sub-run-retract",
            Some("send-retract"),
        )
        .await
        .expect_err("Broca owner mismatch must not be interpreted as a successful retract");

    assert!(matches!(
        &error,
        LlmRunnerConsumerError::Module { code, .. } if code == "scope_owner_mismatch"
    ));
    let rendered = error.to_string();
    assert!(rendered.contains("scope_owner_mismatch"));
    assert!(rendered.contains("reserved:broca-e2e-other-carrier"));
    assert!(rendered.contains("reserved:prefrontal-core"));
    let calls = transport.take_calls();
    assert_eq!(calls.len(), 1, "a typed owner refusal must not be retried");
    assert_eq!(calls[0].method, OP_SESSION_RETRACT);
}

#[tokio::test]
async fn task_abort_scope_owner_mismatch_is_terminal_without_canceling() {
    let transport = std::sync::Arc::new(CapturingAbortTransport::scope_owner_mismatch_for(
        OP_SESSION_RETRACT,
    ));
    let consumer = consumer_with_capturing_abort_transport(std::sync::Arc::clone(&transport));
    let project_root = Path::new("/work/repo");
    let session = "task-abort-session";
    let wire = ConsumerAbortWire {
        consumer: &consumer,
        project_root,
        session,
    };
    let state = LlmRunnerRunState {
        active_run_id: Some("run-task-abort".to_string()),
        queued_send_ids: vec!["send-task-abort".to_string()],
        send_submissions: [("send-task-abort".into(), "sub-run-queued".into())].into(),
        ..Default::default()
    };

    let (outcome, _) = abort_session_on(&wire, project_root, session, &state)
        .await
        .expect("a typed owner refusal is a terminal abort result");
    assert!(matches!(
        outcome,
        DispatchOutcome::Terminal {
            error_code: Some(ref code),
            ..
        } if code == "scope_owner_mismatch"
    ));
    let calls = transport.take_calls();
    assert_eq!(
        calls.len(),
        1,
        "the refused retract must not trigger cancellation"
    );
    assert_eq!(calls[0].method, OP_SESSION_RETRACT);
}

#[tokio::test]
async fn public_abort_calls_do_not_supply_a_legacy_nonce() {
    let transport = std::sync::Arc::new(CapturingAbortTransport::default());
    let consumer = consumer_with_capturing_abort_transport(std::sync::Arc::clone(&transport));
    consumer
        .cancel(Path::new("/work/repo"), "cancel-session", "run-cancel")
        .await
        .unwrap();
    consumer
        .retract(
            Path::new("/work/repo"),
            "retract-session",
            "sub-run-retract",
            Some("send-retract"),
        )
        .await
        .unwrap();
    let calls = transport.take_calls();
    assert_eq!(calls.len(), 2);
    assert_sdk_owned_identity(&calls[0], "cancel-session", OP_RUN_CANCEL);
    assert_sdk_owned_identity(&calls[1], "retract-session", OP_SESSION_RETRACT);
}

#[test]
fn finished_send_decode_keeps_reason_and_state_open() {
    for reason in [
        "completed",
        "max_steps",
        "cancelled",
        "interrupted",
        "error",
        "transform_unavailable",
        "future_reason",
    ] {
        let reply: LlmRunnerSendResponse = serde_json::from_value(json!({
            "state": "finished", "run_id": "run-replayed", "reason": reason
        }))
        .unwrap();
        assert_eq!(reply.run_id(), Some("run-replayed"));
        assert!(!reply.queued());
        assert_eq!(
            reply,
            LlmRunnerSendResponse::Finished {
                run_id: "run-replayed".into(),
                reason: reason.into()
            }
        );
    }
    assert_eq!(
        serde_json::from_value::<LlmRunnerSendResponse>(json!({
            "state": "future_state", "run_id": "run-replayed", "reason": "completed"
        }))
        .unwrap(),
        LlmRunnerSendResponse::Unknown
    );
}

/// A send the runner ends `template_part_gone` (llm-runner 0.4.0) is decoded exactly as an
/// expired one: not delivered, with the state kept as its reason, and never a live run.
#[test]
fn template_part_gone_send_state_ends_like_an_expired_send() {
    use cortexkit_role_llm_runner::send::{states, SendState};
    assert_eq!(
        SendState::parse(states::TEMPLATE_PART_GONE),
        SendState::TemplatePartGone
    );
    for (state, extra) in [
        (states::EXPIRED, json!({})),
        (states::TEMPLATE_PART_GONE, json!({"slot": "part"})),
    ] {
        let mut reply = json!({"state": state});
        reply
            .as_object_mut()
            .unwrap()
            .extend(extra.as_object().unwrap().clone());
        let envelope = serde_json::to_vec(&json!({"result": reply})).unwrap();
        let decoded = decode_send_reply_envelope("send.status", &envelope).unwrap();
        assert_eq!(
            decoded.response,
            LlmRunnerSendResponse::NotDelivered {
                reason: state.into()
            }
        );
        assert_eq!(decoded.response.run_id(), None);
        assert!(!decoded.response.queued());
    }
}

/// `fork_unsupported` and `template_part_gone` end a send at admission whatever their detail
/// says: neither is retried on the backoff that `open_failed` or a transient refusal gets.
#[test]
fn template_part_gone_refusals_are_terminal_on_any_send() {
    let published: Value =
        serde_json::from_str(cortexkit_role_llm_runner::vectors::file("errors.json").unwrap())
            .unwrap();
    let published = published.to_string();
    for code in [cortexkit_role_llm_runner::errors::TEMPLATE_PART_GONE] {
        assert!(published.contains(&format!("\"code\":\"{code}\"")));
        for method in ["session.send", "session.adopt"] {
            for detail in [
                None,
                Some(json!({"parent": "ses_parent"})),
                Some(json!({"slot": "part"})),
                Some(json!({"class": "transient"})),
            ] {
                let mut body = subc_protocol::ErrorBody::new(code, "refused");
                body.detail = detail.clone();
                let error = mapped_module_error(method, body);
                assert!(
                    is_permanent_send_refusal(&error),
                    "{code} on {method} with detail {detail:?} must end the send"
                );
            }
        }
    }
}

#[test]
fn broca_scope_adoption_refused_display_reports_open_kind_not_message() {
    for bytes in [
        include_bytes!("../../../../prefrontal-core-module/tests/fixtures/scope_adoption_refused.no_recorded_principal.json").as_slice(),
        include_bytes!("../../../../prefrontal-core-module/tests/fixtures/scope_adoption_refused.principal_mismatch.json").as_slice(),
        br#"{"code":"scope_adoption_refused","message":"needs_reauth no credential","detail":{"kind":"future_kind"}}"#.as_slice(),
    ] {
        let body: Value = serde_json::from_slice(bytes).unwrap();
        let error = LlmRunnerConsumerError::Module {
            method: "session.send".into(), code: body["code"].as_str().unwrap().into(),
            message: body["message"].as_str().unwrap().into(), detail: Some(body["detail"].clone()),
        };
        let expected = format!("Broca refused to adopt this session: {}; relaunch with work run", body["detail"]["kind"].as_str().unwrap());
        assert_eq!(error.to_string(), expected);

    }
}

#[test]
fn broca_wal_newer_writer_code_alone_survives_run_state_roundtrip() {
    for detail in [
        None,
        Some(Value::Null),
        Some(json!({"kind": "future_kind", "missing": ["future/v1"]})),
    ] {
        let mut state = LlmRunnerRunState::default();
        assert!(
            record_session_open_refusal(&mut state, "wal_newer_writer", detail.as_ref()).is_some()
        );
        let restored: LlmRunnerRunState =
            serde_json::from_str(&serde_json::to_string(&state).unwrap()).unwrap();
        assert!(restored.wal_newer_writer.is_some());
        let error = LlmRunnerConsumerError::Module {
            method: "session.read".into(),
            code: "wal_newer_writer".into(),
            message: "needs_reauth no credential".into(),
            detail,
        };
        assert!(error
            .to_string()
            .starts_with("Broca can't open this session: it was written by a newer Broca"));
    }
}

#[tokio::test]
async fn broca_wal_newer_writer_abort_settles_without_cancel_retry() {
    struct RefusingAbortWire {
        calls: std::sync::Mutex<Vec<String>>,
        confirm: bool,
    }
    impl AbortWire for RefusingAbortWire {
        async fn call(&self, method: &str, _params: Value) -> Result<Vec<u8>, CallError> {
            self.calls.lock().unwrap().push(method.into());
            if self.confirm {
                return Ok(br#"{"result":"not_active"}"#.to_vec());
            }
            Err(CallError::Module(
                serde_json::from_slice(include_bytes!(
                    "../../../../prefrontal-core-module/tests/fixtures/wal_newer_writer.json"
                ))
                .unwrap(),
            ))
        }
        async fn run_status(
            &self,
            _run: &str,
        ) -> Result<LlmRunnerStatusSnapshot, LlmRunnerConsumerError> {
            self.calls.lock().unwrap().push("run.status".into());
            let body: subc_protocol::ErrorBody = serde_json::from_slice(include_bytes!(
                "../../../../prefrontal-core-module/tests/fixtures/wal_newer_writer.json"
            ))
            .unwrap();
            Err(LlmRunnerConsumerError::Module {
                method: "run.status".into(),
                code: body.code,
                message: body.message,
                detail: body.detail,
            })
        }
    }
    for (queued, confirm, known) in [
        (true, false, false),
        (false, false, false),
        (false, true, false),
        (false, false, true),
    ] {
        let wire = RefusingAbortWire {
            calls: Default::default(),
            confirm,
        };
        let mut state = LlmRunnerRunState {
            active_run_id: Some("run-active".into()),
            ..Default::default()
        };
        if queued {
            state.queued_submission_ids.push("sub-run-queued".into());
        }
        if known {
            state.wal_newer_writer =
                Some(json!({"kind": "newer_writer", "missing": ["probe-unknown/v1"]}));
        }
        let (outcome, _) = abort_session_on(&wire, Path::new("/tmp/project"), "ses", &state)
            .await
            .unwrap();
        let DispatchOutcome::Terminal {
            error_code,
            error_json,
        } = outcome
        else {
            panic!("permanent abort refusal must settle terminally");
        };
        assert_eq!(error_code.as_deref(), Some("wal_newer_writer"));
        assert!(error_json
            .unwrap()
            .contains("the session can't continue on this Broca build"));
        let expected = if known {
            vec![]
        } else if queued {
            vec!["session.retract"]
        } else if confirm {
            vec!["run.cancel", "run.status"]
        } else {
            vec!["run.cancel"]
        };
        assert_eq!(*wire.calls.lock().unwrap(), expected);
    }
}

#[tokio::test(start_paused = true)]
async fn broca_scope_freeze_busy_retry_then_succeed_keeps_send_bytes() {
    let request = serde_json::to_vec(
        &json!({"method": OP_SESSION_SEND, "params": {"send_id": "same-id", "prompt": "hello"}}),
    )
    .unwrap();
    let seen = std::sync::Mutex::new(Vec::new());
    let start = tokio::time::Instant::now();
    let result = call_with_scope_backoff(|| {
        let mut seen = seen.lock().unwrap();
        seen.push(request.clone());
        let attempt = seen.len();
        async move {
            if attempt <= 2 {
                Err(CallError::Module(
                    serde_json::from_slice(include_bytes!(
                        "../../../../prefrontal-core-module/tests/fixtures/scope_freeze_busy.run_active.json"
                    ))
                    .unwrap(),
                ))
            } else {
                Ok(br#"{"result":{"state":"active","run_id":"run-same-id"}}"#.to_vec())
            }
        }
    })
    .await
    .unwrap();
    assert_eq!(
        seen.lock().unwrap().as_slice(),
        &[request.clone(), request.clone(), request]
    );
    assert_eq!(
        tokio::time::Instant::now() - start,
        Duration::from_millis(750)
    );
    let response: LlmRunnerSendResponse = parse_envelope(OP_SESSION_SEND, &result).unwrap();
    assert!(
        matches!(response, LlmRunnerSendResponse::Active { run_id } if run_id == "run-same-id")
    );
}

#[tokio::test(start_paused = true)]
async fn broca_scope_freeze_busy_unknown_kind_is_bounded() {
    let attempts = std::sync::atomic::AtomicUsize::new(0);
    let start = tokio::time::Instant::now();
    let result = call_with_scope_backoff(|| {
        attempts.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        async {
            Err(CallError::Module(serde_json::from_value(json!({"code": "scope_freeze_busy", "message": "future", "detail": {"kind": "future_kind"}})).unwrap()))
        }
    }).await;
    let Err(CallError::Module(body)) = result else {
        panic!("busy remains a typed refusal");
    };
    assert_eq!(body.code, "scope_freeze_busy");
    let elapsed = tokio::time::Instant::now() - start;
    assert!(elapsed >= Duration::from_secs(295) && elapsed <= Duration::from_secs(300));
    assert_eq!(attempts.load(std::sync::atomic::Ordering::SeqCst), 64);
    assert!(scope_refusal_reason(&body.code, body.detail.as_ref())
        .unwrap()
        .contains("future_kind"));
}

#[tokio::test]
async fn broca_scope_owner_mismatch_never_retries() {
    let attempts = std::sync::atomic::AtomicUsize::new(0);
    let result = call_with_scope_backoff(|| {
        attempts.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        async {
            Err(CallError::Module(
                serde_json::from_slice(include_bytes!(
                    "../../../../prefrontal-core-module/tests/fixtures/scope_owner_mismatch.scoped.json"
                ))
                .unwrap(),
            ))
        }
    })
    .await;
    assert!(matches!(result, Err(CallError::Module(body)) if body.code == "scope_owner_mismatch"));
    assert_eq!(attempts.load(std::sync::atomic::Ordering::SeqCst), 1);
}

/// A scripted Broca that answers `session.send` with `send_refusal` while one is set, and
/// otherwise accepts it; `run.status` always answers. It counts the calls that reached it.
fn refusing_broca(
    send_refusal: Arc<std::sync::Mutex<Option<Value>>>,
    calls: Arc<std::sync::Mutex<Vec<String>>>,
) -> Arc<ephemeral_route_tests::ScriptedBroca> {
    ephemeral_route_tests::ScriptedBroca::new(Arc::new(move |_session, request: Value| {
        let send_refusal = send_refusal.clone();
        let calls = calls.clone();
        Box::pin(async move {
            let method = request["method"].as_str().unwrap().to_owned();
            calls.lock().unwrap().push(method.clone());
            match method.as_str() {
                OP_SESSION_SEND => match send_refusal.lock().unwrap().clone() {
                    Some(refusal) => Err(refusal),
                    None => Ok(json!({"state": "active", "run_id": "run-after-refusal"})),
                },
                OP_RUN_STATUS => Ok(json!({"run_id": "run-after-refusal", "state": "completed",
                    "final_step_finish_reason": "stop", "undelivered_steers": []})),
                other => panic!("unexpected fake Broca call {other}"),
            }
        })
    }))
}

fn count_calls(calls: &std::sync::Mutex<Vec<String>>, method: &str) -> usize {
    calls
        .lock()
        .unwrap()
        .iter()
        .filter(|m| *m == method)
        .count()
}

/// `scope_freeze_busy` is Broca saying the session was still running or had queued sends
/// when it tried to freeze the scope. It is retryable, so after Broca accepts a later send,
/// that session's sends and status reads must keep reaching Broca: core must not remember
/// the refusal and answer the session's later calls with it.
#[tokio::test(start_paused = true)]
async fn broca_scope_freeze_busy_refusal_is_not_latched_for_later_calls() {
    let scratch = prefrontal_core_store::ScratchDir::new("scope-freeze-busy-latch");
    let session = "ses_scope_busy";
    let store = store_with_broca_task(&scratch, session);
    let busy: Value = serde_json::from_slice(include_bytes!(
        "../../../../prefrontal-core-module/tests/fixtures/scope_freeze_busy.run_active.json"
    ))
    .unwrap();
    let send_refusal = Arc::new(std::sync::Mutex::new(Some(busy)));
    let calls = Arc::new(std::sync::Mutex::new(Vec::new()));
    let broca = refusing_broca(send_refusal.clone(), calls.clone());
    let consumer = consumer_with_raw_call_transport(broca).with_worker_store(store.clone());
    let root = Path::new("/tmp/project");

    // The send is retried for five minutes and then fails with Broca's refusal.
    let refused = consumer
        .prepared_raw_call(
            root,
            session,
            OP_SESSION_SEND,
            json!({"send_id": "send-busy", "prompt": "work"}),
        )
        .await;
    assert!(
        matches!(&refused, Err(CallError::Module(body)) if body.code == "scope_freeze_busy"),
        "{refused:?}"
    );
    let task = store.get_task_by_session(session).unwrap().unwrap();
    assert!(
        parse_run_state(&task).scope_send_refusal.is_none(),
        "a busy scope freeze is not kept"
    );

    // The session goes idle; Broca now accepts sends.
    *send_refusal.lock().unwrap() = None;
    let sends_before = count_calls(&calls, OP_SESSION_SEND);
    consumer
        .prepared_raw_call(
            root,
            session,
            OP_SESSION_SEND,
            json!({"send_id": "send-open", "prompt": "work"}),
        )
        .await
        .expect("the send after the refusal reaches Broca and is accepted");
    consumer
        .prepared_raw_call(
            root,
            session,
            OP_SESSION_SEND,
            json!({"send_id": "send-next", "prompt": "more"}),
        )
        .await
        .expect("the next send reaches Broca");
    assert_eq!(count_calls(&calls, OP_SESSION_SEND), sends_before + 2);
    let status = consumer
        .status_snapshot(root, session, None)
        .await
        .expect("the status read reaches Broca");
    assert_eq!(status.run_id.as_deref(), Some("run-after-refusal"));
    assert_eq!(count_calls(&calls, OP_RUN_STATUS), 1);
}

/// A `scope_freeze_busy` refusal recorded in run state by an older core does not refuse
/// the session's later calls.
#[tokio::test]
async fn broca_scope_freeze_busy_recorded_by_older_core_does_not_refuse_calls() {
    let scratch = prefrontal_core_store::ScratchDir::new("scope-freeze-busy-legacy");
    let session = "ses_scope_busy_legacy";
    let store = store_with_broca_task(&scratch, session);
    let task = store.get_task_by_session(session).unwrap().unwrap();
    let mut state = parse_run_state(&task);
    state.scope_send_refusal =
        Some(json!({"code": "scope_freeze_busy", "detail": {"kind": "run_active"}}));
    store
        .set_task_substrate_run_json(
            &task.background_task_id,
            Some(&serde_json::to_string(&state).unwrap()),
            now_ms(),
        )
        .unwrap();
    let calls = Arc::new(std::sync::Mutex::new(Vec::new()));
    let broca = refusing_broca(Arc::new(std::sync::Mutex::new(None)), calls.clone());
    let consumer = consumer_with_raw_call_transport(broca).with_worker_store(store.clone());
    let root = Path::new("/tmp/project");
    consumer
        .prepared_raw_call(
            root,
            session,
            OP_SESSION_SEND,
            json!({"send_id": "send-legacy", "prompt": "work"}),
        )
        .await
        .expect("the send reaches Broca");
    assert_eq!(count_calls(&calls, OP_SESSION_SEND), 1);
}

/// `scope_owner_mismatch` means another sender owns the session, which no retry changes, so
/// core keeps it and refuses the session's later sends itself. A status read still goes to
/// Broca, so liveness reads what is true rather than the remembered refusal.
#[tokio::test]
async fn broca_scope_owner_mismatch_latches_sends_but_not_status_reads() {
    let scratch = prefrontal_core_store::ScratchDir::new("scope-owner-mismatch-latch");
    let session = "ses_scope_owner";
    let store = store_with_broca_task(&scratch, session);
    let mismatch: Value = serde_json::from_slice(include_bytes!(
        "../../../../prefrontal-core-module/tests/fixtures/scope_owner_mismatch.scoped.json"
    ))
    .unwrap();
    let send_refusal = Arc::new(std::sync::Mutex::new(Some(mismatch)));
    let calls = Arc::new(std::sync::Mutex::new(Vec::new()));
    let broca = refusing_broca(send_refusal.clone(), calls.clone());
    let consumer = consumer_with_raw_call_transport(broca).with_worker_store(store.clone());
    let root = Path::new("/tmp/project");

    let refused = consumer
        .prepared_raw_call(
            root,
            session,
            OP_SESSION_SEND,
            json!({"send_id": "send-owner", "prompt": "work"}),
        )
        .await;
    assert!(
        matches!(&refused, Err(CallError::Module(body)) if body.code == "scope_owner_mismatch"),
        "{refused:?}"
    );
    let task = store.get_task_by_session(session).unwrap().unwrap();
    assert_eq!(
        parse_run_state(&task).scope_send_refusal.unwrap()["code"],
        "scope_owner_mismatch"
    );
    assert_eq!(count_calls(&calls, OP_SESSION_SEND), 1);

    // Even if Broca would now accept it, the later send is refused by core without a call.
    *send_refusal.lock().unwrap() = None;
    let again = consumer
        .prepared_raw_call(
            root,
            session,
            OP_SESSION_SEND,
            json!({"send_id": "send-owner-2", "prompt": "work"}),
        )
        .await;
    assert!(
        matches!(&again, Err(CallError::Module(body)) if body.code == "scope_owner_mismatch"),
        "{again:?}"
    );
    assert_eq!(
        count_calls(&calls, OP_SESSION_SEND),
        1,
        "the latched send never reached Broca"
    );

    consumer
        .status_snapshot(root, session, None)
        .await
        .expect("the status read reaches Broca");
    assert_eq!(count_calls(&calls, OP_RUN_STATUS), 1);
}

#[test]
fn broca_send_modes_wire_goldens_decode() {
    use sha2::{Digest, Sha256};
    // Producer bytes from Broca v0.3.157 (a7fd2934); run ids are producer placeholders.
    for (bytes, hash, active) in [
        (
            include_bytes!("../../../../prefrontal-core-module/tests/fixtures/send_reply.steer_joined.json").as_slice(),
            "b41d0ec62f90d1db8bff4562da0e2c31fa58dd111ca9cb31a6bd63b7a9bf9470",
            true,
        ),
        (
            include_bytes!("../../../../prefrontal-core-module/tests/fixtures/send_reply.interrupt_pending.json").as_slice(),
            "235d7ae55193035d64902eed67483b19e03ee4a7f786b678bd79c7e0d373f95b",
            false,
        ),
    ] {
        assert_eq!(format!("{:x}", Sha256::digest(bytes)), hash);
        let reply: LlmRunnerSendResponse = parse_envelope(OP_SESSION_SEND, bytes).unwrap();
        if active {
            assert_eq!(
                reply,
                LlmRunnerSendResponse::Active {
                    run_id: "@RUN_ID@".into()
                }
            );
        } else {
            assert_eq!(
                reply,
                LlmRunnerSendResponse::Pending {
                    submission_id: Some("sub-@RUN_ID@".into()),
                    send_awaits: None,
                }
            );
        }
    }
    // A pending steer uses the same reply shape as a pending interrupt, not a new state.
    let pending: LlmRunnerSendResponse = parse_envelope(
        OP_SESSION_SEND,
        include_bytes!(
            "../../../../prefrontal-core-module/tests/fixtures/send_reply.interrupt_pending.json"
        ),
    )
    .unwrap();
    assert!(pending.queued());
    for (bytes, hash, code) in [
        (
            include_bytes!("../../../../prefrontal-core-module/tests/fixtures/run_paused.json")
                .as_slice(),
            "f39f53ca85837531e2830114764556bcd2d5bf4dbfc61feb03fc55328e6168df",
            "run_paused",
        ),
        (
            include_bytes!(
                "../../../../prefrontal-core-module/tests/fixtures/send_id_reuse.delivery.json"
            )
            .as_slice(),
            "afe6db12a09fbb788304c415b6148f689e54e7c1e4233aa383eccb3f29a98ede",
            "send_id_reuse",
        ),
    ] {
        assert_eq!(format!("{:x}", Sha256::digest(bytes)), hash);
        let body: subc_protocol::ErrorBody = serde_json::from_slice(bytes).unwrap();
        assert_eq!(body.code, code);
        let error = mapped_module_error(OP_SESSION_SEND, body);
        if code == "run_paused" {
            assert!(
                matches!(error, LlmRunnerConsumerError::RunPaused(RunPausedRefusal { ref run_id, ref reason }) if run_id == "@RUN_ID@" && reason == "auth_required")
            );
        } else {
            assert!(error.to_string().contains("different delivery"));
        }
    }
}

#[test]
fn broca_mason_plan_fetch_refusal_decode_settles_only_planned_admission_failures() {
    for (code, settles) in [
        // The runner contract lists `fetch_unavailable` as retryable: its send is kept
        // and sent again, never settled by the plan-refusal prefix.
        ("fetch_unavailable", false),
        ("fetch_future", true),
        ("plan_stale", true),
        ("plan_drift", true),
        ("plan_future", true),
        ("system_text_preset_required", true),
        ("auth_required", false),
        ("account_limit_exhausted", false),
        ("scope_owner_mismatch", false),
        ("route_unavailable", false),
    ] {
        let body = serde_json::from_value(json!({"code": code, "message": "refused"})).unwrap();
        let planned = plan_fetch_refusal_outcome(true, &body);
        assert_eq!(planned.is_some(), settles, "{code}");
        if let Some(DispatchOutcome::Terminal {
            error_code,
            error_json,
        }) = planned
        {
            assert_eq!(error_code.as_deref(), Some(code));
            assert_eq!(
                serde_json::from_str::<Value>(&error_json.unwrap()).unwrap()["message"],
                "refused"
            );
        }
        assert!(
            plan_fetch_refusal_outcome(false, &body).is_none(),
            "a send without a plan (a Broca worker other than a mason) keeps the generic refusal handling"
        );
    }
}

#[test]
fn broca_run_paused_holds_non_auth_and_requires_a_recoverable_auth_wait() {
    let body: subc_protocol::ErrorBody = serde_json::from_slice(include_bytes!(
        "../../../../prefrontal-core-module/tests/fixtures/run_paused.json"
    ))
    .unwrap();
    let paused = RunPausedRefusal::from_error(&body.code, body.detail.as_ref()).unwrap();
    for (reason, waiting, has_send, held) in [
        ("auth_required", true, true, true),
        ("auth_required", false, true, false),
        ("auth_required", true, false, false),
        ("future_pause", true, true, true),
        ("restart", false, true, true),
    ] {
        let mut state = LlmRunnerRunState::default();
        if has_send {
            state.last_send = Some(RecordedSend {
                scope: None,
                project_root: None,
                send_id: "original".into(),
                request: json!({"prompt": "original"}).into(),
            });
        }
        let previous = state.last_send.clone();
        let outcome = record_run_paused(
            &mut state,
            RunPausedRefusal {
                reason: reason.into(),
                ..paused.clone()
            },
            "nudge",
            json!({"prompt": "new text"}),
            waiting,
        );
        assert_eq!(
            state.last_send, previous,
            "a refused message cannot replace the resume send"
        );
        if held {
            assert!(matches!(outcome, DispatchOutcome::NotSent));
            assert_eq!(state.held_sends.len(), 1);
            assert!(state.run_paused_failure.is_none());
        } else {
            assert!(
                matches!(outcome, DispatchOutcome::Terminal { error_code: Some(ref code), .. } if code == "run_paused")
            );
            assert!(state.held_sends.is_empty());
            assert_eq!(state.run_paused_failure.unwrap().reason, reason);
        }
    }
}

#[test]
fn broca_pause_snapshot_cannot_attach_to_a_newer_current_run() {
    let paused =
        decode_status(json!({"state": "paused", "reason": "auth_required", "run_id": "old-run"}));
    let mut state = LlmRunnerRunState {
        active_run_id: Some("old-run".into()),
        ..Default::default()
    };
    assert!(paused.matches_current_run(&state));
    state.active_run_id = Some("new-run".into());
    assert!(
        !paused.matches_current_run(&state),
        "an old status reply cannot re-pause the new run"
    );
}

#[test]
fn broca_ask_admitting_request_survives_joined_steer_without_active_cache() {
    let root = Path::new("/project");
    let mut state = LlmRunnerRunState::default();
    let request = prepare_recorded_worker_send(
        "ses_worker",
        "ask-answer-consent",
        worker_prompt("answer"),
        SendDelivery::Queue,
        &mut state,
    )
    .unwrap();
    let run_id = deterministic_run_id_for_send(Some(root), "ses_worker", "ask-answer-consent");
    state.journal_run_send(root, "ses_worker", state.last_send.clone().unwrap());
    state.record_send_reply(
        "ask-answer-consent",
        SendDelivery::Queue,
        LlmRunnerSendResponse::Active {
            run_id: run_id.clone(),
        },
    );
    state.active_run_id = None;
    prepare_recorded_worker_send(
        "ses_worker",
        "joined-steer",
        steer_prompt("new direction"),
        SendDelivery::Steer,
        &mut state,
    )
    .unwrap();
    state.journal_run_send(root, "ses_worker", state.last_send.clone().unwrap());
    state.record_send_reply(
        "joined-steer",
        SendDelivery::Steer,
        LlmRunnerSendResponse::Active {
            run_id: run_id.clone(),
        },
    );
    assert_eq!(
        *state
            .send_for_run(root, "ses_worker", &run_id)
            .unwrap()
            .request,
        request
    );
    assert_eq!(
        state
            .send_for_run(root, "ses_worker", &run_id)
            .unwrap()
            .send_id,
        "ask-answer-consent"
    );
    assert_eq!(state.last_send.unwrap().send_id, "joined-steer");
}

#[test]
fn broca_restart_reader_fixture_preserves_auth_compatibility_and_waits_on_restart() {
    use sha2::{Digest, Sha256};
    // broca 58a2f4d5.
    let bytes = include_bytes!(
        "../../../../prefrontal-core-module/tests/fixtures/run_status.paused_restart.json"
    );
    assert_eq!(
        format!("{:x}", Sha256::digest(bytes)),
        "772ecd026752bc3e58e27e7ac300abef5408455a4ead4a8cfb7cf591c5bae3f8"
    );
    let restart: Value = serde_json::from_slice(bytes).unwrap();
    assert_eq!(restart["reason"], "restart");
    assert_eq!(restart["pause_reason"], "restart");
    assert_eq!(restart["retries_used"], 0);
    for (body, on) in [
        (restart, WaitingOn::Restart),
        (
            json!({"state":"paused", "pause_reason":"auth_required"}),
            WaitingOn::AuthRequired,
        ),
        (json!({"state":"paused"}), WaitingOn::AuthRequired),
        (
            json!({"state":"paused", "pause_reason":"future_pause"}),
            WaitingOn::Paused,
        ),
    ] {
        let snapshot = decode_run_status_reply_for_test(body.clone());
        assert_eq!(
            map_status_snapshot(&snapshot, false),
            CanonicalStatus::Waiting { on },
            "{body}"
        );
    }
}

#[test]
fn broca_on_restart_invalid_params_golden_is_a_typed_refusal() {
    use sha2::{Digest, Sha256};
    // broca 58a2f4d5.
    let bytes = include_bytes!(
        "../../../../prefrontal-core-module/tests/fixtures/invalid_params.on_restart.json"
    );
    assert_eq!(
        format!("{:x}", Sha256::digest(bytes)),
        "5ac94e184f148b0fc204e6647ec87c9a2bffbbeff864efd4fef582d17bfc7316"
    );
    let body: subc_protocol::ErrorBody = serde_json::from_slice(bytes).unwrap();
    let error = mapped_module_error(OP_SESSION_SEND, body);
    let LlmRunnerConsumerError::Module {
        method,
        code,
        detail,
        ..
    } = &error
    else {
        panic!("expected typed module refusal, got {error:?}");
    };
    assert_eq!(method, OP_SESSION_SEND);
    assert_eq!(code, "invalid_params");
    assert_eq!(detail.as_ref().unwrap()["field"], "on_restart");
    assert!(is_permanent_send_refusal(&error));
}

#[test]
fn broca_panel_seat_send_neither_warms_nor_opts_in_to_restart_resume() {
    let mut payload = json!({"prompt": "review", "model": {"provider": "anthropic", "model": "claude-test"}, "conversation_key": "seat", "on_restart": "resume"});
    apply_keep_warm_for_purpose(&mut payload, "athena.panel_member");
    let request = inherited_send_request("seat", "send", payload).unwrap();
    assert!(request.get("keep_warm").is_none(), "{request}");
    assert!(request.get("on_restart").is_none());
}

#[test]
fn broca_undelivered_steer_status_golden_is_pinned_and_absence_stays_unknown() {
    use sha2::{Digest, Sha256};
    // Exact Broca 0.3.182 broca-wire/tests/golden/run_status.undelivered_steer.json
    // bytes: ids identify locally journaled texts, not prompt text on the status surface.
    let bytes = include_bytes!(
        "../../../../prefrontal-core-module/tests/fixtures/run_status.undelivered_steer.json"
    );
    assert_eq!(
        format!("{:x}", Sha256::digest(bytes)),
        "8ad44e6215d1f661037e4d6eddd362320eebd70f150ca8af7ff6d84d051a5405"
    );
    let snapshot = status_snapshot_from_envelope(parse_envelope(OP_RUN_STATUS, bytes).unwrap());
    assert_eq!(snapshot.undelivered_steers, Some(vec!["steer-1".into()]));
    assert!(
        decode_run_status_reply_for_test(json!({"state": "completed"}))
            .undelivered_steers
            .is_none()
    );
    assert_eq!(
        decode_run_status_reply_for_test(json!({"state":"completed", "undelivered_steers":[]}))
            .undelivered_steers,
        Some(vec![])
    );
    let request = steer_next_turn_request(
        "steer-1",
        &json!({"prompt":"keep this exact text", "delivery":"steer", "send_id":"steer-1"}),
    );
    assert_eq!(
        request,
        json!({"prompt":"keep this exact text", "send_id":"broca-undelivered-steer-steer-1"})
    );
}

// ---- session.send delivery modes ---------------------------------------------------------

#[test]
fn broca_queued_submission_promotion_and_terminal_retire_pending_identity() {
    let mut state = LlmRunnerRunState {
        active_run_id: Some("run-previous".into()),
        latest_run_id: Some("run-previous".into()),
        ..Default::default()
    };
    state.record_send_reply(
        "steer",
        SendDelivery::Steer,
        LlmRunnerSendResponse::Pending {
            submission_id: Some("sub-run-next".into()),
            send_awaits: None,
        },
    );
    assert_eq!(state.status_run_id(), Some("run-previous"));
    assert!(!state.observe_run("run-previous", Some(HarnessRunObservation::Completed)));
    assert_eq!(state.queued_submission_ids, ["sub-run-next"]);
    state.observe_run("run-next", Some(HarnessRunObservation::Active));
    assert!(
        state.queued_submission_ids.is_empty(),
        "promotion consumes the submission"
    );
    assert_eq!(state.active_run_id.as_deref(), Some("run-next"));
    assert!(state.observe_run("run-next", Some(HarnessRunObservation::Completed)));
    assert!(
        state.active_run_id.is_none(),
        "terminal retires the active run"
    );
    assert_eq!(state.status_run_id(), Some("run-next"));

    // A missed start frame must not strand a submission when its terminal arrives.
    state.record_send_reply(
        "another",
        SendDelivery::Queue,
        LlmRunnerSendResponse::Pending {
            submission_id: Some("opaque-admission".into()),
            send_awaits: None,
        },
    );
    assert!(state.observe_run(
        "run-unrelated-to-submission",
        Some(HarnessRunObservation::Completed)
    ));
    assert!(state.queued_submission_ids.is_empty());
}

fn worker_prompt(text: &str) -> Value {
    json!({
        "target_session_id": "ses_worker",
        "parts": [{"type": "text", "text": text}],
        "model": {"providerID": "openai", "modelID": "gpt-5"},
    })
}

fn steer_prompt(text: &str) -> Value {
    let mut payload = worker_prompt(text);
    request_steer(&mut payload);
    payload
}

/// The Broca reply golden with its producer placeholder replaced by a concrete run id.
fn golden_send_reply(bytes: &[u8], run_id: &str) -> LlmRunnerSendResponse {
    let text = std::str::from_utf8(bytes)
        .unwrap()
        .replace("@RUN_ID@", run_id);
    parse_envelope(OP_SESSION_SEND, text.as_bytes()).unwrap()
}

#[test]
fn broca_paused_send_reply_golden_is_accepted_for_steer_and_keyed_resend() {
    use sha2::{Digest, Sha256};
    // broca 366765646a230dd3d134a921faaadddaacaf4ed7 produced identical
    // crates/broca-wire/tests/golden/send_reply.paused_restart.steer.json and
    // send_reply.paused_restart.resend.json through the real serve path.
    // SHA-256: d83d96f442423a7f32c1071514b331252b9d4fb167e05253a2ada82e99612de5.
    let bytes = include_bytes!(
        "../../../../prefrontal-core-module/tests/fixtures/send_reply.paused_restart.json"
    );
    assert_eq!(
        format!("{:x}", Sha256::digest(bytes)),
        "d83d96f442423a7f32c1071514b331252b9d4fb167e05253a2ada82e99612de5"
    );
    let reply = golden_send_reply(bytes, "run-original");
    assert_eq!(
        reply,
        LlmRunnerSendResponse::Paused {
            run_id: "run-original".into(),
            pause_reason: "restart".into()
        }
    );
    assert!(reply.paused());
    assert!(!reply.queued());
    assert_eq!(reply.run_id(), Some("run-original"));
    for delivery in [SendDelivery::Steer, SendDelivery::Queue] {
        let mut state = LlmRunnerRunState {
            latest_run_id: Some("run-original".into()),
            active_run_id: Some("run-original".into()),
            queued_send_ids: vec!["same-send".into()],
            ..Default::default()
        };
        if delivery == SendDelivery::Steer {
            state.record_send_reply("same-send", delivery, reply.clone());
        } else {
            state.record_resend_response("same-send", delivery, reply.clone());
        }
        assert_eq!(state.status_run_id(), Some("run-original"));
        assert_eq!(state.active_run_id.as_deref(), Some("run-original"));
        assert!(state.queued_send_ids.is_empty());
        assert!(
            state.queued_submission_ids.is_empty(),
            "no new run or queued revival"
        );
        assert!(
            state.completed_steers.is_empty(),
            "admission is not delivery"
        );
    }
    let unknown: LlmRunnerSendResponse = serde_json::from_value(
        json!({"state":"paused", "run_id":"run-original", "pause_reason":"future_pause"}),
    )
    .unwrap();
    assert!(unknown.paused());
    assert!(
        matches!(unknown, LlmRunnerSendResponse::Paused { pause_reason, .. } if pause_reason == "future_pause")
    );
}

#[test]
fn broca_scope_reopened_send_reply_golden_is_accepted_in_the_existing_session() {
    use sha2::{Digest, Sha256};

    // Fixture showing that Broca accepts a send when reopening an idle session at a newer scope epoch.
    let bytes = include_bytes!(
        "../../../../prefrontal-core-module/tests/fixtures/send_reply.scope_reopened.json"
    );
    assert_eq!(
        format!("{:x}", Sha256::digest(bytes)),
        "b41d0ec62f90d1db8bff4562da0e2c31fa58dd111ca9cb31a6bd63b7a9bf9470"
    );
    let mut state = LlmRunnerRunState {
        scoped_sends: true,
        session_send_scope: Some(RecordedScope {
            scope_ref: "worker-scope".into(),
            scope_epoch: 1,
        }),
        ..Default::default()
    };
    assert!(
        replay_scope_for_send(None, None, &state).is_none(),
        "a new turn after the worker scope reopens uses the live epoch, not the old session epoch"
    );
    let recorded_retry = RecordedSend {
        send_id: "recorded-send".into(),
        request: json!({"send_id":"recorded-send"}).into(),
        project_root: None,
        scope: state.session_send_scope.clone(),
    };
    assert_eq!(
        replay_scope_for_send(Some(&recorded_retry), None, &state),
        state.session_send_scope.as_ref(),
        "an immutable replay keeps the exact scope used for its original send"
    );
    let text = std::str::from_utf8(bytes)
        .unwrap()
        .replace("@RUN_ID@", "run-scope-reopened");
    let reply = decode_send_reply_for_test(text.as_bytes()).unwrap();
    state.last_send = Some(RecordedSend {
        send_id: "scope-reopened-follow-up".into(),
        request: json!({"send_id":"scope-reopened-follow-up"}).into(),
        project_root: None,
        scope: Some(RecordedScope {
            scope_ref: "worker-scope".into(),
            scope_epoch: 2,
        }),
    });
    state.record_send_reply(
        "scope-reopened-follow-up",
        SendDelivery::Queue,
        reply.clone(),
    );
    assert_eq!(state.status_run_id(), Some("run-scope-reopened"));
    assert_eq!(
        state
            .last_send
            .as_ref()
            .unwrap()
            .scope
            .as_ref()
            .unwrap()
            .scope_epoch,
        2,
        "the new turn records the reopened epoch while remaining on the same session"
    );
    assert_eq!(
        reply,
        LlmRunnerSendResponse::Active {
            run_id: "run-scope-reopened".into()
        }
    );
    assert_eq!(reply.run_id(), Some("run-scope-reopened"));
    assert!(!reply.queued());
}

fn pending_transcript_steer() -> PendingSteer {
    PendingSteer {
        request: json!({"send_id":"steer-1", "prompt":"keep this exact instruction", "delivery":"steer"}),
        run_id: Some("run-original".into()),
        sent_at_ms: Some(1_000),
        ..Default::default()
    }
}

fn steer_transcript_page(messages: Value) -> LlmRunnerReadPage {
    read_envelope_to_page(serde_json::from_value(json!({
        "messages": messages,
        "lineage_state":{"state":"completed", "last_run_id":"run-original", "reason":"completed", "error":null}
    })).unwrap())
}

#[tokio::test]
async fn broca_absent_steer_report_found_after_send_is_delivered() {
    let status = decode_run_status_reply_for_test(json!({"state":"completed"}));
    assert!(status.undelivered_steers.is_none());
    let pending = pending_transcript_steer();
    let page = steer_transcript_page(json!([{
        "ordinal":4, "created_at_ms":1_001,
        "message":{"role":"user", "content":[{"type":"text", "text":"keep this exact instruction"}]}
    }]));
    assert!(confirm_terminal_steer_delivery(
        &status,
        "steer-1",
        &pending,
        pending.sent_at_ms,
        |_| std::future::ready(Ok(page.clone()))
    )
    .await
    .unwrap());
}

#[tokio::test]
async fn broca_absent_steer_report_not_found_requires_replay() {
    let status = decode_run_status_reply_for_test(json!({"state":"completed"}));
    let pending = pending_transcript_steer();
    let page = steer_transcript_page(json!([{
        "ordinal":1, "created_at_ms":999,
        "message":{"role":"user", "content":[{"type":"text", "text":"keep this exact instruction"}]}
    }, {
        "ordinal":5, "created_at_ms":1_001,
        "message":{"role":"assistant", "content":[{"type":"text", "text":"keep this exact instruction"}]}
    }]));
    let reads = std::cell::Cell::new(0);
    assert!(
        !confirm_terminal_steer_delivery(
            &status,
            "steer-1",
            &pending,
            pending.sent_at_ms,
            |from| {
                assert_eq!(from, 0);
                reads.set(reads.get() + 1);
                std::future::ready(Ok(page.clone()))
            }
        )
        .await
        .unwrap(),
        "absence is unknown, not proof that a steer landed"
    );
    assert_eq!(reads.get(), 1);
}

#[tokio::test]
async fn broca_absent_steer_report_unreadable_remains_unknown() {
    let status = decode_run_status_reply_for_test(json!({"state":"completed"}));
    let pending = pending_transcript_steer();
    assert!(confirm_terminal_steer_delivery(
        &status,
        "steer-1",
        &pending,
        pending.sent_at_ms,
        |_| std::future::ready(Err(msg("session transcript unavailable")))
    )
    .await
    .is_err());
    let unknown_time = steer_transcript_page(json!([{
        "ordinal":4, "message":{"role":"user", "content":[{"type":"text", "text":"keep this exact instruction"}]}
    }]));
    assert!(
        steer_delivered_in_transcript(&pending, pending.sent_at_ms, &unknown_time).is_err(),
        "inventing a read-time timestamp would falsely credit an old copy"
    );
}

/// A `session.read` refusal decoded the way the consumer decodes Broca's wire error body.
fn session_read_refusal_error(code: &str, detail: Option<Value>) -> LlmRunnerConsumerError {
    let mut wire =
        json!({"code": code, "message": format!("{code}: scripted session.read refusal")});
    if let Some(detail) = detail {
        wire["detail"] = detail;
    }
    let body: subc_protocol::ErrorBody = serde_json::from_value(wire).unwrap();
    mapped_module_error(OP_SESSION_READ, body)
}

#[test]
fn broca_current_contract_goldens_keep_pinned_bytes_and_decode() {
    use sha2::{Digest, Sha256};
    let goldens: &[(&str, &[u8])] = &[
        (
            "role_describe.json",
            include_bytes!("../../../../prefrontal-core-module/tests/fixtures/broca/role_describe.json"),
        ),
        (
            "run_status.runner_shutdown.json",
            include_bytes!("../../../../prefrontal-core-module/tests/fixtures/broca/run_status.runner_shutdown.json"),
        ),
        (
            "run_status.runner_crash.json",
            include_bytes!("../../../../prefrontal-core-module/tests/fixtures/broca/run_status.runner_crash.json"),
        ),
        (
            "run_result.runner_shutdown.json",
            include_bytes!("../../../../prefrontal-core-module/tests/fixtures/broca/run_result.runner_shutdown.json"),
        ),
        (
            "run_result.runner_crash.json",
            include_bytes!("../../../../prefrontal-core-module/tests/fixtures/broca/run_result.runner_crash.json"),
        ),
    ];
    let sums = include_str!("../../../../prefrontal-core-module/tests/fixtures/broca/SHA256SUMS");
    for (name, bytes) in goldens {
        let expected = sums
            .lines()
            .filter_map(|line| line.split_once("  "))
            .find(|(_, file)| file == name)
            .expect("golden pinned in SHA256SUMS")
            .0;
        assert_eq!(format!("{:x}", Sha256::digest(bytes)), expected, "{name}");
        let wire: Value = serde_json::from_slice(bytes).unwrap();
        match *name {
            "role_describe.json" => {
                let description: Value = parse_envelope(
                    "role.describe",
                    &cortexkit_role_llm_runner::wire::reply_body(&wire).unwrap(),
                )
                .unwrap();
                assert!(description["capabilities"]
                    .as_array()
                    .unwrap()
                    .contains(&json!("interrupt_reason")));
            }
            name if name.starts_with("run_status.") => {
                let status = decode_status(wire);
                assert_eq!(status.state, Some(LlmRunnerLineageRunState::Interrupted));
                assert_eq!(
                    status.reason.as_deref(),
                    Some(if name.contains("shutdown") {
                        "runner_shutdown"
                    } else {
                        "runner_crash"
                    })
                );
                assert_eq!(
                    status.indeterminate_tool_calls,
                    Some(if name.contains("shutdown") {
                        vec![]
                    } else {
                        vec!["call_slow".into()]
                    })
                );
                assert_eq!(
                    map_status_snapshot(&status, false),
                    CanonicalStatus::Terminal {
                        kind: TerminalKind::Interrupted
                    }
                );
            }
            name if name.starts_with("run_result.") => {
                let result: LlmRunnerRunResult = parse_envelope(
                    OP_RUN_RESULT,
                    &cortexkit_role_llm_runner::wire::reply_body(&wire).unwrap(),
                )
                .unwrap();
                assert_eq!(result.state, LlmRunnerLineageRunState::Interrupted);
                assert_eq!(
                    result.reason.as_deref(),
                    Some(if name.contains("shutdown") {
                        "runner_shutdown"
                    } else {
                        "runner_crash"
                    })
                );
                assert!(result.final_message.is_none());
            }
            _ => unreachable!(),
        }
    }
}

#[test]
fn delivery_unsupported_is_a_permanent_typed_send_refusal() {
    let detail = json!({"delivery":["steer","idle_start"]});
    let body: subc_protocol::ErrorBody = serde_json::from_value(json!({
        "code":"delivery_unsupported", "message":"no declared delivery mode", "detail":detail,
    }))
    .unwrap();
    let error = mapped_module_error(OP_SESSION_SEND, body);
    assert!(is_permanent_send_refusal(&error));
    let LlmRunnerConsumerError::Module {
        code,
        detail: actual,
        ..
    } = error
    else {
        panic!("the send refusal must retain its typed code and detail");
    };
    assert_eq!(code, "delivery_unsupported");
    assert_eq!(actual, Some(detail));
}

#[test]
fn broca_history_unreachable_golden_classifies_as_history_gone() {
    // Broca's serve-path golden (broca 84a55e89), copied byte-for-byte; SHA256SUMS
    // pins the copy. Session addr and ref are normalized placeholders in Broca's file.
    let wire: Value = serde_json::from_str(include_str!(
        "../../../../prefrontal-core-module/tests/fixtures/broca/session_read.history_unreachable.json"
    ))
    .unwrap();
    assert_eq!(
        wire["detail"]
            .as_object()
            .unwrap()
            .keys()
            .collect::<Vec<_>>(),
        ["class", "session_ref"]
    );
    let body: subc_protocol::ErrorBody = serde_json::from_value(wire).unwrap();
    assert_eq!(
        session_read_refusal(&mapped_module_error(OP_SESSION_READ, body)),
        Some(SessionReadRefusal::HistoryUnreachable)
    );
}

#[test]
fn session_read_refusal_classifies_by_code_only() {
    assert_eq!(
        session_read_refusal(&session_read_refusal_error(
            "history_unreachable",
            Some(json!({"class": "permanent"}))
        )),
        Some(SessionReadRefusal::HistoryUnreachable)
    );
    // The code alone decides: a history_unreachable body without detail is still gone.
    assert_eq!(
        session_read_refusal(&session_read_refusal_error("history_unreachable", None)),
        Some(SessionReadRefusal::HistoryUnreachable)
    );
    // `open_failed` is final under the runner contract whatever its detail says: the
    // class absent, opposite, empty or unknown reads the same as `permanent`.
    for detail in [
        Some(json!({"class": "permanent"})),
        None,
        Some(json!({"class": "transient"})),
        Some(json!({})),
        Some(json!({"class": "sideways"})),
    ] {
        assert_eq!(
            session_read_refusal(&session_read_refusal_error("open_failed", detail.clone())),
            Some(SessionReadRefusal::PermanentOpenFailure),
            "{detail:?}"
        );
    }
    // None of these is a permanent refusal: another code carrying class permanent,
    // and errors whose message text names a refusal. Each must classify as `None`.
    for error in [
        session_read_refusal_error("transient", Some(json!({"class": "permanent"}))),
        session_read_refusal_error("invalid_params", None),
        // Message text never classifies, even when it names the refusal.
        msg("session.read: handler error history_unreachable: log is gone"),
        LlmRunnerConsumerError::Module {
            method: OP_SESSION_READ.into(),
            code: "wal_open_error".into(),
            message: "history_unreachable open_failed permanent".into(),
            detail: None,
        },
    ] {
        assert_eq!(session_read_refusal(&error), None, "{error}");
    }
}

#[tokio::test]
async fn broca_absent_steer_report_with_permanently_refused_transcript_is_unknown() {
    let status = decode_run_status_reply_for_test(json!({"state":"completed"}));
    let pending = pending_transcript_steer();
    for (code, detail) in [
        ("history_unreachable", Some(json!({"class": "permanent"}))),
        ("open_failed", Some(json!({"class": "permanent"}))),
    ] {
        // Refused on the first page: the run ended and its transcript is gone.
        let first_page = confirm_terminal_steer_delivery(
            &status,
            "steer-1",
            &pending,
            pending.sent_at_ms,
            |_| std::future::ready(Err(session_read_refusal_error(code, detail.clone()))),
        )
        .await;
        assert!(
            first_page.is_err(),
            "{code}: a refused transcript is not evidence of absence: {first_page:?}"
        );
        // Refused while paging: the history disappeared between pages.
        let mut first = steer_transcript_page(json!([]));
        first.next_from_ordinal = Some(10);
        let paged = confirm_terminal_steer_delivery(
            &status,
            "steer-1",
            &pending,
            pending.sent_at_ms,
            |from| {
                std::future::ready(if from == 0 {
                    Ok(first.clone())
                } else {
                    Err(session_read_refusal_error(code, detail.clone()))
                })
            },
        )
        .await;
        assert!(paged.is_err(), "{code} while paging: {paged:?}");
    }
    // An `open_failed` that Broca does not classify as permanent may heal, so delivery
    // stays unknown and the read error is returned.
    assert!(confirm_terminal_steer_delivery(
        &status,
        "steer-1",
        &pending,
        pending.sent_at_ms,
        |_| std::future::ready(Err(session_read_refusal_error("open_failed", None)))
    )
    .await
    .is_err());
}

#[tokio::test]
async fn broca_checked_empty_steer_report_golden_is_authoritative_without_transcript() {
    use sha2::{Digest, Sha256};
    // broca ef07a0ea: crates/broca-wire/tests/golden/run_status.completed_no_undelivered_steers.json.
    // SHA-256: 05f69229bb04c2ac18895c1f0ae56fc009bde1e958ce4670f81b3074762bb31a.
    let bytes =
        include_bytes!("../../../../prefrontal-core-module/tests/fixtures/run_status.completed_no_undelivered_steers.json");
    assert_eq!(
        format!("{:x}", Sha256::digest(bytes)),
        "05f69229bb04c2ac18895c1f0ae56fc009bde1e958ce4670f81b3074762bb31a"
    );
    let status = status_snapshot_from_envelope(parse_envelope(OP_RUN_STATUS, bytes).unwrap());
    assert_eq!(status.undelivered_steers, Some(vec![]));
    let pending = pending_transcript_steer();
    assert!(confirm_terminal_steer_delivery(
        &status,
        "steer-1",
        &pending,
        pending.sent_at_ms,
        |_| -> std::future::Ready<Result<LlmRunnerReadPage, LlmRunnerConsumerError>> {
            panic!("checked-empty status must not read the transcript")
        }
    )
    .await
    .unwrap());
}

#[tokio::test]
async fn broca_nonempty_steer_report_requires_replay_without_transcript() {
    let bytes = include_bytes!(
        "../../../../prefrontal-core-module/tests/fixtures/run_status.undelivered_steer.json"
    );
    let status = status_snapshot_from_envelope(parse_envelope(OP_RUN_STATUS, bytes).unwrap());
    let pending = pending_transcript_steer();
    assert!(!confirm_terminal_steer_delivery(
        &status,
        "steer-1",
        &pending,
        pending.sent_at_ms,
        |_| -> std::future::Ready<Result<LlmRunnerReadPage, LlmRunnerConsumerError>> {
            panic!("explicit undelivered status must not read the transcript")
        }
    )
    .await
    .unwrap());
}

#[test]
fn broca_steer_uses_declared_role_group_and_ignores_unknown_fields() {
    use crate::llm_runner_consumer::send_delivery::describe_advertises_steer;
    let mut reply: Value = serde_json::from_slice(BROCA_ROLE_DESCRIBE_0_3_214).unwrap();
    assert!(describe_advertises_steer(&reply));
    assert!(describe_advertises_step_boundary_cancel(&reply));
    // A cancellation group without declared locations does not advertise when Broca may stop.
    reply["run_cancel"] = json!({});
    assert!(!describe_advertises_step_boundary_cancel(&reply));
    assert_eq!(reply["max_bytes"]["default"], 3 * 1024 * 1024);
    assert_eq!(reply["max_bytes"]["maximum"], 3 * 1024 * 1024);
    reply["future_key"] = json!({"ignored": true});
    reply["capabilities"]
        .as_array_mut()
        .unwrap()
        .push(json!("future_group"));
    let mut state = LlmRunnerRunState::default();
    let mode = worker_send_delivery(
        &state,
        "steer",
        &steer_prompt("redirect"),
        describe_advertises_steer(&reply),
    );
    let request = prepare_recorded_worker_send(
        "ses_worker",
        "steer",
        steer_prompt("redirect"),
        mode,
        &mut state,
    )
    .unwrap();
    assert_eq!(request["delivery"], "steer");
    reply["capabilities"] = json!(["interrupt", "future_group"]);
    assert!(
        !describe_advertises_steer(&reply),
        "interrupt does not imply steer"
    );
    reply["capabilities"] = json!(["steer"]);
    reply["majors"] = json!([{"version": "llm-runner/v2"}]);
    assert!(!describe_advertises_steer(&reply));
    assert!(!describe_advertises_steer(&json!({})));
}

#[test]
fn broca_send_delivery_gate_rereads_per_connection_and_logs_once() {
    use crate::llm_runner_consumer::send_delivery::SendDeliveryGate;
    let start = std::time::Instant::now();
    let mut gate = SendDeliveryGate::default();
    assert_eq!(gate.cached(1, start), None, "nothing read yet");
    let (advertised, line) = gate.record(1, Some(true), start);
    assert!(advertised);
    assert!(line.unwrap().contains("steering"));
    assert_eq!(gate.cached(1, start + Duration::from_secs(5)), Some(true));
    // The same answer on the same connection is not logged again.
    assert_eq!(gate.record(1, Some(true), start).1, None);
    // A reconnect re-reads role.describe; a rollback without steer closes the gate.
    assert_eq!(gate.cached(2, start), None);
    let (advertised, line) = gate.record(2, Some(false), start);
    assert!(!advertised);
    assert!(line.unwrap().contains("omitting delivery"));
    // A reading expires even on an unchanged connection, since Broca can restart behind it.
    assert_eq!(gate.cached(2, start + Duration::from_secs(60)), None);
    // No role description reads as absent.
    assert!(!gate.record(3, None, start).0);
    assert_eq!(
        gate.cached(3, start),
        None,
        "failed discovery must retry on the next send"
    );
}

#[test]
fn broca_send_without_the_capability_carries_no_delivery_field() {
    for (mut payload, advertised, expected) in [
        (steer_prompt("look at this"), false, None),
        (steer_prompt("look at this"), true, Some("steer")),
        (worker_prompt("continue"), true, None),
        (worker_prompt("continue"), false, None),
    ] {
        payload["model"]["variant"] = json!("high");
        payload["generation"] = json!({"max_output_tokens":8192});
        payload["cache"] = json!({"ttl":"1h"});
        payload["work_class"] = json!("mason");
        let mut state = LlmRunnerRunState::default();
        let delivery = worker_send_delivery(&state, "send-1", &payload, advertised);
        let request =
            prepare_recorded_worker_send("ses_worker", "send-1", payload, delivery, &mut state)
                .unwrap();
        assert_eq!(
            request.get("delivery").and_then(Value::as_str),
            expected,
            "advertised={advertised}: {request}"
        );
        assert!(
            request.get("substrate_send_delivery").is_none(),
            "the steer request never reaches the wire: {request}"
        );
        assert_eq!(state.send_deliveries.get("send-1"), Some(&delivery));
        if expected.is_none() {
            let wire: Value =
                serde_json::from_slice(&serde_json::to_vec(&request).unwrap()).unwrap();
            assert_eq!(
                wire["model"],
                json!({"provider":"openai","model":"gpt-5","variant":"high"})
            );
            assert!(wire.get("generation").is_none(), "{wire}");
            assert_eq!(wire["cache"], json!({"ttl":"1h"}));
            assert_eq!(
                send_tool_names(&wire),
                ["ask", "notify", "knowhow", "sidekick"]
            );
            assert_eq!(wire["keep_warm"], "auto");
            assert_eq!(wire["on_restart"], "resume");
        }
    }
}

#[test]
fn broca_replayed_steer_resends_steer_after_the_gate_changes() {
    let mut state = LlmRunnerRunState::default();
    let delivery = worker_send_delivery(&state, "steer-1", &steer_prompt("redirect"), true);
    assert_eq!(delivery, SendDelivery::Steer);
    let first = prepare_recorded_worker_send(
        "ses_worker",
        "steer-1",
        steer_prompt("redirect"),
        delivery,
        &mut state,
    )
    .unwrap();
    // The reply was lost: the send stays queued and its run state survives a restart.
    state.queued_send_ids.push("steer-1".into());
    let mut state: LlmRunnerRunState =
        serde_json::from_str(&serde_json::to_string(&state).unwrap()).unwrap();
    // A later send replaces `last_send`; the steer's journal entry survives while it is queued.
    let later = worker_send_delivery(&state, "nudge-2", &worker_prompt("continue"), true);
    prepare_recorded_worker_send(
        "ses_worker",
        "nudge-2",
        worker_prompt("continue"),
        later,
        &mut state,
    )
    .unwrap();
    // The send-delivery gate has since closed (Broca was rolled back); the retry keeps the
    // original mode, because Broca refuses a reused send id whose delivery differs.
    let replay = worker_send_delivery(&state, "steer-1", &steer_prompt("redirect"), false);
    assert_eq!(replay, SendDelivery::Steer);
    let again = prepare_recorded_worker_send(
        "ses_worker",
        "steer-1",
        steer_prompt("redirect"),
        replay,
        &mut state,
    )
    .unwrap();
    assert_eq!(again, first, "the retry is byte-identical");
    // `last_send`, which a paused-run resume repeats verbatim, carries the mode too.
    let recorded = state.last_send.clone().unwrap();
    assert_eq!(
        SendDelivery::of_request(&recorded.request),
        SendDelivery::Steer
    );
    // A steer that first went out as a queue (gate closed) stays a queue when the gate opens.
    let mut queued = LlmRunnerRunState::default();
    let mode = worker_send_delivery(&queued, "steer-q", &steer_prompt("x"), false);
    prepare_recorded_worker_send(
        "ses_worker",
        "steer-q",
        steer_prompt("x"),
        mode,
        &mut queued,
    )
    .unwrap();
    assert_eq!(
        worker_send_delivery(&queued, "steer-q", &steer_prompt("x"), true),
        SendDelivery::Queue
    );
}

#[test]
fn broca_steer_active_reply_names_the_running_run_not_a_new_one() {
    let joined = || {
        golden_send_reply(
            include_bytes!(
                "../../../../prefrontal-core-module/tests/fixtures/send_reply.steer_joined.json"
            ),
            "run-running",
        )
    };
    // The running run is the one the task already tracks: it keeps its run id.
    let mut state = LlmRunnerRunState {
        active_run_id: Some("run-running".into()),
        latest_run_id: Some("run-running".into()),
        queued_send_ids: vec!["steer-1".into()],
        ..Default::default()
    };
    state.record_send_reply("steer-1", SendDelivery::Steer, joined());
    assert_eq!(state.latest_run_id.as_deref(), Some("run-running"));
    assert_eq!(state.active_run_id.as_deref(), Some("run-running"));
    assert!(
        state.queued_send_ids.is_empty(),
        "a joined steer is not queued"
    );
    // A queued submission's run is still to come: joining the running run must not move the
    // status run back to the run that is about to end.
    let mut state = LlmRunnerRunState {
        active_run_id: Some("run-running".into()),
        latest_run_id: Some("run-sid-queued".into()),
        queued_submission_ids: vec!["sub-run-sid-queued".into()],
        ..Default::default()
    };
    state.record_send_reply("steer-2", SendDelivery::Steer, joined());
    assert_eq!(state.status_run_id(), Some("run-sid-queued"));
    assert_eq!(state.active_run_id.as_deref(), Some("run-running"));
    // A steer into an idle session starts its own run, recorded like a queued send.
    let mut state = LlmRunnerRunState {
        latest_run_id: Some("run-finished".into()),
        ..Default::default()
    };
    let own = golden_send_reply(
        include_bytes!(
            "../../../../prefrontal-core-module/tests/fixtures/send_reply.steer_joined.json"
        ),
        "run-sid-steer-3",
    );
    state.record_send_reply("steer-3", SendDelivery::Steer, own);
    assert_eq!(state.status_run_id(), Some("run-sid-steer-3"));
    // A queued send answered `active` started the run it names.
    let mut state = LlmRunnerRunState {
        latest_run_id: Some("run-finished".into()),
        ..Default::default()
    };
    state.record_send_reply("nudge", SendDelivery::Queue, joined());
    assert_eq!(state.status_run_id(), Some("run-running"));
}

#[test]
fn broca_raced_steer_pending_is_recorded_as_a_queued_send() {
    let pending = golden_send_reply(
        include_bytes!(
            "../../../../prefrontal-core-module/tests/fixtures/send_reply.interrupt_pending.json"
        ),
        "run-sid-steer-1",
    );
    let mut steered = LlmRunnerRunState {
        active_run_id: Some("run-running".into()),
        latest_run_id: Some("run-running".into()),
        queued_send_ids: vec!["steer-1".into()],
        ..Default::default()
    };
    let mut queued = steered.clone();
    steered.record_send_reply("steer-1", SendDelivery::Steer, pending.clone());
    queued.record_send_reply("steer-1", SendDelivery::Queue, pending);
    for state in [&steered, &queued] {
        assert_eq!(state.queued_send_ids, vec!["steer-1".to_string()]);
        assert_eq!(
            state.queued_submission_ids,
            vec!["sub-run-sid-steer-1".to_string()]
        );
        assert_eq!(state.status_run_id(), Some("run-running"));
        assert_eq!(state.send_submissions["steer-1"], "sub-run-sid-steer-1");
        assert_eq!(state.active_run_id.as_deref(), Some("run-running"));
    }
}

#[test]
fn llm_runner_send_uses_routing_runner_identity() {
    let selection: crate::routing_cooldown::RouteSelectResult = serde_json::from_value(json!({
        "selected": {
            "routeKey": "opencode-go/catalog-alias",
            "model": {"providerID": "opencode-go", "modelID": "catalog-alias"},
            "promptParams": {"providerID": "opencode-go", "modelID": "catalog-alias"}
        },
        "decisionID": "dec-native",
        "runner": {"provider": "runner-provider", "model": "native-model-fast", "variant": "high", "future": true},
        "future": true
    })).unwrap();
    let payload = build_send_payload(
        "session",
        "send-native",
        json!({
            "prompt": "hello", "model": selection.selected.prompt_params
        }),
        json!([]),
    )
    .unwrap();
    let params: Value = serde_json::from_str(&payload).unwrap();
    assert_eq!(
        params["model"],
        json!({"provider":"runner-provider", "model":"native-model-fast", "variant":"high"})
    );

    let legacy: crate::routing_cooldown::RouteSelectResult = serde_json::from_value(json!({
        "selected": {"routeKey": "opencode-go/legacy", "model": {"providerID":"opencode-go", "modelID":"legacy"}},
        "decisionID": "dec-legacy"
    })).unwrap();
    let payload = build_send_payload(
        "session",
        "send-legacy",
        json!({"prompt":"hello", "model":legacy.selected.model}),
        json!([]),
    )
    .unwrap();
    // A legacy send with no runner goes through the same routing translation,
    // which keeps the Go plan's provider id: Zen (`opencode`) is a different
    // Broca provider with its own endpoint and billing.
    assert_eq!(
        serde_json::from_str::<Value>(&payload).unwrap()["model"]["provider"],
        "opencode-go"
    );
}

#[tokio::test]
async fn broca_full_transcript_assembles_pages_below_byte_cap() {
    let requests = std::sync::Mutex::new(Vec::new());
    let messages = read_complete_transcript(|from| {
        requests.lock().unwrap().push(from);
        async move {
            read_page_from_wire_value(json!({
                "messages": [{"ordinal": from.max(1), "mid": format!("m{}",from.max(1)),
                    "message": {"role": "assistant", "content": [{"type": "text", "text": if from == 0 {"first"} else {"final delivery"}}]}}],
                "next_from_ordinal": if from == 0 {Some(2)} else {None},
                "history_version":1,"incarnation": "lineage", "lineage_state": {}
            })).map_err(LlmRunnerConsumerError::Json)
        }
    }).await.unwrap();
    assert_eq!(*requests.lock().unwrap(), vec![0, 2]);
    assert_eq!(messages.len(), 2);
    assert_eq!(
        messages[0].parts,
        vec![CanonicalPart::Text {
            text: "first".into()
        }]
    );
    assert_eq!(
        messages[1].parts,
        vec![CanonicalPart::Text {
            text: "final delivery".into()
        }]
    );
}

#[tokio::test]
async fn broca_transcript_diagnostic_retains_silently_exhausted_first_read() {
    let (messages, gap) = read_complete_transcript_observed(|from| async move {
        assert_eq!(from, 0);
        Err(LlmRunnerConsumerError::Module {
            method: "session.read".into(),
            code: "before_lineage_start".into(),
            message: "older history is unavailable".into(),
            detail: None,
        })
    })
    .await
    .unwrap();
    assert!(
        messages.is_empty(),
        "diagnostics must not change the history reader's behavior"
    );
    assert_eq!(gap.as_deref(), Some("before_lineage_start_at_0"));
}

#[tokio::test]
async fn broca_full_transcript_keeps_one_oversized_message_and_advances() {
    let requests = std::sync::Mutex::new(Vec::new());
    let oversized_text = "x".repeat(SESSION_READ_MAX_BYTES as usize + 1);
    let messages = read_complete_transcript(|from| {
        requests.lock().unwrap().push(from);
        let oversized_text = oversized_text.clone();
        async move {
            // Broca returns an over-cap message intact on its own page and moves past it.
            let (message, next_from_ordinal) = if from == 0 {
                (
                    json!({"ordinal": 1, "mid": "oversized", "message": {
                        "role": "assistant", "content": [{"type": "text", "text": oversized_text}]
                    }}),
                    Some(2),
                )
            } else {
                (
                    json!({"ordinal": 2, "mid": "after-oversized", "message": {
                        "role": "assistant", "content": [{"type": "text", "text": "final delivery"}]
                    }}),
                    None,
                )
            };
            read_page_from_wire_value(json!({
                "messages": [message],
                "next_from_ordinal": next_from_ordinal,
                "history_version":1,"incarnation": "lineage", "lineage_state": {}
            }))
            .map_err(LlmRunnerConsumerError::Json)
        }
    })
    .await
    .expect("paging an oversized singleton terminates");

    assert_eq!(*requests.lock().unwrap(), vec![0, 2]);
    assert_eq!(messages.len(), 2);
    assert!(matches!(
        &messages[0].parts[..],
        [CanonicalPart::Text { text }] if text.len() == SESSION_READ_MAX_BYTES as usize + 1
    ));
    assert_eq!(
        messages[1].parts,
        vec![CanonicalPart::Text {
            text: "final delivery".into()
        }]
    );
}

#[tokio::test]
async fn broca_full_transcript_refuses_stuck_cursor_changed_snapshot_and_page_overflow() {
    for failure in ["cursor", "lineage", "bound"] {
        let error = read_complete_transcript(|from| async move {
            read_page_from_wire_value(json!({
                "messages": [],
                "next_from_ordinal": if failure == "cursor" {from} else {from + 1},
                "history_version":1,"incarnation": if failure == "lineage" && from > 0 {"changed"} else {"original"}, "lineage_state": {}
            }))
            .map_err(LlmRunnerConsumerError::Json)
        })
        .await
        .unwrap_err();
        assert!(
            error.to_string().contains(match failure {
                "cursor" => "did not advance",
                "lineage" => "history changed",
                _ => "64-page safety bound",
            }),
            "{failure}: {error}"
        );
    }
}

#[tokio::test]
async fn broca_steer_role_refresh_coalesces_and_reconnect_invalidates() {
    let gate = SendDeliveryGateCell::default();
    let reads = std::sync::atomic::AtomicUsize::new(0);
    let refresh = || async {
        reads.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        tokio::task::yield_now().await;
        Ok(true)
    };
    let (first, second) = tokio::join!(
        gate.advertised_with_result(1, refresh),
        gate.advertised_with_result(1, refresh)
    );
    assert!(first.unwrap() && second.unwrap());
    assert_eq!(reads.load(std::sync::atomic::Ordering::SeqCst), 1);
    assert!(!gate
        .advertised_with_result(2, || async { Ok(false) })
        .await
        .unwrap());
}

#[tokio::test]
async fn broca_steer_role_refresh_retries_failed_discovery_on_next_send() {
    let gate = SendDeliveryGateCell::default();
    assert_eq!(
        gate.advertised_with_result(1, || async { Err("module_reloading".into()) })
            .await,
        Err("module_reloading".into())
    );
    assert!(gate
        .advertised_with_result(1, || async { Ok(true) })
        .await
        .unwrap());
    assert!(gate
        .advertised_with_result(1, || async {
            panic!("successful discovery should be cached")
        })
        .await
        .unwrap());
}

/// A planned worker's first send carries the plan and no tools or system prompt; it marks the
/// session scoped and records the plan. Its later sends carry no plan, no tools and no system
/// prompt, and stay scoped. Routing affinity and keep-warm policy accompany the plan rather
/// than being replaced by it.
#[test]
fn a_planned_worker_first_send_carries_the_plan_and_later_sends_do_not() {
    use crate::fetch_plan::plan::{
        build_plan, worker_role_item, ComposedTool, PlanItem, PlanSpec, ToolItem,
    };
    let plan = build_plan(&PlanSpec {
        tool_items: vec![ToolItem {
            item: PlanItem::new("aft", "worker", json!({})),
            tools: vec![ComposedTool::new("read", &["code.read/v1"])],
        }],
        system_text_items: vec![worker_role_item("mason")],
        ..PlanSpec::default()
    })
    .unwrap();
    let mut state = LlmRunnerRunState::default();
    let first = json!({
        "parts": [{"type": "text", "text": "implement the brief"}],
        "model": {"providerID": "anthropic", "modelID": "claude-test"},
        "conversation_key": "worker-affinity",
        "work_class": "mason",
        "stop_when": broca_mason_stop_when(),
        SESSION_SEND_FRAME_KEY: true,
        SEND_SCOPED_KEY: true,
        SEND_PLAN_KEY: {"plan": plan.value, "identity": plan.identity, "composition_digest": plan.composition_digest},
    });
    let request = worker_send_request("ses", "initial", first, &mut state).unwrap();
    assert_eq!(request["plan"], plan.value);
    assert_eq!(request["keep_warm"], "auto");
    assert_eq!(request["conversation_key"], "worker-affinity");
    for absent in [
        "tools",
        "system",
        "context_management",
        SEND_PLAN_KEY,
        SEND_SCOPED_KEY,
    ] {
        assert!(request.get(absent).is_none(), "{absent}: {request}");
    }
    assert!(state.scoped_sends);
    let record = state.plan.clone().expect("the plan is recorded");
    assert_eq!(record.identity, plan.identity);
    assert_eq!(record.send_id, "initial");

    let mut state: LlmRunnerRunState =
        serde_json::from_str(&serde_json::to_string(&state).unwrap()).unwrap();
    let nudge = json!({
        "parts": [{"type": "text", "text": "finish"}],
        "model": {"providerID": "anthropic", "modelID": "claude-test"},
    });
    let later = worker_send_request("ses", "nudge", nudge, &mut state).unwrap();
    assert_eq!(later["keep_warm"], "auto");
    assert_eq!(later["conversation_key"], "worker-affinity");
    for absent in ["plan", "tools", "system"] {
        assert!(later.get(absent).is_none(), "{absent}: {later}");
    }
    assert!(state.scoped_sends, "a scoped session stays scoped");
}

/// The plan's remote-run fact is recorded in the run state, kept across later sends that
/// carry no plan, and never sent to Broca. A plan member without the fact reads false.
#[test]
fn a_planned_send_records_whether_its_shell_takes_runon_without_sending_it() {
    use crate::fetch_plan::plan::{build_plan, worker_role_item, PlanSpec};
    let plan = build_plan(&PlanSpec {
        system_text_items: vec![worker_role_item("mason")],
        ..PlanSpec::default()
    })
    .unwrap();
    for recorded in [None, Some(false), Some(true)] {
        let mut member = json!({"plan": plan.value, "identity": plan.identity, "composition_digest": plan.composition_digest});
        if let Some(recorded) = recorded {
            member[SEND_PLAN_REMOTE_RUNS_KEY] = json!(recorded);
        }
        let mut state = LlmRunnerRunState::default();
        assert_eq!(state.plan_remote_runs, None);
        let first = json!({
            "parts": [{"type": "text", "text": "implement the brief"}],
            "model": {"providerID": "anthropic", "modelID": "claude-test"},
            "work_class": "mason",
            SEND_PLAN_KEY: member,
        });
        let request = worker_send_request("ses", "initial", first, &mut state).unwrap();
        assert!(
            !request.to_string().contains(SEND_PLAN_REMOTE_RUNS_KEY),
            "{request}"
        );
        let expected = Some(recorded == Some(true));
        assert_eq!(state.plan_remote_runs, expected, "{recorded:?}");
        let mut state: LlmRunnerRunState =
            serde_json::from_str(&serde_json::to_string(&state).unwrap()).unwrap();
        let nudge = json!({
            "parts": [{"type": "text", "text": "finish"}],
            "model": {"providerID": "anthropic", "modelID": "claude-test"},
        });
        worker_send_request("ses", "nudge", nudge, &mut state).unwrap();
        assert_eq!(
            state.plan_remote_runs, expected,
            "{recorded:?} after a nudge"
        );
    }
}

#[test]
fn planned_worker_admissions_refresh_the_task_tier_while_steers_inherit() {
    use crate::fetch_plan::plan::{build_plan, worker_role_item, PlanSpec};

    let plan = build_plan(&PlanSpec {
        system_text_items: vec![worker_role_item("mason")],
        ..PlanSpec::default()
    })
    .unwrap();
    let original_model =
        json!({"providerID": "openai", "modelID": "gpt-6.1-sol", "variant": "xhigh"});
    for delivery in [SendDelivery::Queue, SendDelivery::Steer] {
        let mut task = ManagerTaskRecord {
            model_json: Some(original_model.to_string()),
            ..Default::default()
        };
        let mut state = LlmRunnerRunState::default();
        let first = prepare_task_worker_send(
            &task,
            "seat",
            "initial",
            json!({
                "prompt": "start", "work_class": "mason", "conversation_key": "seat",
                SESSION_SEND_FRAME_KEY: true, SEND_SCOPED_KEY: true,
                SEND_PLAN_KEY: {"plan": plan.value, "identity": plan.identity, "composition_digest": plan.composition_digest},
            }),
            SendDelivery::Queue,
            &mut state,
        )
        .unwrap();
        assert_eq!(first["plan"], plan.value);
        assert_eq!(first["model"]["variant"], "xhigh");
        let recorded_plan = state.plan.clone();

        // The task pin changes after the first send has frozen its frame.
        // Rehydration preserves scope and plan. Queues refresh the tier, whereas
        // joining steers inherit the existing run without naming settings.
        task.model_json = Some(model_with_variant(&task, "high"));
        state = serde_json::from_str(&serde_json::to_string(&state).unwrap()).unwrap();
        let revived = prepare_task_worker_send(
            &task,
            "seat",
            "revive",
            json!({"prompt": "continue", "model": original_model}),
            delivery,
            &mut state,
        )
        .unwrap();
        if delivery == SendDelivery::Queue {
            assert_eq!(revived["model"]["variant"], "high");
            assert_eq!(revived["work_class"], "mason");
            // Codex warms hit the session prefix again (Broca 0.3.188).
            assert_eq!(revived["keep_warm"], "auto", "{revived}");
        } else {
            assert!(revived.get("model").is_none());
            assert!(revived.get("work_class").is_none());
            assert!(revived.get("keep_warm").is_none());
        }
        assert_eq!(revived["conversation_key"], "seat");
        assert_eq!(
            revived.get("delivery").and_then(Value::as_str),
            delivery.wire_value()
        );
        for absent in ["plan", "system", "tools"] {
            assert!(revived.get(absent).is_none(), "{absent}: {revived}");
        }
        assert!(state.scoped_sends);
        assert_eq!(state.plan, recorded_plan);
        assert_eq!(*state.last_send.as_ref().unwrap().request, revived);
    }
}

#[test]
fn broca_title_goldens_match_the_pinned_producer_bytes() {
    use sha2::{Digest, Sha256};

    for (bytes, expected) in [
        (
            SEND_REQUEST_TITLE_GOLDEN,
            "51c0652eba5b5a8bbe59d66908f11af7b4415138514613045efdb67132cd8da7",
        ),
        (
            RUN_STATUS_TITLE_GOLDEN,
            "6f19b40f6f7fceaccc2f3a327a29851b867b0478c2d9004e1f9855d007420cca",
        ),
        (
            SESSION_HEAD_TITLE_GOLDEN,
            "96eeaa6374e9f8820c01ea8d4e7366dea00b1a8dc190af701fbf8c86e4c4b37b",
        ),
        (
            INVALID_PARAMS_TITLE_GOLDEN,
            "8b4ac71bb3f8760677cfc5e6256b2d13831d83565920f790346e031d5c1cb0ba",
        ),
    ] {
        assert_eq!(format!("{:x}", Sha256::digest(bytes)), expected);
    }
}

#[test]
fn core_session_send_request_matches_broca_title_golden() {
    let request: Value = serde_json::from_str(
        &build_send_payload(
            "s-1",
            "s-1",
            json!({
                "prompt": "continue",
                "title": "Fix the login bug",
                "model": {"provider": "openai", "model": "gpt-6.1-sol"}
            }),
            json!([]),
        )
        .unwrap(),
    )
    .unwrap();
    let golden: Value = serde_json::from_slice(SEND_REQUEST_TITLE_GOLDEN).unwrap();
    for (field, expected) in golden.as_object().unwrap() {
        assert_eq!(request.get(field), Some(expected), "{field}: {request}");
    }
}

#[test]
fn session_send_title_strips_controls_and_collapses_whitespace() {
    assert_eq!(
        sanitize_session_send_title(" \u{0007}Fix   the\t login  flow\u{0000} ").as_deref(),
        Some("Fix the login flow")
    );
}

#[test]
fn session_send_title_truncates_a_300_character_input_to_200() {
    let title = "x".repeat(300);
    let sanitized = sanitize_session_send_title(&title).unwrap();
    assert_eq!(sanitized.chars().count(), 200);
    assert_eq!(sanitized, "x".repeat(200));
}

#[test]
fn session_send_title_truncates_at_a_multibyte_character_boundary() {
    let title = format!("{}🙂🚀", "x".repeat(199));
    let sanitized = sanitize_session_send_title(&title).unwrap();
    assert_eq!(sanitized, format!("{}🙂", "x".repeat(199)));
    assert_eq!(sanitized.chars().count(), 200);
}

#[test]
fn session_send_title_omits_blank_after_sanitization() {
    assert_eq!(sanitize_session_send_title(" \u{0000}\t \n "), None);
    let request = send_request(
        "s",
        "send",
        json!({
            "prompt": "continue",
            "title": " \u{0000}\t \n ",
            "model": {"provider": "openai", "model": "gpt-6.1-sol"}
        }),
        SendToolMode::Empty,
    )
    .unwrap();
    assert!(request.get("title").is_none());
}

#[test]
fn mason_worker_send_uses_the_work_item_title_or_task_description() {
    let task = ManagerTaskRecord {
        agent: Some("mason".to_string()),
        description: Some("Summarize the task".to_string()),
        ..Default::default()
    };
    assert_eq!(
        mason_send_title(&task, Some("Repair the session boundary")),
        Some("Repair the session boundary")
    );
    assert_eq!(mason_send_title(&task, None), Some("Summarize the task"));

    let mut state = LlmRunnerRunState::default();
    let first_payload = json!({
        "prompt": "implement the work",
        "model": {"provider": "openai", "model": "gpt-6.1-sol"},
        "work_class": "mason",
        "conversation_key": "mason-session",
        SESSION_SEND_FRAME_KEY: true
    });
    let first = prepare_task_worker_send_with_title(
        &task,
        Some("Repair the session boundary"),
        "mason-session",
        "first",
        first_payload,
        SendDelivery::Queue,
        &mut state,
    )
    .unwrap();
    assert_eq!(first["title"], "Repair the session boundary");

    let fallback = prepare_task_worker_send_with_title(
        &task,
        None,
        "mason-fallback-session",
        "fallback",
        json!({
            "prompt": "implement the work",
            "model": {"provider": "openai", "model": "gpt-6.1-sol"},
            "work_class": "mason"
        }),
        SendDelivery::Queue,
        &mut LlmRunnerRunState::default(),
    )
    .unwrap();
    assert_eq!(fallback["title"], "Summarize the task");

    let follow_up = prepare_task_worker_send_with_title(
        &task,
        Some("A later item title"),
        "mason-session",
        "follow-up",
        json!({"prompt": "continue"}),
        SendDelivery::Queue,
        &mut state,
    )
    .unwrap();
    assert_eq!(follow_up["title"], "Repair the session boundary");
}

/// The task model a worker launched on an explicit-only provider stores: the
/// routing identity plus routing's launch target, whose `auth` is the credential
/// pin of the paid API key (here labelled `work`, so `apikey:anthropic:work`).
fn pinned_platform_task_model(account: Option<&str>) -> Value {
    let mut auth = json!({"method": "apikey"});
    if let Some(account) = account {
        auth["account"] = json!(account);
    }
    json!({
        "providerID": "anthropic-platform",
        "modelID": "claude-opus-4-1",
        "runner": {"provider": "anthropic", "model": "claude-opus-4-1", "auth": auth},
    })
}

/// Every send that can start a Broca run must carry the platform key's pin,
/// account label included: Broca does not inherit a per-send `auth` into later
/// runs, so one path that drops it puts that run on the Claude subscriptions.
#[test]
fn every_run_starting_send_of_a_pinned_platform_worker_carries_the_full_pin() {
    for account in [None, Some("work")] {
        let model = pinned_platform_task_model(account);
        let expected = model["runner"]["auth"].clone();
        let check = |label: &str, request: &Value| {
            assert_eq!(
                request["auth"], expected,
                "{label} ({account:?}) lost its pin: {request}"
            );
            assert_eq!(
                request["model"],
                json!({"provider": "anthropic", "model": "claude-opus-4-1"}),
                "{label}: the pin never rides inside Broca's model object"
            );
        };

        // First send of a framed worker session.
        let mut state = LlmRunnerRunState::default();
        let first = prepare_recorded_worker_send(
            "ses_platform",
            "initial",
            json!({"prompt": "start", "model": model, SESSION_SEND_FRAME_KEY: true}),
            SendDelivery::Queue,
            &mut state,
        )
        .unwrap();
        check("first send", &first);

        // Nudges and wakes after the run ended: framed later sends.
        for prompt in ["nudge", "wake", "finalize reminder"] {
            let later = prepare_recorded_worker_send(
                "ses_platform",
                prompt,
                json!({"prompt": prompt, "model": model}),
                SendDelivery::Queue,
                &mut state,
            )
            .unwrap();
            check(prompt, &later);
        }

        // Revival after a core restart: the durable run state round-trips.
        let mut revived: LlmRunnerRunState =
            serde_json::from_str(&serde_json::to_string(&state).unwrap()).unwrap();
        let revival = prepare_recorded_worker_send(
            "ses_platform",
            "revival",
            json!({"prompt": "continue", "model": model}),
            SendDelivery::Queue,
            &mut revived,
        )
        .unwrap();
        check("revival", &revival);

        // Context-overflow takeover and other interrupting admissions.
        let takeover = prepare_recorded_worker_send(
            "ses_platform",
            "takeover",
            json!({"prompt": "take over", "model": model}),
            SendDelivery::Interrupt,
            &mut revived,
        )
        .unwrap();
        check("overflow takeover", &takeover);

        // A steer may start a run in an idle session, and Broca refuses one whose
        // pin disagrees with the run it joins.
        let steer = prepare_recorded_worker_send(
            "ses_platform",
            "steer",
            json!({"prompt": "also this", "model": model}),
            SendDelivery::Steer,
            &mut revived,
        )
        .unwrap();
        assert_eq!(
            steer["auth"], expected,
            "joining steer ({account:?}) lost its pin: {steer}"
        );

        // A legacy session that never captured a frame.
        let mut legacy = LlmRunnerRunState::default();
        let unframed = prepare_recorded_worker_send(
            "ses_legacy",
            "resume",
            json!({"prompt": "continue", "model": model}),
            SendDelivery::Queue,
            &mut legacy,
        )
        .unwrap();
        check("unframed send", &unframed);

        // Auth-pause recovery rebuilds from the recorded WIRE model, whose pin is
        // in the request's `auth` rather than its model.
        let wire_model = takeover["model"].clone();
        let mut recovering = revived.clone();
        recovering.session_send_frame = None;
        let recovery = prepare_recorded_worker_send(
            "ses_platform",
            "auth-recovery",
            auth_recovery_payload(&revived, wire_model),
            SendDelivery::Interrupt,
            &mut recovering,
        )
        .unwrap();
        check("auth-pause recovery", &recovery);

        // Panel seats and consult rounds put routing's launch target itself in
        // `model`; the frozen form is replayed verbatim by `send_frozen`.
        let seat_model = model["runner"].clone();
        let frozen: Value = serde_json::from_str(
            &build_send_payload(
                "ses_seat",
                "seat-1",
                json!({"prompt": "review", "model": seat_model}),
                json!([]),
            )
            .unwrap(),
        )
        .unwrap();
        check("panel seat (frozen)", &frozen);
        let seat_later = inherited_send_request(
            "ses_seat",
            "seat-2",
            json!({"prompt": "conclude", "model": seat_model}),
        )
        .unwrap();
        check("panel seat later round", &seat_later);
    }

    // An ordinary subscription worker sends no pin at all.
    let mut state = LlmRunnerRunState::default();
    let plain = prepare_recorded_worker_send("ses_plain", "initial",
        json!({"prompt": "start", "model": {"providerID": "anthropic", "modelID": "claude-opus-4-1"}}),
        SendDelivery::Queue, &mut state).unwrap();
    assert!(plain.get("auth").is_none(), "{plain}");
}

#[test]
fn broca_steer_auth_refusal_golden_maps_to_a_named_refusal() {
    use sha2::{Digest, Sha256};
    // broca d4b1b720 (broca-wire tests/golden/steer_settings_refused.auth.json),
    // generated through Broca's real serve path.
    let bytes = include_bytes!(
        "../../../../prefrontal-core-module/tests/fixtures/steer_settings_refused.auth.json"
    );
    assert_eq!(
        format!("{:x}", Sha256::digest(bytes)),
        "187d7c600b0df20b63ef5aa8939623d2522ee6381882dc8ad79d2294054d4f6f"
    );
    let body: subc_protocol::ErrorBody = serde_json::from_slice(bytes).unwrap();
    assert_eq!(
        send_refusal_reason(&body),
        "steer_auth_refused: joining steer cannot change the active run's frozen auth"
    );
    let error = mapped_module_error(OP_SESSION_SEND, body);
    let LlmRunnerConsumerError::Module { code, detail, .. } = &error else {
        panic!("expected typed module refusal, got {error:?}");
    };
    assert_eq!(code, "invalid_params");
    assert_eq!(detail.as_ref().unwrap()["field"], "auth");
    // Resending the same request would carry the same mismatched pin and be refused
    // again, so the send fails at once instead of retrying.
    assert!(is_permanent_send_refusal(&error));
    // Any other `invalid_params` refusal (here a bad title) keeps the generic reason.
    let other: subc_protocol::ErrorBody = serde_json::from_value(
        json!({"code": "invalid_params", "message": "bad title", "detail": {"field": "title"}}),
    )
    .unwrap();
    assert_eq!(send_refusal_reason(&other), "invalid_params: bad title");
}

/// A joining steer carries exactly the pin of the run it joins: after a revival
/// moved the session to another key, the new run's pin; for a run whose
/// admitting send is not recorded, none (it inherits); for a session that never
/// pinned a credential, none, because Broca refuses a pin sent to such a run.
#[test]
fn joining_steers_carry_the_pin_of_the_run_they_join_and_never_invent_one() {
    let recorded = |send_id: &str, auth: Option<Value>| {
        let mut request = json!({"prompt": "go", "send_id": send_id});
        if let Some(auth) = auth {
            request["auth"] = auth;
        }
        RecordedSend {
            send_id: send_id.into(),
            request: request.into(),
            project_root: None,
            scope: None,
        }
    };
    let old_key = json!({"method": "apikey"});
    let new_key = json!({"method": "apikey", "account": "work"});

    let mut state = LlmRunnerRunState::default();
    state
        .run_sends
        .insert("run-1".into(), recorded("first", Some(old_key.clone())));
    state
        .run_sends
        .insert("run-2".into(), recorded("revival", Some(new_key.clone())));
    // A later queued send on the old key must not leak into the active run's steer.
    state.last_send = Some(recorded("queued", Some(old_key.clone())));
    state.active_run_id = Some("run-2".into());
    let steer = prepare_recorded_worker_send(
        "ses_pool",
        "steer-1",
        json!({"prompt": "also"}),
        SendDelivery::Steer,
        &mut state.clone(),
    )
    .unwrap();
    assert_eq!(steer["auth"], new_key, "{steer}");

    // The active run's admitting send is unknown: no pin, so the steer inherits.
    state.active_run_id = Some("run-unrecorded".into());
    let inherit = prepare_recorded_worker_send(
        "ses_pool",
        "steer-2",
        json!({"prompt": "also"}),
        SendDelivery::Steer,
        &mut state.clone(),
    )
    .unwrap();
    assert!(inherit.get("auth").is_none(), "{inherit}");

    // An idle pool session: the steer starts a run, on the latest admission's key.
    state.active_run_id = None;
    let idle = prepare_recorded_worker_send(
        "ses_pool",
        "steer-3",
        json!({"prompt": "also"}),
        SendDelivery::Steer,
        &mut state.clone(),
    )
    .unwrap();
    assert_eq!(idle["auth"], old_key, "{idle}");

    // A subscription session never pinned a credential and never sends one.
    let mut plain = LlmRunnerRunState::default();
    plain
        .run_sends
        .insert("run-1".into(), recorded("first", None));
    plain.last_send = Some(recorded("first", None));
    plain.active_run_id = Some("run-1".into());
    let steer = prepare_recorded_worker_send(
        "ses_plain",
        "steer-4",
        json!({"prompt": "also"}),
        SendDelivery::Steer,
        &mut plain.clone(),
    )
    .unwrap();
    assert!(steer.get("auth").is_none(), "{steer}");
    plain.active_run_id = None;
    let steer = prepare_recorded_worker_send(
        "ses_plain",
        "steer-5",
        json!({"prompt": "also"}),
        SendDelivery::Steer,
        &mut plain,
    )
    .unwrap();
    assert!(steer.get("auth").is_none(), "{steer}");
}

#[test]
fn the_key_a_run_was_pinned_to_is_read_from_its_admitting_send() {
    let mut state = LlmRunnerRunState::default();
    let send = |auth: Value| RecordedSend {
        send_id: "s".into(),
        request: json!({"model": {"provider": "anthropic", "model": "m"}, "auth": auth}).into(),
        project_root: None,
        scope: None,
    };
    state.run_sends.insert(
        "run-1".into(),
        send(json!({"method": "apikey", "account": "work"})),
    );
    state.last_send = Some(send(json!({"method": "apikey"})));
    assert_eq!(
        pinned_credential_for_run(&state, Some("run-1")).as_deref(),
        Some("apikey:anthropic:work")
    );
    assert_eq!(
        pinned_credential_for_run(&state, None).as_deref(),
        Some("apikey:anthropic")
    );
}

#[test]
fn a_pool_launch_target_without_apikey_auth_is_never_sent() {
    let target = json!({"provider": "anthropic", "model": "m", "pool": "anthropic-platform"});
    for model in [
        target.clone(),
        json!({"providerID": "anthropic-platform", "modelID": "m", "runner": target}),
    ] {
        let payload = json!({"prompt": "go", "model": model});
        let error = inherited_send_request("ses", "send", payload).unwrap_err();
        assert!(
            error.to_string().contains("but its send names none"),
            "{error}"
        );
    }
}

#[test]
fn a_pool_launch_target_with_an_inadmissible_pin_is_never_sent() {
    for auth in [
        json!({"method":"oauth","account":"login"}),
        json!({"method":"apikey","account":" "}),
    ] {
        let payload = json!({"prompt":"go", "model":{"provider":"anthropic-platform", "model":"claude-opus-5-5",
            "runner":{"provider":"anthropic", "model":"claude-opus-5-5", "pool":"anthropic-platform", "auth":auth}}});
        let error = inherited_send_request("ses", "send", payload).unwrap_err();
        assert!(
            error
                .to_string()
                .contains("anthropic-platform carries no admissible apikey pin"),
            "{error}"
        );
    }
}

#[test]
fn a_malformed_routing_runner_is_not_replaced_with_an_unpinned_target() {
    let payload = json!({"prompt":"go", "model":{"provider":"anthropic-platform", "model":"claude-opus-5-5",
        "runner":{"provider":"anthropic", "model":"claude-opus-5-5", "auth":{"account":"paid"}}}});
    let error = inherited_send_request("ses", "send", payload).unwrap_err();
    assert!(
        error.to_string().contains("invalid routing runner"),
        "{error}"
    );
}

#[tokio::test]
async fn frozen_panel_successor_projects_runner_auth_at_the_send_boundary() {
    let transport = Arc::new(CapturingAbortTransport::default());
    let consumer = consumer_with_capturing_abort_transport(transport.clone());
    let runner = json!({"provider":"anthropic", "model":"claude-opus-5-5", "variant":"high",
        "auth":{"method":"apikey", "account":"panel-paid"},
        "pool":"anthropic-platform", "pool_session":"consult#seat0"});
    for (index, model) in [
        runner.clone(),
        json!({"provider":"anthropic-platform", "model":"claude-opus-5-5", "runner":runner}),
    ]
    .into_iter()
    .enumerate()
    {
        let session = format!("consult-panel-{index}");
        let frozen = json!({"send_id":format!("send-panel-{index}"), "prompt":"verdict",
            "model":model, "auth":{"method":"subscription"}, "tools":[]})
        .to_string();
        consumer
            .send_frozen(Path::new("/work/repo"), &session, &frozen)
            .await
            .unwrap();
        let calls = transport.take_calls();
        let sends: Vec<_> = calls
            .iter()
            .filter(|call| call.method == OP_SESSION_SEND)
            .collect();
        assert_eq!(sends.len(), 1);
        assert_eq!(
            sends[0].params["model"],
            json!({"provider":"anthropic", "model":"claude-opus-5-5", "variant":"high"})
        );
        assert_eq!(
            sends[0].params["auth"],
            json!({"method":"apikey", "account":"panel-paid"})
        );
    }
}

/// The first synthetic platform key (`apikey:anthropic:example`): every send
/// built from its launch target pins the label, never a bare `{method}` that
/// Broca would read as the unlabelled `apikey:anthropic` credential.
#[test]
fn a_labelled_platform_key_always_sends_its_account() {
    let model = json!({"providerID": "anthropic-platform", "modelID": "claude-opus-4-1",
        "runner": {"provider": "anthropic", "model": "claude-opus-4-1",
                   "auth": {"method": "apikey", "account": "example"},
                   "pool": "anthropic-platform", "pool_session": "bg_first_key"}});
    let mut state = LlmRunnerRunState::default();
    for (send_id, delivery) in [
        ("first", SendDelivery::Queue),
        ("revival", SendDelivery::Queue),
        ("takeover", SendDelivery::Interrupt),
    ] {
        let request = prepare_recorded_worker_send(
            "ses_first_key",
            send_id,
            json!({"prompt": "work", "model": model}),
            delivery,
            &mut state,
        )
        .unwrap();
        assert_eq!(
            request["auth"],
            json!({"method": "apikey", "account": "example"}),
            "{send_id}: {request}"
        );
    }
    assert_eq!(
        pinned_credential_for_run(&state, None).as_deref(),
        Some("apikey:anthropic:example"),
        "the wall falls back to the full labelled id"
    );
}

#[tokio::test(start_paused = true)]
async fn llm_oneshot_runtime_cancellation_during_send_surfaces_retract_owner_mismatch() {
    let transport = Arc::new(OneShotOwnerMismatchTransport::new(
        OneShotOwnerMismatchScenario::CancelDuringSend,
    ));
    let runtime = one_shot_runtime_with_transport(transport.clone());

    let outcome = runtime
        .llm_oneshot(oneshot_params(), transport.read_started.notified())
        .await;

    assert_oneshot_owner_mismatch(outcome);
    let calls = transport.calls();
    assert!(
        calls.ends_with(&[
            OP_SESSION_SEND.into(),
            "session.send_status".into(),
            OP_SESSION_RETRACT.into()
        ]),
        "{calls:?}"
    );
    assert!(!calls.contains(&OP_RUN_CANCEL.to_string()), "{calls:?}");
}

#[tokio::test]
async fn llm_oneshot_runtime_cancellation_of_active_run_ignores_cancel_refusals() {
    for scenario in [
        OneShotOwnerMismatchScenario::CancelActiveRun,
        OneShotOwnerMismatchScenario::CancelActiveRunNotActive,
    ] {
        let transport = Arc::new(OneShotOwnerMismatchTransport::new(scenario));
        let runtime = one_shot_runtime_with_transport(transport.clone());
        let read_started = Arc::clone(&transport.read_started);

        let outcome = runtime
            .llm_oneshot(oneshot_params(), async move {
                read_started.notified().await;
            })
            .await;

        assert!(matches!(
            outcome,
            crate::llm_runner_consumer::oneshot::LlmOneshotOutcome::Cancelled
        ));
        // The reply does not wait for cleanup; wait until the scripted cancel
        // has arrived before inspecting the detached attempt.
        transport.read_started.notified().await;
        let calls = transport.calls();
        assert_eq!(
            calls
                .iter()
                .filter(|method| method.as_str() == OP_RUN_CANCEL)
                .count(),
            1,
            "{calls:?}"
        );
        assert!(
            !calls.contains(&OP_SESSION_RETRACT.to_string()),
            "{calls:?}"
        );
    }
}

#[tokio::test(start_paused = true)]
async fn llm_oneshot_awaits_active_run_past_former_default_cap() {
    let transport = Arc::new(
        crate::runtime_tests::runner::llm_runner_consumer_ephemeral_route::RecordingRoutes::waiting(
        ),
    );
    let runtime = transport.runtime();
    let params = crate::llm_runner_consumer::oneshot::LlmOneshotParams::parse(&json!({
        "prompt": "wait for the runner", "model": {"provider":"xai", "model":"grok-test"},
    }))
    .unwrap();
    let mut run = Box::pin(runtime.llm_oneshot(params, std::future::pending::<()>()));
    tokio::select! {
        _ = transport.reading.notified() => {},
        _ = &mut run => panic!("the runner reported an active run"),
    }
    tokio::select! {
        _ = tokio::time::sleep(Duration::from_secs(6 * 60)) => {},
        _ = &mut run => panic!("the runner is active; the old cap does not end its run"),
    }
    assert!(!transport
        .requests
        .lock()
        .unwrap()
        .iter()
        .any(|request| request["method"] == OP_RUN_CANCEL));
    drop(run);
    transport.cancelling.notified().await;
    transport.drained().await;
    let requests = transport.requests.lock().unwrap();
    let cancels: Vec<_> = requests
        .iter()
        .filter(|request| request["method"] == OP_RUN_CANCEL)
        .collect();
    assert_eq!(cancels.len(), 1, "{requests:?}");
    assert_eq!(cancels[0]["params"]["run_id"], "run-routes");
}

#[tokio::test(start_paused = true)]
async fn llm_oneshot_ends_when_status_read_says_runner_is_gone() {
    let transport =
        crate::runtime_tests::worker_outage_tests::DrainingRunner::gone(Some(OP_RUN_STATUS));
    let runtime = one_shot_runtime_with_transport(transport.clone());
    let outcome = runtime
        .llm_oneshot(oneshot_params(), std::future::pending::<()>())
        .await;
    assert!(
        matches!(outcome, crate::llm_runner_consumer::oneshot::LlmOneshotOutcome::Emit(ref value)
        if value["error"]["code"] == "target_unavailable"),
        "{outcome:?}"
    );
    assert_eq!(*transport.refused.lock().unwrap(), [OP_RUN_STATUS]);
}

#[tokio::test]
async fn llm_oneshot_runtime_caller_cancellation_does_not_wait_for_cancel() {
    let transport =
        Arc::new(crate::runtime_tests::runner::llm_runner_consumer_ephemeral_route::RecordingRoutes::waiting_with_hanging_cancel());
    let runtime = transport.runtime();

    let outcome = tokio::time::timeout(
        Duration::from_secs(1),
        runtime.llm_oneshot(oneshot_params(), transport.reading.notified()),
    )
    .await
    .expect("a stuck run.cancel must not delay caller cancellation");

    assert!(matches!(
        outcome,
        crate::llm_runner_consumer::oneshot::LlmOneshotOutcome::Cancelled
    ));
    tokio::time::timeout(Duration::from_secs(2), transport.cancelling.notified())
        .await
        .expect("caller cancellation must cancel the admitted run");
    let requests = transport.requests.lock().unwrap();
    let cancels = requests
        .iter()
        .filter(|request| request["method"] == OP_RUN_CANCEL)
        .collect::<Vec<_>>();
    assert_eq!(cancels.len(), 1, "{requests:?}");
    assert_eq!(cancels[0]["params"]["run_id"], "run-routes");
}

#[tokio::test]
async fn llm_oneshot_runtime_completed_run_is_not_cancelled() {
    let transport = Arc::new(
        crate::runtime_tests::runner::llm_runner_consumer_ephemeral_route::RecordingRoutes::default(
        ),
    );
    *transport.reply.lock().unwrap() = "answer".into();
    let runtime = transport.runtime();

    let outcome = runtime
        .llm_oneshot(oneshot_params(), std::future::pending::<()>())
        .await;

    assert!(matches!(
        outcome,
        crate::llm_runner_consumer::oneshot::LlmOneshotOutcome::Emit(ref value)
            if value["text"] == "answer"
    ));
    assert!(!transport
        .requests
        .lock()
        .unwrap()
        .iter()
        .any(|request| request["method"] == OP_RUN_CANCEL));
}

#[tokio::test]
async fn llm_oneshot_runtime_unstarted_refusal_is_not_cancelled() {
    let transport = Arc::new(crate::runtime_tests::runner::llm_runner_consumer_ephemeral_route::RecordingRoutes::refusing_send());
    let runtime = transport.runtime();

    let outcome = runtime
        .llm_oneshot(oneshot_params(), std::future::pending::<()>())
        .await;

    assert!(matches!(
        outcome,
        crate::llm_runner_consumer::oneshot::LlmOneshotOutcome::Emit(ref value)
            if value["error"].is_object()
    ));
    let requests = transport.requests.lock().unwrap();
    assert!(!requests
        .iter()
        .any(|request| request["method"] == OP_RUN_CANCEL));
    assert!(!requests
        .iter()
        .any(|request| request["method"] == OP_SESSION_RETRACT));
}

#[tokio::test(start_paused = true)]
async fn llm_oneshot_runtime_account_refusal_cleanup_surfaces_retract_owner_mismatch() {
    let transport = Arc::new(OneShotOwnerMismatchTransport::new(
        OneShotOwnerMismatchScenario::InitialAccountRefusal,
    ));
    let runtime = one_shot_runtime_with_transport(transport.clone());

    let outcome = runtime
        .llm_oneshot(oneshot_params(), std::future::pending::<()>())
        .await;

    assert_oneshot_owner_mismatch(outcome);
    let calls = transport.calls();
    assert!(
        calls.ends_with(&["session.send_status".into(), OP_SESSION_RETRACT.into()]),
        "{calls:?}"
    );
    assert!(!calls.contains(&OP_RUN_CANCEL.to_string()), "{calls:?}");
}

#[tokio::test(start_paused = true)]
async fn llm_oneshot_runtime_reprobe_refusal_cleanup_surfaces_retract_owner_mismatch() {
    let transport = Arc::new(OneShotOwnerMismatchTransport::new(
        OneShotOwnerMismatchScenario::ReprobeAccountRefusal,
    ));
    let runtime = one_shot_runtime_with_transport(transport.clone());

    let outcome = runtime
        .llm_oneshot(oneshot_params(), std::future::pending::<()>())
        .await;

    assert_oneshot_owner_mismatch(outcome);
    assert_eq!(
        transport
            .send_calls
            .load(std::sync::atomic::Ordering::SeqCst),
        2
    );
    let calls = transport.calls();
    assert!(
        calls.ends_with(&["session.send_status".into(), OP_SESSION_RETRACT.into()]),
        "{calls:?}"
    );
    assert_eq!(
        calls
            .iter()
            .filter(|method| method.as_str() == OP_SESSION_RETRACT)
            .count(),
        1
    );
    assert!(!calls.contains(&OP_RUN_CANCEL.to_string()), "{calls:?}");
}

/// A Broca that runs one one-shot and counts every transcript and status read.
#[derive(Default)]
struct RunEventWaitTransport {
    reads: std::sync::atomic::AtomicUsize,
    statuses: std::sync::atomic::AtomicUsize,
    ended: std::sync::atomic::AtomicBool,
    bind: std::sync::Mutex<Option<BindIdentity>>,
    sent: tokio::sync::Notify,
}

impl RawCallTransport for RunEventWaitTransport {
    fn call<'a>(
        &'a self,
        _target: RouteTarget,
        bind: BindIdentity,
        body: Vec<u8>,
        _options: CallOptions,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<Vec<u8>, CallError>> + Send + 'a>>
    {
        use std::sync::atomic::Ordering::SeqCst;
        Box::pin(async move {
            let request: Value = serde_json::from_slice(&body).expect("valid raw call body");
            let ended = self.ended.load(SeqCst);
            match request["method"].as_str().expect("method") {
                "role.describe" => {
                    let description: Value =
                        serde_json::from_slice(BROCA_ROLE_DESCRIBE_0_3_214).unwrap();
                    Ok(serde_json::to_vec(&json!({"result": description})).unwrap())
                }
                OP_SESSION_SEND => {
                    *self.bind.lock().unwrap() = Some(bind);
                    self.sent.notify_one();
                    Ok(br#"{"result":{"state":"active","run_id":"run-1"}}"#.to_vec())
                }
                OP_SESSION_READ => {
                    self.reads.fetch_add(1, SeqCst);
                    Ok(serde_json::to_vec(&json!({"result": if ended {
                        json!({"history_version":1,"incarnation":"record-test","messages": [{"ordinal": 1, "mid":"m1", "message": {"role": "assistant",
                            "content": [{"type": "text", "text": "the answer"}]}}],
                            "lineage_state": {"state": "completed"}})
                    } else {
                        json!({"history_version":1,"incarnation":"record-test","messages": [], "lineage_state": {"state": "active"}})
                    }}))
                    .unwrap())
                }
                OP_RUN_STATUS => {
                    self.statuses.fetch_add(1, SeqCst);
                    Ok(serde_json::to_vec(&json!({"result": {"run_id": "run-1",
                        "state": if ended { "completed" } else { "running" }}}))
                    .unwrap())
                }
                other => panic!("unexpected fake Broca call {other}"),
            }
        })
    }
}

#[tokio::test(start_paused = true)]
async fn llm_oneshot_waits_on_run_ended_with_no_transcript_reads_in_between() {
    use crate::bus::broca_run_events::{RunEventKind, RunEventNotice};
    use std::sync::atomic::Ordering::SeqCst;
    let transport = Arc::new(RunEventWaitTransport::default());
    let runtime = one_shot_runtime_with_transport(transport.clone());
    let events = &runtime.core_ctx.broca_run_events;
    events.attached();
    let call = tokio::spawn({
        let runtime = Arc::clone(&runtime);
        async move {
            runtime
                .llm_oneshot(oneshot_params(), std::future::pending::<()>())
                .await
        }
    });
    transport.sent.notified().await;
    let bind = transport.bind.lock().unwrap().clone().unwrap();
    let session_ref = crate::session_ref::broca(&bind.harness, &bind.session);
    let event = |kind, seq| RunEventNotice {
        kind,
        run_id: "run-1".into(),
        session_ref: session_ref.clone(),
        epoch: "lineage-1".into(),
        seq,
        event_key: format!("{seq:064x}"),
    };
    assert!(events.apply(&event(RunEventKind::Started, 1)));
    // Five minutes of a working run: two-second polling would have read ~150 times.
    // A lost end event must not hide the answer, so the waiter still probes the
    // run's status every 30 s, but a probe of a working run reads no transcript.
    tokio::time::sleep(Duration::from_secs(300)).await;
    assert_eq!(
        transport.reads.load(SeqCst),
        0,
        "no transcript read while waiting"
    );
    let probes = transport.statuses.load(SeqCst);
    assert!(
        probes <= 10,
        "at most one status probe per 30 s while waiting, got {probes}"
    );
    transport.ended.store(true, SeqCst);
    assert!(events.apply(&event(RunEventKind::Ended, 9)));
    let crate::llm_runner_consumer::oneshot::LlmOneshotOutcome::Emit(value) = call.await.unwrap()
    else {
        panic!("the one-shot was not cancelled")
    };
    assert_eq!(value["text"], "the answer", "{value}");
    // Woken, the call reads its run's status (terminal) and then one page, which
    // postdates that status and so holds the answer.
    assert_eq!(
        transport.reads.load(SeqCst),
        1,
        "one page read after the terminal status"
    );
    assert_eq!(
        transport.statuses.load(SeqCst),
        probes + 1,
        "one terminal run.status read"
    );
}

/// With run events flowing, a one-shot is one send, then one `run.status` and one
/// `session.read` once its run ends, even though its own run's events land well
/// after the three-second grace: other sessions' events show the publisher is live,
/// so the call waits for its events instead of polling every two seconds.
#[tokio::test(start_paused = true)]
async fn llm_oneshot_with_late_run_events_is_one_send_one_status_one_read() {
    let broca = crate::runtime_tests::runner::llm_runner_consumer_ephemeral_route::EventBroca::new(
        Duration::from_secs(8),
        Duration::from_secs(20),
        "the answer",
    );
    let runtime = broca.runtime();
    let start = tokio::time::Instant::now();
    let crate::llm_runner_consumer::oneshot::LlmOneshotOutcome::Emit(value) = runtime
        .llm_oneshot(oneshot_params(), std::future::pending::<()>())
        .await
    else {
        panic!("the one-shot was not cancelled")
    };
    assert_eq!(value["text"], "the answer", "{value}");
    // The run ends 28 s after the send; the call answers then, on the run.ended
    // event, not at a later backstop poll.
    assert_eq!(start.elapsed(), Duration::from_secs(28));
    assert_eq!(
        (
            broca.count(OP_SESSION_SEND),
            broca.count(OP_RUN_STATUS),
            broca.count(OP_SESSION_READ),
        ),
        (1, 1, 1),
        "sends, statuses, reads"
    );
    assert_eq!(
        runtime.core_ctx.broca_run_events.health()["silent_fallback_calls"],
        0
    );
}

#[tokio::test(start_paused = true)]
async fn llm_oneshot_with_no_run_event_falls_back_to_the_status_poll() {
    use std::sync::atomic::Ordering::SeqCst;
    let transport = Arc::new(RunEventWaitTransport::default());
    let runtime = one_shot_runtime_with_transport(transport.clone());
    // Attached, but Broca's publisher is silent: no event ever arrives.
    runtime.core_ctx.broca_run_events.attached();
    let start = tokio::time::Instant::now();
    let call = tokio::spawn({
        let runtime = Arc::clone(&runtime);
        async move {
            runtime
                .llm_oneshot(oneshot_params(), std::future::pending::<()>())
                .await
        }
    });
    transport.sent.notified().await;
    tokio::time::sleep(Duration::from_secs(10)).await;
    assert!(
        transport.statuses.load(SeqCst) >= 3,
        "the call polls after the grace"
    );
    transport.ended.store(true, SeqCst);
    let crate::llm_runner_consumer::oneshot::LlmOneshotOutcome::Emit(value) = call.await.unwrap()
    else {
        panic!("the one-shot was not cancelled")
    };
    assert_eq!(value["text"], "the answer", "{value}");
    assert!(
        start.elapsed() < Duration::from_secs(13),
        "{:?}",
        start.elapsed()
    );
}

#[tokio::test(start_paused = true)]
async fn llm_oneshot_runtime_reprobe_cancellation_surfaces_retract_owner_mismatch() {
    let transport = Arc::new(OneShotOwnerMismatchTransport::new(
        OneShotOwnerMismatchScenario::CancelDuringReprobe,
    ));
    let runtime = one_shot_runtime_with_transport(transport.clone());
    let reprobe_started = transport.read_started.clone();
    let outcome = runtime
        .llm_oneshot(
            oneshot_params(),
            async move { reprobe_started.notified().await },
        )
        .await;
    assert_oneshot_owner_mismatch(outcome);
    assert_eq!(
        transport
            .send_calls
            .load(std::sync::atomic::Ordering::SeqCst),
        2
    );
    let calls = transport.calls();
    assert!(
        calls.ends_with(&["session.send_status".into(), OP_SESSION_RETRACT.into()]),
        "{calls:?}"
    );
    assert_eq!(
        calls
            .iter()
            .filter(|method| method.as_str() == OP_SESSION_RETRACT)
            .count(),
        1
    );
    assert!(!calls.contains(&OP_RUN_CANCEL.to_string()), "{calls:?}");
}

pub(super) fn oneshot_params() -> crate::llm_runner_consumer::oneshot::LlmOneshotParams {
    crate::llm_runner_consumer::oneshot::LlmOneshotParams {
        prompt: "test owner refusal cleanup".to_string(),
        comment_review_prefix: None,
        provider: "xai".to_string(),
        model: "grok-test".to_string(),
        variant: None,
        workload: None,
        directory: None,
    }
}

fn assert_oneshot_owner_mismatch(outcome: crate::llm_runner_consumer::oneshot::LlmOneshotOutcome) {
    let crate::llm_runner_consumer::oneshot::LlmOneshotOutcome::Emit(value) = outcome else {
        panic!("a Broca owner mismatch must not become a cancelled one-shot")
    };
    assert_eq!(value["error"]["code"], "scope_owner_mismatch");
    let message = value["error"]["message"].as_str().unwrap();
    assert!(
        message.contains("reserved:broca-e2e-other-carrier"),
        "{message}"
    );
    assert!(
        message.contains(prefrontal_core::module_name!("reserved:", "")),
        "{message}"
    );
}

#[tokio::test]
async fn owner_pause_omits_boundary_cancel_without_advertised_support() {
    for describe in [
        json!({}),
        json!({"run_cancel":{"at":["now"]}}),
        json!({"other":{"at":["step_boundary"]}}),
    ] {
        let transport = std::sync::Arc::new(CapturingAbortTransport::default());
        *transport.describe.lock().unwrap() = describe;
        let consumer = consumer_with_capturing_abort_transport(transport.clone());
        consumer
            .request_safe_stop(Path::new("/work/repo"), "pause-session", "run-1")
            .await
            .unwrap();
        let calls = transport.take_calls();
        assert_eq!(
            calls
                .iter()
                .map(|call| call.method.as_str())
                .collect::<Vec<_>>(),
            ["role.describe", OP_RUN_CANCEL]
        );
        assert_eq!(calls[1].params, json!({"run_id":"run-1"}));
    }
}

#[tokio::test]
async fn owner_pause_requests_boundary_cancel_when_advertised() {
    for describe in [
        json!({"run_cancel":{"at":["now","step_boundary"]}}),
        json!({"run_cancel":{"at":["step_boundary"]}}),
    ] {
        let transport = std::sync::Arc::new(CapturingAbortTransport::default());
        *transport.describe.lock().unwrap() = describe;
        let consumer = consumer_with_capturing_abort_transport(transport.clone());
        consumer
            .request_safe_stop(Path::new("/work/repo"), "pause-session", "run-1")
            .await
            .unwrap();
        let calls = transport.take_calls();
        assert_eq!(
            calls[1].params,
            json!({"run_id":"run-1","at":"step_boundary"})
        );
    }
}

#[test]
fn broca_0_3_206_and_0_3_214_role_describes_advertise_step_boundary_cancel() {
    let broca_0_3_206: Value = serde_json::from_slice(BROCA_ROLE_DESCRIBE_0_3_206)
        .expect("Broca 0.3.206 role.describe golden is valid JSON");
    let broca_0_3_214: Value = serde_json::from_slice(BROCA_ROLE_DESCRIBE_0_3_214)
        .expect("Broca 0.3.214 role.describe golden is valid JSON");

    assert!(describe_advertises_step_boundary_cancel(&broca_0_3_206));
    assert!(describe_advertises_step_boundary_cancel(&broca_0_3_214));
}

#[test]
fn broca_0_3_214_role_describe_golden_is_pinned_and_every_relied_on_group_still_reads() {
    use sha2::{Digest, Sha256};
    // Pin the exact producer bytes so a hand edit to the copy fails here.
    assert_eq!(
        format!("{:x}", Sha256::digest(BROCA_ROLE_DESCRIBE_0_3_214)),
        "c70f69130228f30d9f18dc7c39b007dd4c8bbc52c92ee5090ff5aebe311cd7e6"
    );
    assert!(!BROCA_ROLE_DESCRIBE_0_3_214.ends_with(b"\n"));
    let reply: Value = serde_json::from_slice(BROCA_ROLE_DESCRIBE_0_3_214).unwrap();

    // Each capability Core gates on reads from the published reply.
    let relied_on = |reply: &Value| {
        (
            crate::fetch_plan::admission::describe_advertises_plans(reply),
            crate::fetch_plan::admission::describe_advertises_optional_tools(reply),
            crate::llm_runner_consumer::send_delivery::describe_advertises_steer(reply),
            crate::llm_runner_consumer::send_delivery::single_use_retention_seconds(reply)
                .is_some(),
            crate::llm_runner_consumer::send_delivery::session_class_is_advertised(reply, "mason"),
            describe_advertises_step_boundary_cancel(reply),
            crate::structured_output::advertised(reply),
        )
    };
    assert_eq!(
        relied_on(&reply),
        (true, true, true, true, true, true, true)
    );
    assert_eq!(
        reply["max_bytes"],
        json!({"default": 3 * 1024 * 1024, "maximum": 3 * 1024 * 1024})
    );
    assert!(SESSION_READ_MAX_BYTES <= reply["max_bytes"]["maximum"].as_u64().unwrap());

    // This release adds a group Core does not use. It must not change any reading above.
    let groups = reply["capabilities"].as_array().unwrap();
    assert!(
        groups.contains(&json!("input_token_cap")),
        "golden lists input_token_cap"
    );
    let mut without_new_groups = reply.clone();
    without_new_groups["capabilities"]
        .as_array_mut()
        .unwrap()
        .retain(|group| group != "input_token_cap");
    assert_eq!(relied_on(&without_new_groups), relied_on(&reply));
    // Core now gates one-shot schemas on structured_output; dropping only that group turns
    // off that reading and no other.
    let mut without_structured_output = reply.clone();
    without_structured_output["capabilities"]
        .as_array_mut()
        .unwrap()
        .retain(|group| group != "structured_output");
    assert_eq!(
        relied_on(&without_structured_output),
        (true, true, true, true, true, true, false)
    );
}

#[tokio::test]
async fn broca_0_3_214_role_describe_with_structured_output_still_grants_boundary_cancel() {
    // Drive the production role.describe read: a reply listing the new
    // structured_output group is accepted and its run_cancel group still applies.
    let transport = std::sync::Arc::new(CapturingAbortTransport::default());
    *transport.describe.lock().unwrap() =
        serde_json::from_slice(BROCA_ROLE_DESCRIBE_0_3_214).unwrap();
    let consumer = consumer_with_capturing_abort_transport(transport.clone());
    let outcome = consumer
        .request_safe_stop(Path::new("/work/repo"), "pause-session", "run-1")
        .await
        .unwrap();
    assert_eq!(outcome, LlmRunnerCancelOutcome::Stopped);
    let calls = transport.take_calls();
    assert_eq!(
        calls
            .iter()
            .map(|call| call.method.as_str())
            .collect::<Vec<_>>(),
        ["role.describe", OP_RUN_CANCEL]
    );
    assert_eq!(
        calls[1].params,
        json!({"run_id":"run-1","at":"step_boundary"})
    );
}

#[test]
fn run_status_structured_output_goldens_decode_without_error() {
    use sha2::{Digest, Sha256};
    let goldens = [
        (
            "run_status.structured_output_submit.json",
            BROCA_RUN_STATUS_STRUCTURED_OUTPUT_SUBMIT,
        ),
        (
            "run_status.structured_output_failed.json",
            BROCA_RUN_STATUS_STRUCTURED_OUTPUT_FAILED,
        ),
    ];
    for (name, bytes) in goldens {
        // The bytes must match the digest SHA256SUMS records for this file.
        let pinned = BROCA_STRUCTURED_OUTPUT_SHA256SUMS
            .lines()
            .filter(|line| !line.starts_with('#'))
            .find_map(|line| line.strip_suffix(name)?.strip_suffix("  "))
            .unwrap_or_else(|| panic!("SHA256SUMS names {name}"));
        assert_eq!(format!("{:x}", Sha256::digest(bytes)), pinned, "{name}");

        // The production decoder reads the status of a run that carries structured output.
        let decoded = parse_envelope::<RunStatusEnvelope>(
            OP_RUN_STATUS,
            &[&br#"{"result":"#[..], bytes, &b"}"[..]].concat(),
        );
        let snapshot = status_snapshot_from_envelope(
            decoded.unwrap_or_else(|error| panic!("{name} must decode: {error:?}")),
        );
        assert_eq!(snapshot.state, Some(LlmRunnerLineageRunState::Completed));
        assert_eq!(snapshot.final_step_finish_reason.as_deref(), Some("stop"));
        assert_eq!(snapshot.undelivered_steers, Some(Vec::new()));
        assert_eq!(snapshot.usage, Some(json!({})));

        // The member becomes the run's enforcement report, and changes nothing else the
        // decoder reports.
        let golden: Value = serde_json::from_slice(bytes).unwrap();
        let member = &golden["structured_output"];
        assert!(member.is_object(), "{name}");
        assert_eq!(
            snapshot.structured_output,
            Some(crate::structured_output::RunReport {
                enforcement: member["enforcement"].as_str().unwrap().to_string(),
                reason: member["reason"].as_str().map(str::to_string),
                validation: member["validation"].as_str().unwrap().to_string(),
                mode: member["mode"].as_str().map(str::to_string),
                value: member.get("value").cloned(),
                skipped_siblings: member
                    .get("skipped_siblings")
                    .map(|skipped| { serde_json::from_value(skipped.clone()).unwrap() }),
                errors: member
                    .get("errors")
                    .map(|errors| serde_json::from_value(errors.clone()).unwrap()),
            }),
            "{name}"
        );
        let mut without = golden.clone();
        without.as_object_mut().unwrap().remove("structured_output");
        let mut expected = snapshot.clone();
        expected.structured_output = None;
        assert_eq!(decode_status(without), expected, "{name}");
        // A member that does not decode is dropped, never a failed status read.
        let mut malformed = golden.clone();
        malformed["structured_output"] = json!({"enforcement": 7});
        assert_eq!(decode_status(malformed), expected, "{name}");
    }
}

#[tokio::test]
async fn owner_pause_matches_broca_0_3_206_step_boundary_cancel_golden() {
    let transport = std::sync::Arc::new(CapturingAbortTransport::default());
    *transport.describe.lock().unwrap() =
        serde_json::from_slice(BROCA_ROLE_DESCRIBE_0_3_206).expect("valid Broca role.describe");
    // Broca's golden is the run.cancel result, not a request-side fixture.
    let mut cancel_reply = br#"{"result":"#.to_vec();
    cancel_reply.extend_from_slice(BROCA_RUN_CANCEL_STEP_BOUNDARY_0_3_206);
    cancel_reply.push(b'}');
    *transport.cancel_reply.lock().unwrap() = Some(cancel_reply);

    let consumer = consumer_with_capturing_abort_transport(transport.clone());
    let outcome = consumer
        .request_safe_stop(Path::new("/work/repo"), "pause-session", "run-1")
        .await
        .unwrap();

    assert_eq!(outcome, LlmRunnerCancelOutcome::Stopped);
    let calls = transport.take_calls();
    assert_eq!(
        calls
            .iter()
            .map(|call| call.method.as_str())
            .collect::<Vec<_>>(),
        ["role.describe", OP_RUN_CANCEL]
    );
    // The request shape follows llm-runner 0.2.2's run.cancel contract.
    assert_eq!(
        json!({"method": &calls[1].method, "params": &calls[1].params}),
        json!({
            "method": OP_RUN_CANCEL,
            "params": {"run_id":"run-1","at":"step_boundary"}
        })
    );
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
enum PermissionSteerReceipt {
    #[default]
    Admitted,
    Refused,
    Queued,
    WrongRun,
    Paused,
    PausedWithoutRun,
    PausedOnOtherRun,
    ThalamusPaused,
    RecoveredPaused,
    RecoveredActive,
    RecoveredFinished,
    RecoveredThalamusPaused,
}

impl PermissionSteerReceipt {
    fn recovered(self) -> bool {
        matches!(
            self,
            Self::RecoveredPaused
                | Self::RecoveredActive
                | Self::RecoveredFinished
                | Self::RecoveredThalamusPaused
        )
    }
}

#[derive(Default)]
struct PermissionParkedBroca {
    sends: std::sync::Mutex<Vec<Value>>,
    receipt_reads: std::sync::atomic::AtomicUsize,
    receipt: PermissionSteerReceipt,
    fresh_run_id: String,
    active: bool,
}

fn permission_restart_receipt(run_id: &str) -> Value {
    let captured = include_str!(
        "../../../../prefrontal-core-module/tests/fixtures/send_reply.paused_restart.json"
    );
    serde_json::from_str::<Value>(&captured.replace("@RUN_ID@", run_id)).unwrap()["result"].clone()
}

impl RawCallTransport for PermissionParkedBroca {
    fn call<'a>(
        &'a self,
        _target: RouteTarget,
        _bind: BindIdentity,
        body: Vec<u8>,
        _options: CallOptions,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<Vec<u8>, CallError>> + Send + 'a>>
    {
        Box::pin(async move {
            let call: Value = serde_json::from_slice(&body).unwrap();
            let result = match call["method"].as_str().unwrap() {
                "role.describe" => {
                    let mut describe: Value =
                        serde_json::from_slice(BROCA_ROLE_DESCRIBE_0_3_214).unwrap();
                    if self.receipt.recovered() {
                        describe["capabilities"]
                            .as_array_mut()
                            .unwrap()
                            .push(json!("send_status"));
                    }
                    describe
                }
                OP_RUN_STATUS if self.active => {
                    json!({"state":"active","run_id":"permission-parked-run"})
                }
                OP_RUN_STATUS => json!({"state":"idle"}),
                OP_SESSION_READ => {
                    json!({"history_version":1,"incarnation":"record-test","messages":[],"lineage_state":{}})
                }
                cortexkit_role_llm_runner::ops::SESSION_SEND_STATUS => {
                    assert_eq!(call["params"]["send_id"], "permission-new-turn");
                    self.receipt_reads
                        .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    match self.receipt {
                        PermissionSteerReceipt::RecoveredPaused => {
                            prefrontal_base::runner_restart_resume_samples::receiptless_send_reply()
                        }
                        PermissionSteerReceipt::RecoveredThalamusPaused => {
                            prefrontal_base::runner_restart_resume_samples::send_reply()
                        }
                        PermissionSteerReceipt::RecoveredActive => {
                            json!({"state":"active","run_id":self.fresh_run_id})
                        }
                        PermissionSteerReceipt::RecoveredFinished => {
                            json!({"state":"finished","run_id":self.fresh_run_id,"reason":"completed"})
                        }
                        other => panic!("unexpected permission follow-up status for {other:?}"),
                    }
                }
                OP_SESSION_SEND => {
                    self.sends.lock().unwrap().push(call["params"].clone());
                    if self.receipt == PermissionSteerReceipt::Refused {
                        return Err(CallError::NotSent("refused permission steer".into()));
                    }
                    let request = &call["params"];
                    if self.receipt == PermissionSteerReceipt::Queued || self.receipt.recovered() {
                        json!({"state":"pending","submission_id":"pending-permission-turn"})
                    } else if self.receipt == PermissionSteerReceipt::Paused {
                        prefrontal_base::runner_restart_resume_samples::receiptless_send_reply()
                    } else if self.receipt == PermissionSteerReceipt::ThalamusPaused {
                        prefrontal_base::runner_restart_resume_samples::send_reply()
                    } else if self.receipt == PermissionSteerReceipt::PausedWithoutRun {
                        json!({"state":"paused","pause_reason":"restart"})
                    } else if self.receipt == PermissionSteerReceipt::PausedOnOtherRun {
                        permission_restart_receipt("permission-parked-run")
                    } else if request["delivery"] == "steer"
                        || self.receipt == PermissionSteerReceipt::WrongRun
                    {
                        json!({"state":"active","run_id":"permission-parked-run"})
                    } else {
                        json!({"state":"active","run_id":self.fresh_run_id})
                    }
                }
                method => panic!("unexpected Broca call: {method}"),
            };
            Ok(serde_json::to_vec(&json!({"result":result})).unwrap())
        })
    }
}

#[tokio::test]
async fn broca_permission_parked_mason_steer_admits_a_new_turn_without_answering() {
    assert_permission_mason_prompt(
        false,
        &[
            PermissionSteerReceipt::Admitted,
            PermissionSteerReceipt::Refused,
            PermissionSteerReceipt::Queued,
            PermissionSteerReceipt::WrongRun,
        ],
    )
    .await;
}

#[tokio::test]
async fn broca_active_mason_with_open_permission_card_receives_an_in_run_steer() {
    assert_permission_mason_prompt(true, &[PermissionSteerReceipt::Admitted]).await;
}

#[tokio::test]
async fn broca_permission_follow_up_admits_only_a_named_restart_pause_for_its_own_run() {
    assert_permission_mason_prompt(
        false,
        &[
            PermissionSteerReceipt::Paused,
            PermissionSteerReceipt::PausedWithoutRun,
            PermissionSteerReceipt::PausedOnOtherRun,
        ],
    )
    .await;
}

#[tokio::test]
async fn broca_permission_follow_up_recovers_paused_active_and_finished_without_resending() {
    assert_permission_mason_prompt(
        false,
        &[
            PermissionSteerReceipt::RecoveredPaused,
            PermissionSteerReceipt::RecoveredActive,
            PermissionSteerReceipt::RecoveredFinished,
        ],
    )
    .await;
}

#[tokio::test]
async fn thalamus_restart_receipt_admits_permission_follow_up_without_resending() {
    assert_permission_mason_prompt(
        false,
        &[
            PermissionSteerReceipt::ThalamusPaused,
            PermissionSteerReceipt::RecoveredThalamusPaused,
        ],
    )
    .await;
}

async fn assert_permission_mason_prompt(active: bool, receipts: &[PermissionSteerReceipt]) {
    use prefrontal_core::ask::store::AskStore;
    use prefrontal_core::ask::types::RecordAskInput;
    use prefrontal_core::effects::store::EffectStore;
    use prefrontal_core::manager::task_record::RecordTaskInput;

    for &receipt in receipts {
        let scratch = prefrontal_test_support::ScratchDir::new("permission-parked-steer");
        let directory = scratch.path().to_path_buf();
        let descriptor = prefrontal_core_store::dev_descriptor(
            "permission-parked-steer",
            directory.join("store.db").to_string_lossy(),
        );
        let store = Arc::new(
            prefrontal_core_store::open_migrated_for_tests(&descriptor)
                .unwrap()
                .with_test_scratch(scratch),
        );
        let model = json!({"providerID":"openai","modelID":"gpt-5","variant":"high"});
        let run_state = LlmRunnerRunState {
            active_run_id: Some("permission-parked-run".into()),
            latest_run_id: Some("permission-parked-run".into()),
            session_send_frame: Some(SessionSendFrame::capture(&json!({
                "model":model,"work_class":"mason","stop_when":[{"type":"loop_finished"}]
            }))),
            plan: Some(crate::fetch_plan::admission::PlanRecord {
                identity: "loaded-plan".into(),
                composition_digest: "composition".into(),
                send_id: "initial-permission-mason".into(),
                baseline: Some(json!({})),
                granted_capabilities: vec![],
            }),
            ..Default::default()
        };
        store
            .record_task(
                &RecordTaskInput {
                    background_task_id: "bg_permission_mason".into(),
                    parent_session_id: Some("ses_permission_head".into()),
                    parent_directory: Some(directory.to_string_lossy().into_owned()),
                    agent: Some("mason".into()),
                    description: Some("Permission-parked mason".into()),
                    task_state: Some("running".into()),
                    status_snapshot: "running".into(),
                    owner_provider_id: Some(
                        prefrontal_core::manager::substrate::BROCA_SUBSTRATE_OWNER.into(),
                    ),
                    substrate: Some("broca".into()),
                    model_json: Some(model.to_string()),
                    ..Default::default()
                },
                1,
            )
            .unwrap();
        store
            .set_task_substrate_run_json(
                "bg_permission_mason",
                Some(&serde_json::to_string(&run_state).unwrap()),
                1,
            )
            .unwrap();
        let task = store.get_task("bg_permission_mason").unwrap().unwrap();
        store
            .set_task_session(
                "bg_permission_mason",
                "ses_permission_mason",
                task.row_version,
                2,
            )
            .unwrap();
        let ask: RecordAskInput = serde_json::from_value(json!({
            "requestID":"acc_permission_mason","recipientKind":"parent_session",
            "askerSessionID":"ses_permission_mason","taskID":"bg_permission_mason",
            "parentSessionID":"ses_permission_head","question":"glob returned access_pending",
            "blocking":true,"askedAt":3
        }))
        .unwrap();
        store
            .record_tool_permission_notice(
                "acc_permission_mason",
                "head_ask",
                "{}",
                Some(&ask),
                Some("permission-parked-run"),
                &[],
                3,
            )
            .unwrap();
        let before = AskStore::get(store.as_ref(), "acc_permission_mason")
            .unwrap()
            .unwrap();
        let fresh_run_id = match receipt {
            PermissionSteerReceipt::Paused | PermissionSteerReceipt::RecoveredPaused => {
                prefrontal_base::runner_restart_resume_samples::BROCA_RUN_ID.into()
            }
            PermissionSteerReceipt::ThalamusPaused
            | PermissionSteerReceipt::RecoveredThalamusPaused => {
                prefrontal_base::runner_restart_resume_samples::RUN_ID.into()
            }
            _ => deterministic_run_id_for_send(
                Some(&directory),
                "ses_permission_mason",
                "permission-new-turn",
            ),
        };
        let wire = Arc::new(PermissionParkedBroca {
            receipt,
            fresh_run_id: fresh_run_id.clone(),
            active,
            ..Default::default()
        });
        let rt = Arc::new(crate::manager_runtime::ManagerRuntime::new_for_tests(
            store.clone(),
            directory.join("conn.json"),
            directory.join("store.db"),
            directory,
        ));
        let consumer = Arc::new(consumer_with_raw_call_transport(wire.clone()));
        rt.work.set_llm_runner_consumer_for_test(consumer.clone());
        let text = "Skip the refused glob and continue using files in your worktree.";
        let reply = rt
            .dispatch(
                "manager.prompt",
                json!({
                    "backgroundTaskId":"bg_permission_mason", "prompt":text,
                    "steerOnly":true, "idempotencyKey":"permission-new-turn",
                }),
            )
            .await
            .unwrap();
        let sends = wire.sends.lock().unwrap().clone();
        assert_eq!(
            sends.len(),
            1,
            "awaiting-parent swallowed the steer: {reply}"
        );
        assert_eq!(sends[0]["prompt"], text);
        if active {
            assert_eq!(
                sends[0]["delivery"], "steer",
                "a live run must receive the instruction before it ends"
            );
            for key in ["model", "variant", "plan", "work_class", "stop_when"] {
                assert!(
                    sends[0].get(key).is_none(),
                    "joining steer must not readmit {key}"
                );
            }
            assert_eq!(reply["delivery"], "accepted_into_run", "{reply}");
            assert_eq!(reply["runId"], "permission-parked-run", "{reply}");
            let after = AskStore::get(store.as_ref(), "acc_permission_mason")
                .unwrap()
                .unwrap();
            assert!(after.blocking && after.answered_at.is_none() && after.canceled_at.is_none());
            assert_eq!(after.answer, before.answer);
            let intent = store.get_intent("permission-new-turn").unwrap().unwrap();
            assert_eq!(
                intent.status,
                prefrontal_core::effects::types::EffectStatus::WaitingOnRun
            );
            assert!(
                parse_run_state(&store.get_task("bg_permission_mason").unwrap().unwrap())
                    .permission_steer_admissions
                    .is_empty()
            );
            return;
        }
        assert_ne!(
            sends[0]["delivery"], "steer",
            "a parked run cannot consume a joining steer"
        );
        assert_eq!(
            sends[0]["model"]["model"], "gpt-5",
            "next-turn admission needs settings"
        );
        assert_eq!(sends[0]["work_class"], "mason");
        assert_eq!(sends[0]["stop_when"], json!([{"type":"loop_finished"}]));
        if receipt.recovered() {
            use crate::effect_dispatch::EffectExecutor;
            use prefrontal_core::effects::types::{EffectStatus, IntentOutcome};

            let task = store.get_task("bg_permission_mason").unwrap().unwrap();
            let executor = LlmRunnerEffectExecutor::new(
                Arc::new(consumer_with_raw_call_transport(wire.clone())),
                store.clone(),
                PathBuf::from(task.parent_directory.as_ref().unwrap()),
                Default::default(),
            );
            let intent = store.get_intent("permission-new-turn").unwrap().unwrap();
            assert_ne!(intent.status, EffectStatus::Completed);
            assert!(
                AskStore::get(store.as_ref(), "acc_permission_mason")
                    .unwrap()
                    .unwrap()
                    .blocking
            );
            if matches!(
                receipt,
                PermissionSteerReceipt::RecoveredPaused
                    | PermissionSteerReceipt::RecoveredThalamusPaused
            ) {
                executor
                    .follow_queued_sends("ses_permission_mason")
                    .await
                    .unwrap();
            } else {
                // Older core recorded a paused run but left the permission send pending.
                let mut state = parse_run_state(&task);
                state.record_send_reply(
                    "permission-new-turn",
                    crate::llm_runner_consumer::send_delivery::SendDelivery::Queue,
                    LlmRunnerSendResponse::Paused {
                        run_id: fresh_run_id.clone(),
                        pause_reason: "restart".into(),
                    },
                );
                executor
                    .update_run_state("bg_permission_mason", state)
                    .unwrap();
                let (outcome, _) = executor
                    .execute_effect(
                        "permission-new-turn",
                        "prompt_session",
                        serde_json::from_str(&intent.payload_json).unwrap(),
                        Some("in_process"),
                    )
                    .await
                    .unwrap();
                let DispatchOutcome::Result { result_json } = outcome else {
                    panic!("the original send already owns {fresh_run_id}: {outcome:?}");
                };
                store
                    .resolve_reconciled_intent(
                        "permission-new-turn",
                        &IntentOutcome::Completed { result_json },
                        now_ms(),
                    )
                    .unwrap();
            }
            assert_eq!(
                wire.receipt_reads
                    .load(std::sync::atomic::Ordering::Relaxed),
                1
            );
        }
        let after = AskStore::get(store.as_ref(), "acc_permission_mason")
            .unwrap()
            .unwrap();
        assert_eq!(after.answered_at, before.answered_at);
        assert_eq!(after.canceled_at, before.canceled_at);
        assert_eq!(after.answer, before.answer);
        assert_eq!(after.parent_session_id, before.parent_session_id);
        if !matches!(
            receipt,
            PermissionSteerReceipt::Admitted
                | PermissionSteerReceipt::Paused
                | PermissionSteerReceipt::ThalamusPaused
        ) && !receipt.recovered()
        {
            if receipt == PermissionSteerReceipt::Refused {
                assert_eq!(reply["ok"], false, "{reply}");
            }
            assert!(
                after.blocking,
                "an unacknowledged send must not unpark the worker"
            );
            assert!(store
                .resumed_tool_permission_steer("bg_permission_mason")
                .unwrap()
                .is_none());
            let state = parse_run_state(&store.get_task("bg_permission_mason").unwrap().unwrap());
            assert!(state.permission_steer_admissions.is_empty(), "{receipt:?}");
            assert_eq!(
                state.current_run_id(),
                Some("permission-parked-run"),
                "{receipt:?}"
            );
            assert!(
                !state.run_sends.contains_key("permission-parked-run"),
                "{receipt:?}"
            );
        } else {
            if !receipt.recovered() {
                assert_eq!(reply["ok"], true, "{reply}");
            }
            assert!(
                !after.blocking,
                "the admitted turn must no longer be held by awaiting-parent"
            );
            assert!(
                AskStore::get_active_for_task(store.as_ref(), "bg_permission_mason")
                    .unwrap()
                    .is_none()
            );
            let intent = store.get_intent("permission-new-turn").unwrap().unwrap();
            assert_eq!(
                intent.status,
                prefrontal_core::effects::types::EffectStatus::Completed,
                "{receipt:?}"
            );
            assert_eq!(
                store
                    .resumed_tool_permission_steer("bg_permission_mason")
                    .unwrap(),
                Some(("acc_permission_mason".into(), text.into()))
            );
            let fresh = store.get_task("bg_permission_mason").unwrap().unwrap();
            let state = parse_run_state(&fresh);
            assert_eq!(state.latest_run_id.as_deref(), Some(fresh_run_id.as_str()));
            assert!(!state.pending_steers.contains_key("permission-new-turn"));
            assert!(!state
                .queued_send_ids
                .iter()
                .any(|id| id == "permission-new-turn"));
            // A crash can lose effect settlement after recording Broca's acknowledgment
            // of this new run. Retrying must reuse that receipt, not infer that the
            // instruction reached the model from the previous run's status.
            use crate::effect_dispatch::EffectExecutor;
            let executor = LlmRunnerEffectExecutor::new(
                consumer,
                store.clone(),
                PathBuf::from(&fresh.parent_directory.unwrap()),
                Default::default(),
            );
            let (outcome, _) = executor
                .execute_effect(
                    "permission-new-turn",
                    "prompt_session",
                    serde_json::from_str(&intent.payload_json).unwrap(),
                    Some("in_process"),
                )
                .await
                .unwrap();
            let DispatchOutcome::Result { result_json } = outcome else {
                panic!("{outcome:?}")
            };
            assert_eq!(
                serde_json::from_str::<Value>(&result_json).unwrap(),
                json!({"tool_permission_steer_admitted":true,"run_id":fresh_run_id})
            );
            assert_eq!(
                wire.sends.lock().unwrap().len(),
                1,
                "receipt replay must not resend"
            );
        }
    }
}

/// A Broca that answers one tool-free one-shot: the send starts `run-so`, the read shows
/// `reply` as the final assistant text, and `run.status` reports the run completed with
/// `structured_output` set to `report` when given. Every `session.send` params is captured.
struct StructuredOneshotTransport {
    describe: Value,
    reply: String,
    report: Option<Value>,
    sends: std::sync::Mutex<Vec<Value>>,
}

/// A Broca whose every `session.read` is refused with `refusal`, a wire error body
/// (`{"code", "message", "detail"}`) exactly as Broca sends it.
pub(crate) fn session_read_refusing_consumer_for_test(refusal: Value) -> Arc<LlmRunnerConsumer> {
    struct RefusingReadTransport(Value);
    impl RawCallTransport for RefusingReadTransport {
        fn call<'a>(
            &'a self,
            _target: RouteTarget,
            _bind: BindIdentity,
            body: Vec<u8>,
            _options: CallOptions,
        ) -> std::pin::Pin<
            Box<dyn std::future::Future<Output = Result<Vec<u8>, CallError>> + Send + 'a>,
        > {
            Box::pin(async move {
                let request: Value = serde_json::from_slice(&body).unwrap();
                if request["method"] == "role.describe" {
                    return Ok(crate::test_support::runner::NO_DISPLAY_FACTS_DESCRIBE.to_vec());
                }
                assert_eq!(request["method"], OP_SESSION_READ, "unexpected Broca call");
                let body: subc_protocol::ErrorBody =
                    serde_json::from_value(self.0.clone()).unwrap();
                Err(CallError::Module(body))
            })
        }
    }
    Arc::new(consumer_with_raw_call_transport(Arc::new(
        RefusingReadTransport(refusal),
    )))
}

impl StructuredOneshotTransport {
    fn new(describe: &[u8], reply: &str, report: Option<Value>) -> Self {
        Self {
            describe: serde_json::from_slice(describe).unwrap(),
            reply: reply.to_string(),
            report,
            sends: std::sync::Mutex::new(Vec::new()),
        }
    }

    fn sends(&self) -> Vec<Value> {
        self.sends.lock().unwrap().clone()
    }
}

impl RawCallTransport for StructuredOneshotTransport {
    fn call<'a>(
        &'a self,
        _target: RouteTarget,
        _bind: BindIdentity,
        body: Vec<u8>,
        _options: CallOptions,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<Vec<u8>, CallError>> + Send + 'a>>
    {
        Box::pin(async move {
            let request: Value = serde_json::from_slice(&body).expect("valid raw call body");
            let result = match request["method"].as_str().expect("method") {
                "role.describe" => self.describe.clone(),
                "session.baseline" => json!({"state":"ready","baseline":{}}),
                OP_SESSION_SEND => {
                    self.sends.lock().unwrap().push(request["params"].clone());
                    json!({"state": "active", "run_id": "run-so"})
                }
                OP_SESSION_READ => json!({
                    "history_version":1,"incarnation":"record-test",
                    "messages": [{"ordinal": 1, "mid":"m1", "message": {"role": "assistant", "content": [
                        {"type": "text", "text": self.reply}
                    ]}, "created_at_ms": 1}],
                    "lineage_state": {"state": "completed", "last_run_id": "run-so"}
                }),
                OP_RUN_STATUS => {
                    let mut status = json!({"run_id": "run-so", "state": "completed",
                        "final_step_finish_reason": "stop", "undelivered_steers": []});
                    if let Some(report) = &self.report {
                        status["structured_output"] = report.clone();
                    }
                    status
                }
                other => panic!("unexpected fake Broca call {other}"),
            };
            Ok(serde_json::to_vec(&json!({ "result": result })).unwrap())
        })
    }
}

#[test]
fn contract_send_member_matches_the_llm_runner_final_text_send_vector() {
    use cortexkit_role_llm_runner::send::SendRequest;
    let vectors: Value = serde_json::from_slice(LLM_RUNNER_STRUCTURED_OUTPUT_SEND_VECTORS).unwrap();
    let case = vectors["accept"]
        .as_array()
        .unwrap()
        .iter()
        .find(|case| case["name"] == "final_text without tools")
        .expect("the vector file carries the tool-free final_text case");
    // A contract with the vector's name and schema, sent through core's one-shot builder.
    fn vector_schema() -> Value {
        let vectors: Value =
            serde_json::from_slice(LLM_RUNNER_STRUCTURED_OUTPUT_SEND_VECTORS).unwrap();
        vectors["accept"][0]["params"]["structured_output"]["schema"].clone()
    }
    let contract = crate::structured_output::OneshotContract::new(
        "vector",
        "historian_result",
        vector_schema,
        |_| true,
    );
    assert_eq!(vectors["accept"][0]["name"], case["name"]);
    let mut payload = json!({"prompt": "start", "model": {"provider": "openai", "model": "m"}});
    payload[crate::structured_output::SEND_FIELD] = contract.send_member();
    let request = send_request("oneshot-vector", "s1", payload, SendToolMode::Empty).unwrap();
    let expected = &case["params"][crate::structured_output::SEND_FIELD];
    assert_eq!(
        serde_json::to_string(&request[crate::structured_output::SEND_FIELD]).unwrap(),
        serde_json::to_string(expected).unwrap()
    );
    // The schema bytes the runner freezes on the run match the vector's JCS bytes.
    let typed: SendRequest = serde_json::from_value(json!({
        "prompt": "start", "send_id": "s1",
        "structured_output": request[crate::structured_output::SEND_FIELD].clone(),
    }))
    .unwrap();
    let typed = typed.structured_output().unwrap().unwrap();
    assert_eq!(
        typed.schema_jcs().unwrap(),
        case["schema_jcs"].as_str().unwrap().as_bytes()
    );
    assert_eq!(
        typed.effective_name(),
        case["effective_name"].as_str().unwrap()
    );
    typed
        .check::<&str>(case["advertised"].as_bool().unwrap(), &[])
        .unwrap();
}

/// The frozen send of a consult or seat attempt, as the shared attempt builder writes it:
/// the request, optionally with `contract` attached.
fn frozen_contract_send(
    contract: Option<&crate::structured_output::OneshotContract>,
    tools: Value,
) -> String {
    let mut payload: Value = serde_json::from_str(
        &build_send_payload(
            "consult-ct_pin-fanout-0-slot0",
            "send-ct_pin",
            json!({"prompt": "ROUND 0", "system": "ROLE",
                    "model": {"providerID": "openai", "modelID": "gpt-test"}}),
            tools,
        )
        .unwrap(),
    )
    .unwrap();
    payload["conversation_key"] = json!("consult:ct_pin:abc:fanout");
    if let Some(contract) = contract {
        crate::structured_output::attach_to_send(contract, &mut payload).unwrap();
    }
    payload.to_string()
}

/// Send `frozen` through `send_frozen` to a Broca describing itself with `describe` and
/// return the params it received.
async fn sent_frozen(describe: &[u8], frozen: &str) -> Value {
    let transport = Arc::new(StructuredOneshotTransport::new(describe, "", None));
    let consumer = consumer_with_raw_call_transport(transport.clone());
    consumer
        .send_frozen(
            Path::new("/work/repo"),
            "consult-ct_pin-fanout-0-slot0",
            frozen,
        )
        .await
        .unwrap();
    let sends = transport.sends();
    assert_eq!(sends.len(), 1);
    sends[0].clone()
}

#[tokio::test]
async fn legacy_frozen_consult_send_has_no_step_or_model_limit_on_the_wire() {
    let mut frozen: Value = serde_json::from_str(&frozen_contract_send(None, json!([]))).unwrap();
    frozen["stop_when"] = json!([{"type": "step_count", "n": 6}]);
    frozen["budget"] = json!({"finalize_at_tool_calls": 4, "finalize_text": "wrap up"});
    frozen["generation"] = json!({"max_output_tokens": 20_000});
    frozen["context_limit"] = json!(128_000);
    let sent = sent_frozen(BROCA_ROLE_DESCRIBE_0_3_206, &frozen.to_string()).await;
    assert!(sent.get("stop_when").is_none(), "{sent}");
    assert!(sent.get("budget").is_none(), "{sent}");
    assert!(sent.get("generation").is_none(), "{sent}");
    assert!(sent.get("context_limit").is_none(), "{sent}");
}

#[tokio::test]
async fn panel_member_submit_tool_is_negotiated_before_the_first_send() {
    let contract = crate::consult::reply_contracts::ATHENA_PANEL_MEMBER_CONTRACT;
    let frozen = frozen_contract_send(Some(&contract), json!([]));
    let plain = sent_frozen(BROCA_ROLE_DESCRIBE_0_3_206, &frozen).await;
    assert!(plain.get(crate::structured_output::SEND_FIELD).is_none());
    assert!(plain["tools"].as_array().unwrap().is_empty());
    let offered = sent_frozen(BROCA_ROLE_DESCRIBE_0_3_214, &frozen).await;
    assert_eq!(
        offered[crate::structured_output::SEND_FIELD],
        contract.send_member()
    );
    assert_eq!(
        offered[crate::structured_output::SEND_FIELD]["mode"],
        "submit_tool"
    );
    assert!(offered
        .get(crate::structured_output::FROZEN_CONTRACT_KEY)
        .is_none());
    let mut without_contract = offered;
    without_contract
        .as_object_mut()
        .unwrap()
        .remove(crate::structured_output::SEND_FIELD);
    assert_eq!(without_contract, plain);
}

#[tokio::test]
async fn attempt_contracts_on_a_broca_without_the_group_send_todays_request() {
    // Broca 0.3.206 does not list structured_output: every consult, seat and planner
    // contract's frozen send must reach it byte for byte as the same send without the
    // contract, or that runner would refuse it.
    for contract in crate::consult::reply_contracts::ALL {
        let tools = if contract.id == "spec.aggregator" {
            json!([{"name": "emit_section", "description": "d", "input_schema": {"type": "object"}}])
        } else {
            json!([])
        };
        let plain = sent_frozen(
            BROCA_ROLE_DESCRIBE_0_3_206,
            &frozen_contract_send(None, tools.clone()),
        )
        .await;
        let gated = sent_frozen(
            BROCA_ROLE_DESCRIBE_0_3_206,
            &frozen_contract_send(Some(&contract), tools.clone()),
        )
        .await;
        assert_eq!(
            serde_json::to_string(&gated).unwrap(),
            serde_json::to_string(&plain).unwrap(),
            "{}: a Broca without the group gets today's request",
            contract.id
        );
        // A Broca that lists the group gets the member, never core's own record of it.
        let advertised = sent_frozen(
            BROCA_ROLE_DESCRIBE_0_3_214,
            &frozen_contract_send(Some(&contract), tools),
        )
        .await;
        assert_eq!(
            advertised[crate::structured_output::SEND_FIELD],
            contract.send_member(),
            "{}",
            contract.id
        );
        assert!(
            advertised
                .get(crate::structured_output::FROZEN_CONTRACT_KEY)
                .is_none(),
            "{}: core's contract record never reaches Broca",
            contract.id
        );
        let mut without_member = advertised.clone();
        without_member
            .as_object_mut()
            .unwrap()
            .remove(crate::structured_output::SEND_FIELD);
        assert_eq!(without_member, plain, "{}", contract.id);
    }
}

#[tokio::test]
async fn mason_capability_absent_launch_is_unchanged_and_continuations_keep_contract() {
    let legacy = include_str!(
        "../../../../prefrontal-core-module/tests/fixtures/broca-mason-launch-legacy.json"
    )
    .trim()
    .replace(
        prefrontal_core::LEGACY_MODULE_ID,
        prefrontal_core::MODULE_ID,
    );
    let legacy = if cfg!(windows) {
        // This legacy send carries the Sidekick declaration without digests.
        // Keep the byte pin and change only its three absolute-root patterns.
        let root = r#""root":{"minLength":1,"pattern":"^/","type":"string"}"#;
        let pattern =
            serde_json::to_string(r"^(?:[A-Za-z]:[/\\]|[/\\]{2}[^/\\]+[/\\][^/\\]+)").unwrap();
        assert_eq!(legacy.matches(root).count(), 3);
        legacy.replace(root, &root.replace(r#""^/""#, &pattern))
    } else {
        legacy
    };
    let mut state = LlmRunnerRunState::default();
    let first = prepare_recorded_worker_send(
        "seat",
        "initial",
        json!({
            "prompt": "implement", "system": "MASON ROLE", "tools": [],
            "model": {"provider": "anthropic", "model": "claude-test"},
            "stop_when": [{"type": "loop_finished"}], "work_class": "mason",
            "conversation_key": "seat", SESSION_SEND_FRAME_KEY: true,
        }),
        SendDelivery::Queue,
        &mut state,
    )
    .unwrap();
    let absent = sent_frozen(BROCA_ROLE_DESCRIBE_0_3_206, &first.to_string()).await;
    let recorded = serde_json::to_string(&absent).unwrap();
    if std::env::var_os("UPDATE_BROCA_MASON_LAUNCH_FIXTURE").is_some() {
        assert!(!cfg!(windows), "the file pins the non-Windows send");
        // Re-record the actual capability-absent send when shared tool declarations change.
        std::fs::write(
            Path::new(env!("CARGO_MANIFEST_DIR"))
                .join("../prefrontal-core-module/tests/fixtures/broca-mason-launch-legacy.json"),
            format!("{recorded}\n"),
        )
        .unwrap();
        return;
    }
    assert_eq!(recorded, legacy);
    for tier in [None, Some("standard".to_owned())] {
        let mut state = LlmRunnerRunState {
            service_tier_chosen: tier,
            ..Default::default()
        };
        let mut request = first.clone();
        service_tier::apply(
            &ManagerTaskRecord::default(),
            &mut state,
            &mut request,
            Some(&json!({"capabilities":["service_tier"]})),
            true,
        );
        let sent = sent_frozen(BROCA_ROLE_DESCRIBE_0_3_206, &request.to_string()).await;
        assert_eq!(serde_json::to_string(&sent).unwrap(), legacy);
    }
    let offered = sent_frozen(BROCA_ROLE_DESCRIBE_0_3_214, &first.to_string()).await;
    assert_eq!(
        offered[crate::structured_output::SEND_FIELD],
        crate::finalization_contract::MASON_RESULT_CONTRACT.send_member()
    );
    let mut stripped = offered.clone();
    stripped
        .as_object_mut()
        .unwrap()
        .remove(crate::structured_output::SEND_FIELD);
    let mut advertised_legacy = absent;
    advertised_legacy["session_class"] = json!("mason");
    assert_eq!(stripped, advertised_legacy);
    state.last_send.as_mut().unwrap().request = offered.clone().into();
    let task = ManagerTaskRecord {
        agent: Some("mason".into()),
        started_at: Some(1000),
        ..Default::default()
    };
    state.journal_mason_run_send(
        Path::new("/work/repo"),
        "seat",
        state.last_send.clone().unwrap(),
        &task,
    );
    let initial_run = "opaque-actual-launch-run".to_string();
    assert_eq!(state.mason_send_anchors.get("initial"), Some(&1000));
    assert!(!state.mason_run_anchors.contains_key(&initial_run));
    state.record_send_reply(
        "initial",
        SendDelivery::Queue,
        LlmRunnerSendResponse::Active {
            run_id: initial_run.clone(),
        },
    );
    assert_eq!(state.mason_run_anchors.get(&initial_run), Some(&1000));
    for (id, delivery) in [
        ("follow-up", SendDelivery::Queue),
        ("steer", SendDelivery::Steer),
    ] {
        let mut next = prepare_recorded_worker_send(
            "seat",
            id,
            json!({"parts":[{"type":"text","text":"continue"}]}),
            delivery,
            &mut state,
        )
        .unwrap();
        apply_mason_contract(Some(&state), &mut next, true);
        let next = sent_frozen(BROCA_ROLE_DESCRIBE_0_3_214, &next.to_string()).await;
        assert_eq!(
            next[crate::structured_output::SEND_FIELD],
            offered[crate::structured_output::SEND_FIELD]
        );
        assert!(next.get("tools").is_none());
        assert!(next.get("system").is_none());
    }
}

#[tokio::test]
async fn mason_steer_into_a_legacy_run_omits_structured_output_for_every_injection() {
    let mut state = LlmRunnerRunState::default();
    prepare_recorded_worker_send(
        "legacy-worker",
        "old-launch",
        json!({
            "prompt":"old core launch", "model":{"provider":"openai","model":"gpt-6-luna"},
            "work_class":"mason", SESSION_SEND_FRAME_KEY:true,
        }),
        SendDelivery::Queue,
        &mut state,
    )
    .unwrap();
    state.last_send.as_mut().unwrap().request = sent_frozen(
        BROCA_ROLE_DESCRIBE_0_3_206,
        &state.last_send.as_ref().unwrap().request.to_string(),
    )
    .await
    .into();
    state.active_run_id = Some("legacy-run".into());
    state.latest_run_id = Some("legacy-run".into());
    state
        .run_sends
        .insert("legacy-run".into(), state.last_send.clone().unwrap());
    assert!(state.run_sends["legacy-run"]
        .request
        .get(crate::structured_output::SEND_FIELD)
        .is_none());
    for injection in ["sidekick-answer", "ask-answer", "parent-prompt"] {
        let mut request = prepare_recorded_worker_send(
            "legacy-worker",
            injection,
            json!({"parts":[{"type":"text","text":injection}]}),
            SendDelivery::Steer,
            &mut state,
        )
        .unwrap();
        apply_mason_contract(Some(&state), &mut request, true);
        assert!(request.get(crate::structured_output::SEND_FIELD).is_none());
        let wire = sent_frozen(BROCA_ROLE_DESCRIBE_0_3_214, &request.to_string()).await;
        assert_eq!(wire["delivery"], "steer");
        assert!(wire.get(crate::structured_output::SEND_FIELD).is_none());
        let replay = sent_frozen(BROCA_ROLE_DESCRIBE_0_3_214, &request.to_string()).await;
        assert_eq!(replay, wire);
    }
}

/// Replay the captured runner schema metadata, loaded tool baseline and terminal run.status
/// values at the RPC boundary. The fixture contains declarations, not the worker's prompt.
pub(crate) fn mason_smoke_consumer_for_test(
    calls: Arc<std::sync::Mutex<Vec<Value>>>,
    read: Option<Value>,
) -> LlmRunnerConsumer {
    struct SmokeTransport {
        fixture: Value,
        calls: Arc<std::sync::Mutex<Vec<Value>>>,
        sends: std::sync::atomic::AtomicUsize,
        read: Option<Value>,
    }
    impl RawCallTransport for SmokeTransport {
        fn call<'a>(
            &'a self,
            _target: RouteTarget,
            _bind: BindIdentity,
            body: Vec<u8>,
            _options: CallOptions,
        ) -> std::pin::Pin<
            Box<dyn std::future::Future<Output = Result<Vec<u8>, CallError>> + Send + 'a>,
        > {
            Box::pin(async move {
                let request: Value = serde_json::from_slice(&body).unwrap();
                self.calls.lock().unwrap().push(request.clone());
                let runs = self.fixture["runs"].as_array().unwrap();
                let result = match request["method"].as_str().unwrap() {
                    "role.describe" => serde_json::from_slice(BROCA_ROLE_DESCRIBE_0_3_214).unwrap(),
                    OP_SESSION_SEND => {
                        let index = self.sends.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                        json!({"state":"active", "run_id": runs[index]["run_id"], "baseline": self.fixture["baseline"]})
                    }
                    OP_RUN_STATUS => {
                        if let Some(run) = request["params"]["run_id"].as_str() {
                            runs.iter()
                                .find(|row| row["run_id"] == run)
                                .expect("captured run status")["status"]
                                .clone()
                        } else {
                            let sent = self.sends.load(std::sync::atomic::Ordering::SeqCst);
                            json!({"state":"completed", "run_id": sent.checked_sub(1).map(|index| &runs[index]["run_id"])})
                        }
                    }
                    OP_SESSION_READ => self.read.clone().unwrap_or_else(
                        || json!({"history_version":1,"incarnation":"record-test","messages":[], "lineage_state":{"state":"completed"}}),
                    ),
                    OP_RUN_CANCEL => json!({"state":"not_active"}),
                    other => panic!("unexpected smoke replay method: {other}"),
                };
                Ok(serde_json::to_vec(&json!({"result": result})).unwrap())
            })
        }
    }
    consumer_with_raw_call_transport(Arc::new(SmokeTransport {
        fixture: serde_json::from_str(include_str!(
            "../../../../../test-vectors/broca-mason-submission-smoke-v1/sequence.json"
        ))
        .unwrap(),
        calls,
        sends: std::sync::atomic::AtomicUsize::new(0),
        read,
    }))
}

pub(crate) fn structured_output_sample_consumer_for_test(pair: Value) -> LlmRunnerConsumer {
    struct SampleTransport(Value);

    impl RawCallTransport for SampleTransport {
        fn call<'a>(
            &'a self,
            _target: RouteTarget,
            _bind: BindIdentity,
            body: Vec<u8>,
            _options: CallOptions,
        ) -> std::pin::Pin<
            Box<dyn std::future::Future<Output = Result<Vec<u8>, CallError>> + Send + 'a>,
        > {
            Box::pin(async move {
                let request: Value = serde_json::from_slice(&body).unwrap();
                let result = match request["method"].as_str().unwrap() {
                    "role.describe" => json!({}),
                    method => {
                        assert_eq!(request["params"]["run_id"], self.0["run_result"]["run_id"]);
                        match method {
                            OP_RUN_STATUS => self.0["run_status"].clone(),
                            OP_RUN_RESULT => self.0["run_result"].clone(),
                            other => panic!("unexpected structured-output sample RPC {other}"),
                        }
                    }
                };
                Ok(serde_json::to_vec(&json!({"result":result})).unwrap())
            })
        }
    }

    consumer_with_raw_call_transport(Arc::new(SampleTransport(pair)))
}

#[cfg(test)]
pub(crate) fn mason_restart_consumer_for_test(
    calls: Arc<std::sync::Mutex<Vec<Value>>>,
    unavailable: Arc<std::sync::atomic::AtomicBool>,
    read: Arc<std::sync::Mutex<Value>>,
) -> LlmRunnerConsumer {
    struct RestartTransport {
        calls: Arc<std::sync::Mutex<Vec<Value>>>,
        unavailable: Arc<std::sync::atomic::AtomicBool>,
        read: Arc<std::sync::Mutex<Value>>,
        status: Value,
    }
    impl RawCallTransport for RestartTransport {
        fn call<'a>(
            &'a self,
            _target: RouteTarget,
            _bind: BindIdentity,
            body: Vec<u8>,
            _options: CallOptions,
        ) -> std::pin::Pin<
            Box<dyn std::future::Future<Output = Result<Vec<u8>, CallError>> + Send + 'a>,
        > {
            Box::pin(async move {
                let request: Value = serde_json::from_slice(&body).unwrap();
                self.calls.lock().unwrap().push(request.clone());
                let result = match request["method"].as_str().unwrap() {
                    "role.describe" => serde_json::from_slice(BROCA_ROLE_DESCRIBE_0_3_214).unwrap(),
                    OP_RUN_STATUS => {
                        if self.unavailable.load(std::sync::atomic::Ordering::SeqCst) {
                            return Err(CallError::NotSent(
                                "captured terminal report temporarily unreadable".into(),
                            ));
                        }
                        self.status.clone()
                    }
                    OP_SESSION_READ => self.read.lock().unwrap().clone(),
                    OP_SESSION_SEND => {
                        json!({"state":"active", "run_id":"opaque-legacy-fallback-run"})
                    }
                    OP_RUN_CANCEL => json!({"state":"not_active"}),
                    other => panic!("unexpected restart recovery RPC {other}"),
                };
                Ok(serde_json::to_vec(&json!({"result":result})).unwrap())
            })
        }
    }
    let fixture: Value = serde_json::from_str(include_str!(
        "../../../../../test-vectors/broca-mason-restart-recovery-v1/terminal-without-report.json"
    ))
    .unwrap();
    consumer_with_raw_call_transport(Arc::new(RestartTransport {
        calls,
        unavailable,
        read,
        status: fixture["run_status"].clone(),
    }))
}

#[tokio::test]
async fn mason_legacy_recovery_run_omits_submit_contract_and_private_hint_on_wire() {
    let request = json!({
        "prompt":"emit the legacy declaration", "send_id":"fallback-new-run", "work_class":"mason",
        "core_legacy_mason_result":true,
        "structured_output":crate::finalization_contract::MASON_RESULT_CONTRACT.send_member(),
    });
    let wire = sent_frozen(BROCA_ROLE_DESCRIBE_0_3_214, &request.to_string()).await;
    assert!(wire.get("structured_output").is_none());
    assert!(wire.get("core_legacy_mason_result").is_none());
    assert_eq!(wire["work_class"], "mason");
}

#[test]
fn mason_opaque_pending_send_is_anchored_only_after_its_receipt_names_a_run() {
    let mut state = LlmRunnerRunState::default();
    let task = ManagerTaskRecord {
        background_task_id: "bg_opaque_mason".into(),
        agent: Some("mason".into()),
        time_created: 1000,
        ..Default::default()
    };
    let send_id = "initial-prompt-bg_opaque_mason";
    let request = prepare_recorded_worker_send("worker", send_id, json!({"prompt":"implement","model":{"provider":"openai","model":"gpt-test"},"work_class":"mason",SESSION_SEND_FRAME_KEY:true}), SendDelivery::Queue, &mut state).unwrap();
    let mut recorded = state.last_send.clone().unwrap();
    recorded.request = request.into();
    Arc::make_mut(&mut recorded.request)[crate::structured_output::SEND_FIELD] =
        crate::finalization_contract::MASON_RESULT_CONTRACT.send_member();
    state.last_send = Some(recorded.clone());
    state.journal_mason_run_send(Path::new("/work/repo"), "worker", recorded, &task);
    state.record_send_reply(
        send_id,
        SendDelivery::Queue,
        LlmRunnerSendResponse::Pending {
            submission_id: Some("opaque-submission-with-no-run-id".into()),
            send_awaits: None,
        },
    );
    assert_eq!(state.mason_send_anchors.get(send_id), Some(&1000));
    assert!(state.mason_run_anchors.is_empty());
    assert!(state.mason_initial_run_id.is_none());
    assert!(state.run_sends.is_empty());
    assert!(state.send_requests.contains_key(send_id));
    state.record_send_reply(
        send_id,
        SendDelivery::Queue,
        LlmRunnerSendResponse::Finished {
            run_id: "opaque-admitted-mason-run".into(),
            reason: "completed".into(),
        },
    );
    assert_eq!(
        state.mason_run_anchors.get("opaque-admitted-mason-run"),
        Some(&1000)
    );
    assert_eq!(
        state.mason_initial_run_id.as_deref(),
        Some("opaque-admitted-mason-run")
    );
    assert_eq!(
        state.run_sends["opaque-admitted-mason-run"].send_id,
        send_id
    );
    assert!(state.queued_send_ids.is_empty());
    assert!(state.queued_submission_ids.is_empty());
}

#[test]
fn mason_queued_run_event_uses_main_send_promotion_for_its_window() {
    let mut state = LlmRunnerRunState::default();
    let task = ManagerTaskRecord {
        background_task_id: "bg_event_mason".into(),
        agent: Some("mason".into()),
        started_at: Some(2000),
        ..Default::default()
    };
    let send_id = "initial-prompt-bg_event_mason";
    let recorded = RecordedSend {
        send_id: send_id.into(),
        request: json!({"send_id":send_id,"structured_output":crate::finalization_contract::MASON_RESULT_CONTRACT.send_member()}).into(),
        project_root: None,
        scope: None,
    };
    state.last_send = Some(recorded.clone());
    state.journal_mason_run_send(Path::new("/work/repo"), "worker", recorded, &task);
    state.record_send_reply(
        send_id,
        SendDelivery::Queue,
        LlmRunnerSendResponse::Pending {
            submission_id: Some("unrelated-opaque-queue-token".into()),
            send_awaits: None,
        },
    );
    assert!(state.mason_run_anchors.is_empty());
    assert!(state.observe_run("opaque-event-run", Some(HarnessRunObservation::Completed)));
    assert_eq!(state.mason_run_anchors.get("opaque-event-run"), Some(&2000));
    assert_eq!(
        state.mason_initial_run_id.as_deref(),
        Some("opaque-event-run")
    );
    assert_eq!(state.latest_run_id.as_deref(), Some("opaque-event-run"));
    assert!(state.queued_send_ids.is_empty());
}

#[tokio::test]
async fn mason_ordered_steer_carries_contract_for_idle_start() {
    let state = LlmRunnerRunState {
        mason_submit_tool: Some(true),
        session_send_frame: Some(SessionSendFrame::capture(&json!({"work_class":"mason"}))),
        ..Default::default()
    };
    let mut request =
        json!({"send_id":"ordered-sidekick-answer","prompt":"answer","delivery":["steer","queue"]});
    apply_mason_contract(Some(&state), &mut request, true);
    let wire = sent_frozen(BROCA_ROLE_DESCRIBE_0_3_214, &request.to_string()).await;
    assert_eq!(
        wire[crate::structured_output::SEND_FIELD],
        crate::finalization_contract::MASON_RESULT_CONTRACT.send_member()
    );
    assert_eq!(wire["delivery"], "steer");
}

#[tokio::test]
async fn mason_legacy_negotiation_overrides_a_stale_submit_tool_send() {
    let state = LlmRunnerRunState {
        mason_submit_tool: Some(false),
        last_send: Some(RecordedSend {
            send_id: "stale".into(),
            request: json!({"structured_output":crate::finalization_contract::MASON_RESULT_CONTRACT.send_member()}).into(),
            project_root: None,
            scope: None,
        }),
        ..Default::default()
    };
    for delivery in [
        SendDelivery::Queue,
        SendDelivery::Steer,
        SendDelivery::Interrupt,
    ] {
        let plain =
            json!({"send_id":"legacy", "prompt":"answer", "delivery":delivery.wire_value()});
        let mut request = plain.clone();
        apply_mason_contract(Some(&state), &mut request, true);
        let wire = sent_frozen(BROCA_ROLE_DESCRIBE_0_3_214, &request.to_string()).await;
        let unchanged = sent_frozen(BROCA_ROLE_DESCRIBE_0_3_214, &plain.to_string()).await;
        assert_eq!(
            serde_json::to_vec(&wire).unwrap(),
            serde_json::to_vec(&unchanged).unwrap()
        );
    }
}

#[test]
fn only_a_session_sends_plan_gives_its_registration_a_network_reach() {
    use crate::entorhinal_sessions::Network;
    let plan = json!({"composition":{"providers":[
        {"provider":"aft","tools":[{"name":"bash","capabilities":["shell.exec/v1"]}]}
    ]}});
    assert_eq!(
        send_plan_network(OP_SESSION_SEND, &json!({"prompt":"p","plan":plan})),
        Some(Network::Yes)
    );
    // A send without a plan, or with a null one, says nothing about reach.
    for params in [json!({"prompt":"p"}), json!({"prompt":"p","plan":null})] {
        assert_eq!(
            send_plan_network(OP_SESSION_SEND, &params),
            None,
            "{params}"
        );
    }
    // Other calls never carry a session's plan.
    assert_eq!(
        send_plan_network(OP_RUN_STATUS, &json!({"plan":plan})),
        None
    );
}
#[test]
fn unused_subscription_events_do_not_materialize_payloads() {
    for kind in [
        "tool_input_delta",
        "message_started",
        "tool_started",
        "future_unused_event",
    ] {
        let bytes = serde_json::to_vec(&json!({"kind":"control", "event":{
            "type":kind, "run_id":"run", "delta":{"nested":["x".repeat(100_000)]}
        }}))
        .unwrap();
        SUBSCRIPTION_EVENT_MATERIALIZATIONS.with(|count| count.set(0));
        let envelope: LlmRunnerSubscriptionEnvelope = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(envelope.event.unwrap(), json!({"type":kind}));
        let event = parse_subscription_event("session", &bytes, false).unwrap();
        assert!(event.display.is_none());
        assert!(event.events.is_empty());
        assert!(event.run_started.is_none());
        SUBSCRIPTION_EVENT_MATERIALIZATIONS.with(|count| assert_eq!(count.get(), 0));
    }
}

#[test]
fn malformed_unused_live_event_ignores_legacy_display_unit() {
    let frame = json!({"kind":"control",
        "event":{"type":"tool_input_delta","delta":{"nested":"unused"}},
        "unit":{"type":"text_delta","message_id":"message","delta":"legacy text"}});
    assert!(cortexkit_role_llm_runner::live::LiveEvent::decode_strict(&frame["event"]).is_err());
    SUBSCRIPTION_EVENT_MATERIALIZATIONS.with(|count| count.set(0));
    let event =
        parse_subscription_event("session", &serde_json::to_vec(&frame).unwrap(), false).unwrap();
    assert!(event.display.is_none());
    SUBSCRIPTION_EVENT_MATERIALIZATIONS.with(|count| assert_eq!(count.get(), 0));
}

#[test]
fn send_id_root_is_scoped_workdir_or_brocas_unscoped_literal() {
    // Independent seed arithmetic: the scoped FNV hash high/low 64-bit halves are 10dfe03d64d52cfe /
    // fba96dee2811e72f; the unscoped halves are 367bea7d682a2d5a /
    // b6c68229d401d2dd. Each seed ends in \x1fbroca\x1falfonso:ses_worker\x1feffect-42.
    assert_eq!(
        deterministic_run_id_for_send(Some(Path::new("/work/repo")), "ses_worker", "effect-42"),
        "run-sid-B3MSYYAqLJYvGTqiPHbQv",
    );
    assert_eq!(
        deterministic_run_id_for_send(None, "ses_worker", "effect-42"),
        "run-sid-1YH9bM1mutCUwMhO3mdOE1",
    );
}

pub(crate) use crate::test_support::runner::{
    consumer_with_raw_call_transport, store_with_broca_task, transcript_claim_consumer_for_test,
};
