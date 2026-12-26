use super::*;

#[test]
fn runner_052_canonical_display_frame_still_yields_delta() {
    let bytes =
        br#"{"kind":"display","event":{"type":"text_delta","message_id":"msg-1","delta":"hi"}}"#;
    let parsed = parse_subscription_event("session", bytes, false).unwrap();
    assert_eq!(
        parsed.display,
        Some(LlmRunnerDisplayEvent::Delta {
            message_id: "msg-1".into(),
            delta_text: "hi".into(),
            part_type: DisplayPartType::Text,
        })
    );
}

#[test]
fn runner_052_synthetic_legacy_display_frames_fall_through_to_delta() {
    // These synthetic compatibility cases exercise older aliases, not captured Broca bytes.
    // The camelCase id decodes as an empty default id in the typed reader, so it also needs fallback.
    for bytes in [
        br#"{"kind":"display","event":{"type":"TextDelta","messageID":"legacy-mid","text":"legacy chunk"}}"#.as_slice(),
        br#"{"kind":"display","event":{"type":"text_delta","messageId":"legacy-mid","delta":"legacy chunk"}}"#.as_slice(),
    ] {
        let parsed = parse_subscription_event("session", bytes, false).unwrap();
        assert_eq!(parsed.display, Some(LlmRunnerDisplayEvent::Delta {
            message_id: "legacy-mid".into(), delta_text: "legacy chunk".into(), part_type: DisplayPartType::Text,
        }));
    }
}

/// A version range would let a dependency update change what crosses the wire
/// without a change to this repository.
#[test]
fn wire_libraries_are_pinned_to_exact_versions() {
    let manifest = include_str!("../../../../Cargo.toml");
    for library in [
        "cortexkit-role-llm-runner",
        "cortexkit-role-llm-runner-conformance",
        "cortexkit-role-compaction",
        "cortexkit-role-step-transform-provider",
        "subc-client-rs",
        "subc-protocol",
    ] {
        let version = manifest
            .lines()
            .find_map(|line| line.strip_prefix(library)?.strip_prefix(" = \"="))
            .and_then(|rest| rest.strip_suffix('"'))
            .unwrap_or_else(|| panic!("{library} is not pinned with \"=<version>\""));
        assert!(
            version.split('.').count() == 3
                && version.split('.').all(|part| part.parse::<u32>().is_ok()),
            "{library} is pinned to {version}, not to one released version"
        );
    }
    assert!(include_str!("../../../prefrontal-core-module/Cargo.toml")
        .contains("cortexkit-role-llm-runner-conformance = { workspace = true }"));
}

#[test]
fn reply_envelopes_are_read_strictly() {
    let bytes = br#"{"result":{"state":"active"}}"#;
    let status: cortexkit_role_llm_runner::run::RunStatus =
        parse_envelope(OP_RUN_STATUS, bytes).unwrap();
    assert_eq!(status.state, "active");
    assert!(parse_envelope::<Value>(OP_RUN_STATUS, br#"{"state":"active"}"#).is_err());
    assert!(parse_envelope::<Value>(OP_RUN_STATUS, br#"{"result":{},"extra":1}"#).is_err());
}

#[test]
fn runner_0102_step_vector_reads_phases_and_ignores_phase_less_steps() {
    use cortexkit_role_llm_runner::run::RunStatus;

    let vectors = cortexkit_role_llm_runner::vectors::file("run-status-step.json").unwrap();
    let statuses: Vec<Value> = serde_json::from_str(vectors).unwrap();
    assert_eq!(statuses.len(), 5);
    for (mut status, phase) in statuses.into_iter().zip([
        "awaiting_response",
        "streaming",
        "running_tools",
        "waiting",
        "future_phase",
    ]) {
        let decode = |status: &Value| -> RunStatus {
            let bytes = serde_json::to_vec(&json!({"result": status})).unwrap();
            parse_envelope(OP_RUN_STATUS, &bytes).unwrap()
        };
        let parsed = decode(&status);
        assert_eq!(parsed.state, "active");
        assert_eq!(parsed.step.unwrap().phase.as_str(), phase);

        status["step"].as_object_mut().unwrap().remove("phase");
        let parsed = decode(&status);
        assert_eq!(parsed.state, "active");
        assert!(parsed.step.is_none());
    }
}

#[tokio::test]
async fn tool_upfront_advertisement_reads_the_runner_describe_group() {
    struct DescribeTransport(bool);
    impl RawCallTransport for DescribeTransport {
        fn call<'a>(
            &'a self,
            _: RouteTarget,
            _: BindIdentity,
            body: Vec<u8>,
            _: CallOptions,
        ) -> std::pin::Pin<
            Box<dyn std::future::Future<Output = Result<Vec<u8>, CallError>> + Send + 'a>,
        > {
            Box::pin(async move {
                let request: Value = serde_json::from_slice(&body).unwrap();
                assert_eq!(request["method"], "role.describe");
                let description = json!({
                    "majors": [{"version": "llm-runner/v1", "ops": ["session.baseline"]}],
                    "capabilities": if self.0 { vec!["plans", "tool_upfront"] } else { vec!["plans"] },
                });
                Ok(serde_json::to_vec(&json!({"result": description})).unwrap())
            })
        }
    }
    for declared in [false, true] {
        let consumer = crate::test_support::runner::consumer_with_raw_call_transport(Arc::new(
            DescribeTransport(declared),
        ));
        assert_eq!(consumer.tool_upfront_advertised().await, declared);
    }
}

fn boundary() -> LlmRunnerConsumerError {
    LlmRunnerConsumerError::Module {
        method: OP_SESSION_READ.into(),
        code: "before_lineage_start".into(),
        message: "outside readable lineage".into(),
        detail: Some(json!({"first_ordinal": 40})),
    }
}

#[tokio::test]
async fn runner_052_lineage_boundary_exhausts_history_without_retry() {
    let mut calls = 0;
    let messages = read_complete_transcript(|from| {
        calls += 1;
        assert_eq!(from, 0);
        std::future::ready(Err(boundary()))
    })
    .await
    .unwrap();
    assert!(messages.is_empty());
    assert_eq!(calls, 1);
    assert!(
        session_read_refusal(&boundary()).is_none(),
        "the session is not gone"
    );

    let first = read_page_from_wire_value(json!({
        "messages": [{"ordinal":40,"mid":"m40","message":{"role":"assistant","content":[]}}],
        "incarnation":"current", "history_version":1, "lineage_state":{}, "next_from_ordinal":41
    }))
    .unwrap();
    let page = finish_read_pages(first.clone(), 40, |from| {
        assert_eq!(from, 41);
        std::future::ready(Err(boundary()))
    })
    .await
    .unwrap();
    assert_eq!(page.messages, first.messages);
    assert_eq!(page.incarnation, first.incarnation);
    assert_eq!(page.next_from_ordinal, None);
    assert!(exhausted_read_page(boundary()).unwrap().messages.is_empty());
}

#[test]
fn runner_054_unknown_live_event_is_skipped_in_both_lanes() {
    for lane in ["display", "control"] {
        let bytes =
            serde_json::to_vec(&json!({"kind":lane,"event":{"type":"future_event"}})).unwrap();
        let parsed = parse_subscription_event("session", &bytes, false).unwrap();
        assert_eq!(parsed.display, None);
        assert!(parsed.events.is_empty());
    }
}

#[test]
fn runner_054_malformed_tool_event_is_skipped_in_both_lanes() {
    // A canonical tool_started without its required name must not erase live text.
    let event = json!({"type":"tool_started", "mid":"m", "tool_call_id":"c", "arguments":"{}"});
    assert!(cortexkit_role_llm_runner::live::LiveEvent::decode_strict(&event).is_err());
    for lane in ["display", "control"] {
        let bytes = serde_json::to_vec(&json!({"kind":lane,"event":event})).unwrap();
        assert_eq!(
            parse_subscription_event("session", &bytes, false)
                .unwrap()
                .display,
            None
        );
    }
}

#[test]
fn runner_054_explicit_display_resets_and_gaps_are_preserved() {
    for lane in ["display", "control"] {
        for (kind, expected) in [
            ("display_reset", LlmRunnerDisplayEvent::Reset),
            ("display_gap", LlmRunnerDisplayEvent::Gap),
        ] {
            let bytes = serde_json::to_vec(&json!({"kind":lane,"event":{"type":kind}})).unwrap();
            assert_eq!(
                parse_subscription_event("session", &bytes, false)
                    .unwrap()
                    .display,
                Some(expected)
            );
        }
    }
}

#[test]
fn runner_054_skipped_display_log_is_once_per_type_per_session() {
    assert!(first_skipped_display_event("log-session-a", "future_event"));
    assert!(!first_skipped_display_event(
        "log-session-a",
        "future_event"
    ));
    assert!(first_skipped_display_event("log-session-a", "tool_started"));
    assert!(first_skipped_display_event("log-session-b", "future_event"));
}

#[tokio::test]
async fn runner_054_held_wait_requires_advertisement_and_nonempty_calls_on_both_status_routes() {
    struct StatusTransport {
        advertised: bool,
        calls: Value,
    }
    impl RawCallTransport for StatusTransport {
        fn call<'a>(
            &'a self,
            _: RouteTarget,
            _: BindIdentity,
            body: Vec<u8>,
            _: CallOptions,
        ) -> std::pin::Pin<
            Box<dyn std::future::Future<Output = Result<Vec<u8>, CallError>> + Send + 'a>,
        > {
            Box::pin(async move {
                let request: Value = serde_json::from_slice(&body).unwrap();
                let result = match request["method"].as_str().unwrap() {
                    "role.describe" => {
                        json!({"majors":[{"version":"llm-runner/v1"}], "capabilities":if self.advertised {vec!["run_status","held_calls"]} else {vec!["run_status"]}})
                    }
                    "run.status" => {
                        json!({"state":"paused", "reason":"future_wait", "held_calls":self.calls})
                    }
                    method => panic!("unexpected method: {method}"),
                };
                Ok(serde_json::to_vec(&json!({"result":result})).unwrap())
            })
        }
    }
    for advertised in [false, true] {
        for calls in [
            json!([]),
            json!([{"call_key":"c","tool":"read","provider":"p","reason":"future_reason","held_at_ms":1}]),
        ] {
            let expected = advertised && !calls.as_array().unwrap().is_empty();
            let consumer = crate::test_support::runner::consumer_with_raw_call_transport(Arc::new(
                StatusTransport { advertised, calls },
            ));
            for scoped in [false, true] {
                let status = if scoped {
                    consumer
                        .status_snapshot_in(Path::new("/work/repo"), "session", Some("run"), None)
                        .await
                } else {
                    consumer
                        .status_snapshot(Path::new("/work/repo"), "session", Some("run"))
                        .await
                }
                .unwrap();
                assert_eq!(status.deadline_ms, None);
                for now in [1, i64::MAX] {
                    assert_eq!(
                        status.runner_wait_at(now),
                        expected,
                        "advertised={advertised}, scoped={scoped}"
                    );
                }
            }
        }
    }
}

#[test]
fn runner_052_live_deltas_use_stored_mid_not_provider_message_id() {
    for (kind, part_type) in [
        ("text_delta", DisplayPartType::Text),
        ("reasoning_delta", DisplayPartType::Reasoning),
    ] {
        for provider_id in ["", "non_unique_provider_id"] {
            let bytes = serde_json::to_vec(&json!({"kind":"display","event":{
                "type":kind,"message_id":provider_id,"mid":"stored-mid","part":"stored-part","delta":"chunk"
            }})).unwrap();
            assert_eq!(
                parse_subscription_event("session", &bytes, false)
                    .unwrap()
                    .display,
                Some(LlmRunnerDisplayEvent::Delta {
                    message_id: "stored-mid".into(),
                    delta_text: "chunk".into(),
                    part_type
                })
            );
        }
    }
}

#[test]
fn runner_052_run_cause_uses_only_the_initiating_send_id() {
    let mut state = LlmRunnerRunState::default();
    state.last_send = Some(RecordedSend {
        send_id: "core-send".into(),
        request: json!({}).into(),
        project_root: None,
        scope: None,
    });
    for (run, send, expected) in [
        (
            "ours",
            Some("core-send"),
            LlmRunnerRunCause::Core {
                send_id: "core-send".into(),
            },
        ),
        (
            "theirs",
            Some("app-send"),
            LlmRunnerRunCause::OtherSender {
                send_id: "app-send".into(),
            },
        ),
        ("host", None, LlmRunnerRunCause::Host),
    ] {
        let bytes = serde_json::to_vec(&json!({"kind":"control","event":{
            "type":"run_started","run_id":run,"send_id":send,"sender":prefrontal_core::MODULE_ID
        }}))
        .unwrap();
        let parsed = parse_subscription_event("session", &bytes, false).unwrap();
        state.record_run_started(parsed.run_started.as_ref().unwrap());
        let restored: LlmRunnerRunState =
            serde_json::from_value(serde_json::to_value(&state).unwrap()).unwrap();
        assert_eq!(restored.run_cause(run), Some(&expected));
    }
    assert_eq!(state.run_cause("unobserved"), None);
}

/// Fold a run's start event the way the worker's subscription does.
fn start_run(state: &mut LlmRunnerRunState, run: &str, send: Option<&str>) {
    let bytes = serde_json::to_vec(&json!({"kind":"control","event":{
        "type":"run_started","run_id":run,"send_id":send,"sender":prefrontal_core::MODULE_ID
    }}))
    .unwrap();
    let event = parse_subscription_event("session", &bytes, false).unwrap();
    state.record_run_started(event.run_started.as_ref().unwrap());
    state.observe_run(run, event.run_observation);
}

fn queue_send(state: &mut LlmRunnerRunState, send_id: &str) {
    state.last_send = Some(RecordedSend {
        send_id: send_id.into(),
        request: json!({}).into(),
        project_root: None,
        scope: None,
    });
    state.record_send_reply(
        send_id,
        SendDelivery::Queue,
        LlmRunnerSendResponse::Pending {
            submission_id: Some(format!("submission-{send_id}")),
            send_awaits: None,
        },
    );
}

#[test]
fn a_queued_send_waits_for_the_run_that_names_it() {
    for foreign_send in [None, Some("inbox-send")] {
        let mut state = LlmRunnerRunState::default();
        queue_send(&mut state, "waiting");
        start_run(&mut state, "foreign", foreign_send);
        assert_eq!(state.active_run_id.as_deref(), Some("foreign"));
        assert_eq!(state.queued_send_ids, ["waiting"], "{foreign_send:?}");
        assert!(!state.run_sends.contains_key("foreign"));

        // Core restarts, and the foreign run is seen again and then ends.
        let mut state: LlmRunnerRunState =
            serde_json::from_value(serde_json::to_value(&state).unwrap()).unwrap();
        state.active_run_id = None;
        state.observe_run("foreign", Some(HarnessRunObservation::Active));
        assert!(!state.observe_run("foreign", Some(HarnessRunObservation::Completed)));
        assert_eq!(state.queued_send_ids, ["waiting"], "{foreign_send:?}");
        assert_eq!(state.queued_submission_ids, ["submission-waiting"]);
        assert!(!state.run_sends.contains_key("foreign"));
        assert!(state.holds_completed_run());

        start_run(&mut state, "own", Some("waiting"));
        assert!(state.queued_send_ids.is_empty());
        assert_eq!(state.run_sends["own"].send_id, "waiting");
        assert!(!state.holds_completed_run());
        assert!(state.observe_run("own", Some(HarnessRunObservation::Completed)));
    }
}

#[test]
fn a_run_takes_the_send_it_names_out_of_several_queued_ones() {
    let mut state = LlmRunnerRunState::default();
    queue_send(&mut state, "first");
    queue_send(&mut state, "second");
    start_run(&mut state, "run", Some("second"));
    assert_eq!(state.queued_send_ids, ["first"]);
    assert_eq!(state.queued_submission_ids, ["submission-first"]);
    assert_eq!(state.run_sends["run"].send_id, "second");
}

#[test]
fn runner_head_and_worker_session_specs_require_app_server_discovery() {
    use crate::fetch_plan::plan::*;
    // Occipital sends for the apps; hosting runners must not receive app sender grants.
    for kind in [
        SessionKind::Head,
        SessionKind::Worker,
        SessionKind::ReadOnlyWorker,
        SessionKind::Reader,
    ] {
        for advertised in [false, true] {
            let spec = session_spec(
                kind,
                worker_role_item("worker"),
                &Manifests::default(),
                RunnerCapabilities {
                    declares_delivery_order: advertised,
                    ..Default::default()
                },
            );
            let plan = build_plan(&spec).unwrap().value;
            assert!(plan.get("senders").is_none());
            assert!(spec.senders.is_empty());
        }
    }
}
#[test]
fn tool_changed_control_decodes_without_resetting_the_display() {
    use cortexkit_role_llm_runner::live::LiveEvent;
    let sample: serde_json::Value = serde_json::from_str(
        cortexkit_role_llm_runner::vectors::file("session-change.json").unwrap(),
    )
    .unwrap();
    let frame = &sample["tool_versions"]["live_frame"];
    let head: cortexkit_role_llm_runner::subscribe::SubscribeEvent =
        serde_json::from_value(frame.clone()).unwrap();
    let wire = &frame["event"];
    let LiveEvent::ToolChanged(strict) = LiveEvent::decode_strict(&head.body["event"]).unwrap()
    else {
        panic!("expected tool_changed");
    };
    assert_eq!(
        serde_json::from_value::<LiveEvent>(wire.clone()).unwrap(),
        LiveEvent::ToolChanged(strict.clone())
    );
    assert_eq!(strict.provider, "example.tools");
    let mut worker = frame.clone();
    worker["cursor"] = json!({"wal_seq":41, "sub_index":0, "incarnation":"lineage"});
    let mut broca = worker.clone();
    broca["unit"] = json!({"type":"message_boundary", "mid":"g68dff1e5cd8700bb.6"});
    for wire in [&worker, &broca] {
        let decoded =
            parse_subscription_event("session", &serde_json::to_vec(wire).unwrap(), false).unwrap();
        assert_eq!(decoded.tool_changed.as_ref(), Some(&strict));
        assert!(decoded.display.is_none());
        assert!(!decoded.display_flush);
        assert!(decoded.events.is_empty());
    }
}

/// Broca's own frames for a call refused with `tool_major_changed`, captured from its
/// serve loop (`test-vectors/broca-tool-changed-1121`): the refused call's
/// `tool_finished` carrying its `tp2` pin, then `tool_changed` on the call message's
/// boundary unit. Prefrontal must read both, take the refetch request from the second,
/// and treat neither as a display reset.
#[test]
fn broca_tool_changed_samples_decode_without_resetting_the_display() {
    use cortexkit_role_llm_runner::live::LiveEvent;
    let dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../test-vectors/broca-tool-changed-1121");
    let read = |name: &str| std::fs::read(dir.join(name)).unwrap();

    let finished =
        parse_subscription_event("session", &read("tool_finished.tp2.frame.json"), false).unwrap();
    assert!(finished.tool_changed.is_none());
    assert!(!finished.display_flush);

    let bytes = read("tool_changed.frame.json");
    let changed = parse_subscription_event("session", &bytes, false).unwrap();
    let frame: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
    let LiveEvent::ToolChanged(strict) = LiveEvent::decode_strict(&frame["event"]).unwrap() else {
        panic!("expected tool_changed");
    };
    assert_eq!(changed.tool_changed.as_ref(), Some(&strict));
    assert_eq!(strict.provider, "work-module");
    assert!(changed.display.is_none());
    assert!(!changed.display_flush);
    assert!(changed.events.is_empty());
}
