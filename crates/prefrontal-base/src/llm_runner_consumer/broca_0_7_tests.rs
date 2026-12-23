use super::*;
use crate::broca_0_7_samples::{self as samples, bytes, APPROVED_KEY};

struct CapturedReplies {
    head: &'static str,
}

impl RawCallTransport for CapturedReplies {
    fn call<'a>(
        &'a self,
        _: RouteTarget,
        _: BindIdentity,
        body: Vec<u8>,
        _: CallOptions,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<Vec<u8>, CallError>> + Send + 'a>>
    {
        Box::pin(async move {
            let request: Value = serde_json::from_slice(&body).unwrap();
            Ok(match request["method"].as_str().unwrap() {
                "role.describe" => bytes("role.describe.after.json").to_vec(),
                "session.head" => bytes(self.head).to_vec(),
                "session.read" => bytes("approved.session.read.json").to_vec(),
                "session.send_status" => br#"{"result":{"state":"unknown"}}"#.to_vec(),
                "run.status" => {
                    include_bytes!("../../../prefrontal-core-module/tests/fixtures/run_status.completed_title.json").to_vec()
                }
                other => panic!("unexpected sample request {other}"),
            })
        })
    }
}

pub fn consumer(head: &'static str) -> Arc<LlmRunnerConsumer> {
    Arc::new(
        crate::test_support::runner::consumer_with_raw_call_transport(Arc::new(CapturedReplies {
            head,
        })),
    )
}

#[test]
fn broca_0_7_success_members_remain_additive_in_typed_reads_and_status() {
    let mut read: Value = serde_json::from_slice(bytes("approved.session.read.json")).unwrap();
    read["result"]["future_member"] = json!({"revision": 7});
    read["result"]["messages"][1]["future_attribution"] = json!(true);
    let decoded: LlmRunnerReadEnvelope =
        parse_envelope("session.read", &serde_json::to_vec(&read).unwrap()).unwrap();
    let page = read_envelope_to_page(decoded);
    assert_eq!(page.messages.len(), 4);
    assert_eq!(
        page.lineage_state.state,
        Some(LlmRunnerLineageRunState::Completed)
    );
    let mut status: Value = serde_json::from_slice(include_bytes!(
        "../../../prefrontal-core-module/tests/fixtures/run_status.completed_title.json"
    ))
    .unwrap();
    status["result"]["future_member"] = json!({"revision": 7});
    status["result"]["auth_selection"] = json!({"future_selection": "opaque"});
    let decoded: RunStatusEnvelope =
        parse_envelope("run.status", &serde_json::to_vec(&status).unwrap()).unwrap();
    assert_eq!(
        status_snapshot_from_envelope(decoded).state,
        Some(LlmRunnerLineageRunState::Completed)
    );
}

#[test]
fn broca_0_7_display_history_rows_accept_call_identity_and_schema_pins() {
    for (name, key, call_id, text) in [
        (
            "session.history.json",
            samples::CALL_KEY,
            "sample-call",
            "synthetic answer",
        ),
        (
            "approved.session.history.json",
            APPROVED_KEY,
            "approved-call",
            "synthetic approved answer",
        ),
    ] {
        let history: Value = parse_envelope("session.history", bytes(name)).unwrap();
        assert_eq!(history["history_version"], 0);
        assert_eq!(history["messages"].as_array().unwrap().len(), 4);
        let tool = &history["messages"][1]["row"]["parts"][0];
        assert_eq!(tool["name"], "work");
        assert_eq!(tool["tool_call_id"], call_id);
        assert_eq!(tool["call_key"], key);
        assert_eq!(tool["schema_pin"], samples::SCHEMA_PIN);
        assert_eq!(history["messages"][3]["row"]["text"], text);
    }
}

#[tokio::test]
async fn broca_0_7_session_head_preserves_error_timing_and_absence() {
    for (name, delay) in [
        ("session.head.error.fractional.json", Some(json!(1.5))),
        ("session.head.error.missing-delay.json", None),
        ("session.head.completed.json", None),
    ] {
        let core = consumer(name);
        let head = core
            .session_head(Path::new("/synthetic"), "sample")
            .await
            .unwrap();
        assert_eq!(
            head["head"]["sub_index"],
            if name.contains("error") { 1 } else { 0 }
        );
        if name.contains("error") {
            assert_eq!(head["last_run_state"]["state"], "error");
            assert_eq!(head["last_run_error"]["class"], "transient");
            assert_eq!(
                head["last_run_error"].get("retry_after_secs"),
                delay.as_ref()
            );
            assert_eq!(
                head["last_run_error"]["resets_at_ms"],
                1_790_000_003_000_i64
            );
        } else {
            assert_eq!(head["last_run_state"]["state"], "completed");
            assert!(head.get("last_run_error").is_none());
        }
    }
}

#[tokio::test]
async fn broca_0_7_read_bodies_keep_attribution_but_obsolete_envelopes_are_refused() {
    let core = consumer("session.head.completed.json");
    let root = Path::new("/synthetic");
    assert!(core.read_page(root, "sample", None, 200).await.is_err());
    let page = page_from_inline_fixture(
        parse_envelope("session.read", bytes("approved.session.read.json")).unwrap(),
    )
    .unwrap();
    assert_eq!(page.incarnation, None);
    assert_eq!(page.messages.len(), 4);
    assert_eq!(page.head.as_ref().unwrap().wal_seq, 14);
    assert!(core.read_snapshot(root, "sample").await.is_err());
    let snapshot = read_snapshot_from_page(page.clone());
    assert_eq!(snapshot.messages.len(), 4);
    assert_eq!(
        snapshot.lineage_state.state,
        Some(LlmRunnerLineageRunState::Completed)
    );
    assert!(
        matches!(&snapshot.messages[1].parts[0], CanonicalPart::ToolCall { name, call_id: Some(id), input, .. }
        if name == "work" && id == "approved-call" && input == &json!({}))
    );
    assert!(
        matches!(&snapshot.messages[2].parts[0], CanonicalPart::ToolResult { content, is_error: false, .. }
        if content["text"] == "synthetic result")
    );
    assert!(
        matches!(&snapshot.messages[3].parts[0], CanonicalPart::Text { text }
        if text == "synthetic approved answer")
    );
    let raw: Value = core
        .call_typed(root, "sample", "session.read", json!({}))
        .await
        .unwrap();
    assert_eq!(
        raw["messages"][1]["tool_calls"][0]["call_key"],
        APPROVED_KEY
    );
    let calls: Value =
        parse_envelope("run.tool_calls", bytes("approved.run.tool_calls.json")).unwrap();
    assert_eq!(calls["calls"][0]["call_key"], APPROVED_KEY);
    assert_eq!(calls["calls"][0]["result_ordinal"], 2);
    let status = core.status_snapshot(root, "sample", None).await.unwrap();
    assert_eq!(status.state, Some(LlmRunnerLineageRunState::Completed));
    let preflight = core.prompt_status_snapshot(root, "sample").await.unwrap();
    assert_eq!(preflight.state, Some(LlmRunnerLineageRunState::Completed));
    let scope =
        subc_client_rs::ScopeSelector::new(subc_protocol::Principal::Direct, "sample", Some(2));
    let scoped = core
        .read_page_in(root, "sample", None, 200, Some(&scope))
        .await;
    assert!(scoped.is_err());
    let scoped = core
        .status_snapshot_in(root, "sample", Some("sample-run"), Some(&scope))
        .await
        .unwrap();
    assert_eq!(scoped.state, Some(LlmRunnerLineageRunState::Completed));
    assert_eq!(scoped.run_id.as_deref(), Some("sample-run"));
    let description = core.read_role_description().await.unwrap();
    assert!(advertised_groups_of(&description).contains(&json!("call_identity")));
    assert!(advertised_groups_of(&description).contains(&json!("system_text_default")));
    assert!(core.step_boundary_cancel_advertised().await);
    core.require_plans_admission().await.unwrap();
    assert!(
        core.unknown_send_resolution(root, "sample", "unknown-send", None, Some("sample-run"))
            .await
            .unwrap()
            .is_none(),
        "a completed status without delivered.ref is not delivery proof"
    );
}

#[test]
fn broca_0_7_tool_frames_use_the_real_stream_and_display_decoders() {
    for (start, finish, key, call_id) in [
        (
            "tool_started.frame.json",
            "tool_finished.frame.json",
            samples::CALL_KEY,
            "sample-call",
        ),
        (
            "approved.tool_started.frame.json",
            "approved.tool_finished.frame.json",
            APPROVED_KEY,
            "approved-call",
        ),
    ] {
        for name in [start, finish] {
            let session = format!("broca-0.7-{name}");
            let parsed = parse_subscription_event(&session, bytes(name), false).unwrap();
            assert!(
                parsed.display.is_none(),
                "tool lifecycle is not a text delta"
            );
            assert!(parsed.run_outcome.is_none());
            assert!(parsed.cursor.is_some());
            let frame: Value = serde_json::from_slice(bytes(name)).unwrap();
            assert!(
                first_skipped_display_event(&session, frame["event"]["type"].as_str().unwrap()),
                "known tool lifecycle events must not be logged as unrecognized"
            );
            assert_eq!(frame["event"]["call_key"], key);
            assert_eq!(frame["event"]["tool_call_id"], call_id);
            if name.contains("finished") {
                assert_eq!(parsed.events.len(), 1);
            } else {
                assert!(parsed.events.is_empty());
            }
        }
    }
}

#[test]
fn broca_0_7_bare_tool_events_accept_identity_and_legacy_absence() {
    use cortexkit_role_llm_runner::live::LiveEvent;
    for (name, key, pin, time) in [
        (
            "tool_started.json",
            samples::CALL_KEY,
            Some(samples::SCHEMA_PIN),
            1_793_026_857_960_u64,
        ),
        (
            "tool_finished.json",
            samples::CALL_KEY,
            Some(samples::SCHEMA_PIN),
            1_793_026_857_961,
        ),
        ("approved.tool_started.json", APPROVED_KEY, None, 502),
        (
            "approved.tool_finished.json",
            APPROVED_KEY,
            Some(samples::SCHEMA_PIN),
            505,
        ),
    ] {
        let event: Value = serde_json::from_slice(bytes(name)).unwrap();
        assert_eq!(event["call_key"], key);
        assert_eq!(event.get("schema_pin"), pin.map(|pin| json!(pin)).as_ref());
        for legacy in [false, true] {
            let mut input = event.clone();
            if legacy {
                input.as_object_mut().unwrap().remove("call_key");
                input.as_object_mut().unwrap().remove("schema_pin");
            }
            input["future_identity_metadata"] = json!({"revision": 2});
            match LiveEvent::decode_strict(&input).unwrap() {
                LiveEvent::ToolStarted(started) => {
                    assert_eq!(started.name, "work");
                    assert_eq!(started.arguments, "{}");
                    assert_eq!(started.started_at, Some(time));
                }
                LiveEvent::ToolFinished(finished) => {
                    assert_eq!(finished.outcome, "ok");
                    assert_eq!(finished.finished_at, Some(time));
                }
                _ => panic!("expected tool lifecycle"),
            }
        }
    }
}
