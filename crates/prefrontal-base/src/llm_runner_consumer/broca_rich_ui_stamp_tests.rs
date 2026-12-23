use super::*;
use crate::broca_rich_ui_stamp_samples::{self as samples, read_answers};

struct CapturedRead(&'static [u8]);

impl RawCallTransport for CapturedRead {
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
                "role.describe" => {
                    // No role capture accompanies the stamps; derive only the additive group.
                    let mut reply: Value = serde_json::from_slice(crate::broca_0_7_samples::bytes(
                        "role.describe.after.json",
                    ))
                    .unwrap();
                    reply["result"]["capabilities"]
                        .as_array_mut()
                        .unwrap()
                        .push(json!("rich_ui_stamp"));
                    serde_json::to_vec(&reply).unwrap()
                }
                "session.read" => {
                    assert!(
                        request["params"].get("include_rich_ui").is_none(),
                        "core does not opt app pages into stamp delivery yet"
                    );
                    self.0.to_vec()
                }
                other => panic!("unexpected request {other}"),
            })
        })
    }
}

#[test]
fn rich_ui_stamp_session_read_envelopes() {
    for (name, answer) in read_answers() {
        let envelope: LlmRunnerReadEnvelope =
            parse_envelope("session.read", samples::bytes(name)).unwrap();
        let page = read_envelope_to_page(envelope);
        assert_eq!(page.messages.len(), 2);
        assert!(page
            .messages
            .iter()
            .all(|message| message.tool_call_ids.is_empty()));
        assert_eq!(
            page.lineage_state.usage.as_ref(),
            answer["lineage_state"].get("usage")
        );
        let state = page.lineage_state.clone();
        samples::assert_messages(&read_page_to_canonical_at(page, &state, 1));
    }
}

#[test]
fn rich_ui_stamp_shared_read_row_decoder() {
    for (_, answer) in read_answers() {
        samples::assert_messages(&snapshot_from_inline_fixture(answer).unwrap().messages);
    }
}

#[test]
fn rich_ui_stamp_display_history_value_decoder() {
    let history: Value =
        parse_envelope("session.history", samples::bytes("session.history.json")).unwrap();
    let rows = history["messages"].as_array().unwrap();
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0]["row"]["text"], "hello");
    assert!(rows[0]["row"].get("rich_ui").is_none());
    assert_eq!(rows[1]["row"]["text"], "answer");
    assert_eq!(rows[1]["row"]["rich_ui"], samples::stamp());
}

#[tokio::test]
async fn rich_ui_stamp_legacy_envelopes_are_refused_but_bodies_project() {
    for (name, answer) in read_answers() {
        let core = crate::test_support::runner::consumer_with_raw_call_transport(Arc::new(
            CapturedRead(samples::bytes(name)),
        ));
        let root = Path::new("/synthetic");
        assert!(core.read_page(root, "rich-ui", None, 200).await.is_err());
        assert!(core.read_snapshot(root, "rich-ui").await.is_err());
        assert!(core.read(root, "rich-ui").await.is_err());
        let page = page_from_inline_fixture(answer).unwrap();
        assert_eq!(page.messages.len(), 2);
        assert!(page
            .messages
            .iter()
            .all(|message| message.tool_call_ids.is_empty()));
        samples::assert_messages(&read_snapshot_from_page(page).messages);
    }
}

#[tokio::test]
async fn rich_ui_stamp_role_description_transport() {
    let core = crate::test_support::runner::consumer_with_raw_call_transport(Arc::new(
        CapturedRead(samples::bytes("session.read.default.json")),
    ));
    let role = core.read_role_description().await.unwrap();
    assert!(advertised_groups_of(&role).contains(&json!("rich_ui_stamp")));
    assert!(mode3_capability_advertised(&role, "rich_ui_stamp"));
}

struct CapturedHeads(std::sync::Mutex<std::collections::VecDeque<Value>>);

impl RawCallTransport for CapturedHeads {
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
            assert_eq!(request["method"], "session.head");
            Ok(serde_json::to_vec(&self.0.lock().unwrap().pop_front().unwrap()).unwrap())
        })
    }
}

#[tokio::test]
async fn rich_ui_stamp_head_reads_preserve_stamp_and_derived_absence() {
    let stamped = samples::reply("session.head.json");
    // The producer supplied no unstamped head capture. Remove only the stamp to
    // check absence handling, not to claim the producer cleared persisted state.
    let mut absent = stamped.clone();
    absent["result"]
        .as_object_mut()
        .unwrap()
        .remove("last_run_rich_ui");
    let core = crate::test_support::runner::consumer_with_raw_call_transport(Arc::new(
        CapturedHeads(std::sync::Mutex::new([stamped, absent].into())),
    ));
    let first = core
        .session_head(Path::new("/synthetic"), "rich-ui")
        .await
        .unwrap();
    assert_eq!(first["last_run_rich_ui"], samples::stamp());
    let second = core
        .session_head(Path::new("/synthetic"), "rich-ui")
        .await
        .unwrap();
    assert!(second.get("last_run_rich_ui").is_none());
    for head in [first, second] {
        assert!(crate::entorhinal_sessions::broca_head_finished(&head).is_ok());
        assert!(crate::entorhinal_sessions::session_released(&head).is_none());
    }
}

#[test]
fn rich_ui_stamp_live_event_and_frame() {
    use cortexkit_role_llm_runner::live::LiveEvent;
    let frame = samples::reply("run_started.json");
    let LiveEvent::RunStarted(started) = LiveEvent::decode_strict(&frame["event"]).unwrap() else {
        panic!("expected run_started");
    };
    assert_eq!(started.run_id, "r1");
    let parsed =
        parse_subscription_event("rich-ui", samples::bytes("run_started.json"), false).unwrap();
    assert_eq!(parsed.run_started.unwrap().run_id, "r1");
    assert_eq!(parsed.run_id.as_deref(), Some("r1"));
    assert!(parsed.display.is_none());
    assert!(parsed.run_usage.is_none());
    assert!(
        matches!(&parsed.events[..], [CanonicalEvent::SessionActivity { session_id }] if session_id == "rich-ui")
    );
}

#[test]
fn rich_ui_changed_ignores_stamp_changes_but_keeps_control_unit() {
    use cortexkit_role_llm_runner::live::LiveEvent;

    for rich_ui in [samples::stamp(), Value::Null] {
        let frame = json!({
            "kind": "control",
            "cursor": {"wal_seq": 4, "sub_index": 0},
            "event": {"type": "rich_ui_changed", "rich_ui": rich_ui},
            "unit": {"type": "step_started", "step_id": 2},
        });
        let LiveEvent::RichUiChanged(change) = LiveEvent::decode_strict(&frame["event"]).unwrap()
        else {
            panic!("expected rich_ui_changed");
        };
        assert_eq!(json!(change.rich_ui), rich_ui);

        let bytes = serde_json::to_vec(&frame).unwrap();
        let envelope: LlmRunnerSubscriptionEnvelope = serde_json::from_slice(&bytes).unwrap();
        assert!(envelope.event.is_none());
        let parsed = parse_subscription_event("rich-ui", &bytes, false).unwrap();
        assert!(parsed.display.is_none());
        assert!(!parsed.display_flush);
        assert_eq!(parsed.cursor.unwrap().wal_seq, 4);
        assert!(parsed.step_started);
    }
}

#[test]
fn rich_ui_stamp_full_message_view() {
    for (_, answer) in read_answers() {
        let page = page_from_inline_fixture(answer).unwrap();
        let full = full_message::message_page(&page.messages, 1).unwrap();
        assert_eq!(
            full["messages"][0]["parts"],
            json!([{"type":"text","text":"answer"}])
        );
        assert!(full["messages"][0].get("rich_ui").is_none());
        assert!(full["messages"][0].get("richUi").is_none());
    }
}

#[test]
fn rich_ui_stamp_stall_watchdog() {
    for (_, answer) in read_answers() {
        let snapshot = snapshot_from_inline_fixture(answer).unwrap();
        samples::assert_messages(&snapshot.messages);
        assert_eq!(
            crate::worker_liveness::stall_watchdog::in_flight_tool(&snapshot.messages),
            None
        );
    }
}

#[test]
fn rich_ui_stamp_sidekick_source_reads() {
    for (_, answer) in read_answers() {
        let page = page_from_inline_fixture(answer).unwrap();
        let scratch = prefrontal_core_store::ScratchDir::new("broca-rich-ui-sidekick-reads");
        assert!(crate::sidekick::lanes::reads::from_transcript(scratch.path(), &page).is_empty());
    }
}

#[test]
fn rich_ui_stamp_mason_declaration_harvest() {
    for (_, answer) in read_answers() {
        let snapshot = snapshot_from_inline_fixture(answer).unwrap();
        assert!(
            crate::finalization_contract::latest_mason_result_since(&snapshot.messages, 0)
                .is_none()
        );
    }
}

#[test]
fn rich_ui_stamp_read_usage_keeps_unknown_reasoning() {
    for (_, answer) in read_answers() {
        let usage = broca_usage_from_value(answer["lineage_state"].get("usage")).unwrap();
        assert_eq!(usage.input_tokens, 7);
        assert_eq!(usage.output_tokens, 3);
        assert_eq!(usage.reasoning_tokens, None);
    }
}
