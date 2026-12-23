use super::*;
use crate::broca_provider_fallback_samples::{self as samples, as_read_answer, captures};

struct CapturedRead(Value);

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
                    crate::broca_0_7_samples::bytes("role.describe.after.json").to_vec()
                }
                "session.read" => serde_json::to_vec(&json!({"result": self.0})).unwrap(),
                other => panic!("unexpected request {other}"),
            })
        })
    }
}

#[test]
fn provider_fallback_session_read_envelope() {
    for ((_, bytes), (_, answer)) in samples::SAMPLES.iter().zip(captures()) {
        // A history response has rows but no run state; only read envelopes require it.
        let history_as_read =
            serde_json::to_vec(&json!({"result": as_read_answer(answer.clone())})).unwrap();
        let envelope = parse_envelope::<LlmRunnerReadEnvelope>(
            "session.read",
            if answer.get("lineage_state").is_some() {
                bytes
            } else {
                &history_as_read
            },
        )
        .unwrap();
        samples::assert_page(&read_envelope_to_page(envelope), &answer);
    }
}

#[test]
fn provider_fallback_history_rows() {
    for (_, answer) in captures() {
        let page = page_from_inline_fixture(as_read_answer(answer.clone())).unwrap();
        samples::assert_page(&page, &answer);
        let snapshot = snapshot_from_inline_fixture(as_read_answer(answer.clone())).unwrap();
        samples::assert_messages(&snapshot.messages, &answer);
    }
}

#[tokio::test]
async fn provider_fallback_legacy_envelopes_are_refused_but_bodies_project() {
    for (_, answer) in captures() {
        let core = crate::test_support::runner::consumer_with_raw_call_transport(Arc::new(
            CapturedRead(as_read_answer(answer.clone())),
        ));
        let root = Path::new("/synthetic");
        assert!(core.read_page(root, "fallback", None, 200).await.is_err());
        assert!(core.read_snapshot(root, "fallback").await.is_err());
        assert!(core.read(root, "fallback").await.is_err());
        let page = page_from_inline_fixture(as_read_answer(answer.clone())).unwrap();
        samples::assert_page(&page, &answer);
        let snapshot = read_snapshot_from_page(page.clone());
        samples::assert_messages(&snapshot.messages, &answer);
        assert_eq!(snapshot.lineage_state.usage, page.lineage_state.usage);
    }
}

#[test]
fn provider_fallback_live_frame_and_tool_result() {
    for (_, answer) in captures() {
        for unit in [
            json!({"type":"assistant_message", "message":answer["messages"][1]["message"]}),
            json!({"type":"tool_result", "result":answer["messages"][2]["message"]["content"][0]}),
        ] {
            let frame =
                json!({"kind":"control", "cursor":{"wal_seq":6,"sub_index":0}, "unit":unit});
            let parsed =
                parse_subscription_event("fallback", &serde_json::to_vec(&frame).unwrap(), false)
                    .unwrap();
            assert!(parsed.display.is_none());
            assert!(parsed.run_outcome.is_none());
            assert!(parsed.run_usage.is_none());
            assert_eq!(parsed.cursor.unwrap().wal_seq, 6);
            assert!(
                matches!(&parsed.events[..], [CanonicalEvent::SessionActivity { session_id }] if session_id == "fallback")
            );
        }
    }
}

#[test]
fn provider_fallback_live_event_decoding() {
    use cortexkit_role_llm_runner::live::LiveEvent;
    for (_, answer) in captures() {
        // Lifecycle events name the tool; the assistant content remains in the unit.
        let mut event: Value = serde_json::from_slice(crate::broca_tool_outage_samples::bytes(
            "tool_finished.event.json",
        ))
        .unwrap();
        event["tool_call_id"] =
            answer["messages"][2]["message"]["content"][0]["tool_call_id"].clone();
        event["outcome"] = json!("ok");
        let LiveEvent::ToolFinished(finished) = LiveEvent::decode_strict(&event).unwrap() else {
            panic!("expected tool lifecycle event");
        };
        assert_eq!(finished.outcome, "ok");
        let frame = json!({"kind":"control", "event":event,
            "unit":{"type":"assistant_message", "message":answer["messages"][1]["message"]}});
        let parsed =
            parse_subscription_event("fallback", &serde_json::to_vec(&frame).unwrap(), false)
                .unwrap();
        assert!(parsed.display.is_none());
        assert!(matches!(
            &parsed.events[..],
            [CanonicalEvent::SessionActivity { .. }]
        ));
    }
}

#[test]
fn provider_fallback_full_message_view() {
    for (_, answer) in captures() {
        let page = page_from_inline_fixture(as_read_answer(answer.clone())).unwrap();
        let reply = full_message::message_page(&page.messages, 1).unwrap();
        assert!(reply.get("fullContentUnavailable").is_none());
        let parts = reply["messages"][0]["parts"].as_array().unwrap();
        assert_eq!(parts.len(), 3);
        assert_eq!(parts[0]["type"], "reasoning");
        assert_eq!(
            parts[0]["text"],
            answer["messages"][1]["message"]["content"][0]["text"]
        );
        assert_eq!(parts[1]["type"], "reasoning");
        assert_eq!(
            parts[1]["text"],
            answer["messages"][1]["message"]["content"][2]["text"]
        );
        assert_eq!(parts[2]["type"], "tool");
        assert_eq!(parts[2]["tool"], "submit_result");
        assert_eq!(parts[2]["isError"], false);
        // Broca's text envelope shows as the tool's own text, not its JSON wrapping.
        assert_eq!(parts[2]["content"], "worked");
        samples::assert_no_fallback_text(&reply.to_string());
        let final_reply = full_message::message_page(&page.messages, 3).unwrap();
        assert_eq!(
            final_reply["messages"][0]["parts"],
            json!([{"type":"text","text":"done"}])
        );
    }
}

#[test]
fn provider_fallback_stall_watchdog() {
    for (_, answer) in captures() {
        let snapshot = snapshot_from_inline_fixture(as_read_answer(answer.clone())).unwrap();
        samples::assert_messages(&snapshot.messages, &answer);
        let open = crate::worker_liveness::stall_watchdog::in_flight_tool(&snapshot.messages[..2])
            .unwrap();
        assert_eq!(open.key, samples::CALL_ID);
        assert_eq!(
            crate::worker_liveness::stall_watchdog::in_flight_tool(&snapshot.messages[..3]),
            None
        );
        assert_eq!(
            crate::worker_liveness::stall_watchdog::in_flight_tool(&snapshot.messages),
            None
        );
    }
}

#[test]
fn provider_fallback_sidekick_source_reads() {
    for (_, answer) in captures() {
        let page = page_from_inline_fixture(as_read_answer(answer)).unwrap();
        let scratch =
            prefrontal_core_store::ScratchDir::new("broca-provider-fallback-sidekick-reads");
        assert!(crate::sidekick::lanes::reads::from_transcript(scratch.path(), &page).is_empty());
        assert_eq!(
            crate::sidekick::lanes::reads::result_text(
                &json!({"kind":"text","text":"worked"}),
                false
            )
            .as_deref(),
            Some("worked")
        );
    }
}

#[test]
fn provider_fallback_mason_declaration_harvest() {
    for (_, answer) in captures() {
        let snapshot = snapshot_from_inline_fixture(as_read_answer(answer)).unwrap();
        assert!(
            crate::finalization_contract::latest_mason_result_since(&snapshot.messages, 0)
                .is_none()
        );
    }
}

#[test]
fn provider_fallback_usage_readers_preserve_unknown_reasoning() {
    for (_, answer) in captures() {
        let raw = answer["lineage_state"].get("usage");
        let usage = broca_usage_from_value(raw);
        if raw.is_none() {
            assert!(usage.is_none(), "history has no usage measurement");
            continue;
        }
        let usage = usage.unwrap();
        assert_eq!(usage.input_tokens, 6);
        assert_eq!(usage.cached_input_tokens, 40136);
        assert_eq!(usage.cache_write_tokens, 4);
        assert_eq!(usage.output_tokens, 31411);
        assert_eq!(usage.reasoning_tokens, None);
        assert!(usage.as_json_value().get("reasoning_tokens").is_none());
        for kind in ["run_finished", "run_failed", "run_cancelled", "run_error"] {
            let unit = json!({"type":kind, "usage":raw});
            assert_eq!(
                broca_usage_from_run_finished_unit(&unit),
                Some(usage.clone())
            );
            let parsed = parse_subscription_event(
                "fallback",
                &serde_json::to_vec(&json!({"kind":"control","unit":unit})).unwrap(),
                false,
            )
            .unwrap();
            assert_eq!(parsed.run_usage, Some(usage.clone()));
        }
        let mut explicit_zero = raw.unwrap().clone();
        explicit_zero["reasoning_tokens"] = json!(0);
        assert_eq!(
            broca_usage_from_value(Some(&explicit_zero))
                .unwrap()
                .reasoning_tokens,
            Some(0)
        );
    }
}

#[test]
fn text_with_state_read_parts_ignore_provider_state() {
    for part in [
        json!({"type":"text_with_state", "text":"answer",
            "provider_state":{"format":"openai_responses", "data":"opaque-provider-state"}}),
        json!({"type":"text", "text":"answer"}),
    ] {
        let answer = json!({"history_version":1,"incarnation":"text-record","messages":[{"ordinal":1,"mid":"m1", "message":{"role":"assistant", "content":[part]}}],
            "lineage_state":{"state":"completed"}});
        let page = read_page_from_wire_value(answer.clone()).unwrap();
        assert!(page.messages[0].tool_call_ids.is_empty());
        assert_eq!(
            page.messages[0].parts,
            vec![LlmRunnerReadPagePart::Canonical(CanonicalPart::Text {
                text: "answer".into()
            })]
        );
        let full = full_message::message_page(&page.messages, 1).unwrap();
        assert_eq!(
            full["messages"][0]["parts"],
            json!([{"type":"text","text":"answer"}])
        );
        let snapshot = read_snapshot_from_wire_value(answer).unwrap();
        assert!(
            matches!(&snapshot.messages[0].parts[0], CanonicalPart::Text { text } if text == "answer")
        );
        assert!(!serde_json::to_string(&snapshot.messages)
            .unwrap()
            .contains("provider_state"));
    }
}

#[test]
fn platform_api_key_providers_read_as_their_company() {
    // The API-key providers are named apart from the subscription logins
    // (`anthropic-platform`, `openai-platform`), but an operator reads the company.
    for (id, name) in [
        ("anthropic", "Anthropic"),
        ("anthropic-platform", "Anthropic"),
        ("openai", "OpenAI"),
        ("openai-platform", "OpenAI"),
        ("xai", "Provider xai"),
    ] {
        assert_eq!(super::provider_display_name(id), name, "{id}");
    }
}
